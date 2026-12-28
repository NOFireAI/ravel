//! The wanted-bytes rule of ADR-2677 (issue #5466) through the shipping
//! server's `POST /api/v1/sql` under the default fetch policy: with
//! `--logs-wanted-bytes-reads`, a selective count over parts that are all
//! under the plan bound and over 512 KiB range-reads the later ones, and the
//! response's `stats` say so. Without the flag it reads every part whole.
//!
//! The store is the one `store::build_store` serves for these flags, with a
//! timed backend in place of its in-process one: the backend sits beneath the
//! server's own `InstrumentedStore` and `ClassedStore`. It spends
//! [`FIRST_BYTE_NS`] to a GET's first byte and [`NS_PER_BYTE`] for each byte
//! after it on a manual clock, which the logs fetcher reads too, so every
//! measured figure is exact. The engine config comes from the parsed `Cli`
//! through `query_budgets` and `apply_to_engine`, and the statement runs
//! through `build_sql_state`'s router.
//!
//! The cost profile's latency is ten times the store's. At the profile's
//! 4 MB a request no part is worth a probe; at the 400 KB the store measures,
//! every part is. So a range read here shows that the measurement, and not the
//! profile, decided it.
//!
//! As a server does, the state takes `--count-index-reads` from the parsed
//! `Cli`, on by default, so the statement plans as a `CountIndexExec` and the
//! scan it runs reads the parts the index does not count: every part of a
//! tenant with no compacted output, and the unindexed output's parts in
//! [`the_outputs_the_count_index_leaves_are_range_read`].
//!
//! `crates/ravel-sql/tests/logs_wanted_bytes.rs` pins the rule itself.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use clap::Parser;
use prost::Message;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_codec::count_index::{CountIndexOutput, CountIndexStats, CountStream, IndexedTerm};
use ravel_codec::didx::{self, CountIndexBinding, CountIndexMeta, CoveredObject};
use ravel_codec::tokenizer::TOKENIZER_ID;
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{erasure, keys, publish, record, signal};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::get_latency::mark_first_byte;
use ravel_object_store::instrument::MonotonicClock;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionInputIdentity, CompactionPart, CompactionRecord, CountIndexRef,
};
use ravel_query::RequestLimit;
use ravel_query::http::StaticBearerTokenResolver;
use ravel_server::Cli;
use ravel_server::config::HostProfile;
use ravel_server::query::{build_catalog, build_sql_state};
use ravel_server::store::build_store_over;
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantId};
use serde_json::Value;
use tower::ServiceExt;
use uuid::Uuid;

const HOUR_NS: i64 = 3_600_000_000_000;
const NOW_NS: i64 = 4 * HOUR_NS;
/// The writer of every object.
const WRITER: Uuid = Uuid::from_u128(5_466);
const TOKEN: &str = "acme-token";

const OBJECTS: usize = 16;
/// The segments the rule's estimate needs before it decides one.
const ESTIMATE: usize = 8;
const BLOCKS: usize = 16;
const ROWS_PER_BLOCK: usize = 64;
/// The block of every object that holds the word the statement counts.
const NEEDLE_BLOCK: usize = 5;
/// The store: 4 ms at 100 MB/s, 400,000 bytes a request.
const FIRST_BYTE_NS: u64 = 4_000_000;
const NS_PER_BYTE: u64 = 10;
/// The profile: 40 ms at 100 MB/s.
const PROFILE_REQUEST_COST: u64 = 4_000_000;
const PROFILE: &str = "name = \"wanted-bytes\"\n\
     put_class_nanodollars = 5000\n\
     get_class_nanodollars = 400\n\
     retrieval_nanodollars_per_gib = 0\n\
     request_latency_micros = 40000\n\
     per_connection_throughput_bytes_per_s = 100000000\n";
/// The flag that turns the rule on.
const RULE_ON: &[&str] = &["--logs-wanted-bytes-reads"];
const SQL: &str = "SELECT count(*) AS n FROM logs WHERE has_word(body, 'x')";

struct FixedClock;
impl ravel_ingest::Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

fn tenant() -> TenantId {
    TenantId::new("acme")
}

/// `chars` pseudo-random lower-case letters and digits (splitmix64), so
/// compression cannot fold them away.
fn filler(mut state: u64, chars: usize) -> String {
    const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    (0..chars)
        .map(|_| {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            ALPHABET[(z % 36) as usize] as char
        })
        .collect()
}

/// A short body the statement reads and a `blob` attribute of 1,400 random
/// characters it does not.
fn log_record(n: usize, r: usize) -> LogRecord {
    let resource = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    let ts = (n * BLOCKS * ROWS_PER_BLOCK + r + 1) as i64;
    let word = if r / ROWS_PER_BLOCK == NEEDLE_BLOCK {
        "x"
    } else {
        "idle"
    };
    LogRecord {
        stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: format!("request {word}"),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![(
            "blob".to_string(),
            AttrValue::Str(filler(((n as u64) << 40) | r as u64, 1_400)),
        )],
    }
}

/// One RLOG object and the event-time bounds of its rows.
struct Part {
    bytes: Vec<u8>,
    rows: usize,
    min_ts: i64,
    max_ts: i64,
}

/// The first `blocks` blocks of object `n`.
fn part(n: usize, blocks: usize) -> Part {
    let rows = blocks * ROWS_PER_BLOCK;
    let mut writer = RlogWriter::new(
        RlogConfig {
            block_target_records: ROWS_PER_BLOCK,
            group_target_blocks: 4,
            ..RlogConfig::default()
        },
        ObjectIdentity {
            tenant_hash: tenant().hash().0,
            shard: 0,
            writer_id: WRITER.into_bytes(),
            writer_epoch: 1,
            writer_seq: n as u64 + 1,
        },
    );
    for r in 0..rows {
        writer.push(log_record(n, r)).expect("push");
    }
    Part {
        bytes: writer.finish().expect("finish"),
        rows,
        min_ts: log_record(n, 0).ts_ns,
        max_ts: log_record(n, rows - 1).ts_ns,
    }
}

/// Publishes object `n` into ingest hour `hour` as the log shard actor does
/// and returns its commit record.
async fn publish_object(store: &dyn ObjectStoreBackend, n: usize, hour: u32) -> CommitRecord {
    let part = part(n, BLOCKS);
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant().hash(),
        signal: Signal::Logs,
        shard: 0,
        writer_id: WRITER,
        writer_epoch: 1,
        writer_seq: n as u64 + 1,
        object_size: part.bytes.len() as u64,
        content_hash: *blake3::hash(&part.bytes).as_bytes(),
        sample_count: part.rows as u64,
        series_count: 1,
        min_event_ts_ns: part.min_ts,
        max_event_ts_ns: part.max_ts,
        min_ingest_ts_ns: part.min_ts,
        max_ingest_ts_ns: part.max_ts,
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: i64::from(hour) * HOUR_NS + 10,
        ingest_hour_bucket: hour,
    })
    .expect("commit record");
    let key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&key, bytes::Bytes::from(part.bytes), PutOptions::default())
        .await
        .expect("put");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
    rec
}

/// The `.cidx` bytes of an output of the one object `part`, whose
/// [`NEEDLE_BLOCK`] alone holds the statement's word.
fn count_index(part: &Part, hour: u32, input_set_hash: [u8; 32]) -> didx::EncodedCountIndex {
    let blocks = part.rows / ROWS_PER_BLOCK;
    let needles = ROWS_PER_BLOCK as u64;
    let output = CountIndexOutput {
        total_blocks: blocks as u64,
        terms: vec![IndexedTerm {
            term: b"x".to_vec(),
            df: 1,
            rows_total: needles,
            counts: CountStream::from_counts(vec![(NEEDLE_BLOCK as u64, needles)]).expect("counts"),
        }],
        stats: CountIndexStats {
            tokenizer: TOKENIZER_ID,
            share_bytes: 0,
            evictions: 0,
            room_refusals: 0,
            filter_refusals: 0,
            peak_accounted_bytes: 0,
            merge_peak_bytes: 0,
            merge_dropped: 0,
            passing_terms: 0,
        },
        abandoned: None,
    };
    didx::encode_count_index(
        &CountIndexBinding {
            tenant_hash: tenant().hash().0,
            signal: signal::to_proto(Signal::Logs) as u32,
            shard: 0,
            ingest_hour: hour,
            input_set_hash,
        },
        &[CoveredObject {
            content_hash: *blake3::hash(&part.bytes).as_bytes(),
            block_count: u32::try_from(blocks).expect("blocks"),
        }],
        &output,
        &CountIndexMeta {
            builder_budget_bytes: 0,
            builder_id: "sql-wanted-bytes".into(),
        },
    )
    .expect("encode")
}

/// Folds the tenant's logs catalog at [`NOW_NS`], which seals hours 0 and 1
/// and carries their count-index references into the snapshot, and clears the
/// record of the GETs it issued.
async fn fold(store: &Arc<TimedStore>) {
    let config = CatalogConfig {
        shard_count: 1,
        ..CatalogConfig::default()
    };
    let backend = Arc::clone(store) as Arc<dyn ObjectStoreBackend>;
    let catalog = Catalog::new(backend, config).expect("catalog");
    let id = Uuid::from_u128(1);
    let tenant = tenant().hash();
    let folded = catalog.fold(&tenant, Signal::Logs, id, NOW_NS, &[], None);
    folded.await.expect("fold");
    store.gets.lock().expect("lock").clear();
}

/// Publishes object `input` into `hour` and compacts it into `parts`, with a
/// count index of the first part when `indexed`, and returns each part's key
/// and size.
async fn publish_compacted(
    store: &dyn ObjectStoreBackend,
    hour: u32,
    input: usize,
    parts: &[Part],
    indexed: bool,
) -> Vec<(String, u64)> {
    let input = publish_object(store, input, hour).await;
    let inputs = vec![CompactionInputIdentity {
        writer_id: input.writer_id,
        writer_epoch: input.writer_epoch,
        writer_seq: input.writer_seq,
    }];
    let input_set_hash = erasure::compute_compaction_input_set_hash(&inputs);
    let mut count_index_ref = None;
    if indexed {
        let encoded = count_index(&parts[0], hour, input_set_hash);
        count_index_ref = Some(CountIndexRef {
            kind: u32::from(didx::COUNT_INDEX_KIND),
            container_version: u32::from(didx::CONTAINER_VERSION_1),
            blake3: encoded.blake3.to_vec(),
            size: encoded.bytes.len() as u64,
        });
        let key = didx::cidx_key(
            &tenant().hash().0,
            Signal::Logs.key_prefix(),
            0,
            hour,
            &input_set_hash,
            &encoded.blake3,
        )
        .expect("cidx key");
        store
            .put(&key, encoded.bytes.into(), PutOptions::default())
            .await
            .expect("put index");
    }
    let mut rec = CompactionRecord {
        format_version: 1,
        tenant_hash: tenant().hash().0.to_vec(),
        signal: signal::to_proto(Signal::Logs).into(),
        shard: 0,
        ingest_hour_bucket: hour,
        level: 1,
        inputs,
        input_set_hash: input_set_hash.to_vec(),
        parts: (0u32..)
            .zip(parts)
            .map(|(i, part)| CompactionPart {
                part_index: i,
                first_series_id: vec![i as u8; 16],
                last_series_id: vec![i as u8; 16],
                content_hash: blake3::hash(&part.bytes).as_bytes().to_vec(),
                object_size: part.bytes.len() as u64,
                sample_count: part.rows as u64,
                series_count: 1,
                run_count: 1,
                min_event_ts_ns: part.min_ts,
                max_event_ts_ns: part.max_ts,
                segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
                declared_column_stats: Vec::new(),
            })
            .collect(),
        created_unix_ns: i64::from(hour) * HOUR_NS + 20,
        superseded_record_key: String::new(),
        count_index: count_index_ref,
    };
    record::stamp_compaction_format_version(&mut rec);
    let mut objects = Vec::new();
    for (part, named) in parts.iter().zip(&rec.parts) {
        let key = keys::reconstruct_l1_part_key(&rec, named).expect("part key");
        store
            .put(&key, part.bytes.clone().into(), PutOptions::default())
            .await
            .expect("put part");
        objects.push((key, named.object_size));
    }
    let key = keys::compaction_record_key_for(&rec).expect("record key");
    store
        .put(
            &key,
            rec.encode_to_vec().into(),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put compaction record");
    objects
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl MonotonicClock for ManualClock {
    fn now_nanos(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Records the key and length of every GET, and spends the file header's time
/// on it. It reports the first byte, as the S3 adapter does, unless `silent`.
#[derive(Default)]
struct TimedStore {
    inner: MemoryStore,
    clock: Arc<ManualClock>,
    silent: bool,
    gets: Mutex<Vec<(String, u64)>>,
}

impl TimedStore {
    /// The lengths of the GETs of `key` served so far, in order.
    fn served(&self, key: &str) -> Vec<u64> {
        let gets = self.gets.lock().expect("lock");
        let of_key = gets.iter().filter(|(k, _)| k == key);
        of_key.map(|&(_, len)| len).collect()
    }
}

#[async_trait]
impl ObjectStoreBackend for TimedStore {
    async fn put(&self, k: &str, d: bytes::Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.inner.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(k, r).await?;
        self.clock.0.fetch_add(FIRST_BYTE_NS, Ordering::SeqCst);
        if !self.silent {
            mark_first_byte();
        }
        let len = got.data.len() as u64;
        self.clock.0.fetch_add(len * NS_PER_BYTE, Ordering::SeqCst);
        self.gets.lock().expect("lock").push((k.to_string(), len));
        Ok(got)
    }
    async fn put_multipart<'a>(
        &'a self,
        k: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.inner.put_multipart(k).await
    }
    async fn head(&self, k: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(k).await
    }
    async fn list(&self, p: &str, t: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(p, t).await
    }
    async fn list_after(
        &self,
        p: &str,
        start_after: Option<&str>,
        t: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.inner.list_after(p, start_after, t).await
    }
    async fn list_delimited(&self, p: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(p).await
    }
    async fn delete(&self, k: &str) -> Result<(), StoreError> {
        self.inner.delete(k).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// The server's SQL router over the store it builds on `backend`, from parsed
/// flags that name only the cost profile, one SQL partition and `flags`.
/// `transfer` is the profile's transfer price, in nanodollars per GiB.
fn server(backend: &Arc<TimedStore>, transfer: u64, flags: &[&str]) -> Router {
    let mut profile = tempfile::NamedTempFile::new().expect("profile file");
    writeln!(
        profile,
        "{PROFILE}transfer_nanodollars_per_gib = {transfer}"
    )
    .expect("write profile");
    let mut argv = vec![
        "ravel-server",
        "--store-cost-profile",
        profile.path().to_str().expect("utf-8 path"),
        "--sql-partition-count",
        "1",
    ];
    argv.extend(flags);
    let cli = Cli::try_parse_from(argv).expect("flags parse");
    cli.validate().expect("flags validate");
    let resolved = cli
        .resolve_performance(&HostProfile::detect())
        .expect("performance defaults resolve");
    let built = build_store_over(
        &cli,
        resolved.cache_max_bytes,
        Arc::clone(backend) as Arc<dyn ObjectStoreBackend>,
    )
    .expect("store builds");
    let budgets = cli.query_budgets(&resolved).expect("budgets resolve");
    let count_index_reads = budgets.count_index_reads;
    let engine = budgets
        .apply_to_engine(ravel_query::EngineConfig::default())
        .expect("engine config");
    assert_eq!(
        (
            engine.logs_request_cost_bytes,
            engine.logs_projection_break_even_bytes
        ),
        (PROFILE_REQUEST_COST, Some(3 * PROFILE_REQUEST_COST)),
        "the default policy, at this profile"
    );
    assert!(
        matches!(engine.max_s3_requests, RequestLimit::Bounded(_)),
        "the default request budget"
    );
    let catalog = build_catalog(
        Arc::clone(&built.foreground),
        1,
        cli.cache.disable_cache,
        ravel_server::config::DEFAULT_CACHE_MAX_BYTES,
        None,
        cli.cache.catalog_resolve_concurrency,
        None,
        cli.resolve_flush_cadence()
            .expect("flush cadence resolves")
            .max_flush_delay,
    )
    .expect("catalog");
    let mut state = build_sql_state(
        catalog,
        built.foreground,
        Arc::new(StaticBearerTokenResolver::new(HashMap::from([(
            TOKEN.to_string(),
            tenant(),
        )]))),
        built.cache,
        engine,
        Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        ravel_server::query::DEFAULT_MAX_QUERY_BYTES,
        ravel_server::query::DEFAULT_MAX_TENANT_BYTES,
        false,
        Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
            std::collections::HashSet::new(),
        )),
        ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        None,
        Arc::new(ravel_memory::MemoryBudget::unlimited()),
    )
    .expect("sql state");
    state.clock = Arc::new(FixedClock);
    let mut executor = Arc::into_inner(state.executor).expect("one handle");
    executor.set_count_index_reads(count_index_reads);
    let clock = Arc::clone(&backend.clock) as Arc<dyn MonotonicClock>;
    state.executor = Arc::new(executor.with_logs_get_clock(clock));
    ravel_server::sql::router(state)
}

/// The `/api/v1/sql` response to [`SQL`], which must succeed and count the
/// needle rows of `objects` objects.
async fn post(app: Router, objects: usize) -> Value {
    post_sql(app, SQL, &[objects]).await
}

/// The `/api/v1/sql` response to `sql`, which must succeed with one count per
/// entry of `objects`, of that many objects' needle rows.
async fn post_sql(app: Router, sql: &str, objects: &[usize]) -> Value {
    let payload = serde_json::json!({
        "query": sql,
        "start": 0.0,
        "end": NOW_NS as f64 / 1_000_000_000.0,
    });
    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .body(Body::from(payload.to_string()))
        .expect("request");
    let response = app.oneshot(request).await.expect("infallible");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value: Value = serde_json::from_slice(&bytes).expect("JSON body");
    assert_eq!(status, StatusCode::OK, "{value}");
    let rows: Vec<_> = objects.iter().map(|n| [n * ROWS_PER_BLOCK]).collect();
    assert_eq!(value["data"]["rows"], serde_json::json!(rows), "{value}");
    value
}

/// `count` published parts over a store that reports its first bytes unless
/// `silent`, and each part's key and size.
async fn published(count: usize, silent: bool) -> (Arc<TimedStore>, Vec<(String, u64)>) {
    let store = Arc::new(TimedStore {
        silent,
        ..TimedStore::default()
    });
    let mut objects = Vec::new();
    for n in 0..count {
        let rec = publish_object(store.as_ref(), n, 0).await;
        let key = keys::reconstruct_data_key(&rec).expect("data key");
        objects.push((key, rec.object_size));
    }
    for (key, size) in &objects {
        assert!(
            (512 << 10) < *size && *size <= 3 * PROFILE_REQUEST_COST,
            "{key}"
        );
    }
    (store, objects)
}

fn scan_phase(value: &Value) -> &Value {
    let phases = value["stats"]["phases"].as_array().expect("phases");
    phases.iter().find(|p| p["phase"] == "scan").expect("scan")
}

fn segments(ranged: usize, whole: usize) -> Value {
    serde_json::json!({"ranged": ranged, "whole": whole})
}

/// Asserts that the [`OBJECTS`] parts of `objects` were the ones the statement
/// scanned, the first [`ESTIMATE`] read whole and each later one through a
/// probe and one range, and that `value` reports those reads and nothing else
/// in its scan phase.
fn assert_later_parts_ranged(store: &TimedStore, objects: &[(String, u64)], value: &Value) {
    let (mut ranged_bytes, mut ranged_sizes, mut wire) = (0, 0, 0);
    let probe = ravel_query::derive_suffix_len(objects[0].1);
    for (n, (key, size)) in objects.iter().enumerate() {
        let lens = store.served(key);
        wire += lens.iter().sum::<u64>();
        if n < ESTIMATE {
            assert_eq!(lens, vec![*size], "object {n} is read whole");
        } else {
            assert_eq!((lens.len(), lens[0]), (2, probe), "object {n}: {lens:?}");
            ranged_bytes += lens[1];
            ranged_sizes += size;
        }
    }
    let whole: u64 = objects.iter().map(|(_, size)| size).sum();
    assert!(wire < whole, "{wire} of {whole}");

    let pruning = &value["stats"]["pruning"];
    assert_eq!(pruning["unplannedSegmentsOpened"], OBJECTS, "{pruning}");
    assert_eq!(
        pruning["wantedBytesSegments"],
        segments(OBJECTS - ESTIMATE, 0),
        "{pruning}"
    );
    assert_eq!(pruning["probesDeclined"], 0);
    assert_eq!(
        pruning["wantedFraction"],
        ranged_bytes as f64 / ranged_sizes as f64
    );
    assert_eq!(pruning["measuredFirstByteMicros"], FIRST_BYTE_NS / 1_000);
    assert_eq!(
        pruning["measuredThroughputBytesPerSecond"],
        1_000_000_000 / NS_PER_BYTE
    );

    let scan = scan_phase(value);
    let ranged = (OBJECTS - ESTIMATE) as u64;
    for (key, figure) in [
        ("s3GetRequests", OBJECTS as u64 + ranged),
        ("s3GetWireBytes", wire),
        ("unplannedGetRequests", OBJECTS as u64 + ranged),
        ("unplannedWireBytes", wire),
        ("wantedProbeGetRequests", ranged),
        ("wantedProbeWireBytes", ranged * probe),
        ("wantedRangeGetRequests", ranged),
        ("wantedRangeWireBytes", ranged_bytes),
    ] {
        assert_eq!(scan[key], figure, "{key}: {scan}");
    }
    let bridged = scan["wantedBridgedWireBytes"].as_u64().expect("bridged");
    assert!(bridged < ranged_bytes, "{bridged} of {ranged_bytes}");
}

/// Sixteen parts between 512 KiB and the 12 MB plan bound: the first eight are
/// read whole and each later one through a probe and one range, for less wire
/// than the whole reads. The response carries the store's 4,000 us and
/// 100 MB/s to the digit, with and without `--store-scheduling`, whose
/// scheduler sits between the fetcher and the timed decorator, and with
/// `--count-index-reads=false`, when the planned scan itself runs. The estimate
/// then covers the eight ranged parts, so the reported fraction is their range
/// bytes over their size.
///
/// FLIP: a first-byte mark that stops at the innermost timer, the server's own
/// decorator, reports null for both figures and reads every part whole.
#[tokio::test]
async fn a_selective_count_range_reads_later_parts_on_what_the_store_measured() {
    for flags in [
        RULE_ON,
        &["--logs-wanted-bytes-reads", "--store-scheduling"],
        &["--logs-wanted-bytes-reads", "--count-index-reads=false"],
    ] {
        let (store, objects) = published(OBJECTS, false).await;
        let value = post(server(&store, 0, flags), OBJECTS).await;
        assert_later_parts_ranged(&store, &objects, &value);
    }
}

/// A tenant whose hour 0 holds one compacted output the count index covers and
/// whose hour 1 holds one of sixteen parts with no index. The covered output is
/// counted with no read of its part, and the scan of the other sixteen takes
/// the rule under the default request budget: eight whole reads, then a probe
/// and a range each, all of them in the response's figures.
///
/// FLIP: a scan of the uncovered parts with a rule of its own, or with this
/// one's and no figure for the reads owed after it, declines every probe; with
/// its own the response reports no decision either.
#[tokio::test]
async fn the_outputs_the_count_index_leaves_are_range_read() {
    let store = Arc::new(TimedStore::default());
    // One block in eight holds the word, enough for the index to hold it.
    let covered = [part(OBJECTS, 8)];
    let covered = publish_compacted(store.as_ref(), 0, OBJECTS + 1, &covered, true).await;
    let left: Vec<Part> = (0..OBJECTS).map(|n| part(n, BLOCKS)).collect();
    let left = publish_compacted(store.as_ref(), 1, OBJECTS + 2, &left, false).await;
    fold(&store).await;

    let value = post(server(&store, 0, RULE_ON), OBJECTS + 1).await;

    let index = &value["stats"]["countIndex"];
    assert_eq!(index["outputs"]["covered"], 1, "{index}");
    assert_eq!(index["outputs"]["missing"], 1, "{index}");
    assert_eq!(index["coveredRows"], ROWS_PER_BLOCK, "{index}");
    assert_eq!(index["scanSegments"], OBJECTS, "{index}");
    assert_eq!(store.served(&covered[0].0), Vec::<u64>::new());
    assert_later_parts_ranged(&store, &left, &value);
}

/// Two counts in one statement: neither scan knows what the other still reads,
/// so under the default request budget each declines the eight probes it would
/// issue and reads all sixteen parts whole. The read cache is off so that the
/// second scan opens the parts too.
///
/// FLIP: a count-index node that calls the reads owed after its own scan zero
/// issues all sixteen probes.
#[tokio::test]
async fn two_counts_in_one_statement_decline_every_probe() {
    let (store, objects) = published(OBJECTS, false).await;
    let flags = &["--logs-wanted-bytes-reads", "--disable-cache"];
    let sql = format!("{SQL} UNION ALL {SQL}");
    let value = post_sql(server(&store, 0, flags), &sql, &[OBJECTS, OBJECTS]).await;
    for (key, size) in &objects {
        assert_eq!(store.served(key), vec![*size, *size], "{key}");
    }
    let stats = &value["stats"];
    assert_eq!(stats["countIndex"]["scanSegments"], 2 * OBJECTS, "{stats}");
    let declined = 2 * (OBJECTS - ESTIMATE);
    let pruning = &stats["pruning"];
    assert_eq!(pruning["probesDeclined"], declined, "{pruning}");
    assert_eq!(pruning["wantedBytesSegments"], segments(0, declined));
}

/// A store that reports no first byte leaves the rule on the profile's 4 MB a
/// request: it decides the eight later parts, keeps each whole, and the
/// response has no measured figure.
#[tokio::test]
async fn a_store_that_reports_no_first_byte_keeps_the_profiles_cost() {
    let (store, objects) = published(OBJECTS, true).await;
    let value = post(server(&store, 0, RULE_ON), OBJECTS).await;
    for (key, size) in &objects {
        assert_eq!(store.served(key), vec![*size], "{key}");
    }
    let pruning = &value["stats"]["pruning"];
    let decided = segments(0, OBJECTS - ESTIMATE);
    assert_eq!(pruning["wantedBytesSegments"], decided, "{pruning}");
    for key in [
        "measuredFirstByteMicros",
        "measuredThroughputBytesPerSecond",
    ] {
        assert_eq!(pruning.get(key), Some(&Value::Null), "{key}: {pruning}");
    }
}

/// The profile's transfer price reaches the rule. At 400 nanodollars a request
/// and 204,800 a GiB one request costs as much as 2 MiB, more than any part,
/// so the parts the measured time alone range-reads are read whole.
///
/// FLIP: a server that hands its fetcher no price range-reads the later eight.
#[tokio::test]
async fn a_byte_billed_profile_keeps_every_part_whole() {
    let (store, objects) = published(OBJECTS, false).await;
    for (_, size) in &objects {
        assert!(*size < 2 << 20);
    }
    let value = post(server(&store, 204_800, RULE_ON), OBJECTS).await;
    for (key, size) in &objects {
        assert_eq!(store.served(key), vec![*size], "{key}");
    }
    let pruning = &value["stats"]["pruning"];
    let decided = segments(0, OBJECTS - ESTIMATE);
    assert_eq!(pruning["wantedBytesSegments"], decided, "{pruning}");
    assert_eq!(pruning["measuredFirstByteMicros"], FIRST_BYTE_NS / 1_000);
}

/// The same parts and statement on default flags: one whole-object GET per
/// part, and the response reports no decision, no probe and no estimate.
#[tokio::test]
async fn on_default_flags_the_sql_endpoint_reads_every_part_whole() {
    let (store, objects) = published(OBJECTS, false).await;
    let value = post(server(&store, 0, &[]), OBJECTS).await;
    for (key, size) in &objects {
        assert_eq!(store.served(key), vec![*size], "{key}");
    }
    let pruning = &value["stats"]["pruning"];
    assert_eq!(pruning["unplannedSegmentsOpened"], OBJECTS, "{pruning}");
    assert_eq!(pruning["wantedBytesSegments"], segments(0, 0));
    assert_eq!(pruning["probesDeclined"], 0);
    for key in ["wantedFraction", "measuredFirstByteMicros"] {
        assert_eq!(pruning.get(key), Some(&Value::Null), "{key}: {pruning}");
    }
    let scan = scan_phase(&value);
    let whole: u64 = objects.iter().map(|(_, size)| size).sum();
    for (key, figure) in [
        ("s3GetRequests", OBJECTS as u64),
        ("s3GetWireBytes", whole),
        ("wantedProbeGetRequests", 0),
        ("wantedRangeGetRequests", 0),
    ] {
        assert_eq!(scan[key], figure, "{key}: {scan}");
    }
}
