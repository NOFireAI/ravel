//! ADR-5173 task T4 (issue #5173): the threshold route is reachable through
//! the shipping server's `POST /api/v1/sql` under `--cache-admit tail`, and
//! its figures reach the response's `stats`.
//!
//! The engine config comes from the parsed `Cli` through `query_budgets` and
//! `apply_to_engine`, the cache from `store::build_cache`, and the statements
//! run through `build_sql_state`'s router, as `cache_admit_tail.rs` builds
//! its server. The server is started with `--sql-partition-count 1`: with
//! one partition the scan takes its units one at a time, so the units it
//! fetches can be pinned.
//!
//! # The fixture
//!
//! Four RLOG objects of one stream, sixteen 1,024-row blocks in four row
//! groups each. Row `r` of object `n` has `ts` `4r + n + 1`, so the four
//! objects interleave row by row: the four catalog spans overlap one another
//! and the overlap depth is 4, against one partition. Row group `g` of every
//! object holds the same slab of time, `(16384g, 16384(g + 1)]`, and two row
//! groups of different `g` share no instant. Every `ts` is unique.
//!
//! A row's lead words and severity follow `r % 8` ([`KINDS`]); five kinds of
//! eight match each statement. The newest slab therefore holds 10,240
//! matching rows: more than `LIMIT 100`, and more than the 8,192 rows of one
//! DataFusion batch, because a `FilterExec` above a scan hands the TopK
//! nothing until it holds a batch
//! (`crates/ravel-sql/tests/logs_topk_threshold_skip.rs`, "Batch size"). So
//! by the time the four newest row groups have been read the TopK holds 100
//! rows of the newest slab and its bound excludes every other row group.
//! Until then no bound excludes one of those four: a bound lies at least 99
//! below the greatest `ts`, and the four end within 3 of it. Each statement
//! fetches the newest row group of each object and is refused the other
//! twelve before their fetch.
//!
//! Each row also carries filler words, which make an object's tail sections
//! outgrow its suffix probe. The probe then lies after BLOCKS, and
//! `--cache-admit tail` admits every extent the plan reads.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use clap::Parser;
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::footer::{self, kind};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::commit::v1::CommitRecord;
use ravel_query::http::StaticBearerTokenResolver;
use ravel_server::Cli;
use ravel_server::config::HostProfile;
use ravel_server::query::{build_catalog, build_sql_state};
use ravel_server::store::build_cache;
use ravel_sql::{ParquetPlan, PinnedLanes, PinnedPlanInputs, SqlExecutor, SqlRequest};
use ravel_types::accounting::QueryAccounting;
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantId, TimeRange};
use serde_json::Value;
use tower::ServiceExt;
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const NOW_NS: i64 = 4 * NS_PER_HOUR;
const TOKEN: &str = "acme-token";

const OBJECTS: usize = 4;
const GROUPS: usize = 4;
const BLOCKS_PER_GROUP: usize = 4;
const ROWS_PER_BLOCK: usize = 1024;
const BLOCKS_PER_OBJECT: usize = GROUPS * BLOCKS_PER_GROUP;
const ROWS_PER_OBJECT: usize = BLOCKS_PER_OBJECT * ROWS_PER_BLOCK;
const LIMIT: usize = 100;
/// The one partition the server is started with.
const PARTITIONS: usize = 1;
/// DataFusion's default `batch_size`. The server has no flag that sets it.
const BATCH_ROWS: usize = 8192;
/// Filler words per row, enough that an object's tail sections outgrow its
/// suffix probe (the test asserts it).
const FILLER_WORDS: usize = 8;

/// A row's lead words, severity number and severity text, and whether the
/// Q69-shaped and the Q74-shaped statement match it, by `r % 8`.
///
/// Q69's arms are whole words and `severity_num >= 13`: `charging` and
/// `precharge` are not the word `charge`, and severity 9 fails the
/// comparison. Q74's regex is `charg` at the start of a word, in any case:
/// `precharge` does not match it.
const KINDS: [(&str, u8, &str, bool, bool); 8] = [
    ("idle heartbeat", 17, "ERROR", false, false),
    ("error while charging", 17, "ERROR", true, true),
    ("failed to settle", 13, "WARN", true, false),
    ("charge declined", 13, "WARN", true, true),
    ("charge accepted", 9, "INFO", false, true),
    ("Charging card", 9, "INFO", false, true),
    ("error on charge", 17, "ERROR", true, true),
    ("failed precharge", 13, "WARN", true, false),
];

/// The scan metric the fast path records when it refuses a scan for a block
/// predicate, which a `has_word` arm is.
const REJECTED_BLOCK_PREDICATE: &str = "fast_path_rejected_block_predicate";
/// The scan metric of ADR-5173 decision 2's refusal.
const REJECTED_TOPK: &str = "fast_path_rejected_topk_threshold";

/// One statement under test and what the fixture fixes for it.
struct Statement {
    sql: String,
    /// The least `ts` its window admits.
    window_start: i64,
    /// Whether it matches row `r` of an object.
    matches: fn(usize) -> bool,
    /// The owned blocks of the twelve row groups it never fetches.
    blocks_skipped_before_fetch: u64,
    /// Why the whole-segment fast path refuses it.
    rejection: &'static str,
}

/// The shape of searchbench Q69: `has_word` arms OR'ed, a numeric comparison
/// and a `ts` window, newest first. The window starts at the first `ts` of
/// block 1 of object 0, so block 0 of every object lies wholly below it and
/// each oldest row group owns three blocks: 4 x (3 + 4 + 4) = 44 blocks in
/// the twelve row groups older than the newest slab.
fn q69_shaped() -> Statement {
    let window_start = ts_of(0, ROWS_PER_BLOCK);
    Statement {
        sql: format!(
            "SELECT ts, severity_text, body FROM logs \
             WHERE (has_word(body, 'error') OR has_word(body, 'failed') \
             OR has_word(body, 'charge')) \
             AND severity_num >= 13 \
             AND ts BETWEEN TIMESTAMP '1970-01-01 00:00:00.{window_start:09}' \
             AND TIMESTAMP '1970-01-01 00:00:01' \
             ORDER BY ts DESC LIMIT {LIMIT}"
        ),
        window_start,
        matches: |r| KINDS[r % 8].3,
        blocks_skipped_before_fetch: 44,
        rejection: REJECTED_BLOCK_PREDICATE,
    }
}

/// The shape of searchbench Q74: a body regex and a `ts` window that contains
/// every object, newest first. The twelve row groups older than the newest
/// slab own all their blocks: 4 x 3 x 4 = 48.
fn q74_shaped() -> Statement {
    Statement {
        sql: format!(
            "SELECT ts, severity_text, body FROM logs \
             WHERE regexp_like(body, '(^|[^\\p{{Alphabetic}}\\p{{N}}])charg', 'i') \
             AND ts BETWEEN TIMESTAMP '1970-01-01 00:00:00' \
             AND TIMESTAMP '1970-01-01 00:00:01' \
             ORDER BY ts DESC LIMIT {LIMIT}"
        ),
        window_start: 0,
        matches: |r| KINDS[r % 8].4,
        blocks_skipped_before_fetch: 48,
        rejection: REJECTED_TOPK,
    }
}

/// See `build_sql_state`'s default `SystemClock`: a clock frozen at
/// [`NOW_NS`] keeps the epoch-start window an ordinary four hours.
struct FixedClock;
impl ravel_ingest::Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

fn tenant() -> TenantId {
    TenantId::new("acme")
}

fn ts_of(n: usize, r: usize) -> i64 {
    (r * OBJECTS + n + 1) as i64
}

/// Pseudo-random filler words (splitmix64), each an `x` and 23 lower-case
/// letters or digits, so compression cannot fold the body away, no filler is
/// a search term, and none starts with `charg`.
fn filler(seed: u64, words: usize) -> String {
    const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut state = seed;
    let mut out = String::new();
    for _ in 0..words {
        out.push_str(" x");
        for _ in 0..23 {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            out.push(ALPHABET[(z % 36) as usize] as char);
        }
    }
    out
}

fn body_of(n: usize, r: usize) -> String {
    let seed = ((n as u64) << 40) | r as u64;
    format!("{}{}", KINDS[r % 8].0, filler(seed, FILLER_WORDS))
}

fn log_record(n: usize, r: usize) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let (_, severity_num, severity_text, _, _) = KINDS[r % 8];
    LogRecord {
        stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts_of(n, r),
        observed_ts_ns: ts_of(n, r),
        severity_num,
        severity_text: severity_text.into(),
        body: body_of(n, r),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// The `LIMIT` newest rows of the fixture that `statement` matches inside
/// its window, as `(ts, body)`, newest first: the answer the fixture itself
/// defines.
fn expected_rows(statement: &Statement) -> Vec<(i64, String)> {
    let mut rows: Vec<(i64, String)> = (0..OBJECTS)
        .flat_map(|n| (0..ROWS_PER_OBJECT).map(move |r| (n, r)))
        .filter(|&(n, r)| (statement.matches)(r) && ts_of(n, r) >= statement.window_start)
        .map(|(n, r)| (ts_of(n, r), body_of(n, r)))
        .collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.0));
    rows.truncate(LIMIT);
    rows
}

/// One store GET: the key and the absolute `[start, end)` it returned.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Get {
    key: String,
    start: u64,
    end: u64,
}

fn wire_bytes(gets: &[Get]) -> u64 {
    gets.iter().map(|g| g.end - g.start).sum()
}

fn sorted(mut gets: Vec<Get>) -> Vec<Get> {
    gets.sort();
    gets
}

/// A store that records every successful GET, delegating everything to
/// `inner`.
#[derive(Clone)]
struct RecordingStore {
    inner: Arc<MemoryStore>,
    gets: Arc<Mutex<Vec<Get>>>,
}

impl RecordingStore {
    /// The GETs recorded so far, leaving the log empty.
    fn take(&self) -> Vec<Get> {
        std::mem::take(&mut *self.gets.lock().expect("lock"))
    }
}

#[async_trait]
impl ObjectStoreBackend for RecordingStore {
    async fn put(&self, k: &str, d: bytes::Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.inner.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(k, r).await?;
        let len = got.data.len() as u64;
        let start = match r {
            GetRange::Full => 0,
            GetRange::Range(start, _) => start,
            GetRange::Suffix(_) => got.total_size - len,
        };
        self.gets.lock().expect("lock").push(Get {
            key: k.to_string(),
            start,
            end: start + len,
        });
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

/// One object of the fixture, read back: its data key, content hash, size,
/// BLOCKS extent, and the byte extent of each row group's column chunks.
struct Published {
    key: String,
    content_hash: [u8; 32],
    size: u64,
    blocks: (u64, u64),
    groups: Vec<(u64, u64)>,
}

impl Published {
    /// The server's suffix probe for this object, `[start, size)`.
    fn probe(&self) -> (u64, u64) {
        let len = ravel_query::derive_suffix_len(self.size).min(self.size);
        (self.size - len, self.size)
    }

    /// Whether `[start, end)` shares a byte with BLOCKS.
    fn reaches_blocks(&self, start: u64, end: u64) -> bool {
        start < self.blocks.1 && self.blocks.0 < end
    }

    /// The byte extent of the row group that holds the newest slab.
    fn newest_group(&self) -> (u64, u64) {
        self.groups[GROUPS - 1]
    }
}

/// One object of the fixture as written: its bytes, its `Signal::Logs`
/// commit record, and what reading it back shows.
struct Built {
    bytes: bytes::Bytes,
    record: CommitRecord,
    published: Published,
}

/// Write object `n` and build its commit record, as the log shard actor
/// does, and read the written object back.
fn build_object(tenant: &TenantId, n: usize) -> Built {
    let tenant_hash = tenant.hash();
    let writer_id = Uuid::from_u128(5_173_000 + n as u128);
    let cfg = RlogConfig {
        block_target_records: ROWS_PER_BLOCK,
        group_target_blocks: BLOCKS_PER_GROUP,
        ..RlogConfig::default()
    };
    let mut writer = RlogWriter::new(
        cfg,
        ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq: n as u64 + 1,
        },
    );
    for r in 0..ROWS_PER_OBJECT {
        writer.push(log_record(n, r)).expect("push log record");
    }
    let bytes = writer.finish().expect("finish rlog object");
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
    let parsed = footer::open(&bytes).expect("footer");
    let blocks = parsed.section(kind::BLOCKS).expect("BLOCKS section");
    let blocks = (blocks.offset, blocks.offset + blocks.len);

    // The layout as written: sixteen blocks whose stored bounds are the slab
    // arithmetic of the file header, in four row groups.
    let reader = RlogReader::new(&bytes, &cfg).expect("read back rlog object");
    let dirs = reader.directories();
    let l0 = &dirs.skip_index().l0;
    assert_eq!(l0.len(), BLOCKS_PER_OBJECT, "object {n}: block count");
    for (b, entry) in l0.iter().enumerate() {
        assert_eq!(
            (entry.min_ts, entry.max_ts),
            (
                ts_of(n, b * ROWS_PER_BLOCK),
                ts_of(n, (b + 1) * ROWS_PER_BLOCK - 1)
            ),
            "object {n}: block {b}'s stored bounds"
        );
    }
    let mut groups = Vec::new();
    for (g, entry) in dirs.page_dir().groups.iter().enumerate() {
        assert_eq!(
            (entry.first_block as usize, entry.block_count as usize),
            (g * BLOCKS_PER_GROUP, BLOCKS_PER_GROUP),
            "object {n}: row group {g}'s blocks"
        );
        let extents: Vec<(u64, u64)> = entry
            .chunks
            .iter()
            .filter_map(|chunk| reader.column_chunk_range(g, chunk.column_id))
            .collect();
        let start = extents.iter().map(|&(offset, _)| offset).min().unwrap();
        let end = extents.iter().map(|&(o, len)| o + len).max().unwrap();
        assert!(
            blocks.0 <= start && end <= blocks.1,
            "object {n}: row group {g} lies inside BLOCKS"
        );
        groups.push((start, end));
    }
    assert_eq!(groups.len(), GROUPS, "object {n}: row group count");
    assert!(
        groups.windows(2).all(|w| w[0].1 <= w[1].0),
        "object {n}: row groups share no byte: {groups:?}"
    );

    let (min_ts, max_ts) = (ts_of(n, 0), ts_of(n, ROWS_PER_OBJECT - 1));
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: n as u64 + 1,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: ROWS_PER_OBJECT as u64,
        series_count: 1,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        min_ingest_ts_ns: min_ts,
        max_ingest_ts_ns: max_ts,
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("valid log commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    Built {
        published: Published {
            key: data_key,
            content_hash,
            size: bytes.len() as u64,
            blocks,
            groups,
        },
        bytes: bytes::Bytes::from(bytes),
        record: rec,
    }
}

/// A server over the fixture: its SQL router, the executor the router
/// serves, and the store it reads.
struct Server {
    app: Router,
    executor: Arc<SqlExecutor>,
    store: RecordingStore,
}

impl Server {
    /// The GETs of the fixture's data objects recorded since the last call:
    /// those that share a byte with their object's BLOCKS section, and those
    /// that do not.
    fn take_data_gets(&self, objects: &BTreeMap<&str, &Published>) -> (Vec<Get>, Vec<Get>) {
        self.store
            .take()
            .into_iter()
            .filter(|g| objects.contains_key(g.key.as_str()))
            .partition(|g| objects[g.key.as_str()].reaches_blocks(g.start, g.end))
    }
}

/// The server's SQL router over `objects`, built from parsed flags as
/// `cache_admit_tail.rs` builds its server: one SQL partition, every object
/// above the plan's whole-object bound, and `cache_flags` deciding the cache.
async fn server(objects: &[Built], cache_flags: &[&str]) -> Server {
    let recording = RecordingStore {
        inner: Arc::new(MemoryStore::new()),
        gets: Arc::default(),
    };
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(recording.clone());
    for object in objects {
        store
            .put(
                &object.published.key,
                object.bytes.clone(),
                PutOptions::default(),
            )
            .await
            .expect("put log data object");
        publish::publish(store.as_ref(), &object.record, &RetryPolicy::default())
            .await
            .expect("publish log commit");
    }

    let mut argv = vec![
        "ravel-server",
        // Every object above the plan's whole-object bound, so the plan
        // reads tail sections and the scan reads BLOCKS ranges.
        "--logs-fetch-policy",
        "byte-minimal",
        "--logs-block-range-threshold",
        "1",
        "--logs-request-cost-bytes",
        "1024",
        "--sql-partition-count",
        "1",
    ];
    argv.extend_from_slice(cache_flags);
    let cli = Cli::try_parse_from(argv).expect("flags parse");
    cli.validate().expect("flags validate");
    let resolved = cli
        .resolve_performance(&HostProfile::detect())
        .expect("performance defaults resolve");
    let engine_config = cli
        .query_budgets(&resolved)
        .expect("budgets resolve")
        .apply_to_engine(ravel_query::EngineConfig::default())
        .expect("engine config");
    let cache = build_cache(&cli, resolved.cache_max_bytes);
    assert_eq!(
        cache.is_some(),
        !cli.cache.disable_cache,
        "the shipping build_cache builds a cache unless the flags disable it"
    );

    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), tenant());
    let catalog = build_catalog(
        Arc::clone(&store),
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
    let mut sql_state = build_sql_state(
        catalog,
        store,
        Arc::new(StaticBearerTokenResolver::new(tokens)),
        cache,
        engine_config,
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
    sql_state.clock = Arc::new(FixedClock);
    recording.take();
    Server {
        executor: Arc::clone(&sql_state.executor),
        app: ravel_server::sql::router(sql_state),
        store: recording,
    }
}

/// The status and body of `POST /api/v1/sql` for `query`.
async fn post(app: &Router, query: &str) -> (StatusCode, Value) {
    let payload = serde_json::json!({
        "query": query,
        "start": 0.0,
        "end": NOW_NS as f64 / 1_000_000_000.0,
    })
    .to_string();
    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .body(Body::from(payload))
        .expect("build request");
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("oneshot is infallible");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let value: Value = serde_json::from_slice(&bytes).expect("JSON body");
    (status, value)
}

/// The whole `/api/v1/sql` response to `query`, which must succeed.
async fn post_sql(app: &Router, query: &str) -> Value {
    let (status, value) = post(app, query).await;
    assert_eq!(status, StatusCode::OK, "{query}: {value}");
    assert_eq!(value["status"], "success", "{query}: {value}");
    value
}

/// The response's `stats`, for a failure message: the figures under test
/// without every row body.
fn stats(value: &Value) -> &Value {
    &value["stats"]
}

/// `stats.pruning[key]`. A key the response does not carry fails the test: it
/// is not read as 0.
fn pruning(value: &Value, key: &str) -> u64 {
    value["stats"]["pruning"][key]
        .as_u64()
        .unwrap_or_else(|| panic!("no stats.pruning.{key} in {}", stats(value)))
}

/// `stats.phases[name][field]`. A missing entry or key fails the test.
fn phase(value: &Value, name: &str, field: &str) -> u64 {
    value["stats"]["phases"]
        .as_array()
        .unwrap_or_else(|| panic!("no stats.phases in {}", stats(value)))
        .iter()
        .find(|p| p["phase"] == name)
        .unwrap_or_else(|| panic!("no {name} phase in {}", stats(value)))[field]
        .as_u64()
        .unwrap_or_else(|| panic!("no {name}.{field} in {}", stats(value)))
}

/// The `body` column of a response, in row order.
fn bodies(value: &Value) -> Vec<String> {
    let col = value["data"]["columns"]
        .as_array()
        .unwrap_or_else(|| panic!("no columns in {value}"))
        .iter()
        .position(|c| c["name"].as_str() == Some("body"))
        .unwrap_or_else(|| panic!("no body column in {value}"));
    value["data"]["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("no rows in {value}"))
        .iter()
        .map(|row| row[col].as_str().expect("body is a string").to_string())
        .collect()
}

/// Every key the cache's disk tier holds, as `(content_hash, offset, len)`,
/// read from the entry file names (`<tenant>-<content>-<offset>-<len>.rvc`).
fn admitted_keys(cache_dir: &Path) -> Vec<([u8; 32], u64, u64)> {
    let mut keys = Vec::new();
    for shard in std::fs::read_dir(cache_dir.join("store")).expect("store namespace") {
        let shard = shard.expect("shard entry").path();
        if !shard.is_dir() {
            continue;
        }
        for entry in std::fs::read_dir(&shard).expect("shard dir") {
            let path = entry.expect("entry").path();
            if path.extension().and_then(|e| e.to_str()) != Some("rvc") {
                continue;
            }
            let stem = path.file_stem().and_then(|s| s.to_str()).expect("stem");
            let parts: Vec<&str> = stem.split('-').collect();
            assert_eq!(parts.len(), 4, "entry name {stem}");
            let mut content = [0u8; 32];
            for (i, byte) in content.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&parts[1][2 * i..2 * i + 2], 16).expect("hex");
            }
            let offset = u64::from_str_radix(parts[2], 16).expect("offset hex");
            let len = u64::from_str_radix(parts[3], 16).expect("len hex");
            keys.push((content, offset, len));
        }
    }
    keys
}

/// The request `post` sends, as the executor takes it.
fn request(sql: &str) -> SqlRequest {
    SqlRequest {
        sql: sql.to_string(),
        window: TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline: Duration::from_secs(60),
        row_window: false,
        max_rows: None,
        budgets: None,
    }
}

/// The plan `executor` builds for `sql`, without running it: what
/// `QueryService::sql_explain` returns to the MCP explain tool.
async fn explained(executor: &SqlExecutor, sql: &str) -> String {
    executor
        .explain(tenant().hash(), &request(sql))
        .await
        .unwrap_or_else(|e| panic!("{sql}: explain failed: {e}"))
        .plan_text
}

/// `sql` run to completion through `executor`'s pinned path, as `ravel-cli`'s
/// `sql-explain --analyze` runs it, rendered as the executed plan with its
/// operator metrics (the `EXPLAIN ANALYZE` view).
async fn analyzed(executor: &SqlExecutor, sql: &str) -> String {
    let tenant_hash = tenant().hash();
    let req = request(sql);
    let accounting = QueryAccounting::new();
    let PinnedLanes { lanes, parquet, .. } = executor
        .resolve_pinned_lanes(tenant_hash, &req, &accounting)
        .await
        .unwrap_or_else(|e| panic!("{sql}: resolve failed: {e}"));
    let declared = executor
        .resolve_declared_columns(tenant_hash, req.now_ns)
        .await;
    executor
        .plan_pinned_lanes(
            tenant_hash,
            lanes,
            &req.sql,
            &accounting,
            PinnedPlanInputs {
                declared,
                parquet: ParquetPlan::Resolved(parquet),
                budgets: None,
            },
        )
        .await
        .unwrap_or_else(|e| panic!("{sql}: plan failed: {e}"))
        .execute_analyzed()
        .await
        .unwrap_or_else(|e| panic!("{sql}: run failed: {e}"))
        .plan_with_metrics
}

/// The `LogsScanExec` line of a rendered plan.
fn scan_line<'a>(plan: &'a str, sql: &str) -> &'a str {
    plan.lines()
        .find(|line| line.trim_start().starts_with("LogsScanExec:"))
        .unwrap_or_else(|| panic!("{sql}: no LogsScanExec in\n{plan}"))
        .trim()
}

/// The value of the scan metric `name` on an analyzed plan's scan line, 0
/// when the line does not carry it: the scan creates a rejection counter
/// only when that rejection happens.
fn scan_metric(line: &str, name: &str) -> u64 {
    let Some(at) = line.find(&format!("{name}=")) else {
        return 0;
    };
    line[at + name.len() + 1..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .unwrap_or_else(|e| panic!("{name} in {line}: {e}"))
}

/// ADR-5173 decision 6 and task T4, through `POST /api/v1/sql` of a server
/// started with `--sql-partition-count 1` and a cache built by the shipping
/// `build_cache` under `--cache-admit tail`. For a Q69-shaped and a
/// Q74-shaped statement, each on its own server and cache:
///
/// - the rows are the fixture's own answer and the rows of the same server
///   started with `--disable-cache`;
/// - `stats.pruning` reports the twelve older row groups' blocks as
///   `blocksSkippedBeforeFetch` (44 and 48, [`q69_shaped`] and
///   [`q74_shaped`]) and four `thresholdUnitsFetched`, one per object;
/// - the store saw four GETs that share a byte with a BLOCKS section, one
///   per object, each inside that object's newest row group, and the scan
///   entry's `thresholdUnitWireBytes` is the bytes of those four;
/// - on the second run the plan fetches nothing and is served the first
///   run's tail-section bytes from the cache, the store sees the same four
///   unit GETs again, and no key the cache's disk tier holds shares a byte
///   with BLOCKS.
///
/// The fast path's refusal counter, `fast_path_rejected_topk_threshold`, is
/// a metric of the scan operator. It is read here from the executed plan of
/// the executor the router serves, because the endpoint refuses `EXPLAIN`
/// and the response does not name the counter (both asserted below). The
/// Q74-shaped statement records it; the Q69-shaped one, which a block
/// predicate already keeps off the fast path, does not; and neither does on
/// the server with no cache.
///
/// Fails against a route gated on a cache that admits data extents, under
/// which a `tail` server skips no block before a fetch, and against a stats
/// key missing from the response: [`pruning`] and [`phase`] do not read a
/// missing key as 0.
#[tokio::test]
async fn a_ts_topk_over_http_skips_units_before_their_fetch() {
    let built: Vec<Built> = (0..OBJECTS).map(|n| build_object(&tenant(), n)).collect();
    let objects: BTreeMap<&str, &Published> = built
        .iter()
        .map(|o| (o.published.key.as_str(), &o.published))
        .collect();
    assert_eq!(objects.len(), OBJECTS);
    // Precondition: every object's suffix probe lies after BLOCKS, so the
    // tail scope admits every extent a plan reads.
    for object in objects.values() {
        let (start, end) = object.probe();
        assert!(
            !object.reaches_blocks(start, end),
            "probe {start}..{end} of a {}-byte object lies after BLOCKS {:?}",
            object.size,
            object.blocks
        );
    }
    let newest_slab_start = ts_of(0, (GROUPS - 1) * BLOCKS_PER_GROUP * ROWS_PER_BLOCK);
    let uncached = server(&built, &["--disable-cache"]).await;

    for statement in [q69_shaped(), q74_shaped()] {
        let sql = statement.sql.as_str();

        // Preconditions on the fixture: the answer lies in the newest slab,
        // which holds more matching rows than one batch, and the pinned
        // block count is the surviving blocks of the older row groups.
        let want = expected_rows(&statement);
        assert_eq!(want.len(), LIMIT, "{sql}");
        assert!(want.iter().all(|row| row.0 >= newest_slab_start), "{sql}");
        let matching_kinds = (0..8).filter(|&r| (statement.matches)(r)).count();
        assert!(
            OBJECTS * BLOCKS_PER_GROUP * ROWS_PER_BLOCK / 8 * matching_kinds > BATCH_ROWS,
            "{sql}"
        );
        let survives = |b: usize| ts_of(0, (b + 1) * ROWS_PER_BLOCK - 1) >= statement.window_start;
        let surviving = OBJECTS * (0..BLOCKS_PER_OBJECT).filter(|&b| survives(b)).count();
        let older = OBJECTS
            * (0..(GROUPS - 1) * BLOCKS_PER_GROUP)
                .filter(|&b| survives(b))
                .count();
        assert_eq!(older as u64, statement.blocks_skipped_before_fetch, "{sql}");

        let cache_dir = tempfile::tempdir().expect("tempdir");
        let tail = server(
            &built,
            &[
                "--cache-dir",
                cache_dir.path().to_str().expect("utf-8 cache dir"),
                "--cache-max-bytes",
                "268435456",
                "--cache-admit",
                "tail",
            ],
        )
        .await;

        let cold = post_sql(&tail.app, sql).await;
        let (cold_units, cold_tails) = tail.take_data_gets(&objects);
        let hot = post_sql(&tail.app, sql).await;
        let (hot_units, hot_tails) = tail.take_data_gets(&objects);
        let oracle = post_sql(&uncached.app, sql).await;

        // Rows: the fixture's answer, and the uncached server's.
        let want_bodies: Vec<String> = want.into_iter().map(|row| row.1).collect();
        assert_eq!(bodies(&cold), want_bodies, "{sql}");
        assert_eq!(
            cold["data"], oracle["data"],
            "{sql}: the rows of the server with no cache"
        );
        assert_eq!(hot["data"], cold["data"], "{sql}: both runs' rows");

        // The route's counters, on both runs.
        for (run, value) in [("cold", &cold), ("hot", &hot)] {
            for (key, pinned) in [
                (
                    "blocksSkippedBeforeFetch",
                    statement.blocks_skipped_before_fetch,
                ),
                ("thresholdUnitsFetched", OBJECTS as u64),
                ("thresholdUnitsDecoded", OBJECTS as u64),
                (
                    "segmentsSkippedByThreshold",
                    (OBJECTS * (GROUPS - 1)) as u64,
                ),
                ("unplannedSegmentsOpened", 0),
            ] {
                assert_eq!(
                    pruning(value, key),
                    pinned,
                    "{sql}: {run} {key}: {}",
                    stats(value)
                );
            }
            // Every surviving block is decoded, skipped after its fetch or
            // skipped before it, once.
            assert_eq!(
                pruning(value, "blocksScanned")
                    + pruning(value, "blocksSkippedByThreshold")
                    + pruning(value, "blocksSkippedBeforeFetch"),
                surviving as u64,
                "{sql}: {run}: {}",
                stats(value)
            );
        }
        // Off the route nothing is skipped before a fetch, so the pinned
        // figure is the route's and not the fixture's.
        assert_eq!(
            pruning(&oracle, "blocksSkippedBeforeFetch"),
            0,
            "{sql}: {}",
            stats(&oracle)
        );

        // The units the store saw fetched: one run per object, inside its
        // newest row group. No byte of an older row group was read.
        assert_eq!(cold_units.len(), OBJECTS, "{sql}: {cold_units:?}");
        for object in objects.values() {
            let runs: Vec<&Get> = cold_units.iter().filter(|g| g.key == object.key).collect();
            assert_eq!(runs.len(), 1, "{sql}: one unit run per object: {runs:?}");
            let (start, end) = object.newest_group();
            assert!(
                start <= runs[0].start && runs[0].end <= end,
                "{sql}: {:?} lies inside the newest row group {start}..{end}",
                runs[0]
            );
        }
        let unit_bytes = wire_bytes(&cold_units);
        let tail_bytes = wire_bytes(&cold_tails);
        assert!(tail_bytes > 0, "{sql}: the cold plan read tail sections");
        for (name, field, figure) in [
            ("scan", "thresholdUnitWireBytes", unit_bytes),
            ("scan", "thresholdUnitGetRequests", OBJECTS as u64),
            ("scan", "s3GetWireBytes", unit_bytes),
            ("scan", "unplannedWireBytes", 0),
            ("scan", "unplannedGetRequests", 0),
            ("plan", "tailSectionWireBytes", tail_bytes),
            ("plan", "s3GetWireBytes", tail_bytes),
            ("plan", "wholeObjectWireBytes", 0),
        ] {
            assert_eq!(
                phase(&cold, name, field),
                figure,
                "{sql}: cold {name}.{field}: {}",
                stats(&cold)
            );
        }

        // The second run: the plan's tail bytes come from the cache, every
        // unit byte from the store.
        assert_eq!(hot_tails, Vec::new(), "{sql}: the hot plan fetches nothing");
        assert_eq!(
            sorted(hot_units),
            sorted(cold_units),
            "{sql}: the hot run fetches the same unit runs"
        );
        for (name, field, figure) in [
            ("plan", "tailSectionWireBytes", 0),
            ("plan", "s3GetWireBytes", 0),
            ("plan", "wholeObjectWireBytes", 0),
            ("plan", "cacheServedBytes", tail_bytes),
            ("scan", "thresholdUnitWireBytes", unit_bytes),
            ("scan", "thresholdUnitGetRequests", OBJECTS as u64),
            ("scan", "s3GetWireBytes", unit_bytes),
        ] {
            assert_eq!(
                phase(&hot, name, field),
                figure,
                "{sql}: hot {name}.{field}: {}",
                stats(&hot)
            );
        }
        // What the cache holds: some tail extent of every object, and no
        // range that shares a byte with BLOCKS.
        let admitted = admitted_keys(cache_dir.path());
        for object in objects.values() {
            let own: Vec<&([u8; 32], u64, u64)> = admitted
                .iter()
                .filter(|(hash, _, _)| *hash == object.content_hash)
                .collect();
            assert!(!own.is_empty(), "{sql}: tail extents were admitted");
            for (_, offset, len) in own {
                assert!(
                    !object.reaches_blocks(*offset, offset + len),
                    "{sql}: key ({offset}, {len}) reaches into BLOCKS {:?}",
                    object.blocks
                );
            }
        }

        // The route decision. The plan line carries the depth the refusal
        // compares with the partition count; the counter is on the executed
        // plan, which the endpoint does not render.
        let plan = explained(&tail.executor, sql).await;
        let line = scan_line(&plan, sql);
        for part in [
            format!("partitions={PARTITIONS},"),
            "topk_threshold=ts DESC".to_string(),
            format!("overlap_depth={OBJECTS}"),
        ] {
            assert!(line.contains(&part), "{sql}: no {part} in {line}");
        }
        assert!(
            !cold.to_string().contains("fast_path_rejected"),
            "{sql}: the response names no fast-path rejection: {}",
            stats(&cold)
        );
        let (status, refused) = post(&tail.app, &format!("EXPLAIN ANALYZE {sql}")).await;
        assert!(
            status.is_client_error(),
            "{sql}: the endpoint refuses EXPLAIN: {status} {refused}"
        );
        let run = analyzed(&tail.executor, sql).await;
        let line = scan_line(&run, sql);
        assert!(
            scan_metric(line, statement.rejection) > 0,
            "{sql}: no {} in {line}",
            statement.rejection
        );
        assert_eq!(
            scan_metric(line, REJECTED_TOPK) > 0,
            statement.rejection == REJECTED_TOPK,
            "{sql}: {line}"
        );
        let run = analyzed(&uncached.executor, sql).await;
        let line = scan_line(&run, sql);
        assert_eq!(scan_metric(line, REJECTED_TOPK), 0, "{sql}: {line}");
        assert!(!line.contains("overlap_depth="), "{sql}: {line}");
    }
}
