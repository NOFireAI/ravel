//! `--cache-admit tail` (ADR-5087 decision 1, issue #5100) through the server's
//! SQL entry point: the engine config comes from the parsed `Cli` through
//! `query_budgets` and `apply_to_engine`, the cache from `store::build_cache`,
//! and the statements run through `build_sql_state`'s router, so the logs
//! fetcher under test is the one the server builds.
//!
//! The fixture: six RLOG objects of sixteen blocks in four row groups, more
//! objects than the two SQL partitions, every object above the plan's
//! whole-object bound. A short-tail object's suffix probe reaches into
//! BLOCKS; a long-tail object's BLOOM outgrows the probe, so its probe lies
//! after BLOCKS. The cache has a disk tier, whose file names carry every
//! admitted key's offset and length, so the test can list what was admitted.
//!
//! A `has_word` statement plans each object from its tail sections and scans
//! BLOCKS ranges; an equality on the undeclared `zone` attribute makes the
//! plan read BLOCKS bytes itself. Each runs twice. Under `tail` the second
//! `has_word` run is served its long-tail objects' tail extents from the cache,
//! fetches each short-tail object's probe again and still fetches every BLOCKS
//! byte, and the second equality run fetches every plan BLOCKS byte again.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use clap::Parser;
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::footer::{self, kind};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::http::StaticBearerTokenResolver;
use ravel_server::Cli;
use ravel_server::config::HostProfile;
use ravel_server::query::{build_catalog, build_sql_state};
use ravel_server::store::build_cache;
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantId};
use serde_json::Value;
use tower::ServiceExt;
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const NOW_NS: i64 = 4 * NS_PER_HOUR;
const OBJECTS: usize = 6;
const ROWS_PER_BLOCK: usize = 100;
const BLOCKS_PER_OBJECT: usize = 16;
const BLOCKS_PER_GROUP: usize = 4;
const TOKEN: &str = "acme-token";

const HAS_WORD: &str = "SELECT ts, body FROM logs WHERE has_word(body, 'timeout') ORDER BY ts";
const UNDECLARED_EQUALITY: &str = "SELECT COUNT(*) FROM logs WHERE attrs['zone'] = 'a'";

/// See `build_sql_state`'s default `SystemClock`: a clock frozen at
/// [`NOW_NS`] keeps the epoch-start window an ordinary four hours.
struct FixedClock;
impl ravel_ingest::Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

/// Pseudo-random lower-case filler words (splitmix64), 24 characters each,
/// so compression cannot fold the body away and no filler is a search term.
fn filler(seed: u64, words: usize) -> String {
    const ALPHABET: &[u8; 36] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut state = seed;
    let mut out = String::new();
    for w in 0..words {
        if w > 0 {
            out.push(' ');
        }
        for _ in 0..24 {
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

/// Filler words per row of an object whose tail sections are shorter than
/// its suffix probe, so the probe reaches into BLOCKS.
const SHORT_TAIL_WORDS: usize = 12;
/// Filler words per row of an object whose tail sections outgrow its suffix
/// probe, so the probe lies after BLOCKS (each test asserts it).
const LONG_TAIL_WORDS: usize = 120;

/// Row `i` of block `b` of object `n`, `words` filler words long: `timeout`
/// only in block 6, so bloom keeps one row group of four.
fn log_record(n: usize, b: usize, i: usize, words: usize) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let ts = ((n * BLOCKS_PER_OBJECT + b) * ROWS_PER_BLOCK + i + 1) as i64;
    let seed = ((n as u64) << 40) | ((b as u64) << 20) | i as u64;
    let term = if b == 6 && i.is_multiple_of(10) {
        "timeout "
    } else {
        ""
    };
    LogRecord {
        stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: format!("{term}{}", filler(seed, words)),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![("zone".to_string(), AttrValue::Str("a".to_string()))],
    }
}

/// One published object: its size and BLOCKS extent.
struct Published {
    size: u64,
    blocks: (u64, u64),
}

impl Published {
    /// The server's suffix probe for this object, `[start, size)`.
    fn probe(&self) -> (u64, u64) {
        let len = ravel_query::derive_suffix_len(self.size).min(self.size);
        (self.size - len, self.size)
    }

    /// Whether `[offset, offset + len)` shares a byte with BLOCKS.
    fn reaches_blocks(&self, offset: u64, len: u64) -> bool {
        offset < self.blocks.1 && self.blocks.0 < offset + len
    }
}

/// Publish object `n`, `words` filler words per row, and its `Signal::Logs`
/// commit record, as the log shard actor does (see
/// `cache_attachment_logs.rs`).
async fn publish_object(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    n: usize,
    words: usize,
) -> ([u8; 32], Published) {
    let tenant_hash = tenant.hash();
    let records: Vec<LogRecord> = (0..BLOCKS_PER_OBJECT)
        .flat_map(|b| (0..ROWS_PER_BLOCK).map(move |i| log_record(n, b, i, words)))
        .collect();
    let writer_id = Uuid::new_v4();
    let identity = ObjectIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.into_bytes(),
        writer_epoch: 1,
        writer_seq: n as u64 + 1,
    };
    let mut writer = RlogWriter::new(
        RlogConfig {
            block_target_records: ROWS_PER_BLOCK,
            group_target_blocks: BLOCKS_PER_GROUP,
            ..RlogConfig::default()
        },
        identity,
    );
    for rec in &records {
        writer.push(rec.clone()).expect("push log record");
    }
    let bytes = writer.finish().expect("finish rlog object");
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
    let parsed = footer::open(&bytes).expect("footer");
    let blocks = parsed.section(kind::BLOCKS).expect("BLOCKS section");
    let published = Published {
        size: bytes.len() as u64,
        blocks: (blocks.offset, blocks.offset + blocks.len),
    };

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: n as u64 + 1,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count: 1,
        min_event_ts_ns: records.iter().map(|r| r.ts_ns).min().expect("records"),
        max_event_ts_ns: records.iter().map(|r| r.ts_ns).max().expect("records"),
        min_ingest_ts_ns: records.iter().map(|r| r.ts_ns).min().expect("records"),
        max_ingest_ts_ns: records.iter().map(|r| r.ts_ns).max().expect("records"),
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("valid log commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put log data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish log commit");
    (content_hash, published)
}

/// The server's SQL router over one published object per entry of `words`
/// (its filler words per row), built from `flags` the way `start` builds it,
/// and the published objects by content hash.
async fn server(
    flags: &[&str],
    cache_dir: &Path,
    words: &[usize],
) -> (Router, BTreeMap<[u8; 32], Published>) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme");
    let mut objects = BTreeMap::new();
    for (n, &words) in words.iter().enumerate() {
        let (hash, published) = publish_object(store.as_ref(), &tenant, n, words).await;
        objects.insert(hash, published);
    }

    let dir = cache_dir.to_str().expect("utf-8 cache dir");
    let mut argv = vec![
        "ravel-server",
        "--cache-dir",
        dir,
        "--cache-max-bytes",
        "268435456",
        // Every object above the plan's whole-object bound, so the plan
        // reads tail sections and the scan reads BLOCKS ranges.
        "--logs-fetch-policy",
        "byte-minimal",
        "--logs-block-range-threshold",
        "1",
        "--logs-request-cost-bytes",
        "1024",
        "--sql-partition-count",
        "2",
    ];
    argv.extend_from_slice(flags);
    let cli = Cli::try_parse_from(argv).expect("flags parse");
    cli.validate().expect("flags validate");
    let resolved = cli
        .resolve_performance(HostProfile::detect())
        .expect("performance defaults resolve");
    let engine_config = cli
        .query_budgets(&resolved)
        .expect("budgets resolve")
        .apply_to_engine(ravel_query::EngineConfig::default())
        .expect("engine config");
    let cache = build_cache(&cli, resolved.cache_max_bytes).expect("cache enabled");
    assert!(
        matches!(cache, ravel_query::ReadCache::Tiered(_)),
        "--cache-dir builds the tiered cache"
    );

    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), tenant);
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
        Some(cache),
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
    (ravel_server::sql::router(sql_state), objects)
}

async fn post_sql(app: &Router, query: &str) -> Value {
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
    assert_eq!(status, StatusCode::OK, "{query}: {value}");
    // The rows, and the stats cut down to the phases, so a failure message
    // prints the figures under test rather than every row body.
    serde_json::json!({
        "rows": value["data"]["rows"],
        "stats": { "phases": value["stats"]["phases"] },
    })
}

/// `stats.phases[name][field]`.
fn phase(value: &Value, name: &str, field: &str) -> u64 {
    value["stats"]["phases"]
        .as_array()
        .expect("phases")
        .iter()
        .find(|p| p["phase"] == name)
        .unwrap_or_else(|| panic!("no {name} phase in {value}"))[field]
        .as_u64()
        .unwrap_or_else(|| panic!("{name}.{field} is a u64 in {value}"))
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

/// No key the cache's disk tier holds shares a byte with its object's BLOCKS
/// section (ADR-5087 decision 1), and every object whose probe lies after
/// BLOCKS has some key admitted. An object whose probe reaches into BLOCKS
/// may have none: its probe carried every tail section the plan read.
fn assert_no_key_reaches_blocks(cache_dir: &Path, objects: &BTreeMap<[u8; 32], Published>) {
    let keys = admitted_keys(cache_dir);
    for (hash, object) in objects {
        let own: Vec<&([u8; 32], u64, u64)> = keys.iter().filter(|(h, _, _)| h == hash).collect();
        let (start, end) = object.probe();
        if !object.reaches_blocks(start, end - start) {
            assert!(
                !own.is_empty(),
                "a long-tail object has tail extents admitted"
            );
        }
        for (_, offset, len) in own {
            assert!(
                !object.reaches_blocks(*offset, *len),
                "key ({offset}, {len}) reaches into BLOCKS {:?} of a {}-byte object",
                object.blocks,
                object.size
            );
        }
    }
}

#[tokio::test]
async fn cache_admit_tail_serves_tails_and_never_blocks() {
    let cache_dir = tempfile::tempdir().expect("tempdir");
    let (app, objects) = server(
        &["--cache-admit", "tail"],
        cache_dir.path(),
        &[LONG_TAIL_WORDS; OBJECTS],
    )
    .await;
    // Precondition: every object's suffix probe lies after BLOCKS, so the
    // scope admits every plan extent and a repeat fetches no tail byte.
    for object in objects.values() {
        let (start, end) = object.probe();
        assert!(
            !object.reaches_blocks(start, end - start),
            "probe {start}..{end} of a {}-byte object lies after BLOCKS {:?}",
            object.size,
            object.blocks
        );
    }

    let first = post_sql(&app, HAS_WORD).await;
    let second = post_sql(&app, HAS_WORD).await;
    assert_eq!(
        first["rows"], second["rows"],
        "both runs return the same rows"
    );
    assert_eq!(
        first["rows"].as_array().map(Vec::len),
        Some(OBJECTS * ROWS_PER_BLOCK / 10),
        "every tenth row of block 6 of each object matches"
    );
    // Preconditions: the first run read tail sections in the plan and BLOCKS
    // ranges in the scan, and read no BLOCKS byte in the plan.
    let first_tail = phase(&first, "plan", "tailSectionWireBytes");
    let first_scan = phase(&first, "scan", "s3GetWireBytes");
    assert!(first_tail > 0, "first run read tail sections: {first}");
    assert!(first_scan > 0, "first run read BLOCKS ranges: {first}");
    assert_eq!(phase(&first, "plan", "wholeObjectWireBytes"), 0, "{first}");

    // The second run's tail extents come from the cache.
    assert_eq!(
        phase(&second, "plan", "tailSectionWireBytes"),
        0,
        "second run's plan tail sections are served from the cache: {second}"
    );
    assert!(
        phase(&second, "plan", "cacheServedBytes") > 0,
        "second run's plan is served from the cache: {second}"
    );
    // ...and none of its BLOCKS bytes do: the scan fetches what the first run
    // fetched, and is served from the cache only what the first run's scan
    // was (the tail extents its own plan admitted moments before).
    assert_eq!(
        phase(&second, "scan", "s3GetWireBytes"),
        first_scan,
        "second run fetches every BLOCKS byte the first fetched: first {first}, second {second}"
    );
    assert_eq!(
        phase(&second, "scan", "cacheServedBytes"),
        phase(&first, "scan", "cacheServedBytes"),
        "first {first}, second {second}"
    );

    // A plan that reads BLOCKS bytes itself pays them again on the repeat.
    let first = post_sql(&app, UNDECLARED_EQUALITY).await;
    let second = post_sql(&app, UNDECLARED_EQUALITY).await;
    assert_eq!(first["rows"], second["rows"]);
    let first_whole = phase(&first, "plan", "wholeObjectWireBytes");
    assert!(first_whole > 0, "the plan reads BLOCKS bytes: {first}");
    assert_eq!(
        phase(&second, "plan", "wholeObjectWireBytes"),
        first_whole,
        "second run fetches every plan BLOCKS byte again: first {first}, second {second}"
    );

    // What was admitted: some extent of every object, and nothing that
    // reaches into BLOCKS.
    assert_no_key_reaches_blocks(cache_dir.path(), &objects);
}

/// ADR-5087 decision 1 as issue #5100's fix round settles it: under `tail` a
/// suffix probe is admitted only when the footer it carries shows the probe
/// lies after BLOCKS. Three objects have tail sections shorter than the probe
/// window, so their probe reaches into BLOCKS; three have a longer tail. The
/// repeat fetches exactly the three short-tail probes again, one GET each,
/// and is served every long-tail object's plan from the cache; no admitted
/// key shares a byte with BLOCKS.
///
/// Admitting every probe whole (the first round's rule) makes the repeat's
/// tail bytes 0; admitting no probe at all makes them include the long-tail
/// probes too. Both fail the exact figure below.
#[tokio::test]
async fn cache_admit_tail_refetches_a_probe_that_reaches_blocks() {
    let cache_dir = tempfile::tempdir().expect("tempdir");
    let words = [
        SHORT_TAIL_WORDS,
        LONG_TAIL_WORDS,
        SHORT_TAIL_WORDS,
        LONG_TAIL_WORDS,
        SHORT_TAIL_WORDS,
        LONG_TAIL_WORDS,
    ];
    let (app, objects) = server(&["--cache-admit", "tail"], cache_dir.path(), &words).await;
    let mut short_probe_bytes = 0;
    let mut short = 0;
    for object in objects.values() {
        let (start, end) = object.probe();
        if object.reaches_blocks(start, end - start) {
            short += 1;
            short_probe_bytes += end - start;
        }
    }
    assert_eq!(
        short, 3,
        "precondition: exactly the three short-tail objects' probes reach into BLOCKS"
    );

    let first = post_sql(&app, HAS_WORD).await;
    let second = post_sql(&app, HAS_WORD).await;
    assert_eq!(first["rows"], second["rows"]);
    assert_eq!(
        first["rows"].as_array().map(Vec::len),
        Some(words.len() * ROWS_PER_BLOCK / 10)
    );
    assert!(phase(&first, "plan", "tailSectionWireBytes") > short_probe_bytes);
    assert_eq!(
        phase(&second, "plan", "tailSectionWireBytes"),
        short_probe_bytes,
        "the repeat fetches the three short-tail probes again and nothing else: {second}"
    );
    assert_eq!(
        phase(&second, "plan", "tailSectionGetRequests"),
        short,
        "one probe GET per short-tail object: {second}"
    );
    assert_no_key_reaches_blocks(cache_dir.path(), &objects);
}

/// The default scope is today's: the same repeat is served its BLOCKS bytes
/// from the cache. The contrast that makes the `tail` assertions above
/// depend on the flag rather than on the fixture.
#[tokio::test]
async fn cache_admit_all_serves_blocks_on_the_repeat() {
    let cache_dir = tempfile::tempdir().expect("tempdir");
    let (app, _) = server(&[], cache_dir.path(), &[SHORT_TAIL_WORDS; OBJECTS]).await;
    let first = post_sql(&app, HAS_WORD).await;
    let second = post_sql(&app, HAS_WORD).await;
    assert!(phase(&first, "scan", "s3GetWireBytes") > 0, "{first}");
    assert_eq!(phase(&second, "scan", "s3GetWireBytes"), 0, "{second}");
    assert_eq!(
        phase(&second, "plan", "tailSectionWireBytes"),
        0,
        "{second}"
    );

    let first = post_sql(&app, UNDECLARED_EQUALITY).await;
    let second = post_sql(&app, UNDECLARED_EQUALITY).await;
    assert!(phase(&first, "plan", "wholeObjectWireBytes") > 0, "{first}");
    assert_eq!(
        phase(&second, "plan", "wholeObjectWireBytes"),
        0,
        "{second}"
    );
}
