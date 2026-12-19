//! Issue #5335: a full-drain scan on the predicate-free full-window fast path
//! (no pushed fetch, no limit hint, no confirmed TopK) takes its segments from
//! one shared queue published largest object first, instead of dealing
//! relevant segment `j` to partition `j % n`.
//!
//! These tests drive the change through the SQL planner and DataFusion's own
//! execution of every partition, over a corpus whose objects differ in size
//! and outnumber the partitions. Each statement is run twice, once as the
//! full drain and once with a `LIMIT` no partition reaches, which pushes a
//! fetch into the scan and so keeps the static deal; the two must return the
//! same rows and issue the same GETs, object by object, on both read routes
//! (one whole-object GET, or the ranged probe-and-sections protocol).
//!
//! Which partition takes which segment, the take-next property, the order
//! the queue hands segments out in and the shapes that keep the static deal
//! are pinned in `crates/ravel-sql/src/logs_scan/scan.rs`
//! (`fast_path_prefetch_tests`), where a partition's stream can be driven on
//! its own.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use ravel_catalog::{SegmentLevel, SegmentRef, Snapshot};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{LogSegmentFetcher, PhaseAccounting};
use ravel_sql::{
    CeilingBreach, LogsTableProvider, SessionTable, SpillDecision, SqlConfig, TenantDelegatingPool,
    TenantMemoryAccountant, build_session,
};
use ravel_types::TenantHash;
use ravel_types::accounting::QueryAccounting;
use uuid::Uuid;

const TENANT: [u8; 16] = [11u8; 16];
const TS_BASE: i64 = 1_700_000_000_000_000_000;
/// Segment `s` holds `ts` values from `s * SPAN`.
const SPAN: i64 = 1_000;
const RECORDS_PER_BLOCK: usize = 4;
/// A `LIMIT` above every corpus's row count: it pushes a fetch into the scan
/// and so selects the static deal, and stops nothing.
const NO_LIMIT: usize = 1_000_000;

/// Records in segment `s`: unequal across segments, so objects differ in
/// size and the largest-first order is not the snapshot order.
fn records_in(s: usize) -> usize {
    3 + (s * 7) % 11
}

fn segment_records(s: usize) -> Vec<LogRecord> {
    let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
    (0..records_in(s))
        .map(|i| {
            let ts = TS_BASE + s as i64 * SPAN + i as i64;
            LogRecord {
                stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: format!("seg{s} row{i} {}", "payload ".repeat(8)),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: vec![("k".to_string(), AttrValue::Str(format!("v{s}-{i}")))],
            }
        })
        .collect()
}

async fn write_segment(store: &dyn ObjectStoreBackend, s: usize) -> SegmentRef {
    let recs = segment_records(s);
    let cfg = RlogConfig {
        block_target_records: RECORDS_PER_BLOCK,
        ..RlogConfig::default()
    };
    let mut w = RlogWriter::new(
        cfg,
        ObjectIdentity {
            tenant_hash: TENANT,
            shard: 0,
            writer_id: [5u8; 16],
            writer_epoch: 1,
            writer_seq: s as u64 + 1,
        },
    );
    for r in &recs {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    let key = format!("logs/drain{s}.rlog");
    let size = bytes.len() as u64;
    let content_hash = *blake3::hash(&bytes).as_bytes();
    store
        .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put");
    SegmentRef {
        data_object_key: key,
        object_size: size,
        min_event_ts_ns: recs.iter().map(|r| r.ts_ns).min().expect("records"),
        max_event_ts_ns: recs.iter().map(|r| r.ts_ns).max().expect("records"),
        ingest_hour_bucket: 0,
        sample_count: recs.len() as u64,
        series_count: 1,
        shard: 0,
        content_hash,
        writer_id: Uuid::from_u128(5),
        writer_epoch: 1,
        writer_seq: s as u64 + 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

/// Records the key of every GET, in call order.
struct CountingStore {
    inner: MemoryStore,
    gets: Mutex<Vec<String>>,
}

impl CountingStore {
    fn gets_per_key(&self) -> BTreeMap<String, usize> {
        let mut out = BTreeMap::new();
        for key in self.gets.lock().unwrap().iter() {
            *out.entry(key.clone()).or_insert(0) += 1;
        }
        out
    }
}

#[async_trait]
impl ObjectStoreBackend for CountingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.gets.lock().unwrap().push(key.to_string());
        self.inner.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// How the fetcher reads each segment the fast path opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// One whole-object GET per segment (the default thresholds, which every
    /// object here is under).
    Whole,
    /// The ranged protocol: a suffix probe, then GETs for the sections and
    /// the projected column chunks.
    Ranged,
}

/// What one statement did.
struct Run {
    /// The output, rendered and sorted line by line, so two runs that return
    /// the same rows in another order compare equal.
    lines: Vec<String>,
    rows: usize,
    gets: BTreeMap<String, usize>,
    plan: Arc<dyn ExecutionPlan>,
    explain: String,
}

impl Run {
    fn scan_metric(&self, name: &str) -> usize {
        scan_metric(&self.plan, |m| m == name)
    }
}

fn scan_metric(plan: &Arc<dyn ExecutionPlan>, wanted: impl Fn(&str) -> bool + Copy) -> usize {
    let mut out = 0;
    if plan.name() == "LogsScanExec"
        && let Some(set) = plan.metrics()
    {
        out += set
            .iter()
            .filter(|m| m.labels().is_empty() && wanted(m.value().name()))
            .map(|m| m.value().as_usize())
            .sum::<usize>();
    }
    for child in plan.children() {
        out += scan_metric(child, wanted);
    }
    out
}

fn session(provider: LogsTableProvider, partitions: usize) -> SessionContext {
    let mut config = SqlConfig::default();
    config.engine.fetch_concurrency = partitions;
    config.engine.sql_partition_count = Some(partitions);
    let pool = Arc::new(TenantDelegatingPool::new(
        1 << 30,
        TenantMemoryAccountant::new(1 << 30),
        CeilingBreach::new(),
        QueryAccounting::new(),
    ));
    build_session(
        &config,
        pool,
        SessionTable::Logs(Arc::new(provider)),
        false,
        SpillDecision::Disabled,
        &ravel_sql::SessionPrincipal::without_capabilities(TenantHash([0u8; 16])),
    )
    .expect("session builds")
}

async fn snapshot(store: &dyn ObjectStoreBackend, segments: usize) -> Snapshot {
    let mut refs = Vec::with_capacity(segments);
    for s in 0..segments {
        refs.push(write_segment(store, s).await);
    }
    Snapshot {
        segments: refs,
        ..Snapshot::default()
    }
}

async fn run(sql: &str, segments: usize, partitions: usize, route: Route) -> Run {
    let store = Arc::new(CountingStore {
        inner: MemoryStore::new(),
        gets: Mutex::new(Vec::new()),
    });
    let snapshot = snapshot(store.as_ref(), segments).await;
    let backend = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let fetcher = match route {
        Route::Whole => LogSegmentFetcher::new(backend),
        Route::Ranged => LogSegmentFetcher::new(backend)
            .with_block_range_threshold(0)
            .with_suffix_len(256),
    };
    let provider = LogsTableProvider::new(
        snapshot,
        TenantHash(TENANT),
        fetcher,
        PhaseAccounting::pooled_over(&QueryAccounting::new()),
    );
    let ctx = session(provider, partitions);
    let plan = ctx
        .sql(sql)
        .await
        .expect("statement plans")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .expect("statement runs");
    let rendered = pretty_format_batches(&batches)
        .expect("rows render")
        .to_string();
    let mut lines: Vec<String> = rendered
        .lines()
        .filter(|l| l.starts_with("| "))
        .map(str::to_string)
        .collect();
    lines.sort();
    let explain = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string();
    Run {
        lines,
        rows: batches.iter().map(|b| b.num_rows()).sum(),
        gets: store.gets_per_key(),
        plan,
        explain,
    }
}

/// The full drain and the static deal over the same corpus: the same rows,
/// and the same GETs object by object, on the route asked for. Both take the
/// fast path, and every segment is opened once.
async fn drain_matches_the_static_deal(segments: usize, partitions: usize, route: Route) {
    let what = format!("{segments} segments, {partitions} partitions, {route:?}");
    let base = "SELECT ts, body FROM logs";
    let drain = run(base, segments, partitions, route).await;
    let dealt = run(
        &format!("{base} LIMIT {NO_LIMIT}"),
        segments,
        partitions,
        route,
    )
    .await;
    // The scan's display does not show a pushed fetch; its prefetch share
    // does. A fetch turns the prefetch off, a share of 1 on each partition,
    // and only a fetch-free scan prefetches at 2 or more.
    assert!(
        drain.scan_metric("prefetch_share") >= 2 * partitions
            && dealt.scan_metric("prefetch_share") == partitions,
        "{what}: the full drain carries no fetch and the static deal does: {} {}",
        drain.scan_metric("prefetch_share"),
        dealt.scan_metric("prefetch_share"),
    );
    let total: usize = (0..segments).map(records_in).sum();
    assert_eq!(drain.rows, total, "{what}: every row");
    assert_eq!(dealt.rows, total, "{what}: every row");
    assert_eq!(drain.lines, dealt.lines, "{what}: the static deal's rows");
    for r in [&drain, &dealt] {
        assert_eq!(
            scan_metric(&r.plan, |m| m.starts_with("fast_path_rejected")),
            0,
            "{what}: the fast path runs"
        );
        assert_eq!(
            r.scan_metric("segments_opened"),
            segments,
            "{what}: each segment opened once"
        );
        let ranged = r.scan_metric("fast_path_ranged_segments");
        match route {
            Route::Whole => assert_eq!(ranged, 0, "{what}: whole-object opens"),
            Route::Ranged => assert_eq!(ranged, segments, "{what}: ranged opens"),
        }
    }
    assert_eq!(
        drain.gets.len(),
        segments,
        "{what}: every segment is read: {:?}",
        drain.gets
    );
    if route == Route::Whole {
        assert!(
            drain.gets.values().all(|&n| n == 1),
            "{what}: one GET per object: {:?}",
            drain.gets
        );
    }
    assert_eq!(
        drain.gets, dealt.gets,
        "{what}: the full drain issues the static deal's GETs, object by object"
    );
}

/// Every relevant segment is opened exactly once across all partitions, at
/// one, two, three and five partitions, over as many segments as partitions
/// and over many more, on both read routes; the rows and the per-object GET
/// counts equal the static deal's. Driven through the SQL planner, the
/// physical plan DataFusion builds for the statement and `collect` over
/// every partition.
///
/// Fails against a queue that loses a segment (rows and GETs are missing)
/// or hands one out twice (a key is read twice on the whole-object route,
/// `segments_opened` exceeds the segment count), and against a read route
/// that changes when a segment is taken from the queue rather than dealt
/// (the per-object GET counts differ on the ranged route).
#[tokio::test]
async fn a_full_drain_opens_every_segment_once_and_reads_what_the_static_deal_reads() {
    for partitions in [1usize, 2, 3, 5] {
        for segments in [partitions, 4 * partitions + 1] {
            for route in [Route::Whole, Route::Ranged] {
                drain_matches_the_static_deal(segments, partitions, route).await;
            }
        }
    }
}

/// The searchbench Q16/Q27 shape, `SELECT count(*) FROM logs WHERE
/// regexp_like(body, ...)`, through the SQL planner: the scan takes the
/// predicate-free fast path as a full drain (the regex reaches the scan as a
/// route-neutral content arm, which no block prune can serve, and no fetch,
/// limit hint or TopK reaches the scan), opens every segment once and
/// counts the right rows.
#[tokio::test]
async fn a_regexp_count_runs_the_full_drain() {
    const SEGMENTS: usize = 9;
    const PARTITIONS: usize = 3;
    let r = run(
        "SELECT count(*) FROM logs WHERE regexp_like(body, 'row[12] ')",
        SEGMENTS,
        PARTITIONS,
        Route::Whole,
    )
    .await;
    let expected: usize = (0..SEGMENTS)
        .map(|s| (0..records_in(s)).filter(|&i| i == 1 || i == 2).count())
        .sum();
    let counts: Vec<usize> = r
        .lines
        .iter()
        .filter_map(|l| l.trim_matches(|c| c == '|' || c == ' ').parse().ok())
        .collect();
    assert_eq!(counts, vec![expected], "the count, from the fixture");
    assert_eq!(
        scan_metric(&r.plan, |m| m.starts_with("fast_path_rejected")),
        0,
        "the fast path runs:\n{}",
        r.explain
    );
    // No fetch (which would turn the prefetch off), no limit hint, no TopK.
    assert!(
        r.scan_metric("prefetch_share") >= 2 * PARTITIONS,
        "{}",
        r.explain
    );
    assert!(!r.explain.contains("limit_hint"), "{}", r.explain);
    assert!(!r.explain.contains("topk_threshold"), "{}", r.explain);
    assert_eq!(r.scan_metric("segments_opened"), SEGMENTS);
    assert!(r.gets.values().all(|&n| n == 1), "{:?}", r.gets);
    assert_eq!(r.gets.len(), SEGMENTS);
}
