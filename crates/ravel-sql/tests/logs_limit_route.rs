//! ADR-2677, limited-scan amendment (issue #5467): a logs scan whose `LIMIT`
//! is below the rows of its sub-bound segments opens them without a plan read
//! at every partition count. Every other scan off the threshold route still
//! needs one such segment per partition.
//!
//! Each statement runs through a real [`SqlExecutor`] over published objects,
//! and the figures are the rendered `stats.pruning` and `stats.phases`.
//!
//! FLIPS, in `skips_sub_bound_plans` (`src/logs_scan/plan.rs`), with the test
//! each one fails:
//!
//! - `needed = if threshold_route` alone (one segment per partition):
//!   `limited_scan_reads_no_whole_object_in_plan`.
//! - `may_end_early = limit.is_some()` (any limit):
//!   `limit_at_or_above_segment_rows_keeps_the_plan`.
//! - `rows` summed over every segment of the scan:
//!   `the_limit_is_compared_with_the_sub_bound_rows_only`.
//! - `may_end_early` true with no limit: `a_full_scan_and_an_aggregate_keep_the_plan`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record as commit_record};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{LogSegmentFetcher, SegmentFetcher};
use ravel_sql::{
    DeclaredColumn, DeclaredType, SpanSegmentFetcher, SqlConfig, SqlExecutor, SqlRequest,
    StaticDeclaredColumns, stats_json,
};
use ravel_types::{Signal, TenantId, TimeRange};
use serde_json::Value;
use uuid::Uuid;

/// Q81's sub-bound segment count (issue #5467).
const SEGMENTS: usize = 28;
/// Rows of a small segment, ten blocks of two.
const ROWS: usize = 20;
/// The plan bound: above a small segment, below a large one.
const BOUND: u64 = 64 << 10;
/// A word in the body of one row of segment 3 and of no other row.
const RARE: &str = "solitary";

const STR_KEY: &str = r#"SELECT ts, code, body FROM logs WHERE "service.name" = 'cart'"#;
const I64_KEY: &str = "SELECT ts, code, body FROM logs WHERE code = 1";

/// Records every GET of a data object.
struct RecordingStore {
    inner: Arc<MemoryStore>,
    objects: BTreeMap<String, u64>,
    gets: Mutex<Vec<(String, GetRange)>>,
}

#[async_trait]
impl ObjectStoreBackend for RecordingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        if self.objects.contains_key(key) {
            self.gets.lock().unwrap().push((key.to_string(), range));
        }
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

struct Fixture {
    store: Arc<MemoryStore>,
    tenant: TenantId,
    /// Data object key to size.
    objects: BTreeMap<String, u64>,
}

/// Pseudo-random text, so a large body stays large once compressed.
fn filler(seed: u64, len: usize) -> String {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            char::from(b'a' + ((state >> 33) % 26) as u8)
        })
        .collect()
}

/// Row `row` of segment `seg`: odd rows are service `cart` with `code` 1, even
/// ones `web` with `code` 0.
fn record(seg: usize, row: usize, body_len: usize) -> LogRecord {
    let service = if row % 2 == 1 { "cart" } else { "web" };
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str(service.to_string()),
    )];
    let ts = (seg * 1_000_000 + row) as i64;
    let word = if (seg, row) == (3, 7) { RARE } else { "common" };
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: format!("{word} {}", filler(ts as u64, body_len)),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![("code".to_string(), AttrValue::I64((row % 2) as i64))],
    }
}

impl Fixture {
    /// One published object per entry of `shapes`, its `(rows, body bytes)`.
    async fn new(shapes: &[(usize, usize)]) -> Self {
        let tenant = TenantId::new("limit-route-5467".to_string());
        let store = Arc::new(MemoryStore::new());
        let mut objects = BTreeMap::new();
        for (seg, &(rows, body_len)) in shapes.iter().enumerate() {
            let seq = seg as u64 + 1;
            let mut writer = RlogWriter::new(
                RlogConfig {
                    block_target_records: 2,
                    ..RlogConfig::default()
                },
                ObjectIdentity {
                    tenant_hash: tenant.hash().0,
                    shard: 0,
                    writer_id: [2u8; 16],
                    writer_epoch: 1,
                    writer_seq: seq,
                },
            );
            for row in 0..rows {
                writer.push(record(seg, row, body_len)).expect("push");
            }
            let bytes = writer.finish().expect("finish");
            let (min, max) = (
                (seg * 1_000_000) as i64,
                (seg * 1_000_000 + rows - 1) as i64,
            );
            let rec = commit_record::build(NewCommitRecord {
                tenant_hash: tenant.hash(),
                signal: Signal::Logs,
                shard: 0,
                writer_id: Uuid::from_u128(5_467),
                writer_epoch: 1,
                writer_seq: seq,
                object_size: bytes.len() as u64,
                content_hash: *blake3::hash(&bytes).as_bytes(),
                sample_count: rows as u64,
                series_count: 2,
                min_event_ts_ns: min,
                max_event_ts_ns: max,
                min_ingest_ts_ns: min,
                max_ingest_ts_ns: max,
                segment_format_version: u32::from(ravel_logseg::footer::VERSION),
                created_unix_ns: 10,
                ingest_hour_bucket: 0,
            })
            .expect("valid logs commit record");
            let key = keys::reconstruct_data_key(&rec).expect("logs data key");
            objects.insert(key.clone(), bytes.len() as u64);
            store
                .put(&key, bytes::Bytes::from(bytes), PutOptions::default())
                .await
                .expect("put rlog object");
            publish::publish(store.as_ref(), &rec, &RetryPolicy::default())
                .await
                .expect("publish logs commit record");
        }
        Fixture {
            store,
            tenant,
            objects,
        }
    }

    /// `segments` small objects of [`ROWS`] rows, each under [`BOUND`].
    async fn small(segments: usize) -> Self {
        let fixture = Self::new(&vec![(ROWS, 64); segments]).await;
        assert!(fixture.objects.values().all(|&size| size <= BOUND));
        fixture
    }

    /// `sql` at `partitions` partitions, with a cold read cache.
    async fn run(&self, sql: &str, partitions: usize) -> Run {
        let recording = Arc::new(RecordingStore {
            inner: Arc::clone(&self.store),
            objects: self.objects.clone(),
            gets: Mutex::new(Vec::new()),
        });
        let store: Arc<dyn ObjectStoreBackend> = recording.clone();
        let mut config = SqlConfig::default();
        config.engine.sql_partition_count = Some(partitions);
        let cache = Arc::new(Cache::new(CacheLimits::new(64 << 20, 16_384, 64 << 20)));
        let outcome = SqlExecutor::new(
            Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog")),
            SegmentFetcher::new(Arc::clone(&store)),
            LogSegmentFetcher::new(Arc::clone(&store))
                .with_cache(cache)
                .with_block_range_threshold(BOUND),
            SpanSegmentFetcher::new(Arc::clone(&store)),
            config,
            1 << 30,
        )
        .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(vec![
            DeclaredColumn::new("code", DeclaredType::I64),
            DeclaredColumn::new("service.name", DeclaredType::Str),
        ])))
        .execute(
            self.tenant.hash(),
            &SqlRequest {
                sql: sql.to_string(),
                window: TimeRange {
                    start_ns: 0,
                    end_ns: 1_000_000_000,
                },
                min_tokens: Vec::new(),
                now_ns: 1_000_000_000,
                deadline: std::time::Duration::from_secs(30),
                row_window: false,
                max_rows: None,
                budgets: None,
            },
        )
        .await
        .unwrap_or_else(|e| panic!("{sql} executes: {e}"));
        let json = outcome.output.to_json().expect("rows render");
        let gets = std::mem::take(&mut *recording.gets.lock().unwrap());
        Run {
            rows: json["rows"]
                .as_array()
                .expect("rows array")
                .iter()
                .map(Value::to_string)
                .collect(),
            pruning: stats_json::pruning_json(&outcome.stats),
            phases: stats_json::phase_costs_json(&outcome.phase_accounting),
            gets,
        }
    }
}

struct Run {
    /// Each row rendered as JSON, in result order.
    rows: Vec<String>,
    pruning: Value,
    phases: Vec<Value>,
    gets: Vec<(String, GetRange)>,
}

impl Run {
    fn pruning(&self, key: &str) -> u64 {
        self.pruning[key].as_u64().expect("a count")
    }

    /// `subBoundSegments`, `subBoundNeeded`, `subBoundPlansSkipped`,
    /// `subBoundPlansKept`.
    fn sub_bound(&self) -> [u64; 4] {
        [
            "subBoundSegments",
            "subBoundNeeded",
            "subBoundPlansSkipped",
            "subBoundPlansKept",
        ]
        .map(|key| self.pruning(key))
    }

    /// `scansWithFetch`, `scansWithLimitHint`, `thresholdRouteScans`,
    /// `fastPathScans`.
    fn carried(&self) -> [u64; 4] {
        [
            "scansWithFetch",
            "scansWithLimitHint",
            "thresholdRouteScans",
            "fastPathScans",
        ]
        .map(|key| self.pruning(key))
    }

    /// The plan pass's whole-object GETs and their wire bytes.
    fn plan_whole_object(&self) -> (u64, u64) {
        let plan = self
            .phases
            .iter()
            .find(|entry| entry["phase"] == "plan")
            .expect("a plan entry");
        let figure = |key: &str| plan[key].as_u64().expect("a count");
        (
            figure("wholeObjectGetRequests"),
            figure("wholeObjectWireBytes"),
        )
    }

    fn sorted_rows(&self) -> Vec<String> {
        let mut rows = self.rows.clone();
        rows.sort();
        rows
    }

    /// Every GET of a data object read it whole, and none was read twice.
    /// Returns how many were read.
    fn objects_read_whole_once(&self) -> usize {
        let keys: BTreeSet<_> = self.gets.iter().map(|(key, _)| key).collect();
        assert_eq!(keys.len(), self.gets.len(), "each at most once");
        assert!(
            self.gets.iter().all(|(_, range)| *range == GetRange::Full),
            "{:?}",
            self.gets
        );
        keys.len()
    }
}

/// `limited` returned `n` distinct rows of `full`.
fn assert_subset(limited: &Run, full: &Run, n: usize) {
    let distinct: BTreeSet<_> = limited.rows.iter().collect();
    let all: BTreeSet<_> = full.rows.iter().collect();
    assert_eq!((limited.rows.len(), distinct.len()), (n, n));
    assert!(distinct.is_subset(&all));
}

/// A `LIMIT 100` below the 560 rows of 28 sub-bound segments skips their plans
/// at 16, 24 and 32 partitions: the Str key equality carries it as a limit
/// hint, the I64 one as a pushed fetch.
#[tokio::test]
async fn limited_scan_reads_no_whole_object_in_plan() {
    let fixture = Fixture::small(SEGMENTS).await;
    for (sql, carried) in [(STR_KEY, [0, 1, 0, 0]), (I64_KEY, [1, 0, 0, 0])] {
        let full = fixture.run(sql, 32).await;
        assert_eq!(full.rows.len(), SEGMENTS * ROWS / 2);
        for partitions in [16, 24, 32] {
            let run = fixture.run(&format!("{sql} LIMIT 100"), partitions).await;
            let case = format!("{sql} at {partitions}");
            assert_eq!(run.sub_bound(), [28, 1, 1, 0], "{case}");
            assert_eq!(run.carried(), carried, "{case}");
            assert_eq!(run.plan_whole_object(), (0, 0), "{case}");
            assert_eq!(
                run.objects_read_whole_once() as u64,
                run.pruning("unplannedSegmentsOpened"),
                "{case}: every object read is an unplanned open"
            );
            assert_subset(&run, &full, 100);
        }
    }
}

/// The comparison is with the 560 rows the segments hold, not with the 280
/// that match: 559 skips the plans, 560 and 561 keep them.
#[tokio::test]
async fn limit_at_or_above_segment_rows_keeps_the_plan() {
    let fixture = Fixture::small(SEGMENTS).await;
    let corpus: u64 = fixture.objects.values().sum();
    for sql in [STR_KEY, I64_KEY] {
        let full = fixture.run(sql, 32).await;
        for (limit, sub_bound, plan) in [
            (559, [28, 1, 1, 0], (0, 0)),
            (560, [28, 32, 0, 1], (28, corpus)),
            (561, [28, 32, 0, 1], (28, corpus)),
        ] {
            let run = fixture.run(&format!("{sql} LIMIT {limit}"), 32).await;
            assert_eq!(run.sub_bound(), sub_bound, "{sql} LIMIT {limit}");
            assert_eq!(run.plan_whole_object(), plan, "{sql} LIMIT {limit}");
            assert_eq!(run.objects_read_whole_once(), SEGMENTS);
            assert_eq!(run.sorted_rows(), full.sorted_rows());
        }
    }
}

/// Four small segments of 20 rows and one above the bound of 40: a limit of
/// 100 is below the scan's 120 rows and above the sub-bound segments' 80, so
/// the plans are kept. One of 79 skips them.
#[tokio::test]
async fn the_limit_is_compared_with_the_sub_bound_rows_only() {
    let small = (ROWS, 64);
    let fixture = Fixture::new(&[small, small, small, small, (40, 16 << 10)]).await;
    let above = fixture.objects.values().filter(|&&size| size > BOUND);
    assert_eq!(above.count(), 1, "{:?}", fixture.objects);

    let full = fixture.run(STR_KEY, 32).await;
    assert_eq!(full.rows.len(), 60);
    for (limit, sub_bound) in [
        (79, [4, 1, 1, 0]),
        (80, [4, 32, 0, 1]),
        (100, [4, 32, 0, 1]),
    ] {
        let run = fixture.run(&format!("{STR_KEY} LIMIT {limit}"), 32).await;
        assert_eq!(run.sub_bound(), sub_bound, "LIMIT {limit}");
        assert_eq!(run.sorted_rows(), full.sorted_rows(), "LIMIT {limit}");
    }
}

/// A scan with no limit needs a segment per partition. An aggregate under a
/// `LIMIT` is one: its scan carries neither a fetch nor a hint.
#[tokio::test]
async fn a_full_scan_and_an_aggregate_keep_the_plan() {
    let fixture = Fixture::small(SEGMENTS).await;
    let corpus: u64 = fixture.objects.values().sum();
    let sum = r#"SELECT count(*), sum(code) FROM logs WHERE "service.name" = 'cart'"#;
    let grouped = r#"SELECT code, count(*) FROM logs WHERE "service.name" = 'cart'
                     GROUP BY code LIMIT 1"#;
    for (sql, rows) in [
        (STR_KEY, None),
        (I64_KEY, None),
        (sum, Some("[280,280]")),
        (grouped, Some("[1,280]")),
    ] {
        let run = fixture.run(sql, 32).await;
        assert_eq!(run.sub_bound(), [28, 32, 0, 1], "{sql}");
        assert_eq!(run.carried(), [0, 0, 0, 0], "{sql}");
        assert_eq!(run.plan_whole_object(), (28, corpus), "{sql}");
        assert_eq!(run.objects_read_whole_once(), SEGMENTS, "{sql}");
        match rows {
            Some(row) => assert_eq!(run.rows, [row], "{sql}"),
            None => assert_eq!(run.rows.len(), 280, "{sql}"),
        }
    }
}

/// A confirmed `ts` TopK takes the threshold route, where one segment was
/// already enough, and its scan carries neither a fetch nor a hint.
#[tokio::test]
async fn a_confirmed_ts_topk_is_unchanged() {
    let fixture = Fixture::small(SEGMENTS).await;
    let run = fixture
        .run("SELECT ts, code FROM logs ORDER BY ts DESC LIMIT 5", 32)
        .await;
    assert_eq!(run.sub_bound(), [28, 1, 1, 0]);
    assert_eq!(run.carried(), [0, 0, 1, 0]);
    assert_eq!(run.plan_whole_object(), (0, 0));
    let last = (SEGMENTS as i64 - 1) * 1_000_000 + ROWS as i64 - 1;
    let expected: Vec<_> = (0..5)
        .map(|back| format!("[{},{}]", last - back, (last - back) % 2))
        .collect();
    assert_eq!(run.rows, expected);
}

/// The rule's accepted cost (ADR-2677, limited-scan amendment). Four
/// sub-bound segments of 40 rows at 32 partitions, and a `LIMIT 100` that
/// nothing or one row matches: the limit ends nothing early, all four segments are read, and
/// each is one unplanned open of one partition. The full scan reads the same
/// objects in its plan and opens none unplanned, so its blocks are striped.
#[tokio::test]
async fn a_rare_predicate_under_a_limit_opens_each_segment_once_unplanned() {
    let fixture = Fixture::new(&[(40, 64); 4]).await;
    assert!(fixture.objects.values().all(|&size| size <= BOUND));
    let corpus: u64 = fixture.objects.values().sum();
    for (predicate, rows) in [
        (r#""service.name" = 'absent'"#.to_string(), 0),
        (format!("body LIKE '%{RARE}%'"), 1),
    ] {
        let sql = format!("SELECT ts, code FROM logs WHERE {predicate}");
        let limited = fixture.run(&format!("{sql} LIMIT 100"), 32).await;
        assert_eq!(limited.sub_bound(), [4, 1, 1, 0], "{sql}");
        assert_eq!(limited.pruning("unplannedSegmentsOpened"), 4, "{sql}");
        assert_eq!(limited.plan_whole_object(), (0, 0), "{sql}");
        assert_eq!(limited.objects_read_whole_once(), 4, "{sql}");

        let full = fixture.run(&sql, 32).await;
        assert_eq!(full.sub_bound(), [4, 32, 0, 1], "{sql}");
        assert_eq!(full.pruning("unplannedSegmentsOpened"), 0, "{sql}");
        assert_eq!(full.plan_whole_object(), (4, corpus), "{sql}");
        assert_eq!(full.objects_read_whole_once(), 4, "{sql}");
        assert_eq!(full.rows.len(), rows, "{sql}");
        assert_eq!(limited.rows, full.rows, "{sql}");
    }
}
