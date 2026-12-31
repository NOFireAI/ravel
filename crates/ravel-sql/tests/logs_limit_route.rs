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
//!
//! ADR-5480 decisions 4 and 5 (issues #5490 and #5491) follow, from
//! [`Held`] on: such a scan opens a few whole objects first and goes to its
//! full width once the first one is drained and the limit is not full. Those
//! tests hold every data-object GET, so a width is a count of GETs in flight,
//! not a time.
//!
//! The first wave amendment follows from [`Sized`] on: on the whole-segment
//! fast path such a scan opens one wave of its smallest objects and then goes
//! on in snapshot order.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use futures::StreamExt;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{erasure, keys, publish, record as commit_record, signal};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_memory::MemoryBudget;
use ravel_object_store::fault::{
    FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};
use ravel_query::{BlockRangeFetcher, EngineConfig, GetLimiter, LogSegmentFetcher, SegmentFetcher};
use ravel_sql::{
    DeclaredColumn, DeclaredType, SpanSegmentFetcher, SqlConfig, SqlError, SqlExecutor, SqlOutcome,
    SqlRequest, StaticDeclaredColumns, stats_json,
};
use ravel_types::accounting::QueryAccounting;
use ravel_types::{Signal, TenantHash, TenantId, TimeRange};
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
    inner: Arc<dyn ObjectStoreBackend>,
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
    /// Data object key per segment.
    keys: Vec<String>,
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
        let segments = shapes
            .iter()
            .enumerate()
            .map(|(seg, &(rows, body_len))| {
                (0..rows).map(|row| record(seg, row, body_len)).collect()
            })
            .collect();
        Self::of(segments, RlogConfig::default()).await
    }

    /// One published object per entry of `segments`, in blocks of two rows.
    async fn of(segments: Vec<Vec<LogRecord>>, config: RlogConfig) -> Self {
        let tenant = TenantId::new("limit-route-5467".to_string());
        let store = Arc::new(MemoryStore::new());
        let mut objects = BTreeMap::new();
        let mut data_keys = Vec::new();
        for (seg, records) in segments.into_iter().enumerate() {
            let seq = seg as u64 + 1;
            let rows = records.len();
            let times = || records.iter().map(|rec| rec.ts_ns);
            let window = (times().min().expect("a row"), times().max().expect("a row"));
            let mut writer = RlogWriter::new(
                RlogConfig {
                    block_target_records: 2,
                    ..config
                },
                ObjectIdentity {
                    tenant_hash: tenant.hash().0,
                    shard: 0,
                    writer_id: [2u8; 16],
                    writer_epoch: 1,
                    writer_seq: seq,
                },
            );
            for record in records {
                writer.push(record).expect("push");
            }
            let bytes = writer.finish().expect("finish");
            let (min, max) = window;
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
            data_keys.push(key.clone());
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
            keys: data_keys,
        }
    }

    /// `segments` small objects of [`ROWS`] rows, each under [`BOUND`].
    async fn small(segments: usize) -> Self {
        let fixture = Self::new(&vec![(ROWS, 64); segments]).await;
        assert!(fixture.objects.values().all(|&size| size <= BOUND));
        fixture
    }

    /// The data object keys, smallest object first, ties in snapshot order.
    fn by_size(&self) -> Vec<String> {
        let mut keys = self.keys.clone();
        keys.sort_by_key(|key| self.objects[key]);
        keys
    }

    /// The data object keys of the segments at `indices` of the snapshot.
    fn keys_at(&self, indices: &[usize]) -> Vec<String> {
        indices.iter().map(|&seg| self.keys[seg].clone()).collect()
    }

    /// How many of the `n` partitions of a fast-path scan under a limit have
    /// an open in flight once partition `p` has drained its first object, the
    /// others hold theirs and no budget binds: all `n` when a segment of `p`'s
    /// snapshot share is not among the `n` smallest, and one less when `p`
    /// owns nothing more.
    fn width_behind(&self, p: usize, n: usize) -> usize {
        let wave = set(&self.by_size()[..n]);
        let mut share = self.keys.iter().skip(p).step_by(n);
        n - 1 + usize::from(share.any(|key| !wave.contains(key)))
    }

    /// `sql` at `partitions` partitions, with a cold read cache.
    async fn run(&self, sql: &str, partitions: usize) -> Run {
        self.run_with(sql, &Setup::at(partitions)).await
    }

    /// `sql` under `setup`, with no read held.
    async fn run_with(&self, sql: &str, setup: &Setup) -> Run {
        let harness = self.harness(setup, FaultPlan::empty());
        let outcome = harness
            .executor
            .execute(self.tenant.hash(), &request(sql))
            .await;
        harness.finished(sql, outcome)
    }

    /// An executor over this fixture's objects under `setup`.
    fn harness(&self, setup: &Setup, faults: FaultPlan) -> Harness {
        let store = Arc::new(FaultStore::new(
            RecordingStore {
                inner: Arc::clone(&self.store) as Arc<dyn ObjectStoreBackend>,
                objects: BTreeMap::new(),
                gets: Mutex::default(),
            },
            faults,
        ));
        let recording = Arc::new(RecordingStore {
            inner: Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
            objects: self.objects.clone(),
            gets: Mutex::new(Vec::new()),
        });
        let backend: Arc<dyn ObjectStoreBackend> = recording.clone();
        let mut config = SqlConfig::default();
        config.engine.sql_partition_count = Some(setup.partitions);
        config.engine.logs_speculative_open_requests = setup.requests;
        config.engine.logs_speculative_open_bytes = setup.bytes;
        let mut logs = LogSegmentFetcher::new(Arc::clone(&backend));
        if let Some(probe) = setup.probe {
            let ranges = BlockRangeFetcher::new(Arc::clone(&backend)).with_suffix_len(probe);
            logs = logs.with_block_range(ranges.with_whole_object_threshold(BOUND));
        }
        logs = logs
            .with_block_range_threshold(BOUND)
            .with_max_concurrent_gets(setup.permits);
        if let Some(limiter) = &setup.limiter {
            logs = logs.with_get_limiter(Arc::clone(limiter));
        }
        if setup.cache {
            let limits = CacheLimits::new(64 << 20, 16_384, 64 << 20);
            logs = logs.with_cache(Arc::new(Cache::new(limits)));
        }
        if let Some(memory) = &setup.memory {
            logs = logs.with_memory_budget(Arc::clone(memory));
        }
        let executor = SqlExecutor::new(
            Arc::new(
                Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"),
            ),
            SegmentFetcher::new(Arc::clone(&backend)),
            logs,
            SpanSegmentFetcher::new(Arc::clone(&backend)),
            config,
            1 << 30,
        )
        .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(declared())));
        Harness {
            executor: Arc::new(executor),
            store,
            recording,
            tenant: self.tenant.hash(),
        }
    }
}

fn declared() -> Vec<DeclaredColumn> {
    vec![
        DeclaredColumn::new("code", DeclaredType::I64),
        DeclaredColumn::new("service.name", DeclaredType::Str),
    ]
}

fn request(sql: &str) -> SqlRequest {
    SqlRequest {
        sql: sql.to_string(),
        window: TimeRange {
            start_ns: 0,
            end_ns: 1_000_000_000,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: 1_000_000_000,
        deadline: Duration::from_secs(60),
        row_window: false,
        max_rows: None,
        budgets: None,
    }
}

/// What a statement runs under.
#[derive(Clone)]
struct Setup {
    partitions: usize,
    /// The speculative budget, [`EngineConfig`]'s defaults unless set.
    requests: usize,
    bytes: u64,
    /// Whether a read cache is wired.
    cache: bool,
    memory: Option<Arc<MemoryBudget>>,
    /// The bytes of a ranged open's footer probe, the fetcher's own unless set.
    probe: Option<u64>,
    /// The GET permits: 256 unless set, more than any scan here has
    /// partitions, so only the scan bounds the GETs in flight.
    permits: usize,
    /// The limiter the GETs draw on, one of `permits` that nothing else holds
    /// unless set.
    limiter: Option<Arc<GetLimiter>>,
}

impl Setup {
    fn at(partitions: usize) -> Self {
        let engine = EngineConfig::default();
        Setup {
            partitions,
            requests: engine.logs_speculative_open_requests,
            bytes: engine.logs_speculative_open_bytes,
            cache: true,
            memory: None,
            probe: None,
            permits: 256,
            limiter: None,
        }
    }

    fn budget(self, requests: usize, bytes: u64) -> Self {
        Setup {
            requests,
            bytes,
            ..self
        }
    }
}

struct Harness {
    executor: Arc<SqlExecutor>,
    store: Arc<FaultStore<RecordingStore>>,
    recording: Arc<RecordingStore>,
    tenant: TenantHash,
}

impl Harness {
    /// The rows, stats and data-object GETs of a statement that has ended.
    fn finished(&self, sql: &str, outcome: Result<SqlOutcome, SqlError>) -> Run {
        let outcome = outcome.unwrap_or_else(|e| panic!("{sql} executes: {e}"));
        let json = outcome.output.to_json().expect("rows render");
        let gets = std::mem::take(&mut *self.recording.gets.lock().unwrap());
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
            assert_eq!(run.pruning("firstWaveSegments"), 0, "{case}: no fast path");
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
/// objects in its plan and opens none unplanned.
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

/// A statement whose data-object GETs are held until released.
struct Held {
    harness: Harness,
    gate: GateHandle,
    sql: String,
    task: tokio::task::JoinHandle<Result<SqlOutcome, SqlError>>,
}

/// Turns a hang into a failure, inside the 30 s a refused open waits for a
/// turn.
const HANG: Duration = Duration::from_secs(20);

impl Held {
    fn start(fixture: &Fixture, sql: &str, setup: &Setup, faults: FaultPlan) -> Self {
        let harness = fixture.harness(setup, faults);
        let gate = harness
            .store
            .hold(Op::Get, Some("/l0/".to_string()), Occurrence::Always);
        let (executor, tenant) = (Arc::clone(&harness.executor), harness.tenant);
        let request = request(sql);
        Held {
            harness,
            gate,
            sql: sql.to_string(),
            task: tokio::spawn(async move { executor.execute(tenant, &request).await }),
        }
    }

    /// The keys of the GETs in flight, in the order they were issued, once no
    /// task can make progress without a release.
    async fn in_flight(&self) -> Vec<String> {
        tokio::time::timeout(HANG, self.settled())
            .await
            .unwrap_or_else(|_| panic!("{} opens nothing", self.sql))
    }

    async fn settled(&self) -> Vec<String> {
        let mut last = (usize::MAX, usize::MAX);
        let mut unchanged = 0;
        while unchanged < 300 && !self.task.is_finished() {
            tokio::task::yield_now().await;
            let now = (
                self.gate.held_count(),
                self.harness.recording.gets.lock().unwrap().len(),
            );
            // Before the first GET the statement is still planning.
            unchanged = if now == last && now.1 > 0 {
                unchanged + 1
            } else {
                0
            };
            last = now;
        }
        self.gate
            .held_details()
            .into_iter()
            .map(|(_, _, key)| key)
            .collect()
    }

    /// The data objects opened so far.
    fn opened(&self) -> BTreeSet<String> {
        let gets = self.harness.recording.gets.lock().unwrap();
        gets.iter().map(|(key, _)| key.clone()).collect()
    }

    /// Releases the oldest GET in flight, one at a time, until the statement
    /// ends.
    async fn release_oldest_until_it_ends(&self) {
        loop {
            let now = self.in_flight().await;
            if self.task.is_finished() {
                return;
            }
            self.release(&now[0]);
        }
    }

    /// Releases the held GETs of `key`.
    fn release(&self, key: &str) {
        for (id, _, held) in self.gate.held_details() {
            if held == key {
                self.gate.release(id);
            }
        }
    }

    /// Releases every GET until the statement ends.
    async fn outcome(self) -> (Harness, Result<SqlOutcome, SqlError>) {
        let Held {
            harness,
            gate,
            sql,
            task,
        } = self;
        let releaser = tokio::spawn(async move {
            loop {
                gate.wait_until_held(1).await;
                for id in gate.held() {
                    gate.release(id);
                }
            }
        });
        let ended = tokio::time::timeout(HANG, task).await;
        releaser.abort();
        let outcome = ended
            .unwrap_or_else(|_| panic!("{sql} hangs"))
            .expect("the statement does not panic");
        (harness, outcome)
    }

    async fn finish(self) -> Run {
        let sql = self.sql.clone();
        let (harness, outcome) = self.outcome().await;
        harness.finished(&sql, outcome)
    }
}

/// How many rows of `rows` there are of each content.
fn counted(rows: &[String]) -> BTreeMap<&String, usize> {
    rows.iter().fold(BTreeMap::new(), |mut counts, row| {
        *counts.entry(row).or_default() += 1;
        counts
    })
}

/// `limited` holds exactly `min(n, total)` rows, each taken from `full`, and
/// none more often than `full` holds it.
fn assert_limited(limited: &Run, full: &Run, n: usize, case: &str) {
    assert_eq!(limited.rows.len(), n.min(full.rows.len()), "{case}");
    let full = counted(&full.rows);
    for (row, count) in counted(&limited.rows) {
        let held = full.get(row).copied().unwrap_or(0);
        assert!(count <= held, "{case}: {row} {count} times, not {held}");
    }
}

impl Run {
    /// `speculativeOpens`, `speculativeOpenBytes`, `speculativeWaits`,
    /// `speculativeBudgetLifted`.
    fn speculative(&self) -> [u64; 4] {
        [
            "speculativeOpens",
            "speculativeOpenBytes",
            "speculativeWaits",
            "speculativeBudgetLifted",
        ]
        .map(|key| self.pruning(key))
    }
}

/// 70 whole-object segments, a limit of 5 that one segment fills, and two
/// budgets, one that eight objects reach by count and one that three reach by
/// bytes: that many opens are in flight at once, and no other object is opened
/// before the statement ends. At a setting of 0 every partition opens one.
/// `LIMIT` with no predicate takes the whole-segment fast path, and the key
/// equality the unplanned route.
///
/// Fails against a budget for each partition, against one that takes an open
/// for finished when its bytes arrive (a ninth object is opened when the
/// first GET is released), and against one that is never applied.
#[tokio::test]
async fn first_wave_of_unplanned_opens_stays_within_budget() {
    let fixture = Fixture::small(70).await;
    let largest = fixture.objects.values().max().copied().unwrap_or(0);
    let smallest = fixture.objects.values().min().copied().unwrap_or(0);
    assert!(3 * largest < 4 * smallest, "three objects fit, not four");
    let all = "SELECT ts, code, body FROM logs";
    for (sql, fast_path) in [(all, 1), (I64_KEY, 0)] {
        let full = fixture.run(sql, 32).await;
        for partitions in [32, 64] {
            let setup = Setup::at(partitions);
            assert_eq!((setup.requests, setup.bytes), (8, 64 << 20));
            for (setup, expected) in [
                (setup.clone(), 8),
                (setup.clone().budget(64, 3 * largest), 3),
                (setup.clone().budget(0, 64 << 20), partitions),
                (setup.clone().budget(0, 0), partitions),
            ] {
                let case = format!(
                    "{sql} at {partitions}, budget {} and {}",
                    setup.requests, setup.bytes
                );
                let held = Held::start(
                    &fixture,
                    &format!("{sql} LIMIT 5"),
                    &setup,
                    FaultPlan::empty(),
                );
                let first = held.in_flight().await;
                assert_eq!(first.len(), expected, "{case}");
                held.release(&first[0]);
                let opened: u64 = first.iter().map(|key| fixture.objects[key]).sum();
                held.in_flight().await;
                assert!(held.task.is_finished(), "{case}: one object fills it");
                let run = held.finish().await;
                assert_eq!(run.carried(), [1, 0, 0, fast_path], "{case}");
                assert_eq!(run.objects_read_whole_once(), expected, "{case}");
                assert_limited(&run, &full, 5, &case);
                let speculative = if setup.requests == 0 {
                    [0; 4]
                } else {
                    [expected as u64, opened, (partitions - expected) as u64, 0]
                };
                assert_eq!(run.speculative(), speculative, "{case}");
            }
        }
    }
}

/// Which rows of a fixture hold the word the low-yield statements look for.
#[derive(Clone, Copy, Debug)]
enum Yield {
    OneSegmentInTwenty,
    AFewInEach,
    Nowhere,
    /// One row fewer than the limit, all in the smallest object.
    FirstUnitAlmost,
}

const LOW_LIMIT: usize = 6;

impl Yield {
    fn matches(self, seg: usize, row: usize) -> bool {
        match self {
            Yield::OneSegmentInTwenty => seg % 20 == 7 && row == 3,
            Yield::AFewInEach => row == 2 || row == 11,
            Yield::Nowhere => false,
            Yield::FirstUnitAlmost => seg == 0 && row < LOW_LIMIT - 1,
        }
    }

    async fn fixture(self, segments: usize) -> Fixture {
        let records = (0..segments)
            .map(|seg| {
                (0..ROWS)
                    .map(|row| {
                        // Shorter bodies keep segment 0 the smallest object
                        // with the word in it.
                        let first = matches!(self, Yield::FirstUnitAlmost) && seg == 0;
                        let mut rec = record(seg, row, if first { 4 } else { 16 });
                        if self.matches(seg, row) {
                            rec.body = format!("needle {}", rec.body);
                        }
                        rec
                    })
                    .collect()
            })
            .collect();
        Fixture::of(records, RlogConfig::default()).await
    }
}

/// The same rows with the predicate applied in the scan, which then carries a
/// pushed fetch, and in the filter above it, which leaves the scan a hint.
const LOW_YIELD: [(&str, [u64; 4]); 2] = [
    (
        "SELECT ts, code, body FROM logs WHERE regexp_like(body, 'needle')",
        [1, 0, 0, 1],
    ),
    (
        "SELECT ts, code, body FROM logs WHERE strpos(body, 'needle') > 0",
        [0, 1, 0, 1],
    ),
];

/// A limit the first units do not fill: the scan holds the budget's opens,
/// one unit is drained, and with only that one released every partition that
/// owns another unit has an open in flight. Each segment is read at most once,
/// and exactly once when the limit does not fill. Under the hint the first
/// unit emits 20 rows, more than the limit, of which the filter keeps none or
/// too few.
///
/// Fails against a scan that never lifts its budget or doubles it, against
/// one that sizes the next opens by the yield, against one that compares its
/// own rows with the hint, and against one that lifts when the draining
/// partition is polled again (one unit a partition). A shared count that
/// stops partitions returns too few rows, and a deal published again as a
/// queue returns some twice.
#[tokio::test]
async fn low_yield_expands_and_matches_oracle() {
    use Yield::{AFewInEach, FirstUnitAlmost, Nowhere, OneSegmentInTwenty};
    for yields in [OneSegmentInTwenty, AFewInEach, Nowhere, FirstUnitAlmost] {
        for (partitions, units) in [
            (1, 1),
            (1, 3),
            (16, 1),
            (16, 3),
            (32, 1),
            (32, 3),
            (64, 1),
            (64, 2),
        ] {
            let segments = partitions * units;
            let fixture = yields.fixture(segments).await;
            let smallest = fixture.by_size()[0].clone();
            if matches!(yields, FirstUnitAlmost) {
                assert_eq!(smallest, fixture.keys[0], "it holds the rows");
            }
            for (sql, carried) in LOW_YIELD {
                let case = format!("{yields:?}, {units} at {partitions}: {sql}");
                let setup = Setup::at(partitions);
                let full = fixture.run(sql, partitions).await;
                let sql = format!("{sql} LIMIT {LOW_LIMIT}");
                let held = Held::start(&fixture, &sql, &setup, FaultPlan::empty());

                let first = held.in_flight().await;
                assert_eq!(first.len(), partitions.min(8), "{case}");
                assert_eq!(first[0], smallest, "{case}");
                held.release(&first[0]);
                let second = held.in_flight().await;
                assert_eq!(second.len(), fixture.width_behind(0, partitions), "{case}");

                let run = held.finish().await;
                assert_eq!(run.carried(), carried, "{case}");
                assert_limited(&run, &full, LOW_LIMIT, &case);
                let read = run.objects_read_whole_once();
                if full.rows.len() < LOW_LIMIT {
                    assert_eq!(read, segments, "{case}");
                }
                let [opens, _, waits, lifted] = run.speculative();
                assert_eq!(
                    (opens as usize, waits as usize, lifted),
                    (first.len(), partitions - first.len(), 1),
                    "{case}"
                );
            }
        }
    }
}

/// Erases every record of service `cart` from the fixture's logs.
async fn erase_cart(fixture: &Fixture) {
    let request_id = Uuid::from_u128(5_490);
    let tenant = fixture.tenant.hash();
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: tenant.0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 1,
        predicate: vec![ErasurePredicateMatcher {
            key: "service.name".to_string(),
            value: "cart".to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    fixture
        .store
        .put(
            &keys::erasure_request_key(&tenant, Signal::Logs, request_id).expect("key"),
            erasure::encode_request(&request),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put erasure request");
}

/// A row filter, a pending erasure and rows stored twice under a limit below
/// and above the rows that match: what comes back is what the full scan
/// holds. Segment 40 holds every row of segment 4, and one more. A logs scan
/// drops no duplicate, so the full scan returns each of those rows twice, a
/// limit above the matches does too, and one below returns none more often.
#[tokio::test]
async fn a_limited_scan_filters_erases_and_repeats_rows_as_the_full_scan_does() {
    let mut records: Vec<Vec<LogRecord>> = (0..40)
        .map(|seg| {
            (0..ROWS)
                .map(|row| {
                    let mut rec = record(seg, row, 16);
                    if row % 5 < 2 {
                        rec.body = format!("needle {}", rec.body);
                    }
                    rec
                })
                .collect()
        })
        .collect();
    let mut repeated = records[4].clone();
    repeated.push(record(4, ROWS, 16));
    records.push(repeated);
    let fixture = Fixture::of(records, RlogConfig::default()).await;
    let filtered: Vec<String> = LOW_YIELD
        .iter()
        .map(|(sql, _)| sql.replace("ts, code, body", "code, body") + " AND code <> 1")
        .collect();
    // Of a segment's eight matching rows, four are of service `web`.
    for erased in [false, true] {
        if erased {
            erase_cart(&fixture).await;
        }
        for sql in filtered.iter().map(String::as_str).chain([LOW_YIELD[0].0]) {
            let full = fixture.run(sql, 32).await;
            let matching = if erased || sql.contains("<>") { 4 } else { 8 };
            assert_eq!(full.rows.len(), 41 * matching, "{sql}");
            let held = counted(&full.rows);
            assert_eq!(held.len(), 40 * matching, "{sql}");
            let twice = held.values().filter(|&&count| count == 2).count();
            assert_eq!(twice, matching, "{sql}: the rows of segment 4");
            for partitions in [1, 16, 32, 64] {
                for limit in [LOW_LIMIT, 150, 700] {
                    let case = format!("{sql} LIMIT {limit} at {partitions}, erased {erased}");
                    let run = fixture
                        .run(&format!("{sql} LIMIT {limit}"), partitions)
                        .await;
                    assert_limited(&run, &full, limit, &case);
                    if limit > full.rows.len() {
                        assert_eq!(counted(&run.rows), held, "{case}");
                    }
                    if erased {
                        assert!(!run.rows.iter().any(|row| row.starts_with("[1,")), "{case}");
                    }
                }
            }
        }
    }
}

/// `LOW_YIELD`'s pushed-fetch statement over a fixture no row of which matches.
fn no_match() -> String {
    format!("{} LIMIT {LOW_LIMIT}", LOW_YIELD[0].0)
}

/// Every object is larger than a byte budget of 1, so one is open at a time.
/// The last block of each overflows the dynamic columns, so the scan reads its
/// object a second time for the row path: that read is alone too, under the
/// admission the unit still holds. Drained, the unit lifts the budget, and
/// every partition that owns another unit has an open in flight.
///
/// Fails against a budget that never admits such an object, which hangs, and
/// against one that gives the admission back at the reopen.
#[tokio::test]
async fn an_object_over_the_byte_budget_is_read_alone_and_reopened_alone() {
    let records = (0..40)
        .map(|seg| {
            (0..ROWS)
                .map(|row| {
                    let mut rec = record(seg, row, 16);
                    if row == ROWS - 1 {
                        for key in ["x", "y", "z"] {
                            let value = AttrValue::Str(format!("{key}{seg}"));
                            rec.attrs.push((key.to_string(), value));
                        }
                    }
                    rec
                })
                .collect()
        })
        .collect();
    let config = RlogConfig {
        max_dynamic_columns: 1,
        ..RlogConfig::default()
    };
    let fixture = Fixture::of(records, config).await;
    let setup = Setup {
        cache: false,
        ..Setup::at(32).budget(8, 1)
    };
    let held = Held::start(&fixture, &no_match(), &setup, FaultPlan::empty());
    let first = held.in_flight().await;
    let smallest = fixture.by_size()[0].clone();
    assert_eq!(first, std::slice::from_ref(&smallest), "one object, alone");
    held.release(&first[0]);
    assert_eq!(held.in_flight().await, first, "its reopen, alone");
    held.release(&first[0]);
    let width = fixture.width_behind(0, 32);
    assert_eq!(held.in_flight().await.len(), width, "after the lift");
    let run = held.finish().await;
    assert!(run.rows.is_empty());
    let size = fixture.objects[&smallest];
    assert_eq!(run.speculative(), [1, size, 31, 1]);
    assert_eq!(run.gets.len(), 80, "two reads of each object");
}

/// A limit at or above the rows of the scan's segments needs every read, so
/// the budget does not bind and every partition opens an object at once. One
/// row less and it does. The comparison is over all relevant segments, 800
/// rows here.
#[tokio::test]
async fn a_limit_at_or_above_the_scans_rows_is_not_bound() {
    let fixture = Yield::Nowhere.fixture(40).await;
    for (sql, _) in LOW_YIELD {
        for (limit, width) in [(799, 8), (800, 32), (801, 32)] {
            let sql = format!("{sql} LIMIT {limit}");
            let held = Held::start(&fixture, &sql, &Setup::at(32), FaultPlan::empty());
            assert_eq!(held.in_flight().await.len(), width, "{sql}");
            let run = held.finish().await;
            assert_eq!(run.objects_read_whole_once(), 40, "{sql}");
            let [opens, _, waits, lifted] = run.speculative();
            let bound = if width == 8 { [8, 24, 1] } else { [0; 3] };
            assert_eq!([opens, waits, lifted], bound, "{sql}");
        }
    }
}

/// A full scan, an aggregate and a TopK issue the reads they issue with the
/// budget off, in the same number and with the same number in flight. The
/// full scan and the aggregate take the fast path and open one object a
/// partition; the TopK takes the threshold route.
///
/// Fails against a budget that also binds a full scan.
#[tokio::test]
async fn a_full_scan_an_aggregate_and_a_topk_issue_the_same_reads() {
    let fixture = Fixture::small(40).await;
    for (sql, width, reads) in [
        ("SELECT ts, code, body FROM logs", 32, 40),
        ("SELECT code, max(body) FROM logs GROUP BY code", 32, 40),
        (
            "SELECT ts, code FROM logs WHERE code = 1 ORDER BY ts DESC LIMIT 5",
            32,
            33,
        ),
    ] {
        let mut runs = Vec::new();
        for setup in [Setup::at(32), Setup::at(32).budget(0, 0)] {
            let held = Held::start(&fixture, sql, &setup, FaultPlan::empty());
            let first = held.in_flight().await;
            assert_eq!(first.len(), width, "{sql}");
            // The newest segment alone gives the TopK a bound. Its partition
            // takes one more segment before the TopK has its rows, and the
            // bound excludes every other segment not open yet.
            held.release(&first[0]);
            held.in_flight().await;
            let run = held.finish().await;
            assert_eq!(run.gets.len(), reads, "{sql}");
            assert_eq!(run.speculative(), [0; 4], "{sql}");
            runs.push(run.sorted_rows());
        }
        assert_eq!(runs[0], runs[1], "{sql}");
    }
}

/// Two limited scans of one statement, each over its own 12 segments at 4
/// partitions under a budget of 2. The join drains its build side before it
/// polls the probe side, whose two admitted units hold ten batches each, more
/// than the four the channel above them takes. So the probe side keeps both
/// its admissions until the build side is done.
///
/// Fails, by hanging, against one budget for the whole statement.
#[tokio::test]
async fn two_limited_scans_joined_in_one_statement_finish() {
    let fixture = Fixture::small(24).await;
    let side = |low: usize, high: usize| {
        format!(
            "(SELECT ts, code, ts % 1000000 AS n FROM (SELECT CAST(ts AS BIGINT) AS ts, code \
             FROM logs WHERE ts >= to_timestamp_nanos({}) AND ts < to_timestamp_nanos({}) \
             LIMIT 200))",
            low * 1_000_000,
            high * 1_000_000,
        )
    };
    for (build, probe) in [((0, 12), (12, 24)), ((12, 24), (0, 12))] {
        let sql = format!(
            "SELECT a.ts, b.ts FROM {} a JOIN {} b ON a.n = b.n",
            side(build.0, build.1),
            side(probe.0, probe.1)
        );
        let setup = Setup::at(4).budget(2, 64 << 20);
        let held = Held::start(&fixture, &sql, &setup, FaultPlan::empty());
        let run = held.finish().await;
        assert_eq!(run.carried(), [2, 0, 0, 2], "two limited fast-path scans");
        let waves = run.pruning("firstWaveSegments");
        assert_eq!(waves, 8, "a wave of 4 in each scan");
        // 200 rows of 20 distinct `n` a side, 12 of each `n` at most.
        assert!(run.rows.len() >= 200 * 200 / 20, "{}", run.rows.len());
        let distinct: BTreeSet<_> = run.rows.iter().collect();
        assert_eq!(distinct.len(), run.rows.len(), "no pair twice");
        for row in &run.rows {
            let pair: Vec<i64> = serde_json::from_str(row).expect("a pair");
            assert_eq!(pair[0] % 1_000_000, pair[1] % 1_000_000);
            let seg = |ts: i64| usize::try_from(ts / 1_000_000).expect("segment");
            assert!((build.0..build.1).contains(&seg(pair[0])));
            assert!((probe.0..probe.1).contains(&seg(pair[1])));
        }
    }
}

/// Rows of the first object of [`refusing`].
const LARGE_ROWS: usize = 3_000;
/// The footer probe of [`refusing`]'s opens.
const PROBE: u64 = 4 << 10;

/// A fixture whose first object is the smallest and has an incompressible
/// `code`, and the statement that needs every one of its objects: its limit is
/// ten rows short of all of them. Every object is above [`BOUND`], so a
/// `ts, code` scan opens it by a probe and then its column ranges. The others
/// are large by their bodies, which the scan does not read.
async fn refusing(segments: usize) -> (Fixture, String) {
    let records = (0..segments)
        .map(|seg| {
            let (rows, body_len) = if seg == 0 {
                (LARGE_ROWS, 0)
            } else {
                (ROWS, 24_000)
            };
            (0..rows)
                .map(|row| {
                    let mut rec = record(seg, row, body_len);
                    if seg == 0 {
                        let noise = blake3::hash(&row.to_le_bytes());
                        let noise = noise.as_bytes().first_chunk::<8>().expect("8 bytes");
                        rec.attrs = vec![(
                            "code".to_string(),
                            AttrValue::I64(i64::from_le_bytes(*noise)),
                        )];
                    }
                    rec
                })
                .collect()
        })
        .collect();
    let fixture = Fixture::of(records, RlogConfig::default()).await;
    assert_eq!(fixture.by_size()[0], fixture.keys[0]);
    assert!(fixture.objects[&fixture.keys[0]] > BOUND);
    let limit = LARGE_ROWS + ROWS * (segments - 1) - 10;
    (fixture, format!("SELECT ts, code FROM logs LIMIT {limit}"))
}

/// Leaves room in `memory` for the probes of the other objects of [`refusing`]
/// and not for the columns of its first, whose probe is in flight, and lets
/// that open run into the refusals: the open and its one retry. Returns the
/// reservation and what is in flight once the first object is not.
async fn refuse_the_first(
    held: &Held,
    fixture: &Fixture,
    memory: &Arc<MemoryBudget>,
) -> (ravel_memory::Reservation, Vec<String>) {
    let first = &fixture.keys[0];
    let room = 5 * PROBE;
    let free = memory.limit() - memory.reserved();
    let taken = memory.reserve(free - room).expect("free");
    for _ in 0..8 {
        held.release(first);
        let now = held.in_flight().await;
        if !now.contains(first) {
            return (taken, now);
        }
    }
    panic!("the first object's open is never refused");
}

/// One unit admitted, its open refused fetch memory twice, and no sibling with
/// a turn to wait for: the partitions waiting for an admission are the
/// siblings. The refusal lifts the budget and queues behind them, and the
/// statement completes well inside the 30 s a refusal waits.
///
/// Fails against a refusal that finds itself alone (the statement ends with
/// it).
#[tokio::test]
async fn a_unit_refused_twice_while_others_wait_lifts_the_budget() {
    let (fixture, sql) = refusing(4).await;
    let memory = Arc::new(MemoryBudget::new(64 << 20));
    let setup = Setup {
        memory: Some(Arc::clone(&memory)),
        cache: false,
        probe: Some(PROBE),
        ..Setup::at(4).budget(1, 64 << 20)
    };
    let held = Held::start(&fixture, &sql, &setup, FaultPlan::empty());
    assert_eq!(held.in_flight().await, [fixture.keys[0].clone()]);
    let (taken, siblings) = refuse_the_first(&held, &fixture, &memory).await;
    let mut expected = fixture.keys[1..].to_vec();
    expected.sort();
    let mut opened = siblings.clone();
    opened.sort();
    assert_eq!(opened, expected, "every sibling opened");
    drop(taken);
    let run = held.finish().await;
    assert_eq!(run.rows.len(), LARGE_ROWS + 50);
    let distinct: BTreeSet<_> = run.rows.iter().collect();
    assert_eq!(distinct.len(), run.rows.len());
    let large = fixture.objects[&fixture.keys[0]];
    assert_eq!(run.speculative(), [1, large, 3, 1]);
    assert_eq!(memory.reserved(), 0);
}

/// Two units admitted, the first refused twice while the second holds a turn:
/// the fan-out narrows to one. The second unit drained, the lift restores it,
/// and every partition that owns another unit has an open in flight.
///
/// Fails against a lift that leaves the narrowed cap, which opens one object
/// at a time from then on.
#[tokio::test]
async fn a_narrowed_scan_reaches_full_width_after_the_lift() {
    let (fixture, sql) = refusing(64).await;
    let memory = Arc::new(MemoryBudget::new(64 << 20));
    let setup = Setup {
        memory: Some(Arc::clone(&memory)),
        cache: false,
        probe: Some(PROBE),
        ..Setup::at(32).budget(2, 64 << 20)
    };
    let held = Held::start(&fixture, &sql, &setup, FaultPlan::empty());
    let order = fixture.by_size();
    assert_eq!(held.in_flight().await, order[..2]);
    let (taken, siblings) = refuse_the_first(&held, &fixture, &memory).await;
    assert_eq!(siblings, [order[1].clone()], "narrowed to one");
    drop(taken);
    let mut now = siblings;
    for _ in 0..8 {
        if !now.contains(&order[1]) {
            break;
        }
        held.release(&order[1]);
        now = held.in_flight().await;
    }
    let wide: BTreeSet<_> = now.into_iter().collect();
    assert_eq!(wide.len(), fixture.width_behind(1, 32));
    assert!(wide.contains(&order[0]), "the refused unit too");
    let run = held.finish().await;
    assert_eq!(run.rows.len(), LARGE_ROWS + 63 * ROWS - 10);
    let [opens, _, waits, lifted] = run.speculative();
    assert_eq!([opens, waits, lifted], [2, 30, 1]);
    assert_eq!(memory.reserved(), 0);
}

/// One plan run three times on the same nodes: each run opens the same first
/// wave and returns the same number of rows. Once with a limit the first unit
/// fills, once with one nothing fills.
///
/// Fails against state kept on the plan node: a second run finds its limit
/// already met, and hangs, or its budget already lifted, and opens 32.
#[tokio::test]
async fn a_plan_executed_again_starts_a_new_budget() {
    let fixture = Fixture::small(40).await;
    let setup = Setup {
        cache: false,
        ..Setup::at(32)
    };
    for (sql, rows, reads, lifted) in [
        (
            "SELECT ts, code, body FROM logs LIMIT 5".to_string(),
            5,
            8,
            0,
        ),
        (no_match(), 0, 40, 1),
    ] {
        let harness = fixture.harness(&setup, FaultPlan::empty());
        let window = request(&sql).window;
        let snapshot = Catalog::new(
            Arc::clone(&fixture.store) as Arc<dyn ObjectStoreBackend>,
            CatalogConfig::default(),
        )
        .expect("catalog")
        .resolve(
            &fixture.tenant.hash(),
            Signal::Logs,
            window,
            &[],
            1_000_000_000,
        )
        .await
        .expect("resolve");
        let planned = harness
            .executor
            .plan_pinned(
                harness.tenant,
                snapshot,
                &sql,
                &QueryAccounting::new(),
                &declared(),
            )
            .await
            .expect("plans")
            .execute()
            .await
            .expect("executes");
        let plan = planned.executed_plan();
        let gate = harness
            .store
            .hold(Op::Get, Some("/l0/".to_string()), Occurrence::Always);
        let mut planned = Some(planned);
        for execution in 0..3 {
            let case = format!("{sql}, execution {execution}");
            let first_run = planned.take();
            let again = Arc::clone(&plan);
            let task = tokio::spawn(async move {
                match first_run {
                    Some(stream) => stream
                        .map(|batch| batch.expect("batch").num_rows())
                        .collect::<Vec<_>>()
                        .await
                        .into_iter()
                        .sum::<usize>(),
                    None => collect(again, Arc::new(TaskContext::default()))
                        .await
                        .expect("collect")
                        .iter()
                        .map(|batch| batch.num_rows())
                        .sum(),
                }
            });
            for _ in 0..500 {
                tokio::task::yield_now().await;
            }
            assert_eq!(gate.held_count(), 8, "{case}");
            gate.release(gate.held()[0]);
            for _ in 0..500 {
                tokio::task::yield_now().await;
            }
            assert_eq!(task.is_finished(), rows == 5, "{case}");
            let ended = tokio::time::timeout(HANG, async {
                while !task.is_finished() {
                    for id in gate.held() {
                        gate.release(id);
                    }
                    tokio::task::yield_now().await;
                }
                task.await.expect("no panic")
            });
            assert_eq!(ended.await.expect("no hang"), rows, "{case}");
            for id in gate.held() {
                gate.release(id);
            }
            let gets = std::mem::take(&mut *harness.recording.gets.lock().unwrap());
            assert_eq!(gets.len(), reads, "{case}");
        }
        // What `EXPLAIN ANALYZE` prints for the scan's line.
        let explained = DisplayableExecutionPlan::with_metrics(plan.as_ref())
            .indent(false)
            .to_string();
        for metric in [
            "speculative_opens=",
            "speculative_open_bytes=",
            "speculative_waits=",
            "speculative_budget_lifted=",
        ] {
            assert_eq!(explained.matches(metric).count(), 1, "{explained}");
        }
        let mut scans = vec![plan];
        let mut lifts = 0;
        let mut waves = 0;
        while let Some(node) = scans.pop() {
            let metrics = node.metrics().unwrap_or_default();
            let sum = |name: &str| metrics.sum_by_name(name).map_or(0, |v| v.as_usize());
            lifts += sum("speculative_budget_lifted");
            waves += sum("first_wave_segments");
            scans.extend(node.children().into_iter().cloned());
        }
        assert_eq!(lifts, 3 * lifted, "{sql}: once an execution");
        assert_eq!(waves, 3 * 32, "{sql}: the wave's width once an execution");
    }
}

/// A statement dropped while 24 partitions wait for an admission leaves no
/// GET in flight and no fetch memory reserved.
#[tokio::test]
async fn a_statement_dropped_while_partitions_wait_releases_everything() {
    let fixture = Yield::Nowhere.fixture(40).await;
    let memory = Arc::new(MemoryBudget::new(64 << 20));
    let setup = Setup {
        memory: Some(Arc::clone(&memory)),
        cache: false,
        ..Setup::at(32)
    };
    let held = Held::start(&fixture, &no_match(), &setup, FaultPlan::empty());
    assert_eq!(held.in_flight().await.len(), 8);
    assert!(memory.reserved() > 0, "the opens in flight reserve");
    held.task.abort();
    tokio::time::timeout(HANG, async {
        while !held.task.is_finished() || memory.reserved() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("every reservation is released");
    let issued = held.harness.recording.gets.lock().unwrap().len();
    assert_eq!(issued, 8, "no waiter opened an object on the way out");
}

/// An open that fails while other partitions wait for an admission fails the
/// statement with its error, inside the timeout, and releases every
/// reservation.
#[tokio::test]
async fn an_open_that_fails_while_partitions_wait_fails_the_statement() {
    let fixture = Yield::Nowhere.fixture(40).await;
    let memory = Arc::new(MemoryBudget::new(64 << 20));
    let setup = Setup {
        memory: Some(Arc::clone(&memory)),
        cache: false,
        ..Setup::at(32).budget(1, 64 << 20)
    };
    let smallest = fixture.by_size()[0].clone();
    let fault = Rule::new(Op::Get, ScriptedFault::Permanent("broken object".into()))
        .with_key_contains(smallest.clone())
        .with_occurrence(Occurrence::Always);
    let faults = FaultPlan::empty().with_rule(fault);
    let held = Held::start(&fixture, &no_match(), &setup, faults);
    assert_eq!(held.in_flight().await, [smallest]);
    let (harness, outcome) = held.outcome().await;
    let error = outcome.expect_err("the statement fails").to_string();
    assert!(error.contains("broken object"), "{error}");
    let fired = harness
        .store
        .fault_count(Op::Get, ravel_object_store::fault::FaultKind::Permanent);
    assert!(fired > 0, "the fault fired");
    tokio::time::timeout(HANG, async {
        while memory.reserved() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("every reservation is released");
}

/// A planned segment beside 60 unplanned ones, and no row that matches. The
/// planned units take no admission: with their GETs in flight eight unplanned
/// objects are too. Drained, they lift the budget all the same, with no
/// unplanned object released.
#[tokio::test]
async fn a_drained_planned_unit_lifts_a_budget_it_does_not_draw_on() {
    let mut shapes = vec![(ROWS, 16); 61];
    shapes[0] = (600, 1 << 10);
    let fixture = Fixture::new(&shapes).await;
    let planned = &fixture.keys[0];
    assert!(fixture.objects[planned] > BOUND);
    let sql = format!("{I64_KEY} AND regexp_like(body, 'needle') LIMIT {LOW_LIMIT}");
    let held = Held::start(&fixture, &sql, &Setup::at(32), FaultPlan::empty());
    let mut widths = Vec::new();
    for _ in 0..12 {
        let mut now = held.in_flight().await;
        let reading = now.contains(planned);
        now.retain(|key| key != planned);
        widths.push((reading, now.len()));
        held.release(planned);
    }
    assert!(widths.contains(&(true, 8)), "{widths:?}");
    assert_eq!(widths.last(), Some(&(false, 32)), "{widths:?}");
    let run = held.finish().await;
    assert!(run.rows.is_empty());
    assert_eq!(run.carried(), [1, 0, 0, 0]);
    let [opens, _, _, lifted] = run.speculative();
    assert_eq!([opens, lifted], [8, 1]);
}

/// One segment of a fixture whose object sizes and `ts` spans are chosen.
struct Sized {
    rows: usize,
    body_len: usize,
    /// The segment's place in `ts` order.
    slot: usize,
    /// Whether every second row holds the word [`LOW_YIELD`] looks for.
    needle: bool,
}

impl Sized {
    /// `count` segments, segment `seg` with the `rank(seg)`-th smallest
    /// object. The smallest holds the most rows, in the shortest bodies.
    fn ranked(count: usize, rank: impl Fn(usize) -> usize) -> Vec<Self> {
        (0..count)
            .map(|seg| {
                let (rows, body_len) = match rank(seg) {
                    0 => (2 * ROWS, 0),
                    rank => (ROWS, 400 + 16 * rank),
                };
                Sized {
                    rows,
                    body_len,
                    slot: seg,
                    needle: false,
                }
            })
            .collect()
    }

    async fn fixture(shapes: &[Self]) -> Fixture {
        let segments = shapes
            .iter()
            .map(|shape| {
                (0..shape.rows)
                    .map(|row| {
                        let mut rec = record(shape.slot, row, shape.body_len);
                        if shape.needle && row % 2 == 0 {
                            rec.body = format!("needle {}", rec.body);
                        }
                        rec
                    })
                    .collect()
            })
            .collect();
        Fixture::of(segments, RlogConfig::default()).await
    }
}

/// The segments of `fixture` whose object sizes run strictly against the
/// snapshot order, as keys from the smallest object to the largest.
fn against_the_snapshot(fixture: &Fixture) -> Vec<String> {
    let sizes: Vec<u64> = fixture.keys.iter().map(|k| fixture.objects[k]).collect();
    assert!(sizes.windows(2).all(|w| w[0] > w[1]), "{sizes:?}");
    assert!(sizes[0] <= BOUND, "read whole: {sizes:?}");
    let mut keys = fixture.keys.clone();
    keys.reverse();
    keys
}

fn set(keys: &[String]) -> BTreeSet<String> {
    keys.iter().cloned().collect()
}

impl Run {
    /// The data objects read, in the order of their first GET.
    fn opened(&self) -> Vec<String> {
        let mut keys = Vec::new();
        for (key, _) in &self.gets {
            if !keys.contains(key) {
                keys.push(key.clone());
            }
        }
        keys
    }
}

/// A fixture in which object `seg` is the `rank(seg)`-th smallest of `count`,
/// all read whole and no two of one size. No row holds the word [`LOW_YIELD`]
/// looks for.
async fn ranked(count: usize, rank: impl Fn(usize) -> usize) -> Fixture {
    let fixture = Sized::fixture(&Sized::ranked(count, &rank)).await;
    let mut order: Vec<usize> = (0..count).collect();
    order.sort_by_key(|&seg| rank(seg));
    let sizes: Vec<u64> = order
        .iter()
        .map(|&seg| fixture.objects[&fixture.keys[seg]])
        .collect();
    assert!(sizes.windows(2).all(|w| w[0] < w[1]), "{sizes:?}");
    assert!(sizes[count - 1] <= BOUND, "read whole: {sizes:?}");
    fixture
}

/// 12 objects in the size order 2, 7, 0, 5, 10, 3, 8, 1, 6, 11, 4, 9.
async fn twelve() -> Fixture {
    let fixture = ranked(12, |seg| (seg * 5 + 2) % 12).await;
    let order = [2, 7, 0, 5, 10, 3, 8, 1, 6, 11, 4, 9];
    assert_eq!(fixture.by_size(), fixture.keys_at(&order));
    fixture
}

/// The smallest objects first, one a partition, and behind each the
/// partition's share of the snapshot order without them, under a limit nothing
/// fills. The 12 objects of [`twelve`] at 4 partitions, whose wave has one
/// object in each share, and at one. 40 objects at 32 partitions, where five
/// shares lie wholly in the wave: those partitions open nothing behind their
/// wave object, and partition 5, whose share starts with an object outside the
/// wave and ends with one in it, opens the former. With the budget on, 8
/// members of the wave are in flight and the first one drained brings the
/// rest.
///
/// Fails against the snapshot order, against the size order dealt `j % n`,
/// against the wave at the front of one order dealt `j % n`, against two
/// waves, against a wave of the budget's 8, and against a wave object left in
/// its snapshot share, which is then read twice.
#[tokio::test]
async fn a_limited_scan_opens_one_wave_of_its_smallest_objects() {
    let small = twelve().await;
    // The queues of partitions 0 to 3, three objects each.
    let deal = [2, 4, 8, 7, 1, 9, 0, 6, 10, 5, 3, 11];
    let queues = [0, 1, 2, 3].map(|p| small.keys_at(&deal[p * 3..][..3]));
    let alone = small.keys_at(&[2, 0, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11]);

    let large = ranked(40, |seg| (seg * 7 + 3) % 40).await;
    let smallest = large.by_size();
    let wave = set(&smallest[..32]);
    let member = |seg: usize| wave.contains(&large.keys[seg]);
    let outside: Vec<usize> = (8..32).filter(|&seg| !member(seg)).collect();
    assert_eq!(
        outside,
        [10, 16, 22, 27, 28],
        "not the wave of a narrower k"
    );
    let whole: Vec<usize> = (0..8).filter(|&p| member(p) && member(p + 32)).collect();
    assert_eq!(whole, [0, 2, 3, 4, 6], "shares that lie in the wave");
    // Partitions 0 to 7, each its wave object and what follows it.
    let first_eight: [(usize, Option<usize>); 8] = [
        (11, None),
        (34, Some(33)),
        (17, None),
        (0, None),
        (23, None),
        (6, Some(5)),
        (29, None),
        (12, Some(39)),
    ];

    for (sql, carried) in LOW_YIELD {
        let sql = format!("{sql} LIMIT {LOW_LIMIT}");
        for requests in [8, 0] {
            let case = format!("{sql}, budget {requests}");
            let setup = |n| Setup::at(n).budget(requests, 64 << 20);
            let held = Held::start(&small, &sql, &setup(4), FaultPlan::empty());
            let mut expected: BTreeSet<String> = queues.iter().map(|q| q[0].clone()).collect();
            assert_eq!(set(&held.in_flight().await), expected, "{case}");
            for (p, queue) in queues.iter().enumerate() {
                held.release(&queue[0]);
                expected.remove(&queue[0]);
                expected.insert(queue[1].clone());
                let now = held.in_flight().await;
                assert_eq!(set(&now), expected, "{case}: behind partition {p}'s first");
            }
            let run = held.finish().await;
            assert_eq!(run.carried(), carried, "{case}");
            assert_eq!(run.objects_read_whole_once(), 12, "{case}");
            assert!(run.rows.is_empty(), "{case}");
            assert_eq!(run.pruning("firstWaveSegments"), 4, "{case}");

            let run = small.run_with(&sql, &setup(1)).await;
            assert_eq!(run.opened(), alone, "{case}: one partition");
            assert_eq!(run.pruning("firstWaveSegments"), 1, "{case}");

            let held = Held::start(&large, &sql, &setup(32), FaultPlan::empty());
            let first = held.in_flight().await;
            if requests == 0 {
                let mut expected = wave.clone();
                assert_eq!(set(&first), expected, "{case}");
                for (p, &(object, behind)) in first_eight.iter().enumerate().rev() {
                    held.release(&large.keys[object]);
                    expected.remove(&large.keys[object]);
                    expected.extend(behind.map(|seg| large.keys[seg].clone()));
                    let now = held.in_flight().await;
                    assert_eq!(set(&now), expected, "{case}: behind partition {p}'s first");
                }
            } else {
                assert_eq!(first.len(), requests, "{case}");
                assert!(set(&first).is_subset(&wave), "{case}: {first:?}");
                held.release(&first[0]);
                held.in_flight().await;
                assert!(held.opened().is_superset(&wave), "{case}: the lift");
            }
            let run = held.finish().await;
            assert_eq!(run.carried(), carried, "{case}");
            assert_eq!(run.objects_read_whole_once(), 40, "{case}");
            assert!(run.rows.is_empty(), "{case}");
            assert_eq!(run.pruning("firstWaveSegments"), 32, "{case}");
        }
    }
}

/// Four objects, one of them over 4 MiB. At 4 partitions it is one of the 4
/// smallest, so the scan has no wave and `firstWaveSegments` is 0. At 3 it is
/// not among the 3 smallest, and the wave is those 3.
///
/// Fails against a count of the `k` smallest objects whatever their sizes.
#[tokio::test]
async fn an_object_over_the_cap_among_the_smallest_leaves_a_wave_of_none() {
    let fixture = Fixture::new(&[(ROWS, 64), (8, 1 << 20), (ROWS, 64), (ROWS, 64)]).await;
    let mut sizes: Vec<u64> = fixture.objects.values().copied().collect();
    sizes.sort_unstable();
    assert!(sizes[2] <= BOUND && sizes[3] > 4 << 20, "{sizes:?}");
    for (sql, carried) in LOW_YIELD {
        let sql = format!("{sql} LIMIT {LOW_LIMIT}");
        for (partitions, wave) in [(4, 0), (3, 3)] {
            let run = fixture.run(&sql, partitions).await;
            let case = format!("{sql} at {partitions}");
            assert_eq!(run.carried(), carried, "{case}");
            assert_eq!(run.pruning("firstWaveSegments"), wave, "{case}");
        }
    }
}

/// The objects of [`twelve`] at 8 partitions, with 4 GET permits and with 8,
/// under a limit nothing fills. 4 permits make a wave of 4: the first four
/// objects are the four smallest, and partitions 4 and 6 follow with the first
/// object of their snapshot share. The shares of partitions 5 and 7 lie in the
/// wave, so those own nothing, and the statement still reads each object once
/// and ends. With 4 of 8 permits held elsewhere while the scan's streams are
/// built, the wave is the 8 smallest: 4 of them open, and the rest when those
/// permits come back.
///
/// Fails against a wave of one object a partition whatever the permits, which
/// puts objects 10, 3, 8 and 1 on partitions 4 to 7, and against a wave as
/// wide as the permits free at that moment, which puts objects 4 and 6 on
/// partitions 4 and 6 in the last case.
#[tokio::test]
async fn the_wave_is_no_wider_than_the_get_permits() {
    let fixture = twelve().await;
    let setup = |permits| Setup {
        permits,
        ..Setup::at(8).budget(0, 0)
    };
    for (sql, carried) in LOW_YIELD {
        let sql = format!("{sql} LIMIT {LOW_LIMIT}");
        let held = Held::start(&fixture, &sql, &setup(4), FaultPlan::empty());
        let first = held.in_flight().await;
        assert_eq!(set(&first), set(&fixture.keys_at(&[2, 7, 0, 5])), "{sql}");
        for key in &first {
            held.release(key);
            held.in_flight().await;
        }
        let run = held.finish().await;
        assert_eq!(run.carried(), carried, "{sql}");
        assert_eq!(run.objects_read_whole_once(), 12, "{sql}");
        assert!(run.rows.is_empty(), "{sql}");
        let next = &run.opened()[4..6];
        assert_eq!(set(next), set(&fixture.keys_at(&[4, 6])), "{sql}");
        assert_eq!(run.pruning("firstWaveSegments"), 4, "{sql}: the permits");

        let held = Held::start(&fixture, &sql, &setup(8), FaultPlan::empty());
        let first = held.in_flight().await;
        let smallest = fixture.keys_at(&[2, 7, 0, 5, 10, 3, 8, 1]);
        assert_eq!(set(&first), set(&smallest), "{sql}");
        let run = held.finish().await;
        assert_eq!(run.objects_read_whole_once(), 12, "{sql}");
        assert_eq!(run.pruning("firstWaveSegments"), 8, "{sql}");

        let limiter = Arc::new(GetLimiter::new(8).expect("8 permits"));
        let mut elsewhere = Vec::new();
        for _ in 0..4 {
            elsewhere.push(limiter.acquire().await.expect("a free permit"));
        }
        let shared = Setup {
            limiter: Some(Arc::clone(&limiter)),
            ..setup(8)
        };
        let held = Held::start(&fixture, &sql, &shared, FaultPlan::empty());
        let first = held.in_flight().await;
        assert_eq!(first.len(), 4, "{sql}: 4 of 8 permits are held elsewhere");
        assert_eq!(limiter.available_permits(), 0, "{sql}");
        drop(elsewhere);
        let first = held.in_flight().await;
        assert_eq!(
            set(&first),
            set(&smallest),
            "{sql}: the wave has the configured width, not the free one"
        );
        let run = held.finish().await;
        assert_eq!(run.objects_read_whole_once(), 12, "{sql}");
        assert_eq!(run.pruning("firstWaveSegments"), 8, "{sql}");
    }
}

/// A statement every row matches, so its `LIMIT` is a pushed fetch.
const EVERY_ROW: &str = "SELECT ts, code, body FROM logs";

/// Four objects that each fill the limit, then 20 of one row, at 4 partitions
/// with the budget off, the oldest GET in flight released first. The snapshot
/// order starts with the four large objects, and the first one released ends
/// it. The wave is four objects of one row, and the large ones follow: 8
/// objects in all.
///
/// Fails against the snapshot order, which opens 4, and against the size order
/// and two waves, which open one-row objects until those fill the limit or run
/// out.
#[tokio::test]
async fn a_scan_whose_every_row_matches_opens_at_most_one_wave_more() {
    const LIMIT: usize = 10;
    let mut shapes = vec![(2 * LIMIT, 400); 4];
    shapes.extend([(1, 64); 20]);
    let fixture = Fixture::new(&shapes).await;
    let by_size = fixture.by_size();
    assert_eq!(
        set(&fixture.keys[..4]),
        set(&by_size[20..]),
        "the first four of the snapshot are the largest"
    );
    assert!(shapes[..4].iter().all(|&(rows, _)| rows >= LIMIT));
    let wave = set(&by_size[..4]);
    for (key, &(rows, _)) in fixture.keys.iter().zip(&shapes) {
        assert!(!wave.contains(key) || rows == 1, "the wave holds 4 rows");
    }

    let sql = format!("{EVERY_ROW} LIMIT {LIMIT}");
    let setup = Setup::at(4).budget(0, 0);
    let held = Held::start(&fixture, &sql, &setup, FaultPlan::empty());
    assert_eq!(set(&held.in_flight().await), wave);
    held.release_oldest_until_it_ends().await;
    let opened = held.opened();
    let mut expected = wave;
    expected.extend(fixture.keys[..4].iter().cloned());
    assert_eq!(
        opened, expected,
        "the wave and each partition's next object"
    );
    let run = held.finish().await;
    assert_eq!(run.carried(), [1, 0, 0, 1]);
    assert_eq!(run.objects_read_whole_once(), 8, "the 4 large ones plus k");
    assert_eq!(run.rows.len(), LIMIT);
}

/// 16 partitions under the default budget and a pushed fetch, the oldest GET
/// in flight released first. The snapshot order starts with 16 large objects
/// that each fill the limit of 40.
///
/// Behind them, 40 objects of one row: the wave is 16 of those. The first one
/// drained leaves the fetch unfilled and lifts the budget, so the rest of the
/// wave opens beside the first large object, and the statement goes on through
/// the other large ones until one of them fills it. It ends after at most 32
/// opens, the partitions plus the wave. That is a count on this fixture, where
/// each partition's first snapshot object fills the fetch, and not a bound: a
/// partition whose snapshot object leaves the limit unfilled opens its next.
///
/// Then behind them 40 small objects that each fill the limit: the first one
/// drained ends the statement at the budget's 8 opens. No test runs the
/// snapshot order on the first fixture under the budget. Its first units there
/// would be the large objects, which fill the fetch as these do.
///
/// Fails against the snapshot order, against the size order and two waves,
/// which go through more one-row objects, and against a wave of the budget's
/// 8, whose other 8 partitions start on their large objects.
#[tokio::test]
async fn a_wave_object_that_leaves_the_fetch_unfilled_lifts_the_budget() {
    const N: usize = 16;
    const LIMIT: usize = 40;
    let sql = format!("{EVERY_ROW} LIMIT {LIMIT}");
    let setup = Setup::at(N);
    assert_eq!(
        (setup.requests, setup.bytes, setup.permits),
        (8, 64 << 20, 256)
    );
    for (rows, body_len) in [(1, 64), (LIMIT, 4)] {
        let mut shapes = vec![(LIMIT + 10, 400); N];
        shapes.extend([(rows, body_len); 40]);
        let fixture = Fixture::new(&shapes).await;
        let by_size = fixture.by_size();
        assert_eq!(set(&fixture.keys[..N]), set(&by_size[40..]), "the largest");
        assert!(fixture.objects.values().all(|&size| size <= BOUND));
        let wave = set(&by_size[..N]);
        for (key, &(held, _)) in fixture.keys.iter().zip(&shapes) {
            assert!(!wave.contains(key) || held == rows, "{key}");
        }

        let case = format!("small objects of {rows} rows");
        let held = Held::start(&fixture, &sql, &setup, FaultPlan::empty());
        let first = held.in_flight().await;
        assert_eq!(first.len(), 8, "{case}");
        assert!(set(&first).is_subset(&wave), "{case}: {first:?}");
        held.release(&first[0]);
        held.in_flight().await;
        if rows == LIMIT {
            assert!(held.task.is_finished(), "{case}: one object fills it");
            let run = held.finish().await;
            assert_eq!(run.objects_read_whole_once(), 8, "{case}");
            let chosen = run.pruning("firstWaveSegments");
            assert_eq!(chosen, N as u64, "{case}: chosen, not opened");
            assert_eq!(run.pruning("speculativeBudgetLifted"), 0, "{case}");
            assert_eq!(run.rows.len(), LIMIT, "{case}");
            continue;
        }
        let rank = by_size.iter().position(|key| *key == first[0]);
        let mut expected = wave;
        expected.insert(fixture.keys[rank.expect("a member of the wave")].clone());
        assert_eq!(held.opened(), expected, "{case}: 16 and one large");
        held.release_oldest_until_it_ends().await;
        let run = held.finish().await;
        assert_eq!(run.carried(), [1, 0, 0, 1], "{case}");
        let opened = run.objects_read_whole_once();
        assert!(opened > N && opened <= 2 * N, "{case}: {opened}");
        assert_eq!(run.pruning("speculativeBudgetLifted"), 1, "{case}");
        assert_eq!(run.rows.len(), LIMIT, "{case}");
    }
}

/// 12 objects whose snapshot order, `ts` order and size order all differ. A
/// full scan opens them largest first, a confirmed `ts` TopK newest first, and
/// a limit of at least the scan's rows in snapshot order, with the budget on
/// and off. One row less and the same statement opens a wave of the smallest
/// first: one object at one partition and then the snapshot order without it,
/// four at four.
///
/// Fails against a wave ahead of every static deal, whatever the limit and
/// the TopK.
#[tokio::test]
async fn a_scan_no_limit_can_end_early_keeps_its_order() {
    const COUNT: usize = 12;
    let mut shapes = Sized::ranked(COUNT, |seg| (seg * 5 + 2) % COUNT);
    for (seg, shape) in shapes.iter_mut().enumerate() {
        shape.slot = (seg * 7 + 4) % COUNT;
    }
    let fixture = Sized::fixture(&shapes).await;
    let rows: usize = shapes.iter().map(|shape| shape.rows).sum();
    let snapshot = fixture.keys.clone();
    let smallest = fixture.by_size();
    let sizes: BTreeSet<u64> = fixture.objects.values().copied().collect();
    assert_eq!(sizes.len(), COUNT, "no two sizes are equal");
    let largest: Vec<String> = smallest.iter().rev().cloned().collect();
    let mut newest: Vec<usize> = (0..COUNT).collect();
    newest.sort_by_key(|&seg| std::cmp::Reverse(shapes[seg].slot));
    let newest: Vec<String> = newest.iter().map(|&seg| snapshot[seg].clone()).collect();
    let oldest: Vec<String> = newest.iter().rev().cloned().collect();
    let mut waved = snapshot.clone();
    waved.retain(|key| *key != smallest[0]);
    waved.insert(0, smallest[0].clone());
    assert_eq!(smallest[..4], fixture.keys_at(&[2, 7, 0, 5]));
    // What four partitions open first differs too, not only the orders.
    let orders = [&snapshot, &smallest, &largest, &newest, &oldest];
    let waves: BTreeSet<_> = orders.iter().map(|order| set(&order[..4])).collect();
    assert_eq!(waves.len(), orders.len(), "every order differs");

    // The open order of one partition, and an order whose first four are what
    // four partitions open first.
    let all = EVERY_ROW;
    let mut cases = vec![
        (all.to_string(), [0, 0, 0, 1], &largest, &largest),
        (
            format!("{all} ORDER BY ts DESC LIMIT {}", rows - 1),
            [0, 0, 0, 1],
            &newest,
            &newest,
        ),
        (
            format!("{all} ORDER BY ts LIMIT {}", rows - 1),
            [0, 0, 0, 1],
            &oldest,
            &oldest,
        ),
    ];
    for (sql, carried) in LOW_YIELD {
        for limit in [rows, rows + 1] {
            let sql = format!("{sql} LIMIT {limit}");
            cases.push((sql, carried, &snapshot, &snapshot));
        }
        let sql = format!("{sql} LIMIT {}", rows - 1);
        cases.push((sql, carried, &waved, &smallest));
    }
    for (sql, carried, order, first_of_four) in cases {
        for requests in [8, 0] {
            let case = format!("{sql}, budget {requests}");
            let alone = Setup::at(1).budget(requests, 64 << 20);
            let run = fixture.run_with(&sql, &alone).await;
            assert_eq!(run.carried(), carried, "{case}");
            assert_eq!(run.opened(), *order, "{case}");
            let width = |n: u64| if *order == waved { n } else { 0 };
            assert_eq!(run.pruning("firstWaveSegments"), width(1), "{case}");

            let four = Setup::at(4).budget(requests, 64 << 20);
            let held = Held::start(&fixture, &sql, &four, FaultPlan::empty());
            let first = held.in_flight().await;
            assert_eq!(set(&first), set(&first_of_four[..4]), "{case}");
            let run = held.finish().await;
            assert_eq!(run.pruning("firstWaveSegments"), width(4), "{case}");
        }
    }
}

/// 70 objects and a word that only the two largest hold, only the two
/// smallest, or none: a limit one object fills, one that takes both, and one
/// above every match return rows of the full scan, as many as there are up to
/// the limit, at every width with the budget on and off.
#[tokio::test]
async fn a_first_wave_scan_returns_rows_of_the_full_scan() {
    const COUNT: usize = 70;
    // Segment 0 is the largest object, segment 69 the smallest.
    for (matching, matches, takes_both) in [
        (vec![0, 1], 20, 15),
        (vec![COUNT - 2, COUNT - 1], 30, 25),
        (vec![], 0, 15),
    ] {
        let mut shapes = Sized::ranked(COUNT, |seg| COUNT - 1 - seg);
        for &seg in &matching {
            shapes[seg].needle = true;
        }
        let fixture = Sized::fixture(&shapes).await;
        against_the_snapshot(&fixture);
        for (sql, carried) in LOW_YIELD {
            let full = fixture.run(sql, 32).await;
            assert_eq!(full.rows.len(), matches, "{matching:?}: {sql}");
            for limit in [LOW_LIMIT, takes_both, 50] {
                let limited = format!("{sql} LIMIT {limit}");
                for partitions in [1, 16, 32, 64] {
                    for requests in [8, 0] {
                        let case =
                            format!("{matching:?}: {limited} at {partitions}, budget {requests}");
                        let setup = Setup::at(partitions).budget(requests, 64 << 20);
                        let run = fixture.run_with(&limited, &setup).await;
                        assert_eq!(run.carried(), carried, "{case}");
                        assert_limited(&run, &full, limit, &case);
                    }
                }
            }
        }
    }
}
