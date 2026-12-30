//! ADR-3492 decision D0: attribute the object-store GETs the benchmark's
//! stored-rows poll issues against an unfolded logs tenant (issue #3497).
//!
//! The harness polls `SELECT count(*) AS n FROM logs` every 15 s over
//! `[now - 7 days, now]` through `POST /api/v1/sql`, which runs it through
//! `SqlExecutor::execute_accounted_with`. This test runs that statement
//! through [`SqlExecutor::execute`], a wrapper over the same call, over a
//! `MemoryStore` holding N published, never-folded logs commit records, twice
//! in a row on one executor (one process, so its catalog caches carry over
//! between the two runs), and records the GETs per phase from the outcome's
//! phase accounting and per key prefix from a counting store underneath
//! everything.
//!
//! The catalog here differs from the server's in two ways that change the
//! figures, not the attribution. The server builds its catalog with
//! provisioning enforcement, which adds one GET of the tenant's provisioning
//! record to a cold query, so the server's cold poll is N + 2 where this test
//! pins N + 1. And the test freezes the catalog's monotonic clock, so its HEAD
//! cache (30 s TTL) never expires between the two queries, however long the
//! first one takes; in production, at the harness's 15 s interval, about every
//! other poll re-reads the HEAD, about half a GET per poll.
//!
//! Arms:
//! - N = 100, 1,000 and 5,000 at the shipped commit-record cache bound
//!   (`derive_cache_capacity_per_tenant(1, 2 s)`, 25,000 entries), so every
//!   record fits;
//! - N = 5,000 with the cache bound at 1,000 entries: the benchmark's end
//!   state in miniature, where the unfolded tail (about 179k data objects,
//!   one L0 commit record each) is larger than the 25,000-entry bound;
//! - N = 1,000 and 5,000 folded before the first query.
//!
//! Issue #3853 adds the poll as a sequence on one process, with commits
//! published between polls as ingest publishes them: a tail that fits the
//! cache (N = 100 and 1,000, then 10 new commits), a tail past the bound that
//! grows between polls, and a `ts`-bounded count.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use datafusion::arrow::array::Int64Array;
use ravel_catalog::{
    Catalog, CatalogConfig, RecordCacheBudget, RecordCacheCounters,
    derive_cache_capacity_per_tenant, derive_record_cache_process_max_bytes,
};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::{LogSegmentFetcher, SegmentFetcher};
use ravel_sql::{SpanSegmentFetcher, SqlConfig, SqlExecutor, SqlOutcome, SqlRequest};
use ravel_types::accounting::AccountedOp;
use ravel_types::{Signal, TenantId, TimeRange};
use uuid::Uuid;

const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
const NS_PER_DAY: i64 = 24 * NS_PER_HOUR;
/// Records per data object, so the count (2N) cannot pass by counting objects.
const ROWS_PER_OBJECT: usize = 2;
/// The commits are spread over this many ingest hours, as a 3 h run spreads its
/// flushes.
const INGEST_HOURS: u64 = 3;
/// First ingest hour bucket; any hour well after the epoch works.
const BASE_HOUR: u32 = 500_000;
/// The harness's statement, verbatim.
const SQL: &str = "SELECT count(*) AS n FROM logs";

// ---------------------------------------------------------------------------
// GET counting by key prefix
// ---------------------------------------------------------------------------

/// The object kinds a GET can address, from the key layout in
/// docs/catalog-and-mvcc.md.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyKind {
    /// `t/<th>/<signal>/c/<shard>/<hour>/<...>.cmt`.
    CommitRecord,
    /// `t/<th>/<signal>/l0/...` and `.../l1/...` objects.
    Data,
    /// `t/<th>/catalog/<signal>/HEAD` and `.../snap/<...>.csnap`.
    CatalogSnapshot,
    /// `t/<th>/catalog/<signal>/idx/...`.
    Index,
    Other,
}

const KINDS: [KeyKind; 5] = [
    KeyKind::CommitRecord,
    KeyKind::Data,
    KeyKind::CatalogSnapshot,
    KeyKind::Index,
    KeyKind::Other,
];

impl KeyKind {
    fn of(key: &str) -> Self {
        let parts: Vec<&str> = key.split('/').collect();
        if parts.first() != Some(&"t") || parts.len() < 4 {
            return KeyKind::Other;
        }
        match (parts[2], parts[3]) {
            ("catalog", _) if key.ends_with("/HEAD") || parts.get(4) == Some(&"snap") => {
                KeyKind::CatalogSnapshot
            }
            ("catalog", _) if parts.get(4) == Some(&"idx") => KeyKind::Index,
            (_, "c") if key.ends_with(".cmt") => KeyKind::CommitRecord,
            (_, "l0" | "l1") => KeyKind::Data,
            _ => KeyKind::Other,
        }
    }

    fn index(self) -> usize {
        KINDS.iter().position(|k| *k == self).expect("listed kind")
    }

    fn name(self) -> &'static str {
        match self {
            KeyKind::CommitRecord => "commit_record",
            KeyKind::Data => "data",
            KeyKind::CatalogSnapshot => "catalog_snapshot",
            KeyKind::Index => "index",
            KeyKind::Other => "other",
        }
    }
}

/// GETs by [`KeyKind`], plus LISTs and HEADs, counted below every cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct StoreCounts {
    gets: [u64; KINDS.len()],
    lists: u64,
    heads: u64,
}

impl StoreCounts {
    fn get(&self, kind: KeyKind) -> u64 {
        self.gets[kind.index()]
    }

    fn total_gets(&self) -> u64 {
        self.gets.iter().sum()
    }

    fn minus(&self, before: &StoreCounts) -> StoreCounts {
        let mut gets = [0u64; KINDS.len()];
        for (i, g) in gets.iter_mut().enumerate() {
            *g = self.gets[i] - before.gets[i];
        }
        StoreCounts {
            gets,
            lists: self.lists - before.lists,
            heads: self.heads - before.heads,
        }
    }
}

struct PrefixCountingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    gets: [AtomicU64; KINDS.len()],
    lists: AtomicU64,
    heads: AtomicU64,
}

impl PrefixCountingStore {
    fn new(inner: Arc<dyn ObjectStoreBackend>) -> Arc<Self> {
        Arc::new(PrefixCountingStore {
            inner,
            gets: Default::default(),
            lists: AtomicU64::new(0),
            heads: AtomicU64::new(0),
        })
    }

    fn counts(&self) -> StoreCounts {
        let mut gets = [0u64; KINDS.len()];
        for (g, c) in gets.iter_mut().zip(&self.gets) {
            *g = c.load(Ordering::Acquire);
        }
        StoreCounts {
            gets,
            lists: self.lists.load(Ordering::Acquire),
            heads: self.heads.load(Ordering::Acquire),
        }
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for PrefixCountingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.gets[KeyKind::of(key).index()].fetch_add(1, Ordering::AcqRel);
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.heads.fetch_add(1, Ordering::AcqRel);
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.lists.fetch_add(1, Ordering::AcqRel);
        self.inner.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.lists.fetch_add(1, Ordering::AcqRel);
        self.inner.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.lists.fetch_add(1, Ordering::AcqRel);
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        // The refusing default `put_multipart` is inherited, so say so.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

// ---------------------------------------------------------------------------
// Tenant fixture
// ---------------------------------------------------------------------------

fn tenant() -> TenantId {
    TenantId::new("get-attribution-3497".to_string())
}

fn log_record(ts: i64) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: format!("line at {ts}"),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// Ingest hour of commit `seq` (1-based) of `n`: the commits fill
/// [`INGEST_HOURS`] consecutive hours in publish order.
fn hour_of(seq: u64, n: u64) -> u32 {
    BASE_HOUR + u32::try_from((seq - 1) * INGEST_HOURS / n).expect("small hour offset")
}

/// Event timestamp of the first of data object `seq`'s rows; its others follow
/// at 1 ns steps. Inside the object's ingest hour, strictly increasing with
/// `seq` while `seq` stays below 3,000.
fn first_ts_of(seq: u64, n: u64) -> i64 {
    i64::from(hour_of(seq, n)) * NS_PER_HOUR + (seq as i64 % 3_000) * NS_PER_SEC
}

/// Write data object `seq` and publish its commit record through the real
/// commit API, as an ingest flush does.
async fn publish_object(store: &dyn ObjectStoreBackend, tenant: &TenantId, seq: u64, n: u64) {
    let hour = hour_of(seq, n);
    let ts0 = first_ts_of(seq, n);
    let records: Vec<LogRecord> = (0..ROWS_PER_OBJECT)
        .map(|i| log_record(ts0 + i as i64))
        .collect();
    let mut w = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant.hash().0,
            shard: 0,
            writer_id: [9u8; 16],
            writer_epoch: 1,
            writer_seq: seq,
        },
    );
    for r in &records {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    let min = records.iter().map(|r| r.ts_ns).min().expect("nonempty");
    let max = records.iter().map(|r| r.ts_ns).max().expect("nonempty");
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant.hash(),
        signal: Signal::Logs,
        shard: 0,
        writer_id: Uuid::from_u128(3_497),
        writer_epoch: 1,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: records.len() as u64,
        series_count: 1,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        min_ingest_ts_ns: min,
        max_ingest_ts_ns: max,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns: max,
        ingest_hour_bucket: hour,
    })
    .expect("valid logs commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("logs data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put rlog object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish logs commit record");
}

/// The instant every arm queries at: past the seal horizon of every ingest
/// hour written (`max_flush_lifetime + clock_skew_allowance +
/// fold_safety_margin` after the last hour ends), so a fold at this instant
/// seals all of them and the unfolded and folded arms query the same window.
fn now_ns() -> i64 {
    let cfg = CatalogConfig::default();
    let last_hour_end = (i64::from(BASE_HOUR) + INGEST_HOURS as i64) * NS_PER_HOUR;
    last_hour_end
        + cfg.max_flush_lifetime_ns
        + cfg.clock_skew_allowance_ns
        + cfg.fold_safety_margin_ns
        + NS_PER_SEC
}

fn request() -> SqlRequest {
    request_for(SQL)
}

fn request_for(sql: &str) -> SqlRequest {
    let now = now_ns();
    SqlRequest {
        sql: sql.to_string(),
        window: TimeRange {
            start_ns: now - 7 * NS_PER_DAY,
            end_ns: now,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: now,
        deadline: Duration::from_secs(120),
        row_window: false,
        max_rows: None,
        budgets: None,
    }
}

/// A monotonic clock stopped at zero, so no catalog HEAD cache entry expires
/// between the two queries of an arm.
struct FrozenMono;

impl ravel_cpu_gate::MonotonicClock for FrozenMono {
    fn now_nanos(&self) -> u64 {
        0
    }
}

/// A catalog over `store` whose HEAD cache ages on [`FrozenMono`].
fn frozen_catalog(store: &Arc<dyn ObjectStoreBackend>, config: CatalogConfig) -> Catalog {
    Catalog::new(Arc::clone(store), config)
        .expect("catalog")
        .with_monotonic_clock(Arc::new(FrozenMono))
}

fn catalog_config(cache_entries: usize) -> CatalogConfig {
    CatalogConfig {
        cache_capacity_per_tenant: cache_entries,
        ..CatalogConfig::default()
    }
}

/// The shipped commit-record cache bound: the server derives it from
/// `--shards` and `--max-flush-delay` (default 2 s), and at that cadence the
/// 25,000-entry cap decides it.
fn shipped_cache_entries() -> usize {
    derive_cache_capacity_per_tenant(1, Duration::from_secs(2))
}

/// `SqlConfig::default()` with the server's derived `max_segments`
/// (`DERIVED_MAX_SEGMENTS` in ravel-server, 1,000,000). The library default of
/// 1,024 refuses the folded arm: a sealed segment counts against the cap, a
/// recent unfolded one does not.
fn sql_config() -> SqlConfig {
    let mut config = SqlConfig::default();
    config.engine.max_segments = 1_000_000;
    config
}

// ---------------------------------------------------------------------------
// Measurement
// ---------------------------------------------------------------------------

/// One query's GETs, from the executor's phase accounting and from the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RunGets {
    resolve: u64,
    plan: u64,
    probe: u64,
    scan: u64,
    key_index: u64,
    commit_record_cache_hits: u64,
    store: StoreCounts,
}

impl RunGets {
    fn accounted_total(&self) -> u64 {
        self.resolve + self.plan + self.probe + self.scan + self.key_index
    }
}

struct Arm {
    label: &'static str,
    n: u64,
    cache_entries: usize,
    fold: bool,
}

fn count_of(outcome: &SqlOutcome) -> i64 {
    let batches = outcome.output.batches();
    assert_eq!(outcome.output.num_rows(), 1, "count(*) returns one row");
    let batch = batches.iter().find(|b| b.num_rows() > 0).expect("one row");
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("int64 count column")
        .value(0)
}

/// A query executor over `store` whose catalog holds `cache_entries` commit
/// records per tenant and ages its HEAD cache on [`FrozenMono`].
fn executor_over(store: &Arc<dyn ObjectStoreBackend>, cache_entries: usize) -> SqlExecutor {
    executor_with(store, catalog_config(cache_entries)).0
}

/// A query executor over `store` whose catalog is built from `config`, and
/// that catalog, whose record-cache counters the caller reads.
fn executor_with(
    store: &Arc<dyn ObjectStoreBackend>,
    config: CatalogConfig,
) -> (SqlExecutor, Arc<Catalog>) {
    let catalog = Arc::new(frozen_catalog(store, config));
    let executor = SqlExecutor::new(
        Arc::clone(&catalog),
        SegmentFetcher::new(Arc::clone(store)),
        LogSegmentFetcher::new(Arc::clone(store)),
        SpanSegmentFetcher::new(Arc::clone(store)),
        sql_config(),
        1 << 30,
    );
    (executor, catalog)
}

/// Run `req` once and return its GETs, after checking that it counted
/// `expected_rows` and that the phase accounting explains every GET the store
/// saw (otherwise the phase split attributes only part of the traffic).
async fn measure(
    counting: &PrefixCountingStore,
    executor: &SqlExecutor,
    tid: &TenantId,
    req: &SqlRequest,
    expected_rows: i64,
    label: &str,
) -> RunGets {
    let before = counting.counts();
    let outcome = executor
        .execute(tid.hash(), req)
        .await
        .expect("count(*) executes");
    let store_delta = counting.counts().minus(&before);
    assert_eq!(count_of(&outcome), expected_rows, "{label}: count");
    let pa = &outcome.phase_accounting;
    let run = RunGets {
        resolve: pa.resolve.s3_requests(AccountedOp::Get),
        plan: pa.plan.s3_requests(AccountedOp::Get),
        probe: pa.probe.s3_requests(AccountedOp::Get),
        scan: pa.scan.s3_requests(AccountedOp::Get),
        key_index: pa.key_index.s3_requests(AccountedOp::Get),
        commit_record_cache_hits: outcome.accounting.commit_record_cache_hits,
        store: store_delta,
    };
    assert_eq!(
        run.accounted_total(),
        run.store.total_gets(),
        "{label}: accounted GETs equal store GETs: {run:?}"
    );
    run
}

async fn run_arm(arm: &Arm) -> [RunGets; 2] {
    let tid = tenant();
    let counting = PrefixCountingStore::new(Arc::new(MemoryStore::new()));
    let store: Arc<dyn ObjectStoreBackend> = counting.clone();
    for seq in 1..=arm.n {
        publish_object(store.as_ref(), &tid, seq, arm.n).await;
    }
    if arm.fold {
        // A separate catalog, as the maintain role's fold is a separate
        // process: the query executor below starts with cold caches.
        let folder = frozen_catalog(&store, CatalogConfig::default());
        let report = folder
            .fold(
                &tid.hash(),
                Signal::Logs,
                Uuid::from_u128(1),
                now_ns(),
                &[],
                None,
            )
            .await
            .expect("fold");
        assert_eq!(
            report.watermark_hour,
            Some(hour_of(arm.n, arm.n)),
            "{}: the fold seals every written hour",
            arm.label
        );
        assert_eq!(report.entry_count, arm.n, "{}: folded entries", arm.label);
    }

    let executor = executor_over(&store, arm.cache_entries);
    let req = request();
    let expected_rows = i64::try_from(arm.n).unwrap() * ROWS_PER_OBJECT as i64;
    let mut runs = Vec::with_capacity(2);
    for _ in 0..2 {
        runs.push(measure(&counting, &executor, &tid, &req, expected_rows, arm.label).await);
    }
    let runs: [RunGets; 2] = runs.try_into().expect("two runs");
    for (i, r) in runs.iter().enumerate() {
        let by_kind: Vec<String> = KINDS
            .iter()
            .map(|k| format!("{}={}", k.name(), r.store.get(*k)))
            .collect();
        println!(
            "D0 arm={} n={} cache_entries={} fold={} run={} gets: resolve={} plan={} probe={} \
             scan={} key_index={} | by key: {} | lists={} heads={} commit_record_cache_hits={}",
            arm.label,
            arm.n,
            arm.cache_entries,
            arm.fold,
            i + 1,
            r.resolve,
            r.plan,
            r.probe,
            r.scan,
            r.key_index,
            by_kind.join(" "),
            r.store.lists,
            r.store.heads,
            r.commit_record_cache_hits,
        );
    }
    runs
}

/// The figures a run is expected to show: GETs only in the resolve phase,
/// `commit_records` of them on commit records and `snapshot` on the catalog
/// HEAD/snapshot keys, none on data or index objects.
fn resolve_only(commit_records: u64, snapshot: u64, lists: u64, cache_hits: u64) -> RunGets {
    let mut gets = [0u64; KINDS.len()];
    gets[KeyKind::CommitRecord.index()] = commit_records;
    gets[KeyKind::CatalogSnapshot.index()] = snapshot;
    RunGets {
        resolve: commit_records + snapshot,
        plan: 0,
        probe: 0,
        scan: 0,
        key_index: 0,
        commit_record_cache_hits: cache_hits,
        store: StoreCounts {
            gets,
            lists,
            heads: 0,
        },
    }
}

/// Below the cache bound, the first query on a process issues one resolve GET
/// per unfolded commit record plus one catalog HEAD GET (N + 1, exactly linear
/// with slope 1), and nothing in plan, probe or scan: the count is answered
/// from the records' `sample_count`. The repeat query issues no GET at all,
/// only the commit-prefix LISTs, because every record is served from the
/// catalog's per-process commit-record cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfolded_count_issues_one_get_per_commit_record_once_per_process() {
    let shipped = shipped_cache_entries();
    assert_eq!(shipped, 25_000, "the shipped commit-record cache bound");

    // (N, commit-prefix LISTs per query).
    let cases = [(100u64, 2u64), (1_000, 3), (5_000, 7)];
    let mut first_run_gets = Vec::new();
    for (n, lists) in cases {
        let arm = Arm {
            label: "unfolded",
            n,
            cache_entries: shipped,
            fold: false,
        };
        let [first, second] = run_arm(&arm).await;
        assert_eq!(first, resolve_only(n, 1, lists, 0), "N={n}: first query");
        assert_eq!(second, resolve_only(0, 0, lists, n), "N={n}: repeat query");
        first_run_gets.push((n, first.store.total_gets()));
    }
    // GETs per cold query = N + 1 at every N: slope 1, intercept 1.
    for (n, gets) in &first_run_gets {
        assert_eq!(*gets, n + 1, "N={n}: cold GETs are N + 1");
    }
}

/// Past the cache bound the repeat query is no longer free: it refetches every
/// record the bound could not hold, N - bound GETs per query, every query. At
/// the benchmark's end state (about 179k unfolded records against the shipped
/// 25,000) the same arithmetic would give at least about 154k GETs per poll.
/// It is a lower bound: these records declare no column statistics, so the
/// 25,000-entry cap binds before the cache's byte budget, and records that
/// carry statistics fill the byte budget with fewer entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfolded_count_past_the_cache_bound_refetches_the_overflow_every_query() {
    let (n, bound) = (5_000u64, 1_000usize);
    let arm = Arm {
        label: "over-cache-bound",
        n,
        cache_entries: bound,
        fold: false,
    };
    let [first, second] = run_arm(&arm).await;
    let bound = bound as u64;
    assert_eq!(first, resolve_only(n, 1, 7, 0), "first query");
    assert_eq!(second, resolve_only(n - bound, 0, 7, bound), "repeat query");
}

/// Folding first takes the commit records out of the query path: the cold
/// query reads the catalog HEAD and one snapshot part (2 GETs, whatever N),
/// the repeat query reads nothing, and neither lists more than 2 pages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn folded_count_reads_the_snapshot_not_the_commit_records() {
    for n in [1_000u64, 5_000] {
        let arm = Arm {
            label: "folded",
            n,
            cache_entries: shipped_cache_entries(),
            fold: true,
        };
        let [first, second] = run_arm(&arm).await;
        assert_eq!(first, resolve_only(0, 2, 2, 0), "N={n}: first query");
        assert_eq!(second, resolve_only(0, 0, 2, 0), "N={n}: repeat query");
    }
}

// ---------------------------------------------------------------------------
// Issue #3853: the poll as a sequence, with ingest running between polls
// ---------------------------------------------------------------------------

/// One process polling one never-folded logs tenant while ingest keeps
/// publishing: the shape of the #3853 benchmark, where commits land between
/// every two polls.
struct Poller {
    counting: Arc<PrefixCountingStore>,
    store: Arc<dyn ObjectStoreBackend>,
    executor: SqlExecutor,
    catalog: Arc<Catalog>,
    tid: TenantId,
    published: u64,
    /// The commit count the fixture's hour and timestamp layout is computed
    /// over ([`hour_of`]), fixed up front so a commit's hour does not move as
    /// more are published.
    planned: u64,
}

impl Poller {
    fn new(planned: u64, cache_entries: usize) -> Self {
        Self::with_config(planned, catalog_config(cache_entries))
    }

    fn with_config(planned: u64, config: CatalogConfig) -> Self {
        let counting = PrefixCountingStore::new(Arc::new(MemoryStore::new()));
        let store: Arc<dyn ObjectStoreBackend> = counting.clone();
        let (executor, catalog) = executor_with(&store, config);
        Poller {
            counting,
            store,
            executor,
            catalog,
            tid: tenant(),
            published: 0,
            planned,
        }
    }

    /// Publish commits until `upto` have been published in total.
    async fn publish_to(&mut self, upto: u64) {
        assert!(upto <= self.planned, "publish within the planned layout");
        for seq in self.published + 1..=upto {
            publish_object(self.store.as_ref(), &self.tid, seq, self.planned).await;
        }
        self.published = upto;
    }

    async fn poll(&self, sql: &str, expected_rows: i64, label: &str) -> RunGets {
        measure(
            &self.counting,
            &self.executor,
            &self.tid,
            &request_for(sql),
            expected_rows,
            label,
        )
        .await
    }

    async fn poll_count(&self, label: &str) -> RunGets {
        let rows = i64::try_from(self.published).unwrap() * ROWS_PER_OBJECT as i64;
        self.poll(SQL, rows, label).await
    }

    /// [`Self::poll_count`], with what the poll moved on the commit-record
    /// cache's counters.
    async fn poll_count_counted(&self, label: &str) -> (RunGets, RecordCacheCounters) {
        let before = self.catalog.commit_record_cache_counters();
        let run = self.poll_count(label).await;
        let after = self.catalog.commit_record_cache_counters();
        let moved = RecordCacheCounters {
            hits: after.hits - before.hits,
            misses: after.misses - before.misses,
            evictions_tenant_ceiling: after.evictions_tenant_ceiling
                - before.evictions_tenant_ceiling,
            evictions_process_budget: after.evictions_process_budget
                - before.evictions_process_budget,
        };
        (run, moved)
    }
}

fn print_run(label: &str, r: &RunGets) {
    let by_kind: Vec<String> = KINDS
        .iter()
        .map(|k| format!("{}={}", k.name(), r.store.get(*k)))
        .collect();
    println!(
        "3853 {label} gets: resolve={} plan={} probe={} scan={} key_index={} | by key: {} | \
         lists={} heads={} commit_record_cache_hits={}",
        r.resolve,
        r.plan,
        r.probe,
        r.scan,
        r.key_index,
        by_kind.join(" "),
        r.store.lists,
        r.store.heads,
        r.commit_record_cache_hits,
    );
}

/// GETs of one run by key class, in [`KINDS`] order.
fn gets_by_kind(r: &RunGets) -> [u64; KINDS.len()] {
    r.store.gets
}

/// `[commit_record, data, catalog_snapshot, index, other]`.
fn kinds(commit_record: u64, data: u64, catalog_snapshot: u64) -> [u64; KINDS.len()] {
    let mut gets = [0u64; KINDS.len()];
    gets[KeyKind::CommitRecord.index()] = commit_record;
    gets[KeyKind::Data.index()] = data;
    gets[KeyKind::CatalogSnapshot.index()] = catalog_snapshot;
    gets
}

/// While the unfolded tail fits the commit-record cache, the poll costs what a
/// correct cache costs: the first poll on a process GETs every unfolded commit
/// record and the catalog HEAD, a repeat poll GETs nothing, and a poll after
/// ingest published `NEW` more commits GETs exactly those `NEW` records. No
/// poll reads a data object, index object or anything else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfolded_poll_gets_only_new_commit_records_while_the_tail_fits() {
    const NEW: u64 = 10;
    for n in [100u64, 1_000] {
        let mut p = Poller::new(n + NEW, shipped_cache_entries());
        p.publish_to(n).await;
        let first = p.poll_count("fits first").await;
        let repeat = p.poll_count("fits repeat").await;
        p.publish_to(n + NEW).await;
        let after_new = p.poll_count("fits after-new").await;
        for (label, r) in [
            ("first", &first),
            ("repeat", &repeat),
            ("after-new", &after_new),
        ] {
            print_run(&format!("fits n={n} {label}"), r);
        }
        assert_eq!(gets_by_kind(&first), kinds(n, 0, 1), "N={n}: first poll");
        assert_eq!(first.commit_record_cache_hits, 0, "N={n}: first poll");
        assert_eq!(gets_by_kind(&repeat), kinds(0, 0, 0), "N={n}: repeat poll");
        assert_eq!(repeat.commit_record_cache_hits, n, "N={n}: repeat poll");
        assert_eq!(
            gets_by_kind(&after_new),
            kinds(NEW, 0, 0),
            "N={n}: a poll after {NEW} new commits GETs exactly those"
        );
        assert_eq!(
            after_new.commit_record_cache_hits, n,
            "N={n}: after-new poll"
        );
    }
}

/// The growing-tail arm (issue #3853): the derived entry bound is 200 and the
/// unfolded tail runs 300, 300, 350, 400, 450 over five polls on one process.
const CLIMB_BOUND: usize = 200;
const CLIMB_START: u64 = 300;
const CLIMB_STEP: u64 = 50;
const CLIMB_STEPS: u64 = 3;

/// A process memory budget a 32 GB host derives from `MemTotal` (32,903,794,688
/// bytes on the ADR-1170 reference host) minus the 2 GiB overhead reserve.
const MEMORY_BUDGET_32_GB: u64 = 30_756_311_040;

/// What one poll of the growing-tail arm moved.
struct ClimbPoll {
    commit_gets: u64,
    hits: u64,
    counters: RecordCacheCounters,
}

/// Run the growing-tail arm on a catalog built from `config` and return each
/// poll's commit-record GETs, the resolve's commit-record cache hits, and the
/// commit-record cache's counters. Every poll GETs only commit records, plus
/// the catalog HEAD on the first.
async fn climb(config: CatalogConfig, label: &str) -> (Vec<ClimbPoll>, Arc<Catalog>) {
    let mut p = Poller::with_config(CLIMB_START + CLIMB_STEP * CLIMB_STEPS, config);
    p.publish_to(CLIMB_START).await;
    let mut runs = vec![
        p.poll_count_counted("climb first").await,
        p.poll_count_counted("climb repeat").await,
    ];
    for step in 1..=CLIMB_STEPS {
        p.publish_to(CLIMB_START + CLIMB_STEP * step).await;
        runs.push(p.poll_count_counted("climb after-step").await);
    }
    let mut polls = Vec::new();
    for (i, (r, counters)) in runs.iter().enumerate() {
        print_run(&format!("climb {label} poll={}", i + 1), r);
        let commit_gets = r.store.get(KeyKind::CommitRecord);
        let snapshot = u64::from(i == 0);
        assert_eq!(
            gets_by_kind(r),
            kinds(commit_gets, 0, snapshot),
            "{label} poll {}: commit records and the cold HEAD only",
            i + 1
        );
        polls.push(ClimbPoll {
            commit_gets,
            hits: r.commit_record_cache_hits,
            counters: *counters,
        });
    }
    (polls, Arc::clone(&p.catalog))
}

fn commit_gets(polls: &[ClimbPoll]) -> Vec<u64> {
    polls.iter().map(|p| p.commit_gets).collect()
}

fn hits(polls: &[ClimbPoll]) -> Vec<u64> {
    polls.iter().map(|p| p.hits).collect()
}

/// The cache's miss counter moves by exactly the poll's commit-record GETs,
/// and its hit counter by the resolve's commit-record cache hits.
fn assert_counters_match_gets(polls: &[ClimbPoll], label: &str) {
    for (i, p) in polls.iter().enumerate() {
        assert_eq!(
            p.counters.misses,
            p.commit_gets,
            "{label} poll {}: misses",
            i + 1
        );
        assert_eq!(p.counters.hits, p.hits, "{label} poll {}: hits", i + 1);
    }
}

fn evictions(polls: &[ClimbPoll]) -> Vec<(u64, u64)> {
    polls
        .iter()
        .map(|p| {
            (
                p.counters.evictions_tenant_ceiling,
                p.counters.evictions_process_budget,
            )
        })
        .collect()
}

/// What one commit-record entry of this fixture is charged, measured: the
/// commit cache's held bytes over its entries once a cold poll has admitted
/// the whole 300-record tail under a budget that holds it.
async fn fixture_entry_bytes() -> u64 {
    let (_, catalog) = climb(
        CatalogConfig {
            record_cache_budget: Some(RecordCacheBudget::new(u64::MAX)),
            ..catalog_config(CLIMB_BOUND)
        },
        "measure",
    )
    .await;
    let totals = catalog.commit_record_cache_totals();
    assert_eq!(totals.entries, CLIMB_START + CLIMB_STEP * CLIMB_STEPS);
    assert_eq!(
        totals.charged_bytes % totals.entries,
        0,
        "every entry of the fixture is charged the same"
    );
    totals.charged_bytes / totals.entries
}

/// With no process-wide budget, which is what a process whose memory budget
/// is unknown runs, the per-tenant entry bound decides: once the unfolded
/// tail is larger than the bound, every poll re-GETs `tail - bound` records,
/// and the tail grows by what ingest published since the last poll, so GETs
/// per poll climb on every poll until a fold seals hours. That is the #3853
/// benchmark's curve at today's figures: 25,000 entries at the 45 MB
/// per-tenant budget against a tail that reaches about 130,000.
///
/// The `tail - bound` floor is what any cache of `bound` entries pays when one
/// resolve reads all `tail` records, because the resolve looks every key up
/// before it issues a GET (`a_bound_below_the_hot_region_loses_the_saving` in
/// ravel-catalog's tests/hot_record_cache.rs). No eviction order removes it;
/// only capacity does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfolded_poll_past_the_cache_bound_climbs_with_the_tail() {
    let (polls, _) = climb(catalog_config(CLIMB_BOUND), "no-process-budget").await;
    assert_eq!(
        commit_gets(&polls),
        vec![300, 100, 150, 200, 250],
        "commit-record GETs per poll: the cold tail, then tail - bound on every poll"
    );
    assert_eq!(
        hits(&polls),
        vec![0, 200, 200, 200, 200],
        "the cache serves exactly its bound on every warm poll"
    );
    assert_counters_match_gets(&polls, "no-process-budget");
    assert_eq!(
        evictions(&polls),
        vec![(100, 0), (100, 0), (150, 0), (200, 0), (250, 0)],
        "every record admitted past the bound evicts one, on the per-tenant bound"
    );
}

/// At the default with a known memory budget the process-wide budget is on
/// (2% of a 32 GB host's budget, 615,126,220 bytes), the derived entry bound
/// no longer caps the tenant, and the cache holds the whole tail: after the
/// cold poll, each poll GETs only the commits published since the previous
/// one, 0 and then 50 per poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfolded_poll_at_the_default_process_budget_gets_only_new_commits() {
    let process_max_bytes = derive_record_cache_process_max_bytes(MEMORY_BUDGET_32_GB);
    assert_eq!(process_max_bytes, 615_126_220);
    let (polls, _) = climb(
        CatalogConfig {
            record_cache_budget: Some(RecordCacheBudget::new(process_max_bytes)),
            ..catalog_config(CLIMB_BOUND)
        },
        "default-process-budget",
    )
    .await;
    assert_eq!(commit_gets(&polls), vec![300, 0, 50, 50, 50]);
    assert_eq!(hits(&polls), vec![0, 300, 300, 350, 400]);
    assert_counters_match_gets(&polls, "default-process-budget");
    assert_eq!(evictions(&polls), vec![(0, 0); 5], "nothing is evicted");
}

/// A process-wide budget set one entry below the tail, over a floor below it,
/// keeps re-reading: the cache holds 299 records, so each poll GETs the tail
/// minus 299 plus nothing else, 1, 51, 101, 151 after the cold poll, and every
/// eviction is a process-budget one. The same budget at the server's floor
/// (10,000 entries per cache, above this 450-record tail) holds the whole tail,
/// because process-budget eviction never takes a tenant below its floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfolded_poll_with_the_process_budget_below_the_tail() {
    let e = fixture_entry_bytes().await;
    println!("3853 fixture commit-record entry bytes={e}");
    assert!(
        (800..=900).contains(&e),
        "a logs commit record with no declared statistics is charged {e} bytes, \
         inside the 900-byte planning rate"
    );
    let held = CLIMB_START - 1;
    let below_tail = RecordCacheBudget {
        process_max_bytes: held * e,
        floor_bytes_per_cache: 100 * e,
        per_tenant_ceiling: false,
    };
    let (polls, _) = climb(
        CatalogConfig {
            record_cache_budget: Some(below_tail),
            ..catalog_config(CLIMB_BOUND)
        },
        "below-tail",
    )
    .await;
    assert_eq!(commit_gets(&polls), vec![300, 1, 51, 101, 151]);
    assert_eq!(hits(&polls), vec![0, 299, 299, 299, 299]);
    assert_counters_match_gets(&polls, "below-tail");
    assert_eq!(
        evictions(&polls),
        vec![(0, 1), (0, 1), (0, 51), (0, 101), (0, 151)]
    );

    let (polls, _) = climb(
        CatalogConfig {
            record_cache_budget: Some(RecordCacheBudget::new(held * e)),
            ..catalog_config(CLIMB_BOUND)
        },
        "below-tail-at-the-floor",
    )
    .await;
    assert_eq!(commit_gets(&polls), vec![300, 0, 50, 50, 50]);
    assert_counters_match_gets(&polls, "below-tail-at-the-floor");
    assert_eq!(
        evictions(&polls),
        vec![(0, 0); 5],
        "the floor holds the tail"
    );
}

/// A `ts` bound does not shrink the unfolded records a poll resolves, and a
/// bound that cuts through one data object turns the count into a scan.
///
/// The resolve lists every ingest hour from `max_ingest_lag` (2 h) before the
/// bound, so a bound inside the newest of the three written hours still
/// resolves the whole unfolded tail: the cold poll GETs all `N` commit records
/// either way. A bound that contains every object it touches is still
/// answered from the records' `sample_count`, with no data GET. A bound that
/// starts inside one object makes the committed counts inexact
/// (`LogsScanExec::stats_are_exact`), so the statement scans, one whole-object
/// GET per data object the bound overlaps: the second cost a recent-window
/// count pays on top of the resolve.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn time_bounded_count_resolves_the_whole_tail_and_scans_when_the_bound_cuts_an_object() {
    const N: u64 = 300;
    // The newest hour holds commits 201..=300; the bound starts at commit 251.
    const FROM_SEQ: u64 = 251;
    let tail_objects = N - FROM_SEQ + 1;
    let mut p = Poller::new(N, shipped_cache_entries());
    p.publish_to(N).await;

    let aligned_ns = first_ts_of(FROM_SEQ, N);
    let aligned_sql =
        format!("SELECT count(*) AS n FROM logs WHERE ts >= to_timestamp_nanos({aligned_ns})");
    let cutting_sql = format!(
        "SELECT count(*) AS n FROM logs WHERE ts >= to_timestamp_nanos({})",
        aligned_ns + 1
    );
    let rows_per_object = ROWS_PER_OBJECT as i64;
    let aligned_rows = i64::try_from(tail_objects).unwrap() * rows_per_object;

    let aligned_cold = p.poll(&aligned_sql, aligned_rows, "aligned cold").await;
    let aligned_warm = p.poll(&aligned_sql, aligned_rows, "aligned warm").await;
    let cutting = p.poll(&cutting_sql, aligned_rows - 1, "cutting warm").await;
    for (label, r) in [
        ("aligned cold", &aligned_cold),
        ("aligned warm", &aligned_warm),
        ("cutting warm", &cutting),
    ] {
        print_run(&format!("bounded n={N} {label}"), r);
    }
    assert_eq!(
        gets_by_kind(&aligned_cold),
        kinds(N, 0, 1),
        "a contained bound: every unfolded record, the HEAD, no data object"
    );
    assert_eq!(gets_by_kind(&aligned_warm), kinds(0, 0, 0), "repeat");
    assert_eq!(
        gets_by_kind(&cutting),
        kinds(0, tail_objects, 0),
        "a cutting bound scans every overlapped object, one GET each"
    );
    assert_eq!(cutting.scan, tail_objects, "the data GETs are scan-phase");
}
