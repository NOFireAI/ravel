//! The plan pass and the fast-path verdict run each segment's read and decode
//! in a task of its own: the tasks use several runtime threads, at most the
//! pass's bound of them is in flight, dropping the pass aborts them, and an
//! error or a panic in one reaches the caller.

use std::panic::AssertUnwindSafe;
use std::sync::Condvar;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use ravel_catalog::SegmentLevel;
use ravel_logseg::decoded_cache::DecodedColumnCache;
use ravel_logseg::record::stream_attrs_bytes;
use ravel_logseg::{ObjectIdentity, RlogConfig, RlogWriter};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::BlockRangeFetcher;
use ravel_types::logstream::log_stream_id;
use uuid::Uuid;

use super::*;

mod plan_estimates;

const TENANT: TenantHash = TenantHash([7u8; 16]);
const BLOCKS: usize = 12;
/// How long a test waits for something that is due before it fails.
const PATIENCE: Duration = Duration::from_secs(10);

/// The two passes under test.
#[derive(Clone, Copy, Debug)]
enum Pass {
    Plan,
    Verdict,
}

/// One current-thread test per pass for each check.
macro_rules! on_each_pass {
    ($($check:ident: $plan:ident, $verdict:ident;)*) => {$(
        #[tokio::test]
        async fn $plan() {
            $check(Pass::Plan).await;
        }

        #[tokio::test]
        async fn $verdict() {
            $check(Pass::Verdict).await;
        }
    )*};
}

on_each_pass! {
    reads_stay_within_the_bound:
        at_most_the_bound_of_plan_reads_is_in_flight,
        at_most_the_bound_of_verdict_reads_is_in_flight;
    drop_aborts_the_reads:
        dropping_the_plan_pass_aborts_its_reads,
        dropping_the_verdict_aborts_its_reads;
    a_failed_read_keeps_its_error:
        a_failed_read_fails_the_plan_pass_with_its_own_error,
        a_failed_read_fails_the_verdict_with_its_own_error;
    a_corrupt_object_is_corrupt:
        a_corrupt_object_fails_the_plan_pass_as_corrupt,
        a_corrupt_object_fails_the_verdict_as_corrupt;
    a_panicking_read_unwinds:
        a_panicking_read_panics_the_plan_pass,
        a_panicking_read_panics_the_verdict;
}

/// What a GET of the store does before it reads.
enum Hook {
    None,
    /// The first GET of each key blocks its thread until `parties` have.
    Meet(Meeting),
    /// Every GET stays pending until the gate opens.
    Hold(tokio::sync::watch::Receiver<bool>),
    /// A GET of `key` fails, any other stays pending.
    FailOne {
        key: String,
    },
    /// A GET of `key` panics.
    PanicOn {
        key: String,
    },
}

/// A `std::sync::Barrier` whose wait is bounded.
struct Meeting {
    parties: usize,
    arrived: Mutex<usize>,
    all_here: Condvar,
    missed: AtomicBool,
}

impl Meeting {
    fn wait(&self) {
        let mut arrived = self.arrived.lock().expect("lock");
        *arrived += 1;
        self.all_here.notify_all();
        let (_arrived, timeout) = self
            .all_here
            .wait_timeout_while(arrived, PATIENCE, |n| *n < self.parties)
            .expect("lock");
        if timeout.timed_out() {
            self.missed.store(true, Ordering::SeqCst);
        }
    }
}

struct HookStore {
    inner: MemoryStore,
    hook: Hook,
    /// The keys read, in order of their first GET.
    keys: Mutex<Vec<String>>,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    /// GETs dropped before they returned.
    dropped: AtomicUsize,
}

/// One GET in flight; counted as dropped unless it returned.
struct InFlight<'a> {
    store: &'a HookStore,
    returned: bool,
}

impl<'a> InFlight<'a> {
    fn enter(store: &'a HookStore) -> Self {
        let now = store.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        store.peak.fetch_max(now, Ordering::SeqCst);
        InFlight {
            store,
            returned: false,
        }
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.store.in_flight.fetch_sub(1, Ordering::SeqCst);
        if !self.returned {
            self.store.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl HookStore {
    fn keys(&self) -> Vec<String> {
        self.keys.lock().expect("lock").clone()
    }

    fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    fn dropped(&self) -> usize {
        self.dropped.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for HookStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let first = {
            let mut keys = self.keys.lock().expect("lock");
            let first = !keys.iter().any(|k| k == key);
            if first {
                keys.push(key.to_string());
            }
            first
        };
        let mut flight = InFlight::enter(self);
        match &self.hook {
            Hook::Meet(meeting) if first => meeting.wait(),
            Hook::None | Hook::Meet(_) => {}
            Hook::Hold(open) => {
                let mut open = open.clone();
                open.wait_for(|open| *open).await.expect("the gate lives");
            }
            Hook::FailOne { key: failing } if key == failing => {
                flight.returned = true;
                return Err(StoreError::Permanent("scripted".into()));
            }
            Hook::FailOne { .. } => std::future::pending::<()>().await,
            Hook::PanicOn { key: failing } => {
                assert!(key != failing, "scripted panic reading {key}");
            }
        }
        let outcome = self.inner.get(key, range).await;
        flight.returned = true;
        outcome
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

fn key(i: usize) -> String {
    format!("t/task{i}.rlog")
}

/// One-record blocks with timestamps `0..BLOCKS`.
fn object(seq: u64) -> Vec<u8> {
    let cfg = RlogConfig {
        block_target_records: 1,
        group_target_blocks: 4,
        ..RlogConfig::default()
    };
    let identity = ObjectIdentity {
        tenant_hash: TENANT.0,
        shard: 0,
        writer_id: [2u8; 16],
        writer_epoch: 1,
        writer_seq: seq,
    };
    let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
    let mut writer = RlogWriter::new(cfg, identity);
    for ts in 0..BLOCKS as i64 {
        writer
            .push(ravel_logseg::LogRecord {
                stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: format!("row {ts} {}", "payload ".repeat(32)),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .expect("push");
    }
    writer.finish().expect("finish")
}

fn seg_ref(i: usize, size: usize) -> SegmentRef {
    SegmentRef {
        data_object_key: key(i),
        object_size: size as u64,
        min_event_ts_ns: 0,
        max_event_ts_ns: BLOCKS as i64 - 1,
        ingest_hour_bucket: 0,
        sample_count: BLOCKS as u64,
        series_count: 0,
        shard: 0,
        content_hash: [i as u8 + 1; 32],
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: i as u64 + 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

/// `n` stored segments behind `hook`, and a fetcher that plans each of them
/// with ranged reads and no read cache.
async fn fixture(n: usize, hook: Hook) -> (Arc<HookStore>, Vec<SegmentRef>, LogSegmentFetcher) {
    let store = Arc::new(HookStore {
        inner: MemoryStore::new(),
        hook,
        keys: Mutex::default(),
        in_flight: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        dropped: AtomicUsize::new(0),
    });
    let mut segments = Vec::new();
    for i in 0..n {
        let obj = object(i as u64 + 1);
        segments.push(seg_ref(i, obj.len()));
        store
            .put(&key(i), Bytes::from(obj), PutOptions::default())
            .await
            .expect("put");
    }
    let backend = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend))
        .with_block_range(
            BlockRangeFetcher::new(backend)
                .with_suffix_len(256)
                .with_whole_object_threshold(0),
        )
        .with_block_range_threshold(0)
        .with_decoded_cache(Arc::new(DecodedColumnCache::new(1 << 30, None)));
    (store, segments, fetcher)
}

fn ctx(fetcher: LogSegmentFetcher) -> Arc<PartitionCtx> {
    let phase_accounting = PhaseAccounting::new();
    Arc::new(PartitionCtx {
        fetcher,
        tenant_hash: TENANT,
        query: LogQuery::new(0, 100).with_content(Predicate::Contains {
            key: "k".into(),
            needle: "row".into(),
            negated: false,
        }),
        columns: ColumnSelection::all(),
        projected_fraction: 1.0,
        budget: ScanBudget::unlimited(&phase_accounting),
        phase_accounting,
        serve_deferred: Default::default(),
        key_index_route: None,
        wanted: None,
    })
}

/// `pass` over `segments`, `bound` reads at a time, as the scan builds it.
fn pass_future(
    pass: Pass,
    ctx: &Arc<PartitionCtx>,
    segments: &[SegmentRef],
    bound: usize,
) -> CountsFuture {
    let (cell, segments) = (Arc::new(OnceCell::new()), Arc::new(segments.to_vec()));
    match pass {
        Pass::Plan => plan_counts_future(
            cell,
            Arc::new(RoutesCell::new()),
            Arc::clone(ctx),
            segments,
            bound,
            true,
            None,
            None,
            Time::new(),
            ExecutionPlanMetricsSet::new(),
        ),
        Pass::Verdict => {
            fast_path_verdict_future(false, cell, Arc::clone(ctx), segments, bound, Time::new())
                .expect("a Contains scan with a decoded cache makes a verdict")
        }
    }
}

/// Waits until `done`, failing with `what` when it is not within [`PATIENCE`].
async fn until(what: &str, done: impl Fn() -> bool) {
    let waited = tokio::time::timeout(PATIENCE, async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "{what}");
}

/// Lets every task that can run do so, on a current-thread runtime.
async fn settle() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

/// Two segments' first reads each block their thread until the other has
/// started. Both reads in one task miss each other.
async fn reads_meet(pass: Pass) {
    let meeting = Meeting {
        parties: 2,
        arrived: Mutex::new(0),
        all_here: Condvar::new(),
        missed: AtomicBool::new(false),
    };
    let (store, segments, fetcher) = fixture(2, Hook::Meet(meeting)).await;
    pass_future(pass, &ctx(fetcher), &segments, 2)
        .await
        .expect("pass");
    let Hook::Meet(meeting) = &store.hook else {
        unreachable!("the fixture's hook");
    };
    assert_eq!(*meeting.arrived.lock().expect("lock"), 2);
    assert!(
        !meeting.missed.load(Ordering::SeqCst),
        "{pass:?}: a blocked read kept the other from starting: both run on one thread"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plan_reads_run_on_several_threads() {
    reads_meet(Pass::Plan).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn verdict_reads_run_on_several_threads() {
    reads_meet(Pass::Verdict).await;
}

/// Seven segments at a bound of 3: with every GET held, 3 are in flight and
/// no other segment has been read; over the whole pass the peak is 3.
async fn reads_stay_within_the_bound(pass: Pass) {
    const SEGMENTS: usize = 7;
    const BOUND: usize = 3;
    let (gate, open) = tokio::sync::watch::channel(false);
    let (store, segments, fetcher) = fixture(SEGMENTS, Hook::Hold(open)).await;
    let ctx = ctx(fetcher);
    let run = tokio::spawn(pass_future(pass, &ctx, &segments, BOUND));
    until("the bound's reads start", || store.in_flight() >= BOUND).await;
    settle().await;
    assert_eq!(store.in_flight(), BOUND, "{pass:?}");
    assert_eq!(store.keys(), [key(0), key(1), key(2)], "{pass:?}");

    gate.send(true).expect("open the gate");
    run.await.expect("join").expect("pass");
    assert_eq!(store.keys().len(), SEGMENTS, "{pass:?}");
    assert_eq!(store.peak.load(Ordering::SeqCst), BOUND, "{pass:?}");
}

/// Dropping a pass whose reads are held drops those reads and starts none.
async fn drop_aborts_the_reads(pass: Pass) {
    const BOUND: usize = 3;
    let (_gate, open) = tokio::sync::watch::channel(false);
    let (store, segments, fetcher) = fixture(5, Hook::Hold(open)).await;
    let ctx = ctx(fetcher);
    let mut run = pass_future(pass, &ctx, &segments, BOUND);
    while store.in_flight() < BOUND {
        assert!(futures::poll!(&mut run).is_pending());
        tokio::task::yield_now().await;
    }
    assert_eq!(store.dropped(), 0, "{pass:?}");
    drop(run);
    until("the held reads are dropped with the pass", || {
        store.dropped() == BOUND
    })
    .await;
    settle().await;
    assert_eq!(store.in_flight(), 0, "{pass:?}");
    assert_eq!(store.keys().len(), BOUND, "{pass:?}");
}

/// The same through `LogsScanExec::execute`: the pending erasure matches no
/// record and only keeps the scan off the fast path, so it plans.
#[tokio::test]
async fn dropping_the_scan_aborts_its_plan_reads() {
    const PARTITIONS: usize = 3;
    let (_gate, open) = tokio::sync::watch::channel(false);
    let (store, segments, fetcher) = fixture(5, Hook::Hold(open)).await;
    let snapshot = Snapshot {
        segments,
        pending_erasure: vec![ravel_proto::commit::v1::ErasureRequest {
            predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
                key: "absent-key".into(),
                value: "absent-value".into(),
            }],
            ..Default::default()
        }],
        ..Snapshot::default()
    };
    let plan = crate::LogsTableProvider::new(snapshot, TENANT, fetcher, PhaseAccounting::new())
        .plan(PARTITIONS)
        .expect("plan");
    let mut scan = plan
        .execute(0, Arc::new(TaskContext::default()))
        .expect("execute");
    while store.in_flight() < PARTITIONS {
        assert!(futures::poll!(scan.next()).is_pending());
        tokio::task::yield_now().await;
    }
    drop(scan);
    until("the held plan reads are dropped with the scan", || {
        store.dropped() == PARTITIONS
    })
    .await;
    assert_eq!(store.in_flight(), 0);
    assert_eq!(store.keys().len(), PARTITIONS);
}

fn log_fetch_error(err: &DataFusionError) -> &LogFetchError {
    let DataFusionError::External(inner) = err else {
        panic!("expected an external error, got {err:?}");
    };
    match inner.downcast_ref::<SqlError>() {
        Some(SqlError::LogFetch(err)) => err,
        other => panic!("expected SqlError::LogFetch, got {other:?}"),
    }
}

/// Segment 0's GET fails while segment 1's is held, at a bound of 2: the
/// caller gets that store error, typed, and no segment past the bound is read.
async fn a_failed_read_keeps_its_error(pass: Pass) {
    let (store, segments, fetcher) = fixture(6, Hook::FailOne { key: key(0) }).await;
    let Err(err) = pass_future(pass, &ctx(fetcher), &segments, 2).await else {
        panic!("{pass:?}: the failed read must fail the pass");
    };
    match log_fetch_error(&err) {
        LogFetchError::Store {
            key: failed,
            source: StoreError::Permanent(why),
        } => assert_eq!((failed.as_str(), why.as_str()), (&*key(0), "scripted")),
        other => panic!("{pass:?}: expected the store error, got {other:?}"),
    }
    settle().await;
    let read = store.keys();
    assert!(
        read.iter().all(|k| [key(0), key(1)].contains(k)),
        "{pass:?}: read past the bound: {read:?}"
    );
}

/// A decode failure keeps its variant too.
async fn a_corrupt_object_is_corrupt(pass: Pass) {
    let (store, segments, fetcher) = fixture(3, Hook::None).await;
    let size = usize::try_from(segments[1].object_size).expect("size");
    store
        .inner
        .put(&key(1), Bytes::from(vec![0u8; size]), PutOptions::default())
        .await
        .expect("overwrite");
    let Err(err) = pass_future(pass, &ctx(fetcher), &segments, 2).await else {
        panic!("{pass:?}: the corrupt object must fail the pass");
    };
    match log_fetch_error(&err) {
        LogFetchError::Corrupt { key: failed, .. } => assert_eq!(*failed, key(1)),
        other => panic!("{pass:?}: expected corruption, got {other:?}"),
    }
}

/// A panic in one segment's read unwinds in the caller with its own payload.
async fn a_panicking_read_unwinds(pass: Pass) {
    let (_store, segments, fetcher) = fixture(3, Hook::PanicOn { key: key(1) }).await;
    let ctx = ctx(fetcher);
    let run = pass_future(pass, &ctx, &segments, 2);
    let Err(payload) = AssertUnwindSafe(run).catch_unwind().await else {
        panic!("{pass:?}: the panicking read was swallowed");
    };
    assert_eq!(
        payload.downcast_ref::<String>().map(String::as_str),
        Some("scripted panic reading t/task1.rlog"),
        "{pass:?}"
    );
}

/// Three reads complete before the verdict consumes the first, whose estimate
/// is already past the cap: that segment alone is memoised, and all three
/// decodes are charged to the plan entry.
#[tokio::test]
async fn an_early_verdict_memoises_only_what_it_summed() {
    let (_store, segments, fetcher) = fixture(3, Hook::None).await;
    let cache = Arc::clone(fetcher.decoded_cache().expect("cache"));
    let ctx = ctx(fetcher);
    let one = compute_fast_path_verdict(&ctx, &segments[..1], 1, 1)
        .await
        .expect("verdict");
    let one_decoded = ctx.phase_accounting.plan().snapshot().decompressed_bytes;
    assert!(one_decoded > 0);
    assert_eq!(cache.memoised_estimates(), 1);
    assert!(!one.serves_deferred());

    let (_store, segments, fetcher) = fixture(3, Hook::None).await;
    let cache = Arc::clone(fetcher.decoded_cache().expect("cache"));
    let ctx = self::ctx(fetcher);
    let counts = compute_fast_path_verdict(&ctx, &segments, 3, 1)
        .await
        .expect("verdict");
    assert!(!counts.serves_deferred());
    assert_eq!(cache.memoised_estimates(), 1);
    let plan = ctx.phase_accounting.plan().snapshot();
    assert_eq!(plan.segments_opened, 1);
    assert_eq!(plan.decompressed_bytes, 3 * one_decoded);
}

/// The span current where a read is awaited is current inside its task.
#[tokio::test]
async fn a_read_task_runs_in_the_callers_span() {
    let _default = tracing::subscriber::set_default(tracing_subscriber::registry());
    let caller = tracing::info_span!("caller");
    let inside = in_own_task(async { tracing::Span::current().id() })
        .instrument(caller.clone())
        .await
        .expect("task");
    assert!(caller.id().is_some());
    assert_eq!(inside, caller.id());
}
