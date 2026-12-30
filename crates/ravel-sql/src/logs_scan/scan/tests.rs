//! The speculative budget (ADR-5480 decision 4) at the scan node: read-ahead
//! under it, an admission given back on every way out of a stream, and the
//! fan-out turns of a refused open once the budget is lifted. The statements
//! are in `tests/logs_limit_route.rs`.

use std::collections::BTreeSet;
use std::sync::atomic::AtomicUsize;
use std::task::{Wake, Waker};
use std::time::Duration;

use datafusion::physical_plan::SendableRecordBatchStream;
use ravel_object_store::fault::{
    FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_query::BlockRangeFetcher;

use super::fast_path_prefetch_tests::{
    exec_with, fits_1, fixture_of, key, metric_total, object, ranged_fetcher, release_all, rows_of,
    timestamps,
};
use super::*;

type Store = Arc<FaultStore<MemoryStore>>;

const HANG: Duration = Duration::from_secs(20);

/// A ranged fast-path scan of `segments`, 4 rows each, under a budget of
/// `requests` opens and `bytes`. `fetch` is its pushed fetch; without one it
/// carries a limit hint of 2.
fn limited(
    fetcher: LogSegmentFetcher,
    segments: &[SegmentRef],
    partitions: usize,
    (requests, bytes): (usize, u64),
    fetch: Option<usize>,
) -> Arc<LogsScanExec> {
    let hint = fetch.is_none().then_some(2);
    let scan = exec_with(fetcher, segments, partitions, PhaseAccounting::new())
        .with_speculative_budget(SpeculativeBudget::new(requests, bytes))
        .with_fetch_pushed(fetch)
        .with_limit_hint(hint);
    Arc::new(scan)
}

fn execute(plan: &LogsScanExec, partition: usize) -> SendableRecordBatchStream {
    plan.execute(partition, Arc::new(TaskContext::default()))
        .expect("execute")
}

/// The scan's segments with a GET in flight, once no task makes progress.
async fn in_flight(gate: &GateHandle) -> BTreeSet<String> {
    for _ in 0..500 {
        tokio::task::yield_now().await;
    }
    let held = gate.held_details();
    held.into_iter().map(|(_, _, key)| key).collect()
}

/// Polls `stream` until it has been pending 50 times in a row, and returns
/// the rows it gave.
async fn park(stream: &mut SendableRecordBatchStream) -> Vec<i64> {
    let mut rows = Vec::new();
    let mut pending = 0;
    while pending < 50 {
        match futures::poll!(stream.next()) {
            Poll::Ready(Some(batch)) => rows.extend(timestamps(&[batch.expect("batch")])),
            Poll::Ready(None) => panic!("the stream ended instead of waiting"),
            Poll::Pending => pending += 1,
        }
        tokio::task::yield_now().await;
    }
    rows
}

async fn drain(mut stream: SendableRecordBatchStream) -> Vec<i64> {
    let drained = async {
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.extend(timestamps(&[batch.expect("batch")]));
        }
        rows
    };
    tokio::time::timeout(HANG, drained)
        .await
        .expect("the partition is woken")
}

/// 24 segments, a read-ahead share of 12 opens a partition, and a limit hint:
/// the first opens and the read-ahead behind them together stay within three
/// objects, by count and by bytes, at 1, 2, 4 and 8 partitions. One segment
/// drained, the budget is lifted and the read-ahead that was held back goes
/// out with no other segment finished: each partition has its share in
/// flight, or together all 23 other segments.
///
/// Fails against read-ahead outside the budget and against a budget for each
/// partition. Partition 0 holds all three admissions and performs the lift
/// itself, so the partition it wakes while draining is the subject of
/// [`the_lift_wakes_a_partition_whose_read_ahead_was_held_back`].
#[tokio::test]
async fn read_ahead_stays_within_budget_at_any_partition_count() {
    let (_, sized) = fixture_of(24, None, FaultPlan::empty()).await;
    let sizes: Vec<u64> = sized.iter().map(|seg| seg.object_size).collect();
    let (least, most) = (
        *sizes.iter().min().expect("sizes"),
        *sizes.iter().max().expect("sizes"),
    );
    assert!(3 * most < 4 * least, "three objects fit, not four");
    for budget in [(3, u64::MAX), (usize::MAX, 3 * most)] {
        for partitions in [1, 2, 4, 8] {
            let case = format!("{budget:?} at {partitions}");
            let (store, segments): (Store, _) = fixture_of(24, None, FaultPlan::empty()).await;
            let gate = store.hold(Op::Get, None, Occurrence::Always);
            let fetcher = ranged_fetcher(&store, 12 * partitions);
            let plan = limited(fetcher, &segments, partitions, budget, None);
            let tasks: Vec<_> = (0..partitions)
                .map(|p| tokio::spawn(drain(execute(&plan, p))))
                .collect();
            let first = in_flight(&gate).await;
            assert_eq!(first.len(), 3, "{case}: {first:?}");
            assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), 3);
            assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 0);

            // Every GET of the first segment, and of no other.
            for _ in 0..8 {
                for (id, _, held) in gate.held_details() {
                    if held == key(0) {
                        gate.release(id);
                    }
                }
                in_flight(&gate).await;
            }
            let wide = in_flight(&gate).await;
            assert_eq!(wide.len(), (12 * partitions).min(23), "{case}");
            assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), 3);
            assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 1);

            let releaser = release_all(gate);
            let mut rows = Vec::new();
            for task in tasks {
                rows.extend(task.await.expect("no panic"));
            }
            releaser.abort();
            rows.sort_unstable();
            assert_eq!(rows, rows_of(&(0..24).collect::<Vec<_>>()), "{case}");
        }
    }
}

/// As many segments as partitions and half as many GET permits, the two
/// smallest objects last in the snapshot order: partitions 0 and 1 open one of
/// those and then their own segment, and partitions 2 and 3, whose segments
/// are the wave, own nothing. Under a limit hint, and under a fetch one row
/// short of the scan's rows, which no partition reaches, every row comes back
/// with the budget off and on, and each segment is opened once.
///
/// Fails against a wave as wide as the partitions (partitions 2 and 3 then own
/// a segment). A partition that owns nothing and never ends is the failure the
/// timeout is for.
#[tokio::test]
async fn a_partition_that_owns_nothing_ends_and_every_row_comes_back() {
    for budget in [(0, 0), (1, u64::MAX)] {
        for fetch in [None, Some(15)] {
            let case = format!("budget {budget:?}, fetch {fetch:?}");
            let (store, mut segments): (Store, _) = fixture_of(4, None, FaultPlan::empty()).await;
            segments.rotate_left(2);
            let sizes: Vec<u64> = segments.iter().map(|seg| seg.object_size).collect();
            assert!(
                sizes[2] < sizes[3] && sizes[3] < sizes[0].min(sizes[1]),
                "{sizes:?}"
            );
            let plan = limited(ranged_fetcher(&store, 2), &segments, 4, budget, fetch);
            let tasks: Vec<_> = (0..4)
                .map(|p| tokio::spawn(drain(execute(&plan, p))))
                .collect();
            let mut rows = Vec::new();
            for task in tasks {
                rows.push(task.await.expect("no panic"));
            }
            // Snapshot index `i` holds the rows of slot `(i + 2) % 4`.
            let expected = [rows_of(&[0, 2]), rows_of(&[1, 3]), vec![], vec![]];
            assert_eq!(rows, expected, "{case}");
            assert_eq!(metric_total(plan.as_ref(), "segments_opened"), 4, "{case}");
            let lifted = usize::from(budget.0 > 0);
            assert_eq!(
                metric_total(plan.as_ref(), "speculative_budget_lifted"),
                lifted,
                "{case}"
            );
        }
    }
}

/// How the partition that holds the one admission leaves.
#[derive(Clone, Copy, Debug)]
enum Exit {
    DroppedWhileOpening,
    DroppedWhileDraining,
    DroppedWithReadAhead,
    OpenFails,
}

/// The one admission of a scan comes back, and wakes the partition waiting
/// for it, when the partition that holds it is dropped or fails: no unit was
/// exhausted, so nothing was lifted.
///
/// Fails, by hanging, against an admission given back only by a unit that was
/// drained.
#[tokio::test]
async fn an_admission_comes_back_on_every_way_out() {
    for exit in [
        Exit::DroppedWhileOpening,
        Exit::DroppedWhileDraining,
        Exit::DroppedWithReadAhead,
        Exit::OpenFails,
    ] {
        let fault = Rule::new(Op::Get, ScriptedFault::Permanent("broken".into()))
            .with_key_contains(key(0))
            .with_occurrence(Occurrence::Always);
        let faults = match exit {
            Exit::OpenFails => FaultPlan::empty().with_rule(fault),
            _ => FaultPlan::empty(),
        };
        let (store, segments) = fixture_of(4, None, faults).await;
        let (requests, permits) = match exit {
            Exit::DroppedWithReadAhead => (2, 4),
            _ => (1, 4),
        };
        let held = match exit {
            Exit::DroppedWhileOpening | Exit::OpenFails => Some(key(0)),
            Exit::DroppedWithReadAhead => Some(key(2)),
            Exit::DroppedWhileDraining => None,
        };
        let gate = held.map(|key| store.hold(Op::Get, Some(key), Occurrence::Always));
        let fetcher = ranged_fetcher(&store, permits);
        let plan = limited(fetcher, &segments, 2, (requests, u64::MAX), None);
        let (mut s0, mut s1) = (execute(&plan, 0), execute(&plan, 1));
        match exit {
            Exit::DroppedWhileOpening | Exit::OpenFails => {
                assert!(park(&mut s0).await.is_empty());
            }
            Exit::DroppedWhileDraining | Exit::DroppedWithReadAhead => {
                s0.next().await.expect("a batch").expect("batch");
            }
        }
        assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), requests);
        assert!(park(&mut s1).await.is_empty(), "{exit:?}: s1 waits");
        assert_eq!(metric_total(plan.as_ref(), "speculative_waits"), 1);
        assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 0);
        let waiting = tokio::spawn(drain(s1));
        tokio::task::yield_now().await;
        // A failed stream stays alive: its failure gives the admission back.
        let failed = if let (Exit::OpenFails, Some(gate)) = (exit, &gate) {
            gate.held().into_iter().for_each(|id| {
                gate.release(id);
            });
            assert!(s0.next().await.expect("an item").is_err(), "{exit:?}");
            Some(s0)
        } else {
            drop(s0);
            None
        };
        let rows = waiting.await.expect("the partition is woken");
        assert_eq!(rows, rows_of(&[1, 3]), "{exit:?}");
        drop(failed);
    }
}

/// With a pushed fetch, an admission returned once the emitted rows fill it
/// is not handed on: the waiting partition opens nothing. Partition 0 hands
/// up the two rows of the fetch and stops at it.
#[tokio::test]
async fn a_filled_fetch_hands_no_admission_on() {
    let (store, segments) = fixture_of(4, None, FaultPlan::empty()).await;
    let fetcher = ranged_fetcher(&store, 4);
    let plan = limited(fetcher, &segments, 2, (1, u64::MAX), Some(2));
    let (mut s0, mut s1) = (execute(&plan, 0), execute(&plan, 1));
    let first = s0.next().await.expect("a batch").expect("batch");
    assert!(park(&mut s1).await.is_empty(), "one admission, held");
    let mut rows = timestamps(&[first]);
    rows.extend(drain(s0).await);
    assert_eq!(rows, [0, 1]);
    assert!(park(&mut s1).await.is_empty(), "nothing more is needed");
    assert_eq!(metric_total(plan.as_ref(), "segments_opened"), 1);
    assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), 1);
    assert_eq!(metric_total(plan.as_ref(), "speculative_waits"), 1);
    assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 0);
}

/// Partition 1 has emitted the clean rows of segment 1 and drains on: the
/// GET that reopens it for its last row is held for good. Its read-ahead of
/// segment 3 found no room: segments 0 and 1 and partition 0's read-ahead of
/// segment 2 are the budget.
/// Partition 0 reads segment 0 to its end and lifts the budget, and the
/// read-ahead of segment 3 goes out with segment 1 still held.
///
/// Fails against a held-back read-ahead that registers no waker.
#[tokio::test]
async fn the_lift_wakes_a_partition_whose_read_ahead_was_held_back() {
    let (store, mut segments): (Store, _) = fixture_of(4, Some(1), FaultPlan::empty()).await;
    // Segments 2 and 3 reopen too, so that they are no smaller than segment 1:
    // the first wave is segments 0 and 1, and partition `p` opens `p` and then
    // `p + 2`.
    for seq in [2, 3] {
        let bytes = bytes::Bytes::from(object(seq, true));
        segments[seq].object_size = bytes.len() as u64;
        store
            .put(&key(seq), bytes, PutOptions::default())
            .await
            .expect("put");
    }
    let wave = first_wave(
        &segments,
        i64::MIN,
        i64::MAX,
        2,
        FIRST_WAVE_MAX_OBJECT_BYTES,
    );
    assert_eq!(wave, [0, 1]);
    let gate = store.hold(Op::Get, None, Occurrence::Always);
    let plan = limited(ranged_fetcher(&store, 8), &segments, 2, (3, u64::MAX), None);
    let release = |seq: usize| {
        for (id, _, held) in gate.held_details() {
            if held == key(seq) {
                gate.release(id);
            }
        }
    };
    let emitted = Arc::new(std::sync::Mutex::new(Vec::new()));
    let s0 = tokio::spawn(drain(execute(&plan, 0)));
    let mut stream = execute(&plan, 1);
    let rows = Arc::clone(&emitted);
    let s1 = tokio::spawn(async move {
        while let Some(batch) = stream.next().await {
            let batch = timestamps(&[batch.expect("batch")]);
            rows.lock().expect("rows").extend(batch);
        }
    });
    let so_far = || emitted.lock().expect("rows").clone();

    assert_eq!(
        in_flight(&gate).await,
        BTreeSet::from([key(0), key(1), key(2)])
    );
    for _ in 0..8 {
        if !so_far().is_empty() {
            break;
        }
        release(1);
        in_flight(&gate).await;
    }
    let clean = rows_of(&[1])[..3].to_vec();
    assert_eq!(so_far(), clean, "the last row needs the reopen");
    assert_eq!(
        in_flight(&gate).await,
        BTreeSet::from([key(0), key(1), key(2)])
    );
    assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), 3);

    for _ in 0..8 {
        if metric_total(plan.as_ref(), "speculative_budget_lifted") == 1 {
            break;
        }
        release(0);
        in_flight(&gate).await;
    }
    assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 1);
    let wide = in_flight(&gate).await;
    assert_eq!(wide, BTreeSet::from([key(1), key(2), key(3)]));
    assert_eq!(so_far(), clean, "partition 1 is still at its reopen");

    let releaser = release_all(gate);
    assert_eq!(s0.await.expect("no panic"), rows_of(&[0, 2]));
    tokio::time::timeout(HANG, s1)
        .await
        .expect("partition 1 ends")
        .expect("no panic");
    releaser.abort();
    assert_eq!(so_far(), rows_of(&[1, 3]));
}

/// A waker that counts its wakes.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A pool's partitions, each asking for turns with a waker of its own.
struct Turns {
    pool: PrefetchPool,
    wakes: Vec<Arc<Wakes>>,
}

impl Turns {
    fn new(partitions: usize) -> Self {
        Turns {
            pool: PrefetchPool::new(partitions),
            wakes: (0..partitions).map(|_| Arc::default()).collect(),
        }
    }

    fn admit(&self, partition: usize) -> bool {
        let waker = Waker::from(Arc::clone(&self.wakes[partition]));
        self.pool
            .admit(partition, &Context::from_waker(&waker))
            .expect("a fan-out slot")
    }

    fn lift(&self, starting: &[usize]) {
        let starting = starting.iter().copied().collect();
        self.pool.widen(&starting).into_iter().for_each(Waker::wake);
    }

    /// `partition`'s retried open is refused with nothing given back since.
    fn refuse(&self, partition: usize) -> Narrowing {
        let since = self.pool.releases().expect("releases");
        self.pool.narrow(partition, since).expect("narrow")
    }

    fn woken(&self) -> Vec<usize> {
        let counts = self.wakes.iter();
        counts.map(|w| w.0.load(Ordering::SeqCst)).collect()
    }
}

/// One turn, held by partition 0. The released partitions 1 and 2 have asked
/// for it and sleep. Partition 0 is refused, goes behind them and gives the
/// turn up: both are woken, the first of them takes it, and partition 0 has it
/// again only after both.
///
/// Fails against a refusal that gives its turn up without waking.
#[test]
fn a_refused_partition_wakes_the_starting_ones_it_queues_behind() {
    let turns = Turns::new(3);
    assert!(turns.admit(0));
    turns.lift(&[1, 2]);
    turns.pool.fan_out().expect("fan-out").cap = 1;
    assert!(!turns.admit(1) && !turns.admit(2), "the one turn is taken");
    assert_eq!(turns.woken(), [0, 0, 0]);

    assert!(matches!(turns.refuse(0), Narrowing::Wait { cap: 1 }));
    assert_eq!(turns.woken(), [0, 1, 1]);
    assert!(!turns.admit(0), "behind both");
    assert!(turns.admit(1));
    assert!(!turns.admit(2));
    turns.pool.release_open(1);
    assert_eq!(turns.woken(), [1, 1, 2]);
    assert!(!turns.admit(0), "behind partition 2");
    assert!(turns.admit(2));
    turns.pool.release_open(2);
    assert!(turns.admit(0));
}

/// Partitions 1, 2 and 3 are released, and partition 1 has taken a turn when
/// partition 0 is refused: the cap keeps room for the holder and the two still
/// starting, both are admitted, and partition 0 waits for a turn given back.
///
/// Fails against a cap of the holding siblings alone (partition 2 gets no
/// turn) and against the refused partition at the front of the queue (it is
/// admitted at once).
#[test]
fn a_refused_partition_leaves_room_for_holding_and_starting_siblings() {
    let turns = Turns::new(5);
    assert!(turns.admit(0));
    turns.lift(&[1, 2, 3]);
    assert!(turns.admit(1));

    assert!(matches!(turns.refuse(0), Narrowing::Wait { cap: 3 }));
    assert!(!turns.admit(0), "behind the starting ones");
    assert!(turns.admit(2));
    assert!(!turns.admit(0), "behind partition 3");
    assert!(turns.admit(3));
    assert!(!turns.admit(0), "three turns, all taken");
    turns.pool.release_open(1);
    assert!(turns.admit(0));
}

/// Released partitions nobody polls count for the bound of a wait. Until it
/// passes, a refused partition goes behind them, whether they have asked for a
/// turn or not. After it, the partition is admitted past them, and its refusal
/// stands.
///
/// Fails against an expired partition still counted as starting (the refusal
/// waits behind it and is admitted past it again, without end).
#[tokio::test(start_paused = true)]
async fn a_refusal_does_not_wait_for_starting_partitions_past_their_deadline() {
    let turns = Turns::new(3);
    assert!(turns.admit(0));
    turns.lift(&[1, 2]);
    tokio::time::advance(NARROWED_ADMISSION_WAIT - Duration::from_millis(1)).await;
    assert!(matches!(turns.refuse(0), Narrowing::Wait { cap: 2 }));
    assert!(!turns.admit(0));
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(turns.admit(0), "past both deadlines");
    assert!(matches!(turns.refuse(0), Narrowing::Alone));
}

/// A store under a scan of which `pressure` holds most of the fetch memory.
/// The first GET of a second object ends that, and records in `before_any_row`
/// whether `plan` had consumed no row by then. No GET is served before `start`
/// is closed.
struct Relief {
    inner: Store,
    start: tokio::sync::Semaphore,
    first: std::sync::Mutex<Option<String>>,
    pressure: std::sync::Mutex<Option<ravel_memory::Reservation>>,
    plan: std::sync::OnceLock<std::sync::Weak<LogsScanExec>>,
    before_any_row: AtomicBool,
}

#[async_trait::async_trait]
impl ObjectStoreBackend for Relief {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let second = {
            let mut first = self.first.lock().expect("first");
            first.get_or_insert_with(|| key.to_string()) != key
        };
        if second {
            let pressure = self.pressure.lock().expect("pressure").take();
            if pressure.is_some() {
                let plan = self.plan.get().and_then(std::sync::Weak::upgrade);
                let unread = plan.is_some_and(|plan| plan.rows_consumed() == 0);
                self.before_any_row.store(unread, Ordering::SeqCst);
            }
        }
        // An error is the closed semaphore.
        drop(self.start.acquire().await);
        tokio::task::yield_now().await;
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

/// [`limited`]'s scan of `inner`'s segments under a budget of one open and
/// `limit` bytes of fetch memory, all but `room` of them taken until a second
/// object is read.
fn pressed(
    inner: &Store,
    segments: &[SegmentRef],
    partitions: usize,
    (limit, room): (u64, u64),
) -> (
    Arc<LogsScanExec>,
    Arc<Relief>,
    Arc<ravel_memory::MemoryBudget>,
) {
    let memory = Arc::new(ravel_memory::MemoryBudget::new(limit));
    let relief = Arc::new(Relief {
        inner: Arc::clone(inner),
        start: tokio::sync::Semaphore::new(0),
        first: std::sync::Mutex::default(),
        pressure: std::sync::Mutex::new(Some(memory.reserve(limit - room).expect("free"))),
        plan: std::sync::OnceLock::new(),
        before_any_row: AtomicBool::new(false),
    });
    let store = Arc::clone(&relief) as Arc<dyn ObjectStoreBackend>;
    let fetcher = LogSegmentFetcher::new(Arc::clone(&store))
        .with_block_range(
            BlockRangeFetcher::new(store)
                .with_suffix_len(256)
                .with_whole_object_threshold(0),
        )
        .with_block_range_threshold(0)
        .with_max_concurrent_gets(256)
        .with_memory_budget(Arc::clone(&memory));
    let plan = limited(fetcher, segments, partitions, (1, u64::MAX), None);
    relief.plan.set(Arc::downgrade(&plan)).expect("set once");
    (plan, relief, memory)
}

/// 16 partitions on 4 workers, one admitted open and fetch memory for three
/// to six opens, 200 times: every run returns every row once, inside a timeout
/// below the 30 s bound of a refused wait, and gives all its memory back.
///
/// Every run starts with the case the budget adds. The admitted open passes
/// its probe and is refused, twice, while the other 15 partitions wait for an
/// admission: a scan of one partition fails under that pressure. A second
/// object is read only after a lift, and every object holds rows, so a lift
/// before the scan has consumed any row is a refusal's and not that of a unit
/// read to its end.
///
/// Fetch memory for one open is left out: there two retried opens can refuse
/// each other, and the second to be refused finds no sibling left to wait for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refusals_while_partitions_wait_complete_on_many_threads() {
    const PARTITIONS: usize = 16;
    let (store, segments): (Store, _) = fixture_of(40, None, FaultPlan::empty()).await;
    let one = fits_1().await;
    let one = one + one / 8;
    let room = one / 2;

    let (plan, relief, _) = pressed(&store, &segments, 1, (4 * one, room));
    relief.start.close();
    let alone = execute(&plan, 0).next().await.expect("an item");
    assert!(is_fetch_memory_refusal(&alone.expect_err("refused")));
    assert!(relief.first.lock().expect("first").is_some(), "a probe");
    assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 0);

    let every = rows_of(&(0..40).collect::<Vec<_>>());
    let (mut by_refusal, mut narrowings) = (0, 0);
    for run in 0..200 {
        let limit = one * (3 + run % 4);
        let (plan, relief, memory) = pressed(&store, &segments, PARTITIONS, (limit, room));
        let tasks: Vec<_> = (0..PARTITIONS)
            .map(|p| tokio::spawn(drain(execute(&plan, p))))
            .collect();
        tokio::time::timeout(HANG, async {
            while metric_total(plan.as_ref(), "speculative_waits") < PARTITIONS - 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("every other partition waits for an admission");
        relief.start.close();
        let mut rows = Vec::new();
        for task in tasks {
            rows.extend(task.await.unwrap_or_else(|e| panic!("run {run}: {e}")));
        }
        rows.sort_unstable();
        assert_eq!(rows, every, "run {run}");
        assert_eq!(memory.reserved(), 0, "run {run}");
        by_refusal += usize::from(relief.before_any_row.load(Ordering::SeqCst));
        narrowings += metric_total(plan.as_ref(), "fan_out_narrowings");
    }
    assert_eq!(by_refusal, 200, "a refusal lifted every budget");
    assert!(narrowings > 0, "no open waited for a turn");
}
