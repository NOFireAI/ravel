//! Stage wall time for one PromQL request (ADR-4802 decision 1, "Where time is
//! recorded"), rendered under `data.stats.timings`.
//!
//! A request runs its stages one after another. [`QueryTimings::enter`] closes
//! the open stage and opens the next with one clock reading shared by both, so
//! consecutive stages share their boundary and never overlap. Time while no
//! stage is open (before the first, after [`QueryTimings::leave`]) is `other`,
//! and `other + sum(stages) == wall` exactly, in integer nanoseconds.
//!
//! The handle is request-scoped and shared, not part of [`crate::QueryStats`]:
//! the engine runs a query under a timeout that drops the inner future, and
//! `QueryStats` exists only on success, so a reader after a timeout or a
//! dropped future needs a handle it already holds.
//!
//! Beside the stages, each [`QueryPhase`] keeps sums over its concurrent
//! work (ADR-4802 decision 1): busy (summed interval time), union (the wall
//! its intervals cover), wait (GET limiter and read gate waits) and compute
//! (synchronous decode and fold sections). Intervals are
//! [`QueryTimings::phase_interval`] guards; the fetcher finds the handle and
//! the phase through the task-local [`with_phase_scope`] sets.
//!
//! A request reads the clock once at its start, once per stage transition,
//! once per unsealed [`QueryTimings::snapshot`] and once at its seal. The
//! metrics fetch adds two readings per plan and per probe interval of each
//! segment, two per scan page batch and two per decode group in it, four per
//! catalog decode job sent through the read gate and two per catalog decode
//! run without one, two per key-index route call, and two per GET issued
//! inside a phase scope. A metrics fan-out adds one reading when each slice
//! starts and two when the coordinator takes its result and folds it
//! ([`QueryTimings::record_slice`]), or one when the fetch abandons it.
//! Nothing reads it per sample, series or
//! page row. `timerReads` counts every reading.

use std::future::Future;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use ravel_catalog::ResolveTimings;
use ravel_cpu_gate::MonotonicClock;
use ravel_memory::MemoryBudget;
use ravel_types::TenantHash;

use crate::diagnostic::QueryExitCell;
use crate::distrib::codec::{WorkerPhase, WorkerSliceReport};
use crate::phase_accounting::QueryPhase;
use crate::{LiveQueryAccounting, QueryEngine};

/// One stage of a PromQL request, in execution order. Where each stage
/// starts and ends is written once, in docs/query-engine.md, "What each
/// stage covers".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryStage {
    /// The admission check and request setup.
    Admission,
    /// The catalog snapshot resolve.
    Resolve,
    /// The segment and slice fetch.
    Fetch,
    /// The coordinator's post-fetch merge.
    Fold,
    /// PromQL evaluation.
    Evaluate,
    /// The audit submission.
    Audit,
    /// The result's conversion to JSON.
    Encode,
}

impl QueryStage {
    /// Every stage, in execution order.
    pub const ALL: [QueryStage; 7] = [
        QueryStage::Admission,
        QueryStage::Resolve,
        QueryStage::Fetch,
        QueryStage::Fold,
        QueryStage::Evaluate,
        QueryStage::Audit,
        QueryStage::Encode,
    ];

    /// The stage's name as the JSON block spells it, without the `Ms` suffix.
    pub fn name(self) -> &'static str {
        match self {
            QueryStage::Admission => "admission",
            QueryStage::Resolve => "resolve",
            QueryStage::Fetch => "fetch",
            QueryStage::Fold => "fold",
            QueryStage::Evaluate => "evaluate",
            QueryStage::Audit => "audit",
            QueryStage::Encode => "encode",
        }
    }

    fn index(self) -> usize {
        match self {
            QueryStage::Admission => 0,
            QueryStage::Resolve => 1,
            QueryStage::Fetch => 2,
            QueryStage::Fold => 3,
            QueryStage::Evaluate => 4,
            QueryStage::Audit => 5,
            QueryStage::Encode => 6,
        }
    }
}

/// Why a distributed fetch fell back to the local path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FallbackReason {
    /// A worker answered that it cannot serve the slice (version skew, a
    /// resolve-scope slice, or a pushdown over native-histogram series), so
    /// the coordinator fetched the matcher set locally.
    Unsupported,
}

impl FallbackReason {
    pub fn name(self) -> &'static str {
        match self {
            FallbackReason::Unsupported => "unsupported",
        }
    }
}

/// The route the metrics fetch took. When a request fetches several matcher
/// sets, the block reports the highest by the precedence
/// `Fallback > Pushdown > Fanout > Local > NoFetch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryRoute {
    /// No metrics matcher set reached its fetch: a literal, a query over the
    /// log metrics only, or a query that ended before its metrics fetch.
    NoFetch,
    /// Fetched in this process: no distributed context, or the cost gate
    /// declined to distribute.
    Local,
    /// Raw runs fetched from slice workers.
    Fanout,
    /// A partial aggregate answered by slice workers.
    Pushdown,
    /// A distributed fetch that fell back to the local path.
    Fallback(FallbackReason),
}

impl QueryRoute {
    pub fn name(self) -> &'static str {
        match self {
            QueryRoute::NoFetch => "none",
            QueryRoute::Local => "local",
            QueryRoute::Fanout => "fanout",
            QueryRoute::Pushdown => "pushdown",
            QueryRoute::Fallback(_) => "fallback",
        }
    }

    /// The fallback reason, `None` on every other route.
    pub fn fallback_reason(self) -> Option<FallbackReason> {
        match self {
            QueryRoute::Fallback(reason) => Some(reason),
            _ => None,
        }
    }

    fn rank(self) -> u8 {
        match self {
            QueryRoute::NoFetch => 0,
            QueryRoute::Local => 1,
            QueryRoute::Fanout => 2,
            QueryRoute::Pushdown => 3,
            QueryRoute::Fallback(FallbackReason::Unsupported) => 4,
        }
    }

    /// The route of `rank`. Only [`Self::rank`] values are stored, and the
    /// highest of them is the fallback.
    fn from_rank(rank: u8) -> QueryRoute {
        match rank {
            0 => QueryRoute::NoFetch,
            1 => QueryRoute::Local,
            2 => QueryRoute::Fanout,
            3 => QueryRoute::Pushdown,
            _ => QueryRoute::Fallback(FallbackReason::Unsupported),
        }
    }
}

/// The most slice entries a request's `timings.fanout` lists. Later ones are
/// counted in [`FanoutSnapshot::slices_omitted`].
pub const MAX_FANOUT_SLICES: usize = 64;

/// How a started metrics slice ended for the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SliceStatus {
    /// The slice answered with this terminal status.
    Answered(ravel_proto::queryfrag::v1::status::Code),
    /// The slice ended in a transport or decode error.
    Error,
    /// The fetch stopped waiting for the slice before it completed.
    Abandoned,
}

/// One started metrics slice as the coordinator saw it (ADR-4802 decision
/// 1, `timings.fanout`). The three readings are of the query's clock; the
/// first-frame stamp is the transport's reading of the clock it was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceEntry {
    /// The slice's position in dispatch order within its fetch call.
    pub index: u64,
    /// Segments the slice was dispatched with.
    pub segments: u64,
    /// How the slice ended.
    pub status: SliceStatus,
    /// The slice's future was first polled.
    pub start_ns: u64,
    /// The coordinator took the slice's result; for an abandoned slice, the
    /// one reading its drop took.
    pub received_ns: u64,
    /// The coordinator finished folding the slice's accounting; for an
    /// abandoned slice, the one reading its drop took.
    pub folded_ns: u64,
    /// The transport accepted the slice's first frame, if it stamped one.
    pub first_frame_ns: Option<u64>,
    /// The worker that answered, if the transport named it.
    pub worker: Option<String>,
    /// The worker's own report, `None` for a worker that sent none.
    pub report: Option<WorkerSliceReport>,
}

impl SliceEntry {
    /// The slice's name for its status: the lower snake case of the
    /// fragment protocol's status code, `error` or `abandoned`.
    pub fn status_name(&self) -> &'static str {
        use ravel_proto::queryfrag::v1::status::Code;
        match self.status {
            SliceStatus::Error => "error",
            SliceStatus::Abandoned => "abandoned",
            SliceStatus::Answered(Code::Ok) => "ok",
            SliceStatus::Answered(Code::BadData) => "bad_data",
            SliceStatus::Answered(Code::Unsupported) => "unsupported",
            SliceStatus::Answered(Code::Corrupt) => "corrupt",
            SliceStatus::Answered(Code::Unavailable) => "unavailable",
            SliceStatus::Answered(Code::Timeout) => "timeout",
            SliceStatus::Answered(Code::SnapshotInvalidated) => "snapshot_invalidated",
            SliceStatus::Answered(Code::BudgetExceeded) => "budget_exceeded",
            SliceStatus::Answered(Code::Internal) => "internal",
        }
    }

    /// From the slice's start to the coordinator taking its result.
    pub fn wall_ns(&self) -> u64 {
        self.received_ns.saturating_sub(self.start_ns)
    }

    /// From the slice's start to its first frame, `None` without a stamp.
    pub fn first_frame_after_start_ns(&self) -> Option<u64> {
        self.first_frame_ns
            .map(|first| first.saturating_sub(self.start_ns))
    }
}

/// A request's slice entries at one instant. Present in a
/// [`TimingsSnapshot`] only once the request dispatched a slice.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FanoutSnapshot {
    /// At most [`MAX_FANOUT_SLICES`] entries, the first recorded: completed
    /// ones (answered or errored) in completion order, then abandoned ones
    /// by index.
    pub slices: Vec<SliceEntry>,
    /// Entries recorded beyond [`MAX_FANOUT_SLICES`].
    pub slices_omitted: u64,
    /// The wall covered by at least one stamped slice's interval from its
    /// first frame to its fold, `None` when no slice carried a stamp.
    pub wire_union_ns: Option<u64>,
    /// The slice reads the query's per-phase totals leave out.
    pub ledger: FanoutLedger,
}

/// What the per-phase totals of a request leave out of its slices' GETs
/// (ADR-5559 decision 4), over every slice recorded, listed or not.
///
/// The record GETs are a figure the workers reported. The other fields count
/// slices, because a coordinator has no figure for the reads behind them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FanoutLedger {
    /// GETs of commit and manifest records the workers' pinned resolves
    /// issued, summed over the reports that arrived. In no accounting total.
    pub record_get_requests: u64,
    /// Wire bytes of [`Self::record_get_requests`].
    pub record_get_wire_bytes: u64,
    /// Slices that answered without a report: their record GETs, if any, are
    /// unknown.
    pub slices_unreported: u64,
    /// Slices that answered after an attempt that had spent was abandoned:
    /// the abandoned attempt's record GETs are unknown.
    pub slices_retried: u64,
    /// Slices that ended in an error with no summary: what the last attempt
    /// read is unknown.
    pub slices_lost: u64,
    /// Slices the coordinator stopped waiting for: what they read is unknown.
    pub slices_cancelled: u64,
}

impl FanoutLedger {
    /// Counts one recorded slice.
    fn note(&mut self, entry: &SliceEntry) {
        let slices = match (entry.status, &entry.report) {
            (SliceStatus::Answered(_), Some(report)) => {
                self.record_get_requests = self
                    .record_get_requests
                    .saturating_add(report.record_get_requests);
                self.record_get_wire_bytes = self
                    .record_get_wire_bytes
                    .saturating_add(report.record_get_wire_bytes);
                return;
            }
            (SliceStatus::Answered(_), None) => &mut self.slices_unreported,
            (SliceStatus::Error, _) => &mut self.slices_lost,
            (SliceStatus::Abandoned, _) => &mut self.slices_cancelled,
        };
        *slices = slices.saturating_add(1);
    }
}

#[derive(Debug, Default)]
struct FanoutState {
    slices: Vec<SliceEntry>,
    omitted: u64,
    ledger: FanoutLedger,
    /// One `[first frame, folded]` pair per stamped slice, all of them.
    wire: Vec<(u64, u64)>,
}

/// The length of the union of `intervals`, each `[start, end]`.
fn union_ns(mut intervals: Vec<(u64, u64)>) -> u64 {
    intervals.sort_unstable();
    let mut total = 0u64;
    let mut open: Option<(u64, u64)> = None;
    for (start, end) in intervals {
        let end = end.max(start);
        open = match open {
            Some((open_start, open_end)) if start <= open_end => {
                Some((open_start, open_end.max(end)))
            }
            Some((open_start, open_end)) => {
                total = total.saturating_add(open_end - open_start);
                Some((start, end))
            }
            None => Some((start, end)),
        };
    }
    if let Some((open_start, open_end)) = open {
        total = total.saturating_add(open_end - open_start);
    }
    total
}

/// The figures of one request's timings at one instant, in integer
/// nanoseconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimingsSnapshot {
    /// From the request's start to the seal, or to this reading when not
    /// sealed.
    pub wall_ns: u64,
    /// `wall_ns` minus every stage's total and the open stage's elapsed time,
    /// saturating.
    pub other_ns: u64,
    /// Each closed stage's total, indexed by [`QueryStage::ALL`] order. Read
    /// with [`Self::stage_ns`].
    pub stages_ns: [u64; 7],
    /// The stage open at this reading, `None` once sealed or between stages.
    pub open_stage: Option<QueryStage>,
    /// How long the open stage has run, 0 when none is open. Not included in
    /// `stages_ns`.
    pub open_stage_elapsed_ns: u64,
    pub route: QueryRoute,
    /// Resolved metrics segments at level L0, before key-index pruning.
    /// This and the five counts below are `None` until written: a query that
    /// ended before reaching a count reports it as not reported, never 0.
    pub l0_segments: Option<u64>,
    /// Resolved metrics segments at level L1, before key-index pruning.
    pub l1_parts: Option<u64>,
    /// The cost estimate's segment count.
    pub segments_predicted: Option<u64>,
    /// The metrics lane's pooled `segmentsOpened`.
    pub segments_opened: Option<u64>,
    /// Series the metrics fold produced, plus pushed partials and histogram
    /// series.
    pub series_folded: Option<u64>,
    /// Samples the metrics fold produced (the count `max_samples` is checked
    /// against), plus pushed samples and histogram samples.
    pub samples_folded: Option<u64>,
    /// The highest process-wide reserved memory seen at any of this
    /// request's clock readings.
    pub peak_reserved_bytes: u64,
    /// Clock readings this request made.
    pub timer_reads: u64,
    /// The catalog's split of every resolve this request ran, summed, on the
    /// catalog's own clock.
    pub resolve_parts: ResolveTimings,
    /// Each phase's sums, indexed by [`QueryPhase::index`]. Read with
    /// [`Self::phase`].
    pub(crate) phases: [PhaseTimes; QueryPhase::ALL.len()],
    /// The metrics slices this request dispatched, `None` when it dispatched
    /// none.
    pub fanout: Option<FanoutSnapshot>,
}

/// One [`QueryPhase`]'s sums over its concurrent work, in integer
/// nanoseconds. Intervals still open at the reading are counted up to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct PhaseTimes {
    /// The summed duration of the phase's intervals.
    pub(crate) busy_ns: u64,
    /// The wall time covered by at least one of its intervals.
    pub(crate) union_ns: u64,
    /// GET limiter and read gate waits; `None` for resolve, whose waits are
    /// inside the catalog, and for fetch and rollup, which no PromQL path
    /// times.
    pub(crate) wait_ns: Option<u64>,
    /// Synchronous decode and fold sections; `None` for resolve, plan,
    /// keyIndex, fetch and rollup, whose synchronous work is not timed.
    pub(crate) compute_ns: Option<u64>,
    /// GETs issued inside the phase's scope.
    pub(crate) gets: u64,
    /// Wire bytes those GETs transferred.
    pub(crate) get_wire_bytes: u64,
}

impl TimingsSnapshot {
    /// The closed total of `stage`.
    pub fn stage_ns(&self, stage: QueryStage) -> u64 {
        self.stages_ns[stage.index()]
    }

    /// `phase`'s sums.
    pub(crate) fn phase(&self, phase: QueryPhase) -> PhaseTimes {
        self.phases[phase.index()]
    }

    /// The sum of every closed stage's total, saturating.
    pub fn stage_sum_ns(&self) -> u64 {
        self.stages_ns
            .iter()
            .fold(0u64, |sum, ns| sum.saturating_add(*ns))
    }

    /// A worker's slice report from these figures: one entry per phase in
    /// `timed`, each phase's wait and compute exactly as [`Self::phase`]
    /// holds them, beside the reduce time and the record GETs the caller
    /// measured apart.
    pub(crate) fn worker_slice_report(
        &self,
        timed: &[QueryPhase],
        reduce_ns: Option<u64>,
        record_get_requests: u64,
        record_get_wire_bytes: u64,
    ) -> WorkerSliceReport {
        let mut phases = [None; QueryPhase::ALL.len()];
        for phase in timed {
            let times = self.phase(*phase);
            phases[phase.index()] = Some(WorkerPhase {
                busy_ns: times.busy_ns,
                union_ns: times.union_ns,
                wait_ns: times.wait_ns,
                compute_ns: times.compute_ns,
                get_requests: times.gets,
                get_wire_bytes: times.get_wire_bytes,
            });
        }
        WorkerSliceReport {
            wall_ns: self.wall_ns,
            phases,
            reduce_ns,
            peak_reserved_bytes: self.peak_reserved_bytes,
            record_get_requests,
            record_get_wire_bytes,
            timer_reads: self.timer_reads,
        }
    }
}

#[derive(Debug)]
struct StageState {
    open: Option<(QueryStage, u64)>,
    totals: [u64; 7],
    sealed_at: Option<u64>,
    /// The phase figures computed at the seal's reading, returned by every
    /// later seal or snapshot.
    sealed_phases: Option<[PhaseTimes; QueryPhase::ALL.len()]>,
    resolve_parts: ResolveTimings,
}

/// One phase's open intervals and closed sums. The union is kept in O(1)
/// memory: it opens when the active count goes from 0 to 1 and adds its
/// length when the count returns to 0.
#[derive(Debug, Default)]
struct PhaseIntervals {
    active: u64,
    /// The sum of the open intervals' start readings.
    start_sum: u128,
    /// The reading at which the current union opened, while `active > 0`.
    union_open_at: u64,
    busy_ns: u64,
    union_ns: u64,
    wait_ns: u64,
    compute_ns: u64,
}

/// Lock order: the stage lock, then phase locks in [`QueryPhase::index`]
/// order. No path takes a phase lock and then the stage lock.
#[derive(Debug, Default)]
struct PhaseTimer {
    intervals: Mutex<PhaseIntervals>,
    gets: AtomicU64,
    get_wire_bytes: AtomicU64,
}

impl PhaseTimer {
    fn lock(&self) -> MutexGuard<'_, PhaseIntervals> {
        match self.intervals.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

/// The six counts a request writes once it reaches them, each with its bit in
/// [`QueryTimings`]'s written flags.
#[derive(Debug, Clone, Copy)]
enum WrittenCount {
    L0Segments,
    L1Parts,
    SegmentsPredicted,
    SegmentsOpened,
    SeriesFolded,
    SamplesFolded,
}

impl WrittenCount {
    fn bit(self) -> u8 {
        1 << (self as u8)
    }
}

/// One request's stage clock and counts. Create with [`QueryTimings::start`];
/// share the `Arc` between the handler and the engine.
pub struct QueryTimings {
    clock: Arc<dyn MonotonicClock>,
    budget: Arc<MemoryBudget>,
    reads: AtomicU64,
    peak_reserved: AtomicU64,
    wall_start: u64,
    state: Mutex<StageState>,
    route: AtomicU8,
    l0_segments: AtomicU64,
    l1_parts: AtomicU64,
    segments_predicted: AtomicU64,
    segments_opened: AtomicU64,
    series_folded: AtomicU64,
    samples_folded: AtomicU64,
    /// One [`WrittenCount`] bit per count above, set after its value is
    /// stored. A count whose bit is clear reads as `None`.
    written: AtomicU8,
    phases: [PhaseTimer; QueryPhase::ALL.len()],
    slices_dispatched: AtomicU64,
    /// Taken after the stage lock when both are held, and once per slice
    /// alone.
    fanout: Mutex<FanoutState>,
}

impl std::fmt::Debug for QueryTimings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryTimings")
            .field("snapshot", &self.counts_only())
            .finish_non_exhaustive()
    }
}

impl QueryTimings {
    /// Starts a request's wall clock with one reading of `clock`. `budget` is
    /// the memory budget whose reserved bytes are sampled at every reading.
    pub fn start(clock: Arc<dyn MonotonicClock>, budget: Arc<MemoryBudget>) -> Arc<QueryTimings> {
        let timings = QueryTimings {
            clock,
            budget,
            reads: AtomicU64::new(0),
            peak_reserved: AtomicU64::new(0),
            wall_start: 0,
            state: Mutex::new(StageState {
                open: None,
                totals: [0; 7],
                sealed_at: None,
                sealed_phases: None,
                resolve_parts: ResolveTimings::default(),
            }),
            route: AtomicU8::new(QueryRoute::NoFetch.rank()),
            l0_segments: AtomicU64::new(0),
            l1_parts: AtomicU64::new(0),
            segments_predicted: AtomicU64::new(0),
            segments_opened: AtomicU64::new(0),
            series_folded: AtomicU64::new(0),
            samples_folded: AtomicU64::new(0),
            written: AtomicU8::new(0),
            phases: std::array::from_fn(|_| PhaseTimer::default()),
            slices_dispatched: AtomicU64::new(0),
            fanout: Mutex::new(FanoutState::default()),
        };
        let wall_start = timings.read_clock();
        Arc::new(QueryTimings {
            wall_start,
            ..timings
        })
    }

    /// Closes the open stage, if any, and opens `stage`, both at one clock
    /// reading. Does nothing once sealed.
    pub fn enter(&self, stage: QueryStage) {
        let mut state = self.lock();
        if state.sealed_at.is_some() {
            return;
        }
        let now = self.read_clock();
        close_open(&mut state, now);
        state.open = Some((stage, now));
    }

    /// Closes the open stage, if any. Time until the next [`Self::enter`]
    /// counts as other.
    pub fn leave(&self) {
        let mut state = self.lock();
        if state.sealed_at.is_some() || state.open.is_none() {
            return;
        }
        let now = self.read_clock();
        close_open(&mut state, now);
    }

    /// Closes the open stage and ends the wall clock at one reading, and
    /// returns the final figures. A second call returns the same stage totals
    /// and phase figures with no further reading; the counts, `timer_reads`
    /// among them, are read again.
    pub fn seal(&self) -> TimingsSnapshot {
        let mut state = self.lock();
        if let Some((end, phases)) = sealed(&state) {
            return self.figures(&state, end, phases);
        }
        let intervals = self.lock_phases();
        let now = self.read_clock();
        close_open(&mut state, now);
        state.sealed_at = Some(now);
        let phases = self.phase_figures(&state, &intervals, now);
        drop(intervals);
        state.sealed_phases = Some(phases);
        self.figures(&state, now, phases)
    }

    /// The figures so far, without sealing: one clock reading unless already
    /// sealed, when it returns the sealed figures. The open stage's elapsed
    /// time is reported apart from the closed totals.
    pub fn snapshot(&self) -> TimingsSnapshot {
        let state = self.lock();
        if let Some((end, phases)) = sealed(&state) {
            return self.figures(&state, end, phases);
        }
        let intervals = self.lock_phases();
        let now = self.read_clock();
        let phases = self.phase_figures(&state, &intervals, now);
        drop(intervals);
        self.figures(&state, now, phases)
    }

    /// Every phase's lock, in index order, so a reading taken while they are
    /// held sees no interval open or close between it and the figures.
    fn lock_phases(&self) -> [MutexGuard<'_, PhaseIntervals>; QueryPhase::ALL.len()] {
        std::array::from_fn(|index| self.phases[index].lock())
    }

    /// Records the route one matcher set's fetch took. The request keeps the
    /// highest by `Fallback > Pushdown > Fanout > Local > NoFetch`.
    pub fn note_route(&self, route: QueryRoute) {
        self.route.fetch_max(route.rank(), Ordering::Relaxed);
    }

    /// The route recorded so far.
    pub fn route(&self) -> QueryRoute {
        QueryRoute::from_rank(self.route.load(Ordering::Relaxed))
    }

    /// The last resolved attempt's metrics segments by level, before
    /// key-index pruning.
    pub fn record_snapshot_levels(&self, l0_segments: u64, l1_parts: u64) {
        self.write_count(WrittenCount::L0Segments, l0_segments);
        self.write_count(WrittenCount::L1Parts, l1_parts);
    }

    /// The last resolved attempt's estimated segment count.
    pub fn record_segments_predicted(&self, predicted: u64) {
        self.write_count(WrittenCount::SegmentsPredicted, predicted);
    }

    /// The segments the last resolved attempt opened.
    pub fn record_segments_opened(&self, opened: u64) {
        self.write_count(WrittenCount::SegmentsOpened, opened);
    }

    /// The metrics fold's output counts.
    pub fn record_folded(&self, series: u64, samples: u64) {
        self.write_count(WrittenCount::SeriesFolded, series);
        self.write_count(WrittenCount::SamplesFolded, samples);
    }

    fn write_count(&self, count: WrittenCount, value: u64) {
        self.count_cell(count).store(value, Ordering::Relaxed);
        self.written.fetch_or(count.bit(), Ordering::Release);
    }

    /// `count`'s value, `None` until written. `written` is one load of the
    /// presence bits shared by every count of one reading.
    fn read_count(&self, written: u8, count: WrittenCount) -> Option<u64> {
        (written & count.bit() != 0).then(|| self.count_cell(count).load(Ordering::Relaxed))
    }

    fn count_cell(&self, count: WrittenCount) -> &AtomicU64 {
        match count {
            WrittenCount::L0Segments => &self.l0_segments,
            WrittenCount::L1Parts => &self.l1_parts,
            WrittenCount::SegmentsPredicted => &self.segments_predicted,
            WrittenCount::SegmentsOpened => &self.segments_opened,
            WrittenCount::SeriesFolded => &self.series_folded,
            WrittenCount::SamplesFolded => &self.samples_folded,
        }
    }

    /// Adds one resolve's split, measured on the catalog's clock.
    pub(crate) fn record_resolve_parts(&self, parts: ResolveTimings) {
        let mut state = self.lock();
        state.resolve_parts = state.resolve_parts.saturating_add(parts);
    }

    /// Opens an interval of `phase` at one reading; the guard closes it at
    /// another when dropped, so a dropped future closes its interval at the
    /// drop. Both readings are taken under the phase's lock, so the union
    /// sees opens and closes in reading order.
    pub(crate) fn phase_interval(&self, phase: QueryPhase) -> PhaseInterval<'_> {
        let mut intervals = self.phases[phase.index()].lock();
        let now = self.read_clock();
        if intervals.active == 0 {
            intervals.union_open_at = now;
        }
        intervals.active = intervals.active.saturating_add(1);
        intervals.start_sum = intervals.start_sum.saturating_add(u128::from(now));
        PhaseInterval {
            timings: self,
            phase,
            started_at: now,
        }
    }

    fn close_interval(&self, phase: QueryPhase, started_at: u64) {
        let mut intervals = self.phases[phase.index()].lock();
        let now = self.read_clock();
        intervals.active = intervals.active.saturating_sub(1);
        intervals.start_sum = intervals.start_sum.saturating_sub(u128::from(started_at));
        intervals.busy_ns = intervals
            .busy_ns
            .saturating_add(now.saturating_sub(started_at));
        if intervals.active == 0 {
            let open_at = intervals.union_open_at;
            intervals.union_ns = intervals
                .union_ns
                .saturating_add(now.saturating_sub(open_at));
        }
    }

    /// Starts a compute section of `phase` at one reading; the guard adds
    /// the section to the phase's compute time at another when dropped.
    pub(crate) fn phase_compute(&self, phase: QueryPhase) -> PhaseCompute<'_> {
        PhaseCompute {
            timings: self,
            phase,
            started_at: self.read_clock(),
        }
    }

    /// One clock reading, for a caller that times a section by hand (a read
    /// gate job, whose compute and wait come from four readings).
    pub(crate) fn phase_reading(&self) -> u64 {
        self.read_clock()
    }

    /// Adds `ns` to `phase`'s wait time.
    pub(crate) fn add_phase_wait(&self, phase: QueryPhase, ns: u64) {
        let mut intervals = self.phases[phase.index()].lock();
        intervals.wait_ns = intervals.wait_ns.saturating_add(ns);
    }

    /// Adds `ns` to `phase`'s compute time.
    pub(crate) fn add_phase_compute(&self, phase: QueryPhase, ns: u64) {
        let mut intervals = self.phases[phase.index()].lock();
        intervals.compute_ns = intervals.compute_ns.saturating_add(ns);
    }

    /// Counts one GET issued in `phase`, where the accounting counts it.
    pub(crate) fn record_phase_get(&self, phase: QueryPhase) {
        self.phases[phase.index()]
            .gets
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Adds the wire bytes a GET in `phase` transferred, where the accounting
    /// adds them.
    pub(crate) fn add_phase_get_bytes(&self, phase: QueryPhase, bytes: u64) {
        self.phases[phase.index()]
            .get_wire_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// One clock reading at a metrics slice's first poll, which also marks
    /// the request as having dispatched a slice.
    pub(crate) fn fanout_start(&self) -> u64 {
        self.slices_dispatched.fetch_add(1, Ordering::Relaxed);
        self.read_clock()
    }

    /// One clock reading for a slice's received or folded instant.
    pub(crate) fn fanout_reading(&self) -> u64 {
        self.read_clock()
    }

    /// Keeps one slice's entry: listed while fewer than
    /// [`MAX_FANOUT_SLICES`] are, counted as omitted after that. A stamped
    /// slice's wire interval and its [`FanoutLedger`] figures are kept either
    /// way.
    pub(crate) fn record_slice(&self, entry: SliceEntry) {
        let mut fanout = self.lock_fanout();
        fanout.ledger.note(&entry);
        if let Some(first_frame_ns) = entry.first_frame_ns {
            fanout.wire.push((first_frame_ns, entry.folded_ns));
        }
        if fanout.slices.len() < MAX_FANOUT_SLICES {
            fanout.slices.push(entry);
        } else {
            fanout.omitted = fanout.omitted.saturating_add(1);
        }
    }

    /// Counts one slice whose accounting carries an abandoned attempt's spend.
    /// Reads no clock.
    pub(crate) fn note_retried_slice(&self) {
        let mut fanout = self.lock_fanout();
        fanout.ledger.slices_retried = fanout.ledger.slices_retried.saturating_add(1);
    }

    /// The slice entries so far, `None` before the first slice was
    /// dispatched. Reads no clock.
    fn fanout_snapshot(&self) -> Option<FanoutSnapshot> {
        if self.slices_dispatched.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let fanout = self.lock_fanout();
        let mut slices = fanout.slices.clone();
        // Stable: completed entries keep their completion order.
        slices.sort_by_key(|entry| match entry.status {
            SliceStatus::Abandoned => (true, entry.index),
            SliceStatus::Answered(_) | SliceStatus::Error => (false, 0),
        });
        Some(FanoutSnapshot {
            slices,
            slices_omitted: fanout.omitted,
            wire_union_ns: (!fanout.wire.is_empty()).then(|| union_ns(fanout.wire.clone())),
            ledger: fanout.ledger,
        })
    }

    fn lock_fanout(&self) -> MutexGuard<'_, FanoutState> {
        match self.fanout.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Each phase's figures at `end`, read from `held`, the phase locks
    /// [`Self::lock_phases`] took before `end` was read.
    fn phase_figures(
        &self,
        state: &StageState,
        held: &[MutexGuard<'_, PhaseIntervals>; QueryPhase::ALL.len()],
        end: u64,
    ) -> [PhaseTimes; QueryPhase::ALL.len()] {
        let mut out = [PhaseTimes::default(); QueryPhase::ALL.len()];
        for phase in QueryPhase::ALL {
            let timer = &self.phases[phase.index()];
            let times = &mut out[phase.index()];
            times.gets = timer.gets.load(Ordering::Relaxed);
            times.get_wire_bytes = timer.get_wire_bytes.load(Ordering::Relaxed);
            if phase == QueryPhase::Resolve {
                // Resolves run one at a time inside the resolve stage, so the
                // phase's busy and union time are that stage's.
                let open = match state.open {
                    Some((QueryStage::Resolve, opened_at)) => end.saturating_sub(opened_at),
                    _ => 0,
                };
                let total = state.totals[QueryStage::Resolve.index()].saturating_add(open);
                times.busy_ns = total;
                times.union_ns = total;
                continue;
            }
            let intervals = &held[phase.index()];
            let mut busy = intervals.busy_ns;
            let mut union = intervals.union_ns;
            if intervals.active > 0 {
                let open_busy = (u128::from(intervals.active) * u128::from(end))
                    .saturating_sub(intervals.start_sum);
                busy = busy.saturating_add(u64::try_from(open_busy).unwrap_or(u64::MAX));
                union = union.saturating_add(end.saturating_sub(intervals.union_open_at));
            }
            times.busy_ns = busy;
            times.union_ns = union;
            times.wait_ns = times_wait(phase).then_some(intervals.wait_ns);
            times.compute_ns = times_compute(phase).then_some(intervals.compute_ns);
        }
        out
    }

    /// The only clock reading: counts it and samples the reserved bytes.
    fn read_clock(&self) -> u64 {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let now = self.clock.now_nanos();
        self.peak_reserved
            .fetch_max(self.budget.reserved(), Ordering::Relaxed);
        now
    }

    fn figures(
        &self,
        state: &StageState,
        end: u64,
        phases: [PhaseTimes; QueryPhase::ALL.len()],
    ) -> TimingsSnapshot {
        let wall_ns = end.saturating_sub(self.wall_start);
        let (open_stage, open_stage_elapsed_ns) = match state.open {
            Some((stage, opened_at)) => (Some(stage), end.saturating_sub(opened_at)),
            None => (None, 0),
        };
        let mut snapshot = TimingsSnapshot {
            wall_ns,
            other_ns: 0,
            stages_ns: state.totals,
            open_stage,
            open_stage_elapsed_ns,
            resolve_parts: state.resolve_parts,
            phases,
            ..self.counts_only()
        };
        snapshot.other_ns = wall_ns
            .saturating_sub(snapshot.stage_sum_ns())
            .saturating_sub(open_stage_elapsed_ns);
        snapshot
    }

    fn counts_only(&self) -> TimingsSnapshot {
        let written = self.written.load(Ordering::Acquire);
        TimingsSnapshot {
            wall_ns: 0,
            other_ns: 0,
            stages_ns: [0; 7],
            open_stage: None,
            open_stage_elapsed_ns: 0,
            route: self.route(),
            l0_segments: self.read_count(written, WrittenCount::L0Segments),
            l1_parts: self.read_count(written, WrittenCount::L1Parts),
            segments_predicted: self.read_count(written, WrittenCount::SegmentsPredicted),
            segments_opened: self.read_count(written, WrittenCount::SegmentsOpened),
            series_folded: self.read_count(written, WrittenCount::SeriesFolded),
            samples_folded: self.read_count(written, WrittenCount::SamplesFolded),
            peak_reserved_bytes: self.peak_reserved.load(Ordering::Relaxed),
            timer_reads: self.reads.load(Ordering::Relaxed),
            resolve_parts: ResolveTimings::default(),
            phases: [PhaseTimes::default(); QueryPhase::ALL.len()],
            fanout: self.fanout_snapshot(),
        }
    }

    /// Recovers a poisoned guard: the state holds plain integers, so no
    /// update is ever half-applied.
    fn lock(&self) -> MutexGuard<'_, StageState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

/// The seal's reading and phase figures, once sealed.
fn sealed(state: &StageState) -> Option<(u64, [PhaseTimes; QueryPhase::ALL.len()])> {
    state.sealed_at.zip(state.sealed_phases)
}

fn close_open(state: &mut StageState, now: u64) {
    if let Some((stage, opened_at)) = state.open.take() {
        let slot = &mut state.totals[stage.index()];
        *slot = slot.saturating_add(now.saturating_sub(opened_at));
    }
}

/// Whether `phase` times its waits. Resolve's run in the catalog, and no
/// PromQL path opens a fetch or a rollup interval, so their wait is `None`
/// rather than a 0 nothing measured.
fn times_wait(phase: QueryPhase) -> bool {
    match phase {
        QueryPhase::Plan | QueryPhase::Probe | QueryPhase::Scan | QueryPhase::KeyIndex => true,
        QueryPhase::Resolve | QueryPhase::Fetch | QueryPhase::Rollup => false,
    }
}

/// Whether `phase` times its synchronous work as compute. Resolve's runs in
/// the catalog, and plan's footer decode and keyIndex's leaf decode are not
/// timed, nor is anything in fetch or rollup, which no PromQL path opens, so
/// their compute is `None` rather than a 0 nothing measured.
fn times_compute(phase: QueryPhase) -> bool {
    match phase {
        QueryPhase::Probe | QueryPhase::Scan => true,
        QueryPhase::Resolve
        | QueryPhase::Plan
        | QueryPhase::KeyIndex
        | QueryPhase::Fetch
        | QueryPhase::Rollup => false,
    }
}

/// An open interval of one phase; dropping it closes the interval.
#[must_use = "dropping the guard closes the interval at once"]
pub(crate) struct PhaseInterval<'a> {
    timings: &'a QueryTimings,
    phase: QueryPhase,
    started_at: u64,
}

impl Drop for PhaseInterval<'_> {
    fn drop(&mut self) {
        self.timings.close_interval(self.phase, self.started_at);
    }
}

/// A running compute section of one phase; dropping it adds the section.
#[must_use = "dropping the guard ends the section at once"]
pub(crate) struct PhaseCompute<'a> {
    timings: &'a QueryTimings,
    phase: QueryPhase,
    started_at: u64,
}

impl Drop for PhaseCompute<'_> {
    fn drop(&mut self) {
        let now = self.timings.read_clock();
        self.timings
            .add_phase_compute(self.phase, now.saturating_sub(self.started_at));
    }
}

/// The phase timer a scoped future's GETs and read gate jobs charge.
#[derive(Debug, Clone)]
pub(crate) struct PhaseScope {
    pub(crate) timings: Arc<QueryTimings>,
    pub(crate) phase: QueryPhase,
}

tokio::task_local! {
    static PHASE_SCOPE: PhaseScope;
}

/// Runs `fut` with `phase` of `timings` as the current [`PhaseScope`], so the
/// fetcher's GET funnel and read gate jobs inside it charge that phase. With
/// `None` it runs `fut` as it is and nothing reads the clock.
pub(crate) async fn with_phase_scope<F: Future>(
    timings: Option<&Arc<QueryTimings>>,
    phase: QueryPhase,
    fut: F,
) -> F::Output {
    match timings {
        Some(timings) => {
            let scope = PhaseScope {
                timings: Arc::clone(timings),
                phase,
            };
            PHASE_SCOPE.scope(scope, fut).await
        }
        None => fut.await,
    }
}

/// [`with_phase_scope`] inside one [`QueryTimings::phase_interval`] of
/// `phase`, opened when the returned future is first polled.
pub(crate) async fn in_phase<F: Future>(
    timings: Option<&Arc<QueryTimings>>,
    phase: QueryPhase,
    fut: F,
) -> F::Output {
    let _interval = timings.map(|timings| timings.phase_interval(phase));
    with_phase_scope(timings, phase, fut).await
}

/// The current task's [`PhaseScope`], if [`with_phase_scope`] set one.
pub(crate) fn current_phase_scope() -> Option<PhaseScope> {
    PHASE_SCOPE.try_with(PhaseScope::clone).ok()
}

/// What one PromQL request carries through the handler, the service layer
/// and the engine.
///
/// Clones share the timings and the exit cell; none of them writes a
/// diagnostic record. Only a [`crate::QueryDiagnosticGuard`] does.
#[derive(Debug, Clone)]
pub struct QueryTrace {
    pub timings: Arc<QueryTimings>,
    id: [u8; 16],
    exit: Arc<QueryExitCell>,
}

impl QueryTrace {
    /// Starts a trace on `engine`'s monotonic clock and memory budget, under
    /// a freshly minted query id (a uuid v4's 16 bytes).
    pub fn start(engine: &QueryEngine) -> QueryTrace {
        QueryTrace {
            timings: QueryTimings::start(engine.monotonic_clock(), engine.memory_budget()),
            id: *uuid::Uuid::new_v4().as_bytes(),
            exit: Arc::new(QueryExitCell::default()),
        }
    }

    /// The same trace under the query id `id`, as a client sent it.
    #[must_use]
    pub fn with_query_id(self, id: [u8; 16]) -> QueryTrace {
        QueryTrace { id, ..self }
    }

    /// The request's query id (ADR-4802, "The id"). It is not the fragment
    /// protocol's query id, which `distrib` derives from the tenant, signal,
    /// deadline and snapshot.
    pub fn query_id(&self) -> [u8; 16] {
        self.id
    }

    /// Arms the request's diagnostic record: from here on its guard records
    /// how the query ended. Called once admission has passed.
    pub(crate) fn mark_admitted(&self, tenant_hash: TenantHash, live: &LiveQueryAccounting) {
        self.exit.admit(tenant_hash, live.clone());
    }

    /// Keeps the stage open now, and how long it has run, as the record's
    /// stage in flight, unless an earlier failure already kept one.
    pub(crate) fn note_exit(&self) {
        self.exit.note_exit(&self.timings);
    }

    pub(crate) fn exit_cell(&self) -> &Arc<QueryExitCell> {
        &self.exit
    }
}

/// A clock for tests: every reading returns the current value and then moves
/// it forward 1 microsecond, and [`TestClock::advance`] moves it by hand.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct TestClock {
    now: AtomicU64,
    reads: AtomicU64,
}

#[cfg(test)]
impl TestClock {
    pub(crate) const READ_STEP_NS: u64 = 1_000;

    pub(crate) fn advance(&self, ns: u64) {
        self.now.fetch_add(ns, Ordering::SeqCst);
    }

    pub(crate) fn reads(&self) -> u64 {
        self.reads.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
impl MonotonicClock for TestClock {
    fn now_nanos(&self) -> u64 {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.now.fetch_add(Self::READ_STEP_NS, Ordering::SeqCst)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn timings() -> (Arc<TestClock>, Arc<QueryTimings>) {
        let clock = Arc::new(TestClock::default());
        let timings = QueryTimings::start(
            Arc::clone(&clock) as Arc<dyn MonotonicClock>,
            Arc::new(MemoryBudget::unlimited()),
        );
        (clock, timings)
    }

    #[test]
    fn stages_tile_the_wall_and_other_is_the_rest() {
        let (clock, t) = timings();
        // start at 0; the clock now reads 1_000.
        clock.advance(5_000);
        t.enter(QueryStage::Admission); // 6_000
        clock.advance(2_000);
        t.enter(QueryStage::Resolve); // 9_000
        clock.advance(10_000);
        t.enter(QueryStage::Fetch); // 20_000
        clock.advance(30_000);
        t.leave(); // 51_000
        clock.advance(4_000);
        t.enter(QueryStage::Encode); // 56_000
        let sealed = t.seal(); // 57_000

        assert_eq!(sealed.stage_ns(QueryStage::Admission), 3_000);
        assert_eq!(sealed.stage_ns(QueryStage::Resolve), 11_000);
        assert_eq!(sealed.stage_ns(QueryStage::Fetch), 31_000);
        assert_eq!(sealed.stage_ns(QueryStage::Fold), 0);
        assert_eq!(sealed.stage_ns(QueryStage::Encode), 1_000);
        assert_eq!(sealed.wall_ns, 57_000);
        // Before admission 6_000, between fetch and encode 5_000.
        assert_eq!(sealed.other_ns, 11_000);
        assert_eq!(sealed.other_ns + sealed.stage_sum_ns(), sealed.wall_ns);
        assert_eq!(sealed.timer_reads, 7);
        assert_eq!(sealed.timer_reads, clock.reads());
        assert_eq!(sealed.open_stage, None);
    }

    /// Issue #4843: a count reads `None` until written, a written zero reads
    /// `Some(0)`, and `u64::MAX` is a figure like any other.
    #[test]
    fn unwritten_counts_are_not_reported() {
        let (_, t) = timings();
        let fresh = t.snapshot();
        assert_eq!(
            (
                fresh.l0_segments,
                fresh.l1_parts,
                fresh.segments_predicted,
                fresh.segments_opened,
                fresh.series_folded,
                fresh.samples_folded,
            ),
            (None, None, None, None, None, None)
        );

        t.record_snapshot_levels(0, 0);
        let levels = t.snapshot();
        assert_eq!(levels.l0_segments, Some(0));
        assert_eq!(levels.l1_parts, Some(0));
        assert_eq!(
            (
                levels.segments_predicted,
                levels.segments_opened,
                levels.series_folded,
                levels.samples_folded,
            ),
            (None, None, None, None)
        );

        t.record_segments_predicted(u64::MAX);
        t.record_segments_opened(3);
        t.record_folded(u64::MAX, 0);
        let all = t.seal();
        assert_eq!(all.segments_predicted, Some(u64::MAX));
        assert_eq!(all.segments_opened, Some(3));
        assert_eq!(all.series_folded, Some(u64::MAX));
        assert_eq!(all.samples_folded, Some(0));
        assert_eq!(all.l0_segments, Some(0));
    }

    #[test]
    fn a_reentered_stage_accumulates() {
        let (clock, t) = timings();
        t.enter(QueryStage::Resolve);
        clock.advance(1_000);
        t.enter(QueryStage::Fetch);
        t.enter(QueryStage::Resolve);
        clock.advance(2_000);
        let sealed = t.seal();
        assert_eq!(sealed.stage_ns(QueryStage::Resolve), 2_000 + 3_000);
        assert_eq!(sealed.stage_ns(QueryStage::Fetch), 1_000);
        assert_eq!(sealed.other_ns + sealed.stage_sum_ns(), sealed.wall_ns);
    }

    #[test]
    fn snapshot_reports_the_open_stage_apart_and_seal_is_final() {
        let (clock, t) = timings();
        t.enter(QueryStage::Fetch); // 1_000
        clock.advance(8_000);
        let open = t.snapshot(); // 10_000
        assert_eq!(open.open_stage, Some(QueryStage::Fetch));
        assert_eq!(open.open_stage_elapsed_ns, 9_000);
        assert_eq!(open.stage_ns(QueryStage::Fetch), 0);
        assert_eq!(open.wall_ns, 10_000);
        assert_eq!(open.other_ns, 1_000);

        let sealed = t.seal(); // 11_000
        assert_eq!(sealed.stage_ns(QueryStage::Fetch), 10_000);
        let reads = clock.reads();
        t.enter(QueryStage::Encode);
        t.leave();
        assert_eq!(t.seal(), sealed);
        assert_eq!(t.snapshot(), sealed);
        assert_eq!(clock.reads(), reads, "no reading after the seal");
    }

    #[test]
    fn route_keeps_the_highest_precedence() {
        let (_clock, t) = timings();
        assert_eq!(t.route(), QueryRoute::NoFetch);
        assert_eq!(t.route().name(), "none");
        t.note_route(QueryRoute::Local);
        assert_eq!(t.route(), QueryRoute::Local);
        t.note_route(QueryRoute::NoFetch);
        assert_eq!(t.route(), QueryRoute::Local);
        t.note_route(QueryRoute::Pushdown);
        t.note_route(QueryRoute::Fanout);
        t.note_route(QueryRoute::Local);
        assert_eq!(t.route(), QueryRoute::Pushdown);
        t.note_route(QueryRoute::Fallback(FallbackReason::Unsupported));
        t.note_route(QueryRoute::Pushdown);
        assert_eq!(t.route(), QueryRoute::Fallback(FallbackReason::Unsupported));
    }

    #[test]
    fn phase_union_counts_overlap_once_and_a_snapshot_counts_open_intervals() {
        let (clock, t) = timings();
        // start at 0.
        let a = t.phase_interval(QueryPhase::Plan); // 1_000
        clock.advance(9_000);
        let b = t.phase_interval(QueryPhase::Plan); // 11_000
        clock.advance(9_000);
        drop(a); // 21_000: a is 20_000
        let open = t.snapshot(); // 22_000: b has run 11_000
        let plan = open.phase(QueryPhase::Plan);
        assert_eq!(plan.busy_ns, 20_000 + 11_000);
        assert_eq!(plan.union_ns, 21_000);
        clock.advance(7_000);
        drop(b); // 30_000: b is 19_000
        let c = t.phase_interval(QueryPhase::Plan); // 31_000
        drop(c); // 32_000
        {
            let _compute = t.phase_compute(QueryPhase::Scan); // 33_000
            clock.advance(5_000);
        } // 39_000
        t.add_phase_wait(QueryPhase::Plan, 4_000);
        let sealed = t.seal();
        let plan = sealed.phase(QueryPhase::Plan);
        assert_eq!(plan.busy_ns, 20_000 + 19_000 + 1_000);
        assert_eq!(plan.union_ns, 29_000 + 1_000);
        assert_eq!(plan.wait_ns, Some(4_000));
        assert_eq!(plan.compute_ns, None);
        assert_eq!(sealed.phase(QueryPhase::Scan).compute_ns, Some(6_000));
        assert_eq!(sealed.timer_reads, clock.reads());
    }

    /// Issue #4818: the seal freezes the phase figures. An interval and a
    /// compute section still open at the seal count up to its reading, and
    /// closing them, or adding wait, after it changes no phase figure that a later
    /// seal or snapshot returns.
    #[test]
    fn a_sealed_block_keeps_its_phase_figures() {
        let (clock, t) = timings();
        // start at 0.
        let interval = t.phase_interval(QueryPhase::Plan); // 1_000
        let compute = t.phase_compute(QueryPhase::Probe); // 2_000
        let s1 = t.seal(); // 3_000
        clock.advance(10_000);
        drop(interval); // 14_000
        drop(compute); // 15_000
        t.add_phase_wait(QueryPhase::Plan, 4_000);
        let s2 = t.seal();
        let s3 = t.snapshot();

        assert_eq!(s1.wall_ns, 3_000);
        let plan = s1.phase(QueryPhase::Plan);
        assert_eq!(plan.busy_ns, 2_000);
        assert_eq!(plan.union_ns, 2_000);
        assert!(plan.union_ns <= s1.wall_ns);
        assert_eq!(plan.wait_ns, Some(0));
        assert_eq!(plan.compute_ns, None);
        assert_eq!(s1.phase(QueryPhase::Probe).compute_ns, Some(0));
        for phase in QueryPhase::ALL {
            assert_eq!(s2.phase(phase), s1.phase(phase), "seal: {}", phase.name());
            assert_eq!(
                s3.phase(phase),
                s1.phase(phase),
                "snapshot: {}",
                phase.name()
            );
        }
    }

    /// A clock that, on its first reading after [`Self::armed`] is set,
    /// records whether every phase lock of its timings is held.
    #[derive(Default)]
    struct LockProbeClock {
        now: AtomicU64,
        timings: std::sync::OnceLock<std::sync::Weak<QueryTimings>>,
        armed: std::sync::atomic::AtomicBool,
        recorded: Mutex<Vec<bool>>,
    }

    impl MonotonicClock for LockProbeClock {
        fn now_nanos(&self) -> u64 {
            if self.armed.swap(false, Ordering::SeqCst) {
                let timings = self
                    .timings
                    .get()
                    .and_then(std::sync::Weak::upgrade)
                    .expect("timings set before arming");
                let all_held = timings.phases.iter().all(|phase| {
                    matches!(
                        phase.intervals.try_lock(),
                        Err(std::sync::TryLockError::WouldBlock)
                    )
                });
                self.recorded.lock().expect("recorded").push(all_held);
            }
            self.now
                .fetch_add(TestClock::READ_STEP_NS, Ordering::SeqCst)
        }
    }

    fn lock_probe_timings() -> (Arc<LockProbeClock>, Arc<QueryTimings>) {
        let clock = Arc::new(LockProbeClock::default());
        let timings = QueryTimings::start(
            Arc::clone(&clock) as Arc<dyn MonotonicClock>,
            Arc::new(MemoryBudget::unlimited()),
        );
        clock
            .timings
            .set(Arc::downgrade(&timings))
            .expect("set once");
        (clock, timings)
    }

    /// Issue #4818: an unsealed snapshot and the seal take their clock
    /// reading while holding every phase's lock, so no interval opens or
    /// closes between the reading and the phase figures computed at it.
    #[test]
    fn snapshot_reads_its_clock_under_every_phase_lock() {
        let (clock, t) = lock_probe_timings();
        let _open = t.phase_interval(QueryPhase::Plan);
        clock.armed.store(true, Ordering::SeqCst);
        let _ = t.snapshot();
        assert_eq!(*clock.recorded.lock().expect("recorded"), vec![true]);

        let (clock, t) = lock_probe_timings();
        clock.armed.store(true, Ordering::SeqCst);
        let _ = t.seal();
        assert_eq!(*clock.recorded.lock().expect("recorded"), vec![true]);
    }

    #[test]
    fn resolve_phase_is_the_resolve_stage_with_no_wait_or_compute() {
        let (clock, t) = timings();
        t.enter(QueryStage::Resolve);
        clock.advance(4_000);
        t.enter(QueryStage::Fetch);
        let sealed = t.seal();
        let resolve = sealed.phase(QueryPhase::Resolve);
        assert_eq!(resolve.busy_ns, sealed.stage_ns(QueryStage::Resolve));
        assert_eq!(resolve.union_ns, 5_000);
        assert_eq!(resolve.wait_ns, None);
        assert_eq!(resolve.compute_ns, None);
    }

    fn slice(index: u64, first_frame_ns: Option<u64>, folded_ns: u64) -> SliceEntry {
        SliceEntry {
            index,
            segments: 1,
            status: SliceStatus::Error,
            start_ns: 0,
            received_ns: folded_ns,
            folded_ns,
            first_frame_ns,
            worker: None,
            report: None,
        }
    }

    /// Issue #4818: the block lists the first [`MAX_FANOUT_SLICES`] entries
    /// in the order recorded and counts the rest, the wire union merges
    /// every stamped slice's interval, listed or not, and a request that
    /// dispatched no slice has no fan-out at all.
    #[test]
    fn fanout_lists_64_entries_and_unions_every_stamped_slice() {
        let (_clock, t) = timings();
        assert_eq!(t.snapshot().fanout, None, "nothing dispatched");
        let _ = t.fanout_start();
        assert_eq!(
            t.snapshot().fanout,
            Some(FanoutSnapshot::default()),
            "dispatched, nothing taken"
        );
        let count = MAX_FANOUT_SLICES as u64 + 2;
        for index in 0..count {
            // Unstamped, except slice 0 over [100, 200), slice 1 over
            // [150, 300) and the last over [1_000, 1_100).
            let (first, folded) = match index {
                0 => (Some(100), 200),
                1 => (Some(150), 300),
                _ if index == count - 1 => (Some(1_000), 1_100),
                _ => (None, 400),
            };
            t.record_slice(slice(index, first, folded));
        }
        let fanout = t.seal().fanout.expect("dispatched");
        assert_eq!(fanout.slices.len(), MAX_FANOUT_SLICES);
        assert_eq!(
            fanout.slices.iter().map(|s| s.index).collect::<Vec<_>>(),
            (0..MAX_FANOUT_SLICES as u64).collect::<Vec<_>>()
        );
        assert_eq!(fanout.slices_omitted, 2);
        assert_eq!(
            fanout.ledger,
            FanoutLedger {
                slices_lost: count,
                ..FanoutLedger::default()
            },
            "the ledger counts the omitted entries too"
        );
        assert_eq!(fanout.wire_union_ns, Some(200 + 100));
        assert_eq!(slice(0, None, 1).status_name(), "error");
    }

    #[test]
    fn peak_reserved_is_sampled_at_each_reading() {
        let clock = Arc::new(TestClock::default());
        let budget = Arc::new(MemoryBudget::new(1 << 20));
        let t = QueryTimings::start(clock as Arc<dyn MonotonicClock>, Arc::clone(&budget));
        let held = budget.reserve(4_096).expect("reserve");
        t.enter(QueryStage::Fetch);
        drop(held);
        t.enter(QueryStage::Fold);
        let sealed = t.seal();
        assert_eq!(sealed.peak_reserved_bytes, 4_096);
    }
}
