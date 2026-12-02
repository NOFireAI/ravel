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
//! Timers sit at stage granularity: a request reads the clock once at its
//! start, once per transition, once per unsealed [`QueryTimings::snapshot`]
//! and once at its seal, never per sample, series, page row or segment.
//! `timerReads` counts them.

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use ravel_cpu_gate::MonotonicClock;
use ravel_memory::MemoryBudget;

use crate::QueryEngine;

/// One stage of a PromQL request, in execution order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryStage {
    /// The fleet-global admission check and the request setup that follows
    /// it, up to the first resolve.
    Admission,
    /// Catalog snapshot resolve and segment admission, and on the metrics
    /// lane the request-budget check after it.
    Resolve,
    /// Key-index routing, every segment and slice fetch, federation, and the
    /// per-batch fold that runs inside the fetch.
    Fetch,
    /// The coordinator's post-fetch merge of the metrics lane.
    Fold,
    /// PromQL evaluation, including any wait for the read gate.
    Evaluate,
    /// The audit submission and its durability wait.
    Audit,
    /// Conversion of the result to its JSON form.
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
/// `Fallback > Pushdown > Fanout > Local`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueryRoute {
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
            QueryRoute::Local => 0,
            QueryRoute::Fanout => 1,
            QueryRoute::Pushdown => 2,
            QueryRoute::Fallback(FallbackReason::Unsupported) => 3,
        }
    }

    fn from_rank(rank: u8) -> QueryRoute {
        match rank {
            1 => QueryRoute::Fanout,
            2 => QueryRoute::Pushdown,
            3 => QueryRoute::Fallback(FallbackReason::Unsupported),
            _ => QueryRoute::Local,
        }
    }
}

/// The figures of one request's timings at one instant, in integer
/// nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    pub l0_segments: u64,
    /// Resolved metrics segments at level L1, before key-index pruning.
    pub l1_parts: u64,
    /// The cost estimate's segment count.
    pub segments_predicted: u64,
    /// The metrics lane's pooled `segmentsOpened`.
    pub segments_opened: u64,
    /// Series the metrics fold produced, plus pushed partials and histogram
    /// series.
    pub series_folded: u64,
    /// Samples the metrics fold produced (the count `max_samples` is checked
    /// against), plus pushed samples and histogram samples.
    pub samples_folded: u64,
    /// The highest process-wide reserved memory seen at any of this
    /// request's clock readings.
    pub peak_reserved_bytes: u64,
    /// Clock readings this request made.
    pub timer_reads: u64,
}

impl TimingsSnapshot {
    /// The closed total of `stage`.
    pub fn stage_ns(&self, stage: QueryStage) -> u64 {
        self.stages_ns[stage.index()]
    }

    /// The sum of every closed stage's total, saturating.
    pub fn stage_sum_ns(&self) -> u64 {
        self.stages_ns
            .iter()
            .fold(0u64, |sum, ns| sum.saturating_add(*ns))
    }
}

#[derive(Debug)]
struct StageState {
    open: Option<(QueryStage, u64)>,
    totals: [u64; 7],
    sealed_at: Option<u64>,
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
            }),
            route: AtomicU8::new(QueryRoute::Local.rank()),
            l0_segments: AtomicU64::new(0),
            l1_parts: AtomicU64::new(0),
            segments_predicted: AtomicU64::new(0),
            segments_opened: AtomicU64::new(0),
            series_folded: AtomicU64::new(0),
            samples_folded: AtomicU64::new(0),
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
    /// returns the final figures. A second call returns the same figures with
    /// no further reading.
    pub fn seal(&self) -> TimingsSnapshot {
        let mut state = self.lock();
        let end = match state.sealed_at {
            Some(end) => end,
            None => {
                let now = self.read_clock();
                close_open(&mut state, now);
                state.sealed_at = Some(now);
                now
            }
        };
        self.figures(&state, end)
    }

    /// The figures so far, without sealing: one clock reading unless already
    /// sealed. The open stage's elapsed time is reported apart from the
    /// closed totals.
    pub fn snapshot(&self) -> TimingsSnapshot {
        let state = self.lock();
        let end = match state.sealed_at {
            Some(end) => end,
            None => self.read_clock(),
        };
        self.figures(&state, end)
    }

    /// Records the route one matcher set's fetch took. The request keeps the
    /// highest by `Fallback > Pushdown > Fanout > Local`.
    pub fn note_route(&self, route: QueryRoute) {
        self.route.fetch_max(route.rank(), Ordering::Relaxed);
    }

    /// The route recorded so far.
    pub fn route(&self) -> QueryRoute {
        QueryRoute::from_rank(self.route.load(Ordering::Relaxed))
    }

    /// The winning resolve's metrics segments by level, before key-index
    /// pruning.
    pub fn record_snapshot_levels(&self, l0_segments: u64, l1_parts: u64) {
        self.l0_segments.store(l0_segments, Ordering::Relaxed);
        self.l1_parts.store(l1_parts, Ordering::Relaxed);
    }

    /// The winning attempt's estimated and opened segment counts.
    pub fn record_segments(&self, predicted: u64, opened: u64) {
        self.segments_predicted.store(predicted, Ordering::Relaxed);
        self.segments_opened.store(opened, Ordering::Relaxed);
    }

    /// The metrics fold's output counts.
    pub fn record_folded(&self, series: u64, samples: u64) {
        self.series_folded.store(series, Ordering::Relaxed);
        self.samples_folded.store(samples, Ordering::Relaxed);
    }

    /// The only clock reading: counts it and samples the reserved bytes.
    fn read_clock(&self) -> u64 {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let now = self.clock.now_nanos();
        self.peak_reserved
            .fetch_max(self.budget.reserved(), Ordering::Relaxed);
        now
    }

    fn figures(&self, state: &StageState, end: u64) -> TimingsSnapshot {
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
            ..self.counts_only()
        };
        snapshot.other_ns = wall_ns
            .saturating_sub(snapshot.stage_sum_ns())
            .saturating_sub(open_stage_elapsed_ns);
        snapshot
    }

    fn counts_only(&self) -> TimingsSnapshot {
        TimingsSnapshot {
            wall_ns: 0,
            other_ns: 0,
            stages_ns: [0; 7],
            open_stage: None,
            open_stage_elapsed_ns: 0,
            route: self.route(),
            l0_segments: self.l0_segments.load(Ordering::Relaxed),
            l1_parts: self.l1_parts.load(Ordering::Relaxed),
            segments_predicted: self.segments_predicted.load(Ordering::Relaxed),
            segments_opened: self.segments_opened.load(Ordering::Relaxed),
            series_folded: self.series_folded.load(Ordering::Relaxed),
            samples_folded: self.samples_folded.load(Ordering::Relaxed),
            peak_reserved_bytes: self.peak_reserved.load(Ordering::Relaxed),
            timer_reads: self.reads.load(Ordering::Relaxed),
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

fn close_open(state: &mut StageState, now: u64) {
    if let Some((stage, opened_at)) = state.open.take() {
        let slot = &mut state.totals[stage.index()];
        *slot = slot.saturating_add(now.saturating_sub(opened_at));
    }
}

/// What one PromQL request carries through the handler, the service layer
/// and the engine.
#[derive(Debug, Clone)]
pub struct QueryTrace {
    pub timings: Arc<QueryTimings>,
}

impl QueryTrace {
    /// Starts a trace on `engine`'s monotonic clock and memory budget.
    pub fn start(engine: &QueryEngine) -> QueryTrace {
        QueryTrace {
            timings: QueryTimings::start(engine.monotonic_clock(), engine.memory_budget()),
        }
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
