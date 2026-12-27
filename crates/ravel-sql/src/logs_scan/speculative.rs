//! The speculative budget of a logs scan a `LIMIT` can end early (ADR-5480
//! decisions 4 and 5, as the interface correction states them).
//!
//! Such a scan opens a few objects first. Each whole-segment unit takes one
//! [`AdmissionShare`] of its scan's [`Admission`] before its first open, and
//! gives it back when the unit ends however it ends. The poll that finds the
//! first unit exhausted while rows are still wanted lifts the budget for the
//! rest of the scan, and every waiting partition starts.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};

use super::scan::PrefetchPool;

/// Units admitted under the budget: opens, and read-ahead opens, issued
/// before the lift. A read-ahead a revocation dropped before the lift is
/// admitted, and counted, again.
pub(crate) const METRIC_SPECULATIVE_OPENS: &str = "speculative_opens";
/// The summed catalog sizes of [`METRIC_SPECULATIVE_OPENS`].
pub(crate) const METRIC_SPECULATIVE_OPEN_BYTES: &str = "speculative_open_bytes";
/// Units a partition had to wait for an admission for, once each. A
/// read-ahead held back is not one: its partition does not wait for it.
pub(crate) const METRIC_SPECULATIVE_WAITS: &str = "speculative_waits";
/// 1 when the budget was lifted, for each execution of the scan.
pub(crate) const METRIC_SPECULATIVE_BUDGET_LIFTED: &str = "speculative_budget_lifted";

/// The most a bound scan holds open before its budget is lifted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SpeculativeBudget {
    requests: usize,
    bytes: u64,
}

impl SpeculativeBudget {
    /// `None` at 0 `requests`, which turns the admission off.
    pub(crate) fn new(requests: usize, bytes: u64) -> Option<Self> {
        (requests > 0).then_some(SpeculativeBudget { requests, bytes })
    }
}

/// One execution of one bound scan: its budget, the units admitted under it,
/// the rows its partitions have emitted and the lift.
///
/// No other scan and no other execution shares it. A join polls one side to
/// its end first, so a unit admitted on the side that is not polled would
/// keep the other side waiting on a shared budget.
pub(super) struct Admission {
    budget: SpeculativeBudget,
    /// The pushed fetch. `None` for a scan with a limit hint only, whose own
    /// row count says nothing about how many rows the filter above keeps.
    fetch: Option<usize>,
    /// Rows all partitions have emitted, counted until the lift and only
    /// under a pushed fetch. It decides admissions and the lift, and stops no
    /// partition: each stops at its own count.
    emitted: AtomicUsize,
    /// Set last in [`Self::lift`], so a partition that reads it finds the
    /// fan-out already told who is starting.
    lifted: AtomicBool,
    state: Mutex<AdmissionState>,
    opens: Count,
    open_bytes: Count,
    waits: Count,
    lifts: Count,
}

#[derive(Default)]
struct AdmissionState {
    lifted: bool,
    units: usize,
    bytes: u64,
    /// The partitions waiting for an admission, from their first refusal
    /// until they are admitted, the budget is lifted or their stream ends.
    waiting: BTreeSet<usize>,
    /// Per partition, the waker of its wait or of its held-back read-ahead.
    wakers: Vec<Option<Waker>>,
}

impl AdmissionState {
    fn register(&mut self, partition: usize, waker: &Waker) {
        if self.wakers.len() <= partition {
            self.wakers.resize(partition + 1, None);
        }
        if let Some(slot) = self.wakers.get_mut(partition) {
            match slot {
                Some(held) => held.clone_from(waker),
                None => *slot = Some(waker.clone()),
            }
        }
    }

    fn unregister(&mut self, partition: usize) {
        if let Some(slot) = self.wakers.get_mut(partition) {
            *slot = None;
        }
    }
}

impl Admission {
    pub(super) fn new(
        budget: SpeculativeBudget,
        fetch: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Self {
        let counter = |name: &'static str| MetricBuilder::new(metrics).global_counter(name);
        Admission {
            budget,
            fetch,
            emitted: AtomicUsize::new(0),
            lifted: AtomicBool::new(false),
            state: Mutex::default(),
            opens: counter(METRIC_SPECULATIVE_OPENS),
            open_bytes: counter(METRIC_SPECULATIVE_OPEN_BYTES),
            waits: counter(METRIC_SPECULATIVE_WAITS),
            lifts: counter(METRIC_SPECULATIVE_BUDGET_LIFTED),
        }
    }

    fn lock(&self) -> MutexGuard<'_, AdmissionState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_lifted(&self) -> bool {
        self.lifted.load(Ordering::Acquire)
    }

    /// Counts `rows` a partition is handing up.
    pub(super) fn emitted(&self, rows: usize) {
        if self.fetch.is_some() && !self.is_lifted() {
            self.emitted.fetch_add(rows, Ordering::AcqRel);
        }
    }

    /// Whether the rows emitted fill the pushed fetch.
    fn satisfied(&self) -> bool {
        self.fetch
            .is_some_and(|fetch| self.emitted.load(Ordering::Acquire) >= fetch)
    }

    /// Admits a unit of `bytes` under the budget if it has room. A unit
    /// larger than the byte budget has room when no other unit is admitted.
    fn take(self: &Arc<Self>, state: &mut AdmissionState, bytes: u64) -> Option<AdmissionShare> {
        let fits = state.units == 0
            || (state.units < self.budget.requests
                && state.bytes.saturating_add(bytes) <= self.budget.bytes);
        if !fits || self.satisfied() {
            return None;
        }
        state.units += 1;
        state.bytes = state.bytes.saturating_add(bytes);
        self.opens.add(1);
        self.open_bytes
            .add(usize::try_from(bytes).unwrap_or(usize::MAX));
        Some(AdmissionShare {
            admission: Arc::clone(self),
            bytes,
        })
    }

    /// `partition`'s admission for the unit of `bytes` it has taken. After
    /// the lift it is `Ready(None)`: the unit draws on nothing. A pending
    /// partition is woken by a returned share and by the lift.
    pub(super) fn poll_admit(
        self: &Arc<Self>,
        partition: usize,
        bytes: u64,
        cx: &Context<'_>,
    ) -> Poll<Option<AdmissionShare>> {
        if self.is_lifted() {
            return Poll::Ready(None);
        }
        let mut state = self.lock();
        if state.lifted {
            return Poll::Ready(None);
        }
        if let Some(share) = self.take(&mut state, bytes) {
            state.waiting.remove(&partition);
            state.unregister(partition);
            return Poll::Ready(Some(share));
        }
        if state.waiting.insert(partition) {
            self.waits.add(1);
        }
        state.register(partition, cx.waker());
        Poll::Pending
    }

    /// [`Self::poll_admit`] for a read-ahead open of a partition that is
    /// draining another unit. It never goes ahead of a waiting partition.
    /// Held back, the partition is woken by the lift.
    pub(super) fn poll_read_ahead(
        self: &Arc<Self>,
        partition: usize,
        bytes: u64,
        cx: &Context<'_>,
    ) -> Poll<Option<AdmissionShare>> {
        if self.is_lifted() {
            return Poll::Ready(None);
        }
        let mut state = self.lock();
        if state.lifted {
            return Poll::Ready(None);
        }
        if state.waiting.is_empty()
            && let Some(share) = self.take(&mut state, bytes)
        {
            return Poll::Ready(Some(share));
        }
        state.register(partition, cx.waker());
        Poll::Pending
    }

    /// A unit of the scan is exhausted: lifts the budget unless the emitted
    /// rows already fill the pushed fetch. `fan_out` is the statement's
    /// fan-out on the whole-segment fast path.
    pub(super) fn unit_exhausted(&self, fan_out: Option<&PrefetchPool>) {
        if !self.is_lifted() && !self.satisfied() {
            self.lift(fan_out);
        }
    }

    /// Lifts the budget if a partition is waiting for an admission, and
    /// returns whether it did.
    pub(super) fn lift_for_waiters(&self, fan_out: &PrefetchPool) -> bool {
        if self.is_lifted() || self.lock().waiting.is_empty() {
            return false;
        }
        self.lift(Some(fan_out))
    }

    /// Lifts the budget for good, once, tells `fan_out` which partitions
    /// start now and wakes them. Returns whether this call was the one.
    fn lift(&self, fan_out: Option<&PrefetchPool>) -> bool {
        let (wakers, turns) = {
            let mut state = self.lock();
            if state.lifted {
                return false;
            }
            state.lifted = true;
            let starting = std::mem::take(&mut state.waiting);
            let turns = fan_out.map_or_else(Vec::new, |pool| pool.widen(&starting));
            self.lifted.store(true, Ordering::Release);
            (std::mem::take(&mut state.wakers), turns)
        };
        self.lifts.add(1);
        wakers.into_iter().flatten().for_each(Waker::wake);
        turns.into_iter().for_each(Waker::wake);
        true
    }

    /// Gives a share back and wakes the waiters, unless the emitted rows
    /// already fill the pushed fetch and nothing more is needed.
    fn give_back(&self, bytes: u64) {
        let wakers: Vec<Waker> = {
            let mut state = self.lock();
            state.units = state.units.saturating_sub(1);
            state.bytes = state.bytes.saturating_sub(bytes);
            if state.lifted || self.satisfied() {
                return;
            }
            let waiting: Vec<usize> = state.waiting.iter().copied().collect();
            waiting
                .into_iter()
                .filter_map(|p| state.wakers.get_mut(p).and_then(Option::take))
                .collect()
        };
        wakers.into_iter().for_each(Waker::wake);
    }

    fn leave(&self, partition: usize) {
        let mut state = self.lock();
        state.waiting.remove(&partition);
        state.unregister(partition);
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> (usize, u64) {
        let state = self.lock();
        (state.units, state.bytes)
    }
}

/// One unit's admission, for its first open and every reopen of it. Dropping
/// it is the only way it is given back.
pub(super) struct AdmissionShare {
    admission: Arc<Admission>,
    bytes: u64,
}

impl Drop for AdmissionShare {
    fn drop(&mut self) {
        self.admission.give_back(self.bytes);
    }
}

/// Which [`Admission`] each execution of a partition draws on. A partition's
/// `n`th execution joins round `n`, as in
/// [`UnitRounds`](super::plan::UnitRounds), so a scan executed again starts a
/// new budget. It publishes no units.
pub(super) struct AdmissionRounds {
    members: usize,
    state: Mutex<RoundsState>,
}

#[derive(Default)]
struct RoundsState {
    /// Per partition, how many times it has joined.
    executions: Vec<usize>,
    rounds: Vec<Round>,
}

#[derive(Default)]
struct Round {
    admission: Option<Arc<Admission>>,
    left: usize,
}

impl AdmissionRounds {
    pub(super) fn new(partitions: usize) -> Self {
        AdmissionRounds {
            members: partitions.max(1),
            state: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, RoundsState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `partition`'s place in its next round, whose admission `open` builds
    /// for the round's first member.
    pub(super) fn join(
        self: &Arc<Self>,
        partition: usize,
        open: impl FnOnce() -> Admission,
    ) -> AdmissionTicket {
        let mut state = self.lock();
        if state.executions.len() <= partition {
            state.executions.resize(partition + 1, 0);
        }
        let round = state.executions.get(partition).copied().unwrap_or(0);
        if let Some(count) = state.executions.get_mut(partition) {
            *count += 1;
        }
        if state.rounds.len() <= round {
            state.rounds.resize_with(round + 1, Round::default);
        }
        let admission = match state.rounds.get_mut(round) {
            Some(entry) => Arc::clone(entry.admission.get_or_insert_with(|| Arc::new(open()))),
            None => Arc::new(open()),
        };
        AdmissionTicket {
            rounds: Arc::clone(self),
            round,
            partition,
            admission,
        }
    }
}

/// One partition execution's membership of a round. Dropping it takes the
/// partition out of the waiters and leaves the round.
pub(super) struct AdmissionTicket {
    rounds: Arc<AdmissionRounds>,
    round: usize,
    partition: usize,
    admission: Arc<Admission>,
}

impl std::ops::Deref for AdmissionTicket {
    type Target = Arc<Admission>;

    fn deref(&self) -> &Self::Target {
        &self.admission
    }
}

impl Drop for AdmissionTicket {
    fn drop(&mut self) {
        self.admission.leave(self.partition);
        let mut state = self.rounds.lock();
        let members = self.rounds.members;
        if let Some(round) = state.rounds.get_mut(self.round) {
            round.left += 1;
            if round.left >= members {
                round.admission = None;
            }
        }
    }
}
