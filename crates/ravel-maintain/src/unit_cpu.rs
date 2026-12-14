//! A compaction unit's CPU budget (issue #3853).
//!
//! The scatter route sizes its spill workers, its range workers and each
//! range worker's encode tasks from the unit's core share one at a time, so
//! together they can run more CPU-bound steps at once than the share has
//! cores. With [`crate::config::CompactorConfig::rlog_unit_cpu_budget`] on,
//! the route builds one [`UnitCpuBudget`] per unit, with the share's cores
//! as permits, and each step it counts holds a permit while it runs:
//!
//! - [`UnitCpuPermit::run`] and [`UnitCpuPermit::run_joined`] run a step on
//!   tokio's blocking pool. The permit moves into the blocking closure, so
//!   it is released when the step returns or unwinds and not when its caller
//!   stops waiting.
//! - A step that runs elsewhere (a part encode, which goes through the read
//!   gate) holds its permit across the call and times itself with
//!   [`UnitCpu::busy`].
//!
//! Counters, on an injected [`MonotonicClock`]: the most permits held at
//! once, the time callers waited for a permit, and the time steps ran, from
//! a step's first instruction on the thread it runs on to its return or
//! unwind. The wait for a blocking-pool thread and, for an encode, the wait
//! at the read gate are in neither figure.
//!
//! [`UnitCpu`] is what a route stage carries: a budget or none. With none,
//! every call site runs its step where it ran before the budget existed.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ravel_cpu_gate::{InstantClock, MonotonicClock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Why a budgeted step produced no result.
#[derive(Debug, thiserror::Error)]
pub(crate) enum UnitCpuError {
    /// The budget's semaphore was closed. Nothing closes it.
    #[error("unit CPU budget is closed")]
    Closed,
    /// The runtime dropped the step before it ran, which happens only while
    /// it shuts down.
    #[error("unit CPU step task: {0}")]
    Task(tokio::task::JoinError),
}

#[derive(Debug, Default)]
struct Counters {
    running: AtomicU64,
    peak_running: AtomicU64,
    wait_ns: AtomicU64,
    busy_ns: AtomicU64,
    #[cfg(test)]
    granted: AtomicU64,
}

/// One unit's CPU budget: `cores` permits and the counters of what took
/// them.
pub(crate) struct UnitCpuBudget {
    cores: usize,
    semaphore: Arc<Semaphore>,
    clock: Arc<dyn MonotonicClock>,
    counters: Arc<Counters>,
}

impl std::fmt::Debug for UnitCpuBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitCpuBudget")
            .field("cores", &self.cores)
            .field("counters", &self.counters)
            .finish_non_exhaustive()
    }
}

/// A budget's figures at one instant.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct UnitCpuSnapshot {
    /// The permits the budget was built with, 0 for no budget.
    pub(crate) cores: usize,
    /// The most permits held at once.
    pub(crate) peak_running: u64,
    /// Nanoseconds callers waited for a permit, over waits that got one.
    pub(crate) wait_ns: u64,
    /// Nanoseconds steps ran, summed over the steps ([`UnitCpuBusy`]).
    pub(crate) busy_ns: u64,
}

impl UnitCpuBudget {
    /// A budget of `cores` permits (at least 1, at most tokio's semaphore
    /// maximum), measuring with `clock`.
    pub(crate) fn new(cores: usize, clock: Arc<dyn MonotonicClock>) -> Self {
        let cores = cores.clamp(1, Semaphore::MAX_PERMITS);
        UnitCpuBudget {
            cores,
            semaphore: Arc::new(Semaphore::new(cores)),
            clock,
            counters: Arc::new(Counters::default()),
        }
    }

    /// Wait for a permit. A waiter dropped before it holds one takes none.
    pub(crate) async fn permit(&self) -> Result<UnitCpuPermit, UnitCpuError> {
        let wait_started = self.clock.now_nanos();
        let permit = Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .map_err(|_| UnitCpuError::Closed)?;
        let waited = self.clock.now_nanos().saturating_sub(wait_started);
        self.counters.wait_ns.fetch_add(waited, Ordering::Relaxed);
        #[cfg(test)]
        self.counters.granted.fetch_add(1, Ordering::Relaxed);
        let running = self.counters.running.fetch_add(1, Ordering::AcqRel) + 1;
        self.counters
            .peak_running
            .fetch_max(running, Ordering::AcqRel);
        Ok(UnitCpuPermit {
            counters: Arc::clone(&self.counters),
            clock: Arc::clone(&self.clock),
            _permit: permit,
        })
    }

    /// Start timing a step on the calling thread; the time to the returned
    /// guard's drop is added to the busy figure.
    pub(crate) fn busy(&self) -> UnitCpuBusy {
        UnitCpuBusy::start(&self.counters, &self.clock)
    }

    /// Every figure, read once.
    pub(crate) fn snapshot(&self) -> UnitCpuSnapshot {
        UnitCpuSnapshot {
            cores: self.cores,
            peak_running: self.counters.peak_running.load(Ordering::Acquire),
            wait_ns: self.counters.wait_ns.load(Ordering::Relaxed),
            busy_ns: self.counters.busy_ns.load(Ordering::Relaxed),
        }
    }

    /// Permits no step holds right now.
    #[cfg(test)]
    pub(crate) fn free_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    /// Permits held right now.
    #[cfg(test)]
    pub(crate) fn running(&self) -> u64 {
        self.counters.running.load(Ordering::Acquire)
    }

    /// Permits handed out so far, each to one step.
    #[cfg(test)]
    pub(crate) fn granted(&self) -> u64 {
        self.counters.granted.load(Ordering::Relaxed)
    }
}

/// One held permit of a [`UnitCpuBudget`], counted as running until it is
/// dropped.
pub(crate) struct UnitCpuPermit {
    counters: Arc<Counters>,
    clock: Arc<dyn MonotonicClock>,
    _permit: OwnedSemaphorePermit,
}

impl UnitCpuPermit {
    /// Run `step` on tokio's blocking pool under this permit, logging to the
    /// caller's tracing dispatcher, and return what the pool's join handle
    /// returned: a panic in `step` is the join error. The permit is released
    /// when `step` returns or unwinds.
    pub(crate) async fn run_joined<R, F>(self, step: F) -> Result<R, tokio::task::JoinError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        tokio::task::spawn_blocking(move || {
            // Declared before the timer, so the step's time is recorded
            // before the permit is given back.
            let permit = self;
            let _busy = UnitCpuBusy::start(&permit.counters, &permit.clock);
            tracing::dispatcher::with_default(&dispatch, step)
        })
        .await
    }

    /// [`Self::run_joined`], with a panic in `step` resumed in the caller.
    pub(crate) async fn run<R, F>(self, step: F) -> Result<R, UnitCpuError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        match self.run_joined(step).await {
            Ok(done) => Ok(done),
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => Err(UnitCpuError::Task(e)),
        }
    }
}

impl Drop for UnitCpuPermit {
    fn drop(&mut self) {
        // The semaphore permit is a field, so it is given back after this
        // body: `running` falls before the next waiter can raise it.
        self.counters.running.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Times one step from its construction to its drop, unwinds included.
pub(crate) struct UnitCpuBusy {
    counters: Arc<Counters>,
    clock: Arc<dyn MonotonicClock>,
    started_at: u64,
}

impl UnitCpuBusy {
    fn start(counters: &Arc<Counters>, clock: &Arc<dyn MonotonicClock>) -> Self {
        UnitCpuBusy {
            counters: Arc::clone(counters),
            clock: Arc::clone(clock),
            started_at: clock.now_nanos(),
        }
    }
}

impl Drop for UnitCpuBusy {
    fn drop(&mut self) {
        let ran = self.clock.now_nanos().saturating_sub(self.started_at);
        self.counters.busy_ns.fetch_add(ran, Ordering::Relaxed);
    }
}

/// What a route stage runs its CPU-bound steps under: the unit's budget, or
/// none.
#[derive(Clone, Debug, Default)]
pub(crate) struct UnitCpu {
    budget: Option<Arc<UnitCpuBudget>>,
    #[cfg(test)]
    probe: Option<Arc<probe::StepProbe>>,
}

impl UnitCpu {
    /// No budget: every step runs where it ran before the budget existed.
    pub(crate) fn off() -> Self {
        UnitCpu::default()
    }

    /// A budget of `cores` permits on the process's monotonic clock.
    pub(crate) fn for_unit(cores: usize) -> Self {
        UnitCpu::budgeted(UnitCpuBudget::new(cores, Arc::new(InstantClock::new())))
    }

    /// `budget`, for a caller that built it.
    pub(crate) fn budgeted(budget: UnitCpuBudget) -> Self {
        UnitCpu {
            budget: Some(Arc::new(budget)),
            #[cfg(test)]
            probe: None,
        }
    }

    /// The budget's figures, all zero with no budget.
    pub(crate) fn snapshot(&self) -> UnitCpuSnapshot {
        self.budget
            .as_ref()
            .map_or_else(UnitCpuSnapshot::default, |b| b.snapshot())
    }

    /// Wait for a permit of the budget, for a step the caller runs under it
    /// ([`UnitCpuPermit::run`]) or holds it across. `None` with no budget.
    pub(crate) async fn permit(&self) -> Result<Option<UnitCpuPermit>, UnitCpuError> {
        let Some(budget) = &self.budget else {
            return Ok(None);
        };
        // Under test, the caller counts as waiting on the probe until it
        // holds the permit.
        #[cfg(test)]
        let _waiting = self.probe.as_ref().map(probe::StepProbe::waiting);
        budget.permit().await.map(Some)
    }

    /// Start timing a step on the calling thread ([`UnitCpuBudget::busy`]).
    /// `None` with no budget.
    pub(crate) fn busy(&self) -> Option<UnitCpuBusy> {
        self.budget.as_ref().map(|b| b.busy())
    }

    /// `step` as the route runs it. Under test, with a probe installed, the
    /// step is counted on the probe while it runs, and held there first when
    /// `holdable` and the probe holds it.
    #[cfg(not(test))]
    pub(crate) fn probed<R, F>(
        &self,
        _holdable: bool,
        step: F,
    ) -> impl FnOnce() -> R + Send + 'static
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        step
    }

    /// `step` as the route runs it. With a probe installed, the step is
    /// counted on the probe while it runs, and held there first when
    /// `holdable` and the probe holds it.
    #[cfg(test)]
    pub(crate) fn probed<R, F>(
        &self,
        holdable: bool,
        step: F,
    ) -> impl FnOnce() -> R + Send + 'static
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let probe = self.probe.clone();
        move || {
            let _inside = probe.map(|p| {
                let inside = p.enter(holdable);
                inside.hold();
                inside
            });
            step()
        }
    }

    /// This, with `probe` installed.
    #[cfg(test)]
    pub(crate) fn with_probe(mut self, probe: Arc<probe::StepProbe>) -> Self {
        self.probe = Some(probe);
        self
    }

    #[cfg(test)]
    pub(crate) fn probe(&self) -> Option<Arc<probe::StepProbe>> {
        self.probe.clone()
    }

    #[cfg(test)]
    pub(crate) fn budget(&self) -> Option<&Arc<UnitCpuBudget>> {
        self.budget.as_ref()
    }
}

/// A test's count of the CPU-bound steps running at once, taken inside the
/// steps themselves, so it measures a route with no budget too.
#[cfg(test)]
pub(crate) mod probe {
    use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
    use std::time::{Duration, Instant};

    /// How long a held step waits before it gives up, which fails the test
    /// that reads [`ProbeReport::timed_out`].
    const WATCHDOG: Duration = Duration::from_secs(60);

    #[derive(Debug, Default)]
    struct State {
        inside: usize,
        peak: usize,
        entered: u64,
        /// Held steps inside right now, and how many were ever chosen.
        held: usize,
        holds_taken: usize,
        /// Callers waiting for a permit of the budget right now.
        waiting: usize,
        holdable_seen: bool,
        released: bool,
        timed_out: bool,
        sampled_peak: u64,
        home_steps: u64,
    }

    /// What a probe saw.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct ProbeReport {
        /// The most steps inside their bodies at once.
        pub(crate) peak: usize,
        /// Steps that entered.
        pub(crate) entered: u64,
        /// The largest value the sampler returned, read as each step entered.
        pub(crate) sampled_peak: u64,
        /// Whether a held step gave up waiting.
        pub(crate) timed_out: bool,
        /// Steps that entered on the thread the probe was built on.
        pub(crate) home_steps: u64,
    }

    type Sampler = Box<dyn Fn() -> u64 + Send + Sync>;

    /// Counts the steps inside their bodies. A probe built with
    /// [`Self::holding`] also holds the first `hold` holdable steps that
    /// enter until either more than `hold` steps are inside at once, or all
    /// `hold` are inside and a caller is waiting for a permit. The first
    /// shows a route running more steps than `hold`. The second, under a
    /// budget of `hold` permits, shows the budget refusing the next step:
    /// the held steps hold every permit, so the waiter has none.
    pub(crate) struct StepProbe {
        hold: usize,
        /// The step, counted from 1 in entry order, that panics as it
        /// enters.
        panic_at: Option<u64>,
        /// Whether the first holdable step to enter panics as it enters.
        panic_first_holdable: bool,
        /// The thread the probe was built on.
        home: std::thread::ThreadId,
        sampler: Option<Sampler>,
        state: Mutex<State>,
        changed: Condvar,
    }

    /// What a step chosen by [`StepProbe::panicking_at`] panics with.
    pub(crate) const PROBE_PANIC: &str = "step probe panic";

    impl std::fmt::Debug for StepProbe {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("StepProbe")
                .field("hold", &self.hold)
                .finish_non_exhaustive()
        }
    }

    impl StepProbe {
        /// A probe that only counts.
        pub(crate) fn counting() -> Self {
            StepProbe::holding(0)
        }

        pub(crate) fn holding(hold: usize) -> Self {
            StepProbe {
                hold,
                panic_at: None,
                panic_first_holdable: false,
                home: std::thread::current().id(),
                sampler: None,
                state: Mutex::new(State::default()),
                changed: Condvar::new(),
            }
        }

        /// A counting probe whose first holdable step to enter panics with
        /// [`PROBE_PANIC`] before its body runs.
        pub(crate) fn panicking_at_first_holdable() -> Self {
            StepProbe {
                panic_first_holdable: true,
                ..StepProbe::holding(0)
            }
        }

        /// A counting probe whose `nth` step to enter panics with
        /// [`PROBE_PANIC`] before its body runs.
        pub(crate) fn panicking_at(nth: u64) -> Self {
            StepProbe {
                panic_at: Some(nth),
                ..StepProbe::holding(0)
            }
        }

        /// This, reading `sampler` as each step enters.
        pub(crate) fn sampling(
            mut self,
            sampler: impl Fn() -> u64 + Send + Sync + 'static,
        ) -> Self {
            self.sampler = Some(Box::new(sampler));
            self
        }

        fn lock(&self) -> MutexGuard<'_, State> {
            self.state.lock().unwrap_or_else(PoisonError::into_inner)
        }

        fn settle(&self, state: &mut State) {
            if self.hold > 0
                && (state.inside > self.hold || (state.held == self.hold && state.waiting > 0))
            {
                state.released = true;
            }
            self.changed.notify_all();
        }

        /// Count one step as inside until the guard drops.
        pub(crate) fn enter(self: &Arc<Self>, holdable: bool) -> StepInside {
            let sampled = self.sampler.as_ref().map_or(0, |s| s());
            let mut state = self.lock();
            state.inside += 1;
            state.entered += 1;
            state.peak = state.peak.max(state.inside);
            state.sampled_peak = state.sampled_peak.max(sampled);
            if std::thread::current().id() == self.home {
                state.home_steps += 1;
            }
            let held = holdable && !state.released && state.holds_taken < self.hold;
            if held {
                state.holds_taken += 1;
                state.held += 1;
            }
            self.settle(&mut state);
            let first_holdable = holdable && !std::mem::replace(&mut state.holdable_seen, true);
            let panics = self.panic_at == Some(state.entered)
                || (self.panic_first_holdable && first_holdable);
            drop(state);
            let inside = StepInside {
                probe: Arc::clone(self),
                held,
            };
            assert!(!panics, "{PROBE_PANIC}");
            inside
        }

        /// Count one caller as waiting for a permit until the guard drops.
        pub(crate) fn waiting(self: &Arc<Self>) -> StepWaiting {
            let mut state = self.lock();
            state.waiting += 1;
            self.settle(&mut state);
            StepWaiting(Arc::clone(self))
        }

        pub(crate) fn report(&self) -> ProbeReport {
            let state = self.lock();
            ProbeReport {
                peak: state.peak,
                entered: state.entered,
                sampled_peak: state.sampled_peak,
                home_steps: state.home_steps,
                timed_out: state.timed_out,
            }
        }
    }

    /// One step inside its body.
    pub(crate) struct StepInside {
        probe: Arc<StepProbe>,
        held: bool,
    }

    impl StepInside {
        /// Wait here if the probe chose this step to hold.
        pub(crate) fn hold(&self) {
            if !self.held {
                return;
            }
            let deadline = Instant::now() + WATCHDOG;
            let mut state = self.probe.lock();
            while !state.released {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    eprintln!("held step gave up after {WATCHDOG:?}: {state:?}");
                    state.timed_out = true;
                    state.released = true;
                    self.probe.changed.notify_all();
                    break;
                }
                state = self
                    .probe
                    .changed
                    .wait_timeout(state, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
        }
    }

    impl Drop for StepInside {
        fn drop(&mut self) {
            let mut state = self.probe.lock();
            state.inside -= 1;
            if self.held {
                state.held -= 1;
            }
            self.probe.changed.notify_all();
        }
    }

    /// One caller waiting for a permit.
    pub(crate) struct StepWaiting(Arc<StepProbe>);

    impl Drop for StepWaiting {
        fn drop(&mut self) {
            let mut state = self.0.lock();
            state.waiting -= 1;
            self.0.changed.notify_all();
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::sync::mpsc;

    use super::*;

    /// A clock a test sets.
    #[derive(Debug, Default)]
    struct ManualClock(AtomicU64);

    impl ManualClock {
        fn set(&self, ns: u64) {
            self.0.store(ns, Ordering::SeqCst);
        }
    }

    impl MonotonicClock for ManualClock {
        fn now_nanos(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn budget(cores: usize) -> (Arc<UnitCpuBudget>, Arc<ManualClock>) {
        let clock = Arc::new(ManualClock::default());
        let budget = UnitCpuBudget::new(cores, Arc::clone(&clock) as Arc<dyn MonotonicClock>);
        (Arc::new(budget), clock)
    }

    /// Two steps contend for one core. The first asks at 10 and runs from 10
    /// to 110; the second asks at 25, gets the permit at 130 and runs from
    /// 130 to 170. The wait is 0 + (130 - 25) = 105 and the busy time
    /// (110 - 10) + (170 - 130) = 140, on the injected clock.
    #[tokio::test]
    async fn wait_and_busy_are_exact_for_two_steps_contending_for_one_core() {
        let (budget, clock) = budget(1);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();

        clock.set(10);
        let first = {
            let budget = Arc::clone(&budget);
            tokio::spawn(async move {
                let permit = budget.permit().await.expect("permit");
                permit
                    .run(move || {
                        entered_tx.send(()).expect("entered");
                        release_rx.recv().expect("release");
                    })
                    .await
            })
        };
        entered_rx.await.expect("the first step entered");
        assert_eq!((budget.running(), budget.free_permits()), (1, 0));

        clock.set(25);
        let second = budget.permit();
        tokio::pin!(second);
        assert!(
            futures::poll!(second.as_mut()).is_pending(),
            "the one permit is held"
        );

        clock.set(110);
        release_tx.send(()).expect("release the first step");
        first.await.expect("join").expect("first step");
        assert_eq!(
            budget.snapshot(),
            UnitCpuSnapshot {
                cores: 1,
                peak_running: 1,
                wait_ns: 0,
                busy_ns: 100,
            }
        );

        clock.set(130);
        let permit = second.await.expect("second permit");
        assert_eq!(budget.snapshot().wait_ns, 105);
        let stepped = Arc::clone(&clock);
        permit.run(move || stepped.set(170)).await.expect("second");
        assert_eq!(
            budget.snapshot(),
            UnitCpuSnapshot {
                cores: 1,
                peak_running: 1,
                wait_ns: 105,
                busy_ns: 140,
            }
        );
        assert_eq!((budget.running(), budget.free_permits()), (0, 1));
    }

    /// Five steps under two permits: two enter and hold both permits, no
    /// third enters while they do, and the peak is 2 once all five ran.
    #[tokio::test]
    async fn no_more_steps_run_at_once_than_the_budget_has_cores() {
        let (budget, _clock) = budget(2);
        let (entered_tx, entered_rx) = mpsc::channel::<usize>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
        let tasks: Vec<_> = (0..5)
            .map(|i| {
                let budget = Arc::clone(&budget);
                let entered_tx = entered_tx.clone();
                let release_rx = Arc::clone(&release_rx);
                tokio::spawn(async move {
                    let permit = budget.permit().await.expect("permit");
                    permit
                        .run(move || {
                            entered_tx.send(i).expect("entered");
                            release_rx
                                .lock()
                                .expect("release lock")
                                .recv()
                                .expect("release");
                        })
                        .await
                })
            })
            .collect();
        let waited = tokio::task::spawn_blocking(move || {
            let first = [
                entered_rx.recv().expect("one entered"),
                entered_rx.recv().expect("two entered"),
            ];
            (first, entered_rx)
        })
        .await
        .expect("join");
        let (_first, entered_rx) = waited;
        assert_eq!((budget.running(), budget.free_permits()), (2, 0));
        assert!(
            entered_rx.try_recv().is_err(),
            "a third step entered with both permits held"
        );
        for _ in 0..5 {
            release_tx.send(()).expect("release");
        }
        for task in tasks {
            task.await.expect("join").expect("step");
        }
        assert_eq!(budget.snapshot().peak_running, 2);
        assert_eq!((budget.running(), budget.free_permits()), (0, 2));
    }

    /// A step that panics resumes its panic in the task that awaits
    /// [`UnitCpuPermit::run`], and [`UnitCpuPermit::run_joined`] returns it
    /// as the join error. Either way the permit is back.
    #[tokio::test]
    async fn a_panicking_step_gives_its_permit_back() {
        let (budget, _clock) = budget(1);
        let resumed = {
            let budget = Arc::clone(&budget);
            tokio::spawn(async move {
                let permit = budget.permit().await.expect("permit");
                permit.run(|| panic!("step panic")).await
            })
        };
        let joined = resumed.await.expect_err("the caller's task panicked");
        let payload = joined.into_panic();
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"step panic"));
        assert_eq!((budget.running(), budget.free_permits()), (0, 1));

        let permit = budget.permit().await.expect("permit");
        let joined = permit
            .run_joined(|| panic!("step panic"))
            .await
            .expect_err("a join error");
        assert!(joined.is_panic());
        assert_eq!((budget.running(), budget.free_permits()), (0, 1));
        assert_eq!(budget.snapshot().peak_running, 1);
    }

    /// A waiter dropped before it holds a permit takes none and counts no
    /// wait.
    #[tokio::test]
    async fn a_dropped_waiter_takes_no_permit() {
        let (budget, clock) = budget(1);
        let held = budget.permit().await.expect("permit");
        clock.set(7);
        {
            let waiting = budget.permit();
            tokio::pin!(waiting);
            assert!(futures::poll!(waiting.as_mut()).is_pending());
        }
        clock.set(40);
        drop(held);
        assert_eq!((budget.running(), budget.free_permits()), (0, 1));
        assert_eq!(budget.snapshot().wait_ns, 0);
    }

    /// With no budget there is no permit, no timer and an all-zero snapshot.
    #[tokio::test]
    async fn off_takes_no_permit_and_reports_zero() {
        let cpu = UnitCpu::off();
        assert!(cpu.permit().await.expect("permit").is_none());
        assert!(cpu.permit().await.expect("permit").is_none());
        assert!(cpu.busy().is_none());
        assert_eq!(cpu.snapshot(), UnitCpuSnapshot::default());
        assert_eq!(cpu.snapshot().cores, 0);
        assert_eq!(UnitCpu::for_unit(3).snapshot().cores, 3);
        assert_eq!(UnitCpu::for_unit(0).snapshot().cores, 1);
    }

    /// A step logs to the dispatcher its caller had.
    #[test]
    fn a_step_logs_to_its_callers_dispatcher() {
        #[derive(Clone, Default)]
        struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Captured {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().expect("log lock").extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let log = Captured::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        tracing::subscriber::with_default(subscriber, || {
            runtime.block_on(async {
                let (budget, _clock) = budget(1);
                let permit = budget.permit().await.expect("permit");
                permit
                    .run(|| tracing::info!("logged from a unit cpu step"))
                    .await
                    .expect("step");
            });
        });
        let text = String::from_utf8(log.0.lock().expect("log lock").clone()).expect("utf8");
        assert!(text.contains("logged from a unit cpu step"), "{text}");
    }
}
