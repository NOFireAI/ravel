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
//! With [`crate::config::CompactorConfig::rlog_unit_cpu_idle_cores`] on as
//! well, the budget has a second, idle tier, which has no permits of its
//! own: it is bounded by the process. A [`ProcessCpu`] counts the permits
//! held under every budget of the process, of either tier, and a step may
//! start on the idle tier only while that count is below the usable cores.
//! A step that asks while a share permit of its unit is free takes it and
//! runs as above. One that finds none free takes an idle permit when the
//! process's count allows one, and otherwise waits for a share permit of
//! its unit or for the count to allow an idle permit, whichever comes
//! first. A step holds one permit, of one tier. Under an idle permit it
//! runs on the process's [`MaintainCpuPool`], whose threads set themselves
//! to nice [`MAINTAIN_CPU_NICE`] on Linux, and a part encode or read-back
//! ([`UnitCpu::run_gated`]) runs there without the read gate.
//!
//! The share tier is not bounded by the process: a step takes a free share
//! permit of its unit whatever the process's count is, as it does with the
//! idle tier off. So share permits taken after idle permits were handed out
//! can take the process's count above the usable cores, until those idle
//! steps return; no idle permit is handed out while it is.
//!
//! Counters, on an injected [`MonotonicClock`]: per tier, the most permits
//! held at once and the time steps ran, from a step's first instruction on
//! the thread it runs on to its return or unwind; and the time callers
//! waited for a permit of either tier. The wait for a thread of either pool
//! and, for an encode, the wait at the read gate are in no figure.
//!
//! [`UnitCpu`] is what a route stage carries: a budget or none. With none,
//! every call site runs its step where it ran before the budget existed.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak, mpsc};

use ravel_cpu_gate::{InstantClock, MonotonicClock, ReadSite};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::error::MaintainError;
use crate::read_gate::MaintainReadGate;

/// The nice value a [`MaintainCpuPool`] thread sets itself to on Linux, the
/// lowest priority an unprivileged thread can take.
pub(crate) const MAINTAIN_CPU_NICE: i32 = 19;

/// The stack a [`MaintainCpuPool`] thread is started with, 2 MiB.
pub(crate) const MAINTAIN_CPU_STACK_BYTES: usize = 2 * 1024 * 1024;

type PoolJob = Box<dyn FnOnce() + Send + 'static>;

/// Why a [`MaintainCpuPool`] job produced no result.
#[derive(Debug)]
pub(crate) enum PoolJobError {
    /// The job panicked, with its payload.
    Panic(Box<dyn Any + Send + 'static>),
    /// The pool's threads were gone before the job ran.
    Gone,
}

/// Threads that run compaction steps at low priority (issue #3853).
///
/// Each thread is named `ravel-maint-cpu-N` and, on Linux, sets its own nice
/// value to [`MAINTAIN_CPU_NICE`] before it takes a job, through
/// `rustix::process::setpriority_process`, which on Linux applies to the
/// calling thread. An unprivileged thread cannot lower its nice value again,
/// so the threads are owned by the pool until it is dropped and are never
/// tokio's blocking pool's, which also runs the ingest flush encodes. On a
/// target other than Linux the nice value is left as it is and the pool runs
/// its jobs at the priority the threads were started with.
///
/// The pool bounds nothing: the permits a job runs under do
/// ([`ProcessCpu`]). Each thread is started with a stack of
/// [`MAINTAIN_CPU_STACK_BYTES`] and blocks on the pool's queue between jobs.
pub(crate) struct MaintainCpuPool {
    jobs: mpsc::Sender<PoolJob>,
    threads: usize,
}

impl std::fmt::Debug for MaintainCpuPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaintainCpuPool")
            .field("threads", &self.threads)
            .finish_non_exhaustive()
    }
}

static PROCESS_POOL: OnceLock<Option<Arc<MaintainCpuPool>>> = OnceLock::new();

#[cfg(target_os = "linux")]
fn lower_thread_priority() -> std::io::Result<()> {
    rustix::process::setpriority_process(None, MAINTAIN_CPU_NICE).map_err(std::io::Error::from)
}

#[cfg(not(target_os = "linux"))]
fn lower_thread_priority() -> std::io::Result<()> {
    Ok(())
}

impl MaintainCpuPool {
    /// The process's pool, started with `usable_cores` threads (at least 1)
    /// by the first call and returned as started by every later one,
    /// whatever its `usable_cores`. `None` when the first call could start
    /// no thread at low priority.
    pub(crate) fn process(usable_cores: usize) -> Option<Arc<Self>> {
        PROCESS_POOL
            .get_or_init(|| Self::start(usable_cores))
            .clone()
    }

    /// A pool of `threads` threads (at least 1). A thread the host refuses
    /// to start, or whose nice value could not be set, takes no job; `None`
    /// when that leaves none. Returns once every started thread has set its
    /// priority.
    pub(crate) fn start(threads: usize) -> Option<Arc<Self>> {
        let asked = threads.max(1);
        let (jobs, queue) = mpsc::channel::<PoolJob>();
        let queue = Arc::new(Mutex::new(queue));
        let (ready, readied) = mpsc::channel::<bool>();
        for n in 0..asked {
            let queue = Arc::clone(&queue);
            let ready = ready.clone();
            let spawned = std::thread::Builder::new()
                .name(format!("ravel-maint-cpu-{n}"))
                .stack_size(MAINTAIN_CPU_STACK_BYTES)
                .spawn(move || Self::work(&queue, ready));
            if let Err(error) = spawned {
                tracing::warn!(%error, thread = n, "could not start a maintenance CPU pool thread");
            }
        }
        drop(ready);
        // Each started thread reports once and drops its sender.
        let live = readied.iter().filter(|low| *low).count();
        if live == 0 {
            tracing::warn!(
                asked,
                "no maintenance CPU pool thread started at low priority; compaction units run \
                 on their core share alone"
            );
            return None;
        }
        tracing::info!(
            threads = live,
            asked,
            nice = MAINTAIN_CPU_NICE,
            "maintenance CPU pool started"
        );
        Some(Arc::new(MaintainCpuPool {
            jobs,
            threads: live,
        }))
    }

    fn work(queue: &Mutex<mpsc::Receiver<PoolJob>>, ready: mpsc::Sender<bool>) {
        let lowered = lower_thread_priority();
        let _ = ready.send(lowered.is_ok());
        drop(ready);
        if let Err(error) = lowered {
            tracing::warn!(%error, "a maintenance CPU pool thread could not lower its priority");
            return;
        }
        loop {
            let job = queue.lock().unwrap_or_else(PoisonError::into_inner).recv();
            match job {
                Ok(job) => job(),
                // The pool was dropped.
                Err(mpsc::RecvError) => return,
            }
        }
    }

    /// The threads that take jobs.
    #[cfg(test)]
    pub(crate) fn threads(&self) -> usize {
        self.threads
    }

    /// Run `step` on one of the pool's threads, logging to the caller's
    /// tracing dispatcher. A caller that stops waiting leaves the step to
    /// run to its end.
    pub(crate) async fn run_joined<R, F>(&self, step: F) -> Result<R, PoolJobError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let (done, joined) = tokio::sync::oneshot::channel();
        let job: PoolJob = Box::new(move || {
            let ran = std::panic::catch_unwind(AssertUnwindSafe(|| {
                tracing::dispatcher::with_default(&dispatch, step)
            }));
            let _ = done.send(ran);
        });
        if self.jobs.send(job).is_err() {
            return Err(PoolJobError::Gone);
        }
        match joined.await {
            Ok(Ok(ran)) => Ok(ran),
            Ok(Err(payload)) => Err(PoolJobError::Panic(payload)),
            Err(_) => Err(PoolJobError::Gone),
        }
    }
}

/// Why a step run under a permit returned nothing.
#[derive(Debug)]
pub(crate) enum UnitCpuJoinError {
    /// tokio's blocking pool's join error, for a step under a share permit.
    Task(tokio::task::JoinError),
    /// The [`MaintainCpuPool`]'s, for a step under an idle permit.
    Pool(PoolJobError),
}

impl UnitCpuJoinError {
    /// Whether the step panicked.
    #[cfg(test)]
    pub(crate) fn is_panic(&self) -> bool {
        match self {
            UnitCpuJoinError::Task(e) => e.is_panic(),
            UnitCpuJoinError::Pool(e) => matches!(e, PoolJobError::Panic(_)),
        }
    }

    /// The step's panic payload, or this error when it did not panic.
    pub(crate) fn try_into_panic(self) -> Result<Box<dyn Any + Send + 'static>, Self> {
        match self {
            UnitCpuJoinError::Task(e) => e.try_into_panic().map_err(UnitCpuJoinError::Task),
            UnitCpuJoinError::Pool(PoolJobError::Panic(payload)) => Ok(payload),
            UnitCpuJoinError::Pool(PoolJobError::Gone) => {
                Err(UnitCpuJoinError::Pool(PoolJobError::Gone))
            }
        }
    }
}

impl std::fmt::Display for UnitCpuJoinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UnitCpuJoinError::Task(e) => e.fmt(f),
            UnitCpuJoinError::Pool(PoolJobError::Gone) => {
                f.write_str("the maintenance CPU pool dropped the step")
            }
            UnitCpuJoinError::Pool(PoolJobError::Panic(payload)) => {
                let message = payload
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
                match message {
                    Some(message) => {
                        write!(f, "step panicked on the maintenance CPU pool: {message}")
                    }
                    None => f.write_str("step panicked on the maintenance CPU pool"),
                }
            }
        }
    }
}

/// Why a budgeted step produced no result.
#[derive(Debug, thiserror::Error)]
pub(crate) enum UnitCpuError {
    /// The budget's semaphore was closed. Nothing closes it.
    #[error("unit CPU budget is closed")]
    Closed,
    /// The pool the step ran on dropped it before it ran: tokio's blocking
    /// pool while the runtime shuts down, or a [`MaintainCpuPool`] with no
    /// thread left.
    #[error("unit CPU step task: {0}")]
    Task(UnitCpuJoinError),
}

/// Which of a budget's permits a step holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tier {
    /// One of the share's: the step runs at the priority of the pool it
    /// runs on.
    Share,
    /// One of the idle cores': the step runs on the [`MaintainCpuPool`].
    Idle,
}

#[derive(Debug, Default)]
struct Counters {
    running: AtomicU64,
    peak_running: AtomicU64,
    wait_ns: AtomicU64,
    busy_ns: AtomicU64,
    idle_running: AtomicU64,
    idle_peak_running: AtomicU64,
    idle_busy_ns: AtomicU64,
    #[cfg(test)]
    granted: AtomicU64,
    /// Encodes and read-backs that ran under an idle permit, so without the
    /// read gate.
    #[cfg(test)]
    off_gate: AtomicU64,
}

impl Counters {
    fn running(&self, tier: Tier) -> (&AtomicU64, &AtomicU64) {
        match tier {
            Tier::Share => (&self.running, &self.peak_running),
            Tier::Idle => (&self.idle_running, &self.idle_peak_running),
        }
    }

    fn busy_ns(&self, tier: Tier) -> &AtomicU64 {
        match tier {
            Tier::Share => &self.busy_ns,
            Tier::Idle => &self.idle_busy_ns,
        }
    }
}

#[derive(Default)]
struct ProcessState {
    /// Each budget's share permits and their semaphore, until the budget
    /// and the last permit taken from it are gone.
    shares: Vec<(usize, Weak<Semaphore>)>,
    /// Idle permits held, over every budget.
    idle_running: usize,
    #[cfg(test)]
    peak_running: usize,
    #[cfg(test)]
    idle_peak_running: usize,
    #[cfg(test)]
    idle_start_peak: usize,
}

impl ProcessState {
    /// Share permits held, over every budget. A permit given back while a
    /// caller of its budget waits is handed to that caller by the semaphore
    /// and stays counted, so the count does not dip between the two steps.
    fn share_running(&mut self) -> usize {
        let mut held = 0usize;
        self.shares
            .retain(|(cores, semaphore)| match semaphore.upgrade() {
                Some(semaphore) => {
                    held += cores.saturating_sub(semaphore.available_permits());
                    true
                }
                None => false,
            });
        held
    }
}

/// The permits held under every unit's budget in one process, which is what
/// bounds the idle tier (issue #3853): [`Self::idle_slot`] hands out an idle
/// permit only while the share permits held and the idle permits held, over
/// every budget built on this, are fewer than the asking unit's usable
/// cores. It does not bound the share tier.
#[derive(Default)]
pub(crate) struct ProcessCpu {
    state: Mutex<ProcessState>,
    /// Wakes the callers waiting in [`Self::idle_slot`] when a permit of
    /// either tier is given back.
    freed: Notify,
}

static PROCESS_CPU: OnceLock<Arc<ProcessCpu>> = OnceLock::new();

#[cfg(test)]
thread_local! {
    /// What [`ProcessCpu::process`] returns on this thread in place of the
    /// process's own, so a test's count holds only its own units.
    static PROCESS_CPU_OVERRIDE: std::cell::RefCell<Option<Arc<ProcessCpu>>> =
        const { std::cell::RefCell::new(None) };
}

/// What a [`ProcessCpu`] holds and has held.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProcessCpuSnapshot {
    /// Permits of either tier held right now.
    pub(crate) running: usize,
    /// Idle permits held right now.
    pub(crate) idle_running: usize,
    /// The most permits of either tier held at once, read as each permit
    /// was handed out.
    pub(crate) peak_running: usize,
    /// The most idle permits held at once.
    pub(crate) idle_peak_running: usize,
    /// The most permits of either tier held as an idle permit was handed
    /// out, that permit included.
    pub(crate) idle_start_peak: usize,
}

/// Puts the thread's [`ProcessCpu::process`] back when dropped.
#[cfg(test)]
pub(crate) struct ProcessCpuScope(());

#[cfg(test)]
impl Drop for ProcessCpuScope {
    fn drop(&mut self) {
        PROCESS_CPU_OVERRIDE.with(|o| o.borrow_mut().take());
    }
}

impl ProcessCpu {
    /// The one every unit of this process counts on.
    pub(crate) fn process() -> Arc<Self> {
        #[cfg(test)]
        if let Some(own) = PROCESS_CPU_OVERRIDE.with(|o| o.borrow().clone()) {
            return own;
        }
        Arc::clone(PROCESS_CPU.get_or_init(Arc::default))
    }

    /// A fresh one that [`Self::process`] returns on this thread until the
    /// guard drops.
    #[cfg(test)]
    pub(crate) fn scoped() -> (Arc<Self>, ProcessCpuScope) {
        let own = Arc::new(ProcessCpu::default());
        PROCESS_CPU_OVERRIDE.with(|o| *o.borrow_mut() = Some(Arc::clone(&own)));
        (own, ProcessCpuScope(()))
    }

    fn lock(&self) -> MutexGuard<'_, ProcessState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Count the `cores` share permits of `semaphore` from here on.
    fn register(&self, cores: usize, semaphore: &Arc<Semaphore>) {
        let mut state = self.lock();
        state.shares.retain(|(_, known)| known.strong_count() > 0);
        state.shares.push((cores, Arc::downgrade(semaphore)));
    }

    /// An idle permit, when fewer than `usable_cores` permits of either
    /// tier are held.
    fn try_idle_slot(self: &Arc<Self>, usable_cores: usize) -> Option<IdleSlot> {
        let mut state = self.lock();
        let running = state.share_running() + state.idle_running;
        if running >= usable_cores {
            return None;
        }
        state.idle_running += 1;
        #[cfg(test)]
        {
            state.idle_peak_running = state.idle_peak_running.max(state.idle_running);
            state.idle_start_peak = state.idle_start_peak.max(running + 1);
            state.peak_running = state.peak_running.max(running + 1);
        }
        Some(IdleSlot {
            process: Arc::clone(self),
        })
    }

    /// Wait for an idle permit: until fewer than `usable_cores` permits of
    /// either tier are held. A waiter dropped before it holds one takes
    /// none.
    async fn idle_slot(self: &Arc<Self>, usable_cores: usize) -> IdleSlot {
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            // Listening before the count is read, so a permit given back
            // after the read wakes this caller.
            freed.as_mut().enable();
            if let Some(slot) = self.try_idle_slot(usable_cores) {
                return slot;
            }
            freed.await;
        }
    }

    /// Record the permits held now in the peak, for a share permit just
    /// handed out.
    #[cfg(test)]
    fn observe(&self) {
        let mut state = self.lock();
        let running = state.share_running() + state.idle_running;
        state.peak_running = state.peak_running.max(running);
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> ProcessCpuSnapshot {
        let mut state = self.lock();
        ProcessCpuSnapshot {
            running: state.share_running() + state.idle_running,
            idle_running: state.idle_running,
            peak_running: state.peak_running,
            idle_peak_running: state.idle_peak_running,
            idle_start_peak: state.idle_start_peak,
        }
    }
}

/// One idle permit of a [`ProcessCpu`], counted there until it is dropped.
struct IdleSlot {
    process: Arc<ProcessCpu>,
}

impl Drop for IdleSlot {
    fn drop(&mut self) {
        let mut state = self.process.lock();
        state.idle_running = state.idle_running.saturating_sub(1);
    }
}

/// A budget's idle tier: the bound its steps start under and the pool they
/// run on.
struct IdleTier {
    usable_cores: usize,
    pool: Arc<MaintainCpuPool>,
}

/// One unit's CPU budget: `cores` share permits, an idle tier or none, the
/// process's count it is part of, and the counters of what took its
/// permits.
pub(crate) struct UnitCpuBudget {
    cores: usize,
    semaphore: Arc<Semaphore>,
    process: Arc<ProcessCpu>,
    idle: Option<IdleTier>,
    clock: Arc<dyn MonotonicClock>,
    counters: Arc<Counters>,
}

impl std::fmt::Debug for UnitCpuBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitCpuBudget")
            .field("cores", &self.cores)
            .field("idle_cores", &self.idle_cores())
            .field("counters", &self.counters)
            .finish_non_exhaustive()
    }
}

/// A budget's share tier and its waits at one instant.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct UnitCpuSnapshot {
    /// The share permits the budget was built with, 0 for no budget.
    pub(crate) cores: usize,
    /// The most share permits held at once.
    pub(crate) peak_running: u64,
    /// Nanoseconds callers waited for a permit of either tier, over waits
    /// that got one.
    pub(crate) wait_ns: u64,
    /// Nanoseconds steps ran under a share permit, summed over the steps
    /// ([`UnitCpuBusy`]).
    pub(crate) busy_ns: u64,
}

/// A budget's idle tier at one instant, all zero with no idle tier.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct UnitCpuIdleSnapshot {
    /// The most idle permits the budget's steps could hold at once: the
    /// usable cores less the share. Every budget of the process draws on
    /// the same bound ([`ProcessCpu`]), so it is not reserved for this one.
    pub(crate) cores: usize,
    /// The most idle permits this budget's steps held at once.
    pub(crate) peak_running: u64,
    /// Nanoseconds steps ran under an idle permit, summed over the steps.
    pub(crate) busy_ns: u64,
}

/// What a caller of [`UnitCpuBudget::permit`] was handed.
enum Held {
    Share(Result<OwnedSemaphorePermit, tokio::sync::AcquireError>),
    Idle(IdleSlot, Arc<MaintainCpuPool>),
}

impl UnitCpuBudget {
    /// A budget of `cores` share permits (at least 1, at most tokio's
    /// semaphore maximum) and no idle tier, counted on `process` and
    /// measuring with `clock`.
    pub(crate) fn new(
        cores: usize,
        process: Arc<ProcessCpu>,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self {
        let cores = cores.clamp(1, Semaphore::MAX_PERMITS);
        let semaphore = Arc::new(Semaphore::new(cores));
        process.register(cores, &semaphore);
        UnitCpuBudget {
            cores,
            semaphore,
            process,
            idle: None,
            clock,
            counters: Arc::new(Counters::default()),
        }
    }

    /// [`Self::new`], with an idle tier whose steps run on `pool` and start
    /// only while `process` counts fewer than `usable_cores` permits held.
    /// No idle tier when `usable_cores` is not above the share.
    pub(crate) fn with_idle(
        cores: usize,
        usable_cores: usize,
        process: Arc<ProcessCpu>,
        pool: Arc<MaintainCpuPool>,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self {
        let budget = UnitCpuBudget::new(cores, process, clock);
        if usable_cores <= budget.cores {
            return budget;
        }
        UnitCpuBudget {
            idle: Some(IdleTier { usable_cores, pool }),
            ..budget
        }
    }

    /// The most idle permits this budget's steps could hold at once, 0 with
    /// no idle tier.
    fn idle_cores(&self) -> usize {
        self.idle
            .as_ref()
            .map_or(0, |i| i.usable_cores.saturating_sub(self.cores))
    }

    /// Wait for a permit: a share permit when one is free, else an idle
    /// permit when the budget has an idle tier and the process's count
    /// allows one, else whichever of the two comes first. A waiter dropped
    /// before it holds one takes none.
    pub(crate) async fn permit(&self) -> Result<UnitCpuPermit, UnitCpuError> {
        let wait_started = self.clock.now_nanos();
        let share = Arc::clone(&self.semaphore).acquire_owned();
        let held = match &self.idle {
            None => Held::Share(share.await),
            // Polled in this order, so a free share permit is taken before
            // an idle one. The branch not taken is dropped, which gives
            // back a share permit it was handed: a step holds one permit.
            Some(idle) => tokio::select! {
                biased;
                permit = share => Held::Share(permit),
                slot = self.process.idle_slot(idle.usable_cores) => {
                    Held::Idle(slot, Arc::clone(&idle.pool))
                }
            },
        };
        let (share, idle, pool) = match held {
            Held::Share(permit) => {
                let permit = permit.map_err(|_| UnitCpuError::Closed)?;
                (Some(permit), None, None)
            }
            Held::Idle(slot, pool) => (None, Some(slot), Some(pool)),
        };
        let waited = self.clock.now_nanos().saturating_sub(wait_started);
        self.counters.wait_ns.fetch_add(waited, Ordering::Relaxed);
        #[cfg(test)]
        {
            self.counters.granted.fetch_add(1, Ordering::Relaxed);
            if share.is_some() {
                self.process.observe();
            }
        }
        let tier = if pool.is_some() {
            Tier::Idle
        } else {
            Tier::Share
        };
        let (running, peak) = self.counters.running(tier);
        peak.fetch_max(running.fetch_add(1, Ordering::AcqRel) + 1, Ordering::AcqRel);
        Ok(UnitCpuPermit {
            counters: Arc::clone(&self.counters),
            clock: Arc::clone(&self.clock),
            process: Arc::clone(&self.process),
            pool,
            share,
            idle,
        })
    }

    /// Start timing a step under a share permit on the calling thread; the
    /// time to the returned guard's drop is added to the share's busy
    /// figure.
    pub(crate) fn busy(&self) -> UnitCpuBusy {
        UnitCpuBusy::start(&self.counters, &self.clock, Tier::Share)
    }

    /// The idle tier's figures, read once; all zero with no idle tier.
    pub(crate) fn idle_snapshot(&self) -> UnitCpuIdleSnapshot {
        UnitCpuIdleSnapshot {
            cores: self.idle_cores(),
            peak_running: self.counters.idle_peak_running.load(Ordering::Acquire),
            busy_ns: self.counters.idle_busy_ns.load(Ordering::Relaxed),
        }
    }

    /// The share tier's figures and the waits, read once.
    pub(crate) fn snapshot(&self) -> UnitCpuSnapshot {
        UnitCpuSnapshot {
            cores: self.cores,
            peak_running: self.counters.peak_running.load(Ordering::Acquire),
            wait_ns: self.counters.wait_ns.load(Ordering::Relaxed),
            busy_ns: self.counters.busy_ns.load(Ordering::Relaxed),
        }
    }

    /// Share permits no step holds right now.
    #[cfg(test)]
    pub(crate) fn free_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    /// Share permits held right now.
    #[cfg(test)]
    pub(crate) fn running(&self) -> u64 {
        self.counters.running.load(Ordering::Acquire)
    }

    /// The permits of either tier the process could still hand out before
    /// it refuses this budget an idle permit: the usable cores less the
    /// permits held under every budget of the process. 0 with no idle tier.
    #[cfg(test)]
    pub(crate) fn idle_room(&self) -> usize {
        self.idle.as_ref().map_or(0, |i| {
            i.usable_cores
                .saturating_sub(self.process.snapshot().running)
        })
    }

    /// Idle permits held right now.
    #[cfg(test)]
    pub(crate) fn idle_running(&self) -> u64 {
        self.counters.idle_running.load(Ordering::Acquire)
    }

    /// Encodes and read-backs that ran under an idle permit so far.
    #[cfg(test)]
    pub(crate) fn off_gate(&self) -> u64 {
        self.counters.off_gate.load(Ordering::Relaxed)
    }

    /// Permits handed out so far, each to one step.
    #[cfg(test)]
    pub(crate) fn granted(&self) -> u64 {
        self.counters.granted.load(Ordering::Relaxed)
    }
}

/// One held permit of a [`UnitCpuBudget`], of its share or of its idle
/// tier, counted as running on that tier until it is dropped.
pub(crate) struct UnitCpuPermit {
    counters: Arc<Counters>,
    clock: Arc<dyn MonotonicClock>,
    process: Arc<ProcessCpu>,
    /// The pool an idle permit's step runs on; `None` for a share permit.
    pool: Option<Arc<MaintainCpuPool>>,
    /// The permit itself, of one tier, until the drop gives it back.
    share: Option<OwnedSemaphorePermit>,
    idle: Option<IdleSlot>,
}

impl UnitCpuPermit {
    fn tier(&self) -> Tier {
        if self.pool.is_some() {
            Tier::Idle
        } else {
            Tier::Share
        }
    }

    /// Whether this is a permit of the idle tier.
    pub(crate) fn is_idle(&self) -> bool {
        self.tier() == Tier::Idle
    }

    /// Run `step` under this permit, logging to the caller's tracing
    /// dispatcher: on tokio's blocking pool under a share permit, on the
    /// budget's [`MaintainCpuPool`] under an idle one. A panic in `step` is
    /// the error returned. The permit is released when `step` returns or
    /// unwinds.
    pub(crate) async fn run_joined<R, F>(self, step: F) -> Result<R, UnitCpuJoinError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let pool = self.pool.clone();
        let timed = move || {
            // Declared before the timer, so the step's time is recorded
            // before the permit is given back.
            let permit = self;
            let _busy = UnitCpuBusy::start(&permit.counters, &permit.clock, permit.tier());
            step()
        };
        match pool {
            Some(pool) => pool.run_joined(timed).await.map_err(UnitCpuJoinError::Pool),
            None => {
                let dispatch = tracing::dispatcher::get_default(Clone::clone);
                tokio::task::spawn_blocking(move || {
                    tracing::dispatcher::with_default(&dispatch, timed)
                })
                .await
                .map_err(UnitCpuJoinError::Task)
            }
        }
    }

    /// [`Self::run_joined`], with a panic in `step` resumed in the caller.
    pub(crate) async fn run<R, F>(self, step: F) -> Result<R, UnitCpuError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        match self.run_joined(step).await {
            Ok(done) => Ok(done),
            Err(e) => match e.try_into_panic() {
                Ok(payload) => std::panic::resume_unwind(payload),
                Err(e) => Err(UnitCpuError::Task(e)),
            },
        }
    }
}

impl Drop for UnitCpuPermit {
    fn drop(&mut self) {
        // The tier's running count falls before the permit is given back,
        // so before the next waiter can raise it.
        let (running, _) = self.counters.running(self.tier());
        running.fetch_sub(1, Ordering::AcqRel);
        // Given back before the wake, so a caller woken here finds it.
        drop(self.share.take());
        drop(self.idle.take());
        self.process.freed.notify_waiters();
    }
}

/// Times one step from its construction to its drop, unwinds included.
pub(crate) struct UnitCpuBusy {
    counters: Arc<Counters>,
    clock: Arc<dyn MonotonicClock>,
    tier: Tier,
    started_at: u64,
}

impl UnitCpuBusy {
    fn start(counters: &Arc<Counters>, clock: &Arc<dyn MonotonicClock>, tier: Tier) -> Self {
        UnitCpuBusy {
            counters: Arc::clone(counters),
            clock: Arc::clone(clock),
            tier,
            started_at: clock.now_nanos(),
        }
    }
}

impl Drop for UnitCpuBusy {
    fn drop(&mut self) {
        let ran = self.clock.now_nanos().saturating_sub(self.started_at);
        self.counters
            .busy_ns(self.tier)
            .fetch_add(ran, Ordering::Relaxed);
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

    /// A budget of `cores` permits, counted on the process's [`ProcessCpu`],
    /// on the process's monotonic clock.
    pub(crate) fn for_unit(cores: usize) -> Self {
        UnitCpu::budgeted(UnitCpuBudget::new(
            cores,
            ProcessCpu::process(),
            Arc::new(InstantClock::new()),
        ))
    }

    /// [`Self::for_unit`], with an idle tier bounded by the process's
    /// [`ProcessCpu`] at `usable_cores`, whose steps run on the process's
    /// [`MaintainCpuPool`]. The first unit to get here starts that pool
    /// with `usable_cores` threads. No idle tier when `cores` is every
    /// usable core, or when the pool could not start.
    pub(crate) fn for_unit_with_idle(cores: usize, usable_cores: usize) -> Self {
        let clock = Arc::new(InstantClock::new());
        let process = ProcessCpu::process();
        let pool = if usable_cores > cores.max(1) {
            MaintainCpuPool::process(usable_cores)
        } else {
            None
        };
        UnitCpu::budgeted(match pool {
            Some(pool) => UnitCpuBudget::with_idle(cores, usable_cores, process, pool, clock),
            None => UnitCpuBudget::new(cores, process, clock),
        })
    }

    /// `budget`, for a caller that built it.
    pub(crate) fn budgeted(budget: UnitCpuBudget) -> Self {
        UnitCpu {
            budget: Some(Arc::new(budget)),
            #[cfg(test)]
            probe: None,
        }
    }

    /// The budget's share figures and waits, all zero with no budget.
    pub(crate) fn snapshot(&self) -> UnitCpuSnapshot {
        self.budget
            .as_ref()
            .map_or_else(UnitCpuSnapshot::default, |b| b.snapshot())
    }

    /// The budget's idle tier figures, all zero with no budget or no idle
    /// tier.
    pub(crate) fn idle_snapshot(&self) -> UnitCpuIdleSnapshot {
        self.budget
            .as_ref()
            .map_or_else(UnitCpuIdleSnapshot::default, |b| b.idle_snapshot())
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

    /// Run `job`, a part's encode or its read-back, of `bytes` for the read
    /// gate's inline floor. With no budget it is a job of `gate` at the
    /// compaction site, as before the budget existed. Under a share permit
    /// it is the same gate job, with the permit taken before the gate is
    /// asked and given back once the gate has returned. Under an idle permit
    /// it runs on the [`MaintainCpuPool`] and never asks the gate, so a job
    /// waiting for a core at low priority holds no gate permit a query
    /// could use; a panic in it resumes here. `what` names the step in an
    /// error.
    pub(crate) async fn run_gated<R, F>(
        &self,
        gate: &MaintainReadGate,
        bytes: u64,
        what: &'static str,
        job: F,
    ) -> Result<R, MaintainError>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let failed = |e: UnitCpuError| MaintainError::Invariant(format!("{what}: {e}"));
        let Some(permit) = self.permit().await.map_err(failed)? else {
            return gate.run(ReadSite::Compaction, bytes, job).await;
        };
        if permit.is_idle() {
            #[cfg(test)]
            permit.counters.off_gate.fetch_add(1, Ordering::Relaxed);
            return permit.run(job).await.map_err(failed);
        }
        let cpu = self.clone();
        let timed = move || {
            // Started on the thread the job runs on, so the wait at the gate
            // is not in the busy figure.
            let _busy = cpu.busy();
            job()
        };
        let ran = gate.run(ReadSite::Compaction, bytes, timed).await;
        drop(permit);
        ran
    }

    /// Start timing a step under a share permit on the calling thread
    /// ([`UnitCpuBudget::busy`]). `None` with no budget.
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
        let budget = UnitCpuBudget::new(
            cores,
            Arc::new(ProcessCpu::default()),
            Arc::clone(&clock) as Arc<dyn MonotonicClock>,
        );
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

    /// A budget of `cores` share permits, alone on a process of `cores +
    /// idle` usable cores, so with at most `idle` idle permits, on its own
    /// pool of `idle` threads.
    fn tiered(cores: usize, idle: usize) -> (Arc<UnitCpuBudget>, Arc<ManualClock>) {
        let clock = Arc::new(ManualClock::default());
        let pool = MaintainCpuPool::start(idle).expect("pool");
        assert_eq!(pool.threads(), idle);
        let budget = UnitCpuBudget::with_idle(
            cores,
            cores + idle,
            Arc::new(ProcessCpu::default()),
            pool,
            Arc::clone(&clock) as Arc<dyn MonotonicClock>,
        );
        (Arc::new(budget), clock)
    }

    /// What a budget holds right now: share permits running and free, then
    /// idle permits running, then the permits of either tier its process
    /// could still hand out below the usable cores
    /// ([`UnitCpuBudget::idle_room`]). The idle tier has no permits of its
    /// own to count free: with one budget on the process, the room is the
    /// free share permits plus the idle permits it could still take.
    fn held(budget: &UnitCpuBudget) -> (u64, usize, u64, usize) {
        (
            budget.running(),
            budget.free_permits(),
            budget.idle_running(),
            budget.idle_room(),
        )
    }

    /// The nice value of the calling thread.
    #[cfg(target_os = "linux")]
    fn nice() -> i32 {
        rustix::process::getpriority_process(None).expect("getpriority")
    }

    fn thread_name() -> String {
        std::thread::current().name().unwrap_or("").to_string()
    }

    /// On Linux a step under an idle permit runs at nice 19 on a thread
    /// named `ravel-maint-cpu-N`, and steps under a share permit, a tokio
    /// worker and the test's own thread keep the nice value the test
    /// started with. The runtime has one blocking thread, and the share
    /// steps run after the idle step, so a pool that lowered a blocking
    /// thread's priority would hand that thread to them.
    #[cfg(target_os = "linux")]
    #[test]
    fn an_idle_step_runs_at_nice_19_on_a_pool_thread_and_a_share_step_does_not() {
        let started_at = nice();
        assert!(
            started_at < MAINTAIN_CPU_NICE,
            "the test needs to start below nice {MAINTAIN_CPU_NICE}, not at {started_at}"
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .build()
            .expect("runtime");
        let (budget, _clock) = tiered(1, 2);
        let (idle_step, share_steps, worker) = runtime.block_on(async {
            let share = budget.permit().await.expect("share permit");
            let idle = budget.permit().await.expect("idle permit");
            assert!(!share.is_idle() && idle.is_idle());
            let idle_step = idle.run(|| (nice(), thread_name())).await.expect("idle");
            let mut share_steps = vec![share.run(|| (nice(), thread_name())).await.expect("share")];
            for _ in 0..3 {
                let again = budget.permit().await.expect("share permit");
                assert!(!again.is_idle());
                share_steps.push(again.run(|| (nice(), thread_name())).await.expect("share"));
            }
            let worker = tokio::spawn(async { nice() }).await.expect("worker");
            (idle_step, share_steps, worker)
        });
        println!(
            "nice: started at {started_at}, idle step {idle_step:?}, share steps {share_steps:?}, \
             tokio worker {worker}"
        );
        assert_eq!(idle_step.0, 19, "an idle step's nice value");
        for (share_nice, name) in &share_steps {
            assert_eq!(*share_nice, started_at, "a share step's nice value");
            assert!(!name.starts_with("ravel-maint-cpu-"), "{name}");
        }
        assert!(idle_step.1.starts_with("ravel-maint-cpu-"), "{idle_step:?}");
        assert_eq!(worker, started_at, "a tokio worker's nice value");
        assert_eq!(nice(), started_at, "the test thread's nice value");
        assert_eq!(held(&budget), (0, 1, 0, 3));
    }

    /// One budget of 2 on a process of 5 usable cores. A share permit is
    /// taken while one is free, an idle permit only when none is, and with
    /// 5 permits held a waiter gets the first permit given back, of either
    /// tier. No step holds two: the permits held and the room left add up
    /// to 5 at each point. A share permit given back to a waiter stays
    /// counted until the waiter holds it.
    #[tokio::test]
    async fn a_step_takes_an_idle_permit_only_when_no_share_permit_is_free() {
        let (budget, _clock) = tiered(2, 3);
        assert_eq!(held(&budget), (0, 2, 0, 5));
        let mut share = Vec::new();
        for taken in 1..=2u64 {
            let permit = budget.permit().await.expect("permit");
            assert!(!permit.is_idle(), "permit {taken} is the share's");
            share.push(permit);
            assert_eq!(
                held(&budget),
                (taken, 2 - taken as usize, 0, 5 - taken as usize)
            );
        }
        let mut idle = Vec::new();
        for taken in 1..=3u64 {
            let permit = budget.permit().await.expect("permit");
            assert!(permit.is_idle(), "permit {} is an idle one", 2 + taken);
            idle.push(permit);
            assert_eq!(held(&budget), (2, 0, taken, 3 - taken as usize));
        }

        // Both tiers held: the sixth caller waits, and gets the idle permit
        // that is given back first.
        {
            let waiter = budget.permit();
            tokio::pin!(waiter);
            assert!(futures::poll!(waiter.as_mut()).is_pending());
            drop(idle.pop());
            assert_eq!(held(&budget).2, 2);
            let got = waiter.await.expect("permit");
            assert!(got.is_idle());
            assert_eq!(held(&budget), (2, 0, 3, 0));
            idle.push(got);
        }
        // And the share permit when that is the one given back.
        {
            let waiter = budget.permit();
            tokio::pin!(waiter);
            assert!(futures::poll!(waiter.as_mut()).is_pending());
            drop(share.pop());
            // Handed to the waiter, which has not run yet: no share permit
            // is free and the process has no room for another idle step.
            assert_eq!(held(&budget), (1, 0, 3, 0));
            let got = waiter.await.expect("permit");
            assert!(!got.is_idle());
            assert_eq!(held(&budget), (2, 0, 3, 0));
            share.push(got);
        }
        // A free share permit is taken before a free idle one.
        drop(idle.pop());
        drop(share.pop());
        assert_eq!(held(&budget), (1, 1, 2, 2));
        let next = budget.permit().await.expect("permit");
        assert!(!next.is_idle());
        assert_eq!(held(&budget), (2, 0, 2, 1));
        drop(next);

        drop(share);
        drop(idle);
        assert_eq!(held(&budget), (0, 2, 0, 5));
        assert_eq!(budget.granted(), 8);
        assert_eq!(
            (
                budget.snapshot().peak_running,
                budget.idle_snapshot().peak_running
            ),
            (2, 3)
        );
    }

    /// Two steps on a budget of one share core and one idle core: the first
    /// runs under the share permit from 10 to 110, the second asks at 25,
    /// takes the idle permit with no wait and runs on the pool from 25 to
    /// 70. The share's busy time is 100, the idle tier's 45, and nothing
    /// waited.
    #[tokio::test]
    async fn busy_time_is_counted_on_the_tier_a_step_ran_under() {
        let (budget, clock) = tiered(1, 1);
        assert_eq!(
            budget.idle_snapshot(),
            UnitCpuIdleSnapshot {
                cores: 1,
                peak_running: 0,
                busy_ns: 0,
            }
        );
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        clock.set(10);
        let first = {
            let budget = Arc::clone(&budget);
            tokio::spawn(async move {
                let permit = budget.permit().await.expect("permit");
                assert!(!permit.is_idle());
                permit
                    .run(move || {
                        entered_tx.send(()).expect("entered");
                        release_rx.recv().expect("release");
                    })
                    .await
            })
        };
        entered_rx.await.expect("the first step entered");

        clock.set(25);
        let second = budget.permit().await.expect("idle permit");
        assert!(second.is_idle());
        assert_eq!(held(&budget), (1, 0, 1, 0));
        let stepped = Arc::clone(&clock);
        second.run(move || stepped.set(70)).await.expect("second");
        assert_eq!(
            budget.idle_snapshot(),
            UnitCpuIdleSnapshot {
                cores: 1,
                peak_running: 1,
                busy_ns: 45,
            }
        );
        assert_eq!(budget.snapshot().busy_ns, 0);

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
        assert_eq!(budget.idle_snapshot().busy_ns, 45);
        assert_eq!(held(&budget), (0, 1, 0, 2));
    }

    /// A step that panics under an idle permit resumes its panic in the
    /// task that awaits [`UnitCpuPermit::run`], and
    /// [`UnitCpuPermit::run_joined`] returns it as the error. Either way the
    /// permit is back, and the pool's one thread runs the next step.
    #[tokio::test]
    async fn a_panicking_idle_step_gives_its_permit_back_and_keeps_its_thread() {
        let (budget, _clock) = tiered(1, 1);
        let share = budget.permit().await.expect("share permit");
        let resumed = {
            let budget = Arc::clone(&budget);
            tokio::spawn(async move {
                let permit = budget.permit().await.expect("permit");
                assert!(permit.is_idle());
                permit.run(|| panic!("idle step panic")).await
            })
        };
        let joined = resumed.await.expect_err("the caller's task panicked");
        let payload = joined.into_panic();
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"idle step panic"));
        assert_eq!(held(&budget), (1, 0, 0, 1));

        let permit = budget.permit().await.expect("permit");
        assert!(permit.is_idle());
        let joined = permit
            .run_joined(|| panic!("idle step panic"))
            .await
            .expect_err("an error");
        assert!(joined.is_panic());
        assert_eq!(
            joined.to_string(),
            "step panicked on the maintenance CPU pool: idle step panic"
        );
        assert_eq!(held(&budget), (1, 0, 0, 1));

        let permit = budget.permit().await.expect("permit");
        assert!(permit.is_idle());
        let name = permit.run(thread_name).await.expect("the next step");
        assert_eq!(name, "ravel-maint-cpu-0");
        drop(share);
        assert_eq!(held(&budget), (0, 1, 0, 2));
        assert_eq!(budget.idle_snapshot().peak_running, 1);
    }

    /// A step under an idle permit logs to the dispatcher its caller had.
    #[test]
    fn an_idle_step_logs_to_its_callers_dispatcher() {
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
                let (budget, _clock) = tiered(1, 1);
                let _share = budget.permit().await.expect("share permit");
                let permit = budget.permit().await.expect("permit");
                assert!(permit.is_idle());
                permit
                    .run(|| tracing::info!("logged from an idle unit cpu step"))
                    .await
                    .expect("step");
            });
        });
        let text = String::from_utf8(log.0.lock().expect("log lock").clone()).expect("utf8");
        assert!(text.contains("logged from an idle unit cpu step"), "{text}");
    }

    /// A unit whose share is every usable core has no idle tier, and one
    /// with cores above its share reports that many as the most idle
    /// permits it could hold. The process's pool has the usable cores'
    /// threads whatever the share of the unit that started it: here the
    /// first unit to ask has a share of 7 of 8 cores. Every unit this
    /// crate's tests build on the process's pool asks with 8 usable cores.
    #[test]
    fn a_units_idle_cores_are_the_usable_cores_above_its_share() {
        for (share, usable) in [(3, 3), (8, 3), (0, 1)] {
            let cpu = UnitCpu::for_unit_with_idle(share, usable);
            assert_eq!(
                cpu.idle_snapshot(),
                UnitCpuIdleSnapshot::default(),
                "{share} of {usable}"
            );
            assert_eq!(cpu.snapshot().cores, share.max(1), "{share} of {usable}");
        }
        assert_eq!(UnitCpu::off().idle_snapshot().cores, 0);
        assert_eq!(UnitCpu::for_unit(3).idle_snapshot().cores, 0);

        let widened = UnitCpu::for_unit_with_idle(7, 8);
        assert_eq!(widened.idle_snapshot().cores, 1);
        let pool = MaintainCpuPool::process(8).expect("the process pool");
        assert_eq!(pool.threads(), 8);
        let cpu = UnitCpu::for_unit_with_idle(3, 8);
        assert_eq!(cpu.idle_snapshot().cores, 5);
        assert_eq!(cpu.snapshot().cores, 3);
    }

    /// A budget of 2 share permits on `process` at `usable` cores, its idle
    /// steps on `pool`.
    fn unit_on(
        process: &Arc<ProcessCpu>,
        usable: usize,
        pool: &Arc<MaintainCpuPool>,
    ) -> Arc<UnitCpuBudget> {
        Arc::new(UnitCpuBudget::with_idle(
            2,
            usable,
            Arc::clone(process),
            Arc::clone(pool),
            Arc::new(InstantClock::new()),
        ))
    }

    /// A step held inside its body: what releases it and the task that
    /// runs it.
    type HeldStep = (mpsc::Sender<()>, tokio::task::JoinHandle<()>);

    /// Run a step under `permit` that says it is inside, on `entered`, and
    /// then waits there for the returned sender. `cpu`'s probe counts it.
    fn hold_step(
        cpu: &UnitCpu,
        permit: UnitCpuPermit,
        entered: &tokio::sync::mpsc::UnboundedSender<()>,
    ) -> HeldStep {
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let entered = entered.clone();
        let step = cpu.probed(false, move || {
            entered.send(()).expect("entered");
            release_rx.recv().expect("release");
        });
        let task = tokio::spawn(async move { permit.run(step).await.expect("step") });
        (release_tx, task)
    }

    /// Two units of 2 share permits each on one process of 6 usable cores,
    /// every step held inside its body. Each unit's two share steps and one
    /// idle step of each run at once: 6 steps inside, 2 share permits held
    /// per unit and 2 idle permits in all. A fourth step of each unit is
    /// refused while they do, so no seventh enters. When a unit's share
    /// step returns, its permit goes to that unit's waiter and 6 run again.
    /// Over the whole run the process's count peaks at exactly 6, as does a
    /// count taken inside the steps.
    #[tokio::test]
    async fn two_units_of_two_on_six_cores_run_six_steps_at_once_and_never_seven() {
        let process = Arc::new(ProcessCpu::default());
        let pool = MaintainCpuPool::start(4).expect("pool");
        let probe = Arc::new(probe::StepProbe::counting());
        let units: Vec<UnitCpu> = (0..2)
            .map(|_| {
                let budget = UnitCpuBudget::with_idle(
                    2,
                    6,
                    Arc::clone(&process),
                    Arc::clone(&pool),
                    Arc::new(InstantClock::new()),
                );
                UnitCpu::budgeted(budget).with_probe(Arc::clone(&probe))
            })
            .collect();
        let budgets: Vec<&Arc<UnitCpuBudget>> = units
            .iter()
            .map(|cpu| cpu.budget().expect("budget"))
            .collect();
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();

        // Each unit's first two steps take its share, and its third an idle
        // permit: the fifth and the sixth of the process.
        let mut steps: Vec<HeldStep> = Vec::new();
        for round in 0..3 {
            for (unit, cpu) in units.iter().enumerate() {
                let permit = cpu.permit().await.expect("permit").expect("budget");
                assert_eq!(permit.is_idle(), round == 2, "unit {unit}, step {round}");
                steps.push(hold_step(cpu, permit, &entered_tx));
            }
        }
        for _ in 0..6 {
            entered_rx.recv().await.expect("a step entered");
        }
        let at_six = ProcessCpuSnapshot {
            running: 6,
            idle_running: 2,
            peak_running: 6,
            idle_peak_running: 2,
            idle_start_peak: 6,
        };
        assert_eq!(process.snapshot(), at_six);
        for budget in &budgets {
            assert_eq!(held(budget), (2, 0, 1, 0));
        }

        // A fourth step of each unit is refused: 6 are running.
        // A permit handed out here is kept until the check, so a failure
        // reports every permit held at once.
        let mut fourth: Vec<_> = units.iter().map(|cpu| Box::pin(cpu.permit())).collect();
        let mut asked = Vec::new();
        for waiter in &mut fourth {
            asked.push(futures::poll!(waiter.as_mut()));
        }
        assert_eq!(
            asked.iter().map(|p| p.is_ready()).collect::<Vec<_>>(),
            [false, false],
            "a step got a permit with 6 running: {:?}, units {:?}",
            process.snapshot(),
            budgets.iter().map(|b| held(b)).collect::<Vec<_>>()
        );
        drop(asked);
        assert!(entered_rx.try_recv().is_err(), "a seventh step entered");
        assert_eq!(probe.report().peak, 6);

        // Each unit's first share step returns, and its permit goes to the
        // unit's own waiter: 6 run again, 2 of them on the idle tier.
        for (unit, (cpu, waiter)) in units.iter().zip(fourth).enumerate() {
            let (release, task) = steps.remove(0);
            release.send(()).expect("release a share step");
            task.await.expect("join");
            let permit = waiter.await.expect("permit").expect("budget");
            assert!(!permit.is_idle(), "unit {unit}'s waiter takes its share");
            steps.push(hold_step(cpu, permit, &entered_tx));
            entered_rx.recv().await.expect("the waiter's step entered");
            assert_eq!(process.snapshot(), at_six, "unit {unit}");
        }

        for (release, task) in steps {
            release.send(()).expect("release");
            task.await.expect("join");
        }
        assert_eq!(
            process.snapshot(),
            ProcessCpuSnapshot {
                running: 0,
                idle_running: 0,
                ..at_six
            }
        );
        let seen = probe.report();
        assert_eq!((seen.peak, seen.entered), (6, 8), "{seen:?}");
        for budget in &budgets {
            assert_eq!(held(budget), (0, 2, 0, 6));
            assert_eq!(
                (
                    budget.snapshot().peak_running,
                    budget.idle_snapshot().peak_running,
                    budget.idle_snapshot().cores,
                    budget.granted()
                ),
                (2, 1, 4, 4)
            );
        }
    }

    /// Four units of 2 share permits each on one process of 8 usable cores,
    /// the default unit concurrency on 8 cores. With every share permit
    /// held, 8 run and every unit's third step is refused, though each unit
    /// reports 6 idle cores. A share permit given back goes to its own
    /// unit's waiter. Once a unit gives one back with no waiter of its own,
    /// 7 run, and the first unit to ask starts one idle step, the eighth;
    /// the next is refused again. No idle step started with 8 running, and
    /// the process's count never passed 8.
    #[tokio::test]
    async fn four_units_of_two_on_eight_cores_start_an_idle_step_only_below_eight() {
        let process = Arc::new(ProcessCpu::default());
        let pool = MaintainCpuPool::start(1).expect("pool");
        let units: Vec<_> = (0..4).map(|_| unit_on(&process, 8, &pool)).collect();
        let mut share = Vec::new();
        for unit in &units {
            assert_eq!(unit.idle_snapshot().cores, 6);
            for _ in 0..2 {
                let permit = unit.permit().await.expect("permit");
                assert!(!permit.is_idle());
                share.push(permit);
            }
        }
        let all_share = ProcessCpuSnapshot {
            running: 8,
            idle_running: 0,
            peak_running: 8,
            idle_peak_running: 0,
            idle_start_peak: 0,
        };
        assert_eq!(process.snapshot(), all_share);

        // A permit handed out here is kept until the check, so a failure
        // reports every permit held at once.
        let mut third: Vec<_> = units.iter().map(|unit| Box::pin(unit.permit())).collect();
        let mut asked = Vec::new();
        for waiter in &mut third {
            asked.push(futures::poll!(waiter.as_mut()));
        }
        assert_eq!(
            asked.iter().map(|p| p.is_ready()).collect::<Vec<_>>(),
            [false; 4],
            "a step got a permit with 8 running: {:?}, units {:?}",
            process.snapshot(),
            units.iter().map(|u| held(u)).collect::<Vec<_>>()
        );
        drop(asked);

        // Unit 0 gives a share permit back, and its own waiter takes it.
        drop(share.remove(0));
        let own = third.remove(0).await.expect("permit");
        assert!(!own.is_idle());
        for waiter in &mut third {
            assert!(futures::poll!(waiter.as_mut()).is_pending());
        }
        assert_eq!(process.snapshot(), all_share);

        // Unit 0 gives back its other one, which nobody of unit 0 waits
        // for: 7 run, and unit 1's waiter starts the eighth on the idle
        // tier. Units 2 and 3 are refused.
        drop(share.remove(0));
        assert_eq!(process.snapshot().running, 7);
        let idle = third.remove(0).await.expect("permit");
        assert!(idle.is_idle());
        for waiter in &mut third {
            assert!(futures::poll!(waiter.as_mut()).is_pending());
        }
        let one_idle = ProcessCpuSnapshot {
            idle_running: 1,
            idle_peak_running: 1,
            idle_start_peak: 8,
            ..all_share
        };
        assert_eq!(process.snapshot(), one_idle);
        assert_eq!(held(&units[1]), (2, 0, 1, 0));

        // The idle step returns, and unit 2's waiter starts the next.
        drop(idle);
        let next = third.remove(0).await.expect("permit");
        assert!(next.is_idle());
        assert!(futures::poll!(third[0].as_mut()).is_pending());
        assert_eq!(process.snapshot(), one_idle);

        drop(third);
        drop((own, next, share));
        assert_eq!(
            process.snapshot(),
            ProcessCpuSnapshot {
                running: 0,
                idle_running: 0,
                ..one_idle
            }
        );
    }

    /// The process bounds the idle tier and not the share tier. Unit a,
    /// alone on 6 usable cores, holds its 2 share permits and 4 idle ones.
    /// Unit b then takes its 2 share permits as it would with no idle tier,
    /// which makes 8, and its third step is refused. No idle permit is
    /// handed out at 7 or at 6: the next one is when 5 are held, and makes
    /// 6. So the count passed the usable cores by b's share alone, and no
    /// idle step started above them.
    #[tokio::test]
    async fn a_share_step_is_not_refused_by_idle_steps_that_started_before_it() {
        let process = Arc::new(ProcessCpu::default());
        let pool = MaintainCpuPool::start(1).expect("pool");
        let (a, b) = (unit_on(&process, 6, &pool), unit_on(&process, 6, &pool));
        let mut a_idle = Vec::new();
        let mut shares = Vec::new();
        for taken in 1..=6 {
            let permit = a.permit().await.expect("permit");
            assert_eq!(permit.is_idle(), taken > 2, "a's permit {taken}");
            if permit.is_idle() {
                a_idle.push(permit);
            } else {
                shares.push(permit);
            }
        }
        assert_eq!(held(&a), (2, 0, 4, 0));
        let a_waiter = a.permit();
        tokio::pin!(a_waiter);
        assert!(futures::poll!(a_waiter.as_mut()).is_pending());

        for taken in 1..=2 {
            let permit = b.permit().await.expect("permit");
            assert!(!permit.is_idle(), "b's permit {taken} is its share's");
            shares.push(permit);
        }
        let above = ProcessCpuSnapshot {
            running: 8,
            idle_running: 4,
            peak_running: 8,
            idle_peak_running: 4,
            idle_start_peak: 6,
        };
        assert_eq!(process.snapshot(), above);
        let b_waiter = b.permit();
        tokio::pin!(b_waiter);
        assert!(futures::poll!(b_waiter.as_mut()).is_pending());

        // Two idle steps return: 7 held, then 6, and neither waiter gets
        // an idle permit.
        for left in [7, 6] {
            drop(a_idle.pop());
            assert_eq!(process.snapshot().running, left);
            assert!(futures::poll!(a_waiter.as_mut()).is_pending(), "{left}");
            assert!(futures::poll!(b_waiter.as_mut()).is_pending(), "{left}");
        }
        // A third returns: 5 held, and the first waiter to ask makes 6.
        drop(a_idle.pop());
        assert_eq!(process.snapshot().running, 5);
        let got = a_waiter.await.expect("permit");
        assert!(got.is_idle());
        assert!(futures::poll!(b_waiter.as_mut()).is_pending());
        assert_eq!(
            process.snapshot(),
            ProcessCpuSnapshot {
                running: 6,
                idle_running: 2,
                ..above
            }
        );
    }

    /// A pool asked for no threads starts one, which runs its jobs.
    #[tokio::test]
    async fn a_pool_has_at_least_one_thread() {
        let pool = MaintainCpuPool::start(0).expect("pool");
        assert_eq!(pool.threads(), 1);
        let name = pool.run_joined(thread_name).await.expect("job");
        assert_eq!(name, "ravel-maint-cpu-0");
    }
}
