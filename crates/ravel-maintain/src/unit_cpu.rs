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
//! well, the budget has a second tier of idle permits, the usable cores less
//! the share. A step that asks while a share permit is free takes it and
//! runs as above. One that finds none free takes an idle permit when one is
//! free, and otherwise waits for the first permit of either tier. A step
//! holds one permit, of one tier. Under an idle permit it runs on the
//! process's [`MaintainCpuPool`], whose threads set themselves to nice
//! [`MAINTAIN_CPU_NICE`] on Linux, and a part encode or read-back
//! ([`UnitCpu::run_gated`]) runs there without the read gate.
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
use std::sync::{Arc, Mutex, OnceLock, PoisonError, mpsc};

use ravel_cpu_gate::{InstantClock, MonotonicClock, ReadSite};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::error::MaintainError;
use crate::read_gate::MaintainReadGate;

/// The nice value a [`MaintainCpuPool`] thread sets itself to on Linux, the
/// lowest priority an unprivileged thread can take.
pub(crate) const MAINTAIN_CPU_NICE: i32 = 19;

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
    /// The process's pool, started with `threads` threads (at least 1) by
    /// the first call and returned as started by every later one, whatever
    /// its `threads`. `None` when the first call could start no thread at
    /// low priority.
    pub(crate) fn process(threads: usize) -> Option<Arc<Self>> {
        PROCESS_POOL.get_or_init(|| Self::start(threads)).clone()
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
                "no maintenance CPU pool thread started at low priority; compaction units run                  on their core share alone"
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

/// A budget's idle tier: its permits and the pool their steps run on.
struct IdleTier {
    cores: usize,
    semaphore: Arc<Semaphore>,
    pool: Arc<MaintainCpuPool>,
}

/// One unit's CPU budget: `cores` share permits, an idle tier or none, and
/// the counters of what took them.
pub(crate) struct UnitCpuBudget {
    cores: usize,
    semaphore: Arc<Semaphore>,
    idle: Option<IdleTier>,
    clock: Arc<dyn MonotonicClock>,
    counters: Arc<Counters>,
}

impl std::fmt::Debug for UnitCpuBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitCpuBudget")
            .field("cores", &self.cores)
            .field("idle_cores", &self.idle.as_ref().map_or(0, |i| i.cores))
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
    /// The idle permits the budget was built with.
    pub(crate) cores: usize,
    /// The most idle permits held at once.
    pub(crate) peak_running: u64,
    /// Nanoseconds steps ran under an idle permit, summed over the steps.
    pub(crate) busy_ns: u64,
}

impl UnitCpuBudget {
    /// A budget of `cores` share permits (at least 1, at most tokio's
    /// semaphore maximum) and no idle tier, measuring with `clock`.
    pub(crate) fn new(cores: usize, clock: Arc<dyn MonotonicClock>) -> Self {
        let cores = cores.clamp(1, Semaphore::MAX_PERMITS);
        UnitCpuBudget {
            cores,
            semaphore: Arc::new(Semaphore::new(cores)),
            idle: None,
            clock,
            counters: Arc::new(Counters::default()),
        }
    }

    /// [`Self::new`], with an idle tier of `idle_cores` permits (at least 1,
    /// at most `pool`'s threads) whose steps run on `pool`.
    pub(crate) fn with_idle(
        cores: usize,
        idle_cores: usize,
        pool: Arc<MaintainCpuPool>,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self {
        let idle_cores = idle_cores.clamp(1, pool.threads().clamp(1, Semaphore::MAX_PERMITS));
        UnitCpuBudget {
            idle: Some(IdleTier {
                cores: idle_cores,
                semaphore: Arc::new(Semaphore::new(idle_cores)),
                pool,
            }),
            ..UnitCpuBudget::new(cores, clock)
        }
    }

    /// Wait for a permit: a share permit when one is free, else an idle
    /// permit when the budget has an idle tier and one is free, else the
    /// first of either tier to come free. A waiter dropped before it holds
    /// one takes none.
    pub(crate) async fn permit(&self) -> Result<UnitCpuPermit, UnitCpuError> {
        let wait_started = self.clock.now_nanos();
        let share = Arc::clone(&self.semaphore).acquire_owned();
        let (permit, pool) = match &self.idle {
            None => (share.await, None),
            // Polled in this order, so a free share permit is taken before a
            // free idle one. The branch not taken is dropped, which gives
            // back a permit it was handed: a step holds one permit.
            Some(idle) => tokio::select! {
                biased;
                permit = share => (permit, None),
                permit = Arc::clone(&idle.semaphore).acquire_owned() => {
                    (permit, Some(Arc::clone(&idle.pool)))
                }
            },
        };
        let permit = permit.map_err(|_| UnitCpuError::Closed)?;
        let waited = self.clock.now_nanos().saturating_sub(wait_started);
        self.counters.wait_ns.fetch_add(waited, Ordering::Relaxed);
        #[cfg(test)]
        self.counters.granted.fetch_add(1, Ordering::Relaxed);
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
            pool,
            _permit: permit,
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
            cores: self.idle.as_ref().map_or(0, |i| i.cores),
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

    /// Idle permits no step holds right now.
    #[cfg(test)]
    pub(crate) fn free_idle_permits(&self) -> usize {
        self.idle
            .as_ref()
            .map_or(0, |i| i.semaphore.available_permits())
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
    /// The pool an idle permit's step runs on; `None` for a share permit.
    pool: Option<Arc<MaintainCpuPool>>,
    _permit: OwnedSemaphorePermit,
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
        // The semaphore permit is a field, so it is given back after this
        // body: the tier's running count falls before the next waiter can
        // raise it.
        let (running, _) = self.counters.running(self.tier());
        running.fetch_sub(1, Ordering::AcqRel);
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

    /// A budget of `cores` permits on the process's monotonic clock.
    pub(crate) fn for_unit(cores: usize) -> Self {
        UnitCpu::budgeted(UnitCpuBudget::new(cores, Arc::new(InstantClock::new())))
    }

    /// [`Self::for_unit`], with an idle tier of `usable_cores` less `cores`
    /// permits on the process's [`MaintainCpuPool`], which the first unit to
    /// get here starts with that many threads. A later unit's idle permits
    /// are at most the threads the pool has. No idle tier when `cores` is
    /// every usable core, or when the pool could not start.
    pub(crate) fn for_unit_with_idle(cores: usize, usable_cores: usize) -> Self {
        let clock = Arc::new(InstantClock::new());
        let idle_cores = usable_cores.saturating_sub(cores.max(1));
        let pool = if idle_cores == 0 {
            None
        } else {
            MaintainCpuPool::process(idle_cores)
        };
        UnitCpu::budgeted(match pool {
            Some(pool) => UnitCpuBudget::with_idle(cores, idle_cores, pool, clock),
            None => UnitCpuBudget::new(cores, clock),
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

    /// A budget of `cores` share permits and `idle` idle permits on its own
    /// pool of `idle` threads.
    fn tiered(cores: usize, idle: usize) -> (Arc<UnitCpuBudget>, Arc<ManualClock>) {
        let clock = Arc::new(ManualClock::default());
        let pool = MaintainCpuPool::start(idle).expect("pool");
        assert_eq!(pool.threads(), idle);
        let budget = UnitCpuBudget::with_idle(
            cores,
            idle,
            pool,
            Arc::clone(&clock) as Arc<dyn MonotonicClock>,
        );
        (Arc::new(budget), clock)
    }

    /// What a budget holds right now: share permits running and free, then
    /// idle permits running and free.
    fn held(budget: &UnitCpuBudget) -> (u64, usize, u64, usize) {
        (
            budget.running(),
            budget.free_permits(),
            budget.idle_running(),
            budget.free_idle_permits(),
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
        assert_eq!(held(&budget), (0, 1, 0, 2));
    }

    /// A share permit is taken while one is free, an idle permit only when
    /// none is, and with both tiers held a waiter gets the first permit
    /// given back, of either tier. No step holds two: every permit not
    /// handed out is free, at each point.
    #[tokio::test]
    async fn a_step_takes_an_idle_permit_only_when_no_share_permit_is_free() {
        let (budget, _clock) = tiered(2, 3);
        assert_eq!(held(&budget), (0, 2, 0, 3));
        let mut share = Vec::new();
        for taken in 1..=2u64 {
            let permit = budget.permit().await.expect("permit");
            assert!(!permit.is_idle(), "permit {taken} is the share's");
            share.push(permit);
            assert_eq!(held(&budget), (taken, 2 - taken as usize, 0, 3));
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
            let got = waiter.await.expect("permit");
            assert!(!got.is_idle());
            assert_eq!(held(&budget), (2, 0, 3, 0));
            share.push(got);
        }
        // A free share permit is taken before a free idle one.
        drop(idle.pop());
        drop(share.pop());
        assert_eq!(held(&budget), (1, 1, 2, 1));
        let next = budget.permit().await.expect("permit");
        assert!(!next.is_idle());
        assert_eq!(held(&budget), (2, 0, 2, 1));
        drop(next);

        drop(share);
        drop(idle);
        assert_eq!(held(&budget), (0, 2, 0, 3));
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
        assert_eq!(held(&budget), (0, 1, 0, 1));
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
        assert_eq!(held(&budget), (0, 1, 0, 1));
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
    /// with cores above its share has that many idle permits, or the
    /// process pool's threads when those are fewer.
    #[test]
    fn a_units_idle_permits_are_the_usable_cores_above_its_share() {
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

        let cpu = UnitCpu::for_unit_with_idle(3, 8);
        let pool = MaintainCpuPool::process(5).expect("the process pool");
        assert!((1..=5).contains(&cpu.idle_snapshot().cores), "{cpu:?}");
        assert_eq!(cpu.idle_snapshot().cores, pool.threads().min(5));
        assert_eq!(cpu.snapshot().cores, 3);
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
