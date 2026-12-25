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
//! The unit's merge plan comes before the route. When it is large enough to
//! leave the unit's task it builds a budget of its own in the same mode, and
//! has given every permit back by the time the route builds the budget above
//! (issue #5418).
//!
//! With [`crate::config::CompactorConfig::rlog_unit_cpu_idle_cores`] on as
//! well, the budget has a second, idle tier, which has no permits of its
//! own: it is bounded by the process, on two counts (issue #5202). A
//! [`ProcessCpu`] counts the permits held under every budget of the
//! process, of either tier, and asks its [`CpuSource`] for the idle CPU it
//! measured. It hands out an idle permit only while both allow one: the
//! permits held are fewer than the usable cores, and the measured idle CPU
//! is at least one core more than the idle permits already held, over every
//! budget (`ProcessCpu::try_idle_slot`; the tests
//! `no_idle_permit_while_the_cpu_source_reports_the_cores_busy` and
//! `idle_permits_stop_at_the_measured_idle_capacity_not_at_the_usable_cores_less_the_share`).
//! The measured figure first loses one core for each share step more
//! running now than when its window began, since the figure counts a step
//! that started inside the window for at most part of it. Share steps are
//! counted from their first instruction on the thread they run on to their
//! return, not from when their permit was handed out, so a permit waiting
//! at the read gate or in the blocking pool's queue counts once its step
//! starts, and steps that return and are replaced inside the window add
//! nothing (`share_steps_started_since_the_window_began_count_against_the_measured_idle_cpu`,
//! `share_steps_replaced_inside_the_window_take_no_core_off_the_measured_idle_cpu`,
//! `a_share_permit_handed_out_before_the_window_counts_once_its_step_starts`).
//! The source is asked on every request that finds no share permit of its
//! unit free, not once per unit: the request polls for a free share permit
//! first and asks the source only when there is none
//! (`no_idle_permit_while_the_cpu_source_reports_the_cores_busy` counts the
//! asks, `a_request_granted_a_share_permit_does_not_ask_the_cpu_source`).
//!
//! A step that asks while a share permit of its unit is free takes it and
//! runs as above. One that finds none free takes an idle permit when the
//! process allows one, and otherwise waits for a share permit of its unit
//! or for an idle permit, whichever comes first. Such a waiter asks again
//! when any permit is given back and, since the measured idle CPU can grow
//! with no permit given back, once per [`CPU_WINDOW`]
//! (`a_waiting_step_takes_an_idle_permit_once_the_source_measures_one`).
//! A step holds one permit, of one tier. Under an idle permit it runs on
//! the process's [`MaintainCpuPool`], whose threads set themselves to the
//! idle scheduling policy and nice [`MAINTAIN_CPU_NICE`] on Linux, and a
//! part encode or read-back ([`UnitCpu::run_gated`]) runs there without the
//! read gate.
//!
//! The process's source is `ProcSelfCpu` on Linux and `NoCpuSource`
//! elsewhere, where the idle tier hands out no permit
//! (`a_process_that_cannot_measure_its_cpu_hands_out_no_idle_permit`), and
//! a unit built with the idle tier on gets its share alone, with no pool
//! started (`a_process_that_cannot_measure_its_cpu_builds_no_idle_tier`).
//! `ProcSelfCpu` measures the process, from `/proc/self/stat`, and not the
//! node from `/proc/stat`: the usable cores it is compared against are the
//! process's (`available_parallelism`, which follows the cgroup quota and
//! the affinity mask), and the pool's idle policy and nice 19 order its
//! threads only against threads of the same cgroup, so a node figure would
//! count load the pool does not yield to and cores the process cannot use. It leaves out the
//! CPU the pool's own threads used (`/proc/self/task/<tid>/stat`), so a
//! running idle step counts against the idle tier once, as its permit, and
//! not twice. It measures over a [`CPU_WINDOW`] between two reads: a read
//! more than two windows after the last one starts a new window and gives
//! no figure (`a_read_more_than_two_windows_after_the_last_gives_no_idle_permit`),
//! and until the first window ends there is none either.
//!
//! The idle tier is sized on physical cores, not logical CPUs: its capacity
//! is the physical cores the CPUs of the process's affinity mask sit on
//! (`sched_getaffinity`, and
//! `/sys/devices/system/cpu/cpu<N>/topology/thread_siblings_list` for each),
//! capped by the usable cores, so by the cgroup CPU quota floored to whole
//! cores (at least 1); the measured
//! idle CPU is that capacity less the measured load. A pool step on the
//! SMT sibling of a busy core takes that core's execution units from the
//! thread beside it, which neither nice nor the idle policy can arbitrate,
//! so a sibling of a busy core is not idle capacity. The 8-vCPU, 4-core node of issue #5202 thus
//! has no idle core while ingest uses 4 vCPU (the test
//! `the_proc_source_measures_the_process_less_its_idle_tier_threads_on_physical_cores`
//! pins the arithmetic, and
//! `capacity_is_the_physical_cores_of_the_affinity_mask_capped_by_the_usable_cores`
//! the capacity under a quota and under an affinity mask). With the mask or
//! the topology unreadable the source sizes on the usable cores and logs
//! that once.
//!
//! The share tier is not bounded by the process: a step takes a free share
//! permit of its unit whatever the process's count or the measured CPU is,
//! as it does with the idle tier off. So share permits taken after idle
//! permits were handed out can take the process's count above the usable
//! cores, until those idle steps return; no idle permit is handed out while
//! it is.
//!
//! Counters, on an injected [`MonotonicClock`]: per tier, the most permits
//! held at once and the time steps ran, from a step's first instruction on
//! the thread it runs on to its return or unwind; and the time callers
//! waited for a permit of either tier. Beside each tier's wall time, the
//! on-CPU time of the same steps, from the thread CPU clock of the thread
//! each ran on (`CLOCK_THREAD_CPUTIME_ID`), read inside the wall interval.
//! A step's on-CPU time is thus at most its wall time, up to the skew
//! between the thread CPU clock and the process's monotonic clock, and the
//! gap is the time it was runnable or blocked but off a CPU
//! (`a_step_reports_its_on_cpu_time_beside_its_wall_time`). Off
//! Linux the on-CPU figures are 0, and the first step logs that on-CPU time
//! is unavailable (`thread_cpu_ns`). The wait for a thread of either pool
//! and, for an encode, the wait at the read gate are in no figure.
//!
//! A low-priority budget ([`UnitCpu::low_priority`], which the scatter route
//! builds under [`crate::config::CompactorConfig::rlog_unit_cpu_low_priority`]
//! for a unit held on its CPU share) has no share and no idle tier: it has
//! one permit per usable core, its own, and every permit carries the
//! process's [`MaintainCpuPool`]. So every step it counts runs on that pool,
//! and a part encode or read-back runs there without the read gate, as under
//! an idle permit. It asks no [`CpuSource`] and is counted on no
//! [`ProcessCpu`]
//! (`a_low_priority_budget_grants_every_permit_without_asking_the_cpu_source`).
//! Its figures are the idle tier's: its permits as the idle cores, the most
//! held at once as the idle peak, and its steps' time as the idle busy time;
//! the share figures are 0 and the waits are counted as for any budget. It
//! is built only on a pool whose threads read back nice
//! [`MAINTAIN_CPU_NICE`] or the idle scheduling policy
//! ([`PoolPriority`]), and on Linux only: elsewhere, and when the pool's
//! threads read back neither, the unit gets no budget and the process logs
//! that once. Each pool thread sets the idle policy and then nice 19 on
//! itself, and the pool judges by what the threads read back, not by what
//! the calls returned ([`MaintainCpuPool`]).
//!
//! [`UnitCpu`] is what a route stage carries: a budget or none. With none,
//! every call site runs its step where it ran before the budget existed.

use std::any::Any;
#[cfg(target_os = "linux")]
use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
#[cfg(target_os = "linux")]
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak, mpsc};
use std::time::Duration;

use ravel_cpu_gate::{InstantClock, MonotonicClock, ReadSite};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::error::MaintainError;
use crate::read_gate::MaintainReadGate;
use crate::unit_impact::UnitImpact;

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
/// Each thread is named `ravel-maint-cpu-N` and, on Linux, before it takes a
/// job, sets the idle scheduling policy (`SCHED_IDLE`) on itself through
/// `thread_priority::set_thread_priority_and_policy`, then sets its own nice
/// value to [`MAINTAIN_CPU_NICE`] through
/// `rustix::process::setpriority_process`, which on Linux applies to the
/// calling thread. The order matters: setting the policy resets the nice
/// value to 0, and a refused policy leaves the nice value alone, so the
/// thread ends at nice 19 either way. An unprivileged thread cannot raise
/// its priority again, so the threads are owned by the pool until it is
/// dropped and are never tokio's blocking pool's, which also runs the
/// ingest flush encodes. On a target other than Linux the policy and the
/// nice value are left as they are and the pool runs its jobs at the
/// priority the threads were started with.
///
/// Then each thread reads its nice value and its scheduling policy back
/// from the kernel, and the pool records what they read ([`PoolPriority`]).
/// Whether the policy took is judged by that read-back alone, since the
/// policy call can return an error after it applied the policy. When a
/// thread on Linux reads back another policy the process logs one warning,
/// once, and the pool runs at nice 19.
///
/// The process's pool ([`Self::process`]) is started by the first unit that
/// asks for it: one with an idle tier ([`UnitCpu::for_unit_with_idle`]) or
/// one under a low-priority budget ([`UnitCpu::low_priority`]), each with
/// the usable cores as the thread count. The pool bounds nothing: the
/// permits a job runs under do, those of [`ProcessCpu`] for an idle step
/// and those of its own budget for a low-priority one. A job that holds a
/// permit can still wait here for a thread. Each thread is started with a
/// stack of [`MAINTAIN_CPU_STACK_BYTES`] and blocks on the pool's queue
/// between jobs.
pub(crate) struct MaintainCpuPool {
    jobs: mpsc::Sender<PoolJob>,
    threads: usize,
    priority: PoolPriority,
}

impl std::fmt::Debug for MaintainCpuPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaintainCpuPool")
            .field("threads", &self.threads)
            .field("priority", &self.priority)
            .finish_non_exhaustive()
    }
}

/// The scheduling policy number the kernel reports for `SCHED_IDLE`.
const SCHED_IDLE_POLICY: u32 = 5;

/// What a [`MaintainCpuPool`]'s threads read back from the kernel after
/// they lowered their priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PoolPriority {
    /// Every thread that takes jobs reads back the idle scheduling policy.
    SchedIdle,
    /// Every such thread reads back nice [`MAINTAIN_CPU_NICE`] or the idle
    /// policy, and not every one the idle policy.
    Nice19,
    /// Any other reading, including no thread, and every pool off Linux.
    Unchanged,
}

impl PoolPriority {
    /// The label log lines carry.
    pub(crate) fn label(self) -> &'static str {
        match self {
            PoolPriority::SchedIdle => "sched_idle",
            PoolPriority::Nice19 => "nice19",
            PoolPriority::Unchanged => "none",
        }
    }

    /// Whether the pool's threads run below the default priority.
    pub(crate) fn is_low(self) -> bool {
        self != PoolPriority::Unchanged
    }
}

/// One pool thread's nice value and scheduling policy, as read back; `None`
/// for a value that could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PriorityReading {
    pub(crate) nice: Option<i32>,
    pub(crate) policy: Option<u32>,
}

/// The pool's priority from the readings of the threads that take jobs. A
/// policy that could not be read counts as not idle, so the nice value
/// decides.
pub(crate) fn pool_priority(readings: &[PriorityReading]) -> PoolPriority {
    let idle = |r: &PriorityReading| r.policy == Some(SCHED_IDLE_POLICY);
    if readings.is_empty() {
        PoolPriority::Unchanged
    } else if readings.iter().all(idle) {
        PoolPriority::SchedIdle
    } else if readings
        .iter()
        .all(|r| idle(r) || r.nice == Some(MAINTAIN_CPU_NICE))
    {
        PoolPriority::Nice19
    } else {
        PoolPriority::Unchanged
    }
}

/// The nice value and the scheduling policy of a `/proc` task `stat` file's
/// text: its 19th and 41st fields, counted after the parenthesised command
/// name, which may itself hold spaces and parentheses.
#[cfg(any(target_os = "linux", test))]
fn parse_stat_priority(text: &str) -> Result<(i32, u32), String> {
    let (_, after) = text
        .rsplit_once(')')
        .ok_or_else(|| "stat has no command name".to_string())?;
    // The first field after the name is the 3rd, the state.
    let fields: Vec<&str> = after.split_whitespace().collect();
    let field = |n: usize, name: &str| {
        fields
            .get(n - 3)
            .copied()
            .ok_or_else(|| format!("stat has no {name} field"))
    };
    let nice = field(19, "nice")?
        .parse::<i32>()
        .map_err(|e| format!("stat nice: {e}"))?;
    let policy = field(41, "policy")?
        .parse::<u32>()
        .map_err(|e| format!("stat policy: {e}"))?;
    Ok((nice, policy))
}

/// The calling thread's nice value, from `getpriority`, which on Linux
/// applies to the calling thread, or else from its `stat` file; and its
/// scheduling policy, from `/proc/self/task/<tid>/stat`.
#[cfg(target_os = "linux")]
fn read_thread_priority() -> PriorityReading {
    let tid = rustix::thread::gettid().as_raw_pid();
    let path = PathBuf::from(format!("/proc/self/task/{tid}/stat"));
    let stat = std::fs::read_to_string(&path)
        .map_err(|e| format!("{}: {e}", path.display()))
        .and_then(|text| parse_stat_priority(&text));
    if let Err(error) = &stat {
        tracing::warn!(
            %error,
            "a maintenance CPU pool thread could not read its scheduling policy back"
        );
    }
    let stat = stat.ok();
    PriorityReading {
        nice: rustix::process::getpriority_process(None)
            .ok()
            .or(stat.map(|(nice, _)| nice)),
        policy: stat.map(|(_, policy)| policy),
    }
}

/// Nothing is read back off Linux.
#[cfg(not(target_os = "linux"))]
fn read_thread_priority() -> PriorityReading {
    PriorityReading {
        nice: None,
        policy: None,
    }
}

/// What [`MaintainCpuPool::process_low_priority`] returns on this thread in
/// place of the process's pool, after the same priority check, and how
/// often it was asked.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct LowPriorityPoolSeam {
    pool: Option<Arc<MaintainCpuPool>>,
    asked: AtomicU64,
}

#[cfg(test)]
impl LowPriorityPoolSeam {
    /// The calls of [`MaintainCpuPool::process_low_priority`] so far.
    pub(crate) fn asked(&self) -> u64 {
        self.asked.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
thread_local! {
    static LOW_PRIORITY_POOL_OVERRIDE: std::cell::RefCell<Option<Arc<LowPriorityPoolSeam>>> =
        const { std::cell::RefCell::new(None) };
}

/// Puts the thread's [`MaintainCpuPool::process_low_priority`] back when
/// dropped.
#[cfg(test)]
pub(crate) struct LowPriorityPoolScope(());

#[cfg(test)]
impl Drop for LowPriorityPoolScope {
    fn drop(&mut self) {
        LOW_PRIORITY_POOL_OVERRIDE.with(|o| o.borrow_mut().take());
    }
}

static PROCESS_POOL: OnceLock<Option<Arc<MaintainCpuPool>>> = OnceLock::new();

/// Sets the idle scheduling policy on the calling thread; the error as text.
type IdlePolicySetter = fn() -> Result<(), String>;

/// Sets the idle scheduling policy (`SCHED_IDLE`) on the calling thread.
/// The call also sets the thread's nice value to 0 after the policy, so a
/// pool thread lowers its nice value after this. A refused policy returns
/// before the nice value is touched.
#[cfg(target_os = "linux")]
fn set_idle_policy() -> Result<(), String> {
    thread_priority::set_thread_priority_and_policy(
        thread_priority::thread_native_id(),
        thread_priority::ThreadPriority::Min,
        thread_priority::ThreadSchedulePolicy::Normal(
            thread_priority::NormalThreadSchedulePolicy::Idle,
        ),
    )
    .map_err(|e| e.to_string())
}

/// Off Linux the policy is left as it is.
#[cfg(not(target_os = "linux"))]
fn set_idle_policy() -> Result<(), String> {
    Ok(())
}

/// Leaves the policy as it is: the pools of
/// [`MaintainCpuPool::start_reporting`] never run under the idle policy.
#[cfg(test)]
fn keep_policy() -> Result<(), String> {
    Ok(())
}

/// What a pool thread that lowered its priority reports to [`MaintainCpuPool::launch`].
#[derive(Debug)]
struct ThreadStarted {
    reading: PriorityReading,
    /// The idle policy setter's error, if it returned one.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    policy_error: Option<String>,
}

/// Logs, once per process, that a pool thread read back a policy other than
/// the idle one; `policy_error` is the first such thread's setter error.
#[cfg(target_os = "linux")]
fn warn_idle_policy_refused(policy_error: Option<&str>) {
    static LOGGED: std::sync::Once = std::sync::Once::new();
    LOGGED.call_once(|| {
        tracing::warn!(
            policy_error = policy_error.unwrap_or("none"),
            "a maintenance CPU pool thread could not set the idle scheduling policy; the pool \
             runs at nice 19"
        );
    });
}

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

    /// The process's pool ([`Self::process`], started with `usable_cores`
    /// threads by the first caller) when its threads read back a low
    /// priority ([`PoolPriority::is_low`]), else `None`. Off Linux `None`,
    /// with no thread started. Under test a seam set with
    /// [`Self::scoped_low_priority`] stands in for the process's pool, on
    /// every target, behind the same priority check.
    pub(crate) fn process_low_priority(usable_cores: usize) -> Option<Arc<Self>> {
        #[cfg(test)]
        if let Some(seam) = LOW_PRIORITY_POOL_OVERRIDE.with(|o| o.borrow().clone()) {
            seam.asked.fetch_add(1, Ordering::SeqCst);
            return seam.pool.clone().filter(|pool| pool.priority.is_low());
        }
        #[cfg(target_os = "linux")]
        {
            Self::process(usable_cores).filter(|pool| pool.priority.is_low())
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = usable_cores;
            None
        }
    }

    /// Make [`Self::process_low_priority`] on this thread return `pool`,
    /// after its priority check, in place of the process's pool, until the
    /// guard drops; the seam counts the calls.
    #[cfg(test)]
    pub(crate) fn scoped_low_priority(
        pool: Option<Arc<Self>>,
    ) -> (Arc<LowPriorityPoolSeam>, LowPriorityPoolScope) {
        let seam = Arc::new(LowPriorityPoolSeam {
            pool,
            asked: AtomicU64::new(0),
        });
        LOW_PRIORITY_POOL_OVERRIDE.with(|o| *o.borrow_mut() = Some(Arc::clone(&seam)));
        (seam, LowPriorityPoolScope(()))
    }

    /// What the pool's threads read back when it started.
    pub(crate) fn priority(&self) -> PoolPriority {
        self.priority
    }

    /// A pool of `threads` threads (at least 1). A thread the host refuses
    /// to start, or whose nice value could not be set, takes no job; `None`
    /// when that leaves none. Returns once every started thread has set its
    /// priority and read it back.
    pub(crate) fn start(threads: usize) -> Option<Arc<Self>> {
        Self::start_with_policy_setter(threads, set_idle_policy)
    }

    /// [`Self::start`], with `set_policy` in place of the idle policy
    /// setter. When a thread that takes jobs reads back a policy other than
    /// the idle one, on Linux, the process logs that once.
    fn start_with_policy_setter(threads: usize, set_policy: IdlePolicySetter) -> Option<Arc<Self>> {
        let (pool, started) = Self::launch(threads, set_policy)?;
        #[cfg(target_os = "linux")]
        if let Some(refused) = started
            .iter()
            .find(|t| t.reading.policy != Some(SCHED_IDLE_POLICY))
        {
            warn_idle_policy_refused(refused.policy_error.as_deref());
        }
        #[cfg(not(target_os = "linux"))]
        let _ = started;
        Some(Arc::new(pool))
    }

    /// A pool whose threads leave their scheduling policy as it is and
    /// lower their nice value as under [`Self::start`], recording
    /// `priority` in place of what the threads read back.
    #[cfg(test)]
    pub(crate) fn start_reporting(threads: usize, priority: PoolPriority) -> Option<Arc<Self>> {
        Self::launch(threads, keep_policy)
            .map(|(pool, _)| Arc::new(MaintainCpuPool { priority, ..pool }))
    }

    fn launch(threads: usize, set_policy: IdlePolicySetter) -> Option<(Self, Vec<ThreadStarted>)> {
        let asked = threads.max(1);
        let (jobs, queue) = mpsc::channel::<PoolJob>();
        let queue = Arc::new(Mutex::new(queue));
        let (ready, readied) = mpsc::channel::<Option<ThreadStarted>>();
        for n in 0..asked {
            let queue = Arc::clone(&queue);
            let ready = ready.clone();
            let spawned = std::thread::Builder::new()
                .name(format!("ravel-maint-cpu-{n}"))
                .stack_size(MAINTAIN_CPU_STACK_BYTES)
                .spawn(move || Self::work(&queue, ready, set_policy));
            if let Err(error) = spawned {
                tracing::warn!(%error, thread = n, "could not start a maintenance CPU pool thread");
            }
        }
        drop(ready);
        // Each started thread reports once and drops its sender.
        let started: Vec<ThreadStarted> = readied.iter().flatten().collect();
        let readings: Vec<PriorityReading> = started.iter().map(|t| t.reading).collect();
        let live = readings.len();
        if live == 0 {
            tracing::warn!(
                asked,
                "no maintenance CPU pool thread started at low priority; compaction units run \
                 on their core share alone"
            );
            return None;
        }
        let priority = pool_priority(&readings);
        tracing::info!(
            threads = live,
            asked,
            nice = MAINTAIN_CPU_NICE,
            sched_policy = priority.label(),
            "maintenance CPU pool started"
        );
        Some((
            MaintainCpuPool {
                jobs,
                threads: live,
                priority,
            },
            started,
        ))
    }

    /// The idle policy first and nice 19 after it, since setting the policy
    /// resets the nice value to 0; then the read-back, which alone decides
    /// whether the policy took.
    fn work(
        queue: &Mutex<mpsc::Receiver<PoolJob>>,
        ready: mpsc::Sender<Option<ThreadStarted>>,
        set_policy: IdlePolicySetter,
    ) {
        let policy = set_policy();
        let lowered = lower_thread_priority();
        let _ = ready.send(lowered.as_ref().ok().map(|()| ThreadStarted {
            reading: read_thread_priority(),
            policy_error: policy.err(),
        }));
        drop(ready);
        if let Err(error) = lowered {
            tracing::warn!(%error, "a maintenance CPU pool thread could not lower its priority");
            return;
        }
        #[cfg(target_os = "linux")]
        let _counted = LowPriorityThread::register(LowPriorityThreads::process());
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

/// The calling thread's CPU time in nanoseconds, from its CPU clock
/// (`CLOCK_THREAD_CPUTIME_ID`). Only differences between two reads on one
/// thread mean anything.
#[cfg(target_os = "linux")]
fn thread_cpu_ns() -> Option<u64> {
    let ts = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    let secs = u64::try_from(ts.tv_sec).ok()?;
    let nanos = u64::try_from(ts.tv_nsec).ok()?;
    Some(secs.saturating_mul(1_000_000_000).saturating_add(nanos))
}

/// No thread CPU clock is read off Linux: `None`, and the first call logs
/// that the on-CPU figures are 0.
#[cfg(not(target_os = "linux"))]
fn thread_cpu_ns() -> Option<u64> {
    static LOGGED: std::sync::Once = std::sync::Once::new();
    LOGGED.call_once(|| {
        tracing::warn!(
            "on-CPU time is unavailable on this target; compaction units report \
             cpu_busy_oncpu_ns and cpu_idle_busy_oncpu_ns as 0"
        );
    });
    None
}

/// How long a [`ProcSelfCpu`] measures over, and how often a step waiting
/// for an idle permit asks its process's source again.
pub(crate) const CPU_WINDOW: Duration = Duration::from_millis(250);

/// What a [`CpuSource`] measured over its most recent window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CpuMeasure {
    /// The idle CPU, in thousandths of a core.
    pub(crate) idle_millicores: u64,
    /// The share steps running when the window began, read by the source
    /// as it took the sample that began it. A share step that started since
    /// ran for at most part of the window, so the figure undercounts it.
    pub(crate) share_steps_at_start: u64,
}

/// Where a [`ProcessCpu`] learns how much CPU is idle (issue #5202).
pub(crate) trait CpuSource: Send + Sync {
    /// The idle CPU measured over the source's most recent window on a
    /// process of `usable_cores` usable cores, leaving out the CPU the idle
    /// tier's own threads used. `share_steps` counts the share steps of the
    /// process running now; the source reads it with each sample it takes.
    /// `None` when the source has no measurement, which the idle tier reads
    /// as no idle CPU.
    fn measure(&self, usable_cores: usize, share_steps: &AtomicU64) -> Option<CpuMeasure>;

    /// Whether the source can ever give a measurement. A process whose
    /// source cannot builds no idle tier.
    fn can_measure(&self) -> bool {
        true
    }
}

/// The threads of the process that run at low priority, by
/// thread id: the [`MaintainCpuPool`] threads, which register themselves
/// once their priority is lowered and leave when they exit.
#[cfg(target_os = "linux")]
#[derive(Debug, Default)]
pub(crate) struct LowPriorityThreads {
    tids: Mutex<Vec<i32>>,
}

#[cfg(target_os = "linux")]
static LOW_PRIORITY_THREADS: OnceLock<Arc<LowPriorityThreads>> = OnceLock::new();

#[cfg(target_os = "linux")]
impl LowPriorityThreads {
    /// The process's.
    pub(crate) fn process() -> Arc<Self> {
        Arc::clone(LOW_PRIORITY_THREADS.get_or_init(Arc::default))
    }

    fn lock(&self) -> MutexGuard<'_, Vec<i32>> {
        self.tids.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, tid: i32) {
        self.lock().push(tid);
    }

    fn remove(&self, tid: i32) {
        self.lock().retain(|t| *t != tid);
    }

    fn tids(&self) -> Vec<i32> {
        self.lock().clone()
    }
}

/// The calling thread, counted in a [`LowPriorityThreads`] until dropped.
#[cfg(target_os = "linux")]
struct LowPriorityThread {
    threads: Arc<LowPriorityThreads>,
    tid: i32,
}

#[cfg(target_os = "linux")]
impl LowPriorityThread {
    fn register(threads: Arc<LowPriorityThreads>) -> Self {
        let tid = rustix::thread::gettid().as_raw_nonzero().get();
        threads.add(tid);
        LowPriorityThread { threads, tid }
    }
}

#[cfg(target_os = "linux")]
impl Drop for LowPriorityThread {
    fn drop(&mut self) {
        self.threads.remove(self.tid);
    }
}

/// The source of a process with no way to measure its CPU: it reports no
/// measurement, so the idle tier hands out no permit, and the first ask
/// logs that. A process built on it builds no idle tier
/// ([`CpuSource::can_measure`]), so normally nothing asks.
#[cfg(any(test, not(target_os = "linux")))]
#[derive(Debug, Default)]
pub(crate) struct NoCpuSource {
    logged: AtomicBool,
}

#[cfg(any(test, not(target_os = "linux")))]
impl CpuSource for NoCpuSource {
    fn measure(&self, _usable_cores: usize, _share_steps: &AtomicU64) -> Option<CpuMeasure> {
        if !self.logged.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "the process's CPU cannot be measured on this target; the unit CPU budget's \
                 idle tier hands out no permit"
            );
        }
        None
    }

    fn can_measure(&self) -> bool {
        false
    }
}

/// The CPUs of a kernel CPU list such as `0-3,8-11`, in order.
#[cfg(target_os = "linux")]
fn parse_cpu_list(text: &str) -> Result<Vec<u32>, String> {
    let mut cpus = Vec::new();
    for part in text.trim().split(',').filter(|p| !p.is_empty()) {
        let (first, last) = part.split_once('-').unwrap_or((part, part));
        let parse = |n: &str| {
            n.parse::<u32>()
                .map_err(|e| format!("CPU list {text:?}: {e}"))
        };
        let (first, last) = (parse(first)?, parse(last)?);
        if last < first {
            return Err(format!("CPU list {text:?}: range {part} runs backwards"));
        }
        cpus.extend(first..=last);
    }
    if cpus.is_empty() {
        return Err(format!("CPU list {text:?} is empty"));
    }
    Ok(cpus)
}

/// The physical cores the CPUs `cpus` sit on, under `cpu_root`
/// (`/sys/devices/system/cpu` on a host): one per distinct
/// `thread_siblings_list` among them.
#[cfg(target_os = "linux")]
fn owned_cores(cpu_root: &Path, cpus: &[u32]) -> Result<u64, String> {
    if cpus.is_empty() {
        return Err("the affinity mask holds no CPU".to_string());
    }
    let mut cores = BTreeSet::new();
    for cpu in cpus {
        let siblings = cpu_root
            .join(format!("cpu{cpu}"))
            .join("topology")
            .join("thread_siblings_list");
        let text = std::fs::read_to_string(&siblings)
            .map_err(|e| format!("{}: {e}", siblings.display()))?;
        cores.insert(parse_cpu_list(&text)?);
    }
    Ok(cores.len() as u64)
}

/// The CPUs in the calling thread's affinity mask, which the threads it
/// starts inherit.
#[cfg(target_os = "linux")]
fn affinity_cpus() -> Result<Vec<u32>, String> {
    let set =
        rustix::thread::sched_getaffinity(None).map_err(|e| format!("sched_getaffinity: {e}"))?;
    Ok((0..rustix::thread::CpuSet::MAX_CPU)
        .filter(|cpu| set.is_set(*cpu))
        .filter_map(|cpu| u32::try_from(cpu).ok())
        .collect())
}

#[cfg(test)]
thread_local! {
    /// What [`physical_cores`] reads in place of the host's physical cores:
    /// `Some(None)` for a topology that cannot be read.
    pub(crate) static PHYSICAL_CORES_OVERRIDE: std::cell::Cell<Option<Option<usize>>> =
        const { std::cell::Cell::new(None) };
}

/// The physical cores the CPUs of the process's affinity mask sit on, capped
/// by `usable_cores` (at least 1), as [`ProcSelfCpu`] sizes its capacity.
/// `None` off Linux, or when the mask or the topology cannot be read; the
/// first such call of the process logs it.
pub(crate) fn physical_cores(usable_cores: usize) -> Option<usize> {
    let usable = usable_cores.max(1);
    #[cfg(test)]
    if let Some(owned) = PHYSICAL_CORES_OVERRIDE.with(std::cell::Cell::get) {
        return owned.map(|owned| owned.clamp(1, usable));
    }
    #[cfg(target_os = "linux")]
    let owned =
        affinity_cpus().and_then(|cpus| owned_cores(Path::new("/sys/devices/system/cpu"), &cpus));
    #[cfg(not(target_os = "linux"))]
    let owned: Result<u64, String> = Err("no CPU topology is read on this target".to_string());
    match owned {
        Ok(owned) => Some(
            usize::try_from(owned)
                .unwrap_or(usize::MAX)
                .clamp(1, usable),
        ),
        Err(error) => {
            static LOGGED: std::sync::Once = std::sync::Once::new();
            LOGGED.call_once(|| {
                tracing::warn!(
                    %error,
                    "could not read the physical cores this process owns; a compaction unit on \
                     the low-priority pool sizes its spill workers on its core share"
                );
            });
            None
        }
    }
}

/// The user and system CPU time, in clock ticks, of a `/proc` `stat` file's
/// text: its 14th and 15th fields, counted after the parenthesised command
/// name, which may itself hold spaces and parentheses.
#[cfg(target_os = "linux")]
fn parse_stat_ticks(text: &str) -> Result<u64, String> {
    let (_, after) = text
        .rsplit_once(')')
        .ok_or_else(|| "stat has no command name".to_string())?;
    // The first field after the name is the 3rd, the state.
    let mut fields = after.split_whitespace().skip(14 - 3);
    let mut tick = |name: &str| {
        fields
            .next()
            .ok_or_else(|| format!("stat has no {name} field"))?
            .parse::<u64>()
            .map_err(|e| format!("stat {name}: {e}"))
    };
    let user = tick("utime")?;
    let system = tick("stime")?;
    Ok(user.saturating_add(system))
}

#[cfg(target_os = "linux")]
fn read_stat_ticks(path: &Path) -> Result<u64, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    parse_stat_ticks(&text).map_err(|e| format!("{}: {e}", path.display()))
}

/// One read of the process's CPU and its low-priority threads'.
#[cfg(target_os = "linux")]
#[derive(Debug)]
struct CpuSample {
    at_ns: u64,
    /// The share steps running as the sample was taken.
    share_steps: u64,
    process_ticks: u64,
    /// Each low-priority thread's ticks, by thread id.
    threads: Vec<(i32, u64)>,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Default)]
struct ProcSelfState {
    last: Option<CpuSample>,
    /// The share steps running when the window that ended at `last` began,
    /// and the load over it in thousandths of a core.
    load: Option<(u64, u64)>,
}

/// The Linux [`CpuSource`]: the process's CPU from `<proc_self>/stat`, less
/// its low-priority threads' from `<proc_self>/task/<tid>/stat`, over the
/// window between two reads on `clock` at least `window_ns` and at most
/// twice that apart. A read within the window returns the last window's
/// figure. A read more than two windows after the last one starts a new
/// window and gives no measurement, so no figure averages a long stretch
/// with no ask. A read that fails gives no measurement, and the first
/// failure is logged: a measurement needs two successful reads a window
/// apart. Each read also records the share steps running then, and a
/// measurement carries the count recorded when its window began.
///
/// The capacity the load is taken from is the physical cores the
/// affinity mask's CPUs sit on (`thread_siblings_list` under `cpu_root`),
/// capped by the usable cores; with the mask or the topology unreadable it
/// is the usable cores.
#[cfg(target_os = "linux")]
pub(crate) struct ProcSelfCpu {
    proc_self: PathBuf,
    /// The physical cores the affinity mask's CPUs sit on.
    owned_cores: Option<u64>,
    ticks_per_second: u64,
    threads: Arc<LowPriorityThreads>,
    clock: Arc<dyn MonotonicClock>,
    window_ns: u64,
    state: Mutex<ProcSelfState>,
    warned: AtomicBool,
}

#[cfg(target_os = "linux")]
impl std::fmt::Debug for ProcSelfCpu {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProcSelfCpu")
            .field("proc_self", &self.proc_self)
            .field("owned_cores", &self.owned_cores)
            .finish_non_exhaustive()
    }
}

#[cfg(target_os = "linux")]
impl ProcSelfCpu {
    /// A source over `proc_self`, sized on the physical cores that the
    /// `affinity` CPUs sit on under `cpu_root`, which takes its first read
    /// now, with `share_steps` running, so it has a measurement one window
    /// later.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        proc_self: PathBuf,
        cpu_root: &Path,
        affinity: Result<Vec<u32>, String>,
        ticks_per_second: u64,
        threads: Arc<LowPriorityThreads>,
        clock: Arc<dyn MonotonicClock>,
        window: Duration,
        share_steps: &AtomicU64,
    ) -> Self {
        let owned_cores = match affinity.and_then(|cpus| owned_cores(cpu_root, &cpus)) {
            Ok(cores) => Some(cores),
            Err(error) => {
                tracing::warn!(
                    %error,
                    "could not read the CPUs this process owns; the unit CPU budget's idle tier \
                     is sized on the usable cores"
                );
                None
            }
        };
        let source = ProcSelfCpu {
            proc_self,
            owned_cores,
            ticks_per_second: ticks_per_second.max(1),
            threads,
            clock,
            window_ns: u64::try_from(window.as_nanos()).unwrap_or(u64::MAX),
            state: Mutex::new(ProcSelfState::default()),
            warned: AtomicBool::new(false),
        };
        let first = source.read(source.clock.now_nanos(), share_steps);
        source.lock().last = first;
        source
    }

    /// The process's own, on `clock`, with `share_steps` running.
    fn host(clock: Arc<dyn MonotonicClock>, share_steps: &AtomicU64) -> Self {
        ProcSelfCpu::new(
            PathBuf::from("/proc/self"),
            Path::new("/sys/devices/system/cpu"),
            affinity_cpus(),
            rustix::param::clock_ticks_per_second(),
            LowPriorityThreads::process(),
            clock,
            CPU_WINDOW,
            share_steps,
        )
    }

    fn lock(&self) -> MutexGuard<'_, ProcSelfState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn read(&self, at_ns: u64, share_steps: &AtomicU64) -> Option<CpuSample> {
        let share_steps = share_steps.load(Ordering::SeqCst);
        let sampled = read_stat_ticks(&self.proc_self.join("stat")).map(|process_ticks| {
            let threads = self
                .threads
                .tids()
                .into_iter()
                .filter_map(|tid| {
                    let stat = self
                        .proc_self
                        .join("task")
                        .join(tid.to_string())
                        .join("stat");
                    // A thread that exited since it was listed is left out.
                    read_stat_ticks(&stat).ok().map(|ticks| (tid, ticks))
                })
                .collect();
            CpuSample {
                at_ns,
                share_steps,
                process_ticks,
                threads,
            }
        });
        match sampled {
            Ok(sample) => Some(sample),
            Err(error) => {
                if !self.warned.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        %error,
                        "could not read the process's CPU; the unit CPU budget's idle tier hands \
                         out no permit until two reads a window apart succeed"
                    );
                }
                None
            }
        }
    }

    /// The thousandths of a core the process used between `before` and
    /// `after`, less what its low-priority threads seen in both used.
    fn load_millicores(&self, before: &CpuSample, after: &CpuSample) -> Option<u64> {
        let elapsed_ns = after.at_ns.checked_sub(before.at_ns).filter(|e| *e > 0)?;
        let low: u64 = after
            .threads
            .iter()
            .filter_map(|(tid, ticks)| {
                let (_, was) = before.threads.iter().find(|(t, _)| t == tid)?;
                Some(ticks.saturating_sub(*was))
            })
            .sum();
        let ticks = after
            .process_ticks
            .saturating_sub(before.process_ticks)
            .saturating_sub(low);
        // ticks / ticks_per_second seconds of CPU over elapsed_ns, in
        // thousandths of a core.
        let millicores = u128::from(ticks) * 1_000_000_000_000
            / (u128::from(self.ticks_per_second) * u128::from(elapsed_ns));
        Some(u64::try_from(millicores).unwrap_or(u64::MAX))
    }

    /// The process's capacity, in thousandths of a core: the physical cores
    /// its affinity mask's CPUs sit on, capped by `usable_cores`. The usable
    /// cores are `available_parallelism`, the lower of the mask's CPUs and
    /// the cgroup CPU quota floored to whole cores (at least 1), so the cap
    /// is the quota: a process
    /// owning whole SMT cores counts each once, and one whose quota is below
    /// its physical cores counts the quota, not half of it.
    fn capacity_millicores(&self, usable_cores: usize) -> u64 {
        let usable = usable_cores as u64;
        self.owned_cores
            .map_or(usable, |owned| owned.min(usable))
            .saturating_mul(1000)
    }
}

#[cfg(target_os = "linux")]
impl CpuSource for ProcSelfCpu {
    fn measure(&self, usable_cores: usize, share_steps: &AtomicU64) -> Option<CpuMeasure> {
        let now = self.clock.now_nanos();
        let mut state = self.lock();
        let elapsed = state
            .last
            .as_ref()
            .map(|last| now.saturating_sub(last.at_ns));
        if elapsed.is_none_or(|elapsed| elapsed >= self.window_ns) {
            let stale = elapsed.is_some_and(|elapsed| elapsed > self.window_ns.saturating_mul(2));
            let next = self.read(now, share_steps);
            state.load = match (&state.last, &next) {
                (Some(before), Some(after)) if !stale => self
                    .load_millicores(before, after)
                    .map(|load| (before.share_steps, load)),
                _ => None,
            };
            state.last = next;
        }
        let (share_steps_at_start, load) = state.load?;
        Some(CpuMeasure {
            idle_millicores: self.capacity_millicores(usable_cores).saturating_sub(load),
            share_steps_at_start,
        })
    }
}

/// This host's [`ProcSelfCpu`], built on the first measurement, so a
/// process whose idle tier is off reads no `/proc` or `/sys` file. The
/// first measurement starts the first window and has no figure.
#[cfg(target_os = "linux")]
struct HostCpu {
    clock: Arc<dyn MonotonicClock>,
    source: OnceLock<ProcSelfCpu>,
}

#[cfg(target_os = "linux")]
impl CpuSource for HostCpu {
    fn measure(&self, usable_cores: usize, share_steps: &AtomicU64) -> Option<CpuMeasure> {
        self.source
            .get_or_init(|| ProcSelfCpu::host(Arc::clone(&self.clock), share_steps))
            .measure(usable_cores, share_steps)
    }
}

/// The source of this host's process: [`ProcSelfCpu`] on Linux,
/// [`NoCpuSource`] elsewhere.
fn host_cpu_source() -> Arc<dyn CpuSource> {
    #[cfg(target_os = "linux")]
    {
        Arc::new(HostCpu {
            clock: Arc::new(InstantClock::new()),
            source: OnceLock::new(),
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        Arc::new(NoCpuSource::default())
    }
}

/// A source a test sets, which counts how often it was asked to measure.
/// Until a test begins a window, each measurement's window began with the
/// share steps running as it is asked, so none counts as started since.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct FakeCpuSource {
    /// [`u64::MAX`] for no measurement.
    idle_millicores: AtomicU64,
    /// The share steps running when the window began; [`u64::MAX`] for a
    /// window that begins at each ask.
    share_steps_at_start: AtomicU64,
    asked: AtomicU64,
}

#[cfg(test)]
impl FakeCpuSource {
    /// One reporting `idle_millicores`.
    pub(crate) fn reporting(idle_millicores: u64) -> Arc<Self> {
        Arc::new(FakeCpuSource {
            idle_millicores: AtomicU64::new(idle_millicores),
            share_steps_at_start: AtomicU64::new(u64::MAX),
            asked: AtomicU64::new(0),
        })
    }

    pub(crate) fn set(&self, idle_millicores: u64) {
        self.idle_millicores
            .store(idle_millicores, Ordering::SeqCst);
    }

    /// Its window begins now, with `process`'s share steps running now.
    pub(crate) fn begin_window(&self, process: &ProcessCpu) {
        self.share_steps_at_start
            .store(process.share_steps.load(Ordering::SeqCst), Ordering::SeqCst);
    }

    pub(crate) fn asked(&self) -> u64 {
        self.asked.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
impl CpuSource for FakeCpuSource {
    fn measure(&self, _usable_cores: usize, share_steps: &AtomicU64) -> Option<CpuMeasure> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let idle = self.idle_millicores.load(Ordering::SeqCst);
        let at_start = match self.share_steps_at_start.load(Ordering::SeqCst) {
            u64::MAX => share_steps.load(Ordering::SeqCst),
            at_start => at_start,
        };
        (idle != u64::MAX).then_some(CpuMeasure {
            idle_millicores: idle,
            share_steps_at_start: at_start,
        })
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
    busy_oncpu_ns: AtomicU64,
    idle_running: AtomicU64,
    idle_peak_running: AtomicU64,
    idle_busy_ns: AtomicU64,
    idle_busy_oncpu_ns: AtomicU64,
    #[cfg(test)]
    granted: AtomicU64,
    /// Encodes and read-backs that ran under an idle or a low-priority
    /// permit, so without the read gate.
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

    fn busy_oncpu_ns(&self, tier: Tier) -> &AtomicU64 {
        match tier {
            Tier::Share => &self.busy_oncpu_ns,
            Tier::Idle => &self.idle_busy_oncpu_ns,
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

/// The permits held under every unit's budget in one process and the CPU
/// it measures, which is what bounds the idle tier (issues #3853, #5202):
/// [`Self::idle_slot`] hands out an idle permit only while the share
/// permits held and the idle permits held, over every budget built on
/// this, are fewer than the asking unit's usable cores, and its source
/// measures at least one idle core more than the idle permits held, once a
/// core is taken off the figure for each share step more running now than
/// when the measured window began. It does not bound the share tier.
pub(crate) struct ProcessCpu {
    state: Mutex<ProcessState>,
    /// Share steps running over every budget built on this, each from its
    /// first instruction on the thread it runs on to its return or unwind
    /// ([`UnitCpuBusy`]), not from when its permit was handed out.
    share_steps: AtomicU64,
    /// Wakes the callers waiting in [`Self::idle_slot`] when a permit of
    /// either tier is given back.
    freed: Notify,
    /// The measured idle CPU; `None` only for the counts-only process the
    /// tests that predate the source build ([`Default`]).
    source: Option<Arc<dyn CpuSource>>,
}

/// A process that bounds the idle tier on its permit count alone, as before
/// issue #5202, for the tests written against that count.
#[cfg(test)]
impl Default for ProcessCpu {
    fn default() -> Self {
        ProcessCpu {
            state: Mutex::default(),
            share_steps: AtomicU64::new(0),
            freed: Notify::new(),
            source: None,
        }
    }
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
        Arc::clone(PROCESS_CPU.get_or_init(|| Arc::new(ProcessCpu::with_source(host_cpu_source()))))
    }

    /// One whose idle tier is also bounded by what `source` measures.
    pub(crate) fn with_source(source: Arc<dyn CpuSource>) -> Self {
        ProcessCpu {
            state: Mutex::default(),
            share_steps: AtomicU64::new(0),
            freed: Notify::new(),
            source: Some(source),
        }
    }

    /// One no budget is registered on and no source measures for, which a
    /// low-priority budget's permits notify and nothing reads.
    fn unshared() -> Self {
        ProcessCpu {
            state: Mutex::default(),
            share_steps: AtomicU64::new(0),
            freed: Notify::new(),
            source: None,
        }
    }

    /// [`Self::scoped`], measuring with `source`.
    #[cfg(test)]
    pub(crate) fn scoped_with_source(source: Arc<dyn CpuSource>) -> (Arc<Self>, ProcessCpuScope) {
        let own = Arc::new(ProcessCpu::with_source(source));
        PROCESS_CPU_OVERRIDE.with(|o| *o.borrow_mut() = Some(Arc::clone(&own)));
        (own, ProcessCpuScope(()))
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

    /// Whether an idle permit can ever be handed out: not when the source
    /// can never measure ([`CpuSource::can_measure`]).
    fn can_grant_idle(&self) -> bool {
        self.source.as_ref().is_none_or(|s| s.can_measure())
    }

    /// Share steps running now.
    #[cfg(test)]
    pub(crate) fn share_steps_running(&self) -> u64 {
        self.share_steps.load(Ordering::SeqCst)
    }

    /// An idle permit, when fewer than `usable_cores` permits of either
    /// tier are held and the source, asked now, measures at least one idle
    /// core more than the idle permits held. The measured figure first
    /// loses a core for each share step more running now than when its
    /// window began: the net growth, since a step that started inside the
    /// window ran for at most part of it, and one that started and returned
    /// inside it, or started before it, is in the figure. A share permit
    /// handed out but whose step has not started (at the read gate, or in
    /// the blocking pool's queue) counts once the step starts. An idle step
    /// needs no such correction, as the figure leaves the idle tier's
    /// threads out and every idle permit held is counted in full.
    fn try_idle_slot(self: &Arc<Self>, usable_cores: usize) -> Option<IdleSlot> {
        // Asked before the lock is taken: a source may read files.
        let measured = self
            .source
            .as_ref()
            .map(|source| source.measure(usable_cores, &self.share_steps));
        let mut state = self.lock();
        let running = state.share_running() + state.idle_running;
        if running >= usable_cores {
            return None;
        }
        if let Some(measured) = measured {
            let measured = measured?;
            let grown = self
                .share_steps
                .load(Ordering::SeqCst)
                .saturating_sub(measured.share_steps_at_start);
            let idle = measured
                .idle_millicores
                .saturating_sub(grown.saturating_mul(1000));
            let wanted = (state.idle_running as u64 + 1).saturating_mul(1000);
            if idle < wanted {
                return None;
            }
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

    /// Wait for an idle permit ([`Self::try_idle_slot`]), asking again
    /// when a permit is given back and, with a source, once per
    /// [`CPU_WINDOW`]. A waiter dropped before it holds one takes none.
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
            if self.source.is_some() {
                // The measured idle CPU can grow with no permit given back.
                tokio::select! {
                    () = freed.as_mut() => {}
                    () = tokio::time::sleep(CPU_WINDOW) => {}
                }
            } else {
                freed.await;
            }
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

/// A low-priority budget's permits, those of its semaphore, and the pool
/// every one of its steps runs on.
struct LowPriorityTier {
    permits: usize,
    pool: Arc<MaintainCpuPool>,
}

/// One unit's CPU budget: `cores` share permits, an idle tier or none, the
/// process's count it is part of, and the counters of what took its
/// permits. A low-priority budget ([`Self::low_priority`]) has no share
/// permits and no idle tier: its semaphore holds its own permits, each of
/// which runs its step on its pool, and its process is one of its own.
pub(crate) struct UnitCpuBudget {
    cores: usize,
    semaphore: Arc<Semaphore>,
    process: Arc<ProcessCpu>,
    idle: Option<IdleTier>,
    low_priority: Option<LowPriorityTier>,
    clock: Arc<dyn MonotonicClock>,
    counters: Arc<Counters>,
    impact: Arc<UnitImpact>,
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
    /// The share permits the budget was built with, 0 for no budget and for
    /// a low-priority budget.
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

/// A budget's idle tier at one instant, all zero with no idle tier. A
/// low-priority budget reports its permits here.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct UnitCpuIdleSnapshot {
    /// An upper bound on the idle permits the budget's steps could hold at
    /// once: the usable cores less the share. The measured idle capacity,
    /// at most the owned physical cores, caps the tier below it, and every
    /// budget of the process draws on the same bound ([`ProcessCpu`]), so it
    /// is not reserved for this one. A low-priority budget's permits.
    pub(crate) cores: usize,
    /// The most idle permits this budget's steps held at once; for a
    /// low-priority budget, the most of its permits.
    pub(crate) peak_running: u64,
    /// Nanoseconds steps ran under an idle or a low-priority permit, summed
    /// over the steps.
    pub(crate) busy_ns: u64,
}

/// The on-CPU time of a budget's steps at one instant, per tier: the time
/// the threads they ran on spent on a CPU over the same intervals as
/// [`UnitCpuSnapshot::busy_ns`] and [`UnitCpuIdleSnapshot::busy_ns`]. All
/// zero with no budget, and off Linux.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct UnitCpuOnCpuSnapshot {
    /// Nanoseconds on a CPU of steps under a share permit.
    pub(crate) busy_ns: u64,
    /// Nanoseconds on a CPU of steps under an idle or a low-priority permit.
    pub(crate) idle_busy_ns: u64,
}

/// What a caller of [`UnitCpuBudget::permit`] was handed.
enum Held {
    Share(Result<OwnedSemaphorePermit, tokio::sync::AcquireError>),
    Idle(IdleSlot, Arc<MaintainCpuPool>),
    /// A low-priority budget's permit and the pool its step runs on.
    Pooled(
        Result<OwnedSemaphorePermit, tokio::sync::AcquireError>,
        Arc<MaintainCpuPool>,
    ),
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
            low_priority: None,
            clock,
            counters: Arc::new(Counters::default()),
            impact: UnitImpact::process(),
        }
    }

    /// A low-priority budget of `permits` permits (at least 1, at most
    /// tokio's semaphore maximum), each of whose steps runs on `pool`,
    /// measuring with `clock`. It checks nothing about `pool`'s priority,
    /// registers on no [`ProcessCpu`] and asks no [`CpuSource`].
    pub(crate) fn low_priority(
        permits: usize,
        pool: Arc<MaintainCpuPool>,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self {
        let permits = permits.clamp(1, Semaphore::MAX_PERMITS);
        UnitCpuBudget {
            cores: 0,
            semaphore: Arc::new(Semaphore::new(permits)),
            process: Arc::new(ProcessCpu::unshared()),
            idle: None,
            low_priority: Some(LowPriorityTier { permits, pool }),
            clock,
            counters: Arc::new(Counters::default()),
            impact: UnitImpact::process(),
        }
    }

    /// [`Self::new`], with an idle tier whose steps run on `pool` and start
    /// only while `process` allows an idle permit on `usable_cores`
    /// ([`ProcessCpu::try_idle_slot`]). No idle tier when `usable_cores` is
    /// not above the share.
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
    /// no idle tier; a low-priority budget's permits.
    fn idle_cores(&self) -> usize {
        if let Some(low) = &self.low_priority {
            return low.permits;
        }
        self.idle
            .as_ref()
            .map_or(0, |i| i.usable_cores.saturating_sub(self.cores))
    }

    /// Whether this is a low-priority budget.
    pub(crate) fn is_low_priority(&self) -> bool {
        self.low_priority.is_some()
    }

    /// What a low-priority budget's pool read back when it started; `None`
    /// for any other budget.
    pub(crate) fn pool_priority(&self) -> Option<PoolPriority> {
        self.low_priority.as_ref().map(|low| low.pool.priority())
    }

    /// Wait for a permit: a share permit when one is free, else an idle
    /// permit when the budget has an idle tier and the process allows one,
    /// else whichever of the two comes first. A low-priority budget's
    /// permit comes from its own permits alone. A waiter dropped
    /// before it holds one takes none.
    pub(crate) async fn permit(&self) -> Result<UnitCpuPermit, UnitCpuError> {
        let wait_started = self.clock.now_nanos();
        let share = Arc::clone(&self.semaphore).acquire_owned();
        let held = match (&self.low_priority, &self.idle) {
            (Some(low), _) => Held::Pooled(share.await, Arc::clone(&low.pool)),
            (None, None) => Held::Share(share.await),
            // Polled in this order, so a free share permit is taken before
            // an idle one. The branch not taken is dropped, which gives
            // back a share permit it was handed: a step holds one permit.
            (None, Some(idle)) => tokio::select! {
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
            Held::Pooled(permit, pool) => {
                let permit = permit.map_err(|_| UnitCpuError::Closed)?;
                (Some(permit), None, Some(pool))
            }
        };
        let waited = self.clock.now_nanos().saturating_sub(wait_started);
        self.counters.wait_ns.fetch_add(waited, Ordering::Relaxed);
        self.impact.note_permit_wait(waited);
        #[cfg(test)]
        {
            self.counters.granted.fetch_add(1, Ordering::Relaxed);
            if share.is_some() && pool.is_none() {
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
        UnitCpuBusy::start(&self.counters, &self.clock, &self.process, Tier::Share)
    }

    /// The idle tier's figures, read once; all zero with no idle tier.
    pub(crate) fn idle_snapshot(&self) -> UnitCpuIdleSnapshot {
        UnitCpuIdleSnapshot {
            cores: self.idle_cores(),
            peak_running: self.counters.idle_peak_running.load(Ordering::Acquire),
            busy_ns: self.counters.idle_busy_ns.load(Ordering::Relaxed),
        }
    }

    /// Both tiers' on-CPU figures, read once.
    pub(crate) fn oncpu_snapshot(&self) -> UnitCpuOnCpuSnapshot {
        UnitCpuOnCpuSnapshot {
            busy_ns: self.counters.busy_oncpu_ns.load(Ordering::Relaxed),
            idle_busy_ns: self.counters.idle_busy_oncpu_ns.load(Ordering::Relaxed),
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

    /// Share permits no step holds right now; a low-priority budget's own
    /// permits.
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

    /// Idle permits held right now; a low-priority budget's permits held.
    #[cfg(test)]
    pub(crate) fn idle_running(&self) -> u64 {
        self.counters.idle_running.load(Ordering::Acquire)
    }

    /// Encodes and read-backs that ran under an idle or a low-priority
    /// permit so far.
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
    /// The pool an idle or low-priority permit's step runs on; `None` for a
    /// share permit.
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

    /// Whether this permit's step runs on the [`MaintainCpuPool`]: a permit
    /// of the idle tier, or any permit of a low-priority budget, whose
    /// figures are the idle tier's.
    pub(crate) fn is_idle(&self) -> bool {
        self.tier() == Tier::Idle
    }

    /// The pool this permit's step runs on, if any.
    #[cfg(test)]
    pub(crate) fn pool(&self) -> Option<&Arc<MaintainCpuPool>> {
        self.pool.as_ref()
    }

    /// Run `step` under this permit, logging to the caller's tracing
    /// dispatcher: on tokio's blocking pool under a share permit, on the
    /// budget's [`MaintainCpuPool`] under an idle or a low-priority one. A
    /// panic in `step` is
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
            let _busy = UnitCpuBusy::start(
                &permit.counters,
                &permit.clock,
                &permit.process,
                permit.tier(),
            );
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

/// Times one step from its construction to its drop, unwinds included, in
/// wall time and in the on-CPU time of the thread it is built and dropped
/// on. The thread CPU clock is read inside the wall interval. A share
/// step is counted as running on its process over the same interval
/// ([`ProcessCpu::try_idle_slot`]).
pub(crate) struct UnitCpuBusy {
    counters: Arc<Counters>,
    clock: Arc<dyn MonotonicClock>,
    /// The process a share step is counted running on; `None` for an idle
    /// step.
    share_on: Option<Arc<ProcessCpu>>,
    tier: Tier,
    started_at: u64,
    started_oncpu: Option<u64>,
}

impl UnitCpuBusy {
    fn start(
        counters: &Arc<Counters>,
        clock: &Arc<dyn MonotonicClock>,
        process: &Arc<ProcessCpu>,
        tier: Tier,
    ) -> Self {
        let share_on = (tier == Tier::Share).then(|| {
            process.share_steps.fetch_add(1, Ordering::SeqCst);
            Arc::clone(process)
        });
        let started_at = clock.now_nanos();
        UnitCpuBusy {
            counters: Arc::clone(counters),
            clock: Arc::clone(clock),
            share_on,
            tier,
            started_at,
            started_oncpu: thread_cpu_ns(),
        }
    }
}

impl Drop for UnitCpuBusy {
    fn drop(&mut self) {
        let oncpu = self
            .started_oncpu
            .zip(thread_cpu_ns())
            .map_or(0, |(started, now)| now.saturating_sub(started));
        let ran = self.clock.now_nanos().saturating_sub(self.started_at);
        self.counters
            .busy_ns(self.tier)
            .fetch_add(ran, Ordering::Relaxed);
        self.counters
            .busy_oncpu_ns(self.tier)
            .fetch_add(oncpu, Ordering::Relaxed);
        if let Some(process) = self.share_on.take() {
            process.share_steps.fetch_sub(1, Ordering::SeqCst);
        }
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
    /// [`ProcessCpu`] at `usable_cores` and by the idle CPU its source
    /// measures, whose steps run on the process's [`MaintainCpuPool`]. The
    /// first unit to get here starts that pool with `usable_cores` threads.
    /// No idle tier, and no pool started, when `cores` is every usable core
    /// or the process's source can never measure (off Linux); no idle tier
    /// when the pool could not start.
    pub(crate) fn for_unit_with_idle(cores: usize, usable_cores: usize) -> Self {
        let clock = Arc::new(InstantClock::new());
        let process = ProcessCpu::process();
        let pool = if usable_cores > cores.max(1) && process.can_grant_idle() {
            MaintainCpuPool::process(usable_cores)
        } else {
            None
        };
        UnitCpu::budgeted(match pool {
            Some(pool) => UnitCpuBudget::with_idle(cores, usable_cores, process, pool, clock),
            None => UnitCpuBudget::new(cores, process, clock),
        })
    }

    /// A low-priority budget of `usable_cores` permits on the process's
    /// low-priority pool ([`MaintainCpuPool::process_low_priority`]), whose
    /// first caller starts it with `usable_cores` threads. With no such pool
    /// (off Linux, or when its threads read back no low priority) no
    /// budget, as [`Self::off`], and the process logs that once.
    pub(crate) fn low_priority(usable_cores: usize) -> Self {
        match MaintainCpuPool::process_low_priority(usable_cores) {
            Some(pool) => UnitCpu::low_priority_on(usable_cores, pool),
            None => {
                static LOGGED: std::sync::Once = std::sync::Once::new();
                LOGGED.call_once(|| {
                    tracing::warn!(
                        "the unit CPU low-priority setting has no effect: no maintenance CPU \
                         pool thread runs at low priority, so compaction units run as with the \
                         setting off"
                    );
                });
                UnitCpu::off()
            }
        }
    }

    /// A low-priority budget of `permits` permits on `pool`, on the
    /// process's monotonic clock ([`UnitCpuBudget::low_priority`]).
    pub(crate) fn low_priority_on(permits: usize, pool: Arc<MaintainCpuPool>) -> Self {
        UnitCpu::budgeted(UnitCpuBudget::low_priority(
            permits,
            pool,
            Arc::new(InstantClock::new()),
        ))
    }

    /// Whether this carries a low-priority budget.
    pub(crate) fn is_low_priority(&self) -> bool {
        self.budget.as_ref().is_some_and(|b| b.is_low_priority())
    }

    /// The permits the budget was built with, leaving out an idle tier's: the
    /// share's, or a low-priority budget's own. `None` with no budget.
    pub(crate) fn permits(&self) -> Option<usize> {
        self.budget.as_ref().map(|b| {
            if b.is_low_priority() {
                b.idle_cores()
            } else {
                b.cores
            }
        })
    }

    /// The scheduling a low-priority budget's pool read back when it
    /// started ([`PoolPriority::label`]); `none` for anything else.
    pub(crate) fn sched_policy(&self) -> &'static str {
        self.budget
            .as_ref()
            .and_then(|b| b.pool_priority())
            .map_or(PoolPriority::Unchanged.label(), PoolPriority::label)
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

    /// The budget's on-CPU figures, all zero with no budget.
    pub(crate) fn oncpu_snapshot(&self) -> UnitCpuOnCpuSnapshot {
        self.budget
            .as_ref()
            .map_or_else(UnitCpuOnCpuSnapshot::default, |b| b.oncpu_snapshot())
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
    /// asked and given back once the gate has returned. Under an idle permit,
    /// or any permit of a low-priority budget,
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
        pool_steps: u64,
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
        /// Steps that entered on a thread whose name starts with
        /// `ravel-maint-cpu-`, a [`super::MaintainCpuPool`] thread.
        pub(crate) pool_steps: u64,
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
            if std::thread::current()
                .name()
                .is_some_and(|name| name.starts_with("ravel-maint-cpu-"))
            {
                state.pool_steps += 1;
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
                pool_steps: state.pool_steps,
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

    /// Issue #5488: under a budget of one the first step gets its permit at
    /// once and runs for 3.5 s; the second, asking 1 s in, gets it 2.5 s after
    /// asking and runs for 7 s. The process's histogram holds a wait of 0 and
    /// one of 2.5 s, and no run time. A low-priority budget's permit records
    /// too, and a step with no budget records nothing.
    #[tokio::test]
    async fn the_wait_histogram_holds_each_permits_wait_and_no_run_time() {
        let sec = 1_000_000_000u64;
        let (impact, _scope) = UnitImpact::scoped(Arc::new(InstantClock::new()));
        let seen = || {
            let wait = impact.snapshot().cpu_permit_wait;
            (wait.count(), wait.sum_ns)
        };
        assert!(UnitCpu::off().permit().await.expect("off").is_none());
        assert_eq!(seen(), (0, 0));

        let (budget, clock) = budget(1);
        clock.set(100 * sec);
        let first = budget.permit().await.expect("permit");
        assert_eq!(seen(), (1, 0));
        clock.set(101 * sec);
        let second = budget.permit();
        tokio::pin!(second);
        assert!(futures::poll!(second.as_mut()).is_pending());
        // The first step runs on past the second's request; its run ends as
        // the clock reads 103.5 s.
        let stepped = Arc::clone(&clock);
        first
            .run(move || stepped.set(103 * sec + sec / 2))
            .await
            .expect("first");
        let second = second.await.expect("permit");
        assert_eq!(seen(), (2, 2_500_000_000));
        let stepped = Arc::clone(&clock);
        second
            .run(move || stepped.set(110 * sec + sec / 2))
            .await
            .expect("second");
        assert_eq!(seen(), (2, 2_500_000_000), "run time is not a wait");
        let wait = impact.snapshot().cpu_permit_wait;
        let at = wait
            .bounds_ns
            .iter()
            .position(|b| *b == 2_500_000_000)
            .expect("2.5 s is a bound");
        assert_eq!((wait.buckets[0], wait.buckets[at]), (1, 1), "{wait:?}");

        let low = UnitCpuBudget::low_priority(
            1,
            MaintainCpuPool::start(1).expect("pool"),
            Arc::clone(&clock) as Arc<dyn MonotonicClock>,
        );
        drop(low.permit().await.expect("permit"));
        assert_eq!(seen(), (3, 2_500_000_000));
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

    /// The process's source as the trait object a [`ProcessCpu`] holds.
    fn as_source(source: &Arc<FakeCpuSource>) -> Arc<dyn CpuSource> {
        Arc::clone(source) as Arc<dyn CpuSource>
    }

    /// Issue #5202. A unit of 2 share permits on 8 usable cores, built by
    /// the constructor the scatter route calls with both flags on, on a
    /// process whose source reports the cores busy. With both share permits
    /// held, 2 of the 8 usable cores' permits are, so the count alone would
    /// hand out an idle permit; the source refuses it, and refuses it at
    /// 999 thousandths of an idle core. Once the source reports one idle
    /// core, the next request of the same unit gets an idle permit. Each
    /// request made with no share permit of the unit free asks the source
    /// once.
    #[tokio::test]
    async fn no_idle_permit_while_the_cpu_source_reports_the_cores_busy() {
        let source = FakeCpuSource::reporting(0);
        let (process, _own_process) = ProcessCpu::scoped_with_source(as_source(&source));
        let cpu = UnitCpu::for_unit_with_idle(2, 8);
        assert_eq!(cpu.idle_snapshot().cores, 6);
        let budget = Arc::clone(cpu.budget().expect("budget"));
        let mut share = Vec::new();
        for _ in 0..2 {
            let permit = cpu.permit().await.expect("permit").expect("budget");
            assert!(!permit.is_idle());
            share.push(permit);
        }
        assert_eq!(held(&budget), (2, 0, 0, 6), "the count allows 6 more");

        for busy in [0, 999] {
            source.set(busy);
            let asked = source.asked();
            let waiter = cpu.permit();
            tokio::pin!(waiter);
            assert!(
                futures::poll!(waiter.as_mut()).is_pending(),
                "an idle permit with {busy} thousandths of a core measured idle"
            );
            assert_eq!(source.asked(), asked + 1, "the request asked the source");
            assert_eq!(held(&budget), (2, 0, 0, 6));
        }

        source.set(1000);
        let asked = source.asked();
        let request = cpu.permit();
        tokio::pin!(request);
        let std::task::Poll::Ready(idle) = futures::poll!(request.as_mut()) else {
            panic!("no permit with one core measured idle");
        };
        let idle = idle.expect("permit").expect("budget");
        assert!(
            idle.is_idle(),
            "one core measured idle gives an idle permit"
        );
        assert_eq!(source.asked(), asked + 1);
        assert_eq!(held(&budget), (2, 0, 1, 5));
        assert_eq!(process.snapshot().idle_peak_running, 1);
    }

    /// Issue #5202. A unit of 2 share permits on 8 usable cores reports 6
    /// idle cores, the most the count would allow, but with the source
    /// measuring 2.5 idle cores it gets 2 idle permits and the third
    /// request waits, though the count would allow 4 more. At 3 idle cores
    /// it gets a third, and at 3.999 not a fourth: idle permits stop at the
    /// whole idle cores measured.
    #[tokio::test]
    async fn idle_permits_stop_at_the_measured_idle_capacity_not_at_the_usable_cores_less_the_share()
     {
        let source = FakeCpuSource::reporting(2500);
        let process = Arc::new(ProcessCpu::with_source(as_source(&source)));
        let pool = MaintainCpuPool::start(6).expect("pool");
        let budget = unit_on(&process, 8, &pool);
        assert_eq!(budget.idle_snapshot().cores, 6);
        let mut permits = Vec::new();
        for taken in 1..=4 {
            let permit = budget.permit().await.expect("permit");
            assert_eq!(permit.is_idle(), taken > 2, "permit {taken}");
            permits.push(permit);
        }
        assert_eq!(held(&budget), (2, 0, 2, 4), "the count allows 4 more");
        {
            let third = budget.permit();
            tokio::pin!(third);
            assert!(futures::poll!(third.as_mut()).is_pending());
        }

        source.set(3000);
        let third = budget.permit().await.expect("permit");
        assert!(third.is_idle());
        permits.push(third);
        source.set(3999);
        let fourth = budget.permit();
        tokio::pin!(fourth);
        assert!(futures::poll!(fourth.as_mut()).is_pending());
        assert_eq!(held(&budget), (2, 0, 3, 3));
        assert_eq!(process.snapshot().idle_peak_running, 3);
    }

    /// A step waiting for an idle permit gets one when the source starts
    /// measuring an idle core, with no permit given back to wake it: it asks
    /// again within a [`CPU_WINDOW`].
    #[tokio::test]
    async fn a_waiting_step_takes_an_idle_permit_once_the_source_measures_one() {
        let source = FakeCpuSource::reporting(0);
        let process = Arc::new(ProcessCpu::with_source(as_source(&source)));
        let pool = MaintainCpuPool::start(1).expect("pool");
        let budget = unit_on(&process, 8, &pool);
        let _share = (
            budget.permit().await.expect("permit"),
            budget.permit().await.expect("permit"),
        );
        let waiter = budget.permit();
        tokio::pin!(waiter);
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        source.set(1000);
        let got = tokio::time::timeout(Duration::from_secs(30), waiter)
            .await
            .expect("the waiter asked the source again")
            .expect("permit");
        assert!(got.is_idle());
        assert_eq!(held(&budget), (2, 0, 1, 5));
    }

    /// With the idle tier off nothing asks the source: a budget of 2 with no
    /// idle tier (the route's budget alone, or a share of every usable
    /// core) on a process measuring 8 idle cores holds 2 permits and makes
    /// the third request wait, as with no source.
    #[tokio::test]
    async fn a_budget_with_no_idle_tier_never_asks_the_cpu_source() {
        let source = FakeCpuSource::reporting(8000);
        let (_process, _own_process) = ProcessCpu::scoped_with_source(as_source(&source));
        for cpu in [UnitCpu::for_unit(2), UnitCpu::for_unit_with_idle(2, 2)] {
            assert_eq!(cpu.idle_snapshot(), UnitCpuIdleSnapshot::default());
            let _held = (
                cpu.permit().await.expect("permit").expect("budget"),
                cpu.permit().await.expect("permit").expect("budget"),
            );
            let third = cpu.permit();
            tokio::pin!(third);
            assert!(futures::poll!(third.as_mut()).is_pending());
        }
        assert!(UnitCpu::off().permit().await.expect("permit").is_none());
        assert_eq!(source.asked(), 0);
    }

    /// A unit of 3 share permits on 8 usable cores, on a process measuring
    /// with `source`, its idle steps on a pool of 1.
    fn three_of_eight(source: &Arc<FakeCpuSource>) -> (Arc<ProcessCpu>, UnitCpu) {
        let process = Arc::new(ProcessCpu::with_source(as_source(source)));
        let pool = MaintainCpuPool::start(1).expect("pool");
        let cpu = UnitCpu::budgeted(UnitCpuBudget::with_idle(
            3,
            8,
            Arc::clone(&process),
            pool,
            Arc::new(InstantClock::new()),
        ));
        (process, cpu)
    }

    /// Take a share permit of `cpu` and start a step under it that waits
    /// inside its body; returns once the step is inside.
    async fn start_share_step(
        cpu: &UnitCpu,
        entered_tx: &tokio::sync::mpsc::UnboundedSender<()>,
        entered: &mut tokio::sync::mpsc::UnboundedReceiver<()>,
    ) -> HeldStep {
        let permit = cpu.permit().await.expect("permit").expect("budget");
        assert!(!permit.is_idle());
        let step = hold_step(cpu, permit, entered_tx);
        entered.recv().await.expect("entered");
        step
    }

    async fn release(step: HeldStep) {
        step.0.send(()).expect("release");
        step.1.await.expect("step");
    }

    /// Issue #5202. The measured figure lags share steps started after its
    /// window began, so each share step more running now than then takes a
    /// core off it. A unit of 3 share permits on 8 usable cores, on a
    /// process whose source measured 3 idle cores over a window that began
    /// with no share step running: with 2 share steps running 1 idle core
    /// is left and an idle permit is handed out, with all 3 none is, and the
    /// unit's next request waits. Once a window that began with the 3
    /// running reports the same 3 idle cores, the figure already holds them
    /// and the request gets an idle permit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn share_steps_started_since_the_window_began_count_against_the_measured_idle_cpu() {
        let source = FakeCpuSource::reporting(3000);
        let (process, cpu) = three_of_eight(&source);
        source.begin_window(&process);
        let (entered_tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
        let mut steps = Vec::new();
        for _ in 0..2 {
            steps.push(start_share_step(&cpu, &entered_tx, &mut entered).await);
        }
        assert!(
            process.try_idle_slot(8).is_some(),
            "3 idle cores less 2 share steps started since leave 1"
        );
        steps.push(start_share_step(&cpu, &entered_tx, &mut entered).await);
        assert_eq!(process.share_steps_running(), 3);
        assert!(
            process.try_idle_slot(8).is_none(),
            "3 idle cores less 3 share steps started since leave none"
        );
        {
            let request = cpu.permit();
            tokio::pin!(request);
            assert!(futures::poll!(request.as_mut()).is_pending());
        }
        assert_eq!(process.snapshot().idle_running, 0);

        source.begin_window(&process);
        let idle = cpu.permit().await.expect("permit").expect("budget");
        assert!(
            idle.is_idle(),
            "a window begun with the 3 running measured them"
        );
        assert_eq!(process.snapshot().idle_running, 1);
        drop(idle);
        for step in steps {
            release(step).await;
        }
    }

    /// Issue #5202. Share steps that return and are replaced inside the
    /// window take no core off the measured figure: the load already holds
    /// their slots' CPU. A unit of 3 share permits on 8 usable cores, on a
    /// process measuring 1 idle core over a window that began with 3 share
    /// steps running. Each of the 3 returns and a new step takes its permit
    /// and starts, all inside the window, so 3 run again and every share
    /// permit held was handed out after the window began: the net growth is
    /// 0 and the 1 idle core gives an idle permit. Counting share permits
    /// handed out since the window began took 3 cores off and gave none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn share_steps_replaced_inside_the_window_take_no_core_off_the_measured_idle_cpu() {
        let source = FakeCpuSource::reporting(1000);
        let (process, cpu) = three_of_eight(&source);
        let (entered_tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
        let mut steps = Vec::new();
        for _ in 0..3 {
            steps.push(start_share_step(&cpu, &entered_tx, &mut entered).await);
        }
        source.begin_window(&process);
        for step in std::mem::take(&mut steps) {
            release(step).await;
            steps.push(start_share_step(&cpu, &entered_tx, &mut entered).await);
        }
        assert_eq!(process.share_steps_running(), 3);
        assert!(
            process.try_idle_slot(8).is_some(),
            "3 share steps replaced inside the window leave the 1 idle core"
        );
        for step in steps {
            release(step).await;
        }
    }

    /// Issue #5202. A share permit handed out before the window began whose
    /// step starts only after it (held at the read gate or in the blocking
    /// pool's queue meanwhile) counts against the figure once its step
    /// starts. A unit of 3 share permits on 8 usable cores, on a process
    /// measuring 1 idle core over a window that began with that permit held
    /// and no share step running: before the step starts the idle core
    /// gives an idle permit, and once it starts none, since none of its CPU
    /// is in the figure. Counting share permits handed out since the window
    /// began left the idle core in place.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_share_permit_handed_out_before_the_window_counts_once_its_step_starts() {
        let source = FakeCpuSource::reporting(1000);
        let (process, cpu) = three_of_eight(&source);
        let permit = cpu.permit().await.expect("permit").expect("budget");
        assert!(!permit.is_idle());
        source.begin_window(&process);
        assert_eq!(process.share_steps_running(), 0);
        assert!(
            process.try_idle_slot(8).is_some(),
            "a permit whose step has not started uses no CPU yet"
        );
        let (entered_tx, mut entered) = tokio::sync::mpsc::unbounded_channel();
        let step = hold_step(&cpu, permit, &entered_tx);
        entered.recv().await.expect("entered");
        assert_eq!(process.share_steps_running(), 1);
        assert!(
            process.try_idle_slot(8).is_none(),
            "a share step started since the window began takes the idle core"
        );
        release(step).await;
        assert_eq!(process.share_steps_running(), 0);
    }

    /// Issue #5202. The count of share steps running returns to 0 once
    /// every step returns: 64 rounds of a unit of 2 share permits on 4
    /// usable cores, each round running one share step through
    /// [`UnitCpuPermit::run`], one through [`UnitCpuPermit::run_joined`]
    /// that panics, one through [`UnitCpu::run_gated`], one idle step, and
    /// dropping one share permit whose step never ran. A share step counts
    /// 1 while it runs, and a permit held with no step running counts 0.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_share_steps_running_return_to_zero_once_every_step_returns() {
        let process = Arc::new(ProcessCpu::default());
        let pool = MaintainCpuPool::start(2).expect("pool");
        let cpu = UnitCpu::budgeted(UnitCpuBudget::with_idle(
            2,
            4,
            Arc::clone(&process),
            pool,
            Arc::new(InstantClock::new()),
        ));
        let gate = MaintainReadGate::default();
        for _ in 0..64 {
            let permit = cpu.permit().await.expect("permit").expect("budget");
            assert!(!permit.is_idle());
            assert_eq!(process.share_steps_running(), 0, "a permit with no step");
            let inside = Arc::clone(&process);
            let seen = permit
                .run(move || inside.share_steps_running())
                .await
                .expect("step");
            assert_eq!(seen, 1, "a share step counts while it runs");

            let permit = cpu.permit().await.expect("permit").expect("budget");
            let panicked = permit
                .run_joined(|| panic!("a share step that panics"))
                .await;
            assert!(panicked.is_err_and(|e| e.is_panic()));

            let inside = Arc::clone(&process);
            let seen = cpu
                .run_gated(&gate, 0, "test", move || inside.share_steps_running())
                .await
                .expect("gated step");
            assert_eq!(seen, 1, "a gated share step counts while it runs");

            let share = cpu.permit().await.expect("permit").expect("budget");
            let held = cpu.permit().await.expect("permit").expect("budget");
            assert!(!held.is_idle());
            let idle = cpu.permit().await.expect("permit").expect("budget");
            assert!(idle.is_idle());
            idle.run(|| ()).await.expect("idle step");
            drop((share, held));
            assert_eq!(process.share_steps_running(), 0);
        }
        assert_eq!(process.share_steps_running(), 0);
        assert_eq!(process.snapshot().running, 0);
    }

    /// A request that finds a share permit of its unit free takes it
    /// without asking the source; one that finds none free asks it once.
    #[tokio::test]
    async fn a_request_granted_a_share_permit_does_not_ask_the_cpu_source() {
        let source = FakeCpuSource::reporting(8000);
        let (_process, _own_process) = ProcessCpu::scoped_with_source(as_source(&source));
        let cpu = UnitCpu::for_unit_with_idle(2, 8);
        let mut held = Vec::new();
        for _ in 0..2 {
            let permit = cpu.permit().await.expect("permit").expect("budget");
            assert!(!permit.is_idle());
            held.push(permit);
        }
        assert_eq!(source.asked(), 0, "two share permits asked nothing");
        let idle = cpu.permit().await.expect("permit").expect("budget");
        assert!(idle.is_idle());
        assert_eq!(source.asked(), 1);
    }

    /// A process that cannot measure its CPU hands out no idle permit.
    #[tokio::test]
    async fn a_process_that_cannot_measure_its_cpu_hands_out_no_idle_permit() {
        let none = NoCpuSource::default();
        assert_eq!(none.measure(8, &AtomicU64::new(0)), None);
        assert!(!none.can_measure());
        let process = Arc::new(ProcessCpu::with_source(Arc::new(none)));
        let pool = MaintainCpuPool::start(1).expect("pool");
        let budget = unit_on(&process, 8, &pool);
        let _share = (
            budget.permit().await.expect("permit"),
            budget.permit().await.expect("permit"),
        );
        let third = budget.permit();
        tokio::pin!(third);
        assert!(futures::poll!(third.as_mut()).is_pending());
        assert_eq!(held(&budget).2, 0);
    }

    /// The process off Linux, injected here: a unit of 2 on 8 usable cores
    /// built with the idle tier on, on a process whose source can never
    /// measure, gets its share alone, as with the idle tier off. It reports
    /// no idle cores, its third request waits for a share permit with no
    /// [`CPU_WINDOW`] wake, and the source is never asked.
    #[tokio::test(start_paused = true)]
    async fn a_process_that_cannot_measure_its_cpu_builds_no_idle_tier() {
        let none = Arc::new(NoCpuSource::default());
        let (process, _own_process) =
            ProcessCpu::scoped_with_source(Arc::clone(&none) as Arc<dyn CpuSource>);
        assert!(!process.can_grant_idle());
        let cpu = UnitCpu::for_unit_with_idle(2, 8);
        assert_eq!(cpu.idle_snapshot(), UnitCpuIdleSnapshot::default());
        assert!(cpu.budget().expect("budget").idle.is_none());
        let _held = (
            cpu.permit().await.expect("permit").expect("budget"),
            cpu.permit().await.expect("permit").expect("budget"),
        );
        let third = cpu.permit();
        tokio::pin!(third);
        assert!(futures::poll!(third.as_mut()).is_pending());
        tokio::time::advance(CPU_WINDOW * 4).await;
        assert!(futures::poll!(third.as_mut()).is_pending());
        assert!(
            !none.logged.load(Ordering::Relaxed),
            "nothing asked the source"
        );
    }

    /// A `/proc` stat line of a task named with spaces and parentheses,
    /// with `utime` and `stime` as given.
    #[cfg(target_os = "linux")]
    fn stat_line(utime: u64, stime: u64) -> String {
        format!(
            "4242 (ravel (srv) x) S 1 4242 4242 0 -1 4194560 812 0 3 0 {utime} {stime} 0 0 20 0 \
             41 0 9000 1234567 890 18446744073709551615\n"
        )
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_stat_line_gives_its_user_and_system_ticks() {
        assert_eq!(parse_stat_ticks(&stat_line(600, 400)), Ok(1000));
        assert!(parse_stat_ticks("4242 ravel S 1 2").is_err());
        assert!(parse_stat_ticks("4242 (ravel) S 1 2 3").is_err());
        assert!(parse_stat_ticks(&stat_line(600, 400).replace(" 600 ", " x ")).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_cpu_list_gives_its_cpus() {
        assert_eq!(parse_cpu_list("0-3,8-9\n"), Ok(vec![0, 1, 2, 3, 8, 9]));
        assert_eq!(parse_cpu_list("5"), Ok(vec![5]));
        for bad in ["", "\n", "3-1", "x", "1-", "0,,a"] {
            assert!(parse_cpu_list(bad).is_err(), "{bad:?}");
        }
    }

    proptest::proptest! {
        /// Neither parser panics on any text, and a list formatted from
        /// ranges parses back to their CPUs.
        #[cfg(target_os = "linux")]
        #[test]
        fn the_proc_parsers_take_any_text_and_read_back_a_formatted_list(
            text in ".{0,80}",
            ranges in proptest::collection::vec((0u32..64, 0u32..4), 1..6),
        ) {
            let _ = parse_cpu_list(&text);
            let _ = parse_stat_ticks(&text);
            let mut want = Vec::new();
            let mut parts = Vec::new();
            for (first, extra) in ranges {
                want.extend(first..=first + extra);
                parts.push(if extra == 0 {
                    first.to_string()
                } else {
                    format!("{first}-{}", first + extra)
                });
            }
            proptest::prop_assert_eq!(parse_cpu_list(&parts.join(",")), Ok(want));
        }
    }

    /// A host directory of `logical` CPUs on `physical` cores, CPU `i` the
    /// SMT sibling of CPU `i + physical`, and a process directory whose stat
    /// and low-priority thread 77's stat a test rewrites.
    #[cfg(target_os = "linux")]
    struct ProcFixture {
        _dir: tempfile::TempDir,
        cpu_root: PathBuf,
        proc_self: PathBuf,
        /// The share steps running, as a test sets them.
        share_steps: AtomicU64,
    }

    #[cfg(target_os = "linux")]
    impl ProcFixture {
        /// Issue #5202's node: 8 logical CPUs on 4 cores.
        fn new() -> Self {
            ProcFixture::with_topology(8, 4)
        }

        fn with_topology(logical: u32, physical: u32) -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let cpu_root = dir.path().join("cpu");
            for cpu in 0..logical {
                let topology = cpu_root.join(format!("cpu{cpu}")).join("topology");
                std::fs::create_dir_all(&topology).expect("topology");
                let core = cpu % physical;
                let siblings = (core..logical)
                    .step_by(physical as usize)
                    .map(|c| c.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                std::fs::write(
                    topology.join("thread_siblings_list"),
                    format!("{siblings}\n"),
                )
                .expect("siblings");
            }
            let proc_self = dir.path().join("self");
            std::fs::create_dir_all(proc_self.join("task").join("77")).expect("task");
            ProcFixture {
                _dir: dir,
                cpu_root,
                proc_self,
                share_steps: AtomicU64::new(0),
            }
        }

        /// The process at `process` ticks and thread 77 at `thread`.
        fn set(&self, process: u64, thread: u64) {
            std::fs::write(self.proc_self.join("stat"), stat_line(process, 0)).expect("stat");
            std::fs::write(
                self.proc_self.join("task").join("77").join("stat"),
                stat_line(thread, 0),
            )
            .expect("thread stat");
        }

        /// A source at 100 ticks a second over a 250 ms window, its affinity
        /// mask `affinity`, taking its first read with the fixture's share
        /// steps running.
        fn source(
            &self,
            cpu_root: &Path,
            affinity: Result<Vec<u32>, String>,
            clock: &Arc<ManualClock>,
        ) -> ProcSelfCpu {
            let threads = Arc::new(LowPriorityThreads::default());
            threads.add(77);
            ProcSelfCpu::new(
                self.proc_self.clone(),
                cpu_root,
                affinity,
                100,
                threads,
                Arc::clone(clock) as Arc<dyn MonotonicClock>,
                CPU_WINDOW,
                &self.share_steps,
            )
        }

        /// What `source` measures on `usable_cores`, with the fixture's
        /// share steps running.
        fn measure(&self, source: &ProcSelfCpu, usable_cores: usize) -> Option<CpuMeasure> {
            source.measure(usable_cores, &self.share_steps)
        }

        /// The idle thousandths of a core `source` measures on
        /// `usable_cores`.
        fn idle_of(&self, source: &ProcSelfCpu, usable_cores: usize) -> Option<u64> {
            self.measure(source, usable_cores)
                .map(|m| m.idle_millicores)
        }
    }

    /// Issue #5202's node: 8 logical CPUs on 4 physical cores, all in the
    /// affinity mask, 100 ticks a second, a 250 ms window, 8 usable cores.
    /// Over the first window the process uses 100 ticks, 50 of them on the
    /// low-priority thread: 0.5 s of other CPU in 0.25 s is 2 cores, so
    /// 4 - 2 = 2 physical cores are idle (6 when sized on the usable cores,
    /// with the topology unreadable). On 3 usable cores, a CPU quota below
    /// the 4 cores, 3 - 2 = 1 is idle. Over the second window the process
    /// uses 100 ticks, none on that thread, the 4 vCPU of ingest in the
    /// issue: no physical core is idle (4 of 8 usable). A read within a
    /// window returns the last window's figure, and the first window has
    /// none. Each measurement carries the share steps running at the read
    /// that began its window: 2 at the first read, 5 at the read at 250 ms,
    /// whatever ran later.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_proc_source_measures_the_process_less_its_idle_tier_threads_on_physical_cores() {
        let fixture = ProcFixture::new();
        fixture.set(1000, 100);
        fixture.share_steps.store(2, Ordering::SeqCst);
        let clock = Arc::new(ManualClock::default());
        let physical = fixture.source(&fixture.cpu_root, Ok((0..8).collect()), &clock);
        let logical = fixture.source(
            &fixture.cpu_root.join("missing"),
            Ok((0..8).collect()),
            &clock,
        );
        assert_eq!(physical.owned_cores, Some(4));
        assert_eq!(logical.owned_cores, None);
        let both = || (fixture.idle_of(&physical, 8), fixture.idle_of(&logical, 8));
        assert_eq!(both(), (None, None), "no window has ended");

        fixture.set(1100, 150);
        fixture.share_steps.store(5, Ordering::SeqCst);
        clock.set(100_000_000);
        assert_eq!(both(), (None, None), "inside the first window");
        clock.set(250_000_000);
        assert_eq!(both(), (Some(2000), Some(6000)));
        assert_eq!(
            fixture.measure(&physical, 3),
            Some(CpuMeasure {
                idle_millicores: 1000,
                share_steps_at_start: 2
            }),
            "a quota of 3 cores less the 2 in use"
        );

        fixture.set(1200, 150);
        fixture.share_steps.store(1, Ordering::SeqCst);
        clock.set(300_000_000);
        assert_eq!(both(), (Some(2000), Some(6000)), "the last window's figure");
        clock.set(500_000_000);
        assert_eq!(both(), (Some(0), Some(4000)));
        assert_eq!(
            fixture
                .measure(&physical, 8)
                .map(|m| m.share_steps_at_start),
            Some(5)
        );

        // A process that cannot be read gives no figure until two reads a
        // window apart succeed.
        std::fs::remove_file(fixture.proc_self.join("stat")).expect("remove");
        clock.set(750_000_000);
        assert_eq!(both(), (None, None));
        fixture.set(1300, 150);
        clock.set(1_000_000_000);
        assert_eq!(both(), (None, None));
        fixture.set(1300, 150);
        clock.set(1_250_000_000);
        assert_eq!(both(), (Some(4000), Some(8000)));
    }

    /// Issue #5202. A read more than two windows after the last one starts
    /// a new window and gives no figure, so no figure averages a stretch
    /// with no ask. On issue #5202's node the first window measures 1 core
    /// of load, 3 idle, and the process hands out an idle permit. Then no
    /// ask comes for a minute, over which the process used 75 ticks, 0.0125
    /// of a core on average: the ask at 60.25 s hands out no idle permit
    /// and measures nothing, though the minute's average would leave about
    /// 4 cores idle. The process uses 3 cores over the next window, and the
    /// ask at 60.5 s measures 1 idle core and gets an idle permit. An ask
    /// exactly two windows later, at 61 s, still measures: 100 ticks over
    /// 0.5 s is 2 cores, so 2 idle.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_read_more_than_two_windows_after_the_last_gives_no_idle_permit() {
        let fixture = ProcFixture::new();
        fixture.set(1000, 0);
        let clock = Arc::new(ManualClock::default());
        let source = Arc::new(fixture.source(&fixture.cpu_root, Ok((0..8).collect()), &clock));
        let process = Arc::new(ProcessCpu::with_source(
            Arc::clone(&source) as Arc<dyn CpuSource>
        ));

        fixture.set(1025, 0);
        clock.set(250_000_000);
        assert!(process.try_idle_slot(8).is_some(), "3 idle cores measured");
        assert_eq!(fixture.idle_of(&source, 8), Some(3000));

        fixture.set(1100, 0);
        clock.set(60_250_000_000);
        assert!(
            process.try_idle_slot(8).is_none(),
            "a figure over the minute with no ask"
        );
        assert_eq!(fixture.idle_of(&source, 8), None);

        fixture.set(1175, 0);
        clock.set(60_500_000_000);
        assert!(process.try_idle_slot(8).is_some(), "1 idle core measured");
        assert_eq!(
            fixture.measure(&source, 8),
            Some(CpuMeasure {
                idle_millicores: 1000,
                share_steps_at_start: 0
            })
        );

        fixture.set(1275, 0);
        clock.set(61_000_000_000);
        assert_eq!(
            fixture.idle_of(&source, 8),
            Some(2000),
            "exactly two windows later"
        );
    }

    /// The idle tier's capacity is the physical cores the affinity mask's
    /// CPUs sit on, capped by the usable cores (`available_parallelism`,
    /// which the cgroup CPU quota caps). On 8 CPUs of 4 cores: a process
    /// owning all 8 has 4 cores whatever the usable cores above 4; one
    /// thread per core (CPUs 0-3, 4 usable) has 4, not the 2 that scaling 4
    /// usable CPUs by the host's 4 cores over 8 CPUs gives; both threads of
    /// 2 cores (CPUs 0, 1, 4, 5) have 2. On 64 CPUs of 32 cores, all in the
    /// mask under a quota of 4 cores, the process has 4, not 2. With the
    /// mask or the topology unreadable, or an empty mask, the capacity is
    /// the usable cores.
    #[cfg(target_os = "linux")]
    #[test]
    fn capacity_is_the_physical_cores_of_the_affinity_mask_capped_by_the_usable_cores() {
        let clock = Arc::new(ManualClock::default());
        let smt = ProcFixture::new();
        let capacity = |fixture: &ProcFixture, affinity: Result<Vec<u32>, String>, usable| {
            let source = fixture.source(&fixture.cpu_root, affinity, &clock);
            (source.owned_cores, source.capacity_millicores(usable))
        };
        assert_eq!(capacity(&smt, Ok((0..8).collect()), 8), (Some(4), 4000));
        assert_eq!(capacity(&smt, Ok((0..8).collect()), 6), (Some(4), 4000));
        assert_eq!(capacity(&smt, Ok((0..4).collect()), 4), (Some(4), 4000));
        assert_eq!(capacity(&smt, Ok(vec![0, 1, 4, 5]), 4), (Some(2), 2000));
        assert_eq!(capacity(&smt, Ok(vec![0, 4]), 2), (Some(1), 1000));

        let big = ProcFixture::with_topology(64, 32);
        assert_eq!(capacity(&big, Ok((0..64).collect()), 4), (Some(32), 4000));
        assert_eq!(
            capacity(&big, Ok((0..64).collect()), 64),
            (Some(32), 32_000)
        );

        assert_eq!(capacity(&smt, Err("unread".into()), 8), (None, 8000));
        assert_eq!(capacity(&smt, Ok(Vec::new()), 8), (None, 8000));
        assert_eq!(capacity(&smt, Ok(vec![9]), 8), (None, 8000));
    }

    /// This process measured by the source production builds, while the
    /// test's thread spins through the window that building it began: one
    /// window later a load (the capacity less the idle figure) of at least
    /// the CPU the
    /// spinning thread used over the window, less two clock ticks for
    /// `/proc`'s tick granularity at each end.
    ///
    /// The window begins at a read the test cannot time exactly, so the
    /// load is compared over a span that holds the window: from a clock
    /// read before the read that began it to one after the read that ended
    /// it. The spin is timed from after the window began, so it covers at
    /// least a window. A thread descheduled for more than two windows makes
    /// the read that ends the spin start a new window with no figure; the
    /// test then spins through that window, at most 5 times.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_host_source_measures_this_process() {
        const ATTEMPTS: usize = 5;
        let clock: Arc<dyn MonotonicClock> = Arc::new(InstantClock::new());
        let share_steps = AtomicU64::new(0);
        let window_ns = CPU_WINDOW.as_nanos() as u64;
        let tick_ns = 1_000_000_000 / rustix::param::clock_ticks_per_second().max(1);
        let mut span_from = clock.now_nanos();
        let source = ProcSelfCpu::host(Arc::clone(&clock), &share_steps);
        for attempt in 1..=ATTEMPTS {
            let spin_from = clock.now_nanos();
            let spun_from = thread_cpu_ns().expect("thread CPU clock");
            let mut spins = 0u64;
            while clock.now_nanos().saturating_sub(spin_from) < window_ns + 20_000_000 {
                spins = std::hint::black_box(spins.wrapping_add(1));
            }
            let spun_ns = thread_cpu_ns().expect("thread CPU clock") - spun_from;
            let asked_at = clock.now_nanos();
            let Some(measured) = source.measure(8, &share_steps) else {
                println!("attempt {attempt}: no measurement, a new window began");
                span_from = asked_at;
                continue;
            };
            let idle = measured.idle_millicores;
            let span_ns = clock.now_nanos() - span_from;
            let spun_millicores =
                u128::from(spun_ns.saturating_sub(2 * tick_ns)) * 1000 / u128::from(span_ns);
            let capacity = source.capacity_millicores(8);
            println!("idle {idle} of {capacity}, spun {spun_ns} ns in {span_ns} ns");
            assert!(
                u128::from(capacity.saturating_sub(idle)) >= spun_millicores,
                "idle {idle} of {capacity}, spun {spun_ns} ns in {span_ns} ns"
            );
            return;
        }
        panic!("no measurement in {ATTEMPTS} windows: the thread was descheduled each time");
    }

    /// Each tier's on-CPU time beside its wall time, on the process's
    /// monotonic clock: a share step that spins until its thread has used
    /// 30 ms of CPU records at least that on-CPU and no more than its wall
    /// time plus 1 ms of skew between the two clocks, and an idle step that
    /// sleeps 60 ms records at least that wall time and less than half of
    /// it on-CPU.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_step_reports_its_on_cpu_time_beside_its_wall_time() {
        const SPIN_NS: u64 = 30_000_000;
        const SLEEP: Duration = Duration::from_millis(60);
        let pool = MaintainCpuPool::start(1).expect("pool");
        let budget = UnitCpuBudget::with_idle(
            1,
            2,
            Arc::new(ProcessCpu::default()),
            pool,
            Arc::new(InstantClock::new()),
        );
        assert_eq!(budget.oncpu_snapshot(), UnitCpuOnCpuSnapshot::default());
        let share = budget.permit().await.expect("share permit");
        let idle = budget.permit().await.expect("idle permit");
        assert!(!share.is_idle() && idle.is_idle());
        share
            .run(|| {
                let started = thread_cpu_ns().expect("thread CPU clock");
                let mut spins = 0u64;
                while thread_cpu_ns().expect("thread CPU clock") - started < SPIN_NS {
                    spins = std::hint::black_box(spins.wrapping_add(1));
                }
            })
            .await
            .expect("share step");
        idle.run(|| std::thread::sleep(SLEEP))
            .await
            .expect("idle step");
        let wall = (budget.snapshot().busy_ns, budget.idle_snapshot().busy_ns);
        let oncpu = budget.oncpu_snapshot();
        println!("wall {wall:?}, on-CPU {oncpu:?}");
        assert!(
            (SPIN_NS..=wall.0 + 1_000_000).contains(&oncpu.busy_ns),
            "{wall:?} {oncpu:?}"
        );
        assert!(wall.1 >= SLEEP.as_nanos() as u64, "{wall:?}");
        assert!(oncpu.idle_busy_ns < wall.1 / 2, "{wall:?} {oncpu:?}");
    }

    /// A low-priority budget's permits held and free: (free, held).
    fn low_held(budget: &UnitCpuBudget) -> (usize, u64) {
        (budget.free_permits(), budget.idle_running())
    }

    /// Issue #5350. A low-priority budget of 4 permits on a pool of 4, on a
    /// process whose source reports no idle CPU: it hands out all four with
    /// none given back, each carrying the pool, and the fifth request waits
    /// until one is given back. The source is asked 0 times and the process
    /// counts none of the permits. Its share figures are 0 and its idle
    /// figures carry its permits and their peak. Through
    /// [`UnitCpu::low_priority`] with the seam giving a pool of 8 stated
    /// nice 19 the unit has 8 permits and the ninth request waits, still
    /// with no ask; with the seam giving a pool stated unchanged, or no
    /// pool, the unit has no budget.
    #[tokio::test]
    async fn a_low_priority_budget_grants_every_permit_without_asking_the_cpu_source() {
        let source = FakeCpuSource::reporting(0);
        let (process, _own_process) = ProcessCpu::scoped_with_source(as_source(&source));
        let pool = MaintainCpuPool::start(4).expect("pool");
        assert_eq!(pool.threads(), 4);
        let budget =
            UnitCpuBudget::low_priority(4, Arc::clone(&pool), Arc::new(InstantClock::new()));
        let mut held = Vec::new();
        for taken in 1..=4u64 {
            let permit = budget.permit().await.expect("permit");
            assert!(permit.is_idle(), "permit {taken} runs on the pool");
            assert!(
                permit.pool().is_some_and(|p| Arc::ptr_eq(p, &pool)),
                "permit {taken} carries the pool"
            );
            held.push(permit);
            assert_eq!(low_held(&budget), (4 - taken as usize, taken));
        }
        {
            let waiter = budget.permit();
            tokio::pin!(waiter);
            assert!(
                futures::poll!(waiter.as_mut()).is_pending(),
                "a fifth permit with four held"
            );
            assert_eq!(source.asked(), 0, "the budget asked the CPU source");
            let share = budget.snapshot();
            assert_eq!(
                (share.cores, share.peak_running, share.busy_ns),
                (0, 0, 0),
                "{share:?}"
            );
            let idle = budget.idle_snapshot();
            assert_eq!((idle.cores, idle.peak_running), (4, 4), "{idle:?}");
            let counted = process.snapshot();
            assert_eq!(
                (counted.running, counted.idle_running),
                (0, 0),
                "{counted:?}"
            );
            assert_eq!((budget.running(), budget.idle_room()), (0, 0));
            drop(held.pop());
            let got = waiter.await.expect("the waiter's permit");
            assert!(got.pool().is_some_and(|p| Arc::ptr_eq(p, &pool)));
            assert_eq!(low_held(&budget), (0, 4));
            held.push(got);
        }
        assert_eq!(budget.granted(), 5);
        drop(held);
        assert_eq!(low_held(&budget), (4, 0));
        assert_eq!(source.asked(), 0);

        let stated = MaintainCpuPool::start_reporting(8, PoolPriority::Nice19).expect("pool");
        {
            let (seam, _scope) = MaintainCpuPool::scoped_low_priority(Some(stated));
            let cpu = UnitCpu::low_priority(8);
            assert_eq!(seam.asked(), 1);
            assert!(cpu.is_low_priority());
            assert_eq!(cpu.sched_policy(), "nice19");
            let mut held = Vec::new();
            for _ in 0..8 {
                let permit = cpu.permit().await.expect("permit").expect("a budget");
                assert!(permit.is_idle());
                held.push(permit);
            }
            let ninth = cpu.permit();
            tokio::pin!(ninth);
            assert!(
                futures::poll!(ninth.as_mut()).is_pending(),
                "a ninth permit with eight held"
            );
            assert_eq!((cpu.snapshot().cores, cpu.idle_snapshot().cores), (0, 8));
            assert_eq!(source.asked(), 0, "the unit asked the CPU source");
        }
        let unchanged = MaintainCpuPool::start_reporting(8, PoolPriority::Unchanged);
        assert!(unchanged.is_some(), "the pool started");
        for (what, pool) in [("a pool stated unchanged", unchanged), ("no pool", None)] {
            let (seam, _scope) = MaintainCpuPool::scoped_low_priority(pool);
            let cpu = UnitCpu::low_priority(8);
            assert_eq!(seam.asked(), 1, "{what}");
            assert!(cpu.budget().is_none(), "{what}: a budget");
            assert!(!cpu.is_low_priority(), "{what}");
            assert_eq!(cpu.sched_policy(), "none", "{what}");
        }
        assert_eq!(process.snapshot().peak_running, 0);
    }

    /// Issue #5350. On Linux a step under a low-priority permit runs at
    /// nice 19 on a thread named `ravel-maint-cpu-N`, and a tokio worker, a
    /// blocking pool thread and the test's own thread keep the nice value
    /// the test started with. The runtime has one blocking thread, which the
    /// blocking step runs on after the low-priority step.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_low_priority_step_runs_at_nice_19_on_a_pool_thread() {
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
        let pool = MaintainCpuPool::start(2).expect("pool");
        let budget = UnitCpuBudget::low_priority(2, pool, Arc::new(InstantClock::new()));
        let (step, blocking, worker) = runtime.block_on(async {
            let permit = budget.permit().await.expect("permit");
            assert!(permit.is_idle());
            let step = permit.run(|| (nice(), thread_name())).await.expect("step");
            let blocking = tokio::task::spawn_blocking(nice).await.expect("blocking");
            let worker = tokio::spawn(async { nice() }).await.expect("worker");
            (step, blocking, worker)
        });
        println!(
            "nice: started at {started_at}, low-priority step {step:?}, blocking {blocking}, \
             tokio worker {worker}"
        );
        assert_eq!(step.0, 19, "a low-priority step's nice value");
        assert!(step.1.starts_with("ravel-maint-cpu-"), "{step:?}");
        assert_eq!(blocking, started_at, "a blocking pool thread's nice value");
        assert_eq!(worker, started_at, "a tokio worker's nice value");
        assert_eq!(nice(), started_at, "the test thread's nice value");
        assert_eq!(low_held(&budget), (2, 0));
    }

    /// A `/proc` task stat line of a task named with spaces and
    /// parentheses, with `nice` as its 19th field and `policy` as its 41st,
    /// up to its 52nd field, or up to `last`.
    fn priority_stat_line(nice: i32, policy: u32, last: usize) -> String {
        let fields: Vec<String> = (4..=last)
            .map(|n| match n {
                19 => nice.to_string(),
                41 => policy.to_string(),
                n => (n * 100).to_string(),
            })
            .collect();
        format!("4242 (ravel (srv) x) S {}\n", fields.join(" "))
    }

    /// Issue #5350. The pool's priority from its threads' readings: the idle
    /// policy on every thread is `sched_idle`, nice 19 or the idle policy on
    /// every thread `nice19`, anything else `none`, and a policy that could
    /// not be read leaves the nice value to decide. The stat parser reads the
    /// nice value and the policy from the 19th and 41st fields after a name
    /// holding spaces and a closing parenthesis, and a line short of the
    /// 41st is an error. On Linux a started pool reports `sched_idle`, its
    /// threads having set the idle policy on themselves, while the test
    /// thread itself does not run under the idle policy.
    #[test]
    fn the_pool_reports_the_scheduling_its_threads_read_back() {
        let at = |policy: u32, nice: i32| PriorityReading {
            nice: Some(nice),
            policy: Some(policy),
        };
        let label = |readings: &[PriorityReading]| pool_priority(readings).label();
        assert_eq!(label(&[at(5, 0)]), "sched_idle");
        assert_eq!(label(&[at(0, 19), at(0, 19)]), "nice19");
        assert_eq!(label(&[at(0, 19), at(0, 0)]), "none");
        assert_eq!(label(&[at(5, 0), at(0, 19)]), "nice19");
        assert_eq!(label(&[]), "none");
        let unread = |nice: Option<i32>| PriorityReading { nice, policy: None };
        assert_eq!(label(&[unread(Some(19))]), "nice19");
        assert_eq!(label(&[unread(Some(19)), unread(None)]), "none");
        assert!(PoolPriority::SchedIdle.is_low() && PoolPriority::Nice19.is_low());
        assert!(!PoolPriority::Unchanged.is_low());

        assert_eq!(
            parse_stat_priority(&priority_stat_line(19, 5, 52)),
            Ok((19, 5))
        );
        assert_eq!(
            parse_stat_priority(&priority_stat_line(-3, 0, 52)),
            Ok((-3, 0))
        );
        assert_eq!(
            parse_stat_priority(&priority_stat_line(19, 5, 40)),
            Err("stat has no policy field".to_string())
        );
        assert!(parse_stat_priority("4242 ravel S 1 2").is_err());

        #[cfg(target_os = "linux")]
        {
            let own = read_thread_priority();
            assert_ne!(
                own.policy,
                Some(SCHED_IDLE_POLICY),
                "the test thread runs under the idle policy: {own:?}"
            );
            let pool = MaintainCpuPool::start(2).expect("pool");
            assert_eq!(pool.threads(), 2);
            assert_eq!(pool.priority().label(), "sched_idle");
        }
    }

    /// Runs `step` once on each of a pool of 2's threads: each job waits at
    /// a barrier of 2, so the two cannot run on one thread. Returns what the
    /// steps returned with the names of the threads they ran on.
    #[cfg(target_os = "linux")]
    fn on_both_threads<R: Send + 'static>(
        pool: &MaintainCpuPool,
        step: fn() -> R,
    ) -> Vec<(R, String)> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let job = |barrier: Arc<std::sync::Barrier>| {
            pool.run_joined(move || {
                barrier.wait();
                (step(), thread_name())
            })
        };
        let (a, b) = runtime.block_on(async {
            futures::join!(job(Arc::clone(&barrier)), job(Arc::clone(&barrier)))
        });
        let mut ran = vec![a.expect("first job"), b.expect("second job")];
        ran.sort_by(|x, y| x.1.cmp(&y.1));
        assert_eq!(
            ran.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
            ["ravel-maint-cpu-0", "ravel-maint-cpu-1"]
        );
        ran
    }

    /// The nice values pool threads had when
    /// [`record_nice_then_set_idle_policy`] set their policy.
    #[cfg(target_os = "linux")]
    static NICE_AT_POLICY: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());

    /// The real setter, after recording the calling thread's nice value.
    #[cfg(target_os = "linux")]
    fn record_nice_then_set_idle_policy() -> Result<(), String> {
        NICE_AT_POLICY.lock().expect("nice lock").push(nice());
        set_idle_policy()
    }

    /// Issue #5377. On Linux each thread of a started pool sets the idle
    /// scheduling policy on itself and then nice 19: a job on each of a pool
    /// of 2's threads reads back `SCHED_IDLE` and nice 19, and the pool
    /// reports `sched_idle`, as does a low-priority unit on it, which is what
    /// the route's built line logs as `cpu_sched_policy`. A pool that never
    /// set the policy reads back
    /// another policy. The policy call resets the nice value to 0 where the
    /// thread may raise its priority, so a pool that set nice 19 first would
    /// read back nice 0 on a privileged thread; on an unprivileged one the
    /// reset is refused, so the order is pinned directly too: a pool whose
    /// setter records the nice value finds each thread still at the test
    /// thread's nice value when its policy is set.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_started_pool_runs_its_threads_under_the_idle_policy() {
        let started_at = nice();
        assert!(
            started_at < MAINTAIN_CPU_NICE,
            "the test needs to start below nice {MAINTAIN_CPU_NICE}, not at {started_at}"
        );
        let pool = MaintainCpuPool::start(2).expect("pool");
        assert_eq!(pool.threads(), 2);
        for (reading, name) in on_both_threads(&pool, read_thread_priority) {
            assert_eq!(
                reading.policy,
                Some(SCHED_IDLE_POLICY),
                "{name}: {reading:?}"
            );
            assert_eq!(reading.nice, Some(MAINTAIN_CPU_NICE), "{name}: {reading:?}");
        }
        assert_eq!(pool.priority(), PoolPriority::SchedIdle);
        assert_eq!(pool.priority().label(), "sched_idle");
        // What the scatter route's built line logs as `cpu_sched_policy`.
        assert_eq!(
            UnitCpu::low_priority_on(2, Arc::clone(&pool)).sched_policy(),
            "sched_idle"
        );

        let recorded =
            MaintainCpuPool::start_with_policy_setter(2, record_nice_then_set_idle_policy)
                .expect("pool");
        assert_eq!(recorded.priority(), PoolPriority::SchedIdle);
        assert_eq!(
            *NICE_AT_POLICY.lock().expect("nice lock"),
            [started_at, started_at],
            "the nice values the pool's threads set the idle policy at"
        );
    }

    /// The real setter, then an error, as the policy call can return after
    /// it applied the policy.
    #[cfg(target_os = "linux")]
    fn set_idle_policy_then_fail() -> Result<(), String> {
        set_idle_policy()?;
        Err("failed after the policy applied".to_string())
    }

    /// A setter the kernel refused.
    #[cfg(target_os = "linux")]
    fn refuse_idle_policy() -> Result<(), String> {
        Err("refused by the test".to_string())
    }

    /// Issue #5377. Whether the idle policy took is read back, not taken from
    /// the setter: a pool whose setter applied the policy and then returned
    /// an error reports `sched_idle` and logs nothing. A pool of 2 whose
    /// setter is refused still has both threads take jobs, each reading
    /// nice 19 and a policy other than `SCHED_IDLE`, reports `nice19`, and
    /// the process logs the refusal with the setter's error; a second
    /// refused pool logs nothing more, the warning being once per process.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_refused_idle_policy_leaves_the_pool_at_nice_19() {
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
        let text = || String::from_utf8(log.0.lock().expect("log lock").clone()).expect("utf8");
        let warning = "a maintenance CPU pool thread could not set the idle scheduling policy; \
                       the pool runs at nice 19";
        tracing::subscriber::with_default(subscriber, || {
            let applied = MaintainCpuPool::start_with_policy_setter(2, set_idle_policy_then_fail)
                .expect("pool");
            assert_eq!(applied.priority(), PoolPriority::SchedIdle);
            assert_eq!(text().matches(warning).count(), 0, "{}", text());

            let refused =
                MaintainCpuPool::start_with_policy_setter(2, refuse_idle_policy).expect("pool");
            assert_eq!(refused.threads(), 2);
            assert_eq!(refused.priority(), PoolPriority::Nice19);
            assert_eq!(
                UnitCpu::low_priority_on(2, Arc::clone(&refused)).sched_policy(),
                "nice19"
            );
            for (reading, name) in on_both_threads(&refused, read_thread_priority) {
                assert_eq!(reading.nice, Some(MAINTAIN_CPU_NICE), "{name}: {reading:?}");
                assert!(reading.policy.is_some(), "{name}: {reading:?}");
                assert_ne!(
                    reading.policy,
                    Some(SCHED_IDLE_POLICY),
                    "{name}: {reading:?}"
                );
            }
            let logged = text();
            assert_eq!(logged.matches(warning).count(), 1, "{logged}");
            assert!(logged.contains("refused by the test"), "{logged}");

            let again =
                MaintainCpuPool::start_with_policy_setter(1, refuse_idle_policy).expect("pool");
            assert_eq!(again.priority(), PoolPriority::Nice19);
            assert_eq!(text().matches(warning).count(), 1, "{}", text());
        });
    }

    /// Issue #5350. A step that panics under a low-priority permit resumes
    /// its panic in the task that awaits [`UnitCpuPermit::run`], and
    /// [`UnitCpuPermit::run_joined`] returns it as the error. Either way the
    /// permit is back, and the pool's one thread runs the next step.
    #[tokio::test]
    async fn a_panicking_low_priority_step_gives_its_permit_back() {
        let pool = MaintainCpuPool::start(1).expect("pool");
        let budget = Arc::new(UnitCpuBudget::low_priority(
            2,
            pool,
            Arc::new(InstantClock::new()),
        ));
        let resumed = {
            let budget = Arc::clone(&budget);
            tokio::spawn(async move {
                let permit = budget.permit().await.expect("permit");
                assert!(permit.is_idle());
                permit.run(|| panic!("low-priority step panic")).await
            })
        };
        let joined = resumed.await.expect_err("the caller's task panicked");
        let payload = joined.into_panic();
        assert_eq!(
            payload.downcast_ref::<&str>(),
            Some(&"low-priority step panic")
        );
        assert_eq!(low_held(&budget), (2, 0));

        let permit = budget.permit().await.expect("permit");
        let joined = permit
            .run_joined(|| panic!("low-priority step panic"))
            .await
            .expect_err("an error");
        assert!(joined.is_panic());
        assert_eq!(
            joined.to_string(),
            "step panicked on the maintenance CPU pool: low-priority step panic"
        );
        assert_eq!(low_held(&budget), (2, 0));

        let permit = budget.permit().await.expect("permit");
        let name = permit.run(thread_name).await.expect("the next step");
        assert_eq!(name, "ravel-maint-cpu-0");
        assert_eq!(low_held(&budget), (2, 0));
        assert_eq!(budget.idle_snapshot().peak_running, 1);
        assert_eq!(budget.granted(), 3);
    }
}
