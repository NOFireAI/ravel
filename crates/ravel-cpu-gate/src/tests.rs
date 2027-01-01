//! Placement and accounting tests. Every claim is proven by ordering, never by
//! elapsed time: a job parks on an explicit release, announces that it has
//! started, and the test observes the gate's counters between those two
//! events. Each test runs under `run_with_watchdog`, so a regression that
//! wedges the runtime panics with a message instead of hanging the binary.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use ravel_test_support::run_with_watchdog;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use super::*;

/// Bounds how long a test may take before the watchdog calls it a hang.
/// Nothing is compared against a measured duration.
const WATCHDOG: Duration = Duration::from_secs(10);

fn current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// A gate with both floors at 0, so every job goes through the permit.
fn floorless_gate<S: GateSite>(permits: usize) -> Arc<CpuGate<S>> {
    Arc::new(CpuGate::new(
        CpuGateConfig {
            permits,
            inline_floor_bytes: 0,
            eval_floor_samples: 0,
        },
        Arc::new(InstantClock::new()),
    ))
}

/// A job that announces `id` and then parks until `release`'s sender is
/// dropped. Dropping the sender, not sending on it, is the release, so the
/// test thread never blocks handing it over.
fn parked_job(
    id: u32,
    began: UnboundedSender<u32>,
    release: mpsc::Receiver<()>,
) -> impl FnOnce() -> u32 + Send + 'static {
    move || {
        let _ = began.send(id);
        let _ = release.recv();
        id
    }
}

/// Yields until `gate.queued()` reaches `expected`, failing if any job
/// announces a start in the meantime.
async fn wait_until_queued<S: GateSite>(
    gate: &CpuGate<S>,
    began: &mut UnboundedReceiver<u32>,
    expected: u64,
    why: &str,
) {
    loop {
        match began.try_recv() {
            Ok(id) => panic!("job {id} started: {why}"),
            Err(TryRecvError::Empty) => {}
            Err(TryRecvError::Disconnected) => panic!("every job sender dropped: {why}"),
        }
        if gate.queued() == expected {
            return;
        }
        tokio::task::yield_now().await;
    }
}

/// A gated job runs on the blocking pool, so a job parked mid-decode leaves
/// the runtime's only thread free to finish a concurrent task.
///
/// On a `current_thread` runtime there is one async thread. If the job ran on
/// it, the parked job would hold that thread, the test's own `recv().await`
/// could never be polled again, and the watchdog would fire.
#[test]
fn gate_job_does_not_block_a_concurrent_task() {
    run_with_watchdog(
        WATCHDOG,
        || {
            format!(
                "test hung for {WATCHDOG:?}: the gated job likely ran on the runtime thread \
                 instead of the blocking pool (ADR-1702 decision 2)"
            )
        },
        || {
            current_thread_runtime().block_on(async {
                let gate = floorless_gate::<ReadSite>(1);
                let (began_tx, mut began_rx) = unbounded_channel();
                let (release_tx, release_rx) = mpsc::channel::<()>();

                let job_gate = Arc::clone(&gate);
                let job = tokio::spawn(async move {
                    job_gate
                        .run(
                            ReadSite::CatalogPart,
                            JobSize::Bytes(1 << 20),
                            parked_job(1, began_tx, release_rx),
                        )
                        .await
                });

                assert_eq!(began_rx.recv().await, Some(1));
                let probe = tokio::spawn(async { 7u32 }).await.unwrap();
                assert_eq!(
                    probe, 7,
                    "the concurrent task completes while the job is parked"
                );
                assert_eq!(gate.running(), 1);

                drop(release_tx);
                assert_eq!(job.await.unwrap(), Ok(1));
                assert_eq!(gate.running(), 0);
            });
        },
    );
}

/// `permits + 1` parked jobs: exactly `permits` run and the extra one queues.
#[test]
fn gate_caps_running_jobs() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} waiting for the extra job to queue"),
        || {
            current_thread_runtime().block_on(async {
                const PERMITS: usize = 2;
                let gate = floorless_gate::<WriteSite>(PERMITS);
                let (began_tx, mut began_rx) = unbounded_channel();

                let mut releases = Vec::new();
                let mut jobs = Vec::new();
                for id in 0..=PERMITS as u32 {
                    let (release_tx, release_rx) = mpsc::channel::<()>();
                    releases.push(release_tx);
                    let job_gate = Arc::clone(&gate);
                    let job = parked_job(id, began_tx.clone(), release_rx);
                    jobs.push(tokio::spawn(async move {
                        job_gate
                            .run(WriteSite::MetricsFlush, JobSize::Bytes(u64::MAX), job)
                            .await
                    }));
                }

                let mut started = HashSet::new();
                for _ in 0..PERMITS {
                    started.insert(began_rx.recv().await.unwrap());
                }
                assert_eq!(started.len(), PERMITS);
                wait_until_queued(
                    &gate,
                    &mut began_rx,
                    1,
                    "a job beyond the permit count must queue, not run",
                )
                .await;

                assert_eq!(gate.running(), PERMITS as u64);
                assert_eq!(gate.queued(), 1);

                drop(releases);
                for job in jobs {
                    assert!(job.await.unwrap().is_ok());
                }
                let snapshot = gate.snapshot();
                assert_eq!(snapshot.running, 0);
                assert_eq!(snapshot.queued, 0);
                assert_eq!(snapshot.wait_count, 3);
                assert_eq!(snapshot.run_count, 3);
                let flush = snapshot.sites[WriteSite::MetricsFlush.index()];
                assert_eq!(
                    (flush.site, flush.jobs, flush.inline),
                    (WriteSite::MetricsFlush, 3, 0)
                );
            });
        },
    );
}

/// Dropping the waiter of a running job does not free its permit: `running`
/// is unchanged, a new job queues behind it, and only the job's own return
/// lets the new job start. The job is then counted as abandoned.
#[test]
fn dropped_waiter_keeps_its_permit_until_the_job_returns() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} after dropping a running job's waiter"),
        || {
            current_thread_runtime().block_on(async {
                let gate = floorless_gate::<ReadSite>(1);
                let (began_tx, mut began_rx) = unbounded_channel();
                let (release_tx, release_rx) = mpsc::channel::<()>();

                let job_gate = Arc::clone(&gate);
                let job = parked_job(1, began_tx.clone(), release_rx);
                let first = tokio::spawn(async move {
                    job_gate
                        .run(ReadSite::LogBlock, JobSize::Bytes(u64::MAX), job)
                        .await
                });
                assert_eq!(began_rx.recv().await, Some(1));

                first.abort();
                assert!(first.await.unwrap_err().is_cancelled());
                assert_eq!(
                    gate.running(),
                    1,
                    "the dropped waiter's job still holds its permit"
                );
                assert_eq!(gate.abandoned(), 0, "the job has not returned yet");

                let job_gate = Arc::clone(&gate);
                let began = began_tx.clone();
                let second = tokio::spawn(async move {
                    job_gate
                        .run(ReadSite::LogBlock, JobSize::Bytes(u64::MAX), move || {
                            let _ = began.send(2);
                            2
                        })
                        .await
                });
                wait_until_queued(
                    &gate,
                    &mut began_rx,
                    1,
                    "the new job must stay queued while the abandoned job runs",
                )
                .await;
                assert_eq!(gate.running(), 1);

                drop(release_tx);
                assert_eq!(second.await.unwrap(), Ok(2));
                assert_eq!(began_rx.recv().await, Some(2));
                assert_eq!(gate.abandoned(), 1);
                assert_eq!(gate.running(), 0);
                assert_eq!(gate.queued(), 0);
            });
        },
    );
}

/// A waiter dropped while it is still queued never runs its job.
#[test]
fn waiter_dropped_while_queued_never_runs() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} after dropping a queued waiter"),
        || {
            current_thread_runtime().block_on(async {
                let gate = floorless_gate::<ReadSite>(1);
                let (began_tx, mut began_rx) = unbounded_channel();
                let (release_tx, release_rx) = mpsc::channel::<()>();

                let job_gate = Arc::clone(&gate);
                let job = parked_job(1, began_tx.clone(), release_rx);
                let first = tokio::spawn(async move {
                    job_gate
                        .run(ReadSite::Scrub, JobSize::Bytes(u64::MAX), job)
                        .await
                });
                assert_eq!(began_rx.recv().await, Some(1));

                let ran = Arc::new(AtomicBool::new(false));
                let job_gate = Arc::clone(&gate);
                let job_ran = Arc::clone(&ran);
                let queued = tokio::spawn(async move {
                    job_gate
                        .run(ReadSite::Scrub, JobSize::Bytes(u64::MAX), move || {
                            job_ran.store(true, Ordering::SeqCst);
                        })
                        .await
                });
                wait_until_queued(&gate, &mut began_rx, 1, "the second job must queue").await;
                queued.abort();
                assert!(queued.await.unwrap_err().is_cancelled());
                assert_eq!(gate.queued(), 0);

                drop(release_tx);
                assert_eq!(first.await.unwrap(), Ok(1));
                assert!(
                    !ran.load(Ordering::SeqCst),
                    "a waiter dropped in the queue ran"
                );
                let snapshot = gate.snapshot();
                assert_eq!(snapshot.sites[ReadSite::Scrub.index()].jobs, 1);
                assert_eq!(snapshot.wait_count, 1);
                assert_eq!(snapshot.abandoned, 0);
            });
        },
    );
}

/// Below the floor a job runs on the calling thread and counts as inline; at
/// the floor it goes through the gate and counts as a job. The byte floor and
/// the sample floor are separate settings.
#[test]
fn job_below_the_floor_runs_inline_and_counts_as_inline() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running inline jobs"),
        || {
            current_thread_runtime().block_on(async {
                let gate = CpuGate::<ReadSite>::new(
                    CpuGateConfig::with_permits(1),
                    Arc::new(InstantClock::new()),
                );
                let caller = std::thread::current().id();
                let on_thread = |size| {
                    let gate = &gate;
                    async move {
                        gate.run(ReadSite::SegmentSection, size, || {
                            std::thread::current().id()
                        })
                        .await
                        .unwrap()
                    }
                };

                assert_eq!(
                    on_thread(JobSize::Bytes(DEFAULT_INLINE_FLOOR_BYTES - 1)).await,
                    caller
                );
                assert_eq!(
                    on_thread(JobSize::Samples(DEFAULT_EVAL_FLOOR_SAMPLES - 1)).await,
                    caller
                );
                assert_ne!(
                    on_thread(JobSize::Bytes(DEFAULT_INLINE_FLOOR_BYTES)).await,
                    caller
                );
                assert_ne!(
                    on_thread(JobSize::Samples(DEFAULT_EVAL_FLOOR_SAMPLES)).await,
                    caller
                );

                let snapshot = gate.snapshot();
                let site = snapshot.sites[ReadSite::SegmentSection.index()];
                assert_eq!((site.inline, site.jobs), (2, 2));
                assert_eq!(snapshot.wait_count, 2, "inline runs take no permit");
                assert_eq!(snapshot.run_count, 2);
                let other_sites: u64 = snapshot
                    .sites
                    .iter()
                    .filter(|entry| entry.site != ReadSite::SegmentSection)
                    .map(|entry| entry.jobs + entry.inline)
                    .sum();
                assert_eq!(other_sites, 0);
            });
        },
    );
}

/// `run_permitted` ignores the floor: a job far below it still leaves the
/// calling thread, holds a permit while it runs, queues while the permits are
/// taken, and counts as a job at its site, never as inline. `run` on the same
/// gate keeps its floor, and `runs_inline` reports the choice `run` makes.
#[test]
fn run_permitted_takes_a_permit_whatever_the_size() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running permitted jobs"),
        || {
            current_thread_runtime().block_on(async {
                let gate = Arc::new(CpuGate::<WriteSite>::new(
                    CpuGateConfig::with_permits(1),
                    Arc::new(InstantClock::new()),
                ));
                assert!(gate.runs_inline(JobSize::Bytes(0)));
                assert!(!gate.runs_inline(JobSize::Bytes(DEFAULT_INLINE_FLOOR_BYTES)));
                assert_eq!(gate.free_permits(), 1);

                let caller = std::thread::current().id();
                let (began_tx, mut began_rx) = unbounded_channel();
                let (release_tx, release_rx) = mpsc::channel::<()>();
                let first_gate = Arc::clone(&gate);
                let first = tokio::spawn(async move {
                    first_gate
                        .run_permitted(WriteSite::LogFlush, move || {
                            let on = std::thread::current().id();
                            let _ = began_tx.send(0);
                            let _ = release_rx.recv();
                            on
                        })
                        .await
                });
                assert_eq!(began_rx.recv().await, Some(0));
                assert_eq!(gate.running(), 1);
                assert_eq!(gate.free_permits(), 0, "the running job holds the permit");

                let second_gate = Arc::clone(&gate);
                let second = tokio::spawn(async move {
                    second_gate
                        .run_permitted(WriteSite::LogFlush, || std::thread::current().id())
                        .await
                });
                while gate.queued() != 1 {
                    tokio::task::yield_now().await;
                }
                drop(release_tx);
                assert_ne!(first.await.unwrap().unwrap(), caller);
                assert_ne!(second.await.unwrap().unwrap(), caller);
                assert_eq!(gate.free_permits(), 1);

                let inline = gate
                    .run(WriteSite::LogFlush, JobSize::Bytes(0), || {
                        std::thread::current().id()
                    })
                    .await
                    .unwrap();
                assert_eq!(inline, caller, "run keeps its floor");

                let snapshot = gate.snapshot();
                let site = snapshot.sites[WriteSite::LogFlush.index()];
                assert_eq!((site.jobs, site.inline), (2, 1));
                assert_eq!(snapshot.wait_count, 2);
                assert_eq!(snapshot.run_count, 2);
            });
        },
    );
}

/// `run_claimed` calls its claim only once it holds a permit. A claim that
/// finds nothing releases the permit at once and counts nothing: no job, no
/// wait, no run, nothing inline. A claim that returns a job runs it on the
/// blocking pool, counted as `run_permitted` counts it.
#[test]
fn run_claimed_counts_only_claimed_jobs() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running claimed jobs"),
        || {
            current_thread_runtime().block_on(async {
                let gate = floorless_gate::<WriteSite>(1);
                let (began_tx, mut began_rx) = unbounded_channel();
                let (release_tx, release_rx) = mpsc::channel::<()>();
                let parked = tokio::spawn({
                    let gate = Arc::clone(&gate);
                    async move {
                        gate.run_permitted(
                            WriteSite::OtapDecode,
                            parked_job(0, began_tx, release_rx),
                        )
                        .await
                    }
                });
                assert_eq!(began_rx.recv().await, Some(0));

                let claimed_while_held = Arc::new(AtomicBool::new(false));
                let empty = tokio::spawn({
                    let gate = Arc::clone(&gate);
                    let claimed_while_held = Arc::clone(&claimed_while_held);
                    async move {
                        gate.run_claimed(WriteSite::LogFlush, || {
                            claimed_while_held.store(gate.free_permits() == 0, Ordering::SeqCst);
                            None::<fn() -> u32>
                        })
                        .await
                    }
                });
                while gate.queued() != 1 {
                    tokio::task::yield_now().await;
                }
                drop(release_tx);
                assert_eq!(parked.await.unwrap().unwrap(), 0);
                assert_eq!(empty.await.unwrap().unwrap(), None);
                assert!(
                    claimed_while_held.load(Ordering::SeqCst),
                    "the claim runs while the permit is held"
                );
                assert_eq!(gate.free_permits(), 1, "the unused permit is released");
                let snapshot = gate.snapshot();
                let site = snapshot.sites[WriteSite::LogFlush.index()];
                assert_eq!((site.jobs, site.inline), (0, 0), "an empty claim is no job");
                assert_eq!(
                    (snapshot.wait_count, snapshot.run_count),
                    (1, 1),
                    "only the parked job's wait and run"
                );

                let caller = std::thread::current().id();
                let ran = gate
                    .run_claimed(WriteSite::LogFlush, || Some(|| std::thread::current().id()))
                    .await
                    .unwrap()
                    .expect("a claimed job runs");
                assert_ne!(ran, caller, "a claimed job leaves the calling thread");
                let snapshot = gate.snapshot();
                let site = snapshot.sites[WriteSite::LogFlush.index()];
                assert_eq!((site.jobs, site.inline), (1, 0));
                assert_eq!((snapshot.wait_count, snapshot.run_count), (2, 2));
                assert_eq!((snapshot.running, snapshot.queued), (0, 0));
                assert_eq!(gate.free_permits(), 1);
            });
        },
    );
}

/// The gate reports the byte floor it was built with. `with_permits` builds
/// it with the 256 KiB codec floor the read gate keeps; the write gate's
/// default is 1 MiB.
#[test]
fn gate_reports_its_inline_floor() {
    let clock: Arc<dyn MonotonicClock> = Arc::new(InstantClock::new());
    let stock = CpuGate::<ReadSite>::new(CpuGateConfig::with_permits(1), Arc::clone(&clock));
    assert_eq!(stock.inline_floor_bytes(), 256 * 1024);
    assert_eq!(stock.inline_floor_bytes(), DEFAULT_INLINE_FLOOR_BYTES);
    assert_eq!(DEFAULT_WRITE_INLINE_FLOOR_BYTES, 1_048_576);
    let raised = CpuGate::<WriteSite>::new(
        CpuGateConfig {
            inline_floor_bytes: DEFAULT_WRITE_INLINE_FLOOR_BYTES,
            ..CpuGateConfig::with_permits(1)
        },
        clock,
    );
    assert_eq!(raised.inline_floor_bytes(), 1_048_576);
}

/// A panicking job is an error for its caller, and its permit comes back.
#[test]
fn panicking_job_is_an_error_and_releases_its_permit() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?}: a panicked job kept its permit"),
        || {
            current_thread_runtime().block_on(async {
                let gate = floorless_gate::<WriteSite>(1);
                let failed = gate
                    .run(WriteSite::OtapDecode, JobSize::Bytes(1), || -> u32 {
                        panic!("decode panicked")
                    })
                    .await;
                assert_eq!(failed, Err(CpuGateError::Panicked));
                assert_eq!(gate.running(), 0);
                assert_eq!(gate.abandoned(), 0);
                let next = gate
                    .run(WriteSite::OtapDecode, JobSize::Bytes(1), || 3)
                    .await;
                assert_eq!(next, Ok(3));
                assert_eq!(gate.snapshot().run_count, 2);
            });
        },
    );
}

/// A job below the floor that panics is the same error as a gated one: the
/// caller sees `Err(Panicked)` whatever the job's size, never an unwind.
#[test]
fn panicking_inline_job_is_an_error_not_an_unwind() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running an inline panic"),
        || {
            current_thread_runtime().block_on(async {
                let gate = CpuGate::<ReadSite>::new(
                    CpuGateConfig::with_permits(1),
                    Arc::new(InstantClock::new()),
                );
                let failed = gate
                    .run(
                        ReadSite::SegmentSection,
                        JobSize::Bytes(DEFAULT_INLINE_FLOOR_BYTES - 1),
                        || -> u32 { panic!("inline decode panicked") },
                    )
                    .await;
                assert_eq!(failed, Err(CpuGateError::Panicked));
                let snapshot = gate.snapshot();
                let site = snapshot.sites[ReadSite::SegmentSection.index()];
                assert_eq!((site.inline, site.jobs), (1, 0));
                assert_eq!(snapshot.wait_count, 0, "an inline run takes no permit");
            });
        },
    );
}

/// Returns 0, 10, 20, ... on successive reads.
struct StepClock(AtomicU64);

impl MonotonicClock for StepClock {
    fn now_nanos(&self) -> u64 {
        self.0.fetch_add(10, Ordering::SeqCst)
    }
}

/// One uncontended job reads the clock six times in a fixed order: wait
/// start, wait end, handoff, run start, run end, resume. Run start ends the
/// handoff and run end starts the post-return time.
#[test]
fn wait_and_run_times_come_from_the_injected_clock() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running one job"),
        || {
            current_thread_runtime().block_on(async {
                let gate = CpuGate::<ReadSite>::new(
                    CpuGateConfig {
                        permits: 1,
                        inline_floor_bytes: 0,
                        eval_floor_samples: 0,
                    },
                    Arc::new(StepClock(AtomicU64::new(0))),
                );
                assert_eq!(
                    gate.run(ReadSite::Fold, JobSize::Bytes(0), || 1).await,
                    Ok(1)
                );
                let snapshot = gate.snapshot();
                assert_eq!((snapshot.wait_nanos_sum, snapshot.wait_count), (10, 1));
                assert_eq!((snapshot.run_nanos_sum, snapshot.run_count), (10, 1));
                let fold = snapshot.sites[ReadSite::Fold.index()];
                assert_eq!((fold.handoff_nanos_sum, fold.handoff_count), (10, 1));
                assert_eq!((fold.return_nanos_sum, fold.return_count), (10, 1));
            });
        },
    );
}

/// Reads 0, 10, 20, ... like [`StepClock`], plus `JUMP` from read `jump_at`
/// on, so exactly one interval of the gate's fixed read order grows by `JUMP`.
struct JumpClock {
    reads: AtomicU64,
    jump_at: u64,
}

const JUMP: u64 = 1_000;
/// Reads of one uncontended job, in order.
const READ_RUN_START: u64 = 3;
const READ_RESUME: u64 = 5;

impl MonotonicClock for JumpClock {
    fn now_nanos(&self) -> u64 {
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        read * 10 + if read >= self.jump_at { JUMP } else { 0 }
    }
}

/// Runs one uncontended job on `site` under a [`JumpClock`] and returns the
/// snapshot.
fn one_job_with_jump(jump_at: u64, site: WriteSite) -> CpuGateSnapshot<WriteSite> {
    current_thread_runtime().block_on(async {
        let gate = CpuGate::<WriteSite>::new(
            CpuGateConfig {
                permits: 1,
                inline_floor_bytes: 0,
                eval_floor_samples: 0,
            },
            Arc::new(JumpClock {
                reads: AtomicU64::new(0),
                jump_at,
            }),
        );
        assert_eq!(gate.run(site, JobSize::Bytes(0), || 1).await, Ok(1));
        gate.snapshot()
    })
}

/// A clock jump from the run-start read on, the fourth read of one job's
/// fixed order, adds to the site's handoff sum and to no other sum. Which
/// thread takes that read is pinned by
/// `handoff_and_resume_stamps_are_taken_on_the_caller_thread`.
#[test]
fn delay_before_the_job_starts_lands_in_handoff_only() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running one job"),
        || {
            let snapshot = one_job_with_jump(READ_RUN_START, WriteSite::OtapDecode);
            let site = snapshot.sites[WriteSite::OtapDecode.index()];
            assert_eq!(
                (site.handoff_nanos_sum, site.handoff_count),
                (10 + JUMP, 1),
                "the handoff delay is the handoff"
            );
            assert_eq!(
                (site.return_nanos_sum, site.return_count),
                (10, 1),
                "the handoff delay is not post-return"
            );
            assert_eq!(snapshot.wait_nanos_sum, 10, "nor permit wait");
            assert_eq!(snapshot.run_nanos_sum, 10, "nor run time");
            let other_sites: u64 = snapshot
                .sites
                .iter()
                .filter(|entry| entry.site != WriteSite::OtapDecode)
                .map(|entry| entry.handoff_count + entry.return_count)
                .sum();
            assert_eq!(other_sites, 0);
        },
    );
}

/// A clock jump at the resume read, the sixth and last read of one job's
/// fixed order, adds to the site's post-return sum and to no other sum. Which
/// thread takes that read is pinned by
/// `handoff_and_resume_stamps_are_taken_on_the_caller_thread`.
#[test]
fn delay_before_the_caller_resumes_lands_in_post_return_only() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running one job"),
        || {
            let snapshot = one_job_with_jump(READ_RESUME, WriteSite::LogFlush);
            let site = snapshot.sites[WriteSite::LogFlush.index()];
            assert_eq!(
                (site.return_nanos_sum, site.return_count),
                (10 + JUMP, 1),
                "the resume delay is post-return"
            );
            assert_eq!(
                (site.handoff_nanos_sum, site.handoff_count),
                (10, 1),
                "the resume delay is not the handoff"
            );
            assert_eq!(snapshot.wait_nanos_sum, 10, "nor permit wait");
            assert_eq!(snapshot.run_nanos_sum, 10, "nor run time");
        },
    );
}

/// Records the thread that takes each read, and returns 0, 10, 20, ...
struct ThreadClock {
    reads: Mutex<Vec<std::thread::ThreadId>>,
}

impl MonotonicClock for ThreadClock {
    fn now_nanos(&self) -> u64 {
        let mut reads = self.reads.lock().unwrap();
        reads.push(std::thread::current().id());
        (reads.len() as u64 - 1) * 10
    }
}

/// The wait, handoff and resume stamps are taken on the caller's runtime
/// thread, and the run start and run end stamps on another thread, the
/// blocking pool's. So the handoff starts before `spawn_blocking` and the
/// post-return time ends after `handle.await`, not inside the job.
#[test]
fn handoff_and_resume_stamps_are_taken_on_the_caller_thread() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running one job"),
        || {
            let clock = Arc::new(ThreadClock {
                reads: Mutex::new(Vec::new()),
            });
            let caller = current_thread_runtime().block_on({
                let clock = Arc::clone(&clock);
                async move {
                    let gate = CpuGate::<WriteSite>::new(
                        CpuGateConfig {
                            permits: 1,
                            inline_floor_bytes: 0,
                            eval_floor_samples: 0,
                        },
                        clock,
                    );
                    let caller = std::thread::current().id();
                    assert_eq!(
                        gate.run(WriteSite::LogFlush, JobSize::Bytes(0), || 1).await,
                        Ok(1)
                    );
                    caller
                }
            });
            let reads = clock.reads.lock().unwrap().clone();
            let on_caller: Vec<bool> = reads.iter().map(|&thread| thread == caller).collect();
            assert_eq!(
                on_caller,
                [true, true, true, false, false, true],
                "wait start, wait end, handoff on the caller; run start, run end \
                 off it; resume on the caller"
            );
            assert_eq!(reads[3], reads[4], "run start and run end share a thread");
        },
    );
}

/// An inline job records neither time. A gated job that panics records its
/// handoff, since it started, and no post-return, since nothing returned.
#[test]
fn inline_records_neither_and_a_panic_records_only_handoff() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} running an inline and a panicking job"),
        || {
            current_thread_runtime().block_on(async {
                let gate = CpuGate::<ReadSite>::new(
                    CpuGateConfig::with_permits(1),
                    Arc::new(StepClock(AtomicU64::new(0))),
                );
                let inline = gate.run(ReadSite::LogBlock, JobSize::Bytes(0), || 1).await;
                assert_eq!(inline, Ok(1));
                let panicked = gate
                    .run(
                        ReadSite::LogPostings,
                        JobSize::Bytes(DEFAULT_INLINE_FLOOR_BYTES),
                        || -> u32 { panic!("decode panicked") },
                    )
                    .await;
                assert_eq!(panicked, Err(CpuGateError::Panicked));

                let snapshot = gate.snapshot();
                let inline_site = snapshot.sites[ReadSite::LogBlock.index()];
                assert_eq!(inline_site.inline, 1);
                assert_eq!(
                    (inline_site.handoff_count, inline_site.return_count),
                    (0, 0),
                    "an inline job records neither time"
                );
                let panicked_site = snapshot.sites[ReadSite::LogPostings.index()];
                assert_eq!(
                    (panicked_site.handoff_nanos_sum, panicked_site.handoff_count),
                    (10, 1),
                    "a started job that panics records its handoff"
                );
                assert_eq!(
                    (panicked_site.return_nanos_sum, panicked_site.return_count),
                    (0, 0),
                    "a panicked job records no post-return"
                );
            });
        },
    );
}

/// A job whose caller stopped waiting records its handoff and no
/// post-return: nobody resumed.
#[test]
fn abandoned_job_records_handoff_and_no_post_return() {
    run_with_watchdog(
        WATCHDOG,
        || format!("test hung for {WATCHDOG:?} after dropping a running job's waiter"),
        || {
            current_thread_runtime().block_on(async {
                let gate = floorless_gate::<ReadSite>(1);
                let (began_tx, mut began_rx) = unbounded_channel();
                let (release_tx, release_rx) = mpsc::channel::<()>();

                let job_gate = Arc::clone(&gate);
                let job = parked_job(1, began_tx, release_rx);
                let first = tokio::spawn(async move {
                    job_gate
                        .run(ReadSite::Compaction, JobSize::Bytes(u64::MAX), job)
                        .await
                });
                assert_eq!(began_rx.recv().await, Some(1));
                first.abort();
                assert!(first.await.unwrap_err().is_cancelled());

                drop(release_tx);
                let next = gate
                    .run(ReadSite::Fold, JobSize::Bytes(u64::MAX), || 2)
                    .await;
                assert_eq!(
                    next,
                    Ok(2),
                    "the next job runs once the abandoned one returns"
                );
                assert_eq!(gate.abandoned(), 1);

                let site = gate.snapshot().sites[ReadSite::Compaction.index()];
                assert_eq!(
                    (site.handoff_count, site.return_count),
                    (1, 0),
                    "an abandoned job records its handoff and no post-return"
                );
            });
        },
    );
}

#[test]
fn permits_are_floored_at_one_and_defaults_follow_the_adr() {
    let gate = CpuGate::<ReadSite>::new(
        CpuGateConfig::with_permits(0),
        Arc::new(InstantClock::new()),
    );
    assert_eq!(gate.permits(), 1);
    assert_eq!(gate.kind(), GateKind::Read);

    let cores_to_defaults: Vec<(usize, usize, usize)> = [0, 1, 2, 3, 4, 16]
        .into_iter()
        .map(|cores| {
            (
                cores,
                default_read_permits(cores),
                default_write_permits(cores),
            )
        })
        .collect();
    assert_eq!(
        cores_to_defaults,
        vec![
            (0, 1, 1),
            (1, 1, 1),
            (2, 2, 1),
            (3, 2, 1),
            (4, 3, 2),
            (16, 15, 8),
        ]
    );
}

/// The read default is 2 on 2 usable cores, otherwise `max(1, cores - 1)`.
#[test]
fn two_cores_default_to_two_read_permits() {
    let permits = [0, 1, 2, 3, 4, 8, 16].map(|cores| (cores, default_read_permits(cores)));
    assert_eq!(
        permits,
        [(0, 1), (1, 1), (2, 2), (3, 2), (4, 3), (8, 7), (16, 15)]
    );
}
