//! The process's diagnostic log queue (ADR-3853 F2): installed once by
//! `main`, read by `/metrics`, drained at exit.
//!
//! The query-audit pipeline does not pass through here. Its records are
//! object-store writes, and `--audit-mode required` still fails a query whose
//! record is not durable.

use std::io::Write;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use ravel_tracing_export::{ExportGuard, LogQueue, OtlpExportConfig};
use tracing_subscriber::EnvFilter;

/// Process-global like the subscriber it feeds: a process installs one.
static LOG_QUEUE: OnceLock<LogQueue> = OnceLock::new();

/// Install the process-wide subscriber with its `fmt` layer writing to stdout
/// through a bounded queue.
///
/// # Errors
///
/// The writer thread could not be started.
pub fn init(
    filter: EnvFilter,
    otlp: Option<OtlpExportConfig>,
) -> std::io::Result<(ExportGuard, LogQueue)> {
    init_to(filter, otlp, std::io::stdout())
}

/// [`init`] with the sink supplied by the caller, for tests.
///
/// # Errors
///
/// As [`init`].
pub fn init_to(
    filter: EnvFilter,
    otlp: Option<OtlpExportConfig>,
    sink: impl Write + Send + 'static,
) -> std::io::Result<(ExportGuard, LogQueue)> {
    let (guard, queue) = ravel_tracing_export::init_queued_to(filter, otlp, sink)?;
    // A second install panics in the line above, so the cell is empty here.
    let _ = LOG_QUEUE.set(queue.clone());
    Ok((guard, queue))
}

/// Diagnostic lines dropped so far (the `ravel_log_lines_dropped_total`
/// source). 0 in a process that installed no queue, such as a test that calls
/// `start` directly.
pub fn lines_dropped_total() -> u64 {
    LOG_QUEUE.get().map_or(0, LogQueue::dropped_lines)
}

/// The time the queue drain gets once the server's own work is over, whatever
/// that work used: the smaller of 1 s and a twenty-fifth of
/// `--shutdown-timeout`.
pub(crate) fn exit_drain_budget(shutdown_timeout: Duration) -> Duration {
    (shutdown_timeout / 25).min(Duration::from_secs(1))
}

/// When the queue drain at exit gives up. `shutdown_started` is when the
/// graceful shutdown began, `None` if the process never got that far, and
/// `returned` is when the server's work, the health listener's stop included,
/// was over.
///
/// The drain can use what the shutdown left of `--shutdown-timeout`, and gets
/// [`exit_drain_budget`] after `returned` in any case, so the lines of a
/// shutdown that overran can still be written. A refused startup gets that
/// budget alone.
pub fn drain_deadline(
    shutdown_started: Option<Instant>,
    returned: Instant,
    shutdown_timeout: Duration,
) -> Instant {
    let after_return = returned + exit_drain_budget(shutdown_timeout);
    shutdown_started.map_or(after_return, |started| {
        after_return.max(started + shutdown_timeout)
    })
}

/// Flush the trace exporter (ADR-0060 decision 7) and write out the queue,
/// giving up on the queue at `deadline`. Runs last in the process, so the
/// spans and lines of the shutdown itself are included.
///
/// Both calls block, so they run off the runtime's workers. They run
/// together, so that a slow collector does not use up the queue's time. The
/// queue is drained once more for a line the flush itself logged, inside the
/// same `deadline`.
pub async fn finish(trace_guard: ExportGuard, queue: LogQueue, deadline: Instant) {
    let drain = |queue: LogQueue| {
        tokio::task::spawn_blocking(move || {
            let _ = queue.drain(deadline.saturating_duration_since(Instant::now()));
        })
    };
    let flush = tokio::task::spawn_blocking(move || trace_guard.flush());
    // A `JoinError` here is a panic in a best-effort step; the process still
    // exits with the result it already has.
    let _ = tokio::join!(flush, drain(queue.clone()));
    let _ = drain(queue).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `(timeout, budget after the return)` at the smallest, the default and
    /// the largest timeout of interest.
    const CASES: [(Duration, Duration); 3] = [
        (Duration::from_secs(1), Duration::from_millis(40)),
        (Duration::from_secs(25), Duration::from_secs(1)),
        (Duration::from_secs(3_600), Duration::from_secs(1)),
    ];

    #[test]
    fn a_shutdown_that_returns_early_leaves_the_rest_of_the_timeout_to_the_drain() {
        let started = Instant::now();
        for (timeout, _) in CASES {
            let returned = started + timeout / 2;
            assert_eq!(
                drain_deadline(Some(started), returned, timeout),
                started + timeout
            );
        }
    }

    #[test]
    fn a_shutdown_that_returns_at_the_timeout_leaves_the_short_budget() {
        let started = Instant::now();
        for (timeout, budget) in CASES {
            let returned = started + timeout;
            assert_eq!(
                drain_deadline(Some(started), returned, timeout),
                returned + budget
            );
        }
    }

    #[test]
    fn a_startup_that_never_reached_shutdown_gets_the_short_budget_alone() {
        let returned = Instant::now();
        for (timeout, budget) in CASES {
            assert_eq!(drain_deadline(None, returned, timeout), returned + budget);
        }
    }
}
