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

/// The slice of `--shutdown-timeout` kept for writing out the queue: a
/// twenty-fifth, 1 s at the default. `Running::shutdown` stops its own drain
/// this much early, so the ERROR line that reports an overrun still has time
/// to be written inside the timeout.
pub(crate) fn drain_reserve(shutdown_timeout: Duration) -> Duration {
    shutdown_timeout / 25
}

/// When the queue drain of a graceful shutdown gives up. `started` is when
/// `Running::shutdown` was called and `returned` when it came back.
///
/// `--shutdown-timeout` runs from the listener close signal, which `shutdown`
/// sends after `started`, and `shutdown` stops [`drain_reserve`] short of it,
/// so neither arm lands past it.
pub fn drain_deadline(started: Instant, returned: Instant, shutdown_timeout: Duration) -> Instant {
    (started + shutdown_timeout).max(returned + drain_reserve(shutdown_timeout))
}

/// Flush the trace exporter (ADR-0060 decision 7) and write out the queue,
/// giving up on the queue at `deadline`. Runs last in the process, so the
/// spans and lines of the shutdown itself are included.
///
/// Both calls block, so they run off the runtime's workers. They run
/// together, so that a slow collector does not use up the queue's time, and
/// the queue is drained once more for a line the flush itself logged.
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

    /// A shutdown that used little of its time leaves the rest to the queue.
    /// One that was cut off leaves the reserve, which ends exactly
    /// `--shutdown-timeout` after the close signal.
    #[test]
    fn the_drain_deadline_stays_inside_the_shutdown_timeout() {
        let timeout = crate::DEFAULT_SHUTDOWN_TIMEOUT;
        assert_eq!(drain_reserve(timeout), Duration::from_secs(1));

        let started = Instant::now();
        let quick = started + Duration::from_millis(600);
        assert_eq!(drain_deadline(started, quick, timeout), started + timeout);

        let close_signal = started + Duration::from_millis(2_500);
        let cut_off = close_signal + (timeout - drain_reserve(timeout));
        assert_eq!(
            drain_deadline(started, cut_off, timeout),
            close_signal + timeout
        );
    }
}
