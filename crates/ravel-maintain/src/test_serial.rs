//! The lock the unit tests take around this binary's process-wide counters.

/// Serializes the unit tests that move or read a process-wide counter one of
/// them asserts an exact delta or value of. `cargo test` runs a binary's
/// tests on threads of one process, so an increment from one test lands
/// inside another's before and after reads unless both hold this for the
/// whole test.
///
/// The counters it covers:
///
/// - the compaction pacing counters: deadline widened, deadline abandoned by
///   reason and admission deferred by reason;
/// - the compaction refused counter of the `geometry` reason;
/// - the compat publish refused counter of the `(family, reason)` pairs that
///   more than one unit test moves: `commit-record` and `rlog` with
///   `active_version_not_writable`, and `rseg` with `view_stale`;
/// - the refused count-index LIST counter of the logs signal.
///
/// A test that moves one of them takes the lock as well as a test that reads
/// it, before anything else it runs: an async test with `lock().await` and a
/// test with no runtime with `blocking_lock()`.
pub(crate) static COUNTER_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
