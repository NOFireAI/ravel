//! `init(filter, None)` installs the synchronous writer: no queue, and no
//! writer thread. One test in its own binary, because it installs the
//! process-global subscriber and reads the process's thread list.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used)]

use ravel_tracing_export::{DrainOutcome, init, init_queued_to};
use tracing_subscriber::EnvFilter;

/// Set in the child process, which installs the queued subscriber instead.
const QUEUED_CHILD: &str = "RAVEL_TEST_QUEUED_CHILD";

fn writer_threads() -> usize {
    std::fs::read_dir("/proc/self/task")
        .expect("list threads")
        .filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok())
        .filter(|name| name.trim_end() == "ravel-log-sink")
        .count()
}

/// The queued half runs in a child process, since a process installs one
/// global subscriber. It shows that the thread count this test reads as 0 is
/// 1 when a queue exists.
#[test]
fn init_without_otlp_makes_no_queue_and_no_writer_thread() {
    if std::env::var_os(QUEUED_CHILD).is_some() {
        let (_guard, queue) =
            init_queued_to(EnvFilter::new("info"), None, std::io::sink()).expect("writer thread");
        tracing::info!("queued");
        assert_eq!(
            queue.drain(std::time::Duration::from_secs(60)),
            DrainOutcome::Drained
        );
        assert_eq!(writer_threads(), 1);
        return;
    }

    let _guard = init(EnvFilter::new("info"), None);
    tracing::info!("written on this thread");
    assert_eq!(writer_threads(), 0);

    let child = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args([
            "--exact",
            "init_without_otlp_makes_no_queue_and_no_writer_thread",
        ])
        .env(QUEUED_CHILD, "1")
        .output()
        .expect("run the child");
    assert!(child.status.success(), "{child:?}");
}
