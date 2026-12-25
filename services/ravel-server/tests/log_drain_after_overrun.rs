//! ADR-3853 F2: a shutdown that used all of `--shutdown-timeout` still leaves
//! the diagnostic log queue time to write its last line to a slow sink.
//!
//! One test alone in this file: it installs the process-global subscriber.
#![allow(clippy::expect_used)]

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ravel_server::{DEFAULT_SHUTDOWN_TIMEOUT, diagnostic_log};

/// A sink that takes a tenth of the 1 s budget for each line.
struct SlowSink(Arc<Mutex<Vec<u8>>>);

impl Write for SlowSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        std::thread::sleep(Duration::from_millis(100));
        self.0.lock().expect("sink").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_line_logged_after_an_overrun_reaches_a_slow_sink() {
    let written = Arc::new(Mutex::new(Vec::new()));
    let (guard, queue) = diagnostic_log::init_to(
        tracing_subscriber::EnvFilter::new("error"),
        None,
        SlowSink(written.clone()),
    )
    .expect("writer thread");

    let returned = Instant::now();
    let started = returned
        .checked_sub(DEFAULT_SHUTDOWN_TIMEOUT)
        .expect("a monotonic clock older than the timeout");
    tracing::error!("the drain overran");
    let deadline =
        diagnostic_log::drain_deadline(Some(started), returned, DEFAULT_SHUTDOWN_TIMEOUT);
    diagnostic_log::finish(guard, queue.clone(), deadline).await;

    assert_eq!(queue.dropped_lines(), 0);
    let written = written.lock().expect("sink");
    let text = String::from_utf8_lossy(&written);
    assert!(text.contains("the drain overran"), "written: {text:?}");
}
