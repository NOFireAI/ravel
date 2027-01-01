//! Stopping a started server on tokio's clock: the log of its tasks, the
//! virtual `--shutdown-timeout`, and a query whose audit record it must not lose.
//! Included with `#[path]` beside `stepped_clock.rs`, whose clock and waits it
//! uses, by each test binary that needs it.

#![allow(dead_code, clippy::expect_used)]

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ravel_server::Running;
use ravel_server::service::QueryService;
use ravel_types::TenantId;
use tokio::task::JoinHandle;

use super::stepped_clock::{self, POLL_PAUSE, T0_NS};

/// `--shutdown-timeout` of every server here. Ten times the default, so a
/// stall of the test process does not use up a deadline, and shorter than a
/// heartbeat interval, so no heartbeat falls due inside a shutdown.
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(250);
/// A second past the instant the joins of the background tasks are given up: nine
/// tenths of [`SHUTDOWN_TIMEOUT`].
pub const PAST_THE_JOINS: Duration = Duration::from_secs(226);
/// In the one warning that names the tasks whose joins were given up.
pub const ABANDONED: &str = "abandoning their joins";

/// The WARN lines of this thread, which is where a `#[tokio::test]` runtime
/// runs every task of the servers.
#[derive(Clone, Default)]
pub struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl CapturedLog {
    pub fn install(&self) -> tracing::subscriber::DefaultGuard {
        let log = self.clone();
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(move || log.clone())
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .finish(),
        )
    }

    pub fn lines(&self, needle: &str) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().expect("log buffer lock"))
            .lines()
            .filter(|line| line.contains(needle))
            .map(str::to_string)
            .collect()
    }
}

impl io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Move tokio's timers on by `time`, and neither the servers' clock nor the
/// bucket's.
pub async fn elapse(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

/// Let the tasks that are ready run.
pub async fn settle() {
    for _ in 0..20 {
        tokio::time::sleep(POLL_PAUSE).await;
    }
}

/// Start `running`'s shutdown and return once its drain has started, which is
/// when its listeners are signalled closed.
pub async fn begin_stop(running: Running) -> JoinHandle<anyhow::Result<()>> {
    let addr = running.http_addr;
    let stopping = tokio::spawn(running.shutdown());
    for _ in 0..stepped_clock::MAX_POLLS {
        if tokio::net::TcpStream::connect(addr).await.is_err() {
            return stopping;
        }
        tokio::time::sleep(POLL_PAUSE).await;
    }
    panic!("the listener never closed");
}

/// The shutdown returned inside `--shutdown-timeout`: one cut off there is an
/// error.
pub async fn stopped_in_time(stopping: JoinHandle<anyhow::Result<()>>) {
    stopping
        .await
        .expect("the shutdown does not panic")
        .expect("no overrun of --shutdown-timeout");
}

/// One audited query of `tenant`. In the required audit mode it returns once
/// its audit record is durable.
pub async fn query(service: QueryService, tenant: &TenantId) -> bool {
    let instant = ravel_query::http::service::InstantRequest {
        query: "m".to_string(),
        time_ms: 0,
        min_tokens: Vec::new(),
        deadline: Duration::from_secs(3_600),
        allow_partial: false,
        now_ns: T0_NS,
        budgets: None,
    };
    service
        .promql_instant(tenant.hash(), &instant)
        .await
        .is_ok()
}
