//! One clock for a started server, its [`MemoryStore`] and tokio's timers,
//! moved only by the test. Needs a current-thread runtime, which is what
//! `tokio::time::pause` accepts. Tests of this crate include it through
//! `stepped_clock.rs`, which adds the waits over HTTP; `ravel-cli`'s include it
//! alone with `#[path]`.

#![allow(dead_code, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_maintain::worker_set::{DEFAULT_LIVENESS_FACTOR, DEFAULT_UNIT_CONCURRENCY, WorkerSet};
use ravel_maintain::{Clock, FixedClock};
use ravel_object_store::memory::MemoryStore;
use ravel_server::ServerConfig;
use ravel_server::maintain::SharedClock;

/// Where every [`SteppedClock`] starts: a whole millisecond, so a store
/// modification time equals the clock reading it was made at, and years before
/// the wall clock, so a reading of the wall clock matches no expected value.
pub const T0_NS: i64 = 1_700_000_000 * 1_000_000_000;

/// The heartbeat interval of the servers under test. Tokio's clock also runs
/// between steps, so the interval is far longer than a test or a stall takes:
/// only a step makes a tick due.
pub const HEARTBEAT: Duration = Duration::from_secs(300);
pub const HEARTBEAT_NS: i64 = 300 * 1_000_000_000;

/// A maintenance interval that, with its 10% jitter, elapses once in every
/// step of [`HEARTBEAT`].
pub const PASS_INTERVAL: Duration = Duration::from_secs(240);

pub struct SteppedClock(FixedClock);

impl SteppedClock {
    /// A clock at [`T0_NS`], with `store`'s clock set to it.
    pub fn new(store: &MemoryStore) -> Self {
        let clock = SteppedClock(FixedClock::new(T0_NS));
        clock.set_store(store);
        clock
    }

    /// The handle a `MaintenanceTaskConfig` carries.
    pub fn shared(&self) -> SharedClock {
        SharedClock(Arc::new(self.0.clone()))
    }

    /// `config` with its maintenance loop on this clock: a heartbeat and a pass
    /// in every step of [`HEARTBEAT`], and no scrub tick, which would read the
    /// registry too, before an hour has passed.
    pub fn drive(&self, mut config: ServerConfig) -> ServerConfig {
        config.maintain.clock = self.shared();
        config.maintain.interval = PASS_INTERVAL;
        config.maintain.heartbeat_interval = HEARTBEAT;
        config.scrub_period = Duration::from_secs(7 * 86_400);
        config
    }

    /// A worker of the test's own, started now, on the servers' heartbeat
    /// interval.
    pub fn worker(&self) -> WorkerSet {
        WorkerSet::new(
            self.now_ns(),
            HEARTBEAT,
            DEFAULT_LIVENESS_FACTOR,
            DEFAULT_UNIT_CONCURRENCY,
        )
    }

    pub fn now_ns(&self) -> i64 {
        self.0.now_ns()
    }

    fn set_store(&self, store: &MemoryStore) {
        let ms = u64::try_from(self.now_ns() / 1_000_000).expect("after the epoch");
        store.set_clock_ms(ms);
    }

    /// Move this clock, `store`'s and tokio's by `step`. No task runs between
    /// the three, so whatever the step makes due reads the new time.
    pub async fn advance(&self, store: &MemoryStore, step: Duration) {
        let step_ns = i64::try_from(step.as_nanos()).expect("a short step");
        self.0.set(self.now_ns() + step_ns);
        self.set_store(store);
        tokio::time::pause();
        tokio::time::advance(step).await;
        tokio::time::resume();
    }
}
