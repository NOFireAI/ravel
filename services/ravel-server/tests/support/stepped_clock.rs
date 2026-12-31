//! One clock for a started server, its [`MemoryStore`] and tokio's timers,
//! moved only by the test. Needs a current-thread runtime, which is what
//! `tokio::time::pause` accepts.
//! Included with `#[path]` by each test binary that needs it.

#![allow(dead_code, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_maintain::{Clock, FixedClock};
use ravel_object_store::fault::GateHandle;
use ravel_object_store::memory::MemoryStore;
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

/// Polls before a wait gives up. The bound counts polls and not time, so a
/// stalled process does not use it up.
pub const MAX_POLLS: u32 = 3_000;
pub const POLL_PAUSE: Duration = Duration::from_millis(10);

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

/// Wait until `done`, for up to [`MAX_POLLS`] polls.
pub async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..MAX_POLLS {
        if done() {
            return;
        }
        tokio::time::sleep(POLL_PAUSE).await;
    }
    panic!("not reached within {MAX_POLLS} polls: {what}");
}

/// Wait until exactly one call is held in the store.
pub async fn wait_held(gate: &GateHandle, what: &str) {
    wait_until(what, || gate.held_count() == 1).await;
}

/// Let the one held call go on.
pub fn release(gate: &GateHandle) {
    let held = gate.held();
    assert_eq!(held.len(), 1, "one call is held");
    assert!(gate.release(held[0]), "the held call is released");
}
