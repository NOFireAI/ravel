//! One clock for a started server, its [`MemoryStore`] and tokio's timers,
//! moved only by the test, and the waits for what a move makes due. Needs a
//! current-thread runtime, which is what `tokio::time::pause` accepts.
//! Included with `#[path]` by each test binary that needs it.

#![allow(dead_code, clippy::expect_used)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use ravel_fleet::cluster_status::{ClusterStatus, Section};
use ravel_maintain::worker_set::{DEFAULT_LIVENESS_FACTOR, DEFAULT_UNIT_CONCURRENCY, WorkerSet};
use ravel_maintain::{Clock, FixedClock};
use ravel_object_store::fault::GateHandle;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, StoreMetrics};
use ravel_server::maintain::SharedClock;
use ravel_server::{Running, ServerConfig};
use uuid::Uuid;

/// The cluster status route on the admin listener.
pub const ROUTE: &str = "/api/v1/admin/cluster";

/// Where every [`SteppedClock`] starts: a whole millisecond, so a store
/// modification time equals the clock reading it was made at, and years before
/// the wall clock, so a reading of the wall clock matches no expected value.
pub const T0_NS: i64 = 1_700_000_000 * 1_000_000_000;

/// The heartbeat interval of the servers under test. Tokio's clock also runs
/// between steps, so the interval is far longer than a test or a stall takes:
/// only a step makes a tick due.
pub const HEARTBEAT: Duration = Duration::from_secs(300);
pub const HEARTBEAT_NS: i64 = 300 * 1_000_000_000;

/// The liveness window of a server on [`HEARTBEAT`], in heartbeats: a record
/// this old is live, and one a heartbeat older is not.
pub const WINDOW_BEATS: u32 = 3;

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

/// Start `config` over `store` as both handles, with the admin listener whose
/// cluster route the waits below read.
pub async fn start<S: ObjectStoreBackend + 'static>(
    config: ServerConfig,
    store: &Arc<S>,
) -> Running {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    ravel_server::start_with_admin_listener(
        config,
        backend.clone(),
        backend,
        Arc::new(StoreMetrics::default()),
        None,
        "127.0.0.1:0".parse().expect("loopback"),
    )
    .await
    .expect("server starts")
}

pub async fn stop(running: Running) {
    running.shutdown().await.expect("clean shutdown");
}

pub async fn get(addr: SocketAddr, path_and_query: &str) -> reqwest::Response {
    reqwest::get(format!("http://{addr}{path_and_query}"))
        .await
        .expect("request")
}

/// The answer to `ROUTE` plus `query`, decoded with the type the CLI reads it
/// with.
pub async fn cluster(running: &Running, query: &str) -> ClusterStatus {
    let addr = running.admin_addr.expect("an admin listener is bound");
    let response = get(addr, &format!("{ROUTE}{query}")).await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "application/json");
    response.json().await.expect("the answer decodes")
}

/// Poll the route until `ready`, for up to [`MAX_POLLS`] polls.
pub async fn wait_cluster(
    running: &Running,
    query: &str,
    what: &str,
    mut ready: impl FnMut(&ClusterStatus) -> bool,
) -> ClusterStatus {
    let mut last = None;
    for _ in 0..MAX_POLLS {
        let status = cluster(running, query).await;
        if ready(&status) {
            return status;
        }
        last = Some(status);
        tokio::time::sleep(POLL_PAUSE).await;
    }
    panic!("waiting for {what}; last answer: {last:#?}");
}

/// Whether the section holds a read made at `now` that succeeded.
pub fn read_now<T>(section: &Section<T>, now: i64) -> bool {
    matches!(section, Section::Ok { read_unix_ns, .. } if *read_unix_ns == now)
}

/// Wait until each of `servers` has read the registry at the clock's time.
pub async fn registry_current(clock: &SteppedClock, servers: &[&Running]) {
    for server in servers {
        wait_cluster(server, "", "a registry read at this instant", |status| {
            read_now(&status.maintain_workers, clock.now_ns())
        })
        .await;
    }
}

/// Wait until each of `servers` has finished a maintenance pass at the clock's
/// time.
pub async fn pass_current(clock: &SteppedClock, servers: &[&Running]) {
    for server in servers {
        wait_cluster(server, "", "a pass at this instant", |status| {
            read_now(&status.ownership, clock.now_ns())
        })
        .await;
    }
}

/// The id `running` registers under.
pub async fn process_id(running: &Running) -> Uuid {
    match cluster(running, "").await.responder {
        Section::Ok { content, .. } => content.id,
        other => panic!("no responder: {other:#?}"),
    }
}

/// Move one heartbeat interval on, and wait until each of `servers` has made
/// its heartbeat tick and its maintenance pass at the new time. Their ticks at
/// the old time must have finished.
///
/// A pass publishes its enumeration, writes its memo snapshot and then arms its
/// timer, and the next step can come as soon as the first of these is seen. So
/// `store` must not hold or delay that PUT: the step would then come before
/// the timer is armed, and the pass would not run at the new time.
pub async fn step(clock: &SteppedClock, store: &MemoryStore, servers: &[&Running]) {
    clock.advance(store, HEARTBEAT).await;
    for server in servers {
        wait_cluster(server, "", "a tick and a pass at this instant", |status| {
            read_now(&status.maintain_workers, clock.now_ns())
                && read_now(&status.ownership, clock.now_ns())
        })
        .await;
    }
}
