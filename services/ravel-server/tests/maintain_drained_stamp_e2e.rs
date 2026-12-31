//! The drained stamp a maintaining process writes when it stops on purpose
//! (ADR-5812 decision 2), through `Running::shutdown` of started servers, which
//! is what SIGTERM calls in the binary.
//!
//! The server that is stopped has a store of its own over the shared bucket:
//! a [`FaultStore`] that holds or fails its calls, over a [`Recorder`] that logs
//! each call as it reaches the bucket. The order of the record's PUTs is read
//! from that log. The servers, the bucket and tokio's timers share one
//! [`SteppedClock`], and [`elapse`] moves tokio's timers alone, which is what the
//! shutdown deadlines run on.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/released_heartbeat.rs"]
mod released;
#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use prost::Message as _;
use ravel_commit::keys;
use ravel_fleet::cluster_status::{
    ClusterStatus, MaintainWorker, MaintainWorkerState, Section, WorkerUnits,
};
use ravel_maintain::query_audit::QUERY_AUDIT_SHARD;
use ravel_maintain::worker_set::{MaintainRecordKeys, heartbeat_key};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_proto::sys::v1::WorkerHeartbeat;
use ravel_server::service::QueryService;
use ravel_server::{FoldTaskConfig, Mode, Running, ServerConfig};
use ravel_types::{Signal, TenantId};
use tokio::task::JoinHandle;
use uuid::Uuid;

use stepped_clock::{
    HEARTBEAT, HEARTBEAT_NS, PASS_INTERVAL, POLL_PAUSE, SteppedClock, T0_NS, WINDOW_BEATS, cluster,
    pass_current, process_id, registry_current, start, step, stop, wait_held, wait_until,
};
use support::{SHARD_COUNT, WORKERS_PREFIX, sample_value, scrape};

const KEY: [u8; 32] = [7; 32];
const DRAINED: i64 = i64::MIN;
/// `--shutdown-timeout` of every server here. Ten times the default, so a
/// stall of the test process does not use up a deadline, and shorter than a
/// heartbeat interval, so no tick falls due inside a shutdown.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(250);
/// A second past the instant the joins of the three tasks are given up: nine
/// tenths of [`SHUTDOWN_TIMEOUT`].
const PAST_THE_JOINS: Duration = Duration::from_secs(226);
/// What bounds the drained stamp: a tenth of [`SHUTDOWN_TIMEOUT`].
const STAMP_BOUND: Duration = Duration::from_secs(25);
/// The prefix of the tenant listing every cycle of the three tasks starts with.
const TENANTS: &str = "t/";
const MEMO_PREFIX: &str = "sys/maintain/memo/";
const ABANDONED: &str = "abandoning their joins";

/// Logs each call that reaches the bucket, in order, and panics in the tenant
/// listing while told to.
struct Recorder {
    bucket: Arc<MemoryStore>,
    log: Mutex<Vec<(Op, String)>>,
    /// The stamps of the PUTs under [`WORKERS_PREFIX`].
    stamps: Mutex<Vec<i64>>,
    panic_in_cycles: AtomicBool,
}

type Store = Arc<FaultStore<Recorder>>;

/// A store over `bucket` for the one server that is stopped.
fn store_with(bucket: &Arc<MemoryStore>, plan: FaultPlan) -> Store {
    Arc::new(FaultStore::new(
        Recorder {
            bucket: bucket.clone(),
            log: Mutex::default(),
            stamps: Mutex::default(),
            panic_in_cycles: AtomicBool::new(false),
        },
        plan,
    ))
}

impl Recorder {
    fn note(&self, op: Op, key: &str) {
        self.log.lock().expect("log").push((op, key.to_string()));
    }

    fn log(&self) -> Vec<(Op, String)> {
        self.log.lock().expect("log").clone()
    }

    /// The stamps of this server's registry record, in the order the bucket
    /// applied them.
    fn stamps(&self) -> Vec<i64> {
        self.stamps.lock().expect("stamps").clone()
    }

    fn wrote_memo(&self) -> bool {
        let log = self.log.lock().expect("log");
        log.iter()
            .any(|(op, key)| *op == Op::Put && key.starts_with(MEMO_PREFIX))
    }

    fn list(&self, prefix: &str) {
        self.note(Op::List, prefix);
        if prefix == TENANTS && self.panic_in_cycles.load(Ordering::SeqCst) {
            panic!("injected discovery cycle panic (test)");
        }
    }
}

#[async_trait]
impl ObjectStoreBackend for Recorder {
    async fn put(&self, k: &str, d: Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.note(Op::Put, k);
        if k.starts_with(WORKERS_PREFIX) {
            let record = WorkerHeartbeat::decode(d.clone()).expect("a heartbeat");
            let mut stamps = self.stamps.lock().expect("stamps");
            stamps.push(record.heartbeat_unix_ns);
        }
        self.bucket.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        self.note(Op::Get, k);
        self.bucket.get(k, r).await
    }
    async fn put_multipart<'a>(
        &'a self,
        k: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.note(Op::Put, k);
        self.bucket.put_multipart(k).await
    }
    async fn head(&self, k: &str) -> Result<ObjectMeta, StoreError> {
        self.note(Op::Head, k);
        self.bucket.head(k).await
    }
    async fn list(&self, p: &str, t: Option<PageToken>) -> Result<ListPage, StoreError> {
        Recorder::list(self, p);
        self.bucket.list(p, t).await
    }
    async fn list_after(
        &self,
        p: &str,
        start_after: Option<&str>,
        t: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        Recorder::list(self, p);
        self.bucket.list_after(p, start_after, t).await
    }
    async fn list_delimited(&self, p: &str) -> Result<DelimitedList, StoreError> {
        Recorder::list(self, p);
        self.bucket.list_delimited(p).await
    }
    async fn delete(&self, k: &str) -> Result<(), StoreError> {
        self.note(Op::Delete, k);
        self.bucket.delete(k).await
    }
    fn capabilities(&self) -> Capabilities {
        self.bucket.capabilities()
    }
}

/// The WARN lines of this thread, which is where a `#[tokio::test]` runtime
/// runs every task of the servers.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl CapturedLog {
    fn install(&self) -> tracing::subscriber::DefaultGuard {
        let log = self.clone();
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(move || log.clone())
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .finish(),
        )
    }

    fn lines(&self, needle: &str) -> Vec<String> {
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

fn config(clock: &SteppedClock, mode: Mode, enabled: bool) -> ServerConfig {
    let keys = enabled.then(|| MaintainRecordKeys::from_file_keys(&[KEY]).expect("one key"));
    let mut config = clock.drive(support::config(mode, &tenant(), enabled, keys));
    config.shutdown_timeout = SHUTDOWN_TIMEOUT;
    config
}

fn tenant() -> TenantId {
    TenantId::new("drained")
}

/// A bucket with one tenant, and its clock.
async fn bucket() -> (Arc<MemoryStore>, SteppedClock) {
    let bucket = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&bucket);
    support::publish_segment(&bucket, &tenant()).await;
    (bucket, clock)
}

/// Move tokio's timers on by `time`, and neither the servers' clock nor the
/// bucket's.
async fn elapse(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

/// Let the tasks that are ready run.
async fn settle() {
    for _ in 0..20 {
        tokio::time::sleep(POLL_PAUSE).await;
    }
}

/// Start `running`'s shutdown and return once its drain has started, which is
/// when its listeners are signalled closed.
async fn begin_stop(running: Running) -> JoinHandle<anyhow::Result<()>> {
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
async fn stopped_in_time(stopping: JoinHandle<anyhow::Result<()>>) {
    stopping
        .await
        .expect("the shutdown does not panic")
        .expect("no overrun of --shutdown-timeout");
}

/// Release the one held call of `op`.
fn release(gate: &GateHandle, op: Op) {
    let held: Vec<u64> = gate
        .held_details()
        .into_iter()
        .filter(|(_, held, _)| *held == op)
        .map(|(id, _, _)| id)
        .collect();
    assert_eq!(held.len(), 1, "one {op:?} is held");
    assert!(gate.release(held[0]));
}

fn ok<T: std::fmt::Debug>(section: &Section<T>) -> &T {
    match section {
        Section::Ok { content, .. } => content,
        other => panic!("not ok: {other:#?}"),
    }
}

fn row(status: &ClusterStatus, id: Uuid) -> MaintainWorker {
    let workers = &ok(&status.maintain_workers).workers;
    let row = workers.iter().find(|worker| worker.id == id);
    row.unwrap_or_else(|| panic!("{id} is listed: {status:#?}"))
        .clone()
}

/// Whether a v0.41.0 reader at `now_ns` has the worker in its live set.
async fn live_for_a_released_reader(bucket: &MemoryStore, id: Uuid, now_ns: i64) -> bool {
    let record = bucket
        .get(&heartbeat_key(&id), GetRange::Full)
        .await
        .expect("the record");
    let record = released::admitted(&record.data, id.as_bytes(), &KEY)
        .expect("the released reader verifies the record");
    let window_ns = i64::from(WINDOW_BEATS) * HEARTBEAT_NS;
    !released::is_stale(now_ns, record.heartbeat_unix_ns, window_ns)
}

#[tokio::test]
async fn a_planned_stop_shows_the_worker_as_drained_with_its_version_and_mode() {
    let (bucket, clock) = bucket().await;
    let mut a_config = config(&clock, Mode::Maintain, true);
    a_config.maintain.advertised_address = Some("node-a.internal:4320".to_string());
    let a = start(a_config, &bucket).await;
    let b = start(config(&clock, Mode::Maintain, true), &bucket).await;
    registry_current(&clock, &[&a, &b]).await;
    step(&clock, &bucket, &[&a, &b]).await;
    let (a_id, b_id) = (process_id(&a).await, process_id(&b).await);
    let before = cluster(&b, "").await;
    assert_eq!(row(&before, a_id).state, MaintainWorkerState::Live);
    assert_eq!(ok(&before.ownership).share.workers.len(), 2);
    assert!(live_for_a_released_reader(&bucket, a_id, clock.now_ns()).await);

    stop(a).await;
    assert!(
        !live_for_a_released_reader(&bucket, a_id, clock.now_ns()).await,
        "a release that does not know the stamp drops it on the same read"
    );

    // One heartbeat, not the three of the window.
    step(&clock, &bucket, &[&b]).await;
    let after = cluster(&b, "").await;
    assert_eq!(
        row(&after, a_id),
        MaintainWorker {
            id: a_id,
            state: MaintainWorkerState::Drained,
            verified: true,
            started_unix_ns: Some(T0_NS),
            heartbeat_unix_ns: None,
            last_modified_unix_ns: None,
            age_ns: None,
            version: Some(env!("CARGO_PKG_VERSION").to_string()),
            mode: Some("maintain".to_string()),
            advertised_address: Some("node-a.internal:4320".to_string()),
            info_rejected: false,
        }
    );
    assert_eq!(ok(&after.maintain_workers).rejects, []);
    assert_eq!(
        ok(&after.ownership).share.workers,
        [WorkerUnits {
            id: b_id,
            units: 3 * u64::from(SHARD_COUNT)
        }],
        "the survivor owns every unit"
    );
    stop(b).await;
}

/// The stamp comes after the last request of a cycle that ends in time.
#[tokio::test]
async fn the_stamp_waits_for_a_cycle_that_ends_before_the_deadline() {
    let (bucket, clock) = bucket().await;
    let store = store_with(&bucket, FaultPlan::empty());
    let a = start(config(&clock, Mode::Maintain, true), &store).await;
    registry_current(&clock, &[&a]).await;
    let gate = store.hold(Op::List, Some(TENANTS.to_string()), Occurrence::Nth(1));
    clock.advance(&bucket, HEARTBEAT).await;
    registry_current(&clock, &[&a]).await;
    wait_held(&gate, "the cycle's tenant listing").await;

    let live = [T0_NS, T0_NS + HEARTBEAT_NS];
    let stopping = begin_stop(a).await;
    settle().await;
    assert_eq!(store.inner().stamps(), live, "no stamp while a cycle runs");
    assert!(!stopping.is_finished());

    release(&gate, Op::List);
    stopped_in_time(stopping).await;
    assert_eq!(store.inner().stamps(), [live[0], live[1], DRAINED]);
    assert!(store.inner().wrote_memo(), "the cycle ran to its end");
    let log = store.inner().log();
    let (op, key) = log.last().expect("requests");
    assert_eq!(*op, Op::Put);
    assert!(key.starts_with(WORKERS_PREFIX), "last request: {key}");
}

/// A cycle that outlasts the deadline: the join is given up, the stamp is
/// written, and the heartbeat task of the loop that still runs writes nothing
/// after it.
#[tokio::test]
async fn a_stop_during_a_cycle_that_outlasts_the_deadline_still_writes_the_stamp() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (bucket, clock) = bucket().await;
    let store = store_with(&bucket, FaultPlan::empty());
    let a = start(config(&clock, Mode::Maintain, true), &store).await;
    let b = start(config(&clock, Mode::Maintain, true), &bucket).await;
    registry_current(&clock, &[&a, &b]).await;
    let a_id = process_id(&a).await;
    let gate = store.hold(Op::List, Some(TENANTS.to_string()), Occurrence::Nth(1));
    clock.advance(&bucket, HEARTBEAT).await;
    registry_current(&clock, &[&a, &b]).await;
    pass_current(&clock, &[&b]).await;
    wait_held(&gate, "the cycle's tenant listing").await;

    let stopping = begin_stop(a).await;
    settle().await;
    let live = [T0_NS, T0_NS + HEARTBEAT_NS];
    assert_eq!(store.inner().stamps(), live, "the join is not given up yet");
    elapse(PAST_THE_JOINS).await;
    stopped_in_time(stopping).await;
    let stamped = [live[0], live[1], DRAINED];
    assert_eq!(store.inner().stamps(), stamped);
    let warnings = log.lines(ABANDONED);
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    assert!(
        warnings[0].contains("tasks=\"maintenance\""),
        "{warnings:#?}"
    );

    // The abandoned loop's next heartbeat falls due with b's.
    assert_eq!(gate.held_count(), 1, "the cycle still runs");
    clock.advance(&bucket, HEARTBEAT).await;
    registry_current(&clock, &[&b]).await;
    settle().await;
    assert_eq!(store.inner().stamps(), stamped, "no live stamp follows");
    assert_eq!(
        row(&cluster(&b, "").await, a_id).state,
        MaintainWorkerState::Drained
    );
    release(&gate, Op::List);
    wait_until("the abandoned cycle to end", || store.inner().wrote_memo()).await;
    settle().await;
    assert_eq!(store.inner().stamps(), stamped, "nor when the cycle ends");
    stop(b).await;
}

/// All three tasks that read the live set are held to the one deadline.
#[tokio::test]
async fn the_warning_names_every_task_whose_join_was_given_up() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (bucket, clock) = bucket().await;
    let store = store_with(&bucket, FaultPlan::empty());
    let mut a_config = config(&clock, Mode::Maintain, true);
    a_config.fold = FoldTaskConfig {
        enabled: true,
        fold_interval: PASS_INTERVAL,
        ..FoldTaskConfig::default()
    };
    a_config.scrub_period = PASS_INTERVAL;
    let a = start(a_config, &store).await;
    registry_current(&clock, &[&a]).await;
    let gate = store.hold(Op::List, Some(TENANTS.to_string()), Occurrence::Always);
    clock.advance(&bucket, HEARTBEAT).await;
    // One fold loop per signal, the maintenance loop and scrub.
    wait_until("five cycles to be held", || gate.held_count() == 5).await;
    registry_current(&clock, &[&a]).await;

    let stopping = begin_stop(a).await;
    elapse(PAST_THE_JOINS).await;
    stopped_in_time(stopping).await;
    let warnings = log.lines(ABANDONED);
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    assert!(
        warnings[0].contains("tasks=\"scheduled fold, maintenance, scrub\""),
        "{warnings:#?}"
    );
    assert_eq!(store.inner().stamps().last(), Some(&DRAINED));
}

/// A server whose second heartbeat PUT is held in the store.
async fn holding_a_heartbeat(
    bucket: &Arc<MemoryStore>,
    clock: &SteppedClock,
) -> (Running, Store, GateHandle) {
    let store = store_with(bucket, FaultPlan::empty());
    let a = start(config(clock, Mode::Maintain, true), &store).await;
    registry_current(clock, &[&a]).await;
    let gate = store.hold(
        Op::Put,
        Some(WORKERS_PREFIX.to_string()),
        Occurrence::Nth(1),
    );
    clock.advance(bucket, HEARTBEAT).await;
    wait_held(&gate, "the heartbeat PUT").await;
    (a, store, gate)
}

#[tokio::test]
async fn a_heartbeat_put_in_flight_at_shutdown_lands_before_the_stamp() {
    let (bucket, clock) = bucket().await;
    let (a, store, gate) = holding_a_heartbeat(&bucket, &clock).await;
    let stopping = begin_stop(a).await;
    settle().await;
    assert_eq!(store.inner().stamps(), [T0_NS], "the stamp waits for it");
    release(&gate, Op::Put);
    stopped_in_time(stopping).await;
    let want = [T0_NS, T0_NS + HEARTBEAT_NS, DRAINED];
    assert_eq!(store.inner().stamps(), want);
}

/// The same with the joins given up, so nothing but the record's own lock
/// orders the two PUTs.
#[tokio::test]
async fn a_heartbeat_put_in_flight_when_the_joins_are_given_up_lands_before_the_stamp() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (bucket, clock) = bucket().await;
    let (a, store, gate) = holding_a_heartbeat(&bucket, &clock).await;
    let stopping = begin_stop(a).await;
    elapse(PAST_THE_JOINS).await;
    wait_until("the joins to be given up", || {
        !log.lines(ABANDONED).is_empty()
    })
    .await;
    settle().await;
    assert_eq!(store.inner().stamps(), [T0_NS], "the stamp waits for it");
    assert!(!stopping.is_finished());

    release(&gate, Op::Put);
    stopped_in_time(stopping).await;
    let want = [T0_NS, T0_NS + HEARTBEAT_NS, DRAINED];
    assert_eq!(store.inner().stamps(), want);
    clock.advance(&bucket, HEARTBEAT).await;
    settle().await;
    assert_eq!(store.inner().stamps(), want, "no live stamp follows");
}

/// A PUT the store never answers inside the budget: no stamp is written, so the
/// heartbeat that lands late is the record's last write and ages out as today.
#[tokio::test]
async fn a_heartbeat_put_held_past_the_deadline_leaves_the_record_without_a_stamp() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (bucket, clock) = bucket().await;
    let (a, store, gate) = holding_a_heartbeat(&bucket, &clock).await;
    let stopping = begin_stop(a).await;
    elapse(PAST_THE_JOINS).await;
    wait_until("the joins to be given up", || {
        !log.lines(ABANDONED).is_empty()
    })
    .await;
    elapse(STAMP_BOUND).await;
    stopped_in_time(stopping).await;
    assert_eq!(log.lines("did not finish within its bound").len(), 1);
    assert_eq!(store.inner().stamps(), [T0_NS]);

    release(&gate, Op::Put);
    wait_until("the late PUT to land", || store.inner().stamps().len() == 2).await;
    clock.advance(&bucket, HEARTBEAT).await;
    settle().await;
    let want = [T0_NS, T0_NS + HEARTBEAT_NS];
    assert_eq!(store.inner().stamps(), want, "nothing follows it");
}

/// The stamp's PUT fails, or never returns: the shutdown is on time, and the
/// sibling drops the worker once its last heartbeat is outside the window.
#[tokio::test]
async fn a_stamp_the_store_refuses_or_holds_leaves_the_worker_to_the_window() {
    for hangs in [false, true] {
        let (bucket, clock) = bucket().await;
        // The first two PUTs of the record are heartbeats.
        let refuse = Rule::new(Op::Put, ScriptedFault::Transient("down".to_string()))
            .with_key_contains(WORKERS_PREFIX)
            .with_occurrence(Occurrence::Nth(3));
        let plan = if hangs {
            FaultPlan::empty()
        } else {
            FaultPlan::empty().with_rule(refuse)
        };
        let store = store_with(&bucket, plan);
        let a = start(config(&clock, Mode::Maintain, true), &store).await;
        let b = start(config(&clock, Mode::Maintain, true), &bucket).await;
        registry_current(&clock, &[&a, &b]).await;
        step(&clock, &bucket, &[&a, &b]).await;
        let a_id = process_id(&a).await;

        if hangs {
            let gate = store.hold(
                Op::Put,
                Some(WORKERS_PREFIX.to_string()),
                Occurrence::Nth(1),
            );
            let stopping = begin_stop(a).await;
            wait_held(&gate, "the stamp's PUT").await;
            elapse(STAMP_BOUND).await;
            stopped_in_time(stopping).await;
        } else {
            stop(a).await;
            assert_eq!(store.fault_count(Op::Put, FaultKind::Transient), 1);
        }
        let live = [T0_NS, T0_NS + HEARTBEAT_NS];
        assert_eq!(store.inner().stamps(), live, "hangs={hangs}");

        for beat in 1..=WINDOW_BEATS + 1 {
            step(&clock, &bucket, &[&b]).await;
            let state = row(&cluster(&b, "").await, a_id).state;
            let want = if beat <= WINDOW_BEATS {
                MaintainWorkerState::Live
            } else {
                MaintainWorkerState::Stale
            };
            assert_eq!(state, want, "hangs={hangs} beat {beat}");
        }
        stop(b).await;
    }
}

/// The loop's caught panics write no stamp, and a shutdown that finds the
/// supervisor in its backoff, with no loop running, writes one.
#[tokio::test]
async fn a_caught_panic_writes_no_stamp_and_a_shutdown_in_the_backoff_writes_one() {
    const PANICS: &str = "ravel_maintain_loop_panics_total{mode=\"maintain\"}";
    // The backoff doubles from 1 s, so the fifth is 16 s.
    const LAST: u32 = 5;
    let (bucket, clock) = bucket().await;
    let store = store_with(&bucket, FaultPlan::empty());
    let a = start(config(&clock, Mode::Maintain, true), &store).await;
    registry_current(&clock, &[&a]).await;
    store.inner().panic_in_cycles.store(true, Ordering::SeqCst);
    for panic in 1..=LAST {
        // Longer than a jittered pass interval, shorter than a heartbeat.
        clock.advance(&bucket, Duration::from_secs(270)).await;
        let mut panics = None;
        for _ in 0..stepped_clock::MAX_POLLS {
            panics = sample_value(&scrape(&a).await, PANICS);
            if panics == Some(u64::from(panic)) {
                break;
            }
            tokio::time::sleep(POLL_PAUSE).await;
        }
        assert_eq!(panics, Some(u64::from(panic)));
        let stamps = store.inner().stamps();
        assert_eq!(stamps.len(), panic as usize, "one heartbeat per attempt");
        assert!(!stamps.contains(&DRAINED), "panic {panic}: {stamps:?}");
        if panic < LAST {
            elapse(Duration::from_secs(1 << (panic - 1))).await;
            wait_until("the loop to restart", || {
                store.inner().stamps().len() == panic as usize + 1
            })
            .await;
        }
    }

    let mut want = store.inner().stamps();
    want.push(DRAINED);
    stop(a).await;
    assert_eq!(store.inner().stamps(), want, "no attempt ran in between");
}

#[tokio::test]
async fn a_process_without_the_maintenance_loop_writes_no_maintain_record() {
    for mode in [Mode::Gateway, Mode::Query, Mode::All] {
        let (bucket, clock) = bucket().await;
        let store = store_with(&bucket, FaultPlan::empty());
        let running = start(config(&clock, mode, false), &store).await;
        if let Some(service) = running.query_service.clone() {
            assert!(query(service).await);
        }
        clock.advance(&bucket, HEARTBEAT).await;
        settle().await;
        stop(running).await;
        let log = store.inner().log();
        assert!(!log.is_empty(), "{mode:?} reaches the store");
        let touched: Vec<_> = log
            .iter()
            .filter(|(_, key)| key.starts_with(WORKERS_PREFIX))
            .collect();
        assert!(touched.is_empty(), "{mode:?}: {touched:?}");
        let records = list_all(bucket.as_ref(), WORKERS_PREFIX)
            .await
            .expect("list the registry");
        assert_eq!(records.len(), 0, "{mode:?}");
    }
}

/// One audited query of [`tenant`]. In the required audit mode it returns once
/// its audit record is durable.
async fn query(service: QueryService) -> bool {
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
        .promql_instant(tenant().hash(), &instant)
        .await
        .is_ok()
}

/// The steps after the joins still run: the metadata sink's last flush and the
/// query-audit drain are durable when a cycle outlasts the joins, and do not
/// wait for a stamp the store holds.
#[tokio::test]
async fn the_metadata_flush_and_the_audit_drain_survive_a_long_cycle_and_a_held_stamp() {
    for cycle in [true, false] {
        let (bucket, clock) = bucket().await;
        let store = store_with(&bucket, FaultPlan::empty());
        let mut a_config = config(&clock, Mode::All, true);
        a_config.audit_pipeline = Some(ravel_maintain::AuditPipelineConfig {
            // Only a drain ends the batch the second query opens.
            max_batch: 1_000,
            max_age: Duration::from_secs(3_600),
            audit_mode: ravel_maintain::AuditMode::Required,
            ..Default::default()
        });
        let a = start(a_config, &store).await;
        registry_current(&clock, &[&a]).await;
        let gate = if cycle {
            store.hold(Op::List, Some(TENANTS.to_string()), Occurrence::Nth(1))
        } else {
            // The first is the heartbeat below, the second the stamp.
            store.hold(
                Op::Put,
                Some(WORKERS_PREFIX.to_string()),
                Occurrence::Nth(2),
            )
        };
        clock.advance(&bucket, HEARTBEAT).await;
        registry_current(&clock, &[&a]).await;
        if cycle {
            wait_held(&gate, "the cycle's tenant listing").await;
        } else {
            pass_current(&clock, &[&a]).await;
        }

        let hash = tenant().hash();
        let service = a.query_service.clone().expect("a query service");
        let audits = keys::commit_shard_prefix(&hash, Signal::Audit, QUERY_AUDIT_SHARD)
            .expect("audit prefix");
        let audit_objects = async || {
            let listed = list_all(bucket.as_ref(), &audits).await;
            listed.expect("list the audit commits").len()
        };
        assert!(query(service.clone()).await, "an idle pipeline flushes");
        assert_eq!(audit_objects().await, 1);
        let buffered = tokio::spawn(query(service));
        settle().await;
        assert!(!buffered.is_finished(), "its audit record is buffered");
        a.metadata_sink.as_ref().expect("a sink").observe(
            &tenant(),
            hash,
            [ravel_otlp::metadata::MetricMetadata {
                family_name: "http_requests_total".to_string(),
                kind: ravel_otlp::metadata::MetricKind::Counter,
                help: "requests".to_string(),
                unit: String::new(),
            }],
        );
        let metadata = format!("t/{}/m/meta", hash.to_hex());
        assert!(bucket.head(&metadata).await.is_err(), "not flushed yet");

        let stopping = begin_stop(a).await;
        if cycle {
            elapse(PAST_THE_JOINS).await;
        } else {
            // Both are durable while the stamp is still held.
            wait_held(&gate, "the stamp's PUT").await;
            for _ in 0..stepped_clock::MAX_POLLS {
                if audit_objects().await == 2 {
                    break;
                }
                tokio::time::sleep(POLL_PAUSE).await;
            }
            assert!(!stopping.is_finished());
            assert_eq!(audit_objects().await, 2);
            assert!(bucket.head(&metadata).await.is_ok());
            elapse(STAMP_BOUND).await;
        }
        stopped_in_time(stopping).await;
        assert_eq!(audit_objects().await, 2, "cycle={cycle}");
        assert!(bucket.head(&metadata).await.is_ok(), "cycle={cycle}");
        assert!(buffered.await.expect("no panic"), "cycle={cycle}");
        let drained = store.inner().stamps().last() == Some(&DRAINED);
        assert_eq!(drained, cycle, "the stamp lands unless it is held");
    }
}
