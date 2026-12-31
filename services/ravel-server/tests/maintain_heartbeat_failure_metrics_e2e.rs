//! Issue #5671: a maintaining process counts the heartbeat ticks whose
//! heartbeat write or registry read failed, and both counters are on the real
//! `GET /metrics`. Issue #5809: beside them is the age of the last successful
//! heartbeat write, computed at the scrape, which also grows while a write is
//! held in the store and returns nothing.
//!
//! Each test starts a real `Mode::Maintain` server over a [`FaultStore`] and
//! lets the heartbeat task the maintenance loop spawns do the failing calls.
//! The server's maintenance clock, the store's and tokio's are one
//! [`SteppedClock`], which stands still until the test moves it, so ages are
//! asserted exactly.
//!
//! One heartbeat tick issues one PUT and one LIST under
//! `sys/maintain/workers/` here, because no retry layer sits between the
//! heartbeat task and the store handed to `start`. [`Ticks`] holds every one
//! of those PUTs. The task is sequential, so while the PUT of tick `n` is held
//! ticks 1 to `n - 1` have finished and nothing else of the task runs. Scrub
//! lists the same prefix, but only after sleeping a scrub tick of an hour,
//! which is longer than any test here moves the clock.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/stepped_clock.rs"]
mod stepped_clock;

use std::sync::Arc;
use std::time::Duration;

use ravel_maintain::worker_set::{
    DEFAULT_LIVENESS_FACTOR, DEFAULT_UNIT_CONCURRENCY, MaintainMembership, MaintainRecordKeys,
    WorkerSet, heartbeat_key,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault, Sequence,
};
use ravel_object_store::memory::MemoryStore;
use ravel_server::{MaintenanceTaskConfig, Mode, ServerConfig};
use stepped_clock::{
    HEARTBEAT, HEARTBEAT_NS, MAX_POLLS, PASS_INTERVAL, POLL_PAUSE, SteppedClock, T0_NS, release,
    wait_held,
};

const WORKERS_PREFIX: &str = "sys/maintain/workers/";

const WRITE_FAILURES: &str = "ravel_maintain_heartbeat_write_failures_total";
const READ_FAILURES: &str = "ravel_maintain_registry_read_failures_total";
const WORKERS_LIVE: &str = "ravel_maintain_workers_live";
const WRITE_AGE: &str = "ravel_maintain_heartbeat_write_age_seconds";

/// One heartbeat interval in the gauge's unit.
const HEARTBEAT_SECS: u64 = HEARTBEAT.as_secs();

fn record_keys() -> MaintainRecordKeys {
    MaintainRecordKeys::from_file_keys(&[[0x3C; 32]]).expect("one maintain key")
}

fn maintain_config(clock: &SteppedClock) -> ServerConfig {
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_secs(2),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::Maintain,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: ravel_server::tenant::build_resolver(Default::default(), false),
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: ravel_server::FoldTaskConfig::default(),
        maintain: ravel_server::MaintenanceTaskConfig {
            enabled: true,
            interval: PASS_INTERVAL,
            shard_count: 1,
            heartbeat_interval: HEARTBEAT,
            worker_record_keys: Some(record_keys()),
            clock: clock.shared(),
            ..ravel_server::MaintenanceTaskConfig::default()
        },
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: Duration::from_secs(3600),
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: false,
        cache_max_bytes: 256 * 1024 * 1024,
        catalog_cache_max_bytes: 256 * 1024 * 1024,
        process_memory_budget_bytes: u64::MAX,
        process_memory_budget_is_fallback: false,
        cache_dir: None,
        catalog_resolve_concurrency: None,
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    }
}

async fn start(
    store: &Arc<FaultStore<MemoryStore>>,
    clock: &SteppedClock,
) -> ravel_server::Running {
    let store: Arc<dyn ObjectStoreBackend> = store.clone();
    ravel_server::start(
        maintain_config(clock),
        store.clone(),
        store,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

async fn scrape(running: &ravel_server::Running) -> String {
    reqwest::get(format!("http://{}/metrics", running.http_addr))
        .await
        .expect("scrape /metrics")
        .text()
        .await
        .expect("metrics body")
}

/// The one `family{mode="maintain"}` sample in `body`. A family that is
/// absent, or rendered twice, panics rather than reading as a value.
fn sample(body: &str, family: &str) -> u64 {
    let prefix = format!("{family}{{mode=\"maintain\"}} ");
    let values: Vec<&str> = body
        .lines()
        .filter_map(|line| line.strip_prefix(prefix.as_str()))
        .collect();
    assert_eq!(values.len(), 1, "exactly one `{prefix}` sample line");
    values[0].parse().expect("an integer sample")
}

fn refused() -> ScriptedFault {
    ScriptedFault::Permanent("injected: access denied".to_string())
}

/// A started server whose heartbeat task stops at the PUT of every tick.
struct Ticks {
    store: Arc<FaultStore<MemoryStore>>,
    clock: SteppedClock,
    gate: GateHandle,
    running: ravel_server::Running,
}

impl Ticks {
    /// Start over a store with `plan`. The PUT of tick 1 is held on return.
    async fn start(plan: FaultPlan) -> Self {
        let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let clock = SteppedClock::new(store.inner());
        Self::start_over(store, clock).await
    }

    async fn start_over(store: Arc<FaultStore<MemoryStore>>, clock: SteppedClock) -> Self {
        let gate = store.hold(
            Op::Put,
            Some(WORKERS_PREFIX.to_string()),
            Occurrence::Always,
        );
        let running = start(&store, &clock).await;
        wait_held(&gate, "the first heartbeat write").await;
        Ticks {
            store,
            clock,
            gate,
            running,
        }
    }

    async fn advance(&self, step: Duration) {
        self.clock.advance(self.store.inner(), step).await;
    }

    /// Finish the held tick, move one interval on and hold the next tick.
    async fn next(&self) {
        release(&self.gate);
        self.advance(HEARTBEAT).await;
        wait_held(&self.gate, "the next heartbeat write").await;
    }

    async fn scrape(&self) -> String {
        scrape(&self.running).await
    }

    async fn write_age(&self) -> u64 {
        sample(&self.scrape().await, WRITE_AGE)
    }

    /// Release the held write and scrape until the gauge reads `age`. The
    /// clock stands still, so the wait is for the write to land and not for
    /// time to pass.
    async fn release_until_age(&self, age: u64) -> String {
        release(&self.gate);
        let mut last = None;
        for _ in 0..MAX_POLLS {
            let body = self.scrape().await;
            let read = sample(&body, WRITE_AGE);
            if read == age {
                return body;
            }
            last = Some(read);
            tokio::time::sleep(POLL_PAUSE).await;
        }
        panic!("the write landed at age {age}, the gauge stays at {last:?}");
    }

    /// No heartbeat write may be held: the drain joins the heartbeat task.
    async fn stop(self) {
        self.running.shutdown().await.expect("graceful shutdown");
    }
}

/// Three failed heartbeat writes, then one that succeeds: the write counter is
/// the injected-fault count, not the tick count, and the read counter does not
/// move.
#[tokio::test]
async fn write_failure_counter_equals_the_injected_put_failures() {
    let writes = Sequence::new(Op::Put)
        .with_key_contains(WORKERS_PREFIX)
        .then_fault(refused())
        .then_fault(refused())
        .then_fault(refused());
    let ticks = Ticks::start(FaultPlan::empty().with_sequence(writes)).await;
    for _ in 0..4 {
        ticks.next().await;
    }
    // Ticks 1 to 4 have finished: three failed writes and one that landed.
    let body = ticks.scrape().await;

    let injected = ticks.store.fault_count(Op::Put, FaultKind::Permanent);
    assert_eq!(injected, 3, "every scripted PUT fault fired");
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        injected,
        "one increment for each tick whose heartbeat write failed"
    );
    assert_eq!(sample(&body, READ_FAILURES), 0, "no registry read failed");

    release(&ticks.gate);
    ticks.stop().await;
}

/// The first registry read admits a sibling and every later one fails: the
/// read counter is the injected-fault count, the write counter does not move,
/// and `ravel_maintain_workers_live` stays 2 although the sibling's record is
/// gone.
#[tokio::test]
async fn read_failure_counter_equals_the_injected_list_failures() {
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty()
            .with_sequence(
                Sequence::new(Op::List)
                    .with_key_contains(WORKERS_PREFIX)
                    .then_passthrough(),
            )
            .with_rule(Rule::new(Op::List, refused()).with_key_contains(WORKERS_PREFIX)),
    ));
    let clock = SteppedClock::new(store.inner());

    // Written straight to the inner store, at the instant of the first read.
    let sibling = WorkerSet::new(
        clock.now_ns(),
        HEARTBEAT,
        DEFAULT_LIVENESS_FACTOR,
        DEFAULT_UNIT_CONCURRENCY,
    );
    sibling
        .write_heartbeat(
            store.inner(),
            &MaintainMembership::new(record_keys()),
            clock.now_ns(),
        )
        .await
        .expect("sibling heartbeat");

    let ticks = Ticks::start_over(store, clock).await;
    // The PUT of tick 2 is held, so tick 1 has made both its LIST and its GET
    // of the sibling, and no LIST can start before the release.
    ticks.next().await;
    assert_eq!(ticks.store.sequence_progress(0), 1, "one registry read");
    assert_eq!(
        sample(&ticks.scrape().await, WORKERS_LIVE),
        2,
        "the first read admits the sibling"
    );
    ticks
        .store
        .inner()
        .delete(&heartbeat_key(&sibling.process_id()))
        .await
        .expect("delete the sibling record");

    for _ in 0..4 {
        ticks.next().await;
    }
    let body = ticks.scrape().await;
    let injected = ticks.store.fault_count(Op::List, FaultKind::Permanent);
    assert_eq!(injected, 4, "the reads of ticks 2 to 5 failed");
    assert_eq!(
        sample(&body, READ_FAILURES),
        injected,
        "one increment for each tick whose registry read failed"
    );
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        0,
        "no heartbeat write failed"
    );
    assert_eq!(
        sample(&body, WORKERS_LIVE),
        2,
        "a failed read leaves the last live count in place"
    );

    release(&ticks.gate);
    ticks.stop().await;
}

/// With no fault, both families are on the first scrape at 0, beside the
/// gauge, and still 0 after three ticks whose calls all succeeded.
#[tokio::test]
async fn both_families_render_zero_before_any_failure() {
    let ticks = Ticks::start(FaultPlan::empty()).await;
    let first = ticks.scrape().await;
    for _ in 0..3 {
        ticks.next().await;
    }
    let later = ticks.scrape().await;

    for body in [&first, &later] {
        // `sample` panics unless the family renders exactly once.
        sample(body, WORKERS_LIVE);
        for family in [WRITE_FAILURES, READ_FAILURES] {
            assert_eq!(sample(body, family), 0, "{family} is 0 with no failure");
            assert!(
                body.contains(&format!("# TYPE {family} counter\n")),
                "{family} is declared a counter"
            );
        }
    }
    assert!(
        ticks.store.counters_snapshot().is_empty(),
        "no fault was injected"
    );

    release(&ticks.gate);
    ticks.stop().await;
}

// Issue #5809: `ravel_maintain_heartbeat_write_age_seconds`.

/// With no fault, the gauge is on the first scrape at 0, reads one interval
/// when the next write is due, and is back at 0 once that write has landed:
/// the successful writes move the age off the task start.
#[tokio::test]
async fn write_age_stays_within_the_interval_while_writes_succeed() {
    let ticks = Ticks::start(FaultPlan::empty()).await;

    let first = ticks.scrape().await;
    // `sample` panics unless the family renders exactly once.
    assert_eq!(sample(&first, WRITE_AGE), 0, "the task started just now");
    sample(&first, WORKERS_LIVE);
    assert!(
        first.contains(&format!("# TYPE {WRITE_AGE} gauge\n")),
        "{WRITE_AGE} is declared a gauge"
    );

    for tick in 2..=5 {
        ticks.next().await;
        assert_eq!(
            ticks.write_age().await,
            HEARTBEAT_SECS,
            "the write of tick {tick} is due and the one before it landed"
        );
    }
    let body = ticks.release_until_age(0).await;
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        0,
        "no heartbeat write failed"
    );
    assert!(
        ticks.store.counters_snapshot().is_empty(),
        "no fault was injected"
    );
    ticks.stop().await;
}

/// Every heartbeat write fails from the start: the family is on the first
/// scrape although no write has succeeded, and it grows by one interval a
/// tick, because it counts from the task start and a failed write does not
/// reset it.
#[tokio::test]
async fn write_age_grows_from_the_task_start_while_every_write_fails() {
    let ticks = Ticks::start(
        FaultPlan::empty()
            .with_rule(Rule::new(Op::Put, refused()).with_key_contains(WORKERS_PREFIX)),
    )
    .await;

    let first = ticks.scrape().await;
    assert_eq!(sample(&first, WRITE_AGE), 0, "the task started just now");
    sample(&first, WORKERS_LIVE);

    for failed in 1..=5 {
        ticks.next().await;
        let body = ticks.scrape().await;
        assert_eq!(
            ticks.store.fault_count(Op::Put, FaultKind::Permanent),
            failed,
            "one PUT fault a tick"
        );
        assert_eq!(
            sample(&body, WRITE_AGE),
            failed * HEARTBEAT_SECS,
            "the age counts from the task start after {failed} failed ticks"
        );
        assert_eq!(
            sample(&body, WRITE_FAILURES),
            failed,
            "the failed ticks were counted"
        );
    }

    release(&ticks.gate);
    ticks.stop().await;
}

/// Four failed writes, then writes that succeed: the gauge has grown while the
/// writes failed, and a successful write brings it back to 0.
#[tokio::test]
async fn a_successful_write_after_failures_brings_the_write_age_back() {
    let writes = Sequence::new(Op::Put)
        .with_key_contains(WORKERS_PREFIX)
        .then_fault(refused())
        .then_fault(refused())
        .then_fault(refused())
        .then_fault(refused());
    let ticks = Ticks::start(FaultPlan::empty().with_sequence(writes)).await;
    for _ in 0..4 {
        ticks.next().await;
    }
    // The fifth write, held here, is the first that will succeed.
    assert_eq!(
        ticks.store.fault_count(Op::Put, FaultKind::Permanent),
        4,
        "the four scripted PUT faults fired"
    );
    assert_eq!(
        ticks.write_age().await,
        4 * HEARTBEAT_SECS,
        "four failed ticks after the task start"
    );

    let body = ticks.release_until_age(0).await;
    assert_eq!(
        ticks.store.fault_count(Op::Put, FaultKind::Permanent),
        4,
        "every scripted PUT fault fired, and no other"
    );
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        4,
        "the failures stay counted after the age came back"
    );
    ticks.stop().await;
}

/// The second heartbeat write is held inside the store and does not return:
/// the gauge grows by exactly the time that passes, while the failure counter
/// stays 0 because no call has returned an error. The heartbeat task is
/// blocked in the write for the whole time, so only a value computed at the
/// scrape can move.
#[tokio::test]
async fn write_age_grows_while_a_heartbeat_write_hangs() {
    let ticks = Ticks::start(FaultPlan::empty()).await;
    ticks.next().await;

    assert_eq!(ticks.write_age().await, HEARTBEAT_SECS);
    ticks.advance(Duration::from_secs(3)).await;
    let after = ticks.scrape().await;

    let held = ticks.gate.held_details();
    assert_eq!(held.len(), 1, "one call is held across both scrapes");
    assert_eq!(held[0].1, Op::Put);
    assert!(
        held[0].2.contains(WORKERS_PREFIX),
        "the held call is the heartbeat write: {}",
        held[0].2
    );
    assert_eq!(
        sample(&after, WRITE_AGE),
        HEARTBEAT_SECS + 3,
        "3 s passed with the write in flight"
    );
    assert_eq!(
        sample(&after, WRITE_FAILURES),
        0,
        "a write that has not returned is not a failed tick"
    );

    // Released, the held write lands under the stamp it was made with, 3 s
    // ago, and the ticks resume.
    ticks.release_until_age(3).await;
    ticks.advance(HEARTBEAT).await;
    wait_held(&ticks.gate, "the ticks resumed after the release").await;
    ticks.release_until_age(0).await;
    ticks.stop().await;
}

/// A started server stamps its record, its start time included, and computes
/// the write age from `MaintenanceTaskConfig::clock`.
#[tokio::test]
async fn a_started_server_stamps_and_ages_its_heartbeat_on_the_configs_clock() {
    let ticks = Ticks::start(FaultPlan::empty()).await;
    ticks.next().await;
    ticks.release_until_age(0).await;
    ticks.advance(Duration::from_secs(7)).await;
    assert_eq!(ticks.write_age().await, 7);

    let reader = WorkerSet::new(
        T0_NS,
        HEARTBEAT,
        DEFAULT_LIVENESS_FACTOR,
        DEFAULT_UNIT_CONCURRENCY,
    );
    let read = reader
        .registry_read(
            ticks.store.inner(),
            &MaintainMembership::new(record_keys()),
            ticks.clock.now_ns(),
        )
        .await
        .expect("registry read");
    let stamps: Vec<_> = read
        .live
        .iter()
        .filter(|record| record.process_id != reader.process_id())
        .map(|record| (record.started_unix_ns, record.heartbeat_unix_ns))
        .collect();
    assert_eq!(stamps, [(T0_NS, T0_NS + HEARTBEAT_NS)]);
    ticks.stop().await;
}

/// The clock a config carries unless a test replaces it is the wall clock.
#[test]
fn the_default_maintenance_clock_is_the_wall_clock() {
    let wall = || ravel_ingest::Clock::now_ns(&ravel_ingest::SystemClock);
    let clock = MaintenanceTaskConfig::default().clock;
    let before = wall();
    let read = ravel_maintain::Clock::now_ns(&clock);
    let after = wall();
    assert!(
        before <= read && read <= after,
        "{before} <= {read} <= {after}"
    );
}
