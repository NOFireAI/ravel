//! Issue #5671: a maintaining process counts the heartbeat ticks whose
//! heartbeat write or registry read failed, and both counters are on the real
//! `GET /metrics`. Issue #5809: beside them is the age of the last successful
//! heartbeat write, computed at the scrape, which also grows while a write is
//! held in the store and returns nothing.
//!
//! Each test starts a real `Mode::Maintain` server over a [`FaultStore`] and
//! lets the heartbeat task the maintenance loop spawns do the failing calls.
//! The start-up and scrape helpers follow
//! `tests/maintain_ownership_metrics_e2e.rs`, including its 1 s heartbeat
//! interval on the real clock: `ravel_server::start` takes no clock, and the
//! scrape goes through a real socket.
//!
//! One heartbeat tick issues one PUT and one LIST under
//! `sys/maintain/workers/` here, because no retry layer sits between the
//! heartbeat task and the store handed to `start`. The injected-fault count is
//! therefore the failed-tick count the counters are compared with. Scrub lists
//! the same prefix, but only after sleeping a scrub tick, which
//! [`maintain_config`] sets to an hour.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_maintain::worker_set::{
    DEFAULT_LIVENESS_FACTOR, DEFAULT_UNIT_CONCURRENCY, MaintainMembership, MaintainRecordKeys,
    WorkerSet, heartbeat_key,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault, Sequence, SequenceStep,
};
use ravel_object_store::memory::MemoryStore;
use ravel_server::{Mode, ServerConfig};

const WORKERS_PREFIX: &str = "sys/maintain/workers/";

const WRITE_FAILURES: &str = "ravel_maintain_heartbeat_write_failures_total";
const READ_FAILURES: &str = "ravel_maintain_registry_read_failures_total";
const WORKERS_LIVE: &str = "ravel_maintain_workers_live";
const WRITE_AGE: &str = "ravel_maintain_heartbeat_write_age_seconds";

/// The interval `tests/maintain_ownership_metrics_e2e.rs` uses, for the reason
/// its `TEST_HEARTBEAT_INTERVAL` states: a 3 s liveness window is wider than
/// ordinary scheduler delay.
const TEST_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);

const POLL_ATTEMPTS: u32 = 200;
const POLL_INTERVAL: Duration = Duration::from_millis(100);

fn record_keys() -> MaintainRecordKeys {
    MaintainRecordKeys::from_file_keys(&[[0x3C; 32]]).expect("one maintain key")
}

fn maintain_config() -> ServerConfig {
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
            interval: Duration::from_secs(1),
            shard_count: 1,
            heartbeat_interval: TEST_HEARTBEAT_INTERVAL,
            worker_record_keys: Some(record_keys()),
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

async fn start(store: &Arc<FaultStore<MemoryStore>>) -> ravel_server::Running {
    let store: Arc<dyn ObjectStoreBackend> = store.clone();
    ravel_server::start(
        maintain_config(),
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

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..POLL_ATTEMPTS {
        if done() {
            return;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    panic!("not reached within {POLL_ATTEMPTS} polls of {POLL_INTERVAL:?}: {what}");
}

fn refused() -> ScriptedFault {
    ScriptedFault::Permanent("injected: access denied".to_string())
}

fn wall_now_ns() -> i64 {
    ravel_ingest::Clock::now_ns(&ravel_ingest::SystemClock)
}

/// Three failed heartbeat writes, then two that succeed: the write counter is
/// the injected-fault count, not the tick count, and the read counter does not
/// move.
#[tokio::test]
async fn write_failure_counter_equals_the_injected_put_failures() {
    let writes = Sequence::new(Op::Put)
        .with_key_contains(WORKERS_PREFIX)
        .then_fault(refused())
        .then_fault(refused())
        .then_fault(refused())
        .then_passthrough()
        .then_passthrough();
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(writes),
    ));
    let running = start(&store).await;

    // The fifth PUT belongs to the fifth tick, so ticks one to four have
    // finished counting by then, and no later tick meets a fault.
    wait_until("five heartbeat ticks", || store.sequence_progress(0) == 5).await;
    let body = scrape(&running).await;

    let injected = store.fault_count(Op::Put, FaultKind::Permanent);
    assert_eq!(injected, 3, "every scripted PUT fault fired");
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        injected,
        "one increment for each tick whose heartbeat write failed"
    );
    assert_eq!(sample(&body, READ_FAILURES), 0, "no registry read failed");

    running.shutdown().await.expect("graceful shutdown");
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

    // Written straight to the inner store and refreshed four times per
    // interval, so a slow server start cannot age the record out of the
    // liveness window before the first read.
    let sibling = Arc::new(WorkerSet::new(
        wall_now_ns(),
        TEST_HEARTBEAT_INTERVAL,
        DEFAULT_LIVENESS_FACTOR,
        DEFAULT_UNIT_CONCURRENCY,
    ));
    let membership = MaintainMembership::new(record_keys());
    sibling
        .write_heartbeat(store.inner(), &membership, wall_now_ns())
        .await
        .expect("sibling heartbeat");
    let refresher = tokio::spawn({
        let store = Arc::clone(&store);
        let sibling = Arc::clone(&sibling);
        async move {
            loop {
                tokio::time::sleep(TEST_HEARTBEAT_INTERVAL / 4).await;
                sibling
                    .write_heartbeat(store.inner(), &membership, wall_now_ns())
                    .await
                    .expect("sibling heartbeat");
            }
        }
    });

    let running = start(&store).await;
    let failed_reads = || store.fault_count(Op::List, FaultKind::Permanent);

    wait_until("the first registry read", || {
        store.sequence_progress(0) == 1
    })
    .await;
    refresher.abort();
    let _ = refresher.await;
    store
        .inner()
        .delete(&heartbeat_key(&sibling.process_id()))
        .await
        .expect("delete the sibling record");
    wait_until("four failed registry reads", || failed_reads() >= 4).await;

    // Reads keep failing once per second, so take a scrape no fault landed in.
    let mut settled = None;
    for _ in 0..POLL_ATTEMPTS {
        let before = failed_reads();
        let body = scrape(&running).await;
        if failed_reads() == before {
            settled = Some((before, body));
            break;
        }
    }
    let (injected, body) = settled.expect("a scrape between two heartbeat ticks");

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

    running.shutdown().await.expect("graceful shutdown");
}

/// With no fault, both families are on the first scrape at 0, beside the
/// gauge, and still 0 after three ticks whose calls all succeeded.
#[tokio::test]
async fn both_families_render_zero_before_any_failure() {
    let writes = Sequence::new(Op::Put)
        .with_key_contains(WORKERS_PREFIX)
        .then_passthrough()
        .then_passthrough()
        .then_passthrough();
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(writes),
    ));
    let running = start(&store).await;

    let first = scrape(&running).await;
    wait_until("three heartbeat ticks", || store.sequence_progress(0) == 3).await;
    let later = scrape(&running).await;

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
        store.counters_snapshot().is_empty(),
        "no fault was injected"
    );

    running.shutdown().await.expect("graceful shutdown");
}

// Issue #5809: `ravel_maintain_heartbeat_write_age_seconds`. The gauge is whole
// seconds and the interval here is 1 s, so "below the heartbeat interval" is a
// reading of 0. A scrape can land up to one interval after the stamp of the
// last successful write, so the tests below poll for a scrape that reads 0
// rather than assert it on one scrape. Growth is asserted as a lower bound
// only, one second under the time the ticks took, because the gauge reads the
// wall clock and the ticks run on tokio's monotonic one.

/// Scrapes until the age gauge reads 0, and returns that body.
async fn scrape_until_age_is_zero(running: &ravel_server::Running, what: &str) -> String {
    for _ in 0..POLL_ATTEMPTS {
        let body = scrape(running).await;
        if sample(&body, WRITE_AGE) == 0 {
            return body;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    panic!("no scrape read an age of 0 within {POLL_ATTEMPTS} polls of {POLL_INTERVAL:?}: {what}");
}

/// With no fault, the gauge is on the first scrape, and after five ticks, at
/// least 4 s after the heartbeat task started, a scrape reads below the
/// interval: the successful writes moved the age off the task start.
#[tokio::test]
async fn write_age_stays_below_the_interval_while_writes_succeed() {
    let writes = Sequence::new(Op::Put)
        .with_key_contains(WORKERS_PREFIX)
        .with_steps(vec![SequenceStep::Passthrough; 5]);
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(writes),
    ));
    let running = start(&store).await;

    let first = scrape(&running).await;
    // `sample` panics unless the family renders exactly once.
    sample(&first, WRITE_AGE);
    sample(&first, WORKERS_LIVE);
    assert!(
        first.contains(&format!("# TYPE {WRITE_AGE} gauge\n")),
        "{WRITE_AGE} is declared a gauge"
    );

    wait_until("five heartbeat ticks", || store.sequence_progress(0) == 5).await;
    let body = scrape_until_age_is_zero(&running, "writes succeed every second").await;
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        0,
        "no heartbeat write failed"
    );
    assert!(
        store.counters_snapshot().is_empty(),
        "no fault was injected"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// Every heartbeat write fails from the start: the family is on the first
/// scrape although no write has succeeded, and after five failed ticks the
/// gauge has grown past three intervals, because it counts from the task start
/// and a failed write does not reset it.
#[tokio::test]
async fn write_age_grows_from_the_task_start_while_every_write_fails() {
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty()
            .with_rule(Rule::new(Op::Put, refused()).with_key_contains(WORKERS_PREFIX)),
    ));
    let running = start(&store).await;
    let failed_writes = || store.fault_count(Op::Put, FaultKind::Permanent);

    let first = scrape(&running).await;
    sample(&first, WRITE_AGE);
    sample(&first, WORKERS_LIVE);

    // The fifth tick is at least four intervals after the first, which the
    // task start precedes.
    wait_until("five failed heartbeat writes", || failed_writes() >= 5).await;
    let body = scrape(&running).await;
    let injected = failed_writes();
    assert!(injected >= 5, "the PUT faults fired: {injected}");
    let age = sample(&body, WRITE_AGE);
    assert!(
        age >= 3,
        "five failed ticks span at least 4 s from the task start, the gauge reads {age}"
    );
    assert!(
        sample(&body, WRITE_FAILURES) >= 5,
        "the failed ticks were counted"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// Four failed writes, then writes that succeed: the gauge has grown while the
/// writes failed, and a successful write brings it back below the interval.
#[tokio::test]
async fn a_successful_write_after_failures_brings_the_write_age_back() {
    let writes = Sequence::new(Op::Put)
        .with_key_contains(WORKERS_PREFIX)
        .then_fault(refused())
        .then_fault(refused())
        .then_fault(refused())
        .then_fault(refused())
        .then_passthrough()
        .then_passthrough();
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(writes),
    ));
    // The fifth write would succeed. Holding it keeps the scrape below ahead of
    // that success however slow the machine is.
    let gate = store.hold(
        Op::Put,
        Some(WORKERS_PREFIX.to_string()),
        Occurrence::Nth(5),
    );
    let running = start(&store).await;

    // The fifth PUT is at least four intervals after the first.
    tokio::time::timeout(POLL_INTERVAL * POLL_ATTEMPTS, gate.wait_until_held(1))
        .await
        .expect("the fifth heartbeat write is held");
    let failing = scrape(&running).await;
    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Permanent),
        4,
        "the four scripted PUT faults fired"
    );
    let grown = sample(&failing, WRITE_AGE);
    assert!(
        grown >= 3,
        "four failed ticks span at least 4 s from the task start, the gauge reads {grown}"
    );
    let held = gate.held_details();
    assert_eq!(held.len(), 1, "only the fifth write is held");
    assert!(gate.release(held[0].0), "the held write is released");

    // The sixth PUT belongs to the sixth tick, so the fifth tick, whose write
    // passed through, has finished by then.
    wait_until("a write that succeeded", || store.sequence_progress(0) == 6).await;
    let body = scrape_until_age_is_zero(&running, "the writes succeed again").await;
    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Permanent),
        4,
        "every scripted PUT fault fired, and no other"
    );
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        4,
        "the failures stay counted after the age came back"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// The second heartbeat write is held inside the store and does not return:
/// two scrapes 3 s apart show the gauge growing, while the failure counter
/// stays 0 because no call has returned an error. The heartbeat task is
/// blocked in the write for the whole time, so only a value computed at the
/// scrape can move.
#[tokio::test]
async fn write_age_grows_while_a_heartbeat_write_hangs() {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let gate = store.hold(
        Op::Put,
        Some(WORKERS_PREFIX.to_string()),
        Occurrence::Nth(2),
    );
    let running = start(&store).await;

    tokio::time::timeout(POLL_INTERVAL * POLL_ATTEMPTS, gate.wait_until_held(1))
        .await
        .expect("the second heartbeat write is held");

    let before = scrape(&running).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let after = scrape(&running).await;

    let held = gate.held_details();
    assert_eq!(held.len(), 1, "one call is held across both scrapes");
    assert_eq!(held[0].1, Op::Put);
    assert!(
        held[0].2.contains(WORKERS_PREFIX),
        "the held call is the heartbeat write: {}",
        held[0].2
    );

    let (age_before, age_after) = (sample(&before, WRITE_AGE), sample(&after, WRITE_AGE));
    assert!(
        age_after >= age_before + 2,
        "3 s passed with the write in flight: the gauge read {age_before}, then {age_after}"
    );
    assert_eq!(
        sample(&after, WRITE_FAILURES),
        0,
        "a write that has not returned is not a failed tick"
    );

    // Released, the held write lands and the ticks resume.
    assert!(gate.release(held[0].0), "the held write is released");
    scrape_until_age_is_zero(&running, "the ticks resumed after the release").await;

    running.shutdown().await.expect("graceful shutdown");
}
