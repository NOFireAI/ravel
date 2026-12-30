//! Issue #5671: a maintaining process counts the heartbeat ticks whose
//! heartbeat write or registry read failed, and both counters are on the real
//! `GET /metrics`.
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
    FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault, Sequence,
};
use ravel_object_store::memory::MemoryStore;
use ravel_server::{Mode, ServerConfig};

const WORKERS_PREFIX: &str = "sys/maintain/workers/";

const WRITE_FAILURES: &str = "ravel_maintain_heartbeat_write_failures_total";
const READ_FAILURES: &str = "ravel_maintain_registry_read_failures_total";
const WORKERS_LIVE: &str = "ravel_maintain_workers_live";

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
