//! Issue #5673: a process that serves queries with `--distributed-query`
//! counts the iterations of its query-worker heartbeat loop whose heartbeat
//! write or registry read failed, and both counters are on its `GET /metrics`.
//!
//! The counter tests start a real `Mode::Query` server over a [`FaultStore`],
//! so the loop is the one `ravel_server::start` spawns and the values come off
//! a real scrape. The server's heartbeat period is 60 s and no setting changes
//! it, so [`run_until_held`] steps tokio's clock instead of waiting.
//!
//! The server does not expose the live set its router reads, so the test of
//! that set calls `spawn_heartbeat` itself, with a live set of its own. So does
//! the drain test: a server that has shut down answers no scrape. Both read the
//! counters off [`FragmentMetrics`], which `/metrics` renders from.
//!
//! No retry layer sits between the loop and the store handed to `start`, so an
//! iteration issues one PUT and one LIST under `sys/query/workers/` and the
//! injected-fault count is the failed-iteration count. Each comparison is made
//! while the next iteration's PUT is held in the store: the loop is sequential,
//! so every earlier iteration has finished counting and no later one can start.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/fragment_tls.rs"]
mod fragment_tls;

use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;
use ravel_fleet::query_workers::{
    QUERY_WORKERS_PREFIX, QueryWorkers, RecordKeys, query_worker_key,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault, Sequence,
};
use ravel_object_store::memory::MemoryStore;
use ravel_query::distrib::codec::PROTOCOL_VERSION;
use ravel_query::distrib::partition::DistribThresholds;
use ravel_server::cluster::LastRead;
use ravel_server::config::DistribSettings;
use ravel_server::distrib::{FragmentMetrics, spawn_heartbeat};
use ravel_server::{Mode, ServerConfig};

const WRITE_FAILURES: &str = "ravel_query_worker_heartbeat_write_failures_total";
const READ_FAILURES: &str = "ravel_query_worker_registry_read_failures_total";
const FRAGMENT_KEY: [u8; 32] = [0x5a; 32];

/// The period `QueryWorkers::with_defaults` sets, which `start` uses.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);

/// Steps of tokio's clock before a test gives up. Each step pauses for
/// [`STEP_PAUSE`] of real time so the runtime can run what the step made due.
const MAX_STEPS: u32 = 2_000;
const STEP_PAUSE: Duration = Duration::from_millis(10);

fn distrib_settings() -> DistribSettings {
    DistribSettings {
        fragment_keys: vec![FRAGMENT_KEY],
        sql_ticket_keys: Some(vec![[0x5c; 32]]),
        max_inflight_fragments: 32,
        max_inflight_federated_resolves: 8,
        thresholds: DistribThresholds {
            min_store_bytes: 0,
            min_segments: 0,
            max_parallel_slices: 8,
        },
        fragment_listener: fragment_tls::listener_settings(),
        advertise_endpoint: None,
    }
}

fn query_config(distrib: Option<DistribSettings>) -> ServerConfig {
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
        mode: Mode::Query,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: ravel_server::tenant::build_resolver(Default::default(), false),
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: ravel_server::FoldTaskConfig::default(),
        maintain: ravel_server::MaintenanceTaskConfig::default(),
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
        distrib,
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
    distrib: Option<DistribSettings>,
) -> ravel_server::Running {
    let store: Arc<dyn ObjectStoreBackend> = store.clone();
    ravel_server::start(
        query_config(distrib),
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

/// The one `family{mode="query"}` sample in `body`. A family that is absent,
/// rendered twice, or not declared a counter panics.
fn sample(body: &str, family: &str) -> u64 {
    assert!(
        body.contains(&format!("# TYPE {family} counter\n")),
        "{family} is declared a counter"
    );
    let prefix = format!("{family}{{mode=\"query\"}} ");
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

/// Holds the heartbeat PUT of iteration `n`, the first being 1.
fn hold_write(store: &FaultStore<MemoryStore>, n: u64) -> GateHandle {
    store.hold(
        Op::Put,
        Some(QUERY_WORKERS_PREFIX.to_string()),
        Occurrence::Nth(n),
    )
}

/// Steps tokio's clock one heartbeat period at a time until the gated PUT is
/// held. A step that finds the loop still inside an iteration ends no sleep, so
/// stepping cannot skip an iteration. The wall clock, which stamps the records,
/// does not move with it.
async fn run_until_held(gate: &GateHandle) {
    for _ in 0..MAX_STEPS {
        tokio::time::sleep(STEP_PAUSE).await;
        if gate.held_count() == 1 {
            return;
        }
        tokio::time::pause();
        tokio::time::advance(HEARTBEAT_INTERVAL).await;
        tokio::time::resume();
    }
    panic!("the gated heartbeat write was not reached in {MAX_STEPS} steps");
}

fn release(gate: &GateHandle) {
    let held = gate.held();
    assert_eq!(held.len(), 1, "one heartbeat write is held");
    assert!(gate.release(held[0]), "the held write is released");
}

/// Failed and successful writes alternate over four iterations: the write
/// counter is the injected-fault count, not the iteration count, and the read
/// counter does not move.
#[tokio::test]
async fn write_failure_counter_equals_the_injected_put_failures() {
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_sequence(
            Sequence::new(Op::Put)
                .with_key_contains(QUERY_WORKERS_PREFIX)
                .then_fault(refused())
                .then_passthrough()
                .then_fault(refused())
                .then_passthrough(),
        ),
    ));
    let gate = hold_write(&store, 5);
    let running = start(&store, Some(distrib_settings())).await;

    run_until_held(&gate).await;
    let body = scrape(&running).await;

    let injected = store.fault_count(Op::Put, FaultKind::Permanent);
    assert_eq!(injected, 2, "every scripted PUT fault fired");
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        injected,
        "one increment for each iteration whose heartbeat write failed"
    );
    assert_eq!(sample(&body, READ_FAILURES), 0, "no registry read failed");

    release(&gate);
    running.shutdown().await.expect("graceful shutdown");
}

/// One read succeeds and the next three fail: the read counter is the
/// injected-fault count and the write counter does not move.
#[tokio::test]
async fn read_failure_counter_equals_the_injected_list_failures() {
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty()
            .with_sequence(
                Sequence::new(Op::List)
                    .with_key_contains(QUERY_WORKERS_PREFIX)
                    .then_passthrough(),
            )
            .with_rule(Rule::new(Op::List, refused()).with_key_contains(QUERY_WORKERS_PREFIX)),
    ));
    let gate = hold_write(&store, 5);
    let running = start(&store, Some(distrib_settings())).await;

    run_until_held(&gate).await;
    let body = scrape(&running).await;

    let injected = store.fault_count(Op::List, FaultKind::Permanent);
    assert_eq!(injected, 3, "every read after the first failed");
    assert_eq!(
        sample(&body, READ_FAILURES),
        injected,
        "one increment for each iteration whose registry read failed"
    );
    assert_eq!(
        sample(&body, WRITE_FAILURES),
        0,
        "no heartbeat write failed"
    );

    release(&gate);
    running.shutdown().await.expect("graceful shutdown");
}

/// With no fault, both families are at 0 while the first iteration has not
/// finished its write, and still 0 after three iterations that succeeded.
#[tokio::test]
async fn both_families_render_zero_before_any_failure() {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let gate = store.hold(
        Op::Put,
        Some(QUERY_WORKERS_PREFIX.to_string()),
        Occurrence::Always,
    );
    let running = start(&store, Some(distrib_settings())).await;

    for iteration in 1..=4 {
        run_until_held(&gate).await;
        let body = scrape(&running).await;
        for family in [WRITE_FAILURES, READ_FAILURES] {
            assert_eq!(
                sample(&body, family),
                0,
                "{family} is 0 before iteration {iteration} writes"
            );
        }
        if iteration < 4 {
            release(&gate);
        }
    }
    assert!(
        store.counters_snapshot().is_empty(),
        "no fault was injected"
    );

    // Every PUT is held, the drain write at shutdown included.
    release(&gate);
    let drain = tokio::spawn({
        let gate = gate.clone();
        async move {
            gate.wait_until_held(1).await;
            release(&gate);
        }
    });
    running.shutdown().await.expect("graceful shutdown");
    drain.await.expect("the drain write is released");
}

/// A query server without `--distributed-query` runs no heartbeat loop and
/// renders neither family.
#[tokio::test]
async fn neither_family_renders_without_distributed_query() {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let running = start(&store, None).await;
    let body = scrape(&running).await;
    for family in [WRITE_FAILURES, READ_FAILURES] {
        assert!(!body.contains(family), "{family} is absent");
    }
    running.shutdown().await.expect("graceful shutdown");
}

fn query_workers(endpoint: &str) -> QueryWorkers {
    let keys = RecordKeys::from_file_keys(&[FRAGMENT_KEY]).expect("one record key");
    QueryWorkers::with_defaults(endpoint, PROTOCOL_VERSION, keys)
}

fn wall_now_ns() -> i64 {
    ravel_ingest::Clock::now_ns(&ravel_ingest::SystemClock)
}

/// The first read admits a sibling and every later one fails: the live set the
/// router reads still holds both workers although the sibling's record is gone.
#[tokio::test]
async fn failed_reads_leave_the_last_live_set_in_place() {
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty()
            .with_sequence(
                Sequence::new(Op::List)
                    .with_key_contains(QUERY_WORKERS_PREFIX)
                    .then_passthrough(),
            )
            .with_rule(Rule::new(Op::List, refused()).with_key_contains(QUERY_WORKERS_PREFIX)),
    ));
    let sibling = query_workers("127.0.0.1:7001");
    sibling
        .write_heartbeat(store.inner(), wall_now_ns())
        .await
        .expect("sibling heartbeat");
    let own = Arc::new(query_workers("127.0.0.1:7000"));
    let gate = hold_write(&store, 4);
    let live = Arc::new(RwLock::new(Arc::new(Vec::new())));
    let metrics = Arc::new(FragmentMetrics::new());
    let (stop, stop_rx) = tokio::sync::oneshot::channel();
    let registry = tokio::sync::watch::Sender::new(LastRead::default());
    let mut first_read = registry.subscribe();
    let handle = spawn_heartbeat(
        own.clone(),
        store.clone(),
        Arc::new(ravel_ingest::SystemClock),
        live.clone(),
        registry,
        metrics.clone(),
        stop_rx,
    )
    .expect("the default heartbeat period is non-zero");
    first_read.changed().await.expect("the first registry read");
    store
        .inner()
        .delete(&query_worker_key(&sibling.process_id().to_string()))
        .await
        .expect("delete the sibling record");

    run_until_held(&gate).await;
    assert_eq!(store.fault_count(Op::List, FaultKind::Permanent), 2);
    assert_eq!(metrics.query_worker_registry_read_failures_total(), 2);
    assert_eq!(metrics.query_worker_heartbeat_write_failures_total(), 0);
    let mut routed: Vec<String> = live.read().iter().map(|r| r.process_id.clone()).collect();
    routed.sort_unstable();
    let mut expected = vec![
        own.process_id().to_string(),
        sibling.process_id().to_string(),
    ];
    expected.sort_unstable();
    assert_eq!(routed, expected, "a failed read keeps the last live set");

    release(&gate);
    stop.send(()).expect("the loop is still running");
    handle.await.expect("the loop exits");
}

/// Every PUT under the prefix fails, the drain write at shutdown included: the
/// counter covers the iterations and not the drain.
#[tokio::test]
async fn a_failed_drain_write_is_not_counted() {
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty()
            .with_rule(Rule::new(Op::Put, refused()).with_key_contains(QUERY_WORKERS_PREFIX)),
    ));
    let metrics = Arc::new(FragmentMetrics::new());
    let registry = tokio::sync::watch::Sender::new(LastRead::default());
    let mut first_read = registry.subscribe();
    let (stop, stop_rx) = tokio::sync::oneshot::channel();
    let handle = spawn_heartbeat(
        Arc::new(query_workers("127.0.0.1:7000")),
        store.clone(),
        Arc::new(ravel_ingest::SystemClock),
        Arc::new(RwLock::new(Arc::new(Vec::new()))),
        registry,
        metrics.clone(),
        stop_rx,
    )
    .expect("the default heartbeat period is non-zero");
    first_read.changed().await.expect("the first registry read");
    stop.send(()).expect("the loop is still running");
    handle.await.expect("the loop exits");

    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Permanent),
        2,
        "the first iteration's write and the drain write both failed"
    );
    assert_eq!(metrics.query_worker_heartbeat_write_failures_total(), 1);
}
