//! The join step of `Running::shutdown`, which is what SIGTERM calls in the
//! binary: one background task held in a store call costs neither the steps
//! after the joins nor the other tasks anything. Nor does a metadata flush that
//! is held there, which runs beside the joins and the audit drain.
//!
//! The server has a [`FaultStore`] that holds its calls over the bucket. The
//! servers, the bucket and tokio's timers share one [`SteppedClock`], and
//! [`elapse`] moves tokio's timers alone, which is what the shutdown deadlines
//! run on, so no assertion depends on how fast the host is. Each test reads the
//! log of its own thread. The overrun counter is process-wide: each test that
//! overruns `--shutdown-timeout` holds [`OVERRUNS`] for writing, and each test
//! that asserts the counter stands still holds it for reading.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/stepped_shutdown.rs"]
mod stepped_shutdown;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use prost::Message as _;
use ravel_alerting::lease::alert_lease_key;
use ravel_alerting::{Rule, RuleCondition, RuleQuery, ThresholdOp};
use ravel_catalog::{config_key, metrics_meta_key, read_metrics_meta};
use ravel_commit::keys;
use ravel_ingest::{AdmissionLimits, Clock as _, SystemClock};
use ravel_maintain::query_audit::QUERY_AUDIT_SHARD;
use ravel_maintain::worker_set::{MaintainRecordKeys, heartbeat_key};
use ravel_maintain::{AuditMode, AuditPipelineConfig};
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_otlp::metadata::{MetricKind, MetricMetadata};
use ravel_proto::sys::v1::WorkerHeartbeat;
use ravel_query::QueryConcurrencyLimit;
use ravel_server::alert_sink::AlertSink;
use ravel_server::alerting::{
    ALERT_SHARD, AlertEvalConfig, PublishedAlerts, PublishedRead, RuleHealth,
};
use ravel_server::tenancy::TENANCY_MARKER_KEY;
use ravel_server::tenant::{OidcRefreshParams, build_resolver};
use ravel_server::{FoldTaskConfig, Mode, Running, ServerConfig, drain_overrun_total};
use ravel_tenant_resolve::OidcJwksCache;
use ravel_types::{Signal, TenantId};
use tokio::task::JoinHandle;
use uuid::Uuid;

use stepped_clock::{
    HEARTBEAT, MAX_POLLS, PASS_INTERVAL, POLL_PAUSE, SteppedClock, pass_current, process_id,
    registry_current, release, start, stop, wait_held, wait_until,
};
use stepped_shutdown::{
    ABANDONED, CapturedLog, PAST_THE_JOINS, SHUTDOWN_TIMEOUT, begin_stop, elapse, query, settle,
    stopped_in_time,
};

const TOKEN: &str = "token";
const RULE: &str = "always";
const DRAINED: i64 = i64::MIN;
/// The interval of every loop this file configures one for, and the lifecycle
/// refresh's own. Each falls due in a step of [`HEARTBEAT`].
const CYCLE: Duration = Duration::from_secs(60);
/// The metric family whose metadata the final flush writes.
const FAMILY: &str = "http_requests_total";

/// Keeps the test that overruns `--shutdown-timeout` apart from those that
/// assert that [`drain_overrun_total`] does not move.
static OVERRUNS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

type Store = Arc<FaultStore<Arc<MemoryStore>>>;

/// A background task, and a store call that its cycles alone make.
#[derive(Clone, Copy)]
struct Task {
    /// What the warning calls it.
    name: &'static str,
    op: Op,
    key: fn() -> String,
}

const ALERTS: Task = Task {
    name: "alert evaluation",
    op: Op::Put,
    key: || alert_lease_key(&tenant().hash()),
};
const LIFECYCLE: Task = Task {
    name: "lifecycle refresh",
    op: Op::Get,
    key: || config_key(&limited_tenant().hash()),
};
/// The tasks with a store call, the alert evaluation left out.
const OTHERS: [Task; 4] = [
    Task {
        name: "store probe",
        op: Op::Get,
        key: || TENANCY_MARKER_KEY.to_string(),
    },
    Task {
        name: "admission reconcile",
        op: Op::Put,
        key: || "/m/admission/".to_string(),
    },
    Task {
        name: "query admission reconcile",
        op: Op::Put,
        key: || "admission/query/".to_string(),
    },
    LIFECYCLE,
];

fn tenant() -> TenantId {
    TenantId::new("joins")
}

/// A tenant with admission limits and no data, so that the lifecycle refresh
/// reads its config record and the maintenance pass does not.
fn limited_tenant() -> TenantId {
    TenantId::new("limited")
}

/// A process that runs the maintenance loop and, when `rules` is set, evaluates
/// one rule whose condition always holds. Only a drain ends an audit batch.
fn config(clock: &SteppedClock, rules: bool) -> ServerConfig {
    let keys = MaintainRecordKeys::from_file_keys(&[[7; 32]]).expect("one key");
    let mut config = clock.drive(support::config(Mode::All, &tenant(), true, Some(keys)));
    config.shutdown_timeout = SHUTDOWN_TIMEOUT;
    config.tenant_resolver = build_resolver(HashMap::from([(TOKEN.to_string(), tenant())]), false);
    config.store_probe_interval = CYCLE;
    config.admission_reconcile_interval = CYCLE;
    config.query_concurrency_limit = QueryConcurrencyLimit::Bounded(8);
    config.limits.tenants = HashMap::from([(limited_tenant(), AdmissionLimits::default())]);
    config.audit_pipeline = Some(AuditPipelineConfig {
        max_batch: 1_000,
        max_age: Duration::from_secs(3_600),
        audit_mode: AuditMode::Required,
        ..Default::default()
    });
    if rules {
        config.alerting = alerting(Vec::new());
    }
    config
}

fn alerting(sinks: Vec<AlertSink>) -> AlertEvalConfig {
    let rule = Rule {
        rule_id: RULE.to_string(),
        query: RuleQuery::Promql("1".to_string()),
        condition: RuleCondition::Threshold {
            op: ThresholdOp::Gt,
            threshold: 0.5,
        },
        labels: Vec::new(),
        annotations: Vec::new(),
        for_duration: None,
        max_alert_generation: None,
        repeat_interval: None,
    };
    AlertEvalConfig {
        enabled: true,
        interval: PASS_INTERVAL,
        rules: Arc::new(HashMap::from([(tenant().hash(), vec![rule])])),
        sinks: Arc::new(sinks),
        ..AlertEvalConfig::default()
    }
}

async fn bucket() -> (Arc<MemoryStore>, SteppedClock, Store) {
    let bucket = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&bucket);
    support::publish_segment(&bucket, &tenant()).await;
    let store = Arc::new(FaultStore::new(bucket.clone(), FaultPlan::empty()));
    (bucket, clock, store)
}

/// Send one gauge point in buffered mode. It gives the tenant the usage that
/// the admission reconcile writes, and the drain a buffer to flush.
async fn write_one_point(running: &Running) {
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "joins".to_string(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: SystemClock.now_ns().unsigned_abs(),
                            value: Some(Value::AsDouble(1.0)),
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let response = reqwest::Client::new()
        .post(format!("http://{}/v1/metrics", running.http_addr))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "buffered")
        .body(request.encode_to_vec())
        .send()
        .await
        .expect("request");
    assert_eq!(response.status(), 200);
}

fn hold(store: &Store, task: Task, occurrence: Occurrence) -> GateHandle {
    store.hold(task.op, Some((task.key)()), occurrence)
}

/// Start `config`, and return once a cycle of `task` is held in its store call
/// and the other loops have ended the cycles that fell due with it.
async fn start_holding(
    config: ServerConfig,
    task: Task,
    (bucket, clock, store): &(Arc<MemoryStore>, SteppedClock, Store),
) -> (Running, GateHandle) {
    let a = start(config, store).await;
    write_one_point(&a).await;
    registry_current(clock, &[&a]).await;
    let gate = hold(store, task, Occurrence::Nth(1));
    clock.advance(bucket, HEARTBEAT).await;
    wait_held(&gate, task.name).await;
    registry_current(clock, &[&a]).await;
    pass_current(clock, &[&a]).await;
    settle().await;
    (a, gate)
}

/// The stamp of the registry record of `id`.
async fn stamp(bucket: &MemoryStore, id: Uuid) -> i64 {
    let record = bucket.get(&heartbeat_key(&id), GetRange::Full).await;
    WorkerHeartbeat::decode(record.expect("the record").data)
        .expect("a heartbeat")
        .heartbeat_unix_ns
}

/// Wait until the worker `id` is marked as drained. The joins of the fold,
/// maintenance and scrub tasks have then ended, so the drain is at its join
/// step and every task there has been signalled.
async fn wait_drained(bucket: &MemoryStore, id: Uuid) {
    for _ in 0..MAX_POLLS {
        if stamp(bucket, id).await == DRAINED {
            return;
        }
        tokio::time::sleep(POLL_PAUSE).await;
    }
    panic!("no drained stamp");
}

/// The value of `tasks` in the one warning on joins that were given up.
fn abandoned(log: &CapturedLog) -> String {
    let warnings = log.lines(ABANDONED);
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    let (_, rest) = warnings[0].split_once("tasks=\"").expect("a tasks field");
    rest.split_once('"').expect("a closing quote").0.to_string()
}

async fn commits(bucket: &MemoryStore, signal: Signal, shard: u32) -> usize {
    let prefix = keys::commit_shard_prefix(&tenant().hash(), signal, shard).expect("prefix");
    list_all(bucket, &prefix).await.expect("list").len()
}

/// Stop a server while a cycle of `task` is held and the audit record of a
/// query is in the batch. The record is durable, the shutdown is on time, and
/// the warning names `task` and nothing else.
async fn the_audit_drain_keeps_its_time(task: Task) {
    let _no_overrun = OVERRUNS.read().await;
    let name = task.name;
    let log = CapturedLog::default();
    let _guard = log.install();
    let world = bucket().await;
    let bucket = &world.0;
    // Without rules, so the two queries below are all the pipeline gets.
    let rules = name == ALERTS.name;
    let (a, gate) = start_holding(config(&world.1, rules), task, &world).await;
    let id = process_id(&a).await;

    let service = a.query_service.clone().expect("a query service");
    assert!(query(service.clone(), &tenant()).await, "flushed when idle");
    assert_eq!(commits(bucket, Signal::Audit, QUERY_AUDIT_SHARD).await, 1);
    let buffered = tokio::spawn(async move { query(service, &tenant()).await });
    settle().await;
    assert!(!buffered.is_finished(), "{name}: its record is buffered");

    let overruns = drain_overrun_total();
    let stopping = begin_stop(a).await;
    wait_drained(bucket, id).await;
    settle().await;
    assert!(!stopping.is_finished(), "{name}: the join waits");
    elapse(PAST_THE_JOINS).await;
    stopped_in_time(stopping).await;

    assert_eq!(gate.held_count(), 1, "{name}: the cycle still runs");
    assert_eq!(drain_overrun_total(), overruns, "{name}");
    assert_eq!(
        commits(bucket, Signal::Audit, QUERY_AUDIT_SHARD).await,
        2,
        "{name}: the batch is durable"
    );
    assert!(buffered.await.expect("no panic"), "{name}");
    assert_eq!(abandoned(&log), name);
}

#[tokio::test]
async fn a_slow_alert_tick_does_not_cost_the_audit_drain_its_time() {
    the_audit_drain_keeps_its_time(ALERTS).await;
}

#[tokio::test]
async fn a_slow_probe_reconcile_or_refresh_does_not_cost_the_audit_drain_its_time() {
    for task in OTHERS {
        the_audit_drain_keeps_its_time(task).await;
    }
}

/// The other tasks are signalled while the alert join waits, and not after it:
/// none starts a cycle that falls due in between.
#[tokio::test]
async fn a_slow_alert_tick_delays_the_signal_of_no_other_task() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let world = bucket().await;
    let (config, jwks) = every_task(&world.1).await;
    let (a, held) = start_holding(config, ALERTS, &world).await;
    let id = process_id(&a).await;
    let stopping = begin_stop(a).await;
    wait_drained(&world.0, id).await;
    settle().await;

    for task in OTHERS {
        hold(&world.2, task, Occurrence::Always);
    }
    let fetched = jwks.load(Ordering::SeqCst);
    // Longer than a jittered cycle, and short of the deadline of the joins.
    let step = Duration::from_secs(100);
    elapse(step).await;
    settle().await;
    // A gate lists the calls that every gate of its store holds.
    let calls: Vec<_> = held
        .held_details()
        .into_iter()
        .map(|c| (c.1, c.2))
        .collect();
    assert_eq!(calls, [(ALERTS.op, (ALERTS.key)())], "no other cycle ran");
    assert_eq!(jwks.load(Ordering::SeqCst), fetched, "nor a JWKS refresh");
    assert!(!stopping.is_finished(), "the alert join still waits");

    elapse(PAST_THE_JOINS - step).await;
    stopped_in_time(stopping).await;
    assert_eq!(held.held_count(), 1, "the tick still runs");
    assert_eq!(abandoned(&log), ALERTS.name);
}

/// The stamp waits for the fold, maintenance and scrub joins alone.
#[tokio::test]
async fn the_drained_stamp_does_not_wait_for_a_slow_alert_tick_or_refresh() {
    for task in [ALERTS, LIFECYCLE] {
        let log = CapturedLog::default();
        let _guard = log.install();
        let world = bucket().await;
        let (a, gate) = start_holding(config(&world.1, true), task, &world).await;
        let id = process_id(&a).await;
        assert_ne!(stamp(&world.0, id).await, DRAINED);

        let stopping = begin_stop(a).await;
        wait_drained(&world.0, id).await;
        assert_eq!(gate.held_count(), 1, "{}", task.name);
        assert!(!stopping.is_finished(), "{}", task.name);
        assert_eq!(log.lines(ABANDONED), [""; 0], "no join is given up yet");

        settle().await;
        elapse(PAST_THE_JOINS).await;
        stopped_in_time(stopping).await;
        assert_eq!(abandoned(&log), task.name);
    }
}

/// A server on a loopback port that answers each request with `body` and counts
/// them.
async fn answering(body: &'static str) -> (SocketAddr, Arc<AtomicU64>) {
    let calls = Arc::new(AtomicU64::new(0));
    let counter = calls.clone();
    let app = axum::Router::new().fallback(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        async move { ([("content-type", "application/json")], body) }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("address");
    tokio::spawn(async move { axum::serve(listener, app).await });
    (addr, calls)
}

/// [`config`] with every task of the join step running, and the count of its
/// JWKS fetches.
async fn every_task(clock: &SteppedClock) -> (ServerConfig, Arc<AtomicU64>) {
    // The P-256 public key of RFC 7517 appendix A.1.
    const JWKS: &str = r#"{"keys":[{"kty":"EC","crv":"P-256","alg":"ES256","kid":"1",
        "x":"MKBCTNIcKUSDii11ySs3526iDZ8AiTo7Tu6KPAqv7D4",
        "y":"4Etl6SRW2YiLUrN5vfvVHuhp7x8PxltmWWlbbM4IFyM"}]}"#;
    let (jwks, fetches) = answering(JWKS).await;
    let mut config = config(clock, true);
    config.fold = FoldTaskConfig {
        enabled: true,
        fold_interval: PASS_INTERVAL,
        ..FoldTaskConfig::default()
    };
    config.oidc_refresh = Some(OidcRefreshParams {
        cache: Arc::new(OidcJwksCache::new().expect("a cache")),
        jwks_url: format!("http://{jwks}/jwks"),
        interval: CYCLE,
    });
    (config, fetches)
}

#[tokio::test]
async fn a_healthy_shutdown_logs_no_abandoned_join() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (bucket, clock, store) = bucket().await;
    let a = start(every_task(&clock).await.0, &store).await;
    registry_current(&clock, &[&a]).await;
    clock.advance(&bucket, HEARTBEAT).await;
    registry_current(&clock, &[&a]).await;
    pass_current(&clock, &[&a]).await;
    settle().await;
    stop(a).await;
    assert_eq!(log.lines(ABANDONED), [""; 0]);
}

/// A drain that reaches the joins after their deadline gives them all up, those
/// of idle tasks too, and the warning names each.
#[tokio::test]
async fn a_drain_late_at_the_joins_names_every_task() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (_bucket, clock, store) = bucket().await;
    let a = start(every_task(&clock).await.0, &store).await;
    registry_current(&clock, &[&a]).await;
    let data = format!("t/{}/m/l0/", tenant().hash().to_hex());
    let flush = store.hold(Op::Put, Some(data), Occurrence::Nth(1));
    write_one_point(&a).await;

    let stopping = begin_stop(a).await;
    wait_held(&flush, "the ingest flush").await;
    elapse(PAST_THE_JOINS).await;
    settle().await;
    assert_eq!(log.lines(ABANDONED), [""; 0], "the flush comes first");
    release(&flush);
    stopped_in_time(stopping).await;
    assert_eq!(
        abandoned(&log),
        "scheduled fold, maintenance, scrub, alert evaluation, JWKS refresh, store probe, \
         admission reconcile, query admission reconcile, lifecycle refresh"
    );
}

/// The health the evaluator published for [`RULE`], once a tick has ended.
async fn health(published: &PublishedAlerts) -> RuleHealth {
    let read = || match published.read(&tenant().hash()) {
        PublishedRead::Published(snapshot) => Some(snapshot.rule_health[RULE].clone()),
        _ => None,
    };
    wait_until("the tick to end", || read().is_some()).await;
    read().expect("published")
}

/// What a tick does once its store call is answered, by when that is. In the
/// required audit mode a tick that goes on after the audit drain refuses its
/// rule, which the same tick fires before it. In the best-effort mode the lost
/// record refuses nothing, as for any record the pipeline loses in that mode.
#[tokio::test]
async fn an_abandoned_tick_whose_audit_record_is_refused_writes_and_sends_nothing() {
    for (mode, abandon, fires) in [
        (AuditMode::Required, false, true),
        (AuditMode::Required, true, false),
        (AuditMode::BestEffort, true, true),
    ] {
        let case = format!("{mode:?}, abandon={abandon}");
        let log = CapturedLog::default();
        let _guard = log.install();
        let world = bucket().await;
        let (sink, notified) = answering("{}").await;
        let mut config = config(&world.1, true);
        config.alerting = alerting(vec![AlertSink::webhook(format!("http://{sink}/"))]);
        config.audit_pipeline = Some(AuditPipelineConfig {
            audit_mode: mode,
            ..Default::default()
        });
        let (a, gate) = start_holding(config, ALERTS, &world).await;
        let published = a.published_alerts.clone();
        let id = process_id(&a).await;

        if abandon {
            let stopping = begin_stop(a).await;
            wait_drained(&world.0, id).await;
            settle().await;
            elapse(PAST_THE_JOINS).await;
            stopped_in_time(stopping).await;
            assert_eq!(abandoned(&log), ALERTS.name, "{case}");
            assert_eq!(commits(&world.0, Signal::Alerts, ALERT_SHARD).await, 0);
            release(&gate);
        } else {
            release(&gate);
            health(&published).await;
            stop(a).await;
        }

        match health(&published).await {
            RuleHealth::Ok => assert!(fires, "{case}"),
            RuleHealth::Err(err) => {
                assert!(!fires, "{case}: {err}");
                assert!(err.contains("audit record"), "{case}: {err}");
            }
            RuleHealth::Unknown => panic!("{case}: the tick had the lease"),
        }
        let transitions = commits(&world.0, Signal::Alerts, ALERT_SHARD).await;
        assert_eq!(transitions, usize::from(fires), "{case}");
        // The tick delivers before it publishes.
        assert_eq!(notified.load(Ordering::SeqCst), u64::from(fires), "{case}");
    }
}

/// Hand `sink` the metadata of [`FAMILY`].
fn observe_family(sink: &ravel_ingest::MetadataSink) {
    let family = MetricMetadata {
        family_name: FAMILY.to_string(),
        kind: MetricKind::Counter,
        help: "requests".to_string(),
        unit: String::new(),
    };
    sink.observe(&tenant(), tenant().hash(), [family]);
}

/// Hold the next read of the metadata record, which starts a flush.
fn hold_metadata(store: &Store) -> GateHandle {
    let key = metrics_meta_key(&tenant().hash());
    store.hold(Op::Get, Some(key), Occurrence::Nth(1))
}

/// Whether the metadata record in the bucket has [`FAMILY`].
async fn family_stored(bucket: &MemoryStore) -> bool {
    read_metrics_meta(bucket, &tenant().hash())
        .await
        .expect("the metadata record decodes")
        .is_some_and(|(entries, _)| entries.iter().any(|entry| entry.family_name == FAMILY))
}

/// Run a query whose audit record stays in the batch until the audit drain, and
/// return it. The bucket then has one audit commit, of the query before it.
async fn buffer_an_audit_record(running: &Running, bucket: &MemoryStore) -> JoinHandle<bool> {
    let service = running.query_service.clone().expect("a query service");
    assert!(query(service.clone(), &tenant()).await, "flushed when idle");
    assert_eq!(commits(bucket, Signal::Audit, QUERY_AUDIT_SHARD).await, 1);
    let buffered = tokio::spawn(async move { query(service, &tenant()).await });
    settle().await;
    assert!(!buffered.is_finished(), "its record is buffered");
    buffered
}

/// Stop a server with a buffered audit record while its metadata flush is held,
/// and return once the record is durable, with the flush still held.
async fn stop_with_a_held_metadata_flush(
    (bucket, clock, store): &(Arc<MemoryStore>, SteppedClock, Store),
) -> (JoinHandle<anyhow::Result<()>>, GateHandle) {
    let a = start(config(clock, false), store).await;
    registry_current(clock, &[&a]).await;
    let buffered = buffer_an_audit_record(&a, bucket).await;
    let gate = hold_metadata(store);
    observe_family(a.metadata_sink.as_ref().expect("a sink"));

    let stopping = begin_stop(a).await;
    wait_held(&gate, "the metadata flush").await;
    wait_until("the audit drain", || buffered.is_finished()).await;
    assert!(buffered.await.expect("no panic"), "its record is durable");
    assert_eq!(
        commits(bucket, Signal::Audit, QUERY_AUDIT_SHARD).await,
        2,
        "the batch is durable"
    );
    settle().await;
    assert_eq!(gate.held_count(), 1, "the metadata call is still held");
    assert!(!stopping.is_finished(), "the shutdown waits for the flush");
    assert!(!family_stored(bucket).await);
    (stopping, gate)
}

#[tokio::test]
async fn a_slow_metadata_flush_does_not_cost_the_audit_drain_its_time() {
    let _no_overrun = OVERRUNS.read().await;
    let world = bucket().await;
    let overruns = drain_overrun_total();
    let (stopping, gate) = stop_with_a_held_metadata_flush(&world).await;
    release(&gate);
    stopped_in_time(stopping).await;
    assert_eq!(drain_overrun_total(), overruns);
    assert!(family_stored(&world.0).await);
}

/// The flush has no bound of its own, and one that the end of
/// `--shutdown-timeout` cuts off is an overrun.
#[tokio::test]
async fn a_metadata_flush_held_until_the_shutdown_timeout_is_an_overrun() {
    let _overrun = OVERRUNS.write().await;
    let world = bucket().await;
    let overruns = drain_overrun_total();
    let (stopping, gate) = stop_with_a_held_metadata_flush(&world).await;
    elapse(PAST_THE_JOINS).await;
    settle().await;
    assert!(!stopping.is_finished(), "the deadline of the joins is none");
    elapse(SHUTDOWN_TIMEOUT - PAST_THE_JOINS).await;
    let outcome = stopping.await.expect("the shutdown does not panic");
    let err = outcome.expect_err("an overrun").to_string();
    assert!(err.contains("exceeded --shutdown-timeout"), "{err}");
    assert_eq!(drain_overrun_total(), overruns + 1);
    assert_eq!(gate.held_count(), 1, "the flush was cut off");
}

/// The flush starts with the joins and not after them.
#[tokio::test]
async fn a_slow_alert_tick_does_not_delay_the_metadata_flush() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let world = bucket().await;
    let (a, tick) = start_holding(config(&world.1, true), ALERTS, &world).await;
    let id = process_id(&a).await;
    observe_family(a.metadata_sink.as_ref().expect("a sink"));
    assert!(!family_stored(&world.0).await);

    let stopping = begin_stop(a).await;
    wait_drained(&world.0, id).await;
    // Not a wait for the record: that could last until the sink's own window
    // ends, which writes it too.
    settle().await;
    assert!(family_stored(&world.0).await, "written beside the joins");
    assert_eq!(tick.held_count(), 1, "the tick still runs");
    assert!(!stopping.is_finished(), "the alert join waits");
    assert_eq!(log.lines(ABANDONED), [""; 0], "no join is given up yet");

    elapse(PAST_THE_JOINS).await;
    stopped_in_time(stopping).await;
    assert_eq!(abandoned(&log), ALERTS.name);
}

/// The deadline of the joins is not one of the metadata flush: a drain that
/// reaches the joins after it still waits for the flush.
#[tokio::test]
async fn a_drain_late_at_the_joins_waits_for_the_metadata_flush() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (bucket, clock, store) = bucket().await;
    let a = start(config(&clock, false), &store).await;
    registry_current(&clock, &[&a]).await;
    let sink = a.metadata_sink.clone().expect("a sink");
    let data = format!("t/{}/m/l0/", tenant().hash().to_hex());
    let ingest = store.hold(Op::Put, Some(data), Occurrence::Nth(1));
    write_one_point(&a).await;

    let stopping = begin_stop(a).await;
    wait_held(&ingest, "the ingest flush").await;
    // The sink's own window ends in this step, so it has to be over before the
    // gate on the record is set.
    elapse(PAST_THE_JOINS).await;
    settle().await;
    let gate = hold_metadata(&store);
    observe_family(&sink);
    release(&ingest);
    wait_held(&gate, "the metadata flush").await;
    wait_until("the joins", || !log.lines(ABANDONED).is_empty()).await;
    settle().await;
    assert!(!stopping.is_finished(), "the shutdown waits for the flush");
    assert!(!family_stored(&bucket).await);

    release(&gate);
    stopped_in_time(stopping).await;
    assert!(family_stored(&bucket).await);
}

/// A store that panics on the write of an audit object, which ends the audit
/// pipeline's task: the one thing its drain reports as an error.
struct PanicsOnAudit(Store);

#[async_trait::async_trait]
impl ObjectStoreBackend for PanicsOnAudit {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        assert!(!key.contains("/u/l0/"), "no audit object is written");
        self.0.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.0.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.0.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.0.list(prefix, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.0.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.0.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.0.capabilities()
        }
    }
}

/// Stop a server whose audit pipeline has failed while its metadata flush is
/// held, and return once the log has the error, with the flush still held.
async fn stop_with_a_failed_audit_drain(
    (_, clock, store): &(Arc<MemoryStore>, SteppedClock, Store),
    log: &CapturedLog,
) -> (JoinHandle<anyhow::Result<()>>, GateHandle) {
    let panics = Arc::new(PanicsOnAudit(store.clone()));
    let a = start(config(clock, false), &panics).await;
    registry_current(clock, &[&a]).await;
    let service = a.query_service.clone().expect("a query service");
    assert!(!query(service, &tenant()).await, "its audit record is lost");
    let gate = hold_metadata(store);
    observe_family(a.metadata_sink.as_ref().expect("a sink"));

    let stopping = begin_stop(a).await;
    wait_held(&gate, "the metadata flush").await;
    let failed = "query-audit drain failed";
    wait_until("the audit drain to fail", || !log.lines(failed).is_empty()).await;
    let lines = log.lines(failed);
    assert_eq!(lines.len(), 1, "{lines:#?}");
    assert!(lines[0].contains("audit flush task panicked"), "{lines:#?}");
    settle().await;
    assert!(!stopping.is_finished(), "the error does not end the flush");
    (stopping, gate)
}

#[tokio::test]
async fn an_error_of_the_audit_drain_is_returned_after_the_metadata_flush() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let world = bucket().await;
    let (stopping, gate) = stop_with_a_failed_audit_drain(&world, &log).await;
    release(&gate);
    let outcome = stopping.await.expect("the shutdown does not panic");
    let err = outcome.expect_err("the audit drain failed").to_string();
    assert!(err.contains("audit flush task panicked"), "{err}");
    assert!(family_stored(&world.0).await);
}

/// The overrun is the error returned, so the log alone has the other one.
#[tokio::test]
async fn an_overrun_of_the_metadata_flush_leaves_the_audit_error_in_the_log() {
    let _overrun = OVERRUNS.write().await;
    let log = CapturedLog::default();
    let _guard = log.install();
    let world = bucket().await;
    let (stopping, _gate) = stop_with_a_failed_audit_drain(&world, &log).await;
    elapse(SHUTDOWN_TIMEOUT).await;
    let outcome = stopping.await.expect("the shutdown does not panic");
    let err = outcome.expect_err("an overrun").to_string();
    assert!(err.contains("exceeded --shutdown-timeout"), "{err}");
}
