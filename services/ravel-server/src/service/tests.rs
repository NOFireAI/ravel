//! The control ordering every query operation in this module promises.
//!
//! Each test here pins one step of the seven, on the path where that step used
//! to be missing or out of order: analytics and exemplars ran outside the
//! admission ceiling, exemplars recorded no cost at all, and only the SQL
//! surface recorded a spend when a client disconnected mid-query. The
//! wire-level behavior of each surface stays pinned by its own end-to-end
//! suite; what is pinned here is the order, which no end-to-end assertion can
//! see.

#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::http::{HeaderMap, HeaderValue, StatusCode};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_maintain::{AuditEvent, MaintainError, NoopQueryAuditSink};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_query::{EngineConfig, QueryConcurrencyLimit};
use ravel_tenant_resolve::StaticBearerTokenResolver;
use ravel_types::TenantId;
use ravel_types::accounting::{AccountedOp, QueryWorkloadClass};

use super::*;

const TOKEN: &str = "acme-token";
const NOW_NS: i64 = 1_700_000_000_000_000_000;
const NOW_MS: i64 = NOW_NS / 1_000_000;

/// The failure of a call whose success value is not `Debug` (an outcome
/// carries a whole matrix), so a test can assert on the error without the
/// service's outcome types having to derive `Debug` for it.
fn err_of<T>(result: Result<T, ServiceError>) -> ServiceError {
    match result {
        Ok(_) => panic!("expected a failure"),
        Err(err) => err,
    }
}

fn tenant() -> TenantId {
    TenantId::new("acme".to_string())
}

struct FixedClock;

impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

fn bearer(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        axum::http::header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).expect("header value"),
    );
    headers
}

/// Every usage record the guard folded, in order, with the outcome status and
/// the spend it carried.
#[derive(Default)]
struct RecordingUsage {
    records: Mutex<Vec<(TenantHash, UsageStatus, QueryAccountingSnapshot)>>,
}

impl RecordingUsage {
    fn records(&self) -> Vec<(TenantHash, UsageStatus, QueryAccountingSnapshot)> {
        self.records.lock().expect("lock").clone()
    }
}

impl QueryUsageSink for RecordingUsage {
    fn record_usage(
        &self,
        tenant_hash: TenantHash,
        status: UsageStatus,
        accounting: &QueryAccountingSnapshot,
        _estimate: &CostEstimate,
    ) {
        self.records
            .lock()
            .expect("lock")
            .push((tenant_hash, status, *accounting));
    }
}

/// Every completed-query cost record, which only a query that produced an
/// answer folds.
#[derive(Default)]
struct RecordingCost {
    records: Mutex<Vec<(TenantHash, QueryAccountingSnapshot)>>,
}

impl RecordingCost {
    fn records(&self) -> Vec<(TenantHash, QueryAccountingSnapshot)> {
        self.records.lock().expect("lock").clone()
    }
}

impl QueryCostRecorder for RecordingCost {
    fn record(
        &self,
        accounting: &QueryAccountingSnapshot,
        _estimate: &CostEstimate,
        tenant_hash: TenantHash,
        _workload_class: QueryWorkloadClass,
    ) {
        self.records
            .lock()
            .expect("lock")
            .push((tenant_hash, *accounting));
    }
}

/// An audit pipeline that cannot accept the event, which is what
/// `audit_mode=required` surfaces when its flush fails.
struct FailingAuditSink;

#[async_trait::async_trait]
impl QueryAuditSink for FailingAuditSink {
    async fn submit(&self, _event: AuditEvent) -> Result<(), MaintainError> {
        Err(MaintainError::Write("audit pipeline stopped".to_string()))
    }
}

/// One service over one store, with the sinks readable afterwards.
struct Harness {
    service: QueryService,
    usage: Arc<RecordingUsage>,
    cost: Arc<RecordingCost>,
    admission: Arc<QueryAdmissionController>,
    tenant_hash: TenantHash,
    /// Each transport's own state, so a test can drive its router end to end
    /// rather than call the service layer directly. What a handler does before
    /// it reaches the service call is invisible from the service call itself,
    /// and the order of authentication against admission is exactly that.
    transports: Transports,
}

/// The router states of the four query transports this crate serves, all over
/// the harness's one store, one resolver, and one admission controller.
struct Transports {
    promql: ravel_query::http::AppState,
    analytics: crate::analytics::AnalyticsState,
    exemplars: crate::exemplars::ExemplarsState,
    #[cfg(feature = "sql")]
    sql: crate::sql::SqlState,
}

/// The `SqlConfig` every harness here builds its executor with. The three
/// request budgets are bounded rather than `EngineConfig::default()`'s, so a
/// clamp against them is a real lowering a test can assert on.
#[cfg(feature = "sql")]
fn sql_config() -> ravel_sql::SqlConfig {
    let base = ravel_sql::SqlConfig::default();
    ravel_sql::SqlConfig {
        engine: EngineConfig {
            max_bytes_scanned: ravel_query::ByteLimit::Bounded(64 << 20),
            max_s3_requests: ravel_query::RequestLimit::Bounded(4_096),
            max_segments: 512,
            ..base.engine
        },
        ..base
    }
}

/// The shape every test here builds: a service over `store` with both query
/// surfaces attached, a recording usage sink and cost recorder, and whatever
/// admission ceiling, audit sink, and federation the test needs.
fn harness(
    store: Arc<dyn ObjectStoreBackend>,
    limit: QueryConcurrencyLimit,
    audit_sink: Arc<dyn QueryAuditSink>,
    federation: Option<ravel_query::distrib::Federation>,
) -> Harness {
    harness_with_sql_deadline(
        store,
        limit,
        audit_sink,
        federation,
        Duration::from_secs(30),
    )
}

/// [`harness`] with the SQL surface's wall-deadline ceiling chosen by the
/// caller, for the tests that assert a request deadline is clamped to it.
fn harness_with_sql_deadline(
    store: Arc<dyn ObjectStoreBackend>,
    limit: QueryConcurrencyLimit,
    audit_sink: Arc<dyn QueryAuditSink>,
    federation: Option<ravel_query::distrib::Federation>,
    sql_max_deadline: Duration,
) -> Harness {
    let catalog = Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog");
    harness_over_catalog(
        catalog,
        store,
        limit,
        audit_sink,
        federation,
        sql_max_deadline,
    )
}

/// [`harness`] over a catalog whose HEAD cache never serves an entry, so every
/// resolve pays its own catalog HEAD GET, including a repeat resolve of a
/// tenant whose NotFound HEAD would otherwise stay cached for `head_cache_ttl`
/// (ADR-2509 decision 3).
fn harness_without_head_cache(store: Arc<dyn ObjectStoreBackend>) -> Harness {
    let config = CatalogConfig::default();
    let clock = Arc::new(TtlSteppingClock::new(config.head_cache_ttl_ns));
    let catalog = Catalog::new(Arc::clone(&store), config)
        .expect("catalog")
        .with_monotonic_clock(clock);
    harness_over_catalog(
        catalog,
        store,
        QueryConcurrencyLimit::Unlimited,
        Arc::new(NoopQueryAuditSink),
        None,
        Duration::from_secs(30),
    )
}

/// A monotonic clock that moves one nanosecond past `head_cache_ttl` on every
/// reading, so a cached HEAD entry has expired by the next time the cache reads
/// the clock.
struct TtlSteppingClock {
    now_ns: AtomicU64,
    step_ns: u64,
}

impl TtlSteppingClock {
    fn new(head_cache_ttl_ns: i64) -> Self {
        let ttl_ns = u64::try_from(head_cache_ttl_ns).expect("a non-negative TTL");
        Self {
            now_ns: AtomicU64::new(0),
            step_ns: ttl_ns + 1,
        }
    }
}

impl ravel_cpu_gate::MonotonicClock for TtlSteppingClock {
    fn now_nanos(&self) -> u64 {
        self.now_ns.fetch_add(self.step_ns, Ordering::SeqCst) + self.step_ns
    }
}

fn harness_over_catalog(
    catalog: Catalog,
    store: Arc<dyn ObjectStoreBackend>,
    limit: QueryConcurrencyLimit,
    audit_sink: Arc<dyn QueryAuditSink>,
    federation: Option<ravel_query::distrib::Federation>,
    sql_max_deadline: Duration,
) -> Harness {
    // The SQL surface is behind a feature; without it there is no state to
    // carry the ceiling.
    #[cfg(not(feature = "sql"))]
    let _ = sql_max_deadline;

    let catalog = Arc::new(catalog);
    let config = EngineConfig::default();
    let engine = QueryEngine::new(Arc::clone(&catalog), Arc::clone(&store), config);
    let engine = match federation {
        Some(federation) => engine.with_federation(Arc::new(federation)),
        None => engine,
    };
    let engine = Arc::new(engine);

    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), tenant());
    let resolver: Arc<dyn TenantResolver> = Arc::new(StaticBearerTokenResolver::new(tokens));
    let clock: Arc<dyn Clock> = Arc::new(FixedClock);
    let admission = QueryAdmissionController::shared(limit);
    let usage = Arc::new(RecordingUsage::default());
    let cost = Arc::new(RecordingCost::default());

    let analytics = crate::analytics::AnalyticsState {
        engine: Arc::clone(&engine),
        tenant_resolver: Arc::clone(&resolver),
        clock: Arc::clone(&clock),
        query_accounting: default_query_accounting(),
        audit_sink: Arc::clone(&audit_sink),
        query_admission: Arc::clone(&admission),
    };
    let exemplars = crate::exemplars::ExemplarsState::from_engine(
        engine.as_ref(),
        Arc::clone(&catalog),
        Arc::clone(&store),
        Arc::clone(&resolver),
        Arc::clone(&clock),
        Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
    );

    #[cfg(feature = "sql")]
    let sql = crate::sql::SqlState {
        executor: Arc::new(ravel_sql::SqlExecutor::new(
            Arc::clone(&catalog),
            ravel_query::SegmentFetcher::new(Arc::clone(&store)),
            ravel_query::LogSegmentFetcher::new(Arc::clone(&store)),
            ravel_sql::SpanSegmentFetcher::new(Arc::clone(&store)),
            sql_config(),
            1 << 30,
        )),
        tenant_resolver: Arc::clone(&resolver),
        store: Arc::clone(&store),
        audit_sink: Arc::clone(&audit_sink),
        clock: Arc::clone(&clock),
        max_deadline: sql_max_deadline,
        query_accounting: default_query_accounting(),
        query_admission: Arc::clone(&admission),
    };

    let transports = Transports {
        promql: crate::query::build_app_state(
            Arc::clone(&catalog),
            Arc::clone(&store),
            Arc::clone(&resolver),
            None,
            config,
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
            default_query_accounting(),
            Arc::clone(&admission),
            None,
            None,
            None,
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
            crate::cpu_gates::CpuGates::new(Default::default()).read,
        ),
        analytics: analytics.clone(),
        exemplars: exemplars.clone(),
        #[cfg(feature = "sql")]
        sql: sql.clone(),
    };

    let service = QueryService::new(
        resolver,
        clock,
        Arc::clone(&admission),
        Arc::clone(&cost) as Arc<dyn QueryCostRecorder>,
        Arc::clone(&usage) as Arc<dyn QueryUsageSink>,
        audit_sink,
    )
    .with_engine(engine)
    .with_analytics(analytics)
    .with_exemplars(exemplars);

    #[cfg(feature = "sql")]
    let service = service.with_sql(sql);

    Harness {
        service,
        usage,
        cost,
        admission,
        tenant_hash: tenant().hash(),
        transports,
    }
}

fn memory_harness(limit: QueryConcurrencyLimit) -> Harness {
    harness(
        Arc::new(MemoryStore::new()),
        limit,
        Arc::new(NoopQueryAuditSink),
        None,
    )
}

/// A one-minute range over the fixed clock's now, opted out of partial
/// coverage unless the test says otherwise.
fn analytics_request(query: &str, allow_partial: bool) -> AnalyticsRequest {
    AnalyticsRequest {
        query: query.to_string(),
        start_ms: NOW_MS - 60_000,
        end_ms: NOW_MS,
        step_ms: 60_000,
        min_tokens: Vec::new(),
        deadline: Duration::from_secs(30),
        allow_partial,
    }
}

/// The PromQL range request the analytics one mirrors, over the same window.
fn range_request(query: &str) -> RangeRequest {
    RangeRequest {
        query: query.to_string(),
        start_ms: NOW_MS - 60_000,
        end_ms: NOW_MS,
        step_ms: 60_000,
        min_tokens: Vec::new(),
        deadline: Duration::from_secs(30),
        allow_partial: false,
        now_ns: NOW_NS,
        budgets: None,
    }
}

/// A statement over the same window, asking for nothing the server ceilings do
/// not already allow.
#[cfg(feature = "sql")]
fn sql_request(sql: &str) -> ravel_sql::SqlRequest {
    ravel_sql::SqlRequest {
        sql: sql.to_string(),
        window: ravel_types::TimeRange {
            start_ns: NOW_NS - 60_000_000_000,
            end_ns: NOW_NS,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline: Duration::from_secs(30),
        row_window: false,
        max_rows: None,
        budgets: None,
    }
}

/// The metadata family's equivalent of [`analytics_request`]: one selector
/// over the same one-minute window.
fn metadata_request(allow_partial: bool) -> ravel_query::http::MetadataRequest {
    ravel_query::http::MetadataRequest {
        selectors: vec!["up".to_string()],
        window: ravel_types::TimeRange {
            start_ns: NOW_NS - 60_000_000_000,
            end_ns: NOW_NS,
        },
        min_tokens: Vec::new(),
        deadline: Duration::from_secs(30),
        allow_partial,
        now_ns: NOW_NS,
        budgets: None,
    }
}

fn exemplars_request() -> ExemplarsRequest {
    ExemplarsRequest {
        query: "up".to_string(),
        start_ns: NOW_NS - 60_000_000_000,
        end_ns: NOW_NS,
        min_tokens: Vec::new(),
        deadline: Duration::from_secs(30),
    }
}

/// A federation over one unavailable, skippable remote cluster, dialed by the
/// production fetcher exactly as `--remote-cluster` wires it. The fan-out skips
/// it and marks the coverage partial, which is the only way an evaluation can
/// come back partial at all (intra-cluster execution never does).
async fn dead_federation() -> ravel_query::distrib::Federation {
    use ravel_query::distrib::{Federation, RemoteCluster};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let endpoint = listener.local_addr().expect("local addr").to_string();
    drop(listener);

    let config = crate::config::RemoteClusterConfig {
        name: "west".to_string(),
        endpoint,
        credential: "operator-west-credential".to_string(),
        tenant: None,
        tls: false,
        tls_ca_file: None,
        skip_unavailable: true,
        soft_timeout: Duration::from_secs(3),
    };
    let fetcher = crate::distrib::FederationSliceFetcher::connect(&config)
        .expect("federation client connects lazily");
    Federation::new(vec![RemoteCluster {
        name: "west".to_string(),
        fetcher: Arc::new(fetcher),
        tenant: None,
        skip_unavailable: true,
        soft_timeout: Duration::from_secs(3),
    }])
}

/// Step 1 on the analytics surface, which used to run entirely outside the
/// fleet-global ceiling. The refusal is the same 503 body every other query
/// surface returns, and it costs no usage record: nothing executed.
#[tokio::test]
async fn analytics_takes_a_query_admission_permit() {
    let h = memory_harness(QueryConcurrencyLimit::Bounded(1));
    let held = h.admission.try_admit().expect("the only permit");

    let err = err_of(
        h.service
            .analytics(h.tenant_hash, &analytics_request("up", false))
            .await,
    );
    // the ceiling is full
    assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(err.kind, ServiceErrorKind::Unavailable);
    assert_eq!(err.message, ravel_query::http::MSG_CONCURRENCY);
    assert_eq!(h.usage.records().len(), 0);

    drop(held);
    h.service
        .analytics(h.tenant_hash, &analytics_request("up", false))
        .await
        .expect("the released permit admits the next query");
    assert_eq!(h.usage.records().len(), 1);
}

/// Step 4 and the cost fold on the exemplars surface, which recorded neither
/// before. The two records agree: the completed-query cost is the same spend
/// the usage record carries.
#[tokio::test]
async fn exemplars_records_cost() {
    let h = memory_harness(QueryConcurrencyLimit::Unlimited);

    let outcome = h
        .service
        .exemplars(h.tenant_hash, &exemplars_request())
        .await
        .expect("empty tenant resolves to an empty result");
    assert_eq!(outcome.series.len(), 0);

    let cost = h.cost.records();
    assert_eq!(cost.len(), 1);
    assert_eq!(cost[0].0, h.tenant_hash);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1, UsageStatus::Success);
    assert_eq!(
        cost[0].1.total_s3_requests(),
        usage[0].2.total_s3_requests()
    );
    // The exact spend of a resolve against an empty tenant. Pinned rather than
    // bounded: a cost record built from a fresh handle instead of the query's
    // own would read zero here and still satisfy any lower bound.
    assert_eq!(cost[0].1.total_s3_requests(), 3);
}

/// Step 4 before step 5: the audit submission fails after the query already
/// ran and spent, so the usage record exists even though the caller gets a
/// retryable failure. The completed-query cost fold is on the far side of the
/// audit and does not happen: no answer was released.
#[tokio::test]
async fn usage_is_recorded_before_audit_failure_maps_to_error() {
    let h = harness(
        Arc::new(MemoryStore::new()),
        QueryConcurrencyLimit::Unlimited,
        Arc::new(FailingAuditSink),
        None,
    );

    let err = err_of(
        h.service
            .analytics(h.tenant_hash, &analytics_request("up", false))
            .await,
    );
    // an unauditable read is refused
    assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(err.kind, ServiceErrorKind::Unavailable);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].0, h.tenant_hash);
    assert_eq!(usage[0].1, UsageStatus::Success);
    assert_eq!(h.cost.records().len(), 0);
}

/// The wire contract of an audit-trail failure: the caller is told the audit
/// is unavailable, not that storage is. The two are different operational
/// events, and the storage string would send an operator reading a client
/// report at the object store instead of the audit pipeline.
///
/// Asserted on three surfaces at once because they reach the same control
/// through different operations; a per-surface copy of the message is exactly
/// the drift this pins.
#[tokio::test]
async fn audit_failure_reports_the_audit_string_not_storage() {
    let h = harness(
        Arc::new(MemoryStore::new()),
        QueryConcurrencyLimit::Unlimited,
        Arc::new(FailingAuditSink),
        None,
    );

    let analytics = err_of(
        h.service
            .analytics(h.tenant_hash, &analytics_request("up", false))
            .await,
    );
    assert_eq!(analytics.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(analytics.message, ravel_query::http::MSG_AUDIT_UNAVAILABLE);
    assert_ne!(analytics.message, ravel_query::http::MSG_UNAVAILABLE);

    let promql = err_of(
        h.service
            .promql_range(h.tenant_hash, &range_request("up"))
            .await,
    );
    assert_eq!(promql.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(promql.message, ravel_query::http::MSG_AUDIT_UNAVAILABLE);

    #[cfg(feature = "sql")]
    {
        let sql = err_of(
            h.service
                .sql_execute(h.tenant_hash, &sql_request("SELECT * FROM metrics"))
                .await,
        );
        assert_eq!(sql.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(sql.message, ravel_query::http::MSG_AUDIT_UNAVAILABLE);
    }
}

/// Step 4 before step 6: a query whose coverage came back partial without the
/// caller's consent is refused, and the work it did on the way there is still
/// recorded.
#[tokio::test]
async fn usage_is_recorded_before_partial_refusal() {
    let h = harness(
        Arc::new(MemoryStore::new()),
        QueryConcurrencyLimit::Unlimited,
        Arc::new(NoopQueryAuditSink),
        Some(dead_federation().await),
    );

    let err = err_of(
        h.service
            .analytics(h.tenant_hash, &analytics_request("up", false))
            .await,
    );
    // unconsented partial coverage is refused
    assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(err.kind, ServiceErrorKind::Unavailable);
    assert!(err.message.contains("set allow_partial=true"));

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1, UsageStatus::Success);
    assert_eq!(h.cost.records().len(), 0);

    // The same evaluation with consent passes the gate, which is what makes the
    // refusal above the gate's decision and not a failed evaluation.
    let outcome = h
        .service
        .analytics(h.tenant_hash, &analytics_request("up", true))
        .await
        .expect("consented partial coverage is served");
    assert!(outcome.partial);
    assert_eq!(h.usage.records().len(), 2);
    assert_eq!(h.cost.records().len(), 1);

    // The metadata family runs the same order on a path with no value to
    // return, where "record what it spent" is the only thing the refusal can
    // leave behind. `/api/v1/labels` and `/api/v1/series` share one
    // implementation, so one of each pair of assertions covers both.
    let err = err_of(
        h.service
            .labels(h.tenant_hash, &metadata_request(false))
            .await,
    );
    assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(err.kind, ServiceErrorKind::Unavailable);
    assert!(err.message.contains("set allow_partial=true"));
    let usage = h.usage.records();
    assert_eq!(usage.len(), 3);
    assert_eq!(usage[2].1, UsageStatus::Success);
    assert_eq!(h.cost.records().len(), 1);

    let outcome = h
        .service
        .labels(h.tenant_hash, &metadata_request(true))
        .await
        .expect("consented partial coverage is served");
    assert!(outcome.partial);
    assert_eq!(h.usage.records().len(), 4);
    assert_eq!(h.cost.records().len(), 2);
}

/// Step 4 before the evaluation failure becomes a response. A rejected query
/// records what it spent under the failed status rather than vanishing.
#[tokio::test]
async fn usage_is_recorded_before_evaluation_error() {
    let h = memory_harness(QueryConcurrencyLimit::Unlimited);

    let err = err_of(
        h.service
            .analytics(h.tenant_hash, &analytics_request("sum(", false))
            .await,
    );
    // An unparseable expression is rejected during evaluation, so it carries
    // the validation class rather than the request-parameter one.
    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert_eq!(err.kind, ServiceErrorKind::Validation);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].0, h.tenant_hash);
    assert_eq!(usage[0].1, UsageStatus::Error);
    assert_eq!(h.cost.records().len(), 0);
}

/// The dropped-future path on a Prometheus-shaped route, which reads its spend
/// from the engine's live accounting view rather than from a result it never
/// gets. Before that view existed, this record was all zeros: the engine owned
/// its `QueryAccounting` internally and returned it only on success.
#[tokio::test]
async fn usage_is_recorded_on_cancel_for_promql() {
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let gate: GateHandle = fault_store.hold(Op::List, None, Occurrence::Nth(1));
    let h = harness(
        fault_store,
        QueryConcurrencyLimit::Unlimited,
        Arc::new(NoopQueryAuditSink),
        None,
    );

    let request = range_request("up");
    let mut query = Box::pin(h.service.promql_range(h.tenant_hash, &request));

    tokio::select! {
        _ = &mut query => panic!("the query is held inside the store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(gate.held_count(), 1);

    drop(query);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].0, h.tenant_hash);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
    // 3 = the catalog HEAD GET and the pending-erasure LIST, both completed,
    // plus the shard LIST in flight when the query was dropped. Not a lower
    // bound. Zero here is what a guard reading an unobserved live handle
    // records.
    assert_eq!(
        usage[0].2.total_s3_requests(),
        SPEND_WITH_FIRST_LIST_IN_FLIGHT
    );
    assert_eq!(h.cost.records().len(), 0);
}

/// The same, on the analytics surface, which reaches the engine through its
/// own state rather than through the shared PromQL operations.
#[tokio::test]
async fn usage_is_recorded_on_cancel_for_analytics() {
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let gate: GateHandle = fault_store.hold(Op::List, None, Occurrence::Nth(1));
    let h = harness(
        fault_store,
        QueryConcurrencyLimit::Unlimited,
        Arc::new(NoopQueryAuditSink),
        None,
    );

    let request = analytics_request("up", false);
    let mut query = Box::pin(h.service.analytics(h.tenant_hash, &request));

    tokio::select! {
        _ = &mut query => panic!("the query is held inside the store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(gate.held_count(), 1);

    drop(query);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].0, h.tenant_hash);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
    // 3 = the catalog HEAD GET and the pending-erasure LIST, both completed,
    // plus the shard LIST in flight when the query was dropped.
    assert_eq!(
        usage[0].2.total_s3_requests(),
        SPEND_WITH_FIRST_LIST_IN_FLIGHT
    );
    assert_eq!(h.cost.records().len(), 0);
}

/// The total of one metrics-lane resolve against an empty tenant: the catalog
/// HEAD GET plus [`LISTS_PER_RESOLVE`]. The log lane's resolve has the same
/// shape, which is what lets the mixed-lane and multi-selector figures below be
/// written as a sum of named parts rather than one opaque number.
const SPEND_PER_RESOLVE: u64 = 1 + LISTS_PER_RESOLVE;
/// The spend of a resolve dropped while its first listing, the shard LIST, is
/// held: the catalog HEAD GET, that LIST, which counts because the catalog
/// records a request when it issues it, and the pending-erasure LIST, which the
/// resolve issues alongside it and which completed. On an empty tenant those
/// are all the requests a resolve makes.
const SPEND_WITH_FIRST_LIST_IN_FLIGHT: u64 = SPEND_PER_RESOLVE;
/// Every resolve issues this many listings: one bounded shard listing plus the
/// unconditional pending-erasure listing. It is what turns "the Nth lane" into
/// the occurrence a hold must name.
const LISTS_PER_RESOLVE: u64 = 2;
/// The same resolve against a tenant that has one published segment: the same
/// listings, plus the get that reads the commit record they returned.
const SPEND_PER_RESOLVE_WITH_ONE_SEGMENT: u64 = SPEND_PER_RESOLVE + 1;
/// The fetch that finds its object gone and makes the engine resolve again.
const SPEND_OF_THE_INVALIDATED_FETCH: u64 = 1;

/// Publish one real RSEG segment plus its commit record for the harness's
/// tenant, so a query for `up` resolves to an object and then fetches it.
/// Against an empty tenant nothing is ever fetched, and the snapshot
/// invalidation the engine retries on cannot happen at all.
async fn publish_up_segment(store: &dyn ObjectStoreBackend) {
    publish_up_segment_as(store, 0, 1).await;
}

/// [`publish_up_segment`] on `shard` as writer sequence `seq`, returning the
/// data-object key.
async fn publish_up_segment_as(store: &dyn ObjectStoreBackend, shard: u32, seq: u64) -> String {
    use ravel_commit::publish::RetryPolicy;
    use ravel_commit::record::NewCommitRecord;
    use ravel_commit::{keys, publish, record};
    use ravel_object_store::PutOptions;
    use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
    use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal};

    const SAMPLE_TS_NS: i64 = NOW_NS - 30_000_000_000;
    const NS_PER_HOUR: i64 = 3_600_000_000_000;

    let tenant = tenant();
    let tenant_hash = tenant.hash();
    let labels = LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: "up".to_string(),
    }])
    .expect("valid labels");
    let series = vec![SeriesInput {
        series_id: SeriesId::compute(&tenant, "up", &labels).expect("series id"),
        labels,
        samples: vec![Sample {
            ts_ns: SAMPLE_TS_NS,
            value: 1.0,
        }],
    }];

    let writer_id = uuid::Uuid::from_u128(2_000);
    let written = SegmentWriter::write(
        series,
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns: SAMPLE_TS_NS,
            max_ingest_ts_ns: SAMPLE_TS_NS,
        },
    )
    .expect("write segment");

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: NOW_NS,
        ingest_hour_bucket: u32::try_from(SAMPLE_TS_NS / NS_PER_HOUR).expect("hour bucket"),
    })
    .expect("valid commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
    data_key
}

/// A query naming only the log signal (ADR-1103). Its metrics lane has no plans
/// and returns without touching the store, so before the log lane registered a
/// handle of its own the request registered none at all and this record was a
/// zero.
#[tokio::test]
async fn usage_is_recorded_on_cancel_for_a_log_only_promql_query() {
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    // The first listing of the whole request is the log lane's: the metrics
    // lane never reaches the store.
    let gate: GateHandle = fault_store.hold(Op::List, None, Occurrence::Nth(1));
    let h = harness(
        fault_store,
        QueryConcurrencyLimit::Unlimited,
        Arc::new(NoopQueryAuditSink),
        None,
    );

    let request = range_request("ravel_log_lines{service=\"x\"}");
    let mut query = Box::pin(h.service.promql_range(h.tenant_hash, &request));

    tokio::select! {
        _ = &mut query => panic!("the query is held inside the store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(gate.held_count(), 1);

    drop(query);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].0, h.tenant_hash);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
    // 3 = the log lane's catalog HEAD GET and pending-erasure LIST, both
    // completed, plus its shard LIST in flight when the query was dropped.
    assert_eq!(
        usage[0].2.total_s3_requests(),
        SPEND_WITH_FIRST_LIST_IN_FLIGHT
    );
    assert_eq!(h.cost.records().len(), 0);
}

/// A query naming both signals spends through two handles, one per lane. The
/// record owes their sum: billing the lane that happened to register last
/// forgives whichever one the cancellation did not land in.
#[tokio::test]
async fn usage_on_cancel_sums_the_metrics_and_log_lanes() {
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    // The metrics lane runs first and issues both of its listings, so the log
    // lane's first listing is the request's third.
    let gate: GateHandle = fault_store.hold(Op::List, None, Occurrence::Nth(LISTS_PER_RESOLVE + 1));
    let h = harness(
        fault_store,
        QueryConcurrencyLimit::Unlimited,
        Arc::new(NoopQueryAuditSink),
        None,
    );

    let request = range_request("up + ravel_log_lines{service=\"x\"}");
    let mut query = Box::pin(h.service.promql_range(h.tenant_hash, &request));

    tokio::select! {
        _ = &mut query => panic!("the query is held inside the log lane's store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(gate.held_count(), 1);

    drop(query);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
    // 6 = 3 for the metrics lane in full, plus 3 for the log lane, whose shard
    // LIST was in flight when the gate held it. Either part alone is a figure a lane-at-a-time view
    // reports.
    assert_eq!(
        usage[0].2.total_s3_requests(),
        SPEND_PER_RESOLVE + SPEND_WITH_FIRST_LIST_IN_FLIGHT
    );
    assert_eq!(h.cost.records().len(), 0);
}

/// A `/api/v1/series` request resolves each `match[]` selector separately, each
/// through a handle of its own. A cancellation during the last one owes every
/// selector's spend, not the last selector's.
#[tokio::test]
async fn usage_on_cancel_sums_every_selector_of_a_series_request() {
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    // Two selectors resolve in full ahead of it, so the third selector's first
    // listing is the request's fifth.
    let gate: GateHandle =
        fault_store.hold(Op::List, None, Occurrence::Nth(2 * LISTS_PER_RESOLVE + 1));
    // Every selector pays its own HEAD GET, so each part of the sum below is a
    // whole resolve rather than a warm one after the first selector's cached
    // NotFound (ADR-2509 decision 3).
    let h = harness_without_head_cache(fault_store);

    let request = ravel_query::http::MetadataRequest {
        selectors: vec!["up".to_string(), "down".to_string(), "other".to_string()],
        ..metadata_request(false)
    };
    let mut query = Box::pin(h.service.series(h.tenant_hash, &request));

    tokio::select! {
        _ = &mut query => panic!("the query is held inside the third selector's store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(gate.held_count(), 1);

    drop(query);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
    // 9 = 3 for each of the two finished resolves, plus 3 for the third, whose
    // shard LIST was in flight when the gate held it.
    assert_eq!(
        usage[0].2.total_s3_requests(),
        2 * SPEND_PER_RESOLVE + SPEND_WITH_FIRST_LIST_IN_FLIGHT
    );
    assert_eq!(h.cost.records().len(), 0);
}

/// A snapshot invalidated under a running read: the object the resolve listed
/// is gone by the time the fetch asks for it, so the engine discards the
/// attempt and resolves again. `QueryStats` reports the surviving attempt
/// alone, which is right, but the spend a cancellation owes is both: the
/// discarded attempt's requests were issued and billed by the store.
#[tokio::test]
async fn usage_on_cancel_sums_both_attempts_of_a_retry() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    publish_up_segment(fault_store.as_ref()).await;
    // The first attempt resolves and then 404s on its fetch, so the second
    // attempt's first listing is the query's third.
    let gate: GateHandle = fault_store.hold(Op::List, None, Occurrence::Nth(LISTS_PER_RESOLVE + 1));
    // Each attempt pays its own HEAD GET, so the second attempt is a whole
    // resolve rather than a warm one after the first attempt's cached NotFound
    // (ADR-2509 decision 3).
    let h = harness_without_head_cache(Arc::clone(&fault_store) as Arc<dyn ObjectStoreBackend>);

    let request = range_request("up");
    let mut query = Box::pin(h.service.promql_range(h.tenant_hash, &request));

    tokio::select! {
        _ = &mut query => panic!("the query is held inside the second attempt's store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(gate.held_count(), 1);
    // The retry happened because the fault fired, not because of a race.
    assert_eq!(fault_store.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);

    drop(query);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
    // 8 = 4 for the discarded attempt's resolve, 1 for its 404'd fetch, and 3
    // for the second attempt, whose shard LIST was in flight. A view that replaces on each attempt reports
    // the second part alone.
    assert_eq!(
        usage[0].2.total_s3_requests(),
        SPEND_PER_RESOLVE_WITH_ONE_SEGMENT
            + SPEND_OF_THE_INVALIDATED_FETCH
            + SPEND_WITH_FIRST_LIST_IN_FLIGHT
    );
    // The same figure split by operation, so the sum above is checked against
    // its parts rather than against itself: each attempt's two listings (the
    // held attempt's shard LIST in flight, its pending-erasure LIST completed),
    // and four gets (each attempt's catalog HEAD read, the discarded attempt's
    // one commit-record read, and its 404'd segment fetch).
    assert_eq!(
        usage[0].2.s3_requests(AccountedOp::List),
        2 * LISTS_PER_RESOLVE
    );
    assert_eq!(usage[0].2.s3_requests(AccountedOp::Get), 4);
    assert_eq!(h.cost.records().len(), 0);
}

/// The exemplars read retries a snapshot invalidation the same way: the first
/// attempt resolves, its segment GET finds the object gone, and the read
/// resolves again through a fresh handle. A cancellation during the second
/// attempt owes both attempts' spend.
///
/// FLIP: make `LiveCost::install` replace the held handle instead of pushing
/// one, and the record reads the held attempt's 3 requests (2 lists, 1 get)
/// instead of 8.
#[tokio::test]
async fn usage_on_cancel_sums_both_attempts_of_an_exemplars_retry() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    publish_up_segment(fault_store.as_ref()).await;
    // The first attempt resolves and then 404s on its segment read, so the
    // second attempt's first listing is the request's third.
    let gate: GateHandle = fault_store.hold(Op::List, None, Occurrence::Nth(LISTS_PER_RESOLVE + 1));
    let h = harness_without_head_cache(Arc::clone(&fault_store) as Arc<dyn ObjectStoreBackend>);

    let request = exemplars_request();
    let mut query = Box::pin(h.service.exemplars(h.tenant_hash, &request));

    tokio::select! {
        _ = &mut query => panic!("the read is held inside the second attempt's store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(gate.held_count(), 1);
    // The retry happened because the fault fired, not because of a race.
    assert_eq!(fault_store.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);

    drop(query);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
    // 8 = 4 for the discarded attempt's resolve, 1 for its 404'd segment GET,
    // and 3 for the second attempt, whose shard LIST was in flight. As in the engine, the segment GET is
    // billed once issued, so the 404 counts as one request.
    assert_eq!(
        usage[0].2.total_s3_requests(),
        SPEND_PER_RESOLVE_WITH_ONE_SEGMENT
            + SPEND_OF_THE_INVALIDATED_FETCH
            + SPEND_WITH_FIRST_LIST_IN_FLIGHT
    );
    // Split by operation: each attempt's two listings (the held attempt's shard
    // LIST in flight, its pending-erasure LIST completed), and four gets (each
    // attempt's catalog HEAD read, the discarded attempt's commit-record read,
    // and its 404'd segment GET).
    assert_eq!(
        usage[0].2.s3_requests(AccountedOp::List),
        2 * LISTS_PER_RESOLVE
    );
    assert_eq!(usage[0].2.s3_requests(AccountedOp::Get), 4);
    assert_eq!(h.cost.records().len(), 0);
}

/// The other side of the split: an exemplars read that retries and then
/// completes is billed for the attempt that produced its result, the figure
/// its `stats` report, as a completed PromQL or SQL call is.
///
/// FLIP: fold the completed read's usage and cost from the live view, and both
/// records read 9 requests (the discarded attempt's 5 beside these 4).
#[tokio::test]
async fn completed_exemplars_retry_bills_the_attempt_that_answered() {
    use ravel_object_store::fault::Sequence;

    let plan = FaultPlan::empty()
        .with_rule(
            Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
                .with_key_contains(".rseg")
                .with_occurrence(Occurrence::Nth(1)),
        )
        // Counts commit-record reads without changing them.
        .with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains(".cmt")
                .then_passthrough()
                .then_passthrough(),
        );
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    publish_up_segment(fault_store.as_ref()).await;
    let h = harness_without_head_cache(Arc::clone(&fault_store) as Arc<dyn ObjectStoreBackend>);

    let outcome = h
        .service
        .exemplars(h.tenant_hash, &exemplars_request())
        .await
        .expect("the retry recovers the read");
    assert_eq!(fault_store.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
    // The commit record was read once, by the discarded attempt; the second
    // resolve took it from the catalog's record cache.
    assert_eq!(fault_store.sequence_progress(0), 1);

    // The answering attempt: its two listings, its catalog HEAD read and its
    // segment read. None of the discarded attempt's 5 requests.
    let spend = outcome.stats.spend();
    assert_eq!(spend.s3_requests(AccountedOp::List), LISTS_PER_RESOLVE);
    assert_eq!(spend.s3_requests(AccountedOp::Get), 2);
    assert_eq!(spend.total_s3_requests(), 4);
    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1, UsageStatus::Success);
    assert_eq!(usage[0].2, outcome.stats.spend());
    let cost = h.cost.records();
    assert_eq!(cost.len(), 1);
    assert_eq!(cost[0].1, outcome.stats.spend());
}

/// The sink `build_app_state` wires. The whole PromQL route family folded its
/// usage records into a discarding default before, so `ravel_query_outcome_*`
/// stayed empty for PromQL traffic no matter how many queries ran; only the
/// completed-query cost family moved.
#[tokio::test]
async fn promql_routes_record_usage_through_the_wired_sink() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let query_accounting = default_query_accounting();
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), tenant());
    let resolver: Arc<dyn TenantResolver> = Arc::new(StaticBearerTokenResolver::new(tokens));

    let state = crate::query::build_app_state(
        catalog,
        Arc::clone(&store),
        resolver,
        None,
        EngineConfig::default(),
        Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        Arc::clone(&query_accounting),
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
        None,
        None,
        None,
        Arc::new(ravel_memory::MemoryBudget::unlimited()),
        crate::cpu_gates::CpuGates::new(Default::default()).read,
    );

    let request = Request::builder()
        .uri(range_uri())
        .header(axum::http::header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .expect("request");
    let response = ravel_query::http::router(state)
        .oneshot(request)
        .await
        .expect("the route answers");
    assert_eq!(response.status(), StatusCode::OK);

    let rows = query_accounting.outcome_snapshot();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, crate::metrics::QueryOutcomeStatus::Success);
    assert_eq!(rows[0].counters.queries, 1);
}

/// The dropped-future path: a client that disconnects mid-query leaves exactly
/// one trace, the usage record, and no error is ever mapped because there is no
/// caller left to map one for.
///
/// The hold gate is what makes the drop land mid-flight rather than racing the
/// query's completion: the operation is parked inside a store call whose
/// occurrence the test asserts before it drops the future.
#[tokio::test]
async fn usage_is_recorded_on_cancel_for_exemplars() {
    let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let gate: GateHandle = fault_store.hold(Op::List, None, Occurrence::Nth(1));
    let h = harness(
        fault_store,
        QueryConcurrencyLimit::Unlimited,
        Arc::new(NoopQueryAuditSink),
        None,
    );

    let request = exemplars_request();
    // Boxed rather than `tokio::pin!`, because dropping a `Pin<&mut Future>`
    // drops the borrow and leaves the future itself alive: the cancellation
    // this test is about would never happen.
    let mut query = Box::pin(h.service.exemplars(h.tenant_hash, &request));

    tokio::select! {
        _ = &mut query => panic!("the query is held inside the store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(gate.held_count(), 1);

    drop(query);

    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].0, h.tenant_hash);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
    // 3 = the catalog HEAD GET and the pending-erasure LIST, both completed,
    // plus the shard LIST in flight when the read was dropped. Not a lower
    // bound. Zero here would mean the drop path read a fresh handle instead of
    // the live one.
    assert_eq!(
        usage[0].2.total_s3_requests(),
        SPEND_WITH_FIRST_LIST_IN_FLIGHT
    );
    // No answer was released, so nothing folded into the completed-query cost,
    // and no error mapping ran: the usage record is the whole trace.
    assert_eq!(h.cost.records().len(), 0);
}

/// Drive one router with one request and answer with the status it produced.
async fn route_status(
    router: axum::Router,
    request: axum::http::Request<axum::body::Body>,
) -> StatusCode {
    use tower::ServiceExt;

    router
        .oneshot(request)
        .await
        .expect("the route answers")
        .status()
}

/// The PromQL range URI every ordering test drives, over the fixed clock's now.
fn range_uri() -> String {
    let start_s = NOW_MS / 1_000 - 60;
    let end_s = NOW_MS / 1_000;
    format!("/api/v1/query_range?query=up&start={start_s}&end={end_s}&step=60")
}

/// Authentication is outside the seven steps and runs before step 1, so an
/// anonymous caller cannot take a permit from the fleet-global ceiling.
///
/// Calling `QueryService::authenticate` on its own cannot show this: that
/// method takes no permit by construction, whatever order the handler that
/// wraps it uses. What shows it is a saturated ceiling. With the one permit
/// held, admission can only reject, so a handler that admitted before it
/// authenticated would answer 503 to an anonymous request. Every transport
/// answers 401 instead, and the positive control below proves 503 was the
/// reachable alternative rather than an impossible one.
#[tokio::test]
async fn unauthenticated_request_consumes_no_permit() {
    use axum::body::Body;
    use axum::http::Request;

    let h = memory_harness(QueryConcurrencyLimit::Bounded(1));

    let held = h.admission.try_admit().expect("the ceiling's one permit");
    assert_eq!(h.admission.in_flight(), 1);

    let anonymous = |uri: String, body: &'static str| {
        Request::builder()
            .method(if body.is_empty() { "GET" } else { "POST" })
            .uri(uri)
            .header(axum::http::header::AUTHORIZATION, "Bearer not-a-token")
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("request")
    };

    assert_eq!(
        route_status(
            ravel_query::http::router(h.transports.promql.clone()),
            anonymous(range_uri(), ""),
        )
        .await,
        StatusCode::UNAUTHORIZED,
        "promql",
    );
    assert_eq!(
        route_status(
            crate::analytics::router(h.transports.analytics.clone()),
            anonymous("/api/v1/analytics".to_string(), "{}"),
        )
        .await,
        StatusCode::UNAUTHORIZED,
        "analytics",
    );
    assert_eq!(
        route_status(
            crate::exemplars::router(h.transports.exemplars.clone()),
            anonymous("/api/v1/query_exemplars?query=up".to_string(), ""),
        )
        .await,
        StatusCode::UNAUTHORIZED,
        "exemplars",
    );
    #[cfg(feature = "sql")]
    assert_eq!(
        route_status(
            crate::sql::router(h.transports.sql.clone()),
            anonymous("/api/v1/sql".to_string(), "{}"),
        )
        .await,
        StatusCode::UNAUTHORIZED,
        "sql",
    );
    #[cfg(feature = "esql")]
    assert_eq!(
        route_status(
            crate::esql::router(h.transports.sql.clone()),
            anonymous("/api/v1/esql".to_string(), "{}"),
        )
        .await,
        StatusCode::UNAUTHORIZED,
        "esql",
    );

    // None of them reached admission, so the stock is still exactly the one
    // permit this test holds.
    assert_eq!(h.admission.in_flight(), 1);

    // The positive control: the same route, the same saturated ceiling, a token
    // that does resolve. This is the answer the assertions above would have got
    // had authentication run second.
    let authenticated = Request::builder()
        .uri(range_uri())
        .header(axum::http::header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .expect("request");
    assert_eq!(
        route_status(
            ravel_query::http::router(h.transports.promql.clone()),
            authenticated,
        )
        .await,
        StatusCode::SERVICE_UNAVAILABLE,
    );

    // And once the ceiling frees up, the same authenticated request is served.
    drop(held);
    assert_eq!(h.admission.in_flight(), 0);
    let tenant_hash = h
        .service
        .authenticate(&bearer(TOKEN))
        .expect("the configured token resolves");
    assert_eq!(tenant_hash, h.tenant_hash);
    h.service
        .analytics(tenant_hash, &analytics_request("up", false))
        .await
        .expect("the ceiling has its permit back");
    assert_eq!(h.usage.records().len(), 1);
}

/// A malformed `match[]` selector on the metadata family (`/api/v1/series`
/// here) is rejected by the transport before it ever calls the service, so it
/// takes no admission permit and produces no audit or usage record: the same
/// plain 400 the request gets on an unsaturated ceiling.
///
/// With the ceiling's one permit already held, a service-layer rejection
/// would come back 503 ("the ceiling is full"), not 400: the assertion below
/// only holds if the selector was rejected ahead of `admit()`. Moving the
/// selector-parsing loop in `metadata_request`
/// (crates/ravel-query/src/http/handlers.rs) back to after
/// `let _permit = controls.admit()?;` in `metadata()`
/// (crates/ravel-query/src/http/service.rs) reproduces the bug this test
/// pins: the request then reaches `admit()` first, and with the one permit
/// already held here it answers 503 SERVICE_UNAVAILABLE instead of 400 BAD
/// REQUEST, failing this test's status assertion.
#[tokio::test]
async fn malformed_selector_rejected_before_admission_permit() {
    use axum::body::Body;
    use axum::http::Request;

    let h = memory_harness(QueryConcurrencyLimit::Bounded(1));
    let held = h.admission.try_admit().expect("the only permit");

    let request = Request::builder()
        .uri("/api/v1/series?match[]=%7B")
        .header(axum::http::header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .expect("request");

    assert_eq!(
        route_status(
            ravel_query::http::router(h.transports.promql.clone()),
            request,
        )
        .await,
        StatusCode::BAD_REQUEST,
        "a malformed selector is a 400, not a 503 from a saturated ceiling",
    );

    // The permit this test holds is still the only one ever taken: the
    // malformed request never reached `admit()`.
    assert_eq!(h.admission.in_flight(), 1);
    // Nothing executed, so the usage sink recorded nothing either.
    assert_eq!(h.usage.records().len(), 0);

    drop(held);
}

/// An ES|QL statement that does not parse is refused before `admit()` and
/// before any store call. With the ceiling's one permit held, a service that
/// admitted first would answer `Unavailable`; with every read faulted, one that
/// resolved declared columns or the catalog first would bump a fault counter.
/// The well-formed controls show both observers work: the same ceiling turns
/// a statement that parses away as `Unavailable`, and once the permit is free
/// that statement reaches the faulted store.
#[cfg(feature = "esql")]
#[tokio::test]
async fn esql_parse_error_takes_no_permit_and_reads_no_store() {
    let fault = || ScriptedFault::Permanent("no read expected".to_string());
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty()
            .with_rule(Rule::new(Op::Get, fault()))
            .with_rule(Rule::new(Op::Head, fault()))
            .with_rule(Rule::new(Op::List, fault())),
    ));
    let h = harness(
        store.clone(),
        QueryConcurrencyLimit::Bounded(1),
        Arc::new(NoopQueryAuditSink),
        None,
    );
    let reads = || {
        [Op::Get, Op::Head, Op::List]
            .into_iter()
            .map(|op| store.fault_count(op, FaultKind::Permanent))
            .sum::<u64>()
    };
    let esql = |text: &str| crate::service::EsqlQuery {
        query: text.to_string(),
        now_ns: NOW_NS,
        start: None,
        end: None,
        request: ravel_sql::esql::EsqlRequest {
            min_tokens: Vec::new(),
            deadline: Duration::from_secs(30),
            budgets: None,
            max_rows: None,
        },
    };

    let held = h.admission.try_admit().expect("the ceiling's one permit");

    let err = err_of(
        h.service
            .esql_execute(h.tenant_hash, &esql("FROM logs\n| WHERE"))
            .await,
    );
    assert_eq!(
        err.kind,
        ServiceErrorKind::InvalidArgument,
        "{}",
        err.message
    );
    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(err.message.starts_with("line 2:"), "{}", err.message);
    assert_eq!(h.admission.in_flight(), 1);
    assert_eq!(reads(), 0);
    assert_eq!(h.usage.records().len(), 0);

    let err = err_of(
        h.service
            .esql_execute(h.tenant_hash, &esql("FROM logs | LIMIT 1"))
            .await,
    );
    assert_eq!(err.kind, ServiceErrorKind::Unavailable, "{}", err.message);
    assert_eq!(reads(), 0);

    drop(held);
    let _ = h
        .service
        .esql_execute(h.tenant_hash, &esql("FROM logs | LIMIT 1"))
        .await;
    assert!(reads() > 0, "an admitted statement reads the store");
    assert_eq!(h.admission.in_flight(), 0);
}

/// A parse error's message states the statement position once, as
/// `line L:C:`, and carries no byte offset: an unexpected token, an
/// unterminated string and comment, a bad escape, a stray character, and a
/// misplaced source command.
#[cfg(feature = "esql")]
#[test]
fn esql_parse_error_states_its_position_once() {
    let limits = ravel_esql::Limits::default();
    for (text, line_col) in [
        ("FROM logs\n| WHERE", "line 2:8: "),
        ("ROW a = \"open", "line 1:9: "),
        ("ROW a = 1 /* open", "line 1:11: "),
        ("ROW a = \"\\q\"", "line 1:10: "),
        ("ROW a = 1 ^ 2", "line 1:11: "),
        ("ROW a = 1\n| ROW", "line 2:3: "),
    ] {
        let parse = ravel_esql::parse(text, &limits).expect_err(text);
        let message = super::error::esql_parse_message(&parse, text);
        assert!(message.starts_with(line_col), "{text:?}: {message}");
        assert!(!message.contains("byte"), "{text:?}: {message}");
        assert!(message.len() > line_col.len(), "{text:?}: {message}");
    }
}

/// What the README and the HTTP reference say an ES|QL statement outside what
/// this build runs gets: a parse error, a bind error and an unsupported
/// construct are 400, while a statement the planner cannot plan and one whose
/// window is wider than the catalog serves are 422.
#[cfg(feature = "esql")]
#[test]
fn esql_refusals_are_400_and_plan_and_window_failures_are_422() {
    use ravel_sql::esql::EsqlError;

    let tenant_hash = tenant().hash();
    let limits = ravel_esql::Limits::default();
    let source = "FROM logs\n| WHERE";
    let parse = ravel_esql::parse(source, &limits).expect_err("does not parse");
    let refusals = [
        (EsqlError::Parse(parse), source),
        (
            EsqlError::Verification {
                message: "unknown column [x]".to_string(),
                line: 1,
                column: 1,
            },
            "",
        ),
        (
            EsqlError::Unsupported {
                name: "source [metrics]".to_string(),
                line: 1,
                column: 6,
            },
            "",
        ),
    ];
    for (err, source) in refusals {
        let err = ServiceError::from_esql(err, source, tenant_hash);
        assert_eq!(err.status, StatusCode::BAD_REQUEST, "{}", err.message);
        assert_eq!(err.error_type, "bad_data");
    }

    let window = ravel_sql::SqlError::Catalog(ravel_catalog::CatalogError::WindowTooWide {
        estimate: 9,
        limit: 8,
    });
    for err in [
        EsqlError::Plan("no physical plan".to_string()),
        EsqlError::Execution(window),
    ] {
        let err = ServiceError::from_esql(err, "FROM logs", tenant_hash);
        assert_eq!(
            err.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            err.message
        );
        assert_eq!(err.error_type, "execution");
    }
}

/// One ES|QL statement at the fixed clock's now, with `deadline` as its wall
/// deadline and nothing else asked for.
#[cfg(feature = "esql")]
fn esql_query(text: &str, deadline: Duration) -> crate::service::EsqlQuery {
    crate::service::EsqlQuery {
        query: text.to_string(),
        now_ns: NOW_NS,
        start: None,
        end: None,
        request: ravel_sql::esql::EsqlRequest {
            min_tokens: Vec::new(),
            deadline,
            budgets: None,
            max_rows: None,
        },
    }
}

/// [`harness`] over a store whose every tenant-configuration GET is held until
/// released, with the SQL executor resolving declared columns through that
/// store the way a serving process does. The handle is the hold.
#[cfg(feature = "esql")]
fn harness_with_held_tenant_config(audit_sink: Arc<dyn QueryAuditSink>) -> (Harness, GateHandle) {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let gate = store.hold(
        Op::Get,
        Some(ravel_catalog::config_key(&tenant().hash())),
        Occurrence::Always,
    );
    let store: Arc<dyn ObjectStoreBackend> = store;
    let h = harness(
        Arc::clone(&store),
        QueryConcurrencyLimit::Bounded(1),
        audit_sink,
        None,
    );
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = ravel_sql::SqlExecutor::new(
        catalog,
        ravel_query::SegmentFetcher::new(Arc::clone(&store)),
        ravel_query::LogSegmentFetcher::new(Arc::clone(&store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(&store)),
        sql_config(),
        1 << 30,
    )
    .with_declared_column_source(Arc::new(
        crate::declared_columns::TenantConfigDeclaredColumns::new(
            Default::default(),
            Arc::clone(&store),
        ),
    ));
    let sql = crate::sql::SqlState {
        executor: Arc::new(executor),
        ..h.transports.sql.clone()
    };
    let h = Harness {
        service: h.service.with_sql(sql.clone()),
        transports: Transports {
            sql,
            ..h.transports
        },
        ..h
    };
    (h, gate)
}

/// The declared-column read an ES|QL statement over `logs` needs runs inside
/// the request's deadline, as it does for SQL, whose executor reads it inside
/// its own timeout. With the tenant-configuration GET held and the clock
/// paused, the deadline is the only thing that can end either request: both
/// end in the same timeout error and status, and both give the permit back.
/// The outer bound turns a read outside the deadline into a failure rather
/// than a hang.
#[cfg(feature = "esql")]
#[tokio::test(start_paused = true)]
async fn esql_declared_column_read_runs_inside_the_deadline() {
    let deadline = Duration::from_secs(5);
    let bound = Duration::from_secs(60);

    let (h, gate) = harness_with_held_tenant_config(Arc::new(NoopQueryAuditSink));
    let esql = tokio::time::timeout(
        bound,
        h.service
            .esql_execute(h.tenant_hash, &esql_query("FROM logs | LIMIT 1", deadline)),
    )
    .await
    .expect("the request deadline ends a held declared-column read");
    let esql = err_of(esql);
    assert!(gate.held_count() >= 1, "the tenant-config read was held");
    assert_eq!(h.admission.in_flight(), 0);

    let (h, gate) = harness_with_held_tenant_config(Arc::new(NoopQueryAuditSink));
    let request = ravel_sql::SqlRequest {
        deadline,
        ..sql_request("SELECT count(*) FROM logs")
    };
    let sql = tokio::time::timeout(bound, h.service.sql_execute(h.tenant_hash, &request))
        .await
        .expect("the SQL deadline ends a held declared-column read");
    let sql = err_of(sql);
    assert!(gate.held_count() >= 1, "the tenant-config read was held");
    assert_eq!(h.admission.in_flight(), 0);

    assert_eq!(esql.kind, ServiceErrorKind::Deadline, "{}", esql.message);
    assert_eq!(esql.error_type, "timeout");
    assert_eq!(esql.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        (
            esql.kind,
            esql.status,
            esql.error_type,
            esql.message.as_str()
        ),
        (sql.kind, sql.status, sql.error_type, sql.message.as_str()),
    );
}

/// Every audit event submitted, as `(query.language, query.status)`.
#[cfg(feature = "esql")]
#[derive(Default)]
struct RecordingAuditSink {
    events: Mutex<Vec<(String, String)>>,
}

#[cfg(feature = "esql")]
impl RecordingAuditSink {
    fn events(&self) -> Vec<(String, String)> {
        self.events.lock().expect("lock").clone()
    }
}

#[cfg(feature = "esql")]
#[async_trait::async_trait]
impl QueryAuditSink for RecordingAuditSink {
    async fn submit(&self, event: AuditEvent) -> Result<(), MaintainError> {
        let attr = |key: &str| {
            event
                .attrs
                .iter()
                .find_map(|(k, v)| match v {
                    ravel_logseg::AttrValue::Str(s) if k == key => Some(s.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("audit event has no {key} attr"))
        };
        let recorded = (attr("query.language"), attr("query.status"));
        self.events.lock().expect("lock").push(recorded);
        Ok(())
    }
}

/// Which ES|QL requests write a query audit record, as the query guide and the
/// audit guide state it: one that passes authentication, the body checks, the
/// parse and admission writes exactly one, whether its statement then succeeds
/// or fails; a request refused before any of those, or dropped before its
/// statement ends, writes none. Each request is driven through the router, so
/// the transport's own refusals are covered too.
#[cfg(feature = "esql")]
#[tokio::test]
async fn esql_audit_records_only_admitted_statements() {
    use axum::body::Body;
    use axum::http::Request;

    let audit = Arc::new(RecordingAuditSink::default());
    let h = harness(
        Arc::new(MemoryStore::new()),
        QueryConcurrencyLimit::Bounded(1),
        Arc::clone(&audit) as Arc<dyn QueryAuditSink>,
        None,
    );
    let post = |token: &str, body: &str| {
        Request::builder()
            .method("POST")
            .uri("/api/v1/esql")
            .header(axum::http::header::AUTHORIZATION, format!("Bearer {token}"))
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("request")
    };
    let route = |request| route_status(crate::esql::router(h.transports.sql.clone()), request);

    assert_eq!(
        route(post("not-a-token", r#"{"query":"ROW a = 1"}"#)).await,
        StatusCode::UNAUTHORIZED,
    );
    for body in [
        "not json",
        r#"{"query":"ROW a = 1","params":[]}"#,
        r#"{"query":"ROW a = 1","params":null}"#,
        r#"{"query":"ROW a = 1","filter":{}}"#,
        r#"{"query":"ROW a = 1","timeout":-1}"#,
        r#"{"query":"ROW a = 1","start":"yesterday"}"#,
        r#"{"query":"ROW a = 1","start":10,"end":1}"#,
        r#"{"query":"FROM logs\n| WHERE"}"#,
    ] {
        assert_eq!(
            route(post(TOKEN, body)).await,
            StatusCode::BAD_REQUEST,
            "{body}"
        );
    }
    assert_eq!(audit.events(), Vec::<(String, String)>::new());

    let held = h.admission.try_admit().expect("the ceiling's one permit");
    assert_eq!(
        route(post(TOKEN, r#"{"query":"ROW a = 1"}"#)).await,
        StatusCode::SERVICE_UNAVAILABLE,
    );
    drop(held);
    assert_eq!(audit.events(), Vec::<(String, String)>::new());

    // Admitted, then refused by binding: one record, with status error.
    assert_eq!(
        route(post(TOKEN, r#"{"query":"FROM metrics"}"#)).await,
        StatusCode::BAD_REQUEST,
    );
    assert_eq!(
        audit.events(),
        vec![("esql".to_string(), "error".to_string())]
    );

    // The positive control: an admitted statement that succeeds writes one too.
    assert_eq!(
        route(post(TOKEN, r#"{"query":"ROW a = 1"}"#)).await,
        StatusCode::OK,
    );
    assert_eq!(
        audit.events(),
        vec![
            ("esql".to_string(), "error".to_string()),
            ("esql".to_string(), "ok".to_string()),
        ]
    );
}

/// A request dropped while its statement is still running, here held inside
/// the declared-column read, writes no audit record: the record is written
/// once the statement ends, and the drop comes first. The permit goes back.
#[cfg(feature = "esql")]
#[tokio::test]
async fn esql_cancelled_request_writes_no_audit_record() {
    let audit = Arc::new(RecordingAuditSink::default());
    let (h, gate) = harness_with_held_tenant_config(Arc::clone(&audit) as Arc<dyn QueryAuditSink>);

    let query = esql_query("FROM logs | LIMIT 1", Duration::from_secs(30));
    let mut request = Box::pin(h.service.esql_execute(h.tenant_hash, &query));
    tokio::select! {
        _ = &mut request => panic!("the statement is held inside the store call"),
        () = gate.wait_until_held(1) => {}
    }
    assert_eq!(h.admission.in_flight(), 1);
    drop(request);

    assert_eq!(h.admission.in_flight(), 0);
    assert_eq!(audit.events(), Vec::<(String, String)>::new());
    let usage = h.usage.records();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1, UsageStatus::Canceled);
}

/// Step 2 on the SQL surface, which used to skip it: `sql_execute` and
/// `sql_explain` took the request's own deadline and budgets as given and
/// relied on the HTTP transport having clamped them first.
///
/// The clamp is asserted on the request the layer builds, not on an executed
/// statement, because the executor re-clamps the same budgets against the same
/// config through `RequestBudgets::clamp`, which is idempotent: no outcome
/// distinguishes a service that clamped from one that did not. What the layer
/// owes is that the clamp holds for a caller that is not the HTTP transport,
/// and the MCP adapter (issue #1381) building a `SqlRequest` directly is
/// exactly that caller.
#[cfg(feature = "sql")]
#[tokio::test]
async fn sql_explain_clamps_the_deadline_and_budgets() {
    let h = harness_with_sql_deadline(
        Arc::new(MemoryStore::new()),
        QueryConcurrencyLimit::Unlimited,
        Arc::new(NoopQueryAuditSink),
        None,
        Duration::from_secs(5),
    );
    let state = &h.transports.sql;

    // A caller asking for more than the server allows on every dimension. Each
    // value comes back as the server's own, exactly.
    let greedy = ravel_sql::SqlRequest {
        deadline: Duration::from_secs(600),
        budgets: Some(ravel_query::RequestBudgets {
            max_bytes_scanned: Some(ravel_query::ByteLimit::Unlimited),
            max_store_requests: Some(ravel_query::RequestLimit::Unlimited),
            max_segments: Some(1_000_000),
        }),
        ..sql_request("SELECT 1")
    };
    let clamped = h.service.clamped_sql_request(state, &greedy);
    assert_eq!(clamped.deadline, Duration::from_secs(5));
    let budgets = clamped
        .budgets
        .expect("the caller named budgets, so the clamped request names them too");
    assert_eq!(
        budgets.max_bytes_scanned,
        Some(ravel_query::ByteLimit::Bounded(64 << 20)),
    );
    assert_eq!(
        budgets.max_store_requests,
        Some(ravel_query::RequestLimit::Bounded(4_096)),
    );
    assert_eq!(budgets.max_segments, Some(512));

    // Lowering only: a caller under every ceiling keeps its own values.
    let modest = ravel_sql::SqlRequest {
        deadline: Duration::from_secs(2),
        budgets: Some(ravel_query::RequestBudgets {
            max_bytes_scanned: Some(ravel_query::ByteLimit::Bounded(1 << 20)),
            max_store_requests: Some(ravel_query::RequestLimit::Bounded(7)),
            max_segments: Some(3),
        }),
        ..sql_request("SELECT 1")
    };
    let clamped = h.service.clamped_sql_request(state, &modest);
    assert_eq!(clamped.deadline, Duration::from_secs(2));
    let budgets = clamped.budgets.expect("budgets");
    assert_eq!(
        budgets.max_bytes_scanned,
        Some(ravel_query::ByteLimit::Bounded(1 << 20)),
    );
    assert_eq!(
        budgets.max_store_requests,
        Some(ravel_query::RequestLimit::Bounded(7)),
    );
    assert_eq!(budgets.max_segments, Some(3));

    // A caller that named no budgets keeps naming none: the clamp lowers what
    // was asked for and does not ask on the caller's behalf. Filling this in
    // would take the executor's documented no-budgets path away from every
    // caller of the operation.
    let clamped = h
        .service
        .clamped_sql_request(state, &sql_request("SELECT 1"));
    assert!(clamped.budgets.is_none());
    assert_eq!(clamped.deadline, Duration::from_secs(5));

    // And both operations run the clamped request rather than the caller's:
    // the greedy deadline above is beyond the ceiling, and neither call
    // reports one.
    h.service
        .sql_explain(h.tenant_hash, &greedy)
        .await
        .expect("an explain over an empty store");
    h.service
        .sql_execute(h.tenant_hash, &greedy)
        .await
        .expect("a statement over an empty store");
}

#[cfg(feature = "sql")]
mod describe_data {
    use bytes::Bytes;
    use ravel_catalog::{MetricKind, MetricMetadataEntry, write_metrics_meta};
    use ravel_object_store::{
        Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, PageToken,
        PutOptions, PutOutcome, StoreError,
    };
    use ravel_query::http::{MetadataCache, MetadataCacheConfig};
    use ravel_sql::{DeclaredColumn, DeclaredType, KeyIndexDeclaration, StaticDeclaredColumns};
    use ravel_types::Signal;

    use super::*;
    use crate::service::describe::{
        DescribeColumn, DescribeDataRequest, DescribeSignal, DescribeState, EventTimeCoverage,
        FAMILIES_METRICS_ONLY, FAMILIES_NO_RECORD, FAMILIES_READ_FAILED, IndexedKeys,
        IndexedKeysSource, MAX_FAMILIES_PER_PAGE,
    };

    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const NOW_HOUR: u32 = (NOW_NS / NS_PER_HOUR) as u32;

    /// A memory store that counts catalog resolves: a resolve lists its
    /// pending-erasure prefix once (ADR-0064 decision 2), one page when there
    /// are no erasure requests as in every test here, and nothing a describe
    /// call does besides the resolve lists `/del/`.
    struct ResolveCountingStore {
        inner: MemoryStore,
        resolves: Arc<AtomicU64>,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for ResolveCountingStore {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            self.inner.get(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            if prefix.contains("/del/") {
                self.resolves.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            // multipart: false to match the refusing default `put_multipart`
            // this double inherits.
            Capabilities {
                multipart: false,
                ..self.inner.capabilities()
            }
        }
    }

    /// The metadata cache's clock, advanced by hand so a test can cross the
    /// refresh horizon with no real sleep.
    struct CacheClock(AtomicU64);

    impl ravel_cache::Clock for CacheClock {
        fn now_ns(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    impl CacheClock {
        fn advance(&self, by: Duration) {
            let by = u64::try_from(by.as_nanos()).expect("fits");
            self.0.fetch_add(by, Ordering::SeqCst);
        }
    }

    /// A service with only the describe surface attached, over one counting
    /// store, with every shared piece readable afterwards.
    struct DescribeHarness {
        service: QueryService,
        store: Arc<dyn ObjectStoreBackend>,
        catalog: Arc<Catalog>,
        metadata_cache: Arc<MetadataCache>,
        cache_clock: Arc<CacheClock>,
        admission: Arc<QueryAdmissionController>,
        usage: Arc<RecordingUsage>,
        cost: Arc<RecordingCost>,
        resolves: Arc<AtomicU64>,
        tenant_hash: TenantHash,
    }

    fn describe_harness(
        limit: QueryConcurrencyLimit,
        declared_columns: StaticDeclaredColumns,
    ) -> DescribeHarness {
        let resolves = Arc::new(AtomicU64::new(0));
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(ResolveCountingStore {
            inner: MemoryStore::new(),
            resolves: Arc::clone(&resolves),
        });
        describe_harness_over(limit, declared_columns, store, resolves)
    }

    /// [`describe_harness`] over a [`FaultStore`] running `plan`, and the
    /// fault store, so a test can assert its counters.
    fn describe_harness_with_faults(
        plan: FaultPlan,
    ) -> (DescribeHarness, Arc<FaultStore<ResolveCountingStore>>) {
        let resolves = Arc::new(AtomicU64::new(0));
        let fault = Arc::new(FaultStore::new(
            ResolveCountingStore {
                inner: MemoryStore::new(),
                resolves: Arc::clone(&resolves),
            },
            plan,
        ));
        let harness = describe_harness_over(
            QueryConcurrencyLimit::Unlimited,
            StaticDeclaredColumns::empty(),
            Arc::clone(&fault) as Arc<dyn ObjectStoreBackend>,
            resolves,
        );
        (harness, fault)
    }

    fn describe_harness_over(
        limit: QueryConcurrencyLimit,
        declared_columns: StaticDeclaredColumns,
        store: Arc<dyn ObjectStoreBackend>,
        resolves: Arc<AtomicU64>,
    ) -> DescribeHarness {
        let catalog =
            Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
        let cache_clock = Arc::new(CacheClock(AtomicU64::new(
            u64::try_from(NOW_NS).expect("non-negative"),
        )));
        let metadata_cache = Arc::new(MetadataCache::new(
            Arc::clone(&store),
            MetadataCacheConfig::default(),
            Arc::clone(&cache_clock) as Arc<dyn ravel_cache::Clock>,
        ));

        let mut tokens = HashMap::new();
        tokens.insert(TOKEN.to_string(), tenant());
        let admission = QueryAdmissionController::shared(limit);
        let usage = Arc::new(RecordingUsage::default());
        let cost = Arc::new(RecordingCost::default());
        let service = QueryService::new(
            Arc::new(StaticBearerTokenResolver::new(tokens)),
            Arc::new(FixedClock),
            Arc::clone(&admission),
            Arc::clone(&cost) as Arc<dyn QueryCostRecorder>,
            Arc::clone(&usage) as Arc<dyn QueryUsageSink>,
            Arc::new(NoopQueryAuditSink),
        )
        .with_describe(DescribeState {
            catalog: Arc::clone(&catalog),
            metadata_cache: Arc::clone(&metadata_cache),
            declared_columns: Arc::new(declared_columns),
            max_deadline: Duration::from_secs(30),
        });

        DescribeHarness {
            service,
            store,
            catalog,
            metadata_cache,
            cache_clock,
            admission,
            usage,
            cost,
            resolves,
            tenant_hash: tenant().hash(),
        }
    }

    fn request(signal: &str) -> DescribeDataRequest {
        DescribeDataRequest {
            signal: signal.to_string(),
            after_name: None,
            limit: None,
            resolve_at_ns: NOW_NS,
            caller_now_ns: NOW_NS,
            deadline: Duration::from_secs(30),
        }
    }

    fn family(name: String) -> MetricMetadataEntry {
        MetricMetadataEntry {
            family_name: name,
            kind: MetricKind::Gauge,
            help: String::new(),
            unit: String::new(),
            updated_unix_ns: NOW_NS,
        }
    }

    /// Publish one metrics segment for the harness tenant: one series with a
    /// sample at each of `event_ts_ns`, flushed in ingest hour `ingest_hour`.
    async fn publish_metrics_segment(
        store: &dyn ObjectStoreBackend,
        writer: u128,
        event_ts_ns: &[i64],
        ingest_hour: u32,
    ) {
        use ravel_commit::publish::RetryPolicy;
        use ravel_commit::record::NewCommitRecord;
        use ravel_commit::{keys, publish, record};
        use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
        use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal};

        let tenant = tenant();
        let tenant_hash = tenant.hash();
        let labels = LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: "up".to_string(),
        }])
        .expect("valid labels");
        let series = vec![SeriesInput {
            series_id: SeriesId::compute(&tenant, "up", &labels).expect("series id"),
            labels,
            samples: event_ts_ns
                .iter()
                .map(|&ts_ns| Sample { ts_ns, value: 1.0 })
                .collect(),
        }];

        let ingest_ts_ns = i64::from(ingest_hour) * NS_PER_HOUR;
        let writer_id = uuid::Uuid::from_u128(writer);
        let written = SegmentWriter::write(
            series,
            SegmentIdentity {
                tenant_hash: tenant_hash.0,
                shard: 0,
                writer_id: writer_id.to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            },
            IngestBounds {
                min_ingest_ts_ns: ingest_ts_ns,
                max_ingest_ts_ns: ingest_ts_ns,
            },
        )
        .expect("write segment");

        let rec = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: ingest_ts_ns,
            max_ingest_ts_ns: ingest_ts_ns,
            segment_format_version: 1,
            created_unix_ns: ingest_ts_ns,
            ingest_hour_bucket: ingest_hour,
        })
        .expect("valid commit record");

        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, written.bytes, PutOptions::default())
            .await
            .expect("put data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
    }

    /// Two pages over 150 families written in reverse order: the first page is
    /// exactly the 100 smallest names in byte order, the page after
    /// `family_099` exactly the remaining 50, and both report the record's
    /// total rather than their own length. A limit above the cap is lowered
    /// to it. FLIP: report `page.len()` as `families_total` and the first
    /// page's total reads 100, not 150. FLIP: collect the record through a
    /// `HashMap` instead of sorting it and the first page's names come back
    /// out of order. FLIP: keep names `>=` the keyset position and the second
    /// page starts with `family_099` again.
    #[tokio::test]
    async fn family_pages_are_sorted_and_carry_the_record_total() {
        let h = describe_harness(
            QueryConcurrencyLimit::Unlimited,
            StaticDeclaredColumns::empty(),
        );
        let entries: Vec<_> = (0..150)
            .rev()
            .map(|i| family(format!("family_{i:03}")))
            .collect();
        write_metrics_meta(h.store.as_ref(), &h.tenant_hash, &entries, None)
            .await
            .expect("write metrics_meta");
        let names = |range: std::ops::Range<usize>| -> Vec<String> {
            range.map(|i| format!("family_{i:03}")).collect()
        };

        let first = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("first page");
        assert_eq!(
            first
                .families
                .iter()
                .map(|f| f.name.clone())
                .collect::<Vec<_>>(),
            names(0..100)
        );
        assert_eq!(first.families_total, 150);
        assert_eq!(first.families_absent_reason, None);

        let second = h
            .service
            .describe_data(
                h.tenant_hash,
                &DescribeDataRequest {
                    after_name: Some("family_099".to_string()),
                    ..request("metrics")
                },
            )
            .await
            .expect("second page");
        assert_eq!(
            second
                .families
                .iter()
                .map(|f| f.name.clone())
                .collect::<Vec<_>>(),
            names(100..150)
        );
        assert_eq!(second.families_total, 150);

        let capped = h
            .service
            .describe_data(
                h.tenant_hash,
                &DescribeDataRequest {
                    limit: Some(500),
                    ..request("metrics")
                },
            )
            .await
            .expect("an over-cap limit");
        assert_eq!(capped.families.len(), MAX_FAMILIES_PER_PAGE);
        assert_eq!(capped.families_total, 150);

        let logs = h
            .service
            .describe_data(h.tenant_hash, &request("logs"))
            .await
            .expect("logs");
        assert!(logs.families.is_empty());
        assert_eq!(logs.families_total, 0);
        assert_eq!(logs.families_absent_reason, Some(FAMILIES_METRICS_ONLY));
    }

    /// Replace the tenant's record with `entries`, move the cache clock past
    /// its refresh horizon, and read the cache until its background refresh
    /// serves exactly the new names, so the next describe call pages over
    /// the new record.
    async fn replace_record(
        h: &DescribeHarness,
        entries: &[MetricMetadataEntry],
        expected: ravel_object_store::Version,
    ) -> ravel_object_store::Version {
        let version = write_metrics_meta(h.store.as_ref(), &h.tenant_hash, entries, Some(expected))
            .await
            .expect("replace metrics_meta");
        h.cache_clock
            .advance(MetadataCacheConfig::default().refresh_horizon + Duration::from_nanos(1));
        let mut want: Vec<_> = entries.iter().map(|e| e.family_name.clone()).collect();
        want.sort();
        for _ in 0..1000 {
            let record = h.metadata_cache.get(h.tenant_hash).await;
            let mut served: Vec<_> = record.iter().map(|e| e.family_name.clone()).collect();
            served.sort();
            if served == want {
                return version;
            }
            tokio::task::yield_now().await;
        }
        panic!("the metadata cache never served the replaced record");
    }

    /// A record that changes between pages moves neither a skip nor a repeat
    /// into the sequence. Page one is `family_000..family_099` of 150; the
    /// cache then refreshes over a record that gained `family_050a`, which
    /// sorts before the keyset position, and the page after `family_099` is
    /// still exactly `family_100..family_124` with the total at 151; it
    /// refreshes again over a record that lost `family_010` and
    /// `family_050a`, and the page after `family_124` is exactly
    /// `family_125..family_149` with the total at 149. Every family present
    /// on all three reads is returned once, and the added one never. FLIP:
    /// page by `offset`, the count returned so far (the replaced paging), and
    /// page two starts at `family_099`, which page one already returned.
    /// FLIP: keep names `>=` the keyset position and page two starts with
    /// `family_099` again.
    #[tokio::test]
    async fn a_record_change_between_pages_neither_skips_nor_repeats() {
        let h = describe_harness(
            QueryConcurrencyLimit::Unlimited,
            StaticDeclaredColumns::empty(),
        );
        let name = |i: usize| format!("family_{i:03}");
        let names = |range: std::ops::Range<usize>| -> Vec<String> { range.map(name).collect() };
        let page_names = |data: &crate::service::describe::DescribeData| -> Vec<String> {
            data.families.iter().map(|f| f.name.clone()).collect()
        };
        let mut entries: Vec<_> = (0..150).map(|i| family(name(i))).collect();
        let v1 = write_metrics_meta(h.store.as_ref(), &h.tenant_hash, &entries, None)
            .await
            .expect("write metrics_meta");

        let one = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("page one");
        assert_eq!(page_names(&one), names(0..100));
        assert_eq!(one.families_total, 150);

        entries.push(family("family_050a".to_string()));
        let v2 = replace_record(&h, &entries, v1).await;
        let two = h
            .service
            .describe_data(
                h.tenant_hash,
                &DescribeDataRequest {
                    after_name: Some("family_099".to_string()),
                    limit: Some(25),
                    ..request("metrics")
                },
            )
            .await
            .expect("page two");
        assert_eq!(two.families_total, 151, "page two read the grown record");
        assert_eq!(page_names(&two), names(100..125));

        entries.retain(|e| e.family_name != "family_010" && e.family_name != "family_050a");
        replace_record(&h, &entries, v2).await;
        let three = h
            .service
            .describe_data(
                h.tenant_hash,
                &DescribeDataRequest {
                    after_name: Some("family_124".to_string()),
                    ..request("metrics")
                },
            )
            .await
            .expect("page three");
        assert_eq!(
            three.families_total, 149,
            "page three read the shrunk record"
        );
        assert_eq!(page_names(&three), names(125..150));

        let returned: Vec<String> = [one, two, three].iter().flat_map(page_names).collect();
        let unique: std::collections::BTreeSet<&String> = returned.iter().collect();
        assert_eq!(unique.len(), returned.len(), "no family is returned twice");
        for present in names(0..150).iter().filter(|n| n.as_str() != "family_010") {
            assert!(unique.contains(present), "{present} was skipped");
        }
        assert!(!unique.contains(&"family_050a".to_string()));
    }

    /// A metrics call whose metadata GET failed is refused as `Unavailable`
    /// with the read-failed message, not answered as zero families, and so is
    /// the next call within the horizon, which the cache serves from the
    /// failed read with no GET. Logs and traces, which read no families,
    /// answer meanwhile. Once the store recovers and a refresh past the
    /// horizon replaces the cached entry, the call answers the record's
    /// families.
    ///
    /// FLIP: today's code (no `read_failed` check in `describe`) answers the
    /// first call with an empty page and `families_total` 0. FLIP: a flag
    /// that only the miss's snapshot carries, or that the first call clears,
    /// answers the second call with an empty page. FLIP: a sticky failure
    /// that ignores the refreshed snapshot refuses the call after recovery.
    #[tokio::test]
    async fn a_failed_metadata_read_is_unavailable_until_a_read_succeeds() {
        use ravel_object_store::fault::Sequence;

        let plan = FaultPlan::empty().with_sequence(
            Sequence::new(Op::Get)
                .with_key_contains("/m/meta")
                .then_fault(ScriptedFault::Transient("injected".into()))
                .then_passthrough(),
        );
        let (h, fault) = describe_harness_with_faults(plan);
        let entries = vec![
            family("beta_total".to_string()),
            family("alpha_total".to_string()),
        ];
        write_metrics_meta(h.store.as_ref(), &h.tenant_hash, &entries, None)
            .await
            .expect("write metrics_meta");

        let first = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect_err("a failed metadata read is not an empty page");
        assert_eq!(first.kind, ServiceErrorKind::Unavailable);
        assert_eq!(first.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(first.message, FAMILIES_READ_FAILED);
        assert_eq!(
            fault.fault_count(Op::Get, FaultKind::Transient),
            1,
            "the injected metadata fault fired"
        );

        let second = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect_err("the cached failed read is still a failure");
        assert_eq!(second.kind, ServiceErrorKind::Unavailable);
        assert_eq!(second.message, FAMILIES_READ_FAILED);
        assert_eq!(
            h.metadata_cache.counters().misses,
            1,
            "the second call was served from the cached failed read"
        );

        for signal in ["logs", "traces"] {
            let data = h
                .service
                .describe_data(h.tenant_hash, &request(signal))
                .await
                .unwrap_or_else(|err| panic!("{signal} reads no families: {err:?}"));
            assert_eq!(data.families_absent_reason, Some(FAMILIES_METRICS_ONLY));
        }

        h.cache_clock
            .advance(MetadataCacheConfig::default().refresh_horizon + Duration::from_nanos(1));
        let mut recovered = false;
        for _ in 0..1000 {
            if !h.metadata_cache.get(h.tenant_hash).await.read_failed() {
                recovered = true;
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(recovered, "the refresh never replaced the failed read");

        let data = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("the recovered read answers");
        assert_eq!(
            data.families
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            ["alpha_total", "beta_total"]
        );
        assert_eq!(data.families_total, 2);
        assert_eq!(data.families_absent_reason, None);
        assert_eq!(fault.fault_count(Op::Get, FaultKind::Transient), 1);
    }

    /// A metrics tenant with no metadata record answers an empty page with
    /// the no-record reason, on the miss and on the cached hit after it.
    ///
    /// FLIP: treating an absent record as a failed read refuses the call as
    /// `Unavailable`. FLIP: dropping the reason answers `None`.
    #[tokio::test]
    async fn an_absent_metadata_record_is_an_empty_page_with_its_reason() {
        let h = describe_harness(
            QueryConcurrencyLimit::Unlimited,
            StaticDeclaredColumns::empty(),
        );
        for call in ["miss", "hit"] {
            let data = h
                .service
                .describe_data(h.tenant_hash, &request("metrics"))
                .await
                .unwrap_or_else(|err| panic!("the {call} answers: {err:?}"));
            assert!(data.families.is_empty(), "{call}");
            assert_eq!(data.families_total, 0, "{call}");
            assert!(!data.more_families, "{call}");
            assert_eq!(
                data.families_absent_reason,
                Some(FAMILIES_NO_RECORD),
                "{call}"
            );
        }
        assert_eq!(h.metadata_cache.counters().misses, 1);
    }

    /// A zero limit is a typed 400 decided before the permit, as an unknown
    /// signal is: refused while the only permit is held and again once it is
    /// free, with no resolve and no usage record. FLIP: drop the `Some(0)`
    /// arm and the held-permit call reads `Unavailable`, refused by the
    /// ceiling instead of as an argument.
    #[tokio::test]
    async fn a_zero_limit_is_refused_before_the_permit() {
        let h = describe_harness(
            QueryConcurrencyLimit::Bounded(1),
            StaticDeclaredColumns::empty(),
        );
        let zero = DescribeDataRequest {
            limit: Some(0),
            ..request("metrics")
        };
        let held = h.admission.try_admit().expect("the only permit");
        let err = err_of(h.service.describe_data(h.tenant_hash, &zero).await);
        assert_eq!(err.kind, ServiceErrorKind::InvalidArgument);
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        drop(held);

        let err = err_of(h.service.describe_data(h.tenant_hash, &zero).await);
        assert_eq!(err.kind, ServiceErrorKind::InvalidArgument);
        assert_eq!(h.resolves.load(Ordering::SeqCst), 0);
        assert!(h.usage.records().is_empty());
    }

    /// A logs tenant's declared columns are exactly its declarations, in the
    /// SQL table's types, and its indexed keys are its KEY_IDX declaration;
    /// without declarations both are empty. FLIP: return the empty list for
    /// `declared_columns` and the first `assert_eq!` fails. FLIP: drop the
    /// `trace_id` push in `tenant_key_index` and the indexed keys lose
    /// `trace_id`.
    #[tokio::test]
    async fn logs_declared_columns_and_indexed_keys_are_the_tenant_declarations() {
        let declared = StaticDeclaredColumns::new(vec![
            DeclaredColumn::new("service.version", DeclaredType::Str),
            DeclaredColumn::new("http.status", DeclaredType::I64),
        ])
        .with_key_index(KeyIndexDeclaration {
            columns: vec!["http.status".to_string()],
            trace_id: true,
        });
        let h = describe_harness(QueryConcurrencyLimit::Unlimited, declared);
        let logs = h
            .service
            .describe_data(h.tenant_hash, &request("logs"))
            .await
            .expect("logs");
        assert_eq!(
            logs.declared_columns,
            vec![
                DescribeColumn {
                    name: "service.version".to_string(),
                    data_type: "Dictionary(Int32, Utf8)".to_string(),
                    nullable: true,
                    body_path: None,
                },
                DescribeColumn {
                    name: "http.status".to_string(),
                    data_type: "Int64".to_string(),
                    nullable: true,
                    body_path: None,
                },
            ]
        );
        assert_eq!(
            logs.indexed_keys,
            IndexedKeys {
                keys: vec!["http.status".to_string(), "trace_id".to_string()],
                source: IndexedKeysSource::TenantKeyIndex,
            }
        );
        assert_eq!(logs.table, "logs");
        assert_eq!(
            logs.fixed_columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            ravel_sql::logs_schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>()
        );
        // The declared columns are listed apart from the fixed ones, never in
        // both.
        assert!(
            logs.fixed_columns
                .iter()
                .all(|c| c.name != "service.version" && c.name != "http.status")
        );

        // The metrics signal carries no declared columns whatever the tenant
        // declared for logs.
        let metrics = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("metrics");
        assert!(metrics.declared_columns.is_empty());
        assert_eq!(metrics.indexed_keys.source, IndexedKeysSource::None);

        let bare = describe_harness(
            QueryConcurrencyLimit::Unlimited,
            StaticDeclaredColumns::empty(),
        );
        let logs = bare
            .service
            .describe_data(bare.tenant_hash, &request("logs"))
            .await
            .expect("logs without declarations");
        assert!(logs.declared_columns.is_empty());
        assert_eq!(
            logs.indexed_keys,
            IndexedKeys {
                keys: Vec::new(),
                source: IndexedKeysSource::TenantKeyIndex,
            }
        );
    }

    /// A body column is listed with the declared columns, in declaration order
    /// and with the keys of its path, and is no indexed key. FLIP: answer
    /// `body_path: None` for every column and the first `assert_eq!` fails.
    #[tokio::test]
    async fn logs_declared_columns_name_the_path_of_a_body_column() {
        let path = vec!["user".to_string(), "user.id".to_string()];
        let declared = StaticDeclaredColumns::new(vec![
            DeclaredColumn::new("service.version", DeclaredType::Str),
            DeclaredColumn::from_body_path(
                "user_id",
                path.clone(),
                ravel_logseg::body_path::BodyPathType::I64,
            ),
        ])
        .with_key_index(KeyIndexDeclaration {
            columns: vec!["service.version".to_string()],
            trace_id: false,
        });
        let h = describe_harness(QueryConcurrencyLimit::Unlimited, declared);
        let logs = h
            .service
            .describe_data(h.tenant_hash, &request("logs"))
            .await
            .expect("logs");
        assert_eq!(
            logs.declared_columns,
            vec![
                DescribeColumn {
                    name: "service.version".to_string(),
                    data_type: "Dictionary(Int32, Utf8)".to_string(),
                    nullable: true,
                    body_path: None,
                },
                DescribeColumn {
                    name: "user_id".to_string(),
                    data_type: "Int64".to_string(),
                    nullable: true,
                    body_path: Some(path),
                },
            ]
        );
        assert_eq!(logs.indexed_keys.keys, ["service.version"]);
    }

    /// The ingest watermark is the greatest ingest hour over every resolved
    /// segment, folded or not, and the coverage and row count span all of
    /// them; the newest segment's events are backfilled, so neither the
    /// newest event nor the fold watermark gives the same hour. An empty
    /// resolve has no watermark. FLIP: return
    /// `catalog.head_watermark_hour(..)` as the watermark and the first
    /// `assert_eq!` reads the sealed hour, not `NOW_HOUR`. FLIP: take the
    /// watermark from the first segment instead of the max and it reads
    /// `NOW_HOUR - 30`.
    #[tokio::test]
    async fn the_watermark_is_the_newest_ingest_hour_not_the_fold_watermark() {
        let h = describe_harness(
            QueryConcurrencyLimit::Unlimited,
            StaticDeclaredColumns::empty(),
        );

        let empty = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("an empty tenant");
        assert_eq!(empty.ingest_watermark_hour, None);
        assert_eq!(empty.coverage, None);
        assert_eq!(empty.segments, 0);
        assert_eq!(empty.committed_rows, 0);

        let hour_ns = |hour: u32| i64::from(hour) * NS_PER_HOUR;
        let oldest_event = hour_ns(NOW_HOUR - 50);
        let newest_event = hour_ns(NOW_HOUR - 20) + 5;
        publish_metrics_segment(
            h.store.as_ref(),
            10,
            &[hour_ns(NOW_HOUR - 30), hour_ns(NOW_HOUR - 30) + 1],
            NOW_HOUR - 30,
        )
        .await;
        publish_metrics_segment(h.store.as_ref(), 11, &[newest_event], NOW_HOUR - 20).await;
        publish_metrics_segment(
            h.store.as_ref(),
            12,
            &[oldest_event, oldest_event + 1, oldest_event + 2],
            NOW_HOUR,
        )
        .await;

        h.catalog
            .fold(
                &h.tenant_hash,
                Signal::Metrics,
                uuid::Uuid::from_u128(99),
                NOW_NS,
                &[],
                None,
            )
            .await
            .expect("fold");
        let fold_watermark = h
            .catalog
            .head_watermark_hour(&h.tenant_hash, Signal::Metrics)
            .await
            .expect("head watermark")
            .expect("the fold sealed the older hours");
        assert!((NOW_HOUR - 20..NOW_HOUR).contains(&fold_watermark));

        let data = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("describe");
        assert_eq!(data.ingest_watermark_hour, Some(NOW_HOUR));
        assert_ne!(data.ingest_watermark_hour, Some(fold_watermark));
        assert_eq!(
            data.coverage,
            Some(EventTimeCoverage {
                min_event_ts_ns: oldest_event,
                max_event_ts_ns: newest_event,
            })
        );
        assert_eq!(data.segments, 3);
        assert_eq!(data.committed_rows, 6);
        assert_eq!(data.resolved_at_ns, NOW_NS);
    }

    /// One call is one admission permit and one catalog resolve: it is refused
    /// with no resolve while the only permit is held, and with the permit free
    /// it resolves exactly once under a one-permit ceiling. Its spend is one
    /// usage record and one cost record, both the figure it returns. FLIP:
    /// delete the `admit()` call and the held-permit call succeeds. FLIP:
    /// admit a second permit around the resolve and the free-permit call is
    /// refused. FLIP: resolve twice and `resolves` reads 2.
    #[tokio::test]
    async fn one_call_takes_one_permit_and_one_resolve() {
        let h = describe_harness(
            QueryConcurrencyLimit::Bounded(1),
            StaticDeclaredColumns::empty(),
        );
        publish_metrics_segment(h.store.as_ref(), 10, &[NOW_NS - 1], NOW_HOUR).await;

        let held = h.admission.try_admit().expect("the only permit");
        let err = err_of(
            h.service
                .describe_data(h.tenant_hash, &request("metrics"))
                .await,
        );
        assert_eq!(err.kind, ServiceErrorKind::Unavailable);
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(h.resolves.load(Ordering::SeqCst), 0);
        assert!(h.usage.records().is_empty());
        drop(held);

        let data = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("the released permit admits the call");
        assert_eq!(h.resolves.load(Ordering::SeqCst), 1);
        assert_eq!(data.segments, 1);

        let usage = h.usage.records();
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].0, h.tenant_hash);
        assert_eq!(usage[0].1, UsageStatus::Success);
        assert_eq!(usage[0].2, data.accounting);
        assert_eq!(h.cost.records(), vec![(h.tenant_hash, data.accounting)]);
        // The spend is the one resolve's, and nothing else is charged.
        assert_eq!(
            data.accounting.total_s3_requests(),
            SPEND_PER_RESOLVE_WITH_ONE_SEGMENT
        );
    }

    /// A signal outside the three is a typed 400, decided before the permit:
    /// it is refused as an argument even while the ceiling is full, and it
    /// costs no resolve and no usage record. FLIP: fall back to `Metrics` for
    /// an unknown name and the first call reads `Unavailable`, refused by the
    /// held permit instead of as an argument. FLIP: parse after `admit()` and
    /// the first call reads `Unavailable` the same way.
    #[tokio::test]
    async fn an_unknown_signal_is_a_typed_error() {
        let h = describe_harness(
            QueryConcurrencyLimit::Bounded(1),
            StaticDeclaredColumns::empty(),
        );
        let held = h.admission.try_admit().expect("the only permit");
        for signal in ["profiles", "", "Metrics", "spans"] {
            let err = err_of(
                h.service
                    .describe_data(h.tenant_hash, &request(signal))
                    .await,
            );
            assert_eq!(err.kind, ServiceErrorKind::InvalidArgument, "{signal:?}");
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{signal:?}");
        }
        drop(held);
        assert_eq!(h.resolves.load(Ordering::SeqCst), 0);
        assert!(h.usage.records().is_empty());

        for (name, signal, table) in [
            ("metrics", DescribeSignal::Metrics, "samples"),
            ("logs", DescribeSignal::Logs, "logs"),
            ("traces", DescribeSignal::Traces, "spans"),
        ] {
            let data = h
                .service
                .describe_data(h.tenant_hash, &request(name))
                .await
                .expect(name);
            assert_eq!(data.signal, signal);
            assert_eq!(data.table, table);
        }
    }

    /// A service built without the describe state refuses the call as a
    /// surface this instance does not serve, before any permit or read.
    /// FLIP: `expect` the state instead of refusing and the call panics.
    #[tokio::test]
    async fn a_service_without_describe_state_does_not_serve_it() {
        let h = memory_harness(QueryConcurrencyLimit::Unlimited);
        let err = err_of(
            h.service
                .describe_data(h.tenant_hash, &request("metrics"))
                .await,
        );
        assert_eq!(err.kind, ServiceErrorKind::Unsupported);
        assert!(h.usage.records().is_empty());
    }

    /// The families come from the metadata cache the service was handed, not
    /// one of its own: the caller's cache records the first call's fill and
    /// the second call's hit. FLIP: build a fresh `MetadataCache` in
    /// `with_describe` and both counters stay at zero. The traces signal
    /// never touches the cache.
    #[tokio::test]
    async fn families_are_read_through_the_shared_metadata_cache() {
        let h = describe_harness(
            QueryConcurrencyLimit::Unlimited,
            StaticDeclaredColumns::empty(),
        );
        write_metrics_meta(
            h.store.as_ref(),
            &h.tenant_hash,
            &[family("up".to_string())],
            None,
        )
        .await
        .expect("write metrics_meta");

        h.service
            .describe_data(h.tenant_hash, &request("traces"))
            .await
            .expect("traces");
        assert_eq!(h.metadata_cache.counters().misses, 0);

        let first = h
            .service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("first");
        assert_eq!(first.families_total, 1);
        assert_eq!(h.metadata_cache.counters().misses, 1);
        assert_eq!(h.metadata_cache.counters().hits, 0);

        h.service
            .describe_data(h.tenant_hash, &request("metrics"))
            .await
            .expect("second");
        assert_eq!(h.metadata_cache.counters().misses, 1);
        assert_eq!(h.metadata_cache.counters().hits, 1);

        let traces = h
            .service
            .describe_data(h.tenant_hash, &request("traces"))
            .await
            .expect("traces");
        assert_eq!(
            traces.indexed_keys,
            IndexedKeys {
                keys: vec!["trace_id".to_string()],
                source: IndexedKeysSource::SpanFormat,
            }
        );
    }
}

/// Keeps every submitted event's attributes, hands out receipt keys the way
/// the deployment's sink does, and then fails when told to.
#[cfg(feature = "sql")]
struct ReceiptRecordingSink {
    keys: Arc<ravel_maintain::ReceiptKeys>,
    events: Mutex<Vec<std::collections::BTreeMap<String, String>>>,
    fail: bool,
}

#[cfg(feature = "sql")]
impl ReceiptRecordingSink {
    fn new(fail: bool) -> Arc<Self> {
        Arc::new(ReceiptRecordingSink {
            keys: Arc::new(ravel_maintain::ReceiptKeys::derive(&[1; 32])),
            events: Mutex::new(Vec::new()),
            fail,
        })
    }

    fn only_event(&self) -> std::collections::BTreeMap<String, String> {
        let mut events = self.events.lock().expect("lock");
        assert_eq!(events.len(), 1);
        events.remove(0)
    }
}

#[cfg(feature = "sql")]
#[async_trait::async_trait]
impl QueryAuditSink for ReceiptRecordingSink {
    async fn submit(&self, event: AuditEvent) -> Result<(), MaintainError> {
        let attrs = event
            .attrs
            .into_iter()
            .map(|(key, value)| match value {
                ravel_logseg::AttrValue::Str(text) => (key, text),
                other => panic!("{key} is not a string: {other:?}"),
            })
            .collect();
        self.events.lock().expect("lock").push(attrs);
        if self.fail {
            return Err(MaintainError::Write("audit pipeline stopped".to_string()));
        }
        Ok(())
    }

    fn receipt_keys(&self) -> Option<Arc<ravel_maintain::ReceiptKeys>> {
        Some(Arc::clone(&self.keys))
    }
}

/// The event a failed submission refuses the answer over is the one carrying
/// the finished receipt, and the refusal and the usage record are those of any
/// other failed submission.
#[cfg(feature = "sql")]
#[tokio::test]
async fn a_submission_that_fails_with_a_receipt_refuses_the_answer() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_up_segment(store.as_ref()).await;
    let run = async |sink: Arc<dyn QueryAuditSink>| {
        let h = harness(
            Arc::clone(&store),
            QueryConcurrencyLimit::Unlimited,
            sink,
            None,
        );
        let request = sql_request("SELECT value FROM samples");
        let err = err_of(h.service.sql_execute(h.tenant_hash, &request).await);
        let usage = h.usage.records().len();
        (err.kind, err.status, err.message, usage)
    };
    let sink = ReceiptRecordingSink::new(true);
    let with_receipt = run(sink.clone()).await;
    assert_eq!(with_receipt.0, ServiceErrorKind::Unavailable);
    assert_eq!(with_receipt, run(Arc::new(FailingAuditSink)).await);

    let event = sink.only_event();
    assert_eq!(event["query.receipt.version"], "1");
    assert_eq!(event["query.objects.count"], "1");
    assert_eq!(event["query.result.state"], "complete");
}

/// A row cap hands the service one row past the cap. The digest covers the
/// rows the caller is shown and the record says the result was cut.
#[cfg(feature = "sql")]
#[tokio::test]
async fn a_capped_result_is_digested_up_to_the_cap() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_up_segment(store.as_ref()).await;
    let twice = "SELECT value FROM samples UNION ALL SELECT value FROM samples";
    let record = async |sql: &str, max_rows| {
        let sink = ReceiptRecordingSink::new(false);
        let h = harness(
            Arc::clone(&store),
            QueryConcurrencyLimit::Unlimited,
            sink.clone(),
            None,
        );
        let request = ravel_sql::SqlRequest {
            max_rows,
            budgets: Some(ravel_query::RequestBudgets {
                max_bytes_scanned: Some(ravel_query::ByteLimit::Unlimited),
                max_store_requests: None,
                max_segments: Some(3),
            }),
            ..sql_request(sql)
        };
        h.service
            .sql_execute(h.tenant_hash, &request)
            .await
            .expect("the statement runs");
        sink.only_event()
    };
    let one = record("SELECT value FROM samples", None).await;
    let both = record(twice, None).await;
    let capped = record(twice, Some(1)).await;

    assert_eq!(capped["query.result.state"], "truncated");
    assert_eq!(capped["query.result.rows"], "1");
    assert_eq!(capped["query.result.unstable"], "unordered_limit");
    assert_eq!(capped["query.result.digest"], one["query.result.digest"]);
    assert_eq!(both["query.result.state"], "complete");
    assert_eq!(both["query.result.rows"], "2");
    assert!(!both.contains_key("query.result.unstable"));
    assert_ne!(both["query.result.digest"], one["query.result.digest"]);

    // What the caller asked for, and what the configured ceilings made of it.
    assert_eq!(one["query.budgets.requested"], "bytes=unlimited,segments=3");
    assert_eq!(
        one["query.budgets.enforced"],
        format!("bytes={},requests=4096,segments=3", 64 << 20)
    );
}

/// The object set an audit record names is the one a paging cursor over the
/// same statement pins, so a record can be matched to a cursor. The executor
/// hands both the same sorted set, so the two constructions are also compared
/// over the keys as published, out of order and with one repeated.
#[cfg(feature = "mcp")]
#[tokio::test]
async fn the_audit_object_set_digest_equals_the_mcp_cursor_pin() {
    use ravel_mcp::budget::{McpBudgetConfig, McpRequestBudgets};
    use ravel_mcp::service::QueryBackend as _;

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let mut published = Vec::new();
    for (shard, seq) in [(1, 1), (0, 3), (0, 2)] {
        published.push(publish_up_segment_as(store.as_ref(), shard, seq).await);
    }
    let sink = ReceiptRecordingSink::new(false);
    let catalog = Catalog::new(
        Arc::clone(&store),
        CatalogConfig {
            shard_count: 2,
            ..CatalogConfig::default()
        },
    )
    .expect("catalog");
    let h = harness_over_catalog(
        catalog,
        store,
        QueryConcurrencyLimit::Unlimited,
        sink.clone(),
        None,
        Duration::from_secs(30),
    );
    let budgets =
        McpRequestBudgets::default().clamp(&sql_config().engine, &McpBudgetConfig::default());
    let backend = crate::mcp::ServiceBackend::new(h.service.clone(), budgets);
    // Two scans of the table, so its objects are named twice.
    let sql = "SELECT value FROM samples UNION ALL SELECT value FROM samples";
    let draft = backend
        .sql_execute(h.tenant_hash, &sql_request(sql), NOW_NS, &[])
        .await
        .expect("the adapter executes");
    let pin = draft.segment_set_digest.expect("the draft pins a set");
    let event = sink.only_event();
    assert_eq!(event["query.objects.count"], "3");
    assert_eq!(event["query.objects.digest"], hex::encode(pin));
    published.push(published[0].clone());
    assert!(!published.is_sorted(), "{published:?}");
    let keys = || published.iter().map(String::as_str);
    assert_eq!(ravel_maintain::receipt::object_set_digest(keys()), pin);
    assert_eq!(ravel_mcp::cursor::segment_set_digest(keys()), pin);
}

/// Every failure class an MCP envelope can carry once its statement ran has an
/// outcome that is not `ok`: a cap or a cursor refused the finished result, a
/// deadline is a timeout, and any other class is an error. The status of every
/// one is `error`, because the caller got a failure. No tool answers a
/// cap with a failure today (it cuts rows), so this is the one test that
/// reaches `row_cap`.
///
/// FLIP: dropping `answer_failed` from `submit_held_audit`
/// (`src/mcp/service_impl.rs`) leaves every row `ok` with no code; mapping
/// every class to one refusal fails the error rows.
#[cfg(feature = "mcp")]
#[tokio::test]
async fn an_envelope_failure_after_the_run_is_recorded_as_its_outcome() {
    use ravel_mcp::budget::{McpBudgetConfig, McpRequestBudgets};
    use ravel_mcp::envelope::{Envelope, Failure, FailureClass};
    use ravel_mcp::service::QueryBackend as _;

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_up_segment(store.as_ref()).await;
    let budgets =
        McpRequestBudgets::default().clamp(&sql_config().engine, &McpBudgetConfig::default());
    let refused = |code| ("refused", Some(code));
    let error = ("error", None);
    for (class, (outcome, refusal)) in [
        (FailureClass::BudgetExceeded, refused("row_cap")),
        (
            FailureClass::BudgetEstimateExceedsCeiling,
            refused("row_cap"),
        ),
        (FailureClass::CursorExpired, refused("cursor_pin")),
        (FailureClass::CursorInvalid, refused("cursor_pin")),
        (FailureClass::Deadline, ("timeout", None)),
        (FailureClass::Unauthorized, error),
        (FailureClass::InvalidArgument, error),
        (FailureClass::MissingArgument, error),
        (FailureClass::Validation, error),
        (FailureClass::Unsupported, error),
        (FailureClass::Unavailable, error),
        (FailureClass::SnapshotInvalidated, error),
        (FailureClass::Internal, error),
    ] {
        let sink = ReceiptRecordingSink::new(false);
        let h = harness(
            Arc::clone(&store),
            QueryConcurrencyLimit::Unlimited,
            sink.clone(),
            None,
        );
        let backend =
            crate::mcp::ServiceBackend::new(h.service.clone(), budgets).holding_sql_audit();
        let request = sql_request("SELECT value FROM samples");
        backend
            .sql_execute(h.tenant_hash, &request, NOW_NS, &[])
            .await
            .expect("the statement runs");
        let failed = Envelope {
            failure: Some(Failure {
                class,
                message: "refused".to_string(),
                counter: None,
            }),
            ..Envelope::default()
        };
        backend.submit_held_audit(failed).await;

        let event = sink.only_event();
        let attr = |name: &str| event.get(name).map(String::as_str);
        assert_eq!(attr("query.outcome"), Some(outcome), "{class:?}");
        assert_eq!(attr("query.refusal"), refusal, "{class:?}");
        assert_eq!(attr("query.status"), Some("error"), "{class:?}");
        assert_eq!(attr("query.result.rows"), Some("0"), "{class:?}");
        let unknown = attr("query.receipt.unknown").expect("unknown fields");
        assert!(!unknown.contains("refusal"), "{class:?}: {unknown}");
    }
}
