//! The one query service layer every query transport in this process calls
//! (ADR-1374 decision 3).
//!
//! A query surface used to be one handler that did everything: resolve the
//! tenant, take an admission permit, clamp the deadline, run the engine,
//! record the cost, audit the read, gate partial coverage, redact the error.
//! Five surfaces meant five copies, and they had drifted: two of them took no
//! admission permit, one recorded no cost, and only one recorded cost when the
//! client disconnected mid-query.
//!
//! [`QueryService`] is where those controls now live, exactly once. A
//! transport parses its request, authenticates it with [`authenticate`], calls
//! one operation here, and encodes the outcome. The controls themselves are
//! [`ravel_query::http::QueryControls`], shared with the Prometheus-shaped
//! operations that must live in `ravel-query` (a crate that cannot depend on
//! this one), so there is one implementation and not two.
//!
//! Every operation runs the same seven steps in the same order:
//!
//! 1. acquire an admission permit from the fleet-global controller, before any
//!    resolve or GET;
//! 2. clamp the wall deadline and the request budgets against the server
//!    ceilings, lowering only;
//! 3. run the engine call;
//! 4. finalize usage through a drop guard on every exit path, the dropped one
//!    included;
//! 5. submit the audit event and await its durability;
//! 6. apply the partial-coverage consent gate, which analytics decides before
//!    step 5 so that its record says `error` for a refusal;
//! 7. map the failure through the existing redaction.
//!
//! Step 4 precedes every way an operation can turn into an error, so an audit
//! failure, a partial refusal, an evaluation failure, and a deadline all leave
//! a usage record of what the query spent before it failed. A cancellation
//! (the caller's future dropped) never reaches step 5: it produces no result,
//! and its usage record is its only trace. Nothing here spawns, so dropping
//! the transport's future cancels the engine call itself.
//!
//! Authentication is deliberately not one of the steps: it is a transport
//! concern, it runs before step 1, and it takes no permit. [`authenticate`] is
//! the one function every transport calls for it, so an anonymous caller
//! cannot consume a permit from the fleet-global concurrency ceiling.
//!
//! The second caller of this layer is the MCP adapter (issue #1381). The HTTP
//! transports are the first, and the unchanged end-to-end suites over them are
//! the reachability proof that every existing query route runs through here.

#[cfg(feature = "sql")]
pub mod describe;
pub mod error;
mod exemplar_budget;
pub(crate) mod receipt;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::HeaderMap;
use ravel_ingest::Clock;
#[cfg(feature = "sql")]
use ravel_maintain::QueryReceipt;
#[cfg(feature = "esql")]
use ravel_maintain::receipt::WindowBasis;
use ravel_maintain::receipt::{BudgetFigures, ReceiptOutcome, Refusal};
use ravel_maintain::{AuditSubject, QueryAuditSink, QueryStatus};
use ravel_object_store::ObjectStoreBackend;
use ravel_promql::{Annotations, Value};
use ravel_query::http::service as core;
use ravel_query::http::{
    InstantOutcome, InstantRequest, LabelValuesOutcome, LabelsOutcome, LiveUsage, MetadataOutcome,
    MetadataRequest, QueryControls, QueryUsageSink, RangeOutcome, RangeRequest, TenantResolver,
    UsageStatus,
};
use ravel_query::{
    Coverage, EffectiveBudgets, QueryAdmissionController, QueryEngine, QueryStats, RequestBudgets,
};
use ravel_tenant_resolve::Principal;
use ravel_types::accounting::{
    CostEstimate, QueryAccounting, QueryAccountingSnapshot, QueryCostRecorder,
};
use ravel_types::{CommitToken, TenantHash};
use tracing::Instrument;

use crate::metrics::{QueryAccountingMetrics, QueryOutcomeStatus};

pub use error::{ApiError, ServiceError, ServiceErrorKind};

/// Resolve the caller's credentials to a tenant. The one authentication step
/// every query transport runs, before it asks the service for anything.
///
/// It is outside every operation below (they take an already-authenticated
/// [`TenantHash`]) and it takes no admission permit, so an anonymous request
/// cannot consume one from the fleet-global concurrency ceiling.
pub fn authenticate(
    resolver: &dyn TenantResolver,
    headers: &HeaderMap,
) -> Result<TenantHash, ServiceError> {
    resolver
        .resolve(headers)
        .map(|tenant| tenant.hash())
        .map_err(|_| ServiceError::unauthorized())
}

/// [`authenticate`] for a transport that also needs the caller's capabilities:
/// the full [`Principal`] (tenant plus the `ddl` capability). A failed
/// resolution maps to 401 exactly as [`authenticate`] maps it, and likewise
/// takes no admission permit.
pub fn authenticate_principal(
    resolver: &dyn TenantResolver,
    headers: &HeaderMap,
) -> Result<Principal, ServiceError> {
    resolver
        .resolve_principal(headers)
        .map_err(|_| ServiceError::unauthorized())
}

/// A shared, cloneable view of the [`QueryAccounting`] handles a running query
/// is spending through.
///
/// The drop path of a cancelled query has no outcome to read counters from, so
/// it reads them here instead: a query that fetched objects for two minutes and
/// was then abandoned records what it actually spent, not zeros. The mirror of
/// `ravel_query::LiveQueryAccounting` for the surfaces that do not go through
/// the query engine or `ravel-sql` (`ravel-sql` is behind the `sql` feature,
/// and its type is not reachable from a default build).
///
/// The view is ADDITIVE: it keeps every handle installed during the request
/// and [`LiveUsage::snapshot`] sums them. An exemplars read that re-resolves
/// after a snapshot invalidation spends through one handle per attempt, and a
/// cancelled request owes both. Each attempt installs a handle it just built,
/// exactly once, so no counter block is summed twice.
#[derive(Clone, Default)]
pub struct LiveCost(Arc<Mutex<Vec<QueryAccounting>>>);

impl LiveCost {
    /// A live view whose counters are all zero until an attempt installs its
    /// handle.
    pub fn new() -> Self {
        LiveCost::default()
    }

    /// Add `accounting` (the attempt about to run) to this view. Clones the
    /// handle, so the two share one atomic counter block and every increment
    /// the attempt makes is visible through [`LiveUsage::snapshot`].
    pub fn install(&self, accounting: &QueryAccounting) {
        self.lock().push(accounting.clone());
    }

    /// Lock the inner slot, recovering a poisoned guard. The slot holds
    /// cheap-to-clone handles and no torn state, so recovering is strictly
    /// better than failing every later snapshot.
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<QueryAccounting>> {
        match self.0.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

impl LiveUsage for LiveCost {
    fn snapshot(&self) -> QueryAccountingSnapshot {
        self.lock()
            .iter()
            .fold(QueryAccountingSnapshot::default(), |total, accounting| {
                total.saturating_add(&accounting.snapshot())
            })
    }
}

/// The `/metrics` outcome aggregator, as the service layer's usage sink. This
/// is the seam that makes the drop-guard record land in the same
/// `ravel_query_outcome_*` family `/api/v1/sql` has always folded into, for
/// every surface rather than one.
impl QueryUsageSink for QueryAccountingMetrics {
    fn record_usage(
        &self,
        tenant_hash: TenantHash,
        status: UsageStatus,
        accounting: &QueryAccountingSnapshot,
        estimate: &CostEstimate,
    ) {
        self.record_outcome(tenant_hash, outcome_status(status), accounting, estimate);
    }
}

fn outcome_status(status: UsageStatus) -> QueryOutcomeStatus {
    match status {
        UsageStatus::Success => QueryOutcomeStatus::Success,
        UsageStatus::Error => QueryOutcomeStatus::Error,
        UsageStatus::Timeout => QueryOutcomeStatus::Timeout,
        UsageStatus::Canceled => QueryOutcomeStatus::Canceled,
    }
}

/// The default `/metrics` aggregator for a surface state built without one:
/// an empty per-tenant allowlist, so every tenant folds into the `other`
/// bucket and nothing allocates a row of its own.
pub fn default_query_accounting() -> Arc<QueryAccountingMetrics> {
    Arc::new(QueryAccountingMetrics::new(HashSet::new()))
}

/// One analytics evaluation, already parsed and authenticated. The op itself
/// is not here: the service runs the range evaluation the analytic is applied
/// to, and applying it is the transport's encoding step.
#[derive(Debug, Clone)]
pub struct AnalyticsRequest {
    pub query: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
    pub min_tokens: Vec<CommitToken>,
    pub deadline: Duration,
    pub allow_partial: bool,
}

/// The matrix an analytics call will be applied to, with its coverage already
/// consented to and its cost already recorded.
pub struct AnalyticsOutcome {
    pub value: Value,
    pub stats: QueryStats,
    pub partial: bool,
    /// The evaluator's warnings, then the federation fan-out's, in the order
    /// and with the deduplication of `/api/v1/query_range`.
    /// `stats.warnings` keeps the federation ones alone: [`Coverage`] and the
    /// audit record count skipped clusters from it.
    pub warnings: Vec<String>,
    /// The evaluator's infos.
    pub infos: Vec<String>,
    /// Per-slice fragment observability for a distributed run (ADR-0071
    /// `stats.fragments[]`), empty for a run the cost gate did not fan out.
    pub fragments: Vec<crate::distrib::FragmentStatEntry>,
}

/// One exemplar query, already parsed and authenticated.
#[derive(Debug, Clone)]
pub struct ExemplarsRequest {
    pub query: String,
    pub start_ns: i64,
    pub end_ns: i64,
    pub min_tokens: Vec<CommitToken>,
    pub deadline: Duration,
}

/// The exemplars a query matched, with its cost already recorded.
pub struct ExemplarsOutcome {
    pub series: Vec<crate::exemplars::ExemplarSeriesJson>,
    pub stats: crate::exemplars::QueryStatsJson,
}

/// The query service layer: one value holding the shared controls plus the
/// state of every query surface this process serves.
///
/// Cheap to clone (every field is an `Arc` or a clone-by-`Arc` state), so a
/// transport that holds its own surface state can build the façade per request
/// rather than threading a second handle through its router state.
///
/// An operation whose surface is not configured returns
/// [`ServiceErrorKind::Unsupported`]: a `Mode::Ingest` server genuinely serves
/// no query surface, and that is a typed refusal rather than a panic.
#[derive(Clone)]
pub struct QueryService {
    tenant_resolver: Arc<dyn TenantResolver>,
    controls: QueryControls,
    clock: Arc<dyn Clock>,
    engine: Option<Arc<QueryEngine>>,
    analytics: Option<crate::analytics::AnalyticsState>,
    exemplars: Option<crate::exemplars::ExemplarsState>,
    #[cfg(feature = "sql")]
    sql: Option<crate::sql::SqlState>,
    #[cfg(feature = "sql")]
    describe: Option<describe::DescribeState>,
    /// The authenticated caller's subject, written to every audit record this
    /// service submits (ADR-3541). Set per request by
    /// [`Self::with_audit_subject`]; `None` writes no subject attributes.
    audit_subject: Option<AuditSubject>,
}

impl QueryService {
    /// The service with the shared controls and no surface configured. Each
    /// `with_*` below attaches one; a surface's own state carries the pieces
    /// its engine call needs, and the controls are shared across all of them.
    pub fn new(
        tenant_resolver: Arc<dyn TenantResolver>,
        clock: Arc<dyn Clock>,
        admission: Arc<QueryAdmissionController>,
        cost_recorder: Arc<dyn QueryCostRecorder>,
        usage_sink: Arc<dyn QueryUsageSink>,
        audit_sink: Arc<dyn QueryAuditSink>,
    ) -> Self {
        QueryService {
            tenant_resolver,
            controls: QueryControls {
                admission,
                cost_recorder,
                usage_sink,
                audit_sink,
                requested_budgets: None,
            },
            clock,
            engine: None,
            analytics: None,
            exemplars: None,
            #[cfg(feature = "sql")]
            sql: None,
            #[cfg(feature = "sql")]
            describe: None,
            audit_subject: None,
        }
    }

    /// The service built from one process-global `/metrics` aggregator, which
    /// is both the completed-query cost recorder and the every-exit usage
    /// sink.
    pub fn with_metrics(
        tenant_resolver: Arc<dyn TenantResolver>,
        clock: Arc<dyn Clock>,
        admission: Arc<QueryAdmissionController>,
        query_accounting: Arc<QueryAccountingMetrics>,
        audit_sink: Arc<dyn QueryAuditSink>,
    ) -> Self {
        QueryService::new(
            tenant_resolver,
            clock,
            admission,
            Arc::clone(&query_accounting) as Arc<dyn QueryCostRecorder>,
            query_accounting as Arc<dyn QueryUsageSink>,
            audit_sink,
        )
    }

    pub fn with_engine(mut self, engine: Arc<QueryEngine>) -> Self {
        self.engine = Some(engine);
        self
    }

    pub fn with_analytics(mut self, state: crate::analytics::AnalyticsState) -> Self {
        self.analytics = Some(state);
        self
    }

    pub fn with_exemplars(mut self, state: crate::exemplars::ExemplarsState) -> Self {
        self.exemplars = Some(state);
        self
    }

    #[cfg(feature = "sql")]
    pub fn with_sql(mut self, state: crate::sql::SqlState) -> Self {
        self.sql = Some(state);
        self
    }

    /// The tenant resolver a transport authenticates against before it calls
    /// any operation here.
    pub fn tenant_resolver(&self) -> &dyn TenantResolver {
        self.tenant_resolver.as_ref()
    }

    /// Resolve the caller's credentials, the transport's step before step 1.
    pub fn authenticate(&self, headers: &HeaderMap) -> Result<TenantHash, ServiceError> {
        authenticate(self.tenant_resolver.as_ref(), headers)
    }

    /// [`Self::authenticate`], returning the full [`Principal`] so the caller
    /// can hand its subject to [`Self::with_audit_subject`].
    pub fn authenticate_principal(&self, headers: &HeaderMap) -> Result<Principal, ServiceError> {
        authenticate_principal(self.tenant_resolver.as_ref(), headers)
    }

    /// This service, writing `subject` to the audit record of every operation
    /// it runs. A transport calls it once per request with
    /// `ravel_query::http::audit_subject` of the principal it authenticated.
    pub fn with_audit_subject(mut self, subject: Option<AuditSubject>) -> Self {
        self.audit_subject = subject;
        self
    }

    /// This service, stamping `call` on every audit record it submits: its
    /// language replaces the engine's (which moves to
    /// `query.engine_language`), its id goes on as `query.id`, and its text,
    /// when set, replaces the engine's. A transport that names the call
    /// rather than the engine (MCP, ADR-1374 decision 3 item 6) sets it once
    /// per service it builds; every other caller leaves the engine's own
    /// language on the record.
    pub fn with_audit_call(mut self, call: ravel_maintain::AuditCall) -> Self {
        self.controls.audit_sink = Arc::new(ravel_maintain::AuditCallSink::new(
            self.controls.audit_sink,
            call,
        ));
        self
    }

    /// This service, recording `budgets` as what the caller asked for on every
    /// receipt that has budgets ([`QueryControls::requested_budgets`]). A
    /// transport that clamps before it builds its request sets it, with every
    /// field `None` for a caller that named no budget. It changes the record
    /// only: a statement still runs under its own request's budgets.
    #[cfg(feature = "mcp")]
    pub(crate) fn with_requested_budgets(mut self, budgets: ravel_query::RequestBudgets) -> Self {
        self.controls.requested_budgets = Some(budgets);
        self
    }

    /// This service, recording usage through `sink` in place of the process's.
    /// The MCP adapter sets one that forwards to the process's and keeps the
    /// last read's spend, which a failed read's error does not carry.
    #[cfg(feature = "mcp")]
    pub(crate) fn with_usage_sink(mut self, sink: Arc<dyn QueryUsageSink>) -> Self {
        self.controls.usage_sink = sink;
        self
    }

    /// The subject [`Self::with_audit_subject`] set, for a transport that
    /// submits its own audit events through [`Self::controls`].
    pub fn audit_subject(&self) -> Option<&AuditSubject> {
        self.audit_subject.as_ref()
    }

    /// The service clock's current reading.
    pub fn now_ns(&self) -> i64 {
        self.clock.now_ns()
    }

    /// The shared controls, for a surface that runs its own engine call and
    /// needs the same seven steps around it.
    pub fn controls(&self) -> &QueryControls {
        &self.controls
    }

    fn engine(&self) -> Result<&QueryEngine, ServiceError> {
        match &self.engine {
            Some(engine) => Ok(engine.as_ref()),
            None => Err(ServiceError::unsupported_surface("PromQL")),
        }
    }

    /// `/api/v1/query`.
    pub async fn promql_instant(
        &self,
        tenant_hash: TenantHash,
        request: &InstantRequest,
    ) -> Result<InstantOutcome, ServiceError> {
        let engine = self.engine()?;
        Ok(core::promql_instant(
            &self.controls,
            engine,
            tenant_hash,
            self.audit_subject.as_ref(),
            request,
        )
        .await?)
    }

    /// `/api/v1/query_range`.
    pub async fn promql_range(
        &self,
        tenant_hash: TenantHash,
        request: &RangeRequest,
    ) -> Result<RangeOutcome, ServiceError> {
        let engine = self.engine()?;
        Ok(core::promql_range(
            &self.controls,
            engine,
            tenant_hash,
            self.audit_subject.as_ref(),
            request,
        )
        .await?)
    }

    /// `/api/v1/labels`.
    pub async fn labels(
        &self,
        tenant_hash: TenantHash,
        request: &MetadataRequest,
    ) -> Result<LabelsOutcome, ServiceError> {
        let engine = self.engine()?;
        Ok(core::labels(
            &self.controls,
            engine,
            tenant_hash,
            self.audit_subject.as_ref(),
            request,
        )
        .await?)
    }

    /// `/api/v1/label/{name}/values`.
    pub async fn label_values(
        &self,
        tenant_hash: TenantHash,
        request: &MetadataRequest,
        name: &str,
        include_log_metric_names: bool,
    ) -> Result<LabelValuesOutcome, ServiceError> {
        let engine = self.engine()?;
        Ok(core::label_values(
            &self.controls,
            engine,
            tenant_hash,
            self.audit_subject.as_ref(),
            request,
            name,
            include_log_metric_names,
        )
        .await?)
    }

    /// `/api/v1/series`.
    pub async fn series(
        &self,
        tenant_hash: TenantHash,
        request: &MetadataRequest,
    ) -> Result<MetadataOutcome, ServiceError> {
        let engine = self.engine()?;
        Ok(core::series(
            &self.controls,
            engine,
            tenant_hash,
            self.audit_subject.as_ref(),
            request,
        )
        .await?)
    }

    /// `/api/v1/analytics`: the range evaluation an analytic is applied to,
    /// under the same seven steps as every other operation.
    ///
    /// The evaluation itself is `range_with_stats_annotated`, without the
    /// per-request budgets `/api/v1/query_range` can take, because this surface
    /// exposes no per-request budget knob: step 2 clamps the wall deadline and
    /// the engine's configured ceilings alone govern the rest.
    pub async fn analytics(
        &self,
        tenant_hash: TenantHash,
        request: &AnalyticsRequest,
    ) -> Result<AnalyticsOutcome, ServiceError> {
        let state = self
            .analytics
            .as_ref()
            .ok_or_else(|| ServiceError::unsupported_surface("analytics"))?;

        let _permit = self.controls.admit()?;
        let deadline = self
            .controls
            .clamp_deadline(request.deadline, state.engine.config().deadline);
        let now_ns = self.clock.now_ns();
        let live = ravel_query::LiveQueryAccounting::new();
        let guard = self
            .controls
            .usage_guard(tenant_hash, Arc::new(live.clone()));
        let engine = state.engine.with_live_usage(&live);

        // Per-slice fragment observability (ADR-0071 `stats.fragments[]`). The
        // sink is installed in task-local storage so every distributed slice
        // the engine dispatches records into it, which requires wrapping the
        // engine call itself rather than the transport around it.
        let fragment_sink = crate::distrib::FragmentStatsSink::new();
        let span = query_span("analytics_query", tenant_hash);
        let eval = crate::distrib::with_fragment_stats(
            fragment_sink.clone(),
            engine
                .range_with_stats_annotated(
                    tenant_hash,
                    &request.query,
                    request.start_ms,
                    request.end_ms,
                    request.step_ms,
                    &request.min_tokens,
                    now_ns,
                    deadline,
                )
                .instrument(span.clone()),
        )
        .await
        .map_err(ServiceError::from_query);

        let status = finish_usage(
            guard,
            &eval,
            |(_, _, stats): &(Value, Annotations, QueryStats)| (stats.accounting, stats.estimate),
        );

        let run = receipt::Run::over_request(
            self.controls.requested_budgets.as_ref(),
            receipt::enforced(&EffectiveBudgets::from_ceiling(state.engine.config())),
        );
        // The gate is decided before the record, so the record says what the
        // caller received (ADR-5479 decision 7), and takes effect after it.
        let gated = match &eval {
            Ok((_, _, stats)) => self
                .controls
                .gate_partial(&Coverage::from_stats(stats), request.allow_partial),
            Err(_) => Ok(()),
        };
        let status = if gated.is_err() {
            QueryStatus::Error
        } else {
            status
        };
        let receipt = match (&eval, &gated) {
            (Err(err), _) => run.without_result(
                err.receipt_outcome(),
                Some(receipt::figures(&live.snapshot())),
            ),
            (Ok((_, _, stats)), Ok(())) => {
                run.evaluated(ReceiptOutcome::Ok, stats, &live.phase_snapshot())
            }
            (Ok((_, _, stats)), Err(_)) => run.evaluated(
                ReceiptOutcome::Refused(Some(Refusal::PartialCoverage)),
                stats,
                &live.phase_snapshot(),
            ),
        };

        self.controls
            .audit_with_receipt(
                tenant_hash,
                now_ns,
                &request.query,
                "analytics",
                (ms_to_ns(request.start_ms), ms_to_ns(request.end_ms)),
                status,
                self.audit_subject.as_ref(),
                &receipt,
            )
            .await?;
        let (value, annotations, stats) = eval?;
        gated?;

        let coverage = Coverage::from_stats(&stats);
        let (warnings, infos) = merge_annotations(annotations, &stats);
        record_span_cost(&span, &stats.accounting);
        self.controls
            .record_cost(tenant_hash, &stats.accounting, &stats.estimate);
        Ok(AnalyticsOutcome {
            value,
            partial: coverage.is_partial(),
            stats,
            warnings,
            infos,
            fragments: fragment_sink.take(),
        })
    }

    /// `/api/v1/query_exemplars`.
    ///
    /// This surface reports no [`CostEstimate`] (an estimate is only ever
    /// computed from a real resolved snapshot, and this path resolves without
    /// one), so its usage and cost records carry the zero estimate and the
    /// counters the read actually issued.
    pub async fn exemplars(
        &self,
        tenant_hash: TenantHash,
        request: &ExemplarsRequest,
    ) -> Result<ExemplarsOutcome, ServiceError> {
        self.exemplars_run(tenant_hash, request, None).await
    }

    /// [`Self::exemplars`] under `budgets`, clamped to the engine's limits.
    /// The segment count is checked once, before the first segment is
    /// fetched, as every query surface checks it. Requests and bytes are
    /// checked before each segment fetch, and again when the read ends.
    #[cfg(feature = "mcp")]
    pub(crate) async fn exemplars_within(
        &self,
        tenant_hash: TenantHash,
        request: &ExemplarsRequest,
        budgets: &EffectiveBudgets,
    ) -> Result<ExemplarsOutcome, ServiceError> {
        self.exemplars_run(tenant_hash, request, Some(budgets))
            .await
    }

    /// The cap on the exemplars one read may match, when this process serves
    /// exemplars.
    #[cfg(feature = "mcp")]
    pub(crate) fn max_exemplars(&self) -> Option<usize> {
        self.exemplars.as_ref().map(|state| state.max_exemplars)
    }

    async fn exemplars_run(
        &self,
        tenant_hash: TenantHash,
        request: &ExemplarsRequest,
        budgets: Option<&EffectiveBudgets>,
    ) -> Result<ExemplarsOutcome, ServiceError> {
        let state = self
            .exemplars
            .as_ref()
            .ok_or_else(|| ServiceError::unsupported_surface("exemplars"))?;

        let _permit = self.controls.admit()?;
        let deadline = self
            .controls
            .clamp_deadline(request.deadline, state.deadline);
        let now_ns = self.clock.now_ns();

        // The live handle each read attempt installs its own accounting into,
        // so a cancelled, timed-out or failed exemplar query records the
        // requests and bytes every attempt issued rather than zeros. A
        // completed one records the attempt that produced its result, as
        // `stats` reports it, the same split PromQL and SQL make.
        let live = LiveCost::new();
        let mut state = state.clone();
        let store = budgets.map(|budgets| {
            let budgets = RequestBudgets {
                max_bytes_scanned: Some(budgets.max_bytes_scanned),
                max_store_requests: Some(budgets.max_store_requests),
                max_segments: Some(budgets.max_segments),
            }
            .clamp(&state.engine_config);
            state.engine_config = budgets.applied_to(&state.engine_config);
            let store = Arc::new(exemplar_budget::BudgetedStore::new(
                Arc::clone(&state.store),
                live.clone(),
                budgets,
            ));
            state.store = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
            store
        });
        let spent: Arc<dyn LiveUsage> = match &store {
            Some(store) => Arc::clone(store) as Arc<dyn LiveUsage>,
            None => Arc::new(live.clone()),
        };
        let guard = self.controls.usage_guard(tenant_hash, Arc::clone(&spent));

        let collected = crate::exemplars::collect_within_deadline(
            &state,
            tenant_hash,
            request,
            deadline,
            &live,
        )
        .await;
        let collected = match &store {
            Some(store) => store.settle(collected),
            None => collected,
        };

        let status = finish_usage(guard, &collected, |(_, stats)| {
            (stats.spend(), core::zero_estimate())
        });

        let ceilings = receipt::enforced(&EffectiveBudgets::from_ceiling(&state.engine_config));
        let run = receipt::Run::over_request(
            self.controls.requested_budgets.as_ref(),
            BudgetFigures {
                // Without budgets of its own, an exemplar read never checks
                // the scanned-bytes budget.
                bytes: ceilings.bytes.filter(|_| budgets.is_some()),
                ..ceilings
            },
        );
        let receipt = match &collected {
            Ok(_) => run.answered(&spent.snapshot()),
            Err(err) => run.without_result(
                err.receipt_outcome(),
                Some(receipt::figures(&spent.snapshot())),
            ),
        };

        self.controls
            .audit_with_receipt(
                tenant_hash,
                now_ns,
                &request.query,
                "exemplars",
                (request.start_ns, request.end_ns),
                status,
                self.audit_subject.as_ref(),
                &receipt,
            )
            .await?;
        let (series, stats) = collected?;

        self.controls
            .record_cost(tenant_hash, &stats.spend(), &core::zero_estimate());
        Ok(ExemplarsOutcome { series, stats })
    }

    /// Step 2 for the SQL surface: the request as it will actually run, with
    /// its wall deadline lowered to `SqlState::max_deadline` and its budgets
    /// lowered to the executor's configured ceilings.
    ///
    /// The HTTP transport clamps the deadline too, and the executor re-clamps
    /// the budgets through `RequestBudgets::clamp`, which is idempotent. Both
    /// stay. What the layer owes is that the clamp holds for every caller of
    /// the operation, not only for the ones that happen to clamp first: the
    /// MCP adapter (issue #1381) builds a `SqlRequest` directly, and an
    /// operation whose only clamp lives in one of its transports has no clamp
    /// at all from the others.
    ///
    /// A request that named no budgets keeps naming none. `None` is the
    /// executor's documented per-request fast path, and filling it in with the
    /// configured ceilings takes that path away from every caller: the clamp
    /// exists to lower what a caller asked for, not to make every caller ask.
    #[cfg(feature = "sql")]
    pub(crate) fn clamped_sql_request(
        &self,
        state: &crate::sql::SqlState,
        request: &ravel_sql::SqlRequest,
    ) -> ravel_sql::SqlRequest {
        ravel_sql::SqlRequest {
            deadline: self
                .controls
                .clamp_deadline(request.deadline, state.max_deadline),
            budgets: request.budgets.as_ref().map(|budgets| {
                self.controls
                    .clamp_budgets(Some(budgets), &state.executor.config().engine)
            }),
            ..request.clone()
        }
    }

    /// `POST /api/v1/sql`: one read-only SQL statement.
    #[cfg(feature = "sql")]
    pub async fn sql_execute(
        &self,
        tenant_hash: TenantHash,
        request: &ravel_sql::SqlRequest,
    ) -> Result<ravel_sql::SqlOutcome, ServiceError> {
        self.sql_execute_timed(tenant_hash, request)
            .await
            .map(|timed| timed.outcome)
    }

    /// [`Self::sql_execute`], plus the wall time spent building the audit
    /// record and awaiting its submission, which the JSON response reports as `stats.timings.auditMs`.
    #[cfg(feature = "sql")]
    pub async fn sql_execute_timed(
        &self,
        tenant_hash: TenantHash,
        request: &ravel_sql::SqlRequest,
    ) -> Result<SqlExecution, ServiceError> {
        self.sql_execute_timed_with(
            tenant_hash,
            ravel_sql::SqlCapabilities::default(),
            request,
            None,
        )
        .await
    }

    /// [`Self::sql_execute_timed`] for a principal holding `capabilities`,
    /// which decide the functions its session registers (ADR-2993 decision 6:
    /// `ipcrypt` registers the IPCrypt functions). `aggregate_partitions` is
    /// the count a statement the aggregate partition rule raises plans at
    /// ([`ravel_sql::SqlExecutor::execute_accounted_aggregate`]); the HTTP SQL
    /// endpoint alone passes one, and `None` raises no statement.
    #[cfg(feature = "sql")]
    pub async fn sql_execute_timed_with(
        &self,
        tenant_hash: TenantHash,
        capabilities: ravel_sql::SqlCapabilities,
        request: &ravel_sql::SqlRequest,
        aggregate_partitions: Option<usize>,
    ) -> Result<SqlExecution, ServiceError> {
        self.sql_execute_resolved_at(
            tenant_hash,
            capabilities,
            request,
            request.now_ns,
            aggregate_partitions,
        )
        .await
    }

    /// [`Self::sql_execute`] with the catalog resolve at `resolve_at_ns`
    /// rather than `request.now_ns`, for a later page of a paged SQL result,
    /// which resolves at page one's instant
    /// ([`ravel_sql::SqlExecutor::execute_accounted_at`]). `request.now_ns` is
    /// the call's own clock: the declared-column and key-index lookups, the
    /// tenant's last-touch and the audit record's timestamp use it.
    #[cfg(feature = "sql")]
    pub async fn sql_execute_at(
        &self,
        tenant_hash: TenantHash,
        request: &ravel_sql::SqlRequest,
        resolve_at_ns: i64,
    ) -> Result<ravel_sql::SqlOutcome, ServiceError> {
        self.sql_execute_resolved_at(
            tenant_hash,
            ravel_sql::SqlCapabilities::default(),
            request,
            resolve_at_ns,
            None,
        )
        .await
        .map(|timed| timed.outcome)
    }

    /// The one body behind [`Self::sql_execute_timed_with`] and
    /// [`Self::sql_execute_at`].
    #[cfg(feature = "sql")]
    async fn sql_execute_resolved_at(
        &self,
        tenant_hash: TenantHash,
        capabilities: ravel_sql::SqlCapabilities,
        request: &ravel_sql::SqlRequest,
        resolve_at_ns: i64,
        aggregate_partitions: Option<usize>,
    ) -> Result<SqlExecution, ServiceError> {
        let (result, audit) = Box::pin(self.sql_run(
            tenant_hash,
            capabilities,
            request,
            resolve_at_ns,
            aggregate_partitions,
        ))
        .await?;
        let receipt_elapsed = audit.receipt_elapsed;
        let audit_started = std::time::Instant::now();
        audit.submit().await?;
        let audit_elapsed = receipt_elapsed + audit_started.elapsed();
        Ok(SqlExecution {
            outcome: result?,
            audit_elapsed,
        })
    }

    /// [`Self::sql_execute_at`] up to the audit submission, which the caller
    /// makes: for a transport that cuts the result down after the run and
    /// records that it did. The caller must submit the returned record, and
    /// must not release the outcome when that fails. `Err` is a statement that
    /// ended without an answer; its record is already submitted.
    #[cfg(feature = "mcp")]
    pub(crate) async fn sql_execute_unsubmitted(
        &self,
        tenant_hash: TenantHash,
        request: &ravel_sql::SqlRequest,
        resolve_at_ns: i64,
    ) -> Result<(ravel_sql::SqlOutcome, SqlAudit), ServiceError> {
        let (result, audit) = Box::pin(self.sql_run(
            tenant_hash,
            ravel_sql::SqlCapabilities::default(),
            request,
            resolve_at_ns,
            None,
        ))
        .await?;
        match result {
            Ok(outcome) => Ok((outcome, audit)),
            Err(err) => {
                audit.submit().await?;
                Err(err)
            }
        }
    }

    /// Run one statement and build its audit record. `Err` is a statement that
    /// never reached execution and has no record.
    ///
    /// Its callers box it: held inline, its state is copied through every poll
    /// frame above it, and an unoptimized MCP call then overflows a 2 MiB
    /// thread stack.
    #[cfg(feature = "sql")]
    async fn sql_run(
        &self,
        tenant_hash: TenantHash,
        capabilities: ravel_sql::SqlCapabilities,
        request: &ravel_sql::SqlRequest,
        resolve_at_ns: i64,
        aggregate_partitions: Option<usize>,
    ) -> Result<(Result<ravel_sql::SqlOutcome, ServiceError>, SqlAudit), ServiceError> {
        let state = self
            .sql
            .as_ref()
            .ok_or_else(|| ServiceError::unsupported_surface("SQL"))?;

        let permit = self.controls.admit()?;
        let requested_budgets = self.controls.requested_budgets.or(request.budgets);
        let clamped = self.clamped_sql_request(state, request);
        // Settled here as well as in the executor, so the audit record names the
        // window the statement read.
        let settled = state
            .executor
            .settle_window(tenant_hash, capabilities, &clamped)
            .await;
        let request = settled.as_ref();
        let live = ravel_sql::LiveAccounting::new();
        let guard = self
            .controls
            .usage_guard(tenant_hash, Arc::new(SqlLiveUsage(live.clone())));

        let span = query_span("sql_query", tenant_hash);
        let result = state
            .executor
            .execute_accounted_aggregate(
                tenant_hash,
                capabilities,
                request,
                resolve_at_ns,
                aggregate_partitions,
                &live,
            )
            .instrument(span.clone())
            .await
            .map_err(|err| ServiceError::from_sql(err, tenant_hash));

        let status = finish_usage(guard, &result, |outcome: &ravel_sql::SqlOutcome| {
            (outcome.accounting, outcome.estimate)
        });

        let receipt_started = std::time::Instant::now();
        let receipt = if self.controls.audit_sink.records() {
            let run = receipt::Run::over_request(
                requested_budgets.as_ref(),
                enforced_sql_budgets(state, request.budgets.as_ref()),
            );
            match &result {
                Ok(outcome) => {
                    let run = receipt::SqlRun::new(
                        run,
                        self.tenant_receipt_keys(tenant_hash),
                        request.max_rows,
                    );
                    Box::pin(run.finished(outcome)).await
                }
                Err(err) => run.without_result(
                    err.receipt_outcome(),
                    Some(receipt::figures(&live.snapshot())),
                ),
            }
        } else {
            QueryReceipt::default()
        };
        let audit = SqlAudit {
            service: self.clone(),
            tenant_hash,
            // The call's own clock, not `resolve_at_ns`: a later page runs
            // now, whatever instant its snapshot was resolved at.
            now_ns: request.now_ns,
            sql: request.sql.clone(),
            window: (request.window.start_ns, request.window.end_ns),
            status,
            receipt,
            receipt_elapsed: receipt_started.elapsed(),
            cost: result
                .as_ref()
                .ok()
                .map(|outcome| (outcome.accounting, outcome.estimate)),
            span,
            _permit: permit,
        };
        Ok((result, audit))
    }

    /// `tenant_hash`'s receipt keys, or `None` when the process holds none.
    #[cfg(feature = "sql")]
    fn tenant_receipt_keys(
        &self,
        tenant_hash: TenantHash,
    ) -> Option<ravel_maintain::receipt::TenantReceiptKeys> {
        self.controls
            .audit_sink
            .receipt_keys()
            .map(|keys| keys.for_tenant(&tenant_hash))
    }

    /// `POST /api/v1/esql`: one ES|QL statement over the `logs` table
    /// (ADR-2887), through the same steps as [`Self::sql_execute_timed`].
    ///
    /// The statement's structural guard and parse run first, before the
    /// admission permit: a statement that does not parse takes no permit,
    /// reads no catalog and no tenant configuration, and writes no audit or
    /// usage record, the same as a request body that is not JSON. Binding needs
    /// the tenant's declared log columns, which is a store read, so it runs
    /// after admission, inside the usage guard and the request's deadline,
    /// like the run itself: a stalled tenant-configuration read ends in the
    /// same timeout error a stalled SQL run does.
    ///
    /// The run's row cap is [`ravel_sql::esql::MAX_LIMIT`], whatever the
    /// request asked for.
    #[cfg(feature = "esql")]
    pub async fn esql_execute(
        &self,
        tenant_hash: TenantHash,
        query: &EsqlQuery,
    ) -> Result<EsqlExecution, ServiceError> {
        let state = self
            .sql
            .as_ref()
            .ok_or_else(|| ServiceError::unsupported_surface("ES|QL"))?;
        let limits = ravel_esql::Limits::default();
        let text = query.query.as_str();
        let parsed = ravel_esql::parse(text, &limits).map_err(|err| {
            ServiceError::from_esql(ravel_sql::esql::EsqlError::Parse(err), text, tenant_hash)
        })?;
        // `ROW` binds no column, so it needs no declared-column read.
        let reads_logs = !matches!(parsed.source, ravel_esql::ast::Command::Row(_));

        let _permit = self.controls.admit()?;
        let row_cap = usize::try_from(ravel_sql::esql::MAX_LIMIT).unwrap_or(usize::MAX);
        let request = ravel_sql::esql::EsqlRequest {
            deadline: self
                .controls
                .clamp_deadline(query.request.deadline, state.max_deadline),
            budgets: query.request.budgets.as_ref().map(|budgets| {
                self.controls
                    .clamp_budgets(Some(budgets), &state.executor.config().engine)
            }),
            max_rows: Some(
                query
                    .request
                    .max_rows
                    .map_or(row_cap, |rows| rows.min(row_cap)),
            ),
            min_tokens: query.request.min_tokens.clone(),
        };
        let live = ravel_sql::LiveAccounting::new();
        let guard = self
            .controls
            .usage_guard(tenant_hash, Arc::new(SqlLiveUsage(live.clone())));

        let span = query_span("esql_query", tenant_hash);
        let mut window = None;
        let millis = u64::try_from(request.deadline.as_millis()).unwrap_or(u64::MAX);
        let run = async {
            let declared = if reads_logs {
                state
                    .executor
                    .resolve_declared_columns(tenant_hash, query.now_ns)
                    .await
            } else {
                Vec::new()
            };
            let ctx = ravel_sql::esql::PrepareContext {
                declared,
                now_ns: query.now_ns,
                start: query.start,
                end: query.end,
            };
            let prepared = ravel_sql::esql::prepare(text, &limits, &ctx)?;
            window = prepared.window();
            ravel_sql::esql::execute(&state.executor, tenant_hash, &prepared, &request, &live).await
        };
        let result = tokio::time::timeout(request.deadline, run)
            .instrument(span.clone())
            .await
            .unwrap_or(Err(ravel_sql::esql::EsqlError::Execution(
                ravel_sql::SqlError::DeadlineExceeded { millis },
            )))
            .map_err(|err| ServiceError::from_esql(err, text, tenant_hash));

        let cost_of = |outcome: &ravel_sql::esql::EsqlOutcome| match &outcome.run {
            ravel_sql::esql::EsqlRun::Catalog(outcome) => (outcome.accounting, outcome.estimate),
            ravel_sql::esql::EsqlRun::Row(_) => (live.snapshot(), core::zero_estimate()),
        };
        let status = finish_usage(guard, &result, cost_of);

        let audit_started = std::time::Instant::now();
        let receipt = if self.controls.audit_sink.records() {
            let requested = self.controls.requested_budgets.or(query.request.budgets);
            let run = receipt::Run {
                // A `ROW` statement, and one that ended before binding fixed
                // its window, has none.
                basis: Some(window.map_or(WindowBasis::None, |_| WindowBasis::Statement)),
                ..receipt::Run::over_request(
                    requested.as_ref(),
                    // A `ROW` statement scans nothing, so no budget bounds it.
                    if reads_logs {
                        enforced_sql_budgets(state, request.budgets.as_ref())
                    } else {
                        BudgetFigures::default()
                    },
                )
            };
            match &result {
                Ok(outcome) => {
                    let run = receipt::SqlRun::new(
                        run,
                        self.tenant_receipt_keys(tenant_hash),
                        request.max_rows,
                    );
                    match &outcome.run {
                        ravel_sql::esql::EsqlRun::Catalog(outcome) => {
                            Box::pin(run.finished(outcome)).await
                        }
                        ravel_sql::esql::EsqlRun::Row(output) => {
                            Box::pin(run.tableless(output, &live.snapshot())).await
                        }
                    }
                }
                Err(err) => run.without_result(
                    err.receipt_outcome(),
                    Some(receipt::figures(&live.snapshot())),
                ),
            }
        } else {
            QueryReceipt::default()
        };
        self.controls
            .audit_with_receipt(
                tenant_hash,
                query.now_ns,
                text,
                "esql",
                // With no window the basis is `none`, which leaves both
                // bounds off the record.
                window.map_or((0, 0), |window| (window.start_ns, window.end_ns)),
                status,
                self.audit_subject.as_ref(),
                &receipt,
            )
            .await?;
        let audit_elapsed = audit_started.elapsed();
        let outcome = result?;

        // Like SQL, ES|QL has no federated fan-out, so step 6 is vacuous.
        let (accounting, estimate) = cost_of(&outcome);
        record_span_cost(&span, &accounting);
        self.controls
            .record_cost(tenant_hash, &accounting, &estimate);
        Ok(EsqlExecution {
            outcome,
            accounting,
            estimate,
            audit_elapsed,
        })
    }

    /// The plan and cost of a statement, without running it. The MCP adapter
    /// (issue #1381) is its caller; no HTTP route exposes it.
    #[cfg(feature = "sql")]
    pub async fn sql_explain(
        &self,
        tenant_hash: TenantHash,
        request: &ravel_sql::SqlRequest,
    ) -> Result<ravel_sql::ExplainReport, ServiceError> {
        let state = self
            .sql
            .as_ref()
            .ok_or_else(|| ServiceError::unsupported_surface("SQL"))?;

        let _permit = self.controls.admit()?;
        let requested_budgets = self.controls.requested_budgets.or(request.budgets);
        let clamped = self.clamped_sql_request(state, request);
        // Settled here as well as in the executor, so the audit record names the
        // window the statement read.
        let settled = state
            .executor
            .settle_window(tenant_hash, ravel_sql::SqlCapabilities::default(), &clamped)
            .await;
        let request = settled.as_ref();
        // An explain resolves a snapshot, so it spends store requests and is
        // accounted like any other read.
        let accounting = QueryAccounting::new();
        let live = LiveCost::new();
        live.install(&accounting);
        // A cancelled explain is still charged: the explain's `MergeOnDrop`
        // fills `accounting` before `guard` drops.
        let guard = self
            .controls
            .usage_guard(tenant_hash, Arc::new(live.clone()));

        let result = state
            .executor
            .explain_accounted(tenant_hash, request, &accounting)
            .await
            .map_err(|err| ServiceError::from_sql(err, tenant_hash));

        let status = finish_usage(guard, &result, |_| (live.snapshot(), core::zero_estimate()));

        let receipt = receipt::Run::over_request(
            requested_budgets.as_ref(),
            enforced_sql_budgets(state, request.budgets.as_ref()),
        )
        .without_result(
            receipt::ended(&result),
            Some(receipt::figures(&live.snapshot())),
        );
        self.controls
            .audit_with_receipt(
                tenant_hash,
                request.now_ns,
                &request.sql,
                "sql",
                (request.window.start_ns, request.window.end_ns),
                status,
                self.audit_subject.as_ref(),
                &receipt,
            )
            .await?;
        let report = result?;

        self.controls
            .record_cost(tenant_hash, &live.snapshot(), &core::zero_estimate());
        Ok(report)
    }
}

/// What [`QueryService::sql_execute_timed`] returns: the executor's outcome
/// and the wall time of building its audit receipt and submitting the record,
/// both of which preceded releasing it.
#[cfg(feature = "sql")]
pub struct SqlExecution {
    pub outcome: ravel_sql::SqlOutcome,
    pub audit_elapsed: std::time::Duration,
}

/// The audit record of one SQL statement that ran, not submitted yet. It holds
/// the statement's admission permit, so a statement counts against the
/// ceiling until its record is durable.
#[cfg(feature = "sql")]
#[must_use = "a statement that ran is audited only when its record is submitted"]
pub(crate) struct SqlAudit {
    service: QueryService,
    tenant_hash: TenantHash,
    now_ns: i64,
    sql: String,
    window: (i64, i64),
    status: QueryStatus,
    receipt: QueryReceipt,
    /// The time building `receipt` took.
    receipt_elapsed: std::time::Duration,
    /// What a statement that returned an answer spent.
    cost: Option<(QueryAccountingSnapshot, CostEstimate)>,
    span: tracing::Span,
    _permit: ravel_query::QueryPermit,
}

#[cfg(feature = "sql")]
impl SqlAudit {
    /// Records that the response carries only `rows` of the statement's rows.
    #[cfg(feature = "mcp")]
    pub(crate) fn response_cut_to(&mut self, rows: u64) {
        receipt::response_cut_to(&mut self.receipt, rows);
    }

    /// Records that the call was answered with a failure of `class` in place
    /// of the statement's rows: the status is the caller's, not the run's.
    #[cfg(feature = "mcp")]
    pub(crate) fn answer_failed(&mut self, class: ravel_mcp::envelope::FailureClass) {
        self.status = QueryStatus::Error;
        receipt::answer_failed(&mut self.receipt, class);
    }

    /// Submit the record and wait for it to be durable, then record the
    /// statement's cost. On an error the answer must not be released.
    pub(crate) async fn submit(self) -> Result<(), ServiceError> {
        let controls = &self.service.controls;
        controls
            .audit_with_receipt(
                self.tenant_hash,
                self.now_ns,
                &self.sql,
                "sql",
                self.window,
                self.status,
                self.service.audit_subject.as_ref(),
                &self.receipt,
            )
            .await?;
        // The SQL surface has no federated fan-out and therefore no partial
        // coverage to consent to; step 6 is vacuous and step 7 already ran in
        // `ServiceError::from_sql`.
        if let Some((accounting, estimate)) = &self.cost {
            record_span_cost(&self.span, accounting);
            controls.record_cost(self.tenant_hash, accounting, estimate);
        }
        Ok(())
    }
}

/// One ES|QL request as [`QueryService::esql_execute`] runs it.
#[cfg(feature = "esql")]
#[derive(Debug, Clone)]
pub struct EsqlQuery {
    /// The statement text.
    pub query: String,
    /// The query clock: `NOW()`, and the end of a window with no upper bound.
    pub now_ns: i64,
    /// The request's inclusive start, in nanoseconds.
    pub start: Option<i64>,
    /// The request's exclusive end, in nanoseconds.
    pub end: Option<i64>,
    /// The run's inputs, before the service clamps them.
    pub request: ravel_sql::esql::EsqlRequest,
}

/// What [`QueryService::esql_execute`] returns: the statement's outcome, the
/// cost it was recorded under (zero for a `ROW` statement, which reads no
/// store), and the wall time of the audit wait.
#[cfg(feature = "esql")]
pub struct EsqlExecution {
    pub outcome: ravel_sql::esql::EsqlOutcome,
    pub accounting: QueryAccountingSnapshot,
    pub estimate: CostEstimate,
    pub audit_elapsed: std::time::Duration,
}

/// `ravel-sql`'s live accounting view, as the service layer's [`LiveUsage`].
/// Both the trait and `LiveAccounting` are foreign to this crate, so the
/// newtype is what makes the impl legal.
#[cfg(feature = "sql")]
struct SqlLiveUsage(ravel_sql::LiveAccounting);

#[cfg(feature = "sql")]
impl LiveUsage for SqlLiveUsage {
    fn snapshot(&self) -> QueryAccountingSnapshot {
        self.0.snapshot()
    }
}

/// The budgets a statement naming `budgets` runs under on the SQL executor.
#[cfg(feature = "sql")]
fn enforced_sql_budgets(
    state: &crate::sql::SqlState,
    budgets: Option<&ravel_query::RequestBudgets>,
) -> BudgetFigures {
    receipt::enforced(&ravel_query::RequestBudgets::clamp_optional(
        budgets,
        &state.executor.config().engine,
    ))
}

/// Step 4 for one operation: fold the usage record before the outcome becomes
/// anything else, and report the audit status the same outcome implies. A
/// caller that then refuses the answer records `error` in its place.
///
/// `cost_of` reads the success value's counters; a failure has none, so its
/// spend comes from the guard's live handle instead. Every operation runs this
/// before its `audit`, its `?`, and its consent gate, which is what makes "the
/// usage record exists even when the request ends as an error" mechanical
/// rather than remembered.
fn finish_usage<T>(
    guard: ravel_query::http::UsageGuard,
    result: &Result<T, ServiceError>,
    cost_of: impl FnOnce(&T) -> (QueryAccountingSnapshot, CostEstimate),
) -> QueryStatus {
    match result {
        Ok(value) => {
            let (accounting, estimate) = cost_of(value);
            guard.finish(UsageStatus::Success, &accounting, &estimate);
            QueryStatus::Ok
        }
        Err(err) => {
            guard.finish_failed(err.usage_status());
            QueryStatus::Error
        }
    }
}

/// The evaluator's warnings, then each of `stats.warnings` not already there;
/// and the evaluator's infos. `ravel-query` merges the two kinds for
/// `/api/v1/query_range` the same way, in a function private to it.
fn merge_annotations(annotations: Annotations, stats: &QueryStats) -> (Vec<String>, Vec<String>) {
    let (mut warnings, infos) = annotations.into_parts();
    for warning in &stats.warnings {
        if !warnings.contains(warning) {
            warnings.push(warning.clone());
        }
    }
    (warnings, infos)
}

/// A request-level span carrying only bounded values (ADR-0044 section 5): the
/// tenant hash, the workload class, and, once the query finishes, the final
/// store request and byte counts. No query text, label values, or object keys
/// ever become span fields. Every query over these transports is an
/// interactive, client-driven one.
fn query_span(name: &'static str, tenant_hash: TenantHash) -> tracing::Span {
    tracing::info_span!(
        "query",
        otel.name = name,
        tenant_hash = %tenant_hash.to_hex(),
        workload_class = crate::metrics::WorkloadClass::Interactive.name(),
        s3_requests = tracing::field::Empty,
        s3_bytes = tracing::field::Empty,
    )
}

fn record_span_cost(span: &tracing::Span, accounting: &QueryAccountingSnapshot) {
    span.record("s3_requests", accounting.total_s3_requests());
    span.record("s3_bytes", accounting.total_s3_bytes());
}

/// Nanosecond form of a millisecond timestamp for an audit window bound,
/// saturating rather than overflowing (the audit record's window is
/// informational; the query itself already validated its range).
fn ms_to_ns(ms: i64) -> i64 {
    ms.saturating_mul(1_000_000)
}
