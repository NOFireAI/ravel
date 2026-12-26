//! The query controls every query transport shares (ADR-1374 decision 3,
//! item 5).
//!
//! A query surface is two things: a transport (parse a request, encode a
//! response) and a set of controls that must run in one order around the
//! engine call. This module owns the controls; the transports own nothing but
//! parsing and encoding.
//!
//! The order every operation here follows is fixed:
//!
//! 1. acquire an admission permit from the fleet-global controller, before any
//!    resolve or GET;
//! 2. clamp the wall deadline and the request budgets against the server
//!    ceilings, lowering only;
//! 3. run the engine call;
//! 4. finalize usage through [`UsageGuard`] on every exit path, the dropped
//!    one included;
//! 5. decide the partial-coverage consent gate, so the audit record says what
//!    the caller receives (ADR-5479 decision 7);
//! 6. submit the audit event and await its durability;
//! 7. apply the gate, and map the outcome through the existing redaction.
//!
//! Usage is finalized at step 4, so an audit failure, a partial refusal, an
//! evaluation failure, and a deadline all record what the query spent before
//! the failure becomes a response. A cancellation (the caller's future
//! dropped) never reaches step 6: it produces no result, and its usage record
//! is its only trace. Nothing here spawns, so dropping the caller's future
//! cancels the engine call itself.
//!
//! `ravel-server`'s `service::QueryService` is the façade a transport calls;
//! it holds a [`QueryControls`] and delegates the five Prometheus-shaped
//! operations to the functions here, so the SQL, analytics, exemplars, PromQL,
//! and (issue #1381) MCP surfaces run one implementation of these controls
//! rather than five copies.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use ravel_maintain::receipt::{ReceiptOutcome, Refusal, TenantReceiptKeys, WindowBasis};
use ravel_maintain::{
    AuditEvent, AuditSubject, QueryAuditSink, QueryReceipt, QueryStatus,
    query_audit_event_with_receipt,
};
use ravel_promql::{Annotations, LabelMatcher, RangeValue, Value};
use ravel_types::accounting::{
    CostEstimate, QueryAccountingSnapshot, QueryCostRecorder, QueryWorkloadClass,
};
use ravel_types::{CommitToken, LabelSet, SeriesId, TenantHash, TimeRange};

use crate::engine::{
    combine_phase_accounting, instant_read_window, parse_match_selector, range_read_window,
};
use crate::http::error::{ApiError, MSG_AUDIT_UNAVAILABLE};
use crate::http::receipt::{self, Read, ResultRows, Run};
use crate::io_shape::{PlanClass, merge_plan_class};
use crate::log_series;
use crate::request_budgets::{EffectiveBudgets, RequestBudgets};
use crate::{
    Coverage, EngineConfig, LiveQueryAccounting, PhaseAccountingSnapshot, QueryAdmissionController,
    QueryEngine, QueryError, QueryPermit, QueryStage, QueryStats, QueryTrace, ResolvedLane,
};

/// Resolve the caller's credentials to a tenant, the one authentication step
/// every query transport runs before it asks the service layer for anything.
///
/// Authentication is a transport concern and stays outside the operations
/// below: they take an already-authenticated [`TenantHash`]. It runs before
/// admission on purpose, so an anonymous caller cannot consume a permit from
/// the fleet-global concurrency ceiling.
pub fn authenticate(
    resolver: &dyn crate::http::tenant::TenantResolver,
    headers: &axum::http::HeaderMap,
) -> Result<TenantHash, ApiError> {
    Ok(resolver.resolve(headers)?.hash())
}

/// The caller's subject as its query-audit records carry it (ADR-3541), or
/// `None` when the principal has none. The value and the source's wire name
/// are copied as they are; the subject never reaches a log line or a response
/// from here.
pub fn audit_subject(principal: &ravel_tenant_resolve::Principal) -> Option<AuditSubject> {
    principal.subject.as_ref().map(|subject| AuditSubject {
        value: subject.value().to_string(),
        source: subject.source().as_str().to_string(),
    })
}

/// Client message for a query the fleet-global concurrency ceiling refused.
/// One constant so every transport's 503 body is the same string.
pub const MSG_CONCURRENCY: &str = "fleet query concurrency ceiling reached; retry";

/// How a query ended, for its usage record. Mirrors `ravel-server`'s
/// `QueryOutcomeStatus`, which is the aggregator this feeds and which lives in
/// the crate that owns `/metrics`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageStatus {
    Success,
    Error,
    Timeout,
    Canceled,
}

/// The sink one finished query's usage record is folded into, tagged with how
/// the query ended.
///
/// Distinct from [`QueryCostRecorder`], which records the cost of a *completed*
/// query and carries no outcome: this one is written from a drop guard on every
/// exit path, so it also sees the cancelled, timed-out, and failed queries that
/// never produce a response.
pub trait QueryUsageSink: Send + Sync {
    fn record_usage(
        &self,
        tenant_hash: TenantHash,
        status: UsageStatus,
        accounting: &QueryAccountingSnapshot,
        estimate: &CostEstimate,
    );
}

/// Records nothing. The default for a caller with no `/metrics` aggregator.
pub struct NoopQueryUsageSink;

impl QueryUsageSink for NoopQueryUsageSink {
    fn record_usage(
        &self,
        _tenant_hash: TenantHash,
        _status: UsageStatus,
        _accounting: &QueryAccountingSnapshot,
        _estimate: &CostEstimate,
    ) {
    }
}

/// A running query's spend, readable at any instant.
///
/// The drop path has no outcome to read counters from, so it reads them here
/// instead: a query that fetched objects for two minutes and was then abandoned
/// records what it actually spent, not zeros. Implemented over `ravel-sql`'s
/// `LiveAccounting` for the SQL path and over `ravel-server`'s `LiveCost` for
/// the exemplars path, each summing one handle per attempt.
pub trait LiveUsage: Send + Sync {
    fn snapshot(&self) -> QueryAccountingSnapshot;
}

/// `ravel-query`'s own live accounting view, as a [`LiveUsage`]. Every
/// Prometheus-shaped operation below hands one to the engine through
/// [`QueryEngine::with_live_usage`] and the same one to its usage guard, so a
/// cancelled query records what it had actually spent. The view is additive
/// over every lane, selector, and attempt the request spent through, so one
/// view per operation is enough even where the operation makes several engine
/// calls: `resolve_matched_series` below resolves each `match[]` selector
/// separately and the guard still reads the whole request's spend.
impl LiveUsage for LiveQueryAccounting {
    fn snapshot(&self) -> QueryAccountingSnapshot {
        LiveQueryAccounting::snapshot(self)
    }
}

/// Folds exactly one usage record for one query, on whichever path it exits.
///
/// [`UsageGuard::finish`] records the real outcome and consumes the guard, so a
/// second call is a compile error rather than a double fold. The only way not
/// to call it is the guard itself being dropped without the operation reaching
/// that line, which is the whole operation future being dropped mid-await:
/// `Drop::drop` runs unconditionally and folds a [`UsageStatus::Canceled`]
/// record whose cost is read live from [`LiveUsage`].
pub struct UsageGuard {
    sink: Arc<dyn QueryUsageSink>,
    tenant_hash: TenantHash,
    live: Arc<dyn LiveUsage>,
    finished: bool,
}

impl UsageGuard {
    pub fn new(
        sink: Arc<dyn QueryUsageSink>,
        tenant_hash: TenantHash,
        live: Arc<dyn LiveUsage>,
    ) -> Self {
        UsageGuard {
            sink,
            tenant_hash,
            live,
            finished: false,
        }
    }

    /// Record the real outcome. Consumes the guard.
    pub fn finish(
        mut self,
        status: UsageStatus,
        accounting: &QueryAccountingSnapshot,
        estimate: &CostEstimate,
    ) {
        self.sink
            .record_usage(self.tenant_hash, status, accounting, estimate);
        self.finished = true;
    }

    /// Record a failed outcome whose spend is only knowable from the live
    /// handle: the estimate is a success-path value, so it folds as zero.
    pub fn finish_failed(self, status: UsageStatus) {
        let snapshot = self.live.snapshot();
        self.finish(status, &snapshot, &zero_estimate());
    }
}

impl Drop for UsageGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.sink.record_usage(
                self.tenant_hash,
                UsageStatus::Canceled,
                &self.live.snapshot(),
                &zero_estimate(),
            );
        }
    }
}

/// The controls every query transport in the process shares: one admission
/// controller, one cost recorder, one usage sink, one audit sink.
///
/// It carries no engine and no config. The server ceilings a request is clamped
/// against are passed in per operation, because the SQL surface's ceilings come
/// from its own state rather than from a [`QueryEngine`] config, and one
/// controls value has to serve both.
#[derive(Clone)]
pub struct QueryControls {
    pub admission: Arc<QueryAdmissionController>,
    pub cost_recorder: Arc<dyn QueryCostRecorder>,
    pub usage_sink: Arc<dyn QueryUsageSink>,
    pub audit_sink: Arc<dyn QueryAuditSink>,
    /// The budgets a receipt records as requested, for a transport whose
    /// requests carry budgets it filled in itself: what its caller named, with
    /// every field `None` for one that named none. It changes the record only.
    /// `None` leaves the receipt with what the request says.
    pub requested_budgets: Option<RequestBudgets>,
}

impl QueryControls {
    /// Step 1: a permit from the fleet-global ceiling (ADR-0061 decision 2),
    /// taken before any resolve or GET and released by its `Drop` on every
    /// exit, the dropped-future one included.
    pub fn admit(&self) -> Result<QueryPermit, ApiError> {
        self.admission
            .try_admit()
            .map_err(|_| ApiError::Unavailable(MSG_CONCURRENCY.to_string()))
    }

    /// Step 2, deadlines: a caller may only lower the server's wall deadline.
    pub fn clamp_deadline(&self, requested: Duration, ceiling: Duration) -> Duration {
        requested.min(ceiling)
    }

    /// Step 2, budgets: a caller may only lower the server's per-request
    /// budgets. The engine re-resolves the same clamp through
    /// [`RequestBudgets::clamp_optional`], which is idempotent, so clamping
    /// here makes the lowering visible at the service boundary without
    /// changing what the query runs under.
    pub fn clamp_budgets(
        &self,
        requested: Option<&RequestBudgets>,
        config: &EngineConfig,
    ) -> RequestBudgets {
        let effective = RequestBudgets::clamp_optional(requested, config);
        RequestBudgets {
            max_bytes_scanned: Some(effective.max_bytes_scanned),
            max_store_requests: Some(effective.max_store_requests),
            max_segments: Some(effective.max_segments),
        }
    }

    /// Step 4: the drop guard that folds this query's usage on every exit.
    pub fn usage_guard(&self, tenant_hash: TenantHash, live: Arc<dyn LiveUsage>) -> UsageGuard {
        UsageGuard::new(Arc::clone(&self.usage_sink), tenant_hash, live)
    }

    /// Step 6: submit one evidential audit event for a resolved tenant and
    /// await its durability (ADR-0062 §2a). Each call submits one event; a
    /// caller may submit more than one per request, and may audit a refusal
    /// that never reached execution. A query submits one event once it
    /// reached execution. The SQL DDL path submits an `error` event for a
    /// statement refused for the `ddl` capability, and an `attempted` event
    /// followed by its outcome for one that runs (ADR-2040's HTTP DDL
    /// amendment).
    ///
    /// A submission failure (`audit_mode=required` surfacing a flush error, or
    /// a stopped pipeline) is returned to the caller as a retryable 503. A
    /// query fails closed on it rather than releasing an unaudited answer. In
    /// best-effort mode the pipeline resolves the submission to `Ok`. A query
    /// rejected before execution never calls this: there is no executed read
    /// to attribute.
    ///
    /// `subject` is the authenticated principal's subject ([`audit_subject`]),
    /// recorded only on the event, never in the failure log line below.
    ///
    /// The event carries an empty receipt, which names every field unknown.
    /// A surface that knows more calls [`Self::audit_with_receipt`].
    #[allow(clippy::too_many_arguments)]
    pub async fn audit(
        &self,
        tenant_hash: TenantHash,
        now_ns: i64,
        query_text: &str,
        language: &str,
        window: (i64, i64),
        status: QueryStatus,
        subject: Option<&AuditSubject>,
    ) -> Result<(), ApiError> {
        self.audit_with_receipt(
            tenant_hash,
            now_ns,
            query_text,
            language,
            window,
            status,
            subject,
            &QueryReceipt::default(),
        )
        .await
    }

    /// [`Self::audit`], recording `receipt` on the event (ADR-5060 decision
    /// 8). A receipt changes what the record says and nothing else: the
    /// submission, its durability wait and its failure are the same.
    #[allow(clippy::too_many_arguments)]
    pub async fn audit_with_receipt(
        &self,
        tenant_hash: TenantHash,
        now_ns: i64,
        query_text: &str,
        language: &str,
        window: (i64, i64),
        status: QueryStatus,
        subject: Option<&AuditSubject>,
        receipt: &QueryReceipt,
    ) -> Result<(), ApiError> {
        let event = query_audit_event_with_receipt(
            &tenant_hash,
            now_ns,
            query_text,
            language,
            status,
            subject,
            window.0,
            window.1,
            receipt,
        );
        self.submit_audit(event, language).await
    }

    async fn submit_audit(&self, event: AuditEvent, language: &str) -> Result<(), ApiError> {
        let tenant = event.tenant;
        self.audit_sink.submit(event).await.map_err(|err| {
            tracing::warn!(
                tenant = %tenant.to_hex(),
                error = %err,
                language,
                "query audit submission failed; failing the request closed",
            );
            ApiError::Unavailable(MSG_AUDIT_UNAVAILABLE.to_string())
        })?;
        Ok(())
    }

    /// Step 5: the partial-coverage consent gate (ADR-0071 amendment
    /// decision 1). Partial coverage the caller did not opt into is refused
    /// with the typed 503 every query surface uses, so a consumer that never
    /// asked for a partial answer fails safe instead of silently accepting one.
    pub fn gate_partial(&self, coverage: &Coverage, allow_partial: bool) -> Result<(), ApiError> {
        if coverage.is_partial() && !allow_partial {
            return Err(ApiError::Unavailable(partial_refusal_message(
                coverage.skipped(),
            )));
        }
        Ok(())
    }

    /// Fold a completed query's cost into the `/metrics` aggregate
    /// (ADR-0044 section 4). Separate from [`Self::usage_guard`]: this is the
    /// pre-existing `ravel_query_*` family, fed only by a query that produced
    /// an answer.
    pub fn record_cost(
        &self,
        tenant_hash: TenantHash,
        accounting: &QueryAccountingSnapshot,
        estimate: &CostEstimate,
    ) {
        self.cost_recorder.record(
            accounting,
            estimate,
            tenant_hash,
            QueryWorkloadClass::Interactive,
        );
    }
}

/// How [`partial_refusal_message`] begins, for a caller that recognises the
/// refusal after it has crossed a boundary that keeps only the text.
pub const PARTIAL_REFUSAL_PREFIX: &str = "partial results:";

/// The remedy clause [`partial_refusal_message`] ends with. It names the HTTP
/// route's `allow_partial`, so a surface whose consent argument is spelled
/// differently replaces this clause.
pub const PARTIAL_REFUSAL_REMEDY: &str = "set allow_partial=true to receive partial results";

/// The refusal message for partial coverage the caller did not opt into. It
/// names the degraded clusters (the same operator-facing, already-redacted
/// names the `warnings` array carries) and names `allow_partial` as the
/// remedy, so the fix is in the failure itself.
pub fn partial_refusal_message(skipped: &[String]) -> String {
    let clusters = if skipped.is_empty() {
        "one or more federated clusters were skipped".to_string()
    } else {
        skipped.join("; ")
    };
    format!(
        "{PARTIAL_REFUSAL_PREFIX} coverage is incomplete ({clusters}); {PARTIAL_REFUSAL_REMEDY}"
    )
}

/// Builds a [`Coverage`] from the metadata path's accumulated partial flag and
/// its skipped-cluster warnings. The value-bearing operations derive coverage
/// from a [`QueryStats`] via [`Coverage::from_stats`]; the metadata operations
/// carry no `QueryStats` on their envelope, so they thread the flag and
/// warnings through directly and reconstruct the same shape here.
fn coverage_of(partial: bool, skipped: &[String]) -> Coverage {
    if partial {
        Coverage::Partial {
            skipped: skipped.to_vec(),
        }
    } else {
        Coverage::Complete
    }
}

/// How an operation ended, decided before its audit record is written.
struct Ended {
    /// The partial-coverage refusal, for the caller to return once the record
    /// is durable.
    gated: Result<(), ApiError>,
    /// `error` whenever the caller receives an error.
    status: QueryStatus,
    outcome: ReceiptOutcome,
}

impl Ended {
    /// `coverage` is the coverage of the answer in `exec`, and `code` the
    /// budget its failure tripped.
    fn decide<T>(
        controls: &QueryControls,
        exec: Result<T, &ApiError>,
        coverage: impl FnOnce(T) -> Coverage,
        allow_partial: bool,
        code: Option<Refusal>,
    ) -> Self {
        let (gated, status, outcome) = match exec {
            Err(err) => (Ok(()), QueryStatus::Error, receipt::failed(err, code)),
            Ok(answer) => match controls.gate_partial(&coverage(answer), allow_partial) {
                Ok(()) => (Ok(()), QueryStatus::Ok, ReceiptOutcome::Ok),
                Err(refused) => (
                    Err(refused),
                    QueryStatus::Error,
                    ReceiptOutcome::Refused(Some(Refusal::PartialCoverage)),
                ),
            },
        };
        Ended {
            gated,
            status,
            outcome,
        }
    }
}

/// What one operation's audit record is made of beside its receipt.
struct AuditedCall<'a> {
    tenant_hash: TenantHash,
    subject: Option<&'a AuditSubject>,
    now_ns: i64,
    text: &'a str,
    language: &'a str,
    window: (i64, i64),
}

impl AuditedCall<'_> {
    /// Submit the record of a call that ended with `status`. `asked_remotes`
    /// names the remote clusters' objects unknown, which the receipt's own set
    /// does not cover.
    async fn submit(
        &self,
        controls: &QueryControls,
        status: QueryStatus,
        receipt: &QueryReceipt,
        asked_remotes: bool,
    ) -> Result<(), ApiError> {
        let mut event = query_audit_event_with_receipt(
            &self.tenant_hash,
            self.now_ns,
            self.text,
            self.language,
            status,
            self.subject,
            self.window.0,
            self.window.1,
            receipt,
        );
        if asked_remotes {
            receipt::name_unknown(&mut event, receipt::REMOTE_OBJECTS);
        }
        controls.submit_audit(event, self.language).await
    }
}

/// What an instant evaluation's audit record is made of beside how it ended.
struct InstantRecord<'a> {
    tenant_hash: TenantHash,
    subject: Option<&'a AuditSubject>,
    query: &'a str,
    time_ms: i64,
    now_ns: i64,
    /// The budgets the request carries ([`Run::new`]).
    carried: Option<&'a RequestBudgets>,
    enforced: EffectiveBudgets,
    allow_partial: bool,
    live: &'a LiveQueryAccounting,
}

impl InstantRecord<'_> {
    /// Submit the record of the evaluation that ended as `exec`, whose failure
    /// tripped the budget `code`. Returns the partial-coverage gate, which the
    /// caller applies once the record is durable, and the submission's result.
    async fn submit(
        &self,
        controls: &QueryControls,
        exec: Result<(&Value, &QueryStats), &ApiError>,
        code: Option<Refusal>,
    ) -> (Result<(), ApiError>, Result<(), ApiError>) {
        let time_ns = ms_to_ns(self.time_ms);
        let ended = Ended::decide(
            controls,
            exec,
            |(_, stats)| Coverage::from_stats(stats),
            self.allow_partial,
            code,
        );
        let (basis, window) = promql_window(
            controls,
            || instant_read_window(self.query, self.time_ms),
            (WindowBasis::Instant, (time_ns, time_ns)),
        );
        let receipt = promql_receipt(
            controls,
            self.tenant_hash,
            self.query,
            Run::new(
                basis,
                controls.requested_budgets.as_ref(),
                self.carried,
                &self.enforced,
            ),
            ended.outcome,
            exec.ok()
                .map(|(value, stats)| (stats, ResultRows::instant(value, time_ns))),
            self.live,
        )
        .await;
        let audited = AuditedCall {
            tenant_hash: self.tenant_hash,
            subject: self.subject,
            now_ns: self.now_ns,
            text: self.query,
            language: "promql",
            window,
        }
        .submit(
            controls,
            ended.status,
            &receipt,
            exec.is_ok_and(|(_, stats)| stats.asked_remotes),
        )
        .await;
        (ended.gated, audited)
    }
}

/// An instant evaluation its caller ran on the engine itself, for no
/// authenticated caller and under the engine's own ceilings: an alert rule's.
pub struct InstantEvaluation<'a> {
    pub query: &'a str,
    pub time_ms: i64,
    /// The clock reading the evaluation started at, which stamps the record.
    pub now_ns: i64,
    pub result: &'a Result<(Value, QueryStats), QueryError>,
    /// The handle the engine recorded its spend into
    /// ([`QueryEngine::with_live_usage`]).
    pub live: &'a LiveQueryAccounting,
}

/// Step 6 alone, for an evaluation that did not run through
/// [`promql_instant`]: submit the record `/api/v1/query` would, with no
/// subject, and await its durability. An answer over partial coverage is
/// recorded as refused, so the caller must refuse it.
///
/// `engine` is the one that ran the evaluation, built with
/// [`QueryEngine::with_resolved_lanes`]: without that the result names no
/// lane, and the receipt records an empty object set for it.
pub async fn audit_instant_evaluation(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    evaluation: &InstantEvaluation<'_>,
) -> Result<(), ApiError> {
    let code = evaluation
        .result
        .as_ref()
        .err()
        .and_then(receipt::budget_code);
    let exec = evaluation.result.as_ref().map_err(ApiError::from);
    let (_gated, audited) = InstantRecord {
        tenant_hash,
        subject: None,
        query: evaluation.query,
        time_ms: evaluation.time_ms,
        now_ns: evaluation.now_ns,
        carried: None,
        enforced: EffectiveBudgets::from_ceiling(engine.config()),
        allow_partial: false,
        live: evaluation.live,
    }
    .submit(
        controls,
        exec.as_ref().map(|(value, stats)| (value, stats)),
        code,
    )
    .await;
    audited
}

/// The receipt of a PromQL query, or the empty one when no record is kept.
/// `answer` is `None` for a query that failed.
async fn promql_receipt(
    controls: &QueryControls,
    tenant_hash: TenantHash,
    query: &str,
    run: Run,
    outcome: ReceiptOutcome,
    answer: Option<(&QueryStats, ResultRows<'_>)>,
    live: &LiveQueryAccounting,
) -> QueryReceipt {
    if !controls.audit_sink.records() {
        return QueryReceipt::default();
    }
    let keys = receipt_keys(controls, tenant_hash);
    let mut receipt = run.receipt(
        outcome,
        answer.as_ref().map(|(stats, _)| Read::of(stats)).as_ref(),
        &live.phase_snapshot(),
        keys.as_ref(),
    );
    if outcome == ReceiptOutcome::Ok
        && let Some((_, rows)) = answer
    {
        receipt.result = Some(rows.result(query, keys.map(|keys| keys.result)).await);
    }
    receipt
}

/// `tenant_hash`'s receipt keys, or `None` when the process holds none.
fn receipt_keys(controls: &QueryControls, tenant_hash: TenantHash) -> Option<TenantReceiptKeys> {
    controls
        .audit_sink
        .receipt_keys()
        .map(|keys| keys.for_tenant(&tenant_hash))
}

/// The window a PromQL record carries and its basis: what the engine reads, or
/// `requested` for a query that has no selector or no valid plan. `read` plans
/// the query again, so it runs only when a record is kept.
fn promql_window(
    controls: &QueryControls,
    read: impl FnOnce() -> Result<Option<TimeRange>, QueryError>,
    requested: (WindowBasis, (i64, i64)),
) -> (WindowBasis, (i64, i64)) {
    if !controls.audit_sink.records() {
        return requested;
    }
    match read() {
        Ok(Some(window)) => (WindowBasis::Read, (window.start_ns, window.end_ns)),
        Ok(None) | Err(_) => requested,
    }
}

/// Nanosecond form of a millisecond timestamp for an audit window bound,
/// saturating rather than overflowing (the audit record is best-effort
/// informational for the window; the query itself already validated its
/// range).
fn ms_to_ns(ms: i64) -> i64 {
    ms.saturating_mul(1_000_000)
}

/// One instant PromQL query, already parsed and authenticated.
#[derive(Debug, Clone)]
pub struct InstantRequest {
    pub query: String,
    pub time_ms: i64,
    pub min_tokens: Vec<CommitToken>,
    pub deadline: Duration,
    pub allow_partial: bool,
    pub now_ns: i64,
    pub budgets: Option<RequestBudgets>,
}

/// One range PromQL query, already parsed and authenticated.
#[derive(Debug, Clone)]
pub struct RangeRequest {
    pub query: String,
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
    pub min_tokens: Vec<CommitToken>,
    pub deadline: Duration,
    pub allow_partial: bool,
    pub now_ns: i64,
    pub budgets: Option<RequestBudgets>,
}

/// One metadata query (`labels`, `label_values`, `series`), already parsed and
/// authenticated.
#[derive(Debug, Clone)]
pub struct MetadataRequest {
    pub selectors: Vec<String>,
    pub window: TimeRange,
    pub min_tokens: Vec<CommitToken>,
    pub deadline: Duration,
    pub allow_partial: bool,
    pub now_ns: i64,
    pub budgets: Option<RequestBudgets>,
}

/// The answer to an instant query, with its coverage already consented to.
pub struct InstantOutcome {
    pub value: Value,
    pub stats: QueryStats,
    pub partial: bool,
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

/// The answer to a range query, with its coverage already consented to.
pub struct RangeOutcome {
    pub value: RangeValue,
    pub stats: QueryStats,
    pub partial: bool,
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

/// The matched series behind a metadata query, with its coverage already
/// consented to.
pub struct MetadataOutcome {
    pub series: Vec<(SeriesId, LabelSet)>,
    pub partial: bool,
    pub warnings: Vec<String>,
}

/// The label names a `labels` query matched.
pub struct LabelsOutcome {
    pub names: Vec<String>,
    pub partial: bool,
    pub warnings: Vec<String>,
}

/// The label values a `label_values` query matched.
pub struct LabelValuesOutcome {
    pub values: Vec<String>,
    pub partial: bool,
    pub warnings: Vec<String>,
}

/// `/api/v1/query`: one instant PromQL evaluation under the shared controls,
/// under a trace of its own that no caller reads, so it leaves no diagnostic
/// record.
pub async fn promql_instant(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    subject: Option<&AuditSubject>,
    request: &InstantRequest,
) -> Result<InstantOutcome, ApiError> {
    let trace = QueryTrace::start(engine);
    promql_instant_traced(controls, engine, tenant_hash, subject, request, &trace).await
}

/// [`promql_instant`], recording its stages, route and counts on `trace`
/// (ADR-4802 decision 1): admission from the admission check, the engine's
/// own stages, and audit from the submission until it returns.
///
/// Right after admission it arms the trace's diagnostic record (a request
/// refused before that leaves none). When the engine call fails it keeps the
/// stage the engine left open, and when the audit fails it keeps audit, as the
/// record's stage in flight; the first one kept wins. Only a
/// [`crate::QueryDiagnosticGuard`] made from `trace` writes the record.
pub async fn promql_instant_traced(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    subject: Option<&AuditSubject>,
    request: &InstantRequest,
    trace: &QueryTrace,
) -> Result<InstantOutcome, ApiError> {
    trace.timings.enter(QueryStage::Admission);
    let _permit = controls.admit()?;
    let deadline = controls.clamp_deadline(request.deadline, engine.config().deadline);
    let budgets = controls.clamp_budgets(request.budgets.as_ref(), engine.config());
    let live = LiveQueryAccounting::new();
    trace.mark_admitted(tenant_hash, &live);
    let guard = controls.usage_guard(tenant_hash, Arc::new(live.clone()));
    let engine = engine
        .with_live_usage(&live)
        .with_timings(&trace.timings)
        .with_resolved_lanes(controls.audit_sink.records());

    let exec = engine
        .instant_with_budgets(
            tenant_hash,
            &request.query,
            request.time_ms,
            &request.min_tokens,
            request.now_ns,
            deadline,
            Some(&budgets),
        )
        .await;
    let code = exec.as_ref().err().and_then(receipt::budget_code);
    let exec = exec.map_err(ApiError::from);
    if exec.is_err() {
        trace.note_exit();
    }

    finish_usage(
        guard,
        &exec,
        |(_, _, stats): &(Value, Annotations, QueryStats)| (stats.accounting, stats.estimate),
    );

    trace.timings.enter(QueryStage::Audit);
    let (gated, audited) = InstantRecord {
        tenant_hash,
        subject,
        query: &request.query,
        time_ms: request.time_ms,
        now_ns: request.now_ns,
        carried: request.budgets.as_ref(),
        enforced: budgets.clamp(engine.config()),
        allow_partial: request.allow_partial,
        live: &live,
    }
    .submit(
        controls,
        exec.as_ref().map(|(value, _, stats)| (value, stats)),
        code,
    )
    .await;
    if audited.is_err() {
        trace.note_exit();
    }
    trace.timings.leave();
    audited?;
    let (value, annotations, stats) = exec?;
    gated?;

    let coverage = Coverage::from_stats(&stats);
    let (warnings, infos) = merge_annotations(annotations, &stats);
    controls.record_cost(tenant_hash, &stats.accounting, &stats.estimate);
    Ok(InstantOutcome {
        value,
        partial: coverage.is_partial(),
        stats,
        warnings,
        infos,
    })
}

/// `/api/v1/query_range`: one range PromQL evaluation under the shared
/// controls, under a trace of its own that no caller reads, so it leaves no diagnostic
/// record.
pub async fn promql_range(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    subject: Option<&AuditSubject>,
    request: &RangeRequest,
) -> Result<RangeOutcome, ApiError> {
    let trace = QueryTrace::start(engine);
    promql_range_traced(controls, engine, tenant_hash, subject, request, &trace).await
}

/// [`promql_range`], recording its stages, route and counts on `trace`, as
/// [`promql_instant_traced`] does, and keeping the same exit points.
pub async fn promql_range_traced(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    subject: Option<&AuditSubject>,
    request: &RangeRequest,
    trace: &QueryTrace,
) -> Result<RangeOutcome, ApiError> {
    trace.timings.enter(QueryStage::Admission);
    let _permit = controls.admit()?;
    let deadline = controls.clamp_deadline(request.deadline, engine.config().deadline);
    let budgets = controls.clamp_budgets(request.budgets.as_ref(), engine.config());
    let live = LiveQueryAccounting::new();
    trace.mark_admitted(tenant_hash, &live);
    let guard = controls.usage_guard(tenant_hash, Arc::new(live.clone()));
    let engine = engine
        .with_live_usage(&live)
        .with_timings(&trace.timings)
        .with_resolved_lanes(controls.audit_sink.records());

    let exec = engine
        .range_hist_with_budgets(
            tenant_hash,
            &request.query,
            request.start_ms,
            request.end_ms,
            request.step_ms,
            &request.min_tokens,
            request.now_ns,
            deadline,
            Some(&budgets),
        )
        .await;
    let code = exec.as_ref().err().and_then(receipt::budget_code);
    let exec = exec.map_err(ApiError::from);
    if exec.is_err() {
        trace.note_exit();
    }

    finish_usage(
        guard,
        &exec,
        |(_, _, stats): &(RangeValue, Annotations, QueryStats)| (stats.accounting, stats.estimate),
    );

    let (start_ns, end_ns) = (ms_to_ns(request.start_ms), ms_to_ns(request.end_ms));
    trace.timings.enter(QueryStage::Audit);
    let ended = Ended::decide(
        controls,
        exec.as_ref(),
        |(_, _, stats)| Coverage::from_stats(stats),
        request.allow_partial,
        code,
    );
    let (basis, window) = promql_window(
        controls,
        || {
            range_read_window(
                &request.query,
                request.start_ms,
                request.end_ms,
                request.step_ms,
            )
        },
        (WindowBasis::Request, (start_ns, end_ns)),
    );
    let receipt = promql_receipt(
        controls,
        tenant_hash,
        &request.query,
        Run::new(
            basis,
            controls.requested_budgets.as_ref(),
            request.budgets.as_ref(),
            &budgets.clamp(engine.config()),
        ),
        ended.outcome,
        exec.as_ref().ok().map(|(value, _, stats)| {
            let step_ns = ms_to_ns(request.step_ms);
            (stats, ResultRows::range(value, start_ns, end_ns, step_ns))
        }),
        &live,
    )
    .await;
    let audited = AuditedCall {
        tenant_hash,
        subject,
        now_ns: request.now_ns,
        text: &request.query,
        language: "promql",
        window,
    }
    .submit(
        controls,
        ended.status,
        &receipt,
        exec.as_ref().is_ok_and(|(_, _, stats)| stats.asked_remotes),
    )
    .await;
    if audited.is_err() {
        trace.note_exit();
    }
    trace.timings.leave();
    audited?;
    let (value, annotations, stats) = exec?;
    ended.gated?;

    let coverage = Coverage::from_stats(&stats);
    let (warnings, infos) = merge_annotations(annotations, &stats);
    controls.record_cost(tenant_hash, &stats.accounting, &stats.estimate);
    Ok(RangeOutcome {
        value,
        partial: coverage.is_partial(),
        stats,
        warnings,
        infos,
    })
}

/// `/api/v1/labels`: the label names carried by the matched series.
pub async fn labels(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    subject: Option<&AuditSubject>,
    request: &MetadataRequest,
) -> Result<LabelsOutcome, ApiError> {
    let outcome = metadata(controls, engine, tenant_hash, subject, request, "labels").await?;
    let mut names: BTreeSet<String> = BTreeSet::new();
    for (_, labels) in &outcome.series {
        for label in labels.iter() {
            names.insert(label.name.clone());
        }
    }
    Ok(LabelsOutcome {
        names: names.into_iter().collect(),
        partial: outcome.partial,
        warnings: outcome.warnings,
    })
}

/// `/api/v1/label/{name}/values`: the values of `name` across the matched
/// series.
///
/// `include_log_metric_names` is the caller's already-parsed answer to ADR-1103:
/// the two reserved log metric names appear in no stored postings, so they only
/// surface when the request's selectors ask about the logs signal at all.
pub async fn label_values(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    subject: Option<&AuditSubject>,
    request: &MetadataRequest,
    name: &str,
    include_log_metric_names: bool,
) -> Result<LabelValuesOutcome, ApiError> {
    let outcome = metadata(
        controls,
        engine,
        tenant_hash,
        subject,
        request,
        "label_values",
    )
    .await?;
    let mut values: BTreeSet<String> = BTreeSet::new();
    for (_, labels) in &outcome.series {
        if let Some(v) = labels.get(name) {
            values.insert(v.to_string());
        }
    }
    if include_log_metric_names {
        values.insert(log_series::LOG_LINES_METRIC.to_string());
        values.insert(log_series::LOG_BYTES_METRIC.to_string());
    }
    Ok(LabelValuesOutcome {
        values: values.into_iter().collect(),
        partial: outcome.partial,
        warnings: outcome.warnings,
    })
}

/// `/api/v1/series`: the matched series themselves.
pub async fn series(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    subject: Option<&AuditSubject>,
    request: &MetadataRequest,
) -> Result<MetadataOutcome, ApiError> {
    metadata(controls, engine, tenant_hash, subject, request, "series").await
}

/// The one metadata read behind `labels`, `label_values`, and `series`, under
/// the shared controls. `language` distinguishes the surface on the audit
/// record so the record shape stays one schema.
async fn metadata(
    controls: &QueryControls,
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    subject: Option<&AuditSubject>,
    request: &MetadataRequest,
    language: &str,
) -> Result<MetadataOutcome, ApiError> {
    let _permit = controls.admit()?;
    let deadline = controls.clamp_deadline(request.deadline, engine.config().deadline);
    let budgets = controls.clamp_budgets(request.budgets.as_ref(), engine.config());
    let live = LiveQueryAccounting::new();
    let guard = controls.usage_guard(tenant_hash, Arc::new(live.clone()));
    let engine = engine
        .with_live_usage(&live)
        .with_resolved_lanes(controls.audit_sink.records());

    let resolved = resolve_matched_series(&engine, tenant_hash, request, deadline, &budgets).await;
    let code = resolved.as_ref().err().and_then(receipt::budget_code);
    let resolved = resolved.map_err(ApiError::from);
    finish_usage(guard, &resolved, |resolved: &ResolvedSeries| {
        (resolved.accounting, resolved.estimate)
    });

    let ended = Ended::decide(
        controls,
        resolved.as_ref(),
        ResolvedSeries::coverage,
        request.allow_partial,
        code,
    );
    let receipt = if controls.audit_sink.records() {
        Run::new(
            // The engine reads this window as it is, for every selector.
            WindowBasis::Request,
            controls.requested_budgets.as_ref(),
            request.budgets.as_ref(),
            &budgets.clamp(engine.config()),
        )
        .receipt(
            ended.outcome,
            resolved.as_ref().ok().map(ResolvedSeries::read).as_ref(),
            &live.phase_snapshot(),
            receipt_keys(controls, tenant_hash).as_ref(),
        )
    } else {
        QueryReceipt::default()
    };
    AuditedCall {
        tenant_hash,
        subject,
        now_ns: request.now_ns,
        text: &request.selectors.join("; "),
        language,
        window: (request.window.start_ns, request.window.end_ns),
    }
    .submit(
        controls,
        ended.status,
        &receipt,
        resolved
            .as_ref()
            .is_ok_and(|resolved| resolved.asked_remotes),
    )
    .await?;
    let resolved = resolved?;
    ended.gated?;

    controls.record_cost(tenant_hash, &resolved.accounting, &resolved.estimate);
    Ok(MetadataOutcome {
        series: resolved.series,
        partial: resolved.partial,
        warnings: resolved.warnings,
    })
}

/// One metadata request's matched series and what resolving them cost and
/// read, over every selector: one metadata request is one query.
struct ResolvedSeries {
    series: Vec<(SeriesId, LabelSet)>,
    /// Whether any selector's federated resolve skipped a remote.
    partial: bool,
    /// The federation warnings (ADR-0071), one per skipped cluster however
    /// many selectors skipped it.
    warnings: Vec<String>,
    accounting: QueryAccountingSnapshot,
    phases: PhaseAccountingSnapshot,
    estimate: CostEstimate,
    lanes: Vec<ResolvedLane>,
    asked_remotes: bool,
    strategy: PlanClass,
}

impl ResolvedSeries {
    fn new() -> Self {
        ResolvedSeries {
            series: Vec::new(),
            partial: false,
            warnings: Vec::new(),
            accounting: QueryAccountingSnapshot::default(),
            phases: PhaseAccountingSnapshot::default(),
            estimate: zero_estimate(),
            lanes: Vec::new(),
            asked_remotes: false,
            strategy: PlanClass::MetadataOnly,
        }
    }

    /// Add one selector's resolve.
    fn absorb(&mut self, stats: QueryStats) {
        self.partial |= stats.partial;
        for warning in stats.warnings {
            if !self.warnings.contains(&warning) {
                self.warnings.push(warning);
            }
        }
        self.accounting = self.accounting.saturating_add(&stats.accounting);
        self.phases = combine_phase_accounting(&self.phases, &stats.phase_accounting);
        self.estimate = self.estimate.saturating_add(&stats.estimate);
        self.lanes.extend(stats.resolved);
        self.asked_remotes |= stats.asked_remotes;
        self.strategy = merge_plan_class(self.strategy, stats.io_shape.plan_class);
    }

    fn coverage(&self) -> Coverage {
        coverage_of(self.partial, &self.warnings)
    }

    fn read(&self) -> Read<'_> {
        Read {
            lanes: &self.lanes,
            coverage: receipt::coverage(&self.coverage()),
            strategy: self.strategy,
            kept: &self.phases,
        }
    }
}

async fn resolve_matched_series(
    engine: &QueryEngine,
    tenant_hash: TenantHash,
    request: &MetadataRequest,
    deadline: Duration,
    budgets: &RequestBudgets,
) -> Result<ResolvedSeries, QueryError> {
    // The wall deadline is a per-query budget (docs/query-engine.md
    // "Budgets"), and one metadata request is one query. Convert the duration
    // into a single absolute instant computed once here, then hand each
    // resolve_series call only the time still remaining. Without this, each
    // match[] selector would be granted the full `deadline` afresh, so N
    // selectors would get N times the documented budget with no aggregate cap.
    // Each call also gets the request's entry `now_ns` and whole `deadline`,
    // so the wall clock deadline its distributed and federated reads carry is
    // the same `now_ns + deadline` for every selector, not one counted from
    // the selector's own start.
    let request_deadline = tokio::time::Instant::now() + deadline;

    let mut resolved = ResolvedSeries::new();

    if request.selectors.is_empty() {
        let remaining = remaining_budget(request_deadline, deadline)?;
        let (series, stats) = engine
            .resolve_series_within(
                tenant_hash,
                &[],
                request.window,
                &request.min_tokens,
                request.now_ns,
                deadline,
                remaining,
                Some(budgets),
            )
            .await?;
        resolved.absorb(stats);
        resolved.series = series;
        return Ok(resolved);
    }

    // Deliberate deviation: each match[] selector resolves its own snapshot
    // independently, rather than one shared snapshot for the whole request. The
    // shared wall budget above is orthogonal to that: snapshots stay
    // per-selector, but all selectors draw down one deadline.
    //
    // Per-selector segment stats are not surfaced on this path: the
    // labels/label_values/series endpoints have no established response
    // envelope for it (only the value-bearing endpoints do), and aggregating
    // per-selector counts here would double count segments any two selectors
    // both matched.
    let mut by_id: HashMap<SeriesId, LabelSet> = HashMap::new();
    for selector in &request.selectors {
        let matchers: Vec<LabelMatcher> = parse_match_selector(selector)?;
        let remaining = remaining_budget(request_deadline, deadline)?;
        let (series, stats) = engine
            .resolve_series_within(
                tenant_hash,
                &matchers,
                request.window,
                &request.min_tokens,
                request.now_ns,
                deadline,
                remaining,
                Some(budgets),
            )
            .await?;
        resolved.absorb(stats);
        for (id, labels) in series {
            by_id.entry(id).or_insert(labels);
        }
    }
    resolved.series = by_id.into_iter().collect();
    Ok(resolved)
}

/// Time left in the shared request wall budget, or a `DeadlineExceeded` error
/// once it is spent. `configured` is the whole-request budget and is reported
/// in the error so the client sees the query's deadline, not the residual slice
/// handed to the last selector.
fn remaining_budget(
    request_deadline: tokio::time::Instant,
    configured: Duration,
) -> Result<Duration, QueryError> {
    let remaining = request_deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return Err(QueryError::DeadlineExceeded {
            deadline: configured,
        });
    }
    Ok(remaining)
}

/// Merge the federation fan-out's partial-coverage warnings (ADR-0071) into the
/// top-level `warnings` array alongside the evaluator's own annotations, so a
/// `skip_unavailable=true` federated query returns a response a client can tell
/// is partial and that names the skipped cluster. These are already redacted at
/// the federation seam: they name the operator-facing cluster only, never its
/// endpoint or transport error text.
fn merge_annotations(annotations: Annotations, stats: &QueryStats) -> (Vec<String>, Vec<String>) {
    let (mut warnings, infos) = annotations.into_parts();
    for w in &stats.warnings {
        if !warnings.contains(w) {
            warnings.push(w.clone());
        }
    }
    (warnings, infos)
}

/// Step 4 for one operation: fold the usage record before the outcome is turned
/// into anything else.
///
/// `cost_of` reads the success value's counters; a failure has none, so its
/// spend comes from the guard's live handle instead. Every caller runs this
/// before its `audit`, its `?`, and its consent gate, which is what makes "the
/// usage record exists even when the request ends as an error" mechanical
/// rather than remembered.
fn finish_usage<T>(
    guard: UsageGuard,
    result: &Result<T, ApiError>,
    cost_of: impl FnOnce(&T) -> (QueryAccountingSnapshot, CostEstimate),
) {
    match result {
        Ok(value) => {
            let (accounting, estimate) = cost_of(value);
            guard.finish(UsageStatus::Success, &accounting, &estimate);
        }
        Err(err) => guard.finish_failed(usage_status_of(err)),
    }
}

/// The usage status a failed operation records. A wall-deadline trip is a
/// [`UsageStatus::Timeout`]; every other failure is a [`UsageStatus::Error`].
/// The cost recorded alongside it is read from the live handle, not derived
/// from the error, so a deadline carries the requests and bytes the query
/// actually issued.
pub fn usage_status_of(err: &ApiError) -> UsageStatus {
    match err {
        ApiError::Timeout(_) => UsageStatus::Timeout,
        _ => UsageStatus::Error,
    }
}

/// The zero cost estimate. [`CostEstimate`] has no zero value of its own: an
/// estimate is only ever a real resolved snapshot's (ADR-0044), so a path with
/// no successful resolve folds this instead.
pub fn zero_estimate() -> CostEstimate {
    CostEstimate::new(0, 0, 0, 0, 0)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use ravel_tenant_resolve::{Principal, Subject, SubjectSource};
    use ravel_types::TenantId;

    #[test]
    fn audit_subject_copies_the_value_and_each_sources_wire_name() {
        for (source, wire) in [
            (SubjectSource::StaticToken, "static_token"),
            (SubjectSource::Oidc, "oidc"),
            (SubjectSource::Mtls, "mtls"),
        ] {
            let mut principal = Principal::tenant_only(TenantId::new("acme".to_string()));
            principal.subject = Some(Subject::new(source, "alice").expect("subject"));
            assert_eq!(
                audit_subject(&principal),
                Some(AuditSubject {
                    value: "alice".to_string(),
                    source: wire.to_string(),
                }),
                "{source:?}"
            );
        }
    }

    #[test]
    fn audit_subject_is_none_for_a_principal_without_one() {
        let principal = Principal::tenant_only(TenantId::new("acme".to_string()));
        assert_eq!(audit_subject(&principal), None);
    }

    /// A sink that keeps nothing and says that it records, unlike
    /// [`ravel_maintain::NoopQueryAuditSink`].
    struct RecordingSink;

    #[async_trait::async_trait]
    impl QueryAuditSink for RecordingSink {
        async fn submit(&self, _event: AuditEvent) -> Result<(), ravel_maintain::MaintainError> {
            Ok(())
        }
    }

    /// The copy of the resolved set and the second plan of the query are made
    /// for a receipt, so a sink that records nothing pays for neither, on any
    /// of the three operations.
    #[tokio::test]
    async fn a_sink_that_records_nothing_costs_no_receipt_work() {
        use crate::engine::receipt_work;

        let store: Arc<dyn ravel_object_store::ObjectStoreBackend> =
            Arc::new(ravel_object_store::memory::MemoryStore::new());
        let catalog = ravel_catalog::Catalog::new(
            Arc::clone(&store),
            ravel_catalog::CatalogConfig::default(),
        )
        .expect("catalog");
        let engine = QueryEngine::new(Arc::new(catalog), store, EngineConfig::default());
        let tenant_hash = TenantId::new("acme").hash();
        let deadline = Duration::from_secs(30);
        let now_ms = 3_600_000;
        let sinks: [(Arc<dyn QueryAuditSink>, usize); 2] = [
            (Arc::new(RecordingSink), 1),
            (Arc::new(ravel_maintain::NoopQueryAuditSink), 0),
        ];
        for (audit_sink, each) in sinks {
            assert_eq!(audit_sink.records(), each == 1);
            let controls = QueryControls {
                admission: Arc::new(QueryAdmissionController::new(
                    crate::QueryConcurrencyLimit::Bounded(4),
                )),
                cost_recorder: Arc::new(ravel_types::accounting::NoopQueryCostRecorder),
                usage_sink: Arc::new(NoopQueryUsageSink),
                audit_sink,
                requested_budgets: None,
            };
            receipt_work::take();

            // One lane for each signal the query reads.
            let query = "up or ravel_log_lines".to_string();
            let request = InstantRequest {
                query: query.clone(),
                time_ms: now_ms,
                min_tokens: Vec::new(),
                deadline,
                allow_partial: false,
                now_ns: ms_to_ns(now_ms),
                budgets: None,
            };
            let answer = promql_instant(&controls, &engine, tenant_hash, None, &request)
                .await
                .expect("instant");
            assert_eq!(answer.stats.resolved.len(), 2 * each);
            assert_eq!(receipt_work::take(), (2 * each, each), "instant");

            let request = RangeRequest {
                query,
                start_ms: now_ms - 60_000,
                end_ms: now_ms,
                step_ms: 30_000,
                min_tokens: Vec::new(),
                deadline,
                allow_partial: false,
                now_ns: ms_to_ns(now_ms),
                budgets: None,
            };
            let answer = promql_range(&controls, &engine, tenant_hash, None, &request)
                .await
                .expect("range");
            assert_eq!(answer.stats.resolved.len(), 2 * each);
            assert_eq!(receipt_work::take(), (2 * each, each), "range");

            // A metadata call has its window from the request.
            let request = MetadataRequest {
                selectors: vec!["up".to_string()],
                window: TimeRange {
                    start_ns: 0,
                    end_ns: ms_to_ns(now_ms),
                },
                min_tokens: Vec::new(),
                deadline,
                allow_partial: false,
                now_ns: ms_to_ns(now_ms),
                budgets: None,
            };
            series(&controls, &engine, tenant_hash, None, &request)
                .await
                .expect("series");
            assert_eq!(receipt_work::take(), (each, 0), "series");
        }
    }
}
