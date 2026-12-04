//! The diagnostic records PromQL queries leave in this process, and
//! `GET /api/v1/query_diagnostics/{query_id}`, which reads one back
//! (ADR-4802 decision 1, "Where it is kept").
//!
//! # What is kept
//!
//! Every `/api/v1/query` and `/api/v1/query_range` request that passes
//! admission hands one [`QueryDiagnosticRecord`] to [`QueryDiagnostics`],
//! the sink [`crate::start`] installs on both PromQL listeners. A request
//! refused before admission, the metadata routes, and the callers that run
//! PromQL without a trace (the `QueryService` and the MCP backend) leave no
//! record.
//!
//! # The ring
//!
//! Records are held in a bounded ring in this process's memory. The ring has
//! `max_bytes / 16384` slots (`--query-diagnostics-max-bytes`, default
//! 8 MiB, so 512 slots); a slot holds one serialized record of at most
//! [`MAX_DIAGNOSTIC_RECORD_BYTES`], so the record bytes held never exceed
//! `max_bytes`. A record over that size is not stored. `0` turns the ring
//! off. Memory is taken as records arrive, up to that bound plus the maps
//! that index the records; nothing is allocated at start. None of it is
//! charged to the process memory budget or to any tenant's query budget.
//!
//! A record is keyed by the pair (tenant hash, query id). Inserting a key
//! that is already held replaces its record. When the ring is full, the
//! oldest record of the tenant that holds the most records is evicted, ties
//! going to the tenant whose oldest record is older. With one tenant that is
//! oldest-first eviction. With several, a tenant loses a record only while
//! it holds the most, a tie included, so with `k` tenants active each keeps
//! about `capacity / k` of its newest records. That bound is derived from
//! the rule, not guaranteed: a tie can leave a tenant one record below its
//! share.
//!
//! The ring is not durable. It is lost when the process restarts, nothing
//! recovers it, and each process serves only the records of the queries it
//! ran: in a fan-out deployment, the coordinator that answered the request.
//!
//! # The endpoint and its tenancy
//!
//! The route resolves the caller with the same resolver the query routes of
//! its listener use, and a credential that does not resolve gets the same
//! 401. The lookup key is the caller's tenant hash and the full 16-byte id,
//! so a caller can only ever be served a record its own tenant's query left.
//! Another tenant's id, an unknown id, an evicted id, and any id while the
//! ring is off all get one 404 with one body, so the answer does not tell a
//! caller whether some other tenant used an id. There is no listing and no
//! prefix match. A path segment that is not 32 hex digits or the dashed
//! `8-4-4-4-12` form is a 400 that does not echo the input.
//!
//! # The log line
//!
//! A record whose status is `timeout`, `canceled` or `error`, and an `ok`
//! record whose `timings.wallMs` is at or above
//! `--query-diagnostics-slow-threshold` (default 10 s), is logged at INFO
//! under this module's target with the message `promql query diagnostic`.
//! The line carries the query id, the tenant hash, the endpoint, the status,
//! the error type, the stage in flight and its time, the wall time, the
//! count of lines suppressed before it, and the record as compact JSON. It
//! never carries query text, a label, a tenant name or an error message,
//! because the record holds none. At most
//! [`QUERY_DIAGNOSTIC_LOG_LINES_PER_SECOND`] lines are written per fixed
//! one-second window; a line over that is counted, not written, and the next
//! line written reports the count. A record kept out of the log is still
//! stored in the ring.
//!
//! # The stage histogram
//!
//! The sink [`crate::start`] installs also observes every record into the
//! `ravel_query_stage_seconds` histogram family on `/metrics`
//! ([`QueryDiagnostics::with_stage_metrics`]): each record observes all eight
//! [`PromqlStage`]s once under its [`PromqlOutcome`], a stage it did not reach
//! observing 0, so a stage's count per outcome is the number of records with
//! that outcome. The figures are read from the record's JSON; a record whose
//! JSON lacks one of the eight, or holds something other than a number there,
//! observes nothing.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use parking_lot::Mutex;
use ravel_cpu_gate::{InstantClock, MonotonicClock};
use ravel_query::http::{TenantResolver, UsageStatus};
use ravel_query::{
    MAX_DIAGNOSTIC_RECORD_BYTES, QueryDiagnosticRecord, QueryDiagnosticSink, parse_query_id,
};
use ravel_types::TenantHash;
use serde_json::Value;

use crate::config::QueryDiagnosticsConfig;
use crate::metrics::QueryAccountingMetrics;
use crate::service::{ApiError, authenticate};

/// The route that serves one record by its query id.
pub const ROUTE: &str = "/api/v1/query_diagnostics/{query_id}";

/// `--query-diagnostics-max-bytes` when unset: 512 slots.
pub const DEFAULT_QUERY_DIAGNOSTICS_MAX_BYTES: u64 = 8 * 1024 * 1024;

/// The smallest nonzero `--query-diagnostics-max-bytes`: one slot.
pub const MIN_QUERY_DIAGNOSTICS_MAX_BYTES: u64 = MAX_DIAGNOSTIC_RECORD_BYTES as u64;

/// The largest `--query-diagnostics-max-bytes`: 1 GiB, 65,536 slots.
pub const MAX_QUERY_DIAGNOSTICS_MAX_BYTES: u64 = 1024 * 1024 * 1024;

/// `--query-diagnostics-slow-threshold` when unset.
pub const DEFAULT_QUERY_DIAGNOSTICS_SLOW_THRESHOLD: Duration = Duration::from_secs(10);

/// The most diagnostic log lines written in one fixed one-second window.
pub const QUERY_DIAGNOSTIC_LOG_LINES_PER_SECOND: u32 = 10;

/// The message every diagnostic log line carries.
pub const LOG_MESSAGE: &str = "promql query diagnostic";

const NOT_FOUND_MESSAGE: &str = "no diagnostic record for this query id in this process";

const BAD_ID_MESSAGE: &str =
    "query id must be 32 hex digits or the dashed 8-4-4-4-12 form of the same";

const NANOS_PER_SECOND: u64 = 1_000_000_000;

const NANOS_PER_MILLI: u64 = 1_000_000;

/// The upper bounds, inclusive, of the `ravel_query_stage_seconds` buckets in
/// milliseconds, below the `+Inf` bucket. The top bound, 120 s, is the harness
/// deadline of ADR-4802's measurement runs. The server's default deadline is
/// 660 s (`--gc-max-query-duration` unset), so at the default a stage longer
/// than 120 s counts only in `+Inf`.
pub const QUERY_STAGE_BUCKET_BOUNDS_MS: [u64; 12] = [
    5, 25, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 120000,
];

/// The `ravel_query_stage_seconds` buckets per series: one per bound plus
/// `+Inf`.
pub const QUERY_STAGE_BUCKET_COUNT: usize = QUERY_STAGE_BUCKET_BOUNDS_MS.len() + 1;

/// The `stage` label of `ravel_query_stage_seconds`: the seven stages of a
/// record's `timings.stages`, and `other`, its `timings.otherMs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromqlStage {
    Admission,
    Resolve,
    Fetch,
    Fold,
    Evaluate,
    Audit,
    Encode,
    Other,
}

impl PromqlStage {
    /// Every stage, in render order.
    pub const ALL: [PromqlStage; 8] = [
        PromqlStage::Admission,
        PromqlStage::Resolve,
        PromqlStage::Fetch,
        PromqlStage::Fold,
        PromqlStage::Evaluate,
        PromqlStage::Audit,
        PromqlStage::Encode,
        PromqlStage::Other,
    ];

    /// The label value.
    pub fn name(self) -> &'static str {
        match self {
            PromqlStage::Admission => "admission",
            PromqlStage::Resolve => "resolve",
            PromqlStage::Fetch => "fetch",
            PromqlStage::Fold => "fold",
            PromqlStage::Evaluate => "evaluate",
            PromqlStage::Audit => "audit",
            PromqlStage::Encode => "encode",
            PromqlStage::Other => "other",
        }
    }

    /// The stage's position in [`PromqlStage::ALL`].
    pub fn index(self) -> usize {
        self as usize
    }

    /// Where the record's JSON holds this stage's milliseconds.
    fn json_path(self) -> &'static [&'static str] {
        match self {
            PromqlStage::Admission => &["timings", "stages", "admissionMs"],
            PromqlStage::Resolve => &["timings", "stages", "resolveMs"],
            PromqlStage::Fetch => &["timings", "stages", "fetchMs"],
            PromqlStage::Fold => &["timings", "stages", "foldMs"],
            PromqlStage::Evaluate => &["timings", "stages", "evaluateMs"],
            PromqlStage::Audit => &["timings", "stages", "auditMs"],
            PromqlStage::Encode => &["timings", "stages", "encodeMs"],
            PromqlStage::Other => &["timings", "otherMs"],
        }
    }
}

/// The `outcome` label of `ravel_query_stage_seconds`: the record's status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromqlOutcome {
    Ok,
    Error,
    Timeout,
    Canceled,
}

impl PromqlOutcome {
    /// Every outcome, in render order.
    pub const ALL: [PromqlOutcome; 4] = [
        PromqlOutcome::Ok,
        PromqlOutcome::Error,
        PromqlOutcome::Timeout,
        PromqlOutcome::Canceled,
    ];

    /// The label value, the record's `status` spelling.
    pub fn name(self) -> &'static str {
        match self {
            PromqlOutcome::Ok => "ok",
            PromqlOutcome::Error => "error",
            PromqlOutcome::Timeout => "timeout",
            PromqlOutcome::Canceled => "canceled",
        }
    }

    /// The outcome's position in [`PromqlOutcome::ALL`].
    pub fn index(self) -> usize {
        self as usize
    }

    /// The outcome of a record with `status`.
    pub fn of(status: UsageStatus) -> PromqlOutcome {
        match status {
            UsageStatus::Success => PromqlOutcome::Ok,
            UsageStatus::Error => PromqlOutcome::Error,
            UsageStatus::Timeout => PromqlOutcome::Timeout,
            UsageStatus::Canceled => PromqlOutcome::Canceled,
        }
    }
}

/// The number of [`PromqlStage`] values, the size of every per-stage array.
pub const PROMQL_STAGE_COUNT: usize = PromqlStage::ALL.len();

/// The number of [`PromqlOutcome`] values, the size of every per-outcome
/// array.
pub const PROMQL_OUTCOME_COUNT: usize = PromqlOutcome::ALL.len();

/// Fractional milliseconds as whole nanoseconds, rounded; a negative or
/// non-finite value reads 0.
pub(crate) fn stage_ms_to_nanos(ms: f64) -> u64 {
    if !ms.is_finite() || ms <= 0.0 {
        return 0;
    }
    (ms * NANOS_PER_MILLI as f64).round() as u64
}

/// The bucket `nanos` lands in: the first whose bound it does not exceed, or
/// the `+Inf` bucket past the last.
pub(crate) fn stage_bucket(nanos: u64) -> usize {
    QUERY_STAGE_BUCKET_BOUNDS_MS
        .iter()
        .position(|bound| nanos <= bound.saturating_mul(NANOS_PER_MILLI))
        .unwrap_or(QUERY_STAGE_BUCKET_BOUNDS_MS.len())
}

/// The `le` value of bucket `index`: its bound in seconds, or `+Inf`.
pub(crate) fn stage_bucket_le(index: usize) -> String {
    match QUERY_STAGE_BUCKET_BOUNDS_MS.get(index) {
        Some(bound) => (*bound as f64 / 1000.0).to_string(),
        None => "+Inf".to_string(),
    }
}

/// The eight stage figures of a record's JSON in nanoseconds, in
/// [`PromqlStage::ALL`] order; `None` when any is missing or not a number.
pub(crate) fn stage_nanos(record: &Value) -> Option<[u64; PROMQL_STAGE_COUNT]> {
    let mut nanos = [0u64; PROMQL_STAGE_COUNT];
    for (slot, stage) in nanos.iter_mut().zip(PromqlStage::ALL) {
        let mut value = Some(record);
        for key in stage.json_path() {
            value = value.and_then(|v| v.get(*key));
        }
        *slot = stage_ms_to_nanos(value.and_then(Value::as_f64)?);
    }
    Some(nanos)
}

type RingKey = (TenantHash, [u8; 16]);

/// The records, keyed by (tenant hash, query id), and each tenant's keys in
/// insertion order. Both are kept under one lock and always agree.
#[derive(Default)]
struct Ring {
    capacity: usize,
    next_seq: u64,
    entries: HashMap<RingKey, (u64, Arc<[u8]>)>,
    per_tenant: HashMap<TenantHash, VecDeque<(u64, [u8; 16])>>,
}

impl Ring {
    fn with_capacity(capacity: usize) -> Ring {
        Ring {
            capacity,
            ..Ring::default()
        }
    }

    fn insert(&mut self, tenant: TenantHash, id: [u8; 16], body: Arc<[u8]>) {
        if self.capacity == 0 || body.len() > MAX_DIAGNOSTIC_RECORD_BYTES {
            return;
        }
        if let Some((seq, _)) = self.entries.remove(&(tenant, id)) {
            self.forget(tenant, seq);
        }
        while self.entries.len() >= self.capacity {
            if !self.evict_one() {
                break;
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.entries.insert((tenant, id), (seq, body));
        self.per_tenant
            .entry(tenant)
            .or_default()
            .push_back((seq, id));
    }

    fn lookup(&self, tenant: TenantHash, id: [u8; 16]) -> Option<Arc<[u8]>> {
        self.entries
            .get(&(tenant, id))
            .map(|(_, body)| Arc::clone(body))
    }

    /// Drops `seq` from `tenant`'s queue, and the queue once it is empty.
    fn forget(&mut self, tenant: TenantHash, seq: u64) {
        if let Some(queue) = self.per_tenant.get_mut(&tenant) {
            queue.retain(|(held, _)| *held != seq);
            if queue.is_empty() {
                self.per_tenant.remove(&tenant);
            }
        }
    }

    /// Evicts the oldest record of the tenant holding the most records, ties
    /// to the tenant whose oldest record is older. `false` when nothing is
    /// held.
    fn evict_one(&mut self) -> bool {
        let victim = self
            .per_tenant
            .iter()
            .max_by(|(_, a), (_, b)| {
                let oldest_a = a.front().map_or(u64::MAX, |(seq, _)| *seq);
                let oldest_b = b.front().map_or(u64::MAX, |(seq, _)| *seq);
                a.len().cmp(&b.len()).then_with(|| oldest_b.cmp(&oldest_a))
            })
            .map(|(tenant, _)| *tenant);
        let Some(tenant) = victim else {
            return false;
        };
        let popped = self
            .per_tenant
            .get_mut(&tenant)
            .and_then(VecDeque::pop_front);
        if self.per_tenant.get(&tenant).is_some_and(VecDeque::is_empty) {
            self.per_tenant.remove(&tenant);
        }
        match popped {
            Some((_, id)) => {
                self.entries.remove(&(tenant, id));
                true
            }
            None => false,
        }
    }

    /// Test-only: the map and the per-tenant queues hold the same keys with
    /// the same sequence numbers, and each queue is in insertion order.
    #[cfg(test)]
    fn check_consistent(&self) -> Result<(), String> {
        let mut queued = 0usize;
        for (tenant, queue) in &self.per_tenant {
            if queue.is_empty() {
                return Err(format!("empty queue kept for {}", tenant.to_hex()));
            }
            let mut previous: Option<u64> = None;
            for (seq, id) in queue {
                if previous.is_some_and(|p| p >= *seq) {
                    return Err(format!("queue of {} out of order", tenant.to_hex()));
                }
                previous = Some(*seq);
                match self.entries.get(&(*tenant, *id)) {
                    Some((held, _)) if held == seq => {}
                    other => {
                        return Err(format!(
                            "queue entry {seq} of {} maps to {:?}",
                            tenant.to_hex(),
                            other.map(|(held, _)| held)
                        ));
                    }
                }
                queued += 1;
            }
        }
        if queued != self.entries.len() {
            return Err(format!(
                "{queued} queued keys against {} entries",
                self.entries.len()
            ));
        }
        Ok(())
    }
}

/// At most [`QUERY_DIAGNOSTIC_LOG_LINES_PER_SECOND`] lines per fixed
/// one-second window of the injected clock.
struct LogLimiter {
    clock: Arc<dyn MonotonicClock>,
    state: Mutex<LimiterState>,
}

#[derive(Default)]
struct LimiterState {
    window: u64,
    written: u32,
    suppressed: u64,
}

impl LogLimiter {
    fn new(clock: Arc<dyn MonotonicClock>) -> LogLimiter {
        LogLimiter {
            clock,
            state: Mutex::new(LimiterState::default()),
        }
    }

    /// `Some(n)` when a line may be written now, `n` being the lines
    /// suppressed since the last one written; `None` when this line is
    /// suppressed and counted.
    fn admit(&self) -> Option<u64> {
        let window = self.clock.now_nanos() / NANOS_PER_SECOND;
        let mut state = self.state.lock();
        if state.window != window {
            state.window = window;
            state.written = 0;
        }
        if state.written < QUERY_DIAGNOSTIC_LOG_LINES_PER_SECOND {
            state.written = state.written.saturating_add(1);
            Some(std::mem::take(&mut state.suppressed))
        } else {
            state.suppressed = state.suppressed.saturating_add(1);
            None
        }
    }
}

/// This process's diagnostic records: the ring the endpoint reads and the
/// rate-limited log line. Installed on both PromQL `AppState`s as their
/// [`QueryDiagnosticSink`].
pub struct QueryDiagnostics {
    ring: Mutex<Ring>,
    capacity: usize,
    slow_threshold: Duration,
    limiter: LogLimiter,
    stage_metrics: Option<Arc<QueryAccountingMetrics>>,
}

impl QueryDiagnostics {
    /// A sink sized by `config`, rate-limiting its log on the wall clock.
    pub fn new(config: QueryDiagnosticsConfig) -> QueryDiagnostics {
        QueryDiagnostics::with_clock(config, Arc::new(InstantClock::new()))
    }

    /// [`QueryDiagnostics::new`] with the clock the log rate limit reads.
    pub fn with_clock(
        config: QueryDiagnosticsConfig,
        clock: Arc<dyn MonotonicClock>,
    ) -> QueryDiagnostics {
        let capacity = capacity_for(config.max_bytes);
        QueryDiagnostics {
            ring: Mutex::new(Ring::with_capacity(capacity)),
            capacity,
            slow_threshold: config.slow_threshold,
            limiter: LogLimiter::new(clock),
            stage_metrics: None,
        }
    }

    /// This sink, also observing every record's stage times into `metrics`'s
    /// `ravel_query_stage_seconds` family. A sink built without it observes
    /// nothing.
    #[must_use]
    pub fn with_stage_metrics(self, metrics: Arc<QueryAccountingMetrics>) -> QueryDiagnostics {
        QueryDiagnostics {
            stage_metrics: Some(metrics),
            ..self
        }
    }

    /// The ring's size in records.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The serialized record `tenant`'s query `id` left, if this process
    /// still holds it.
    pub fn lookup(&self, tenant: TenantHash, id: [u8; 16]) -> Option<Arc<[u8]>> {
        self.ring.lock().lookup(tenant, id)
    }

    fn insert(&self, tenant: TenantHash, id: [u8; 16], body: Arc<[u8]>) {
        self.ring.lock().insert(tenant, id, body);
    }

    fn should_log(&self, status: UsageStatus, record: &Value) -> bool {
        match status {
            UsageStatus::Success => {
                let wall_ms = record
                    .get("timings")
                    .and_then(|timings| timings.get("wallMs"))
                    .and_then(Value::as_f64);
                let threshold_ms = self.slow_threshold.as_secs_f64() * 1000.0;
                wall_ms.is_some_and(|wall| wall >= threshold_ms)
            }
            UsageStatus::Error | UsageStatus::Timeout | UsageStatus::Canceled => true,
        }
    }
}

impl QueryDiagnosticSink for QueryDiagnostics {
    fn record(&self, record: QueryDiagnosticRecord) {
        let json = record.to_json();
        if let Some(metrics) = &self.stage_metrics
            && let Some(nanos) = stage_nanos(&json)
        {
            metrics.observe_promql_stages(PromqlOutcome::of(record.status()), &nanos);
        }
        let admitted = if self.should_log(record.status(), &json) {
            self.limiter.admit()
        } else {
            None
        };
        if admitted.is_none() && self.capacity == 0 {
            return;
        }
        let body = serde_json::to_vec(&json).ok();
        if let Some(suppressed) = admitted {
            write_log_line(&json, body.as_deref(), suppressed);
        }
        if let Some(body) = body {
            self.insert(record.tenant_hash(), record.query_id(), Arc::from(body));
        }
    }
}

/// Ring slots for a byte bound: one per [`MAX_DIAGNOSTIC_RECORD_BYTES`],
/// rounded down.
fn capacity_for(max_bytes: u64) -> usize {
    let slots = max_bytes / MAX_DIAGNOSTIC_RECORD_BYTES as u64;
    usize::try_from(slots).unwrap_or(usize::MAX)
}

/// One field of the record as the log line renders it: a string bare, `null`
/// as the word, anything else as its JSON.
fn field(record: &Value, path: &[&str]) -> String {
    let mut value = Some(record);
    for key in path {
        value = value.and_then(|v| v.get(*key));
    }
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
        None => "null".to_string(),
    }
}

fn write_log_line(record: &Value, body: Option<&[u8]>, suppressed: u64) {
    let compact = body
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .unwrap_or("null");
    tracing::info!(
        query_id = %field(record, &["queryId"]),
        tenant = %field(record, &["tenant"]),
        endpoint = %field(record, &["endpoint"]),
        status = %field(record, &["status"]),
        error_type = %field(record, &["errorType"]),
        in_flight_stage = %field(record, &["inFlightStage"]),
        in_flight_ms = %field(record, &["inFlightMs"]),
        wall_ms = %field(record, &["timings", "wallMs"]),
        suppressed,
        record = %compact,
        "{LOG_MESSAGE}"
    );
}

#[derive(Clone)]
struct RouteState {
    diagnostics: Arc<QueryDiagnostics>,
    tenant_resolver: Arc<dyn TenantResolver>,
}

/// The `GET /api/v1/query_diagnostics/{query_id}` router for one listener,
/// resolving callers with that listener's `tenant_resolver`.
pub fn router(
    diagnostics: Arc<QueryDiagnostics>,
    tenant_resolver: Arc<dyn TenantResolver>,
) -> Router {
    Router::new()
        .route(ROUTE, get(handle_lookup))
        .with_state(RouteState {
            diagnostics,
            tenant_resolver,
        })
}

async fn handle_lookup(
    State(state): State<RouteState>,
    headers: HeaderMap,
    query_id: Result<Path<String>, PathRejection>,
) -> Response {
    let tenant = match authenticate(state.tenant_resolver.as_ref(), &headers) {
        Ok(tenant) => tenant,
        Err(err) => return ApiError::from(err).into_response(),
    };
    let Some(id) = query_id
        .ok()
        .and_then(|Path(raw)| parse_query_id(raw.as_str()))
    else {
        return ApiError::bad_request(BAD_ID_MESSAGE.to_string()).into_response();
    };
    let Some(record) = state.diagnostics.lookup(tenant, id) else {
        return ApiError {
            status: StatusCode::NOT_FOUND,
            error_type: "not_found",
            message: NOT_FOUND_MESSAGE.to_string(),
        }
        .into_response();
    };
    const HEAD: &[u8] = b"{\"status\":\"success\",\"data\":";
    let mut body = Vec::with_capacity(HEAD.len().saturating_add(record.len()).saturating_add(1));
    body.extend_from_slice(HEAD);
    body.extend_from_slice(&record);
    body.push(b'}');
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Body::from(body),
    )
        .into_response()
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use axum::http::Request;
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_query::http::StaticBearerTokenResolver;
    use ravel_query::{GetLimiter, QueryAdmissionController, QueryConcurrencyLimit, query_id_hex};
    use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
    use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};
    use tower::ServiceExt;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;
    use crate::metrics::QueryAccountingMetrics;

    const ACME: &str = "acme-token";
    const BETA: &str = "beta-token";
    /// `1 + 1`, percent-encoded: a bare `+` decodes to a space.
    const ONE_PLUS_ONE: &str = "1%20%2B%201";

    fn tenant(name: &str) -> TenantHash {
        TenantId::new(name).hash()
    }

    fn id(n: u128) -> [u8; 16] {
        (0x5eed_0000_0000_0000_0000_0000_0000_0000u128 + n).to_be_bytes()
    }

    fn body_of(len: usize, tag: u8) -> Arc<[u8]> {
        Arc::from(vec![tag; len])
    }

    fn config(max_bytes: u64, slow_threshold: Duration) -> QueryDiagnosticsConfig {
        QueryDiagnosticsConfig {
            max_bytes,
            slow_threshold,
        }
    }

    #[test]
    fn ring_capacity_is_one_slot_per_16_kib_rounded_down() {
        assert_eq!(capacity_for(8_388_608), 512);
        assert_eq!(capacity_for(16_384), 1);
        assert_eq!(capacity_for(32_767), 1);
        assert_eq!(capacity_for(0), 0);
        let off = QueryDiagnostics::new(config(0, Duration::ZERO));
        assert_eq!(off.capacity(), 0);
        off.insert(tenant("a"), id(1), body_of(10, 1));
        assert!(off.lookup(tenant("a"), id(1)).is_none());
        assert_eq!(off.ring.lock().entries.len(), 0);
    }

    #[test]
    fn one_tenant_evicts_oldest_first_and_latest_wins() {
        let diagnostics = QueryDiagnostics::new(QueryDiagnosticsConfig::default());
        assert_eq!(diagnostics.capacity(), 512);
        let a = tenant("a");
        for n in 1..=513u128 {
            diagnostics.insert(a, id(n), body_of(8, 1));
        }
        assert!(diagnostics.lookup(a, id(1)).is_none(), "id 1 is evicted");
        for n in 2..=513u128 {
            assert!(diagnostics.lookup(a, id(n)).is_some(), "id {n} is held");
        }

        let mut ring = Ring::with_capacity(4);
        ring.insert(a, id(7), body_of(3, 1));
        ring.insert(a, id(7), body_of(5, 2));
        assert_eq!(ring.entries.len(), 1);
        assert_eq!(ring.per_tenant.get(&a).map(VecDeque::len), Some(1));
        assert_eq!(&*ring.lookup(a, id(7)).expect("held"), &[2u8; 5][..]);
        ring.check_consistent().expect("consistent");
    }

    #[test]
    fn a_body_over_16_kib_is_not_stored_and_evicts_nothing() {
        let a = tenant("a");
        let mut ring = Ring::with_capacity(1);
        ring.insert(a, id(1), body_of(MAX_DIAGNOSTIC_RECORD_BYTES, 1));
        ring.insert(a, id(2), body_of(MAX_DIAGNOSTIC_RECORD_BYTES + 1, 2));
        assert!(ring.lookup(a, id(2)).is_none());
        assert!(
            ring.lookup(a, id(1)).is_some(),
            "the full ring evicted nothing"
        );
        ring.check_consistent().expect("consistent");
    }

    #[test]
    fn a_full_ring_evicts_from_the_tenant_holding_the_most() {
        let (a, b) = (tenant("a"), tenant("b"));
        let mut ring = Ring::with_capacity(4);
        for n in 1..=4u128 {
            ring.insert(a, id(n), body_of(4, 1));
        }
        ring.insert(b, id(101), body_of(4, 2));
        ring.insert(b, id(102), body_of(4, 2));
        let held = |ring: &Ring| -> Vec<(bool, u128)> {
            let mut keys: Vec<(bool, u128)> = ring
                .entries
                .keys()
                .map(|(t, i)| (*t == b, u128::from_be_bytes(*i) & 0xffff))
                .collect();
            keys.sort_unstable();
            keys
        };
        assert_eq!(
            held(&ring),
            vec![(false, 3), (false, 4), (true, 101), (true, 102)],
            "A's two oldest go first"
        );
        ring.insert(b, id(103), body_of(4, 2));
        assert_eq!(
            held(&ring),
            vec![(false, 4), (true, 101), (true, 102), (true, 103)],
            "a tie at two each evicts the tenant whose oldest is older: a3"
        );
        // Every eviction above also evicted the globally oldest record. Here
        // the two rules part: a4 is the oldest record held, but B holds three
        // to A's one, so B's oldest, b1, goes.
        ring.insert(a, id(5), body_of(4, 1));
        assert_eq!(
            held(&ring),
            vec![(false, 4), (false, 5), (true, 102), (true, 103)],
            "the tenant holding the most loses its oldest, not the oldest overall"
        );
        ring.check_consistent().expect("consistent");
    }

    #[test]
    fn concurrent_inserts_keep_the_map_and_the_queues_in_step() {
        let diagnostics = Arc::new(QueryDiagnostics::new(config(64 * 16_384, Duration::ZERO)));
        let threads: Vec<_> = (0..8u128)
            .map(|thread| {
                let diagnostics = Arc::clone(&diagnostics);
                std::thread::spawn(move || {
                    let owner = tenant(&format!("t{}", thread % 4));
                    for n in 0..1_000u128 {
                        let key = id(thread * 10_000 + n);
                        diagnostics.insert(owner, key, Arc::from(key.to_vec()));
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("insert thread");
        }
        let ring = diagnostics.ring.lock();
        assert_eq!(ring.entries.len(), 64);
        ring.check_consistent().expect("consistent");
        let held: Vec<RingKey> = ring.entries.keys().copied().collect();
        drop(ring);
        for (owner, key) in held {
            let body = diagnostics.lookup(owner, key).expect("held body found");
            assert_eq!(&*body, &key[..]);
        }
    }

    struct ManualClock(AtomicU64);

    impl MonotonicClock for ManualClock {
        fn now_nanos(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    #[test]
    fn the_limiter_writes_ten_a_window_and_reports_what_it_suppressed() {
        let clock = Arc::new(ManualClock(AtomicU64::new(5 * NANOS_PER_SECOND)));
        let limiter = LogLimiter::new(clock.clone());
        for line in 0..10 {
            assert_eq!(limiter.admit(), Some(0), "line {line}");
        }
        assert_eq!(limiter.admit(), None, "the 11th is suppressed");
        assert_eq!(limiter.admit(), None, "the 12th is suppressed");
        clock.0.store(6 * NANOS_PER_SECOND, Ordering::SeqCst);
        assert_eq!(limiter.admit(), Some(2), "the next window reports two");
        assert_eq!(limiter.admit(), Some(0), "and the count resets");
    }

    fn harness(diagnostics_config: QueryDiagnosticsConfig) -> (Arc<QueryDiagnostics>, Router) {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let diagnostics = Arc::new(QueryDiagnostics::new(diagnostics_config));
        let app = harness_with(store, diagnostics.clone());
        (diagnostics, app)
    }

    /// The PromQL routes and the diagnostics route over `store`, with
    /// `diagnostics` installed as the sink.
    fn harness_with(
        store: Arc<dyn ObjectStoreBackend>,
        diagnostics: Arc<QueryDiagnostics>,
    ) -> Router {
        let catalog =
            Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
        let tokens = HashMap::from([
            (ACME.to_string(), TenantId::new("acme")),
            (BETA.to_string(), TenantId::new("beta")),
        ]);
        let resolver: Arc<dyn TenantResolver> = Arc::new(StaticBearerTokenResolver::new(tokens));
        let state = crate::query::build_app_state(
            catalog,
            store,
            Arc::clone(&resolver),
            None,
            ravel_query::EngineConfig::default(),
            Arc::new(GetLimiter::new(8).expect("nonzero permits")),
            Arc::new(QueryAccountingMetrics::new(HashSet::new())),
            QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
            None,
            None,
            None,
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
            crate::cpu_gates::CpuGates::new(Default::default()).read,
        )
        .with_diagnostic_sink(diagnostics.clone());
        ravel_query::http::router(state).merge(router(diagnostics, resolver))
    }

    struct Answer {
        status: StatusCode,
        content_type: Option<String>,
        body: Vec<u8>,
    }

    impl Answer {
        fn json(&self) -> Value {
            serde_json::from_slice(&self.body).unwrap_or_else(|e| {
                panic!("not JSON ({e}): {}", String::from_utf8_lossy(&self.body))
            })
        }
    }

    async fn send(app: &Router, method: &str, uri: &str, headers: &[(&str, String)]) -> Answer {
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(*name, value.as_str());
        }
        let response = app
            .clone()
            .oneshot(request.body(Body::empty()).expect("request"))
            .await
            .expect("oneshot");
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body")
            .to_vec();
        Answer {
            status,
            content_type,
            body,
        }
    }

    fn bearer(token: &str) -> (&'static str, String) {
        ("authorization", format!("Bearer {token}"))
    }

    async fn run(
        app: &Router,
        endpoint: &str,
        query: &str,
        token: &str,
        query_id: [u8; 16],
    ) -> Answer {
        let uri = match endpoint {
            "query" => format!("/api/v1/query?query={query}&time=1700000000"),
            _ => {
                format!("/api/v1/query_range?query={query}&start=1700000000&end=1700000060&step=30")
            }
        };
        send(
            app,
            "GET",
            &uri,
            &[bearer(token), ("x-ravel-query-id", query_id_hex(query_id))],
        )
        .await
    }

    async fn fetch(app: &Router, token: &str, query_id: &str) -> Answer {
        send(
            app,
            "GET",
            &format!("/api/v1/query_diagnostics/{query_id}"),
            &[bearer(token)],
        )
        .await
    }

    /// Issue #4819: a record is served only to the tenant whose query left it,
    /// and another tenant's id answers exactly as an id never used.
    #[tokio::test]
    async fn a_record_is_served_only_to_its_tenant() {
        let (_diagnostics, app) = harness(QueryDiagnosticsConfig::default());
        for n in 0..=512u128 {
            let answer = run(&app, "query", ONE_PLUS_ONE, ACME, id(n)).await;
            assert_eq!(answer.status, StatusCode::OK, "query {n}");
        }
        assert_eq!(
            fetch(&app, ACME, &query_id_hex(id(0))).await.status,
            StatusCode::NOT_FOUND,
            "the 513th record evicts the first of 512 slots"
        );
        let acme_hex = tenant("acme").to_hex();
        for n in [1u128, 512] {
            let answer = fetch(&app, ACME, &query_id_hex(id(n))).await;
            assert_eq!(answer.status, StatusCode::OK, "id {n}");
            assert_eq!(answer.content_type.as_deref(), Some("application/json"));
            let body = answer.json();
            assert_eq!(body["status"], "success");
            assert_eq!(body["data"]["queryId"], query_id_hex(id(n)));
            assert_eq!(body["data"]["status"], "ok");
            assert_eq!(body["data"]["tenant"], acme_hex.as_str());
            assert_eq!(body["data"]["endpoint"], "query");
        }

        let theirs = fetch(&app, BETA, &query_id_hex(id(512))).await;
        let never = fetch(&app, BETA, &query_id_hex(id(99_999))).await;
        assert_eq!(theirs.status, StatusCode::NOT_FOUND);
        assert_eq!(theirs.status, never.status);
        assert_eq!(theirs.content_type, never.content_type);
        assert_eq!(
            theirs.body, never.body,
            "another tenant's id reads as unknown"
        );
        assert_eq!(
            never.json(),
            serde_json::json!({
                "status": "error",
                "errorType": "not_found",
                "error": NOT_FOUND_MESSAGE,
            })
        );

        let answer = run(&app, "query_range", ONE_PLUS_ONE, BETA, id(512)).await;
        assert_eq!(answer.status, StatusCode::OK);
        let acme_record = fetch(&app, ACME, &query_id_hex(id(512))).await.json();
        let beta_record = fetch(&app, BETA, &query_id_hex(id(512))).await.json();
        assert_eq!(acme_record["data"]["endpoint"], "query");
        assert_eq!(acme_record["data"]["tenant"], acme_hex.as_str());
        assert_eq!(beta_record["data"]["endpoint"], "query_range");
        assert_eq!(
            beta_record["data"]["tenant"],
            tenant("beta").to_hex().as_str()
        );
    }

    #[derive(Clone)]
    struct CapturedLog(Arc<std::sync::Mutex<Vec<u8>>>);

    impl io::Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for CapturedLog {
        type Writer = CapturedLog;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl CapturedLog {
        fn new() -> CapturedLog {
            CapturedLog(Arc::new(std::sync::Mutex::new(Vec::new())))
        }

        fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + use<> {
            tracing_subscriber::fmt()
                .with_writer(self.clone())
                .with_max_level(tracing::Level::INFO)
                .without_time()
                .with_ansi(false)
                .finish()
        }

        /// The diagnostic lines captured so far.
        fn lines(&self) -> Vec<String> {
            let bytes = self.0.lock().expect("log buffer").clone();
            String::from_utf8(bytes)
                .expect("utf-8 log")
                .lines()
                .filter(|line| line.contains(LOG_MESSAGE))
                .map(str::to_string)
                .collect()
        }
    }

    /// `name=value` fields of one log line, by name.
    fn fields(line: &str) -> HashMap<String, String> {
        line.split(' ')
            .filter_map(|token| token.split_once('='))
            .filter(|(name, _)| {
                !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
            })
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn the_log_line_names_bad_and_slow_records_only() {
        let log = CapturedLog::new();
        let _guard = tracing::subscriber::set_default(log.subscriber());
        let (_diagnostics, app) = harness(config(
            DEFAULT_QUERY_DIAGNOSTICS_MAX_BYTES,
            Duration::from_secs(3600),
        ));

        let answer = run(&app, "query", ONE_PLUS_ONE, ACME, id(1)).await;
        assert_eq!(answer.status, StatusCode::OK);
        assert!(
            log.lines().is_empty(),
            "a fast ok query logs nothing: {:?}",
            log.lines()
        );

        // zebra_secret_metric{team="ultraviolet-77" with its closing brace removed.
        let broken = "zebra_secret_metric%7Bteam%3D%22ultraviolet-77%22";
        let answer = run(&app, "query", broken, ACME, id(2)).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST);
        let refusal = answer.json();
        assert_eq!(refusal["errorType"], "bad_data");
        let message = refusal["error"]
            .as_str()
            .expect("error message")
            .to_string();
        assert!(!message.is_empty());

        let lines = log.lines();
        assert_eq!(lines.len(), 1, "exactly one line: {lines:?}");
        let line = &lines[0];
        let got = fields(line);
        let mut names: Vec<&str> = got.keys().map(String::as_str).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![
                "endpoint",
                "error_type",
                "in_flight_ms",
                "in_flight_stage",
                "query_id",
                "record",
                "status",
                "suppressed",
                "tenant",
                "wall_ms",
            ],
            "{line}"
        );
        assert_eq!(got["query_id"], query_id_hex(id(2)));
        assert_eq!(got["tenant"], tenant("acme").to_hex());
        assert_eq!(got["endpoint"], "query");
        assert_eq!(got["status"], "error");
        assert_eq!(got["error_type"], "bad_data");
        assert_eq!(got["in_flight_stage"], "admission");
        assert_eq!(got["suppressed"], "0");
        assert!(
            line.contains("INFO ravel_server::query_diagnostics:"),
            "{line}"
        );

        let record = fetch(&app, ACME, &query_id_hex(id(2))).await;
        assert_eq!(record.status, StatusCode::OK);
        let record_text = String::from_utf8(record.body).expect("utf-8 body");
        for secret in [
            "zebra_secret_metric",
            "ultraviolet-77",
            "acme",
            message.as_str(),
        ] {
            assert!(!line.contains(secret), "the line leaks {secret:?}: {line}");
            assert!(
                !record_text.contains(secret),
                "the record leaks {secret:?}: {record_text}"
            );
        }

        let log = CapturedLog::new();
        let _guard = tracing::subscriber::set_default(log.subscriber());
        let (_diagnostics, app) =
            harness(config(DEFAULT_QUERY_DIAGNOSTICS_MAX_BYTES, Duration::ZERO));
        let answer = run(&app, "query", ONE_PLUS_ONE, ACME, id(3)).await;
        assert_eq!(answer.status, StatusCode::OK);
        let lines = log.lines();
        assert_eq!(
            lines.len(),
            1,
            "a 0s threshold logs every ok query: {lines:?}"
        );
        assert_eq!(fields(&lines[0])["status"], "ok");
        assert_eq!(fields(&lines[0])["query_id"], query_id_hex(id(3)));
    }

    #[tokio::test]
    async fn the_endpoint_refuses_and_hides_alike() {
        let (_diagnostics, app) = harness(QueryDiagnosticsConfig::default());
        let stored = id(42);
        assert_eq!(
            run(&app, "query", ONE_PLUS_ONE, ACME, stored).await.status,
            StatusCode::OK
        );

        let ours = send(
            &app,
            "GET",
            &format!("/api/v1/query_diagnostics/{}", query_id_hex(stored)),
            &[],
        )
        .await;
        let query_route = send(
            &app,
            "GET",
            &format!("/api/v1/query?query={ONE_PLUS_ONE}"),
            &[],
        )
        .await;
        assert_eq!(ours.status, StatusCode::UNAUTHORIZED);
        assert_eq!(query_route.status, StatusCode::UNAUTHORIZED);
        assert_eq!(
            ours.json(),
            query_route.json(),
            "the same 401 the query route gives"
        );

        let short = "0123456789abcdef0123456789abcde";
        let long = "0123456789abcdef0123456789abcdef0";
        for bad in [short, long] {
            let answer = fetch(&app, ACME, bad).await;
            assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{bad}");
            let body = answer.json();
            assert_eq!(body["errorType"], "bad_data");
            let message = body["error"].as_str().expect("message");
            assert!(
                !message.contains(short) && !message.contains(long),
                "{message}"
            );
        }

        let plain = fetch(&app, ACME, &query_id_hex(stored)).await;
        let hex = query_id_hex(stored).to_uppercase();
        let dashed = format!(
            "{}-{}-{}-{}-{}",
            &hex[0..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        );
        let upper = fetch(&app, ACME, &dashed).await;
        assert_eq!(plain.status, StatusCode::OK);
        assert_eq!(upper.status, StatusCode::OK);
        assert_eq!(plain.body, upper.body);

        let post = send(
            &app,
            "POST",
            &format!("/api/v1/query_diagnostics/{}", query_id_hex(stored)),
            &[bearer(ACME)],
        )
        .await;
        assert_eq!(post.status, StatusCode::METHOD_NOT_ALLOWED);

        let never = fetch(&app, ACME, &query_id_hex(id(99_999))).await;
        let log = CapturedLog::new();
        let _guard = tracing::subscriber::set_default(log.subscriber());
        let (off, app) = harness(config(0, Duration::from_secs(3600)));
        assert_eq!(off.capacity(), 0);
        assert_eq!(
            run(&app, "query", ONE_PLUS_ONE, ACME, stored).await.status,
            StatusCode::OK
        );
        let gone = fetch(&app, ACME, &query_id_hex(stored)).await;
        assert_eq!(gone.status, never.status);
        assert_eq!(gone.content_type, never.content_type);
        assert_eq!(gone.body, never.body);
        let broken = "zebra_secret_metric%7Bteam%3D%22ultraviolet-77%22";
        assert_eq!(
            run(&app, "query", broken, ACME, id(43)).await.status,
            StatusCode::BAD_REQUEST
        );
        let lines = log.lines();
        assert_eq!(lines.len(), 1, "an off ring still logs: {lines:?}");
        assert_eq!(fields(&lines[0])["query_id"], query_id_hex(id(43)));
    }

    const METRIC: &str = "m";
    const NS_PER_SEC: i64 = 1_000_000_000;
    const NS_PER_MIN: i64 = 60 * NS_PER_SEC;
    const NS_PER_HOUR: i64 = 60 * NS_PER_MIN;

    /// The wall clock, which only places the published data.
    fn now_ns() -> i64 {
        i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos(),
        )
        .expect("now fits i64")
    }

    /// One real RSEG segment of `m` plus its commit record for `tenant`, as
    /// `tests/query_diagnostics_e2e.rs` publishes it.
    async fn publish_segment(store: &dyn ObjectStoreBackend, tenant: &TenantId, base_ns: i64) {
        let tenant_hash = tenant.hash();
        let label_set = LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: METRIC.to_string(),
        }])
        .expect("valid labels");
        let series = vec![SeriesInput {
            series_id: SeriesId::compute(tenant, METRIC, &label_set).expect("series id"),
            labels: label_set,
            samples: vec![
                Sample {
                    ts_ns: base_ns,
                    value: 1.0,
                },
                Sample {
                    ts_ns: base_ns + 3 * NS_PER_MIN,
                    value: 2.5,
                },
            ],
        }];
        let writer_id = uuid::Uuid::from_u128(4_819);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let written = SegmentWriter::write(
            series,
            identity,
            IngestBounds {
                min_ingest_ts_ns: 0,
                max_ingest_ts_ns: 0,
            },
        )
        .expect("write segment");
        let rec = ravel_commit::record::build(ravel_commit::record::NewCommitRecord {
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
            min_ingest_ts_ns: written.summary.min_event_ts_ns,
            max_ingest_ts_ns: written.summary.max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns: base_ns + 4 * NS_PER_MIN,
            ingest_hour_bucket: u32::try_from(base_ns / NS_PER_HOUR).expect("hour bucket fits u32"),
        })
        .expect("valid commit record");
        let data_key = ravel_commit::keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, written.bytes, PutOptions::default())
            .await
            .expect("put data object");
        ravel_commit::publish::publish(store, &rec, &ravel_commit::publish::RetryPolicy::default())
            .await
            .expect("publish");
    }

    /// The field names of a diagnostic line, sorted.
    fn field_names(line: &str) -> Vec<String> {
        let mut names: Vec<String> = fields(line).into_keys().collect();
        names.sort_unstable();
        names
    }

    const TEN_FIELDS: [&str; 10] = [
        "endpoint",
        "error_type",
        "in_flight_ms",
        "in_flight_stage",
        "query_id",
        "record",
        "status",
        "suppressed",
        "tenant",
        "wall_ms",
    ];

    /// Issue #4819 (ADR-4802 decision 1): a query whose handler future the
    /// client drops while its segment GET is held logs exactly one line, with
    /// status `canceled`, and leaves a record its tenant can fetch. No line is
    /// written while the query is in flight.
    #[tokio::test]
    async fn a_cancelled_query_logs_one_line_and_keeps_its_record() {
        const HANG_CEILING: Duration = Duration::from_secs(30);
        let acme = TenantId::new("acme");
        let base_ns = now_ns() - 10 * NS_PER_MIN;
        let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        publish_segment(store.as_ref(), &acme, base_ns).await;
        let store_dyn: Arc<dyn ObjectStoreBackend> = store.clone();
        let app = harness_with(
            store_dyn,
            Arc::new(QueryDiagnostics::new(config(
                DEFAULT_QUERY_DIAGNOSTICS_MAX_BYTES,
                Duration::from_secs(3600),
            ))),
        );
        let log = CapturedLog::new();
        let _guard = tracing::subscriber::set_default(log.subscriber());
        let gate = store.hold(Op::Get, Some(".rseg".to_string()), Occurrence::Nth(1));

        let start_s = (base_ns + NS_PER_MIN) / NS_PER_SEC;
        let end_s = (base_ns + 2 * NS_PER_MIN) / NS_PER_SEC;
        let request = Request::builder()
            .method("GET")
            .uri(format!(
                "/api/v1/query_range?query={METRIC}&start={start_s}&end={end_s}&step=30"
            ))
            .header("authorization", format!("Bearer {ACME}"))
            .header("x-ravel-query-id", query_id_hex(id(7)))
            .body(Body::empty())
            .expect("request");
        let mut call = Box::pin(app.clone().oneshot(request));
        tokio::time::timeout(HANG_CEILING, async {
            tokio::select! {
                biased;
                answer = &mut call => panic!(
                    "the query answered while nothing held its GET: {:?}",
                    answer.map(|response| response.status())
                ),
                () = gate.wait_until_held(1) => {}
            }
        })
        .await
        .expect("the query's first segment GET must reach the store within the hang ceiling");
        assert_eq!(gate.held_count(), 1);
        assert!(
            log.lines().is_empty(),
            "no line while the query is in flight: {:?}",
            log.lines()
        );

        drop(call);
        let lines = log.lines();
        println!("cancelled line: {lines:?}");
        assert_eq!(lines.len(), 1, "exactly one line: {lines:?}");
        let line = &lines[0];
        assert_eq!(field_names(line), TEN_FIELDS, "{line}");
        let got = fields(line);
        assert_eq!(got["query_id"], query_id_hex(id(7)), "{line}");
        assert_eq!(got["tenant"], acme.hash().to_hex(), "{line}");
        assert_eq!(got["endpoint"], "query_range", "{line}");
        assert_eq!(got["status"], "canceled", "{line}");
        assert_eq!(got["error_type"], "null", "{line}");
        assert_eq!(got["in_flight_stage"], "fetch", "{line}");
        assert_eq!(got["suppressed"], "0", "{line}");
        got["in_flight_ms"]
            .parse::<f64>()
            .unwrap_or_else(|e| panic!("in_flight_ms is not a number ({e}): {line}"));

        let answer = fetch(&app, ACME, &query_id_hex(id(7))).await;
        assert_eq!(answer.status, StatusCode::OK);
        let body = answer.json();
        let data = &body["data"];
        assert_eq!(data["status"], "canceled", "{data}");
        assert_eq!(data["errorType"], Value::Null, "{data}");
        assert_eq!(data["endpoint"], "query_range", "{data}");

        let held = gate.held_details();
        assert_eq!(held.len(), 1, "{held:?}");
        assert!(gate.release(held[0].0));
    }

    /// Issue #4819: the log rate limit runs inside the sink's record path.
    /// Of twelve error queries in one window of the injected clock, the first
    /// ten are logged and the last two are not, yet all twelve records are
    /// stored and fetchable. The first line of the next window reports the
    /// two suppressed lines, and the line after it reports none.
    #[tokio::test]
    async fn the_rate_limit_runs_inside_record_and_keeps_every_record() {
        let clock = Arc::new(ManualClock(AtomicU64::new(5 * NANOS_PER_SECOND)));
        let diagnostics = Arc::new(QueryDiagnostics::with_clock(
            config(
                DEFAULT_QUERY_DIAGNOSTICS_MAX_BYTES,
                Duration::from_secs(3600),
            ),
            clock.clone(),
        ));
        let app = harness_with(Arc::new(MemoryStore::new()), diagnostics);
        let log = CapturedLog::new();
        let _guard = tracing::subscriber::set_default(log.subscriber());
        // zebra_secret_metric{team="ultraviolet-77" with its closing brace removed.
        let broken = "zebra_secret_metric%7Bteam%3D%22ultraviolet-77%22";
        let logged = |lines: &[String]| -> Vec<(String, String)> {
            lines
                .iter()
                .map(|line| {
                    let got = fields(line);
                    (got["query_id"].clone(), got["suppressed"].clone())
                })
                .collect()
        };

        for n in 101..=112u128 {
            let answer = run(&app, "query", broken, ACME, id(n)).await;
            assert_eq!(answer.status, StatusCode::BAD_REQUEST, "id {n}");
        }
        let lines = log.lines();
        println!("first window: {:?}", logged(&lines));
        let expected: Vec<(String, String)> = (101..=110u128)
            .map(|n| (query_id_hex(id(n)), "0".to_string()))
            .collect();
        assert_eq!(logged(&lines), expected, "{lines:?}");
        for n in [111u128, 112] {
            let hex = query_id_hex(id(n));
            assert!(
                !lines.iter().any(|line| line.contains(&hex)),
                "id {n} is suppressed: {lines:?}"
            );
        }
        for n in 101..=112u128 {
            let answer = fetch(&app, ACME, &query_id_hex(id(n))).await;
            assert_eq!(answer.status, StatusCode::OK, "id {n} is stored");
            assert_eq!(answer.json()["data"]["status"], "error", "id {n}");
        }

        clock.0.store(6 * NANOS_PER_SECOND, Ordering::SeqCst);
        let answer = run(&app, "query", broken, ACME, id(113)).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST);
        let lines = log.lines();
        assert_eq!(lines.len(), 11, "{lines:?}");
        assert_eq!(
            logged(&lines[10..]),
            vec![(query_id_hex(id(113)), "2".to_string())],
            "the next window's first line carries the count"
        );
        let answer = run(&app, "query", broken, ACME, id(114)).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST);
        let lines = log.lines();
        println!("all lines: {:?}", logged(&lines));
        assert_eq!(lines.len(), 12, "{lines:?}");
        assert_eq!(
            logged(&lines[11..]),
            vec![(query_id_hex(id(114)), "0".to_string())],
            "the count is carried exactly once"
        );
    }

    /// Issue #4819: the exact records a 12-slot ring keeps under two floods.
    ///
    /// Phase 1: B and C insert four each, then A inserts 1000. B loses its
    /// oldest and A keeps its five newest. Phase 2: A and B alternate 100
    /// rounds. A ends with its four newest, B with its five newest, and C
    /// with three of its four.
    ///
    /// The bound of about `capacity / k` records per tenant, with `k` active
    /// tenants, is derived from [`Ring::evict_one`] (a tenant loses a record
    /// only while it holds the most); this test does not pin it in general.
    /// It pins that each of the three holds at least `12 / 3 - 1` after each
    /// phase.
    #[test]
    fn k_tenants_keep_about_capacity_over_k_under_a_flood() {
        let (a, b, c) = (tenant("a"), tenant("b"), tenant("c"));
        let base = u128::from_be_bytes(id(0));
        let held = |ring: &Ring| -> std::collections::BTreeSet<(char, u128)> {
            ring.entries
                .keys()
                .map(|(owner, key)| {
                    let label = if *owner == a {
                        'a'
                    } else if *owner == b {
                        'b'
                    } else {
                        'c'
                    };
                    (label, u128::from_be_bytes(*key) - base)
                })
                .collect()
        };
        let expect = |runs: &[(char, std::ops::RangeInclusive<u128>)]| {
            runs.iter()
                .flat_map(|(label, range)| range.clone().map(move |n| (*label, n)))
                .collect::<std::collections::BTreeSet<(char, u128)>>()
        };
        let each_keeps_three = |ring: &Ring, phase: &str| {
            for (name, owner) in [("a", a), ("b", b), ("c", c)] {
                let count = ring.per_tenant.get(&owner).map_or(0, VecDeque::len);
                assert!(count >= 3, "{phase}: {name} holds {count}");
            }
        };

        let mut ring = Ring::with_capacity(12);
        for n in 1..=4u128 {
            ring.insert(b, id(n), body_of(4, 2));
        }
        for n in 1..=4u128 {
            ring.insert(c, id(n), body_of(4, 3));
        }
        for n in 1..=1000u128 {
            ring.insert(a, id(n), body_of(4, 1));
        }
        println!("after phase 1: {:?}", held(&ring));
        assert_eq!(
            held(&ring),
            expect(&[('a', 996..=1000), ('b', 2..=4), ('c', 1..=4)]),
            "phase 1"
        );
        each_keeps_three(&ring, "phase 1");
        ring.check_consistent().expect("consistent after phase 1");

        for round in 1..=100u128 {
            ring.insert(a, id(1000 + round), body_of(4, 1));
            ring.insert(b, id(4 + round), body_of(4, 2));
        }
        println!("after phase 2: {:?}", held(&ring));
        assert_eq!(
            held(&ring),
            expect(&[('a', 1097..=1100), ('b', 100..=104), ('c', 2..=4)]),
            "phase 2"
        );
        each_keeps_three(&ring, "phase 2");
        ring.check_consistent().expect("consistent after phase 2");
    }

    /// Issue #4819: an evicted id answers as an id never used; HEAD answers
    /// as GET with no body, with the same 401 and the same 404 parity;
    /// OPTIONS and POST are 405; and a path segment of the right byte length
    /// that is not ASCII hex is the 400 every bad id gets.
    #[tokio::test]
    async fn the_route_answers_head_and_hides_evicted_ids_alike() {
        let path = |n: u128| format!("/api/v1/query_diagnostics/{}", query_id_hex(id(n)));

        let (_diagnostics, app) = harness(config(16_384, Duration::from_secs(3600)));
        for n in [201u128, 202] {
            let answer = run(&app, "query", ONE_PLUS_ONE, ACME, id(n)).await;
            assert_eq!(answer.status, StatusCode::OK, "id {n}");
        }
        let evicted = fetch(&app, ACME, &query_id_hex(id(201))).await;
        let never = fetch(&app, ACME, &query_id_hex(id(99_999))).await;
        assert_eq!(evicted.status, StatusCode::NOT_FOUND);
        assert_eq!(evicted.status, never.status);
        assert_eq!(evicted.content_type, never.content_type);
        assert_eq!(evicted.body, never.body, "an evicted id reads as unknown");

        let (_diagnostics, app) = harness(QueryDiagnosticsConfig::default());
        let answer = run(&app, "query", ONE_PLUS_ONE, ACME, id(203)).await;
        assert_eq!(answer.status, StatusCode::OK);
        let head = send(&app, "HEAD", &path(203), &[bearer(ACME)]).await;
        assert_eq!(head.status, StatusCode::OK);
        assert!(head.body.is_empty(), "{:?}", head.body);
        let theirs = send(&app, "HEAD", &path(203), &[bearer(BETA)]).await;
        let never = send(&app, "HEAD", &path(99_999), &[bearer(BETA)]).await;
        assert_eq!(theirs.status, StatusCode::NOT_FOUND);
        assert_eq!(theirs.status, never.status);
        assert_eq!(theirs.content_type, never.content_type);
        assert!(theirs.body.is_empty(), "{:?}", theirs.body);
        assert!(never.body.is_empty(), "{:?}", never.body);
        let anonymous = send(&app, "HEAD", &path(203), &[]).await;
        assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED);

        for method in ["OPTIONS", "POST"] {
            let answer = send(&app, method, &path(203), &[bearer(ACME)]).await;
            assert_eq!(answer.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        }

        // Each decodes to 32 or 36 bytes, the dashes where the dashed form
        // has them, with a two-byte character in front.
        for bad in [
            "%C3%A90123456789abcdef0123456789abcd",
            "%C3%A9345678-1234-1234-1234-123456789abc",
        ] {
            let answer = fetch(&app, ACME, bad).await;
            assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{bad}");
            let body = answer.json();
            assert_eq!(body["errorType"], "bad_data", "{bad}");
            assert_eq!(body["error"], BAD_ID_MESSAGE, "{bad}");
        }
    }

    const STAGE_NAMES: [&str; 8] = [
        "admission",
        "resolve",
        "fetch",
        "fold",
        "evaluate",
        "audit",
        "encode",
        "other",
    ];
    const OUTCOME_NAMES: [&str; 4] = ["ok", "error", "timeout", "canceled"];
    const STAGE_LES: [&str; 13] = [
        "0.005", "0.025", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30", "60", "120", "+Inf",
    ];
    const STAGE_FAMILY: &str = "ravel_query_stage_seconds";

    /// The stage family alone, rendered from `metrics` for `mode="query"`.
    fn render_stages(metrics: &QueryAccountingMetrics) -> String {
        let mut body = String::new();
        crate::metrics::render_query_stage_family(
            &mut body,
            crate::config::Mode::Query,
            &metrics.query_stage_snapshot(),
        );
        body
    }

    /// How many lines of `body` are exactly `line`.
    fn line_count(body: &str, line: &str) -> usize {
        body.lines().filter(|l| *l == line).count()
    }

    /// Issue #4819: a bucket's bound is inclusive, a value past 120 s lands in
    /// `+Inf`, a negative or non-finite figure reads 0, and a record's sums
    /// render in seconds from whole nanoseconds.
    #[test]
    fn stage_bucket_bounds_are_inclusive() {
        const MS: u64 = 1_000_000;
        let le = |nanos: u64| stage_bucket_le(stage_bucket(nanos));
        assert_eq!(le(0), "0.005");
        assert_eq!(le(5 * MS), "0.005");
        assert_eq!(le(5 * MS + 1), "0.025");
        assert_eq!(le(120_000 * MS), "120");
        assert_eq!(le(120_000 * MS + 1), "+Inf");
        assert_eq!(stage_ms_to_nanos(-1.0), 0);
        assert_eq!(stage_ms_to_nanos(f64::NAN), 0);
        assert_eq!(stage_ms_to_nanos(f64::INFINITY), 0);
        assert_eq!(stage_ms_to_nanos(5.0), 5 * MS);

        let record = |fetch: Value| {
            serde_json::json!({
                "timings": {
                    "wallMs": 7.75,
                    "otherMs": 0.25,
                    "stages": {
                        "admissionMs": 0.0,
                        "resolveMs": 0.0,
                        "fetchMs": fetch,
                        "foldMs": 0.0,
                        "evaluateMs": 0.0,
                        "auditMs": 0.0,
                        "encodeMs": 0.0,
                    },
                },
            })
        };
        assert_eq!(
            stage_nanos(&record(Value::Null)),
            None,
            "null observes nothing"
        );
        let mut missing = record(serde_json::json!(7.5));
        missing["timings"]["stages"]
            .as_object_mut()
            .expect("stages")
            .remove("encodeMs");
        assert_eq!(
            stage_nanos(&missing),
            None,
            "a missing figure observes nothing"
        );

        let nanos = stage_nanos(&record(serde_json::json!(7.5))).expect("eight figures");
        assert_eq!(nanos, [0, 0, 7_500_000, 0, 0, 0, 0, 250_000]);
        let metrics = QueryAccountingMetrics::new(HashSet::new());
        metrics.observe_promql_stages(PromqlOutcome::Ok, &nanos);
        let body = render_stages(&metrics);
        for line in [
            "ravel_query_stage_seconds_sum{mode=\"query\",stage=\"fetch\",outcome=\"ok\"} 0.0075",
            "ravel_query_stage_seconds_sum{mode=\"query\",stage=\"other\",outcome=\"ok\"} 0.00025",
            "ravel_query_stage_seconds_bucket{mode=\"query\",stage=\"fetch\",outcome=\"ok\",le=\"0.005\"} 0",
            "ravel_query_stage_seconds_bucket{mode=\"query\",stage=\"fetch\",outcome=\"ok\",le=\"0.025\"} 1",
            "ravel_query_stage_seconds_count{mode=\"query\",stage=\"fetch\",outcome=\"ok\"} 1",
            "ravel_query_stage_seconds_count{mode=\"query\",stage=\"fetch\",outcome=\"error\"} 0",
        ] {
            assert_eq!(line_count(&body, line), 1, "{line}\n{body}");
        }
    }

    /// Issue #4819: each stage reads its own figure of the record, one
    /// distinct value per stage, and none reads a resolve split member. Stage
    /// `i` of eight observes `i` ms, so its `_sum` reads `0.00i` and only the
    /// first five fall in the inclusive 5 ms bucket.
    #[test]
    fn each_stage_reads_its_own_figure() {
        let record = serde_json::json!({
            "timings": {
                "wallMs": 36.0,
                "otherMs": 8.0,
                "stages": {
                    "admissionMs": 1.0,
                    "resolveMs": 2.0,
                    "resolveGenerationsMs": 50.0,
                    "resolveListWaveMs": 50.0,
                    "resolveRecordsMs": 50.0,
                    "resolveOtherMs": 50.0,
                    "fetchMs": 3.0,
                    "foldMs": 4.0,
                    "evaluateMs": 5.0,
                    "auditMs": 6.0,
                    "encodeMs": 7.0,
                },
            },
        });
        let nanos = stage_nanos(&record).expect("eight figures");
        let metrics = QueryAccountingMetrics::new(HashSet::new());
        metrics.observe_promql_stages(PromqlOutcome::Error, &nanos);
        let body = render_stages(&metrics);
        for (i, stage) in STAGE_NAMES.into_iter().enumerate() {
            let labels = format!("mode=\"query\",stage=\"{stage}\",outcome=\"error\"");
            let in_first_bucket = if i < 5 { 1 } else { 0 };
            for line in [
                format!("{STAGE_FAMILY}_sum{{{labels}}} 0.00{}", i + 1),
                format!("{STAGE_FAMILY}_count{{{labels}}} 1"),
                format!("{STAGE_FAMILY}_bucket{{{labels},le=\"0.005\"}} {in_first_bucket}"),
                format!("{STAGE_FAMILY}_bucket{{{labels},le=\"0.025\"}} 1"),
            ] {
                assert_eq!(line_count(&body, &line), 1, "{line}\n{body}");
            }
            for outcome in ["ok", "timeout", "canceled"] {
                let line = format!(
                    "{STAGE_FAMILY}_count{{mode=\"query\",stage=\"{stage}\",outcome=\"{outcome}\"}} 0"
                );
                assert_eq!(line_count(&body, &line), 1, "{line}\n{body}");
            }
        }
        assert_eq!(
            nanos,
            [
                1_000_000, 2_000_000, 3_000_000, 4_000_000, 5_000_000, 6_000_000, 7_000_000,
                8_000_000,
            ]
        );
    }

    /// Issue #4819: with the ring off and no line written, the sink skips
    /// serialising the record but still observes its stages.
    #[tokio::test]
    async fn a_sink_with_the_ring_off_still_observes_stages() {
        let metrics = Arc::new(QueryAccountingMetrics::new(HashSet::new()));
        let off = Arc::new(
            QueryDiagnostics::new(config(0, Duration::from_secs(3600)))
                .with_stage_metrics(metrics.clone()),
        );
        let app = harness_with(Arc::new(MemoryStore::new()), off);
        let answer = run(&app, "query", ONE_PLUS_ONE, ACME, id(2)).await;
        assert_eq!(answer.status, StatusCode::OK);
        let snapshot = metrics.query_stage_snapshot();
        for stage in PromqlStage::ALL {
            let counts = snapshot.buckets[PromqlOutcome::Ok.index()][stage.index()];
            assert_eq!(counts.iter().sum::<u64>(), 1, "{}", stage.name());
        }
    }

    /// Issue #4819 (ADR-4802 decision 1): one PromQL query of each outcome
    /// observes all eight stages once under its outcome. The engine's clock
    /// always reads 0, so every stage of every query observes exactly 0 s, and
    /// the family renders every (stage, outcome) pair: 8 stages by 4 outcomes
    /// by 15 series.
    #[tokio::test(start_paused = true)]
    async fn the_stage_histogram_counts_one_query_of_each_outcome() {
        const HANG_CEILING: Duration = Duration::from_secs(30);
        let acme = TenantId::new("acme");
        let base_ns = now_ns() - 10 * NS_PER_MIN;
        let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        publish_segment(store.as_ref(), &acme, base_ns).await;
        let store_dyn: Arc<dyn ObjectStoreBackend> = store.clone();
        let catalog = Arc::new(
            Catalog::new(Arc::clone(&store_dyn), CatalogConfig::default()).expect("catalog"),
        );
        let engine =
            ravel_query::QueryEngine::new(catalog, store_dyn, ravel_query::EngineConfig::default())
                .with_monotonic_clock(Arc::new(ManualClock(AtomicU64::new(0))));
        let resolver: Arc<dyn TenantResolver> = Arc::new(StaticBearerTokenResolver::new(
            HashMap::from([(ACME.to_string(), acme.clone())]),
        ));
        let metrics = Arc::new(QueryAccountingMetrics::new(HashSet::new()));
        let zeros = render_stages(&metrics);
        let zero_samples = zeros
            .lines()
            .filter(|line| line.starts_with(STAGE_FAMILY))
            .count();
        assert_eq!(zero_samples, 8 * 4 * 15, "zeros included:\n{zeros}");
        for stage in STAGE_NAMES {
            for outcome in OUTCOME_NAMES {
                let line = format!(
                    "{STAGE_FAMILY}_count{{mode=\"query\",stage=\"{stage}\",outcome=\"{outcome}\"}} 0"
                );
                assert_eq!(line_count(&zeros, &line), 1, "{line}\n{zeros}");
            }
        }
        let diagnostics = Arc::new(
            QueryDiagnostics::new(QueryDiagnosticsConfig::default())
                .with_stage_metrics(metrics.clone()),
        );
        let state = ravel_query::http::AppState::new(Arc::new(engine), Arc::clone(&resolver))
            .with_diagnostic_sink(diagnostics.clone());
        let app = ravel_query::http::router(state).merge(router(diagnostics, resolver));
        // The first registered gate that matches a call governs it, so this
        // one gate holds every segment GET of both data queries.
        let gate = store.hold(Op::Get, Some(".rseg".to_string()), Occurrence::Always);

        let recorded = |answer: Answer, n: u128, expected: &'static str| {
            assert_eq!(answer.status, StatusCode::OK, "record {n}");
            assert_eq!(answer.json()["data"]["status"], expected, "record {n}");
        };

        let answer = run(&app, "query", ONE_PLUS_ONE, ACME, id(1)).await;
        assert_eq!(answer.status, StatusCode::OK);
        recorded(fetch(&app, ACME, &query_id_hex(id(1))).await, 1, "ok");

        let broken = "m%7Bjob%3D%22a%22";
        let answer = run(&app, "query", broken, ACME, id(2)).await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST);
        recorded(fetch(&app, ACME, &query_id_hex(id(2))).await, 2, "error");

        let time_s = (base_ns + NS_PER_MIN) / NS_PER_SEC;
        let data_uri = format!("/api/v1/query?query={METRIC}&time={time_s}&timeout=2s");
        let headers = |n: u128| [bearer(ACME), ("x-ravel-query-id", query_id_hex(id(n)))];

        let timed_out_headers = headers(3);
        let mut call = Box::pin(send(&app, "GET", &data_uri, &timed_out_headers));
        tokio::time::timeout(HANG_CEILING, async {
            tokio::select! {
                biased;
                answer = &mut call => panic!(
                    "the query answered before its segment GET was held: {}",
                    answer.status
                ),
                () = gate.wait_until_held(1) => {}
            }
        })
        .await
        .expect("the timed-out query's segment GET is held");
        let answer = tokio::time::timeout(HANG_CEILING, call)
            .await
            .expect("the 2 s deadline ends the query");
        assert_eq!(
            answer.status,
            StatusCode::GATEWAY_TIMEOUT,
            "{}",
            String::from_utf8_lossy(&answer.body)
        );
        recorded(fetch(&app, ACME, &query_id_hex(id(3))).await, 3, "timeout");

        let canceled_headers = headers(4);
        let mut call = Box::pin(send(&app, "GET", &data_uri, &canceled_headers));
        tokio::time::timeout(HANG_CEILING, async {
            tokio::select! {
                biased;
                answer = &mut call => panic!(
                    "the query answered before its segment GET was held: {}",
                    answer.status
                ),
                () = gate.wait_until_held(2) => {}
            }
        })
        .await
        .expect("the canceled query's segment GET is held");
        drop(call);
        recorded(fetch(&app, ACME, &query_id_hex(id(4))).await, 4, "canceled");

        let body = render_stages(&metrics);
        println!(
            "stage fetch lines:\n{}",
            body.lines()
                .filter(|line| line.contains("stage=\"fetch\""))
                .collect::<Vec<_>>()
                .join("\n")
        );
        for stage in STAGE_NAMES {
            for outcome in OUTCOME_NAMES {
                let labels = format!("mode=\"query\",stage=\"{stage}\",outcome=\"{outcome}\"");
                for le in STAGE_LES {
                    let line = format!("{STAGE_FAMILY}_bucket{{{labels},le=\"{le}\"}} 1");
                    assert_eq!(line_count(&body, &line), 1, "{line}\n{body}");
                }
                let line = format!("{STAGE_FAMILY}_sum{{{labels}}} 0");
                assert_eq!(line_count(&body, &line), 1, "{line}\n{body}");
                let line = format!("{STAGE_FAMILY}_count{{{labels}}} 1");
                assert_eq!(line_count(&body, &line), 1, "{line}\n{body}");
            }
        }
        let samples: Vec<&str> = body
            .lines()
            .filter(|line| line.starts_with(STAGE_FAMILY))
            .collect();
        assert_eq!(samples.len(), 8 * 4 * 15, "{body}");
        assert_eq!(
            line_count(&body, &format!("# TYPE {STAGE_FAMILY} histogram")),
            1
        );
        let help = body
            .lines()
            .filter(|line| line.starts_with(&format!("# HELP {STAGE_FAMILY} ")))
            .count();
        assert_eq!(help, 1, "{body}");
        assert_eq!(body.lines().count(), samples.len() + 2, "{body}");
        for sample in &samples {
            let (_, rest) = sample.split_once('{').expect("labels");
            let (labels, _) = rest.split_once('}').expect("labels close");
            let keys: Vec<&str> = labels
                .split(',')
                .map(|pair| pair.split_once('=').expect("key=value").0)
                .collect();
            let expected: &[&str] = if sample.contains("_bucket{") {
                &["mode", "stage", "outcome", "le"]
            } else {
                &["mode", "stage", "outcome"]
            };
            assert_eq!(keys, expected, "{sample}");
        }

        for (held, _, _) in gate.held_details() {
            assert!(gate.release(held));
        }
    }
}
