//! What the search and tag value routes share: their parameters, the window,
//! and statements run one after another under one deadline and one budget.

use std::time::{Duration, Instant};

use arrow::array::{Array, RecordBatch};
use ravel_query::{ByteLimit, RequestBudgets, RequestLimit};
use ravel_sql::SqlRequest;
use ravel_tenant_resolve::Principal;
use ravel_types::{TenantHash, TimeRange};
use serde::Serialize;

use super::traceql::{self, Filter, Refusal};
use crate::exemplars::Params;
use crate::service::{ApiError, QueryService, ServiceError};
use crate::sql::SqlState;

const DEFAULT_WINDOW_NS: i64 = 3_600 * 1_000_000_000;
/// [`DEFAULT_WINDOW_NS`] as `metrics.defaultWindow` spells it.
const DEFAULT_WINDOW: &str = "1h";

/// The parameters of a query string, each named by `allowed` and given once.
pub(super) fn params(query: Option<&str>, allowed: &[&str]) -> Result<Params, ApiError> {
    let params = Params::parse(query, None);
    if let Some(name) = params.first_unlisted(allowed) {
        return Err(ApiError::bad_request(format!(
            "unsupported parameter {name:?}: this route takes {}",
            allowed
                .iter()
                .map(|name| format!("{name:?}"))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    if let Some(name) = allowed.iter().find(|name| params.all(name).len() > 1) {
        return Err(ApiError::bad_request(format!(
            "parameter {name:?} is given more than once"
        )));
    }
    Ok(params)
}

/// A whole number from 1 to `max`, or `default` when the parameter is absent.
pub(super) fn count(
    params: &Params,
    name: &str,
    default: usize,
    max: usize,
) -> Result<usize, ApiError> {
    let Some(raw) = params.first(name) else {
        return Ok(default);
    };
    match raw.parse::<usize>() {
        Ok(n) if (1..=max).contains(&n) => Ok(n),
        _ => Err(ApiError::bad_request(format!(
            "invalid value for parameter {name:?}: {raw:?}: expected a whole number from 1 to {max}"
        ))),
    }
}

/// The filter in the parameter `name`, if it is given.
pub(super) fn traceql(params: &Params, name: &str) -> Result<Option<Filter>, ApiError> {
    params
        .first(name)
        .map(|raw| traceql::parse(raw).map_err(|err| refused(name, &err)))
        .transpose()
}

/// The 400 for a refusal in the parameter `name`.
pub(super) fn refused(name: &str, err: &Refusal) -> ApiError {
    ApiError::bad_request(format!("parameter {name:?}: {err}"))
}

/// The event-time window of a request.
#[derive(Debug, Clone, Copy)]
pub(super) struct Window {
    range: TimeRange,
    /// `start` was absent, so the window is the hour before its end.
    defaulted: bool,
}

/// The window `start` and `end` (Unix seconds) give at `now_ns`.
pub(super) fn window(params: &Params, now_ns: i64) -> Result<Window, ApiError> {
    let start = super::seconds_param(params, "start")?;
    let end_ns = super::seconds_param(params, "end")?.unwrap_or(now_ns);
    let start_ns = start.unwrap_or(end_ns.saturating_sub(DEFAULT_WINDOW_NS));
    if start_ns > end_ns {
        return Err(ApiError::bad_request(
            "\"start\" must not be after \"end\"".to_string(),
        ));
    }
    Ok(Window {
        range: TimeRange { start_ns, end_ns },
        defaulted: start.is_none(),
    })
}

/// The `metrics` object of a search or tag response.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Metrics {
    /// Resource, scope and span attributes are one stored map, so a scope
    /// prefix does not restrict what a condition matches (ADR-5697).
    pub(super) attribute_scopes: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) default_window: Option<&'static str>,
    /// More values exist than the response lists.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub(super) truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) note: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) phases: Vec<PhaseCost>,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            attribute_scopes: "merged",
            default_window: None,
            truncated: false,
            note: None,
            phases: Vec::new(),
        }
    }
}

/// What one statement spent: object-store requests, and the bytes those
/// requests transferred.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PhaseCost {
    phase: &'static str,
    requests: u64,
    wire_bytes: u64,
}

/// The statements of one request. They read one window, share the server's
/// deadline, and each runs under the request and byte budgets the ones before
/// it left.
pub(super) struct Reads {
    service: QueryService,
    tenant_hash: TenantHash,
    window: Window,
    now_ns: i64,
    started: Instant,
    deadline: Duration,
    max_requests: RequestLimit,
    max_bytes: ByteLimit,
    phases: Vec<PhaseCost>,
}

impl Reads {
    pub(super) fn new(
        state: &SqlState,
        service: QueryService,
        principal: &Principal,
        window: Window,
        now_ns: i64,
    ) -> Reads {
        let engine = &state.executor.config().engine;
        Reads {
            service,
            tenant_hash: principal.tenant.hash(),
            window,
            now_ns,
            started: Instant::now(),
            deadline: state.max_deadline,
            max_requests: engine.max_s3_requests,
            max_bytes: engine.max_bytes_scanned,
            phases: Vec::new(),
        }
    }

    /// Run `sql` over the window and record its cost as `phase`. A span is in
    /// the window when it starts at or after the start and before the end.
    pub(super) async fn run(
        &mut self,
        phase: &'static str,
        sql: String,
    ) -> Result<Vec<RecordBatch>, ServiceError> {
        let request = SqlRequest {
            sql,
            window: self.window.range,
            window_defaulted: false,
            min_tokens: Vec::new(),
            now_ns: self.now_ns,
            deadline: self.deadline.saturating_sub(self.started.elapsed()),
            row_window: true,
            max_rows: None,
            budgets: self.budgets_left(),
        };
        let execution = self
            .service
            .sql_execute_timed(self.tenant_hash, &request)
            .await?;
        crate::sql::record_postings(&execution.outcome);
        self.phases.push(PhaseCost {
            phase,
            requests: execution.outcome.accounting.total_s3_requests(),
            wire_bytes: execution.outcome.accounting.total_s3_bytes(),
        });
        Ok(execution.outcome.output.batches().to_vec())
    }

    /// What the finished statements left, `None` before the first.
    /// `max_segments` stays whole: it bounds the snapshot one statement may
    /// resolve, and each statement resolves its own.
    fn budgets_left(&self) -> Option<RequestBudgets> {
        if self.phases.is_empty() {
            return None;
        }
        let requests = self.phases.iter().map(|p| p.requests).sum();
        let bytes = self.phases.iter().map(|p| p.wire_bytes).sum();
        Some(RequestBudgets {
            max_store_requests: Some(match self.max_requests {
                RequestLimit::Bounded(max) => RequestLimit::Bounded(max.saturating_sub(requests)),
                RequestLimit::Unlimited => RequestLimit::Unlimited,
            }),
            max_bytes_scanned: Some(match self.max_bytes {
                ByteLimit::Bounded(max) => ByteLimit::Bounded(max.saturating_sub(bytes)),
                ByteLimit::Unlimited => ByteLimit::Unlimited,
            }),
            max_segments: None,
        })
    }

    /// The error for a result without a column the statement selects.
    pub(super) fn no_column(&self, name: &str) -> ServiceError {
        ServiceError::from_sql(
            ravel_sql::SqlError::Internal(format!("tempo read: no usable column {name:?}")),
            self.tenant_hash,
        )
    }

    /// The column `name` of `batch` as an array of type `T`.
    pub(super) fn column<'a, T: Array + 'static>(
        &self,
        batch: &'a RecordBatch,
        name: &str,
    ) -> Result<&'a T, ServiceError> {
        batch
            .column_by_name(name)
            .and_then(|column| column.as_any().downcast_ref::<T>())
            .ok_or_else(|| self.no_column(name))
    }

    pub(super) fn metrics(self) -> Metrics {
        Metrics {
            default_window: self.window.defaulted.then_some(DEFAULT_WINDOW),
            phases: self.phases,
            ..Metrics::default()
        }
    }
}
