//! The Tempo-compatible routes a Grafana Tempo data source reads, under the
//! `/tempo` prefix (ADR-5697 decisions 1 and 2, as amended).
//!
//! | Route | Answer |
//! |---|---|
//! | `GET /tempo/api/echo` | `echo` |
//! | `GET /tempo/api/status/buildinfo` | Ravel's version in Tempo's field names |
//! | `GET /tempo/api/v2/traces/{trace_id}` | the trace and a metrics message; 200 with an empty trace for an unknown id |
//! | `GET /tempo/api/traces/{trace_id}` | the bare trace; 404 with no body for an unknown id |
//!
//! Every route authenticates through the listener's own tenant resolver, and
//! the tenant comes from the credential alone: `X-Scope-OrgID` is not read.
//!
//! A trace lookup is [`TraceLookup`] through [`QueryService::trace_request`]
//! and [`QueryService::sql_execute_timed`], the path of
//! `GET /api/traces/{trace_id}`, so the no-window rule, admission, the
//! deadline, cost accounting, the audit record and error redaction are that
//! route's. [`encode::encode_trace`] turns the rows into the OTLP trace
//! message and [`json::trace_json`] spells it as Tempo's JSON.
//!
//! `start` and `end` are Unix seconds and choose which objects are listed.
//! Any other query parameter is a 400 that names it.
//!
//! [`QueryService::trace_request`]: crate::service::QueryService::trace_request
//! [`QueryService::sql_execute_timed`]: crate::service::QueryService::sql_execute_timed

pub mod encode;
pub mod json;

use axum::Router;
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use opentelemetry_proto::tonic::trace::v1::TracesData;
use prost::Message;
use serde::Serialize;

use crate::service::{ApiError, ServiceError};
use crate::sql::SqlState;
use crate::traces::TraceLookup;

pub const ECHO_ROUTE: &str = "/tempo/api/echo";
pub const BUILDINFO_ROUTE: &str = "/tempo/api/status/buildinfo";
pub const TRACE_V1_ROUTE: &str = "/tempo/api/traces/{trace_id}";
pub const TRACE_V2_ROUTE: &str = "/tempo/api/v2/traces/{trace_id}";

const PROTOBUF_MEDIA_TYPE: &str = "application/protobuf";

/// The query parameters a trace route takes.
const TRACE_PARAMS: [&str; 2] = ["start", "end"];

/// The `/tempo` router.
pub fn router(state: SqlState) -> Router {
    Router::new()
        .route(ECHO_ROUTE, get(echo))
        .route(BUILDINFO_ROUTE, get(buildinfo))
        .route(TRACE_V1_ROUTE, get(trace_v1))
        .route(TRACE_V2_ROUTE, get(trace_v2))
        .with_state(state)
}

/// The v2 protobuf body: the trace in field 1, metrics in field 2.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TraceByIdResponse {
    #[prost(message, optional, tag = "1")]
    pub trace: Option<TracesData>,
    #[prost(message, optional, tag = "2")]
    pub metrics: Option<TraceByIdMetrics>,
}

/// The v2 body's metrics, which Ravel leaves empty.
#[derive(Clone, PartialEq, prost::Message)]
pub struct TraceByIdMetrics {}

/// The v2 JSON body. A struct rather than a `Value`, so the members keep the
/// order Tempo writes them in.
#[derive(Serialize)]
struct TraceByIdJson {
    trace: serde_json::Value,
    metrics: serde_json::Map<String, serde_json::Value>,
}

/// Tempo's build-info fields.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BuildInfo {
    version: &'static str,
    revision: &'static str,
    branch: &'static str,
    build_user: &'static str,
    build_date: &'static str,
    go_version: &'static str,
}

fn authenticate(state: &SqlState, headers: &HeaderMap) -> Result<(), ServiceError> {
    crate::service::authenticate_principal(state.tenant_resolver.as_ref(), headers).map(|_| ())
}

async fn echo(State(state): State<SqlState>, headers: HeaderMap) -> Response {
    match authenticate(&state, &headers) {
        // Tempo ends the body with a newline.
        Ok(()) => "echo\n".into_response(),
        Err(err) => err.into_response(),
    }
}

async fn buildinfo(State(state): State<SqlState>, headers: HeaderMap) -> Response {
    match authenticate(&state, &headers) {
        Ok(()) => axum::Json(BuildInfo {
            version: env!("CARGO_PKG_VERSION"),
            revision: "",
            branch: "",
            build_user: "",
            build_date: "",
            go_version: "",
        })
        .into_response(),
        Err(err) => err.into_response(),
    }
}

async fn trace_v1(
    State(state): State<SqlState>,
    trace_id: Result<Path<String>, PathRejection>,
    req: Request<Body>,
) -> Response {
    let protobuf = wants_protobuf(req.headers());
    match lookup(&state, trace_id, req).await {
        Ok(trace) if trace.resource_spans.is_empty() => StatusCode::NOT_FOUND.into_response(),
        Ok(trace) if protobuf => protobuf_response(&trace),
        Ok(trace) => axum::Json(json::trace_json(&trace, "batches")).into_response(),
        Err(err) => err.into_response(),
    }
}

async fn trace_v2(
    State(state): State<SqlState>,
    trace_id: Result<Path<String>, PathRejection>,
    req: Request<Body>,
) -> Response {
    let protobuf = wants_protobuf(req.headers());
    match lookup(&state, trace_id, req).await {
        Ok(trace) if protobuf => protobuf_response(&TraceByIdResponse {
            trace: Some(trace),
            metrics: Some(TraceByIdMetrics {}),
        }),
        Ok(trace) => axum::Json(TraceByIdJson {
            trace: json::trace_json(&trace, "resourceSpans"),
            metrics: serde_json::Map::new(),
        })
        .into_response(),
        Err(err) => err.into_response(),
    }
}

/// Authenticate, parse and run one trace lookup. The path arrives unextracted
/// so that one that is not UTF-8 is refused after authentication and in the
/// error envelope, as every other bad id is.
async fn lookup(
    state: &SqlState,
    path: Result<Path<String>, PathRejection>,
    req: Request<Body>,
) -> Result<TracesData, ServiceError> {
    let principal =
        crate::service::authenticate_principal(state.tenant_resolver.as_ref(), req.headers())?;
    let tenant_hash = principal.tenant.hash();
    let Path(raw_trace_id) = path.map_err(|err| {
        ApiError::bad_request(format!(
            "{}: expected 1 to 32 hexadecimal characters",
            err.body_text()
        ))
    })?;
    let lookup = parse_lookup(&raw_trace_id, req.uri().query(), state.max_deadline)?;

    let service = state
        .service()
        .with_audit_subject(ravel_query::http::audit_subject(&principal));
    let request = service.trace_request(&lookup)?;
    let execution = service.sql_execute_timed(tenant_hash, &request).await?;
    crate::sql::record_postings(&execution.outcome);
    encode::encode_trace(execution.outcome.output.batches()).map_err(|err| {
        ServiceError::from_sql(
            ravel_sql::SqlError::Internal(format!("tempo trace encoding: {err}")),
            tenant_hash,
        )
    })
}

/// The lookup a trace route's path and query string ask for.
fn parse_lookup(
    raw_trace_id: &str,
    query: Option<&str>,
    max_deadline: std::time::Duration,
) -> Result<TraceLookup, ApiError> {
    let trace_id = parse_short_trace_id(raw_trace_id)?;
    let params = crate::exemplars::Params::parse(query, None);
    if let Some(name) = params.first_unlisted(&TRACE_PARAMS) {
        return Err(ApiError::bad_request(format!(
            "unsupported parameter {name:?}: this route takes \"start\" and \"end\""
        )));
    }
    let bound = |name: &'static str| -> Result<Option<i64>, ApiError> {
        params
            .first(name)
            .map(|raw| {
                let secs = raw
                    .parse::<f64>()
                    .map_err(|_| ApiError::invalid_param(name, raw))?;
                crate::sql::seconds_to_ns(name, secs)
            })
            .transpose()
    };
    Ok(TraceLookup {
        trace_id,
        start_ns: bound("start")?,
        end_ns: bound("end")?,
        min_tokens: Vec::new(),
        deadline: crate::sql::clamp_timeout(None, max_deadline)?,
        row_window: false,
        max_rows: None,
        budgets: None,
    })
}

/// Parse a trace id of 1 to 32 hex characters, padded on the left with zeros:
/// Tempo strips leading zeros from the ids it returns.
fn parse_short_trace_id(raw: &str) -> Result<[u8; 16], ApiError> {
    if raw.is_empty() || raw.len() > 32 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ApiError::bad_request(format!(
            "invalid trace id {raw:?}: expected 1 to 32 hexadecimal characters"
        )));
    }
    crate::traces::parse_trace_id(&format!("{raw:0>32}"))
}

/// Whether any media range of the `Accept` headers is `application/protobuf`.
fn wants_protobuf(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|range| range.split(';').next())
        .any(|media| media.trim().eq_ignore_ascii_case(PROTOBUF_MEDIA_TYPE))
}

fn protobuf_response(message: &impl Message) -> Response {
    (
        [(header::CONTENT_TYPE, PROTOBUF_MEDIA_TYPE)],
        message.encode_to_vec(),
    )
        .into_response()
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn a_short_trace_id_is_padded_on_the_left() {
        let mut one = [0u8; 16];
        one[15] = 0x0a;
        assert_eq!(parse_short_trace_id("a").expect("one digit"), one);
        assert_eq!(
            parse_short_trace_id("112233445566778899AABBCCDDEEFF").expect("30 digits"),
            crate::traces::parse_trace_id("00112233445566778899aabbccddeeff").expect("32 digits")
        );
        for bad in ["", "g", "0x1", " 1", "\u{e9}", &"0".repeat(33)] {
            let err = parse_short_trace_id(bad).expect_err(bad);
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{bad}");
        }
    }

    #[test]
    fn only_a_protobuf_media_range_selects_protobuf() {
        for (accept, expected) in [
            ("application/protobuf", true),
            ("Application/Protobuf;q=0.9, application/json", true),
            ("application/json, application/protobuf", true),
            ("application/json", false),
            ("*/*", false),
            ("application/protobuf-delimited", false),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header::ACCEPT, HeaderValue::from_static(accept));
            assert_eq!(wants_protobuf(&headers), expected, "{accept}");
        }
        assert!(!wants_protobuf(&HeaderMap::new()));
    }
}
