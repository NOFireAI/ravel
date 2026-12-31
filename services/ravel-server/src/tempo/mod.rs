//! The Tempo-compatible routes a Grafana Tempo data source reads, under the
//! `/tempo` prefix (ADR-5697 decisions 1 to 4, as amended).
//!
//! | Route | Answer |
//! |---|---|
//! | `GET /tempo/api/echo` | `echo` |
//! | `GET /tempo/api/status/buildinfo` | Ravel's version in Tempo's field names |
//! | `GET /tempo/api/v2/traces/{trace_id}` | the trace and a metrics message; 200 with an empty trace for an unknown id |
//! | `GET /tempo/api/traces/{trace_id}` | the bare trace; 404 with no body for an unknown id |
//! | `GET /tempo/api/search` | the traces that hold a matching span ([`traceql`] states the filter) |
//! | `GET /tempo/api/v2/search/tags` | the names a filter can be built from |
//! | `GET /tempo/api/v2/search/tag/{tag}/values` | the values of one of those names |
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
//! On the trace routes `start` and `end` are Unix seconds and choose which
//! objects are listed. Any other query parameter is a 400 that names it, and so
//! is an `Accept` that names `application/vnd.grafana.llm`.
//!
//! [`QueryService::trace_request`]: crate::service::QueryService::trace_request
//! [`QueryService::sql_execute_timed`]: crate::service::QueryService::sql_execute_timed

pub mod encode;
pub mod json;
mod read;
mod search;
mod tags;
pub mod traceql;

use axum::Router;
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use opentelemetry_proto::tonic::trace::v1::TracesData;
use prost::Message;
use ravel_tenant_resolve::Principal;
use serde::Serialize;

use self::encode::EncodeError;
use crate::exemplars::Params;
use crate::service::{ApiError, QueryService, ServiceError, ServiceErrorKind};
use crate::sql::SqlState;
use crate::traces::TraceLookup;

pub const ECHO_ROUTE: &str = "/tempo/api/echo";
pub const BUILDINFO_ROUTE: &str = "/tempo/api/status/buildinfo";
pub const TRACE_V1_ROUTE: &str = "/tempo/api/traces/{trace_id}";
pub const TRACE_V2_ROUTE: &str = "/tempo/api/v2/traces/{trace_id}";
pub const SEARCH_ROUTE: &str = "/tempo/api/search";
pub const TAGS_ROUTE: &str = "/tempo/api/v2/search/tags";
pub const TAG_VALUES_ROUTE: &str = "/tempo/api/v2/search/tag/{tag}/values";

const PROTOBUF_MEDIA_TYPE: &str = "application/protobuf";
/// Tempo's reduced trace for language models, which ADR-5697 decision 2
/// refuses.
const LLM_MEDIA_TYPE: &str = "application/vnd.grafana.llm";

/// The query parameters a trace route takes.
const TRACE_PARAMS: [&str; 2] = ["start", "end"];

/// The `/tempo` router.
pub fn router(state: SqlState) -> Router {
    Router::new()
        .route(ECHO_ROUTE, get(echo))
        .route(BUILDINFO_ROUTE, get(buildinfo))
        .route(TRACE_V1_ROUTE, get(trace_v1))
        .route(TRACE_V2_ROUTE, get(trace_v2))
        .route(SEARCH_ROUTE, get(search::handle))
        .route(TAGS_ROUTE, get(tags::names))
        .route(TAG_VALUES_ROUTE, get(tags::values))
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

/// Authenticate, and give the query service that audits as the caller.
fn service_for(
    state: &SqlState,
    headers: &HeaderMap,
) -> Result<(QueryService, Principal), ServiceError> {
    let principal =
        crate::service::authenticate_principal(state.tenant_resolver.as_ref(), headers)?;
    let service = state
        .service()
        .with_audit_subject(ravel_query::http::audit_subject(&principal));
    Ok((service, principal))
}

/// A parameter in Unix seconds, as nanoseconds.
fn seconds_param(params: &Params, name: &str) -> Result<Option<i64>, ApiError> {
    params
        .first(name)
        .map(|raw| {
            let secs = raw
                .parse::<f64>()
                .map_err(|_| ApiError::invalid_param(name, raw))?;
            crate::sql::seconds_to_ns(name, secs)
        })
        .transpose()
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
    match lookup(&state, trace_id, req).await {
        Ok((_, trace)) if trace.resource_spans.is_empty() => StatusCode::NOT_FOUND.into_response(),
        Ok((TraceFormat::Protobuf, trace)) => protobuf_response(&trace),
        Ok((TraceFormat::Json, trace)) => {
            axum::Json(json::trace_json(&trace, "batches")).into_response()
        }
        Err(err) => err.into_response(),
    }
}

async fn trace_v2(
    State(state): State<SqlState>,
    trace_id: Result<Path<String>, PathRejection>,
    req: Request<Body>,
) -> Response {
    match lookup(&state, trace_id, req).await {
        Ok((TraceFormat::Protobuf, trace)) => protobuf_response(&TraceByIdResponse {
            trace: Some(trace),
            metrics: Some(TraceByIdMetrics {}),
        }),
        Ok((TraceFormat::Json, trace)) => axum::Json(TraceByIdJson {
            trace: json::trace_json(&trace, "resourceSpans"),
            metrics: serde_json::Map::new(),
        })
        .into_response(),
        Err(err) => err.into_response(),
    }
}

/// Authenticate, parse and run one trace lookup, and say which body format the
/// request asked for. The path arrives unextracted so that one that is not
/// UTF-8 is refused after authentication and in the error envelope, as every
/// other bad id is.
async fn lookup(
    state: &SqlState,
    path: Result<Path<String>, PathRejection>,
    req: Request<Body>,
) -> Result<(TraceFormat, TracesData), ServiceError> {
    let (service, principal) = service_for(state, req.headers())?;
    let tenant_hash = principal.tenant.hash();
    let format = trace_format(req.headers())?;
    let Path(raw_trace_id) = path.map_err(|err| {
        ApiError::bad_request(format!(
            "{}: expected 1 to 32 hexadecimal characters",
            err.body_text()
        ))
    })?;
    let lookup = parse_lookup(&raw_trace_id, req.uri().query(), state.max_deadline)?;

    let request = service.trace_request(&lookup)?;
    let execution = service.sql_execute_timed(tenant_hash, &request).await?;
    crate::sql::record_postings(&execution.outcome);
    let trace = encode::encode_trace(execution.outcome.output.batches())
        .map_err(|err| encode_error(err, tenant_hash))?;
    Ok((format, trace))
}

/// An undecodable reserved attribute is told to the client, because its message
/// holds a span id of the caller's own trace and a fixed key. Any other fault
/// takes the redacted message of an internal SQL error.
fn encode_error(err: EncodeError, tenant_hash: ravel_types::TenantHash) -> ServiceError {
    match err {
        EncodeError::ReservedAttribute { .. } => {
            tracing::warn!(tenant = %tenant_hash.to_hex(), error = %err, "tempo trace encoding failed");
            ServiceError::new(
                ServiceErrorKind::Internal,
                ApiError {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    error_type: "internal",
                    message: err.to_string(),
                },
            )
        }
        EncodeError::Column(_) | EncodeError::NegativeTimestamp(_) => ServiceError::from_sql(
            ravel_sql::SqlError::Internal(format!("tempo trace encoding: {err}")),
            tenant_hash,
        ),
    }
}

/// The lookup a trace route's path and query string ask for.
fn parse_lookup(
    raw_trace_id: &str,
    query: Option<&str>,
    max_deadline: std::time::Duration,
) -> Result<TraceLookup, ApiError> {
    let trace_id = parse_short_trace_id(raw_trace_id)?;
    let params = Params::parse(query, None);
    if let Some(name) = params.first_unlisted(&TRACE_PARAMS) {
        return Err(ApiError::bad_request(format!(
            "unsupported parameter {name:?}: this route takes \"start\" and \"end\""
        )));
    }
    Ok(TraceLookup {
        trace_id,
        start_ns: seconds_param(&params, "start")?,
        end_ns: seconds_param(&params, "end")?,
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

/// The body a trace route answers with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TraceFormat {
    Protobuf,
    Json,
}

/// The body format the `Accept` headers select: a 400 when an acceptable media
/// range is [`LLM_MEDIA_TYPE`], protobuf when one is [`PROTOBUF_MEDIA_TYPE`],
/// and JSON otherwise. A range with `q=0` is not acceptable; no other weight
/// changes the choice.
fn trace_format(headers: &HeaderMap) -> Result<TraceFormat, ApiError> {
    let mut format = TraceFormat::Json;
    for range in headers
        .get_all(header::ACCEPT)
        .iter()
        .flat_map(|value| value.as_bytes().split(|b| *b == b','))
    {
        let mut parts = range.split(|b| *b == b';').map(<[u8]>::trim_ascii);
        let media = parts.next().unwrap_or_default();
        if parts.find_map(weight).is_some_and(is_zero_weight) {
            continue;
        }
        if media.eq_ignore_ascii_case(LLM_MEDIA_TYPE.as_bytes()) {
            return Err(ApiError::bad_request(format!(
                "unsupported Accept media type {LLM_MEDIA_TYPE:?}: this route answers with \
                 {PROTOBUF_MEDIA_TYPE:?} or \"application/json\""
            )));
        }
        if media.eq_ignore_ascii_case(PROTOBUF_MEDIA_TYPE.as_bytes()) {
            format = TraceFormat::Protobuf;
        }
    }
    Ok(format)
}

/// The value of a media range's `q` parameter, if `param` is one.
fn weight(param: &[u8]) -> Option<&[u8]> {
    match param {
        [b'q' | b'Q', b'=', value @ ..] => Some(value),
        _ => None,
    }
}

/// Whether `value` is one of RFC 9110's spellings of a zero weight. A malformed
/// weight is not, so it counts as 1.
fn is_zero_weight(value: &[u8]) -> bool {
    matches!(value, b"0" | b"0." | b"0.0" | b"0.00" | b"0.000")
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
    use proptest::prelude::*;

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

    fn accept(lines: &[&[u8]]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for line in lines {
            headers.append(
                header::ACCEPT,
                HeaderValue::from_bytes(line).expect("a header value"),
            );
        }
        headers
    }

    #[test]
    fn accept_selects_protobuf_json_or_a_refusal() {
        use TraceFormat::{Json, Protobuf};
        for (value, expected) in [
            ("application/protobuf", Some(Protobuf)),
            (
                "Application/Protobuf;q=0.9, application/json",
                Some(Protobuf),
            ),
            ("application/json, application/protobuf", Some(Protobuf)),
            ("application/json;q=0, application/protobuf", Some(Protobuf)),
            ("application/json", Some(Json)),
            ("*/*", Some(Json)),
            ("", Some(Json)),
            ("application/protobuf-delimited", Some(Json)),
            ("application/protobuf;q=0", Some(Json)),
            ("application/protobuf ; Q=0.000", Some(Json)),
            ("application/protobuf;v=1;q=0.0", Some(Json)),
            ("application/protobuf;q=0.001", Some(Protobuf)),
            // A malformed weight counts as 1.
            ("application/protobuf;q=", Some(Protobuf)),
            ("application/protobuf;q=none", Some(Protobuf)),
            ("application/protobuf;q=-0", Some(Protobuf)),
            ("application/protobuf;q=0.0000", Some(Protobuf)),
            ("application/vnd.grafana.llm", None),
            ("Application/Vnd.Grafana.LLM; v=1", None),
            ("application/protobuf, application/vnd.grafana.llm", None),
            ("application/vnd.grafana.llm;q=0", Some(Json)),
            ("application/vnd.grafana.llm.v2+json", Some(Json)),
        ] {
            assert_eq!(
                trace_format(&accept(&[value.as_bytes()])).ok(),
                expected,
                "{value}"
            );
        }
        assert_eq!(trace_format(&HeaderMap::new()).ok(), Some(Json));
        assert_eq!(
            trace_format(&accept(&[b"\xff\xfe", b"application/protobuf"])).ok(),
            Some(Protobuf),
            "a second header line counts"
        );
        assert_eq!(trace_format(&accept(&[b"\xff;q=\xfe"])).ok(), Some(Json));
    }

    /// Header values of any legal bytes, thick with the pieces of the ranges
    /// [`trace_format`] tells apart.
    fn arb_accept_line() -> impl Strategy<Value = Vec<u8>> {
        let piece = prop_oneof![
            prop::sample::select(vec![
                PROTOBUF_MEDIA_TYPE,
                LLM_MEDIA_TYPE,
                "application/json",
                ",",
                ";",
                ";q=0",
                ";q=0.5",
                ";q=",
                " ",
            ])
            .prop_map(|piece| piece.as_bytes().to_vec()),
            prop::collection::vec(prop_oneof![Just(b'\t'), 0x20u8..0x7f, 0x80u8..], 0..6),
        ];
        prop::collection::vec(piece, 0..8).prop_map(|pieces| pieces.concat())
    }

    fn holds(lines: &[Vec<u8>], media: &str) -> bool {
        lines.iter().any(|line| {
            line.to_ascii_lowercase()
                .windows(media.len())
                .any(|window| window == media.as_bytes())
        })
    }

    proptest! {
        /// Any header bytes give protobuf, JSON or a 400 that names the media
        /// type; neither of the first and last comes without its media type in
        /// the header, and a plain range on a line of its own is honoured.
        #[test]
        fn any_accept_bytes_give_protobuf_json_or_a_refusal(
            lines in prop::collection::vec(arb_accept_line(), 0..3),
        ) {
            let with = |extra: Option<&str>| {
                let mut all: Vec<&[u8]> = lines.iter().map(Vec::as_slice).collect();
                all.extend(extra.map(str::as_bytes));
                trace_format(&accept(&all))
            };
            match with(None) {
                Ok(TraceFormat::Protobuf) => prop_assert!(holds(&lines, PROTOBUF_MEDIA_TYPE)),
                Ok(TraceFormat::Json) => {
                    prop_assert_eq!(
                        with(Some(PROTOBUF_MEDIA_TYPE)).ok(),
                        Some(TraceFormat::Protobuf)
                    );
                }
                Err(err) => {
                    prop_assert!(holds(&lines, LLM_MEDIA_TYPE));
                    prop_assert_eq!(err.status, StatusCode::BAD_REQUEST);
                    prop_assert!(err.message.contains(LLM_MEDIA_TYPE));
                }
            }
            prop_assert!(with(Some(LLM_MEDIA_TYPE)).is_err());
        }
    }
}
