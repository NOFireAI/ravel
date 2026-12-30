//! `GET /tempo/api/search` (ADR-5697 decision 3 as amended): two reads.
//!
//! The first scans `spans` with the filter and gives the newest distinct
//! traces that hold a matching span, with each trace's matching spans. The
//! second reads the root span and the time bounds of those traces by a
//! `trace_id` list over the same window.

use std::collections::HashMap;

use arrow::array::{
    Array, FixedSizeBinaryArray, Int64Array, StringArray, TimestampNanosecondArray, UInt8Array,
};
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use super::read::{self, Metrics, Reads};
use super::traceql::{self, Condition, DurationOp, Filter, Status, TextField};
use crate::exemplars::Params;
use crate::service::{ApiError, ServiceError};
use crate::sql::SqlState;

const PARAMS: [&str; 8] = [
    "q",
    "tags",
    "minDuration",
    "maxDuration",
    "limit",
    "start",
    "end",
    "spss",
];
const LEGACY_PARAMS: [&str; 3] = ["tags", "minDuration", "maxDuration"];

const DEFAULT_LIMIT: usize = 20;
/// Under [`ravel_sql`]'s cap of 1,024 on a `trace_id` key set.
const MAX_LIMIT: usize = 1_000;
const DEFAULT_SPSS: usize = 3;
const MAX_SPSS: usize = 100;

const NS_PER_MS: i64 = 1_000_000;

#[derive(Serialize)]
struct SearchResponse {
    traces: Vec<TraceJson>,
    metrics: Metrics,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TraceJson {
    #[serde(rename = "traceID")]
    trace_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    root_service_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    root_trace_name: Option<String>,
    start_time_unix_nano: String,
    duration_ms: i64,
    span_set: SpanSetJson,
    span_sets: [SpanSetJson; 1],
}

#[derive(Clone, Serialize)]
struct SpanSetJson {
    spans: Vec<SpanJson>,
    /// Every matching span of the trace, listed or not.
    matched: i64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct SpanJson {
    #[serde(rename = "spanID")]
    span_id: String,
    name: String,
    start_time_unix_nano: String,
    duration_nanos: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    attributes: Vec<AttributeJson>,
}

#[derive(Clone, Serialize)]
struct AttributeJson {
    key: String,
    value: StringValueJson,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct StringValueJson {
    string_value: String,
}

/// What a request asks for, its window aside.
struct Search {
    filter: Filter,
    limit: usize,
    spss: usize,
}

pub(super) async fn handle(State(state): State<SqlState>, req: Request<Body>) -> Response {
    match run(&state, req).await {
        Ok(body) => axum::Json(body).into_response(),
        Err(err) => err.into_response(),
    }
}

async fn run(state: &SqlState, req: Request<Body>) -> Result<SearchResponse, ServiceError> {
    let (service, principal) = super::service_for(state, req.headers())?;
    let params = read::params(req.uri().query(), &PARAMS)?;
    let search = Search {
        filter: filter(&params)?,
        limit: read::count(&params, "limit", DEFAULT_LIMIT, MAX_LIMIT)?,
        spss: read::count(&params, "spss", DEFAULT_SPSS, MAX_SPSS)?,
    };
    let now_ns = service.now_ns();
    let window = read::window(&params, now_ns)?;

    let mut reads = Reads::new(state, service, &principal, window, now_ns);
    let matches = matching_traces(&mut reads, &search).await?;
    let mut bounds = if matches.is_empty() {
        HashMap::new()
    } else {
        trace_bounds(&mut reads, &matches).await?
    };

    // A trace erased between the two reads has no bounds and is left out.
    let mut traces: Vec<(Bounds, Match)> = matches
        .into_iter()
        .filter_map(|m| Some((bounds.remove(&m.trace_id)?, m)))
        .collect();
    traces.sort_by_key(|(b, m)| (std::cmp::Reverse(b.start_ns), m.trace_id));
    Ok(SearchResponse {
        traces: traces.into_iter().map(|(b, m)| trace_json(b, m)).collect(),
        metrics: reads.metrics(),
    })
}

/// The filter of `q`, or of the legacy parameters.
fn filter(params: &Params) -> Result<Filter, ApiError> {
    let legacy = LEGACY_PARAMS
        .iter()
        .find(|name| params.first(name).is_some());
    if let Some(filter) = read::traceql(params, "q")? {
        return match legacy {
            None => Ok(filter),
            Some(name) => Err(ApiError::bad_request(format!(
                "parameter \"q\" cannot be used together with {name:?}"
            ))),
        };
    }
    let mut filter = match params.first("tags") {
        Some(raw) => traceql::parse_tags(raw).map_err(|err| read::refused("tags", &err))?,
        None => Filter::default(),
    };
    for (name, op) in [
        ("minDuration", DurationOp::GreaterOrEqual),
        ("maxDuration", DurationOp::LessOrEqual),
    ] {
        if let Some(raw) = params.first(name) {
            let ns = traceql::parse_duration(raw).map_err(|err| read::refused(name, &err))?;
            filter.conditions.push(Condition::Duration { op, ns });
        }
    }
    Ok(filter)
}

/// The attributes a filter names, which its matching spans list: status, then
/// the service name, then attribute keys in the filter's order, as Tempo has
/// them. The span name and the duration are members of the span itself.
struct Named {
    status: bool,
    /// Key and the SQL expression of its value. A key is here once, whatever
    /// scopes the filter names it under, because they read one stored value.
    keys: Vec<(String, String)>,
}

impl Named {
    fn of(filter: &Filter) -> Named {
        let mut named = Named {
            status: false,
            keys: Vec::new(),
        };
        let fields = |service: bool| {
            filter.conditions.iter().filter_map(move |c| match c {
                Condition::Text { field, .. } => {
                    (matches!(field, TextField::ServiceName) == service).then_some(field)
                }
                _ => None,
            })
        };
        for field in fields(true).chain(fields(false)) {
            let key = match field {
                TextField::ServiceName => "service.name",
                TextField::Attribute { key, .. } => key,
                TextField::Name => continue,
            };
            if !named.keys.iter().any(|(k, _)| k == key) {
                named.keys.push((key.to_string(), field.sql()));
            }
        }
        named.status = filter
            .conditions
            .iter()
            .any(|c| matches!(c, Condition::Status(_)));
        named
    }
}

/// The first statement. Each trace gives at most `spss` rows, numbered from
/// its earliest matching span, and the rows of one trace stand together, so
/// `limit * spss` rows hold at least the first `limit` traces.
fn match_statement(search: &Search, named: &Named) -> String {
    let columns = "\"trace_id\", \"span_id\", \"name\", \"start_ts\", \"duration_ns\", \
                   \"status_code\"";
    let mut selected = columns.to_string();
    let mut carried = columns.to_string();
    for (i, (_, sql)) in named.keys.iter().enumerate() {
        selected.push_str(&format!(", {sql} AS \"a{i}\""));
        carried.push_str(&format!(", \"a{i}\""));
    }
    let filter = search
        .filter
        .sql()
        .map(|sql| format!(" WHERE {sql}"))
        .unwrap_or_default();
    format!(
        "SELECT * FROM (SELECT {carried}, \
         COUNT(*) OVER (PARTITION BY \"trace_id\") AS \"matched\", \
         MAX(\"start_ts\") OVER (PARTITION BY \"trace_id\") AS \"newest\", \
         ROW_NUMBER() OVER (PARTITION BY \"trace_id\" ORDER BY \"start_ts\", \"span_id\") \
         AS \"nth\" \
         FROM (SELECT {selected} FROM spans{filter}) AS \"m\") AS \"n\" \
         WHERE \"nth\" <= {spss} \
         ORDER BY \"newest\" DESC, \"trace_id\", \"nth\" LIMIT {rows}",
        spss = search.spss,
        rows = search.limit * search.spss,
    )
}

/// A trace with a matching span.
struct Match {
    trace_id: [u8; 16],
    set: SpanSetJson,
}

/// The first read: the `limit` traces whose newest matching span is newest.
async fn matching_traces(reads: &mut Reads, search: &Search) -> Result<Vec<Match>, ServiceError> {
    let named = Named::of(&search.filter);
    let batches = reads.run("match", match_statement(search, &named)).await?;
    let mut matches: Vec<Match> = Vec::new();
    for batch in &batches {
        let trace_ids: &FixedSizeBinaryArray = reads.column(batch, "trace_id")?;
        let span_ids: &FixedSizeBinaryArray = reads.column(batch, "span_id")?;
        let names: &StringArray = reads.column(batch, "name")?;
        let starts: &TimestampNanosecondArray = reads.column(batch, "start_ts")?;
        let durations: &Int64Array = reads.column(batch, "duration_ns")?;
        let statuses: &UInt8Array = reads.column(batch, "status_code")?;
        let matched: &Int64Array = reads.column(batch, "matched")?;
        let values = (0..named.keys.len())
            .map(|i| reads.column::<StringArray>(batch, &format!("a{i}")))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            let trace_id = <[u8; 16]>::try_from(trace_ids.value(row))
                .map_err(|_| reads.no_column("trace_id"))?;
            let mut attributes = Vec::new();
            if named.status {
                let status = Status::from_code(statuses.value(row))
                    .ok_or_else(|| reads.no_column("status_code"))?;
                attributes.push(attribute("status", status.as_str()));
            }
            for ((key, _), values) in named.keys.iter().zip(&values) {
                if values.is_valid(row) {
                    attributes.push(attribute(key, values.value(row)));
                }
            }
            let span = SpanJson {
                span_id: hex(span_ids.value(row)),
                name: names.value(row).to_string(),
                start_time_unix_nano: starts.value(row).to_string(),
                duration_nanos: durations.value(row).to_string(),
                attributes,
            };
            let full = matches.len() == search.limit;
            match matches.last_mut() {
                Some(last) if last.trace_id == trace_id => last.set.spans.push(span),
                _ if full => return Ok(matches),
                _ => matches.push(Match {
                    trace_id,
                    set: SpanSetJson {
                        spans: vec![span],
                        matched: matched.value(row),
                    },
                }),
            }
        }
    }
    Ok(matches)
}

fn attribute(key: &str, value: &str) -> AttributeJson {
    AttributeJson {
        key: key.to_string(),
        value: StringValueJson {
            string_value: value.to_string(),
        },
    }
}

/// What the second read finds of one trace inside the window.
struct Bounds {
    start_ns: i64,
    end_ns: i64,
    root: Option<Root>,
}

struct Root {
    service: Option<String>,
    name: String,
}

/// The second statement: one row per trace, its earliest root span's when it
/// has one in the window and another span's when it has none.
fn bounds_statement(matches: &[Match]) -> String {
    let ids = matches
        .iter()
        .map(|m| format!("X'{}'", hex(&m.trace_id)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT * FROM (SELECT \"trace_id\", \"parent_span_id\", \"name\", \"service_name\", \
         MIN(\"start_ts\") OVER (PARTITION BY \"trace_id\") AS \"first\", \
         MAX(\"end_ts\") OVER (PARTITION BY \"trace_id\") AS \"last\", \
         ROW_NUMBER() OVER (PARTITION BY \"trace_id\" \
         ORDER BY \"parent_span_id\" IS NOT NULL, \"start_ts\", \"span_id\") AS \"nth\" \
         FROM spans WHERE \"trace_id\" IN ({ids})) AS \"t\" WHERE \"nth\" = 1"
    )
}

async fn trace_bounds(
    reads: &mut Reads,
    matches: &[Match],
) -> Result<HashMap<[u8; 16], Bounds>, ServiceError> {
    let batches = reads.run("roots", bounds_statement(matches)).await?;
    let mut bounds = HashMap::new();
    for batch in &batches {
        let trace_ids: &FixedSizeBinaryArray = reads.column(batch, "trace_id")?;
        let firsts: &TimestampNanosecondArray = reads.column(batch, "first")?;
        let lasts: &TimestampNanosecondArray = reads.column(batch, "last")?;
        let parents: &FixedSizeBinaryArray = reads.column(batch, "parent_span_id")?;
        let names: &StringArray = reads.column(batch, "name")?;
        let services: &StringArray = reads.column(batch, "service_name")?;
        for row in 0..batch.num_rows() {
            let trace_id = <[u8; 16]>::try_from(trace_ids.value(row))
                .map_err(|_| reads.no_column("trace_id"))?;
            bounds.insert(
                trace_id,
                Bounds {
                    start_ns: firsts.value(row),
                    end_ns: lasts.value(row),
                    root: parents.is_null(row).then(|| Root {
                        name: names.value(row).to_string(),
                        service: services
                            .is_valid(row)
                            .then(|| services.value(row).to_string()),
                    }),
                },
            );
        }
    }
    Ok(bounds)
}

fn trace_json(bounds: Bounds, matched: Match) -> TraceJson {
    let (root_service_name, root_trace_name) = match bounds.root {
        Some(root) => (root.service, Some(root.name)),
        None => (None, None),
    };
    TraceJson {
        trace_id: hex(&matched.trace_id),
        root_service_name,
        root_trace_name,
        start_time_unix_nano: bounds.start_ns.to_string(),
        duration_ms: bounds.end_ns.saturating_sub(bounds.start_ns).max(0) / NS_PER_MS,
        span_set: matched.set.clone(),
        span_sets: [matched.set],
    }
}

/// Every byte as two lowercase digits, leading zeros kept.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
