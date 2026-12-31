//! `GET /tempo/api/search` (ADR-5697 decision 3 as amended): three reads over
//! one window.
//!
//! The first aggregates the matching spans by trace and gives the newest
//! `limit` trace ids. The second lists the matching spans of those traces, and
//! the third reads their root spans, time bounds and match counts, both by a
//! `trace_id` list. The aggregation comes first so that only the scan, and no
//! operator above it, holds the matching spans of the whole window.

use std::collections::HashMap;

use arrow::array::{
    Array, FixedSizeBinaryArray, Int64Array, StringArray, StructArray, TimestampNanosecondArray,
    UInt8Array,
};
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use super::read::{self, BodyMetrics, Metrics, Reads};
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
    metrics: BodyMetrics,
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
    duration_ms: u32,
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

type TraceId = [u8; 16];

/// What a request asks for, its window aside.
struct Search {
    filter: Filter,
    limit: usize,
    spss: usize,
}

pub(super) async fn handle(State(state): State<SqlState>, req: Request<Body>) -> Response {
    match run(&state, req).await {
        Ok((traces, metrics)) => metrics.respond(SearchResponse {
            traces,
            metrics: metrics.body(),
        }),
        Err(err) => err.into_response(),
    }
}

async fn run(
    state: &SqlState,
    req: Request<Body>,
) -> Result<(Vec<TraceJson>, Metrics), ServiceError> {
    let (service, principal) = super::service_for(state, req.headers())?;
    let params = read::params(req.uri().query(), &PARAMS)?;
    let search = Search {
        filter: filter(&params)?,
        limit: read::count(&params, "limit", DEFAULT_LIMIT, MAX_LIMIT)?,
        spss: read::count(&params, "spss", DEFAULT_SPSS, MAX_SPSS)?,
    };
    let named = Named::of(&search.filter);
    check_size(&search, &named)?;
    let now_ns = service.now_ns();
    let window = read::window(&params, now_ns)?;

    let mut reads = Reads::new(state, service, &principal, window, now_ns);
    let ids = newest_traces(&mut reads, &search).await?;
    let mut traces = Vec::new();
    if !ids.is_empty() {
        let mut spans = matching_spans(&mut reads, &search, &named, &ids).await?;
        let mut found = found_traces(&mut reads, &search, &ids).await?;
        // A trace erased between the reads is missing from a later one and is
        // left out.
        traces.extend(
            ids.into_iter()
                .filter_map(|id| Some((id, found.remove(&id)?, spans.remove(&id)?))),
        );
    }
    traces.sort_by_key(|(id, found, _)| (std::cmp::Reverse(found.start_ns), *id));
    let traces = traces
        .into_iter()
        .map(|(id, found, spans)| trace_json(id, found, spans))
        .collect();
    Ok((traces, reads.metrics()))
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

/// `ids` as the elements of a SQL `IN` list.
fn id_list(ids: &[TraceId]) -> String {
    ids.iter()
        .map(|id| format!("X'{}'", hex(id)))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The first statement: the `limit` traces whose newest matching span is
/// newest, the lower trace id first on a tie. It keeps one group per trace,
/// so nothing above the scan holds a span.
fn newest_statement(search: &Search) -> String {
    let filter = search
        .filter
        .sql()
        .map(|sql| format!(" WHERE {sql}"))
        .unwrap_or_default();
    format!(
        "SELECT \"trace_id\", MAX(\"start_ts\") AS \"newest\" FROM spans{filter} \
         GROUP BY \"trace_id\" ORDER BY \"newest\" DESC, \"trace_id\" LIMIT {limit}",
        limit = search.limit,
    )
}

/// The second statement: the `spss` earliest matching spans of each trace in
/// `ids`. `ROW_NUMBER` needs no row after the one it numbers, so its input is
/// sorted and not collected per trace.
fn match_statement(search: &Search, named: &Named, ids: &[TraceId]) -> String {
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
        .map(|sql| format!(" AND {sql}"))
        .unwrap_or_default();
    format!(
        "SELECT * FROM (SELECT {carried}, \
         ROW_NUMBER() OVER (PARTITION BY \"trace_id\" ORDER BY \"start_ts\", \"span_id\") \
         AS \"nth\" \
         FROM (SELECT {selected} FROM spans WHERE \"trace_id\" IN ({ids}){filter}) AS \"m\") \
         AS \"n\" WHERE \"nth\" <= {spss} ORDER BY \"trace_id\", \"nth\"",
        ids = id_list(ids),
        spss = search.spss,
    )
}

/// The third statement: of each trace in `ids`, the time bounds, the number of
/// matching spans, and the root span with the lowest start and then the lowest
/// span id. It keeps one group per trace.
fn roots_statement(search: &Search, ids: &[TraceId]) -> String {
    let filter = search
        .filter
        .sql()
        .map(|sql| format!(" FILTER (WHERE {sql})"))
        .unwrap_or_default();
    format!(
        "SELECT \"trace_id\", MIN(\"start_ts\") AS \"first\", MAX(\"end_ts\") AS \"last\", \
         COUNT(*){filter} AS \"matched\", \
         MIN(CASE WHEN \"parent_span_id\" IS NULL THEN named_struct('start_ts', \"start_ts\", \
         'span_id', \"span_id\", 'name', \"name\", 'service_name', \"service_name\") END) \
         AS \"root\" \
         FROM spans WHERE \"trace_id\" IN ({ids}) GROUP BY \"trace_id\"",
        ids = id_list(ids),
    )
}

/// Refuse a filter that the later statements could not hold, so that whether a
/// query is accepted does not depend on whether the first read finds a trace.
fn check_size(search: &Search, named: &Named) -> Result<(), ApiError> {
    let ids = vec![[0; 16]; search.limit];
    for sql in [
        match_statement(search, named, &ids),
        roots_statement(search, &ids),
    ] {
        ravel_sql::complexity_guard::check(&sql)
            .map_err(|err| ApiError::bad_request(format!("the query is too large: {err}")))?;
    }
    Ok(())
}

/// The first read.
async fn newest_traces(reads: &mut Reads, search: &Search) -> Result<Vec<TraceId>, ServiceError> {
    let batches = reads.run("newest", newest_statement(search)).await?;
    let mut ids = Vec::new();
    for batch in &batches {
        let trace_ids: &FixedSizeBinaryArray = reads.column(batch, "trace_id")?;
        for row in 0..batch.num_rows() {
            ids.push(trace_id(reads, trace_ids, row)?);
        }
    }
    Ok(ids)
}

fn trace_id(
    reads: &Reads,
    column: &FixedSizeBinaryArray,
    row: usize,
) -> Result<TraceId, ServiceError> {
    TraceId::try_from(column.value(row)).map_err(|_| reads.no_column("trace_id"))
}

/// The second read: the listed spans of each trace, earliest first.
async fn matching_spans(
    reads: &mut Reads,
    search: &Search,
    named: &Named,
    ids: &[TraceId],
) -> Result<HashMap<TraceId, Vec<SpanJson>>, ServiceError> {
    let batches = reads
        .run("match", match_statement(search, named, ids))
        .await?;
    let mut spans: HashMap<TraceId, Vec<SpanJson>> = HashMap::new();
    for batch in &batches {
        let trace_ids: &FixedSizeBinaryArray = reads.column(batch, "trace_id")?;
        let span_ids: &FixedSizeBinaryArray = reads.column(batch, "span_id")?;
        let names: &StringArray = reads.column(batch, "name")?;
        let starts: &TimestampNanosecondArray = reads.column(batch, "start_ts")?;
        let durations: &Int64Array = reads.column(batch, "duration_ns")?;
        let statuses: &UInt8Array = reads.column(batch, "status_code")?;
        let values = (0..named.keys.len())
            .map(|i| reads.column::<StringArray>(batch, &format!("a{i}")))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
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
            spans
                .entry(trace_id(reads, trace_ids, row)?)
                .or_default()
                .push(SpanJson {
                    span_id: hex(span_ids.value(row)),
                    name: names.value(row).to_string(),
                    start_time_unix_nano: starts.value(row).to_string(),
                    duration_nanos: durations.value(row).to_string(),
                    attributes,
                });
        }
    }
    Ok(spans)
}

fn attribute(key: &str, value: &str) -> AttributeJson {
    AttributeJson {
        key: key.to_string(),
        value: StringValueJson {
            string_value: value.to_string(),
        },
    }
}

/// What the third read finds of one trace inside the window.
struct Found {
    start_ns: i64,
    end_ns: i64,
    matched: i64,
    root: Option<Root>,
}

struct Root {
    service: Option<String>,
    name: String,
}

/// The third read.
async fn found_traces(
    reads: &mut Reads,
    search: &Search,
    ids: &[TraceId],
) -> Result<HashMap<TraceId, Found>, ServiceError> {
    let batches = reads.run("roots", roots_statement(search, ids)).await?;
    let mut found = HashMap::new();
    for batch in &batches {
        let trace_ids: &FixedSizeBinaryArray = reads.column(batch, "trace_id")?;
        let firsts: &TimestampNanosecondArray = reads.column(batch, "first")?;
        let lasts: &TimestampNanosecondArray = reads.column(batch, "last")?;
        let matched: &Int64Array = reads.column(batch, "matched")?;
        let roots: &StructArray = reads.column(batch, "root")?;
        let member = |name: &str| {
            roots
                .column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| reads.no_column(name))
        };
        let (names, services) = (member("name")?, member("service_name")?);
        for row in 0..batch.num_rows() {
            found.insert(
                trace_id(reads, trace_ids, row)?,
                Found {
                    start_ns: firsts.value(row),
                    end_ns: lasts.value(row),
                    matched: matched.value(row),
                    root: roots.is_valid(row).then(|| Root {
                        name: names.value(row).to_string(),
                        service: services
                            .is_valid(row)
                            .then(|| services.value(row).to_string()),
                    }),
                },
            );
        }
    }
    Ok(found)
}

fn trace_json(id: TraceId, found: Found, spans: Vec<SpanJson>) -> TraceJson {
    let ms = found.end_ns.saturating_sub(found.start_ns).max(0) / NS_PER_MS;
    let (root_service_name, root_trace_name) = match found.root {
        Some(root) => (root.service, Some(root.name)),
        None => (None, None),
    };
    let set = SpanSetJson {
        spans,
        matched: found.matched,
    };
    TraceJson {
        trace_id: hex(&id),
        root_service_name,
        root_trace_name,
        start_time_unix_nano: found.start_ns.to_string(),
        // Tempo's field is 32 bits wide, and Grafana refuses the whole answer
        // for a larger number.
        duration_ms: u32::try_from(ms).unwrap_or(u32::MAX),
        span_set: set.clone(),
        span_sets: [set],
    }
}

/// Every byte as two lowercase digits, leading zeros kept.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
