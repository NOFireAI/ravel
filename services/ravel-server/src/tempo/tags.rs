//! `GET /tempo/api/v2/search/tags` and
//! `GET /tempo/api/v2/search/tag/{tag}/values` (ADR-5697 decision 4 as
//! amended).

use arrow::array::StringArray;
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, Request, State};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use super::read::{self, BodyMetrics, Metrics, Reads};
use super::traceql::{Status, TextField};
use crate::service::{ApiError, ServiceError};
use crate::sql::SqlState;

const NAMES_PARAMS: [&str; 3] = ["limit", "start", "end"];
const VALUES_PARAMS: [&str; 5] = ["limit", "tag", "q", "start", "end"];

const DEFAULT_LIMIT: usize = 1_000;
const MAX_LIMIT: usize = 5_000;

#[derive(Serialize)]
struct NamesResponse {
    scopes: [ScopeJson; 3],
    metrics: BodyMetrics,
}

#[derive(Serialize)]
struct ScopeJson {
    name: &'static str,
    tags: &'static [&'static str],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ValuesResponse {
    tag_values: Vec<ValueJson>,
    metrics: BodyMetrics,
}

#[derive(Serialize)]
struct ValueJson {
    r#type: &'static str,
    value: String,
}

pub(super) async fn names(State(state): State<SqlState>, req: Request<Body>) -> Response {
    match run_names(&state, &req) {
        Ok((scopes, metrics)) => metrics.respond(NamesResponse {
            scopes,
            metrics: metrics.body(),
        }),
        Err(err) => err.into_response(),
    }
}

/// The names are fixed, so `limit`, `start` and `end` are checked and change
/// nothing.
fn run_names(
    state: &SqlState,
    req: &Request<Body>,
) -> Result<([ScopeJson; 3], Metrics), ServiceError> {
    let (service, _) = super::service_for(state, req.headers())?;
    let params = read::params(req.uri().query(), &NAMES_PARAMS)?;
    read::count(&params, "limit", DEFAULT_LIMIT, MAX_LIMIT)?;
    read::window(&params, service.now_ns())?;
    Ok((
        [
            ScopeJson {
                name: "intrinsic",
                tags: &["duration", "name", "status"],
            },
            ScopeJson {
                name: "resource",
                tags: &["service.name"],
            },
            ScopeJson {
                name: "span",
                tags: &[],
            },
        ],
        Metrics::default(),
    ))
}

pub(super) async fn values(
    State(state): State<SqlState>,
    tag: Result<Path<String>, PathRejection>,
    req: Request<Body>,
) -> Response {
    match run_values(&state, tag, req).await {
        Ok((tag_values, metrics)) => metrics.respond(ValuesResponse {
            tag_values,
            metrics: metrics.body(),
        }),
        Err(err) => err.into_response(),
    }
}

async fn run_values(
    state: &SqlState,
    tag: Result<Path<String>, PathRejection>,
    req: Request<Body>,
) -> Result<(Vec<ValueJson>, Metrics), ServiceError> {
    let (service, principal) = super::service_for(state, req.headers())?;
    let Path(tag) = tag.map_err(|err| ApiError::bad_request(err.body_text()))?;
    let params = read::params(req.uri().query(), &VALUES_PARAMS)?;
    if let Some(repeated) = params.first("tag").filter(|repeated| *repeated != tag) {
        return Err(ApiError::bad_request(format!(
            "parameter \"tag\" is {repeated:?} but the path names {tag:?}"
        ))
        .into());
    }
    let limit = read::count(&params, "limit", DEFAULT_LIMIT, MAX_LIMIT)?;
    let filter = read::traceql(&params, "q")?.unwrap_or_default();
    let now_ns = service.now_ns();
    let window = read::window(&params, now_ns)?;

    let column = match tag.as_str() {
        "resource.service.name" => TextField::ServiceName.sql(),
        "name" => TextField::Name.sql(),
        "status" => {
            let statuses = Status::ALL
                .into_iter()
                .take(limit)
                .map(|status| ValueJson {
                    r#type: "keyword",
                    value: status.as_str().to_string(),
                })
                .collect();
            return Ok((
                statuses,
                Metrics {
                    truncated: limit < Status::ALL.len(),
                    ..Metrics::default()
                },
            ));
        }
        _ => return Ok((Vec::new(), Metrics::not_enumerated(&tag))),
    };

    let filter = filter
        .sql()
        .map(|sql| format!(" AND {sql}"))
        .unwrap_or_default();
    // One row past the limit tells a cut list from a whole one.
    let sql = format!(
        "SELECT DISTINCT {column} AS \"value\" FROM spans \
         WHERE {column} IS NOT NULL{filter} ORDER BY \"value\" LIMIT {}",
        limit + 1
    );
    let mut reads = Reads::new(state, service, &principal, window, now_ns);
    let batches = reads.run("values", sql).await?;
    let mut tag_values = Vec::new();
    for batch in &batches {
        let values: &StringArray = reads.column(batch, "value")?;
        tag_values.extend(values.iter().flatten().map(|value| ValueJson {
            r#type: "string",
            value: value.to_string(),
        }));
    }
    let truncated = tag_values.len() > limit;
    tag_values.truncate(limit);
    Ok((
        tag_values,
        Metrics {
            truncated,
            ..reads.metrics()
        },
    ))
}
