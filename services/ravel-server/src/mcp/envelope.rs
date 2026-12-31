//! One query service outcome, as a D4 envelope.
//!
//! [`crate::service::QueryService`] returns each operation's native outcome
//! type; the [`ravel_mcp::service::QueryBackend`] port returns the envelope.
//! This module is that conversion, once per operation shape, so
//! [`super::service_impl`] holds only the call itself.
//!
//! Two rules govern every function here. Rows carry the values the operation
//! actually produced, never a rendering that invents one: a native-histogram
//! element reports its histogram and a null float rather than the `0.0`
//! placeholder its in-memory form carries (ADR-0108). And every figure in the
//! `budget` block names its own basis: `bytes_scanned` is wire bytes as
//! transferred, the same counter the `max_bytes_scanned` ceiling is enforced
//! against, and `store_requests` is request count including retries and range
//! reads, which is what `max_store_requests` bounds.

use ravel_mcp::budget::McpEffectiveBudgets;
use ravel_mcp::draft::EstimateComponent;
use ravel_mcp::envelope::{
    AnyJson, Budget, Cell, Column, Data, Envelope, Failure, FailureClass, Row, Status, TimeRange,
};
use ravel_promql::{FloatHistogram, HistogramAwareMatrix, InstantVector, RangeMatrix};
use ravel_query::{PhaseAccountingSnapshot, QueryPhase};
use ravel_types::accounting::{CostEstimate, QueryAccountingSnapshot};
use ravel_types::{CommitToken, LabelSet, SeriesId, TenantHash};
use serde_json::{Map, Value, json};

use crate::service::{ServiceError, ServiceErrorKind};

/// What one operation spent, and which of its estimate's components the
/// estimator could not bound.
///
/// Both figures ride together because the envelope's `budget` block reports
/// them together and a reader comparing them has to know they came from the
/// same attempt.
pub(crate) struct Spend<'a> {
    pub accounting: &'a QueryAccountingSnapshot,
    pub estimate: &'a CostEstimate,
    /// The same requests and bytes `accounting` pools, split across the four
    /// phases that issued them. `None` for an operation whose outcome type
    /// carries no split, which is every metadata and exemplar operation.
    pub phases: Option<&'a PhaseAccountingSnapshot>,
    /// The components the estimator cannot bound for what the operation
    /// read, as `ravel_explain_query` names them for the same statement. The
    /// estimate is an upper envelope only when this is empty.
    pub unbounded: &'a [EstimateComponent],
}

/// A fresh envelope for one operation: its scope, the effective ceilings the
/// call resolved to, and nothing else filled in.
pub(crate) fn base(signal: &str, table: &str, budgets: &McpEffectiveBudgets) -> Envelope {
    let mut envelope = Envelope::default();
    envelope.scope.signal = signal.to_string();
    envelope.scope.table = table.to_string();
    envelope.presentation.max_rows = budgets.max_rows;
    envelope.accuracy.exact = true;
    envelope.coverage.complete = true;
    envelope.budget = Budget {
        effective: AnyJson(ceilings(budgets)),
        actual: AnyJson(Value::Object(Map::new())),
        estimate: AnyJson(Value::Object(Map::new())),
        estimate_is_upper_envelope: false,
    };
    envelope
}

/// The `[start_ns, end_ns]` window the operation ran over.
pub(crate) fn window(envelope: &mut Envelope, start_ns: i64, end_ns: i64) {
    envelope.scope.time_range = Some(TimeRange {
        start_ns: start_ns.to_string(),
        end_ns: end_ns.to_string(),
    });
}

/// The commit tokens the caller required the snapshot to include.
pub(crate) fn min_tokens(envelope: &mut Envelope, tokens: &[CommitToken]) {
    envelope.visibility.min_commit_tokens_applied =
        tokens.iter().map(CommitToken::encode).collect();
}

/// Coverage and the operation's own non-fatal diagnostics.
pub(crate) fn coverage(envelope: &mut Envelope, partial: bool, warnings: Vec<String>) {
    envelope.coverage.complete = !partial;
    envelope.coverage.partial = partial;
    envelope.warnings.extend(warnings);
}

/// The `budget` block: the ceilings the call resolved to, what it spent, and
/// what it estimated before it spent anything.
pub(crate) fn spend(envelope: &mut Envelope, budgets: &McpEffectiveBudgets, spend: &Spend<'_>) {
    let mut actual = actual(spend.accounting);
    if let (Some(phases), Value::Object(map)) = (spend.phases, &mut actual) {
        map.insert("phases".to_string(), phase_split(phases));
    }
    envelope.budget = Budget {
        effective: AnyJson(ceilings(budgets)),
        actual: AnyJson(actual),
        estimate: AnyJson(estimated(spend.estimate, spend.unbounded)),
        estimate_is_upper_envelope: spend.unbounded.is_empty(),
    };
}

/// The `budget` block of an operation whose outcome reports its spend in the
/// exemplars surface's own JSON spelling rather than as a
/// [`QueryAccountingSnapshot`].
///
/// `stats` is the serialized outcome stats. The counters are read out by the
/// names that surface publishes and reported in the same spelling every other
/// tool uses, so one collector reads them all. If any expected name is absent
/// (the surface renamed a field), the raw object is reported unchanged and a
/// warning says so: a missing name would otherwise read as a real zero.
pub(crate) fn spend_from_stats_json(
    envelope: &mut Envelope,
    budgets: &McpEffectiveBudgets,
    stats: &Value,
) {
    let actual = match published_accounting(stats) {
        Some(actual) => actual,
        None => {
            envelope.warnings.push(
                "cost figures are reported in the query surface's own field names: this build \
                 could not read them under the names it expected"
                    .to_string(),
            );
            stats.get("accounting").cloned().unwrap_or(Value::Null)
        }
    };
    envelope.budget = Budget {
        effective: AnyJson(ceilings(budgets)),
        actual: AnyJson(actual),
        // This surface computes no estimate at all (it resolves without one),
        // so there is nothing to report rather than a zero that would read as
        // an estimate of zero.
        estimate: AnyJson(Value::Null),
        estimate_is_upper_envelope: false,
    };
}

/// The six published counter names the exemplars surface's `accounting`
/// object carries, summed into the three figures the ceilings bound.
fn published_accounting(stats: &Value) -> Option<Value> {
    let accounting = stats.get("accounting")?;
    let counter = |name: &str| accounting.get(name).and_then(Value::as_u64);
    let requests = counter("s3GetRequests")?
        .saturating_add(counter("s3ListRequests")?)
        .saturating_add(counter("s3HeadRequests")?);
    let bytes = counter("s3GetBytes")?
        .saturating_add(counter("s3ListBytes")?)
        .saturating_add(counter("s3HeadBytes")?);
    Some(json!({
        "bytes_scanned": bytes,
        "store_requests": requests,
        "segments_read": counter("segmentsOpened")?,
        "decompressed_bytes": counter("decompressedBytes")?,
    }))
}

/// Apply the two D6 caps and resolve the status: the row cap first, so the
/// byte cap measures the envelope the caller will actually receive, then
/// D4's byte-cap algorithm.
///
/// The row cap's own count goes in through `Envelope::fit_row_capped`, which
/// folds it into `rows_omitted` and sets `row_cap_hit` before it measures, so
/// the byte cap holds for the envelope with both written and with the status
/// `finish` then derives from them. No operation here has a total order
/// to page over, so no cursor is minted and the capped status is
/// `ok_bounded`.
///
/// Two figures are carried through rather than recomputed from what survived.
/// `data.row_count` is the count the operation produced, which is what D4
/// makes it and what `Envelope::fit` deliberately leaves alone: it is read
/// off the envelope the caller passes in, before either cap runs, and
/// `presentation.rows_omitted` beside it is what the caps took. And
/// `presentation.row_cap_hit` is folded in rather than assigned, because a
/// caller may already have set it from a cap of its own: the SQL executor
/// stops its own stream at a row cap this layer never sees.
///
/// Every identity field the operation left unmeasured is named in `warnings`
/// by [`Envelope::finish`](ravel_mcp::envelope::Envelope::finish) itself, so
/// the empty string D4's typing forces there is never read as a value. That
/// warning lives on `finish` rather than here so every envelope reaching a
/// caller carries it, including one a crate builds and calls `fit`/`finish`
/// on directly without going through this wrapper (`ravel_capabilities` is
/// exactly that case).
pub(crate) fn finish(mut envelope: Envelope, budgets: &McpEffectiveBudgets) -> Envelope {
    let produced_rows = envelope.data.row_count;
    let max_rows = budgets.max_rows as usize;
    let row_cap_omitted = envelope.data.rows.len().saturating_sub(max_rows) as u64;
    envelope.data.rows.truncate(max_rows);

    let mut fitted = envelope.fit_row_capped(budgets.max_response_bytes, row_cap_omitted);
    fitted.data.row_count = produced_rows;
    fitted.finish(false)
}

/// A call that failed after its tool body finished, in the shape a tool gives a
/// refusal of its own: no rows, and no `max_rows` among the ceilings, because
/// no rows were cut at it.
pub(crate) fn refused(failure: Failure, budgets: &McpEffectiveBudgets) -> Envelope {
    let mut effective = ceilings(budgets);
    if let Value::Object(map) = &mut effective {
        map.remove("max_rows");
    }
    let envelope = Envelope {
        status: Status::Error,
        failure: Some(failure),
        budget: Budget {
            effective: AnyJson(effective),
            actual: AnyJson(Value::Object(Map::new())),
            estimate: AnyJson(Value::Object(Map::new())),
            estimate_is_upper_envelope: false,
        },
        ..Envelope::default()
    };
    envelope.fit(budgets.max_response_bytes).finish(false)
}

/// The D4 failure class of a service error. Every service kind has one, so
/// the mapping is total and no failure arrives as a protocol error: D4
/// reserves those for malformed JSON-RPC and unknown tool names.
pub(crate) fn failure(error: &ServiceError) -> Failure {
    let class = match error.kind {
        ServiceErrorKind::Unauthorized => FailureClass::Unauthorized,
        // D4's FailureClass is verbatim and has no distinct "forbidden"
        // class; an authenticated-but-not-permitted caller maps to the same
        // class a credential-less one does.
        ServiceErrorKind::Forbidden => FailureClass::Unauthorized,
        ServiceErrorKind::InvalidArgument => FailureClass::InvalidArgument,
        ServiceErrorKind::Validation => FailureClass::Validation,
        ServiceErrorKind::Unsupported => FailureClass::Unsupported,
        ServiceErrorKind::BudgetExceeded => FailureClass::BudgetExceeded,
        ServiceErrorKind::Deadline => FailureClass::Deadline,
        ServiceErrorKind::Unavailable => FailureClass::Unavailable,
        ServiceErrorKind::SnapshotInvalidated => FailureClass::SnapshotInvalidated,
        ServiceErrorKind::Internal => FailureClass::Internal,
    };
    Failure {
        class,
        message: error.message.clone(),
        // `ServiceError` carries no counter, only the message that names it,
        // so a budget failure reports none rather than one parsed from text.
        counter: None,
    }
}

/// A request this adapter could not build from the tool's arguments. The
/// operation never ran, so there is nothing to report but the class.
pub(crate) fn invalid_argument(message: String) -> Failure {
    Failure {
        class: FailureClass::InvalidArgument,
        message,
        counter: None,
    }
}

/// A result this adapter produced but could not encode. The operation ran, so
/// the caller is told the failure is on this side rather than in the request.
pub(crate) fn internal(message: String) -> Failure {
    Failure {
        class: FailureClass::Internal,
        message,
        counter: None,
    }
}

/// Log the cause of an internal fault once at warn, with the tenant hash and
/// the fixed `client_message` the caller receives in its place. The cause's
/// `Display` can carry internal detail (an object key, a corrupt value), so it
/// goes to the operator's log and never into a caller-facing failure.
pub(crate) fn log_redacted(
    client_message: &str,
    cause: &dyn std::fmt::Display,
    tenant_hash: TenantHash,
) {
    tracing::warn!(
        tenant = %tenant_hash.to_hex(),
        error = %cause,
        client_message = %client_message,
        "mcp internal error redacted from client response",
    );
}

/// An internal fault whose cause must not reach the caller: the fixed
/// `client_message` under [`FailureClass::Internal`], with the cause logged
/// once at warn by the tool layer's own function, so both layers emit one log
/// shape.
pub(crate) use ravel_mcp::envelope::redacted_internal;

/// An SQL result cell the JSON encoding cannot hold. The message names the
/// column, its Arrow type and the fixed reason, never the value. It names the
/// remedies this caller has, since `/mcp` returns no Arrow IPC.
pub(crate) fn unencodable_sql_result(column: &str, data_type: &str, reason: &str) -> Failure {
    Failure {
        class: FailureClass::Unsupported,
        message: format!(
            "column \"{column}\" of type {data_type} cannot be encoded as JSON: {reason}; \
             cast the column in the query to a type JSON can hold, or read it over \
             /api/v1/sql with the Arrow IPC format"
        ),
        counter: None,
    }
}

/// The effective ceilings, in the spelling `ravel_capabilities` reports and
/// the D6 `budget.effective` block uses.
fn ceilings(budgets: &McpEffectiveBudgets) -> Value {
    json!({
        "max_rows": budgets.max_rows,
        "max_response_bytes": budgets.max_response_bytes,
        "deadline_ms": budgets.deadline.as_millis() as u64,
        "max_bytes_scanned": byte_limit(budgets.query.max_bytes_scanned),
        "max_store_requests": request_limit(budgets.query.max_store_requests),
        "max_segments": budgets.query.max_segments,
    })
}

fn byte_limit(limit: ravel_query::ByteLimit) -> Value {
    match limit {
        ravel_query::ByteLimit::Bounded(bytes) => json!(bytes),
        ravel_query::ByteLimit::Unlimited => Value::Null,
    }
}

fn request_limit(limit: ravel_query::RequestLimit) -> Value {
    match limit {
        ravel_query::RequestLimit::Bounded(requests) => json!(requests),
        ravel_query::RequestLimit::Unlimited => Value::Null,
    }
}

/// What the operation spent, per phase as well as pooled. The three pooled
/// figures are the ones the ceilings above bound; the per-phase split is what
/// makes a cost attributable to the phase that issued it.
fn actual(accounting: &QueryAccountingSnapshot) -> Value {
    json!({
        "bytes_scanned": accounting.total_s3_bytes(),
        "store_requests": accounting.total_s3_requests(),
        "segments_read": accounting.segments_opened,
        "decompressed_bytes": accounting.decompressed_bytes,
    })
}

/// The estimate in the spelling `ravel_explain_query` uses: a figure the
/// estimator cannot bound is `null` and named in `unbounded`, never a zero
/// that would read as an estimate of zero.
fn estimated(estimate: &CostEstimate, unbounded: &[EstimateComponent]) -> Value {
    let bounded = |component: EstimateComponent, figure: u64| {
        (!unbounded.contains(&component)).then_some(figure)
    };
    json!({
        "bytes_scanned": bounded(EstimateComponent::StoreBytes, estimate.estimated_store_bytes),
        "store_requests": bounded(EstimateComponent::Requests, estimate.estimated_requests),
        "segments_read": estimate.segments,
        "decompressed_bytes": bounded(
            EstimateComponent::DecompressedBytes,
            estimate.estimated_decompressed_bytes,
        ),
        "unbounded": unbounded
            .iter()
            .map(|component| component.field_name())
            .collect::<Vec<_>>(),
    })
}

/// The per-phase split of one operation's requests and wire bytes, every
/// phase exactly once. Additive to the pooled figures beside it: a pooled
/// request count cannot say whether the query spent its requests resolving
/// the catalog snapshot or scanning pages.
fn phase_split(phases: &PhaseAccountingSnapshot) -> Value {
    let mut map = Map::new();
    for (phase, requests, wire_bytes) in phase_figures(phases) {
        map.insert(
            phase.name().to_string(),
            json!({ "store_requests": requests, "wire_bytes": wire_bytes }),
        );
    }
    Value::Object(map)
}

/// The per-phase wire bytes and requests of one operation, in
/// [`QueryPhase::ALL`] order and each phase exactly once. The figures the
/// progress notifications carry.
pub(crate) fn phase_figures(phases: &PhaseAccountingSnapshot) -> Vec<(QueryPhase, u64, u64)> {
    QueryPhase::ALL
        .iter()
        .map(|&phase| {
            let accounting = phases.phase(phase);
            (
                phase,
                accounting.total_s3_requests(),
                accounting.total_s3_bytes(),
            )
        })
        .collect()
}

/// One instant vector: one row per matched element.
///
/// A native-histogram element reports `null` in the float column and its
/// histogram in the `histogram` column. Rendering its in-memory `0.0`
/// placeholder as a float would be the silent zero ADR-0108 forbids.
pub(crate) fn instant_vector_data(vector: InstantVector) -> Data {
    let rows = vector
        .into_iter()
        .map(|sample| {
            vec![
                labels_cell(&sample.labels),
                Cell::Timestamp(sample.ts_ns),
                match &sample.histogram {
                    Some(_) => Cell::Null,
                    None => Cell::Float(sample.value),
                },
                histogram_cell(sample.histogram.as_ref()),
            ]
        })
        .collect();
    sample_data(rows)
}

/// One range matrix: one row per `(series, step)` pair, in the evaluation's
/// own series and step order.
pub(crate) fn matrix_data(matrix: RangeMatrix) -> Data {
    let mut rows: Vec<Row> = Vec::new();
    for (labels, samples) in matrix {
        let series = labels_cell(&labels);
        for sample in samples {
            rows.push(vec![
                series.clone(),
                Cell::Timestamp(sample.ts_ns),
                Cell::Float(sample.value),
                Cell::Null,
            ]);
        }
    }
    sample_data(rows)
}

/// One histogram-aware range matrix: one row per `(series, step)` pair, with
/// a histogram step reporting `null` in the float column for the same
/// ADR-0108 reason as [`instant_vector_data`]. This is the shape a range
/// evaluation actually returns; [`matrix_data`] takes the float-only
/// projection an instant evaluation's `Matrix` value carries.
pub(crate) fn histogram_aware_matrix_data(matrix: HistogramAwareMatrix) -> Data {
    let mut rows: Vec<Row> = Vec::new();
    for (labels, samples) in matrix {
        let series = labels_cell(&labels);
        for sample in samples {
            rows.push(vec![
                series.clone(),
                Cell::Timestamp(sample.ts_ns),
                match &sample.histogram {
                    Some(_) => Cell::Null,
                    None => Cell::Float(sample.value),
                },
                histogram_cell(sample.histogram.as_ref()),
            ]);
        }
    }
    sample_data(rows)
}

fn sample_data(rows: Vec<Row>) -> Data {
    Data {
        columns: vec![
            column("series", "json"),
            column("ts_ns", "timestamp"),
            column("value", "double"),
            column("histogram", "json"),
        ],
        row_count: rows.len() as u64,
        rows,
    }
}

/// A top-level scalar or string result: one row, one column.
pub(crate) fn scalar_data(cell: Cell, r#type: &str) -> Data {
    Data {
        columns: vec![column("value", r#type)],
        rows: vec![vec![cell]],
        row_count: 1,
    }
}

/// A list of names or values: one row each, one column.
pub(crate) fn string_list_data(name: &str, values: Vec<String>) -> Data {
    let rows: Vec<Row> = values.into_iter().map(|v| vec![Cell::Str(v)]).collect();
    Data {
        columns: vec![column(name, "string")],
        row_count: rows.len() as u64,
        rows,
    }
}

/// The matched series of a metadata query: the canonical series id and the
/// label set behind it.
pub(crate) fn series_data(series: Vec<(SeriesId, LabelSet)>) -> Data {
    let rows: Vec<Row> = series
        .into_iter()
        .map(|(id, labels)| vec![series_id_cell(id), labels_cell(&labels)])
        .collect();
    Data {
        columns: vec![column("series_id", "hex_id"), column("series", "json")],
        row_count: rows.len() as u64,
        rows,
    }
}

/// One row per JSON object, under a single column of that name. The shape a
/// surface whose answer is already JSON (exemplars) arrives in.
pub(crate) fn json_rows_data(name: &str, values: Vec<Value>) -> Data {
    let rows: Vec<Row> = values.into_iter().map(|v| vec![json_cell(v)]).collect();
    Data {
        columns: vec![column(name, "json")],
        row_count: rows.len() as u64,
        rows,
    }
}

/// A SQL result, from the `{"columns": [{name, type}], "rows": [[cell]]}`
/// encoding `ravel_sql::QueryOutput::to_json` produces. Going through that
/// encoding rather than the record batches keeps one Arrow-to-JSON mapping in
/// the process: a second one would be a second place for a type to be
/// rendered differently.
pub(crate) fn sql_data(output: &Value) -> Data {
    let columns = output
        .get("columns")
        .and_then(Value::as_array)
        .map(|columns| {
            columns
                .iter()
                .map(|column| Column {
                    name: string_field(column, "name"),
                    r#type: string_field(column, "type"),
                })
                .collect()
        })
        .unwrap_or_default();
    let rows: Vec<Row> = output
        .get("rows")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    row.as_array()
                        .map(|cells| cells.iter().map(json_to_cell).collect())
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default();
    Data {
        row_count: rows.len() as u64,
        columns,
        rows,
    }
}

fn string_field(value: &Value, field: &str) -> String {
    value
        .get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

/// One already-JSON cell, as the D4 cell whose precision rules match its
/// type. An integer keeps its exact value as a string (D4: a nanosecond
/// epoch exceeds 2^53), a float follows the float rules, and an array has no
/// cell variant of its own so it keeps its JSON text.
///
/// `serde_json` parses a JSON integer above `i64::MAX` as a `u64`, and
/// `Number::as_f64` succeeds on it with precision loss. `Cell::Int` carries
/// the union of the two 64-bit ranges, so both `as_i64` and `as_u64` land in
/// it and an integer stays an integer whichever side it came from. Only a
/// genuine float becomes `Cell::Float`.
fn json_to_cell(value: &Value) -> Cell {
    match value {
        Value::Null => Cell::Null,
        Value::Bool(b) => Cell::Bool(*b),
        Value::Number(number) => match (number.as_i64(), number.as_u64()) {
            (Some(n), _) => Cell::Int(i128::from(n)),
            (None, Some(n)) => Cell::Int(i128::from(n)),
            (None, None) => match number.as_f64() {
                Some(f) => Cell::Float(f),
                // Not an i64, not a u64, and not representable as an f64:
                // serde_json has no fourth number shape, so this arm is
                // unreachable. It keeps the digits rather than losing them if
                // one is ever added.
                None => Cell::Str(number.to_string()),
            },
        },
        Value::String(s) => Cell::Str(s.clone()),
        Value::Object(map) => Cell::Map(map.clone()),
        Value::Array(_) => Cell::Str(value.to_string()),
    }
}

fn json_cell(value: Value) -> Cell {
    match value {
        Value::Object(map) => Cell::Map(map),
        other => json_to_cell(&other),
    }
}

pub(crate) fn labels_cell(labels: &LabelSet) -> Cell {
    let mut map = Map::new();
    for label in labels.iter() {
        map.insert(label.name.clone(), Value::String(label.value.clone()));
    }
    Cell::Map(map)
}

/// The canonical series id as a hex cell. `HexId` bounds its input, and a
/// 128-bit id is far inside that bound, so the fallback is unreachable; it
/// exists because the constructor is fallible and this path has no failure
/// channel of its own.
fn series_id_cell(id: SeriesId) -> Cell {
    let hex = id.to_hex();
    Cell::hex_id(hex.clone()).unwrap_or(Cell::Str(hex))
}

/// A native histogram, as the fields a caller can act on. The bucket spans
/// themselves are not rendered: they are unbounded in length and D4 bounds
/// every cell, and a histogram cut mid-bucket is not a smaller histogram but
/// a wrong one.
fn histogram_cell(histogram: Option<&FloatHistogram>) -> Cell {
    match histogram {
        None => Cell::Null,
        Some(histogram) => {
            let mut map = Map::new();
            map.insert("count".to_string(), json!(histogram.count));
            map.insert("sum".to_string(), json!(histogram.sum));
            map.insert("scale".to_string(), json!(histogram.scale));
            map.insert("zero_count".to_string(), json!(histogram.zero_count));
            map.insert(
                "zero_threshold".to_string(),
                json!(histogram.zero_threshold),
            );
            map.insert(
                "positive_bucket_count".to_string(),
                json!(histogram.positive_buckets.len()),
            );
            map.insert(
                "negative_bucket_count".to_string(),
                json!(histogram.negative_buckets.len()),
            );
            Cell::Map(map)
        }
    }
}

fn column(name: &str, r#type: &str) -> Column {
    Column {
        name: name.to_string(),
        r#type: r#type.to_string(),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use ravel_mcp::budget::{McpBudgetConfig, McpRequestBudgets};
    use ravel_mcp::envelope::Status;
    use ravel_promql::{InstantSample, ResetHint};
    use ravel_query::EngineConfig;
    use ravel_types::{Label, Sample};

    fn budgets() -> McpEffectiveBudgets {
        McpRequestBudgets::default().clamp(&EngineConfig::default(), &McpBudgetConfig::default())
    }

    /// A row-capped envelope packed right up to the byte cap stays inside it
    /// once `finish` has written the row cap's count, `row_cap_hit`, the
    /// `ok_bounded` status they make, and the identity warnings. The sweep is
    /// the widest envelope the byte cap leaves alone, the 16 below it, and
    /// the narrowest it cuts.
    ///
    /// FLIP: fitting first and folding the row cap in afterward puts the
    /// widest of these 8 B over the cap: `rows_omitted` goes from `0` to `12`
    /// and the status from `ok` to `ok_bounded`, nine bytes against one of
    /// slack.
    #[test]
    fn a_row_capped_envelope_at_its_byte_cap_finishes_inside_it() {
        let mut budgets = budgets();
        budgets.max_rows = 1;
        budgets.max_response_bytes = ravel_mcp::budget::MAX_RESPONSE_BYTES_FLOOR;
        let cap = budgets.max_response_bytes as usize;
        let run_with = |len: usize| {
            let mut envelope = base("metrics", "samples", &budgets);
            envelope.visibility.resolved_no_segments = true;
            envelope.data.columns = vec![Column {
                name: "value".to_string(),
                r#type: "Utf8".to_string(),
            }];
            envelope.data.rows = (0..13).map(|_| vec![Cell::Str("x".repeat(len))]).collect();
            envelope.data.row_count = 13;
            finish(envelope, &budgets)
        };
        let (mut lo, mut hi) = (0usize, cap);
        assert!(!run_with(lo).presentation.bytes_cap_hit);
        assert!(run_with(hi).presentation.bytes_cap_hit);
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            if run_with(mid).presentation.bytes_cap_hit {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        let mut widest = 0;
        for len in lo - 16..=hi {
            let finished = run_with(len);
            assert_eq!(finished.status, Status::OkBounded, "{len}");
            assert!(finished.presentation.row_cap_hit, "{len}");
            assert_eq!(finished.presentation.rows_omitted, 12, "{len}");
            assert_eq!(finished.data.row_count, 13, "{len}");
            assert_eq!(finished.data.rows.len(), 1, "{len}");
            let size = serde_json::to_vec(&finished)
                .expect("an envelope serializes")
                .len();
            assert!(size <= cap, "len {len}: {size} B, over the {cap} B cap");
            widest = widest.max(size);
        }
        assert!(widest + 16 >= cap, "the sweep never came near the cap");
    }

    fn labels(name: &str) -> LabelSet {
        LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: name.to_string(),
        }])
        .expect("one label is a valid set")
    }

    /// A histogram element reports its histogram and a null float. The `0.0`
    /// its in-memory form carries is a placeholder, and rendering it as a
    /// float would be a silent zero (ADR-0108).
    #[test]
    fn a_histogram_element_reports_no_float_value() {
        let histogram = FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: 7.0,
            sum: 21.0,
            positive_spans: Vec::new(),
            negative_spans: Vec::new(),
            positive_buckets: Vec::new(),
            negative_buckets: Vec::new(),
            custom_values: Vec::new(),
        };
        let vector = vec![InstantSample {
            labels: labels("latency"),
            ts_ns: 5,
            orig_sample_ts_ns: 5,
            value: 0.0,
            histogram: Some(histogram),
        }];

        let data = instant_vector_data(vector);

        assert_eq!(data.row_count, 1);
        assert_eq!(data.rows[0][2], Cell::Null);
        let Cell::Map(map) = &data.rows[0][3] else {
            panic!("the histogram column is an object: {:?}", data.rows[0][3]);
        };
        assert_eq!(map["count"], json!(7.0));
        assert_eq!(map["sum"], json!(21.0));
    }

    /// A matrix flattens to one row per `(series, step)` pair, so a two-series
    /// matrix of three steps each is exactly six rows.
    #[test]
    fn a_matrix_is_one_row_per_series_and_step() {
        let samples: Vec<Sample> = (0..3)
            .map(|i| Sample {
                ts_ns: i,
                value: i as f64,
            })
            .collect();
        let matrix = vec![
            (labels("up"), samples.clone()),
            (labels("down"), samples.clone()),
        ];

        let data = matrix_data(matrix);

        assert_eq!(data.row_count, 6);
        assert_eq!(data.rows.len(), 6);
    }

    /// The row cap drops the rows past it, reports exactly how many it
    /// dropped, and leaves the status `ok_bounded`: more rows matched than
    /// came back and no cursor can reach them. `row_count` stays the produced
    /// count, so the returned rows plus the omitted ones account for it.
    #[test]
    fn the_row_cap_reports_the_exact_number_it_dropped() {
        let budgets = budgets();
        let rows = budgets.max_rows as usize + 17;
        let mut envelope = base("metrics", "metrics", &budgets);
        envelope.data = string_list_data("label", (0..rows).map(|i| i.to_string()).collect());

        let fitted = finish(envelope, &budgets);

        assert_eq!(fitted.data.rows.len(), budgets.max_rows as usize);
        assert_eq!(fitted.data.row_count, u64::from(budgets.max_rows) + 17);
        assert_eq!(fitted.presentation.rows_omitted, 17);
        assert!(fitted.presentation.row_cap_hit);
        assert_eq!(fitted.status, Status::OkBounded);
        assert!(fitted.presentation.cursor.is_none());
    }

    /// A cap the caller reported from its own outcome survives `finish`. The
    /// SQL executor stops its stream at a row cap this layer never sees, so
    /// `sql_execute` sets `row_cap_hit` from `outcome.stats.row_cap_hit`
    /// before calling here. Overwriting it with the D6 row cap's own verdict
    /// would report `row_cap_hit: false` and degrade the status to `ok`, which
    /// D4 defines as a complete query.
    #[test]
    fn row_cap_hit_from_the_outcome_survives_finish() {
        let budgets = budgets();
        let mut envelope = base("mixed", "sql", &budgets);
        envelope.data = string_list_data("label", vec!["up".to_string(), "down".to_string()]);
        envelope.presentation.row_cap_hit = true;

        let fitted = finish(envelope, &budgets);

        assert!(fitted.presentation.row_cap_hit);
        assert_eq!(fitted.status, Status::OkBounded);
        // The D6 row cap itself dropped nothing: two rows are far under the
        // 200-row ceiling, so the surviving `row_cap_hit` is the outcome's.
        assert_eq!(fitted.presentation.rows_omitted, 0);
        assert_eq!(fitted.data.rows.len(), 2);
        assert_eq!(fitted.data.row_count, 2);
    }

    /// `data.row_count` is the count the query produced, not the length of
    /// what survived the byte cap (D4: "data.row_count keeps the count of rows
    /// that the query produced"). A caller reading `row_count` alone must not
    /// see a complete-looking result whose tail the cap took; the dropped
    /// count is in `rows_omitted` beside it, and the two account for the
    /// produced total exactly.
    #[test]
    fn row_count_keeps_the_produced_count_after_a_byte_cap_drop() {
        let budgets = budgets();
        // 150 rows of 8 KiB, so the payload is about 1.2 MiB against the
        // 512 KiB default cap, and the count stays under the 200-row ceiling:
        // the byte cap is the only cap that fires here.
        let produced = 150u64;
        let mut envelope = base("logs", "logs", &budgets);
        envelope.data = string_list_data(
            "body",
            (0..produced).map(|i| format!("{i:*<8192}")).collect(),
        );

        let fitted = finish(envelope, &budgets);

        assert!(fitted.presentation.bytes_cap_hit);
        assert!(!fitted.presentation.row_cap_hit);
        assert_eq!(fitted.data.row_count, produced);
        assert_eq!(fitted.presentation.rows_omitted, 87);
        assert_eq!(fitted.data.rows.len(), 63);
        // The two account for the produced total exactly: nothing is lost
        // between what came back and what the cap took.
        assert_eq!(
            fitted.data.rows.len() as u64 + fitted.presentation.rows_omitted,
            fitted.data.row_count
        );
        assert_eq!(fitted.presentation.cells_truncated, 0);
        assert_eq!(fitted.status, Status::OkBounded);
    }

    /// A result inside both caps is `ok`, with nothing omitted.
    #[test]
    fn a_result_inside_both_caps_is_ok() {
        let budgets = budgets();
        let mut envelope = base("metrics", "labels", &budgets);
        envelope.data = string_list_data("label", vec!["up".to_string(), "down".to_string()]);

        let fitted = finish(envelope, &budgets);

        assert_eq!(fitted.status, Status::Ok);
        assert_eq!(fitted.data.row_count, 2);
        assert_eq!(fitted.presentation.rows_omitted, 0);
        assert!(!fitted.presentation.row_cap_hit);
    }

    /// A metadata operation measures none of the four identity fields, so all
    /// four are named in `warnings` rather than emitted as empty strings.
    ///
    /// The list is asserted whole and in order: a field dropped from it would
    /// go back to serializing `""`, which reads as a measured value, and this
    /// is the one place that says so.
    #[test]
    fn unmeasured_identity_fields_are_warned_not_empty() {
        let budgets = budgets();
        let mut envelope = base("metrics", "labels", &budgets);
        window(&mut envelope, 0, 3_600_000_000_000);
        envelope.data = string_list_data("label", vec!["up".to_string()]);
        coverage(&mut envelope, false, Vec::new());

        let fitted = finish(envelope, &budgets);

        assert_eq!(
            fitted.warnings,
            vec![
                "visibility.snapshot_id is not reported by this operation".to_string(),
                "visibility.ingest_watermark_hour is not reported by this operation".to_string(),
                "ids.query_id is not reported by this operation".to_string(),
                "ids.audit_ref is not reported by this operation".to_string(),
            ]
        );
        // The fields themselves are still the empty strings D4's typing
        // forces; the warnings are what makes them readable as absent.
        assert!(fitted.visibility.snapshot_id.is_empty());
        assert!(fitted.visibility.ingest_watermark_hour.is_empty());
        assert!(fitted.ids.query_id.is_empty());
        assert!(fitted.ids.audit_ref.is_empty());
    }

    /// An identity field the operation did measure is reported and not warned
    /// about, so the warning list is exactly the fields still missing.
    #[test]
    fn a_measured_identity_field_is_not_warned_about() {
        let budgets = budgets();
        let mut envelope = base("metrics", "labels", &budgets);
        envelope.visibility.snapshot_id = "snap-7".to_string();
        envelope.data = string_list_data("label", vec!["up".to_string()]);

        let fitted = finish(envelope, &budgets);

        assert_eq!(fitted.visibility.snapshot_id, "snap-7");
        assert_eq!(
            fitted.warnings,
            vec![
                "visibility.ingest_watermark_hour is not reported by this operation".to_string(),
                "ids.query_id is not reported by this operation".to_string(),
                "ids.audit_ref is not reported by this operation".to_string(),
            ]
        );
    }

    /// A service failure carries its D4 class and the service layer's
    /// already-redacted message, not a message this layer composed.
    #[test]
    fn a_service_failure_becomes_its_d4_class() {
        let error = ServiceError::unauthorized();

        let failure = failure(&error);

        assert_eq!(failure.class, FailureClass::Unauthorized);
        assert_eq!(failure.message, error.message);
        assert!(failure.counter.is_none());
    }

    /// Every engine budget the service layer classifies as `budget_exceeded`
    /// reaches the envelope with a message naming the counter that tripped
    /// and with `failure.counter` unset: `ServiceError` carries the class and
    /// the redacted message, not the counter, so this layer has none to
    /// report.
    ///
    /// FLIP: a mapping that guessed a counter fails `counter.is_none()`; a
    /// redaction that replaced the engine's text with a fixed message fails
    /// the quantity match.
    #[test]
    fn a_service_budget_failure_names_its_counter_in_the_message_only() {
        use ravel_query::{FoldLag, QueryError};
        let cases = [
            (
                QueryError::TooManySegments { count: 9, max: 8 },
                "9 segments",
            ),
            (QueryError::TooManySeries { count: 9, max: 8 }, "9 series"),
            (QueryError::TooManySamples { count: 9, max: 8 }, "9 samples"),
            (
                QueryError::TooManyBytesScanned { scanned: 9, max: 8 },
                "scanned 9 bytes",
            ),
            (
                QueryError::TooManySliceFrames { frames: 9, max: 8 },
                "9 response frames",
            ),
            (
                QueryError::TooManySliceBytes { bytes: 9, max: 8 },
                "9 response frame wire bytes",
            ),
            (
                QueryError::RequestBudgetExceeded {
                    requests: 9,
                    max: 8,
                    fold_lag: FoldLag::Healthy,
                },
                "9 S3 requests",
            ),
        ];
        for (error, quantity) in cases {
            let failure = failure(&ServiceError::from_query(error));

            assert_eq!(failure.class, FailureClass::BudgetExceeded, "{quantity}");
            assert!(
                failure.message.contains(quantity),
                "{quantity}: {}",
                failure.message
            );
            assert!(failure.counter.is_none(), "{quantity}");
        }
    }

    /// A memory refusal reaches the client as `budget_exceeded`, the class the
    /// HTTP 422 corresponds to, and not the retryable `unavailable`
    /// (ADR-2633 decision 5). Asserted on the serialized class a client reads,
    /// as well as on the enum.
    ///
    /// FLIP: drop any one of the three memory patterns from
    /// `ServiceError::from_query` and that case arrives as `unavailable`.
    #[test]
    fn a_memory_refusal_reaches_the_client_as_budget_exceeded() {
        for (name, error) in crate::service::error::tests::memory_refusals() {
            let failure = failure(&ServiceError::from_query(error));

            assert_eq!(failure.class, FailureClass::BudgetExceeded, "{name}");
            assert_eq!(
                serde_json::to_value(failure.class).expect("class serializes"),
                json!("budget_exceeded"),
                "{name}"
            );
            assert!(failure.counter.is_none(), "{name}");
        }
    }

    /// A memory refusal and a count budget reach the client as the same
    /// `budget_exceeded`, with the same 422 `execution`, whichever service path
    /// raised them: the SQL tools' `from_sql`, the PromQL and label tools'
    /// `From<ravel_query::http::ApiError>`, and the analytics and describe
    /// tools' `from_query`.
    ///
    /// FLIP: mapping only `ravel_query::http::ApiError::BudgetExceeded` to
    /// `ServiceErrorKind::Unsupported` fails the PromQL path of both cases on
    /// the kind while the other two paths pass.
    #[test]
    fn every_service_path_reports_a_budget_refusal_alike() {
        use ravel_memory::ExhaustionCause;
        use ravel_query::{FetchError, QueryError};
        use ravel_sql::SqlError;

        let memory = || FetchError::FetchMemoryExhausted {
            requested: 4096,
            reserved: 1024,
            limit: 2048,
            cause: ExhaustionCause::Accounted,
        };
        let samples = || QueryError::TooManySamples { count: 2, max: 1 };
        let cases = [
            (
                "FetchMemoryExhausted",
                SqlError::Fetch(memory()),
                QueryError::Fetch(memory()),
                QueryError::Fetch(memory()),
            ),
            (
                "TooManySamples",
                SqlError::TooManySamples { count: 2, max: 1 },
                samples(),
                samples(),
            ),
        ];
        let mut mismatches = Vec::new();
        for (name, sql, for_promql, for_analytics) in cases {
            let paths = [
                ("sql", ServiceError::from_sql(sql, TenantHash([0; 16]))),
                (
                    "promql",
                    ServiceError::from(ravel_query::http::ApiError::from(for_promql)),
                ),
                ("analytics", ServiceError::from_query(for_analytics)),
            ];
            for (path, error) in paths {
                let failure = failure(&error);
                let got = (
                    error.kind,
                    error.status.as_u16(),
                    error.error_type,
                    serde_json::to_value(failure.class).expect("class serializes"),
                    failure.counter.is_none(),
                );
                let want = (
                    ServiceErrorKind::BudgetExceeded,
                    422,
                    "execution",
                    json!("budget_exceeded"),
                    true,
                );
                if got != want {
                    mismatches.push(format!("{name} via {path}: got {got:?}, want {want:?}"));
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    /// The pooled figures and the per-phase split are both reported, and the
    /// split names every phase exactly once.
    #[test]
    fn the_budget_block_reports_the_phase_split_beside_the_pooled_figures() {
        let budgets = budgets();
        let accounting = QueryAccountingSnapshot::default();
        let estimate = ravel_query::http::service::zero_estimate();
        let phases = PhaseAccountingSnapshot::default();
        let mut envelope = base("metrics", "metrics", &budgets);

        spend(
            &mut envelope,
            &budgets,
            &Spend {
                accounting: &accounting,
                estimate: &estimate,
                phases: Some(&phases),
                unbounded: &[],
            },
        );

        let actual = &envelope.budget.actual.0;
        assert_eq!(actual["store_requests"], json!(0));
        assert_eq!(actual["bytes_scanned"], json!(0));
        let split = actual["phases"]
            .as_object()
            .expect("the split is an object");
        let names: std::collections::BTreeSet<&str> = split.keys().map(String::as_str).collect();
        let expected: std::collections::BTreeSet<&str> = [
            "resolve", "plan", "probe", "scan", "keyIndex", "fetch", "rollup",
        ]
        .into();
        assert_eq!(names, expected);
        for phase in QueryPhase::ALL {
            assert_eq!(split[phase.name()]["store_requests"], json!(0));
            assert_eq!(split[phase.name()]["wire_bytes"], json!(0));
        }
        assert!(envelope.budget.estimate_is_upper_envelope);
        assert_eq!(envelope.budget.estimate.0["unbounded"], json!([]));
    }

    /// A component the estimator cannot bound is reported as unknown: `null`
    /// rather than the structural zero the estimate carries, named in
    /// `unbounded`, and the estimate is not called an upper envelope. The
    /// bounded figures beside it are reported as they are.
    ///
    /// FLIP: `estimate_is_upper_envelope: true` regardless of `unbounded`
    /// fails the flag; rendering the raw figure fails the `null`.
    #[test]
    fn an_unbounded_component_is_unknown_and_not_an_upper_envelope() {
        let budgets = budgets();
        let accounting = QueryAccountingSnapshot::default();
        let mut estimate = ravel_query::http::service::zero_estimate();
        estimate.estimated_requests = 4;
        let mut envelope = base("logs", "logs", &budgets);

        spend(
            &mut envelope,
            &budgets,
            &Spend {
                accounting: &accounting,
                estimate: &estimate,
                phases: None,
                unbounded: &[EstimateComponent::DecompressedBytes],
            },
        );

        let estimated = &envelope.budget.estimate.0;
        assert_eq!(estimated["decompressed_bytes"], Value::Null);
        assert_eq!(estimated["store_requests"], json!(4));
        assert_eq!(
            estimated["unbounded"],
            json!(["estimated_decompressed_bytes"])
        );
        assert!(!envelope.budget.estimate_is_upper_envelope);
    }

    /// An operation that reports its spend in the exemplars surface's own
    /// JSON spelling still reports it under the names every other tool uses.
    /// The counters serialize with every field present, so this also fails if
    /// one of those published names is ever renamed.
    #[test]
    fn published_counter_names_are_read_into_the_shared_spelling() {
        let budgets = budgets();
        let stats = serde_json::to_value(crate::exemplars::QueryStatsJson::default())
            .expect("the stats serialize");
        let mut envelope = base("metrics", "exemplars", &budgets);

        spend_from_stats_json(&mut envelope, &budgets, &stats);

        let actual = &envelope.budget.actual.0;
        assert_eq!(actual["store_requests"], json!(0));
        assert_eq!(actual["bytes_scanned"], json!(0));
        assert_eq!(actual["segments_read"], json!(0));
        assert_eq!(actual["decompressed_bytes"], json!(0));
        assert_eq!(envelope.budget.estimate.0, Value::Null);
        assert!(envelope.warnings.is_empty());
    }

    /// A counter object without the expected names is reported raw with a
    /// warning rather than as a zero a reader would take for a real figure.
    #[test]
    fn unreadable_counters_are_reported_raw_with_a_warning() {
        let budgets = budgets();
        let stats = json!({ "accounting": { "somethingElse": 3 } });
        let mut envelope = base("metrics", "exemplars", &budgets);

        spend_from_stats_json(&mut envelope, &budgets, &stats);

        assert_eq!(envelope.budget.actual.0, json!({ "somethingElse": 3 }));
        assert_eq!(envelope.warnings.len(), 1);
    }

    /// The SQL encoding's integers keep their exact value as strings and its
    /// nulls stay null: a cell rendered through the JSON number type would
    /// lose an id above 2^53.
    #[test]
    fn sql_cells_keep_their_exact_integer_values() {
        let output = json!({
            "columns": [{"name": "ts_ns", "type": "Int64"}, {"name": "value", "type": "Float64"}],
            "rows": [["9007199254740993", null], [9007199254740993i64, 1.5]],
        });

        let data = sql_data(&output);

        assert_eq!(data.row_count, 2);
        assert_eq!(data.columns[0].name, "ts_ns");
        assert_eq!(data.columns[0].r#type, "Int64");
        assert_eq!(data.rows[0][0], Cell::Str("9007199254740993".to_string()));
        assert_eq!(data.rows[0][1], Cell::Null);
        assert_eq!(data.rows[1][0], Cell::Int(9007199254740993));
        assert_eq!(cell_text(&data.rows[1][0]), "9007199254740993");
        assert_eq!(data.rows[1][1], Cell::Float(1.5));
    }

    /// The digits a cell puts on the wire. Asserting these rather than a
    /// value parsed back out of them is what catches a digit lost between the
    /// carrier and the JSON string, which a parse would silently re-derive.
    fn cell_text(cell: &Cell) -> String {
        serde_json::to_value(cell)
            .expect("a cell serializes")
            .as_str()
            .expect("an integer cell is a JSON string")
            .to_string()
    }

    /// A JSON integer above `i64::MAX` parses as a `u64`. `Cell::Int` carries
    /// the union of the two 64-bit ranges, so it stays an integer cell with
    /// every digit intact, instead of going out as a float (which would lose
    /// precision, against D4's exact-semantics rule) or as a plain string
    /// (which would give an unsigned column a different wire type from a
    /// signed one). Both ends of the range and an ordinary small value travel
    /// the same path, and a genuine float is still `Cell::Float`.
    #[test]
    fn a_large_unsigned_integer_is_not_downgraded_to_a_float() {
        let widest = json_to_cell(&json!(u64::MAX));
        assert_eq!(widest, Cell::Int(i128::from(u64::MAX)));
        assert_eq!(cell_text(&widest), "18446744073709551615");

        let first_unsigned = json_to_cell(&json!(i64::MAX as u64 + 1));
        assert_eq!(first_unsigned, Cell::Int(i128::from(i64::MAX as u64 + 1)));
        assert_eq!(cell_text(&first_unsigned), "9223372036854775808");

        let smallest = json_to_cell(&json!(i64::MIN));
        assert_eq!(smallest, Cell::Int(i128::from(i64::MIN)));
        assert_eq!(cell_text(&smallest), "-9223372036854775808");

        let small = json_to_cell(&json!(1));
        assert_eq!(small, Cell::Int(1));
        assert_eq!(cell_text(&small), "1");

        assert_eq!(json_to_cell(&json!(1.5f64)), Cell::Float(1.5));
    }

    /// The per-phase figures are every phase exactly once, in
    /// `QueryPhase::ALL` order, so a reader cannot mistake one phase's
    /// requests for another's.
    #[test]
    fn phase_figures_report_every_phase_exactly_once() {
        let phases = PhaseAccountingSnapshot::default();

        let figures = phase_figures(&phases);

        assert_eq!(figures.len(), 7);
        let names: Vec<&str> = figures.iter().map(|(phase, _, _)| phase.name()).collect();
        assert_eq!(
            names,
            vec![
                "resolve", "plan", "probe", "scan", "keyIndex", "fetch", "rollup"
            ]
        );
    }

    /// `budget.actual` reports each pooled figure under its own name: four
    /// distinct non-zero counters, so no two fields can trade places
    /// unnoticed. The pooled store figures sum across operations.
    ///
    /// FLIP: swapping `bytes_scanned` and `store_requests` reports 7 bytes
    /// and 1024 requests.
    #[test]
    fn actual_reports_each_figure_under_its_own_name() {
        let mut accounting = QueryAccountingSnapshot::default();
        accounting.s3_bytes[0] = 1_000;
        accounting.s3_bytes[1] = 24;
        accounting.s3_requests[0] = 3;
        accounting.s3_requests[1] = 4;
        accounting.segments_opened = 5;
        accounting.decompressed_bytes = 9_000;

        let actual = actual(&accounting);

        assert_eq!(actual["bytes_scanned"], json!(1_024u64));
        assert_eq!(actual["store_requests"], json!(7u64));
        assert_eq!(actual["segments_read"], json!(5u64));
        assert_eq!(actual["decompressed_bytes"], json!(9_000u64));
        assert_eq!(actual.as_object().map(Map::len), Some(4));
    }
}
