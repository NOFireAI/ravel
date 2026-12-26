//! What a PromQL, labels, label values or series audit record says about the
//! run it records: the [`QueryReceipt`] of ADR-5060 decision 8, and the digest
//! of a PromQL result.
//!
//! Nothing here resolves, fetches or fails. A field the run did not report is
//! left `None`, which the record names in `query.receipt.unknown`.
//! `docs/guides/audit.md`, "Receipt attributes", is the reader-facing contract.

use promql_parser::parser::Expr;
use promql_parser::parser::value::ValueType;
use ravel_maintain::AuditEvent;
use ravel_maintain::receipt::{
    ATTR_RECEIPT_UNKNOWN, BudgetFigures, BudgetLimit, CatalogHead, ErasureSet, ObjectSet,
    PhaseCost, QueryReceipt, ReceiptCost, ReceiptCoverage, ReceiptOutcome, ReceiptPhase,
    ReceiptResult, ReceiptTable, Refusal, RequestFigures, ResultDigest, ResultInstability,
    ResultState, TableObjects, TenantReceiptKeys, WindowBasis,
};
use ravel_maintain::result_digest::{
    ColumnType, DigestTimeUnit, ResultDigester, ResultEncodeError, RowEncoder,
};
use ravel_promql::complexity_guard::parse_guarded;
use ravel_promql::{FloatHistogram, RangeValue, Span, Value};
use ravel_types::accounting::{AccountedOp, QueryAccountingSnapshot};
use ravel_types::{LabelSet, Signal};

use super::error::ApiError;
use crate::config::{ByteLimit, RequestLimit};
use crate::engine::{Coverage, QueryStats, ResolvedLane};
use crate::error::QueryError;
use crate::io_shape::PlanClass;
use crate::log_series;
use crate::phase_accounting::{PhaseAccountingSnapshot, QueryPhase};
use crate::request_budgets::{EffectiveBudgets, RequestBudgets};

/// The name in `query.receipt.unknown` of the objects a remote cluster read:
/// a remote resolves its own snapshot and does not report it.
pub(super) const REMOTE_OBJECTS: &str = "objects.remote";

/// The most rows of one result a receipt digests, the cap a SQL receipt has.
/// The digest is made after the query's deadline stops applying, so this is
/// what bounds its time.
const RESULT_DIGEST_ROW_CAP: u64 = 1_000_000;

/// Rows digested between two yields to the runtime.
const ROWS_PER_YIELD: u64 = 8_192;

/// The result of a query that handed its caller none, or that reads metadata.
const NO_RESULT: ReceiptResult = ReceiptResult {
    state: ResultState::None,
    digest: None,
    rows: None,
    unstable: None,
};

/// What a surface knows about a query whatever way it ended.
pub(super) struct Run {
    basis: WindowBasis,
    /// The budgets the caller named, or `None` when that cannot be told.
    requested: Option<BudgetFigures>,
    enforced: BudgetFigures,
}

/// What a run that returned reports about what it read.
pub(super) struct Read<'a> {
    pub(super) lanes: &'a [ResolvedLane],
    pub(super) coverage: ReceiptCoverage,
    pub(super) strategy: PlanClass,
    /// The phases of the attempt that answered.
    pub(super) kept: &'a PhaseAccountingSnapshot,
}

impl<'a> Read<'a> {
    pub(super) fn of(stats: &'a QueryStats) -> Self {
        Read {
            lanes: &stats.resolved,
            coverage: coverage(&Coverage::from_stats(stats)),
            strategy: stats.io_shape.plan_class,
            kept: &stats.phase_accounting,
        }
    }
}

impl Run {
    /// `named` is what the transport says its caller named
    /// ([`QueryControls::requested_budgets`](super::service::QueryControls)),
    /// and `carried` what the request carries. Without `named`, a request that
    /// carries budgets may have had the ones its caller left out filled in from
    /// the server's ceilings, so only an absent one says what the caller named:
    /// nothing.
    pub(super) fn new(
        basis: WindowBasis,
        named: Option<&RequestBudgets>,
        carried: Option<&RequestBudgets>,
        enforced: &EffectiveBudgets,
    ) -> Self {
        Run {
            basis,
            requested: match named {
                Some(named) => Some(BudgetFigures {
                    bytes: named.max_bytes_scanned.map(bytes_limit),
                    requests: named.max_store_requests.map(requests_limit),
                    segments: named.max_segments.map(segments_limit),
                }),
                None => carried.is_none().then(BudgetFigures::default),
            },
            enforced: BudgetFigures {
                bytes: Some(bytes_limit(enforced.max_bytes_scanned)),
                requests: Some(requests_limit(enforced.max_store_requests)),
                segments: Some(segments_limit(enforced.max_segments)),
            },
        }
    }

    /// The receipt of a run that ended as `ended`. `read` is `None` when it
    /// failed: such a run hands back neither its snapshots nor its split by
    /// phase, so those are unknown and the cost is one total. `spent` is every
    /// attempt's spend. The result is left at none for the caller to fill in.
    pub(super) fn receipt(
        &self,
        ended: ReceiptOutcome,
        read: Option<&Read<'_>>,
        spent: &PhaseAccountingSnapshot,
        keys: Option<&TenantReceiptKeys>,
    ) -> QueryReceipt {
        let base = QueryReceipt {
            window_basis: Some(self.basis),
            // Only a SQL plan takes a count-index shortcut.
            count_index: Some(Vec::new()),
            budgets_requested: self.requested,
            budgets_enforced: Some(self.enforced),
            outcome: Some(ended),
            result: Some(NO_RESULT),
            ..QueryReceipt::default()
        };
        let Some(read) = read else {
            return QueryReceipt {
                cost: Some(ReceiptCost::Pooled(figures(&spent.pooled()))),
                ..base
            };
        };
        let predicates = read
            .lanes
            .iter()
            .flat_map(|lane| &lane.pending_erasure)
            .map(|predicate| predicate.canonical_bytes())
            .collect();
        QueryReceipt {
            objects: Some(objects(read.lanes, |_| true)),
            tables: tables(read.lanes),
            erasure: Some(ErasureSet::of(keys.map(|keys| &keys.erasure), predicates)),
            coverage: Some(read.coverage),
            // A query with no selector scans nothing for a strategy to narrow.
            strategy: (!read.lanes.is_empty()).then(|| read.strategy.name()),
            cost: attempt_costs(read.kept, spent),
            ..base
        }
    }
}

fn bytes_limit(limit: ByteLimit) -> BudgetLimit {
    match limit {
        ByteLimit::Bounded(max) => BudgetLimit::Bounded(max),
        ByteLimit::Unlimited => BudgetLimit::Unlimited,
    }
}

fn requests_limit(limit: RequestLimit) -> BudgetLimit {
    match limit {
        RequestLimit::Bounded(max) => BudgetLimit::Bounded(max),
        RequestLimit::Unlimited => BudgetLimit::Unlimited,
    }
}

fn segments_limit(max: usize) -> BudgetLimit {
    BudgetLimit::Bounded(max as u64)
}

/// The set of data objects the lanes `include` keeps resolved between them.
fn objects(lanes: &[ResolvedLane], include: impl Fn(Signal) -> bool) -> ObjectSet {
    ObjectSet::of(
        lanes
            .iter()
            .filter(|lane| include(lane.signal))
            .flat_map(|lane| lane.data_object_keys.iter().map(String::as_str)),
    )
}

/// One entry per signal the query resolved, however many lanes read it.
fn tables(lanes: &[ResolvedLane]) -> Option<Vec<TableObjects>> {
    let mut signals: Vec<Signal> = Vec::new();
    for lane in lanes {
        if !signals.contains(&lane.signal) {
            signals.push(lane.signal);
        }
    }
    signals
        .into_iter()
        .map(|signal| {
            let table = match signal {
                Signal::Metrics => ReceiptTable::Samples,
                Signal::Logs => ReceiptTable::Logs,
                _ => return None,
            };
            Some(TableObjects {
                table,
                objects: objects(lanes, |of| of == signal).read_from(head(lanes, signal)),
            })
        })
        .collect()
}

/// The catalog HEAD every lane of `signal` read, or `None` when two differ:
/// each `match[]` selector resolves for itself, so a fold can land between
/// them.
fn head(lanes: &[ResolvedLane], signal: Signal) -> Option<CatalogHead> {
    let mut heads = lanes
        .iter()
        .filter(|lane| lane.signal == signal)
        .map(|lane| lane.head);
    let first = heads.next()?;
    heads.all(|head| head == first).then_some(first)
}

/// `coverage` as a receipt has it. The warnings it lists hold one for each
/// skipped cluster and one for each log metric answered from this cluster
/// alone, which is no cluster that did not answer.
pub(super) fn coverage(coverage: &Coverage) -> ReceiptCoverage {
    if !coverage.is_partial() {
        return ReceiptCoverage::Complete;
    }
    let about_logs = |warning: &str| {
        warning.starts_with(log_series::LOG_LINES_METRIC)
            || warning.starts_with(log_series::LOG_BYTES_METRIC)
    };
    ReceiptCoverage::Partial {
        skipped: coverage
            .skipped()
            .iter()
            .filter(|warning| !about_logs(warning))
            .count() as u64,
    }
}

fn figures(spent: &QueryAccountingSnapshot) -> RequestFigures {
    RequestFigures {
        get: spent.s3_requests(AccountedOp::Get),
        list: spent.s3_requests(AccountedOp::List),
        head: spent.s3_requests(AccountedOp::Head),
        wire_bytes: spent.s3_bytes(AccountedOp::Get),
    }
}

/// Each phase's cost over every attempt, `spent`, of which `kept` is the share
/// of the attempts that answered.
fn attempt_costs(
    kept: &PhaseAccountingSnapshot,
    spent: &PhaseAccountingSnapshot,
) -> Option<ReceiptCost> {
    QueryPhase::ALL
        .into_iter()
        .map(|phase| {
            let (kept, spent) = (kept.phase(phase), spent.phase(phase));
            Some(PhaseCost {
                phase: ReceiptPhase::from_name(phase.name())?,
                figures: figures(spent),
                retried: spent
                    .total_s3_requests()
                    .saturating_sub(kept.total_s3_requests()),
                retried_wire_bytes: spent
                    .s3_bytes(AccountedOp::Get)
                    .saturating_sub(kept.s3_bytes(AccountedOp::Get)),
            })
        })
        .collect::<Option<_>>()
        .map(ReceiptCost::Phases)
}

/// The refusal code of `err`, when it is one of the three budgets that have
/// one. Read before `err` becomes an [`ApiError`], which no longer says which
/// budget it was.
pub(super) fn budget_code(err: &QueryError) -> Option<Refusal> {
    match err {
        QueryError::TooManyBytesScanned { .. } => Some(Refusal::BudgetBytes),
        QueryError::RequestBudgetExceeded { .. } => Some(Refusal::BudgetRequests),
        QueryError::TooManySegments { .. } => Some(Refusal::BudgetSegments),
        _ => None,
    }
}

/// How a query that failed with `err` ended. `code` is its [`budget_code`].
pub(super) fn failed(err: &ApiError, code: Option<Refusal>) -> ReceiptOutcome {
    match err {
        ApiError::Timeout(_) => ReceiptOutcome::Timeout,
        ApiError::BudgetExceeded(_) => ReceiptOutcome::Refused(code),
        ApiError::BadData(_)
        | ApiError::Unsupported(_)
        | ApiError::Corrupt(_)
        | ApiError::Unavailable(_)
        | ApiError::Unauthenticated => ReceiptOutcome::Error,
    }
}

/// Names `field` in the event's `query.receipt.unknown`.
pub(super) fn name_unknown(event: &mut AuditEvent, field: &str) {
    use ravel_logseg::AttrValue;

    let at = event
        .attrs
        .iter()
        .position(|(name, _)| name == ATTR_RECEIPT_UNKNOWN);
    let named = match at.map(|at| event.attrs.remove(at).1) {
        Some(AttrValue::Str(named)) => named,
        _ => String::new(),
    };
    let mut fields: Vec<&str> = named
        .split(',')
        .filter(|name| !name.is_empty())
        .chain([field])
        .collect();
    fields.sort_unstable();
    fields.dedup();
    event.attrs.push((
        ATTR_RECEIPT_UNKNOWN.to_string(),
        AttrValue::Str(fields.join(",")),
    ));
}

/// The rows of a PromQL result: one per sample the caller gets.
pub(super) struct ResultRows<'a> {
    count: u64,
    /// Whether the result is a string, whose `value` column is one.
    text: bool,
    rows: Box<dyn Iterator<Item = ResultRow<'a>> + Send + 'a>,
}

struct ResultRow<'a> {
    series: Series<'a>,
    ts_ns: i64,
    value: Cell<'a>,
}

#[derive(Clone, Copy)]
enum Series<'a> {
    /// A top-level scalar or string of an instant query, which has no series.
    None,
    /// The unlabelled series a range query repeats a scalar or string in.
    Unlabelled,
    Labels(&'a LabelSet),
}

#[derive(Clone, Copy)]
enum Cell<'a> {
    Float(f64),
    Histogram(&'a FloatHistogram),
    Text(&'a str),
}

impl<'a> Cell<'a> {
    fn of(value: f64, histogram: Option<&'a FloatHistogram>) -> Self {
        histogram.map_or(Cell::Float(value), Cell::Histogram)
    }
}

impl<'a> ResultRows<'a> {
    /// The rows of an instant query's `value`, evaluated at `time_ns`.
    pub(super) fn instant(value: &'a Value, time_ns: i64) -> Self {
        let one = |value| ResultRow {
            series: Series::None,
            ts_ns: time_ns,
            value,
        };
        match value {
            Value::Scalar(v) => Self::new(1, std::iter::once(one(Cell::Float(*v)))),
            Value::String(s) => ResultRows {
                text: true,
                ..Self::new(1, std::iter::once(one(Cell::Text(s))))
            },
            Value::Vector(vector) => Self::new(
                vector.len(),
                vector.iter().map(|sample| ResultRow {
                    series: Series::Labels(&sample.labels),
                    ts_ns: sample.ts_ns,
                    value: Cell::of(sample.value, sample.histogram.as_ref()),
                }),
            ),
            Value::Matrix(matrix) => Self::new(
                matrix.iter().map(|(_, samples)| samples.len()).sum(),
                matrix.iter().flat_map(|(labels, samples)| {
                    samples.iter().map(move |sample| ResultRow {
                        series: Series::Labels(labels),
                        ts_ns: sample.ts_ns,
                        value: Cell::Float(sample.value),
                    })
                }),
            ),
        }
    }

    /// The rows of a range query's `value` over the grid from `start_ns` to
    /// `end_ns`. A scalar or string is one row per step, as it is answered.
    pub(super) fn range(value: &'a RangeValue, start_ns: i64, end_ns: i64, step_ns: i64) -> Self {
        let steps = if step_ns > 0 && end_ns >= start_ns {
            end_ns.saturating_sub(start_ns) / step_ns + 1
        } else {
            0
        };
        let repeated = move |value| {
            Self::new(
                usize::try_from(steps).unwrap_or(usize::MAX),
                (0..steps).map(move |step| ResultRow {
                    series: Series::Unlabelled,
                    ts_ns: start_ns + step * step_ns,
                    value,
                }),
            )
        };
        match value {
            RangeValue::Scalar(v) => repeated(Cell::Float(*v)),
            RangeValue::String(s) => ResultRows {
                text: true,
                ..repeated(Cell::Text(s))
            },
            RangeValue::Matrix(matrix) => Self::new(
                matrix.iter().map(|(_, samples)| samples.len()).sum(),
                matrix.iter().flat_map(|(labels, samples)| {
                    samples.iter().map(move |sample| ResultRow {
                        series: Series::Labels(labels),
                        ts_ns: sample.ts_ns,
                        value: Cell::of(sample.value, sample.histogram.as_ref()),
                    })
                }),
            ),
        }
    }

    fn new(count: usize, rows: impl Iterator<Item = ResultRow<'a>> + Send + 'a) -> Self {
        ResultRows {
            count: count as u64,
            text: false,
            rows: Box::new(rows),
        }
    }

    /// The receipt's account of these rows, the answer to `query`, digested
    /// under `key`.
    pub(super) async fn result(self, query: &str, key: Option<[u8; 32]>) -> ReceiptResult {
        self.result_up_to(query, key, RESULT_DIGEST_ROW_CAP).await
    }

    async fn result_up_to(self, query: &str, key: Option<[u8; 32]>, cap: u64) -> ReceiptResult {
        let rows = self.count;
        let mut unstable = instability(query);
        let Some(key) = key else {
            return ReceiptResult {
                state: ResultState::NoKey,
                digest: None,
                rows: Some(rows),
                unstable,
            };
        };
        let digest = self
            .digest(key, cap)
            .await
            .inspect_err(|error| {
                tracing::debug!(%error, "PromQL audit receipt has no result digest");
            })
            .ok();
        let cut = digest.is_some_and(|digest| digest.rows < rows);
        if cut && let Some(unstable) = &mut unstable {
            // Nothing orders the series, so which rows come first is open.
            unstable.push(ResultInstability::UnorderedLimit);
        }
        ReceiptResult {
            state: if cut {
                ResultState::TruncatedDigest
            } else {
                ResultState::Complete
            },
            digest,
            rows: Some(rows),
            unstable,
        }
    }

    /// The digest of the first `cap` rows. It yields as it goes, so a large
    /// result does not hold its runtime thread.
    async fn digest(self, key: [u8; 32], cap: u64) -> Result<ResultDigest, ResultEncodeError> {
        let value = if self.text {
            ColumnType::String
        } else {
            ColumnType::Float64
        };
        let mut digester = ResultDigester::new(
            key,
            &[
                (
                    "labels",
                    ColumnType::Map {
                        key: Box::new(ColumnType::String),
                        value: Box::new(ColumnType::String),
                    },
                ),
                (
                    "timestamp",
                    ColumnType::Timestamp {
                        unit: DigestTimeUnit::Nanosecond,
                        zone: None,
                    },
                ),
                ("value", value),
                ("histogram", histogram_type()),
            ],
        )?;
        for row in self.rows {
            if digester.rows() == cap {
                break;
            }
            digester.row(|out| row.encode(out))?;
            if digester.rows().is_multiple_of(ROWS_PER_YIELD) {
                tokio::task::yield_now().await;
            }
        }
        Ok(ResultDigest {
            rows: digester.rows(),
            digest: digester.finish(),
        })
    }
}

impl ResultRow<'_> {
    fn encode(&self, out: &mut RowEncoder<'_>) -> Result<(), ResultEncodeError> {
        match self.series {
            Series::None => out.null(),
            Series::Unlabelled => out.map(0)?,
            Series::Labels(labels) => {
                out.map(labels.len())?;
                for label in labels.iter() {
                    out.str(&label.name)?;
                    out.str(&label.value)?;
                }
            }
        }
        out.fixed(self.ts_ns.to_le_bytes());
        match self.value {
            Cell::Float(value) => {
                out.f64(value);
                out.null();
            }
            Cell::Text(text) => {
                out.str(text)?;
                out.null();
            }
            Cell::Histogram(histogram) => {
                out.null();
                encode_histogram(histogram, out)?;
            }
        }
        Ok(())
    }
}

/// The type of the `histogram` column. The counter reset hint is no part of
/// it: no response carries the hint.
fn histogram_type() -> ColumnType {
    let floats = || ColumnType::List(Box::new(ColumnType::Float64));
    let spans = || {
        ColumnType::List(Box::new(ColumnType::Struct(vec![
            ("offset".to_string(), ColumnType::Int32),
            ("length".to_string(), ColumnType::UInt32),
        ])))
    };
    ColumnType::Struct(
        [
            ("scale", ColumnType::Int32),
            ("zero_threshold", ColumnType::Float64),
            ("zero_count", ColumnType::Float64),
            ("count", ColumnType::Float64),
            ("sum", ColumnType::Float64),
            ("positive_spans", spans()),
            ("negative_spans", spans()),
            ("positive_buckets", floats()),
            ("negative_buckets", floats()),
            ("custom_values", floats()),
        ]
        .into_iter()
        .map(|(name, ty)| (name.to_string(), ty))
        .collect(),
    )
}

fn encode_histogram(
    histogram: &FloatHistogram,
    out: &mut RowEncoder<'_>,
) -> Result<(), ResultEncodeError> {
    let spans = |out: &mut RowEncoder<'_>, spans: &[Span]| {
        out.list(spans.len())?;
        for span in spans {
            out.structure();
            out.fixed(span.offset.to_le_bytes());
            out.fixed(span.length.to_le_bytes());
        }
        Ok::<_, ResultEncodeError>(())
    };
    let floats = |out: &mut RowEncoder<'_>, values: &[f64]| {
        out.list(values.len())?;
        values.iter().for_each(|value| out.f64(*value));
        Ok::<_, ResultEncodeError>(())
    };
    out.structure();
    out.fixed(histogram.scale.to_le_bytes());
    out.f64(histogram.zero_threshold);
    out.f64(histogram.zero_count);
    out.f64(histogram.count);
    out.f64(histogram.sum);
    spans(out, &histogram.positive_spans)?;
    spans(out, &histogram.negative_spans)?;
    floats(out, &histogram.positive_buckets)?;
    floats(out, &histogram.negative_buckets)?;
    floats(out, &histogram.custom_values)
}

/// Why a repeat of `query` over the same objects may give another digest, or
/// `None` for a query that does not parse.
fn instability(query: &str) -> Option<Vec<ResultInstability>> {
    let expr = parse_guarded(query).ok()?;
    Some(if aggregates_floats(&expr) {
        vec![ResultInstability::FloatAggregate]
    } else {
        Vec::new()
    })
}

/// Whether anything in `expr` folds several samples into one float: an
/// aggregation operator, a function of a range vector, or a quantile or
/// fraction over a classic histogram's bucket series.
fn aggregates_floats(expr: &Expr) -> bool {
    match expr {
        Expr::Aggregate(_) | Expr::Extension(_) => true,
        Expr::Call(call) => {
            matches!(call.func.name, "histogram_quantile" | "histogram_fraction")
                || call
                    .args
                    .args
                    .iter()
                    .any(|arg| arg.value_type() == ValueType::Matrix || aggregates_floats(arg))
        }
        Expr::Binary(binary) => aggregates_floats(&binary.lhs) || aggregates_floats(&binary.rhs),
        Expr::Paren(paren) => aggregates_floats(&paren.expr),
        Expr::Unary(unary) => aggregates_floats(&unary.expr),
        Expr::Subquery(subquery) => aggregates_floats(&subquery.expr),
        Expr::NumberLiteral(_)
        | Expr::StringLiteral(_)
        | Expr::VectorSelector(_)
        | Expr::MatrixSelector(_) => false,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_promql::{RangeSample, ResetHint};
    use ravel_types::{Label, Sample};

    use super::*;

    const KEY: [u8; 32] = [7; 32];

    fn labels(job: &str) -> LabelSet {
        LabelSet::new(vec![Label {
            name: "job".to_string(),
            value: job.to_string(),
        }])
        .expect("labels")
    }

    fn histogram(count: f64) -> FloatHistogram {
        FloatHistogram {
            counter_reset_hint: ResetHint::Unknown,
            scale: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count,
            sum: 1.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            negative_spans: Vec::new(),
            positive_buckets: vec![count],
            negative_buckets: Vec::new(),
            custom_values: Vec::new(),
        }
    }

    async fn digest(rows: ResultRows<'_>) -> [u8; 32] {
        rows.digest(KEY, u64::MAX).await.expect("digest").digest
    }

    #[tokio::test]
    async fn the_order_of_series_and_of_samples_is_not_in_the_digest() {
        let matrix = |series: &[(&str, &[i64])]| {
            Value::Matrix(
                series
                    .iter()
                    .map(|(job, at)| {
                        let samples = at.iter().map(|ts_ns| Sample {
                            ts_ns: *ts_ns,
                            value: *ts_ns as f64,
                        });
                        (labels(job), samples.collect())
                    })
                    .collect(),
            )
        };
        let of = async |value: Value| digest(ResultRows::instant(&value, 9)).await;
        let sorted = of(matrix(&[("a", &[1, 2, 3]), ("b", &[4])])).await;
        assert_eq!(sorted, of(matrix(&[("b", &[4]), ("a", &[3, 1, 2])])).await);
        assert_ne!(
            sorted,
            of(matrix(&[("a", &[4]), ("b", &[1, 2, 3])])).await,
            "a sample belongs to its series"
        );
    }

    /// A histogram sample carries a placeholder `0.0`, which must not be what
    /// is digested. The reset hint, which no response shows, is not either.
    #[tokio::test]
    async fn a_histogram_sample_is_digested_as_its_histogram() {
        let of = async |histogram: Option<FloatHistogram>| {
            let value = RangeValue::Matrix(vec![(
                labels("a"),
                vec![RangeSample {
                    ts_ns: 1,
                    value: 0.0,
                    histogram,
                }],
            )]);
            digest(ResultRows::range(&value, 1, 1, 1)).await
        };
        let one = of(Some(histogram(1.0))).await;
        assert_ne!(one, of(None).await);
        assert_ne!(one, of(Some(histogram(2.0))).await);
        let hinted = FloatHistogram {
            counter_reset_hint: ResetHint::Gauge,
            ..histogram(1.0)
        };
        assert_eq!(one, of(Some(hinted)).await);
    }

    #[tokio::test]
    async fn a_result_past_the_digest_cap_says_so() {
        let value = Value::Matrix(vec![(
            labels("a"),
            (0..5).map(|ts_ns| Sample { ts_ns, value: 1.0 }).collect(),
        )]);
        let result = async |cap| {
            ResultRows::instant(&value, 9)
                .result_up_to("up[5m]", Some(KEY), cap)
                .await
        };
        let whole = result(5).await;
        assert_eq!(whole.state, ResultState::Complete);
        assert_eq!(whole.unstable, Some(Vec::new()));
        let cut = result(4).await;
        assert_eq!(cut.state, ResultState::TruncatedDigest);
        assert_eq!(cut.rows, Some(5));
        assert_eq!(cut.digest.map(|digest| digest.rows), Some(4));
        assert_eq!(cut.unstable, Some(vec![ResultInstability::UnorderedLimit]));
        assert_eq!(RESULT_DIGEST_ROW_CAP, 1_000_000);
    }

    /// A string result has a string `value`, repeated on the grid by a range
    /// query.
    #[tokio::test]
    async fn a_string_result_is_digested_as_its_text() {
        let of = async |text: &str| {
            let value = Value::String(text.to_string());
            let rows = ResultRows::instant(&value, 9);
            assert_eq!(rows.count, 1);
            digest(rows).await
        };
        assert_ne!(of("a").await, of("b").await);
        let repeated = RangeValue::String("a".to_string());
        assert_eq!(ResultRows::range(&repeated, 0, 25, 10).count, 3);
    }

    /// Two selectors of one call resolve a table each for itself. A fold
    /// between them leaves the table with no one HEAD.
    #[test]
    fn lanes_that_read_different_heads_leave_the_tables_head_unknown() {
        let lane = |signal, head| ResolvedLane {
            signal,
            data_object_keys: Vec::new(),
            pending_erasure: Vec::new(),
            head,
        };
        let none = CatalogHead::None;
        let read = some_head();
        for (heads, want) in [
            (vec![read, read], Some(read)),
            (vec![none, none], Some(none)),
            (vec![none, read], None),
            (vec![read, none], None),
        ] {
            let mut lanes: Vec<_> = heads
                .iter()
                .map(|head| lane(Signal::Metrics, *head))
                .collect();
            lanes.push(lane(Signal::Logs, none));
            let tables = tables(&lanes).expect("both are signal tables");
            let found: Vec<_> = tables
                .iter()
                .map(|entry| (entry.table, entry.objects.head))
                .collect();
            assert_eq!(
                found,
                [
                    (ReceiptTable::Samples, want),
                    (ReceiptTable::Logs, Some(none))
                ],
                "{heads:?}"
            );
        }
    }

    /// The identity of a HEAD a fold published.
    fn some_head() -> CatalogHead {
        use ravel_types::TimeRange;

        const NOW_NS: i64 = 100 * 3_600_000_000_000;
        let tenant = ravel_types::TenantHash([1; 16]);
        let store = std::sync::Arc::new(ravel_object_store::memory::MemoryStore::new());
        let catalog = ravel_catalog::Catalog::new(store, ravel_catalog::CatalogConfig::default())
            .expect("catalog");
        let parts = futures::executor::block_on(async {
            catalog
                .fold(
                    &tenant,
                    Signal::Metrics,
                    uuid::Uuid::nil(),
                    NOW_NS,
                    &[],
                    None,
                )
                .await
                .expect("fold");
            let range = TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            };
            let accounting = ravel_types::accounting::QueryAccounting::new();
            catalog
                .resolve_pruned_with_parts(
                    &tenant,
                    Signal::Metrics,
                    range,
                    &[],
                    NOW_NS,
                    None,
                    &accounting,
                )
                .await
                .expect("resolve")
                .2
        });
        let head = CatalogHead::of(&parts);
        assert_ne!(head, CatalogHead::None, "the fold published a HEAD");
        head
    }

    /// Budgets on the request may be the server's, so what the caller named is
    /// unknown.
    #[test]
    fn budgets_on_the_request_leave_the_callers_own_unknown() {
        let enforced = EffectiveBudgets::from_ceiling(&crate::EngineConfig::default());
        let requested = |budgets: Option<&RequestBudgets>| {
            Run::new(WindowBasis::Instant, None, budgets, &enforced)
                .receipt(
                    ReceiptOutcome::Error,
                    None,
                    &PhaseAccountingSnapshot::default(),
                    None,
                )
                .budgets_requested
        };
        assert_eq!(requested(None), Some(BudgetFigures::default()));
        assert_eq!(requested(Some(&RequestBudgets::default())), None);
    }

    /// The warning about a log metric is no cluster that did not answer.
    #[test]
    fn a_log_metric_warning_is_not_a_skipped_cluster() {
        let partial = Coverage::Partial {
            skipped: vec![
                format!(
                    "{} is answered by this cluster only",
                    log_series::LOG_LINES_METRIC
                ),
                "remote cluster eu unavailable; results are partial".to_string(),
                format!(
                    "{} is answered by this cluster only",
                    log_series::LOG_BYTES_METRIC
                ),
            ],
        };
        assert_eq!(coverage(&partial), ReceiptCoverage::Partial { skipped: 1 });
        assert_eq!(coverage(&Coverage::Complete), ReceiptCoverage::Complete);
    }
}
