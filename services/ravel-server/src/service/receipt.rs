//! What a query surface's audit record says about the run it records: the
//! [`QueryReceipt`] ADR-5060 decision 8 defines, built from the outcome the
//! run returned or from the error it failed with.
//!
//! Nothing here resolves, fetches or fails. A field the run did not report is
//! left `None`, which the record names in `query.receipt.unknown`.

#[cfg(feature = "mcp")]
use ravel_maintain::receipt::Refusal;
use ravel_maintain::receipt::{
    BudgetFigures, BudgetLimit, PhaseCost, QueryReceipt, ReceiptCost, ReceiptCoverage,
    ReceiptOutcome, ReceiptPhase, ReceiptResult, RequestFigures, ResultState, WindowBasis,
};
#[cfg(feature = "sql")]
use ravel_maintain::receipt::{
    ErasureSet, ObjectSet, ReceiptTable, ResultInstability, TableObjects, TenantReceiptKeys,
};
#[cfg(feature = "mcp")]
use ravel_mcp::envelope::FailureClass;
#[cfg(feature = "sql")]
use ravel_query::io_shape::{IoBudget, IoShapeReport};
use ravel_query::{
    ByteLimit, Coverage, EffectiveBudgets, PhaseAccountingSnapshot, QueryPhase, QueryStats,
    RequestBudgets, RequestLimit, log_series,
};
#[cfg(feature = "sql")]
use ravel_sql::result_digest::RESULT_DIGEST_ROW_CAP;
#[cfg(feature = "sql")]
use ravel_sql::{QueryOutput, SqlOutcome};
use ravel_types::accounting::{AccountedOp, QueryAccountingSnapshot};

#[cfg(feature = "sql")]
use super::ServiceError;

/// What a surface knows about a statement whatever way it ended.
pub(crate) struct Run {
    /// Where the record's window came from, or `None` when the surface cannot
    /// say.
    pub(crate) basis: Option<WindowBasis>,
    /// The budgets the caller named, before any clamp.
    pub(crate) requested: BudgetFigures,
    /// The budgets the statement ran under; the default when none of the three
    /// applies to it, which leaves the attribute off the record.
    pub(crate) enforced: BudgetFigures,
}

impl Run {
    /// A run over the request's own window. `requested` is `None` for a caller
    /// that named no budget.
    pub(super) fn over_request(
        requested: Option<&RequestBudgets>,
        enforced: BudgetFigures,
    ) -> Self {
        Run {
            basis: Some(WindowBasis::Request),
            requested: requested.map_or_else(BudgetFigures::default, named),
            enforced,
        }
    }

    /// The receipt of a run that ended as `ended` after spending `spent`, with
    /// no result to describe: it failed, or it was only explained. Such a run
    /// hands back neither its snapshot nor its split by phase, so the objects,
    /// the erasure state and the strategy are unknown and the cost is one
    /// total. `spent` is `None` when that is unknown too.
    pub(crate) fn without_result(
        &self,
        ended: ReceiptOutcome,
        spent: Option<RequestFigures>,
    ) -> QueryReceipt {
        QueryReceipt {
            cost: spent.map(ReceiptCost::Pooled),
            result: Some(NO_RESULT),
            ..self.either_way(ended)
        }
    }

    /// The receipt of a run that answered and reports nothing but `spent`.
    pub(super) fn answered(&self, spent: &QueryAccountingSnapshot) -> QueryReceipt {
        QueryReceipt {
            // Only a SQL plan takes a count-index shortcut.
            count_index: Some(Vec::new()),
            cost: Some(ReceiptCost::Pooled(figures(spent))),
            ..self.either_way(ReceiptOutcome::Ok)
        }
    }

    /// The receipt of a PromQL evaluation that returned `stats` and ended as
    /// `ended`. Any other end than `Ok` is an answer refused after the run: no
    /// row reached the caller, and the cost keeps its split. `spent` is every
    /// attempt's spend by phase, of which `stats` holds the last attempt's.
    pub(super) fn evaluated(
        &self,
        ended: ReceiptOutcome,
        stats: &QueryStats,
        spent: &PhaseAccountingSnapshot,
    ) -> QueryReceipt {
        QueryReceipt {
            coverage: Some(coverage(&Coverage::from_stats(stats))),
            strategy: Some(stats.io_shape.plan_class.name()),
            count_index: Some(Vec::new()),
            cost: attempt_costs(&stats.phase_accounting, spent),
            // The rows an evaluation answers with are not digested yet.
            result: (ended != ReceiptOutcome::Ok).then_some(NO_RESULT),
            ..self.either_way(ended)
        }
    }

    fn either_way(&self, outcome: ReceiptOutcome) -> QueryReceipt {
        QueryReceipt {
            window_basis: self.basis,
            budgets_requested: Some(self.requested),
            budgets_enforced: Some(self.enforced),
            outcome: Some(outcome),
            ..QueryReceipt::default()
        }
    }
}

/// The result of a statement that handed its caller none.
const NO_RESULT: ReceiptResult = ReceiptResult {
    state: ResultState::None,
    digest: None,
    rows: None,
    unstable: None,
};

/// How the statement that returned `result` ended.
#[cfg(feature = "sql")]
pub(super) fn ended<T>(result: &Result<T, ServiceError>) -> ReceiptOutcome {
    result
        .as_ref()
        .map_or_else(ServiceError::receipt_outcome, |_| ReceiptOutcome::Ok)
}

/// A pooled accounting snapshot as a receipt's figures.
pub(crate) fn figures(spent: &QueryAccountingSnapshot) -> RequestFigures {
    RequestFigures {
        get: spent.s3_requests(AccountedOp::Get),
        list: spent.s3_requests(AccountedOp::List),
        head: spent.s3_requests(AccountedOp::Head),
        wire_bytes: spent.s3_bytes(AccountedOp::Get),
    }
}

/// The three budgets a statement ran under.
pub(crate) fn enforced(budgets: &EffectiveBudgets) -> BudgetFigures {
    BudgetFigures {
        bytes: Some(bytes_limit(budgets.max_bytes_scanned)),
        requests: Some(requests_limit(budgets.max_store_requests)),
        segments: Some(segments_limit(budgets.max_segments)),
    }
}

fn named(budgets: &RequestBudgets) -> BudgetFigures {
    BudgetFigures {
        bytes: budgets.max_bytes_scanned.map(bytes_limit),
        requests: budgets.max_store_requests.map(requests_limit),
        segments: budgets.max_segments.map(segments_limit),
    }
}

/// `skipped` lists the evaluation's warnings, which hold one for each skipped
/// cluster and one for each log metric it answered from this cluster alone.
fn coverage(coverage: &Coverage) -> ReceiptCoverage {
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

/// Each phase's cost over every attempt, `spent`, of which `kept` is the share
/// of the attempt that answered.
fn attempt_costs(
    kept: &PhaseAccountingSnapshot,
    spent: &PhaseAccountingSnapshot,
) -> Option<ReceiptCost> {
    QueryPhase::ALL
        .into_iter()
        .map(|phase| {
            let (kept, spent) = (kept.phase(phase), spent.phase(phase));
            let discarded = |all: u64, answered: u64| all.saturating_sub(answered);
            Some(PhaseCost {
                phase: ReceiptPhase::from_name(phase.name())?,
                figures: figures(spent),
                retried: discarded(spent.total_s3_requests(), kept.total_s3_requests()),
                retried_wire_bytes: discarded(
                    spent.s3_bytes(AccountedOp::Get),
                    kept.s3_bytes(AccountedOp::Get),
                ),
            })
        })
        .collect::<Option<_>>()
        .map(ReceiptCost::Phases)
}

/// A [`Run`] whose result the receipt digests.
#[cfg(feature = "sql")]
pub(crate) struct SqlRun {
    pub(super) run: Run,
    /// The tenant's receipt keys, or `None` when the process holds none.
    pub(super) keys: Option<TenantReceiptKeys>,
    pub(super) max_rows: Option<usize>,
    /// The most rows the result digest covers.
    digest_row_cap: usize,
}

#[cfg(feature = "sql")]
impl SqlRun {
    pub(crate) fn new(run: Run, keys: Option<TenantReceiptKeys>, max_rows: Option<usize>) -> Self {
        SqlRun {
            run,
            keys,
            max_rows,
            digest_row_cap: RESULT_DIGEST_ROW_CAP,
        }
    }

    /// The receipt of a statement that returned rows.
    pub(crate) async fn finished(&self, outcome: &SqlOutcome) -> QueryReceipt {
        // A statement naming no signal table still resolves the default
        // `samples` lane, which it does not read.
        let (segments, pending) = if outcome.signal_tables_named == 0 {
            (&[][..], &[][..])
        } else {
            (
                outcome.segment_set.as_slice(),
                outcome.pending_erasure.as_slice(),
            )
        };
        let predicates = pending
            .iter()
            .map(|predicate| predicate.canonical_bytes())
            .collect();
        QueryReceipt {
            // A Parquet table's files are in no signal snapshot, so a set that
            // left them out would pass for the whole.
            objects: (!outcome.reads_parquet)
                .then(|| ObjectSet::of(segments.iter().map(String::as_str))),
            tables: tables(outcome),
            erasure: Some(ErasureSet::of(
                self.keys.as_ref().map(|keys| &keys.erasure),
                predicates,
            )),
            coverage: Some(ReceiptCoverage::Complete),
            strategy: Some(outcome.io_shape.plan_class.name()),
            count_index: Some(
                outcome
                    .stats
                    .count_index
                    .iter()
                    .flat_map(|stats| &stats.outputs)
                    .filter(|(_, outputs)| *outputs > 0)
                    .map(|(reason, outputs)| (reason.name(), *outputs))
                    .collect(),
            ),
            budgets_report: Some(
                IoBudget::ALL
                    .into_iter()
                    .filter_map(|budget| {
                        Some((budget.name(), budget.limit(&outcome.io_report.budgets)?))
                    })
                    .collect(),
            ),
            budgets_exceeded: Some(
                outcome
                    .io_report
                    .would_exceed
                    .iter()
                    .map(|excess| excess.budget.name())
                    .collect(),
            ),
            cost: phase_costs(&outcome.io_report),
            result: Some(self.result(outcome).await),
            ..self.run.either_way(ReceiptOutcome::Ok)
        }
    }

    /// The receipt of a statement that names no table and ran outside the
    /// executor, so it resolved nothing and reports only its rows and `spent`.
    #[cfg(feature = "esql")]
    pub(super) async fn tableless(
        &self,
        output: &QueryOutput,
        spent: &QueryAccountingSnapshot,
    ) -> QueryReceipt {
        QueryReceipt {
            objects: Some(ObjectSet::of(std::iter::empty())),
            tables: Some(Vec::new()),
            erasure: Some(ErasureSet::of(
                self.keys.as_ref().map(|keys| &keys.erasure),
                Vec::new(),
            )),
            coverage: Some(ReceiptCoverage::Complete),
            // Such a statement has at most one row, so no order, tie, limit or
            // merge can change its result.
            result: Some(self.digested(output, false, Some(Vec::new())).await),
            ..self.run.answered(spent)
        }
    }

    async fn result(&self, outcome: &SqlOutcome) -> ReceiptResult {
        let mut result = self
            .digested(
                &outcome.output,
                outcome.stats.row_cap_hit,
                Some(outcome.result_unstable.clone()),
            )
            .await;
        // Which rows come first is as open as which ones a `LIMIT` keeps.
        if result.state == ResultState::TruncatedDigest
            && !outcome.result_ordered
            && let Some(unstable) = &mut result.unstable
            && !unstable.contains(&ResultInstability::UnorderedLimit)
        {
            unstable.push(ResultInstability::UnorderedLimit);
        }
        result
    }

    async fn digested(
        &self,
        output: &QueryOutput,
        row_cap_hit: bool,
        unstable: Option<Vec<ResultInstability>>,
    ) -> ReceiptResult {
        // A capped run hands back one row past the cap, which the caller never
        // sees.
        let shown = self.max_rows.filter(|_| row_cap_hit).unwrap_or(usize::MAX);
        let rows = output.num_rows().min(shown);
        let Some(keys) = &self.keys else {
            return ReceiptResult {
                state: ResultState::NoKey,
                digest: None,
                rows: Some(rows as u64),
                unstable,
            };
        };
        let digest = ravel_sql::result_digest::digest_output(
            keys.result,
            output,
            Some(rows.min(self.digest_row_cap)),
        )
        .await
        .inspect_err(|error| {
            tracing::debug!(%error, "SQL audit receipt has no result digest");
        })
        .ok();
        let cut = digest.is_some_and(|digest| digest.rows < rows as u64);
        ReceiptResult {
            state: if cut {
                ResultState::TruncatedDigest
            } else if row_cap_hit {
                ResultState::Truncated
            } else {
                ResultState::Complete
            },
            digest,
            rows: Some(rows as u64),
            unstable,
        }
    }
}

/// Records that the call was answered with a failure of `class` after its
/// statement ran: how it ended, and that the caller got no rows.
///
/// A cap or a cursor that no longer holds refused a finished result. Any other
/// class is a fault in turning the result into an answer, which is an error,
/// as it is for a statement that fails that way itself.
#[cfg(feature = "mcp")]
pub(super) fn answer_failed(receipt: &mut QueryReceipt, class: FailureClass) {
    receipt.outcome = Some(match class {
        FailureClass::BudgetEstimateExceedsCeiling | FailureClass::BudgetExceeded => {
            ReceiptOutcome::Refused(Some(Refusal::RowCap))
        }
        FailureClass::CursorExpired | FailureClass::CursorInvalid => {
            ReceiptOutcome::Refused(Some(Refusal::CursorPin))
        }
        FailureClass::Deadline => ReceiptOutcome::Timeout,
        FailureClass::Unauthorized
        | FailureClass::InvalidArgument
        | FailureClass::MissingArgument
        | FailureClass::Validation
        | FailureClass::Unsupported
        | FailureClass::Unavailable
        | FailureClass::SnapshotInvalidated
        | FailureClass::Internal => ReceiptOutcome::Error,
    });
    response_cut_to(receipt, 0);
}

/// Records that the response carries only `rows` of the statement's rows. The
/// digest is left over the rows the statement returned, which
/// `query.result.digest.rows` counts.
#[cfg(feature = "mcp")]
pub(super) fn response_cut_to(receipt: &mut QueryReceipt, rows: u64) {
    if let Some(result) = &mut receipt.result {
        result.rows = Some(rows);
        if result.state == ResultState::Complete {
            result.state = ResultState::Truncated;
        }
    }
}

/// The objects of each signal table the statement named, none for a statement
/// naming none.
#[cfg(feature = "sql")]
fn tables(outcome: &SqlOutcome) -> Option<Vec<TableObjects>> {
    if outcome.signal_tables_named == 0 {
        return Some(Vec::new());
    }
    outcome
        .signals
        .iter()
        .map(|entry| {
            Some(TableObjects {
                table: ReceiptTable::from_name(entry.table)?,
                objects: entry.objects,
            })
        })
        .collect()
}

#[cfg(feature = "sql")]
fn phase_costs(report: &IoShapeReport) -> Option<ReceiptCost> {
    QueryPhase::ALL
        .into_iter()
        .zip(&report.shape.phases)
        .map(|(phase, figures)| {
            Some(PhaseCost {
                phase: ReceiptPhase::from_name(phase.name())?,
                figures: RequestFigures {
                    get: figures.get_requests,
                    list: figures.list_requests,
                    head: figures.head_requests,
                    wire_bytes: figures.wire_bytes,
                },
                retried: figures.retried_requests,
                retried_wire_bytes: figures.retried_wire_bytes,
            })
        })
        .collect::<Option<_>>()
        .map(ReceiptCost::Phases)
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

#[cfg(test)]
#[allow(clippy::expect_used)]
mod run_tests {
    use ravel_query::PhaseAccounting;

    use super::*;

    /// A federated query also warns, for each log metric, that no remote
    /// cluster was asked. That warning is not a cluster that did not answer.
    #[test]
    fn a_log_metric_warning_is_not_a_skipped_cluster() {
        let skipped = |warnings: &[String]| {
            coverage(&Coverage::Partial {
                skipped: warnings.to_vec(),
            })
        };
        let about = |metric: &str| {
            format!("{metric} is answered by this cluster only; log series are not federated")
        };
        let cluster = "cluster eu-2 did not answer".to_string();
        assert_eq!(
            skipped(&[
                about("ravel_log_lines"),
                cluster.clone(),
                about("ravel_log_bytes"),
            ]),
            ReceiptCoverage::Partial { skipped: 1 }
        );
        assert_eq!(coverage(&Coverage::Complete), ReceiptCoverage::Complete);
    }

    /// An evaluation that ran twice records both attempts' cost, with the
    /// first one's share as retried.
    #[test]
    fn the_retried_share_is_what_the_kept_attempt_did_not_spend() {
        let every = PhaseAccounting::new();
        every.scan().record_s3_request(AccountedOp::Get);
        every.scan().add_s3_bytes(AccountedOp::Get, 10);
        let kept = PhaseAccounting::new();
        for spent in [&every, &kept] {
            spent.scan().record_s3_request(AccountedOp::Get);
            spent.scan().record_s3_request(AccountedOp::Get);
            spent.scan().add_s3_bytes(AccountedOp::Get, 300);
        }
        let Some(ReceiptCost::Phases(phases)) = attempt_costs(&kept.snapshot(), &every.snapshot())
        else {
            panic!("a cost by phase");
        };
        assert_eq!(phases.len(), 7);
        for cost in phases {
            let scan = cost.phase == ReceiptPhase::Scan;
            let want = if scan { (3, 310, 1, 10) } else { (0, 0, 0, 0) };
            assert_eq!(
                (
                    cost.figures.get,
                    cost.figures.wire_bytes,
                    cost.retried,
                    cost.retried_wire_bytes
                ),
                want,
                "{:?}",
                cost.phase
            );
        }
    }
}

#[cfg(all(test, feature = "sql"))]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_object_store::ObjectStoreBackend;
    use ravel_object_store::memory::MemoryStore;
    use ravel_query::EngineConfig;
    use ravel_query::count_index_read::CountIndexOutcome;

    use super::*;

    fn sql_run(keys: Option<TenantReceiptKeys>) -> SqlRun {
        let ceilings = EffectiveBudgets::from_ceiling(&EngineConfig::default());
        SqlRun::new(Run::over_request(None, enforced(&ceilings)), keys, None)
    }

    async fn outcome() -> SqlOutcome {
        outcome_of_sql("SELECT value FROM samples").await
    }

    async fn outcome_of_sql(sql: &str) -> SqlOutcome {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog = Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog");
        ravel_sql::SqlExecutor::new(
            Arc::new(catalog),
            ravel_query::SegmentFetcher::new(Arc::clone(&store)),
            ravel_query::LogSegmentFetcher::new(Arc::clone(&store)),
            ravel_sql::SpanSegmentFetcher::new(store),
            ravel_sql::SqlConfig::default(),
            1 << 30,
        )
        .execute(
            ravel_types::TenantHash([1; 16]),
            &ravel_sql::SqlRequest {
                sql: sql.to_string(),
                window: ravel_types::TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
                window_defaulted: false,
                min_tokens: Vec::new(),
                now_ns: 1_000,
                deadline: std::time::Duration::from_secs(30),
                row_window: false,
                max_rows: None,
                budgets: None,
            },
        )
        .await
        .expect("the statement runs")
    }

    /// A Parquet table's files are in no segment set, so a set without them is
    /// not recorded as the whole; an empty set that was looked for is.
    #[tokio::test]
    async fn a_statement_reading_parquet_names_its_objects_unknown() {
        let run = sql_run(None);
        let mut outcome = outcome().await;
        let signals_only = run.finished(&outcome).await;
        assert_eq!(signals_only.objects.map(|set| set.count), Some(0));
        outcome.reads_parquet = true;
        assert_eq!(run.finished(&outcome).await.objects, None);
    }

    /// The table's head is what the executor reported for it: `none` when it
    /// says the resolve read no HEAD, and unknown when it could not say.
    #[tokio::test]
    async fn a_head_the_executor_does_not_report_is_unknown() {
        let run = sql_run(None);
        let mut outcome = outcome().await;
        let head = |receipt: &QueryReceipt| {
            let attrs = receipt.attrs();
            let value = |key: &str| {
                attrs
                    .iter()
                    .find(|(name, _)| name == key)
                    .map(|(_, value)| format!("{value:?}"))
            };
            let unknown = value("query.receipt.unknown").unwrap_or_default();
            (
                value("query.objects.samples.head"),
                unknown.contains("objects.samples.head"),
            )
        };
        assert_eq!(
            head(&run.finished(&outcome).await),
            (Some(r#"Str("none")"#.to_string()), false)
        );
        outcome.signals[0].objects.head = None;
        assert_eq!(head(&run.finished(&outcome).await), (None, true));
    }

    /// A count-index plan reports every outcome, most of them zero.
    #[tokio::test]
    async fn only_the_count_index_outcomes_that_happened_are_recorded() {
        let run = sql_run(None);
        let mut outcome = outcome().await;
        assert_eq!(run.finished(&outcome).await.count_index, Some(Vec::new()));
        outcome.stats.count_index = Some(ravel_sql::CountIndexStats {
            outputs: vec![
                (CountIndexOutcome::Missing, 0),
                (CountIndexOutcome::Stale, 2),
                (CountIndexOutcome::Covered, 5),
            ],
            ..Default::default()
        });
        assert_eq!(
            run.finished(&outcome).await.count_index,
            Some(vec![("stale", 2), ("covered", 5)])
        );
    }

    /// Past its cap the digest covers the first rows in output order, the
    /// record says how many, and the state says the digest stops short.
    #[tokio::test]
    async fn a_result_past_the_digest_cap_records_the_rows_it_covers() {
        const CAP: usize = 4;
        let keys = || {
            ravel_maintain::ReceiptKeys::derive(&[1; 32])
                .for_tenant(&ravel_types::TenantHash([1; 16]))
        };
        let run = SqlRun {
            digest_row_cap: CAP,
            ..sql_run(Some(keys()))
        };
        let result = async |sql: &str| {
            let outcome = outcome_of_sql(sql).await;
            let result = run.finished(&outcome).await.result.expect("a result");
            (outcome, result)
        };
        const OVER: &str = "SELECT column1 AS n FROM (VALUES (1), (2), (3), (4), (5)) t";
        const EXACT: &str = "SELECT column1 AS n FROM (VALUES (1), (2), (3), (4)) t";

        let (exact, at_cap) = result(EXACT).await;
        assert_eq!(exact.output.num_rows(), CAP);
        assert_eq!(at_cap.state, ResultState::Complete);
        assert_eq!(at_cap.rows, Some(4));
        assert_eq!(at_cap.digest.map(|digest| digest.rows), Some(4));
        assert_eq!(at_cap.unstable, Some(Vec::new()));

        let (over, past_cap) = result(OVER).await;
        assert_eq!(over.output.num_rows(), CAP + 1);
        assert_eq!(past_cap.state, ResultState::TruncatedDigest);
        assert_eq!(past_cap.rows, Some(5));
        let first_rows =
            ravel_sql::result_digest::digest_output(keys().result, &over.output, Some(CAP))
                .await
                .expect("the first rows digest");
        assert_eq!(first_rows.rows, 4);
        assert_eq!(past_cap.digest, Some(first_rows));
        assert_eq!(past_cap.digest, at_cap.digest, "the same four rows");
        assert_eq!(
            past_cap.unstable,
            Some(vec![ResultInstability::UnorderedLimit]),
            "no order says which rows come first"
        );
        let (_, ordered) = result(&format!("{OVER} ORDER BY n")).await;
        assert_eq!(ordered.state, ResultState::TruncatedDigest);
        assert_eq!(ordered.unstable, Some(Vec::new()));
    }

    #[test]
    fn a_run_digests_up_to_the_documented_cap() {
        assert_eq!(sql_run(None).digest_row_cap, 1_000_000);
    }
}
