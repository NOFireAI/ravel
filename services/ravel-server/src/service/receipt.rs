//! What a SQL statement's audit record says about the run it records: the
//! [`QueryReceipt`] ADR-5060 decision 8 defines, built from the outcome the
//! executor returned or from the error it failed with.
//!
//! Nothing here resolves, fetches or fails. A field the run did not report is
//! left `None`, which the record names in `query.receipt.unknown`.

use ravel_maintain::receipt::{
    BudgetFigures, BudgetLimit, ErasureSet, ObjectSet, PhaseCost, QueryReceipt, ReceiptCost,
    ReceiptCoverage, ReceiptOutcome, ReceiptPhase, ReceiptResult, ReceiptTable, Refusal,
    RequestFigures, ResultInstability, ResultState, TableObjects, TenantReceiptKeys, WindowBasis,
};
use ravel_query::io_shape::{IoBudget, IoShapeReport};
use ravel_query::{ByteLimit, EngineConfig, QueryPhase, RequestBudgets, RequestLimit};
use ravel_sql::result_digest::RESULT_DIGEST_ROW_CAP;
use ravel_sql::{ErrorClass, SqlError, SqlOutcome};
use ravel_types::accounting::{AccountedOp, QueryAccountingSnapshot};

/// What the service layer knows about a statement whatever way it ended.
pub(super) struct SqlRun<'a> {
    /// The tenant's receipt keys, or `None` when the process holds none.
    pub(super) keys: Option<TenantReceiptKeys>,
    /// The budgets the caller named, before any clamp.
    pub(super) requested: Option<&'a RequestBudgets>,
    /// The configured ceilings.
    pub(super) engine: &'a EngineConfig,
    pub(super) max_rows: Option<usize>,
    /// The most rows the result digest covers.
    digest_row_cap: usize,
}

impl<'a> SqlRun<'a> {
    pub(super) fn new(
        keys: Option<TenantReceiptKeys>,
        requested: Option<&'a RequestBudgets>,
        engine: &'a EngineConfig,
        max_rows: Option<usize>,
    ) -> Self {
        SqlRun {
            keys,
            requested,
            engine,
            max_rows,
            digest_row_cap: RESULT_DIGEST_ROW_CAP,
        }
    }

    /// The receipt of a statement that returned rows.
    pub(super) async fn finished(&self, outcome: &SqlOutcome) -> QueryReceipt {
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
            ..self.either_way(ReceiptOutcome::Ok)
        }
    }

    /// The receipt of a statement that ended as `ended` after spending
    /// `spent`. The failed run handed back neither its snapshot nor its split
    /// by phase, so the objects, the erasure state and the strategy are
    /// unknown and the cost is one total.
    pub(super) fn failed(
        &self,
        ended: ReceiptOutcome,
        spent: &QueryAccountingSnapshot,
    ) -> QueryReceipt {
        QueryReceipt {
            cost: Some(ReceiptCost::Pooled(RequestFigures {
                get: spent.s3_requests(AccountedOp::Get),
                list: spent.s3_requests(AccountedOp::List),
                head: spent.s3_requests(AccountedOp::Head),
                wire_bytes: spent.s3_bytes(AccountedOp::Get),
            })),
            result: Some(ReceiptResult {
                state: ResultState::None,
                digest: None,
                rows: None,
                unstable: None,
            }),
            ..self.either_way(ended)
        }
    }

    fn either_way(&self, outcome: ReceiptOutcome) -> QueryReceipt {
        let enforced = RequestBudgets::clamp_optional(self.requested, self.engine);
        QueryReceipt {
            window_basis: Some(WindowBasis::Request),
            budgets_requested: Some(self.requested.map_or_else(BudgetFigures::default, |asked| {
                BudgetFigures {
                    bytes: asked.max_bytes_scanned.map(bytes_limit),
                    requests: asked.max_store_requests.map(requests_limit),
                    segments: asked.max_segments.map(segments_limit),
                }
            })),
            budgets_enforced: Some(BudgetFigures {
                bytes: Some(bytes_limit(enforced.max_bytes_scanned)),
                requests: Some(requests_limit(enforced.max_store_requests)),
                segments: Some(segments_limit(enforced.max_segments)),
            }),
            outcome: Some(outcome),
            ..QueryReceipt::default()
        }
    }

    async fn result(&self, outcome: &SqlOutcome) -> ReceiptResult {
        // A capped run hands back one row past the cap, which the caller never
        // sees.
        let shown = self
            .max_rows
            .filter(|_| outcome.stats.row_cap_hit)
            .unwrap_or(usize::MAX);
        let rows = outcome.output.num_rows().min(shown);
        let mut unstable = outcome.result_unstable.clone();
        let Some(keys) = &self.keys else {
            return ReceiptResult {
                state: ResultState::NoKey,
                digest: None,
                rows: Some(rows as u64),
                unstable: Some(unstable),
            };
        };
        let digest = ravel_sql::result_digest::digest_output(
            keys.result,
            &outcome.output,
            Some(rows.min(self.digest_row_cap)),
        )
        .await
        .inspect_err(|error| {
            tracing::debug!(%error, "SQL audit receipt has no result digest");
        })
        .ok();
        let cut = digest.is_some_and(|digest| digest.rows < rows as u64);
        // Which rows come first is as open as which ones a `LIMIT` keeps.
        if cut && !outcome.result_ordered && !unstable.contains(&ResultInstability::UnorderedLimit)
        {
            unstable.push(ResultInstability::UnorderedLimit);
        }
        ReceiptResult {
            state: if cut {
                ResultState::TruncatedDigest
            } else if outcome.stats.row_cap_hit {
                ResultState::Truncated
            } else {
                ResultState::Complete
            },
            digest,
            rows: Some(rows as u64),
            unstable: Some(unstable),
        }
    }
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

/// How `err` ended the statement. A budget with no code of its own is still a
/// refusal, with the code unknown.
pub(super) fn outcome_of(err: &SqlError) -> ReceiptOutcome {
    match (err, err.class()) {
        (SqlError::TooManyBytesScanned { .. }, _) => {
            ReceiptOutcome::Refused(Some(Refusal::BudgetBytes))
        }
        (SqlError::RequestBudgetExceeded { .. }, _) => {
            ReceiptOutcome::Refused(Some(Refusal::BudgetRequests))
        }
        (SqlError::TooManySegments { .. }, _) => {
            ReceiptOutcome::Refused(Some(Refusal::BudgetSegments))
        }
        (_, ErrorClass::BudgetExceeded) => ReceiptOutcome::Refused(None),
        (_, ErrorClass::Timeout) => ReceiptOutcome::Timeout,
        _ => ReceiptOutcome::Error,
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

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_object_store::ObjectStoreBackend;
    use ravel_object_store::memory::MemoryStore;
    use ravel_query::count_index_read::CountIndexOutcome;

    use super::*;

    #[test]
    fn an_error_is_a_refusal_only_when_a_budget_made_it() {
        let refused = |code| ReceiptOutcome::Refused(code);
        for (err, want) in [
            (
                SqlError::TooManyBytesScanned { scanned: 2, max: 1 },
                refused(Some(Refusal::BudgetBytes)),
            ),
            (
                SqlError::TooManySegments { count: 2, max: 1 },
                refused(Some(Refusal::BudgetSegments)),
            ),
            (SqlError::TooManySeries { count: 2, max: 1 }, refused(None)),
            (
                SqlError::ResourcesExhausted("pool".to_string()),
                refused(None),
            ),
            (
                SqlError::Shared {
                    class: ErrorClass::BudgetExceeded,
                    message: String::new(),
                    detail: String::new(),
                },
                refused(None),
            ),
            (
                SqlError::DeadlineExceeded { millis: 1 },
                ReceiptOutcome::Timeout,
            ),
            (SqlError::Plan("no".to_string()), ReceiptOutcome::Error),
            (SqlError::SnapshotInvalidated, ReceiptOutcome::Error),
        ] {
            assert_eq!(outcome_of(&err), want, "{err}");
        }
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
        let engine = EngineConfig::default();
        let run = SqlRun::new(None, None, &engine, None);
        let mut outcome = outcome().await;
        let signals_only = run.finished(&outcome).await;
        assert_eq!(signals_only.objects.map(|set| set.count), Some(0));
        outcome.reads_parquet = true;
        assert_eq!(run.finished(&outcome).await.objects, None);
    }

    /// A count-index plan reports every outcome, most of them zero.
    #[tokio::test]
    async fn only_the_count_index_outcomes_that_happened_are_recorded() {
        let engine = EngineConfig::default();
        let run = SqlRun::new(None, None, &engine, None);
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
        let engine = EngineConfig::default();
        let keys = || {
            ravel_maintain::ReceiptKeys::derive(&[1; 32])
                .for_tenant(&ravel_types::TenantHash([1; 16]))
        };
        let run = SqlRun {
            digest_row_cap: CAP,
            ..SqlRun::new(Some(keys()), None, &engine, None)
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
        let engine = EngineConfig::default();
        assert_eq!(
            SqlRun::new(None, None, &engine, None).digest_row_cap,
            1_000_000
        );
    }
}
