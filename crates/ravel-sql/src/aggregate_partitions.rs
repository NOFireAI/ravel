//! Which partition count a statement plans at (ADR-1195, aggregate partition
//! amendment, issue #5398).
//!
//! [`classify`] reads a statement's analyzed logical plan. A statement it
//! calls [`PartitionOutcome::Aggregate`] plans at the aggregate partition
//! count its caller passed; every other statement plans at
//! `sql_partition_count`. The count is one per session, so one scan that could
//! carry a confirmed TopK, a pushed fetch or a limit hint holds the whole
//! statement.

use datafusion::common::Column;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::logical_expr::utils::grouping_set_to_exprlist;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan, SortExpr};

use crate::executor::plan_is_exact_typed;
use crate::session::LOGS_TABLE;

/// The event-time column of `logs`, the one `ConfirmTopKThreshold` confirms a
/// TopK on.
const TS_COLUMN: &str = "ts";

/// What the aggregate partition rule decided for a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PartitionOutcome {
    /// Every condition of the rule holds: the statement plans at the aggregate
    /// count when its caller passed one.
    Aggregate,
    /// Some condition does not hold: the statement plans at
    /// `sql_partition_count`.
    Held,
    /// There is no analyzed plan, or it has a node the rule does not know: the
    /// statement plans at `sql_partition_count`.
    #[default]
    Unclassified,
}

impl PartitionOutcome {
    /// The name `stats.partitions.outcome` carries.
    pub fn as_str(self) -> &'static str {
        match self {
            PartitionOutcome::Aggregate => "aggregate",
            PartitionOutcome::Held => "held",
            PartitionOutcome::Unclassified => "unclassified",
        }
    }
}

/// The partition count a statement planned at and the rule's outcome for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StatementPartitions {
    /// The session's `target_partitions`. 0 when the statement never planned.
    pub planned: usize,
    pub outcome: PartitionOutcome,
}

impl StatementPartitions {
    /// `aggregate` when the outcome is [`PartitionOutcome::Aggregate`] and the
    /// caller passed a count, `base` otherwise.
    pub(crate) fn choose(
        outcome: PartitionOutcome,
        base: usize,
        aggregate: Option<usize>,
    ) -> StatementPartitions {
        let planned = match (outcome, aggregate) {
            (PartitionOutcome::Aggregate, Some(count)) => count,
            _ => base,
        };
        StatementPartitions { planned, outcome }
    }
}

/// Classify a statement from its analyzed logical plan, `None` when that plan
/// does not exist.
///
/// [`PartitionOutcome::Aggregate`] needs all of: at least one aggregate or
/// `DISTINCT`, all of them exact-typed; only `logs` tables read; every scan,
/// subquery plans included, under an aggregate or `DISTINCT` with no `Limit`
/// and no fetching `Sort` between the two; and no sort under a row limit that
/// leads with a bare `ts` grouping key of a node below it, once the keys that
/// may hold one value are skipped.
pub(crate) fn classify(analyzed: Option<&LogicalPlan>) -> PartitionOutcome {
    let Some(plan) = analyzed else {
        return PartitionOutcome::Unclassified;
    };
    let mut walk = Walk::default();
    walk.visit(plan, Above::default());
    if walk.unknown_node {
        PartitionOutcome::Unclassified
    } else if walk.held || !walk.groups || !plan_is_exact_typed(plan) {
        PartitionOutcome::Held
    } else {
        PartitionOutcome::Aggregate
    }
}

/// What sits above the node being visited.
#[derive(Debug, Clone, Copy, Default)]
struct Above {
    /// An aggregate or `DISTINCT`, with no row limit between it and here.
    grouped: bool,
    /// A `Limit`, or a `Sort` with a fetch, anywhere above.
    limited: bool,
}

#[derive(Debug, Default)]
struct Walk {
    groups: bool,
    held: bool,
    unknown_node: bool,
}

impl Walk {
    fn visit(&mut self, plan: &LogicalPlan, above: Above) {
        let mut below = above;
        match plan {
            LogicalPlan::Aggregate(_) => {
                self.groups = true;
                below.grouped = true;
            }
            LogicalPlan::Distinct(distinct) => {
                self.groups = true;
                below.grouped = true;
                // `DISTINCT ON` keeps its ORDER BY inside the node; the
                // optimizer turns it into a sort over the grouped keys.
                if above.limited
                    && let Distinct::On(on) = distinct
                    && let Some(keys) = &on.sort_expr
                    && sort_leads_with_grouped_ts(keys, &on.input, true)
                {
                    self.held = true;
                }
            }
            LogicalPlan::Limit(_) => {
                below = Above {
                    grouped: false,
                    limited: true,
                };
            }
            LogicalPlan::Sort(sort) => {
                let fetches = sort.fetch.is_some();
                if (above.limited || fetches)
                    && sort_leads_with_grouped_ts(&sort.expr, &sort.input, false)
                {
                    self.held = true;
                }
                if fetches {
                    below = Above {
                        grouped: false,
                        limited: true,
                    };
                }
            }
            LogicalPlan::TableScan(scan) => {
                if scan.table_name.table() != LOGS_TABLE || !above.grouped || scan.fetch.is_some() {
                    self.held = true;
                }
            }
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Values(_) => {}
            _ => self.unknown_node = true,
        }
        // Never errors: the closure only visits and returns a recursion verb.
        let _ = plan.apply_subqueries(|subquery| {
            self.visit(subquery, below);
            Ok(TreeNodeRecursion::Continue)
        });
        for input in plan.inputs() {
            self.visit(input, below);
        }
    }
}

/// `expr` as a plain column reference, through aliases.
fn bare_column(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Alias(alias) => bare_column(&alias.expr),
        _ => None,
    }
}

/// Whether the first of `keys` that DataFusion keeps in the sort can be a
/// grouped `ts` ([`is_grouped_ts`]). It drops a key that holds one value, so
/// the keys that may ([`may_be_constant`]) are skipped.
fn sort_leads_with_grouped_ts(keys: &[SortExpr], input: &LogicalPlan, grouped: bool) -> bool {
    keys.iter()
        .find(|key| is_grouped_ts(&key.expr, input, grouped) || !may_be_constant(&key.expr, input))
        .is_some_and(|key| is_grouped_ts(&key.expr, input, grouped))
}

/// Whether `expr` over `input` may hold one value on every row: it reads no
/// column, or a predicate below names each column it reads.
///
/// The predicate's form is not read. DataFusion finds a pinned column by
/// interval analysis as well as from `column = literal`, so `BETWEEN 9 AND 9`
/// and `column + 1 = 9` pin one too. A wrong `true` only holds the statement.
fn may_be_constant(expr: &Expr, input: &LogicalPlan) -> bool {
    expr.column_refs().into_iter().all(|column| {
        input
            .schema()
            .maybe_index_of_column(column)
            .is_none_or(|index| output_may_be_constant(index, input))
    })
}

/// [`may_be_constant`] for the output column of `plan` at `index`.
fn output_may_be_constant(index: usize, plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(_) => false,
        LogicalPlan::Projection(projection) => projection
            .expr
            .get(index)
            .is_none_or(|expr| may_be_constant(expr, &projection.input)),
        LogicalPlan::Aggregate(aggregate) => {
            let Ok(keys) = grouping_set_to_exprlist(&aggregate.group_expr) else {
                return true;
            };
            match keys.get(index) {
                Some(key) => may_be_constant(key, &aggregate.input),
                // An aggregate with no grouping key returns one row.
                None => keys.is_empty(),
            }
        }
        LogicalPlan::Distinct(Distinct::All(input)) => output_may_be_constant(index, input),
        LogicalPlan::Distinct(Distinct::On(on)) => on
            .select_expr
            .get(index)
            .is_none_or(|expr| may_be_constant(expr, &on.input)),
        LogicalPlan::SubqueryAlias(alias) => output_may_be_constant(index, &alias.input),
        LogicalPlan::Subquery(subquery) => output_may_be_constant(index, &subquery.subquery),
        LogicalPlan::Filter(filter) => {
            names_output(&filter.predicate, index, plan)
                || output_may_be_constant(index, &filter.input)
        }
        LogicalPlan::Sort(sort) => output_may_be_constant(index, &sort.input),
        LogicalPlan::Limit(limit) => output_may_be_constant(index, &limit.input),
        LogicalPlan::Repartition(repartition) => output_may_be_constant(index, &repartition.input),
        LogicalPlan::Union(union) => union
            .inputs
            .iter()
            .all(|input| output_may_be_constant(index, input)),
        LogicalPlan::Window(window) => {
            index < window.input.schema().fields().len()
                && output_may_be_constant(index, &window.input)
        }
        LogicalPlan::Join(join) => {
            let (qualifier, field) = join.schema.qualified_field(index);
            let column = Column::new(qualifier.cloned(), field.name());
            join.on
                .iter()
                .flat_map(|(left, right)| [left, right])
                .chain(&join.filter)
                .any(|predicate| names_output(predicate, index, plan))
                || [&join.left, &join.right].into_iter().any(|input| {
                    input
                        .schema()
                        .maybe_index_of_column(&column)
                        .is_some_and(|index| output_may_be_constant(index, input))
                })
        }
        _ => true,
    }
}

/// Whether `predicate` reads the output column of `plan` at `index`.
fn names_output(predicate: &Expr, index: usize, plan: &LogicalPlan) -> bool {
    predicate
        .column_refs()
        .into_iter()
        .any(|column| plan.schema().maybe_index_of_column(column) == Some(index))
}

/// Whether the sort key `key` over `input` is a bare column that is the `ts`
/// of a `logs` scan, passed up unchanged as a grouping key of at least one
/// aggregate or `DISTINCT`. `grouped` says one was already crossed.
fn is_grouped_ts(key: &Expr, input: &LogicalPlan, grouped: bool) -> bool {
    bare_column(key).is_some_and(|column| column_is_grouped_ts(column, input, grouped))
}

/// [`is_grouped_ts`] for an output column of `plan`. A column that
/// does not resolve counts as `ts`, which holds the statement.
fn column_is_grouped_ts(column: &Column, plan: &LogicalPlan, grouped: bool) -> bool {
    match plan.schema().maybe_index_of_column(column) {
        Some(index) => output_is_grouped_ts(index, plan, grouped),
        None => true,
    }
}

/// [`column_is_grouped_ts`] by output position.
fn output_is_grouped_ts(index: usize, plan: &LogicalPlan, grouped: bool) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => {
            grouped
                && scan
                    .projected_schema
                    .fields()
                    .get(index)
                    .is_none_or(|field| field.name() == TS_COLUMN)
        }
        LogicalPlan::EmptyRelation(_) | LogicalPlan::Values(_) => false,
        LogicalPlan::Projection(projection) => projection
            .expr
            .get(index)
            .is_none_or(|expr| is_grouped_ts(expr, &projection.input, grouped)),
        LogicalPlan::Aggregate(aggregate) => {
            let Ok(keys) = grouping_set_to_exprlist(&aggregate.group_expr) else {
                return true;
            };
            keys.get(index)
                .is_some_and(|key| is_grouped_ts(key, &aggregate.input, true))
        }
        LogicalPlan::Distinct(Distinct::All(input)) => output_is_grouped_ts(index, input, true),
        LogicalPlan::Distinct(Distinct::On(on)) => on.select_expr.get(index).is_none_or(|expr| {
            let selected = bare_column(expr);
            on.on_expr.iter().any(|key| bare_column(key) == selected)
                && is_grouped_ts(expr, &on.input, true)
        }),
        LogicalPlan::SubqueryAlias(alias) => output_is_grouped_ts(index, &alias.input, grouped),
        LogicalPlan::Subquery(subquery) => output_is_grouped_ts(index, &subquery.subquery, grouped),
        LogicalPlan::Filter(filter) => output_is_grouped_ts(index, &filter.input, grouped),
        LogicalPlan::Sort(sort) => output_is_grouped_ts(index, &sort.input, grouped),
        LogicalPlan::Limit(limit) => output_is_grouped_ts(index, &limit.input, grouped),
        LogicalPlan::Repartition(repartition) => {
            output_is_grouped_ts(index, &repartition.input, grouped)
        }
        LogicalPlan::Union(union) => union
            .inputs
            .iter()
            .any(|input| output_is_grouped_ts(index, input, grouped)),
        LogicalPlan::Window(window) => {
            index < window.input.schema().fields().len()
                && output_is_grouped_ts(index, &window.input, grouped)
        }
        LogicalPlan::Join(join) => {
            let (qualifier, field) = join.schema.qualified_field(index);
            let column = Column::new(qualifier.cloned(), field.name());
            [&join.left, &join.right].into_iter().any(|input| {
                input
                    .schema()
                    .maybe_index_of_column(&column)
                    .is_some_and(|index| output_is_grouped_ts(index, input, grouped))
            })
        }
        _ => true,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::declared::{DeclaredColumn, DeclaredType};
    use crate::executor::SqlExecutor;
    use crate::executor::tests::empty_store;
    use crate::{SpanSegmentFetcher, SqlConfig};
    use datafusion::logical_expr::Limit;
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_query::{LogSegmentFetcher, SegmentFetcher};
    use ravel_types::TenantId;
    use std::sync::Arc;

    fn executor() -> SqlExecutor {
        let store = empty_store();
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        SqlExecutor::new(
            catalog,
            SegmentFetcher::new(store.clone()),
            LogSegmentFetcher::new(store.clone()),
            SpanSegmentFetcher::new(store),
            SqlConfig::default(),
            1 << 30,
        )
    }

    /// The typed string columns
    /// `benchmarks/searchbench/ravel/otel_logs.mapping.toml` declares.
    fn declared() -> Vec<DeclaredColumn> {
        ["service.name", "scope.name", "k8s.pod.name"]
            .into_iter()
            .map(|key| DeclaredColumn::new(key.to_string(), DeclaredType::Str))
            .collect()
    }

    /// The analyzed plan the executor classifies `sql` from.
    async fn analyzed(sql: &str) -> LogicalPlan {
        executor()
            .sql_classification_plan(TenantId::new("t").hash(), sql, &declared(), None)
            .await
            .unwrap_or_else(|| panic!("the statement analyzes: {sql}"))
    }

    async fn outcome(sql: &str) -> PartitionOutcome {
        classify(Some(&analyzed(sql).await))
    }

    async fn assert_outcomes(expected: PartitionOutcome, statements: &[&str]) {
        for sql in statements {
            let plan = analyzed(sql).await;
            assert_eq!(
                classify(Some(&plan)),
                expected,
                "{sql}\n{}",
                plan.display_indent()
            );
        }
    }

    #[tokio::test]
    async fn an_exact_typed_aggregate_over_logs_is_raised() {
        assert_outcomes(
            PartitionOutcome::Aggregate,
            &[
                "SELECT count(*) FROM logs WHERE severity_num >= 13",
                "SELECT \"service.name\", count(*) FROM logs GROUP BY \"service.name\" \
                 ORDER BY count(*) DESC LIMIT 20",
                "SELECT DISTINCT \"service.name\" FROM logs",
                "SELECT DISTINCT ON (\"service.name\") \"service.name\", ts FROM logs \
                 ORDER BY \"service.name\", ts DESC",
                "SELECT count(DISTINCT a.trace_id) FROM logs a JOIN logs b \
                 ON a.trace_id = b.trace_id",
                "SELECT count(*) FROM logs WHERE ts = (SELECT max(ts) FROM logs)",
                "SELECT count(*) FROM logs WHERE \"service.name\" IN \
                 (SELECT \"service.name\" FROM logs WHERE severity_num >= 17)",
            ],
        )
        .await;
    }

    /// The fourth condition, on the statement's one scan.
    #[tokio::test]
    async fn a_row_limit_between_an_aggregate_and_its_scan_holds() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "SELECT count(*) FROM (SELECT ts FROM logs ORDER BY ts DESC LIMIT 100)",
                "SELECT count(*) FROM (SELECT ts FROM logs LIMIT 100)",
                "SELECT DISTINCT severity_num FROM \
                 (SELECT severity_num FROM logs ORDER BY ts DESC LIMIT 100)",
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn a_scan_with_no_aggregate_above_it_holds() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "SELECT ts, body FROM logs WHERE severity_num >= 13 ORDER BY ts DESC LIMIT 100",
                "SELECT ts, body FROM logs LIMIT 100",
                "SELECT ts, body FROM logs",
            ],
        )
        .await;
    }

    /// The fourth condition is per scan: the aggregate branch does not raise
    /// the TopK branch beside it, nor an outer aggregate the subquery's.
    #[tokio::test]
    async fn one_uncovered_scan_holds_the_whole_statement() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "(SELECT ts FROM logs ORDER BY ts DESC LIMIT 100) \
                 UNION ALL (SELECT max(ts) FROM logs)",
                "(SELECT max(ts) FROM logs) \
                 UNION ALL (SELECT ts FROM logs ORDER BY ts DESC LIMIT 100)",
                "SELECT count(*) FROM logs WHERE ts IN \
                 (SELECT ts FROM logs ORDER BY ts DESC LIMIT 5)",
                "SELECT ts FROM logs WHERE ts = (SELECT max(ts) FROM logs)",
            ],
        )
        .await;
    }

    /// The fifth condition over an aggregate, through the renames that still
    /// let the sort's filter reach the scan's `ts`.
    #[tokio::test]
    async fn a_limited_sort_on_a_grouped_ts_holds() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "SELECT ts, count(*) FROM logs GROUP BY ts ORDER BY ts DESC LIMIT 100",
                "SELECT ts AS t, count(*) FROM logs GROUP BY ts ORDER BY t DESC LIMIT 100",
                "SELECT t, count(*) FROM (SELECT ts AS t FROM logs) GROUP BY t \
                 ORDER BY t LIMIT 100",
                "SELECT ts, severity_num, count(*) FROM logs GROUP BY ts, severity_num \
                 ORDER BY ts DESC, severity_num LIMIT 100",
                "SELECT ts, count(*) AS n FROM logs GROUP BY ts HAVING count(*) > 1 \
                 ORDER BY ts DESC LIMIT 100",
                "SELECT a.ts, count(*) FROM logs a JOIN logs b ON a.trace_id = b.trace_id \
                 GROUP BY a.ts ORDER BY a.ts DESC LIMIT 100",
                "SELECT * FROM (SELECT ts, count(*) FROM logs GROUP BY ts \
                 ORDER BY ts DESC LIMIT 200) LIMIT 100",
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn a_limited_sort_on_a_distinct_ts_holds() {
        let sql = "SELECT DISTINCT ts FROM logs ORDER BY ts DESC LIMIT 100";
        assert!(
            format!("{}", analyzed(sql).await.display_indent()).contains("Distinct:"),
            "the analyzed plan still holds a Distinct node"
        );
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                sql,
                "SELECT DISTINCT ON (ts) ts, body FROM logs ORDER BY ts DESC, body LIMIT 100",
            ],
        )
        .await;
    }

    /// The fifth condition holds only a limited sort that leads with the
    /// scan's own `ts`: not an aggregate's output named `ts`, not another
    /// column renamed `ts`, not a function of `ts`, not a sort key behind one
    /// no predicate names, and not a sort with no limit.
    #[tokio::test]
    async fn a_sort_that_does_not_lead_with_a_grouped_ts_is_raised() {
        assert_outcomes(
            PartitionOutcome::Aggregate,
            &[
                "SELECT severity_num, max(ts) AS ts FROM logs GROUP BY severity_num \
                 ORDER BY ts DESC LIMIT 20",
                "SELECT ts, count(*) FROM (SELECT observed_ts AS ts FROM logs) GROUP BY ts \
                 ORDER BY ts DESC LIMIT 20",
                "SELECT date_trunc('minute', ts) AS minute, count(*) FROM logs GROUP BY minute \
                 ORDER BY minute LIMIT 20",
                "SELECT ts, count(*) AS n FROM logs GROUP BY ts ORDER BY n DESC, ts LIMIT 20",
                "SELECT severity_num, ts, count(*) FROM logs WHERE flags = 0 \
                 GROUP BY severity_num, ts ORDER BY severity_num, ts DESC LIMIT 100",
                "SELECT ts, count(*) FROM logs GROUP BY ts ORDER BY ts DESC",
                "SELECT ts, count(*) FROM logs GROUP BY ts LIMIT 20",
            ],
        )
        .await;
    }

    /// The fifth condition behind a pinned key: DataFusion drops a key that
    /// holds one value from the sort, so the TopK leads with `ts`.
    #[tokio::test]
    async fn a_limited_sort_on_a_grouped_ts_behind_a_pinned_key_holds() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "SELECT severity_num, ts, count(*) FROM logs WHERE severity_num = 9 \
                 GROUP BY severity_num, ts ORDER BY severity_num, ts DESC LIMIT 100",
                "SELECT severity_num, ts, count(*) FROM logs GROUP BY severity_num, ts \
                 HAVING severity_num = 9 ORDER BY severity_num, ts DESC LIMIT 100",
                "SELECT s, ts, count(*) FROM \
                 (SELECT severity_num AS s, ts FROM logs WHERE severity_num = 9) \
                 GROUP BY s, ts ORDER BY s, ts DESC LIMIT 100",
                "SELECT severity_num, flags, ts, count(*) FROM logs \
                 WHERE severity_num = 9 AND flags = 0 GROUP BY severity_num, flags, ts \
                 ORDER BY severity_num, flags, ts DESC LIMIT 100",
                "SELECT DISTINCT severity_num, ts FROM logs WHERE severity_num = 9 \
                 ORDER BY severity_num, ts DESC LIMIT 100",
                "SELECT a.severity_num, a.ts, count(*) FROM logs a JOIN logs b \
                 ON a.severity_num = b.severity_num WHERE b.severity_num = 9 \
                 GROUP BY a.severity_num, a.ts ORDER BY a.severity_num, a.ts DESC LIMIT 100",
            ],
        )
        .await;
    }

    /// The same with a literal key, which needs no filter to hold one value.
    #[tokio::test]
    async fn a_limited_sort_on_a_grouped_ts_behind_a_literal_key_holds() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "SELECT 'x' AS s, ts, count(*) FROM logs WHERE severity_num = 9 \
                 GROUP BY s, ts ORDER BY s, ts DESC LIMIT 100",
                "SELECT 'x' AS s, ts, count(*) FROM logs \
                 GROUP BY s, ts ORDER BY s, ts DESC LIMIT 100",
            ],
        )
        .await;
    }

    /// The same with a key that a predicate other than `column = literal`
    /// pins, which DataFusion finds by interval analysis.
    #[tokio::test]
    async fn a_limited_sort_on_a_grouped_ts_behind_a_key_pinned_by_a_range_holds() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "SELECT severity_num, ts, count(*) FROM logs WHERE severity_num BETWEEN 9 AND 9 \
                 GROUP BY severity_num, ts ORDER BY severity_num, ts DESC LIMIT 100",
                "SELECT severity_num, ts, count(*) FROM logs WHERE severity_num + 1 = 10 \
                 GROUP BY severity_num, ts ORDER BY severity_num, ts DESC LIMIT 100",
                "SELECT ts, count(*) FROM logs GROUP BY ts HAVING count(*) = 1 \
                 ORDER BY count(*), ts DESC LIMIT 100",
            ],
        )
        .await;
    }

    /// The fifth condition reads a sort's own fetch as well as a `Limit`
    /// above it: the same statement with the `Limit` folded into the sort.
    #[tokio::test]
    async fn a_sorts_own_fetch_is_a_row_limit() {
        fn fold_limit(plan: LogicalPlan) -> LogicalPlan {
            let LogicalPlan::Limit(Limit { input, .. }) = plan else {
                panic!("the root is a Limit");
            };
            let LogicalPlan::Sort(mut sort) = Arc::unwrap_or_clone(input) else {
                panic!("the Limit is over a Sort");
            };
            assert_eq!(sort.fetch, None, "the analyzed sort carries no fetch");
            sort.fetch = Some(100);
            LogicalPlan::Sort(sort)
        }
        for sql in [
            "SELECT ts, count(*) FROM logs GROUP BY ts ORDER BY ts DESC LIMIT 100",
            "SELECT ts, body FROM logs ORDER BY ts DESC LIMIT 100",
        ] {
            let folded = fold_limit(analyzed(sql).await);
            assert_eq!(classify(Some(&folded)), PartitionOutcome::Held, "{sql}");
        }
        let folded = fold_limit(
            analyzed(
                "SELECT severity_num, count(*) AS n FROM logs GROUP BY severity_num \
                 ORDER BY n DESC LIMIT 100",
            )
            .await,
        );
        assert_eq!(classify(Some(&folded)), PartitionOutcome::Aggregate);
    }

    #[tokio::test]
    async fn an_aggregate_that_is_not_exact_typed_holds() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "SELECT avg(CAST(severity_num AS DOUBLE)) FROM logs",
                "SELECT count(*) FROM logs WHERE severity_num > \
                 (SELECT avg(CAST(severity_num AS DOUBLE)) FROM logs)",
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn a_table_other_than_logs_holds() {
        assert_outcomes(
            PartitionOutcome::Held,
            &[
                "SELECT count(*) FROM samples",
                "SELECT count(*) FROM spans",
                "SELECT count(*) FROM logs JOIN spans ON logs.trace_id = spans.trace_id",
            ],
        )
        .await;
    }

    #[tokio::test]
    async fn a_statement_with_no_analyzed_plan_is_unclassified() {
        assert_eq!(classify(None), PartitionOutcome::Unclassified);
        let plan = analyzed("SELECT count(*) FROM logs").await;
        let unknown = LogicalPlan::Explain(datafusion::logical_expr::Explain {
            verbose: false,
            show_statistics: None,
            explain_format: datafusion::common::format::ExplainFormat::Indent,
            schema: Arc::clone(plan.schema()),
            plan: Arc::new(plan),
            stringified_plans: Vec::new(),
            logical_optimization_succeeded: false,
        });
        assert_eq!(classify(Some(&unknown)), PartitionOutcome::Unclassified);
    }

    #[test]
    fn only_a_raised_statement_takes_the_aggregate_count() {
        let planned =
            |outcome, aggregate| StatementPartitions::choose(outcome, 32, aggregate).planned;
        assert_eq!(planned(PartitionOutcome::Aggregate, Some(64)), 64);
        assert_eq!(planned(PartitionOutcome::Aggregate, None), 32);
        assert_eq!(planned(PartitionOutcome::Held, Some(64)), 32);
        assert_eq!(planned(PartitionOutcome::Unclassified, Some(64)), 32);
    }

    /// ADR-1195's pre-registered classification of the searchbench suite: 50
    /// raised and 16 held, the 16 being Q68 to Q83.
    #[tokio::test]
    async fn the_searchbench_suite_classifies_as_pre_registered() {
        let suite = include_str!("../../../benchmarks/searchbench/ravel/queries.sql");
        let mut raised = Vec::new();
        let mut held = Vec::new();
        for line in suite.lines() {
            let Some((tag, sql)) = line
                .strip_prefix("/* Q")
                .and_then(|rest| rest.split_once(" */ "))
            else {
                continue;
            };
            let number: u32 = tag.parse().expect("a statement number");
            match outcome(sql.trim_end_matches(';')).await {
                PartitionOutcome::Aggregate => raised.push(number),
                PartitionOutcome::Held => held.push(number),
                PartitionOutcome::Unclassified => panic!("Q{tag} is unclassified: {sql}"),
            }
        }
        assert_eq!(held, (68..=83).collect::<Vec<u32>>());
        assert_eq!((raised.len(), held.len()), (50, 16));
    }
}
