//! `SELECT count(*) FROM logs WHERE has_word(body, w)`, alone or ANDed with a
//! `ts` range, answered from ADR-5255's persistent count index (decisions 9
//! and 10) behind `SqlConfig::count_index_reads`, off by default.
//!
//! [`CountIndexAggregate`] replaces the final aggregate of exactly decision
//! 9's eligible shape with a [`CountIndexExec`] over the `logs` scan: one
//! aggregate, `count(*)` (or `count` of a non-null literal), no `GROUP BY`,
//! no `DISTINCT`, no per-aggregate `FILTER`, nothing but partition shuffles
//! between the aggregate and the scan, and a scan whose only row filter is
//! one `has_word(body, w)` whose word `tokens` makes one token, plus its `ts`
//! window ([`crate::logs_scan::LogsScanExec::count_index_shape`]). A residual
//! filter, a second content arm, a prune or key arm, a row filter, a pushed
//! fetch or TopK, or a scan the provider built without the resolve's parts
//! leaves the plan as it is. With the switch off the rule is not installed
//! and the provider hands no scan the parts, so the plan is the one it was.
//!
//! At execution the node hands the reader
//! (`ravel_query::count_index_read::plan_count_index_read`) the snapshot and
//! the [`ravel_catalog::SnapshotParts`] the resolve returned and the scan's
//! own row filter as the window, then adds to the index's covered rows what
//! the scan's filter and the pending erasure predicates keep in the verify
//! list, the edge blocks and the segments the plan leaves to the scan, the
//! last read by the scan itself restricted to them. Its `EXPLAIN` line
//! begins `CountIndexExec: has_word(body, ...)` and names the token and the
//! window; the scan it would otherwise have run is its child.
//!
//! The node publishes the run's figures as metrics, which the executor reads
//! into `SqlStats::count_index` ([`CountIndexStats`]).

use std::fmt;
use std::ops::Bound;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{
    AggregateExec, AggregateInputMode, AggregateOutputMode,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream, Statistics,
};
use ravel_query::count_index_read::{CountIndexOutcome, TsWindow};

use crate::logs_scan::{CountIndexAnswer, CountIndexShape, LogsScanExec, outcome_names};
use crate::metadata_agg::{StatsAggregate, classify_aggregate, group_index, shuffle_child};

/// The rule's name, as it appears in DataFusion's optimizer diagnostics.
pub const COUNT_INDEX_AGGREGATE_RULE: &str = "count_index_aggregate";

/// The per-outcome output counter's name prefix; the outcome's reason name
/// follows it.
pub(crate) const METRIC_OUTPUTS_PREFIX: &str = "count_index_outputs_";
pub(crate) const METRIC_COVERED_ROWS: &str = "count_index_covered_rows";
pub(crate) const METRIC_ROWS_TOTAL_OUTPUTS: &str = "count_index_rows_total_outputs";
pub(crate) const METRIC_PROBE_GET_REQUESTS: &str = "count_index_probe_get_requests";
pub(crate) const METRIC_PROBE_WIRE_BYTES: &str = "count_index_probe_wire_bytes";
pub(crate) const METRIC_PLAN_GET_REQUESTS: &str = "count_index_plan_get_requests";
pub(crate) const METRIC_PLAN_WIRE_BYTES: &str = "count_index_plan_wire_bytes";
pub(crate) const METRIC_VERIFY_BLOCKS_DECODED: &str = "count_index_verify_blocks_decoded";
pub(crate) const METRIC_EDGE_BLOCKS_DECODED: &str = "count_index_edge_blocks_decoded";
pub(crate) const METRIC_VOIDED_OUTPUTS: &str = "count_index_voided_outputs";
pub(crate) const METRIC_SCAN_SEGMENTS: &str = "count_index_scan_segments";

/// What one statement's count-index shortcut did, summed over every
/// [`CountIndexExec`] in the plan: rendered as `stats.countIndex`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CountIndexStats {
    /// Outputs per outcome, every outcome in
    /// [`CountIndexOutcome::ALL`] order, zeros included: `covered` is
    /// answered from the index, `erasure_pending` verified against bodies,
    /// every other outcome scanned.
    pub outputs: Vec<(CountIndexOutcome, u64)>,
    /// Rows counted from the index.
    pub covered_rows: u64,
    /// Covered outputs answered by the DICT entry's `rows_total`, with no
    /// payload read.
    pub rows_total_outputs: u64,
    /// `.cidx` GETs, charged to the `probe` phase.
    pub probe_get_requests: u64,
    /// Wire bytes of those GETs.
    pub probe_wire_bytes: u64,
    /// SKIP_IDX GETs of objects straddling the window, charged to the `plan`
    /// phase.
    pub plan_get_requests: u64,
    /// Wire bytes of those GETs.
    pub plan_wire_bytes: u64,
    /// Blocks the erasure verify decoded.
    pub verify_blocks_decoded: u64,
    /// Edge blocks of straddling objects decoded.
    pub edge_blocks_decoded: u64,
    /// Erasure-pending outputs scanned whole because an object's real block
    /// count differed from the one the index lists.
    pub voided_outputs: u64,
    /// Segments handed whole to the scan.
    pub scan_segments: u64,
}

impl CountIndexStats {
    /// Outputs that took `outcome`.
    pub fn outputs_of(&self, outcome: CountIndexOutcome) -> u64 {
        self.outputs
            .iter()
            .find(|(o, _)| *o == outcome)
            .map_or(0, |(_, n)| *n)
    }

    pub(crate) fn add(&mut self, other: &CountIndexStats) {
        for (outcome, n) in &other.outputs {
            match self.outputs.iter_mut().find(|(o, _)| o == outcome) {
                Some((_, mine)) => *mine += n,
                None => self.outputs.push((*outcome, *n)),
            }
        }
        self.covered_rows += other.covered_rows;
        self.rows_total_outputs += other.rows_total_outputs;
        self.probe_get_requests += other.probe_get_requests;
        self.probe_wire_bytes += other.probe_wire_bytes;
        self.plan_get_requests += other.plan_get_requests;
        self.plan_wire_bytes += other.plan_wire_bytes;
        self.verify_blocks_decoded += other.verify_blocks_decoded;
        self.edge_blocks_decoded += other.edge_blocks_decoded;
        self.voided_outputs += other.voided_outputs;
        self.scan_segments += other.scan_segments;
    }

    /// The figures one node's metric set publishes, `None` when it publishes
    /// none: only a [`CountIndexExec`] registers them.
    pub(crate) fn from_metrics(metrics: &MetricsSet) -> Option<Self> {
        let covered = format!(
            "{METRIC_OUTPUTS_PREFIX}{}",
            CountIndexOutcome::Covered.name()
        );
        metrics.sum_by_name(&covered)?;
        let sum = |name: &str| metrics.sum_by_name(name).map_or(0, |v| v.as_usize() as u64);
        Some(CountIndexStats {
            outputs: outcome_names()
                .map(|(o, name)| (o, sum(&format!("{METRIC_OUTPUTS_PREFIX}{name}"))))
                .collect(),
            covered_rows: sum(METRIC_COVERED_ROWS),
            rows_total_outputs: sum(METRIC_ROWS_TOTAL_OUTPUTS),
            probe_get_requests: sum(METRIC_PROBE_GET_REQUESTS),
            probe_wire_bytes: sum(METRIC_PROBE_WIRE_BYTES),
            plan_get_requests: sum(METRIC_PLAN_GET_REQUESTS),
            plan_wire_bytes: sum(METRIC_PLAN_WIRE_BYTES),
            verify_blocks_decoded: sum(METRIC_VERIFY_BLOCKS_DECODED),
            edge_blocks_decoded: sum(METRIC_EDGE_BLOCKS_DECODED),
            voided_outputs: sum(METRIC_VOIDED_OUTPUTS),
            scan_segments: sum(METRIC_SCAN_SEGMENTS),
        })
    }
}

/// Plans decision 9's eligible `count(*)` shapes as a [`CountIndexExec`];
/// see the module docs.
#[derive(Debug, Default)]
pub struct CountIndexAggregate;

impl PhysicalOptimizerRule for CountIndexAggregate {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        plan.transform_down(rewrite).data()
    }

    fn name(&self) -> &str {
        COUNT_INDEX_AGGREGATE_RULE
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn rewrite(node: Arc<dyn ExecutionPlan>) -> DFResult<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(agg) = node.downcast_ref::<AggregateExec>() else {
        return Ok(Transformed::no(node));
    };
    if agg.mode().output_mode() != AggregateOutputMode::Final {
        return Ok(Transformed::no(node));
    }
    // Down to the raw-input aggregate through partition shuffles only.
    let mut current: Arc<dyn ExecutionPlan> = Arc::clone(&node);
    let raw_input = loop {
        if let Some(a) = current.downcast_ref::<AggregateExec>() {
            if a.mode().input_mode() == AggregateInputMode::Raw {
                let ungrouped = matches!(group_index(a.group_expr()), Some(None));
                let count_star = matches!(
                    classify_aggregate(a).as_deref(),
                    Some([StatsAggregate::CountStar])
                );
                if !ungrouped || !count_star {
                    return Ok(Transformed::no(node));
                }
                break Arc::clone(a.input());
            }
            current = Arc::clone(a.input());
            continue;
        }
        let Some(child) = shuffle_child(&current) else {
            return Ok(Transformed::no(node));
        };
        current = child;
    };
    // Down to the scan through partition shuffles only: a filter, a
    // projection or a fetch on the way refuses.
    let mut current = raw_input;
    let (scan, shape) = loop {
        if current.fetch().is_some() {
            return Ok(Transformed::no(node));
        }
        if let Some(scan) = current.downcast_ref::<LogsScanExec>() {
            let Some(shape) = scan.count_index_shape() else {
                return Ok(Transformed::no(node));
            };
            break (Arc::clone(&current), shape);
        }
        let Some(child) = shuffle_child(&current) else {
            return Ok(Transformed::no(node));
        };
        current = child;
    };
    let schema = node.schema();
    if schema.fields().len() != 1 || *schema.field(0).data_type() != DataType::Int64 {
        return Ok(Transformed::no(node));
    }
    Ok(Transformed::new(
        Arc::new(CountIndexExec::new(schema, scan, Arc::new(shape))) as Arc<dyn ExecutionPlan>,
        true,
        TreeNodeRecursion::Jump,
    ))
}

/// The counters a [`CountIndexExec`] publishes, registered when the node is
/// built so a plan carrying one reports zeros before it runs.
#[derive(Clone)]
struct Counters {
    outputs: Vec<(CountIndexOutcome, Count)>,
    covered_rows: Count,
    rows_total_outputs: Count,
    probe_get_requests: Count,
    probe_wire_bytes: Count,
    plan_get_requests: Count,
    plan_wire_bytes: Count,
    verify_blocks_decoded: Count,
    edge_blocks_decoded: Count,
    voided_outputs: Count,
    scan_segments: Count,
}

impl Counters {
    fn register(metrics: &ExecutionPlanMetricsSet) -> Self {
        let counter = |name: String| MetricBuilder::new(metrics).global_counter(name);
        Counters {
            outputs: outcome_names()
                .map(|(o, name)| (o, counter(format!("{METRIC_OUTPUTS_PREFIX}{name}"))))
                .collect(),
            covered_rows: counter(METRIC_COVERED_ROWS.into()),
            rows_total_outputs: counter(METRIC_ROWS_TOTAL_OUTPUTS.into()),
            probe_get_requests: counter(METRIC_PROBE_GET_REQUESTS.into()),
            probe_wire_bytes: counter(METRIC_PROBE_WIRE_BYTES.into()),
            plan_get_requests: counter(METRIC_PLAN_GET_REQUESTS.into()),
            plan_wire_bytes: counter(METRIC_PLAN_WIRE_BYTES.into()),
            verify_blocks_decoded: counter(METRIC_VERIFY_BLOCKS_DECODED.into()),
            edge_blocks_decoded: counter(METRIC_EDGE_BLOCKS_DECODED.into()),
            voided_outputs: counter(METRIC_VOIDED_OUTPUTS.into()),
            scan_segments: counter(METRIC_SCAN_SEGMENTS.into()),
        }
    }

    fn record(&self, answer: &CountIndexAnswer) {
        let add = |count: &Count, n: u64| count.add(usize::try_from(n).unwrap_or(usize::MAX));
        for (outcome, count) in &self.outputs {
            add(count, answer.reasons.get(*outcome));
        }
        add(&self.covered_rows, answer.covered_rows);
        add(&self.rows_total_outputs, answer.rows_total_outputs);
        add(&self.probe_get_requests, answer.index_reads.gets);
        add(&self.probe_wire_bytes, answer.index_reads.bytes);
        add(&self.plan_get_requests, answer.skip_idx_reads.gets);
        add(&self.plan_wire_bytes, answer.skip_idx_reads.bytes);
        add(&self.verify_blocks_decoded, answer.verify_blocks_decoded);
        add(&self.edge_blocks_decoded, answer.edge_blocks_decoded);
        add(&self.voided_outputs, answer.voided_outputs);
        add(&self.scan_segments, answer.scan_segments);
    }
}

/// The `count(*)` of one eligible statement, answered from the count index
/// plus the reads the reader's plan leaves (see the module docs). One
/// partition, one row. Its child is the `logs` scan it restricts at run
/// time; that scan is never executed as planned.
pub struct CountIndexExec {
    schema: SchemaRef,
    scan: Arc<dyn ExecutionPlan>,
    shape: Arc<CountIndexShape>,
    metrics: ExecutionPlanMetricsSet,
    counters: Counters,
    properties: Arc<PlanProperties>,
}

impl CountIndexExec {
    fn new(schema: SchemaRef, scan: Arc<dyn ExecutionPlan>, shape: Arc<CountIndexShape>) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        let metrics = ExecutionPlanMetricsSet::new();
        let counters = Counters::register(&metrics);
        CountIndexExec {
            schema,
            scan,
            shape,
            metrics,
            counters,
            properties,
        }
    }
}

impl fmt::Debug for CountIndexExec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("CountIndexExec")
            .field("word", &self.shape.word)
            .finish()
    }
}

fn bound(b: Bound<i64>) -> String {
    match b {
        Bound::Included(v) => v.to_string(),
        Bound::Excluded(v) => format!("{v} (open)"),
        Bound::Unbounded => "unbounded".to_string(),
    }
}

fn window_text(w: &TsWindow) -> String {
    format!("[{}, {}]", bound(w.lower), bound(w.upper))
}

impl DisplayAs for CountIndexExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                f,
                "CountIndexExec: has_word(body, {:?}), token={:?}, ts_window={}",
                self.shape.word,
                String::from_utf8_lossy(self.shape.token.as_bytes()),
                window_text(&self.shape.window)
            ),
            DisplayFormatType::TreeRender => Ok(()),
        }
    }
}

impl ExecutionPlan for CountIndexExec {
    fn name(&self) -> &'static str {
        "CountIndexExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.scan]
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    // Visits nothing: this node holds no physical expression it evaluates.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let [scan] = children.as_slice() else {
            return Err(DataFusionError::Internal(
                "CountIndexExec: expected one child".to_string(),
            ));
        };
        if scan.downcast_ref::<LogsScanExec>().is_none() {
            return Err(DataFusionError::Internal(
                "CountIndexExec: the child must be a LogsScanExec".to_string(),
            ));
        }
        Ok(Arc::new(CountIndexExec {
            schema: Arc::clone(&self.schema),
            scan: Arc::clone(scan),
            shape: Arc::clone(&self.shape),
            metrics: self.metrics.clone(),
            counters: self.counters.clone(),
            properties: Arc::clone(&self.properties),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "CountIndexExec: invalid partition {partition}, expected 0"
            )));
        }
        let scan = Arc::clone(&self.scan);
        let shape = Arc::clone(&self.shape);
        let counters = self.counters.clone();
        let schema = Arc::clone(&self.schema);
        let run = async move {
            let logs = scan.downcast_ref::<LogsScanExec>().ok_or_else(|| {
                DataFusionError::Internal("CountIndexExec: the child must be a LogsScanExec".into())
            })?;
            let answer = logs.count_from_index(&shape, context).await?;
            counters.record(&answer);
            let rows = i64::try_from(answer.rows).map_err(|_| {
                DataFusionError::Execution(format!("count {} overflows Int64", answer.rows))
            })?;
            let array: ArrayRef = Arc::new(Int64Array::from(vec![rows]));
            Ok(RecordBatch::try_new(schema, vec![array])?)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::once(run),
        )))
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &datafusion::physical_plan::StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }
}
