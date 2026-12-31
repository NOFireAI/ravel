//! `ExemplarsScanExec`: the leaf that reads the `exemplars` table's rows out
//! of a pinned metrics snapshot through [`ravel_query::exemplar_read`].
//!
//! The scan has one output partition. During ADR-0018's overlap window a
//! snapshot can hold an L1 part and its inputs, and an exemplar has no dedup
//! priority, so copies are collapsed on the full stored identity, which needs
//! every segment's records to meet in one place. Segments are fetched
//! concurrently and consumed in snapshot order, so the copy that is kept and
//! the row order do not depend on which GET finishes first.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, FixedSizeBinaryBuilder, Float64Array, RecordBatch, TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::DataFusionError;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::Result as DFResult;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::stream::{self, BoxStream, StreamExt};
use ravel_catalog::SegmentRef;
use ravel_query::exemplar_read::{
    ExemplarDedupKey, ExemplarReader, ExemplarSelection, SegmentExemplars, exemplar_dedup_key,
};
use ravel_segment::ExemplarRecord;
use ravel_types::accounting::QueryAccounting;
use ravel_types::{SeriesId, TenantHash};

use crate::error::SqlError;
use crate::exemplars_schema::{SPAN_ID_WIDTH, TRACE_ID_WIDTH, exemplars_schema};
use crate::labels::{build_labels_dict, build_map_dict};
use crate::scan_budget::ScanBudget;
use crate::schema::SERIES_ID_WIDTH;

/// Rows in one output batch at most.
const BATCH_ROWS: usize = 8192;

/// The result-size ceilings a scan enforces, from the engine config.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExemplarLimits {
    pub(crate) max_series: usize,
    /// Rows, counted after deduplication.
    pub(crate) max_samples: usize,
}

/// Scan of every exemplar `selection` keeps, over `segments`.
pub struct ExemplarsScanExec {
    tenant_hash: TenantHash,
    reader: ExemplarReader,
    segments: Arc<Vec<SegmentRef>>,
    selection: Arc<ExemplarSelection>,
    /// Segments read at once.
    concurrency: usize,
    limits: ExemplarLimits,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    accounting: QueryAccounting,
    budget: ScanBudget,
    metrics: ExecutionPlanMetricsSet,
}

impl ExemplarsScanExec {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        tenant_hash: TenantHash,
        reader: ExemplarReader,
        segments: Vec<SegmentRef>,
        selection: ExemplarSelection,
        concurrency: usize,
        limits: ExemplarLimits,
        accounting: QueryAccounting,
        budget: ScanBudget,
    ) -> Self {
        let schema = exemplars_schema();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        ExemplarsScanExec {
            tenant_hash,
            reader,
            segments: Arc::new(segments),
            selection: Arc::new(selection),
            concurrency: concurrency.max(1),
            limits,
            schema,
            properties,
            accounting,
            budget,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl fmt::Debug for ExemplarsScanExec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "ExemplarsScanExec {{ segments: {} }}",
            self.segments.len()
        )
    }
}

impl DisplayAs for ExemplarsScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "ExemplarsScanExec: segments={}, matchers={}",
            self.segments.len(),
            self.selection
                .matcher_sets
                .iter()
                .map(Vec::len)
                .sum::<usize>()
        )
    }
}

impl ExecutionPlan for ExemplarsScanExec {
    fn name(&self) -> &str {
        "ExemplarsScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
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
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "ExemplarsScanExec has one partition, asked for {partition}"
            )));
        }
        let pool = Arc::clone(context.memory_pool());
        let seen_reservation = MemoryConsumer::new("ExemplarsScanExec[seen]").register(&pool);
        let tenant_hash = self.tenant_hash;
        let reader = self.reader.clone();
        let selection = Arc::clone(&self.selection);
        let accounting = self.accounting.clone();
        let budget = self.budget.clone();
        let segments = self.segments.as_ref().clone();
        let reads = stream::iter(segments)
            .map(move |seg| {
                read_segment(
                    reader.clone(),
                    tenant_hash,
                    seg,
                    Arc::clone(&selection),
                    accounting.clone(),
                    budget.clone(),
                    Arc::clone(&pool),
                )
            })
            .buffered(self.concurrency)
            .boxed();

        let rows = MetricBuilder::new(&self.metrics).output_rows(partition);
        let state = ScanState {
            reads,
            pending: VecDeque::new(),
            series: HashSet::new(),
            seen: HashSet::new(),
            seen_reservation,
            limits: self.limits,
            schema: Arc::clone(&self.schema),
        };
        let batches = stream::try_unfold(state, move |mut state| {
            let rows = rows.clone();
            async move {
                let batch = state.next_batch().await?;
                Ok(batch.map(|batch| {
                    rows.add(batch.num_rows());
                    (batch, state)
                }))
            }
        });
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        ));
        Ok(Box::pin(crate::compute_time::TimedStream::new(
            stream,
            MetricBuilder::new(&self.metrics).elapsed_compute(partition),
            crate::compute_time::compute_clock(),
        )))
    }
}

/// One segment's records with the reservation that charges them.
struct ChargedSegment {
    read: SegmentExemplars,
    reservation: MemoryReservation,
}

async fn read_segment(
    reader: ExemplarReader,
    tenant_hash: TenantHash,
    seg: SegmentRef,
    selection: Arc<ExemplarSelection>,
    accounting: QueryAccounting,
    budget: ScanBudget,
    pool: Arc<dyn MemoryPool>,
) -> DFResult<ChargedSegment> {
    let read = reader
        .read_segment(tenant_hash, &seg, &selection, &accounting)
        .await
        .map_err(SqlError::from)?;
    // The read decodes too, so the check lands before the next fetch starts.
    budget.check()?;
    let reservation = MemoryConsumer::new("ExemplarsScanExec[segment]").register(&pool);
    reservation.try_grow(segment_bytes(&read))?;
    Ok(ChargedSegment { read, reservation })
}

/// Heap bytes of an exemplar's attribute list.
fn attrs_bytes(record: &ExemplarRecord) -> usize {
    record.attrs.iter().fold(0, |sum, (name, value)| {
        sum + std::mem::size_of::<(String, String)>() + name.len() + value.len()
    })
}

fn segment_bytes(read: &SegmentExemplars) -> usize {
    let records: usize = read
        .records
        .iter()
        .map(|(_, record)| std::mem::size_of::<(usize, ExemplarRecord)>() + attrs_bytes(record))
        .sum();
    let series: usize = read
        .series
        .iter()
        .flat_map(|(_, labels)| labels.iter())
        .map(|label| {
            std::mem::size_of::<ravel_types::Label>() + label.name.len() + label.value.len()
        })
        .sum();
    records + series
}

struct ScanState {
    reads: BoxStream<'static, DFResult<ChargedSegment>>,
    /// Batches built and not emitted yet, each with the charge for its own
    /// bytes. Taking a batch out drops its charge.
    pending: VecDeque<(RecordBatch, MemoryReservation)>,
    series: HashSet<SeriesId>,
    seen: HashSet<ExemplarDedupKey>,
    seen_reservation: MemoryReservation,
    limits: ExemplarLimits,
    schema: SchemaRef,
}

impl ScanState {
    async fn next_batch(&mut self) -> DFResult<Option<RecordBatch>> {
        loop {
            if let Some((batch, _charge)) = self.pending.pop_front() {
                return Ok(Some(batch));
            }
            match self.reads.next().await {
                None => return Ok(None),
                Some(segment) => self.admit(segment?)?,
            }
        }
    }

    /// Drops the records an earlier segment already returned, enforces the
    /// result ceilings, and queues what is left as batches.
    fn admit(&mut self, segment: ChargedSegment) -> DFResult<()> {
        let ChargedSegment {
            mut read,
            reservation,
        } = segment;
        for (series_id, _) in &read.series {
            if !self.series.contains(series_id) {
                if self.series.len() >= self.limits.max_series {
                    return Err(SqlError::TooManySeries {
                        count: self.series.len() + 1,
                        max: self.limits.max_series,
                    }
                    .into());
                }
                self.series.insert(*series_id);
            }
        }
        let mut kept = Vec::with_capacity(read.records.len());
        for (slot, record) in std::mem::take(&mut read.records) {
            let Some((series_id, _)) = read.series.get(slot) else {
                return Err(SqlError::Internal(
                    "an exemplar names no series it was read with".into(),
                )
                .into());
            };
            let key = exemplar_dedup_key(*series_id, &record);
            if self.seen.contains(&key) {
                continue;
            }
            if self.seen.len() >= self.limits.max_samples {
                return Err(SqlError::TooManySamples {
                    count: self.seen.len() + 1,
                    max: self.limits.max_samples,
                }
                .into());
            }
            self.seen_reservation
                .try_grow(std::mem::size_of::<ExemplarDedupKey>() + attrs_bytes(&record))?;
            self.seen.insert(key);
            kept.push((slot, record));
        }
        for rows in kept.chunks(BATCH_ROWS) {
            let batch = build_batch(&read, rows, Arc::clone(&self.schema))?;
            let charge = reservation.new_empty();
            charge.try_grow(batch.get_array_memory_size())?;
            self.pending.push_back((batch, charge));
        }
        Ok(())
    }
}

/// The exemplar's own labels as the endpoint renders them: a repeated name
/// keeps its last value, and an attribute named `trace_id` or `span_id` is
/// dropped so it cannot be read for the real id.
fn exemplar_labels(record: &ExemplarRecord) -> BTreeMap<&str, &str> {
    record
        .attrs
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .filter(|(name, _)| !matches!(*name, "trace_id" | "span_id"))
        .collect()
}

/// Appends `id`, or NULL for the all-zero id: W3C Trace Context reserves it
/// as invalid and the stored form uses it for an absent id.
fn append_id(builder: &mut FixedSizeBinaryBuilder, id: &[u8]) -> DFResult<()> {
    if id.iter().all(|byte| *byte == 0) {
        builder.append_null();
        return Ok(());
    }
    builder.append_value(id).map_err(DataFusionError::from)
}

fn dictionary_key(index: usize) -> DFResult<i32> {
    i32::try_from(index)
        .map_err(|_| SqlError::Internal("exemplar dictionary key overflow".into()).into())
}

fn build_batch(
    read: &SegmentExemplars,
    rows: &[(usize, ExemplarRecord)],
    schema: SchemaRef,
) -> DFResult<RecordBatch> {
    let mut series_id = FixedSizeBinaryBuilder::with_capacity(rows.len(), SERIES_ID_WIDTH);
    let mut trace_id = FixedSizeBinaryBuilder::with_capacity(rows.len(), TRACE_ID_WIDTH);
    let mut span_id = FixedSizeBinaryBuilder::with_capacity(rows.len(), SPAN_ID_WIDTH);

    let mut label_sets = Vec::new();
    let mut label_slots: HashMap<usize, i32> = HashMap::new();
    let mut label_keys = Vec::with_capacity(rows.len());
    let mut attr_sets: Vec<BTreeMap<&str, &str>> = Vec::new();
    let mut attr_slots: HashMap<BTreeMap<&str, &str>, i32> = HashMap::new();
    let mut attr_keys = Vec::with_capacity(rows.len());

    for (slot, record) in rows {
        let Some((id, labels)) = read.series.get(*slot) else {
            return Err(
                SqlError::Internal("an exemplar names no series it was read with".into()).into(),
            );
        };
        series_id
            .append_value(id.0)
            .map_err(DataFusionError::from)?;
        append_id(&mut trace_id, &record.trace_id)?;
        append_id(&mut span_id, &record.span_id)?;

        let key = match label_slots.get(slot) {
            Some(key) => *key,
            None => {
                let key = dictionary_key(label_sets.len())?;
                label_sets.push(labels.clone());
                label_slots.insert(*slot, key);
                key
            }
        };
        label_keys.push(key);

        let attrs = exemplar_labels(record);
        let key = match attr_slots.get(&attrs) {
            Some(key) => *key,
            None => {
                let key = dictionary_key(attr_sets.len())?;
                attr_sets.push(attrs.clone());
                attr_slots.insert(attrs, key);
                key
            }
        };
        attr_keys.push(key);
    }

    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampNanosecondArray::from_iter_values(
            rows.iter().map(|(_, record)| record.ts_ns),
        )),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|(_, record)| record.value),
        )),
        Arc::new(series_id.finish()),
        build_labels_dict(&label_sets, &label_keys)?,
        Arc::new(trace_id.finish()),
        Arc::new(span_id.finish()),
        build_map_dict(
            attr_sets
                .iter()
                .map(|set| set.iter().map(|(name, value)| (*name, *value))),
            &attr_keys,
        )?,
    ];
    RecordBatch::try_new(schema, columns).map_err(DataFusionError::from)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use super::*;
    use datafusion::execution::memory_pool::UnboundedMemoryPool;
    use ravel_types::LabelSet;

    /// Every batch a segment leaves in the queue stays charged to the pool, and
    /// its charge goes when it is emitted. What is left then is the key set.
    ///
    /// FLIP: dropping the segment's charge when `admit` returns, with none per
    /// batch, leaves the pool at the key set's bytes while three batches wait.
    #[tokio::test]
    async fn queued_batches_stay_charged_until_each_is_emitted() {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let read = SegmentExemplars {
            series: vec![(SeriesId([1; 16]), LabelSet::new(Vec::new()).expect("empty"))],
            records: (0..2 * BATCH_ROWS as i64 + 1)
                .map(|ts_ns| {
                    let record = ExemplarRecord {
                        series_index: 0,
                        ts_ns,
                        value: 1.0,
                        trace_id: [2; 16],
                        span_id: [3; 8],
                        attrs: Vec::new(),
                    };
                    (0, record)
                })
                .collect(),
        };
        let reservation = MemoryConsumer::new("segment").register(&pool);
        reservation
            .try_grow(segment_bytes(&read))
            .expect("unbounded");
        let mut state = ScanState {
            reads: stream::empty().boxed(),
            pending: VecDeque::new(),
            series: HashSet::new(),
            seen: HashSet::new(),
            seen_reservation: MemoryConsumer::new("seen").register(&pool),
            limits: ExemplarLimits {
                max_series: 1,
                max_samples: usize::MAX,
            },
            schema: exemplars_schema(),
        };
        state
            .admit(ChargedSegment { read, reservation })
            .expect("admit");

        let mut queued: Vec<usize> = state
            .pending
            .iter()
            .map(|(batch, _)| batch.get_array_memory_size())
            .collect();
        assert_eq!(queued.len(), 3);
        let keys = state.seen_reservation.size();
        while !queued.is_empty() {
            assert_eq!(pool.reserved(), keys + queued.iter().sum::<usize>());
            let batch = state.next_batch().await.expect("a batch").expect("queued");
            assert_eq!(batch.get_array_memory_size(), queued.remove(0));
        }
        assert_eq!(pool.reserved(), keys);
        assert!(state.next_batch().await.expect("the end").is_none());
    }
}
