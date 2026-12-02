//! ADR-4802 task SQ0: the physical plan today's code runs for the distinct-pair
//! statement (Decision 4), pinned before anything is tuned.
//!
//! `plan_shape_is_pinned` plans the statement three ways over one two-shard
//! fixture and asserts, for each, the planned physical plan's operators in
//! pre-order with each operator's output partition count, and the statement's
//! answer. The plan comes from `PinnedQuery::create_physical_plan`, which plans
//! the same logical plan on the same session as `execute`; it is not the handle
//! the stream runs. The three legs:
//!
//! - leg 1, the Flight `DoGet` plan: `plan_pinned_lanes_distributed` with a
//!   distributed scan over two slices (minted by `plan_distributed_slices_for`,
//!   read through the in-process `CoordinatorSliceReader`), the default SQL
//!   partition count (8) and a spill directory configured, as the server's
//!   default `--sql-spill auto` gives;
//! - legs 2 and 3, the HTTP path's first attempt (spill not applied) at SQL
//!   partition counts 2 and 8. No public entry point returns that attempt's
//!   plan handle, so these legs plan through `plan_pinned_lanes` with spill
//!   unset, under which the plan-time and first-attempt spill choices are the
//!   same, and assert that `SqlExecutor::explain` (which renders the first
//!   attempt's physical plan) prints the identical plan.
//!
//! Each leg rebuilds the session options with `session_config` for its own
//! configuration and spill decision (the query's session is private to
//! `PinnedQuery`) and asserts `subset_repartition_threshold` is DataFusion's
//! default of 4. Nothing in this repository sets it today, so that check fails
//! when `session_config` starts to set it or when a DataFusion upgrade moves
//! the default.

#![cfg(feature = "flight-sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use crate::util;

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, TimestampNanosecondArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use futures::StreamExt;
use ravel_catalog::{Catalog, CatalogConfig, Snapshot};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::distrib::partition::DistribThresholds;
use ravel_query::{LogSegmentFetcher, PhaseAccounting, SegmentFetcher};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_sql::distributed::CoordinatorSliceReader;
use ravel_sql::{
    DistributedFlightConfig, FlightTicket, ParquetPlan, PinnedPlanInputs, PinnedQuery, SegmentPin,
    SpillConfig, SpillDecision, SqlConfig, SqlExecutor, StaticWorkerEndpoints, TargetSignal,
    WorkerSliceClient, session_config,
};
use ravel_types::accounting::QueryAccounting;
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};
use uuid::Uuid;

use util::{NOW_NS, request};

const NS_PER_SEC: i64 = 1_000_000_000;
/// 01:00:00 on 1970-01-01, the statement's `START`.
const START_NS: i64 = 3_600 * NS_PER_SEC;
const MINUTE_NS: i64 = 60 * NS_PER_SEC;

/// Decision 4's statement over the fixture's three whole minutes.
const SQL: &str = "SELECT minute, COUNT(*) FROM (SELECT DISTINCT \
     date_bin(INTERVAL '60 seconds', ts, TIMESTAMP '1970-01-01 00:00:00') AS minute, \
     label(labels, 'method') AS a, label(labels, 'status') AS b FROM samples \
     WHERE label(labels, '__name__') = 'metricsbench_requests_total' \
     AND label(labels, 'job') = 'metricsbench-api' \
     AND ts >= TIMESTAMP '1970-01-01 01:00:00' AND ts < TIMESTAMP '1970-01-01 01:03:00') AS seen \
     GROUP BY minute ORDER BY minute";

/// The answer: minute 0 holds GET/200 and POST/200; minute 1 GET/200 and
/// GET/500; minute 2 GET/200, POST/200 and POST/500.
const ANSWER: [(i64, i64); 3] = [
    (START_NS, 2),
    (START_NS + MINUTE_NS, 2),
    (START_NS + 2 * MINUTE_NS, 3),
];

fn tenant() -> TenantId {
    util::tenant_id("adr-4802-distinct-pairs")
}

fn labels(job: &str, method: &str, status: &str) -> LabelSet {
    LabelSet::new(
        [
            ("__name__", "metricsbench_requests_total"),
            ("job", job),
            ("method", method),
            ("status", status),
        ]
        .into_iter()
        .map(|(name, value)| Label {
            name: name.to_string(),
            value: value.to_string(),
        })
        .collect(),
    )
    .expect("valid labels")
}

/// `(seconds after START, value)` samples, written as nanosecond timestamps.
fn at(points: &[(i64, f64)]) -> Vec<Sample> {
    points
        .iter()
        .map(|(s, value)| Sample {
            ts_ns: START_NS + s * NS_PER_SEC,
            value: *value,
        })
        .collect()
}

/// Write one real RSEG segment holding `series` on `shard` and publish its
/// commit record, so a `shard_count`-aware catalog resolves it.
async fn publish(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    shard: u32,
    created_unix_ns: i64,
    series: Vec<(LabelSet, Vec<Sample>)>,
) {
    let tenant_hash = tenant.hash();
    let inputs = series
        .into_iter()
        .map(|(labels, samples)| SeriesInput {
            series_id: SeriesId::compute(tenant, "metricsbench_requests_total", &labels)
                .expect("series id"),
            labels,
            samples,
        })
        .collect();
    let writer_id = Uuid::from_u128(9_000 + u128::from(shard));
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: u64::from(shard) + 1,
    };
    let bounds = IngestBounds {
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
    };
    let written = SegmentWriter::write(inputs, identity, bounds).expect("write segment");
    let new_record = NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch: 1,
        writer_seq: u64::from(shard) + 1,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket: 0,
    };
    let rec = record::build(new_record).expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// Shard 0 holds the GET series and the other job's series; shard 1 holds the
/// POST series and a second copy of GET/200's sample at 00:10 (a cross-shard
/// duplicate; it adds no distinct pair, so the asserted answer cannot see
/// whether the dedup ran). GET/200 and POST/200 also have a sample at 03:30, outside the
/// window.
async fn fixture_store() -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let t = tenant();
    let api = "metricsbench-api";
    publish(
        store.as_ref(),
        &t,
        0,
        10,
        vec![
            (
                labels(api, "GET", "200"),
                at(&[(10, 1.0), (40, 2.0), (70, 3.0), (130, 4.0), (210, 5.0)]),
            ),
            (labels(api, "GET", "500"), at(&[(80, 1.0), (100, 1.0)])),
            (
                labels("metricsbench-other", "PUT", "404"),
                at(&[(10, 1.0), (70, 1.0), (130, 1.0)]),
            ),
        ],
    )
    .await;
    publish(
        store.as_ref(),
        &t,
        1,
        20,
        vec![
            (labels(api, "GET", "200"), at(&[(10, 9.0)])),
            (
                labels(api, "POST", "200"),
                at(&[(20, 1.0), (140, 1.0), (210, 1.0)]),
            ),
            (labels(api, "POST", "500"), at(&[(150, 1.0), (170, 1.0)])),
        ],
    )
    .await;
    store
}

fn executor(store: &Arc<dyn ObjectStoreBackend>, config: SqlConfig) -> SqlExecutor {
    let catalog_config = CatalogConfig {
        shard_count: 2,
        ..CatalogConfig::default()
    };
    let catalog = Arc::new(Catalog::new(Arc::clone(store), catalog_config).expect("catalog"));
    SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(store)),
        LogSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(store)),
        config,
        1 << 30,
    )
}

fn partitions(count: usize) -> SqlConfig {
    let mut config = SqlConfig::default();
    config.engine.sql_partition_count = Some(count);
    config
}

fn inputs() -> PinnedPlanInputs {
    PinnedPlanInputs {
        declared: Vec::new(),
        parquet: ParquetPlan::Pinned(Vec::new()),
        budgets: None,
    }
}

/// The planned physical plan's operators in pre-order, each with its output partition
/// count. Names only: an operator's expressions hold the statement's literals.
fn operators(plan: &Arc<dyn ExecutionPlan>) -> Vec<(String, usize)> {
    fn walk(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<(String, usize)>) {
        out.push((
            plan.name().to_string(),
            plan.properties().output_partitioning().partition_count(),
        ));
        for child in plan.children() {
            walk(child, out);
        }
    }
    let mut out = Vec::new();
    walk(plan, &mut out);
    out
}

fn owned(expected: &[(&str, usize)]) -> Vec<(String, usize)> {
    expected
        .iter()
        .map(|(name, count)| ((*name).to_string(), *count))
        .collect()
}

fn answer(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let minute = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("minute is a nanosecond timestamp");
        let count = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count is i64");
        for row in 0..batch.num_rows() {
            rows.push((minute.value(row), count.value(row)));
        }
    }
    rows
}

/// Plan once for the shape, then run the same planned query for its answer.
async fn plan_and_run(planned: PinnedQuery) -> (Arc<dyn ExecutionPlan>, Vec<(i64, i64)>) {
    let plan = planned.create_physical_plan().await.expect("physical plan");
    let mut stream = planned.execute().await.expect("stream starts");
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch.expect("batch"));
    }
    (plan, answer(&batches))
}

fn assert_subset_repartition_threshold(config: &SqlConfig, spill: SpillDecision<'_>, leg: &str) {
    for exact in [false, true] {
        let session = session_config(config, exact, spill);
        assert_eq!(
            session.options().optimizer.subset_repartition_threshold,
            4,
            "{leg}: DataFusion's default"
        );
    }
}

/// Leg 1's plan. It holds no exchange, as a spill-enabled session plans
/// (ADR-0954): both aggregates run in one partition, and the only operator
/// with more than one partition is the distributed scan, one per slice. The
/// `FilterExec` above the dedup is the filter T7 and T9 read. Read off the plan
/// display and not asserted here: both aggregates run in mode `Single`, and the
/// `ProjectionExec` under the inner `AggregateExec` evaluates `label()` for the
/// DISTINCT keys (T8).
const FLIGHT_PLAN: [(&str, usize); 12] = [
    ("ProjectionExec", 1),
    ("SortExec", 1),
    ("CompactSlicesExec", 1),
    ("AggregateExec", 1),
    ("ProjectionExec", 1),
    ("AggregateExec", 1),
    ("ProjectionExec", 1),
    ("FilterExec", 1),
    ("ProjectionExec", 1),
    ("RsegDedupExec", 1),
    ("SortPreservingMergeExec", 1),
    ("DistributedScanExec", 2),
];

/// Legs 2 and 3's plan at `n` partitions. A round-robin exchange fans the
/// dedup's one partition out to `n`; both final aggregates sit on hash
/// exchanges widened to the first-attempt floor of 16 (issue #4014).
fn in_process_plan(n: usize) -> Vec<(String, usize)> {
    owned(&[
        ("SortExec", 1),
        ("CoalescePartitionsExec", 1),
        ("ProjectionExec", 16),
        ("CompactSlicesExec", 16),
        ("AggregateExec", 16),
        ("RepartitionExec", 16),
        ("AggregateExec", 16),
        ("ProjectionExec", 16),
        ("AggregateExec", 16),
        ("RepartitionExec", 16),
        ("AggregateExec", n),
        ("ProjectionExec", n),
        ("FilterExec", n),
        ("RepartitionExec", n),
        ("ProjectionExec", 1),
        ("RsegDedupExec", 1),
        ("SortPreservingMergeExec", 1),
        ("RsegScanExec", 2),
    ])
}

#[tokio::test]
async fn plan_shape_is_pinned() {
    let store = fixture_store().await;
    let t = tenant();

    // Leg 1: the Flight DoGet plan.
    let scratch = tempfile::tempdir().expect("spill root");
    let config = SqlConfig {
        spill: Some(SpillConfig {
            dir: scratch.path().to_path_buf(),
            max_bytes: 512 * 1024 * 1024,
            merge_fan_in: ravel_sql::DEFAULT_SPILL_MERGE_FAN_IN,
        }),
        ..SqlConfig::default()
    };
    assert_eq!(config.engine.sql_partition_count(), 8, "the default count");
    let flight = executor(&store, config.clone());
    let (snapshot, _) = flight
        .resolve_snapshot(t.hash(), &request(SQL), &QueryAccounting::new())
        .await
        .expect("resolve");
    assert_eq!(snapshot.segments.len(), 2, "one segment per shard");
    let slices = flight
        .plan_distributed_slices_for(&snapshot, SQL, &two_workers(), &template(&t, &snapshot))
        .expect("the two-shard snapshot distributes");
    assert_eq!(slices.len(), 2, "one slice per shard");
    let reader: Arc<dyn WorkerSliceClient> = Arc::new(CoordinatorSliceReader::new(
        t.hash(),
        SegmentFetcher::new(Arc::clone(&store)),
        config.clone(),
        PhaseAccounting::new(),
    ));
    let planned = flight
        .plan_pinned_lanes_distributed(
            t.hash(),
            vec![(TargetSignal::Metrics, snapshot)],
            SQL,
            &QueryAccounting::new(),
            Some((slices, reader)),
            inputs(),
        )
        .await
        .expect("plan");
    let (plan, rows) = plan_and_run(planned).await;
    assert_eq!(
        operators(&plan),
        owned(&FLIGHT_PLAN),
        "leg 1:\n{}",
        displayable(plan.as_ref()).indent(true)
    );
    assert_eq!(rows, ANSWER, "leg 1 answer");
    assert_subset_repartition_threshold(
        &config,
        SpillDecision::Enabled {
            dir: scratch.path(),
            max_bytes: 512 * 1024 * 1024,
        },
        "leg 1",
    );

    // Legs 2 and 3: the HTTP path's first attempt.
    for count in [2, 8] {
        let config = partitions(count);
        let http = executor(&store, config.clone());
        let (snapshot, _) = http
            .resolve_snapshot(t.hash(), &request(SQL), &QueryAccounting::new())
            .await
            .expect("resolve");
        let planned = http
            .plan_pinned_lanes(
                t.hash(),
                vec![(TargetSignal::Metrics, snapshot)],
                SQL,
                &QueryAccounting::new(),
                inputs(),
            )
            .await
            .expect("plan");
        let (plan, rows) = plan_and_run(planned).await;
        let text = displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(
            operators(&plan),
            in_process_plan(count),
            "{count} partitions:\n{text}"
        );
        let explained = http
            .explain(t.hash(), &request(SQL))
            .await
            .expect("explain")
            .plan_text;
        assert_eq!(explained, text, "{count} partitions: explain's plan");
        assert_eq!(rows, ANSWER, "{count} partitions: answer");
        let outcome = http
            .execute(t.hash(), &request(SQL))
            .await
            .expect("execute");
        assert_eq!(
            answer(outcome.output.batches()),
            ANSWER,
            "{count} partitions: the HTTP path's answer"
        );
        assert_subset_repartition_threshold(
            &config,
            SpillDecision::Disabled,
            &format!("{count} partitions"),
        );
    }
}

/// Two worker locations and a gate the two-segment snapshot clears, as the
/// distributed Flight tests configure it.
fn two_workers() -> DistributedFlightConfig {
    DistributedFlightConfig {
        workers: Arc::new(StaticWorkerEndpoints::new([
            "grpc://worker-a".to_string(),
            "grpc://worker-b".to_string(),
        ])),
        thresholds: DistribThresholds {
            min_store_bytes: 0,
            min_segments: 2,
            max_parallel_slices: 8,
        },
        shared_ticket_key: None,
    }
}

/// The coordinator's whole-set ticket for `snapshot`, which the slice tickets
/// are stamped from.
fn template(tenant: &TenantId, snapshot: &Snapshot) -> FlightTicket {
    FlightTicket {
        tenant: tenant.hash(),
        statement: SQL.to_string(),
        segments: snapshot
            .segments
            .iter()
            .map(SegmentPin::from_segment_ref)
            .collect(),
        min_commit_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline_ns: NOW_NS + 30 * NS_PER_SEC,
        slice_index: 0,
        slice_count: 1,
        pending_erasure: Vec::new(),
        declared_columns: Vec::new(),
        parquet_tables: Vec::new(),
        budgets: None,
        signal_groups: Vec::new(),
    }
}
