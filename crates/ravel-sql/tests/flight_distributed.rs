//! SQL-lane distributed read fan-out acceptance tests (ADR-0071).
//!
//! These prove the deliverables end to end. Nothing in the shipping binary
//! reaches the distributed scan or the slice-fragment `do_get` path until the
//! coordinator wiring lands; the callers here are the acceptance
//! tests themselves. Two of them stand in for that future coordinator: the
//! `InProcessWorker` calls the worker fragment directly, and the `WireWorker`
//! redeems slice tickets through the real `RavelFlightSqlService::do_get`, so
//! the coordinator and worker halves are proven to compose over the actual
//! Flight wire, not just in the abstract.
//!
//! - `single_client_endpoint_even_when_distributed`: an external Flight SQL
//!   client ALWAYS receives exactly ONE endpoint from `GetFlightInfo`, even
//!   over a snapshot that genuinely partitions into more than one slice. Slice
//!   fan-out is the internal coordinator-to-worker contract, never a
//!   client-facing partition set (ADR-0071).
//! - `multi_endpoint_tickets_partition_pinned_snapshot`: the internal
//!   coordinator plan (`plan_distributed_slices`) emits one slice per
//!   shard-major group, every pinned segment lands in exactly one slice ticket
//!   with no duplicates, and an old-version (v3) envelope is rejected typed.
//! - `distributed_scan_equals_local_scan` / `distributed_scan_over_wire_equals_local`:
//!   the distributed scan (over the in-process worker, then over the real
//!   Flight wire) is bit-for-bit identical (f64 as raw bits) to the local
//!   single-endpoint scan of the same pinned snapshot, including a
//!   `(series_id, ts)` that appears in two shards' slices (the cross-slice
//!   dedup path).
//! - `distributed_aggregate_equals_local`: `sum`/`count` over the distributed
//!   provider equal the local aggregate, and equal the deduped values (not the
//!   inflated un-deduped ones), proving the coordinator's cross-slice dedup
//!   runs before aggregation.
//! - `fragment_do_get_serves_internal_schema`: a slice ticket redeemed through
//!   the real service `do_get` serves the internal, provenance-carrying schema
//!   (8 columns), the flip-side of the whole-set ticket that serves the public
//!   4-column statement result.
//! - `distributed_scan_folds_bytes_into_coordinator_accounting`: the
//!   coordinator folds every worker-returned batch's bytes into its own
//!   `QueryAccounting`, and a tight `max_bytes_scanned` surfaces as a typed
//!   scanned-too-many-bytes error through `collect`.
//! - `distributed_plan_shape_is_dedup_over_merge_over_scan`: the coordinator
//!   plan is `RsegDedupExec -> SortPreservingMergeExec -> DistributedScanExec`,
//!   single-partitioned at the top with no repartition, so aggregation stays
//!   single-partition and the `session.rs` determinism ban is untouched.
//! - `limit_hint_returns_exactly_limit_rows_over_multiple_slices`: a limited
//!   distributed scan returns exactly the limit's rows, equal to the first
//!   `limit` rows of the local scan.
//! - `worker_do_get_carries_no_authorization_and_resolves_ticket_tenant`
//!   (ADR-1689): the production client's slice `DoGet` reaches a real worker
//!   listener with no authorization metadata, is served without `FlightAuth`,
//!   and executes under the ticket's tenant.
//! - `worker_do_get_refuses_bad_expired_wrong_surface_and_missing_slice_tickets`:
//!   each refusal carries its typed reason and moves exactly its own counter
//!   by one.
//! - `slice_only_listener_refuses_client_methods`: the dedicated fragment
//!   listener refuses every client method with `permission_denied`, even
//!   under a credential that resolves.
//! - `client_key_ticket_claiming_a_slice_is_wrong_surface`: a client-key
//!   ticket claiming a slice is refused typed after the credential resolves.
//! - `slice_only_listener_refuses_a_non_sql_ticket_as_missing`: a `DoGet`
//!   whose ticket is no Flight SQL command is a missing capability on the
//!   fragment listener.
//! - `explicit_ticket_keys_win_over_shared_key_in_either_order`: keys from
//!   `with_ticket_keys` survive `with_distributed_scan` in both call orders.
//!
//! prove-the-test (distributed_scan_equals_local_scan): removing the
//! `RsegDedupExec` from `distributed_samples_plan` (feeding the merge output
//! straight through) makes this test fail. Verified by flipping that one line:
//! `reduce_batches` then panics on its public-schema assertion, because the
//! un-deduped merge emits the internal, provenance-carrying schema (and, had
//! it reached the row loop, the `(cpu, ts=100)` sample shared by both shards'
//! slices would have surfaced twice, tripping the duplicate-(series, ts)
//! assertion). Restoring the dedup makes it pass. Both failure modes exist only
//! because the two shards genuinely share that `(series_id, ts)`, which is what
//! makes the cross-slice equality non-vacuous.

#![cfg(feature = "flight-sql")]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::too_many_arguments)]

use crate::util;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    CommandGetCatalogs, CommandStatementQuery, ProstMessageExt, TicketStatementQuery,
};
use arrow_flight::{FlightDescriptor, Ticket};
use datafusion::arrow::array::{
    Array, FixedSizeBinaryArray, Float64Array, Int64Array, TimestampNanosecondArray,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{collect, displayable, execute_stream};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use prost::Message;
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, SegmentRef, Snapshot};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::distrib::partition::{DistribThresholds, partition_snapshot};
use ravel_query::{
    ByteLimit, EngineConfig, LogSegmentFetcher, PhaseAccounting, QueryAdmissionController,
    QueryConcurrencyLimit, SegmentFetcher,
};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_sql::distributed::{
    CoordinatorSliceReader, SliceFallback, SliceFallbackCounters, SliceFigures,
};
use ravel_sql::{
    DistributedFlightConfig, DistributedScanExec, FlightAuth, FlightClock, FlightListenerRole,
    FlightSqlConfig, FlightTicket, FlightTicketError, FlightWorkerSliceClient, ParquetPlan,
    PinnedPlanInputs, RavelFlightSqlService, RavelTableProvider, SegmentPin, SliceReject,
    SqlConfig, SqlExecutor, SqlTicketKeys, StaticWorkerEndpoints, TicketSurface, WorkerSlice,
    WorkerSliceClient, distributed_samples_plan, internal_schema, plan_distributed_slices,
};
use ravel_types::accounting::{
    CostEstimate, NoopQueryCostRecorder, QueryAccounting, QueryAccountingSnapshot,
    QueryCostRecorder, QueryWorkloadClass,
};
use ravel_types::{Label, LabelSet, Sample, SeriesId, TenantHash, TenantId};
use tokio::sync::Notify;
use tonic::metadata::{KeyRef, MetadataMap};
use tonic::{Request, Status};
use uuid::Uuid;

use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_types::Signal;

use util::flight_harness::{TOKEN_KEY, TestAuth, TestClock, insert, window_metadata};
use util::{NOW_NS, request};

/// The raw tenant hash the exec-level tests fetch under. Independent of the
/// `TenantId` used to compute series ids (see `series_id_for`); the `MemoryStore`
/// fetcher reads by object key, so the two need not agree, matching the
/// tests/pipeline.rs convention.
const TENANT: TenantHash = TenantHash([7u8; 16]);

// ---------------------------------------------------------------------------
// Hand-built multi-shard fixture (exec-level tests: equality, plan, limit)
// ---------------------------------------------------------------------------

fn labels_for(metric: &str) -> LabelSet {
    LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: metric.to_string(),
    }])
    .expect("valid labels")
}

fn series_id_for(metric: &str) -> [u8; 16] {
    let tenant = TenantId::new("t".to_string());
    SeriesId::compute(&tenant, metric, &labels_for(metric))
        .expect("series id")
        .0
}

/// One series in a segment: metric name plus (ts, value) samples.
struct SeriesSpec {
    metric: &'static str,
    samples: Vec<(i64, f64)>,
}

/// Write one real RSEG segment onto `store` and return its `SegmentRef` with
/// the given `shard`, so a hand-built snapshot spans more than one shard.
async fn write_segment(
    store: &dyn ObjectStoreBackend,
    key: &str,
    shard: u32,
    writer_id: Uuid,
    created_unix_ns: i64,
    writer_epoch: u64,
    writer_seq: u64,
    series: &[SeriesSpec],
) -> SegmentRef {
    let inputs: Vec<SeriesInput> = series
        .iter()
        .filter(|s| !s.samples.is_empty())
        .map(|s| SeriesInput {
            series_id: SeriesId(series_id_for(s.metric)),
            labels: labels_for(s.metric),
            samples: s
                .samples
                .iter()
                .map(|(ts_ns, value)| Sample {
                    ts_ns: *ts_ns,
                    value: *value,
                })
                .collect(),
        })
        .collect();

    let identity = SegmentIdentity {
        tenant_hash: TENANT.0,
        shard,
        writer_id: writer_id.to_string(),
        writer_epoch,
        writer_seq,
    };
    let bounds = IngestBounds {
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
    };
    let written = SegmentWriter::write(inputs, identity, bounds).expect("write segment");
    store
        .put(key, written.bytes.clone(), PutOptions::default())
        .await
        .expect("put segment");

    SegmentRef {
        data_object_key: key.to_string(),
        object_size: written.bytes.len() as u64,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        ingest_hour_bucket: 0,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        shard,
        content_hash: written.summary.blake3,
        writer_id,
        writer_epoch,
        writer_seq,
        created_unix_ns,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_segment::SUPPORTED_VERSIONS.newest()),
        declared_column_stats: Default::default(),
    }
}

/// A two-shard snapshot where `(cpu, ts=100)` appears in BOTH shards with
/// distinct provenance, so the winner is only decidable at the coordinator's
/// cross-slice dedup. Shard 1's segment has the greater `created_unix_ns`, so
/// its value (111.0) wins that key.
async fn two_shard_snapshot() -> (Arc<MemoryStore>, Snapshot) {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Vec::new();
    // Shard 0.
    segments.push(
        write_segment(
            store.as_ref(),
            "t/metrics/s0-seg.rseg",
            0,
            Uuid::from_u128(1),
            10,
            1,
            1,
            &[
                SeriesSpec {
                    metric: "cpu",
                    samples: vec![(100, 1.0), (200, 2.0)],
                },
                SeriesSpec {
                    metric: "mem",
                    samples: vec![(150, 7.5)],
                },
            ],
        )
        .await,
    );
    // Shard 1: shares (cpu, ts=100), higher created_unix_ns wins it.
    segments.push(
        write_segment(
            store.as_ref(),
            "t/metrics/s1-seg.rseg",
            1,
            Uuid::from_u128(2),
            20,
            1,
            1,
            &[SeriesSpec {
                metric: "cpu",
                samples: vec![(100, 111.0), (300, 3.0)],
            }],
        )
        .await,
    );
    // Deterministic dedup segment order (created_unix_ns, epoch, seq, shard).
    segments.sort_by_key(|s| (s.created_unix_ns, s.writer_epoch, s.writer_seq, s.shard));
    (
        store,
        Snapshot {
            segments,
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        },
    )
}

/// Build one worker endpoint per shard-major slice of `snapshot`, minting a
/// slice ticket for each. Mirrors what `get_flight_info_statement` produces,
/// but without the service, so the exec-level tests stay focused on the
/// coordinator plan.
fn endpoints_for(snapshot: &Snapshot) -> Vec<WorkerSlice> {
    let slices = partition_snapshot(snapshot, 8);
    let count = slices.len() as u32;
    slices
        .iter()
        .enumerate()
        .map(|(k, slice)| WorkerSlice {
            location: format!("grpc://worker-{k}"),
            ticket: FlightTicket {
                tenant: TENANT,
                statement: String::new(),
                segments: slice
                    .segments
                    .iter()
                    .map(SegmentPin::from_segment_ref)
                    .collect(),
                min_commit_tokens: Vec::new(),
                now_ns: NOW_NS,
                deadline_ns: NOW_NS + 1_000_000_000,
                slice_index: k as u32,
                slice_count: count,
                pending_erasure: Vec::new(),
                declared_columns: Vec::new(),
                parquet_tables: Vec::new(),
                budgets: None,
                signal_groups: Vec::new(),
            },
        })
        .collect()
}

// ---------------------------------------------------------------------------
// The in-process Flight worker
// ---------------------------------------------------------------------------

/// The single caller of the distributed scan today (see the module docs). Given
/// a slice ticket, it rebuilds the slice's snapshot, runs the worker fragment
/// (`RsegScanExec -> SortPreservingMergeExec`, internal schema, no dedup), and
/// streams the result back. It records the `limit` hints it is handed so a test
/// can prove the hint propagates across the distributed partitions.
struct InProcessWorker {
    fetcher: SegmentFetcher,
    config: SqlConfig,
    limits_seen: Mutex<Vec<Option<usize>>>,
}

impl InProcessWorker {
    fn new(fetcher: SegmentFetcher) -> Self {
        InProcessWorker {
            fetcher,
            config: SqlConfig::default(),
            limits_seen: Mutex::new(Vec::new()),
        }
    }
}

impl std::fmt::Debug for InProcessWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("InProcessWorker")
    }
}

impl WorkerSliceClient for InProcessWorker {
    fn fetch_slice(
        &self,
        _location: &str,
        ticket: &FlightTicket,
        limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        self.limits_seen.lock().expect("lock").push(limit);
        // Rebuild the slice's snapshot from the ticket and run the worker
        // fragment over it. Over-fetching is safe: the coordinator re-applies
        // the exact limit above the dedup, so the worker returns the whole
        // slice regardless of the hint.
        let snapshot = ticket
            .snapshot()
            .map_err(|err| DataFusionError::Internal(err.to_string()))?;
        let segments = snapshot.segments.clone();
        let provider = RavelTableProvider::new(
            snapshot,
            TENANT,
            self.fetcher.clone(),
            self.config.clone(),
            PhaseAccounting::new(),
        );
        let plan = provider.worker_fragment(segments.len().max(1), &segments)?;
        execute_stream(plan, Arc::new(TaskContext::default()))
    }
}

// ---------------------------------------------------------------------------
// The over-the-wire Flight worker
// ---------------------------------------------------------------------------

/// A tenant resolver that maps every credential to [`TENANT`], for the client
/// surface of the wire service. A slice `DoGet` never consults it (ADR-1689):
/// the slice executes under the ticket's own tenant.
struct FixedAuth;

impl FlightAuth for FixedAuth {
    fn tenant(&self, _metadata: &MetadataMap) -> Result<TenantHash, Status> {
        Ok(TENANT)
    }

    fn min_commit_tokens(
        &self,
        _metadata: &MetadataMap,
    ) -> Result<Vec<ravel_sql::MinCommitToken>, Status> {
        Ok(Vec::new())
    }

    fn audit_subject(
        &self,
        _metadata: &MetadataMap,
    ) -> Result<Option<ravel_sql::flight::AuditSubject>, Status> {
        Ok(None)
    }
}

/// Build a Flight SQL service whose fetcher reads `store` by object key. The
/// catalog is present but never consulted on the slice-fragment path: a slice
/// ticket carries its own pinned snapshot, so `do_get_statement` never
/// re-resolves. That is exactly why the wire tests can mint tickets whose
/// segments live in `store` under keys no catalog listing would return.
fn wire_service(store: Arc<dyn ObjectStoreBackend>) -> Arc<RavelFlightSqlService> {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let fetcher = SegmentFetcher::new(Arc::clone(&store));
    let executor = Arc::new(SqlExecutor::new(
        catalog,
        fetcher,
        LogSegmentFetcher::new(Arc::clone(&store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(&store)),
        SqlConfig::default(),
        1 << 30,
    ));
    let clock = TestClock::at(NOW_NS);
    Arc::new(RavelFlightSqlService::new(
        executor,
        Arc::new(FixedAuth),
        clock as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
    ))
}

/// A distributed-scan client that redeems each slice ticket through the real
/// service `do_get`, over the actual Flight wire (encode -> `do_get_statement`
/// slice-fragment branch -> `FlightData` -> decode). It is the composition
/// proof: the coordinator's `DistributedScanExec` and the worker's
/// `do_get_statement` slice path agree on the internal schema and on the bytes.
struct WireWorker {
    service: Arc<RavelFlightSqlService>,
}

impl std::fmt::Debug for WireWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("WireWorker")
    }
}

impl WorkerSliceClient for WireWorker {
    fn fetch_slice(
        &self,
        _location: &str,
        ticket: &FlightTicket,
        _limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        // Encode the slice ticket exactly as the coordinator would, then redeem
        // it against the real service. `slice_count > 1` routes it to the
        // scan-only fragment branch, which streams the internal, provenance-
        // carrying schema back for the coordinator to merge and dedup.
        let handle = ticket
            .encode(self.service.slice_ticket_key())
            .map_err(|err| DataFusionError::Internal(err.to_string()))?;
        let service = Arc::clone(&self.service);
        let setup = async move {
            let tsq = TicketStatementQuery {
                statement_handle: handle.into(),
            };
            // No metadata: the slice ticket is the capability (ADR-1689).
            let req = Request::new(Ticket::new(tsq.as_any().encode_to_vec()));
            let response = service
                .do_get_statement(tsq, req)
                .await
                .map_err(|status| FlightError::Tonic(Box::new(status)))?;
            let flight_data = response
                .into_inner()
                .map_err(|status| FlightError::Tonic(Box::new(status)));
            Ok::<_, FlightError>(FlightRecordBatchStream::new_from_flight_data(flight_data))
        };
        let batches = futures::stream::once(setup)
            .try_flatten()
            .map_err(|err| DataFusionError::Internal(err.to_string()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            internal_schema(),
            batches,
        )))
    }
}

// ---------------------------------------------------------------------------
// Comparison helpers
// ---------------------------------------------------------------------------

/// Per-series ts -> winning value bits. Asserts the public schema, per-series
/// ascending ts, and no duplicate (series, ts) in the output -- the last of
/// which is the cross-slice-dedup guard the prove-the-test note relies on.
type Reduced = HashMap<[u8; 16], BTreeMap<i64, u64>>;

fn reduce_batches(batches: &[RecordBatch]) -> Reduced {
    let mut out: Reduced = HashMap::new();
    for batch in batches {
        assert_eq!(batch.schema(), ravel_sql::public_schema(), "public schema");
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("ts col");
        let value = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("value col");
        let sid = batch
            .column(2)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .expect("series_id col");
        for i in 0..batch.num_rows() {
            let series = <[u8; 16]>::try_from(sid.value(i)).expect("16 bytes");
            let prior = out
                .entry(series)
                .or_default()
                .insert(ts.value(i), value.value(i).to_bits());
            assert!(prior.is_none(), "duplicate (series, ts) in dedup output");
        }
    }
    out
}

fn assert_reduced_eq(got: &Reduced, want: &Reduced) {
    assert_eq!(got.len(), want.len(), "series count");
    let got_total: usize = got.values().map(|m| m.len()).sum();
    let want_total: usize = want.values().map(|m| m.len()).sum();
    assert_eq!(got_total, want_total, "total sample count");
    for (sid, want_map) in want {
        let got_map = got
            .get(sid)
            .unwrap_or_else(|| panic!("missing series {sid:?}"));
        assert_eq!(got_map, want_map, "series {sid:?} sample bits differ");
    }
}

/// Flatten batches into `(series_id, ts, value bits)` rows in emission order.
/// The dedup emits in `(series_id, ts)` order on a single partition, so this is
/// the sorted output order the exact limit truncates.
fn flatten_rows(batches: &[RecordBatch]) -> Vec<([u8; 16], i64, u64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ts = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("ts col");
        let value = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("value col");
        let sid = batch
            .column(2)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .expect("series_id col");
        for i in 0..batch.num_rows() {
            rows.push((
                <[u8; 16]>::try_from(sid.value(i)).expect("16 bytes"),
                ts.value(i),
                value.value(i).to_bits(),
            ));
        }
    }
    rows
}

// ---------------------------------------------------------------------------
// Deliverable 3 + the differential invariant
// ---------------------------------------------------------------------------

#[tokio::test]
async fn distributed_scan_equals_local_scan() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));

    // Local single-endpoint scan of the whole pinned snapshot.
    let local = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher.clone(),
        SqlConfig::default(),
        PhaseAccounting::new(),
    );
    let local_plan = local.plan(4).expect("local plan");
    let local_batches = collect(local_plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect local");
    let local_reduced = reduce_batches(&local_batches);

    // Distributed scan over the in-process worker, same pinned snapshot.
    let client: Arc<dyn WorkerSliceClient> = Arc::new(InProcessWorker::new(fetcher.clone()));
    let distributed = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher,
        SqlConfig::default(),
        PhaseAccounting::new(),
    )
    .with_distributed_scan(endpoints_for(&snapshot), Arc::clone(&client));
    let ctx = SessionContext::new();
    let dist_plan = distributed
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("distributed scan");
    let dist_batches = collect(dist_plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect distributed");
    let dist_reduced = reduce_batches(&dist_batches);

    // Byte-identical (f64 as raw bits), column by column via the reduction.
    assert_reduced_eq(&dist_reduced, &local_reduced);

    // The cross-slice dedup actually decided (cpu, ts=100): shard 1's 111.0
    // (greater created_unix_ns) wins over shard 0's 1.0. If the coordinator did
    // not re-dedup across slices, reduce_batches would have panicked on the
    // duplicate above; this pins the winning value too.
    let cpu = series_id_for("cpu");
    assert_eq!(
        dist_reduced.get(&cpu).and_then(|m| m.get(&100)).copied(),
        Some(111.0_f64.to_bits()),
        "cross-slice winner for (cpu, ts=100) must be shard 1's 111.0"
    );
}

// ---------------------------------------------------------------------------
// Deliverable 3: plan shape
// ---------------------------------------------------------------------------

#[tokio::test]
async fn distributed_plan_shape_is_dedup_over_merge_over_scan() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(backend);
    let client: Arc<dyn WorkerSliceClient> = Arc::new(InProcessWorker::new(fetcher));

    let plan = distributed_samples_plan(
        endpoints_for(&snapshot),
        client,
        EngineConfig::default().max_samples,
        None,
        QueryAccounting::new(),
        ByteLimit::Unlimited,
        SliceFallback::remote_only(),
    )
    .expect("distributed plan");

    let text = displayable(plan.as_ref()).indent(true).to_string();
    // RsegDedupExec (top) over SortPreservingMergeExec over DistributedScanExec.
    let dedup_at = text.find("RsegDedupExec").expect("dedup present");
    let merge_at = text.find("SortPreservingMergeExec").expect("merge present");
    let scan_at = text
        .find("DistributedScanExec")
        .expect("distributed scan present");
    assert!(
        dedup_at < merge_at && merge_at < scan_at,
        "plan must be RsegDedupExec -> SortPreservingMergeExec -> DistributedScanExec; got:\n{text}"
    );

    // No parallel-aggregation hazard: nothing reshuffles above the dedup, and
    // the dedup emits a single partition, so any aggregate the session plans on
    // top runs single-partitioned (the session.rs determinism ban is
    // untouched).
    assert!(
        !text.contains("RepartitionExec"),
        "distributed plan must not repartition; got:\n{text}"
    );
    assert!(
        !text.contains("CoalescePartitionsExec"),
        "merge must not be an unordered coalesce; got:\n{text}"
    );
    assert_eq!(
        plan.properties().output_partitioning().partition_count(),
        1,
        "the coordinator plan emits a single partition for single-partition aggregation"
    );
}

// ---------------------------------------------------------------------------
// Deliverable 4: limit hint
// ---------------------------------------------------------------------------

#[tokio::test]
async fn limit_hint_returns_exactly_limit_rows_over_multiple_slices() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));

    // The full local result, to define the correct first-`limit` rows.
    let local = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher.clone(),
        SqlConfig::default(),
        PhaseAccounting::new(),
    );
    let local_batches = collect(
        local.plan(4).expect("local plan"),
        Arc::new(TaskContext::default()),
    )
    .await
    .expect("collect local");
    let local_rows = flatten_rows(&local_batches);
    // The fixture has four distinct (series, ts) rows: the limit must truncate.
    const LIMIT: usize = 2;
    assert!(
        local_rows.len() > LIMIT,
        "fixture must have more than LIMIT rows for the test to be non-vacuous"
    );

    let worker = Arc::new(InProcessWorker::new(fetcher.clone()));
    let client: Arc<dyn WorkerSliceClient> = worker.clone();
    let distributed = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher,
        SqlConfig::default(),
        PhaseAccounting::new(),
    )
    .with_distributed_scan(endpoints_for(&snapshot), Arc::clone(&client));

    let ctx = SessionContext::new();
    let dist_plan = distributed
        .scan(&ctx.state(), None, &[], Some(LIMIT))
        .await
        .expect("distributed limited scan");
    let dist_batches = collect(dist_plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect distributed");
    let dist_rows = flatten_rows(&dist_batches);

    assert_eq!(dist_rows.len(), LIMIT, "exactly the limit's rows");
    assert_eq!(
        dist_rows,
        local_rows[..LIMIT].to_vec(),
        "the limited distributed scan returns the first LIMIT rows of the local scan (never under-fetch)"
    );

    // The fetch-stop hint reached every distributed partition (there is more
    // than one slice), proving it propagates across partitions even though the
    // exact limit is what enforces correctness above the dedup.
    let limits = worker.limits_seen.lock().expect("lock");
    assert!(limits.len() >= 2, "the hint reached more than one slice");
    assert!(
        limits.iter().all(|l| *l == Some(LIMIT)),
        "every distributed partition received the limit hint: {limits:?}"
    );
}

// ---------------------------------------------------------------------------
// Deliverable 1 + 2: multi-endpoint tickets + partition property + version
// ---------------------------------------------------------------------------

/// Publish one real RSEG segment for `metric`/`samples` on `shard`, resolvable
/// by a `shard_count`-aware catalog.
async fn publish_on_shard(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    index: usize,
    shard: u32,
    created_unix_ns: i64,
    metric: &str,
    samples: &[(i64, f64)],
) {
    let tenant_hash = tenant.hash();
    let inputs = vec![SeriesInput {
        series_id: SeriesId(
            SeriesId::compute(tenant, metric, &labels_for(metric))
                .expect("series id")
                .0,
        ),
        labels: labels_for(metric),
        samples: samples
            .iter()
            .map(|(ts_ns, value)| Sample {
                ts_ns: *ts_ns,
                value: *value,
            })
            .collect(),
    }];
    let writer_id = Uuid::from_u128(5_000 + index as u128);
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: index as u64 + 1,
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
        writer_seq: index as u64 + 1,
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

/// Build a Flight service over a two-shard catalog. Returns the service, its
/// executor (for resolving the whole pinned set in assertions), and the tenant.
///
/// The service is deliberately configured with no distribution knob at all:
/// ADR-0071 makes the client-facing `GetFlightInfo` always emit exactly one
/// endpoint, so there is nothing to toggle. The internal slice plan is a
/// separate, coordinator-side call (`plan_distributed_slices`) the tests drive
/// directly.
async fn service_over_two_shards() -> (RavelFlightSqlService, Arc<SqlExecutor>, TenantId) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("dist-tenant".to_string());
    publish_on_shard(
        store.as_ref(),
        &tenant,
        0,
        0,
        10,
        "cpu",
        &[(100, 1.0), (200, 2.0)],
    )
    .await;
    publish_on_shard(
        store.as_ref(),
        &tenant,
        1,
        1,
        20,
        "cpu",
        &[(100, 111.0), (300, 3.0)],
    )
    .await;

    let catalog_config = CatalogConfig {
        shard_count: 2,
        ..CatalogConfig::default()
    };
    let catalog = Arc::new(Catalog::new(Arc::clone(&store), catalog_config).expect("catalog"));
    let fetcher = SegmentFetcher::new(Arc::clone(&store));
    let executor = Arc::new(SqlExecutor::new(
        Arc::clone(&catalog),
        fetcher,
        LogSegmentFetcher::new(Arc::clone(&store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(&store)),
        SqlConfig::default(),
        1 << 30,
    ));
    let auth = TestAuth::new(&[(tenant.as_str(), &tenant)]);
    let clock = TestClock::at(NOW_NS);
    let service = RavelFlightSqlService::new(
        Arc::clone(&executor),
        auth,
        Arc::clone(&clock) as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
    );
    (service, executor, tenant)
}

async fn flight_info_endpoints(
    service: &RavelFlightSqlService,
    tenant: &TenantId,
    sql: &str,
) -> arrow_flight::FlightInfo {
    let mut req = tonic::Request::new(FlightDescriptor::new_cmd(sql.as_bytes().to_vec()));
    insert(req.metadata_mut(), TOKEN_KEY, tenant.as_str());
    window_metadata(req.metadata_mut());
    service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: sql.to_string(),
                transaction_id: None,
            },
            req,
        )
        .await
        .expect("get_flight_info")
        .into_inner()
}

/// The coordinator-side distributed config for the two-shard fixture: the gate
/// trips at `min_segments = 2` and slices shard-major over two workers.
fn two_worker_config() -> DistributedFlightConfig {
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

/// A whole-set ticket template for `snapshot` under `tenant`, the shape the
/// coordinator feeds `plan_distributed_slices` to stamp per-slice tickets from.
fn slice_template(tenant: TenantHash, statement: &str, snapshot: &Snapshot) -> FlightTicket {
    FlightTicket {
        tenant,
        statement: statement.to_string(),
        segments: snapshot
            .segments
            .iter()
            .map(SegmentPin::from_segment_ref)
            .collect(),
        min_commit_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline_ns: NOW_NS + 1_000_000_000,
        slice_index: 0,
        slice_count: 1,
        pending_erasure: ravel_query::erasure::snapshot_pending_erasure_predicates(snapshot),
        declared_columns: Vec::new(),
        parquet_tables: Vec::new(),
        budgets: None,
        signal_groups: Vec::new(),
    }
}

#[tokio::test]
async fn multi_endpoint_tickets_partition_pinned_snapshot() {
    const SQL: &str = "SELECT ts, value FROM samples";

    let (service, executor, tenant) = service_over_two_shards().await;

    // The whole pinned segment set, resolved once as the source of truth.
    let (snapshot, estimate) = executor
        .resolve_snapshot(tenant.hash(), &request(SQL), &QueryAccounting::new())
        .await
        .expect("resolve");
    let whole: BTreeSet<String> = snapshot
        .segments
        .iter()
        .map(|s| s.data_object_key.clone())
        .collect();
    assert_eq!(whole.len(), 2, "fixture spans two segments (two shards)");

    // The INTERNAL coordinator slice plan. This is never a
    // client-facing endpoint set (see `single_client_endpoint_even_when_distributed`);
    // it is the coordinator-to-worker fan-out the future service `do_get` will
    // drive. Each slice ticket carries the coordinator's resolved tenant.
    let config = two_worker_config();
    let template = slice_template(tenant.hash(), SQL, &snapshot);
    let slices = plan_distributed_slices(&snapshot, &estimate, &config, &template)
        .expect("the two-shard snapshot distributes");
    assert_eq!(slices.len(), 2, "one slice per shard-major group");

    // Every pinned segment lands in exactly one slice ticket, no dupes.
    let mut seen: Vec<String> = Vec::new();
    let mut indices: Vec<u32> = Vec::new();
    for slice in &slices {
        assert!(
            !slice.location.is_empty(),
            "a distributed slice carries a worker location"
        );
        assert_eq!(
            slice.ticket.slice_count, 2,
            "slice_count reflects the fan-out"
        );
        assert_eq!(
            slice.ticket.tenant,
            tenant.hash(),
            "a slice ticket carries the coordinator's resolved tenant"
        );
        assert!(
            slice.ticket.statement.is_empty(),
            "a slice ticket carries no SQL text; the fragment path never plans"
        );
        indices.push(slice.ticket.slice_index);
        for pin in &slice.ticket.segments {
            seen.push(pin.data_object_key.clone());
        }
    }
    // No duplicates: a segment appears in exactly one slice.
    let unique: BTreeSet<String> = seen.iter().cloned().collect();
    assert_eq!(unique.len(), seen.len(), "no segment appears in two slices");
    // Total coverage: the union equals the whole pinned set.
    assert_eq!(
        unique, whole,
        "every pinned segment lands in exactly one slice"
    );
    // Slice indices are the distinct 0..N set.
    indices.sort_unstable();
    assert_eq!(indices, vec![0, 1], "slice indices are 0..N, distinct");

    // An old-version (v3) envelope is rejected typed. It is MAC-valid under the
    // service's own key, so the version byte -- not the MAC -- is what rejects
    // it: exactly the rolling-deploy safety a v4 coordinator relies on.
    let key = service.ticket_key();
    let mut body = Vec::new();
    body.extend_from_slice(b"RFT1");
    body.push(3); // the predecessor envelope version
    body.extend_from_slice(&[0u8; 16]); // tenant
    body.extend_from_slice(&0i64.to_le_bytes()); // now_ns
    body.extend_from_slice(&0i64.to_le_bytes()); // deadline_ns
    body.extend_from_slice(&0u32.to_le_bytes()); // slice_index
    body.extend_from_slice(&0u32.to_le_bytes()); // slice_count
    body.extend_from_slice(&0u32.to_le_bytes()); // token_count
    body.extend_from_slice(&0u32.to_le_bytes()); // seg_count
    body.extend_from_slice(&0u32.to_le_bytes()); // erasure_count
    body.extend_from_slice(&0u32.to_le_bytes()); // declared_count
    body.extend_from_slice(&0u32.to_le_bytes()); // stmt_len
    // Padding to the current smallest ticket (v8 adds parquet_count and the
    // budgets flag), so the length guard passes and the version byte rejects.
    body.extend_from_slice(&[0u8; 5]);
    let tag = blake3::keyed_hash(key, &body);
    body.extend_from_slice(tag.as_bytes());
    assert_eq!(
        FlightTicket::decode(&body, key),
        Err(FlightTicketError::UnsupportedVersion(3)),
        "an old-version envelope is rejected on the version byte"
    );
}

#[tokio::test]
async fn a_cheap_query_stays_single_endpoint() {
    // No distributed config: the cost gate never engages, so the same query
    // returns exactly one local endpoint over the whole pinned set.
    let (service, _executor, tenant) = service_over_two_shards().await;
    let info = flight_info_endpoints(&service, &tenant, "SELECT ts, value FROM samples").await;
    assert_eq!(info.endpoint.len(), 1, "local path emits one endpoint");
    let raw = info.endpoint[0].ticket.as_ref().expect("ticket");
    let tsq = util::flight_harness::statement_ticket(raw);
    let ticket = FlightTicket::decode(&tsq.statement_handle, service.ticket_key()).expect("decode");
    assert_eq!(ticket.slice_count, 1, "a whole-snapshot ticket is 1 of 1");
    assert_eq!(ticket.slice_index, 0);
    assert_eq!(
        ticket.segments.len(),
        2,
        "the single ticket pins every segment"
    );
}

// ---------------------------------------------------------------------------
// ADR-0071 client contract: one endpoint, always
// ---------------------------------------------------------------------------

#[tokio::test]
async fn single_client_endpoint_even_when_distributed() {
    const SQL: &str = "SELECT ts, value FROM samples";
    let (service, executor, tenant) = service_over_two_shards().await;

    // An external Flight SQL client ALWAYS receives exactly one endpoint. Arrow
    // Flight's N endpoints are partitions of ONE result set a client unions;
    // a cross-shard scan fan-out is not that, so it never surfaces as endpoints.
    let info = flight_info_endpoints(&service, &tenant, SQL).await;
    assert_eq!(
        info.endpoint.len(),
        1,
        "external clients always receive exactly one endpoint (ADR-0071)"
    );
    let raw = info.endpoint[0].ticket.as_ref().expect("ticket");
    let tsq = util::flight_harness::statement_ticket(raw);
    let ticket = FlightTicket::decode(&tsq.statement_handle, service.ticket_key()).expect("decode");
    assert_eq!(
        ticket.slice_count, 1,
        "the client endpoint is the whole set, 1 of 1"
    );

    // Companion: the same pinned snapshot genuinely partitions into more than
    // one slice. So the single client endpoint is the deliberate contract, not
    // an artifact of a snapshot that happens not to distribute. Those slices are
    // the INTERNAL coordinator-to-worker plan, never endpoints.
    let (snapshot, estimate) = executor
        .resolve_snapshot(tenant.hash(), &request(SQL), &QueryAccounting::new())
        .await
        .expect("resolve");
    let config = two_worker_config();
    let template = slice_template(tenant.hash(), SQL, &snapshot);
    let slices = plan_distributed_slices(&snapshot, &estimate, &config, &template)
        .expect("the snapshot distributes");
    assert!(
        slices.len() > 1,
        "the snapshot genuinely partitions into multiple slices, yet the client saw one endpoint"
    );
}

// ---------------------------------------------------------------------------
// The two halves compose over the real Flight wire
// ---------------------------------------------------------------------------

#[tokio::test]
async fn distributed_scan_over_wire_equals_local() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));

    // Local single-endpoint scan of the whole pinned snapshot.
    let local = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher.clone(),
        SqlConfig::default(),
        PhaseAccounting::new(),
    );
    let local_batches = collect(
        local.plan(4).expect("local plan"),
        Arc::new(TaskContext::default()),
    )
    .await
    .expect("collect local");
    let local_reduced = reduce_batches(&local_batches);

    // Distributed scan whose slices are redeemed through the REAL service
    // `do_get`, over the actual Flight wire: this is the composition proof that
    // the coordinator's `DistributedScanExec` and the worker's slice-fragment
    // `do_get_statement` agree on the internal schema and the bytes.
    let service = wire_service(Arc::clone(&backend));
    let client: Arc<dyn WorkerSliceClient> = Arc::new(WireWorker {
        service: Arc::clone(&service),
    });
    let distributed = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher,
        SqlConfig::default(),
        PhaseAccounting::new(),
    )
    .with_distributed_scan(endpoints_for(&snapshot), Arc::clone(&client));
    let ctx = SessionContext::new();
    let dist_plan = distributed
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("distributed scan");
    let dist_batches = collect(dist_plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect distributed");
    let dist_reduced = reduce_batches(&dist_batches);

    assert_reduced_eq(&dist_reduced, &local_reduced);

    // The cross-slice dedup decided (cpu, ts=100) over the wire too: shard 1's
    // 111.0 (greater created_unix_ns) wins over shard 0's 1.0.
    let cpu = series_id_for("cpu");
    assert_eq!(
        dist_reduced.get(&cpu).and_then(|m| m.get(&100)).copied(),
        Some(111.0_f64.to_bits()),
        "cross-slice winner over the wire must be shard 1's 111.0"
    );
}

#[tokio::test]
async fn fragment_do_get_serves_internal_schema() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let service = wire_service(Arc::clone(&backend));

    // A slice ticket (`slice_count > 1`) is the internal coordinator-to-worker
    // contract. Redeem the first slice directly through the service `do_get`.
    let endpoints = endpoints_for(&snapshot);
    assert!(
        endpoints.len() >= 2,
        "fixture partitions into more than one slice"
    );
    let ticket = endpoints[0].ticket.clone();
    assert_eq!(ticket.slice_count, 2, "a slice ticket, not the whole set");

    let handle = ticket.encode(service.slice_ticket_key()).expect("encode");
    let tsq = TicketStatementQuery {
        statement_handle: handle.into(),
    };
    let req = Request::new(Ticket::new(tsq.as_any().encode_to_vec()));
    let stream = service
        .do_get_statement(tsq, req)
        .await
        .expect("do_get slice")
        .into_inner();
    let batches = util::flight_harness::collect(stream)
        .await
        .expect("decode slice fragment");

    // Flip-line proof: the slice branch serves `worker_fragment_stream`, whose
    // plan is `RsegScanExec -> SortPreservingMergeExec` over `internal_schema()`
    // (8 columns: the four public plus four provenance). Had `do_get_statement`
    // instead planned the full statement (the `statement_stream` path taken when
    // `slice_count == 1`), it would serve `public_schema()` (4 columns). The
    // schema is the observable difference between the two branches.
    assert!(!batches.is_empty(), "the slice yields rows");
    assert_eq!(
        batches[0].schema(),
        internal_schema(),
        "a slice fragment serves the internal, provenance-carrying schema"
    );
    assert_eq!(batches[0].num_columns(), 8, "internal schema is 8 columns");
}

// ---------------------------------------------------------------------------
// Aggregation runs above the coordinator's cross-slice dedup
// ---------------------------------------------------------------------------

/// Run `SELECT sum(value), count(*) FROM samples` on `ctx` and return the sum's
/// raw f64 bits and the row count.
async fn sum_count(ctx: &SessionContext) -> (u64, i64) {
    let batches = ctx
        .sql("SELECT sum(value) AS s, count(*) AS c FROM samples")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let batch = &batches[0];
    let s = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("sum f64")
        .value(0);
    let c = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count i64")
        .value(0);
    (s.to_bits(), c)
}

#[tokio::test]
async fn distributed_aggregate_equals_local() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));

    let local_ctx = SessionContext::new();
    local_ctx
        .register_table(
            "samples",
            Arc::new(RavelTableProvider::new(
                snapshot.clone(),
                TENANT,
                fetcher.clone(),
                SqlConfig::default(),
                PhaseAccounting::new(),
            )),
        )
        .expect("register local");
    let (local_sum, local_count) = sum_count(&local_ctx).await;

    let client: Arc<dyn WorkerSliceClient> = Arc::new(InProcessWorker::new(fetcher.clone()));
    let dist_ctx = SessionContext::new();
    dist_ctx
        .register_table(
            "samples",
            Arc::new(
                RavelTableProvider::new(
                    snapshot.clone(),
                    TENANT,
                    fetcher,
                    SqlConfig::default(),
                    PhaseAccounting::new(),
                )
                .with_distributed_scan(endpoints_for(&snapshot), Arc::clone(&client)),
            ),
        )
        .expect("register distributed");
    let (dist_sum, dist_count) = sum_count(&dist_ctx).await;

    // The distributed aggregate equals the local one, bit for bit.
    assert_eq!(dist_sum, local_sum, "distributed sum equals local");
    assert_eq!(dist_count, local_count, "distributed count equals local");

    // Non-vacuity: the coordinator dedups the cross-slice (cpu, ts=100) BEFORE
    // aggregating, so the sum is 111.0 + 2.0 + 3.0 + 7.5 = 123.5 over 4 rows.
    // Had it aggregated the un-deduped merge, shard 0's losing 1.0 would count
    // too: 124.5 over 5 rows. The exact deduped value is what proves dedup runs
    // below the aggregate, not that the two providers merely agree.
    assert_eq!(
        dist_sum,
        123.5_f64.to_bits(),
        "deduped sum, not the inflated 124.5"
    );
    assert_eq!(dist_count, 4, "deduped row count, not the inflated 5");
}

/// The `name=value` metrics of the first line of `plan` naming `node`.
fn analyzed_metrics(plan: &str, node: &str) -> HashMap<String, String> {
    let line = plan
        .lines()
        .find(|line| line.trim_start().starts_with(&format!("{node}:")))
        .unwrap_or_else(|| panic!("{node} in:\n{plan}"));
    let (_, metrics) = line
        .split_once("metrics=[")
        .unwrap_or_else(|| panic!("{node} reports metrics: {line}"));
    let metrics = metrics.rsplit_once(']').map_or(metrics, |(inner, _)| inner);
    metrics
        .split(", ")
        .filter_map(|pair| pair.split_once('='))
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// `EXPLAIN ANALYZE` of a distributed statement over the two-shard fixture
/// shows the slices' five rows on the scan and the dedup taking those five
/// in and putting four out.
#[tokio::test]
async fn analyzed_plan_reports_slice_and_dedup_rows() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        fetcher.clone(),
        LogSegmentFetcher::new(Arc::clone(&backend)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(&backend)),
        SqlConfig::default(),
        1 << 30,
    );
    let client: Arc<dyn WorkerSliceClient> = Arc::new(InProcessWorker::new(fetcher));
    let endpoints = endpoints_for(&snapshot);
    assert_eq!(endpoints.len(), 2, "two slices");
    let analyzed = executor
        .plan_pinned_distributed(
            TENANT,
            snapshot,
            "SELECT sum(value), count(*) FROM samples",
            &QueryAccounting::new(),
            Some((endpoints, client)),
            PinnedPlanInputs {
                declared: Vec::new(),
                parquet: ParquetPlan::Pinned(Vec::new()),
                budgets: None,
            },
        )
        .await
        .expect("plan")
        .execute_analyzed()
        .await
        .expect("analyzed run");
    let plan = &analyzed.plan_with_metrics;
    assert_eq!(analyzed.rows, 1, "{plan}");

    let scan = analyzed_metrics(plan, "DistributedScanExec");
    assert_eq!(scan["output_rows"], "5", "{plan}");
    assert_eq!(scan["attempts"], "2", "one attempt per slice: {plan}");
    assert_eq!(scan["served_assigned"], "2", "{plan}");
    assert!(scan.contains_key("elapsed_compute"), "{plan}");
    let dedup = analyzed_metrics(plan, "RsegDedupExec");
    assert_eq!(dedup["input_rows"], "5", "{plan}");
    assert_eq!(dedup["output_rows"], "4", "{plan}");
    assert!(dedup.contains_key("elapsed_compute"), "{plan}");
}

// ---------------------------------------------------------------------------
// The coordinator folds worker bytes into its own accounting and enforces it
// ---------------------------------------------------------------------------

#[tokio::test]
async fn distributed_scan_folds_bytes_into_coordinator_accounting() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));
    let client: Arc<dyn WorkerSliceClient> = Arc::new(InProcessWorker::new(fetcher.clone()));

    // (a) Every worker-returned batch's bytes fold into the COORDINATOR's
    // accounting handle, the one the provider was built with.
    let accounting = QueryAccounting::new();
    let provider = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher.clone(),
        SqlConfig::default(),
        PhaseAccounting::pooled_over(&accounting),
    )
    .with_distributed_scan(endpoints_for(&snapshot), Arc::clone(&client));
    let ctx = SessionContext::new();
    let plan = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("scan");
    let _ = collect(plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect");
    assert!(
        accounting.snapshot().total_s3_bytes() > 0,
        "the distributed scan folds worker-returned bytes into the coordinator accounting"
    );

    // (b) A tight `max_bytes_scanned` ceiling surfaces as a typed
    // scanned-too-many-bytes error through `collect`.
    let tight = SqlConfig::from(EngineConfig {
        max_bytes_scanned: ByteLimit::Bounded(1),
        ..EngineConfig::default()
    });
    let bounded = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher,
        tight,
        PhaseAccounting::new(),
    )
    .with_distributed_scan(endpoints_for(&snapshot), Arc::clone(&client));
    let ctx2 = SessionContext::new();
    let plan2 = bounded
        .scan(&ctx2.state(), None, &[], None)
        .await
        .expect("scan");
    let err = collect(plan2, Arc::new(TaskContext::default()))
        .await
        .expect_err("the byte ceiling trips");
    assert!(
        err.to_string().contains("too many bytes"),
        "the byte ceiling surfaces as a scanned-too-many-bytes error: {err}"
    );
}

// ---------------------------------------------------------------------------
// The fallback sequence: a dead but still-registered worker (#1684)
// ---------------------------------------------------------------------------
//
// A heartbeat live-set keeps a dead worker registered for `3 * H`, so a slice
// can be assigned to a location whose process is gone. The sequence under test
// is: the assigned worker, EXACTLY ONE re-dispatch to another location, a
// coordinator-local read, then a typed error.
//
// Both Flight failure shapes are covered, by two different clients:
//
// - *first poll*: `RefusedPortWorkers` answers a dead location through the REAL
//   `FlightWorkerSliceClient`, dialed at a port nothing listens on. The channel
//   is built lazily, so `fetch_slice` returns `Ok` and the connection refusal
//   only surfaces when the stream is first polled. This is the ticket's own
//   scenario, and a fallback that only handled the construct-time shape would
//   leave every one of these cases failing.
// - *construct time*: `RefusingClient` returns `Err` from `fetch_slice` itself,
//   the shape an unparseable location or an unencodable ticket produces.
//
// prove-the-test: the reference on every byte-identity assertion is the plain
// single-process provider scan (`plan(..)`), never the distributed plan under
// test, so a regression in the fallback cannot hide by appearing on both sides.
// Flipping the sequence back to the pre-fix single fetch (returning the first
// attempt's error from `DistributedScanExec::execute` instead of running the
// steps) fails all four cases: the first three on the error the refused port
// raises, the fourth on its counter assertions.

/// A TCP port with nothing listening on it: bound to learn a free port, then
/// dropped. A dial gets `ECONNREFUSED` promptly rather than hanging.
fn refused_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    port
}

/// A location pointing at [`refused_port`]: a registered worker whose process
/// is gone, in the exact form the fleet roster would carry it.
fn dead_location() -> String {
    format!("http://127.0.0.1:{}", refused_port())
}

/// One worker endpoint per shard-major slice of `snapshot`, placed on
/// `locations` round-robin, exactly as `plan_distributed_slices` places them.
fn endpoints_at(snapshot: &Snapshot, locations: &[String]) -> Vec<WorkerSlice> {
    endpoints_for(snapshot)
        .into_iter()
        .enumerate()
        .map(|(k, slice)| WorkerSlice {
            location: locations[k % locations.len()].clone(),
            ..slice
        })
        .collect()
}

/// Serves healthy locations from the in-process worker and dead ones through
/// the real Flight client, which dials the location's (closed) port. The dead
/// half fails on the FIRST POLL of the returned stream, not at construction.
struct RefusedPortWorkers {
    healthy: InProcessWorker,
    flight: FlightWorkerSliceClient,
    dead: BTreeSet<String>,
}

impl std::fmt::Debug for RefusedPortWorkers {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("RefusedPortWorkers")
    }
}

impl WorkerSliceClient for RefusedPortWorkers {
    fn fetch_slice(
        &self,
        location: &str,
        ticket: &FlightTicket,
        limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if self.dead.contains(location) {
            self.flight.fetch_slice(location, ticket, limit, _context)
        } else {
            self.healthy.fetch_slice(location, ticket, limit, _context)
        }
    }
}

/// Fails at CONSTRUCTION for the named locations (`fetch_slice` returns `Err`),
/// serving every other location from the in-process worker. With `dead` empty
/// and used as the coordinator-local reader, it fails every local read.
struct RefusingClient {
    healthy: Option<InProcessWorker>,
    dead: BTreeSet<String>,
    message: &'static str,
}

impl std::fmt::Debug for RefusingClient {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("RefusingClient")
    }
}

impl WorkerSliceClient for RefusingClient {
    fn fetch_slice(
        &self,
        location: &str,
        ticket: &FlightTicket,
        limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        match &self.healthy {
            Some(worker) if !self.dead.contains(location) => {
                worker.fetch_slice(location, ticket, limit, _context)
            }
            _ => Err(DataFusionError::Internal(self.message.to_string())),
        }
    }
}

/// The coordinator's own slice reader over `fetcher`: the sequence's local step.
fn local_reader(fetcher: &SegmentFetcher) -> Arc<dyn WorkerSliceClient> {
    Arc::new(CoordinatorSliceReader::new(
        TENANT,
        fetcher.clone(),
        SqlConfig::default(),
        PhaseAccounting::new(),
    ))
}

/// Collect the distributed plan built directly (not through the provider), so
/// the test owns the `SliceFallback` and can read its counters afterwards.
async fn collect_with_fallback(
    endpoints: Vec<WorkerSlice>,
    client: Arc<dyn WorkerSliceClient>,
    fallback: SliceFallback,
) -> DFResult<Vec<RecordBatch>> {
    collect_with_fallback_in(
        endpoints,
        client,
        fallback,
        Arc::new(TaskContext::default()),
    )
    .await
}

/// The same, under a caller-supplied `TaskContext`, so a test can pin which
/// memory pool the coordinator-local read reserves against.
async fn collect_with_fallback_in(
    endpoints: Vec<WorkerSlice>,
    client: Arc<dyn WorkerSliceClient>,
    fallback: SliceFallback,
    context: Arc<TaskContext>,
) -> DFResult<Vec<RecordBatch>> {
    let plan = distributed_samples_plan(
        endpoints,
        client,
        EngineConfig::default().max_samples,
        None,
        QueryAccounting::new(),
        ByteLimit::Unlimited,
        fallback,
    )?;
    collect(plan, context).await
}

/// The whole-set result of the plain local scan: the independent reference for
/// every byte-identity assertion below.
async fn whole_set_reference(snapshot: &Snapshot, fetcher: &SegmentFetcher) -> Reduced {
    let local = RavelTableProvider::new(
        snapshot.clone(),
        TENANT,
        fetcher.clone(),
        SqlConfig::default(),
        PhaseAccounting::new(),
    );
    let batches = collect(
        local.plan(4).expect("local plan"),
        Arc::new(TaskContext::default()),
    )
    .await
    .expect("collect local");
    reduce_batches(&batches)
}

fn assert_counters(counters: &SliceFallbackCounters, redispatched: u64, local: u64, failed: u64) {
    assert_eq!(
        counters.redispatched(),
        redispatched,
        "slices re-dispatched to another worker"
    );
    assert_eq!(
        counters.local_reads(),
        local,
        "slices read on the coordinator"
    );
    assert_eq!(counters.failed(), failed, "slices that failed typed");
}

#[tokio::test]
async fn one_dead_worker_re_dispatches_to_the_other() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));
    let want = whole_set_reference(&snapshot, &fetcher).await;

    // Two locations, the first dead: slice 0 is assigned to it, slice 1 to the
    // healthy one. Slice 0's re-dispatch lands on the healthy location, so the
    // coordinator-local step never runs.
    let dead = dead_location();
    let locations = vec![dead.clone(), "grpc://worker-live".to_string()];
    let endpoints = endpoints_at(&snapshot, &locations);
    assert_eq!(
        endpoints.len(),
        2,
        "the fixture fans out over both locations"
    );

    let client: Arc<dyn WorkerSliceClient> = Arc::new(RefusedPortWorkers {
        healthy: InProcessWorker::new(fetcher.clone()),
        flight: FlightWorkerSliceClient::new(
            ravel_sql::derive_ticket_key(b"fallback-cases"),
            None,
            Duration::from_secs(1),
        ),
        dead: [dead].into_iter().collect(),
    });
    let fallback = SliceFallback::with_local(local_reader(&fetcher));
    let counters = fallback.counters();

    let got = collect_with_fallback(endpoints, client, fallback)
        .await
        .expect("the statement survives one dead worker");

    assert_reduced_eq(&reduce_batches(&got), &want);
    assert_counters(&counters, 1, 0, 0);
}

#[tokio::test]
async fn a_construct_time_failure_also_re_dispatches() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));
    let want = whole_set_reference(&snapshot, &fetcher).await;

    // The other Flight failure shape: `fetch_slice` itself returns `Err`, so no
    // stream is ever constructed. The sequence must cover this too.
    let dead = "grpc://worker-unparseable".to_string();
    let locations = vec![dead.clone(), "grpc://worker-live".to_string()];
    let client: Arc<dyn WorkerSliceClient> = Arc::new(RefusingClient {
        healthy: Some(InProcessWorker::new(fetcher.clone())),
        dead: [dead].into_iter().collect(),
        message: "invalid worker location",
    });
    let fallback = SliceFallback::with_local(local_reader(&fetcher));
    let counters = fallback.counters();

    let got = collect_with_fallback(endpoints_at(&snapshot, &locations), client, fallback)
        .await
        .expect("the statement survives a construct-time worker failure");

    assert_reduced_eq(&reduce_batches(&got), &want);
    assert_counters(&counters, 1, 0, 0);
}

#[tokio::test]
async fn every_worker_dead_reads_on_the_coordinator() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));
    let want = whole_set_reference(&snapshot, &fetcher).await;

    // Both locations dead: every slice pays its assigned worker, its one
    // re-dispatch, and then reads on the coordinator. The result is still the
    // byte-identical whole set, because the local read runs the same worker
    // fragment over the same pinned segments.
    let locations = vec![dead_location(), dead_location()];
    let client: Arc<dyn WorkerSliceClient> = Arc::new(RefusedPortWorkers {
        healthy: InProcessWorker::new(fetcher.clone()),
        flight: FlightWorkerSliceClient::new(
            ravel_sql::derive_ticket_key(b"fallback-cases"),
            None,
            Duration::from_secs(1),
        ),
        dead: locations.iter().cloned().collect(),
    });
    let fallback = SliceFallback::with_local(local_reader(&fetcher));
    let counters = fallback.counters();

    let got = collect_with_fallback(endpoints_at(&snapshot, &locations), client, fallback)
        .await
        .expect("the coordinator reads the slices itself");

    assert_reduced_eq(&reduce_batches(&got), &want);
    // Two slices, each re-dispatched once and then read locally. The split is
    // what distinguishes this case from the one above: a pooled "a fallback
    // happened" figure would read the same for both.
    assert_counters(&counters, 2, 2, 0);
}

/// Each step of the fallback sequence names itself in the slice's figures:
/// the attempts it took and the step that served it.
#[tokio::test]
async fn slice_figures_name_each_fallback_step() {
    /// Collect the distributed plan over `endpoints` and return its scan's
    /// slice figures, found as the figures line finds them.
    async fn slice_figures_after(
        endpoints: Vec<WorkerSlice>,
        client: Arc<dyn WorkerSliceClient>,
        fallback: SliceFallback,
    ) -> Vec<SliceFigures> {
        let plan = distributed_samples_plan(
            endpoints,
            client,
            EngineConfig::default().max_samples,
            None,
            QueryAccounting::new(),
            ByteLimit::Unlimited,
            fallback,
        )
        .expect("plan");
        collect(Arc::clone(&plan), Arc::new(TaskContext::default()))
            .await
            .expect("collect");
        fn scan(plan: &Arc<dyn ExecutionPlan>) -> Option<Vec<SliceFigures>> {
            if let Some(scan) = plan.downcast_ref::<DistributedScanExec>() {
                return Some(scan.slice_figures());
            }
            plan.children().into_iter().find_map(scan)
        }
        scan(&plan).expect("a DistributedScanExec in the plan")
    }

    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));
    let dead_client = |dead: BTreeSet<String>| -> Arc<dyn WorkerSliceClient> {
        Arc::new(RefusedPortWorkers {
            healthy: InProcessWorker::new(fetcher.clone()),
            flight: FlightWorkerSliceClient::new(
                ravel_sql::derive_ticket_key(b"fallback-cases"),
                None,
                Duration::from_secs(1),
            ),
            dead,
        })
    };
    let rows = |figures: &[SliceFigures]| -> usize {
        figures
            .iter()
            .map(|slice| slice.rows.expect("slice rows"))
            .sum()
    };

    // Case a: the first location dead, so slice 0, assigned to it, is
    // re-dispatched to the second, and slice 1 is served where it was assigned.
    let dead = dead_location();
    let locations = vec![dead.clone(), "grpc://worker-live".to_string()];
    let figures = slice_figures_after(
        endpoints_at(&snapshot, &locations),
        dead_client([dead].into_iter().collect()),
        SliceFallback::with_local(local_reader(&fetcher)),
    )
    .await;
    assert_eq!(figures.len(), 2, "{figures:?}");
    assert_eq!(figures[0].attempts, Some(2), "{figures:?}");
    assert_eq!(
        figures[0].outcome,
        Some("served_redispatched"),
        "{figures:?}"
    );
    assert_eq!(figures[1].attempts, Some(1), "{figures:?}");
    assert_eq!(figures[1].outcome, Some("served_assigned"), "{figures:?}");
    assert_eq!(rows(&figures), 5, "{figures:?}");

    // Case b: both locations dead, so each slice takes its assigned worker, its
    // one re-dispatch and the coordinator's own read.
    let locations = vec![dead_location(), dead_location()];
    let figures = slice_figures_after(
        endpoints_at(&snapshot, &locations),
        dead_client(locations.iter().cloned().collect()),
        SliceFallback::with_local(local_reader(&fetcher)),
    )
    .await;
    assert_eq!(figures.len(), 2, "{figures:?}");
    for slice in &figures {
        assert_eq!(slice.attempts, Some(3), "{figures:?}");
        assert_eq!(slice.outcome, Some("served_coordinator"), "{figures:?}");
        assert!(
            slice.decoded_bytes.expect("decoded bytes") > 0,
            "{figures:?}"
        );
    }
    assert_eq!(rows(&figures), 5, "{figures:?}");
}

/// A `MemoryPool` that records the name of every consumer registered against
/// it. `RsegScanExec` registers `RsegScanExec[<partition>]`, so seeing that
/// name is proof the scan reserved against THIS pool rather than another one.
#[derive(Debug, Default)]
struct RecordingPool {
    inner: datafusion::execution::memory_pool::UnboundedMemoryPool,
    consumers: std::sync::Mutex<Vec<String>>,
}

impl RecordingPool {
    fn saw_scan(&self) -> bool {
        self.consumers
            .lock()
            .expect("lock")
            .iter()
            .any(|name| name.starts_with("RsegScanExec"))
    }
}

impl std::fmt::Display for RecordingPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RecordingPool")
    }
}

impl datafusion::execution::memory_pool::MemoryPool for RecordingPool {
    fn memory_limit(&self) -> datafusion::execution::memory_pool::MemoryLimit {
        self.inner.memory_limit()
    }

    fn register(&self, consumer: &datafusion::execution::memory_pool::MemoryConsumer) {
        self.consumers
            .lock()
            .expect("lock")
            .push(consumer.name().to_string());
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &datafusion::execution::memory_pool::MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(
        &self,
        reservation: &datafusion::execution::memory_pool::MemoryReservation,
        additional: usize,
    ) {
        self.inner.grow(reservation, additional);
    }

    fn shrink(
        &self,
        reservation: &datafusion::execution::memory_pool::MemoryReservation,
        shrink: usize,
    ) {
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(
        &self,
        reservation: &datafusion::execution::memory_pool::MemoryReservation,
        additional: usize,
    ) -> DFResult<()> {
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn name(&self) -> &str {
        "RecordingPool"
    }
}

/// The coordinator-local read reserves against the query's own memory pool,
/// not a default one. `RsegScanExec` registers its `MemoryReservation` against
/// `context.memory_pool()`, and a bare `TaskContext` carries an unbounded pool,
/// so a local read under a default context is the one path whose decoded
/// batches escape the tenant's budget. That window is exactly when every worker
/// is dead and the coordinator reads every slice itself.
///
/// A pool that records its consumers proves the threading directly: the scan
/// names itself `RsegScanExec[<partition>]`, so the assertion is that THIS
/// pool saw that consumer. A bounded pool would not do: a small limit fails
/// the whole plan whichever pool the scan used, which is a test that passes
/// for the wrong reason.
///
/// Flip to watch it fail: in `CoordinatorSliceReader::fetch_slice`, pass
/// `Arc::new(TaskContext::default())` to `execute_stream` instead of the
/// threaded `context`. The scan then registers against that default pool and
/// this one never sees it.
#[tokio::test]
async fn the_coordinator_local_read_reserves_against_the_query_pool() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));

    let locations = vec![dead_location(), dead_location()];
    let client: Arc<dyn WorkerSliceClient> = Arc::new(RefusedPortWorkers {
        healthy: InProcessWorker::new(fetcher.clone()),
        flight: FlightWorkerSliceClient::new(
            ravel_sql::derive_ticket_key(b"fallback-cases"),
            None,
            Duration::from_secs(1),
        ),
        dead: locations.iter().cloned().collect(),
    });
    let fallback = SliceFallback::with_local(local_reader(&fetcher));

    let pool = Arc::new(RecordingPool::default());
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(
            Arc::clone(&pool) as Arc<dyn datafusion::execution::memory_pool::MemoryPool>
        )
        .build_arc()
        .expect("runtime builds");
    let context = Arc::new(TaskContext::default().with_runtime(runtime));

    let got = collect_with_fallback_in(
        endpoints_at(&snapshot, &locations),
        client,
        fallback,
        context,
    )
    .await
    .expect("the coordinator reads the slices itself");
    assert!(!got.is_empty(), "the fallback still returns the whole set");

    assert!(
        pool.saw_scan(),
        "the coordinator-local scan must reserve against the query's pool;          consumers seen: {:?}",
        pool.consumers.lock().expect("lock"),
    );
}

#[tokio::test]
async fn a_failing_local_read_fails_typed_and_names_the_cause() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let fetcher = SegmentFetcher::new(Arc::clone(&backend));

    // ONE endpoint, so the counters are unambiguous: there is no other location
    // to re-dispatch to, which also pins the "no phantom re-dispatch" rule.
    let dead = dead_location();
    let endpoints = vec![WorkerSlice {
        location: dead.clone(),
        ..endpoints_for(&snapshot)[0].clone()
    }];
    let client: Arc<dyn WorkerSliceClient> = Arc::new(RefusedPortWorkers {
        healthy: InProcessWorker::new(fetcher.clone()),
        flight: FlightWorkerSliceClient::new(
            ravel_sql::derive_ticket_key(b"fallback-cases"),
            None,
            Duration::from_secs(1),
        ),
        dead: [dead].into_iter().collect(),
    });
    // The coordinator's own read fails too: nothing is left to try.
    let local: Arc<dyn WorkerSliceClient> = Arc::new(RefusingClient {
        healthy: None,
        dead: BTreeSet::new(),
        message: "the coordinator's own store is unreachable",
    });
    let fallback = SliceFallback::with_local(local);
    let counters = fallback.counters();

    let err = collect_with_fallback(endpoints, client, fallback)
        .await
        .expect_err("every step failed, so the statement fails");

    let text = err.to_string();
    assert!(
        text.contains("distributed slice 0 of 2"),
        "the error names the slice that could not be read: {text}"
    );
    assert!(
        text.contains("the coordinator's own store is unreachable"),
        "the error names the last cause, not just that something failed: {text}"
    );
    // Typed, not a bare string: the same `SqlError` channel every other
    // ravel-sql failure surfaces through.
    match err.find_root() {
        DataFusionError::External(inner) => {
            let sql = inner
                .downcast_ref::<ravel_sql::SqlError>()
                .unwrap_or_else(|| panic!("expected a typed SqlError, got {inner}"));
            assert!(
                matches!(sql, ravel_sql::SqlError::Execution(_)),
                "a slice that no location could serve is an execution failure: {sql:?}"
            );
        }
        other => panic!("expected the typed SqlError, got {other:?}"),
    }
    // One slice: no other location to re-dispatch to (so no phantom
    // re-dispatch), one local attempt, one typed failure.
    assert_counters(&counters, 0, 1, 1);
}

// ===========================================================================
// RLOG family (logs / alerts / audit) SQL-lane distributed fan-out (#326, T6a)
// ===========================================================================
//
// These reproduce, at the SQL layer, the queryfrag-layer merge-correctness
// invariant #284 established (`ravel_query::distrib::merge_log_records`):
// logs/alerts/audit merge under a total order with NO dedup. Two shapes, per
// signal, both from T2:
//
// - *reshard-straddle*: one stream's records live in TWO shards (two slices),
//   with `ts` interleaving across the shards. The distributed output must be
//   the total-order merge of both slices, which differs from any slice-order
//   concatenation. The specific line a naive concat breaks: the coordinator
//   `SortPreservingMergeExec` in `distributed_slice_plan` (equivalently the
//   worker `SortExec` in `sort_slice_fragment`). Replace either with an
//   unordered coalesce and the ordered assertion below fails, because the
//   fixture's `ts` values interleave [10,20,30,40] across the two shards, an
//   order neither slice-concat produces ([10,30,20,40] or [20,40,10,30]).
//
// - *duplicate-preservation*: two byte-identical records, one per shard (a
//   retry after a lost ack). Both must survive: logs/alerts/audit have no
//   query-time dedup (docs/consistency-model.md, "logs and spans"). The
//   specific line a reintroduced dedup breaks: the absence of any dedup node
//   above the merge. Add a `.dedup`/distinct and the row count drops from 2 to
//   1 and the assertion below fails.
//
// prove-the-test discipline (the second #284 trap): the "local" reference on
// every differential is the plain single-process provider scan (`plan(..)`)
// collected and sorted IN-TEST by a hand-written comparator -- it never calls
// the distributed merge exec under test on the reference side, so a regression
// in that exec cannot hide by appearing on both sides.

use bytes::Bytes;
use datafusion::arrow::array::StringArray;
use datafusion::physical_plan::ExecutionPlan;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_sql::{
    AlertsTableProvider, AuditTableProvider, CeilingBreach, LogsTableProvider, SessionTable,
    SpillDecision, TenantDelegatingPool, TenantMemoryAccountant, build_session,
};
use ravel_types::logstream::log_stream_id;

/// A generic RLOG record on the stream identified by `resource`, carrying
/// per-record dynamic `attrs`. Structurally shared by all three signals (an
/// alert/audit record rides RLOG verbatim, ADR-0040).
fn log_record(
    resource: &[(String, AttrValue)],
    attrs: &[(String, AttrValue)],
    ts: i64,
    body: &str,
) -> LogRecord {
    LogRecord {
        stream_id: log_stream_id(resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body.into(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: attrs.to_vec(),
    }
}

/// An alert record: the four promoted scalar fields carried as attributes
/// (ADR-0040 decision 2), `alert_id` the differentiator this test reads back.
fn alert_record(resource: &[(String, AttrValue)], ts: i64, alert_id: &str) -> LogRecord {
    log_record(
        resource,
        &[
            ("alert_id".to_string(), AttrValue::Str(alert_id.into())),
            ("rule_id".to_string(), AttrValue::Str("rule-1".into())),
            ("state".to_string(), AttrValue::Str("firing".into())),
            ("generation".to_string(), AttrValue::I64(1)),
        ],
        ts,
        "",
    )
}

/// Write one RLOG object from `records` on `shard`, put it at `key`, and return a
/// matching L0 `SegmentRef` carrying the object's true ts span and `shard` (so
/// `partition_snapshot` groups it shard-major into its own slice). The identity's
/// `tenant_hash` must match [`TENANT`], which the RLOG read path enforces.
async fn write_rlog_segment(
    store: &dyn ObjectStoreBackend,
    key: &str,
    shard: u32,
    writer_seq: u64,
    created_unix_ns: i64,
    records: &[LogRecord],
) -> SegmentRef {
    write_rlog_segment_with(
        store,
        key,
        shard,
        writer_seq,
        created_unix_ns,
        records,
        RlogConfig::default(),
    )
    .await
}

/// [`write_rlog_segment`] under `cfg`.
async fn write_rlog_segment_with(
    store: &dyn ObjectStoreBackend,
    key: &str,
    shard: u32,
    writer_seq: u64,
    created_unix_ns: i64,
    records: &[LogRecord],
    cfg: RlogConfig,
) -> SegmentRef {
    let identity = ObjectIdentity {
        tenant_hash: TENANT.0,
        shard,
        writer_id: [2u8; 16],
        writer_epoch: 1,
        writer_seq,
    };
    let mut w = RlogWriter::new(cfg, identity);
    for r in records {
        w.push(r.clone()).expect("push record");
    }
    let bytes = w.finish().expect("finish object");
    let size = bytes.len() as u64;
    store
        .put(key, Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put object");

    let min = records.iter().map(|r| r.ts_ns).min().expect("nonempty");
    let max = records.iter().map(|r| r.ts_ns).max().expect("nonempty");
    SegmentRef {
        data_object_key: key.to_string(),
        object_size: size,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        ingest_hour_bucket: 0,
        sample_count: records.len() as u64,
        series_count: 0,
        shard,
        content_hash: [0u8; 32],
        writer_id: Uuid::from_u128(shard as u128 + 1),
        writer_epoch: 1,
        writer_seq,
        created_unix_ns,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

fn rlog_snapshot(segments: Vec<SegmentRef>) -> Snapshot {
    Snapshot {
        segments,
        segments_pruned: 0,
        pending_erasure: Vec::new(),
    }
}

/// One worker endpoint per shard-major slice, minting a slice ticket for each.
/// Reuses the signal-agnostic slice-ticket plumbing (`partition_snapshot`,
/// `FlightTicket`, `SegmentPin`) unchanged -- it carries no signal discriminator.
fn rlog_endpoints_for(snapshot: &Snapshot) -> Vec<WorkerSlice> {
    let slices = partition_snapshot(snapshot, 8);
    let count = slices.len() as u32;
    slices
        .iter()
        .enumerate()
        .map(|(k, slice)| WorkerSlice {
            location: format!("grpc://rlog-worker-{k}"),
            ticket: FlightTicket {
                tenant: TENANT,
                statement: String::new(),
                segments: slice
                    .segments
                    .iter()
                    .map(SegmentPin::from_segment_ref)
                    .collect(),
                min_commit_tokens: Vec::new(),
                now_ns: NOW_NS,
                deadline_ns: NOW_NS + 1_000_000_000,
                slice_index: k as u32,
                slice_count: count,
                pending_erasure: Vec::new(),
                declared_columns: Vec::new(),
                parquet_tables: Vec::new(),
                budgets: None,
                signal_groups: Vec::new(),
            },
        })
        .collect()
}

/// The in-process RLOG worker: rebuilds the slice's snapshot from the ticket and
/// runs that signal's worker fragment (`<signal>ScanExec -> SortExec`, public
/// schema, one sorted partition, NO dedup), streaming the result back. The
/// signal is selected by the `build` fn pointer, so one worker type serves all
/// three signals (and, later, spans).
struct RlogWorker {
    fetcher: LogSegmentFetcher,
    build: fn(Snapshot, LogSegmentFetcher, usize) -> DFResult<Arc<dyn ExecutionPlan>>,
}

impl std::fmt::Debug for RlogWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("RlogWorker")
    }
}

impl WorkerSliceClient for RlogWorker {
    fn fetch_slice(
        &self,
        _location: &str,
        ticket: &FlightTicket,
        _limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let snapshot = ticket
            .snapshot()
            .map_err(|err| DataFusionError::Internal(err.to_string()))?;
        let target_partitions = snapshot.segments.len().max(1);
        let plan = (self.build)(snapshot, self.fetcher.clone(), target_partitions)?;
        execute_stream(plan, Arc::new(TaskContext::default()))
    }
}

fn logs_fragment(
    snapshot: Snapshot,
    fetcher: LogSegmentFetcher,
    target_partitions: usize,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    LogsTableProvider::new(snapshot, TENANT, fetcher, PhaseAccounting::new())
        .worker_fragment(target_partitions)
}

fn alerts_fragment(
    snapshot: Snapshot,
    fetcher: LogSegmentFetcher,
    target_partitions: usize,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    AlertsTableProvider::new(snapshot, TENANT, fetcher, QueryAccounting::new())
        .worker_fragment(target_partitions)
}

fn audit_fragment(
    snapshot: Snapshot,
    fetcher: LogSegmentFetcher,
    target_partitions: usize,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    AuditTableProvider::new(snapshot, TENANT, fetcher, QueryAccounting::new())
        .worker_fragment(target_partitions)
}

/// Extract `(ts, discriminator)` rows in emission order. `ts_col` is the
/// signal's timestamp column (`ts` for logs, `ts_ns` for alerts/audit);
/// `other_col` a nullable/non-null Utf8 differentiator. A NULL differentiator
/// renders as the empty string.
fn ts_and(batches: &[RecordBatch], ts_col: &str, other_col: &str) -> Vec<(i64, String)> {
    let mut out = Vec::new();
    for b in batches {
        let ts = b
            .column_by_name(ts_col)
            .unwrap_or_else(|| panic!("column {ts_col}"))
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("ts column type");
        let other = b
            .column_by_name(other_col)
            .unwrap_or_else(|| panic!("column {other_col}"))
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("discriminator column type");
        for i in 0..b.num_rows() {
            let s = if other.is_null(i) {
                String::new()
            } else {
                other.value(i).to_string()
            };
            out.push((ts.value(i), s));
        }
    }
    out
}

async fn collect_plan(plan: Arc<dyn ExecutionPlan>) -> Vec<RecordBatch> {
    collect(plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect plan")
}

async fn collect_distributed(provider: Arc<dyn TableProvider>) -> Vec<RecordBatch> {
    let ctx = SessionContext::new();
    let plan = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("distributed scan");
    collect(plan, Arc::new(TaskContext::default()))
        .await
        .expect("collect distributed")
}

// --- logs -----------------------------------------------------------------

#[tokio::test]
async fn distributed_logs_reshard_straddle_equals_sorted_local() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    // One stream (`service.name = api`) straddles two shards, ts interleaving.
    let res = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    let s0 = write_rlog_segment(
        backend.as_ref(),
        "logs/reshard-0.rlog",
        0,
        1,
        10,
        &[
            log_record(&res, &[], 10, "b10"),
            log_record(&res, &[], 30, "b30"),
        ],
    )
    .await;
    let s1 = write_rlog_segment(
        backend.as_ref(),
        "logs/reshard-1.rlog",
        1,
        1,
        20,
        &[
            log_record(&res, &[], 20, "b20"),
            log_record(&res, &[], 40, "b40"),
        ],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));

    assert!(
        rlog_endpoints_for(&snapshot).len() >= 2,
        "fixture must genuinely partition into more than one slice"
    );

    // Independent local reference: plain scan, sorted in-test (never the merge
    // exec under test).
    let local = collect_plan(
        LogsTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            PhaseAccounting::new(),
        )
        .plan(4)
        .expect("local plan"),
    )
    .await;
    let mut want = ts_and(&local, "ts", "body");
    want.sort();

    let client: Arc<dyn WorkerSliceClient> = Arc::new(RlogWorker {
        fetcher: fetcher.clone(),
        build: logs_fragment,
    });
    let dist: Arc<dyn TableProvider> = Arc::new(
        LogsTableProvider::new(snapshot.clone(), TENANT, fetcher, PhaseAccounting::new())
            .with_distributed_scan(rlog_endpoints_for(&snapshot), client),
    );
    let got = ts_and(&collect_distributed(dist).await, "ts", "body");

    assert_eq!(
        got, want,
        "the distributed output is the total-order merge of both slices; a slice-order concat would differ"
    );
    assert_eq!(
        got.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
        vec![10, 20, 30, 40],
        "the straddling stream's ts are globally sorted across slices, not slice-concatenated"
    );
}

#[tokio::test]
async fn distributed_logs_preserves_duplicate_rows() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let res = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    // Two byte-identical records, one per shard: a retry after a lost ack.
    let s0 = write_rlog_segment(
        backend.as_ref(),
        "logs/dup-0.rlog",
        0,
        1,
        10,
        &[log_record(&res, &[], 50, "dup")],
    )
    .await;
    let s1 = write_rlog_segment(
        backend.as_ref(),
        "logs/dup-1.rlog",
        1,
        1,
        20,
        &[log_record(&res, &[], 50, "dup")],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));

    let local = collect_plan(
        LogsTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            PhaseAccounting::new(),
        )
        .plan(4)
        .expect("local plan"),
    )
    .await;
    let mut want = ts_and(&local, "ts", "body");
    want.sort();

    let client: Arc<dyn WorkerSliceClient> = Arc::new(RlogWorker {
        fetcher: fetcher.clone(),
        build: logs_fragment,
    });
    let dist: Arc<dyn TableProvider> = Arc::new(
        LogsTableProvider::new(snapshot.clone(), TENANT, fetcher, PhaseAccounting::new())
            .with_distributed_scan(rlog_endpoints_for(&snapshot), client),
    );
    let mut got = ts_and(&collect_distributed(dist).await, "ts", "body");
    got.sort();

    assert_eq!(got, want, "distributed multiset equals local multiset");
    assert_eq!(
        got,
        vec![(50, "dup".to_string()), (50, "dup".to_string())],
        "both byte-identical rows survive; a reintroduced dedup would collapse them to one"
    );
}

/// An [`RlogWorker`] for `logs` that keeps every fragment it ran, so a test can
/// read the worker scans' metrics after the coordinator plan finishes.
struct RecordingLogsWorker {
    fetcher: LogSegmentFetcher,
    ran: Mutex<Vec<Arc<dyn ExecutionPlan>>>,
}

impl std::fmt::Debug for RecordingLogsWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("RecordingLogsWorker")
    }
}

impl WorkerSliceClient for RecordingLogsWorker {
    fn fetch_slice(
        &self,
        _location: &str,
        ticket: &FlightTicket,
        _limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let snapshot = ticket
            .snapshot()
            .map_err(|err| DataFusionError::Internal(err.to_string()))?;
        let target_partitions = snapshot.segments.len().max(1);
        let plan = logs_fragment(snapshot, self.fetcher.clone(), target_partitions)?;
        self.ran
            .lock()
            .map_err(|_| DataFusionError::Internal("worker plan list poisoned".into()))?
            .push(Arc::clone(&plan));
        execute_stream(plan, Arc::new(TaskContext::default()))
    }
}

fn sum_metric(plan: &Arc<dyn ExecutionPlan>, node: &str, name: &str) -> usize {
    let own = if plan.name() == node {
        plan.metrics().map_or(0, |set| {
            set.iter()
                .filter(|m| m.value().name() == name)
                .map(|m| m.value().as_usize())
                .sum()
        })
    } else {
        0
    };
    own + plan
        .children()
        .into_iter()
        .map(|child| sum_metric(child, node, name))
        .sum::<usize>()
}

/// ADR-2677 decision 6 leaves the distributed path alone: the coordinator
/// answers `ORDER BY ts LIMIT k` with a fetch on the merge of the workers'
/// sorted slices, so no TopK filter exists, and each worker runs its fragment
/// without a limit. A segment whose minimum `ts` is above the local threshold
/// is still read there; locally the same statement never opens it.
#[tokio::test]
async fn distributed_logs_order_by_ts_limit_skips_nothing() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let res = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    let late = write_rlog_segment(
        backend.as_ref(),
        "logs/topk-late.rlog",
        0,
        1,
        10,
        &[
            log_record(&res, &[], 100, "b100"),
            log_record(&res, &[], 101, "b101"),
        ],
    )
    .await;
    let early = write_rlog_segment(
        backend.as_ref(),
        "logs/topk-early.rlog",
        1,
        1,
        20,
        &[
            log_record(&res, &[], 1, "b1"),
            log_record(&res, &[], 2, "b2"),
        ],
    )
    .await;
    let snapshot = rlog_snapshot(vec![late, early]);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));
    let endpoints = rlog_endpoints_for(&snapshot);
    let slices = endpoints.len();
    assert!(
        slices >= 2,
        "fixture must genuinely partition into more than one slice"
    );
    let sql = "SELECT ts, body FROM logs ORDER BY ts LIMIT 2";
    let want = vec![(1, "b1".to_string()), (2, "b2".to_string())];

    // The local side runs in the production session, whose
    // `ConfirmTopKThreshold` rule the skip needs, on one partition so the
    // early segment is read first and the late one is skipped every time.
    let mut config = SqlConfig::default();
    config.engine.fetch_concurrency = 1;
    let local_ctx = build_session(
        &config,
        Arc::new(TenantDelegatingPool::new(
            1 << 30,
            TenantMemoryAccountant::new(1 << 30),
            CeilingBreach::new(),
            QueryAccounting::new(),
        )),
        SessionTable::Logs(Arc::new(LogsTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            PhaseAccounting::new(),
        ))),
        false,
        SpillDecision::Disabled,
        &ravel_sql::SessionPrincipal::without_capabilities(TENANT),
    )
    .expect("local session builds");
    let local_plan = local_ctx
        .sql(sql)
        .await
        .expect("local statement plans")
        .create_physical_plan()
        .await
        .expect("local physical plan");
    let local = collect(Arc::clone(&local_plan), local_ctx.task_ctx())
        .await
        .expect("local statement runs");
    assert_eq!(ts_and(&local, "ts", "body"), want);
    assert_eq!(
        sum_metric(&local_plan, "LogsScanExec", "segments_skipped_by_threshold"),
        1,
        "the local scan skips the late segment, so the fixture can show a skip"
    );

    let worker = Arc::new(RecordingLogsWorker {
        fetcher: fetcher.clone(),
        ran: Mutex::new(Vec::new()),
    });
    let client: Arc<dyn WorkerSliceClient> = Arc::clone(&worker) as Arc<dyn WorkerSliceClient>;
    let dist_ctx = SessionContext::new();
    dist_ctx
        .register_table(
            "logs",
            Arc::new(
                LogsTableProvider::new(snapshot, TENANT, fetcher, PhaseAccounting::new())
                    .with_distributed_scan(endpoints, client),
            ),
        )
        .expect("register distributed logs");
    let dist_plan = dist_ctx
        .sql(sql)
        .await
        .expect("distributed statement plans")
        .create_physical_plan()
        .await
        .expect("distributed physical plan");
    let shown = displayable(dist_plan.as_ref()).indent(true).to_string();
    assert!(
        shown.contains("DistributedSliceScanExec") && !shown.contains("TopK"),
        "the coordinator merges the sorted slices with a fetch and builds no TopK: {shown}"
    );
    let got = collect(dist_plan, dist_ctx.task_ctx())
        .await
        .expect("distributed statement runs");
    assert_eq!(ts_and(&got, "ts", "body"), want);

    let ran = worker.ran.lock().expect("worker plan list").clone();
    assert_eq!(ran.len(), slices, "one fragment per slice");
    let total = |name: &str| -> usize {
        ran.iter()
            .map(|plan| sum_metric(plan, "LogsScanExec", name))
            .sum()
    };
    assert_eq!(total("blocks_skipped_by_threshold"), 0);
    assert_eq!(total("segments_skipped_by_threshold"), 0);
    assert_eq!(
        total("blocks_scanned"),
        2,
        "every worker reads its whole slice, the late segment's block included"
    );
}

#[tokio::test]
async fn distributed_logs_plan_merges_without_dedup() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let res = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    let s0 = write_rlog_segment(
        backend.as_ref(),
        "logs/shape-0.rlog",
        0,
        1,
        10,
        &[log_record(&res, &[], 10, "b10")],
    )
    .await;
    let s1 = write_rlog_segment(
        backend.as_ref(),
        "logs/shape-1.rlog",
        1,
        1,
        20,
        &[log_record(&res, &[], 20, "b20")],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));

    let client: Arc<dyn WorkerSliceClient> = Arc::new(RlogWorker {
        fetcher: fetcher.clone(),
        build: logs_fragment,
    });
    let dist = LogsTableProvider::new(snapshot.clone(), TENANT, fetcher, PhaseAccounting::new())
        .with_distributed_scan(rlog_endpoints_for(&snapshot), client);
    let ctx = SessionContext::new();
    let plan = dist
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("distributed scan");
    let text = displayable(plan.as_ref()).indent(true).to_string();

    assert!(
        text.contains("SortPreservingMergeExec"),
        "the RLOG merge is a SortPreservingMergeExec:\n{text}"
    );
    assert!(
        text.contains("DistributedSliceScanExec"),
        "over the fan-out slice scan:\n{text}"
    );
    // The load-bearing negative: logs/alerts/audit have NO query-time dedup, so
    // the plan must never grow an RsegDedupExec (or any dedup node) above the
    // merge. This is trap #1 from the task, guarded directly.
    assert!(
        !text.to_lowercase().contains("dedup"),
        "logs/alerts/audit have no query-time dedup; the merge must not introduce one:\n{text}"
    );
}

// --- alerts ----------------------------------------------------------------

#[tokio::test]
async fn distributed_alerts_reshard_straddle_equals_sorted_local() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let res = vec![("service.name".to_string(), AttrValue::Str("alerts".into()))];
    let s0 = write_rlog_segment(
        backend.as_ref(),
        "alerts/reshard-0.rlog",
        0,
        1,
        10,
        &[alert_record(&res, 10, "a10"), alert_record(&res, 30, "a30")],
    )
    .await;
    let s1 = write_rlog_segment(
        backend.as_ref(),
        "alerts/reshard-1.rlog",
        1,
        1,
        20,
        &[alert_record(&res, 20, "a20"), alert_record(&res, 40, "a40")],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));

    let local = collect_plan(
        AlertsTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            QueryAccounting::new(),
        )
        .plan(4)
        .expect("local plan"),
    )
    .await;
    let mut want = ts_and(&local, "ts_ns", "alert_id");
    want.sort();

    let client: Arc<dyn WorkerSliceClient> = Arc::new(RlogWorker {
        fetcher: fetcher.clone(),
        build: alerts_fragment,
    });
    let dist: Arc<dyn TableProvider> = Arc::new(
        AlertsTableProvider::new(snapshot.clone(), TENANT, fetcher, QueryAccounting::new())
            .with_distributed_scan(rlog_endpoints_for(&snapshot), client),
    );
    let got = ts_and(&collect_distributed(dist).await, "ts_ns", "alert_id");

    assert_eq!(got, want, "alerts distributed merge equals sorted local");
    assert_eq!(
        got.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
        vec![10, 20, 30, 40],
        "the straddling stream's ts are globally sorted across slices"
    );
}

#[tokio::test]
async fn distributed_alerts_preserves_duplicate_rows() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let res = vec![("service.name".to_string(), AttrValue::Str("alerts".into()))];
    let s0 = write_rlog_segment(
        backend.as_ref(),
        "alerts/dup-0.rlog",
        0,
        1,
        10,
        &[alert_record(&res, 50, "adup")],
    )
    .await;
    let s1 = write_rlog_segment(
        backend.as_ref(),
        "alerts/dup-1.rlog",
        1,
        1,
        20,
        &[alert_record(&res, 50, "adup")],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));

    let local = collect_plan(
        AlertsTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            QueryAccounting::new(),
        )
        .plan(4)
        .expect("local plan"),
    )
    .await;
    let mut want = ts_and(&local, "ts_ns", "alert_id");
    want.sort();

    let client: Arc<dyn WorkerSliceClient> = Arc::new(RlogWorker {
        fetcher: fetcher.clone(),
        build: alerts_fragment,
    });
    let dist: Arc<dyn TableProvider> = Arc::new(
        AlertsTableProvider::new(snapshot.clone(), TENANT, fetcher, QueryAccounting::new())
            .with_distributed_scan(rlog_endpoints_for(&snapshot), client),
    );
    let mut got = ts_and(&collect_distributed(dist).await, "ts_ns", "alert_id");
    got.sort();

    assert_eq!(
        got, want,
        "alerts distributed multiset equals local multiset"
    );
    assert_eq!(
        got,
        vec![(50, "adup".to_string()), (50, "adup".to_string())],
        "both duplicate alert rows survive; a reintroduced dedup would drop one"
    );
}

// --- audit -----------------------------------------------------------------

#[tokio::test]
async fn distributed_audit_reshard_straddle_equals_sorted_local() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let res = vec![("service.name".to_string(), AttrValue::Str("audit".into()))];
    let s0 = write_rlog_segment(
        backend.as_ref(),
        "audit/reshard-0.rlog",
        0,
        1,
        10,
        &[
            log_record(&res, &[], 10, "e10"),
            log_record(&res, &[], 30, "e30"),
        ],
    )
    .await;
    let s1 = write_rlog_segment(
        backend.as_ref(),
        "audit/reshard-1.rlog",
        1,
        1,
        20,
        &[
            log_record(&res, &[], 20, "e20"),
            log_record(&res, &[], 40, "e40"),
        ],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));

    let local = collect_plan(
        AuditTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            QueryAccounting::new(),
        )
        .plan(4)
        .expect("local plan"),
    )
    .await;
    let mut want = ts_and(&local, "ts_ns", "body");
    want.sort();

    let client: Arc<dyn WorkerSliceClient> = Arc::new(RlogWorker {
        fetcher: fetcher.clone(),
        build: audit_fragment,
    });
    let dist: Arc<dyn TableProvider> = Arc::new(
        AuditTableProvider::new(snapshot.clone(), TENANT, fetcher, QueryAccounting::new())
            .with_distributed_scan(rlog_endpoints_for(&snapshot), client),
    );
    let got = ts_and(&collect_distributed(dist).await, "ts_ns", "body");

    assert_eq!(got, want, "audit distributed merge equals sorted local");
    assert_eq!(
        got.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
        vec![10, 20, 30, 40],
        "the straddling stream's ts are globally sorted across slices"
    );
}

#[tokio::test]
async fn distributed_audit_preserves_duplicate_rows() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let res = vec![("service.name".to_string(), AttrValue::Str("audit".into()))];
    let s0 = write_rlog_segment(
        backend.as_ref(),
        "audit/dup-0.rlog",
        0,
        1,
        10,
        &[log_record(&res, &[], 50, "edup")],
    )
    .await;
    let s1 = write_rlog_segment(
        backend.as_ref(),
        "audit/dup-1.rlog",
        1,
        1,
        20,
        &[log_record(&res, &[], 50, "edup")],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));

    let local = collect_plan(
        AuditTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            QueryAccounting::new(),
        )
        .plan(4)
        .expect("local plan"),
    )
    .await;
    let mut want = ts_and(&local, "ts_ns", "body");
    want.sort();

    let client: Arc<dyn WorkerSliceClient> = Arc::new(RlogWorker {
        fetcher: fetcher.clone(),
        build: audit_fragment,
    });
    let dist: Arc<dyn TableProvider> = Arc::new(
        AuditTableProvider::new(snapshot.clone(), TENANT, fetcher, QueryAccounting::new())
            .with_distributed_scan(rlog_endpoints_for(&snapshot), client),
    );
    let mut got = ts_and(&collect_distributed(dist).await, "ts_ns", "body");
    got.sort();

    assert_eq!(
        got, want,
        "audit distributed multiset equals local multiset"
    );
    assert_eq!(
        got,
        vec![(50, "edup".to_string()), (50, "edup".to_string())],
        "both duplicate audit rows survive; a reintroduced dedup would drop one"
    );
}

// ===========================================================================
// spans SQL-lane distributed fan-out (#327, T6b)
// ===========================================================================
//
// The span sibling of the RLOG family above. Spans also have NO query-time
// dedup (docs/consistency-model.md, "logs and spans"; ADR-0051 section 5), so
// the coordinator merges under the span total order (`SPAN_ORDER_COLS`) with
// nothing above it. The two shapes mirror the RLOG ones exactly:
//
// - *reshard-straddle*: one trace's spans live in TWO shards (two slices), with
//   `start_ts` interleaving across the shards. The span total-order key is
//   primary on `(trace_id, span_id, start_ts, ...)`, so the fixture gives every
//   span the SAME trace_id and makes span_id order agree with start_ts order;
//   the total-order merge then emits start_ts [10, 20, 30, 40], an order NO
//   slice-order concatenation produces ([10,30,20,40] or [20,40,10,30]). The
//   specific line a naive concat breaks: the coordinator `SortPreservingMergeExec`
//   in `distributed_slice_plan` (equivalently the worker `SortExec` in
//   `sort_slice_fragment`). Replace either with an unordered coalesce and the
//   ordered assertion below fails.
//
// - *duplicate-preservation*: two byte-identical spans, one per shard (a retry
//   after a lost ack). Both must survive. The specific line a reintroduced dedup
//   breaks: the absence of any dedup node above the merge. Add a dedup/distinct
//   and the row count drops from 2 to 1 and the assertion below fails.
//
// prove-the-test discipline: the "local" reference on every differential is the
// plain single-process `SpansTableProvider::plan(..)` scan, collected and sorted
// IN-TEST -- it never calls the distributed merge exec under test, so a
// regression in that exec cannot hide by appearing on both sides.

use ravel_rspan::{
    ObjectIdentity as RspanObjectIdentity, RspanConfig, RspanWriter, SpanRecord, StatusCode,
};
use ravel_sql::{SpanSegmentFetcher, SpansTableProvider};

/// A span on trace `trace` with the given `span_id`, `start_ts`, and `name`
/// (the differential's read-back discriminator). `end_ts = start_ts + 1`, root
/// span, `Ok` status, one attribute -- the fields the span total-order key does
/// not otherwise pin are held constant so a test controls the order through
/// `span_id`/`start_ts` alone.
fn span(trace: [u8; 16], span_id: [u8; 8], start: i64, name: &str) -> SpanRecord {
    SpanRecord {
        trace_id: trace,
        span_id,
        parent_span_id: None,
        name: name.to_string(),
        start_ts_ns: start,
        end_ts_ns: start + 1,
        status_code: StatusCode::Ok,
        status_message: None,
        attrs: vec![("service.name".to_string(), "svc".to_string())],
    }
}

/// Write one RSPAN object from `records` on `shard`, put it at `key`, and return
/// a matching L0 `SegmentRef` carrying `shard` (so `partition_snapshot` groups
/// it shard-major into its own slice). The identity's `tenant_hash` must match
/// [`TENANT`], which the span read path enforces in `fetch_accounted`.
async fn write_rspan_segment(
    store: &dyn ObjectStoreBackend,
    key: &str,
    shard: u32,
    writer_seq: u64,
    created_unix_ns: i64,
    records: &[SpanRecord],
) -> SegmentRef {
    write_rspan_object(
        store,
        key,
        shard,
        writer_seq,
        created_unix_ns,
        records,
        RspanConfig::default(),
    )
    .await
    .0
}

/// [`write_rspan_segment`] under `cfg`, also returning the object bytes so a
/// test can compute the exact byte ranges a ranged read must fetch.
async fn write_rspan_object(
    store: &dyn ObjectStoreBackend,
    key: &str,
    shard: u32,
    writer_seq: u64,
    created_unix_ns: i64,
    records: &[SpanRecord],
    cfg: RspanConfig,
) -> (SegmentRef, Vec<u8>) {
    let identity = RspanObjectIdentity {
        tenant_hash: TENANT.0,
        shard,
        writer_id: [2u8; 16],
        writer_epoch: 1,
        writer_seq,
    };
    let mut w = RspanWriter::new(cfg, identity);
    for r in records {
        w.push(r.clone());
    }
    let bytes = w.finish().expect("finish object");
    let size = bytes.len() as u64;
    store
        .put(key, Bytes::from(bytes.clone()), PutOptions::default())
        .await
        .expect("put object");

    let min = records
        .iter()
        .map(|r| r.start_ts_ns)
        .min()
        .expect("nonempty");
    let max = records.iter().map(|r| r.end_ts_ns).max().expect("nonempty");
    let seg = SegmentRef {
        data_object_key: key.to_string(),
        object_size: size,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        ingest_hour_bucket: 0,
        sample_count: records.len() as u64,
        series_count: 0,
        shard,
        content_hash: [0u8; 32],
        writer_id: Uuid::from_u128(shard as u128 + 1),
        writer_epoch: 1,
        writer_seq,
        created_unix_ns,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_rspan::footer::VERSION),
        declared_column_stats: Default::default(),
    };
    (seg, bytes)
}

/// The in-process spans worker: rebuilds the slice's snapshot from the ticket and
/// runs `SpansTableProvider::worker_fragment` (`SpansScanExec -> SortExec`, public
/// spans schema, one sorted partition, NO dedup), streaming the result back. The
/// span analog of `RlogWorker`, using the `SpanSegmentFetcher` the spans path
/// reads through.
struct SpanWorker {
    fetcher: SpanSegmentFetcher,
}

impl std::fmt::Debug for SpanWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("SpanWorker")
    }
}

impl WorkerSliceClient for SpanWorker {
    fn fetch_slice(
        &self,
        _location: &str,
        ticket: &FlightTicket,
        _limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let snapshot = ticket
            .snapshot()
            .map_err(|err| DataFusionError::Internal(err.to_string()))?;
        let target_partitions = snapshot.segments.len().max(1);
        let plan = SpansTableProvider::new(
            snapshot,
            TENANT,
            self.fetcher.clone(),
            QueryAccounting::new(),
        )
        .worker_fragment(target_partitions)?;
        execute_stream(plan, Arc::new(TaskContext::default()))
    }
}

#[tokio::test]
async fn distributed_spans_reshard_straddle_equals_sorted_local() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    // One trace straddles two shards; span_id order agrees with start_ts order,
    // and the two shards interleave ts [10, 20, 30, 40].
    let trace = [1u8; 16];
    let s0 = write_rspan_segment(
        backend.as_ref(),
        "spans/reshard-0.rspan",
        0,
        1,
        10,
        &[
            span(trace, [1u8; 8], 10, "s10"),
            span(trace, [3u8; 8], 30, "s30"),
        ],
    )
    .await;
    let s1 = write_rspan_segment(
        backend.as_ref(),
        "spans/reshard-1.rspan",
        1,
        1,
        20,
        &[
            span(trace, [2u8; 8], 20, "s20"),
            span(trace, [4u8; 8], 40, "s40"),
        ],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = SpanSegmentFetcher::new(Arc::clone(&backend));

    assert!(
        rlog_endpoints_for(&snapshot).len() >= 2,
        "fixture must genuinely partition into more than one slice"
    );

    // Independent local reference: plain scan, sorted in-test (never the merge
    // exec under test).
    let local = collect_plan(
        SpansTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            QueryAccounting::new(),
        )
        .plan(4)
        .expect("local plan"),
    )
    .await;
    let mut want = ts_and(&local, "start_ts", "name");
    want.sort();

    let client: Arc<dyn WorkerSliceClient> = Arc::new(SpanWorker {
        fetcher: fetcher.clone(),
    });
    let dist: Arc<dyn TableProvider> = Arc::new(
        SpansTableProvider::new(snapshot.clone(), TENANT, fetcher, QueryAccounting::new())
            .with_distributed_scan(rlog_endpoints_for(&snapshot), client),
    );
    let got = ts_and(&collect_distributed(dist).await, "start_ts", "name");

    assert_eq!(
        got, want,
        "the distributed output is the total-order merge of both slices; a slice-order concat would differ"
    );
    assert_eq!(
        got.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
        vec![10, 20, 30, 40],
        "the straddling trace's start_ts are globally sorted across slices, not slice-concatenated"
    );
}

#[tokio::test]
async fn distributed_spans_preserves_duplicate_rows() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    // Two byte-identical spans, one per shard: a retry after a lost ack.
    let dup = span([9u8; 16], [9u8; 8], 50, "dup");
    let s0 = write_rspan_segment(
        backend.as_ref(),
        "spans/dup-0.rspan",
        0,
        1,
        10,
        std::slice::from_ref(&dup),
    )
    .await;
    let s1 = write_rspan_segment(
        backend.as_ref(),
        "spans/dup-1.rspan",
        1,
        1,
        20,
        std::slice::from_ref(&dup),
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = SpanSegmentFetcher::new(Arc::clone(&backend));

    let local = collect_plan(
        SpansTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            QueryAccounting::new(),
        )
        .plan(4)
        .expect("local plan"),
    )
    .await;
    let mut want = ts_and(&local, "start_ts", "name");
    want.sort();

    let client: Arc<dyn WorkerSliceClient> = Arc::new(SpanWorker {
        fetcher: fetcher.clone(),
    });
    let dist: Arc<dyn TableProvider> = Arc::new(
        SpansTableProvider::new(snapshot.clone(), TENANT, fetcher, QueryAccounting::new())
            .with_distributed_scan(rlog_endpoints_for(&snapshot), client),
    );
    let mut got = ts_and(&collect_distributed(dist).await, "start_ts", "name");
    got.sort();

    assert_eq!(
        got, want,
        "spans distributed multiset equals local multiset"
    );
    assert_eq!(
        got,
        vec![(50, "dup".to_string()), (50, "dup".to_string())],
        "both byte-identical spans survive; a reintroduced dedup would collapse them to one"
    );
}

#[tokio::test]
async fn distributed_spans_plan_merges_without_dedup() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let s0 = write_rspan_segment(
        backend.as_ref(),
        "spans/shape-0.rspan",
        0,
        1,
        10,
        &[span([1u8; 16], [1u8; 8], 10, "s10")],
    )
    .await;
    let s1 = write_rspan_segment(
        backend.as_ref(),
        "spans/shape-1.rspan",
        1,
        1,
        20,
        &[span([2u8; 16], [2u8; 8], 20, "s20")],
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let fetcher = SpanSegmentFetcher::new(Arc::clone(&backend));

    let client: Arc<dyn WorkerSliceClient> = Arc::new(SpanWorker {
        fetcher: fetcher.clone(),
    });
    let dist = SpansTableProvider::new(snapshot.clone(), TENANT, fetcher, QueryAccounting::new())
        .with_distributed_scan(rlog_endpoints_for(&snapshot), client);
    let ctx = SessionContext::new();
    let plan = dist
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("distributed scan");
    let text = displayable(plan.as_ref()).indent(true).to_string();

    assert!(
        text.contains("SortPreservingMergeExec"),
        "the spans merge is a SortPreservingMergeExec:\n{text}"
    );
    assert!(
        text.contains("DistributedSliceScanExec"),
        "over the fan-out slice scan:\n{text}"
    );
    // The load-bearing negative: spans have NO query-time dedup, so the plan must
    // never grow an RsegDedupExec (or any dedup node) above the merge. This is
    // trap #1 from the task, guarded directly.
    assert!(
        !text.to_lowercase().contains("dedup"),
        "spans have no query-time dedup; the merge must not introduce one:\n{text}"
    );
}

// ---------------------------------------------------------------------------
// #2755: the slice ticket carries the coordinator's pushdown
// ---------------------------------------------------------------------------
//
// The workers below take the pushdown the coordinator attached to each slice,
// send it through the real slice-ticket codec (encode under the slice key,
// decode back, as the Flight hop does), and build their fragment from what
// decoded. Each asserts the exact number of blocks the worker decoded.
//
// prove-the-test (worker_fragment_carries_the_trace_id_pushdown): passing
// `None` instead of the pushdown in `SpansTableProvider::scan`'s distributed
// branch (the pre-change coordinator), ignoring it in
// `worker_fragment_with_pushdown` (a fragment that drops the predicate), or
// leaving `trace_id` out of `SlicePushdown::spans` (time bounds only) each
// decodes all six blocks instead of three, and fails the `blocks_decoded`
// assertion first.

use ravel_rspan::RspanRangeReader;
use ravel_sql::{DeclaredColumn, DeclaredType, SlicePushdown};
use ravel_types::accounting::AccountedOp;

/// The slice ticket and pushdown as a worker receives them: encoded under the
/// slice key and decoded back.
fn over_the_wire(
    ticket: &FlightTicket,
    pushdown: Option<&SlicePushdown>,
) -> DFResult<(FlightTicket, Option<SlicePushdown>)> {
    let keys = SqlTicketKeys::from_file_keys([SQL_FILE_KEY])
        .ok_or_else(|| DataFusionError::Internal("no slice ticket key".into()))?;
    let bytes = keys
        .encode_with_pushdown(ticket, TicketSurface::Slice, pushdown)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    keys.decode_with_pushdown(&bytes, TicketSurface::Slice)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// One fragment a pushdown-aware worker ran: its plan, the phase accounting
/// its scan recorded into, and the pushdown it decoded from the ticket.
struct RanFragment {
    plan: Arc<dyn ExecutionPlan>,
    phases: PhaseAccounting,
    pushdown: Option<SlicePushdown>,
}

fn record_fragment(ran: &Mutex<Vec<RanFragment>>, fragment: RanFragment) -> DFResult<()> {
    ran.lock()
        .map_err(|_| DataFusionError::Internal("worker fragment list poisoned".into()))?
        .push(fragment);
    Ok(())
}

/// A spans worker that builds its fragment from the pushdown its slice ticket
/// carried and keeps every fragment it ran.
struct PushdownSpanWorker {
    fetcher: SpanSegmentFetcher,
    ran: Mutex<Vec<RanFragment>>,
}

impl std::fmt::Debug for PushdownSpanWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("PushdownSpanWorker")
    }
}

impl WorkerSliceClient for PushdownSpanWorker {
    fn fetch_slice(
        &self,
        location: &str,
        ticket: &FlightTicket,
        limit: Option<usize>,
        context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        self.fetch_slice_with_pushdown(location, ticket, None, limit, context)
    }

    fn fetch_slice_with_pushdown(
        &self,
        _location: &str,
        ticket: &FlightTicket,
        pushdown: Option<&SlicePushdown>,
        _limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let (ticket, pushdown) = over_the_wire(ticket, pushdown)?;
        let snapshot = ticket
            .snapshot()
            .map_err(|err| DataFusionError::Internal(err.to_string()))?;
        let target_partitions = snapshot.segments.len().max(1);
        let phases = PhaseAccounting::new();
        let plan = SpansTableProvider::new(
            snapshot,
            TENANT,
            self.fetcher.clone(),
            QueryAccounting::new(),
        )
        .with_phase_accounting(phases.clone())
        .worker_fragment_with_pushdown(target_partitions, pushdown.as_ref())?;
        record_fragment(
            &self.ran,
            RanFragment {
                plan: Arc::clone(&plan),
                phases,
                pushdown,
            },
        )?;
        execute_stream(plan, Arc::new(TaskContext::default()))
    }
}

/// A logs worker over `declared` that builds its fragment from the pushdown
/// its slice ticket carried and keeps every fragment it ran.
struct PushdownLogsWorker {
    fetcher: LogSegmentFetcher,
    declared: Vec<DeclaredColumn>,
    ran: Mutex<Vec<RanFragment>>,
}

impl std::fmt::Debug for PushdownLogsWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("PushdownLogsWorker")
    }
}

impl WorkerSliceClient for PushdownLogsWorker {
    fn fetch_slice(
        &self,
        location: &str,
        ticket: &FlightTicket,
        limit: Option<usize>,
        context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        self.fetch_slice_with_pushdown(location, ticket, None, limit, context)
    }

    fn fetch_slice_with_pushdown(
        &self,
        _location: &str,
        ticket: &FlightTicket,
        pushdown: Option<&SlicePushdown>,
        _limit: Option<usize>,
        _context: &Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let (ticket, pushdown) = over_the_wire(ticket, pushdown)?;
        let snapshot = ticket
            .snapshot()
            .map_err(|err| DataFusionError::Internal(err.to_string()))?;
        let target_partitions = snapshot.segments.len().max(1);
        let phases = PhaseAccounting::new();
        let plan = LogsTableProvider::new(snapshot, TENANT, self.fetcher.clone(), phases.clone())
            .with_declared_columns(self.declared.clone())
            .worker_fragment_with_pushdown(target_partitions, pushdown.as_ref())?;
        record_fragment(
            &self.ran,
            RanFragment {
                plan: Arc::clone(&plan),
                phases,
                pushdown,
            },
        )?;
        execute_stream(plan, Arc::new(TaskContext::default()))
    }
}

/// The byte length of the contiguous block run holding `trace` in the RSPAN
/// object `object`: exactly what a ranged trace read fetches as data.
fn trace_run_len(object: &[u8], trace: &[u8; 16]) -> u64 {
    let footer = ravel_rspan::open(object).expect("open footer");
    let desc = footer
        .section(ravel_rspan::footer::kind::SKIP_IDX)
        .expect("SKIP_IDX section");
    let skip = ravel_rspan::read_section(
        object,
        desc,
        ravel_rspan::footer::DEFAULT_MAX_SECTION_UNCOMP,
    )
    .expect("read SKIP_IDX");
    RspanRangeReader::from_sections(&footer, &skip)
        .expect("range reader")
        .trace_block_span(trace)
        .expect("trace block span")
        .expect("the trace is in the object")
        .byte_len()
}

fn rspan_block_count(object: &[u8]) -> u64 {
    ravel_rspan::open(object).expect("open footer").block_count
}

/// The probe-phase bytes a ranged trace read of `object` moves with a
/// `probe_len` tail probe, for a fixture where that read is exactly three
/// GETs: the probe, a footer chase, and a SKIP_IDX read. Asserts the geometry
/// that makes it three: the footer does not fit in the probe, and the SKIP_IDX
/// section lies wholly before the probe.
fn three_probe_get_bytes(object: &[u8], probe_len: u64) -> u64 {
    let size = object.len() as u64;
    let suffix = &object[object.len() - probe_len as usize..];
    let chase = match ravel_rspan::open_from_suffix(suffix, size).expect("probe holds the trailer")
    {
        ravel_rspan::SuffixOutcome::NeedRange { len, .. } => len,
        ravel_rspan::SuffixOutcome::Ready(_) => {
            panic!("fixture: the footer must not fit the probe")
        }
    };
    let footer = ravel_rspan::open(object).expect("open footer");
    let skip = footer
        .section(ravel_rspan::footer::kind::SKIP_IDX)
        .expect("SKIP_IDX section");
    assert!(
        skip.offset + skip.len <= size - probe_len,
        "fixture: SKIP_IDX lies before the probe, so it is a GET of its own"
    );
    probe_len + chase + skip.len
}

/// Run `sql` against `provider` registered as `table` in a plain session.
async fn run_sql(
    table: &str,
    provider: Arc<dyn TableProvider>,
    sql: &str,
) -> (Arc<dyn ExecutionPlan>, Vec<RecordBatch>) {
    let ctx = SessionContext::new();
    ctx.register_table(table, provider).expect("register table");
    let plan = ctx
        .sql(sql)
        .await
        .expect("statement plans")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .expect("statement runs");
    (plan, batches)
}

#[tokio::test]
async fn worker_fragment_carries_the_trace_id_pushdown() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let cfg = RspanConfig {
        block_target_records: 2,
        ..RspanConfig::default()
    };
    let before = [0x01u8; 16];
    let target = [0x05u8; 16];
    let after = [0x09u8; 16];
    let last = [0x0cu8; 16];
    // Two spans per block, sorted by trace id. Shard 0 holds blocks
    // [before][target][target][after], shard 1 holds [target][last], so the
    // target trace lives in two adjacent blocks of one object and one block of
    // the other: three of the six blocks.
    let (s0, obj0) = write_rspan_object(
        backend.as_ref(),
        "spans/pushdown-0.rspan",
        0,
        1,
        10,
        &[
            span(before, [1u8; 8], 10, "b10"),
            span(before, [2u8; 8], 11, "b11"),
            span(target, [1u8; 8], 20, "t20"),
            span(target, [2u8; 8], 21, "t21"),
            span(target, [3u8; 8], 22, "t22"),
            span(target, [4u8; 8], 23, "t23"),
            span(after, [1u8; 8], 30, "a30"),
            span(after, [2u8; 8], 31, "a31"),
        ],
        cfg,
    )
    .await;
    let (s1, obj1) = write_rspan_object(
        backend.as_ref(),
        "spans/pushdown-1.rspan",
        1,
        1,
        20,
        &[
            span(target, [5u8; 8], 40, "t40"),
            span(target, [6u8; 8], 41, "t41"),
            span(last, [1u8; 8], 50, "l50"),
            span(last, [2u8; 8], 51, "l51"),
        ],
        cfg,
    )
    .await;
    assert_eq!(
        rspan_block_count(&obj0),
        4,
        "fixture: four blocks in shard 0"
    );
    assert_eq!(
        rspan_block_count(&obj1),
        2,
        "fixture: two blocks in shard 1"
    );
    let run_bytes = trace_run_len(&obj0, &target) + trace_run_len(&obj1, &target);
    let whole_bytes = s0.object_size + s1.object_size;
    assert!(run_bytes < whole_bytes);

    let snapshot = rlog_snapshot(vec![s0, s1]);
    let endpoints = rlog_endpoints_for(&snapshot);
    let slices = endpoints.len();
    assert_eq!(slices, 2, "fixture: one slice per shard");

    let hex: String = target.iter().map(|b| format!("{b:02x}")).collect();
    let sql = format!(
        "SELECT start_ts, name FROM spans WHERE trace_id = X'{hex}' \
         AND start_ts >= arrow_cast(5, 'Timestamp(Nanosecond, None)') \
         AND start_ts <= arrow_cast(1000, 'Timestamp(Nanosecond, None)')"
    );

    // Independent single-node reference over the same objects.
    let fetcher = SpanSegmentFetcher::new(Arc::clone(&backend));
    let (_, local) = run_sql(
        "spans",
        Arc::new(SpansTableProvider::new(
            snapshot.clone(),
            TENANT,
            fetcher.clone(),
            QueryAccounting::new(),
        )),
        &sql,
    )
    .await;
    let mut want = ts_and(&local, "start_ts", "name");
    want.sort();
    assert_eq!(
        want,
        vec![
            (20, "t20".to_string()),
            (21, "t21".to_string()),
            (22, "t22".to_string()),
            (23, "t23".to_string()),
            (40, "t40".to_string()),
            (41, "t41".to_string()),
        ]
    );

    // The minimum probe, so the block runs are never inside the tail probe and
    // every data byte is a scan GET.
    let worker = Arc::new(PushdownSpanWorker {
        fetcher: fetcher.clone().with_trace_probe_bytes(64),
        ran: Mutex::new(Vec::new()),
    });
    let client: Arc<dyn WorkerSliceClient> = Arc::clone(&worker) as Arc<dyn WorkerSliceClient>;
    let (dist_plan, got) = run_sql(
        "spans",
        Arc::new(
            SpansTableProvider::new(snapshot, TENANT, fetcher, QueryAccounting::new())
                .with_distributed_scan(endpoints, client),
        ),
        &sql,
    )
    .await;
    let mut got = ts_and(&got, "start_ts", "name");
    got.sort();
    assert_eq!(got, want, "distributed rows equal single-node rows");

    let ran = std::mem::take(&mut *worker.ran.lock().expect("worker fragments"));
    assert_eq!(ran.len(), slices, "one fragment per slice");
    let blocks_decoded: usize = ran
        .iter()
        .map(|f| sum_metric(&f.plan, "SpansScanExec", "blocks_decoded"))
        .sum();
    assert_eq!(
        blocks_decoded, 3,
        "the workers decode only the three blocks holding the trace, of six"
    );
    let shown = displayable(dist_plan.as_ref()).indent(true).to_string();
    assert!(
        shown.contains("DistributedSliceScanExec") && shown.contains("pushdown=spans"),
        "the coordinator attaches a spans pushdown to its slices:\n{shown}"
    );
    for f in &ran {
        let carried = f
            .pushdown
            .as_ref()
            .and_then(SlicePushdown::as_spans)
            .expect("the ticket carried a spans pushdown");
        assert_eq!(carried.trace_id, Some(target));
        assert_eq!((carried.ts_lo, carried.ts_hi), (Some(5), Some(1000)));
        let text = displayable(f.plan.as_ref()).indent(true).to_string();
        assert!(
            text.contains("SpansScanExec: partitions=1, trace_id=true, ts=[5, 1000]"),
            "the worker scan reports the pushdown it received:\n{text}"
        );
    }

    let probe_gets: u64 = ran
        .iter()
        .map(|f| f.phases.snapshot().probe.s3_requests(AccountedOp::Get))
        .sum();
    let probe_bytes: u64 = ran
        .iter()
        .map(|f| f.phases.snapshot().probe.s3_bytes(AccountedOp::Get))
        .sum();
    let scan_gets: u64 = ran
        .iter()
        .map(|f| f.phases.snapshot().scan.s3_requests(AccountedOp::Get))
        .sum();
    let scan_bytes: u64 = ran
        .iter()
        .map(|f| f.phases.snapshot().scan.s3_bytes(AccountedOp::Get))
        .sum();
    // Per object: the 64-byte tail probe, a footer chase (the footer is longer
    // than the probe) and a SKIP_IDX read (the section lies before the probe).
    // No BLOOM read: the statement has no service_name or name predicate.
    assert_eq!(probe_gets, 6, "three probe GETs per object, two objects");
    assert_eq!(
        probe_bytes,
        three_probe_get_bytes(&obj0, 64) + three_probe_get_bytes(&obj1, 64),
        "probe bytes are each object's probe, footer chase and SKIP_IDX section"
    );
    assert_eq!(
        scan_gets, 2,
        "one scan GET per object, for its one block run"
    );
    assert_eq!(
        scan_bytes, run_bytes,
        "the scan phase moves exactly the two block runs, not the {whole_bytes} object bytes"
    );
}

#[tokio::test]
async fn worker_fragment_carries_the_declared_comparison_pushdown() {
    let store = Arc::new(MemoryStore::new());
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let res = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    let one_per_block = RlogConfig {
        block_target_records: 1,
        ..RlogConfig::default()
    };
    let records = |range: std::ops::RangeInclusive<i64>| -> Vec<LogRecord> {
        range
            .map(|ts| {
                log_record(
                    &res,
                    &[("status_code".to_string(), AttrValue::I64(ts * 100))],
                    ts,
                    &format!("body {ts}"),
                )
            })
            .collect()
    };
    // Twelve blocks, one record each; only ts 11 and 12 carry
    // status_code >= 1100, both in shard 1.
    let s0 = write_rlog_segment_with(
        backend.as_ref(),
        "logs/pushdown-0.rlog",
        0,
        1,
        10,
        &records(1..=6),
        one_per_block,
    )
    .await;
    let s1 = write_rlog_segment_with(
        backend.as_ref(),
        "logs/pushdown-1.rlog",
        1,
        1,
        20,
        &records(7..=12),
        one_per_block,
    )
    .await;
    let snapshot = rlog_snapshot(vec![s0, s1]);
    let endpoints = rlog_endpoints_for(&snapshot);
    let slices = endpoints.len();
    assert_eq!(slices, 2, "fixture: one slice per shard");
    let declared = vec![DeclaredColumn::new("status_code", DeclaredType::I64)];
    let sql = "SELECT ts, body FROM logs WHERE status_code >= 1100";

    let fetcher = LogSegmentFetcher::new(Arc::clone(&backend));
    let (_, local) = run_sql(
        "logs",
        Arc::new(
            LogsTableProvider::new(
                snapshot.clone(),
                TENANT,
                fetcher.clone(),
                PhaseAccounting::new(),
            )
            .with_declared_columns(declared.clone()),
        ),
        sql,
    )
    .await;
    let mut want = ts_and(&local, "ts", "body");
    want.sort();
    assert_eq!(
        want,
        vec![(11, "body 11".to_string()), (12, "body 12".to_string())]
    );

    let worker = Arc::new(PushdownLogsWorker {
        fetcher: fetcher.clone(),
        declared: declared.clone(),
        ran: Mutex::new(Vec::new()),
    });
    let client: Arc<dyn WorkerSliceClient> = Arc::clone(&worker) as Arc<dyn WorkerSliceClient>;
    let (dist_plan, got) = run_sql(
        "logs",
        Arc::new(
            LogsTableProvider::new(snapshot, TENANT, fetcher, PhaseAccounting::new())
                .with_declared_columns(declared)
                .with_distributed_scan(endpoints, client),
        ),
        sql,
    )
    .await;
    let mut got = ts_and(&got, "ts", "body");
    got.sort();
    assert_eq!(got, want, "distributed rows equal single-node rows");

    let ran = std::mem::take(&mut *worker.ran.lock().expect("worker fragments"));
    assert_eq!(ran.len(), slices, "one fragment per slice");
    let total = |name: &str| -> usize {
        ran.iter()
            .map(|f| sum_metric(&f.plan, "LogsScanExec", name))
            .sum()
    };
    assert_eq!(total("blocks_total"), 12);
    assert_eq!(
        total("blocks_scanned"),
        2,
        "the workers decode only the two blocks the declared comparison admits, of twelve"
    );
    let shown = displayable(dist_plan.as_ref()).indent(true).to_string();
    assert!(
        shown.contains("DistributedSliceScanExec") && shown.contains("pushdown=logs"),
        "the coordinator attaches a logs pushdown to its slices:\n{shown}"
    );
    for f in &ran {
        let carried = f
            .pushdown
            .as_ref()
            .and_then(SlicePushdown::as_logs)
            .expect("the ticket carried a logs pushdown");
        assert_eq!(carried.prune.len(), 1, "the one declared comparison");
        let text = displayable(f.plan.as_ref()).indent(true).to_string();
        assert!(
            text.contains("prune=1"),
            "the worker scan reports the prune arm it received:\n{text}"
        );
    }
}

// ---------------------------------------------------------------------------
// ADR-1689: the slice ticket is the capability
// ---------------------------------------------------------------------------
//
// These drive the real worker `DoGet` over a real tonic listener: the Flight
// service mounted as a gRPC server, dialed by the production
// `FlightWorkerSliceClient` (or, for the refusals, a raw Flight client that
// presents the exact bytes under test).
//
// prove-the-test (worker_do_get_carries_no_authorization_and_resolves_ticket_tenant):
// reinstating the pre-fix first line of `do_get_statement`,
// `let tenant = self.tenant(request.metadata())?;`, fails the test on its
// first role: the slice `DoGet` carries no credential, so `FlightAuth` refuses
// it and the fetch surfaces `unauthenticated` instead of the slice's rows.

/// A tenant the fixture segments were not written for. A slice minted for it
/// over those segments fails the scan's segment tenant check.
const OTHER_TENANT: TenantHash = TenantHash([0x5a; 16]);

/// The file key both the coordinator and the worker derive their SQL ticket
/// keys from in these tests.
const SQL_FILE_KEY: &[u8] = b"adr-1689 sql ticket file key";

/// A `FlightAuth` that counts every call. By default it holds no credential
/// at all and refuses every call, so a slice `DoGet` must never reach it;
/// [`CountingAuth::accepting`] resolves every call to one tenant instead, for
/// the client-path refusals that need a valid credential.
#[derive(Default)]
struct CountingAuth {
    calls: AtomicUsize,
    tenant: Option<TenantHash>,
}

impl CountingAuth {
    fn accepting(tenant: TenantHash) -> Self {
        CountingAuth {
            calls: AtomicUsize::new(0),
            tenant: Some(tenant),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(AtomicOrdering::SeqCst)
    }
}

impl FlightAuth for CountingAuth {
    fn tenant(&self, _metadata: &MetadataMap) -> Result<TenantHash, Status> {
        self.calls.fetch_add(1, AtomicOrdering::SeqCst);
        self.tenant
            .ok_or_else(|| Status::unauthenticated("invalid or missing tenant credentials"))
    }

    fn min_commit_tokens(
        &self,
        _metadata: &MetadataMap,
    ) -> Result<Vec<ravel_sql::MinCommitToken>, Status> {
        Ok(Vec::new())
    }

    fn audit_subject(
        &self,
        _metadata: &MetadataMap,
    ) -> Result<Option<ravel_sql::flight::AuditSubject>, Status> {
        self.calls.fetch_add(1, AtomicOrdering::SeqCst);
        Ok(None)
    }
}

/// Records the tenant every cost fold is attributed to. The slice fragment
/// folds its cost when its stream ends, so this names the tenant the slice
/// executed under.
#[derive(Default)]
struct TenantRecorder {
    tenants: Mutex<Vec<TenantHash>>,
    folded: Notify,
}

impl QueryCostRecorder for TenantRecorder {
    fn record(
        &self,
        _accounting: &QueryAccountingSnapshot,
        _estimate: &CostEstimate,
        tenant_hash: TenantHash,
        _workload_class: QueryWorkloadClass,
    ) {
        self.tenants.lock().expect("lock").push(tenant_hash);
        self.folded.notify_one();
    }
}

/// A worker Flight service mounted on a real listener, recording the metadata
/// keys of every request it receives.
struct SliceWorker {
    location: String,
    metadata_keys: Arc<Mutex<Vec<Vec<String>>>>,
    rejects: ravel_sql::SliceRejectCounters,
    shutdown: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl SliceWorker {
    async fn start(
        store: Arc<dyn ObjectStoreBackend>,
        auth: Arc<CountingAuth>,
        recorder: Arc<TenantRecorder>,
        clock: Arc<TestClock>,
        role: FlightListenerRole,
    ) -> Self {
        let catalog =
            Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
        let executor = Arc::new(SqlExecutor::new(
            catalog,
            SegmentFetcher::new(Arc::clone(&store)),
            LogSegmentFetcher::new(Arc::clone(&store)),
            ravel_sql::SpanSegmentFetcher::new(Arc::clone(&store)),
            SqlConfig::default(),
            1 << 30,
        ));
        let service = RavelFlightSqlService::new(
            executor,
            auth,
            clock as Arc<dyn FlightClock>,
            FlightSqlConfig {
                max_deadline: Duration::from_secs(30),
                ..FlightSqlConfig::default()
            },
            recorder,
            QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
        )
        .with_ticket_keys(SqlTicketKeys::from_file_key(SQL_FILE_KEY))
        .with_listener_role(role);
        let rejects = service.slice_reject_counters();

        let metadata_keys = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&metadata_keys);
        let server = FlightServiceServer::with_interceptor(service, move |req: Request<()>| {
            let keys = req
                .metadata()
                .keys()
                .map(|key| match key {
                    KeyRef::Ascii(key) => key.as_str().to_string(),
                    KeyRef::Binary(key) => key.as_str().to_string(),
                })
                .collect();
            log.lock().expect("lock").push(keys);
            Ok(req)
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (shutdown, rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(server)
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener),
                    async {
                        let _ = rx.await;
                    },
                )
                .await
                .expect("serve");
        });
        SliceWorker {
            location: format!("http://{addr}"),
            metadata_keys,
            rejects,
            shutdown,
            task,
        }
    }

    /// A Flight client over a fresh channel to this worker.
    async fn client(&self) -> FlightServiceClient<tonic::transport::Channel> {
        let channel = tonic::transport::Channel::from_shared(self.location.clone())
            .expect("valid location")
            .connect()
            .await
            .expect("connect");
        FlightServiceClient::new(channel)
    }

    /// `DoGet` exactly `ticket`, with no metadata, over a fresh channel.
    async fn raw_do_get(&self, ticket: Ticket) -> Result<Vec<RecordBatch>, Status> {
        self.raw_do_get_request(Request::new(ticket)).await
    }

    /// `DoGet` exactly `request`, metadata included, over a fresh channel.
    async fn raw_do_get_request(
        &self,
        request: Request<Ticket>,
    ) -> Result<Vec<RecordBatch>, Status> {
        let response = self.client().await.do_get(request).await?;
        let decoded = FlightRecordBatchStream::new_from_flight_data(
            response
                .into_inner()
                .map_err(|status| FlightError::Tonic(Box::new(status))),
        );
        decoded.try_collect().await.map_err(|err| match err {
            FlightError::Tonic(status) => *status,
            other => Status::internal(other.to_string()),
        })
    }

    async fn stop(self) {
        let _ = self.shutdown.send(());
        let _ = self.task.await;
    }
}

/// Wrap a ticket handle the way the coordinator does.
fn statement_handle_ticket(handle: Vec<u8>) -> Ticket {
    Ticket::new(
        TicketStatementQuery {
            statement_handle: handle.into(),
        }
        .as_any()
        .encode_to_vec(),
    )
}

/// The first slice of the two-shard fixture, minted for [`TENANT`].
fn first_slice_ticket(snapshot: &Snapshot) -> FlightTicket {
    let ticket = endpoints_for(snapshot)
        .into_iter()
        .next()
        .expect("the fixture has slices")
        .ticket;
    assert_eq!(ticket.slice_count, 2, "a slice ticket, not the whole set");
    assert_eq!(ticket.tenant, TENANT);
    ticket
}

/// Every column of `got` equals the matching column of `want`, and the row
/// counts agree. Schema-level metadata is not compared, since the Flight wire
/// may carry some the local plan does not.
fn assert_same_rows(got: &[RecordBatch], want: &[RecordBatch]) {
    let schema = internal_schema();
    let got = datafusion::arrow::compute::concat_batches(&schema, got).expect("concat got");
    let want = datafusion::arrow::compute::concat_batches(&schema, want).expect("concat want");
    assert!(want.num_rows() > 0, "the reference slice holds rows");
    assert_eq!(got.num_rows(), want.num_rows(), "row count");
    for i in 0..want.num_columns() {
        assert_eq!(
            got.column(i).to_data(),
            want.column(i).to_data(),
            "column {i} differs"
        );
    }
}

#[tokio::test]
async fn worker_do_get_carries_no_authorization_and_resolves_ticket_tenant() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let ticket = first_slice_ticket(&snapshot);

    // The reference: the same slice read by the in-process worker fragment.
    let context = Arc::new(TaskContext::default());
    let want: Vec<RecordBatch> = InProcessWorker::new(SegmentFetcher::new(Arc::clone(&backend)))
        .fetch_slice("in-process", &ticket, None, &context)
        .expect("reference stream")
        .try_collect()
        .await
        .expect("reference rows");

    // `Combined` is the role a process runs in until the server mounts the
    // dedicated listener; `SliceOnly` is that listener. Both serve the slice.
    for role in [FlightListenerRole::Combined, FlightListenerRole::SliceOnly] {
        let auth = Arc::new(CountingAuth::default());
        let recorder = Arc::new(TenantRecorder::default());
        let worker = SliceWorker::start(
            Arc::clone(&backend),
            Arc::clone(&auth),
            Arc::clone(&recorder),
            TestClock::at(NOW_NS),
            role,
        )
        .await;

        // The production coordinator client, keyed like the worker.
        let keys = SqlTicketKeys::from_file_key(SQL_FILE_KEY);
        let client = FlightWorkerSliceClient::new(
            *keys.mint_key(TicketSurface::Slice),
            None,
            Duration::from_secs(5),
        );
        let got: Vec<RecordBatch> = client
            .fetch_slice(&worker.location, &ticket, None, &context)
            .expect("slice stream")
            .try_collect()
            .await
            .unwrap_or_else(|err| panic!("{role:?}: the slice DoGet must succeed: {err}"));
        assert_same_rows(&got, &want);

        // The request carried no authorization metadata, and the worker never
        // asked `FlightAuth` for a tenant.
        let seen = worker.metadata_keys.lock().expect("lock").clone();
        assert_eq!(
            seen.len(),
            1,
            "{role:?}: exactly one request reached the worker"
        );
        assert!(
            !seen[0].iter().any(|key| key == TOKEN_KEY),
            "{role:?}: a slice DoGet must carry no authorization metadata, saw {:?}",
            seen[0]
        );
        assert_eq!(
            auth.calls(),
            0,
            "{role:?}: neither FlightAuth::tenant nor FlightAuth::audit_subject is called"
        );

        // The slice executed under the ticket's tenant: its cost is folded
        // against it, and the same segments minted for another tenant fail the
        // scan's segment tenant check rather than being served.
        tokio::time::timeout(Duration::from_secs(5), recorder.folded.notified())
            .await
            .expect("the slice folds its cost when its stream ends");
        assert_eq!(
            *recorder.tenants.lock().expect("lock"),
            vec![TENANT],
            "{role:?}: the slice runs under the ticket's tenant"
        );
        let foreign = FlightTicket {
            tenant: OTHER_TENANT,
            ..ticket.clone()
        };
        let err = client
            .fetch_slice(&worker.location, &foreign, None, &context)
            .expect("slice stream")
            .try_collect::<Vec<RecordBatch>>()
            .await
            .expect_err("segments written for TENANT are not served as OTHER_TENANT");
        assert!(
            err.to_string()
                .contains("stored data failed integrity validation"),
            "{role:?}: {err}"
        );
        assert_eq!(
            worker.rejects.by_reason(),
            [
                ("missing", 0),
                ("bad_mac", 0),
                ("expired", 0),
                ("wrong_surface", 0)
            ],
            "{role:?}: a valid slice is not a reject"
        );

        // Control: the interceptor does see an authorization header when one is
        // sent, so the absence above is not an artifact of the recording.
        let mut control = Request::new(statement_handle_ticket(Vec::new()));
        insert(control.metadata_mut(), TOKEN_KEY, "a-client-token");
        let channel = tonic::transport::Channel::from_shared(worker.location.clone())
            .expect("valid location")
            .connect()
            .await
            .expect("connect");
        let _ = FlightServiceClient::new(channel).do_get(control).await;
        let seen = worker.metadata_keys.lock().expect("lock").clone();
        assert!(
            seen.last()
                .is_some_and(|keys| keys.iter().any(|key| key == TOKEN_KEY)),
            "the recording sees authorization metadata when it is sent"
        );

        worker.stop().await;
    }
}

#[tokio::test]
async fn worker_do_get_refuses_bad_expired_wrong_surface_and_missing_slice_tickets() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let keys = SqlTicketKeys::from_file_key(SQL_FILE_KEY);
    let slice = first_slice_ticket(&snapshot);
    let whole_set = FlightTicket {
        slice_index: 0,
        slice_count: 1,
        ..slice.clone()
    };

    struct Case {
        name: &'static str,
        role: FlightListenerRole,
        handle: Vec<u8>,
        /// How far past the ticket's deadline to move the injected clock.
        advance_ns: i64,
        reason: SliceReject,
        code: tonic::Code,
    }
    let cases = [
        Case {
            name: "a slice ticket MAC'd under a key the worker does not hold",
            role: FlightListenerRole::SliceOnly,
            handle: SqlTicketKeys::from_file_key(b"another cluster's key")
                .encode(&slice, TicketSurface::Slice)
                .expect("encode"),
            advance_ns: 0,
            reason: SliceReject::BadMac,
            code: tonic::Code::Unauthenticated,
        },
        Case {
            name: "a valid slice ticket redeemed after its deadline",
            role: FlightListenerRole::SliceOnly,
            handle: keys.encode(&slice, TicketSurface::Slice).expect("encode"),
            advance_ns: slice.deadline_ns - NOW_NS,
            reason: SliceReject::Expired,
            code: tonic::Code::Unauthenticated,
        },
        Case {
            name: "a client whole-set ticket presented as a slice",
            role: FlightListenerRole::SliceOnly,
            handle: keys
                .encode(&whole_set, TicketSurface::Client)
                .expect("encode"),
            advance_ns: 0,
            reason: SliceReject::WrongSurface,
            code: tonic::Code::PermissionDenied,
        },
        Case {
            name: "a slice DoGet with no ticket",
            role: FlightListenerRole::SliceOnly,
            handle: Vec::new(),
            advance_ns: 0,
            reason: SliceReject::Missing,
            code: tonic::Code::Unauthenticated,
        },
        Case {
            name: "a valid slice ticket on a listener that serves no slices",
            role: FlightListenerRole::ClientOnly,
            handle: keys.encode(&slice, TicketSurface::Slice).expect("encode"),
            advance_ns: 0,
            reason: SliceReject::WrongSurface,
            code: tonic::Code::PermissionDenied,
        },
        Case {
            name: "an expired slice ticket on the combined listener",
            role: FlightListenerRole::Combined,
            handle: keys.encode(&slice, TicketSurface::Slice).expect("encode"),
            advance_ns: slice.deadline_ns - NOW_NS,
            reason: SliceReject::Expired,
            code: tonic::Code::Unauthenticated,
        },
    ];

    for case in cases {
        let auth = Arc::new(CountingAuth::default());
        let clock = TestClock::at(NOW_NS);
        let worker = SliceWorker::start(
            Arc::clone(&backend),
            Arc::clone(&auth),
            Arc::new(TenantRecorder::default()),
            Arc::clone(&clock),
            case.role,
        )
        .await;
        clock.advance(case.advance_ns);

        let before = worker.rejects.by_reason();
        let status = worker
            .raw_do_get(statement_handle_ticket(case.handle))
            .await
            .expect_err(case.name);
        assert_eq!(status.code(), case.code, "{}: {status:?}", case.name);
        assert_eq!(
            status.message(),
            format!("slice fetch rejected: {}", case.reason.reason()),
            "{}",
            case.name
        );
        let after = worker.rejects.by_reason();
        for ((label, was), (_, now)) in before.iter().zip(after.iter()) {
            let want = u64::from(*label == case.reason.reason());
            assert_eq!(
                now - was,
                want,
                "{}: the {label} counter moved by {} (want {want})",
                case.name,
                now - was
            );
        }
        assert_eq!(
            auth.calls(),
            0,
            "{}: FlightAuth is never consulted",
            case.name
        );
        worker.stop().await;
    }

    // On the combined listener a ticket that verifies under no key is a client
    // ticket, as before ADR-1689: the credential check answers first, and no
    // slice reject is counted.
    let auth = Arc::new(CountingAuth::default());
    let worker = SliceWorker::start(
        Arc::clone(&backend),
        Arc::clone(&auth),
        Arc::new(TenantRecorder::default()),
        TestClock::at(NOW_NS),
        FlightListenerRole::Combined,
    )
    .await;
    let forged = SqlTicketKeys::from_file_key(b"another cluster's key")
        .encode(&slice, TicketSurface::Slice)
        .expect("encode");
    let status = worker
        .raw_do_get(statement_handle_ticket(forged))
        .await
        .expect_err("a forged ticket is refused");
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
    assert_eq!(auth.calls(), 1, "the client path resolved the credential");
    assert_eq!(
        worker.rejects.by_reason().map(|(_, count)| count),
        [0, 0, 0, 0],
        "an unattributable ticket counts no slice reject"
    );
    worker.stop().await;
}

/// Assert `status` is `code` with exactly `message`.
fn assert_refused(status: &Status, code: tonic::Code, message: &str, what: &str) {
    assert_eq!(status.code(), code, "{what}: {status:?}");
    assert_eq!(status.message(), message, "{what}");
}

// prove-the-test (slice_only_listener_refuses_client_methods): deleting the
// `if !self.listener_role.serves_clients()` block at the top of
// `RavelFlightSqlService::tenant` fails this test at its first `expect_err`:
// the accepting credential then resolves, and the slice listener answers the
// client `GetFlightInfo` with a FlightInfo carrying a minted client ticket.
#[tokio::test]
async fn slice_only_listener_refuses_client_methods() {
    const REFUSAL: &str = "this listener serves SQL slice fetches only";
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let keys = SqlTicketKeys::from_file_key(SQL_FILE_KEY);
    let whole_set = FlightTicket {
        slice_index: 0,
        slice_count: 1,
        ..first_slice_ticket(&snapshot)
    };

    // A credential that resolves: the refusal must come from the listener
    // role, not from a failed credential.
    let auth = Arc::new(CountingAuth::accepting(TENANT));
    let worker = SliceWorker::start(
        backend,
        Arc::clone(&auth),
        Arc::new(TenantRecorder::default()),
        TestClock::at(NOW_NS),
        FlightListenerRole::SliceOnly,
    )
    .await;

    let sql = "SELECT * FROM samples";
    let mut request = Request::new(FlightDescriptor::new_cmd(
        CommandStatementQuery {
            query: sql.to_string(),
            transaction_id: None,
        }
        .as_any()
        .encode_to_vec(),
    ));
    insert(request.metadata_mut(), TOKEN_KEY, "a-client-token");
    window_metadata(request.metadata_mut());
    let status = worker
        .client()
        .await
        .get_flight_info(request)
        .await
        .expect_err("a client GetFlightInfo is refused on the slice listener");
    assert_refused(
        &status,
        tonic::Code::PermissionDenied,
        REFUSAL,
        "GetFlightInfo(statement)",
    );

    let mut request = Request::new(FlightDescriptor::new_cmd(
        CommandGetCatalogs {}.as_any().encode_to_vec(),
    ));
    insert(request.metadata_mut(), TOKEN_KEY, "a-client-token");
    let status = worker
        .client()
        .await
        .get_flight_info(request)
        .await
        .expect_err("a client metadata GetFlightInfo is refused on the slice listener");
    assert_refused(
        &status,
        tonic::Code::PermissionDenied,
        REFUSAL,
        "GetFlightInfo(catalogs)",
    );

    let mut request = Request::new(Ticket::new(CommandGetCatalogs {}.as_any().encode_to_vec()));
    insert(request.metadata_mut(), TOKEN_KEY, "a-client-token");
    let status = worker
        .raw_do_get_request(request)
        .await
        .expect_err("a client metadata DoGet is refused on the slice listener");
    assert_refused(
        &status,
        tonic::Code::PermissionDenied,
        REFUSAL,
        "DoGet(catalogs)",
    );
    assert_eq!(
        auth.calls(),
        0,
        "the listener role refuses before the credential is resolved"
    );

    // A client whole-set statement DoGet with a valid credential never reaches
    // the client path here: the slice listener verifies every statement ticket
    // as a capability, and a client-key ticket is the wrong surface.
    let mut request = Request::new(statement_handle_ticket(
        keys.encode(&whole_set, TicketSurface::Client)
            .expect("encode"),
    ));
    insert(request.metadata_mut(), TOKEN_KEY, "a-client-token");
    let status = worker
        .raw_do_get_request(request)
        .await
        .expect_err("a client whole-set DoGet is refused on the slice listener");
    assert_refused(
        &status,
        tonic::Code::PermissionDenied,
        "slice fetch rejected: wrong_surface",
        "DoGet(whole-set statement)",
    );
    assert_eq!(auth.calls(), 0, "FlightAuth is never consulted");
    assert_eq!(
        worker.rejects.by_reason().map(|(_, count)| count),
        [0, 0, 0, 1],
        "only the whole-set DoGet counts, as wrong_surface"
    );
    worker.stop().await;
}

// prove-the-test (client_key_ticket_claiming_a_slice_is_wrong_surface):
// deleting the `if decoded.slice_count > 1` branch in `do_get_statement`
// fails this test on its first role: the credential resolves to the ticket's
// own tenant, so the ticket runs as a whole-set statement and answers
// `invalid_argument` ("the SQL request contains no statement") instead of the
// typed wrong_surface refusal.
#[tokio::test]
async fn client_key_ticket_claiming_a_slice_is_wrong_surface() {
    let (store, snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let keys = SqlTicketKeys::from_file_key(SQL_FILE_KEY);
    let slice = first_slice_ticket(&snapshot);
    let handle = keys.encode(&slice, TicketSurface::Client).expect("encode");

    for role in [FlightListenerRole::Combined, FlightListenerRole::ClientOnly] {
        let auth = Arc::new(CountingAuth::accepting(TENANT));
        let worker = SliceWorker::start(
            Arc::clone(&backend),
            Arc::clone(&auth),
            Arc::new(TenantRecorder::default()),
            TestClock::at(NOW_NS),
            role,
        )
        .await;
        let mut request = Request::new(statement_handle_ticket(handle.clone()));
        insert(request.metadata_mut(), TOKEN_KEY, "a-client-token");
        let status = worker
            .raw_do_get_request(request)
            .await
            .expect_err("a client-key ticket claiming a slice is refused");
        assert_refused(
            &status,
            tonic::Code::PermissionDenied,
            "slice fetch rejected: wrong_surface",
            &format!("{role:?}"),
        );
        assert_eq!(
            auth.calls(),
            1,
            "{role:?}: the client path resolved the credential first"
        );
        assert_eq!(
            worker.rejects.by_reason().map(|(_, count)| count),
            [0, 0, 0, 1],
            "{role:?}: exactly one wrong_surface reject"
        );
        worker.stop().await;
    }
}

// prove-the-test (slice_only_listener_refuses_a_non_sql_ticket_as_missing):
// deleting the `SliceOnly` branch of `do_get_fallback` fails this test: the
// slice listener then answers `unimplemented`, as the combined listener does.
#[tokio::test]
async fn slice_only_listener_refuses_a_non_sql_ticket_as_missing() {
    let (store, _snapshot) = two_shard_snapshot().await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let type_url = "type.googleapis.com/ravel.test.NotAFlightSqlCommand";
    let ticket = Ticket::new(
        arrow_flight::sql::Any {
            type_url: type_url.to_string(),
            value: Vec::new().into(),
        }
        .encode_to_vec(),
    );

    for (role, code, message, missing) in [
        (
            FlightListenerRole::SliceOnly,
            tonic::Code::Unauthenticated,
            "slice fetch rejected: missing".to_string(),
            1,
        ),
        (
            FlightListenerRole::Combined,
            tonic::Code::Unimplemented,
            format!("do_get: The defined request is invalid: {type_url}"),
            0,
        ),
    ] {
        let auth = Arc::new(CountingAuth::default());
        let worker = SliceWorker::start(
            Arc::clone(&backend),
            Arc::clone(&auth),
            Arc::new(TenantRecorder::default()),
            TestClock::at(NOW_NS),
            role,
        )
        .await;
        let status = worker
            .raw_do_get(ticket.clone())
            .await
            .expect_err("a ticket that is no Flight SQL command is refused");
        assert_refused(&status, code, &message, &format!("{role:?}"));
        assert_eq!(
            worker.rejects.by_reason().map(|(_, count)| count),
            [missing, 0, 0, 0],
            "{role:?}: the missing counter"
        );
        assert_eq!(auth.calls(), 0, "{role:?}: FlightAuth is never consulted");
        worker.stop().await;
    }
}

// prove-the-test (explicit_ticket_keys_win_over_shared_key_in_either_order):
// making `with_distributed_scan` apply `shared_ticket_key` unconditionally
// again fails the keys-first order: its client key is the shared one.
#[tokio::test]
async fn explicit_ticket_keys_win_over_shared_key_in_either_order() {
    let explicit = SqlTicketKeys::from_file_key(SQL_FILE_KEY);
    let shared_key = [0x3c; 32];
    let shared = SqlTicketKeys::from_file_key(&shared_key);
    assert_ne!(
        explicit.mint_key(TicketSurface::Client),
        shared.mint_key(TicketSurface::Client),
        "the two key sets differ, so the assertions below can tell them apart"
    );
    let config = || DistributedFlightConfig {
        shared_ticket_key: Some(shared_key),
        ..two_worker_config()
    };

    let (service, _, _) = service_over_two_shards().await;
    let keys_first = service
        .with_ticket_keys(SqlTicketKeys::from_file_key(SQL_FILE_KEY))
        .with_distributed_scan(config());
    let (service, _, _) = service_over_two_shards().await;
    let scan_first = service
        .with_distributed_scan(config())
        .with_ticket_keys(SqlTicketKeys::from_file_key(SQL_FILE_KEY));
    for (order, service) in [("keys first", &keys_first), ("scan first", &scan_first)] {
        assert_eq!(
            service.ticket_key(),
            explicit.mint_key(TicketSurface::Client),
            "{order}: the client key is the explicit one"
        );
        assert_eq!(
            service.slice_ticket_key(),
            explicit.mint_key(TicketSurface::Slice),
            "{order}: the slice key is the explicit one"
        );
    }

    // Control: without explicit keys the shared key is installed.
    let (service, _, _) = service_over_two_shards().await;
    let shared_only = service.with_distributed_scan(config());
    assert_eq!(
        shared_only.slice_ticket_key(),
        shared.mint_key(TicketSurface::Slice),
        "the shared key replaces the per-process keys"
    );
}
