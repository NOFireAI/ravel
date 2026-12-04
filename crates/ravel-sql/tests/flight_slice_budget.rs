#![cfg(feature = "flight-sql")]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::too_many_arguments)]

//! Issue #4805 (ADR-4802, SQL track item 1): a distributed SQL slice runs
//! under the coordinator's byte, request and segment limits, clamped by the
//! worker's own, and a worker's refusal under one of the caps reaches the
//! Flight SQL client typed, with no re-dispatch and no coordinator-local read.
//!
//! The fixture is the two-shard fixture of `flight_statement_figures.rs`
//! (five rows, one cross-shard duplicate, four after the dedup), published
//! under metric names found nowhere else. The workers are real Flight
//! services on real listeners, so every slice goes through
//! `FlightWorkerSliceClient` over the wire.

use crate::util;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::CommandStatementQuery;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::{FlightDescriptor, Ticket};
use datafusion::arrow::array::{Float64Array, Int64Array};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use futures::{StreamExt, TryStreamExt};
use ravel_catalog::{Catalog, CatalogConfig, Snapshot};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::distrib::partition::DistribThresholds;
use ravel_query::{
    ByteLimit, EngineConfig, LogSegmentFetcher, QueryAdmissionController, QueryConcurrencyLimit,
    RequestBudgets, RequestLimit, SegmentFetcher,
};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_sql::{
    DistributedFlightConfig, FlightClock, FlightListenerRole, FlightSqlConfig, FlightTicket,
    FlightWorkerSliceClient, RavelFlightSqlService, SegmentPin, SqlConfig, SqlError, SqlExecutor,
    SqlTicketKeys, StaticWorkerEndpoints, TicketSurface, WorkerSliceClient,
};
use ravel_types::accounting::{NoopQueryCostRecorder, QueryAccounting};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};
use tonic::{Code, Request, Status};
use uuid::Uuid;

use util::NOW_NS;
use util::flight_harness::{
    TOKEN_KEY, TestAuth, TestClock, insert, statement_ticket, window_metadata,
};

const TENANT: &str = "slice-budget-tenant";
const SQL: &str = "SELECT sum(value), count(*) FROM samples";
const METRIC_A: &str = "zzslicebudgeta";
const METRIC_B: &str = "zzslicebudgetb";
const FILE_KEY: &[u8] = b"issue 4805 slice budget file key";
const BYTES_PREFIX: &str = "query scanned too many bytes: ";
/// How long a leg waits for a condition it polls, at 10 ms per poll.
const POLL_BOUND: Duration = Duration::from_secs(5);

fn labels_for(metric: &str) -> LabelSet {
    LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: metric.to_string(),
    }])
    .expect("valid labels")
}

/// Write one real RSEG segment holding `series` on `shard` and publish its
/// commit record, so a `shard_count`-aware catalog resolves it.
async fn publish_on_shard(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    shard: u32,
    created_unix_ns: i64,
    series: &[(&str, &[(i64, f64)])],
) {
    let tenant_hash = tenant.hash();
    let inputs = series
        .iter()
        .map(|(metric, samples)| SeriesInput {
            series_id: SeriesId::compute(tenant, metric, &labels_for(metric)).expect("series id"),
            labels: labels_for(metric),
            samples: samples
                .iter()
                .map(|(ts_ns, value)| Sample {
                    ts_ns: *ts_ns,
                    value: *value,
                })
                .collect(),
        })
        .collect();
    let writer_id = Uuid::from_u128(4_805 + u128::from(shard));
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

/// Shard 0: A at 100 and 200, B at 150. Shard 1, written later: A at 100
/// (the cross-shard duplicate, which wins) and 300. Five rows, four after the
/// dedup: sum 111 + 2 + 3 + 7.5 = 123.5.
async fn publish_fixture(store: &dyn ObjectStoreBackend, tenant: &TenantId) {
    publish_on_shard(
        store,
        tenant,
        0,
        10,
        &[
            (METRIC_A, &[(100, 1.0), (200, 2.0)]),
            (METRIC_B, &[(150, 7.5)]),
        ],
    )
    .await;
    publish_on_shard(
        store,
        tenant,
        1,
        20,
        &[(METRIC_A, &[(100, 111.0), (300, 3.0)])],
    )
    .await;
}

async fn fixture_store(tenant: &TenantId) -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref(), tenant).await;
    store
}

/// A `FaultStore` over its own `MemoryStore` holding the same fixture, with a
/// hold on the `.rseg` GETs that fire on `occurrence`.
async fn held_fixture_store(
    tenant: &TenantId,
    occurrence: Occurrence,
) -> (Arc<dyn ObjectStoreBackend>, GateHandle) {
    let faulty = FaultStore::new(MemoryStore::new(), FaultPlan::empty());
    publish_fixture(&faulty, tenant).await;
    let gate = faulty.hold(Op::Get, Some(".rseg".to_string()), occurrence);
    (Arc::new(faulty), gate)
}

fn executor(store: &Arc<dyn ObjectStoreBackend>, config: SqlConfig) -> Arc<SqlExecutor> {
    let catalog_config = CatalogConfig {
        shard_count: 2,
        ..CatalogConfig::default()
    };
    let catalog = Arc::new(Catalog::new(Arc::clone(store), catalog_config).expect("catalog"));
    Arc::new(SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(store)),
        LogSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(store)),
        config,
        1 << 30,
    ))
}

/// The snapshot `store` resolves for the fixture window.
async fn resolved(store: &Arc<dyn ObjectStoreBackend>, tenant: &TenantId) -> Snapshot {
    let (snapshot, _) = executor(store, SqlConfig::default())
        .resolve_snapshot(tenant.hash(), &util::request(SQL), &QueryAccounting::new())
        .await
        .expect("resolve");
    snapshot
}

/// `(data key, content hash)` of every segment `store` resolves, sorted.
async fn data_objects(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
) -> Vec<(String, [u8; 32])> {
    let mut objects: Vec<(String, [u8; 32])> = resolved(store, tenant)
        .await
        .segments
        .iter()
        .map(|segment| (segment.data_object_key.clone(), segment.content_hash))
        .collect();
    objects.sort();
    objects
}

/// A Flight SQL service over `store` without distribution, its executor built
/// with `config`.
fn flight_service_with(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    clock: &Arc<TestClock>,
    config: SqlConfig,
    admission: Arc<QueryAdmissionController>,
) -> RavelFlightSqlService {
    RavelFlightSqlService::new(
        executor(store, config),
        TestAuth::new(&[(TENANT, tenant)]),
        Arc::clone(clock) as Arc<dyn FlightClock>,
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        admission,
    )
    .with_ticket_keys(SqlTicketKeys::from_file_key(FILE_KEY))
}

fn unlimited() -> Arc<QueryAdmissionController> {
    QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited)
}

/// A worker Flight service on a real listener, keyed like the coordinator,
/// counting the requests it receives and keeping its admission controller so
/// a leg can read the permits it holds.
struct SliceWorker {
    location: String,
    requests: Arc<AtomicU64>,
    admission: Arc<QueryAdmissionController>,
    shutdown: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl SliceWorker {
    async fn start(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant: &TenantId,
        config: SqlConfig,
    ) -> Self {
        let admission = unlimited();
        let service = flight_service_with(
            store,
            tenant,
            &TestClock::at(NOW_NS),
            config,
            Arc::clone(&admission),
        )
        .with_listener_role(FlightListenerRole::SliceOnly);
        let requests = Arc::new(AtomicU64::new(0));
        let counted = Arc::clone(&requests);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (shutdown, rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(FlightServiceServer::with_interceptor(
                    service,
                    move |request: Request<()>| {
                        counted.fetch_add(1, Ordering::SeqCst);
                        Ok(request)
                    },
                ))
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
            requests,
            admission,
            shutdown,
            task,
        }
    }

    fn requests(&self) -> u64 {
        self.requests.load(Ordering::SeqCst)
    }

    async fn stop(self) {
        let _ = self.shutdown.send(());
        let _ = self.task.await;
    }
}

/// The coordinator over `locations`: the gate trips at two segments, and the
/// two shards slice one per location, slice `k` on `locations[k % 2]`.
fn coordinator_at(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    clock: &Arc<TestClock>,
    locations: Vec<String>,
    config: SqlConfig,
) -> RavelFlightSqlService {
    flight_service_with(store, tenant, clock, config, unlimited())
        .with_distributed_scan(distrib_config(locations))
}

fn coordinator_with(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    clock: &Arc<TestClock>,
    workers: &[&SliceWorker],
    config: SqlConfig,
) -> RavelFlightSqlService {
    coordinator_at(
        store,
        tenant,
        clock,
        workers
            .iter()
            .map(|worker| worker.location.clone())
            .collect(),
        config,
    )
}

fn distrib_config(locations: Vec<String>) -> DistributedFlightConfig {
    DistributedFlightConfig {
        workers: Arc::new(StaticWorkerEndpoints::new(locations)),
        thresholds: DistribThresholds {
            min_store_bytes: 0,
            min_segments: 2,
            max_parallel_slices: 8,
        },
        shared_ticket_key: None,
    }
}

/// `SqlConfig::default()` with `engine` replaced by `engine(defaults)`.
fn with_engine(engine: impl FnOnce(EngineConfig) -> EngineConfig) -> SqlConfig {
    let config = SqlConfig::default();
    SqlConfig {
        engine: engine(config.engine.clone()),
        ..config
    }
}

/// The limit that refuses any slice at its first fetch.
fn one_byte() -> SqlConfig {
    with_engine(|engine| EngineConfig {
        max_bytes_scanned: ByteLimit::Bounded(1),
        ..engine
    })
}

/// A client ticket for the statement, `timeout_s` riding `x-ravel-timeout`
/// when given.
async fn ticket(service: &RavelFlightSqlService, timeout_s: Option<&str>) -> Ticket {
    let mut req = Request::new(FlightDescriptor::new_cmd(SQL.as_bytes().to_vec()));
    insert(req.metadata_mut(), TOKEN_KEY, TENANT);
    window_metadata(req.metadata_mut());
    if let Some(timeout) = timeout_s {
        insert(req.metadata_mut(), ravel_sql::flight::TIMEOUT_KEY, timeout);
    }
    let info = service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: SQL.to_string(),
                transaction_id: None,
            },
            req,
        )
        .await
        .expect("get_flight_info")
        .into_inner();
    let [endpoint] = info.endpoint.as_slice() else {
        panic!("one client endpoint");
    };
    endpoint.ticket.clone().expect("endpoint ticket")
}

/// A `DoGet` of `ticket`, decoded to batches.
async fn do_get(
    service: &RavelFlightSqlService,
    ticket: &Ticket,
) -> Result<FlightRecordBatchStream, Status> {
    let mut request = Request::new(ticket.clone());
    insert(request.metadata_mut(), TOKEN_KEY, TENANT);
    let response = service
        .do_get_statement(statement_ticket(ticket), request)
        .await?;
    Ok(FlightRecordBatchStream::new_from_flight_data(
        response
            .into_inner()
            .map_err(|status| FlightError::Tonic(Box::new(status))),
    ))
}

/// `(sum bits, count)` of the statement's one row.
fn sum_count(batches: &[RecordBatch]) -> (u64, i64) {
    let [batch] = batches else {
        panic!("one batch, got {}", batches.len());
    };
    let sum = batch
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("sum f64")
        .value(0);
    let count = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count i64")
        .value(0);
    (sum.to_bits(), count)
}

/// The status a `DoGet` of `ticket` fails with, from the call or from the
/// first item of its stream; `Err` describes the batch that reached the client
/// first instead.
async fn refusal(service: &RavelFlightSqlService, ticket: &Ticket) -> Result<Status, String> {
    let mut stream = match do_get(service, ticket).await {
        Err(status) => return Ok(status),
        Ok(stream) => stream,
    };
    match stream.next().await {
        Some(Err(FlightError::Tonic(status))) => Ok(*status),
        Some(Err(other)) => panic!("the stream failed without a status: {other}"),
        Some(Ok(batch)) => Err(format!(
            "a batch reached the client before any refusal: (sum bits, count) {:?}, the full \
             answer is {:?}",
            sum_count(std::slice::from_ref(&batch)),
            (123.5_f64.to_bits(), 4)
        )),
        None => panic!("the stream ended with neither a batch nor a refusal"),
    }
}

/// [`refusal`], failing the leg with each worker's request count when a batch
/// reached the client first.
async fn refused(
    service: &RavelFlightSqlService,
    ticket: &Ticket,
    workers: &[&SliceWorker],
) -> Status {
    refusal(service, ticket)
        .await
        .unwrap_or_else(|answer| panic!("{answer}; {}", requests_of(workers)))
}

fn requests_of(workers: &[&SliceWorker]) -> String {
    let counts: Vec<u64> = workers.iter().map(|worker| worker.requests()).collect();
    format!("requests per worker, roster order: {counts:?}")
}

/// `N` of a `FAILED_PRECONDITION` "query scanned too many bytes: N exceeds
/// max 1", which must be above 1.
fn one_byte_refusal(status: &Status) -> u64 {
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    let scanned = status
        .message()
        .strip_prefix(BYTES_PREFIX)
        .and_then(|rest| rest.strip_suffix(" exceeds max 1"))
        .unwrap_or_else(|| panic!("a one-byte refusal, got {:?}", status.message()));
    let scanned: u64 = scanned
        .parse()
        .unwrap_or_else(|err| panic!("{scanned:?} is an integer: {err}"));
    assert!(scanned > 1, "{status:?}");
    scanned
}

/// Poll `done` every 10 ms until it holds or [`POLL_BOUND`] passes.
async fn eventually(mut done: impl FnMut() -> bool) -> bool {
    let polls = POLL_BOUND.as_millis() / 10;
    for _ in 0..polls {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    done()
}

/// A port nothing listens on: bound once, then released.
fn refused_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    port
}

fn dead_location() -> String {
    format!("http://127.0.0.1:{}", refused_port())
}

/// T1: a worker's cap refusal reaches the client through the real
/// `do_get_statement` with its own status and message, the refused slice is
/// not re-dispatched, and the coordinator does not read it locally. Slice `k`
/// goes to roster entry `k % 2`, so A, first in the roster, serves exactly
/// one slice.
mod a_slice_refusal_is_typed_and_not_redispatched {
    use super::*;

    /// Every location refuses, the form ADR-0071 decision 1 describes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn leg_1_every_location_refuses() {
        let tenant = util::tenant_id(TENANT);
        let store = fixture_store(&tenant).await;
        let a = SliceWorker::start(&store, &tenant, one_byte()).await;
        let b = SliceWorker::start(&store, &tenant, one_byte()).await;
        let clock = TestClock::at(NOW_NS);
        let service = coordinator_with(&store, &tenant, &clock, &[&a, &b], one_byte());

        let status = refused(&service, &ticket(&service, None).await, &[&a, &b]).await;
        one_byte_refusal(&status);
        assert_eq!(a.requests(), 1, "A served its slice once: {status:?}");
        assert!(b.requests() <= 1, "B saw {} requests", b.requests());
        a.stop().await;
        b.stop().await;
    }

    /// One worker refuses; the other location and the coordinator could serve
    /// the slice, and neither is asked to.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn leg_2_one_worker_refuses() {
        let tenant = util::tenant_id(TENANT);
        let store = fixture_store(&tenant).await;
        let a = SliceWorker::start(&store, &tenant, one_byte()).await;
        let b = SliceWorker::start(&store, &tenant, SqlConfig::default()).await;
        let clock = TestClock::at(NOW_NS);
        let service = coordinator_with(&store, &tenant, &clock, &[&a, &b], SqlConfig::default());

        let status = refused(&service, &ticket(&service, None).await, &[&a, &b]).await;
        one_byte_refusal(&status);
        assert_eq!(a.requests(), 1, "A served its slice once: {status:?}");
        assert!(
            b.requests() <= 1,
            "B saw {} requests: the refused slice was re-dispatched",
            b.requests()
        );
        a.stop().await;
        b.stop().await;
    }

    /// The coordinator's limit rides the ticket: a coordinator whose request
    /// limit is 0 redeems a ticket a default coordinator minted, and the
    /// workers, both default, refuse under the carried limit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn leg_3_the_coordinators_limit_rides_the_ticket() {
        let tenant = util::tenant_id(TENANT);
        let store = fixture_store(&tenant).await;
        let a = SliceWorker::start(&store, &tenant, SqlConfig::default()).await;
        let b = SliceWorker::start(&store, &tenant, SqlConfig::default()).await;
        let clock = TestClock::at(NOW_NS);
        let minting = coordinator_with(&store, &tenant, &clock, &[&a, &b], SqlConfig::default());
        let client_ticket = ticket(&minting, None).await;
        let zero_requests = with_engine(|engine| EngineConfig {
            max_s3_requests: RequestLimit::Bounded(0),
            ..engine
        });
        let redeeming = coordinator_with(&store, &tenant, &clock, &[&a, &b], zero_requests);

        let status = refused(&redeeming, &client_ticket, &[&a, &b]).await;
        assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
        let issued = status
            .message()
            .strip_prefix("query issued ")
            .and_then(|rest| rest.strip_suffix(" S3 requests, exceeding the budget of 0"))
            .unwrap_or_else(|| panic!("a zero-request refusal, got {:?}", status.message()));
        let issued: u64 = issued
            .parse()
            .unwrap_or_else(|err| panic!("{issued:?} is an integer: {err}"));
        assert!(issued >= 1, "{status:?}");
        assert!(a.requests() <= 1, "A saw {} requests", a.requests());
        assert!(b.requests() <= 1, "B saw {} requests", b.requests());
        assert!(
            a.requests() + b.requests() >= 1,
            "a worker refused, not the redeeming coordinator's own DoGet path: {status:?}"
        );
        a.stop().await;
        b.stop().await;
    }

    /// A's refusal ends the statement while B's slice is still fetching: B's
    /// fetch is cancelled and both workers release their admission permits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn leg_4_the_other_slice_is_cancelled() {
        let tenant = util::tenant_id(TENANT);
        let store = fixture_store(&tenant).await;
        let (store_a, gate_a) = held_fixture_store(&tenant, Occurrence::Nth(1)).await;
        let (store_b, gate_b) = held_fixture_store(&tenant, Occurrence::Always).await;
        let want = data_objects(&store, &tenant).await;
        assert_eq!(want.len(), 2, "two segments, one per shard");
        assert_eq!(data_objects(&store_a, &tenant).await, want, "A's copy");
        assert_eq!(data_objects(&store_b, &tenant).await, want, "B's copy");
        let a = SliceWorker::start(&store_a, &tenant, one_byte()).await;
        let b = SliceWorker::start(&store_b, &tenant, SqlConfig::default()).await;
        let clock = TestClock::at(NOW_NS);
        let service = Arc::new(coordinator_with(
            &store,
            &tenant,
            &clock,
            &[&a, &b],
            SqlConfig::default(),
        ));
        let client_ticket = ticket(&service, Some("5")).await;

        let call = {
            let service = Arc::clone(&service);
            tokio::spawn(async move { refusal(&service, &client_ticket).await })
        };
        assert!(
            eventually(|| gate_a.held_count() == 1 && gate_b.held_count() == 1).await,
            "each worker holds one .rseg GET: A {}, B {}",
            gate_a.held_count(),
            gate_b.held_count()
        );
        let held = gate_a.held();
        let [held_a] = held.as_slice() else {
            panic!("A holds one call");
        };
        assert!(gate_a.release(*held_a), "A's held GET released");
        let status = call
            .await
            .expect("the DoGet task")
            .unwrap_or_else(|answer| panic!("{answer}; {}", requests_of(&[&a, &b])));
        one_byte_refusal(&status);
        assert!(
            eventually(|| a.admission.in_flight() == 0 && b.admission.in_flight() == 0).await,
            "both workers released their permits: A {}, B {}",
            a.admission.in_flight(),
            b.admission.in_flight()
        );
        assert_eq!(
            gate_b.held_count(),
            1,
            "B's held GET was never released, so its slice never finished"
        );
        assert_eq!(a.requests(), 1, "A served its slice once");
        assert_eq!(b.requests(), 1, "B served its own slice only");
        a.stop().await;
        b.stop().await;
    }

    /// Both remote steps fail to connect and the coordinator's own local read
    /// refuses under its byte limit: Step 4 surfaces that refusal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn leg_5_step_4_surfaces_the_local_reads_refusal() {
        let tenant = util::tenant_id(TENANT);
        let store = fixture_store(&tenant).await;
        let clock = TestClock::at(NOW_NS);
        let service = coordinator_at(
            &store,
            &tenant,
            &clock,
            vec![dead_location(), dead_location()],
            one_byte(),
        );

        let status = refused(&service, &ticket(&service, None).await, &[]).await;
        one_byte_refusal(&status);
    }
}

/// One slice ticket for the first segment of the fixture snapshot, slice 0 of
/// 2, carrying `budgets`.
fn first_segment_slice(
    tenant: &TenantId,
    snapshot: &Snapshot,
    budgets: RequestBudgets,
) -> FlightTicket {
    FlightTicket {
        tenant: tenant.hash(),
        statement: String::new(),
        segments: vec![SegmentPin::from_segment_ref(&snapshot.segments[0])],
        min_commit_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline_ns: NOW_NS + 30_000_000_000,
        slice_index: 0,
        slice_count: 2,
        pending_erasure: ravel_query::erasure::snapshot_pending_erasure_predicates(snapshot),
        declared_columns: Vec::new(),
        parquet_tables: Vec::new(),
        budgets: Some(budgets),
        signal_groups: Vec::new(),
    }
}

fn bytes_budget(limit: ByteLimit) -> RequestBudgets {
    RequestBudgets {
        max_bytes_scanned: Some(limit),
        max_store_requests: None,
        max_segments: None,
    }
}

/// Fetch `ticket` from `worker` through the production client and collect it.
async fn fetch(
    worker: &SliceWorker,
    ticket: &FlightTicket,
) -> Result<Vec<RecordBatch>, DataFusionError> {
    let keys = SqlTicketKeys::from_file_key(FILE_KEY);
    let client = FlightWorkerSliceClient::new(
        *keys.mint_key(TicketSurface::Slice),
        None,
        Duration::from_secs(5),
    );
    let stream = client.fetch_slice(
        &worker.location,
        ticket,
        None,
        &Arc::new(TaskContext::default()),
    )?;
    stream.try_collect().await
}

/// The `SqlError` at the root of `err`, which must be an `External` one.
fn root_sql_error(err: &DataFusionError) -> &SqlError {
    match err.find_root() {
        DataFusionError::External(inner) => inner
            .downcast_ref::<SqlError>()
            .unwrap_or_else(|| panic!("a SqlError at the root of {err}")),
        other => panic!("an External root, got {other:?}"),
    }
}

/// T2: the worker runs a slice under the lower of its ticket's limits and its
/// own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slice_runs_under_the_lower_of_its_ticket_and_worker_budgets() {
    let tenant = util::tenant_id(TENANT);
    let store = fixture_store(&tenant).await;
    let snapshot = resolved(&store, &tenant).await;
    let default_worker = SliceWorker::start(&store, &tenant, SqlConfig::default()).await;
    let one_byte_worker = SliceWorker::start(&store, &tenant, one_byte()).await;
    let big = ByteLimit::Bounded(1 << 40);

    // Leg c: the ticket's limit is the lower one.
    let leg_c = first_segment_slice(&tenant, &snapshot, bytes_budget(ByteLimit::Bounded(1)));
    let err = fetch(&default_worker, &leg_c)
        .await
        .expect_err("leg c: the ticket's one-byte limit refuses the slice");
    assert!(
        matches!(
            root_sql_error(&err),
            SqlError::TooManyBytesScanned { max: 1, .. }
        ),
        "leg c: {err}"
    );

    // Leg b: the worker's own limit is the lower one.
    let leg_b = first_segment_slice(&tenant, &snapshot, bytes_budget(big));
    let err = fetch(&one_byte_worker, &leg_b)
        .await
        .expect_err("leg b: the worker's one-byte limit refuses the slice");
    assert!(
        matches!(
            root_sql_error(&err),
            SqlError::TooManyBytesScanned { max: 1, .. }
        ),
        "leg b: {err}"
    );

    // Leg e: neither limit binds, and the slice is the whole segment.
    let batches = fetch(&default_worker, &leg_b)
        .await
        .expect("leg e: a 1 TiB ticket limit on a default worker serves the slice");
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(
        rows as u64, snapshot.segments[0].sample_count,
        "leg e: every sample of the slice's segment"
    );

    // Leg d: the ticket's request limit binds the same way.
    let leg_d = first_segment_slice(
        &tenant,
        &snapshot,
        RequestBudgets {
            max_bytes_scanned: None,
            max_store_requests: Some(RequestLimit::Bounded(0)),
            max_segments: None,
        },
    );
    let err = fetch(&default_worker, &leg_d)
        .await
        .expect_err("leg d: the ticket's zero-request limit refuses the slice");
    assert!(
        matches!(
            root_sql_error(&err),
            SqlError::RequestBudgetExceeded { max: 0, .. }
        ),
        "leg d: {err}"
    );
    default_worker.stop().await;
    one_byte_worker.stop().await;
}

/// T3: every slice ticket carries the coordinator's effective byte, request
/// and segment limits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slice_tickets_carry_the_coordinators_effective_budgets() {
    let tenant = util::tenant_id(TENANT);
    let store = fixture_store(&tenant).await;
    let snapshot = resolved(&store, &tenant).await;
    let config = with_engine(|engine| EngineConfig {
        max_bytes_scanned: ByteLimit::Bounded(1_000_000),
        max_s3_requests: RequestLimit::Bounded(5_000),
        max_segments: 77,
        ..engine
    });
    let coordinator = executor(&store, config);
    let distrib = distrib_config(vec![
        "http://worker-a".to_string(),
        "http://worker-b".to_string(),
    ]);
    let template = |budgets: Option<RequestBudgets>| FlightTicket {
        tenant: tenant.hash(),
        statement: SQL.to_string(),
        segments: snapshot
            .segments
            .iter()
            .map(SegmentPin::from_segment_ref)
            .collect(),
        min_commit_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline_ns: NOW_NS + 30_000_000_000,
        slice_index: 0,
        slice_count: 1,
        pending_erasure: ravel_query::erasure::snapshot_pending_erasure_predicates(&snapshot),
        declared_columns: Vec::new(),
        parquet_tables: Vec::new(),
        budgets,
        signal_groups: Vec::new(),
    };

    // Leg a: no request budgets, so the coordinator's own ceilings.
    let slices = coordinator
        .plan_distributed_slices_for(&snapshot, SQL, &distrib, &template(None))
        .expect("leg a: the two-shard snapshot distributes");
    assert_eq!(slices.len(), 2, "leg a: two slices");
    for slice in &slices {
        assert_eq!(
            slice.ticket.budgets,
            Some(RequestBudgets {
                max_bytes_scanned: Some(ByteLimit::Bounded(1_000_000)),
                max_store_requests: Some(RequestLimit::Bounded(5_000)),
                max_segments: Some(77),
            }),
            "leg a: slice {}",
            slice.ticket.slice_index
        );
    }

    // Leg b: request budgets lower the bytes, leave the requests, and ask for
    // more segments than the ceiling allows.
    let lowered = RequestBudgets {
        max_bytes_scanned: Some(ByteLimit::Bounded(500)),
        max_store_requests: None,
        max_segments: Some(1_000),
    };
    let slices = coordinator
        .plan_distributed_slices_for(&snapshot, SQL, &distrib, &template(Some(lowered)))
        .expect("leg b: the two-shard snapshot distributes");
    assert_eq!(slices.len(), 2, "leg b: two slices");
    for slice in &slices {
        assert_eq!(
            slice.ticket.budgets,
            Some(RequestBudgets {
                max_bytes_scanned: Some(ByteLimit::Bounded(500)),
                max_store_requests: Some(RequestLimit::Bounded(5_000)),
                max_segments: Some(77),
            }),
            "leg b: slice {}",
            slice.ticket.slice_index
        );
    }
}
