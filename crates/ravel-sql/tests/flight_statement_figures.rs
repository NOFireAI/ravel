//! ADR-4802 task SQ0: a client `DoGet` carrying `x-ravel-query-id` logs one
//! line of figures on target `ravel_sql::flight::figures` when its statement
//! stream ends, and no line without the key.
//!
//! `a_distributed_statement_logs_rows_per_slice_and_per_operator` drives a
//! coordinator `RavelFlightSqlService` whose `DistributedFlightConfig` names
//! two worker services on real listeners, so each slice goes through
//! `FlightWorkerSliceClient` over the wire. The fixture is the two-shard
//! fixture of `distributed_aggregate_equals_local` (five rows, one
//! cross-shard duplicate, four after the dedup), published through the
//! catalog under metric names found nowhere else.
//!
//! Leg 8 pins the fields ADR-4802's tracks T7, T8 and T9 read, on a
//! statement with a filter above the dedup and a DISTINCT, planned with a
//! spill directory as the server's default `--sql-spill auto` plans it.
//!
//! Leg 9 runs a GROUP BY under an ORDER BY with the same spill directory on
//! the service without distribution, the run ADR-4802's T8 reads; its plan
//! holds a `CompactSlicesExec`, which reports no compute time, so the line
//! writes its `compute_ns` as null, not 0.
//!
//! Its own test target: `tracing` caches a callsite's interest process-wide,
//! so another test reaching the figures callsite with no subscriber could
//! suppress the line asserted on (Cargo.toml, above the `flight_span`
//! target).

#![cfg(feature = "flight-sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod util;

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::CommandStatementQuery;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::{FlightDescriptor, Ticket};
use datafusion::arrow::array::{Float64Array, Int64Array};
use datafusion::arrow::record_batch::RecordBatch;
use futures::{StreamExt, TryStreamExt};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::distrib::partition::DistribThresholds;
use ravel_query::{
    LogSegmentFetcher, QueryAdmissionController, QueryConcurrencyLimit, SegmentFetcher,
};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_sql::{
    DistributedFlightConfig, FlightClock, FlightListenerRole, FlightSqlConfig,
    RavelFlightSqlService, SpillConfig, SqlConfig, SqlExecutor, SqlTicketKeys,
    StaticWorkerEndpoints,
};
use ravel_types::accounting::NoopQueryCostRecorder;
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};
use serde_json::Value;
use tonic::{Request, Status};
use tracing::Level;
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

use util::NOW_NS;
use util::flight_harness::{
    TOKEN_KEY, TestAuth, TestClock, insert, statement_ticket, window_metadata,
};

const TENANT: &str = "figures-tenant";
const SQL: &str = "SELECT sum(value), count(*) FROM samples";
/// Leg 8's statement: a filter above the dedup, then a DISTINCT on the name.
const DISTINCT_SQL: &str = "SELECT count(*) FROM (SELECT DISTINCT label(labels, '__name__') \
     AS m FROM samples WHERE value < 100) AS seen";
/// Leg 9's statement: a GROUP BY under an ORDER BY, which plans a
/// `CompactSlicesExec`.
const LEG9_SQL: &str = "SELECT label(labels, '__name__') AS name, count(*) AS n FROM samples \
     GROUP BY 1 ORDER BY 1";
const METRIC_A: &str = "zzfixturea";
const METRIC_B: &str = "zzfixtureb";
const FILE_KEY: &[u8] = b"adr-4802 figures ticket file key";
const QUERY_ID_KEY: &str = "x-ravel-query-id";
const TARGET: &str = " ravel_sql::flight::figures: ";
/// The clock advance between the `DoGet`'s start and the drain.
const ADVANCE_MS: i64 = 1_500;
/// Past the 30 s deadline every ticket here is minted with.
const PAST_DEADLINE_NS: i64 = 31_000_000_000;

#[derive(Clone)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for CapturedLog {
    type Writer = CapturedLog;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

impl CapturedLog {
    /// The figures lines captured so far.
    fn figures_lines(&self) -> Vec<String> {
        let bytes = self.0.lock().expect("log buffer lock").clone();
        String::from_utf8(bytes)
            .expect("utf-8 log")
            .lines()
            .filter(|line| line.contains(TARGET))
            .map(str::to_string)
            .collect()
    }
}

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
    let writer_id = Uuid::from_u128(4_802 + u128::from(shard));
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
async fn fixture_store(tenant: &TenantId) -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_on_shard(
        store.as_ref(),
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
        store.as_ref(),
        tenant,
        1,
        20,
        &[(METRIC_A, &[(100, 111.0), (300, 3.0)])],
    )
    .await;
    store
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

/// A Flight SQL service over `store` without distribution.
fn flight_service(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    clock: &Arc<TestClock>,
) -> RavelFlightSqlService {
    flight_service_with(store, tenant, clock, SqlConfig::default())
}

/// The same, its executor built with `config`.
fn flight_service_with(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    clock: &Arc<TestClock>,
    config: SqlConfig,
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
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
    )
    .with_ticket_keys(SqlTicketKeys::from_file_key(FILE_KEY))
}

/// A worker Flight service on a real listener, keyed like the coordinator.
struct SliceWorker {
    location: String,
    shutdown: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl SliceWorker {
    async fn start(store: &Arc<dyn ObjectStoreBackend>, tenant: &TenantId) -> Self {
        let service = flight_service(store, tenant, &TestClock::at(NOW_NS))
            .with_listener_role(FlightListenerRole::SliceOnly);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (shutdown, rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(FlightServiceServer::new(service))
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
            shutdown,
            task,
        }
    }

    async fn stop(self) {
        let _ = self.shutdown.send(());
        let _ = self.task.await;
    }
}

/// The coordinator over `workers`: the gate trips at two segments, and the
/// two shards slice one per worker.
fn coordinator(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    clock: &Arc<TestClock>,
    workers: &[&SliceWorker],
) -> RavelFlightSqlService {
    coordinator_with(store, tenant, clock, workers, SqlConfig::default())
}

/// The same, its executor built with `config`.
fn coordinator_with(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    clock: &Arc<TestClock>,
    workers: &[&SliceWorker],
    config: SqlConfig,
) -> RavelFlightSqlService {
    flight_service_with(store, tenant, clock, config).with_distributed_scan(
        DistributedFlightConfig {
            workers: Arc::new(StaticWorkerEndpoints::new(
                workers.iter().map(|worker| worker.location.clone()),
            )),
            thresholds: DistribThresholds {
                min_store_bytes: 0,
                min_segments: 2,
                max_parallel_slices: 8,
            },
            shared_ticket_key: None,
        },
    )
}

async fn ticket(service: &RavelFlightSqlService) -> Ticket {
    ticket_for(service, SQL).await
}

/// A client ticket for `sql`.
async fn ticket_for(service: &RavelFlightSqlService, sql: &str) -> Ticket {
    let mut req = Request::new(FlightDescriptor::new_cmd(sql.as_bytes().to_vec()));
    insert(req.metadata_mut(), TOKEN_KEY, TENANT);
    window_metadata(req.metadata_mut());
    let info = service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: sql.to_string(),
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

/// A `DoGet` of `ticket`, with `query_id` when given, decoded to batches.
async fn do_get(
    service: &RavelFlightSqlService,
    ticket: &Ticket,
    query_id: Option<&str>,
) -> Result<FlightRecordBatchStream, Status> {
    let mut request = Request::new(ticket.clone());
    insert(request.metadata_mut(), TOKEN_KEY, TENANT);
    if let Some(id) = query_id {
        insert(request.metadata_mut(), QUERY_ID_KEY, id);
    }
    let response = service
        .do_get_statement(statement_ticket(ticket), request)
        .await?;
    Ok(FlightRecordBatchStream::new_from_flight_data(
        response
            .into_inner()
            .map_err(|status| FlightError::Tonic(Box::new(status))),
    ))
}

async fn drain(stream: FlightRecordBatchStream) -> Result<Vec<RecordBatch>, FlightError> {
    stream.try_collect().await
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

/// The fields of one figures line, by name. `slices` and `operators` are the
/// last two and are taken whole, whatever they hold.
fn fields(line: &str) -> std::collections::BTreeMap<String, String> {
    let (head, operators) = line
        .split_once(" operators=")
        .unwrap_or_else(|| panic!("operators in {line}"));
    let (head, slices) = head
        .split_once(" slices=")
        .unwrap_or_else(|| panic!("slices in {line}"));
    let mut fields: std::collections::BTreeMap<String, String> = head
        .split(' ')
        .filter_map(|token| token.split_once('='))
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    fields.insert("slices".to_string(), slices.to_string());
    fields.insert("operators".to_string(), operators.to_string());
    fields
}

/// The one figures line for `id`, parsed.
fn one_line(lines: &[String], id: &str) -> (String, std::collections::BTreeMap<String, String>) {
    let matching: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains(&format!("query_id={id}")))
        .collect();
    let [line] = matching.as_slice() else {
        panic!("exactly one line for {id}, got {matching:?}");
    };
    ((*line).clone(), fields(line))
}

fn json(fields: &std::collections::BTreeMap<String, String>, name: &str) -> Vec<Value> {
    let raw = fields
        .get(name)
        .unwrap_or_else(|| panic!("field {name} in {fields:?}"));
    match serde_json::from_str(raw).unwrap_or_else(|err| panic!("{name} is JSON: {err}: {raw}")) {
        Value::Array(items) => items,
        other => panic!("{name} is an array, got {other}"),
    }
}

/// The operator entry named `name`, the first in pre-order.
fn operator<'a>(operators: &'a [Value], name: &str) -> &'a Value {
    operators
        .iter()
        .find(|op| op["name"] == name)
        .unwrap_or_else(|| panic!("{name} in {operators:?}"))
}

/// The partitions of either samples scan over the fixture's two segments: two
/// slices on a coordinator, at most two `RsegScanExec` partitions locally.
const SCAN_PARTITIONS: u64 = 2;

/// Whether `compute_ns` shows timed work for an operator of `partitions`
/// partitions. DataFusion's `MetricsSet` sum counts an elapsed-compute timer
/// that never ran as 1 ns per partition, so timed work is above the partition
/// count, not above 0.
fn timed(compute_ns: &Value, partitions: u64) -> bool {
    compute_ns.as_u64().is_some_and(|ns| ns > partitions)
}

/// `CompactSlicesExec`, which registers counters only, reports its compute
/// time as null; every other operator, the scan included, as an unsigned
/// integer (ADR-4802 T8 sums the non-null figures over the operators). The
/// dedup's (one partition) and either samples scan's show timed work.
fn assert_compute_ns(operators: &[Value], line: &str) {
    for (position, op) in operators.iter().enumerate() {
        let name = op["name"].as_str().expect("a name");
        if name == "CompactSlicesExec" {
            assert!(
                op["compute_ns"].is_null(),
                "{name} at position {position} reports compute_ns as null: {line}"
            );
            continue;
        }
        assert!(
            op["compute_ns"].is_u64(),
            "{name} at position {position} reports compute_ns as an integer: {line}"
        );
        let partitions = match name {
            "RsegDedupExec" => 1,
            "RsegScanExec" | "DistributedScanExec" => SCAN_PARTITIONS,
            _ => continue,
        };
        assert!(
            timed(&op["compute_ns"], partitions),
            "{name} at position {position} reports timed work: {line}"
        );
    }
}

fn id(n: u8) -> String {
    format!("{:032x}", 0x4802_0000_u128 + u128::from(n))
}

#[test]
fn a_distributed_statement_logs_rows_per_slice_and_per_operator() {
    let log = CapturedLog(Arc::new(Mutex::new(Vec::new())));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_max_level(Level::INFO)
        .with_ansi(false)
        .without_time()
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        rt.block_on(legs(&log));
    });
}

async fn legs(log: &CapturedLog) {
    let tenant = util::tenant_id(TENANT);
    let store = fixture_store(&tenant).await;
    let first = SliceWorker::start(&store, &tenant).await;
    let second = SliceWorker::start(&store, &tenant).await;
    let deduped = (123.5_f64.to_bits(), 4);

    // Leg 1: a valid id, drained.
    let clock = TestClock::at(NOW_NS);
    let service = coordinator(&store, &tenant, &clock, &[&first, &second]);
    let leg1 = id(1);
    let stream = do_get(&service, &ticket(&service).await, Some(&leg1))
        .await
        .expect("leg 1 DoGet");
    clock.advance(ADVANCE_MS * 1_000_000);
    assert_eq!(
        sum_count(&drain(stream).await.expect("leg 1 drains")),
        deduped
    );
    let (line, leg) = one_line(&log.figures_lines(), &leg1);
    assert_eq!(leg["outcome"], "ok", "{line}");
    assert_eq!(leg["wall_ms"], ADVANCE_MS.to_string(), "{line}");
    assert_eq!(QUERY_ID_KEY, ravel_sql::flight::QUERY_ID_KEY);
    let slices = json(&leg, "slices");
    assert_eq!(slices.len(), 2, "two slices: {line}");
    let rows: u64 = slices
        .iter()
        .map(|slice| slice["rows"].as_u64().expect("slice rows"))
        .sum();
    assert_eq!(rows, 5, "slice rows count before the dedup: {line}");
    for slice in &slices {
        assert_eq!(slice["outcome"], "served_assigned", "{line}");
        assert_eq!(slice["attempts"], 1, "{line}");
        assert!(
            slice["decoded_bytes"].as_u64().expect("bytes") > 0,
            "{line}"
        );
    }
    let operators = json(&leg, "operators");
    for (position, op) in operators.iter().enumerate() {
        assert_eq!(op["position"], position, "{line}");
        let name = op["name"].as_str().expect("a name");
        assert!(
            !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric()),
            "an operator is named by ExecutionPlan::name alone: {line}"
        );
    }
    let dedup = operators
        .iter()
        .position(|op| op["name"] == "RsegDedupExec")
        .expect("the dedup");
    assert_eq!(operators[dedup]["output_rows"], 4, "{line}");
    // The dedup's one child is the merge, whose output is the dedup's input.
    assert_eq!(operators[dedup + 1]["name"], "SortPreservingMergeExec");
    assert_eq!(operators[dedup + 1]["output_rows"], 5, "{line}");
    let scan = operator(&operators, "DistributedScanExec");
    assert_eq!(scan["output_rows"], 5, "{line}");
    assert!(
        timed(&scan["compute_ns"], SCAN_PARTITIONS),
        "the distributed scan reports its compute time: {line}"
    );
    assert_compute_ns(&operators, &line);
    for absent in [
        METRIC_A,
        METRIC_B,
        "SELECT",
        "samples",
        TENANT,
        &tenant.hash().to_hex(),
    ] {
        assert!(!line.contains(absent), "{absent:?} in {line}");
    }

    // Leg 2: no key, no line.
    let before = log.figures_lines().len();
    let stream = do_get(&service, &ticket(&service).await, None)
        .await
        .expect("leg 2 DoGet");
    assert_eq!(
        sum_count(&drain(stream).await.expect("leg 2 drains")),
        deduped
    );
    assert_eq!(log.figures_lines().len(), before, "no key, no line");

    // Leg 3: a valid id, the stream dropped after the first batch.
    let leg3 = id(3);
    let mut stream = do_get(&service, &ticket(&service).await, Some(&leg3))
        .await
        .expect("leg 3 DoGet");
    let batch = stream
        .next()
        .await
        .expect("a first batch")
        .expect("first batch");
    assert_eq!(sum_count(&[batch]), deduped);
    assert!(
        log.figures_lines().iter().all(|line| !line.contains(&leg3)),
        "nothing logged before the stream drops"
    );
    drop(stream);
    let (line, leg) = one_line(&log.figures_lines(), &leg3);
    assert_eq!(leg["outcome"], "dropped", "{line}");

    // Leg 4: a malformed id is refused, with no line.
    let before = log.figures_lines().len();
    let Err(status) = do_get(&service, &ticket(&service).await, Some("4802-not-hex")).await else {
        panic!("a malformed id is refused");
    };
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(!status.message().contains("4802-not-hex"), "{status:?}");
    assert_eq!(
        log.figures_lines().len(),
        before,
        "a refused id logs nothing"
    );

    // Leg 5: the service without distribution logs no slices.
    let local = flight_service(&store, &tenant, &clock);
    let leg5 = id(5);
    let stream = do_get(&local, &ticket(&local).await, Some(&leg5))
        .await
        .expect("leg 5 DoGet");
    assert_eq!(
        sum_count(&drain(stream).await.expect("leg 5 drains")),
        deduped
    );
    let (line, leg) = one_line(&log.figures_lines(), &leg5);
    assert_eq!(leg["outcome"], "ok", "{line}");
    assert!(json(&leg, "slices").is_empty(), "{line}");
    let operators = json(&leg, "operators");
    let scan = operator(&operators, "RsegScanExec");
    assert!(
        scan["output_rows"].is_null(),
        "the local scan reports no output_rows: {line}"
    );
    assert!(
        timed(&scan["compute_ns"], SCAN_PARTITIONS),
        "the local scan reports its compute time: {line}"
    );
    assert_compute_ns(&operators, &line);

    // Leg 6: past the ticket's deadline before the DoGet.
    let clock = TestClock::at(NOW_NS);
    let service = coordinator(&store, &tenant, &clock, &[&first, &second]);
    let expired = ticket(&service).await;
    clock.advance(PAST_DEADLINE_NS);
    let leg6 = id(6);
    let Err(_) = do_get(&service, &expired, Some(&leg6)).await else {
        panic!("an expired ticket is refused");
    };
    let (line, leg) = one_line(&log.figures_lines(), &leg6);
    assert_eq!(leg["outcome"], "error", "{line}");
    assert!(json(&leg, "operators").is_empty(), "{line}");
    assert!(json(&leg, "slices").is_empty(), "{line}");

    // Leg 7: past the deadline once the stream started.
    let clock = TestClock::at(NOW_NS);
    let service = coordinator(&store, &tenant, &clock, &[&first, &second]);
    let leg7 = id(7);
    let stream = do_get(&service, &ticket(&service).await, Some(&leg7))
        .await
        .expect("leg 7 DoGet");
    clock.advance(PAST_DEADLINE_NS);
    drain(stream)
        .await
        .expect_err("the deadline passed mid-stream");
    let (line, leg) = one_line(&log.figures_lines(), &leg7);
    assert_eq!(leg["outcome"], "error", "{line}");
    assert!(!json(&leg, "operators").is_empty(), "{line}");

    // Leg 8: a filter above the dedup and a DISTINCT, on a coordinator whose
    // executor has a spill directory, as the server's default `--sql-spill
    // auto` gives. Five rows reach the coordinator, the dedup keeps four (A at
    // 100 takes shard 1's 111.0), `value < 100` keeps three (A 200, B 150,
    // A 300), and those hold two names.
    let scratch = tempfile::tempdir().expect("spill root");
    let spill = SqlConfig {
        spill: Some(SpillConfig {
            dir: scratch.path().to_path_buf(),
            max_bytes: 512 * 1024 * 1024,
            merge_fan_in: ravel_sql::DEFAULT_SPILL_MERGE_FAN_IN,
        }),
        ..SqlConfig::default()
    };
    let clock = TestClock::at(NOW_NS);
    let service = coordinator_with(&store, &tenant, &clock, &[&first, &second], spill.clone());
    let leg8 = id(8);
    let stream = do_get(
        &service,
        &ticket_for(&service, DISTINCT_SQL).await,
        Some(&leg8),
    )
    .await
    .expect("leg 8 DoGet");
    let batches = drain(stream).await.expect("leg 8 drains");
    let [batch] = batches.as_slice() else {
        panic!("one batch, got {}", batches.len());
    };
    let answer = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count i64");
    assert_eq!((answer.len(), answer.value(0)), (1, 2), "two names");
    let (line, leg) = one_line(&log.figures_lines(), &leg8);
    assert_eq!(leg["outcome"], "ok", "{line}");
    let rows: u64 = json(&leg, "slices")
        .iter()
        .map(|slice| slice["rows"].as_u64().expect("slice rows"))
        .sum();
    assert_eq!(rows, 5, "a slice ships its rows before the filter: {line}");
    let operators = json(&leg, "operators");
    let names: Vec<&str> = operators
        .iter()
        .map(|op| op["name"].as_str().expect("a name"))
        .collect();
    assert_eq!(
        names,
        [
            "ProjectionExec",
            "AggregateExec",
            "ProjectionExec",
            "AggregateExec",
            "ProjectionExec",
            "FilterExec",
            "ProjectionExec",
            "RsegDedupExec",
            "SortPreservingMergeExec",
            "DistributedScanExec",
        ],
        "{line}"
    );
    let filter = names
        .iter()
        .position(|name| *name == "FilterExec")
        .expect("the filter");
    let distinct = names[..filter]
        .iter()
        .rposition(|name| *name == "AggregateExec")
        .expect("the DISTINCT aggregate above the filter");
    let count = names
        .iter()
        .position(|name| *name == "AggregateExec")
        .expect("the count aggregate");
    assert_eq!(
        operator(&operators, "RsegDedupExec")["output_rows"],
        4,
        "{line}"
    );
    assert_eq!(
        operators[filter]["output_rows"], 3,
        "T7 and T9's filter: {line}"
    );
    assert_eq!(
        operators[distinct]["output_rows"], 2,
        "T9's DISTINCT: {line}"
    );
    assert_eq!(operators[count]["output_rows"], 1, "the count: {line}");
    assert_compute_ns(&operators, &line);
    for absent in [METRIC_A, METRIC_B, "value < 100"] {
        assert!(!line.contains(absent), "{absent:?} in {line}");
    }

    // Leg 9: a GROUP BY under an ORDER BY on the service without
    // distribution, with leg 8's spill directory. The dedup keeps four rows:
    // three of A and one of B.
    let clock = TestClock::at(NOW_NS);
    let local = flight_service_with(&store, &tenant, &clock, spill);
    let leg9 = id(9);
    let stream = do_get(&local, &ticket_for(&local, LEG9_SQL).await, Some(&leg9))
        .await
        .expect("leg 9 DoGet");
    let batches = drain(stream).await.expect("leg 9 drains");
    let mut groups = Vec::new();
    for batch in &batches {
        let names = datafusion::arrow::compute::cast(
            batch.column(0),
            &datafusion::arrow::datatypes::DataType::Utf8,
        )
        .expect("name as utf8");
        let names = names
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("utf8 names");
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count i64");
        for row in 0..batch.num_rows() {
            groups.push((names.value(row).to_string(), counts.value(row)));
        }
    }
    assert_eq!(
        groups,
        [(METRIC_A.to_string(), 3), (METRIC_B.to_string(), 1)],
        "leg 9 groups"
    );
    let (line, leg) = one_line(&log.figures_lines(), &leg9);
    assert_eq!(leg["outcome"], "ok", "{line}");
    assert!(json(&leg, "slices").is_empty(), "{line}");
    let operators = json(&leg, "operators");
    let compact = operator(&operators, "CompactSlicesExec");
    assert!(
        compact["compute_ns"].is_null(),
        "CompactSlicesExec reports no compute time: {line}"
    );
    assert_ne!(compact["compute_ns"], 0, "null, not 0: {line}");
    assert!(
        timed(
            &operator(&operators, "RsegScanExec")["compute_ns"],
            SCAN_PARTITIONS
        ),
        "the local scan reports its compute time: {line}"
    );
    assert_compute_ns(&operators, &line);
    for absent in [METRIC_A, METRIC_B] {
        assert!(!line.contains(absent), "{absent:?} in {line}");
    }

    // Leg 6's line is written inside the request span, which carries the
    // tenant hash; no line may carry it.
    let tenant_hex = tenant.hash().to_hex();
    let lines = log.figures_lines();
    assert_eq!(lines.len(), 7, "legs 1, 3, 5, 6, 7, 8 and 9: {lines:?}");
    for line in &lines {
        assert!(!line.contains(&tenant_hex), "{line}");
        assert!(!line.contains(TENANT), "{line}");
    }

    first.stop().await;
    second.stop().await;
}
