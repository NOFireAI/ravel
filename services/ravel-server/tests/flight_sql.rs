//! End-to-end Flight SQL tests.
//!
//! Everything here goes over a real
//! tonic channel with real gRPC metadata, because the registration site is
//! precisely where a mistake would not show up in ravel-sql's own tests: the
//! tenant resolver, the metadata-to-header translation, and the service
//! registration all live on this side of the ADR-0013 boundary.
//!
//! Two levels:
//!
//! - `ravel_server::start` in query mode, asserting the gRPC listener carries
//!   the *real* Flight SQL service. The discriminator is deliberate: the C1a
//!   stub answered `UNIMPLEMENTED` to everything, so an authenticated-less
//!   `GetFlightInfo` answering `UNAUTHENTICATED` can only come from the real
//!   service.
//! - A hand-built `SqlState` over published fixture data on its own tonic
//!   server, driving `GetFlightInfo` then `DoGet` and comparing the rows to
//!   what was written. The clock is frozen there, as it is in the HTTP
//!   endpoint tests, so `Catalog::resolve` lists a handful of prefixes rather
//!   than a wall-clock fan-out.

#![cfg(feature = "flight-sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parquet_exemplars.rs"]
mod parquet_exemplars;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::sql::{Any, CommandGetTables, CommandStatementQuery, ProstMessageExt};
use arrow_flight::{Criteria, FlightData, FlightDescriptor, Ticket};
use futures::TryStreamExt;
use prost::Message;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_fleet::query_workers::QueryWorkerRecord;
use ravel_ingest::Clock;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::http::StaticBearerTokenResolver;
use ravel_query::{LogSegmentFetcher, SegmentFetcher};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::alerting::ALERT_SHARD;
use ravel_server::sql::SqlState;
use ravel_server::sql_distrib::distributed_flight_config;
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_sql::{SqlConfig, SqlExecutor};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};
use tokio::sync::oneshot;
use tonic::Request;
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// Small on purpose: `Catalog::resolve` issues one LIST per (shard,
/// ingest-hour) pair across the window, so a wall-clock value would fan out
/// to hundreds of thousands of LISTs.
const NOW_NS: i64 = 4 * NS_PER_HOUR;

const QUERY: &str = "SELECT ts, value FROM samples ORDER BY ts";

/// A clock frozen at [`NOW_NS`].
struct FixedClock;

impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

fn labels_for(metric: &str) -> LabelSet {
    LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: metric.to_string(),
    }])
    .expect("valid labels")
}

/// Publish one real segment plus its commit record for `tenant`, on shard 0.
async fn publish_segment(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    metric: &str,
    samples: &[(i64, f64)],
) {
    publish_segment_on_shard(store, tenant, metric, 0, samples).await;
}

/// Publish one real segment plus its commit record for `tenant` on `shard`.
///
/// Publishing the same series to two shards is how the ADR-0071 engage test
/// builds a snapshot that partitions into more than one slice (partitioning is
/// shard-major) with a `(series_id, ts)` sample duplicated across slices, so the
/// coordinator's cross-slice dedup is observable in the row count.
async fn publish_segment_on_shard(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    metric: &str,
    shard: u32,
    samples: &[(i64, f64)],
) {
    let tenant_hash = tenant.hash();
    let label_set = labels_for(metric);
    let series = vec![SeriesInput {
        series_id: SeriesId::compute(tenant, metric, &label_set).expect("series id"),
        labels: label_set,
        samples: samples
            .iter()
            .map(|(ts_ns, value)| Sample {
                ts_ns: *ts_ns,
                value: *value,
            })
            .collect(),
    }];

    let writer_id = Uuid::from_u128(3_000);
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: 1,
    };
    let written = SegmentWriter::write(
        series,
        identity,
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write segment");

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch: 1,
        writer_seq: 1,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("valid commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// Publish one real RSPAN object plus its `Signal::Spans` commit record for
/// `tenant` (ADR-0045 decision 5). The footer carries `tenant`'s hash so the
/// tenant-checked span fetch admits it, and it lands at the reconstructed data
/// key so `Catalog::resolve` for `Signal::Spans` finds it. Each `records` entry
/// is `(service, name, start_ns, duration_ns, status)`.
async fn publish_span_segment(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    records: &[(&str, &str, i64, i64, ravel_rspan::StatusCode)],
) {
    let tenant_hash = tenant.hash();
    let spans: Vec<ravel_rspan::SpanRecord> = records
        .iter()
        .enumerate()
        .map(
            |(i, (service, name, start, dur, status))| ravel_rspan::SpanRecord {
                trace_id: [0xABu8; 16],
                span_id: [i as u8; 8],
                parent_span_id: None,
                name: (*name).to_string(),
                start_ts_ns: *start,
                end_ts_ns: *start + *dur,
                status_code: *status,
                status_message: None,
                attrs: vec![("service.name".to_string(), (*service).to_string())],
            },
        )
        .collect();

    let min_event_ts_ns = spans.iter().map(|s| s.start_ts_ns).min().expect("nonempty");
    let max_event_ts_ns = spans.iter().map(|s| s.end_ts_ns).max().expect("nonempty");

    let writer_id = Uuid::from_u128(5_000);
    let identity = ravel_rspan::ObjectIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.into_bytes(),
        writer_epoch: 1,
        writer_seq: 1,
    };
    let mut writer = ravel_rspan::RspanWriter::new(ravel_rspan::RspanConfig::default(), identity);
    for span in &spans {
        writer.push(span.clone());
    }
    let bytes = writer.finish().expect("finish rspan object");
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Spans,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: 1,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: spans.len() as u64,
        series_count: 1,
        min_event_ts_ns,
        max_event_ts_ns,
        min_ingest_ts_ns: min_event_ts_ns,
        max_ingest_ts_ns: max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("valid span commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put span data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish span commit");
}

/// Publish one real RLOG object plus its `Signal::Alerts` commit record for
/// `tenant` on [`ALERT_SHARD`] (ADR-1101 decision 1), the alert-signal sibling
/// of [`publish_span_segment`]. Each `records` entry is
/// `(ts_ns, alert_id, rule_id, state)`; the promoted attribute keys follow the
/// ADR-0040 convention the `alerts` table reads.
async fn publish_alert_segment(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    records: &[(i64, &str, &str, &str)],
) {
    let tenant_hash = tenant.hash();
    let alerts: Vec<LogRecord> = records
        .iter()
        .map(|(ts, alert_id, rule_id, state)| LogRecord {
            stream_id: log_stream_id(&[], "alerts", "1", &[]),
            stream_attrs: stream_attrs_bytes(&[], "alerts", "1", &[]),
            ts_ns: *ts,
            observed_ts_ns: *ts,
            severity_num: 0,
            severity_text: (*state).to_string(),
            body: format!("alert {alert_id} {state}"),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![
                (
                    "alert_id".to_string(),
                    AttrValue::Str((*alert_id).to_string()),
                ),
                (
                    "rule_id".to_string(),
                    AttrValue::Str((*rule_id).to_string()),
                ),
                ("state".to_string(), AttrValue::Str((*state).to_string())),
                ("generation".to_string(), AttrValue::I64(1)),
            ],
        })
        .collect();

    let min_event_ts_ns = alerts.iter().map(|r| r.ts_ns).min().expect("nonempty");
    let max_event_ts_ns = alerts.iter().map(|r| r.ts_ns).max().expect("nonempty");

    let writer_id = Uuid::from_u128(7_000);
    let identity = ObjectIdentity {
        tenant_hash: tenant_hash.0,
        shard: ALERT_SHARD,
        writer_id: writer_id.into_bytes(),
        writer_epoch: 1,
        writer_seq: 1,
    };
    let mut writer = RlogWriter::new(RlogConfig::default(), identity);
    for rec in &alerts {
        writer.push(rec.clone()).expect("push alert record");
    }
    let bytes = writer.finish().expect("finish rlog object");
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Alerts,
        shard: ALERT_SHARD,
        writer_id,
        writer_epoch: 1,
        writer_seq: 1,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: alerts.len() as u64,
        series_count: 1,
        min_event_ts_ns,
        max_event_ts_ns,
        min_ingest_ts_ns: min_event_ts_ns,
        max_ingest_ts_ns: max_event_ts_ns,
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("valid alert commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put alert data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish alert commit");
}

fn sql_state(store: Arc<dyn ObjectStoreBackend>, tokens: HashMap<String, TenantId>) -> SqlState {
    sql_state_with_shards(store, tokens, 1)
}

/// [`sql_state`] whose executor also reads Parquet tables through `sources`.
fn sql_state_with_parquet(
    store: Arc<dyn ObjectStoreBackend>,
    tokens: HashMap<String, TenantId>,
    sources: ravel_sql::ParquetSources,
) -> SqlState {
    let state = sql_state(Arc::clone(&store), tokens);
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(store.clone()),
        LogSegmentFetcher::new(store.clone()),
        ravel_sql::SpanSegmentFetcher::new(store),
        SqlConfig::default(),
        1 << 30,
    );
    SqlState {
        executor: Arc::new(executor.with_parquet_sources(sources)),
        ..state
    }
}

/// [`sql_state`] over a catalog that resolves `shard_count` shards. The default
/// single-shard state cannot see data written to any shard but 0, so the
/// distributed-scan engage test (which fans out shard-major over a two-shard
/// snapshot) builds its state here with `shard_count = 2`.
fn sql_state_with_shards(
    store: Arc<dyn ObjectStoreBackend>,
    tokens: HashMap<String, TenantId>,
    shard_count: u32,
) -> SqlState {
    let catalog_config = CatalogConfig {
        shard_count,
        ..CatalogConfig::default()
    };
    let catalog = Arc::new(Catalog::new(Arc::clone(&store), catalog_config).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(store.clone()),
        LogSegmentFetcher::new(store.clone()),
        ravel_sql::SpanSegmentFetcher::new(store.clone()),
        SqlConfig::default(),
        1 << 30,
    );
    SqlState {
        executor: Arc::new(executor),
        tenant_resolver: Arc::new(StaticBearerTokenResolver::new(tokens)),
        store,
        clock: Arc::new(FixedClock),
        max_deadline: Duration::from_secs(30),
        query_accounting: Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
            std::collections::HashSet::new(),
        )),
        query_admission: ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        audit_sink: Arc::new(ravel_maintain::NoopQueryAuditSink),
    }
}

/// A running tonic server carrying only the Flight SQL service.
struct FlightServer {
    addr: SocketAddr,
    shutdown: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl FlightServer {
    async fn start(state: &SqlState) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = oneshot::channel::<()>();
        // The Flight ticket-TTL ceiling is sourced from the durable sys/gc
        // (ADR-0050 section 4, EC4); this test uses the maintain-default ceiling
        // (protection_horizon - grace) the server would source on a fresh
        // bucket.
        let ceiling = ravel_server::gc_config::flight_ceiling(
            &ravel_maintain::GcConfigValues::maintain_defaults(),
        );
        let service = ravel_server::flight::service(state, ceiling);
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener),
                    async {
                        let _ = rx.await;
                    },
                )
                .await
                .expect("serve");
        });
        FlightServer {
            addr,
            shutdown: tx,
            task,
        }
    }

    async fn client(&self) -> FlightServiceClient<tonic::transport::Channel> {
        let channel = tonic::transport::Channel::from_shared(format!("http://{}", self.addr))
            .expect("valid endpoint uri")
            .connect()
            .await
            .expect("connect");
        FlightServiceClient::new(channel)
    }

    async fn stop(self) {
        let _ = self.shutdown.send(());
        let _ = self.task.await;
    }
}

/// A `FlightDescriptor` carrying `command`, the way a Flight SQL client sends
/// one.
fn descriptor(command: &impl ProstMessageExt) -> FlightDescriptor {
    FlightDescriptor::new_cmd(command.as_any().encode_to_vec())
}

/// Attach the bearer token plus the window the fixture data lives in.
fn authed<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    metadata.insert(
        "authorization",
        format!("Bearer {token}").parse().expect("ascii"),
    );
    metadata.insert("x-ravel-start", "0".parse().expect("ascii"));
    metadata.insert(
        "x-ravel-end",
        format!("{}", NOW_NS as f64 / 1e9).parse().expect("ascii"),
    );
    request
}

/// Decode a `DoGet` response into a row count and the column names it
/// carried.
///
/// Deliberately not a typed value comparison: row *values* are already
/// compared bit-for-bit against `SqlExecutor::execute` in ravel-sql's own
/// Flight test; what this level has to prove is that the bytes survive a real
/// channel and decode to the right shape.
async fn decode(
    stream: tonic::Streaming<FlightData>,
) -> Result<(usize, Vec<String>), arrow_flight::error::FlightError> {
    let batches = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
        stream.map_err(|status| arrow_flight::error::FlightError::Tonic(Box::new(status))),
    )
    .try_collect::<Vec<_>>()
    .await?;

    let rows = batches.iter().map(|batch| batch.num_rows()).sum();
    let columns = batches
        .first()
        .map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect()
        })
        .unwrap_or_default();
    Ok((rows, columns))
}

/// The `table_name` column of a `CommandGetTables` `DoGet` response, in wire
/// order.
///
/// The values are read through the Arrow IPC bytes rather than through
/// arrow-flight's own decoder: each `FlightData` message is re-framed into a stream message (continuation
/// marker, little-endian metadata length, padded metadata, body) and read back
/// with this crate's own arrow.
fn table_names(messages: &[FlightData]) -> Vec<String> {
    use arrow::array::{Array, StringArray};

    let mut ipc: Vec<u8> = Vec::new();
    for message in messages {
        let mut metadata = message.data_header.to_vec();
        while (metadata.len() + 8) % 8 != 0 {
            metadata.push(0);
        }
        ipc.extend_from_slice(&u32::MAX.to_le_bytes());
        ipc.extend_from_slice(&(metadata.len() as u32).to_le_bytes());
        ipc.extend_from_slice(&metadata);
        ipc.extend_from_slice(&message.data_body);
    }
    // End-of-stream marker: a continuation marker with a zero-length message.
    ipc.extend_from_slice(&u32::MAX.to_le_bytes());
    ipc.extend_from_slice(&0u32.to_le_bytes());

    let reader = arrow::ipc::reader::StreamReader::try_new(ipc.as_slice(), None).expect("ipc");
    let mut names = Vec::new();
    for batch in reader {
        let batch = batch.expect("batch");
        let index = batch
            .schema()
            .index_of("table_name")
            .expect("table_name column");
        let column = batch.column(index);
        let strings = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("table_name is a string column");
        for row in 0..strings.len() {
            names.push(strings.value(row).to_string());
        }
    }
    names
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// `GetFlightInfo` then `DoGet` over a real channel returns the published
/// samples.
#[tokio::test]
async fn a_flight_sql_query_returns_the_published_rows() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let samples = [(100i64, 1.5f64), (200, 2.5), (300, -0.0)];
    publish_segment(store.as_ref(), &tenant, "cpu", &samples).await;

    let mut tokens = HashMap::new();
    tokens.insert("acme-token".to_string(), tenant);
    let state = sql_state(store, tokens);
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;

    let command = CommandStatementQuery {
        query: QUERY.to_string(),
        transaction_id: None,
    };
    let info = client
        .get_flight_info(authed(descriptor(&command), "acme-token"))
        .await
        .expect("flight info")
        .into_inner();
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("a ticket");

    let stream = client
        .do_get(authed(ticket, "acme-token"))
        .await
        .expect("do get")
        .into_inner();
    let (rows, columns) = decode(stream).await.expect("decode");

    assert_eq!(rows, samples.len(), "every published sample comes back");
    assert_eq!(columns, vec!["ts".to_string(), "value".to_string()]);

    server.stop().await;
}

/// ADR-0045 decision 5 reachability, over Flight SQL: `GetFlightInfo` then
/// `DoGet` for a `SELECT ... FROM spans WHERE ...` statement over a real tonic
/// channel returns the published spans. This proves the second production
/// surface (not just `/api/v1/sql`) reaches the newly-wired spans path through
/// `plan_pinned`: the ticket resolves the `Signal::Spans` snapshot at
/// `GetFlightInfo` and executes the accounted, tenant-checked span scan at
/// `DoGet`. Row values are compared bit-for-bit against `SqlExecutor::execute`
/// in ravel-sql's own tests; this level proves the shape survives the wire.
#[tokio::test]
async fn a_flight_sql_spans_query_returns_the_published_rows() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_span_segment(
        store.as_ref(),
        &tenant,
        &[
            (
                "checkout",
                "POST /checkout",
                100,
                600_000_000,
                ravel_rspan::StatusCode::Error,
            ),
            (
                "cart",
                "GET /cart",
                200,
                100_000_000,
                ravel_rspan::StatusCode::Ok,
            ),
            (
                "checkout",
                "POST /checkout/confirm",
                300,
                700_000_000,
                ravel_rspan::StatusCode::Error,
            ),
        ],
    )
    .await;

    let mut tokens = HashMap::new();
    tokens.insert("acme-token".to_string(), tenant);
    let state = sql_state(store, tokens);
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;

    let command = CommandStatementQuery {
        query: "SELECT name, duration_ns, service_name FROM spans \
                WHERE service_name = 'checkout' ORDER BY start_ts"
            .to_string(),
        transaction_id: None,
    };
    let info = client
        .get_flight_info(authed(descriptor(&command), "acme-token"))
        .await
        .expect("flight info")
        .into_inner();
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("a ticket");

    let stream = client
        .do_get(authed(ticket, "acme-token"))
        .await
        .expect("do get")
        .into_inner();
    let (rows, columns) = decode(stream).await.expect("decode");

    assert_eq!(rows, 2, "only the two checkout spans come back");
    assert_eq!(
        columns,
        vec![
            "name".to_string(),
            "duration_ns".to_string(),
            "service_name".to_string()
        ]
    );

    server.stop().await;
}

/// ADR-1101 decision 1 reachability, over Flight SQL: `GetFlightInfo` then
/// `DoGet` for a `SELECT ... FROM alerts` statement over a real tonic channel
/// returns the published alert transitions. Both SQL transports plan through
/// `SqlExecutor::plan_pinned`, so this proves the second production surface
/// reaches the newly-wired alerts path: the ticket resolves the
/// `Signal::Alerts` snapshot at `GetFlightInfo` (over the read-side shard
/// floor, ADR-1101 decision 2) and executes the accounted, tenant-checked RLOG
/// scan at `DoGet`.
#[tokio::test]
async fn a_flight_sql_alerts_query_returns_the_published_rows() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_alert_segment(
        store.as_ref(),
        &tenant,
        &[
            (100, "aa01", "cpu-high", "firing"),
            (200, "bb02", "mem-high", "firing"),
            (300, "aa01", "cpu-high", "resolved"),
        ],
    )
    .await;

    let mut tokens = HashMap::new();
    tokens.insert("acme-token".to_string(), tenant);
    let state = sql_state(store, tokens);
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;

    let command = CommandStatementQuery {
        query: "SELECT ts_ns, alert_id, state FROM alerts \
                WHERE alert_id = 'aa01' ORDER BY ts_ns"
            .to_string(),
        transaction_id: None,
    };
    let info = client
        .get_flight_info(authed(descriptor(&command), "acme-token"))
        .await
        .expect("flight info")
        .into_inner();
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("a ticket");

    let stream = client
        .do_get(authed(ticket, "acme-token"))
        .await
        .expect("do get")
        .into_inner();
    let (rows, columns) = decode(stream).await.expect("decode");

    assert_eq!(rows, 2, "only alert aa01's two transitions come back");
    assert_eq!(
        columns,
        vec![
            "ts_ns".to_string(),
            "alert_id".to_string(),
            "state".to_string()
        ]
    );

    server.stop().await;
}

/// Publish one metrics segment of `tenant`, the series `latency` with one
/// exemplar per `(ts_ns, trace_id)`.
async fn publish_exemplars(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    exemplars: &[(i64, [u8; 16])],
) {
    let tenant_hash = tenant.hash();
    let labels = labels_for("latency");
    let series_id = SeriesId::compute(tenant, "latency", &labels).expect("series id");
    let writer_id = Uuid::from_u128(4_000);
    let exemplar = |&(ts_ns, trace_id)| ravel_segment::ExemplarInput {
        series_id,
        ts_ns,
        value: 0.5,
        trace_id,
        span_id: [0; 8],
        attrs: Vec::new(),
    };
    let written = SegmentWriter::write_histograms_with_exemplars(
        vec![ravel_segment::SeriesInputV3 {
            series_id,
            labels,
            value_kind: ravel_segment::ValueKind::Scalar,
            values: ravel_segment::SeriesValues::Scalar(vec![Sample {
                ts_ns: 100,
                value: 1.0,
            }]),
        }],
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
        exemplars.iter().map(exemplar).collect(),
    )
    .expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: 1,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
        segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// The rows and column names of `query` through `GetFlightInfo` and `DoGet`.
async fn flight_rows(
    client: &mut FlightServiceClient<tonic::transport::Channel>,
    query: &str,
) -> (usize, Vec<String>) {
    let command = CommandStatementQuery {
        query: query.to_string(),
        transaction_id: None,
    };
    let info = client
        .get_flight_info(authed(descriptor(&command), "acme-token"))
        .await
        .expect("flight info")
        .into_inner();
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("a ticket");
    let stream = client
        .do_get(authed(ticket, "acme-token"))
        .await
        .expect("do get")
        .into_inner();
    decode(stream).await.expect("decode")
}

/// Flight SQL joins the stored exemplars with the spans of their traces. Of the
/// two exemplars one names the trace that the two spans belong to.
#[tokio::test]
async fn a_flight_sql_join_of_exemplars_and_spans_returns_the_traces_spans() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    // The trace `publish_span_segment` writes.
    publish_exemplars(
        store.as_ref(),
        &tenant,
        &[(110, [0xAB; 16]), (120, [0xCD; 16])],
    )
    .await;
    let ok = ravel_rspan::StatusCode::Ok;
    let spans = [("api", "GET /", 100, 10, ok), ("db", "SELECT", 102, 5, ok)];
    publish_span_segment(store.as_ref(), &tenant, &spans).await;

    let state = sql_state(store, HashMap::from([("acme-token".to_string(), tenant)]));
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;
    for (predicate, expected_rows) in [("", 2), ("WHERE s.name = 'SELECT'", 1)] {
        let query = format!(
            "SELECT e.value, s.name FROM exemplars e JOIN spans s ON e.trace_id = s.trace_id \
             {predicate}"
        );
        let (rows, columns) = flight_rows(&mut client, &query).await;
        assert_eq!(rows, expected_rows, "{query}");
        assert_eq!(columns, ["value", "name"]);
    }
    server.stop().await;
}

/// The Flight SQL half of the refusal `tests/sql_exemplars.rs` pins over HTTP:
/// `GetFlightInfo` answers `INVALID_ARGUMENT` for one LIST and one GET, reads
/// neither table, and serves the signal table after the drop. A look-up the
/// store fails is the store's error.
///
/// FLIP: without the look-up in `resolve_parquet_target` the first
/// `GetFlightInfo` answers a ticket over the signal table; with a look-up that
/// ignores its own store error the last one does.
#[tokio::test]
async fn a_parquet_table_named_exemplars_is_refused_and_never_read() {
    use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};

    let counted = parquet_exemplars::counted_store();
    let lake = parquet_exemplars::counted_store();
    let store: Arc<dyn ObjectStoreBackend> = counted.clone();
    let tenant = TenantId::new("acme".to_string());
    publish_exemplars(
        store.as_ref(),
        &tenant,
        &[(110, [0xAB; 16]), (120, [0xCD; 16])],
    )
    .await;
    parquet_exemplars::create_table(store.as_ref(), &lake, &tenant.hash(), NOW_NS).await;
    let state = |store: &Arc<dyn ObjectStoreBackend>| {
        let sources = parquet_exemplars::sources(store, Some(&lake));
        sql_state_with_parquet(
            Arc::clone(store),
            HashMap::from([
                ("acme-token".to_string(), tenant.clone()),
                ("globex-token".to_string(), TenantId::new("globex")),
            ]),
            sources,
        )
    };
    let server = FlightServer::start(&state(&store)).await;
    let mut client = server.client().await;
    let command = |query: &str| {
        descriptor(&CommandStatementQuery {
            query: query.to_string(),
            transaction_id: None,
        })
    };
    let lake_reads = parquet_exemplars::reads(&lake);
    for statement in parquet_exemplars::NAMING_STATEMENTS {
        let (lists, gets, heads) = parquet_exemplars::reads(&counted);
        let status = client
            .get_flight_info(authed(command(statement), "acme-token"))
            .await
            .expect_err("refused");
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert_eq!(status.message(), parquet_exemplars::NAME_TAKEN);
        assert_eq!(
            parquet_exemplars::reads(&counted),
            (lists + 1, gets + 1, heads),
            "the look-up and nothing after it: {statement}"
        );
    }
    assert_eq!(parquet_exemplars::reads(&lake), lake_reads);
    const COUNT: &str = "SELECT count(*) FROM exemplars";
    client
        .get_flight_info(authed(command(COUNT), "globex-token"))
        .await
        .expect("another tenant's name is free");

    parquet_exemplars::drop_table(store.as_ref(), &tenant.hash(), NOW_NS).await;
    let (rows, _) = flight_rows(&mut client, "SELECT ts FROM exemplars").await;
    assert_eq!(rows, 2, "the signal table");
    assert_eq!(parquet_exemplars::reads(&lake), lake_reads);
    server.stop().await;

    let faults = Arc::new(FaultStore::new(
        Arc::clone(&counted),
        FaultPlan::empty().with_rule(
            Rule::new(Op::List, ScriptedFault::Permanent("raw text".to_string()))
                .with_key_contains(parquet_exemplars::MANIFESTS),
        ),
    ));
    let faulted: Arc<dyn ObjectStoreBackend> = faults.clone();
    let server = FlightServer::start(&state(&faulted)).await;
    let mut client = server.client().await;
    let status = client
        .get_flight_info(authed(command(COUNT), "acme-token"))
        .await
        .expect_err("the look-up failed");
    assert_eq!(faults.fault_count(Op::List, FaultKind::Permanent), 1);
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
    server.stop().await;
}

/// Flight SQL reads the `exemplars` table (ADR-5697 decision 5), with the hex
/// trace id literal the HTTP surface takes. The other exemplar carries no
/// trace id, so the filter is what leaves one row of two.
#[tokio::test]
async fn a_flight_sql_exemplars_query_returns_the_stored_exemplar() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_exemplars(
        store.as_ref(),
        &tenant,
        &[(110, [0xAA; 16]), (120, [0; 16])],
    )
    .await;

    let state = sql_state(store, HashMap::from([("acme-token".to_string(), tenant)]));
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;
    for (query, expected_rows) in [
        ("SELECT ts, trace_id FROM exemplars".to_string(), 2),
        (
            format!(
                "SELECT ts, trace_id FROM exemplars WHERE trace_id = '{}'",
                "aa".repeat(16)
            ),
            1,
        ),
    ] {
        let (rows, columns) = flight_rows(&mut client, &query).await;
        assert_eq!(rows, expected_rows, "{query}");
        assert_eq!(columns, vec!["ts".to_string(), "trace_id".to_string()]);
    }
    server.stop().await;
}

/// ADR-1101 decision 1: `GetTables` lists every registered table over the
/// wire. It listed only `samples` before, which under-reported `logs` and
/// `spans` as well: a Flight client discovering the surface could not see four
/// of the tables it can query.
///
/// The wire order is by table name, which is what the Flight SQL specification
/// requires of a `CommandGetTables` response and what
/// `GetTablesBuilder::build` produces regardless of append order.
#[tokio::test]
async fn get_tables_lists_the_six_registered_tables() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let mut tokens = HashMap::new();
    tokens.insert("acme-token".to_string(), tenant);
    let state = sql_state(store, tokens);
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;

    let command = CommandGetTables::default();
    let info = client
        .get_flight_info(authed(descriptor(&command), "acme-token"))
        .await
        .expect("flight info")
        .into_inner();
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("a ticket");

    let stream = client
        .do_get(authed(ticket, "acme-token"))
        .await
        .expect("do get")
        .into_inner();
    let messages: Vec<FlightData> = stream.try_collect().await.expect("collect flight data");
    let names = table_names(&messages);
    assert_eq!(
        names,
        vec![
            "alerts".to_string(),
            "audit".to_string(),
            "exemplars".to_string(),
            "logs".to_string(),
            "samples".to_string(),
            "spans".to_string()
        ],
        "GetTables lists every registered table, in table-name order"
    );

    server.stop().await;
}

/// A ticket minted for one tenant, replayed with another tenant's credentials,
/// is denied over the wire. This is the same rule ravel-sql tests in-process,
/// asserted here against the real metadata path.
#[tokio::test]
async fn a_ticket_replayed_by_another_tenant_is_denied_over_the_wire() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let acme = TenantId::new("acme".to_string());
    let other = TenantId::new("other".to_string());
    publish_segment(store.as_ref(), &acme, "cpu", &[(100, 1.0)]).await;
    publish_segment(store.as_ref(), &other, "cpu", &[(100, 9.0)]).await;

    let mut tokens = HashMap::new();
    tokens.insert("acme-token".to_string(), acme);
    tokens.insert("other-token".to_string(), other);
    let state = sql_state(store, tokens);
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;

    let command = CommandStatementQuery {
        query: QUERY.to_string(),
        transaction_id: None,
    };
    let info = client
        .get_flight_info(authed(descriptor(&command), "acme-token"))
        .await
        .expect("flight info")
        .into_inner();
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("a ticket");

    let status = client
        .do_get(authed(ticket, "other-token"))
        .await
        .expect_err("cross-tenant redemption is denied");
    assert_eq!(status.code(), tonic::Code::PermissionDenied);

    server.stop().await;
}

/// The catalog surface requires credentials, and answers the registered table
/// set when it has them. The names and their schemas are pinned by
/// `get_tables_lists_the_six_registered_tables` below; what this one owns is
/// the default-deny.
#[tokio::test]
async fn the_table_listing_requires_credentials() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let mut tokens = HashMap::new();
    tokens.insert("acme-token".to_string(), tenant);
    let state = sql_state(store, tokens);
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;

    let command = CommandGetTables::default();
    let status = client
        .get_flight_info(Request::new(descriptor(&command)))
        .await
        .expect_err("no credentials, no metadata");
    assert_eq!(status.code(), tonic::Code::Unauthenticated);

    let info = client
        .get_flight_info(authed(descriptor(&command), "acme-token"))
        .await
        .expect("flight info")
        .into_inner();
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("a ticket");
    // The metadata ticket is the command itself, which is what lets
    // arrow-flight's dispatcher route the DoGet back to the right handler.
    let decoded = Any::decode(&*ticket.ticket).expect("an Any");
    assert!(
        decoded
            .unpack::<CommandGetTables>()
            .expect("decodes")
            .is_some()
    );

    let stream = client
        .do_get(authed(ticket, "acme-token"))
        .await
        .expect("do get")
        .into_inner();
    let batches = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
        stream.map_err(|status| arrow_flight::error::FlightError::Tonic(Box::new(status))),
    )
    .try_collect::<Vec<_>>()
    .await
    .expect("decode");
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 6, "one row per registered table");

    server.stop().await;
}

/// A query-only server's config over `tenant_resolver`, writing query audits
/// under `audit_pipeline`.
fn query_server_config(
    tenant_resolver: Arc<dyn ravel_tenant_resolve::TenantResolver>,
    audit_pipeline: Option<ravel_maintain::AuditPipelineConfig>,
) -> ServerConfig {
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline,
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::Query,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: FoldTaskConfig {
            enabled: false,
            fold_interval: Duration::from_secs(60),
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: false,
        cache_max_bytes: 256 * 1024 * 1024,
        catalog_cache_max_bytes: 256 * 1024 * 1024,
        process_memory_budget_bytes: u64::MAX,
        process_memory_budget_is_fallback: false,
        cache_dir: None,
        catalog_resolve_concurrency: None,
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    }
}

/// The binary registers the real Flight SQL service on the gRPC listener.
///
/// A query-only process binds gRPC only because `flight-sql` is on (gRPC
/// otherwise carries only OTLP ingest), and an unauthenticated
/// `GetFlightInfo` answering `UNAUTHENTICATED` rather than `UNIMPLEMENTED` is
/// what distinguishes the real service from C1a's stub.
#[tokio::test]
async fn the_server_registers_the_real_flight_sql_service() {
    let tenant = TenantId::new("acme");
    let mut tokens = HashMap::new();
    tokens.insert("testtoken".to_string(), tenant);
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());

    let config = query_server_config(tenant_resolver, Default::default());
    let running = ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("starts");
    let grpc_addr = running
        .grpc_addr
        .expect("query mode binds gRPC when flight-sql is on");

    let channel = tonic::transport::Channel::from_shared(format!("http://{grpc_addr}"))
        .expect("valid endpoint uri")
        .connect()
        .await
        .expect("Flight client connects");
    let mut client = FlightServiceClient::new(channel);

    let command = CommandStatementQuery {
        query: QUERY.to_string(),
        transaction_id: None,
    };
    let status = client
        .get_flight_info(Request::new(descriptor(&command)))
        .await
        .expect_err("no credentials");
    assert_eq!(
        status.code(),
        tonic::Code::Unauthenticated,
        "the real service authenticates; the C1a stub answered Unimplemented",
    );

    // ListFlights is genuinely not implemented, and stays that way.
    let status = client
        .list_flights(Criteria::default())
        .await
        .expect_err("list_flights is not part of the v1 surface");
    assert_eq!(status.code(), tonic::Code::Unimplemented);

    running.shutdown().await.expect("graceful shutdown");
}

/// A `Ticket` that is not a Flight SQL command at all is refused, not
/// dispatched. Pinned because the ticket is attacker-reachable bytes.
#[tokio::test]
async fn a_garbage_ticket_is_refused() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let mut tokens = HashMap::new();
    tokens.insert("acme-token".to_string(), tenant);
    let state = sql_state(store, tokens);
    let server = FlightServer::start(&state).await;
    let mut client = server.client().await;

    let status = client
        .do_get(authed(
            Ticket::new(vec![0xff, 0x00, 0x13, 0x37]),
            "acme-token",
        ))
        .await
        .expect_err("garbage is refused");
    assert_ne!(status.code(), tonic::Code::Ok);

    server.stop().await;
}

/// Deliverable 5, the reachable half of the ADR-0071 SQL lane.
///
/// This proves what is installable read-only:
///
/// 1. The Flight SQL surface is reachable end to end under the `flight-sql`
///    feature: `GetFlightInfo` returns exactly ONE endpoint (the coordinator
///    itself), `DoGet` streams the published rows back over a real channel, and
///    a second identical run is byte-for-byte identical (the result never
///    depends on whether distribution is engaged).
/// 2. The SQL lane's worker roster surface -- this crate's
///    [`ravel_sql::WorkerEndpoints`] impl over the ravel-fleet query-worker
///    registry ([`ravel_server::sql_distrib::FleetWorkerEndpoints`]) -- resolves
///    a live worker to its slice location (the worker's dedicated TLS fragment
///    listener), and [`distributed_flight_config`] carries that roster plus the
///    cost thresholds a coordinator would install.
///
/// It does NOT assert "distributed scan engages"; the cross-process fan-out
/// over the dedicated listener is `sql_slice_listener_e2e`. Here the config is
/// only built (not installed), so "byte-identical to distribution off" holds
/// over the single local path, which is what the two-run assertion records.
#[tokio::test]
async fn distributed_flight_sql_reachable_end_to_end() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let samples = [(100i64, 1.5f64), (200, 2.5), (300, -0.0)];
    publish_segment(store.as_ref(), &tenant, "cpu", &samples).await;

    let mut tokens = HashMap::new();
    tokens.insert("acme-token".to_string(), tenant);
    let state = sql_state(store, tokens);
    let server = FlightServer::start(&state).await;
    let client = server.client().await;

    let command = CommandStatementQuery {
        query: QUERY.to_string(),
        transaction_id: None,
    };

    // One statement query, twice: the result must not depend on distribution.
    let run = |mut client: FlightServiceClient<tonic::transport::Channel>| {
        let command = command.clone();
        async move {
            let info = client
                .get_flight_info(authed(descriptor(&command), "acme-token"))
                .await
                .expect("flight info")
                .into_inner();
            assert_eq!(
                info.endpoint.len(),
                1,
                "a Flight SQL client must see exactly one endpoint (the coordinator)"
            );
            let ticket = info.endpoint[0]
                .ticket
                .clone()
                .expect("the single endpoint carries a ticket");
            let stream = client
                .do_get(authed(ticket, "acme-token"))
                .await
                .expect("do get")
                .into_inner();
            decode(stream).await.expect("decode")
        }
    };

    let first = run(client.clone()).await;
    let second = run(client.clone()).await;
    assert_eq!(first.0, samples.len(), "every published sample comes back");
    assert_eq!(first.1, vec!["ts".to_string(), "value".to_string()]);
    assert_eq!(
        first, second,
        "the result is byte-identical run to run (distribution off is the only path)"
    );

    // The SQL-lane worker roster surface: a live worker resolves to its slice
    // location, the dedicated TLS fragment listener (ADR-1689 decision 1).
    let worker_endpoint = "10.0.0.7:4319".to_string();
    let live_workers = Arc::new(parking_lot::RwLock::new(Arc::new(vec![
        QueryWorkerRecord {
            process_id: "worker-a".to_string(),
            fragment_endpoint: worker_endpoint.clone(),
            protocol_version: ravel_query::distrib::codec::PROTOCOL_VERSION,
            started_unix_ns: 0,
        },
    ])));
    let thresholds = ravel_query::distrib::partition::DistribThresholds {
        min_store_bytes: 0,
        min_segments: 0,
        max_parallel_slices: 8,
    };
    // An empty self-id cell: this fixture has no query-worker identity of its
    // own, so nothing is excluded from the roster. The coordinator's
    // self-exclusion has its own cases in `sql_distrib`.
    let self_id = Arc::new(std::sync::OnceLock::new());
    let config = distributed_flight_config(live_workers, self_id, thresholds);
    assert_eq!(
        config.workers.endpoints(),
        vec![format!("https://{worker_endpoint}")],
        "the fleet-backed WorkerEndpoints resolves the live worker to its Flight location"
    );

    server.stop().await;
}

const LABELLED_TOKEN: &str = "acme-labelled-token";
const PLAIN_TOKEN: &str = "acme-plain-token";

/// A resolver for `tenant` holding a token whose principal carries the
/// subject `alice` and one whose principal carries none.
fn subject_resolver(tenant: &TenantId) -> Arc<dyn ravel_tenant_resolve::TenantResolver> {
    let mut labelled = ravel_tenant_resolve::Principal::tenant_only(tenant.clone());
    labelled.subject = Some(
        ravel_tenant_resolve::Subject::new(
            ravel_tenant_resolve::SubjectSource::StaticToken,
            "alice",
        )
        .expect("a valid subject"),
    );
    Arc::new(
        ravel_tenant_resolve::StaticBearerTokenResolver::with_principals(HashMap::from([
            (LABELLED_TOKEN.to_string(), labelled),
            (
                PLAIN_TOKEN.to_string(),
                ravel_tenant_resolve::Principal::tenant_only(tenant.clone()),
            ),
        ])),
    )
}

fn required_audit() -> Option<ravel_maintain::AuditPipelineConfig> {
    Some(ravel_maintain::AuditPipelineConfig {
        audit_mode: ravel_maintain::AuditMode::Required,
        ..Default::default()
    })
}

/// [`authed`], plus client-supplied subject headers no record may carry.
fn spoofed<T>(message: T, token: &str) -> Request<T> {
    let mut request = authed(message, token);
    let metadata = request.metadata_mut();
    metadata.insert("x-ravel-subject", "mallory".parse().expect("ascii"));
    metadata.insert("x-ravel-client-cert-cn", "mallory".parse().expect("ascii"));
    request
}

async fn grpc_client(
    running: &ravel_server::Running,
) -> FlightServiceClient<tonic::transport::Channel> {
    let grpc_addr = running
        .grpc_addr
        .expect("query mode binds gRPC when flight-sql is on");
    let channel = tonic::transport::Channel::from_shared(format!("http://{grpc_addr}"))
        .expect("valid endpoint uri")
        .connect()
        .await
        .expect("Flight client connects");
    FlightServiceClient::new(channel)
}

/// Every `kind=query` record on `tenant`'s query-audit shard.
async fn query_audit_records(store: &dyn ObjectStoreBackend, tenant: &TenantId) -> Vec<LogRecord> {
    let prefix = keys::commit_shard_prefix(
        &tenant.hash(),
        Signal::Audit,
        ravel_maintain::QUERY_AUDIT_SHARD,
    )
    .expect("audit commit prefix");
    let cfg = RlogConfig::default();
    let mut out = Vec::new();
    for meta in ravel_object_store::list_all(store, &prefix)
        .await
        .expect("list audit commits")
    {
        let got = store
            .get(&meta.key, ravel_object_store::GetRange::Full)
            .await
            .expect("get commit");
        let commit = record::decode(&got.data).expect("decode commit");
        let data_key = keys::reconstruct_data_key(&commit).expect("data key");
        let object = store
            .get(&data_key, ravel_object_store::GetRange::Full)
            .await
            .expect("get data");
        let reader =
            ravel_logseg::RlogReader::new(object.data.as_ref(), &cfg).expect("rlog reader");
        let (rows, _stats) = reader
            .scan(&ravel_logseg::Predicate::And(Vec::new()))
            .expect("scan");
        out.extend(
            rows.into_iter()
                .filter(|r| attr(r, "kind") == Some("query")),
        );
    }
    out
}

/// [`query_audit_records`] once it holds `want` records. A `DoGet` records
/// its audit as the stream ends, which can land just after the client has
/// read the last message.
async fn await_query_audit_records(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    want: usize,
) -> Vec<LogRecord> {
    for _ in 0..100 {
        let records = query_audit_records(store, tenant).await;
        if records.len() >= want {
            return records;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    query_audit_records(store, tenant).await
}

fn attr<'a>(row: &'a LogRecord, key: &str) -> Option<&'a str> {
    row.attrs
        .iter()
        .find(|(k, _)| k == key)
        .and_then(|(_, v)| match v {
            AttrValue::Str(s) => Some(s.as_str()),
            _ => None,
        })
}

/// A Flight SQL statement run through the real server writes a query-audit
/// record naming the subject the caller's configured token carries, with its
/// source; a token with no subject leaves both attributes off. Client-supplied
/// `x-ravel-subject` and `x-ravel-client-cert-cn` metadata, sent with both
/// tokens, reaches no record.
#[tokio::test]
async fn a_flight_sql_statement_audits_the_callers_configured_subject() {
    const PLAIN_QUERY: &str = "SELECT value FROM samples ORDER BY ts";
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme");
    publish_segment(store.as_ref(), &tenant, "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = ravel_server::start(
        query_server_config(subject_resolver(&tenant), required_audit()),
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("starts");
    let mut client = grpc_client(&running).await;

    for (token, query) in [(LABELLED_TOKEN, QUERY), (PLAIN_TOKEN, PLAIN_QUERY)] {
        let command = CommandStatementQuery {
            query: query.to_string(),
            transaction_id: None,
        };
        let info = client
            .get_flight_info(spoofed(descriptor(&command), token))
            .await
            .expect("flight info")
            .into_inner();
        let ticket = info
            .endpoint
            .first()
            .expect("one endpoint")
            .ticket
            .clone()
            .expect("a ticket");
        let stream = client
            .do_get(spoofed(ticket, token))
            .await
            .expect("do get")
            .into_inner();
        let (rows, _) = decode(stream).await.expect("decode");
        assert_eq!(rows, 2, "{token}: every published sample comes back");
    }

    let records = await_query_audit_records(store.as_ref(), &tenant, 2).await;
    assert_eq!(records.len(), 2, "one record per statement");
    let by_text = |text: &str| {
        records
            .iter()
            .find(|row| attr(row, "query.text") == Some(text))
            .unwrap_or_else(|| panic!("no audit record for {text:?}"))
    };
    let labelled = by_text(QUERY);
    assert_eq!(attr(labelled, "query.status"), Some("ok"));
    assert_eq!(
        attr(labelled, ravel_maintain::ATTR_PRINCIPAL_SUBJECT),
        Some("alice")
    );
    assert_eq!(
        attr(labelled, ravel_maintain::ATTR_PRINCIPAL_SUBJECT_SOURCE),
        Some("static_token")
    );
    let plain = by_text(PLAIN_QUERY);
    for key in [
        ravel_maintain::ATTR_PRINCIPAL_SUBJECT,
        ravel_maintain::ATTR_PRINCIPAL_SUBJECT_SOURCE,
    ] {
        assert!(
            !plain.attrs.iter().any(|(k, _)| k == key),
            "a token without a subject leaves {key} off"
        );
    }
    for row in &records {
        assert_eq!(
            attr(row, "query.tenant"),
            Some(tenant.hash().to_hex().as_str())
        );
        for (key, value) in &row.attrs {
            assert!(
                !matches!(value, AttrValue::Str(s) if s.contains("mallory")),
                "client metadata reached the record under {key}"
            );
        }
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// A Flight SQL statement that fails before its stream starts writes its
/// `error` record naming the caller's subject. Every segment GET reports the
/// object missing, so `GetFlightInfo` (which reads no segment) answers and the
/// `DoGet` fails before its first batch.
#[tokio::test]
async fn a_flight_sql_statement_failing_before_its_stream_audits_the_subject() {
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
    };

    let memory = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme");
    publish_segment(memory.as_ref(), &tenant, "m", &[(100, 1.0), (200, 2.5)]).await;
    let faulty = Arc::new(FaultStore::new(
        Arc::clone(&memory),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
                .with_key_contains("/m/l0/")
                .with_occurrence(Occurrence::Always),
        ),
    ));
    let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulty) as Arc<dyn ObjectStoreBackend>;
    let running = ravel_server::start(
        query_server_config(subject_resolver(&tenant), required_audit()),
        store.clone(),
        store,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("starts");
    let mut client = grpc_client(&running).await;

    let command = CommandStatementQuery {
        query: QUERY.to_string(),
        transaction_id: None,
    };
    let info = client
        .get_flight_info(spoofed(descriptor(&command), LABELLED_TOKEN))
        .await
        .expect("flight info")
        .into_inner();
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("a ticket");
    let failed = match client.do_get(spoofed(ticket, LABELLED_TOKEN)).await {
        Err(status) => Err(status.to_string()),
        Ok(stream) => decode(stream.into_inner())
            .await
            .map_err(|err| err.to_string()),
    };
    assert!(failed.is_err(), "the statement fails: {failed:?}");
    assert!(
        faulty.fault_count(Op::Get, FaultKind::NotFoundBlip) > 0,
        "the segment fault fired"
    );

    let records = await_query_audit_records(memory.as_ref(), &tenant, 1).await;
    assert_eq!(records.len(), 1, "one record for the failed statement");
    let row = &records[0];
    assert_eq!(attr(row, "query.status"), Some("error"));
    assert_eq!(
        attr(row, ravel_maintain::ATTR_PRINCIPAL_SUBJECT),
        Some("alice")
    );
    assert_eq!(
        attr(row, ravel_maintain::ATTR_PRINCIPAL_SUBJECT_SOURCE),
        Some("static_token")
    );
    for (key, value) in &row.attrs {
        assert!(
            !matches!(value, AttrValue::Str(s) if s.contains("mallory")),
            "client metadata reached the record under {key}"
        );
    }

    running.shutdown().await.expect("graceful shutdown");
}
