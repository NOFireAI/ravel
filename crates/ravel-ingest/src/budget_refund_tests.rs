//! When a request's byte-budget charge comes back, through the three routers
//! and all five charge sites (ADR-5567 decision 1). Every expected figure is a
//! sum of the charge estimates of the rows a test sent, never a reading of the
//! gauge. Time is tokio's paused clock; the commit PUTs of chosen shards are
//! held in a [`FaultStore`] until a test releases them.
#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use proptest::prelude::*;
use ravel_logseg::{ColumnarLogBatch, LogRecord, stream_attrs_bytes};
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_otlp::traces_normalize::NormalizedSpan;
use ravel_rspan::StatusCode;
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{
    Exemplar, Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId, shard_for,
    shard_for_log,
};

use crate::budget::{IngestByteBudget, IngestByteBudgetLimit};
use crate::config::{IngestBudgetRefund, IngestConfig};
use crate::error::WriteError;
use crate::log_error::LogWriteError;
use crate::log_router::{
    FixedClock, LogIngestRouter, SubmitPiecesError, buffer_all, partition_columnar,
};
use crate::log_shard::{est_columnar_bytes, est_record_bytes};
use crate::pending_ack::PendingAckBudget;
use crate::router::{IngestRouter, WriteMode};
use crate::span_error::SpanWriteError;
use crate::span_router::{SpanIngestRouter, shard_for_span};
use crate::span_shard::est_span_bytes;
use crate::value::{IngestExemplar, IngestPoint, IngestValue};

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const ACK_DEADLINE: Duration = Duration::from_secs(5);
const SHARDS: usize = 4;

/// One figure for each shard.
type ByShard = [u64; SHARDS];

fn tenant() -> TenantId {
    TenantId::new("acme")
}

/// The five charge sites.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Path {
    LogsColumnar,
    LogPieces,
    LogRows,
    Metrics,
    Spans,
}

const PATHS: [Path; 5] = [
    Path::LogsColumnar,
    Path::LogPieces,
    Path::LogRows,
    Path::Metrics,
    Path::Spans,
];

#[derive(Clone)]
enum Payload {
    Columnar(Box<ColumnarLogBatch>),
    Pieces(Vec<(u32, ColumnarLogBatch)>),
    Rows(Vec<NormalizedLogRecord>),
    Metrics(Vec<IngestPoint>, Vec<IngestExemplar>),
    Spans(Vec<NormalizedSpan>),
}

/// The first of `make(0)`, `make(1)`, ... that `shard_of` puts on `shard`.
fn on_shard<T>(shard: usize, make: impl Fn(u64) -> T, shard_of: impl Fn(&T) -> u32) -> T {
    (0..10_000)
        .map(make)
        .find(|item| shard_of(item) as usize == shard)
        .expect("an item for every shard")
}

/// `rows[i]` log records on each shard `i`, whose first has `pad[i]` bytes of
/// body.
fn log_records(rows: ByShard, pad: ByShard) -> Vec<NormalizedLogRecord> {
    let mut records = Vec::new();
    for shard in 0..SHARDS {
        let (stream_id, stream_attrs) = on_shard(
            shard,
            |i| {
                let name = AttrValue::Str(format!("service-{i:05}"));
                let resource = vec![("service.name".to_string(), name)];
                let id = log_stream_id(&resource, "scope", "", &[]);
                (id, stream_attrs_bytes(&resource, "scope", "", &[]))
            },
            |(id, _)| shard_for_log(id, SHARDS as u32),
        );
        let stream_attrs: Arc<[u8]> = stream_attrs.into();
        for row in 0..rows[shard] {
            let body = if row == 0 { pad[shard] } else { 0 };
            records.push(NormalizedLogRecord {
                stream_id,
                stream_attrs: Arc::clone(&stream_attrs),
                ts_ns: BASE_NS + row as i64,
                observed_ts_ns: BASE_NS,
                severity_num: 9,
                severity_text: String::new(),
                body: "x".repeat(body as usize),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            });
        }
    }
    records
}

fn columnar(records: Vec<NormalizedLogRecord>) -> ColumnarLogBatch {
    let records: Vec<LogRecord> = records
        .into_iter()
        .map(|r| LogRecord {
            stream_id: r.stream_id,
            stream_attrs: r.stream_attrs.to_vec(),
            ts_ns: r.ts_ns,
            observed_ts_ns: r.observed_ts_ns,
            severity_num: r.severity_num,
            severity_text: r.severity_text,
            body: r.body,
            trace_id: r.trace_id,
            span_id: r.span_id,
            flags: r.flags,
            attrs: r.attrs,
        })
        .collect();
    ColumnarLogBatch::from_records(&records)
}

fn pieces(batch: ColumnarLogBatch) -> Vec<(u32, ColumnarLogBatch)> {
    partition_columnar(batch, SHARDS as u32).expect("partition")
}

/// A point of a series on `shard` with `pad` bytes over two labels, since one
/// label value is at most 64 KiB.
fn point(shard: usize, pad: u64, ts_ns: i64) -> IngestPoint {
    let (series_id, labels) = on_shard(
        shard,
        |i| {
            let label = |name: &str, value: String| Label {
                name: name.to_string(),
                value,
            };
            let name = format!("metric_{i:05}");
            let labels = LabelSet::new(vec![
                label(METRIC_NAME_LABEL, name.clone()),
                label("pad_a", "x".repeat(pad as usize / 2)),
                label("pad_b", "x".repeat(pad.div_ceil(2) as usize)),
            ])
            .expect("labels");
            let id = SeriesId::compute(&tenant(), &name, &labels).expect("series id");
            (id, labels)
        },
        |(id, _)| shard_for(id, SHARDS as u32),
    );
    IngestPoint {
        series_id,
        labels: Arc::new(labels),
        value: IngestValue::Scalar(Sample { ts_ns, value: 1.0 }),
    }
}

fn exemplar_of(point: &IngestPoint) -> IngestExemplar {
    IngestExemplar {
        series_id: point.series_id,
        exemplar: Exemplar {
            ts_ns: BASE_NS,
            value_bits: 1.0f64.to_bits(),
            trace_id: [1; 16],
            span_id: [1; 8],
            filtered_attributes: Vec::new(),
        },
    }
}

/// `rows[i]` rows on each shard `i`, the first with `pad[i]` bytes of text. A
/// metrics request has an exemplar for each shard too.
fn build(path: Path, rows: ByShard, pad: ByShard) -> Payload {
    match path {
        Path::LogsColumnar => Payload::Columnar(Box::new(columnar(log_records(rows, pad)))),
        Path::LogPieces => Payload::Pieces(pieces(columnar(log_records(rows, pad)))),
        Path::LogRows => Payload::Rows(log_records(rows, pad)),
        Path::Metrics => {
            let (mut points, mut exemplars) = (Vec::new(), Vec::new());
            for shard in 0..SHARDS {
                let first = point(shard, pad[shard], BASE_NS);
                exemplars.push(exemplar_of(&first));
                points.push(first);
                // Fixed labels, so that only the first point's bytes move.
                let rest = (1..rows[shard]).map(|row| point(shard, 0, BASE_NS + row as i64));
                points.extend(rest);
            }
            Payload::Metrics(points, exemplars)
        }
        Path::Spans => {
            let mut spans = Vec::new();
            for shard in 0..SHARDS {
                let trace_id = on_shard(
                    shard,
                    |i| {
                        let mut id = [0u8; 16];
                        id[..8].copy_from_slice(&(i + 1).to_le_bytes());
                        id
                    },
                    |id| shard_for_span(id, SHARDS as u32),
                );
                for row in 0..rows[shard] {
                    let name = if row == 0 { pad[shard] } else { 0 };
                    spans.push(NormalizedSpan {
                        trace_id,
                        span_id: (row + 1).to_le_bytes(),
                        parent_span_id: None,
                        name: "x".repeat(name as usize),
                        start_ts_ns: BASE_NS,
                        end_ts_ns: BASE_NS + 100,
                        status_code: StatusCode::Unset,
                        status_message: None,
                        attrs: vec![("service.name".to_string(), "checkout".to_string())],
                    });
                }
            }
            Payload::Spans(spans)
        }
    }
}

impl Payload {
    /// Each shard's bytes by the estimate its path is charged with.
    fn bytes_by_shard(&self) -> ByShard {
        let mut bytes = [0; SHARDS];
        match self {
            Payload::Columnar(batch) => {
                return Payload::Pieces(pieces(*batch.clone())).bytes_by_shard();
            }
            Payload::Pieces(pieces) => {
                for (shard, piece) in pieces {
                    bytes[*shard as usize] += est_columnar_bytes(piece) as u64;
                }
            }
            Payload::Rows(records) => {
                for record in records {
                    let shard = shard_for_log(&record.stream_id, SHARDS as u32);
                    bytes[shard as usize] += est_record_bytes(record) as u64;
                }
            }
            Payload::Metrics(points, exemplars) => {
                for point in points {
                    let shard = shard_for(&point.series_id, SHARDS as u32);
                    bytes[shard as usize] += point.est_charge_bytes();
                }
                for exemplar in exemplars {
                    let shard = shard_for(&exemplar.series_id, SHARDS as u32);
                    bytes[shard as usize] += exemplar.est_bytes() as u64;
                }
            }
            Payload::Spans(spans) => {
                for span in spans {
                    let shard = shard_for_span(&span.trace_id, SHARDS as u32);
                    bytes[shard as usize] += est_span_bytes(span) as u64;
                }
            }
        }
        bytes
    }
}

/// A request with `rows[i]` rows and exactly `bytes[i]` charged bytes on each
/// shard `i`.
fn request(path: Path, rows: ByShard, bytes: ByShard) -> Payload {
    let bare = build(path, rows, [0; SHARDS]).bytes_by_shard();
    let pad = std::array::from_fn(|i| {
        bytes[i]
            .checked_sub(bare[i])
            .expect("room for the rows' fixed bytes")
    });
    let payload = build(path, rows, pad);
    assert_eq!(payload.bytes_by_shard(), bytes);
    payload
}

#[derive(Debug, PartialEq, Eq)]
enum Refused {
    Budget,
    DeadShard,
    ShardCount,
}

impl From<LogWriteError> for Refused {
    fn from(error: LogWriteError) -> Self {
        match error {
            LogWriteError::BufferBudgetExceeded => Refused::Budget,
            LogWriteError::ShardUnavailable => Refused::DeadShard,
            other => panic!("unexpected refusal: {other:?}"),
        }
    }
}

enum Router {
    Logs(LogIngestRouter),
    Metrics(IngestRouter),
    Spans(SpanIngestRouter),
}

impl Router {
    async fn submit(&self, payload: Payload, shard_count: u32) -> Result<(), Refused> {
        let (tenant, mode) = (tenant(), WriteMode::Buffered);
        match (self, payload) {
            (Router::Logs(router), Payload::Columnar(batch)) => {
                let submitted = router.submit_columnar(tenant, *batch, mode, ACK_DEADLINE);
                submitted.await.map(|_| ()).map_err(Refused::from)
            }
            (Router::Logs(router), Payload::Pieces(pieces)) => router
                .submit_pieces(tenant, shard_count, pieces, mode, ACK_DEADLINE, None)
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    SubmitPiecesError::ShardCountMismatch(_) => Refused::ShardCount,
                    SubmitPiecesError::Refused(error) => error.into(),
                }),
            (Router::Logs(router), Payload::Rows(records)) => {
                let submitted = router.submit(tenant, records, mode, ACK_DEADLINE);
                submitted.await.map(|_| ()).map_err(Refused::from)
            }
            (Router::Metrics(router), Payload::Metrics(points, exemplars)) => router
                .submit_values_with_exemplars(tenant, points, exemplars, mode, ACK_DEADLINE)
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    WriteError::BufferBudgetExceeded => Refused::Budget,
                    WriteError::ShardUnavailable => Refused::DeadShard,
                    other => panic!("unexpected refusal: {other:?}"),
                }),
            (Router::Spans(router), Payload::Spans(spans)) => router
                .submit(tenant, spans, mode, ACK_DEADLINE)
                .await
                .map(|_| ())
                .map_err(|error| match error {
                    SpanWriteError::BufferBudgetExceeded => Refused::Budget,
                    SpanWriteError::ShardUnavailable => Refused::DeadShard,
                    other => panic!("unexpected refusal: {other:?}"),
                }),
            _ => panic!("the payload is another router's"),
        }
    }

    async fn flush_all(&self) {
        match self {
            Router::Logs(router) => router.flush_all().await,
            Router::Metrics(router) => router.flush_all().await,
            Router::Spans(router) => router.flush_all().await,
        }
    }

    /// Acknowledged rows in no commit record.
    fn unwritten(&self) -> u64 {
        match self {
            Router::Logs(router) => router.metrics_snapshot().acked_rows.unwritten,
            Router::Metrics(router) => router.metrics_snapshot().acked_rows.unwritten,
            Router::Spans(router) => router.metrics_snapshot().acked_rows.unwritten,
        }
    }

    fn queue_shutdown(&self, shard: usize) {
        match self {
            Router::Logs(router) => router.queue_shutdown(shard),
            Router::Metrics(router) => router.queue_shutdown(shard),
            Router::Spans(router) => router.queue_shutdown(shard),
        }
    }
}

struct Rig {
    router: Arc<Router>,
    budget: Arc<IngestByteBudget>,
    commits: GateHandle,
}

impl Rig {
    /// A router for `path` that flushes only on `flush_all`, over a store that
    /// holds the commit PUTs of the shards in `held`.
    fn new(path: Path, rule: IngestBudgetRefund, ceiling: u64, held: &[usize]) -> Self {
        let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let hold = |shard: &usize| {
            let commits = Some(format!("/c/{shard:04}/"));
            store.hold(Op::Put, commits, Occurrence::Always)
        };
        // Every handle of one store sees all of its held calls.
        let gates: Vec<GateHandle> = held.iter().map(hold).collect();
        let commits = gates.into_iter().next().expect("a held shard");
        let config = IngestConfig {
            budget_refund: rule,
            ..buffer_all()
        };
        let clock = Arc::new(FixedClock(BASE_NS));
        let acks = Arc::new(PendingAckBudget::new(0));
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(ceiling));
        let installed = Arc::clone(&budget);
        let router = match path {
            Path::LogsColumnar | Path::LogPieces | Path::LogRows => Router::Logs(
                LogIngestRouter::new(config, store, clock, acks).with_budget(installed),
            ),
            Path::Metrics => Router::Metrics(
                IngestRouter::new(config, store, Signal::Metrics, clock, acks)
                    .with_budget(installed),
            ),
            Path::Spans => Router::Spans(
                SpanIngestRouter::new(config, store, clock, acks).with_budget(installed),
            ),
        };
        Rig {
            router: Arc::new(router),
            budget,
            commits,
        }
    }

    async fn submit(&self, payload: &Payload) -> Result<(), Refused> {
        self.router.submit(payload.clone(), SHARDS as u32).await
    }

    /// The gauge and the acknowledged rows in no commit record.
    fn held(&self) -> (u64, u64) {
        (self.budget.in_flight_bytes(), self.router.unwritten())
    }

    /// Starts a flush of every shard and runs it until `held` commit PUTs are
    /// held and every other flush has ended.
    async fn flush_until_held(&self, held: usize) -> tokio::task::JoinHandle<()> {
        let router = Arc::clone(&self.router);
        let flush = tokio::spawn(async move { router.flush_all().await });
        settle().await;
        assert_eq!(self.commits.held_count(), held);
        flush
    }

    /// Lets the held commit PUTs of `shard` through and their flushes end.
    async fn release(&self, shard: usize) {
        let prefix = format!("/c/{shard:04}/");
        let held = self.commits.held_details();
        let mut ids = held.iter().filter(|(_, _, key)| key.contains(&prefix));
        assert!(ids.all(|(id, _, _)| self.commits.release(*id)));
        settle().await;
    }
}

/// The paused clock advances only once every task waits, so this returns when
/// nothing but held PUTs is left to run.
async fn settle() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// Four shards with unequal bytes and rows, the commit PUT of shard 0 held, 20
/// requests, every shard flushed.
async fn one_held_shard(path: Path, rule: IngestBudgetRefund) {
    const REQUESTS: u64 = 20;
    const ROWS: ByShard = [3, 1, 4, 2];
    const BYTES: ByShard = [4_000, 9_000, 2_500, 6_000];
    let payload = request(path, ROWS, BYTES);
    let rig = Rig::new(path, rule, 1 << 30, &[0]);
    for _ in 0..REQUESTS {
        rig.submit(&payload).await.expect("admitted");
    }
    let charged = REQUESTS * BYTES.iter().sum::<u64>();
    let rows = REQUESTS * ROWS.iter().sum::<u64>();
    assert_eq!(rig.held(), (charged, rows), "nothing flushed yet");

    let flush = rig.flush_until_held(1).await;
    let gauge = match rule {
        IngestBudgetRefund::ShardPiece => REQUESTS * BYTES[0],
        IngestBudgetRefund::Request => charged,
    };
    assert_eq!(rig.held(), (gauge, REQUESTS * ROWS[0]), "{path:?} {rule:?}");

    rig.release(0).await;
    flush.await.expect("flush_all");
    assert_eq!(rig.held(), (0, 0));
}

/// The same body on each path; under [`IngestBudgetRefund::Request`] the held
/// shard keeps the whole charge of every request.
macro_rules! one_held_shard_on {
    ($($name:ident: $path:expr,)*) => {$(
        mod $name {
            use super::*;

            #[tokio::test(start_paused = true)]
            async fn one_held_shard_keeps_only_its_own_bytes_charged() {
                one_held_shard($path, IngestBudgetRefund::ShardPiece).await;
                one_held_shard($path, IngestBudgetRefund::Request).await;
            }
        }
    )*};
}

one_held_shard_on! {
    logs_columnar: Path::LogsColumnar,
    log_pieces: Path::LogPieces,
    log_rows: Path::LogRows,
    metrics: Path::Metrics,
    spans: Path::Spans,
}

/// Shard 0 gets an exemplar and no point. Its flush writes nothing, and the
/// bytes that come back then are the exemplar's.
#[tokio::test(start_paused = true)]
async fn a_shard_that_gets_only_exemplars_has_a_part() {
    let (one, two) = (point(1, 500, BASE_NS), point(2, 90, BASE_NS));
    let alone = exemplar_of(&point(0, 0, BASE_NS));
    let bytes = [
        alone.est_bytes() as u64,
        one.est_charge_bytes(),
        two.est_charge_bytes(),
        0,
    ];
    let payload = Payload::Metrics(vec![one, two], vec![alone]);
    assert_eq!(payload.bytes_by_shard(), bytes);
    let rig = Rig::new(
        Path::Metrics,
        IngestBudgetRefund::ShardPiece,
        1 << 30,
        &[1, 2],
    );
    rig.submit(&payload).await.expect("admitted");
    assert_eq!(rig.held(), (bytes.iter().sum(), 2));

    let flush = rig.flush_until_held(2).await;
    assert_eq!(rig.held(), (bytes[1] + bytes[2], 2));
    rig.release(1).await;
    assert_eq!(rig.held(), (bytes[2], 1));
    rig.release(2).await;
    flush.await.expect("flush_all");
    assert_eq!(rig.held(), (0, 0));
}

/// Shard 2's actor ends while a request waits for room in its mailbox, after
/// the pieces of shards 0 and 1 were sent.
#[tokio::test(start_paused = true)]
async fn unsent_parts_refund_when_submit_returns_early() {
    const BYTES: ByShard = [4_000, 9_000, 2_500, 6_000];
    for path in PATHS {
        let payload = request(path, [1; SHARDS], BYTES);
        let rig = Rig::new(path, IngestBudgetRefund::ShardPiece, 1 << 30, &[0, 1]);
        // A first request reads the tenant's provisioning record, so the next
        // submit does not wait before its first send.
        rig.submit(&payload).await.expect("admitted");
        let flush = rig.flush_until_held(2).await;
        rig.release(0).await;
        rig.release(1).await;
        flush.await.expect("flush_all");
        assert_eq!(rig.held(), (0, 0));

        rig.router.queue_shutdown(2);
        assert_eq!(
            rig.submit(&payload).await,
            Err(Refused::DeadShard),
            "{path:?}"
        );
        let gauge = || rig.budget.in_flight_bytes();
        assert_eq!(gauge(), BYTES[0] + BYTES[1], "{path:?}: the sent parts");

        let flush = rig.flush_until_held(2).await;
        assert_eq!(gauge(), BYTES[0] + BYTES[1], "{path:?}: flushes open");
        rig.release(1).await;
        assert_eq!(gauge(), BYTES[0], "{path:?}: shard 1's flush ended");
        rig.release(0).await;
        flush.await.expect("flush_all");
        assert_eq!(gauge(), 0, "{path:?}");
    }
}

/// The bulk loader's path: a charge on the loader's own budget, corrected to
/// the batch's heap bytes before the submit.
#[tokio::test(start_paused = true)]
async fn callers_charge_is_split_by_piece_bytes() {
    const BYTES: ByShard = [4_000, 9_000, 2_500, 6_000];
    let Payload::Columnar(batch) = request(Path::LogsColumnar, [3, 1, 4, 2], BYTES) else {
        panic!("a columnar payload");
    };
    let heap = batch.heap_bytes() as u64;
    let estimate: u64 = BYTES.iter().sum();
    assert_ne!(heap, estimate);
    let part = |shard: usize| heap * BYTES[shard] / estimate;
    let mut parts: ByShard = std::array::from_fn(part);
    parts[3] = heap - parts[0] - parts[1] - parts[2];

    let rig = Rig::new(
        Path::LogsColumnar,
        IngestBudgetRefund::ShardPiece,
        1 << 30,
        &[0, 1, 2, 3],
    );
    let Router::Logs(router) = rig.router.as_ref() else {
        panic!("a logs router");
    };
    let loader = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1 << 20));
    let mut charge = loader.charge_waiting(estimate);
    charge.resize_waiting(heap);
    assert_eq!(loader.in_flight_bytes(), heap);
    let submitted = router
        .submit_columnar_charged(tenant(), *batch, WriteMode::Buffered, ACK_DEADLINE, charge)
        .await;
    assert!(submitted.is_ok());
    assert_eq!(loader.in_flight_bytes(), heap, "the parts add up");

    let flush = rig.flush_until_held(SHARDS).await;
    let mut left = heap;
    for shard in [2, 0, 3, 1] {
        rig.release(shard).await;
        left -= parts[shard];
        assert_eq!(loader.in_flight_bytes(), left, "shard {shard}");
    }
    flush.await.expect("flush_all");
    assert_eq!(left, 0);
    assert_eq!(rig.budget.peak_bytes(), 0, "the router charged nothing");
}

/// Every order of the four shards.
fn orders() -> Vec<[usize; SHARDS]> {
    let mut orders = Vec::new();
    for code in 0..SHARDS.pow(4) {
        let order = std::array::from_fn(|i| code / SHARDS.pow(i as u32) % SHARDS);
        if (0..SHARDS).all(|shard| order.contains(&shard)) {
            orders.push(order);
        }
    }
    orders
}

/// One request's ledger through `path`, flushed in every order, with a second
/// request that does not fit beside it, then the early returns.
async fn ledger(path: Path, bytes: ByShard, dead: usize) {
    const ROWS: ByShard = [1, 2, 1, 3];
    let payload = request(path, ROWS, bytes);
    let total: u64 = bytes.iter().sum();
    let (all_rows, ceiling) = (ROWS.iter().sum::<u64>(), total + total / 2);
    let rig = Rig::new(path, IngestBudgetRefund::ShardPiece, ceiling, &[0, 1, 2, 3]);
    for order in orders() {
        rig.submit(&payload).await.expect("fits");
        assert_eq!(rig.held(), (total, all_rows));
        let shed = rig.budget.shed_total();
        assert_eq!(rig.submit(&payload).await, Err(Refused::Budget));
        assert_eq!(rig.held(), (total, all_rows), "the refused request");
        assert_eq!(rig.budget.peak_bytes(), total, "the refused request");
        assert_eq!(rig.budget.shed_total(), shed + 1);

        let flush = rig.flush_until_held(SHARDS).await;
        let (mut gauge, mut rows) = (total, all_rows);
        for shard in order {
            rig.release(shard).await;
            gauge -= bytes[shard];
            rows -= ROWS[shard];
            assert_eq!(rig.held(), (gauge, rows), "{path:?} {order:?} at {shard}");
        }
        flush.await.expect("flush_all");
        assert_eq!(gauge, 0);
    }

    if let Payload::Pieces(pieces) = &payload {
        // Split for one shard, where every stream routes to shard 0.
        let piece = Payload::Pieces(vec![(0, pieces[0].1.clone())]);
        let refused = rig.router.submit(piece, 1).await;
        assert_eq!(refused, Err(Refused::ShardCount));
        assert_eq!(rig.held(), (0, 0), "a shard-count mismatch");
    }
    rig.router.queue_shutdown(dead);
    settle().await;
    assert_eq!(rig.submit(&payload).await, Err(Refused::DeadShard));
    assert_eq!(rig.held(), (0, 0), "shard {dead} is dead");
    assert!(rig.budget.peak_bytes() <= ceiling);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    /// A request with about 90, 6, 3 and 1 percent of its bytes on four shards,
    /// on each path.
    #[test]
    fn ledger_holds_under_every_flush_order(
        percent in Just([90u64, 6, 3, 1]).prop_shuffle(),
        unit in 1_400u64..1_420,
        jitter in proptest::array::uniform4(0u64..7),
        dead in 0..SHARDS,
    ) {
        let bytes = std::array::from_fn(|i| percent[i] * unit + jitter[i]);
        for path in PATHS {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .expect("runtime")
                .block_on(ledger(path, bytes, dead));
        }
    }
}
