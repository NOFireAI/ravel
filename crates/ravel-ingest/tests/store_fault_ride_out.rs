//! What ingest does today while the object store holds PUTs (ADR-5567, issue
//! #5967): an open-loop load of 128 MiB/s on the columnar logs path, against a
//! store that holds the PUTs of chosen flushes inside a window. Every wait is
//! on tokio's paused clock. The figures are exact values of the code as it is,
//! for a later change of the refund rule or of the permits to be read against.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use common::{FlushPut, Hold, HoldRule, PutClass, TokioClock, WindowFaultStore, tenant};
use ravel_commit::record;
use ravel_commit::rng::SeededRng;
use ravel_ingest::{
    AckedLossCause, Clock, IndexedFieldsOverlay, IngestByteBudget, IngestByteBudgetLimit,
    IngestConfig, LogIngestMetricsSnapshot, LogIngestRouter, LogWriteError, NoIndexedFields,
    PendingAckBudget, WriteMode, est_columnar_log_batch_object_bytes,
};
use ravel_logseg::{ColumnarLogBatch, LogRecord, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, StoreError, list_all};
use ravel_types::logstream::{AttrValue, LogStreamId, log_stream_id};
use ravel_types::shard_for_log;
use tokio::task::JoinSet;

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const MIB: usize = 1024 * 1024;

/// Every byte quantity of the fixture (request, flush target, minimum flush,
/// budget) is its full size divided by this, which leaves the counts as they
/// are because the rules compare ratios.
const SCALE: usize = 16;

const BUDGET: usize = 512 * MIB / SCALE;
const TARGET: usize = 8 * MIB / SCALE;
const SHARDS: u32 = 4;
/// At this many rows the budget's charge and the size trigger's estimate of a
/// piece agree to within 16 bytes at any scale.
const ROWS_PER_PIECE: usize = 22;

const REQUEST_EVERY: Duration = Duration::from_micros(12_500);
/// The first request is sent this long after the shard actors start, so no
/// request and no PUT of a flush it opens ends on the actors' 200 ms tick.
const LOAD_START: Duration = Duration::from_millis(5);
const WARM_UP: Duration = Duration::from_secs(2);
const LOAD_AFTER_OPEN: Duration = Duration::from_secs(30);

/// A stream that routes to `shard`, with its attribute blob.
fn stream_on(shard: u32) -> (LogStreamId, Vec<u8>) {
    (0..1_000)
        .find_map(|i| {
            let name = AttrValue::Str(format!("service-{i:03}"));
            let resource = vec![("service.name".to_string(), name)];
            let id = log_stream_id(&resource, "scope", "", &[]);
            let attrs = stream_attrs_bytes(&resource, "scope", "", &[]);
            (shard_for_log(&id, SHARDS) == shard).then_some((id, attrs))
        })
        .expect("a stream for every shard")
}

/// One request of 1.6 MiB: 0.4 MiB for each shard, rounded up to a byte so
/// that 20 requests reach the flush target.
fn request() -> ColumnarLogBatch {
    let piece = (2 * MIB).div_ceil(5 * SCALE);
    let mut records = Vec::new();
    for shard in 0..SHARDS {
        let (stream_id, stream_attrs) = stream_on(shard);
        let record = |body: usize| LogRecord {
            stream_id,
            stream_attrs: stream_attrs.clone(),
            ts_ns: BASE_NS,
            observed_ts_ns: BASE_NS,
            severity_num: 9,
            severity_text: String::new(),
            body: "x".repeat(body),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        };
        let fixed = object_bytes(&[record(0)]) * ROWS_PER_PIECE;
        let bodies = piece - fixed;
        let body = bodies / ROWS_PER_PIECE;
        let mut rows = vec![record(body); ROWS_PER_PIECE - 1];
        rows.push(record(body + bodies % ROWS_PER_PIECE));
        assert_eq!(object_bytes(&rows), piece);
        records.append(&mut rows);
    }
    ColumnarLogBatch::from_records(&records)
}

fn object_bytes(records: &[LogRecord]) -> usize {
    est_columnar_log_batch_object_bytes(&ColumnarLogBatch::from_records(records))
}

fn config(permits: u32) -> IngestConfig {
    let defaults = IngestConfig::default();
    IngestConfig {
        shard_count: SHARDS,
        target_bytes: TARGET,
        min_flush_bytes: defaults.min_flush_bytes / SCALE,
        max_inflight_flushes: permits,
        max_queued_flushes: permits as usize,
        ..defaults
    }
}

struct Rig {
    clock: Arc<TokioClock>,
    store: Arc<WindowFaultStore>,
    budget: Arc<IngestByteBudget>,
    router: Arc<LogIngestRouter>,
}

impl Rig {
    /// The window runs from `open` to `close`, both since the rig was built.
    fn new(config: IngestConfig, open: Duration, close: Duration, rules: Vec<HoldRule>) -> Self {
        let clock = TokioClock::new(BASE_NS);
        let store = Arc::new(WindowFaultStore::new(
            MemoryStore::new(),
            clock.clone(),
            clock.at(open)..clock.at(close),
            rules,
        ));
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(BUDGET as u64));
        let router = LogIngestRouter::with_rng(
            config,
            store.clone(),
            clock.clone(),
            Arc::new(IndexedFieldsOverlay::new(Arc::new(NoIndexedFields))),
            Arc::new(SeededRng::new(5_567)),
            Arc::new(PendingAckBudget::new(0)),
        )
        .with_budget(budget.clone());
        Rig {
            clock,
            store,
            budget,
            router: Arc::new(router),
        }
    }

    /// Rows in the store's commit records, each of whose data object must be
    /// there at the size the record names.
    async fn committed_rows(&self) -> u64 {
        let store = self.store.inner();
        let mut rows = 0;
        for object in list_all(store, "t/").await.expect("list") {
            if !object.key.contains("/c/") {
                continue;
            }
            let commit = store.get(&object.key, GetRange::Full).await.expect("get");
            let commit = record::decode(&commit.data).expect("decode commit record");
            let data = store.head(&commit.object_key).await.expect("data object");
            assert_eq!(data.size, commit.object_size);
            rows += commit.sample_count;
        }
        rows
    }
}

async fn submit(router: &LogIngestRouter, batch: ColumnarLogBatch) -> Result<(), LogWriteError> {
    let ack_deadline = Duration::from_secs(5);
    router
        .submit_columnar(tenant("acme"), batch, WriteMode::Buffered, ack_deadline)
        .await
        .map(|_| ())
}

fn abandoned(metrics: &LogIngestMetricsSnapshot) -> u64 {
    metrics.abandoned_retry_exhausted
        + metrics.abandoned_queue_deadline
        + metrics.abandoned_hour_bound
        + metrics.abandoned_stale_provisioning
        + metrics.abandoned_input_rejected
}

fn rows_lost(metrics: &LogIngestMetricsSnapshot) -> u64 {
    AckedLossCause::ALL
        .iter()
        .map(|cause| metrics.acked_rows.lost(*cause))
        .sum()
}

/// The pinned figures of one run. Times are injected milliseconds after the
/// window opens; bytes are at [`SCALE`].
#[derive(Debug, PartialEq, Eq)]
struct Figures {
    /// Requests the byte budget refused.
    refused: u64,
    first_refusal_ms: Option<i64>,
    /// The highest reading of the budget's gauge after an admission.
    peak_bytes: u64,
    deferred: u64,
    holds: u64,
    put_retries: u64,
    flushes: u64,
    data_puts: u64,
    commit_puts: u64,
    puts_in_window: u64,
    /// The most PUT calls open at once on any shard.
    most_open: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct Run {
    figures: Figures,
    /// The longest injected time one submit took.
    longest_submit_ms: i64,
    /// Lines admitted in each second of the window.
    lines_by_second: Vec<u64>,
}

/// What one submit task saw.
struct Submitted {
    sent_ns: i64,
    done_ns: i64,
    /// The budget's gauge right after the admission.
    outcome: Result<u64, LogWriteError>,
}

/// Sends one request every [`REQUEST_EVERY`], each from a task of its own,
/// through a fault window of `window`, runs until every flush has ended, and
/// checks what must hold whatever the fault: the byte budget is the only
/// refusal, the gauge returns to 0, no flush is abandoned, and every admitted
/// row is in a committed object.
async fn drive(config: IngestConfig, window: Duration, rules: Vec<HoldRule>) -> Run {
    let open = LOAD_START + WARM_UP;
    let rig = Rig::new(config, open, open + window, rules);
    let batch = request();
    let rows = batch.num_rows as u64;

    let requests = (WARM_UP + LOAD_AFTER_OPEN).as_micros() / REQUEST_EVERY.as_micros();
    let mut submits = JoinSet::new();
    for i in 0..u32::try_from(requests).unwrap() {
        let due = LOAD_START + REQUEST_EVERY * i;
        rig.clock
            .sleep(due.saturating_sub(rig.clock.elapsed()))
            .await;
        let (clock, router, budget) = (rig.clock.clone(), rig.router.clone(), rig.budget.clone());
        let batch = batch.clone();
        submits.spawn(async move {
            let sent_ns = clock.now_ns();
            let outcome = submit(&router, batch).await;
            Submitted {
                sent_ns,
                outcome: outcome.map(|()| budget.in_flight_bytes()),
                done_ns: clock.now_ns(),
            }
        });
    }

    let open_ns = rig.clock.at(open);
    let mut refusals: BTreeMap<String, u64> = BTreeMap::new();
    let (mut admitted, mut peak_bytes, mut longest_ns) = (0, 0, 0);
    let mut first_refusal_ns: Option<i64> = None;
    let mut lines_by_second = vec![0; window.as_secs() as usize];
    for submitted in submits.join_all().await {
        longest_ns = longest_ns.max(submitted.done_ns - submitted.sent_ns);
        let since_open_ns = submitted.done_ns - open_ns;
        match submitted.outcome {
            Ok(gauge) => {
                admitted += rows;
                peak_bytes = peak_bytes.max(gauge);
                let second = usize::try_from(since_open_ns.div_euclid(1_000_000_000));
                if let Some(lines) = second.ok().and_then(|s| lines_by_second.get_mut(s)) {
                    *lines += rows;
                }
            }
            Err(error) => {
                *refusals.entry(format!("{error:?}")).or_insert(0) += 1;
                let first = first_refusal_ns.get_or_insert(since_open_ns);
                *first = since_open_ns.min(*first);
            }
        }
    }

    for _ in 0..600 {
        let unwritten = rig.router.metrics_snapshot().acked_rows.unwritten;
        if unwritten == 0 && rig.budget.in_flight_bytes() == 0 {
            break;
        }
        rig.clock.sleep(Duration::from_millis(100)).await;
    }

    let metrics = rig.router.metrics_snapshot();
    let puts = rig.store.counts();
    let refused = refusals.remove("BufferBudgetExceeded").unwrap_or(0);
    let run = Run {
        figures: Figures {
            refused,
            first_refusal_ms: first_refusal_ns.map(|ns| ns / 1_000_000),
            peak_bytes,
            deferred: metrics.flush_trigger_deferred_total,
            holds: puts.holds,
            put_retries: metrics.put_retries,
            flushes: metrics.flushes_by_size + metrics.flushes_by_age,
            data_puts: puts.started[&PutClass::Data],
            commit_puts: puts.started[&PutClass::Commit],
            puts_in_window: puts.started_in_window,
            most_open: puts.most_open.values().copied().max().unwrap_or(0),
        },
        longest_submit_ms: longest_ns / 1_000_000,
        lines_by_second,
    };
    assert_eq!(refusals, BTreeMap::new(), "only the byte budget refuses");
    assert_eq!(metrics.deferral_cap_refused, 0);
    assert_eq!(rig.budget.in_flight_bytes(), 0, "the gauge at the end");
    assert_eq!(metrics.acked_rows.unwritten, 0);
    assert_eq!(rows_lost(&metrics), 0);
    assert_eq!(abandoned(&metrics), 0);
    assert_eq!(puts.started, puts.finished);
    assert_eq!(rig.committed_rows().await, admitted, "rows in the store");
    run
}

const EIGHT_SECONDS: Duration = Duration::from_secs(8);
const EIGHTEEN_SECONDS: Duration = Duration::from_secs(18);
const FIVE_SECONDS: Duration = Duration::from_secs(5);

/// The gauge after the last admission that fits under the ceiling.
const FULL_GAUGE: u64 = 33_541_120;

fn hold(hold: Hold, selects: fn(&FlushPut) -> bool) -> Vec<HoldRule> {
    vec![HoldRule { selects, hold }]
}

/// The double decides at a call's arrival: a PUT that arrives 1 ms before the
/// window and ends inside it is not held, and one that arrives 1 ms before the
/// window's end and would end after it is.
#[tokio::test(start_paused = true)]
async fn a_put_is_held_by_the_time_it_arrives() {
    const SECOND: Duration = Duration::from_secs(1);
    const MS: Duration = Duration::from_millis(1);
    let held_for_a_second = hold(Hold::ThenTimeout(SECOND), |put| put.call == 1);
    let clock = TokioClock::new(BASE_NS);
    let store = WindowFaultStore::new(
        MemoryStore::new(),
        clock.clone(),
        clock.at(SECOND)..clock.at(SECOND * 2),
        held_for_a_second,
    );
    let hash = tenant("acme").hash();
    let signal = ravel_types::Signal::Logs;
    let put = async |seq: u64| {
        let writer = uuid::Uuid::nil();
        let key = ravel_commit::keys::data_key(&hash, signal, 3, writer, 1, seq, &[7; 32]);
        let arrived = clock.elapsed();
        let (key, data) = (key.expect("key"), bytes::Bytes::from_static(b"x"));
        let answer = store.put(&key, data, PutOptions::default()).await;
        (answer.map(|_| ()), clock.elapsed() - arrived)
    };

    clock.sleep(SECOND - MS).await;
    let (answer, took) = put(0).await;
    assert!(answer.is_ok(), "{answer:?}");
    assert_eq!(took, WindowFaultStore::DATA_PUT);

    clock.sleep(SECOND * 2 - MS - clock.elapsed()).await;
    let (answer, took) = put(1).await;
    assert!(matches!(answer, Err(StoreError::Timeout)), "{answer:?}");
    assert_eq!(took, SECOND);
    let counts = store.counts();
    assert_eq!((counts.holds, counts.started_in_window), (1, 1));
}

/// One shard's commit PUT is held while the other three shards publish.
#[tokio::test(start_paused = true)]
async fn todays_gauge_holds_whole_requests_while_one_shard_is_held() {
    const REQUESTS: u64 = 20;
    let rules = hold(Hold::ToWindowEndThenStore, |put| {
        put.class == PutClass::Commit && put.shard == 0
    });
    let no_size_flush = IngestConfig {
        target_bytes: BUDGET,
        ..config(8)
    };
    let rig = Rig::new(no_size_flush, Duration::ZERO, FIVE_SECONDS, rules);

    submit(&rig.router, request()).await.expect("admitted");
    let one_charge = rig.budget.in_flight_bytes();
    for _ in 1..REQUESTS {
        submit(&rig.router, request()).await.expect("admitted");
    }
    let charged = rig.budget.in_flight_bytes();
    assert_eq!(charged, REQUESTS * one_charge);
    assert!(rig.store.counts().started.is_empty(), "nothing flushed yet");

    let router = rig.router.clone();
    let flush = tokio::spawn(async move { router.flush_all().await });
    rig.clock.sleep(Duration::from_secs(1)).await;
    let unwritten = || rig.router.metrics_snapshot().acked_rows.unwritten;
    assert_eq!(
        rig.budget.in_flight_bytes(),
        charged,
        "the gauge holds the whole charge of every request"
    );
    assert_eq!(unwritten(), REQUESTS * ROWS_PER_PIECE as u64, "shard 0");
    let puts = rig.store.counts();
    assert_eq!(puts.holds, 1);
    assert_eq!(puts.finished[&PutClass::Data], 4);
    assert_eq!(
        puts.finished[&PutClass::Commit],
        3,
        "three shards published"
    );

    flush.await.expect("flush_all");
    assert_eq!(rig.budget.in_flight_bytes(), 0);
    assert_eq!(unwritten(), 0);
    assert_eq!(rows_lost(&rig.router.metrics_snapshot()), 0);
    let rows = REQUESTS * ROWS_PER_PIECE as u64 * u64::from(SHARDS);
    assert_eq!(rig.committed_rows().await, rows);
}

/// Also holds the fixture's premise: the size trigger and the budget measure a
/// request within 1 percent of each other.
#[tokio::test(start_paused = true)]
async fn no_fault_control() {
    let rig = Rig::new(config(8), Duration::ZERO, Duration::ZERO, Vec::new());
    let object = est_columnar_log_batch_object_bytes(&request()) as u64;
    submit(&rig.router, request()).await.expect("admitted");
    let charge = rig.budget.in_flight_bytes();
    assert!(
        charge.abs_diff(object) * 100 <= object,
        "the budget charges {charge} and the size trigger adds {object}"
    );

    let run = drive(config(8), EIGHT_SECONDS, Vec::new()).await;
    let control = Figures {
        refused: 0,
        first_refusal_ms: None,
        peak_bytes: 2_934_848,
        deferred: 0,
        holds: 0,
        put_retries: 0,
        flushes: 512,
        data_puts: 512,
        commit_puts: 512,
        puts_in_window: 256,
        most_open: 1,
    };
    assert_eq!(run.figures, control);
}

/// Every PUT of shard 2 is held. Its flushes hit the tenant's share of 7, and
/// its rows keep the other three shards' bytes charged.
#[tokio::test(start_paused = true)]
async fn one_stalled_shard_refuses_requests_today() {
    let shard_2 = || hold(Hold::ToWindowEndThenStore, |put| put.shard == 2);
    let run = drive(config(8), EIGHT_SECONDS, shard_2()).await;
    let again = drive(config(8), EIGHT_SECONDS, shard_2()).await;
    assert_eq!(run, again, "two runs of one fixture agree");
    let today = Run {
        figures: Figures {
            refused: 344,
            first_refusal_ms: Some(3_750),
            peak_bytes: FULL_GAUGE,
            deferred: 156,
            holds: 7,
            put_retries: 0,
            flushes: 438,
            data_puts: 438,
            commit_puts: 438,
            puts_in_window: 100,
            most_open: 7,
        },
        longest_submit_ms: 0,
        lines_by_second: vec![7_040, 7_040, 7_040, 5_280, 0, 0, 0, 0],
    };
    assert_eq!(run, today);
}

/// Only the commit PUTs of shard 2 are held, with permits to spare.
#[tokio::test(start_paused = true)]
async fn held_commit_records_refuse_requests_today() {
    let rules = hold(Hold::ToWindowEndThenStore, |put| {
        put.class == PutClass::Commit && put.shard == 2
    });
    let run = drive(config(32), EIGHT_SECONDS, rules).await;
    let today = Figures {
        refused: 344,
        first_refusal_ms: Some(3_750),
        peak_bytes: FULL_GAUGE,
        deferred: 0,
        holds: 16,
        put_retries: 0,
        flushes: 444,
        data_puts: 444,
        commit_puts: 444,
        puts_in_window: 124,
        most_open: 16,
    };
    assert_eq!(run.figures, today);
}

/// On every shard one flush in eight, two apart between shards, has both PUTs
/// held.
#[tokio::test(start_paused = true)]
async fn staggered_hangs_refuse_requests_today() {
    let rules = hold(Hold::ThenStore(FIVE_SECONDS), |put| {
        (put.flush + 2 * u64::from(put.shard)).is_multiple_of(8)
    });
    let run = drive(config(8), EIGHTEEN_SECONDS, rules).await;
    let today = Figures {
        refused: 236,
        first_refusal_ms: Some(7_500),
        peak_bytes: FULL_GAUGE,
        deferred: 0,
        holds: 50,
        put_retries: 0,
        flushes: 468,
        data_puts: 468,
        commit_puts: 468,
        puts_in_window: 474,
        most_open: 5,
    };
    assert_eq!(run.figures, today);
}

/// On every shard one flush in four has its first data PUT held and failed,
/// and every second one of those its first retry too.
#[tokio::test(start_paused = true)]
async fn puts_held_five_seconds_then_failed_refuse_requests_today() {
    let rules = hold(Hold::ThenTransient(FIVE_SECONDS), |put| {
        let m = put.flush + u64::from(put.shard);
        let held_calls = match m % 8 {
            0 => 2,
            4 => 1,
            _ => 0,
        };
        put.class == PutClass::Data && put.call <= held_calls
    });
    let run = drive(config(8), EIGHTEEN_SECONDS, rules).await;
    assert_eq!(run.figures.put_retries, run.figures.holds);
    let today = Figures {
        refused: 641,
        first_refusal_ms: Some(4_000),
        peak_bytes: FULL_GAUGE,
        deferred: 0,
        holds: 56,
        put_retries: 56,
        flushes: 384,
        data_puts: 440,
        commit_puts: 384,
        puts_in_window: 356,
        most_open: 6,
    };
    assert_eq!(run.figures, today);
}

/// On every shard one flush in four, one apart between shards, has both PUTs
/// held.
#[tokio::test(start_paused = true)]
async fn a_quarter_of_flushes_hung_refuses_requests_today() {
    let rules = hold(Hold::ThenStore(FIVE_SECONDS), |put| {
        (put.flush + u64::from(put.shard)).is_multiple_of(4)
    });
    let run = drive(config(8), EIGHTEEN_SECONDS, rules).await;
    let today = Figures {
        refused: 816,
        first_refusal_ms: Some(3_750),
        peak_bytes: FULL_GAUGE,
        deferred: 0,
        holds: 59,
        put_retries: 0,
        flushes: 352,
        data_puts: 352,
        commit_puts: 352,
        puts_in_window: 254,
        most_open: 5,
    };
    assert_eq!(run.figures, today);
}

/// Every PUT is held, so the PUT calls started in the window are one for each
/// flush the tenant's share lets through.
#[tokio::test(start_paused = true)]
async fn an_outage_sends_this_many_puts_today() {
    let at_8 = Figures {
        refused: 1_144,
        first_refusal_ms: Some(3_750),
        peak_bytes: FULL_GAUGE,
        deferred: 824,
        holds: 28,
        put_retries: 0,
        flushes: 260,
        data_puts: 260,
        commit_puts: 260,
        puts_in_window: 28,
        most_open: 7,
    };
    let at_16 = Figures {
        refused: 1_144,
        first_refusal_ms: Some(3_750),
        peak_bytes: FULL_GAUGE,
        deferred: 292,
        holds: 60,
        put_retries: 0,
        flushes: 284,
        data_puts: 284,
        commit_puts: 284,
        puts_in_window: 60,
        most_open: 15,
    };
    for (permits, today) in [(8, at_8), (16, at_16)] {
        let rules = hold(Hold::ToWindowEndThenStore, |_| true);
        let run = drive(config(permits), EIGHTEEN_SECONDS, rules).await;
        assert!(run.figures.most_open <= u64::from(permits));
        assert_eq!(run.figures, today, "{permits} permits");
    }
}
