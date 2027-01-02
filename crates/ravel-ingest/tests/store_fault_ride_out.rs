//! What ingest does while the object store holds PUTs (ADR-5567, issues #5967
//! and #5977): an open-loop load of 128 MiB/s on the columnar logs path,
//! against a store that holds the PUTs of chosen flushes inside a window. Every
//! wait is on tokio's paused clock. The tests of today's behaviour run the
//! default refund rule, and their figures are exact values of the code as it
//! is; the tests of the refund by shard piece set their rule.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use common::{FlushPut, Hold, HoldRule, PutClass, TokioClock, WindowFaultStore, tenant};
use ravel_commit::record;
use ravel_commit::rng::SeededRng;
use ravel_ingest::{
    AckedLossCause, Clock, IndexedFieldsOverlay, IngestBudgetRefund, IngestByteBudget,
    IngestByteBudgetLimit, IngestConfig, LogIngestMetricsSnapshot, LogIngestRouter, LogWriteError,
    NoIndexedFields, PendingAckBudget, WriteMode, est_columnar_log_batch_object_bytes,
};
use ravel_logseg::footer;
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
/// Where the window is longer than [`LOAD_AFTER_OPEN`], the load goes on to its
/// end and this long after it, past the 20 s for which the last PUT call that
/// starts in the window can be open.
const LOAD_AFTER_CLOSE: Duration = Duration::from_secs(30);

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

    /// The store's commit records, each of whose data object must be there at
    /// the size the record names.
    async fn commits(&self) -> Vec<Commit> {
        let store = self.store.inner();
        let stored = self.store.stored_commits();
        let mut commits = Vec::new();
        for object in list_all(store, "t/").await.expect("list") {
            if !object.key.contains("/c/") {
                continue;
            }
            let commit = store.get(&object.key, GetRange::Full).await.expect("get");
            let commit = record::decode(&commit.data).expect("decode commit record");
            let data = store.head(&commit.object_key).await.expect("data object");
            assert_eq!(data.size, commit.object_size);
            commits.push(Commit {
                shard: commit.shard,
                flush: commit.writer_seq,
                requests: commit.min_event_ts_ns - BASE_NS..=commit.max_event_ts_ns - BASE_NS,
                rows: commit.sample_count,
                stored_ns: stored[&object.key],
            });
        }
        commits
    }

    async fn committed_rows(&self) -> u64 {
        self.commits().await.iter().map(|commit| commit.rows).sum()
    }
}

/// One commit record in the store.
struct Commit {
    shard: u32,
    flush: u64,
    /// The first and the last request with rows in it: [`run_load`] stamps each
    /// request's rows with its ordinal.
    requests: RangeInclusive<i64>,
    rows: u64,
    stored_ns: i64,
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
    /// The admission, or the refusal with what was held then.
    outcome: Result<Admission, (LogWriteError, Held)>,
}

/// One admitted request.
struct Admission {
    request: i64,
    at_ns: i64,
    /// The budget's gauge right after the admission.
    gauge: u64,
    /// What the admission added to the gauge.
    charge: u64,
}

/// The budget's gauge and the acknowledged rows in no commit record, read
/// together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Held {
    gauge: u64,
    unwritten: u64,
}

impl Held {
    fn read(router: &LogIngestRouter, budget: &IngestByteBudget) -> Self {
        Held {
            gauge: budget.in_flight_bytes(),
            unwritten: router.metrics_snapshot().acked_rows.unwritten,
        }
    }
}

/// What the router's metrics say at one moment of a run.
#[derive(Clone, Copy, Debug)]
struct Sample {
    /// Injected nanoseconds since the window opened.
    since_open_ns: i64,
    /// Flushes spawned and not reaped, by shard.
    open_flushes: [u64; SHARDS as usize],
    oldest_age_ns: u64,
    /// The budget's gauge.
    gauge: u64,
}

impl Sample {
    fn read(rig: &Rig, open_ns: i64) -> Self {
        let (router, clock) = (&rig.router, &rig.clock);
        let mut open_flushes = [0; SHARDS as usize];
        for (shard, stats) in router.metrics().shard_skew_by_shard() {
            open_flushes[shard as usize] = stats.flushes_queued;
        }
        Sample {
            since_open_ns: clock.now_ns() - open_ns,
            open_flushes,
            oldest_age_ns: router.unwritten_oldest_age_ns(),
            gauge: rig.budget.in_flight_bytes(),
        }
    }
}

/// What a run held at the moments a test reads it.
struct Readings {
    first_refusal: Option<Held>,
    /// At the time since the window opened that the test asked for.
    asked: Option<Held>,
    /// Just before each request, every 100 ms after the last one until no row
    /// is unwritten, and one flush tick later.
    samples: Vec<Sample>,
    /// The budget's recent peak, taken twice after the run.
    taken_peaks: [u64; 2],
    admissions: Vec<Admission>,
    commits: Vec<Commit>,
    /// The most flushes at once, over all shards, that had sent a data PUT and
    /// had no commit record. In a run that abandons none these are the flushes
    /// that hold a permit, because the encode takes no injected time.
    most_with_a_permit: u64,
}

/// Where the admitted rows of a run ended.
#[derive(Debug, PartialEq, Eq)]
struct Ends {
    /// Flushes abandoned and rows lost, by the router's metrics.
    abandoned: u64,
    rows_lost: u64,
    rows_admitted: u64,
    /// Rows over all commit records, so a row that is stored twice counts twice.
    rows_committed: u64,
    /// Flushes that sent a data PUT and have no commit record, and the rows in
    /// the objects they sent.
    flushes_uncommitted: u64,
    rows_uncommitted: u64,
}

/// [`run_load`], and checks that no flush is abandoned and that the commit
/// records hold as many rows as were admitted.
async fn drive(config: IngestConfig, window: Duration, rules: Vec<HoldRule>) -> Run {
    drive_and_read(config, window, rules, None).await.0
}

/// [`drive`], with what was held at the first refusal, at each request, and
/// `read_at` after the window opens.
async fn drive_and_read(
    config: IngestConfig,
    window: Duration,
    rules: Vec<HoldRule>,
    read_at: Option<Duration>,
) -> (Run, Readings) {
    let (run, readings, ends) = run_load(config, window, rules, read_at).await;
    let all_committed = Ends {
        abandoned: 0,
        rows_lost: 0,
        rows_admitted: ends.rows_admitted,
        rows_committed: ends.rows_admitted,
        flushes_uncommitted: 0,
        rows_uncommitted: 0,
    };
    assert_eq!(ends, all_committed);
    (run, readings)
}

/// Sends one request every [`REQUEST_EVERY`], each from a task of its own,
/// through a fault window of `window`, runs until every flush has ended, and
/// checks what must hold whatever the fault: the byte budget is the only
/// refusal and the gauge returns to 0.
async fn run_load(
    config: IngestConfig,
    window: Duration,
    rules: Vec<HoldRule>,
    read_at: Option<Duration>,
) -> (Run, Readings, Ends) {
    let open = LOAD_START + WARM_UP;
    let rig = Rig::new(config, open, open + window, rules);
    let batch = request();
    let rows = batch.num_rows as u64;

    let asked = read_at.map(|read_at| {
        let (clock, router, budget) = (rig.clock.clone(), rig.router.clone(), rig.budget.clone());
        tokio::spawn(async move {
            clock.sleep(open + read_at).await;
            Held::read(&router, &budget)
        })
    });

    let load_after_open = if window > LOAD_AFTER_OPEN {
        window + LOAD_AFTER_CLOSE
    } else {
        LOAD_AFTER_OPEN
    };
    let requests = (WARM_UP + load_after_open).as_micros() / REQUEST_EVERY.as_micros();
    let open_ns = rig.clock.at(open);
    let mut samples = Vec::new();
    let mut submits = JoinSet::new();
    for i in 0..u32::try_from(requests).unwrap() {
        let due = LOAD_START + REQUEST_EVERY * i;
        rig.clock
            .sleep(due.saturating_sub(rig.clock.elapsed()))
            .await;
        samples.push(Sample::read(&rig, open_ns));
        let (clock, router, budget) = (rig.clock.clone(), rig.router.clone(), rig.budget.clone());
        let request = i64::from(i);
        let mut batch = batch.clone();
        batch.ts_ns.fill(BASE_NS + request);
        submits.spawn(async move {
            let sent_ns = clock.now_ns();
            let before = budget.in_flight_bytes();
            let outcome = submit(&router, batch).await;
            let gauge = budget.in_flight_bytes();
            Submitted {
                sent_ns,
                outcome: match outcome {
                    Ok(()) => Ok(Admission {
                        request,
                        at_ns: clock.now_ns(),
                        gauge,
                        charge: gauge.saturating_sub(before),
                    }),
                    Err(error) => Err((error, Held::read(&router, &budget))),
                },
                done_ns: clock.now_ns(),
            }
        });
    }

    let mut refusals: BTreeMap<String, u64> = BTreeMap::new();
    let (mut peak_bytes, mut longest_ns) = (0, 0);
    let mut admissions = Vec::new();
    let mut first_refusal: Option<(i64, Held)> = None;
    let mut lines_by_second = vec![0; window.as_secs() as usize];
    for submitted in submits.join_all().await {
        longest_ns = longest_ns.max(submitted.done_ns - submitted.sent_ns);
        let since_open_ns = submitted.done_ns - open_ns;
        match submitted.outcome {
            Ok(admission) => {
                peak_bytes = peak_bytes.max(admission.gauge);
                admissions.push(admission);
                let second = usize::try_from(since_open_ns.div_euclid(1_000_000_000));
                if let Some(lines) = second.ok().and_then(|s| lines_by_second.get_mut(s)) {
                    *lines += rows;
                }
            }
            Err((error, held)) => {
                *refusals.entry(format!("{error:?}")).or_insert(0) += 1;
                if first_refusal.is_none_or(|(first_ns, _)| since_open_ns < first_ns) {
                    first_refusal = Some((since_open_ns, held));
                }
            }
        }
    }

    for _ in 0..600 {
        samples.push(Sample::read(&rig, open_ns));
        let unwritten = rig.router.metrics_snapshot().acked_rows.unwritten;
        if unwritten == 0 && rig.budget.in_flight_bytes() == 0 {
            break;
        }
        rig.clock.sleep(Duration::from_millis(100)).await;
    }
    // One flush tick, which publishes that no row is left.
    rig.clock.sleep(config.effective_flush_tick()).await;
    samples.push(Sample::read(&rig, open_ns));

    let metrics = rig.router.metrics_snapshot();
    let puts = rig.store.counts();
    let refused = refusals.remove("BufferBudgetExceeded").unwrap_or(0);
    let run = Run {
        figures: Figures {
            refused,
            first_refusal_ms: first_refusal.map(|(ns, _)| ns / 1_000_000),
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
    assert_eq!(puts.started, puts.finished);
    let commits = rig.commits().await;
    let committed: BTreeSet<_> = commits.iter().map(|c| (c.shard, c.flush)).collect();
    let mut uncommitted = rig.store.data_objects();
    uncommitted.retain(|flush, _| !committed.contains(flush));
    let rows_of = |object| footer::open(object).expect("footer").record_count;
    let ends = Ends {
        abandoned: abandoned(&metrics),
        rows_lost: rows_lost(&metrics),
        rows_admitted: rows * admissions.len() as u64,
        rows_committed: commits.iter().map(|commit| commit.rows).sum(),
        flushes_uncommitted: uncommitted.len() as u64,
        rows_uncommitted: uncommitted.values().map(|object| rows_of(object)).sum(),
    };
    let readings = Readings {
        first_refusal: first_refusal.map(|(_, held)| held),
        asked: match asked {
            Some(asked) => Some(asked.await.expect("read")),
            None => None,
        },
        samples,
        taken_peaks: std::array::from_fn(|_| rig.budget.take_recent_peak()),
        admissions,
        commits,
        most_with_a_permit: puts.most_uncommitted,
    };
    (run, readings, ends)
}

/// Runs `run` on a thread and a paused runtime of its own.
fn on_a_thread<T, F>(run: impl FnOnce() -> F + Send + 'static) -> JoinHandle<T>
where
    T: Send + 'static,
    F: Future<Output = T>,
{
    std::thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().start_paused(true).build();
        runtime.expect("runtime").block_on(run())
    })
}

/// The byte budget's charge for one shard's piece of [`request`]: the four
/// pieces have the same rows and the same bytes.
async fn charge_per_piece() -> u64 {
    let rig = Rig::new(config(8), Duration::ZERO, Duration::ZERO, Vec::new());
    submit(&rig.router, request()).await.expect("admitted");
    let charge = rig.budget.in_flight_bytes();
    assert!(charge.is_multiple_of(u64::from(SHARDS)));
    charge / u64::from(SHARDS)
}

/// Whether the gauge is the charge of the rows in no commit record, whose
/// pieces are buffered and stored whole.
fn gauge_is_the_unwritten_charge(held: Held, per_piece: u64) -> bool {
    let rows = ROWS_PER_PIECE as u64;
    held.unwritten.is_multiple_of(rows) && held.gauge == held.unwritten / rows * per_piece
}

fn by_shard_piece(permits: u32) -> IngestConfig {
    IngestConfig {
        budget_refund: IngestBudgetRefund::ShardPiece,
        ..config(permits)
    }
}

/// `peak` of a run is at full size inside a band of MiB.
fn assert_peak_in_band(peak: u64, band: RangeInclusive<u64>) {
    let (full, mib) = (peak * SCALE as u64, MIB as u64);
    let bytes = band.start() * mib..=band.end() * mib;
    assert!(bytes.contains(&full), "peak {full} bytes at full size");
}

const EIGHT_SECONDS: Duration = Duration::from_secs(8);
const EIGHTEEN_SECONDS: Duration = Duration::from_secs(18);
const FIVE_SECONDS: Duration = Duration::from_secs(5);

/// The gauge after the last admission that fits under the ceiling.
const FULL_GAUGE: u64 = 33_541_120;

fn hold(hold: Hold, selects: fn(&FlushPut) -> bool) -> Vec<HoldRule> {
    vec![HoldRule { selects, hold }]
}

fn every_put_hung() -> Vec<HoldRule> {
    hold(Hold::ToWindowEndThenStore, |_| true)
}

/// On every shard one flush in eight, two apart between shards, has both PUTs
/// held.
fn staggered_hangs() -> Vec<HoldRule> {
    hold(Hold::ThenStore(FIVE_SECONDS), |put| {
        (put.flush + 2 * u64::from(put.shard)).is_multiple_of(8)
    })
}

/// On every shard one flush in four has its first data PUT held and failed,
/// and every second one of those its first retry too.
fn puts_held_then_failed() -> Vec<HoldRule> {
    hold(Hold::ThenTransient(FIVE_SECONDS), |put| {
        let m = put.flush + u64::from(put.shard);
        let held_calls = match m % 8 {
            0 => 2,
            4 => 1,
            _ => 0,
        };
        put.class == PutClass::Data && put.call <= held_calls
    })
}

/// On every shard one flush in four, one apart between shards, has both PUTs
/// held.
fn a_quarter_hung() -> Vec<HoldRule> {
    hold(Hold::ThenStore(FIVE_SECONDS), |put| {
        (put.flush + u64::from(put.shard)).is_multiple_of(4)
    })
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

/// The run of [`one_stalled_shard_refuses_requests_today`].
async fn one_stalled_shard_readings() -> Readings {
    let shard_2 = hold(Hold::ToWindowEndThenStore, |put| put.shard == 2);
    let (run, read) = drive_and_read(config(8), EIGHT_SECONDS, shard_2, None).await;
    assert_eq!((run.figures.refused, run.figures.holds), (344, 7));
    read
}

async fn one_stalled_shard_samples() -> Vec<Sample> {
    one_stalled_shard_readings().await.samples
}

/// E6, after the fault: the buffer has drained, the mark still has the level at
/// which requests were refused, and taking it starts again from the empty gauge.
#[tokio::test(start_paused = true)]
async fn the_recent_peak_outlives_the_full_buffer() {
    let read = one_stalled_shard_readings().await;
    assert_eq!(read.taken_peaks, [FULL_GAUGE, 0]);
}

/// E4. Shard 2 has its tenant's share of 7 flushes and the two that its buffer
/// opened past the share at the object backstop; no other shard has a second.
#[tokio::test(start_paused = true)]
async fn open_flushes_by_shard_names_the_stalled_shard() {
    let samples = one_stalled_shard_samples().await;
    let most: [u64; SHARDS as usize] = std::array::from_fn(|shard| {
        let open = samples.iter().map(|sample| sample.open_flushes[shard]);
        open.max().expect("samples")
    });
    assert!(most[2] >= 7, "{most:?}");
    for other in [0, 1, 3] {
        assert!(most[other] <= 3, "{most:?}");
    }
    assert_eq!(most, [1, 1, 9, 1]);
}

/// E5. The first flush shard 2 has held took its rows from the 20 requests
/// before the window opened, 12.5 ms apart.
#[tokio::test(start_paused = true)]
async fn oldest_unwritten_age_covers_flushes_in_flight() {
    const MS: i64 = 1_000_000;
    let samples = one_stalled_shard_samples().await;
    let age_ms = |sample: &Sample| sample.oldest_age_ns as f64 / 1e6;

    let (held, after): (Vec<&Sample>, Vec<&Sample>) = samples
        .iter()
        .filter(|sample| sample.since_open_ns >= 0)
        .partition(|sample| sample.since_open_ns < 8_000 * MS);
    assert_eq!(held.len(), 640, "one for each request of the window");
    for sample in &held {
        let first_row_ns = sample.since_open_ns - sample.oldest_age_ns as i64;
        assert_eq!(first_row_ns, -250 * MS, "{sample:?}");
    }
    let last = held.last().expect("samples");
    assert!(last.oldest_age_ns >= 7_500_000_000, "{last:?}");
    assert_eq!(age_ms(last), 7_988.0 + 250.0);

    // That flush commits at 8,050 ms, and the shard's tick at 8,195 ms
    // publishes what is left: the rows a flush took at 3,500 ms, the
    // first of them from 2,500 ms. The tick at 8,395 ms finds that flush ended too.
    let falls: Vec<(f64, f64)> = after
        .windows(2)
        .filter(|pair| pair[1].oldest_age_ns < pair[0].oldest_age_ns)
        .map(|pair| (pair[1].since_open_ns as f64 / 1e6, age_ms(pair[1])))
        .collect();
    assert_eq!(falls[..2], [(8_200.0, 5_700.0), (8_400.0, 350.0)]);

    let end = samples.last().expect("samples");
    assert_eq!((end.open_flushes, end.oldest_age_ns), ([0; 4], 0));
}

/// The fault of [`one_stalled_shard_refuses_requests_today`]: shard 2 keeps only
/// its own bytes charged, and no request is refused.
#[tokio::test(start_paused = true)]
async fn one_stalled_shard_does_not_refuse_requests() {
    let rules = hold(Hold::ToWindowEndThenStore, |put| put.shard == 2);
    let run = drive(by_shard_piece(8), EIGHT_SECONDS, rules).await;
    assert_eq!(run.figures.refused, 0);
    assert_eq!(run.figures.holds, 7);
    assert_peak_in_band(run.figures.peak_bytes, 260..=350);
    let pinned = Figures {
        refused: 0,
        first_refusal_ms: None,
        peak_bytes: 19_286_144,
        deferred: 416,
        holds: 7,
        put_retries: 0,
        flushes: 493,
        data_puts: 493,
        commit_puts: 493,
        puts_in_window: 199,
        most_open: 7,
    };
    assert_eq!(run.figures, pinned);
}

/// The fault of [`held_commit_records_refuse_requests_today`]. The rows whose
/// data object is stored and whose commit record is not stay charged.
#[tokio::test(start_paused = true)]
async fn refund_waits_for_the_commit_record() {
    let rules = hold(Hold::ToWindowEndThenStore, |put| {
        put.class == PutClass::Commit && put.shard == 2
    });
    let four_seconds = Some(Duration::from_secs(4));
    let (run, read) = drive_and_read(by_shard_piece(32), EIGHT_SECONDS, rules, four_seconds).await;
    assert_eq!(run.figures.refused, 0);
    assert_peak_in_band(run.figures.peak_bytes, 260..=350);
    let held = read.asked.expect("asked for a reading");
    let per_piece = charge_per_piece().await;
    assert!(gauge_is_the_unwritten_charge(held, per_piece), "{held:?}");
    let pinned = Figures {
        refused: 0,
        first_refusal_ms: None,
        peak_bytes: 19_286_144,
        deferred: 27,
        holds: 31,
        put_retries: 0,
        flushes: 511,
        data_puts: 511,
        commit_puts: 511,
        puts_in_window: 253,
        most_open: 31,
    };
    assert_eq!(run.figures, pinned);
    assert_eq!(held.unwritten, 8_800);
}

/// Every PUT is held for 3, 5 and 8 s. What fills the ceiling is rows that are
/// not stored, so the refund by shard piece refuses as the refund by request
/// does. Each run has a thread and a paused runtime of its own.
#[test]
fn a_full_outage_refuses_when_unwritten_rows_fill_the_ceiling() {
    let outage = |config: IngestConfig, seconds: u64| {
        on_a_thread(move || async move {
            let window = Duration::from_secs(seconds);
            let (run, read) = drive_and_read(config, window, every_put_hung(), None).await;
            (run.figures, read.first_refusal)
        })
    };
    let per_piece = on_a_thread(charge_per_piece).join().expect("charge");
    let pinned = |refused, peak_bytes, deferred, flushes| Figures {
        refused,
        first_refusal_ms: (refused > 0).then_some(3_750),
        peak_bytes,
        deferred,
        holds: 28,
        put_retries: 0,
        flushes,
        data_puts: flushes,
        commit_puts: flushes,
        puts_in_window: 28,
        most_open: 7,
    };
    let windows = [
        (3, pinned(0, 27_671_424, 384, 496)),
        (5, pinned(104, FULL_GAUGE, 564, 468)),
        (8, pinned(344, FULL_GAUGE, 624, 420)),
    ];
    let runs = windows.map(|(seconds, pinned)| {
        let by_request = outage(config(8), seconds);
        let by_piece = outage(by_shard_piece(8), seconds);
        (seconds, pinned, by_request, by_piece)
    });
    for (seconds, pinned, by_request, by_piece) in runs {
        let (by_request, _) = by_request.join().expect("refund by request");
        let (by_piece, held) = by_piece.join().expect("refund by shard piece");
        assert!(by_request.peak_bytes <= BUDGET as u64);
        assert!(by_piece.peak_bytes <= BUDGET as u64);
        match (by_request.first_refusal_ms, by_piece.first_refusal_ms) {
            (Some(request), Some(piece)) => {
                assert!((request..=request + 500).contains(&piece), "{seconds} s");
            }
            (None, None) => {}
            other => panic!("{seconds} s: only one rule refuses: {other:?}"),
        }
        assert_eq!(held.is_some(), by_piece.refused > 0);
        if let Some(held) = held {
            assert!(gauge_is_the_unwritten_charge(held, per_piece), "{held:?}");
        }
        assert_eq!(by_request, pinned, "{seconds} s, refund by request");
        assert_eq!(by_piece, pinned, "{seconds} s, refund by shard piece");
    }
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

#[tokio::test(start_paused = true)]
async fn staggered_hangs_refuse_requests_today() {
    let run = drive(config(8), EIGHTEEN_SECONDS, staggered_hangs()).await;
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

/// The run of [`puts_held_then_failed`] with the refund by request. No trigger
/// is deferred, so 8 and 16 permits give the same run.
fn held_then_failed_by_request() -> Figures {
    Figures {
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
    }
}

#[tokio::test(start_paused = true)]
async fn puts_held_five_seconds_then_failed_refuse_requests_today() {
    let run = drive(config(8), EIGHTEEN_SECONDS, puts_held_then_failed()).await;
    assert_eq!(run.figures.put_retries, run.figures.holds);
    assert_eq!(run.figures, held_then_failed_by_request());
}

/// The run of [`a_quarter_hung`] with the refund by request. No trigger is
/// deferred, so 8 and 16 permits give the same run.
fn a_quarter_hung_by_request() -> Figures {
    Figures {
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
    }
}

#[tokio::test(start_paused = true)]
async fn a_quarter_of_flushes_hung_refuses_requests_today() {
    let run = drive(config(8), EIGHTEEN_SECONDS, a_quarter_hung()).await;
    assert_eq!(run.figures, a_quarter_hung_by_request());
}

/// The PUT calls started in a window of 18 s in which every PUT is held, at 8
/// and at 16 permits.
const OUTAGE_PUTS_AT_8: u64 = 28;
const OUTAGE_PUTS_AT_16: u64 = 60;

/// The run of [`every_put_hung`] in a window of 18 s, at 8 or at 16 permits.
/// Both refund rules give it.
fn outage_figures(permits: u32) -> Figures {
    let (puts, deferred, flushes) = match permits {
        8 => (OUTAGE_PUTS_AT_8, 824, 260),
        16 => (OUTAGE_PUTS_AT_16, 292, 284),
        other => panic!("no outage run at {other} permits"),
    };
    Figures {
        refused: 1_144,
        first_refusal_ms: Some(3_750),
        peak_bytes: FULL_GAUGE,
        deferred,
        holds: puts,
        put_retries: 0,
        flushes,
        data_puts: flushes,
        commit_puts: flushes,
        puts_in_window: puts,
        most_open: u64::from(permits) - 1,
    }
}

/// Every PUT is held, so the PUT calls started in the window are one for each
/// flush the tenant's share lets through.
#[tokio::test(start_paused = true)]
async fn an_outage_sends_this_many_puts_today() {
    for permits in [8, 16] {
        let run = drive(config(permits), EIGHTEEN_SECONDS, every_put_hung()).await;
        assert!(run.figures.most_open <= u64::from(permits));
        assert_eq!(run.figures, outage_figures(permits), "{permits} permits");
    }
}

/// The most bytes charged at once if a request's whole charge is held until the
/// last of its four pieces is in a commit record, and if each piece's quarter is
/// held until that piece is. Both use the charges, the admission times and the
/// commit records of one run.
fn ledger_peaks(read: &Readings) -> (i64, i64) {
    fn highest(mut changes: Vec<(i64, i64)>) -> i64 {
        // At one instant the refunds come first.
        changes.sort_unstable();
        let mut held = 0;
        let levels = changes.iter().map(|(_, bytes)| {
            held += bytes;
            held
        });
        levels.max().expect("an admission")
    }
    let (mut by_request, mut by_piece) = (Vec::new(), Vec::new());
    for admission in &read.admissions {
        let holds_it = |commit: &&Commit| commit.requests.contains(&admission.request);
        let stored = read.commits.iter().filter(holds_it);
        let stored: BTreeMap<u32, i64> = stored.map(|c| (c.shard, c.stored_ns)).collect();
        assert_eq!(stored.len(), SHARDS as usize, "{}", admission.request);
        let charge = i64::try_from(admission.charge).unwrap();
        let piece = charge / i64::from(SHARDS);
        by_request.push((admission.at_ns, charge));
        by_request.push((*stored.values().max().unwrap(), -charge));
        for stored_ns in stored.values() {
            by_piece.push((admission.at_ns, piece));
            by_piece.push((*stored_ns, -piece));
        }
    }
    (highest(by_request), highest(by_piece))
}

/// C2, the fault of [`staggered_hangs_refuse_requests_today`]. The ledger by
/// request of this run passes the ceiling. The ledger by piece, built from the
/// same observations, reads the gauge's own peak.
#[tokio::test(start_paused = true)]
async fn staggered_hangs_are_ridden_by_the_refund_rule() {
    let rules = staggered_hangs();
    let (run, read) = drive_and_read(by_shard_piece(8), EIGHTEEN_SECONDS, rules, None).await;
    assert_eq!(run.figures.refused, 0);
    assert_peak_in_band(run.figures.peak_bytes, 170..=280);
    let (by_request, by_piece) = ledger_peaks(&read);
    assert_eq!(by_piece, run.figures.peak_bytes as i64);
    assert!(by_request > BUDGET as i64, "{by_request} bytes by request");
    assert_eq!(by_request, 44_861_248);
    let pinned = Figures {
        refused: 0,
        first_refusal_ms: None,
        peak_bytes: 13_416_448,
        deferred: 0,
        holds: 62,
        put_retries: 0,
        flushes: 512,
        data_puts: 512,
        commit_puts: 512,
        puts_in_window: 566,
        most_open: 6,
    };
    assert_eq!(run.figures, pinned);
}

/// C2a. A PUT is held 5 s and then fails, and with both changes no request is
/// refused. 16 permits with the refund by request refuse as 8 do.
#[test]
fn puts_held_five_seconds_then_failed_are_ridden() {
    let run =
        |config| on_a_thread(move || drive(config, EIGHTEEN_SECONDS, puts_held_then_failed()));
    let (both, by_request) = (run(by_shard_piece(16)), run(config(16)));
    let both = both.join().expect("by piece").figures;
    assert_eq!(both.refused, 0);
    assert_peak_in_band(both.peak_bytes, 250..=370);
    assert_eq!(both.put_retries, both.holds);
    assert!(both.most_open <= 15);
    let pinned = Figures {
        refused: 0,
        first_refusal_ms: None,
        peak_bytes: 19_705_408,
        deferred: 0,
        holds: 97,
        put_retries: 97,
        flushes: 512,
        data_puts: 609,
        commit_puts: 512,
        puts_in_window: 612,
        most_open: 9,
    };
    assert_eq!(both, pinned);

    let by_request = by_request.join().expect("by request").figures;
    assert!(by_request.refused >= 500);
    let first = by_request.first_refusal_ms.expect("a refusal");
    assert!((3_000..=5_000).contains(&first), "{first} ms");
    assert_eq!(by_request, held_then_failed_by_request());
}

/// C2a8, the same fault at 8 permits. The fixture has no flush-backlog hold, so
/// this does not show that a server refuses nothing.
#[tokio::test(start_paused = true)]
async fn puts_held_five_seconds_then_failed_are_ridden_at_8_permits() {
    let rules = puts_held_then_failed();
    let (run, read) = drive_and_read(by_shard_piece(8), EIGHTEEN_SECONDS, rules, None).await;
    assert_eq!(run.figures.refused, 0);
    assert_peak_in_band(run.figures.peak_bytes, 300..=420);
    assert!(run.figures.deferred > 0);
    assert_eq!(run.figures.put_retries, run.figures.holds);
    let open = read.samples.iter().map(|s| s.open_flushes.iter().sum());
    let most_open_flushes: u64 = open.max().expect("samples");
    assert_eq!((read.most_with_a_permit, most_open_flushes), (28, 30));
    let pinned = Figures {
        refused: 0,
        first_refusal_ms: None,
        peak_bytes: 22_404_420,
        deferred: 923,
        holds: 82,
        put_retries: 82,
        flushes: 471,
        data_puts: 553,
        commit_puts: 471,
        puts_in_window: 528,
        most_open: 7,
    };
    assert_eq!(run.figures, pinned);
}

/// C3. Each change alone refuses requests in this fault, and the two together
/// refuse none.
#[test]
fn a_quarter_of_flushes_hung_needs_both_changes() {
    let run = |config| on_a_thread(move || drive(config, EIGHTEEN_SECONDS, a_quarter_hung()));
    let (both, piece_alone) = (run(by_shard_piece(16)), run(by_shard_piece(8)));
    let permits_alone = run(config(16));
    let both = both.join().expect("both").figures;
    assert_eq!((both.refused, both.deferred), (0, 0));
    assert_peak_in_band(both.peak_bytes, 300..=450);
    assert!(both.most_open <= 15);
    let pinned = Figures {
        refused: 0,
        first_refusal_ms: None,
        peak_bytes: 23_898_048,
        deferred: 0,
        holds: 124,
        put_retries: 0,
        flushes: 512,
        data_puts: 512,
        commit_puts: 512,
        puts_in_window: 556,
        most_open: 11,
    };
    assert_eq!(both, pinned);

    let piece_alone = piece_alone.join().expect("refund by piece alone").figures;
    assert!(piece_alone.refused > 0);
    let pinned = Figures {
        refused: 122,
        first_refusal_ms: Some(8_875),
        peak_bytes: FULL_GAUGE,
        deferred: 1_074,
        holds: 93,
        put_retries: 0,
        flushes: 440,
        data_puts: 440,
        commit_puts: 440,
        puts_in_window: 420,
        most_open: 7,
    };
    assert_eq!(piece_alone, pinned);

    let permits_alone = permits_alone.join().expect("permits alone").figures;
    assert!(permits_alone.refused > 0);
    assert_eq!(permits_alone, a_quarter_hung_by_request());
}

/// C4. Every second flush has both PUTs held, the same flushes on all four
/// shards, and both changes together refuse requests. The gauge is back between
/// the lowest and the highest reading of a run with no fault within 10 s of the
/// window's end.
#[test]
fn aligned_hangs_are_refused_and_nothing_is_abandoned() {
    const WINDOW_END_NS: i64 = EIGHTEEN_SECONDS.as_nanos() as i64;
    let run = |rules: fn() -> Vec<HoldRule>| {
        let config = by_shard_piece(16);
        on_a_thread(move || drive_and_read(config, EIGHTEEN_SECONDS, rules(), None))
    };
    let no_fault = run(Vec::new);
    let aligned = run(|| {
        hold(Hold::ThenStore(FIVE_SECONDS), |put| {
            put.flush.is_multiple_of(2)
        })
    });
    let (run, read) = aligned.join().expect("aligned");
    let (_, no_fault) = no_fault.join().expect("no fault");
    let load_end_ns = LOAD_AFTER_OPEN.as_nanos() as i64;
    let in_load = |sample: &&Sample| (0..load_end_ns).contains(&sample.since_open_ns);
    let quiet = || no_fault.samples.iter().filter(in_load).map(|s| s.gauge);
    let quiet = quiet().min().expect("samples")..=quiet().max().expect("samples");

    assert!(run.figures.refused > 0);
    assert!(run.figures.peak_bytes <= BUDGET as u64);
    let loud = |sample: &&Sample| !quiet.contains(&sample.gauge);
    let last_loud = read.samples.iter().filter(in_load).rfind(loud);
    let settled_ns = last_loud.expect("a full gauge").since_open_ns - WINDOW_END_NS;
    assert!(settled_ns <= 10_000_000_000, "{settled_ns} ns");
    assert_eq!(
        (quiet, settled_ns / 1_000_000),
        (838_528..=2_830_032, 4_700)
    );
    let pinned = Figures {
        refused: 256,
        first_refusal_ms: Some(7_500),
        peak_bytes: FULL_GAUGE,
        deferred: 72,
        holds: 200,
        put_retries: 0,
        flushes: 464,
        data_puts: 464,
        commit_puts: 464,
        puts_in_window: 436,
        most_open: 15,
    };
    assert_eq!(run.figures, pinned);
}

/// C5, the fault of [`an_outage_sends_this_many_puts_today`]: the refund by
/// shard piece sends as many PUT calls as the refund by request.
#[test]
fn an_outage_sends_no_extra_request() {
    let run = |permits| {
        on_a_thread(move || drive(by_shard_piece(permits), EIGHTEEN_SECONDS, every_put_hung()))
    };
    let runs = [(8, OUTAGE_PUTS_AT_8), (16, OUTAGE_PUTS_AT_16)];
    for (permits, puts, run) in runs.map(|(permits, puts)| (permits, puts, run(permits))) {
        let figures = run.join().expect("outage").figures;
        assert_eq!(figures.puts_in_window, puts, "{permits} permits");
        assert!(figures.most_open <= u64::from(permits));
        let first = figures.first_refusal_ms.expect("a refusal");
        assert!((3_000..=4_500).contains(&first), "{first} ms");
        assert_eq!(figures, outage_figures(permits), "{permits} permits");
    }
}

/// Every PUT call that starts in the window gets a retryable error 3.5 s later.
fn every_put_fails_fast() -> Vec<HoldRule> {
    hold(Hold::ThenTransient(Duration::from_millis(3_500)), |_| true)
}

/// Every PUT call that starts in the window gets no answer for 20 s, and then
/// [`StoreError::Timeout`].
fn no_put_is_answered() -> Vec<HoldRule> {
    hold(Hold::ThenTimeout(Duration::from_secs(20)), |_| true)
}

/// The figures of a run in which the whole buffer fills while every PUT call of
/// the window ends in an error, so that each held call is one retry.
fn all_puts_failed(
    permits: u32,
    refused: u64,
    deferred: u64,
    holds: u64,
    puts: [u64; 3],
) -> Figures {
    let [flushes, data_puts, commit_puts] = puts;
    Figures {
        refused,
        first_refusal_ms: Some(3_750),
        peak_bytes: FULL_GAUGE,
        deferred,
        holds,
        put_retries: holds,
        flushes,
        data_puts,
        commit_puts,
        puts_in_window: holds,
        most_open: u64::from(permits) - 1,
    }
}

/// Starts the run of `rules` by shard piece, which must abandon no flush and
/// commit as many rows as it admitted.
fn ride(permits: u32, window: u64, rules: fn() -> Vec<HoldRule>) -> JoinHandle<(Run, Readings)> {
    let window = Duration::from_secs(window);
    on_a_thread(move || drive_and_read(by_shard_piece(permits), window, rules(), None))
}

/// [`ride`] with five calls for a PUT, whose flushes may be abandoned.
fn ride_with_five_calls(
    permits: u32,
    window: u64,
    rules: fn() -> Vec<HoldRule>,
) -> JoinHandle<Ends> {
    let config = IngestConfig {
        put_retry_max_attempts: 4,
        ..by_shard_piece(permits)
    };
    let window = Duration::from_secs(window);
    on_a_thread(move || async move { run_load(config, window, rules(), None).await.2 })
}

/// The pinned count of flushes is abandoned with the pinned rows, which are the
/// rows of the objects that those flushes sent, and as many rows are committed
/// as were admitted less those.
fn assert_abandons(ends: &Ends, flushes: u64, rows: u64) {
    assert!(ends.abandoned > 0);
    assert_eq!(ends.flushes_uncommitted, ends.abandoned);
    assert_eq!(ends.rows_lost, ends.rows_uncommitted);
    assert_eq!(ends.rows_committed, ends.rows_admitted - ends.rows_lost);
    assert_eq!((ends.abandoned, ends.rows_lost), (flushes, rows));
}

/// The run has the pinned figures, and its last request, sent after the window,
/// is admitted.
fn assert_rode(run: JoinHandle<(Run, Readings)>, permits: u32, pinned: Figures) {
    let (run, read) = run.join().expect("run");
    assert!(run.figures.most_open <= u64::from(permits));
    let sent = run.figures.refused + read.admissions.len() as u64;
    let last = read.admissions.iter().map(|a| a.request).max();
    assert_eq!(last, Some(sent as i64 - 1), "the last request is admitted");
    assert_eq!(run.figures, pinned, "{permits} permits");
}

/// FF1. With five calls for a PUT the windows of 20 and 120 s abandon flushes.
#[test]
fn fast_failure_abandons_no_flush() {
    let fails = || every_put_fails_fast as fn() -> Vec<HoldRule>;
    let pinned = [
        (8, 10, all_puts_failed(8, 554, 798, 84, [372, 444, 384])),
        (8, 20, all_puts_failed(8, 1_312, 972, 157, [222, 355, 246])),
        (
            8,
            120,
            all_puts_failed(8, 9_343, 3_019, 777, [533, 1_196, 647]),
        ),
        (16, 10, all_puts_failed(16, 518, 149, 168, [409, 565, 421])),
        (
            16,
            20,
            all_puts_failed(16, 1_325, 371, 318, [247, 541, 271]),
        ),
        (
            16,
            120,
            all_puts_failed(16, 9_316, 2_365, 1_653, [570, 2_111, 682]),
        ),
    ];
    let five_calls = [
        (8, 20, 28, 12_320),
        (8, 120, 168, 128_084),
        (16, 20, 60, 26_400),
        (16, 120, 359, 165_352),
    ];
    let runs = pinned.map(|(permits, s, pinned)| (ride(permits, s, fails()), permits, pinned));
    let twins = five_calls.map(|(permits, s, flushes, rows)| {
        (ride_with_five_calls(permits, s, fails()), flushes, rows)
    });
    for (run, permits, pinned) in runs {
        assert_rode(run, permits, pinned);
    }
    for (twin, flushes, rows) in twins {
        assert_abandons(&twin.join().expect("twin"), flushes, rows);
    }
}

/// FF2. With five calls for a PUT the window abandons flushes.
#[test]
fn a_put_with_no_answer_abandons_no_flush() {
    let at_8 = ride(8, 90, no_put_is_answered);
    let at_16 = ride(16, 90, no_put_is_answered);
    let twin_at_8 = ride_with_five_calls(8, 90, no_put_is_answered);
    let twin_at_16 = ride_with_five_calls(16, 90, no_put_is_answered);
    assert_rode(
        at_8,
        8,
        all_puts_failed(8, 7_777, 2_633, 140, [366, 486, 386]),
    );
    assert_rode(
        at_16,
        16,
        all_puts_failed(16, 7_791, 2_042, 300, [391, 671, 411]),
    );
    assert_abandons(&twin_at_8.join().expect("twin"), 28, 12_320);
    assert_abandons(&twin_at_16.join().expect("twin"), 60, 26_400);
}
