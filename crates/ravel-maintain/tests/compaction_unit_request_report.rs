//! When a compaction run logs its request report (issue #3853): the
//! `compaction store requests by phase` line and the
//! `compaction store request latency by phase` line.
//!
//! With `CompactorConfig::unit_request_report` set and no ledger installed, a
//! run whose merge started logs both lines once, from a ledger made for that
//! run, and a visit that stops at a gate logs nothing. With a ledger
//! installed a run logs both on every outcome, as it did before the setting
//! existed.
//!
//! The tests share one process-global log subscriber, so they run one at a
//! time under [`SERIAL`], and each compacts buckets in ingest hours no other
//! test uses, which makes the bucket prefix on a line identify its test.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::io;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use common::{
    InputSpec, NS_PER_HOUR, ScheduledStore, bucket_at, raw_series, rlog_catalog_decode_floor_ns,
    seed_input, seed_rlog_like_inputs, seed_rspan_two_inputs,
};
use ravel_commit::keys;
use ravel_maintain::compact::{DEFAULT_ADMISSION_SAFETY_FRACTION, UnitPacing};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, FixedClock, PublishOutcome, RequestLedger,
    RequestPhase, RunRequestReport, compact_bucket,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

/// The message of the request line.
const REQUESTS_LINE: &str = "compaction store requests by phase";

/// The message of the latency line.
const LATENCY_LINE: &str = "compaction store request latency by phase";

/// L1 part keys.
const L1_KEYS: &str = "/l1/";

/// The first ingest hour this binary uses; each test adds its own offset.
const FIRST_HOUR: u32 = 495_100;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Everything the global subscriber has written.
static LOG: OnceLock<CapturedLog> = OnceLock::new();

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

/// Install the capturing global subscriber at INFO, once per test binary.
fn capture() -> &'static CapturedLog {
    LOG.get_or_init(|| {
        let log = CapturedLog(Arc::new(Mutex::new(Vec::new())));
        tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .init();
        log
    })
}

/// The bucket's commit prefix, the `bucket=` value on both lines.
fn prefix(bucket: &Bucket) -> String {
    keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )
    .expect("bucket prefix")
}

/// Captured lines with `message` for `bucket`, oldest first.
fn lines(message: &str, bucket: &Bucket) -> Vec<String> {
    let named = format!(" bucket={} ", prefix(bucket));
    let bytes = capture().0.lock().expect("log buffer lock").clone();
    String::from_utf8_lossy(&bytes)
        .lines()
        .filter(|l| l.contains(message) && l.contains(&named))
        .map(str::to_string)
        .collect()
}

/// The value of `name=` on `line`, up to the next space.
fn field<'a>(line: &'a str, name: &str) -> &'a str {
    let at = line
        .find(&format!(" {name}="))
        .unwrap_or_else(|| panic!("no {name}= on {line}"));
    let rest = &line[at + name.len() + 2..];
    rest.split(' ').next().unwrap_or_default()
}

/// The integer value of `name=` on `line`.
fn num(line: &str, name: &str) -> u64 {
    field(line, name)
        .parse()
        .unwrap_or_else(|_| panic!("{name}= is not an integer on {line}"))
}

/// Seed `inputs` metrics L0 inputs into `hour`, writers `writer_base + i`.
async fn seed(store: &MemoryStore, hour: u32, writer_base: u128, inputs: u64) -> Bucket {
    for i in 0..inputs {
        seed_input(
            store,
            &InputSpec::new_at(
                hour,
                Uuid::from_u128(writer_base + u128::from(i)),
                10,
                i + 1,
                vec![raw_series(
                    "m",
                    &[("k", "a")],
                    &[(1_000 + i as i64, i as f64)],
                )],
            ),
        )
        .await;
    }
    bucket_at(hour)
}

/// A clock on which every hour this binary uses is sealed.
fn sealed_clock() -> FixedClock {
    FixedClock::new((i64::from(FIRST_HOUR) + 100) * NS_PER_HOUR)
}

/// A config that asks for unit reports and installs no ledger, as
/// `ravel-server` resolves it.
fn unit_reporting() -> CompactorConfig {
    CompactorConfig {
        unit_request_report: true,
        ..CompactorConfig::default()
    }
}

fn published(outcome: &CompactionOutcome) -> bool {
    matches!(
        outcome,
        CompactionOutcome::Compacted {
            publish: PublishOutcome::Published,
            ..
        }
    )
}

/// Assert the one request line and the one latency line `bucket` logged
/// agree: the same outcome, and every phase's requests all timed, with a
/// maximum no larger than its sum. Returns the two lines.
fn the_two_lines(bucket: &Bucket) -> (String, String) {
    let requests = lines(REQUESTS_LINE, bucket);
    let latency = lines(LATENCY_LINE, bucket);
    assert_eq!(requests.len(), 1, "one request line: {requests:#?}");
    assert_eq!(latency.len(), 1, "one latency line: {latency:#?}");
    let (requests, latency) = (requests[0].clone(), latency[0].clone());
    assert_eq!(field(&requests, "outcome"), field(&latency, "outcome"));
    for phase in RequestPhase::ALL {
        let name = phase.name();
        assert_eq!(
            num(&latency, &format!("{name}_timed_requests")),
            num(&requests, &format!("{name}_requests")),
            "{name}: every request was timed"
        );
        assert!(
            num(&latency, &format!("{name}_latency_ns_max"))
                <= num(&latency, &format!("{name}_latency_ns_sum")),
            "{name}: {latency}"
        );
    }
    (requests, latency)
}

/// With unit reports on and no ledger installed, the run that merges a bucket
/// logs each line exactly once, carrying that run's own counts, and the next
/// visit, which stops at the already-compacted gate, adds none.
///
/// Fails against a `drive` that emits whenever the setting is on, without
/// the merge-started flag: the second visit adds a line of each kind.
#[tokio::test]
async fn a_merged_unit_logs_both_lines_once_and_a_gated_visit_logs_none() {
    let _serial = SERIAL.lock().await;
    capture();
    let store = MemoryStore::new();
    let bucket = seed(&store, FIRST_HOUR, 0x100, 2).await;
    let clock = sealed_clock();
    let config = unit_reporting();

    let outcome = compact_bucket(&store, &clock, &config, &bucket)
        .await
        .expect("compact");
    assert!(published(&outcome), "{outcome:?}");

    let (requests, _) = the_two_lines(&bucket);
    assert_eq!(field(&requests, "outcome"), "\"ok\"");
    assert_eq!(
        num(&requests, "list_requests"),
        2,
        "the planning LIST and the pre-publish re-list"
    );
    assert_eq!(num(&requests, "record_read_requests"), 2, "two inputs");
    assert_eq!(num(&requests, "part_put_requests"), 1, "one part");
    assert_eq!(
        num(&requests, "publish_requests"),
        1 + u64::from(ravel_invariant::EVALUATES)
    );

    let again = compact_bucket(&store, &clock, &config, &bucket)
        .await
        .expect("second visit");
    assert_eq!(again, CompactionOutcome::AlreadyCompacted);
    the_two_lines(&bucket);
}

/// The two catalog load fields, in line order.
const CATALOG_LOAD_FIELDS: [&str; 2] = ["catalog_load_wall_ns", "catalog_decode_ns_sum"];

/// The pre-spill intervals every signal's rewrite has, in line order.
const PRESPILL_SHARED_FIELDS: [&str; 7] = [
    "prespill_listing_wall_ns",
    "prespill_gates_wall_ns",
    "prespill_record_reads_wall_ns",
    "prespill_admit_and_claim_wall_ns",
    "prespill_validate_and_hash_wall_ns",
    "prespill_input_set_checkpoint_wall_ns",
    "prespill_unwritable_check_wall_ns",
];

/// The pre-spill intervals only the logs codec has, in line order.
const PRESPILL_LOGS_FIELDS: [&str; 6] = [
    "prespill_field_union_wall_ns",
    "prespill_stream_union_wall_ns",
    "prespill_declared_schema_wall_ns",
    "prespill_bloom_scope_wall_ns",
    "prespill_plan_row_groups_wall_ns",
    "prespill_plan_streams_wall_ns",
];

/// Assert `bucket`'s unit logged every pre-spill field exactly once, on its
/// latency line, with each interval and their sum, the catalog load's wall
/// included, no more than `prespill_wall_ns`. The bound has no slack: one
/// clock reading ends an interval and starts the next. Returns the logs
/// codec's intervals.
fn prespill_logs_intervals(bucket: &Bucket) -> [u64; 6] {
    let (requests, latency) = the_two_lines(bucket);
    let read = |name: &str| {
        let named = format!(" {name}=");
        assert_eq!(latency.matches(&named).count(), 1, "{name}: {latency}");
        assert_eq!(requests.matches(&named).count(), 0, "{name}: {requests}");
        num(&latency, name)
    };
    let wall = read("prespill_wall_ns");
    let mut sum = read("catalog_load_wall_ns");
    for name in PRESPILL_SHARED_FIELDS.iter().chain(&PRESPILL_LOGS_FIELDS) {
        let interval = read(name);
        assert!(interval <= wall, "{name}: {latency}");
        sum += interval;
    }
    assert!(sum <= wall, "{sum} ns of intervals: {latency}");
    PRESPILL_LOGS_FIELDS.map(|name| num(&latency, name))
}

/// `bucket`'s catalog load wall and decode sum, asserting the unit logged each
/// field exactly once, on its latency line.
fn catalog_load(bucket: &Bucket) -> (u64, u64) {
    let (requests, latency) = the_two_lines(bucket);
    let [wall, decode] = CATALOG_LOAD_FIELDS.map(|name| {
        let named = format!(" {name}=");
        assert_eq!(latency.matches(&named).count(), 1, "{name}: {latency}");
        assert_eq!(requests.matches(&named).count(), 0, "{name}: {requests}");
        num(&latency, name)
    });
    (wall, decode)
}

/// A logs unit's latency line carries the wall time of its catalog load and
/// the decode time summed over its inputs. With one load in flight over the
/// in-memory store, the sum is at least the per-input floor times the inputs
/// and at most the wall. The line also carries every pre-spill field.
///
/// Fails against a `RequestLedger::record_catalog_decode` that stores instead
/// of adding: the sum reads one input's time, an eighth of the unit's.
#[tokio::test]
async fn a_logs_unit_logs_its_catalog_load_wall_and_decode_sum_once() {
    const INPUTS: u64 = 8;
    let _serial = SERIAL.lock().await;
    capture();
    let store = MemoryStore::new();
    let bucket = seed_rlog_like_inputs(&store, FIRST_HOUR + 8, INPUTS).await;
    let floor = rlog_catalog_decode_floor_ns(&store, &bucket).await;
    let config = CompactorConfig {
        input_read_concurrency: 1,
        ..unit_reporting()
    };

    let outcome = compact_bucket(&store, &sealed_clock(), &config, &bucket)
        .await
        .expect("compact");
    assert!(published(&outcome), "{outcome:?}");

    let (wall, decode) = catalog_load(&bucket);
    assert!(
        decode >= INPUTS * floor,
        "{decode} ns decoded over {INPUTS} inputs, floor {floor} ns each"
    );
    assert!(decode <= wall, "{decode} ns decoded in a {wall} ns load");
    prespill_logs_intervals(&bucket);
}

/// A unit's latency line carries the most commit record reads and the most
/// catalog loads it had in flight at once, on that line only. Every GET takes
/// the same time on the paused clock, so each is the smaller of its inputs and
/// `metadata_read_concurrency`, or `input_read_concurrency` when that is unset.
///
/// Fails against a line without either field, against a fan-out that runs one
/// read at a time, and against a width applied to one of the two alone.
#[tokio::test(start_paused = true)]
async fn a_unit_logs_its_most_record_reads_and_catalog_loads_in_flight() {
    let _serial = SERIAL.lock().await;
    capture();
    for (offset, inputs, concurrency, metadata) in [
        (11, 3u64, 8usize, None),
        (12, 9, 4, None),
        (13, 5, 1, None),
        (14, 5, 5, None),
        (15, 9, 4, Some(7usize)),
        (16, 9, 4, Some(2)),
        (17, 9, 4, Some(64)),
    ] {
        let store = ScheduledStore::new(
            MemoryStore::new(),
            Box::new(|_: &str| Duration::from_millis(7)),
        );
        let hour = FIRST_HOUR + offset;
        let bucket = seed(&store.inner, hour, 0x1000 * u128::from(offset), inputs).await;
        let config = CompactorConfig {
            input_read_concurrency: concurrency,
            metadata_read_concurrency: metadata,
            ..unit_reporting()
        };
        let outcome = compact_bucket(&store, &sealed_clock(), &config, &bucket)
            .await
            .expect("compact");
        assert!(published(&outcome), "{outcome:?}");

        let (requests, latency) = the_two_lines(&bucket);
        for name in ["record_reads_in_flight_max", "catalog_load_in_flight_max"] {
            let named = format!(" {name}=");
            assert_eq!(latency.matches(&named).count(), 1, "{latency}");
            assert_eq!(requests.matches(&named).count(), 0, "{requests}");
            assert_eq!(
                num(&latency, name),
                inputs.min(metadata.unwrap_or(concurrency) as u64),
                "{name}: {inputs} inputs, concurrency {concurrency}, metadata {metadata:?}"
            );
        }
    }
}

/// The warn line of a deferral after a read, up to the reason.
const DEFERRED_LINE: &str = "compaction deferred a unit to a later tick: ";

/// A unit admission defers after its record read, while another unit of the
/// process merges, logs how many records it kept; the unit's next attempt logs
/// them as reused, no commit record read and a record read wall of 0. The
/// merging unit, which read its own records, logs 0 reused and the 7 ms every
/// GET takes on the paused clock.
///
/// Fails against a line without either field, and against a next attempt that
/// reads its records again.
#[tokio::test(start_paused = true)]
async fn a_deferred_units_next_attempt_logs_its_records_as_reused() {
    const INPUTS: u64 = 5;
    const READ_WALL_NS: u64 = 7_000_000;
    let _serial = SERIAL.lock().await;
    capture();
    let store = ScheduledStore::new(
        FaultStore::new(MemoryStore::new(), FaultPlan::empty()),
        Box::new(|_: &str| Duration::from_millis(7)),
    );
    let merging = seed_rlog_like_inputs(store.inner.inner(), FIRST_HOUR + 18, 2).await;
    let waiting = seed_rlog_like_inputs(store.inner.inner(), FIRST_HOUR + 19, INPUTS).await;
    let clock = sealed_clock();
    let pacing = UnitPacing::new(Arc::new(clock.clone()))
        .with_admission(DEFAULT_ADMISSION_SAFETY_FRACTION, Some(8));
    let config = CompactorConfig {
        unit_concurrency: 1,
        unit_pacing: Some(Arc::new(pacing)),
        ..unit_reporting()
    };
    let waiting_record_gets = || {
        let prefix = prefix(&waiting);
        let gets = store.record_gets();
        gets.iter().filter(|g| g.key.starts_with(&prefix)).count() as u64
    };

    let gate = store
        .inner
        .hold(Op::Put, Some(L1_KEYS.to_string()), Occurrence::Nth(1));
    let (merged, ()) = tokio::join!(compact_bucket(&store, &clock, &config, &merging), async {
        gate.wait_until_held(1).await;
        let deferred = compact_bucket(&store, &clock, &config, &waiting)
            .await
            .expect("deferred attempt");
        assert_eq!(
            deferred,
            CompactionOutcome::Compacted {
                parts: 0,
                publish: PublishOutcome::Abandoned,
            }
        );
        for id in gate.held() {
            assert!(gate.release(id));
        }
    });
    let merged = merged.expect("merging unit");
    assert!(published(&merged), "{merged:?}");
    assert_eq!(waiting_record_gets(), INPUTS);

    let log = String::from_utf8_lossy(&capture().0.lock().expect("log buffer lock")).into_owned();
    let hour = format!(" ingest_hour_bucket={} ", waiting.ingest_hour_bucket);
    let deferrals: Vec<&str> = log
        .lines()
        .filter(|l| l.contains(DEFERRED_LINE) && l.contains(&hour))
        .collect();
    assert_eq!(deferrals.len(), 1, "{deferrals:#?}");
    assert_eq!(num(deferrals[0], "kept_records"), INPUTS);

    let reused = compact_bucket(&store, &clock, &config, &waiting)
        .await
        .expect("next attempt");
    assert!(published(&reused), "{reused:?}");
    assert_eq!(waiting_record_gets(), INPUTS, "no record is read again");

    let figures = |bucket: &Bucket| {
        let (requests, latency) = the_two_lines(bucket);
        assert_eq!(latency.matches(" record_reads_reused=").count(), 1);
        assert_eq!(requests.matches(" record_reads_reused=").count(), 0);
        [
            num(&latency, "record_reads_reused"),
            num(&latency, "record_read_timed_requests"),
            num(&latency, "record_reads_in_flight_max"),
            num(&latency, "prespill_record_reads_wall_ns"),
        ]
    };
    assert_eq!(figures(&merging), [0, 2, 2, READ_WALL_NS]);
    assert_eq!(figures(&waiting), [INPUTS, 0, 0, 0]);
}

/// Metrics and spans units report the wall of their catalog load and 0 for the
/// decode sum: their loads have no decode timer. They report the pre-spill
/// intervals of the shared rewrite and 0 for the logs codec's.
#[tokio::test]
async fn metrics_and_spans_units_log_the_wall_and_no_decode() {
    let _serial = SERIAL.lock().await;
    capture();
    let store = MemoryStore::new();
    let metrics = seed(&store, FIRST_HOUR + 9, 0x900, 2).await;
    let spans = seed_rspan_two_inputs(&store).await;
    for bucket in [metrics, spans] {
        let outcome = compact_bucket(&store, &sealed_clock(), &unit_reporting(), &bucket)
            .await
            .expect("compact");
        assert!(published(&outcome), "{outcome:?}");
        let (wall, decode) = catalog_load(&bucket);
        assert!(wall > 0, "{:?}", bucket.signal);
        assert_eq!(decode, 0, "{:?}", bucket.signal);
        assert_eq!(
            prespill_logs_intervals(&bucket),
            [0; 6],
            "{:?}",
            bucket.signal
        );
    }
}

/// A unit whose second catalog load fails still logs the wall up to that
/// failure, inside its pre-spill stretch, and the decode time of the loads that
/// ran. The pre-spill intervals after the load read 0.
///
/// Fails against a fan-out that returns the load's error before it notes the
/// wall: the wall reads 0.
#[tokio::test]
async fn a_failed_catalog_load_logs_the_wall_and_decode_it_spent() {
    let _serial = SERIAL.lock().await;
    capture();
    let store = FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("injected".to_string()))
                .with_key_contains("/l0/")
                .with_occurrence(Occurrence::Nth(2)),
        ),
    );
    let bucket = seed_rlog_like_inputs(store.inner(), FIRST_HOUR + 10, 3).await;
    let config = CompactorConfig {
        input_read_concurrency: 1,
        ..unit_reporting()
    };

    let err = compact_bucket(&store, &sealed_clock(), &config, &bucket)
        .await
        .expect_err("the second input's GET fails");
    assert!(err.to_string().contains("injected"), "{err}");
    assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);

    let (wall, decode) = catalog_load(&bucket);
    assert!(decode > 0, "the first input was decoded");
    assert!(decode <= wall, "{decode} ns decoded in a {wall} ns load");
    assert_eq!(prespill_logs_intervals(&bucket), [0; 6]);
    let (_, latency) = the_two_lines(&bucket);
    assert_eq!(num(&latency, "prespill_unwritable_check_wall_ns"), 0);
}

/// With the setting left off and no ledger installed, a merged bucket logs
/// neither line.
#[tokio::test]
async fn a_merged_unit_logs_neither_line_without_the_setting() {
    let _serial = SERIAL.lock().await;
    capture();
    let store = MemoryStore::new();
    let bucket = seed(&store, FIRST_HOUR + 1, 0x200, 2).await;
    let config = CompactorConfig::default();
    assert!(!config.unit_request_report);

    let outcome = compact_bucket(&store, &sealed_clock(), &config, &bucket)
        .await
        .expect("compact");
    assert!(published(&outcome), "{outcome:?}");
    assert_eq!(lines(REQUESTS_LINE, &bucket), Vec::<String>::new());
    assert_eq!(lines(LATENCY_LINE, &bucket), Vec::<String>::new());
}

/// With a ledger installed a run logs both lines on every outcome, the
/// already-compacted gate included, once per run whether or not unit reports
/// are also on.
#[tokio::test]
async fn an_installed_ledger_logs_both_lines_on_every_outcome() {
    let _serial = SERIAL.lock().await;
    capture();
    for (offset, unit_request_report) in [(2, false), (3, true)] {
        let store = MemoryStore::new();
        let bucket = seed(&store, FIRST_HOUR + offset, 0x300, 2).await;
        let clock = sealed_clock();
        let config = CompactorConfig {
            request_ledger: Some(RequestLedger::new()),
            unit_request_report,
            ..CompactorConfig::default()
        };

        let outcome = compact_bucket(&store, &clock, &config, &bucket)
            .await
            .expect("compact");
        assert!(published(&outcome), "{outcome:?}");
        the_two_lines(&bucket);

        let again = compact_bucket(&store, &clock, &config, &bucket)
            .await
            .expect("second visit");
        assert_eq!(again, CompactionOutcome::AlreadyCompacted);
        let requests = lines(REQUESTS_LINE, &bucket);
        let latency = lines(LATENCY_LINE, &bucket);
        assert_eq!(
            (requests.len(), latency.len()),
            (2, 2),
            "unit_request_report={unit_request_report}: the gated visit reports too"
        );
        assert_eq!(num(&requests[1], "list_requests"), 1);
        assert_eq!(num(&requests[1], "record_read_requests"), 0);
        assert_eq!(num(&latency[1], "list_timed_requests"), 1);
    }
}

/// A merge that started and then failed still logs both lines once, with
/// `outcome=err` and the requests it had issued: here its part PUT, which the
/// store refused.
#[tokio::test]
async fn a_failed_merge_logs_both_lines_once() {
    let _serial = SERIAL.lock().await;
    capture();
    let store = FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Permanent("injected".to_string()))
                .with_key_contains(L1_KEYS)
                .with_occurrence(Occurrence::Always),
        ),
    );
    let bucket = seed(store.inner(), FIRST_HOUR + 4, 0x400, 2).await;

    let err = compact_bucket(&store, &sealed_clock(), &unit_reporting(), &bucket)
        .await
        .expect_err("the part PUT fails");
    assert!(err.to_string().contains("injected"), "{err}");

    let (requests, latency) = the_two_lines(&bucket);
    assert_eq!(field(&requests, "outcome"), "\"err\"");
    assert_eq!(num(&requests, "record_read_requests"), 2);
    assert_eq!(num(&requests, "part_put_requests"), 1);
    assert_eq!(num(&requests, "publish_requests"), 0);
    assert_eq!(num(&latency, "part_put_timed_requests"), 1);
}

/// A merge whose future is dropped mid-run logs neither line: the report is
/// written after the run returns, and a dropped run never returns. Its
/// merge-end line still says `outcome=dropped`.
#[tokio::test]
async fn a_dropped_merge_logs_neither_line() {
    let _serial = SERIAL.lock().await;
    capture();
    let store = FaultStore::new(MemoryStore::new(), FaultPlan::empty());
    let bucket = seed(store.inner(), FIRST_HOUR + 7, 0x700, 2).await;
    let gate = store.hold(Op::Put, Some(L1_KEYS.to_string()), Occurrence::Nth(1));
    let clock = sealed_clock();
    let config = unit_reporting();
    {
        let mut merge = Box::pin(compact_bucket(&store, &clock, &config, &bucket));
        tokio::select! {
            _ = &mut merge => panic!("the merge finished before its part PUT was held"),
            () = gate.wait_until_held(1) => {}
        }
    }

    let ended = lines("compaction merge ended", &bucket);
    assert_eq!(ended.len(), 1, "{ended:#?}");
    assert_eq!(field(&ended[0], "outcome"), "dropped");
    assert_eq!(lines(REQUESTS_LINE, &bucket), Vec::<String>::new());
    assert_eq!(lines(LATENCY_LINE, &bucket), Vec::<String>::new());
}

/// What a run of `inputs` inputs reports when nothing else runs: the figures
/// of an installed ledger on a store of its own.
async fn solo_report(hour: u32, writer_base: u128, inputs: u64) -> RunRequestReport {
    let store = MemoryStore::new();
    let bucket = seed(&store, hour, writer_base, inputs).await;
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        request_ledger: Some(ledger.clone()),
        ..CompactorConfig::default()
    };
    let outcome = compact_bucket(&store, &sealed_clock(), &config, &bucket)
        .await
        .expect("solo compact");
    assert!(published(&outcome), "{outcome:?}");
    ledger.report()
}

/// Two buckets merged at the same time under one shared config each log
/// their own figures, not the two runs pooled: every phase's request count on
/// a bucket's line equals what that bucket reports when it runs alone.
///
/// The two merges are held at their part PUTs until both are there, so they
/// are in flight together: every request before a part PUT was issued by
/// both, and every request after it by both.
///
/// Fails against one ledger shared by every run of the process (a `static`
/// ledger cloned in `drive` in place of the one it makes): the bucket of two
/// inputs then logs the other's three record reads.
#[tokio::test]
async fn concurrent_units_under_one_config_log_their_own_figures() {
    let _serial = SERIAL.lock().await;
    capture();
    let (hour_a, hour_b) = (FIRST_HOUR + 5, FIRST_HOUR + 6);
    let solo_a = solo_report(hour_a, 0x500, 2).await;
    let solo_b = solo_report(hour_b, 0x600, 3).await;
    assert_eq!(
        (solo_a.record_read.requests, solo_b.record_read.requests),
        (2, 3)
    );
    let solo_lines = lines(REQUESTS_LINE, &bucket_at(hour_a)).len();
    assert_eq!(solo_lines, 1, "the solo run's installed ledger logged once");

    let store = FaultStore::new(MemoryStore::new(), FaultPlan::empty());
    let bucket_a = seed(store.inner(), hour_a, 0x500, 2).await;
    let bucket_b = seed(store.inner(), hour_b, 0x600, 3).await;
    let gate = store.hold(Op::Put, Some(L1_KEYS.to_string()), Occurrence::Always);
    let clock = sealed_clock();
    let config = unit_reporting();

    let mut both = Box::pin(async {
        tokio::join!(
            compact_bucket(&store, &clock, &config, &bucket_a),
            compact_bucket(&store, &clock, &config, &bucket_b),
        )
    });
    tokio::select! {
        _ = &mut both => panic!("a merge finished before both part PUTs were held"),
        () = gate.wait_until_held(2) => {}
    }
    for id in gate.held() {
        assert!(gate.release(id));
    }
    let (a, b) = both.await;
    assert!(published(&a.expect("bucket a")));
    assert!(published(&b.expect("bucket b")));

    for (bucket, solo, name) in [(bucket_a, solo_a, "a"), (bucket_b, solo_b, "b")] {
        let requests = lines(REQUESTS_LINE, &bucket);
        let latency = lines(LATENCY_LINE, &bucket);
        assert_eq!(
            (requests.len(), latency.len()),
            (2, 2),
            "bucket {name}: the solo run's line and the concurrent run's"
        );
        for phase in RequestPhase::ALL {
            let phase_name = phase.name();
            assert_eq!(
                num(&requests[1], &format!("{phase_name}_requests")),
                solo.phase(phase).requests,
                "bucket {name}: {phase_name} requests are this unit's own"
            );
            assert_eq!(
                num(&latency[1], &format!("{phase_name}_timed_requests")),
                solo.phase(phase).requests,
                "bucket {name}: {phase_name} timed requests are this unit's own"
            );
        }
    }
}
