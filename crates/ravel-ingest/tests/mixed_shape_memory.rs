//! Peak heap at ADR-2467's sparse attribute shapes (records of 10 attributes
//! drawn from K distinct keys), through a one-shard `LogIngestRouter`, for the
//! two columnar inputs ADR-5213 adds. The baseline is today's row flush
//! (ADR-2467's row flush baseline amendment): the same records buffered with
//! `write` and flushed, which builds one batch with `try_from_rows` and
//! pushes it (`flush_rows_batch` in src/log_shard.rs).
//!
//! - Pieces (ADR-2467's direct OTLP log decode amendment): `PIECE_ROWS`-row
//!   pieces appended cell by cell with `ColumnarCellAppender` under a
//!   distinct-column cap of `PIECE_COLUMN_CAP` (none), each handed to
//!   `submit_pieces`, then the flush.
//! - A shard buffer's conversion (ADR-5213 decision 6): a buffered row write,
//!   then a one-row columnar write that converts it, then the flush.
//!
//! Every arm builds its input inside the measurement, as ADR-2467 measured.
//! The pieces figures hold for 1,024-row pieces with no column cap only, as
//! re-run for T4 (#5222). The walker hands one piece per shard per request,
//! and the distinct-column cap is ADR-5213's T5 to pick: T5 re-runs the
//! pieces arm at that cap.
//!
//! Peaks are printed in every build and asserted only in a build that moves
//! no allocation point (`BANDS_ASSERTED`). The 200,000-row shape runs only
//! with `RAVEL_SLOW_MEMORY_TESTS=1`, and prints a skip line otherwise.
//!
//! dhat's heap maximum is process-wide, so this binary runs its tests one at a
//! time on its own main thread (`harness = false`). Its command line is the
//! subset of libtest's that `cargo test` and nextest use.

#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_ingest::{IngestConfig, LogIngestRouter, PendingAckBudget, WriteMode};
use ravel_logseg::{
    CellValue, ColumnarCellAppender, ColumnarLogBatch, RecordFields, RlogConfig, stream_attrs_bytes,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_types::TenantId;
use ravel_types::logstream::{AttrValue, LogStreamId, log_stream_id_from_preimage};

mod common;
use common::TestClock;

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const STREAMS: usize = 100;
const ATTRS: usize = 10;
/// Rows per piece.
const PIECE_ROWS: usize = 1_024;
/// The distinct-column cap each piece's appender is built with: none.
const PIECE_COLUMN_CAP: usize = usize::MAX;
/// Set to `1` to run the 200,000-row shape.
const SLOW_ENV: &str = "RAVEL_SLOW_MEMORY_TESTS";

/// Whether the peaks are asserted. Off under ravel-ingest's `stage-timing`
/// and `flush-input-bytes` (per-stage timers and the flush input recorder
/// allocate on the flush path) and its `antithesis` and `antithesis-mutants`,
/// and whenever `ravel_invariant::EVALUATES` (ravel-invariant's `capture` or
/// `antithesis`, which the invariants lanes turn on through the dependency:
/// every assertion macro then evaluates its arguments, and `capture` records
/// each evaluation).
const BANDS_ASSERTED: bool = !cfg!(any(
    feature = "stage-timing",
    feature = "flush-input-bytes",
    feature = "antithesis",
    feature = "antithesis-mutants"
)) && !ravel_invariant::EVALUATES;

/// How far a measured peak may move from its recorded figure before the band
/// fails.
const BAND_TOLERANCE: f64 = 0.10;

/// One of ADR-2467's sparse shapes.
#[derive(Clone, Copy)]
struct Shape {
    rows: usize,
    keys: usize,
}

/// The key of attribute `j` of `row`: a fixed spread over `keys`.
fn key_of(row: usize, j: usize, keys: usize) -> usize {
    let x = (row as u64)
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(j as u64 * 1_442_695_040_888_963_407);
    ((x >> 17) as usize + j * (keys / ATTRS).max(1)) % keys
}

/// The 10 distinct keys `row` carries, in attribute order.
fn row_keys(row: usize, keys: usize) -> Vec<usize> {
    let mut out = Vec::with_capacity(ATTRS);
    let mut j = 0;
    while out.len() < ATTRS {
        let k = key_of(row, j, keys);
        j += 1;
        if !out.contains(&k) {
            out.push(k);
        }
    }
    out
}

fn streams() -> Vec<(LogStreamId, Arc<[u8]>)> {
    (0..STREAMS)
        .map(|s| {
            let blob = stream_attrs_bytes(
                &[(
                    "service.name".to_string(),
                    AttrValue::Str(format!("svc-{s}")),
                )],
                "scope",
                "",
                &[],
            );
            (log_stream_id_from_preimage(&blob), Arc::from(blob))
        })
        .collect()
}

fn records(shape: Shape, streams: &[(LogStreamId, Arc<[u8]>)]) -> Vec<NormalizedLogRecord> {
    (0..shape.rows)
        .map(|row| {
            let (id, blob) = &streams[row % STREAMS];
            NormalizedLogRecord {
                stream_id: *id,
                stream_attrs: Arc::clone(blob),
                ts_ns: BASE_NS + row as i64,
                observed_ts_ns: BASE_NS + row as i64,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: format!("log line {row}"),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: row_keys(row, shape.keys)
                    .into_iter()
                    .map(|k| {
                        (
                            format!("attr.{k:05}"),
                            AttrValue::Str(format!("value-{}", row % 997)),
                        )
                    })
                    .collect(),
            }
        })
        .collect()
}

/// The shape's records as `PIECE_ROWS`-row pieces, appended cell by cell.
fn pieces(shape: Shape, streams: &[(LogStreamId, Arc<[u8]>)]) -> Vec<ColumnarLogBatch> {
    let mut out = Vec::new();
    let mut start = 0;
    while start < shape.rows {
        let end = (start + PIECE_ROWS).min(shape.rows);
        let mut app = ColumnarCellAppender::new(PIECE_COLUMN_CAP);
        for row in start..end {
            let (id, blob) = &streams[row % STREAMS];
            app.start_stream(*id, blob).expect("start stream");
            app.begin_record().expect("begin record");
            let value = format!("value-{}", row % 997);
            for k in row_keys(row, shape.keys) {
                app.attr(&format!("attr.{k:05}"), CellValue::Str(&value))
                    .expect("append cell");
            }
            let body = format!("log line {row}");
            app.end_record(&RecordFields {
                ts_ns: BASE_NS + row as i64,
                observed_ts_ns: BASE_NS + row as i64,
                severity_num: 9,
                flags: 0,
                severity_text: "INFO",
                body: &body,
                trace_id: None,
                span_id: None,
            })
            .expect("end record");
        }
        out.push(app.finish().expect("finish piece"));
        start = end;
    }
    out
}

/// The heap's maximum while `f` runs, counted from its start, and its result.
fn peak<T>(f: impl FnOnce() -> T) -> (u64, T) {
    let profiler = dhat::Profiler::builder().testing().build();
    let out = f();
    let max_bytes = dhat::HeapStats::get().max_bytes as u64;
    drop(profiler);
    (max_bytes, out)
}

fn mb(bytes: u64) -> f64 {
    bytes as f64 / 1e6
}

/// Whether the slow shape runs; prints the skip line when it does not.
fn slow_shape_runs(name: &str) -> bool {
    if std::env::var_os(SLOW_ENV).is_some_and(|v| v == "1") {
        return true;
    }
    println!("{name}: skipped the 200,000-row shape; set {SLOW_ENV}=1 to run it");
    false
}

/// Fails unless `measured` is within `BAND_TOLERANCE` of `recorded_mb`.
fn assert_in_band(what: &str, measured: u64, recorded_mb: f64) {
    let lo = recorded_mb * (1.0 - BAND_TOLERANCE);
    let hi = recorded_mb * (1.0 + BAND_TOLERANCE);
    assert!(
        (lo..=hi).contains(&mb(measured)),
        "{what}: {:.1} MB is outside {lo:.1}..={hi:.1} MB, the recorded {recorded_mb:.1} MB \
         +/- {:.0}%; re-measure and update the figure if the move is intended",
        mb(measured),
        BAND_TOLERANCE * 100.0
    );
}

/// Never flushes on size, age or arrival: each arm's one flush is the one
/// `flush_all` asks for.
fn one_buffer() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: usize::MAX,
        max_flush_delay: Duration::from_secs(3600),
        max_flush_delay_idle: Duration::from_secs(3600),
        flush_tick: Duration::from_secs(3600),
        ..IngestConfig::default()
    }
}

/// How an arm hands the shape's records to the router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    /// Every record as rows, in two writes (all but the last, then the last):
    /// today's row flush.
    Rows,
    /// All but the last record as rows, then the last as a one-row columnar
    /// write, which converts the buffered rows.
    Converted,
    /// `PIECE_ROWS`-row pieces, one `submit_pieces` each.
    Pieces,
}

/// The records of `shape` buffered through a one-shard router as `arm` hands
/// them over, then the flush. The peak covers building the input, the router
/// and the flush; the result is the stored data objects.
fn buffered_then_flushed(shape: Shape, arm: Arm) -> (u64, Vec<(String, Vec<u8>)>) {
    let s = streams();
    peak(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let objects = runtime.block_on(async {
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let router = LogIngestRouter::new(
                one_buffer(),
                Arc::clone(&store),
                TestClock::new(BASE_NS),
                Arc::new(PendingAckBudget::new(0)),
            );
            let tenant = TenantId::new("sparse");
            if arm == Arm::Pieces {
                let count = router.peek_shard_count(tenant.hash()).unwrap_or(1);
                assert_eq!(count, 1, "one shard");
                for piece in pieces(shape, &s) {
                    router
                        .submit_pieces(
                            tenant.clone(),
                            count,
                            vec![(0, piece)],
                            WriteMode::Buffered,
                            Duration::from_secs(5),
                            None,
                        )
                        .await
                        .expect("the piece is submitted")
                        .acks()
                        .await
                        .expect("the piece is buffered");
                }
            } else {
                let mut rows = records(shape, &s);
                let last = rows.pop().expect("a row");
                router
                    .write(
                        tenant.clone(),
                        rows,
                        WriteMode::Buffered,
                        Duration::from_secs(5),
                    )
                    .await
                    .expect("rows buffered");
                if arm == Arm::Converted {
                    let piece = ColumnarLogBatch::try_from_rows(std::slice::from_ref(&last))
                        .expect("one row converts");
                    router
                        .write_columnar(tenant, piece, WriteMode::Buffered, Duration::from_secs(5))
                        .await
                        .expect("the piece converts the buffer");
                } else {
                    router
                        .write(
                            tenant,
                            vec![last],
                            WriteMode::Buffered,
                            Duration::from_secs(5),
                        )
                        .await
                        .expect("one more row buffered");
                }
            }
            router.flush_all().await;
            let snapshot = router.metrics_snapshot();
            assert_eq!(snapshot.flushes_manual, 1, "one flush, flush_all's");
            assert_eq!(snapshot.flushes_by_size, 0);
            assert_eq!(snapshot.lines_refused_without_waiter.total(), 0);
            assert_eq!(snapshot.buffered_records_total, shape.rows as u64);
            router.shutdown().await;
            let mut objects = Vec::new();
            for meta in ravel_object_store::list_all(store.as_ref(), "")
                .await
                .expect("list")
            {
                if meta.key.contains("/c/") {
                    continue;
                }
                let data = store
                    .get(&meta.key, ravel_object_store::GetRange::Full)
                    .await
                    .expect("get")
                    .data;
                objects.push((meta.key, data.to_vec()));
            }
            objects
        });
        drop(runtime);
        objects
    })
}

/// What the pieces arm's peak is held to against the row flush's.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Gate {
    /// ADR-2467's sparse-shape gate: no higher than the row flush's peak.
    Holds,
    /// Above the row flush's peak: a recorded miss of the gate, pinned so the
    /// test fails, to be turned into the gate, once the pieces come under.
    Misses,
}

/// The peaks recorded at one shape, in MB, from a build with
/// `BANDS_ASSERTED`, and the gate that held there.
struct Recorded {
    row_flush_mb: f64,
    pieces_mb: f64,
    gate: Gate,
}

/// ADR-2467's sparse-shape gate for pieces, against the row flush, at
/// `shape`: the pieces arm's peak against the row arm's as `recorded.gate`
/// says, and each peak within `BAND_TOLERANCE` of its recorded figure, so
/// the test fails if either side moves materially. Both arms store one data
/// object.
fn assert_pieces_gate(shape: Shape, recorded: Recorded) {
    let (row_peak, row_objects) = buffered_then_flushed(shape, Arm::Rows);
    let (piece_peak, piece_objects) = buffered_then_flushed(shape, Arm::Pieces);
    assert_eq!(row_objects.len(), 1, "one data object");
    assert_eq!(piece_objects.len(), 1, "one data object");
    println!(
        "rows={} K={}: row flush {:.1} MB, {PIECE_ROWS}-row pieces through the router {:.1} MB",
        shape.rows,
        shape.keys,
        mb(row_peak),
        mb(piece_peak)
    );
    if !BANDS_ASSERTED {
        println!("peaks not asserted: a feature that moves allocation points is on");
        return;
    }
    match recorded.gate {
        Gate::Holds => assert!(
            piece_peak <= row_peak,
            "rows={} K={}: pieces peak {piece_peak} above the row flush's {row_peak}",
            shape.rows,
            shape.keys
        ),
        Gate::Misses => assert!(
            piece_peak > row_peak,
            "rows={} K={}: pieces peak {piece_peak} is now at or under the row flush's \
             {row_peak}: make this shape hold the gate",
            shape.rows,
            shape.keys
        ),
    }
    assert_in_band("row flush", row_peak, recorded.row_flush_mb);
    assert_in_band("pieces", piece_peak, recorded.pieces_mb);
}

fn pieces_peak_is_at_most_the_row_flushs_at_20k_rows_100_keys() {
    assert_pieces_gate(
        Shape {
            rows: 20_000,
            keys: 100,
        },
        Recorded {
            row_flush_mb: 26.5,
            pieces_mb: 20.1,
            gate: Gate::Holds,
        },
    );
}

/// The gate's one miss at 1,024-row pieces, not yet attributed by
/// allocation site: each of the 20 pieces draws 10,240 cells from the 1,000
/// keys, so each carries columns for most of them, where the row flush
/// builds one batch.
fn pieces_peak_exceeds_the_row_flushs_within_a_band_at_20k_rows_1k_keys() {
    assert_pieces_gate(
        Shape {
            rows: 20_000,
            keys: 1_000,
        },
        Recorded {
            row_flush_mb: 29.4,
            pieces_mb: 30.6,
            gate: Gate::Misses,
        },
    );
}

fn pieces_peak_is_at_most_the_row_flushs_at_20k_rows_10k_keys() {
    assert_pieces_gate(
        Shape {
            rows: 20_000,
            keys: 10_000,
        },
        Recorded {
            row_flush_mb: 73.2,
            pieces_mb: 47.6,
            gate: Gate::Holds,
        },
    );
}

fn pieces_peak_is_at_most_the_row_flushs_at_200k_rows_1k_keys() {
    if !slow_shape_runs("pieces_peak_is_at_most_the_row_flushs_at_200k_rows_1k_keys") {
        return;
    }
    assert_pieces_gate(
        Shape {
            rows: 200_000,
            keys: 1_000,
        },
        Recorded {
            row_flush_mb: 270.9,
            pieces_mb: 176.8,
            gate: Gate::Holds,
        },
    );
}

/// ADR-5213 decision 6's conversion at a sparse shape peaks no higher than
/// the row flush of the same records: the converted run's peak is at most the
/// all-rows run's, plus 1% for the one-row batch and the converted batches'
/// headers. Both store the same rows in one data object.
fn assert_conversion_within_the_row_path(shape: Shape) -> (u64, u64) {
    let (row_peak, row_objects) = buffered_then_flushed(shape, Arm::Rows);
    let (converted_peak, converted_objects) = buffered_then_flushed(shape, Arm::Converted);
    assert_eq!(row_objects.len(), 1, "one data object");
    assert_eq!(converted_objects.len(), 1, "one data object");
    println!(
        "rows={} K={}: row flush {:.1} MB, converted {:.1} MB",
        shape.rows,
        shape.keys,
        mb(row_peak),
        mb(converted_peak)
    );
    if BANDS_ASSERTED {
        assert!(
            converted_peak <= row_peak + row_peak / 100,
            "rows={} K={}: converted peak {converted_peak} above the row flush's {row_peak}",
            shape.rows,
            shape.keys
        );
    } else {
        println!("peaks not asserted: a feature that moves allocation points is on");
    }
    (row_peak, converted_peak)
}

fn a_converted_buffer_peaks_within_the_row_flush_at_20k_rows_1k_keys() {
    assert_conversion_within_the_row_path(Shape {
        rows: 20_000,
        keys: 1_000,
    });
}

/// At 10,000 keys the conversion cuts its batches where their validity
/// bitmaps outweigh their rows, and peaks below the row flush, whose one
/// batch carries the whole rows-times-keys bitmap term.
fn a_converted_buffer_peaks_below_the_row_flush_at_20k_rows_10k_keys() {
    let (row_peak, converted_peak) = assert_conversion_within_the_row_path(Shape {
        rows: 20_000,
        keys: 10_000,
    });
    if BANDS_ASSERTED {
        assert!(converted_peak < row_peak);
    }
}

/// The two router arms store the same rows: the converted run's one data
/// object decodes to the all-rows run's records, at a small sparse shape.
/// Byte equality across runs needs a seeded writer id, which this binary's
/// public router does not take; `log_shard`'s
/// `a_multi_batch_conversion_stores_the_all_rows_bytes` pins it.
fn conversion_and_row_objects_hold_the_same_rows() {
    let shape = Shape {
        rows: 2_000,
        keys: 1_000,
    };
    let (_, rows) = buffered_then_flushed(shape, Arm::Rows);
    let (_, converted) = buffered_then_flushed(shape, Arm::Converted);
    let decode = |objects: &[(String, Vec<u8>)]| {
        let reader =
            ravel_logseg::RlogReader::new(&objects[0].1, &RlogConfig::default()).expect("open");
        let (records, _) = reader
            .scan(&ravel_logseg::Predicate::And(Vec::new()))
            .expect("scan");
        records
            .into_iter()
            .map(|r| (r.ts_ns, r.body, r.attrs.len()))
            .collect::<Vec<_>>()
    };
    let want = decode(&rows);
    assert_eq!(want.len(), shape.rows);
    assert_eq!(decode(&converted), want);
}

type Test = (&'static str, fn());

const TESTS: [Test; 7] = [
    (
        "pieces_peak_is_at_most_the_row_flushs_at_20k_rows_100_keys",
        pieces_peak_is_at_most_the_row_flushs_at_20k_rows_100_keys,
    ),
    (
        "pieces_peak_exceeds_the_row_flushs_within_a_band_at_20k_rows_1k_keys",
        pieces_peak_exceeds_the_row_flushs_within_a_band_at_20k_rows_1k_keys,
    ),
    (
        "pieces_peak_is_at_most_the_row_flushs_at_20k_rows_10k_keys",
        pieces_peak_is_at_most_the_row_flushs_at_20k_rows_10k_keys,
    ),
    (
        "pieces_peak_is_at_most_the_row_flushs_at_200k_rows_1k_keys",
        pieces_peak_is_at_most_the_row_flushs_at_200k_rows_1k_keys,
    ),
    (
        "a_converted_buffer_peaks_within_the_row_flush_at_20k_rows_1k_keys",
        a_converted_buffer_peaks_within_the_row_flush_at_20k_rows_1k_keys,
    ),
    (
        "a_converted_buffer_peaks_below_the_row_flush_at_20k_rows_10k_keys",
        a_converted_buffer_peaks_below_the_row_flush_at_20k_rows_10k_keys,
    ),
    (
        "conversion_and_row_objects_hold_the_same_rows",
        conversion_and_row_objects_hold_the_same_rows,
    ),
];

/// Flags libtest accepts that change nothing here: output capture and display
/// (nextest runs each test with `--nocapture`), and `--include-ignored`, since
/// this binary has no ignored tests.
const IGNORED_FLAGS: [&str; 5] = [
    "--nocapture",
    "--include-ignored",
    "--show-output",
    "--quiet",
    "-q",
];

/// Flags that take a value which changes nothing here, in `--flag value` or
/// `--flag=value` form. `--format` only affects `--list`, whose output is the
/// terse form nextest asks for.
const IGNORED_VALUE_FLAGS: [&str; 3] = ["--format", "--color", "--test-threads"];

fn usage_error(message: &str) -> ! {
    eprintln!("error: {message}");
    std::process::exit(101);
}

/// The subset of libtest's command line that `cargo test` and nextest use:
/// `--list`, name filters with `--exact` and `--skip`, `--ignored` to run only
/// ignored tests, of which this binary has none, and the flags above. Any
/// other flag is refused, so an argument this parser does not know never
/// turns into a name filter that selects nothing and passes.
fn main() {
    let mut list = false;
    let mut exact = false;
    let mut ignored_only = false;
    let mut filters = Vec::new();
    let mut skips = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if !arg.starts_with('-') {
            filters.push(arg);
            continue;
        }
        let (flag, inline_value) = match arg.split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_string())),
            None => (arg.as_str(), None),
        };
        let takes_value = flag == "--skip" || IGNORED_VALUE_FLAGS.contains(&flag);
        if !takes_value {
            if inline_value.is_some() {
                usage_error(&format!("flag {flag} takes no value: {arg}"));
            }
            match flag {
                "--list" => list = true,
                "--exact" => exact = true,
                "--ignored" => ignored_only = true,
                _ if IGNORED_FLAGS.contains(&flag) => {}
                _ => usage_error(&format!("unrecognized argument {arg}")),
            }
            continue;
        }
        let value = match inline_value.or_else(|| args.next()) {
            Some(value) => value,
            None => usage_error(&format!("flag {flag} needs a value")),
        };
        if flag == "--skip" {
            skips.push(value);
        }
    }
    let matches = |name: &str, pattern: &String| {
        if exact {
            name == pattern
        } else {
            name.contains(pattern.as_str())
        }
    };
    let selected: Vec<_> = TESTS
        .iter()
        .filter(|_| !ignored_only)
        .filter(|(name, _)| filters.is_empty() || filters.iter().any(|f| matches(name, f)))
        .filter(|(name, _)| !skips.iter().any(|s| matches(name, s)))
        .collect();
    if list {
        for (name, _) in &selected {
            println!("{name}: test");
        }
        return;
    }
    println!("\nrunning {} tests", selected.len());
    let mut failed = Vec::new();
    for (name, test) in &selected {
        if std::panic::catch_unwind(test).is_ok() {
            println!("test {name} ... ok");
        } else {
            println!("test {name} ... FAILED");
            failed.push(*name);
        }
    }
    if !failed.is_empty() {
        println!("\nfailures:");
        for name in &failed {
            println!("    {name}");
        }
    }
    println!(
        "\ntest result: {}. {} passed; {} failed; 0 ignored; 0 measured; {} filtered out\n",
        if failed.is_empty() { "ok" } else { "FAILED" },
        selected.len() - failed.len(),
        failed.len(),
        TESTS.len() - selected.len()
    );
    if !failed.is_empty() {
        std::process::exit(101);
    }
}
