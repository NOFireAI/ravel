//! Integration tests for `ravel-cli segment inspect`, run as a subprocess
//! against the built binary (`segment_inspect` is private to `main.rs`, and
//! the error-path tests need the printed error text, not just a typed
//! `Result`, so exercising the actual CLI is the only way to check both).
//!
//! The golden fixture is an RSEG v7 object, read directly from
//! `ravel-segment`'s own test corpus (`crates/ravel-segment/tests/fixtures/
//! golden_v7_with_exemplars.bin`, the same object `golden_bytes_v7.rs` pins
//! for the writer) by absolute path rather than copied here, so there is one
//! source of truth for what a valid RSEG object looks like. Expected
//! `segment inspect` stdout is itself pinned as a golden fixture under
//! `tests/fixtures/` (captured from a real run of this binary): a regression
//! in the inspect output fails these tests the way `golden_bytes_v7.rs`
//! catches a regression in the writer's output.
#![allow(clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// Path to a fixture in `ravel-segment`'s own test corpus, not a copy of it.
fn segment_fixture(name: &str) -> PathBuf {
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../crates/ravel-segment/tests/fixtures"
    ))
    .join(name)
}

/// Path to one of this crate's own golden `segment inspect` stdout fixtures.
fn inspect_fixture(name: &str) -> String {
    let path = PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures")).join(name);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|err| panic!("reading fixture {}: {err}", path.display()))
}

fn run_inspect(path: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args(["--store", "memory", "segment", "inspect"])
        .arg(path)
        .output()
        .expect("ravel-cli runs")
}

/// A unique temp path so parallel test runs never collide.
fn temp_path(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "ravel-cli-{tag}-{}-{}.bin",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock is after epoch")
            .as_nanos()
    ))
}

#[test]
fn v7_inspect_output_matches_golden_fixture() {
    let output = run_inspect(&segment_fixture("golden_v7_with_exemplars.bin"));
    assert!(
        output.status.success(),
        "ravel-cli segment inspect failed on a known-good v7 fixture, stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout is UTF-8");
    let expected = inspect_fixture("golden_v7_inspect.txt");
    assert_eq!(
        stdout, expected,
        "v7 `segment inspect` output regressed; RSEG v7 is frozen \
         (docs/segment-format.md) -- this must not change without a version \
         bump and ADR"
    );
    assert!(
        expected.contains("value_kind=HIST_SPANS") && expected.contains("HIST_PAGES"),
        "the v7 golden fixture is mixed scalar+histogram; if the golden text \
         stops containing HIST_PAGES/HIST_SPANS the fixture or the inspector \
         silently stopped exercising histogram runs"
    );
    assert!(
        expected.contains("EXEMPLARS") && expected.contains("exemplar_count: 1"),
        "the v7 golden fixture carries one exemplar (ADR-0047); if the golden \
         text stops containing an EXEMPLARS section or exemplar_count: 1 the \
         fixture or the inspector silently stopped exercising exemplars"
    );
}

/// A v7 object with no exemplars at all must inspect cleanly and print
/// `exemplar_count: 0`, never listing an `EXEMPLARS` section and never
/// erroring. The golden fixture always carries an exemplar, so it cannot
/// exercise the absent-section path (ADR-0047: absence, not a zero-count
/// section, is the only legal representation of "no exemplars"). This builds a
/// scalar-only object through the writer, whose empty exemplar list emits no
/// `EXEMPLARS` section, and inspects it.
#[test]
fn absent_exemplars_section_prints_cleanly() {
    use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
    use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId};

    let labels = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: "no_exemplars_metric".to_string(),
    }])
    .expect("valid labels");
    let series = vec![SeriesInput {
        series_id: SeriesId([0x11; 16]),
        labels,
        samples: vec![Sample {
            ts_ns: 100,
            value: 1.5,
        }],
    }];
    let written = SegmentWriter::write(
        series,
        SegmentIdentity {
            tenant_hash: [0x22; 16],
            shard: 0,
            writer_id: "no-exemplars".to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 1000,
        },
    )
    .expect("writes a v7 object with no exemplars");

    let path = temp_path("no-exemplars");
    std::fs::write(&path, written.bytes.as_ref()).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        output.status.success(),
        "inspecting a v7 object with no EXEMPLARS section must succeed, stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout is UTF-8");
    assert!(
        stdout.contains("exemplar_count: 0"),
        "an object with no exemplars must print `exemplar_count: 0`, got:\n{stdout}"
    );
    assert!(
        !stdout.contains("name=EXEMPLARS"),
        "an object with no exemplars must not list an EXEMPLARS section, got:\n{stdout}"
    );
}

/// An RSEG 8 object prints its version and names each series' kind, the two
/// delta kinds apart from the cumulative ones, and a delta histogram's records
/// are decoded as a histogram's are.
#[test]
fn v8_inspect_names_the_version_and_all_four_value_kinds() {
    use ravel_segment::{
        HistogramCounts, HistogramSample, HistogramValue, IngestBounds, ResetHint, SegmentIdentity,
        SegmentVersion, SegmentWriter, SeriesInputV3, SeriesValues, ValueKind,
    };
    use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId};

    let histogram = || HistogramValue {
        scale: 0,
        zero_threshold: 0.0,
        sum: Some(3.0),
        custom_values: None,
        positive_spans: Vec::new(),
        negative_spans: Vec::new(),
        counts: HistogramCounts::Int {
            zero_count: 2,
            count: 2,
            positive: Vec::new(),
            negative: Vec::new(),
        },
        reset_hint: ResetHint::Gauge,
    };
    let series = ValueKind::ALL
        .into_iter()
        .map(|kind| SeriesInputV3 {
            series_id: SeriesId([kind.to_byte(); 16]),
            labels: LabelSet::new(vec![Label {
                name: METRIC_NAME_LABEL.to_string(),
                value: format!("m{}", kind.to_byte()),
            }])
            .expect("valid labels"),
            value_kind: kind,
            values: if kind.is_histogram() {
                SeriesValues::Histogram(vec![HistogramSample {
                    ts_ns: 100,
                    value: histogram(),
                }])
            } else {
                SeriesValues::Scalar(vec![Sample {
                    ts_ns: 100,
                    value: 1.5,
                }])
            },
        })
        .collect();
    let written = SegmentWriter::write_histograms_with_exemplars_at(
        SegmentVersion::V8,
        series,
        SegmentIdentity {
            tenant_hash: [0x22; 16],
            shard: 0,
            writer_id: "four-kinds".to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 1000,
        },
        Vec::new(),
    )
    .expect("writes a v8 object");
    let path = temp_path("four-kinds");
    std::fs::write(&path, written.bytes.as_ref()).expect("writes object");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout is UTF-8");
    assert!(stdout.lines().any(|l| l == "version: 8"), "{stdout}");
    let kinds: Vec<(&str, &str)> = stdout
        .lines()
        .filter(|l| l.starts_with("  series_id="))
        .map(|l| {
            let field = |name: &str| {
                l.split(' ')
                    .find_map(|f| f.strip_prefix(name))
                    .expect("field")
            };
            (field("labels=__name__="), field("value_kind="))
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            ("m0", "VAL_SCALAR"),
            ("m1", "HIST_SPANS"),
            ("m2", "DELTA_SCALAR"),
            ("m3", "DELTA_HISTOGRAM"),
        ]
    );
    assert_eq!(stdout.matches("reset_hint=GAUGE").count(), 2, "{stdout}");
}

/// A corrupt object must fail with the typed `SegmentError` text on stderr and
/// a non-zero exit status, never a panic. Flips a byte inside the SERIES_META
/// section's stored bytes (located via the footer), which corrupts that
/// section's crc32c, checked before any SERIES_META grammar is parsed.
#[test]
fn corrupt_series_meta_prints_typed_error_not_panic() {
    let good =
        std::fs::read(segment_fixture("golden_v7_with_exemplars.bin")).expect("reads fixture");
    let loc = ravel_segment::open_from_full(&good, ravel_segment::ReaderLimits::default())
        .expect("known-good fixture opens");
    let meta = loc
        .footer
        .sections
        .iter()
        .find(|s| s.kind == 6)
        .expect("below-threshold v7 object has a whole SERIES_META");
    let flip_at = meta.offset as usize + (meta.len as usize / 2);
    let mut corrupt = good.clone();
    assert!(
        flip_at < corrupt.len(),
        "flip offset lands inside the object"
    );
    corrupt[flip_at] ^= 0xFF;

    let path = temp_path("corrupt-meta");
    std::fs::write(&path, &corrupt).expect("writes corrupt fixture");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        !output.status.success(),
        "a corrupt object must not be reported as successfully inspected"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(
        stderr.contains("section crc32c mismatch")
            || stderr.contains("failed to decode series catalog"),
        "expected the typed SegmentError text on stderr, got: {stderr}"
    );
}

/// Truncating the object (cutting bytes off the end, so the trailer itself is
/// gone) must also fail with a typed error, never a panic -- a different
/// failure path (`Truncated`/`TooSmall` from `parse_footer`, before any
/// section is reached).
#[test]
fn truncated_object_prints_typed_error_not_panic() {
    let good =
        std::fs::read(segment_fixture("golden_v7_with_exemplars.bin")).expect("reads fixture");
    let truncated = &good[..good.len() / 2];

    let path = temp_path("truncated");
    std::fs::write(&path, truncated).expect("writes truncated fixture");
    let output = run_inspect(&path);
    let _ = std::fs::remove_file(&path);

    assert!(
        !output.status.success(),
        "a truncated object must not be reported as successfully inspected"
    );
    let stderr = String::from_utf8(output.stderr).expect("stderr is UTF-8");
    assert!(
        stderr.contains("failed to parse segment"),
        "expected the typed parse-failure text on stderr, got: {stderr}"
    );
}
