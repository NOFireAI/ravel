//! The merge of one series' runs, pinned by bit pattern.
//!
//! `shared_merge_golden.txt` holds the engine's merged output for each fixture
//! below, recorded before the merge moved out of this crate (issue #5789).

use std::fmt::Write as _;

use ravel_promql::{FloatHistogram, HistogramSample};
use ravel_segment::{HistogramCounts, HistogramSpan, HistogramValue, ResetHint};
use ravel_types::{LabelSet, Sample, SeriesId};

use super::*;
use crate::fetcher::{FetchedHistogramSeries, FetchedSeriesSoa};

#[path = "../../../ravel-promql/tests/fixtures/stale_dedup.rs"]
mod stale_dedup;

const GOLDEN: &str = include_str!("shared_merge_golden.txt");
const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
const NS: i64 = 1_000_000_000;

/// One series' runs, each from one source.
#[derive(Default)]
struct Fixture {
    name: String,
    scalar: Vec<SeriesRun>,
    histogram: Vec<HistogramSeriesRun>,
}

fn scalar(name: &str, runs: Vec<SeriesRun>) -> Fixture {
    Fixture {
        name: name.to_string(),
        scalar: runs,
        histogram: Vec::new(),
    }
}

fn histogram(name: &str, runs: Vec<HistogramSeriesRun>) -> Fixture {
    Fixture {
        name: name.to_string(),
        scalar: Vec::new(),
        histogram: runs,
    }
}

fn run(timestamps: &[i64], values: &[f64], created: i64, epoch: u64, seq: u64) -> SeriesRun {
    SeriesRun {
        timestamps: timestamps.to_vec(),
        values: values.to_vec(),
        priorities: RunPriorities::RunWide((created, epoch, seq)),
    }
}

fn priorities(
    column: Option<Vec<SamplePriority>>,
    created: i64,
    epoch: u64,
    seq: u64,
) -> RunPriorities {
    column.map_or(
        RunPriorities::RunWide((created, epoch, seq)),
        RunPriorities::PerSample,
    )
}

/// Samples of the named series 0 of every call of a fold shape.
fn shape_c_series() -> Vec<SeriesRun> {
    run_fold_support::shape_c()
        .expect("shape C")
        .into_iter()
        .map(|call| {
            let s = call.into_iter().next().expect("series 0");
            SeriesRun {
                timestamps: s.timestamps,
                values: s.values,
                priorities: priorities(
                    s.per_sample_priorities,
                    s.created_unix_ns,
                    s.writer_epoch,
                    s.writer_seq,
                ),
            }
        })
        .collect()
}

fn histogram_shape_series() -> Vec<HistogramSeriesRun> {
    sample_fold::tests::histogram_shape()
        .into_iter()
        .map(|call| {
            let s = call.into_iter().next().expect("series 0");
            HistogramSeriesRun {
                timestamps: s.timestamps,
                values: s.values,
                priorities: priorities(
                    s.per_sample_priorities,
                    s.created_unix_ns,
                    s.writer_epoch,
                    s.writer_seq,
                ),
            }
        })
        .collect()
}

/// A `stale_dedup` fixture's two sources, as one run each.
fn stale_dedup_runs(fixture: &stale_dedup::StaleDedupFixture) -> Vec<SeriesRun> {
    [stale_dedup::SOURCE_A, stale_dedup::SOURCE_B]
        .into_iter()
        .map(|source| {
            let held = || fixture.candidates.iter().filter(|c| c.source == source);
            SeriesRun {
                timestamps: held().map(|c| c.minute * 60 * NS).collect(),
                values: held().map(|c| f64::from_bits(c.bits)).collect(),
                priorities: RunPriorities::RunWide((i64::from(source), 1, 1)),
            }
        })
        .collect()
}

/// A histogram with every field set, in the float counts representation.
fn full_histogram(count: f64, reset_hint: ResetHint) -> HistogramValue {
    HistogramValue {
        scale: -53,
        zero_threshold: -0.0,
        sum: None,
        custom_values: Some(vec![0.5, 2.5]),
        positive_spans: vec![
            HistogramSpan {
                offset: -3,
                length: 1,
            },
            HistogramSpan {
                offset: 4,
                length: 1,
            },
        ],
        negative_spans: vec![HistogramSpan {
            offset: 2,
            length: 1,
        }],
        counts: HistogramCounts::Float {
            zero_count: 0.25,
            count,
            positive: vec![1.5, -0.0],
            negative: vec![f64::from_bits(0x7ff8_0000_0000_beef)],
        },
        reset_hint,
    }
}

/// The dedup and staleness fixtures of the engine's test modules, each named
/// for the module and test it comes from, and one mixed-kind series.
fn fixtures() -> Vec<Fixture> {
    use histogram_merge_tests::{
        hist_fixture, hist_merged_run, hist_run_wide_runs, histogram_value, run as hist_run,
    };
    use tests::{merged_run, overlapping_fixture, run_wide_runs};

    let stale = f64::from_bits(STALE_NAN_BITS);
    let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
    let nan_b = f64::from_bits(0x7ff8_0000_0000_0002);
    let fetcher_priority = |created_unix_ns, in_page_index| SamplePriority {
        created_unix_ns,
        writer_epoch: 1,
        writer_seq: 1,
        in_page_index,
    };
    let mut out = vec![
        scalar(
            "merge_tests/created_unix_ns",
            vec![run(&[5], &[1.0], 10, 0, 0), run(&[5], &[2.0], 20, 0, 0)],
        ),
        scalar(
            "merge_tests/writer_epoch",
            vec![run(&[5], &[1.0], 100, 1, 9), run(&[5], &[2.0], 100, 2, 0)],
        ),
        scalar(
            "merge_tests/writer_seq",
            vec![run(&[5], &[1.0], 100, 3, 7), run(&[5], &[2.0], 100, 3, 8)],
        ),
        scalar(
            "merge_tests/in_page_index_within_one_segment",
            vec![run(&[5, 5], &[1.0, 2.0], 100, 3, 8)],
        ),
        scalar(
            "merge_tests/in_page_index_across_segments",
            vec![
                run(&[5], &[100.0], 100, 3, 8),
                run(&[5, 5], &[1.0, 2.0], 100, 3, 8),
            ],
        ),
        scalar(
            "merge_tests/value_bits",
            vec![run(&[5], &[1.0], 100, 3, 8), run(&[5], &[-1.0], 100, 3, 8)],
        ),
        scalar(
            "merge_tests/k_way",
            vec![
                run(&[1, 4], &[10.0, 40.0], 5, 0, 0),
                run(&[3, 5, 5], &[3.1, 5.0, 5.9], 5, 0, 1),
                run(&[2, 3], &[2.0, 3.2], 9, 0, 0),
            ],
        ),
        scalar(
            "merge_tests/duplicates_collapse",
            vec![
                run(&[1, 2, 3], &[1.0, 2.0, 3.0], 1, 0, 0),
                run(&[1, 2, 3], &[9.0, 9.0, 9.0], 2, 0, 0),
            ],
        ),
        scalar(
            "merge_tests/interleaved",
            vec![
                run(&[1, 3], &[1.0, 3.0], 0, 0, 0),
                run(&[2, 4], &[2.0, 4.0], 0, 0, 0),
            ],
        ),
        scalar("merge_tests/empty_run", vec![run(&[], &[], 0, 0, 0)]),
        scalar(
            "tests/overlapping_run_wide",
            run_wide_runs(&overlapping_fixture()),
        ),
        scalar(
            "tests/overlapping_per_sample",
            vec![merged_run(&overlapping_fixture())],
        ),
        scalar(
            "sample_fold/newer_write_last",
            vec![run(&[10], &[1.0], 1, 1, 1), run(&[10], &[2.0], 2, 1, 1)],
        ),
        scalar("sample_fold/shape_c", shape_c_series()),
        scalar(
            "fetcher/l1_provenance_run_wide",
            vec![
                run(&[10, 20], &[1.0, 2.0], 200, 1, 1),
                run(&[10], &[9.0], 100, 1, 1),
            ],
        ),
        scalar(
            "fetcher/l1_provenance_per_sample",
            vec![SeriesRun {
                timestamps: vec![10, 10, 20],
                values: vec![1.0, 9.0, 2.0],
                priorities: RunPriorities::PerSample(vec![
                    fetcher_priority(200, 0),
                    fetcher_priority(100, 0),
                    fetcher_priority(200, 1),
                ]),
            }],
        ),
        scalar(
            "distrib/staleness_marker_wins",
            vec![
                run(&[2 * NS], &[5.0], 0, 1, 0),
                run(&[2 * NS], &[stale], 0, 1, 1),
            ],
        ),
        scalar(
            "prefetch_tests/marker_in_a_run",
            vec![run(&[-3, -2, -1], &[stale, 1.0, 2.0], 1, 1, 1)],
        ),
        histogram(
            "histogram_merge_tests/provenance",
            vec![
                hist_run(&[1_000], vec![histogram_value(Some(1.0), 0.0)], 100, 0, 0),
                hist_run(&[1_000], vec![histogram_value(Some(2.0), 0.0)], 200, 0, 0),
            ],
        ),
        histogram(
            "histogram_merge_tests/nan_payload_tie",
            vec![
                hist_run(&[1_000], vec![histogram_value(Some(nan_a), 0.0)], 100, 0, 0),
                hist_run(&[1_000], vec![histogram_value(Some(nan_b), 0.0)], 100, 0, 0),
            ],
        ),
        histogram(
            "histogram_merge_tests/negative_zero_tie",
            vec![
                hist_run(&[1_000], vec![histogram_value(Some(1.0), 0.0)], 100, 0, 0),
                hist_run(&[1_000], vec![histogram_value(Some(1.0), -0.0)], 100, 0, 0),
            ],
        ),
        histogram(
            "histogram_merge_tests/provenance_over_bits",
            vec![
                hist_run(
                    &[1_000],
                    vec![histogram_value(Some(f64::from_bits(u64::MAX)), 0.0)],
                    100,
                    0,
                    0,
                ),
                hist_run(&[1_000], vec![histogram_value(Some(0.0), 0.0)], 200, 0, 0),
            ],
        ),
        histogram(
            "histogram_merge_tests/overlapping_run_wide",
            hist_run_wide_runs(&hist_fixture()),
        ),
        histogram(
            "histogram_merge_tests/overlapping_per_sample",
            vec![hist_merged_run(&hist_fixture())],
        ),
        histogram(
            "histogram_source_tests/interleaved",
            vec![
                hist_run(
                    &[1, 5],
                    vec![
                        histogram_value(Some(1.0), 0.0),
                        histogram_value(Some(5.0), 0.0),
                    ],
                    0,
                    0,
                    0,
                ),
                hist_run(&[3], vec![histogram_value(Some(3.0), 0.0)], 0, 0, 0),
            ],
        ),
        histogram("sample_fold/histogram_shape", histogram_shape_series()),
        Fixture {
            name: "mixed_kinds_share_timestamps".to_string(),
            scalar: vec![
                run(&[10, 20], &[1.0, stale], 2, 1, 1),
                run(&[20, 30], &[2.0, 3.0], 1, 1, 1),
            ],
            histogram: vec![
                hist_run(
                    &[10, 20],
                    vec![
                        full_histogram(7.0, ResetHint::Gauge),
                        full_histogram(8.0, ResetHint::Yes),
                    ],
                    1,
                    1,
                    1,
                ),
                hist_run(&[20], vec![full_histogram(8.0, ResetHint::No)], 1, 1, 1),
            ],
        },
    ];
    out.extend(
        stale_dedup::STALE_DEDUP_FIXTURES
            .iter()
            .map(|f| scalar(f.name, stale_dedup_runs(f))),
    );
    out
}

/// Every field of `h`, each float as its bits.
fn histogram_line(h: &FloatHistogram) -> String {
    let bits = |values: &[f64]| {
        values
            .iter()
            .map(|v| format!("{:016x}", v.to_bits()))
            .collect::<Vec<_>>()
            .join(",")
    };
    let spans = |spans: &[ravel_promql::Span]| {
        spans
            .iter()
            .map(|s| format!("{}:{}", s.offset, s.length))
            .collect::<Vec<_>>()
            .join(",")
    };
    let FloatHistogram {
        counter_reset_hint,
        scale,
        zero_threshold,
        zero_count,
        count,
        sum,
        positive_spans,
        negative_spans,
        positive_buckets,
        negative_buckets,
        custom_values,
    } = h;
    format!(
        "hint={counter_reset_hint:?} scale={scale} zt={} zc={} count={} sum={} ps=[{}] ns=[{}] \
         pb=[{}] nb=[{}] cv=[{}]",
        bits(&[*zero_threshold]),
        bits(&[*zero_count]),
        bits(&[*count]),
        bits(&[*sum]),
        spans(positive_spans),
        spans(negative_spans),
        bits(positive_buckets),
        bits(negative_buckets),
        bits(custom_values),
    )
}

fn render(name: &str, samples: &[Sample], histograms: &[HistogramSample]) -> String {
    let mut out = format!("fixture {name}\n");
    for s in samples {
        writeln!(out, "f {} {:016x}", s.ts_ns, s.value.to_bits()).expect("write to a string");
    }
    for h in histograms {
        writeln!(out, "h {} {}", h.ts_ns, histogram_line(&h.value)).expect("write to a string");
    }
    out
}

/// The engine's own merges over the fixture, one segment per run.
fn engine_output(fixture: &Fixture) -> String {
    let provenance = |priorities: &RunPriorities| match priorities {
        RunPriorities::RunWide(prefix) => (*prefix, None),
        RunPriorities::PerSample(column) => ((0, 0, 0), Some(column.clone())),
    };
    let scalar = fixture
        .scalar
        .iter()
        .map(|r| {
            let (prefix, per_sample_priorities) = provenance(&r.priorities);
            vec![FetchedSeriesSoa {
                series_id: SeriesId([1; 16]),
                labels: LabelSet::default(),
                timestamps: r.timestamps.clone(),
                values: r.values.clone(),
                created_unix_ns: prefix.0,
                writer_epoch: prefix.1,
                writer_seq: prefix.2,
                per_sample_priorities,
            }]
        })
        .collect();
    let histogram = fixture
        .histogram
        .iter()
        .map(|r| {
            let (prefix, per_sample_priorities) = provenance(&r.priorities);
            vec![FetchedHistogramSeries {
                series_id: SeriesId([1; 16]),
                labels: LabelSet::default(),
                timestamps: r.timestamps.clone(),
                values: r.values.clone(),
                created_unix_ns: prefix.0,
                writer_epoch: prefix.1,
                writer_seq: prefix.2,
                per_sample_priorities,
            }]
        })
        .collect();
    let samples = merge_soa_runs(scalar, usize::MAX, usize::MAX)
        .expect("scalar merge")
        .pop()
        .map(|s| s.samples)
        .unwrap_or_default();
    let histograms = merge_histogram_soa_runs(histogram, usize::MAX, usize::MAX)
        .expect("histogram merge")
        .pop()
        .map(|s| s.samples)
        .unwrap_or_default();
    render(&fixture.name, &samples, &histograms)
}

/// The recorded output of the fixture called `name`.
fn golden(name: &str) -> String {
    let header = format!("fixture {name}\n");
    let start = GOLDEN.find(&header).expect("a recorded fixture");
    let body = &GOLDEN[start..];
    let end = body[1..].find("fixture ").map_or(body.len(), |at| at + 1);
    body[..end].to_string()
}

#[test]
fn the_shared_merge_equals_the_engine_merge_on_every_dedup_fixture() {
    if let Ok(out) = std::env::var("RECORD_GOLDEN") {
        let text: String = fixtures().iter().map(engine_output).collect();
        std::fs::write(out, text).expect("record");
        return;
    }
    let fixtures = fixtures();
    assert_eq!(
        GOLDEN.matches("fixture ").count(),
        fixtures.len(),
        "each fixture is recorded once"
    );
    for fixture in &fixtures {
        assert_eq!(
            engine_output(fixture),
            golden(&fixture.name),
            "engine, {}",
            fixture.name
        );
    }
}
