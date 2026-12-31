//! The merge of one series' runs, pinned by bit pattern.
//!
//! `shared_merge_golden.txt` holds the engine's merged output for each fixture
//! below, recorded before the merge moved to ravel-segment (issue #5789). The
//! engine's merge, its streaming fold and the public entry point
//! `ravel_promql::series_merge::merge_series` must each still produce it.

use std::fmt::Write as _;

use proptest::prelude::*;
use ravel_promql::series_merge::{MergedSeries, RunValues, SourceRun, merge_series};
use ravel_promql::{FloatHistogram, HistogramSample};
use ravel_segment::merge::{RunMergeError, Temporality};
use ravel_segment::{HistogramCounts, HistogramSpan, HistogramValue, ResetHint, ValueKind};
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
        temporality: Temporality::Cumulative,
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

/// The run of series 0 in every call of the fold's shape C.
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
                temporality: Temporality::Cumulative,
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
                temporality: Temporality::Cumulative,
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
                temporality: Temporality::Cumulative,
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
                temporality: Temporality::Cumulative,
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

/// Scalar and histogram runs, one segment per run, as the fetcher returns
/// them.
type Fetched = (Vec<Vec<FetchedSeriesSoa>>, Vec<Vec<FetchedHistogramSeries>>);

fn fetched(fixture: &Fixture) -> Fetched {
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
                value_kind: ValueKind::Scalar,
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
                value_kind: ValueKind::Histogram,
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
    (scalar, histogram)
}

/// The samples of `series`, none for a kind the fixture does not hold, after
/// checking that no temporality run was recorded for them.
fn cumulative_samples(mut series: Vec<SeriesData>) -> Vec<Sample> {
    let series = series.pop();
    assert!(series.iter().all(|s| s.temporality().runs().is_empty()));
    series.map(|s| s.samples).unwrap_or_default()
}

/// [`cumulative_samples`] for histograms.
fn cumulative_histograms(mut series: Vec<HistogramSeriesData>) -> Vec<HistogramSample> {
    let series = series.pop();
    assert!(series.iter().all(|s| s.temporality().runs().is_empty()));
    series.map(|s| s.samples).unwrap_or_default()
}

/// The engine's own merges over the fixture.
fn engine_output(fixture: &Fixture) -> String {
    let (scalar, histogram) = fetched(fixture);
    let samples =
        cumulative_samples(merge_soa_runs(scalar, usize::MAX, usize::MAX).expect("scalar merge"));
    let histograms = cumulative_histograms(
        merge_histogram_soa_runs(histogram, usize::MAX, usize::MAX).expect("histogram merge"),
    );
    render(&fixture.name, &samples, &histograms)
}

/// The engine's streaming fold over the fixture, one absorb per run.
fn fold_output(fixture: &Fixture) -> String {
    let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
    let (scalar, histogram) = fetched(fixture);
    let mut fold = ScalarFold::new(Arc::clone(&budget), usize::MAX);
    for call in scalar {
        fold.absorb(call).expect("absorb");
    }
    let samples = cumulative_samples(
        fold.into_series(usize::MAX, &mut Vec::new())
            .expect("finish"),
    );
    let mut fold = HistogramFold::new(budget, usize::MAX);
    for call in histogram {
        fold.absorb(call).expect("absorb");
    }
    let histograms = cumulative_histograms(
        fold.into_series(usize::MAX, &mut Vec::new())
            .expect("finish"),
    );
    render(&fixture.name, &samples, &histograms)
}

/// The fixture's runs as the public entry point takes them.
fn source_runs(fixture: &Fixture) -> Vec<SourceRun> {
    let scalar = fixture.scalar.iter().map(|r| SourceRun {
        kind: ValueKind::Scalar,
        timestamps: r.timestamps.clone(),
        values: RunValues::Scalar(r.values.clone()),
        priorities: r.priorities.clone(),
    });
    let histogram = fixture.histogram.iter().map(|r| SourceRun {
        kind: ValueKind::Histogram,
        timestamps: r.timestamps.clone(),
        values: RunValues::Histogram(r.values.clone()),
        priorities: r.priorities.clone(),
    });
    scalar.chain(histogram).collect()
}

fn shared_output(name: &str, runs: Vec<SourceRun>) -> String {
    let MergedSeries {
        samples,
        histograms,
    } = merge_series(runs).expect("shared merge");
    render(name, &samples, &histograms)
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
    let fixtures = fixtures();
    assert_eq!(
        GOLDEN.matches("fixture ").count(),
        fixtures.len(),
        "each fixture is recorded once"
    );
    for fixture in &fixtures {
        let name = &fixture.name;
        let want = golden(name);
        let runs = source_runs(fixture);
        assert_eq!(shared_output(name, runs.clone()), want, "shared, {name}");
        let reversed = runs.into_iter().rev().collect();
        assert_eq!(shared_output(name, reversed), want, "reversed, {name}");
        assert_eq!(engine_output(fixture), want, "engine, {name}");
        assert_eq!(fold_output(fixture), want, "fold, {name}");
    }
}

/// Every error of the shared merge reaches a query as the variant and message
/// it had when the merge was the engine's own.
#[test]
fn the_shared_merge_errors_keep_their_query_error() {
    let cases = [
        (
            RunMergeError::NonMonotonicSamples { prev: 5, next: 3 },
            "NonMonotonicSamples { prev: 5, next: 3 }",
            "decoded segment run is not ascending by timestamp: 5 was followed by 3",
        ),
        (
            RunMergeError::PrioritySampleCountMismatch {
                priorities: 2,
                samples: 3,
            },
            "PrioritySampleCountMismatch { priorities: 2, samples: 3 }",
            "run carries 2 per-sample dedup priorities but 3 samples; the column must be \
             parallel to the samples",
        ),
        (
            RunMergeError::TooManySamples { count: 4, max: 3 },
            "TooManySamples { count: 4, max: 3 }",
            "query matched 4 samples, exceeding the limit of 3",
        ),
    ];
    for (error, variant, message) in cases {
        let error = QueryError::from(error);
        assert_eq!(format!("{error:?}"), variant);
        assert_eq!(error.to_string(), message);
    }
}

/// Small integers, so value ties are common, and the bit patterns the order
/// must keep apart: negative zero, NaN payloads of either sign and the marker.
fn value_strategy() -> impl Strategy<Value = f64> {
    prop_oneof![
        6 => (-3i8..=3).prop_map(f64::from),
        1 => Just(-0.0f64),
        1 => Just(f64::from_bits(0x7ff8_0000_0000_0001)),
        1 => Just(f64::from_bits(0x7ff8_0000_dead_beef)),
        1 => Just(f64::from_bits(0xfff8_0000_0000_0001)),
        3 => Just(f64::from_bits(STALE_NAN_BITS)),
    ]
}

/// One source's run over a few timestamps, duplicates included, with run-wide
/// or per-sample provenance that ties often.
fn source_strategy() -> impl Strategy<Value = (Vec<i64>, Vec<f64>, RunPriorities)> {
    (
        (0i64..3, 0u64..2, 0u64..2),
        prop::collection::vec((0i64..8, value_strategy(), 0i64..3, 0u32..3), 0..10),
        any::<bool>(),
    )
        .prop_map(|(prefix, mut samples, per_sample)| {
            samples.sort_by_key(|s| s.0);
            let column: Vec<SamplePriority> = samples
                .iter()
                .map(|s| SamplePriority {
                    created_unix_ns: s.2,
                    writer_epoch: prefix.1,
                    writer_seq: prefix.2,
                    in_page_index: s.3,
                })
                .collect();
            (
                samples.iter().map(|s| s.0).collect(),
                samples.iter().map(|s| s.1).collect(),
                priorities(per_sample.then_some(column), prefix.0, prefix.1, prefix.2),
            )
        })
}

/// The distinct timestamps of `runs`, ascending.
fn distinct<'a>(runs: impl Iterator<Item = &'a Vec<i64>>) -> Vec<i64> {
    let set: std::collections::BTreeSet<i64> = runs.flatten().copied().collect();
    set.into_iter().collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// The streaming fold and the shared merge give the same samples for a
    /// series of up to four sources per kind, by bit pattern, and those
    /// samples are strictly ascending over exactly the timestamps the sources
    /// hold.
    #[test]
    fn the_streaming_fold_and_the_shared_merge_agree(
        scalar in prop::collection::vec(source_strategy(), 0..=4),
        histogram in prop::collection::vec(source_strategy(), 0..=4),
    ) {
        let fixture = Fixture {
            name: "random".to_string(),
            scalar: scalar
                .into_iter()
                .map(|(timestamps, values, priorities)| SeriesRun {
                    timestamps,
                    values,
                    priorities,
                    temporality: Temporality::Cumulative,
                })
                .collect(),
            histogram: histogram
                .into_iter()
                .map(|(timestamps, sums, priorities)| HistogramSeriesRun {
                    timestamps,
                    values: sums
                        .into_iter()
                        .map(|sum| histogram_merge_tests::histogram_value(Some(sum), 0.0))
                        .collect(),
                    priorities,
                    temporality: Temporality::Cumulative,
                })
                .collect(),
        };
        let merged = merge_series(source_runs(&fixture)).expect("shared merge");
        prop_assert_eq!(
            render(&fixture.name, &merged.samples, &merged.histograms),
            fold_output(&fixture)
        );
        let got: Vec<i64> = merged.samples.iter().map(|s| s.ts_ns).collect();
        prop_assert_eq!(got, distinct(fixture.scalar.iter().map(|r| &r.timestamps)));
        let got: Vec<i64> = merged.histograms.iter().map(|s| s.ts_ns).collect();
        prop_assert_eq!(got, distinct(fixture.histogram.iter().map(|r| &r.timestamps)));
    }
}
