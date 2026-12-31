//! Delta samples through the k-way merge and through the fold's level steps,
//! for scalar and histogram values.

use ravel_types::Sample;

use super::*;
use crate::{HistogramCounts, HistogramSample, HistogramValue, ResetHint};

use Temporality::{Cumulative, Delta};

/// One source's run: its provenance prefix, its temporality and its samples.
type Run<V> = (ProvenancePrefix, Temporality, Vec<(i64, V)>);

/// Merged samples as `(ts, value bits, temporality)`, a histogram's value
/// being its sum.
type View = Vec<(i64, u64, Temporality)>;

fn histogram(sum: f64) -> HistogramValue {
    HistogramValue {
        scale: 0,
        zero_threshold: 0.0,
        sum: Some(sum),
        custom_values: None,
        positive_spans: Vec::new(),
        negative_spans: Vec::new(),
        counts: HistogramCounts::Int {
            zero_count: 1,
            count: 1,
            positive: Vec::new(),
            negative: Vec::new(),
        },
        reset_hint: ResetHint::Unknown,
    }
}

fn unlimited() -> YieldBudget {
    YieldBudget {
        yielded: 0,
        max: usize::MAX,
    }
}

fn columns<V: Clone>(samples: &[(i64, V)]) -> (Vec<i64>, Vec<V>) {
    samples.iter().cloned().unzip()
}

fn merge_scalars(runs: &[Run<f64>]) -> View {
    let runs: Vec<SeriesRun> = runs
        .iter()
        .map(|(prefix, temporality, samples)| {
            let (timestamps, values) = columns(samples);
            SeriesRun {
                timestamps,
                values,
                priorities: RunPriorities::RunWide(*prefix),
                temporality: *temporality,
            }
        })
        .collect();
    let mut out: Vec<Sample> = Vec::new();
    let kinds = merge_series_runs(&runs, &mut unlimited(), &mut out).expect("merge");
    out.iter()
        .enumerate()
        .map(|(i, s)| (s.ts_ns, s.value.to_bits(), kinds.at(i)))
        .collect()
}

fn sum_bits(value: &HistogramValue) -> u64 {
    value.sum.expect("a sum").to_bits()
}

fn merge_histograms(runs: &[Run<HistogramValue>]) -> View {
    let runs: Vec<HistogramSeriesRun> = runs
        .iter()
        .map(|(prefix, temporality, samples)| {
            let (timestamps, values) = columns(samples);
            HistogramSeriesRun {
                timestamps,
                values,
                priorities: RunPriorities::RunWide(*prefix),
                temporality: *temporality,
            }
        })
        .collect();
    let mut out: Vec<HistogramSample> = Vec::new();
    let kinds = merge_histogram_series_runs(&runs, &mut unlimited(), &mut out).expect("merge");
    out.iter()
        .enumerate()
        .map(|(i, s)| (s.ts_ns, sum_bits(&s.value), kinds.at(i)))
        .collect()
}

/// One level per run, filled with [`push_sample`] and folded with
/// [`merge_into`] into a buffer of [`merged_len`] samples.
fn fold<V: FoldValue>(runs: &[Run<V>], bits: fn(&V) -> u64) -> View {
    let prefixes: Vec<ProvenancePrefix> = runs.iter().map(|r| r.0).collect();
    let mut held: Vec<FoldedSample<V>> = Vec::new();
    for (index, (_, temporality, samples)) in runs.iter().enumerate() {
        let index = u32::try_from(index).expect("few runs");
        let mut level = Vec::new();
        for (pos, (ts, value)) in samples.iter().enumerate() {
            let sample = FoldedSample {
                ts: *ts,
                prefix: match temporality {
                    Cumulative => index,
                    Delta => index | DELTA_TAG,
                },
                in_page_index: u32::try_from(pos).expect("few samples"),
                value: value.clone(),
            };
            push_sample(&prefixes, &mut level, sample).expect("ascending");
        }
        let len = merged_len(&held, &level);
        let mut out = Vec::with_capacity(len);
        merge_into(&prefixes, held, level, &mut out, &mut 0);
        assert_eq!(len, out.len(), "merged_len is what merge_into keeps");
        held = out;
    }
    held.iter()
        .map(|s| (s.ts, bits(&s.value), s.temporality()))
        .collect()
}

/// `runs` in both orders through the k-way merge and the level fold, as
/// scalars and as histograms: all eight must give `want`.
fn assert_merges_to(mut runs: Vec<Run<f64>>, want: &[(i64, f64, Temporality)]) {
    let want: View = want
        .iter()
        .map(|&(ts, v, t)| (ts, v.to_bits(), t))
        .collect();
    for order in ["given", "reversed"] {
        assert_eq!(merge_scalars(&runs), want, "scalar merge, {order}");
        assert_eq!(fold(&runs, |v| v.to_bits()), want, "scalar fold, {order}");
        let histograms: Vec<Run<HistogramValue>> = runs
            .iter()
            .map(|(prefix, temporality, samples)| {
                let samples = samples.iter().map(|&(ts, v)| (ts, histogram(v))).collect();
                (*prefix, *temporality, samples)
            })
            .collect();
        assert_eq!(
            merge_histograms(&histograms),
            want,
            "histogram merge, {order}"
        );
        assert_eq!(fold(&histograms, sum_bits), want, "histogram fold, {order}");
        runs.reverse();
    }
}

#[test]
fn cumulative_and_delta_sample_at_one_timestamp_both_survive_dedup() {
    for (cumulative_created, delta_created) in [(1, 2), (2, 1)] {
        assert_merges_to(
            vec![
                (
                    (cumulative_created, 1, 1),
                    Cumulative,
                    vec![(1, 10.0), (2, 20.0), (4, 40.0)],
                ),
                (
                    (delta_created, 1, 1),
                    Delta,
                    vec![(2, 3.0), (3, 4.0), (4, 5.0)],
                ),
            ],
            &[
                (1, 10.0, Cumulative),
                (2, 20.0, Cumulative),
                (2, 3.0, Delta),
                (3, 4.0, Delta),
                (4, 40.0, Cumulative),
                (4, 5.0, Delta),
            ],
        );
    }
}

/// A retried delta flush reads as its samples once. Of two different delta
/// values at one timestamp the later-created object's is served, whichever
/// value is larger and whatever cumulative sample shares the timestamp.
#[test]
fn identical_delta_retry_collapses_to_one_sample() {
    let flush = || vec![(1, 5.0), (2, 6.0)];
    assert_merges_to(
        vec![((1, 1, 1), Delta, flush()), ((2, 1, 2), Delta, flush())],
        &[(1, 5.0, Delta), (2, 6.0, Delta)],
    );
    for (older, newer) in [(5.0, 9.0), (9.0, 5.0)] {
        assert_merges_to(
            vec![
                ((10, 1, 1), Delta, vec![(1, older)]),
                ((20, 1, 1), Delta, vec![(1, newer)]),
                ((30, 1, 1), Cumulative, vec![(1, 7.0)]),
            ],
            &[(1, 7.0, Cumulative), (1, newer, Delta)],
        );
    }
}

/// A level may hold both temporalities: a push of the other one at the last
/// timestamp is a new slot, and a push of an earlier slot is an error.
#[test]
fn a_level_keeps_a_cumulative_and_a_delta_sample_of_one_timestamp() {
    let prefixes = [(1, 1, 1), (2, 1, 1)];
    let sample = |prefix, value| FoldedSample {
        ts: 1,
        prefix,
        in_page_index: 0,
        value,
    };
    let mut level = Vec::new();
    for (prefix, value) in [(1, 7.0), (0, 9.0), (1 | DELTA_TAG, 2.0), (DELTA_TAG, 3.0)] {
        push_sample(&prefixes, &mut level, sample(prefix, value)).expect("push");
    }
    let held: Vec<(f64, Temporality)> = level.iter().map(|s| (s.value, s.temporality())).collect();
    assert_eq!(held, [(7.0, Cumulative), (2.0, Delta)]);
    assert_eq!(
        push_sample(&prefixes, &mut level, sample(1, 0.0)),
        Err(RunMergeError::NonMonotonicSamples { prev: 1, next: 1 })
    );
}
