//! One series' metric samples merged across sources, in the form a query
//! evaluates them.
//!
//! The merge itself is [`ravel_segment::merge`], which the query engine calls
//! too. This module adds what a caller that did not come through the engine's
//! segment fetcher needs: the value-kind check and the histogram conversion.

use ravel_segment::merge::{
    HistogramSeriesRun, RunMergeError, RunPriorities, SeriesRun, Temporality, YieldBudget,
    merge_histogram_series_runs, merge_series_runs,
};
use ravel_segment::{HistogramCounts, HistogramSpan, HistogramValue, ValueKind};
use ravel_types::Sample;

use crate::histogram::{FloatHistogram, Span};
use crate::source::HistogramSample;

/// The decoded samples of one run, in on-disk order.
#[derive(Debug, Clone)]
pub enum RunValues {
    Scalar(Vec<f64>),
    Histogram(Vec<HistogramValue>),
}

impl RunValues {
    fn len(&self) -> usize {
        match self {
            RunValues::Scalar(values) => values.len(),
            RunValues::Histogram(values) => values.len(),
        }
    }
}

/// One source's decoded run of the series given to [`merge_series`].
#[derive(Debug, Clone)]
pub struct SourceRun {
    /// The series' value kind in the object the run was read from.
    pub kind: ValueKind,
    pub timestamps: Vec<i64>,
    /// Parallel to `timestamps`.
    pub values: RunValues,
    /// Which field to read them from depends on the object: see
    /// "Priorities" on [`merge_series`].
    pub priorities: RunPriorities,
}

/// One series' merged samples. Both vectors are strictly ascending by
/// timestamp.
#[derive(Debug, Clone, Default)]
pub struct MergedSeries {
    /// Staleness markers included.
    pub samples: Vec<Sample>,
    pub histograms: Vec<HistogramSample>,
}

/// Why [`merge_series`] returned no samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SeriesMergeError {
    /// The result does not say which samples are delta, so a caller would read
    /// them as cumulative. A PromQL query merges delta samples tagged as such,
    /// and its evaluator refuses a window holding one (ADR-5698).
    #[error("a run of the series has value kind {}, and the merge takes no delta samples", kind.wire_name())]
    DeltaKind { kind: ValueKind },
    #[error("a run of value kind {} carries the other kind's values", kind.wire_name())]
    KindValuesMismatch { kind: ValueKind },
    #[error("a run carries {values} values but {timestamps} timestamps")]
    ValueCountMismatch { values: usize, timestamps: usize },
    #[error(transparent)]
    Runs(#[from] RunMergeError),
}

/// Merges the runs of ONE metric series from several sources into the samples
/// a query evaluates, in the order and with the duplicates resolved as the
/// query engine does.
///
/// **Input.** Each run is ascending by timestamp and may repeat one; a run
/// that descends is an error. The order of `runs` does not matter. With
/// [`RunPriorities::RunWide`] a sample's position in its run is part of its
/// dedup key, so a run has to be what the segment fetcher emits: every run of
/// the series in an L0 object concatenated into one, and each run of a
/// compacted object on its own. A caller that drops samples from a run first,
/// for a pending erasure, gives the survivors' original positions in a
/// [`RunPriorities::PerSample`] column.
///
/// **Priorities.** They decide which duplicate a query serves, and a wrong
/// source gives a wrong winner that nothing here can detect. The source is
/// chosen per run, not per object or series:
/// `SeriesEntryV4::per_sample_provenance` has one element per run of the
/// series, or none at all, and some can be `None` beside others that are not.
///
/// - The run's element is a column, as for a run the compactor merged from two
///   or more: that column, as [`RunPriorities::PerSample`]. Run-wide values
///   would replace every sample's own key.
/// - A run of a compacted object without one: that run's `RunEntry`. Not the
///   compaction record's values, which are the time of the compaction.
/// - An L0 object, whose runs of the series are one run here: the commit
///   record's `(created_unix_ns, writer_epoch, writer_seq)`, which the catalog
///   entry carries. Not the object's own `RunEntry`: its `created_unix_ns` is
///   the greatest ingest timestamp of the flush, a different clock. No
///   production writer emits a column in an L0 object; the segment fetcher
///   reads one, concatenated, only when every run of the series has it.
///
/// **Duplicates.** A timestamp held by several sources, or repeated in one
/// run, yields one sample: the one with the greatest `(created_unix_ns,
/// writer_epoch, writer_seq, in_page_index)`, and on a full tie the one with
/// the greatest value bits ([`ravel_segment::merge::serves_over`]; for
/// histograms [`ravel_segment::merge::histogram_sort_key`]).
///
/// **Staleness markers.** A marker is a float sample with a reserved bit
/// pattern and is ranked like any other. One that wins its timestamp is in
/// [`MergedSeries::samples`], where the sample it superseded is not; one that
/// loses is absent. The caller drops the winners, after this merge.
///
/// **Value kinds.** A series may hold float runs and histogram runs
/// (ADR-0716). Each kind is merged on its own, with no coercion and no
/// duplicate resolution between them, so both results can hold one timestamp.
/// A delta kind on any run is [`SeriesMergeError::DeltaKind`], also when the
/// other runs are cumulative.
///
/// **Memory.** The runs are held until their kind is merged, beside the merged
/// samples and one heap entry and cursor per run; histograms are held in the
/// storage form and then converted. No memory budget is charged here: the
/// caller charges the runs and the result.
///
/// Samples derived from log records (ADR-1103) may repeat a timestamp and each
/// of them counts. This contract does not cover them.
pub fn merge_series(runs: Vec<SourceRun>) -> Result<MergedSeries, SeriesMergeError> {
    if let Some(run) = runs.iter().find(|run| run.kind.is_delta()) {
        return Err(SeriesMergeError::DeltaKind { kind: run.kind });
    }
    let mut scalar = Vec::new();
    let mut histogram = Vec::new();
    for run in runs {
        let SourceRun {
            kind,
            timestamps,
            values,
            priorities,
        } = run;
        if values.len() != timestamps.len() {
            return Err(SeriesMergeError::ValueCountMismatch {
                values: values.len(),
                timestamps: timestamps.len(),
            });
        }
        match (kind.is_histogram(), values) {
            (false, RunValues::Scalar(values)) => scalar.push(SeriesRun {
                timestamps,
                values,
                priorities,
                temporality: Temporality::Cumulative,
            }),
            (true, RunValues::Histogram(values)) => histogram.push(HistogramSeriesRun {
                timestamps,
                values,
                priorities,
                temporality: Temporality::Cumulative,
            }),
            _ => return Err(SeriesMergeError::KindValuesMismatch { kind }),
        }
    }

    let mut unlimited = YieldBudget {
        yielded: 0,
        max: usize::MAX,
    };
    let mut samples = Vec::new();
    merge_series_runs(&scalar, &mut unlimited, &mut samples)?;
    drop(scalar);
    let mut merged = Vec::new();
    merge_histogram_series_runs(&histogram, &mut unlimited, &mut merged)?;
    drop(histogram);
    let histograms = merged
        .into_iter()
        .map(|s| HistogramSample {
            ts_ns: s.ts_ns,
            value: histogram_value_to_float(&s.value),
        })
        .collect();
    Ok(MergedSeries {
        samples,
        histograms,
    })
}

/// Converts one storage-model [`HistogramValue`] to the
/// evaluator's float working model [`FloatHistogram`]. Integer counts
/// are widened to `f64` exactly as Prometheus converts an integer histogram to
/// its `FloatHistogram` before evaluation ([`HistogramSample`]'s
/// doc); span layouts and float fields carry over verbatim. A sample with no
/// stored `sum` maps to `NaN` (the honest "sum unknown" float value); every
/// native histogram Ravel ingests today carries a sum, so this is the
/// unreachable-in-practice edge, not the norm.
pub fn histogram_value_to_float(v: &HistogramValue) -> FloatHistogram {
    let spans = |src: &[HistogramSpan]| -> Vec<Span> {
        src.iter()
            .map(|s| Span {
                offset: s.offset,
                length: s.length,
            })
            .collect()
    };

    let (zero_count, count, positive_buckets, negative_buckets) = match &v.counts {
        HistogramCounts::Int {
            zero_count,
            count,
            positive,
            negative,
        } => (
            *zero_count as f64,
            *count as f64,
            positive.iter().map(|&c| c as f64).collect(),
            negative.iter().map(|&c| c as f64).collect(),
        ),
        HistogramCounts::Float {
            zero_count,
            count,
            positive,
            negative,
        } => (*zero_count, *count, positive.clone(), negative.clone()),
    };

    FloatHistogram {
        counter_reset_hint: reset_hint_to_float(v.reset_hint),
        scale: v.scale,
        zero_threshold: v.zero_threshold,
        zero_count,
        count,
        sum: v.sum.unwrap_or(f64::NAN),
        positive_spans: spans(&v.positive_spans),
        negative_spans: spans(&v.negative_spans),
        positive_buckets,
        negative_buckets,
        custom_values: v.custom_values.clone().unwrap_or_default(),
    }
}

/// Maps [`ravel_segment::ResetHint`] to the evaluator's own
/// [`crate::ResetHint`] (identical four states, distinct types across
/// the crate boundary).
fn reset_hint_to_float(hint: ravel_segment::ResetHint) -> crate::ResetHint {
    use crate::ResetHint as F;
    use ravel_segment::ResetHint as S;
    match hint {
        S::Unknown => F::Unknown,
        S::Yes => F::Yes,
        S::No => F::No,
        S::Gauge => F::Gauge,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::eval::STALE_NAN_BITS;
    use crate::hour_stats::{HourRow, hour_row};

    fn scalar(kind: ValueKind, created: i64, samples: &[(i64, u64)]) -> SourceRun {
        SourceRun {
            kind,
            timestamps: samples.iter().map(|s| s.0).collect(),
            values: RunValues::Scalar(samples.iter().map(|s| f64::from_bits(s.1)).collect()),
            priorities: RunPriorities::RunWide((created, 1, 1)),
        }
    }

    fn histogram(kind: ValueKind, ts_ns: i64) -> SourceRun {
        SourceRun {
            kind,
            timestamps: vec![ts_ns],
            values: RunValues::Histogram(vec![HistogramValue {
                scale: 0,
                zero_threshold: 0.0,
                sum: Some(1.0),
                custom_values: None,
                positive_spans: vec![HistogramSpan {
                    offset: 0,
                    length: 1,
                }],
                negative_spans: Vec::new(),
                counts: HistogramCounts::Int {
                    zero_count: 0,
                    count: 1,
                    positive: vec![1],
                    negative: Vec::new(),
                },
                reset_hint: ravel_segment::ResetHint::Unknown,
            }]),
            priorities: RunPriorities::RunWide((1, 1, 1)),
        }
    }

    fn bits(merged: &MergedSeries) -> Vec<(i64, u64)> {
        merged
            .samples
            .iter()
            .map(|s| (s.ts_ns, s.value.to_bits()))
            .collect()
    }

    /// A delta run is refused alone, beside a cumulative run of its storage
    /// shape, and wherever it stands in the input.
    #[test]
    fn the_shared_merge_refuses_a_delta_series() {
        let one = 1.0f64.to_bits();
        let delta = scalar(ValueKind::DeltaScalar, 1, &[(1, one)]);
        let cumulative = scalar(ValueKind::Scalar, 2, &[(1, one)]);
        let refused = SeriesMergeError::DeltaKind {
            kind: ValueKind::DeltaScalar,
        };
        for runs in [
            vec![delta.clone()],
            vec![cumulative.clone(), delta.clone()],
            vec![delta, cumulative],
        ] {
            assert_eq!(merge_series(runs).expect_err("delta"), refused);
        }

        let delta = histogram(ValueKind::DeltaHistogram, 1);
        let refused = SeriesMergeError::DeltaKind {
            kind: ValueKind::DeltaHistogram,
        };
        for runs in [
            vec![delta.clone()],
            vec![histogram(ValueKind::Histogram, 1), delta],
        ] {
            assert_eq!(merge_series(runs).expect_err("delta"), refused);
        }
    }

    #[test]
    fn a_marker_that_wins_is_kept_and_one_that_loses_is_absent() {
        let older = scalar(
            ValueKind::Scalar,
            1,
            &[(1, (-2.5f64).to_bits()), (2, STALE_NAN_BITS)],
        );
        let newer = scalar(
            ValueKind::Scalar,
            2,
            &[(1, STALE_NAN_BITS), (2, 5.0f64.to_bits())],
        );
        let merged = merge_series(vec![older, newer]).expect("merge");
        assert_eq!(bits(&merged), [(1, STALE_NAN_BITS), (2, 5.0f64.to_bits())]);
    }

    /// ADR-0716: the two kinds are merged side by side, and the result is an
    /// input `hour_row` accepts.
    #[test]
    fn a_series_of_both_kinds_keeps_a_shared_timestamp_in_each() {
        let merged = merge_series(vec![
            scalar(ValueKind::Scalar, 1, &[(1, 1.0f64.to_bits())]),
            histogram(ValueKind::Histogram, 1),
            histogram(ValueKind::Histogram, 1),
        ])
        .expect("merge");
        assert_eq!(merged.samples.len(), 1);
        assert_eq!(merged.histograms.len(), 1);
        assert_eq!(merged.histograms[0].value.positive_buckets, [1.0]);
        assert_eq!(
            hour_row(0, &merged.samples, &merged.histograms),
            Ok(Some(HourRow::Mixed))
        );
    }

    #[test]
    fn a_run_that_is_not_one_is_a_typed_error() {
        let mut mismatched = histogram(ValueKind::Histogram, 1);
        mismatched.kind = ValueKind::Scalar;
        assert_eq!(
            merge_series(vec![mismatched]).expect_err("kind"),
            SeriesMergeError::KindValuesMismatch {
                kind: ValueKind::Scalar
            }
        );

        let mut short = scalar(ValueKind::Scalar, 1, &[(1, 0), (2, 0)]);
        short.values = RunValues::Scalar(vec![1.0]);
        assert_eq!(
            merge_series(vec![short]).expect_err("values"),
            SeriesMergeError::ValueCountMismatch {
                values: 1,
                timestamps: 2
            }
        );

        let descending = scalar(ValueKind::Scalar, 1, &[(2, 0), (1, 0)]);
        assert_eq!(
            merge_series(vec![descending]).expect_err("order"),
            SeriesMergeError::Runs(RunMergeError::NonMonotonicSamples { prev: 2, next: 1 })
        );
    }
}
