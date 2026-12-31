//! Per-hour sufficient statistics of the exact acceleration matrix and their
//! combination (ADR-0118 decisions (a) and (b)).
//!
//! The matrix, "Exact acceleration matrix" in `docs/query-engine.md`, is
//! normative for which function may be answered this way.
//! `tests/exact_hour_statistics.rs` compares every combination here with
//! [`crate::Evaluator::instant`] by bit pattern.
//!
//! [`hour_row`] summarises one series' samples of one hour segment.
//! [`combine_float`] and [`combine_histogram`] rebuild a window's value from
//! the rows of its whole hours and the raw samples of its other hours. A raw
//! hour contributes its reset corrections one at a time in time order, the
//! order the evaluator adds them in, so it may hold any number of resets. A row
//! holds only their sum, so the rows under the matrix's condition refuse a row
//! with two or more.

mod answer;
mod float;
mod histogram;
mod verdict;

use ravel_types::Sample;

use crate::histogram::FloatHistogram;
use crate::source::HistogramSample;

pub use answer::{
    Hour, HourAnswer, HourData, HourFault, HourRequest, HourSeries, HourSource, touched_hours,
    whole_hours,
};
pub(crate) use answer::{check_hours, window_segments};
pub use float::{FloatHourRow, FloatSegment, combine_float};
pub(crate) use histogram::last_two;
pub use histogram::{HistogramHourRow, HistogramSegment, SchemaFamily, combine_histogram};
pub use verdict::{FloatRow, HISTOGRAM_FORMS, HistogramForm, RollupVerdict, float_verdict};
pub(crate) use verdict::{SERVED_QUANTILE, ServedCall, is_matrix_selector};

/// One hour in nanoseconds.
pub const HOUR_NS: i64 = 3_600_000_000_000;

/// The `k` of the hour segment `(kH, (k+1)H]` that holds `ts_ns`.
pub fn hour_of(ts_ns: i64) -> i64 {
    let quotient = ts_ns.div_euclid(HOUR_NS);
    if ts_ns.rem_euclid(HOUR_NS) == 0 {
        quotient - 1
    } else {
        quotient
    }
}

/// One series' statistics for one hour segment.
#[derive(Debug, Clone, PartialEq)]
pub enum HourRow {
    Float(FloatHourRow),
    Histogram(Box<HistogramHourRow>),
    /// The series holds float and histogram samples in this hour. It carries
    /// no statistic, and the hour is read raw.
    Mixed,
}

/// The samples given to [`hour_row`] are not one hour of a merged series.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HourRowError {
    #[error("sample at {ts_ns} ns is outside hour segment {hour}")]
    OutsideHour { ts_ns: i64, hour: i64 },
    /// An equal timestamp means the cross-source duplicates are still there.
    #[error("sample at {ts_ns} ns does not follow the one at {previous_ns} ns")]
    NotAscending { previous_ns: i64, ts_ns: i64 },
}

/// Why a combination returned no answer. These segments cannot answer the
/// window. In the evaluator a refusal fails the query ([`HourFault::Refused`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CombineRefusal {
    /// The matrix's verdict for the row is RAW ONLY.
    #[error("the row is read from raw samples only")]
    RawOnly,
    /// An hour row holds two or more resets, and the matrix row allows one.
    #[error("an hour row holds two or more resets")]
    ConditionFailed,
    /// The segments or their raw samples are not in time order.
    #[error("the segments are not in time order")]
    NotAscending,
    #[error("a segment holds a sample outside the window")]
    OutsideWindow,
}

/// Summarise one series' samples of the hour segment `(hour H, (hour+1) H]`,
/// or `None` when no sample is left after the staleness markers are dropped.
///
/// The samples are the merged stream: duplicates across sources are already
/// resolved, and the markers that won a timestamp are still present. They are
/// dropped here, so a marker cannot be dropped before it has beaten the sample
/// it supersedes. A marker is a float sample, so one beside histogram samples
/// does not make the hour [`HourRow::Mixed`].
pub fn hour_row(
    hour: i64,
    floats: &[Sample],
    histograms: &[HistogramSample],
) -> Result<Option<HourRow>, HourRowError> {
    check_hour(hour, floats.iter().map(|s| s.ts_ns))?;
    check_hour(hour, histograms.iter().map(|s| s.ts_ns))?;
    Ok(
        match (
            FloatHourRow::summarise(floats),
            HistogramHourRow::summarise(histograms),
        ) {
            (None, None) => None,
            (Some(row), None) => Some(HourRow::Float(row)),
            (None, Some(row)) => Some(HourRow::Histogram(Box::new(row))),
            (Some(_), Some(_)) => Some(HourRow::Mixed),
        },
    )
}

fn check_hour(hour: i64, timestamps: impl Iterator<Item = i64>) -> Result<(), HourRowError> {
    let mut previous: Option<i64> = None;
    for ts_ns in timestamps {
        if hour_of(ts_ns) != hour {
            return Err(HourRowError::OutsideHour { ts_ns, hour });
        }
        if let Some(previous_ns) = previous.filter(|&p| ts_ns <= p) {
            return Err(HourRowError::NotAscending { previous_ns, ts_ns });
        }
        previous = Some(ts_ns);
    }
    Ok(())
}

/// Checks that segments, given as their first and last timestamps, follow one
/// another inside the left-open window.
fn check_segments(
    bounds: impl Iterator<Item = (i64, i64)>,
    window: crate::RangeWindow,
) -> Result<(), CombineRefusal> {
    let mut previous: Option<i64> = None;
    for (first, last) in bounds {
        if first <= window.start_ns || last > window.end_ns {
            return Err(CombineRefusal::OutsideWindow);
        }
        if previous.is_some_and(|p| first <= p) {
            return Err(CombineRefusal::NotAscending);
        }
        previous = Some(last);
    }
    Ok(())
}

/// A combined value: the kind the function returns for the window.
#[derive(Debug, Clone, PartialEq)]
pub enum CombinedValue {
    Float(f64),
    Histogram(FloatHistogram),
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::RangeWindow;
    use crate::eval::STALE_NAN_BITS;
    use crate::histogram::{ResetHint, Span};

    fn s(ts_ns: i64, value: f64) -> Sample {
        Sample { ts_ns, value }
    }

    fn h(ts_ns: i64, count: f64) -> HistogramSample {
        HistogramSample {
            ts_ns,
            value: FloatHistogram {
                counter_reset_hint: ResetHint::Unknown,
                scale: 0,
                zero_threshold: 0.0,
                zero_count: 0.0,
                count,
                sum: count,
                positive_spans: vec![Span {
                    offset: 1,
                    length: 1,
                }],
                negative_spans: Vec::new(),
                positive_buckets: vec![count],
                negative_buckets: Vec::new(),
                custom_values: Vec::new(),
            },
        }
    }

    #[test]
    fn hour_segments_are_left_open() {
        assert_eq!(hour_of(1), 0);
        assert_eq!(hour_of(HOUR_NS), 0);
        assert_eq!(hour_of(HOUR_NS + 1), 1);
        assert_eq!(hour_of(0), -1);
        assert_eq!(hour_of(-HOUR_NS), -2);
        assert!(hour_of(i64::MIN) < hour_of(i64::MAX));
    }

    #[test]
    fn a_series_with_both_kinds_in_one_hour_is_mixed() {
        let row = hour_row(0, &[s(1, 1.0)], &[h(2, 1.0)]).expect("one hour");
        assert_eq!(row, Some(HourRow::Mixed));
        // A staleness marker is no float sample.
        let marker = s(1, f64::from_bits(STALE_NAN_BITS));
        let row = hour_row(0, &[marker], &[h(2, 1.0)]).expect("one hour");
        assert!(matches!(row, Some(HourRow::Histogram(_))));
        assert_eq!(hour_row(0, &[marker], &[]), Ok(None));
    }

    #[test]
    fn samples_outside_the_hour_or_not_deduplicated_are_refused() {
        assert_eq!(
            hour_row(0, &[s(HOUR_NS + 1, 1.0)], &[]),
            Err(HourRowError::OutsideHour {
                ts_ns: HOUR_NS + 1,
                hour: 0
            })
        );
        // The marker takes part in the check before it is dropped.
        let marker = s(5, f64::from_bits(STALE_NAN_BITS));
        assert_eq!(
            hour_row(0, &[marker, s(5, 1.0)], &[]),
            Err(HourRowError::NotAscending {
                previous_ns: 5,
                ts_ns: 5
            })
        );
        assert_eq!(
            hour_row(0, &[], &[h(7, 1.0), h(6, 1.0)]),
            Err(HourRowError::NotAscending {
                previous_ns: 7,
                ts_ns: 6
            })
        );
    }

    #[test]
    fn combinations_refuse_misplaced_segments_and_raw_only_rows() {
        let window = RangeWindow {
            start_ns: 0,
            end_ns: 100,
            range_ns: 100,
            eval_ts_ns: 100,
        };
        let float = |row, segments: &[&[Sample]]| {
            let segments: Vec<FloatSegment> =
                segments.iter().map(|raw| FloatSegment::Raw(raw)).collect();
            combine_float(row, &segments, window)
        };
        let histogram = |form, segments: &[&[HistogramSample]]| {
            let segments: Vec<HistogramSegment> = segments
                .iter()
                .map(|raw| HistogramSegment::Raw(raw))
                .collect();
            combine_histogram(form, &segments, window)
        };
        let count = FloatRow::CountOverTime;
        assert_eq!(float(count, &[&[s(1, 1.0)], &[s(2, 1.0)]]), Ok(Some(2.0)));
        assert_eq!(
            float(count, &[&[s(2, 1.0)], &[s(1, 1.0)]]),
            Err(CombineRefusal::NotAscending)
        );
        assert_eq!(
            float(count, &[&[s(2, 1.0), s(1, 1.0)]]),
            Err(CombineRefusal::NotAscending)
        );
        assert_eq!(
            float(count, &[&[s(0, 1.0)]]),
            Err(CombineRefusal::OutsideWindow)
        );
        assert_eq!(
            float(FloatRow::SumOverTime, &[&[s(1, 1.0)]]),
            Err(CombineRefusal::RawOnly)
        );
        let count = HistogramForm::CountOverTime;
        assert_eq!(
            histogram(count, &[&[h(1, 1.0)], &[h(2, 1.0)]]),
            Ok(Some(CombinedValue::Float(2.0)))
        );
        assert_eq!(
            histogram(count, &[&[h(2, 1.0)], &[h(1, 1.0)]]),
            Err(CombineRefusal::NotAscending)
        );
        assert_eq!(
            histogram(count, &[&[h(2, 1.0), h(1, 1.0)]]),
            Err(CombineRefusal::NotAscending)
        );
        assert_eq!(
            histogram(count, &[&[h(101, 1.0)]]),
            Err(CombineRefusal::OutsideWindow)
        );
        assert_eq!(
            histogram(HistogramForm::SumOverTime, &[&[h(1, 1.0)]]),
            Err(CombineRefusal::RawOnly)
        );
        assert_eq!(histogram(HistogramForm::Deriv, &[&[h(1, 1.0)]]), Ok(None));
    }
}
