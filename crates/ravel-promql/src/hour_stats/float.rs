//! Hour rows of a float series and their combination.

use std::borrow::Cow;

use ravel_types::Sample;

use super::verdict::{FloatRow, RollupVerdict};
use super::{CombineRefusal, check_segments};
use crate::eval::STALE_NAN_BITS;
use crate::functions::RangeWindow;
use crate::functions::rate::{ns_diff_to_seconds, ns_to_seconds, range_seconds};

/// The statistics of one float series over one hour segment, markers excluded.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FloatHourRow {
    pub sample_count: u64,
    /// The evaluator's `min_over_time` fold over the hour, not a minimum under
    /// `f64::total_cmp`.
    pub min: f64,
    /// The evaluator's `max_over_time` fold over the hour.
    pub max: f64,
    pub first: Sample,
    pub last: Sample,
    /// The sample before `last`, when the hour holds two or more.
    pub second_last: Option<Sample>,
    /// Adjacent pairs `a, b` inside the hour with `b < a`.
    pub resets: u64,
    /// Adjacent pairs inside the hour with `b != a`, two NaNs being equal.
    pub changes: u64,
    /// The `a` of every in-hour reset pair, summed in time order. Read only
    /// when `resets` is 1; `0.0` when there is none.
    pub reset_correction: f64,
}

/// One stretch of a window: a whole hour's row, or raw samples.
#[derive(Debug, Clone, Copy)]
pub enum FloatSegment<'a> {
    Row(&'a FloatHourRow),
    /// The merged samples of an hour, or of the part of one inside the window.
    /// Staleness markers are dropped by the combination.
    Raw(&'a [Sample]),
}

fn live(samples: &[Sample]) -> impl Iterator<Item = Sample> + '_ {
    samples
        .iter()
        .copied()
        .filter(|s| s.value.to_bits() != STALE_NAN_BITS)
}

fn is_reset(a: f64, b: f64) -> bool {
    b < a
}

fn is_change(a: f64, b: f64) -> bool {
    b != a && !(a.is_nan() && b.is_nan())
}

fn fold_min(acc: f64, v: f64) -> f64 {
    if v < acc || acc.is_nan() { v } else { acc }
}

fn fold_max(acc: f64, v: f64) -> f64 {
    if v > acc || acc.is_nan() { v } else { acc }
}

impl FloatHourRow {
    /// `None` when `samples` holds nothing but staleness markers.
    pub(super) fn summarise(samples: &[Sample]) -> Option<FloatHourRow> {
        let mut samples = live(samples);
        let first = samples.next()?;
        let mut row = FloatHourRow {
            sample_count: 1,
            min: first.value,
            max: first.value,
            first,
            last: first,
            second_last: None,
            resets: 0,
            changes: 0,
            reset_correction: 0.0,
        };
        for s in samples {
            let (a, b) = (row.last.value, s.value);
            row.sample_count += 1;
            row.min = fold_min(row.min, b);
            row.max = fold_max(row.max, b);
            if is_reset(a, b) {
                row.reset_correction = if row.resets == 0 {
                    a
                } else {
                    row.reset_correction + a
                };
                row.resets += 1;
            }
            if is_change(a, b) {
                row.changes += 1;
            }
            row.second_last = Some(row.last);
            row.last = s;
        }
        Some(row)
    }
}

/// A non-empty segment: its statistics, and its samples when it was read raw.
struct Part<'a> {
    row: Cow<'a, FloatHourRow>,
    raw: Option<&'a [Sample]>,
}

fn parts<'a>(
    segments: &[FloatSegment<'a>],
    window: RangeWindow,
) -> Result<Vec<Part<'a>>, CombineRefusal> {
    let mut parts = Vec::with_capacity(segments.len());
    for segment in segments {
        match *segment {
            FloatSegment::Row(row) => parts.push(Part {
                row: Cow::Borrowed(row),
                raw: None,
            }),
            FloatSegment::Raw(samples) => {
                if !samples.is_sorted_by_key(|s| s.ts_ns) {
                    return Err(CombineRefusal::NotAscending);
                }
                if let Some(row) = FloatHourRow::summarise(samples) {
                    parts.push(Part {
                        row: Cow::Owned(row),
                        raw: Some(samples),
                    });
                }
            }
        }
    }
    check_segments(
        parts.iter().map(|p| (p.row.first.ts_ns, p.row.last.ts_ns)),
        window,
    )?;
    Ok(parts)
}

/// The value `row`'s function returns for one float series over `window`, from
/// the window's segments in time order.
///
/// `Ok(None)` is the evaluator's "no element". For
/// [`FloatRow::AbsentOverTime`] the answer is about the given series alone; the
/// function's own answer is about every series the selector matches, so a
/// caller combines it over all of them.
pub fn combine_float(
    row: FloatRow,
    segments: &[FloatSegment<'_>],
    window: RangeWindow,
) -> Result<Option<f64>, CombineRefusal> {
    if row.verdict() == RollupVerdict::RawOnly {
        return Err(CombineRefusal::RawOnly);
    }
    let parts = parts(segments, window)?;
    if row.verdict() == RollupVerdict::ServedUnderCondition
        && parts.iter().any(|p| p.raw.is_none() && p.row.resets > 1)
    {
        return Err(CombineRefusal::ConditionFailed);
    }
    let (Some(head), Some(tail)) = (parts.first(), parts.last()) else {
        return Ok((row == FloatRow::AbsentOverTime).then_some(1.0));
    };
    Ok(match row {
        FloatRow::CountOverTime => Some(sample_count(&parts) as f64),
        FloatRow::MinOverTime => Some(
            parts
                .iter()
                .fold(head.row.min, |acc, p| fold_min(acc, p.row.min)),
        ),
        FloatRow::MaxOverTime => Some(
            parts
                .iter()
                .fold(head.row.max, |acc, p| fold_max(acc, p.row.max)),
        ),
        FloatRow::LastOverTime => Some(tail.row.last.value),
        FloatRow::PresentOverTime => Some(1.0),
        FloatRow::AbsentOverTime => None,
        FloatRow::Resets => Some(count_pairs(&parts, |r| r.resets, is_reset)),
        FloatRow::Changes => Some(count_pairs(&parts, |r| r.changes, is_change)),
        FloatRow::Irate => instant_value(&parts, true),
        FloatRow::Idelta => instant_value(&parts, false),
        FloatRow::Delta => extrapolated_rate(&parts, window, false, false),
        FloatRow::Increase => extrapolated_rate(&parts, window, true, false),
        FloatRow::Rate => extrapolated_rate(&parts, window, true, true),
        FloatRow::SumOverTime
        | FloatRow::AvgOverTime
        | FloatRow::StdvarOverTime
        | FloatRow::StddevOverTime
        | FloatRow::QuantileOverTime
        | FloatRow::PredictLinear
        | FloatRow::Deriv => return Err(CombineRefusal::RawOnly),
    })
}

fn sample_count(parts: &[Part<'_>]) -> u64 {
    parts.iter().map(|p| p.row.sample_count).sum()
}

/// The in-segment pair counts plus the pair across each segment boundary.
fn count_pairs(
    parts: &[Part<'_>],
    inside: fn(&FloatHourRow) -> u64,
    counts: fn(f64, f64) -> bool,
) -> f64 {
    let inside: u64 = parts.iter().map(|p| inside(&p.row)).sum();
    let across = parts
        .windows(2)
        .filter(|pair| counts(pair[0].row.last.value, pair[1].row.first.value))
        .count() as u64;
    (inside + across) as f64
}

/// `functions::rate::instant_value` over the window's last two samples.
fn instant_value(parts: &[Part<'_>], is_rate: bool) -> Option<f64> {
    let (tail, before) = parts.split_last()?;
    let last = tail.row.last;
    let previous = match tail.row.second_last {
        Some(previous) => previous,
        None => before.last()?.row.last,
    };
    let interval_ns = last.ts_ns - previous.ts_ns;
    if interval_ns == 0 {
        return None;
    }
    let mut result = if is_rate && is_reset(previous.value, last.value) {
        last.value
    } else {
        last.value - previous.value
    };
    if is_rate {
        result /= ns_to_seconds(interval_ns);
    }
    Some(result)
}

/// `functions::rate::extrapolated_rate` from the window's first and last
/// sample, its sample count and its reset corrections. The corrections are
/// added one at a time in time order, because another grouping rounds
/// differently.
fn extrapolated_rate(
    parts: &[Part<'_>],
    window: RangeWindow,
    is_counter: bool,
    is_rate: bool,
) -> Option<f64> {
    let first = parts.first()?.row.first;
    let last = parts.last()?.row.last;
    let samples = sample_count(parts);
    if samples < 2 {
        return None;
    }
    let sampled_interval = ns_diff_to_seconds(last.ts_ns, first.ts_ns);
    if sampled_interval == 0.0 {
        return None;
    }

    let mut result = last.value - first.value;
    if is_counter {
        // The evaluator compares the window's first sample with 0.0.
        let mut previous = 0.0_f64;
        for part in parts {
            if let Some(raw) = part.raw {
                for s in live(raw) {
                    if is_reset(previous, s.value) {
                        result += previous;
                    }
                    previous = s.value;
                }
            } else {
                if is_reset(previous, part.row.first.value) {
                    result += previous;
                }
                if part.row.resets > 0 {
                    result += part.row.reset_correction;
                }
                previous = part.row.last.value;
            }
        }
    }

    let mut duration_to_start = ns_diff_to_seconds(first.ts_ns, window.start_ns);
    let mut duration_to_end = ns_diff_to_seconds(window.end_ns, last.ts_ns);
    let average_interval = sampled_interval / (samples - 1) as f64;
    let threshold = average_interval * 1.1;
    if duration_to_start >= threshold {
        duration_to_start = average_interval / 2.0;
    }
    if is_counter && result > 0.0 && first.value >= 0.0 {
        let duration_to_zero = sampled_interval * (first.value / result);
        if duration_to_zero < duration_to_start {
            duration_to_start = duration_to_zero;
        }
    }
    if duration_to_end >= threshold {
        duration_to_end = average_interval / 2.0;
    }
    let mut factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    if is_rate {
        factor /= range_seconds(window.range_ns);
    }
    result *= factor;
    Some(result)
}
