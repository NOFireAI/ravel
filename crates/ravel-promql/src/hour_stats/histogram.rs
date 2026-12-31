//! Hour rows of a native-histogram series and their combination.

use std::borrow::Cow;

use super::verdict::{HistogramForm, RollupVerdict, SERVED_QUANTILE};
use super::{CombineRefusal, CombinedValue, check_segments};
use crate::functions::RangeWindow;
use crate::functions::rate::{ns_diff_to_seconds, ns_to_seconds};
use crate::histogram::{FloatHistogram, ResetHint, histogram_quantile};
use crate::source::HistogramSample;

/// The bucket schemas a run of histograms uses. Two histograms subtract only
/// within one family.
#[derive(Debug, Clone, PartialEq)]
pub enum SchemaFamily {
    Exponential,
    /// Custom buckets, every histogram with these bounds by bit pattern.
    Custom(Vec<f64>),
    /// More than one of the above.
    Mixed,
}

impl SchemaFamily {
    pub fn of(h: &FloatHistogram) -> SchemaFamily {
        if h.uses_custom_buckets() {
            SchemaFamily::Custom(h.custom_values.clone())
        } else {
            SchemaFamily::Exponential
        }
    }

    /// Whether both are the same single family, bounds compared by bit
    /// pattern. A mixed run matches nothing.
    pub fn matches(&self, other: &SchemaFamily) -> bool {
        match (self, other) {
            (SchemaFamily::Exponential, SchemaFamily::Exponential) => true,
            (SchemaFamily::Custom(a), SchemaFamily::Custom(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.to_bits() == y.to_bits())
            }
            _ => false,
        }
    }
}

/// The statistics of one native-histogram series over one hour segment.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramHourRow {
    pub sample_count: u64,
    pub family: SchemaFamily,
    /// The coarsest scale of the hour.
    pub min_scale: i32,
    pub first: HistogramSample,
    pub last: HistogramSample,
    /// The sample before `last`, when the hour holds two or more.
    pub second_last: Option<HistogramSample>,
    /// Adjacent pairs inside the hour that [`FloatHistogram::detect_reset`]
    /// calls a reset.
    pub resets: u64,
    /// Adjacent pairs inside the hour that are not [`FloatHistogram::equals`].
    pub changes: u64,
    /// The earlier histogram of every in-hour reset pair, summed in time
    /// order. Read only when `resets` is 1. `None` without a reset, and for a
    /// [`SchemaFamily::Mixed`] hour, whose histograms do not add up.
    pub reset_correction: Option<FloatHistogram>,
}

/// One stretch of a window: a whole hour's row, or raw samples.
#[derive(Debug, Clone, Copy)]
pub enum HistogramSegment<'a> {
    Row(&'a HistogramHourRow),
    /// The merged samples of an hour, or of the part of one inside the window.
    Raw(&'a [HistogramSample]),
}

/// `a + b` at the coarser of the two scales, or `None` across schema families.
fn add(a: &FloatHistogram, b: &FloatHistogram) -> Option<FloatHistogram> {
    let scale = a.scale.min(b.scale);
    let mut sum = a.copy_to_scale(scale).ok()?;
    sum.add_assign(&b.copy_to_scale(scale).ok()?);
    Some(sum)
}

impl HistogramHourRow {
    /// `None` for an empty slice.
    pub(super) fn summarise(samples: &[HistogramSample]) -> Option<HistogramHourRow> {
        let (first, last) = (samples.first()?, samples.last()?);
        let mut family = SchemaFamily::of(&first.value);
        let mut min_scale = first.value.scale;
        let mut resets = 0;
        let mut changes = 0;
        let mut correction: Option<FloatHistogram> = None;
        for pair in samples.windows(2) {
            let (a, b) = (&pair[0].value, &pair[1].value);
            min_scale = min_scale.min(b.scale);
            if !family.matches(&SchemaFamily::of(b)) {
                family = SchemaFamily::Mixed;
            }
            if !b.equals(a) {
                changes += 1;
            }
            if b.detect_reset(a) {
                resets += 1;
                correction = match correction {
                    None => Some(a.clone()),
                    Some(sum) => add(&sum, a),
                };
            }
        }
        if family == SchemaFamily::Mixed {
            correction = None;
        }
        Some(HistogramHourRow {
            sample_count: samples.len() as u64,
            family,
            min_scale,
            first: first.clone(),
            last: last.clone(),
            second_last: samples
                .len()
                .checked_sub(2)
                .and_then(|i| samples.get(i))
                .cloned(),
            resets,
            changes,
            reset_correction: correction,
        })
    }
}

/// A non-empty segment: its statistics, and its samples when it was read raw.
struct Part<'a> {
    row: Cow<'a, HistogramHourRow>,
    raw: Option<&'a [HistogramSample]>,
}

fn parts<'a>(
    segments: &[HistogramSegment<'a>],
    window: RangeWindow,
) -> Result<Vec<Part<'a>>, CombineRefusal> {
    let mut parts = Vec::with_capacity(segments.len());
    for segment in segments {
        match *segment {
            HistogramSegment::Row(row) => parts.push(Part {
                row: Cow::Borrowed(row),
                raw: None,
            }),
            HistogramSegment::Raw(samples) => {
                if !samples.is_sorted_by_key(|s| s.ts_ns) {
                    return Err(CombineRefusal::NotAscending);
                }
                if let Some(row) = HistogramHourRow::summarise(samples) {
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

/// The value `form` returns for one native-histogram series over `window`,
/// from the window's segments in time order.
///
/// `Ok(None)` is the evaluator's "no element", which a window that mixes
/// schema families gives for `delta` and the three rate forms.
/// [`HistogramForm::AbsentOverTime`] answers for the given series alone, as in
/// [`super::combine_float`].
pub fn combine_histogram(
    form: HistogramForm,
    segments: &[HistogramSegment<'_>],
    window: RangeWindow,
) -> Result<Option<CombinedValue>, CombineRefusal> {
    if form.verdict() == RollupVerdict::RawOnly {
        return Err(CombineRefusal::RawOnly);
    }
    let parts = parts(segments, window)?;
    if form.verdict() == RollupVerdict::ServedUnderCondition
        && parts.iter().any(|p| p.raw.is_none() && p.row.resets > 1)
    {
        return Err(CombineRefusal::ConditionFailed);
    }
    let Some(tail) = parts.last() else {
        return Ok((form == HistogramForm::AbsentOverTime).then_some(CombinedValue::Float(1.0)));
    };
    let float = |v: f64| Some(CombinedValue::Float(v));
    let rate = |is_rate| extrapolated_rate(&parts, window, true, is_rate);
    Ok(match form {
        HistogramForm::CountOfIncrease => rate(false).and_then(|h| float(h.observation_count())),
        HistogramForm::SumOfRate => rate(true).and_then(|h| float(h.observation_sum())),
        HistogramForm::Quantile90OfRate => {
            rate(true).and_then(|h| float(histogram_quantile(SERVED_QUANTILE, &h)))
        }
        HistogramForm::Delta => {
            extrapolated_rate(&parts, window, false, false).map(CombinedValue::Histogram)
        }
        HistogramForm::Irate => instant_value(&parts, true).map(CombinedValue::Histogram),
        HistogramForm::Idelta => instant_value(&parts, false).map(CombinedValue::Histogram),
        HistogramForm::Resets => float(count_pairs(&parts, |r| r.resets, |a, b| b.detect_reset(a))),
        HistogramForm::Changes => float(count_pairs(&parts, |r| r.changes, |a, b| !b.equals(a))),
        HistogramForm::CountOverTime => float(sample_count(&parts) as f64),
        HistogramForm::PresentOverTime => float(1.0),
        HistogramForm::AbsentOverTime => None,
        HistogramForm::LastOverTime => Some(CombinedValue::Histogram(tail.row.last.value.clone())),
        HistogramForm::MinOverTime
        | HistogramForm::MaxOverTime
        | HistogramForm::StddevOverTime
        | HistogramForm::StdvarOverTime
        | HistogramForm::QuantileOverTime
        | HistogramForm::PredictLinear
        | HistogramForm::Deriv => None,
        HistogramForm::SumOverTime | HistogramForm::AvgOverTime => {
            return Err(CombineRefusal::RawOnly);
        }
    })
}

fn sample_count(parts: &[Part<'_>]) -> u64 {
    parts.iter().map(|p| p.row.sample_count).sum()
}

/// The in-segment pair counts plus the pair across each segment boundary.
fn count_pairs(
    parts: &[Part<'_>],
    inside: fn(&HistogramHourRow) -> u64,
    counts: fn(&FloatHistogram, &FloatHistogram) -> bool,
) -> f64 {
    let inside: u64 = parts.iter().map(|p| inside(&p.row)).sum();
    let across = parts
        .windows(2)
        .filter(|pair| counts(&pair[0].row.last.value, &pair[1].row.first.value))
        .count() as u64;
    (inside + across) as f64
}

/// The last two histograms of a window's segments, the earlier one first.
pub(crate) fn last_two<'a>(
    segments: &[HistogramSegment<'a>],
) -> Option<(&'a HistogramSample, &'a HistogramSample)> {
    let mut newest_first = segments.iter().rev().flat_map(|segment| match *segment {
        HistogramSegment::Row(row) => [Some(&row.last), row.second_last.as_ref()],
        HistogramSegment::Raw(samples) => {
            let mut newest = samples.iter().rev();
            [newest.next(), newest.next()]
        }
    });
    let last = newest_first.by_ref().flatten().next()?;
    let previous = newest_first.flatten().next()?;
    Some((previous, last))
}

/// `functions::rate::instant_value_hist` over the window's last two samples.
fn instant_value(parts: &[Part<'_>], is_rate: bool) -> Option<FloatHistogram> {
    let (tail, before) = parts.split_last()?;
    let last = &tail.row.last;
    let previous = match &tail.row.second_last {
        Some(previous) => previous,
        None => &before.last()?.row.last,
    };
    let interval_ns = last.ts_ns - previous.ts_ns;
    if interval_ns == 0 {
        return None;
    }
    let (previous, last) = (&previous.value, &last.value);
    let mixed = previous.uses_custom_buckets() != last.uses_custom_buckets();
    if mixed && !is_rate {
        return None;
    }
    if !mixed && last.uses_custom_buckets() && !last.custom_bounds_match(previous) {
        return None;
    }
    let mut result = last.clone();
    if !(is_rate && (mixed || last.detect_reset(previous))) {
        let scale = previous.scale.min(last.scale);
        result = result.copy_to_scale(scale).ok()?;
        result.sub_assign(&previous.copy_to_scale(scale).ok()?);
    }
    result.counter_reset_hint = ResetHint::Gauge;
    if is_rate {
        result.div(ns_to_seconds(interval_ns));
    }
    Some(result)
}

/// `histogram::histogram_rate` and the extrapolation of
/// `functions::rate::histogram_extrapolated_rate`. As in the float
/// combination, the corrections are added one at a time in time order.
fn extrapolated_rate(
    parts: &[Part<'_>],
    window: RangeWindow,
    is_counter: bool,
    is_rate: bool,
) -> Option<FloatHistogram> {
    let head = parts.first()?;
    let (first, last) = (&head.row.first, &parts.last()?.row.last);
    let samples = sample_count(parts);
    let sampled_interval = ns_diff_to_seconds(last.ts_ns, first.ts_ns);
    if samples < 2 || sampled_interval == 0.0 {
        return None;
    }
    // A mixed hour matches no family, itself included.
    if !parts.iter().all(|p| p.row.family.matches(&head.row.family)) {
        return None;
    }
    let scale = parts.iter().map(|p| p.row.min_scale).min()?;

    let mut result = last.value.copy_to_scale(scale).ok()?;
    result.sub_assign(&first.value.copy_to_scale(scale).ok()?);
    if is_counter {
        let mut previous: Option<&FloatHistogram> = None;
        for part in parts {
            let row = &part.row;
            if let Some(a) = previous.filter(|a| row.first.value.detect_reset(a)) {
                result.add_assign(&a.copy_to_scale(scale).ok()?);
            }
            if let Some(raw) = part.raw {
                for pair in raw.windows(2) {
                    if pair[1].value.detect_reset(&pair[0].value) {
                        result.add_assign(&pair[0].value.copy_to_scale(scale).ok()?);
                    }
                }
            } else if let Some(correction) = &row.reset_correction {
                result.add_assign(&correction.copy_to_scale(scale).ok()?);
            }
            previous = Some(&row.last.value);
        }
    }
    result.counter_reset_hint = ResetHint::Gauge;

    let duration_to_start = ns_diff_to_seconds(first.ts_ns, window.start_ns);
    let duration_to_end = ns_diff_to_seconds(window.end_ns, last.ts_ns);
    let average_interval = sampled_interval / (samples - 1) as f64;
    let threshold = average_interval * 1.1;
    let mut extrapolate_to = sampled_interval;
    for gap in [duration_to_start, duration_to_end] {
        extrapolate_to += if gap < threshold {
            gap
        } else {
            average_interval / 2.0
        };
    }
    let mut factor = extrapolate_to / sampled_interval;
    if is_rate {
        factor /= ns_to_seconds(window.range_ns);
    }
    result.mul(factor);
    Some(result)
}
