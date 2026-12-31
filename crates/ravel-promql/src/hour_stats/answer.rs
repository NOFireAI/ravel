//! The seam through which a sample source answers a range function's windows
//! from hour segments instead of raw samples (ADR-0118 decision (b), rules 11
//! and 12).
//!
//! [`crate::SeriesSource::hour_source`] hands the evaluator an [`HourSource`],
//! or `None` to be read raw. The source finds the matched series and the hours
//! of each. The evaluator picks each window's segments out of those hours and
//! calls [`super::combine_float`] or [`super::combine_histogram`], so a source
//! needs no combination of its own.

use std::ops::Range;

use ravel_types::{LabelSet, Sample};

use super::{
    CombineRefusal, FloatHourRow, FloatRow, FloatSegment, HOUR_NS, HistogramForm, HistogramHourRow,
    HistogramSegment, hour_of,
};
use crate::functions::RangeWindow;
use crate::source::{HistogramSample, LabelMatcher, SourceError};

/// A source that can answer a range function from hour segments.
pub trait HourSource {
    /// The hours behind every series that matches `request`.
    ///
    /// * `Ok(None)`: no. The evaluator reads this call from raw samples through
    ///   [`crate::SeriesSource::query`] and
    ///   [`crate::SeriesSource::query_histograms`]. It does not ask again for
    ///   the inner call of the same form. The source says no only when those
    ///   two return every matching raw sample of the windows: the evaluator
    ///   cannot tell a sample that was not fetched from one that does not
    ///   exist.
    /// * `Ok(Some(answer))`: yes, and `answer` holds every matched series. An
    ///   answer without series says that nothing matched, which
    ///   `absent_over_time` reports as 1. An answer cannot say that a sample is
    ///   delta, so a source must not answer for a window that holds one.
    /// * `Err(_)`: the source could not tell. The query fails. The evaluator
    ///   does not read raw instead, because the raw samples may not have been
    ///   fetched.
    ///
    /// The evaluator asks once with every step's window for a call at the top
    /// level of a range query, parentheses and unary minus aside, and once per
    /// step for a call inside another expression. An instant query is one step.
    ///
    /// Each request stands alone, so a source may say yes at one step and no at
    /// the next. A source that fetches raw samples for the edge hours only
    /// cannot do that: it has to know before evaluation that it can answer
    /// every step of the statement, and otherwise have no hours at all.
    /// ADR-0118 has the engine send the whole statement raw in that case.
    ///
    /// The evaluator asks for the rows
    /// [`crate::plan_selectors_with_rows`] gives the selector, and only when
    /// that plan has a float row: `deriv(x[w])` has a histogram row alone and
    /// is read raw. A selector under a subquery is read raw too.
    fn hours(&self, request: &HourRequest<'_>) -> Result<Option<HourAnswer<'_>>, SourceError>;
}

/// One range function call, asked for all of its windows at once.
#[derive(Debug, Clone, Copy)]
pub struct HourRequest<'q> {
    /// The selector's matchers, as [`crate::SeriesSource::query`] gets them.
    pub matchers: &'q [LabelMatcher],
    /// The row that answers a float series: served, or served under condition.
    pub float_row: FloatRow,
    /// The form that answers a native-histogram series. With `None`, as for a
    /// bare `rate(x[w])`, a source that finds a histogram sample in a window
    /// has to say no.
    pub histogram_form: Option<HistogramForm>,
    /// The left-open windows, one per step and at least one. Neither bound
    /// decreases from one window to the next. The selector's `offset` and `@`
    /// are already applied: `start_ns` and `end_ns` are sample times. Under
    /// `@` all windows have the same bounds.
    pub windows: &'q [RangeWindow],
}

impl HourRequest<'_> {
    /// The `(start, end]` from the first window's start to the last one's end.
    pub fn span(&self) -> (i64, i64) {
        match (self.windows.first(), self.windows.last()) {
            (Some(first), Some(last)) => (first.start_ns, last.end_ns),
            _ => (0, 0),
        }
    }
}

/// Every series a request matches, borrowed from the source.
///
/// The two lists follow [`crate::SeriesSource::query`] and
/// [`crate::SeriesSource::query_histograms`]: each holds its series in the
/// order that call returns them, since an aggregation adds them up in that
/// order. A series with no sample in any window may be left out.
///
/// The evaluator accepts a label set that holds both kinds, in both lists, and
/// reduces each kind on its own as the raw path does. ADR-0118 decision (b)
/// step 7 is stricter: a source of stored rows does not answer for a series
/// that changes kind across a window.
#[derive(Debug, Clone, Default)]
pub struct HourAnswer<'a> {
    pub floats: Vec<HourSeries<'a, FloatHourRow, Sample>>,
    /// Empty when the request has no histogram form.
    pub histograms: Vec<HourSeries<'a, HistogramHourRow, HistogramSample>>,
}

/// One matched series and its hours.
#[derive(Debug, Clone)]
pub struct HourSeries<'a, R, S> {
    /// The full label set, `__name__` included. The evaluator drops the name
    /// where the function does.
    pub labels: &'a LabelSet,
    /// In time order, each hour once. Hours no window touches may be left out,
    /// and so may hours without a sample. An hour that was not read may not:
    /// the evaluator takes a missing hour for an empty one.
    pub hours: Vec<Hour<'a, R, S>>,
}

/// One hour segment `(hour H, (hour+1) H]` of one series.
#[derive(Debug, Clone)]
pub struct Hour<'a, R, S> {
    pub hour: i64,
    pub data: HourData<'a, R, S>,
}

/// What a source gives for one hour.
///
/// Raw samples are the merged samples of the hour inside the request's
/// [`HourRequest::span`], clipped to it, in time order. The evaluator clips
/// them again to each window that cuts the hour. Staleness markers may be
/// present: the combination drops them.
///
/// A row is what [`super::hour_row`] computes from the hour's merged samples,
/// the reset hints of its histograms included, which the warnings of `irate`
/// and `idelta` depend on. It answers the windows that hold the whole hour
/// ([`whole_hours`]), and needs raw samples beside it when another window cuts
/// the hour.
///
/// Two kinds of hour have no usable row and are given as [`HourData::Raw`]: a
/// [`super::HourRow::Mixed`] one, whose samples go to the list of their kind,
/// and, for a row served under condition, one that holds two or more resets.
#[derive(Debug, Clone)]
pub enum HourData<'a, R, S> {
    /// The row alone, for an hour no window cuts.
    Row(&'a R),
    Raw(&'a [S]),
    /// The row for the windows that hold the hour, the samples for those that
    /// cut it.
    RowAndRaw(&'a R, &'a [S]),
}

/// An answer that breaks the contract of [`HourSource`]. The query fails with
/// [`SourceError::Hours`]; no fault makes the evaluator read raw samples or
/// return a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HourFault {
    /// Segments the source should have given otherwise:
    /// [`CombineRefusal::ConditionFailed`] for a row with two or more resets
    /// under a row served under condition, [`CombineRefusal::NotAscending`] for
    /// hours or raw samples out of time order, and
    /// [`CombineRefusal::OutsideWindow`] for raw samples outside the request's
    /// span. The evaluator asks for no raw only row, so
    /// [`CombineRefusal::RawOnly`] does not come up.
    #[error("{0}")]
    Refused(CombineRefusal),
    #[error("hour segment {hour} is cut by a window and has no raw samples")]
    NoRawSamples { hour: i64 },
    #[error("hour segment {hour} holds a sample of another hour")]
    OutsideHour { hour: i64 },
    /// The request had no histogram form.
    #[error("a native histogram series under a function served for floats only")]
    HistogramNotAsked,
}

impl From<CombineRefusal> for HourFault {
    fn from(refusal: CombineRefusal) -> Self {
        HourFault::Refused(refusal)
    }
}

/// The hour segments that lie wholly inside the window, which a row may answer.
pub fn whole_hours(window: RangeWindow) -> Range<i64> {
    let first = hour_of(window.start_ns) + 1;
    first..window.end_ns.div_euclid(HOUR_NS).max(first)
}

/// The hour segments that share any time with the window. The ones outside
/// [`whole_hours`] are cut by it.
pub fn touched_hours(window: RangeWindow) -> Range<i64> {
    let first = window.start_ns.div_euclid(HOUR_NS);
    first..(hour_of(window.end_ns) + 1).max(first)
}

/// What the two segment types have in common.
pub(crate) trait Segment<'a>: Sized {
    type Row: 'a;
    type Sample: 'a;
    fn from_row(row: &'a Self::Row) -> Self;
    fn from_raw(samples: &'a [Self::Sample]) -> Self;
    fn row_bounds(row: &Self::Row) -> (i64, i64);
    fn ts_ns(sample: &Self::Sample) -> i64;
}

impl<'a> Segment<'a> for FloatSegment<'a> {
    type Row = FloatHourRow;
    type Sample = Sample;
    fn from_row(row: &'a FloatHourRow) -> Self {
        FloatSegment::Row(row)
    }
    fn from_raw(samples: &'a [Sample]) -> Self {
        FloatSegment::Raw(samples)
    }
    fn row_bounds(row: &FloatHourRow) -> (i64, i64) {
        (row.first.ts_ns, row.last.ts_ns)
    }
    fn ts_ns(sample: &Sample) -> i64 {
        sample.ts_ns
    }
}

impl<'a> Segment<'a> for HistogramSegment<'a> {
    type Row = HistogramHourRow;
    type Sample = HistogramSample;
    fn from_row(row: &'a HistogramHourRow) -> Self {
        HistogramSegment::Row(row)
    }
    fn from_raw(samples: &'a [HistogramSample]) -> Self {
        HistogramSegment::Raw(samples)
    }
    fn row_bounds(row: &HistogramHourRow) -> (i64, i64) {
        (row.first.ts_ns, row.last.ts_ns)
    }
    fn ts_ns(sample: &HistogramSample) -> i64 {
        sample.ts_ns
    }
}

type HourOf<'a, G> = Hour<'a, <G as Segment<'a>>::Row, <G as Segment<'a>>::Sample>;

/// Checks what [`window_segments`] relies on: hours in time order, each with
/// its own samples only, and raw samples sorted and clipped to `span`.
/// Clipping unsorted samples by binary search would lose some of them.
pub(crate) fn check_hours<'a, G: Segment<'a>>(
    hours: &[HourOf<'a, G>],
    span: (i64, i64),
) -> Result<(), HourFault> {
    if !hours.windows(2).all(|pair| pair[0].hour < pair[1].hour) {
        return Err(CombineRefusal::NotAscending.into());
    }
    for Hour { hour, data } in hours {
        let hour = *hour;
        let (row, raw) = match data {
            HourData::Row(row) => (Some(*row), None),
            HourData::Raw(raw) => (None, Some(*raw)),
            HourData::RowAndRaw(row, raw) => (Some(*row), Some(*raw)),
        };
        if let Some(row) = row {
            let (first, last) = G::row_bounds(row);
            if hour_of(first) != hour || hour_of(last) != hour {
                return Err(HourFault::OutsideHour { hour });
            }
        }
        let raw = raw.unwrap_or_default();
        if !raw.is_sorted_by_key(|s| G::ts_ns(s)) {
            return Err(CombineRefusal::NotAscending.into());
        }
        if let (Some(first), Some(last)) = (raw.first(), raw.last()) {
            let (first, last) = (G::ts_ns(first), G::ts_ns(last));
            if hour_of(first) != hour || hour_of(last) != hour {
                return Err(HourFault::OutsideHour { hour });
            }
            if first <= span.0 || last > span.1 {
                return Err(CombineRefusal::OutsideWindow.into());
            }
        }
    }
    Ok(())
}

/// Fills `out` with the window's segments: the row of an hour the window holds
/// whole, the clipped raw samples of one it cuts. `hours` has passed
/// [`check_hours`].
pub(crate) fn window_segments<'a, G: Segment<'a>>(
    hours: &[HourOf<'a, G>],
    window: RangeWindow,
    out: &mut Vec<G>,
) -> Result<(), HourFault> {
    out.clear();
    let whole = whole_hours(window);
    let touched = touched_hours(window);
    let from = hours.partition_point(|h| h.hour < touched.start);
    for Hour { hour, data } in hours[from..].iter().take_while(|h| h.hour < touched.end) {
        let is_whole = whole.contains(hour);
        match data {
            HourData::Row(row) | HourData::RowAndRaw(row, _) if is_whole => {
                out.push(G::from_row(row));
            }
            HourData::Row(_) => return Err(HourFault::NoRawSamples { hour: *hour }),
            HourData::Raw(raw) | HourData::RowAndRaw(_, raw) => {
                let lo = raw.partition_point(|s| G::ts_ns(s) <= window.start_ns);
                let hi = raw.partition_point(|s| G::ts_ns(s) <= window.end_ns);
                out.push(G::from_raw(&raw[lo..hi.max(lo)]));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn window(start_ns: i64, end_ns: i64) -> RangeWindow {
        RangeWindow {
            start_ns,
            end_ns,
            range_ns: end_ns.saturating_sub(start_ns),
            eval_ts_ns: end_ns,
        }
    }

    #[test]
    fn a_window_holds_an_hour_only_with_both_of_its_ends() {
        let h = HOUR_NS;
        for (start, end, whole, touched) in [
            (0, 3 * h, 0..3, 0..3),
            (1, 3 * h, 1..3, 0..3),
            (-1, 3 * h - 1, 0..2, -1..3),
            (0, 3 * h + 1, 0..3, 0..4),
            (h / 2, h, 1..1, 0..1),
            (h / 4, h / 2, 1..1, 0..1),
            (h, h + 1, 1..1, 1..2),
            (-2 * h, -h, -2..-1, -2..-1),
        ] {
            let w = window(start, end);
            assert_eq!(whole_hours(w), whole, "({start},{end}]");
            assert_eq!(touched_hours(w), touched, "({start},{end}]");
            // The definition, against each hour near the window.
            for k in -4..6 {
                let (lo, hi) = (k * h, (k + 1) * h);
                assert_eq!(whole.contains(&k), start <= lo && hi <= end, "hour {k}");
                assert_eq!(touched.contains(&k), lo < end && start < hi, "hour {k}");
            }
        }
        let widest = window(i64::MIN, i64::MAX);
        assert!(!whole_hours(widest).is_empty());
        assert!(touched_hours(widest).contains(&0));
    }

    fn s(ts_ns: i64) -> Sample {
        Sample { ts_ns, value: 1.0 }
    }

    fn raw(hour: i64, samples: &[Sample]) -> Hour<'_, FloatHourRow, Sample> {
        Hour {
            hour,
            data: HourData::Raw(samples),
        }
    }

    #[test]
    fn hours_that_break_the_contract_are_faults() {
        let check = |hours: &[Hour<FloatHourRow, Sample>]| {
            check_hours::<FloatSegment>(hours, (10, 2 * HOUR_NS))
        };
        let (a, b) = ([s(11), s(12)], [s(HOUR_NS + 1)]);
        assert_eq!(check(&[raw(0, &a), raw(1, &b)]), Ok(()));
        let not_ascending = Err(HourFault::Refused(CombineRefusal::NotAscending));
        assert_eq!(check(&[raw(1, &b), raw(0, &a)]), not_ascending);
        assert_eq!(check(&[raw(0, &a), raw(0, &a)]), not_ascending);
        assert_eq!(check(&[raw(0, &[s(12), s(11)])]), not_ascending);
        assert_eq!(
            check(&[raw(1, &a)]),
            Err(HourFault::OutsideHour { hour: 1 })
        );
        let outside = Err(HourFault::Refused(CombineRefusal::OutsideWindow));
        assert_eq!(check(&[raw(0, &[s(10)])]), outside);
        assert_eq!(check(&[raw(2, &[s(2 * HOUR_NS + 1)])]), outside);

        let row = FloatHourRow::summarise(&a).expect("a sample");
        let misplaced = Hour {
            hour: 1,
            data: HourData::Row(&row),
        };
        assert_eq!(check(&[misplaced]), Err(HourFault::OutsideHour { hour: 1 }));
    }

    #[test]
    fn a_window_takes_the_row_of_a_whole_hour_and_clips_the_raw_samples_of_a_cut_one() {
        let samples = [s(5), s(10), s(HOUR_NS)];
        let row = FloatHourRow::summarise(&samples).expect("a sample");
        let both = [Hour {
            hour: 0,
            data: HourData::RowAndRaw(&row, samples.as_slice()),
        }];
        let mut out: Vec<FloatSegment> = Vec::new();
        window_segments(&both, window(0, HOUR_NS), &mut out).expect("whole");
        assert!(matches!(out.as_slice(), [FloatSegment::Row(_)]), "{out:?}");
        window_segments(&both, window(5, HOUR_NS - 1), &mut out).expect("cut");
        assert!(
            matches!(out.as_slice(), [FloatSegment::Raw(cut)] if **cut == samples[1..2]),
            "{out:?}"
        );
        let row_only = [Hour {
            hour: 0,
            data: HourData::Row(&row),
        }];
        assert_eq!(
            window_segments::<FloatSegment>(&row_only, window(5, HOUR_NS), &mut out),
            Err(HourFault::NoRawSamples { hour: 0 })
        );
    }
}
