//! Range functions answered from hour segments (ADR-0118 rule 12): the
//! evaluator's side of [`HourSource`].
//!
//! Both evaluation paths come through here, [`answer_at`] for one step and
//! [`answer_grid`] for the grid of a top-level call, and both reduce a window
//! through [`Answered::float`] and [`Answered::histogram`], the only callers of
//! the combination functions in the evaluator.

use ravel_types::{LabelSet, Sample};

use super::{
    MatrixArg, RangeWindow, eval_instant_over_grid, hist_type_warning_text, histogram_classic,
    instant_value_is_rate, maybe_info_non_counter_selector_name, over_time,
    range_vector_keeps_metric_name, range_window, rate, to_instant_vector,
};
use crate::eval::{
    Error, HistogramAwareMatrix, InstantSample, InstantVector, QueryWindow, RangeSample, Value,
    build_matchers, drop_metric_name,
};
use crate::hour_stats::{
    CombinedValue, FloatHourRow, FloatRow, FloatSegment, HistogramForm, HistogramHourRow,
    HistogramSegment, HourAnswer, HourFault, HourRequest, HourSeries, HourSource, SERVED_QUANTILE,
    ServedCall, check_hours, combine_float, combine_histogram, last_two, window_segments,
};
use crate::source::{HistogramSample, SeriesSource, SourceError};

/// What became of a call that might be answered from hour segments.
pub(super) enum Asked<T> {
    /// The source has no hours, or the matrix does not serve the call.
    Skipped,
    /// The source was asked and said no.
    Declined,
    Yes(T),
}

type FloatSeries<'a> = HourSeries<'a, FloatHourRow, Sample>;
type HistogramSeries<'a> = HourSeries<'a, HistogramHourRow, HistogramSample>;

fn fault(fault: impl Into<HourFault>) -> Error {
    Error::Source(SourceError::Hours(fault.into()))
}

/// The hour source and the served form of `call`, when there are both. A
/// source without hours costs one virtual call here.
fn asks<'s, 'e>(
    source: &'s dyn SeriesSource,
    call: &'e promql_parser::parser::Call,
    ctx: &QueryWindow,
) -> Option<(&'s dyn HourSource, ServedCall<'e>)> {
    if !ctx.may_ask_hours() {
        return None;
    }
    let hours = source.hour_source()?;
    Some((hours, ServedCall::of(call)?))
}

/// The call's instant vector at `eval_ts_ns`.
pub(super) fn answer_at(
    source: &dyn SeriesSource,
    call: &promql_parser::parser::Call,
    eval_ts_ns: i64,
    ctx: &QueryWindow,
) -> Result<Asked<InstantVector>, Error> {
    let Some((hours, served)) = asks(source, call, ctx) else {
        return Ok(Asked::Skipped);
    };
    let window = range_window(MatrixArg::Selector(served.selector), eval_ts_ns, ctx)?;
    match Answered::ask(hours, served, &[window])? {
        Some(answered) => answered.vector(window, ctx).map(Asked::Yes),
        None => Ok(Asked::Declined),
    }
}

/// The call's matrix over a range query's grid, from one request for all of
/// its windows.
pub(super) fn answer_grid(
    source: &dyn SeriesSource,
    call: &promql_parser::parser::Call,
    start_ns: i64,
    end_ns: i64,
    step_ns: i64,
    points: u64,
    ctx: &QueryWindow,
) -> Result<Asked<HistogramAwareMatrix>, Error> {
    let Some((hours, served)) = asks(source, call, ctx) else {
        return Ok(Asked::Skipped);
    };
    let mut windows = Vec::with_capacity(usize::try_from(points).unwrap_or(0));
    let mut t = start_ns;
    while t <= end_ns {
        windows.push(range_window(MatrixArg::Selector(served.selector), t, ctx)?);
        t = t.checked_add(step_ns).ok_or(Error::TimeOverflow)?;
    }
    let Some(answered) = Answered::ask(hours, served, &windows)? else {
        return Ok(Asked::Declined);
    };
    if served.histogram_form.is_some_and(is_nested) {
        // A nested form is evaluated per step on the raw path too, which joins
        // equal output label sets across steps.
        let mut windows = windows.iter();
        return eval_instant_over_grid(start_ns, end_ns, step_ns, |_| {
            ctx.check_deadline()?;
            let vector = match windows.next() {
                Some(window) => answered.vector(*window, ctx)?,
                None => Vec::new(),
            };
            Ok(Value::Vector(vector))
        })
        .map(Asked::Yes);
    }
    answered.matrix(&windows, ctx).map(Asked::Yes)
}

/// Whether the form is a function around the range function, so that a float
/// series under it is no output of its own.
fn is_nested(form: HistogramForm) -> bool {
    matches!(
        form,
        HistogramForm::CountOfIncrease | HistogramForm::SumOfRate | HistogramForm::Quantile90OfRate
    )
}

/// A source's answer to one call, checked against the request's span.
struct Answered<'s, 'e> {
    served: ServedCall<'e>,
    answer: HourAnswer<'s>,
}

impl<'s, 'e> Answered<'s, 'e> {
    fn ask(
        hours: &'s dyn HourSource,
        served: ServedCall<'e>,
        windows: &[RangeWindow],
    ) -> Result<Option<Self>, Error> {
        let matchers = build_matchers(&served.selector.vs)?;
        let request = HourRequest {
            matchers: &matchers,
            float_row: served.float_row,
            histogram_form: served.histogram_form,
            windows,
        };
        let Some(answer) = hours.hours(&request)? else {
            return Ok(None);
        };
        if served.histogram_form.is_none() && !answer.histograms.is_empty() {
            return Err(fault(HourFault::HistogramNotAsked));
        }
        for series in &answer.floats {
            check_hours::<FloatSegment>(&series.hours, request.span()).map_err(fault)?;
        }
        for series in &answer.histograms {
            check_hours::<HistogramSegment>(&series.hours, request.span()).map_err(fault)?;
        }
        Ok(Some(Answered { served, answer }))
    }

    fn float(
        &self,
        series: &FloatSeries<'s>,
        window: RangeWindow,
        segments: &mut Vec<FloatSegment<'s>>,
    ) -> Result<Option<f64>, Error> {
        window_segments(&series.hours, window, segments).map_err(fault)?;
        combine_float(self.served.float_row, segments, window).map_err(fault)
    }

    /// Raises the warning `irate` and `idelta` give for the window as well.
    fn histogram(
        &self,
        form: HistogramForm,
        series: &HistogramSeries<'s>,
        window: RangeWindow,
        segments: &mut Vec<HistogramSegment<'s>>,
        ctx: &QueryWindow,
    ) -> Result<Option<CombinedValue>, Error> {
        window_segments(&series.hours, window, segments).map_err(fault)?;
        if let Some(is_rate) = instant_value_is_rate(self.served.function)
            && let Some((previous, last)) = last_two(segments)
            && let Some(warning) = rate::hist_pair_type_warning(
                (previous.ts_ns, &previous.value),
                (last.ts_ns, &last.value),
                is_rate,
            )
        {
            ctx.warn(hist_type_warning_text(warning));
        }
        combine_histogram(form, segments, window).map_err(fault)
    }

    fn output_labels(&self, labels: &LabelSet) -> LabelSet {
        if range_vector_keeps_metric_name(self.served.function) {
            labels.clone()
        } else {
            drop_metric_name(labels.clone())
        }
    }

    /// Whether no matched series holds a sample in the window.
    fn is_absent(&self, window: RangeWindow, ctx: &QueryWindow) -> Result<bool, Error> {
        let mut absent = true;
        let mut segments = Vec::new();
        for series in &self.answer.floats {
            absent &= self.float(series, window, &mut segments)?.is_some();
        }
        if let Some(form) = self.served.histogram_form {
            let mut segments = Vec::new();
            for series in &self.answer.histograms {
                absent &= self
                    .histogram(form, series, window, &mut segments, ctx)?
                    .is_some();
            }
        }
        Ok(absent)
    }

    fn info_non_counter(&self, produced_a_float: bool, ctx: &QueryWindow) {
        let arg = MatrixArg::Selector(self.served.selector);
        maybe_info_non_counter_selector_name(self.served.function, arg, produced_a_float, ctx);
    }

    /// The call's value at the step `window` belongs to, in the raw path's
    /// order: float series, then histogram series.
    fn vector(&self, window: RangeWindow, ctx: &QueryWindow) -> Result<InstantVector, Error> {
        let t = window.eval_ts_ns;
        if self.served.float_row == FloatRow::AbsentOverTime {
            let labels =
                over_time::matrix_arg_absent_labels(MatrixArg::Selector(self.served.selector));
            let absent = self.is_absent(window, ctx)?;
            return Ok(absent
                .then(|| InstantSample::scalar(labels, t, t, 1.0))
                .into_iter()
                .collect());
        }

        let mut floats = Vec::with_capacity(self.answer.floats.len());
        let mut segments = Vec::new();
        for series in &self.answer.floats {
            if let Some(value) = self.float(series, window, &mut segments)? {
                let labels = self.output_labels(series.labels);
                floats.push(InstantSample::scalar(labels, t, t, value));
            }
        }
        self.info_non_counter(!floats.is_empty(), ctx);

        let mut histograms = Vec::with_capacity(self.answer.histograms.len());
        if let Some(form) = self.served.histogram_form {
            let mut segments = Vec::new();
            for series in &self.answer.histograms {
                let labels = || self.output_labels(series.labels);
                match self.histogram(form, series, window, &mut segments, ctx)? {
                    Some(CombinedValue::Float(v)) => {
                        histograms.push(InstantSample::scalar(labels(), t, t, v));
                    }
                    Some(CombinedValue::Histogram(h)) => {
                        histograms.push(InstantSample::histogram(labels(), t, t, h));
                    }
                    None => {}
                }
            }
        }

        Ok(match self.served.histogram_form {
            // Both drop the inner call's float elements.
            Some(HistogramForm::CountOfIncrease | HistogramForm::SumOfRate) => histograms,
            // The float elements are classic bucket series.
            Some(HistogramForm::Quantile90OfRate) => {
                let native = histograms
                    .into_iter()
                    .map(|s| (s.labels, s.value))
                    .collect();
                let groups =
                    histogram_classic::join_native_classic(SERVED_QUANTILE, native, floats, ctx);
                to_instant_vector(groups, t)
            }
            _ => {
                floats.append(&mut histograms);
                floats
            }
        })
    }

    /// The matrix of a range function that is no nested form: one entry per
    /// series with a value at any step, equal label sets not joined, as
    /// `Evaluator::eval_range_matrix_reduction` builds it.
    fn matrix(
        &self,
        windows: &[RangeWindow],
        ctx: &QueryWindow,
    ) -> Result<HistogramAwareMatrix, Error> {
        let mut out = Vec::new();
        if self.served.float_row == FloatRow::AbsentOverTime {
            let mut samples = Vec::new();
            for window in windows {
                ctx.check_deadline()?;
                if self.is_absent(*window, ctx)? {
                    samples.push(RangeSample::scalar(window.eval_ts_ns, 1.0));
                }
            }
            if !samples.is_empty() {
                let arg = MatrixArg::Selector(self.served.selector);
                out.push((over_time::matrix_arg_absent_labels(arg), samples));
            }
            return Ok(out);
        }

        let mut segments = Vec::new();
        for series in &self.answer.floats {
            ctx.check_deadline()?;
            let mut samples = Vec::new();
            for window in windows {
                if let Some(value) = self.float(series, *window, &mut segments)? {
                    samples.push(RangeSample::scalar(window.eval_ts_ns, value));
                }
            }
            if !samples.is_empty() {
                out.push((self.output_labels(series.labels), samples));
            }
        }
        self.info_non_counter(!out.is_empty(), ctx);

        if let Some(form) = self.served.histogram_form {
            let mut segments = Vec::new();
            for series in &self.answer.histograms {
                ctx.check_deadline()?;
                let mut samples = Vec::new();
                for window in windows {
                    let t = window.eval_ts_ns;
                    match self.histogram(form, series, *window, &mut segments, ctx)? {
                        Some(CombinedValue::Float(v)) => samples.push(RangeSample::scalar(t, v)),
                        Some(CombinedValue::Histogram(h)) => {
                            samples.push(RangeSample::histogram(t, h));
                        }
                        None => {}
                    }
                }
                if !samples.is_empty() {
                    out.push((self.output_labels(series.labels), samples));
                }
            }
        }
        Ok(out)
    }
}
