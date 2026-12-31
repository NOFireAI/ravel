//! The evaluator over a source that answers from hour segments
//! ([`HourSource`]), compared with the same evaluator over the raw samples.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use proptest::prelude::*;
use ravel_promql::hour_stats::{
    CombineRefusal, FloatHourRow, FloatRow, HistogramForm, HistogramHourRow, Hour, HourAnswer,
    HourData, HourFault, HourRequest, HourRow, HourSeries, HourSource, hour_of, hour_row,
};
use ravel_promql::testsource::TestSource;
use ravel_promql::{
    Error, Evaluator, FloatHistogram, HistogramSample, HistogramSeriesData, LabelMatcher,
    RangeValue, RangeWindow, ResetHint, SeriesData, SeriesSource, SourceError, Value,
    matches_series, plan_selectors_with_rows,
};
use ravel_types::{Label, LabelSet, Sample, TimeRange};

use super::{
    CUSTOM_BOUNDS, HIST_ROWS, HOUR_NS, Hist, MIN_NS, Out, STALE_DEDUP_FIXTURES, WINDOWS, custom,
    deduplicated, float_fixtures, float_out, hist, hist_fixtures, merged, sample_histogram,
    sample_value, stale, two_resets_beside_rollups,
};
use super::{FLOAT_ROWS, HistBits};

/// One label set with its merged samples of both kinds.
struct Stored {
    labels: LabelSet,
    floats: Vec<Sample>,
    histograms: Vec<HistogramSample>,
    /// The stored row of each hour that holds a sample.
    rows: BTreeMap<i64, HourRow>,
}

fn of_hour<S: Clone>(samples: &[S], ts_ns: impl Fn(&S) -> i64, hour: i64) -> Vec<S> {
    samples
        .iter()
        .filter(|s| hour_of(ts_ns(s)) == hour)
        .cloned()
        .collect()
}

impl Stored {
    fn new(
        labels: &[(&str, &str)],
        floats: &[(i64, f64)],
        histograms: &[(i64, FloatHistogram)],
    ) -> Stored {
        let labels = labels
            .iter()
            .map(|(name, value)| Label {
                name: (*name).to_string(),
                value: (*value).to_string(),
            })
            .collect();
        let floats: Vec<Sample> = floats
            .iter()
            .map(|&(ts_ns, value)| Sample { ts_ns, value })
            .collect();
        let histograms: Vec<HistogramSample> = histograms
            .iter()
            .map(|(ts_ns, value)| HistogramSample {
                ts_ns: *ts_ns,
                value: value.clone(),
            })
            .collect();
        let hours: BTreeSet<i64> = floats
            .iter()
            .map(|s| s.ts_ns)
            .chain(histograms.iter().map(|s| s.ts_ns))
            .map(hour_of)
            .collect();
        let rows = hours
            .into_iter()
            .filter_map(|hour| {
                let row = hour_row(
                    hour,
                    &of_hour(&floats, |s| s.ts_ns, hour),
                    &of_hour(&histograms, |s| s.ts_ns, hour),
                );
                Some((hour, row.expect("one merged hour")?))
            })
            .collect();
        Stored {
            labels: LabelSet::new(labels).expect("valid labels"),
            floats,
            histograms,
            rows,
        }
    }
}

/// How the source treats a request.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    /// No hour source at all: what a source that implements nothing does.
    Default,
    Answers,
    SaysNo,
    Fails,
    /// Panics when asked for anything.
    Panics,
    /// Says no, and panics when asked for a histogram form.
    PanicsOnForm,
    /// Answers, breaking one rule of the contract.
    Breaks(Rule),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Rule {
    /// A row that holds two or more resets stays a row.
    ResetCondition,
    HourOrder,
    /// Raw samples reach past the span.
    Clipping,
    /// A cut hour comes as its row alone.
    RawForCutHours,
    /// A histogram series is given although no form was asked for.
    HistogramKind,
}

#[derive(Clone, Debug, PartialEq)]
struct Request {
    matchers: Vec<LabelMatcher>,
    float_row: FloatRow,
    form: Option<HistogramForm>,
    windows: Vec<RangeWindow>,
}

/// Holds raw samples and the rows computed from them, and answers from hours
/// as `mode` says.
struct HoursSource {
    series: Vec<Stored>,
    mode: Mode,
    requests: Mutex<Vec<Request>>,
    raw_reads: AtomicUsize,
}

fn holds(w: &RangeWindow, hour: i64) -> bool {
    w.start_ns <= hour * HOUR_NS && (hour + 1) * HOUR_NS <= w.end_ns
}

fn touches(w: &RangeWindow, hour: i64) -> bool {
    w.start_ns < (hour + 1) * HOUR_NS && hour * HOUR_NS < w.end_ns
}

impl HoursSource {
    fn new(series: Vec<Stored>, mode: Mode) -> Self {
        HoursSource {
            series,
            mode,
            requests: Mutex::new(Vec::new()),
            raw_reads: AtomicUsize::new(0),
        }
    }

    fn take(&self) -> (Vec<Request>, usize) {
        let requests = std::mem::take(&mut *self.requests.lock().expect("lock"));
        (requests, self.raw_reads.swap(0, Ordering::Relaxed))
    }

    fn matched(&self, matchers: &[LabelMatcher]) -> impl Iterator<Item = &Stored> {
        self.series
            .iter()
            .filter(move |s| matches_series(matchers, &s.labels))
    }

    /// The hours of one kind of a series: rows where every window that touches
    /// the hour holds it and `row` gives a usable one, raw samples otherwise.
    fn hours<'a, R, S>(
        &self,
        request: &HourRequest<'_>,
        samples: &'a [S],
        ts_ns: impl Fn(&S) -> i64,
        row: impl Fn(i64) -> Option<&'a R>,
    ) -> Vec<Hour<'a, R, S>> {
        let first = request.windows.first().expect("a window");
        let last = request.windows.last().expect("a window");
        let breaks = |rule| self.mode == Mode::Breaks(rule);
        let hours: BTreeSet<i64> = samples.iter().map(|s| hour_of(ts_ns(s))).collect();
        let mut out = Vec::new();
        for hour in hours {
            let touching = || request.windows.iter().filter(|w| touches(w, hour));
            let some_hold = touching().any(|w| holds(w, hour));
            let some_cut = touching().any(|w| !holds(w, hour));
            if !some_hold && !some_cut {
                continue;
            }
            let unclipped = breaks(Rule::Clipping);
            let lo = samples.partition_point(|s| {
                hour_of(ts_ns(s)) < hour || (!unclipped && ts_ns(s) <= first.start_ns)
            });
            let hi = samples.partition_point(|s| {
                hour_of(ts_ns(s)) <= hour && (unclipped || ts_ns(s) <= last.end_ns)
            });
            let raw = &samples[lo..hi.max(lo)];
            let data = match row(hour) {
                Some(row) if breaks(Rule::RawForCutHours) => HourData::Row(row),
                Some(row) if some_hold && some_cut => HourData::RowAndRaw(row, raw),
                Some(row) if some_hold => HourData::Row(row),
                _ => HourData::Raw(raw),
            };
            out.push(Hour { hour, data });
        }
        if breaks(Rule::HourOrder) {
            out.reverse();
        }
        out
    }
}

impl HourSource for HoursSource {
    fn hours(&self, request: &HourRequest<'_>) -> Result<Option<HourAnswer<'_>>, SourceError> {
        assert_ne!(self.mode, Mode::Panics, "asked for {request:?}");
        if self.mode == Mode::PanicsOnForm {
            assert_eq!(request.histogram_form, None, "asked for {request:?}");
        }
        self.requests.lock().expect("lock").push(Request {
            matchers: request.matchers.to_vec(),
            float_row: request.float_row,
            form: request.histogram_form,
            windows: request.windows.to_vec(),
        });
        match self.mode {
            Mode::SaysNo | Mode::PanicsOnForm => return Ok(None),
            Mode::Fails => return Err(SourceError::Backend("rollup part".to_string())),
            _ => {}
        }
        let in_a_window = |s: &HistogramSample| {
            let ts = s.ts_ns;
            request
                .windows
                .iter()
                .any(|w| w.start_ns < ts && ts <= w.end_ns)
        };
        if request.histogram_form.is_none()
            && self.mode != Mode::Breaks(Rule::HistogramKind)
            && self
                .matched(request.matchers)
                .any(|s| s.histograms.iter().any(in_a_window))
        {
            return Ok(None);
        }

        let usable = |resets: u64, conditional: bool| {
            !conditional || resets < 2 || self.mode == Mode::Breaks(Rule::ResetCondition)
        };
        let float_condition = matches!(request.float_row, FloatRow::Rate | FloatRow::Increase);
        let form_condition = matches!(
            request.histogram_form,
            Some(
                HistogramForm::CountOfIncrease
                    | HistogramForm::SumOfRate
                    | HistogramForm::Quantile90OfRate
            )
        );
        let mut answer = HourAnswer::default();
        for s in self.matched(request.matchers) {
            let row = |hour| match s.rows.get(&hour) {
                Some(HourRow::Float(r)) if usable(r.resets, float_condition) => Some(r),
                _ => None,
            };
            answer.floats.push(HourSeries {
                labels: &s.labels,
                hours: self.hours::<FloatHourRow, _>(request, &s.floats, |s| s.ts_ns, row),
            });
            let row = |hour| match s.rows.get(&hour) {
                Some(HourRow::Histogram(r)) if usable(r.resets, form_condition) => Some(&**r),
                _ => None,
            };
            if !s.histograms.is_empty() {
                let ts_ns = |s: &HistogramSample| s.ts_ns;
                answer.histograms.push(HourSeries {
                    labels: &s.labels,
                    hours: self.hours::<HistogramHourRow, _>(request, &s.histograms, ts_ns, row),
                });
            }
        }
        if request.histogram_form.is_none() && self.mode != Mode::Breaks(Rule::HistogramKind) {
            answer.histograms.clear();
        }
        Ok(Some(answer))
    }
}

impl SeriesSource for HoursSource {
    fn query(
        &self,
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> Result<Vec<SeriesData>, SourceError> {
        self.raw_reads.fetch_add(1, Ordering::Relaxed);
        let inside = |ts: i64| window.start_ns <= ts && ts <= window.end_ns;
        Ok(self
            .matched(matchers)
            .map(|s| {
                let samples = s.floats.iter().filter(|p| inside(p.ts_ns)).copied();
                SeriesData::cumulative(s.labels.clone(), samples.collect())
            })
            .collect())
    }

    fn query_histograms(
        &self,
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> Result<Vec<HistogramSeriesData>, SourceError> {
        self.raw_reads.fetch_add(1, Ordering::Relaxed);
        let inside = |ts: i64| window.start_ns <= ts && ts <= window.end_ns;
        Ok(self
            .matched(matchers)
            .map(|s| {
                let samples = s.histograms.iter().filter(|p| inside(p.ts_ns)).cloned();
                HistogramSeriesData::cumulative(s.labels.clone(), samples.collect())
            })
            .collect())
    }

    fn hour_source(&self) -> Option<&dyn HourSource> {
        (self.mode != Mode::Default).then_some(self)
    }
}

// ---- What an evaluation returns, comparable by bit pattern ----------------------

/// An instant query's minute, or a range query's `(start, end, step)` minutes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    At(i64),
    Grid(i64, i64, i64),
}

/// One output series: labels, then `(ts, original ts, value)` per step.
type Series = (LabelSet, Vec<(i64, i64, Out)>);

#[derive(Debug, PartialEq)]
struct Outcome {
    result: Result<Vec<Series>, String>,
    warnings: Vec<String>,
    infos: Vec<String>,
}

fn out(value: f64, histogram: &Option<FloatHistogram>) -> Out {
    match histogram {
        Some(h) => Out::Hist(HistBits::of(h)),
        None => float_out(value),
    }
}

fn evaluate(
    source: &dyn SeriesSource,
    query: &str,
    when: When,
) -> Result<(Vec<Series>, ravel_promql::Annotations), Error> {
    let evaluator = Evaluator::new();
    match when {
        When::At(minute) => {
            let (value, notes) =
                evaluator.eval_instant_annotated(source, query, minute * 60_000)?;
            let Value::Vector(vector) = value else {
                panic!("{query}: expected a vector, got {value:?}");
            };
            let series = vector
                .into_iter()
                .map(|s| {
                    let point = (s.ts_ns, s.orig_sample_ts_ns, out(s.value, &s.histogram));
                    (s.labels, vec![point])
                })
                .collect();
            Ok((series, notes))
        }
        When::Grid(start, end, step) => {
            let [start, end, step] = [start, end, step].map(|minutes| minutes * 60_000);
            let (value, notes) =
                evaluator.eval_range_hist_annotated(source, query, start, end, step)?;
            let RangeValue::Matrix(matrix) = value else {
                panic!("{query}: expected a matrix, got {value:?}");
            };
            let series = matrix
                .into_iter()
                .map(|(labels, samples)| {
                    let points = samples
                        .iter()
                        .map(|s| (s.ts_ns, s.ts_ns, out(s.value, &s.histogram)))
                        .collect();
                    (labels, points)
                })
                .collect();
            Ok((series, notes))
        }
    }
}

fn outcome(source: &dyn SeriesSource, query: &str, when: When) -> Outcome {
    match evaluate(source, query, when) {
        Ok((series, notes)) => {
            let (warnings, infos) = notes.into_parts();
            Outcome {
                result: Ok(series),
                warnings,
                infos,
            }
        }
        Err(e) => Outcome {
            result: Err(e.to_string()),
            warnings: Vec::new(),
            infos: Vec::new(),
        },
    }
}

// ---- Data -----------------------------------------------------------------------

/// Every float fixture as a series of `m`.
fn float_series() -> Vec<Stored> {
    let mut fixtures: Vec<(&str, Vec<(i64, f64)>)> = float_fixtures()
        .into_iter()
        .map(|f| (f.name, f.samples))
        .collect();
    fixtures.push(("two_resets_beside_rollups", two_resets_beside_rollups()));
    fixtures.extend(STALE_DEDUP_FIXTURES.iter().map(|f| (f.name, merged(f))));
    fixtures
        .iter()
        .enumerate()
        .map(|(i, (name, samples))| {
            let job = ["a", "b"][i % 2];
            Stored::new(
                &[("__name__", "m"), ("fixture", name), ("job", job)],
                samples,
                &[],
            )
        })
        .collect()
}

/// Histograms whose hints say gauge from 90m on.
fn turns_gauge() -> Vec<(i64, FloatHistogram)> {
    [
        (20, 1.0),
        (50, 2.0),
        (70, 4.0),
        (90, 5.0),
        (110, 7.0),
        (170, 6.0),
    ]
    .into_iter()
    .map(|(m, v)| {
        let mut h = hist(0, 1, &[v, v], v);
        if m >= 90 {
            h.counter_reset_hint = ResetHint::Gauge;
        }
        (m * MIN_NS, h)
    })
    .collect()
}

/// Every histogram fixture as a series of `h`, its markers on the same labels.
fn histogram_series() -> Vec<Stored> {
    let mut out: Vec<Stored> = hist_fixtures()
        .into_iter()
        .enumerate()
        .map(|(i, f)| {
            let markers: Vec<(i64, f64)> = f.markers.iter().map(|&ts| (ts, stale())).collect();
            let job = ["a", "b"][i % 2];
            Stored::new(
                &[("__name__", "h"), ("fixture", f.name), ("job", job)],
                &markers,
                &f.samples,
            )
        })
        .collect();
    out.push(Stored::new(
        &[("__name__", "h"), ("fixture", "turns_gauge"), ("job", "a")],
        &[],
        &turns_gauge(),
    ));
    out
}

/// Both kinds under one selector, `{__name__=~"x|y"}`: histograms, a classic
/// histogram whose buckets are not monotonic, a float series without `le`, two
/// series that differ in their name alone, and one label set that turns from
/// floats to histograms inside an hour.
fn both_kinds() -> Vec<Stored> {
    let ramp = |factor: f64| -> Vec<(i64, f64)> {
        (1..=22)
            .map(|i| (i * 11 * MIN_NS, factor * (i % 9) as f64))
            .collect()
    };
    let hists = |factor: f64| -> Vec<(i64, FloatHistogram)> {
        ramp(factor)
            .into_iter()
            .map(|(ts, v)| (ts, custom(&CUSTOM_BOUNDS, &[0.1, v, v / 2.0], v)))
            .collect()
    };
    let (floats, histograms) = (ramp(1.0), hists(1.0));
    let floats: Vec<_> = floats
        .into_iter()
        .filter(|(ts, _)| *ts < 90 * MIN_NS)
        .collect();
    let histograms: Vec<_> = histograms
        .into_iter()
        .filter(|(ts, _)| *ts >= 90 * MIN_NS)
        .collect();
    let bucket = |le: &str, factor: f64| {
        Stored::new(
            &[("__name__", "x"), ("job", "classic"), ("le", le)],
            &ramp(factor),
            &[],
        )
    };
    vec![
        Stored::new(&[("__name__", "x"), ("job", "native")], &[], &hists(2.0)),
        bucket("0.5", 1.0),
        bucket("1", 3.0),
        bucket("2", 2.0),
        bucket("+Inf", 4.0),
        Stored::new(&[("__name__", "x"), ("job", "plain")], &ramp(1.5), &[]),
        Stored::new(&[("__name__", "y"), ("job", "plain")], &ramp(2.5), &[]),
        Stored::new(&[("__name__", "y"), ("job", "native")], &[], &hists(3.0)),
        Stored::new(&[("__name__", "x"), ("job", "turns")], &floats, &histograms),
    ]
}

/// Aligned to hours, and not.
const GRIDS: [When; 2] = [When::Grid(0, 240, 60), When::Grid(17, 250, 23)];

/// Where a call stands: at the top level, negated, under an aggregation and
/// inside arithmetic.
const PLACES: [&str; 4] = ["{}", "-{}", "sum by (job) ({})", "2 * ({})"];

/// The queries of one call, written with `sel[w]` for its range argument: every
/// window of the matrix at its own instant, and each range over both grids.
fn placed(call: &str, selector: &str) -> Vec<(String, When)> {
    let mut queries = Vec::new();
    for place in PLACES {
        for w in WINDOWS {
            for modifier in ["", " offset 13m"] {
                let range = format!("{selector}[{}m]{modifier}", w.range_min);
                let query = place.replace("{}", &call.replace("sel[w]", &range));
                queries.push((query.clone(), When::At(w.eval_min)));
            }
        }
        for range_min in [10, 60, 133] {
            for modifier in ["", " offset 13m", " offset -30m", " @ 7500"] {
                let range = format!("{selector}[{range_min}m]{modifier}");
                let query = place.replace("{}", &call.replace("sel[w]", &range));
                queries.extend(GRIDS.map(|grid| (query.clone(), grid)));
            }
        }
    }
    queries
}

/// Evaluates every query over a source that answers from hours and one that
/// does not, requires the same outcome and that no raw sample was read, and
/// returns the distinct annotations met and the queries that gave a value.
fn assert_answers_equal_raw(
    series: fn() -> Vec<Stored>,
    queries: &[(String, When)],
) -> (BTreeSet<String>, usize) {
    let hours = HoursSource::new(series(), Mode::Answers);
    let raw = HoursSource::new(series(), Mode::Default);
    let mut notes = BTreeSet::new();
    let mut with_value = 0;
    for (query, when) in queries {
        let want = outcome(&raw, query, *when);
        let got = outcome(&hours, query, *when);
        assert_eq!(got, want, "{query} {when:?}: from hours, then raw");
        let (requests, raw_reads) = hours.take();
        assert!(!requests.is_empty(), "{query} {when:?}: not asked");
        assert_eq!(raw_reads, 0, "{query} {when:?}: read raw samples");
        with_value += usize::from(want.result.is_ok_and(|series| !series.is_empty()));
        notes.extend(want.warnings.into_iter().chain(want.infos));
    }
    (notes, with_value)
}

fn hist_call(f: Hist) -> String {
    let name = f.form().table_name();
    if name.contains("h[w]") {
        name.replace("h[w]", "sel[w]")
    } else {
        format!("{name}(sel[w])")
    }
}

/// Runs the checks on their own threads and joins what they return.
fn in_parallel<T: Send>(checks: Vec<Box<dyn FnOnce() -> T + Send + '_>>) -> Vec<T> {
    std::thread::scope(|scope| {
        let running: Vec<_> = checks.into_iter().map(|check| scope.spawn(check)).collect();
        running
            .into_iter()
            .map(|t| t.join().expect("the check passes"))
            .collect()
    })
}

#[test]
fn a_source_that_answers_from_hours_gives_the_raw_answer_in_both_paths() {
    let float = || {
        let mut notes = BTreeSet::new();
        for f in FLOAT_ROWS {
            let call = format!("{}(sel[w])", f.row().function());
            let (met, with_value) = assert_answers_equal_raw(float_series, &placed(&call, "m"));
            assert!(with_value > 0, "{f:?}: no query gave a value");
            notes.extend(met);
        }
        notes
    };
    let histogram = || {
        let mut notes = BTreeSet::new();
        for f in HIST_ROWS {
            let queries = placed(&hist_call(f), "h");
            let (met, with_value) = assert_answers_equal_raw(histogram_series, &queries);
            assert!(with_value > 0, "{f:?}: no query gave a value");
            notes.extend(met);
        }
        // NO VALUE for histograms and served for floats: only the markers'
        // series is there, and it holds no sample.
        for f in ["min_over_time(sel[w])", "max_over_time(sel[w])"] {
            let (_, with_value) = assert_answers_equal_raw(histogram_series, &placed(f, "h"));
            assert_eq!(with_value, 0, "{f}");
        }
        notes
    };
    let both = || {
        let mut notes = BTreeSet::new();
        for f in HIST_ROWS {
            let queries = placed(&hist_call(f), r#"{__name__=~"x|y"}"#);
            let (met, with_value) = assert_answers_equal_raw(both_kinds, &queries);
            assert!(with_value > 0, "{f:?}: no query gave a value");
            notes.extend(met);
        }
        // A literal name, which the counter-name info needs.
        for f in [Hist::Count, Hist::Sum, Hist::Quantile] {
            let queries = placed(&hist_call(f), "x");
            notes.extend(assert_answers_equal_raw(both_kinds, &queries).0);
        }
        notes
    };
    let notes: BTreeSet<String> = in_parallel(vec![
        Box::new(float) as _,
        Box::new(histogram),
        Box::new(both),
    ])
    .into_iter()
    .flatten()
    .collect();
    // Every annotation a served call can raise was met, so none is compared
    // as absent on both sides alone.
    for needle in [
        "not a counter",
        "not a gauge",
        "mix of histograms with exponential and custom",
        "mismatched custom buckets",
        "metric might not be a counter",
        "bucket label \"le\" is missing",
        "monotonic",
    ] {
        assert!(
            notes.iter().any(|n| n.contains(needle)),
            "no query raised {needle:?}: {notes:#?}"
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// Random samples of both kinds, over a random grid.
    #[test]
    fn random_series_and_grids_give_the_raw_answer(
        a in deduplicated(4, sample_value()),
        b in deduplicated(4, sample_value()),
        h in deduplicated(4, sample_histogram()),
        range_min in 1i64..200,
        start in 0i64..200,
        step in 1i64..70,
        offset in -40i64..40,
    ) {
        let series = || vec![
            Stored::new(&[("__name__", "r"), ("le", "1")], &a, &[]),
            Stored::new(&[("__name__", "r"), ("le", "+Inf")], &b, &h),
        ];
        let hours = HoursSource::new(series(), Mode::Answers);
        let raw = HoursSource::new(series(), Mode::Default);
        let range = format!("r[{range_min}m] offset {offset}m");
        for f in HIST_ROWS {
            let call = hist_call(f).replace("sel[w]", &range);
            for (query, when) in [
                (call.clone(), When::Grid(start, 250, step)),
                (format!("sum({call})"), When::Grid(start, 250, step)),
                (call.clone(), When::At(start)),
            ] {
                let want = outcome(&raw, &query, when);
                prop_assert_eq!(outcome(&hours, &query, when), want, "{} {:?}", query, when);
                prop_assert_eq!(hours.take().1, 0, "{} {:?}: read raw", query, when);
            }
        }
    }
}

#[test]
fn absent_over_time_is_answered_over_every_matched_series() {
    let series = || {
        let at = |minutes: &[i64]| -> Vec<(i64, f64)> {
            minutes.iter().map(|&m| (m * MIN_NS, 1.0)).collect()
        };
        vec![
            Stored::new(&[("__name__", "m"), ("job", "early")], &at(&[10, 50]), &[]),
            Stored::new(&[("__name__", "m"), ("job", "late")], &at(&[130, 170]), &[]),
            Stored::new(
                &[("__name__", "m"), ("job", "marker")],
                &[(100 * MIN_NS, stale())],
                &[],
            ),
            Stored::new(
                &[("__name__", "m"), ("job", "native")],
                &[],
                &[(210 * MIN_NS, hist(0, 1, &[1.0], 1.0))],
            ),
        ]
    };
    let labels = |job: &str| {
        LabelSet::new(vec![Label {
            name: "job".to_string(),
            value: job.to_string(),
        }])
        .expect("valid labels")
    };
    let one = |minute: i64| (minute * MIN_NS, minute * MIN_NS, float_out(1.0));
    let none = LabelSet::default();
    // Each query with its label set and the minutes it reports as absent.
    let grid = When::Grid(60, 300, 60);
    let cases: [(&str, When, &LabelSet, &[i64]); 11] = [
        // One series of four has samples: present.
        ("absent_over_time(m[1h])", When::At(60), &none, &[]),
        ("absent_over_time(m[1h])", When::At(180), &none, &[]),
        // Only the histogram series has one.
        ("absent_over_time(m[1h])", When::At(240), &none, &[]),
        // A marker is no sample.
        ("absent_over_time(m[1h])", When::At(120), &none, &[120]),
        ("absent_over_time(m[1h])", grid, &none, &[120, 300]),
        ("absent_over_time(m[2h])", grid, &none, &[]),
        ("absent_over_time(m[25m])", When::At(100), &none, &[100]),
        (
            r#"absent_over_time(m{job="early"}[1h])"#,
            grid,
            &labels("early"),
            &[120, 180, 240, 300],
        ),
        // Nothing matches at all.
        (
            r#"absent_over_time(m{job="gone"}[1h])"#,
            When::At(60),
            &labels("gone"),
            &[60],
        ),
        (
            r#"absent_over_time(m{job="gone"}[1h])"#,
            grid,
            &labels("gone"),
            &[60, 120, 180, 240, 300],
        ),
        (
            r#"sum(absent_over_time(gone[90m]))"#,
            grid,
            &none,
            &[60, 120, 180, 240, 300],
        ),
    ];
    let hours = HoursSource::new(series(), Mode::Answers);
    let raw = HoursSource::new(series(), Mode::Default);
    for (query, when, labels, absent) in cases {
        let want: Vec<Series> = (!absent.is_empty())
            .then(|| (labels.clone(), absent.iter().map(|&m| one(m)).collect()))
            .into_iter()
            .collect();
        let got = outcome(&hours, query, when);
        assert_eq!(got.result, Ok(want), "{query} {when:?}");
        assert_eq!(got, outcome(&raw, query, when), "{query} {when:?}");
        let (requests, raw_reads) = hours.take();
        assert!(!requests.is_empty() && raw_reads == 0, "{query} {when:?}");
    }
    // `present_over_time` is one element per present series.
    let present = outcome(&hours, "present_over_time(m[3h])", When::At(180));
    let present = present.result.expect("evaluates");
    let jobs: Vec<&str> = present.iter().filter_map(|(l, _)| l.get("job")).collect();
    assert_eq!(jobs, ["early", "late"]);
}

fn everything() -> Vec<Stored> {
    let mut series = float_series();
    series.extend(histogram_series());
    series.extend(both_kinds());
    series
}

/// Evaluates `query` as an instant query, at the top level of a range query and
/// under an aggregation, and compares each with a source without hours.
fn assert_raw_answer(source: &HoursSource, raw: &HoursSource, query: &str) {
    let wrapped = format!("sum({query})");
    for (query, when) in [
        (query, When::At(180)),
        (query, GRIDS[1]),
        (&wrapped, GRIDS[0]),
    ] {
        let want = outcome(raw, query, when);
        assert!(want.result.is_ok(), "{query}: {want:?}");
        assert_eq!(outcome(source, query, when), want, "{query} {when:?}");
    }
}

#[test]
fn a_raw_only_row_is_never_asked() {
    let raw = HoursSource::new(everything(), Mode::Default);
    let panics = HoursSource::new(everything(), Mode::Panics);
    for x in ["m", "h", r#"{__name__=~"x|y"}"#] {
        for call in [
            "sum_over_time(sel[2h])",
            "avg_over_time(sel[2h])",
            "stdvar_over_time(sel[2h])",
            "stddev_over_time(sel[2h])",
            "quantile_over_time(0.5, sel[2h])",
            "predict_linear(sel[2h], 600)",
            "deriv(sel[2h])",
            "histogram_count(sum_over_time(sel[2h]))",
            "histogram_quantile(0.9, avg_over_time(sel[2h]))",
            // No range function at all.
            "histogram_quantile(0.9, sel)",
            "histogram_count(sel)",
            "abs(sel)",
            "sel",
        ] {
            let query = call
                .replace("sel[2h]", &format!("{x}[2h]"))
                .replace("sel", x);
            assert_raw_answer(&panics, &raw, &query);
        }
    }

    // A form the matrix does not name around `rate` or `increase`. Those have a
    // served float row and the kind is not known before the answer, so the
    // source is asked, for floats alone.
    let asked = HoursSource::new(everything(), Mode::PanicsOnForm);
    for x in ["h", r#"{__name__=~"x|y"}"#] {
        for call in [
            "rate(sel[2h])",
            "increase(sel[2h])",
            "histogram_quantile(0.5, rate(sel[2h]))",
            "histogram_quantile(0.9, increase(sel[2h]))",
            "histogram_quantile(0.9, sum by (job, le) (rate(sel[2h])))",
            "histogram_quantile(scalar(vector(0.9)), rate(sel[2h]))",
            "histogram_count(rate(sel[2h]))",
            "histogram_sum(increase(sel[2h]))",
            "histogram_avg(rate(sel[2h]))",
            "histogram_fraction(0, 1, rate(sel[2h]))",
        ] {
            let query = call.replace("sel", x);
            assert_raw_answer(&asked, &raw, &query);
            assert!(!asked.take().0.is_empty(), "{query}");
        }
    }
}

#[test]
fn a_selector_under_a_subquery_is_never_asked() {
    let raw = HoursSource::new(everything(), Mode::Default);
    let panics = HoursSource::new(everything(), Mode::Panics);
    for query in [
        "rate(m[2h:30m])",
        "max_over_time(rate(m[1h])[2h:30m])",
        "absent_over_time(count_over_time(m[1h])[2h:30m])",
        "sum_over_time((sum by (job) (increase(m[1h])) * 2)[2h:30m])",
        "max_over_time(histogram_count(increase(h[1h]))[2h:30m])",
        "max_over_time(histogram_quantile(0.9, rate(h[1h]))[2h:30m])",
        "last_over_time(max_over_time(delta(m[1h])[1h:20m])[2h:30m])",
    ] {
        assert_raw_answer(&panics, &raw, query);
    }

    // The other operand of the same expression is still asked, on either side
    // of the subquery.
    let hours = HoursSource::new(everything(), Mode::Answers);
    for query in [
        "max_over_time(rate(m[1h])[2h:30m]) + changes(m[1h])",
        "changes(m[1h]) + max_over_time(rate(m[1h])[2h:30m])",
    ] {
        assert_eq!(
            outcome(&hours, query, When::At(180)),
            outcome(&raw, query, When::At(180)),
            "{query}"
        );
        let rows: Vec<FloatRow> = hours.take().0.iter().map(|r| r.float_row).collect();
        assert_eq!(rows, [FloatRow::Changes], "{query}");
    }
}

#[test]
fn a_source_that_says_no_costs_no_answer_and_one_call_per_selector() {
    let raw = HoursSource::new(everything(), Mode::Default);
    let says_no = HoursSource::new(everything(), Mode::SaysNo);
    let grid = When::Grid(60, 240, 30);
    let steps = 7;
    for (query, instant_calls, grid_calls) in [
        // At the top level of a range query: one call for the grid.
        ("rate(m[2h])", 1, 1),
        ("-rate(m[2h])", 1, 1),
        ("count_over_time(m[2h])", 1, 1),
        ("absent_over_time(m[2h])", 1, 1),
        // A nested form is asked once, not again for its inner call.
        ("histogram_quantile(0.9, rate(h[2h]))", 1, 1),
        ("histogram_count((increase(h[2h])))", 1, 1),
        // Anywhere else: one call per selector and step.
        ("sum(rate(m[2h]))", 1, steps),
        ("sum(histogram_sum(rate(h[2h])))", 1, steps),
        ("abs(delta(m[2h]))", 1, steps),
        ("rate(m[2h]) / rate(m[1h])", 2, 2 * steps),
    ] {
        for (when, calls) in [(When::At(180), instant_calls), (grid, grid_calls)] {
            let want = outcome(&raw, query, when);
            assert!(want.result.is_ok(), "{query}: {want:?}");
            assert_eq!(outcome(&says_no, query, when), want, "{query} {when:?}");
            let (requests, raw_reads) = says_no.take();
            assert_eq!(requests.len(), calls, "{query} {when:?}: calls");
            // It reads what a source without hours reads.
            assert_eq!(raw_reads, raw.take().1, "{query} {when:?}: raw reads");
        }
    }

    // An error is no "no".
    let fails = HoursSource::new(everything(), Mode::Fails);
    for query in ["rate(m[2h])", "sum(rate(m[2h]))", "count_over_time(m[2h])"] {
        for when in [When::At(180), grid] {
            let err = evaluate(&fails, query, when).expect_err("the source failed");
            assert!(
                matches!(err, Error::Source(SourceError::Backend(_))),
                "{query}: {err:?}"
            );
            assert_eq!(fails.take().1, 0, "{query}: read raw samples");
        }
    }
}

/// The series turns from floats to histograms at 90m and ends at 242m, so the
/// source says yes at 40m and 80m, no from 120m to 240m, and yes at 280m.
#[test]
fn a_source_may_say_no_at_some_steps_of_a_grid() {
    let hours = HoursSource::new(both_kinds(), Mode::Answers);
    let raw = HoursSource::new(both_kinds(), Mode::Default);
    let query = r#"sum(rate(x{job="turns"}[30m]))"#;
    let grid = When::Grid(40, 280, 40);

    let want = outcome(&raw, query, grid);
    let minutes: Vec<i64> = want
        .result
        .iter()
        .flatten()
        .flat_map(|(_, points)| points.iter().map(|(ts_ns, ..)| ts_ns / MIN_NS))
        .collect();
    assert_eq!(minutes, [40, 80, 120, 160, 200, 240]);
    assert_eq!(outcome(&hours, query, grid), want);
    let (requests, _) = hours.take();
    assert_eq!(requests.len(), 7, "each step is asked, also after a no");

    // Raw samples are read at the four steps the source declines, and at no
    // other.
    for (minute, declined) in [
        (40, false),
        (80, false),
        (120, true),
        (160, true),
        (200, true),
        (240, true),
        (280, false),
    ] {
        outcome(&hours, query, When::At(minute));
        assert_eq!(hours.take().1 > 0, declined, "{minute}m");
    }
}

#[test]
fn a_refusal_from_the_combiner_is_an_error() {
    let refused = HourFault::Refused;
    let rate = [
        "rate(m[3h])",
        "sum(increase(m[3h]))",
        "histogram_quantile(0.9, rate(h[3h]))",
        "sum(histogram_count(increase(h[3h])))",
    ];
    // The last two match a series without float samples, so only the check of
    // the histogram hours can raise their fault.
    let any = [
        "last_over_time(m[130m])",
        "sum(count_over_time(h[130m]))",
        r#"count_over_time(h{fixture="turns_gauge"}[130m])"#,
        r#"sum(count_over_time(h{fixture="turns_gauge"}[130m]))"#,
    ];
    let cases: [(Rule, &[&str], &[HourFault]); 5] = [
        (
            Rule::ResetCondition,
            &rate,
            &[refused(CombineRefusal::ConditionFailed)],
        ),
        (
            Rule::HourOrder,
            &any,
            &[refused(CombineRefusal::NotAscending)],
        ),
        (
            Rule::Clipping,
            &any,
            &[refused(CombineRefusal::OutsideWindow)],
        ),
        (
            Rule::RawForCutHours,
            &any,
            &[
                HourFault::NoRawSamples { hour: 0 },
                HourFault::NoRawSamples { hour: 1 },
                HourFault::NoRawSamples { hour: 2 },
            ],
        ),
        (
            Rule::HistogramKind,
            &["rate(h[3h])", "sum(increase(h[3h]))"],
            &[HourFault::HistogramNotAsked],
        ),
    ];
    for (rule, queries, faults) in cases {
        let source = HoursSource::new(everything(), Mode::Breaks(rule));
        for query in queries {
            for when in [When::At(180), When::Grid(165, 180, 15)] {
                let err = evaluate(&source, query, when).expect_err("the contract is broken");
                assert!(
                    matches!(&err, Error::Source(SourceError::Hours(f)) if faults.contains(f)),
                    "{rule:?} {query} {when:?}: {err:?}"
                );
                assert_eq!(source.take().1, 0, "{rule:?} {query}: read raw samples");
            }
        }
    }
}

#[test]
fn offset_and_at_shift_the_window_that_is_asked_for() {
    let source = HoursSource::new(everything(), Mode::Answers);
    // The minute each step's window ends at, for an instant query at 180m and
    // for the grid 120m, 150m, 180m.
    let cases: [(&str, i64, [i64; 3]); 8] = [
        ("", 180, [120, 150, 180]),
        ("offset 25m", 155, [95, 125, 155]),
        ("offset -25m", 205, [145, 175, 205]),
        ("@ 5400", 90, [90, 90, 90]),
        ("@ 5400 offset 25m", 65, [65, 65, 65]),
        ("@ start()", 180, [120, 120, 120]),
        ("@ end()", 180, [180, 180, 180]),
        ("@ end() offset -5m", 185, [185, 185, 185]),
    ];
    let range_min = 70;
    let window = |eval_min: i64, end_min: i64| RangeWindow {
        start_ns: (end_min - range_min) * MIN_NS,
        end_ns: end_min * MIN_NS,
        range_ns: range_min * MIN_NS,
        eval_ts_ns: eval_min * MIN_NS,
    };
    for (modifier, at, ends) in cases {
        for call in [
            "rate(sel)",
            "absent_over_time(sel)",
            "histogram_sum(rate(sel))",
        ] {
            let query = call.replace("sel", &format!("m[{range_min}m] {modifier}"));
            let steps: Vec<RangeWindow> = [120, 150, 180]
                .into_iter()
                .zip(ends)
                .map(|(eval, end)| window(eval, end))
                .collect();
            let asked = |query: &str, when| -> Vec<Vec<RangeWindow>> {
                evaluate(&source, query, when).expect("evaluates");
                let (requests, raw_reads) = source.take();
                assert_eq!(raw_reads, 0, "{query}");
                requests.into_iter().map(|r| r.windows).collect()
            };
            assert_eq!(
                asked(&query, When::At(180)),
                [vec![window(180, at)]],
                "{query}"
            );
            let grid = When::Grid(120, 180, 30);
            assert_eq!(asked(&query, grid), std::slice::from_ref(&steps), "{query}");
            let per_step: Vec<Vec<RangeWindow>> = steps.iter().map(|w| vec![*w]).collect();
            assert_eq!(asked(&format!("sum({query})"), grid), per_step, "{query}");
        }
    }
}

/// The engine decides from the plan which matcher sets it fetches raw samples
/// for, so the evaluator has to ask for exactly the planned rows.
#[test]
fn the_rows_asked_for_are_the_planned_rows() {
    let source = HoursSource::new(Vec::new(), Mode::SaysNo);
    let mut queries: Vec<String> = [
        "rate((m[1h])) + sum_over_time(m[1h])",
        "histogram_quantile(0.5, rate(h[1h]))",
        "histogram_quantile((0.9), (rate((h[1h]))))",
        "histogram_quantile(0.9, sum(rate(h[1h])))",
        "histogram_count(rate(h[1h])) - histogram_count(increase(h[1h]))",
        "histogram_count(-increase(h[1h]))",
        "histogram_count(delta(h[1h]))",
        "quantile_over_time(scalar(count_over_time(n[1h])), m[1h])",
        "predict_linear(m[1h], scalar(irate(n[1h])))",
        "deriv(m[1h]) or max_over_time(rate(m[1h])[6h:1h])",
        "topk(scalar(resets(n[1h])), abs(idelta(m[1h])))",
    ]
    .map(String::from)
    .to_vec();
    queries.extend(FloatRow::ALL.iter().filter_map(|row| {
        let two_arguments = matches!(row, FloatRow::QuantileOverTime | FloatRow::PredictLinear);
        (!two_arguments).then(|| format!("{}(m[1h])", row.function()))
    }));
    for query in &queries {
        let planned = plan_selectors_with_rows(query, 0, 0).expect("parses");
        let mut want: Vec<(FloatRow, Option<HistogramForm>, Vec<LabelMatcher>)> = planned
            .into_iter()
            .filter_map(|p| Some((p.float_row?, p.histogram_row, p.plan.matchers)))
            .collect();
        Evaluator::new()
            .eval_instant(&source, query, 0)
            .expect("evaluates");
        let mut got: Vec<_> = source
            .take()
            .0
            .into_iter()
            .map(|r| (r.float_row, r.form, r.matchers))
            .collect();
        // The evaluator need not visit the selectors in plan order.
        want.sort_by_key(|(row, ..)| row.function());
        got.sort_by_key(|(row, ..)| row.function());
        assert_eq!(got, want, "{query}");
    }
}

/// A source without an override, such as [`TestSource`], is read raw.
#[test]
fn the_default_source_has_no_hours() {
    assert!(TestSource::new().hour_source().is_none());
}
