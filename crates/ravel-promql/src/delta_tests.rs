//! Evaluation over delta samples (ADR-5698 decision 7), through the instant
//! and the range endpoint.
//!
//! Times are in seconds unless a name says otherwise.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use proptest::prelude::*;
use ravel_segment::merge::Temporality::{self, Cumulative, Delta};
use ravel_segment::merge::TemporalityRuns;
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, TimeRange};

use crate::eval::{
    Annotations, Error, Evaluator, MAX_NAMED_MIXED_SERIES, RangeValue, STALE_NAN_BITS, Value,
};
use crate::histogram::{CUSTOM_BUCKETS_SCALE, FloatHistogram, ResetHint, Span};
use crate::hour_stats::{HourAnswer, HourRequest, HourSource};
use crate::source::{
    HistogramSample, HistogramSeriesData, LabelMatcher, SeriesData, SeriesSource, SourceError,
};
use crate::testsource::TestSource;

const S: i64 = 1_000_000_000;
const STALE: f64 = f64::from_bits(STALE_NAN_BITS);
/// The warning for the series `{__name__="m", k="K"}`.
fn mixed_warning(k: &str) -> String {
    format!(
        "series {{__name__=\"m\", k=\"{k}\"}} has both cumulative and delta samples where it is \
         evaluated, so it has no value there"
    )
}

/// `m{k="K"}`.
fn labels(k: &str) -> LabelSet {
    let label = |name: &str, value: &str| Label {
        name: name.to_string(),
        value: value.to_string(),
    };
    LabelSet::new(vec![label(METRIC_NAME_LABEL, "m"), label("k", k)]).expect("valid labels")
}

/// `samples` in the order a source gives them, with their runs.
fn ordered<V: Clone>(samples: &[(i64, V, Temporality)]) -> (Vec<(i64, V)>, TemporalityRuns) {
    let mut samples = samples.to_vec();
    samples.sort_by_key(|(ts, _, kind)| (*ts, *kind));
    let mut runs = TemporalityRuns::cumulative();
    for (index, (_, _, kind)) in samples.iter().enumerate() {
        runs.push(index, *kind);
    }
    let samples = samples.into_iter().map(|(ts, v, _)| (ts * S, v)).collect();
    (samples, runs)
}

fn floats(k: &str, samples: &[(i64, f64, Temporality)]) -> SeriesData {
    let (samples, runs) = ordered(samples);
    let samples = samples
        .into_iter()
        .map(|(ts_ns, value)| Sample { ts_ns, value })
        .collect();
    SeriesData::with_temporality(labels(k), samples, runs)
}

fn histograms(k: &str, samples: &[(i64, FloatHistogram, Temporality)]) -> HistogramSeriesData {
    let (samples, runs) = ordered(samples);
    let samples = samples
        .into_iter()
        .map(|(ts_ns, value)| HistogramSample { ts_ns, value })
        .collect();
    HistogramSeriesData::with_temporality(labels(k), samples, runs)
}

fn of_floats(samples: &[(i64, f64, Temporality)]) -> TestSource {
    TestSource::new().with_series_data(floats("f", samples))
}

fn of_histograms(samples: &[(i64, FloatHistogram, Temporality)]) -> TestSource {
    TestSource::new().with_histogram_series_data(histograms("h", samples))
}

fn deltas(samples: &[(i64, f64)]) -> TestSource {
    let samples: Vec<_> = samples.iter().map(|&(ts, v)| (ts, v, Delta)).collect();
    of_floats(&samples)
}

/// A histogram of the given positive buckets, from bucket index 1. The hint is
/// the one a delta histogram is stored with.
fn histogram(scale: i32, buckets: &[f64]) -> FloatHistogram {
    let count: f64 = buckets.iter().sum();
    FloatHistogram {
        counter_reset_hint: ResetHint::Gauge,
        scale,
        zero_threshold: 0.0,
        zero_count: 0.0,
        count,
        sum: count * 0.1,
        positive_spans: vec![Span {
            offset: 1,
            length: u32::try_from(buckets.len()).expect("few buckets"),
        }],
        negative_spans: Vec::new(),
        positive_buckets: buckets.to_vec(),
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    }
}

/// One element's value, comparable bit for bit.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Bits {
    Float(u64),
    Histogram(Vec<u64>, String),
}

fn float_bits(value: f64) -> Bits {
    Bits::Float(value.to_bits())
}

fn histogram_bits(h: &FloatHistogram) -> Bits {
    let mut bits = vec![h.zero_threshold, h.zero_count, h.count, h.sum];
    bits.extend(&h.positive_buckets);
    bits.push(f64::MAX);
    bits.extend(&h.negative_buckets);
    bits.push(f64::MAX);
    bits.extend(&h.custom_values);
    let shape = format!(
        "{:?} {} {:?} {:?}",
        h.counter_reset_hint, h.scale, h.positive_spans, h.negative_spans
    );
    Bits::Histogram(bits.into_iter().map(f64::to_bits).collect(), shape)
}

fn bits(value: f64, histogram: Option<&FloatHistogram>) -> Bits {
    histogram.map_or_else(|| float_bits(value), histogram_bits)
}

/// `(step in seconds, k label)` to the value there, and the annotations.
type Answer = (BTreeMap<(i64, String), Bits>, Annotations);

fn k_of(labels: &LabelSet) -> String {
    labels.get("k").unwrap_or_default().to_string()
}

fn instant_with(
    evaluator: &Evaluator,
    source: &dyn SeriesSource,
    query: &str,
    t: i64,
) -> Result<Answer, Error> {
    let (value, annotations) = evaluator.eval_instant_annotated(source, query, t * 1_000)?;
    let Value::Vector(vector) = value else {
        panic!("{query}: expected a vector, got {value:?}");
    };
    let mut out = BTreeMap::new();
    for s in vector {
        let value = bits(s.value, s.histogram.as_ref());
        let before = out.insert((t, k_of(&s.labels)), value);
        assert_eq!(before, None, "{query}: one element per series");
    }
    Ok((out, annotations))
}

fn range_with(
    evaluator: &Evaluator,
    source: &dyn SeriesSource,
    query: &str,
    (start, end, step): (i64, i64, i64),
) -> Result<Answer, Error> {
    let (value, annotations) = evaluator.eval_range_hist_annotated(
        source,
        query,
        start * 1_000,
        end * 1_000,
        step * 1_000,
    )?;
    let RangeValue::Matrix(matrix) = value else {
        panic!("{query}: expected a matrix, got {value:?}");
    };
    let mut out = BTreeMap::new();
    for (labels, samples) in matrix {
        for s in samples {
            let value = bits(s.value, s.histogram.as_ref());
            let before = out.insert((s.ts_ns / S, k_of(&labels)), value);
            assert_eq!(before, None, "{query}: one element per series and step");
        }
    }
    Ok((out, annotations))
}

/// `query` at `t` by both endpoints, which must agree: the value of the only
/// element, if there is one, and the warnings.
fn at(source: &TestSource, query: &str, t: i64) -> (Option<Bits>, Vec<String>) {
    let evaluator = Evaluator::new();
    let instant = instant_with(&evaluator, source, query, t).expect(query);
    let range = range_with(&evaluator, source, query, (t, t, 60)).expect(query);
    assert_eq!(instant, range, "{query}");
    let (values, annotations) = instant;
    assert!(values.len() <= 1, "{query}: {values:?}");
    let value = values.into_values().next();
    (value, annotations.warnings().to_vec())
}

/// [`at`] for a query that raises no warning.
fn value_at(source: &TestSource, query: &str, t: i64) -> Option<Bits> {
    let (value, warnings) = at(source, query, t);
    assert_eq!(warnings, Vec::<String>::new(), "{query}");
    value
}

/// Counts the float reads, to tell a cached step from one read again.
struct Counting {
    inner: TestSource,
    reads: AtomicUsize,
}

impl Counting {
    fn new(inner: TestSource) -> Self {
        Counting {
            inner,
            reads: AtomicUsize::new(0),
        }
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }
}

impl SeriesSource for Counting {
    fn query(
        &self,
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> Result<Vec<SeriesData>, SourceError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.query(matchers, window)
    }

    fn query_histograms(
        &self,
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> Result<Vec<HistogramSeriesData>, SourceError> {
        self.inner.query_histograms(matchers, window)
    }
}

/// Every range function, `V` standing for its range vector. All but
/// `absent_over_time` reduce a series.
const RANGE_FUNCTIONS: [&str; 20] = [
    "rate(V)",
    "increase(V)",
    "irate(V)",
    "resets(V)",
    "delta(V)",
    "idelta(V)",
    "changes(V)",
    "deriv(V)",
    "predict_linear(V, 60)",
    "avg_over_time(V)",
    "min_over_time(V)",
    "max_over_time(V)",
    "sum_over_time(V)",
    "count_over_time(V)",
    "stddev_over_time(V)",
    "stdvar_over_time(V)",
    "quantile_over_time(0.5, V)",
    "present_over_time(V)",
    "last_over_time(V)",
    "absent_over_time(V)",
];

const COUNTER_FUNCTIONS: [&str; 4] = ["rate(V)", "increase(V)", "irate(V)", "resets(V)"];

/// Values whose plain running sum differs from the compensated one, here by
/// the whole 1.0 that 1e16 absorbs.
const LOSSY: [(i64, f64); 4] = [(100, 0.1), (160, 1e16), (220, 1.0), (280, -1e16)];

#[test]
fn increase_over_delta_series_is_bit_identical_to_ordered_sum() {
    let source = deltas(&LOSSY);
    let plain: f64 = LOSSY.iter().map(|(_, v)| v).sum();
    let increase = value_at(&source, "increase(m[5m])", 300).expect("a value");
    assert_eq!(
        Some(&increase),
        value_at(&source, "sum_over_time(m[5m])", 300).as_ref()
    );
    assert_ne!(
        increase,
        float_bits(plain),
        "the values tell the sums apart"
    );
    assert_eq!(increase, float_bits(1.1));

    // One sample is enough, and the empty window has no value.
    assert_eq!(
        value_at(&source, "increase(m[1m])", 280),
        Some(float_bits(-1e16))
    );
    assert_eq!(value_at(&source, "increase(m[1m])", 400), None);
    // The left end is open: the sample at 220 is not in (220, 280].
    assert_eq!(
        value_at(&source, "count_over_time(m[1m])", 280),
        Some(float_bits(1.0))
    );

    // Non-finite sums, and values that go down, are the same code's answer.
    for samples in [
        vec![(1, f64::INFINITY), (2, 1.0)],
        vec![(1, f64::INFINITY), (2, f64::NEG_INFINITY)],
        vec![(1, f64::NAN), (2, 1.0)],
        vec![(1, -0.0)],
        vec![(1, 9.0), (2, 0.3), (3, 0.1)],
    ] {
        let source = deltas(&samples);
        assert_eq!(
            value_at(&source, "increase(m[5m])", 10),
            value_at(&source, "sum_over_time(m[5m])", 10),
            "{samples:?}"
        );
    }
}

#[test]
fn rate_over_delta_series_divides_sum_by_range_without_extrapolation() {
    // The samples cover a sixth of the range, so extrapolation would show.
    let source = deltas(&[(200, 3.0), (225, 4.0), (250, 5.0)]);
    assert_eq!(
        value_at(&source, "rate(m[5m])", 300),
        Some(float_bits(12.0 / 300.0))
    );
    assert_eq!(
        value_at(&source, "increase(m[5m])", 300),
        Some(float_bits(12.0))
    );
    // One sample is enough.
    assert_eq!(
        value_at(&source, "rate(m[1m])", 200),
        Some(float_bits(3.0 / 60.0))
    );

    // The info about the metric's name does not depend on the temporality.
    let (_, annotations) =
        instant_with(&Evaluator::new(), &source, "rate(m[5m])", 300).expect("answer");
    assert_eq!(annotations.infos().len(), 1);

    let lossy = deltas(&LOSSY);
    assert_eq!(
        value_at(&lossy, "rate(m[5m])", 300),
        Some(float_bits(1.1 / 300.0))
    );

    // The range goes to seconds as `range_seconds` does, which parts from the
    // single division at this length.
    let (seconds, divided) = (1.0 + 118_000_000.0 / 1e9, 1_118.0 / 1_000.0);
    assert_ne!(f64::to_bits(seconds), f64::to_bits(divided));
    let rate = value_at(&deltas(&[(200, 7.0)]), "rate(m[1118ms])", 200);
    assert_eq!(rate, Some(float_bits(7.0 / seconds)));
}

#[test]
fn irate_over_delta_series_needs_two_samples() {
    // The last sample is smaller than the one before it, and larger.
    let source = deltas(&[(200, 90.0), (225, 40.0), (245, 60.0)]);
    assert_eq!(
        value_at(&source, "irate(m[5m])", 230),
        Some(float_bits(40.0 / 25.0))
    );
    assert_eq!(
        value_at(&source, "irate(m[5m])", 300),
        Some(float_bits(60.0 / 20.0))
    );
    assert_eq!(value_at(&source, "irate(m[5m])", 210), None);
    assert_eq!(value_at(&source, "irate(m[5m])", 100), None);
}

#[test]
fn resets_over_delta_series_is_zero() {
    let values = [(100, 9.0), (160, 3.0), (220, 5.0), (280, 1.0)];
    assert_eq!(
        value_at(&deltas(&values), "resets(m[5m])", 300),
        Some(float_bits(0.0))
    );
    assert_eq!(
        value_at(&deltas(&values[..1]), "resets(m[5m])", 300),
        Some(float_bits(0.0))
    );
    let cumulative: Vec<_> = values.iter().map(|&(ts, v)| (ts, v, Cumulative)).collect();
    let source = of_floats(&cumulative);
    assert_eq!(
        value_at(&source, "resets(m[5m])", 300),
        Some(float_bits(2.0))
    );
}

/// The functions that do not read a counter, and an instant selector, give a
/// delta series the answer the same values have in a cumulative one.
#[test]
fn other_functions_read_the_stored_values_of_a_delta_series() {
    let values = [(100, 9.0), (160, 0.3), (220, 0.3), (280, 5.0)];
    let of = |kind| {
        let samples: Vec<_> = values.iter().map(|&(ts, v)| (ts, v, kind)).collect();
        of_floats(&samples)
    };
    let of_hist = |kind| {
        let samples: Vec<_> = values
            .iter()
            .map(|&(ts, v)| (ts, histogram(0, &[v, 1.0]), kind))
            .collect();
        of_histograms(&samples)
    };
    let stored = RANGE_FUNCTIONS
        .iter()
        .filter(|f| !COUNTER_FUNCTIONS.contains(f))
        .map(|f| f.replace('V', "m[5m]"))
        .chain(["m", "-m", "timestamp(m)", "sum(m)", "m offset 1m"].map(String::from));
    for query in stored {
        assert_eq!(
            at(&of(Delta), &query, 300),
            at(&of(Cumulative), &query, 300),
            "{query}"
        );
        assert_eq!(
            at(&of_hist(Delta), &query, 300),
            at(&of_hist(Cumulative), &query, 300),
            "{query}"
        );
    }
    for query in COUNTER_FUNCTIONS.map(|f| f.replace('V', "m[5m]")) {
        assert_ne!(
            at(&of(Delta), &query, 300),
            at(&of(Cumulative), &query, 300),
            "{query}"
        );
    }
}

/// The series past the cap are counted in one warning. The source holds them in
/// reverse label order, and the named ones are the first in label order.
#[test]
fn mixed_temporality_warnings_name_ten_series_and_count_the_rest() {
    assert_eq!(MAX_NAMED_MIXED_SERIES, 10);
    let evaluator = Evaluator::new();
    let samples = [(100, 1.0, Cumulative), (160, 2.0, Delta)];
    for (series, unnamed) in [(10, None), (11, Some(1)), (25, Some(15))] {
        let source = (0..series).rev().fold(TestSource::new(), |source, i| {
            source.with_series_data(floats(&format!("s{i:02}"), &samples))
        });
        let mut want: Vec<_> = (0..10)
            .map(|i| mixed_warning(&format!("s{i:02}")))
            .collect();
        want.extend(unnamed.map(|n| {
            format!(
                "no value for {n} more series for the same reason: both cumulative and delta \
                 samples where they are evaluated"
            )
        }));
        for query in ["rate(m[5m])", "sum(rate(m[5m]))"] {
            let instant = instant_with(&evaluator, &source, query, 300).expect(query);
            let range = range_with(&evaluator, &source, query, (300, 320, 10)).expect(query);
            for (values, annotations) in [instant, range] {
                assert!(values.is_empty(), "{query}: {values:?}");
                assert_eq!(annotations.warnings(), want, "{query}, {series} series");
                let mixed = annotations.mixed_temporality().expect("mixed windows");
                assert_eq!(
                    (mixed.series, mixed.warnings),
                    (series, want.as_slice()),
                    "{query}"
                );
            }
        }
    }
}

/// The typed fact is there for a range function, for an instant selector whose
/// most recent timestamp holds both kinds, and for a window inside a subquery.
/// It holds no warning of another cause, and none of those alone raises it.
#[test]
fn the_mixed_temporality_fact_holds_its_own_warnings_only() {
    let evaluator = Evaluator::new();
    let source = of_floats(&[(100, 1.0, Cumulative), (100, 2.0, Delta)]);
    let quantile = "quantile value should be between 0 and 1, got 1.5".to_string();
    let mixed = mixed_warning("f");
    for (query, warnings) in [
        ("rate(m[5m])", vec![mixed.clone()]),
        ("m", vec![mixed.clone()]),
        (
            "max_over_time(increase(m[1m])[5m:30s])",
            vec![mixed.clone()],
        ),
        (
            "quantile(1.5, vector(1)) or quantile_over_time(1.5, m[5m])",
            vec![quantile.clone(), mixed.clone()],
        ),
    ] {
        let (_, annotations) = instant_with(&evaluator, &source, query, 120).expect(query);
        assert_eq!(annotations.warnings(), warnings, "{query}");
        let fact = annotations.mixed_temporality().expect(query);
        let want = std::slice::from_ref(&mixed);
        assert_eq!((fact.series, fact.warnings), (1, want), "{query}");
    }

    let (_, annotations) =
        instant_with(&evaluator, &source, "quantile(1.5, vector(1))", 120).expect("answer");
    assert_eq!(annotations.warnings(), [quantile]);
    assert_eq!(annotations.mixed_temporality(), None);
}

#[test]
fn mixed_temporality_window_yields_no_sample_and_a_warning() {
    let kinds = [
        (100, Cumulative),
        (160, Cumulative),
        (220, Delta),
        (280, Delta),
    ];
    let float: Vec<_> = kinds.iter().map(|&(ts, k)| (ts, ts as f64, k)).collect();
    let hist: Vec<_> = kinds
        .iter()
        .map(|&(ts, k)| (ts, histogram(0, &[ts as f64]), k))
        .collect();
    // Beside the mixed series, one cumulative and one delta.
    let of_kind = |kind| -> Vec<_> { float.iter().map(|&(ts, v, _)| (ts, v, kind)).collect() };
    let source = TestSource::new()
        .with_series_data(floats("c", &of_kind(Cumulative)))
        .with_series_data(floats("d", &of_kind(Delta)))
        .with_series_data(floats("f", &float))
        .with_histogram_series_data(histograms("h", &hist));
    let evaluator = Evaluator::new();
    for function in RANGE_FUNCTIONS {
        if function.starts_with("absent") {
            continue;
        }
        let query = function.replace('V', "m[5m]");
        let instant = instant_with(&evaluator, &source, &query, 300).expect(&query);
        // Three steps whose windows hold both kinds: one warning per series.
        let range = range_with(&evaluator, &source, &query, (300, 320, 10)).expect(&query);
        for (answer, steps) in [(&instant, 1), (&range, 3)] {
            let (values, annotations) = answer;
            let of = |k: &str| values.keys().filter(|(_, key)| key == k).count();
            assert_eq!((of("f"), of("h")), (0, 0), "{query}: {values:?}");
            assert_eq!((of("c"), of("d")), (steps, steps), "{query}: {values:?}");
            let mut mixed: Vec<_> = annotations.warnings().to_vec();
            mixed.sort();
            assert_eq!(mixed, [mixed_warning("f"), mixed_warning("h")], "{query}");
        }
    }

    // Each series has its own rule in one answer.
    let (values, _) = instant_with(&evaluator, &source, "increase(m[5m])", 300).expect("answer");
    assert_eq!(values[&(300, "d".to_string())], float_bits(760.0));
    // 180 over the 180 s sampled, extended by 20 s to the window's end and by
    // half an interval at its start (100 s is past the 66 s threshold).
    assert_eq!(
        values[&(300, "c".to_string())],
        float_bits(180.0 * (230.0 / 180.0))
    );
}

#[test]
fn absent_over_time_is_empty_over_a_mixed_window() {
    let float = [(100, 1.0, Cumulative), (160, 2.0, Delta)];
    let hist = float.map(|(ts, v, k)| (ts, histogram(0, &[v]), k));
    for source in [of_floats(&float), of_histograms(&hist)] {
        assert_eq!(value_at(&source, "absent_over_time(m[5m])", 200), None);
        let gone = value_at(&source, "absent_over_time(m[1m])", 500);
        assert_eq!(gone, Some(float_bits(1.0)));
    }
}

#[test]
fn histogram_rate_over_delta_native_histograms_adds_buckets() {
    let hists = |samples: &[(i64, FloatHistogram)]| {
        let samples: Vec<_> = samples
            .iter()
            .map(|(ts, h)| (*ts, h.clone(), Delta))
            .collect();
        of_histograms(&samples)
    };
    // The second population is smaller, which a counter would call a reset.
    let source = hists(&[
        (200, histogram(0, &[4.0, 8.0])),
        (225, histogram(0, &[1.0, 2.0])),
        (250, histogram(0, &[3.0, 5.0])),
    ]);
    let mut sum = histogram(0, &[8.0, 15.0]);
    sum.sum = 12.0 * 0.1 + 3.0 * 0.1 + 8.0 * 0.1;
    let increase = value_at(&source, "increase(m[5m])", 300).expect("a value");
    assert_eq!(increase, histogram_bits(&sum));
    assert_eq!(
        value_at(&source, "sum_over_time(m[5m])", 300),
        Some(increase)
    );
    let mut rate = sum.clone();
    rate.div(300.0);
    assert_eq!(
        value_at(&source, "rate(m[5m])", 300),
        Some(histogram_bits(&rate))
    );

    // One sample is enough for both; `irate` needs two.
    let one = histogram(0, &[4.0, 8.0]);
    assert_eq!(
        value_at(&source, "increase(m[1m])", 200),
        Some(histogram_bits(&one))
    );
    let mut one_rate = one.clone();
    one_rate.div(60.0);
    assert_eq!(
        value_at(&source, "rate(m[1m])", 200),
        Some(histogram_bits(&one_rate))
    );
    assert_eq!(value_at(&source, "irate(m[1m])", 200), None);
    let mut last = histogram(0, &[3.0, 5.0]);
    last.div(25.0);
    // `value_at` also asserts that no "not a counter" warning is raised.
    assert_eq!(
        value_at(&source, "irate(m[5m])", 300),
        Some(histogram_bits(&last))
    );
    assert_eq!(
        value_at(&source, "resets(m[5m])", 300),
        Some(float_bits(0.0))
    );

    // The same samples as a cumulative gauge do raise it.
    let cumulative = of_histograms(&[
        (225, histogram(0, &[1.0, 2.0]), Cumulative),
        (250, histogram(0, &[3.0, 5.0]), Cumulative),
    ]);
    let (_, warnings) = at(&cumulative, "irate(m[5m])", 300);
    assert_eq!(warnings, ["this native histogram metric is not a counter"]);

    // `histogram_quantile` takes the rate's output.
    let quantile = "histogram_quantile(0.5, V)";
    let of_rate = value_at(&source, &quantile.replace('V', "rate(m[5m])"), 300);
    let of_sum = value_at(
        &source,
        &quantile.replace('V', "sum_over_time(m[5m]) / 300"),
        300,
    );
    assert!(of_rate.is_some());
    assert_eq!(of_rate, of_sum);
}

/// Schemas that convert are added at the coarser one. Families and custom
/// bounds that do not add up have no value, as under `sum_over_time`; `irate`
/// adds nothing, so it answers.
#[test]
fn delta_histograms_that_do_not_add_up_follow_sum_over_time() {
    let custom = |bounds: &[f64]| {
        let mut h = histogram(0, &[1.0, 2.0]);
        h.scale = CUSTOM_BUCKETS_SCALE;
        h.positive_spans[0].offset = 0;
        h.custom_values = bounds.to_vec();
        h
    };
    for (first, second, adds) in [
        (histogram(1, &[1.0, 2.0]), histogram(0, &[3.0]), true),
        (custom(&[1.0, 2.0]), custom(&[1.0, 2.0]), true),
        (custom(&[1.0, 2.0]), custom(&[1.0, 3.0]), false),
        (custom(&[1.0, 2.0]), histogram(0, &[3.0]), false),
    ] {
        let source = of_histograms(&[(200, first, Delta), (225, second.clone(), Delta)]);
        let sum = value_at(&source, "sum_over_time(m[5m])", 300);
        assert_eq!(sum.is_some(), adds, "{second:?}");
        assert_eq!(value_at(&source, "increase(m[5m])", 300), sum);
        assert_eq!(value_at(&source, "rate(m[5m])", 300).is_some(), adds);
        let mut last = second;
        last.div(25.0);
        assert_eq!(
            value_at(&source, "irate(m[5m])", 300),
            Some(histogram_bits(&last))
        );
    }
}

/// Neither value is served, whichever of the two is larger.
#[test]
fn an_instant_selector_gives_no_value_where_both_kinds_share_the_newest_timestamp() {
    for (total, change) in [(100.0, 3.0), (3.0, 100.0), (5.0, 5.0)] {
        let float = [
            (100, 1.0, Cumulative),
            (200, total, Cumulative),
            (200, change, Delta),
        ];
        let hist = float.map(|(ts, v, k)| (ts, histogram(0, &[v]), k));
        for (source, k) in [(of_floats(&float), "f"), (of_histograms(&hist), "h")] {
            for query in ["m", "-m", "sum(m)", "m offset 10s"] {
                let (value, warnings) = at(&source, query, 250);
                assert_eq!(value, None, "{query}");
                assert_eq!(warnings, [mixed_warning(k)], "{query}");
            }
            // Before the shared timestamp the older sample is served.
            assert!(value_at(&source, "m", 199).is_some());
        }
    }
}

#[test]
fn an_instant_selector_after_a_switch_of_kind_returns_the_newest_sample() {
    for (older, newer) in [(Cumulative, Delta), (Delta, Cumulative)] {
        let float = [(100, 50.0, older), (160, 60.0, older), (220, 7.0, newer)];
        let hist = float.map(|(ts, v, k)| (ts, histogram(0, &[v]), k));
        let source = of_floats(&float);
        assert_eq!(value_at(&source, "m", 219), Some(float_bits(60.0)));
        assert_eq!(value_at(&source, "m", 250), Some(float_bits(7.0)));
        assert_eq!(
            value_at(&source, "timestamp(m)", 250),
            Some(float_bits(220.0))
        );
        let source = of_histograms(&hist);
        let newest = histogram_bits(&histogram(0, &[7.0]));
        assert_eq!(value_at(&source, "m", 250), Some(newest));
    }
}

/// A marker is no sample of its kind: it neither makes a window mixed nor
/// shifts which of the remaining samples is which kind.
#[test]
fn a_staleness_marker_of_the_other_kind_does_not_make_a_window_mixed() {
    let source = of_floats(&[
        (90, STALE, Cumulative),
        (100, STALE, Cumulative),
        (160, 4.0, Delta),
        (170, STALE, Cumulative),
        (220, 1.0, Delta),
    ]);
    assert_eq!(
        value_at(&source, "increase(m[5m])", 300),
        Some(float_bits(5.0))
    );
    assert_eq!(
        value_at(&source, "irate(m[5m])", 300),
        Some(float_bits(1.0 / 60.0))
    );
    let source = of_floats(&[
        (100, 4.0, Cumulative),
        (150, STALE, Delta),
        (160, 6.0, Cumulative),
        (170, 9.0, Cumulative),
    ]);
    assert_eq!(
        value_at(&source, "resets(m[5m])", 300),
        Some(float_bits(0.0))
    );
    assert_eq!(
        value_at(&source, "delta(m[1m])", 170),
        Some(float_bits(4.5))
    );

    // Markers ahead of a real switch: the step that sees one kind on each side
    // of it is found by the live samples' own kinds.
    let source = of_floats(&[
        (10, STALE, Cumulative),
        (20, STALE, Cumulative),
        (100, 1.0, Cumulative),
        (160, 2.0, Delta),
        (220, 3.0, Delta),
    ]);
    assert_eq!(
        value_at(&source, "increase(m[2m])", 230),
        Some(float_bits(5.0))
    );
    let (value, warnings) = at(&source, "increase(m[2m])", 200);
    assert_eq!((value, warnings), (None, vec![mixed_warning("f")]));

    // At one timestamp, a marker beside a live sample of the other kind.
    for (marker, live) in [(Cumulative, Delta), (Delta, Cumulative)] {
        let source = of_floats(&[(100, STALE, marker), (100, 7.0, live)]);
        assert_eq!(value_at(&source, "m", 100), Some(float_bits(7.0)));
        let source = of_floats(&[(100, 7.0, live), (110, STALE, marker)]);
        assert_eq!(value_at(&source, "m", 120), None, "the newest is a marker");
    }
}

#[test]
fn a_range_query_across_a_switch_has_values_then_a_gap_then_values() {
    let float: Vec<_> = (0..20)
        .map(|i| {
            let kind = if i < 10 { Cumulative } else { Delta };
            let value = if i < 10 { 60.0 * i as f64 } else { 60.0 };
            (i * 60, value, kind)
        })
        .collect();
    // The last total is at 540 and the first change at 600. A step's window
    // (t - 180, t] holds both at 600, 660 and 700.
    for query in ["increase(m[3m])", "sum by (k) (increase(m[3m]))"] {
        let answer = range_with(&Evaluator::new(), &of_floats(&float), query, (480, 780, 60));
        let (values, annotations) = answer.expect(query);
        let steps: Vec<_> = values.keys().map(|(t, _)| *t).collect();
        assert_eq!(steps, [480, 540, 720, 780], "{query}");
        for value in values.values() {
            assert_eq!(*value, float_bits(180.0), "{query}");
        }
        assert_eq!(annotations.warnings(), [mixed_warning("f")], "{query}");
    }
}

/// The aggregate evaluates every step from one cached read of the whole grid,
/// which holds both kinds, and each step is still decided by its own window.
#[test]
fn a_cached_step_of_an_aggregate_equals_the_uncached_answer() {
    let float: Vec<_> = (0..40)
        .map(|i| {
            (
                i * 30,
                0.1 * i as f64,
                if i < 20 { Cumulative } else { Delta },
            )
        })
        .collect();
    let hist: Vec<_> = float
        .iter()
        .map(|&(ts, v, k)| (ts, histogram(0, &[v, 1.0]), k))
        .collect();
    let source = Counting::new(
        TestSource::new()
            .with_series_data(floats("f", &float))
            .with_histogram_series_data(histograms("h", &hist)),
    );
    let grid = (300, 1_100, 20);
    for query in [
        "sum by (k) (increase(m[2m]))",
        "sum by (k) (m)",
        "sum by (k) (rate(m[2m]))",
    ] {
        let before = source.reads();
        let cached = range_with(&Evaluator::new(), &source, query, grid).expect(query);
        assert_eq!(
            source.reads() - before,
            1,
            "{query}: one read serves every step"
        );
        let uncached = Evaluator::new().without_selector_cache();
        let uncached = range_with(&uncached, &source, query, grid).expect(query);
        assert!(source.reads() - before > 40, "{query}");
        assert_eq!(cached, uncached, "{query}");
        assert!(cached.0.len() > 40, "{query}: {}", cached.0.len());
    }
}

fn assert_subquery_refused(result: Result<Answer, Error>, query: &str) {
    match result {
        Err(Error::Unsupported { construct }) => {
            assert!(
                construct.ends_with("over a subquery that reads delta samples"),
                "{query}: {construct}"
            );
        }
        other => panic!("{query}: expected Unsupported, got {other:?}"),
    }
}

/// An evaluator whose instant selectors look back one minute.
fn one_minute_lookback() -> Evaluator {
    Evaluator::new()
        .with_lookback_delta(std::time::Duration::from_secs(60))
        .expect("lookback")
}

#[test]
fn rate_over_subquery_with_delta_inner_samples_is_unsupported() {
    let values: Vec<_> = (0..20).map(|i| (i * 30, 1.0 + i as f64)).collect();
    let source = deltas(&values);
    let evaluator = Evaluator::new();
    // The inner expression reads delta samples as a selector, a range
    // function, an aggregate, a nested subquery and beside a scalar.
    for inner in [
        "m",
        "rate(m[2m])",
        "sum(m)",
        "max_over_time(m[2m:1m])",
        "max_over_time(rate(m[1m])[2m:1m])",
        "1 + m",
        "absent_over_time(m[1m])",
    ] {
        for function in COUNTER_FUNCTIONS {
            let query = function.replace('V', &format!("({inner})[5m:1m]"));
            assert_subquery_refused(instant_with(&evaluator, &source, &query, 500), &query);
            let range = range_with(&evaluator, &source, &query, (400, 520, 60));
            assert_subquery_refused(range, &query);
            let query = format!("sum({query})");
            let range = range_with(&evaluator, &source, &query, (400, 520, 60));
            assert_subquery_refused(range, &query);
        }
    }
    // Every other function over such a subquery is answered, also over one of
    // a counter function, and a subquery that read no delta sample does not
    // refuse for one read beside it.
    for function in RANGE_FUNCTIONS {
        if COUNTER_FUNCTIONS.contains(&function) || function.starts_with("absent") {
            continue;
        }
        for inner in ["m", "rate(m[2m])"] {
            let query = function.replace('V', &format!("{inner}[5m:1m]"));
            assert!(at(&source, &query, 500).0.is_some(), "{query}");
        }
    }
    let beside = "sum(max_over_time(m[2m:1m])) + sum(rate(vector(1)[5m:1m]))";
    assert!(at(&source, beside, 500).0.is_some());

    // The cumulative series is answered, and a mixed window counts as read.
    let kinds = |kind| -> Vec<_> { values.iter().map(|&(ts, v)| (ts, v, kind)).collect() };
    let cumulative = of_floats(&kinds(Cumulative));
    assert!(value_at(&cumulative, "rate(m[5m:1m])", 500).is_some());
    let mut mixed = kinds(Cumulative);
    mixed[14].2 = Delta;
    let query = "resets(increase(m[2m])[3m:1m])";
    let refused = instant_with(&evaluator, &of_floats(&mixed), query, 500);
    assert_subquery_refused(refused, query);
}

/// The inner expression reads native histograms and gives floats: once through
/// a range selector and once through an instant selector.
#[test]
fn a_counter_function_over_a_subquery_of_delta_histograms_is_unsupported() {
    let source_of = |kind| {
        let samples: Vec<_> = (0..20)
            .map(|i| (i * 30, histogram(0, &[1.0, 1.0 + i as f64]), kind))
            .collect();
        of_histograms(&samples)
    };
    let (delta, cumulative) = (source_of(Delta), source_of(Cumulative));
    let evaluator = Evaluator::new();
    for inner in ["count_over_time(m[2m])", "histogram_quantile(0.5, m)"] {
        for function in COUNTER_FUNCTIONS {
            let query = function.replace('V', &format!("({inner})[5m:1m]"));
            assert_subquery_refused(instant_with(&evaluator, &delta, &query, 500), &query);
            let range = range_with(&evaluator, &delta, &query, (400, 520, 60));
            assert_subquery_refused(range, &query);
            assert!(at(&cumulative, &query, 500).0.is_some(), "{query}");
        }
    }
}

/// The outer steps are 600 s apart and each evaluates windows inside the 180 s
/// up to it, while the cache reads the whole span at the first step.
#[test]
fn a_subquery_is_refused_by_the_windows_it_used_and_not_by_what_was_fetched() {
    let evaluator = one_minute_lookback();
    let grid = (600, 1_800, 600);
    let base: Vec<_> = (0..61).map(|i| (i * 30, i as f64, Cumulative)).collect();
    let with = |extra: (i64, f64)| {
        let mut samples = base.clone();
        samples.retain(|(ts, _, _)| *ts != extra.0);
        samples.push((extra.0, extra.1, Delta));
        Counting::new(of_floats(&samples))
    };
    let query = "rate(m[2m:1m])";
    let nested = "sum(rate(m[2m:1m]))";
    let clean = Counting::new(of_floats(&base));
    let want = range_with(&evaluator, &clean, query, grid).expect("cumulative");

    // The inner steps of the outer step 1200 are 1140 and 1200, whose windows
    // are (1080, 1140] and (1140, 1200]. 1080 is at the open end of the first.
    for outside in [(800, 1.0), (1_080, 1.0), (1_201, 1.0), (1_600, 1.0)] {
        let source = with(outside);
        let got = range_with(&evaluator, &source, query, grid).expect("no window holds it");
        assert_eq!(got.0.len(), want.0.len(), "{outside:?}");
        assert_eq!(source.reads(), 1, "the sample was fetched");
        range_with(&evaluator, &source, nested, grid).expect("no window holds it");
    }
    // A marker is not a live sample, so it is not a delta sample read.
    range_with(&evaluator, &with((1_110, STALE)), query, grid).expect("a marker");

    // The first outer step reads no delta sample. The second is served from
    // the cache, and refused.
    for inside in [1_081, 1_140, 1_170, 1_200] {
        for query in [query, nested] {
            let source = with((inside, 1.0));
            range_with(&evaluator, &source, query, (600, 600, 600)).expect("the first step");
            let before = source.reads();
            assert_subquery_refused(range_with(&evaluator, &source, query, grid), query);
            assert_eq!(
                source.reads() - before,
                1,
                "{query}: one read, at the first step"
            );
        }
    }
}

/// `count_over_time` over a delta series is the raw count when the source has
/// no precomputed one.
#[test]
fn count_over_time_over_a_delta_series_is_the_raw_count() {
    let source = Counting::new(deltas(&LOSSY));
    let (values, _) =
        instant_with(&Evaluator::new(), &source, "count_over_time(m[5m])", 300).expect("answer");
    assert_eq!(values.into_values().collect::<Vec<_>>(), [float_bits(4.0)]);
    assert_eq!(source.reads(), 1);
}

/// A bare range selector is reduced by nothing: it returns what is stored.
#[test]
fn a_bare_range_selector_returns_the_stored_samples_of_both_kinds() {
    let source = of_floats(&[
        (100, 1.0, Cumulative),
        (160, STALE, Delta),
        (220, 3.0, Delta),
    ]);
    let (value, annotations) = Evaluator::new()
        .eval_instant_annotated(&source, "m[5m]", 300_000)
        .expect("answer");
    let Value::Matrix(matrix) = value else {
        panic!("a matrix, got {value:?}");
    };
    let values: Vec<f64> = matrix[0].1.iter().map(|s| s.value).collect();
    assert_eq!((matrix.len(), values), (1, vec![1.0, 3.0]));
    assert!(annotations.is_empty());
}

/// A source with hour segments that holds delta samples, and so has none to
/// offer for them (the contract of [`HourSource::hours`]).
struct DecliningHours {
    inner: TestSource,
    asked: AtomicUsize,
}

impl HourSource for DecliningHours {
    fn hours(&self, _request: &HourRequest<'_>) -> Result<Option<HourAnswer<'_>>, SourceError> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        Ok(None)
    }
}

impl SeriesSource for DecliningHours {
    fn query(
        &self,
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> Result<Vec<SeriesData>, SourceError> {
        self.inner.query(matchers, window)
    }

    fn query_histograms(
        &self,
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> Result<Vec<HistogramSeriesData>, SourceError> {
        self.inner.query_histograms(matchers, window)
    }

    fn hour_source(&self) -> Option<&dyn HourSource> {
        Some(self)
    }
}

#[test]
fn rate_and_increase_use_the_delta_rule_when_an_hour_source_declines() {
    let values: Vec<_> = (1..=180).map(|i| (i * 60, 0.1)).collect();
    let source = DecliningHours {
        inner: deltas(&values),
        asked: AtomicUsize::new(0),
    };
    let evaluator = Evaluator::new();
    for query in ["rate(m[2h])", "increase(m[2h])", "sum by (k) (rate(m[2h]))"] {
        let before = source.asked.load(Ordering::Relaxed);
        let want = instant_with(&evaluator, &source.inner, query, 10_800).expect(query);
        assert_eq!(want.0.len(), 1, "{query}");
        let instant = instant_with(&evaluator, &source, query, 10_800).expect(query);
        assert_eq!(instant, want, "{query}");
        let range = range_with(&evaluator, &source, query, (10_800, 10_800, 60)).expect(query);
        assert_eq!(range, want, "{query}");
        assert_eq!(source.asked.load(Ordering::Relaxed) - before, 2, "{query}");
    }
    let (values, _) = instant_with(&evaluator, &source, "rate(m[2h])", 10_800).expect("answer");
    let sum = value_at(&source.inner, "sum_over_time(m[2h])", 10_800);
    let Some(Bits::Float(sum)) = sum else {
        panic!("a float, got {sum:?}");
    };
    let rate = float_bits(f64::from_bits(sum) / 7_200.0);
    assert_eq!(values.into_values().collect::<Vec<_>>(), [rate]);
}

/// Range functions over a selector, which each endpoint reads its own way.
fn direct_queries(range: i64, functions: &[&str]) -> Vec<String> {
    functions
        .iter()
        .map(|f| f.replace('V', &format!("m[{range}s]")))
        .collect()
}

/// Selectors, the per-step path through the cache, and subqueries.
fn composed_queries(range: i64) -> Vec<String> {
    let mut queries: Vec<String> = ["m", "-m", "sum by (k) (m)", "m offset 20s"]
        .map(String::from)
        .to_vec();
    queries.push(format!("sum by (k) (increase(m[{range}s]))"));
    queries.push(format!(
        "rate(m[{range}s]) + increase(m[{range}s] offset 10s)"
    ));
    for function in ["max_over_time(V)", "rate(V)", "resets(V)"] {
        queries.push(function.replace('V', &format!("m{{k=\"f\"}}[{range}s:20s]")));
    }
    queries
}

/// Up to 40 samples 0 to 30 s apart, whose kind changes at one in six of them,
/// so that windows of one kind, of both, and shared timestamps all occur.
fn generated() -> impl Strategy<Value = Vec<(i64, f64, Temporality)>> {
    let value = prop_oneof![
        3 => Just(STALE),
        1 => Just(f64::NAN),
        1 => Just(-0.0),
        1 => Just(1e16),
        10 => (-5i32..50).prop_map(|v| f64::from(v) * 0.1),
    ];
    let sample = (0i64..4, value, prop::bool::weighted(1.0 / 6.0));
    (any::<bool>(), prop::collection::vec(sample, 0..40)).prop_map(|(starts_delta, steps)| {
        let mut delta = starts_delta;
        let mut ts = 0;
        // One sample per timestamp and kind, as a source gives them.
        let mut samples = BTreeMap::new();
        for (gap, value, switches) in steps {
            delta ^= switches;
            ts += gap * 10;
            samples.insert((ts, if delta { Delta } else { Cumulative }), value);
        }
        samples.into_iter().map(|((ts, k), v)| (ts, v, k)).collect()
    })
}

#[derive(Debug, Clone)]
struct Case {
    float: Vec<(i64, f64, Temporality)>,
    hist: Vec<(i64, FloatHistogram, Temporality)>,
    range: i64,
    grid: (i64, i64, i64),
}

fn case() -> impl Strategy<Value = Case> {
    (generated(), generated(), 1i64..18, 0i64..30, 1i64..12).prop_map(
        |(float, hist, range, start, step)| Case {
            float,
            hist: hist
                .into_iter()
                .filter(|(_, v, _)| !v.is_nan())
                .map(|(ts, v, k)| (ts, histogram(i32::from(v > 2.0), &[v.abs(), 1.0]), k))
                .collect(),
            range: range * 10,
            grid: (start * 10, start * 10 + 600, step * 10),
        },
    )
}

/// The range endpoint, with and without its selector cache, gives at every
/// grid step what an instant query there gives, bit for bit, and raises the
/// annotations those raise. It fails exactly when one of them does, with the
/// same error.
fn check_endpoints_agree(case: &Case, queries: &[String]) -> Result<(), TestCaseError> {
    let source = TestSource::new()
        .with_series_data(floats("f", &case.float))
        .with_histogram_series_data(histograms("h", &case.hist));
    let (start, end, step) = case.grid;
    let evaluator = one_minute_lookback();
    for query in queries {
        let mut want = Ok((BTreeMap::new(), Vec::new(), Vec::new()));
        for t in (start..=end).step_by(usize::try_from(step).expect("positive")) {
            match (instant_with(&evaluator, &source, query, t), &mut want) {
                (Ok((values, annotations)), Ok(all)) => {
                    all.0.extend(values);
                    all.1.extend(annotations.warnings().to_vec());
                    all.2.extend(annotations.infos().to_vec());
                }
                (Err(e), Ok(_)) => want = Err(e.to_string()),
                (_, Err(_)) => {}
            }
        }
        let want = want.map(|(values, warnings, infos)| (values, unique(warnings), unique(infos)));
        for evaluator in [&evaluator, &evaluator.clone().without_selector_cache()] {
            let got = range_with(evaluator, &source, query, case.grid)
                .map(|(values, annotations)| {
                    let (mut warnings, mut infos) = annotations.into_parts();
                    warnings.sort();
                    infos.sort();
                    (values, warnings, infos)
                })
                .map_err(|e| e.to_string());
            prop_assert_eq!(&got, &want, "{}", query);
        }
    }
    Ok(())
}

// Four properties and not one, so that a parallel test run splits them.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn range_equals_instant_at_every_step_for_counter_functions(case in case()) {
        check_endpoints_agree(&case, &direct_queries(case.range, &RANGE_FUNCTIONS[..6]))?;
    }

    #[test]
    fn range_equals_instant_at_every_step_for_gauge_functions(case in case()) {
        check_endpoints_agree(&case, &direct_queries(case.range, &RANGE_FUNCTIONS[6..13]))?;
    }

    #[test]
    fn range_equals_instant_at_every_step_for_other_range_functions(case in case()) {
        check_endpoints_agree(&case, &direct_queries(case.range, &RANGE_FUNCTIONS[13..]))?;
    }

    #[test]
    fn range_equals_instant_at_every_step_for_selectors_and_compositions(case in case()) {
        check_endpoints_agree(&case, &composed_queries(case.range))?;
    }
}

fn unique(mut texts: Vec<String>) -> Vec<String> {
    texts.sort();
    texts.dedup();
    texts
}
