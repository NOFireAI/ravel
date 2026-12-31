//! The exact-acceleration operator matrix of ADR-3694 decision 8, as a
//! differential test of `ravel_promql::hour_stats` against the evaluator as it
//! stands: the library computes every hour row and every combination of the
//! served rows, and the result is compared with `Evaluator::instant` over the
//! same window by bit pattern. What this file computes itself is the RAW ONLY
//! rows' statistics, which the library does not hold, and the wrong
//! combinations the served rows are shown to reject.
//!
//! A window `(eval - range, eval]` is split into hour segments
//! `(kH, (k+1)H]`, left-open like the matrix window itself; when the window is
//! not hour-aligned its partial edge hours go to the combination as raw
//! samples, and are also summarised with the same statistic. The verdict of
//! each row lives in the "Exact acceleration matrix" section of
//! `docs/query-engine.md`, which names the test pinning it.
#![allow(clippy::expect_used)]

use proptest::prelude::*;
use ravel_promql::histogram::{
    CUSTOM_BUCKETS_SCALE, FloatHistogram, ResetHint, Span, histogram_quantile, sum_histograms,
};
use ravel_promql::hour_stats::{
    CombineRefusal, CombinedValue, FloatHourRow, FloatRow, FloatSegment, HISTOGRAM_FORMS,
    HistogramForm, HistogramHourRow, HistogramSegment, HourRow, RollupVerdict, combine_float,
    combine_histogram, hour_of, hour_row,
};
use ravel_promql::testsource::TestSource;
use ravel_promql::{Evaluator, HistogramSample, RangeWindow};
use ravel_types::Sample;

const MIN_NS: i64 = 60_000_000_000;
const HOUR_NS: i64 = 60 * MIN_NS;
/// The staleness marker bit pattern the evaluator drops from every matrix
/// selection (`eval.rs`, `STALE_NAN_BITS`).
const STALE_BITS: u64 = 0x7ff0_0000_0000_0002;
const NAN_A: u64 = 0x7ff8_0000_0000_0001;
const NAN_B: u64 = 0x7ff8_0000_0000_beef;
/// What [`Stale::Keep`] puts in a marker's place: a NaN the library takes for
/// a sample. No fixture holds it.
const KEPT_MARKER: u64 = 0x7ff8_0000_0000_dead;

fn stale() -> f64 {
    f64::from_bits(STALE_BITS)
}

fn nan_a() -> f64 {
    f64::from_bits(NAN_A)
}

fn nan_b() -> f64 {
    f64::from_bits(NAN_B)
}

#[derive(Clone, Copy, Debug)]
struct Window {
    label: &'static str,
    eval_min: i64,
    range_min: i64,
}

impl Window {
    fn start_ns(self) -> i64 {
        (self.eval_min - self.range_min) * MIN_NS
    }

    fn end_ns(self) -> i64 {
        self.eval_min * MIN_NS
    }

    fn range_ns(self) -> i64 {
        self.range_min * MIN_NS
    }

    fn eval_ms(self) -> i64 {
        self.eval_min * 60_000
    }

    fn range_window(self) -> RangeWindow {
        RangeWindow {
            start_ns: self.start_ns(),
            end_ns: self.end_ns(),
            range_ns: self.range_ns(),
            eval_ts_ns: self.end_ns(),
        }
    }

    /// Whether the window holds the whole hour segment `hour`.
    fn holds_hour(self, hour: i64) -> bool {
        self.start_ns() <= hour * HOUR_NS && (hour + 1) * HOUR_NS <= self.end_ns()
    }
}

const WINDOWS: &[Window] = &[
    Window {
        label: "(0m,180m]",
        eval_min: 180,
        range_min: 180,
    },
    Window {
        label: "(0m,120m]",
        eval_min: 120,
        range_min: 120,
    },
    Window {
        label: "(34m,167m]",
        eval_min: 167,
        range_min: 133,
    },
    Window {
        label: "(25m,50m]",
        eval_min: 50,
        range_min: 25,
    },
    Window {
        label: "(60m,120m]",
        eval_min: 120,
        range_min: 60,
    },
    Window {
        label: "(35m,95m]",
        eval_min: 95,
        range_min: 60,
    },
    Window {
        label: "(85m,95m]",
        eval_min: 95,
        range_min: 10,
    },
    Window {
        label: "(70m,130m]",
        eval_min: 130,
        range_min: 60,
    },
];

fn window(label: &str) -> Window {
    *WINDOWS
        .iter()
        .find(|w| w.label == label)
        .expect("known window label")
}

struct Fixture {
    name: &'static str,
    samples: Vec<(i64, f64)>,
}

fn at(minutes: &[(i64, f64)]) -> Vec<(i64, f64)> {
    minutes.iter().map(|&(m, v)| (m * MIN_NS, v)).collect()
}

fn float_fixtures() -> Vec<Fixture> {
    vec![
        Fixture {
            // Two distinct NaN payloads; hour (60m,120m] holds nothing else.
            name: "nan_payloads",
            samples: at(&[
                (10, 1.5),
                (30, nan_a()),
                (50, 2.5),
                (60, nan_b()),
                (70, nan_a()),
                (90, nan_b()),
                (120, nan_a()),
                (130, 3.0),
                (150, nan_b()),
                (170, 0.5),
            ]),
        },
        Fixture {
            // 0.0 and -0.0 on both sides of every hour boundary.
            name: "signed_zero",
            samples: at(&[
                (10, 0.0),
                (30, -0.0),
                (60, 0.0),
                (70, -0.0),
                (100, 0.0),
                (120, -0.0),
                (130, 1.0),
                (150, -0.0),
                (170, 0.0),
            ]),
        },
        Fixture {
            // Markers between a reset pair (3.0, 2.0) and between equal values
            // (5.0, 5.0); `(85m,95m]` holds the 90m marker and nothing else.
            name: "staleness",
            samples: at(&[
                (10, 1.0),
                (20, 3.0),
                (30, stale()),
                (40, 2.0),
                (60, 4.0),
                (70, 5.0),
                (90, stale()),
                (100, 5.0),
                (120, 7.0),
                (130, 8.0),
                (150, 9.0),
                (170, 10.0),
            ]),
        },
        Fixture {
            // A reset inside (0m,60m], one across the 60m boundary, and one
            // landing exactly on the 120m boundary.
            name: "resets",
            samples: at(&[
                (10, 10.1),
                (20, 20.2),
                (30, 5.3),
                (45, 15.4),
                (60, 25.7),
                (75, 3.3),
                (90, 13.9),
                (110, 23.1),
                (120, 2.2),
                (130, 12.7),
                (150, 22.9),
                (170, 33.1),
            ]),
        },
        Fixture {
            // Values whose floating-point sum depends on association.
            name: "rounding",
            samples: rounding_samples(),
        },
        Fixture {
            // Two counter resets inside (0m,60m].
            name: "two_resets_one_hour",
            samples: two_resets_samples(),
        },
        Fixture {
            // The window's first pair is a reset across the 60m boundary, with
            // a second reset inside (60m,120m].
            name: "reset_at_window_start",
            samples: at(&[
                (50, 30.0),
                (65, 2.0),
                (80, 5.5),
                (100, 9.1),
                (118, 0.3),
                (125, 4.4),
                (170, 7.7),
            ]),
        },
    ]
}

fn rounding_samples() -> Vec<(i64, f64)> {
    let hours = [
        [0.1, 0.2, 0.2, 0.3],
        [99.9, 0.7, 0.3, 0.1],
        [1.1, 7.77, 0.1, 2.5],
    ];
    let mut out = Vec::new();
    for (h, values) in hours.iter().enumerate() {
        for (i, v) in values.iter().enumerate() {
            let minute = 60 * h as i64 + 15 * (i as i64 + 1);
            out.push((minute * MIN_NS, *v));
        }
    }
    out
}

fn two_resets_samples() -> Vec<(i64, f64)> {
    at(&[
        (10, 1.1),
        (20, 7.77),
        (30, 7.77),
        (40, 0.2),
        (50, 0.1),
        (60, 0.3),
        (90, 1.3),
        (120, 2.3),
    ])
}

fn fixture(name: &str) -> Fixture {
    float_fixtures()
        .into_iter()
        .find(|f| f.name == name)
        .expect("known fixture")
}

/// Whether the staleness markers reach the library as markers, which it drops,
/// or as ordinary NaN samples, which it counts (mutant (b)).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Stale {
    Drop,
    Keep,
}

/// The window's samples, split into left-open hour segments in time order,
/// each with its hour.
fn hour_segments<T: Clone>(samples: &[(i64, T)], w: Window) -> Vec<(i64, Vec<(i64, T)>)> {
    let mut segments: Vec<(i64, Vec<(i64, T)>)> = Vec::new();
    for (ts, v) in samples {
        if *ts <= w.start_ns() || *ts > w.end_ns() {
            continue;
        }
        let hour = hour_of(*ts);
        match segments.last_mut() {
            Some((h, seg)) if *h == hour => seg.push((*ts, v.clone())),
            _ => segments.push((hour, vec![(*ts, v.clone())])),
        }
    }
    segments
}

fn float_segments(samples: &[(i64, f64)], w: Window, stale: Stale) -> Vec<(i64, Vec<Sample>)> {
    hour_segments(samples, w)
        .into_iter()
        .map(|(hour, seg)| {
            let seg = seg
                .into_iter()
                .map(|(ts_ns, v)| {
                    let kept = stale == Stale::Keep && v.to_bits() == STALE_BITS;
                    Sample {
                        ts_ns,
                        value: if kept { f64::from_bits(KEPT_MARKER) } else { v },
                    }
                })
                .collect();
            (hour, seg)
        })
        .collect()
}

/// The library's row of one hour segment, partial edge hours included. `None`
/// for a segment that holds only markers.
fn float_row(hour: i64, seg: &[Sample]) -> Option<FloatHourRow> {
    match hour_row(hour, seg, &[]).expect("one merged hour") {
        None => None,
        Some(HourRow::Float(row)) => Some(row),
        other => panic!("expected a float row, got {other:?}"),
    }
}

fn float_rows(samples: &[(i64, f64)], w: Window, stale: Stale) -> Vec<FloatHourRow> {
    float_segments(samples, w, stale)
        .iter()
        .filter_map(|(hour, seg)| float_row(*hour, seg))
        .collect()
}

/// Rows whose reset count claims the condition holds, so the library combines
/// them although it may not.
fn witness_ignored(rows: Vec<FloatHourRow>) -> Vec<FloatHourRow> {
    rows.into_iter()
        .map(|row| FloatHourRow {
            resets: row.resets.min(1),
            ..row
        })
        .collect()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Float {
    Count,
    Min,
    Max,
    Last,
    Present,
    Absent,
    Resets,
    Changes,
    Irate,
    Idelta,
    Delta,
    Rate,
    Increase,
}

impl Float {
    fn row(self) -> FloatRow {
        match self {
            Float::Count => FloatRow::CountOverTime,
            Float::Min => FloatRow::MinOverTime,
            Float::Max => FloatRow::MaxOverTime,
            Float::Last => FloatRow::LastOverTime,
            Float::Present => FloatRow::PresentOverTime,
            Float::Absent => FloatRow::AbsentOverTime,
            Float::Resets => FloatRow::Resets,
            Float::Changes => FloatRow::Changes,
            Float::Irate => FloatRow::Irate,
            Float::Idelta => FloatRow::Idelta,
            Float::Delta => FloatRow::Delta,
            Float::Rate => FloatRow::Rate,
            Float::Increase => FloatRow::Increase,
        }
    }

    fn query(self, w: Window) -> String {
        format!("{}(m[{}m])", self.row().function(), w.range_min)
    }
}

/// How the hours are combined: by the library, or by one of the wrong
/// combinations each EXACT row is shown to reject.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Combine {
    Exact,
    /// Mutant (a): a floating-point sum reassociated across hours. For
    /// `delta`/`rate`/`increase`, the per-hour deltas and boundary gaps
    /// summed (telescoped); for `count_over_time`, the hour counts summed as
    /// `f64`.
    Reassociate,
    /// Mutant (a), second form, for `rate`/`increase`: every reset correction,
    /// boundary and in-hour, summed first in time order, and that total added
    /// once to last minus first.
    CorrectionsOnce,
    /// `min`/`max` combined under `f64::total_cmp`, the ordering ADR-0103's
    /// amendment excluded from pushdown.
    TotalOrder,
    /// `resets`/`changes` without the pair straddling each hour boundary.
    DropBoundaryPairs,
    /// `irate`/`idelta` read from the final hour only.
    FinalHourOnly,
}

fn eval_float(samples: &[(i64, f64)], query: &str, w: Window) -> Option<f64> {
    let source = TestSource::new()
        .with_series(&[("__name__", "m")], samples)
        .expect("valid series");
    let result = Evaluator::new()
        .instant(&source, query, w.eval_ms())
        .expect("evaluates");
    assert!(result.len() <= 1, "{query}: one series in, at most one out");
    result.first().map(|s| s.value)
}

/// The library's combination of hour rows.
fn combine_rows(f: Float, rows: &[FloatHourRow], w: Window) -> Result<Option<f64>, CombineRefusal> {
    let segments: Vec<FloatSegment> = rows.iter().map(FloatSegment::Row).collect();
    combine_float(f.row(), &segments, w.range_window())
}

/// The library's combination as a reader calls it: rows for the window's whole
/// hours, raw samples for its partial edge hours.
fn combine_with_raw_edges(
    f: Float,
    fx: &Fixture,
    w: Window,
) -> Result<Option<f64>, CombineRefusal> {
    let hours = float_segments(&fx.samples, w, Stale::Drop);
    let rows: Vec<Option<FloatHourRow>> = hours
        .iter()
        .map(|(hour, seg)| w.holds_hour(*hour).then(|| float_row(*hour, seg)).flatten())
        .collect();
    let segments: Vec<FloatSegment> = hours
        .iter()
        .zip(&rows)
        .map(|((_, seg), row)| match row {
            Some(row) => FloatSegment::Row(row),
            None => FloatSegment::Raw(seg),
        })
        .collect();
    combine_float(f.row(), &segments, w.range_window())
}

/// A wrong combination of the library's hour rows.
fn combine_wrongly(f: Float, hours: &[FloatHourRow], w: Window, how: Combine) -> Option<f64> {
    let last_hour = hours.last()?;
    match (f, how) {
        (Float::Count, Combine::Reassociate) => {
            Some(hours.iter().fold(0.0, |acc, h| acc + h.sample_count as f64))
        }
        (Float::Min, Combine::TotalOrder) => hours.iter().map(|h| h.min).min_by(f64::total_cmp),
        (Float::Max, Combine::TotalOrder) => hours.iter().map(|h| h.max).max_by(f64::total_cmp),
        (Float::Resets, Combine::DropBoundaryPairs) => {
            Some(hours.iter().map(|h| h.resets).sum::<u64>() as f64)
        }
        (Float::Changes, Combine::DropBoundaryPairs) => {
            Some(hours.iter().map(|h| h.changes).sum::<u64>() as f64)
        }
        (Float::Irate | Float::Idelta, Combine::FinalHourOnly) => {
            combine_rows(f, std::slice::from_ref(last_hour), w).expect("one row")
        }
        (Float::Delta | Float::Rate | Float::Increase, _) => {
            let is_counter = f != Float::Delta;
            let n = hours.iter().map(|h| h.sample_count).sum();
            let result = match how {
                Combine::Reassociate => telescoped(hours, is_counter),
                Combine::CorrectionsOnce => corrections_once(hours, is_counter),
                _ => panic!("{how:?} is no mutant of {f:?}"),
            };
            let (first, last) = (hours[0].first, last_hour.last);
            extrapolate(first, last, n, result, w, is_counter, f == Float::Rate)
        }
        _ => panic!("{how:?} is no mutant of {f:?}"),
    }
}

/// Mutant (a) for the extrapolated-rate rows: each hour's own increase plus
/// the gap from the previous hour, summed across hours.
fn telescoped(hours: &[FloatHourRow], is_counter: bool) -> f64 {
    let mut total = 0.0;
    for (k, h) in hours.iter().enumerate() {
        let mut inc = h.last.value - h.first.value;
        if k > 0 {
            let prev = hours[k - 1].last.value;
            let gap = if is_counter && h.first.value < prev {
                h.first.value
            } else {
                h.first.value - prev
            };
            inc += gap;
        }
        if is_counter && h.resets > 0 {
            inc += h.reset_correction;
        }
        total += inc;
    }
    total
}

/// Mutant (a), second form: last minus first, plus the total of every reset
/// correction in the window.
fn corrections_once(hours: &[FloatHourRow], is_counter: bool) -> f64 {
    let first = hours[0].first.value;
    let mut result = hours[hours.len() - 1].last.value - first;
    if !is_counter {
        return result;
    }
    if first < 0.0 {
        result += 0.0;
    }
    let mut total: Option<f64> = None;
    for (k, h) in hours.iter().enumerate() {
        if k > 0 && h.first.value < hours[k - 1].last.value {
            let a = hours[k - 1].last.value;
            total = Some(total.map_or(a, |t| t + a));
        }
        if h.resets > 0 {
            let c = h.reset_correction;
            total = Some(total.map_or(c, |t| t + c));
        }
    }
    if let Some(t) = total {
        result += t;
    }
    result
}

/// The boundary extrapolation of `extrapolated_rate` (`functions/rate.rs`),
/// fed from the combined first sample, last sample and sample count, for the
/// mutants of `delta`, `rate` and `increase`.
fn extrapolate(
    first: Sample,
    last: Sample,
    n: u64,
    mut result: f64,
    w: Window,
    is_counter: bool,
    is_rate: bool,
) -> Option<f64> {
    if n < 2 {
        return None;
    }
    let sampled_interval = ns_to_seconds(last.ts_ns - first.ts_ns);
    if sampled_interval == 0.0 {
        return None;
    }
    let mut duration_to_start = ns_to_seconds(first.ts_ns - w.start_ns());
    let mut duration_to_end = ns_to_seconds(w.end_ns() - last.ts_ns);
    let average = sampled_interval / (n - 1) as f64;
    let threshold = average * 1.1;
    if duration_to_start >= threshold {
        duration_to_start = average / 2.0;
    }
    if is_counter && result > 0.0 && first.value >= 0.0 {
        let duration_to_zero = sampled_interval * (first.value / result);
        if duration_to_zero < duration_to_start {
            duration_to_start = duration_to_zero;
        }
    }
    if duration_to_end >= threshold {
        duration_to_end = average / 2.0;
    }
    let mut factor = (sampled_interval + duration_to_start + duration_to_end) / sampled_interval;
    if is_rate {
        factor /= range_seconds(w.range_ns());
    }
    result *= factor;
    Some(result)
}

/// Window-factor-only variant of [`extrapolate`] for native histograms, which
/// skip the counter zero-floor clamp in Ravel (`histogram_extrapolated_rate`;
/// v3.13.1 applies it to native histograms too, #4852).
fn histogram_factor(first_ns: i64, last_ns: i64, n: u64, w: Window, is_rate: bool) -> f64 {
    let sampled_interval = ns_to_seconds(last_ns - first_ns);
    let duration_to_start = ns_to_seconds(first_ns - w.start_ns());
    let duration_to_end = ns_to_seconds(w.end_ns() - last_ns);
    let average = sampled_interval / (n - 1) as f64;
    let threshold = average * 1.1;
    let mut extrapolate_to = sampled_interval;
    if duration_to_start < threshold {
        extrapolate_to += duration_to_start;
    } else {
        extrapolate_to += average / 2.0;
    }
    if duration_to_end < threshold {
        extrapolate_to += duration_to_end;
    } else {
        extrapolate_to += average / 2.0;
    }
    let mut factor = extrapolate_to / sampled_interval;
    if is_rate {
        // Ravel's `histogram_extrapolated_rate` still divides by `ns_to_seconds`,
        // which can differ by 1 ULP from v3.13.1 for a range with a fraction
        // of a second (#4852); this mirror follows Ravel.
        factor /= ns_to_seconds(w.range_ns());
    }
    factor
}

fn ns_to_seconds(ns: i64) -> f64 {
    if ns % 1_000_000 == 0 {
        (ns / 1_000_000) as f64 / 1000.0
    } else {
        ns as f64 / 1_000_000_000.0
    }
}

/// The range in seconds as v3.13.1's `Duration.Seconds()` computes it: whole
/// seconds plus the remaining nanoseconds over 1e9 (#3788).
fn range_seconds(ns: i64) -> f64 {
    (ns / 1_000_000_000) as f64 + (ns % 1_000_000_000) as f64 / 1e9
}

fn bits(v: Option<f64>) -> Option<u64> {
    v.map(f64::to_bits)
}

fn combined(f: Float, fx: &Fixture, w: Window, stale: Stale, how: Combine) -> Option<f64> {
    let hours = float_rows(&fx.samples, w, stale);
    let value = if how == Combine::Exact {
        combine_rows(f, &hours, w).expect("the row's condition holds")
    } else {
        combine_wrongly(f, &hours, w, how)
    };
    // The kept marker is reported under its own bits.
    value.map(|v| {
        if v.to_bits() == KEPT_MARKER {
            f64::from_bits(STALE_BITS)
        } else {
            v
        }
    })
}

/// "At most one counter reset inside each hour segment": the condition under
/// which the summed in-hour correction equals the evaluator's sequential one.
fn one_reset_per_hour(fx: &Fixture, w: Window) -> bool {
    float_rows(&fx.samples, w, Stale::Drop)
        .iter()
        .all(|row| row.resets <= 1)
}

/// Compares the combination with the evaluator on every fixture and window
/// where `holds` says the row's condition holds. Returns the number of windows
/// that produced a value, after asserting every fixture had at least one
/// window where the evaluator produced one. `absent_over_time` is the
/// exception: it produces a value only for an empty window, so its per-fixture
/// gate counts every comparison and its test pins the total instead.
fn assert_float_row_exact(f: Float, holds: impl Fn(&Fixture, Window) -> bool) -> usize {
    let mut produced = 0;
    for fx in float_fixtures() {
        let mut covered = 0;
        for &w in WINDOWS {
            if !holds(&fx, w) {
                continue;
            }
            let expected = bits(eval_float(&fx.samples, &f.query(w), w));
            let got = bits(combined(f, &fx, w, Stale::Drop, Combine::Exact));
            assert_eq!(
                got, expected,
                "{f:?} on {} over {}: combined {got:x?}, evaluator {expected:x?}",
                fx.name, w.label
            );
            assert_eq!(
                combine_with_raw_edges(f, &fx, w).map(bits),
                Ok(expected),
                "{f:?} on {} over {}: raw edge hours",
                fx.name,
                w.label
            );
            if expected.is_some() {
                produced += 1;
            }
            if expected.is_some() || f == Float::Absent {
                covered += 1;
            }
        }
        assert!(
            covered > 0,
            "{f:?}: no window produced a value on {}",
            fx.name
        );
    }
    produced
}

fn exact_everywhere(_: &Fixture, _: Window) -> bool {
    true
}

/// Asserts that a wrong combination disagrees with the evaluator on the named
/// fixture and window while the documented combination agrees there.
fn assert_rejects(
    f: Float,
    fx: &str,
    w: &str,
    stale: Stale,
    how: Combine,
) -> (Option<u64>, Option<u64>) {
    let fx = fixture(fx);
    let w = window(w);
    let expected = bits(eval_float(&fx.samples, &f.query(w), w));
    let exact = bits(combined(f, &fx, w, Stale::Drop, Combine::Exact));
    let wrong = bits(combined(f, &fx, w, stale, how));
    assert_eq!(exact, expected, "{f:?}: documented combination must agree");
    assert_ne!(
        wrong, expected,
        "{f:?} on {} over {}: the wrong combination agrees ({wrong:x?})",
        fx.name, w.label
    );
    (expected, wrong)
}

fn rejects_counted_marker(f: Float, w: &str) -> (Option<u64>, Option<u64>) {
    assert_rejects(f, "staleness", w, Stale::Keep, Combine::Exact)
}

// ---- EXACT rows -----------------------------------------------------------

#[test]
fn count_over_time_exact_from_hour_counts() {
    assert!(assert_float_row_exact(Float::Count, exact_everywhere) > 0);
}

#[test]
fn count_over_time_rejects_counted_staleness_marker() {
    // The marker alone: the evaluator selects nothing, the mutant counts one.
    let (expected, wrong) = rejects_counted_marker(Float::Count, "(85m,95m]");
    assert_eq!((expected, wrong), (None, Some(1.0_f64.to_bits())));
}

#[test]
fn count_over_time_reassociated_f64_sum_is_harmless() {
    // Hour counts are small integers, so summing them as f64 in any grouping
    // is exact: mutant (a) has no float rounding to expose here.
    for fx in float_fixtures() {
        for &w in WINDOWS {
            assert_eq!(
                bits(combined(
                    Float::Count,
                    &fx,
                    w,
                    Stale::Drop,
                    Combine::Reassociate
                )),
                bits(combined(Float::Count, &fx, w, Stale::Drop, Combine::Exact)),
            );
        }
    }
}

#[test]
fn min_over_time_exact_from_hour_fold() {
    assert!(assert_float_row_exact(Float::Min, exact_everywhere) > 0);
}

#[test]
fn min_over_time_rejects_total_order_combination() {
    // Hour minima 0.0, -0.0, -0.0: the fold keeps the first zero, total_cmp
    // picks -0.0.
    let (expected, wrong) = assert_rejects(
        Float::Min,
        "signed_zero",
        "(0m,180m]",
        Stale::Drop,
        Combine::TotalOrder,
    );
    assert_eq!(expected, Some(0.0_f64.to_bits()));
    assert_eq!(wrong, Some((-0.0_f64).to_bits()));
}

#[test]
fn min_over_time_rejects_counted_staleness_marker() {
    let (expected, wrong) = rejects_counted_marker(Float::Min, "(85m,95m]");
    assert_eq!((expected, wrong), (None, Some(STALE_BITS)));
}

#[test]
fn max_over_time_exact_from_hour_fold() {
    assert!(assert_float_row_exact(Float::Max, exact_everywhere) > 0);
}

#[test]
fn max_over_time_rejects_total_order_combination() {
    // total_cmp ranks a positive NaN above every number, the fold displaces it.
    let (expected, wrong) = assert_rejects(
        Float::Max,
        "nan_payloads",
        "(0m,180m]",
        Stale::Drop,
        Combine::TotalOrder,
    );
    assert_eq!(expected, Some(3.0_f64.to_bits()));
    assert_eq!(wrong, Some(NAN_A));
}

#[test]
fn max_over_time_rejects_counted_staleness_marker() {
    let (expected, wrong) = rejects_counted_marker(Float::Max, "(85m,95m]");
    assert_eq!((expected, wrong), (None, Some(STALE_BITS)));
}

#[test]
fn last_over_time_exact_from_hour_last_sample() {
    assert!(assert_float_row_exact(Float::Last, exact_everywhere) > 0);
}

#[test]
fn last_over_time_rejects_counted_staleness_marker() {
    let (expected, wrong) = rejects_counted_marker(Float::Last, "(35m,95m]");
    assert_eq!(
        (expected, wrong),
        (Some(5.0_f64.to_bits()), Some(STALE_BITS))
    );
}

#[test]
fn present_over_time_exact_from_hour_presence() {
    assert!(assert_float_row_exact(Float::Present, exact_everywhere) > 0);
}

#[test]
fn present_over_time_rejects_counted_staleness_marker() {
    let (expected, wrong) = rejects_counted_marker(Float::Present, "(85m,95m]");
    assert_eq!((expected, wrong), (None, Some(1.0_f64.to_bits())));
}

#[test]
fn absent_over_time_exact_from_hour_presence() {
    // Empty windows: the marker-only one on `staleness`, and the same
    // interval on `signed_zero` and `reset_at_window_start`, which have no
    // sample there.
    assert_eq!(assert_float_row_exact(Float::Absent, exact_everywhere), 3);
}

#[test]
fn absent_over_time_rejects_counted_staleness_marker() {
    let (expected, wrong) = rejects_counted_marker(Float::Absent, "(85m,95m]");
    assert_eq!((expected, wrong), (Some(1.0_f64.to_bits()), None));
}

#[test]
fn resets_exact_from_hour_pairs_and_edges() {
    assert!(assert_float_row_exact(Float::Resets, exact_everywhere) > 0);
}

#[test]
fn resets_rejects_dropped_boundary_pair() {
    // The 25.7 -> 3.3 reset straddles the 60m boundary.
    let (expected, wrong) = assert_rejects(
        Float::Resets,
        "resets",
        "(0m,180m]",
        Stale::Drop,
        Combine::DropBoundaryPairs,
    );
    assert_eq!(expected, Some(3.0_f64.to_bits()));
    assert_eq!(wrong, Some(2.0_f64.to_bits()));
}

#[test]
fn resets_rejects_counted_staleness_marker() {
    // 3.0, marker, 2.0: the marker hides the reset from `b < a`.
    let (expected, wrong) = rejects_counted_marker(Float::Resets, "(0m,180m]");
    assert_eq!(expected, Some(1.0_f64.to_bits()));
    assert_eq!(wrong, Some(0.0_f64.to_bits()));
}

#[test]
fn changes_exact_from_hour_pairs_and_edges() {
    assert!(assert_float_row_exact(Float::Changes, exact_everywhere) > 0);
}

#[test]
fn changes_rejects_dropped_boundary_pair() {
    let (expected, wrong) = assert_rejects(
        Float::Changes,
        "resets",
        "(0m,180m]",
        Stale::Drop,
        Combine::DropBoundaryPairs,
    );
    assert_eq!(expected, Some(11.0_f64.to_bits()));
    assert_eq!(wrong, Some(9.0_f64.to_bits()));
}

#[test]
fn changes_rejects_counted_staleness_marker() {
    // 5.0, marker, 5.0 is no change; with the marker it is two.
    let (expected, wrong) = rejects_counted_marker(Float::Changes, "(0m,180m]");
    assert_eq!(expected, Some(8.0_f64.to_bits()));
    assert_eq!(wrong, Some(11.0_f64.to_bits()));
}

#[test]
fn irate_exact_from_hour_last_two_samples() {
    assert!(assert_float_row_exact(Float::Irate, exact_everywhere) > 0);
}

#[test]
fn irate_rejects_final_hour_only() {
    // (120m,130m] holds one sample; the pair straddles the 120m boundary.
    assert_rejects(
        Float::Irate,
        "resets",
        "(70m,130m]",
        Stale::Drop,
        Combine::FinalHourOnly,
    );
}

#[test]
fn irate_rejects_counted_staleness_marker() {
    let (_, wrong) = rejects_counted_marker(Float::Irate, "(35m,95m]");
    assert!(wrong.is_some_and(|b| f64::from_bits(b).is_nan()));
}

#[test]
fn idelta_exact_from_hour_last_two_samples() {
    assert!(assert_float_row_exact(Float::Idelta, exact_everywhere) > 0);
}

#[test]
fn idelta_rejects_final_hour_only() {
    assert_rejects(
        Float::Idelta,
        "resets",
        "(70m,130m]",
        Stale::Drop,
        Combine::FinalHourOnly,
    );
}

#[test]
fn idelta_rejects_counted_staleness_marker() {
    let (expected, wrong) = rejects_counted_marker(Float::Idelta, "(35m,95m]");
    assert_eq!(expected, Some(1.0_f64.to_bits()));
    assert!(wrong.is_some_and(|b| f64::from_bits(b).is_nan()));
}

#[test]
fn delta_exact_from_hour_endpoints() {
    assert!(assert_float_row_exact(Float::Delta, exact_everywhere) > 0);
}

#[test]
fn delta_rejects_telescoped_hour_sum() {
    let (expected, wrong) = assert_rejects(
        Float::Delta,
        "rounding",
        "(0m,120m]",
        Stale::Drop,
        Combine::Reassociate,
    );
    assert_eq!(expected, Some(0x0));
    assert_eq!(wrong, Some(0xbced_6db6_db6d_b6db));
}

#[test]
fn delta_rejects_counted_staleness_marker() {
    let (_, wrong) = rejects_counted_marker(Float::Delta, "(35m,95m]");
    assert!(wrong.is_some_and(|b| f64::from_bits(b).is_nan()));
}

// ---- EXACT UNDER CONDITION rows ---------------------------------------------

#[test]
fn increase_exact_with_one_reset_per_hour() {
    assert!(assert_float_row_exact(Float::Increase, one_reset_per_hour) > 0);
}

#[test]
fn rate_exact_with_one_reset_per_hour() {
    assert!(assert_float_row_exact(Float::Rate, one_reset_per_hour) > 0);
}

/// Asserts that the library refuses the window's rows, and returns the bits
/// their combination gives with the witness ignored.
fn refused_then_forced(f: Float, fx: &Fixture, w: Window) -> Option<u64> {
    let rows = float_rows(&fx.samples, w, Stale::Drop);
    assert_eq!(
        combine_rows(f, &rows, w),
        Err(CombineRefusal::ConditionFailed)
    );
    bits(combine_rows(f, &witness_ignored(rows), w).expect("the witness claims one reset"))
}

#[test]
fn increase_condition_fails_on_two_resets_in_one_hour() {
    let fx = fixture("two_resets_one_hour");
    let w = window("(0m,120m]");
    assert!(!one_reset_per_hour(&fx, w));
    let expected = bits(eval_float(&fx.samples, &Float::Increase.query(w), w));
    let got = refused_then_forced(Float::Increase, &fx, w);
    assert_eq!(expected, Some(0x4024_01dc_a01d_ca00));
    assert_eq!(got, Some(0x4024_01dc_a01d_ca01));
}

#[test]
fn rate_condition_fails_on_two_resets_in_one_hour() {
    let fx = fixture("two_resets_one_hour");
    let w = window("(0m,120m]");
    let expected = bits(eval_float(&fx.samples, &Float::Rate.query(w), w));
    let got = refused_then_forced(Float::Rate, &fx, w);
    assert_eq!(expected, Some(0x3f56_c38a_61fb_357b));
    assert_eq!(got, Some(0x3f56_c38a_61fb_357c));
}

#[test]
fn increase_rejects_telescoped_hour_sum() {
    let (expected, wrong) = assert_rejects(
        Float::Increase,
        "resets",
        "(0m,120m]",
        Stale::Drop,
        Combine::Reassociate,
    );
    assert_eq!(expected, Some(0x4050_a9e4_129e_412a));
    assert_eq!(wrong, Some(0x4050_a9e4_129e_4129));
}

#[test]
fn rate_rejects_telescoped_hour_sum() {
    let (expected, wrong) = assert_rejects(
        Float::Rate,
        "resets",
        "(0m,120m]",
        Stale::Drop,
        Combine::Reassociate,
    );
    assert_eq!(expected, Some(0x3f82_f5a2_c8f3_c629));
    assert_eq!(wrong, Some(0x3f82_f5a2_c8f3_c628));
}

#[test]
fn increase_rejects_corrections_summed_once() {
    let (expected, wrong) = assert_rejects(
        Float::Increase,
        "reset_at_window_start",
        "(0m,180m]",
        Stale::Drop,
        Combine::CorrectionsOnce,
    );
    // Before extrapolation: the evaluator adds 30.0 then 9.1 to last minus
    // first; the mutant adds their sum once.
    let hours = float_rows(
        &fixture("reset_at_window_start").samples,
        window("(0m,180m]"),
        Stale::Drop,
    );
    assert_eq!(
        ((7.7_f64 - 30.0) + 30.0 + 9.1).to_bits(),
        0x4030_cccc_cccc_cccc
    );
    assert_eq!(
        corrections_once(&hours, true).to_bits(),
        0x4030_cccc_cccc_cccd
    );
    assert_eq!(expected, Some(0x4033_9999_9999_9999));
    assert_eq!(wrong, Some(0x4033_9999_9999_999a));
}

#[test]
fn rate_rejects_corrections_summed_once() {
    let (expected, wrong) = assert_rejects(
        Float::Rate,
        "reset_at_window_start",
        "(0m,180m]",
        Stale::Drop,
        Combine::CorrectionsOnce,
    );
    assert_eq!(expected, Some(0x3f5d_bbe2_91c9_89d2));
    assert_eq!(wrong, Some(0x3f5d_bbe2_91c9_89d3));
}

#[test]
fn delta_corrections_summed_once_is_the_documented_combination() {
    // `delta` adds no reset correction, so the second form of mutant (a) is
    // the documented combination itself and has nothing to reject.
    for fx in float_fixtures() {
        for &w in WINDOWS {
            assert_eq!(
                bits(combined(
                    Float::Delta,
                    &fx,
                    w,
                    Stale::Drop,
                    Combine::CorrectionsOnce
                )),
                bits(combined(Float::Delta, &fx, w, Stale::Drop, Combine::Exact)),
            );
        }
    }
}

#[test]
fn rate_rejects_counted_staleness_marker() {
    for f in [Float::Rate, Float::Increase] {
        let (_, wrong) = rejects_counted_marker(f, "(35m,95m]");
        assert!(wrong.is_some_and(|b| f64::from_bits(b).is_nan()));
    }
}

// ---- RAW ONLY rows ------------------------------------------------------------

fn rounding_hours() -> Vec<Vec<f64>> {
    hour_segments(&rounding_samples(), window("(0m,180m]"))
        .iter()
        .map(|(_, seg)| seg.iter().map(|&(_, v)| v).collect())
        .collect()
}

fn eval_rounding(query: &str) -> u64 {
    let w = window("(0m,180m]");
    eval_float(&rounding_samples(), query, w)
        .expect("evaluates to a value")
        .to_bits()
}

fn kahan_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;
    let new_c = if t.is_infinite() {
        0.0
    } else if sum.abs() >= inc.abs() {
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };
    (t, new_c)
}

fn kahan_sum(values: &[f64]) -> f64 {
    let (mut sum, mut c) = (0.0, 0.0);
    for &v in values {
        (sum, c) = kahan_inc(v, sum, c);
    }
    if sum.is_infinite() { sum } else { sum + c }
}

fn incremental_mean(values: &[f64]) -> f64 {
    let (mut mean, mut c, mut count) = (0.0_f64, 0.0, 0.0);
    for &v in values {
        count += 1.0;
        (mean, c) = kahan_inc(v / count - mean / count, mean, c);
    }
    if mean.is_infinite() { mean } else { mean + c }
}

/// `(count, mean, m2)` of the evaluator's compensated Welford pass.
fn welford(values: &[f64]) -> (f64, f64, f64) {
    let (mut count, mut mean, mut c_mean, mut m2, mut c_m2) = (0.0, 0.0, 0.0, 0.0, 0.0);
    for &v in values {
        count += 1.0;
        let delta = v - (mean + c_mean);
        (mean, c_mean) = kahan_inc(delta / count, mean, c_mean);
        (m2, c_m2) = kahan_inc(delta * (v - (mean + c_mean)), m2, c_m2);
    }
    (count, mean + c_mean, m2 + c_m2)
}

/// Chan et al.'s pairwise merge of per-hour `(count, mean, m2)`.
fn chan_variance(hours: &[(f64, f64, f64)]) -> f64 {
    let (mut n, mut mean, mut m2) = hours[0];
    for &(nb, mb, m2b) in &hours[1..] {
        let total = n + nb;
        let d = mb - mean;
        mean += d * nb / total;
        m2 = m2 + m2b + d * d * n * nb / total;
        n = total;
    }
    m2 / n
}

fn median(values: &[f64]) -> f64 {
    let mut v = values.to_vec();
    v.sort_by(f64::total_cmp);
    let rank = 0.5 * (v.len() as f64 - 1.0);
    let lo = rank.floor();
    let hi = (lo + 1.0).min(v.len() as f64 - 1.0);
    let weight = rank - lo;
    v[lo as usize] * (1.0 - weight) + v[hi as usize] * weight
}

/// `(n, Σx, Σy, Σxy, Σx²)` over one hour, `x` in seconds from `anchor_ns`.
fn regression_sums(seg: &[(i64, f64)], anchor_ns: i64) -> [f64; 5] {
    let mut s = [0.0; 5];
    for &(ts, v) in seg {
        let x = ns_to_seconds(ts - anchor_ns);
        s[0] += 1.0;
        s[1] += x;
        s[2] += v;
        s[3] += x * v;
        s[4] += x * x;
    }
    s
}

fn regression_from_hours(anchor_ns: i64) -> (f64, f64) {
    let mut s = [0.0; 5];
    for (_, seg) in hour_segments(&rounding_samples(), window("(0m,180m]")) {
        let h = regression_sums(&seg, anchor_ns);
        for (total, part) in s.iter_mut().zip(h) {
            *total += part;
        }
    }
    let [n, sx, sy, sxy, sx2] = s;
    let slope = (sxy - sx * sy / n) / (sx2 - sx * sx / n);
    (slope, sy / n - slope * sx / n)
}

#[test]
fn sum_over_time_raw_only_compensated_hour_sums_differ() {
    let per_hour: Vec<f64> = rounding_hours().iter().map(|h| kahan_sum(h)).collect();
    let combined = kahan_sum(&per_hour).to_bits();
    assert_eq!(
        eval_rounding("sum_over_time(m[180m])"),
        0x405c_5147_ae14_7ae2
    );
    assert_eq!(combined, 0x405c_5147_ae14_7ae1);
}

#[test]
fn avg_over_time_raw_only_weighted_hour_means_differ() {
    let hours = rounding_hours();
    let n: usize = hours.iter().map(Vec::len).sum();
    let weighted: Vec<f64> = hours
        .iter()
        .map(|h| incremental_mean(h) * h.len() as f64)
        .collect();
    let combined = (kahan_sum(&weighted) / n as f64).to_bits();
    assert_eq!(
        eval_rounding("avg_over_time(m[180m])"),
        0x4022_e0da_740d_a742
    );
    assert_eq!(combined, 0x4022_e0da_740d_a741);
}

#[test]
fn stdvar_over_time_raw_only_merged_hour_moments_differ() {
    let moments: Vec<(f64, f64, f64)> = rounding_hours().iter().map(|h| welford(h)).collect();
    let combined = chan_variance(&moments).to_bits();
    assert_eq!(
        eval_rounding("stdvar_over_time(m[180m])"),
        0x4087_624c_8ae6_6094
    );
    assert_eq!(combined, 0x4087_624c_8ae6_6095);
}

#[test]
fn stddev_over_time_raw_only_merged_hour_moments_differ() {
    let moments: Vec<(f64, f64, f64)> = rounding_hours().iter().map(|h| welford(h)).collect();
    let combined = chan_variance(&moments).sqrt().to_bits();
    assert_eq!(
        eval_rounding("stddev_over_time(m[180m])"),
        0x403b_5ad6_eadf_df79
    );
    assert_eq!(combined, 0x403b_5ad6_eadf_df7a);
}

#[test]
fn quantile_over_time_raw_only_median_of_hour_medians_differs() {
    let medians: Vec<f64> = rounding_hours().iter().map(|h| median(h)).collect();
    let combined = median(&medians).to_bits();
    assert_eq!(
        eval_rounding("quantile_over_time(0.5, m[180m])"),
        0x3fd3_3333_3333_3333
    );
    assert_eq!(combined, 0x3fe0_0000_0000_0000);
}

#[test]
fn predict_linear_raw_only_summed_hour_moments_differ() {
    let (slope, intercept) = regression_from_hours(window("(0m,180m]").end_ns());
    let combined = (slope * 600.0 + intercept).to_bits();
    assert_eq!(
        eval_rounding("predict_linear(m[180m], 600)"),
        0x4013_03a9_f975_b340
    );
    assert_eq!(combined, 0x4013_03a9_f975_b348);
}

#[test]
fn deriv_raw_only_summed_hour_moments_differ() {
    let first_ts = rounding_samples()[0].0;
    let (slope, _) = regression_from_hours(first_ts);
    assert_eq!(eval_rounding("deriv(m[180m])"), 0xbf4b_aa15_7caa_451d);
    assert_eq!(slope.to_bits(), 0xbf4b_aa15_7caa_4526);
}

// ---- Cross-source duplicates and staleness markers (ADR-0118) ---------------

#[path = "fixtures/stale_dedup.rs"]
mod stale_dedup;

#[path = "exact_hour_statistics/hour_source.rs"]
mod hour_source;

use stale_dedup::{
    Candidate, SOURCE_A, SOURCE_B, STALE_DEDUP_EXPECTED, STALE_DEDUP_FIXTURES, StaleDedupFixture,
    merged,
};

/// Every float row, in the declaration order of [`Float`].
const FLOAT_ROWS: [Float; 13] = [
    Float::Count,
    Float::Min,
    Float::Max,
    Float::Last,
    Float::Present,
    Float::Absent,
    Float::Resets,
    Float::Changes,
    Float::Irate,
    Float::Idelta,
    Float::Delta,
    Float::Rate,
    Float::Increase,
];

const STALE_DEDUP_WINDOWS: [&str; 2] = ["(0m,180m]", "(25m,50m]"];

fn row_name(f: Float) -> &'static str {
    f.row().function()
}

fn stale_dedup_fixture(name: &str) -> &'static StaleDedupFixture {
    STALE_DEDUP_FIXTURES
        .iter()
        .find(|f| f.name == name)
        .expect("known stale_dedup fixture")
}

fn merged_fixture(sd: &StaleDedupFixture) -> Fixture {
    Fixture {
        name: sd.name,
        samples: merged(sd),
    }
}

/// One sample per minute, the candidate with the greatest `key` at each.
fn merge_by<K: Ord>(
    candidates: impl IntoIterator<Item = Candidate>,
    key: impl Fn(&Candidate) -> K,
) -> Vec<(i64, f64)> {
    let mut winners: Vec<Candidate> = Vec::new();
    for c in candidates {
        match winners.iter_mut().find(|w| w.minute == c.minute) {
            Some(w) if key(&c) > key(w) => *w = c,
            Some(_) => {}
            None => winners.push(c),
        }
    }
    winners.sort_by_key(|c| c.minute);
    winners
        .iter()
        .map(|c| (c.minute * MIN_NS, f64::from_bits(c.bits)))
        .collect()
}

/// W1: each source's markers removed before the merge.
fn merge_markers_dropped_first(sd: &StaleDedupFixture) -> Vec<(i64, f64)> {
    merge_by(
        sd.candidates
            .iter()
            .copied()
            .filter(|c| c.bits != STALE_BITS),
        |c| (c.source, c.bits),
    )
}

/// W3: the greatest value bit pattern wins, the source ignored.
fn merge_by_value_bits(sd: &StaleDedupFixture) -> Vec<(i64, f64)> {
    merge_by(sd.candidates.iter().copied(), |c| c.bits)
}

/// W4: a minute where either source holds a marker is dropped.
fn merge_marker_dominates(sd: &StaleDedupFixture) -> Vec<(i64, f64)> {
    let marked: Vec<i64> = sd
        .candidates
        .iter()
        .filter(|c| c.bits == STALE_BITS)
        .map(|c| c.minute)
        .collect();
    merge_by(
        sd.candidates
            .iter()
            .copied()
            .filter(|c| !marked.contains(&c.minute)),
        |c| (c.source, c.bits),
    )
}

/// Asserts that the documented order (merge, then drop markers) agrees with
/// the evaluator on the merged series and that the wrong series, segmented
/// under `stale`, disagrees. Returns `(evaluator, wrong)`.
fn stale_dedup_rejects(
    f: Float,
    fx: &str,
    w: &str,
    wrong_merge: fn(&StaleDedupFixture) -> Vec<(i64, f64)>,
    stale: Stale,
) -> (Option<u64>, Option<u64>) {
    let sd = stale_dedup_fixture(fx);
    let fx = merged_fixture(sd);
    let w = window(w);
    let expected = bits(eval_float(&fx.samples, &f.query(w), w));
    let exact = bits(combined(f, &fx, w, Stale::Drop, Combine::Exact));
    let wrong_fx = Fixture {
        name: sd.name,
        samples: wrong_merge(sd),
    };
    let wrong = bits(combined(f, &wrong_fx, w, stale, Combine::Exact));
    assert_eq!(
        exact, expected,
        "{f:?} on {} over {}: documented order must agree",
        fx.name, w.label
    );
    assert_ne!(
        wrong, expected,
        "{f:?} on {} over {}: the wrong order agrees ({wrong:x?})",
        fx.name, w.label
    );
    (expected, wrong)
}

#[test]
fn staleness_marker_dropped_after_cross_source_dedup() {
    for sd in STALE_DEDUP_FIXTURES {
        let fx = merged_fixture(sd);
        for &w in WINDOWS {
            assert!(
                one_reset_per_hour(&fx, w),
                "{} over {}: more than one reset in an hour",
                fx.name,
                w.label
            );
            for f in FLOAT_ROWS {
                let expected = bits(eval_float(&fx.samples, &f.query(w), w));
                let got = bits(combined(f, &fx, w, Stale::Drop, Combine::Exact));
                assert_eq!(
                    got, expected,
                    "{f:?} on {} over {}: combined {got:x?}, evaluator {expected:x?}",
                    fx.name, w.label
                );
                assert_eq!(
                    combine_with_raw_edges(f, &fx, w).map(bits),
                    Ok(expected),
                    "{f:?} on {} over {}: raw edge hours",
                    fx.name,
                    w.label
                );
            }
        }
    }
    for &(name, label, row, want) in STALE_DEDUP_EXPECTED {
        let fx = merged_fixture(stale_dedup_fixture(name));
        let w = window(label);
        let f = *FLOAT_ROWS
            .iter()
            .find(|f| row_name(**f) == row)
            .expect("known float row");
        let got = bits(eval_float(&fx.samples, &f.query(w), w));
        assert_eq!(
            got, want,
            "{row} on {name} over {label}: evaluator {got:x?}, pinned {want:x?}"
        );
    }
    assert_eq!(STALE_DEDUP_EXPECTED.len(), 52);
    for sd in STALE_DEDUP_FIXTURES {
        for label in STALE_DEDUP_WINDOWS {
            for f in FLOAT_ROWS {
                let row = row_name(f);
                let pinned = STALE_DEDUP_EXPECTED
                    .iter()
                    .filter(|e| e.0 == sd.name && e.1 == label && e.2 == row)
                    .count();
                assert_eq!(pinned, 1, "{row} on {} over {label}", sd.name);
            }
        }
    }
}

#[test]
fn stale_dedup_rejects_marker_dropped_before_the_merge() {
    // A's -2.5 at 50m loses to B's marker, but survives when the marker is
    // removed before the merge.
    let fx = "stale_dedup_marker_wins";
    let w1 = merge_markers_dropped_first;
    let count = stale_dedup_rejects(Float::Count, fx, "(0m,180m]", w1, Stale::Drop);
    assert_eq!(
        count,
        (Some(0x402e_0000_0000_0000), Some(0x4031_0000_0000_0000))
    );
    let last = stale_dedup_rejects(Float::Last, fx, "(25m,50m]", w1, Stale::Drop);
    assert_eq!(
        last,
        (Some(0x4010_0000_0000_0000), Some(0xc004_0000_0000_0000))
    );
}

#[test]
fn stale_dedup_rejects_counted_marker() {
    let fx = "stale_dedup_marker_wins";
    let count = stale_dedup_rejects(Float::Count, fx, "(0m,180m]", merged, Stale::Keep);
    assert_eq!(
        count,
        (Some(0x402e_0000_0000_0000), Some(0x4031_0000_0000_0000))
    );
    let last = stale_dedup_rejects(Float::Last, fx, "(25m,50m]", merged, Stale::Keep);
    assert_eq!(last, (Some(0x4010_0000_0000_0000), Some(STALE_BITS)));
}

#[test]
fn stale_dedup_rejects_value_bits_merge() {
    // At 50m the greatest bit pattern is A's -2.5 in one fixture and A's
    // marker in the other; the source picks B in both.
    let w3 = merge_by_value_bits;
    let wins = stale_dedup_rejects(
        Float::Last,
        "stale_dedup_marker_wins",
        "(25m,50m]",
        w3,
        Stale::Drop,
    );
    assert_eq!(
        wins,
        (Some(0x4010_0000_0000_0000), Some(0xc004_0000_0000_0000))
    );
    let loses = stale_dedup_rejects(
        Float::Last,
        "stale_dedup_marker_loses",
        "(25m,50m]",
        w3,
        Stale::Drop,
    );
    assert_eq!(
        loses,
        (Some(0x4014_0000_0000_0000), Some(0x4010_0000_0000_0000))
    );
}

#[test]
fn stale_dedup_rejects_marker_dominating_merge() {
    // B's 5.0, -0.0 and NaN payload beat A's markers and are live samples.
    let fx = "stale_dedup_marker_loses";
    let w4 = merge_marker_dominates;
    let count = stale_dedup_rejects(Float::Count, fx, "(0m,180m]", w4, Stale::Drop);
    assert_eq!(
        count,
        (Some(0x4031_0000_0000_0000), Some(0x402c_0000_0000_0000))
    );
    let min = stale_dedup_rejects(Float::Min, fx, "(0m,180m]", w4, Stale::Drop);
    assert_eq!(
        min,
        (Some(0x8000_0000_0000_0000), Some(0x3ff0_0000_0000_0000))
    );
}

#[test]
fn stale_dedup_instant_selection_matches_the_merge() {
    fn greatest_bits(sd: &StaleDedupFixture, minute: i64) -> u64 {
        sd.candidates
            .iter()
            .filter(|c| c.minute == minute)
            .map(|c| c.bits)
            .max()
            .expect("a candidate at the minute")
    }
    fn merged_winner(sd: &StaleDedupFixture, minute: i64) -> u64 {
        merged(sd)
            .iter()
            .find(|s| s.0 == minute * MIN_NS)
            .map(|s| s.1.to_bits())
            .expect("a merged sample at the minute")
    }
    // At 50m the source decides against the bits, so the evaluator's
    // greatest-bits rule cannot stand in for the merge there.
    for sd in STALE_DEDUP_FIXTURES {
        assert_ne!(greatest_bits(sd, 50), merged_winner(sd, 50), "{}", sd.name);
    }
    let cases = [
        ("stale_dedup_marker_wins", 100, None),
        (
            "stale_dedup_marker_loses",
            100,
            Some(0x8000_0000_0000_0000_u64),
        ),
        ("stale_dedup_marker_loses", 140, Some(0x7ff8_0000_0000_beef)),
    ];
    for (name, minute, want) in cases {
        let sd = stale_dedup_fixture(name);
        let winner = merged_winner(sd, minute);
        assert_eq!(greatest_bits(sd, minute), winner, "{name} at {minute}m");
        // B listed first: the stable sort leaves A's sample last at each
        // shared minute.
        let samples: Vec<(i64, f64)> = [SOURCE_B, SOURCE_A]
            .iter()
            .flat_map(|&source| sd.candidates.iter().filter(move |c| c.source == source))
            .map(|c| (c.minute * MIN_NS, f64::from_bits(c.bits)))
            .collect();
        let source = TestSource::new()
            .with_series(&[("__name__", "m")], &samples)
            .expect("valid series");
        let result = Evaluator::new()
            .instant(&source, "m", minute * 60_000)
            .expect("evaluates");
        assert!(result.len() <= 1, "{name} at {minute}m: one series");
        let got = result.first().map(|s| s.value.to_bits());
        assert_eq!(got, want, "{name} at {minute}m: evaluator {got:x?}");
        assert_eq!(
            got,
            (winner != STALE_BITS).then_some(winner),
            "{name} at {minute}m: merged winner {winner:x}"
        );
    }
}

// ---- Native histograms --------------------------------------------------------

fn hist(scale: i32, first_index: i32, counts: &[f64], sum: f64) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: ResetHint::Unknown,
        scale,
        zero_threshold: 0.0,
        zero_count: 0.0,
        count: counts.iter().sum(),
        sum,
        positive_spans: vec![Span {
            offset: first_index,
            length: counts.len() as u32,
        }],
        negative_spans: Vec::new(),
        positive_buckets: counts.to_vec(),
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    }
}

const CUSTOM_BOUNDS: [f64; 3] = [0.5, 1.0, 2.0];

/// A custom-bucket (schema -53) histogram with `bounds` as its custom values.
fn custom(bounds: &[f64], counts: &[f64], sum: f64) -> FloatHistogram {
    FloatHistogram {
        scale: CUSTOM_BUCKETS_SCALE,
        custom_values: bounds.to_vec(),
        ..hist(0, 0, counts, sum)
    }
}

/// Which matrix rows a fixture belongs to: the exponential-schema rows, or the
/// custom-bucket rows (which also take the windows that mix the two).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Exponential,
    Custom,
}

struct HistFixture {
    name: &'static str,
    kind: Kind,
    samples: Vec<(i64, FloatHistogram)>,
    /// Float staleness markers on the same series. The evaluator's histogram
    /// selection reads only the histogram samples, so no row reads them.
    markers: Vec<i64>,
}

/// The `resets` float fixture's layout without its 90m sample: one reset
/// inside each of (0m,60m] and (60m,120m], one across the 60m boundary.
fn staleness_layout(make: impl Fn(f64) -> FloatHistogram) -> Vec<(i64, FloatHistogram)> {
    [
        (10, 10.1),
        (20, 20.2),
        (30, 5.3),
        (45, 15.4),
        (60, 25.7),
        (75, 3.3),
        (110, 23.1),
        (120, 2.2),
        (130, 12.7),
        (150, 22.9),
        (170, 33.1),
    ]
    .into_iter()
    .map(|(m, v)| (m * MIN_NS, make(v)))
    .collect()
}

fn hist_fixtures() -> Vec<HistFixture> {
    let two_resets = |make: &dyn Fn(f64) -> FloatHistogram| -> Vec<(i64, FloatHistogram)> {
        two_resets_samples()
            .into_iter()
            .map(|(ts, c)| (ts, make(c)))
            .collect()
    };
    // (85m,95m] holds the 90m marker and nothing else.
    let markers = vec![40 * MIN_NS, 90 * MIN_NS];
    let other_bounds = [0.5, 1.0, 4.0];
    vec![
        HistFixture {
            // Scale 1 -> 0 inside (0m,60m] (a decrease, not a reset), 0 -> 1
            // across the 60m boundary (a reset), a bucket reset inside
            // (60m,120m], 1 -> 0 across 120m; NaN sums with two payloads.
            name: "hist_schema_change",
            kind: Kind::Exponential,
            samples: vec![
                (10 * MIN_NS, hist(1, 1, &[1.0, 1.0, 1.0, 1.0], 4.0)),
                (30 * MIN_NS, hist(1, 1, &[2.0, 2.0, 2.0, 2.0], 8.5)),
                (50 * MIN_NS, hist(0, 1, &[5.0, 5.0], 11.25)),
                (60 * MIN_NS, hist(0, 1, &[6.0, 6.0], 13.0)),
                (70 * MIN_NS, hist(1, 1, &[4.0, 4.0, 4.0, 4.0], 16.0)),
                (90 * MIN_NS, hist(1, 1, &[5.0, 5.0, 5.0, 5.0], 20.5)),
                (110 * MIN_NS, hist(1, 1, &[1.0, 1.0, 1.0, 1.0], 4.25)),
                (120 * MIN_NS, hist(1, 1, &[2.0, 2.0, 2.0, 2.0], nan_a())),
                (130 * MIN_NS, hist(0, 1, &[5.0, 5.0], 11.0)),
                (150 * MIN_NS, hist(0, 1, &[7.0, 7.0], 15.5)),
                (170 * MIN_NS, hist(0, 1, &[9.0, 9.0], nan_b())),
            ],
            markers: Vec::new(),
        },
        HistFixture {
            // Two bucket resets inside (0m,60m], buckets [c, c].
            name: "hist_two_resets_one_hour",
            kind: Kind::Exponential,
            samples: two_resets(&|c| hist(0, 1, &[c, c], c)),
            markers: Vec::new(),
        },
        HistFixture {
            // The same resets, buckets [c, c, 1.0].
            name: "hist_two_resets_one_hour_offset",
            kind: Kind::Exponential,
            samples: two_resets(&|c| hist(0, 1, &[c, c, 1.0], c)),
            markers: Vec::new(),
        },
        HistFixture {
            name: "hist_staleness",
            kind: Kind::Exponential,
            samples: staleness_layout(|v| hist(0, 1, &[v, v / 2.0, 0.1], v * 0.75)),
            markers: markers.clone(),
        },
        HistFixture {
            // `hist_staleness`'s layout with custom buckets. The constant
            // first bucket makes the 0.9 quantile, which falls in (1,2],
            // depend on how many reset corrections were added.
            name: "hist_custom_buckets",
            kind: Kind::Custom,
            samples: staleness_layout(|v| custom(&CUSTOM_BOUNDS, &[0.1, v / 2.0, v], v * 1.1)),
            markers,
        },
        HistFixture {
            // `hist_two_resets_one_hour` with custom buckets.
            name: "hist_custom_two_resets_one_hour",
            kind: Kind::Custom,
            samples: two_resets(&|c| custom(&CUSTOM_BOUNDS, &[c, c], c)),
            markers: Vec::new(),
        },
        HistFixture {
            // A custom-bucket histogram at 50m between exponential ones.
            name: "hist_custom_beside_exponential",
            kind: Kind::Custom,
            samples: vec![
                (10 * MIN_NS, hist(0, 1, &[1.0, 1.0], 2.0)),
                (30 * MIN_NS, hist(0, 1, &[2.0, 2.0], 4.5)),
                (50 * MIN_NS, custom(&[1.0, 2.0], &[3.0, 3.0], 6.0)),
                (70 * MIN_NS, hist(0, 1, &[4.0, 4.0], 9.0)),
                (90 * MIN_NS, hist(0, 1, &[5.0, 5.0], 11.5)),
            ],
            markers: Vec::new(),
        },
        HistFixture {
            // The custom bounds change between 70m and 90m.
            name: "hist_custom_bounds_change",
            kind: Kind::Custom,
            samples: [(10, 1.0), (30, 2.0), (50, 3.0), (70, 4.0)]
                .into_iter()
                .map(|(m, v)| (m, custom(&CUSTOM_BOUNDS, &[v, v / 2.0], v * 1.25)))
                .chain(
                    [(90, 5.0), (110, 6.0), (130, 7.0)]
                        .into_iter()
                        .map(|(m, v)| (m, custom(&other_bounds, &[v, v / 2.0], v * 1.25))),
                )
                .map(|(m, h)| (m * MIN_NS, h))
                .collect(),
            markers: Vec::new(),
        },
    ]
}

fn hist_fixture(name: &str) -> HistFixture {
    hist_fixtures()
        .into_iter()
        .find(|f| f.name == name)
        .expect("known fixture")
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Hist {
    Count,
    Sum,
    Quantile,
    Delta,
    Irate,
    Idelta,
    Resets,
    Changes,
    CountOverTime,
    PresentOverTime,
    AbsentOverTime,
    LastOverTime,
}

impl Hist {
    fn form(self) -> HistogramForm {
        match self {
            Hist::Count => HistogramForm::CountOfIncrease,
            Hist::Sum => HistogramForm::SumOfRate,
            Hist::Quantile => HistogramForm::Quantile90OfRate,
            Hist::Delta => HistogramForm::Delta,
            Hist::Irate => HistogramForm::Irate,
            Hist::Idelta => HistogramForm::Idelta,
            Hist::Resets => HistogramForm::Resets,
            Hist::Changes => HistogramForm::Changes,
            Hist::CountOverTime => HistogramForm::CountOverTime,
            Hist::PresentOverTime => HistogramForm::PresentOverTime,
            Hist::AbsentOverTime => HistogramForm::AbsentOverTime,
            Hist::LastOverTime => HistogramForm::LastOverTime,
        }
    }

    fn query(self, w: Window) -> String {
        let range = format!("h[{}m]", w.range_min);
        let name = self.form().table_name();
        if name.contains("h[w]") {
            name.replace("h[w]", &range)
        } else {
            format!("{name}({range})")
        }
    }
}

/// Every field of a histogram result, floats by bit pattern.
#[derive(Debug, PartialEq)]
struct HistBits {
    counter_reset_hint: ResetHint,
    scale: i32,
    zero_threshold: u64,
    zero_count: u64,
    count: u64,
    sum: u64,
    positive_spans: Vec<Span>,
    negative_spans: Vec<Span>,
    positive_buckets: Vec<u64>,
    negative_buckets: Vec<u64>,
    custom_values: Vec<u64>,
}

impl HistBits {
    fn of(h: &FloatHistogram) -> HistBits {
        let all = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect();
        HistBits {
            counter_reset_hint: h.counter_reset_hint,
            scale: h.scale,
            zero_threshold: h.zero_threshold.to_bits(),
            zero_count: h.zero_count.to_bits(),
            count: h.count.to_bits(),
            sum: h.sum.to_bits(),
            positive_spans: h.positive_spans.clone(),
            negative_spans: h.negative_spans.clone(),
            positive_buckets: all(&h.positive_buckets),
            negative_buckets: all(&h.negative_buckets),
            custom_values: all(&h.custom_values),
        }
    }
}

/// One instant result element: a float or a native histogram.
#[derive(Debug, PartialEq)]
enum Out {
    Float(u64),
    Hist(HistBits),
}

fn float_out(v: f64) -> Out {
    Out::Float(v.to_bits())
}

fn float_bits(out: Option<Out>) -> u64 {
    match out {
        Some(Out::Float(b)) => b,
        other => panic!("expected a float result, got {other:?}"),
    }
}

/// The window's hour segments, the fixture's markers on the float channel left
/// out of the histogram samples as the evaluator's histogram selection does.
fn hist_segments(fx: &HistFixture, w: Window) -> Vec<(i64, Vec<HistogramSample>)> {
    hour_segments(&fx.samples, w)
        .into_iter()
        .map(|(hour, seg)| {
            let seg = seg
                .into_iter()
                .map(|(ts_ns, value)| HistogramSample { ts_ns, value })
                .collect();
            (hour, seg)
        })
        .collect()
}

/// The library's row of one hour segment, given the fixture's markers of that
/// hour too.
fn hist_row(fx: &HistFixture, hour: i64, seg: &[HistogramSample]) -> HistogramHourRow {
    let markers: Vec<Sample> = fx
        .markers
        .iter()
        .filter(|&&ts| hour_of(ts) == hour)
        .map(|&ts_ns| Sample {
            ts_ns,
            value: stale(),
        })
        .collect();
    match hour_row(hour, &markers, seg).expect("one merged hour") {
        Some(HourRow::Histogram(row)) => *row,
        other => panic!("expected a histogram row, got {other:?}"),
    }
}

fn hist_hours(fx: &HistFixture, w: Window) -> Vec<HistogramHourRow> {
    hist_segments(fx, w)
        .iter()
        .map(|(hour, seg)| hist_row(fx, *hour, seg))
        .collect()
}

/// [`witness_ignored`] for histogram rows.
fn hist_witness_ignored(rows: Vec<HistogramHourRow>) -> Vec<HistogramHourRow> {
    rows.into_iter()
        .map(|row| HistogramHourRow {
            resets: row.resets.min(1),
            ..row
        })
        .collect()
}

fn combined_out(value: Option<CombinedValue>) -> Option<Out> {
    value.map(|v| match v {
        CombinedValue::Float(v) => float_out(v),
        CombinedValue::Histogram(h) => Out::Hist(HistBits::of(&h)),
    })
}

/// The library's combination of hour rows.
fn combine_hist_rows(
    f: Hist,
    rows: &[HistogramHourRow],
    w: Window,
) -> Result<Option<Out>, CombineRefusal> {
    let segments: Vec<HistogramSegment> = rows.iter().map(HistogramSegment::Row).collect();
    combine_histogram(f.form(), &segments, w.range_window()).map(combined_out)
}

/// [`combine_with_raw_edges`] for histogram rows.
fn combine_hist_with_raw_edges(
    f: Hist,
    fx: &HistFixture,
    w: Window,
) -> Result<Option<Out>, CombineRefusal> {
    let hours = hist_segments(fx, w);
    let rows: Vec<Option<HistogramHourRow>> = hours
        .iter()
        .map(|(hour, seg)| w.holds_hour(*hour).then(|| hist_row(fx, *hour, seg)))
        .collect();
    let segments: Vec<HistogramSegment> = hours
        .iter()
        .zip(&rows)
        .map(|((_, seg), row)| match row {
            Some(row) => HistogramSegment::Row(row),
            None => HistogramSegment::Raw(seg),
        })
        .collect();
    combine_histogram(f.form(), &segments, w.range_window()).map(combined_out)
}

fn add_to(total: Option<FloatHistogram>, h: FloatHistogram) -> FloatHistogram {
    match total {
        None => h,
        Some(mut t) => {
            t.add_assign(&h);
            t
        }
    }
}

fn combine_hist(f: Hist, hours: &[HistogramHourRow], w: Window, how: Combine) -> Option<Out> {
    if how == Combine::Exact {
        return combine_hist_rows(f, hours, w).expect("the row's condition holds");
    }
    rate_wrongly(f, hours, w, how)
}

/// The three `rate`/`increase` rows under a form of mutant (a): `Reassociate`
/// (telescoped) or `CorrectionsOnce`.
fn rate_wrongly(f: Hist, hours: &[HistogramHourRow], w: Window, how: Combine) -> Option<Out> {
    let first = &hours.first()?.first;
    let last = &hours.last()?.last;
    let n: u64 = hours.iter().map(|h| h.sample_count).sum();
    if n < 2 || ns_to_seconds(last.ts_ns - first.ts_ns) == 0.0 || !one_family(hours) {
        return None;
    }
    let scale = hours.iter().map(|h| h.min_scale).min()?;
    let mut reduced = if how == Combine::Reassociate {
        telescoped_hist(hours, scale)?
    } else {
        let mut reduced = last.value.copy_to_scale(scale).expect("one schema family");
        reduced.sub_assign(&first.value.copy_to_scale(scale).expect("one schema family"));
        let mut once: Option<FloatHistogram> = None;
        for (k, h) in hours.iter().enumerate() {
            let boundary = (k > 0)
                .then(|| &hours[k - 1].last.value)
                .filter(|a| h.first.value.detect_reset(a));
            for c in boundary.into_iter().chain(&h.reset_correction) {
                let c = c.copy_to_scale(scale).expect("one schema family");
                once = Some(add_to(once, c));
            }
        }
        if let Some(t) = once {
            reduced.add_assign(&t);
        }
        reduced
    };
    reduced.counter_reset_hint = ResetHint::Gauge;
    let is_rate = f != Hist::Count;
    reduced.mul(histogram_factor(first.ts_ns, last.ts_ns, n, w, is_rate));
    Some(float_out(match f {
        Hist::Count => reduced.observation_count(),
        Hist::Sum => reduced.observation_sum(),
        Hist::Quantile => histogram_quantile(0.9, &reduced),
        _ => panic!("{how:?} is no mutant of {f:?}"),
    }))
}

/// Whether the hours hold one schema family between them.
fn one_family(hours: &[HistogramHourRow]) -> bool {
    hours.iter().all(|h| h.family.matches(&hours[0].family))
}

/// Mutant (a) for the histogram rows: each hour's own increase plus the gap
/// from the previous hour, summed across hours.
fn telescoped_hist(hours: &[HistogramHourRow], scale: i32) -> Option<FloatHistogram> {
    let mut total = None;
    for (k, h) in hours.iter().enumerate() {
        let mut inc = h
            .last
            .value
            .copy_to_scale(scale)
            .expect("one schema family");
        inc.sub_assign(
            &h.first
                .value
                .copy_to_scale(scale)
                .expect("one schema family"),
        );
        if k > 0 {
            let prev = &hours[k - 1].last.value;
            if h.first.value.detect_reset(prev) {
                inc.add_assign(
                    &h.first
                        .value
                        .copy_to_scale(scale)
                        .expect("one schema family"),
                );
            } else {
                let mut gap = h
                    .first
                    .value
                    .copy_to_scale(scale)
                    .expect("one schema family");
                gap.sub_assign(&prev.copy_to_scale(scale).expect("one schema family"));
                inc.add_assign(&gap);
            }
        }
        if let Some(c) = &h.reset_correction {
            inc.add_assign(&c.copy_to_scale(scale).expect("one schema family"));
        }
        total = Some(add_to(total, inc));
    }
    total
}

fn eval_hist_query(fx: &HistFixture, query: &str, w: Window) -> Vec<ravel_promql::InstantSample> {
    let mut source = TestSource::new()
        .with_histogram_series(&[("__name__", "h")], &fx.samples)
        .expect("valid series");
    if !fx.markers.is_empty() {
        let markers: Vec<(i64, f64)> = fx.markers.iter().map(|&ts| (ts, stale())).collect();
        source = source
            .with_series(&[("__name__", "h")], &markers)
            .expect("valid series");
    }
    Evaluator::new()
        .instant(&source, query, w.eval_ms())
        .expect("evaluates")
}

fn eval_hist(fx: &HistFixture, f: Hist, w: Window) -> Option<Out> {
    let result = eval_hist_query(fx, &f.query(w), w);
    assert!(result.len() <= 1, "{f:?}: one series in, at most one out");
    result.first().map(|s| match &s.histogram {
        Some(h) => Out::Hist(HistBits::of(h)),
        None => float_out(s.value),
    })
}

/// The condition of the `rate`/`increase` rows: at most one histogram reset
/// inside each hour segment.
fn one_hist_reset_per_hour(hours: &[HistogramHourRow]) -> bool {
    hours.iter().all(|h| h.resets <= 1)
}

fn every_hour(_: &[HistogramHourRow]) -> bool {
    true
}

/// [`assert_float_row_exact`] for the histogram rows of one kind.
fn assert_hist_row_exact(
    f: Hist,
    kind: Kind,
    holds: impl Fn(&[HistogramHourRow]) -> bool,
) -> usize {
    let mut produced = 0;
    for fx in hist_fixtures().into_iter().filter(|fx| fx.kind == kind) {
        let mut covered = 0;
        for &w in WINDOWS {
            let hours = hist_hours(&fx, w);
            if !holds(&hours) {
                continue;
            }
            let expected = eval_hist(&fx, f, w);
            let got = combine_hist(f, &hours, w, Combine::Exact);
            assert_eq!(
                got, expected,
                "{f:?} on {} over {}: combined, then evaluator",
                fx.name, w.label
            );
            assert_eq!(
                combine_hist_with_raw_edges(f, &fx, w).as_ref(),
                Ok(&expected),
                "{f:?} on {} over {}: raw edge hours, then evaluator",
                fx.name,
                w.label
            );
            if expected.is_some() {
                produced += 1;
            }
            if expected.is_some() || f == Hist::AbsentOverTime {
                covered += 1;
            }
        }
        assert!(
            covered > 0,
            "{f:?}: no window produced a value on {}",
            fx.name
        );
    }
    produced
}

#[test]
fn histogram_count_exact_with_one_reset_per_hour() {
    assert!(assert_hist_row_exact(Hist::Count, Kind::Exponential, one_hist_reset_per_hour) > 0);
}

#[test]
fn histogram_count_custom_buckets_exact_with_one_reset_per_hour() {
    assert!(assert_hist_row_exact(Hist::Count, Kind::Custom, one_hist_reset_per_hour) > 0);
}

#[test]
fn histogram_sum_exact_with_one_reset_per_hour() {
    assert!(assert_hist_row_exact(Hist::Sum, Kind::Exponential, one_hist_reset_per_hour) > 0);
}

#[test]
fn histogram_sum_custom_buckets_exact_with_one_reset_per_hour() {
    assert!(assert_hist_row_exact(Hist::Sum, Kind::Custom, one_hist_reset_per_hour) > 0);
}

#[test]
fn histogram_quantile_exact_with_one_reset_per_hour() {
    assert!(assert_hist_row_exact(Hist::Quantile, Kind::Exponential, one_hist_reset_per_hour) > 0);
}

#[test]
fn histogram_quantile_custom_buckets_exact_with_one_reset_per_hour() {
    assert!(assert_hist_row_exact(Hist::Quantile, Kind::Custom, one_hist_reset_per_hour) > 0);
}

#[test]
fn delta_histogram_exact_from_hour_endpoints() {
    assert!(assert_hist_row_exact(Hist::Delta, Kind::Exponential, every_hour) > 0);
}

#[test]
fn delta_custom_histogram_exact_from_hour_endpoints() {
    assert!(assert_hist_row_exact(Hist::Delta, Kind::Custom, every_hour) > 0);
}

#[test]
fn irate_histogram_exact_from_hour_last_two_samples() {
    assert!(assert_hist_row_exact(Hist::Irate, Kind::Exponential, every_hour) > 0);
}

#[test]
fn irate_custom_histogram_exact_from_hour_last_two_samples() {
    assert!(assert_hist_row_exact(Hist::Irate, Kind::Custom, every_hour) > 0);
}

#[test]
fn idelta_histogram_exact_from_hour_last_two_samples() {
    assert!(assert_hist_row_exact(Hist::Idelta, Kind::Exponential, every_hour) > 0);
}

#[test]
fn idelta_custom_histogram_exact_from_hour_last_two_samples() {
    assert!(assert_hist_row_exact(Hist::Idelta, Kind::Custom, every_hour) > 0);
}

#[test]
fn resets_histogram_exact_from_hour_pairs_and_edges() {
    assert!(assert_hist_row_exact(Hist::Resets, Kind::Exponential, every_hour) > 0);
}

#[test]
fn resets_custom_histogram_exact_from_hour_pairs_and_edges() {
    assert!(assert_hist_row_exact(Hist::Resets, Kind::Custom, every_hour) > 0);
}

#[test]
fn changes_histogram_exact_from_hour_pairs_and_edges() {
    assert!(assert_hist_row_exact(Hist::Changes, Kind::Exponential, every_hour) > 0);
}

#[test]
fn changes_custom_histogram_exact_from_hour_pairs_and_edges() {
    assert!(assert_hist_row_exact(Hist::Changes, Kind::Custom, every_hour) > 0);
}

#[test]
fn count_over_time_histogram_exact_from_hour_counts() {
    assert!(assert_hist_row_exact(Hist::CountOverTime, Kind::Exponential, every_hour) > 0);
}

#[test]
fn count_over_time_custom_histogram_exact_from_hour_counts() {
    assert!(assert_hist_row_exact(Hist::CountOverTime, Kind::Custom, every_hour) > 0);
}

#[test]
fn present_over_time_histogram_exact_from_hour_presence() {
    assert!(assert_hist_row_exact(Hist::PresentOverTime, Kind::Exponential, every_hour) > 0);
}

#[test]
fn present_over_time_custom_histogram_exact_from_hour_presence() {
    assert!(assert_hist_row_exact(Hist::PresentOverTime, Kind::Custom, every_hour) > 0);
}

#[test]
fn absent_over_time_histogram_exact_from_hour_presence() {
    // The one empty window is `hist_staleness`'s marker-only (85m,95m].
    assert_eq!(
        assert_hist_row_exact(Hist::AbsentOverTime, Kind::Exponential, every_hour),
        1
    );
}

#[test]
fn absent_over_time_custom_histogram_exact_from_hour_presence() {
    // The one empty window is `hist_custom_buckets`'s marker-only (85m,95m].
    assert_eq!(
        assert_hist_row_exact(Hist::AbsentOverTime, Kind::Custom, every_hour),
        1
    );
}

#[test]
fn last_over_time_histogram_exact_from_hour_last_sample() {
    assert!(assert_hist_row_exact(Hist::LastOverTime, Kind::Exponential, every_hour) > 0);
}

#[test]
fn last_over_time_custom_histogram_exact_from_hour_last_sample() {
    assert!(assert_hist_row_exact(Hist::LastOverTime, Kind::Custom, every_hour) > 0);
}

/// Every (fixture, window) of `kind` where `sum_over_time` (or, with `avg`,
/// `avg_over_time`) rebuilt from per-hour sums differs from the evaluator.
fn hour_sum_disagreements(kind: Kind, avg: bool) -> Vec<(&'static str, &'static str)> {
    let name = if avg {
        "avg_over_time"
    } else {
        "sum_over_time"
    };
    let mut differ = Vec::new();
    for fx in hist_fixtures().into_iter().filter(|fx| fx.kind == kind) {
        for &w in WINDOWS {
            let query = format!("{name}(h[{}m])", w.range_min);
            let expected = eval_hist_query(&fx, &query, w)
                .first()
                .and_then(|s| s.histogram.as_ref().map(HistBits::of));
            let segments = hour_segments(&fx.samples, w);
            let hour_sums: Vec<FloatHistogram> = segments
                .iter()
                .filter_map(|(_, seg)| sum_histograms(seg.iter().map(|(_, h)| h)))
                .collect();
            let n: usize = segments.iter().map(|(_, seg)| seg.len()).sum();
            let combined = (hour_sums.len() == segments.len())
                .then(|| sum_histograms(hour_sums.iter()))
                .flatten()
                .map(|mut h| {
                    if avg {
                        h.div(n as f64);
                    }
                    HistBits::of(&h)
                });
            if combined != expected {
                differ.push((fx.name, w.label));
            }
        }
    }
    differ
}

#[test]
fn sum_over_time_histogram_raw_only_hour_sums_differ() {
    assert_eq!(
        hour_sum_disagreements(Kind::Exponential, false),
        vec![
            ("hist_two_resets_one_hour", "(34m,167m]"),
            ("hist_two_resets_one_hour_offset", "(34m,167m]"),
            ("hist_staleness", "(0m,180m]"),
            ("hist_staleness", "(0m,120m]"),
            ("hist_staleness", "(34m,167m]"),
        ]
    );
}

#[test]
fn sum_over_time_custom_histogram_raw_only_hour_sums_differ() {
    assert_eq!(
        hour_sum_disagreements(Kind::Custom, false),
        vec![
            ("hist_custom_buckets", "(0m,180m]"),
            ("hist_custom_buckets", "(0m,120m]"),
            ("hist_custom_buckets", "(34m,167m]"),
            ("hist_custom_two_resets_one_hour", "(34m,167m]"),
        ]
    );
}

#[test]
fn avg_over_time_histogram_raw_only_hour_sums_differ() {
    assert_eq!(
        hour_sum_disagreements(Kind::Exponential, true),
        vec![
            ("hist_two_resets_one_hour", "(34m,167m]"),
            ("hist_two_resets_one_hour_offset", "(34m,167m]"),
            ("hist_staleness", "(0m,180m]"),
            ("hist_staleness", "(0m,120m]"),
            ("hist_staleness", "(34m,167m]"),
        ]
    );
}

#[test]
fn avg_over_time_custom_histogram_raw_only_hour_sums_differ() {
    assert_eq!(
        hour_sum_disagreements(Kind::Custom, true),
        vec![
            ("hist_custom_buckets", "(0m,180m]"),
            ("hist_custom_buckets", "(0m,120m]"),
            ("hist_custom_buckets", "(34m,167m]"),
            ("hist_custom_two_resets_one_hour", "(34m,167m]"),
        ]
    );
}

#[test]
fn float_only_range_functions_drop_histogram_windows() {
    // Every window of every histogram fixture, both kinds: no element and no
    // error, the `HistOverTime::Drop` arm of `histogram_over_time`.
    let queries: [fn(Window) -> String; 7] = [
        |w| format!("min_over_time(h[{}m])", w.range_min),
        |w| format!("max_over_time(h[{}m])", w.range_min),
        |w| format!("stddev_over_time(h[{}m])", w.range_min),
        |w| format!("stdvar_over_time(h[{}m])", w.range_min),
        |w| format!("quantile_over_time(0.5, h[{}m])", w.range_min),
        |w| format!("predict_linear(h[{}m], 600)", w.range_min),
        |w| format!("deriv(h[{}m])", w.range_min),
    ];
    let mut kinds = Vec::new();
    let mut no_value_forms = std::collections::HashSet::new();
    for fx in hist_fixtures() {
        for &w in WINDOWS {
            for query in &queries {
                let q = query(w);
                assert!(eval_hist_query(&fx, &q, w).is_empty(), "{q} on {}", fx.name);
            }
            let rows = hist_hours(&fx, w);
            let segments: Vec<HistogramSegment> = rows.iter().map(HistogramSegment::Row).collect();
            for (form, verdict) in HISTOGRAM_FORMS {
                if *verdict == RollupVerdict::NoValue {
                    let got = combine_histogram(*form, &segments, w.range_window());
                    assert_eq!(got, Ok(None), "{form:?} on {}", fx.name);
                    no_value_forms.insert(*form);
                }
            }
        }
        kinds.push(fx.kind);
    }
    assert!(kinds.contains(&Kind::Exponential) && kinds.contains(&Kind::Custom));
    assert_eq!(no_value_forms.len(), queries.len());
}

/// [`refused_then_forced`] for histogram rows.
fn hist_refused_then_forced(f: Hist, hours: &[HistogramHourRow], w: Window) -> u64 {
    assert_eq!(
        combine_hist_rows(f, hours, w),
        Err(CombineRefusal::ConditionFailed)
    );
    let forced = hist_witness_ignored(hours.to_vec());
    float_bits(combine_hist_rows(f, &forced, w).expect("the witness claims one reset"))
}

#[test]
fn histogram_rows_condition_fails_on_two_resets_in_one_hour() {
    let w = window("(0m,120m]");
    let mut found = Vec::new();
    for fx in hist_fixtures() {
        if !fx.name.starts_with("hist_two_resets") {
            continue;
        }
        let hours = hist_hours(&fx, w);
        assert_eq!(hours[0].resets, 2);
        for f in [Hist::Count, Hist::Sum, Hist::Quantile] {
            let expected = float_bits(eval_hist(&fx, f, w));
            let got = hist_refused_then_forced(f, &hours, w);
            found.push((fx.name, f, expected, got));
        }
    }
    // The summed in-hour correction moves the last bit of every row on at
    // least one of the two fixtures; equal pairs are rounding coincidences.
    assert_eq!(
        found,
        vec![
            (
                "hist_two_resets_one_hour",
                Hist::Count,
                0x4034_01dc_a01d_ca00,
                0x4034_01dc_a01d_ca01
            ),
            (
                "hist_two_resets_one_hour",
                Hist::Sum,
                0x3f56_c38a_61fb_357b,
                0x3f56_c38a_61fb_357c
            ),
            (
                "hist_two_resets_one_hour",
                Hist::Quantile,
                0x400b_db8c_dadb_e120,
                0x400b_db8c_dadb_e120
            ),
            (
                "hist_two_resets_one_hour_offset",
                Hist::Count,
                0x4036_3068_4306_842f,
                0x4036_3068_4306_842f
            ),
            (
                "hist_two_resets_one_hour_offset",
                Hist::Sum,
                0x3f56_c38a_61fb_357b,
                0x3f56_c38a_61fb_357c
            ),
            (
                "hist_two_resets_one_hour_offset",
                Hist::Quantile,
                0x400f_eaf9_3725_73ad,
                0x400f_eaf9_3725_73ab
            ),
        ]
    );
}

#[test]
fn custom_histogram_rows_condition_fails_on_two_resets_in_one_hour() {
    let fx = hist_fixture("hist_custom_two_resets_one_hour");
    let w = window("(0m,120m]");
    let hours = hist_hours(&fx, w);
    assert_eq!(hours[0].resets, 2);
    let mut found = Vec::new();
    for f in [Hist::Count, Hist::Sum, Hist::Quantile] {
        let expected = float_bits(eval_hist(&fx, f, w));
        let got = hist_refused_then_forced(f, &hours, w);
        found.push((f, expected, got));
    }
    assert_eq!(
        found,
        vec![
            (Hist::Count, 0x4034_01dc_a01d_ca00, 0x4034_01dc_a01d_ca01),
            (Hist::Sum, 0x3f56_c38a_61fb_357b, 0x3f56_c38a_61fb_357c),
            (Hist::Quantile, 0x3fe0_0000_0000_0000, 0x3fe0_0000_0000_0000),
        ]
    );
}

#[test]
fn histogram_rows_exact_where_the_window_mixes_schemas_or_bounds() {
    // `histogram_rate` returns no value for a window that mixes exponential
    // and custom schemas or holds two custom bound sets; the hour family
    // statistic gives the combination the same answer.
    for (fx, mixed, single) in [
        ("hist_custom_beside_exponential", "(0m,120m]", "(60m,120m]"),
        ("hist_custom_bounds_change", "(60m,120m]", "(70m,130m]"),
    ] {
        let fx = hist_fixture(fx);
        for (label, want_value) in [(mixed, false), (single, true)] {
            let w = window(label);
            let hours = hist_hours(&fx, w);
            assert!(!hours.is_empty());
            assert_eq!(one_family(&hours), want_value, "{} {label}", fx.name);
            for f in [Hist::Count, Hist::Sum, Hist::Quantile, Hist::Delta] {
                let expected = eval_hist(&fx, f, w);
                assert_eq!(expected.is_some(), want_value, "{f:?} {} {label}", fx.name);
                assert_eq!(
                    combine_hist(f, &hours, w, Combine::Exact),
                    expected,
                    "{f:?} {} {label}",
                    fx.name
                );
            }
        }
    }
}

#[test]
fn histogram_sum_rejects_telescoped_hour_sum() {
    // Telescoping reads the NaN sum of the 120m histogram, the last of hour
    // (60m,120m]; the evaluator reads only the endpoints and the reset pairs.
    let fx = hist_fixture("hist_schema_change");
    let w = window("(34m,167m]");
    let hours = hist_hours(&fx, w);
    let expected = eval_hist(&fx, Hist::Sum, w);
    assert_eq!(expected, Some(Out::Float(0x3f76_24fe_38ca_86e2)));
    assert_eq!(combine_hist(Hist::Sum, &hours, w, Combine::Exact), expected);
    assert_eq!(
        combine_hist(Hist::Sum, &hours, w, Combine::Reassociate),
        Some(Out::Float(NAN_A))
    );
}

#[test]
fn histogram_rows_reassociations_disagree_on_pinned_windows() {
    // Every window where the rows' condition holds, both forms of mutant (a),
    // all three rows. The telescoped sum disagrees with the evaluator where it
    // reads the 120m NaN sum and, through rounding, on `hist_staleness` and
    // `hist_custom_buckets`; corrections summed once disagree on
    // `hist_custom_buckets` only.
    let mut disagree = Vec::new();
    for fx in hist_fixtures() {
        for &w in WINDOWS {
            let hours = hist_hours(&fx, w);
            if !one_hist_reset_per_hour(&hours) {
                continue;
            }
            for f in [Hist::Count, Hist::Sum, Hist::Quantile] {
                let expected = eval_hist(&fx, f, w);
                for how in [Combine::Reassociate, Combine::CorrectionsOnce] {
                    if combine_hist(f, &hours, w, how) != expected {
                        disagree.push((fx.name, w.label, f, how));
                    }
                }
            }
        }
    }
    let telescoped_sum = |w| ("hist_schema_change", w, Hist::Sum, Combine::Reassociate);
    let custom = |w, f, how| ("hist_custom_buckets", w, f, how);
    assert_eq!(
        disagree,
        vec![
            telescoped_sum("(0m,180m]"),
            telescoped_sum("(34m,167m]"),
            telescoped_sum("(70m,130m]"),
            (
                "hist_staleness",
                "(0m,120m]",
                Hist::Count,
                Combine::Reassociate
            ),
            (
                "hist_staleness",
                "(0m,120m]",
                Hist::Quantile,
                Combine::Reassociate
            ),
            custom("(0m,180m]", Hist::Count, Combine::Reassociate),
            custom("(0m,180m]", Hist::Quantile, Combine::Reassociate),
            custom("(0m,120m]", Hist::Count, Combine::CorrectionsOnce),
            custom("(0m,120m]", Hist::Quantile, Combine::Reassociate),
            custom("(0m,120m]", Hist::Quantile, Combine::CorrectionsOnce),
            custom("(34m,167m]", Hist::Count, Combine::CorrectionsOnce),
            custom("(34m,167m]", Hist::Sum, Combine::Reassociate),
            custom("(34m,167m]", Hist::Quantile, Combine::CorrectionsOnce),
            custom("(70m,130m]", Hist::Count, Combine::Reassociate),
            custom("(70m,130m]", Hist::Quantile, Combine::Reassociate),
        ]
    );
}

#[test]
fn schema_change_fixture_exercises_both_scale_directions() {
    let fx = hist_fixture("hist_schema_change");
    let hours = hist_hours(&fx, window("(0m,180m]"));
    let scales: Vec<i32> = hours.iter().map(|h| h.min_scale).collect();
    assert_eq!(scales, vec![0, 1, 0]);
    // The 60m -> 70m scale increase is a reset across the boundary.
    assert!(hours[1].first.value.detect_reset(&hours[0].last.value));
    assert_eq!(
        hours.iter().map(|h| h.resets).collect::<Vec<_>>(),
        vec![0, 1, 0]
    );
}

// ---- A raw hour with two resets beside hours read from rows -------------------

/// One reset inside `(0m,60m]`, two inside `(60m,120m]`, and one across the
/// 120m boundary.
fn two_resets_beside_rollups() -> Vec<(i64, f64)> {
    at(&[
        (20, 4.7),
        (40, 9.6),
        (50, 0.4),
        (60, 2.9),
        (70, 3.1),
        (80, 7.17),
        (90, 0.7),
        (100, 0.1),
        (110, 0.3),
        (120, 1.3),
        (130, 0.9),
        (150, 2.3),
        (170, 5.9),
    ])
}

#[test]
fn raw_hour_with_two_resets_beside_rollup_hours() {
    let w = window("(0m,180m]");
    let samples = two_resets_beside_rollups();
    let hours = float_segments(&samples, w, Stale::Drop);
    let rows = float_rows(&samples, w, Stale::Drop);
    assert_eq!(
        rows.iter().map(|r| r.resets).collect::<Vec<_>>(),
        vec![1, 2, 0]
    );
    let segments = [
        FloatSegment::Row(&rows[0]),
        FloatSegment::Raw(&hours[1].1),
        FloatSegment::Row(&rows[2]),
    ];
    let mut found = Vec::new();
    for f in [Float::Increase, Float::Rate] {
        let expected = bits(eval_float(&samples, &f.query(w), w)).expect("a value");
        let mixed = combine_float(f.row(), &segments, w.range_window());
        assert_eq!(mixed.map(bits), Ok(Some(expected)), "{f:?}");
        // The same hour as a row is refused, and its summed correction gives
        // other bits.
        assert_eq!(
            combine_rows(f, &rows, w),
            Err(CombineRefusal::ConditionFailed)
        );
        let forced = combine_rows(f, &witness_ignored(rows.clone()), w).expect("one reset claimed");
        found.push((f, expected, bits(forced).expect("a value")));
    }

    assert_eq!(
        found,
        vec![
            (
                Float::Increase,
                0x4036_2227_983c_131d,
                0x4036_2227_983c_131e
            ),
            (Float::Rate, 0x3f60_c9e2_1c3e_4152, 0x3f60_c9e2_1c3e_4153),
        ]
    );

    // The six histogram rows under the condition, over the same resets.
    let mut summed_differs = Vec::new();
    for (kind, make) in [
        (
            Kind::Exponential,
            (|c| hist(0, 1, &[c, c, 1.0], c)) as fn(f64) -> FloatHistogram,
        ),
        (Kind::Custom, |c| {
            custom(&CUSTOM_BOUNDS, &[0.1, c / 2.0, c], c * 1.1)
        }),
    ] {
        let fx = HistFixture {
            name: "two_resets_beside_rollups",
            kind,
            samples: samples.iter().map(|&(ts, c)| (ts, make(c))).collect(),
            markers: Vec::new(),
        };
        let hours = hist_segments(&fx, w);
        let rows = hist_hours(&fx, w);
        assert_eq!(
            rows.iter().map(|r| r.resets).collect::<Vec<_>>(),
            vec![1, 2, 0]
        );
        let segments = [
            HistogramSegment::Row(&rows[0]),
            HistogramSegment::Raw(&hours[1].1),
            HistogramSegment::Row(&rows[2]),
        ];
        for f in [Hist::Count, Hist::Sum, Hist::Quantile] {
            let expected = eval_hist(&fx, f, w);
            assert!(expected.is_some(), "{f:?} {kind:?}");
            let mixed = combine_histogram(f.form(), &segments, w.range_window()).map(combined_out);
            assert_eq!(mixed.as_ref(), Ok(&expected), "{f:?} {kind:?}");
            if hist_refused_then_forced(f, &rows, w) != float_bits(expected) {
                summed_differs.push((kind, f));
            }
        }
    }
    assert_eq!(
        summed_differs,
        vec![
            (Kind::Exponential, Hist::Count),
            (Kind::Exponential, Hist::Sum),
            (Kind::Custom, Hist::Sum),
            (Kind::Custom, Hist::Quantile),
        ]
    );
}

// ---- Random samples -------------------------------------------------------------

const ROWS_UNDER_CONDITION: [Float; 2] = [Float::Increase, Float::Rate];
const HIST_ROWS: [Hist; 12] = [
    Hist::Count,
    Hist::Sum,
    Hist::Quantile,
    Hist::Delta,
    Hist::Irate,
    Hist::Idelta,
    Hist::Resets,
    Hist::Changes,
    Hist::CountOverTime,
    Hist::PresentOverTime,
    Hist::AbsentOverTime,
    Hist::LastOverTime,
];
const HIST_ROWS_UNDER_CONDITION: [Hist; 3] = [Hist::Count, Hist::Sum, Hist::Quantile];

fn sample_value() -> impl Strategy<Value = f64> {
    prop_oneof![
        12 => (0u32..200).prop_map(|v| f64::from(v) * 0.1),
        2 => any::<f64>(),
        1 => prop::sample::select(vec![
            0.0,
            -0.0,
            nan_a(),
            nan_b(),
            f64::INFINITY,
            f64::NEG_INFINITY,
        ]),
        1 => Just(stale()),
    ]
}

fn sample_histogram() -> impl Strategy<Value = FloatHistogram> {
    let bucket = || (0u32..60).prop_map(|v| f64::from(v) * 0.1);
    let hint = prop_oneof![
        8 => Just(ResetHint::Unknown),
        1 => Just(ResetHint::Yes),
        1 => Just(ResetHint::No),
    ];
    (
        0u32..40,
        [bucket(), bucket(), bucket()],
        sample_value(),
        hint,
    )
        .prop_map(|(shape, counts, sum, counter_reset_hint)| {
            let h = match shape {
                0 => custom(&CUSTOM_BOUNDS, &counts, sum),
                1..=8 => hist(1, 1, &counts, sum),
                _ => hist(0, 1, &counts, sum),
            };
            FloatHistogram {
                counter_reset_hint,
                ..h
            }
        })
}

/// Samples at whole milliseconds of the first `hours` hours, in time order,
/// the last one drawn kept at a timestamp drawn twice.
fn deduplicated<T: std::fmt::Debug>(
    hours: i64,
    value: impl Strategy<Value = T>,
) -> impl Strategy<Value = Vec<(i64, T)>> {
    // A coarse grid makes shared timestamps and hour-boundary samples common.
    let ts_ms = prop_oneof![
        (1..=hours * 60).prop_map(|minute| minute * 60_000),
        1..=hours * 3_600_000,
    ];
    prop::collection::vec((ts_ms, value), 0..24).prop_map(|drawn| {
        let merged: std::collections::BTreeMap<i64, T> = drawn.into_iter().collect();
        merged
            .into_iter()
            .map(|(ms, v)| (ms * 1_000_000, v))
            .collect()
    })
}

/// A window of whole minutes inside `(0m,240m]`.
fn random_window() -> impl Strategy<Value = Window> {
    (1i64..=240)
        .prop_flat_map(|eval_min| (Just(eval_min), 1..=eval_min))
        .prop_map(|(eval_min, range_min)| Window {
            label: "random",
            eval_min,
            range_min,
        })
}

const ONE_HOUR: Window = Window {
    label: "(0m,60m]",
    eval_min: 60,
    range_min: 60,
};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// One hour's row answers every float row as the evaluator does, and the
    /// rows under the condition refuse exactly the hours in which the
    /// evaluator counts two or more resets.
    #[test]
    fn single_hour_float_rows_equal_the_evaluator(
        samples in deduplicated(1, sample_value()),
    ) {
        let w = ONE_HOUR;
        let rows = float_rows(&samples, w, Stale::Drop);
        let resets = eval_float(&samples, &Float::Resets.query(w), w).unwrap_or(0.0);
        for f in FLOAT_ROWS {
            let got = combine_rows(f, &rows, w).map(bits);
            if resets >= 2.0 && ROWS_UNDER_CONDITION.contains(&f) {
                prop_assert_eq!(got, Err(CombineRefusal::ConditionFailed), "{:?}", f);
            } else {
                let expected = bits(eval_float(&samples, &f.query(w), w));
                prop_assert_eq!(got, Ok(expected), "{:?}", f);
            }
        }
    }

    #[test]
    fn single_hour_histogram_rows_equal_the_evaluator(
        samples in deduplicated(1, sample_histogram()),
    ) {
        let w = ONE_HOUR;
        let fx = random_hist_fixture(samples);
        let rows = hist_hours(&fx, w);
        let resets = match eval_hist(&fx, Hist::Resets, w) {
            Some(Out::Float(b)) => f64::from_bits(b),
            _ => 0.0,
        };
        for f in HIST_ROWS {
            let got = combine_hist_rows(f, &rows, w);
            if resets >= 2.0 && HIST_ROWS_UNDER_CONDITION.contains(&f) {
                prop_assert_eq!(got, Err(CombineRefusal::ConditionFailed), "{:?}", f);
            } else {
                prop_assert_eq!(got, Ok(eval_hist(&fx, f, w)), "{:?}", f);
            }
        }
    }

    /// Any split of a window's hours between rows and raw samples gives the
    /// evaluator's bits, as long as an hour with two or more resets is raw for
    /// the rows under the condition.
    #[test]
    fn hours_from_rows_and_raw_samples_equal_the_evaluator(
        samples in deduplicated(4, sample_value()),
        histograms in deduplicated(4, sample_histogram()),
        w in random_window(),
        read_raw in prop::array::uniform4(any::<bool>()),
    ) {
        let from_row = |hour: i64| w.holds_hour(hour) && !read_raw[hour as usize];

        let hours = float_segments(&samples, w, Stale::Drop);
        for f in FLOAT_ROWS {
            let conditional = ROWS_UNDER_CONDITION.contains(&f);
            let rows: Vec<Option<FloatHourRow>> = hours
                .iter()
                .map(|(hour, seg)| {
                    float_row(*hour, seg)
                        .filter(|row| from_row(*hour) && !(conditional && row.resets > 1))
                })
                .collect();
            let segments: Vec<FloatSegment> = hours
                .iter()
                .zip(&rows)
                .map(|((_, seg), row)| {
                    row.as_ref().map_or(FloatSegment::Raw(seg), FloatSegment::Row)
                })
                .collect();
            let got = combine_float(f.row(), &segments, w.range_window()).map(bits);
            let expected = bits(eval_float(&samples, &f.query(w), w));
            prop_assert_eq!(got, Ok(expected), "{:?}", f);
        }

        let fx = random_hist_fixture(histograms);
        let hours = hist_segments(&fx, w);
        for f in HIST_ROWS {
            let conditional = HIST_ROWS_UNDER_CONDITION.contains(&f);
            let rows: Vec<Option<HistogramHourRow>> = hours
                .iter()
                .map(|(hour, seg)| {
                    Some(hist_row(&fx, *hour, seg))
                        .filter(|row| from_row(*hour) && !(conditional && row.resets > 1))
                })
                .collect();
            let segments: Vec<HistogramSegment> = hours
                .iter()
                .zip(&rows)
                .map(|((_, seg), row)| {
                    row.as_ref().map_or(HistogramSegment::Raw(seg), HistogramSegment::Row)
                })
                .collect();
            let got = combine_histogram(f.form(), &segments, w.range_window()).map(combined_out);
            prop_assert_eq!(got, Ok(eval_hist(&fx, f, w)), "{:?}", f);
        }
    }
}

fn random_hist_fixture(samples: Vec<(i64, FloatHistogram)>) -> HistFixture {
    HistFixture {
        name: "random",
        kind: Kind::Exponential,
        samples,
        markers: Vec::new(),
    }
}

// ---- The verdict lists against the document -------------------------------------

/// The matrix table of `docs/query-engine.md` whose header starts with
/// `header`, as the cells of each row.
fn matrix_table(header: &str) -> Vec<Vec<&'static str>> {
    let doc = include_str!("../../../docs/query-engine.md");
    let (_, section) = doc
        .split_once("\n## Exact acceleration matrix\n")
        .expect("the matrix section");
    let section = section.split("\n## ").next().expect("a first part");
    let mut lines = section.lines().skip_while(|line| !line.starts_with(header));
    assert!(lines.next().is_some(), "no table with header {header}");
    lines
        .skip(1)
        .take_while(|line| line.starts_with('|'))
        .map(|line| line.trim_matches('|').split('|').map(str::trim).collect())
        .collect()
}

/// The backquoted names of a table cell.
fn quoted(cell: &str) -> Vec<&str> {
    cell.split('`').skip(1).step_by(2).collect()
}

fn verdict_of(cell: &str) -> RollupVerdict {
    match cell {
        "EXACT" => RollupVerdict::Served,
        "EXACT UNDER CONDITION" => RollupVerdict::ServedUnderCondition,
        "RAW ONLY" => RollupVerdict::RawOnly,
        "NO VALUE" => RollupVerdict::NoValue,
        other => panic!("unknown verdict {other}"),
    }
}

#[test]
fn float_rows_match_the_matrix_table() {
    let table = matrix_table("| Function | Verdict |");
    assert_eq!(table.len(), 20);
    let documented: Vec<(&str, RollupVerdict)> = table
        .iter()
        .flat_map(|cells| {
            quoted(cells[0])
                .into_iter()
                .map(|name| (name, verdict_of(cells[1])))
        })
        .collect();
    let listed: Vec<(&str, RollupVerdict)> = FloatRow::ALL
        .iter()
        .map(|row| (row.function(), row.verdict()))
        .collect();
    assert_eq!(listed, documented);
}

#[test]
fn histogram_forms_match_the_matrix_table() {
    let table = matrix_table("| Function | Kind | Verdict |");
    assert_eq!(table.len(), 29);
    for kind in ["exponential", "custom"] {
        let mut documented: Vec<(&str, RollupVerdict)> = table
            .iter()
            .filter(|cells| cells[1] == kind || cells[1] == "both")
            .flat_map(|cells| {
                quoted(cells[0])
                    .into_iter()
                    .map(|name| (name, verdict_of(cells[2])))
            })
            .collect();
        let mut listed: Vec<(&str, RollupVerdict)> = HISTOGRAM_FORMS
            .iter()
            .map(|(form, verdict)| (form.table_name(), *verdict))
            .collect();
        documented.sort_unstable_by_key(|(name, _)| *name);
        listed.sort_unstable_by_key(|(name, _)| *name);
        assert_eq!(listed, documented, "{kind}");
    }
}
