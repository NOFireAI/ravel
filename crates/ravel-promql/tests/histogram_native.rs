//! Integration tests for the native-histogram function forms
//! driven end to end through the `Evaluator` over a `TestSource` that carries
//! injected native-histogram series. These exercise the wiring (selector ->
//! histogram element -> function/aggregation) that the per-module unit tests
//! do not, complementing the algorithm fixtures in `src/histogram.rs`.
//!
//! Every value here is hand-computed from Prometheus' documented algorithms;
//! the live differential gate cannot run for native histograms yet (no read
//! path feeds them into Ravel), so these fixtures are the acceptance bar.

#![allow(clippy::expect_used)]

use ravel_promql::histogram::{FloatHistogram, ResetHint, Span};
use ravel_promql::testsource::TestSource;
use ravel_promql::{Evaluator, InstantSample, Value};

/// A positive-only histogram at scale 0, one span from index 1, `counts`
/// consecutive buckets. Bucket i (1-based) covers `(2^(i-1), 2^i]`.
fn hist(counts: &[f64], sum: f64) -> FloatHistogram {
    let total: f64 = counts.iter().sum();
    FloatHistogram {
        counter_reset_hint: ResetHint::Unknown,
        scale: 0,
        zero_threshold: 0.0,
        zero_count: 0.0,
        count: total,
        sum,
        positive_spans: vec![Span {
            offset: 1,
            length: counts.len() as u32,
        }],
        negative_spans: Vec::new(),
        positive_buckets: counts.to_vec(),
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    }
}

/// A positive-only histogram at an arbitrary `scale`, one span from
/// `first_index`, `counts` consecutive buckets. Lets a test build two adjacent
/// samples of one series at different schemas, the shape RSEG persists when a
/// flush down-converts a scale to fit its bucket-count limit.
fn hist_scale(scale: i32, first_index: i32, counts: &[f64], sum: f64) -> FloatHistogram {
    let total: f64 = counts.iter().sum();
    FloatHistogram {
        counter_reset_hint: ResetHint::Unknown,
        scale,
        zero_threshold: 0.0,
        zero_count: 0.0,
        count: total,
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

fn sec_ns(s: i64) -> i64 {
    s * 1_000_000_000
}

fn floats(v: &[InstantSample]) -> Vec<f64> {
    v.iter().map(|s| s.value).collect()
}

#[test]
fn native_histogram_quantile_over_a_selector() {
    let src = TestSource::new()
        .with_histogram_series(&[("__name__", "h")], &[(0, hist(&[2.0, 2.0], 0.0))])
        .expect("valid series");
    // Buckets (1,2]:2 (2,4]:2. Median rank 2 -> upper bound of first bucket 2.
    let got = Evaluator::new()
        .instant(&src, "histogram_quantile(0.5, h)", 0)
        .expect("evaluates");
    assert_eq!(floats(&got), vec![2.0]);
    // The metric name is dropped (function result); no `le` label appears.
    assert!(got[0].labels.get("__name__").is_none());
    assert!(got[0].labels.get("le").is_none());
}

#[test]
fn native_histogram_quantile_and_fraction_hold_past_the_i32_scale_width() {
    // Two adjacent buckets meet at 2^(2^30 / 2^scale). At these scales they are
    // so narrow that every quantile is that bound to within 1e-8.
    for (scale, near) in [(30, 2.0), (31, 2.0f64.sqrt()), (32, 2.0f64.powf(0.25))] {
        let h = hist_scale(scale, 1 << 30, &[1.0, 1.0], 0.0);
        let src = TestSource::new()
            .with_histogram_series(&[("__name__", "h")], &[(0, h)])
            .expect("valid series");
        let eval = |query: &str| {
            let got = Evaluator::new().instant(&src, query, 0).expect("evaluates");
            floats(&got)
        };
        for phi in ["0", "0.5", "1"] {
            let got = eval(&format!("histogram_quantile({phi}, h)"));
            assert_eq!(got.len(), 1);
            assert!(
                (got[0] - near).abs() < 1e-8,
                "quantile {phi} at scale {scale}: got {}, want about {near}",
                got[0]
            );
        }
        let around = format!("histogram_fraction({}, {}, h)", near - 0.1, near + 0.1);
        assert_eq!(eval(&around), vec![1.0], "scale {scale}");
        assert_eq!(eval("histogram_fraction(2.1, 3, h)"), vec![0.0]);
    }
}

#[test]
fn histogram_count_of_rate_is_a_float() {
    // A counter native histogram observed at 150s and 300s, no reset. The
    // query window at t=5m over [5m] is the left-open (0, 300s]; both samples
    // fall inside. sampled_interval = 150s, duration_to_start = 150s (< the
    // 1.1x threshold 165s), duration_to_end = 0, so
    // extrapolate_to_interval = 150 + 150 = 300s and the factor is 2. rate
    // divides by the 300s range: count = (8-2) * 2 / 300 = 0.04.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(150), hist(&[2.0], 4.0)),
                (sec_ns(300), hist(&[8.0], 16.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "histogram_count(rate(h[5m]))", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    assert!((got[0].value - 0.04).abs() < 1e-12, "got {}", got[0].value);
}

#[test]
fn increase_over_a_native_histogram_counts_without_per_second() {
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(150), hist(&[2.0], 4.0)),
                (sec_ns(300), hist(&[8.0], 16.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "histogram_sum(increase(h[5m]))", 5 * 60_000)
        .expect("evaluates");
    // Same factor 2 as the rate case, without the per-second division:
    // increase sum = (16 - 4) * 2 = 24.
    assert_eq!(got.len(), 1);
    assert!((got[0].value - 24.0).abs() < 1e-9, "got {}", got[0].value);
}

#[test]
fn sum_aggregation_of_native_histograms() {
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h"), ("i", "1")],
            &[(0, hist(&[1.0, 2.0], 3.0))],
        )
        .expect("valid")
        .with_histogram_series(
            &[("__name__", "h"), ("i", "2")],
            &[(0, hist(&[4.0, 5.0], 9.0))],
        )
        .expect("valid");
    // sum(h) merges the two histograms; histogram_count of the result is the
    // summed total count 3 + 9 = 12.
    let got = Evaluator::new()
        .instant(&src, "histogram_count(sum(h))", 0)
        .expect("evaluates");
    assert_eq!(floats(&got), vec![12.0]);
    let got_sum = Evaluator::new()
        .instant(&src, "histogram_sum(sum(h))", 0)
        .expect("evaluates");
    assert_eq!(floats(&got_sum), vec![12.0]);
}

#[test]
fn avg_aggregation_of_native_histograms() {
    let src = TestSource::new()
        .with_histogram_series(&[("__name__", "h"), ("i", "1")], &[(0, hist(&[2.0], 4.0))])
        .expect("valid")
        .with_histogram_series(&[("__name__", "h"), ("i", "2")], &[(0, hist(&[4.0], 8.0))])
        .expect("valid");
    let got = Evaluator::new()
        .instant(&src, "histogram_avg(avg(h))", 0)
        .expect("evaluates");
    // avg(h) has count (2+4)/2 = 3, sum (4+8)/2 = 6; histogram_avg = 6/3 = 2.
    assert_eq!(floats(&got), vec![2.0]);
}

#[test]
fn mixed_float_and_histogram_group_is_dropped_by_sum() {
    // One float series and one histogram series collapse into the same (empty)
    // group under `sum(...)`; the mixed group is omitted (Prometheus warns and
    // drops it). The result is an empty vector rather than a wrong sum.
    let src = TestSource::new()
        .with_series(&[("__name__", "m"), ("i", "1")], &[(0, 5.0)])
        .expect("valid")
        .with_histogram_series(&[("__name__", "m"), ("i", "2")], &[(0, hist(&[3.0], 3.0))])
        .expect("valid");
    let got = Evaluator::new()
        .instant(&src, "sum(m)", 0)
        .expect("evaluates");
    assert!(got.is_empty(), "mixed group must be dropped, got {got:?}");
}

#[test]
fn rate_over_a_native_histogram_compensates_a_counter_reset() {
    // counts 10 -> 2 (reset) -> 5 at 100s, 200s, 300s. Window at t=5m over
    // [5m] is (0, 300s]; all three samples fall inside. The reset (explicit
    // Yes hint on the middle sample) makes the compensated increase
    // (5 - 10) + 10 = 5. sampled_interval = 200s, average = 100s,
    // duration_to_start = 100s (< threshold 110s) so extrapolate = 200 + 100
    // = 300s, factor = 1.5. rate divides by 300s: count = 5 * 1.5 / 300.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(100), {
                    let mut h = hist(&[10.0], 20.0);
                    h.counter_reset_hint = ResetHint::No;
                    h
                }),
                (sec_ns(200), {
                    let mut h = hist(&[2.0], 4.0);
                    h.counter_reset_hint = ResetHint::Yes;
                    h
                }),
                (sec_ns(300), {
                    let mut h = hist(&[5.0], 10.0);
                    h.counter_reset_hint = ResetHint::No;
                    h
                }),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "histogram_count(rate(h[5m]))", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    assert!(
        (got[0].value - (5.0 * 1.5 / 300.0)).abs() < 1e-12,
        "got {}",
        got[0].value
    );
}

#[test]
fn mixed_float_and_histogram_group_warns_when_dropped_by_sum_and_avg() {
    // A float series and a histogram series collapse into one group under
    // sum()/avg(); the type-incompatible group is dropped WITH a warning
    // (Prometheus' MixedFloatsHistogramsAggWarning), never silently. Before the
    // #649 fix the group was dropped with no annotation at all, so this
    // assertion on a non-empty `warnings()` failed. The annotation is a
    // WARNING, not the float-only aggregators' "ignored histogram" info.
    for op in ["sum", "avg"] {
        let src = TestSource::new()
            .with_series(&[("__name__", "m"), ("i", "1")], &[(0, 5.0)])
            .expect("valid")
            .with_histogram_series(&[("__name__", "m"), ("i", "2")], &[(0, hist(&[3.0], 3.0))])
            .expect("valid");
        let (value, annos) = Evaluator::new()
            .eval_instant_annotated(&src, &format!("{op}(m)"), 0)
            .expect("evaluates");
        let Value::Vector(out) = value else {
            panic!("{op} is a vector");
        };
        assert!(
            out.is_empty(),
            "{op}: mixed group must be dropped, got {out:?}"
        );
        assert!(
            annos
                .warnings()
                .iter()
                .any(|w| w.contains("mix of histograms and floats")),
            "{op}: dropping a mixed group must warn, warnings={:?}",
            annos.warnings()
        );
        assert!(
            annos.infos().is_empty(),
            "{op}: the drop is a warning, not an info: {:?}",
            annos.infos()
        );
    }
}

#[test]
fn irate_over_a_native_histogram_yields_a_histogram_element() {
    // Two histogram samples 30s apart in the (0, 300s] window, counts 2 then 8,
    // no reset. irate divides the raw difference (count 6, sum 30) by the 30s
    // interval: count 0.2, sum 1.0. Before the #650 fix the histogram window
    // routed to Drop and the query returned empty.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hist(&[2.0], 10.0)),
                (sec_ns(300), hist(&[8.0], 40.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "irate(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    let h = got[0]
        .histogram
        .as_ref()
        .expect("irate over histograms yields a histogram element, not empty");
    assert!((h.count - 0.2).abs() < 1e-12, "count {}", h.count);
    assert!((h.sum - 1.0).abs() < 1e-12, "sum {}", h.sum);
}

#[test]
fn idelta_over_a_native_histogram_yields_a_histogram_element() {
    // idelta is the raw last-minus-previous difference with no per-second
    // division (and no reset detection): counts 8 then 2 gives count -6,
    // sum -30. Before the #650 fix this returned empty.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hist(&[8.0], 40.0)),
                (sec_ns(300), hist(&[2.0], 10.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "idelta(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    let h = got[0]
        .histogram
        .as_ref()
        .expect("idelta over histograms yields a histogram element, not empty");
    assert!((h.count - (-6.0)).abs() < 1e-12, "count {}", h.count);
    assert!((h.sum - (-30.0)).abs() < 1e-12, "sum {}", h.sum);
}

#[test]
fn resets_and_changes_over_a_native_histogram_are_floats() {
    // counts 2 -> 8 -> 5 across three in-window samples: resets counts the one
    // downward step (8->5) as a float 1; changes counts both differing adjacent
    // pairs as a float 2. Both are floats, never histogram elements. Before the
    // #650 fix each returned empty.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(60), hist(&[2.0], 10.0)),
                (sec_ns(180), hist(&[8.0], 40.0)),
                (sec_ns(300), hist(&[5.0], 25.0)),
            ],
        )
        .expect("valid series");
    let resets = Evaluator::new()
        .instant(&src, "resets(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(resets.len(), 1);
    assert!(resets[0].histogram.is_none(), "resets is a float");
    assert_eq!(resets[0].value, 1.0);

    let changes = Evaluator::new()
        .instant(&src, "changes(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(changes.len(), 1);
    assert!(changes[0].histogram.is_none(), "changes is a float");
    assert_eq!(changes[0].value, 2.0);
}

#[test]
fn deriv_over_a_pure_histogram_window_drops_with_no_annotation() {
    // #650's deriv framing corrected: Prometheus' funcDeriv takes its
    // `len(Floats) < 2` early return for a pure-histogram window, dropping with
    // NO annotation. This matches Ravel's existing behavior, so deriv needs no
    // code change. A single Ravel series is monotype (float OR histogram), so
    // deriv can never see a mixed float+histogram window here at all.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(180), hist(&[2.0], 10.0)),
                (sec_ns(300), hist(&[8.0], 40.0)),
            ],
        )
        .expect("valid series");
    let (value, annos) = Evaluator::new()
        .eval_instant_annotated(&src, "deriv(h[5m])", 5 * 60_000)
        .expect("evaluates");
    let Value::Vector(out) = value else {
        panic!("deriv is a vector");
    };
    assert!(
        out.is_empty(),
        "deriv drops a pure-histogram window: {out:?}"
    );
    assert!(
        annos.is_empty(),
        "deriv's histogram drop carries no annotation: {annos:?}"
    );
}

#[test]
fn idelta_aligns_schemas_before_subtracting_adjacent_samples() {
    // The two window samples carry DIFFERENT schemas: the earlier at scale 1
    // (buckets at indices 1,2 = [1,2], which both fold into scale-0 index 1 for
    // a rescaled total of 3), the later at scale 0 (index 1 = [10]). idelta must
    // down-convert both to the coarser scale 0 before subtracting, so the result
    // is the single bucket 10 - 3 = 7.
    //
    // The flipped assertion is `h.positive_buckets == [7.0]`: before the schema
    // alignment fix, `sub_assign` combined the two operands' raw index maps with
    // no rescale ({1:10} minus {1:1, 2:2}), producing the garbage two-bucket
    // result [9.0, -2.0] instead.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hist_scale(1, 1, &[1.0, 2.0], 3.0)),
                (sec_ns(300), hist_scale(0, 1, &[10.0], 20.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "idelta(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    let h = got[0]
        .histogram
        .as_ref()
        .expect("idelta over histograms yields a histogram element");
    assert_eq!(h.scale, 0, "aligned to the coarser schema");
    assert_eq!(
        h.positive_buckets,
        vec![7.0],
        "schema-aligned single bucket 10 - 3, not the pre-fix garbage [9, -2]"
    );
    assert_eq!(
        h.positive_spans,
        vec![Span {
            offset: 1,
            length: 1
        }]
    );
    assert_eq!(h.count, 7.0, "count 10 - 3");
    assert_eq!(h.sum, 17.0, "sum 20 - 3");
}

#[test]
fn irate_aligns_schemas_before_reset_detection_and_subtracting() {
    // Same mismatched-schema pair as the idelta test, 30s apart. After aligning
    // both to scale 0 the counts grow (3 -> 10) with no bucket shrink, so it is
    // NOT a reset: irate subtracts (single bucket 10 - 3 = 7) and divides by the
    // 30s interval, giving count 7/30.
    //
    // The flipped assertion is `h.count == 7/30`: before the fix, `detect_reset`
    // was handed operands of different scales, which it treats as a schema
    // change (a reset), so irate skipped the subtraction entirely and returned
    // the later histogram alone divided by 30s, i.e. count 10/30.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hist_scale(1, 1, &[1.0, 2.0], 3.0)),
                (sec_ns(300), hist_scale(0, 1, &[10.0], 20.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "irate(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    let h = got[0]
        .histogram
        .as_ref()
        .expect("irate over histograms yields a histogram element");
    assert_eq!(h.scale, 0, "aligned to the coarser schema");
    assert!(
        (h.count - 7.0 / 30.0).abs() < 1e-12,
        "count (10 - 3)/30, not the pre-fix reset-skipped 10/30: {}",
        h.count
    );
    assert!(
        (h.sum - 17.0 / 30.0).abs() < 1e-12,
        "sum (20 - 3)/30: {}",
        h.sum
    );
}

/// A one-bucket native histogram at scale 0 with the given counter-reset hint,
/// for the `irate`/`idelta` counter/gauge type-warning tests.
fn hinted(hint: ResetHint, count: f64, sum: f64) -> FloatHistogram {
    let mut h = hist(&[count], sum);
    h.counter_reset_hint = hint;
    h
}

#[test]
fn idelta_over_a_counter_histogram_warns_not_gauge() {
    // idelta is a gauge operation. Over a counter-hinted native histogram pair
    // Prometheus raises NativeHistogramNotGauge. Before the #650 warning fix the
    // histogram branch emitted no annotation, so this `warnings()` assertion
    // flipped (it was empty). The result element is still produced.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hinted(ResetHint::No, 2.0, 10.0)),
                (sec_ns(300), hinted(ResetHint::No, 8.0, 40.0)),
            ],
        )
        .expect("valid series");
    let (value, annos) = Evaluator::new()
        .eval_instant_annotated(&src, "idelta(h[5m])", 5 * 60_000)
        .expect("evaluates");
    let Value::Vector(out) = value else {
        panic!("idelta is a vector");
    };
    assert_eq!(out.len(), 1, "idelta still yields a histogram element");
    assert!(
        annos.warnings().iter().any(|w| w.contains("not a gauge")),
        "idelta over a counter histogram must warn it is not a gauge: {:?}",
        annos.warnings()
    );
}

#[test]
fn irate_over_a_gauge_histogram_warns_not_counter() {
    // irate is a counter operation. Over a gauge-hinted native histogram pair
    // Prometheus raises NativeHistogramNotCounter. A gauge hint suppresses reset
    // detection, so irate still subtracts and divides: the element is produced
    // and the warning fires. The flipped assertion is the non-empty
    // `warnings()`.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hinted(ResetHint::Gauge, 2.0, 10.0)),
                (sec_ns(300), hinted(ResetHint::Gauge, 8.0, 40.0)),
            ],
        )
        .expect("valid series");
    let (value, annos) = Evaluator::new()
        .eval_instant_annotated(&src, "irate(h[5m])", 5 * 60_000)
        .expect("evaluates");
    let Value::Vector(out) = value else {
        panic!("irate is a vector");
    };
    assert_eq!(out.len(), 1, "irate still yields a histogram element");
    assert!(
        annos.warnings().iter().any(|w| w.contains("not a counter")),
        "irate over a gauge histogram must warn it is not a counter: {:?}",
        annos.warnings()
    );
}

#[test]
fn irate_over_a_counter_histogram_and_idelta_over_a_gauge_do_not_warn() {
    // The type-matched directions must NOT warn: irate over a counter-hinted
    // pair, and idelta over a gauge-hinted pair. This guards against
    // over-warning (a warning on the correct usage would be a false positive).
    let counter = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hinted(ResetHint::No, 2.0, 10.0)),
                (sec_ns(300), hinted(ResetHint::No, 8.0, 40.0)),
            ],
        )
        .expect("valid series");
    let (_v, annos) = Evaluator::new()
        .eval_instant_annotated(&counter, "irate(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert!(
        annos.warnings().is_empty(),
        "irate over a counter histogram must not warn: {:?}",
        annos.warnings()
    );

    let gauge = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hinted(ResetHint::Gauge, 2.0, 10.0)),
                (sec_ns(300), hinted(ResetHint::Gauge, 8.0, 40.0)),
            ],
        )
        .expect("valid series");
    let (_v, annos) = Evaluator::new()
        .eval_instant_annotated(&gauge, "idelta(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert!(
        annos.warnings().is_empty(),
        "idelta over a gauge histogram must not warn: {:?}",
        annos.warnings()
    );
}

#[test]
fn histogram_fraction_native_over_a_selector() {
    let src = TestSource::new()
        .with_histogram_series(&[("__name__", "h")], &[(0, hist(&[2.0, 2.0], 0.0))])
        .expect("valid series");
    // Half the mass is at or below 2 (the median), so the fraction below 2 is
    // 0.5 and the full-range fraction is 1.
    let got = Evaluator::new()
        .instant(&src, "histogram_fraction(-Inf, 2, h)", 0)
        .expect("evaluates");
    assert_eq!(floats(&got), vec![0.5]);
}

/// A one-bucket custom-buckets (NHCB) native histogram, for the
/// exponential/custom-buckets mismatch tests. `scale: -53` is Prometheus'
/// sentinel for custom boundaries (see [`FloatHistogram::uses_custom_buckets`]).
fn custom_buckets_hist(count: f64, sum: f64) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: ResetHint::Unknown,
        scale: -53,
        zero_threshold: 0.0,
        zero_count: 0.0,
        count,
        sum,
        positive_spans: vec![Span {
            offset: 0,
            length: 1,
        }],
        negative_spans: Vec::new(),
        positive_buckets: vec![count],
        negative_buckets: Vec::new(),
        custom_values: vec![1.0, 2.0],
    }
}

/// The same NHCB shape with the boundary set spelled out, so a test can put
/// two custom-bucket samples with DIFFERENT bounds in one window.
fn custom_buckets_hist_bounds(count: f64, sum: f64, bounds: &[f64]) -> FloatHistogram {
    FloatHistogram {
        custom_values: bounds.to_vec(),
        ..custom_buckets_hist(count, sum)
    }
}

#[test]
fn idelta_over_custom_buckets_with_different_bounds_warns_and_drops() {
    // Both samples are custom-buckets, so the schema-type check passes and
    // nothing downstream rescales (the sentinel scale is equal on both
    // sides): before this fix idelta differenced the (1,2] bucket of one
    // boundary set against the (1,3] bucket of the other and answered a
    // histogram combining unrelated value ranges. The user-visible surface
    // must show the drop AND say why, which is what this asserts: an empty
    // vector plus the mismatched-custom-buckets warning. The flipped
    // assertions are `out.len() == 0` and the warning's presence (pre-fix the
    // vector held one element and no warning was raised).
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (
                    sec_ns(270),
                    custom_buckets_hist_bounds(3.0, 6.0, &[1.0, 2.0, 4.0]),
                ),
                (
                    sec_ns(300),
                    custom_buckets_hist_bounds(9.0, 24.0, &[1.0, 3.0, 5.0]),
                ),
            ],
        )
        .expect("valid series");
    let (value, annos) = Evaluator::new()
        .eval_instant_annotated(&src, "idelta(h[5m])", 5 * 60_000)
        .expect("evaluates");
    let Value::Vector(out) = value else {
        panic!("idelta is a vector");
    };
    assert_eq!(
        out.len(),
        0,
        "differing custom bounds have no defined difference, so idelta drops \
         rather than emitting a wrong value"
    );
    assert!(
        annos
            .warnings()
            .iter()
            .any(|w| w.contains("mismatched custom buckets")),
        "the drop must be visible to the caller: {:?}",
        annos.warnings()
    );
}

#[test]
fn irate_over_custom_buckets_with_different_bounds_warns_and_drops() {
    // Same window, through irate: the counts only grow and the hint is
    // Unknown, so this pair is not a counter reset and irate would otherwise
    // reach its own `sub_assign` (the second of the two subtraction sites).
    // Unlike the exponential/custom schema mismatch, which irate treats as a
    // silent reset, a boundary change drops and warns here too.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (
                    sec_ns(270),
                    custom_buckets_hist_bounds(3.0, 6.0, &[1.0, 2.0, 4.0]),
                ),
                (
                    sec_ns(300),
                    custom_buckets_hist_bounds(9.0, 24.0, &[1.0, 3.0, 5.0]),
                ),
            ],
        )
        .expect("valid series");
    let (value, annos) = Evaluator::new()
        .eval_instant_annotated(&src, "irate(h[5m])", 5 * 60_000)
        .expect("evaluates");
    let Value::Vector(out) = value else {
        panic!("irate is a vector");
    };
    assert_eq!(out.len(), 0, "irate drops the pair as well");
    assert!(
        annos
            .warnings()
            .iter()
            .any(|w| w.contains("mismatched custom buckets")),
        "irate must report the boundary mismatch too: {:?}",
        annos.warnings()
    );
}

#[test]
fn irate_treats_a_schema_increase_as_a_reset_even_without_bucket_shrink() {
    // prev at scale 0 (count 3), last at scale 2 (count 10): every aligned
    // bucket GROWS, so a structural bucket-shrink check alone would say "not a
    // reset" -- but Prometheus always treats a schema INCREASE as a reset
    // regardless of bucket population, since it cannot rule out a decrease
    // hidden at the newly-visible finer resolution. Oracle-verified (pinned
    // Prometheus 3.13.1): irate on this exact shape returns count 10/30, not
    // (10-3)/30. This is the direction the second #650 checkpoint review
    // found regressed by aligning-then-detect_reset (it made this case wrong
    // while fixing the schema-decrease case) and the schema-increase
    // direction had zero test coverage before this ticket. The flipped
    // assertion is `h.count == 10.0/30.0`: a bucket-shrink-only check (no
    // increase shortcut) would instead compute 7.0/30.0.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hist_scale(0, 0, &[3.0], 6.0)),
                (sec_ns(300), hist_scale(2, 0, &[10.0], 20.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "irate(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    let h = got[0]
        .histogram
        .as_ref()
        .expect("irate over histograms yields a histogram element");
    assert_eq!(h.scale, 2, "reset keeps the later histogram's own scale");
    assert!(
        (h.count - 10.0 / 30.0).abs() < 1e-12,
        "schema increase is always a reset: last.count/30, not (last-prev)/30: {}",
        h.count
    );
}

#[test]
fn irate_over_mismatched_exponential_and_custom_bucket_schemas_does_not_panic() {
    // prev is custom-buckets (NHCB), last is exponential-schema: copy_to_scale
    // cannot bridge the two (the custom-buckets sentinel scale is far outside
    // the exponential range), so before this fix `min_scale`/`copy_to_scale`
    // were computed unconditionally and this shift-overflowed in
    // FloatHistogram::copy_to_scale, panicking in a dev/ci build (the flipped
    // behavior: no panic, no subtraction, the later histogram alone divided
    // by the interval, no warning -- Prometheus treats this mismatch as a
    // reset for irate).
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), custom_buckets_hist(3.0, 6.0)),
                (sec_ns(300), hist_scale(0, 0, &[10.0], 20.0)),
            ],
        )
        .expect("valid series");
    let (value, annos) = Evaluator::new()
        .eval_instant_annotated(&src, "irate(h[5m])", 5 * 60_000)
        .expect("evaluates (must not panic)");
    let Value::Vector(out) = value else {
        panic!("irate is a vector");
    };
    assert_eq!(out.len(), 1, "mismatch is a reset, not a dropped element");
    let h = out[0].histogram.as_ref().expect("histogram element");
    assert!(
        (h.count - 10.0 / 30.0).abs() < 1e-12,
        "reset keeps the later histogram alone: {}",
        h.count
    );
    assert!(
        annos.warnings().is_empty(),
        "irate does not warn on this mismatch, it silently resets: {:?}",
        annos.warnings()
    );
}

#[test]
fn idelta_over_mismatched_exponential_and_custom_bucket_schemas_warns_and_drops() {
    // Same mismatched pair as the irate test. idelta has no reset escape, so
    // it cannot combine the two at all: Prometheus returns no value plus a
    // mixed-schemas warning (before this fix, min_scale/copy_to_scale were
    // computed unconditionally and this shift-overflowed and panicked instead
    // of returning empty).
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), custom_buckets_hist(3.0, 6.0)),
                (sec_ns(300), hist_scale(0, 0, &[10.0], 20.0)),
            ],
        )
        .expect("valid series");
    let (value, annos) = Evaluator::new()
        .eval_instant_annotated(&src, "idelta(h[5m])", 5 * 60_000)
        .expect("evaluates (must not panic)");
    let Value::Vector(out) = value else {
        panic!("idelta is a vector");
    };
    assert_eq!(
        out.len(),
        0,
        "idelta cannot combine mismatched schemas, so it drops rather than \
         emitting a wrong value"
    );
    assert!(
        annos
            .warnings()
            .iter()
            .any(|w| w.contains("mix of histograms with exponential and custom buckets")),
        "idelta over mismatched schemas must warn: {:?}",
        annos.warnings()
    );
}

#[test]
fn resets_counts_a_schema_increase_but_not_a_schema_decrease() {
    // `resets` is `FloatHistogram::detect_reset` reduced to a float, so it
    // reads the schema direction straight out (#679). The increase pair
    // (scale 0 -> 2) is a reset even though its buckets grew; the decrease
    // pair (scale 1 -> 0) is not, because prev's two scale-1 buckets merge to
    // 3 at scale 0 and 10 >= 3.
    //
    // The flipped assertion is the decrease case's `vec![0.0]`: with
    // `detect_reset`'s old symmetric `self.scale != prev.scale` schema term,
    // any schema change counted, so both windows answered 1.
    let increase = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hist_scale(0, 1, &[3.0], 6.0)),
                (sec_ns(300), hist_scale(2, 1, &[10.0], 20.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&increase, "resets(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(floats(&got), vec![1.0], "a schema increase is a reset");

    let decrease = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hist_scale(1, 1, &[1.0, 2.0], 3.0)),
                (sec_ns(300), hist_scale(0, 1, &[10.0], 20.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&decrease, "resets(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(
        floats(&got),
        vec![0.0],
        "a schema decrease whose aligned buckets grew is not a reset"
    );
}

#[test]
fn sum_aligns_exponential_scales_32_apart() {
    // At scale 20, indices -1 and 0 end at or below 1.0 and indices 1 and 2
    // start at or above it. At scale -12 bucket 0 ends at 1.0 and bucket 1
    // starts there, so the fine counts land as 1+2 and 3+4.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h"), ("i", "fine")],
            &[(sec_ns(300), hist_scale(20, -1, &[1.0, 2.0, 3.0, 4.0], 10.0))],
        )
        .expect("valid series")
        .with_histogram_series(
            &[("__name__", "h"), ("i", "coarse")],
            &[(sec_ns(300), hist_scale(-12, 0, &[10.0, 20.0], 30.0))],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "sum(h)", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    let h = got[0].histogram.as_ref().expect("histogram element");
    assert_eq!(h.scale, -12);
    assert_eq!(
        h.positive_spans,
        vec![Span {
            offset: 0,
            length: 2
        }]
    );
    assert_eq!(h.positive_buckets, vec![13.0, 27.0]);
}

#[test]
fn rate_subtracts_across_a_schema_decrease_end_to_end() {
    // The same decrease pair through `rate`, which reaches `detect_reset` via
    // `histogram_rate`'s compensation loop rather than `irate`'s pairwise
    // check. The window reduction is 10 - 3 = 7 with sum 20 - 3 = 17; `rate`
    // then scales both by one extrapolation factor, so this pins their ratio
    // rather than a hand-computed absolute: sum/count must be (20 - 3)/(10 -
    // 3), the ratio the raw difference has and the compensated result (20/10)
    // does not.
    //
    // The flipped assertion is `sum / count == 17/7`: before the fix the pair
    // read as a reset, the loop added prev back, and the ratio was 20/10.
    let src = TestSource::new()
        .with_histogram_series(
            &[("__name__", "h")],
            &[
                (sec_ns(270), hist_scale(1, 1, &[1.0, 2.0], 3.0)),
                (sec_ns(300), hist_scale(0, 1, &[10.0], 20.0)),
            ],
        )
        .expect("valid series");
    let got = Evaluator::new()
        .instant(&src, "rate(h[5m])", 5 * 60_000)
        .expect("evaluates");
    assert_eq!(got.len(), 1);
    let h = got[0]
        .histogram
        .as_ref()
        .expect("rate over histograms yields a histogram element");
    assert_eq!(h.scale, 0, "reduced at the coarser of the two scales");
    assert_eq!(
        h.positive_buckets.len(),
        1,
        "the aligned single bucket, not a two-bucket unaligned merge"
    );
    let ratio = h.sum / h.count;
    assert!(
        (ratio - 17.0 / 7.0).abs() < 1e-12,
        "sum/count must be (20-3)/(10-3), not the reset-compensated 20/10: {ratio}"
    );
}
