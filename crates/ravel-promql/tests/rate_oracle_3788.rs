//! Compares Ravel's `rate` and `sum`, through the public evaluator, with a
//! port of Prometheus v3.13.1's `extrapolatedRate` and compensated sum over the
//! MetricsBench counter family. The expected figures were posted on #3788
//! before this file existed; those marked model, in an assertion message or a
//! comment, come from the offline model's output files instead. The figures
//! follow the "After A and B" column of the #3788 registration: Ravel's
//! `rate` equals the port in every window compared, and both sums equal the
//! port's. `rate_family_matches_the_oracle_port_bit_for_bit` compares `rate`,
//! `increase` and `delta` with the port over generated series and
//! whole-second ranges, and
//! `rate_family_matches_the_oracle_port_over_millisecond_ranges` does the same
//! over ranges of any whole number of milliseconds up to an hour.
//!
//! The port is tied to 81 answers the v3.13.1 oracle recorded: 25 in the
//! default tests and 56 only in `cardinality_replay_meets_the_registered_figures`.
//! That replay is ignored, and no CI job runs it. Run it in release mode with
//! `cargo test --locked -p ravel-promql --release --test rate_oracle_3788 --
//! --ignored --exact cardinality_replay_meets_the_registered_figures`. On a
//! 16-core amd64 host it ran in 12 s, after a 33 s cold build. Its sums are
//! not Ravel's `sum`: they fold Ravel's per-series `rate` values with
//! `ZeroFold`, which `ci_profile_matches_the_port` shows equal to Ravel's
//! `sum` in bits on the ci profile.
#![allow(clippy::expect_used)]

use proptest::prelude::*;
use proptest::test_runner::TestCaseError;
use ravel_promql::{Evaluator, RangeMatrix, testsource::TestSource};

/// `seed` in benchmarks/metrics/workload.json.
const SEED: u64 = 927_000_933;
/// `metricsbench_requests_total` is `families[1]` in workload.json.
const FAMILY: u64 = 1;
const TAG_VALUE: u64 = 0x01;
const TAG_MISSING: u64 = 0x11;
const TAG_RESET: u64 = 0x13;
const TAG_OUT_OF_ORDER: u64 = 0x14;
/// workload.json `anomalies`; stale markers apply to gauges only.
const MISSING_ONE_IN: u64 = 500;
const OUT_OF_ORDER_ONE_IN: u64 = 800;
const RESET_ONE_IN: u64 = 1200;
const INTERVAL_MS: i64 = 15_000;
const RANGE_MS: i64 = 300_000;
const RANGE_SECS: f64 = 300.0;
/// The R6 cardinality run's anchor.
const ANCHOR_MS: i64 = 1_793_595_495_000;
const METRIC: &str = "metricsbench_requests_total";
const JOB: [&str; 4] = [
    "metricsbench-api",
    "metricsbench-web",
    "metricsbench-worker",
    "metricsbench-db",
];
const METHOD: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
const STATUS: [&str; 4] = ["200", "204", "404", "500"];

/// Query texts, verbatim from benchmarks/metrics/metrics.corpus.json
/// (version 4): mb_single_counter_rate, mb_selective_job_rate_sum,
/// mb_fanout_total_rate, and the fan-out entry's inner expression.
const SINGLE: &str = r#"rate(metricsbench_requests_total{job="metricsbench-api",method="GET",status="200",instance="metricsbench-instance-0"}[5m])"#;
const JOB_SUM: &str =
    r#"sum by (job) (rate(metricsbench_requests_total{job="metricsbench-api"}[5m]))"#;
const FANOUT: &str = "sum(rate(metricsbench_requests_total[5m]))";
const PER_SERIES: &str = "rate(metricsbench_requests_total[5m])";

/// A generated profile: `series` counter series of `steps` scrapes, and the
/// range query's points at steps `first_point_step` to `steps - 1`.
struct Profile {
    series: u64,
    steps: u64,
    first_point_step: u64,
}

/// 1,000,000 series at 300 per mille; the grid runs 1800 s back from step 359.
const CARDINALITY: Profile = Profile {
    series: 300_000,
    steps: 360,
    first_point_step: 239,
};

/// 1,000 series at 300 per mille; the grid runs 1485 s back from step 119.
const CI: Profile = Profile {
    series: 300,
    steps: 120,
    first_point_step: 20,
};

impl Profile {
    fn points(&self) -> usize {
        (self.steps - self.first_point_step) as usize
    }

    fn point_step(&self, point: usize) -> u64 {
        self.first_point_step + point as u64
    }
}

/// The evaluation instant of step `step`, on both profiles: values depend
/// only on time differences.
fn eval_ms(step: u64) -> i64 {
    ANCHOR_MS + step as i64 * INTERVAL_MS
}

// Port of the MetricsBench counter generator, crates/ravel-bench/src/
// metrics_gen.rs: splitmix64, mix, fires, generate_step, labels_for and the
// Counter arm of emit_instance.

fn splitmix64(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn mix(coords: [u64; 4]) -> u64 {
    let mut h = splitmix64(SEED);
    for c in coords {
        h = splitmix64(h ^ splitmix64(c));
    }
    h
}

fn fires(one_in: u64, tag: u64, g: u64, step: u64) -> bool {
    mix([tag, FAMILY, g, step]).is_multiple_of(one_in)
}

/// Series `g`'s samples over `steps` scrapes as `(ts_ms, value)`, sorted by
/// timestamp.
fn counter_series(g: u64, steps: u64) -> Vec<(i64, f64)> {
    let mut total: u64 = 0;
    let mut samples = Vec::with_capacity(steps as usize);
    for step in 0..steps {
        if fires(MISSING_ONE_IN, TAG_MISSING, g, step) {
            continue;
        }
        let mut ts = eval_ms(step);
        if step >= 2 && fires(OUT_OF_ORDER_ONE_IN, TAG_OUT_OF_ORDER, g, step) {
            ts -= 22_500;
        }
        if fires(RESET_ONE_IN, TAG_RESET, g, step) {
            total = 0;
        }
        total += mix([TAG_VALUE, FAMILY, g, step]) % 16;
        samples.push((ts, total as f64));
    }
    samples.sort_by_key(|&(ts, _)| ts);
    samples
}

fn series_labels(g: u64) -> Vec<(&'static str, String)> {
    vec![
        ("__name__", METRIC.to_string()),
        ("job", JOB[(g % 4) as usize].to_string()),
        ("method", METHOD[((g / 4) % 4) as usize].to_string()),
        ("status", STATUS[((g / 16) % 4) as usize].to_string()),
        ("instance", format!("metricsbench-instance-{}", g / 64)),
    ]
}

/// The inverse of [`series_labels`] for result series `i` of `m`, read from
/// its instance, job, method and status labels.
fn series_index(m: &RangeMatrix, i: usize) -> u64 {
    let labels = &m[i].0;
    let get = |name: &str| labels.get(name).expect("result series carries the label");
    let position = |values: &[&str; 4], value: &str| {
        values
            .iter()
            .position(|v| *v == value)
            .expect("a generated label value") as u64
    };
    let instance: u64 = get("instance")
        .strip_prefix("metricsbench-instance-")
        .expect("instance prefix")
        .parse()
        .expect("decimal instance ordinal");
    instance * 64
        + position(&STATUS, get("status")) * 16
        + position(&METHOD, get("method")) * 4
        + position(&JOB, get("job"))
}

/// The label values `sum` orders its input by once `rate` has dropped
/// `__name__`: label pairs in name order (instance, job, method, status),
/// each compared as text.
fn label_key(g: u64) -> Vec<String> {
    let mut labels = series_labels(g);
    labels.retain(|(name, _)| *name != "__name__");
    labels.sort();
    labels.into_iter().map(|(_, value)| value).collect()
}

/// Series `0..series` in the order aggregate.rs sorts sum's input in.
fn label_order(series: u64) -> Vec<u64> {
    let mut order: Vec<u64> = (0..series).collect();
    order.sort_by_cached_key(|&g| label_key(g));
    order
}

fn source_for(gs: &[u64], steps: u64) -> TestSource {
    let mut source = TestSource::new();
    for &g in gs {
        let labels = series_labels(g);
        let label_refs: Vec<(&str, &str)> = labels
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let samples: Vec<(i64, f64)> = counter_series(g, steps)
            .into_iter()
            .map(|(ts_ms, value)| (ts_ms * 1_000_000, value))
            .collect();
        source = source
            .with_series(&label_refs, &samples)
            .expect("valid series");
    }
    source
}

// Reference port of Prometheus v3.13.1: promql/functions.go, extrapolatedRate
// (float branch; the start-timestamp and histogram arms left out), and
// util/kahansum/kahansum.go, Inc.

/// The samples with `eval_ms - RANGE_MS < t <= eval_ms`: promql/engine.go
/// matrixIterSlice keeps `t > mint`.
fn in_window(samples: &[(i64, f64)], eval_ms: i64) -> &[(i64, f64)] {
    in_window_for(samples, eval_ms, RANGE_MS)
}

/// The samples with `eval_ms - range_ms < t <= eval_ms`.
fn in_window_for(samples: &[(i64, f64)], eval_ms: i64, range_ms: i64) -> &[(i64, f64)] {
    let lo = samples.partition_point(|&(t, _)| t <= eval_ms - range_ms);
    let hi = samples.partition_point(|&(t, _)| t <= eval_ms);
    &samples[lo..hi]
}

fn prom_extrapolated_rate(
    w: &[(i64, f64)],
    range_start_ms: i64,
    range_end_ms: i64,
    range_secs: f64,
    is_counter: bool,
    is_rate: bool,
) -> Option<f64> {
    let n = w.len();
    if n < 2 {
        return None;
    }
    let (t_first, f_first) = w[0];
    let (t_last, f_last) = w[n - 1];
    let mut result = f_last - f_first;
    if is_counter {
        let mut prev = f_first;
        for &(_, f) in &w[1..] {
            if f < prev {
                result += prev;
            }
            prev = f;
        }
    }
    let mut duration_to_start = (t_first - range_start_ms) as f64 / 1000.0;
    let mut duration_to_end = (range_end_ms - t_last) as f64 / 1000.0;
    let sampled = (t_last - t_first) as f64 / 1000.0;
    let avg = sampled / (n - 1) as f64;
    let threshold = avg * 1.1;
    if duration_to_start >= threshold {
        duration_to_start = avg / 2.0;
    }
    if is_counter {
        let mut zero = duration_to_start;
        if result > 0.0 && f_first >= 0.0 {
            zero = sampled * (f_first / result);
        }
        if zero < duration_to_start {
            duration_to_start = zero;
        }
    }
    if duration_to_end >= threshold {
        duration_to_end = avg / 2.0;
    }
    let mut factor = (sampled + duration_to_start + duration_to_end) / sampled;
    if is_rate {
        factor /= range_secs;
    }
    Some(result * factor)
}

fn kahansum_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;
    let c = if t.is_infinite() {
        0.0
    } else if sum.abs() >= inc.abs() {
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };
    (t, c)
}

/// The oracle's `sum` (promql/engine.go aggregation): the first member sets
/// the sum, each later one goes through [`kahansum_inc`].
#[derive(Default, Clone, Copy)]
struct PromSum {
    sum: f64,
    c: f64,
    seen: bool,
}

impl PromSum {
    fn add(&mut self, v: f64) {
        if self.seen {
            (self.sum, self.c) = kahansum_inc(v, self.sum, self.c);
        } else {
            self.sum = v;
            self.c = 0.0;
            self.seen = true;
        }
    }

    fn value(&self) -> f64 {
        if self.sum.is_infinite() {
            self.sum
        } else {
            self.sum + self.c
        }
    }
}

/// The fold the cardinality replay applies to Ravel's per-series values in
/// place of Ravel's `sum`, starting at a zero sum and compensation;
/// `ci_profile_matches_the_port` shows the two equal in bits.
#[derive(Default, Clone, Copy)]
struct ZeroFold {
    sum: f64,
    c: f64,
}

impl ZeroFold {
    fn add(&mut self, v: f64) {
        (self.sum, self.c) = kahansum_inc(v, self.sum, self.c);
    }

    fn value(&self) -> f64 {
        self.sum + self.c
    }
}

// ulp_distance and distance_key are copied from
// crates/ravel-promql-difftest/src/comparator.rs, the measure behind the
// benchmark's ulp_gaps (crates/ravel-bench/src/metrics_query.rs, UlpGap).
// ravel-promql cannot depend on that crate: it depends on ravel-query, which
// depends on ravel-promql.

fn ulp_distance(a: f64, b: f64) -> Option<u64> {
    if a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan()) {
        return Some(0);
    }
    if !a.is_finite() || !b.is_finite() {
        return None;
    }
    Some(distance_key(a).abs_diff(distance_key(b)))
}

fn distance_key(x: f64) -> u64 {
    let magnitude = x.to_bits() & !(1u64 << 63);
    if x.is_sign_negative() {
        (1u64 << 63) - magnitude
    } else {
        (1u64 << 63) + magnitude
    }
}

fn d(port: f64, ravel: f64) -> u64 {
    ulp_distance(port, ravel).expect("finite values")
}

fn ravel_higher(port: f64, ravel: f64) -> bool {
    distance_key(ravel) > distance_key(port)
}

/// The port's rate at series `samples`' window ending at `step`.
fn port_rate(samples: &[(i64, f64)], step: u64) -> f64 {
    let e = eval_ms(step);
    prom_extrapolated_rate(
        in_window(samples, e),
        e - RANGE_MS,
        e,
        RANGE_SECS,
        true,
        true,
    )
    .expect("two or more samples in the window")
}

fn port_values(samples: &[(i64, f64)], p: &Profile) -> Vec<f64> {
    (0..p.points())
        .map(|point| port_rate(samples, p.point_step(point)))
        .collect()
}

fn ravel_range(source: &TestSource, query: &str, p: &Profile) -> RangeMatrix {
    Evaluator::new()
        .range(
            source,
            query,
            eval_ms(p.first_point_step),
            eval_ms(p.steps - 1),
            INTERVAL_MS,
        )
        .expect("evaluates")
}

/// Result series `i`'s values, one per point, after asserting each sample
/// sits on the profile's grid at its own point.
fn grid_values(m: &RangeMatrix, i: usize, p: &Profile) -> Vec<f64> {
    let samples = &m[i].1;
    assert_eq!(samples.len(), p.points(), "result series {i} point count");
    samples
        .iter()
        .enumerate()
        .map(|(point, s)| {
            assert_eq!(s.ts_ns % 1_000_000, 0, "whole milliseconds");
            let offset_ms = s.ts_ns / 1_000_000 - ANCHOR_MS;
            assert_eq!(offset_ms % INTERVAL_MS, 0, "on the scrape grid");
            let at = offset_ms / INTERVAL_MS - p.first_point_step as i64;
            assert_eq!(at, point as i64, "result series {i} sample {point}");
            s.value
        })
        .collect()
}

// Recorded by the Prometheus v3.13.1 oracle in the R6 benchmark release
// (metricsbench-r6-20261105, out-cardinality/query.log, anchor 1793595495000
// ms), which is not in the repository. Point i is step 239 + i.

#[rustfmt::skip]
const ORACLE_SINGLE: &[u64] = &[
    0x3fe14a8dec3d14a8, 0x3fe02b1da46102b1, 0x3fe08158ed230815, 0x3fdefd4e25b9efd4, 0x3fdc4b73dfa9c4b6, 0x3fdd31674c59d316, 0x3fdddddddddddddd,
    0x3fdc4b73dfa9c4b6, 0x3fdcbe6d9601cbe6, 0x3fdb2c0397cdb2bf, 0x3fd87a2951bd87a2, 0x3fdaf286bca1af28, 0x3fda7f8d0649a7f8, 0x3fd8ed2308158ed1,
    0x3fdb658072f9b657, 0x3fd8b3a62ce98b3a, 0x3fd840ac7691840a, 0x3fdab909e175ab90, 0x3fdd6ae42785d6ad, 0x3fdc84f0bad5c84e, 0x3fdec3d14a8dec3c,
    0x3fdddddddddddddd, 0x3fdec3d14a8dec3c, 0x3fde175ab909e175, 0x3fdcf7ea712dcf7e,
];

#[rustfmt::skip]
const ORACLE_JOB_SUM: &[u64] = &[
    0x40e6c8e0dbe05e1f, 0x40e6d558a8adfa18, 0x40e6cabcfe6fd2b2, 0x40e6da0461dc8d7b, 0x40e6e671bf2a8498, 0x40e6e5c3c198aed7, 0x40e6eecf5e98132d,
    0x40e7050289645562, 0x40e7181b1934d841, 0x40e7241b8a420c0f, 0x40e72949ae01b468, 0x40e7357cfce996db, 0x40e748f9a0f89090, 0x40e764b6b873d373,
    0x40e76fee96bcffa2, 0x40e77dceaea077ca, 0x40e77f194e511a8a, 0x40e78a54e4b966b1, 0x40e7866fdcfb2d0f, 0x40e78d13d650c1c9, 0x40e786a0302e4e88,
    0x40e78cd06db6f1c1, 0x40e7a883d47a73a9, 0x40e7a80eb01c39ca, 0x40e79d1064ba5b54, 0x40e7ad1b24ad82b1, 0x40e7a8cf811440fa, 0x40e79c67290e7340,
];

#[rustfmt::skip]
const ORACLE_FANOUT: &[u64] = &[
    0x4106e81a70b22d6b, 0x4106eb673e2159a0, 0x4106e978fe2cbabb, 0x4106ed1e5ad975c6, 0x4106f7509c73f94a, 0x4106fb4ddd76a267, 0x41070498f905f530,
    0x41070b83823c5584, 0x410715c7d139faaa, 0x41071ad1002eb37c, 0x41072160636c4056, 0x410723751129fc78, 0x41072715972cde6c, 0x41073706afc396c6,
    0x41074602aa82bcd4, 0x41075420063c0e25, 0x41075a549c2023ff, 0x41076043c4540023, 0x410766996f68fcab, 0x41076fbae84dd15b, 0x410772aace1f3c4e,
    0x4107785f7a16f24c, 0x410787c00c174e60, 0x41078725f89896fc, 0x410784be3da12831, 0x410791229f3bfbc2, 0x410798568e70eb46, 0x410797c57aaa85a0,
];

// From the offline model of #3788, cardinality profile: the windows where
// Ravel's rate on main was more than 64 ULP above the port. Series, step,
// samples in the window, first value in the window, the port's bits. In each,
// the window's first sample is 30 s after the window start.
#[rustfmt::skip]
const CLAMP_WINDOWS: &[(u64, u64, usize, u64, u64)] = &[
    (13809, 309, 19, 6, 0x3fdc10aff9ee8dd7),
    (17820, 349, 19, 7, 0x3fd96f1f7a80308b),
    (19543, 332, 19, 7, 0x3fe1fab0bc1cd2de),
    (43359, 293, 19, 6, 0x3fd88e99fab0bc1c),
    (46199, 243, 19, 6, 0x3fdd2956d9b1df61),
    (46308, 266, 19, 6, 0x3fd81e573ac901e5),
    (49069, 272, 19, 7, 0x3fe16e5d4c3b2a19),
    (50351, 253, 19, 5, 0x3fdabfe7ba375f31),
    (54771, 318, 19, 5, 0x3fdba06d3a06d3a0),
    (58682, 282, 19, 6, 0x3fdc10aff9ee8dd7),
    (73489, 354, 19, 10, 0x3fe4641fdb97530e),
    (76627, 310, 18, 9, 0x3fe0e8e8e8e8e8e8),
    (84012, 264, 19, 9, 0x3fe313579be02468),
    (88618, 272, 18, 7, 0x3fdef6f6f6f6f6f6),
    (89319, 258, 19, 7, 0x3fdb684bda12f684),
    (92432, 269, 19, 6, 0x3fdd999999999999),
    (94298, 332, 19, 9, 0x3fe0c5f92c5f92c5),
    (98979, 289, 19, 8, 0x3fe39fab0bc1cd2d),
    (115162, 289, 19, 3, 0x3fd5ed097b425ed0),
    (118643, 316, 19, 4, 0x3fddd1baf98d76b4),
    (118921, 253, 19, 3, 0x3fd34b78fbd40184),
    (138686, 251, 19, 5, 0x3fd775f31aed6a92),
    (142168, 284, 19, 8, 0x3fe08dd7cc6bb5aa),
    (151956, 301, 19, 4, 0x3fd65d4c3b2a1907),
    (168378, 260, 19, 10, 0x3fe6091a2b3c4d5e),
    (189461, 245, 19, 4, 0x3fd7e635dad524c9),
    (191260, 311, 19, 5, 0x3fe232d21c10aff9),
    (200719, 296, 19, 5, 0x3fd9df623a67eac2),
    (203240, 347, 19, 10, 0x3fe232d21c10aff9),
    (205251, 357, 19, 6, 0x3fdeb240795ceb23),
    (217230, 333, 19, 5, 0x3fdcb91419ca252a),
    (224175, 356, 19, 8, 0x3fdf5aa499388276),
    (227191, 242, 19, 6, 0x3fda17839a5bc7de),
    (239780, 343, 19, 7, 0x3fde7a1f19690e07),
    (243935, 269, 19, 10, 0x3fe26af37c048d15),
    (244772, 269, 19, 6, 0x3fe0a9e87c65a438),
    (258437, 305, 19, 5, 0x3fe1c28f5c28f5c2),
    (263096, 253, 19, 7, 0x3fe0e209dc598153),
    (271733, 252, 19, 5, 0x3fe313579be02468),
    (276855, 325, 19, 7, 0x3fe01d950c83fb72),
    (280394, 350, 19, 6, 0x3fe0a9e87c65a438),
    (287074, 354, 19, 5, 0x3fdf22833944a55b),
];

/// One CLAMP_WINDOWS row against the port and Ravel's value at its window.
fn check_clamp_row(row: &(u64, u64, usize, u64, u64), samples: &[(i64, f64)], ravel: f64) {
    let &(g, step, count, first_value, port_bits) = row;
    let e = eval_ms(step);
    let w = in_window(samples, e);
    assert_eq!(w.len(), count, "series {g} step {step}: samples in window");
    assert_eq!(
        w[0].1.to_bits(),
        (first_value as f64).to_bits(),
        "series {g} step {step}: first value"
    );
    assert_eq!(
        w[0].0 - (e - RANGE_MS),
        30_000,
        "series {g} step {step}: first sample offset"
    );
    let port = port_rate(samples, step);
    assert_eq!(
        port.to_bits(),
        port_bits,
        "series {g} step {step}: port bits {:#018x}",
        port.to_bits()
    );
    assert_eq!(
        ravel.to_bits(),
        port_bits,
        "series {g} step {step}: d {}, Ravel bits {:#018x}",
        d(port, ravel),
        ravel.to_bits()
    );
}

#[test]
fn oracle_port_matches_the_recorded_single_series_points() {
    assert_eq!(ORACLE_SINGLE.len(), 25);
    assert_eq!(ORACLE_JOB_SUM.len(), 28);
    assert_eq!(ORACLE_FANOUT.len(), 28);
    assert_eq!(
        ORACLE_SINGLE.len() + ORACLE_JOB_SUM.len() + ORACLE_FANOUT.len(),
        81
    );
    assert_eq!(eval_ms(CARDINALITY.first_point_step), 1_793_599_080_000);

    let samples = counter_series(0, CARDINALITY.steps);
    for (point, want) in ORACLE_SINGLE.iter().enumerate() {
        let got = port_rate(&samples, CARDINALITY.point_step(point));
        assert_eq!(
            got.to_bits(),
            *want,
            "point {point}: port {:#018x}",
            got.to_bits()
        );
    }
}

#[test]
fn single_series_matches_the_recorded_oracle_points() {
    let p = &CARDINALITY;
    let gs: Vec<u64> = (0..64).collect();
    let m = ravel_range(&source_for(&gs, p.steps), SINGLE, p);
    assert_eq!(m.len(), 1);
    assert_eq!(series_index(&m, 0), 0);
    let ravel = grid_values(&m, 0, p);
    let port = port_values(&counter_series(0, p.steps), p);
    assert_eq!(ravel.len(), 121, "points");

    let gaps: Vec<u64> = port.iter().zip(&ravel).map(|(&a, &b)| d(a, b)).collect();
    assert_eq!(
        gaps.iter().filter(|&&x| x != 0).count(),
        0,
        "points that differ from the port"
    );

    // Ravel's own values against the v3.13.1 oracle's recorded answers.
    for (point, want) in ORACLE_SINGLE.iter().enumerate() {
        assert_eq!(
            ravel[point].to_bits(),
            *want,
            "point {point}: Ravel {:#018x}",
            ravel[point].to_bits()
        );
    }
    assert_eq!(p.point_step(61), 300);
    assert_eq!(
        ravel[61].to_bits(),
        0x3fde8a546f61e8a4,
        "Ravel at step 300 (model)"
    );
}

/// Per result series: its index, its generated samples, Ravel's values.
type SeriesRun = (u64, Vec<(i64, f64)>, Vec<f64>);

/// Ravel's range answer to `query` over the CLAMP_WINDOWS series on the
/// cardinality grid, one run per series in series order.
fn clamp_series_runs(query: &str) -> Vec<SeriesRun> {
    let p = &CARDINALITY;
    let gs: Vec<u64> = CLAMP_WINDOWS.iter().map(|row| row.0).collect();
    let m = ravel_range(&source_for(&gs, p.steps), query, p);
    assert_eq!(m.len(), 42);

    let mut by_series: Vec<SeriesRun> = (0..m.len())
        .map(|i| {
            let g = series_index(&m, i);
            (g, counter_series(g, p.steps), grid_values(&m, i, p))
        })
        .collect();
    by_series.sort_by_key(|(g, _, _)| *g);
    let found: Vec<u64> = by_series.iter().map(|(g, _, _)| *g).collect();
    let mut want = gs;
    want.sort_unstable();
    assert_eq!(found, want, "one result series per row");
    by_series
}

#[test]
fn rate_over_the_clamp_windows_matches_the_port() {
    let p = &CARDINALITY;
    let by_series = clamp_series_runs(PER_SERIES);

    let mut row_gaps = [0usize; 3];
    for row in CLAMP_WINDOWS {
        let (_, samples, ravel) = by_series
            .iter()
            .find(|(g, _, _)| *g == row.0)
            .expect("row series in the result");
        let point = (row.1 - p.first_point_step) as usize;
        check_clamp_row(row, samples, ravel[point]);
        let gap = d(port_rate(samples, row.1), ravel[point]) as usize;
        row_gaps[gap] += 1;
    }
    // The "After A and B" column of #3788: every row equals the port.
    assert_eq!(row_gaps, [42, 0, 0], "rows at d 0, 1, 2 (registered)");

    let mut windows = 0;
    let mut above_64: Vec<(u64, u64)> = Vec::new();
    for (g, samples, ravel) in &by_series {
        for (point, &ravel_value) in ravel.iter().enumerate() {
            let step = p.point_step(point);
            let gap = d(port_rate(samples, step), ravel_value);
            windows += 1;
            if gap > 64 {
                above_64.push((*g, step));
            } else {
                assert_eq!(gap, 0, "series {g} step {step}: d {gap}");
            }
        }
    }
    assert_eq!(windows, 5_082);
    assert_eq!(above_64, Vec::new(), "windows with d above 64");
}

#[test]
fn increase_over_the_clamp_windows_matches_the_oracle_port() {
    let p = &CARDINALITY;
    let by_series = clamp_series_runs("increase(metricsbench_requests_total[5m])");

    let mut windows = 0;
    // Series, step, the port's value, Ravel's value, Ravel higher.
    let mut differ: Vec<(u64, u64, f64, f64, bool)> = Vec::new();
    for (g, samples, ravel) in &by_series {
        for (point, &ravel_value) in ravel.iter().enumerate() {
            let step = p.point_step(point);
            let e = eval_ms(step);
            let port = prom_extrapolated_rate(
                in_window(samples, e),
                e - RANGE_MS,
                e,
                RANGE_SECS,
                true,
                false,
            )
            .expect("two or more samples in the window");
            windows += 1;
            if port.to_bits() != ravel_value.to_bits() {
                differ.push((*g, step, port, ravel_value, ravel_higher(port, ravel_value)));
            }
        }
    }
    assert_eq!(windows, 5_082, "windows compared");
    let mut differ_at: Vec<(u64, u64)> = differ.iter().map(|x| (x.0, x.1)).collect();
    differ_at.sort_unstable();
    let mut rows: Vec<(u64, u64)> = CLAMP_WINDOWS.iter().map(|r| (r.0, r.1)).collect();
    rows.sort_unstable();
    assert_eq!(
        differ.len(),
        0,
        "windows where increase differs from the port: {} (the CLAMP_WINDOWS rows exactly: {}); first: {:?}",
        differ.len(),
        differ_at == rows,
        differ
            .first()
            .map(|&(g, step, port, ravel, higher)| format!(
                "series {g} step {step}: port {port} ({:#018x}), Ravel {ravel} ({:#018x}), Ravel higher {higher}; Ravel higher in {} of them",
                port.to_bits(),
                ravel.to_bits(),
                differ.iter().filter(|x| x.4).count()
            ))
    );
}

/// The property test's evaluation instant before its offset.
const PROPERTY_BASE_MS: i64 = 1_700_000_000_000;

/// One generated series for the property tests: range in milliseconds,
/// instant, timestamps and the counter and gauge values drawn for them.
#[derive(Debug, Clone)]
struct RateCase {
    range_ms: i64,
    eval_ms: i64,
    timestamps: Vec<i64>,
    counter: Vec<f64>,
    gauge: Vec<f64>,
}

/// A counter step: an increment, or a reset to a small value.
#[derive(Debug, Clone, Copy)]
enum CounterStep {
    Add(f64),
    ResetTo(f64),
}

fn counter_step() -> impl Strategy<Value = CounterStep> {
    prop_oneof![
        6 => (0u32..=20).prop_map(|k| CounterStep::Add(f64::from(k))),
        3 => (0.0f64..1000.0).prop_map(CounterStep::Add),
        1 => (0u32..=5).prop_map(|k| CounterStep::ResetTo(f64::from(k))),
    ]
}

fn counter_start() -> impl Strategy<Value = f64> {
    prop_oneof![Just(0.0), (1u32..100).prop_map(f64::from), 1.0e9f64..1.0e15,]
}

/// A case over a whole-second range, 1 s to 3,600 s.
fn rate_case() -> impl Strategy<Value = RateCase> {
    (1i64..=3_600).prop_flat_map(|range_secs| case_for_range(range_secs * 1000))
}

/// A case over a range of any whole number of milliseconds, from three
/// equally weighted branches: whole seconds 1 s to 3,600 s, any length 1 ms
/// to 3,600,000 ms, and any length 1,118 ms to 31,952 ms, the band where
/// converting the range to seconds with one rounding and with Prometheus'
/// two can part (#3788).
fn rate_case_ms() -> impl Strategy<Value = RateCase> {
    prop_oneof![
        (1i64..=3_600).prop_map(|range_secs| range_secs * 1000),
        1i64..=3_600_000,
        1_118i64..=31_952,
    ]
    .prop_flat_map(case_for_range)
}

/// Strictly increasing whole-millisecond timestamps from at or before the
/// window start to the instant, 1 to 24 of them. A gap is a multiple of 15 s
/// (on a grid from the window start when the lead is one too), any 1 ms up to
/// the range, or sometimes longer than the range. The two flags add a sample
/// exactly at the window start (excluded) and exactly at the instant
/// (included).
fn case_for_range(range_ms: i64) -> impl Strategy<Value = RateCase> {
    let lead = prop_oneof![
        (0i64..=range_ms / 15_000).prop_map(|k| k * 15_000),
        0i64..=range_ms,
    ];
    let gap = prop_oneof![
        4 => (1i64..=8).prop_map(|k| k * 15_000),
        4 => 1i64..=range_ms,
        1 => range_ms..=3 * range_ms,
    ];
    (
        Just(range_ms),
        0i64..3_600_000,
        lead,
        prop::collection::vec(gap, 0..22),
        any::<bool>(),
        any::<bool>(),
        counter_start(),
        prop::collection::vec(counter_step(), 24),
        prop::collection::vec(-1.0e6f64..1.0e6, 24),
    )
        .prop_map(
            |(range_ms, offset, lead, gaps, at_start, at_end, start, steps, gauge)| {
                let eval_ms = PROPERTY_BASE_MS + offset;
                let window_start = eval_ms - range_ms;
                let mut timestamps = vec![window_start - lead];
                for g in gaps {
                    let next = timestamps[timestamps.len() - 1] + g;
                    if next > eval_ms {
                        break;
                    }
                    timestamps.push(next);
                }
                if at_start {
                    timestamps.push(window_start);
                }
                if at_end {
                    timestamps.push(eval_ms);
                }
                timestamps.sort_unstable();
                timestamps.dedup();
                let mut counter = Vec::with_capacity(timestamps.len());
                let mut value = start;
                for step in steps.iter().take(timestamps.len()) {
                    if !counter.is_empty() {
                        value = match *step {
                            CounterStep::Add(inc) => value + inc,
                            CounterStep::ResetTo(v) => v,
                        };
                    }
                    counter.push(value);
                }
                let gauge = gauge[..timestamps.len()].to_vec();
                RateCase {
                    range_ms,
                    eval_ms,
                    timestamps,
                    counter,
                    gauge,
                }
            },
        )
}

/// The range in seconds as v3.13.1's `Duration.Seconds()` computes it: whole
/// seconds plus the remaining nanoseconds over 1e9.
fn go_range_seconds(range_ms: i64) -> f64 {
    (range_ms / 1000) as f64 + ((range_ms % 1000) * 1_000_000) as f64 / 1e9
}

/// How a property test writes the case's range in its query.
#[derive(Debug, Clone, Copy)]
enum RangeUnit {
    /// `m[Ns]`, for a whole-second range; the port divides by N.
    Seconds,
    /// `m[Nms]`; the port divides by `go_range_seconds(N)`.
    Milliseconds,
}

/// Ravel's instant answer to `function(m[range])` at the case's instant over
/// one series `m` with `values`, against the port over the same window: no
/// sample against `None`, or one sample with the port's bits.
fn check_function_against_port(
    case: &RateCase,
    unit: RangeUnit,
    function: &str,
    values: &[f64],
    is_counter: bool,
    is_rate: bool,
) -> Result<(), TestCaseError> {
    let samples: Vec<(i64, f64)> = case
        .timestamps
        .iter()
        .copied()
        .zip(values.iter().copied())
        .collect();
    let source_samples: Vec<(i64, f64)> = samples
        .iter()
        .map(|&(ts_ms, value)| (ts_ms * 1_000_000, value))
        .collect();
    let source = TestSource::new()
        .with_series(&[("__name__", "m")], &source_samples)
        .expect("valid series");
    let range_ms = case.range_ms;
    let (query, range_secs) = match unit {
        RangeUnit::Seconds => (
            format!("{function}(m[{}s])", range_ms / 1000),
            (range_ms / 1000) as f64,
        ),
        RangeUnit::Milliseconds => (
            format!("{function}(m[{range_ms}ms])"),
            go_range_seconds(range_ms),
        ),
    };
    let got = Evaluator::new()
        .instant(&source, &query, case.eval_ms)
        .expect("evaluates");
    let port = prom_extrapolated_rate(
        in_window_for(&samples, case.eval_ms, range_ms),
        case.eval_ms - range_ms,
        case.eval_ms,
        range_secs,
        is_counter,
        is_rate,
    );
    match port {
        None => prop_assert!(got.is_empty(), "{query}: port none, Ravel {got:?}"),
        Some(want) => {
            prop_assert_eq!(got.len(), 1, "{}: port {} but Ravel {:?}", query, want, got);
            prop_assert_eq!(
                got[0].value.to_bits(),
                want.to_bits(),
                "{}: Ravel {} ({:#018x}), port {} ({:#018x})",
                query,
                got[0].value,
                got[0].value.to_bits(),
                want,
                want.to_bits()
            );
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 2048, ..ProptestConfig::default() })]

    /// Ravel's `rate`, `increase` and `delta` equal the port bit for bit over
    /// aligned and unaligned samples, counter resets, gaps longer than the
    /// range and samples on both window boundaries, over whole-second ranges
    /// written in seconds.
    #[test]
    fn rate_family_matches_the_oracle_port_bit_for_bit(case in rate_case()) {
        check_function_against_port(&case, RangeUnit::Seconds, "rate", &case.counter, true, true)?;
        check_function_against_port(&case, RangeUnit::Seconds, "increase", &case.counter, true, false)?;
        check_function_against_port(&case, RangeUnit::Seconds, "delta", &case.gauge, false, false)?;
    }

    /// The same comparison over ranges of any whole number of milliseconds,
    /// 1 ms to 3,600,000 ms, written in milliseconds, a third of them drawn
    /// from 1,118 ms to 31,952 ms, where the range's conversion to seconds
    /// can part from a single division (#3788). It is here to show that
    /// nothing else on such ranges differs from the port. Its draws reach a
    /// case where a single division changes `rate` in most runs but not in
    /// all; the seed committed for such a case, which every run replays, and
    /// the unit test at 1,118 ms in `functions/rate.rs` catch that change in
    /// every run.
    #[test]
    fn rate_family_matches_the_oracle_port_over_millisecond_ranges(case in rate_case_ms()) {
        check_function_against_port(&case, RangeUnit::Milliseconds, "rate", &case.counter, true, true)?;
        check_function_against_port(&case, RangeUnit::Milliseconds, "increase", &case.counter, true, false)?;
        check_function_against_port(&case, RangeUnit::Milliseconds, "delta", &case.gauge, false, false)?;
    }
}

/// A millisecond range literal selects the same range as the equal duration in
/// minutes: `rate(m[300000ms])` answers in bits what `rate(m[5m])` does.
#[test]
fn a_millisecond_range_literal_answers_as_its_minute_form() {
    let samples: Vec<(i64, f64)> = (0..30)
        .map(|k| {
            let ts_ms = PROPERTY_BASE_MS - 400_000 + 7_000 + k * 15_000;
            (ts_ms * 1_000_000, 3.0 + 1.7 * k as f64)
        })
        .collect();
    let source = TestSource::new()
        .with_series(&[("__name__", "m")], &samples)
        .expect("valid series");
    let eval_ms = PROPERTY_BASE_MS;
    let ms = Evaluator::new()
        .instant(&source, "rate(m[300000ms])", eval_ms)
        .expect("300000ms parses and evaluates");
    let minutes = Evaluator::new()
        .instant(&source, "rate(m[5m])", eval_ms)
        .expect("5m parses and evaluates");
    assert_eq!(ms.len(), 1, "300000ms: {ms:?}");
    assert_eq!(minutes.len(), 1, "5m: {minutes:?}");
    assert_eq!(
        ms[0].value.to_bits(),
        minutes[0].value.to_bits(),
        "300000ms {} vs 5m {}",
        ms[0].value,
        minutes[0].value
    );
}

#[test]
fn ci_profile_matches_the_port() {
    let p = &CI;
    let gs: Vec<u64> = (0..p.series).collect();
    let series: Vec<Vec<(i64, f64)>> = gs.iter().map(|&g| counter_series(g, p.steps)).collect();
    assert_eq!(
        series.iter().map(Vec::len).sum::<usize>(),
        35_933,
        "samples (model)"
    );
    let source = source_for(&gs, p.steps);

    // The query texts are the corpus entries', and PER_SERIES is the fan-out
    // entry's inner expression.
    let corpus_path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../benchmarks/metrics/metrics.corpus.json"
    );
    let corpus = std::fs::read_to_string(corpus_path).expect("read the metrics corpus");
    for query in [SINGLE, JOB_SUM, FANOUT] {
        let quoted = format!("\"promql\": \"{}\"", query.replace('"', "\\\""));
        assert_eq!(corpus.matches(&quoted).count(), 1, "corpus text of {query}");
    }
    assert_eq!(FANOUT, format!("sum({PER_SERIES})"));

    // (a) The single series.
    let m = ravel_range(&source, SINGLE, p);
    assert_eq!(m.len(), 1);
    assert_eq!(series_index(&m, 0), 0);
    let ravel = grid_values(&m, 0, p);
    let port = port_values(&series[0], p);
    let max = port.iter().zip(&ravel).map(|(&a, &b)| d(a, b)).max();
    assert_eq!(max, Some(0), "single: max d (registered)");

    // (b) Every window of every series.
    let m = ravel_range(&source, PER_SERIES, p);
    assert_eq!(m.len(), 300);
    let mut ravel_per: Vec<Vec<f64>> = vec![Vec::new(); gs.len()];
    for i in 0..m.len() {
        let g = series_index(&m, i) as usize;
        assert!(ravel_per[g].is_empty(), "series {g} once");
        ravel_per[g] = grid_values(&m, i, p);
    }
    let mut port_per: Vec<Vec<f64>> = Vec::with_capacity(gs.len());
    let mut histogram = [0usize; 3];
    let mut windows = 0;
    for (g, samples) in series.iter().enumerate() {
        for point in 0..p.points() {
            let w = in_window(samples, eval_ms(p.point_step(point)));
            assert!(
                w.len() >= 2,
                "series {g} point {point}: two or more samples"
            );
        }
        let port = port_values(samples, p);
        for (point, (&a, &b)) in port.iter().zip(&ravel_per[g]).enumerate() {
            let gap = d(a, b);
            assert!(gap <= 2, "series {g} point {point}: d {gap}");
            histogram[gap as usize] += 1;
            windows += 1;
        }
        port_per.push(port);
    }
    assert_eq!(windows, 30_000);
    assert_eq!(
        histogram,
        [30_000, 0, 0],
        "windows at d 0, 1, 2 (registered)"
    );

    let order = label_order(p.series);
    let job_members: Vec<usize> = order
        .iter()
        .filter(|&&g| g.is_multiple_of(4))
        .map(|&g| g as usize)
        .collect();
    let all_members: Vec<usize> = order.iter().map(|&g| g as usize).collect();

    // (c) sum by (job) over the api series.
    let m = ravel_range(&source, JOB_SUM, p);
    assert_eq!(m.len(), 1);
    assert_eq!(m[0].0.len(), 1);
    assert_eq!(m[0].0.get("job"), Some("metricsbench-api"));
    let job_sum = grid_values(&m, 0, p);

    // (d) sum over every series.
    let m = ravel_range(&source, FANOUT, p);
    assert_eq!(m.len(), 1);
    assert!(m[0].0.is_empty());
    let fanout = grid_values(&m, 0, p);

    let mut job_max = 0;
    let mut fanout_max = 0;
    for point in 0..p.points() {
        let mut job_port = PromSum::default();
        let mut job_fold = ZeroFold::default();
        for &g in &job_members {
            job_port.add(port_per[g][point]);
            job_fold.add(ravel_per[g][point]);
        }
        let mut all_port = PromSum::default();
        let mut all_fold = ZeroFold::default();
        for &g in &all_members {
            all_port.add(port_per[g][point]);
            all_fold.add(ravel_per[g][point]);
        }
        job_max = job_max.max(d(job_port.value(), job_sum[point]));
        fanout_max = fanout_max.max(d(all_port.value(), fanout[point]));

        // (e) Ravel's sum is the fold of Ravel's own per-series values.
        assert_eq!(
            job_fold.value().to_bits(),
            job_sum[point].to_bits(),
            "job sum fold at point {point}"
        );
        assert_eq!(
            all_fold.value().to_bits(),
            fanout[point].to_bits(),
            "fan-out fold at point {point}"
        );
    }
    assert_eq!(job_max, 0, "job sum: max d (registered)");
    assert_eq!(fanout_max, 0, "fan-out: max d (registered)");
}

/// Max d over `gaps`, the first point that reaches it, and the count of
/// points at d 0.
fn sum_gap_summary(gaps: &[u64]) -> (u64, usize, usize) {
    let max = gaps.iter().max().copied().expect("points");
    let first = gaps.iter().position(|&g| g == max).expect("max is present");
    let zeros = gaps.iter().filter(|&&g| g == 0).count();
    (max, first, zeros)
}

#[test]
#[ignore = "release-mode replay of the cardinality profile for #3788: cargo test --locked -p ravel-promql --release --test rate_oracle_3788 -- --ignored --exact cardinality_replay_meets_the_registered_figures"]
fn cardinality_replay_meets_the_registered_figures() {
    let p = &CARDINALITY;
    let points = p.points();
    let instances = p.series.div_ceil(64);
    assert_eq!(instances, 4_688);
    let mut instance_order: Vec<u64> = (0..instances).collect();
    instance_order.sort_by_cached_key(|k| format!("metricsbench-instance-{k}"));

    let mut walk: Vec<u64> = Vec::with_capacity(p.series as usize);
    let mut samples_generated = 0usize;
    let mut windows = 0usize;
    // d at 0, 1, 2, 3 to 64, above 64.
    let mut histogram = [0usize; 5];
    let mut above_64: Vec<(u64, u64)> = Vec::new();
    let mut series_0_gaps: Vec<u64> = Vec::new();
    let mut fanout_port = vec![PromSum::default(); points];
    let mut fanout_fold = vec![ZeroFold::default(); points];
    let mut job_port = vec![PromSum::default(); points];
    let mut job_fold = vec![ZeroFold::default(); points];

    for &k in &instance_order {
        let gs: Vec<u64> = (64 * k..=(64 * k + 63).min(p.series - 1)).collect();
        let m = ravel_range(&source_for(&gs, p.steps), PER_SERIES, p);
        assert_eq!(m.len(), gs.len(), "instance {k}: result series");
        let mut members: Vec<(Vec<String>, usize)> = (0..m.len())
            .map(|i| {
                let labels = &m[i].0;
                let key = ["job", "method", "status"]
                    .iter()
                    .map(|name| labels.get(name).expect("label").to_string())
                    .collect();
                (key, i)
            })
            .collect();
        members.sort();
        for (_, i) in members {
            let g = series_index(&m, i);
            walk.push(g);
            let samples = counter_series(g, p.steps);
            samples_generated += samples.len();
            let ravel = grid_values(&m, i, p);
            for point in 0..points {
                let step = p.point_step(point);
                let port = port_rate(&samples, step);
                let gap = d(port, ravel[point]);
                windows += 1;
                let bucket = match gap {
                    0 => 0,
                    1 => 1,
                    2 => 2,
                    3..=64 => 3,
                    _ => 4,
                };
                histogram[bucket] += 1;
                if gap > 64 {
                    above_64.push((g, step));
                }
                if g == 0 {
                    series_0_gaps.push(gap);
                }
                fanout_port[point].add(port);
                fanout_fold[point].add(ravel[point]);
                if g.is_multiple_of(4) {
                    job_port[point].add(port);
                    job_fold[point].add(ravel[point]);
                }
            }
        }
    }

    assert_eq!(walk, label_order(p.series), "the walk is label_order");
    assert_eq!(windows, 36_300_000, "windows compared");
    assert_eq!(samples_generated, 107_784_742, "samples generated (model)");
    above_64.sort_unstable();
    assert_eq!(above_64, Vec::new(), "windows with d above 64");
    assert_eq!(histogram[4], 0, "d above 64");
    // The "After A and B" column of #3788: no window at 1 ULP, at 2 ULP or
    // above 64 ULP (registered); none from 3 to 64 (model, implied).
    assert_eq!(histogram[3], 0, "d from 3 to 64 (model)");
    assert_eq!(histogram[2], 0, "d of 2 (registered)");
    assert_eq!(histogram[1], 0, "d of 1 (registered)");
    assert_eq!(
        histogram[0], 36_300_000,
        "d of 0 (registered: none at 1, 2 or above 64)"
    );

    assert_eq!(series_0_gaps.len(), points);
    assert_eq!(
        series_0_gaps.iter().max().copied(),
        Some(0),
        "series 0: max d (registered)"
    );
    assert_eq!(
        series_0_gaps.iter().filter(|&&x| x != 0).count(),
        0,
        "series 0: points that differ"
    );

    for (point, want) in ORACLE_FANOUT.iter().enumerate() {
        let got = fanout_port[point].value().to_bits();
        assert_eq!(got, *want, "fan-out oracle point {point}: port {got:#018x}");
        let got = fanout_fold[point].value().to_bits();
        assert_eq!(
            got, *want,
            "fan-out oracle point {point}: Ravel {got:#018x}"
        );
    }
    for (point, want) in ORACLE_JOB_SUM.iter().enumerate() {
        let got = job_port[point].value().to_bits();
        assert_eq!(got, *want, "job sum oracle point {point}: port {got:#018x}");
        let got = job_fold[point].value().to_bits();
        assert_eq!(
            got, *want,
            "job sum oracle point {point}: Ravel {got:#018x}"
        );
    }

    let fanout_gaps: Vec<u64> = (0..points)
        .map(|i| d(fanout_port[i].value(), fanout_fold[i].value()))
        .collect();
    assert_eq!(
        sum_gap_summary(&fanout_gaps),
        (0, 0, 121),
        "fan-out: max d; its first point and points at d 0 (model)"
    );
    // The port's sum at point 30 (model), and Ravel's.
    assert_eq!(fanout_port[30].value().to_bits(), 0x41079dea0afb3c2f);
    assert_eq!(fanout_fold[30].value().to_bits(), 0x41079dea0afb3c2f);

    let job_gaps: Vec<u64> = (0..points)
        .map(|i| d(job_port[i].value(), job_fold[i].value()))
        .collect();
    assert_eq!(
        sum_gap_summary(&job_gaps),
        (0, 0, 121),
        "job sum: max d; its first point and points at d 0 (model)"
    );
    // The port's sum at point 108 (model), and Ravel's.
    assert_eq!(job_port[108].value().to_bits(), 0x40e9153dc581a784);
    assert_eq!(job_fold[108].value().to_bits(), 0x40e9153dc581a784);
}
