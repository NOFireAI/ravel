//! Argument parsing, band scaling, checks and report of the allocator share
//! bench (issue #5195), and, under the `profiling` feature, one small profiled
//! run.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "../benches/logs_ingest_alloc.rs"]
#[allow(dead_code)]
mod alloc_bench;

use alloc_bench::logs_ingest_cpu::RequestShape;
use alloc_bench::{
    AllocCheck, Args, Arm, ArmBands, ArmFigures, ArmOutput, BAND_LINES, BAND_SAMPLE_HZ,
    CheckResult, DEFAULT_SAMPLE_HZ, DIRECT_ALLOC_SHARE_BAND, DIRECT_SAMPLES_BAND, Direction, Host,
    MIN_READABLE_SAMPLES_RATIO, ROW_ALLOC_SHARE_BAND, ROW_SAMPLES_BAND, SAMPLES_RATIO_BAND_49,
    SAMPLES_RATIO_BAND_199, SAMPLES_RATIO_BAND_997, arm_checks, arm_figures, build_checks,
    default_samples_ratio_band, direction, parse_args, report_json, report_text,
    scaled_samples_band,
};
use ravel_bench::profiling::{FramePointerCheck, LeafShare, MAX_UNATTRIBUTED_SHARE};
use serde_json::{Value, json};

fn argv(args: &[&str]) -> Vec<String> {
    args.iter().map(|a| a.to_string()).collect()
}

/// The arguments at the 997 Hz reference rate, whose figures `passing` states.
fn args_997() -> Args {
    parse_args(argv(&["--sample-hz", "997"])).unwrap()
}

#[test]
fn defaults_are_both_arms_and_the_pre_registered_bands() {
    let a = parse_args(argv(&[])).unwrap();
    assert_eq!(a.shape, RequestShape::Cluster);
    assert_eq!(a.lines, 2_000_000);
    assert_eq!(a.seed, 0x4956);
    assert_eq!(a.arms, vec![Arm::Row, Arm::Direct]);
    assert_eq!(a.sample_hz, 49);
    assert_eq!(DEFAULT_SAMPLE_HZ, 49);
    assert_eq!(BAND_SAMPLE_HZ, 997);
    assert_eq!(a.samples_ratio_band, (0.80, 1.05));
    assert_eq!(a.samples_ratio_band, SAMPLES_RATIO_BAND_49);
    assert_eq!(
        Some(a.samples_ratio_band),
        default_samples_ratio_band(DEFAULT_SAMPLE_HZ)
    );
    assert!(!a.samples_ratio_band_given);
    let k = 49.0 / 997.0;
    assert_eq!(a.row.samples, (25_000.0 * k, 50_000.0 * k));
    assert_eq!(a.row.alloc_share, (0.05, 0.30));
    assert_eq!(a.direct.samples, (15_000.0 * k, 50_000.0 * k));
    assert_eq!(a.direct.alloc_share, (0.015, 0.30));
    assert!(!a.row.samples_given && !a.row.alloc_share_given);
    assert!(!a.direct.samples_given && !a.direct.alloc_share_given);
    assert_eq!(ROW_SAMPLES_BAND, (25_000.0, 50_000.0));
    assert_eq!(ROW_ALLOC_SHARE_BAND, (0.05, 0.30));
    assert_eq!(DIRECT_SAMPLES_BAND, (15_000.0, 50_000.0));
    assert_eq!(DIRECT_ALLOC_SHARE_BAND, (0.015, 0.30));
    assert_eq!(SAMPLES_RATIO_BAND_49, (0.80, 1.05));
    assert_eq!(SAMPLES_RATIO_BAND_997, (0.10, 0.35));
    assert_eq!(SAMPLES_RATIO_BAND_199, (0.55, 0.80));
}

#[test]
fn every_flag_parses() {
    let a = parse_args(argv(&[
        "--bench",
        "--shape",
        "grouped",
        "--lines",
        "500000",
        "--seed",
        "7",
        "--arms",
        "direct",
        "--sample-hz",
        "199",
        "--samples-band",
        "1,2",
        "--alloc-share-band",
        "0.1,0.2",
        "--direct-samples-band",
        "3,4",
        "--direct-alloc-share-band",
        "0.01,0.02",
        "--samples-ratio-band",
        "0.5,0.9",
    ]))
    .unwrap();
    assert_eq!(a.shape, RequestShape::Grouped);
    assert_eq!(a.lines, 500_000);
    assert_eq!(a.seed, 7);
    assert_eq!(a.arms, vec![Arm::Direct]);
    assert_eq!(a.sample_hz, 199);
    assert_eq!(a.samples_ratio_band, (0.5, 0.9));
    assert!(a.samples_ratio_band_given);
    assert_eq!(
        a.row,
        ArmBands {
            samples: (1.0, 2.0),
            samples_given: true,
            alloc_share: (0.1, 0.2),
            alloc_share_given: true,
        }
    );
    assert_eq!(
        a.direct,
        ArmBands {
            samples: (3.0, 4.0),
            samples_given: true,
            alloc_share: (0.01, 0.02),
            alloc_share_given: true,
        }
    );
    assert_eq!(
        parse_args(argv(&["--arms", "direct,row"])).unwrap().arms,
        vec![Arm::Row, Arm::Direct]
    );
    assert_eq!(
        parse_args(argv(&["--arms", "row"])).unwrap().arms,
        vec![Arm::Row]
    );
}

#[test]
fn bad_arguments_are_refused() {
    for bad in [
        &["--arms", "row,row"][..],
        &["--arms", "rows"],
        &["--arms", ""],
        &["--lines", "0"],
        &["--samples-band", "5,1"],
        &["--alloc-share-band", "0.1"],
        &["--direct-samples-band"],
        &["--shape", "square"],
        &["--reps", "3"],
        &["--sample-hz", "0"],
        &["--sample-hz", "abc"],
        &["--sample-hz", "4294967295", "--samples-ratio-band", "0,1"],
        &["--samples-ratio-band", "2,1"],
        // No ratio band is registered at 500 Hz.
        &["--sample-hz", "500"],
    ] {
        assert!(parse_args(argv(bad)).is_err(), "{bad:?} should be refused");
    }
}

#[test]
fn the_samples_ratio_band_follows_the_rate_unless_given() {
    let a = parse_args(argv(&["--sample-hz", "49"])).unwrap();
    assert_eq!(a.samples_ratio_band, (0.80, 1.05));
    let a = parse_args(argv(&["--sample-hz", "997"])).unwrap();
    assert_eq!(a.samples_ratio_band, (0.10, 0.35));
    let a = parse_args(argv(&["--sample-hz", "199"])).unwrap();
    assert_eq!(a.samples_ratio_band, (0.55, 0.80));
    let a = parse_args(argv(&[
        "--sample-hz",
        "500",
        "--samples-ratio-band",
        "0.1,0.2",
    ]))
    .unwrap();
    assert_eq!(a.samples_ratio_band, (0.1, 0.2));
    assert!(a.samples_ratio_band_given);
}

#[test]
fn default_samples_bands_scale_with_lines_and_rate_and_given_ones_do_not() {
    assert_eq!(BAND_LINES, 2_000_000);
    assert_eq!(
        scaled_samples_band((25_000.0, 50_000.0), 500_000, 997),
        (6_250.0, 12_500.0)
    );
    // The default rate is 49 Hz: the 997 Hz reference band times 49 over 997.
    let a = parse_args(argv(&[])).unwrap();
    let k49 = 49.0 / 997.0;
    assert_eq!(a.row.samples, (25_000.0 * k49, 50_000.0 * k49));
    assert_eq!(a.direct.samples, (15_000.0 * k49, 50_000.0 * k49));
    assert_eq!(
        (a.row.samples.0.round(), a.row.samples.1.round()),
        (1_229.0, 2_457.0)
    );
    assert_eq!(
        (a.direct.samples.0.round(), a.direct.samples.1.round()),
        (737.0, 2_457.0)
    );
    let a = parse_args(argv(&["--lines", "4000000", "--sample-hz", "997"])).unwrap();
    assert_eq!(a.row.samples, (50_000.0, 100_000.0));
    assert_eq!(a.direct.samples, (30_000.0, 100_000.0));
    // Share bands do not scale.
    assert_eq!(a.row.alloc_share, (0.05, 0.30));
    let a = parse_args(argv(&[
        "--lines",
        "1000000",
        "--sample-hz",
        "997",
        "--samples-band",
        "10,20",
    ]))
    .unwrap();
    assert_eq!(a.row.samples, (10.0, 20.0));
    assert_eq!(a.direct.samples, (7_500.0, 25_000.0));
    // At 199 Hz the 2,000,000-line bands scale by 199/997: the
    // pre-registered row 4,990 to 9,980 and direct 2,990 to 9,980, rounded.
    let a = parse_args(argv(&["--sample-hz", "199"])).unwrap();
    let k = 199.0 / 997.0;
    assert_eq!(a.row.samples, (25_000.0 * k, 50_000.0 * k));
    assert_eq!(a.direct.samples, (15_000.0 * k, 50_000.0 * k));
    assert_eq!(
        (a.row.samples.0.round(), a.row.samples.1.round()),
        (4_990.0, 9_980.0)
    );
    assert_eq!(
        (a.direct.samples.0.round(), a.direct.samples.1.round()),
        (2_994.0, 9_980.0)
    );
}

/// A report inside every default band of both arms at the 997 Hz reference
/// rate.
fn passing(samples: u64, share: f64) -> ArmFigures {
    ArmFigures {
        sample_hz: 997,
        samples,
        expected_samples: samples as f64 / 0.2,
        samples_ratio: 0.2,
        wall_s: 10.0,
        samples_per_wall_s: samples as f64 / 10.0,
        unattributed_share: 0.0,
        alloc_share: share,
        leaf_alloc_share: share / 4.0,
        unprofiled_cpu_us_per_line: 20.0,
        profiled_cpu_us_per_line: 22.0,
        alloc_us_per_line: share * 20.0,
    }
}

fn failed_names(arm: Arm, f: &ArmFigures, b: &ArmBands, ratio: (f64, f64)) -> Vec<String> {
    arm_checks(arm, f, b, ratio, &[], &[])
        .into_iter()
        .filter(|c| c.failed())
        .map(|c| c.name)
        .collect()
}

#[test]
fn each_band_and_the_unattributed_maximum_fail_their_check_for_each_arm() {
    let defaults = args_997();
    let ratio = defaults.samples_ratio_band;
    for arm in [Arm::Row, Arm::Direct] {
        let b = defaults.bands(arm);
        let a = arm.name();
        let ok = passing(30_000, 0.10);
        assert!(failed_names(arm, &ok, &b, ratio).is_empty(), "{arm:?}");
        assert_eq!(
            arm_checks(arm, &ok, &b, ratio, &[], &[])
                .into_iter()
                .map(|c| c.name)
                .collect::<Vec<_>>(),
            vec![
                format!("{a}_samples_in_band"),
                format!("{a}_samples_ratio_in_band"),
                format!("{a}_unattributed_share_max"),
                format!("{a}_alloc_share_in_band"),
                format!("{a}_profiled_harness_checks"),
                format!("{a}_unprofiled_harness_checks"),
            ]
        );

        let mut f = ok;
        f.alloc_share = b.alloc_share.1 + 0.01;
        assert_eq!(
            failed_names(arm, &f, &b, ratio),
            vec![format!("{a}_alloc_share_in_band")]
        );
        f.alloc_share = b.alloc_share.0 - 0.01;
        assert_eq!(
            failed_names(arm, &f, &b, ratio),
            vec![format!("{a}_alloc_share_in_band")]
        );
        // The leaf share is reported beside the band, not checked.
        let mut f = ok;
        f.leaf_alloc_share = 0.0;
        assert!(failed_names(arm, &f, &b, ratio).is_empty());

        let mut f = ok;
        f.samples = b.samples.1 as u64 + 1;
        assert_eq!(
            failed_names(arm, &f, &b, ratio),
            vec![format!("{a}_samples_in_band")]
        );
        f.samples = b.samples.0 as u64 - 1;
        assert_eq!(
            failed_names(arm, &f, &b, ratio),
            vec![format!("{a}_samples_in_band")]
        );

        let mut f = ok;
        f.samples_ratio = 0.36;
        assert_eq!(
            failed_names(arm, &f, &b, ratio),
            vec![format!("{a}_samples_ratio_in_band")]
        );
        f.samples_ratio = 0.09;
        assert_eq!(
            failed_names(arm, &f, &b, ratio),
            vec![format!("{a}_samples_ratio_in_band")]
        );
        f.samples_ratio = 0.35;
        assert!(failed_names(arm, &f, &b, ratio).is_empty());

        let mut f = ok;
        f.unattributed_share = MAX_UNATTRIBUTED_SHARE + 0.001;
        assert_eq!(
            failed_names(arm, &f, &b, ratio),
            vec![format!("{a}_unattributed_share_max")]
        );
        f.unattributed_share = MAX_UNATTRIBUTED_SHARE;
        assert!(failed_names(arm, &f, &b, ratio).is_empty());

        let names: Vec<String> =
            arm_checks(arm, &ok, &b, ratio, &["lines_stored_equals_sent"], &[])
                .into_iter()
                .filter(|c| c.failed())
                .map(|c| c.name)
                .collect();
        assert_eq!(names, vec![format!("{a}_profiled_harness_checks")]);
        let names: Vec<String> = arm_checks(arm, &ok, &b, ratio, &[], &["http_failures_zero"])
            .into_iter()
            .filter(|c| c.failed())
            .map(|c| c.name)
            .collect();
        assert_eq!(names, vec![format!("{a}_unprofiled_harness_checks")]);
    }
}

#[test]
fn figures_follow_the_profile_the_rate_and_the_unprofiled_cpu() {
    let leaf = LeafShare {
        matched: 1_000,
        frame_matched: 3_000,
        unattributed: 100,
        total: 20_000,
    };
    // 20 s of profiled process CPU at 997 Hz is 19,940 expected samples; at
    // 199 Hz, 3,980.
    let f = arm_figures(leaf, 997, 20_000_000_000, 40_000_000_000, 11.0, 10.0);
    assert_eq!(f.sample_hz, 997);
    assert_eq!(f.samples, 20_000);
    assert_eq!(f.expected_samples.to_bits(), 19_940.0f64.to_bits());
    assert_eq!(
        f.samples_ratio.to_bits(),
        (20_000.0f64 / 19_940.0).to_bits()
    );
    assert_eq!(f.wall_s.to_bits(), 40.0f64.to_bits());
    assert_eq!(f.samples_per_wall_s.to_bits(), 500.0f64.to_bits());
    assert_eq!(f.alloc_share.to_bits(), 0.15f64.to_bits());
    assert_eq!(f.leaf_alloc_share.to_bits(), 0.05f64.to_bits());
    assert_eq!(f.unattributed_share.to_bits(), 0.005f64.to_bits());
    assert_eq!(f.alloc_us_per_line.to_bits(), (0.15f64 * 10.0).to_bits());
    assert_eq!(f.profiled_cpu_us_per_line.to_bits(), 11.0f64.to_bits());
    let f = arm_figures(leaf, 199, 20_000_000_000, 40_000_000_000, 11.0, 10.0);
    assert_eq!(f.expected_samples.to_bits(), 3_980.0f64.to_bits());
    let empty = arm_figures(LeafShare::default(), 997, 0, 0, 0.0, 0.0);
    assert_eq!(empty.samples_ratio.to_bits(), 0.0f64.to_bits());
    assert_eq!(empty.samples_per_wall_s.to_bits(), 0.0f64.to_bits());
}

#[test]
fn build_checks_refuse_a_missing_feature_and_a_frame_pointer_refusal() {
    let verified = FramePointerCheck::Verified {
        count: 9_000,
        exe: "x".to_string(),
    };
    assert!(build_checks(true, &verified).iter().all(AllocCheck::passed));
    let off = build_checks(false, &verified);
    assert_eq!(
        off.iter()
            .filter(|c| c.failed())
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["profiling_feature"]
    );
    let refused = build_checks(true, &FramePointerCheck::Refused("1519".to_string()));
    assert_eq!(
        refused
            .iter()
            .filter(|c| c.failed())
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["frame_pointers"]
    );
}

fn verified_build() -> Vec<AllocCheck> {
    build_checks(
        true,
        &FramePointerCheck::Verified {
            count: 9_000,
            exe: "x".to_string(),
        },
    )
}

fn output(arm: Arm, f: ArmFigures) -> ArmOutput {
    let args = args_997();
    ArmOutput {
        arm,
        figures: Some(f),
        checks: arm_checks(arm, &f, &args.bands(arm), args.samples_ratio_band, &[], &[]),
        unprofiled: json!({}),
        profiled: json!({}),
        flamegraph: format!("/x/logs_ingest_alloc-{}.svg", arm.name()),
    }
}

/// A report at 199 Hz, inside every default band of both arms except the ratio
/// band, at samples over expected 0.85: at or above
/// `MIN_READABLE_SAMPLES_RATIO`. Read it with [`args_199_readable`].
fn readable(share: f64) -> ArmFigures {
    ArmFigures {
        sample_hz: 199,
        samples: 6_000,
        expected_samples: 6_000.0 / 0.85,
        samples_ratio: 0.85,
        ..passing(6_000, share)
    }
}

/// 199 Hz with a ratio band that admits a readable arm, given on the command
/// line: the default 199 Hz band ends at the readable floor.
fn args_199_readable() -> Args {
    parse_args(argv(&[
        "--sample-hz",
        "199",
        "--samples-ratio-band",
        "0.80,1.05",
    ]))
    .unwrap()
}

fn output_199(arm: Arm, f: ArmFigures) -> ArmOutput {
    let args = args_199_readable();
    ArmOutput {
        checks: arm_checks(arm, &f, &args.bands(arm), args.samples_ratio_band, &[], &[]),
        ..output(arm, f)
    }
}

/// At 997 Hz the registered ratio band is 0.10 to 0.35, so an arm at 0.2
/// passes every validity check and is still not readable: the direction and
/// the allocator µs per line need samples over expected of at least
/// `MIN_READABLE_SAMPLES_RATIO`, whatever band was passed.
#[test]
fn a_lossy_arm_that_passes_its_ratio_band_is_not_readable() {
    assert_eq!(MIN_READABLE_SAMPLES_RATIO.to_bits(), 0.80f64.to_bits());
    let build = verified_build();
    let row = output(Arm::Row, passing(30_000, 0.20));
    let direct = output(Arm::Direct, passing(30_000, 0.10));
    assert!(row.valid() && direct.valid());
    assert!(!row.readable(&build, false) && !direct.readable(&build, false));
    assert_eq!(
        direction(&build, &[row.clone(), direct.clone()], false),
        Direction::NotEvaluated(vec![
            "row_samples_ratio 0.200 below MIN_READABLE_SAMPLES_RATIO 0.80".to_string(),
            "direct_samples_ratio 0.200 below MIN_READABLE_SAMPLES_RATIO 0.80".to_string(),
        ])
    );
    // A band given on the command line does not lower the floor.
    let args = parse_args(argv(&[
        "--sample-hz",
        "997",
        "--samples-ratio-band",
        "0.10,1.05",
    ]))
    .unwrap();
    let mut f = passing(30_000, 0.20);
    f.samples_ratio = 0.79;
    let o = ArmOutput {
        checks: arm_checks(
            Arm::Row,
            &f,
            &args.bands(Arm::Row),
            args.samples_ratio_band,
            &[],
            &[],
        ),
        ..output(Arm::Row, f)
    };
    assert!(o.valid() && !o.readable(&build, false));
    let v = report_json(&args, &host(), &build, &[o.clone(), direct.clone()]);
    assert_eq!(v["arms"][0]["valid"], json!(true));
    assert_eq!(v["arms"][0]["readable"], json!(false));
    assert_eq!(v["arms"][0]["figures"]["alloc_us_per_line"], Value::Null);
    assert!(v.get("direct_share_below_row").is_none());
    assert_eq!(
        v["direction_not_evaluated"][0],
        json!("row_samples_ratio 0.790 below MIN_READABLE_SAMPLES_RATIO 0.80")
    );
    let text = report_text(&args, &host(), &build, &[o, direct]);
    assert!(
        text.contains(
            "allocator us/line          not printed: row_samples_ratio 0.790 below \
             MIN_READABLE_SAMPLES_RATIO 0.80"
        ),
        "{text}"
    );
    assert!(!text.contains("direct_share_below_row"), "{text}");
}

/// At 199 Hz with default bands an arm at samples over expected 0.70 passes
/// every check and is not readable: no direction, no allocator µs per line.
#[test]
fn a_199_hz_arm_inside_every_default_band_is_not_evaluated() {
    let args = parse_args(argv(&["--sample-hz", "199"])).unwrap();
    let build = verified_build();
    let mk = |arm: Arm, share: f64| {
        let mut f = readable(share);
        f.samples_ratio = 0.70;
        f.expected_samples = f.samples as f64 / 0.70;
        ArmOutput {
            checks: arm_checks(arm, &f, &args.bands(arm), args.samples_ratio_band, &[], &[]),
            ..output(arm, f)
        }
    };
    let row = mk(Arm::Row, 0.20);
    let direct = mk(Arm::Direct, 0.10);
    for o in [&row, &direct] {
        assert!(o.checks.iter().all(AllocCheck::passed), "{:?}", o.checks);
        assert!(!o.readable(&build, false));
    }
    let reasons = vec![
        "row_samples_ratio 0.700 below MIN_READABLE_SAMPLES_RATIO 0.80".to_string(),
        "direct_samples_ratio 0.700 below MIN_READABLE_SAMPLES_RATIO 0.80".to_string(),
    ];
    assert_eq!(
        direction(&build, &[row.clone(), direct.clone()], false),
        Direction::NotEvaluated(reasons)
    );
    let v = report_json(&args, &host(), &build, &[row, direct]);
    assert!(v.get("direct_share_below_row").is_none());
    for (i, a) in ["row", "direct"].into_iter().enumerate() {
        assert_eq!(v["arms"][i]["readable"], json!(false));
        assert_eq!(v["arms"][i]["figures"]["alloc_us_per_line"], Value::Null);
        assert_eq!(
            report_check(&v, &format!("{a}_alloc_share_in_band"))["result"],
            json!("not_evaluated")
        );
    }
    assert_eq!(v["alloc_share_evaluated_arms"], json!([]));
}

/// At 199 Hz with default bands, samples over expected 0.64 (inside the
/// measured range) passes the ratio check and is below the readable floor.
#[test]
fn a_199_hz_run_at_the_measured_ratio_passes_its_band_and_stays_unreadable() {
    let args = parse_args(argv(&["--sample-hz", "199"])).unwrap();
    assert!(!args.samples_ratio_band_given);
    let build = verified_build();
    let mk = |arm: Arm, share: f64| {
        let mut f = readable(share);
        f.samples_ratio = 0.64;
        f.expected_samples = f.samples as f64 / 0.64;
        ArmOutput {
            checks: arm_checks(arm, &f, &args.bands(arm), args.samples_ratio_band, &[], &[]),
            ..output(arm, f)
        }
    };
    let arms = [mk(Arm::Row, 0.20), mk(Arm::Direct, 0.10)];
    let v = report_json(&args, &host(), &build, &arms);
    for (i, a) in ["row", "direct"].into_iter().enumerate() {
        assert_eq!(
            report_check(&v, &format!("{a}_samples_ratio_in_band"))["result"],
            json!("pass")
        );
        assert_eq!(v["arms"][i]["readable"], json!(false));
        assert_eq!(
            report_check(&v, &format!("{a}_alloc_share_in_band"))["result"],
            json!("not_evaluated")
        );
    }
    assert_eq!(v["alloc_share_evaluated_arms"], json!([]));
    // `main` exits 0 exactly when `ok` is true.
    assert_eq!(v["ok"], json!(true), "{v}");
}

#[test]
fn a_readable_199_hz_report_carries_each_arm_s_allocator_us_per_line() {
    let args = args_199_readable();
    let build = verified_build();
    let arms = [
        output_199(Arm::Row, readable(0.20)),
        output_199(Arm::Direct, readable(0.10)),
    ];
    let v = report_json(&args, &host(), &build, &arms);
    for (i, want) in [4.0, 2.0].into_iter().enumerate() {
        assert_eq!(v["arms"][i]["readable"], json!(true));
        assert_eq!(v["arms"][i]["figures"]["alloc_us_per_line"], json!(want));
    }
}

#[test]
fn an_arm_at_exactly_the_readable_floor_is_readable() {
    let build = verified_build();
    let mut at_floor = readable(0.20);
    at_floor.samples_ratio = MIN_READABLE_SAMPLES_RATIO;
    assert!(output_199(Arm::Row, at_floor).readable(&build, false));
}

/// The default 199 Hz band and the readable floor share the edge 0.80.
#[test]
fn a_199_hz_arm_at_the_floor_passes_the_default_band_and_is_readable() {
    let args = parse_args(argv(&["--sample-hz", "199"])).unwrap();
    assert!(!args.samples_ratio_band_given);
    let build = verified_build();
    let mut f = readable(0.20);
    f.samples_ratio = 0.80;
    f.expected_samples = f.samples as f64 / 0.80;
    let o = ArmOutput {
        checks: arm_checks(
            Arm::Row,
            &f,
            &args.bands(Arm::Row),
            args.samples_ratio_band,
            &[],
            &[],
        ),
        ..output(Arm::Row, f)
    };
    let ratio = o
        .checks
        .iter()
        .find(|c| c.name == "row_samples_ratio_in_band")
        .unwrap();
    assert_eq!(ratio.result, CheckResult::Pass, "{ratio:?}");
    assert!(o.readable(&build, false));
}

#[test]
fn direction_is_evaluated_only_when_both_arms_are_readable() {
    let build = verified_build();
    let row = output_199(Arm::Row, readable(0.20));
    let direct = output_199(Arm::Direct, readable(0.10));
    assert_eq!(
        direction(&build, &[row.clone(), direct.clone()], false),
        Direction::Evaluated(true)
    );
    assert_eq!(
        direction(
            &build,
            &[output_199(Arm::Row, readable(0.10)), direct.clone()],
            false
        ),
        Direction::Evaluated(false)
    );
    // An allocator share outside its band is not a validity check.
    assert_eq!(
        direction(
            &build,
            &[output_199(Arm::Row, readable(0.40)), direct.clone()],
            false
        ),
        Direction::Evaluated(true)
    );
    // At 997 Hz and ratio 0.2 every validity check passes and the direction
    // is still not evaluated: the ratio is below the readable floor.
    assert_eq!(
        direction(
            &build,
            &[
                output(Arm::Row, passing(30_000, 0.20)),
                output(Arm::Direct, passing(30_000, 0.10))
            ],
            false
        ),
        Direction::NotEvaluated(vec![
            "row_samples_ratio 0.200 below MIN_READABLE_SAMPLES_RATIO 0.80".to_string(),
            "direct_samples_ratio 0.200 below MIN_READABLE_SAMPLES_RATIO 0.80".to_string(),
        ])
    );
    // Each validity check that fails is named, before the ratio floor.
    let mut low_ratio = readable(0.20);
    low_ratio.samples_ratio = 0.05;
    let mut unattributed = readable(0.10);
    unattributed.unattributed_share = 0.03;
    assert_eq!(
        direction(
            &build,
            &[
                output_199(Arm::Row, low_ratio),
                output_199(Arm::Direct, unattributed)
            ],
            false
        ),
        Direction::NotEvaluated(vec![
            "row_samples_ratio_in_band".to_string(),
            "row_samples_ratio 0.050 below MIN_READABLE_SAMPLES_RATIO 0.80".to_string(),
            "direct_unattributed_share_max".to_string(),
        ])
    );
    let refused = build_checks(true, &FramePointerCheck::Refused("1519".to_string()));
    assert_eq!(
        direction(&refused, &[row.clone(), direct.clone()], false),
        Direction::NotEvaluated(vec!["frame_pointers".to_string()])
    );
    let mut harness = row.clone();
    harness.checks = arm_checks(
        Arm::Row,
        &readable(0.20),
        &args_199_readable().row,
        args_199_readable().samples_ratio_band,
        &["lines_stored_equals_sent"],
        &[],
    );
    assert_eq!(
        direction(&build, &[harness, direct.clone()], false),
        Direction::NotEvaluated(vec!["row_profiled_harness_checks".to_string()])
    );
    assert_eq!(
        direction(&build, std::slice::from_ref(&row), false),
        Direction::NotEvaluated(vec!["direct arm not run".to_string()])
    );
}

fn host() -> Host {
    Host {
        cpu_model: Some("cpu".to_string()),
        cores: 16,
        loadavg_before: "0.10 0.20 0.30 1/100 1".to_string(),
        loadavg_after: "0.40 0.50 0.60 1/100 2".to_string(),
    }
}

/// The JSON and the text of a fixed report carry every figure, flag and
/// check, and the direction only when both arms are readable.
#[test]
fn the_report_carries_every_new_figure_flag_and_check() {
    let args = parse_args(argv(&["--sample-hz", "199"])).unwrap();
    let build = verified_build();
    let mut row_f = passing(6_000, 0.20);
    row_f.sample_hz = 199;
    row_f.samples_ratio = 0.7;
    let mut direct_f = passing(6_000, 0.10);
    direct_f.sample_hz = 199;
    direct_f.samples_ratio = 0.7;
    let arm = |a: Arm, f: ArmFigures| ArmOutput {
        arm: a,
        figures: Some(f),
        checks: arm_checks(a, &f, &args.bands(a), args.samples_ratio_band, &[], &[]),
        unprofiled: json!({}),
        profiled: json!({}),
        flamegraph: "f.svg".to_string(),
    };
    let arms = vec![arm(Arm::Row, row_f), arm(Arm::Direct, direct_f)];
    let v = report_json(&args, &host(), &build, &arms);
    assert_eq!(v["ok"], json!(true));
    assert_eq!(v["sample_hz"], json!(199));
    assert_eq!(v["flags"]["sample_hz"], json!(199));
    assert_eq!(v["flags"]["samples_ratio_band"], json!([0.55, 0.80]));
    assert_eq!(v["flags"]["samples_ratio_band_given"], json!(false));
    assert!(v.get("direct_share_below_row").is_none());
    assert_eq!(
        v["direction_not_evaluated"],
        json!([
            "row_samples_ratio 0.700 below MIN_READABLE_SAMPLES_RATIO 0.80",
            "direct_samples_ratio 0.700 below MIN_READABLE_SAMPLES_RATIO 0.80"
        ])
    );
    assert_eq!(v["alloc_share_evaluated_arms"], json!([]));
    for name in ["row_alloc_share_in_band", "direct_alloc_share_in_band"] {
        assert_eq!(report_check(&v, name)["result"], json!("not_evaluated"));
    }
    let row = &v["arms"][0];
    assert_eq!(row["valid"], json!(true));
    assert_eq!(row["readable"], json!(false));
    assert_eq!(v["arms"][1]["readable"], json!(false));
    assert_eq!(row["bands"]["samples_ratio"], json!([0.55, 0.80]));
    let figures = &row["figures"];
    for (key, want) in [
        ("sample_hz", json!(199)),
        ("samples", json!(6_000)),
        ("expected_samples", json!(30_000.0)),
        ("samples_ratio", json!(0.7)),
        ("wall_s", json!(10.0)),
        ("samples_per_wall_s", json!(600.0)),
        ("unattributed_share", json!(0.0)),
        ("alloc_share", json!(0.20)),
        ("leaf_alloc_share", json!(0.05)),
        ("alloc_us_per_line", Value::Null),
    ] {
        assert_eq!(figures[key], want, "{key}");
    }
    let names: Vec<&str> = v["checks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"row_samples_ratio_in_band"));
    assert!(names.contains(&"direct_samples_ratio_in_band"));
    assert_eq!(names.len(), 2 + 6 + 6);

    let text = report_text(&args, &host(), &build, &arms);
    for needle in [
        "sample_hz 199",
        "sample rate Hz",
        "199 x profiled process CPU s",
        "samples / expected                0.700   band [0.55, 0.8]",
        "profiled wall s",
        "samples / wall s                  600.0",
        "allocator share, leaf",
        "allocator us/line          not printed: row_samples_ratio 0.700 below",
        "row_samples_ratio_in_band",
        "direct_samples_ratio_in_band",
        "direction (reported, not checked): not evaluated",
    ] {
        assert!(text.contains(needle), "{needle} missing from:\n{text}");
    }

    // A failed validity check withholds the direction and the allocator
    // µs per line of the arm that failed it.
    let mut bad = row_f;
    bad.samples_ratio = 0.2;
    let arms = vec![arm(Arm::Row, bad), arm(Arm::Direct, direct_f)];
    let v = report_json(&args, &host(), &build, &arms);
    assert_eq!(v["ok"], json!(false));
    assert!(v.get("direct_share_below_row").is_none());
    assert_eq!(
        v["direction_not_evaluated"],
        json!([
            "row_samples_ratio_in_band",
            "row_samples_ratio 0.200 below MIN_READABLE_SAMPLES_RATIO 0.80",
            "direct_samples_ratio 0.700 below MIN_READABLE_SAMPLES_RATIO 0.80"
        ])
    );
    assert_eq!(v["arms"][0]["valid"], json!(false));
    assert_eq!(v["arms"][0]["readable"], json!(false));
    assert_eq!(v["arms"][0]["figures"]["alloc_us_per_line"], Value::Null);
    assert_eq!(v["arms"][1]["figures"]["alloc_us_per_line"], Value::Null);
    let text = report_text(&args, &host(), &build, &arms);
    assert!(text.contains(
        "not evaluated: row_samples_ratio_in_band, row_samples_ratio 0.200 below \
         MIN_READABLE_SAMPLES_RATIO 0.80"
    ));
    assert!(!text.contains("direct_share_below_row"));
    assert!(text.contains(
        "allocator us/line          not printed: row_samples_ratio_in_band, \
         row_samples_ratio 0.200 below MIN_READABLE_SAMPLES_RATIO 0.80"
    ));
    assert_eq!(text.matches("allocator us/line").count(), 2, "{text}");
}

/// The report's entry for check `name`, from the top-level `checks` list.
fn report_check<'a>(v: &'a Value, name: &str) -> &'a Value {
    v["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == json!(name))
        .unwrap_or_else(|| panic!("{name} missing from {v}"))
}

/// The text table's line for check `name`.
fn table_line<'a>(text: &'a str, name: &str) -> &'a str {
    text.lines()
        .find(|l| l.trim_start().starts_with(&format!("{name} ")))
        .unwrap_or_else(|| panic!("{name} missing from:\n{text}"))
}

/// At 997 Hz and samples over expected 0.2 every validity check passes and the
/// arm is still not readable, so its allocator share band is not evaluated:
/// outside the band it does not fail the run, inside it does not pass.
#[test]
fn an_unreadable_arm_s_share_band_is_not_evaluated() {
    let args = args_997();
    let build = verified_build();
    let direct = output(Arm::Direct, passing(30_000, 0.10));

    // (a) The share is outside the row band [0.05, 0.30].
    let row = output(Arm::Row, passing(30_000, 0.50));
    assert!(row.valid() && !row.readable(&build, false));
    let raw = row
        .checks
        .iter()
        .find(|c| c.name == "row_alloc_share_in_band")
        .unwrap();
    assert_eq!(raw.result, CheckResult::Fail, "{raw:?}");
    let arms = [row.clone(), direct.clone()];
    let v = report_json(&args, &host(), &build, &arms);
    assert_eq!(v["ok"], json!(true), "{v}");
    let share = report_check(&v, "row_alloc_share_in_band");
    assert_eq!(share["result"], json!("not_evaluated"));
    assert_eq!(
        share["detail"],
        json!("not evaluated: row_samples_ratio 0.200 below MIN_READABLE_SAMPLES_RATIO 0.80")
    );
    assert_eq!(v["arms"][0]["checks"][3], *share);
    // (e) No arm's share band was evaluated.
    assert_eq!(v["alloc_share_evaluated_arms"], json!([]));
    let text = report_text(&args, &host(), &build, &arms);
    let line = table_line(&text, "row_alloc_share_in_band");
    assert!(
        line.contains(" not evaluated  not evaluated: row_samples_ratio 0.200"),
        "{line}"
    );
    assert!(!text.contains("FAIL"), "{text}");

    // (b) The share is inside the band: still not evaluated, never pass.
    let row = output(Arm::Row, passing(30_000, 0.20));
    let arms = [row, direct];
    let v = report_json(&args, &host(), &build, &arms);
    assert_eq!(v["ok"], json!(true));
    for name in ["row_alloc_share_in_band", "direct_alloc_share_in_band"] {
        assert_eq!(report_check(&v, name)["result"], json!("not_evaluated"));
        let text = report_text(&args, &host(), &build, &arms);
        let line = table_line(&text, name);
        assert!(line.contains(" not evaluated "), "{line}");
        assert!(!line.contains(" pass "), "{line}");
    }
}

/// (c) A readable arm at samples over expected 0.85 whose share is outside
/// its band fails the run; the other arm, below the floor, is not evaluated.
#[test]
fn a_readable_arm_s_share_band_is_evaluated() {
    let args = parse_args(argv(&[
        "--sample-hz",
        "199",
        "--samples-ratio-band",
        "0.10,1.05",
    ]))
    .unwrap();
    let build = verified_build();
    let ratio_band = args.samples_ratio_band;
    let row_f = readable(0.50);
    let mut direct_f = readable(0.10);
    direct_f.samples_ratio = 0.5;
    let mk = |arm: Arm, f: ArmFigures| ArmOutput {
        checks: arm_checks(arm, &f, &args.bands(arm), ratio_band, &[], &[]),
        ..output(arm, f)
    };
    let arms = [mk(Arm::Row, row_f), mk(Arm::Direct, direct_f)];
    assert!(arms[0].readable(&build, false) && !arms[1].readable(&build, false));
    let v = report_json(&args, &host(), &build, &arms);
    assert_eq!(v["ok"], json!(false), "{v}");
    assert_eq!(
        report_check(&v, "row_alloc_share_in_band")["result"],
        json!("fail")
    );
    assert_eq!(
        report_check(&v, "direct_alloc_share_in_band")["result"],
        json!("not_evaluated")
    );
    // (e) Exactly the readable arm's share band was evaluated.
    assert_eq!(v["alloc_share_evaluated_arms"], json!(["row"]));
    let text = report_text(&args, &host(), &build, &arms);
    assert!(
        table_line(&text, "row_alloc_share_in_band").contains(" FAIL "),
        "{text}"
    );
}

/// (d) A refused frame-pointer build makes an arm at samples over expected
/// 0.85 unreadable: its share band, its allocator µs per line and the
/// direction are all withheld.
#[test]
fn a_refused_build_check_makes_a_readable_ratio_arm_unreadable() {
    let args = args_199_readable();
    let build = build_checks(true, &FramePointerCheck::Refused("1519".to_string()));
    let arms = [
        output_199(Arm::Row, readable(0.20)),
        output_199(Arm::Direct, readable(0.10)),
    ];
    assert!(arms.iter().all(ArmOutput::valid));
    assert!(!arms[0].readable(&build, false) && !arms[1].readable(&build, false));
    assert_eq!(
        arms[0].unreadable_reasons(&build, false),
        vec!["frame_pointers"]
    );
    let v = report_json(&args, &host(), &build, &arms);
    for (i, name) in ["row_alloc_share_in_band", "direct_alloc_share_in_band"]
        .into_iter()
        .enumerate()
    {
        let share = report_check(&v, name);
        assert_eq!(share["result"], json!("not_evaluated"), "{name}");
        assert_eq!(share["detail"], json!("not evaluated: frame_pointers"));
        assert_eq!(v["arms"][i]["readable"], json!(false));
        assert_eq!(v["arms"][i]["figures"]["alloc_us_per_line"], Value::Null);
    }
    assert!(v.get("direct_share_below_row").is_none());
    assert_eq!(v["direction_not_evaluated"], json!(["frame_pointers"]));
    assert_eq!(v["alloc_share_evaluated_arms"], json!([]));
    // The refused build check is the only failure.
    assert_eq!(v["ok"], json!(false));
    let failed: Vec<&Value> = v["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["result"] == json!("fail"))
        .map(|c| &c["name"])
        .collect();
    assert_eq!(failed, vec![&json!("frame_pointers")]);
    let text = report_text(&args, &host(), &build, &arms);
    assert!(
        text.contains("allocator us/line          not printed: frame_pointers"),
        "{text}"
    );
    assert!(text.contains("not evaluated: frame_pointers"), "{text}");
}

fn unverifiable_build() -> Vec<AllocCheck> {
    build_checks(
        true,
        &FramePointerCheck::Unverifiable("host is not x86_64".to_string()),
    )
}

#[test]
fn an_unverifiable_frame_pointer_check_is_not_evaluated() {
    let build = unverifiable_build();
    let fp = build.iter().find(|c| c.name == "frame_pointers").unwrap();
    assert_eq!(fp.result, CheckResult::NotEvaluated);
    assert_eq!(fp.result.json_name(), "not_evaluated");
    assert_eq!(fp.detail, "not evaluated: host is not x86_64");
    assert!(!build.iter().any(AllocCheck::failed));
}

#[test]
fn the_unverified_frame_pointers_flag_parses_and_takes_no_value() {
    assert!(
        !parse_args(argv(&[]))
            .unwrap()
            .allow_unverified_frame_pointers
    );
    assert!(
        parse_args(argv(&["--allow-unverified-frame-pointers"]))
            .unwrap()
            .allow_unverified_frame_pointers
    );
    assert!(parse_args(argv(&["--allow-unverified-frame-pointers", "true"])).is_err());
}

/// An unverified build is not readable unless the flag is given, and the
/// unevaluated check alone does not fail the run.
#[test]
fn an_unverifiable_frame_pointer_check_is_not_evaluated_and_blocks_reading() {
    let build = unverifiable_build();
    let arms = [
        output_199(Arm::Row, readable(0.20)),
        output_199(Arm::Direct, readable(0.10)),
    ];
    assert!(arms.iter().all(ArmOutput::valid));

    // Flag off.
    let off = args_199_readable();
    assert!(!arms[0].readable(&build, false) && !arms[1].readable(&build, false));
    assert_eq!(
        arms[0].unreadable_reasons(&build, false),
        vec!["frame_pointers not evaluated"]
    );
    let v = report_json(&off, &host(), &build, &arms);
    assert_eq!(v["frame_pointers_verified"], json!(false));
    assert_eq!(v["flags"]["allow_unverified_frame_pointers"], json!(false));
    assert_eq!(
        report_check(&v, "frame_pointers")["result"],
        json!("not_evaluated")
    );
    for (i, name) in ["row_alloc_share_in_band", "direct_alloc_share_in_band"]
        .into_iter()
        .enumerate()
    {
        let share = report_check(&v, name);
        assert_eq!(share["result"], json!("not_evaluated"), "{name}");
        assert_eq!(
            share["detail"],
            json!("not evaluated: frame_pointers not evaluated")
        );
        assert_eq!(v["arms"][i]["readable"], json!(false));
        assert_eq!(v["arms"][i]["figures"]["alloc_us_per_line"], Value::Null);
    }
    assert!(v.get("direct_share_below_row").is_none());
    assert_eq!(
        v["direction_not_evaluated"],
        json!(["frame_pointers not evaluated"])
    );
    assert_eq!(v["alloc_share_evaluated_arms"], json!([]));
    // The only non-pass checks are not evaluated ones: the exit code stays 0.
    assert!(alloc_bench::report_ok(&alloc_bench::all_checks(
        &build, &arms, false
    )));
    assert_eq!(v["ok"], json!(true));
    let text = report_text(&off, &host(), &build, &arms);
    assert_eq!(
        text.matches("build not verified").count(),
        1,
        "one line: {text}"
    );
    assert!(
        table_line(&text, "row_alloc_share_in_band")
            .contains("not evaluated: frame_pointers not evaluated"),
        "{text}"
    );
    assert!(
        text.contains("allocator us/line          not printed: frame_pointers not evaluated"),
        "{text}"
    );

    // Flag on.
    let mut on = args_199_readable();
    on.allow_unverified_frame_pointers = true;
    assert!(arms[0].readable(&build, true) && arms[1].readable(&build, true));
    let v = report_json(&on, &host(), &build, &arms);
    assert_eq!(v["frame_pointers_verified"], json!(false));
    assert_eq!(v["flags"]["allow_unverified_frame_pointers"], json!(true));
    assert_eq!(
        report_check(&v, "frame_pointers")["result"],
        json!("not_evaluated")
    );
    for (i, name) in ["row_alloc_share_in_band", "direct_alloc_share_in_band"]
        .into_iter()
        .enumerate()
    {
        assert_eq!(report_check(&v, name)["result"], json!("pass"), "{name}");
        assert_eq!(v["arms"][i]["readable"], json!(true));
    }
    assert_eq!(v["direct_share_below_row"], json!(true));
    assert_eq!(v["alloc_share_evaluated_arms"], json!(["row", "direct"]));
    assert_eq!(v["ok"], json!(true));
    let text = report_text(&on, &host(), &build, &arms);
    assert_eq!(text.matches("build not verified").count(), 1, "{text}");
    assert!(
        table_line(&text, "row_alloc_share_in_band").contains(" pass "),
        "{text}"
    );
    assert!(
        !table_line(&text, "row_alloc_share_in_band").contains("frame_pointers"),
        "{text}"
    );
    assert!(
        text.contains("allocator us/line                 4.000"),
        "{text}"
    );
    assert!(text.contains("direct_share_below_row true"), "{text}");

    // A verified build prints no such line and reports true.
    let verified = verified_build();
    let v = report_json(&off, &host(), &verified, &arms);
    assert_eq!(v["frame_pointers_verified"], json!(true));
    assert!(!report_text(&off, &host(), &verified, &arms).contains("build not verified"));
}

/// The flag exempts only a frame-pointer check that was not evaluated.
#[test]
fn the_unverified_frame_pointers_flag_does_not_unblock_a_refused_build() {
    let refused = build_checks(true, &FramePointerCheck::Refused("1519".to_string()));
    let arm = output_199(Arm::Row, readable(0.20));
    assert!(!arm.readable(&refused, true));
    assert_eq!(
        arm.unreadable_reasons(&refused, true),
        vec!["frame_pointers"]
    );
    assert_eq!(
        direction(&refused, std::slice::from_ref(&arm), true),
        Direction::NotEvaluated(vec![
            "frame_pointers".to_string(),
            "direct arm not run".to_string()
        ])
    );
    // A failed profiling_feature check is not exempted either.
    let off = build_checks(
        false,
        &FramePointerCheck::Unverifiable("host is not x86_64".to_string()),
    );
    assert_eq!(
        arm.unreadable_reasons(&off, true),
        vec!["profiling_feature"]
    );
}

/// One small profiled run through the bench's probe: the sample count passes
/// two sanity bounds against 997 times the window's process CPU, the probe
/// records the sampler's wall time, and the innermost attributed frames
/// include Ravel's own code, which pins the frame order (outermost first,
/// every leaf would be a thread entry).
#[cfg(feature = "profiling")]
#[test]
fn a_small_profiled_run_returns_a_leaf_share_of_ravel_frames() {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use alloc_bench::ProfileProbe;
    use alloc_bench::logs_ingest_cpu::{
        Fixture, FixtureBuilds, FixtureConfig, RunConfig, now_ns, run,
    };
    use ravel_bench::profiling::frame_is_allocator;

    let mut config = FixtureConfig::cluster_shape(0x5195, 20_000, 0);
    config.bands.cpu_remainder_us_per_line = None;
    config.base_ts_ns = now_ns() - config.ts_span_ns - 10 * 60 * 1_000_000_000;
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&config, &builds).unwrap();

    let leaves: Arc<Mutex<BTreeMap<String, u64>>> = Arc::default();
    let seen = leaves.clone();
    let path = std::env::temp_dir().join(format!(
        "ravel-bench-logs-ingest-alloc-{}.svg",
        std::process::id()
    ));
    let probe = Arc::new(ProfileProbe::with_classifier(
        "logs_ingest_alloc_test",
        path.clone(),
        997,
        Box::new(move |leaf: &str| {
            *seen.lock().unwrap().entry(leaf.to_string()).or_default() += 1;
            frame_is_allocator(leaf)
        }),
    ));
    let cfg = RunConfig {
        clients: 1,
        rows_per_object_band: (1.0, 1_000_000.0),
        replay_requests: 4,
        probe: Some(probe.clone()),
        ..RunConfig::default()
    };
    let report = run(&fixture, &builds, &cfg).unwrap();
    let _ = std::fs::remove_file(&path);
    let leaf = probe.leaf().expect("the profiled window returns a share");
    let expected = 997.0 * report.process_cpu_ns as f64 / 1e9;
    let ratio = leaf.total as f64 / expected;
    // Sanity bounds, not a measured band: a sampler that double counts
    // delivers more than 1.10 of the expected samples, and one that
    // delivered almost nothing delivers 0.05 or less.
    assert!(
        ratio <= 1.10 && ratio > 0.05,
        "{} samples against {expected:.0} expected: {leaf:?}",
        leaf.total
    );
    let wall_ns = probe.wall_ns().expect("the probe records the wall time");
    assert!(
        wall_ns <= report.wall_ns + 1_000_000_000 && wall_ns * 2 >= report.wall_ns,
        "sampler wall {wall_ns} ns against the window's {} ns",
        report.wall_ns
    );
    let leaves = leaves.lock().unwrap();
    let ravel: u64 = leaves
        .iter()
        .filter(|(name, _)| name.contains("ravel_") || name.contains("logs_ingest_alloc"))
        .map(|(_, n)| n)
        .sum();
    assert!(
        ravel > 0,
        "no innermost frame from Ravel's crates among {} distinct leaves: {:?}",
        leaves.len(),
        leaves.iter().take(20).collect::<Vec<_>>()
    );
    assert!(leaf.matched <= leaf.frame_matched && leaf.frame_matched <= leaf.total);
    assert!(leaf.unattributed <= leaf.total);
}
