//! Argument parsing, band scaling and checks of the allocator share bench
//! (issue #5195), and, under the `profiling` feature, one small profiled run.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "../benches/logs_ingest_alloc.rs"]
#[allow(dead_code)]
mod alloc_bench;

use alloc_bench::logs_ingest_cpu::RequestShape;
use alloc_bench::{
    Arm, ArmBands, ArmFigures, BAND_LINES, DIRECT_ALLOC_SHARE_BAND, DIRECT_SAMPLES_BAND,
    ROW_ALLOC_SHARE_BAND, ROW_SAMPLES_BAND, arm_checks, arm_figures, build_checks, direction_held,
    parse_args, scaled_samples_band,
};
use ravel_bench::profiling::{FramePointerCheck, LeafShare, MAX_UNATTRIBUTED_SHARE};

fn argv(args: &[&str]) -> Vec<String> {
    args.iter().map(|a| a.to_string()).collect()
}

#[test]
fn defaults_are_both_arms_and_the_pre_registered_bands() {
    let a = parse_args(argv(&[])).unwrap();
    assert_eq!(a.shape, RequestShape::Cluster);
    assert_eq!(a.lines, 2_000_000);
    assert_eq!(a.seed, 0x4956);
    assert_eq!(a.arms, vec![Arm::Row, Arm::Direct]);
    assert_eq!(a.row.samples, (25_000.0, 50_000.0));
    assert_eq!(a.row.alloc_share, (0.05, 0.30));
    assert_eq!(a.direct.samples, (15_000.0, 50_000.0));
    assert_eq!(a.direct.alloc_share, (0.03, 0.30));
    assert!(!a.row.samples_given && !a.row.alloc_share_given);
    assert!(!a.direct.samples_given && !a.direct.alloc_share_given);
    assert_eq!(ROW_SAMPLES_BAND, (25_000.0, 50_000.0));
    assert_eq!(ROW_ALLOC_SHARE_BAND, (0.05, 0.30));
    assert_eq!(DIRECT_SAMPLES_BAND, (15_000.0, 50_000.0));
    assert_eq!(DIRECT_ALLOC_SHARE_BAND, (0.03, 0.30));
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
        "--samples-band",
        "1,2",
        "--alloc-share-band",
        "0.1,0.2",
        "--direct-samples-band",
        "3,4",
        "--direct-alloc-share-band",
        "0.01,0.02",
    ]))
    .unwrap();
    assert_eq!(a.shape, RequestShape::Grouped);
    assert_eq!(a.lines, 500_000);
    assert_eq!(a.seed, 7);
    assert_eq!(a.arms, vec![Arm::Direct]);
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
    ] {
        assert!(parse_args(argv(bad)).is_err(), "{bad:?} should be refused");
    }
}

#[test]
fn default_samples_bands_scale_with_lines_and_given_ones_do_not() {
    assert_eq!(BAND_LINES, 2_000_000);
    assert_eq!(
        scaled_samples_band((25_000.0, 50_000.0), 500_000),
        (6_250.0, 12_500.0)
    );
    let a = parse_args(argv(&["--lines", "4000000"])).unwrap();
    assert_eq!(a.row.samples, (50_000.0, 100_000.0));
    assert_eq!(a.direct.samples, (30_000.0, 100_000.0));
    // Share bands do not scale.
    assert_eq!(a.row.alloc_share, (0.05, 0.30));
    let a = parse_args(argv(&["--lines", "1000000", "--samples-band", "10,20"])).unwrap();
    assert_eq!(a.row.samples, (10.0, 20.0));
    assert_eq!(a.direct.samples, (7_500.0, 25_000.0));
}

/// A report inside every default band of both arms.
fn passing(samples: u64, share: f64) -> ArmFigures {
    ArmFigures {
        samples,
        expected_samples: samples as f64,
        samples_ratio: 1.0,
        unattributed_share: 0.0,
        alloc_share: share,
        unprofiled_cpu_us_per_line: 20.0,
        profiled_cpu_us_per_line: 22.0,
        alloc_us_per_line: share * 20.0,
    }
}

fn failed_names(arm: Arm, f: &ArmFigures, b: &ArmBands) -> Vec<String> {
    arm_checks(arm, f, b, &[], &[])
        .into_iter()
        .filter(|c| !c.ok)
        .map(|c| c.name)
        .collect()
}

#[test]
fn each_band_and_the_unattributed_maximum_fail_their_check_for_each_arm() {
    let defaults = parse_args(argv(&[])).unwrap();
    for arm in [Arm::Row, Arm::Direct] {
        let b = defaults.bands(arm);
        let a = arm.name();
        let ok = passing(30_000, 0.10);
        assert!(failed_names(arm, &ok, &b).is_empty(), "{arm:?}");
        assert_eq!(arm_checks(arm, &ok, &b, &[], &[]).len(), 5);

        let mut f = ok;
        f.alloc_share = b.alloc_share.1 + 0.01;
        assert_eq!(
            failed_names(arm, &f, &b),
            vec![format!("{a}_alloc_share_in_band")]
        );
        f.alloc_share = b.alloc_share.0 - 0.01;
        assert_eq!(
            failed_names(arm, &f, &b),
            vec![format!("{a}_alloc_share_in_band")]
        );

        let mut f = ok;
        f.samples = b.samples.1 as u64 + 1;
        assert_eq!(
            failed_names(arm, &f, &b),
            vec![format!("{a}_samples_in_band")]
        );
        f.samples = b.samples.0 as u64 - 1;
        assert_eq!(
            failed_names(arm, &f, &b),
            vec![format!("{a}_samples_in_band")]
        );

        let mut f = ok;
        f.unattributed_share = MAX_UNATTRIBUTED_SHARE + 0.001;
        assert_eq!(
            failed_names(arm, &f, &b),
            vec![format!("{a}_unattributed_share_max")]
        );
        f.unattributed_share = MAX_UNATTRIBUTED_SHARE;
        assert!(failed_names(arm, &f, &b).is_empty());

        let names: Vec<String> = arm_checks(arm, &ok, &b, &["lines_stored_equals_sent"], &[])
            .into_iter()
            .filter(|c| !c.ok)
            .map(|c| c.name)
            .collect();
        assert_eq!(names, vec![format!("{a}_profiled_harness_checks")]);
        let names: Vec<String> = arm_checks(arm, &ok, &b, &[], &["http_failures_zero"])
            .into_iter()
            .filter(|c| !c.ok)
            .map(|c| c.name)
            .collect();
        assert_eq!(names, vec![format!("{a}_unprofiled_harness_checks")]);
    }
}

#[test]
fn figures_follow_the_leaf_share_and_the_unprofiled_cpu() {
    let leaf = LeafShare {
        matched: 3_000,
        unattributed: 100,
        total: 20_000,
    };
    // 20 s of profiled process CPU at 997 Hz is 19,940 expected samples.
    let f = arm_figures(leaf, 20_000_000_000, 11.0, 10.0);
    assert_eq!(f.samples, 20_000);
    assert_eq!(f.expected_samples.to_bits(), 19_940.0f64.to_bits());
    assert_eq!(
        f.samples_ratio.to_bits(),
        (20_000.0f64 / 19_940.0).to_bits()
    );
    assert_eq!(f.alloc_share.to_bits(), 0.15f64.to_bits());
    assert_eq!(f.unattributed_share.to_bits(), 0.005f64.to_bits());
    assert_eq!(f.alloc_us_per_line.to_bits(), (0.15f64 * 10.0).to_bits());
    assert_eq!(f.profiled_cpu_us_per_line.to_bits(), 11.0f64.to_bits());
    let empty = arm_figures(LeafShare::default(), 0, 0.0, 0.0);
    assert_eq!(empty.samples_ratio.to_bits(), 0.0f64.to_bits());
}

#[test]
fn build_checks_refuse_a_missing_feature_and_a_frame_pointer_refusal() {
    let verified = FramePointerCheck::Verified {
        count: 9_000,
        exe: "x".to_string(),
    };
    assert!(build_checks(true, &verified).iter().all(|c| c.ok));
    let off = build_checks(false, &verified);
    assert_eq!(
        off.iter()
            .filter(|c| !c.ok)
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["profiling_feature"]
    );
    let refused = build_checks(true, &FramePointerCheck::Refused("1519".to_string()));
    assert_eq!(
        refused
            .iter()
            .filter(|c| !c.ok)
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["frame_pointers"]
    );
}

#[test]
fn direction_is_direct_below_row() {
    assert!(direction_held(&passing(1, 0.20), &passing(1, 0.10)));
    assert!(!direction_held(&passing(1, 0.10), &passing(1, 0.10)));
    assert!(!direction_held(&passing(1, 0.10), &passing(1, 0.20)));
}

/// One small profiled run through the bench's probe: the sample count is
/// within a factor of two of its measured ratio to 997 times the window's
/// process CPU, and the
/// innermost attributed frames include Ravel's own code, which pins the frame
/// order (outermost first, every leaf would be a thread entry).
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
    // Measured at 0.47 to 0.48 on an amd64 executor, unoptimised, with 3 s
    // of CPU over 22 s of wall. Sampler overhead does not explain the gap
    // (the unprofiled repetition used within 3% of the same CPU) and the
    // blocklisted libraries only about 5 points of it (0.53 without them).
    // The floor is half the measured ratio.
    assert!(
        (0.24..=2.0).contains(&ratio),
        "{} samples against {expected:.0} expected: {leaf:?}",
        leaf.total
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
    assert!(leaf.matched <= leaf.total && leaf.unattributed <= leaf.total);
}
