//! Byte checks of the run-form flush input prototype (issue #3853): R,
//! RUN-A and RUN-B write the object `push_columnar` writes, on the edge
//! fixture, on random flushes, and on small cluster-shape flushes and their
//! bypass shapes.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "../benches/common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

#[path = "../benches/common/flush_runs.rs"]
#[allow(dead_code)]
mod flush_runs;

use flush_runs::{
    Arm, RunCounts, byte_check, churn_shape, edge_rows, fuzz_rows, many_stream_rows, shard_flushes,
    sparse_shape,
};
use logs_ingest_cpu::{Fixture, FixtureBuilds, FixtureConfig, now_ns};

/// The edge fixture's runs, counted by hand from `edge_rows`:
///
/// - stream a, 6 rows, 83 attribute entries: `k`, `two` as Str, `two` as I64,
///   `nan`, `flag` and `raw` are constant on every row. `dup`'s first
///   occurrence is `x` except on the reversed row, `f` flips between 0.0
///   and -0.0, `gap` is absent on one row, `var` varies, and `list` and `lb`
///   lead with a nested value: 6 x 6 = 36 run cells.
/// - stream b, 3 rows, 3 entries: too short.
/// - stream c, 5 rows, 15 entries: `k` only; `d2`'s first occurrence varies:
///   5 run cells.
/// - stream d, 4 rows, 12 entries: all 3 attributes: 12 run cells.
const EDGE_COUNTS: RunCounts = RunCounts {
    rows: 18,
    attr_cells: 113,
    run_cells: 53,
    runs: 3,
    sets: 3,
};

#[test]
fn edge_fixture_writes_identical_bytes_and_the_expected_runs() {
    let rows = edge_rows();
    byte_check(&rows, 1).expect("every arm writes push_columnar's object");
    for arm in [Arm::RunA, Arm::RunB, Arm::RunBCapped] {
        let out = arm.run(&rows, 1).expect("arm runs");
        assert_eq!(out.counts, EDGE_COUNTS, "{}", arm.name());
    }
}

#[test]
fn random_flushes_write_identical_bytes() {
    let mut with_runs = 0;
    for seed in 0..400 {
        let rows = fuzz_rows(seed);
        byte_check(&rows, seed).unwrap_or_else(|e| panic!("seed {seed}: {e:#}"));
        let a = Arm::RunA.run(&rows, seed).expect("RUN-A runs").counts;
        let b = Arm::RunB.run(&rows, seed).expect("RUN-B runs").counts;
        assert_eq!(a, b, "seed {seed}: the two classifications differ");
        with_runs += usize::from(b.runs > 0);
    }
    // Non-vacuity: most random flushes must form at least one run.
    assert!(
        with_runs > 200,
        "only {with_runs} of 400 flushes formed a run"
    );
}

/// Cluster-shape requests over 160 of the 5,000 streams, so each stream of a
/// shard's flush has about 12 rows.
fn small_cluster_flushes() -> Vec<Vec<ravel_otlp::NormalizedLogRecord>> {
    let config = FixtureConfig {
        stream_subset: Some(160),
        ..FixtureConfig::cluster_shape(7, 8_000, now_ns() - 30 * 60 * 1_000_000_000)
    };
    let fixture = Fixture::build(&config, &FixtureBuilds::default()).expect("fixture");
    let flushes = shard_flushes(&fixture, 0, 450, 2).expect("flushes");
    assert_eq!(flushes.len(), 2);
    flushes
}

#[test]
fn cluster_flushes_form_runs_and_write_identical_bytes() {
    for (i, rows) in small_cluster_flushes().iter().enumerate() {
        byte_check(rows, i as u64).expect("cluster flush");
        let counts = Arm::RunB.run(rows, i as u64).expect("RUN-B").counts;
        assert!(counts.runs > 0, "flush {i} formed no run");
        // Host and app constants are 3 + 18 to 26 of 25 to 35 attributes.
        let share = counts.run_share();
        assert!(
            (0.5..0.95).contains(&share),
            "flush {i}: run share {share:.3} outside [0.5, 0.95)"
        );
    }
}

/// 300 streams of 4 rows: 300 runs qualify, and ADR-3853 R6's starting cap
/// allows max(256, ceil(256 x 1,200 / 8,192)) = 256 sets, so the capped arm
/// keeps 256 runs and leaves 44 cell-form, with the same bytes.
#[test]
fn set_cap_leaves_runs_past_it_cell_form_with_identical_bytes() {
    let rows = many_stream_rows(300, 4);
    byte_check(&rows, 3).expect("every arm writes push_columnar's object");
    let full = Arm::RunB.run(&rows, 3).expect("RUN-B").counts;
    let capped = Arm::RunBCapped.run(&rows, 3).expect("RUN-B-CAP").counts;
    assert_eq!(
        (full.runs, full.sets, full.run_cells),
        (300, 300, 300 * 4 * 2)
    );
    assert_eq!(
        (capped.runs, capped.sets, capped.run_cells),
        (256, 256, 256 * 4 * 2)
    );
}

#[test]
fn bypass_shapes_form_no_runs_and_write_identical_bytes() {
    for (i, rows) in small_cluster_flushes().iter().enumerate() {
        for (name, shaped) in [("sparse", sparse_shape(rows)), ("churn", churn_shape(rows))] {
            byte_check(&shaped, i as u64).unwrap_or_else(|e| panic!("{name} {i}: {e:#}"));
            for arm in [Arm::RunA, Arm::RunB, Arm::RunBCapped] {
                let counts = arm.run(&shaped, i as u64).expect("arm").counts;
                assert_eq!(counts.runs, 0, "{name} flush {i}, {}", arm.name());
            }
        }
    }
}
