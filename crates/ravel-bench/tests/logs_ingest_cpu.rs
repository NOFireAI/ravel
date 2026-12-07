//! Fixture shape and run checks of the in-process logs ingest CPU bench
//! (issue #4956), at a size the gate runs in seconds.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "../benches/common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

use std::collections::{HashMap, HashSet};

use logs_ingest_cpu::{
    ATTRS_PER_LINE, BODY_MAX_BYTES, BODY_MIN_BYTES, Check, EXPECTED_STAGES, Fixture, FixtureBuilds,
    FixtureConfig, Mode, RunConfig, RunReport, TENANT, TestHooks, checks, now_ns, run,
};
use opentelemetry_proto::tonic::common::v1::any_value;
use ravel_logseg::LogStreamId;
use ravel_otlp::LogIngestLimits;
use ravel_server::ipcrypt::IpcryptPolicy;
use ravel_types::TenantId;

const SHARDS: u32 = 4;
const STREAMS: usize = 40;

fn small(seed: u64) -> FixtureConfig {
    FixtureConfig {
        seed,
        requests: 8,
        records_per_request: 200,
        streams: STREAMS,
        streams_per_request: 10,
        shards: SHARDS,
        gzip: false,
        base_ts_ns: now_ns() - 30 * 60 * 1_000_000_000,
        ts_span_ns: 60 * 1_000_000_000,
        only_shard: None,
        one_stream: false,
    }
}

fn small_run(mode: Mode, hooks: TestHooks) -> RunConfig {
    RunConfig {
        clients: 4,
        mode,
        rows_per_object_band: (1.0, 1_000_000.0),
        replay_requests: 4,
        hooks,
        ..RunConfig::default()
    }
}

fn failed(report: &RunReport) -> Vec<&'static str> {
    checks(report)
        .into_iter()
        .filter(|c| !c.ok)
        .map(|c: Check| c.name)
        .collect()
}

/// Per-request shape and the streams each shard receives, measured through
/// the server's own normalization and shard function.
struct Shape {
    resource_logs_per_request: HashSet<usize>,
    lines_per_request: Vec<usize>,
    attrs_per_line: HashSet<usize>,
    body_lens: (usize, usize),
    severities: HashSet<String>,
    streams_per_shard: HashMap<u32, HashSet<LogStreamId>>,
    ts_increasing_per_stream: bool,
}

fn measure(fixture: &Fixture) -> Shape {
    let rules = IpcryptPolicy::disabled()
        .rules_for(&TenantId::new(TENANT))
        .expect("rules");
    let mut shape = Shape {
        resource_logs_per_request: HashSet::new(),
        lines_per_request: Vec::new(),
        attrs_per_line: HashSet::new(),
        body_lens: (usize::MAX, 0),
        severities: HashSet::new(),
        streams_per_shard: HashMap::new(),
        ts_increasing_per_stream: true,
    };
    let mut last_ts: HashMap<LogStreamId, i64> = HashMap::new();
    for i in 0..fixture.bodies.len() {
        let req = fixture.decode_request(i).expect("decode");
        shape
            .resource_logs_per_request
            .insert(req.resource_logs.len());
        let mut lines = 0;
        for rl in &req.resource_logs {
            let resource = rl.resource.as_ref().map_or(0, |r| r.attributes.len());
            for sl in &rl.scope_logs {
                let scope = sl.scope.as_ref().map_or(0, |s| s.attributes.len());
                for rec in &sl.log_records {
                    lines += 1;
                    shape
                        .attrs_per_line
                        .insert(resource + scope + rec.attributes.len());
                    shape.severities.insert(rec.severity_text.clone());
                    if let Some(any_value::Value::StringValue(b)) =
                        rec.body.as_ref().and_then(|b| b.value.as_ref())
                    {
                        shape.body_lens.0 = shape.body_lens.0.min(b.len());
                        shape.body_lens.1 = shape.body_lens.1.max(b.len());
                    }
                }
            }
        }
        shape.lines_per_request.push(lines);
        let out = ravel_otlp::normalize_logs(req, &LogIngestLimits::default(), &rules, now_ns());
        assert!(out.rejected.is_empty(), "request {i} rejected records");
        for rec in out.records {
            let shard = ravel_types::shard_for_log(&rec.stream_id, fixture.config.shards);
            shape
                .streams_per_shard
                .entry(shard)
                .or_default()
                .insert(rec.stream_id);
            if let Some(prev) = last_ts.insert(rec.stream_id, rec.ts_ns) {
                shape.ts_increasing_per_stream &= rec.ts_ns > prev;
            }
        }
    }
    shape
}

#[test]
fn fixture_has_the_configured_shape() {
    let config = small(7);
    let fixture = Fixture::build(&config, &FixtureBuilds::default()).expect("fixture");
    let shape = measure(&fixture);
    assert_eq!(fixture.bodies.len(), 8, "requests");
    assert_eq!(shape.resource_logs_per_request, HashSet::from([10]));
    assert_eq!(shape.lines_per_request, vec![200; 8], "lines per request");
    assert_eq!(fixture.lines_total(), 1_600);
    assert_eq!(shape.attrs_per_line, HashSet::from([ATTRS_PER_LINE]));
    assert_eq!(ATTRS_PER_LINE, 38);
    assert!(
        shape.body_lens.0 >= BODY_MIN_BYTES && shape.body_lens.1 <= BODY_MAX_BYTES,
        "body lengths {:?}",
        shape.body_lens
    );
    assert!(shape.severities.len() <= 5 && shape.severities.len() >= 4);
    let per_shard: Vec<usize> = (0..SHARDS)
        .map(|s| shape.streams_per_shard.get(&s).map_or(0, HashSet::len))
        .collect();
    assert_eq!(
        per_shard,
        vec![STREAMS / SHARDS as usize; SHARDS as usize],
        "streams per shard"
    );
    assert!(
        shape.ts_increasing_per_stream,
        "timestamps increase within each stream"
    );
}

#[test]
fn fixture_is_deterministic_for_a_seed() {
    let builds = FixtureBuilds::default();
    let mut config = small(11);
    config.base_ts_ns = 1_700_000_000_000_000_000;
    let a = Fixture::build(&config, &builds).expect("a");
    let b = Fixture::build(&config, &builds).expect("b");
    assert!(a.bodies == b.bodies, "same seed, same bytes");
    let c = Fixture::build(&small_seed(config.clone(), 12), &builds).expect("c");
    assert!(a.bodies != c.bodies, "another seed, other bytes");
    assert_eq!(builds.count(), 3);
}

fn small_seed(mut config: FixtureConfig, seed: u64) -> FixtureConfig {
    config.seed = seed;
    config
}

#[test]
fn gzip_fixture_decodes_to_the_same_requests() {
    let builds = FixtureBuilds::default();
    let mut config = small(5);
    config.requests = 2;
    let plain = Fixture::build(&config, &builds).expect("plain");
    config.gzip = true;
    let gz = Fixture::build(&config, &builds).expect("gzip");
    for i in 0..2 {
        assert_eq!(
            plain.decode_request(i).expect("plain"),
            gz.decode_request(i).expect("gzip")
        );
        assert!(gz.bodies[i].len() < plain.bodies[i].len());
    }
}

#[test]
fn small_buffered_run_passes_every_check() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(1), &builds).expect("fixture");
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    assert_eq!(failed(&report), Vec::<&str>::new(), "{report:#?}");
    assert_eq!(report.lines_stored, 1_600);
    assert_eq!(report.streams_stored, STREAMS);
    assert_eq!(report.streams_per_shard, vec![10; 4]);
    let names: Vec<&str> = report.stages.iter().map(|s| s.name).collect();
    assert_eq!(names, EXPECTED_STAGES.to_vec());
    assert!(report.process_cpu_ns > 0);
}

#[test]
fn small_strict_gzip_run_with_declared_columns_passes_every_check() {
    let builds = FixtureBuilds::default();
    let mut config = small(2);
    config.gzip = true;
    let fixture = Fixture::build(&config, &builds).expect("fixture");
    let mut cfg = small_run(Mode::Strict, TestHooks::default());
    cfg.declare_typed_columns = true;
    let report = run(&fixture, &builds, &cfg).expect("run");
    assert_eq!(failed(&report), Vec::<&str>::new(), "{report:#?}");
}

#[test]
fn a_dropped_line_fails_the_lines_check() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(3), &builds).expect("fixture");
    let hooks = TestHooks {
        drop_one_line: true,
        ..TestHooks::default()
    };
    let report = run(&fixture, &builds, &small_run(Mode::Buffered, hooks)).expect("run");
    assert_eq!(report.lines_stored, report.lines_sent - 1);
    assert_eq!(failed(&report), vec!["lines_stored_equals_sent"]);
}

#[test]
fn a_store_that_loses_one_commit_fails_the_lines_check() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(4), &builds).expect("fixture");
    let hooks = TestHooks {
        lose_one_commit: true,
        ..TestHooks::default()
    };
    let report = run(&fixture, &builds, &small_run(Mode::Buffered, hooks)).expect("run");
    assert!(report.lines_stored < report.lines_sent);
    assert!(failed(&report).contains(&"lines_stored_equals_sent"));
}

#[test]
fn a_fixture_built_inside_the_timer_fails_the_check() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(6), &builds).expect("fixture");
    let hooks = TestHooks {
        build_fixture_in_timer: true,
        ..TestHooks::default()
    };
    let report = run(&fixture, &builds, &small_run(Mode::Buffered, hooks)).expect("run");
    assert_eq!(report.fixture_builds_in_timed_region, 1);
    assert_eq!(failed(&report), vec!["fixture_builds_outside_timer"]);
}

#[test]
fn a_one_stream_fixture_fails_the_shape_and_the_stream_check() {
    let builds = FixtureBuilds::default();
    let mut config = small(8);
    config.one_stream = true;
    let fixture = Fixture::build(&config, &builds).expect("fixture");
    let streams: usize = measure(&fixture)
        .streams_per_shard
        .values()
        .map(HashSet::len)
        .sum();
    assert_eq!(streams, 1);
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    let failed = failed(&report);
    assert!(failed.contains(&"streams_equal_configured"), "{failed:?}");
    assert!(failed.contains(&"shards_equal_configured"), "{failed:?}");
}

#[test]
fn a_one_shard_fixture_fails_the_shape_and_the_shard_check() {
    let builds = FixtureBuilds::default();
    let mut config = small(9);
    config.only_shard = Some(0);
    let fixture = Fixture::build(&config, &builds).expect("fixture");
    let shape = measure(&fixture);
    assert_eq!(
        shape.streams_per_shard.keys().copied().collect::<Vec<_>>(),
        vec![0]
    );
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    assert_eq!(report.shards_with_data, 1);
    assert_eq!(failed(&report), vec!["shards_equal_configured"]);
}

#[test]
fn a_stage_missing_or_repeated_fails_the_stage_check() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(10), &builds).expect("fixture");
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    assert!(failed(&report).is_empty());

    let mut repeated = report.clone();
    repeated.stages.push(repeated.stages[0].clone());
    assert_eq!(failed(&repeated), vec!["stage_figures_once"]);

    let mut missing = report.clone();
    missing.stages.retain(|s| s.name != "encode");
    assert_eq!(failed(&missing), vec!["stage_figures_once"]);

    let mut empty = report.clone();
    if let Some(s) = empty.stages.iter_mut().find(|s| s.name == "put") {
        s.samples = 0;
    }
    assert_eq!(failed(&empty), vec!["stage_figures_once"]);
}

#[test]
fn rows_per_object_outside_the_band_fails() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(12), &builds).expect("fixture");
    let mut cfg = small_run(Mode::Buffered, TestHooks::default());
    cfg.rows_per_object_band = logs_ingest_cpu::DEFAULT_ROWS_PER_OBJECT_BAND;
    let report = run(&fixture, &builds, &cfg).expect("run");
    assert!(report.rows_per_object() < cfg.rows_per_object_band.0);
    assert_eq!(failed(&report), vec!["rows_per_object_in_band"]);
}

#[cfg(feature = "stage-timing")]
#[test]
fn stage_timing_builds_measure_the_stage_clock_stages() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(13), &builds).expect("fixture");
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    for name in ["admit", "route", "buffer_merge", "encode", "encode_bloom"] {
        let s = report.stages.iter().find(|s| s.name == name).expect(name);
        assert!(s.samples > 0 && s.us_per_line().is_some(), "{name}: {s:?}");
    }
}
