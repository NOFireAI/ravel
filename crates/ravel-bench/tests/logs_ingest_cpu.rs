//! Fixture shape and run checks of the in-process logs ingest CPU bench
//! (issue #4956), at a size the gate runs in seconds.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "../benches/common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use logs_ingest_cpu::{
    APP_FIELDS, ATTRS_PER_LINE, BODY_MAX_BYTES, BODY_MIN_BYTES, CLUSTER_BANDS,
    CLUSTER_BODY_MAX_BYTES, CLUSTER_BODY_MIN_BYTES, CONSTANT_FIELDS, CONSTANT_INT_FIELD,
    CPU_TASK_ROWS, Check, DEFAULT_TARGET_BYTES, ENCODE_JOB_ROWS, ENUM_FIELDS, EXPECTED_STAGES,
    FIELD_POOL, Fixture, FixtureBuilds, FixtureConfig, HIGH_FIELD_COUNT, HOST_FIELDS, Mode,
    RESOURCE_ATTRS, RequestShape, RunConfig, RunReport, ShapeBands, TENANT, TestHooks, checks,
    now_ns, per_line_fields_of_each_kind, run,
};
use logs_ingest_cpu::{
    AccountRow, BLAKE3_CALLER_ROWS, CLUSTER_EXPECTED_CPU_REMAINDER_US_PER_LINE,
    CLUSTER_EXPECTED_CPU_US_PER_LINE, CLUSTER_MEASURED_CPU_REMAINDER_US_PER_LINE,
    CLUSTER_MEASURED_CPU_US_PER_LINE, CPU_BAND_MODEL, CPU_REMAINDER_BAND_MODEL, FixtureStats,
    GROUPED_BANDS, GROUPED_EXPECTED_CPU_REMAINDER_US_PER_LINE, GROUPED_EXPECTED_CPU_US_PER_LINE,
    GROUPED_MEASURED_CPU_REMAINDER_US_PER_LINE, GROUPED_MEASURED_CPU_US_PER_LINE, Source,
    StageFigure, account_table, accounts, bloom_key_digest, cpu_band_flags_note,
    cpu_band_model_note, cpu_model_from_cpuinfo, cpu_remainder_band_model_note, inside_band,
    report_json, report_table, token_lengths,
};
use logs_ingest_cpu::{
    PAIRED_BUILT_IN_BANDS, PAIRED_FIGURES, PinnedWriter, figure_band_checks,
    object_hash_mismatches, paired_figures, paired_summary,
};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value};
use ravel_logseg::LogStreamId;
use ravel_otlp::LogIngestLimits;
use ravel_server::ipcrypt::IpcryptPolicy;
use ravel_types::TenantId;

const SHARDS: u32 = 4;
#[cfg(feature = "stage-timing")]
const MEASURED_SEED_FOR_TEST: u64 = 0x4956;
const STREAMS: usize = 40;

/// The grouped shape, small: 8 requests of 10 streams x 20 records.
fn small(seed: u64) -> FixtureConfig {
    FixtureConfig {
        requests: 8,
        records_per_request: 200,
        streams: STREAMS,
        streams_per_request: 10,
        base_ts_ns: now_ns() - 30 * 60 * 1_000_000_000,
        ts_span_ns: 60 * 1_000_000_000,
        bands: ShapeBands {
            streams_per_request: (10, 10),
            records_per_resource_logs: (20.0, 21.0),
            resource_attrs: RESOURCE_ATTRS,
            cpu_remainder_us_per_line: None,
        },
        ..FixtureConfig::grouped_shape(seed, 0, 0)
    }
}

/// The cluster shape at full request size and fleet, 3 requests. The shape's
/// `cpu_tasks` remainder band is stated for the full-size run, so it is left
/// out here.
fn cluster(seed: u64) -> FixtureConfig {
    let mut config = FixtureConfig::cluster_shape(seed, 6_000, now_ns() - 30 * 60 * 1_000_000_000);
    config.bands.cpu_remainder_us_per_line = None;
    config
}

/// The cluster shape, small: 10 hosts x 4 apps, 8 requests of 200 lines.
/// 200 draws over 40 streams leave about 39.7 distinct streams per request.
fn small_cluster(seed: u64) -> FixtureConfig {
    FixtureConfig {
        requests: 8,
        records_per_request: 200,
        streams: STREAMS,
        hosts: 10,
        apps: 4,
        ts_span_ns: 60 * 1_000_000_000,
        bands: ShapeBands {
            streams_per_request: (35, 40),
            records_per_resource_logs: (4.0, 6.0),
            resource_attrs: 2,
            cpu_remainder_us_per_line: None,
        },
        ..cluster(seed)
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
    assert_eq!(fixture.config.shape, RequestShape::Grouped);
    assert_eq!(fixture.stats.streams_per_request, vec![10; 8]);
    assert_eq!(fixture.stats.resource_logs_per_request, vec![10; 8]);
    assert_eq!(fixture.stats.records_per_resource_logs(), 20.0);
    assert_eq!(fixture.stats.resource_attr_counts, BTreeSet::from([27]));
    assert_eq!(fixture.stats.streams_present, STREAMS);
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
    for mut config in [small(5), small_cluster(5)] {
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

/// The grouped fixture at 256 requests: 51,200 lines.
fn target_fixture() -> (Fixture, FixtureBuilds) {
    let builds = FixtureBuilds::default();
    let mut config = small(21);
    config.requests = 256;
    (Fixture::build(&config, &builds).expect("fixture"), builds)
}

/// Buffered, with the age flush out of reach so only the size trigger and
/// the closing `flush_all` seal objects.
fn target_run(target_bytes: usize) -> RunConfig {
    RunConfig {
        // One client keeps the object count deterministic.
        clients: 1,
        max_flush_delay: Some(Duration::from_secs(600)),
        target_bytes: Some(target_bytes),
        rows_per_object_band_given: true,
        ..small_run(Mode::Buffered, TestHooks::default())
    }
}

#[test]
fn target_bytes_override_moves_rows_per_object() {
    let (fixture, builds) = target_fixture();
    const T: usize = 256 * 1024;
    let at_t = run(&fixture, &builds, &target_run(T)).expect("run at T");
    let at_2t = run(&fixture, &builds, &target_run(2 * T)).expect("run at 2T");
    assert_eq!(at_t.target_bytes, T);
    assert_eq!(at_2t.target_bytes, 2 * T);
    assert_eq!(at_t.lines_stored, at_t.lines_sent, "{at_t:#?}");
    assert_eq!(at_2t.lines_stored, at_2t.lines_sent);
    let ratio = at_2t.rows_per_object() / at_t.rows_per_object();
    assert!(
        (1.8..=2.2).contains(&ratio),
        "ratio {ratio}: {} objects at T, {} at 2T",
        at_t.objects_written,
        at_2t.objects_written
    );
}

fn direct(cfg: RunConfig) -> RunConfig {
    RunConfig {
        direct_decode: true,
        ..cfg
    }
}

/// One client, buffered, the age flush out of reach, the writer pinned: the
/// object cut depends on the records alone, so two arms that store the same
/// records in the same order store the same object bytes.
fn hash_run(pinned: PinnedWriter) -> RunConfig {
    RunConfig {
        clients: 1,
        max_flush_delay: Some(Duration::from_secs(600)),
        pinned_writer: Some(pinned),
        ..small_run(Mode::Buffered, TestHooks::default())
    }
}

fn pinned_now() -> PinnedWriter {
    PinnedWriter {
        clock_ns: now_ns(),
        rng_seed: 0x5224,
    }
}

fn every_reason_rendered() -> usize {
    ravel_server::logs_direct::FallbackReason::all().count()
}

#[test]
fn direct_decode_run_passes_every_check() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(1), &builds).expect("fixture");
    let buffered = small_run(Mode::Buffered, TestHooks::default());
    let on = run(&fixture, &builds, &direct(buffered.clone())).expect("direct run");
    let off = run(&fixture, &builds, &buffered).expect("row run");
    assert_eq!(failed(&on), Vec::<&str>::new(), "{on:#?}");
    assert_eq!(failed(&off), Vec::<&str>::new(), "{off:#?}");
    assert!(on.direct_decode);
    assert_eq!(on.lines_stored, 1_600);
    assert_eq!(on.lines_stored, off.lines_stored);
    assert_eq!(on.streams_stored, off.streams_stored);
    assert_eq!(on.streams_per_shard, off.streams_per_shard);
    assert_eq!(on.direct_requests, on.requests as u64);
    assert_eq!(on.direct_requests, 8);
    assert_eq!(on.direct_fallbacks_total(), 0);
    assert_eq!(on.direct_fallbacks.len(), every_reason_rendered());
    // Both paths hash one stream id per `ScopeLogs`; the direct path hashes
    // the tenant twice a request, the row path three times.
    let calls = |r: &RunReport, name: &str| {
        let s = r.stages.iter().find(|s| s.name == name).expect(name);
        s.samples
    };
    for (r, per_request) in [(&on, 2), (&off, 3)] {
        assert_eq!(calls(r, "blake3_stream_id"), 80);
        assert_eq!(calls(r, "blake3_tenant_hash"), 8 * per_request);
    }

    // Object bytes, one client, for both shapes. The cluster records carry
    // their observed time, which the server otherwise stamps per request.
    let observed_cluster = FixtureConfig {
        observed_time: true,
        ..small_cluster(1)
    };
    for config in [small(1), observed_cluster] {
        let fixture = Fixture::build(&config, &builds).expect("fixture");
        let pinned = pinned_now();
        let on = run(&fixture, &builds, &direct(hash_run(pinned))).expect("direct hash run");
        let off = run(&fixture, &builds, &hash_run(pinned)).expect("row hash run");
        assert_eq!(failed(&on), Vec::<&str>::new(), "{on:#?}");
        assert_eq!(failed(&off), Vec::<&str>::new(), "{off:#?}");
        let objects: usize = off.object_hashes.iter().map(Vec::len).sum();
        assert_eq!(objects as u64, off.objects_written);
        assert!(objects > 0);
        assert_eq!(
            on.object_hashes,
            off.object_hashes,
            "{}",
            config.shape.name()
        );
        assert_eq!(object_hash_mismatches(&on, &off), 0);
    }
}

#[test]
fn the_off_arm_reports_no_direct_requests_and_no_fallbacks() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(2), &builds).expect("fixture");
    let off = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    assert!(!off.direct_decode);
    assert_eq!(off.direct_requests, 0);
    assert_eq!(off.direct_fallbacks_total(), 0);
    assert_eq!(off.direct_fallbacks.len(), every_reason_rendered());
    let by_name: HashMap<&str, bool> = checks(&off).iter().map(|c| (c.name, c.ok)).collect();
    assert_eq!(by_name.get("direct_requests_match_mode"), Some(&true));
    assert_eq!(by_name.get("direct_fallbacks_zero"), Some(&true));

    // The off arm expects 0 direct requests: a report claiming some fails.
    let claimed = RunReport {
        direct_requests: 1,
        ..off.clone()
    };
    assert_eq!(failed(&claimed), vec!["direct_requests_match_mode"]);
}

#[test]
fn a_forced_fallback_is_counted_under_structured_value_and_fails_the_check() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(3), &builds).expect("fixture");
    let hooks = TestHooks {
        array_attribute_in_first_request: true,
        ..TestHooks::default()
    };
    let on = run(&fixture, &builds, &direct(small_run(Mode::Buffered, hooks))).expect("run");
    assert_eq!(on.direct_fallbacks_for("structured_value"), Some(1));
    assert_eq!(on.direct_fallbacks_total(), 1);
    assert_eq!(on.direct_requests, on.requests as u64 - 1);
    // The row path stores the bailed request.
    assert_eq!(on.lines_stored, on.lines_sent);
    assert_eq!(
        failed(&on),
        vec!["direct_requests_match_mode", "direct_fallbacks_zero"]
    );
    let detail = checks(&on)
        .into_iter()
        .find(|c| c.name == "direct_fallbacks_zero")
        .map(|c| c.detail)
        .expect("check present");
    assert_eq!(detail, "fallbacks: structured_value 1");
}

#[test]
fn paired_summary_takes_the_median_and_spread_of_off_minus_on() {
    let off = [17.0, 18.0, 16.0, 17.5, 20.0];
    let on = [14.0, 15.5, 13.0, 14.0, 16.0];
    // Savings 3.0, 2.5, 3.0, 3.5, 4.0.
    let s = paired_summary(&off, &on).expect("summary");
    assert_eq!(s.rounds, 5);
    assert_eq!(s.off_median.to_bits(), 17.5f64.to_bits());
    assert_eq!(s.on_median.to_bits(), 14.0f64.to_bits());
    assert_eq!(s.saving_median.to_bits(), 3.0f64.to_bits());
    assert_eq!(s.saving_min.to_bits(), 2.5f64.to_bits());
    assert_eq!(s.saving_max.to_bits(), 4.0f64.to_bits());
    // Percentages 17.65, 13.89, 18.75, 20.0, 20.0: median 18.75.
    assert_eq!(s.saving_pct_median.to_bits(), 18.75f64.to_bits());
    assert_eq!(paired_summary(&off, &on[..4]), None);
    assert_eq!(paired_summary(&[], &[]), None);
}

#[test]
fn a_figure_missing_repeated_or_outside_its_band_fails() {
    let s = paired_summary(&[17.0], &[14.0]).expect("summary");
    let figures = paired_figures(&s, 0, 40);
    let names: Vec<&str> = figures.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, PAIRED_FIGURES.to_vec());
    let band = |name: &str, lo: f64, hi: f64| (name.to_string(), (lo, hi));
    let ok: Vec<bool> = figure_band_checks(
        &figures,
        &[
            band("saving_us_per_line", 2.0, 3.5),
            band("saving_us_per_line", 3.1, 3.5),
            band("object_hash_mismatches", 0.0, 0.0),
            band("objects_compared", 1.0, f64::INFINITY),
        ],
    )
    .iter()
    .map(|c| c.ok)
    .collect();
    assert_eq!(ok, vec![true, false, true, true]);

    let mut repeated = figures.clone();
    repeated.push(figures[2].clone());
    let c = &figure_band_checks(&repeated, &[band("saving_us_per_line", 2.0, 3.5)])[0];
    assert_eq!((c.present, c.value, c.ok), (2, None, false));
    let c = &figure_band_checks(&figures[..2], &[band("saving_us_per_line", 2.0, 3.5)])[0];
    assert_eq!((c.present, c.value, c.ok), (0, None, false));

    let unequal = paired_figures(&s, 1, 40);
    let built_in: Vec<(String, (f64, f64))> = PAIRED_BUILT_IN_BANDS
        .iter()
        .map(|(n, b)| (n.to_string(), *b))
        .collect();
    let ok: Vec<bool> = figure_band_checks(&unequal, &built_in)
        .iter()
        .map(|c| c.ok)
        .collect();
    assert_eq!(ok, vec![false, true]);
    let none = paired_figures(&s, 0, 0);
    let ok: Vec<bool> = figure_band_checks(&none, &built_in)
        .iter()
        .map(|c| c.ok)
        .collect();
    assert_eq!(ok, vec![true, false]);
}

#[test]
fn object_hash_mismatches_counts_the_symmetric_difference_per_shard() {
    let with = |hashes: Vec<Vec<u8>>| RunReport {
        object_hashes: hashes
            .into_iter()
            .map(|shard| shard.into_iter().map(|b| [b; 32]).collect())
            .collect(),
        ..fixed_report()
    };
    let a = with(vec![vec![1, 2, 3], vec![4]]);
    assert_eq!(object_hash_mismatches(&a, &a), 0);
    assert_eq!(
        object_hash_mismatches(&a, &with(vec![vec![3, 2, 1], vec![4]])),
        0
    );
    assert_eq!(
        object_hash_mismatches(&a, &with(vec![vec![1, 2, 9], vec![4]])),
        2
    );
    assert_eq!(object_hash_mismatches(&a, &with(vec![vec![1, 2, 3]])), 1);
    // The same object under another shard is a mismatch.
    assert_eq!(
        object_hash_mismatches(&a, &with(vec![vec![1, 2, 3, 4], vec![]])),
        2
    );
}

#[test]
fn a_bounded_budget_smaller_than_one_request_sheds() {
    let (fixture, builds) = target_fixture();
    let mut cfg = target_run(16 << 20);
    cfg.max_ingest_buffer_bytes = Some(1);
    let report = run(&fixture, &builds, &cfg).expect("run");
    assert_eq!(report.budget_limit_bytes, Some(1));
    assert_eq!(report.budget_sheds, 256, "{report:#?}");
    assert_eq!(report.http_failures, 256);
    let failed = failed(&report);
    assert!(failed.contains(&"budget_sheds_zero"), "{failed:?}");
    assert!(failed.contains(&"http_failures_zero"), "{failed:?}");
}

#[test]
fn the_json_carries_each_budget_field_once() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(22), &builds).expect("fixture");
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    let json = logs_ingest_cpu::report_json(&report).to_string();
    for field in [
        "target_bytes",
        "budget_limit_bytes",
        "backstop_bytes",
        "budget_peak_bytes",
        "budget_sheds",
    ] {
        assert_eq!(json.matches(&format!("\"{field}\":")).count(), 1, "{field}");
    }
    let v = logs_ingest_cpu::report_json(&report);
    assert!(v["budget_limit_bytes"].is_null());
    assert_eq!(v["budget_sheds"], 0);
    assert_eq!(v["target_bytes"], DEFAULT_TARGET_BYTES as u64);
    assert!(v["budget_peak_bytes"].as_u64().expect("peak") > 0);

    let mut cfg = small_run(Mode::Buffered, TestHooks::default());
    cfg.max_ingest_buffer_bytes = Some(1 << 30);
    let bounded = logs_ingest_cpu::report_json(&run(&fixture, &builds, &cfg).expect("run"));
    assert_eq!(bounded["budget_limit_bytes"], 1u64 << 30);
}

/// The backstop is `ravel_ingest::buffer_memory_backstop_bytes`: the ceiling
/// divided by 8 capped at 64 MiB, or the 64 MiB cap when unlimited, floored at
/// the target bytes (8 MiB here).
#[test]
fn the_report_pins_the_resolved_backstop() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(23), &builds).expect("fixture");
    for (limit, want) in [
        (None, 64usize << 20),
        (Some(536_870_912u64), 64 << 20),
        (Some(67_108_864u64), 8 << 20),
    ] {
        let mut cfg = small_run(Mode::Buffered, TestHooks::default());
        cfg.max_ingest_buffer_bytes = limit;
        let report = run(&fixture, &builds, &cfg).expect("run");
        assert_eq!(report.backstop_bytes, want, "limit {limit:?}");
        let v = logs_ingest_cpu::report_json(&report);
        assert_eq!(v["backstop_bytes"], want as u64, "limit {limit:?}");
        assert!(
            logs_ingest_cpu::report_table(&report).contains(&format!("backstop {want} bytes")),
            "limit {limit:?}"
        );
    }
}

#[test]
fn validate_refuses_a_zero_target_bytes() {
    let cfg = RunConfig {
        target_bytes: Some(0),
        rows_per_object_band: (17_000.0, 22_000.0),
        rows_per_object_band_given: true,
        ..RunConfig::default()
    };
    assert_eq!(
        cfg.validate(),
        Err(logs_ingest_cpu::RunConfigError::ZeroTargetBytes)
    );
}

#[test]
fn validate_accepts_a_given_band_equal_to_a_shape_default() {
    let cfg = RunConfig {
        target_bytes: Some(16 << 20),
        rows_per_object_band: RequestShape::Cluster.rows_per_object_band(),
        rows_per_object_band_given: true,
        ..RunConfig::default()
    };
    assert_eq!(cfg.validate(), Ok(()));
}

#[test]
fn validate_refuses_target_bytes_with_the_default_band() {
    for shape in [RequestShape::Cluster, RequestShape::Grouped] {
        let cfg = RunConfig {
            target_bytes: Some(16 << 20),
            rows_per_object_band: shape.rows_per_object_band(),
            ..RunConfig::default()
        };
        assert_eq!(
            cfg.validate(),
            Err(
                logs_ingest_cpu::RunConfigError::TargetBytesWithDefaultBand {
                    target_bytes: 16 << 20
                }
            )
        );
    }
    let explicit = RunConfig {
        target_bytes: Some(16 << 20),
        rows_per_object_band: (17_000.0, 22_000.0),
        rows_per_object_band_given: true,
        ..RunConfig::default()
    };
    assert_eq!(explicit.validate(), Ok(()));
    assert_eq!(RunConfig::default().validate(), Ok(()));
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
    cfg.rows_per_object_band = RequestShape::Grouped.rows_per_object_band();
    let report = run(&fixture, &builds, &cfg).expect("run");
    assert!(report.rows_per_object() < cfg.rows_per_object_band.0);
    assert_eq!(failed(&report), vec!["rows_per_object_in_band"]);
}

/// Each shape's rows-per-object band holds the rows the size trigger's own
/// estimate puts in one 8 MiB object, from ingest's estimator over the
/// normalized fixture records.
#[test]
fn rows_per_object_bands_follow_the_size_trigger_estimate() {
    let rules = IpcryptPolicy::disabled()
        .rules_for(&TenantId::new(TENANT))
        .expect("rules");
    let base = now_ns() - 30 * 60 * 1_000_000_000;
    for (config, bytes_per_row) in [
        (
            FixtureConfig::grouped_shape(3, 6_000, base),
            (1_400.0, 1_600.0),
        ),
        (cluster(3), (800.0, 900.0)),
    ] {
        let shape = config.shape;
        let fixture = Fixture::build(&config, &FixtureBuilds::default()).expect("fixture");
        let (mut est, mut rows) = (0usize, 0usize);
        for req in decode_all(&fixture) {
            let out =
                ravel_otlp::normalize_logs(req, &LogIngestLimits::default(), &rules, now_ns());
            est += ravel_ingest::est_log_records_object_bytes(&out.records);
            rows += out.records.len();
        }
        let per_row = est as f64 / rows as f64;
        assert!(
            (bytes_per_row.0..bytes_per_row.1).contains(&per_row),
            "{}: {per_row} estimated object bytes per row",
            shape.name()
        );
        let expected_rows = DEFAULT_TARGET_BYTES / per_row;
        let (lo, hi) = shape.rows_per_object_band();
        assert!(
            lo <= expected_rows / 1.5 && expected_rows * 1.5 <= hi,
            "{}: {expected_rows} rows per object, band [{lo}, {hi}]",
            shape.name()
        );
    }
}

/// Each shape's band is its measured (min, max) widened by 12% on each side
/// and rounded outward to a 0.5 µs step, so it holds the measured range and
/// rejects a 25% regression and a 25% drop.
#[test]
fn cpu_bands_follow_their_measured_ranges() {
    let step = |v: f64, round: fn(f64) -> f64| round(v / 0.5) * 0.5;
    let shapes = [
        (
            RequestShape::Cluster,
            CLUSTER_EXPECTED_CPU_US_PER_LINE,
            CLUSTER_MEASURED_CPU_US_PER_LINE,
        ),
        (
            RequestShape::Grouped,
            GROUPED_EXPECTED_CPU_US_PER_LINE,
            GROUPED_MEASURED_CPU_US_PER_LINE,
        ),
    ];
    for (shape, band, (min, max)) in shapes {
        let name = shape.name();
        assert_eq!(shape.expected_cpu_us_per_line(), band, "{name}");
        let (lo, hi) = band;
        assert_eq!(
            lo.to_bits(),
            step(min * 0.88, f64::floor).to_bits(),
            "{name}: lo {lo} for min {min}"
        );
        assert_eq!(
            hi.to_bits(),
            step(max * 1.12, f64::ceil).to_bits(),
            "{name}: hi {hi} for max {max}"
        );
        assert!(
            inside_band(band, &[min]),
            "{name}: min {min} outside {band:?}"
        );
        assert!(
            inside_band(band, &[max]),
            "{name}: max {max} outside {band:?}"
        );
        assert!(
            !inside_band(band, &[max * 1.25]),
            "{name}: 25% above max inside {band:?}"
        );
        assert!(
            !inside_band(band, &[min * 0.75]),
            "{name}: 25% below min inside {band:?}"
        );
    }
}

/// Each shape's `cpu_tasks` remainder band is its measured (min, max) widened
/// by 12% on each side and rounded outward to a 0.5 µs step, held by the
/// shape's `ShapeBands`, and rejects a negative remainder and one of 0.6.
#[test]
fn cpu_remainder_bands_follow_their_measured_ranges() {
    let step = |v: f64, round: fn(f64) -> f64| round(v / 0.5) * 0.5;
    let shapes = [
        (
            CLUSTER_BANDS,
            CLUSTER_EXPECTED_CPU_REMAINDER_US_PER_LINE,
            CLUSTER_MEASURED_CPU_REMAINDER_US_PER_LINE,
        ),
        (
            GROUPED_BANDS,
            GROUPED_EXPECTED_CPU_REMAINDER_US_PER_LINE,
            GROUPED_MEASURED_CPU_REMAINDER_US_PER_LINE,
        ),
    ];
    for (bands, band, (min, max)) in shapes {
        assert_eq!(bands.cpu_remainder_us_per_line, Some(band));
        let (lo, hi) = band;
        assert_eq!(
            lo.to_bits(),
            step(min * 0.88, f64::floor).to_bits(),
            "{band:?}"
        );
        assert_eq!(
            hi.to_bits(),
            step(max * 1.12, f64::ceil).to_bits(),
            "{band:?}"
        );
        assert!(inside_band(band, &[min]) && inside_band(band, &[max]));
        assert!(!inside_band(band, &[-0.001]) && !inside_band(band, &[0.6]));
    }
}

/// The note names both models and appears only for a stage-timing run on the
/// shape's band on another model.
#[test]
fn the_remainder_band_names_its_cpu_model() {
    let shape = RequestShape::Cluster;
    let note = cpu_remainder_band_model_note(shape, false, true, Some("AMD EPYC 9R14"))
        .expect("another model");
    assert!(note.contains(CPU_REMAINDER_BAND_MODEL), "{note}");
    assert!(
        note.contains("this host's CPU model is AMD EPYC 9R14"),
        "{note}"
    );
    assert!(note.contains("[0, 0.5]"), "{note}");
    let unknown = cpu_remainder_band_model_note(shape, false, true, None).expect("unknown");
    assert!(unknown.contains("is unknown"), "{unknown}");
    assert_eq!(
        cpu_remainder_band_model_note(shape, false, true, Some(CPU_REMAINDER_BAND_MODEL)),
        None
    );
    assert_eq!(cpu_remainder_band_model_note(shape, true, true, None), None);
    assert_eq!(
        cpu_remainder_band_model_note(shape, false, false, None),
        None
    );
}

/// `--enforce-cpu-band` with `--gzip` or `--declare-typed-columns` prints a
/// note that the band is stated for the default flags; with neither flag, or
/// without `--enforce-cpu-band`, it prints nothing.
#[test]
fn enforcing_the_cpu_band_off_default_flags_prints_a_note() {
    for shape in [RequestShape::Cluster, RequestShape::Grouped] {
        let name = shape.name();
        let (lo, hi) = shape.expected_cpu_us_per_line();
        for (gzip, declared, flags) in [
            (true, false, "--gzip"),
            (false, true, "--declare-typed-columns"),
            (true, true, "--gzip and --declare-typed-columns"),
        ] {
            let note = cpu_band_flags_note(shape, true, gzip, declared, false)
                .unwrap_or_else(|| panic!("{name} gzip={gzip} declared={declared}: no note"));
            assert_eq!(
                note,
                format!(
                    "note: the {name} shape's CPU band [{lo}, {hi}] µs/line is stated for \
                     the default flags; runs with {flags} were not measured against it, so \
                     --enforce-cpu-band may fail a healthy run"
                ),
            );
            assert_eq!(
                cpu_band_flags_note(shape, false, gzip, declared, false),
                None,
                "{name}: note without --enforce-cpu-band"
            );
        }
        assert_eq!(
            cpu_band_flags_note(shape, true, false, false, false),
            None,
            "{name}: note at the default flags"
        );
    }
}

/// The stage-timing feature is a third basis for the flags note.
#[test]
fn enforcing_the_cpu_band_with_stage_timing_prints_a_note() {
    for shape in [RequestShape::Cluster, RequestShape::Grouped] {
        let name = shape.name();
        let (lo, hi) = shape.expected_cpu_us_per_line();
        assert_eq!(
            cpu_band_flags_note(shape, true, true, false, true).as_deref(),
            Some(
                format!(
                    "note: the {name} shape's CPU band [{lo}, {hi}] µs/line is stated for \
                     the default flags; runs with --gzip and the stage-timing feature were \
                     not measured against it, so --enforce-cpu-band may fail a healthy run"
                )
                .as_str()
            ),
        );
        assert_eq!(
            cpu_band_flags_note(shape, true, false, false, true).as_deref(),
            Some(
                format!(
                    "note: the {name} shape's CPU band [{lo}, {hi}] µs/line is stated for \
                     the default flags; runs with the stage-timing feature were not \
                     measured against it, so --enforce-cpu-band may fail a healthy run"
                )
                .as_str()
            ),
        );
        assert_eq!(cpu_band_flags_note(shape, false, false, false, true), None);
    }
}

/// The model note names both models when they differ, says the host's is
/// unknown when it could not be read, and is silent on the band's own model
/// or without `--enforce-cpu-band`.
#[test]
fn enforcing_the_cpu_band_on_another_cpu_model_prints_a_note() {
    assert_eq!(CPU_BAND_MODEL, "AMD EPYC 9R14");
    for shape in [RequestShape::Cluster, RequestShape::Grouped] {
        let name = shape.name();
        let (lo, hi) = shape.expected_cpu_us_per_line();
        let prefix = format!(
            "note: the {name} shape's CPU band [{lo}, {hi}] µs/line is stated for the AMD EPYC \
             9R14; "
        );
        let suffix = ", and the same code measured 23% to 24% less CPU per line on it than on an \
                      AMD EPYC 7R13, so --enforce-cpu-band may fail a healthy run";
        assert_eq!(
            cpu_band_model_note(shape, true, Some("AMD EPYC 7R13 Processor")),
            Some(format!(
                "{prefix}this host's CPU model is AMD EPYC 7R13 Processor{suffix}"
            )),
        );
        assert_eq!(
            cpu_band_model_note(shape, true, None),
            Some(format!("{prefix}this host's CPU model is unknown{suffix}")),
        );
        assert_eq!(
            cpu_band_model_note(shape, true, Some("AMD EPYC 9R14")),
            None
        );
        assert_eq!(
            cpu_band_model_note(shape, false, Some("AMD EPYC 7R13 Processor")),
            None
        );
        assert_eq!(cpu_band_model_note(shape, false, None), None);
    }
}

/// The model is the first `model name` line of `/proc/cpuinfo`, trimmed; no
/// such line, or an empty one, is unknown.
#[test]
fn cpu_model_is_read_from_the_first_model_name_line() {
    let two = "processor\t: 0\nmodel name\t: AMD EPYC 9R14\nprocessor\t: 1\nmodel name\t: Other\n";
    assert_eq!(
        cpu_model_from_cpuinfo(two).as_deref(),
        Some("AMD EPYC 9R14")
    );
    assert_eq!(
        cpu_model_from_cpuinfo("processor\t: 0\nflags\t: fpu\n"),
        None
    );
    assert_eq!(cpu_model_from_cpuinfo("model name\t: \n"), None);
    assert_eq!(cpu_model_from_cpuinfo(""), None);
}

/// The median process CPU per line each shape measured in
/// benchmarks/logs-ingest-cpu/band-2026-12-16.md lands inside that shape's
/// own band and outside the other's.
#[test]
fn each_shape_checks_cpu_against_its_own_band() {
    let healthy = [
        (RequestShape::Cluster, 17.87),
        (RequestShape::Grouped, 7.65),
    ];
    for (shape, cpu) in healthy {
        assert!(
            inside_band(shape.expected_cpu_us_per_line(), &[cpu]),
            "{}: {cpu} outside {:?}",
            shape.name(),
            shape.expected_cpu_us_per_line()
        );
    }
    assert!(!inside_band(
        RequestShape::Cluster.expected_cpu_us_per_line(),
        &[7.65]
    ));
    assert!(!inside_band(
        RequestShape::Grouped.expected_cpu_us_per_line(),
        &[17.87]
    ));
    // The cluster median of the 2026-12-07 runs, healthy then.
    assert!(!inside_band(
        RequestShape::Cluster.expected_cpu_us_per_line(),
        &[33.23]
    ));
    assert!(!inside_band((1.0, 2.0), &[]));
}

const FIXED_LINES: u64 = 1_000;

/// The `cpu_tasks` remainder band, in µs per line, of the fixed report.
const FIXED_REMAINDER_BAND: (f64, f64) = (0.5, 3.0);

/// A report with fixed stage figures, ns per line, on the sources the bench
/// gives each row.
fn fixed_report() -> RunReport {
    let ns_per_line = |name: &str| -> Option<u64> {
        Some(match name {
            "request_decode" => 3_551,
            "projection" => 208,
            "normalize" => 2_270,
            "stream_admission" => 134,
            "admit" => 259,
            "route" => 87,
            "buffer_merge" => 1_607,
            "flush_permit_wait" => 200,
            "flush_resolve" => 10,
            "encode" => 17_789,
            "encode_bloom" => 5_277,
            "flush_encode_phase" => 17_855,
            "content_hash" => 21,
            "blake3_bloom_keys" => 400,
            "blake3_stream_id" => 120,
            "blake3_tenant_hash" => 0,
            "put" => 1_097,
            "commit_build" => 0,
            "commit_publish" => 236,
            "flush_total" => 19_491,
            "handler_poll_cpu" => 6_200,
            "shard_actor_cpu" => 2_000,
            "flush_task_cpu" => 1_500,
            "encode_job_cpu" => 21_000,
            "page_tasks_cpu" => 1_200,
            "buffer_merge_cpu" => 1_900,
            "encode_row_sort_cpu" => 1_500,
            "encode_pivot_cpu" => 2_500,
            "declared_stats_fold" | "declared_stats_fold_cpu" => 0,
            "content_hash_cpu" => 400,
            "put_cpu" => 300,
            "commit_build_cpu" => 40,
            "commit_publish_cpu" => 80,
            "enc_sort_group_cpu" => 900,
            "enc_column_build_cpu" => 4_000,
            "enc_page_encode_cpu" => 3_000,
            "enc_group_layout_cpu" => 300,
            "enc_section_zstd_cpu" => 1_800,
            "enc_bloom_cpu" => 2_600,
            "enc_postings_cpu" => 400,
            "enc_skip_key_idx_cpu" => 100,
            "enc_framing_cpu" => 200,
            _ => return None,
        })
    };
    let stages = EXPECTED_STAGES
        .iter()
        .map(|&name| {
            let source = match name {
                "request_decode" | "projection" | "normalize" | "stream_admission"
                | "content_hash" | "blake3_bloom_keys" | "blake3_stream_id"
                | "blake3_tenant_hash" => Source::Replay,
                "admit"
                | "route"
                | "buffer_merge"
                | "declared_stats_fold"
                | "encode"
                | "encode_bloom" => Source::StageClock,
                "handler_poll_cpu" => Source::HandlerPoll,
                n if n.ends_with("_cpu") => Source::InPlaceCpu,
                "flush_permit_wait" | "flush_resolve" | "flush_encode_phase" | "put"
                | "commit_build" | "commit_publish" | "flush_total" => Source::FlushPhase,
                _ => Source::NotAvailable("fixed"),
            };
            let total = ns_per_line(name).map(|v| v * FIXED_LINES);
            StageFigure {
                name,
                samples: if total.is_some() { 1 } else { 0 },
                source,
                total_ns: total,
                basis_lines: FIXED_LINES,
                input_bytes: None,
                note: "fixed",
            }
        })
        .collect();
    let fixture_stats = FixtureStats {
        streams_present: 1,
        streams_per_request: vec![1],
        resource_logs_per_request: vec![1],
        records: FIXED_LINES,
        resource_logs: 1,
        resource_attr_counts: [2].into_iter().collect(),
        ..FixtureStats::default()
    };
    RunReport {
        mode: Mode::Strict,
        gzip: false,
        declare_typed_columns: false,
        max_flush_delay_ms: 2_000,
        flush_delay_set: false,
        target_bytes: DEFAULT_TARGET_BYTES as usize,
        budget_limit_bytes: None,
        backstop_bytes: 64 << 20,
        write_permits: 8,
        write_inline_floor_bytes: 1 << 20,
        budget_peak_bytes: 1,
        budget_sheds: 0,
        clients: 1,
        requests: 1,
        http_failures: 0,
        lines_sent: FIXED_LINES,
        lines_stored: FIXED_LINES,
        objects_written: 1,
        shape: RequestShape::Cluster,
        fixture_stats,
        bands: ShapeBands {
            streams_per_request: (1, 1),
            records_per_resource_logs: (1.0, 2_000.0),
            resource_attrs: 2,
            cpu_remainder_us_per_line: Some(FIXED_REMAINDER_BAND),
        },
        streams_configured: 1,
        streams_stored: 1,
        streams_per_shard: vec![1],
        shards_configured: 1,
        router_shards: 1,
        shards_with_data: 1,
        process_cpu_ns: 33_230 * FIXED_LINES,
        wall_ns: 7_150 * FIXED_LINES,
        fixture_builds_in_timed_region: 0,
        stages,
        stage_timing: true,
        cpu_remainder_band: Some(FIXED_REMAINDER_BAND),
        cpu_remainder_band_given: true,
        seed: 0x4956,
        target_bytes_set: false,
        write_permits_set: false,
        write_inline_floor_set: false,
        rows_per_object_band: (1.0, 1_000_000.0),
        loadavg_before: String::new(),
        loadavg_after: String::new(),
        direct_decode: false,
        direct_requests: 0,
        direct_fallbacks: Vec::new(),
        object_hashes: Vec::new(),
    }
}

/// Every figure of an account's text table in ns per line, by label.
fn printed_figures(table: &str) -> Vec<(String, i64)> {
    table
        .lines()
        .skip(1)
        .map(|line| {
            let mut words = line.split_whitespace();
            let label = words.next().expect("label").to_string();
            let figure = words.next().expect("figure");
            let (negative, digits) = match figure.strip_prefix('-') {
                Some(rest) => (true, rest),
                None => (false, figure),
            };
            let ns: i64 = digits.replace('.', "").parse().expect(figure);
            (label, if negative { -ns } else { ns })
        })
        .collect()
}

/// The CPU account sums only the thread-CPU rows against process CPU; the
/// flush account sums the flush-phase wall rows against `flush_total`; and
/// in each printed table the rows add up to the printed sum.
#[test]
fn accounts_sum_exactly_the_rows_they_name_on_one_clock() {
    let report = fixed_report();
    let accts = accounts(&report);
    assert_eq!(accts.len(), 5);
    let cpu = &accts[0];
    let flush = &accts[1];
    let tasks = &accts[2];
    let encode_job = &accts[3];
    let handler = &accts[4];

    assert_eq!(
        (cpu.name, cpu.row_clock, cpu.total_name),
        ("cpu", "thread_cpu", "process_cpu")
    );
    let row = |name, clock, ns_per_line| AccountRow {
        name,
        clock,
        ns_per_line,
    };
    assert_eq!(
        cpu.rows,
        vec![
            row("request_decode", "thread_cpu", 3_551),
            row("projection", "thread_cpu", 208),
            row("normalize", "thread_cpu", 2_270),
            row("stream_admission", "thread_cpu", 134),
            row("content_hash", "thread_cpu", 21),
        ]
    );
    assert_eq!(cpu.sum_ns_per_line, 6_184);
    assert_eq!(cpu.total_ns_per_line, 33_230);
    assert_eq!(cpu.remainder_ns_per_line(), 27_046);

    assert_eq!(
        (flush.name, flush.row_clock, flush.total_name),
        ("flush_wall", "wall", "flush_total")
    );
    assert_eq!(
        flush.rows,
        vec![
            row("flush_permit_wait", "wall", 200),
            row("flush_resolve", "wall", 10),
            row("flush_encode_phase", "wall", 17_855),
            row("put", "wall", 1_097),
            row("commit_build", "wall", 0),
            row("commit_publish", "wall", 236),
        ]
    );
    assert_eq!(flush.sum_ns_per_line, 19_398);
    assert_eq!(flush.total_ns_per_line, 19_491);
    assert_eq!(flush.remainder_ns_per_line(), 93);

    assert_eq!(
        (tasks.name, tasks.row_clock, tasks.total_name),
        ("cpu_tasks", "thread_cpu", "process_cpu")
    );
    assert_eq!(
        tasks.rows,
        vec![
            row("handler_poll_cpu", "thread_cpu", 6_200),
            row("shard_actor_cpu", "thread_cpu", 2_000),
            row("flush_task_cpu", "thread_cpu", 1_500),
            row("encode_job_cpu", "thread_cpu", 21_000),
            row("page_tasks_cpu", "thread_cpu", 1_200),
        ]
    );
    assert_eq!(tasks.sum_ns_per_line, 31_900);
    assert_eq!(tasks.total_ns_per_line, 33_230);
    assert_eq!(tasks.remainder_ns_per_line(), 1_330);

    assert_eq!(
        (
            encode_job.name,
            encode_job.row_clock,
            encode_job.total_name,
            encode_job.total_clock
        ),
        ("encode_job", "thread_cpu", "encode_job_cpu", "thread_cpu")
    );
    let encode_job_rows: Vec<&str> = encode_job.rows.iter().map(|r| r.name).collect();
    assert_eq!(encode_job_rows, ENCODE_JOB_ROWS.to_vec());
    assert_eq!(encode_job.rows.len(), 13);
    assert_eq!(encode_job.sum_ns_per_line, 17_700);
    assert_eq!(encode_job.total_ns_per_line, 21_000);
    assert_eq!(encode_job.remainder_ns_per_line(), 3_300);

    assert_eq!(
        (handler.name, handler.row_clock, handler.total_name),
        ("handler", "thread_cpu", "handler_poll_cpu")
    );
    assert_eq!(
        handler.rows,
        vec![
            row("request_decode", "thread_cpu", 3_551),
            row("projection", "thread_cpu", 208),
            row("normalize", "thread_cpu", 2_270),
            row("stream_admission", "thread_cpu", 134),
        ]
    );
    assert_eq!(handler.sum_ns_per_line, 6_163);
    assert_eq!(handler.total_ns_per_line, 6_200);
    assert_eq!(handler.remainder_ns_per_line(), 37);

    for a in &accts {
        assert_eq!(a.problems(), Vec::<String>::new(), "{a:?}");
        let printed = printed_figures(&account_table(a));
        let rows: i64 = printed[..a.rows.len()].iter().map(|(_, v)| v).sum();
        let labelled = |label: &str| {
            printed
                .iter()
                .find(|(l, _)| l == label)
                .map(|(_, v)| *v)
                .expect(label)
        };
        assert!(
            a.rows.iter().all(|r| r.clock == a.row_clock),
            "{}: {:?}",
            a.name,
            a.rows
        );
        assert_eq!(rows, labelled("sum"), "{}", a.name);
        assert_eq!(
            labelled(a.total_name) - labelled("sum"),
            labelled("remainder"),
            "{}",
            a.name
        );
    }
    assert_eq!(failed(&report), Vec::<&str>::new());
}

/// A wall-clock row added to the CPU account, a sum that differs from its
/// rows, or a named row the report lacks each fail the account check.
#[test]
fn an_account_that_mixes_clocks_or_misstates_its_sum_fails() {
    let report = fixed_report();

    let mut mixed = accounts(&report)[0].clone();
    mixed.rows.push(AccountRow {
        name: "encode",
        clock: "wall",
        ns_per_line: 17_789,
    });
    mixed.sum_ns_per_line += 17_789;
    assert_eq!(mixed.problems().len(), 1, "{:?}", mixed.problems());

    let mut misstated = accounts(&report)[1].clone();
    misstated.sum_ns_per_line += 1;
    assert_eq!(misstated.problems().len(), 1, "{:?}", misstated.problems());

    let mut lacking = report.clone();
    lacking.stages.retain(|s| s.name != "put");
    assert_eq!(
        failed(&lacking),
        vec!["stage_figures_once", "stage_accounts_reconcile"]
    );
}

/// The `cpu_tasks_remainder_in_band` check of `report`.
fn cpu_tasks_check(report: &RunReport) -> Check {
    checks(report)
        .into_iter()
        .find(|c| c.name == "cpu_tasks_remainder_in_band")
        .expect("the check is always reported")
}

fn set_row(report: &mut RunReport, name: &str, ns_per_line: u64, samples: u64) {
    let s = report
        .stages
        .iter_mut()
        .find(|s| s.name == name)
        .expect(name);
    s.total_ns = Some(ns_per_line * FIXED_LINES);
    s.samples = samples;
}

/// The check passes with the remainder inside the band and fails above it,
/// below it, when the rows sum above process CPU, and when a task row is
/// absent or has no samples. The band is wide enough that dropping
/// `page_tasks_cpu` alone leaves the remainder inside it, so only the row
/// check can catch that case, and a negative remainder is caught by neither
/// bound's absence.
#[test]
fn cpu_tasks_account_fails_outside_its_remainder_band() {
    let report = fixed_report();
    let inside = cpu_tasks_check(&report);
    assert!(inside.evaluated && inside.ok, "{inside:?}");
    assert!(inside.detail.contains("remainder 1.330"), "{inside:?}");
    assert_eq!(failed(&report), Vec::<&str>::new());

    let mut above = report.clone();
    above.process_cpu_ns += 2_000 * FIXED_LINES;
    let c = cpu_tasks_check(&above);
    assert!(
        c.evaluated && !c.ok && c.detail.contains("remainder 3.330"),
        "{c:?}"
    );
    assert_eq!(failed(&above), vec!["cpu_tasks_remainder_in_band"]);

    let mut below = report.clone();
    below.process_cpu_ns = 32_100 * FIXED_LINES;
    let c = cpu_tasks_check(&below);
    assert!(
        c.evaluated && !c.ok && c.detail.contains("remainder 0.200"),
        "{c:?}"
    );
    assert_eq!(failed(&below), vec!["cpu_tasks_remainder_in_band"]);

    let mut over = report.clone();
    over.process_cpu_ns = 30_000 * FIXED_LINES;
    // A band that holds the negative remainder, so only the sign check can
    // reject it.
    over.cpu_remainder_band = Some((-5.0, FIXED_REMAINDER_BAND.1));
    let c = cpu_tasks_check(&over);
    assert!(
        c.evaluated && !c.ok && c.detail.contains("remainder -1.900"),
        "{c:?}"
    );
    assert!(c.detail.contains("above process CPU"), "{c:?}");
    assert_eq!(failed(&over), vec!["cpu_tasks_remainder_in_band"]);

    let mut absent = report.clone();
    absent.stages.retain(|s| s.name != "page_tasks_cpu");
    let c = cpu_tasks_check(&absent);
    assert!(
        !c.ok && c.detail.contains("page_tasks_cpu missing"),
        "{c:?}"
    );
    assert!(
        failed(&absent).contains(&"cpu_tasks_remainder_in_band"),
        "{:?}",
        checks(&absent)
    );
    let absent_remainder = accounts(&absent)[2].remainder_ns_per_line() as f64 / 1_000.0;
    assert!(
        (FIXED_REMAINDER_BAND.0..=FIXED_REMAINDER_BAND.1).contains(&absent_remainder),
        "the band alone would pass the absent row: {absent_remainder}"
    );

    let mut empty = report.clone();
    set_row(&mut empty, "page_tasks_cpu", 1_200, 0);
    let c = cpu_tasks_check(&empty);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert_eq!(c.detail, NO_PAGE_TASK_DETAIL);
    assert_eq!(failed(&empty), Vec::<&str>::new());

    for name in [
        "handler_poll_cpu",
        "shard_actor_cpu",
        "flush_task_cpu",
        "encode_job_cpu",
    ] {
        let mut gone = report.clone();
        gone.stages.retain(|s| s.name != name);
        let c = cpu_tasks_check(&gone);
        assert!(
            !c.ok && c.detail.contains(&format!("{name} missing")),
            "{c:?}"
        );
    }
}

/// The exact detail of a `cpu_tasks` check whose only gap is an empty
/// `page_tasks_cpu` row.
const NO_PAGE_TASK_DETAIL: &str =
    "not evaluated: page_tasks_cpu has no samples: no page task won a job from the flush thread";

/// An empty `page_tasks_cpu` row leaves the check not evaluated rather than
/// failed: a page task takes a job only when it wins it from the flush
/// thread. A row missing from the report, and any other gap beside the empty
/// row, still fail. A run that could not have produced a page task names that
/// reason instead (permits, backstop, target bytes, flush delay).
#[test]
fn an_empty_page_task_row_is_not_evaluated_but_a_missing_row_fails() {
    let mut possible = fixed_report();
    set_row(&mut possible, "page_tasks_cpu", 0, 0);
    let c = cpu_tasks_check(&possible);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert_eq!(c.detail, NO_PAGE_TASK_DETAIL);
    assert_eq!(failed(&possible), Vec::<&str>::new());

    // The floor equal to the backstop still lets a full buffer split.
    let mut at_floor = possible.clone();
    at_floor.write_inline_floor_bytes = at_floor.backstop_bytes as u64;
    at_floor.target_bytes = at_floor.backstop_bytes;
    let c = cpu_tasks_check(&at_floor);
    assert_eq!(c.detail, NO_PAGE_TASK_DETAIL);

    let mut missing = possible.clone();
    missing.stages.retain(|s| s.name != "page_tasks_cpu");
    let c = cpu_tasks_check(&missing);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert!(c.detail.contains("page_tasks_cpu missing"), "{c:?}");

    let mut also_gone = possible.clone();
    also_gone.stages.retain(|s| s.name != "shard_actor_cpu");
    let c = cpu_tasks_check(&also_gone);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert!(c.detail.contains("shard_actor_cpu missing"), "{c:?}");

    let mut over = possible.clone();
    over.process_cpu_ns = 30_000 * FIXED_LINES;
    over.cpu_remainder_band = Some((-5.0, FIXED_REMAINDER_BAND.1));
    let c = cpu_tasks_check(&over);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert!(c.detail.contains("above process CPU"), "{c:?}");

    let mut one = possible.clone();
    one.write_permits = 1;
    let c = cpu_tasks_check(&one);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "not evaluated: 1 write permit(s): a page task needs a permit besides the flush job's own"
    );
    let mut two = possible.clone();
    two.write_permits = 2;
    let c = cpu_tasks_check(&two);
    assert_eq!(
        c.detail, NO_PAGE_TASK_DETAIL,
        "two permits allow one page task"
    );

    let mut small = possible.clone();
    small.backstop_bytes = (1 << 20) - 1;
    let c = cpu_tasks_check(&small);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "not evaluated: buffer backstop 1048575 bytes is below the write gate inline floor \
         1048576 bytes, so every flush encodes inline"
    );
    assert_eq!(failed(&small), Vec::<&str>::new());

    // The size trigger fires at target_bytes, so a target under the floor
    // never reaches the page-task split.
    let mut small_target = possible.clone();
    small_target.target_bytes = 262_144;
    let c = cpu_tasks_check(&small_target);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "not evaluated: target bytes 262144 is below the write gate inline floor \
         1048576 bytes, so size-triggered flushes encode inline"
    );
    let mut target_at_floor = possible.clone();
    target_at_floor.target_bytes = 1 << 20;
    let c = cpu_tasks_check(&target_at_floor);
    assert_eq!(c.detail, NO_PAGE_TASK_DETAIL);

    // A set flush delay may age-seal buffers under the floor.
    let mut delayed = possible.clone();
    delayed.flush_delay_set = true;
    let c = cpu_tasks_check(&delayed);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "not evaluated: flush delay set to 2000 ms: age-sealed flushes may stay under the \
         write gate inline floor 1048576 bytes"
    );
}

/// `largest_stage` ranks the stages and trailers it ranked before the task
/// rows existed: no `*_cpu` row can win, however large.
#[test]
fn largest_stage_ignores_the_cpu_envelope_and_nested_rows() {
    let mut r = fixed_report();
    let expected = r
        .stages
        .iter()
        .filter(|s| !s.name.ends_with("_cpu") && !matches!(s.name, "encode_bloom" | "flush_total"))
        .filter(|s| s.us_per_line().is_some())
        .max_by(|a, b| {
            a.us_per_line()
                .partial_cmp(&b.us_per_line())
                .expect("finite")
        })
        .expect("a stage")
        .name;
    set_row(&mut r, "handler_poll_cpu", 900_000, 1);
    set_row(&mut r, "encode_job_cpu", 800_000, 1);
    set_row(&mut r, "put_cpu", 700_000, 1);
    set_row(&mut r, "blake3_bloom_keys", 600_000, 1);
    assert_eq!(r.largest_stage().expect("stage").name, expected);
}

/// `stage_figures` orders its rows without removing any: a row emitted twice
/// and a name outside `EXPECTED_STAGES` both survive, and `stage_figures_once`
/// reports each.
#[test]
fn ordering_stage_rows_keeps_duplicates_and_unknown_names() {
    let report = fixed_report();
    let mut shuffled = report.stages.clone();
    shuffled.reverse();
    let ordered = logs_ingest_cpu::order_stages(shuffled.clone());
    let names: Vec<&str> = ordered.iter().map(|s| s.name).collect();
    assert_eq!(names, EXPECTED_STAGES.to_vec());

    let dup = report
        .stages
        .iter()
        .find(|s| s.name == "route")
        .expect("route")
        .clone();
    let mut unknown = dup.clone();
    unknown.name = "not_a_stage";
    shuffled.push(dup);
    shuffled.push(unknown);
    let ordered = logs_ingest_cpu::order_stages(shuffled);
    assert_eq!(ordered.len(), EXPECTED_STAGES.len() + 2);
    assert_eq!(ordered.last().expect("last").name, "not_a_stage");
    assert_eq!(ordered.iter().filter(|s| s.name == "route").count(), 2);

    let mut bad = report;
    bad.stages = ordered;
    let c = checks(&bad)
        .into_iter()
        .find(|c| c.name == "stage_figures_once")
        .expect("check");
    assert!(!c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "route present 2 times; not_a_stage not an expected stage"
    );
}

/// A shape with no band, and a report from a build without stage-timing,
/// leave both new checks not evaluated and passing.
#[test]
fn the_cpu_checks_are_not_evaluated_without_a_band_or_the_feature() {
    let mut no_band = fixed_report();
    no_band.cpu_remainder_band = None;
    no_band.process_cpu_ns = 1;
    let c = cpu_tasks_check(&no_band);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert!(
        c.detail.starts_with("not evaluated: no remainder band"),
        "{c:?}"
    );

    let mut off = fixed_report();
    off.stage_timing = false;
    off.process_cpu_ns = 1;
    for name in [
        "cpu_tasks_remainder_in_band",
        "encode_job_rows_within_parent",
    ] {
        let c = checks(&off)
            .into_iter()
            .find(|c| c.name == name)
            .expect(name);
        assert!(!c.evaluated && c.ok, "{c:?}");
        assert!(c.detail.contains("stage-timing"), "{c:?}");
    }
    let table = report_table(&off);
    let line = table
        .lines()
        .find(|l| l.starts_with("check cpu_tasks_remainder_in_band "))
        .expect("the table lists the check");
    assert_eq!(
        line,
        format!(
            "check {:<34} n/e  not evaluated: build with --features stage-timing",
            "cpu_tasks_remainder_in_band"
        )
    );
    let json = report_json(&off);
    let listed = json["checks"].as_array().expect("checks");
    for name in [
        "cpu_tasks_remainder_in_band",
        "encode_job_rows_within_parent",
    ] {
        let c = listed.iter().find(|c| c["name"] == name).expect(name);
        assert_eq!(c["evaluated"], false);
        assert!(
            c["detail"]
                .as_str()
                .expect("detail")
                .contains("not evaluated")
        );
    }
}

/// Rows nested in the encode job that sum above it fail the check.
#[test]
fn encode_job_rows_above_their_parent_fail() {
    let report = fixed_report();
    let find = |r: &RunReport| {
        checks(r)
            .into_iter()
            .find(|c| c.name == "encode_job_rows_within_parent")
            .expect("reported")
    };
    let c = find(&report);
    assert!(c.evaluated && c.ok, "{c:?}");

    let mut above = report.clone();
    set_row(&mut above, "encode_job_cpu", 17_699, 1);
    let c = find(&above);
    assert!(
        c.evaluated && !c.ok && c.detail.contains("above encode_job_cpu"),
        "{c:?}"
    );

    let mut equal = report.clone();
    set_row(&mut equal, "encode_job_cpu", 17_700, 1);
    assert!(find(&equal).ok, "equal to the parent is within it");

    let mut gone = report.clone();
    gone.stages.retain(|s| s.name != "enc_bloom_cpu");
    let c = find(&gone);
    assert!(!c.ok && c.detail.contains("enc_bloom_cpu missing"), "{c:?}");
}

/// The stage check holds for a row this change added: missing, repeated, or
/// measured with no samples each fail it, and only it.
#[test]
fn a_new_cpu_row_missing_repeated_or_empty_fails_the_stage_check() {
    let report = fixed_report();
    assert_eq!(failed(&report), Vec::<&str>::new());

    let mut missing = report.clone();
    missing.stages.retain(|s| s.name != "buffer_merge_cpu");
    assert_eq!(failed(&missing), vec!["stage_figures_once"]);

    let mut repeated = report.clone();
    let row = repeated
        .stages
        .iter()
        .find(|s| s.name == "buffer_merge_cpu")
        .expect("row")
        .clone();
    repeated.stages.push(row);
    assert_eq!(failed(&repeated), vec!["stage_figures_once"]);

    let mut empty = report.clone();
    set_row(&mut empty, "buffer_merge_cpu", 1_900, 0);
    assert_eq!(failed(&empty), vec!["stage_figures_once"]);

    let mut unknown = report.clone();
    let mut extra = unknown.stages[0].clone();
    extra.name = "flush_batch_build";
    unknown.stages.push(extra);
    assert_eq!(failed(&unknown), vec!["stage_figures_once"]);

    for removed in ["flush_batch_build", "encode_writer_sections"] {
        assert!(
            !EXPECTED_STAGES.contains(&removed),
            "{removed} was replaced by the CPU rows"
        );
    }
}

/// A wall-clock row among the `cpu_tasks` rows fails the account check.
#[test]
fn a_wall_row_in_cpu_tasks_fails_the_account_check() {
    let mut report = fixed_report();
    let s = report
        .stages
        .iter_mut()
        .find(|s| s.name == "shard_actor_cpu")
        .expect("row");
    s.source = Source::FlushPhase;
    assert_eq!(failed(&report), vec!["stage_accounts_reconcile"]);
    let problems = accounts(&report)[2].problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].contains("shard_actor_cpu has clock wall"),
        "{problems:?}"
    );
}

/// The five task rows of a stage-timing run, read from a real run: every one
/// has samples and CPU, `page_tasks_cpu` included on a write gate with more
/// than one permit and no inline floor, and the rows nest as the accounts say.
#[cfg(feature = "stage-timing")]
#[test]
fn a_stage_timing_run_measures_every_task_row_and_partitions_cpu() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(14), &builds).expect("fixture");
    let cfg = RunConfig {
        write_permits: Some(8),
        write_inline_floor_bytes: Some(1),
        // No timing band at this size: the bounds only reject a negative
        // remainder and keep the check evaluated.
        cpu_remainder_band: Some((0.0, 1e9)),
        ..small_run(Mode::Buffered, TestHooks::default())
    };
    // A page task takes a job only when a tokio worker wakes and wins it from
    // the flush thread, so one run may see none. Both outcomes are asserted.
    let report = run(&fixture, &builds, &cfg).expect("run");
    let page_tasks_seen = report
        .stages
        .iter()
        .find(|s| s.name == "page_tasks_cpu")
        .expect("row")
        .samples
        > 0;
    for name in CPU_TASK_ROWS {
        let s = report.stages.iter().find(|s| s.name == name).expect(name);
        assert_eq!(s.source.clock(), "thread_cpu", "{name}");
        if name == "page_tasks_cpu" && !page_tasks_seen {
            continue;
        }
        assert!(s.samples > 0, "{name}: {s:?}");
        if name == "page_tasks_cpu" {
            assert!(s.total_ns.expect("measured") > 0, "{name}: {s:?}");
        }
    }
    if !page_tasks_seen {
        // Page tasks were possible (8 permits, 1 byte floor) but none won a
        // job, which is a healthy outcome: not evaluated, not failed.
        let c = cpu_tasks_check(&report);
        assert!(!c.evaluated && c.ok, "{c:?}");
        assert_eq!(c.detail, NO_PAGE_TASK_DETAIL);
        assert_eq!(failed(&report), Vec::<&str>::new());
        return;
    }
    let tasks = &accounts(&report)[2];
    assert!(tasks.remainder_ns_per_line() >= 0, "{tasks:?}");
    let job = &accounts(&report)[3];
    assert!(job.sum_ns_per_line <= job.total_ns_per_line, "{job:?}");
    assert_eq!(
        job.sum_ns_per_line.min(1),
        1,
        "the nested rows are not all zero"
    );
    assert_eq!(
        failed(&report),
        Vec::<&str>::new(),
        "{:#?}",
        checks(&report)
    );
    let c = cpu_tasks_check(&report);
    assert!(c.evaluated && c.ok, "{c:?}");
    let table = report_table(&report);
    for needle in [
        "account cpu_tasks:",
        "account encode_job:",
        "account handler:",
    ] {
        assert!(table.contains(needle), "{needle}");
    }
    let json = report_json(&report);
    assert_eq!(json["accounts"].as_array().expect("accounts").len(), 5);
}

/// Without the feature only the bench-side poll clock reads: the in-place
/// rows are not available and the two checks are not evaluated.
#[cfg(not(feature = "stage-timing"))]
#[test]
fn a_default_build_measures_the_handler_poll_clock_only() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(15), &builds).expect("fixture");
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    let handler = report
        .stages
        .iter()
        .find(|s| s.name == "handler_poll_cpu")
        .expect("row");
    assert!(
        handler.samples >= 8,
        "one poll per request at least: {handler:?}"
    );
    assert!(handler.us_per_line().is_some(), "{handler:?}");
    for name in CPU_TASK_ROWS.iter().filter(|n| **n != "handler_poll_cpu") {
        let s = report.stages.iter().find(|s| s.name == *name).expect(name);
        assert!(matches!(s.source, Source::NotAvailable(_)), "{name}: {s:?}");
    }
    for name in [
        "cpu_tasks_remainder_in_band",
        "encode_job_rows_within_parent",
        "blake3_callers_in_band",
    ] {
        let c = checks(&report)
            .into_iter()
            .find(|c| c.name == name)
            .expect(name);
        assert!(!c.evaluated && c.ok, "{c:?}");
        assert!(c.detail.contains("stage-timing"), "{c:?}");
    }
    assert_eq!(
        failed(&report),
        Vec::<&str>::new(),
        "{:#?}",
        checks(&report)
    );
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

/// A stage-timing run carries the three BLAKE3 caller rows in its table with
/// exact call counts for the stream id (one per `ScopeLogs` sent, 8 requests
/// of 10) and the tenant hash (three per request), and a bloom key count the
/// flushes recorded inside a range.
#[cfg(feature = "stage-timing")]
#[test]
fn a_stage_timing_run_reports_each_blake3_caller_once() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(16), &builds).expect("fixture");
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    let table = report_table(&report);
    let row = |name: &str| {
        let hits: Vec<_> = report.stages.iter().filter(|s| s.name == name).collect();
        assert_eq!(hits.len(), 1, "{name}");
        assert_eq!(
            table.lines().filter(|l| l.starts_with(name)).count(),
            1,
            "{name}"
        );
        assert_eq!(hits[0].source, Source::Replay, "{name}");
        assert_eq!(hits[0].basis_lines, 1_600, "{name}");
        (hits[0].samples, hits[0].input_bytes.expect("hashed bytes"))
    };
    let (stream_ids, stream_bytes) = row("blake3_stream_id");
    assert_eq!(stream_ids, 80);
    // Every preimage holds 27 resource attributes after the 18-byte domain.
    assert!(stream_bytes > 80 * (18 + 27 * 4), "{stream_bytes}");
    // 15 domain bytes and the 12 of `bench-tenant`.
    assert_eq!(row("blake3_tenant_hash"), (24, 24 * 27));
    let (keys, key_bytes) = row("blake3_bloom_keys");
    // With one block per shard the fixture's records make 13,173 distinct keys.
    // A flush cut early splits a shard's rows over more blocks, one per
    // request at most, and each block hashes its own keys.
    const ONE_BLOCK_PER_SHARD: u64 = 13_173;
    assert!(
        (ONE_BLOCK_PER_SHARD..=8 * ONE_BLOCK_PER_SHARD).contains(&keys),
        "{keys} keys"
    );
    assert!(
        (13 * keys..=(12 + 64) * keys).contains(&key_bytes),
        "{key_bytes} bytes over {keys} keys"
    );
    let c = blake3_check(&report);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert!(
        c.detail.contains("the grouped shape (measured: cluster)"),
        "{c:?}"
    );
}

// ---------------------------------------------------------------------------
// Cluster shape
// ---------------------------------------------------------------------------

fn str_attr(attrs: &[KeyValue], key: &str) -> String {
    attrs
        .iter()
        .find(|kv| kv.key == key)
        .and_then(|kv| kv.value.as_ref())
        .and_then(|v| v.value.as_ref())
        .map(|v| match v {
            any_value::Value::StringValue(s) => s.clone(),
            other => format!("{other:?}"),
        })
        .unwrap_or_else(|| panic!("no attribute {key}"))
}

fn stream_of(rl: &opentelemetry_proto::tonic::logs::v1::ResourceLogs) -> (String, String) {
    let resource = rl.resource.as_ref().expect("resource");
    (
        str_attr(&resource.attributes, "host.name"),
        str_attr(&resource.attributes, "service.name"),
    )
}

fn decode_all(fixture: &Fixture) -> Vec<ExportLogsServiceRequest> {
    (0..fixture.bodies.len())
        .map(|i| fixture.decode_request(i).expect("decode"))
        .collect()
}

#[test]
fn cluster_fixture_has_the_cluster_request_shape() {
    let fixture = Fixture::build(&cluster(7), &FixtureBuilds::default()).expect("fixture");
    assert_eq!(fixture.bodies.len(), 3);
    assert_eq!(fixture.config.shape, RequestShape::Cluster);
    let rules = IpcryptPolicy::disabled()
        .rules_for(&TenantId::new(TENANT))
        .expect("rules");
    let mut levels = HashSet::new();
    let mut record_attrs = BTreeSet::new();
    let mut body_lens = (usize::MAX, 0);
    let (mut records, mut resource_logs) = (0usize, 0usize);
    let mut last_ts: HashMap<LogStreamId, i64> = HashMap::new();
    let mut ts_increasing = true;
    for (i, req) in decode_all(&fixture).into_iter().enumerate() {
        let mut streams = HashSet::new();
        for rl in &req.resource_logs {
            let keys: Vec<&str> = rl
                .resource
                .as_ref()
                .expect("resource")
                .attributes
                .iter()
                .map(|kv| kv.key.as_str())
                .collect();
            assert_eq!(keys, ["host.name", "service.name"], "resource attributes");
            streams.insert(stream_of(rl));
            assert_eq!(rl.scope_logs.len(), 1, "one ScopeLogs");
            let sl = &rl.scope_logs[0];
            assert!(sl.scope.as_ref().is_none_or(|s| s.attributes.is_empty()));
            resource_logs += 1;
            for rec in &sl.log_records {
                records += 1;
                record_attrs.insert(rec.attributes.len());
                let keys: Vec<&str> = rec.attributes.iter().map(|kv| kv.key.as_str()).collect();
                assert_eq!(keys[..HOST_FIELDS], ["zone", "instance_type", "os_image"]);
                assert!(!keys.contains(&"host.name") && !keys.contains(&"service.name"));
                levels.insert(rec.severity_text.clone());
                if let Some(any_value::Value::StringValue(b)) =
                    rec.body.as_ref().and_then(|b| b.value.as_ref())
                {
                    body_lens.0 = body_lens.0.min(b.len());
                    body_lens.1 = body_lens.1.max(b.len());
                }
            }
        }
        assert_eq!(
            streams.len(),
            req.resource_logs.len(),
            "request {i}: one ResourceLogs per stream present"
        );
        assert!(
            (1_500..=1_800).contains(&streams.len()),
            "request {i}: {} streams",
            streams.len()
        );
        assert_eq!(fixture.stats.streams_per_request[i], streams.len());
        let out = ravel_otlp::normalize_logs(req, &LogIngestLimits::default(), &rules, now_ns());
        assert!(out.rejected.is_empty(), "request {i} rejected records");
        assert_eq!(out.records.len(), 2_000);
        let ids: HashSet<LogStreamId> = out.records.iter().map(|r| r.stream_id).collect();
        assert_eq!(
            ids.len(),
            streams.len(),
            "one server stream per (host, app)"
        );
        for rec in out.records {
            if let Some(prev) = last_ts.insert(rec.stream_id, rec.ts_ns) {
                ts_increasing &= rec.ts_ns > prev;
            }
        }
    }
    let mean = records as f64 / resource_logs as f64;
    assert!(
        (1.0..2.0).contains(&mean),
        "{mean} records per ResourceLogs"
    );
    assert_eq!(fixture.stats.records_per_resource_logs(), mean);
    let (lo, hi) = (record_attrs.first().copied(), record_attrs.last().copied());
    assert!(
        lo >= Some(25) && hi <= Some(35),
        "record attributes {record_attrs:?}"
    );
    assert_eq!(
        levels,
        HashSet::from(["debug", "info", "warning", "error"].map(String::from))
    );
    assert!(
        body_lens.0 >= CLUSTER_BODY_MIN_BYTES && body_lens.1 <= CLUSTER_BODY_MAX_BYTES,
        "message lengths {body_lens:?}"
    );
    assert_eq!(fixture.stats.resource_attr_counts, BTreeSet::from([2]));
    assert_eq!(fixture.stats.scope_attr_counts, BTreeSet::from([0]));
    // The generator's lines are roughly 0.6 to 1.0 KB; this fixture's key
    // names and values land near the top of that.
    let per_line = fixture.stats.wire_bytes_per_line();
    assert!(
        (600.0..=1_100.0).contains(&per_line),
        "{per_line} wire bytes per line"
    );
    assert!(ts_increasing, "timestamps increase within each stream");
}

#[test]
fn cluster_stream_draw_spans_the_whole_fleet() {
    let fixture = Fixture::build(&cluster(21), &FixtureBuilds::default()).expect("fixture");
    let mut hosts = HashSet::new();
    let mut apps = HashSet::new();
    let mut streams = HashSet::new();
    let (mut groups, mut one_or_two) = (0usize, 0usize);
    for req in decode_all(&fixture) {
        for rl in &req.resource_logs {
            let (host, app) = stream_of(rl);
            hosts.insert(host.clone());
            apps.insert(app.clone());
            streams.insert((host, app));
            groups += 1;
            one_or_two += usize::from(rl.scope_logs[0].log_records.len() <= 2);
        }
    }
    assert_eq!(hosts.len(), 125);
    assert_eq!(apps.len(), 40);
    // 6,000 draws over 5,000 streams leave about 3,494 distinct.
    assert!(
        (3_200..=3_800).contains(&streams.len()),
        "{} streams",
        streams.len()
    );
    assert_eq!(fixture.stats.streams_present, streams.len());
    // A stream present in a request holds 1 line 81% and 2 lines 16% of the
    // time (Poisson 0.4 given at least one).
    let share = one_or_two as f64 / groups as f64;
    assert!(share >= 0.95, "{share} of streams carry one or two lines");
    for h in &hosts {
        let (word, index) = h.split_at(h.len() - 2);
        assert!(
            !word.is_empty() && word.bytes().all(|b| b.is_ascii_lowercase()),
            "{h}"
        );
        assert!(index.bytes().all(|b| b.is_ascii_digit()), "{h}");
    }
    for a in &apps {
        let word = a.trim_end_matches(|c: char| c.is_ascii_digit());
        assert!(word.len() < a.len(), "{a}");
        assert!(
            !word.is_empty() && word.bytes().all(|b| b.is_ascii_lowercase()),
            "{a}"
        );
    }
}

#[test]
fn cluster_hosts_and_apps_carry_fixed_field_sets() {
    assert_eq!(FIELD_POOL, 60);
    assert_eq!(
        CONSTANT_FIELDS
            .iter()
            .filter(|k| **k == CONSTANT_INT_FIELD)
            .count(),
        1
    );
    let enum_keys: HashSet<&str> = ENUM_FIELDS.iter().map(|(k, _)| *k).collect();
    let fixture = Fixture::build(&cluster(17), &FixtureBuilds::default()).expect("fixture");
    let mut host_fields: HashMap<String, HashSet<String>> = HashMap::new();
    let mut app_keys: HashMap<String, HashSet<Vec<String>>> = HashMap::new();
    let mut app_constants: HashMap<String, HashSet<String>> = HashMap::new();
    let mut constant_lens = (usize::MAX, 0);
    for req in decode_all(&fixture) {
        for rl in &req.resource_logs {
            let (host, app) = stream_of(rl);
            for rec in &rl.scope_logs[0].log_records {
                let (h, rest) = rec.attributes.split_at(HOST_FIELDS);
                host_fields
                    .entry(host.clone())
                    .or_default()
                    .insert(format!("{h:?}"));
                app_keys
                    .entry(app.clone())
                    .or_default()
                    .insert(rest.iter().map(|kv| kv.key.clone()).collect());
                let constants: Vec<KeyValue> = rest
                    .iter()
                    .filter(|kv| CONSTANT_FIELDS.contains(&kv.key.as_str()))
                    .cloned()
                    .collect();
                for kv in &constants {
                    match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                        Some(any_value::Value::StringValue(s)) => {
                            constant_lens.0 = constant_lens.0.min(s.len());
                            constant_lens.1 = constant_lens.1.max(s.len());
                        }
                        Some(any_value::Value::IntValue(_)) => {
                            assert_eq!(kv.key, CONSTANT_INT_FIELD)
                        }
                        other => panic!("constant {} holds {other:?}", kv.key),
                    }
                }
                app_constants
                    .entry(app.clone())
                    .or_default()
                    .insert(format!("{constants:?}"));
            }
        }
    }
    assert_eq!(host_fields.len(), 125);
    for (host, sets) in &host_fields {
        assert_eq!(sets.len(), 1, "host {host} keeps one zone, type and image");
    }
    assert_eq!(app_keys.len(), 40);
    let mut sizes = BTreeSet::new();
    for (app, sets) in &app_keys {
        assert_eq!(sets.len(), 1, "app {app} keeps one field list");
        let keys = sets.iter().next().expect("keys");
        let n = keys.len();
        sizes.insert(n);
        assert!((APP_FIELDS.0..=APP_FIELDS.1).contains(&n), "app {app}: {n}");
        let k = per_line_fields_of_each_kind(n);
        let enums = keys
            .iter()
            .filter(|k| enum_keys.contains(k.as_str()))
            .count();
        let constants = keys
            .iter()
            .filter(|k| CONSTANT_FIELDS.contains(&k.as_str()))
            .count();
        assert_eq!(enums, k, "app {app}: per-line enum fields");
        assert_eq!(
            n - constants - enums,
            k,
            "app {app}: high-cardinality fields"
        );
        assert!(k <= HIGH_FIELD_COUNT);
        assert_eq!(app_constants[app].len(), 1, "app {app}: constants hold");
    }
    assert!(sizes.len() > 3, "apps draw varied field counts: {sizes:?}");
    assert!(
        constant_lens.0 >= 2 && constant_lens.1 <= 16,
        "constant values {constant_lens:?}"
    );
}

#[test]
fn cluster_fixture_is_deterministic_for_a_seed() {
    let builds = FixtureBuilds::default();
    let mut config = cluster(11);
    config.base_ts_ns = 1_700_000_000_000_000_000;
    let a = Fixture::build(&config, &builds).expect("a");
    let b = Fixture::build(&config, &builds).expect("b");
    assert!(a.bodies == b.bodies, "same seed, same bytes");
    config.seed = 12;
    let c = Fixture::build(&config, &builds).expect("c");
    assert!(a.bodies != c.bodies, "another seed, other bytes");
}

#[test]
fn cluster_run_passes_every_check() {
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&cluster(30), &builds).expect("fixture");
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    assert_eq!(
        failed(&report),
        Vec::<&str>::new(),
        "{:#?}",
        checks(&report)
    );
    assert_eq!(
        report.bands,
        ShapeBands {
            cpu_remainder_us_per_line: None,
            ..CLUSTER_BANDS
        }
    );
    assert_eq!(report.lines_stored, 6_000);
    assert_eq!(report.streams_stored, fixture.stats.streams_present);
}

#[test]
fn small_cluster_strict_gzip_run_with_typed_columns_passes_every_check() {
    let builds = FixtureBuilds::default();
    let mut config = small_cluster(2);
    config.gzip = true;
    let fixture = Fixture::build(&config, &builds).expect("fixture");
    let mut cfg = small_run(Mode::Strict, TestHooks::default());
    cfg.declare_typed_columns = true;
    let report = run(&fixture, &builds, &cfg).expect("run");
    assert_eq!(
        failed(&report),
        Vec::<&str>::new(),
        "{:#?}",
        checks(&report)
    );
    assert_eq!(report.lines_stored, 1_600);
}

#[test]
fn a_fixture_drawing_from_a_stream_subset_fails_the_stream_band() {
    let builds = FixtureBuilds::default();
    let mut config = cluster(31);
    config.stream_subset = Some(50);
    let fixture = Fixture::build(&config, &builds).expect("fixture");
    assert!(fixture.stats.streams_per_request_min_median_max().2 <= 50);
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    assert_eq!(
        failed(&report),
        vec![
            "streams_per_request_in_band",
            "records_per_resource_logs_in_band"
        ]
    );
}

#[test]
fn resource_attributes_repeated_per_record_fail_the_resource_logs_check() {
    let builds = FixtureBuilds::default();
    let mut config = cluster(32);
    config.resource_logs_per_record = true;
    let fixture = Fixture::build(&config, &builds).expect("fixture");
    assert_eq!(fixture.stats.resource_logs_per_request, vec![2_000; 3]);
    let report = run(
        &fixture,
        &builds,
        &small_run(Mode::Buffered, TestHooks::default()),
    )
    .expect("run");
    assert_eq!(failed(&report), vec!["one_resource_logs_per_stream"]);
}

/// The fixed report as the measured run of cpu-partition.md produced it: the
/// shape's own band, 32 clients, 2,000,000 lines, seed 0x4956, strict mode,
/// every override unset. Each figure scales the fixed report's 1,000 lines
/// by 2,000, so the per-line figures are unchanged.
fn measured_report() -> RunReport {
    const SCALE: u64 = 2_000;
    let mut r = fixed_report();
    for s in &mut r.stages {
        s.total_ns = s.total_ns.map(|t| t * SCALE);
        s.basis_lines *= SCALE;
    }
    r.process_cpu_ns *= SCALE;
    r.lines_sent = FIXED_LINES * SCALE;
    r.clients = 32;
    r.cpu_remainder_band = Some(CLUSTER_EXPECTED_CPU_REMAINDER_US_PER_LINE);
    r.cpu_remainder_band_given = false;
    r
}

/// The measured report with the three BLAKE3 caller rows inside every
/// registered band: 8 bloom keys per line at 0.4 µs, 1,648,000 stream ids at
/// 0.12 µs, 3,000 tenant hashes at 60 ns each.
fn blake3_report() -> RunReport {
    let mut r = measured_report();
    for (name, calls, total_ns) in [
        ("blake3_bloom_keys", 16_000_000, 800_000_000),
        ("blake3_stream_id", 1_648_000, 240_000_000),
        ("blake3_tenant_hash", 3_000, 180_000),
    ] {
        set_hash_row(&mut r, name, calls, total_ns);
    }
    r
}

fn set_hash_row(r: &mut RunReport, name: &str, calls: u64, total_ns: u64) {
    let s = r.stages.iter_mut().find(|s| s.name == name).expect(name);
    s.samples = calls;
    s.total_ns = Some(total_ns);
}

fn blake3_check(report: &RunReport) -> Check {
    let hits: Vec<Check> = checks(report)
        .into_iter()
        .filter(|c| c.name == "blake3_callers_in_band")
        .collect();
    assert_eq!(hits.len(), 1, "the check is reported once");
    hits[0].clone()
}

/// Every caller row must be there exactly once with a figure, in the measured
/// configuration and off it, where only the bands are waived.
#[test]
fn a_blake3_caller_figure_missing_or_doubled_fails_the_check() {
    let sound = blake3_report();
    let c = blake3_check(&sound);
    assert!(c.evaluated && c.ok, "{c:?}");

    let mut off_config = sound.clone();
    off_config.clients = 4;
    let c = blake3_check(&off_config);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert!(
        c.detail.ends_with("differs in 4 clients (measured: 32)"),
        "{c:?}"
    );

    for base in [sound, off_config] {
        for name in BLAKE3_CALLER_ROWS {
            let mut missing = base.clone();
            missing.stages.retain(|s| s.name != name);
            let c = blake3_check(&missing);
            assert!(c.evaluated && !c.ok, "{c:?}");
            assert_eq!(c.detail, format!("{name} present 0 times"));

            let mut doubled = base.clone();
            let row = doubled.stages.iter().find(|s| s.name == name).expect(name);
            let row = row.clone();
            doubled.stages.push(row);
            let c = blake3_check(&doubled);
            assert!(c.evaluated && !c.ok, "{c:?}");
            assert_eq!(c.detail, format!("{name} present 2 times"));

            let mut empty = base.clone();
            set_hash_row(&mut empty, name, 0, 0);
            let c = blake3_check(&empty);
            assert!(c.evaluated && !c.ok, "{c:?}");
            assert_eq!(c.detail, format!("{name} has no figure"));
        }
    }
}

/// Each registered band rejects a figure just past each of its ends and
/// takes the ends themselves.
#[test]
fn a_blake3_caller_figure_outside_its_band_fails_the_check() {
    const LINES: u64 = 2_000_000;
    // (row, calls, CPU ns, the problem named; none when the ends hold).
    let cases: [(&str, u64, u64, Option<&str>); 18] = [
        ("blake3_bloom_keys", LINES / 2, 800_000_000, None),
        ("blake3_bloom_keys", 12 * LINES, 800_000_000, None),
        (
            "blake3_bloom_keys",
            980_000,
            800_000_000,
            Some("bloom calls per line 0.490"),
        ),
        (
            "blake3_bloom_keys",
            24_020_000,
            800_000_000,
            Some("bloom calls per line 12.010"),
        ),
        ("blake3_stream_id", 1_500_000, 240_000_000, None),
        ("blake3_stream_id", 1_800_000, 240_000_000, None),
        (
            "blake3_stream_id",
            1_499_999,
            240_000_000,
            Some("stream id calls 1499999.000"),
        ),
        (
            "blake3_stream_id",
            1_800_001,
            240_000_000,
            Some("stream id calls 1800001.000"),
        ),
        (
            "blake3_stream_id",
            1_648_000,
            98_000_000,
            Some("stream id µs/line 0.049"),
        ),
        (
            "blake3_stream_id",
            1_648_000,
            1_002_000_000,
            Some("stream id µs/line 0.501"),
        ),
        ("blake3_tenant_hash", 3_010, 180_000, None),
        (
            "blake3_tenant_hash",
            2_999,
            180_000,
            Some("tenant hash calls 2999.000"),
        ),
        (
            "blake3_tenant_hash",
            3_011,
            180_000,
            Some("tenant hash calls 3011.000"),
        ),
        // 0.001 of the report's 33.23 µs/line is 66.46 ms.
        ("blake3_tenant_hash", 3_000, 66_459_000, None),
        (
            "blake3_tenant_hash",
            3_000,
            66_461_000,
            Some("tenant hash share 0.001000 not under"),
        ),
        // The other two rows are 240.18 ms of CPU: 0.25 and 1.0 µs/line are
        // 500 ms and 2,000 ms of the three.
        ("blake3_bloom_keys", 16_000_000, 259_820_001, None),
        (
            "blake3_bloom_keys",
            16_000_000,
            257_820_000,
            Some("sum µs/line 0.249"),
        ),
        (
            "blake3_bloom_keys",
            16_000_000,
            1_761_820_000,
            Some("sum µs/line 1.001"),
        ),
    ];
    for (row, calls, total_ns, problem) in cases {
        let mut r = blake3_report();
        set_hash_row(&mut r, row, calls, total_ns);
        let c = blake3_check(&r);
        assert!(c.evaluated, "{row} {calls} {total_ns}: {c:?}");
        assert_eq!(c.ok, problem.is_none(), "{row} {calls} {total_ns}: {c:?}");
        if let Some(problem) = problem {
            let (_, problems) = c.detail.split_once("): ").expect("problems named");
            assert!(problems.starts_with(problem), "{problem}: {c:?}");
            assert!(!problems.contains("; "), "one band broken: {c:?}");
        }
    }

    let mut grouped = blake3_report();
    grouped.shape = RequestShape::Grouped;
    set_hash_row(&mut grouped, "blake3_stream_id", 50_000, 1_000_000);
    let c = blake3_check(&grouped);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert!(
        c.detail
            .ends_with("differs in the grouped shape (measured: cluster)"),
        "{c:?}"
    );

    let mut default_build = blake3_report();
    default_build.stage_timing = false;
    set_hash_row(&mut default_build, "blake3_tenant_hash", 1, 1);
    let c = blake3_check(&default_build);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "not evaluated: build with --features stage-timing"
    );
}

/// The digest the bench replays selects the seven bits the bloom builder sets
/// for the same key, in a one-block filter.
#[test]
fn the_replayed_bloom_key_digest_is_the_builders() {
    for (seed, column, token) in [
        (0u64, 1u32, &b"checkout"[..]),
        (7, 40, b""),
        (u64::MAX, u32::MAX, &[b'x'; 64]),
        (3, 9, &[b'y'; 65]),
    ] {
        let mut b = ravel_codec::bloom::BloomBuilder::new(seed);
        b.insert(column, token);
        let entry = b.finish();
        let bits = &entry[entry.len() - 64..];
        let digest = bloom_key_digest(seed, column, token);
        let word = |i: usize| {
            u64::from_le_bytes(
                digest.as_bytes()[i * 8..(i + 1) * 8]
                    .try_into()
                    .expect("8 bytes"),
            )
        };
        let (g1, g2) = (word(1), word(2) | 1);
        let mut expected = [0u8; 64];
        for i in 0..7u64 {
            let bit = g1.wrapping_add(i.wrapping_mul(g2)) % 512;
            expected[(bit / 8) as usize] |= 1 << (bit % 8);
        }
        assert_eq!(bits, &expected[..], "{seed} {column} {}", token.len());
    }
}

/// Synthetic token lengths keep the recorded mean and are its floor or
/// ceiling.
#[test]
fn synthetic_token_lengths_keep_the_recorded_mean() {
    // 37 bytes over 4 keys: 9.25 a key.
    let lengths = token_lengths(4, 37, 1_000);
    assert_eq!(lengths.len(), 1_000);
    assert_eq!(lengths.iter().sum::<usize>(), 9_250);
    assert_eq!(
        lengths.iter().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([9, 10])
    );
}

/// The default run with a remainder of 1.33 µs per line, over the shape's
/// 0.5 µs ceiling, is evaluated and fails: the waiver does not swallow it.
#[test]
fn the_measured_configuration_still_fails_an_out_of_band_remainder() {
    let r = measured_report();
    assert_eq!(r.lines_sent, 2_000_000);
    let c = cpu_tasks_check(&r);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "remainder 1.330 µs/line, band [0, 0.5]: remainder outside [0, 0.5]"
    );
}

/// Each setting that differs from the measured run, alone, leaves the check
/// not evaluated and names that setting.
#[test]
fn each_setting_off_the_measured_configuration_leaves_the_remainder_band_not_evaluated() {
    type Change = fn(&mut RunReport);
    let cases: [(&str, Change, &str); 12] = [
        ("clients", |r| r.clients = 256, "256 clients (measured: 32)"),
        (
            "lines",
            |r| r.lines_sent = 100_000,
            "100000 lines (measured: 2000000)",
        ),
        ("seed", |r| r.seed = 7, "seed 0x7 (measured: 0x4956)"),
        (
            "mode",
            |r| r.mode = Mode::Buffered,
            "mode buffered (measured: strict)",
        ),
        ("gzip", |r| r.gzip = true, "--gzip (measured: unset)"),
        (
            "declare typed columns",
            |r| r.declare_typed_columns = true,
            "--declare-typed-columns (measured: unset)",
        ),
        (
            "direct decode",
            |r| r.direct_decode = true,
            "--direct-decode (measured: unset)",
        ),
        (
            "flush delay",
            |r| r.flush_delay_set = true,
            "--flush-delay-ms (measured: unset)",
        ),
        (
            "target bytes",
            |r| r.target_bytes_set = true,
            "--target-bytes (measured: unset)",
        ),
        (
            "ingest buffer bytes",
            |r| r.budget_limit_bytes = Some(1 << 30),
            "--max-ingest-buffer-bytes (measured: unset)",
        ),
        (
            "write permits",
            |r| r.write_permits_set = true,
            "a write permit override (measured: unset)",
        ),
        (
            "write inline floor",
            |r| r.write_inline_floor_set = true,
            "a write inline floor override (measured: unset)",
        ),
    ];
    for (label, change, named) in cases {
        let mut r = measured_report();
        change(&mut r);
        let c = cpu_tasks_check(&r);
        assert!(!c.evaluated && c.ok, "{label}: {c:?}");
        assert!(
            c.detail
                .contains("the shape's remainder band was measured with strict mode"),
            "{label}: {c:?}"
        );
        assert!(c.detail.ends_with(named), "{label}: {c:?}");
    }
}

/// Several differing settings are all named in the one reason.
#[test]
fn every_differing_setting_is_named_in_one_reason() {
    let mut r = measured_report();
    r.clients = 256;
    r.gzip = true;
    r.flush_delay_set = true;
    let c = cpu_tasks_check(&r);
    assert!(!c.evaluated, "{c:?}");
    assert!(
        c.detail.ends_with(
            "differs in 256 clients (measured: 32), --gzip (measured: unset), \
             --flush-delay-ms (measured: unset)"
        ),
        "{c:?}"
    );
}

/// The waiver replaces only the band comparison: a run off the measured
/// configuration still fails when its rows sum above process CPU or a task
/// row is not available, and is not evaluated only when it is sound.
#[test]
fn a_waived_run_still_fails_the_band_independent_checks() {
    let mut sound = measured_report();
    sound.gzip = true;
    let c = cpu_tasks_check(&sound);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert!(c.detail.ends_with("--gzip (measured: unset)"), "{c:?}");

    let mut above = sound.clone();
    above.process_cpu_ns /= 2;
    let c = cpu_tasks_check(&above);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert!(c.detail.contains("above process CPU"), "{c:?}");
    assert!(!c.detail.contains("remainder outside"), "{c:?}");

    let mut unavailable = sound.clone();
    let row = unavailable
        .stages
        .iter_mut()
        .find(|s| s.name == "shard_actor_cpu")
        .expect("row");
    row.source = Source::NotAvailable("no thread clock");
    let c = cpu_tasks_check(&unavailable);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert!(c.detail.contains("shard_actor_cpu not available"), "{c:?}");

    let mut missing = sound;
    missing.stages.retain(|s| s.name != "shard_actor_cpu");
    let c = cpu_tasks_check(&missing);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert!(c.detail.contains("shard_actor_cpu missing"), "{c:?}");
}

/// When no page task could have run and the run is off the measured
/// configuration too, the not-evaluated detail names both reasons.
#[test]
fn an_impossible_page_task_and_an_unmeasured_run_are_both_named() {
    let mut r = measured_report();
    r.gzip = true;
    r.write_permits = 1;
    let c = cpu_tasks_check(&r);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert!(c.detail.contains("1 write permit(s)"), "{c:?}");
    assert!(c.detail.ends_with("--gzip (measured: unset)"), "{c:?}");
}

/// The reason a one-permit run gives for waiving the page-task row and the
/// band.
const ONE_PERMIT_REASON: &str =
    "1 write permit(s): a page task needs a permit besides the flush job's own";

/// A run that could not have produced a page task still fails when its rows
/// sum above process CPU. The remainder is also below the band, which the
/// waiver does not compare.
#[test]
fn a_page_task_waived_run_whose_rows_sum_above_process_cpu_fails() {
    let mut r = fixed_report();
    r.write_permits = 1;
    r.process_cpu_ns = 30_000 * FIXED_LINES;
    let c = cpu_tasks_check(&r);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "remainder -1.900 µs/line, band [0.5, 3]: rows sum 31.900 µs/line above process CPU \
         30.000"
    );
    assert_eq!(failed(&r), vec!["cpu_tasks_remainder_in_band"]);
}

/// A run that could not have produced a page task still fails when another
/// task row is missing. A missing `page_tasks_cpu` row alone does not.
#[test]
fn a_page_task_waived_run_with_a_missing_task_row_fails() {
    let mut r = fixed_report();
    r.write_permits = 1;
    let mut no_flush = r.clone();
    no_flush.stages.retain(|s| s.name != "flush_task_cpu");
    let c = cpu_tasks_check(&no_flush);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "remainder 2.830 µs/line, band [0.5, 3]: flush_task_cpu missing"
    );

    let mut no_page = r;
    no_page.stages.retain(|s| s.name != "page_tasks_cpu");
    let c = cpu_tasks_check(&no_page);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert_eq!(c.detail, format!("not evaluated: {ONE_PERMIT_REASON}"));
}

/// A sound run that could not have produced a page task is not evaluated and
/// names why, with or without page-task samples and with its remainder
/// outside the band.
#[test]
fn a_clean_page_task_waived_run_is_not_evaluated_and_names_the_reason() {
    let mut r = fixed_report();
    r.write_permits = 1;
    let mut empty = r.clone();
    set_row(&mut empty, "page_tasks_cpu", 0, 0);
    let mut outside = r.clone();
    outside.process_cpu_ns += 2_000 * FIXED_LINES;
    for r in [r, empty, outside] {
        let c = cpu_tasks_check(&r);
        assert!(!c.evaluated && c.ok, "{c:?}");
        assert_eq!(c.detail, format!("not evaluated: {ONE_PERMIT_REASON}"));
    }
}

/// A band given with `--cpu-remainder-band` is evaluated whatever else the
/// run changed.
#[test]
fn an_explicit_remainder_band_is_evaluated_off_the_measured_configuration() {
    let mut r = measured_report();
    r.clients = 256;
    r.gzip = true;
    r.cpu_remainder_band_given = true;
    r.cpu_remainder_band = Some((0.0, 0.5));
    let c = cpu_tasks_check(&r);
    assert!(c.evaluated && !c.ok, "{c:?}");
    assert_eq!(
        c.detail,
        "remainder 1.330 µs/line, band [0, 0.5]: remainder outside [0, 0.5]"
    );
    r.cpu_remainder_band = Some((0.0, 2.0));
    let c = cpu_tasks_check(&r);
    assert!(c.evaluated && c.ok, "{c:?}");
}

/// A real `run()` with every setting at its default except the line and client
/// counts waives the band for those two settings and no other, so a wrong
/// wiring of an override flag into the report would show here.
#[cfg(feature = "stage-timing")]
#[test]
fn a_default_run_names_only_its_line_and_client_counts_in_the_waiver() {
    let builds = FixtureBuilds::default();
    let mut config = small(MEASURED_SEED_FOR_TEST);
    config.bands.cpu_remainder_us_per_line = Some((0.0, 0.5));
    let fixture = Fixture::build(&config, &builds).expect("fixture");
    let cfg = small_run(Mode::Strict, TestHooks::default());
    assert_eq!(cfg.clients, 4);
    let report = run(&fixture, &builds, &cfg).expect("run");
    assert_eq!(report.lines_sent, 1_600);
    let c = cpu_tasks_check(&report);
    assert!(!c.evaluated && c.ok, "{c:?}");
    assert!(
        c.detail
            .ends_with("differs in 4 clients (measured: 32), 1600 lines (measured: 2000000)"),
        "{c:?}"
    );
}

/// Records the process CPU clock at `start` and `end`, and how often each ran.
#[derive(Debug, Default)]
struct CpuProbe {
    starts: std::sync::atomic::AtomicU32,
    ends: std::sync::atomic::AtomicU32,
    cpu_at_start_ns: std::sync::atomic::AtomicU64,
    cpu_at_end_ns: std::sync::atomic::AtomicU64,
    /// Call order: start stores 1, end stores 2 over it when start came first.
    order: std::sync::atomic::AtomicU32,
}

/// CPU time one probe call burns on the calling thread, outside its window.
const PROBE_BURN_NS: u64 = 5_000_000;

fn thread_cpu_now_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// Busy-loops until the calling thread has used `PROBE_BURN_NS` of CPU.
fn burn_thread_cpu() {
    let from = thread_cpu_now_ns();
    while thread_cpu_now_ns() - from < PROBE_BURN_NS {
        std::hint::spin_loop();
    }
}

fn process_cpu_now_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

impl logs_ingest_cpu::WindowProbe for CpuProbe {
    fn start(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        self.starts.fetch_add(1, SeqCst);
        self.order.store(1, SeqCst);
        burn_thread_cpu();
        self.cpu_at_start_ns.store(process_cpu_now_ns(), SeqCst);
    }

    fn end(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        self.ends.fetch_add(1, SeqCst);
        let _ = self.order.compare_exchange(1, 2, SeqCst, SeqCst);
        self.cpu_at_end_ns.store(process_cpu_now_ns(), SeqCst);
        burn_thread_cpu();
    }
}

/// The probe's `start` runs once, before the first process CPU read of the
/// timed window, and `end` once, after the last. The probe reads the same
/// clock itself: the window it sees, from its start to its end, must contain
/// the report's process CPU figure, which is the difference of the two reads
/// in `timed_run`. A `start` after the first read, or an `end` before the
/// last, shrinks the probe's window under the report's figure. The probe
/// burns `PROBE_BURN_NS` of thread CPU in `start` before its own read and in
/// `end` after its own read, so either misplacement puts that burn inside the
/// report's figure and outside the probe's window.
#[test]
fn the_window_probe_brackets_the_process_cpu_reads() {
    use std::sync::atomic::Ordering::SeqCst;
    let probe = std::sync::Arc::new(CpuProbe::default());
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&small(31), &builds).expect("fixture");
    let cfg = RunConfig {
        probe: Some(probe.clone()),
        ..small_run(Mode::Buffered, TestHooks::default())
    };
    let report = run(&fixture, &builds, &cfg).expect("run");
    assert_eq!(probe.starts.load(SeqCst), 1);
    assert_eq!(probe.ends.load(SeqCst), 1);
    assert_eq!(probe.order.load(SeqCst), 2, "start did not run before end");
    let window = probe.cpu_at_end_ns.load(SeqCst) - probe.cpu_at_start_ns.load(SeqCst);
    assert!(
        window >= report.process_cpu_ns,
        "probe window {window} ns is shorter than the report's {} ns",
        report.process_cpu_ns
    );
}
