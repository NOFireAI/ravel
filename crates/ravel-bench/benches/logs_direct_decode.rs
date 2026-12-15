//! Prototype measurement for issue #4978: thread CPU per log line of turning
//! OTLP/HTTP logs request bodies into the RLOG objects the flush writes, by
//! today's row path (arm R) and by walking the protobuf bytes straight into
//! per-shard columnar batches (the D arms), and the same over gzip bodies
//! (arm RG and the DG-x arms). See benchmarks/logs-ingest-cpu/README.md for
//! what the arms cover.
//!
//! Every arm runs over the same fixture, windowed into objects of
//! `--requests-per-object` requests per shard, and the arms interleave
//! within each round. `--round K --raw FILE` runs only round K and appends
//! it to FILE as one JSON line; `--summarize FILE` prints the summary of
//! every round in FILE. Exits non-zero when any check fails in any round.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

#[path = "common/logs_direct_proto.rs"]
#[allow(dead_code)]
mod logs_direct_proto;

use std::io::Write as _;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use logs_direct_proto::{
    Arm, ArmInput, ArmRun, WalkConfig, bench_identity, checks, gzip_body, run_arm,
};
use logs_ingest_cpu::{Fixture, FixtureBuilds, FixtureConfig, TENANT, loadavg, now_ns};
use ravel_otlp::LogIngestLimits;
use ravel_server::ipcrypt::IpcryptPolicy;
use ravel_types::TenantId;
use serde::{Deserialize, Serialize};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const USAGE: &str = "logs_direct_decode [--lines N] [--rounds N] [--seed N] \
     [--requests-per-object N] [--round K --raw FILE] [--summarize FILE] [--utf8-census]";

const LOAD_WAIT: Duration = Duration::from_secs(600);

/// The minimum rounds a summary is computed over.
const MIN_ROUNDS: usize = 5;

struct Args {
    lines: usize,
    rounds: usize,
    seed: u64,
    requests_per_object: usize,
    round: Option<usize>,
    raw: Option<String>,
    summarize: Option<String>,
    utf8_census: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        lines: 400_000,
        rounds: 5,
        seed: 0x4956,
        requests_per_object: 20,
        round: None,
        raw: None,
        summarize: None,
        utf8_census: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        let parse = |s: String| s.parse::<u64>().map_err(|e| format!("{s}: {e}"));
        match flag.as_str() {
            "--lines" => args.lines = parse(value("--lines")?)? as usize,
            "--rounds" => args.rounds = parse(value("--rounds")?)? as usize,
            "--seed" => args.seed = parse(value("--seed")?)?,
            "--requests-per-object" => {
                args.requests_per_object = parse(value("--requests-per-object")?)? as usize;
            }
            "--round" => args.round = Some(parse(value("--round")?)? as usize),
            "--raw" => args.raw = Some(value("--raw")?),
            "--summarize" => args.summarize = Some(value("--summarize")?),
            "--utf8-census" => args.utf8_census = true,
            // cargo bench passes --bench.
            "--bench" => {}
            "-h" | "--help" => return Err(USAGE.to_string()),
            other => return Err(format!("unknown flag {other}\n{USAGE}")),
        }
    }
    if args.round.is_some() != args.raw.is_some() {
        return Err("--round and --raw go together".to_string());
    }
    if args.round.is_none() && args.summarize.is_none() && args.rounds < MIN_ROUNDS {
        return Err(format!("--rounds must be at least {MIN_ROUNDS}"));
    }
    if args.lines == 0 || args.requests_per_object == 0 {
        return Err("--lines and --requests-per-object must be non-zero".to_string());
    }
    Ok(args)
}

/// Half the host's CPUs: the 1-minute load average above which a round
/// waits before starting.
fn load_ceiling() -> f64 {
    std::thread::available_parallelism().map_or(1, |n| n.get()) as f64 / 2.0
}

fn load1() -> Option<f64> {
    loadavg().split_whitespace().next()?.parse().ok()
}

/// Waits up to `LOAD_WAIT` for the 1-minute load to drop to the ceiling.
/// Returns the wait and whether the load was still above it.
fn wait_for_load() -> (Duration, bool) {
    let start = Instant::now();
    let ceiling = load_ceiling();
    loop {
        match load1() {
            Some(l) if l <= ceiling => return (start.elapsed(), false),
            None => return (start.elapsed(), true),
            Some(_) if start.elapsed() >= LOAD_WAIT => return (start.elapsed(), true),
            Some(_) => std::thread::sleep(Duration::from_secs(15)),
        }
    }
}

fn us_per_line(ns: u64, lines: u64) -> f64 {
    ns as f64 / 1_000.0 / lines as f64
}

fn min_med_max(mut v: Vec<f64>) -> (f64, f64, f64) {
    v.sort_by(f64::total_cmp);
    (v[0], v[v.len() / 2], v[v.len() - 1])
}

/// One arm's run as the raw file keeps it.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct ArmRec {
    arm: String,
    lines_sent: u64,
    whole_ns: u64,
    stages: Vec<(String, u64)>,
    /// blake3 of each object in (window, shard) order; `None` for no object.
    objects: Vec<Option<String>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CheckRec {
    name: String,
    pass: bool,
    detail: String,
}

/// One round as the raw file keeps it.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct RoundRec {
    round: usize,
    unix_s: u64,
    lines: usize,
    seed: u64,
    requests_per_object: usize,
    load_before: String,
    waited_s: f64,
    load_still_high: bool,
    order: Vec<String>,
    arms: Vec<ArmRec>,
    checks: Vec<CheckRec>,
}

impl RoundRec {
    fn arm(&self, arm: Arm) -> &ArmRec {
        self.arms
            .iter()
            .find(|r| r.arm == arm.name())
            .expect("every arm ran")
    }

    fn whole(&self, arm: Arm) -> f64 {
        let r = self.arm(arm);
        us_per_line(r.whole_ns, r.lines_sent)
    }

    fn stage(&self, arm: Arm, name: &str) -> f64 {
        let r = self.arm(arm);
        let ns = r
            .stages
            .iter()
            .find(|(n, _)| n == name)
            .map_or(0, |(_, ns)| *ns);
        us_per_line(ns, r.lines_sent)
    }
}

fn arm_rec(run: &ArmRun) -> ArmRec {
    ArmRec {
        arm: run.arm.name().to_string(),
        lines_sent: run.lines_sent,
        whole_ns: run.stages.whole,
        stages: run
            .stages
            .named()
            .iter()
            .map(|(n, ns)| (n.to_string(), *ns))
            .collect(),
        objects: run
            .objects
            .iter()
            .map(|o| o.as_ref().map(|b| blake3::hash(b).to_hex().to_string()))
            .collect(),
    }
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let result = match &args.summarize {
        Some(path) => summarize_file(path),
        None => {
            if cfg!(debug_assertions) {
                eprintln!("refused: logs_direct_decode measures CPU and runs in release only");
                std::process::exit(2);
            }
            if args.utf8_census {
                utf8_census::run(&args)
            } else {
                run(&args)
            }
        }
    };
    match result {
        Ok(true) => {}
        Ok(false) => std::process::exit(1),
        Err(e) => {
            eprintln!("error: {e:#}");
            std::process::exit(1);
        }
    }
}

fn summarize_file(path: &str) -> anyhow::Result<bool> {
    let text = std::fs::read_to_string(path)?;
    let rounds = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(serde_json::from_str::<RoundRec>)
        .collect::<Result<Vec<_>, _>>()?;
    summarize(&rounds)
}

fn run(args: &Args) -> anyhow::Result<bool> {
    let mut fixture_config = FixtureConfig::cluster_shape(args.seed, args.lines, 0);
    fixture_config.base_ts_ns = now_ns() - fixture_config.ts_span_ns - 10 * 60 * 1_000_000_000;
    let builds = FixtureBuilds::default();
    let fixture = Fixture::build(&fixture_config, &builds)?;
    let ingest_ts_ns = now_ns();
    let rules = IpcryptPolicy::disabled()
        .rules_for(&TenantId::new(TENANT))
        .map_err(|e| anyhow::anyhow!("ipcrypt rules: {e:?}"))?;
    let gz_bodies = fixture
        .bodies
        .iter()
        .map(|b| gzip_body(b))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let input = ArmInput {
        bodies: &fixture.bodies,
        gz_bodies: &gz_bodies,
        lines: &fixture.lines,
        requests_per_object: args.requests_per_object,
        walk: WalkConfig {
            limits: LogIngestLimits::default(),
            ingest_ts_ns,
            shards: fixture_config.shards,
        },
        rules: &rules,
        identity: &bench_identity,
    };
    let windows = fixture.bodies.len() / args.requests_per_object;
    if windows == 0 {
        anyhow::bail!(
            "{} requests make no whole window of {}",
            fixture.bodies.len(),
            args.requests_per_object
        );
    }
    let wire: usize = fixture.bodies.iter().map(|b| b.len()).sum();
    let gz_wire: usize = gz_bodies.iter().map(|b| b.len()).sum();
    println!(
        "fixture: cluster shape, seed {:#x}, {} requests x {} lines, {} shards, {} windows of {} \
         requests, {:.0} wire bytes per line uncompressed, {:.0} gzip, built {} time(s)",
        args.seed,
        fixture.bodies.len(),
        fixture_config.records_per_request,
        fixture_config.shards,
        windows,
        args.requests_per_object,
        wire as f64 / fixture.lines_total() as f64,
        gz_wire as f64 / fixture.lines_total() as f64,
        builds.count(),
    );

    let round_ids: Vec<usize> = match args.round {
        Some(k) => vec![k],
        None => (0..args.rounds).collect(),
    };
    let mut rounds = Vec::new();
    let mut all_pass = true;
    for round in round_ids {
        let (waited, load_still_high) = wait_for_load();
        let load_before = loadavg();
        let mut order = Arm::ALL.to_vec();
        order.rotate_left(round % Arm::ALL.len());
        let mut runs = Vec::new();
        for &arm in &order {
            runs.push(run_arm(arm, &input, &builds, &mut |_| {})?);
        }
        let round_checks = checks(&runs)?;
        let rec = RoundRec {
            round,
            unix_s: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            lines: args.lines,
            seed: args.seed,
            requests_per_object: args.requests_per_object,
            load_before: load_before.trim().to_string(),
            waited_s: waited.as_secs_f64(),
            load_still_high,
            order: order.iter().map(|a| a.name().to_string()).collect(),
            arms: runs.iter().map(arm_rec).collect(),
            checks: round_checks
                .iter()
                .map(|c| CheckRec {
                    name: c.name.to_string(),
                    pass: c.pass,
                    detail: c.detail.clone(),
                })
                .collect(),
        };
        print_round(&rec);
        all_pass &= rec.checks.iter().all(|c| c.pass);
        if let Some(path) = &args.raw {
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)?;
            writeln!(f, "{}", serde_json::to_string(&rec)?)?;
        }
        rounds.push(rec);
    }
    if args.round.is_some() {
        return Ok(all_pass);
    }
    Ok(summarize(&rounds)? && all_pass)
}

fn print_round(r: &RoundRec) {
    println!(
        "round {}: load before {} (waited {:.0} s{}), order {}",
        r.round,
        r.load_before,
        r.waited_s,
        if r.load_still_high {
            ", still above the ceiling"
        } else {
            ""
        },
        r.order.join(" "),
    );
    for a in &r.arms {
        println!(
            "  {:<12} whole {:>7.3} us/line",
            a.arm,
            us_per_line(a.whole_ns, a.lines_sent)
        );
    }
    for c in &r.checks {
        println!(
            "  check {}: {} ({})",
            c.name,
            if c.pass { "pass" } else { "FAIL" },
            c.detail
        );
    }
}

/// The identity direct arm with the lowest median whole figure.
fn best_identity_direct(rounds: &[RoundRec]) -> Arm {
    let median = |arm: Arm| min_med_max(rounds.iter().map(|r| r.whole(arm)).collect()).1;
    Arm::ALL
        .into_iter()
        .filter(|a| a.direct() && !a.gzip())
        .min_by(|a, b| median(*a).total_cmp(&median(*b)))
        .expect("there are identity direct arms")
}

fn summarize(rounds: &[RoundRec]) -> anyhow::Result<bool> {
    if rounds.len() < MIN_ROUNDS {
        anyhow::bail!(
            "{} rounds; a summary needs at least {MIN_ROUNDS}",
            rounds.len()
        );
    }
    let first = &rounds[0];
    if rounds.iter().any(|r| {
        (r.lines, r.seed, r.requests_per_object)
            != (first.lines, first.seed, first.requests_per_object)
    }) {
        anyhow::bail!("rounds of different fixtures");
    }
    let mut ids: Vec<usize> = rounds.iter().map(|r| r.round).collect();
    ids.sort_unstable();
    ids.dedup();
    if ids.len() != rounds.len() {
        anyhow::bail!("a round number appears twice");
    }
    for r in rounds {
        for arm in Arm::ALL {
            if r.arms.iter().filter(|a| a.arm == arm.name()).count() != 1 {
                anyhow::bail!("round {} has no single run of {}", r.round, arm.name());
            }
        }
    }
    let all_pass = rounds.iter().all(|r| r.checks.iter().all(|c| c.pass));

    println!();
    println!(
        "whole-arm thread CPU per line, us, over {} rounds",
        rounds.len()
    );
    println!("{:<12} {:>8} {:>8} {:>8}", "arm", "min", "median", "max");
    for arm in Arm::ALL {
        let (lo, med, hi) = min_med_max(rounds.iter().map(|r| r.whole(arm)).collect());
        println!("{:<12} {lo:>8.3} {med:>8.3} {hi:>8.3}", arm.name());
    }
    println!();
    print!("{:<6} {:<17} {:>6}", "round", "load before", "waited");
    for arm in Arm::ALL {
        print!(" {:>11}", arm.name());
    }
    println!("  order");
    for r in rounds {
        print!(
            "{:<6} {:<17} {:>5.0}s",
            r.round,
            r.load_before
                .split_whitespace()
                .take(3)
                .collect::<Vec<_>>()
                .join(" "),
            r.waited_s
        );
        for arm in Arm::ALL {
            print!(" {:>11.3}", r.whole(arm));
        }
        println!(
            "  {}{}",
            r.order.join(" "),
            if r.load_still_high {
                " (load still above the ceiling)"
            } else {
                ""
            }
        );
    }

    println!();
    println!("median-run stage table, us/line (each arm's run with its median whole figure)");
    let medians: Vec<(&RoundRec, Arm)> = Arm::ALL
        .iter()
        .map(|&arm| {
            let mut by: Vec<&RoundRec> = rounds.iter().collect();
            by.sort_by(|a, b| a.whole(arm).total_cmp(&b.whole(arm)));
            (by[by.len() / 2], arm)
        })
        .collect();
    print!("{:<16}", "stage");
    for (_, arm) in &medians {
        print!(" {:>11}", arm.name());
    }
    println!();
    let stage_names: Vec<String> = first.arms[0]
        .stages
        .iter()
        .map(|(n, _)| n.clone())
        .collect();
    for name in &stage_names {
        print!("{name:<16}");
        for (r, arm) in &medians {
            print!(" {:>11.3}", r.stage(*arm, name));
        }
        println!();
    }
    print!("{:<16}", "unstaged");
    for (r, arm) in &medians {
        let staged: f64 = stage_names.iter().map(|n| r.stage(*arm, n)).sum();
        print!(" {:>11.3}", r.whole(*arm) - staged);
    }
    println!();
    print!("{:<16}", "whole");
    for (r, arm) in &medians {
        print!(" {:>11.3}", r.whole(*arm));
    }
    println!();
    print!("{:<16}", "round");
    for (r, _) in &medians {
        print!(" {:>11}", r.round);
    }
    println!();

    let median_of = |f: &dyn Fn(&RoundRec) -> f64| min_med_max(rounds.iter().map(f).collect()).1;
    let stage_median = |arm: Arm, name: &str| median_of(&|r: &RoundRec| r.stage(arm, name));

    println!();
    println!("median stage per line over every round, us");
    print!("{:<16}", "stage");
    for arm in Arm::ALL {
        print!(" {:>11}", arm.name());
    }
    println!();
    for name in &stage_names {
        print!("{name:<16}");
        for arm in Arm::ALL {
            print!(" {:>11.3}", stage_median(arm, name));
        }
        println!();
    }

    println!();
    println!("saving per line, us, paired within each round");
    for row in [Arm::Row, Arm::RowGz] {
        for arm in Arm::ALL
            .into_iter()
            .filter(|a| a.direct() && a.gzip() == row.gzip())
        {
            let (lo, med, hi) =
                min_med_max(rounds.iter().map(|r| r.whole(row) - r.whole(arm)).collect());
            println!(
                "{} - {:<12} min {lo:.3} median {med:.3} max {hi:.3}",
                row.name(),
                arm.name()
            );
        }
    }
    let (lo, med, hi) = min_med_max(
        rounds
            .iter()
            .map(|r| r.whole(Arm::RowGz) - r.whole(Arm::Row))
            .collect(),
    );
    println!("RG - R           min {lo:.3} median {med:.3} max {hi:.3}");

    let best = best_identity_direct(rounds);
    println!();
    println!(
        "best identity direct arm by median whole: {}; gzip arm with its ordering: {}",
        best.name(),
        best.gzip_twin().name()
    );
    for (name, row, direct) in [
        ("uncompressed", Arm::Row, best),
        ("gzip", Arm::RowGz, best.gzip_twin()),
    ] {
        let r_med = median_of(&|r: &RoundRec| r.whole(row));
        let (s_lo, s_med, s_hi) = min_med_max(
            rounds
                .iter()
                .map(|r| r.whole(row) - r.whole(direct))
                .collect(),
        );
        let enc_row = stage_median(row, "encode");
        let enc_direct = stage_median(direct, "encode");
        let differ = rounds.iter().any(|r| {
            let base = &r.arm(Arm::Row).objects;
            [row, direct].iter().any(|&a| &r.arm(a).objects != base)
        });
        let kill = [
            (
                format!(
                    "saving ({} - {}) < 10% of {}",
                    row.name(),
                    direct.name(),
                    row.name()
                ),
                s_med < 0.10 * r_med,
                format!(
                    "paired median {s_med:.3} [{s_lo:.3}, {s_hi:.3}], {:.1}% of {} median {r_med:.3}; threshold {:.3}",
                    100.0 * s_med / r_med,
                    row.name(),
                    0.10 * r_med
                ),
            ),
            (
                "object bytes differ".to_string(),
                differ,
                format!("over {} rounds, every object against arm R's", rounds.len()),
            ),
            (
                format!(
                    "{} encode > {} encode + 5% of {}",
                    direct.name(),
                    row.name(),
                    row.name()
                ),
                enc_direct - enc_row > 0.05 * r_med,
                format!(
                    "median encode {} {enc_row:.3}, {} {enc_direct:.3}, difference {:.3}; threshold {:.3}",
                    row.name(),
                    direct.name(),
                    enc_direct - enc_row,
                    0.05 * r_med
                ),
            ),
        ];
        println!();
        println!("kill criteria, {name}");
        let mut killed = false;
        for (crit, hit, detail) in &kill {
            killed |= hit;
            println!(
                "  {crit}: {} ({detail})",
                if *hit { "HOLDS" } else { "does not hold" }
            );
        }
        println!(
            "verdict {name}: {}",
            if killed { "KILLED" } else { "not killed" }
        );
    }
    println!();
    println!(
        "checks: {} over {} rounds",
        if all_pass { "all pass" } else { "FAILED" },
        rounds.len(),
    );
    Ok(all_pass)
}

/// The UTF-8 validation each caller on the arms' paths performs, counted
/// from the fixture, the batches arm R builds and the objects it writes,
/// then priced by timing `std::str::from_utf8` over exactly those values,
/// one call per value as the caller makes it, under the thread CPU clock.
mod utf8_census {
    use std::hint::black_box;

    use super::*;
    use logs_direct_proto::{encode, flush_rlog_config, thread_cpu_ns};
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
    use prost::Message as _;
    use ravel_logseg::bloom::BloomBuilder;
    use ravel_logseg::record::{
        COL_BODY, COL_SEVERITY_TEXT, FIRST_DYNAMIC_COL, decode_stream_attrs,
    };
    use ravel_logseg::{AttrValue, ColumnarLogBatch, DynCells, FieldType, RlogConfig, RlogReader};
    use ravel_otlp::{
        NormalizedLogRecord, normalize_logs_projected, project_log_resolved_label_bytes,
    };
    use ravel_types::shard_for_log;

    /// `EXACT_BLOOM_MAX` in crates/ravel-logseg/src/writer.rs: a longer value
    /// is tokenized from its bytes behind an `is_ascii` scan, not validated.
    const EXACT_BLOOM_MAX: usize = 64;
    const REPS: usize = 9;

    fn push_kvs<'a>(out: &mut Vec<&'a [u8]>, kvs: &'a [KeyValue]) {
        for kv in kvs {
            if !kv.key.is_empty() {
                out.push(kv.key.as_bytes());
            }
            push_any(out, kv.value.as_ref());
        }
    }

    /// A oneof string is on the wire even when empty, so prost validates it.
    fn push_any<'a>(out: &mut Vec<&'a [u8]>, v: Option<&'a AnyValue>) {
        if let Some(AnyValue {
            value: Some(any_value::Value::StringValue(s)),
        }) = v
        {
            out.push(s.as_bytes());
        }
    }

    fn push_nonempty<'a>(out: &mut Vec<&'a [u8]>, s: &'a str) {
        if !s.is_empty() {
            out.push(s.as_bytes());
        }
    }

    /// Every string field prost's `string::merge` validates in `req`, in
    /// decode order.
    fn prost_strings<'a>(out: &mut Vec<&'a [u8]>, req: &'a ExportLogsServiceRequest) {
        for rl in &req.resource_logs {
            if let Some(r) = &rl.resource {
                push_kvs(out, &r.attributes);
            }
            for sl in &rl.scope_logs {
                if let Some(sc) = &sl.scope {
                    push_nonempty(out, &sc.name);
                    push_nonempty(out, &sc.version);
                    push_kvs(out, &sc.attributes);
                }
                for lr in &sl.log_records {
                    push_nonempty(out, &lr.severity_text);
                    push_any(out, lr.body.as_ref());
                    push_kvs(out, &lr.attributes);
                    push_nonempty(out, &lr.event_name);
                }
                push_nonempty(out, &sl.schema_url);
            }
            push_nonempty(out, &rl.schema_url);
        }
    }

    #[derive(Clone, Copy)]
    enum Probe {
        Utf8,
        Ascii,
        /// The loop alone, subtracted from the other two.
        Empty,
    }

    /// Median thread CPU, over `REPS` passes, of running `probe` once per
    /// value.
    fn time_ns(values: &[&[u8]], probe: Probe) -> u64 {
        let mut runs = Vec::with_capacity(REPS);
        for _ in 0..REPS {
            let t0 = thread_cpu_ns();
            let mut ok = 0usize;
            for v in values {
                let v = black_box(*v);
                ok += usize::from(match probe {
                    Probe::Utf8 => std::str::from_utf8(v).is_ok(),
                    Probe::Ascii => v.is_ascii(),
                    Probe::Empty => !v.is_empty(),
                });
            }
            black_box(ok);
            runs.push(thread_cpu_ns() - t0);
        }
        runs.sort_unstable();
        runs[REPS / 2]
    }

    /// One object as arm R builds it: its rows in writer order, the batch
    /// `try_from_rows` builds from them, and the row count of each block
    /// the object holds.
    struct Object {
        batch: ColumnarLogBatch,
        blocks: Vec<usize>,
    }

    pub fn run(args: &Args) -> anyhow::Result<bool> {
        let mut fixture_config = FixtureConfig::cluster_shape(args.seed, args.lines, 0);
        fixture_config.base_ts_ns = now_ns() - fixture_config.ts_span_ns - 10 * 60 * 1_000_000_000;
        let fixture = Fixture::build(&fixture_config, &FixtureBuilds::default())?;
        let ingest_ts_ns = now_ns();
        let rules = IpcryptPolicy::disabled()
            .rules_for(&TenantId::new(TENANT))
            .map_err(|e| anyhow::anyhow!("ipcrypt rules: {e:?}"))?;
        let limits = LogIngestLimits::default();
        let shards = fixture_config.shards;
        let rlog = flush_rlog_config();
        let rpo = args.requests_per_object;
        let windows = fixture.bodies.len() / rpo;
        let lines: u64 = fixture.lines[..windows * rpo]
            .iter()
            .map(|n| *n as u64)
            .sum();

        let requests = fixture.bodies[..windows * rpo]
            .iter()
            .map(|b| ExportLogsServiceRequest::decode(&b[..]))
            .collect::<Result<Vec<_>, _>>()?;
        let mut objects = Vec::new();
        for window in 0..windows {
            let mut groups: Vec<Vec<NormalizedLogRecord>> =
                (0..shards).map(|_| Vec::new()).collect();
            for req in &requests[window * rpo..(window + 1) * rpo] {
                let req = req.clone();
                let projected = project_log_resolved_label_bytes(&req, &limits, &rules);
                let out = normalize_logs_projected(req, &limits, &rules, ingest_ts_ns, projected);
                if !out.rejected.is_empty() || out.body_conversions != 0 {
                    anyhow::bail!(
                        "utf8 census: normalize rejected or converted part of a request; \
                         arm R would bail on this fixture"
                    );
                }
                for r in out.records {
                    groups[shard_for_log(&r.stream_id, shards) as usize].push(r);
                }
            }
            for (shard, mut records) in groups.into_iter().enumerate() {
                if records.is_empty() {
                    continue;
                }
                records.sort_by_key(|r| (r.stream_id, r.ts_ns));
                let batch = ColumnarLogBatch::try_from_rows(&records)
                    .map_err(|e| anyhow::anyhow!("try_from_rows: {e}"))?;
                let object = encode(&rlog, shard as u32, window, [batch.clone()])?;
                let dirs = RlogReader::decode_directories(&object, &RlogConfig::default())
                    .map_err(|e| anyhow::anyhow!("decode_directories: {e}"))?;
                let blocks: Vec<usize> = dirs
                    .skip_index()
                    .l0
                    .iter()
                    .map(|e| e.record_count as usize)
                    .collect();
                if blocks.iter().sum::<usize>() != batch.num_rows {
                    anyhow::bail!("blocks hold other rows than the batch");
                }
                objects.push(Object { batch, blocks });
            }
        }

        // (a) prost's string decode in R; the walker's `utf8` in the D arms.
        let mut prost_values = Vec::new();
        for req in &requests {
            prost_strings(&mut prost_values, req);
        }
        // (b) the content check of each pushed batch's Str cells.
        let mut push_values = Vec::new();
        // (c) the bloom's `insert_text` validation, and (e) the `is_ascii`
        // scan of the values too long for it.
        let mut bloom_values = Vec::new();
        let mut long_values = Vec::new();
        let mut bloom_texts = 0u64;
        let mut bloom_skipped = 0u64;
        // (d) the writer's stream blob decode, per stream per object.
        let mut blob_strings: Vec<(String, usize)> = Vec::new();
        let mut residual_rows = 0usize;
        for o in &objects {
            let b = &o.batch;
            residual_rows += b.residual_attrs.iter().filter(|r| !r.is_empty()).count();
            let mut str_cols: Vec<(u32, Vec<Option<&[u8]>>)> = Vec::new();
            let mut numeric = false;
            for (ci, c) in b.dyn_columns.iter().enumerate() {
                numeric |= matches!(
                    c.field_type,
                    FieldType::I64 | FieldType::F64 | FieldType::Bool
                );
                if let DynCells::Str(v) = &c.cells {
                    let mut slot = 0usize;
                    let mut by_row = Vec::with_capacity(b.num_rows);
                    for row in 0..b.num_rows {
                        if c.validity.get(row) {
                            push_values.push(v.get(slot));
                            by_row.push(Some(v.get(slot)));
                            slot += 1;
                        } else {
                            by_row.push(None);
                        }
                    }
                    str_cols.push((FIRST_DYNAMIC_COL + ci as u32, by_row));
                }
            }
            let mut start = 0usize;
            for &n in &o.blocks {
                let rows = start..start + n;
                start += n;
                let mut builder = BloomBuilder::new(rlog.bloom_seed);
                let mut feed = |cid: u32, v: &'_ [u8], bv: &mut Vec<_>, lv: &mut Vec<_>| {
                    if v.len() > EXACT_BLOOM_MAX {
                        lv.push(v.to_vec());
                        return;
                    }
                    let before = builder.staging_counts().texts_skipped;
                    builder.insert_text(cid, v, EXACT_BLOOM_MAX);
                    if builder.staging_counts().texts_skipped == before {
                        bv.push(v.to_vec());
                    }
                };
                for row in rows.clone() {
                    feed(
                        COL_BODY,
                        b.body.get(row),
                        &mut bloom_values,
                        &mut long_values,
                    );
                    feed(
                        COL_SEVERITY_TEXT,
                        b.severity_text.get(row),
                        &mut bloom_values,
                        &mut long_values,
                    );
                }
                for (cid, by_row) in &str_cols {
                    let mut prev: Option<&[u8]> = None;
                    for row in rows.clone() {
                        if let Some(v) = by_row[row]
                            && prev != Some(v)
                        {
                            feed(*cid, v, &mut bloom_values, &mut long_values);
                            prev = Some(v);
                        }
                    }
                }
                let c = builder.staging_counts();
                bloom_texts += c.texts;
                bloom_skipped += c.texts_skipped;
            }
            let mut pairs_numeric = false;
            let mut strings = Vec::new();
            for blob in &b.stream_attrs {
                let s = decode_stream_attrs(blob).map_err(|e| anyhow::anyhow!("blob: {e}"))?;
                for (k, v) in s.resource.iter().chain(&s.scope_attrs) {
                    strings.push(k.clone());
                    match v {
                        AttrValue::Str(x) => strings.push(x.clone()),
                        AttrValue::I64(_) | AttrValue::F64(_) | AttrValue::Bool(_) => {
                            pairs_numeric = true;
                        }
                        _ => {}
                    }
                }
                strings.push(s.scope_name);
                strings.push(s.scope_version);
            }
            // writer.rs decodes every blob once for the column grant, and
            // again for the stamp seeds when the object tracks a name, which
            // any numeric column makes it do.
            let times = if numeric || pairs_numeric { 2 } else { 1 };
            blob_strings.extend(strings.into_iter().map(|s| (s, times)));
        }
        let bloom_refs: Vec<&[u8]> = bloom_values.iter().map(Vec::as_slice).collect();
        let long_refs: Vec<&[u8]> = long_values.iter().map(Vec::as_slice).collect();
        let mut blob_refs: Vec<&[u8]> = Vec::new();
        for (s, times) in &blob_strings {
            for _ in 0..*times {
                blob_refs.push(s.as_bytes());
            }
        }

        println!(
            "utf8 census: {} lines, {} objects, {} blocks, {} rows with residual attributes, \
             bloom insert_text calls {} of which the value cache answered {}",
            lines,
            objects.len(),
            objects.iter().map(|o| o.blocks.len()).sum::<usize>(),
            residual_rows,
            bloom_texts,
            bloom_skipped,
        );
        let streams: usize = objects.iter().map(|o| o.batch.stream_attrs.len()).sum();
        let doubled = blob_strings.iter().filter(|(_, t)| *t == 2).count();
        println!(
            "stream blobs: {streams} over {} objects, {} strings, {doubled} of them decoded twice",
            objects.len(),
            blob_strings.len(),
        );
        println!(
            "{:<34} {:>10} {:>10} {:>9} {:>9} {:>10}",
            "caller", "calls/line", "bytes/line", "ns/call", "loop ns", "us/line"
        );
        let callers: [(&str, &[&[u8]], Probe); 5] = [
            (
                "(a) prost string decode / walker",
                &prost_values,
                Probe::Utf8,
            ),
            ("(b) push_columnar content check", &push_values, Probe::Utf8),
            ("(c) bloom insert_text", &bloom_refs, Probe::Utf8),
            ("(d) writer stream blob decode", &blob_refs, Probe::Utf8),
            ("(e) bloom tokenizer is_ascii", &long_refs, Probe::Ascii),
        ];
        for (name, values, probe) in callers {
            let gross = time_ns(values, probe);
            let empty = time_ns(values, Probe::Empty);
            let ns = gross.saturating_sub(empty);
            let bytes: usize = values.iter().map(|v| v.len()).sum();
            let calls = values.len().max(1) as f64;
            println!(
                "{name:<34} {:>10.3} {:>10.1} {:>9.2} {:>9.2} {:>10.4}",
                values.len() as f64 / lines as f64,
                bytes as f64 / lines as f64,
                ns as f64 / calls,
                empty as f64 / calls,
                us_per_line(ns, lines),
            );
        }
        let non_ascii_long = long_values.iter().filter(|v| !v.is_ascii()).count();
        if non_ascii_long != 0 {
            eprintln!(
                "utf8 census: {non_ascii_long} values over 64 bytes are not ASCII, so the \
                 bloom tokenizer's from_utf8 branch is a UTF-8 caller this census does not count"
            );
            return Ok(false);
        }
        if residual_rows != 0 {
            eprintln!(
                "utf8 census: {residual_rows} rows carry residual attributes, a UTF-8 \
                 caller this census does not count"
            );
            return Ok(false);
        }
        Ok(true)
    }
}
