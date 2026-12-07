//! Prototype measurement for issue #4978: thread CPU per log line of turning
//! OTLP/HTTP logs request bodies into the RLOG objects the flush writes, by
//! today's row path (arm R) and by walking the protobuf bytes straight into
//! per-shard columnar batches (arms D-N and D-1), and the same over gzip
//! bodies (arms RG, DG-c and DG-x). See benchmarks/logs-ingest-cpu/README.md
//! for what the arms cover.
//!
//! Every arm runs over the same fixture, windowed into objects of
//! `--requests-per-object` requests per shard, and the arms interleave
//! within each round. Exits non-zero when any check fails in any round.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

#[path = "common/logs_direct_proto.rs"]
#[allow(dead_code)]
mod logs_direct_proto;

use std::time::{Duration, Instant};

use logs_direct_proto::{Arm, ArmInput, ArmRun, Stages, WalkConfig, checks, gzip_body, run_arm};
use logs_ingest_cpu::{Fixture, FixtureBuilds, FixtureConfig, TENANT, loadavg, now_ns};
use ravel_otlp::LogIngestLimits;
use ravel_server::ipcrypt::IpcryptPolicy;
use ravel_types::TenantId;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const USAGE: &str =
    "logs_direct_decode [--lines N] [--rounds N] [--seed N] [--requests-per-object N]";

/// The 1-minute load average above which a round waits before starting.
const LOAD_CEILING: f64 = 8.0;
const LOAD_WAIT: Duration = Duration::from_secs(600);

struct Args {
    lines: usize,
    rounds: usize,
    seed: u64,
    requests_per_object: usize,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        lines: 400_000,
        rounds: 5,
        seed: 0x4956,
        requests_per_object: 20,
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
            // cargo bench passes --bench.
            "--bench" => {}
            "-h" | "--help" => return Err(USAGE.to_string()),
            other => return Err(format!("unknown flag {other}\n{USAGE}")),
        }
    }
    if args.rounds < 5 {
        return Err("--rounds must be at least 5".to_string());
    }
    if args.lines == 0 || args.requests_per_object == 0 {
        return Err("--lines and --requests-per-object must be non-zero".to_string());
    }
    Ok(args)
}

fn load1() -> Option<f64> {
    loadavg().split_whitespace().next()?.parse().ok()
}

/// Waits up to `LOAD_WAIT` for the 1-minute load to drop to the ceiling.
/// Returns the wait and whether the load was still above it.
fn wait_for_load() -> (Duration, bool) {
    let start = Instant::now();
    loop {
        match load1() {
            Some(l) if l <= LOAD_CEILING => return (start.elapsed(), false),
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

struct Round {
    load_before: String,
    waited: Duration,
    load_still_high: bool,
    order: Vec<Arm>,
    runs: Vec<ArmRun>,
}

impl Round {
    fn run(&self, arm: Arm) -> &ArmRun {
        self.runs
            .iter()
            .find(|r| r.arm == arm)
            .expect("every arm ran")
    }

    fn whole(&self, arm: Arm) -> f64 {
        let r = self.run(arm);
        us_per_line(r.stages.whole, r.lines_sent)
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
    if cfg!(debug_assertions) {
        eprintln!("refused: logs_direct_decode measures CPU and runs in release only");
        std::process::exit(2);
    }
    match run(&args) {
        Ok(true) => {}
        Ok(false) => std::process::exit(1),
        Err(e) => {
            eprintln!("error: {e:#}");
            std::process::exit(1);
        }
    }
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

    let mut rounds = Vec::new();
    let mut all_pass = true;
    for round in 0..args.rounds {
        let (waited, load_still_high) = wait_for_load();
        let load_before = loadavg();
        let mut order = Arm::ALL.to_vec();
        order.rotate_left(round % Arm::ALL.len());
        let mut runs = Vec::new();
        for &arm in &order {
            runs.push(run_arm(arm, &input, &builds, &mut |_| {})?);
        }
        let round_checks = checks(&runs)?;
        println!(
            "round {round}: load before {load_before} (waited {:.0} s{}), order {}",
            waited.as_secs_f64(),
            if load_still_high {
                ", still above 8"
            } else {
                ""
            },
            order.iter().map(|a| a.name()).collect::<Vec<_>>().join(" "),
        );
        for run in &runs {
            println!(
                "  {:<4} whole {:>7.3} us/line",
                run.arm.name(),
                us_per_line(run.stages.whole, run.lines_sent)
            );
        }
        for c in &round_checks {
            all_pass &= c.pass;
            println!(
                "  check {}: {} ({})",
                c.name,
                if c.pass { "pass" } else { "FAIL" },
                c.detail
            );
        }
        rounds.push(Round {
            load_before,
            waited,
            load_still_high,
            order,
            runs,
        });
    }

    println!();
    println!(
        "whole-arm thread CPU per line, us, over {} rounds",
        rounds.len()
    );
    println!("{:<5} {:>8} {:>8} {:>8}", "arm", "min", "median", "max");
    for arm in Arm::ALL {
        let (lo, med, hi) = min_med_max(rounds.iter().map(|r| r.whole(arm)).collect());
        println!("{:<5} {lo:>8.3} {med:>8.3} {hi:>8.3}", arm.name());
    }
    for (i, r) in rounds.iter().enumerate() {
        println!(
            "round {i} load {} waited {:.0} s{} order {}",
            r.load_before,
            r.waited.as_secs_f64(),
            if r.load_still_high {
                " (still above 8)"
            } else {
                ""
            },
            r.order
                .iter()
                .map(|a| a.name())
                .collect::<Vec<_>>()
                .join(" ")
        );
    }

    println!();
    println!("median-run stage table, us/line (each arm's run with its median whole figure)");
    let medians: Vec<&ArmRun> = Arm::ALL
        .iter()
        .map(|&arm| {
            let mut by: Vec<&Round> = rounds.iter().collect();
            by.sort_by(|a, b| a.whole(arm).total_cmp(&b.whole(arm)));
            by[by.len() / 2].run(arm)
        })
        .collect();
    print!("{:<16}", "stage");
    for r in &medians {
        print!(" {:>8}", r.arm.name());
    }
    println!();
    let rows = medians[0].stages.named().len();
    for i in 0..rows {
        print!("{:<16}", medians[0].stages.named()[i].0);
        for r in &medians {
            print!(" {:>8.3}", us_per_line(r.stages.named()[i].1, r.lines_sent));
        }
        println!();
    }
    for (label, f) in [
        (
            "unstaged",
            (|s: &ArmRun| s.stages.whole.saturating_sub(s.stages.staged())) as fn(&ArmRun) -> u64,
        ),
        ("whole", |s: &ArmRun| s.stages.whole),
    ] {
        print!("{label:<16}");
        for r in &medians {
            print!(" {:>8.3}", us_per_line(f(r), r.lines_sent));
        }
        println!();
    }

    println!();
    let median_of = |f: &dyn Fn(&Round) -> f64| min_med_max(rounds.iter().map(f).collect()).1;
    let stage = |arm: Arm, pick: fn(&Stages) -> u64| {
        median_of(&|r: &Round| {
            let run = r.run(arm);
            us_per_line(pick(&run.stages), run.lines_sent)
        })
    };
    println!("median inflate per line, us, over every round");
    for arm in Arm::ALL.into_iter().filter(|a| a.gzip()) {
        println!("  {:<4} {:.3}", arm.name(), stage(arm, |s| s.inflate));
    }

    println!();
    println!("saving per line, us, paired within each round");
    let inflate_rg = stage(Arm::RowGz, |s| s.inflate);
    let encode = |arm: Arm| stage(arm, |s| s.encode);
    for enc in ENCODINGS {
        // The gzip encoding's absolute thresholds carry RG's inflate.
        let extra = if enc.row.gzip() { inflate_rg } else { 0.0 };
        let row = enc.row.name();
        let r_med = median_of(&|r: &Round| r.whole(enc.row));
        let mut kill = Vec::new();
        let mut best = f64::INFINITY;
        for arm in enc.direct {
            let (lo, med, hi) = min_med_max(
                rounds
                    .iter()
                    .map(|r| r.whole(enc.row) - r.whole(arm))
                    .collect(),
            );
            println!(
                "{row} - {:<4} min {lo:.3} median {med:.3} max {hi:.3}",
                arm.name()
            );
            kill.push((
                format!("{}: saving < 3", arm.name()),
                med < 3.0,
                format!("median saving {med:.3}"),
            ));
            best = best.min(median_of(&|r: &Round| r.whole(arm)));
        }
        kill.push((
            format!(
                "{row} > {:.3} and the better direct arm > {:.3}",
                27.0 + extra,
                24.0 + extra
            ),
            r_med > 27.0 + extra && best > 24.0 + extra,
            format!("{row} median {r_med:.3}, better direct arm median {best:.3}"),
        ));
        let differ = rounds.iter().any(|r| {
            let base = &r.run(Arm::Row).objects;
            std::iter::once(enc.row)
                .chain(enc.direct)
                .any(|arm| &r.run(arm).objects != base)
        });
        kill.push((
            "object bytes differ from R in an arm of this encoding".to_string(),
            differ,
            format!("in {} rounds", rounds.len()),
        ));
        let (enc_row, enc_merged, enc_r) =
            (encode(enc.row), encode(Arm::DirectOne), encode(Arm::Row));
        for arm in enc.direct.into_iter().filter(|&a| a != Arm::DirectOne) {
            let enc_arm = encode(arm);
            kill.push((
                format!(
                    "{} encode > {row} encode + 1 and merging (D-1 against R) does not recover it",
                    arm.name()
                ),
                enc_arm > enc_row + 1.0 && enc_merged > enc_r + 1.0,
                format!(
                    "median encode {row} {enc_row:.3}, {} {enc_arm:.3}; R {enc_r:.3}, D-1 {enc_merged:.3}",
                    arm.name()
                ),
            ));
        }
        println!();
        println!("kill criteria, {} (threshold offset {extra:.3})", enc.name);
        let mut killed = false;
        for (name, hit, detail) in &kill {
            killed |= hit;
            println!(
                "  {name}: {} ({detail})",
                if *hit { "HOLDS" } else { "does not hold" }
            );
        }
        println!(
            "verdict {}: {}",
            enc.name,
            if killed { "KILLED" } else { "not killed" }
        );
        println!();
    }
    println!("checks: {}", if all_pass { "all pass" } else { "FAILED" });
    Ok(all_pass)
}

/// One request encoding's row arm and the direct arms priced against it.
struct Encoding {
    name: &'static str,
    row: Arm,
    direct: [Arm; 2],
}

const ENCODINGS: [Encoding; 2] = [
    Encoding {
        name: "uncompressed",
        row: Arm::Row,
        direct: [Arm::DirectN, Arm::DirectOne],
    },
    Encoding {
        name: "gzip",
        row: Arm::RowGz,
        direct: [Arm::DirectGzContiguous, Arm::DirectGzChunked],
    },
];
