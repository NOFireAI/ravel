//! CPU per log line on the OTLP/HTTP logs ingest path, in process, by stage
//! (issue #4956). See benchmarks/logs-ingest-cpu/README.md for how to run it
//! and what each figure means.
//!
//! Requests default to the cluster benchmark's shape, one `ResourceLogs` per
//! (host, app) stream with about 1.2 records each; `--shape grouped` sends the
//! first round's 50 streams of 40 records per request.
//!
//! Prints one text table per repetition and a summary to stderr, one JSON
//! object to stdout, and exits non-zero when any repetition fails a check.
//!
//! `--direct-decode` runs the gateway state with `--logs-direct-decode` on.
//! `--paired` runs the direct-decode comparison instead of repetitions: off
//! and on interleaved in each round from one fixture, then a byte comparison
//! of the two arms' objects (issue #5224).
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

use std::time::{Duration, Instant};

use logs_ingest_cpu::{
    Fixture, FixtureBuilds, FixtureConfig, Mode, PAIRED_BUILT_IN_BANDS, PAIRED_FIGURES,
    PinnedWriter, RequestShape, RunConfig, RunReport, checks, cpu_band_flags_note,
    cpu_band_model_note, cpu_remainder_band_model_note, figure_band_checks, host_cpu_model,
    inside_band, load_ceiling, load1, loadavg, now_ns, object_hash_mismatches, paired_figures,
    paired_summary, report_json, report_table, run,
};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const USAGE: &str = "logs_ingest_cpu [--shape cluster|grouped] [--lines N] [--clients N] \
[--reps N] [--seed N] [--gzip] [--declare-typed-columns] [--flush-delay-ms N] \
[--mode strict|buffered] [--rows-per-object-band LO,HI] [--replay-requests N] \
[--target-bytes N] [--max-ingest-buffer-bytes N] [--enforce-cpu-band] [--direct-decode] \
[--cpu-remainder-band LO,HI] [--paired [--rounds N] [--expect FIGURE=LO,HI]...]";

/// Fewest rounds the paired summary takes.
const MIN_PAIRED_ROUNDS: usize = 5;

/// How long a paired round waits for the load average to fall under the
/// ceiling before it runs anyway and fails its load check.
const LOAD_WAIT: Duration = Duration::from_secs(600);

struct Args {
    shape: RequestShape,
    lines: usize,
    reps: usize,
    seed: u64,
    gzip: bool,
    enforce_cpu_band: bool,
    /// The shape's expected process CPU per line, in µs.
    cpu_band: (f64, f64),
    run: RunConfig,
    paired: bool,
    rounds: usize,
    /// `--expect` bands, by paired figure name, in the order given.
    expect: Vec<(String, (f64, f64))>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        shape: RequestShape::Cluster,
        lines: 2_000_000,
        reps: 3,
        seed: 0x4956,
        gzip: false,
        enforce_cpu_band: false,
        cpu_band: RequestShape::Cluster.expected_cpu_us_per_line(),
        run: RunConfig::default(),
        paired: false,
        rounds: MIN_PAIRED_ROUNDS,
        expect: Vec::new(),
    };
    let mut band_given = false;
    let mut reps_given = false;
    let mut rounds_given = false;
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut value = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            // cargo bench passes --bench to every harness = false target.
            "--bench" => {}
            "--shape" => {
                let v = value("--shape")?;
                args.shape = RequestShape::parse(&v).ok_or_else(|| format!("unknown shape {v}"))?;
            }
            "--lines" => args.lines = parse(&value("--lines")?)?,
            "--clients" => args.run.clients = parse(&value("--clients")?)?,
            "--reps" => {
                args.reps = parse(&value("--reps")?)?;
                reps_given = true;
            }
            "--seed" => args.seed = parse(&value("--seed")?)?,
            "--gzip" => args.gzip = true,
            "--declare-typed-columns" => args.run.declare_typed_columns = true,
            "--flush-delay-ms" => {
                args.run.max_flush_delay =
                    Some(Duration::from_millis(parse(&value("--flush-delay-ms")?)?));
            }
            "--mode" => {
                args.run.mode = match value("--mode")?.as_str() {
                    "strict" => Mode::Strict,
                    "buffered" => Mode::Buffered,
                    other => return Err(format!("unknown mode {other}")),
                }
            }
            "--rows-per-object-band" => {
                let v = value("--rows-per-object-band")?;
                let (lo, hi) = v
                    .split_once(',')
                    .ok_or_else(|| format!("band {v} is not LO,HI"))?;
                args.run.rows_per_object_band = (parse(lo)?, parse(hi)?);
                band_given = true;
            }
            "--cpu-remainder-band" => {
                let v = value("--cpu-remainder-band")?;
                let (lo, hi) = v
                    .split_once(',')
                    .ok_or_else(|| format!("band {v} is not LO,HI"))?;
                let (lo, hi): (f64, f64) = (parse(lo)?, parse(hi)?);
                if lo > hi {
                    return Err(format!("band {v} has LO above HI"));
                }
                args.run.cpu_remainder_band = Some((lo, hi));
            }
            "--target-bytes" => args.run.target_bytes = Some(parse(&value("--target-bytes")?)?),
            "--max-ingest-buffer-bytes" => {
                args.run.max_ingest_buffer_bytes =
                    Some(parse(&value("--max-ingest-buffer-bytes")?)?);
            }
            "--replay-requests" => args.run.replay_requests = parse(&value("--replay-requests")?)?,
            "--enforce-cpu-band" => args.enforce_cpu_band = true,
            "--direct-decode" => args.run.direct_decode = true,
            "--paired" => args.paired = true,
            "--rounds" => {
                args.rounds = parse(&value("--rounds")?)?;
                rounds_given = true;
            }
            "--expect" => {
                let v = value("--expect")?;
                let (name, band) = v
                    .split_once('=')
                    .ok_or_else(|| format!("--expect {v} is not FIGURE=LO,HI"))?;
                if !PAIRED_FIGURES.contains(&name) {
                    return Err(format!(
                        "--expect names unknown figure {name}; the paired mode reports {}",
                        PAIRED_FIGURES.join(", ")
                    ));
                }
                let (lo, hi) = band
                    .split_once(',')
                    .ok_or_else(|| format!("--expect band {band} is not LO,HI"))?;
                let (lo, hi): (f64, f64) = (parse(lo)?, parse(hi)?);
                if lo > hi {
                    return Err(format!("--expect {name}: {lo} is above {hi}"));
                }
                args.expect.push((name.to_string(), (lo, hi)));
            }
            "--help" | "-h" => return Err(USAGE.to_string()),
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    if args.lines == 0 || args.reps == 0 || args.run.clients == 0 {
        return Err("--lines, --reps and --clients must be non-zero".to_string());
    }
    if args.paired {
        if args.run.direct_decode {
            return Err("--paired runs both arms; drop --direct-decode".to_string());
        }
        if reps_given {
            return Err("--paired runs --rounds, not --reps".to_string());
        }
        if args.rounds < MIN_PAIRED_ROUNDS {
            return Err(format!(
                "--paired needs at least {MIN_PAIRED_ROUNDS} rounds"
            ));
        }
    } else if rounds_given || !args.expect.is_empty() {
        return Err("--rounds and --expect need --paired".to_string());
    }
    args.cpu_band = args.shape.expected_cpu_us_per_line();
    if let Some(note) = cpu_band_flags_note(
        args.shape,
        args.enforce_cpu_band,
        args.gzip,
        args.run.declare_typed_columns,
        cfg!(feature = "stage-timing"),
    ) {
        eprintln!("{note}");
    }
    if let Some(note) = cpu_band_model_note(
        args.shape,
        args.enforce_cpu_band,
        host_cpu_model().as_deref(),
    ) {
        eprintln!("{note}");
    }
    if let Some(note) = cpu_remainder_band_model_note(
        args.shape,
        args.run.cpu_remainder_band.is_some(),
        cfg!(feature = "stage-timing"),
        host_cpu_model().as_deref(),
    ) {
        eprintln!("{note}");
    }
    if !band_given {
        args.run.rows_per_object_band = args.shape.rows_per_object_band();
        if args.run.max_flush_delay.is_some() {
            let (lo, hi) = args.run.rows_per_object_band;
            eprintln!(
                "note: --flush-delay-ms changes the flush settings the {} shape's default \
                 rows/object band [{lo}, {hi}] was stated for; pass --rows-per-object-band \
                 for the new settings",
                args.shape.name()
            );
        }
    }
    args.run.rows_per_object_band_given = band_given;
    args.run.validate().map_err(|e| e.to_string())?;
    Ok(args)
}

fn parse<T: std::str::FromStr>(s: &str) -> Result<T, String> {
    s.trim()
        .parse::<T>()
        .map_err(|_| format!("cannot parse {s:?}"))
}

fn median(sorted: &[f64]) -> f64 {
    let n = sorted.len();
    if n % 2 == 1 {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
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
    let malloc_conf = std::env::var(ravel_server::mem_stats::MALLOC_CONF_ENV).ok();
    let _allocator = ravel_server::mem_stats::configure_background_thread(malloc_conf.as_deref());

    // Event time sits inside the ingest window: the last line is 10 minutes
    // before the fixture is built.
    let mut fixture_config = match args.shape {
        RequestShape::Cluster => FixtureConfig::cluster_shape(args.seed, args.lines, 0),
        RequestShape::Grouped => FixtureConfig::grouped_shape(args.seed, args.lines, 0),
    };
    fixture_config.gzip = args.gzip;
    fixture_config.base_ts_ns = now_ns() - fixture_config.ts_span_ns - 10 * 60 * 1_000_000_000;
    let builds = FixtureBuilds::default();
    eprintln!(
        "building fixture: shape {}, {} requests x {} lines, {} streams over {} shards, seed {:#x}",
        fixture_config.shape.name(),
        fixture_config.requests,
        fixture_config.records_per_request,
        fixture_config.streams,
        fixture_config.shards,
        fixture_config.seed
    );
    let fixture = Fixture::build(&fixture_config, &builds).expect("fixture");
    eprintln!("fixture: {}", fixture.stats.summary());
    if args.paired {
        let ok = paired(&args, &fixture_config, &fixture, &builds);
        std::process::exit(if ok { 0 } else { 1 });
    }

    let mut reports = Vec::with_capacity(args.reps);
    let mut failed = false;
    for rep in 0..args.reps {
        let report = run(&fixture, &builds, &args.run).expect("run");
        eprintln!("--- repetition {} of {}", rep + 1, args.reps);
        eprint!("{}", report_table(&report));
        failed |= checks(&report).iter().any(|c| !c.ok);
        reports.push(report);
    }

    let mut cpu: Vec<f64> = reports.iter().map(|r| r.cpu_us_per_line()).collect();
    cpu.sort_by(f64::total_cmp);
    let (min, med, max) = (cpu[0], median(&cpu), cpu[cpu.len() - 1]);
    let (lo, hi) = args.cpu_band;
    let inside = inside_band(args.cpu_band, &cpu);
    eprintln!(
        "--- summary over {} repetitions: process CPU µs/line min {min:.2} median {med:.2} max {max:.2} \
         | expected for the {} shape [{lo}, {hi}]: {} | loadavg now {}",
        reports.len(),
        args.shape.name(),
        if inside { "inside" } else { "OUTSIDE" },
        loadavg()
    );
    if args.enforce_cpu_band && !inside {
        failed = true;
    }
    let out = serde_json::json!({
        "bench": "logs_ingest_cpu",
        "stage_timing": cfg!(feature = "stage-timing"),
        "cores": std::thread::available_parallelism().map_or(1, |n| n.get()),
        "fixture": {
            "shape": fixture_config.shape.name(),
            "seed": fixture_config.seed,
            "requests": fixture_config.requests,
            "records_per_request": fixture_config.records_per_request,
            "streams": fixture_config.streams,
            "hosts": fixture_config.hosts,
            "apps": fixture_config.apps,
            "shards": fixture_config.shards,
            "measured": fixture.stats.json(),
            "gzip": fixture_config.gzip,
            "body_bytes": fixture.bodies.iter().map(|b| b.len() as u64).sum::<u64>(),
        },
        "cpu_us_per_line": {"min": min, "median": med, "max": max},
        "expected_cpu_us_per_line": [lo, hi],
        "cpu_inside_expectation": inside,
        "runs": reports.iter().map(report_json).collect::<Vec<_>>(),
        "ok": !failed,
    });
    println!("{out}");
    if failed {
        std::process::exit(1);
    }
}

/// Waits while the one-minute load average is above the ceiling, at most
/// `LOAD_WAIT`. Returns the load line read last, the seconds waited, and
/// whether the load was under the ceiling when the wait ended.
fn wait_for_load(ceiling: f64) -> (String, u64, bool) {
    let started = Instant::now();
    loop {
        let under = load1().is_some_and(|l| l <= ceiling);
        if under || started.elapsed() >= LOAD_WAIT {
            return (loadavg(), started.elapsed().as_secs(), under);
        }
        std::thread::sleep(Duration::from_secs(15));
    }
}

/// One arm's line in a paired round: CPU per line, the direct-decode
/// counters, and the checks that failed.
fn arm_line(label: &str, r: &RunReport) -> String {
    let failed: Vec<&str> = checks(r).iter().filter(|c| !c.ok).map(|c| c.name).collect();
    let fallbacks: Vec<String> = r
        .direct_fallbacks
        .iter()
        .filter(|(_, n)| *n > 0)
        .map(|(reason, n)| format!("{reason}={n}"))
        .collect();
    format!(
        "{label} cpu {:.3} µs/line wall {:.2} s | direct requests {} of {} | fallbacks {} [{}] | checks {}",
        r.cpu_us_per_line(),
        r.wall_ns as f64 / 1e9,
        r.direct_requests,
        r.requests,
        r.direct_fallbacks_total(),
        fallbacks.join(" "),
        if failed.is_empty() {
            "all pass".to_string()
        } else {
            format!("FAIL {}", failed.join(" "))
        }
    )
}

/// The paired direct-decode comparison. Each round waits for the load check,
/// then runs the two arms from the same fixture, off first in even rounds
/// and on first in odd ones. After the rounds, one client per arm with the
/// age flush out of reach and the writer pinned stores the fixture once
/// more, its records carrying their observed time, and the two arms' object
/// hashes are compared. Returns whether every check and band held.
fn paired(
    args: &Args,
    fixture_config: &FixtureConfig,
    fixture: &Fixture,
    builds: &FixtureBuilds,
) -> bool {
    let ceiling = load_ceiling();
    let mut ok = true;
    let mut off_cpu = Vec::with_capacity(args.rounds);
    let mut on_cpu = Vec::with_capacity(args.rounds);
    let mut rounds_json = Vec::with_capacity(args.rounds);
    eprintln!(
        "paired: {} rounds, shape {}, gzip {}, mode {}, {} clients; load ceiling {ceiling} \
         (1-minute average, half of the CPUs), wait at most {} s",
        args.rounds,
        args.shape.name(),
        args.gzip,
        args.run.mode.name(),
        args.run.clients,
        LOAD_WAIT.as_secs()
    );
    for round in 0..args.rounds {
        let (load, waited_s, under) = wait_for_load(ceiling);
        if !under {
            ok = false;
        }
        let order = if round % 2 == 0 {
            [false, true]
        } else {
            [true, false]
        };
        let mut off = None;
        let mut on = None;
        for direct in order {
            let cfg = RunConfig {
                direct_decode: direct,
                ..args.run.clone()
            };
            let report = run(fixture, builds, &cfg).expect("run");
            eprintln!(
                "--- round {round} arm {}",
                if direct { "on" } else { "off" }
            );
            eprint!("{}", report_table(&report));
            ok &= checks(&report).iter().all(|c| c.ok);
            if direct {
                on = Some(report);
            } else {
                off = Some(report);
            }
        }
        let (off, on) = (off.expect("off arm ran"), on.expect("on arm ran"));
        eprintln!(
            "round {round} load before [{load}] waited {waited_s} s{} order {}",
            if under { "" } else { " LOAD ABOVE CEILING" },
            if order[0] { "on,off" } else { "off,on" }
        );
        eprintln!("round {round} {}", arm_line("off", &off));
        eprintln!("round {round} {}", arm_line("on ", &on));
        eprintln!(
            "round {round} off - on {:.3} µs/line",
            off.cpu_us_per_line() - on.cpu_us_per_line()
        );
        off_cpu.push(off.cpu_us_per_line());
        on_cpu.push(on.cpu_us_per_line());
        rounds_json.push(serde_json::json!({
            "round": round,
            "loadavg_before": load,
            "load_waited_s": waited_s,
            "load_under_ceiling": under,
            "order": if order[0] { "on,off" } else { "off,on" },
            "off": report_json(&off),
            "on": report_json(&on),
        }));
    }
    let summary = paired_summary(&off_cpu, &on_cpu).expect("equal, non-empty rounds");
    eprintln!(
        "paired over {} rounds: off median {:.3} on median {:.3} µs/line | off - on median {:.3} \
         spread {:.3} to {:.3} | median saving {:.2}% of off",
        summary.rounds,
        summary.off_median,
        summary.on_median,
        summary.saving_median,
        summary.saving_min,
        summary.saving_max,
        summary.saving_pct_median
    );

    // The byte comparison.
    let hash_config = FixtureConfig {
        observed_time: true,
        ..fixture_config.clone()
    };
    let hash_fixture = Fixture::build(&hash_config, builds).expect("hash fixture");
    let pinned = PinnedWriter {
        clock_ns: now_ns(),
        rng_seed: 0x5224,
    };
    let hash_cfg = |direct| RunConfig {
        clients: 1,
        mode: Mode::Buffered,
        max_flush_delay: Some(Duration::from_secs(600)),
        pinned_writer: Some(pinned),
        direct_decode: direct,
        ..args.run.clone()
    };
    let hash_off = run(&hash_fixture, builds, &hash_cfg(false)).expect("hash run off");
    let hash_on = run(&hash_fixture, builds, &hash_cfg(true)).expect("hash run on");
    for (label, r) in [("off", &hash_off), ("on ", &hash_on)] {
        eprintln!(
            "bytes {} | objects {}",
            arm_line(label, r),
            r.objects_written
        );
        ok &= checks(r).iter().all(|c| c.ok);
    }
    let mismatches = object_hash_mismatches(&hash_off, &hash_on);
    let compared = hash_off.object_hashes.iter().map(Vec::len).sum::<usize>() as u64;
    eprintln!(
        "bytes: {compared} objects compared, {mismatches} hashes in one arm only \
         (one client, buffered, age flush at 600 s on a pinned clock, observed time set)"
    );

    let figures = paired_figures(&summary, mismatches, compared);
    let mut bands: Vec<(String, (f64, f64))> = PAIRED_BUILT_IN_BANDS
        .iter()
        .map(|(name, band)| (name.to_string(), *band))
        .collect();
    bands.extend(args.expect.iter().cloned());
    let band_checks = figure_band_checks(&figures, &bands);
    for f in &figures {
        let mine: Vec<_> = band_checks.iter().filter(|c| c.figure == f.name).collect();
        if mine.is_empty() {
            eprintln!("figure {:<24} {:>10.3} no band given", f.name, f.value);
        }
        for c in mine {
            eprintln!(
                "figure {:<24} {:>10.3} band [{}, {}] present {} {}",
                f.name,
                f.value,
                c.band.0,
                c.band.1,
                c.present,
                if c.ok { "hit" } else { "MISS" }
            );
        }
    }
    ok &= band_checks.iter().all(|c| c.ok);
    eprintln!(
        "paired: {} | loadavg now {}",
        if ok {
            "every check and band held"
        } else {
            "FAILED"
        },
        loadavg()
    );
    let out = serde_json::json!({
        "bench": "logs_ingest_cpu",
        "paired": true,
        "shape": fixture_config.shape.name(),
        "gzip": fixture_config.gzip,
        "seed": fixture_config.seed,
        "lines": fixture.lines_total(),
        "load_ceiling": ceiling,
        "rounds": rounds_json,
        "summary": {
            "off_median": summary.off_median,
            "on_median": summary.on_median,
            "saving_median": summary.saving_median,
            "saving_min": summary.saving_min,
            "saving_max": summary.saving_max,
            "saving_pct_median": summary.saving_pct_median,
        },
        "bytes": {
            "off": report_json(&hash_off),
            "on": report_json(&hash_on),
            "objects_compared": compared,
            "hash_mismatches": mismatches,
        },
        "figures": figures.iter().map(|f| serde_json::json!({"name": f.name, "value": f.value})).collect::<Vec<_>>(),
        "bands": band_checks.iter().map(|c| serde_json::json!({
            "figure": c.figure, "band": [c.band.0, c.band.1], "present": c.present,
            "value": c.value, "ok": c.ok,
        })).collect::<Vec<_>>(),
        "ok": ok,
    });
    println!("{out}");
    ok
}
