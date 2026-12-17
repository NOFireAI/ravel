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
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

use std::time::Duration;

use logs_ingest_cpu::{
    Fixture, FixtureBuilds, FixtureConfig, Mode, RequestShape, RunConfig, checks,
    cpu_band_flags_note, cpu_band_model_note, cpu_remainder_band_model_note, host_cpu_model,
    inside_band, loadavg, now_ns, report_json, report_table, run,
};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const USAGE: &str = "logs_ingest_cpu [--shape cluster|grouped] [--lines N] [--clients N] \
[--reps N] [--seed N] [--gzip] [--declare-typed-columns] [--flush-delay-ms N] \
[--mode strict|buffered] [--rows-per-object-band LO,HI] [--replay-requests N] \
[--target-bytes N] [--max-ingest-buffer-bytes N] [--enforce-cpu-band] \
[--cpu-remainder-band LO,HI]";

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
    };
    let mut band_given = false;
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
            "--reps" => args.reps = parse(&value("--reps")?)?,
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
            "--help" | "-h" => return Err(USAGE.to_string()),
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    if args.lines == 0 || args.reps == 0 || args.run.clients == 0 {
        return Err("--lines, --reps and --clients must be non-zero".to_string());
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
