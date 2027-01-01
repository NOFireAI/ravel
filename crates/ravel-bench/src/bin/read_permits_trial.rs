//! Issues #5966 and #5985 trial: one read CPU gate permit against two on a
//! 2-core server, for metrics or, with `--signal logs`, for logs.
//! `ravel_bench::read_permits_trial` documents the processes, the fixture, the
//! cells and the figures, and `read_permits_trial::report` the decision rule.
//!
//! ```sh
//! cargo run --release -p ravel-bench --features saturation --bin read_permits_trial
//! ```
//!
//! Advisory: no CI lane runs the measurement. Linux only, with `taskset` and at
//! least six cores. `--smoke` runs two short cells over a small fixture on
//! three cores or more, to exercise the whole path; its verdict is
//! `could_not_measure`, since it leaves most of the rule's cells out.
//!
//! One JSON document goes to stdout, a table to stderr. Exit 0 for the verdict
//! `flip` or `keep`, 1 when the report fails its own check, 2 when the run
//! itself fails or the host is refused, 3 for `could_not_measure`, 4 when
//! `--part-minutes` left cells for the next invocation.

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use ravel_bench::read_permits_trial::fixture::{FixtureConfig, FixtureShape};
use ravel_bench::read_permits_trial::logs_fixture::LogsFixtureConfig;
use ravel_bench::read_permits_trial::report::{
    Answer, RULE_CLIENTS, RuleLine, check_report, report_json, report_table,
};
use ravel_bench::read_permits_trial::run::run_trial;
use ravel_bench::read_permits_trial::server::{leave_server_cores, own_exe, serve};
use ravel_bench::read_permits_trial::{MIN_HOST_CORES, Parts, TrialConfig, TrialSignal, Writes};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(about = "One read CPU gate permit against two on a 2-core server")]
struct Args {
    #[command(subcommand)]
    command: Option<Role>,
    /// What the server stores, answers queries over and takes writes of.
    #[arg(long, value_enum, default_value_t = TrialSignal::Metrics)]
    signal: TrialSignal,
    /// Load per cell after the warm-up, in seconds.
    #[arg(long, default_value_t = 40.0)]
    seconds: f64,
    #[arg(long, default_value_t = 5.0)]
    warmup_seconds: f64,
    #[arg(long, default_value_t = 3)]
    repetitions: usize,
    /// Most repetitions added to one write mode's cells of 16 clients when
    /// their noise or sample count leaves a rule undecided.
    #[arg(long, default_value_t = 3)]
    max_extra_repetitions: usize,
    /// Writes a second. Calibrated to 0.3 cores of writes alone when not set.
    #[arg(long)]
    write_rate: Option<f64>,
    /// No extra repetition starts that is expected to end past this many
    /// minutes.
    #[arg(long, default_value_t = 75.0)]
    budget_minutes: f64,
    /// Keeps the fixture here and uses it again when its shape matches. A
    /// directory under the temporary directory, removed at the end, when not
    /// set.
    #[arg(long)]
    fixture_dir: Option<PathBuf>,
    /// Keeps every sample here after each cell, and goes on from what is there.
    /// Use it with a kept `--fixture-dir`, or each part builds the fixture
    /// again.
    #[arg(long, requires = "part_minutes")]
    progress_file: Option<PathBuf>,
    /// Starts no cell, after the first, that is expected to end past this many
    /// minutes, and exits with 4 when cells are left. Repeat the command to go on.
    #[arg(long, requires = "progress_file")]
    part_minutes: Option<f64>,
    /// Two short cells over a small fixture, on three cores or more.
    #[arg(long)]
    smoke: bool,
}

#[derive(Subcommand, Debug)]
enum Role {
    /// The server process the trial starts itself as.
    #[command(hide = true)]
    Server {
        #[arg(long)]
        read_permits: usize,
        #[arg(long)]
        fixture_dir: PathBuf,
    },
}

fn main() -> ExitCode {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("error")),
        )
        .with_writer(std::io::stderr)
        .try_init();
    let args = Args::parse();
    let result = match &args.command {
        Some(Role::Server {
            read_permits,
            fixture_dir,
        }) => serve(*read_permits, fixture_dir).map(|()| ExitCode::SUCCESS),
        None => trial(&args),
    };
    result.unwrap_or_else(|err| {
        eprintln!("read_permits_trial: {err:#}");
        ExitCode::from(2)
    })
}

fn config(args: &Args, fixture_dir: PathBuf) -> anyhow::Result<TrialConfig> {
    let full = TrialConfig {
        fixture: match args.signal {
            TrialSignal::Metrics => FixtureShape::Metrics(FixtureConfig::PRODUCTION),
            TrialSignal::Logs => FixtureShape::Logs(LogsFixtureConfig::PRODUCTION),
        },
        fixture_dir,
        clients: RULE_CLIENTS.to_vec(),
        writes: Writes::ALL.to_vec(),
        control_clients: Some(16),
        repetitions: args.repetitions,
        max_extra_repetitions: args.max_extra_repetitions,
        warmup: Duration::try_from_secs_f64(args.warmup_seconds)?,
        window: Duration::try_from_secs_f64(args.seconds)?,
        write_rate: args.write_rate,
        budget: Duration::try_from_secs_f64(args.budget_minutes * 60.0)?,
        parts: args
            .progress_file
            .clone()
            .zip(args.part_minutes)
            .map(|(progress_file, minutes)| {
                anyhow::Ok(Parts {
                    progress_file,
                    length: Duration::try_from_secs_f64(minutes * 60.0)?,
                })
            })
            .transpose()?,
        patience: Duration::from_secs(300),
        min_cores: MIN_HOST_CORES,
    };
    if !args.smoke {
        return Ok(full);
    }
    Ok(TrialConfig {
        fixture: match args.signal {
            TrialSignal::Metrics => FixtureShape::Metrics(FixtureConfig {
                parts: 2,
                series: 50,
                flushes_per_part: 400,
                ..FixtureConfig::PRODUCTION
            }),
            TrialSignal::Logs => FixtureShape::Logs(LogsFixtureConfig {
                parts: 2,
                flushes_per_part: 2,
                ..LogsFixtureConfig::PRODUCTION
            }),
        },
        clients: vec![1],
        writes: vec![Writes::Strict],
        control_clients: None,
        repetitions: 1,
        warmup: Duration::from_millis(500),
        window: Duration::from_secs(3),
        write_rate: Some(args.write_rate.unwrap_or(5.0)),
        // Its figures decide nothing, so it does not wait for a quiet host.
        patience: Duration::ZERO,
        min_cores: 3,
        ..full
    })
}

fn trial(args: &Args) -> anyhow::Result<ExitCode> {
    let (fixture_dir, temporary) = match &args.fixture_dir {
        Some(dir) => (dir.clone(), false),
        None => (
            std::env::temp_dir().join(format!("read-permits-trial-{}", std::process::id())),
            true,
        ),
    };
    let config = config(args, fixture_dir.clone())?;
    let load_cores = leave_server_cores(config.min_cores)?;
    let report = run_trial(&config, &own_exe()?, &load_cores);
    if temporary && fixture_dir.exists() {
        std::fs::remove_dir_all(&fixture_dir)?;
    }
    let Some(report) = report? else {
        return Ok(ExitCode::from(4));
    };
    let text = report_json(&report);
    println!("{text}");
    eprint!("{}", report_table(&report));
    let lines: Vec<String> = report.lines.iter().map(RuleLine::id).collect();
    if let Err(failures) = check_report(&text, &report.plan, &lines) {
        for failure in failures {
            eprintln!("read_permits_trial: CHECK FAIL: {failure}");
        }
        return Ok(ExitCode::from(1));
    }
    Ok(match report.verdict.answer {
        Answer::Flip | Answer::Keep => ExitCode::SUCCESS,
        Answer::CouldNotMeasure => ExitCode::from(3),
    })
}
