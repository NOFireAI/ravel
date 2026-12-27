//! Ranged GET cost probe (issue #5355, ADR-5480 decision 6; ADR-5173, open
//! question 1): the wall time per GET and per GB of random ranged reads of
//! several sizes, through the object-store adapter the server uses.
//! Report-only. docs/internal/bench-reports.md, "range_get_probe", describes
//! the sequence and the figures.
//!
//! Exit codes: 0 when every cell of every round completed the asked number of
//! GETs, each with exactly the bytes asked for, and each figure is reported
//! once; 1 otherwise or on any error, a usage error included. A run that fails
//! writes no report.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use bytes::Bytes;
use clap::{Parser, ValueEnum};
use ravel_bench::range_get_probe::{
    Cell, ProbeConfig, ProbeReport, ProbeStore, list_objects, plan, run,
};
use ravel_bench::token_census;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::s3::S3Store;
use ravel_object_store::{ObjectStoreBackend, PutOptions, StoreMetrics};
use serde::Serialize;

const FIXTURE_PREFIX: &str = "range-get-probe-fixture/";

/// One object under the smallest default range, one exactly as large, and at
/// least one that every default range fits in.
const FIXTURE_SIZES: [usize; 6] = [10_000, 16_384, 70_000, 600_000, 3_400_000, 4_000_000];

#[derive(Copy, Clone, Debug, ValueEnum)]
enum StoreKind {
    /// S3 from the `RAVEL_S3_*` environment.
    S3,
}

#[derive(Parser, Debug)]
#[command(about = "Ranged GET cost probe: wall time per GET and per GB at several range sizes")]
struct Args {
    #[arg(long, value_enum, default_value_t = StoreKind::S3)]
    store: StoreKind,
    /// Read six objects of 10,000 to 4,000,000 bytes that the tool puts in an
    /// in-process memory store.
    #[arg(long, conflicts_with_all = ["store", "prefixes"])]
    fixture: bool,
    /// A key prefix whose objects are read, for example `t/<hash>/l/l0/`
    /// (repeatable).
    #[arg(long = "prefix", required_unless_present = "fixture")]
    prefixes: Vec<String>,
    /// The cells, comma separated: a range size in bytes, or `whole` for whole
    /// objects.
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "16384,65536,524288,3400000,whole"
    )]
    sizes: Vec<Cell>,
    /// GETs per cell and round.
    #[arg(long, default_value_t = 2000)]
    requests: usize,
    /// GETs in flight at most.
    #[arg(long, default_value_t = 32)]
    permits: usize,
    /// Rounds; every second one runs the cells in reverse order.
    #[arg(long, default_value_t = 3)]
    rounds: usize,
    /// Seed of the drawn objects and offsets.
    #[arg(long, default_value_t = 5355)]
    seed: u64,
    /// Where to write the JSON report.
    #[arg(long, default_value = "range_get_probe.json")]
    out: PathBuf,
}

#[derive(Serialize)]
struct Report<'a> {
    git: String,
    arch: String,
    nproc: usize,
    prefixes: &'a [String],
    /// Listed keys no read can address. They are not among the objects.
    unaddressable_keys: u64,
    #[serde(flatten)]
    probe: ProbeReport,
}

fn main() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(e) => {
            let _ = e.print();
            return ExitCode::from(u8::from(e.use_stderr()));
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: runtime: {e}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(probe(args)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(1)
        }
    }
}

/// The store to read and the prefixes to list in it.
async fn open(args: &Args) -> Result<(ProbeStore, Vec<String>), String> {
    let metrics = Arc::new(StoreMetrics::default());
    if args.fixture {
        let memory = MemoryStore::with_page_size(2);
        for size in FIXTURE_SIZES {
            memory
                .put(
                    &format!("{FIXTURE_PREFIX}{size:07}"),
                    Bytes::from(vec![0x5a; size]),
                    PutOptions::default(),
                )
                .await
                .map_err(|e| format!("write the fixture: {e}"))?;
        }
        let store = ProbeStore::new(Arc::new(memory), metrics, false);
        return Ok((store, vec![FIXTURE_PREFIX.to_string()]));
    }
    let StoreKind::S3 = args.store;
    let s3 = S3Store::with_metrics(
        ravel_bench::harness::s3_config_from_env(),
        Arc::clone(&metrics),
    )
    .map_err(|e| format!("S3 store: {e}"))?;
    let store = ProbeStore::new(Arc::new(s3), metrics, true);
    Ok((store, args.prefixes.clone()))
}

async fn probe(args: Args) -> Result<(), String> {
    let (store, prefixes) = open(&args).await?;
    let config = ProbeConfig {
        cells: args.sizes,
        requests: args.requests,
        permits: args.permits,
        rounds: args.rounds,
        seed: args.seed,
    };
    let (objects, unaddressable) = list_objects(&store, &prefixes).await?;
    if unaddressable > 0 {
        eprintln!("warning: {unaddressable} listed keys cannot be addressed and are not read");
    }
    let planned_bytes = plan(&objects, &config)?.bytes();
    let (git, arch, nproc, _) = token_census::host();
    println!(
        "stamp git={git} arch={arch} nproc={nproc} prefixes={} objects={} object_bytes={} \
         permits={} requests={} rounds={} seed={} planned_bytes={planned_bytes}",
        prefixes.join(","),
        objects.len(),
        objects.iter().map(|o| o.size).sum::<u64>(),
        config.permits,
        config.requests,
        config.rounds,
        config.seed,
    );
    let report = Report {
        git,
        arch,
        nproc,
        prefixes: &prefixes,
        unaddressable_keys: unaddressable,
        probe: run(&store, &objects, &config).await?,
    };
    for (name, value) in report.probe.figures() {
        if value.fract() == 0.0 && value < 1e15 {
            println!("figure {name} {}", value as u64);
        } else {
            println!("figure {name} {value:.6}");
        }
    }
    let json = serde_json::to_string_pretty(&report).map_err(|e| format!("report: {e}"))?;
    std::fs::write(&args.out, json).map_err(|e| format!("write {}: {e}", args.out.display()))
}
