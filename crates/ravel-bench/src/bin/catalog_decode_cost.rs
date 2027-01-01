//! Measures where the CPU time of one L1 metrics part's catalog decode goes
//! (issue #4861). `ravel_bench::catalog_decode_cost` documents the fixture, the
//! cases, the split, the verdict rule and the checks.
//!
//! ```text
//! cargo run --release -p ravel-bench --bin catalog_decode_cost
//! cargo run --release -p ravel-bench --bin catalog_decode_cost -- \
//!     --series 360 --samples 14400000 --scrape-secs 15 --scrapes-per-flush 11
//! ```
//!
//! The second form is the production shape, about 14.4 million samples in one
//! part of 360 series, 39,996 for each; a decode that matches one series admits
//! 1,279,872 B of provenance to its charge. With
//! `--features compaction-jemalloc` the bin runs under jemalloc, the allocator
//! the `ravel-server` binary installs, and `allocated_bytes` is null.
//!
//! One JSON document goes to stdout, a table to stderr. Exit 1 when the
//! report fails its check, 2 when the run itself fails.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use clap::Parser;
use ravel_bench::catalog_decode_cost::{
    AllocProbe, CatalogCostError, DEFAULT_SAMPLES, DEFAULT_SCRAPE_SECS, DEFAULT_SCRAPES_PER_FLUSH,
    DEFAULT_SERIES, Expected, MIN_REPETITIONS, RunConfig, RunReport, build_fixture, check_report,
    measure, report_json, report_table,
};

#[cfg(all(feature = "compaction-jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(not(all(feature = "compaction-jemalloc", not(target_env = "msvc"))))]
#[global_allocator]
static GLOBAL: &stats_alloc::StatsAlloc<std::alloc::System> = &stats_alloc::INSTRUMENTED_SYSTEM;

#[cfg(all(feature = "compaction-jemalloc", not(target_env = "msvc")))]
const PROBE: AllocProbe = AllocProbe {
    allocator: "jemalloc",
    allocated_bytes: None,
};

#[cfg(not(all(feature = "compaction-jemalloc", not(target_env = "msvc"))))]
const PROBE: AllocProbe = AllocProbe {
    allocator: "system",
    allocated_bytes: Some(|| GLOBAL.stats().bytes_allocated as u64),
};

#[derive(Parser, Debug)]
#[command(about = "CPU cost of one L1 metrics part's catalog decode (issue #4861)")]
struct Args {
    /// Series in the part.
    #[arg(long, default_value_t = DEFAULT_SERIES)]
    series: usize,
    /// Samples in the full part, rounded to whole flushes.
    #[arg(long, default_value_t = DEFAULT_SAMPLES)]
    samples: u64,
    /// Scrape interval in seconds.
    #[arg(long, default_value_t = DEFAULT_SCRAPE_SECS)]
    scrape_secs: i64,
    /// Scrapes one L0 flush holds for every series.
    #[arg(long, default_value_t = DEFAULT_SCRAPES_PER_FLUSH)]
    scrapes_per_flush: i64,
    /// Timed repetitions per case.
    #[arg(long, default_value_t = MIN_REPETITIONS)]
    repetitions: usize,
}

/// Builds the fixture on a runtime that is dropped before the first
/// measurement, so its worker threads add no CPU time to the process figures.
fn run(config: &RunConfig) -> Result<(RunReport, Expected), CatalogCostError> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");
    let fixture = rt.block_on(build_fixture(config))?;
    drop(rt);
    Ok((measure(&fixture, PROBE)?, Expected::of(config)?))
}

fn main() {
    let args = Args::parse();
    let config = RunConfig {
        series: args.series,
        samples: args.samples,
        scrape_secs: args.scrape_secs,
        scrapes_per_flush: args.scrapes_per_flush,
        repetitions: args.repetitions,
    };
    let (report, expected) = match run(&config) {
        Ok(done) => done,
        Err(e) => {
            eprintln!("catalog_decode_cost: {e}");
            std::process::exit(2);
        }
    };
    let text = serde_json::to_string_pretty(&report_json(&report)).expect("render report");
    println!("{text}");
    eprint!("{}", report_table(&report));
    if let Err(failures) = check_report(&text, &expected) {
        for failure in failures {
            eprintln!("catalog_decode_cost: CHECK FAIL: {failure}");
        }
        std::process::exit(1);
    }
    eprintln!("catalog_decode_cost: every structural figure is in band");
}
