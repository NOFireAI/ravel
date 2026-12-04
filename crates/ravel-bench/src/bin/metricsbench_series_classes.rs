//! What the ADR-4146 series index costs on one metrics part, and what
//! cheaper object-routing forms would cost (issue #4146).
//!
//! `synthetic` drives a scaled cardinality stream through the real ingest
//! flush path into an in-memory store, folds it with the series index on,
//! and analyzes the part beside the batching model's prediction and the
//! fold's own figures. `objects` analyzes a downloaded part: `--objects-list`
//! holds the JSON lines `ravel-cli catalog list --json` prints and
//! `--objects-dir/<key>` each object, the `metricsbench_holders` download
//! format; it reads one object at a time and encodes `class_objects` one
//! leaf at a time, and `--old-path` runs the earlier analysis, which holds
//! every object's series and every `class_objects` entry at once, for
//! comparison. Both modes write one JSON report to `--out`; the analysis
//! and its fields are [`ravel_bench::metrics_series_classes`].
//!
//! A list with no L0 object is a compacted part: its L1 objects are loaded
//! and numbered in the fold's part order, read from each key, and
//! `objects_input.l1_loaded` counts them. A list holding an L0 object gives
//! the same report as before, its L1 objects skipped.
//!
//! In objects mode, `--leaf-read-holders PATH` (a `holders.json`
//! `metricsbench_holders` wrote for the same part) with
//! `--leaf-read-statements ID[,ID]` adds the report's `leaf_reads` key: for
//! each named statement, what reading the index costs per candidate and
//! pass, and where each candidate routes it. Each flag requires the other,
//! and either one beside `--old-path` is refused by the argument parser
//! (exit 2).
//!
//! Exit codes: 0 the report was written; 2 the arguments do not parse; 65
//! the list names no object; 66 an input is unreadable, a list line does
//! not parse or names a level other than L0 or L1, a list with no L0 object
//! holds a key that is not an L1 part key or two objects in equal part
//! order, an object is missing or does not decode, leaf reads are asked of a
//! list with no L0 object, or, before any report is written, the holders file is
//! unreadable or does not parse, a named id is absent from it, repeated in
//! it or named twice, a named statement is not one selector of a metric
//! (not a log metric) with a `label="value"` matcher, the file's
//! `objects_l0` or `objects_l1` differs from the list's L0 or L1 count, or,
//! when the list has no L1 object, a named statement's `named_in_window`
//! differs from the tool's `resolved_objects`; 70 the synthetic
//! ingest or fold failed, or the synthetic analysis does not match the
//! fold's own figures; 74 the report could not be written, which is
//! checked before the fold match.

use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use ravel_bench::metrics_holders::ListedObject;
use ravel_bench::metrics_series_classes::{
    ObjectsPath, SeriesClassRun, SyntheticConfig, run_objects, run_objects_at, run_objects_reads,
    run_synthetic,
};
use ravel_catalog::KeyIndexLeafLimits;

#[derive(Parser, Debug)]
#[command(about = "Measure the ADR-4146 series index and cheaper routing forms on one part")]
struct Args {
    #[command(subcommand)]
    mode: Mode,
}

#[derive(Subcommand, Debug)]
enum Mode {
    /// Ingest a scaled cardinality stream in memory, fold it, analyze it.
    Synthetic {
        #[arg(long, default_value_t = 1)]
        senders: usize,
        #[arg(long, default_value_t = 2_000)]
        series_per_sender: u64,
        #[arg(long, default_value_t = 200)]
        batch_size: usize,
        #[arg(long, default_value_t = 360)]
        steps: u64,
        /// One instance-step in N misses its scrape; 0 disables it.
        #[arg(long, default_value_t = 500)]
        missing_one_in: u64,
        #[arg(long, default_value_t = 50)]
        max_flush_delay_ms: u64,
        /// Ingest shards.
        #[arg(long, default_value_t = 4)]
        shards: u32,
        /// Replaces the manifest's seed.
        #[arg(long)]
        seed: Option<u64>,
        #[arg(long)]
        out: PathBuf,
        /// For tests: marks the analysis as not matching the fold so the
        /// exit-70 path can be driven.
        #[arg(long, hide = true)]
        force_fold_mismatch: bool,
    },
    /// Analyze a downloaded part.
    Objects {
        #[arg(long)]
        objects_list: PathBuf,
        #[arg(long)]
        objects_dir: PathBuf,
        #[arg(long)]
        out: PathBuf,
        /// Run the earlier analysis, which holds every object's series and
        /// every class_objects entry at once; kept only for comparison with
        /// the default, which reads one object at a time and writes the same
        /// report.
        #[arg(long)]
        old_path: bool,
        /// The holders.json metricsbench_holders wrote for the same part,
        /// whose statements give each named statement's promql and fetch
        /// window; requires --leaf-read-statements.
        #[arg(long, requires = "leaf_read_statements", conflicts_with = "old_path")]
        leaf_read_holders: Option<PathBuf>,
        /// Statement ids of the holders file to report leaf reads for, in
        /// this order: what reading the index costs per candidate and pass,
        /// and where each candidate routes the statement (report key
        /// leaf_reads); requires --leaf-read-holders.
        #[arg(
            long,
            value_delimiter = ',',
            requires = "leaf_read_holders",
            conflicts_with = "old_path"
        )]
        leaf_read_statements: Option<Vec<String>>,
    },
}

fn fail(code: u8, message: String) -> ExitCode {
    eprintln!("metricsbench_series_classes: {message}");
    ExitCode::from(code)
}

/// Writes the report; `Err` carries exit 74.
fn write(out: &PathBuf, run: &SeriesClassRun) -> Result<(), ExitCode> {
    let text = serde_json::to_string_pretty(run).map_err(|e| fail(74, e.to_string()))?;
    fs::write(out, text + "\n").map_err(|e| fail(74, format!("{}: {e}", out.display())))?;
    let r = &run.report;
    println!(
        "metricsbench_series_classes: {} mode, {} objects, {} series, {} classes ({:.4} per \
         series), today's index {} B",
        run.mode, r.objects, r.series, r.classes, r.classes_per_series, r.today.total_bytes
    );
    Ok(())
}

fn main() -> ExitCode {
    match Args::parse().mode {
        Mode::Synthetic {
            senders,
            series_per_sender,
            batch_size,
            steps,
            missing_one_in,
            max_flush_delay_ms,
            shards,
            seed,
            out,
            force_fold_mismatch,
        } => {
            let config = SyntheticConfig {
                senders,
                series_per_sender,
                batch_size,
                steps,
                missing_one_in,
                max_flush_delay: Duration::from_millis(max_flush_delay_ms),
                shard_count: shards,
                seed,
            };
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(e) => return fail(70, format!("tokio runtime: {e}")),
            };
            let mut run = match runtime.block_on(run_synthetic(&config)) {
                Ok(run) => run,
                Err(e) => return fail(70, e.to_string()),
            };
            if force_fold_mismatch && let Some(summary) = run.synthetic.as_mut() {
                summary.analysis_matches_fold = false;
            }
            if let Err(code) = write(&out, &run) {
                return code;
            }
            if run.disagrees_with_fold() {
                return fail(
                    70,
                    format!(
                        "the analysis does not match the fold's own figures; see \
                         synthetic.fold and report.today in {}",
                        out.display()
                    ),
                );
            }
            ExitCode::SUCCESS
        }
        Mode::Objects {
            objects_list,
            objects_dir,
            out,
            old_path,
            leaf_read_holders,
            leaf_read_statements,
        } => {
            let statements = match (&leaf_read_holders, &leaf_read_statements) {
                (Some(holders), Some(ids)) => {
                    let text = match fs::read_to_string(holders) {
                        Ok(text) => text,
                        Err(e) => return fail(66, format!("{}: {e}", holders.display())),
                    };
                    match ravel_bench::metrics_series_classes::leaf_read_statements(&text, ids) {
                        Ok(statements) => Some(statements),
                        Err(e) => return fail(66, format!("{}: {e}", holders.display())),
                    }
                }
                _ => None,
            };
            let text = match fs::read_to_string(&objects_list) {
                Ok(text) => text,
                Err(e) => return fail(66, format!("{}: {e}", objects_list.display())),
            };
            let mut listed = Vec::new();
            for (n, line) in text.lines().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<ListedObject>(line) {
                    Ok(object) => listed.push(object),
                    Err(e) => {
                        return fail(
                            66,
                            format!("{} line {}: {e}", objects_list.display(), n + 1),
                        );
                    }
                }
            }
            if listed.is_empty() {
                return fail(65, format!("{} names no object", objects_list.display()));
            }
            let read = |key: &str| {
                let file = objects_dir.join(key);
                fs::read(&file).map_err(|e| format!("{}: {e}", file.display()))
            };
            let ran = if old_path {
                run_objects_at(
                    &listed,
                    read,
                    &KeyIndexLeafLimits::default(),
                    ObjectsPath::WholeLoad,
                )
            } else if let Some(statements) = &statements {
                run_objects_reads(&listed, read, &KeyIndexLeafLimits::default(), statements)
            } else {
                run_objects(&listed, read)
            };
            let run = match ran {
                Ok(run) => run,
                Err(e) => return fail(66, e.to_string()),
            };
            if let Some(input) = &run.objects_input
                && input.skipped_not_l0 > 0
            {
                eprintln!(
                    "metricsbench_series_classes: skipped {} listed L1 objects; ordinals run \
                     over the {} L0 objects only (see order_basis)",
                    input.skipped_not_l0, input.l0_loaded
                );
            }
            match write(&out, &run) {
                Ok(()) => ExitCode::SUCCESS,
                Err(code) => code,
            }
        }
    }
}
