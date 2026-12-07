//! A one-pass RLOG merge pipeline over a directory of L0 objects, timed by
//! stage (issue #4944). The library module, `ravel_bench::rlog_scatter_proto`,
//! documents the stages and the checks.
//!
//! Prints a text table, then the report as one JSON object on the last line
//! of stdout. Exits 0 when every check passes, 1 when a check fails (a row
//! count that differs between stages, a stage figure missing from the
//! report, or a parity mismatch against `--l1-dir`), and 2 on a refusal or
//! an error, such as an input that carries a sort descriptor.

use std::path::PathBuf;

use clap::Parser;
use ravel_bench::rlog_scatter_proto::{self as proto, Options};

#[derive(Parser, Debug)]
#[command(about = "One-pass RLOG merge pipeline over L0 objects, timed by stage")]
struct Args {
    /// Directory of the bucket's L0 `.rseg` objects.
    #[arg(long)]
    l0_dir: PathBuf,
    /// Directory for scatter extents.
    #[arg(long)]
    scratch_dir: PathBuf,
    /// Write encoded parts here; without it they are counted and dropped.
    #[arg(long)]
    out_dir: Option<PathBuf>,
    /// The L1 parts the real merge published from the same inputs: writer
    /// settings come from its first part, and each stream's rows are
    /// compared with the pipeline's.
    #[arg(long)]
    l1_dir: Option<PathBuf>,
    /// Threads for decode_gather (per input) and encode (per part).
    #[arg(long, default_value_t = 1)]
    threads: usize,
    /// Use only the first N inputs in canonical order.
    #[arg(long)]
    max_inputs: Option<usize>,
    /// The scatter writer's scratch allowance in bytes.
    #[arg(long, default_value_t = u64::MAX)]
    scratch_limit_bytes: u64,
    /// Estimated rows per stream-ordinal range read back at once.
    #[arg(long, default_value_t = 4_000_000)]
    range_rows: u64,
    /// Most rows in one scatter fragment.
    #[arg(long, default_value_t = 65_536)]
    fragment_rows: usize,
    /// Rows per ordered batch handed to the encoder.
    #[arg(long, default_value_t = 65_536)]
    batch_rows: usize,
    /// Cut a part once the summed heap bytes of its batches reach this.
    #[arg(long, default_value_t = proto::DEFAULT_PART_TARGET_BYTES)]
    part_target_bytes: u64,
    /// The most fragments the order iterator holds open in one stream; a
    /// stream whose fragments overlap deeper than this is refused.
    #[arg(long, default_value_t = ravel_maintain::rlog_scatter_order::DEFAULT_MAX_OPEN_HEADS)]
    max_open_heads: usize,
}

fn main() {
    let args = Args::parse();
    let mut opts = Options::new(args.l0_dir, args.scratch_dir);
    opts.out_dir = args.out_dir;
    opts.l1_dir = args.l1_dir;
    opts.threads = args.threads;
    opts.max_inputs = args.max_inputs;
    opts.scratch_limit_bytes = args.scratch_limit_bytes;
    opts.range_rows = args.range_rows;
    opts.fragment_rows = args.fragment_rows;
    opts.batch_rows = args.batch_rows;
    opts.part_target_bytes = args.part_target_bytes;
    opts.max_open_heads = args.max_open_heads;
    let result = proto::run(&opts);
    match &result {
        Ok(report) => {
            print!("{}", proto::table(&report.doc));
            for f in &report.failures {
                eprintln!("check failed: {f}");
            }
            println!("{}", report.doc);
        }
        Err(e) => eprintln!("rlog_scatter_proto: {e}"),
    }
    std::process::exit(proto::exit_code(&result));
}
