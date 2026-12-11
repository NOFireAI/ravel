//! Run-form writer input from the logs L0 flush, prototyped in the bench
//! (issue #3853). See benchmarks/logs-ingest-cpu/README.md, "Run-form flush
//! input".
//!
//! Replays the cluster-shape fixture's requests, unsorted, into one shard
//! buffer, cuts it into flushes, and encodes every flush with arms R,
//! R-SORTED, RUN-A, RUN-B and RUN-B-CAP in interleaved rounds under the
//! thread CPU clock, on the cluster
//! shape and on two bypass shapes. Prints text tables to stderr and one JSON
//! object to stdout, and exits 1 when any check fails, a byte difference
//! between the arms first among them.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

#[path = "common/flush_runs.rs"]
#[allow(dead_code)]
mod flush_runs;

use flush_runs::{
    Arm, ArmOutput, RunCounts, Sections, SetSharing, byte_check, churn_shape, edge_rows, fuzz_rows,
    heap_bytes, literal_push_columnar, set_sharing, shard_flushes, sparse_shape,
};
use logs_ingest_cpu::{Fixture, FixtureBuilds, FixtureConfig, loadavg, now_ns};
use ravel_logseg::SetCap;
use ravel_otlp::NormalizedLogRecord;
use serde_json::{Value, json};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const USAGE: &str = "usage: logs_flush_runs [--flushes N] [--bypass-flushes N] \
[--rows-per-flush N] [--rounds N] [--seed N] [--fuzz-seeds N]";

/// The registered kill thresholds, µs per line.
const KILL_NET_SAVING_US: f64 = 0.8;
const KILL_BYPASS_REGRESSION_US: f64 = 0.2;

struct Args {
    flushes: usize,
    bypass_flushes: usize,
    rows_per_flush: usize,
    rounds: usize,
    seed: u64,
    fuzz_seeds: u64,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        flushes: 12,
        bypass_flushes: 6,
        rows_per_flush: 11_000,
        rounds: 12,
        seed: 0x4956,
        fuzz_seeds: 500,
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut value = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            "--bench" => {}
            "--flushes" => args.flushes = parse(&value("--flushes")?)?,
            "--bypass-flushes" => args.bypass_flushes = parse(&value("--bypass-flushes")?)?,
            "--rows-per-flush" => args.rows_per_flush = parse(&value("--rows-per-flush")?)?,
            "--rounds" => args.rounds = parse(&value("--rounds")?)?,
            "--seed" => args.seed = parse(&value("--seed")?)?,
            "--fuzz-seeds" => args.fuzz_seeds = parse(&value("--fuzz-seeds")?)?,
            "--help" | "-h" => return Err(USAGE.to_string()),
            other => return Err(format!("unknown argument {other}\n{USAGE}")),
        }
    }
    if args.flushes == 0 || args.rounds == 0 || args.rows_per_flush == 0 {
        return Err("--flushes, --rounds and --rows-per-flush must be non-zero".to_string());
    }
    if args.bypass_flushes > args.flushes {
        return Err("--bypass-flushes must not exceed --flushes".to_string());
    }
    Ok(args)
}

fn parse<T: std::str::FromStr>(s: &str) -> Result<T, String> {
    s.trim()
        .parse::<T>()
        .map_err(|_| format!("cannot parse {s:?}"))
}

/// One shape's flushes and their reference object hashes.
struct Shape {
    name: &'static str,
    flushes: Vec<Vec<NormalizedLogRecord>>,
    hashes: Vec<[u8; 32]>,
}

/// One arm's sums over one round of one shape.
#[derive(Clone, Copy, Default)]
struct RoundSums {
    lines: u64,
    classify_ns: u64,
    build_ns: u64,
    encode_ns: u64,
    sections: [u64; 9],
    counts: RunCounts,
    object_bytes: u64,
}

impl RoundSums {
    fn add(&mut self, out: &ArmOutput) {
        self.lines += out.counts.rows;
        self.classify_ns += out.times.classify_ns;
        self.build_ns += out.times.build_ns;
        self.encode_ns += out.times.encode_ns;
        if let Some(s) = out.sections {
            for (acc, v) in self.sections.iter_mut().zip(s.values()) {
                *acc += v;
            }
        }
        self.counts.add(&out.counts);
        self.object_bytes += out.object_bytes as u64;
    }

    fn per_line(&self, ns: u64) -> f64 {
        ns as f64 / self.lines as f64 / 1_000.0
    }

    fn total_ns(&self) -> u64 {
        self.classify_ns + self.build_ns + self.encode_ns
    }
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    if n == 0 {
        return f64::NAN;
    }
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

fn min_max(v: &[f64]) -> (f64, f64) {
    let lo = v.iter().copied().fold(f64::INFINITY, f64::min);
    let hi = v.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    (lo, hi)
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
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
    let mut failures: Vec<String> = Vec::new();

    // Correctness first: the edge fixture and the random flushes.
    if let Err(e) = byte_check(&edge_rows(), 1) {
        failures.push(format!("BYTE DIFFERENCE on the edge fixture: {e:#}"));
    }
    let mut fuzz_failed = 0u64;
    for seed in 0..args.fuzz_seeds {
        if let Err(e) = byte_check(&fuzz_rows(seed), seed) {
            fuzz_failed += 1;
            if fuzz_failed == 1 {
                failures.push(format!("BYTE DIFFERENCE on fuzz seed {seed}: {e:#}"));
            }
        }
    }
    eprintln!(
        "byte checks: edge fixture and {} fuzz flushes, {} failed",
        args.fuzz_seeds, fuzz_failed
    );

    let shards = 4u32;
    let lines = (args.flushes * args.rows_per_flush * shards as usize) * 11 / 10;
    let config = FixtureConfig::cluster_shape(args.seed, lines, now_ns() - 30 * 60 * 1_000_000_000);
    let fixture = Fixture::build(&config, &FixtureBuilds::default())?;
    let cluster = shard_flushes(&fixture, 0, args.rows_per_flush, args.flushes)?;
    drop(fixture);
    if cluster.len() != args.flushes {
        failures.push(format!(
            "cluster: {} flushes cut, {} asked for",
            cluster.len(),
            args.flushes
        ));
    }
    // A flush closes on the request that reaches the target; one request
    // brings about 500 rows to a shard of 4.
    let rows_band = (args.rows_per_flush, args.rows_per_flush + 1_000);
    for (i, f) in cluster.iter().enumerate() {
        if f.len() < rows_band.0 || f.len() > rows_band.1 {
            failures.push(format!(
                "cluster flush {i}: {} rows, outside [{}, {}]",
                f.len(),
                rows_band.0,
                rows_band.1
            ));
        }
    }
    if let Some(first) = cluster.first() {
        let literal = literal_push_columnar(first, 0)?;
        let spelled = Arm::R.run(first, 0)?.hash;
        if literal != spelled {
            failures.push("R's from_cells + push_runs differs from push_columnar".to_string());
        }
    }
    let heap = match cluster.first() {
        Some(first) => {
            let h = heap_bytes(first)?;
            let attr_entries: usize = first.iter().map(|r| r.attrs.len()).sum();
            eprintln!(
                "heap at push, cluster flush 0 ({} rows, {} attribute entries): R cell batch {} B, \
                 RUN-B run batch {} B, RUN-B classification scratch {} B, RUN-B-CAP run batch {} B",
                first.len(),
                attr_entries,
                h.r_batch,
                h.run_b_batch,
                h.run_b_scratch,
                h.run_b_cap_batch
            );
            json!({
                "rows": first.len(),
                "attr_entries": attr_entries,
                "r_batch": h.r_batch,
                "run_b_batch": h.run_b_batch,
                "run_b_scratch": h.run_b_scratch,
                "run_b_cap_batch": h.run_b_cap_batch,
            })
        }
        None => Value::Null,
    };
    let mut sharing_json = Vec::with_capacity(cluster.len());
    let mut sharing_sum = SetSharing::default();
    let mut cap_sum = 0u64;
    for f in &cluster {
        let s = set_sharing(f)?;
        let cap = SetCap::DEFAULT.sets_for(f.len()) as u64;
        sharing_sum.add(&s);
        cap_sum += cap;
        sharing_json.push(json!({
            "rows": f.len(),
            "set_cap": cap,
            "runs": s.runs,
            "distinct_sets": s.sets,
            "shared_sets": s.shared_sets,
            "runs_in_shared_sets": s.runs_in_shared_sets,
            "pairs_per_run": s.pairs_per_run,
            "pairs_per_set": s.pairs_per_set,
            "run_columns": s.run_columns,
            "table_entries": s.table_entries,
            "one_value_columns": s.one_value_columns,
            "flush_constant_columns": s.flush_constant_columns,
        }));
    }
    if !cluster.is_empty() {
        let k = cluster.len() as f64;
        let per = |x: u64| x as f64 / k;
        eprintln!(
            "set sharing, cluster, per flush (mean of {}): {:.1} runs, {:.1} distinct sets \
             (cap {:.1}), {:.1} sets carried by more than one run holding {:.1} runs; \
             {:.1} set pairs over runs, {:.1} over distinct sets; {:.1} run columns, \
             {:.1} table entries, {:.1} columns with one value, {:.1} of them listed by every run",
            cluster.len(),
            per(sharing_sum.runs),
            per(sharing_sum.sets),
            per(cap_sum),
            per(sharing_sum.shared_sets),
            per(sharing_sum.runs_in_shared_sets),
            per(sharing_sum.pairs_per_run),
            per(sharing_sum.pairs_per_set),
            per(sharing_sum.run_columns),
            per(sharing_sum.table_entries),
            per(sharing_sum.one_value_columns),
            per(sharing_sum.flush_constant_columns),
        );
    }
    if cluster.len() < args.bypass_flushes {
        anyhow::bail!(
            "the fixture cut {} cluster flushes, fewer than --bypass-flushes {}; \
             lower --bypass-flushes or --rows-per-flush",
            cluster.len(),
            args.bypass_flushes
        );
    }
    let sparse: Vec<_> = cluster[..args.bypass_flushes]
        .iter()
        .map(|f| sparse_shape(f))
        .collect();
    let churn: Vec<_> = cluster[..args.bypass_flushes]
        .iter()
        .map(|f| churn_shape(f))
        .collect();
    let mut shapes = vec![
        Shape {
            name: "cluster",
            flushes: cluster,
            hashes: Vec::new(),
        },
        Shape {
            name: "bypass-sparse",
            flushes: sparse,
            hashes: Vec::new(),
        },
        Shape {
            name: "bypass-churn",
            flushes: churn,
            hashes: Vec::new(),
        },
    ];
    for shape in &mut shapes {
        for (i, f) in shape.flushes.iter().enumerate() {
            shape.hashes.push(literal_push_columnar(f, i as u64)?);
        }
        let rows: usize = shape.flushes.iter().map(Vec::len).sum();
        let streams: Vec<usize> = shape
            .flushes
            .iter()
            .map(|f| {
                f.iter()
                    .map(|r| r.stream_id)
                    .collect::<std::collections::HashSet<_>>()
                    .len()
            })
            .collect();
        eprintln!(
            "shape {}: {} flushes, {} rows, {:.1} rows per flush, {:.2} rows per stream per flush",
            shape.name,
            shape.flushes.len(),
            rows,
            rows as f64 / shape.flushes.len() as f64,
            rows as f64 / streams.iter().sum::<usize>() as f64,
        );
    }

    // sums[shape][arm][round]
    let mut sums: Vec<Vec<Vec<RoundSums>>> =
        vec![vec![Vec::with_capacity(args.rounds); Arm::ALL.len()]; shapes.len()];
    let mut loads: Vec<String> = Vec::with_capacity(args.rounds);
    let mut mismatches = 0u64;
    for round in 0..args.rounds {
        let load = loadavg();
        eprintln!("round {round}: load average {load}");
        loads.push(load);
        for per_arm in sums.iter_mut().flatten() {
            per_arm.push(RoundSums::default());
        }
        for (si, shape) in shapes.iter().enumerate() {
            for (fi, rows) in shape.flushes.iter().enumerate() {
                for k in 0..Arm::ALL.len() {
                    let a = (round + fi + k) % Arm::ALL.len();
                    let arm = Arm::ALL[a];
                    let out = arm.run(rows, fi as u64)?;
                    if out.hash != shape.hashes[fi] {
                        mismatches += 1;
                        if mismatches == 1 {
                            failures.push(format!(
                                "BYTE DIFFERENCE: {} flush {fi} round {round}, arm {}",
                                shape.name,
                                arm.name()
                            ));
                        }
                    }
                    let cap = SetCap::DEFAULT.sets_for(rows.len()) as u64;
                    if arm == Arm::RunBCapped && out.counts.sets > cap {
                        failures.push(format!(
                            "{} flush {fi}: RUN-B-CAP formed {} sets, cap {cap}",
                            shape.name, out.counts.sets
                        ));
                    }
                    if let Some(this_round) = sums[si][a].last_mut() {
                        this_round.add(&out);
                    }
                }
            }
        }
    }
    if mismatches > 0 {
        failures.push(format!("{mismatches} arm encodes differed from R's object"));
    }

    let mut shape_json = Vec::new();
    let mut verdict_inputs: Vec<(&str, f64)> = Vec::new();
    for (si, shape) in shapes.iter().enumerate() {
        let flushes = shape.flushes.len() as f64;
        eprintln!(
            "\n== {} ({} flushes, {} rounds), thread CPU µs per ingested line, medians over rounds ==",
            shape.name,
            shape.flushes.len(),
            args.rounds
        );
        eprintln!(
            "{:<8} {:>10} {:>10} {:>10} {:>10} {:>11} {:>8} {:>8}",
            "arm", "classify", "build", "encode", "total", "run share", "runs/fl", "sets/fl"
        );
        eprintln!("(runs/fl: runs formed per flush; sets/fl: distinct set contents per flush)");
        let mut arms_json = Vec::new();
        let totals_of = |a: Arm| -> Vec<f64> {
            sums[si][a.index()]
                .iter()
                .map(|s| s.per_line(s.total_ns()))
                .collect()
        };
        let r_totals = totals_of(Arm::R);
        let sorted_totals = totals_of(Arm::Sorted);
        for (a, arm) in Arm::ALL.iter().enumerate() {
            let rounds = &sums[si][a];
            let col = |f: &dyn Fn(&RoundSums) -> u64| {
                median(rounds.iter().map(|s| s.per_line(f(s))).collect())
            };
            let classify = col(&|s| s.classify_ns);
            let build = col(&|s| s.build_ns);
            let encode = col(&|s| s.encode_ns);
            let totals: Vec<f64> = rounds.iter().map(|s| s.per_line(s.total_ns())).collect();
            let total = median(totals.clone());
            let counts = rounds[0].counts;
            eprintln!(
                "{:<8} {:>10.3} {:>10.3} {:>10.3} {:>10.3} {:>10.1}% {:>8.0} {:>8.0}",
                arm.name(),
                classify,
                build,
                encode,
                total,
                counts.run_share() * 100.0,
                counts.runs as f64 / flushes,
                counts.sets as f64 / flushes,
            );
            // Paired per round: arm total minus R total.
            let diffs: Vec<f64> = totals.iter().zip(&r_totals).map(|(x, r)| x - r).collect();
            let (dlo, dhi) = min_max(&diffs);
            let dmed = median(diffs.clone());
            let vs_sorted: Vec<f64> = totals
                .iter()
                .zip(&sorted_totals)
                .map(|(x, r)| x - r)
                .collect();
            let sections: Vec<Value> = Sections::NAMES
                .iter()
                .enumerate()
                .map(|(k, name)| {
                    json!({
                        "section": name,
                        "us_per_line": median(rounds.iter().map(|s| s.per_line(s.sections[k])).collect()),
                    })
                })
                .collect();
            if *arm == Arm::RunB {
                verdict_inputs.push((shape.name, dmed));
            }
            arms_json.push(json!({
                "arm": arm.name(),
                "classify_us_per_line": classify,
                "build_us_per_line": build,
                "encode_us_per_line": encode,
                "total_us_per_line": total,
                "total_us_per_line_by_round": totals,
                "minus_r_us_per_line_median": dmed,
                "minus_r_us_per_line_min": dlo,
                "minus_r_us_per_line_max": dhi,
                "minus_r_us_per_line_by_round": diffs,
                "minus_r_sorted_us_per_line_median": median(vs_sorted.clone()),
                "minus_r_sorted_us_per_line_by_round": vs_sorted,
                "encode_sections": if cfg!(feature = "stage-timing") { Value::from(sections) } else { Value::Null },
                "run_cell_share": counts.run_share(),
                "runs_per_flush": counts.runs as f64 / flushes,
                "distinct_sets_per_flush": counts.sets as f64 / flushes,
                "table_entries_per_flush": counts.table_entries as f64 / flushes,
                "attr_cells_per_flush": counts.attr_cells as f64 / flushes,
                "object_bytes_per_flush": rounds[0].object_bytes as f64 / flushes,
            }));
        }
        for (base, base_totals) in [(Arm::R, &r_totals), (Arm::Sorted, &sorted_totals)] {
            eprintln!(
                "paired per round, arm total minus {} total, µs per line (median [min, max]):",
                base.name()
            );
            for arm in Arm::ALL.iter().filter(|a| a.index() > base.index()) {
                let diffs: Vec<f64> = totals_of(*arm)
                    .iter()
                    .zip(base_totals)
                    .map(|(x, r)| x - r)
                    .collect();
                let (lo, hi) = min_max(&diffs);
                eprintln!(
                    "  {:<8} {:+.3} [{:+.3}, {:+.3}]",
                    arm.name(),
                    median(diffs),
                    lo,
                    hi
                );
            }
        }
        if cfg!(feature = "stage-timing") {
            eprintln!("encode sections (writer clock, wall on this thread), µs per line:");
            let header: String = Arm::ALL
                .iter()
                .map(|a| format!(" {:>10}", a.name()))
                .collect();
            eprintln!("  {:<14}{header}", "section");
            for (k, name) in Sections::NAMES.iter().enumerate() {
                let v: Vec<f64> = (0..Arm::ALL.len())
                    .map(|a| {
                        median(
                            sums[si][a]
                                .iter()
                                .map(|s| s.per_line(s.sections[k]))
                                .collect(),
                        )
                    })
                    .collect();
                let cells: String = v.iter().map(|x| format!(" {x:>10.3}")).collect();
                eprintln!("  {name:<14}{cells}");
            }
        }
        shape_json.push(
            json!({ "shape": shape.name, "flushes": shape.flushes.len(), "arms": arms_json }),
        );
    }

    // Expected figures: the cluster shape forms runs, the bypass shapes none.
    for (si, shape) in shapes.iter().enumerate() {
        let runs_of = |a: Arm| sums[si][a.index()][0].counts.runs;
        if runs_of(Arm::R) != 0 || runs_of(Arm::Sorted) != 0 {
            failures.push(format!("{}: a cell-only arm reported runs", shape.name));
        }
        for arm in [Arm::RunA, Arm::RunB, Arm::RunBCapped] {
            let runs = runs_of(arm);
            let ok = if shape.name == "cluster" {
                runs > 0
            } else {
                runs == 0
            };
            if !ok {
                failures.push(format!(
                    "{} {}: {runs} runs over the shape's flushes",
                    shape.name,
                    arm.name()
                ));
            }
        }
        if sums[si][Arm::RunA.index()][0].counts != sums[si][Arm::RunB.index()][0].counts {
            failures.push(format!(
                "{}: RUN-A and RUN-B classified differently",
                shape.name
            ));
        }
        let capped = sums[si][Arm::RunBCapped.index()][0].counts;
        if capped.runs < capped.sets {
            failures.push(format!(
                "{}: RUN-B-CAP formed {} runs over {} distinct sets",
                shape.name, capped.runs, capped.sets
            ));
        }
        if shape.name == "cluster" {
            let full = sums[si][Arm::RunB.index()][0].counts;
            if (full.runs, full.sets) != (sharing_sum.runs, sharing_sum.sets) {
                failures.push(format!(
                    "cluster: RUN-B formed {} runs over {} sets, the sharing count {} over {}",
                    full.runs, full.sets, sharing_sum.runs, sharing_sum.sets
                ));
            }
        }
    }

    let byte_ok = !failures.iter().any(|f| f.contains("BYTE DIFFERENCE"));
    let saving = verdict_inputs
        .iter()
        .find(|(n, _)| *n == "cluster")
        .map_or(f64::NAN, |(_, d)| -d);
    let mut kill_reasons = Vec::new();
    if !byte_ok {
        kill_reasons.push("byte difference".to_string());
    }
    if saving.is_nan() || saving < KILL_NET_SAVING_US {
        kill_reasons.push(format!(
            "net saving of RUN-B on cluster {saving:.3} µs/line, below {KILL_NET_SAVING_US}"
        ));
    }
    for (name, d) in &verdict_inputs {
        if *name != "cluster" && *d > KILL_BYPASS_REGRESSION_US {
            kill_reasons.push(format!(
                "RUN-B regresses {name} by {d:.3} µs/line, above {KILL_BYPASS_REGRESSION_US}"
            ));
        }
    }
    eprintln!();
    if kill_reasons.is_empty() {
        eprintln!("verdict: NOT KILLED (net saving of RUN-B on cluster {saving:.3} µs/line)");
    } else {
        eprintln!("verdict: KILLED: {}", kill_reasons.join("; "));
    }
    for f in &failures {
        eprintln!("CHECK FAILED: {f}");
    }

    let report = json!({
        "bench": "logs_flush_runs",
        "stage_timing": cfg!(feature = "stage-timing"),
        "rounds": args.rounds,
        "rows_per_flush_target": args.rows_per_flush,
        "seed": args.seed,
        "fuzz_seeds": args.fuzz_seeds,
        "load_average_by_round": loads,
        "shapes": shape_json,
        "net_saving_run_b_us_per_line": saving,
        "killed": !kill_reasons.is_empty(),
        "kill_reasons": kill_reasons,
        "check_failures": failures,
        "heap_bytes_cluster_flush_0": heap,
        "set_sharing_cluster_by_flush": sharing_json,
    });
    println!("{report}");
    Ok(failures.is_empty())
}
