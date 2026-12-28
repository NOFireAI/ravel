//! Token census (issue #5062, ADR-5060 decision 1): the encoded size and build
//! CPU of an exact token index over one tenant's log bodies, by layer.
//! Report-only: an operator runs it against a tenant; no production path calls
//! it. docs/internal/bench-reports.md, "token_census", describes the figures.
//!
//! The tenant's logs snapshot is resolved through ravel-catalog with
//! provisioning enforcement over every event time, so the tenant's shard
//! generations decide the shards and only served objects (no superseded L0)
//! are read. The unit is the compaction output: the served objects of one
//! `(shard, ingest_hour_bucket)` pair get their own index, outputs ordered by
//! shard then hour, and one output's builders are finished and dropped before
//! the next starts. Tenant figures sum over outputs; peak memory is the
//! largest output's. The base index pass also splits its layers by term and
//! encodes the count index of each output from its postings (issue #5165), in
//! a phase whose CPU is taken out of that pass's. After an output's passes,
//! with their builders dropped, the bounded count index builder reads the
//! output's objects twice more (a sketch pass and an exact pass), and its
//! counts are checked against the base pass's. Each object is read whole three
//! times per repeat. Prints one stamp line, one `figure` line per figure, one
//! `query` line per `--term`, the ADR-5165 bands and one count index decision
//! line per cell, and writes a JSON report.
//!
//! A CPU-per-row figure that is negative or not finite is printed with a
//! `noisy` marker. Exit codes: 0 when every figure is present exactly once,
//! the gate does not refuse (it refuses only when `base_index_share` is within
//! the stop bound and `build_cpu_us_per_row` is noisy), every count index
//! count compared equal and every `--expect-rows` total equals its term's
//! indexed plus unindexed rows, 1 otherwise or on any error.
//!
//! `--output SHARD/HOUR` narrows either run to the named outputs, and the
//! stamp says so. `--store gcs --gcs-bucket NAME` reads the tenant from GCS.
//!
//! `--s1c` runs S1c (issue #5263, ADR-5255 decision 11) instead, over the same
//! served outputs: `ravel_bench::token_census::s1c` describes it. It prints a
//! stamp, an `s1c_stamp` line, an `s1c_output` line per output, the builders
//! and (with the `stage-timing` feature) the CPU split of each index-on run,
//! its figures,
//! bands, a `ci_decide` line per gated row and an `s1c_decide` line. It is
//! report-only: exit 0 whatever the decision, 1 on an error or a figure
//! missing or printed twice.

use std::process::ExitCode;
use std::sync::Arc;

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser, ValueEnum};
use ravel_bench::token_census::count_index::{
    self, BoundedCiBuilder, BoundedRun, CiRule, ExpectRows, bounded_mismatches,
};
use ravel_bench::token_census::selection::{OutputSelection, parse_output};
use ravel_bench::token_census::{
    self, Census, CensusBuilder, CensusConfig, CensusUnit, Figure, OutputKey, QueryAnswer,
    RowSetClass, complete, figure_line, figures, gate, query_tokens, s1c,
};
use ravel_bench::token_census_tenant::{
    FIXTURE_NOW_NS, Served, ShardSource, publish_fixture, resolve_served,
};
use ravel_catalog::SegmentRef;
use ravel_logseg::RlogConfig;
use ravel_object_store::gcs::{GcsConfig, GcsStore};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::s3::{S3Config, S3Store};
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_types::{TenantHash, TenantId};
use serde::Serialize;

#[derive(Copy, Clone, Debug, ValueEnum)]
enum StoreKind {
    /// S3 from the `RAVEL_S3_*` environment.
    S3,
    /// The GCS bucket --gcs-bucket names, with the environment's Application
    /// Default Credentials.
    Gcs,
}

#[derive(Parser, Debug)]
#[command(about = "Token census: exact token index size and build CPU for one tenant")]
struct Args {
    #[arg(long, value_enum, default_value_t = StoreKind::S3)]
    store: StoreKind,
    /// The bucket --store gcs reads; required with it and refused without it.
    #[arg(long, required_if_eq("store", "gcs"))]
    gcs_bucket: Option<String>,
    /// Run on the built-in fixture tenant in a memory store instead.
    #[arg(long)]
    fixture: bool,
    /// The tenant hash, hex.
    #[arg(long, conflicts_with = "tenant")]
    tenant_hash: Option<String>,
    /// The tenant id, hashed by `TenantId::hash`; a deployment with a keyed
    /// tenant-hash scheme passes --tenant-hash instead.
    #[arg(long)]
    tenant: Option<String>,
    /// The tenant's logs shard count, only for a tenant with no provisioning
    /// record. With a record its generation history decides the shards, and
    /// a value other than its current generation's count is refused.
    #[arg(long)]
    shard_count: Option<u32>,
    /// A compaction output to run, by shard and ingest_hour_bucket number as
    /// an s1c_output line prints them (repeatable): the census passes, or
    /// --s1c, run the named outputs only, and the stamp's object, byte, row
    /// and group figures count those alone. An output the tenant does not
    /// serve and one named twice are refused. Without it, every served output
    /// runs. Refused with --cell A, A2 or A3, whose registered totals are the
    /// whole tenant's.
    #[arg(long = "output", value_name = "SHARD/HOUR", value_parser = parse_output)]
    outputs: Vec<OutputKey>,
    /// Index passes, each paired with a decode-only and a decode-and-tokenize
    /// pass and, with row sets on, an index-with-row-sets pass; CPU figures are
    /// the medians.
    #[arg(long, default_value_t = 5)]
    repeat: usize,
    /// Build row sets in their own timed pass and report their bytes and CPU
    /// apart from the base index (`--row-sets false` skips the pass).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    row_sets: bool,
    /// A word to answer from the index (repeatable).
    #[arg(long = "term")]
    terms: Vec<String>,
    /// Where to write the JSON report.
    #[arg(long, default_value = "token_census.json")]
    out: std::path::PathBuf,
    /// Print GO, EXPERIMENTAL or STOP against ADR-5060 decision 1's gate.
    #[arg(long)]
    decide: bool,
    /// Cells per row of the bounded count index builder's sketch, rounded up
    /// to a power of two; the sketch holds four rows of 4-byte counts. Refused
    /// above 2^30.
    #[arg(long, default_value_t = count_index::CI_SKETCH_WIDTH)]
    ci_sketch_width: usize,
    /// A registered row total for one token, TOKEN=N (repeatable): figure 6
    /// holds only when the token's indexed plus unindexed rows equal N, and
    /// the token must also be given as --term.
    #[arg(long = "expect-rows", value_parser = count_index::parse_expect_rows)]
    expect_rows: Vec<ExpectRows>,
    /// Run S1c (ADR-5255 decision 11) instead of the census: each output's
    /// rows re-compacted with the shipping count-index builder on, compared
    /// with the census of the parts it published. --repeat is the number of
    /// index-on and index-off compaction pairs the CPU figure is the median
    /// of.
    #[arg(long)]
    s1c: bool,
    /// With --s1c, TOKEN=N (repeatable): the outputs that must index TOKEN for
    /// its coverage row to go; fewer is between.
    #[arg(long = "expect-indexed", value_parser = s1c::parse_expect_indexed, requires = "s1c")]
    expect_indexed: Vec<s1c::ExpectIndexed>,
    /// With --s1c, the server-parts geometry: parts close on the
    /// stored-target probe at 5,500,000 bytes, and any abandoned output is
    /// STOP. Without it, the CLI geometry, where any abandonment is between.
    #[arg(long, requires = "s1c")]
    server_parts: bool,
    /// With --s1c, the default-server geometry: the RLOG memory target
    /// ravel-server derives at startup with default flags and the count-index
    /// writer on, on the host the --server-host-* flags describe, with the
    /// stored target equal to it; each output runs on the admission grant
    /// that server gives a unit of its size while it ingests. The scatter
    /// route stays off, unlike that server's, without --scatter-route. Any
    /// abandoned output is STOP.
    #[arg(long, requires = "s1c", conflicts_with = "server_parts")]
    default_server_parts: bool,
    /// With --default-server-parts, turn the scatter route on, as that server
    /// has it, and the route's count-index builders, which no ravel-server
    /// flag turns on: a unit the compactor sends to the route is built by its
    /// range workers, and any other unit runs as without the flag.
    #[arg(
        long,
        requires = "default_server_parts",
        conflicts_with = "server_parts"
    )]
    scatter_route: bool,
    /// With --default-server-parts, the server host's MemTotal in bytes; the
    /// census host's without it.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    server_host_mem_total_bytes: Option<u64>,
    /// With --default-server-parts, the server host's MemAvailable in bytes;
    /// the census host's without it.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    server_host_mem_available_bytes: Option<u64>,
    /// With --default-server-parts, the server process's resident set at
    /// startup in bytes; the census process's without it.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    server_host_rss_bytes: Option<u64>,
    /// With --default-server-parts, the server's cgroup memory limit in
    /// bytes, or none for no finite limit; the census host's without it.
    #[arg(long, value_parser = s1c::parse_cgroup_limit)]
    server_host_cgroup_limit_bytes: Option<s1c::CgroupLimit>,
    /// With --default-server-parts, the server host's usable cores, which
    /// the CPU share, the admission grant and W1 and W2 derive from; the
    /// census host's without it.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    server_host_cores: Option<u64>,
    /// With --s1c, one of ADR-5255's cells (A, A2, A3, C1, C2, C3, D1, D2,
    /// D3, S1): sets that cell's registered --expect-rows and --expect-indexed
    /// (A, A2 and A3) and its part geometry (--server-parts for A2, C2 and D2,
    /// --default-server-parts for A3, C3 and D3, --default-server-parts
    /// --scatter-route for S1), which then cannot be given. S1, the scatter
    /// builder's cell, runs over a tenant ingested in real order that is no
    /// registered corpus: it takes the tenant's totals from --expect-rows and
    /// cannot go without them. Without --cell no run decides GO.
    #[arg(
        long,
        value_parser = s1c::parse_cell,
        requires = "s1c",
        conflicts_with_all = ["server_parts", "default_server_parts", "scatter_route"]
    )]
    cell: Option<s1c::S1cCellPreset>,
    /// With --s1c, the level-2 worker count W2 every two-level output runs
    /// with: the production value for the cell's geometry. Without it, W2 is
    /// derived by the compactor: on --default-server-parts from each
    /// output's server grant, otherwise on the census host's cores, and a
    /// warning line says so.
    #[arg(long, requires = "s1c", value_parser = clap::value_parser!(u64).range(1..))]
    level2_workers: Option<u64>,
    /// With --scatter-route or --cell S1, run every unit as the server does
    /// with ingest idle and that unit alone, on the core share of all of
    /// --server-host-cores, and set its scatter range workers, each with an
    /// equal share of the builder budget: a count up to that share (a higher
    /// one is refused), or max for the count the route derives at that share,
    /// which memory and the unit's ranges can lower. max is not the cap on the
    /// route's spill workers, physical cores plus one. Without this flag the
    /// route derives them from the grant of a server that is ingesting. A
    /// two-level output runs the count as its W2. The s1c_builder_run lines
    /// print each run's workers, encode tasks and core share.
    #[arg(
        long,
        requires = "s1c",
        value_name = "N|max",
        value_parser = s1c::parse_range_workers,
        conflicts_with = "level2_workers"
    )]
    range_workers: Option<s1c::RangeWorkers>,
    /// With --s1c, the route every output should take: single, two-level,
    /// scatter (only with the scatter route on) or any. An output on another
    /// route makes the cell between, never STOP, and is listed. With the
    /// scatter route on, any reports the outputs and rows by route and gates
    /// no route.
    #[arg(long, requires = "s1c", value_parser = s1c::parse_expect_route)]
    expect_route: Option<s1c::ExpectRoute>,
    /// With --s1c, the rows of ingest-time order each seeded L0 input holds.
    #[arg(
        long,
        requires = "s1c",
        default_value_t = s1c::SEED_INPUT_ROWS as u64,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    input_rows: u64,
    /// With --s1c, the directory the two-level merge writes its level-1 runs
    /// and the scatter route its extents under (a per-process subdirectory is made in it).
    #[arg(long, requires = "s1c")]
    s1c_scratch_dir: Option<std::path::PathBuf>,
}

#[derive(Serialize)]
struct Stamp {
    git: String,
    arch: String,
    nproc: usize,
    mem_total_kib: u64,
    tenant: String,
    shard_count: u32,
    shard_generations: usize,
    shard_source: ShardSource,
    watermark_hour: Option<u32>,
    pending_erasure: usize,
    objects: usize,
    objects_l0: usize,
    objects_l1: usize,
    live_bytes: u64,
    /// One index per compaction output.
    unit: CensusUnit,
    /// Compaction outputs, each its own index.
    groups: usize,
    /// Rows and objects of the output whose index held the most bytes, the
    /// one `peak_tracked_bytes` reports.
    largest_group_rows: u64,
    largest_group_objects: u64,
    /// Every output's peak summed; the run never holds it at once.
    peak_tracked_bytes_sum: u64,
    profile: &'static str,
    cpu_clock: &'static str,
    /// The bounded count index builder's sketch row width.
    ci_sketch_width: usize,
    /// True when the process high-water was reset before each output's
    /// bounded build (`/proc/self/clear_refs`); false when it could not be,
    /// and `ci_bounded_process_hwm_bytes` is the process's since start.
    ci_hwm_reset: bool,
    /// `s3`, `gcs`, or `memory` for the fixture.
    store: &'static str,
    /// `all`, or the outputs --output named.
    outputs_selected: OutputSelection,
    /// Which outputs the object, byte, row and group figures above and
    /// `rows` count.
    counts_cover: &'static str,
    rows: u64,
}

/// One output's bounded count index build.
#[derive(Clone, Copy, Debug, Serialize)]
struct CiGroup {
    output: OutputKey,
    terms_passing: u64,
    candidates: u64,
    peak_tracked_bytes: u64,
    /// The process's resident high-water over this output's bounded build.
    process_hwm_bytes: Option<u64>,
    mismatches: u64,
}

#[derive(Serialize)]
struct Report<'a> {
    stamp: &'a Stamp,
    repeat: usize,
    row_sets: bool,
    figures: &'a [Figure],
    complete: bool,
    decision: Option<token_census::Decision>,
    refused: Option<&'a str>,
    queries: &'a [QueryAnswer],
    objects: &'a [token_census::ObjectEntry],
    groups: &'a [token_census::UnitFigures],
    ci_groups: &'a [CiGroup],
    ci_terms: &'a [count_index::CiTermFigures],
    ci_expect_rows: &'a [count_index::ExpectCheck],
    ci_decisions: &'a [String],
    ci_exact: bool,
}

const CPU_CLOCK: &str = "CLOCK_PROCESS_CPUTIME_ID around each object's decode, tokenize, \
     index or index-with-row-sets work and each index encode, never around a GET";

/// Exits with a usage error, as clap does for a conflict it finds itself.
fn refuse(message: String) -> ! {
    Args::command()
        .error(ErrorKind::ArgumentConflict, message)
        .exit()
}

/// The parsed flags. A cell that registers its expectations refuses the flags
/// that would replace them, and --output, which would hold a part of the
/// tenant to the whole tenant's totals; S1 registers none and takes them.
fn parse_args() -> Args {
    let args = Args::parse();
    if let Some(p) = &args.cell {
        let preset = p.cell != s1c::S1cCellName::S1;
        let registers_totals = !p.expect_rows.is_empty() || !p.expect_indexed.is_empty();
        for (refused, flag) in [
            (
                preset && !args.expect_rows.is_empty(),
                "--expect-rows <EXPECT_ROWS>",
            ),
            (
                preset && !args.expect_indexed.is_empty(),
                "--expect-indexed <EXPECT_INDEXED>",
            ),
            (
                registers_totals && !args.outputs.is_empty(),
                "--output <SHARD/HOUR>",
            ),
        ] {
            if refused {
                refuse(format!(
                    "the argument '--cell {:?}' cannot be used with '{flag}'",
                    p.cell
                ));
            }
        }
    }
    if args.gcs_bucket.is_some() && !matches!(args.store, StoreKind::Gcs) {
        refuse(
            "the argument '--gcs-bucket <GCS_BUCKET>' cannot be used with '--store s3': it names \
             the bucket of '--store gcs'"
                .into(),
        );
    }
    args
}

fn main() -> ExitCode {
    let args = parse_args();
    // S1c runs compaction, whose level-2 workers and encodes run as tasks.
    let rt = if args.s1c {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
    } else {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    };
    let rt = match rt {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: runtime: {e}");
            return ExitCode::from(1);
        }
    };
    match rt.block_on(run(&args)) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(1)
        }
    }
}

fn process_cpu_s() -> f64 {
    let ts = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    ts.tv_sec as f64 + ts.tv_nsec as f64 / 1e9
}

fn opt<T: std::fmt::Display>(v: Option<T>) -> String {
    v.map_or_else(|| "none".to_string(), |v| v.to_string())
}

/// The store a run reads, before it is built.
enum StoreTarget {
    S3(S3Config),
    Gcs(GcsConfig),
}

fn store_target(args: &Args) -> Result<StoreTarget, String> {
    Ok(match args.store {
        StoreKind::S3 => StoreTarget::S3(ravel_bench::harness::s3_config_from_env()),
        StoreKind::Gcs => StoreTarget::Gcs(GcsConfig::new(
            args.gcs_bucket
                .as_deref()
                .ok_or("--store gcs requires --gcs-bucket")?,
        )),
    })
}

/// A tenant to census: its store, that store's stamp name, and the time the
/// resolve runs at.
struct Source {
    store: Arc<dyn ObjectStoreBackend>,
    store_name: &'static str,
    tenant: TenantHash,
    now_ns: i64,
}

fn open_store(target: StoreTarget) -> Result<(Arc<dyn ObjectStoreBackend>, &'static str), String> {
    Ok(match target {
        StoreTarget::S3(config) => (
            Arc::new(S3Store::new(config).map_err(|e| format!("S3 store: {e}"))?),
            "s3",
        ),
        StoreTarget::Gcs(config) => (
            Arc::new(GcsStore::new(config).map_err(|e| format!("GCS store: {e}"))?),
            "gcs",
        ),
    })
}

async fn open_source(args: &Args) -> Result<Source, String> {
    if args.fixture {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("token-census-fixture").hash();
        publish_fixture(Arc::clone(&store), tenant).await?;
        return Ok(Source {
            store,
            store_name: "memory",
            tenant,
            now_ns: FIXTURE_NOW_NS,
        });
    }
    let tenant = match (&args.tenant_hash, &args.tenant) {
        (Some(h), _) => TenantHash::from_hex(h).map_err(|e| format!("--tenant-hash: {e}"))?,
        (None, Some(t)) => TenantId::new(t).hash(),
        (None, None) => return Err("name the tenant: --tenant-hash or --tenant".into()),
    };
    let (store, store_name) = open_store(store_target(args)?)?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| format!("clock: {e}"))?;
    let now_ns = i64::try_from(now.as_nanos()).map_err(|_| "clock past i64 ns")?;
    Ok(Source {
        store,
        store_name,
        tenant,
        now_ns,
    })
}

/// The flag checks that need no store; returns the outputs --output selects.
fn check_flags(args: &Args) -> Result<OutputSelection, String> {
    if args.repeat == 0 {
        return Err("--repeat must be at least 1".into());
    }
    count_index::sketch_width(args.ci_sketch_width)?;
    let mut expected_seen = std::collections::BTreeSet::new();
    for e in &args.expect_rows {
        if !expected_seen.insert(&e.token) {
            return Err(format!(
                "--expect-rows names the token {:?} twice; name each token once",
                e.token
            ));
        }
    }
    // Each single token names its count index figures, so two --term values
    // with the same token would print each of them twice.
    let mut tokens_seen = std::collections::BTreeSet::new();
    for t in &args.terms {
        if let Some(tok) = count_index::single_token(t)
            && !tokens_seen.insert(tok)
        {
            return Err(format!(
                "--term {t:?} is the same token as an earlier --term; name each token once"
            ));
        }
    }
    OutputSelection::new(&args.outputs).map_err(|e| e.to_string())
}

async fn run(args: &Args) -> Result<bool, String> {
    let selection = check_flags(args)?;
    run_on(args, selection, open_source(args).await?).await
}

/// The run `args` asks for, over `selection`'s outputs of `source`.
async fn run_on(args: &Args, selection: OutputSelection, source: Source) -> Result<bool, String> {
    let Source {
        store,
        store_name,
        tenant,
        now_ns,
    } = source;
    let sketch_width = count_index::sketch_width(args.ci_sketch_width)?;
    let served: Served = resolve_served(Arc::clone(&store), tenant, now_ns, args.shard_count)
        .await?
        .select(selection)
        .map_err(|e| e.to_string())?;
    let live_bytes = served.live_bytes();
    let outputs = served.outputs();
    // On stderr before the passes, so a run killed mid-build still says what it
    // was building.
    let largest = outputs
        .iter()
        .map(|(_, segs)| (segs.iter().map(|s| s.object_size).sum::<u64>(), segs.len()))
        .max()
        .unwrap_or((0, 0));
    eprintln!(
        "plan objects={} live_bytes={live_bytes} groups={} largest_group_bytes={} \
         largest_group_objects={} outputs_selected={}",
        served.segments.len(),
        outputs.len(),
        largest.0,
        largest.1,
        served.selection
    );
    if args.s1c {
        return run_s1c(args, store, store_name, tenant, &served, &outputs).await;
    }

    // Sides: decode only, decode and tokenize, base index, and, with row
    // sets on, the index with row sets.
    let sides = if args.row_sets { 4 } else { 3 };
    let mut cpu: [Vec<f64>; 4] = Default::default();
    let mut kept: Option<Census> = None;
    let mut bounded = BoundedRun::default();
    let mut ci_groups: Vec<CiGroup> = Vec::new();
    let mut hwm_reset = true;
    let (mut hwm_max, mut hwm_missing) = (0u64, outputs.is_empty());
    for pass in 0..args.repeat {
        let mut spent = [0.0f64; 4];
        let mut ci_spent = 0.0f64;
        let mut built = Vec::with_capacity(outputs.len());
        let mut groups = Vec::with_capacity(outputs.len());
        // One output at a time: its builders and object bytes are dropped
        // before the next output starts, so memory is bounded by the largest.
        for (key, segs) in &outputs {
            let (census, group, reset) = census_output(
                store.as_ref(),
                *key,
                segs,
                args,
                pass,
                &mut spent,
                &mut ci_spent,
            )
            .await?;
            hwm_reset &= reset;
            built.push((*key, census));
            groups.push(group);
        }
        bounded.cpu_s.push(ci_spent);
        for g in &groups {
            match g.process_hwm_bytes {
                Some(b) => hwm_max = hwm_max.max(b),
                None => hwm_missing = true,
            }
        }
        if pass == 0 {
            ci_groups = groups;
        } else if groups.iter().zip(&ci_groups).any(|(a, b)| {
            (
                a.terms_passing,
                a.candidates,
                a.peak_tracked_bytes,
                a.mismatches,
            ) != (
                b.terms_passing,
                b.candidates,
                b.peak_tracked_bytes,
                b.mismatches,
            )
        }) {
            return Err(format!(
                "pass {pass}'s bounded count index differs from pass 0's"
            ));
        }
        let census = Census::combine(built);
        if let Some(prev) = &kept
            && (prev.layers != census.layers
                || prev.splits != census.splits
                || prev.row_sets != census.row_sets
                || prev.distinct_term_blocks != census.distinct_term_blocks)
        {
            return Err(format!("pass {pass} encoded different bytes than pass 0"));
        }
        for (side, s) in spent.iter().enumerate().take(sides) {
            cpu[side].push(*s);
        }
        kept.get_or_insert(census);
    }
    let census = kept.ok_or("no pass ran")?;
    let [decode_cpu, tokenize_cpu, index_cpu, row_set_cpu] = &cpu;
    bounded.process_hwm_bytes = (!hwm_missing).then_some(hwm_max);
    bounded.candidates_total = ci_groups.iter().map(|g| g.candidates).sum();
    bounded.candidates_max = ci_groups.iter().map(|g| g.candidates).max().unwrap_or(0);
    bounded.peak_tracked_bytes = ci_groups
        .iter()
        .map(|g| g.peak_tracked_bytes)
        .max()
        .unwrap_or(0);
    bounded.mismatches = ci_groups.iter().map(|g| g.mismatches).sum();

    let (git, arch, nproc, mem_total_kib) = token_census::host();
    let largest = census.largest_unit();
    let stamp = Stamp {
        git,
        arch,
        nproc,
        mem_total_kib,
        tenant: tenant.to_hex(),
        shard_count: served.shard_count,
        shard_generations: served.shard_generations,
        shard_source: served.shard_source,
        watermark_hour: served.watermark_hour,
        pending_erasure: served.pending_erasure,
        objects: served.segments.len(),
        objects_l0: served.objects_l0,
        objects_l1: served.objects_l1,
        live_bytes,
        unit: census.unit,
        groups: census.units.len(),
        largest_group_rows: largest.map_or(0, |u| u.rows),
        largest_group_objects: largest.map_or(0, |u| u.objects),
        peak_tracked_bytes_sum: census.peak_tracked_bytes_sum(),
        profile: if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        },
        cpu_clock: CPU_CLOCK,
        ci_sketch_width: sketch_width,
        ci_hwm_reset: hwm_reset,
        store: store_name,
        outputs_selected: served.selection.clone(),
        counts_cover: served.selection.counts_cover(),
        rows: census.rows,
    };
    println!(
        "stamp git={} arch={} nproc={} mem_total_kib={} tenant={} shard_count={} \
         shard_generations={} shard_source={} watermark_hour={} pending_erasure={} objects={} \
         objects_l0={} objects_l1={} live_bytes={} unit={} groups={} largest_group_rows={} \
         largest_group_objects={} peak_tracked_bytes_sum={} profile={} ci_sketch_width={} \
         ci_hwm_reset={} store={} outputs_selected={} counts_cover={} rows={}",
        stamp.git,
        stamp.arch,
        stamp.nproc,
        stamp.mem_total_kib,
        stamp.tenant,
        stamp.shard_count,
        stamp.shard_generations,
        stamp.shard_source.name(),
        opt(stamp.watermark_hour),
        stamp.pending_erasure,
        stamp.objects,
        stamp.objects_l0,
        stamp.objects_l1,
        stamp.live_bytes,
        stamp.unit.name(),
        stamp.groups,
        stamp.largest_group_rows,
        stamp.largest_group_objects,
        stamp.peak_tracked_bytes_sum,
        stamp.profile,
        stamp.ci_sketch_width,
        stamp.ci_hwm_reset,
        stamp.store,
        stamp.outputs_selected,
        stamp.counts_cover,
        stamp.rows,
    );

    let figs = figures(
        &census,
        live_bytes,
        decode_cpu,
        tokenize_cpu,
        index_cpu,
        args.row_sets.then_some(row_set_cpu.as_slice()),
        &bounded,
    );
    for f in &figs {
        println!("{}", figure_line(f));
    }
    for q in &census.queries {
        println!("{}", query_line(q));
    }
    let ok = complete(&figs, args.row_sets, &query_tokens(&census));
    for line in count_index::band_lines() {
        println!("{line}");
    }
    let ci_expect_rows = count_index::expect_checks(&census.count_index, &args.expect_rows);
    for check in &ci_expect_rows {
        println!("{}", check.line());
    }
    let ci_decisions =
        count_index::decision_lines(&figs, &census.count_index, &bounded, &ci_expect_rows);
    for line in &ci_decisions {
        println!("{line}");
    }
    let ci_exact = count_index::exact(&census.count_index, &bounded, &ci_expect_rows);
    let (decision, refused) = match gate(&figs) {
        Ok(d) => (d, None),
        Err(e) => (None, Some(e)),
    };
    if let Some(why) = &refused {
        println!("refused: {why}; no decision");
    } else if args.decide {
        match decision {
            Some((d, s, c)) => println!(
                "decide {} base_index_share={s:.6} build_cpu_us_per_row={} \
                 (GO: share <= {} and cpu <= {}; STOP: share > {} or cpu > {})",
                serde_json::to_value(d)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default(),
                c.map_or_else(|| "missing".to_string(), |c| format!("{c:.6}")),
                token_census::GO_SHARE,
                token_census::GO_CPU_US_PER_ROW,
                token_census::STOP_SHARE,
                token_census::STOP_CPU_US_PER_ROW,
            ),
            None => println!(
                "decide missing: base_index_share absent, or build_cpu_us_per_row absent \
                 within the stop share"
            ),
        }
    }
    let report = Report {
        stamp: &stamp,
        repeat: args.repeat,
        row_sets: args.row_sets,
        figures: &figs,
        complete: ok,
        decision: decision.map(|d| d.0),
        refused: refused.as_deref(),
        queries: &census.queries,
        objects: &census.objects,
        groups: &census.units,
        ci_groups: &ci_groups,
        ci_terms: &census.count_index.terms,
        ci_expect_rows: &ci_expect_rows,
        ci_decisions: &ci_decisions,
        ci_exact,
    };
    let json = serde_json::to_string_pretty(&report).map_err(|e| format!("report: {e}"))?;
    std::fs::write(&args.out, json).map_err(|e| format!("write {}: {e}", args.out.display()))?;
    if !ok {
        println!("incomplete: a figure is missing or repeated");
    }
    if !ci_exact {
        println!(
            "inexact: a bounded count index count differs from the full census's, an indexed \
             output's index rows differ from the census's, or a term's indexed and unindexed \
             rows differ from its --expect-rows total"
        );
    }
    Ok(ok && refused.is_none() && ci_exact)
}

#[derive(Serialize)]
struct S1cReport<'a> {
    stamp: &'a str,
    store: &'a str,
    outputs_selected: &'a OutputSelection,
    counts_cover: &'a str,
    s1c_stamp: &'a str,
    cell: &'a s1c::S1cCell,
    tokens: &'a [String],
    expect_rows: &'a [ExpectRows],
    expect_indexed: &'a [s1c::ExpectIndexed],
    figures: &'a [Figure],
    complete: bool,
    decision: Option<token_census::Decision>,
    decide_lines: &'a [String],
}

/// The server host the --server-host-* flags describe, each field the census
/// host's own reading where its flag is not given.
fn server_host(args: &Args) -> Result<s1c::ServerHost, String> {
    let mut host = s1c::ServerHost::census_host();
    if let Some(c) = args.server_host_cores {
        host.cores = usize::try_from(c).map_err(|_| "--server-host-cores past usize")?;
        host.flags.push("cores");
    }
    if let Some(b) = args.server_host_mem_total_bytes {
        host.mem_total_bytes = Some(b);
        host.flags.push("mem_total");
    }
    if let Some(b) = args.server_host_mem_available_bytes {
        host.mem_available_bytes = Some(b);
        host.flags.push("mem_available");
    }
    if let Some(b) = args.server_host_rss_bytes {
        host.own_rss_bytes = Some(b);
        host.flags.push("rss");
    }
    if let Some(s1c::CgroupLimit(limit)) = args.server_host_cgroup_limit_bytes {
        host.cgroup_limit_bytes = limit;
        host.flags.push("cgroup_limit");
    }
    Ok(host)
}

/// S1c over `outputs`, the selected served ones: one stamp line, the cell's S1c stamp, one
/// `s1c_output` line per output, one `figure` line per figure, the bands, a
/// `ci_decide` line per gated row and the cell's `s1c_decide` line. True
/// when every figure is present exactly once, whatever the decision.
async fn run_s1c(
    args: &Args,
    store: Arc<dyn ObjectStoreBackend>,
    store_name: &'static str,
    tenant: TenantHash,
    served: &Served,
    outputs: &[(OutputKey, Vec<&SegmentRef>)],
) -> Result<bool, String> {
    let root = args
        .s1c_scratch_dir
        .clone()
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("ravel-s1c-{}", std::process::id()));
    // --cell conflicts with the flags it sets, so a cell's expectations are
    // its preset's or none; S1 sets no expectation and takes the flags'.
    let (expect_rows, expect_indexed, parts, scatter_route) = match &args.cell {
        Some(p) if p.cell != s1c::S1cCellName::S1 => (
            p.expect_rows.clone(),
            p.expect_indexed.clone(),
            p.parts,
            p.scatter_route,
        ),
        Some(p) => (
            args.expect_rows.clone(),
            args.expect_indexed.clone(),
            p.parts,
            p.scatter_route,
        ),
        None => (
            args.expect_rows.clone(),
            args.expect_indexed.clone(),
            if args.default_server_parts {
                s1c::S1cPartsKind::DefaultServer
            } else if args.server_parts {
                s1c::S1cPartsKind::Server
            } else {
                s1c::S1cPartsKind::Cli
            },
            args.scatter_route,
        ),
    };
    let host_flags: Vec<&str> = [
        (
            args.server_host_mem_total_bytes.is_some(),
            "--server-host-mem-total-bytes",
        ),
        (
            args.server_host_mem_available_bytes.is_some(),
            "--server-host-mem-available-bytes",
        ),
        (
            args.server_host_rss_bytes.is_some(),
            "--server-host-rss-bytes",
        ),
        (
            args.server_host_cgroup_limit_bytes.is_some(),
            "--server-host-cgroup-limit-bytes",
        ),
        (args.server_host_cores.is_some(), "--server-host-cores"),
    ]
    .into_iter()
    .filter_map(|(set, flag)| set.then_some(flag))
    .collect();
    if !host_flags.is_empty() && parts != s1c::S1cPartsKind::DefaultServer {
        return Err(format!(
            "{} applies only to --default-server-parts or a cell that sets it (A3, C3, D3, S1)",
            host_flags.join(", ")
        ));
    }
    let level2_workers = args
        .level2_workers
        .map(|w| usize::try_from(w).map_err(|_| "--level2-workers past usize"))
        .transpose()?;
    let mut geometry = match parts {
        s1c::S1cPartsKind::DefaultServer => {
            s1c::S1cGeometry::default_server(server_host(args)?, root.clone(), level2_workers)?
        }
        s1c::S1cPartsKind::Server | s1c::S1cPartsKind::Cli => s1c::S1cGeometry::production(
            parts == s1c::S1cPartsKind::Server,
            ravel_maintain::detect_host_memory_total_bytes(),
            root.clone(),
            level2_workers,
        ),
    };
    if scatter_route {
        geometry = geometry.with_scatter_route()?;
    }
    if let Some(workers) = args.range_workers {
        geometry = geometry.with_range_workers(workers)?;
    }
    geometry.seed_input_rows =
        usize::try_from(args.input_rows).map_err(|_| "--input-rows past usize")?;
    let expect_route = args.expect_route.unwrap_or(s1c::ExpectRoute::Any);
    if expect_route == s1c::ExpectRoute::Scatter && !scatter_route {
        return Err(
            "--expect-route scatter needs --scatter-route or --cell S1: with the \
                    scatter route off no output takes it"
                .into(),
        );
    }
    let mut seen = std::collections::BTreeSet::new();
    for e in &expect_indexed {
        if !seen.insert(&e.token) {
            return Err(format!(
                "--expect-indexed names the token {:?} twice; name each token once",
                e.token
            ));
        }
    }
    let tokens = s1c::s1c_tokens(&args.terms, &expect_rows, &expect_indexed);
    let keyed: Vec<(OutputKey, Vec<s1c::S1cSource>)> = outputs
        .iter()
        .map(|(k, segs)| {
            let sources = segs
                .iter()
                .map(|s| s1c::S1cSource {
                    key: s.data_object_key.clone(),
                    declared: s
                        .declared_column_stats
                        .as_slice()
                        .iter()
                        .map(|d| (d.name().to_string(), d.declared_type()))
                        .collect(),
                })
                .collect();
            (*k, sources)
        })
        .collect();
    let cell = s1c::run_cell(
        tenant,
        &keyed,
        served.live_bytes(),
        &geometry,
        &tokens,
        args.repeat,
        s1c::store_getter(store),
    )
    .await;
    // The scratch root is a cache; a failed removal is reported, not fatal.
    if let Err(e) = std::fs::remove_dir_all(&root)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        eprintln!("note: scratch {} not removed: {e}", root.display());
    }
    let cell = cell.map_err(|e| e.to_string())?;

    let (git, arch, nproc, mem_total_kib) = token_census::host();
    let stamp = format!(
        "stamp git={git} arch={arch} nproc={nproc} mem_total_kib={mem_total_kib} tenant={} \
         shard_count={} shard_generations={} shard_source={} watermark_hour={} \
         pending_erasure={} objects={} objects_l0={} objects_l1={} live_bytes={} groups={} \
         profile={} store={store_name} outputs_selected={} counts_cover={} rows={}",
        tenant.to_hex(),
        served.shard_count,
        served.shard_generations,
        served.shard_source.name(),
        opt(served.watermark_hour),
        served.pending_erasure,
        served.segments.len(),
        served.objects_l0,
        served.objects_l1,
        served.live_bytes(),
        outputs.len(),
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        },
        served.selection,
        served.selection.counts_cover(),
        cell.outputs.iter().map(|o| o.rows).sum::<u64>(),
    );
    println!("{stamp}");
    if let Some(w) = geometry.w2_warning() {
        println!("{w}");
    }
    let s1c_stamp = format!(
        "{} cell={}",
        cell.stamp_line(args.repeat, expect_route),
        args.cell
            .as_ref()
            .map_or_else(|| "none".to_string(), |p| format!("{:?}", p.cell))
    );
    println!("{s1c_stamp}");
    for o in &cell.outputs {
        println!("{}", o.line());
        println!("{}", o.settings_line());
    }
    for line in cell.builder_lines() {
        println!("{line}");
    }
    let figs = s1c::s1c_figures(&cell, &tokens, &expect_rows);
    for f in &figs {
        println!("{}", s1c::s1c_figure_line(&figs, f));
    }
    for line in s1c::s1c_band_lines(geometry.budget_bytes, parts, scatter_route) {
        println!("{line}");
    }
    let gates = s1c::S1cGates {
        expect_rows: &expect_rows,
        expect_indexed: &expect_indexed,
        budget_bytes: geometry.budget_bytes,
        parts,
        part_closings: cell.part_closings(),
        repeat: args.repeat,
        cell: args.cell.as_ref().map(|p| p.cell),
        expect_route,
        route_mismatches: cell.route_mismatches(expect_route),
        level2_workers: geometry.level2_workers,
        range_workers: geometry.range_worker_pin()?,
        order_offenders: cell.order_offenders(),
        not_built: cell.not_built(),
        scatter_route,
        mixed_route_pairs: cell.mixed_route_pairs(),
        mixed_worker_pairs: cell.mixed_worker_pairs(),
    };
    let (decide_lines, decision) = s1c::s1c_decide(&figs, &gates);
    for line in &decide_lines {
        println!("{line}");
    }
    let ok = s1c::s1c_complete(&figs, &tokens, &expect_rows, scatter_route);
    let report = S1cReport {
        stamp: &stamp,
        store: store_name,
        outputs_selected: &served.selection,
        counts_cover: served.selection.counts_cover(),
        s1c_stamp: &s1c_stamp,
        cell: &cell,
        tokens: &tokens,
        expect_rows: &expect_rows,
        expect_indexed: &expect_indexed,
        figures: &figs,
        complete: ok,
        decision,
        decide_lines: &decide_lines,
    };
    let json = serde_json::to_string_pretty(&report).map_err(|e| format!("report: {e}"))?;
    std::fs::write(&args.out, json).map_err(|e| format!("write {}: {e}", args.out.display()))?;
    if !ok {
        println!("incomplete: a figure is missing or repeated");
    }
    Ok(ok)
}

/// Resets the process's resident high-water mark to its current resident
/// set; false when the kernel refuses or has no such file.
fn reset_hwm() -> bool {
    std::fs::write("/proc/self/clear_refs", "5").is_ok()
}

/// The process's resident high-water mark (`VmHWM`), in bytes.
fn vm_hwm_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
    let kib: u64 = line
        .trim_start_matches("VmHWM:")
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    Some(kib * 1024)
}

/// The object `seg` names, read whole and checked against the snapshot's size.
async fn get_object(
    store: &dyn ObjectStoreBackend,
    seg: &SegmentRef,
) -> Result<bytes::Bytes, String> {
    let key = &seg.data_object_key;
    let got = store
        .get(key, GetRange::Full)
        .await
        .map_err(|e| format!("get {key}: {e}"))?;
    if got.data.len() as u64 != seg.object_size {
        return Err(format!(
            "{key}: read {} bytes, the snapshot names {}",
            got.data.len(),
            seg.object_size
        ));
    }
    Ok(got.data)
}

/// One compaction output's census in pass `pass`: every side's builder over
/// `segs`, each object GET once and its bytes dropped before the next, the
/// builders finished and dropped before returning. Adds each side's CPU to
/// `spent`; returns the base index census with the row-set pass's row sets,
/// the output's bounded count index build (its CPU added to `ci_spent`), and
/// whether the process high-water was reset before that build.
async fn census_output(
    store: &dyn ObjectStoreBackend,
    output: OutputKey,
    segs: &[&SegmentRef],
    args: &Args,
    pass: usize,
    spent: &mut [f64; 4],
    ci_spent: &mut f64,
) -> Result<(Census, CiGroup, bool), String> {
    let cfg = RlogConfig::default();
    // The base index pass splits its layers and encodes the count index; the
    // row-set pass does neither.
    let index_cfg = |row_sets: bool| CensusConfig {
        indexing: true,
        tokenize: false,
        row_sets,
        keep_encoded: false,
        splits: !row_sets,
        count_index: !row_sets,
        query_terms: args.terms.clone(),
    };
    let sides = if args.row_sets { 4 } else { 3 };
    let mut builders = vec![
        CensusBuilder::new(CensusConfig::default()),
        CensusBuilder::new(CensusConfig {
            tokenize: true,
            ..CensusConfig::default()
        }),
        CensusBuilder::new(index_cfg(false)),
    ];
    if args.row_sets {
        builders.push(CensusBuilder::new(index_cfg(true)));
    }
    for seg in segs {
        let key = &seg.data_object_key;
        let data = get_object(store, seg).await?;
        // Rotate which pass meets the bytes first, so none always runs on a
        // cold cache.
        for step in 0..sides {
            let side = (pass + step) % sides;
            let t0 = process_cpu_s();
            token_census::census_object(&mut builders[side], key, &data, &cfg)?;
            spent[side] += process_cpu_s() - t0;
        }
    }
    let mut done = Vec::with_capacity(sides);
    for (side, b) in builders.into_iter().enumerate() {
        let t0 = process_cpu_s();
        let (census, report_s) = b.finish_timed(&mut process_cpu_s)?;
        // The split and count index phase is report work, not index work.
        spent[side] += process_cpu_s() - t0 - report_s;
        done.push(census);
    }
    let row_set_pass = if args.row_sets { done.pop() } else { None };
    let mut census = done.pop().ok_or("no index pass")?;
    for base in &done {
        if base.rows != census.rows || base.blocks != census.blocks {
            return Err("the baseline and index passes saw different rows".into());
        }
    }
    if let Some(rs) = row_set_pass {
        if rs.layers != census.layers || rs.distinct_term_blocks != census.distinct_term_blocks {
            return Err("the index passes with and without row sets differ".into());
        }
        census.row_sets = rs.row_sets;
    }
    drop(done);

    // The bounded count index build, alone: every other builder of this
    // output is dropped, and the high-water is reset, so its peak is its own.
    let reset = reset_hwm();
    let t0 = process_cpu_s();
    let mut b = BoundedCiBuilder::new(CiRule::APPROVED, args.ci_sketch_width)?;
    *ci_spent += process_cpu_s() - t0;
    for exact_pass in [false, true] {
        if exact_pass {
            let t0 = process_cpu_s();
            b.start_exact()?;
            *ci_spent += process_cpu_s() - t0;
        }
        for seg in segs {
            let data = get_object(store, seg).await?;
            let t0 = process_cpu_s();
            count_index::bounded_object(&mut b, &seg.data_object_key, &data, &cfg)?;
            *ci_spent += process_cpu_s() - t0;
        }
    }
    let t0 = process_cpu_s();
    let built = b.finish()?;
    *ci_spent += process_cpu_s() - t0;
    let process_hwm_bytes = vm_hwm_bytes();
    if (built.rows, built.blocks) != (census.rows, census.blocks) {
        return Err(format!(
            "the bounded count index saw {} rows in {} blocks, the census {} in {}",
            built.rows, built.blocks, census.rows, census.blocks
        ));
    }
    let mismatches = bounded_mismatches(&built, &census.count_index);
    let group = CiGroup {
        output,
        terms_passing: built.terms_passing,
        candidates: built.candidates,
        peak_tracked_bytes: built.peak_tracked_bytes,
        process_hwm_bytes,
        mismatches,
    };
    Ok((census, group, reset))
}

fn query_line(q: &QueryAnswer) -> String {
    match q {
        QueryAnswer::Single {
            term,
            token,
            blocks,
            rows,
            scan_floor_bytes,
            units,
        } => {
            let classes: Vec<String> = RowSetClass::ALL
                .iter()
                .map(|c| {
                    let n = units.iter().filter(|u| u.class == *c).count();
                    format!("units.{}={n}", c.name())
                })
                .collect();
            format!(
                "query {term:?} token={token:?} blocks={blocks} rows={rows} \
                 scan_floor_bytes={scan_floor_bytes} {}",
                classes.join(" ")
            )
        }
        QueryAnswer::TokenizesToNothing { term } => {
            format!("query {term:?} tokenizes to nothing; not counted")
        }
        QueryAnswer::NotSingleToken { term, tokens } => {
            format!(
                "query {term:?} is {} tokens {tokens:?}; not counted",
                tokens.len()
            )
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use ravel_object_store::gcs::fake::FakeGcs;
    use ravel_object_store::instrument::InstrumentedStore;

    use super::*;

    const BUCKET: &str = "token-census";
    const TENANT: &str = "token-census-fixture";

    fn writes(fake: &FakeGcs) -> Vec<String> {
        fake.requests()
            .iter()
            .filter(|r| !matches!(r.method.as_str(), "GET" | "HEAD"))
            .map(|r| format!("{} {}", r.method, r.path))
            .collect()
    }

    /// A `--store gcs` run, the census and `--s1c`, over the fixture tenant in
    /// a fake GCS bucket: the store is the one the flags build, pointed at the
    /// fake's endpoint, and the run issues no PUT and no DELETE, by the store
    /// calls and by the requests the endpoint received. With `--output` it
    /// reads that output's data objects only.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_gcs_run_writes_nothing_to_the_store() {
        let fake = FakeGcs::start(BUCKET).await.unwrap();
        let tenant = TenantId::new(TENANT).hash();
        let layout = publish_fixture(Arc::new(GcsStore::new(fake.config()).unwrap()), tenant)
            .await
            .unwrap();
        // The endpoint records the writes a run would issue.
        assert!(!writes(&fake).is_empty());

        let dir = tempfile::tempdir().unwrap();
        for (mode, output) in [
            (None, None),
            (None, Some("1/1")),
            (Some("--s1c"), None),
            (Some("--s1c"), Some("1/1")),
        ] {
            let case = format!("{mode:?} {output:?}");
            fake.clear_requests();
            let report = dir.path().join("report.json");
            let mut argv = vec![
                "token_census",
                "--store",
                "gcs",
                "--gcs-bucket",
                BUCKET,
                "--tenant",
                TENANT,
                "--repeat",
                "1",
                "--out",
                report.to_str().unwrap(),
            ];
            argv.extend(mode);
            argv.extend(output.iter().flat_map(|o| ["--output", *o]));
            let args = Args::try_parse_from(argv).unwrap();

            let StoreTarget::Gcs(mut config) = store_target(&args).unwrap() else {
                panic!("--store gcs builds a GCS store");
            };
            assert_eq!(config.bucket, BUCKET);
            assert_eq!(config.base_url, None);
            let endpoint = fake.config();
            config.base_url = endpoint.base_url;
            config.allow_http = endpoint.allow_http;
            config.skip_signature = endpoint.skip_signature;
            let (store, store_name) = open_store(StoreTarget::Gcs(config)).unwrap();
            let store = Arc::new(InstrumentedStore::new(store));
            let metrics = store.metrics();

            let selection = check_flags(&args).unwrap();
            let source = Source {
                store,
                store_name,
                tenant,
                now_ns: FIXTURE_NOW_NS,
            };
            assert!(run_on(&args, selection, source).await.unwrap(), "{case}");

            let calls = metrics.snapshot();
            assert_eq!((calls.put.calls, calls.delete.calls), (0, 0), "{case}");
            assert!(calls.get.calls > 0 && calls.list_calls() > 0, "{case}");
            // Of the fixture's served objects, the last is output 1/1's.
            let requests = fake.requests();
            let read: Vec<bool> = layout
                .served
                .iter()
                .map(|o| requests.iter().any(|r| r.is_object(BUCKET, &o.key)))
                .collect();
            let unnamed = output.is_none();
            assert_eq!(read, [unnamed, unnamed, unnamed, true], "{case}");
            assert_eq!(writes(&fake), Vec::<String>::new(), "{case}");

            let json: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
            let (named, stamp) = match mode {
                None => (&json["stamp"], None),
                Some(_) => (&json, json["stamp"].as_str()),
            };
            assert_eq!(named["store"], "gcs", "{case}");
            assert_eq!(named["outputs_selected"], output.unwrap_or("all"), "{case}");
            if let Some(stamp) = stamp {
                assert!(stamp.contains(" store=gcs "), "{stamp}");
            }
        }
    }
}
