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
//! largest output's. The base index pass also splits its layers by term
//! (issue #5165), in a phase whose CPU is taken out of that pass's.
//! Each object is read whole once per repeat. Prints one stamp line,
//! one `figure` line per figure and one `query` line per `--term`, and writes a
//! JSON report.
//!
//! A CPU-per-row figure that is negative or not finite is printed with a
//! `noisy` marker. Exit codes: 0 when every figure is present exactly once and
//! the gate does not refuse (it refuses only when `base_index_share` is within
//! the stop bound and `build_cpu_us_per_row` is noisy), 1 otherwise or on any
//! error.

use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, ValueEnum};
use ravel_bench::token_census::{
    self, Census, CensusBuilder, CensusConfig, CensusUnit, Figure, QueryAnswer, RowSetClass,
    complete, figure_line, figures, gate,
};
use ravel_bench::token_census_tenant::{
    FIXTURE_NOW_NS, Served, ShardSource, publish_fixture, resolve_served,
};
use ravel_catalog::SegmentRef;
use ravel_logseg::RlogConfig;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::s3::S3Store;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_types::{TenantHash, TenantId};
use serde::Serialize;

#[derive(Copy, Clone, Debug, ValueEnum)]
enum StoreKind {
    /// S3 from the `RAVEL_S3_*` environment.
    S3,
}

#[derive(Parser, Debug)]
#[command(about = "Token census: exact token index size and build CPU for one tenant")]
struct Args {
    #[arg(long, value_enum, default_value_t = StoreKind::S3)]
    store: StoreKind,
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
}

const CPU_CLOCK: &str = "CLOCK_PROCESS_CPUTIME_ID around each object's decode, tokenize, \
     index or index-with-row-sets work and each index encode, never around a GET";

fn main() -> ExitCode {
    let args = Args::parse();
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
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

async fn run(args: &Args) -> Result<bool, String> {
    if args.repeat == 0 {
        return Err("--repeat must be at least 1".into());
    }
    let (store, tenant, now_ns): (Arc<dyn ObjectStoreBackend>, TenantHash, i64) = if args.fixture {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("token-census-fixture").hash();
        publish_fixture(Arc::clone(&store), tenant).await?;
        (store, tenant, FIXTURE_NOW_NS)
    } else {
        let tenant = match (&args.tenant_hash, &args.tenant) {
            (Some(h), _) => TenantHash::from_hex(h).map_err(|e| format!("--tenant-hash: {e}"))?,
            (None, Some(t)) => TenantId::new(t).hash(),
            (None, None) => return Err("name the tenant: --tenant-hash or --tenant".into()),
        };
        let store: Arc<dyn ObjectStoreBackend> = match args.store {
            StoreKind::S3 => Arc::new(
                S3Store::new(ravel_bench::harness::s3_config_from_env())
                    .map_err(|e| format!("S3 store: {e}"))?,
            ),
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| format!("clock: {e}"))?;
        let now_ns = i64::try_from(now.as_nanos()).map_err(|_| "clock past i64 ns")?;
        (store, tenant, now_ns)
    };

    let served: Served =
        resolve_served(Arc::clone(&store), tenant, now_ns, args.shard_count).await?;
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
         largest_group_objects={}",
        served.segments.len(),
        outputs.len(),
        largest.0,
        largest.1
    );

    // Sides: decode only, decode and tokenize, base index, and, with row
    // sets on, the index with row sets.
    let sides = if args.row_sets { 4 } else { 3 };
    let mut cpu: [Vec<f64>; 4] = Default::default();
    let mut kept: Option<Census> = None;
    for pass in 0..args.repeat {
        let mut spent = [0.0f64; 4];
        let mut built = Vec::with_capacity(outputs.len());
        // One output at a time: its builders and object bytes are dropped
        // before the next output starts, so memory is bounded by the largest.
        for (key, segs) in &outputs {
            let census = census_output(store.as_ref(), segs, args, pass, &mut spent).await?;
            built.push((*key, census));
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
    };
    println!(
        "stamp git={} arch={} nproc={} mem_total_kib={} tenant={} shard_count={} \
         shard_generations={} shard_source={} watermark_hour={} pending_erasure={} objects={} \
         objects_l0={} objects_l1={} live_bytes={} unit={} groups={} largest_group_rows={} \
         largest_group_objects={} peak_tracked_bytes_sum={} profile={}",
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
        stamp.profile
    );

    let figs = figures(
        &census,
        live_bytes,
        decode_cpu,
        tokenize_cpu,
        index_cpu,
        args.row_sets.then_some(row_set_cpu.as_slice()),
    );
    for f in &figs {
        println!("{}", figure_line(f));
    }
    for q in &census.queries {
        println!("{}", query_line(q));
    }
    let ok = complete(&figs, args.row_sets);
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
    };
    let json = serde_json::to_string_pretty(&report).map_err(|e| format!("report: {e}"))?;
    std::fs::write(&args.out, json).map_err(|e| format!("write {}: {e}", args.out.display()))?;
    if !ok {
        println!("incomplete: a figure is missing or repeated");
    }
    Ok(ok && refused.is_none())
}

/// One compaction output's census in pass `pass`: every side's builder over
/// `segs`, each object GET once and its bytes dropped before the next, the
/// builders finished and dropped before returning. Adds each side's CPU to
/// `spent`; returns the base index census with the row-set pass's row sets.
async fn census_output(
    store: &dyn ObjectStoreBackend,
    segs: &[&SegmentRef],
    args: &Args,
    pass: usize,
    spent: &mut [f64; 4],
) -> Result<Census, String> {
    let cfg = RlogConfig::default();
    // The base index pass splits its layers; the row-set pass does not.
    let index_cfg = |row_sets: bool| CensusConfig {
        indexing: true,
        tokenize: false,
        row_sets,
        keep_encoded: false,
        splits: !row_sets,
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
        // Rotate which pass meets the bytes first, so none always runs on a
        // cold cache.
        for step in 0..sides {
            let side = (pass + step) % sides;
            let t0 = process_cpu_s();
            token_census::census_object(&mut builders[side], key, &got.data, &cfg)?;
            spent[side] += process_cpu_s() - t0;
        }
    }
    let mut done = Vec::with_capacity(sides);
    for (side, b) in builders.into_iter().enumerate() {
        let t0 = process_cpu_s();
        let (census, split_s) = b.finish_timed(&mut process_cpu_s)?;
        // The split phase is report work, not index work.
        spent[side] += process_cpu_s() - t0 - split_s;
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
    Ok(census)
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
