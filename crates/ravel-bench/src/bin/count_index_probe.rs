//! Count index cold-read probe (issue #5165, ADR-5165 step S1b): what a Q01
//! count of one term reads from a tenant's count indexes, timed.
//! Report-only. docs/internal/bench-reports.md, "count_index_probe",
//! describes the sequence and the figures.
//!
//! A write run resolves the tenant's served logs objects, builds each
//! compaction output's `CI(16, 4096)` with the bounded builder, and writes each
//! encoded index and a manifest under a scratch prefix in the scratch bucket
//! (`RAVEL_PROBE_BUCKET`, refused when unset or equal to `RAVEL_S3_BUCKET`).
//! The tenant's data is read through a store that refuses every write. Then,
//! per `--term`, it reads every output's index for that term (its tail, the
//! dictionary block that would hold the term and the term's payload) and
//! reports GETs, bytes and wall time per read, checking each read against the
//! counts it wrote. The invocation's first read is the cold read, and the
//! cold-read band is decided on it; later reads are reported as warm. Each
//! term's read is held to figure 9's GET and byte limits. A
//! `--read-only --prefix P` run skips the build and reads what an earlier
//! `--keep` run left, so the caller can drop the page cache between the two.
//! Unless `--keep`, the run deletes the objects it wrote, or, read-only, the
//! objects the write run's manifest records; never a listing of the prefix.
//!
//! Exit codes: 0 when every read matched the counts written, every term's read
//! is within figure 9's limits and the cleanup succeeded, 1 otherwise or on
//! any error.

use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, ValueEnum};
use ravel_bench::token_census;
use ravel_bench::token_census::count_index::{
    self, CiRule, ProbeManifest, ProbeRead, ReadOnlyStore, probe_build, probe_delete_keys,
    probe_manifest, probe_manifest_keys, probe_read, probe_summary, probe_write,
    refuse_same_bucket, single_token,
};
use ravel_bench::token_census_tenant::{FIXTURE_NOW_NS, publish_fixture};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::s3::S3Store;
use ravel_types::{TenantHash, TenantId};
use serde::Serialize;

#[derive(Copy, Clone, Debug, ValueEnum)]
enum StoreKind {
    /// S3 from the `RAVEL_S3_*` environment; the scratch bucket from
    /// `RAVEL_PROBE_BUCKET`.
    S3,
}

#[derive(Parser, Debug)]
#[command(
    about = "Count index cold-read probe: what a Q01 count reads from one tenant's count indexes"
)]
struct Args {
    #[arg(long, value_enum, default_value_t = StoreKind::S3)]
    store: StoreKind,
    /// Run on the token census fixture tenant, with the data and the scratch
    /// in two memory stores.
    #[arg(long)]
    fixture: bool,
    /// The tenant hash, hex.
    #[arg(long, conflicts_with = "tenant")]
    tenant_hash: Option<String>,
    /// The tenant id, hashed by `TenantId::hash`.
    #[arg(long)]
    tenant: Option<String>,
    /// The tenant's logs shard count, only for a tenant with no provisioning
    /// record.
    #[arg(long)]
    shard_count: Option<u32>,
    /// A word to count (repeatable); each must be one token.
    #[arg(long = "term", required = true)]
    terms: Vec<String>,
    /// Reads per term. The invocation's first read is the cold read; every
    /// later read is warm, and each term's warm reads give a median.
    #[arg(long, default_value_t = 5)]
    repeat: usize,
    /// The scratch prefix. A write run without it makes one from the tenant
    /// hash and the process id; a read-only run needs it.
    #[arg(long)]
    prefix: Option<String>,
    /// Read what an earlier `--keep` run wrote under `--prefix`; build and
    /// write nothing.
    #[arg(long)]
    read_only: bool,
    /// Leave the probe's objects in place on exit.
    #[arg(long)]
    keep: bool,
    /// Cells per row of the bounded builder's sketch; refused above 2^30.
    #[arg(long, default_value_t = count_index::CI_SKETCH_WIDTH)]
    ci_sketch_width: usize,
    /// Where to write the JSON report.
    #[arg(long, default_value = "count_index_probe.json")]
    out: std::path::PathBuf,
}

#[derive(Serialize)]
struct TermReport<'a> {
    term: &'a str,
    token: String,
    reads: Vec<ProbeRead>,
}

#[derive(Serialize)]
struct Report<'a> {
    prefix: &'a str,
    read_only: bool,
    kept: bool,
    outputs: usize,
    ci_bytes: u64,
    terms: Vec<TermReport<'a>>,
    figures: Vec<(String, Option<f64>)>,
    decisions: Vec<String>,
    within_limits: bool,
}

fn main() -> ExitCode {
    let args = Args::parse();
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
    match rt.block_on(run(&args)) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(1)
        }
    }
}

/// The data store (read through [`ReadOnlyStore`]), the scratch store, the
/// tenant and the time to resolve at.
type Stores = (
    Arc<dyn ObjectStoreBackend>,
    Arc<dyn ObjectStoreBackend>,
    TenantHash,
    i64,
);

async fn stores(args: &Args) -> Result<Stores, String> {
    if args.fixture {
        if args.read_only {
            return Err(
                "--fixture --read-only reads nothing: the fixture's memory stores end with the run"
                    .into(),
            );
        }
        let data: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("token-census-fixture").hash();
        publish_fixture(Arc::clone(&data), tenant).await?;
        let data: Arc<dyn ObjectStoreBackend> = Arc::new(ReadOnlyStore(data));
        let scratch: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        return Ok((data, scratch, tenant, FIXTURE_NOW_NS));
    }
    let StoreKind::S3 = args.store;
    let data_cfg = ravel_bench::harness::s3_config_from_env();
    let scratch_bucket = std::env::var("RAVEL_PROBE_BUCKET").unwrap_or_default();
    refuse_same_bucket(&data_cfg.bucket, &scratch_bucket)?;
    let tenant = match (&args.tenant_hash, &args.tenant) {
        (Some(h), _) => TenantHash::from_hex(h).map_err(|e| format!("--tenant-hash: {e}"))?,
        (None, Some(t)) => TenantId::new(t).hash(),
        (None, None) => return Err("name the tenant: --tenant-hash or --tenant".into()),
    };
    let mut scratch_cfg = data_cfg.clone();
    scratch_cfg.bucket = scratch_bucket;
    let data: Arc<dyn ObjectStoreBackend> = Arc::new(ReadOnlyStore(Arc::new(
        S3Store::new(data_cfg).map_err(|e| format!("S3 data store: {e}"))?,
    )));
    let scratch: Arc<dyn ObjectStoreBackend> =
        Arc::new(S3Store::new(scratch_cfg).map_err(|e| format!("S3 scratch store: {e}"))?);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| format!("clock: {e}"))?;
    let now_ns = i64::try_from(now.as_nanos()).map_err(|_| "clock past i64 ns")?;
    Ok((data, scratch, tenant, now_ns))
}

async fn run(args: &Args) -> Result<bool, String> {
    if args.repeat == 0 {
        return Err("--repeat must be at least 1".into());
    }
    count_index::sketch_width(args.ci_sketch_width)?;
    let mut tokens = Vec::with_capacity(args.terms.len());
    for t in &args.terms {
        let tok =
            single_token(t).ok_or_else(|| format!("--term {t:?} is not exactly one token"))?;
        let tok = String::from_utf8_lossy(&tok).into_owned();
        if tokens.contains(&tok) {
            return Err(format!(
                "--term {t:?} is the same token as an earlier --term"
            ));
        }
        tokens.push(tok);
    }
    let stores = stores(args).await?;
    let (scratch, tenant) = (Arc::clone(&stores.1), stores.2);
    let prefix = match (&args.prefix, args.read_only) {
        (Some(p), _) => p.trim_end_matches('/').to_string(),
        (None, true) => {
            return Err("--read-only needs --prefix, the prefix a --keep run printed".into());
        }
        (None, false) => format!(
            "count-index-probe/{}/{}",
            tenant.to_hex(),
            std::process::id()
        ),
    };
    if prefix.is_empty() {
        return Err("--prefix is empty".into());
    }
    let (git, arch, nproc, mem_total_kib) = token_census::host();
    println!(
        "stamp git={git} arch={arch} nproc={nproc} mem_total_kib={mem_total_kib} tenant={} \
         prefix={prefix} read_only={} keep={} rule=CI({},{})",
        tenant.to_hex(),
        args.read_only,
        args.keep,
        CiRule::APPROVED.divisor,
        CiRule::APPROVED.cap,
    );
    // The keys the cleanup may delete: what this run put, or, read-only, what
    // the write run's manifest records. Never a listing of the prefix.
    let mut written = Vec::new();
    let result = probe(args, &tokens, stores, &prefix, &mut written).await;
    if !args.keep {
        match probe_delete_keys(scratch.as_ref(), &written).await {
            Ok(n) => println!("deleted prefix={prefix} objects={n}"),
            Err(e) => {
                eprintln!("error: cleanup of prefix={prefix}: {e}");
                // A failed probe's own error comes first.
                result?;
                return Err(e);
            }
        }
    } else {
        println!("kept prefix={prefix} objects={}", written.len());
    }
    result
}

async fn probe(
    args: &Args,
    tokens: &[String],
    (data, scratch, tenant, now_ns): Stores,
    prefix: &str,
    written: &mut Vec<String>,
) -> Result<bool, String> {
    let manifest: ProbeManifest = if args.read_only {
        let manifest = probe_manifest(scratch.as_ref(), prefix).await?;
        *written = probe_manifest_keys(&manifest, prefix)?;
        manifest
    } else {
        let built =
            probe_build(data, tenant, now_ns, args.shard_count, args.ci_sketch_width).await?;
        probe_write(
            scratch.as_ref(),
            prefix,
            &tenant.to_hex(),
            &built,
            &args.terms,
            written,
        )
        .await?
    };
    let ci_bytes: u64 = manifest.outputs.iter().map(|o| o.size).sum();
    let mut figures: Vec<(String, Option<f64>)> = vec![
        ("probe_outputs".into(), Some(manifest.outputs.len() as f64)),
        ("probe_ci_bytes".into(), Some(ci_bytes as f64)),
    ];
    let start = std::time::Instant::now();
    let now_s = move || start.elapsed().as_secs_f64();
    let mut terms = Vec::new();
    for (term, token) in args.terms.iter().zip(tokens) {
        let mut reads = Vec::with_capacity(args.repeat);
        for i in 0..args.repeat {
            let r = probe_read(Arc::clone(&scratch), &manifest, token, &now_s).await?;
            println!(
                "probe_read token={token:?} read={i} gets={} bytes={} wall_s={:.6} outputs_hit={} rows={}",
                r.cost.gets, r.cost.bytes, r.wall_s, r.outputs_hit, r.rows
            );
            reads.push(r);
        }
        terms.push(TermReport {
            term,
            token: token.clone(),
            reads,
        });
    }
    let by_token: Vec<(String, Vec<ProbeRead>)> = terms
        .iter()
        .map(|t| (t.token.clone(), t.reads.clone()))
        .collect();
    let summary = probe_summary(&by_token)?;
    figures.extend(summary.figures);
    for (name, v) in &figures {
        match v {
            Some(v) if v.fract() == 0.0 && v.abs() < 1e15 => {
                println!("figure {name} {}", *v as i64)
            }
            Some(v) => println!("figure {name} {v:.6}"),
            None => println!("figure {name} none"),
        }
    }
    for line in count_index::band_lines() {
        if let Some(probe_band) = line.strip_suffix(" (count_index_probe)") {
            println!("{probe_band}");
        }
    }
    for d in &summary.decisions {
        println!("{d}");
    }
    if !summary.within_limits {
        println!(
            "over_limits: a term's read passes figure 9's {} GETs or {} bytes",
            count_index::CI_Q01_MAX_GETS,
            count_index::CI_Q01_MAX_BYTES
        );
    }
    let report = Report {
        prefix,
        read_only: args.read_only,
        kept: args.keep,
        outputs: manifest.outputs.len(),
        ci_bytes,
        terms,
        figures,
        decisions: summary.decisions,
        within_limits: summary.within_limits,
    };
    let json = serde_json::to_string_pretty(&report).map_err(|e| format!("report: {e}"))?;
    std::fs::write(&args.out, json).map_err(|e| format!("write {}: {e}", args.out.display()))?;
    Ok(report.within_limits)
}
