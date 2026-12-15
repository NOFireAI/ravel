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
//! counts it wrote. A `--read-only --prefix P` run skips the build and reads
//! what an earlier `--keep` run left, so the caller can drop the page cache
//! between the two. The prefix is deleted on exit unless `--keep`.
//!
//! Exit codes: 0 when every read matched the counts written and every figure
//! was printed once, 1 otherwise or on any error.

use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, ValueEnum};
use ravel_bench::token_census::count_index::{
    self, CiEncoded, CiRule, ProbeManifest, ProbeRead, ReadOnlyStore, bounded_object,
    probe_delete_prefix, probe_manifest, probe_read, probe_write, refuse_same_bucket, single_token,
};
use ravel_bench::token_census::{self, OutputKey};
use ravel_bench::token_census_tenant::{FIXTURE_NOW_NS, publish_fixture, resolve_served};
use ravel_logseg::RlogConfig;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::s3::S3Store;
use ravel_object_store::{GetRange, ObjectStoreBackend};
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
    /// Reads per term; the wall figure is their median.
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
    /// Leave the scratch prefix in place on exit.
    #[arg(long)]
    keep: bool,
    /// Cells per row of the bounded builder's sketch.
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
    figures: Vec<(String, f64)>,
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

/// Builds every output's approved count index with the bounded builder, one
/// output at a time, each object read whole once per pass.
async fn build(
    data: Arc<dyn ObjectStoreBackend>,
    tenant: TenantHash,
    now_ns: i64,
    args: &Args,
) -> Result<Vec<(OutputKey, CiEncoded)>, String> {
    let served = resolve_served(Arc::clone(&data), tenant, now_ns, args.shard_count).await?;
    let cfg = RlogConfig::default();
    let mut built = Vec::new();
    for (key, segs) in served.outputs() {
        let mut b = count_index::BoundedCiBuilder::new(CiRule::APPROVED, args.ci_sketch_width);
        for exact in [false, true] {
            if exact {
                b.start_exact()?;
            }
            for seg in &segs {
                let k = &seg.data_object_key;
                let got = data
                    .get(k, GetRange::Full)
                    .await
                    .map_err(|e| format!("get {k}: {e}"))?;
                bounded_object(&mut b, k, &got.data, &cfg)?;
            }
        }
        built.push((key, b.finish()?.encoded));
    }
    Ok(built)
}

async fn run(args: &Args) -> Result<bool, String> {
    if args.repeat == 0 {
        return Err("--repeat must be at least 1".into());
    }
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
    let (data, scratch, tenant, now_ns) = stores(args).await?;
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
    let result = probe(
        args,
        &tokens,
        data,
        Arc::clone(&scratch),
        tenant,
        now_ns,
        &prefix,
    )
    .await;
    if !args.keep {
        match probe_delete_prefix(scratch.as_ref(), &prefix).await {
            Ok(n) => println!("deleted prefix={prefix} objects={n}"),
            Err(e) => {
                eprintln!("error: cleanup: {e}");
                return Err(e);
            }
        }
    } else {
        println!("kept prefix={prefix}");
    }
    result
}

async fn probe(
    args: &Args,
    tokens: &[String],
    data: Arc<dyn ObjectStoreBackend>,
    scratch: Arc<dyn ObjectStoreBackend>,
    tenant: TenantHash,
    now_ns: i64,
    prefix: &str,
) -> Result<bool, String> {
    let manifest: ProbeManifest = if args.read_only {
        probe_manifest(scratch.as_ref(), prefix).await?
    } else {
        let built = build(data, tenant, now_ns, args).await?;
        probe_write(
            scratch.as_ref(),
            prefix,
            &tenant.to_hex(),
            &built,
            &args.terms,
        )
        .await?
    };
    let ci_bytes: u64 = manifest.outputs.iter().map(|o| o.size).sum();
    let mut figures: Vec<(String, f64)> = vec![
        ("probe_outputs".into(), manifest.outputs.len() as f64),
        ("probe_ci_bytes".into(), ci_bytes as f64),
    ];
    let start = std::time::Instant::now();
    let now_s = move || start.elapsed().as_secs_f64();
    let mut terms = Vec::new();
    let mut decisions = Vec::new();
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
        let first = &reads[0];
        if reads
            .iter()
            .any(|r| (r.cost, r.outputs_hit, r.rows) != (first.cost, first.outputs_hit, first.rows))
        {
            return Err(format!(
                "reads of {token:?} moved different requests or rows"
            ));
        }
        let walls: Vec<f64> = reads.iter().map(|r| r.wall_s).collect();
        let median = ravel_bench::t13::median(&walls).ok_or("no read")?;
        for (name, v) in [
            ("probe_gets", first.cost.gets as f64),
            ("probe_bytes", first.cost.bytes as f64),
            ("probe_outputs_hit", first.outputs_hit as f64),
            ("probe_rows", first.rows as f64),
            ("probe_first_wall_s", first.wall_s),
            ("probe_wall_s_median", median),
        ] {
            figures.push((format!("{name}.{token}"), v));
        }
        let d = count_index::decide_band(
            median,
            count_index::CI_GO_COLD_READ_S,
            count_index::CI_STOP_COLD_READ_S,
        );
        decisions.push(format!(
            "probe_decide cold_read.{token} {} probe_wall_s_median={median:.6} (GO <= {}, STOP > {}; \
             cold only when the page cache was dropped before this run)",
            serde_json::to_value(d)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default(),
            count_index::CI_GO_COLD_READ_S,
            count_index::CI_STOP_COLD_READ_S,
        ));
        terms.push(TermReport {
            term,
            token: token.clone(),
            reads,
        });
    }
    for (name, v) in &figures {
        if v.fract() == 0.0 && v.abs() < 1e15 {
            println!("figure {name} {}", *v as i64);
        } else {
            println!("figure {name} {v:.6}");
        }
    }
    println!(
        "ci_band cold_read_s GO <= {} STOP > {}",
        count_index::CI_GO_COLD_READ_S,
        count_index::CI_STOP_COLD_READ_S
    );
    for d in &decisions {
        println!("{d}");
    }
    let report = Report {
        prefix,
        read_only: args.read_only,
        kept: args.keep,
        outputs: manifest.outputs.len(),
        ci_bytes,
        terms,
        figures,
    };
    let json = serde_json::to_string_pretty(&report).map_err(|e| format!("report: {e}"))?;
    std::fs::write(&args.out, json).map_err(|e| format!("write {}: {e}", args.out.display()))?;
    Ok(true)
}
