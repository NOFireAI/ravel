//! Token census (issue #5062, ADR-5060 decision 1): the encoded size and build
//! CPU of an exact token index over one tenant's log bodies, by layer.
//! Report-only: an operator runs it against a tenant; no production path calls
//! it. docs/internal/bench-reports.md, "token_census", describes the figures.
//!
//! The tenant's logs snapshot is resolved through ravel-catalog over its full
//! time range, so only served objects (no superseded L0) are read. Each object
//! is read whole once per repeat. Prints one stamp line, one `figure` line per
//! figure and one `query` line per `--term`, and writes a JSON report.
//!
//! Exit codes: 0 when every figure is present exactly once, 1 otherwise or on
//! any error.

use std::process::ExitCode;
use std::sync::Arc;

use bytes::Bytes;
use clap::{Parser, ValueEnum};
use ravel_bench::token_census::{
    self, Census, CensusBuilder, CensusConfig, Figure, QueryAnswer, complete, decide, figure,
    figure_line, figures,
};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::RlogConfig;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::s3::{S3Config, S3Store};
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};
use ravel_types::{Signal, TenantHash, TenantId, TimeRange};
use serde::Serialize;
use uuid::Uuid;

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
    /// Run on the built-in two-object fixture in a memory store instead.
    #[arg(long)]
    fixture: bool,
    /// The tenant hash, hex.
    #[arg(long, conflicts_with = "tenant")]
    tenant_hash: Option<String>,
    /// The tenant id, hashed by `TenantId::hash`; a deployment with a keyed
    /// tenant-hash scheme passes --tenant-hash instead.
    #[arg(long)]
    tenant: Option<String>,
    /// The tenant's logs shard count.
    #[arg(long, default_value_t = 1)]
    shard_count: u32,
    /// Index passes, each paired with a decode-only pass; CPU figures are the
    /// medians.
    #[arg(long, default_value_t = 5)]
    repeat: usize,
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
    objects: usize,
    live_bytes: u64,
    profile: &'static str,
    cpu_clock: &'static str,
}

#[derive(Serialize)]
struct Report<'a> {
    stamp: &'a Stamp,
    repeat: usize,
    figures: &'a [Figure],
    complete: bool,
    decision: Option<token_census::Decision>,
    queries: &'a [QueryAnswer],
    objects: &'a [token_census::ObjectEntry],
}

const CPU_CLOCK: &str = "CLOCK_PROCESS_CPUTIME_ID around each object's decode or index work \
     and the index encode, never around a GET";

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

fn s3_config_from_env() -> S3Config {
    let get = |key: &str| std::env::var(key).unwrap_or_default();
    S3Config {
        bucket: get("RAVEL_S3_BUCKET"),
        region: get("RAVEL_S3_REGION"),
        endpoint: std::env::var("RAVEL_S3_ENDPOINT").ok(),
        access_key_id: get("RAVEL_S3_ACCESS_KEY_ID"),
        secret_access_key: get("RAVEL_S3_SECRET_ACCESS_KEY"),
        allow_http: std::env::var("RAVEL_S3_ALLOW_HTTP").as_deref() == Ok("true"),
        force_path_style: std::env::var("RAVEL_S3_FORCE_PATH_STYLE").as_deref() != Ok("false"),
        kms_key_id: None,
        session_token: None,
        credentials_file: None,
        auth: Default::default(),
        instance_metadata_endpoint: None,
    }
}

/// The fixture's time: past every seal margin of its one hour.
const FIXTURE_NOW_NS: i64 = 4 * 3_600 * 1_000_000_000;

/// Publishes the fixture objects as L0 commits of `tenant`.
async fn publish_fixture(store: &dyn ObjectStoreBackend, tenant: TenantHash) -> Result<(), String> {
    for (i, bytes) in token_census::fixture_objects()?.into_iter().enumerate() {
        let version = u32::from(
            ravel_logseg::footer::trailer_version(&bytes).map_err(|e| format!("trailer: {e}"))?,
        );
        let writer_id = Uuid::from_u128(0x5062_0000 + i as u128);
        let rec = record::build(NewCommitRecord {
            tenant_hash: tenant,
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: i as u64 + 1,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: 0,
            series_count: 1,
            min_event_ts_ns: 1_000,
            max_event_ts_ns: 10_000,
            min_ingest_ts_ns: 1_000,
            max_ingest_ts_ns: 10_000,
            segment_format_version: version,
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        })
        .map_err(|e| format!("commit record: {e}"))?;
        let key = keys::reconstruct_data_key(&rec).map_err(|e| format!("data key: {e}"))?;
        store
            .put(&key, Bytes::from(bytes), PutOptions::default())
            .await
            .map_err(|e| format!("put {key}: {e}"))?;
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .map_err(|e| format!("publish: {e}"))?;
    }
    Ok(())
}

async fn run(args: &Args) -> Result<bool, String> {
    if args.repeat == 0 {
        return Err("--repeat must be at least 1".into());
    }
    let (store, tenant, now_ns): (Arc<dyn ObjectStoreBackend>, TenantHash, i64) = if args.fixture {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("token-census-fixture").hash();
        publish_fixture(store.as_ref(), tenant).await?;
        (store, tenant, FIXTURE_NOW_NS)
    } else {
        let tenant = match (&args.tenant_hash, &args.tenant) {
            (Some(h), _) => TenantHash::from_hex(h).map_err(|e| format!("--tenant-hash: {e}"))?,
            (None, Some(t)) => TenantId::new(t).hash(),
            (None, None) => return Err("name the tenant: --tenant-hash or --tenant".into()),
        };
        let store: Arc<dyn ObjectStoreBackend> = match args.store {
            StoreKind::S3 => {
                Arc::new(S3Store::new(s3_config_from_env()).map_err(|e| format!("S3 store: {e}"))?)
            }
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| format!("clock: {e}"))?;
        let now_ns = i64::try_from(now.as_nanos()).map_err(|_| "clock past i64 ns")?;
        (store, tenant, now_ns)
    };

    let catalog = Catalog::new(
        Arc::clone(&store),
        CatalogConfig {
            shard_count: args.shard_count,
            ..CatalogConfig::default()
        },
    )
    .map_err(|e| format!("catalog: {e}"))?;
    let snapshot = catalog
        .resolve(
            &tenant,
            Signal::Logs,
            TimeRange {
                start_ns: 0,
                end_ns: now_ns,
            },
            &[],
            now_ns,
        )
        .await
        .map_err(|e| format!("resolve: {e}"))?;
    let segments = snapshot.segments;
    let live_bytes: u64 = segments.iter().map(|s| s.object_size).sum();

    let (git, arch, nproc, mem_total_kib) = token_census::host();
    let stamp = Stamp {
        git,
        arch,
        nproc,
        mem_total_kib,
        tenant: tenant.to_hex(),
        objects: segments.len(),
        live_bytes,
        profile: if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        },
        cpu_clock: CPU_CLOCK,
    };
    println!(
        "stamp git={} arch={} nproc={} mem_total_kib={} tenant={} objects={} live_bytes={} profile={}",
        stamp.git,
        stamp.arch,
        stamp.nproc,
        stamp.mem_total_kib,
        stamp.tenant,
        stamp.objects,
        stamp.live_bytes,
        stamp.profile
    );

    let cfg = RlogConfig::default();
    let mut decode_cpu = Vec::with_capacity(args.repeat);
    let mut index_cpu = Vec::with_capacity(args.repeat);
    let mut kept: Option<Census> = None;
    for pass in 0..args.repeat {
        let mut decode = CensusBuilder::new(CensusConfig::default());
        let mut index = CensusBuilder::new(CensusConfig {
            indexing: true,
            keep_encoded: false,
            query_terms: args.terms.clone(),
        });
        let (mut d_s, mut i_s) = (0.0, 0.0);
        for seg in &segments {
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
            // Alternate which pass meets the bytes first, so neither always
            // runs on a warm cache.
            for side in [pass % 2, 1 - pass % 2] {
                let t0 = process_cpu_s();
                if side == 0 {
                    token_census::census_object(&mut decode, key, &got.data, &cfg)?;
                    d_s += process_cpu_s() - t0;
                } else {
                    token_census::census_object(&mut index, key, &got.data, &cfg)?;
                    i_s += process_cpu_s() - t0;
                }
            }
        }
        let t0 = process_cpu_s();
        let census = index.finish()?;
        i_s += process_cpu_s() - t0;
        let base = decode.finish()?;
        if base.rows != census.rows || base.blocks != census.blocks {
            return Err("the decode and index passes saw different rows".into());
        }
        if let Some(prev) = &kept
            && (prev.layers != census.layers
                || prev.row_sets != census.row_sets
                || prev.distinct_term_blocks != census.distinct_term_blocks)
        {
            return Err(format!("pass {pass} encoded different bytes than pass 0"));
        }
        decode_cpu.push(d_s);
        index_cpu.push(i_s);
        kept.get_or_insert(census);
    }
    let census = kept.ok_or("no pass ran")?;

    let figs = figures(&census, live_bytes, &decode_cpu, &index_cpu);
    for f in &figs {
        println!("{}", figure_line(f));
    }
    for q in &census.queries {
        println!("{}", query_line(q));
    }
    let ok = complete(&figs);
    let decision = match (
        figure(&figs, "base_index_share"),
        figure(&figs, "build_cpu_us_per_row"),
    ) {
        (Some(s), Some(c)) => Some((decide(s, c), s, c)),
        _ => None,
    };
    if args.decide {
        match decision {
            Some((d, s, c)) => println!(
                "decide {} base_index_share={s:.6} build_cpu_us_per_row={c:.6} \
                 (GO: share <= {} and cpu <= {}; STOP: share > {} or cpu > {})",
                serde_json::to_value(d)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default(),
                token_census::GO_SHARE,
                token_census::GO_CPU_US_PER_ROW,
                token_census::STOP_SHARE,
                token_census::STOP_CPU_US_PER_ROW,
            ),
            None => println!("decide missing: base_index_share or build_cpu_us_per_row absent"),
        }
    }
    let report = Report {
        stamp: &stamp,
        repeat: args.repeat,
        figures: &figs,
        complete: ok,
        decision: decision.map(|d| d.0),
        queries: &census.queries,
        objects: &census.objects,
    };
    let json = serde_json::to_string_pretty(&report).map_err(|e| format!("report: {e}"))?;
    std::fs::write(&args.out, json).map_err(|e| format!("write {}: {e}", args.out.display()))?;
    if !ok {
        println!("incomplete: a figure is missing or repeated");
    }
    Ok(ok)
}

fn query_line(q: &QueryAnswer) -> String {
    match q {
        QueryAnswer::Single {
            term,
            token,
            blocks,
            rows,
        } => format!("query {term:?} token={token:?} blocks={blocks} rows={rows}"),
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
