//! Fault proxy for the store-fault drill (design for issue #5567, task 9a): it
//! forwards HTTP requests to a GCS endpoint and holds, fails or drops chosen
//! object PUTs by rule. docs/internal/bench-reports.md, "store_fault_proxy",
//! describes the rule file, the log and the report.
//!
//! Exit codes: 0 after SIGTERM with the report printed; 1 when the rules, the
//! upstream, an address or the log file is refused, when a log line could not be
//! written, or when the log did not drain at the stop (the report is printed
//! first in the last two cases, unless the log is a stdout that is stalled); 2
//! on a usage error.

use std::fs::OpenOptions;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use ravel_bench::store_fault_proxy::{ProxyConfig, RuleSet, start};
use ravel_ingest::SystemClock;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};

#[derive(Parser, Debug)]
#[command(
    about = "Drill tool: a reverse proxy to a GCS endpoint that holds, fails or drops chosen object PUTs by rule"
)]
struct Args {
    /// Address for store traffic.
    #[arg(long)]
    listen: SocketAddr,
    /// Address for POST /arm and GET /report.
    #[arg(long)]
    admin: SocketAddr,
    /// Base URL every request is forwarded to.
    #[arg(long)]
    upstream: String,
    /// JSON file with the array of rules; `[]` for a proxy that only forwards.
    #[arg(long)]
    rules: PathBuf,
    /// Seed of the held positions; required when a rule has a share.
    #[arg(long)]
    seed: Option<u64>,
    /// New file for the log, one JSON line per request a rule acted on; stdout
    /// when omitted. A file that exists is refused.
    #[arg(long)]
    log: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .init();
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(1)
        }
    }
}

async fn run(args: Args) -> Result<(), String> {
    let text = std::fs::read_to_string(&args.rules)
        .map_err(|e| format!("--rules {}: {e}", args.rules.display()))?;
    let rules = RuleSet::from_json(&text, args.seed).map_err(|e| e.to_string())?;
    let mut terminate =
        signal(SignalKind::terminate()).map_err(|e| format!("SIGTERM handler: {e}"))?;
    let store = bind("--listen", args.listen).await?;
    let admin = bind("--admin", args.admin).await?;
    let log: Box<dyn Write + Send> = match &args.log {
        None => Box::new(std::io::stdout()),
        Some(path) => Box::new(
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(|e| format!("--log {}: {e}", path.display()))?,
        ),
    };
    let config = ProxyConfig {
        upstream: args.upstream,
        rules,
        log,
        clock: Arc::new(SystemClock),
    };
    let proxy = start(config, store, admin).map_err(|e| e.to_string())?;
    eprintln!(
        "listening store={} admin={}",
        proxy.store_addr(),
        proxy.admin_addr()
    );
    terminate.recv().await;
    let (report, log_error) = proxy.stop();
    let line = serde_json::to_string(&report).map_err(|e| format!("report: {e}"))?;
    writeln!(std::io::stdout(), "{line}").map_err(|e| format!("print the report: {e}"))?;
    match log_error {
        None => Ok(()),
        Some(e) => Err(format!("the log is not complete: {e}")),
    }
}

async fn bind(flag: &str, address: SocketAddr) -> Result<TcpListener, String> {
    TcpListener::bind(address)
        .await
        .map_err(|e| format!("{flag} {address}: {e}"))
}
