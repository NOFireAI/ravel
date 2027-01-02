//! The server process: [`serve`] runs in it, [`ServerProcess`] is the parent's
//! handle on it.
//!
//! [`serve`] resolves its settings from `ravel-server`'s own flags, with every
//! flag at its default but the store, the mode and the read permits, against
//! the profile of an 8 GiB host with 2 CPUs ([`host_profile`]) rather than the
//! machine's memory. So the process memory budget, the caches carved from it,
//! the query budgets, the flush cadence, the ingest limits, the fold and the
//! maintenance loop are what the binary derives there. It leaves out what
//! needs a configured deployment or a durable bucket: authentication other
//! than static tokens, the startup store checks, alerting, the default
//! maintenance scratch directory, and the drain's settle wait.

use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use clap::Parser;
use ravel_maintain::RetentionConfig;
use ravel_server::config::HostProfile;
use ravel_server::{Cli, MaintenanceTaskConfig};
use serde::{Deserialize, Serialize};

use super::fixture::FixtureIndex;
use super::{SERVER_CORES, SERVER_CPU_LIST};
use crate::saturation::meminfo_kib;
use crate::saturation_run::{self as run, ServerOptions};

/// The tenant that holds the fixture, and the one the writes go to, as
/// `saturation_run` numbers and authenticates them.
pub const QUERY_TENANT: usize = 0;
pub const WRITE_TENANT: usize = 1;
const TENANTS: usize = 2;

/// Memory of the host the server's limits are derived for.
pub const HOST_MEMORY_BYTES: u64 = 8 << 30;
/// How long the server may take to load the fixture and start, and to stop.
const START_DEADLINE: Duration = Duration::from_secs(120);
const STOP_DEADLINE: Duration = Duration::from_secs(60);

/// What the server process prints, as one JSON line, once it serves.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ready {
    pub http: SocketAddr,
    pub health: SocketAddr,
    /// `std::thread::available_parallelism`.
    pub cores: usize,
    /// Worker threads of the server's runtime.
    pub workers: usize,
    pub read_permits: usize,
    pub write_permits: usize,
    /// Resident size with the fixture loaded, where the peak was reset.
    pub rss_at_start_bytes: u64,
    pub memory_budget_bytes: u64,
    pub read_cache_bytes: u64,
}

/// An 8 GiB, 2 CPU host with no cgroup limit and all of its memory available.
pub fn host_profile() -> HostProfile {
    HostProfile::new(
        SERVER_CORES,
        Some(HOST_MEMORY_BYTES),
        Some(HOST_MEMORY_BYTES),
        None,
        None,
        None,
        None,
        Some(HOST_MEMORY_BYTES),
        Some(0),
    )
}

/// The flags of the server process.
pub(super) fn server_cli(read_permits: usize) -> anyhow::Result<Cli> {
    let permits = read_permits.to_string();
    let cli = Cli::try_parse_from([
        "ravel-server",
        "--mode",
        "all",
        "--store",
        "memory",
        "--cpu-gate-read-permits",
        permits.as_str(),
    ])?;
    cli.validate()?;
    Ok(cli)
}

/// Runs the server until its standard input closes, which it also does when
/// the parent dies. Refuses to start unless the process reads exactly
/// [`SERVER_CORES`] cores.
pub fn serve(read_permits: usize, fixture_dir: &Path) -> anyhow::Result<()> {
    let cores = std::thread::available_parallelism()?.get();
    ensure!(
        cores == SERVER_CORES,
        "the server process reads {cores} cores, expected {SERVER_CORES}"
    );
    let cli = server_cli(read_permits)?;
    let runtime = run::server_runtime()?;
    runtime.block_on(serve_cli(cli, cores, fixture_dir))
}

async fn serve_cli(cli: Cli, cores: usize, fixture_dir: &Path) -> anyhow::Result<()> {
    let host = host_profile();
    let performance = cli.resolve_performance(&host)?;
    run::configure_allocator();
    let memory_gate = cli.resolve_memory_gate(&performance, &host)?;
    let cpu_gate_permits = cli.resolve_cpu_gate_permits(&host);
    let store = ravel_server::store::build_store(&cli, performance.cache_max_bytes).await?;
    FixtureIndex::load(fixture_dir, store.foreground.as_ref()).await?;
    let rss_at_start_bytes = reset_peak_rss()?;

    let gc_runtime = cli.resolve_gc_runtime(performance.query_deadline)?;
    let compactor = cli.resolve_compactor_config(&gc_runtime, &performance)?;
    let max_ingest_lag = cli.parse_max_ingest_lag()?;
    let lag = ravel_server::resolve_ingest_lag(max_ingest_lag)
        .map_err(|e| anyhow::anyhow!("ingest lag: {e}"))?;
    let retention = RetentionConfig::from_policy(
        cli.parse_retention_policy()?,
        &compactor,
        lag.catalog_window_ns,
    )
    .map_err(|e| anyhow::anyhow!("retention: {e}"))?;
    let flush_cadence = cli.resolve_flush_cadence()?;
    // `resolve_ingest_hold` below carries the logs pair.
    let flush_concurrency = cli.resolve_flush_concurrency().metrics_and_spans;

    let mut config = run::server_config(
        TENANTS,
        ServerOptions {
            mode: cli.mode,
            strict_flush_policy: cli.ingest_flush.strict_flush_policy,
            shard_count: cli.shards,
            cpu_gate_permits,
            limits: cli.parse_limits_file()?,
        },
    )?;
    config.default_ingest_mode = cli.process_ingest_mode();
    config.emit_declared_stat_aggregates = cli.emit_declared_stat_aggregates;
    config.query_budgets = cli.query_budgets(&performance)?;
    config.max_inflight_flushes = flush_concurrency.max_inflight_flushes;
    config.max_queued_flushes = flush_concurrency.max_queued_flushes;
    config.max_inflight_flushes_per_tenant = cli.ingest_flush.max_inflight_flushes_per_tenant;
    config.flush_object_backstop_multiple = cli.ingest_flush.flush_object_backstop_multiple;
    config.adaptive_flush_delay = cli.ingest_flush.adaptive_flush_delay;
    config.max_flush_delay = flush_cadence.max_flush_delay;
    config.max_flush_delay_idle = flush_cadence.max_flush_delay_idle;
    config.min_flush_bytes = flush_cadence.min_flush_bytes;
    config.idle_flush_byte_floor = cli.resolve_idle_flush_byte_floor()?;
    config.ingest_hold = cli.resolve_ingest_hold();
    config.fold = cli.fold_task_config();
    config.maintain = MaintenanceTaskConfig {
        enabled: cli.runs_maintenance(),
        interval: Duration::from_secs(cli.maintain_interval_secs),
        shard_count: cli.shards,
        compactor,
        retention,
        unit_concurrency: cli.maintain_unit_concurrency,
        stalled_after_intervals: cli.maintain_stalled_after_intervals,
        ..MaintenanceTaskConfig::default()
    };
    config.max_ingest_lag = max_ingest_lag;
    config.query_deadline = gc_runtime.query_deadline;
    config.store_probe_interval = cli.parse_store_probe_interval()?;
    config.admission_reconcile_interval = cli.parse_admission_reconcile_interval()?;
    config.query_concurrency_limit = cli.parse_query_concurrency_limit()?;
    config.max_s3_requests =
        cli.resolve_max_s3_requests_with(ravel_server::query::server_seal_margin())?;
    config.scrub_period = cli.parse_scrub_period()?;
    config.disable_cache = cli.cache.disable_cache;
    config.cache_max_bytes = performance.cache_max_bytes;
    config.catalog_cache_max_bytes = performance.catalog_cache_max_bytes;
    config.process_memory_budget_bytes = performance.memory_remainder_bytes;
    config.catalog_resolve_concurrency = Some(performance.catalog_resolve_concurrency);
    config.ingest_concurrency_limit = cli.parse_ingest_concurrency_limit()?;
    config.max_pending_strict_acks = ravel_server::config::check_max_pending_strict_acks(
        cli.ingest_flush.max_pending_strict_acks,
    )?;
    config.ingest_buffer_budget_limit = cli.parse_ingest_buffer_budget()?;
    config.idle_tenant_state_ttl = cli.parse_idle_tenant_state_ttl()?;
    config.shutdown_timeout = cli.parse_shutdown_timeout()?;

    let server = run::start_configured(
        config,
        store.foreground,
        store.background,
        store.metrics,
        store.cache,
    )
    .await?;
    ravel_server::memory_gate::start_sampler(&memory_gate, server.running.process_memory_budget())?;
    let ready = Ready {
        http: server.http_addr(),
        health: server.health_addr(),
        cores,
        workers: tokio::runtime::Handle::current().metrics().num_workers(),
        read_permits: cpu_gate_permits.read,
        write_permits: cpu_gate_permits.write,
        rss_at_start_bytes,
        memory_budget_bytes: performance.memory_budget_bytes,
        read_cache_bytes: performance.cache_max_bytes,
    };
    println!("{}", serde_json::to_string(&ready)?);

    let (closed_tx, closed) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin().lock().by_ref(), &mut std::io::sink());
        let _ = closed_tx.send(());
    });
    let _ = closed.await;
    server.shutdown().await
}

/// Sets this process's peak resident size to its current one, and returns it.
fn reset_peak_rss() -> anyhow::Result<u64> {
    std::fs::write("/proc/self/clear_refs", "5").context("reset the peak resident size")?;
    let status = std::fs::read_to_string("/proc/self/status")?;
    Ok(meminfo_kib(&status, "VmRSS").context("VmRSS")? * 1024)
}

/// A server process, killed when dropped.
pub struct ServerProcess {
    child: Child,
    stdin: Option<ChildStdin>,
    /// Held so that a later line of the server's has somewhere to go.
    _stdout: BufReader<ChildStdout>,
    pub ready: Ready,
}

impl ServerProcess {
    /// Starts `exe` as a server process on the [`SERVER_CPU_LIST`] cores and
    /// waits until it serves. The server's flags also read `RAVEL_*` variables,
    /// so the process does not inherit any.
    pub fn start(exe: &Path, read_permits: usize, fixture_dir: &Path) -> anyhow::Result<Self> {
        let mut command = Command::new("taskset");
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("RAVEL_") {
                command.env_remove(name);
            }
        }
        let mut child = command
            .args(["-c", SERVER_CPU_LIST])
            .arg(exe)
            .args(["server", "--read-permits", &read_permits.to_string()])
            .arg("--fixture-dir")
            .arg(fixture_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("start the server process through taskset")?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().context("the server's stdout")?;
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut stdout = BufReader::new(stdout);
            let ready = read_ready(&mut stdout);
            let _ = tx.send((ready, stdout));
        });
        let started = rx.recv_timeout(START_DEADLINE);
        let (ready, stdout) = match started {
            Ok((Ok(ready), stdout)) => (ready, stdout),
            other => {
                let _ = child.kill();
                let status = child.wait()?;
                match other {
                    Ok((Err(e), _)) => return Err(e.context(format!("server process: {status}"))),
                    _ => bail!("the server process did not serve within {START_DEADLINE:?}"),
                }
            }
        };
        let server = ServerProcess {
            child,
            stdin,
            _stdout: stdout,
            ready,
        };
        ensure!(
            server.ready.read_permits == read_permits && server.ready.cores == SERVER_CORES,
            "the server came up as {:?}",
            server.ready
        );
        Ok(server)
    }

    /// The server's process id: `taskset` replaces itself with the server.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Stops the server by closing its standard input. Fails when it does not
    /// exit cleanly.
    pub fn stop(mut self) -> anyhow::Result<()> {
        drop(self.stdin.take());
        let asked = Instant::now();
        while asked.elapsed() < STOP_DEADLINE {
            if let Some(status) = self.child.try_wait()? {
                ensure!(status.success(), "the server process ended with {status}");
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        bail!("the server process did not stop within {STOP_DEADLINE:?}")
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        // Both fail on a server that has already been waited for.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read_ready(stdout: &mut impl BufRead) -> anyhow::Result<Ready> {
    let mut line = String::new();
    loop {
        line.clear();
        ensure!(
            stdout.read_line(&mut line)? > 0,
            "the server process ended before it served"
        );
        if line.starts_with('{') {
            return Ok(serde_json::from_str(&line)?);
        }
    }
}

/// The cores this process may run on, from `/proc/self/status`.
pub fn allowed_cores() -> anyhow::Result<Vec<usize>> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let list = status
        .lines()
        .find_map(|l| l.strip_prefix("Cpus_allowed_list:"))
        .context("Cpus_allowed_list")?;
    parse_cpu_list(list.trim())
}

/// A kernel CPU list such as `0-3,8`.
fn parse_cpu_list(list: &str) -> anyhow::Result<Vec<usize>> {
    let mut cores = Vec::new();
    for range in list.split(',') {
        let (from, to) = range.split_once('-').unwrap_or((range, range));
        cores.extend(from.parse::<usize>()?..=to.parse::<usize>()?);
    }
    Ok(cores)
}

/// Limits this process, and every thread it starts later, to the allowed cores
/// the server does not use. Refuses a host that offers fewer than `min_cores`
/// or not both server cores. Returns the list. Call it before any other thread
/// is started.
pub fn leave_server_cores(min_cores: usize) -> anyhow::Result<String> {
    let allowed = allowed_cores()?;
    ensure!(
        allowed.len() >= min_cores,
        "{} cores, the trial needs {min_cores}",
        allowed.len()
    );
    let server = parse_cpu_list(SERVER_CPU_LIST)?;
    ensure!(
        server.iter().all(|c| allowed.contains(c)),
        "cores {SERVER_CPU_LIST} are not among the allowed {allowed:?}"
    );
    let rest: Vec<String> = allowed
        .iter()
        .filter(|c| !server.contains(c))
        .map(usize::to_string)
        .collect();
    ensure!(!rest.is_empty(), "no core is left for the load");
    let list = rest.join(",");
    let out = Command::new("taskset")
        .args(["-a", "-c", "-p", &list, &std::process::id().to_string()])
        .output()
        .context("run taskset")?;
    ensure!(
        out.status.success(),
        "taskset: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(list)
}

/// This program, which [`ServerProcess::start`] starts again as the server.
pub fn own_exe() -> anyhow::Result<PathBuf> {
    std::env::current_exe().context("own executable")
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_cpu_list_expands_its_ranges() {
        assert_eq!(parse_cpu_list("0-3,8").unwrap(), [0, 1, 2, 3, 8]);
        assert_eq!(parse_cpu_list(SERVER_CPU_LIST).unwrap().len(), SERVER_CORES);
        assert!(parse_cpu_list("").is_err());
    }
}
