//! The parent's side of a cell: the query clients, the open-loop writer, the
//! probes, the heartbeat scrapes and the `/proc` readings.

use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use ravel_cpu_gate::GateSite;
use ravel_server::otlp_http::{EFFECTIVE_INGEST_MODE_HEADER, INGEST_MODE_HEADER};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use super::fixture::{FixtureIndex, FixtureQuery};
use super::log_lines::line;
use super::logs_fixture::scanned_every_block;
use super::server::{ServerProcess, WRITE_TENANT};
use super::{Cell, TrialSignal, Writes};
use crate::distrib_crossover::stat_cpu_ms;
use crate::saturation::{self, HostStamp, PROBE_INTERVAL_MS, Probe, meminfo_kib};
use crate::saturation_run as run;

/// Data points in one write request, one to a series.
pub const POINTS_PER_WRITE: usize = 2_000;
/// Metrics those points are spread over.
const WRITE_METRICS: usize = 20;
/// Lines in one logs write request.
pub const LINES_PER_WRITE: usize = 1_000;
/// Most write requests in flight. A write due while the writer is at the cap
/// waits for a slot, and its latency counts the wait.
pub const MAX_WRITES_IN_FLIGHT: usize = 4_096;
/// Above the server's 10 s strict acknowledgement deadline, so a request it
/// answers late is still answered.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// A query not answered by then counts as failed.
const QUERY_TIMEOUT: Duration = Duration::from_secs(150);
const HEARTBEAT_PERIOD: Duration = Duration::from_secs(1);
/// Other work on the host above this many busy cores is reported, and waited
/// out before a cell.
pub const OTHER_WORK_CORES: f64 = 0.5;

/// What one probed endpoint did in a window.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct ProbeTally {
    pub sent: u64,
    /// Probes answered 200.
    pub answered: u64,
    /// The slowest probe, answered or not.
    pub max_ms: Option<f64>,
}

impl ProbeTally {
    pub fn of(probes: &[Probe], window: Duration) -> Self {
        let in_window = saturation::probes_in_window(probes, window);
        ProbeTally {
            sent: in_window.len() as u64,
            answered: in_window.iter().filter(|p| p.status == Some(200)).count() as u64,
            max_ms: in_window
                .iter()
                .map(|p| p.latency.as_secs_f64() * 1000.0)
                .reduce(f64::max),
        }
    }
}

/// What one repetition of one cell measured.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellRun {
    pub cell: Cell,
    pub window_s: f64,
    /// Latencies of the queries that completed in the window.
    pub queries: Vec<Duration>,
    /// Queries sent in the whole cell.
    pub queries_issued: u64,
    pub queries_failed: u64,
    /// Latencies, from the due time, of the acknowledged writes due in the
    /// window.
    pub acks: Vec<Duration>,
    pub writes_refused: u64,
    pub writes_failed: u64,
    pub health_healthz: ProbeTally,
    pub health_readyz: ProbeTally,
    pub main_healthz: ProbeTally,
    /// The largest scraped age, or the latency of a scrape that returned none
    /// when that is larger.
    pub heartbeat_age_max_s: Option<f64>,
    /// The server's resident size with the fixture loaded and nothing started.
    pub rss_at_start_mib: f64,
    pub rss_peak_mib: f64,
    pub server_cpu_s: f64,
    /// Jobs of the signal's decode site on the read gate, in the whole cell.
    pub decode_jobs: f64,
    /// The same site's jobs the gate ran inline.
    pub decode_inline: f64,
    /// Every read gate job, and the time jobs waited for a permit and ran.
    pub gate_jobs: f64,
    pub gate_wait_s: f64,
    pub gate_run_s: f64,
    pub load1_before: f64,
    pub load1_after: f64,
    /// Busy cores on the host just before the cell, with none of its processes
    /// running.
    pub other_cpu_cores_before: f64,
    /// Busy cores in the window that neither trial process used.
    pub other_cpu_cores: f64,
}

/// How a write ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOutcome {
    Acknowledged,
    /// HTTP 429.
    Refused(String),
    Failed(String),
}

/// One write of the open loop, timed from the loop's start.
#[derive(Debug, Clone)]
pub struct WriteRecord {
    pub due: Duration,
    pub sent: Duration,
    pub done: Duration,
    pub outcome: WriteOutcome,
}

impl WriteRecord {
    /// From the time the write was due, so a write that could not be sent on
    /// time because earlier ones were stuck carries that delay.
    pub fn latency(&self) -> Duration {
        self.done.saturating_sub(self.due)
    }
}

/// Sends write `i` at `start + i / rate` until `length` has passed, whatever
/// became of the writes before it, with at most `in_flight` of them
/// outstanding. Returns once every write has ended.
pub async fn open_loop<F, Fut>(
    start: Instant,
    rate: f64,
    length: Duration,
    in_flight: usize,
    send: F,
) -> anyhow::Result<Vec<WriteRecord>>
where
    F: Fn(u64) -> Fut,
    Fut: Future<Output = WriteOutcome> + Send + 'static,
{
    if !(rate > 0.0 && rate.is_finite()) {
        bail!("the write rate must be positive, got {rate}");
    }
    let slots = Arc::new(Semaphore::new(in_flight));
    let mut writes = Vec::new();
    for i in 0u64.. {
        let due = Duration::from_secs_f64(i as f64 / rate);
        if due >= length {
            break;
        }
        tokio::time::sleep_until((start + due).into()).await;
        let slots = Arc::clone(&slots);
        let request = send(i);
        writes.push(tokio::spawn(async move {
            let _slot = slots.acquire_owned().await;
            let sent = start.elapsed();
            let outcome = request.await;
            WriteRecord {
                due,
                sent,
                done: start.elapsed(),
                outcome,
            }
        }));
    }
    let mut records = Vec::with_capacity(writes.len());
    for write in writes {
        records.push(write.await.context("write task")?);
    }
    Ok(records)
}

fn attribute(key: &str, value: String) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value)),
        }),
        ..Default::default()
    }
}

/// An OTLP metrics request of `points` gauge points, each its own series, all
/// at `ts_ns`.
pub fn write_body(points: usize, ts_ns: i64, seq: u64) -> Vec<u8> {
    let metrics = (0..WRITE_METRICS)
        .map(|m| Metric {
            name: format!("read_permits_write_{m}"),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: (m..points)
                    .step_by(WRITE_METRICS)
                    .map(|p| NumberDataPoint {
                        attributes: vec![
                            attribute("pod", format!("pod-{}", p / WRITE_METRICS)),
                            attribute("zone", format!("zone-{}", p % 3)),
                        ],
                        time_unix_nano: u64::try_from(ts_ns).unwrap_or(0),
                        value: Some(number_data_point::Value::AsDouble(
                            (seq.wrapping_mul(31).wrapping_add(p as u64) % 10_007) as f64 * 0.25,
                        )),
                        ..Default::default()
                    })
                    .collect(),
            })),
            ..Default::default()
        })
        .collect();
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![attribute("service.name", "read-permits-trial".to_owned())],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// An OTLP logs request of `lines` lines at `ts_ns`, the lines of one service
/// and host under one resource. Requests of other `seq` carry other lines.
pub fn logs_write_body(lines: usize, ts_ns: i64, seq: u64) -> Vec<u8> {
    let time_unix_nano = u64::try_from(ts_ns).unwrap_or(0);
    let mut streams: BTreeMap<(&str, u64), Vec<LogRecord>> = BTreeMap::new();
    for i in 0..lines as u64 {
        let line = line(seq.wrapping_mul(lines as u64).wrapping_add(i));
        let (number, text) = line.severity;
        streams
            .entry((line.service, line.host))
            .or_default()
            .push(LogRecord {
                time_unix_nano,
                observed_time_unix_nano: time_unix_nano,
                severity_number: i32::from(number),
                severity_text: text.to_owned(),
                body: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(line.body)),
                }),
                ..Default::default()
            });
    }
    ExportLogsServiceRequest {
        resource_logs: streams
            .into_iter()
            .map(|((service, host), log_records)| ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![
                        attribute("service.name", service.to_owned()),
                        attribute("host.name", format!("node-{host}")),
                    ],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    log_records,
                    ..Default::default()
                }],
                ..Default::default()
            })
            .collect(),
    }
    .encode_to_vec()
}

/// Posts one OTLP request asking for `mode`, and holds the server to
/// having acknowledged it under that mode.
pub async fn post_write(
    client: reqwest::Client,
    url: String,
    mode: &'static str,
    body: Vec<u8>,
) -> WriteOutcome {
    let response = match client
        .post(url)
        .header("content-type", "application/x-protobuf")
        .header(INGEST_MODE_HEADER, mode)
        .bearer_auth(run::token(WRITE_TENANT))
        .timeout(WRITE_TIMEOUT)
        .body(body)
        .send()
        .await
    {
        Ok(response) => response,
        Err(e) => return WriteOutcome::Failed(e.to_string()),
    };
    let code = response.status();
    let acknowledged_as = response
        .headers()
        .get(EFFECTIVE_INGEST_MODE_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let text = match response.bytes().await {
        Ok(body) => String::from_utf8_lossy(&body).chars().take(300).collect(),
        Err(e) => e.to_string(),
    };
    if code == reqwest::StatusCode::TOO_MANY_REQUESTS {
        WriteOutcome::Refused(text)
    } else if !code.is_success() {
        WriteOutcome::Failed(format!("HTTP {code}: {text}"))
    } else if acknowledged_as.as_deref() != Some(mode) {
        WriteOutcome::Failed(format!("asked for {mode}, got {acknowledged_as:?}"))
    } else {
        WriteOutcome::Acknowledged
    }
}

struct QueryRecord {
    done: Duration,
    latency: Duration,
    result: Result<(), String>,
}

/// Runs the fixture's query once and holds the answer to its count and, for
/// logs, to [`scanned_every_block`].
pub async fn query(
    client: &reqwest::Client,
    http: SocketAddr,
    fixture: &FixtureIndex,
) -> Result<(), String> {
    let request = match &fixture.query {
        FixtureQuery::Promql { query, time_s } => client.get(format!(
            "http://{http}/api/v1/query?query={}&time={time_s}",
            run::encode_param(query),
        )),
        FixtureQuery::Sql {
            query,
            start_s,
            end_s,
        } => client
            .post(format!("http://{http}/api/v1/sql"))
            .json(&serde_json::json!({"query": query, "start": start_s, "end": end_s})),
    };
    let response = request
        .bearer_auth(run::token(super::server::QUERY_TENANT))
        .timeout(QUERY_TIMEOUT)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let code = response.status();
    let body = response.text().await.map_err(|e| e.to_string())?;
    let head = || body.chars().take(300).collect::<String>();
    if !code.is_success() {
        return Err(format!("HTTP {code}: {}", head()));
    }
    let doc: serde_json::Value = serde_json::from_str(&body).map_err(|e| e.to_string())?;
    let counted = match &fixture.query {
        FixtureQuery::Promql { .. } => doc["data"]["result"][0]["value"][1]
            .as_str()
            .and_then(|v| v.parse::<f64>().ok()),
        FixtureQuery::Sql { .. } => doc["data"]["rows"][0][0].as_f64(),
    };
    if counted != Some(fixture.expected_count as f64) {
        return Err(format!(
            "expected a count of {}, got {}",
            fixture.expected_count,
            head()
        ));
    }
    if matches!(fixture.query, FixtureQuery::Sql { .. }) {
        scanned_every_block(&doc["stats"], fixture.shape.decodes_per_query())?;
    }
    Ok(())
}

/// The jiffies every core of the host was busy, from a `/proc/stat` body.
fn busy_ms(stat: &str) -> Option<f64> {
    let fields: Vec<f64> = stat
        .lines()
        .find_map(|l| l.strip_prefix("cpu "))?
        .split_whitespace()
        .filter_map(|v| v.parse().ok())
        .collect();
    // user, nice, system, idle, iowait, irq, softirq, steal; guest time is
    // already in user and nice. USER_HZ is 100, as `stat_cpu_ms` takes it.
    let of = |i: usize| fields.get(i).copied();
    Some((of(0)? + of(1)? + of(2)? + of(5)? + of(6)? + of(7)?) * 10.0)
}

fn host_busy_ms() -> anyhow::Result<f64> {
    busy_ms(&std::fs::read_to_string("/proc/stat")?).context("/proc/stat")
}

fn cpu_ms(pid: &str) -> anyhow::Result<f64> {
    stat_cpu_ms(&std::fs::read_to_string(format!("/proc/{pid}/stat"))?)
        .with_context(|| format!("/proc/{pid}/stat"))
}

fn load1() -> anyhow::Result<f64> {
    Ok(HostStamp::detect().load.context("/proc/loadavg")?.0)
}

/// Busy cores over `span`, with this process's own use taken out.
fn other_cores(span: Duration) -> anyhow::Result<f64> {
    let (at, busy, own) = (Instant::now(), host_busy_ms()?, cpu_ms("self")?);
    std::thread::sleep(span);
    let spent = (host_busy_ms()? - busy) - (cpu_ms("self")? - own);
    Ok((spent / 1000.0 / at.elapsed().as_secs_f64()).max(0.0))
}

/// Waits until other work on the host uses at most [`OTHER_WORK_CORES`], for
/// up to `patience`. Returns the last reading. Call it with no server process
/// running.
pub fn await_quiet(patience: Duration) -> anyhow::Result<f64> {
    let start = Instant::now();
    loop {
        let cores = other_cores(Duration::from_secs(1))?;
        if cores <= OTHER_WORK_CORES || start.elapsed() >= patience {
            return Ok(cores);
        }
        eprintln!("other work uses {cores:.2} cores, waiting");
        std::thread::sleep(Duration::from_secs(5).min(patience));
    }
}

/// How one cell is loaded.
#[derive(Debug, Clone, Copy)]
pub struct CellLoad {
    pub warmup: Duration,
    pub window: Duration,
    /// Writes a second, for a cell with writes.
    pub write_rate: f64,
    /// How long to wait for a quiet host.
    pub patience: Duration,
}

/// Runs `cell` against `server`, which must have served nothing yet, and stops
/// it. `before` is the host's state read before it was started.
pub fn run_cell(
    cell: Cell,
    load: &CellLoad,
    server: ServerProcess,
    fixture: &Arc<FixtureIndex>,
    runtime: &tokio::runtime::Runtime,
    (load1_before, other_cpu_cores_before): (f64, f64),
) -> anyhow::Result<CellRun> {
    let (http, health) = (server.ready.http, server.ready.health);
    let pid = server.pid().to_string();
    let client = reqwest::Client::builder().build()?;
    let scrape = |client: &reqwest::Client| {
        runtime.block_on(run::scrape(client, http, run::HEARTBEAT_SCRAPE_TIMEOUT))
    };
    let before = scrape(&client)?;
    run::require_families(&before)?;

    let length = load.warmup + load.window;
    let start = Instant::now();
    let queriers: Vec<_> = (0..cell.clients)
        .map(|_| {
            let (client, fixture) = (client.clone(), Arc::clone(fixture));
            runtime.spawn(async move {
                let mut records = Vec::new();
                while start.elapsed() < length {
                    let sent = Instant::now();
                    let result = query(&client, http, &fixture).await;
                    records.push(QueryRecord {
                        done: start.elapsed(),
                        latency: sent.elapsed(),
                        result,
                    });
                }
                records
            })
        })
        .collect();
    let writer = (cell.writes != Writes::None).then(|| {
        let client = reqwest::Client::new();
        let signal = fixture.shape.signal();
        let (url, mode) = (
            format!("http://{http}/v1/{}", signal.name()),
            cell.writes.name(),
        );
        let rate = load.write_rate;
        runtime.spawn(async move {
            open_loop(start, rate, length, MAX_WRITES_IN_FLIGHT, |i| {
                let (client, url) = (client.clone(), url.clone());
                async move {
                    let now_ns = run::wall_now_ns();
                    let body = match signal {
                        TrialSignal::Metrics => write_body(POINTS_PER_WRITE, now_ns, i),
                        TrialSignal::Logs => logs_write_body(LINES_PER_WRITE, now_ns, i),
                    };
                    post_write(client, url, mode, body).await
                }
            })
            .await
        })
    });

    std::thread::sleep(load.warmup.saturating_sub(start.elapsed()));
    let stop = run::WindowStop::new();
    let prober = |addr: SocketAddr, path: &str| {
        run::spawn_prober(
            format!("http://{addr}{path}"),
            Duration::from_millis(PROBE_INTERVAL_MS),
            Arc::clone(&stop),
        )
    };
    let probers = [
        prober(health, "/healthz")?,
        prober(health, "/readyz")?,
        prober(http, "/healthz")?,
    ];
    let scraper = {
        let (stop, client) = (Arc::clone(&stop), reqwest::Client::new());
        runtime.spawn(async move {
            let mut worst: Option<f64> = None;
            let mut tick = tokio::time::interval(HEARTBEAT_PERIOD);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            while !stop.is_closed() {
                tick.tick().await;
                let sent = Instant::now();
                let age = run::scrape(&client, http, run::HEARTBEAT_SCRAPE_TIMEOUT)
                    .await
                    .ok()
                    .and_then(|body| saturation::single_value(&body, saturation::HEARTBEAT_FAMILY))
                    .unwrap_or_else(|| sent.elapsed().as_secs_f64());
                worst = Some(worst.map_or(age, |w| w.max(age)));
            }
            worst
        })
    };
    let opened = Instant::now();
    let (server_cpu, own_cpu, host_busy) = (cpu_ms(&pid)?, cpu_ms("self")?, host_busy_ms()?);
    std::thread::sleep(length.saturating_sub(start.elapsed()));
    let window = opened.elapsed();
    let server_cpu_s = (cpu_ms(&pid)? - server_cpu) / 1000.0;
    let own_cpu_s = (cpu_ms("self")? - own_cpu) / 1000.0;
    let host_busy_s = (host_busy_ms()? - host_busy) / 1000.0;
    stop.close(window);
    let from = opened.duration_since(start);

    let mut tallies = Vec::with_capacity(probers.len());
    for prober in probers {
        tallies.push(ProbeTally::of(&run::join_prober(prober)?, window));
    }
    let heartbeat_age_max_s = runtime.block_on(scraper)?;
    let mut failures = Vec::new();
    let (mut queries, mut queries_issued, mut queries_failed) = (Vec::new(), 0, 0);
    for querier in queriers {
        for record in runtime.block_on(querier)? {
            queries_issued += 1;
            match record.result {
                Ok(()) if record.done >= from && record.done <= length => {
                    queries.push(record.latency);
                }
                Ok(()) => {}
                Err(e) => {
                    queries_failed += 1;
                    failures.push(format!("query: {e}"));
                }
            }
        }
    }
    let (mut acks, mut writes_refused, mut writes_failed) = (Vec::new(), 0, 0);
    if let Some(writer) = writer {
        for record in runtime.block_on(writer)?? {
            match &record.outcome {
                WriteOutcome::Acknowledged if record.due >= from => acks.push(record.latency()),
                WriteOutcome::Acknowledged => {}
                WriteOutcome::Refused(e) => {
                    writes_refused += 1;
                    failures.push(format!("write refused: {e}"));
                }
                WriteOutcome::Failed(e) => {
                    writes_failed += 1;
                    failures.push(format!("write failed: {e}"));
                }
            }
        }
    }
    for failure in failures.iter().take(3) {
        eprintln!("{}: {failure}", cell.name());
    }

    let after = scrape(&client)?;
    let delta = |family, labels: &[&str]| {
        saturation::family_delta(&before, &after, family, labels).map_err(anyhow::Error::msg)
    };
    let read = "gate=\"read\"";
    let site = format!("site=\"{}\"", fixture.shape.signal().decode_site().name());
    let site = site.as_str();
    let permits = saturation::family_sum(&after, "ravel_cpu_gate_permits", &[read]);
    if permits != cell.arm.read_permits() as f64 {
        bail!("{}: the read gate has {permits} permits", cell.name());
    }
    let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
    let peak_kib = meminfo_kib(&status, "VmHWM").context("VmHWM of the server")?;
    let run = CellRun {
        cell,
        window_s: window.as_secs_f64(),
        queries,
        queries_issued,
        queries_failed,
        acks,
        writes_refused,
        writes_failed,
        health_healthz: tallies[0],
        health_readyz: tallies[1],
        main_healthz: tallies[2],
        heartbeat_age_max_s,
        rss_at_start_mib: server.ready.rss_at_start_bytes as f64 / (1024.0 * 1024.0),
        rss_peak_mib: peak_kib as f64 / 1024.0,
        server_cpu_s,
        decode_jobs: delta("ravel_cpu_gate_jobs_total", &[read, site])?,
        decode_inline: delta("ravel_cpu_gate_inline_total", &[read, site])?,
        gate_jobs: delta("ravel_cpu_gate_jobs_total", &[read])?,
        gate_wait_s: delta("ravel_cpu_gate_wait_seconds_sum", &[read])?,
        gate_run_s: delta("ravel_cpu_gate_run_seconds_sum", &[read])?,
        load1_before,
        load1_after: load1()?,
        other_cpu_cores_before,
        other_cpu_cores: ((host_busy_s - server_cpu_s - own_cpu_s) / window.as_secs_f64()).max(0.0),
    };
    server.stop()?;
    Ok(run)
}

/// The host's 1 minute load average and the cores other work keeps busy, once
/// it is quiet or `patience` has passed.
pub fn host_before(patience: Duration) -> anyhow::Result<(f64, f64)> {
    let other = await_quiet(patience)?;
    Ok((load1()?, other))
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::State;
    use axum::routing::post;
    use tokio::sync::RwLock;

    /// A server whose handler waits while `stall` is held for writing.
    async fn stalling_server(stall: Arc<RwLock<()>>) -> SocketAddr {
        async fn acknowledge(
            State(stall): State<Arc<RwLock<()>>>,
        ) -> [(&'static str, &'static str); 1] {
            let _running = stall.read().await;
            [(EFFECTIVE_INGEST_MODE_HEADER, "strict")]
        }
        let app = Router::new()
            .route("/v1/metrics", post(acknowledge))
            .with_state(stall);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        addr
    }

    /// The server stalls until every write is due. With one slot in flight the
    /// writes after the first are sent once it answers again, so only the due
    /// time shows that they were late.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn write_latency_counts_from_the_due_time() {
        const LENGTH: Duration = Duration::from_millis(500);
        let stall = Arc::new(RwLock::new(()));
        let addr = stalling_server(Arc::clone(&stall)).await;
        let client = reqwest::Client::new();
        let held = stall.write().await;
        let start = Instant::now();
        let writer = tokio::spawn(open_loop(start, 100.0, LENGTH, 1, move |i| {
            post_write(
                client.clone(),
                format!("http://{addr}/v1/metrics"),
                "strict",
                write_body(20, 1, i),
            )
        }));
        tokio::time::sleep_until((start + LENGTH).into()).await;
        drop(held);

        let records = writer.await.unwrap().unwrap();
        assert_eq!(records.len(), 50);
        for r in &records {
            assert_eq!(r.outcome, WriteOutcome::Acknowledged);
            assert!(
                r.latency() >= LENGTH - r.due,
                "due at {:?}, latency {:?}, the stall ended after {LENGTH:?}",
                r.due,
                r.latency()
            );
        }
        let sent_late = records.iter().filter(|r| r.sent >= LENGTH).count();
        assert_eq!(sent_late, 49, "every write but the one in flight waited");
    }

    #[test]
    fn busy_time_leaves_out_idle_and_iowait() {
        let stat = "cpu  10 20 30 1000 500 1 2 3 40 50\ncpu0 1 1 1 1 1 1 1 1 1 1\n";
        assert_eq!(busy_ms(stat), Some(660.0));
        assert_eq!(busy_ms("intr 1"), None);
    }

    #[test]
    fn a_logs_write_holds_its_lines_once_by_resource() {
        let bodies = |seq| {
            let body = logs_write_body(200, 7, seq);
            let request = ExportLogsServiceRequest::decode(body.as_slice()).unwrap();
            let mut resources = std::collections::HashSet::new();
            let mut bodies = std::collections::HashSet::new();
            for of_resource in &request.resource_logs {
                assert!(resources.insert(format!("{:?}", of_resource.resource)));
                for record in &of_resource.scope_logs[0].log_records {
                    assert_eq!(record.time_unix_nano, 7);
                    assert!(bodies.insert(format!("{:?}", record.body)));
                }
            }
            bodies
        };
        let (first, second) = (bodies(1), bodies(2));
        assert_eq!((first.len(), second.len()), (200, 200));
        assert!(first.is_disjoint(&second));
    }

    #[test]
    fn a_write_body_holds_one_point_to_a_series() {
        let body = write_body(200, 7, 1);
        let request = ExportMetricsServiceRequest::decode(body.as_slice()).unwrap();
        let metrics = &request.resource_metrics[0].scope_metrics[0].metrics;
        let mut series = std::collections::HashSet::new();
        for m in metrics {
            let Some(metric::Data::Gauge(gauge)) = &m.data else {
                panic!("a gauge");
            };
            for p in &gauge.data_points {
                assert!(series.insert((m.name.clone(), format!("{:?}", p.attributes))));
            }
        }
        assert_eq!(series.len(), 200);
    }
}
