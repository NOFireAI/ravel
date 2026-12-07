//! Shared fixture, harness, report and checks for the in-process logs ingest
//! CPU bench (issue #4956). `benches/logs_ingest_cpu.rs` runs it at full size;
//! `tests/logs_ingest_cpu.rs` runs it small and pins the checks.
//!
//! A run drives `POST /v1/logs` through `ravel_server::otlp_http::router`
//! with OTLP protobuf bodies built before any timer starts, waits until every
//! line is committed to a `MemoryStore`, and reads the commit records and
//! data objects back to count what was stored. Process CPU (user + system)
//! covers the send-to-durable window only. Stage figures come from three
//! kinds of source, named per stage in the report: the ingest crate's own
//! stage clock (`stage-timing` builds), its always-on flush-phase
//! histograms, and a replay of a public call on one thread under the thread
//! CPU clock, run after the timed window.

use std::collections::HashSet;
use std::io::{Read as _, Write as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context as _, anyhow, bail};
use axum::body::Body;
use axum::http::{HeaderMap, Request};
use bytes::Bytes;
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message as _;
use ravel_catalog::{DeclaredColumnType, DeclaredTypedColumn, TenantConfig, TenantLifecycleState};
use ravel_ingest::{
    AdmissionController, AdmissionLimits, CountLimit, FlushPhase, IngestByteBudget,
    IngestByteBudgetLimit, IngestConfig, IngestRouter, LogIngestRouter, PendingAckBudget,
    RateLimit, SpanIngestRouter, SystemClock,
};
use ravel_logseg::{LogStreamId, RlogConfig, RlogReader};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_otlp::{IngestLimits, LogIngestLimits, SpanIngestLimits};
use ravel_query::http::{AuthError, TenantResolver};
use ravel_server::config::CpuGatePermits;
use ravel_server::cpu_gates::CpuGates;
use ravel_server::ingest_byte_metrics::IngestByteMetrics;
use ravel_server::ingest_concurrency::{IngestConcurrencyController, IngestConcurrencyLimit};
use ravel_server::ipcrypt::IpcryptPolicy;
use ravel_server::normalize_reject_metrics::NormalizeRejectMetrics;
use ravel_server::otlp_http::{GatewayState, INGEST_MODE_HEADER};
use ravel_types::{Signal, TenantId};
use serde_json::{Value, json};
use tower::ServiceExt as _;

pub const TENANT: &str = "bench-tenant";

/// Attributes per line, counting resource, scope and record attributes.
pub const RESOURCE_STRING_ATTRS: usize = 26;
pub const RESOURCE_ATTRS: usize = RESOURCE_STRING_ATTRS + 1;
pub const SCOPE_ATTRS: usize = 3;
pub const RECORD_STRING_ATTRS: usize = 6;
pub const RECORD_INT_ATTRS: usize = 2;
pub const RECORD_ATTRS: usize = RECORD_STRING_ATTRS + RECORD_INT_ATTRS;
pub const ATTRS_PER_LINE: usize = RESOURCE_ATTRS + SCOPE_ATTRS + RECORD_ATTRS;

/// The declared columns `--declare-typed-columns` adds: one record integer
/// attribute and the one resource boolean attribute.
pub const DECLARED_I64_KEY: &str = "http.status_code";
pub const DECLARED_BOOL_KEY: &str = "k8s.pod.ready";

pub const BODY_MIN_BYTES: usize = 150;
pub const BODY_MAX_BYTES: usize = 250;
pub const VOCABULARY_WORDS: usize = 3_000;
const WORD_MAX_BYTES: usize = 10;

const SEVERITIES: [(&str, i32); 5] = [
    ("DEBUG", 5),
    ("INFO", 9),
    ("WARN", 13),
    ("ERROR", 17),
    ("FATAL", 21),
];
const STATUS_CODES: [i64; 9] = [200, 200, 200, 201, 204, 301, 400, 404, 500];
/// Distinct values each record string attribute takes within one stream.
const RECORD_VALUE_VARIANTS: u64 = 3;

/// The rows-per-object band the default flush settings are expected to land
/// in. The 8 MiB size target over about 1.7 KB of estimated object bytes per
/// row (the record's stream attribute blob counted per record, plus body and
/// attributes) gives about 4,900 rows per size-triggered object.
pub const DEFAULT_ROWS_PER_OBJECT_BAND: (f64, f64) = (2_000.0, 10_000.0);

/// The pre-stated expectation for total process CPU per line, in µs.
pub const EXPECTED_CPU_US_PER_LINE: (f64, f64) = (20.0, 45.0);

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct FixtureConfig {
    pub seed: u64,
    pub requests: usize,
    pub records_per_request: usize,
    pub streams: usize,
    /// Streams each request carries, one `ResourceLogs` each.
    pub streams_per_request: usize,
    pub shards: u32,
    pub gzip: bool,
    /// Event time of the first line. Every later line is later.
    pub base_ts_ns: i64,
    /// Event-time span the whole fixture covers.
    pub ts_span_ns: i64,
    /// Test hook: accept only stream identities that route to this shard.
    pub only_shard: Option<u32>,
    /// Test hook: every request carries stream slot 0's identity only.
    pub one_stream: bool,
}

impl FixtureConfig {
    /// The issue's workload: 2,000 records per request, 5,000 streams over 4
    /// shards, 50 streams per request.
    pub fn issue_shape(seed: u64, lines: usize, base_ts_ns: i64) -> Self {
        FixtureConfig {
            seed,
            requests: lines.div_ceil(2_000),
            records_per_request: 2_000,
            streams: 5_000,
            streams_per_request: 50,
            shards: 4,
            gzip: false,
            base_ts_ns,
            ts_span_ns: 20 * 60 * 1_000_000_000,
            only_shard: None,
            one_stream: false,
        }
    }

    pub fn lines(&self) -> usize {
        self.requests * self.records_per_request
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.requests == 0 || self.streams == 0 || self.shards == 0 {
            bail!("requests, streams and shards must be non-zero");
        }
        if self.streams_per_request == 0
            || self.streams_per_request > self.streams
            || !self
                .records_per_request
                .is_multiple_of(self.streams_per_request)
        {
            bail!(
                "records_per_request ({}) must split evenly over streams_per_request ({}), \
                 which must be between 1 and streams ({})",
                self.records_per_request,
                self.streams_per_request,
                self.streams
            );
        }
        if self.only_shard.is_none() && !self.streams.is_multiple_of(self.shards as usize) {
            bail!(
                "streams ({}) must split evenly over shards ({})",
                self.streams,
                self.shards
            );
        }
        Ok(())
    }
}

/// Counts fixture builds, so a run can prove none happened inside its timer.
#[derive(Clone, Default)]
pub struct FixtureBuilds(Arc<AtomicU64>);

impl FixtureBuilds {
    pub fn count(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

pub struct Fixture {
    pub config: FixtureConfig,
    /// Request bodies as sent: protobuf, gzip-compressed when configured.
    pub bodies: Vec<Bytes>,
    /// Lines in each request.
    pub lines: Vec<usize>,
}

/// splitmix64, so every request's bytes depend only on the seed and its index.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64, stream: u64) -> Self {
        Rng(mix(seed ^ mix(stream)))
    }

    fn next(&mut self) -> u64 {
        self.0 = mix(self.0);
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn kv(key: &str, value: any_value::Value) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue { value: Some(value) }),
        ..Default::default()
    }
}

fn str_kv(key: &str, value: String) -> KeyValue {
    kv(key, any_value::Value::StringValue(value))
}

fn int_kv(key: &str, value: i64) -> KeyValue {
    kv(key, any_value::Value::IntValue(value))
}

fn bool_kv(key: &str, value: bool) -> KeyValue {
    kv(key, any_value::Value::BoolValue(value))
}

fn vocabulary(seed: u64) -> Vec<String> {
    const SYLLABLES: [&str; 24] = [
        "ka", "lo", "mi", "ne", "su", "ta", "ri", "po", "de", "ga", "vu", "xe", "bo", "chi", "fa",
        "ju", "ho", "qui", "ze", "wy", "na", "te", "so", "le",
    ];
    let mut rng = Rng::new(seed, u64::MAX);
    let mut seen = HashSet::with_capacity(VOCABULARY_WORDS);
    let mut words = Vec::with_capacity(VOCABULARY_WORDS);
    while words.len() < VOCABULARY_WORDS {
        let n = 1 + rng.below(4) as usize;
        let mut w = String::new();
        for _ in 0..n {
            w.push_str(SYLLABLES[rng.below(SYLLABLES.len() as u64) as usize]);
        }
        w.truncate(WORD_MAX_BYTES);
        if w.len() >= 2 && seen.insert(w.clone()) {
            words.push(w);
        }
    }
    words
}

fn body_text(rng: &mut Rng, vocab: &[String]) -> String {
    // A word is at most WORD_MAX_BYTES, so stopping before the target leaves
    // at least `target - WORD_MAX_BYTES - 1` bytes, never under the minimum.
    let lo = (BODY_MIN_BYTES + WORD_MAX_BYTES + 1) as u64;
    let target = (lo + rng.below(BODY_MAX_BYTES as u64 - lo + 1)) as usize;
    let mut out = String::with_capacity(target);
    loop {
        let w = &vocab[rng.below(vocab.len() as u64) as usize];
        let sep = usize::from(!out.is_empty());
        if out.len() + sep + w.len() > target {
            break;
        }
        if sep == 1 {
            out.push(' ');
        }
        out.push_str(w);
    }
    out
}

/// One stream's resource and scope, the stream identity.
#[derive(Clone)]
struct StreamShape {
    resource: Vec<KeyValue>,
    scope: InstrumentationScope,
    /// RECORD_STRING_ATTRS keys, each with its RECORD_VALUE_VARIANTS values.
    record_values: Vec<Vec<String>>,
}

const RECORD_STRING_KEYS: [&str; RECORD_STRING_ATTRS] = [
    "http.method",
    "http.route",
    "net.peer.name",
    "user_agent.original",
    "event.domain",
    "log.logger",
];

fn stream_shape(seed: u64, slot: usize, salt: u64) -> StreamShape {
    let mut rng = Rng::new(seed, (slot as u64) << 16 | salt);
    const RESOURCE_KEYS: [&str; RESOURCE_STRING_ATTRS] = [
        "service.name",
        "service.namespace",
        "service.version",
        "service.instance.id",
        "deployment.environment",
        "cloud.provider",
        "cloud.region",
        "cloud.availability_zone",
        "cloud.account.id",
        "host.name",
        "host.arch",
        "host.id",
        "os.type",
        "os.version",
        "k8s.cluster.name",
        "k8s.namespace.name",
        "k8s.node.name",
        "k8s.pod.name",
        "k8s.pod.uid",
        "k8s.deployment.name",
        "k8s.replicaset.name",
        "k8s.container.name",
        "container.id",
        "container.image.name",
        "container.image.tag",
        "telemetry.sdk.language",
    ];
    let svc = slot % 97;
    let mut resource = Vec::with_capacity(RESOURCE_ATTRS);
    for (i, key) in RESOURCE_KEYS.iter().enumerate() {
        let value = match *key {
            "service.name" => format!("svc-{svc}"),
            "service.instance.id" => format!("inst-{slot}-{salt}"),
            "k8s.pod.name" => format!("svc-{svc}-{:08x}-{slot}", rng.next() as u32),
            "k8s.pod.uid" => format!("{:016x}{:016x}", rng.next(), rng.next()),
            "container.id" => format!("{:016x}{:016x}", rng.next(), rng.next()),
            "host.name" => format!("node-{}", slot % 211),
            "k8s.node.name" => format!("node-{}", slot % 211),
            "k8s.namespace.name" => format!("ns-{}", slot % 13),
            _ => format!("{key}-{}", rng.below(8 + i as u64)),
        };
        resource.push(str_kv(key, value));
    }
    resource.push(bool_kv(DECLARED_BOOL_KEY, rng.below(10) != 0));
    let scope = InstrumentationScope {
        name: format!("io.bench.logger.{}", slot % 17),
        version: "1.4.2".to_string(),
        attributes: vec![
            str_kv("scope.lib", format!("lib-{}", slot % 5)),
            str_kv("scope.component", format!("component-{}", slot % 11)),
            str_kv("scope.owner", format!("team-{}", slot % 7)),
        ],
        dropped_attributes_count: 0,
    };
    let record_values = RECORD_STRING_KEYS
        .iter()
        .map(|key| {
            (0..RECORD_VALUE_VARIANTS)
                .map(|_| format!("{key}-{:x}", rng.below(1 << 20)))
                .collect()
        })
        .collect();
    StreamShape {
        resource,
        scope,
        record_values,
    }
}

fn resource_logs(shape: &StreamShape, records: Vec<LogRecord>) -> ResourceLogs {
    ResourceLogs {
        resource: Some(Resource {
            attributes: shape.resource.clone(),
            ..Default::default()
        }),
        scope_logs: vec![ScopeLogs {
            scope: Some(shape.scope.clone()),
            log_records: records,
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn probe_record(ts_ns: i64) -> LogRecord {
    LogRecord {
        time_unix_nano: ts_ns as u64,
        severity_text: "INFO".to_string(),
        severity_number: 9,
        body: Some(AnyValue {
            value: Some(any_value::Value::StringValue("probe".to_string())),
        }),
        ..Default::default()
    }
}

/// The stream identity normalization gives this shape, so routing in the
/// fixture uses exactly the server's stream id and shard function.
fn stream_identity(shape: &StreamShape, ts_ns: i64) -> anyhow::Result<LogStreamId> {
    let rules = IpcryptPolicy::disabled()
        .rules_for(&TenantId::new(TENANT))
        .map_err(|e| anyhow!("ipcrypt rules: {e:?}"))?;
    let req = ExportLogsServiceRequest {
        resource_logs: vec![resource_logs(shape, vec![probe_record(ts_ns)])],
    };
    let out = ravel_otlp::normalize_logs(req, &LogIngestLimits::default(), &rules, ts_ns);
    match out.records.as_slice() {
        [one] => Ok(one.stream_id),
        _ => bail!("probe normalized to {} records", out.records.len()),
    }
}

impl Fixture {
    pub fn build(config: &FixtureConfig, builds: &FixtureBuilds) -> anyhow::Result<Fixture> {
        config.validate()?;
        builds.0.fetch_add(1, Ordering::SeqCst);
        let per_shard = config.streams.div_ceil(config.shards as usize);
        let mut filled = vec![0usize; config.shards as usize];
        let mut shapes = Vec::with_capacity(config.streams);
        for slot in 0..config.streams {
            let mut salt = 0u64;
            loop {
                if salt > 10_000 {
                    bail!("no stream identity for slot {slot} fits a shard with room");
                }
                let shape = stream_shape(config.seed, slot, salt);
                let id = stream_identity(&shape, config.base_ts_ns)?;
                let shard = ravel_types::shard_for_log(&id, config.shards);
                let fits = match config.only_shard {
                    Some(only) => shard == only,
                    None => filled[shard as usize] < per_shard,
                };
                if fits {
                    filled[shard as usize] += 1;
                    shapes.push(shape);
                    break;
                }
                salt += 1;
            }
        }
        let vocab = vocabulary(config.seed);
        let threads = std::thread::available_parallelism()
            .map_or(1, |n| n.get())
            .min(config.requests);
        let chunk = config.requests.div_ceil(threads);
        let mut bodies: Vec<Bytes> = Vec::with_capacity(config.requests);
        let built: Vec<anyhow::Result<Vec<Bytes>>> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    let shapes = &shapes;
                    let vocab = &vocab;
                    s.spawn(move || {
                        let start = t * chunk;
                        let end = ((t + 1) * chunk).min(config.requests);
                        (start..end)
                            .map(|i| request_body(config, i, shapes, vocab))
                            .collect::<anyhow::Result<Vec<Bytes>>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(anyhow!("fixture thread panicked")))
                })
                .collect()
        });
        for part in built {
            bodies.extend(part?);
        }
        Ok(Fixture {
            config: config.clone(),
            lines: vec![config.records_per_request; config.requests],
            bodies,
        })
    }

    pub fn lines_total(&self) -> u64 {
        self.lines.iter().map(|n| *n as u64).sum()
    }

    /// The request as the server would see it after content decoding.
    pub fn decode_request(&self, i: usize) -> anyhow::Result<ExportLogsServiceRequest> {
        let raw = inflate_if(self.config.gzip, &self.bodies[i])?;
        Ok(ExportLogsServiceRequest::decode(&raw[..])?)
    }

    /// Request `i` with its last line removed, encoded as sent. Test hook for
    /// a pipeline that loses one line.
    pub fn body_without_last_line(&self, i: usize) -> anyhow::Result<Bytes> {
        let mut req = self.decode_request(i)?;
        let records = req
            .resource_logs
            .last_mut()
            .and_then(|rl| rl.scope_logs.last_mut())
            .map(|sl| &mut sl.log_records)
            .ok_or_else(|| anyhow!("request {i} has no records"))?;
        records.pop();
        encode_body(self.config.gzip, &req)
    }
}

fn request_slots(config: &FixtureConfig, i: usize) -> Vec<usize> {
    (0..config.streams_per_request)
        .map(|t| (i * config.streams_per_request + t) % config.streams)
        .collect()
}

fn inflate_if(gzip: bool, body: &Bytes) -> anyhow::Result<Bytes> {
    if !gzip {
        return Ok(body.clone());
    }
    let mut out = Vec::with_capacity(body.len() * 4);
    GzDecoder::new(&body[..]).read_to_end(&mut out)?;
    Ok(Bytes::from(out))
}

fn encode_body(gzip: bool, req: &ExportLogsServiceRequest) -> anyhow::Result<Bytes> {
    let raw = req.encode_to_vec();
    if !gzip {
        return Ok(Bytes::from(raw));
    }
    let mut enc = GzEncoder::new(Vec::with_capacity(raw.len() / 4), Compression::default());
    enc.write_all(&raw)?;
    Ok(Bytes::from(enc.finish()?))
}

fn request_body(
    config: &FixtureConfig,
    i: usize,
    shapes: &[StreamShape],
    vocab: &[String],
) -> anyhow::Result<Bytes> {
    let per_stream = config.records_per_request / config.streams_per_request;
    let lines_total = config.lines().max(1) as i64;
    let step_ns = (config.ts_span_ns / lines_total).max(1);
    let mut rng = Rng::new(config.seed, 1 << 40 | i as u64);
    let mut resource_logs_out = Vec::with_capacity(config.streams_per_request);
    for (t, slot) in request_slots(config, i).into_iter().enumerate() {
        let shape = &shapes[if config.one_stream { 0 } else { slot }];
        let mut records = Vec::with_capacity(per_stream);
        for k in 0..per_stream {
            let line = (i * config.records_per_request + t * per_stream + k) as i64;
            let ts = config.base_ts_ns + line * step_ns;
            let (sev_text, sev_num) = SEVERITIES[match rng.below(100) {
                0..=9 => 0,
                10..=79 => 1,
                80..=91 => 2,
                92..=98 => 3,
                _ => 4,
            }];
            let mut attributes = Vec::with_capacity(RECORD_ATTRS);
            for (key, values) in RECORD_STRING_KEYS.iter().zip(&shape.record_values) {
                let v = &values[rng.below(RECORD_VALUE_VARIANTS) as usize];
                attributes.push(str_kv(key, v.clone()));
            }
            attributes.push(int_kv(
                DECLARED_I64_KEY,
                STATUS_CODES[rng.below(STATUS_CODES.len() as u64) as usize],
            ));
            attributes.push(int_kv("duration_ms", rng.below(5_000) as i64));
            records.push(LogRecord {
                time_unix_nano: ts as u64,
                observed_time_unix_nano: ts as u64,
                severity_number: sev_num,
                severity_text: sev_text.to_string(),
                body: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(body_text(&mut rng, vocab))),
                }),
                attributes,
                ..Default::default()
            });
        }
        resource_logs_out.push(resource_logs(shape, records));
    }
    encode_body(
        config.gzip,
        &ExportLogsServiceRequest {
            resource_logs: resource_logs_out,
        },
    )
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// No ingest-mode header: the server default, a durable ack per request.
    Strict,
    /// `buffered` ingest-mode header; the run flushes everything at the end.
    Buffered,
}

impl Mode {
    pub fn name(self) -> &'static str {
        match self {
            Mode::Strict => "strict",
            Mode::Buffered => "buffered",
        }
    }
}

/// Test-only fault hooks. All off in the bench.
#[derive(Clone, Copy, Debug, Default)]
pub struct TestHooks {
    /// Send request 0 with its last line removed.
    pub drop_one_line: bool,
    /// Delete one commit record before the readback.
    pub lose_one_commit: bool,
    /// Build a fixture inside the timed window.
    pub build_fixture_in_timer: bool,
}

#[derive(Clone, Debug)]
pub struct RunConfig {
    pub clients: usize,
    pub mode: Mode,
    pub declare_typed_columns: bool,
    /// Overrides `IngestConfig::max_flush_delay`; every other flush setting
    /// is the server default.
    pub max_flush_delay: Option<Duration>,
    pub rows_per_object_band: (f64, f64),
    /// Requests the single-thread replay decodes, projects and normalizes.
    pub replay_requests: usize,
    pub hooks: TestHooks,
}

impl Default for RunConfig {
    fn default() -> Self {
        RunConfig {
            clients: 32,
            mode: Mode::Strict,
            declare_typed_columns: false,
            max_flush_delay: None,
            rows_per_object_band: DEFAULT_ROWS_PER_OBJECT_BAND,
            replay_requests: 200,
            hooks: TestHooks::default(),
        }
    }
}

struct FixedTenant;

impl TenantResolver for FixedTenant {
    fn resolve(&self, _headers: &HeaderMap) -> Result<TenantId, AuthError> {
        Ok(TenantId::new(TENANT))
    }
}

pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

fn process_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

fn thread_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

pub fn loadavg() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "unavailable".to_string())
}

fn unlimited_admission() -> Arc<AdmissionController> {
    Arc::new(AdmissionController::new(
        Arc::new(SystemClock),
        AdmissionLimits {
            max_active_series: CountLimit::Unlimited,
            max_active_streams: CountLimit::Unlimited,
            ingest_byte_rate: RateLimit::Unlimited,
            series_creation_rate: RateLimit::Unlimited,
        },
    ))
}

fn ingest_config(cfg: &RunConfig) -> anyhow::Result<IngestConfig> {
    let mut config = IngestConfig::default();
    if let Some(delay) = cfg.max_flush_delay {
        config.max_flush_delay = delay;
    }
    config
        .validate()
        .map_err(|e| anyhow!("ingest config: {e:?}"))?;
    Ok(config)
}

/// Gateway state built as `ravel_server::start` builds it for logs: default
/// ingest config, the host's write gate, no admission or budget limit.
fn gateway_state(
    store: Arc<dyn ObjectStoreBackend>,
    config: IngestConfig,
) -> (Arc<GatewayState>, Arc<LogIngestRouter>) {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let gate = CpuGates::new(CpuGatePermits::derive(cores)).write;
    let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
    let metrics_router = IngestRouter::new(
        IngestConfig::default(),
        store.clone(),
        Signal::Metrics,
        Arc::new(SystemClock),
        Arc::new(PendingAckBudget::new(0)),
    )
    .with_budget(budget.clone())
    .with_write_gate(gate.clone());
    let log_router = Arc::new(
        LogIngestRouter::new(
            config,
            store.clone(),
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        )
        .with_budget(budget.clone())
        .with_write_gate(gate.clone()),
    );
    let span_router = SpanIngestRouter::new(
        IngestConfig::default(),
        store.clone(),
        Arc::new(SystemClock),
        Arc::new(PendingAckBudget::new(0)),
    )
    .with_budget(budget.clone())
    .with_write_gate(gate.clone());
    let admission = unlimited_admission();
    let normalize_metrics = Arc::new(NormalizeRejectMetrics::new());
    let state = Arc::new(GatewayState {
        tenant_resolver: Arc::new(FixedTenant),
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        ingest: ravel_server::ingest::IngestState {
            router: Arc::new(metrics_router),
            limits: IngestLimits::default(),
            ack_deadline: Duration::from_secs(30),
            admission: admission.clone(),
            recovery: None,
            provisioning: None,
            metadata_sink: None,
            normalize_metrics: normalize_metrics.clone(),
            budget: budget.clone(),
            ipcrypt: IpcryptPolicy::disabled(),
        },
        logs_ingest: ravel_server::logs_ingest::LogIngestState {
            router: log_router.clone(),
            limits: LogIngestLimits::default(),
            ack_deadline: Duration::from_secs(30),
            admission: admission.clone(),
            store: store.clone(),
            recovery: None,
            provisioning: None,
            normalize_metrics: normalize_metrics.clone(),
            budget: budget.clone(),
            ipcrypt: IpcryptPolicy::disabled(),
        },
        traces_ingest: ravel_server::traces_ingest::SpanIngestState {
            router: Arc::new(span_router),
            limits: SpanIngestLimits::default(),
            ack_deadline: Duration::from_secs(30),
            admission: admission.clone(),
            store: store.clone(),
            recovery: None,
            provisioning: None,
            normalize_metrics,
            budget: budget.clone(),
            ipcrypt: IpcryptPolicy::disabled(),
        },
        admission,
        budget,
        ingest_concurrency: IngestConcurrencyController::shared(IngestConcurrencyLimit::Unlimited),
        ingest_byte_metrics: Arc::new(IngestByteMetrics::new()),
        write_gate: Some(gate),
    });
    (state, log_router)
}

async fn declare_typed_columns(store: &dyn ObjectStoreBackend) -> anyhow::Result<()> {
    let config = TenantConfig {
        typed_attr_columns: Some(vec![
            DeclaredTypedColumn {
                key: DECLARED_I64_KEY.to_string(),
                ty: DeclaredColumnType::I64,
            },
            DeclaredTypedColumn {
                key: DECLARED_BOOL_KEY.to_string(),
                ty: DeclaredColumnType::Bool,
            },
        ]),
        ..TenantConfig::new(TenantLifecycleState::Active)
    };
    ravel_catalog::set_tenant_config(store, &TenantId::new(TENANT).hash(), &config, now_ns())
        .await
        .map_err(|e| anyhow!("set tenant config: {e:?}"))?;
    Ok(())
}

/// Where a stage figure comes from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Source {
    /// `LogIngestRouter::stage_timings`, wall time summed over every sample.
    StageClock,
    /// `LogIngestMetricsSnapshot::latency`, wall time summed over flushes.
    FlushPhase,
    /// This harness timing a public call on one thread, thread CPU clock.
    Replay,
    NotAvailable(&'static str),
}

impl Source {
    fn name(&self) -> &'static str {
        match self {
            Source::StageClock => "existing stage clock (stage-timing)",
            Source::FlushPhase => "existing flush-phase histogram",
            Source::Replay => "bench wrapper around a public call (replay)",
            Source::NotAvailable(_) => "not available",
        }
    }

    fn clock(&self) -> &'static str {
        match self {
            Source::StageClock | Source::FlushPhase => "wall",
            Source::Replay => "thread_cpu",
            Source::NotAvailable(_) => "none",
        }
    }
}

#[derive(Clone, Debug)]
pub struct StageFigure {
    pub name: &'static str,
    pub source: Source,
    pub samples: u64,
    pub total_ns: Option<u64>,
    /// The lines `total_ns` was spent on.
    pub basis_lines: u64,
    pub note: &'static str,
}

impl StageFigure {
    pub fn us_per_line(&self) -> Option<f64> {
        let total = self.total_ns?;
        (self.basis_lines > 0).then(|| total as f64 / self.basis_lines as f64 / 1_000.0)
    }
}

/// Every stage the report names, in pipeline order. Each appears exactly
/// once in a report.
pub const EXPECTED_STAGES: [&str; 20] = [
    "request_decode",
    "projection",
    "normalize",
    "stream_admission",
    "admit",
    "route",
    "buffer_merge",
    "declared_stats_fold",
    "flush_permit_wait",
    "flush_resolve",
    "flush_batch_build",
    "encode",
    "encode_bloom",
    "encode_writer_sections",
    "flush_encode_phase",
    "content_hash",
    "put",
    "commit_build",
    "commit_publish",
    "flush_total",
];

#[derive(Clone, Debug)]
pub struct RunReport {
    pub mode: Mode,
    pub gzip: bool,
    pub declare_typed_columns: bool,
    pub max_flush_delay_ms: u64,
    pub clients: usize,
    pub requests: usize,
    pub http_failures: usize,
    pub lines_sent: u64,
    pub lines_stored: u64,
    pub objects_written: u64,
    pub streams_configured: usize,
    pub streams_stored: usize,
    /// Distinct streams stored per shard, indexed by shard.
    pub streams_per_shard: Vec<usize>,
    pub shards_configured: u32,
    pub router_shards: u32,
    pub shards_with_data: u32,
    pub process_cpu_ns: u64,
    pub wall_ns: u64,
    pub fixture_builds_in_timed_region: u64,
    pub stages: Vec<StageFigure>,
    pub rows_per_object_band: (f64, f64),
    pub loadavg_before: String,
    pub loadavg_after: String,
}

impl RunReport {
    pub fn cpu_us_per_line(&self) -> f64 {
        self.process_cpu_ns as f64 / self.lines_sent.max(1) as f64 / 1_000.0
    }

    pub fn wall_us_per_line(&self) -> f64 {
        self.wall_ns as f64 / self.lines_sent.max(1) as f64 / 1_000.0
    }

    pub fn rows_per_object(&self) -> f64 {
        self.lines_stored as f64 / self.objects_written.max(1) as f64
    }

    /// The measured stage with the largest per-line figure, nested stages
    /// (`encode_bloom`) and the flush-total envelope left out.
    pub fn largest_stage(&self) -> Option<&StageFigure> {
        self.stages
            .iter()
            .filter(|s| !matches!(s.name, "encode_bloom" | "flush_total"))
            .filter(|s| s.us_per_line().is_some())
            .max_by(|a, b| {
                a.us_per_line()
                    .partial_cmp(&b.us_per_line())
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
    }
}

/// Run the fixture once against a fresh store and server state.
pub fn run(
    fixture: &Fixture,
    builds: &FixtureBuilds,
    cfg: &RunConfig,
) -> anyhow::Result<RunReport> {
    let ingest = ingest_config(cfg)?;
    let max_flush_delay_ms = ingest.max_flush_delay.as_millis() as u64;
    let mut bodies = fixture.bodies.clone();
    if cfg.hooks.drop_one_line {
        bodies[0] = fixture.body_without_last_line(0)?;
    }
    let bodies = Arc::new(bodies);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("runtime")?;
    let loadavg_before = loadavg();
    let timed = rt.block_on(timed_run(fixture, builds, cfg, ingest, bodies))?;
    let loadavg_after = loadavg();
    drop(rt);
    let replay = replay(fixture, cfg.replay_requests)?;
    let lines_sent = fixture.lines_total();
    let stages = stage_figures(&timed, &replay, lines_sent);
    Ok(RunReport {
        mode: cfg.mode,
        gzip: fixture.config.gzip,
        declare_typed_columns: cfg.declare_typed_columns,
        max_flush_delay_ms,
        clients: cfg.clients,
        requests: fixture.bodies.len(),
        http_failures: timed.http_failures,
        lines_sent,
        lines_stored: timed.readback.lines,
        objects_written: timed.readback.objects,
        streams_configured: fixture.config.streams,
        streams_stored: timed.readback.streams,
        streams_per_shard: timed.readback.streams_per_shard.clone(),
        shards_configured: fixture.config.shards,
        router_shards: timed.router_shards,
        shards_with_data: timed.readback.shards_with_data,
        process_cpu_ns: timed.process_cpu_ns,
        wall_ns: timed.wall_ns,
        fixture_builds_in_timed_region: timed.fixture_builds_in_timed_region,
        stages,
        rows_per_object_band: cfg.rows_per_object_band,
        loadavg_before,
        loadavg_after,
    })
}

struct Readback {
    lines: u64,
    objects: u64,
    streams: usize,
    streams_per_shard: Vec<usize>,
    shards_with_data: u32,
    hash_cpu_ns: u64,
    hashed_lines: u64,
}

#[derive(Default)]
struct StageClockTotals {
    /// (samples, total_ns) by stage name.
    by_name: Vec<(&'static str, u64, u64)>,
}

impl StageClockTotals {
    fn get(&self, name: &str) -> Option<(u64, u64)> {
        self.by_name
            .iter()
            .find(|(n, _, _)| *n == name)
            .map(|(_, s, t)| (*s, *t))
    }
}

struct Timed {
    http_failures: usize,
    process_cpu_ns: u64,
    wall_ns: u64,
    fixture_builds_in_timed_region: u64,
    router_shards: u32,
    readback: Readback,
    stage_clock: Option<StageClockTotals>,
    /// (samples, sum_ns) by flush phase.
    flush_phases: Vec<(FlushPhase, u64, u64)>,
}

async fn timed_run(
    fixture: &Fixture,
    builds: &FixtureBuilds,
    cfg: &RunConfig,
    ingest: IngestConfig,
    bodies: Arc<Vec<Bytes>>,
) -> anyhow::Result<Timed> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    if cfg.declare_typed_columns {
        declare_typed_columns(store.as_ref()).await?;
    }
    let (state, router) = gateway_state(store.clone(), ingest);
    let app = ravel_server::otlp_http::router(state);
    let next = Arc::new(AtomicUsize::new(0));
    let failures = Arc::new(AtomicUsize::new(0));
    let gzip = fixture.config.gzip;
    let mode = cfg.mode;

    let builds_before = builds.count();
    let cpu_before = process_cpu_ns();
    let started = Instant::now();
    let mut clients = Vec::with_capacity(cfg.clients.max(1));
    for _ in 0..cfg.clients.max(1) {
        let app = app.clone();
        let bodies = bodies.clone();
        let next = next.clone();
        let failures = failures.clone();
        clients.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(body) = bodies.get(i) else { break };
                let mut req =
                    Request::post("/v1/logs").header("content-type", "application/x-protobuf");
                if gzip {
                    req = req.header("content-encoding", "gzip");
                }
                if mode == Mode::Buffered {
                    req = req.header(INGEST_MODE_HEADER, "buffered");
                }
                let ok = match req.body(Body::from(body.clone())) {
                    Ok(req) => match app.clone().oneshot(req).await {
                        Ok(resp) => resp.status().is_success(),
                        Err(_) => false,
                    },
                    Err(_) => false,
                };
                if !ok {
                    failures.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for c in clients {
        c.await.context("client task")?;
    }
    if cfg.hooks.build_fixture_in_timer {
        drop(Fixture::build(&fixture.config, builds)?);
    }
    router.flush_all().await;
    let wall_ns = started.elapsed().as_nanos() as u64;
    let process_cpu_ns = process_cpu_ns().saturating_sub(cpu_before);
    let fixture_builds_in_timed_region = builds.count() - builds_before;

    let snapshot = router.metrics_snapshot();
    let flush_phases = FlushPhase::ALL
        .iter()
        .map(|p| {
            let h = snapshot.latency.flush(*p);
            (*p, h.count(), h.sum_ns)
        })
        .collect();
    let stage_clock = stage_clock_totals(&router);
    if cfg.hooks.lose_one_commit {
        lose_one_commit(store.as_ref(), fixture.config.shards).await?;
    }
    let readback = readback(store.as_ref(), fixture.config.shards).await?;
    Ok(Timed {
        http_failures: failures.load(Ordering::Relaxed),
        process_cpu_ns,
        wall_ns,
        fixture_builds_in_timed_region,
        router_shards: router.shard_count(),
        readback,
        stage_clock,
        flush_phases,
    })
}

#[cfg(feature = "stage-timing")]
fn stage_clock_totals(router: &LogIngestRouter) -> Option<StageClockTotals> {
    use ravel_ingest::LogStage;
    let snap = router.stage_timings().snapshot();
    let by_name = [
        LogStage::Admit,
        LogStage::Route,
        LogStage::Merge,
        LogStage::Encode,
        LogStage::Bloom,
    ]
    .into_iter()
    .map(|stage| {
        let t = snap.get(stage);
        (
            stage.name(),
            t.map_or(0, |t| t.samples),
            t.map_or(0, |t| t.total_ns),
        )
    })
    .collect();
    Some(StageClockTotals { by_name })
}

#[cfg(not(feature = "stage-timing"))]
fn stage_clock_totals(_router: &LogIngestRouter) -> Option<StageClockTotals> {
    None
}

async fn list_keys(store: &dyn ObjectStoreBackend, prefix: &str) -> anyhow::Result<Vec<String>> {
    Ok(ravel_object_store::list_all(store, prefix)
        .await
        .map_err(|e| anyhow!("list {prefix}: {e:?}"))?
        .into_iter()
        .map(|o| o.key)
        .collect())
}

fn commit_prefix(shard: u32) -> anyhow::Result<String> {
    ravel_commit::keys::commit_shard_prefix(&TenantId::new(TENANT).hash(), Signal::Logs, shard)
        .map_err(|e| anyhow!("commit prefix: {e:?}"))
}

async fn lose_one_commit(store: &dyn ObjectStoreBackend, shards: u32) -> anyhow::Result<()> {
    for shard in 0..shards {
        if let Some(key) = list_keys(store, &commit_prefix(shard)?).await?.first() {
            store
                .delete(key)
                .await
                .map_err(|e| anyhow!("delete {key}: {e:?}"))?;
            return Ok(());
        }
    }
    bail!("no commit record to lose")
}

/// Lines and objects from the commit records, streams from each committed
/// data object's STREAM_DIR. Also times blake3 over each data object, the
/// content hash the flush computes.
async fn readback(store: &dyn ObjectStoreBackend, shards: u32) -> anyhow::Result<Readback> {
    let mut out = Readback {
        lines: 0,
        objects: 0,
        streams: 0,
        streams_per_shard: vec![0; shards as usize],
        shards_with_data: 0,
        hash_cpu_ns: 0,
        hashed_lines: 0,
    };
    let mut all_streams = HashSet::new();
    for shard in 0..shards {
        let keys = list_keys(store, &commit_prefix(shard)?).await?;
        if keys.is_empty() {
            continue;
        }
        out.shards_with_data += 1;
        let mut shard_streams = HashSet::new();
        for key in keys {
            let raw = store
                .get(&key, GetRange::Full)
                .await
                .map_err(|e| anyhow!("get {key}: {e:?}"))?
                .data;
            let record =
                ravel_commit::record::decode(&raw).map_err(|e| anyhow!("decode {key}: {e:?}"))?;
            out.lines += record.sample_count;
            out.objects += 1;
            let data = store
                .get(&record.object_key, GetRange::Full)
                .await
                .map_err(|e| anyhow!("get {}: {e:?}", record.object_key))?
                .data;
            let before = thread_cpu_ns();
            let hash = blake3::hash(&data);
            out.hash_cpu_ns += thread_cpu_ns().saturating_sub(before);
            out.hashed_lines += record.sample_count;
            if hash.as_bytes()[..] != record.content_hash[..] {
                bail!(
                    "content hash of {} does not match its commit record",
                    record.object_key
                );
            }
            let dirs = RlogReader::decode_directories(&data, &RlogConfig::default())
                .map_err(|e| anyhow!("directories of {}: {e:?}", record.object_key))?;
            for entry in dirs.stream_dir().entries() {
                shard_streams.insert(entry.stream_id);
            }
        }
        out.streams_per_shard[shard as usize] = shard_streams.len();
        all_streams.extend(shard_streams);
    }
    out.streams = all_streams.len();
    Ok(out)
}

struct Replay {
    lines: u64,
    decode_ns: u64,
    projection_ns: u64,
    normalize_ns: u64,
    admission_ns: u64,
}

/// Times the request-side steps the server runs before the router, each
/// around the same public call the handler makes, on this thread.
fn replay(fixture: &Fixture, requests: usize) -> anyhow::Result<Replay> {
    let tenant = TenantId::new(TENANT);
    let rules = IpcryptPolicy::disabled()
        .rules_for(&tenant)
        .map_err(|e| anyhow!("ipcrypt rules: {e:?}"))?;
    let limits = LogIngestLimits::default();
    let admission = unlimited_admission();
    let mut out = Replay {
        lines: 0,
        decode_ns: 0,
        projection_ns: 0,
        normalize_ns: 0,
        admission_ns: 0,
    };
    let ingest_ts_ns = now_ns();
    for i in 0..requests.min(fixture.bodies.len()) {
        let body = &fixture.bodies[i];
        let t0 = thread_cpu_ns();
        let raw = inflate_if(fixture.config.gzip, body)?;
        let req = ExportLogsServiceRequest::decode(&raw[..])?;
        let t1 = thread_cpu_ns();
        let projected = ravel_otlp::project_log_resolved_label_bytes(&req, &limits, &rules);
        let t2 = thread_cpu_ns();
        let normalized =
            ravel_otlp::normalize_logs_projected(req, &limits, &rules, ingest_ts_ns, projected);
        let t3 = thread_cpu_ns();
        let candidates: Vec<LogStreamId> = normalized.records.iter().map(|r| r.stream_id).collect();
        admission
            .check_stream_creation_rate(&tenant, &candidates, ingest_ts_ns)
            .map_err(|e| anyhow!("stream creation rate: {e:?}"))?;
        let admitted = admission.admit_streams(&tenant, candidates, ingest_ts_ns);
        let t4 = thread_cpu_ns();
        if !admitted.rejected.is_empty() || !normalized.rejected.is_empty() {
            bail!("replay of request {i} rejected records");
        }
        out.lines += normalized.records.len() as u64;
        out.decode_ns += t1 - t0;
        out.projection_ns += t2 - t1;
        out.normalize_ns += t3 - t2;
        out.admission_ns += t4 - t3;
        drop(normalized);
    }
    Ok(out)
}

fn stage_figures(timed: &Timed, replay: &Replay, lines_sent: u64) -> Vec<StageFigure> {
    let replayed = |name, total: u64, note| StageFigure {
        name,
        source: Source::Replay,
        samples: replay.lines,
        total_ns: Some(total),
        basis_lines: replay.lines,
        note,
    };
    let missing = |name, why: &'static str| StageFigure {
        name,
        source: Source::NotAvailable(why),
        samples: 0,
        total_ns: None,
        basis_lines: lines_sent,
        note: why,
    };
    let clock = |name, stage: &str, note| match &timed.stage_clock {
        Some(totals) => {
            let (samples, total) = totals.get(stage).unwrap_or((0, 0));
            StageFigure {
                name,
                source: Source::StageClock,
                samples,
                total_ns: Some(total),
                basis_lines: lines_sent,
                note,
            }
        }
        None => missing(name, "build with --features stage-timing"),
    };
    let phase = |name, p: FlushPhase, note| {
        let (samples, total) = timed
            .flush_phases
            .iter()
            .find(|(q, _, _)| *q == p)
            .map_or((0, 0), |(_, s, t)| (*s, *t));
        StageFigure {
            name,
            source: Source::FlushPhase,
            samples,
            total_ns: Some(total),
            basis_lines: lines_sent,
            note,
        }
    };
    vec![
        replayed(
            "request_decode",
            replay.decode_ns,
            "gzip inflate when on, then prost decode",
        ),
        replayed(
            "projection",
            replay.projection_ns,
            "project_log_resolved_label_bytes",
        ),
        replayed("normalize", replay.normalize_ns, "normalize_logs_projected"),
        replayed(
            "stream_admission",
            replay.admission_ns,
            "check_stream_creation_rate + admit_streams",
        ),
        clock("admit", "admit", "router byte-budget charge"),
        clock("route", "route", "includes the channel-send wait"),
        clock("buffer_merge", "merge", "includes the declared-stats fold"),
        missing(
            "declared_stats_fold",
            "runs inside buffer_merge with no clock of its own",
        ),
        phase(
            "flush_permit_wait",
            FlushPhase::PermitWait,
            "flush share and permit wait",
        ),
        phase(
            "flush_resolve",
            FlushPhase::Resolve,
            "tenant config resolve",
        ),
        missing(
            "flush_batch_build",
            "flush_rows_batch runs inside the encode clock with none of its own",
        ),
        clock(
            "encode",
            "encode",
            "batch build + RLOG writer; hash excluded",
        ),
        clock("encode_bloom", "bloom", "nested inside encode"),
        missing(
            "encode_writer_sections",
            "finish_with_stats on the ingest path returns no section split",
        ),
        phase(
            "flush_encode_phase",
            FlushPhase::Encode,
            "write-gate wait + encode + content hash",
        ),
        StageFigure {
            name: "content_hash",
            source: Source::Replay,
            samples: timed.readback.objects,
            total_ns: Some(timed.readback.hash_cpu_ns),
            basis_lines: timed.readback.hashed_lines,
            note: "blake3 over each stored data object",
        },
        phase("put", FlushPhase::DataPut, "data object PUT, memory store"),
        phase(
            "commit_build",
            FlushPhase::CommitBuild,
            "commit record + declared stamps",
        ),
        phase(
            "commit_publish",
            FlushPhase::CommitPublish,
            "commit record PUT",
        ),
        phase(
            "flush_total",
            FlushPhase::Total,
            "flush task spawn to ack fan-out",
        ),
    ]
}

// ---------------------------------------------------------------------------
// Checks
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Check {
    pub name: &'static str,
    pub ok: bool,
    pub detail: String,
}

/// The run's pass/fail checks. A failing check makes the bench exit non-zero.
pub fn checks(r: &RunReport) -> Vec<Check> {
    let mut out = Vec::new();
    let mut push = |name, ok, detail: String| out.push(Check { name, ok, detail });
    push(
        "http_failures_zero",
        r.http_failures == 0,
        format!("{} failed requests", r.http_failures),
    );
    push(
        "lines_stored_equals_sent",
        r.lines_stored == r.lines_sent,
        format!("stored {} sent {}", r.lines_stored, r.lines_sent),
    );
    push(
        "streams_equal_configured",
        r.streams_stored == r.streams_configured,
        format!(
            "stored {} configured {}",
            r.streams_stored, r.streams_configured
        ),
    );
    push(
        "shards_equal_configured",
        r.router_shards == r.shards_configured && r.shards_with_data == r.shards_configured,
        format!(
            "router {} with data {} configured {}",
            r.router_shards, r.shards_with_data, r.shards_configured
        ),
    );
    push(
        "fixture_builds_outside_timer",
        r.fixture_builds_in_timed_region == 0,
        format!(
            "{} builds in the timed region",
            r.fixture_builds_in_timed_region
        ),
    );
    let mut stage_problems = Vec::new();
    for name in EXPECTED_STAGES {
        let hits: Vec<&StageFigure> = r.stages.iter().filter(|s| s.name == name).collect();
        match hits.as_slice() {
            [one] => {
                if !matches!(one.source, Source::NotAvailable(_))
                    && (one.samples == 0 || one.us_per_line().is_none())
                {
                    stage_problems.push(format!("{name} measured but empty"));
                }
            }
            _ => stage_problems.push(format!("{name} present {} times", hits.len())),
        }
    }
    for s in &r.stages {
        if !EXPECTED_STAGES.contains(&s.name) {
            stage_problems.push(format!("{} not an expected stage", s.name));
        }
    }
    push(
        "stage_figures_once",
        stage_problems.is_empty(),
        if stage_problems.is_empty() {
            format!("{} stages", r.stages.len())
        } else {
            stage_problems.join("; ")
        },
    );
    let rpo = r.rows_per_object();
    let (lo, hi) = r.rows_per_object_band;
    push(
        "rows_per_object_in_band",
        r.objects_written > 0 && rpo >= lo && rpo <= hi,
        format!("{rpo:.0} rows/object, band [{lo:.0}, {hi:.0}]"),
    );
    out
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

pub fn stage_json(s: &StageFigure) -> Value {
    json!({
        "name": s.name,
        "source": s.source.name(),
        "clock": s.source.clock(),
        "samples": s.samples,
        "total_ns": s.total_ns,
        "basis_lines": s.basis_lines,
        "us_per_line": s.us_per_line(),
        "note": s.note,
    })
}

pub fn report_json(r: &RunReport) -> Value {
    json!({
        "mode": r.mode.name(),
        "gzip": r.gzip,
        "declare_typed_columns": r.declare_typed_columns,
        "max_flush_delay_ms": r.max_flush_delay_ms,
        "clients": r.clients,
        "requests": r.requests,
        "http_failures": r.http_failures,
        "lines_sent": r.lines_sent,
        "lines_stored": r.lines_stored,
        "objects_written": r.objects_written,
        "rows_per_object": r.rows_per_object(),
        "rows_per_object_band": [r.rows_per_object_band.0, r.rows_per_object_band.1],
        "streams_configured": r.streams_configured,
        "streams_stored": r.streams_stored,
        "streams_per_shard": r.streams_per_shard,
        "shards_configured": r.shards_configured,
        "shards_with_data": r.shards_with_data,
        "process_cpu_us_per_line": r.cpu_us_per_line(),
        "wall_us_per_line": r.wall_us_per_line(),
        "wall_s": r.wall_ns as f64 / 1e9,
        "fixture_builds_in_timed_region": r.fixture_builds_in_timed_region,
        "largest_stage": r.largest_stage().map(|s| s.name),
        "loadavg_before": r.loadavg_before,
        "loadavg_after": r.loadavg_after,
        "stages": r.stages.iter().map(stage_json).collect::<Vec<_>>(),
        "checks": checks(r).iter().map(|c| json!({"name": c.name, "ok": c.ok, "detail": c.detail})).collect::<Vec<_>>(),
    })
}

pub fn report_table(r: &RunReport) -> String {
    use std::fmt::Write as _;
    let mut s = String::new();
    let _ = writeln!(
        s,
        "mode {} gzip {} declared {} flush_delay {} ms clients {} | loadavg {} -> {}",
        r.mode.name(),
        r.gzip,
        r.declare_typed_columns,
        r.max_flush_delay_ms,
        r.clients,
        r.loadavg_before,
        r.loadavg_after
    );
    let _ = writeln!(
        s,
        "lines sent {} stored {} | requests {} | objects {} ({:.0} rows/object) | streams {} {:?} | shards {}",
        r.lines_sent,
        r.lines_stored,
        r.requests,
        r.objects_written,
        r.rows_per_object(),
        r.streams_stored,
        r.streams_per_shard,
        r.shards_with_data
    );
    let _ = writeln!(
        s,
        "process CPU {:.2} µs/line | wall {:.2} µs/line ({:.2} s)",
        r.cpu_us_per_line(),
        r.wall_us_per_line(),
        r.wall_ns as f64 / 1e9
    );
    let _ = writeln!(
        s,
        "{:<24} {:>10} {:>12} {:<11} source / note",
        "stage", "µs/line", "samples", "clock"
    );
    for st in &r.stages {
        let v = st
            .us_per_line()
            .map_or_else(|| "n/a".to_string(), |v| format!("{v:.3}"));
        let _ = writeln!(
            s,
            "{:<24} {:>10} {:>12} {:<11} {}: {}",
            st.name,
            v,
            st.samples,
            st.source.clock(),
            st.source.name(),
            st.note
        );
    }
    for c in checks(r) {
        let _ = writeln!(
            s,
            "check {:<30} {} {}",
            c.name,
            if c.ok { "ok  " } else { "FAIL" },
            c.detail
        );
    }
    s
}
