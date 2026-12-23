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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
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
    AdmissionController, AdmissionLimits, CountLimit, FlushPhase, IndexedFieldsOverlay,
    IngestByteBudget, IngestByteBudgetLimit, IngestConfig, IngestRouter, LogIngestRouter,
    NoIndexedFields, PendingAckBudget, RateLimit, SpanIngestRouter, SystemClock,
    buffer_memory_backstop_bytes,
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
use ravel_server::logs_direct::{DirectDecode, FallbackReason};
use ravel_server::normalize_reject_metrics::NormalizeRejectMetrics;
use ravel_server::otlp_http::{GatewayState, INGEST_MODE_HEADER};
use ravel_types::logstream::log_stream_id_from_preimage;
use ravel_types::{Signal, TenantId};
use serde_json::{Value, json};
use tower::ServiceExt as _;

pub const TENANT: &str = "bench-tenant";

/// The grouped shape's attributes per line, counting resource, scope and
/// record attributes.
pub const RESOURCE_STRING_ATTRS: usize = 26;
pub const RESOURCE_ATTRS: usize = RESOURCE_STRING_ATTRS + 1;
pub const SCOPE_ATTRS: usize = 3;
pub const RECORD_STRING_ATTRS: usize = 6;
pub const RECORD_INT_ATTRS: usize = 2;
pub const RECORD_ATTRS: usize = RECORD_STRING_ATTRS + RECORD_INT_ATTRS;
pub const ATTRS_PER_LINE: usize = RESOURCE_ATTRS + SCOPE_ATTRS + RECORD_ATTRS;

/// The typed attribute columns `--declare-typed-columns` adds to a grouped
/// fixture: one record integer attribute and the one resource boolean
/// attribute.
pub const DECLARED_I64_KEY: &str = "http.status_code";
pub const DECLARED_BOOL_KEY: &str = "k8s.pod.ready";
/// The typed attribute columns `--declare-typed-columns` adds to a cluster
/// fixture: its two integer per-line fields, present on the apps that drew
/// them.
pub const CLUSTER_DECLARED_I64_KEYS: [&str; 2] = ["duration_ms", "response_bytes"];

/// The grouped shape's body length band.
pub const BODY_MIN_BYTES: usize = 150;
pub const BODY_MAX_BYTES: usize = 250;
/// The cluster shape's message length band.
pub const CLUSTER_BODY_MIN_BYTES: usize = 100;
pub const CLUSTER_BODY_MAX_BYTES: usize = 200;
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

/// The 8 MiB `IngestConfig::default()` size target the rows-per-object
/// bands are stated against.
pub const DEFAULT_TARGET_BYTES: f64 = 8.0 * 1024.0 * 1024.0;

/// The rows-per-object band the default flush settings are expected to land
/// in for the grouped shape. Ingest's size trigger counts the record's stream
/// attribute blob (27 resource attributes) once per record, plus body and
/// attributes: about 1.5 KB of estimated object bytes per row, so about 5,600
/// rows per size-triggered object.
pub const GROUPED_ROWS_PER_OBJECT_BAND: (f64, f64) = (2_000.0, 10_000.0);

/// The same band for the cluster shape: a two-attribute stream blob and about
/// 30 record attributes estimate to about 850 bytes per row, so about 9,800
/// rows per size-triggered object.
pub const CLUSTER_ROWS_PER_OBJECT_BAND: (f64, f64) = (5_000.0, 20_000.0);

/// The CPU model the bands below are stated for, as `/proc/cpuinfo` names it.
/// The same commit measured 23% to 24% less CPU per line on this model than
/// on an AMD EPYC 7R13 (the Cause section of the file below), a gap twice the
/// 12% the bands leave, so a run on another model can fall outside a band
/// with a healthy tree.
pub const CPU_BAND_MODEL: &str = "AMD EPYC 9R14";

/// Process CPU per line, in µs, (min, max) over the nine cluster repetitions
/// of benchmarks/logs-ingest-cpu/band-2026-12-16.md at the default flags, on
/// `CPU_BAND_MODEL`.
pub const CLUSTER_MEASURED_CPU_US_PER_LINE: (f64, f64) = (17.81, 17.95);

/// The same for the nine grouped repetitions of that file.
pub const GROUPED_MEASURED_CPU_US_PER_LINE: (f64, f64) = (7.63, 7.82);

/// Expected process CPU per line for the cluster shape at the default flags
/// on `CPU_BAND_MODEL`, in µs:the range measured on 2026-12-16 in
/// benchmarks/logs-ingest-cpu/band-2026-12-16.md, with min x 0.88 rounded
/// down and max x 1.12 rounded up to a 0.5 µs step.
pub const CLUSTER_EXPECTED_CPU_US_PER_LINE: (f64, f64) = (15.5, 20.5);

/// The same for the grouped shape, from the grouped range of that file by
/// the same rule.
pub const GROUPED_EXPECTED_CPU_US_PER_LINE: (f64, f64) = (6.5, 9.0);

/// The CPU model the `cpu_tasks` remainder bands below were measured on, as
/// `/proc/cpuinfo` names it. Not `CPU_BAND_MODEL`: the host available for the
/// run was an EPYC 7R13.
pub const CPU_REMAINDER_BAND_MODEL: &str = "AMD EPYC 7R13 Processor";

/// The `cpu_tasks` remainder per line, in µs, (min, max) over the three
/// cluster stage-timing repetitions of
/// benchmarks/logs-ingest-cpu/cpu-partition.md, on `CPU_REMAINDER_BAND_MODEL`.
pub const CLUSTER_MEASURED_CPU_REMAINDER_US_PER_LINE: (f64, f64) = (0.140, 0.178);

/// The same for the three grouped repetitions of that file.
pub const GROUPED_MEASURED_CPU_REMAINDER_US_PER_LINE: (f64, f64) = (0.065, 0.073);

/// The cluster shape's `cpu_tasks` remainder band, in µs per line: the
/// measured min x 0.88 rounded down and max x 1.12 rounded up to a 0.5 µs
/// step, the rule of the process CPU bands.
pub const CLUSTER_EXPECTED_CPU_REMAINDER_US_PER_LINE: (f64, f64) = (0.0, 0.5);

/// The same for the grouped shape.
pub const GROUPED_EXPECTED_CPU_REMAINDER_US_PER_LINE: (f64, f64) = (0.0, 0.5);

/// The bands of the three small-input BLAKE3 callers, registered on issue
/// #5364, comment 7999913319, before the run that measured them
/// (benchmarks/logs-ingest-cpu/blake3-callers.md). They hold for the cluster
/// shape at the default flags; `blake3_callers_in_band` checks them.
///
/// Stream id hash calls per repetition.
pub const BLAKE3_STREAM_ID_CALLS_BAND: (f64, f64) = (1_500_000.0, 1_800_000.0);
/// Tenant hash calls per repetition.
pub const BLAKE3_TENANT_HASH_CALLS_BAND: (f64, f64) = (3_000.0, 3_010.0);
/// Bloom key hash calls per line sent.
pub const BLAKE3_BLOOM_CALLS_PER_LINE_BAND: (f64, f64) = (0.5, 12.0);
/// Stream id hash CPU, in µs per line.
pub const BLAKE3_STREAM_ID_US_PER_LINE_BAND: (f64, f64) = (0.05, 0.50);
/// The share of process CPU the tenant hash must stay under.
pub const BLAKE3_TENANT_HASH_CPU_SHARE_BELOW: f64 = 0.001;
/// CPU of the three callers together, in µs per line.
pub const BLAKE3_SUM_US_PER_LINE_BAND: (f64, f64) = (0.25, 1.0);

/// Tenant hashes `LogIngestRouter::write` computes for one row-path request.
const TENANT_HASHES_PER_ROW_REQUEST: u64 = 3;
/// Tenant hashes of one direct-path request: the shard count lookup in
/// `ravel_server::logs_direct::walk_request` and one in
/// `LogIngestRouter::submit_pieces`.
const TENANT_HASHES_PER_DIRECT_REQUEST: u64 = 2;

/// The note printed when a stage-timing run checks the `cpu_tasks` remainder
/// against a shape band on a CPU model other than
/// `CPU_REMAINDER_BAND_MODEL`, or on one that could not be read; `None`
/// otherwise, and when `--cpu-remainder-band` replaced the shape's band.
pub fn cpu_remainder_band_model_note(
    shape: RequestShape,
    band_overridden: bool,
    stage_timing: bool,
    host_model: Option<&str>,
) -> Option<String> {
    if band_overridden || !stage_timing || host_model == Some(CPU_REMAINDER_BAND_MODEL) {
        return None;
    }
    let band = match shape {
        RequestShape::Cluster => CLUSTER_EXPECTED_CPU_REMAINDER_US_PER_LINE,
        RequestShape::Grouped => GROUPED_EXPECTED_CPU_REMAINDER_US_PER_LINE,
    };
    let host = match host_model {
        Some(model) => format!("this host's CPU model is {model}"),
        None => "this host's CPU model is unknown".to_string(),
    };
    Some(format!(
        "note: the {} shape's cpu_tasks remainder band [{}, {}] µs/line was measured on the \
         {CPU_REMAINDER_BAND_MODEL}; {host}, so cpu_tasks_remainder_in_band may fail a healthy run",
        shape.name(),
        band.0,
        band.1
    ))
}

/// The note printed when `--enforce-cpu-band` is combined with a flag the
/// shape's CPU band was not measured under; `None` when nothing needs saying.
pub fn cpu_band_flags_note(
    shape: RequestShape,
    enforce_cpu_band: bool,
    gzip: bool,
    declare_typed_columns: bool,
    stage_timing: bool,
) -> Option<String> {
    if !enforce_cpu_band {
        return None;
    }
    let flags: Vec<&str> = [
        (gzip, "--gzip"),
        (declare_typed_columns, "--declare-typed-columns"),
        (stage_timing, "the stage-timing feature"),
    ]
    .into_iter()
    .filter_map(|(set, name)| set.then_some(name))
    .collect();
    if flags.is_empty() {
        return None;
    }
    let (lo, hi) = shape.expected_cpu_us_per_line();
    Some(format!(
        "note: the {} shape's CPU band [{lo}, {hi}] µs/line is stated for the default \
         flags; runs with {} were not measured against it, so --enforce-cpu-band may \
         fail a healthy run",
        shape.name(),
        flags.join(" and ")
    ))
}

/// The first `model name` of a `/proc/cpuinfo` text; `None` when there is
/// none or it is empty.
pub fn cpu_model_from_cpuinfo(cpuinfo: &str) -> Option<String> {
    cpuinfo.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        let value = value.trim();
        (key.trim() == "model name" && !value.is_empty()).then(|| value.to_string())
    })
}

/// The host's CPU model: `/proc/cpuinfo` on Linux, `None` on any other
/// platform or when it cannot be read.
pub fn host_cpu_model() -> Option<String> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|text| cpu_model_from_cpuinfo(&text))
}

/// The note printed when `--enforce-cpu-band` runs on a CPU model other than
/// `CPU_BAND_MODEL`, or on one that could not be read; `None` otherwise.
/// Information only: enforcement is unchanged.
pub fn cpu_band_model_note(
    shape: RequestShape,
    enforce_cpu_band: bool,
    host_model: Option<&str>,
) -> Option<String> {
    if !enforce_cpu_band || host_model == Some(CPU_BAND_MODEL) {
        return None;
    }
    let (lo, hi) = shape.expected_cpu_us_per_line();
    let host = match host_model {
        Some(model) => format!("this host's CPU model is {model}"),
        None => "this host's CPU model is unknown".to_string(),
    };
    Some(format!(
        "note: the {} shape's CPU band [{lo}, {hi}] µs/line is stated for the {CPU_BAND_MODEL}; \
         {host}, and the same code measured 23% to 24% less CPU per line on it than on an AMD \
         EPYC 7R13, so --enforce-cpu-band may fail a healthy run",
        shape.name()
    ))
}

/// Whether every value lies inside the inclusive band.
pub fn inside_band((lo, hi): (f64, f64), values: &[f64]) -> bool {
    !values.is_empty() && values.iter().all(|v| *v >= lo && *v <= hi)
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

/// How the fixture lays a request's lines out over streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestShape {
    /// The cluster benchmark's load generator: every line's (host, app)
    /// stream is drawn over the whole fleet, one `ResourceLogs` per stream
    /// present carries `host.name` and `service.name`, and every other
    /// field rides on the record.
    Cluster,
    /// The first round's shape: a few streams per request with many records
    /// each, 27 resource and 3 scope attributes per stream.
    Grouped,
}

impl RequestShape {
    pub fn name(self) -> &'static str {
        match self {
            RequestShape::Cluster => "cluster",
            RequestShape::Grouped => "grouped",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "cluster" => Some(RequestShape::Cluster),
            "grouped" => Some(RequestShape::Grouped),
            _ => None,
        }
    }

    /// The rows-per-object band the default flush settings land in for this
    /// shape.
    pub fn rows_per_object_band(self) -> (f64, f64) {
        match self {
            RequestShape::Cluster => CLUSTER_ROWS_PER_OBJECT_BAND,
            RequestShape::Grouped => GROUPED_ROWS_PER_OBJECT_BAND,
        }
    }

    /// The process CPU per line, in µs, a healthy run of this shape lands in
    /// at the default flags.
    pub fn expected_cpu_us_per_line(self) -> (f64, f64) {
        match self {
            RequestShape::Cluster => CLUSTER_EXPECTED_CPU_US_PER_LINE,
            RequestShape::Grouped => GROUPED_EXPECTED_CPU_US_PER_LINE,
        }
    }
}

/// The bands a fixture's measured shape must fall in.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ShapeBands {
    /// Distinct streams in every request, inclusive.
    pub streams_per_request: (usize, usize),
    /// Mean records per `ResourceLogs` over the fixture: low inclusive, high
    /// exclusive.
    pub records_per_resource_logs: (f64, f64),
    /// Resource attributes on every `ResourceLogs`.
    pub resource_attrs: usize,
    /// The band, in µs per line, the `cpu_tasks` account's remainder (process
    /// CPU minus the five task rows) must fall in. `None` leaves the
    /// `cpu_tasks_remainder_in_band` check not evaluated for the shape.
    pub cpu_remainder_us_per_line: Option<(f64, f64)>,
}

/// The cluster shape at 2,000 lines over 5,000 streams: about 1,648
/// distinct streams per request expected (5,000 x (1 - e^-0.4)).
pub const CLUSTER_BANDS: ShapeBands = ShapeBands {
    streams_per_request: (1_500, 1_800),
    records_per_resource_logs: (1.0, 2.0),
    resource_attrs: 2,
    cpu_remainder_us_per_line: Some(CLUSTER_EXPECTED_CPU_REMAINDER_US_PER_LINE),
};

/// The grouped shape: 50 streams of 40 records in every request.
pub const GROUPED_BANDS: ShapeBands = ShapeBands {
    streams_per_request: (50, 50),
    records_per_resource_logs: (40.0, 41.0),
    resource_attrs: RESOURCE_ATTRS,
    cpu_remainder_us_per_line: Some(GROUPED_EXPECTED_CPU_REMAINDER_US_PER_LINE),
};

#[derive(Clone, Debug)]
pub struct FixtureConfig {
    pub shape: RequestShape,
    pub seed: u64,
    pub requests: usize,
    pub records_per_request: usize,
    pub streams: usize,
    /// Grouped shape: streams each request carries, one `ResourceLogs` each.
    pub streams_per_request: usize,
    /// Cluster shape: a stream is one (host, app) pair, so `streams` must
    /// equal `hosts * apps`.
    pub hosts: usize,
    pub apps: usize,
    pub shards: u32,
    pub gzip: bool,
    /// Event time of the first line. Every later line is later.
    pub base_ts_ns: i64,
    /// Event-time span the whole fixture covers.
    pub ts_span_ns: i64,
    pub bands: ShapeBands,
    /// Test hook, grouped shape: accept only stream identities that route to
    /// this shard.
    pub only_shard: Option<u32>,
    /// Test hook, grouped shape: every request carries stream slot 0's
    /// identity only.
    pub one_stream: bool,
    /// Test hook, cluster shape: draw every line's stream from the first N
    /// streams only.
    pub stream_subset: Option<usize>,
    /// Test hook, cluster shape: wrap every record in its own
    /// `ResourceLogs`, repeating the resource attributes per record.
    pub resource_logs_per_record: bool,
    /// Cluster shape: set each record's observed time to its event time.
    /// Off, the server stores the request's wall-clock ingest time as the
    /// observed time, so two runs of the same requests store different
    /// object bytes; the byte comparison turns it on.
    pub observed_time: bool,
}

impl FixtureConfig {
    /// The cluster benchmark's workload, the default: 2,000 lines per
    /// request, 125 hosts x 40 apps = 5,000 streams, each line's stream drawn
    /// over all of them, 4 shards.
    pub fn cluster_shape(seed: u64, lines: usize, base_ts_ns: i64) -> Self {
        FixtureConfig {
            shape: RequestShape::Cluster,
            seed,
            requests: lines.div_ceil(2_000),
            records_per_request: 2_000,
            streams: 5_000,
            streams_per_request: 0,
            hosts: 125,
            apps: 40,
            shards: 4,
            gzip: false,
            base_ts_ns,
            ts_span_ns: 20 * 60 * 1_000_000_000,
            bands: CLUSTER_BANDS,
            only_shard: None,
            one_stream: false,
            stream_subset: None,
            resource_logs_per_record: false,
            observed_time: false,
        }
    }

    /// The first round's workload: 2,000 records per request, 5,000 streams
    /// over 4 shards, 50 streams per request.
    pub fn grouped_shape(seed: u64, lines: usize, base_ts_ns: i64) -> Self {
        FixtureConfig {
            shape: RequestShape::Grouped,
            streams_per_request: 50,
            hosts: 0,
            apps: 0,
            bands: GROUPED_BANDS,
            ..Self::cluster_shape(seed, lines, base_ts_ns)
        }
    }

    pub fn lines(&self) -> usize {
        self.requests * self.records_per_request
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.requests == 0 || self.streams == 0 || self.shards == 0 {
            bail!("requests, streams and shards must be non-zero");
        }
        if self.shape == RequestShape::Cluster {
            if self.hosts == 0 || self.apps == 0 || self.hosts * self.apps != self.streams {
                bail!(
                    "streams ({}) must equal hosts ({}) x apps ({})",
                    self.streams,
                    self.hosts,
                    self.apps
                );
            }
            if self
                .stream_subset
                .is_some_and(|n| n == 0 || n > self.streams)
            {
                bail!("stream_subset must be between 1 and streams");
            }
            return Ok(());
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
    pub stats: FixtureStats,
}

/// The fixture's shape, measured on the request messages it encoded.
#[derive(Clone, Debug, Default)]
pub struct FixtureStats {
    /// Distinct stream slots the fixture drew over all requests: the streams
    /// a run should store.
    pub streams_present: usize,
    /// Distinct streams (resource and scope) in each request.
    pub streams_per_request: Vec<usize>,
    pub resource_logs_per_request: Vec<usize>,
    /// `ScopeLogs` in each request, each of which normalization gives one
    /// stream id hash.
    pub scope_logs_per_request: Vec<usize>,
    pub records: u64,
    pub resource_logs: u64,
    /// Records by their record attribute count.
    pub record_attrs: BTreeMap<usize, u64>,
    /// Every resource attribute count a `ResourceLogs` carried.
    pub resource_attr_counts: BTreeSet<usize>,
    /// Every scope attribute count a `ScopeLogs` carried.
    pub scope_attr_counts: BTreeSet<usize>,
    /// Protobuf bytes before content encoding.
    pub raw_bytes: u64,
    /// Bytes as sent.
    pub wire_bytes: u64,
}

fn min_median_max(sorted: &[usize]) -> (usize, usize, usize) {
    match sorted {
        [] => (0, 0, 0),
        _ => (
            sorted[0],
            sorted[sorted.len() / 2],
            sorted[sorted.len() - 1],
        ),
    }
}

impl FixtureStats {
    pub fn streams_per_request_min_median_max(&self) -> (usize, usize, usize) {
        let mut v = self.streams_per_request.clone();
        v.sort_unstable();
        min_median_max(&v)
    }

    pub fn records_per_resource_logs(&self) -> f64 {
        self.records as f64 / self.resource_logs.max(1) as f64
    }

    pub fn record_attrs_min_median_max(&self) -> (usize, usize, usize) {
        let min = self.record_attrs.keys().next().copied().unwrap_or(0);
        let max = self.record_attrs.keys().next_back().copied().unwrap_or(0);
        let half = self.records / 2;
        let mut seen = 0;
        let mut median = 0;
        for (attrs, n) in &self.record_attrs {
            seen += n;
            if seen > half {
                median = *attrs;
                break;
            }
        }
        (min, median, max)
    }

    pub fn wire_bytes_per_line(&self) -> f64 {
        self.wire_bytes as f64 / self.records.max(1) as f64
    }

    pub fn raw_bytes_per_line(&self) -> f64 {
        self.raw_bytes as f64 / self.records.max(1) as f64
    }

    pub fn json(&self) -> Value {
        let (s0, s1, s2) = self.streams_per_request_min_median_max();
        let (a0, a1, a2) = self.record_attrs_min_median_max();
        json!({
            "streams_present": self.streams_present,
            "streams_per_request": {"min": s0, "median": s1, "max": s2},
            "records_per_resource_logs": self.records_per_resource_logs(),
            "record_attrs": {"min": a0, "median": a1, "max": a2},
            "resource_attr_counts": self.resource_attr_counts,
            "scope_attr_counts": self.scope_attr_counts,
            "raw_bytes_per_line": self.raw_bytes_per_line(),
            "wire_bytes_per_line": self.wire_bytes_per_line(),
        })
    }

    pub fn summary(&self) -> String {
        let (s0, s1, s2) = self.streams_per_request_min_median_max();
        let (a0, a1, a2) = self.record_attrs_min_median_max();
        format!(
            "streams/request {s0}/{s1}/{s2} (min/median/max), {} streams present | \
             records/ResourceLogs {:.3} | record attrs {a0}/{a1}/{a2} | resource attrs {:?} \
             scope attrs {:?} | {:.0} wire bytes/line ({:.0} protobuf)",
            self.streams_present,
            self.records_per_resource_logs(),
            self.resource_attr_counts,
            self.scope_attr_counts,
            self.wire_bytes_per_line(),
            self.raw_bytes_per_line()
        )
    }

    fn add(&mut self, r: RequestStats) {
        self.streams_per_request.push(r.streams);
        self.resource_logs_per_request.push(r.resource_logs);
        self.scope_logs_per_request.push(r.scope_logs);
        self.records += r.records;
        self.resource_logs += r.resource_logs as u64;
        for (k, n) in r.record_attrs {
            *self.record_attrs.entry(k).or_default() += n;
        }
        self.resource_attr_counts.extend(r.resource_attr_counts);
        self.scope_attr_counts.extend(r.scope_attr_counts);
        self.raw_bytes += r.raw_bytes;
        self.wire_bytes += r.wire_bytes;
    }
}

struct RequestStats {
    slots: Vec<usize>,
    streams: usize,
    resource_logs: usize,
    scope_logs: usize,
    records: u64,
    record_attrs: BTreeMap<usize, u64>,
    resource_attr_counts: BTreeSet<usize>,
    scope_attr_counts: BTreeSet<usize>,
    raw_bytes: u64,
    wire_bytes: u64,
}

fn request_stats(req: &ExportLogsServiceRequest, slots: Vec<usize>, wire: &Bytes) -> RequestStats {
    let mut streams = HashSet::new();
    let mut s = RequestStats {
        slots,
        streams: 0,
        resource_logs: req.resource_logs.len(),
        scope_logs: req.resource_logs.iter().map(|r| r.scope_logs.len()).sum(),
        records: 0,
        record_attrs: BTreeMap::new(),
        resource_attr_counts: BTreeSet::new(),
        scope_attr_counts: BTreeSet::new(),
        raw_bytes: req.encoded_len() as u64,
        wire_bytes: wire.len() as u64,
    };
    for rl in &req.resource_logs {
        let resource = rl.resource.clone().unwrap_or_default();
        s.resource_attr_counts.insert(resource.attributes.len());
        let resource_key = resource.encode_to_vec();
        for sl in &rl.scope_logs {
            let scope = sl.scope.clone().unwrap_or_default();
            s.scope_attr_counts.insert(scope.attributes.len());
            streams.insert((resource_key.clone(), scope.encode_to_vec()));
            for rec in &sl.log_records {
                s.records += 1;
                *s.record_attrs.entry(rec.attributes.len()).or_default() += 1;
            }
        }
    }
    s.streams = streams.len();
    s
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

fn body_text(rng: &mut Rng, vocab: &[String], min: usize, max: usize) -> String {
    // A word is at most WORD_MAX_BYTES, so stopping before the target leaves
    // at least `target - WORD_MAX_BYTES - 1` bytes, never under the minimum.
    let lo = (min + WORD_MAX_BYTES + 1) as u64;
    let target = (lo + rng.below(max as u64 - lo + 1)) as usize;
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

/// Grouped shape: one identity per stream slot, salted until each shard
/// holds its share (or, under `only_shard`, until it routes there).
fn grouped_shapes(config: &FixtureConfig) -> anyhow::Result<Vec<StreamShape>> {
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
    Ok(shapes)
}

// ---------------------------------------------------------------------------
// Cluster shape: the cluster benchmark's load generator
// ---------------------------------------------------------------------------

const HOST_WORDS: [&str; 8] = [
    "web", "api", "node", "worker", "edge", "batch", "ingest", "proxy",
];
const APP_WORDS: [&str; 12] = [
    "checkout",
    "payments",
    "search",
    "catalog",
    "auth",
    "billing",
    "gateway",
    "inventory",
    "shipping",
    "ledger",
    "notify",
    "profile",
];
const ZONES: [&str; 10] = [
    "us-east1-b",
    "us-east1-c",
    "us-east1-d",
    "us-central1-a",
    "us-central1-b",
    "us-central1-f",
    "us-west1-a",
    "us-west1-b",
    "europe-west1-b",
    "europe-west1-c",
];
const INSTANCE_TYPES: [&str; 6] = [
    "n2d-standard-8",
    "n2d-standard-16",
    "n2-standard-8",
    "e2-standard-4",
    "c2-standard-8",
    "n2d-highmem-8",
];
const OS_IMAGES: [&str; 4] = [
    "cos-109-lts",
    "cos-105-lts",
    "cos-113-lts",
    "ubuntu-2204-lts",
];

/// Fields every host carries, one value picked per host.
pub const HOST_FIELDS: usize = 3;

/// App fields constant for the app. `CONSTANT_INT_FIELD` is the numeric one.
pub const CONSTANT_FIELDS: [&str; 48] = [
    "namespace",
    "team",
    "env",
    "tier",
    "component",
    "app_version",
    "runtime",
    "cpu_request",
    "memory_request",
    "cpu_limit",
    "memory_limit",
    "cluster",
    "region",
    "owner",
    "cost_center",
    "product",
    "release_channel",
    "deploy_strategy",
    "language",
    "framework",
    "build_id",
    "git_branch",
    "base_image",
    "log_format",
    "service_mesh",
    "ingress_class",
    "storage_class",
    "queue_name",
    "db_engine",
    "cache_backend",
    "feature_set",
    "oncall_rotation",
    "slo_tier",
    "compliance",
    "data_class",
    "partner",
    "locale",
    "timezone",
    "scheduler",
    "autoscaler",
    "network_policy",
    "secret_backend",
    "config_source",
    "tracing_backend",
    "metrics_backend",
    "alert_channel",
    "rollout_group",
    "replicas",
];
pub const CONSTANT_INT_FIELD: &str = "replicas";

/// App fields that take one of a handful of values per line.
pub const ENUM_FIELDS: [(&str, &[&str]); 6] = [
    ("http_method", &["GET", "POST", "PUT", "DELETE", "PATCH"]),
    ("status_class", &["2xx", "3xx", "4xx", "5xx"]),
    ("cache_result", &["hit", "miss", "stale"]),
    ("outcome", &["success", "failure", "retry", "timeout"]),
    ("protocol", &["http1", "http2", "grpc"]),
    ("auth_method", &["token", "mtls", "anonymous"]),
];

#[derive(Clone, Copy, Debug)]
enum HighKind {
    Hex32,
    Path,
    UserId,
    Millis,
    Bytes,
}

/// App fields that take a fresh high-cardinality value per line.
const HIGH_FIELDS: [(&str, HighKind); 6] = [
    ("request_id", HighKind::Hex32),
    ("trace_id", HighKind::Hex32),
    ("path", HighKind::Path),
    ("user_id", HighKind::UserId),
    ("duration_ms", HighKind::Millis),
    ("response_bytes", HighKind::Bytes),
];
pub const HIGH_FIELD_COUNT: usize = HIGH_FIELDS.len();

/// The app field pool: constant, per-line enum and per-line high-cardinality.
pub const FIELD_POOL: usize = CONSTANT_FIELDS.len() + ENUM_FIELDS.len() + HIGH_FIELDS.len();

/// Fields each app draws from the pool, inclusive.
pub const APP_FIELDS: (usize, usize) = (22, 32);

/// Per-line enum fields an app with `n` fields draws, and as many
/// high-cardinality fields: 10 percent each, rounded half up.
pub fn per_line_fields_of_each_kind(n: usize) -> usize {
    (n + 5) / 10
}

/// (text, number, weight) of each level.
const CLUSTER_LEVELS: [(&str, i32, u64); 4] = [
    ("debug", 5, 10),
    ("info", 9, 80),
    ("warning", 13, 7),
    ("error", 17, 3),
];

#[derive(Clone, Copy)]
enum LineField {
    Enum(&'static str, &'static [&'static str]),
    High(&'static str, HighKind),
}

impl LineField {
    fn value(self, rng: &mut Rng, vocab: &[String]) -> KeyValue {
        match self {
            LineField::Enum(key, values) => str_kv(
                key,
                values[rng.below(values.len() as u64) as usize].to_string(),
            ),
            LineField::High(key, HighKind::Hex32) => {
                str_kv(key, format!("{:016x}{:016x}", rng.next(), rng.next()))
            }
            LineField::High(key, HighKind::Path) => str_kv(
                key,
                format!(
                    "/api/v{}/{}/{}",
                    1 + rng.below(3),
                    vocab[rng.below(vocab.len() as u64) as usize],
                    rng.below(100_000)
                ),
            ),
            LineField::High(key, HighKind::UserId) => {
                str_kv(key, format!("user-{:06}", rng.below(1_000_000)))
            }
            LineField::High(key, HighKind::Millis) => int_kv(key, rng.below(30_000) as i64),
            LineField::High(key, HighKind::Bytes) => int_kv(key, rng.below(2_000_000) as i64),
        }
    }
}

struct Host {
    name: String,
    fields: Vec<KeyValue>,
}

struct App {
    name: String,
    constants: Vec<KeyValue>,
    per_line: Vec<LineField>,
}

struct Fleet {
    hosts: Vec<Host>,
    apps: Vec<App>,
}

/// A lowercase alphanumeric value of 2 to 16 characters.
fn short_value(rng: &mut Rng) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let len = 2 + rng.below(15) as usize;
    (0..len)
        .map(|_| ALPHABET[rng.below(ALPHABET.len() as u64) as usize] as char)
        .collect()
}

/// A name of `word` plus an index, distinct from every name already taken.
fn unique_name(
    rng: &mut Rng,
    words: &[&str],
    index_below: u64,
    two_digits: bool,
    taken: &mut HashSet<String>,
) -> String {
    loop {
        let word = words[rng.below(words.len() as u64) as usize];
        let index = rng.below(index_below);
        let name = if two_digits {
            format!("{word}{index:02}")
        } else {
            format!("{word}{index}")
        };
        if taken.insert(name.clone()) {
            return name;
        }
    }
}

/// `k` distinct indices below `n`, in draw order.
fn pick_distinct(rng: &mut Rng, n: usize, k: usize) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..n).collect();
    for i in 0..k {
        let j = i + rng.below((n - i) as u64) as usize;
        idx.swap(i, j);
    }
    idx.truncate(k);
    idx
}

impl Fleet {
    fn new(seed: u64, hosts: usize, apps: usize) -> anyhow::Result<Fleet> {
        if hosts > HOST_WORDS.len() * 100 || apps > APP_WORDS.len() * 10 {
            bail!(
                "at most {} hosts and {} apps",
                HOST_WORDS.len() * 100,
                APP_WORDS.len() * 10
            );
        }
        let mut rng = Rng::new(seed, 2 << 40);
        let mut taken = HashSet::new();
        let hosts = (0..hosts)
            .map(|_| {
                let name = unique_name(&mut rng, &HOST_WORDS, 100, true, &mut taken);
                let mut pick = |key: &str, values: &[&str]| {
                    str_kv(
                        key,
                        values[rng.below(values.len() as u64) as usize].to_string(),
                    )
                };
                let fields = vec![
                    pick("zone", &ZONES),
                    pick("instance_type", &INSTANCE_TYPES),
                    pick("os_image", &OS_IMAGES),
                ];
                Host { name, fields }
            })
            .collect();
        // Each constant field's choices, shared by every app: 2 to 10 values.
        let choices: Vec<Vec<any_value::Value>> = CONSTANT_FIELDS
            .iter()
            .map(|key| {
                let n = 2 + rng.below(9);
                (0..n)
                    .map(|_| {
                        if *key == CONSTANT_INT_FIELD {
                            any_value::Value::IntValue(1 + rng.below(12) as i64)
                        } else {
                            any_value::Value::StringValue(short_value(&mut rng))
                        }
                    })
                    .collect()
            })
            .collect();
        let apps = (0..apps)
            .map(|_| {
                let name = unique_name(&mut rng, &APP_WORDS, 10, false, &mut taken);
                let n = APP_FIELDS.0 + rng.below((APP_FIELDS.1 - APP_FIELDS.0 + 1) as u64) as usize;
                let k = per_line_fields_of_each_kind(n);
                let constants = pick_distinct(&mut rng, CONSTANT_FIELDS.len(), n - 2 * k)
                    .into_iter()
                    .map(|f| {
                        let options = &choices[f];
                        let v = options[rng.below(options.len() as u64) as usize].clone();
                        kv(CONSTANT_FIELDS[f], v)
                    })
                    .collect();
                let mut per_line: Vec<LineField> = pick_distinct(&mut rng, ENUM_FIELDS.len(), k)
                    .into_iter()
                    .map(|f| LineField::Enum(ENUM_FIELDS[f].0, ENUM_FIELDS[f].1))
                    .collect();
                per_line.extend(
                    pick_distinct(&mut rng, HIGH_FIELDS.len(), k)
                        .into_iter()
                        .map(|f| LineField::High(HIGH_FIELDS[f].0, HIGH_FIELDS[f].1)),
                );
                App {
                    name,
                    constants,
                    per_line,
                }
            })
            .collect();
        Ok(Fleet { hosts, apps })
    }
}

/// One cluster-shape request: each line's (host, app) drawn over the whole
/// fleet, then the lines grouped into one `ResourceLogs` per stream present,
/// in order of first appearance.
fn cluster_request(
    config: &FixtureConfig,
    i: usize,
    fleet: &Fleet,
    vocab: &[String],
) -> (ExportLogsServiceRequest, Vec<usize>) {
    let lines_total = config.lines().max(1) as i64;
    let step_ns = (config.ts_span_ns / lines_total).max(1);
    let draw_over = config.stream_subset.unwrap_or(config.streams) as u64;
    let level_weights: u64 = CLUSTER_LEVELS.iter().map(|l| l.2).sum();
    let mut rng = Rng::new(config.seed, 1 << 40 | i as u64);
    let mut groups: Vec<(usize, Vec<LogRecord>)> = Vec::new();
    let mut group_of: HashMap<usize, usize> = HashMap::new();
    for k in 0..config.records_per_request {
        let slot = rng.below(draw_over) as usize;
        let host = &fleet.hosts[slot / config.apps];
        let app = &fleet.apps[slot % config.apps];
        let line = (i * config.records_per_request + k) as i64;
        let ts = config.base_ts_ns + line * step_ns;
        let mut pick = rng.below(level_weights);
        let mut level = CLUSTER_LEVELS[0];
        for l in CLUSTER_LEVELS {
            if pick < l.2 {
                level = l;
                break;
            }
            pick -= l.2;
        }
        let mut attributes =
            Vec::with_capacity(host.fields.len() + app.constants.len() + app.per_line.len());
        attributes.extend(host.fields.iter().cloned());
        attributes.extend(app.constants.iter().cloned());
        for f in &app.per_line {
            attributes.push(f.value(&mut rng, vocab));
        }
        let record = LogRecord {
            time_unix_nano: ts as u64,
            observed_time_unix_nano: if config.observed_time { ts as u64 } else { 0 },
            severity_number: level.1,
            severity_text: level.0.to_string(),
            body: Some(AnyValue {
                value: Some(any_value::Value::StringValue(body_text(
                    &mut rng,
                    vocab,
                    CLUSTER_BODY_MIN_BYTES,
                    CLUSTER_BODY_MAX_BYTES,
                ))),
            }),
            attributes,
            ..Default::default()
        };
        if config.resource_logs_per_record {
            groups.push((slot, vec![record]));
            continue;
        }
        match group_of.get(&slot) {
            Some(&g) => groups[g].1.push(record),
            None => {
                group_of.insert(slot, groups.len());
                groups.push((slot, vec![record]));
            }
        }
    }
    let mut slots = Vec::with_capacity(groups.len());
    let resource_logs = groups
        .into_iter()
        .map(|(slot, log_records)| {
            slots.push(slot);
            let host = &fleet.hosts[slot / config.apps];
            let app = &fleet.apps[slot % config.apps];
            ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![
                        str_kv("host.name", host.name.clone()),
                        str_kv("service.name", app.name.clone()),
                    ],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records,
                    ..Default::default()
                }],
                ..Default::default()
            }
        })
        .collect();
    slots.sort_unstable();
    slots.dedup();
    (ExportLogsServiceRequest { resource_logs }, slots)
}

/// What the request builder needs besides the config, per shape.
enum Streams {
    Grouped(Vec<StreamShape>),
    Cluster(Fleet),
}

impl Fixture {
    pub fn build(config: &FixtureConfig, builds: &FixtureBuilds) -> anyhow::Result<Fixture> {
        config.validate()?;
        builds.0.fetch_add(1, Ordering::SeqCst);
        let streams = match config.shape {
            RequestShape::Grouped => Streams::Grouped(grouped_shapes(config)?),
            RequestShape::Cluster => {
                Streams::Cluster(Fleet::new(config.seed, config.hosts, config.apps)?)
            }
        };
        let vocab = vocabulary(config.seed);
        let threads = std::thread::available_parallelism()
            .map_or(1, |n| n.get())
            .min(config.requests);
        let chunk = config.requests.div_ceil(threads);
        let mut bodies: Vec<Bytes> = Vec::with_capacity(config.requests);
        type Built = anyhow::Result<Vec<(Bytes, RequestStats)>>;
        let built: Vec<Built> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    let streams = &streams;
                    let vocab = &vocab;
                    s.spawn(move || {
                        let start = t * chunk;
                        let end = ((t + 1) * chunk).min(config.requests);
                        (start..end)
                            .map(|i| request_body(config, i, streams, vocab))
                            .collect::<Built>()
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
        let mut stats = FixtureStats::default();
        let mut present = HashSet::new();
        for part in built {
            for (body, request) in part? {
                present.extend(request.slots.iter().copied());
                stats.add(request);
                bodies.push(body);
            }
        }
        stats.streams_present = present.len();
        Ok(Fixture {
            config: config.clone(),
            lines: vec![config.records_per_request; config.requests],
            bodies,
            stats,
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

    /// Request `i` with an array value added to its first record's
    /// attributes, encoded as sent. The direct-decode walker bails on it
    /// (`structured_value`) and the row path stores it. Test hook for a
    /// forced fallback.
    pub fn body_with_array_attribute(&self, i: usize) -> anyhow::Result<Bytes> {
        let mut req = self.decode_request(i)?;
        let record = req
            .resource_logs
            .first_mut()
            .and_then(|rl| rl.scope_logs.first_mut())
            .and_then(|sl| sl.log_records.first_mut())
            .ok_or_else(|| anyhow!("request {i} has no records"))?;
        record.attributes.push(kv(
            "forced_fallback",
            any_value::Value::ArrayValue(opentelemetry_proto::tonic::common::v1::ArrayValue {
                values: vec![AnyValue {
                    value: Some(any_value::Value::IntValue(1)),
                }],
            }),
        ));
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
    streams: &Streams,
    vocab: &[String],
) -> anyhow::Result<(Bytes, RequestStats)> {
    let (req, slots) = match streams {
        Streams::Grouped(shapes) => (
            grouped_request(config, i, shapes, vocab),
            request_slots(config, i),
        ),
        Streams::Cluster(fleet) => cluster_request(config, i, fleet, vocab),
    };
    let body = encode_body(config.gzip, &req)?;
    let stats = request_stats(&req, slots, &body);
    Ok((body, stats))
}

fn grouped_request(
    config: &FixtureConfig,
    i: usize,
    shapes: &[StreamShape],
    vocab: &[String],
) -> ExportLogsServiceRequest {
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
                    value: Some(any_value::Value::StringValue(body_text(
                        &mut rng,
                        vocab,
                        BODY_MIN_BYTES,
                        BODY_MAX_BYTES,
                    ))),
                }),
                attributes,
                ..Default::default()
            });
        }
        resource_logs_out.push(resource_logs(shape, records));
    }
    ExportLogsServiceRequest {
        resource_logs: resource_logs_out,
    }
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// `strict` ingest-mode header: a durable ack per request.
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
    /// Send request 0 with an array attribute value the direct-decode walker
    /// bails on.
    pub array_attribute_in_first_request: bool,
}

#[derive(Clone, Debug)]
pub struct RunConfig {
    pub clients: usize,
    pub mode: Mode,
    pub declare_typed_columns: bool,
    /// Overrides `IngestConfig::max_flush_delay`; every other flush setting
    /// is the server default.
    pub max_flush_delay: Option<Duration>,
    /// Overrides `IngestConfig::target_bytes` on the log router only.
    pub target_bytes: Option<usize>,
    /// Ceiling of the shared ingest byte budget; `None` or zero leaves it
    /// unlimited.
    pub max_ingest_buffer_bytes: Option<u64>,
    pub rows_per_object_band: (f64, f64),
    /// Whether the caller passed the band explicitly; `validate` decides on
    /// this, not on the band's value.
    pub rows_per_object_band_given: bool,
    /// Requests the single-thread replay decodes, projects and normalizes.
    pub replay_requests: usize,
    /// `--logs-direct-decode`: the gateway state's logs handler walks each
    /// request straight into columnar pieces.
    pub direct_decode: bool,
    /// For a byte comparison only: the log router on a pinned clock and a
    /// seeded writer id source, as ravel-server's direct-decode differential
    /// test builds it. `None` is the server's `SystemClock` and OS entropy.
    pub pinned_writer: Option<PinnedWriter>,
    /// Overrides the shape's `cpu_tasks` remainder band, in µs per line.
    pub cpu_remainder_band: Option<(f64, f64)>,
    /// Overrides the write gate's permit count (default: the host's
    /// derivation from its cores).
    pub write_permits: Option<usize>,
    /// Overrides the write gate's inline floor in bytes (default: the
    /// server's 1 MiB).
    pub write_inline_floor_bytes: Option<u64>,
    /// Called around the process CPU reads of the timed window.
    pub probe: Option<Arc<dyn WindowProbe>>,
    pub hooks: TestHooks,
}

/// A caller's hook on the timed window: `start` runs just before the first
/// process CPU read and `end` just after the last, so a profiler or counter
/// the caller starts and stops there covers the same span as the process CPU
/// figure.
pub trait WindowProbe: Send + Sync + std::fmt::Debug {
    fn start(&self);
    fn end(&self);
}

/// A log router clock reading and writer id seed that two runs share, so
/// the same records cut into the same flushes store the same object bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PinnedWriter {
    pub clock_ns: i64,
    pub rng_seed: u64,
}

struct PinnedClock(i64);

impl ravel_ingest::Clock for PinnedClock {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

impl Default for RunConfig {
    fn default() -> Self {
        RunConfig {
            clients: 32,
            mode: Mode::Strict,
            declare_typed_columns: false,
            max_flush_delay: None,
            target_bytes: None,
            max_ingest_buffer_bytes: None,
            rows_per_object_band: RequestShape::Cluster.rows_per_object_band(),
            rows_per_object_band_given: false,
            replay_requests: 200,
            direct_decode: false,
            pinned_writer: None,
            cpu_remainder_band: None,
            write_permits: None,
            write_inline_floor_bytes: None,
            probe: None,
            hooks: TestHooks::default(),
        }
    }
}

/// A `RunConfig` combination the bench refuses to run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunConfigError {
    /// `target_bytes` is set while the rows-per-object band is still the
    /// shape default, which is stated against `DEFAULT_TARGET_BYTES`.
    TargetBytesWithDefaultBand { target_bytes: usize },
    /// `target_bytes` is zero, which would seal whatever is buffered on every
    /// flush tick.
    ZeroTargetBytes,
}

impl std::fmt::Display for RunConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunConfigError::TargetBytesWithDefaultBand { target_bytes } => write!(
                f,
                "--target-bytes {target_bytes} needs an explicit --rows-per-object-band: the \
                 default band is stated against 8 MiB"
            ),
            RunConfigError::ZeroTargetBytes => write!(f, "--target-bytes must be non-zero"),
        }
    }
}

impl std::error::Error for RunConfigError {}

impl RunConfig {
    /// Refuses a zero `target_bytes`, and a `target_bytes` override whose
    /// rows-per-object band was not given explicitly.
    pub fn validate(&self) -> Result<(), RunConfigError> {
        if let Some(target_bytes) = self.target_bytes {
            if target_bytes == 0 {
                return Err(RunConfigError::ZeroTargetBytes);
            }
            if !self.rows_per_object_band_given {
                return Err(RunConfigError::TargetBytesWithDefaultBand { target_bytes });
            }
        }
        Ok(())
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

fn budget_limit(cfg: &RunConfig) -> IngestByteBudgetLimit {
    match cfg.max_ingest_buffer_bytes {
        Some(n) if n > 0 => IngestByteBudgetLimit::Bounded(n),
        _ => IngestByteBudgetLimit::Unlimited,
    }
}

fn ingest_config(cfg: &RunConfig) -> anyhow::Result<IngestConfig> {
    let mut config = IngestConfig::default();
    if let Some(delay) = cfg.max_flush_delay {
        config.max_flush_delay = delay;
    }
    if let Some(target) = cfg.target_bytes {
        config.target_bytes = target;
    }
    config
        .validate()
        .map_err(|e| anyhow!("ingest config: {e:?}"))?;
    Ok(config)
}

/// Gateway state built as `ravel_server::start` builds it for logs: default
/// ingest config, the write gate at `permits`, no admission limit. The one byte
/// budget, shared by the three routers and the gateway state, is returned
/// for the readout. `direct` is `--logs-direct-decode`, set where `start`
/// sets it: on the one `NormalizeRejectMetrics` every surface and `/metrics`
/// share, which is returned for the direct-decode counters.
fn gateway_state(
    store: Arc<dyn ObjectStoreBackend>,
    config: IngestConfig,
    limit: IngestByteBudgetLimit,
    direct: DirectDecode,
    pinned: Option<PinnedWriter>,
    permits: CpuGatePermits,
) -> (
    Arc<GatewayState>,
    Arc<LogIngestRouter>,
    Arc<IngestByteBudget>,
    Arc<NormalizeRejectMetrics>,
) {
    let gate = CpuGates::new(permits).write;
    let budget = IngestByteBudget::shared(limit);
    let metrics_router = IngestRouter::new(
        IngestConfig::default(),
        store.clone(),
        Signal::Metrics,
        Arc::new(SystemClock),
        Arc::new(PendingAckBudget::new(0)),
    )
    .with_budget(budget.clone())
    .with_write_gate(gate.clone());
    let log_router = match pinned {
        None => LogIngestRouter::new(
            config,
            store.clone(),
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ),
        Some(p) => LogIngestRouter::with_rng(
            config,
            store.clone(),
            Arc::new(PinnedClock(p.clock_ns)),
            Arc::new(IndexedFieldsOverlay::new(Arc::new(NoIndexedFields))),
            Arc::new(ravel_commit::rng::SeededRng::new(p.rng_seed)),
            Arc::new(PendingAckBudget::new(0)),
        ),
    };
    let log_router = Arc::new(
        log_router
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
    let normalize_metrics = Arc::new(NormalizeRejectMetrics::with_logs_direct_decode(direct));
    let state = Arc::new(GatewayState {
        tenant_resolver: Arc::new(FixedTenant),
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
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
            normalize_metrics: normalize_metrics.clone(),
            budget: budget.clone(),
            ipcrypt: IpcryptPolicy::disabled(),
        },
        admission,
        budget: budget.clone(),
        ingest_concurrency: IngestConcurrencyController::shared(IngestConcurrencyLimit::Unlimited),
        ingest_byte_metrics: Arc::new(IngestByteMetrics::new()),
        write_gate: Some(gate),
    });
    (state, log_router, budget, normalize_metrics)
}

/// The direct-decode counters as `/metrics` renders them
/// (`render_logs_direct_decode_families`): read from the same
/// `LogsDirectDecode` the renderer reads, every fallback reason in render
/// order, zeros included.
fn direct_decode_counters(metrics: &NormalizeRejectMetrics) -> (u64, Vec<(&'static str, u64)>) {
    let direct = metrics.logs_direct();
    let fallbacks = FallbackReason::all()
        .map(|reason| (reason.as_str(), direct.fallbacks(reason)))
        .collect();
    (direct.direct_requests(), fallbacks)
}

async fn declare_typed_columns(
    store: &dyn ObjectStoreBackend,
    shape: RequestShape,
) -> anyhow::Result<()> {
    let column = |key: &str, ty| DeclaredTypedColumn {
        key: key.to_string(),
        ty,
    };
    let columns = match shape {
        RequestShape::Grouped => vec![
            column(DECLARED_I64_KEY, DeclaredColumnType::I64),
            column(DECLARED_BOOL_KEY, DeclaredColumnType::Bool),
        ],
        RequestShape::Cluster => CLUSTER_DECLARED_I64_KEYS
            .iter()
            .map(|key| column(key, DeclaredColumnType::I64))
            .collect(),
    };
    let config = TenantConfig {
        typed_attr_columns: Some(columns),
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
    /// `LogIngestRouter::stage_timings().cpu_snapshot()`, thread CPU summed
    /// over every sample, in place on the threads that did the work.
    InPlaceCpu,
    /// This harness reading the thread CPU clock around every poll of each
    /// request future, summed over all client tasks. Needs no feature.
    HandlerPoll,
    NotAvailable(&'static str),
}

impl Source {
    fn name(&self) -> &'static str {
        match self {
            Source::StageClock => "existing stage clock (stage-timing)",
            Source::FlushPhase => "existing flush-phase histogram",
            Source::Replay => "bench wrapper around a public call (replay)",
            Source::InPlaceCpu => "in-place CPU clock (stage-timing)",
            Source::HandlerPoll => "bench poll clock around each request future",
            Source::NotAvailable(_) => "not available",
        }
    }

    pub fn clock(&self) -> &'static str {
        match self {
            Source::StageClock | Source::FlushPhase => "wall",
            Source::Replay | Source::InPlaceCpu | Source::HandlerPoll => "thread_cpu",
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
    /// Bytes hashed, on the BLAKE3 caller rows only.
    pub input_bytes: Option<u64>,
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
pub const EXPECTED_STAGES: [&str; 43] = [
    "request_decode",
    "projection",
    "normalize",
    "stream_admission",
    "handler_poll_cpu",
    "admit",
    "route",
    "buffer_merge",
    "buffer_merge_cpu",
    "declared_stats_fold",
    "declared_stats_fold_cpu",
    "flush_permit_wait",
    "flush_resolve",
    "encode",
    "encode_bloom",
    "flush_encode_phase",
    "content_hash",
    "content_hash_cpu",
    "blake3_bloom_keys",
    "blake3_stream_id",
    "blake3_tenant_hash",
    "put",
    "put_cpu",
    "commit_build",
    "commit_build_cpu",
    "commit_publish",
    "commit_publish_cpu",
    "flush_total",
    "shard_actor_cpu",
    "flush_task_cpu",
    "encode_job_cpu",
    "page_tasks_cpu",
    "encode_row_sort_cpu",
    "encode_pivot_cpu",
    "enc_sort_group_cpu",
    "enc_column_build_cpu",
    "enc_page_encode_cpu",
    "enc_group_layout_cpu",
    "enc_section_zstd_cpu",
    "enc_bloom_cpu",
    "enc_postings_cpu",
    "enc_skip_key_idx_cpu",
    "enc_framing_cpu",
];

/// Each in-place CPU row, the `LogCpuStage` name it reads and its note, one
/// per stage.
pub const CPU_STAGE_ROWS: [(&str, &str, &str); 21] = [
    (
        "shard_actor_cpu",
        "shard_actor",
        "every poll of the shard actor task",
    ),
    (
        "flush_task_cpu",
        "flush_task",
        "every poll of a flush task, encode job carved out",
    ),
    (
        "encode_job_cpu",
        "encode_job",
        "the encode job closure, content hash included",
    ),
    (
        "page_tasks_cpu",
        "page_tasks",
        "page encode jobs run off the encode job's thread",
    ),
    (
        "buffer_merge_cpu",
        "buffer_merge",
        "nested in shard_actor_cpu",
    ),
    (
        "encode_row_sort_cpu",
        "encode_row_sort",
        "nested in encode_job_cpu",
    ),
    (
        "encode_pivot_cpu",
        "encode_pivot",
        "nested in encode_job_cpu, row sort excluded",
    ),
    (
        "declared_stats_fold_cpu",
        "declared_stats_fold",
        "nested in encode_job_cpu; typed columns only",
    ),
    (
        "content_hash_cpu",
        "content_hash",
        "nested in encode_job_cpu, blake3",
    ),
    (
        "put_cpu",
        "put",
        "nested in flush_task_cpu, every poll of the PUT",
    ),
    (
        "commit_build_cpu",
        "commit_build",
        "nested in flush_task_cpu",
    ),
    (
        "commit_publish_cpu",
        "commit_publish",
        "nested in flush_task_cpu, every poll of the PUT",
    ),
    (
        "enc_sort_group_cpu",
        "enc_sort_group",
        "nested in encode_job_cpu, writer section",
    ),
    (
        "enc_column_build_cpu",
        "enc_column_build",
        "nested in encode_job_cpu, writer section",
    ),
    (
        "enc_page_encode_cpu",
        "enc_page_encode",
        "nested in encode_job_cpu, writer section",
    ),
    (
        "enc_group_layout_cpu",
        "enc_group_layout",
        "nested in encode_job_cpu, writer section",
    ),
    (
        "enc_section_zstd_cpu",
        "enc_section_zstd",
        "nested in encode_job_cpu, writer section",
    ),
    (
        "enc_bloom_cpu",
        "enc_bloom",
        "nested in encode_job_cpu, writer section",
    ),
    (
        "enc_postings_cpu",
        "enc_postings",
        "nested in encode_job_cpu, writer section",
    ),
    (
        "enc_skip_key_idx_cpu",
        "enc_skip_key_idx",
        "nested in encode_job_cpu, writer section",
    ),
    (
        "enc_framing_cpu",
        "enc_framing",
        "nested in encode_job_cpu, writer section",
    ),
];

/// The rows that read zero samples in a run without typed attribute columns:
/// the declared-statistics fold records only for a tenant that has them.
/// `page_tasks_cpu` may also read zero where no flush reached the write
/// gate's page tasks; the `cpu_tasks` check, not the stage check, requires
/// its samples.
const FOLD_ROWS: [&str; 2] = ["declared_stats_fold", "declared_stats_fold_cpu"];

/// The rows the row pivot records. The direct decode hands the encode job
/// columnar pieces, so a run with `--direct-decode` has no pivot to time.
const DIRECT_PIVOT_ROWS: [&str; 2] = ["encode_row_sort_cpu", "encode_pivot_cpu"];

/// The replay rows of the callers that hash small inputs with BLAKE3. Each
/// is work already inside another row (`enc_bloom_cpu`, `normalize` and the
/// router's part of `handler_poll_cpu`), so none enters an account.
pub const BLAKE3_CALLER_ROWS: [&str; 3] = [
    "blake3_bloom_keys",
    "blake3_stream_id",
    "blake3_tenant_hash",
];

/// The four task rows besides `handler_poll_cpu`, plus it: the rows of the
/// `cpu_tasks` account.
pub const CPU_TASK_ROWS: [&str; 5] = [
    "handler_poll_cpu",
    "shard_actor_cpu",
    "flush_task_cpu",
    "encode_job_cpu",
    "page_tasks_cpu",
];

/// The rows nested in `encode_job_cpu`, summed against it.
pub const ENCODE_JOB_ROWS: [&str; 13] = [
    "encode_row_sort_cpu",
    "encode_pivot_cpu",
    "declared_stats_fold_cpu",
    "enc_sort_group_cpu",
    "enc_column_build_cpu",
    "enc_page_encode_cpu",
    "enc_group_layout_cpu",
    "enc_section_zstd_cpu",
    "enc_bloom_cpu",
    "enc_postings_cpu",
    "enc_skip_key_idx_cpu",
    "enc_framing_cpu",
    "content_hash_cpu",
];

/// The replay rows, summed against `handler_poll_cpu`.
pub const HANDLER_ACCOUNT_ROWS: [&str; 4] = [
    "request_decode",
    "projection",
    "normalize",
    "stream_admission",
];

#[derive(Clone, Debug)]
pub struct RunReport {
    pub mode: Mode,
    pub gzip: bool,
    pub declare_typed_columns: bool,
    pub max_flush_delay_ms: u64,
    /// Whether the run overrode the flush delay (`--flush-delay-ms`).
    pub flush_delay_set: bool,
    /// The log router's `IngestConfig::target_bytes` for the run.
    pub target_bytes: usize,
    /// The byte budget ceiling; `None` when unlimited.
    pub budget_limit_bytes: Option<u64>,
    /// The log router's per-buffer memory backstop, as
    /// `ravel_ingest::buffer_memory_backstop_bytes` resolves it for this run's
    /// config and budget; a number for an unlimited budget too.
    pub backstop_bytes: usize,
    /// Write gate permits the run used.
    pub write_permits: usize,
    /// Write gate inline floor in bytes the run used.
    pub write_inline_floor_bytes: u64,
    /// Highest estimated in-flight bytes the shared budget held.
    pub budget_peak_bytes: u64,
    /// Requests the shared budget shed at its ceiling.
    pub budget_sheds: u64,
    pub clients: usize,
    pub requests: usize,
    pub http_failures: usize,
    pub lines_sent: u64,
    pub lines_stored: u64,
    pub objects_written: u64,
    pub shape: RequestShape,
    pub fixture_stats: FixtureStats,
    pub bands: ShapeBands,
    /// Distinct streams the fixture drew, the streams a run should store.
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
    /// Whether this build carried the in-place CPU clock.
    pub stage_timing: bool,
    /// The `cpu_tasks` remainder band in µs per line: the run's override, else
    /// the shape's; `None` leaves the check not evaluated.
    pub cpu_remainder_band: Option<(f64, f64)>,
    /// Whether `--cpu-remainder-band` set `cpu_remainder_band`, as opposed to
    /// the shape's own band.
    pub cpu_remainder_band_given: bool,
    /// The fixture's seed.
    pub seed: u64,
    /// Whether the run overrode `target_bytes` (`--target-bytes`).
    pub target_bytes_set: bool,
    /// Whether the run overrode the write gate's permit count.
    pub write_permits_set: bool,
    /// Whether the run overrode the write gate's inline floor.
    pub write_inline_floor_set: bool,
    pub rows_per_object_band: (f64, f64),
    pub loadavg_before: String,
    pub loadavg_after: String,
    /// Whether the gateway state ran with `--logs-direct-decode` on.
    pub direct_decode: bool,
    /// `ravel_ingest_logs_direct_decode_requests_total` after the run.
    pub direct_requests: u64,
    /// `ravel_ingest_logs_direct_decode_fallbacks_total` by `reason` after the
    /// run, every reason `/metrics` renders, zeros included.
    pub direct_fallbacks: Vec<(&'static str, u64)>,
    /// blake3 of every stored data object, per shard, sorted.
    pub object_hashes: Vec<Vec<[u8; 32]>>,
}

impl RunReport {
    pub fn direct_fallbacks_total(&self) -> u64 {
        self.direct_fallbacks.iter().map(|(_, n)| n).sum()
    }

    /// The count under one fallback reason label; `None` when `/metrics`
    /// renders no such reason.
    pub fn direct_fallbacks_for(&self, reason: &str) -> Option<u64> {
        self.direct_fallbacks
            .iter()
            .find(|(r, _)| *r == reason)
            .map(|(_, n)| *n)
    }

    pub fn cpu_us_per_line(&self) -> f64 {
        self.process_cpu_ns as f64 / self.lines_sent.max(1) as f64 / 1_000.0
    }

    pub fn wall_us_per_line(&self) -> f64 {
        self.wall_ns as f64 / self.lines_sent.max(1) as f64 / 1_000.0
    }

    pub fn rows_per_object(&self) -> f64 {
        self.lines_stored as f64 / self.objects_written.max(1) as f64
    }

    /// The measured stage with the largest per-line figure. Left out: the
    /// nested stage `encode_bloom`, the `flush_total` envelope, the nested
    /// `BLAKE3_CALLER_ROWS`, and every `*_cpu` row (the task rows, which are envelopes, and the rows nested
    /// in them), so the ranking covers the stage set earlier reports ranked.
    pub fn largest_stage(&self) -> Option<&StageFigure> {
        self.stages
            .iter()
            .filter(|s| !matches!(s.name, "encode_bloom" | "flush_total"))
            .filter(|s| !s.name.ends_with("_cpu") && !BLAKE3_CALLER_ROWS.contains(&s.name))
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
    cfg.validate()?;
    let ingest = ingest_config(cfg)?;
    let target_bytes = ingest.target_bytes;
    let backstop_bytes = buffer_memory_backstop_bytes(&ingest, budget_limit(cfg));
    let max_flush_delay_ms = ingest.max_flush_delay.as_millis() as u64;
    let mut bodies = fixture.bodies.clone();
    if cfg.hooks.drop_one_line {
        bodies[0] = fixture.body_without_last_line(0)?;
    }
    if cfg.hooks.array_attribute_in_first_request {
        bodies[0] = fixture.body_with_array_attribute(0)?;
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
    let stages = stage_figures(&timed, &replay, fixture);
    Ok(RunReport {
        mode: cfg.mode,
        gzip: fixture.config.gzip,
        declare_typed_columns: cfg.declare_typed_columns,
        max_flush_delay_ms,
        flush_delay_set: cfg.max_flush_delay.is_some(),
        target_bytes,
        budget_limit_bytes: timed.budget_limit_bytes,
        backstop_bytes,
        write_permits: timed.write_permits,
        write_inline_floor_bytes: timed.write_inline_floor_bytes,
        budget_peak_bytes: timed.budget_peak_bytes,
        budget_sheds: timed.budget_sheds,
        clients: cfg.clients,
        requests: fixture.bodies.len(),
        http_failures: timed.http_failures,
        lines_sent,
        lines_stored: timed.readback.lines,
        objects_written: timed.readback.objects,
        shape: fixture.config.shape,
        fixture_stats: fixture.stats.clone(),
        bands: fixture.config.bands,
        streams_configured: fixture.stats.streams_present,
        streams_stored: timed.readback.streams,
        streams_per_shard: timed.readback.streams_per_shard.clone(),
        shards_configured: fixture.config.shards,
        router_shards: timed.router_shards,
        shards_with_data: timed.readback.shards_with_data,
        process_cpu_ns: timed.process_cpu_ns,
        wall_ns: timed.wall_ns,
        fixture_builds_in_timed_region: timed.fixture_builds_in_timed_region,
        stages,
        stage_timing: cfg!(feature = "stage-timing"),
        cpu_remainder_band: cfg
            .cpu_remainder_band
            .or(fixture.config.bands.cpu_remainder_us_per_line),
        cpu_remainder_band_given: cfg.cpu_remainder_band.is_some(),
        seed: fixture.config.seed,
        target_bytes_set: cfg.target_bytes.is_some(),
        write_permits_set: cfg.write_permits.is_some(),
        write_inline_floor_set: cfg.write_inline_floor_bytes.is_some(),
        rows_per_object_band: cfg.rows_per_object_band,
        loadavg_before,
        loadavg_after,
        direct_decode: cfg.direct_decode,
        direct_requests: timed.direct_requests,
        direct_fallbacks: timed.direct_fallbacks,
        object_hashes: timed.readback.object_hashes,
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
    /// blake3 of every data object, per shard, sorted.
    object_hashes: Vec<Vec<[u8; 32]>>,
}

#[derive(Default)]
struct StageClockTotals {
    /// (samples, total_ns) by stage name.
    by_name: Vec<(&'static str, u64, u64)>,
    /// (samples, thread-CPU total_ns) by `LogCpuStage` name; a stage that
    /// recorded nothing reads (0, 0).
    cpu_by_name: Vec<(&'static str, u64, u64)>,
    /// (keys, token bytes) every flush's block blooms hashed.
    bloom_keys: (u64, u64),
}

impl StageClockTotals {
    fn get(&self, name: &str) -> Option<(u64, u64)> {
        self.by_name
            .iter()
            .find(|(n, _, _)| *n == name)
            .map(|(_, s, t)| (*s, *t))
    }

    fn get_cpu(&self, name: &str) -> Option<(u64, u64)> {
        self.cpu_by_name
            .iter()
            .find(|(n, _, _)| *n == name)
            .map(|(_, s, t)| (*s, *t))
    }
}

struct Timed {
    write_permits: usize,
    write_inline_floor_bytes: u64,
    http_failures: usize,
    process_cpu_ns: u64,
    wall_ns: u64,
    fixture_builds_in_timed_region: u64,
    router_shards: u32,
    readback: Readback,
    budget_limit_bytes: Option<u64>,
    budget_peak_bytes: u64,
    budget_sheds: u64,
    stage_clock: Option<StageClockTotals>,
    /// (samples, sum_ns) by flush phase.
    flush_phases: Vec<(FlushPhase, u64, u64)>,
    direct_requests: u64,
    direct_fallbacks: Vec<(&'static str, u64)>,
    /// (polls, thread CPU ns) over every request future.
    handler_poll: (u64, u64),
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
        declare_typed_columns(store.as_ref(), fixture.config.shape).await?;
    }
    let limit = budget_limit(cfg);
    let direct = if cfg.direct_decode {
        DirectDecode::On
    } else {
        DirectDecode::Off
    };
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let mut permits = CpuGatePermits::derive(cores);
    if let Some(write) = cfg.write_permits {
        permits.write = write;
    }
    if let Some(floor) = cfg.write_inline_floor_bytes {
        permits.write_inline_floor_bytes = floor;
    }
    let (state, router, budget, normalize_metrics) = gateway_state(
        store.clone(),
        ingest,
        limit,
        direct,
        cfg.pinned_writer,
        permits,
    );
    let app = ravel_server::otlp_http::router(state);
    let next = Arc::new(AtomicUsize::new(0));
    let failures = Arc::new(AtomicUsize::new(0));
    let poll_clock = Arc::new(PollClock::default());
    let gzip = fixture.config.gzip;
    let mode = cfg.mode;

    let builds_before = builds.count();
    if let Some(probe) = &cfg.probe {
        probe.start();
    }
    let cpu_before = process_cpu_ns();
    let started = Instant::now();
    let mut clients = Vec::with_capacity(cfg.clients.max(1));
    for _ in 0..cfg.clients.max(1) {
        let app = app.clone();
        let bodies = bodies.clone();
        let next = next.clone();
        let failures = failures.clone();
        let poll_clock = poll_clock.clone();
        clients.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                let Some(body) = bodies.get(i) else { break };
                let mut req =
                    Request::post("/v1/logs").header("content-type", "application/x-protobuf");
                if gzip {
                    req = req.header("content-encoding", "gzip");
                }
                req = req.header(
                    INGEST_MODE_HEADER,
                    match mode {
                        Mode::Strict => "strict",
                        Mode::Buffered => "buffered",
                    },
                );
                let ok = match req.body(Body::from(body.clone())) {
                    Ok(req) => match PollCpu::new(&poll_clock, app.clone().oneshot(req)).await {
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
    if let Some(probe) = &cfg.probe {
        probe.end();
    }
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
    let (direct_requests, direct_fallbacks) = direct_decode_counters(&normalize_metrics);
    if cfg.hooks.lose_one_commit {
        lose_one_commit(store.as_ref(), fixture.config.shards).await?;
    }
    let readback = readback(store.as_ref(), fixture.config.shards).await?;
    Ok(Timed {
        write_permits: permits.write,
        write_inline_floor_bytes: permits.write_inline_floor_bytes,
        http_failures: failures.load(Ordering::Relaxed),
        process_cpu_ns,
        wall_ns,
        fixture_builds_in_timed_region,
        router_shards: router.shard_count(),
        readback,
        budget_limit_bytes: budget.ceiling(),
        budget_peak_bytes: budget.peak_bytes(),
        budget_sheds: budget.shed_total(),
        stage_clock,
        flush_phases,
        direct_requests,
        direct_fallbacks,
        handler_poll: poll_clock.totals(),
    })
}

/// Thread CPU and poll count summed over every `PollCpu` future of a run.
#[derive(Default)]
struct PollClock {
    polls: AtomicU64,
    cpu_ns: AtomicU64,
}

impl PollClock {
    /// (polls, thread CPU ns).
    fn totals(&self) -> (u64, u64) {
        (
            self.polls.load(Ordering::Relaxed),
            self.cpu_ns.load(Ordering::Relaxed),
        )
    }
}

/// Reads the thread CPU clock before and after every poll of `F` and adds
/// the difference to a `PollClock`. Work `F` hands to other tasks or threads
/// is not on the polling thread and is not counted.
struct PollCpu<'a, F> {
    clock: &'a PollClock,
    inner: std::pin::Pin<Box<F>>,
}

impl<'a, F: std::future::Future> PollCpu<'a, F> {
    fn new(clock: &'a PollClock, inner: F) -> Self {
        PollCpu {
            clock,
            inner: Box::pin(inner),
        }
    }
}

impl<F: std::future::Future> std::future::Future for PollCpu<'_, F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let before = thread_cpu_ns();
        let out = self.inner.as_mut().poll(cx);
        let spent = thread_cpu_ns().saturating_sub(before);
        self.clock.polls.fetch_add(1, Ordering::Relaxed);
        self.clock.cpu_ns.fetch_add(spent, Ordering::Relaxed);
        out
    }
}

#[cfg(feature = "stage-timing")]
fn stage_clock_totals(router: &LogIngestRouter) -> Option<StageClockTotals> {
    use ravel_ingest::LogStage;
    let snap = router.stage_timings().snapshot();
    let by_name = [
        LogStage::Admit,
        LogStage::Route,
        LogStage::Merge,
        LogStage::DeclaredStatFold,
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
    let cpu = router.stage_timings().cpu_snapshot();
    let cpu_by_name = ravel_ingest::LogCpuStage::ALL
        .into_iter()
        .map(|stage| {
            let t = cpu.get(stage);
            (
                stage.name(),
                t.map_or(0, |t| t.samples),
                t.map_or(0, |t| t.total_ns),
            )
        })
        .collect();
    let bloom = cpu.bloom_keys();
    Some(StageClockTotals {
        by_name,
        cpu_by_name,
        bloom_keys: (bloom.keys, bloom.token_bytes),
    })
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
        object_hashes: vec![Vec::new(); shards as usize],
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
            out.object_hashes[shard as usize].push(*hash.as_bytes());
            let dirs = RlogReader::decode_directories(&data, &RlogConfig::default())
                .map_err(|e| anyhow!("directories of {}: {e:?}", record.object_key))?;
            for entry in dirs.stream_dir().entries() {
                shard_streams.insert(entry.stream_id);
            }
        }
        out.streams_per_shard[shard as usize] = shard_streams.len();
        out.object_hashes[shard as usize].sort_unstable();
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
    /// The stream id hash over the replayed requests' own preimages.
    stream_id: HashReplay,
    tenant_hash: HashReplay,
}

/// One BLAKE3 caller's hash repeated on this thread under the thread CPU
/// clock, read once around many calls because one read costs about as much
/// as one of these hashes.
#[derive(Clone, Copy, Debug, Default)]
struct HashReplay {
    calls: u64,
    input_bytes: u64,
    cpu_ns: u64,
}

impl HashReplay {
    /// (input bytes, CPU ns) of `calls` calls at this replay's means.
    fn scaled_to(&self, calls: u64) -> (u64, u64) {
        let scale = |total: u64| {
            (u128::from(total) * u128::from(calls) / u128::from(self.calls.max(1))) as u64
        };
        (scale(self.input_bytes), scale(self.cpu_ns))
    }
}

/// Calls a bloom key or tenant hash replay times.
const HASH_REPLAY_CALLS: u64 = 1 << 20;

/// Longest token the bloom builder hashes with one BLAKE3 call over a stack
/// buffer: the format's 64-byte token cap (docs/log-segment-format.md
/// "BLOOM"). A longer token is hashed incrementally.
const BLOOM_KEY_ONE_SHOT_MAX: usize = 64;

/// The digest the bloom builder takes of one key: seed (8 bytes LE), column
/// id (4 bytes LE), token, taken the way the builder takes it. The builder's
/// own function is private; the test
/// `the_replayed_bloom_key_digest_is_the_builders` compares the two.
pub fn bloom_key_digest(seed: u64, column_id: u32, token: &[u8]) -> blake3::Hash {
    if token.len() <= BLOOM_KEY_ONE_SHOT_MAX {
        let mut buf = [0u8; 12 + BLOOM_KEY_ONE_SHOT_MAX];
        let end = 12 + token.len();
        buf[..8].copy_from_slice(&seed.to_le_bytes());
        buf[8..12].copy_from_slice(&column_id.to_le_bytes());
        buf[12..end].copy_from_slice(token);
        blake3::hash(&buf[..end])
    } else {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&seed.to_le_bytes());
        hasher.update(&column_id.to_le_bytes());
        hasher.update(token);
        hasher.finalize()
    }
}

/// `n` token lengths, each the recorded mean rounded down or up, whose sum
/// is `n` times that mean rounded down.
pub fn token_lengths(keys: u64, token_bytes: u64, n: u64) -> Vec<usize> {
    let upto = |i: u64| u128::from(i) * u128::from(token_bytes) / u128::from(keys.max(1));
    (0..n).map(|i| (upto(i + 1) - upto(i)) as usize).collect()
}

/// Times the bloom key hash over synthetic tokens of the recorded mean
/// length, laid back to back as the builder's arena lays them.
fn replay_bloom_keys(keys: u64, token_bytes: u64) -> HashReplay {
    const TOKENS: u64 = 1 << 16;
    let mut rng = Rng::new(0, 3 << 40);
    let lengths = token_lengths(keys, token_bytes, TOKENS);
    let arena: Vec<u8> = (0..lengths.iter().sum::<usize>())
        .map(|_| b'a' + rng.below(26) as u8)
        .collect();
    let pass = || {
        let mut at = 0;
        for (i, len) in lengths.iter().enumerate() {
            let token = std::hint::black_box(&arena[at..at + len]);
            std::hint::black_box(bloom_key_digest(0, i as u32 % 32, token));
            at += len;
        }
    };
    pass();
    let passes = HASH_REPLAY_CALLS / TOKENS;
    let before = thread_cpu_ns();
    for _ in 0..passes {
        pass();
    }
    let cpu_ns = thread_cpu_ns().saturating_sub(before);
    HashReplay {
        calls: passes * TOKENS,
        input_bytes: passes * (12 * TOKENS + arena.len() as u64),
        cpu_ns,
    }
}

/// Times `TenantId::hash` on the bench tenant. Under the default scheme each
/// call hashes the 15-byte domain string and the tenant id.
fn replay_tenant_hash(tenant: &TenantId) -> HashReplay {
    let pass = |n: u64| {
        for _ in 0..n {
            std::hint::black_box(std::hint::black_box(tenant).hash());
        }
    };
    pass(1_000);
    let before = thread_cpu_ns();
    pass(HASH_REPLAY_CALLS);
    let cpu_ns = thread_cpu_ns().saturating_sub(before);
    HashReplay {
        calls: HASH_REPLAY_CALLS,
        input_bytes: HASH_REPLAY_CALLS * (b"ravel-tenant-v1".len() + TENANT.len()) as u64,
        cpu_ns,
    }
}

/// Times the stream id hash over the preimage of every `ScopeLogs` of one
/// normalized request, which its records carry as one shared blob per
/// `ScopeLogs`. The untimed pass before it checks each preimage hashes to the
/// id its records carry, and leaves the preimages in cache, where
/// normalization has them when it hashes.
fn replay_stream_ids(
    records: &[ravel_otlp::NormalizedLogRecord],
    scope_logs: usize,
    out: &mut HashReplay,
) -> anyhow::Result<()> {
    let mut preimages: Vec<&Arc<[u8]>> = Vec::with_capacity(scope_logs);
    for r in records {
        if preimages
            .last()
            .is_none_or(|p| !Arc::ptr_eq(p, &r.stream_attrs))
        {
            if log_stream_id_from_preimage(&r.stream_attrs) != r.stream_id {
                bail!("a record's stream attributes do not hash to its stream id");
            }
            preimages.push(&r.stream_attrs);
        }
    }
    if preimages.len() != scope_logs {
        bail!(
            "{} stream preimages for {scope_logs} ScopeLogs",
            preimages.len()
        );
    }
    let before = thread_cpu_ns();
    for p in &preimages {
        std::hint::black_box(log_stream_id_from_preimage(std::hint::black_box(p)));
    }
    out.cpu_ns += thread_cpu_ns().saturating_sub(before);
    out.calls += preimages.len() as u64;
    out.input_bytes += preimages
        .iter()
        .map(|p| (b"ravel-logstream-v1".len() + p.len()) as u64)
        .sum::<u64>();
    Ok(())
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
        stream_id: HashReplay::default(),
        tenant_hash: replay_tenant_hash(&tenant),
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
        let scope_logs = fixture
            .stats
            .scope_logs_per_request
            .get(i)
            .copied()
            .unwrap_or(0);
        replay_stream_ids(&normalized.records, scope_logs, &mut out.stream_id)?;
        drop(normalized);
    }
    Ok(out)
}

fn stage_figures(timed: &Timed, replay: &Replay, fixture: &Fixture) -> Vec<StageFigure> {
    let lines_sent = fixture.lines_total();
    let replayed = |name, total: u64, note| StageFigure {
        name,
        source: Source::Replay,
        samples: replay.lines,
        total_ns: Some(total),
        basis_lines: replay.lines,
        input_bytes: None,
        note,
    };
    let missing = |name, why: &'static str| StageFigure {
        name,
        source: Source::NotAvailable(why),
        samples: 0,
        total_ns: None,
        basis_lines: lines_sent,
        input_bytes: None,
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
                input_bytes: None,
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
            input_bytes: None,
            note,
        }
    };
    let cpu = |row: &'static str| {
        let (_, stage, note) = CPU_STAGE_ROWS
            .iter()
            .copied()
            .find(|(r, _, _)| *r == row)
            .unwrap_or((row, row, "unknown row"));
        match &timed.stage_clock {
            Some(totals) => {
                let (samples, total) = totals.get_cpu(stage).unwrap_or((0, 0));
                StageFigure {
                    name: row,
                    source: Source::InPlaceCpu,
                    samples,
                    total_ns: Some(total),
                    basis_lines: lines_sent,
                    input_bytes: None,
                    note,
                }
            }
            None => missing(row, "build with --features stage-timing"),
        }
    };
    let hashed = |name, calls: u64, replayed: HashReplay, note| {
        let (input_bytes, cpu_ns) = replayed.scaled_to(calls);
        StageFigure {
            name,
            source: Source::Replay,
            samples: calls,
            total_ns: Some(cpu_ns),
            basis_lines: lines_sent,
            input_bytes: Some(input_bytes),
            note,
        }
    };
    let bloom_keys = match &timed.stage_clock {
        Some(totals) => {
            let (keys, token_bytes) = totals.bloom_keys;
            hashed(
                "blake3_bloom_keys",
                keys,
                replay_bloom_keys(keys, token_bytes),
                "bloom key hash, inside enc_bloom_cpu; samples are calls",
            )
        }
        None => missing("blake3_bloom_keys", "build with --features stage-timing"),
    };
    let scope_logs: usize = fixture.stats.scope_logs_per_request.iter().sum();
    let direct = timed.direct_requests;
    let tenant_hashes = TENANT_HASHES_PER_DIRECT_REQUEST * direct
        + TENANT_HASHES_PER_ROW_REQUEST * (fixture.bodies.len() as u64).saturating_sub(direct);
    let figures: Vec<StageFigure> = [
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
        StageFigure {
            name: "handler_poll_cpu",
            source: Source::HandlerPoll,
            samples: timed.handler_poll.0,
            total_ns: Some(timed.handler_poll.1),
            basis_lines: lines_sent,
            input_bytes: None,
            note: "polls of the request future; one sample per poll",
        },
        clock("admit", "admit", "router byte-budget charge"),
        clock("route", "route", "includes the channel-send wait"),
        clock("buffer_merge", "merge", "excludes the declared-stats fold"),
        clock(
            "declared_stats_fold",
            "declared_stat_fold",
            "typed attribute columns only; cut out of encode",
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
        clock(
            "encode",
            "encode",
            "batch build + RLOG writer; hash and fold excluded",
        ),
        clock("encode_bloom", "bloom", "nested inside encode"),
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
            input_bytes: None,
            note: "blake3 over each stored data object",
        },
        bloom_keys,
        hashed(
            "blake3_stream_id",
            scope_logs as u64,
            replay.stream_id,
            "stream id hash, inside normalize; samples are calls",
        ),
        hashed(
            "blake3_tenant_hash",
            tenant_hashes,
            replay.tenant_hash,
            "tenant hash, per routed request; samples are calls",
        ),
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
    .into_iter()
    .chain(CPU_STAGE_ROWS.iter().map(|(row, _, _)| cpu(row)))
    .collect();
    order_stages(figures)
}

/// Orders figures by each name's index in `EXPECTED_STAGES`, unknown names
/// last. Nothing is dropped or merged, so `stage_figures_once` still sees a
/// row the producer emitted twice or one it should not have emitted.
pub fn order_stages(mut figures: Vec<StageFigure>) -> Vec<StageFigure> {
    figures.sort_by_key(|f| {
        EXPECTED_STAGES
            .iter()
            .position(|name| *name == f.name)
            .unwrap_or(usize::MAX)
    });
    figures
}

// ---------------------------------------------------------------------------
// Accounts
// ---------------------------------------------------------------------------

/// The thread-CPU rows, summed against process CPU.
pub const CPU_ACCOUNT_ROWS: [&str; 5] = [
    "request_decode",
    "projection",
    "normalize",
    "stream_admission",
    "content_hash",
];

/// The flush-phase rows, disjoint phases inside each flush's `flush_total`
/// envelope, summed against that envelope. `flush_encode_phase` stands for
/// `encode` and `encode_bloom`, which run inside it.
pub const FLUSH_ACCOUNT_ROWS: [&str; 6] = [
    "flush_permit_wait",
    "flush_resolve",
    "flush_encode_phase",
    "put",
    "commit_build",
    "commit_publish",
];

#[derive(Clone, Debug, PartialEq)]
pub struct AccountRow {
    pub name: &'static str,
    /// The stage row's clock, or "missing" when the report has no measured
    /// row of that name.
    pub clock: &'static str,
    /// Rounded to whole ns so the printed µs figures add up exactly.
    pub ns_per_line: u64,
}

/// A set of stage rows on one clock, summed and compared with a total on a
/// comparable clock.
#[derive(Clone, Debug, PartialEq)]
pub struct Account {
    pub name: &'static str,
    /// The clock every row must have.
    pub row_clock: &'static str,
    pub rows: Vec<AccountRow>,
    pub sum_ns_per_line: u64,
    pub total_name: &'static str,
    pub total_clock: &'static str,
    pub total_ns_per_line: u64,
    /// Why the account was not evaluated: its rows come from a clock this
    /// build does not have. A skipped account reports no problems.
    pub skipped: Option<&'static str>,
}

impl Account {
    /// Total minus the rows' sum, in ns per line; negative when the rows
    /// exceed the total.
    pub fn remainder_ns_per_line(&self) -> i64 {
        self.total_ns_per_line as i64 - self.sum_ns_per_line as i64
    }

    /// Why the account does not reconcile; empty when it does.
    pub fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        if self.skipped.is_some() {
            return out;
        }
        for row in &self.rows {
            if row.clock != self.row_clock {
                out.push(format!(
                    "{}: {} row {} has clock {}",
                    self.name, self.row_clock, row.name, row.clock
                ));
            }
        }
        let sum: u64 = self.rows.iter().map(|r| r.ns_per_line).sum();
        if sum != self.sum_ns_per_line {
            out.push(format!(
                "{}: printed sum {} ns/line, rows sum to {sum}",
                self.name, self.sum_ns_per_line
            ));
        }
        out
    }
}

fn ns_per_line(us_per_line: f64) -> u64 {
    (us_per_line * 1_000.0).round().max(0.0) as u64
}

fn account(
    r: &RunReport,
    name: &'static str,
    row_clock: &'static str,
    row_names: &[&'static str],
    total: (&'static str, &'static str, f64),
) -> Account {
    let rows: Vec<AccountRow> = row_names
        .iter()
        .map(|&n| {
            let found = r
                .stages
                .iter()
                .find(|s| s.name == n)
                .and_then(|s| Some((s.source.clock(), s.us_per_line()?)));
            match found {
                Some((clock, v)) => AccountRow {
                    name: n,
                    clock,
                    ns_per_line: ns_per_line(v),
                },
                None => AccountRow {
                    name: n,
                    clock: "missing",
                    ns_per_line: 0,
                },
            }
        })
        .collect();
    Account {
        name,
        row_clock,
        sum_ns_per_line: rows.iter().map(|r| r.ns_per_line).sum(),
        rows,
        total_name: total.0,
        total_clock: total.1,
        total_ns_per_line: ns_per_line(total.2),
        skipped: None,
    }
}

fn stage_us_per_line(r: &RunReport, name: &str) -> f64 {
    r.stages
        .iter()
        .find(|s| s.name == name)
        .and_then(StageFigure::us_per_line)
        .unwrap_or(0.0)
}

/// The run's five stage accounts: thread-CPU rows against process CPU,
/// flush-phase wall rows against the wall-clock flush envelope, the five
/// task rows against process CPU, the rows nested in the encode job against
/// the encode job, and the replay rows against the handler poll clock. The
/// two accounts that read the in-place CPU clock are skipped in a report from
/// a build without stage-timing.
pub fn accounts(r: &RunReport) -> Vec<Account> {
    let flush_total = stage_us_per_line(r, "flush_total");
    let in_place = |mut a: Account| {
        if !r.stage_timing {
            a.skipped = Some("build with --features stage-timing");
        }
        a
    };
    vec![
        account(
            r,
            "cpu",
            "thread_cpu",
            &CPU_ACCOUNT_ROWS,
            ("process_cpu", "process_cpu", r.cpu_us_per_line()),
        ),
        account(
            r,
            "flush_wall",
            "wall",
            &FLUSH_ACCOUNT_ROWS,
            ("flush_total", "wall", flush_total),
        ),
        in_place(account(
            r,
            "cpu_tasks",
            "thread_cpu",
            &CPU_TASK_ROWS,
            ("process_cpu", "process_cpu", r.cpu_us_per_line()),
        )),
        in_place(account(
            r,
            "encode_job",
            "thread_cpu",
            &ENCODE_JOB_ROWS,
            (
                "encode_job_cpu",
                "thread_cpu",
                stage_us_per_line(r, "encode_job_cpu"),
            ),
        )),
        account(
            r,
            "handler",
            "thread_cpu",
            &HANDLER_ACCOUNT_ROWS,
            (
                "handler_poll_cpu",
                "thread_cpu",
                stage_us_per_line(r, "handler_poll_cpu"),
            ),
        ),
    ]
}

fn us(ns: u64) -> String {
    format!("{}.{:03}", ns / 1_000, ns % 1_000)
}

fn signed_us(ns: i64) -> String {
    let sign = if ns < 0 { "-" } else { "" };
    format!("{sign}{}", us(ns.unsigned_abs()))
}

pub fn account_json(a: &Account) -> Value {
    json!({
        "name": a.name,
        "row_clock": a.row_clock,
        "rows": a.rows.iter().map(|r| json!({
            "name": r.name,
            "clock": r.clock,
            "ns_per_line": r.ns_per_line,
        })).collect::<Vec<_>>(),
        "sum_ns_per_line": a.sum_ns_per_line,
        "total": a.total_name,
        "total_clock": a.total_clock,
        "total_ns_per_line": a.total_ns_per_line,
        "remainder_ns_per_line": a.remainder_ns_per_line(),
        "not_evaluated": a.skipped,
    })
}

/// The account as text: one line per row, then the sum, the total and the
/// remainder, all in µs per line.
pub fn account_table(a: &Account) -> String {
    use std::fmt::Write as _;
    let mut s = String::new();
    let _ = writeln!(
        s,
        "account {}: {} rows against {} ({}){}",
        a.name,
        a.row_clock,
        a.total_name,
        a.total_clock,
        a.skipped
            .map_or_else(String::new, |why| format!(" not evaluated: {why}"))
    );
    for r in &a.rows {
        let _ = writeln!(s, "  {:<22} {:>10} {}", r.name, us(r.ns_per_line), r.clock);
    }
    let _ = writeln!(s, "  {:<22} {:>10}", "sum", us(a.sum_ns_per_line));
    let _ = writeln!(s, "  {:<22} {:>10}", a.total_name, us(a.total_ns_per_line));
    let _ = writeln!(
        s,
        "  {:<22} {:>10}",
        "remainder",
        signed_us(a.remainder_ns_per_line())
    );
    s
}

// ---------------------------------------------------------------------------
// Checks
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Check {
    pub name: &'static str,
    pub ok: bool,
    pub detail: String,
    /// False when the check could not run on this report; `ok` is then true
    /// and `detail` starts with "not evaluated" and says why.
    pub evaluated: bool,
}

/// The run's pass/fail checks. A failing check makes the bench exit non-zero.
pub fn checks(r: &RunReport) -> Vec<Check> {
    let mut out = Vec::new();
    let mut push = |name, ok, detail: String| {
        out.push(Check {
            name,
            ok,
            detail,
            evaluated: true,
        })
    };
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
                let may_be_empty = (FOLD_ROWS.contains(&name) && !r.declare_typed_columns)
                    || name == "page_tasks_cpu"
                    || (r.direct_decode && DIRECT_PIVOT_ROWS.contains(&name));
                if !matches!(one.source, Source::NotAvailable(_))
                    && ((one.samples == 0 && !may_be_empty) || one.us_per_line().is_none())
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
    let account_problems: Vec<String> = accounts(r).iter().flat_map(Account::problems).collect();
    push(
        "stage_accounts_reconcile",
        account_problems.is_empty(),
        if account_problems.is_empty() {
            "every account row on its account's clock, sums equal their rows".to_string()
        } else {
            account_problems.join("; ")
        },
    );
    let rpo = r.rows_per_object();
    let (lo, hi) = r.rows_per_object_band;
    push(
        "rows_per_object_in_band",
        r.objects_written > 0 && rpo >= lo && rpo <= hi,
        format!("{rpo:.0} rows/object, band [{lo:.0}, {hi:.0}]"),
    );
    push(
        "budget_sheds_zero",
        r.budget_sheds == 0,
        format!("{} requests shed at the byte budget", r.budget_sheds),
    );
    push(
        "budget_peak_positive",
        r.lines_stored == 0 || r.budget_peak_bytes > 0,
        format!(
            "peak {} bytes with {} lines stored",
            r.budget_peak_bytes, r.lines_stored
        ),
    );
    let f = &r.fixture_stats;
    let b = &r.bands;
    let (s_min, s_med, s_max) = f.streams_per_request_min_median_max();
    let (lo, hi) = b.streams_per_request;
    push(
        "streams_per_request_in_band",
        !f.streams_per_request.is_empty()
            && f.streams_per_request.iter().all(|n| (lo..=hi).contains(n)),
        format!("min {s_min} median {s_med} max {s_max}, band [{lo}, {hi}]"),
    );
    let mismatched = f
        .streams_per_request
        .iter()
        .zip(&f.resource_logs_per_request)
        .filter(|(streams, rls)| streams != rls)
        .count();
    push(
        "one_resource_logs_per_stream",
        mismatched == 0,
        format!("{mismatched} requests whose ResourceLogs count differs from their streams"),
    );
    let rpr = f.records_per_resource_logs();
    let (lo, hi) = b.records_per_resource_logs;
    push(
        "records_per_resource_logs_in_band",
        rpr >= lo && rpr < hi,
        format!("{rpr:.3} records/ResourceLogs, band [{lo}, {hi})"),
    );
    push(
        "resource_attrs_exact",
        f.resource_attr_counts.iter().eq([b.resource_attrs].iter()),
        format!(
            "resource attribute counts {:?}, expected {}",
            f.resource_attr_counts, b.resource_attrs
        ),
    );
    let expected_direct = if r.direct_decode {
        r.requests as u64
    } else {
        0
    };
    push(
        "direct_requests_match_mode",
        r.direct_requests == expected_direct,
        format!(
            "{} direct-path requests, expected {expected_direct} (direct decode {})",
            r.direct_requests,
            if r.direct_decode { "on" } else { "off" }
        ),
    );
    let nonzero: Vec<String> = r
        .direct_fallbacks
        .iter()
        .filter(|(_, n)| *n > 0)
        .map(|(reason, n)| format!("{reason} {n}"))
        .collect();
    push(
        "direct_fallbacks_zero",
        nonzero.is_empty(),
        if nonzero.is_empty() {
            format!("0 fallbacks over {} reasons", r.direct_fallbacks.len())
        } else {
            format!("fallbacks: {}", nonzero.join(", "))
        },
    );
    out.push(cpu_tasks_check(r));
    out.push(encode_job_check(r));
    out.push(blake3_callers_check(r));
    out
}

fn not_evaluated(name: &'static str, why: String) -> Check {
    Check {
        name,
        ok: true,
        detail: format!("not evaluated: {why}"),
        evaluated: false,
    }
}

fn account_named(r: &RunReport, name: &str) -> Option<Account> {
    accounts(r).into_iter().find(|a| a.name == name)
}

/// Why the run could not have produced a `page_tasks_cpu` sample, when it
/// could not. A page task needs a permit beside the one the flush's own job
/// holds, so fewer than two write permits rule it out. Only a flush whose
/// input reaches the write gate's inline floor splits into page jobs, and a
/// flush input is bounded by the buffer memory backstop, so a backstop under
/// the floor rules it out too. The flush's size is set by the trigger that
/// fired: a `target_bytes` under the floor keeps every size-triggered flush
/// inline, and a set flush delay may age-seal buffers under the floor, so
/// neither run can be held to the row.
fn page_tasks_impossible(r: &RunReport) -> Option<String> {
    if r.write_permits < 2 {
        return Some(format!(
            "{} write permit(s): a page task needs a permit besides the flush job's own",
            r.write_permits
        ));
    }
    if (r.backstop_bytes as u64) < r.write_inline_floor_bytes {
        return Some(format!(
            "buffer backstop {} bytes is below the write gate inline floor {} bytes, \
             so every flush encodes inline",
            r.backstop_bytes, r.write_inline_floor_bytes
        ));
    }
    if (r.target_bytes as u64) < r.write_inline_floor_bytes {
        return Some(format!(
            "target bytes {} is below the write gate inline floor {} bytes, \
             so size-triggered flushes encode inline",
            r.target_bytes, r.write_inline_floor_bytes
        ));
    }
    if r.flush_delay_set {
        return Some(format!(
            "flush delay set to {} ms: age-sealed flushes may stay under the write gate \
             inline floor {} bytes",
            r.max_flush_delay_ms, r.write_inline_floor_bytes
        ));
    }
    None
}

/// The configuration the shape remainder bands were measured under
/// (cpu-partition.md): strict mode, 32 clients, 2,000,000 lines, seed 0x4956.
const MEASURED_CLIENTS: usize = 32;
const MEASURED_LINES: u64 = 2_000_000;
const MEASURED_SEED: u64 = 0x4956;

/// Why the shape's `cpu_tasks` remainder band does not apply to this run,
/// when it does not. The remainder is runtime and scheduler CPU that no task
/// row reads, so it moves with the client count, the run's length, the
/// request encoding and every flush or write gate setting; the band was
/// measured with none of them changed. Every differing setting is named in
/// one reason. Repetitions are exempt: they change the sample count, not the
/// work of one run. A band set with `--cpu-remainder-band` is the caller's
/// choice for their run, so it is never waived here. A `--paired` run's round
/// arms are the given configuration with `--direct-decode` off and on, so the
/// `direct_decode` setting covers its on arm. Its two byte-comparison arms run
/// 1 client, buffered mode, a 600 s flush delay and a pinned writer; without
/// `--cpu-remainder-band`, the clients, mode and flush-delay entries are
/// named here. With or without it, their flush delay makes
/// `page_tasks_impossible` give a reason, so the band is never compared on
/// them.
fn cpu_remainder_band_unmeasured(r: &RunReport) -> Option<String> {
    if r.cpu_remainder_band_given {
        return None;
    }
    let differs = measured_setting_differences(r);
    if differs.is_empty() {
        return None;
    }
    Some(format!(
        "the shape's remainder band was measured with strict mode, {MEASURED_CLIENTS} \
         clients, {MEASURED_LINES} lines, seed {MEASURED_SEED:#x} and no other flag; this run \
         differs in {}",
        differs.join(", ")
    ))
}

/// Every setting in which the run differs from the measured configuration,
/// the shape apart.
fn measured_setting_differences(r: &RunReport) -> Vec<String> {
    let mut differs = Vec::new();
    if r.mode != Mode::Strict {
        differs.push(format!("mode {} (measured: strict)", r.mode.name()));
    }
    if r.clients != MEASURED_CLIENTS {
        differs.push(format!(
            "{} clients (measured: {MEASURED_CLIENTS})",
            r.clients
        ));
    }
    if r.lines_sent != MEASURED_LINES {
        differs.push(format!(
            "{} lines (measured: {MEASURED_LINES})",
            r.lines_sent
        ));
    }
    if r.seed != MEASURED_SEED {
        differs.push(format!("seed {:#x} (measured: {MEASURED_SEED:#x})", r.seed));
    }
    for (set, name) in [
        (r.gzip, "--gzip"),
        (r.declare_typed_columns, "--declare-typed-columns"),
        (r.direct_decode, "--direct-decode"),
        (r.flush_delay_set, "--flush-delay-ms"),
        (r.target_bytes_set, "--target-bytes"),
        (r.budget_limit_bytes.is_some(), "--max-ingest-buffer-bytes"),
        (r.write_permits_set, "a write permit override"),
        (r.write_inline_floor_set, "a write inline floor override"),
    ] {
        if set {
            differs.push(format!("{name} (measured: unset)"));
        }
    }
    differs
}

/// The five task rows partition process CPU: each must be measured with
/// samples, the rows must not sum above process CPU, and what they leave
/// must fall in the shape's band.
///
/// `page_tasks_cpu` is the exception. `GatedPageEncode::execute` spawns at
/// most `min(jobs - 1, free permits)` page tasks and the flush thread drains
/// the same queue, so a healthy run can see every task find it empty. The
/// bench reads no counter of split flushes or page jobs: the stage figures
/// count only the jobs that ran off the flush thread, and
/// `FlushInputBytes` records a flush's input size, which says whether a flush
/// was eligible to split and not whether a task won a job. So a present row
/// with no samples is reported as not evaluated, and a row missing from the
/// report fails.
///
/// When [`page_tasks_impossible`] gives a reason, the page row needs neither
/// samples nor presence and the band is not compared. The other rows, the
/// account and the remainder's sign are still checked, and a run that passes
/// them is not evaluated.
fn cpu_tasks_check(r: &RunReport) -> Check {
    const NAME: &str = "cpu_tasks_remainder_in_band";
    if !r.stage_timing {
        return not_evaluated(NAME, "build with --features stage-timing".to_string());
    }
    let Some((lo, hi)) = r.cpu_remainder_band else {
        return not_evaluated(
            NAME,
            format!("no remainder band is set for the {} shape", r.shape.name()),
        );
    };
    let unmeasured = cpu_remainder_band_unmeasured(r);
    let impossible = page_tasks_impossible(r);
    let mut problems = Vec::new();
    let mut page_tasks_empty = false;
    for name in CPU_TASK_ROWS {
        match r.stages.iter().find(|s| s.name == name) {
            Some(s)
                if name == "page_tasks_cpu"
                    && !matches!(s.source, Source::NotAvailable(_))
                    && (s.samples == 0 || s.us_per_line().is_none()) =>
            {
                page_tasks_empty = true;
            }
            None if name == "page_tasks_cpu" && impossible.is_some() => {}
            None => problems.push(format!("{name} missing")),
            Some(s) if matches!(s.source, Source::NotAvailable(_)) => {
                problems.push(format!("{name} not available"));
            }
            Some(s) if s.samples == 0 || s.us_per_line().is_none() => {
                problems.push(format!("{name} has no samples"));
            }
            Some(_) => {}
        }
    }
    let Some(account) = account_named(r, "cpu_tasks") else {
        return Check {
            name: NAME,
            ok: false,
            detail: "no cpu_tasks account".to_string(),
            evaluated: true,
        };
    };
    let remainder = account.remainder_ns_per_line();
    let remainder_us = remainder as f64 / 1_000.0;
    if remainder < 0 {
        problems.push(format!(
            "rows sum {} µs/line above process CPU {}",
            us(account.sum_ns_per_line),
            us(account.total_ns_per_line)
        ));
    }
    let compare_band = impossible.is_none() && unmeasured.is_none();
    if compare_band && (remainder_us < lo || remainder_us > hi) {
        problems.push(format!("remainder outside [{lo}, {hi}]"));
    }
    if problems.is_empty() && (page_tasks_empty || !compare_band) {
        // A run that could not produce a page task says why, not that no task
        // won a job.
        let page_reason = impossible.or_else(|| {
            page_tasks_empty.then(|| {
                "page_tasks_cpu has no samples: no page task won a job from the flush thread"
                    .to_string()
            })
        });
        let reasons: Vec<String> = page_reason.into_iter().chain(unmeasured).collect();
        return not_evaluated(NAME, reasons.join("; "));
    }
    Check {
        name: NAME,
        ok: problems.is_empty(),
        detail: format!(
            "remainder {} µs/line, band [{lo}, {hi}]{}{}",
            signed_us(remainder),
            if problems.is_empty() { "" } else { ": " },
            problems.join("; ")
        ),
        evaluated: true,
    }
}

/// The rows nested in the encode job must not sum above the job.
fn encode_job_check(r: &RunReport) -> Check {
    const NAME: &str = "encode_job_rows_within_parent";
    if !r.stage_timing {
        return not_evaluated(NAME, "build with --features stage-timing".to_string());
    }
    let Some(account) = account_named(r, "encode_job") else {
        return Check {
            name: NAME,
            ok: false,
            detail: "no encode_job account".to_string(),
            evaluated: true,
        };
    };
    let mut problems: Vec<String> = account
        .rows
        .iter()
        .filter(|row| row.clock == "missing")
        .map(|row| format!("{} missing", row.name))
        .collect();
    let remainder = account.remainder_ns_per_line();
    if remainder < 0 {
        problems.push("rows sum above encode_job_cpu".to_string());
    }
    Check {
        name: NAME,
        ok: problems.is_empty(),
        detail: format!(
            "rows {} µs/line of encode_job_cpu {}, remainder {}{}{}",
            us(account.sum_ns_per_line),
            us(account.total_ns_per_line),
            signed_us(remainder),
            if problems.is_empty() { "" } else { ": " },
            problems.join("; ")
        ),
        evaluated: true,
    }
}

/// Each BLAKE3 caller row must be present exactly once with a figure, and
/// inside its registered band. The bands hold for the cluster shape at the
/// configuration of [`measured_setting_differences`]; elsewhere the presence
/// is still checked and a report that passes it is not evaluated.
fn blake3_callers_check(r: &RunReport) -> Check {
    const NAME: &str = "blake3_callers_in_band";
    if !r.stage_timing {
        return not_evaluated(NAME, "build with --features stage-timing".to_string());
    }
    let mut problems = Vec::new();
    // (calls, µs per line) of each row, in `BLAKE3_CALLER_ROWS` order.
    let mut figures = Vec::new();
    for name in BLAKE3_CALLER_ROWS {
        let hits: Vec<&StageFigure> = r.stages.iter().filter(|s| s.name == name).collect();
        match hits.as_slice() {
            [one] => match one.us_per_line() {
                Some(us) if one.samples > 0 => figures.push((one.samples as f64, us)),
                _ => problems.push(format!("{name} has no figure")),
            },
            _ => problems.push(format!("{name} present {} times", hits.len())),
        }
    }
    let ([bloom, stream, tenant], true) = (
        <[(f64, f64); 3]>::try_from(figures).unwrap_or_default(),
        problems.is_empty(),
    ) else {
        return Check {
            name: NAME,
            ok: false,
            detail: problems.join("; "),
            evaluated: true,
        };
    };
    let mut differs = measured_setting_differences(r);
    if r.shape != RequestShape::Cluster {
        differs.insert(
            0,
            format!("the {} shape (measured: cluster)", r.shape.name()),
        );
    }
    if !differs.is_empty() {
        return not_evaluated(
            NAME,
            format!(
                "the bands were registered for the cluster shape, strict mode, \
                 {MEASURED_CLIENTS} clients, {MEASURED_LINES} lines, seed {MEASURED_SEED:#x} and \
                 no other flag; this run differs in {}",
                differs.join(", ")
            ),
        );
    }
    let process = r.cpu_us_per_line();
    let sum = bloom.1 + stream.1 + tenant.1;
    let bloom_per_line = bloom.0 / r.lines_sent.max(1) as f64;
    for (what, value, (lo, hi)) in [
        (
            "bloom calls per line",
            bloom_per_line,
            BLAKE3_BLOOM_CALLS_PER_LINE_BAND,
        ),
        ("stream id calls", stream.0, BLAKE3_STREAM_ID_CALLS_BAND),
        ("tenant hash calls", tenant.0, BLAKE3_TENANT_HASH_CALLS_BAND),
        (
            "stream id µs/line",
            stream.1,
            BLAKE3_STREAM_ID_US_PER_LINE_BAND,
        ),
        ("sum µs/line", sum, BLAKE3_SUM_US_PER_LINE_BAND),
    ] {
        if !inside_band((lo, hi), &[value]) {
            problems.push(format!("{what} {value:.3} outside [{lo}, {hi}]"));
        }
    }
    let share = |us: f64| us / process;
    let tenant_share = share(tenant.1);
    if tenant_share >= BLAKE3_TENANT_HASH_CPU_SHARE_BELOW || tenant_share.is_nan() {
        problems.push(format!(
            "tenant hash share {tenant_share:.6} not under {BLAKE3_TENANT_HASH_CPU_SHARE_BELOW}"
        ));
    }
    Check {
        name: NAME,
        ok: problems.is_empty(),
        detail: format!(
            "bloom {bloom_per_line:.3} calls/line {:.4} µs/line (share {:.5}), stream id {} calls \
             {:.4} ({:.5}), tenant hash {} calls {:.6} ({tenant_share:.7}), sum {sum:.4} \
             ({:.5}){}{}",
            bloom.1,
            share(bloom.1),
            stream.0,
            stream.1,
            share(stream.1),
            tenant.0,
            tenant.1,
            share(sum),
            if problems.is_empty() { "" } else { ": " },
            problems.join("; ")
        ),
        evaluated: true,
    }
}

// ---------------------------------------------------------------------------
// Paired direct-decode comparison
// ---------------------------------------------------------------------------

/// The one-minute load average from `/proc/loadavg`.
pub fn load1() -> Option<f64> {
    std::fs::read_to_string("/proc/loadavg")
        .ok()?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// The one-minute load average above which a paired round waits: half of the
/// host's CPUs.
pub fn load_ceiling() -> f64 {
    std::thread::available_parallelism().map_or(1, |n| n.get()) as f64 / 2.0
}

/// The median of `values`; `None` when empty.
pub fn median_of(values: &[f64]) -> Option<f64> {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let n = sorted.len();
    match n {
        0 => None,
        _ if n % 2 == 1 => Some(sorted[n / 2]),
        _ => Some((sorted[n / 2 - 1] + sorted[n / 2]) / 2.0),
    }
}

/// Process CPU per line of the two arms of a paired run, round by round.
#[derive(Clone, Debug, PartialEq)]
pub struct PairedSummary {
    pub rounds: usize,
    pub off_median: f64,
    pub on_median: f64,
    /// Off minus on within each round: median, min and max over the rounds.
    pub saving_median: f64,
    pub saving_min: f64,
    pub saving_max: f64,
    /// Off minus on as a percentage of that round's off figure, median.
    pub saving_pct_median: f64,
}

/// `None` unless both arms have the same, non-zero number of rounds.
pub fn paired_summary(off: &[f64], on: &[f64]) -> Option<PairedSummary> {
    if off.is_empty() || off.len() != on.len() {
        return None;
    }
    let saving: Vec<f64> = off.iter().zip(on).map(|(a, b)| a - b).collect();
    let pct: Vec<f64> = off
        .iter()
        .zip(&saving)
        .map(|(a, s)| s / a * 100.0)
        .collect();
    Some(PairedSummary {
        rounds: off.len(),
        off_median: median_of(off)?,
        on_median: median_of(on)?,
        saving_median: median_of(&saving)?,
        saving_min: saving.iter().copied().fold(f64::INFINITY, f64::min),
        saving_max: saving.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        saving_pct_median: median_of(&pct)?,
    })
}

/// Data objects whose bytes one run stored and the other did not, by blake3
/// hash, per shard: the size of the two runs' symmetric difference.
pub fn object_hash_mismatches(a: &RunReport, b: &RunReport) -> u64 {
    let shards = a.object_hashes.len().max(b.object_hashes.len());
    let empty = Vec::new();
    let mut mismatches = 0u64;
    for shard in 0..shards {
        let mut x = a.object_hashes.get(shard).unwrap_or(&empty).clone();
        let mut y = b.object_hashes.get(shard).unwrap_or(&empty).clone();
        x.sort_unstable();
        y.sort_unstable();
        let (mut i, mut j) = (0, 0);
        while i < x.len() && j < y.len() {
            match x[i].cmp(&y[j]) {
                std::cmp::Ordering::Equal => {
                    i += 1;
                    j += 1;
                }
                std::cmp::Ordering::Less => {
                    mismatches += 1;
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    mismatches += 1;
                    j += 1;
                }
            }
        }
        mismatches += (x.len() - i + y.len() - j) as u64;
    }
    mismatches
}

/// The figures the paired mode reports, each once, by the name `--expect`
/// takes.
pub const PAIRED_FIGURES: [&str; 8] = [
    "off_cpu_us_per_line",
    "on_cpu_us_per_line",
    "saving_us_per_line",
    "saving_min_us_per_line",
    "saving_max_us_per_line",
    "saving_pct",
    "object_hash_mismatches",
    "objects_compared",
];

/// Bands the paired mode checks whatever `--expect` says: the two arms'
/// objects are byte-equal, and there was at least one object to compare.
pub const PAIRED_BUILT_IN_BANDS: [(&str, (f64, f64)); 2] = [
    ("object_hash_mismatches", (0.0, 0.0)),
    ("objects_compared", (1.0, f64::INFINITY)),
];

#[derive(Clone, Debug, PartialEq)]
pub struct Figure {
    pub name: String,
    pub value: f64,
}

/// The paired mode's figures, in `PAIRED_FIGURES` order. `objects_compared`
/// is the off arm's object count in the byte-equality run.
pub fn paired_figures(
    s: &PairedSummary,
    hash_mismatches: u64,
    objects_compared: u64,
) -> Vec<Figure> {
    let values = [
        s.off_median,
        s.on_median,
        s.saving_median,
        s.saving_min,
        s.saving_max,
        s.saving_pct_median,
        hash_mismatches as f64,
        objects_compared as f64,
    ];
    PAIRED_FIGURES
        .iter()
        .zip(values)
        .map(|(name, value)| Figure {
            name: name.to_string(),
            value,
        })
        .collect()
}

/// One band applied to the figure of its name.
#[derive(Clone, Debug, PartialEq)]
pub struct FigureCheck {
    pub figure: String,
    pub band: (f64, f64),
    /// How many figures of that name were reported.
    pub present: usize,
    pub value: Option<f64>,
    pub ok: bool,
}

/// Every band against the figure of its name: present exactly once and
/// inside the band, ends included.
pub fn figure_band_checks(figures: &[Figure], bands: &[(String, (f64, f64))]) -> Vec<FigureCheck> {
    bands
        .iter()
        .map(|(name, (lo, hi))| {
            let hits: Vec<f64> = figures
                .iter()
                .filter(|f| &f.name == name)
                .map(|f| f.value)
                .collect();
            let value = match hits.as_slice() {
                [one] => Some(*one),
                _ => None,
            };
            FigureCheck {
                figure: name.clone(),
                band: (*lo, *hi),
                present: hits.len(),
                value,
                ok: value.is_some_and(|v| v >= *lo && v <= *hi),
            }
        })
        .collect()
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
        "input_bytes": s.input_bytes,
        "note": s.note,
    })
}

pub fn report_json(r: &RunReport) -> Value {
    let direct_fallbacks: serde_json::Map<String, Value> = r
        .direct_fallbacks
        .iter()
        .map(|(reason, n)| (reason.to_string(), json!(n)))
        .collect();
    let stages: Vec<Value> = r.stages.iter().map(stage_json).collect();
    let account_rows: Vec<Value> = accounts(r).iter().map(account_json).collect();
    let check_rows: Vec<Value> = checks(r)
        .iter()
        .map(|c| json!({"name": c.name, "ok": c.ok, "evaluated": c.evaluated, "detail": c.detail}))
        .collect();
    json!({
        "shape": r.shape.name(),
        "mode": r.mode.name(),
        "gzip": r.gzip,
        "declare_typed_columns": r.declare_typed_columns,
        "max_flush_delay_ms": r.max_flush_delay_ms,
        "flush_delay_set": r.flush_delay_set,
        "target_bytes": r.target_bytes,
        "budget_limit_bytes": r.budget_limit_bytes,
        "backstop_bytes": r.backstop_bytes,
        "budget_peak_bytes": r.budget_peak_bytes,
        "budget_sheds": r.budget_sheds,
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
        "direct_decode": r.direct_decode,
        "direct_requests": r.direct_requests,
        "direct_fallbacks": direct_fallbacks,
        "stages": stages,
        "accounts": account_rows,
        "checks": check_rows,
    })
}

pub fn report_table(r: &RunReport) -> String {
    use std::fmt::Write as _;
    let mut s = String::new();
    let _ = writeln!(
        s,
        "shape {} mode {} gzip {} typed columns {} flush_delay {} ms clients {} | loadavg {} -> {}",
        r.shape.name(),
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
        "target_bytes {} | backstop {} bytes | budget limit {} peak {} bytes sheds {}",
        r.target_bytes,
        r.backstop_bytes,
        r.budget_limit_bytes
            .map_or_else(|| "unlimited".to_string(), |n| format!("{n} bytes")),
        r.budget_peak_bytes,
        r.budget_sheds
    );
    let nonzero: Vec<String> = r
        .direct_fallbacks
        .iter()
        .filter(|(_, n)| *n > 0)
        .map(|(reason, n)| format!("{reason} {n}"))
        .collect();
    let _ = writeln!(
        s,
        "direct decode {} | direct-path requests {} of {} | fallbacks {} ({})",
        if r.direct_decode { "on" } else { "off" },
        r.direct_requests,
        r.requests,
        r.direct_fallbacks_total(),
        if nonzero.is_empty() {
            "every reason 0".to_string()
        } else {
            nonzero.join(", ")
        }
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
            "{:<24} {:>10} {:>12} {:<11} {}: {}{}",
            st.name,
            v,
            st.samples,
            st.source.clock(),
            st.source.name(),
            st.note,
            st.input_bytes
                .map_or_else(String::new, |n| format!("; {n} input bytes"))
        );
    }
    for a in accounts(r) {
        s.push_str(&account_table(&a));
    }
    for c in checks(r) {
        let _ = writeln!(
            s,
            "check {:<34} {} {}",
            c.name,
            match (c.evaluated, c.ok) {
                (false, _) => "n/e ",
                (true, true) => "ok  ",
                (true, false) => "FAIL",
            },
            c.detail
        );
    }
    s
}
