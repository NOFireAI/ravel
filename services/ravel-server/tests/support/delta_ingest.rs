//! Harness of the delta-temporality ingest tests: a started server over a store
//! whose `sys/compat` names a chosen `rseg` version, the OTLP requests the
//! tests send, and the reads they make.
//! Included with `#[path]` by each test binary that needs it.

#![allow(dead_code, unused_imports, clippy::expect_used)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::metrics::v1::exponential_histogram_data_point::Buckets;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
    HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
};
use prost::Message;
use ravel_catalog::compat::{
    CompatKeys, FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN, activate_family, create_compat,
};
use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};
use ravel_proto::sys::v1 as sysproto;
use ravel_segment::ValueKind;
use ravel_server::ingest_concurrency::IngestConcurrencyLimit;
use ravel_server::{FoldTaskConfig, LimitsConfig, Mode, Running, ServerConfig};
use ravel_types::TenantId;
use serde_json::Value as Json;

pub const TOKEN: &str = "testtoken";
pub const TENANT: &str = "acme";
pub const DEPLOYMENT_KEY: [u8; 32] = [0x57; 32];
pub const NS_PER_SEC: i64 = 1_000_000_000;

/// The refusals of a server whose active `rseg` version is 7 and of one without
/// a deployment key, before the point count.
pub const NOT_ACTIVE: &str = "delta temporality needs rseg version 8 to be activated; the active \
                              rseg version is 7; rejecting ";
pub const UNKEYED: &str = "delta temporality needs a keyed deployment; this process has no format \
                           activation policy; rejecting ";

pub use AggregationTemporality::{Cumulative, Delta};

/// Two minutes ago, at a whole second: where every test's points start.
pub fn base_s() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs();
    i64::try_from(now).expect("fits i64") - 120
}

pub fn compat_keys() -> CompatKeys {
    CompatKeys::from_file_keys(&[DEPLOYMENT_KEY]).expect("one key")
}

/// Create a `sys/compat` that names `rseg` 7 and the other families at what
/// this build writes.
pub async fn init_at_rseg_7(store: &dyn ObjectStoreBackend) {
    let families = [
        (FAMILY_RSEG, 7),
        (
            FAMILY_RLOG,
            u32::from(ravel_logseg::WriteVersion::CURRENT.number()),
        ),
        (
            FAMILY_RSPAN,
            u32::from(ravel_rspan::footer::WriteVersion::CURRENT.number()),
        ),
    ]
    .map(|(family, active_write_version)| sysproto::CompatFamily {
        family: family.to_string(),
        active_write_version,
        ..Default::default()
    });
    create_compat(
        store,
        &compat_keys(),
        sysproto::CompatRecord {
            compat_epoch: 1,
            families: families.into(),
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");
}

/// What `compat activate rseg 8` writes.
pub async fn activate_rseg_8(store: &dyn ObjectStoreBackend) {
    activate_family(
        store,
        &compat_keys(),
        FAMILY_RSEG,
        8,
        "test",
        base_s() * NS_PER_SEC,
    )
    .await
    .expect("activate rseg 8");
}

pub fn config(mode: Mode) -> ServerConfig {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    ServerConfig {
        emit_declared_stat_aggregates: true,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_millis(50),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 0,
        idle_flush_byte_floor: 0,
        mode,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: ravel_server::tenant::build_resolver(tokens, false),
        mtls_listener: None,
        fold_tenants: vec![TenantId::new(TENANT).hash()],
        fold: FoldTaskConfig {
            enabled: false,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: cfg!(feature = "otap"),
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: Some(Box::new(DEPLOYMENT_KEY)),
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: Duration::from_secs(7 * 86_400),
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: false,
        cache_max_bytes: 256 * 1024 * 1024,
        catalog_cache_max_bytes: 256 * 1024 * 1024,
        process_memory_budget_bytes: u64::MAX,
        process_memory_budget_is_fallback: false,
        cache_dir: None,
        catalog_resolve_concurrency: None,
        cpu_gate_permits: ravel_server::config::CpuGatePermits {
            read: 2,
            write: 2,
            ..Default::default()
        },
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: Duration::ZERO,
        ingest_concurrency_limit: IngestConcurrencyLimit::Unlimited,
    }
}

pub async fn start(store: &Arc<dyn ObjectStoreBackend>, config: ServerConfig) -> Running {
    ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

pub async fn stop(running: Running) {
    running.shutdown().await.expect("graceful shutdown");
}

pub fn number(ts_s: i64, value: f64) -> NumberDataPoint {
    NumberDataPoint {
        time_unix_nano: (ts_s * NS_PER_SEC) as u64,
        value: Some(NumberValue::AsDouble(value)),
        ..Default::default()
    }
}

pub fn metric(name: &str, data: Data) -> Metric {
    Metric {
        name: name.to_string(),
        data: Some(data),
        ..Default::default()
    }
}

/// A monotonic Sum: PromQL names it `<name>_total`.
pub fn sum(name: &str, temporality: AggregationTemporality, points: &[(i64, f64)]) -> Metric {
    metric(
        name,
        Data::Sum(Sum {
            data_points: points.iter().map(|&(ts, v)| number(ts, v)).collect(),
            aggregation_temporality: temporality as i32,
            is_monotonic: true,
        }),
    )
}

pub fn gauge(name: &str, points: &[(i64, f64)]) -> Metric {
    metric(
        name,
        Data::Gauge(Gauge {
            data_points: points.iter().map(|&(ts, v)| number(ts, v)).collect(),
        }),
    )
}

/// An explicit-bucket histogram over the bounds 1 and 2; each point is its
/// timestamp, its bucket counts and its sum.
pub fn histogram(
    name: &str,
    temporality: AggregationTemporality,
    points: &[(i64, [u64; 3], f64)],
) -> Metric {
    metric(
        name,
        Data::Histogram(Histogram {
            data_points: points
                .iter()
                .map(|&(ts, counts, sum)| HistogramDataPoint {
                    time_unix_nano: (ts * NS_PER_SEC) as u64,
                    count: counts.iter().sum(),
                    sum: Some(sum),
                    bucket_counts: counts.to_vec(),
                    explicit_bounds: vec![1.0, 2.0],
                    ..Default::default()
                })
                .collect(),
            aggregation_temporality: temporality as i32,
        }),
    )
}

/// An exponential histogram of scale 0 with every observation in `(1, 2]`.
pub fn exponential_histogram(
    name: &str,
    temporality: AggregationTemporality,
    points: &[(i64, u64, f64)],
) -> Metric {
    metric(
        name,
        Data::ExponentialHistogram(ExponentialHistogram {
            data_points: points
                .iter()
                .map(|&(ts, count, sum)| ExponentialHistogramDataPoint {
                    time_unix_nano: (ts * NS_PER_SEC) as u64,
                    count,
                    sum: Some(sum),
                    positive: Some(Buckets {
                        offset: 0,
                        bucket_counts: vec![count],
                    }),
                    ..Default::default()
                })
                .collect(),
            aggregation_temporality: temporality as i32,
        }),
    )
}

/// One point of an exponential histogram of scale 0 with two observations in
/// `[-2, -1)` and two in `(2, 4]`: OTLP bucket `i` covers `(2^i, 2^(i+1)]`, and
/// its mirror image on the negative side.
pub fn two_sided_exponential_histogram(
    name: &str,
    temporality: AggregationTemporality,
    ts: i64,
) -> Metric {
    let side = |offset| {
        Some(Buckets {
            offset,
            bucket_counts: vec![2],
        })
    };
    metric(
        name,
        Data::ExponentialHistogram(ExponentialHistogram {
            data_points: vec![ExponentialHistogramDataPoint {
                time_unix_nano: (ts * NS_PER_SEC) as u64,
                count: 4,
                sum: Some(3.0),
                positive: side(1),
                negative: side(0),
                ..Default::default()
            }],
            aggregation_temporality: temporality as i32,
        }),
    )
}

pub fn request(metrics: Vec<Metric>) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// One answer of an ingest endpoint.
#[derive(Debug)]
pub struct Answer {
    /// The HTTP status, or 200 for gRPC `OK` and 503 for `UNAVAILABLE`.
    pub status: u16,
    /// The error text of a refused request.
    pub text: String,
    pub partial: Option<ExportMetricsPartialSuccess>,
    /// The commit tokens header, empty when the write made none.
    pub tokens: String,
}

impl Answer {
    /// The request was acknowledged whole.
    pub fn assert_accepted(&self) -> &Self {
        assert_eq!(self.status, 200, "{self:?}");
        assert_eq!(self.partial, None, "{self:?}");
        self
    }

    /// The request was acknowledged with exactly `count` points rejected, under
    /// `cause` and nothing else.
    pub fn assert_rejected(&self, count: i64, cause: &str) -> &Self {
        assert_eq!(self.status, 200, "{self:?}");
        let partial = self.partial.as_ref().expect("a partial success");
        assert_eq!(partial.rejected_data_points, count, "{self:?}");
        let points = if count == 1 {
            format!("{cause}1 data points")
        } else {
            format!("{cause}{count} data points (x{count})")
        };
        assert_eq!(partial.error_message, points);
        self
    }

    /// The request was refused with a retryable status and nothing acknowledged.
    pub fn assert_view_stale(&self) -> &Self {
        assert_eq!(self.status, 503, "{self:?}");
        assert!(
            self.text.contains("sys/compat view is stale"),
            "{}",
            self.text
        );
        assert_eq!((&self.partial, self.tokens.as_str()), (&None, ""));
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Http,
    Grpc,
}

/// Send `request` over `transport`, in `mode`.
pub async fn export_over(
    transport: Transport,
    http: SocketAddr,
    grpc: Option<SocketAddr>,
    mode: &'static str,
    request: ExportMetricsServiceRequest,
) -> Answer {
    match transport {
        Transport::Http => {
            let response = reqwest::Client::new()
                .post(format!("http://{http}/v1/metrics"))
                .header("x-ravel-ingest-mode", mode)
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("content-type", "application/x-protobuf")
                .body(request.encode_to_vec())
                .send()
                .await
                .expect("export completes");
            let status = response.status().as_u16();
            let tokens = response
                .headers()
                .get("x-ravel-commit-token")
                .map(|v| v.to_str().expect("ascii").to_string())
                .unwrap_or_default();
            let body = response.bytes().await.expect("body");
            if status == 200 {
                let decoded = ExportMetricsServiceResponse::decode(body).expect("OTLP response");
                Answer {
                    status,
                    text: String::new(),
                    partial: decoded.partial_success,
                    tokens,
                }
            } else {
                Answer {
                    status,
                    text: String::from_utf8_lossy(&body).into_owned(),
                    partial: None,
                    tokens,
                }
            }
        }
        Transport::Grpc => {
            let addr = grpc.expect("a gRPC listener");
            let mut client = MetricsServiceClient::connect(format!("http://{addr}"))
                .await
                .expect("gRPC client connects");
            let mut message = tonic::Request::new(request);
            let metadata = message.metadata_mut();
            metadata.insert(
                "authorization",
                format!("Bearer {TOKEN}").parse().expect("ascii metadata"),
            );
            metadata.insert(
                "x-ravel-ingest-mode",
                tonic::metadata::MetadataValue::from_static(mode),
            );
            match client.export(message).await {
                Ok(response) => Answer {
                    status: 200,
                    text: String::new(),
                    tokens: response
                        .metadata()
                        .get("x-ravel-commit-token")
                        .map(|v| v.to_str().expect("ascii").to_string())
                        .unwrap_or_default(),
                    partial: response.into_inner().partial_success,
                },
                Err(status) => Answer {
                    status: match status.code() {
                        tonic::Code::Unavailable => 503,
                        other => panic!("unexpected gRPC status {other:?}: {status:?}"),
                    },
                    text: status.message().to_string(),
                    partial: None,
                    tokens: String::new(),
                },
            }
        }
    }
}

/// [`export_over`] a started server.
pub async fn export(
    running: &Running,
    transport: Transport,
    mode: &'static str,
    metrics: Vec<Metric>,
) -> Answer {
    export_over(
        transport,
        running.http_addr,
        running.grpc_addr,
        mode,
        request(metrics),
    )
    .await
}

/// A strict export over OTLP HTTP that is acknowledged whole.
pub async fn store_metrics(running: &Running, metrics: Vec<Metric>) {
    export(running, Transport::Http, "strict", metrics)
        .await
        .assert_accepted();
}

/// The `data.result` of an instant query at `time_s`, as `(labels, value)`.
pub async fn query(running: &Running, promql: &str, time_s: i64) -> Json {
    let response = reqwest::Client::new()
        .get(format!("http://{}/api/v1/query", running.http_addr))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[("query", promql), ("time", &time_s.to_string())])
        .send()
        .await
        .expect("query completes");
    let status = response.status();
    let body: Json = response.json().await.expect("query response is JSON");
    assert_eq!(status, 200, "{promql}: {body}");
    assert!(body.get("warnings").is_none(), "{promql}: {body}");
    body["data"]["result"].clone()
}

/// The values of an instant vector, `[]` when it is empty.
pub async fn values(running: &Running, promql: &str, time_s: i64) -> Vec<String> {
    query(running, promql, time_s)
        .await
        .as_array()
        .expect("an instant vector")
        .iter()
        .map(|series| series["value"][1].as_str().expect("a value").to_string())
        .collect()
}

pub async fn scrape(running: &Running) -> String {
    reqwest::get(format!("http://{}/metrics", running.http_addr))
        .await
        .expect("metrics scrape completes")
        .text()
        .await
        .expect("metrics body is text")
}

/// The sum of the samples of `family` whose label set holds every one of
/// `labels`.
pub fn counter(body: &str, family: &str, labels: &[&str]) -> u64 {
    body.lines()
        .filter_map(|line| line.strip_prefix(family)?.strip_prefix('{'))
        .filter(|rest| labels.iter().all(|label| rest.contains(label)))
        .map(|rest| {
            let (_, value) = rest.rsplit_once(' ').expect("a sample ends in its value");
            value.parse::<u64>().expect("a counter value")
        })
        .sum()
}

/// The metrics points refused as structural, which is where a refused delta
/// point counts.
pub async fn structural(running: &Running) -> u64 {
    counter(
        &scrape(running).await,
        "ravel_admission_rejected_total",
        &[r#"signal="metrics""#, r#"reason="structural""#],
    )
}

/// One metrics data object: its key, its RSEG version, and the kind and sample
/// count of each series, sorted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    pub key: String,
    pub version: u16,
    pub series: Vec<(ValueKind, u64)>,
}

/// Every metrics data object in `store`, committed or not, in key order.
pub async fn stored(store: &dyn ObjectStoreBackend) -> Vec<Stored> {
    let limits = ravel_segment::ReaderLimits::default();
    let mut objects = Vec::new();
    for meta in list_all(store, "t/").await.expect("list") {
        if !meta.key.ends_with(".rseg") {
            continue;
        }
        let bytes = store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get data object")
            .data;
        let loc = ravel_segment::open_from_full(&bytes, limits).expect("open segment");
        let mut series: Vec<(ValueKind, u64)> =
            ravel_segment::decode_catalog_v5(&loc.footer, loc.version, &bytes, limits)
                .expect("decode catalog")
                .iter()
                .map(|e| {
                    let samples = e.runs.iter().map(|run| u64::from(run.sample_count)).sum();
                    (e.entry.value_kind, samples)
                })
                .collect();
        series.sort_unstable();
        objects.push(Stored {
            key: meta.key,
            version: loc.version,
            series,
        });
    }
    objects
}

/// The version and the series of every stored data object.
pub async fn stored_series(store: &dyn ObjectStoreBackend) -> Vec<(u16, Vec<(ValueKind, u64)>)> {
    stored(store)
        .await
        .into_iter()
        .map(|object| (object.version, object.series))
        .collect()
}
