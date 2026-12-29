//! Phase 3 gateway wiring: drive one encoded OTAP metrics batch
//! through the `otap`-gated `ArrowMetricsService` in-process and assert the
//! strict ack carries a commit token, then that the stored, queryable data
//! matches what the equivalent OTLP request produces on the same server.
//!
//! Compiled only under the `otap` feature (the whole gRPC service is), so this
//! file is empty in the default build.
#![cfg(feature = "otap")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use ravel_ingest::{AdmissionLimits, CountLimit, RateLimit};
use ravel_object_store::fault::{FaultStore, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};
use ravel_otap::encode::{
    AttrRow, AttrValue, DataPointRow, MetricKind, MetricRow, MetricsStreamEncoder,
    ResourceAssignment,
};
use ravel_otap::proto::experimental::arrow::v1::arrow_metrics_service_client::ArrowMetricsServiceClient;
use ravel_otap::proto::experimental::arrow::v1::{BatchArrowRecords, BatchStatus, StatusCode};
use ravel_server::ingest_concurrency::IngestConcurrencyLimit;
use ravel_server::{FoldTaskConfig, LimitsConfig, Mode, ServerConfig};
use ravel_types::TenantId;

const TOKEN: &str = "testtoken";
const VALUE: f64 = 42.5;

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos() as i64
}

async fn start_test_server() -> ravel_server::Running {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new("acme"));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let store = Arc::new(MemoryStore::new());
    let config = ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: FoldTaskConfig {
            enabled: false,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: true,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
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
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    };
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

/// Like [`start_test_server`] but with `acme`'s admission limits overridden to
/// `tenant_limits`; every other layer keeps this service's shipped defaults.
async fn start_test_server_with_limits(tenant_limits: AdmissionLimits) -> ravel_server::Running {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new("acme"));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let store = Arc::new(MemoryStore::new());
    let mut tenants = HashMap::new();
    tenants.insert(TenantId::new("acme"), tenant_limits);
    let config = ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: FoldTaskConfig {
            enabled: false,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: true,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        limits: LimitsConfig {
            defaults: ravel_server::config::limits::shipped_defaults(),
            tenants,
            ..LimitsConfig::default()
        },
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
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
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    };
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

/// Like [`start_test_server`] but backed by `store` (a `FaultStore`, so a test
/// can hold a data-object PUT open and keep an admitted OTAP batch genuinely
/// in-flight) with the process-wide in-flight ingest ceiling set to `limit`.
/// One shard, so every write lands on the same flush.
async fn start_test_server_fault(
    store: Arc<dyn ObjectStoreBackend>,
    limit: IngestConcurrencyLimit,
) -> ravel_server::Running {
    start_test_server_fault_with_hold(store, limit, Default::default()).await
}

/// [`start_test_server_fault`] with the ADR-3718 ingest hold configured as
/// `ingest_hold` (its default, max wait 0, leaves the gate off).
async fn start_test_server_fault_with_hold(
    store: Arc<dyn ObjectStoreBackend>,
    limit: IngestConcurrencyLimit,
    ingest_hold: ravel_server::config::IngestHoldConfig,
) -> ravel_server::Running {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new("acme"));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let config = ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: FoldTaskConfig {
            enabled: false,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: true,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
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
        cpu_gate_permits: Default::default(),
        ingest_hold,
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: limit,
    };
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

/// One encoded OTAP batch: a single gauge `metric_name` with one point at
/// `ts_ns` valued [`VALUE`] and no attributes. This is the columnar
/// equivalent of [`otlp_gauge_request`] below.
fn otap_gauge_batch(
    metric_name: &str,
    ts_ns: i64,
) -> ravel_otap::proto::experimental::arrow::v1::BatchArrowRecords {
    let metrics = vec![MetricRow {
        name: metric_name.to_string(),
        kind: MetricKind::Gauge,
        data_points: vec![DataPointRow {
            time_unix_nano: ts_ns,
            value: VALUE,
            flags: 0,
            exemplars: vec![],
            attrs: vec![],
        }],
    }];
    let mut encoder = MetricsStreamEncoder::new("otap-grpc-test").expect("new encoder");
    encoder.encode_batch(0, &metrics).expect("encode batch")
}

/// The OTLP equivalent: one gauge, one point, no resource (so no synthesized
/// `job`/`instance`), matching [`otap_gauge_batch`], which assigns no
/// resource. The two paths must therefore produce byte-identical
/// series identity and value.
fn otlp_gauge_request(metric_name: &str, ts_ns: i64) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: metric_name.to_string(),
                    data: Some(MetricData::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: ts_ns as u64,
                            value: Some(NumberValue::AsDouble(VALUE)),
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// Encode a sequence of batches through one stateful [`MetricsStreamEncoder`],
/// so batch N>0 references the schema/dictionaries batch 0 established -- i.e.
/// the same IPC-stream statefulness the server-side decoder tracks. Each spec
/// is the list of distinct gauge names (one point each) for that batch.
fn otap_stream_batches(specs: &[&[&str]], ts_ns: i64) -> Vec<BatchArrowRecords> {
    let mut encoder = MetricsStreamEncoder::new("otap-grpc-test").expect("new encoder");
    specs
        .iter()
        .enumerate()
        .map(|(i, names)| {
            let metrics: Vec<MetricRow> = names
                .iter()
                .map(|name| MetricRow {
                    name: (*name).to_string(),
                    kind: MetricKind::Gauge,
                    data_points: vec![DataPointRow {
                        time_unix_nano: ts_ns,
                        value: VALUE,
                        flags: 0,
                        exemplars: vec![],
                        attrs: vec![],
                    }],
                })
                .collect();
            encoder
                .encode_batch(i as i64, &metrics)
                .expect("encode batch")
        })
        .collect()
}

/// Encode a single-series gauge batch of `count` points onto `encoder` as
/// batch `batch_id`. Timestamps and values are distinct per point so the batch
/// does not compress away, letting the wire size scale with `count` -- used to
/// build a batch that exceeds a byte-rate burst on size alone. One metric name
/// keeps the name dictionary from overflowing its key type.
fn encode_point_batch(
    encoder: &mut MetricsStreamEncoder,
    batch_id: i64,
    name: &str,
    count: usize,
    ts_ns: i64,
) -> BatchArrowRecords {
    let data_points: Vec<DataPointRow> = (0..count)
        .map(|i| DataPointRow {
            time_unix_nano: ts_ns + i as i64,
            value: VALUE + i as f64,
            flags: 0,
            exemplars: vec![],
            attrs: vec![],
        })
        .collect();
    encoder
        .encode_batch(
            batch_id,
            &[MetricRow {
                name: name.to_string(),
                kind: MetricKind::Gauge,
                data_points,
            }],
        )
        .expect("encode batch")
}

/// Opens one `ArrowMetrics` stream, sends every batch in `batches`, and
/// collects every `BatchStatus` the server replies with until the response
/// stream ends. A shorter reply than `batches` means the server tore the
/// stream down before consuming the rest.
async fn open_stream_send(
    grpc_addr: std::net::SocketAddr,
    batches: Vec<BatchArrowRecords>,
) -> Vec<BatchStatus> {
    let mut client = ArrowMetricsServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .expect("connect to gRPC listener");
    let mut request = tonic::Request::new(futures::stream::iter(batches));
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {TOKEN}").parse().expect("valid metadata"),
    );
    request.metadata_mut().insert(
        "x-ravel-ingest-mode",
        tonic::metadata::MetadataValue::from_static("strict"),
    );
    let mut inbound = client
        .arrow_metrics(request)
        .await
        .expect("arrow_metrics stream opens")
        .into_inner();
    let mut statuses = Vec::new();
    while let Some(status) = inbound.message().await.expect("read batch status") {
        statuses.push(status);
    }
    statuses
}

/// Sends one OTAP batch over the bidirectional `ArrowMetrics` stream and
/// returns the single `BatchStatus` the server replies with. The stream asks
/// for strict (`x-ravel-ingest-mode: strict`), so the ack blocks until the
/// batch is durable and carries commit tokens.
async fn send_one_batch(
    grpc_addr: std::net::SocketAddr,
    batch: ravel_otap::proto::experimental::arrow::v1::BatchArrowRecords,
) -> ravel_otap::proto::experimental::arrow::v1::BatchStatus {
    let mut client = ArrowMetricsServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .expect("connect to gRPC listener");
    let mut request = tonic::Request::new(futures::stream::iter(vec![batch]));
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {TOKEN}").parse().expect("valid metadata"),
    );
    request.metadata_mut().insert(
        "x-ravel-ingest-mode",
        tonic::metadata::MetadataValue::from_static("strict"),
    );
    let mut inbound = client
        .arrow_metrics(request)
        .await
        .expect("arrow_metrics stream opens")
        .into_inner();
    inbound
        .message()
        .await
        .expect("read batch status")
        .expect("exactly one batch status")
}

/// Instant query for `metric_name`, returning the single result series as
/// JSON. `min_commit_token` pins read-your-write visibility.
async fn query_one_series(
    http_addr: std::net::SocketAddr,
    metric_name: &str,
    min_commit_token: &str,
) -> serde_json::Value {
    let client = reqwest::Client::new();
    let response = client
        .get(format!("http://{http_addr}/api/v1/query"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[
            ("query", metric_name),
            ("min_commit_token", min_commit_token),
        ])
        .send()
        .await
        .expect("query request succeeds");
    assert_eq!(response.status(), 200, "query should succeed");
    let body: serde_json::Value = response.json().await.expect("query response is JSON");
    assert_eq!(body["status"], "success", "query body: {body}");
    let result = body["data"]["result"]
        .as_array()
        .expect("result is an array")
        .clone();
    assert_eq!(result.len(), 1, "expected exactly one series: {body}");
    result.into_iter().next().unwrap()
}

fn series_value(series: &serde_json::Value) -> f64 {
    series["value"][1]
        .as_str()
        .expect("value is a string")
        .parse()
        .expect("value parses as f64")
}

/// A single OTAP batch acks OK with a non-empty commit token, and the sample
/// it carried is queryable at that token with the right series and value.
#[tokio::test]
async fn otap_batch_acks_with_commit_token_and_round_trips() {
    let running = start_test_server().await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");

    let ts = now_ns();
    let status = send_one_batch(grpc_addr, otap_gauge_batch("otap_gauge", ts)).await;

    assert_eq!(status.batch_id, 0, "ack names the batch it acks");
    assert_eq!(
        status.status_code,
        StatusCode::Ok as i32,
        "strict OTAP write should ack OK, got message: {}",
        status.status_message
    );
    assert!(
        !status.status_message.is_empty(),
        "strict ack must carry a commit token"
    );

    let series = query_one_series(running.http_addr, "otap_gauge", &status.status_message).await;
    assert_eq!(series["metric"]["__name__"], "otap_gauge");
    assert!(
        (series_value(&series) - VALUE).abs() < f64::EPSILON,
        "unexpected value: {series}"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// The stored, queryable result of an OTAP batch is identical to the OTLP
/// request's for the same logical metric: same series identity (the whole
/// `metric` label map) and same value. This is the phase-2 differential gate
/// (docs/otap-ingest.md) observed end to end through the gateway rather than
/// at the normalizer.
#[tokio::test]
async fn otap_and_otlp_produce_identical_stored_series() {
    let running = start_test_server().await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");
    let http_base = format!("http://{}", running.http_addr);
    let ts = now_ns();

    // OTAP path over gRPC.
    let otap_status = send_one_batch(grpc_addr, otap_gauge_batch("gauge_otap", ts)).await;
    assert_eq!(otap_status.status_code, StatusCode::Ok as i32);

    // OTLP path over HTTP, equivalent input.
    let http = reqwest::Client::new();
    let otlp_response = http
        .post(format!("{http_base}/v1/metrics"))
        .header("x-ravel-ingest-mode", "strict")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .body(otlp_gauge_request("gauge_otlp", ts).encode_to_vec())
        .send()
        .await
        .expect("OTLP export succeeds");
    assert_eq!(otlp_response.status(), 200);
    let otlp_token = otlp_response
        .headers()
        .get("x-ravel-commit-token")
        .expect("OTLP commit token header")
        .to_str()
        .expect("token header is ascii")
        .to_string();

    let otap_series =
        query_one_series(running.http_addr, "gauge_otap", &otap_status.status_message).await;
    let otlp_series = query_one_series(running.http_addr, "gauge_otlp", &otlp_token).await;

    // Values match.
    assert!((series_value(&otap_series) - series_value(&otlp_series)).abs() < f64::EPSILON);

    // Series identity matches: both `metric` maps carry only `__name__` (their
    // own metric name) and no other labels. Comparing the maps with the name
    // removed proves the OTAP path admitted the same label set OTLP did.
    let strip_name = |mut m: serde_json::Value| {
        let obj = m.as_object_mut().expect("metric is an object");
        obj.remove("__name__");
        m
    };
    assert_eq!(
        strip_name(otap_series["metric"].clone()),
        strip_name(otlp_series["metric"].clone()),
        "OTAP and OTLP series carry different labels"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// Resource attributes of [`otap_resource_gauge_batch`] and
/// [`otlp_resource_gauge_request`]: the job/instance sources, one allowlisted
/// key, and one key outside the allowlist that both paths must drop and count.
const RESOURCE_ATTRS: [(&str, &str); 5] = [
    ("service.namespace", "shop"),
    ("service.name", "checkout"),
    ("service.instance.id", "pod-1"),
    ("host.name", "h1"),
    ("telemetry.sdk.name", "opentelemetry"),
];

/// One gauge point carrying a `route` point attribute, under one resource
/// carrying [`RESOURCE_ATTRS`] in the RESOURCE_ATTRS table.
fn otap_resource_gauge_batch(metric_name: &str, ts_ns: i64) -> BatchArrowRecords {
    let metrics = vec![MetricRow {
        name: metric_name.to_string(),
        kind: MetricKind::Gauge,
        data_points: vec![DataPointRow {
            time_unix_nano: ts_ns,
            value: VALUE,
            flags: 0,
            exemplars: vec![],
            attrs: vec![AttrRow {
                key: "route".to_string(),
                value: AttrValue::Str("/a".to_string()),
            }],
        }],
    }];
    let resources = vec![
        RESOURCE_ATTRS
            .iter()
            .map(|(k, v)| AttrRow {
                key: (*k).to_string(),
                value: AttrValue::Str((*v).to_string()),
            })
            .collect::<Vec<_>>(),
    ];
    let assignment = ResourceAssignment {
        resources: &resources,
        metrics: &[Some(0)],
        ..ResourceAssignment::default()
    };
    let mut encoder = MetricsStreamEncoder::new("otap-grpc-test").expect("new encoder");
    encoder
        .encode_batch_resources(0, &metrics, &[""], &[], &[], &[], &[], &assignment)
        .expect("encode batch")
}

/// The OTLP equivalent of [`otap_resource_gauge_batch`].
fn otlp_resource_gauge_request(metric_name: &str, ts_ns: i64) -> ExportMetricsServiceRequest {
    let kv = |k: &str, v: &str| KeyValue {
        key: k.to_string(),
        value: Some(AnyValue {
            value: Some(AnyValueKind::StringValue(v.to_string())),
        }),
        ..Default::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: RESOURCE_ATTRS.iter().map(|(k, v)| kv(k, v)).collect(),
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: metric_name.to_string(),
                    data: Some(MetricData::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: ts_ns as u64,
                            value: Some(NumberValue::AsDouble(VALUE)),
                            attributes: vec![kv("route", "/a")],
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// The value of the single metrics-signal
/// `ravel_ingest_resource_attrs_dropped_total` sample on `/metrics`. Fails
/// unless exactly one such sample is rendered.
async fn resource_attrs_dropped(http_base: &str) -> u64 {
    let body = reqwest::Client::new()
        .get(format!("{http_base}/metrics"))
        .send()
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    let samples: Vec<&str> = body
        .lines()
        .filter(|l| l.starts_with("ravel_ingest_resource_attrs_dropped_total{"))
        .filter(|l| l.contains("signal=\"metrics\""))
        .collect();
    assert_eq!(samples.len(), 1, "one metrics sample expected: {samples:?}");
    samples[0]
        .rsplit(' ')
        .next()
        .and_then(|v| v.parse().ok())
        .expect("sample value parses as u64")
}

/// A point under an OTAP resource is stored with the labels the OTLP path
/// gives the same point under the same resource: `job` from
/// service.namespace/service.name, `instance` from service.instance.id, the
/// allowlisted `host_name`, and its own point attribute (ADR-2708 D4). The
/// attribute outside the allowlist is dropped on both paths and moves
/// `ravel_ingest_resource_attrs_dropped_total` by one per request on each.
#[tokio::test]
async fn otap_resource_labels_match_otlp_stored_series() {
    let running = start_test_server().await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");
    let http_base = format!("http://{}", running.http_addr);
    let ts = now_ns();

    let otap_status = send_one_batch(grpc_addr, otap_resource_gauge_batch("res_otap", ts)).await;
    assert_eq!(
        otap_status.status_code,
        StatusCode::Ok as i32,
        "OTAP batch should ack OK: {}",
        otap_status.status_message
    );
    assert_eq!(resource_attrs_dropped(&http_base).await, 1);

    let otlp_response = reqwest::Client::new()
        .post(format!("{http_base}/v1/metrics"))
        .header("x-ravel-ingest-mode", "strict")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .body(otlp_resource_gauge_request("res_otlp", ts).encode_to_vec())
        .send()
        .await
        .expect("OTLP export succeeds");
    assert_eq!(otlp_response.status(), 200);
    let otlp_token = otlp_response
        .headers()
        .get("x-ravel-commit-token")
        .expect("OTLP commit token header")
        .to_str()
        .expect("token header is ascii")
        .to_string();
    assert_eq!(resource_attrs_dropped(&http_base).await, 2);

    let otap_series =
        query_one_series(running.http_addr, "res_otap", &otap_status.status_message).await;
    let otlp_series = query_one_series(running.http_addr, "res_otlp", &otlp_token).await;
    let strip_name = |mut m: serde_json::Value| {
        let obj = m.as_object_mut().expect("metric is an object");
        obj.remove("__name__");
        m
    };
    let expected = serde_json::json!({
        "job": "shop/checkout",
        "instance": "pod-1",
        "host_name": "h1",
        "route": "/a",
    });
    assert_eq!(strip_name(otlp_series["metric"].clone()), expected);
    assert_eq!(
        strip_name(otap_series["metric"].clone()),
        expected,
        "OTAP series must carry the OTLP resource labels"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// A byte-rate rejection mid-stream must not
/// tear the gRPC stream down instead of keeping it alive. Keeping it alive
/// would leave the stateful per-`DecoderKey` Arrow IPC decoder desynced,
/// because the rejected (pre-decode) batch's Schema/DictionaryBatch messages
/// never reached it. Proven two ways: the stream ends right after the
/// rejection (a third queued batch never gets a status), and a fresh
/// reconnect -- which gets a fresh `StreamState` -- ingests cleanly.
#[tokio::test]
async fn byte_rate_rejection_tears_down_stream_and_reconnect_is_clean() {
    let ts = now_ns();

    // One stateful encoder for the three in-stream batches: a small first
    // batch, a big second batch, and a third that must never be processed.
    // The big batch's wire size must exceed the burst so its rejection is a
    // function of size alone (a request larger than the burst can never hold
    // enough tokens, regardless of refill) -- no dependence on wall-clock
    // refill timing. It rides the same encoder as the small first batch, so it
    // carries no schema/dictionaries of its own; its point count alone must
    // carry it past the burst.
    let mut encoder = MetricsStreamEncoder::new("otap-grpc-test").expect("new encoder");
    let small0 = encode_point_batch(&mut encoder, 0, "byte_rate_ok", 1, ts);
    let big1 = encode_point_batch(&mut encoder, 1, "byte_rate_big", 20_000, ts);
    let after2 = encode_point_batch(&mut encoder, 2, "byte_rate_after", 1, ts);
    let small_len = small0.encoded_len() as u64;
    let big_len = big1.encoded_len() as u64;
    let batches = vec![small0, big1, after2];

    // Burst admits two small batches (the first in-stream batch and, later, the
    // reconnect batch) with headroom to spare, but is smaller than the big
    // batch. per_sec is minimal so the outcome does not lean on refill.
    let burst = small_len * 3;
    assert!(
        big_len > burst,
        "big batch ({big_len}) must exceed the burst ({burst}) so its rejection is size-deterministic"
    );

    let running = start_test_server_with_limits(AdmissionLimits {
        ingest_byte_rate: RateLimit::Bounded { per_sec: 1, burst },
        ..AdmissionLimits::default()
    })
    .await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");

    let statuses = open_stream_send(grpc_addr, batches).await;
    assert_eq!(
        statuses.len(),
        2,
        "byte-rate rejection must tear the stream down: the third batch must never get a status, got {statuses:?}"
    );
    assert_eq!(
        statuses[0].status_code,
        StatusCode::Ok as i32,
        "first (in-budget) batch acks OK: {}",
        statuses[0].status_message
    );
    assert_eq!(
        statuses[1].status_code,
        StatusCode::ResourceExhausted as i32,
        "over-rate batch is RESOURCE_EXHAUSTED, then ends the stream"
    );

    // Reconnect on a fresh stream: it gets a fresh `StreamState` decoder and
    // ingests cleanly. The burst headroom (3x a small batch, only one consumed
    // so far) covers this without waiting on refill.
    let reconnect = open_stream_send(
        grpc_addr,
        otap_stream_batches(&[&["byte_rate_reconnect"]], ts),
    )
    .await;
    assert_eq!(
        reconnect.len(),
        1,
        "reconnect delivers one status: {reconnect:?}"
    );
    assert_eq!(
        reconnect[0].status_code,
        StatusCode::Ok as i32,
        "a fresh reconnect must start clean: {}",
        reconnect[0].status_message
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// When the active-series cap drops
/// some of a batch's points, the ack stays OK (ADR-0051 layer 4 is "OK +
/// partial success") but must signal the drop, not read as a clean ack. The
/// `status_message` leads with a `partial-success:` line carrying the exact
/// dropped-point count.
#[tokio::test]
async fn active_series_cap_partial_success_reports_drop_count() {
    const CAP: usize = 2;
    const FLOOD: usize = 5;

    let running = start_test_server_with_limits(AdmissionLimits {
        max_active_series: CountLimit::Bounded(CAP as u64),
        ..AdmissionLimits::default()
    })
    .await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");

    let ts = now_ns();
    let names: Vec<String> = (0..FLOOD).map(|i| format!("otap_cap_{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let batches = otap_stream_batches(&[&refs], ts);
    let batch = batches.into_iter().next().expect("one batch");

    let status = send_one_batch(grpc_addr, batch).await;

    assert_eq!(
        status.status_code,
        StatusCode::Ok as i32,
        "a cap breach is a partial success, still OK: {}",
        status.status_message
    );
    let dropped = FLOOD - CAP;
    assert!(
        status.status_message.contains("partial-success"),
        "ack must signal the drop rather than read as a fully-accepted batch: {:?}",
        status.status_message
    );
    assert!(
        status
            .status_message
            .contains(&format!("{dropped} data points rejected")),
        "ack must report the dropped-point count ({dropped}): {:?}",
        status.status_message
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// How many durable metrics data objects `store` holds for tenant `acme`.
async fn durable_metric_object_count(store: &dyn ObjectStoreBackend) -> usize {
    let prefix = format!("t/{}/m/l0/", TenantId::new("acme").hash().to_hex());
    list_all(store, &prefix)
        .await
        .expect("list metrics data objects")
        .len()
}

/// the OTAP gRPC ingest path is gated by the same process-wide
/// in-flight ingest ceiling OTLP is, so a burst of OTAP exports
/// cannot bypass the admission-shed backpressure. With the ceiling at 1, one
/// admitted batch parked before enqueue on a held provisioning read occupies
/// the only slot; a second batch on a fresh stream is shed with
/// `RESOURCE_EXHAUSTED` (OTLP's shed status),
/// ingests nothing, and -- like the byte-rate rejection -- tears its stream
/// down so a batch queued behind it never gets a status. Once the held batch
/// releases its permit, the next export succeeds.
///
/// Drives the real `ArrowMetricsService::arrow_metrics` handler over gRPC, not
/// a private helper. To watch this test fail (proving the gate bites, not just
/// a passing wire-up), delete the `try_admit` block at the top of
/// `otap_grpc::process_batch`: the shed batch would then be admitted, ack OK
/// instead of `RESOURCE_EXHAUSTED`, and the stream would not tear down.
#[tokio::test]
async fn otap_batch_over_inflight_ceiling_is_shed() {
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), Default::default()));
    let store: Arc<dyn ObjectStoreBackend> = fault.clone();
    let running = start_test_server_fault(store.clone(), IngestConcurrencyLimit::Bounded(1)).await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");

    // The permit is returned at enqueue, so a held flush would not keep it.
    // The first write of a tenant reads its provisioning record after
    // admission and before enqueue; holding that one read parks the admitted
    // batch with the permit. `Nth(1)` leaves later reads free, since a hold
    // gate has no disarm.
    let prov_key = format!("t/{}/m/prov", TenantId::new("acme").hash().to_hex());
    let gate = fault.hold(Op::Get, Some(prov_key), Occurrence::Nth(1));

    let ts = now_ns();

    // The single admitted batch: parked before enqueue, it holds the only
    // permit for the whole window below.
    let held =
        tokio::spawn(async move { send_one_batch(grpc_addr, otap_gauge_batch("held", ts)).await });

    tokio::time::timeout(Duration::from_secs(10), gate.wait_until_held(1))
        .await
        .expect("the admitted batch reaches the provisioning read");
    assert!(
        !held.is_finished(),
        "the admitted batch must still be in flight, parked before enqueue"
    );

    // A second stream with two batches: the first is shed over the ceiling and
    // tears the stream down, so the second never gets a status. Proves both the
    // shed and the teardown, the way the byte-rate test does.
    let shed_statuses = open_stream_send(
        grpc_addr,
        otap_stream_batches(&[&["shed_a"], &["shed_b"]], ts),
    )
    .await;
    assert_eq!(
        shed_statuses.len(),
        1,
        "an in-flight-ceiling shed must tear the stream down: the second batch must never get a status, got {shed_statuses:?}"
    );
    assert_eq!(
        shed_statuses[0].status_code,
        StatusCode::ResourceExhausted as i32,
        "a batch over the in-flight ceiling must be shed as RESOURCE_EXHAUSTED, matching OTLP: {}",
        shed_statuses[0].status_message
    );
    assert!(
        shed_statuses[0]
            .status_message
            .contains("process in-flight ingest-request limit reached"),
        "shed message must be the in-flight-ceiling reason, not another RESOURCE_EXHAUSTED (byte rate, buffer budget): {:?}",
        shed_statuses[0].status_message
    );

    // Release the held read and let the admitted batch finish, freeing the slot.
    for id in gate.held() {
        gate.release(id);
    }
    let held_status = tokio::time::timeout(Duration::from_secs(10), held)
        .await
        .expect("held batch completes within 10s")
        .expect("held task joins");
    assert_eq!(
        held_status.status_code,
        StatusCode::Ok as i32,
        "the admitted batch must ack OK once its read is released: {}",
        held_status.status_message
    );

    // With the permit freed, the next export succeeds.
    let after = send_one_batch(grpc_addr, otap_gauge_batch("after", ts)).await;
    assert_eq!(
        after.status_code,
        StatusCode::Ok as i32,
        "once a permit frees, the next OTAP export must be admitted: {}",
        after.status_message
    );

    // The shed batch ingested nothing: only the two admitted batches ("held"
    // and "after", each its own flush) ever became durable. A third object
    // would mean the shed batch reached the write path.
    assert_eq!(
        durable_metric_object_count(store.as_ref()).await,
        2,
        "the shed batch must write nothing durable: only the two admitted batches' flushes persist"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// Scrapes `/metrics` and returns the value of the single sample whose line
/// starts with `prefix`, or 0 when the family has not been emitted yet.
async fn scrape_counter(http_base: &str, prefix: &str) -> u64 {
    let body = reqwest::Client::new()
        .get(format!("{http_base}/metrics"))
        .send()
        .await
        .expect("metrics scrape completes")
        .text()
        .await
        .expect("metrics body is text");
    body.lines()
        .find(|line| line.starts_with(prefix))
        .and_then(|line| line.rsplit(' ').next())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0)
}

/// ADR-3718's flush-backlog hold must reach OTAP batches, not just unary OTLP
/// exports: `GrpcIngestAdmissionService` takes no permit for the OTAP arm (it
/// passes the stream straight through, since each batch admits itself inside
/// `process_batch`), so the hold at the gRPC layer never runs for it, and the
/// only place left to apply ADR-3718 is the per-batch `try_admit` site itself.
/// Forced congested with a 200 ms max wait, a batch on a fresh stream is
/// refused `RESOURCE_EXHAUSTED` with the hold message, ingests nothing, and --
/// like the in-flight-ceiling shed above -- tears the stream down so a queued
/// second batch never gets a status. The refused hold counter counts it.
///
/// Drives the real `ArrowMetricsService::arrow_metrics` handler over gRPC. To
/// watch this test fail (proving the gap it closes, not just a passing
/// wire-up), delete the `ingest_hold().hold()` block `process_batch` runs
/// right after its `try_admit` block: the batch would then be admitted and
/// ack OK instead of `RESOURCE_EXHAUSTED`.
#[tokio::test]
async fn otap_batch_is_refused_by_the_ingest_hold() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let running = start_test_server_fault_with_hold(
        store.clone(),
        IngestConcurrencyLimit::Unlimited,
        ravel_server::config::IngestHoldConfig {
            queued_flushes: None,
            max_wait: std::time::Duration::from_millis(200),
            ..Default::default()
        },
    )
    .await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");
    let http_base = format!("http://{}", running.http_addr);

    running.ingest_hold.force_for_test(Some(true));

    let ts = now_ns();
    let refused_statuses = open_stream_send(
        grpc_addr,
        otap_stream_batches(&[&["ingest_hold_a"], &["ingest_hold_b"]], ts),
    )
    .await;
    assert_eq!(
        refused_statuses.len(),
        1,
        "a hold refusal must tear the stream down: the second batch must never get a status, got {refused_statuses:?}"
    );
    assert_eq!(
        refused_statuses[0].status_code,
        StatusCode::ResourceExhausted as i32,
        "a held-then-refused batch must be RESOURCE_EXHAUSTED: {}",
        refused_statuses[0].status_message
    );
    assert_eq!(
        refused_statuses[0].status_message,
        "node flush backlog stayed over its bound for the ingest hold's max wait",
        "the message must be the hold's reason, not another RESOURCE_EXHAUSTED \
         (in-flight ceiling, byte rate, buffer budget): {:?}",
        refused_statuses[0].status_message
    );
    assert_eq!(
        scrape_counter(
            &http_base,
            "ravel_ingest_head_hold_total{mode=\"all\",outcome=\"refused\"}"
        )
        .await,
        1,
        "the refused hold counter must count the batch's refusal"
    );

    // Once the backlog clears, the next export is admitted on its own merits.
    running.ingest_hold.force_for_test(Some(false));
    let after = send_one_batch(grpc_addr, otap_gauge_batch("ingest_hold_after", ts)).await;
    assert_eq!(
        after.status_code,
        StatusCode::Ok as i32,
        "once the node is no longer congested, the next OTAP export must be admitted: {}",
        after.status_message
    );

    // The refused batch ingested nothing: only the one admitted batch
    // ("after") ever became durable.
    assert_eq!(
        durable_metric_object_count(store.as_ref()).await,
        1,
        "the refused batch must write nothing durable: only the admitted batch's flush persists"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// With the ceiling at 1 and every data PUT held, an OTAP stream's first
/// batch is enqueued and waits for its strict ack, and an OTLP export is
/// still admitted in that state: the batch returned its permit at enqueue,
/// not at its ack. `otap_grpc`'s unit tests pin that the decoded batch drops
/// before the permit does.
#[tokio::test]
async fn otap_permit_is_released_before_the_strict_ack() {
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), Default::default()));
    let store: Arc<dyn ObjectStoreBackend> = fault.clone();
    let running = start_test_server_fault(store.clone(), IngestConcurrencyLimit::Bounded(1)).await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");
    let base = format!("http://{}", running.http_addr);

    let data_key_prefix = format!("t/{}/m/l0/", TenantId::new("acme").hash().to_hex());
    let gate = fault.hold(Op::Put, Some(data_key_prefix), Occurrence::Always);

    let ts = now_ns();
    let pending =
        tokio::spawn(
            async move { send_one_batch(grpc_addr, otap_gauge_batch("pending", ts)).await },
        );
    tokio::time::timeout(Duration::from_secs(10), gate.wait_until_held(1))
        .await
        .expect("the batch's flush issues its data PUT");
    assert!(
        !pending.is_finished(),
        "the batch's strict ack waits for the held data PUT"
    );

    let admitted = reqwest::Client::new()
        .post(format!("{base}/v1/metrics"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "buffered")
        .body(otlp_gauge_request("admitted", ts).encode_to_vec())
        .send()
        .await
        .expect("OTLP export completes");
    assert_eq!(
        admitted.status(),
        200,
        "the OTLP export is admitted while the batch's ack is pending"
    );
    assert!(
        !pending.is_finished(),
        "the batch's ack is still pending after the OTLP export was admitted"
    );

    let status = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            for id in gate.held() {
                gate.release(id);
            }
            if pending.is_finished() {
                return pending.await.expect("batch task joins");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the batch acks once its PUT is released");
    assert_eq!(
        status.status_code,
        StatusCode::Ok as i32,
        "the batch acks OK once its flush is released: {}",
        status.status_message
    );

    let shutdown = running.shutdown();
    tokio::pin!(shutdown);
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            tokio::select! {
                out = &mut shutdown => return out,
                () = gate.wait_until_held(1) => {
                    for id in gate.held() {
                        gate.release(id);
                    }
                }
            }
        }
    })
    .await
    .expect("shutdown drains once its held PUTs are released")
    .expect("graceful shutdown");
}

/// Not a `BatchArrowRecords`: field 1 there is the varint `batch_id`, and this
/// encodes it as length-delimited bytes, so prost refuses the frame with a
/// wire-type error the moment tonic decodes it.
#[derive(Clone, PartialEq, prost::Message)]
struct UndecodableBatch {
    #[prost(bytes = "vec", tag = "1")]
    not_a_batch_id: Vec<u8>,
}

/// Issue #1705: an OTAP stream opened without credentials is refused
/// `UNAUTHENTICATED` at stream open, with the message the handler uses, and
/// its first frame (which would not decode) is never decoded: a decode would
/// surface as `INTERNAL` instead. On the real listener the admission layer is
/// what refuses it; `ingest_admission`'s unit tests pin that the layer, not
/// only the handler behind it, does.
#[tokio::test]
async fn otap_stream_without_credentials_is_refused_before_any_frame_is_decoded() {
    let running = start_test_server().await;
    let grpc_addr = running.grpc_addr.expect("gateway binds gRPC");

    let channel = tonic::transport::Channel::from_shared(format!("http://{grpc_addr}"))
        .expect("valid endpoint uri")
        .connect()
        .await
        .expect("gRPC client connects");
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.expect("channel ready");
    let frames = futures::stream::iter(vec![UndecodableBatch {
        not_a_batch_id: vec![1, 2, 3],
    }]);
    let status = grpc
        .streaming::<_, UndecodableBatch, UndecodableBatch, _>(
            tonic::Request::new(frames),
            http::uri::PathAndQuery::from_static(
                "/opentelemetry.proto.experimental.arrow.v1.ArrowMetricsService/ArrowMetrics",
            ),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .expect_err("a stream without credentials is refused at open");

    assert_eq!(
        status.code(),
        tonic::Code::Unauthenticated,
        "no credentials is refused before any frame is decoded: {status:?}"
    );
    assert_eq!(status.message(), "invalid or missing tenant credentials");

    running.shutdown().await.expect("graceful shutdown");
}
