//! `ravel_ingest_acknowledged_rows_lost_total` and
//! `ravel_ingest_acknowledged_rows_unwritten` (ADR-5479 decision 5) on the
//! server's own `/metrics`, moved by writes through the real OTLP/HTTP
//! handlers of all three signals.
//!
//! Each signal sends a buffered export, which waits on the 40 s idle clock, and
//! then a strict one that flushes on arrival. The strict write opens the flush
//! of the buffer both share, and every data-object PUT is refused for good.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use ravel_ingest::AckedLossCause;
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_server::config::{DefaultIngestMode, StrictFlushPolicy};
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::TenantId;

const TOKEN: &str = "testtoken";
const TENANT: &str = "acme";
const LOST: &str = "ravel_ingest_acknowledged_rows_lost_total";
const UNWRITTEN: &str = "ravel_ingest_acknowledged_rows_unwritten";

fn server_config() -> ServerConfig {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: StrictFlushPolicy::Arrival,
        default_ingest_mode: DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_secs(2),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::Gateway,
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
        otap: false,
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
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    }
}

fn metrics_body(rows: u64, ts_ns: u64) -> Vec<u8> {
    let data_points = (0..rows)
        .map(|i| NumberDataPoint {
            time_unix_nano: ts_ns + i,
            value: Some(NumberValue::AsDouble(1.5)),
            ..Default::default()
        })
        .collect();
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "acked_rows_gauge".to_string(),
                    data: Some(MetricData::Gauge(Gauge { data_points })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

fn logs_body(rows: u64, ts_ns: u64) -> Vec<u8> {
    let log_records = (0..rows)
        .map(|i| LogRecord {
            time_unix_nano: ts_ns + i,
            body: Some(AnyValue {
                value: Some(AnyValueKind::StringValue("checkout".to_string())),
            }),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

fn traces_body(rows: u64, ts_ns: u64) -> Vec<u8> {
    let spans = (0..rows)
        .map(|i| Span {
            trace_id: vec![7u8; 16],
            span_id: vec![i as u8 + 1; 8],
            name: "checkout".to_string(),
            start_time_unix_nano: ts_ns + i,
            end_time_unix_nano: ts_ns + i + 1_000,
            ..Default::default()
        })
        .collect();
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

async fn post(base: &str, path: &str, mode: &str, body: Vec<u8>) -> u16 {
    reqwest::Client::new()
        .post(format!("{base}{path}"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", mode)
        .body(body)
        .send()
        .await
        .expect("export completes")
        .status()
        .as_u16()
}

/// Every sample of the two families on `/metrics`, by its name and labels.
async fn acked_row_samples(base: &str) -> BTreeMap<String, u64> {
    let body = reqwest::get(format!("{base}/metrics"))
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    body.lines()
        .filter(|line| line.starts_with(LOST) || line.starts_with(UNWRITTEN))
        .map(|line| {
            let (series, value) = line.rsplit_once(' ').expect("a sample has a value");
            (series.to_string(), value.parse().expect("a whole number"))
        })
        .collect()
}

/// The full set of samples when `signal -> (lost to retry_exhausted,
/// unwritten)` holds and every other cause is at zero.
fn expected(signals: &[(&str, u64, u64)]) -> BTreeMap<String, u64> {
    let mut samples = BTreeMap::new();
    for (signal, lost, unwritten) in signals {
        for cause in AckedLossCause::ALL {
            let value = if cause == AckedLossCause::RetryExhausted {
                *lost
            } else {
                0
            };
            samples.insert(
                format!(
                    "{LOST}{{mode=\"gateway\",signal=\"{signal}\",cause=\"{}\"}}",
                    cause.as_str()
                ),
                value,
            );
        }
        samples.insert(
            format!("{UNWRITTEN}{{mode=\"gateway\",signal=\"{signal}\"}}"),
            *unwritten,
        );
    }
    samples
}

/// Buffered rows of each signal, in a number no other signal or mode uses,
/// show on the gauge while they wait, and move to `retry_exhausted` alone when
/// their flush fails for good. The strict rows in the same buffer count
/// nowhere: their client got a 503.
#[tokio::test]
async fn acknowledged_rows_lost_is_rendered() {
    type Body = fn(u64, u64) -> Vec<u8>;
    const SIGNALS: [(&str, &str, Body, u64, u64); 3] = [
        ("metrics", "/v1/metrics", metrics_body, 3, 10),
        ("logs", "/v1/logs", logs_body, 5, 11),
        ("spans", "/v1/traces", traces_body, 7, 12),
    ];
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Permanent("refused".to_string()))
                .with_key_contains("/l0/"),
        ),
    ));
    let running = ravel_server::start(
        server_config(),
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    let base = format!("http://{}", running.http_addr);
    let ts_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos() as u64;

    for (signal, path, body, buffered, _) in SIGNALS {
        let status = post(&base, path, "buffered", body(buffered, ts_ns)).await;
        assert_eq!(status, 200, "{signal}");
    }
    assert_eq!(
        acked_row_samples(&base).await,
        expected(&SIGNALS.map(|(signal, _, _, buffered, _)| (signal, 0, buffered)))
    );
    assert_eq!(store.fault_count(Op::Put, FaultKind::Permanent), 0);

    for (signal, path, body, _, strict) in SIGNALS {
        let status = post(&base, path, "strict-arrival", body(strict, ts_ns + 100)).await;
        assert_eq!(status, 503, "{signal}");
    }
    assert_eq!(
        store.fault_count(Op::Put, FaultKind::Permanent),
        3,
        "one refused flush per signal, holding both writes"
    );
    assert_eq!(
        acked_row_samples(&base).await,
        expected(&SIGNALS.map(|(signal, _, _, buffered, _)| (signal, buffered, 0)))
    );
    running.shutdown().await.expect("graceful shutdown");
}
