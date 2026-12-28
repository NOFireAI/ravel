//! ADR-1195, aggregate partition amendment (issue #5398), over a real
//! [`ravel_server::start`] server: an aggregate statement sent as `POST
//! /api/v1/sql` plans at `--sql-aggregate-partition-count`, a TopK statement at
//! `--sql-partition-count`, and `stats.partitions` says which count ran. Both
//! counts come from the command line, through the budgets `start` reads.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_server::config::{Cli, HostProfile, QueryBudgets};
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::TenantId;
use serde_json::{Value, json};

const TOKEN: &str = "acme-token";
const TENANT: &str = "acme";
const ROWS: i64 = 500;

/// Rows the `severity_num > 9` filter keeps: every odd one.
const MATCHING: i64 = ROWS / 2;

fn query_budgets() -> QueryBudgets {
    let cli = Cli::try_parse_from([
        "ravel-server",
        "--sql-partition-count",
        "3",
        "--sql-aggregate-partition-count",
        "5",
    ])
    .expect("flags parse");
    let host = HostProfile::new(8, Some(32 << 30), None, None, None, None, None, None, None);
    let resolved = cli
        .resolve_performance(&host)
        .expect("performance defaults resolve");
    cli.query_budgets(&resolved).expect("budgets resolve")
}

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos() as i64
}

fn export(base_ts_ns: i64) -> ExportLogsServiceRequest {
    let log_records = (0..ROWS)
        .map(|i| LogRecord {
            time_unix_nano: (base_ts_ns + i) as u64,
            observed_time_unix_nano: (base_ts_ns + i) as u64,
            severity_number: if i % 2 == 0 { 9 } else { 13 },
            body: Some(AnyValue {
                value: Some(AnyValueVariant::StringValue(format!("event {i}"))),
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
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sql_endpoint_reports_the_count_each_statement_planned_at() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let running = ravel_server::start(
        server_config(),
        store.clone(),
        store,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let base_ts_ns = now_ns() - 60_000_000_000;
    let response = client
        .post(format!("{base}/v1/logs"))
        .header("x-ravel-ingest-mode", "strict")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .body(export(base_ts_ns).encode_to_vec())
        .send()
        .await
        .expect("export sent");
    assert_eq!(response.status(), 200, "export accepted");

    let sql = async |query: &str| -> Value {
        let response = client
            .post(format!("{base}/api/v1/sql"))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("content-type", "application/json")
            .body(json!({ "query": query }).to_string())
            .send()
            .await
            .expect("sql request sent");
        let status = response.status();
        let value: Value = response.json().await.expect("sql response is JSON");
        assert_eq!(status, 200, "{value}");
        value
    };

    let count = sql("SELECT count(*) AS n FROM logs WHERE severity_num > 9").await;
    assert!(
        count["data"]["rows"]
            .to_string()
            .contains(&MATCHING.to_string()),
        "{count}"
    );
    assert_eq!(
        count["stats"]["partitions"],
        json!({"planned": 5, "outcome": "aggregate"}),
        "{count}"
    );

    let topk = sql("SELECT ts, body FROM logs ORDER BY ts DESC LIMIT 100").await;
    assert_eq!(
        topk["data"]["rows"].as_array().map(Vec::len),
        Some(100),
        "{topk}"
    );
    assert_eq!(
        topk["stats"]["partitions"],
        json!({"planned": 3, "outcome": "held"}),
        "{topk}"
    );

    running.shutdown().await.expect("clean shutdown");
}

fn server_config() -> ServerConfig {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: None,
        audit_text: Default::default(),
        query_budgets: query_budgets(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_millis(50),
        max_flush_delay_idle: Duration::from_millis(50),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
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
        disable_cache: true,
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
