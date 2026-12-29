//! `cost ledger` on scrapes of a real `ravel-server`, so that the families and
//! labels it reads are the ones the server renders, in every mode.

#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value as Any};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use ravel_cli::cost_ledger::{BillArgs, CostCommand, LedgerArgs, run};
use ravel_object_store::StoreMetrics;
use ravel_object_store::instrument::InstrumentedStore;
use ravel_object_store::memory::MemoryStore;
use ravel_server::{Mode, ServerConfig};
use ravel_types::TenantId;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TOKEN: &str = "testtoken";

fn config(mode: Mode) -> ServerConfig {
    let tokens = HashMap::from([(TOKEN.to_string(), TenantId::new("acme"))]);
    let worker_record_keys = matches!(mode, Mode::Maintain).then(|| {
        ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[[0x5C; 32]])
            .expect("one maintain key")
    });
    ServerConfig {
        emit_declared_stat_aggregates: true,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_millis(50),
        max_flush_delay_idle: Duration::from_millis(50),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: ravel_server::tenant::build_resolver(tokens, false),
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: ravel_server::FoldTaskConfig {
            enabled: false,
            ..Default::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig {
            worker_record_keys,
            ..Default::default()
        },
        alerting: Default::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: Default::default(),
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
        cpu_gate_permits: ravel_server::config::CpuGatePermits {
            read: 3,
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
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
    }
}

/// One HTTP/1.1 exchange; the body of a 200 answer.
async fn http(address: std::net::SocketAddr, head: &str, body: &[u8]) -> Vec<u8> {
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    let head = format!(
        "{head}\r\nHost: test\r\nConnection: close\r\nAuthorization: Bearer {TOKEN}\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.expect("send");
    stream.write_all(body).await.expect("send");
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.expect("receive");
    let end = answer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("a header block");
    let headers = String::from_utf8_lossy(&answer[..end]).to_lowercase();
    assert!(headers.starts_with("http/1.1 200"), "{headers}");
    assert!(!headers.contains("transfer-encoding"), "{headers}");
    answer.split_off(end + 4)
}

fn three_log_records() -> Vec<u8> {
    let now = u64::try_from(ravel_cli::now_ns().expect("clock")).expect("after 1970");
    let record = |n: u64| LogRecord {
        time_unix_nano: now + n,
        body: Some(AnyValue {
            value: Some(Any::StringValue(format!("line {n}"))),
        }),
        ..Default::default()
    };
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: (0..3).map(record).collect(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// Two scrapes of a server in `mode`, with a strict log write and a query
/// between them when `traffic`, through the command.
async fn ledger(mode: Mode, traffic: bool) -> Value {
    let metrics = Arc::new(StoreMetrics::default());
    let store = Arc::new(InstrumentedStore::with_metrics(
        MemoryStore::new(),
        metrics.clone(),
    ));
    let running = ravel_server::start(config(mode), store.clone(), store, metrics, None)
        .await
        .expect("server starts");
    let dir = tempfile::tempdir().expect("temp dir");
    let scrape = async |name: &str| {
        let body = http(running.http_addr, "GET /metrics HTTP/1.1", b"").await;
        let path = dir.path().join(name);
        std::fs::write(&path, body).expect("save the scrape");
        path
    };
    let before = scrape("before.prom").await;
    if traffic {
        let write = "POST /v1/logs HTTP/1.1\r\nContent-Type: application/x-protobuf\r\n\
                     x-ravel-ingest-mode: strict\r\nx-ravel-idempotency-key: one";
        http(running.http_addr, write, &three_log_records()).await;
        http(
            running.http_addr,
            "GET /api/v1/query?query=up HTTP/1.1",
            b"",
        )
        .await;
    }
    let after = scrape("after.prom").await;
    running.shutdown().await.expect("graceful shutdown");

    let profile = dir.path().join("profile.toml");
    let reference = ravel_types::cost_profile::StoreCostProfile::reference();
    std::fs::write(&profile, reference.to_toml_string().expect("TOML")).expect("save the profile");
    let args = LedgerArgs {
        before,
        after,
        inventory: None,
        store_cost_profile: profile,
        mode: None,
        json: true,
        bill: BillArgs::default(),
    };
    let mut out = Vec::new();
    run(&CostCommand::Ledger(args), &mut out).expect("a real scrape makes a ledger");
    serde_json::from_slice(&out).expect("a JSON report")
}

#[tokio::test]
async fn every_mode_of_the_server_renders_what_the_ledger_needs() {
    for (mode, name, ingest) in [
        (Mode::Gateway, "gateway", true),
        (Mode::Query, "query", false),
        (Mode::Maintain, "maintain", false),
    ] {
        let report = ledger(mode, false).await;
        assert_eq!(report["inputs"]["mode"], name);
        assert_eq!(report["ingest_data_puts"].is_object(), ingest, "{name}");
        let probes = &report["requests"]["idempotency_probe_gets"];
        assert_eq!(probes.is_object(), ingest, "{name}");
        let rows = &report["unit_costs"]["per_billion_rows"]["rows_admitted"];
        assert_eq!(*rows, if ingest { json!(0) } else { Value::Null }, "{name}");
    }
}

#[tokio::test]
async fn a_write_and_a_query_show_in_the_ledger() {
    let report = ledger(Mode::All, true).await;
    let units = &report["unit_costs"];
    assert_eq!(
        units["per_billion_rows"]["rows_admitted_by_signal"],
        json!({"logs": 3, "metrics": 0, "spans": 0})
    );
    assert_eq!(
        units["per_thousand_queries"]["queries_by_workload_class"],
        json!({"interactive": 1})
    );
    assert_eq!(report["ingest_data_puts"]["data_puts"], 1);
    let rows = report["requests"]["rows"].as_array().expect("rows");
    let calls = |task: &str, op: &str| {
        rows.iter()
            .find(|row| row["task"] == task && row["op"] == op)
            .map_or(0, |row| row["calls"].as_u64().expect("calls"))
    };
    // The write has a new idempotency key, so it probes, and the probes are
    // part of the ingest gets.
    let probes = report["requests"]["idempotency_probe_gets"]["logs"]
        .as_u64()
        .expect("probes");
    assert!(probes > 0, "{report}");
    assert!(calls("ingest", "get") >= probes, "{report}");
    // The data object and its commit record.
    assert!(calls("ingest", "put") >= 2, "{report}");
    assert!(calls("resolve", "list") >= 1, "{report}");
    assert_eq!(report["apart"]["tasks"][1]["task"], "unattributed");
    // The memory store sends no request, and the decorator counts cancelled
    // calls over any store.
    assert_eq!(
        report["requests"]["not_counted"],
        json!([
            "ravel_store_retries_total",
            "ravel_store_wire_bytes_sent_total",
            "ravel_store_wire_bytes_received_total",
        ])
    );
    // It has calls and no attempts, so there is no cost, which is not zero.
    let no_cost = |figure: &Value| {
        assert_eq!(figure["nanodollars"], Value::Null, "{figure}");
        let reason = figure["reason"].as_str().expect("a reason");
        assert!(
            reason.starts_with("calls in this figure have no counted attempt"),
            "{reason}"
        );
    };
    let mut rows_with_calls = 0;
    for row in rows.iter().filter(|row| row["calls"] != 0) {
        assert_eq!(row["attempts"], 0, "{row}");
        assert_eq!(row["request_nanodollars"], Value::Null, "{row}");
        no_cost(row);
        rows_with_calls += 1;
    }
    assert!(rows_with_calls >= 3, "{report}");
    no_cost(&report["requests"]["total"]);
    for unit in ["per_billion_rows", "per_thousand_queries"] {
        no_cost(&units[unit]);
        no_cost(&units[unit]["of"]);
    }
}
