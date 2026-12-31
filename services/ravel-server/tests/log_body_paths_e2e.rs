//! A tenant's declared log body paths through the shipping server (ADR-5699,
//! issue #5761): logs posted to `/v1/logs` end up in an object that holds the
//! declared columns when `sys/compat` names `rlog` at 6, and `/metrics` counts
//! the bodies that start like a JSON object and are not one.
#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, KeyValueList};
use opentelemetry_proto::tonic::logs::v1::{LogRecord as OtlpLogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use ravel_catalog::compat::{CompatKeys, FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN, create_compat};
use ravel_catalog::{
    DeclaredBodyPath, DeclaredColumnType, StorageLayoutWrite, TenantConfig, TenantLifecycleState,
    set_tenant_config,
};
use ravel_commit::record;
use ravel_ingest::FormatFamily;
use ravel_logseg::footer::{BodyPath, LogFooter, open, write_footer_and_trailer};
use ravel_logseg::record::ColumnValue;
use ravel_logseg::{BodyPathType, ColumnSelection, Predicate, RlogConfig, RlogReader};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_proto::sys::v1 as sysproto;
use ravel_server::ingest_concurrency::IngestConcurrencyLimit;
use ravel_server::{FoldTaskConfig, LimitsConfig, Mode, ServerConfig};
use ravel_types::TenantId;

const TOKEN: &str = "testtoken";
const TENANT: &str = "acme";
const DEPLOYMENT_KEY: [u8; 32] = [0x4d; 32];

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after the epoch")
        .as_nanos() as i64
}

fn any(value: Value) -> AnyValue {
    AnyValue { value: Some(value) }
}

fn text(s: &str) -> AnyValue {
    any(Value::StringValue(s.to_string()))
}

fn map(entries: Vec<(&str, AnyValue)>) -> AnyValue {
    let values = entries
        .into_iter()
        .map(|(key, value)| KeyValue {
            key: key.to_string(),
            value: Some(value),
            ..Default::default()
        })
        .collect();
    any(Value::KvlistValue(KeyValueList { values }))
}

/// One exported body: what the body column stores for it, and the values of
/// `["user","id"]`, `["user","name"]` and `["ok"]`.
struct Case {
    body: AnyValue,
    stored: &'static str,
    id: Option<i64>,
    name: Option<&'static str>,
    ok: Option<bool>,
}

/// Seven bodies, two of them malformed objects.
fn cases() -> Vec<Case> {
    let null = |s: &'static str| Case {
        body: text(s),
        stored: s,
        id: None,
        name: None,
        ok: None,
    };
    vec![
        Case {
            body: map(vec![
                (
                    "user",
                    map(vec![("id", any(Value::IntValue(7))), ("name", text("ada"))]),
                ),
                ("ok", any(Value::BoolValue(true))),
            ]),
            stored: r#"{"ok":true,"user":{"id":7,"name":"ada"}}"#,
            id: Some(7),
            name: Some("ada"),
            ok: Some(true),
        },
        // The spaces, the key order and the escape stay in the body text.
        Case {
            body: text(r#"{ "user": {"name": "caf\u00e9", "id": -3}, "ok": false }"#),
            stored: r#"{ "user": {"name": "caf\u00e9", "id": -3}, "ok": false }"#,
            id: Some(-3),
            name: Some("café"),
            ok: Some(false),
        },
        // One key of the three.
        Case {
            body: text(r#"{"user":{"name":""}}"#),
            stored: r#"{"user":{"name":""}}"#,
            id: None,
            name: Some(""),
            ok: None,
        },
        null("plain text"),
        null(r#"{"user":{"id":1"#),
        null(r#"{"user":{"id":2}} trailing"#),
        null(r#"{"other":1}"#),
    ]
}

/// Every case in one request, at `ts_ns` and the nanoseconds after it.
fn request(ts_ns: i64) -> Vec<u8> {
    let log_records = cases()
        .into_iter()
        .enumerate()
        .map(|(i, case)| OtlpLogRecord {
            time_unix_nano: ts_ns as u64 + i as u64,
            observed_time_unix_nano: ts_ns as u64,
            severity_number: 9,
            severity_text: "INFO".to_string(),
            body: Some(case.body),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(text("api")),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            scope_logs: vec![ScopeLogs {
                log_records,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// A gateway whose logs reach the store one flush per strict export.
fn gateway_config() -> ServerConfig {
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
        max_flush_delay: Duration::from_millis(200),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::Gateway,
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
        maintain: ravel_server::MaintenanceTaskConfig {
            enabled: false,
            ..ravel_server::MaintenanceTaskConfig::default()
        },
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: false,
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

/// `sys/compat` naming `rlog` at `rlog` and the other families at what this
/// build writes.
async fn write_compat(store: &dyn ObjectStoreBackend, rlog: u32) {
    let family = |name: &str, version: u32| sysproto::CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        ..Default::default()
    };
    create_compat(
        store,
        &CompatKeys::from_file_keys(&[DEPLOYMENT_KEY]).expect("key"),
        sysproto::CompatRecord {
            compat_epoch: 1,
            families: vec![
                family(FAMILY_RSEG, FormatFamily::Rseg.writable_version()),
                family(FAMILY_RLOG, rlog),
                family(FAMILY_RSPAN, FormatFamily::Rspan.writable_version()),
            ],
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");
}

fn declared() -> Vec<DeclaredBodyPath> {
    [
        ("user_id", DeclaredColumnType::I64, vec!["user", "id"]),
        ("user_name", DeclaredColumnType::Str, vec!["user", "name"]),
        ("ok", DeclaredColumnType::Bool, vec!["ok"]),
    ]
    .into_iter()
    .map(|(name, ty, path)| DeclaredBodyPath {
        name: name.to_string(),
        ty,
        path: path.into_iter().map(str::to_string).collect(),
    })
    .collect()
}

/// What one server stored for `request(ts_ns)`, and how many bodies its
/// `/metrics` says did not parse.
struct Outcome {
    object: Vec<u8>,
    parse_failures: u64,
}

impl Outcome {
    fn footer(&self) -> LogFooter {
        open(&self.object).expect("footer")
    }

    /// The object as written under a writer identity common to all servers: a
    /// server draws its writer id at random, and the object holds it in its
    /// footer only.
    fn with_common_identity(&self) -> Vec<u8> {
        let mut footer = self.footer();
        let sections_end = footer
            .sections
            .iter()
            .map(|s| (s.offset + s.len) as usize)
            .max()
            .expect("sections");
        let mut out = self.object[..sections_end].to_vec();
        let mut same = out.clone();
        write_footer_and_trailer(&mut same, &footer);
        assert_eq!(
            same, self.object,
            "the footer is all that follows the sections"
        );
        footer.writer_id = [0; 16];
        footer.writer_epoch = 0;
        write_footer_and_trailer(&mut out, &footer);
        out
    }

    /// Every record's body in time order.
    fn bodies(&self) -> Vec<Vec<u8>> {
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(&self.object, &cfg).expect("reader");
        let mut scan = reader
            .scan_blocks(
                &Predicate::And(vec![]),
                &[],
                &ColumnSelection::fixed_only().with_body(),
            )
            .expect("scan");
        let mut out = Vec::new();
        while let Some(view) = scan.next_block_columnar(&self.object).expect("block") {
            for i in 0..view.surviving_count() {
                out.push((view.ts(i), view.body(i).expect("body").to_vec()));
            }
        }
        out.sort();
        out.into_iter().map(|(_, body)| body).collect()
    }

    /// Every record's value of a body path in time order.
    fn values(&self, path: &[&str], ty: BodyPathType) -> Vec<Option<ColumnValue>> {
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(&self.object, &cfg).expect("reader");
        let keys: Vec<String> = path.iter().map(|k| k.to_string()).collect();
        let mut scan = reader
            .scan_blocks(
                &Predicate::And(vec![]),
                &[],
                &ColumnSelection::fixed_only().with_body_path(keys, ty),
            )
            .expect("scan");
        let mut out = Vec::new();
        while let Some(view) = scan.next_block_columnar(&self.object).expect("block") {
            let id = view
                .resolve_body_path(path, ty)
                .expect("a column for the path")
                .column_id;
            for i in 0..view.surviving_count() {
                let value = match ty {
                    BodyPathType::Str => view.bytes_at(id, i).map(|v| ColumnValue::Str(v.to_vec())),
                    BodyPathType::I64 => view.i64_at(id, i).map(ColumnValue::I64),
                    BodyPathType::Bool => view.bool_at(id, i).map(ColumnValue::Bool),
                };
                out.push((view.ts(i), value));
            }
        }
        out.sort_by_key(|(ts, _)| *ts);
        out.into_iter().map(|(_, value)| value).collect()
    }
}

/// Starts a gateway over a bucket with `rlog` active at `rlog`, whose tenant
/// declares the three paths or nothing, and exports every case through it.
async fn export(rlog: u32, declares: bool, ts_ns: i64) -> Outcome {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    write_compat(store.as_ref(), rlog).await;
    if declares {
        let mut config = TenantConfig::new(TenantLifecycleState::Active);
        config
            .set_body_paths(declared(), StorageLayoutWrite::ReadersRolledOut)
            .expect("three valid paths");
        set_tenant_config(
            store.as_ref(),
            &TenantId::new(TENANT).hash(),
            &config,
            now_ns(),
        )
        .await
        .expect("store the declaration");
    }
    let running = ravel_server::start(
        gateway_config(),
        Arc::clone(&store),
        Arc::clone(&store),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();
    let answer = client
        .post(format!("{base}/v1/logs"))
        .header("x-ravel-ingest-mode", "strict")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .body(request(ts_ns))
        .send()
        .await
        .expect("export completes");
    assert_eq!(answer.status(), 200);
    let metrics = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("scrape")
        .text()
        .await
        .expect("metrics body");
    running.shutdown().await.expect("graceful shutdown");

    let samples: Vec<&str> = metrics
        .lines()
        .filter(|l| l.starts_with("ravel_ingest_body_json_parse_failures_total"))
        .collect();
    assert_eq!(samples.len(), 1, "one series, for logs: {samples:?}");
    let parse_failures = samples[0]
        .strip_prefix(
            "ravel_ingest_body_json_parse_failures_total{mode=\"gateway\",signal=\"logs\"} ",
        )
        .expect("the ingest families' labels")
        .parse()
        .expect("a count");

    let commit_prefix = format!("t/{}/l/", TenantId::new(TENANT).hash().to_hex());
    let mut objects = Vec::new();
    for meta in ravel_object_store::list_all(store.as_ref(), &commit_prefix)
        .await
        .expect("list")
    {
        if !meta.key.contains("/c/") {
            continue;
        }
        let bytes = store.get(&meta.key, GetRange::Full).await.expect("commit");
        let commit = record::decode(&bytes.data).expect("decode commit record");
        assert_eq!(commit.segment_format_version, rlog);
        let object = store
            .get(&commit.object_key, GetRange::Full)
            .await
            .expect("object");
        objects.push(object.data.to_vec());
    }
    assert_eq!(objects.len(), 1, "one export, one flush, one object");
    Outcome {
        object: objects.remove(0),
        parse_failures,
    }
}

/// The stored body text of every case.
fn stored_bodies() -> Vec<Vec<u8>> {
    cases()
        .iter()
        .map(|c| c.stored.as_bytes().to_vec())
        .collect()
}

#[tokio::test]
async fn rlog_6_stores_the_declared_columns_and_counts_the_malformed_bodies() {
    let got = export(6, true, now_ns()).await;
    let footer = got.footer();
    assert_eq!(footer.version, 6);
    let listed = |path: &[&str], ty| BodyPath {
        path: path.iter().map(|k| k.to_string()).collect(),
        ty,
    };
    assert_eq!(
        footer.body_paths,
        [
            listed(&["user", "id"], BodyPathType::I64),
            listed(&["user", "name"], BodyPathType::Str),
            listed(&["ok"], BodyPathType::Bool),
        ]
    );
    let cases = cases();
    let column =
        |value: fn(&Case) -> Option<ColumnValue>| cases.iter().map(value).collect::<Vec<_>>();
    assert_eq!(
        got.values(&["user", "id"], BodyPathType::I64),
        column(|c| c.id.map(ColumnValue::I64))
    );
    assert_eq!(
        got.values(&["user", "name"], BodyPathType::Str),
        column(|c| c.name.map(|v| ColumnValue::Str(v.as_bytes().to_vec())))
    );
    assert_eq!(
        got.values(&["ok"], BodyPathType::Bool),
        column(|c| c.ok.map(ColumnValue::Bool))
    );
    assert_eq!(got.bodies(), stored_bodies());
    assert_eq!(got.parse_failures, 2);
}

#[tokio::test]
async fn rlog_5_ignores_the_declaration() {
    let ts_ns = now_ns();
    let declared = export(5, true, ts_ns).await;
    let undeclared = export(5, false, ts_ns).await;
    assert_eq!(declared.footer().version, 5);
    assert_eq!(declared.footer().body_paths, []);
    assert_eq!(
        declared.with_common_identity(),
        undeclared.with_common_identity()
    );
    assert_eq!(declared.bodies(), stored_bodies());
    assert_eq!(declared.parse_failures, 0);
}

#[tokio::test]
async fn rlog_6_without_a_declaration_parses_no_body() {
    let got = export(6, false, now_ns()).await;
    assert_eq!(got.footer().version, 6);
    assert_eq!(got.footer().body_paths, []);
    assert_eq!(got.bodies(), stored_bodies());
    assert_eq!(got.parse_failures, 0);
}
