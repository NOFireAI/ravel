//! A tenant's declared log body paths as columns of the `logs` table on every
//! query surface of a started server (ADR-5699, issue #5763): `POST
//! /api/v1/sql`, and under their features ES|QL, Flight SQL and the MCP tools.
//!
//! Each test stores two log objects through `/v1/logs`. The first is written
//! before the tenant declares a path, so it has no column and its values come
//! from the body text. The second is written after, so it has the columns. A
//! process reads a declaration at most 60 seconds late, so the declaration is
//! written between two servers over one store rather than waited for.
//!
//! Every record also has an attribute of its own under the SQL name of one of
//! the paths: a column that read the attribute would answer [`ATTRIBUTE`].
//!
//! `scripts/gates.sh` runs this binary in the `sql`, `mcp`, `flight-sql` and
//! `esql` lanes; the `mcp` lane names its binaries one by one.
//!
//! One test runs the built `ravel-cli` and `ravel-server` as processes of their
//! own. Cargo gives a test the path of its own package's binary alone, so that
//! test takes the `ravel-cli` beside it, which can be of an earlier build. So it
//! runs only with `RAVEL_REQUIRE_CLI_BINARY` set, as CI and `scripts/gates.sh`
//! do where the same command builds the workspace, and prints a skip line
//! without it.
#![cfg(feature = "sql")]
#![allow(clippy::expect_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../../ravel-cli/src/fake_s3.rs"]
mod fake_s3;

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, KeyValueList};
use opentelemetry_proto::tonic::logs::v1::{LogRecord as OtlpLogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use ravel_catalog::compat::{CompatKeys, FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN, create_compat};
use ravel_catalog::{
    DeclaredBodyPath, DeclaredColumnType, DeclaredTypedColumn, StorageLayoutWrite, TenantConfig,
    TenantLifecycleState, read_config,
};
use ravel_ingest::FormatFamily;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::sys::v1 as sysproto;
use ravel_server::config::QueryBudgets;
use ravel_server::ingest_concurrency::IngestConcurrencyLimit;
use ravel_server::typed_attr_config::{TypedAttrColumnConfig, TypedAttrColumnPolicy};
use ravel_server::{FoldTaskConfig, LimitsConfig, Mode, ServerConfig};
use ravel_types::{Signal, TenantHash, TenantId};
use serde_json::json;

const TOKEN: &str = "testtoken";
const TENANT: &str = "acme";
const DEPLOYMENT_KEY: [u8; 32] = [0x4d; 32];
const NS_PER_MIN: i64 = 60_000_000_000;
const STARTUP_DEADLINE: Duration = Duration::from_secs(30);

/// The value of the attribute `user_id` on every record.
const ATTRIBUTE: i64 = 1_000;

/// An `i64` no double holds.
const WIDE: i64 = (1 << 53) + 1;

fn tenant_hash() -> TenantHash {
    TenantId::new(TENANT).hash()
}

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

/// One exported record: its body as sent and as the body column stores it, and
/// the values of the three declared paths.
#[derive(Clone)]
struct Case {
    body: AnyValue,
    stored: &'static str,
    user_id: Option<i64>,
    route: Option<&'static str>,
    ok: Option<bool>,
}

impl Case {
    fn string(
        body: &'static str,
        user_id: Option<i64>,
        route: Option<&'static str>,
        ok: Option<bool>,
    ) -> Case {
        Case {
            body: text(body),
            stored: body,
            user_id,
            route,
            ok,
        }
    }

    /// The row `SELECT user_id, "http.route", ok` returns for the record.
    fn row(&self) -> serde_json::Value {
        json!([self.user_id, self.route, self.ok])
    }
}

/// The records of the object written before the declaration.
fn before() -> Vec<Case> {
    vec![
        Case {
            body: map(vec![
                ("user", map(vec![("id", any(Value::IntValue(7)))])),
                ("http.route", text("/a")),
                ("ok", any(Value::BoolValue(true))),
            ]),
            stored: r#"{"http.route":"/a","ok":true,"user":{"id":7}}"#,
            user_id: Some(7),
            route: Some("/a"),
            ok: Some(true),
        },
        Case::string(
            r#"{"user": {"id": 3}, "http.route": "/b", "ok": false}"#,
            Some(3),
            Some("/b"),
            Some(false),
        ),
        Case::string("plain text", None, None, None),
        // Each path is there with a token of another type.
        Case::string(
            r#"{"user":{"id":"9"},"http.route":5,"ok":"true"}"#,
            None,
            None,
            None,
        ),
        // A key `user.id` is not the path `user`, `id`, and the path `http`,
        // `route` is not the key `http.route`.
        Case::string(
            r#"{"user.id":99,"http":{"route":"/no"},"user":{"id":9007199254740993}}"#,
            Some(WIDE),
            None,
            None,
        ),
    ]
}

/// The records of the object written after it.
fn after() -> Vec<Case> {
    vec![
        Case {
            body: map(vec![
                ("user", map(vec![("id", any(Value::IntValue(7)))])),
                ("http.route", text("/a")),
                ("ok", any(Value::BoolValue(false))),
            ]),
            stored: r#"{"http.route":"/a","ok":false,"user":{"id":7}}"#,
            user_id: Some(7),
            route: Some("/a"),
            ok: Some(false),
        },
        Case::string(
            r#"{"ok":true,"http.route":"/c","user":{"id":-4}}"#,
            Some(-4),
            Some("/c"),
            Some(true),
        ),
        Case::string("more plain text", None, None, None),
    ]
}

/// `cases` in one request, a nanosecond apart from `ts_ns` on. The first record
/// has the attribute the erasure test erases by.
fn request(cases: Vec<Case>, ts_ns: i64) -> Vec<u8> {
    let attribute = |key: &str, value: AnyValue| KeyValue {
        key: key.to_string(),
        value: Some(value),
        ..Default::default()
    };
    let log_records = cases
        .into_iter()
        .enumerate()
        .map(|(i, case)| OtlpLogRecord {
            time_unix_nano: ts_ns as u64 + i as u64,
            observed_time_unix_nano: ts_ns as u64,
            severity_number: 9,
            severity_text: "INFO".to_string(),
            body: Some(case.body),
            attributes: vec![
                attribute("user_id", any(Value::IntValue(ATTRIBUTE))),
                attribute("subject", text(if i == 0 { "s1" } else { "s2" })),
            ],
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

#[cfg(not(feature = "mcp"))]
fn query_budgets() -> QueryBudgets {
    QueryBudgets::default()
}

#[cfg(feature = "mcp")]
fn query_budgets() -> QueryBudgets {
    QueryBudgets {
        mcp: ravel_server::config::McpConfig {
            enabled: true,
            allowed_origins: Vec::new(),
            max_body_bytes: 64 * 1024,
        },
        ..Default::default()
    }
}

/// Every role in one process, whose logs reach the store one flush per strict
/// export. `flags` is what `--typed-attr-column` declares.
fn server_config(flags: &[(&str, DeclaredColumnType)]) -> ServerConfig {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    ServerConfig {
        emit_declared_stat_aggregates: true,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: query_budgets(),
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
        typed_attr_columns: TypedAttrColumnConfig::from_policy(TypedAttrColumnPolicy {
            default: flags
                .iter()
                .map(|(key, ty)| DeclaredTypedColumn {
                    key: (*key).to_string(),
                    ty: *ty,
                })
                .collect(),
            tenants: Vec::new(),
        })
        .expect("valid flag columns"),
        parquet_profiles: None,
        disable_cache: true,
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

/// Declare the three paths with the calls `ravel-cli body-path declare` makes.
async fn declare(store: &dyn ObjectStoreBackend) {
    let (mut config, version) = match read_config(store, &tenant_hash())
        .await
        .expect("read the record")
    {
        Some((config, version)) => (config, Some(version)),
        None => (TenantConfig::new(TenantLifecycleState::Active), None),
    };
    let paths = [
        ("user_id", DeclaredColumnType::I64, vec!["user", "id"]),
        ("http.route", DeclaredColumnType::Str, vec!["http.route"]),
        ("ok", DeclaredColumnType::Bool, vec!["ok"]),
    ]
    .map(|(name, ty, path)| DeclaredBodyPath {
        name: name.to_string(),
        ty,
        path: path.into_iter().map(str::to_string).collect(),
    });
    config
        .set_body_paths(paths.to_vec(), StorageLayoutWrite::ReadersRolledOut)
        .expect("three valid paths");
    config
        .write_if_unchanged(store, &tenant_hash(), version.as_ref(), now_ns())
        .await
        .expect("store the declaration");
}

/// A server, and the times of the two objects in its store.
struct Fixture {
    store: Arc<dyn ObjectStoreBackend>,
    running: ravel_server::Running,
    http: reqwest::Client,
    before_ns: i64,
    after_ns: i64,
}

async fn start(
    store: &Arc<dyn ObjectStoreBackend>,
    flags: &[(&str, DeclaredColumnType)],
) -> ravel_server::Running {
    ravel_server::start(
        server_config(flags),
        Arc::clone(store),
        Arc::clone(store),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

async fn export(running: &ravel_server::Running, body: Vec<u8>) {
    export_to(&running.http_addr.to_string(), body).await;
}

async fn export_to(addr: &str, body: Vec<u8>) {
    let answer = reqwest::Client::new()
        .post(format!("http://{addr}/v1/logs"))
        .header("x-ravel-ingest-mode", "strict")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .body(body)
        .send()
        .await
        .expect("export completes");
    assert_eq!(answer.status(), 200);
}

impl Fixture {
    /// The first object, the declaration, then the second object through a
    /// server that started after it.
    async fn start(flags: &[(&str, DeclaredColumnType)]) -> Fixture {
        Fixture::start_at(6, flags).await
    }

    /// The same with `rlog` active at version `rlog`.
    async fn start_at(rlog: u32, flags: &[(&str, DeclaredColumnType)]) -> Fixture {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        write_compat(store.as_ref(), rlog).await;
        let now_ns = now_ns();
        let (before_ns, after_ns) = (now_ns - 20 * NS_PER_MIN, now_ns - 2 * NS_PER_MIN);

        let first = start(&store, flags).await;
        export(&first, request(before(), before_ns)).await;
        first.shutdown().await.expect("graceful shutdown");
        declare(store.as_ref()).await;

        let running = start(&store, flags).await;
        export(&running, request(after(), after_ns)).await;
        Fixture {
            store,
            running,
            http: reqwest::Client::new(),
            before_ns,
            after_ns,
        }
    }

    /// [`sql_at`] for the events from `start_ns` to now.
    async fn sql_from(&self, start_ns: i64, query: &str) -> serde_json::Value {
        let addr = self.running.http_addr.to_string();
        sql_at(&self.http, &addr, (start_ns, now_ns()), query).await
    }

    /// The same over both objects.
    async fn sql(&self, query: &str) -> serde_json::Value {
        self.sql_from(self.before_ns - NS_PER_MIN, query).await
    }

    async fn stop(self) {
        self.running.shutdown().await.expect("graceful shutdown");
    }
}

/// `POST /api/v1/sql` for the events of `[start, end)`.
async fn sql_at(
    http: &reqwest::Client,
    addr: &str,
    (start_ns, end_ns): (i64, i64),
    query: &str,
) -> serde_json::Value {
    let seconds = |ns: i64| ns as f64 / 1e9;
    let response = http
        .post(format!("http://{addr}/api/v1/sql"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .json(&json!({
            "query": query,
            "start": seconds(start_ns),
            "end": seconds(end_ns),
        }))
        .send()
        .await
        .expect("sql request sent");
    let code = response.status();
    let answer: serde_json::Value = response.json().await.expect("a JSON answer");
    assert_eq!(code, 200, "{query}: {answer}");
    answer
}

fn rows(answer: &serde_json::Value) -> &serde_json::Value {
    &answer["data"]["rows"]
}

/// The three `bodyPathFallback` figures: objects, rows and body bytes.
fn fallback(answer: &serde_json::Value) -> [u64; 3] {
    ["Objects", "Rows", "BodyBytes"].map(|figure| {
        answer["stats"]["pruning"][format!("bodyPathFallback{figure}")]
            .as_u64()
            .unwrap_or_else(|| panic!("{figure}: {answer}"))
    })
}

/// The rows of `cases`, in record order.
fn rows_of(cases: &[Case]) -> Vec<serde_json::Value> {
    cases.iter().map(Case::row).collect()
}

const ALL: &str = r#"SELECT user_id, "http.route", ok FROM logs ORDER BY ts"#;

/// Every statement shape over `POST /api/v1/sql`, over an object with the
/// columns and one without, and the figures that tell the two apart.
///
/// FLIP: `DeclaredColumn::new` in `body_column` answers [`ATTRIBUTE`] for
/// `user_id`. FLIP: no body paths without an attribute list in
/// `tenant_columns` refuses the first statement as an unknown column.
#[tokio::test]
async fn body_path_column_end_to_end() {
    let fixture = Fixture::start(&[]).await;
    let (old, new) = (before(), after());

    let answer = fixture.sql(ALL).await;
    assert_eq!(
        rows(&answer),
        &json!([rows_of(&old), rows_of(&new)].concat())
    );
    let old_bytes: usize = old.iter().map(|case| case.stored.len()).sum();
    assert_eq!(
        fallback(&answer),
        [1, old.len() as u64, old_bytes as u64],
        "the object written before the declaration, and no other"
    );

    let alone = fixture.sql_from(fixture.after_ns - NS_PER_MIN, ALL).await;
    assert_eq!(rows(&alone), &json!(rows_of(&new)));
    assert_eq!(fallback(&alone), [0, 0, 0]);

    for (query, expected) in [
        (
            r#"SELECT user_id, ok FROM logs WHERE user_id = 7 ORDER BY ts"#,
            json!([[7, true], [7, false]]),
        ),
        (
            r#"SELECT user_id FROM logs WHERE "http.route" = '/c' OR ok = false ORDER BY ts"#,
            json!([[3], [7], [-4]]),
        ),
        (
            r#"SELECT COUNT(*) FROM logs WHERE user_id IS NULL"#,
            json!([[3]]),
        ),
        (
            r#"SELECT "http.route", COUNT(*), SUM(user_id) FROM logs WHERE user_id < 100
               GROUP BY "http.route" ORDER BY "http.route""#,
            json!([["/a", 2, 14], ["/b", 1, 3], ["/c", 1, -4]]),
        ),
        (
            r#"SELECT MIN(user_id), MAX(user_id), MIN("http.route"), MAX("http.route") FROM logs"#,
            json!([[-4, WIDE, "/a", "/c"]]),
        ),
        (
            r#"SELECT user_id, "http.route" FROM logs ORDER BY user_id DESC NULLS LAST, ts LIMIT 2"#,
            json!([[WIDE, null], [7, "/a"]]),
        ),
        (
            r#"SELECT user_id, "http.route" FROM logs ORDER BY user_id ASC NULLS LAST, ts LIMIT 3"#,
            json!([[-4, "/c"], [3, "/b"], [7, "/a"]]),
        ),
        // The attribute of that name is another value, still in the map.
        (
            r#"SELECT attrs['user_id'], user_id FROM logs WHERE user_id = 3"#,
            json!([[ATTRIBUTE.to_string(), 3]]),
        ),
    ] {
        let answer = fixture.sql(query).await;
        assert_eq!(rows(&answer), &expected, "{query}");
    }
    fixture.stop().await;
}

/// Before `rlog` is active at version 6 no object has a column, and a declared
/// path has the same rows, all of them from the body text.
#[tokio::test]
async fn a_body_path_is_queryable_before_rlog_6_is_active() {
    let fixture = Fixture::start_at(5, &[]).await;
    let answer = fixture.sql(ALL).await;
    let all = [before(), after()].concat();
    assert_eq!(rows(&answer), &json!(rows_of(&all)));
    let bytes: usize = all.iter().map(|case| case.stored.len()).sum();
    assert_eq!(fallback(&answer), [2, all.len() as u64, bytes as u64]);
    fixture.stop().await;
}

/// A server whose flags declare an attribute under the name of a body path
/// serves the body path, and its other flag attribute beside it.
///
/// FLIP: keeping the attribute and leaving the path out in `tenant_columns`
/// answers [`ATTRIBUTE`].
#[tokio::test]
async fn a_body_path_replaces_a_flag_attribute_of_its_name() {
    let fixture = Fixture::start(&[
        ("user_id", DeclaredColumnType::I64),
        ("subject", DeclaredColumnType::Str),
    ])
    .await;
    let answer = fixture
        .sql("SELECT user_id, subject FROM logs WHERE user_id < 100 ORDER BY ts")
        .await;
    assert_eq!(
        rows(&answer),
        &json!([[7, "s1"], [3, "s2"], [7, "s1"], [-4, "s2"]])
    );
    fixture.stop().await;
}

/// The example of docs/guides/query.md, "Log body path columns".
#[tokio::test]
async fn the_query_guide_example() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    write_compat(store.as_ref(), 6).await;
    declare(store.as_ref()).await;
    let running = start(&store, &[]).await;
    let ts_ns = now_ns() - 2 * NS_PER_MIN;
    let bodies = [
        r#"{"user":{"id":7},"http.route":"/a"}"#,
        r#"{"user":{"id":3},"http.route":"/b"}"#,
        "plain text",
    ];
    let cases = bodies.map(|body| Case::string(body, None, None, None));
    export(&running, request(cases.to_vec(), ts_ns)).await;
    let fixture = Fixture {
        store,
        running,
        http: reqwest::Client::new(),
        before_ns: ts_ns,
        after_ns: ts_ns,
    };
    let answer = fixture
        .sql(
            r#"SELECT "http.route", COUNT(*) AS n, SUM(user_id) AS total
               FROM logs
               WHERE user_id < 100
               GROUP BY "http.route"
               ORDER BY "http.route""#,
        )
        .await;
    assert_eq!(rows(&answer), &json!([["/a", 1, 7], ["/b", 1, 3]]));
    // An unquoted name is read in lower case, so one with an upper case letter
    // needs quotes.
    let answer = fixture
        .sql("SELECT USER_ID FROM logs WHERE User_Id = 7")
        .await;
    assert_eq!(rows(&answer), &json!([[7]]));
    fixture.stop().await;
}

/// A pending erasure removes a record from a query on a body column, in the
/// object with the columns and in the one without.
#[tokio::test]
async fn a_pending_erasure_removes_the_row_from_a_body_column_query() {
    let fixture = Fixture::start(&[]).await;
    let query = r#"SELECT user_id, "http.route" FROM logs WHERE user_id < 100 ORDER BY ts"#;
    assert_eq!(
        rows(&fixture.sql(query).await),
        &json!([[7, "/a"], [3, "/b"], [7, "/a"], [-4, "/c"]])
    );

    let request_id = uuid::Uuid::from_u128(1);
    let erasure = ravel_proto::commit::v1::ErasureRequest {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 1,
        predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
            key: "subject".to_string(),
            value: "s1".to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    fixture
        .store
        .put(
            &ravel_commit::keys::erasure_request_key(&tenant_hash(), Signal::Logs, request_id)
                .expect("erasure key"),
            ravel_commit::erasure::encode_request(&erasure),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("store the erasure request");
    assert_eq!(
        rows(&fixture.sql(query).await),
        &json!([[3, "/b"], [-4, "/c"]])
    );
    fixture.stop().await;
}

/// The same rows over `POST /api/v1/esql`.
#[cfg(feature = "esql")]
#[tokio::test]
async fn body_path_columns_over_esql() {
    let fixture = Fixture::start(&[]).await;
    for (query, expected) in [
        (
            "FROM logs | SORT @timestamp | KEEP user_id, `http.route`, ok",
            json!([rows_of(&before()), rows_of(&after())].concat()),
        ),
        (
            "FROM logs | WHERE user_id == 7 | SORT @timestamp | KEEP user_id, ok",
            json!([[7, true], [7, false]]),
        ),
        (
            "FROM logs | WHERE user_id < 100 | STATS n = COUNT(*), low = MIN(user_id) \
             BY http.route | SORT http.route | KEEP http.route, n, low",
            json!([["/a", 2, 7], ["/b", 1, 3], ["/c", 1, -4]]),
        ),
    ] {
        let response = fixture
            .http
            .post(format!("http://{}/api/v1/esql", fixture.running.http_addr))
            .header("authorization", format!("Bearer {TOKEN}"))
            .json(&json!({ "query": query }))
            .send()
            .await
            .expect("esql request sent");
        let code = response.status();
        let answer: serde_json::Value = response.json().await.expect("a JSON answer");
        assert_eq!(code, 200, "{query}: {answer}");
        assert_eq!(rows(&answer), &expected, "{query}");
    }
    fixture.stop().await;
}

/// The same rows over Flight SQL: `GetFlightInfo`, then `DoGet` of its ticket.
#[cfg(feature = "flight-sql")]
#[tokio::test]
async fn body_path_columns_over_flight_sql() {
    use futures::TryStreamExt;

    let fixture = Fixture::start(&[]).await;
    let grpc = fixture.running.grpc_addr.expect("a gRPC listener");
    let channel = tonic::transport::Channel::from_shared(format!("http://{grpc}"))
        .expect("valid endpoint uri")
        .connect()
        .await
        .expect("Flight client connects");
    let mut client = arrow_flight::sql::client::FlightSqlServiceClient::new(channel);
    client.set_header("authorization", format!("Bearer {TOKEN}"));
    client.set_header("x-ravel-start", "0");
    client.set_header("x-ravel-end", format!("{}", now_ns() as f64 / 1e9));

    let everything = [rows_of(&before()), rows_of(&after())].concat();
    for (query, expected) in [
        (ALL, everything),
        (
            r#"SELECT user_id, "http.route", ok FROM logs WHERE user_id = 7 ORDER BY ts"#,
            vec![json!([7, "/a", true]), json!([7, "/a", false])],
        ),
    ] {
        let info = client
            .execute(query.to_string(), None)
            .await
            .expect("GetFlightInfo");
        let ticket = info.endpoint[0].ticket.clone().expect("a ticket");
        let batches: Vec<arrow::array::RecordBatch> = client
            .do_get(ticket)
            .await
            .expect("DoGet")
            .try_collect()
            .await
            .expect("decode batches");
        let mut got = Vec::new();
        for batch in &batches {
            let column = |at: usize, ty: arrow::datatypes::DataType| {
                arrow::compute::cast(batch.column(at), &ty).expect("the declared type")
            };
            let ids = column(0, arrow::datatypes::DataType::Int64);
            let routes = column(1, arrow::datatypes::DataType::Utf8);
            let oks = column(2, arrow::datatypes::DataType::Boolean);
            use arrow::array::AsArray;
            let ids = ids.as_primitive::<arrow::datatypes::Int64Type>();
            let (routes, oks) = (routes.as_string::<i32>(), oks.as_boolean());
            for ((id, route), ok) in ids.iter().zip(routes.iter()).zip(oks.iter()) {
                got.push(json!([id, route, ok]));
            }
        }
        assert_eq!(got, expected, "{query}");
    }
    fixture.stop().await;
}

#[cfg(feature = "mcp")]
mod with_mcp {
    use super::*;
    use rmcp::model::{CallToolRequestParams, ProtocolVersion};
    use rmcp::service::{ClientLifecycleMode, RunningService};
    use rmcp::transport::StreamableHttpClientTransport;
    use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
    use rmcp::{ClientServiceExt, RoleClient};

    async fn connect(running: &ravel_server::Running) -> RunningService<RoleClient, ()> {
        let transport = StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(format!(
                "http://{}/mcp",
                running.http_addr
            ))
            .auth_header(TOKEN),
        );
        ().serve_with_lifecycle(
            transport,
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            },
        )
        .await
        .expect("the client reaches the server")
    }

    async fn call(
        client: &RunningService<RoleClient, ()>,
        tool: &'static str,
        arguments: serde_json::Value,
    ) -> serde_json::Value {
        let serde_json::Value::Object(arguments) = arguments else {
            panic!("tool arguments are an object");
        };
        let result = client
            .call_tool(CallToolRequestParams::new(tool).with_arguments(arguments))
            .await
            .expect("the tool answers");
        let envelope = result.structured_content.expect("an envelope");
        assert_eq!(result.is_error, Some(false), "{tool}: {envelope}");
        envelope
    }

    /// The cells of `names`, in that order, of each row of `envelope`.
    fn cells(envelope: &serde_json::Value, names: &[&str]) -> Vec<serde_json::Value> {
        let columns = envelope["data"]["columns"].as_array().expect("columns");
        let at: Vec<usize> = names
            .iter()
            .map(|name| {
                columns
                    .iter()
                    .position(|column| column["name"] == *name)
                    .unwrap_or_else(|| panic!("no column {name}: {envelope}"))
            })
            .collect();
        envelope["data"]["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| at.iter().map(|&i| row[i].clone()).collect())
            .collect()
    }

    /// `rows` as the tools write them: a 64-bit integer is a JSON string.
    fn with_text_integers(rows: serde_json::Value) -> serde_json::Value {
        match rows {
            serde_json::Value::Array(items) => items.into_iter().map(with_text_integers).collect(),
            serde_json::Value::Number(number) => json!(number.to_string()),
            other => other,
        }
    }

    fn window(fixture: &Fixture) -> serde_json::Value {
        json!({
            "start_ns": (fixture.before_ns - NS_PER_MIN).to_string(),
            "end_ns": now_ns().to_string(),
        })
    }

    /// The same rows from `ravel_query_sql`, and from `ravel_search_logs` with
    /// a predicate on a body column.
    #[tokio::test]
    async fn body_path_columns_over_the_mcp_tools() {
        let fixture = Fixture::start(&[]).await;
        let client = connect(&fixture.running).await;
        let names = ["user_id", "http.route", "ok"];

        let answer = call(
            &client,
            "ravel_query_sql",
            json!({
                "query": r#"SELECT ts, user_id, "http.route", ok FROM logs ORDER BY ts"#,
                "time_range": window(&fixture),
            }),
        )
        .await;
        assert_eq!(
            json!(cells(&answer, &names)),
            with_text_integers(json!([rows_of(&before()), rows_of(&after())].concat()))
        );

        for (predicate, expected) in [
            (
                json!({"key": "user_id", "op": "eq", "value": "7"}),
                json!([[7, "/a", true], [7, "/a", false]]),
            ),
            (
                json!({"key": "http.route", "op": "in", "value": ["/b", "/c"]}),
                json!([[3, "/b", false], [-4, "/c", true]]),
            ),
            (
                json!({"key": "ok", "op": "ne", "value": "true"}),
                json!([[3, "/b", false], [7, "/a", false]]),
            ),
        ] {
            let answer = call(
                &client,
                "ravel_search_logs",
                json!({"time_range": window(&fixture), "predicates": [predicate]}),
            )
            .await;
            assert_eq!(
                json!(cells(&answer, &names)),
                with_text_integers(expected),
                "{predicate}"
            );
        }
        client.cancel().await.expect("client stops");
        fixture.stop().await;
    }

    /// The declared `column` rows of `ravel_describe_data` for logs.
    async fn declared_rows(running: &ravel_server::Running) -> serde_json::Value {
        let client = connect(running).await;
        let answer = call(&client, "ravel_describe_data", json!({"signal": "logs"})).await;
        client.cancel().await.expect("client stops");
        answer["data"]["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .filter(|row| row[2]["declared"] == true)
            .cloned()
            .collect()
    }

    /// `ravel_describe_data` lists a body column among the declared columns,
    /// with its path. A tenant without body paths has the same rows as before.
    #[tokio::test]
    async fn describe_lists_body_columns_with_their_path() {
        let flags = [("subject", DeclaredColumnType::Str)];
        let subject = json!(["column", "subject", {
            "type": "Dictionary(Int32, Utf8)", "nullable": true, "declared": true,
        }]);

        let fixture = Fixture::start(&flags).await;
        assert_eq!(
            declared_rows(&fixture.running).await,
            json!([
                ["column", "http.route", {
                    "type": "Dictionary(Int32, Utf8)", "nullable": true, "declared": true,
                    "body_path": ["http.route"],
                }],
                ["column", "ok", {
                    "type": "Boolean", "nullable": true, "declared": true,
                    "body_path": ["ok"],
                }],
                subject,
                ["column", "user_id", {
                    "type": "Int64", "nullable": true, "declared": true,
                    "body_path": ["user", "id"],
                }],
            ])
        );
        fixture.stop().await;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        write_compat(store.as_ref(), 6).await;
        let running = start(&store, &flags).await;
        assert_eq!(declared_rows(&running).await, json!([subject]));
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// How to run the test that needs both binaries, both of the profile the gates
/// use.
const RUN_WITH_CLI: &str = "cargo build --locked --profile ci -p ravel-cli && \
    RAVEL_REQUIRE_CLI_BINARY=1 cargo nextest run --locked --cargo-profile ci -p ravel-server \
    --features sql --test body_path_columns_e2e";

/// The `ravel-cli` beside this package's binary, or `None` when the caller does
/// not say that it is of this build.
fn cli_binary() -> Option<PathBuf> {
    if std::env::var_os("RAVEL_REQUIRE_CLI_BINARY").is_none() {
        println!("SKIP: RAVEL_REQUIRE_CLI_BINARY is not set. To run this test: {RUN_WITH_CLI}");
        return None;
    }
    let binary = Path::new(env!("CARGO_BIN_EXE_ravel-server"))
        .with_file_name(format!("ravel-cli{}", std::env::consts::EXE_SUFFIX));
    assert!(
        binary.is_file(),
        "RAVEL_REQUIRE_CLI_BINARY is set and {} is not built. To run this test: {RUN_WITH_CLI}",
        binary.display()
    );
    Some(binary)
}

/// A bucket behind an S3 endpoint, the flags with which both binaries open it,
/// and its deployment key.
struct Bucket {
    flags: Vec<String>,
    key_file: tempfile::NamedTempFile,
}

impl Bucket {
    async fn start() -> Bucket {
        let (endpoint, _) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
        let key_file = tempfile::NamedTempFile::new().expect("key file");
        std::fs::write(key_file.path(), DEPLOYMENT_KEY).expect("write the key");
        let flags = [
            "--store",
            "s3",
            "--s3-bucket",
            "body-paths",
            "--s3-endpoint",
            &endpoint,
            "--s3-access-key",
            "test",
            "--s3-secret-key",
            "test",
        ]
        .map(str::to_string)
        .into();
        Bucket { flags, key_file }
    }

    /// `binary` with the store flags and without a flag variable of the caller.
    fn command(&self, binary: &Path) -> Command {
        let mut command = Command::new(binary);
        for (var, _) in std::env::vars() {
            if var.starts_with("RAVEL_") {
                command.env_remove(var);
            }
        }
        command
            .args(&self.flags)
            .arg("--tenant-hash-key-file")
            .arg(self.key_file.path())
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .stdin(Stdio::null());
        command
    }

    /// Runs one `ravel-cli` command, which must succeed.
    async fn cli(&self, binary: &Path, args: &[&str]) {
        let mut command = self.command(binary);
        command.args(args);
        let output = tokio::task::spawn_blocking(move || command.output())
            .await
            .expect("join")
            .expect("ravel-cli runs");
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// Starts `ravel-server` and returns once it listens, or fails after
    /// [`STARTUP_DEADLINE`].
    async fn server(&self) -> ServerProcess {
        let mut command = self.command(Path::new(env!("CARGO_BIN_EXE_ravel-server")));
        command
            .args(["--tenant-token", &format!("{TOKEN}={TENANT}")])
            .args(["--listen-http", "127.0.0.1:0"])
            .args(["--listen-grpc", "127.0.0.1:0"])
            .stdout(Stdio::piped());
        tokio::task::spawn_blocking(move || {
            let mut child = command.spawn().expect("ravel-server runs");
            let stdout = BufReader::new(child.stdout.take().expect("piped"));
            let mut server = ServerProcess {
                child,
                addr: String::new(),
            };
            let (sender, lines) = mpsc::channel();
            // Reads to the end: the pipe must not fill up while the process
            // serves.
            std::thread::spawn(move || {
                for line in stdout.lines().map_while(Result::ok) {
                    let _ = sender.send(line);
                }
            });
            let deadline = Instant::now() + STARTUP_DEADLINE;
            let mut log = String::new();
            while server.addr.is_empty() {
                let line = lines
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .unwrap_or_else(|err| panic!("the server did not listen ({err}): {log}"));
                if let Some((_, fields)) = line.split_once("ravel-server listening http=") {
                    server.addr = fields.split(' ').next().expect("an address").to_string();
                }
                log.push_str(&line);
                log.push('\n');
            }
            server
        })
        .await
        .expect("join")
    }
}

/// A running `ravel-server`, killed when it is dropped: what it acknowledged is
/// in the bucket.
struct ServerProcess {
    child: Child,
    addr: String,
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The steps of an operator with the two shipped binaries over one bucket:
/// `ravel-cli` activates `rlog` 6 and declares the paths, and a filter over HTTP
/// SQL reads them from a map body and from a JSON string body. Logs sent after
/// the declaration come from the columns alone. Logs sent before it come from
/// the body text, and the three figures count that object exactly.
///
/// FLIP: `compat activate` left out, which answers the first figures with the
/// object of `after`. FLIP: `body-path declare` left out, which refuses the
/// column.
#[tokio::test(flavor = "multi_thread")]
async fn declared_body_column_filters_map_body_logs_through_the_sql_endpoint() {
    let Some(cli) = cli_binary() else { return };
    let bucket = Bucket::start().await;
    bucket.cli(&cli, &["store", "qualify"]).await;
    bucket.cli(&cli, &["compat", "init"]).await;
    bucket
        .cli(
            &cli,
            &[
                "compat",
                "activate",
                "--family",
                "rlog",
                "--version",
                "6",
                "--pre-baseline-processes-terminated",
                "--writer-roles-can-read-compat",
            ],
        )
        .await;

    let now_ns = now_ns();
    let (before_ns, after_ns) = (now_ns - 20 * NS_PER_MIN, now_ns - 2 * NS_PER_MIN);
    let first = bucket.server().await;
    export_to(&first.addr, request(before(), before_ns)).await;
    drop(first);
    for path in [
        &[
            "--key", "user", "--key", "id", "--type", "i64", "--name", "user_id",
        ][..],
        &["--path-json", r#"["ok"]"#, "--type", "bool", "--name", "ok"],
    ] {
        let declare = [
            "body-path",
            "declare",
            "--tenant",
            TENANT,
            "--readers-rolled-out",
        ];
        bucket.cli(&cli, &[&declare[..], path].concat()).await;
    }
    let second = bucket.server().await;
    export_to(&second.addr, request(after(), after_ns)).await;

    let http = reqwest::Client::new();
    let query = "SELECT user_id, ok FROM logs WHERE user_id < 100 ORDER BY ts";
    let window = (after_ns - NS_PER_MIN, now_ns);
    let answer = sql_at(&http, &second.addr, window, query).await;
    assert_eq!(rows(&answer), &json!([[7, false], [-4, true]]));
    assert_eq!(fallback(&answer), [0, 0, 0]);

    let window = (before_ns - NS_PER_MIN, after_ns - NS_PER_MIN);
    let answer = sql_at(&http, &second.addr, window, query).await;
    assert_eq!(rows(&answer), &json!([[7, true], [3, false]]));
    let old = before();
    let bytes: usize = old.iter().map(|case| case.stored.len()).sum();
    assert_eq!(fallback(&answer), [1, old.len() as u64, bytes as u64]);
}
