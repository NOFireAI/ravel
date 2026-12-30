//! Reachability proof for the query-audit pipeline installed into the
//! shipping `ravel-server` binary's start path (issue #1378): a real
//! [`ravel_server::start`] server, not a hand-built router, spawns one
//! `ravel_maintain::AuditPipeline` in every query-serving mode and installs
//! its sink at every one of the nine places `start` installs one, on both
//! listeners, and none at all in the modes that mount no query surface.
//!
//! The tests that need SQL live behind the `sql` feature; every other test
//! uses PromQL, which is always compiled in, so the file builds and the rest
//! of this suite runs under both the default feature set and `--features sql`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;

use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::{AttrValue, LogRecord, Predicate, RlogConfig, RlogReader};
use ravel_maintain::QUERY_AUDIT_SHARD;
use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantHash, TenantId};
use uuid::Uuid;

const TOKEN: &str = "acme-token";

/// The maintain-worker record keys `--mode maintain` requires (ADR-3130),
/// under a fixed test key; `None` in every other mode.
fn maintain_record_keys(mode: Mode) -> Option<ravel_maintain::worker_set::MaintainRecordKeys> {
    matches!(mode, Mode::Maintain).then(|| {
        ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[[0x5C; 32]])
            .expect("one maintain key")
    })
}
const TENANT: &str = "acme";
/// A second tenant, for the per-tenant audit-routing tests. Distinct token and
/// distinct tenant id, so the two resolve to different `TenantHash`es. Used
/// only by `two_tenants_each_read_only_their_own_audit`, which is SQL-only;
/// gated the same way so the default-feature build has no unused constant.
#[cfg(feature = "sql")]
const TOKEN_B: &str = "beta-token";
#[cfg(feature = "sql")]
const TENANT_B: &str = "beta";
/// The bearer token the mTLS listener's own resolver accepts. A distinct
/// credential, because the two listeners authenticate against different
/// resolvers, but mapped to the same tenant as [`TOKEN`] so one audit trail
/// holds both listeners' records.
const MTLS_TOKEN: &str = "acme-mtls-token";
/// The audit tokenization key the redaction tests run under, in the hex
/// spelling `RAVEL_AUDIT_TOKEN_KEY` takes: 32 bytes of `0x01`. A fixed key
/// makes every token below a constant, so a pinned `query.text` catches a
/// changed token shape or a literal position that stopped being redacted.
const AUDIT_TOKEN_KEY_HEX: &str =
    "0101010101010101010101010101010101010101010101010101010101010101";
const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// Small so `Catalog::resolve` issues few LISTs, matching `sql_endpoint.rs`
/// and `otlp_trace_export_e2e.rs`.
const NOW_NS: i64 = 4 * NS_PER_HOUR;
/// `/api/v1/query_range`'s `start`/`end` are Unix seconds, not nanoseconds.
const NOW_S: i64 = NOW_NS / 1_000_000_000;

/// One real segment plus its commit record for `TENANT` (mirrors
/// `otlp_trace_export_e2e.rs::publish_segment`), so a query against it
/// returns a clean 200 through the real router.
async fn publish_segment(store: &dyn ObjectStoreBackend, metric: &str, samples: &[(i64, f64)]) {
    publish_segment_for(store, TENANT, metric, samples).await
}

/// [`publish_segment`] for an arbitrary tenant name, so a multi-tenant test can
/// give each of its tenants real data to query.
async fn publish_segment_for(
    store: &dyn ObjectStoreBackend,
    tenant_name: &str,
    metric: &str,
    samples: &[(i64, f64)],
) {
    let tenant = TenantId::new(tenant_name);
    let tenant_hash = tenant.hash();
    let label_set = LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: metric.to_string(),
    }])
    .expect("labels");
    let series = vec![SeriesInput {
        series_id: SeriesId::compute(&tenant, metric, &label_set).expect("series id"),
        labels: label_set,
        samples: samples
            .iter()
            .map(|(ts_ns, value)| Sample {
                ts_ns: *ts_ns,
                value: *value,
            })
            .collect(),
    }];
    let writer_id = Uuid::from_u128(2_000);
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: 1,
    };
    let written = SegmentWriter::write(
        series,
        identity,
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: 1,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// The `--audit-mode required` pipeline config with the default batch and age.
/// The query audit is off by default (ADR-0062 opt-in amendment), so every
/// start here that expects a record names its mode rather than inheriting one.
fn required() -> Option<ravel_maintain::AuditPipelineConfig> {
    Some(ravel_maintain::AuditPipelineConfig {
        audit_mode: ravel_maintain::AuditMode::Required,
        ..Default::default()
    })
}

fn server_config(
    tokens: HashMap<String, TenantId>,
    mode: Mode,
    audit_pipeline: Option<ravel_maintain::AuditPipelineConfig>,
    fold_tenants: Vec<TenantHash>,
    audit_text: ravel_maintain::AuditTextPolicy,
) -> ServerConfig {
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline,
        audit_text,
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
        mode,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: ravel_server::tenant::build_resolver(tokens, false),
        mtls_listener: None,
        fold_tenants,
        fold: FoldTaskConfig {
            enabled: false,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig {
            worker_record_keys: maintain_record_keys(mode),
            ..ravel_server::MaintenanceTaskConfig::default()
        },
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
    }
}

/// Starts a real server (the binary's own `ravel_server::start` path) over
/// `store`, in `mode`, with `audit_pipeline` as its resolved
/// `--audit-mode`/`--audit-max-batch`/`--audit-max-age` config (`None` is
/// `--audit-mode off`).
async fn start_server(
    store: Arc<dyn ObjectStoreBackend>,
    mode: Mode,
    audit_pipeline: Option<ravel_maintain::AuditPipelineConfig>,
) -> ravel_server::Running {
    start_server_with(
        store,
        mode,
        audit_pipeline,
        &[(TOKEN, TENANT)],
        vec![TenantId::new(TENANT).hash()],
        Default::default(),
    )
    .await
}

/// The `--audit-text redacted` posture under a fixed tokenization key,
/// resolved through the same `config` entry point `main` uses, so the tokens
/// the redaction tests pin are constants rather than values discovered at run
/// time.
fn redacted_text_policy() -> ravel_maintain::AuditTextPolicy {
    ravel_server::config::resolve_audit_text_policy(
        ravel_server::config::AuditTextArg::Redacted,
        Some(AUDIT_TOKEN_KEY_HEX),
        None,
    )
    .expect("an explicit key resolves the redacted posture")
}

/// The `--audit-text plaintext` posture, resolved through the same entry point
/// as [`redacted_text_policy`] so the flag-to-posture mapping is under test
/// rather than assumed.
fn plaintext_text_policy() -> ravel_maintain::AuditTextPolicy {
    ravel_server::config::resolve_audit_text_policy(
        ravel_server::config::AuditTextArg::Plaintext,
        None,
        None,
    )
    .expect("the plaintext posture resolves without a key")
}

/// [`start_server`] with an explicit bearer-token table and `fold_tenants`
/// list, so a test can serve several tenants and can start a server with no
/// static tenant list at all (the OIDC/mTLS deployment shape).
async fn start_server_with(
    store: Arc<dyn ObjectStoreBackend>,
    mode: Mode,
    audit_pipeline: Option<ravel_maintain::AuditPipelineConfig>,
    token_pairs: &[(&str, &str)],
    fold_tenants: Vec<TenantHash>,
    audit_text: ravel_maintain::AuditTextPolicy,
) -> ravel_server::Running {
    let mut tokens = HashMap::new();
    for (token, tenant) in token_pairs {
        tokens.insert((*token).to_string(), TenantId::new(*tenant));
    }
    ravel_server::start(
        server_config(tokens, mode, audit_pipeline, fold_tenants, audit_text),
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

/// Every `kind=query` record written to `TENANT`'s query-audit shard
/// (mirrors `sql_endpoint.rs::query_audit_records`; integration test binaries
/// cannot share private helpers across files).
async fn query_audit_records(store: &dyn ObjectStoreBackend, tenant: &TenantId) -> Vec<LogRecord> {
    let tenant_hash = tenant.hash();
    let prefix = keys::commit_shard_prefix(&tenant_hash, Signal::Audit, QUERY_AUDIT_SHARD)
        .expect("audit commit prefix");
    let metas = list_all(store, &prefix).await.expect("list audit commits");
    let cfg = RlogConfig::default();
    let mut out = Vec::new();
    for meta in metas {
        let got = store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get commit");
        let commit = record::decode(&got.data).expect("decode commit");
        let data_key = keys::reconstruct_data_key(&commit).expect("data key");
        let object = store
            .get(&data_key, GetRange::Full)
            .await
            .expect("get data");
        let reader = RlogReader::new(object.data.as_ref(), &cfg).expect("rlog reader");
        let (rows, _stats) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        for row in rows {
            if attr(&row, "kind") == Some("query") {
                out.push(row);
            }
        }
    }
    out
}

/// Every L0 data-object key on any tenant's [`Signal::Audit`] prefix. The
/// signal prefix for `Signal::Audit` is `u`, so `t/<hex>/u/l0/` selects audit
/// data objects and excludes their commit records and every other signal.
#[cfg(feature = "sql")]
async fn audit_data_object_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
    list_all(store, "t/")
        .await
        .expect("list every tenant prefix")
        .into_iter()
        .map(|meta| meta.key)
        .filter(|key| key.contains("/u/l0/"))
        .collect()
}

/// Runs one SQL statement as `token` over an explicit event-time window (Unix
/// seconds) and returns the response status and decoded JSON body.
#[cfg(feature = "sql")]
async fn run_sql(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    sql: &str,
    start_s: i64,
    end_s: i64,
) -> (reqwest::StatusCode, serde_json::Value) {
    let response = client
        .post(format!("{base}/api/v1/sql"))
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(
            serde_json::json!({
                "query": sql,
                "start": start_s as f64,
                "end": end_s as f64,
            })
            .to_string(),
        )
        .send()
        .await
        .expect("sql request sent");
    let status = response.status();
    let value: serde_json::Value = response.json().await.expect("sql response is JSON");
    (status, value)
}

/// The wall-clock second the server's own clock is reading. `ravel_server::start`
/// takes no injected clock, so a query-audit record it writes is stamped with
/// real time; an `audit` statement therefore needs a window around real now
/// rather than around the 1970 timestamps the sample segments use.
#[cfg(feature = "sql")]
fn now_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock is after the unix epoch")
        .as_secs() as i64
}

/// The value of a string `attrs` entry, or `None` if absent or non-string.
fn attr<'a>(row: &'a LogRecord, key: &str) -> Option<&'a str> {
    row.attrs
        .iter()
        .find(|(k, _)| k == key)
        .and_then(|(_, v)| match v {
            AttrValue::Str(s) => Some(s.as_str()),
            _ => None,
        })
}

/// `POST /api/v1/sql` against a real started server writes exactly one
/// `kind=query` audit record with `query.language=sql`.
#[cfg(feature = "sql")]
#[tokio::test]
async fn sql_query_writes_one_query_audit_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server(store.clone(), Mode::All, required()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let sql = "SELECT ts, value FROM samples ORDER BY ts";
    let response = client
        .post(format!("{base}/api/v1/sql"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(
            serde_json::json!({
                "query": sql,
                "start": 0.0,
                "end": NOW_NS as f64 / 1_000_000_000.0,
            })
            .to_string(),
        )
        .send()
        .await
        .expect("sql request sent");
    assert_eq!(response.status(), 200, "the sql query should succeed");

    let tenant = TenantId::new(TENANT);
    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert_eq!(records.len(), 1, "exactly one query-audit record");
    let row = &records[0];
    assert_eq!(attr(row, "query.language"), Some("sql"));
    assert_eq!(attr(row, "query.status"), Some("ok"));
    assert_eq!(
        attr(row, "query.tenant"),
        Some(tenant.hash().to_hex().as_str())
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// `GET /api/v1/query_range` against a real started server writes exactly one
/// `kind=query` audit record with `query.language=promql`.
#[tokio::test]
async fn promql_query_writes_one_query_audit_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server(store.clone(), Mode::All, required()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let response = client
        .get(format!("{base}/api/v1/query_range"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[
            ("query", "m".to_string()),
            ("start", "0".to_string()),
            ("end", NOW_S.to_string()),
            ("step", "60s".to_string()),
        ])
        .send()
        .await
        .expect("query_range request sent");
    assert_eq!(response.status(), 200, "the promql query should succeed");

    let tenant = TenantId::new(TENANT);
    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert_eq!(records.len(), 1, "exactly one query-audit record");
    let row = &records[0];
    assert_eq!(attr(row, "query.language"), Some("promql"));
    assert_eq!(attr(row, "query.status"), Some("ok"));
    assert_eq!(
        attr(row, "query.tenant"),
        Some(tenant.hash().to_hex().as_str())
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// One request per audited HTTP surface the server under test mounts, as
/// `token`, each carrying spoofed `x-ravel-subject` and
/// `x-ravel-client-cert-cn` headers. Each entry is the surface's name, the
/// request, the status it answers, and how many `kind=query` records it
/// writes. `ddl` says whether `token` holds the `ddl` capability: with it a
/// DDL statement writes its `attempted` and outcome records, without it the
/// one refusal record.
#[cfg(feature = "sql")]
fn subject_surface_requests(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    ddl: bool,
) -> Vec<(&'static str, reqwest::RequestBuilder, u16, usize)> {
    let authed = |request: reqwest::RequestBuilder| {
        request
            .header("authorization", format!("Bearer {token}"))
            .header("x-ravel-subject", "mallory")
            .header("x-ravel-client-cert-cn", "mallory")
    };
    let post = |path: &str, body: serde_json::Value| {
        authed(client.post(format!("{base}{path}")))
            .header("content-type", "application/json")
            .body(body.to_string())
    };
    let get = |path: &str, query: Vec<(&'static str, String)>| {
        authed(client.get(format!("{base}{path}"))).query(&query)
    };
    let mut surfaces = vec![
        (
            "sql",
            post(
                "/api/v1/sql",
                serde_json::json!({
                    "query": "SELECT ts, value FROM samples ORDER BY ts",
                    "start": 0.0,
                    "end": NOW_S as f64,
                }),
            ),
            200,
            1,
        ),
        (
            "promql instant",
            get(
                "/api/v1/query",
                vec![("query", "m".to_string()), ("time", NOW_S.to_string())],
            ),
            200,
            1,
        ),
        (
            "promql range",
            get(
                "/api/v1/query_range",
                vec![
                    ("query", "m".to_string()),
                    ("start", "0".to_string()),
                    ("end", NOW_S.to_string()),
                    ("step", "60s".to_string()),
                ],
            ),
            200,
            1,
        ),
        ("labels", get("/api/v1/labels", window_params()), 200, 1),
        (
            "label_values",
            get("/api/v1/label/__name__/values", window_params()),
            200,
            1,
        ),
        ("series", get("/api/v1/series", window_params()), 200, 1),
        (
            "analytics",
            post(
                "/api/v1/analytics",
                serde_json::json!({
                    "query": "m",
                    "start": 0.0,
                    "end": NOW_S as f64,
                    "step": 60.0,
                    "op": {"type": "summary", "percentiles": [0.5]},
                }),
            ),
            200,
            1,
        ),
        (
            "exemplars",
            get(
                "/api/v1/query_exemplars",
                vec![
                    ("query", "m".to_string()),
                    ("start", "0".to_string()),
                    ("end", NOW_S.to_string()),
                ],
            ),
            200,
            1,
        ),
        (
            "traces",
            get("/api/traces/00112233445566778899aabbccddeeff", Vec::new()),
            200,
            1,
        ),
        // An unknown id: the v2 route answers 200 with an empty trace and the
        // v1 route 404, and each lookup still writes its record.
        (
            "tempo_traces_v2",
            get(
                "/tempo/api/v2/traces/00112233445566778899aabbccddeeff",
                Vec::new(),
            ),
            200,
            1,
        ),
        (
            "tempo_traces_v1",
            get(
                "/tempo/api/traces/00112233445566778899aabbccddeeff",
                Vec::new(),
            ),
            404,
            1,
        ),
        // The tenant holds one recent trace, so the search makes its
        // three reads, and one that matches nothing makes the first alone.
        ("tempo_search", get("/tempo/api/search", Vec::new()), 200, 3),
        (
            "tempo_search_empty",
            get(
                "/tempo/api/search",
                vec![("q", "{name=\"absent\"}".to_string())],
            ),
            200,
            1,
        ),
        (
            "tempo_tag_values",
            get("/tempo/api/v2/search/tag/name/values", Vec::new()),
            200,
            1,
        ),
        // The tag names are fixed, and so are the values of status: no query
        // runs, so there is nothing to record.
        (
            "tempo_tags",
            get("/tempo/api/v2/search/tags", Vec::new()),
            200,
            0,
        ),
        (
            "tempo_status_values",
            get("/tempo/api/v2/search/tag/status/values", Vec::new()),
            200,
            0,
        ),
    ];
    surfaces.push(if ddl {
        (
            "ddl",
            post(
                "/api/v1/sql",
                serde_json::json!({ "query": "DROP TABLE no_such_table" }),
            ),
            DDL_UNKNOWN_TABLE_STATUS,
            2,
        )
    } else {
        (
            "ddl",
            post(
                "/api/v1/sql",
                serde_json::json!({ "query": "DROP TABLE no_such_table" }),
            ),
            403,
            1,
        )
    });
    #[cfg(feature = "esql")]
    surfaces.push((
        "esql",
        post(
            "/api/v1/esql",
            serde_json::json!({ "query": "FROM logs | LIMIT 10" }),
        ),
        200,
        1,
    ));
    surfaces
}

/// Store one span that started a minute ago, over OTLP HTTP.
#[cfg(feature = "sql")]
async fn export_recent_span(client: &reqwest::Client, base: &str, token: &str) {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use prost::Message;

    let start = u64::try_from(now_seconds() - 60).expect("after the epoch") * 1_000_000_000;
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![7; 16],
                    span_id: vec![7; 8],
                    name: "recent".to_string(),
                    start_time_unix_nano: start,
                    end_time_unix_nano: start + 1,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let response = client
        .post(format!("{base}/v1/traces"))
        .bearer_auth(token)
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "strict")
        .body(request.encode_to_vec())
        .send()
        .await
        .expect("export sent");
    assert_eq!(response.status().as_u16(), 200);
}

/// `(records, records naming alice by static token, records with neither
/// principal attribute)` over `rows`.
#[cfg(feature = "sql")]
fn subject_counts(rows: &[LogRecord]) -> (usize, usize, usize) {
    let named = rows
        .iter()
        .filter(|row| {
            attr(row, ravel_maintain::ATTR_PRINCIPAL_SUBJECT) == Some("alice")
                && attr(row, ravel_maintain::ATTR_PRINCIPAL_SUBJECT_SOURCE) == Some("static_token")
        })
        .count();
    let bare = rows
        .iter()
        .filter(|row| {
            !row.attrs.iter().any(|(k, _)| {
                k == ravel_maintain::ATTR_PRINCIPAL_SUBJECT
                    || k == ravel_maintain::ATTR_PRINCIPAL_SUBJECT_SOURCE
            })
        })
        .count();
    (rows.len(), named, bare)
}

/// The status `DROP TABLE` of a table that does not exist answers a caller
/// holding the `ddl` capability.
#[cfg(feature = "sql")]
const DDL_UNKNOWN_TABLE_STATUS: u16 = 404;

/// Every audited HTTP surface writes records naming the subject the caller's
/// configured token carries, with its source, and a token with no subject
/// leaves both attributes off. The DDL path is covered at its refusal, its
/// `attempted` record and its outcome record. The subject comes from the
/// resolved principal only: a client-supplied `x-ravel-subject` or
/// `x-ravel-client-cert-cn` header, sent with every token, changes nothing,
/// the tenant attribution is unchanged, and no response body names the
/// subject. Each surface is checked on the records its own request added, and
/// every miss is reported before the test fails, so one run names every
/// surface that dropped the subject.
#[cfg(feature = "sql")]
#[tokio::test]
async fn every_query_surface_names_the_callers_configured_subject() {
    const LABELLED: &str = "acme-labelled-token";
    const LABELLED_NO_DDL: &str = "acme-labelled-no-ddl-token";
    const PLAIN: &str = "acme-plain-token";
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;

    let tenant = TenantId::new(TENANT);
    let alice = |ddl: bool| {
        let mut principal = ravel_tenant_resolve::Principal::tenant_only(tenant.clone());
        principal.ddl = ddl;
        principal.subject = Some(
            ravel_tenant_resolve::Subject::new(
                ravel_tenant_resolve::SubjectSource::StaticToken,
                "alice",
            )
            .expect("a valid subject"),
        );
        principal
    };
    let mut plain = ravel_tenant_resolve::Principal::tenant_only(tenant.clone());
    plain.ddl = true;
    let principals = HashMap::from([
        (LABELLED.to_string(), alice(true)),
        (LABELLED_NO_DDL.to_string(), alice(false)),
        (PLAIN.to_string(), plain),
    ]);
    let mut config = server_config(
        HashMap::new(),
        Mode::All,
        required(),
        vec![tenant.hash()],
        Default::default(),
    );
    config.tenant_resolver =
        Arc::new(ravel_tenant_resolve::StaticBearerTokenResolver::with_principals(principals));
    let running = ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();
    export_recent_span(&client, &base, LABELLED).await;

    let mut bodies = Vec::new();
    let mut failures = Vec::new();
    for (token, ddl, labelled) in [
        (LABELLED, true, true),
        (LABELLED_NO_DDL, false, true),
        (PLAIN, true, false),
    ] {
        for (surface, request, want_status, want_records) in
            subject_surface_requests(&client, &base, token, ddl)
        {
            // Only the DDL surface differs between the two labelled tokens.
            if token == LABELLED_NO_DDL && surface != "ddl" {
                continue;
            }
            let before = subject_counts(&query_audit_records(store.as_ref(), &tenant).await);
            let response = request.send().await.expect("request sent");
            let got_status = response.status().as_u16();
            bodies.push(response.text().await.expect("response body"));
            let after = subject_counts(&query_audit_records(store.as_ref(), &tenant).await);
            let (records, named, bare) =
                (after.0 - before.0, after.1 - before.1, after.2 - before.2);
            let want = if labelled {
                (want_status, want_records, want_records, 0)
            } else {
                (want_status, want_records, 0, want_records)
            };
            let got = (got_status, records, named, bare);
            if got != want {
                failures.push(format!(
                    "{token} {surface}: (status, records, named, bare) = {got:?}, want {want:?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    for body in &bodies {
        assert!(
            !body.contains("alice"),
            "a response names the subject: {body}"
        );
    }

    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert!(!records.is_empty(), "the surfaces wrote audit records");
    for row in &records {
        assert_eq!(
            attr(row, "query.tenant"),
            Some(tenant.hash().to_hex().as_str())
        );
        for (key, value) in &row.attrs {
            assert!(
                !matches!(value, AttrValue::Str(s) if s.contains("mallory")),
                "a client header reached the record under {key}"
            );
        }
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// `audit_mode=required`: faulting every PUT into the audit
/// keyspace fails the query closed with 503, after usage was already
/// recorded (T2a order) -- the query does not outlive its trail.
#[tokio::test]
async fn required_mode_fails_closed_on_audit_write_fault() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("audit store down".to_string()),
        )
        .with_key_contains("/u/"),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    // Metric segments live under "/m/", so setup is unaffected by the fault.
    publish_segment(backend.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server(backend.clone(), Mode::All, required()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let response = client
        .get(format!("{base}/api/v1/query_range"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[
            ("query", "m".to_string()),
            ("start", "0".to_string()),
            ("end", NOW_S.to_string()),
            ("step", "60s".to_string()),
        ])
        .send()
        .await
        .expect("query_range request sent");
    assert_eq!(
        response.status(),
        503,
        "a required-mode audit flush failure must fail the query closed"
    );
    let body = response.text().await.expect("response body readable");
    assert!(
        body.contains("query audit is temporarily unavailable"),
        "503 body must carry the audit-unavailable message, got: {body}"
    );

    assert_eq!(
        store.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Permanent),
        1,
        "exactly one faulted audit PUT"
    );

    let metrics = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request sent")
        .text()
        .await
        .expect("metrics body readable");
    // Usage was recorded before the audit write was attempted (the T2a
    // order), pinned as the accounting row itself: exactly one row, keyed
    // `success`, carrying exactly one query. The `ravel_query_*` family folds
    // only successful queries, so this record lives in the outcome split
    // alone.
    let outcomes = running.query_accounting.outcome_snapshot();
    assert_eq!(
        outcomes.len(),
        1,
        "exactly one usage row for the one query that ran: {outcomes:?}"
    );
    // `success` is the execution outcome, not the response status: step 4
    // folds the usage record before step 5 submits the audit event, so the
    // row states that the query ran and what it spent. The 503 the client saw
    // is the audit step's, recorded on `ravel_audit_write_failures_total` in
    // best-effort mode and asserted from the response here.
    assert_eq!(
        outcomes[0].status,
        ravel_server::metrics::QueryOutcomeStatus::Success,
        "the query itself ran to completion before its audit write failed"
    );
    assert_eq!(
        outcomes[0].counters.queries, 1,
        "exactly one query counted, recorded even though its audit write \
         failed"
    );
    // The same query must not also count as a completed one: the success
    // family renders no sample at all here, which is why asserting on the
    // family name alone proves nothing (its header renders unconditionally).
    let usage_samples: Vec<&str> = metrics
        .lines()
        .filter(|line| line.starts_with("ravel_query_queries_total{"))
        .collect();
    assert_eq!(
        usage_samples,
        Vec::<&str>::new(),
        "a query that failed closed must fold into no success sample"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// The query audit pipeline is a published-object writer like any other,
/// so `start` installs the `sys/compat` policy on it (ADR-4233, #4301). On a
/// keyed bucket whose `sys/compat` names an `rlog` version this build cannot
/// write, the audit flush is refused before its data PUT, and under
/// `audit_mode=required` the query fails closed with no audit object stored,
/// and `/metrics` counts the refusal under `family="rlog"`. A pipeline
/// spawned without the policy writes the record at the built-in
/// version and answers 200.
#[tokio::test]
async fn an_activated_store_refuses_the_query_audit_write() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let deployment_key = [0x4d; 32];
    let family = |name: &str, version: u32| ravel_proto::sys::v1::CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        activated_epoch: 1,
        ..Default::default()
    };
    ravel_catalog::compat::create_compat(
        store.as_ref(),
        &ravel_catalog::compat::CompatKeys::from_file_keys(&[deployment_key]).expect("key"),
        ravel_proto::sys::v1::CompatRecord {
            compat_epoch: 1,
            families: vec![family(
                ravel_catalog::compat::FAMILY_RLOG,
                u32::from(ravel_logseg::footer::SUPPORTED_VERSIONS.newest()) + 1,
            )],
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    let mut config = server_config(
        tokens,
        Mode::All,
        required(),
        vec![TenantId::new(TENANT).hash()],
        Default::default(),
    );
    config.deployment_key = Some(Box::new(deployment_key));
    let running = ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    let base = format!("http://{}", running.http_addr);

    let response = reqwest::Client::new()
        .get(format!("{base}/api/v1/query_range"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[
            ("query", "m".to_string()),
            ("start", "0".to_string()),
            ("end", NOW_S.to_string()),
            ("step", "60s".to_string()),
        ])
        .send()
        .await
        .expect("query_range request sent");
    assert_eq!(
        response.status(),
        503,
        "the audit write is refused under the compat policy, so the query fails closed"
    );
    let audit_objects: Vec<String> = list_all(store.as_ref(), "t/")
        .await
        .expect("list every tenant prefix")
        .into_iter()
        .map(|meta| meta.key)
        .filter(|key| key.contains("/u/"))
        .collect();
    assert_eq!(audit_objects, Vec::<String>::new());
    let metrics = reqwest::Client::new()
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics scrape completes")
        .text()
        .await
        .expect("metrics body is text");
    let refused = metrics
        .lines()
        .find_map(|line| {
            line.strip_prefix(
                r#"ravel_compat_publish_refused_total{mode="all",family="rlog",reason="active_version_not_writable"} "#,
            )
        })
        .and_then(|value| value.parse::<u64>().ok());
    assert!(
        refused.is_some_and(|count| count >= 1),
        "the audit refusal is counted under rlog:\n{metrics}"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// `audit_mode=best-effort`: the same fault logs and counts the failure
/// instead of failing the response.
#[tokio::test]
async fn best_effort_mode_serves_the_response_and_counts_the_failure() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("audit store down".to_string()),
        )
        .with_key_contains("/u/"),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    publish_segment(backend.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let audit_pipeline = ravel_maintain::AuditPipelineConfig {
        audit_mode: ravel_maintain::AuditMode::BestEffort,
        ..Default::default()
    };
    let running = start_server(backend.clone(), Mode::All, Some(audit_pipeline)).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let response = client
        .get(format!("{base}/api/v1/query_range"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[
            ("query", "m".to_string()),
            ("start", "0".to_string()),
            ("end", NOW_S.to_string()),
            ("step", "60s".to_string()),
        ])
        .send()
        .await
        .expect("query_range request sent");
    assert_eq!(
        response.status(),
        200,
        "a best-effort-mode audit flush failure must not fail the query"
    );

    assert_eq!(
        store.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Permanent),
        1,
        "exactly one faulted audit PUT"
    );
    // The failure is observable from outside the process, on `/metrics`, and
    // the rendered line carries exactly the one failure: a count of `2` (a
    // retry counted twice) or a second sample line would both fail here.
    let metrics = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request sent")
        .text()
        .await
        .expect("metrics body readable");
    let failure_samples: Vec<&str> = metrics
        .lines()
        .filter(|line| line.starts_with("ravel_audit_write_failures_total{"))
        .collect();
    assert_eq!(
        failure_samples,
        vec!["ravel_audit_write_failures_total{mode=\"all\"} 1"],
        "exactly one rendered sample, carrying exactly one counted failure"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// A single transient timeout on the first audit PUT is retried and the batch
/// still succeeds (the retry ladder added on top of #2035's fix), and the
/// retry is observable from outside the process on `/metrics`: exactly one
/// rendered `ravel_audit_put_retries_total` sample, carrying exactly one
/// counted retry, alongside a `ravel_audit_write_failures_total` that stays
/// at zero because the batch never actually failed.
#[tokio::test]
async fn a_retried_audit_put_is_counted_on_metrics_and_the_query_still_succeeds() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Put, ScriptedFault::Timeout)
            .with_key_contains("/u/")
            .with_occurrence(ravel_object_store::fault::Occurrence::Nth(1)),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    // Metric segments live under "/m/", so setup is unaffected by the fault.
    publish_segment(backend.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server(backend.clone(), Mode::All, required()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let response = client
        .get(format!("{base}/api/v1/query_range"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[
            ("query", "m".to_string()),
            ("start", "0".to_string()),
            ("end", NOW_S.to_string()),
            ("step", "60s".to_string()),
        ])
        .send()
        .await
        .expect("query_range request sent");
    assert_eq!(
        response.status(),
        200,
        "a single retried PUT must not fail the query"
    );

    assert_eq!(
        store.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Timeout),
        1,
        "exactly one faulted audit PUT, on its first attempt only"
    );

    let metrics = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request sent")
        .text()
        .await
        .expect("metrics body readable");
    let retry_samples: Vec<&str> = metrics
        .lines()
        .filter(|line| line.starts_with("ravel_audit_put_retries_total{"))
        .collect();
    assert_eq!(
        retry_samples,
        vec!["ravel_audit_put_retries_total{mode=\"all\"} 1"],
        "exactly one rendered sample, carrying exactly one counted retry"
    );
    let failure_samples: Vec<&str> = metrics
        .lines()
        .filter(|line| line.starts_with("ravel_audit_write_failures_total{"))
        .collect();
    assert_eq!(
        failure_samples,
        vec!["ravel_audit_write_failures_total{mode=\"all\"} 0"],
        "the retried batch still succeeded, so no write failure is counted"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// `Mode::Query` installs a pipeline and a real query route through it writes
/// a record; `Mode::Maintain` and `Mode::Gateway` serve no query surface, so
/// `start` installs no `AuditPipeline` for them, even under
/// `--audit-mode required`, and a request either mode does serve writes no
/// object into the query-audit shard.
///
/// Both directions are here on purpose. The negative cases alone pass on a
/// process that installs a pipeline nowhere, which is exactly the regression
/// the positive case rules out.
#[tokio::test]
async fn query_mode_installs_a_pipeline_and_maintain_and_gateway_do_not() {
    for mode in [Mode::Maintain, Mode::Gateway] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let running = start_server(store.clone(), mode, required()).await;
        let base = format!("http://{}", running.http_addr);
        let client = reqwest::Client::new();

        let response = client
            .get(format!("{base}/healthz"))
            .send()
            .await
            .expect("healthz request sent");
        assert_eq!(response.status(), 200, "mode {mode:?} must serve healthz");

        assert!(
            !running.has_audit_pipeline(),
            "mode {mode:?} must install no pipeline at all"
        );

        let tenant = TenantId::new(TENANT);
        let tenant_hash = tenant.hash();
        let prefix = keys::commit_shard_prefix(&tenant_hash, Signal::Audit, QUERY_AUDIT_SHARD)
            .expect("audit commit prefix");
        let metas = list_all(store.as_ref(), &prefix)
            .await
            .expect("list audit commits");
        assert_eq!(
            metas.len(),
            0,
            "mode {mode:?} must write zero audit objects"
        );

        // With no pipeline there is no failure counter to read, so the family
        // is absent rather than reported as a zero for a subsystem this mode
        // never ran.
        let metrics = client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request sent")
            .text()
            .await
            .expect("metrics body readable");
        assert!(
            !metrics.contains("ravel_audit_write_failures_total"),
            "mode {mode:?} installs no pipeline, so it must render no \
             audit-failure family at all"
        );
        assert!(
            !metrics.contains("ravel_audit_put_retries_total"),
            "mode {mode:?} installs no pipeline, so it must render no \
             audit-put-retry family at all"
        );

        running.shutdown().await.expect("graceful shutdown");
    }

    // The positive case: a query-only process does install one, and a real
    // route through its public listener writes a record through it.
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server(store.clone(), Mode::Query, required()).await;
    assert!(
        running.has_audit_pipeline(),
        "Mode::Query serves query surfaces, so it must install a pipeline"
    );
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let status = run_promql(&client, &base, "m").await;
    assert_eq!(status, 200, "Mode::Query must serve the promql surface");

    let records = query_audit_records(store.as_ref(), &TenantId::new(TENANT)).await;
    assert_eq!(
        records.len(),
        1,
        "the query-only mode's promql route must write exactly one record"
    );
    assert_eq!(attr(&records[0], "query.language"), Some("promql"));

    running.shutdown().await.expect("graceful shutdown");
}

/// A `tracing` writer that appends every emitted byte to a shared buffer, so a
/// test can read the startup line `start` logs.
#[cfg(feature = "sql")]
#[derive(Clone)]
struct CapturedLog(Arc<std::sync::Mutex<Vec<u8>>>);

#[cfg(feature = "sql")]
impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(feature = "sql")]
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLog {
    type Writer = CapturedLog;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Starts a `Mode::All` server with `audit_pipeline` and `audit_text`, runs one
/// SQL and one PromQL request (each must return 200), and returns the startup
/// log, whether a pipeline was installed, the number of commit keys on the
/// query-audit shard, and the `kind=query` records read back.
#[cfg(feature = "sql")]
async fn one_sql_and_one_promql_request(
    audit_pipeline: Option<ravel_maintain::AuditPipelineConfig>,
    audit_text: ravel_maintain::AuditTextPolicy,
) -> (String, bool, usize, Vec<LogRecord>) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;

    // While exactly one dispatcher is registered, tracing caches a callsite's
    // interest from the registering thread's own default, so a parallel test's
    // thread with no subscriber caches "never" for the line read here. A second
    // dispatcher kept alive for the process keeps interest computed across all.
    static KEEP_TWO_DISPATCHERS: std::sync::OnceLock<tracing::Dispatch> =
        std::sync::OnceLock::new();
    KEEP_TWO_DISPATCHERS
        .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
    let buffer = Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(CapturedLog(buffer.clone()))
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    let running = start_server_with(
        store.clone(),
        Mode::All,
        audit_pipeline,
        &[(TOKEN, TENANT)],
        vec![TenantId::new(TENANT).hash()],
        audit_text,
    )
    .await;
    drop(guard);
    let log = String::from_utf8(buffer.lock().expect("log buffer lock").clone())
        .expect("log bytes are utf-8");

    let installed = running.has_audit_pipeline();
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();
    let (sql_status, _) = run_sql(
        &client,
        &base,
        TOKEN,
        "SELECT ts, value FROM samples ORDER BY ts",
        0,
        NOW_S,
    )
    .await;
    assert_eq!(sql_status, 200, "the sql request must succeed");
    let promql_status = client
        .get(format!("{base}/api/v1/query_range"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[
            ("query", "m".to_string()),
            ("start", "0".to_string()),
            ("end", NOW_S.to_string()),
            ("step", "60s".to_string()),
        ])
        .send()
        .await
        .expect("query_range request sent")
        .status();
    assert_eq!(promql_status, 200, "the promql request must succeed");

    let tenant = TenantId::new(TENANT);
    let prefix = keys::commit_shard_prefix(&tenant.hash(), Signal::Audit, QUERY_AUDIT_SHARD)
        .expect("audit commit prefix");
    let commit_keys = list_all(store.as_ref(), &prefix)
        .await
        .expect("list audit commits")
        .len();
    let records = query_audit_records(store.as_ref(), &tenant).await;
    running.shutdown().await.expect("graceful shutdown");
    (log, installed, commit_keys, records)
}

/// The query audit is opt-in (ADR-0062 opt-in amendment): a server started
/// from the default arguments, with no `RAVEL_AUDIT_TOKEN_KEY` and the default
/// `redacted` text posture, starts, installs no pipeline, serves SQL and
/// PromQL, and writes nothing into the query-audit shard. The same requests
/// under `--audit-mode required` write exactly one record each, so the zero
/// is the mode's doing and not a request that never reached the sink.
#[cfg(feature = "sql")]
#[tokio::test]
async fn audit_off_by_default_installs_no_pipeline_and_writes_no_record() {
    let cli = ravel_server::config::Cli::parse_validated_from(["ravel-server"])
        .expect("the default arguments parse");
    assert_eq!(cli.mode, Mode::All);
    assert_eq!(
        cli.audit.audit_text,
        ravel_server::config::AuditTextArg::Redacted,
        "the default text posture is redacted, the one that needs a key"
    );
    let audit_pipeline = cli
        .resolve_audit_pipeline_config()
        .expect("the default audit config resolves");
    let audit_text = ravel_server::config::resolve_audit_text_policy_for_mode(
        cli.mode,
        cli.audit.audit_mode,
        cli.audit.audit_text,
        None,
        None,
    )
    .expect("with the audit off, no token key is needed to start");

    let (log, installed, commit_keys, records) =
        one_sql_and_one_promql_request(audit_pipeline, audit_text).await;
    assert!(
        log.contains("query audit resolved") && log.contains("audit_mode=\"off\""),
        "the startup log must stamp the audit mode as off: {log}"
    );
    assert!(!installed, "the default must install no audit pipeline");
    assert_eq!(
        commit_keys, 0,
        "the default must write no object into the query-audit shard"
    );
    assert!(records.is_empty());

    let (log, installed, commit_keys, records) =
        one_sql_and_one_promql_request(required(), redacted_text_policy()).await;
    assert!(
        log.contains("query audit resolved") && log.contains("audit_mode=\"required\""),
        "the startup log must stamp the audit mode as required: {log}"
    );
    assert!(installed, "--audit-mode required installs the pipeline");
    assert_eq!(
        commit_keys, 2,
        "one audit commit per request under --audit-mode required"
    );
    let mut languages: Vec<&str> = records
        .iter()
        .map(|row| attr(row, "query.language").expect("query.language attr"))
        .collect();
    languages.sort_unstable();
    assert_eq!(
        languages,
        vec!["promql", "sql"],
        "exactly one record per request under --audit-mode required"
    );
}

/// `/metrics` renders the `ravel_audit_*` families exactly when a pipeline runs:
/// present under `--audit-mode required`, absent under the default `off`,
/// where reporting a zero would claim a subsystem the process never ran.
#[tokio::test]
async fn metrics_render_the_audit_family_only_when_the_audit_is_enabled() {
    for (audit_pipeline, expect_family) in [(required(), true), (None, false)] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let running = start_server(store, Mode::All, audit_pipeline).await;
        let metrics = reqwest::Client::new()
            .get(format!("http://{}/metrics", running.http_addr))
            .send()
            .await
            .expect("metrics request sent")
            .text()
            .await
            .expect("metrics body readable");
        for family in [
            "ravel_audit_write_failures_total",
            "ravel_audit_put_retries_total",
        ] {
            assert_eq!(
                metrics.contains(family),
                expect_family,
                "{family} presence must follow the audit mode \
                 (expected present: {expect_family})"
            );
        }
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// A diagnostic sink that holds every write until its sender is dropped, as a
/// stalled reader of stdout does.
struct BlockedSink(std::sync::mpsc::Receiver<()>);

impl std::io::Write for BlockedSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let _ = self.0.recv();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// ADR-3853 F2: with the diagnostic sink blocked and its queue full, a query
/// under `--audit-mode required` still succeeds with its audit record in the
/// store, and `/metrics` renders the dropped lines the queue handle counts.
///
/// Installs the process-global subscriber, so no other test in this file may.
#[tokio::test]
async fn a_blocked_diagnostic_sink_leaves_a_required_audit_write_untouched() {
    const PAST_THE_BOUND: usize = 5;
    let (unblock, blocked) = std::sync::mpsc::channel();
    let (_guard, queue) = ravel_server::diagnostic_log::init_to(
        tracing_subscriber::EnvFilter::new("info"),
        None,
        BlockedSink(blocked),
    )
    .expect("writer thread");
    let (flooded_tx, flooded) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        for n in 0..ravel_tracing_export::QUEUE_MAX_LINES + PAST_THE_BOUND {
            tracing::info!("flood {n}");
        }
        let _ = flooded_tx.send(());
    });
    tokio::time::timeout(std::time::Duration::from_secs(60), flooded)
        .await
        .expect("logging must not wait for the blocked sink")
        .expect("the flood ran to its end");
    assert!(queue.dropped_lines() >= PAST_THE_BOUND as u64);

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0)]).await;
    let running = start_server(store.clone(), Mode::All, required()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    assert_eq!(run_promql(&client, &base, "m").await, 200);
    let records = query_audit_records(store.as_ref(), &TenantId::new(TENANT)).await;
    assert_eq!(records.len(), 1, "exactly one query-audit record");
    assert_eq!(attr(&records[0], "query.status"), Some("ok"));

    // The server logs on its own, so the count can move under a scrape. Take a
    // scrape it did not move under, and compare that one exactly.
    let mut compared = false;
    for _ in 0..50 {
        let before = queue.dropped_lines();
        let body = client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request sent")
            .text()
            .await
            .expect("metrics body readable");
        if queue.dropped_lines() != before {
            continue;
        }
        let samples: Vec<&str> = body
            .lines()
            .filter(|line| line.starts_with("ravel_log_lines_dropped_total"))
            .collect();
        assert_eq!(
            samples,
            [format!(
                "ravel_log_lines_dropped_total{{mode=\"all\"}} {before}"
            )]
        );
        assert!(body.contains("# TYPE ravel_log_lines_dropped_total counter"));
        compared = true;
        break;
    }
    assert!(compared, "the dropped count moved under every scrape");

    // The sink was blocked for all of the above.
    drop(unblock);
    running.shutdown().await.expect("graceful shutdown");
}

/// The shared body of the two per-tenant routing tests: two tenants each run
/// one SQL statement through one real server, and each reads its own
/// query-audit trail back and only its own.
///
/// One pipeline serves both tenants, so this is the assertion that the
/// pipeline routes per event rather than per construction. Every count is
/// exact: "at least one row" would pass on a store holding both tenants'
/// records under one prefix, which is the disclosure being ruled out.
#[cfg(feature = "sql")]
async fn two_tenants_each_read_only_their_own_audit(fold_tenants: Vec<TenantHash>) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment_for(store.as_ref(), TENANT, "m", &[(100, 1.0), (200, 2.5)]).await;
    publish_segment_for(store.as_ref(), TENANT_B, "m", &[(300, 3.5)]).await;
    let running = start_server_with(
        store.clone(),
        Mode::All,
        required(),
        &[(TOKEN, TENANT), (TOKEN_B, TENANT_B)],
        fold_tenants,
        Default::default(),
    )
    .await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let hash_a = TenantId::new(TENANT).hash();
    let hash_b = TenantId::new(TENANT_B).hash();
    assert_ne!(hash_a, hash_b, "the two tenants must hash differently");

    // One statement each. The texts differ so a mis-attributed record is
    // identifiable, not just miscounted.
    let (status, value) = run_sql(
        &client,
        &base,
        TOKEN,
        "SELECT ts, value FROM samples ORDER BY ts",
        0,
        NOW_S,
    )
    .await;
    assert_eq!(status, 200, "tenant a's statement should succeed: {value}");
    let (status, value) = run_sql(
        &client,
        &base,
        TOKEN_B,
        "SELECT value FROM samples ORDER BY ts",
        0,
        NOW_S,
    )
    .await;
    assert_eq!(status, 200, "tenant b's statement should succeed: {value}");

    // The store now holds exactly one audit data object per tenant, each under
    // that tenant's own prefix and nowhere else. Asserted before either audit
    // statement runs, since those add a record of their own.
    let keys = audit_data_object_keys(store.as_ref()).await;
    let prefix_a = format!("t/{}/u/l0/", hash_a.to_hex());
    let prefix_b = format!("t/{}/u/l0/", hash_b.to_hex());
    let under_a = keys.iter().filter(|key| key.starts_with(&prefix_a)).count();
    let under_b = keys.iter().filter(|key| key.starts_with(&prefix_b)).count();
    assert_eq!(
        under_a, 1,
        "exactly one audit object under {prefix_a}: {keys:?}"
    );
    assert_eq!(
        under_b, 1,
        "exactly one audit object under {prefix_b}: {keys:?}"
    );
    assert_eq!(
        keys.len(),
        2,
        "two audit objects in total, so none landed under a third prefix \
         (an all-zero hash, or one tenant's prefix holding both): {keys:?}"
    );

    // Each tenant reads its own trail: one row, its own hash, never the
    // other's. A window around real time, because `start` takes no injected
    // clock.
    let now_s = now_seconds();
    let audit_sql = "SELECT attrs['query.tenant'] FROM audit WHERE attrs['kind'] = 'query'";
    for (token, own, other) in [(TOKEN, hash_a, hash_b), (TOKEN_B, hash_b, hash_a)] {
        let (status, value) = run_sql(
            &client,
            &base,
            token,
            audit_sql,
            now_s - 3_600,
            now_s + 3_600,
        )
        .await;
        assert_eq!(status, 200, "the audit statement should succeed: {value}");
        let rows = value["data"]["rows"].as_array().expect("rows");
        assert_eq!(
            rows.len(),
            1,
            "exactly the one statement this tenant ran: {value}"
        );
        assert_eq!(
            rows[0][0],
            serde_json::json!(own.to_hex()),
            "the row must carry this tenant's own hash: {value}"
        );
        assert_ne!(
            rows[0][0],
            serde_json::json!(other.to_hex()),
            "the row must never carry the other tenant's hash: {value}"
        );
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// Two tenants, one process-wide pipeline: each tenant's query-audit record is
/// written under its own audit prefix, so each reads exactly its own statement
/// back through `audit` and never the other's.
#[cfg(feature = "sql")]
#[tokio::test]
async fn two_tenants_read_only_their_own_query_audit() {
    two_tenants_each_read_only_their_own_audit(vec![TenantId::new(TENANT).hash()]).await;
}

/// The same guarantee with no `--fold-tenant` list at all, which is the
/// OIDC/mTLS deployment shape: the pipeline has no static tenant list to fall
/// back on, and must still route each record by the tenant its request
/// resolved to.
#[cfg(feature = "sql")]
#[tokio::test]
async fn empty_fold_tenants_still_routes_audit_per_tenant() {
    two_tenants_each_read_only_their_own_audit(Vec::new()).await;
}

/// [`start_server`] for `TENANT` alone under an explicit `--audit-text`
/// posture, which is the only variable the three redaction tests below change.
async fn start_server_text(
    store: Arc<dyn ObjectStoreBackend>,
    audit_text: ravel_maintain::AuditTextPolicy,
) -> ravel_server::Running {
    start_server_with(
        store,
        Mode::All,
        required(),
        &[(TOKEN, TENANT)],
        vec![TenantId::new(TENANT).hash()],
        audit_text,
    )
    .await
}

/// Runs one PromQL instant query as `TOKEN` and returns the response status.
async fn run_promql(client: &reqwest::Client, base: &str, query: &str) -> reqwest::StatusCode {
    client
        .get(format!("{base}/api/v1/query"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[("query", query), ("time", "0")])
        .send()
        .await
        .expect("query request sent")
        .status()
}

/// The single `query.text` attribute of the single `kind=query` record
/// `TENANT`'s audit shard holds. Both counts are exact: a second record, or a
/// record without the attribute, is a failure rather than a silent `None`.
async fn only_audit_query_text(store: &dyn ObjectStoreBackend) -> String {
    let records = query_audit_records(store, &TenantId::new(TENANT)).await;
    assert_eq!(records.len(), 1, "exactly one query-audit record");
    attr(&records[0], "query.text")
        .expect("the record carries a string query.text")
        .to_string()
}

/// `--audit-text redacted`: the `query.text` stored for a SQL statement is the
/// structure-preserving keyed tokenization, pinned exactly. Table name, column
/// names, the function name, the operator, and `ORDER BY` stay readable; both
/// string literals become tokens; neither literal appears anywhere in the
/// record.
#[cfg(feature = "sql")]
#[tokio::test]
async fn redacted_mode_tokenizes_sql_string_literals_and_keeps_structure() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server_text(store.clone(), redacted_text_policy()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let sql = "SELECT ts, value FROM samples WHERE label(labels, '__name__') = 'm' ORDER BY ts";
    let (status, value) = run_sql(&client, &base, TOKEN, sql, 0, NOW_S).await;
    assert_eq!(status, 200, "the sql query should succeed: {value}");

    let text = only_audit_query_text(store.as_ref()).await;
    assert_eq!(
        text,
        "SELECT ts, value FROM samples WHERE label(labels, 'tok_0d2d088dbe1acaea') \
         = 'tok_784cf4b979581a8d' ORDER BY ts",
        "the stored text must be the tokenized statement"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// `POST /api/v1/esql` under `--audit-text redacted` writes exactly one
/// `kind=query` record with `query.language=esql`, and its `query.text` is the
/// lexer-based tokenization, pinned exactly: the commands, the field name, the
/// operator and the `LIMIT` count stay readable, the string literal becomes a
/// token, and the literal appears nowhere in the record.
#[cfg(feature = "esql")]
#[tokio::test]
async fn esql_query_writes_one_redacted_query_audit_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let running = start_server_text(store.clone(), redacted_text_policy()).await;
    let base = format!("http://{}", running.http_addr);

    let secret = "checkout-secret";
    let statement = format!("FROM logs | WHERE service.name == \"{secret}\" | LIMIT 10");
    let response = reqwest::Client::new()
        .post(format!("{base}/api/v1/esql"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(serde_json::json!({ "query": statement }).to_string())
        .send()
        .await
        .expect("esql request sent");
    assert_eq!(response.status(), 200, "the esql query should succeed");

    let tenant = TenantId::new(TENANT);
    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert_eq!(records.len(), 1, "exactly one query-audit record");
    let row = &records[0];
    assert_eq!(attr(row, "query.language"), Some("esql"));
    assert_eq!(attr(row, "query.status"), Some("ok"));
    assert_eq!(
        attr(row, "query.text"),
        Some("FROM logs | WHERE service.name == \"tok_bd520f187c7f6f86\" | LIMIT 10"),
    );
    assert!(
        !format!("{row:?}").contains(secret),
        "the literal must appear nowhere in the record"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// `--audit-text redacted`: the `query.text` stored for a PromQL expression
/// tokenizes the label-matcher value and leaves the metric name, the matcher's
/// label name, and the operator readable.
#[tokio::test]
async fn redacted_mode_tokenizes_promql_matcher_values() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server_text(store.clone(), redacted_text_policy()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let status = run_promql(&client, &base, "m{job=\"checkout\"}").await;
    assert_eq!(status, 200, "the promql query should succeed");

    let text = only_audit_query_text(store.as_ref()).await;
    assert_eq!(
        text, "m{job=\"tok_f43bf8c54925b9cc\"}",
        "the stored text must be the tokenized expression"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// `--audit-text plaintext`: the opt-in posture stores the expression the
/// caller sent, byte for byte, with no token anywhere in it.
#[tokio::test]
async fn plaintext_mode_writes_verbatim() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server_text(store.clone(), plaintext_text_policy()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let query = "m{job=\"checkout\"}";
    let status = run_promql(&client, &base, query).await;
    assert_eq!(status, 200, "the promql query should succeed");

    let text = only_audit_query_text(store.as_ref()).await;
    assert_eq!(text, query, "the stored text must be verbatim");
    assert!(
        !text.contains("tok_"),
        "the plaintext posture must introduce no token: {text}"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// A `Mode::All` server for `TENANT` with both listeners bound, each on its
/// own resolver over its own token. Every query surface is mounted twice, once
/// per listener, and each mount installs the audit sink separately.
async fn start_server_with_mtls(store: Arc<dyn ObjectStoreBackend>) -> ravel_server::Running {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    let mut mtls_tokens = HashMap::new();
    mtls_tokens.insert(MTLS_TOKEN.to_string(), TenantId::new(TENANT));
    let mut config = server_config(
        tokens,
        Mode::All,
        required(),
        vec![TenantId::new(TENANT).hash()],
        Default::default(),
    );
    config.mtls_listener = Some(ravel_server::MtlsListenerConfig {
        addr: "127.0.0.1:0".parse().expect("valid loopback addr"),
        resolver: ravel_server::tenant::build_resolver(mtls_tokens, false),
    });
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

/// Sends `request`, asserts it succeeded, and asserts `TENANT`'s audit trail
/// grew by exactly one record. `written` carries the running total, so a
/// surface that writes none and a surface that writes two both fail here, and
/// `surface` names which one so a failure points at its install site.
async fn one_request_writes_one_record(
    store: &dyn ObjectStoreBackend,
    surface: &str,
    written: &mut usize,
    request: reqwest::RequestBuilder,
) {
    let response = request.send().await.expect("request sent");
    let status = response.status();
    let body = response.text().await.expect("response body readable");
    assert_eq!(status, 200, "{surface} should succeed: {body}");
    *written += 1;
    let records = query_audit_records(store, &TenantId::new(TENANT)).await;
    assert_eq!(
        records.len(),
        *written,
        "{surface} must write exactly one query-audit record"
    );
}

/// The window every metadata surface below resolves over, as the query-string
/// pairs those endpoints take (Unix seconds).
fn window_params() -> Vec<(&'static str, String)> {
    vec![
        ("match[]", "m".to_string()),
        ("start", "0".to_string()),
        ("end", NOW_S.to_string()),
    ]
}

/// Every audit-sink install site in `start` routes to the pipeline, exercised
/// through what a deployment can actually reach.
///
/// `start` installs the sink at nine places: the primary `AppState` (PromQL,
/// labels, label_values, series), `SqlState` (`/api/v1/sql`, its mTLS clone,
/// and Flight SQL), the primary and mTLS `AnalyticsState`, the primary and
/// mTLS `ExemplarsState`, the primary and mTLS `QueryService`, and the mTLS
/// `AppState`. Each is a separate line of wiring, so each can independently
/// regress to the `NoopQueryAuditSink` the state builders install by default,
/// which drops the event and returns success: a surface wired that way serves
/// queries with no trail and no error. One request per surface per listener,
/// each asserted to add exactly one record, is what makes that regression
/// visible at any one of the nine. Flight SQL is reached over gRPC, not by
/// these requests: [`flight_sql_install_site_is_the_redacted_pipeline`]
/// covers it under `--features flight-sql`.
#[tokio::test]
async fn every_sink_install_site_is_the_pipeline() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server_with_mtls(store.clone()).await;
    let public_base = format!("http://{}", running.http_addr);
    let mtls_base = format!(
        "http://{}",
        running
            .mtls_addr
            .expect("the mTLS listener was configured, so it is bound")
    );
    let client = reqwest::Client::new();
    let mut written = 0usize;

    for (listener, base, token) in [
        ("public", &public_base, TOKEN),
        ("mtls", &mtls_base, MTLS_TOKEN),
    ] {
        let auth = format!("Bearer {token}");

        #[cfg(feature = "sql")]
        one_request_writes_one_record(
            store.as_ref(),
            &format!("{listener} sql"),
            &mut written,
            client
                .post(format!("{base}/api/v1/sql"))
                .header("authorization", auth.as_str())
                .header("content-type", "application/json")
                .body(
                    serde_json::json!({
                        "query": "SELECT ts, value FROM samples ORDER BY ts",
                        "start": 0.0,
                        "end": NOW_S as f64,
                    })
                    .to_string(),
                ),
        )
        .await;

        one_request_writes_one_record(
            store.as_ref(),
            &format!("{listener} promql instant"),
            &mut written,
            client
                .get(format!("{base}/api/v1/query"))
                .header("authorization", auth.as_str())
                .query(&[("query", "m"), ("time", "0")]),
        )
        .await;

        one_request_writes_one_record(
            store.as_ref(),
            &format!("{listener} labels"),
            &mut written,
            client
                .get(format!("{base}/api/v1/labels"))
                .header("authorization", auth.as_str())
                .query(&window_params()),
        )
        .await;

        one_request_writes_one_record(
            store.as_ref(),
            &format!("{listener} label_values"),
            &mut written,
            client
                .get(format!("{base}/api/v1/label/__name__/values"))
                .header("authorization", auth.as_str())
                .query(&window_params()),
        )
        .await;

        one_request_writes_one_record(
            store.as_ref(),
            &format!("{listener} series"),
            &mut written,
            client
                .get(format!("{base}/api/v1/series"))
                .header("authorization", auth.as_str())
                .query(&window_params()),
        )
        .await;

        one_request_writes_one_record(
            store.as_ref(),
            &format!("{listener} analytics"),
            &mut written,
            client
                .post(format!("{base}/api/v1/analytics"))
                .header("authorization", auth.as_str())
                .header("content-type", "application/json")
                .body(
                    serde_json::json!({
                        "query": "m",
                        "start": 0.0,
                        "end": NOW_S as f64,
                        "step": 60.0,
                        "op": {"type": "summary", "percentiles": [0.5]},
                    })
                    .to_string(),
                ),
        )
        .await;

        one_request_writes_one_record(
            store.as_ref(),
            &format!("{listener} exemplars"),
            &mut written,
            client
                .get(format!("{base}/api/v1/query_exemplars"))
                .header("authorization", auth.as_str())
                .query(&[
                    ("query", "m".to_string()),
                    ("start", "0".to_string()),
                    ("end", NOW_S.to_string()),
                ]),
        )
        .await;
    }

    // The two `QueryService` instances are install sites of their own: the
    // in-process transport (issue #1381) takes them off `Running` rather than
    // through a route, so no request above reaches their sink.
    let tenant_hash = TenantId::new(TENANT).hash();
    let instant = ravel_query::http::service::InstantRequest {
        query: "m".to_string(),
        time_ms: 0,
        min_tokens: Vec::new(),
        deadline: std::time::Duration::from_secs(30),
        allow_partial: false,
        now_ns: NOW_NS,
        budgets: None,
    };
    for (name, service) in [
        ("public", &running.query_service),
        ("mtls", &running.mtls_query_service),
    ] {
        let service = service
            .as_ref()
            .unwrap_or_else(|| panic!("a query-serving mode builds the {name} query service"));
        service
            .promql_instant(tenant_hash, &instant)
            .await
            .unwrap_or_else(|err| panic!("the {name} service should serve the query: {err:?}"));
        written += 1;
        let records = query_audit_records(store.as_ref(), &TenantId::new(TENANT)).await;
        assert_eq!(
            records.len(),
            written,
            "the {name} query service must write exactly one query-audit record"
        );
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// The Flight SQL install site of `SqlState`'s sink, which no HTTP request in
/// [`every_sink_install_site_is_the_pipeline`] reaches: one statement over a
/// real gRPC channel, `GetFlightInfo` then `DoGet`, and no HTTP query at all,
/// so the record this test counts can only have come from Flight. Run under
/// `--audit-text redacted`, the record's `query.text` must be the pinned
/// tokenization of the statement (the same tokens the HTTP SQL redaction test
/// pins), so a Flight sink wired to the bare pipeline, past the redacting
/// wrapper, stores the literals verbatim and fails here.
///
/// FLIP: install `NoopQueryAuditSink` on the Flight service and the count
/// reads 0; hand every surface the unwrapped pipeline and `query.text` reads
/// the statement verbatim.
#[cfg(feature = "flight-sql")]
#[tokio::test]
async fn flight_sql_install_site_is_the_redacted_pipeline() {
    use futures::TryStreamExt;

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;
    let running = start_server_text(store.clone(), redacted_text_policy()).await;
    let grpc = running
        .grpc_addr
        .expect("a query-serving mode binds gRPC when flight-sql is on");
    let tenant = TenantId::new(TENANT);
    assert!(
        query_audit_records(store.as_ref(), &tenant)
            .await
            .is_empty(),
        "no query has run yet"
    );

    let channel = tonic::transport::Channel::from_shared(format!("http://{grpc}"))
        .expect("valid endpoint uri")
        .connect()
        .await
        .expect("Flight client connects");
    let mut client = arrow_flight::sql::client::FlightSqlServiceClient::new(channel);
    client.set_header("authorization", format!("Bearer {TOKEN}"));
    client.set_header("x-ravel-start", "0");
    client.set_header("x-ravel-end", NOW_S.to_string());

    let sql = "SELECT ts, value FROM samples WHERE label(labels, '__name__') = 'm' ORDER BY ts";
    let info = client
        .execute(sql.to_string(), None)
        .await
        .expect("GetFlightInfo");
    let ticket = info
        .endpoint
        .first()
        .expect("one endpoint")
        .ticket
        .clone()
        .expect("endpoint carries a ticket");
    let batches = client
        .do_get(ticket)
        .await
        .expect("DoGet")
        .try_collect::<Vec<_>>()
        .await
        .expect("decode batches");
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 2, "both published samples come back over Flight");

    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert_eq!(
        records.len(),
        1,
        "one Flight SQL statement must write exactly one query-audit record"
    );
    assert_eq!(attr(&records[0], "query.language"), Some("sql"));
    let text = attr(&records[0], "query.text").expect("the record carries a query.text");
    assert_ne!(
        text, sql,
        "the stored text must not be the statement verbatim"
    );
    assert_eq!(
        text,
        "SELECT ts, value FROM samples WHERE label(labels, 'tok_0d2d088dbe1acaea') \
         = 'tok_784cf4b979581a8d' ORDER BY ts",
        "the stored text must be the tokenized statement"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// A store whose audit data-object writes never answer, wrapping a
/// [`MemoryStore`] that serves everything else. `FaultStore`'s
/// [`ScriptedFault::Timeout`] returns a timeout *error*, which the flush path
/// handles and reports; the shutdown bound is only exercised by a call that
/// never resolves at all, which is what an unreachable object store looks like
/// to a caller with no deadline of its own.
struct StalledAuditWrites {
    inner: MemoryStore,
    /// Notified as each stalled PUT is entered, so the test can wait for the
    /// drain to have work in flight instead of sleeping for it.
    entered: Arc<tokio::sync::Notify>,
    /// How many PUTs this store has swallowed, so the test pins the count
    /// rather than asserting it stalled at least once.
    stalled: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl ObjectStoreBackend for StalledAuditWrites {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
        if key.contains("/u/l0/") {
            self.stalled
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
        self.inner.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
        self.inner.get(key, range).await
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        // This double never overrides `put_multipart`, so it inherits the
        // trait's refusing default even though `inner` supports it.
        ravel_object_store::Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

/// Shutdown drains the pipeline, and the drain is bounded: an object store
/// whose audit write never answers must not hold the process open once every
/// listener has stopped. The outer timeout is the assertion: without the bound
/// in `Running::shutdown`, the drain awaits the stalled PUT forever and this
/// test never returns.
#[tokio::test]
async fn shutdown_drain_is_bounded_when_the_store_never_answers() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let stalled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(StalledAuditWrites {
        inner: MemoryStore::new(),
        entered: Arc::clone(&entered),
        stalled: Arc::clone(&stalled),
    });
    publish_segment(store.as_ref(), "m", &[(100, 1.0), (200, 2.5)]).await;

    let running = start_server(store.clone(), Mode::All, required()).await;
    let service = running
        .query_service
        .clone()
        .expect("Mode::All builds the query service");

    // Through the in-process service rather than an HTTP route: in the
    // `Required` mode the query awaits its audit flush, which never completes
    // here, and an in-flight HTTP connection would hold the listener join in
    // `shutdown` before the drain is ever reached.
    let tenant_hash = TenantId::new(TENANT).hash();
    let query = tokio::spawn(async move {
        let instant = ravel_query::http::service::InstantRequest {
            query: "m".to_string(),
            time_ms: 0,
            min_tokens: Vec::new(),
            deadline: std::time::Duration::from_secs(30),
            allow_partial: false,
            now_ns: NOW_NS,
            budgets: None,
        };
        service.promql_instant(tenant_hash, &instant).await
    });

    tokio::time::timeout(std::time::Duration::from_secs(30), entered.notified())
        .await
        .expect("the audit flush should reach its data-object PUT");

    tokio::time::timeout(std::time::Duration::from_secs(60), running.shutdown())
        .await
        .expect("shutdown must return on the drain bound, not wait for the store")
        .expect("a drain that hits its bound is a warning, not a shutdown error");

    assert_eq!(
        stalled.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "exactly one audit data-object PUT was attempted and swallowed"
    );
    let records = query_audit_records(store.as_ref(), &TenantId::new(TENANT)).await;
    assert_eq!(
        records.len(),
        0,
        "the stalled write means the record never became durable; the bound is what \
         gives up on it"
    );
    query.abort();
}
