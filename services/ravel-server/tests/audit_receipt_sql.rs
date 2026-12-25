//! The investigation receipt on a SQL statement's audit record (ADR-5060
//! decision 8), end to end: a real [`ravel_server::start`] server over a
//! `MemoryStore`, its real audit pipeline, and the record read back either
//! through the tenant's own `audit` table or from the stored object.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes,
};
use ravel_maintain::receipt::{ErasureSet, object_set_digest};
use ravel_maintain::{QUERY_AUDIT_SHARD, ReceiptKeys};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_query::erasure::ErasurePredicate;
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::config::{AuditModeArg, AuditTextArg, resolve_audit_policy};
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantHash, TenantId, TimeRange};
use uuid::Uuid;

const TOKEN: &str = "acme-token";
const TENANT: &str = "acme";
/// `RAVEL_AUDIT_TOKEN_KEY` for [`TOKEN_KEY`].
const TOKEN_KEY_HEX: &str = "0101010101010101010101010101010101010101010101010101010101010101";
const TOKEN_KEY: [u8; 32] = [1; 32];
const NS_PER_HOUR: i64 = 3_600_000_000_000;
const NOW_NS: i64 = 4 * NS_PER_HOUR;
const NOW_S: i64 = NOW_NS / 1_000_000_000;

fn tenant() -> TenantHash {
    TenantId::new(TENANT).hash()
}

/// Publishes one segment holding `samples` of the metric `m`, as writer
/// sequence `seq`, and returns its data-object key.
async fn publish_segment(
    store: &dyn ObjectStoreBackend,
    seq: u64,
    samples: &[(i64, f64)],
) -> String {
    let tenant_id = TenantId::new(TENANT);
    let labels = LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: "m".to_string(),
    }])
    .expect("labels");
    let series = vec![SeriesInput {
        series_id: SeriesId::compute(&tenant_id, "m", &labels).expect("series id"),
        labels,
        samples: samples
            .iter()
            .map(|(ts_ns, value)| Sample {
                ts_ns: *ts_ns,
                value: *value,
            })
            .collect(),
    }];
    // The writer id falls as the sequence rises, so the order segments are
    // published in is not the order of their keys.
    let writer_id = Uuid::from_u128(u128::from(9_000 - seq));
    let written = SegmentWriter::write(
        series,
        SegmentIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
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
    data_key
}

/// Publishes one log object holding one record per entry of `lines`, as writer
/// sequence `seq`, and returns its data-object key.
async fn publish_logs(store: &dyn ObjectStoreBackend, seq: u64, lines: &[(i64, &str)]) -> String {
    let resource = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    let writer_id = Uuid::from_u128(u128::from(19_000 - seq));
    let mut writer = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq: seq,
        },
    );
    for &(ts_ns, body) in lines {
        writer
            .push(LogRecord {
                stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                ts_ns,
                observed_ts_ns: ts_ns,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: body.into(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .expect("push log record");
    }
    let bytes = writer.finish().expect("finish rlog object");
    let min_ts = lines.iter().map(|&(ts, _)| ts).min().expect("a line");
    let max_ts = lines.iter().map(|&(ts, _)| ts).max().expect("a line");
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: lines.len() as u64,
        series_count: 1,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        min_ingest_ts_ns: min_ts,
        max_ingest_ts_ns: max_ts,
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("log commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put log data");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish logs");
    data_key
}

fn server_config(
    audit_text: ravel_maintain::AuditTextPolicy,
    max_s3_requests: ravel_query::RequestLimit,
) -> ServerConfig {
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Some(ravel_maintain::AuditPipelineConfig {
            audit_mode: ravel_maintain::AuditMode::Required,
            ..Default::default()
        }),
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
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: ravel_server::tenant::build_resolver(
            HashMap::from([(TOKEN.to_string(), TenantId::new(TENANT))]),
            false,
        ),
        mtls_listener: None,
        fold_tenants: vec![tenant()],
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
        max_s3_requests,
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

/// The policy `main` resolves for `text` with `raw_key` in the environment.
fn policy(text: AuditTextArg, raw_key: Option<&str>) -> ravel_maintain::AuditTextPolicy {
    resolve_audit_policy(Mode::All, AuditModeArg::Required, text, raw_key, None).expect("policy")
}

/// The default posture with an audit token key.
fn redacted() -> ravel_maintain::AuditTextPolicy {
    policy(AuditTextArg::Redacted, Some(TOKEN_KEY_HEX))
}

struct Server {
    running: ravel_server::Running,
    base: String,
    client: reqwest::Client,
}

impl Server {
    async fn start(
        store: &Arc<dyn ObjectStoreBackend>,
        audit_text: ravel_maintain::AuditTextPolicy,
    ) -> Self {
        let limit = ravel_query::EngineConfig::default().max_s3_requests;
        Self::start_with(store, audit_text, limit).await
    }

    async fn start_with(
        store: &Arc<dyn ObjectStoreBackend>,
        audit_text: ravel_maintain::AuditTextPolicy,
        max_s3_requests: ravel_query::RequestLimit,
    ) -> Self {
        let running = ravel_server::start(
            server_config(audit_text, max_s3_requests),
            store.clone(),
            store.clone(),
            Arc::new(ravel_object_store::StoreMetrics::default()),
            None,
        )
        .await
        .expect("server starts");
        Server {
            base: format!("http://{}", running.http_addr),
            running,
            client: reqwest::Client::new(),
        }
    }

    async fn sql(&self, sql: &str, start_s: i64, end_s: i64) -> (u16, serde_json::Value) {
        let response = self
            .client
            .post(format!("{}/api/v1/sql", self.base))
            .header("authorization", format!("Bearer {TOKEN}"))
            .json(&serde_json::json!({
                "query": sql,
                "start": start_s as f64,
                "end": end_s as f64,
            }))
            .send()
            .await
            .expect("sql request sent");
        let status = response.status().as_u16();
        (status, response.json().await.expect("a JSON response"))
    }

    /// `attribute` of the one query record the tenant has so far, read by a
    /// statement over its own `audit` table. That statement is audited too,
    /// so a caller asks for everything in one call.
    async fn audit_table(&self, attributes: &[&str]) -> Vec<Option<String>> {
        let columns: Vec<String> = attributes
            .iter()
            .map(|name| format!("attrs['{name}']"))
            .collect();
        // `start` takes no clock, so an audit record is stamped with real time.
        let now_s = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("after the epoch")
            .as_secs() as i64;
        let (status, value) = self
            .sql(
                &format!(
                    "SELECT {} FROM audit WHERE attrs['kind'] = 'query'",
                    columns.join(", ")
                ),
                now_s - 3_600,
                now_s + 3_600,
            )
            .await;
        assert_eq!(status, 200, "{value}");
        let rows = value["data"]["rows"].as_array().expect("rows");
        assert_eq!(rows.len(), 1, "one statement ran before this one: {value}");
        rows[0]
            .as_array()
            .expect("cells")
            .iter()
            .map(|cell| cell.as_str().map(str::to_string))
            .collect()
    }

    async fn stop(self) {
        self.running.shutdown().await.expect("graceful shutdown");
    }
}

type Attrs = BTreeMap<String, String>;

/// Every stored query record's attributes, decoded from the audit objects
/// themselves.
async fn stored_records(store: &dyn ObjectStoreBackend) -> Vec<Attrs> {
    let prefix = keys::commit_shard_prefix(&tenant(), Signal::Audit, QUERY_AUDIT_SHARD)
        .expect("audit commit prefix");
    let mut records = Vec::new();
    for meta in list_all(store, &prefix).await.expect("list audit commits") {
        let got = store.get(&meta.key, GetRange::Full).await.expect("commit");
        let commit = record::decode(&got.data).expect("decode commit");
        let data_key = keys::reconstruct_data_key(&commit).expect("data key");
        let object = store.get(&data_key, GetRange::Full).await.expect("data");
        let reader =
            RlogReader::new(object.data.as_ref(), &RlogConfig::default()).expect("rlog reader");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        records.extend(rows.into_iter().map(|row| {
            row.attrs
                .into_iter()
                .map(|(key, value)| match value {
                    AttrValue::Str(text) => (key, text),
                    other => panic!("{key} is not a string: {other:?}"),
                })
                .collect()
        }));
    }
    records
}

/// The one query record in `store`.
async fn stored_record(store: &dyn ObjectStoreBackend) -> Attrs {
    let mut records = stored_records(store).await;
    assert_eq!(records.len(), 1, "{records:?}");
    records.remove(0)
}

fn unknown(record: &Attrs) -> Vec<&str> {
    record
        .get("query.receipt.unknown")
        .map(|names| names.split(',').collect())
        .unwrap_or_default()
}

/// `sql` run by an executor of the test's own over `store`: what the
/// statement's resolve returns, reported by the executor and not by a receipt.
async fn executor_outcome(store: &Arc<dyn ObjectStoreBackend>, sql: &str) -> ravel_sql::SqlOutcome {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(store), CatalogConfig::default()).expect("catalog"));
    ravel_sql::SqlExecutor::new(
        catalog,
        ravel_query::SegmentFetcher::new(Arc::clone(store)),
        ravel_query::LogSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SqlConfig::default(),
        1 << 30,
    )
    .execute(
        tenant(),
        &ravel_sql::SqlRequest {
            sql: sql.to_string(),
            window: TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            },
            min_tokens: Vec::new(),
            now_ns: NOW_NS,
            deadline: std::time::Duration::from_secs(30),
            row_window: false,
            max_rows: None,
            budgets: None,
        },
    )
    .await
    .expect("the statement runs")
}

/// The digest and the count a record carries are those of the segment set the
/// executor ran over, read back through the tenant's own `audit` table.
#[tokio::test]
async fn an_audited_sql_statement_records_the_executors_object_set_digest() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let mut published = Vec::new();
    for seq in [2u64, 3, 1] {
        let ts = 100 * seq as i64;
        published.push(publish_segment(store.as_ref(), seq, &[(ts, 1.0), (ts + 1, 2.5)]).await);
    }
    let sql = "SELECT ts, value FROM samples";
    let outcome = executor_outcome(&store, sql).await;
    published.sort_unstable();
    assert_eq!(outcome.segment_set, published, "every published segment");

    let server = Server::start(&store, redacted()).await;
    let (status, value) = server.sql(sql, 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    assert_eq!(value["data"]["rows"].as_array().map(Vec::len), Some(6));

    let read = server
        .audit_table(&[
            "query.objects.digest",
            "query.objects.count",
            "query.objects.samples.digest",
            "query.objects.samples.count",
            "query.receipt.version",
            "query.receipt.unknown",
            "query.window.basis",
            "query.coverage",
            "query.erasure.count",
            "query.outcome",
            "query.status",
            "query.result.state",
            "query.result.rows",
            "query.result.digest",
            "query.result.digest.rows",
            "query.result.key_id",
            "query.result.unstable",
        ])
        .await;
    let digest = hex::encode(object_set_digest(
        outcome.segment_set.iter().map(String::as_str),
    ));
    let count = outcome.segment_set.len().to_string();
    let keys = ReceiptKeys::derive(&TOKEN_KEY);
    let result = ravel_sql::result_digest::digest_output(
        keys.for_tenant(&tenant()).result,
        &outcome.output,
        None,
    )
    .await
    .expect("the result digests");
    let want = [
        Some(digest.as_str()),
        Some(count.as_str()),
        Some(digest.as_str()),
        Some(count.as_str()),
        Some("1"),
        // The HEAD version is the one figure no surface supplies.
        Some("objects.samples.head"),
        Some("request"),
        Some("complete"),
        Some("0"),
        Some("ok"),
        Some("ok"),
        Some("complete"),
        Some("6"),
        Some(&format!("v1:{}", hex::encode(result.digest))),
        Some("6"),
        Some(keys.key_id()),
        None,
    ];
    let read: Vec<Option<&str>> = read.iter().map(Option::as_deref).collect();
    assert_eq!(read, want);
    server.stop().await;
}

/// The record names the objects the statement read, not the ones a resolve
/// after it would find: a segment committed while the statement is fetching is
/// in neither the answer nor the digest.
#[tokio::test]
async fn an_object_committed_during_the_statement_is_not_in_its_digest() {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let first = publish_segment(backend.as_ref(), 1, &[(100, 1.0)]).await;
    let gate = store.hold(Op::Get, Some("/m/l0/".to_string()), Occurrence::Nth(1));
    let server = Server::start(&backend, redacted()).await;

    let sql = "SELECT ts, value FROM samples";
    let (statement, second) = tokio::join!(server.sql(sql, 0, NOW_S), async {
        gate.wait_until_held(1).await;
        let second = publish_segment(backend.as_ref(), 2, &[(200, 2.0)]).await;
        for id in gate.held() {
            gate.release(id);
        }
        second
    });
    assert_eq!(statement.0, 200, "{}", statement.1);
    assert_eq!(
        statement.1["data"]["rows"].as_array().map(Vec::len),
        Some(1),
        "the statement read its own snapshot"
    );

    let digest = |keys: &[&str]| hex::encode(object_set_digest(keys.iter().copied()));
    let record = stored_record(backend.as_ref()).await;
    assert_eq!(record["query.objects.count"], "1");
    assert_eq!(record["query.objects.digest"], digest(&[&first]));

    // A resolve now does find the second one, so the check above could fail.
    let later = executor_outcome(&backend, sql).await;
    let later: Vec<&str> = later.segment_set.iter().map(String::as_str).collect();
    assert_eq!(digest(&later), digest(&[&first, &second]));
    server.stop().await;
}

/// Submits one pending metrics erasure request on `user` = `value`.
async fn submit_erasure(store: &dyn ObjectStoreBackend, value: &str) {
    let request_id = Uuid::from_u128(77);
    let request = ravel_proto::commit::v1::ErasureRequest {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 1,
        predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
            key: "user".to_string(),
            value: value.to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    let key =
        keys::erasure_request_key(&tenant(), Signal::Metrics, request_id).expect("erasure key");
    store
        .put(
            &key,
            ravel_commit::erasure::encode_request(&request),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("erasure request written");
}

/// Neither a literal of the statement nor a value of a pending erasure
/// predicate reaches a decoded attribute through the receipt. Under
/// `redacted` no attribute holds either; under `plaintext` each is in
/// `query.text` when the statement holds it, which shows the search finds what
/// is there, and nowhere else. The fingerprint and the erasure digest are the
/// same under both, and the fingerprint is the same for another literal.
#[tokio::test]
async fn no_literal_and_no_erased_value_reaches_the_record_through_the_receipt() {
    const LITERAL: &str = "sekrit-literal-7f3a";
    const ERASED: &str = "erased.person@example.com";
    let mut fingerprints = Vec::new();
    for (text, literal, holds_literal, holds_erased) in [
        (AuditTextArg::Redacted, LITERAL, &[][..], &[][..]),
        (AuditTextArg::Plaintext, LITERAL, &["query.text"], &[]),
        (AuditTextArg::Redacted, ERASED, &[], &[]),
        (
            AuditTextArg::Plaintext,
            ERASED,
            &["query.text"],
            &["query.text"],
        ),
    ] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
        submit_erasure(store.as_ref(), ERASED).await;
        let server = Server::start(&store, policy(text, Some(TOKEN_KEY_HEX))).await;
        let sql = format!("SELECT value FROM samples WHERE label(labels, 'job') = '{literal}'");
        let (status, value) = server.sql(&sql, 0, NOW_S).await;
        assert_eq!(status, 200, "{value}");
        server.stop().await;

        let record = stored_record(store.as_ref()).await;
        let holding = |needle: &str| -> Vec<&str> {
            record
                .iter()
                .filter(|(key, value)| key.contains(needle) || value.contains(needle))
                .map(|(key, _)| key.as_str())
                .collect()
        };
        assert_eq!(holding(literal), holds_literal, "{text:?} {literal}");
        assert_eq!(holding(ERASED), holds_erased, "{text:?} {literal}");

        let predicate =
            ErasurePredicate::windowless(vec![("user".to_string(), ERASED.to_string())]);
        let keys = ReceiptKeys::derive(&TOKEN_KEY).for_tenant(&tenant());
        let erasure = ErasureSet::of(Some(&keys.erasure), vec![predicate.canonical_bytes()]);
        assert_eq!(record["query.erasure.count"], "1");
        assert_eq!(
            record["query.erasure.digest"],
            format!("v1:{}", hex::encode(erasure.digest.expect("keyed")))
        );
        fingerprints.push(record["query.fingerprint"].clone());
    }
    let first = fingerprints[0].clone();
    assert_eq!(fingerprints, vec![first; 4]);
}

/// A statement naming no table read no object and met no pending erasure, on
/// a tenant that has both; one naming `logs` read the log objects and no
/// other.
///
/// Flipped: a rule that drops only the per-table entries records the three
/// objects and the one predicate of the default `samples` lane.
#[tokio::test]
async fn a_statement_records_the_objects_of_the_tables_it_names_and_no_others() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    for seq in 1..=3u64 {
        publish_segment(store.as_ref(), seq, &[(100 * seq as i64, 1.0)]).await;
    }
    let logs = [
        publish_logs(store.as_ref(), 1, &[(100, "one"), (101, "two")]).await,
        publish_logs(store.as_ref(), 2, &[(200, "three")]).await,
    ];
    submit_erasure(store.as_ref(), "u1").await;
    let digest = |keys: &[String]| hex::encode(object_set_digest(keys.iter().map(String::as_str)));
    let receipt_keys = ReceiptKeys::derive(&TOKEN_KEY).for_tenant(&tenant());
    let no_erasure = format!(
        "v1:{}",
        hex::encode(
            ErasureSet::of(Some(&receipt_keys.erasure), Vec::new())
                .digest
                .expect("keyed")
        )
    );

    let server = Server::start(&store, redacted()).await;
    for (sql, rows, objects, tables) in [
        ("SELECT 1", 1, &[][..], &[][..]),
        ("SELECT column1 FROM (VALUES (1), (2)) t", 2, &[], &[]),
        ("SELECT body FROM logs", 3, &logs, &["logs"]),
    ] {
        let before = stored_records(store.as_ref()).await;
        let (status, value) = server.sql(sql, 0, NOW_S).await;
        assert_eq!(status, 200, "{sql}: {value}");
        assert_eq!(value["data"]["rows"].as_array().map(Vec::len), Some(rows));
        let mut new = stored_records(store.as_ref()).await;
        new.retain(|record| !before.contains(record));
        assert_eq!(new.len(), 1, "{sql}: {new:?}");
        let record = &new[0];

        assert_eq!(
            record["query.objects.count"],
            objects.len().to_string(),
            "{sql}"
        );
        assert_eq!(record["query.objects.digest"], digest(objects), "{sql}");
        assert_eq!(record["query.erasure.count"], "0", "{sql}");
        assert_eq!(record["query.erasure.digest"], no_erasure, "{sql}");
        let named: Vec<&str> = record
            .keys()
            .filter_map(|key| key.strip_prefix("query.objects.")?.strip_suffix(".count"))
            .collect();
        assert_eq!(named, tables, "{sql}");
        for table in tables {
            assert_eq!(
                record[&format!("query.objects.{table}.digest")],
                digest(objects),
                "{sql}"
            );
        }
    }
    // The tenant's metrics lane is not empty, so the zeros above are the rule.
    let (status, _) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 200);
    server.stop().await;
    let metrics: Vec<_> = stored_records(store.as_ref())
        .await
        .into_iter()
        .filter(|record| record.contains_key("query.objects.samples.count"))
        .collect();
    assert_eq!(metrics.len(), 1);
    assert_eq!(metrics[0]["query.objects.count"], "3");
    assert_eq!(metrics[0]["query.erasure.count"], "1");
}

/// Each reason a statement can be given reaches the stored record, wherever in
/// the statement it comes from, and a statement with none has no attribute.
#[tokio::test]
async fn the_reasons_a_result_may_differ_are_on_the_stored_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0), (101, 2.0)]).await;
    let server = Server::start(&store, redacted()).await;
    for (sql, want) in [
        ("SELECT count(*) FROM samples", None),
        (
            "SELECT ts FROM samples GROUP BY ts HAVING sum(value) > 0",
            Some("float_aggregate"),
        ),
        (
            "SELECT CAST(sum(value) AS BIGINT) FROM samples",
            Some("float_aggregate"),
        ),
        (
            "SELECT row_number() OVER (ORDER BY ts) FROM samples",
            Some("order_dependent_window"),
        ),
        // Marked though it cuts nothing.
        ("SELECT ts FROM samples LIMIT 100", Some("unordered_limit")),
    ] {
        let before = stored_records(store.as_ref()).await;
        let (status, value) = server.sql(sql, 0, NOW_S).await;
        assert_eq!(status, 200, "{sql}: {value}");
        let mut new = stored_records(store.as_ref()).await;
        new.retain(|record| !before.contains(record));
        assert_eq!(new.len(), 1, "{sql}: {new:?}");
        assert_eq!(
            new[0].get("query.result.unstable").map(String::as_str),
            want,
            "{sql}"
        );
    }
    server.stop().await;
}

/// What the guide says the keys do not stop: a statement returning a guessed
/// value under the recorded column's name and type has the digest of the
/// statement that read it from the data. Another guess does not.
#[tokio::test]
async fn a_tenant_can_confirm_a_guessed_result_against_its_own_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 7.5)]).await;
    let server = Server::start(&store, redacted()).await;
    for sql in [
        "SELECT value FROM samples",
        "SELECT CAST(7.5 AS DOUBLE) AS value",
        "SELECT CAST(7.6 AS DOUBLE) AS value",
    ] {
        let (status, value) = server.sql(sql, 0, NOW_S).await;
        assert_eq!(status, 200, "{sql}: {value}");
    }
    server.stop().await;
    let mut digests: BTreeMap<String, usize> = BTreeMap::new();
    for record in stored_records(store.as_ref()).await {
        *digests
            .entry(record["query.result.digest"].clone())
            .or_default() += 1;
    }
    let mut counts: Vec<usize> = digests.into_values().collect();
    counts.sort_unstable();
    assert_eq!(
        counts,
        [1, 2],
        "the right guess matches and the wrong one does not"
    );
}

/// One row past the digest's cap, the stored record says that the digest stops
/// at a million rows and that the caller got one more.
#[tokio::test]
async fn a_result_past_the_digest_cap_is_recorded_as_a_truncated_digest() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let server = Server::start(&store, redacted()).await;
    let digits = "(VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9))";
    let sql = format!(
        "SELECT a.column1 AS n FROM {digits} a CROSS JOIN {digits} b CROSS JOIN {digits} c \
         CROSS JOIN {digits} d CROSS JOIN {digits} e CROSS JOIN {digits} f \
         UNION ALL SELECT 0 AS n"
    );
    let response = server
        .client
        .post(format!("{}/api/v1/sql", server.base))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("accept", "application/vnd.apache.arrow.stream")
        .json(&serde_json::json!({"query": sql, "start": 0, "end": NOW_S}))
        .send()
        .await
        .expect("sql request sent");
    let status = response.status();
    let body = response.bytes().await.expect("the body arrives");
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.result.state"], "truncated_digest");
    assert_eq!(record["query.result.digest.rows"], "1000000");
    assert_eq!(record["query.result.rows"], "1000001");
    assert_eq!(record["query.result.unstable"], "unordered_limit");
}

/// A required-mode flush that fails still refuses the answer, with the same
/// message, when the record it was flushing carries a receipt.
#[tokio::test]
async fn a_failed_flush_still_answers_503_with_a_receipt_on_the_record() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("audit store down".to_string()),
        )
        .with_key_contains("/u/"),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    publish_segment(backend.as_ref(), 1, &[(100, 1.0)]).await;
    let server = Server::start(&backend, redacted()).await;
    let (status, value) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 503, "{value}");
    assert!(
        value
            .to_string()
            .contains("query audit is temporarily unavailable"),
        "{value}"
    );
    assert_eq!(store.fault_count(Op::Put, FaultKind::Permanent), 1);
    server.stop().await;
}

/// With `--audit-text plaintext` and no key, the process starts and records
/// what needs none. The three keyed digests are absent and named unknown, and
/// no unkeyed one stands in for them, the erasure digest of a statement that
/// names no table included.
#[tokio::test]
async fn a_process_with_no_key_records_no_key_and_no_digest() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0), (101, 2.0)]).await;
    submit_erasure(store.as_ref(), "u1").await;
    let server = Server::start(&store, policy(AuditTextArg::Plaintext, None)).await;
    let (status, value) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;

    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.result.state"], "no_key");
    assert_eq!(record["query.result.rows"], "2");
    assert_eq!(record["query.erasure.count"], "1");
    assert_eq!(record["query.objects.count"], "1");
    assert_eq!(
        unknown(&record),
        [
            "erasure.digest",
            "fingerprint",
            "objects.samples.head",
            "result.digest",
            "result.digest.rows",
            "result.key_id",
        ]
    );
    for name in unknown(&record) {
        assert!(!record.contains_key(&format!("query.{name}")), "{name}");
    }

    // A statement naming no table: both sets are empty, and only the object
    // set, whose digest takes no key, has one.
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let server = Server::start(&store, policy(AuditTextArg::Plaintext, None)).await;
    let (status, value) = server.sql("SELECT 1", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;
    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.objects.count"], "0");
    assert_eq!(
        record["query.objects.digest"],
        hex::encode(object_set_digest(std::iter::empty()))
    );
    assert_eq!(record["query.erasure.count"], "0");
    assert!(!record.contains_key("query.erasure.digest"), "{record:?}");
    assert!(unknown(&record).contains(&"erasure.digest"), "{record:?}");
}

/// A statement that failed is recorded with how it ended, what it spent as one
/// total, and the objects as unknown rather than as none.
#[tokio::test]
async fn a_failed_statement_records_its_outcome_and_no_objects() {
    let unbounded = ravel_query::RequestLimit::Unlimited;
    for (sql, limit, outcome, refusal) in [
        (
            "SELECT no_such_column FROM samples",
            unbounded,
            "error",
            None,
        ),
        (
            "SELECT value FROM samples",
            ravel_query::RequestLimit::Bounded(1),
            "refused",
            Some("budget_requests"),
        ),
    ] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
        let server = Server::start_with(&store, redacted(), limit).await;
        let (status, value) = server.sql(sql, 0, NOW_S).await;
        assert!(status >= 400, "{value}");
        server.stop().await;

        let record = stored_record(store.as_ref()).await;
        assert_eq!(record["query.status"], "error", "{sql}");
        assert_eq!(record["query.outcome"], outcome, "{sql}");
        assert_eq!(record.get("query.refusal").map(String::as_str), refusal);
        assert_eq!(record["query.result.state"], "none");
        assert_eq!(record["query.cost.basis"], "pooled");
        // Both end after the resolve and before any segment is fetched.
        assert_eq!(
            record["query.cost.total"], "get=4,list=2,head=0,wire_bytes=283",
            "{sql}"
        );
        assert_eq!(
            unknown(&record),
            [
                "budgets.exceeded",
                "budgets.report",
                "coverage",
                "erasure.count",
                "erasure.digest",
                "objects.count",
                "objects.digest",
                "objects.tables",
                "strategy",
                "strategy.count_index",
            ],
            "{sql}"
        );
    }
}

/// Every phase's cost is recorded, and they add up to what the response
/// reported; a statement naming no table reads none.
#[tokio::test]
async fn the_cost_by_phase_is_the_responses_and_no_table_is_named_for_none() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
    let server = Server::start(&store, redacted()).await;
    let (status, value) = server.sql("SELECT value FROM samples", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.cost.basis"], "phases");
    let figure = |phase: &str, name: &str| -> u64 {
        record[&format!("query.cost.{phase}")]
            .split(',')
            .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
            .expect("the figure is there")
            .parse()
            .expect("a number")
    };
    let phases = value["stats"]["ioShape"]["phases"]
        .as_array()
        .expect("phases");
    assert_eq!(phases.len(), 6);
    for phase in phases {
        let name = phase["phase"].as_str().expect("name");
        for (ours, theirs) in [
            ("get", "getRequests"),
            ("list", "listRequests"),
            ("head", "headRequests"),
            ("wire_bytes", "wireBytes"),
            ("retried", "retriedRequests"),
            ("retried_wire_bytes", "retriedWireBytes"),
        ] {
            assert_eq!(
                phase[theirs].as_u64(),
                Some(figure(name, ours)),
                "{name} {ours}"
            );
        }
    }
    assert!(figure("resolve", "list") > 0, "the resolve listed");
    let fetched: u64 = ["plan", "probe", "scan"]
        .map(|phase| figure(phase, "get"))
        .iter()
        .sum();
    assert!(fetched > 0, "the segment was fetched: {record:?}");
    server.stop().await;

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let server = Server::start(&store, redacted()).await;
    let (status, value) = server.sql("SELECT 1", 0, NOW_S).await;
    assert_eq!(status, 200, "{value}");
    server.stop().await;
    let record = stored_record(store.as_ref()).await;
    assert_eq!(record["query.result.rows"], "1");
    assert!(!record.contains_key("query.receipt.unknown"), "{record:?}");
    assert!(!record.keys().any(|key| key.contains(".samples.")));
}

/// A surface that supplies no receipt field of its own still gets the two the
/// sink adds, and names every other one unknown. The fingerprint is the keyed
/// hash of the query with its literal replaced, so another literal has the
/// same one.
#[tokio::test]
async fn a_promql_record_is_fingerprinted_and_names_the_rest_unknown() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_segment(store.as_ref(), 1, &[(100, 1.0)]).await;
    let server = Server::start(&store, redacted()).await;
    for query in ["m{job=\"a\"}", "m{job=\"b\"}"] {
        let status = server
            .client
            .get(format!("{}/api/v1/query", server.base))
            .header("authorization", format!("Bearer {TOKEN}"))
            .query(&[("query", query), ("time", "0")])
            .send()
            .await
            .expect("query request sent")
            .status();
        assert_eq!(status, 200);
    }
    server.stop().await;

    // Derived here from the token key, not through `ReceiptKeys`.
    let key = blake3::derive_key("ravel audit receipt fingerprint v1", &TOKEN_KEY);
    let key = blake3::keyed_hash(&key, &tenant().0);
    let hash = blake3::keyed_hash(key.as_bytes(), b"m{job=?}").to_hex();
    let fingerprint = format!("v1:{}", &hash[..32]);

    let records = stored_records(store.as_ref()).await;
    assert_eq!(records.len(), 2, "{records:?}");
    assert_ne!(
        records[0]["query.text"], records[1]["query.text"],
        "the two literals have their own tokens"
    );
    for record in &records {
        assert_eq!(record["query.language"], "promql");
        assert_eq!(record["query.receipt.version"], "1");
        assert_eq!(record["query.fingerprint"], fingerprint);
        assert_eq!(
            record["query.result.key_id"],
            ReceiptKeys::derive(&TOKEN_KEY).key_id()
        );
        assert!(record.contains_key("query.window_start_ns"));
        let unknown = unknown(record);
        for field in ["objects.digest", "cost.basis", "outcome", "result.state"] {
            assert!(unknown.contains(&field), "{unknown:?}");
            assert!(!record.contains_key(&format!("query.{field}")), "{field}");
        }
    }
}

/// The pre-registered band of issue #5070: `auditMs`, which holds the receipt
/// and the wait for the record to be durable, stays under 5 ms for a
/// 1,000-row result. The statements are paced past the pipeline's default
/// 25 ms batch window: one sent sooner waits out that window, which measures
/// `--audit-max-age` and not the receipt. Run in release, on its own:
/// `cargo test --release -p ravel-server --features sql --test
/// audit_receipt_sql -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a wall-clock measurement"]
async fn audit_ms_of_a_thousand_row_result_is_under_five() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let samples: Vec<(i64, f64)> = (0..1_000).map(|n| (100 + n, n as f64 / 3.0)).collect();
    publish_segment(store.as_ref(), 1, &samples).await;
    let server = Server::start(&store, redacted()).await;
    let mut times = Vec::new();
    for _ in 0..21 {
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        let (status, value) = server.sql("SELECT ts, value FROM samples", 0, NOW_S).await;
        assert_eq!(status, 200, "{value}");
        assert_eq!(value["data"]["rows"].as_array().map(Vec::len), Some(1_000));
        times.push(
            value["stats"]["timings"]["auditMs"]
                .as_f64()
                .expect("auditMs is reported"),
        );
    }
    server.stop().await;
    times.sort_by(f64::total_cmp);
    let (median, worst) = (times[times.len() / 2], times[times.len() - 1]);
    println!("auditMs of a 1,000-row result: median {median:.3}, worst {worst:.3}");
    assert!(worst < 5.0, "all samples: {times:?}");
}
