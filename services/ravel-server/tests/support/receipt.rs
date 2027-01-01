//! A real [`ravel_server::start`] server over a caller's store, segments and
//! log objects published into it with their data keys returned, and the
//! tenant's stored query-audit records read back. Included with `#[path]` by
//! the audit receipt tests.

#![allow(dead_code, clippy::expect_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes,
};
use ravel_maintain::QUERY_AUDIT_SHARD;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_segment::{
    IngestBounds, SegmentIdentity, SegmentVersion, SegmentWriter, SeriesInputV3, SeriesValues,
    ValueKind,
};
use ravel_server::config::{AuditModeArg, AuditTextArg, resolve_audit_policy};
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantHash, TenantId};
use uuid::Uuid;

pub const TOKEN: &str = "acme-token";
pub const TENANT: &str = "acme";
/// `RAVEL_AUDIT_TOKEN_KEY` for [`TOKEN_KEY`].
pub const TOKEN_KEY_HEX: &str = "0101010101010101010101010101010101010101010101010101010101010101";
pub const TOKEN_KEY: [u8; 32] = [1; 32];
pub const NS_PER_HOUR: i64 = 3_600_000_000_000;
pub const NOW_NS: i64 = 4 * NS_PER_HOUR;
pub const NOW_S: i64 = NOW_NS / 1_000_000_000;

pub fn tenant() -> TenantHash {
    TenantId::new(TENANT).hash()
}

/// Publishes one segment holding `samples` of the metric `m`, as writer
/// sequence `seq`, and returns its data-object key.
pub async fn publish_segment(
    store: &dyn ObjectStoreBackend,
    seq: u64,
    samples: &[(i64, f64)],
) -> String {
    publish_segment_of_kind(store, seq, ValueKind::Scalar, samples).await
}

/// [`publish_segment`] with the samples stored as `kind`, a scalar one.
pub async fn publish_segment_of_kind(
    store: &dyn ObjectStoreBackend,
    seq: u64,
    kind: ValueKind,
    samples: &[(i64, f64)],
) -> String {
    let version = if kind.is_delta() {
        SegmentVersion::V8
    } else {
        SegmentVersion::CURRENT
    };
    let tenant_id = TenantId::new(TENANT);
    let labels = LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: "m".to_string(),
    }])
    .expect("labels");
    let series = vec![SeriesInputV3 {
        series_id: SeriesId::compute(&tenant_id, "m", &labels).expect("series id"),
        labels,
        value_kind: kind,
        values: SeriesValues::Scalar(
            samples
                .iter()
                .map(|(ts_ns, value)| Sample {
                    ts_ns: *ts_ns,
                    value: *value,
                })
                .collect(),
        ),
    }];
    // The writer id falls as the sequence rises, so the order segments are
    // published in is not the order of their keys.
    let writer_id = Uuid::from_u128(u128::from(9_000 - seq));
    let written = SegmentWriter::write_histograms_with_exemplars_at(
        version,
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
        Vec::new(),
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

/// Publishes one metrics segment with one exemplar of the value 0.5, and one
/// span object with the span `checkout` of the exemplar's trace. Returns their
/// data-object keys.
pub async fn publish_exemplar_and_span(store: &dyn ObjectStoreBackend) -> (String, String) {
    const TRACE: [u8; 16] = [0xAB; 16];
    const TS_NS: i64 = 100;
    let labels = LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: "m".to_string(),
    }])
    .expect("labels");
    let series_id = SeriesId::compute(&TenantId::new(TENANT), "m", &labels).expect("series id");
    let metrics_writer = Uuid::from_u128(29_000);
    let segment = SegmentWriter::write_histograms_with_exemplars(
        vec![ravel_segment::SeriesInputV3 {
            series_id,
            labels,
            value_kind: ravel_segment::ValueKind::Scalar,
            values: ravel_segment::SeriesValues::Scalar(vec![Sample {
                ts_ns: TS_NS,
                value: 1.0,
            }]),
        }],
        SegmentIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: metrics_writer.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
        vec![ravel_segment::ExemplarInput {
            series_id,
            ts_ns: TS_NS,
            value: 0.5,
            trace_id: TRACE,
            span_id: [1; 8],
            attrs: Vec::new(),
        }],
    )
    .expect("write segment");
    let spans_writer = Uuid::from_u128(39_000);
    let mut spans = ravel_rspan::RspanWriter::new(
        ravel_rspan::RspanConfig::default(),
        ravel_rspan::ObjectIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: spans_writer.into_bytes(),
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    spans.push(ravel_rspan::SpanRecord {
        trace_id: TRACE,
        span_id: [1; 8],
        parent_span_id: None,
        name: "checkout".to_string(),
        start_ts_ns: TS_NS,
        end_ts_ns: TS_NS,
        status_code: ravel_rspan::StatusCode::Ok,
        status_message: None,
        attrs: Vec::new(),
    });
    let spans = spans.finish().expect("finish rspan object");
    let mut published = Vec::new();
    for (signal, writer_id, bytes, segment_format_version) in [
        (
            Signal::Metrics,
            metrics_writer,
            segment.bytes,
            u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
        ),
        (
            Signal::Spans,
            spans_writer,
            bytes::Bytes::from(spans),
            u32::from(ravel_ingest::SPAN_SEGMENT_FORMAT_VERSION),
        ),
    ] {
        let rec = record::build(NewCommitRecord {
            tenant_hash: tenant(),
            signal,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: TS_NS,
            max_event_ts_ns: TS_NS,
            min_ingest_ts_ns: TS_NS,
            max_ingest_ts_ns: TS_NS,
            segment_format_version,
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        })
        .expect("commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, bytes, PutOptions::default())
            .await
            .expect("put data");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
        published.push(data_key);
    }
    let spans = published.pop().expect("the span object");
    (published.pop().expect("the segment"), spans)
}

/// Publishes one log object holding one record per entry of `lines`, as writer
/// sequence `seq`, and returns its data-object key.
pub async fn publish_logs(
    store: &dyn ObjectStoreBackend,
    seq: u64,
    lines: &[(i64, &str)],
) -> String {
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

pub fn server_config(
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
pub fn policy(text: AuditTextArg, raw_key: Option<&str>) -> ravel_maintain::AuditTextPolicy {
    resolve_audit_policy(Mode::All, AuditModeArg::Required, text, raw_key, None).expect("policy")
}

/// The default posture with an audit token key.
pub fn redacted() -> ravel_maintain::AuditTextPolicy {
    policy(AuditTextArg::Redacted, Some(TOKEN_KEY_HEX))
}

pub struct Server {
    pub running: ravel_server::Running,
    pub base: String,
    pub client: reqwest::Client,
}

impl Server {
    pub async fn start(
        store: &Arc<dyn ObjectStoreBackend>,
        audit_text: ravel_maintain::AuditTextPolicy,
    ) -> Self {
        let limit = ravel_query::EngineConfig::default().max_s3_requests;
        Self::start_with(store, audit_text, limit).await
    }

    pub async fn start_with(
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

    pub async fn sql(&self, sql: &str, start_s: i64, end_s: i64) -> (u16, serde_json::Value) {
        self.post(
            "/api/v1/sql",
            serde_json::json!({
                "query": sql,
                "start": start_s as f64,
                "end": end_s as f64,
            }),
        )
        .await
    }

    pub async fn post(&self, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
        let request = self.client.post(format!("{}{path}", self.base)).json(&body);
        Self::answer(request).await
    }

    pub async fn get(&self, path: &str, query: &[(&str, &str)]) -> (u16, serde_json::Value) {
        let request = self.client.get(format!("{}{path}", self.base)).query(query);
        Self::answer(request).await
    }

    async fn answer(request: reqwest::RequestBuilder) -> (u16, serde_json::Value) {
        let response = request
            .header("authorization", format!("Bearer {TOKEN}"))
            .send()
            .await
            .expect("request sent");
        let status = response.status().as_u16();
        (status, response.json().await.expect("a JSON response"))
    }

    /// `attribute` of the one query record the tenant has so far, read by a
    /// statement over its own `audit` table. That statement is audited too,
    /// so a caller asks for everything in one call.
    pub async fn audit_table(&self, attributes: &[&str]) -> Vec<Option<String>> {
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

    pub async fn stop(self) {
        self.running.shutdown().await.expect("graceful shutdown");
    }
}

pub type Attrs = BTreeMap<String, String>;

/// Every stored query record's attributes, decoded from the audit objects
/// themselves.
pub async fn stored_records(store: &dyn ObjectStoreBackend) -> Vec<Attrs> {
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
pub async fn stored_record(store: &dyn ObjectStoreBackend) -> Attrs {
    let mut records = stored_records(store).await;
    assert_eq!(records.len(), 1, "{records:?}");
    records.remove(0)
}

pub fn unknown(record: &Attrs) -> Vec<&str> {
    record
        .get("query.receipt.unknown")
        .map(|names| names.split(',').collect())
        .unwrap_or_default()
}

/// The one query record in `store` that `before` does not hold.
pub async fn new_record(store: &dyn ObjectStoreBackend, before: &[Attrs]) -> Attrs {
    let mut new = stored_records(store).await;
    new.retain(|record| !before.contains(record));
    assert_eq!(new.len(), 1, "{new:?}");
    new.remove(0)
}

/// The `query.` attributes of `record` whose names start with one of
/// `prefixes`, by name without the `query.`.
pub fn attrs_under<'a>(record: &'a Attrs, prefixes: &[&str]) -> Vec<(&'a str, &'a str)> {
    record
        .iter()
        .filter_map(|(key, value)| Some((key.strip_prefix("query.")?, value.as_str())))
        .filter(|(name, _)| prefixes.iter().any(|prefix| name.starts_with(prefix)))
        .collect()
}
