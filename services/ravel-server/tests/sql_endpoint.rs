//! End-to-end tests for `POST /api/v1/sql`.
//!
//! Real RSEG segments, real commit records, a real catalog, and the route
//! driven through `tower::ServiceExt::oneshot`, so everything asserted here
//! is what a client would actually receive.
//!
//! The redaction tests are the reason this file exists rather than relying on
//! the unit tests in ravel-sql: `SqlError::client_message` can be correct
//! while the handler still formats `{err}` into the body somewhere, and only
//! an assertion over the real response bytes catches that.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_ingest::Clock;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{
    AttrValue, LogRecord, Predicate, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes,
};
use ravel_maintain::QUERY_AUDIT_SHARD;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_query::http::StaticBearerTokenResolver;
use ravel_query::{LogSegmentFetcher, SegmentFetcher};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, IngestBounds, ResetHint,
    SegmentIdentity, SegmentWriter, SeriesInput, SeriesInputV3, SeriesValues,
};
use ravel_server::alerting::ALERT_SHARD;
use ravel_server::sql::{ARROW_STREAM_MEDIA_TYPE, SqlState, router};
use ravel_sql::{
    DeclaredColumn, DeclaredColumnSource, DeclaredType, SqlConfig, SqlExecutor,
    StaticDeclaredColumns,
};
use ravel_tenant_resolve::Principal;
use ravel_types::logstream::log_stream_id;
use ravel_types::{CommitToken, Label, LabelSet, Sample, SeriesId, Signal, TenantId};
use serde_json::Value;
use tower::ServiceExt;
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// Small on purpose: `Catalog::resolve` issues one LIST per (shard,
/// ingest-hour) pair across the window, so a wall-clock value would fan out
/// to hundreds of thousands of LISTs.
const NOW_NS: i64 = 4 * NS_PER_HOUR;

/// Raw backend text that must never appear in a client body.
const RAW_STORE_TEXT: &str = "bucket=prod-telemetry endpoint=s3.internal request-id=abc";

/// A clock frozen at [`NOW_NS`]: the endpoint reads it once per request and
/// threads the same value through resolution and the retry.
struct FixedClock;

impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

fn labels_for(metric: &str) -> LabelSet {
    LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: metric.to_string(),
    }])
    .expect("valid labels")
}

/// Publish one real segment plus its commit record for `tenant`, returning
/// the commit token the write acknowledges.
async fn publish_segment(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    index: usize,
    metric: &str,
    samples: &[(i64, f64)],
) -> CommitToken {
    let tenant_hash = tenant.hash();
    let label_set = labels_for(metric);
    let series = vec![SeriesInput {
        series_id: SeriesId::compute(tenant, metric, &label_set).expect("series id"),
        labels: label_set,
        samples: samples
            .iter()
            .map(|(ts_ns, value)| Sample {
                ts_ns: *ts_ns,
                value: *value,
            })
            .collect(),
    }];

    let writer_id = Uuid::from_u128(2_000 + index as u128);
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: index as u64 + 1,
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
        writer_seq: index as u64 + 1,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: 10 + index as i64,
        ingest_hour_bucket: 0,
    })
    .expect("valid commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
    record::token_for(&rec).expect("commit token")
}

/// One native-histogram value: two populated positive buckets, integer
/// counts, no custom bucket boundaries (so `scale` is a normal exponential
/// scale, not the `-53` custom-values sentinel).
fn histogram_value() -> HistogramValue {
    HistogramValue {
        scale: 0,
        zero_threshold: 0.0,
        sum: Some(12.5),
        custom_values: None,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        negative_spans: Vec::new(),
        counts: HistogramCounts::Int {
            zero_count: 0,
            count: 3,
            positive: vec![2, 1],
            negative: Vec::new(),
        },
        reset_hint: ResetHint::Unknown,
    }
}

/// Publish one real segment carrying both a scalar series and a
/// native-histogram series, the shape a tenant that exports OTLP exponential
/// histograms beside scalar gauges actually stores. A series is scalar-kind or
/// histogram-kind for its whole life in one object, so the two kinds are two
/// series in one segment, never one series with both.
async fn publish_mixed_segment(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    index: usize,
    scalar_metric: &str,
    scalar_samples: &[(i64, f64)],
    histogram_metric: &str,
    histogram_ts: &[i64],
) {
    let tenant_hash = tenant.hash();
    let scalar_labels = labels_for(scalar_metric);
    let histogram_labels = labels_for(histogram_metric);
    let series = vec![
        SeriesInputV3 {
            series_id: SeriesId::compute(tenant, scalar_metric, &scalar_labels)
                .expect("scalar series id"),
            labels: scalar_labels,
            value_kind: ravel_segment::ValueKind::Scalar,
            values: SeriesValues::Scalar(
                scalar_samples
                    .iter()
                    .map(|(ts_ns, value)| Sample {
                        ts_ns: *ts_ns,
                        value: *value,
                    })
                    .collect(),
            ),
        },
        SeriesInputV3 {
            series_id: SeriesId::compute(tenant, histogram_metric, &histogram_labels)
                .expect("histogram series id"),
            labels: histogram_labels,
            value_kind: ravel_segment::ValueKind::Histogram,
            values: SeriesValues::Histogram(
                histogram_ts
                    .iter()
                    .map(|ts_ns| HistogramSample {
                        ts_ns: *ts_ns,
                        value: histogram_value(),
                    })
                    .collect(),
            ),
        },
    ];

    let writer_id = Uuid::from_u128(3_000 + index as u128);
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: index as u64 + 1,
    };
    let written = SegmentWriter::write_histograms(
        series,
        identity,
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write mixed segment");

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: index as u64 + 1,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: 10 + index as i64,
        ingest_hour_bucket: 0,
    })
    .expect("valid commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// One log record on the single-`service.name` stream `service`. Mirrors the
/// fixture builder in `crates/ravel-sql/tests/logs_provider.rs`, but this test
/// drives it through the real HTTP endpoint rather than the provider directly.
fn log_record(service: &str, ts: i64, body: &str) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str(service.to_string()),
    )];
    LogRecord {
        stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body.into(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// Publish one real RLOG object plus its `Signal::Logs` commit record for
/// `tenant`, exactly as `ravel-ingest`'s log shard actor does: distinct-stream
/// count as `series_count`, record count as `sample_count`, event-time bounds
/// from the records, and a blake3 content hash over the object bytes. The
/// object lands at the reconstructed data key, so `Catalog::resolve` finds it.
/// Returns the commit token the write acknowledges.
async fn publish_log_segment(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    index: usize,
    records: &[LogRecord],
) -> CommitToken {
    publish_log_segment_rewritten(store, tenant, index, records, |_| {}).await
}

/// [`publish_log_segment`], with `rewrite` applied to the object bytes before
/// the content hash is taken, so the commit record describes the rewritten
/// object.
async fn publish_log_segment_rewritten(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    index: usize,
    records: &[LogRecord],
    rewrite: impl FnOnce(&mut Vec<u8>),
) -> CommitToken {
    let tenant_hash = tenant.hash();

    let mut min_event_ts_ns = i64::MAX;
    let mut max_event_ts_ns = i64::MIN;
    let mut streams = std::collections::HashSet::new();
    for rec in records {
        min_event_ts_ns = min_event_ts_ns.min(rec.ts_ns);
        max_event_ts_ns = max_event_ts_ns.max(rec.ts_ns);
        streams.insert(rec.stream_id);
    }

    let writer_id = Uuid::from_u128(9_000 + index as u128);
    let identity = ObjectIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.into_bytes(),
        writer_epoch: 1,
        writer_seq: index as u64 + 1,
    };
    let mut writer = RlogWriter::new(RlogConfig::default(), identity);
    for rec in records {
        writer.push(rec.clone()).expect("push log record");
    }
    let mut bytes = writer.finish().expect("finish rlog object");
    rewrite(&mut bytes);
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: index as u64 + 1,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count: streams.len() as u64,
        min_event_ts_ns,
        max_event_ts_ns,
        min_ingest_ts_ns: min_event_ts_ns,
        max_ingest_ts_ns: max_event_ts_ns,
        // The version the RlogWriter above actually stamped. A commit record
        // that names another one is refused before any GET is issued
        // (ADR-0892 decision 4), so this cannot be a placeholder.
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: 10 + index as i64,
        ingest_hour_bucket: 0,
    })
    .expect("valid log commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put log data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish log commit");
    record::token_for(&rec).expect("commit token")
}

/// One span on `service` with an explicit duration and status. `service.name`
/// is carried in the merged `attrs` map exactly as RSPAN v1 stores it, so the
/// `service_name` SQL column is populated from the map at scan time.
fn span_record(
    trace: [u8; 16],
    span_id: u8,
    service: &str,
    name: &str,
    start: i64,
    duration_ns: i64,
    status: ravel_rspan::StatusCode,
) -> ravel_rspan::SpanRecord {
    ravel_rspan::SpanRecord {
        trace_id: trace,
        span_id: [span_id; 8],
        parent_span_id: None,
        name: name.to_string(),
        start_ts_ns: start,
        end_ts_ns: start + duration_ns,
        status_code: status,
        status_message: None,
        attrs: vec![("service.name".to_string(), service.to_string())],
    }
}

/// Publish one real RSPAN object plus its `Signal::Spans` commit record for
/// `tenant`, the span-signal sibling of [`publish_log_segment`]. The object's
/// footer carries `tenant`'s hash, so the accounted, tenant-checked span fetch
/// (`SpanSegmentFetcher::fetch_accounted`) admits it; it lands at the
/// reconstructed data key, so `Catalog::resolve` for `Signal::Spans` finds it.
async fn publish_span_segment(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    index: usize,
    records: &[ravel_rspan::SpanRecord],
) {
    let tenant_hash = tenant.hash();

    let mut min_event_ts_ns = i64::MAX;
    let mut max_event_ts_ns = i64::MIN;
    let mut traces = std::collections::HashSet::new();
    for rec in records {
        min_event_ts_ns = min_event_ts_ns.min(rec.start_ts_ns);
        max_event_ts_ns = max_event_ts_ns.max(rec.end_ts_ns);
        traces.insert(rec.trace_id);
    }

    let writer_id = Uuid::from_u128(5_000 + index as u128);
    let identity = ravel_rspan::ObjectIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.into_bytes(),
        writer_epoch: 1,
        writer_seq: index as u64 + 1,
    };
    let mut writer = ravel_rspan::RspanWriter::new(ravel_rspan::RspanConfig::default(), identity);
    for rec in records {
        writer.push(rec.clone());
    }
    let bytes = writer.finish().expect("finish rspan object");
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Spans,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: index as u64 + 1,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count: traces.len() as u64,
        min_event_ts_ns,
        max_event_ts_ns,
        min_ingest_ts_ns: min_event_ts_ns,
        max_ingest_ts_ns: max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: 10 + index as i64,
        ingest_hour_bucket: 0,
    })
    .expect("valid span commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put span data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish span commit");
}

/// One alert transition record, carrying the `ravel-alerting` attribute
/// convention (ADR-0040 decision 2) by hand: the four promoted keys
/// (`alert_id`, `rule_id`, `state`, `generation` as an `I64`), a
/// `label.severity` entry, and the state mirrored onto `severity_text`. Built
/// here rather than through `ravel-alerting` so this test depends only on the
/// attribute convention the `alerts` table reads; the drift between that
/// convention and the real writer is pinned in
/// `crates/ravel-sql/tests/alerts_provider.rs`.
fn alert_record(
    ts: i64,
    alert_id: &str,
    rule_id: &str,
    state: &str,
    generation: i64,
    severity: &str,
) -> LogRecord {
    LogRecord {
        stream_id: log_stream_id(&[], "alerts", "1", &[]),
        stream_attrs: stream_attrs_bytes(&[], "alerts", "1", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 0,
        severity_text: state.to_string(),
        body: format!("alert {alert_id} {state}"),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![
            ("alert_id".to_string(), AttrValue::Str(alert_id.to_string())),
            ("rule_id".to_string(), AttrValue::Str(rule_id.to_string())),
            ("state".to_string(), AttrValue::Str(state.to_string())),
            ("generation".to_string(), AttrValue::I64(generation)),
            (
                "label.severity".to_string(),
                AttrValue::Str(severity.to_string()),
            ),
        ],
    }
}

/// Publish one real RLOG object plus its `Signal::Alerts` commit record for
/// `tenant` on [`ALERT_SHARD`], the alert-signal sibling of
/// [`publish_log_segment`]. The write identity is a parameter rather than
/// derived from an index: the `alerts` table stamps `writer_id`/`writer_epoch`/
/// `writer_seq` from the commit record, and the fold's tie-break is only
/// observable when two objects share a `ts_ns` and differ in one of them.
async fn publish_alert_segment(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    writer_id: Uuid,
    writer_epoch: u64,
    writer_seq: u64,
    records: &[LogRecord],
) {
    let tenant_hash = tenant.hash();

    let mut min_event_ts_ns = i64::MAX;
    let mut max_event_ts_ns = i64::MIN;
    let mut streams = std::collections::HashSet::new();
    for rec in records {
        min_event_ts_ns = min_event_ts_ns.min(rec.ts_ns);
        max_event_ts_ns = max_event_ts_ns.max(rec.ts_ns);
        streams.insert(rec.stream_id);
    }

    let identity = ObjectIdentity {
        tenant_hash: tenant_hash.0,
        shard: ALERT_SHARD,
        writer_id: writer_id.into_bytes(),
        writer_epoch,
        writer_seq,
    };
    let mut writer = RlogWriter::new(RlogConfig::default(), identity);
    for rec in records {
        writer.push(rec.clone()).expect("push alert record");
    }
    let bytes = writer.finish().expect("finish rlog object");
    let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Alerts,
        shard: ALERT_SHARD,
        writer_id,
        writer_epoch,
        writer_seq,
        object_size: bytes.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count: streams.len() as u64,
        min_event_ts_ns,
        max_event_ts_ns,
        min_ingest_ts_ns: min_event_ts_ns,
        max_ingest_ts_ns: max_event_ts_ns,
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: 10 + writer_seq as i64,
        ingest_hour_bucket: 0,
    })
    .expect("valid alert commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put alert data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish alert commit");
}

fn build_router(store: Arc<dyn ObjectStoreBackend>, tokens: HashMap<String, TenantId>) -> Router {
    build_router_with_sink(store, tokens, Arc::new(ravel_maintain::NoopQueryAuditSink))
}

fn build_router_with_sink(
    store: Arc<dyn ObjectStoreBackend>,
    tokens: HashMap<String, TenantId>,
    audit_sink: Arc<dyn ravel_maintain::QueryAuditSink>,
) -> Router {
    build_router_full(store, tokens, audit_sink, None)
}

/// [`build_router`] with Parquet tables queryable through `parquet`.
fn build_router_with_parquet(
    store: Arc<dyn ObjectStoreBackend>,
    tokens: HashMap<String, TenantId>,
    parquet: ravel_sql::ParquetSources,
) -> Router {
    build_router_full(
        store,
        tokens,
        Arc::new(ravel_maintain::NoopQueryAuditSink),
        Some(parquet),
    )
}

fn build_router_full(
    store: Arc<dyn ObjectStoreBackend>,
    tokens: HashMap<String, TenantId>,
    audit_sink: Arc<dyn ravel_maintain::QueryAuditSink>,
    parquet: Option<ravel_sql::ParquetSources>,
) -> Router {
    let principals = tokens
        .into_iter()
        .map(|(token, tenant)| {
            (
                token,
                Principal {
                    tenant,
                    ddl: false,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            )
        })
        .collect();
    build_router_principals(store, principals, audit_sink, parquet)
}

/// [`build_router_full`] with each token carrying its own [`Principal`], so a
/// token can hold the `ddl` capability.
fn build_router_principals(
    store: Arc<dyn ObjectStoreBackend>,
    principals: HashMap<String, Principal>,
    audit_sink: Arc<dyn ravel_maintain::QueryAuditSink>,
    parquet: Option<ravel_sql::ParquetSources>,
) -> Router {
    build_router_accounted(
        store,
        principals,
        audit_sink,
        parquet,
        Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
            std::collections::HashSet::new(),
        )),
    )
}

/// [`build_router_principals`] recording into a caller-held
/// `query_accounting`, so a `/metrics` router built over the same handle
/// renders what this router records.
fn build_router_accounted(
    store: Arc<dyn ObjectStoreBackend>,
    principals: HashMap<String, Principal>,
    audit_sink: Arc<dyn ravel_maintain::QueryAuditSink>,
    parquet: Option<ravel_sql::ParquetSources>,
    query_accounting: Arc<ravel_server::metrics::QueryAccountingMetrics>,
) -> Router {
    build_router_admitted(
        store,
        principals,
        audit_sink,
        parquet,
        query_accounting,
        ravel_query::QueryConcurrencyLimit::Unlimited,
    )
}

/// [`build_router_accounted`] under a caller-chosen admission `limit`.
fn build_router_admitted(
    store: Arc<dyn ObjectStoreBackend>,
    principals: HashMap<String, Principal>,
    audit_sink: Arc<dyn ravel_maintain::QueryAuditSink>,
    parquet: Option<ravel_sql::ParquetSources>,
    query_accounting: Arc<ravel_server::metrics::QueryAccountingMetrics>,
    limit: ravel_query::QueryConcurrencyLimit,
) -> Router {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(store.clone()),
        LogSegmentFetcher::new(store.clone()),
        ravel_sql::SpanSegmentFetcher::new(store.clone()),
        SqlConfig::default(),
        1 << 30,
    );
    let executor = match parquet {
        Some(sources) => executor.with_parquet_sources(sources),
        None => executor,
    };
    router(SqlState {
        executor: Arc::new(executor),
        tenant_resolver: Arc::new(StaticBearerTokenResolver::with_principals(principals)),
        store,
        clock: Arc::new(FixedClock),
        max_deadline: Duration::from_secs(30),
        query_accounting,
        query_admission: ravel_query::QueryAdmissionController::shared(limit),
        audit_sink,
    })
}

/// A group-commit [`AuditPipeline`] over `store`, as the shared sink for the
/// audit tests. `max_batch = 1` flushes on every submit, so a single query's
/// event is durable in `store` by the time the response returns -- exactly
/// what `submit` awaiting durability guarantees -- and the existing
/// `query_audit_records` helper reads it straight back out of the store. The
/// pipeline holds no tenant: each event carries its own.
fn audit_pipeline(
    store: Arc<dyn ObjectStoreBackend>,
    mode: ravel_maintain::AuditMode,
) -> Arc<dyn ravel_maintain::QueryAuditSink> {
    let config = ravel_maintain::AuditPipelineConfig {
        max_batch: 1,
        max_age: Duration::from_millis(5),
        shard: QUERY_AUDIT_SHARD,
        audit_mode: mode,
        channel_capacity: 64,
    };
    Arc::new(ravel_maintain::AuditPipeline::spawn(store, config))
}

fn tokens(pairs: &[(&str, &str)]) -> HashMap<String, TenantId> {
    pairs
        .iter()
        .map(|(token, tenant)| (token.to_string(), TenantId::new(tenant.to_string())))
        .collect()
}

/// A request body with an explicit window covering every fixture sample.
fn body(query: &str) -> String {
    serde_json::json!({
        "query": query,
        "start": 0.0,
        "end": NOW_NS as f64 / 1_000_000_000.0,
    })
    .to_string()
}

async fn post(
    app: &Router,
    token: Option<&str>,
    accept: Option<&str>,
    payload: String,
) -> (StatusCode, Vec<u8>) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(accept) = accept {
        builder = builder.header(header::ACCEPT, accept);
    }
    let request = builder.body(Body::from(payload)).expect("build request");
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("oneshot is infallible");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body")
        .to_vec();
    (status, bytes)
}

async fn post_json(app: &Router, token: &str, query: &str) -> (StatusCode, Value) {
    let (status, bytes) = post(app, Some(token), None, body(query)).await;
    let value = serde_json::from_slice(&bytes).unwrap_or_else(|e| {
        panic!(
            "body is not JSON ({e}): {}",
            String::from_utf8_lossy(&bytes)
        )
    });
    (status, value)
}

async fn one_tenant_app(metric: &str, samples: &[(i64, f64)]) -> Router {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, metric, samples).await;
    build_router(store, tokens(&[("acme-token", "acme")]))
}

/// The external lake store behind credential profile `lake`, and a router
/// whose executor reads Parquet tables through it, or reads none of them when
/// `profiles` is false because no profile file is configured.
fn parquet_app(
    store: Arc<dyn ObjectStoreBackend>,
    lake: Arc<dyn ObjectStoreBackend>,
    profiles: bool,
) -> Router {
    let external = profiles.then(|| {
        Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            lake,
        )]))) as Arc<dyn ravel_sql::ExternalStores>
    });
    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&store),
        external,
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    build_router_with_parquet(store, tokens(&[("acme-token", "acme")]), sources)
}

/// Write one Parquet file of `id: Int64`, `name: Utf8` into `lake` at `key`,
/// grant `s3://lake/clicks` to tenant `acme` under profile `lake`, and create
/// table `clicks` over the file, as `ravel-cli tenant parquet-grant add` and a
/// `CREATE EXTERNAL TABLE` would.
async fn create_clicks_table(store: &dyn ObjectStoreBackend, lake: &dyn ObjectStoreBackend) {
    use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use ravel_pqtable::clock::FixedClock;
    use ravel_pqtable::manifest::ParquetFile;
    use ravel_pqtable::writer::{Intent, apply};

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
        ],
    )
    .expect("batch");
    let mut bytes = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut bytes, schema, None).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    let size = bytes.len() as u64;
    let mut word = [0u8; 4];
    word.copy_from_slice(&bytes[bytes.len() - 8..bytes.len() - 4]);
    let footer_len = u32::from_le_bytes(word);
    let key = "clicks/part-0.parquet";
    let put = lake
        .put(key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put the Parquet file");

    let tenant = TenantId::new("acme".to_string()).hash();
    let clock = FixedClock::new(NOW_NS);
    ravel_pqtable::grants::add(store, &tenant, "lake", "s3://lake/clicks", "test", &clock)
        .await
        .expect("grant");
    apply(
        store,
        &tenant,
        "clicks",
        Intent::Create {
            if_not_exists: false,
            location: "s3://lake/clicks/".to_string(),
            grant: "s3://lake/clicks".to_string(),
            files: vec![ParquetFile {
                profile: "lake".to_string(),
                bucket: "lake".to_string(),
                key: key.as_bytes().to_vec(),
                size,
                etag: put.etag.0,
                version: String::new(),
                row_count: 3,
                footer_len,
            }],
            options: std::collections::BTreeMap::new(),
            created_by: "test".to_string(),
            statement: "CREATE EXTERNAL TABLE clicks STORED AS PARQUET LOCATION \
                        's3://lake/clicks/'"
                .to_string(),
        },
        &clock,
        60_000,
    )
    .await
    .expect("create the table");
}

/// The phase entry named `name` of a response's `stats.phases`.
fn phase<'a>(value: &'a Value, name: &str) -> &'a Value {
    value["stats"]["phases"]
        .as_array()
        .expect("phases")
        .iter()
        .find(|phase| phase["phase"] == name)
        .unwrap_or_else(|| panic!("no {name} phase in {value}"))
}

/// ADR-2040 reachability, issue #2053: a tenant's Parquet table, granted and
/// created the way the operator and DDL paths write them, answers a filtered
/// SELECT on `POST /api/v1/sql` with its exact rows, and the response's
/// accounting puts the manifest and grants reads in Resolve, the footer in
/// Probe (no page index), and the data in Scan.
#[tokio::test]
async fn a_parquet_table_is_queryable_over_http() {
    use ravel_object_store::instrument::{InstrumentedStore, StoreOp};

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let lake = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    create_clicks_table(store.as_ref(), lake.as_ref()).await;
    let app = parquet_app(
        Arc::clone(&store),
        Arc::clone(&lake) as Arc<dyn ObjectStoreBackend>,
        true,
    );

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT id, name FROM clicks WHERE id >= 2 ORDER BY id",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(
        value["data"]["rows"],
        serde_json::json!([[2, "beta"], [3, "gamma"]]),
        "{value}"
    );
    let resolve = phase(&value, "resolve");
    assert_eq!(resolve["s3ListRequests"], 1, "{value}");
    assert_eq!(resolve["s3GetRequests"], 2, "{value}");
    assert_eq!(
        phase(&value, "probe")["s3GetRequests"],
        1,
        "the footer and no page index: {value}"
    );
    let scan = phase(&value, "scan")["s3GetRequests"]
        .as_u64()
        .expect("scan GETs");
    assert!(scan > 0, "{value}");
    assert_eq!(
        lake.metrics().snapshot().op(StoreOp::Get).calls,
        1 + scan,
        "every lake GET is in Probe or Scan"
    );
}

/// With no credential profile file the same table is refused with the typed
/// error that says so, and the lake is never read.
#[tokio::test]
async fn a_parquet_table_without_a_profile_file_is_refused_over_http() {
    use ravel_object_store::instrument::{InstrumentedStore, StoreOp};

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let lake = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    create_clicks_table(store.as_ref(), lake.as_ref()).await;
    let app = parquet_app(
        Arc::clone(&store),
        Arc::clone(&lake) as Arc<dyn ObjectStoreBackend>,
        false,
    );
    let (status, value) = post_json(&app, "acme-token", "SELECT id FROM clicks").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}");
    let message = value["error"].as_str().expect("error text");
    assert!(message.contains("Parquet table clicks"), "{value}");
    assert!(message.contains("--parquet-profiles"), "{value}");
    assert_eq!(lake.metrics().snapshot().op(StoreOp::Get).calls, 0);
}

// ---------------------------------------------------------------------------
// DDL over HTTP (ADR-2040 decision 4, issue #2054)
// ---------------------------------------------------------------------------

/// Hands every audit event it receives to the test, so a test can count them
/// and read what each one recorded.
#[derive(Default)]
struct RecordingAuditSink {
    events: std::sync::Mutex<Vec<ravel_maintain::AuditEvent>>,
}

#[async_trait::async_trait]
impl ravel_maintain::QueryAuditSink for RecordingAuditSink {
    async fn submit(&self, event: ravel_maintain::AuditEvent) -> ravel_maintain::Result<()> {
        self.events.lock().expect("lock").push(event);
        Ok(())
    }
}

impl RecordingAuditSink {
    /// The `(query.language, query.status, query.text)` of every event
    /// received since the last call, in submission order.
    fn take(&self) -> Vec<(String, String, String)> {
        let events = std::mem::take(&mut *self.events.lock().expect("lock"));
        let text = |event: &ravel_maintain::AuditEvent, key: &str| -> String {
            event
                .attrs
                .iter()
                .find_map(|(k, v)| match v {
                    AttrValue::Str(s) if k == key => Some(s.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("audit event has no {key} attr"))
        };
        events
            .iter()
            .map(|event| {
                (
                    text(event, "query.language"),
                    text(event, "query.status"),
                    text(event, "query.text"),
                )
            })
            .collect()
    }
}

/// A [`ravel_maintain::QueryAuditSink`] whose `fail_nth` submission (1-indexed)
/// fails with [`ravel_maintain::MaintainError::Write`]; every other
/// submission is accepted and recorded, like [`RecordingAuditSink`]. Used to
/// pin where a failed audit submission lands in the DDL path: the
/// `attempted` record (1st) or the outcome record (2nd).
struct FailingAuditSink {
    fail_nth: usize,
    calls: AtomicU64,
    events: std::sync::Mutex<Vec<ravel_maintain::AuditEvent>>,
}

impl FailingAuditSink {
    fn new(fail_nth: usize) -> Self {
        Self {
            fail_nth,
            calls: AtomicU64::new(0),
            events: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// The `(query.language, query.status, query.text)` of every event this
    /// sink accepted, in submission order. The failed submission leaves no
    /// entry here: this is what the sink actually durably holds.
    fn take(&self) -> Vec<(String, String, String)> {
        let events = std::mem::take(&mut *self.events.lock().expect("lock"));
        let text = |event: &ravel_maintain::AuditEvent, key: &str| -> String {
            event
                .attrs
                .iter()
                .find_map(|(k, v)| match v {
                    AttrValue::Str(s) if k == key => Some(s.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("audit event has no {key} attr"))
        };
        events
            .iter()
            .map(|event| {
                (
                    text(event, "query.language"),
                    text(event, "query.status"),
                    text(event, "query.text"),
                )
            })
            .collect()
    }
}

#[async_trait::async_trait]
impl ravel_maintain::QueryAuditSink for FailingAuditSink {
    async fn submit(&self, event: ravel_maintain::AuditEvent) -> ravel_maintain::Result<()> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if n as usize == self.fail_nth {
            return Err(ravel_maintain::MaintainError::Write(
                "audit pipeline stopped".to_string(),
            ));
        }
        self.events.lock().expect("lock").push(event);
        Ok(())
    }
}

/// A Parquet file of one `id: Int64` column holding `ids`.
fn lake_parquet_file(ids: &[i64]) -> bytes::Bytes {
    use arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef],
    )
    .expect("batch");
    let mut out = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut out, schema, None).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    bytes::Bytes::from(out)
}

/// Every store call `store` has served, over all operation kinds.
fn store_calls(store: &ravel_object_store::instrument::InstrumentedStore<MemoryStore>) -> u64 {
    let snapshot = store.metrics().snapshot();
    ravel_object_store::instrument::StoreOp::ALL
        .iter()
        .map(|op| snapshot.op(*op).calls)
        .sum()
}

const CREATE_CLICKS: &str =
    "CREATE EXTERNAL TABLE clicks STORED AS PARQUET LOCATION 's3://lake/data/clicks/'";
const CREATE_OUTSIDE_GRANT: &str =
    "CREATE EXTERNAL TABLE clicks STORED AS PARQUET LOCATION 's3://lake/other/clicks/'";

/// ADR-2040 decision 4, issue #2054: a `CREATE EXTERNAL TABLE` over
/// `POST /api/v1/sql` needs the `ddl` capability AND a grant over its
/// `LOCATION`, and a caller without the capability reaches nothing: no store
/// call, no manifest, 403 for `DROP` as well as `CREATE`. A statement refused
/// for the capability submits one audit event (`error`); a statement handed
/// to the executor submits two, `attempted` before it runs and `ok` or
/// `error` after (the HTTP DDL amendment to ADR-2040).
#[tokio::test]
async fn create_external_table_needs_the_ddl_capability_and_a_grant_over_its_location() {
    use ravel_object_store::instrument::InstrumentedStore;

    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let lake: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let tenant_hash = tenant.hash();
    ravel_pqtable::grants::add(
        store.as_ref(),
        &tenant_hash,
        "lake",
        "s3://lake/data",
        "test",
        &ravel_pqtable::clock::FixedClock::new(NOW_NS),
    )
    .await
    .expect("grant");
    lake.put(
        "data/clicks/part-0.parquet",
        lake_parquet_file(&[1, 2, 3, 4]),
        PutOptions::default(),
    )
    .await
    .expect("put the Parquet file");

    let ravel_store: Arc<dyn ObjectStoreBackend> = store.clone();
    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&ravel_store),
        Some(Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            lake,
        )]))) as Arc<dyn ravel_sql::ExternalStores>),
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let sink = Arc::new(RecordingAuditSink::default());
    let app = build_router_principals(
        ravel_store,
        HashMap::from([
            (
                "plain-token".to_string(),
                Principal {
                    tenant: tenant.clone(),
                    ddl: false,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            ),
            (
                "ddl-token".to_string(),
                Principal {
                    tenant: tenant.clone(),
                    ddl: true,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            ),
        ]),
        sink.clone(),
        Some(sources),
    );

    // Everything the tenant has under its Parquet prefix: the grants record
    // alone, until a CREATE commits.
    let pq_keys = || async {
        list_all(
            store.as_ref(),
            &ravel_pqtable::keys::tenant_pq_prefix(&tenant_hash),
        )
        .await
        .expect("list the tenant's Parquet keys")
        .into_iter()
        .map(|meta| meta.key)
        .collect::<Vec<_>>()
    };
    let grants_only = vec![ravel_pqtable::keys::grants_key(&tenant_hash)];
    assert_eq!(pq_keys().await, grants_only);

    // (1) Without the capability: 403 for CREATE and for DROP, before any
    // store is touched, and nothing is written.
    let calls_before = store_calls(&store);
    for statement in [CREATE_CLICKS, "DROP TABLE clicks"] {
        let (status, value) = post_json(&app, "plain-token", statement).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{statement}: {value}");
        assert_eq!(value["errorType"], "forbidden", "{value}");
        assert_eq!(
            sink.take(),
            vec![(
                "sql".to_string(),
                "error".to_string(),
                statement.to_string()
            )],
            "exactly one error audit event for {statement}"
        );
    }
    assert_eq!(
        store_calls(&store) - calls_before,
        0,
        "a refused caller must not cause one store call, grants read included"
    );
    assert_eq!(pq_keys().await, grants_only);

    // (2) With the capability but a LOCATION outside the grant: the refusal
    // `resolve_location` produces, and no manifest.
    let (status, value) = post_json(&app, "ddl-token", CREATE_OUTSIDE_GRANT).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}");
    assert_eq!(value["errorType"], "execution", "{value}");
    let message = value["error"].as_str().expect("error text");
    assert!(
        message.contains("s3://lake/other/clicks/") && message.contains("grant"),
        "{value}"
    );
    assert_eq!(
        sink.take(),
        vec![
            (
                "sql".to_string(),
                "attempted".to_string(),
                CREATE_OUTSIDE_GRANT.to_string()
            ),
            (
                "sql".to_string(),
                "error".to_string(),
                CREATE_OUTSIDE_GRANT.to_string()
            )
        ],
        "a capability-eligible statement that fails inside the executor \
         records attempted, then error"
    );
    assert_eq!(pq_keys().await, grants_only);

    // (3) With the capability and a LOCATION inside the grant: created, and
    // the table answers a SELECT through the same endpoint.
    let (status, value) = post_json(&app, "ddl-token", CREATE_CLICKS).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success", "{value}");
    assert_eq!(value["data"]["outcome"], "created", "{value}");
    assert_eq!(value["data"]["table"], "clicks", "{value}");
    assert_eq!(value["data"]["version"], 1, "{value}");
    assert_eq!(value["data"]["files"], 1, "{value}");
    assert_eq!(
        sink.take(),
        vec![
            (
                "sql".to_string(),
                "attempted".to_string(),
                CREATE_CLICKS.to_string()
            ),
            (
                "sql".to_string(),
                "ok".to_string(),
                CREATE_CLICKS.to_string()
            )
        ],
        "a statement that commits records attempted, then ok"
    );
    let manifest = ravel_pqtable::resolve::newest(store.as_ref(), &tenant_hash, "clicks")
        .await
        .expect("resolve")
        .expect("the manifest exists");
    assert_eq!(
        manifest.created_by, "acme",
        "the creator is the principal's tenant"
    );
    let (status, value) = post_json(&app, "plain-token", "SELECT count(*) FROM clicks").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["data"]["rows"], serde_json::json!([[4]]), "{value}");
    assert_eq!(
        sink.take().len(),
        1,
        "the SELECT is audited by the query path"
    );

    // (4) DROP TABLE: dropped, and the name is then an unknown table.
    let (status, value) = post_json(&app, "ddl-token", "DROP TABLE clicks").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["data"]["outcome"], "dropped", "{value}");
    assert_eq!(value["data"]["table"], "clicks", "{value}");
    assert_eq!(value["data"]["version"], 2, "{value}");
    assert_eq!(
        sink.take(),
        vec![
            (
                "sql".to_string(),
                "attempted".to_string(),
                "DROP TABLE clicks".to_string()
            ),
            (
                "sql".to_string(),
                "ok".to_string(),
                "DROP TABLE clicks".to_string()
            )
        ],
        "a statement that commits records attempted, then ok"
    );
    let (status, value) = post_json(&app, "plain-token", "SELECT count(*) FROM clicks").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}");
    let (never_status, never_value) =
        post_json(&app, "plain-token", "SELECT count(*) FROM never_created").await;
    assert_eq!(
        (status, &value["error"]),
        (never_status, &never_value["error"]),
        "a dropped table fails exactly as a table that never existed"
    );
    assert_eq!(
        sink.take().len(),
        2,
        "both SELECTs are audited by the query path"
    );
}

/// Fixture shared by the attempted/outcome audit-ordering tests below: a
/// grant over `s3://lake/data/clicks/` and the Parquet file it admits, so
/// `CREATE_CLICKS` reaches the executor and commits.
async fn ddl_grant_and_lake_fixture(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &ravel_types::TenantHash,
) -> Arc<dyn ObjectStoreBackend> {
    ravel_pqtable::grants::add(
        store,
        tenant_hash,
        "lake",
        "s3://lake/data",
        "test",
        &ravel_pqtable::clock::FixedClock::new(NOW_NS),
    )
    .await
    .expect("grant");
    let lake: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    lake.put(
        "data/clicks/part-0.parquet",
        lake_parquet_file(&[1, 2, 3, 4]),
        PutOptions::default(),
    )
    .await
    .expect("put the Parquet file");
    lake
}

/// A sink that stamps every submission with the issuing store's own call
/// count at that instant, to pin ordering: the `attempted` record must be
/// submitted before the statement's own store calls, and the outcome record
/// after them (ADR-2040's HTTP DDL amendment).
struct OrderingAuditSink {
    store: Arc<ravel_object_store::instrument::InstrumentedStore<MemoryStore>>,
    stamps: std::sync::Mutex<Vec<(String, u64)>>,
}

impl OrderingAuditSink {
    fn new(store: Arc<ravel_object_store::instrument::InstrumentedStore<MemoryStore>>) -> Self {
        Self {
            store,
            stamps: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// `(query.status, store calls served so far)` for every submission, in
    /// submission order.
    fn take(&self) -> Vec<(String, u64)> {
        std::mem::take(&mut *self.stamps.lock().expect("lock"))
    }
}

#[async_trait::async_trait]
impl ravel_maintain::QueryAuditSink for OrderingAuditSink {
    async fn submit(&self, event: ravel_maintain::AuditEvent) -> ravel_maintain::Result<()> {
        let status = event
            .attrs
            .iter()
            .find_map(|(k, v)| match v {
                AttrValue::Str(s) if k == "query.status" => Some(s.clone()),
                _ => None,
            })
            .unwrap_or_else(|| panic!("audit event has no query.status attr"));
        self.stamps
            .lock()
            .expect("lock")
            .push((status, store_calls(&self.store)));
        Ok(())
    }
}

/// ADR-2040's HTTP DDL amendment: the `attempted` record is submitted and
/// awaited before anything is read or written, and the outcome record after
/// the statement's own store calls. Pinned by the store's own call counter at
/// the instant each record is submitted, not merely by the two records'
/// relative order (which a sink that buffers out of order could satisfy
/// without the underlying guarantee holding).
#[tokio::test]
async fn a_ddl_statement_records_attempted_before_it_runs_and_its_outcome_after() {
    use ravel_object_store::instrument::InstrumentedStore;

    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let tenant = TenantId::new("acme".to_string());
    let tenant_hash = tenant.hash();
    let lake = ddl_grant_and_lake_fixture(store.as_ref(), &tenant_hash).await;

    let ravel_store: Arc<dyn ObjectStoreBackend> = store.clone();
    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&ravel_store),
        Some(Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            lake,
        )]))) as Arc<dyn ravel_sql::ExternalStores>),
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let sink = Arc::new(OrderingAuditSink::new(store.clone()));
    let app = build_router_principals(
        ravel_store,
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant,
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        sink.clone(),
        Some(sources),
    );

    // The fixture's own grant write and the router's startup calls are
    // counted too; only calls made after this point belong to the request.
    let before_request = store_calls(&store);
    let (status, value) = post_json(&app, "ddl-token", CREATE_CLICKS).await;
    assert_eq!(status, StatusCode::OK, "{value}");

    let stamps = sink.take();
    assert_eq!(
        stamps.len(),
        2,
        "attempted and outcome, nothing else: {stamps:?}"
    );
    assert_eq!(stamps[0].0, "attempted");
    assert_eq!(stamps[1].0, "ok");
    assert_eq!(
        stamps[0].1, before_request,
        "the attempted record is submitted before any store call, grants \
         read included: {stamps:?}, {before_request} calls before the request"
    );
    assert!(
        stamps[1].1 > stamps[0].1,
        "the outcome record is submitted after the statement's own store \
         calls: {stamps:?}"
    );
}

/// A `/metrics` router rendering `query_accounting`, the handle the SQL
/// router under test records into.
fn ddl_metrics_router(
    store: Arc<dyn ObjectStoreBackend>,
    query_accounting: Arc<ravel_server::metrics::QueryAccountingMetrics>,
) -> Router {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    ravel_server::metrics::router(ravel_server::metrics::MetricsState {
        mode: ravel_server::Mode::All,
        store_metrics: Arc::new(ravel_object_store::StoreMetrics::default()),
        ingest_router: None,
        log_ingest_router: None,
        span_ingest_router: None,
        catalog,
        tenant_discovery: None,
        maintenance_safety: None,
        maintenance_ownership: None,
        maintain_clock: Default::default(),
        merge_memory: None,
        scrub: None,
        cache_metrics: None,
        cache_disk_metrics: None,
        catalog_cache_metrics: None,
        catalog_cache_disk_metrics: None,
        admission: Arc::new(ravel_ingest::AdmissionController::new(
            Arc::new(ravel_ingest::SystemClock),
            ravel_ingest::AdmissionLimits::default(),
        )),
        reconcile_cycle: Arc::new(
            ravel_server::admission_reconcile::ReconcileCycleMetrics::default(),
        ),
        metrics_tenant_labels: false,
        query_accounting,
        metrics_tenant_allowlist: Arc::new(std::collections::HashSet::new()),
        ingest_buffer_peaks: Default::default(),
        ingest_buffer_budget: ravel_ingest::IngestByteBudget::shared(
            ravel_ingest::IngestByteBudgetLimit::Unlimited,
        ),
        ingest_concurrency: ravel_server::ingest_concurrency::IngestConcurrencyController::shared(
            ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(1024),
        ),
        distrib: None,
        #[cfg(feature = "flight-sql")]
        sql_slice_rejects: None,
        #[cfg(feature = "flight-sql")]
        sql_slice_tls_dials: None,
        #[cfg(feature = "agents")]
        agents: None,
        durable_auth: None,
        ingest_byte_metrics: Arc::new(ravel_server::ingest_byte_metrics::IngestByteMetrics::new()),
        normalize_reject_metrics: Arc::new(
            ravel_server::normalize_reject_metrics::NormalizeRejectMetrics::new(),
        ),
        metadata_cache: None,
        cache: None,
        cache_max_bytes: 0,
        catalog_cache_max_bytes: 0,
        audit_pipeline: None,
        process_memory_budget: Arc::new(ravel_memory::MemoryBudget::unlimited()),
        process_memory_budget_is_fallback: false,
        cpu_gates: ravel_server::cpu_gates::CpuGates::new(Default::default()),
        can_fold: true,
        fold_loop: Default::default(),
        refold: Default::default(),
        heartbeat: ravel_server::health_listener::Heartbeat::new(Arc::new(
            ravel_ingest::SystemClock,
        )),
        decoded_cache: None,
    })
}

async fn scrape_metrics(app: &Router) -> String {
    let request = Request::builder()
        .method("GET")
        .uri("/metrics")
        .body(Body::empty())
        .expect("build request");
    let response = app.clone().oneshot(request).await.expect("oneshot");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    String::from_utf8(bytes.to_vec()).expect("utf8 metrics")
}

/// The value of the one sample line `series` names in `scrape`, or `None`
/// when no line does; more than one matching line is a failure.
fn series_value(scrape: &str, series: &str) -> Option<u64> {
    let prefix = format!("{series} ");
    let values: Vec<u64> = scrape
        .lines()
        .filter_map(|line| line.strip_prefix(prefix.as_str()))
        .map(|value| value.parse().expect("integer sample"))
        .collect();
    assert!(
        values.len() <= 1,
        "{series} rendered {} times",
        values.len()
    );
    values.first().copied()
}

/// How far one statement moved `series`: the after-scrape sample must be
/// present exactly once; an absent before-sample is zero.
fn series_delta(before: &str, after: &str, series: &str) -> u64 {
    let after_value =
        series_value(after, series).unwrap_or_else(|| panic!("{series} missing:\n{after}"));
    after_value - series_value(before, series).unwrap_or(0)
}

/// Every `ravel_query_*` line of a scrape, headers included.
fn query_family_lines(scrape: &str) -> Vec<&str> {
    scrape
        .lines()
        .filter(|line| {
            line.starts_with("ravel_query_")
                || line.starts_with("# HELP ravel_query_")
                || line.starts_with("# TYPE ravel_query_")
        })
        .collect()
}

const DDL_PHASES: [&str; 4] = ["grant", "probe", "snapshot", "write"];

/// Each statement moves `ravel_sql_ddl_statements_total` by one under its
/// kind and outcome, `ravel_sql_ddl_store_requests_total` per op by exactly
/// the requests both stores served, and `ravel_sql_ddl_store_bytes_total` by
/// exactly their GET bytes (issue #2374). A statement refused for the `ddl`
/// capability counts as `error` and moves no request or byte. No
/// `ravel_query_*` line changes.
#[tokio::test]
async fn ddl_statements_move_the_ddl_families_by_their_exact_cost_and_no_query_family() {
    use ravel_object_store::instrument::{InstrumentedStore, StoreOp};

    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let tenant = TenantId::new("acme".to_string());
    ravel_pqtable::grants::add(
        store.as_ref(),
        &tenant.hash(),
        "lake",
        "s3://lake/data",
        "test",
        &ravel_pqtable::clock::FixedClock::new(NOW_NS),
    )
    .await
    .expect("grant");
    let lake = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    lake.put(
        "data/clicks/part-0.parquet",
        lake_parquet_file(&[1, 2, 3, 4]),
        PutOptions::default(),
    )
    .await
    .expect("put the Parquet file");

    let ravel_store: Arc<dyn ObjectStoreBackend> = store.clone();
    let lake_store: Arc<dyn ObjectStoreBackend> = lake.clone();
    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&ravel_store),
        Some(Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            lake_store,
        )]))) as Arc<dyn ravel_sql::ExternalStores>),
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let query_accounting = Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
        std::collections::HashSet::new(),
    ));
    let app = build_router_accounted(
        Arc::clone(&ravel_store),
        HashMap::from([
            (
                "ddl-token".to_string(),
                Principal {
                    tenant: tenant.clone(),
                    ddl: true,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            ),
            (
                "read-token".to_string(),
                Principal {
                    tenant,
                    ddl: false,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            ),
        ]),
        Arc::new(ravel_maintain::NoopQueryAuditSink),
        Some(sources),
        Arc::clone(&query_accounting),
    );
    let metrics = ddl_metrics_router(Arc::new(MemoryStore::new()), query_accounting);

    // A query first, so the `ravel_query_*` comparison below compares
    // populated rows rather than two empty families.
    let (status, value) = post_json(&app, "read-token", "SELECT 1").await;
    assert_eq!(status, StatusCode::OK, "{value}");

    // Per op, requests and GET bytes served by both stores so far.
    let served = || {
        let ravel = store.metrics().snapshot();
        let lake = lake.metrics().snapshot();
        let calls = StoreOp::ALL.map(|op| ravel.op(op).calls + lake.op(op).calls);
        let get_bytes = ravel.op(StoreOp::Get).bytes + lake.op(StoreOp::Get).bytes;
        (calls, get_bytes)
    };
    let requests = |phase: &str, op: StoreOp| {
        format!(
            "ravel_sql_ddl_store_requests_total{{mode=\"all\",tenant_hash=\"other\",\
             phase=\"{phase}\",op=\"{}\"}}",
            op.name()
        )
    };
    let bytes = |phase: &str| {
        format!(
            "ravel_sql_ddl_store_bytes_total{{mode=\"all\",tenant_hash=\"other\",phase=\"{phase}\"}}"
        )
    };
    let statements = |kind: &str, outcome: &str| {
        format!(
            "ravel_sql_ddl_statements_total{{mode=\"all\",tenant_hash=\"other\",\
             kind=\"{kind}\",outcome=\"{outcome}\"}}"
        )
    };

    let first = scrape_metrics(&metrics).await;
    assert!(
        query_family_lines(&first)
            .iter()
            .any(|line| line.starts_with("ravel_query_queries_total{")),
        "the SELECT must have populated ravel_query_*:\n{first}"
    );
    let mut before = first.clone();
    for (token, sql, kind, outcome, http) in [
        (
            "ddl-token",
            CREATE_CLICKS,
            "create",
            "created",
            StatusCode::OK,
        ),
        (
            "ddl-token",
            "DROP TABLE clicks",
            "drop",
            "dropped",
            StatusCode::OK,
        ),
        (
            "read-token",
            "DROP TABLE clicks",
            "drop",
            "error",
            StatusCode::FORBIDDEN,
        ),
    ] {
        let (calls_before, get_bytes_before) = served();
        let (status, value) = post_json(&app, token, sql).await;
        assert_eq!(status, http, "{sql}: {value}");
        let (calls_after, get_bytes_after) = served();
        let after = scrape_metrics(&metrics).await;

        assert_eq!(
            series_delta(&before, &after, &statements(kind, outcome)),
            1,
            "{sql}"
        );
        for op in StoreOp::ALL {
            let moved: u64 = DDL_PHASES
                .iter()
                .map(|phase| series_delta(&before, &after, &requests(phase, op)))
                .sum();
            assert_eq!(
                moved,
                calls_after[op.index()] - calls_before[op.index()],
                "{sql}: {} requests summed over phases against what the stores served",
                op.name()
            );
        }
        let moved_bytes: u64 = DDL_PHASES
            .iter()
            .map(|phase| series_delta(&before, &after, &bytes(phase)))
            .sum();
        assert_eq!(moved_bytes, get_bytes_after - get_bytes_before, "{sql}");

        // Pinned per phase: the grants read is one GET, and the manifest write
        // of a CREATE is one PUT after two LISTs (the existence check and the
        // writer's resolve), each figure the ravel-sql cost tests measure.
        if outcome == "created" {
            assert_eq!(
                series_delta(&before, &after, &requests("grant", StoreOp::Get)),
                1
            );
            assert_eq!(
                series_delta(&before, &after, &requests("write", StoreOp::Put)),
                1
            );
            assert_eq!(
                series_delta(&before, &after, &requests("write", StoreOp::List)),
                2
            );
            assert!(series_delta(&before, &after, &bytes("snapshot")) > 0);
        }
        if outcome == "error" {
            assert_eq!(
                calls_after, calls_before,
                "a refused statement reads nothing"
            );
        }

        assert_eq!(
            query_family_lines(&after),
            query_family_lines(&first),
            "{sql} must leave every ravel_query_* line unchanged"
        );
        before = after;
    }
}

/// A submission failure on the `attempted` record (today's 503
/// `unavailable`) refuses the statement before it touches the store: no
/// grants read, no manifest.
#[tokio::test]
async fn a_failed_attempted_record_refuses_before_any_store_call() {
    use ravel_object_store::instrument::InstrumentedStore;

    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let tenant = TenantId::new("acme".to_string());
    let tenant_hash = tenant.hash();
    let lake = ddl_grant_and_lake_fixture(store.as_ref(), &tenant_hash).await;

    let ravel_store: Arc<dyn ObjectStoreBackend> = store.clone();
    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&ravel_store),
        Some(Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            lake,
        )]))) as Arc<dyn ravel_sql::ExternalStores>),
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let sink = Arc::new(FailingAuditSink::new(1));
    let app = build_router_principals(
        ravel_store,
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant,
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        sink.clone(),
        Some(sources),
    );

    let calls_before = store_calls(&store);
    let (status, value) = post_json(&app, "ddl-token", CREATE_CLICKS).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    assert_eq!(value["errorType"], "unavailable", "{value}");
    assert_eq!(
        store_calls(&store) - calls_before,
        0,
        "a failed attempted submission must refuse before any store call, \
         grants read included"
    );
    assert_eq!(
        sink.take(),
        Vec::<(String, String, String)>::new(),
        "the failed submission leaves nothing durable"
    );
}

/// Sends `CREATE_CLICKS` through `ddl_app` and checks it is refused with 503
/// `unavailable`, after a `SELECT` through `read_app` has populated
/// `ravel_query_*`; both routers record into `query_accounting`. The refusal
/// moves `ravel_sql_ddl_statements_total{kind="create",outcome="error"}` by
/// exactly one, adds nothing to any `ravel_sql_ddl_store_*` sample, and leaves
/// every `ravel_query_*` line unchanged.
async fn assert_refused_ddl_counts_one_error(
    ddl_app: &Router,
    read_app: &Router,
    query_accounting: Arc<ravel_server::metrics::QueryAccountingMetrics>,
) {
    let metrics = ddl_metrics_router(Arc::new(MemoryStore::new()), query_accounting);
    let (status, value) = post_json(read_app, "read-token", "SELECT 1").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let before = scrape_metrics(&metrics).await;
    assert!(
        query_family_lines(&before)
            .iter()
            .any(|line| line.starts_with("ravel_query_queries_total{")),
        "the SELECT must have populated ravel_query_*:\n{before}"
    );

    let (status, value) = post_json(ddl_app, "ddl-token", CREATE_CLICKS).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    assert_eq!(value["errorType"], "unavailable", "{value}");
    let after = scrape_metrics(&metrics).await;

    assert_eq!(
        series_delta(
            &before,
            &after,
            "ravel_sql_ddl_statements_total{mode=\"all\",tenant_hash=\"other\",\
             kind=\"create\",outcome=\"error\"}"
        ),
        1
    );
    let ddl_store_total = |scrape: &str| -> u64 {
        scrape
            .lines()
            .filter(|line| line.starts_with("ravel_sql_ddl_store_"))
            .map(|line| {
                line.rsplit(' ')
                    .next()
                    .and_then(|value| value.parse::<u64>().ok())
                    .expect("integer sample")
            })
            .sum()
    };
    assert_eq!(
        ddl_store_total(&after),
        ddl_store_total(&before),
        "a refused statement carries zero cost"
    );
    assert_eq!(
        query_family_lines(&after),
        query_family_lines(&before),
        "a refused statement must leave every ravel_query_* line unchanged"
    );
}

/// A failed `attempted` submission refuses the statement and counts it once
/// as `error` with zero cost, outside the `ravel_query_*` family.
#[tokio::test]
async fn a_failed_attempted_record_counts_one_ddl_error_and_no_query() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let query_accounting = Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
        std::collections::HashSet::new(),
    ));
    let sink = Arc::new(FailingAuditSink::new(1));
    let ddl_app = build_router_accounted(
        Arc::clone(&store),
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant: tenant.clone(),
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        sink.clone(),
        None,
        Arc::clone(&query_accounting),
    );
    let read_app = build_router_accounted(
        store,
        HashMap::from([(
            "read-token".to_string(),
            Principal {
                tenant,
                ddl: false,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        Arc::new(ravel_maintain::NoopQueryAuditSink),
        None,
        Arc::clone(&query_accounting),
    );

    assert_refused_ddl_counts_one_error(&ddl_app, &read_app, query_accounting).await;
    assert_eq!(
        sink.calls.load(Ordering::SeqCst),
        1,
        "the attempted submission is the only one, and it failed"
    );
    assert_eq!(sink.take(), Vec::<(String, String, String)>::new());
}

/// A statement refused by admission inside the spawned DDL task counts once
/// as `error` with zero cost, outside the `ravel_query_*` family. A
/// `Bounded(0)` limit refuses every admission.
#[tokio::test]
async fn an_admission_refusal_counts_one_ddl_error_and_no_query() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let query_accounting = Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
        std::collections::HashSet::new(),
    ));
    let sink = Arc::new(RecordingAuditSink::default());
    let ddl_app = build_router_admitted(
        Arc::clone(&store),
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant: tenant.clone(),
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        sink.clone(),
        None,
        Arc::clone(&query_accounting),
        ravel_query::QueryConcurrencyLimit::Bounded(0),
    );
    let read_app = build_router_accounted(
        store,
        HashMap::from([(
            "read-token".to_string(),
            Principal {
                tenant,
                ddl: false,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        Arc::new(ravel_maintain::NoopQueryAuditSink),
        None,
        Arc::clone(&query_accounting),
    );

    assert_refused_ddl_counts_one_error(&ddl_app, &read_app, query_accounting).await;
    let statuses: Vec<String> = sink
        .take()
        .into_iter()
        .map(|(_, status, _)| status)
        .collect();
    assert_eq!(
        statuses,
        vec!["attempted".to_string(), "error".to_string()],
        "the refusal comes after the attempted record, inside the task"
    );
}

/// A DDL statement that failed records how it ended, the refusal when it was
/// refused, and what it read as one total: nothing for one refused
/// before it ran. It carries no window, and none of the three query budgets
/// applies to it, so `budgets.enforced` is absent and not named unknown. The
/// `attempted` record before it says none of that.
///
/// FLIP: `None` for the budgets in `failed_ddl_receipt` names them unknown; a
/// window basis with a window puts the statement's clock on the record.
/// FLIP: a default receipt in `run_ddl` (`src/sql.rs`), for the capability
/// refusal or for the outcome record of the spawned task, leaves that
/// statement's record with no outcome.
#[tokio::test]
async fn a_failed_ddl_statement_records_why() {
    use ravel_object_store::instrument::{InstrumentedStore, StoreOp};

    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let tenant = TenantId::new("acme".to_string());
    let lake = ddl_grant_and_lake_fixture(store.as_ref(), &tenant.hash()).await;
    let principal = |ddl| Principal {
        tenant: tenant.clone(),
        ddl,
        ipcrypt: false,
        agents: false,
        agents_worker: false,
        agents_admin: false,
        subject: None,
    };
    let sink = Arc::new(RecordingAuditSink::default());
    let app = |limit| {
        let ravel_store: Arc<dyn ObjectStoreBackend> = store.clone();
        let sources = ravel_sql::ParquetSources::new(
            Arc::clone(&ravel_store),
            Some(Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
                "lake".to_string(),
                Arc::clone(&lake),
            )]))) as Arc<dyn ravel_sql::ExternalStores>),
            Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
            None,
            ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
        );
        build_router_admitted(
            ravel_store,
            HashMap::from([
                ("plain-token".to_string(), principal(false)),
                ("ddl-token".to_string(), principal(true)),
            ]),
            sink.clone(),
            Some(sources),
            Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
                std::collections::HashSet::new(),
            )),
            limit,
        )
    };
    let open = ravel_query::QueryConcurrencyLimit::Unlimited;
    let full = ravel_query::QueryConcurrencyLimit::Bounded(0);
    const NOTHING: &str = "get=0,list=0,head=0,wire_bytes=0";
    const GRANTS_READ: &str = "get=1,list=1,head=0,wire_bytes=58";

    for (token, limit, statement, outcome, refusal, total) in [
        (
            "plain-token",
            open,
            CREATE_CLICKS,
            "refused",
            Some("capability"),
            NOTHING,
        ),
        (
            "ddl-token",
            full,
            CREATE_CLICKS,
            "refused",
            Some("admission"),
            NOTHING,
        ),
        (
            "ddl-token",
            open,
            CREATE_OUTSIDE_GRANT,
            "error",
            None,
            GRANTS_READ,
        ),
    ] {
        let gets = || store.metrics().snapshot().op(StoreOp::Get).calls;
        let gets_before = gets();
        let (status, value) = post_json(&app(limit), token, statement).await;
        assert!(status.as_u16() >= 400, "{value}");

        let events = std::mem::take(&mut *sink.events.lock().expect("lock"));
        let attr = |event: &ravel_maintain::AuditEvent, key: &str| -> Option<String> {
            event.attrs.iter().find_map(|(k, v)| match v {
                AttrValue::Str(s) if k == key => Some(s.clone()),
                _ => None,
            })
        };
        let (last, earlier) = events.split_last().expect("a record");
        for event in earlier {
            assert_eq!(attr(event, "query.status").as_deref(), Some("attempted"));
            assert_eq!(attr(event, "query.outcome"), None);
        }
        assert_eq!(attr(last, "query.status").as_deref(), Some("error"));
        assert_eq!(attr(last, "query.outcome").as_deref(), Some(outcome));
        assert_eq!(attr(last, "query.refusal").as_deref(), refusal);
        assert_eq!(attr(last, "query.result.state").as_deref(), Some("none"));
        assert_eq!(attr(last, "query.cost.basis").as_deref(), Some("pooled"));
        assert_eq!(attr(last, "query.cost.total").as_deref(), Some(total));
        let recorded_gets = total
            .strip_prefix("get=")
            .and_then(|rest| rest.split(',').next())
            .expect("a GET figure");
        assert_eq!(recorded_gets, (gets() - gets_before).to_string());
        for absent in [
            "query.window_start_ns",
            "query.window_end_ns",
            "query.budgets.enforced",
        ] {
            assert_eq!(attr(last, absent), None, "{absent}");
        }
        assert_eq!(
            attr(last, "query.receipt.unknown").as_deref(),
            Some(
                "budgets.exceeded,budgets.report,coverage,erasure.count,\
                 erasure.digest,fingerprint,objects.count,objects.digest,objects.tables,\
                 result.key_id,strategy,strategy.count_index"
            )
        );
    }
}

/// A submission failure on the outcome record, after the statement already
/// committed, never fails the response: the statement is already on record.
/// The client instead sees a `warnings` entry naming the gap.
#[tokio::test]
async fn a_failed_outcome_record_does_not_fail_an_applied_statement() {
    use ravel_object_store::instrument::InstrumentedStore;

    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let tenant = TenantId::new("acme".to_string());
    let tenant_hash = tenant.hash();
    let lake = ddl_grant_and_lake_fixture(store.as_ref(), &tenant_hash).await;

    let ravel_store: Arc<dyn ObjectStoreBackend> = store.clone();
    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&ravel_store),
        Some(Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            lake,
        )]))) as Arc<dyn ravel_sql::ExternalStores>),
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let sink = Arc::new(FailingAuditSink::new(2));
    let app = build_router_principals(
        ravel_store,
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant: tenant.clone(),
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        sink.clone(),
        Some(sources),
    );

    let (status, value) = post_json(&app, "ddl-token", CREATE_CLICKS).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["data"]["outcome"], "created", "{value}");
    let warnings = value["warnings"]
        .as_array()
        .unwrap_or_else(|| panic!("a failed outcome submission must warn: {value}"));
    assert_eq!(warnings.len(), 1, "{value}");
    assert!(
        warnings[0]
            .as_str()
            .expect("warning is a string")
            .contains("not made durable"),
        "{value}"
    );
    // The statement itself is on record despite the outcome submission's
    // failure: the manifest exists.
    let manifest = ravel_pqtable::resolve::newest(store.as_ref(), &tenant_hash, "clicks")
        .await
        .expect("resolve")
        .expect("the manifest exists even though the outcome audit failed");
    assert_eq!(manifest.created_by, "acme");
    assert_eq!(
        sink.take(),
        vec![(
            "sql".to_string(),
            "attempted".to_string(),
            CREATE_CLICKS.to_string()
        )],
        "only the attempted record is durable; the outcome submission failed"
    );
}

/// A client disconnect (the request future dropped mid-flight) never cancels
/// a DDL already handed to the executor: the outcome-audit-and-execute work
/// runs in a `tokio::spawn`'d task the dropped future cannot reach. A
/// `FaultStore` gate holds the manifest PUT open; the test aborts the request
/// task while it is held, releases the gate, and confirms the manifest and
/// its outcome audit still land.
#[tokio::test]
async fn a_client_disconnect_does_not_cancel_a_ddl_in_flight() {
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::default()));
    let tenant = TenantId::new("acme".to_string());
    let tenant_hash = tenant.hash();
    let lake = ddl_grant_and_lake_fixture(fault.as_ref(), &tenant_hash).await;

    let gate = fault.hold(Op::Put, Some(".pqm".to_string()), Occurrence::Always);
    let store: Arc<dyn ObjectStoreBackend> = fault;

    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&store),
        Some(Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            lake,
        )]))) as Arc<dyn ravel_sql::ExternalStores>),
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let sink = Arc::new(RecordingAuditSink::default());
    let app = build_router_principals(
        store.clone(),
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant,
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        sink.clone(),
        Some(sources),
    );

    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer ddl-token")
        .body(Body::from(body(CREATE_CLICKS)))
        .expect("build request");

    let task = tokio::spawn(async move { app.oneshot(request).await });

    tokio::time::timeout(Duration::from_secs(30), gate.wait_until_held(1))
        .await
        .expect(
            "CREATE must reach a held manifest PUT; if it no longer issues \
             one, this test's premise is stale",
        );

    // Abort: drops the whole request future, including its wait on the
    // spawned DDL task's JoinHandle, exactly as a client disconnect would.
    task.abort();
    let joined = task.await;
    assert!(
        joined.is_err() && joined.unwrap_err().is_cancelled(),
        "the request future must have been aborted, not completed"
    );

    // Let the manifest PUT proceed. The DDL task is independent of the
    // aborted request future and keeps running to completion.
    for id in gate.held() {
        gate.release(id);
    }

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if ravel_pqtable::resolve::newest(store.as_ref(), &tenant_hash, "clicks")
                .await
                .expect("resolve")
                .is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the manifest must appear even though the client disconnected");

    assert_eq!(
        sink.take(),
        vec![
            (
                "sql".to_string(),
                "attempted".to_string(),
                CREATE_CLICKS.to_string()
            ),
            (
                "sql".to_string(),
                "ok".to_string(),
                CREATE_CLICKS.to_string()
            )
        ],
        "the spawned task finishes and audits its outcome even though the \
         client that issued it disconnected"
    );
}

/// A plain `CREATE` on a table that exists is 409, a plain `DROP` of one that
/// does not is 404, and `IF NOT EXISTS` over an existing table is a 200
/// `noop`: the three outcomes the DDL core distinguishes reach the client as
/// distinct statuses with a stable `errorType`.
#[tokio::test]
async fn ddl_conflict_not_found_and_noop_have_their_own_statuses() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let lake: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    ravel_pqtable::grants::add(
        store.as_ref(),
        &tenant.hash(),
        "lake",
        "s3://lake/data",
        "test",
        &ravel_pqtable::clock::FixedClock::new(NOW_NS),
    )
    .await
    .expect("grant");
    lake.put(
        "data/clicks/part-0.parquet",
        lake_parquet_file(&[1]),
        PutOptions::default(),
    )
    .await
    .expect("put the Parquet file");
    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&store),
        Some(Arc::new(ravel_sql::ExternalStoreMap::new(HashMap::from([(
            "lake".to_string(),
            lake,
        )]))) as Arc<dyn ravel_sql::ExternalStores>),
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let app = build_router_principals(
        store,
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant,
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        Arc::new(ravel_maintain::NoopQueryAuditSink),
        Some(sources),
    );

    let (status, value) = post_json(&app, "ddl-token", "DROP TABLE clicks").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{value}");
    assert_eq!(value["errorType"], "not_found", "{value}");

    let (status, value) = post_json(&app, "ddl-token", CREATE_CLICKS).await;
    assert_eq!(status, StatusCode::OK, "{value}");

    let (status, value) = post_json(&app, "ddl-token", CREATE_CLICKS).await;
    assert_eq!(status, StatusCode::CONFLICT, "{value}");
    assert_eq!(value["errorType"], "conflict", "{value}");

    let (status, value) = post_json(
        &app,
        "ddl-token",
        "CREATE EXTERNAL TABLE IF NOT EXISTS clicks STORED AS PARQUET \
         LOCATION 's3://lake/data/clicks/'",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["data"]["outcome"], "noop", "{value}");
    assert_eq!(value["data"]["table"], "clicks", "{value}");
}

/// A DDL statement answers JSON even when the caller asks for Arrow IPC: its
/// outcome has no rows to stream.
#[tokio::test]
async fn a_ddl_outcome_is_json_even_when_arrow_is_accepted() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let sources = ravel_sql::ParquetSources::new(
        Arc::clone(&store),
        None,
        Arc::new(ravel_query::GetLimiter::new(8).expect("limiter")),
        None,
        ravel_sql::DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let app = build_router_principals(
        store,
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant: TenantId::new("acme".to_string()),
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        Arc::new(ravel_maintain::NoopQueryAuditSink),
        Some(sources),
    );
    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer ddl-token")
        .header(header::ACCEPT, ARROW_STREAM_MEDIA_TYPE)
        .body(Body::from(body("DROP TABLE IF EXISTS clicks")))
        .expect("build request");
    let response = app.oneshot(request).await.expect("oneshot is infallible");
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .expect("content type")
        .to_str()
        .expect("ascii")
        .to_string();
    assert!(
        content_type.starts_with("application/json"),
        "{content_type}"
    );
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let value: Value = serde_json::from_slice(&bytes).expect("a JSON body");
    assert_eq!(value["data"]["outcome"], "noop", "{value}");
    assert_eq!(value["data"]["table"], "clicks", "{value}");
}

/// The capability changes nothing for a query: the same SELECT returns the
/// same rows for a `;ddl` token and for a plain one.
#[tokio::test]
async fn a_select_is_the_same_with_and_without_the_ddl_capability() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    let app = build_router_principals(
        store,
        HashMap::from([
            (
                "plain-token".to_string(),
                Principal {
                    tenant: tenant.clone(),
                    ddl: false,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            ),
            (
                "ddl-token".to_string(),
                Principal {
                    tenant,
                    ddl: true,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            ),
        ]),
        Arc::new(ravel_maintain::NoopQueryAuditSink),
        None,
    );

    let mut answers = Vec::new();
    for token in ["plain-token", "ddl-token"] {
        let (status, value) =
            post_json(&app, token, "SELECT ts, value FROM samples ORDER BY ts").await;
        assert_eq!(status, StatusCode::OK, "{token}: {value}");
        answers.push(value["data"]["rows"].clone());
    }
    assert_eq!(answers[0], serde_json::json!([[100, 1.0], [200, 2.5]]));
    assert_eq!(answers[0], answers[1]);
}

// ---------------------------------------------------------------------------
// Happy paths
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_select_returns_json_rows() {
    let app = one_tenant_app("m", &[(100, 1.0), (200, 2.5)]).await;
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts, value FROM samples ORDER BY ts",
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], serde_json::json!(100));
    assert_eq!(rows[0][1], serde_json::json!(1.0));
    assert_eq!(rows[1][1], serde_json::json!(2.5));
}

/// Issue #3838: an integer `sum` whose exact total does not fit `Int64` is a
/// 422 naming the aggregate and its result type, not a 200 carrying a wrapped
/// total. Two samples of `2^62` sum to `2^63`, one past `i64::MAX`; halving
/// each sample shows the same data still sums when the total fits.
#[tokio::test]
async fn an_overflowing_integer_sum_is_a_422_not_a_wrapped_total() {
    const TWO_POW_62: f64 = 4_611_686_018_427_387_904.0;
    let app = one_tenant_app("m", &[(100, TWO_POW_62), (200, TWO_POW_62)]).await;

    for sql in [
        "SELECT sum(CAST(value AS BIGINT)) FROM samples",
        "SELECT series_id, sum(CAST(value AS BIGINT)) FROM samples GROUP BY series_id",
    ] {
        let (status, value) = post_json(&app, "acme-token", sql).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{sql}: {value}");
        assert_eq!(value["status"], "error", "{value}");
        assert_eq!(value["errorType"], "execution", "{value}");
        assert_eq!(
            value["error"],
            "aggregate sum overflowed its Int64 result type: the exact integer total is out \
             of range, and no wrapped value is returned; cast the argument to DOUBLE for an \
             approximate sum",
            "{sql}: {value}"
        );
    }

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT sum(CAST(value AS BIGINT) / 2) FROM samples",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(
        value["data"]["rows"][0][0],
        serde_json::json!(4_611_686_018_427_387_904_i64),
        "{value}"
    );
}

/// `/api/v1/sql`'s JSON response is the one shipping surface for the
/// per-phase accounting and I/O shape issue #1367 adds
/// (`ravel_sql::stats_json::phase_costs_json`/`io_shape_json`, wired in by
/// `services/ravel-server/src/sql.rs`'s two `map.insert` calls): nothing
/// below this test asserted that the two JSON keys actually reach a client,
/// only that the ravel-sql crate boundary produces the right shape
/// internally. `one_tenant_app`'s single segment is never folded, so
/// `Snapshot::segments_pruned` is 0 and the unfiltered scan below classifies
/// as `exhaustive_scan`, not `selective_indexed` -- the specific string this
/// query must produce, not merely a string.
#[tokio::test]
async fn sql_response_carries_phase_and_io_shape_stats() {
    let app = one_tenant_app("m", &[(100, 1.0), (200, 2.5)]).await;
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts, value FROM samples ORDER BY ts",
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{value}");
    let phases = value["stats"]["phases"].as_array().expect("phases array");
    let names: Vec<&str> = phases
        .iter()
        .map(|p| p["phase"].as_str().expect("phase name"))
        .collect();
    assert_eq!(
        names,
        ["resolve", "plan", "probe", "scan", "keyIndex", "fetch"],
        "{value}"
    );
    assert_eq!(
        value["stats"]["io"]["planClass"], "exhaustive_scan",
        "{value}"
    );
}

/// An audit sink that holds every submission for [`SLOW_AUDIT`] before
/// accepting it, so the time a request spends awaiting its audit is known
/// from below.
struct SlowAuditSink;

const SLOW_AUDIT: Duration = Duration::from_millis(60);

#[async_trait::async_trait]
impl ravel_maintain::QueryAuditSink for SlowAuditSink {
    async fn submit(&self, _event: ravel_maintain::AuditEvent) -> ravel_maintain::Result<()> {
        tokio::time::sleep(SLOW_AUDIT).await;
        Ok(())
    }
}

/// The object under `stats.<name>`, checked to hold exactly `expected` keys,
/// each spelled exactly once in the raw response bytes (a duplicated key
/// would parse to one entry and pass a key-set check alone).
fn stats_object<'a>(raw: &[u8], value: &'a Value, name: &str, expected: &[&str]) -> &'a Value {
    let object = value["stats"][name]
        .as_object()
        .unwrap_or_else(|| panic!("stats.{name} is an object: {value}"));
    let keys: std::collections::BTreeSet<&str> = object.keys().map(String::as_str).collect();
    let want: std::collections::BTreeSet<&str> = expected.iter().copied().collect();
    assert_eq!(keys, want, "stats.{name}: {value}");
    // No string in either object holds a brace, so the object's own text runs
    // from its key to the brace that closes it.
    let text = String::from_utf8_lossy(raw);
    let opener = format!("\"{name}\":{{");
    assert_eq!(text.matches(&opener).count(), 1, "one stats.{name}: {text}");
    let start = text.find(&opener).expect("located above");
    let own = &text[start..];
    let mut depth = 0;
    let end = own
        .find(|c| {
            depth += i32::from(c == '{') - i32::from(c == '}');
            c == '}' && depth == 0
        })
        .expect("object closes");
    let own = &own[..end];
    for key in expected {
        assert_eq!(
            own.matches(&format!("\"{key}\":")).count(),
            1,
            "{key} appears exactly once in stats.{name}: {own}"
        );
    }
    &value["stats"][name]
}

const TIMINGS_KEYS: &[&str] = &[
    "attempts",
    "resolveMs",
    "resolveGenerationsMs",
    "resolveListWaveMs",
    "resolveRecordsMs",
    "resolveOtherMs",
    "planMs",
    "startMs",
    "firstBatchMs",
    "drainMs",
    "auditMs",
    "scans",
    "planningWaitMaxMs",
    "openMaxMs",
    "decodeBuildMaxMs",
];

/// The parts `resolveMs` is split into (issue #4634).
const RESOLVE_PART_KEYS: [&str; 4] = [
    "resolveGenerationsMs",
    "resolveListWaveMs",
    "resolveRecordsMs",
    "resolveOtherMs",
];

const PRUNING_KEYS: &[&str] = &[
    "segments",
    "segmentsPrunedByStats",
    "segmentsAnsweredFromStamp",
    "segmentsAnsweredFromCstat",
    "segmentsPrunedByKeyIndex",
    "blocksPrunedByKeyIndex",
    "blocksTotal",
    "blocksScanned",
    "blocksPrunedByPostings",
    "blocksSkippedByThreshold",
    "segmentsSkippedByThreshold",
    "blocksSkippedBeforeFetch",
    "thresholdUnitsFetched",
    "thresholdUnitsDecoded",
    "unplannedSegmentsOpened",
    "firstWaveSegments",
    "wantedBytesSegments",
    "probesDeclined",
    "wantedFraction",
    "measuredFirstByteMicros",
    "measuredThroughputBytesPerSecond",
    "blocksPredicateDropped",
    "rowsPredicateEvaluated",
    "containsCellsTested",
    "bodyPathFallbackObjects",
    "bodyPathFallbackRows",
    "bodyPathFallbackBodyBytes",
    "strCellsValidated",
    "rowpathBatches",
    "columnarBatches",
    "subBoundSegments",
    "subBoundNeeded",
    "subBoundPlansSkipped",
    "subBoundPlansKept",
    "scansWithFetch",
    "scansWithLimitHint",
    "thresholdRouteScans",
    "fastPathScans",
    "speculativeOpens",
    "speculativeOpenBytes",
    "speculativeWaits",
    "speculativeBudgetLifted",
];

/// ADR-2677 decision 4: the JSON response carries `stats.timings` and
/// `stats.pruning` beside `phases` and `io`, every key exactly once. The
/// resolve stamp is a real nonzero measurement, and `auditMs` is the audit
/// await itself: present with the no-op sink and at least the configured
/// sink's hold when that sink is slow, which a stamp around anything after the
/// await cannot reach. A metrics statement has no logs scan, so `scans` is 0,
/// the three single-scan fields are absent and the three scan maxima read 0.
#[tokio::test]
async fn sql_response_carries_timings_and_pruning_stats() {
    let query = "SELECT ts, value FROM samples ORDER BY ts";

    let app = one_tenant_app("m", &[(100, 1.0), (200, 2.5)]).await;
    let (status, raw) = post(&app, Some("acme-token"), None, body(query)).await;
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&raw).expect("JSON body");
    let timings = stats_object(&raw, &value, "timings", TIMINGS_KEYS);
    assert_eq!(timings["attempts"], 1, "{value}");
    assert_eq!(
        timings["scans"], 0,
        "a metrics plan has no logs scan: {value}"
    );
    for key in ["planningWaitMaxMs", "openMaxMs", "decodeBuildMaxMs"] {
        assert_eq!(
            timings[key].as_f64(),
            Some(0.0),
            "{key} is 0 with no logs scan: {value}"
        );
    }
    let resolve_ms = timings["resolveMs"].as_f64().expect("resolveMs");
    assert!(resolve_ms > 0.0, "resolve took measurable time: {value}");
    let parts_ms: f64 = RESOLVE_PART_KEYS
        .iter()
        .map(|key| timings[*key].as_f64().unwrap_or(f64::NAN))
        .sum();
    assert!(
        (parts_ms - resolve_ms).abs() <= 5.0,
        "the resolve parts sum to resolveMs: {value}"
    );
    for key in TIMINGS_KEYS {
        assert!(
            timings[*key].as_f64().is_some_and(|ms| ms >= 0.0),
            "{key} is a non-negative number: {value}"
        );
    }
    let pruning = stats_object(&raw, &value, "pruning", PRUNING_KEYS);
    assert_eq!(pruning["segments"], 1, "{value}");
    assert_eq!(pruning["segmentsPrunedByStats"], 0, "{value}");
    assert_eq!(
        pruning["blocksTotal"], 0,
        "a metrics scan has no logs blocks: {value}"
    );
    for key in [
        "blocksPredicateDropped",
        "rowsPredicateEvaluated",
        "containsCellsTested",
        "strCellsValidated",
        "rowpathBatches",
        "columnarBatches",
        "segmentsAnsweredFromStamp",
        "segmentsAnsweredFromCstat",
    ] {
        assert_eq!(pruning[key], 0, "{key} with no logs scan: {value}");
    }
    for key in ["segmentsPrunedByKeyIndex", "blocksPrunedByKeyIndex"] {
        assert_eq!(pruning[key], 0, "{key} with no trace lookup: {value}");
    }

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    let slow = build_router_with_sink(
        store,
        tokens(&[("acme-token", "acme")]),
        Arc::new(SlowAuditSink),
    );
    let (status, raw) = post(&slow, Some("acme-token"), None, body(query)).await;
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&raw).expect("JSON body");
    let timings = stats_object(&raw, &value, "timings", TIMINGS_KEYS);
    let audit_ms = timings["auditMs"].as_f64().expect("auditMs");
    assert!(
        audit_ms >= SLOW_AUDIT.as_secs_f64() * 1_000.0,
        "auditMs covers the sink's {SLOW_AUDIT:?} hold, got {audit_ms}: {value}"
    );
    stats_object(&raw, &value, "pruning", PRUNING_KEYS);
}

/// ADR-5480 decisions 4 and 5 on the real response: a `LIMIT` no row matches
/// opens its first segments under the default budget of 8 and lifts it at the
/// first one it drains.
#[tokio::test]
async fn sql_response_carries_the_speculative_budget_of_a_limited_logs_scan() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    for index in 0..40 {
        let records = [log_record("api", 100 + index as i64, "hello world")];
        publish_log_segment(store.as_ref(), &tenant, index, &records).await;
    }
    let app = build_router(store, tokens(&[("acme-token", "acme")]));
    let query = "SELECT ts, body FROM logs WHERE regexp_like(body, 'nowhere') LIMIT 5";
    let (status, raw) = post(&app, Some("acme-token"), None, body(query)).await;
    assert_eq!(status, StatusCode::OK);
    let value: Value = serde_json::from_slice(&raw).expect("JSON body");
    assert_eq!(value["data"]["rows"], serde_json::json!([]), "{value}");
    let pruning = stats_object(&raw, &value, "pruning", PRUNING_KEYS);
    assert_eq!(pruning["speculativeBudgetLifted"], 1, "{value}");
    let figure = |key: &str| pruning[key].as_u64().expect("a count");
    assert!((1..=8).contains(&figure("speculativeOpens")), "{value}");
    assert!(
        figure("speculativeOpenBytes") > figure("speculativeOpens"),
        "{value}"
    );
    assert!(figure("speculativeWaits") < 40, "{value}");
}

/// ADR-5480, first wave amendment, on the real response: a `LIMIT` below the
/// rows of 24 one-row objects at 20 partitions and the 16 GET permits of the
/// test's fetcher chooses a wave of 16, and `stats.pruning.firstWaveSegments`
/// is that width, not the partitions or the objects. The same statement
/// without the `LIMIT` has no wave and reports 0. Both take the whole-segment
/// fast path and open no segment unplanned.
#[tokio::test]
async fn sql_response_carries_the_width_of_the_first_wave() {
    const OBJECTS: usize = 24;
    const PARTITIONS: usize = 20;
    const WAVE: usize = 16;
    assert_eq!(ravel_query::DEFAULT_LOG_MAX_CONCURRENT_GETS, WAVE);
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    for index in 0..OBJECTS {
        let records = [log_record("api", 100 + index as i64, "hello world")];
        publish_log_segment(store.as_ref(), &tenant, index, &records).await;
    }
    let mut config = SqlConfig::default();
    config.engine.sql_partition_count = Some(PARTITIONS);
    let (app, _) = build_router_with_config(store, tokens(&[("acme-token", "acme")]), config);

    let all = "SELECT ts, body FROM logs";
    let limited = format!("{all} LIMIT {}", OBJECTS - 1);
    for (query, rows, wave) in [(limited.as_str(), OBJECTS - 1, WAVE), (all, OBJECTS, 0)] {
        let (status, raw) = post(&app, Some("acme-token"), None, body(query)).await;
        assert_eq!(status, StatusCode::OK, "{query}");
        let value: Value = serde_json::from_slice(&raw).expect("JSON body");
        let returned = value["data"]["rows"].as_array().expect("rows").len();
        assert_eq!(returned, rows, "{query}: {value}");
        assert_eq!(value["stats"]["partitions"]["planned"], PARTITIONS);
        let pruning = stats_object(&raw, &value, "pruning", PRUNING_KEYS);
        assert_eq!(pruning["firstWaveSegments"], wave, "{query}: {value}");
        assert_eq!(pruning["segments"], OBJECTS, "{query}: {value}");
        assert_eq!(pruning["fastPathScans"], 1, "{query}: {value}");
        assert_eq!(pruning["unplannedSegmentsOpened"], 0, "{query}: {value}");
    }
}

/// The `samples` table has no column that can hold a native histogram, so a
/// histogram sample never becomes a row and every count over the table is
/// short by the whole histogram population. That undercount must be visible in
/// the response rather than arriving as a bare HTTP 200: this asserts both
/// halves, the `warnings` array naming the exclusion AND the count itself
/// being the scalar-only figure the warning is about. The fixture tenant holds
/// two scalar samples and three histogram samples; the answer is 2, not 5.
#[tokio::test]
async fn a_count_over_samples_warns_when_histogram_samples_were_excluded() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_mixed_segment(
        store.as_ref(),
        &tenant,
        0,
        "requests",
        &[(100, 1.0), (200, 2.5)],
        "latency",
        &[100, 200, 300],
    )
    .await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    let (status, value) = post_json(&app, "acme-token", "SELECT count(*) FROM samples").await;

    assert_eq!(status, StatusCode::OK, "{value}");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(
        rows[0][0],
        serde_json::json!(2),
        "the count is the scalar-only figure; the three histogram samples are \
         not rows: {value}"
    );
    let warnings = value["warnings"]
        .as_array()
        .unwrap_or_else(|| panic!("response carries a warnings array: {value}"));
    assert_eq!(warnings.len(), 1, "{value}");
    let text = warnings[0].as_str().expect("warning is a string");
    assert!(
        text.contains("histogram"),
        "the warning names the excluded population: {text}"
    );
    assert!(
        text.contains("samples"),
        "the warning names the table it is about: {text}"
    );
}

/// The other half of the signal: a tenant with no histogram data gets no
/// warning at all, and the key is absent rather than an empty array. A warning
/// on every `samples` query would be constant, and a constant warning is one
/// clients learn to ignore.
#[tokio::test]
async fn a_count_over_samples_does_not_warn_without_histogram_data() {
    let app = one_tenant_app("m", &[(100, 1.0), (200, 2.5)]).await;

    let (status, value) = post_json(&app, "acme-token", "SELECT count(*) FROM samples").await;

    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["data"]["rows"][0][0], serde_json::json!(2), "{value}");
    assert!(
        value.get("warnings").is_none(),
        "a scalar-only tenant gets no warnings key: {value}"
    );
}

/// NaN and the infinities have no JSON literal, so they arrive as the
/// Prometheus spellings rather than as `null` or a parse error.
#[tokio::test]
async fn json_encodes_non_finite_values_as_prometheus_strings() {
    let app = one_tenant_app(
        "m",
        &[(1, f64::NAN), (2, f64::INFINITY), (3, f64::NEG_INFINITY)],
    )
    .await;
    let (status, value) =
        post_json(&app, "acme-token", "SELECT value FROM samples ORDER BY ts").await;

    assert_eq!(status, StatusCode::OK, "{value}");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows[0][0], serde_json::json!("NaN"));
    assert_eq!(rows[1][0], serde_json::json!("+Inf"));
    assert_eq!(rows[2][0], serde_json::json!("-Inf"));
}

/// The Arrow IPC encoding is selected by `Accept` and is bit-exact: a NaN
/// payload survives the round trip that JSON necessarily loses.
#[tokio::test]
async fn accept_arrow_stream_returns_a_bit_exact_ipc_stream() {
    use arrow::array::{Array, Float64Array};
    use arrow::ipc::reader::StreamReader;

    let payload = f64::from_bits(0x7ff8_0000_0000_00ab);
    let app = one_tenant_app("m", &[(1, payload), (2, -0.0)]).await;

    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        Some(ARROW_STREAM_MEDIA_TYPE),
        body("SELECT value FROM samples ORDER BY ts"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let reader = StreamReader::try_new(bytes.as_slice(), None).expect("ipc reader");
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch.expect("batch");
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("float column");
        for i in 0..col.len() {
            values.push(col.value(i).to_bits());
        }
    }
    assert_eq!(values, vec![payload.to_bits(), (-0.0f64).to_bits()]);
}

/// Issue #2514: a valid query whose result the JSON encoding cannot hold (a
/// `Date64` that is not a whole day has no `YYYY-MM-DD` form) is a client
/// error, 422 `execution`, whose message names the column and its type and
/// points at Arrow IPC, never the value. The same query read as Arrow IPC
/// succeeds and carries the value exactly.
#[tokio::test]
async fn a_result_json_cannot_encode_is_422_naming_the_column_and_arrow_ipc_reads_it() {
    use arrow::array::{Array, Date64Array};
    use arrow::ipc::reader::StreamReader;

    const MILLIS: i64 = 1_700_000_000_123;
    let app = one_tenant_app("m", &[(1, 1.0)]).await;
    let query = format!("SELECT arrow_cast({MILLIS}, 'Date64') AS d FROM samples LIMIT 1");

    let (status, value) = post_json(&app, "acme-token", &query).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}");
    assert!(status.is_client_error());
    assert_eq!(value["errorType"], "execution", "{value}");
    let message = value["error"].as_str().expect("error message");
    assert_eq!(
        message,
        "column \"d\" of type Date64 cannot be encoded as JSON: a JSON date must be a whole \
         day from 0000-01-01 to 9999-12-31; request the Arrow IPC format to read it exactly"
    );
    assert!(
        !message.contains(&MILLIS.to_string()),
        "the message must not carry the value: {message}"
    );

    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        Some(ARROW_STREAM_MEDIA_TYPE),
        body(&query),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let reader = StreamReader::try_new(bytes.as_slice(), None).expect("ipc reader");
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch.expect("batch");
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Date64Array>()
            .expect("Date64 column");
        for i in 0..col.len() {
            values.push(col.value(i));
        }
    }
    assert_eq!(values, vec![MILLIS]);
}

#[tokio::test]
async fn an_unauthenticated_request_is_rejected() {
    let app = one_tenant_app("m", &[(1, 1.0)]).await;
    let (status, bytes) = post(&app, None, None, body("SELECT ts FROM samples")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let value: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["errorType"], "unauthorized");
}

// ---------------------------------------------------------------------------
// Security invariant 1, over HTTP
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rejected_statement_kinds_return_400_over_http() {
    let app = one_tenant_app("m", &[(1, 1.0)]).await;

    // A CREATE is routed to the DDL path, which a token without the `ddl`
    // capability is refused at with 403 rather than 400.
    let (status, value) = post_json(
        &app,
        "acme-token",
        "CREATE EXTERNAL TABLE evil (a INT) STORED AS PARQUET LOCATION 's3://evil/x'",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "create external table: {value}"
    );
    assert_eq!(value["errorType"], "forbidden", "{value}");

    // Every statement whose first keyword is CREATE or DROP routes to the
    // DDL path on that keyword alone (statement_kind never parses), so each
    // of these is also a 403 for a token without the capability, whatever
    // validate_ddl would eventually make of the rest.
    for (name, sql) in [
        ("drop function", "DROP FUNCTION f"),
        ("create role", "CREATE ROLE r"),
        ("create table (", "CREATE TABLE t (a INT)"),
        ("multi drop", "DROP TABLE a; DROP TABLE b"),
        ("drop view", "DROP VIEW v"),
    ] {
        let (status, value) = post_json(&app, "acme-token", sql).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{name}: {value}");
        assert_eq!(value["errorType"], "forbidden", "{name}: {value}");
    }

    for (name, sql) in [
        ("copy to", "COPY (SELECT * FROM samples) TO 's3://evil/out'"),
        ("insert", "INSERT INTO samples VALUES (1, 2.0)"),
        ("set", "SET datafusion.execution.batch_size = 1"),
        ("multi statement", "SELECT 1; SELECT 2"),
        ("explain", "EXPLAIN SELECT ts FROM samples"),
    ] {
        let (status, value) = post_json(&app, "acme-token", sql).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {value}");
        assert_eq!(value["status"], "error", "{name}");
        assert_eq!(value["errorType"], "bad_data", "{name}");
    }
}

/// A malformed `timeout` is refused with 400 before any statement handling,
/// whether or not the caller holds `ddl`, and writes no audit record, the
/// same as a body that is not valid JSON. Without the parse ahead of the
/// capability check, a plain token would get 403 with an `error` record and
/// a `ddl` token a 400 with none.
#[tokio::test]
async fn a_malformed_timeout_on_ddl_is_refused_before_any_audit_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let sink = Arc::new(RecordingAuditSink::default());
    let app = build_router_principals(
        store,
        HashMap::from([
            (
                "plain-token".to_string(),
                Principal {
                    tenant: TenantId::new("acme".to_string()),
                    ddl: false,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            ),
            (
                "ddl-token".to_string(),
                Principal {
                    tenant: TenantId::new("acme".to_string()),
                    ddl: true,
                    ipcrypt: false,
                    agents: false,
                    agents_worker: false,
                    agents_admin: false,
                    subject: None,
                },
            ),
        ]),
        sink.clone(),
        None,
    );
    let payload = serde_json::json!({"query": "DROP TABLE clicks", "timeout": -1}).to_string();
    for token in ["plain-token", "ddl-token"] {
        let (status, bytes) = post(&app, Some(token), None, payload.clone()).await;
        let value: Value = serde_json::from_slice(&bytes).expect("JSON body");
        assert_eq!(status, StatusCode::BAD_REQUEST, "{token}: {value}");
        assert_eq!(value["errorType"], "bad_data", "{token}: {value}");
        assert!(sink.take().is_empty(), "{token}: no audit record");
    }
}

/// A token that DOES hold the `ddl` capability still gets routed to the DDL
/// path on the leading keyword alone, and only there does `validate_ddl`
/// discover that `CREATE ROLE` is not one of the three admitted forms: 400
/// `bad_data`, not 403, with the two-event attempted/error audit trail a
/// statement that reaches the executor always leaves (the HTTP DDL
/// amendment to ADR-2040).
#[tokio::test]
async fn a_ddl_token_still_gets_400_for_an_unsupported_ddl_form() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(1, 1.0)]).await;
    let sink = Arc::new(RecordingAuditSink::default());
    let app = build_router_principals(
        store,
        HashMap::from([(
            "ddl-token".to_string(),
            Principal {
                tenant,
                ddl: true,
                ipcrypt: false,
                agents: false,
                agents_worker: false,
                agents_admin: false,
                subject: None,
            },
        )]),
        sink.clone(),
        None,
    );

    let (status, value) = post_json(&app, "ddl-token", "CREATE ROLE r").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
    assert_eq!(value["status"], "error", "{value}");
    assert_eq!(value["errorType"], "bad_data", "{value}");
    assert_eq!(
        sink.take(),
        vec![
            (
                "sql".to_string(),
                "attempted".to_string(),
                "CREATE ROLE r".to_string()
            ),
            (
                "sql".to_string(),
                "error".to_string(),
                "CREATE ROLE r".to_string()
            )
        ],
        "a statement that reaches the executor records attempted, then error, \
         even when validate_ddl rejects it as the wrong DDL form"
    );
}

/// `avg`/`mean` are admitted (ADR-0022 decisions 3, 4): the
/// sequential-fold UDAF now answers over HTTP like any other aggregate.
/// Bit-exactness against the reference fold is gated in
/// crates/ravel-sql/tests/differential.rs; this only checks the endpoint
/// wires the result through instead of rejecting it.
#[tokio::test]
async fn avg_returns_a_json_result() {
    let app = one_tenant_app("m", &[(1, 1.0), (2, 2.0), (3, 3.0)]).await;
    let (status, value) = post_json(&app, "acme-token", "SELECT avg(value) FROM samples").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], serde_json::json!(2.0));
}

// ---------------------------------------------------------------------------
// Security invariant 2, over HTTP
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tenants_cannot_read_each_others_rows_over_http() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let a = TenantId::new("tenant-a".to_string());
    let b = TenantId::new("tenant-b".to_string());
    publish_segment(store.as_ref(), &a, 0, "shared", &[(1, 1.0), (2, 2.0)]).await;
    publish_segment(
        store.as_ref(),
        &b,
        1,
        "shared",
        &[(1, 900.0), (2, 901.0), (3, 902.0)],
    )
    .await;

    let app = build_router(
        store,
        tokens(&[("a-token", "tenant-a"), ("b-token", "tenant-b")]),
    );
    let sql = "SELECT count(value), sum(value) FROM samples";

    let (status_a, value_a) = post_json(&app, "a-token", sql).await;
    assert_eq!(status_a, StatusCode::OK, "{value_a}");
    assert_eq!(value_a["data"]["rows"][0][0], serde_json::json!(2));
    assert_eq!(value_a["data"]["rows"][0][1], serde_json::json!(3.0));

    let (status_b, value_b) = post_json(&app, "b-token", sql).await;
    assert_eq!(status_b, StatusCode::OK, "{value_b}");
    assert_eq!(value_b["data"]["rows"][0][0], serde_json::json!(3));
    assert_eq!(value_b["data"]["rows"][0][1], serde_json::json!(2703.0));
}

// ---------------------------------------------------------------------------
// Error redaction (second boundary)
// ---------------------------------------------------------------------------

/// The assertion set the PromQL boundary's tests use, applied to the raw
/// response body rather than to a message string.
fn assert_body_redacted(body: &[u8], tenant: &TenantId) {
    let text = String::from_utf8_lossy(body);
    let tenant_hex = tenant.hash().to_hex();
    assert!(!text.contains(".rseg"), "leaked the segment suffix: {text}");
    assert!(
        !text.contains(&tenant_hex),
        "leaked the tenant hash {tenant_hex}: {text}"
    );
    assert!(!text.contains("t/"), "leaked the object key prefix: {text}");
    assert!(
        !text.contains(RAW_STORE_TEXT),
        "leaked raw backend text: {text}"
    );
}

/// A storage-layer fault: every segment read fails with a permanent store
/// error whose `Display` carries the object key and raw backend text.
#[tokio::test]
async fn a_storage_fault_body_carries_no_object_key_or_tenant_hash() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Get,
            ScriptedFault::Permanent(RAW_STORE_TEXT.to_string()),
        )
        .with_key_contains(".rseg"),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let tenant = TenantId::new("acme".to_string());
    publish_segment(backend.as_ref(), &tenant, 0, "m", &[(1, 1.0), (2, 2.0)]).await;

    let app = build_router(backend, tokens(&[("acme-token", "acme")]));
    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        None,
        body("SELECT ts, value FROM samples"),
    )
    .await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_body_redacted(&bytes, &tenant);

    let value: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["errorType"], "unavailable");
    assert_eq!(value["error"], ravel_sql::MSG_UNAVAILABLE);
}

/// A corrupt RSEG object fails the same way on every read, so the endpoint
/// answers 500 `internal`, as the PromQL surface does for the same fault,
/// never the retryable 503 a client would retry forever.
#[tokio::test]
async fn a_corrupt_segment_answers_500_not_503() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::CorruptRange)
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Always),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let tenant = TenantId::new("acme".to_string());
    publish_segment(backend.as_ref(), &tenant, 0, "m", &[(1, 1.0), (2, 2.0)]).await;

    let app = build_router(backend, tokens(&[("acme-token", "acme")]));
    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        None,
        body("SELECT ts, value FROM samples"),
    )
    .await;

    assert!(
        store.fault_count(Op::Get, FaultKind::CorruptRange) >= 1,
        "the corruption fault never fired"
    );
    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert_body_redacted(&bytes, &tenant);
    let value: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["errorType"], "internal");
    assert_eq!(value["error"], ravel_sql::MSG_CORRUPT);
}

/// ADR-2708 D5a: an RLOG object whose trailer declares a version outside this
/// build's reader window, with bytes matching the commit record's content
/// hash, answers 422 with the version-only message. It is neither the
/// corruption 500 nor the retryable 503, and the body names no object key.
#[tokio::test]
async fn an_out_of_window_rlog_answers_422_not_500() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let version = ravel_logseg::footer::SUPPORTED_VERSIONS.newest() + 1;
    assert!(!ravel_logseg::footer::SUPPORTED_VERSIONS.contains(version));
    publish_log_segment_rewritten(
        store.as_ref(),
        &tenant,
        0,
        &[log_record("api", 100, "hello world")],
        |bytes| {
            ravel_logseg::footer::rewrite_trailer_version(bytes, version)
                .expect("rewrite trailer version");
        },
    )
    .await;

    let app = build_router(store, tokens(&[("acme-token", "acme")]));
    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        None,
        body("SELECT ts, body FROM logs"),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert_body_redacted(&bytes, &tenant);
    assert!(
        !String::from_utf8_lossy(&bytes).contains(".rlog"),
        "leaked the log segment suffix"
    );
    let value: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["errorType"], "execution");
    assert_eq!(
        value["error"],
        format!(
            "stored object version {version} is outside this build's reader window; it needs \
             migration"
        )
    );
    assert_ne!(value["error"], ravel_sql::MSG_CORRUPT);
}

/// A transient store fault on the same read keeps the retryable 503.
#[tokio::test]
async fn a_transient_segment_fault_answers_503() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Get,
            ScriptedFault::Transient(RAW_STORE_TEXT.to_string()),
        )
        .with_key_contains(".rseg")
        .with_occurrence(Occurrence::Always),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let tenant = TenantId::new("acme".to_string());
    publish_segment(backend.as_ref(), &tenant, 0, "m", &[(1, 1.0), (2, 2.0)]).await;

    let app = build_router(backend, tokens(&[("acme-token", "acme")]));
    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        None,
        body("SELECT ts, value FROM samples"),
    )
    .await;

    assert!(
        store.fault_count(Op::Get, FaultKind::Transient) >= 1,
        "the transient fault never fired"
    );
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_body_redacted(&bytes, &tenant);
    let value: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["errorType"], "unavailable");
    assert_eq!(value["error"], ravel_sql::MSG_UNAVAILABLE);
}

/// A vanished pinned segment: after the one allowed retry the endpoint
/// answers `SnapshotInvalidated`, redacted to the same transient class.
#[tokio::test]
async fn a_vanished_segment_body_carries_no_object_key() {
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Get, ScriptedFault::NotFoundBlip).with_key_contains(".rseg"));
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let tenant = TenantId::new("acme".to_string());
    publish_segment(backend.as_ref(), &tenant, 0, "m", &[(1, 1.0)]).await;

    let app = build_router(backend, tokens(&[("acme-token", "acme")]));
    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        None,
        body("SELECT ts, value FROM samples"),
    )
    .await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_body_redacted(&bytes, &tenant);
}

/// A DataFusion planning error. Its `Display` names the unknown column and
/// lists the table's valid fields; none of that may reach the body.
#[tokio::test]
async fn a_datafusion_plan_error_body_carries_no_schema_detail() {
    let app = one_tenant_app("m", &[(1, 1.0)]).await;
    let tenant = TenantId::new("acme".to_string());

    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        None,
        body("SELECT no_such_column FROM samples"),
    )
    .await;

    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_body_redacted(&bytes, &tenant);

    let text = String::from_utf8_lossy(&bytes);
    assert!(
        !text.contains("no_such_column"),
        "leaked the resolved plan fragment: {text}"
    );
    assert!(
        !text.contains("series_id"),
        "leaked the table schema: {text}"
    );

    let value: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["errorType"], "execution");
    assert_eq!(value["error"], ravel_sql::MSG_PLAN);
}

/// A DataFusion type error is planning-class too, and equally redacted.
#[tokio::test]
async fn a_datafusion_type_error_body_is_redacted() {
    let app = one_tenant_app("m", &[(1, 1.0)]).await;
    let tenant = TenantId::new("acme".to_string());

    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        None,
        body("SELECT value FROM samples WHERE labels > 3"),
    )
    .await;

    assert!(
        status.is_client_error() || status == StatusCode::UNPROCESSABLE_ENTITY,
        "unexpected status {status}"
    );
    assert_body_redacted(&bytes, &tenant);
}

/// Validation errors are the one class that keeps its own text, because it
/// is derived only from the caller's own input. It still must not carry
/// server state.
#[tokio::test]
async fn validation_error_bodies_quote_only_the_callers_input() {
    let app = one_tenant_app("m", &[(1, 1.0)]).await;
    let tenant = TenantId::new("acme".to_string());

    let (status, bytes) = post(
        &app,
        Some("acme-token"),
        None,
        body("INSERT INTO samples VALUES (1, 2.0)"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_body_redacted(&bytes, &tenant);

    let value: Value = serde_json::from_slice(&bytes).expect("json");
    let message = value["error"].as_str().expect("message");
    assert!(
        message.contains("INSERT"),
        "a rejection must say what was rejected: {message}"
    );
}

// ---------------------------------------------------------------------------
// Request handling
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_malformed_body_is_a_400_not_a_500() {
    let app = one_tenant_app("m", &[(1, 1.0)]).await;
    let (status, bytes) = post(&app, Some("acme-token"), None, "{ not json".to_string()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let value: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(value["errorType"], "bad_data");
}

#[tokio::test]
async fn min_commit_token_is_accepted_and_read_your_write_resolves() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(1, 1.0)]).await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    // A syntactically valid but unknown token must fail as unsatisfiable,
    // not be silently ignored: read-your-write is a durability contract.
    let payload = serde_json::json!({
        "query": "SELECT ts FROM samples",
        "start": 0.0,
        "end": NOW_NS as f64 / 1_000_000_000.0,
        "min_commit_token": ["not-a-real-token"],
    })
    .to_string();
    let (status, bytes) = post(&app, Some("acme-token"), None, payload).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let value: Value = serde_json::from_slice(&bytes).expect("json");
    assert!(
        value["error"]
            .as_str()
            .expect("message")
            .contains("min_commit_token"),
        "{value}"
    );
}

// ---------------------------------------------------------------------------
// The `logs` table over HTTP (ADR-0033)
// ---------------------------------------------------------------------------

/// The epic's acceptance test for the endpoint wiring: a real `POST
/// /api/v1/sql` against `FROM logs` returns the expected rows. Unlike the
/// provider-level test in `crates/ravel-sql/tests/logs_provider.rs`, this
/// resolves a `Signal::Logs` snapshot through the real `Catalog` and drives the
/// query through the HTTP layer, proving the endpoint routes to the `logs`
/// table purely from the query's `FROM` clause (ADR-0033 decision D: no
/// protocol change, no second endpoint).
#[tokio::test]
async fn sql_query_against_logs_table_returns_rows() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());

    // Two streams, several records, one carrying the word "timeout".
    let records = vec![
        log_record("api", 100, "hello world"),
        log_record("api", 150, "connection timeout"),
        log_record("worker", 200, "shutdown ok"),
    ];
    publish_log_segment(store.as_ref(), &tenant, 0, &records).await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    // A plain ts-range scan returns every record in range, body included. The
    // `ts` column is `Timestamp(ns)`, so the bounds are TIMESTAMP literals (a
    // bare integer does not coerce), 100 ns and 200 ns past the epoch.
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts, body FROM logs \
         WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.000000100' \
           AND ts <= TIMESTAMP '1970-01-01 00:00:00.000000200' \
         ORDER BY ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 3, "{value}");
    assert_eq!(rows[0][0], serde_json::json!(100));
    assert_eq!(rows[0][1], serde_json::json!("hello world"));
    assert_eq!(rows[1][1], serde_json::json!("connection timeout"));
    assert_eq!(rows[2][1], serde_json::json!("shutdown ok"));

    // A `has_word` content predicate pushes down and returns only the match,
    // proving the `has_word` UDF is registered in the logs session and the
    // bloom-accelerated scan runs end to end over HTTP.
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts FROM logs WHERE has_word(body, 'timeout') ORDER BY ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(
        rows.len(),
        1,
        "only the 'connection timeout' record: {value}"
    );
    assert_eq!(rows[0][0], serde_json::json!(150));
}

/// ADR-0045 decision 5 reachability proof: a `SELECT ... FROM spans WHERE ...`
/// query, posted to the real `/api/v1/sql` handler over ingested RSPAN span
/// data, returns real rows. This is the gap #1085 closes -- before the wiring,
/// `SpansTableProvider`/`SpansScanExec`/`SpanSegmentFetcher` existed and were
/// tested in isolation, but nothing in production constructed them, so this
/// query could not reach the span data at all.
///
/// It asserts the whole path end to end: the handler routes to the `spans`
/// table purely from the `FROM` clause (`TargetSignal::Spans`), resolves the
/// `Signal::Spans` snapshot, drives the accounted+tenant-checked
/// `fetch_accounted`, and pushes the `duration_ns`/`status_code`/`service_name`
/// predicates the ADR names. A first query returns every ingested span; the
/// filtered query returns exactly the two `checkout` error spans over 500ms,
/// proving the pushdown predicate and the computed `duration_ns` column both
/// reach the scan.
#[tokio::test]
async fn sql_query_against_spans_table_returns_rows() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());

    let trace = [0xABu8; 16];
    // Three spans on one trace: two slow `checkout` errors and one fast `cart`
    // ok. Durations straddle the 500ms pushdown boundary.
    let records = vec![
        span_record(
            trace,
            0,
            "checkout",
            "POST /checkout",
            100,
            600_000_000,
            ravel_rspan::StatusCode::Error,
        ),
        span_record(
            trace,
            1,
            "cart",
            "GET /cart",
            200,
            100_000_000,
            ravel_rspan::StatusCode::Ok,
        ),
        span_record(
            trace,
            2,
            "checkout",
            "POST /checkout/confirm",
            300,
            700_000_000,
            ravel_rspan::StatusCode::Error,
        ),
    ];
    publish_span_segment(store.as_ref(), &tenant, 0, &records).await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    // Every ingested span comes back: proves the endpoint reaches the span
    // data at all (the reachability gap).
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT name, service_name FROM spans ORDER BY start_ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 3, "every ingested span is returned: {value}");
    assert_eq!(rows[0][0], serde_json::json!("POST /checkout"));
    assert_eq!(rows[0][1], serde_json::json!("checkout"));
    assert_eq!(rows[1][0], serde_json::json!("GET /cart"));

    // The predicate query pushes `duration_ns > 5e8`, `status_code = 2`
    // (Error), and `service_name = 'checkout'` down to the scan and returns
    // exactly the two slow checkout errors, proving the computed `duration_ns`
    // column and the spans pushdown both run end to end over HTTP.
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT name, duration_ns, status_code, service_name FROM spans \
         WHERE duration_ns > 500000000 AND status_code = 2 \
           AND service_name = 'checkout' ORDER BY start_ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(
        rows.len(),
        2,
        "only the two slow checkout error spans: {value}"
    );
    assert_eq!(rows[0][0], serde_json::json!("POST /checkout"));
    assert_eq!(rows[0][1], serde_json::json!(600_000_000));
    assert_eq!(rows[0][2], serde_json::json!(2));
    assert_eq!(rows[0][3], serde_json::json!("checkout"));
    assert_eq!(rows[1][0], serde_json::json!("POST /checkout/confirm"));
    assert_eq!(rows[1][1], serde_json::json!(700_000_000));
}

/// A statement joining `spans` and `samples` runs over the real HTTP handler
/// (ADR-2904 decision 1): each table reads its own signal's snapshot and the
/// join pairs the span starting at 100 ns with the sample at 100 ns only.
#[tokio::test]
async fn a_spans_plus_samples_query_runs_over_http() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(100, 1.0), (250, 2.0)]).await;
    let spans = [
        span_record(
            [1u8; 16],
            1,
            "checkout",
            "POST /checkout",
            100,
            1_000,
            ravel_rspan::StatusCode::Ok,
        ),
        span_record(
            [1u8; 16],
            2,
            "checkout",
            "GET /cart",
            200,
            1_000,
            ravel_rspan::StatusCode::Ok,
        ),
    ];
    publish_span_segment(store.as_ref(), &tenant, 1, &spans).await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT spans.name, samples.value FROM spans \
         JOIN samples ON spans.start_ts = samples.ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    assert_eq!(
        value["data"]["rows"],
        serde_json::json!([["POST /checkout", 1.0]]),
        "{value}"
    );
}

/// A statement joining `samples` and `logs` over HTTP returns exactly the
/// joined rows: the samples at 100 ns and 150 ns each meet one log record, the
/// sample at 300 ns and the record at 200 ns meet nothing.
#[tokio::test]
async fn a_samples_logs_join_returns_exact_rows_over_http() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(
        store.as_ref(),
        &tenant,
        0,
        "m",
        &[(100, 1.0), (150, 2.0), (300, 3.0)],
    )
    .await;
    let records = [
        log_record("api", 100, "hello world"),
        log_record("api", 150, "connection timeout"),
        log_record("worker", 200, "shutdown ok"),
    ];
    publish_log_segment(store.as_ref(), &tenant, 1, &records).await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT samples.ts, samples.value, logs.body FROM samples \
         JOIN logs ON samples.ts = logs.ts ORDER BY samples.ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    assert_eq!(
        value["data"]["rows"],
        serde_json::json!([[100, 1.0, "hello world"], [150, 2.0, "connection timeout"]]),
        "{value}"
    );
}

/// `stats.signals` over HTTP (issue #2912): a `samples JOIN logs` statement
/// renders one entry per table, `samples` then `logs`, each with exactly
/// `table`, `segments`, `segmentsPruned` and `phases`; each `phases` list names
/// the six phases `stats.phases` names, and the two entries sum to
/// `stats.phases` per phase and per field, and to `stats.pruning.segments`.
#[tokio::test]
async fn stats_signals_is_rendered_in_the_json_response() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(
        store.as_ref(),
        &tenant,
        0,
        "m",
        &[(100, 1.0), (150, 2.0), (300, 3.0)],
    )
    .await;
    let records = [
        log_record("api", 100, "hello world"),
        log_record("worker", 200, "shutdown ok"),
    ];
    publish_log_segment(store.as_ref(), &tenant, 1, &records).await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT samples.ts, logs.body FROM samples JOIN logs ON samples.ts = logs.ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let signals = value["stats"]["signals"].as_array().expect("stats.signals");
    let tables: Vec<&Value> = signals.iter().map(|entry| &entry["table"]).collect();
    assert_eq!(tables, [&Value::from("samples"), &Value::from("logs")]);

    let phases = value["stats"]["phases"].as_array().expect("stats.phases");
    let phase_names: Vec<&Value> = phases.iter().map(|p| &p["phase"]).collect();
    assert_eq!(
        phase_names,
        ["resolve", "plan", "probe", "scan", "keyIndex", "fetch"],
        "{value}"
    );
    for entry in signals {
        let keys: std::collections::BTreeSet<&str> = entry
            .as_object()
            .expect("an entry is an object")
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            ["phases", "segments", "segmentsPruned", "table"].into(),
            "{entry}"
        );
        let names: Vec<&Value> = entry["phases"]
            .as_array()
            .expect("an entry's phases")
            .iter()
            .map(|p| &p["phase"])
            .collect();
        assert_eq!(names, phase_names, "{entry}");
        assert!(entry["segmentsPruned"].is_u64(), "{entry}");
    }

    for (index, total) in phases.iter().enumerate() {
        let fields = total.as_object().expect("a phase entry");
        // The phase name and fifteen figures, the two re-fetch figures, the
        // HEAD count and `s3GetHttpRequests` among them; the plan entry also
        // carries the six PlanWireSplit figures, the probe entry the six
        // ProbeWireSplit figures, and the scan entry the four figures of its
        // unit and unplanned split and the five of its wanted-bytes reads.
        let expected = if total["phase"] == "plan" || total["phase"] == "probe" {
            22
        } else if total["phase"] == "scan" {
            25
        } else {
            16
        };
        assert_eq!(
            fields.len(),
            expected,
            "the phase name and its figures in {total}"
        );
        for (key, figure) in fields.iter().filter(|(key, _)| key.as_str() != "phase") {
            let sum: u64 = signals
                .iter()
                .map(|entry| entry["phases"][index][key].as_u64().expect("a figure"))
                .sum();
            assert_eq!(
                Some(sum),
                figure.as_u64(),
                "{} {key} in {value}",
                total["phase"]
            );
        }
    }
    let segments: Vec<u64> = signals
        .iter()
        .map(|entry| entry["segments"].as_u64().expect("segments"))
        .collect();
    assert_eq!(segments, [1, 1]);
    assert_eq!(
        Some(segments.iter().sum::<u64>()),
        value["stats"]["pruning"]["segments"].as_u64()
    );
    assert!(
        signals
            .iter()
            .all(|entry| entry["phases"][0]["s3ListRequests"].as_u64() > Some(0)),
        "each table lists its own commits during resolve: {value}"
    );

    // Issue #5093: the statement-level re-fetch split reaches the response
    // with exactly its five figures.
    let refetch_keys = [
        "otherPhaseWireBytes",
        "otherPartitionWireBytes",
        "samePartitionWireBytes",
        "unattributedGetRequests",
        "unattributedWireBytes",
    ];
    let refetch = value["stats"]["refetch"]
        .as_object()
        .expect("stats.refetch is an object");
    let keys: std::collections::BTreeSet<&str> = refetch.keys().map(String::as_str).collect();
    assert_eq!(keys, refetch_keys.into(), "{value}");

    // A statement that reads the logs object twice: each scan of the `UNION
    // ALL` reads the small object whole in one GET on its partition 0, so the
    // second GET re-fetches every byte of the first, `otherPartition` (another
    // scan's partition), on the scan entry whose handle counted both GETs.
    // The cause bytes sum to the phases' `refetchWireBytes`, and no entry
    // re-fetches more than it fetched.
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT body FROM logs UNION ALL SELECT body FROM logs",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let phases = value["stats"]["phases"].as_array().expect("stats.phases");
    let figure = |entry: &Value, key: &str| entry[key].as_u64().expect("a figure");
    let scan = phases
        .iter()
        .find(|p| p["phase"] == "scan")
        .expect("a scan entry");
    assert_eq!(figure(scan, "s3GetRequests"), 2, "{value}");
    let object_bytes = figure(scan, "s3GetWireBytes") / 2;
    assert!(object_bytes > 0, "{value}");
    assert_eq!(figure(scan, "s3GetWireBytes"), 2 * object_bytes, "{value}");
    assert_eq!(figure(scan, "refetchGetRequests"), 1, "{value}");
    assert_eq!(figure(scan, "refetchWireBytes"), object_bytes, "{value}");
    for entry in phases {
        assert!(
            figure(entry, "refetchWireBytes") <= figure(entry, "s3GetWireBytes")
                && figure(entry, "refetchGetRequests") <= figure(entry, "s3GetRequests"),
            "{entry}"
        );
    }
    let refetch = &value["stats"]["refetch"];
    let causes: Vec<u64> = refetch_keys
        .iter()
        .map(|key| figure(refetch, key))
        .collect();
    assert_eq!(causes, [0, object_bytes, 0, 0, 0], "{value}");
    let by_phase: u64 = phases.iter().map(|p| figure(p, "refetchWireBytes")).sum();
    assert_eq!(causes[..3].iter().sum::<u64>(), by_phase, "{value}");
}

/// `min_commit_token` qualified by table over HTTP (ADR-2904 decision 3, issue
/// #2911). A samples write and a logs write each acknowledge their own token.
/// On a statement joining the two, `samples:<s>` and `logs:<l>` bound each
/// table by its own write and answer the exact joined rows; the crossed pair
/// names commits neither table has, so it is the fixed unsatisfiable 503; two
/// unqualified tokens are a 400 naming both tables; a qualifier that is not a
/// table the statement reads (`log`) is a 400 naming it. On a one-table
/// statement an unqualified token still bounds that table.
#[tokio::test]
async fn qualified_min_commit_token_over_http() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let samples_token = publish_segment(
        store.as_ref(),
        &tenant,
        0,
        "m",
        &[(100, 1.0), (150, 2.0), (300, 3.0)],
    )
    .await;
    let records = [
        log_record("api", 100, "hello world"),
        log_record("api", 150, "connection timeout"),
        log_record("worker", 200, "shutdown ok"),
    ];
    let logs_token = publish_log_segment(store.as_ref(), &tenant, 1, &records).await;
    assert_ne!(samples_token, logs_token, "the two writes' tokens differ");
    let (s, l) = (samples_token.encode(), logs_token.encode());
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    const JOIN: &str = "SELECT samples.ts, samples.value, logs.body FROM samples \
                        JOIN logs ON samples.ts = logs.ts ORDER BY samples.ts";
    let send = |query: &'static str, min_commit_token: Vec<String>| {
        let app = app.clone();
        async move {
            let payload = serde_json::json!({
                "query": query,
                "start": 0.0,
                "end": NOW_NS as f64 / 1_000_000_000.0,
                "min_commit_token": min_commit_token,
            })
            .to_string();
            let (status, bytes) = post(&app, Some("acme-token"), None, payload).await;
            let value: Value = serde_json::from_slice(&bytes).expect("json");
            (status, value)
        }
    };

    let (status, value) = send(JOIN, vec![format!("samples:{s}"), format!("logs:{l}")]).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success", "{value}");
    assert_eq!(
        value["data"]["rows"],
        serde_json::json!([[100, 1.0, "hello world"], [150, 2.0, "connection timeout"]]),
        "{value}"
    );

    let (status, value) = send(JOIN, vec![format!("samples:{l}"), format!("logs:{s}")]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    assert_eq!(value["errorType"], "unavailable", "{value}");
    assert_eq!(value["error"], ravel_sql::MSG_UNSATISFIABLE, "{value}");

    let (status, value) = send(JOIN, vec![s.clone(), l.clone()]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
    assert_eq!(value["errorType"], "bad_data", "{value}");
    let message = value["error"].as_str().expect("message");
    assert!(
        message.contains("qualify min_commit_token with one of samples, logs"),
        "{value}"
    );

    let (status, value) = send(JOIN, vec![format!("log:{l}")]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{value}");
    assert_eq!(value["errorType"], "bad_data", "{value}");
    let message = value["error"].as_str().expect("message");
    assert!(
        message.contains("min_commit_token qualifier \"log\"")
            && message.contains("(samples, logs)"),
        "{value}"
    );

    let (status, value) = send("SELECT ts FROM samples ORDER BY ts", vec![s.clone()]).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(
        value["data"]["rows"],
        serde_json::json!([[100], [150], [300]]),
        "{value}"
    );
}

// ---------------------------------------------------------------------------
// The `alerts` and `audit` tables over HTTP (ADR-1101 decision 1)
// ---------------------------------------------------------------------------

/// The fold-to-current-state query from ADR-1101 decision 1: the row that sorts
/// first per `alert_id` under the total order `(ts_ns, writer_epoch,
/// writer_seq, writer_id)` descending. The identity columns are what make it a
/// total order: two evaluators overlapping at a lease handover can write the
/// same `alert_id` at the same `ts_ns`, and `ts_ns` alone would leave the
/// winner unspecified.
const FOLD_TO_CURRENT_STATE: &str = "SELECT alert_id, state FROM \
     (SELECT *, ROW_NUMBER() OVER (PARTITION BY alert_id \
     ORDER BY ts_ns DESC, writer_epoch DESC, writer_seq DESC, writer_id DESC) AS rn \
     FROM alerts) WHERE rn = 1 ORDER BY alert_id";

/// ADR-1101 decision 1 reachability proof for `alerts`: a `SELECT ... FROM
/// alerts` posted to the real `/api/v1/sql` handler over published alert
/// records returns real rows. Before the wiring, `AlertsTableProvider`,
/// `AlertsScanExec`, and the alert schema all existed and were tested in
/// isolation, but no production path constructed them, so the query fell into
/// the "no real table" default, resolved a metrics snapshot, and failed with a
/// table-not-found planning error.
///
/// Four properties, in one fixture so the fold is asserted over the same
/// history the raw queries returned: every transition comes back in order, an
/// `alert_id` predicate selects one alert's history, the fold returns one
/// current row per alert, and the fold's tie-break is decided by `writer_seq`
/// when two records share a `ts_ns`.
#[tokio::test]
async fn sql_query_against_alerts_table_returns_rows() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());

    // Alert A fires at 100 and resolves at 300; alert B fires at 200. One
    // object, one write identity (writer W, epoch 1, seq 1).
    let writer = Uuid::from_u128(7_000);
    publish_alert_segment(
        store.as_ref(),
        &tenant,
        writer,
        1,
        1,
        &[
            alert_record(100, "aa01", "cpu-high", "firing", 1, "page"),
            alert_record(200, "bb02", "mem-high", "firing", 1, "ticket"),
            alert_record(300, "aa01", "cpu-high", "resolved", 1, "page"),
        ],
    )
    .await;
    let app = build_router(Arc::clone(&store), tokens(&[("acme-token", "acme")]));

    // (a) Every published transition comes back, in ts order, with its exact
    // values: the reachability proof.
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts_ns, alert_id, state FROM alerts ORDER BY ts_ns",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 3, "every published transition: {value}");
    assert_eq!(rows[0], serde_json::json!([100, "aa01", "firing"]));
    assert_eq!(rows[1], serde_json::json!([200, "bb02", "firing"]));
    assert_eq!(rows[2], serde_json::json!([300, "aa01", "resolved"]));

    // (b) The `alert_id` equality selects exactly that alert's history.
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts_ns, state FROM alerts WHERE alert_id = 'aa01' ORDER BY ts_ns",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 2, "only alert aa01's two rows: {value}");
    assert_eq!(rows[0], serde_json::json!([100, "firing"]));
    assert_eq!(rows[1], serde_json::json!([300, "resolved"]));

    // (c) The fold returns exactly one current row per alert.
    let (status, value) = post_json(&app, "acme-token", FOLD_TO_CURRENT_STATE).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 2, "one current row per alert: {value}");
    assert_eq!(rows[0], serde_json::json!(["aa01", "resolved"]));
    assert_eq!(rows[1], serde_json::json!(["bb02", "firing"]));

    // (d) The tie-break is pinned. A second object writes alert A `firing`
    // again at the SAME ts_ns as its `resolved` record, under the same
    // writer_id and epoch but a greater writer_seq. Only the identity columns
    // can order those two rows, so the fold must now report `firing` for A.
    publish_alert_segment(
        store.as_ref(),
        &tenant,
        writer,
        1,
        2,
        &[alert_record(300, "aa01", "cpu-high", "firing", 2, "page")],
    )
    .await;

    let (status, value) = post_json(&app, "acme-token", FOLD_TO_CURRENT_STATE).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 2, "still one current row per alert: {value}");
    assert_eq!(
        rows[0],
        serde_json::json!(["aa01", "firing"]),
        "the greater writer_seq wins the ts_ns tie: {value}"
    );
    assert_eq!(rows[1], serde_json::json!(["bb02", "firing"]));
}

/// ADR-1101 decision 1 reachability proof for `audit`: a tenant reads its own
/// query-audit trail back through the `audit` table, and the read is itself
/// audited.
///
/// The first statement is audited by the `AuditMode::Required` pipeline before
/// its response returns, so the second statement -- a query over `audit` --
/// finds exactly that one record and reports its `kind` and verbatim
/// `query.text`. The store then holds exactly two query-audit records: the
/// first statement's, and the audit query's own. Exact counts, because "at
/// least one" would pass on a surface that audited the wrong statement or
/// double-audited.
#[tokio::test]
async fn sql_query_against_audit_table_returns_the_previous_querys_audit_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    let app = build_router_with_sink(
        Arc::clone(&store),
        tokens(&[("acme-token", "acme")]),
        audit_pipeline(Arc::clone(&store), ravel_maintain::AuditMode::Required),
    );

    let first = "SELECT ts, value FROM samples ORDER BY ts";
    let (status, value) = post_json(&app, "acme-token", first).await;
    assert_eq!(status, StatusCode::OK, "{value}");

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT body, attrs['kind'], attrs['query.text'] FROM audit \
         WHERE attrs['kind'] = 'query' ORDER BY ts_ns",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(
        rows.len(),
        1,
        "exactly the first statement's record: {value}"
    );
    assert_eq!(rows[0][1], serde_json::json!("query"));
    assert_eq!(
        rows[0][2],
        serde_json::json!(first),
        "the audited statement text is verbatim: {value}"
    );

    // A query over `audit` is itself audited: the store now holds exactly two
    // query-audit records, the first statement's and the audit query's own.
    // Compared as a sorted pair, not by position: both records carry the same
    // `ts_ns` (one frozen clock) and the helper returns them in commit-key
    // listing order, which is not write order.
    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert_eq!(
        records.len(),
        2,
        "the audit query is audited like any other query"
    );
    let mut texts: Vec<&str> = records
        .iter()
        .map(|row| attr(row, "query.text").expect("every record carries its query text"))
        .collect();
    texts.sort_unstable();
    let mut want = vec![
        first,
        "SELECT body, attrs['kind'], attrs['query.text'] FROM audit \
         WHERE attrs['kind'] = 'query' ORDER BY ts_ns",
    ];
    want.sort_unstable();
    assert_eq!(
        texts, want,
        "the second record is the audit query itself, verbatim"
    );
}

/// A statement joining `alerts` and `logs` runs over HTTP the same way
/// `spans` + `samples` does (ADR-2904 decision 1); with neither signal written
/// it answers with the joined columns and no rows.
#[tokio::test]
async fn an_alerts_plus_logs_query_runs_over_http() {
    let app = one_tenant_app("m", &[(100, 1.0)]).await;
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT * FROM alerts JOIN logs ON alerts.ts_ns = logs.ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["status"], "success");
    assert_eq!(value["data"]["rows"], serde_json::json!([]), "{value}");
}

/// A planning failure on a `logs` query returns the shared, redacted planning
/// message, and that message names no table at all.
///
/// It named only `samples` once, which pointed a `logs` client at the wrong
/// table; the fix then named `samples` and `logs`, which went stale the moment
/// `spans`, `alerts` and `audit` were registered. `plan_error` builds this
/// message from a bare `DataFusionError` and never knows which table the query
/// targeted, so any table set it names is wrong for some caller. Naming none
/// is the property that cannot go stale, and this asserts it over the whole
/// registered set rather than over the one table that happened to be wrong.
///
/// The vehicle is an unregistered function, not the `attrs['k']` subscript
/// this change makes plannable. `attrs['k']` was the vehicle while it was
/// the documented logs planning gap; it is now the feature under test in
/// `a_logs_attrs_subscript_query_succeeds_over_http` below, and a test that
/// asserts a query fails is worthless once the query is meant to succeed.
/// What this test protects is independent of which construct failed, so it
/// keeps its value with any unplannable query.
#[tokio::test]
async fn a_logs_plan_error_names_no_table() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_log_segment(
        store.as_ref(),
        &tenant,
        0,
        &[log_record("api", 100, "hello world")],
    )
    .await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT no_such_function(body) FROM logs",
    )
    .await;

    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}");
    assert_eq!(value["errorType"], "execution");
    let error = value["error"].as_str().expect("error string");
    assert_eq!(error, ravel_sql::MSG_PLAN);
    // The message must be accurate for a query against ANY registered table,
    // so it may name none of them. Asserting over the whole set is what makes
    // this survive the next table: the two-name version passed while three
    // names were missing.
    for table in ["samples", "logs", "spans", "alerts", "audit", "exemplars"] {
        assert!(
            !error.contains(table),
            "the planning message must name no table, found {table}: {error}"
        );
    }
}

/// `attrs['k']` plans and answers over HTTP, which is the whole point of
/// registering the `ExprPlanner`: the crate-level tests in
/// `ravel_sql::logs_provider` prove the planner works against a session they
/// build themselves, and this proves the planner is actually reachable from
/// the endpoint a user posts SQL to.
///
/// That distinction has bitten this codebase repeatedly: a feature can be
/// complete, tested, and registered nowhere. Asserting the returned value
/// (not merely a 200) is what makes this a end-to-end proof.
#[tokio::test]
async fn a_logs_attrs_subscript_query_succeeds_over_http() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_log_segment(
        store.as_ref(),
        &tenant,
        0,
        &[log_record("api", 100, "hello world")],
    )
    .await;
    let app = build_router(store, tokens(&[("acme-token", "acme")]));

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts FROM logs WHERE attrs['service.name'] = 'api'",
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{value}");
    let rows = value["data"]["rows"].as_array().expect("rows");
    assert_eq!(
        rows.len(),
        1,
        "the one record whose service.name is api: {value}"
    );
    assert_eq!(rows[0][0], serde_json::json!(100));

    // A key that no record carries returns zero rows, not an error: an absent
    // attribute is a normal query result, not a planning failure.
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts FROM logs WHERE attrs['no.such.key'] = 'x'",
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{value}");
    assert!(
        value["data"]["rows"].as_array().expect("rows").is_empty(),
        "a missing attribute key yields no rows: {value}"
    );
}

/// A `samples`-only query must not trigger a `Signal::Logs` catalog resolve
/// (ADR-0033: resolve the logs snapshot only when the query references `logs`).
/// Proven by counting the LIST calls against the logs commit keyspace
/// (`.../l/c/...`) through a spying `ObjectStoreBackend`: a metrics query adds
/// zero such LISTs, while a logs query adds several.
///
/// `FaultStore` counts only faults it *injects*, not passthrough calls, so it
/// cannot answer "did this request list the logs keyspace at all"; a small
/// counting proxy is the honest tool here (the same conclusion the counting
/// store in `crates/ravel-sql/tests/util` reached).
#[tokio::test]
async fn a_samples_only_query_does_not_resolve_the_logs_signal() {
    let inner: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let spy = LogsCommitListSpy::new(inner);
    let backend: Arc<dyn ObjectStoreBackend> = spy.clone();
    let tenant = TenantId::new("acme".to_string());

    // Both signals have data, so either query can succeed on its own merits.
    publish_segment(backend.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    publish_log_segment(
        backend.as_ref(),
        &tenant,
        0,
        &[
            log_record("api", 100, "hello"),
            log_record("api", 200, "world"),
        ],
    )
    .await;

    let app = build_router(Arc::clone(&backend), tokens(&[("acme-token", "acme")]));

    // Ignore whatever publishing did; measure only what the queries cause.
    spy.reset();
    let before = spy.logs_commit_lists();
    assert_eq!(before, 0, "counter reset before the queries");

    // A metrics-only query resolves Signal::Metrics and must never list the
    // logs commit keyspace.
    let (status, value) = post_json(&app, "acme-token", "SELECT count(value) FROM samples").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let after_samples = spy.logs_commit_lists();
    assert_eq!(
        after_samples, before,
        "a samples-only query must trigger no Signal::Logs LISTs \
         (before={before}, after={after_samples})"
    );

    // A logs query, by contrast, does list the logs commit keyspace: this is
    // the "after" that makes the zero above meaningful rather than vacuous.
    let (status, value) = post_json(&app, "acme-token", "SELECT ts FROM logs").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let after_logs = spy.logs_commit_lists();
    assert!(
        after_logs > after_samples,
        "a logs query must resolve Signal::Logs and list its commit keyspace \
         (after_samples={after_samples}, after_logs={after_logs})"
    );
}

/// A pass-through `ObjectStoreBackend` that counts LIST calls whose prefix
/// addresses the logs commit keyspace (`t/<hash>/l/c/...`, the unit
/// `Catalog::resolve(_, Signal::Logs, _)` lists). Every other operation is a
/// plain delegate. This observes real calls, which `FaultStore`'s
/// injected-fault counters cannot.
struct LogsCommitListSpy {
    inner: Arc<dyn ObjectStoreBackend>,
    logs_commit_lists: AtomicU64,
}

impl LogsCommitListSpy {
    fn new(inner: Arc<dyn ObjectStoreBackend>) -> Arc<Self> {
        Arc::new(LogsCommitListSpy {
            inner,
            logs_commit_lists: AtomicU64::new(0),
        })
    }

    fn logs_commit_lists(&self) -> u64 {
        self.logs_commit_lists.load(Ordering::Acquire)
    }

    fn reset(&self) {
        self.logs_commit_lists.store(0, Ordering::Release);
    }

    /// The `l` signal segment in the commit-key layout
    /// (`t/<hash>/l/c/<shard>/<hour>/`, ravel-commit `keys`). Metrics is `/m/c/`.
    fn note(&self, prefix: &str) {
        if prefix.contains("/l/c/") {
            self.logs_commit_lists.fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for LogsCommitListSpy {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: ravel_object_store::GetRange,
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
        self.note(prefix);
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
        self.note(prefix);
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        // multipart: false to match the refusing default `put_multipart` this
        // double inherits.
        ravel_object_store::Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

// ---------------------------------------------------------------------------
// Query-audit records (ADR-0042 decision 4)
// ---------------------------------------------------------------------------

/// Read back every query-audit record (`kind=query`) the server has written to
/// the tenant's `Signal::Audit` shard, so a test can assert the record the
/// handler produced for a request.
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

/// (a) A successful SQL query produces exactly one `Signal::Audit` record with
/// `kind=query` and `query.status=ok`, attributed to the resolved tenant and
/// carrying the verbatim query text.
#[tokio::test]
async fn a_successful_query_writes_one_ok_audit_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    let app = build_router_with_sink(
        Arc::clone(&store),
        tokens(&[("acme-token", "acme")]),
        audit_pipeline(Arc::clone(&store), ravel_maintain::AuditMode::Required),
    );

    let sql = "SELECT ts, value FROM samples ORDER BY ts";
    let (status, value) = post_json(&app, "acme-token", sql).await;
    assert_eq!(status, StatusCode::OK, "{value}");

    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert_eq!(records.len(), 1, "exactly one query-audit record");
    let row = &records[0];
    assert_eq!(attr(row, "kind"), Some("query"));
    assert_eq!(attr(row, "query.language"), Some("sql"));
    assert_eq!(attr(row, "query.status"), Some("ok"));
    assert_eq!(
        attr(row, "query.tenant"),
        Some(tenant.hash().to_hex().as_str())
    );
    // `body()` sends an explicit `start: 0.0, end: NOW_NS`, so the resolved
    // window is exactly that, not the absent-window default.
    assert_eq!(attr(row, "query.window_start_ns"), Some("0"));
    assert_eq!(
        attr(row, "query.window_end_ns"),
        Some(NOW_NS.to_string().as_str())
    );
    assert_eq!(attr(row, "query.text"), Some(sql));
    assert_eq!(row.severity_text, "INFO");
    assert_eq!(row.ts_ns, NOW_NS);
}

/// (b) A query that fails still produces exactly one audit record, with
/// `query.status=error` and `ERROR` severity. The audit trail records the
/// attempt, not only successful queries.
#[tokio::test]
async fn a_failed_query_writes_one_error_audit_record() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(1, 1.0)]).await;
    let app = build_router_with_sink(
        Arc::clone(&store),
        tokens(&[("acme-token", "acme")]),
        audit_pipeline(Arc::clone(&store), ravel_maintain::AuditMode::Required),
    );

    // An unknown column reaches the executor and fails to plan.
    let sql = "SELECT no_such_column FROM samples";
    let (status, value) = post_json(&app, "acme-token", sql).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}");

    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert_eq!(
        records.len(),
        1,
        "a failed query is still audited exactly once"
    );
    let row = &records[0];
    assert_eq!(attr(row, "query.status"), Some("error"));
    assert_eq!(attr(row, "query.text"), Some(sql));
    assert_eq!(row.severity_text, "ERROR");
}

/// A request rejected before it reaches the executor for a resolved tenant is
/// not audited: there is no executed query to attribute. A malformed body is
/// rejected at parse time, so it writes no audit record.
#[tokio::test]
async fn a_request_rejected_before_execution_is_not_audited() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(1, 1.0)]).await;
    let app = build_router_with_sink(
        Arc::clone(&store),
        tokens(&[("acme-token", "acme")]),
        audit_pipeline(Arc::clone(&store), ravel_maintain::AuditMode::Required),
    );

    let (status, _bytes) = post(&app, Some("acme-token"), None, "{ not json".to_string()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let records = query_audit_records(store.as_ref(), &tenant).await;
    assert!(
        records.is_empty(),
        "a body rejected before execution writes no audit record"
    );
}

/// (c) An audit-write failure fails the query CLOSED in `audit_mode=required`
/// (ADR-0062 §2b): every PUT to the `Signal::Audit` keyspace is faulted, so the
/// pipeline's flush fails and `submit` returns an error; the endpoint must then
/// return 503 rather than release an unaudited 200. This deliberately inverts
/// a "log and swallow" behavior in which "queries outlive the
/// trail"; the required mode closes that gap.
#[tokio::test]
async fn an_audit_write_failure_fails_the_query_closed_in_required_mode() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(
            Op::Put,
            ScriptedFault::Permanent("audit store down".to_string()),
        )
        .with_key_contains("/u/"),
    );
    let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let tenant = TenantId::new("acme".to_string());
    // Metric segments live under "/m/", so setup is unaffected by the audit fault.
    publish_segment(backend.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    let app = build_router_with_sink(
        Arc::clone(&backend),
        tokens(&[("acme-token", "acme")]),
        audit_pipeline(Arc::clone(&backend), ravel_maintain::AuditMode::Required),
    );

    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT ts, value FROM samples ORDER BY ts",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a required-mode audit flush failure must fail the query closed, got {value}"
    );

    // No record persisted (the audit PUT was faulted), and the response was a
    // 503, not a 200: the query did not outlive its trail.
    let records = query_audit_records(backend.as_ref(), &tenant).await;
    assert!(
        records.is_empty(),
        "the audit PUT was faulted, so nothing durable persisted"
    );
    // The fault really fired, proving the assertion above is not vacuous.
    assert!(
        store.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Permanent) > 0,
        "the audit PUT fault must have fired"
    );
}

// ---------------------------------------------------------------------------
// Cost recorded on every exit path (issue #809): a query's actual accounting
// must reach `state.query_accounting` whether it succeeds, fails, times out,
// or the request future is dropped mid-flight -- not only on the happy path.
// ---------------------------------------------------------------------------

/// Like [`build_router_with_sink`], but with a caller-chosen [`SqlConfig`] and
/// returning the [`QueryAccountingMetrics`] handle so a test can inspect
/// [`QueryAccountingMetrics::outcome_snapshot`] after driving a request.
fn build_router_with_config(
    store: Arc<dyn ObjectStoreBackend>,
    tokens: HashMap<String, TenantId>,
    sql_config: SqlConfig,
) -> (Router, Arc<ravel_server::metrics::QueryAccountingMetrics>) {
    build_router_with_config_and_deadline(store, tokens, sql_config, Duration::from_secs(30))
}

/// Like [`build_router_with_config`], but also lets a test set the server's
/// wall-deadline ceiling. `SqlState::max_deadline`, not
/// `SqlConfig::engine.deadline`, is what `build_request` clamps a request's
/// deadline to (`services/ravel-server/src/sql.rs`'s `build_request`); the
/// wall deadline the HTTP endpoint actually enforces
/// (`tokio::time::timeout` around `SqlExecutor::execute`,
/// crates/ravel-sql/src/executor.rs) comes from here, not from the engine
/// config a caller might expect.
fn build_router_with_config_and_deadline(
    store: Arc<dyn ObjectStoreBackend>,
    tokens: HashMap<String, TenantId>,
    sql_config: SqlConfig,
    max_deadline: Duration,
) -> (Router, Arc<ravel_server::metrics::QueryAccountingMetrics>) {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(store.clone()),
        LogSegmentFetcher::new(store.clone()),
        ravel_sql::SpanSegmentFetcher::new(store.clone()),
        sql_config,
        1 << 30,
    );
    let query_accounting = Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
        std::collections::HashSet::new(),
    ));
    let app = router(SqlState {
        executor: Arc::new(executor),
        tenant_resolver: Arc::new(StaticBearerTokenResolver::new(tokens)),
        store,
        clock: Arc::new(FixedClock),
        max_deadline,
        query_accounting: Arc::clone(&query_accounting),
        query_admission: ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        audit_sink: Arc::new(ravel_maintain::NoopQueryAuditSink),
    });
    (app, query_accounting)
}

/// The one row in `outcome_snapshot()` matching `status`, or a panic naming
/// what was there instead -- so a wrong-status regression fails with the
/// actual rows, not just "not found".
fn only_outcome_row(
    query_accounting: &ravel_server::metrics::QueryAccountingMetrics,
    status: ravel_server::metrics::QueryOutcomeStatus,
) -> ravel_server::metrics::QueryOutcomeRow {
    let rows = query_accounting.outcome_snapshot();
    let matching: Vec<_> = rows.iter().filter(|r| r.status == status).collect();
    assert_eq!(
        matching.len(),
        1,
        "expected exactly one {status:?} row, got: {rows:?}"
    );
    *matching[0]
}

/// A query that reads real objects and then fails must record the actual
/// bytes it read, not zero. `TooManyBytesScanned` is the one `SqlError`
/// variant (besides `RequestBudgetExceeded`) that carries an exact figure the
/// executor measured, so the test proves the recorded figure against a
/// dynamically-learned baseline rather than a hand-computed magic number: the
/// baseline run (unbounded budget) and the tripped run read the identical
/// fixture through the identical query, so their real bytes-scanned totals
/// must be identical, and the trip fires only after that real fetch
/// completed (`crates/ravel-sql/src/scan.rs`'s `prepare_partition`, out of
/// this task's scope, checks the running total once per completed segment
/// fetch, mirroring the same incremental checkpoint
/// `ravel_query::segment_admission` uses for PromQL).
#[tokio::test]
async fn a_query_that_reads_objects_then_fails_records_the_bytes_it_actually_read() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    let query = "SELECT ts, value FROM samples ORDER BY ts";

    // Baseline: an unbounded run records the real bytes-scanned total on
    // success.
    let (baseline_app, baseline_accounting) =
        build_router_with_config(Arc::clone(&store), tokens(&[("acme-token", "acme")]), {
            let mut cfg = SqlConfig::default();
            cfg.engine.max_bytes_scanned = ravel_query::ByteLimit::Unlimited;
            cfg
        });
    let (status, value) = post_json(&baseline_app, "acme-token", query).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "baseline query must succeed: {value}"
    );
    let baseline = only_outcome_row(
        &baseline_accounting,
        ravel_server::metrics::QueryOutcomeStatus::Success,
    );
    assert!(
        baseline.counters.s3_bytes > 0,
        "the query must have read real bytes for this test to be meaningful"
    );

    // Same fixture, same query, budget set one byte below the baseline's real
    // total: the fetch that already happened is what trips the check, so the
    // error's `scanned` figure must equal the baseline's real total exactly.
    let (tripped_app, tripped_accounting) =
        build_router_with_config(Arc::clone(&store), tokens(&[("acme-token", "acme")]), {
            let mut cfg = SqlConfig::default();
            cfg.engine.max_bytes_scanned =
                ravel_query::ByteLimit::Bounded(baseline.counters.s3_bytes - 1);
            cfg
        });
    let (status, value) = post_json(&tripped_app, "acme-token", query).await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "a budget trip must be a client-visible error, not silently succeed: {value}"
    );

    let errored = only_outcome_row(
        &tripped_accounting,
        ravel_server::metrics::QueryOutcomeStatus::Error,
    );
    assert_eq!(
        errored.counters.s3_bytes, baseline.counters.s3_bytes,
        "the failed query's recorded bytes must match what it actually read, not zero \
         and not an estimate"
    );
    assert_eq!(errored.counters.queries, 1);
    // No Success or Canceled row: the query recorded exactly once, as Error.
    assert!(
        tripped_accounting
            .outcome_snapshot()
            .iter()
            .all(|r| r.status == ravel_server::metrics::QueryOutcomeStatus::Error)
    );
}

/// Publish the single-segment metrics fixture into `store` and run `query`
/// through a plain (ungated) router to success, returning that run's recorded
/// total requests and bytes plus the data object's byte size.
///
/// The timeout and cancellation tests hold the data-object GET open with a
/// `FaultStore` gate, so the query never receives those bytes. Its recorded
/// cost must then be exactly this success cost with the held object's bytes
/// subtracted, while the request count is unchanged -- because a GET is counted
/// at issue, so the held request is counted even though it never completed.
/// Deriving the expected figures from a real successful run keeps them exact
/// without a hand-computed magic number.
async fn baseline_cost_and_object_size(query: &str) -> (u64, u64, u64) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;

    let (app, accounting) = build_router_with_config(
        Arc::clone(&store),
        tokens(&[("acme-token", "acme")]),
        SqlConfig::default(),
    );
    let (status, value) = post_json(&app, "acme-token", query).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "baseline query must succeed: {value}"
    );
    let baseline = only_outcome_row(
        &accounting,
        ravel_server::metrics::QueryOutcomeStatus::Success,
    );

    let object_size = data_object_size(store.as_ref()).await;
    assert!(
        baseline.counters.s3_bytes > object_size,
        "the whole-object read's bytes must dominate the recorded total for the \
         subtraction below to be meaningful"
    );
    assert!(
        baseline.counters.s3_requests >= 1,
        "the baseline must have issued at least one store request"
    );
    (
        baseline.counters.s3_requests,
        baseline.counters.s3_bytes,
        object_size,
    )
}

/// Byte size of the single published `.rseg` data object in `store`. The
/// fixture publishes exactly one data object; catalog records carry no `rseg`
/// key, so the filter is unambiguous.
async fn data_object_size(store: &dyn ObjectStoreBackend) -> u64 {
    let metas = list_all(store, "").await.expect("list objects");
    let data: Vec<_> = metas.iter().filter(|m| m.key.contains("rseg")).collect();
    assert_eq!(
        data.len(),
        1,
        "the fixture must publish exactly one data object, found: {:?}",
        data.iter().map(|m| &m.key).collect::<Vec<_>>()
    );
    data[0].size
}

/// A query that trips its wall deadline while a real GET is outstanding records
/// `Timeout` with the exact cost it incurred up to that instant, not zeros. A
/// `FaultStore` gate holds the data-object GET open forever, so the deadline
/// fires with that GET issued but unfinished. The recorded request count equals
/// the successful run's (the held GET was counted the moment it was issued),
/// and the recorded byte count equals the successful run's minus the object's
/// bytes, which never transferred.
#[tokio::test]
async fn a_query_that_exceeds_its_deadline_records_the_cost_it_incurred() {
    let query = "SELECT ts, value FROM samples ORDER BY ts";
    let (baseline_requests, baseline_bytes, object_size) =
        baseline_cost_and_object_size(query).await;

    let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::default()));
    let tenant = TenantId::new("acme".to_string());
    publish_segment(fault.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    // Hold every data-object GET open forever. Catalog resolve reads no `.rseg`
    // object, so it completes and the query parks on the one data GET the fetch
    // issues; the wall deadline then fires while that GET is outstanding.
    let gate = fault.hold(Op::Get, Some("rseg".to_string()), Occurrence::Always);
    let store: Arc<dyn ObjectStoreBackend> = fault;

    let (app, query_accounting) = build_router_with_config_and_deadline(
        store,
        tokens(&[("acme-token", "acme")]),
        SqlConfig::default(),
        Duration::from_millis(500),
    );

    let (status, value) = post_json(&app, "acme-token", query).await;
    assert_eq!(
        status,
        StatusCode::GATEWAY_TIMEOUT,
        "a deadline trip must reach the client as a timeout status: {value}"
    );
    assert!(
        gate.held_count() >= 1,
        "the data GET must have been issued and held; the fault fired"
    );

    let timed_out = only_outcome_row(
        &query_accounting,
        ravel_server::metrics::QueryOutcomeStatus::Timeout,
    );
    assert_eq!(timed_out.counters.queries, 1);
    assert_eq!(
        timed_out.counters.s3_requests, baseline_requests,
        "the timed-out query counts the GET it issued before the deadline, exactly \
         as the successful run did"
    );
    assert_eq!(
        timed_out.counters.s3_bytes,
        baseline_bytes - object_size,
        "the timed-out query records every byte it read except the held object's, \
         which never transferred"
    );
    // Recorded exactly once, as Timeout: no zero-cost Canceled or Error row.
    assert!(
        query_accounting
            .outcome_snapshot()
            .iter()
            .all(|r| r.status == ravel_server::metrics::QueryOutcomeStatus::Timeout)
    );
}

/// The request future being DROPPED mid-flight (a client disconnect while a
/// real GET is outstanding), not merely returning an error, records `Canceled`
/// with the exact cost it incurred, not zeros. A `FaultStore` gate holds the
/// data GET open; the test waits until it is genuinely held, then aborts the
/// request task, dropping the whole `run` future -- `CostGuard`'s `Drop`
/// records the live cost. axum drops the per-request future the same way the
/// instant a client disconnects. The counts match the successful run's minus
/// the held object's bytes, which never transferred.
#[tokio::test]
async fn a_dropped_request_future_records_the_cost_it_incurred() {
    let query = "SELECT ts, value FROM samples ORDER BY ts";
    let (baseline_requests, baseline_bytes, object_size) =
        baseline_cost_and_object_size(query).await;

    let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::default()));
    let tenant = TenantId::new("acme".to_string());
    publish_segment(fault.as_ref(), &tenant, 0, "m", &[(100, 1.0), (200, 2.5)]).await;
    let gate = fault.hold(Op::Get, Some("rseg".to_string()), Occurrence::Always);
    let store: Arc<dyn ObjectStoreBackend> = fault;

    let (app, query_accounting) = build_router_with_config(
        store,
        tokens(&[("acme-token", "acme")]),
        SqlConfig::default(),
    );

    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer acme-token")
        .body(Body::from(body(
            "SELECT ts, value FROM samples ORDER BY ts",
        )))
        .expect("build request");

    let task = tokio::spawn(async move { app.oneshot(request).await });

    // Wait until the data GET is genuinely parked inside the store. Bounded on
    // purpose: if a future change serves this read without a GET, this fails
    // loudly instead of hanging until the CI job times out.
    tokio::time::timeout(Duration::from_secs(30), gate.wait_until_held(1))
        .await
        .expect(
            "the request must reach a held data GET; if it no longer issues one, \
             this test's premise is stale",
        );
    assert_eq!(
        gate.held_count(),
        1,
        "exactly one data GET is held; the fault fired"
    );

    // Abort, never releasing: the run future -- including `run`'s local
    // `cost_guard` -- is dropped mid-`.await`, exactly as a real client
    // disconnect would drop it.
    task.abort();
    let joined = task.await;
    assert!(
        joined.is_err() && joined.unwrap_err().is_cancelled(),
        "the request future must have been aborted, not completed"
    );

    let canceled = only_outcome_row(
        &query_accounting,
        ravel_server::metrics::QueryOutcomeStatus::Canceled,
    );
    assert_eq!(canceled.counters.queries, 1);
    assert_eq!(
        canceled.counters.s3_requests, baseline_requests,
        "the dropped query counts the GET it issued before the drop, exactly as \
         the successful run did"
    );
    assert_eq!(
        canceled.counters.s3_bytes,
        baseline_bytes - object_size,
        "the dropped query records every byte it read except the held object's, \
         which never transferred"
    );
    // The only fold that happened was the Drop path.
    assert!(
        query_accounting
            .outcome_snapshot()
            .iter()
            .all(|r| r.status == ravel_server::metrics::QueryOutcomeStatus::Canceled)
    );
}

/// The tenant's one declared column: a `Str`-typed `name`.
fn declared_source() -> Arc<dyn DeclaredColumnSource> {
    Arc::new(StaticDeclaredColumns::new(vec![DeclaredColumn::new(
        "name",
        DeclaredType::Str,
    )]))
}

/// A `LogRecord` on `service` carrying a record-level `name` attribute, so
/// the declared `name` column resolves from the record.
fn log_record_named(service: &str, ts: i64, name: &str) -> LogRecord {
    let mut record = log_record(service, ts, "b");
    record.attrs = vec![("name".to_string(), AttrValue::Str(name.to_string()))];
    record
}

/// A [`SqlState`] whose executor resolves the declared `name` column for
/// every tenant.
fn sql_state_with_declared(
    store: Arc<dyn ObjectStoreBackend>,
    tokens: HashMap<String, TenantId>,
) -> SqlState {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(store.clone()),
        LogSegmentFetcher::new(store.clone()),
        ravel_sql::SpanSegmentFetcher::new(store.clone()),
        SqlConfig::default(),
        1 << 30,
    )
    .with_declared_column_source(declared_source());
    SqlState {
        executor: Arc::new(executor),
        tenant_resolver: Arc::new(StaticBearerTokenResolver::new(tokens)),
        store,
        clock: Arc::new(FixedClock),
        max_deadline: Duration::from_secs(30),
        query_accounting: Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
            std::collections::HashSet::new(),
        )),
        query_admission: ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        audit_sink: Arc::new(ravel_maintain::NoopQueryAuditSink),
    }
}

/// `length` over the declared `Str` column is typed `Int32`, not the
/// column's dictionary, so unary minus plans over it.
#[tokio::test]
async fn negated_length_of_a_declared_str_column_answers_over_http() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    let records = vec![
        log_record_named("api", 100, "alpha"),
        log_record_named("worker", 150, "beta"),
        log_record_named("api", 200, "alpha"),
    ];
    publish_log_segment(store.as_ref(), &tenant, 0, &records).await;

    let app = router(sql_state_with_declared(
        store,
        tokens(&[("acme-token", "acme")]),
    ));
    let (status, value) = post_json(
        &app,
        "acme-token",
        "SELECT -length(\"name\") FROM logs ORDER BY ts",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let json_rows = value["data"]["rows"].as_array().expect("rows");
    let got: Vec<Value> = json_rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        got,
        vec![
            serde_json::json!(-5),
            serde_json::json!(-4),
            serde_json::json!(-5),
        ]
    );
}

/// Reachability for the last task of epic #360: a tenant's declared `Str`
/// column must arrive as Arrow `Dictionary(Int32, Utf8)` when queried through
/// the shipping server's real Flight SQL surface, not merely inside ravel-sql.
///
/// The assertion is on the WIRE `DataType`, not just the values, on purpose.
/// Downstream #479 (LIKE pushdown) depends on the dictionary SURVIVING to the
/// operator so it can match once per distinct value; if the Flight encoder
/// hydrated the dictionary back to plain `Utf8` in transit (the encoder's
/// default, which the public statement path overrides with
/// `DictionaryHandling::Resend`), every value assertion would still pass while
/// the optimisation silently had nothing to key on.
///
/// The decoded batch's `DataType` is compared by its `Debug` form. The
/// plain-form values are asserted over the HTTP JSON surface, which renders
/// the same dictionary column as plain strings.
#[cfg(feature = "flight-sql")]
mod flight_wire {
    use std::net::SocketAddr;

    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};
    use arrow_flight::{FlightData, FlightDescriptor};
    use futures::TryStreamExt;
    use prost::Message;
    use tokio::sync::oneshot;
    use tonic::Request;

    use super::*;

    /// A running tonic server carrying only the Flight SQL service, mirroring the
    /// in-process harness in `flight_sql.rs`.
    struct FlightServer {
        addr: SocketAddr,
        shutdown: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<()>,
    }

    impl FlightServer {
        async fn start(state: &SqlState) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let addr = listener.local_addr().expect("addr");
            let (tx, rx) = oneshot::channel::<()>();
            let ceiling = ravel_server::gc_config::flight_ceiling(
                &ravel_maintain::GcConfigValues::maintain_defaults(),
            );
            let service = ravel_server::flight::service(state, ceiling);
            let task = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .add_service(service)
                    .serve_with_incoming_shutdown(
                        tonic::transport::server::TcpIncoming::from(listener),
                        async {
                            let _ = rx.await;
                        },
                    )
                    .await
                    .expect("serve");
            });
            FlightServer {
                addr,
                shutdown: tx,
                task,
            }
        }

        async fn client(&self) -> FlightServiceClient<tonic::transport::Channel> {
            let channel = tonic::transport::Channel::from_shared(format!("http://{}", self.addr))
                .expect("valid endpoint uri")
                .connect()
                .await
                .expect("connect");
            FlightServiceClient::new(channel)
        }

        async fn stop(self) {
            let _ = self.shutdown.send(());
            let _ = self.task.await;
        }
    }

    fn descriptor(command: &impl ProstMessageExt) -> FlightDescriptor {
        FlightDescriptor::new_cmd(command.as_any().encode_to_vec())
    }

    fn authed<T>(message: T, token: &str) -> Request<T> {
        let mut request = Request::new(message);
        let metadata = request.metadata_mut();
        metadata.insert(
            "authorization",
            format!("Bearer {token}").parse().expect("ascii"),
        );
        metadata.insert("x-ravel-start", "0".parse().expect("ascii"));
        metadata.insert(
            "x-ravel-end",
            format!("{}", NOW_NS as f64 / 1e9).parse().expect("ascii"),
        );
        request
    }

    /// Decode a `DoGet` response into its total row count and, per column, the
    /// name and the `Debug` form of the wire `DataType`.
    async fn decode_schema(stream: tonic::Streaming<FlightData>) -> (usize, Vec<(String, String)>) {
        let batches = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
            stream.map_err(|status| arrow_flight::error::FlightError::Tonic(Box::new(status))),
        )
        .try_collect::<Vec<_>>()
        .await
        .expect("decode flight data");
        let rows = batches.iter().map(|batch| batch.num_rows()).sum();
        let columns = batches
            .first()
            .map(|batch| {
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| (field.name().clone(), format!("{:?}", field.data_type())))
                    .collect()
            })
            .unwrap_or_default();
        (rows, columns)
    }

    #[tokio::test]
    async fn a_declared_str_column_arrives_dictionary_encoded_over_flight() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("acme".to_string());
        let records = vec![
            log_record_named("api", 100, "alpha"),
            log_record_named("worker", 150, "beta"),
            log_record_named("api", 200, "alpha"),
        ];
        publish_log_segment(store.as_ref(), &tenant, 0, &records).await;

        // Flight SQL surface: the declared `name` column must arrive as a
        // dictionary on the wire, proving the public statement path's
        // DictionaryHandling::Resend keeps it from being hydrated in transit.
        let state = sql_state_with_declared(Arc::clone(&store), tokens(&[("acme-token", "acme")]));
        let server = FlightServer::start(&state).await;
        let mut client = server.client().await;
        let command = CommandStatementQuery {
            query: "SELECT \"name\" FROM logs ORDER BY ts".to_string(),
            transaction_id: None,
        };
        let info = client
            .get_flight_info(authed(descriptor(&command), "acme-token"))
            .await
            .expect("flight info")
            .into_inner();
        let ticket = info
            .endpoint
            .first()
            .expect("one endpoint")
            .ticket
            .clone()
            .expect("a ticket");
        let stream = client
            .do_get(authed(ticket, "acme-token"))
            .await
            .expect("do get")
            .into_inner();
        let (rows, columns) = decode_schema(stream).await;
        server.stop().await;

        assert_eq!(rows, records.len(), "every published row comes back");
        assert_eq!(columns.len(), 1, "one projected column: name");
        assert_eq!(columns[0].0, "name");
        assert_eq!(
            columns[0].1, "Dictionary(Int32, Utf8)",
            "a declared Str column must survive the Flight wire as a dictionary, \
             not be hydrated back to plain Utf8"
        );

        // The same column over HTTP JSON renders the plain-form string values,
        // so the dictionary wire type carries exactly the plain values.
        let http_state = sql_state_with_declared(store, tokens(&[("acme-token", "acme")]));
        let app = router(http_state);
        let (status, value) =
            post_json(&app, "acme-token", "SELECT \"name\" FROM logs ORDER BY ts").await;
        assert_eq!(status, StatusCode::OK, "{value}");
        let json_rows = value["data"]["rows"].as_array().expect("rows");
        let got: Vec<Value> = json_rows.iter().map(|r| r[0].clone()).collect();
        assert_eq!(
            got,
            vec![
                serde_json::json!("alpha"),
                serde_json::json!("beta"),
                serde_json::json!("alpha"),
            ],
            "the dictionary column's values equal the plain string form"
        );
    }
}

/// [`build_router_admitted`]'s router for tenant `acme` behind `acme-token`,
/// whose executor derives its report-only I/O budgets from `budgets`.
fn build_router_io_budgets(
    store: Arc<dyn ObjectStoreBackend>,
    budgets: ravel_query::IoBudgetConfig,
) -> Router {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(store.clone()),
        LogSegmentFetcher::new(store.clone()),
        ravel_sql::SpanSegmentFetcher::new(store.clone()),
        SqlConfig::default(),
        1 << 30,
    )
    .with_io_budgets(budgets);
    let principals = HashMap::from([(
        "acme-token".to_string(),
        Principal {
            tenant: TenantId::new("acme".to_string()),
            ddl: false,
            ipcrypt: false,
            agents: false,
            agents_worker: false,
            agents_admin: false,
            subject: None,
        },
    )]);
    router(SqlState {
        executor: Arc::new(executor),
        tenant_resolver: Arc::new(StaticBearerTokenResolver::with_principals(principals)),
        store,
        clock: Arc::new(FixedClock),
        max_deadline: Duration::from_secs(30),
        query_accounting: Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
            std::collections::HashSet::new(),
        )),
        query_admission: ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        audit_sink: Arc::new(ravel_maintain::NoopQueryAuditSink),
    })
}

/// `stats.ioShape` on POST /api/v1/sql (ADR-5060 decision 7, issue #5068):
/// one unfolded commit record and its data object cost five requests, a
/// commit-rate budget of four requests per commit with no headroom or
/// overhead is crossed by exactly one, and `wouldExceed` names that budget
/// and no other, with every figure pinned. Report only: the statement's rows
/// and every other stats figure equal a run under the default budgets, which
/// the same statement stays within.
#[tokio::test]
async fn io_shape_reports_a_budget_crossed_by_one_and_leaves_rows_unchanged() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    publish_segment(store.as_ref(), &tenant, 0, "m", &[(100, 1.0), (150, 2.0)]).await;
    let statement = "SELECT ts, value FROM samples ORDER BY ts";
    let tight = ravel_query::IoBudgetConfig {
        requests_per_commit: 4,
        headroom_num: 1,
        headroom_den: 1,
        fixed_overhead: 0,
        ..ravel_query::IoBudgetConfig::default()
    };
    let (status, crossed) = post_json(
        &build_router_io_budgets(Arc::clone(&store), tight),
        "acme-token",
        statement,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{crossed}");
    let (status, within) = post_json(
        &build_router_io_budgets(Arc::clone(&store), ravel_query::IoBudgetConfig::default()),
        "acme-token",
        statement,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{within}");

    let io = &crossed["stats"]["ioShape"];
    assert_eq!(
        io["wouldExceed"],
        serde_json::json!([{
            "budget": "requestsCommitRate",
            "figure": 5,
            "limit": 4,
            "excess": 1,
        }]),
        "{io}"
    );
    assert_eq!(
        io["budgets"]["requests"],
        serde_json::json!({
            "cadence": 1_527_800,
            "commitRate": 4,
            "unfoldedSegments": 1,
            "requestsPerCommit": 4,
            "tighter": "commitRate",
        }),
        "{io}"
    );
    for budget in [
        "dependencyDepth",
        "serialListPages",
        "serviceBatches",
        "wireBytes",
    ] {
        assert_eq!(io["budgets"][budget], Value::Null, "{budget} in {io}");
    }
    let totals = &io["totals"];
    for (key, want) in [
        ("getRequests", 3),
        ("listRequests", 2),
        ("headRequests", 0),
        ("requests", 5),
        ("retriedRequests", 0),
        ("retriedWireBytes", 0),
        ("fallbackRequests", 0),
        ("fallbackWireBytes", 0),
        ("dependencyDepth", 4),
        ("serialListPages", 2),
        ("serviceBatches", 4),
    ] {
        assert_eq!(totals[key], want, "{key} in {io}");
    }
    let phases = io["phases"].as_array().expect("ioShape.phases");
    let names: Vec<&Value> = phases.iter().map(|entry| &entry["phase"]).collect();
    assert_eq!(
        names,
        ["resolve", "plan", "probe", "scan", "keyIndex", "fetch"],
        "{io}"
    );
    // Resolve: the HEAD object and the commit record GETs, the commit and
    // erasure LISTs. Plan: the whole-object data GET.
    let resolve = &phases[0];
    assert_eq!(
        [
            &resolve["getRequests"],
            &resolve["listRequests"],
            &resolve["dependencyDepth"],
            &resolve["serialListPages"],
            &resolve["serviceBatches"],
        ],
        [2, 2, 3, 2, 3],
        "{io}"
    );
    let plan = &phases[1];
    assert_eq!(
        [
            &plan["getRequests"],
            &plan["dependencyDepth"],
            &plan["serviceBatches"],
        ],
        [1, 1, 1],
        "{io}"
    );
    // Every phase's wire bytes are its `stats.phases` entry's GET bytes: no
    // retry ran, so the two count the same requests.
    for entry in phases {
        let name = entry["phase"].as_str().expect("a phase name");
        assert_eq!(
            entry["wireBytes"],
            phase(&crossed, name)["s3GetWireBytes"],
            "{name} in {io}"
        );
        assert_eq!(
            entry["getRequests"],
            phase(&crossed, name)["s3GetRequests"],
            "{name} in {io}"
        );
    }

    assert_eq!(
        within["stats"]["ioShape"]["wouldExceed"],
        serde_json::json!([])
    );
    assert_eq!(
        crossed["data"]["rows"],
        serde_json::json!([[100, 1.0], [150, 2.0]]),
        "{crossed}"
    );
    assert_eq!(crossed["data"], within["data"]);
    for section in ["phases", "io", "pruning", "accounting"] {
        assert_eq!(
            crossed["stats"][section], within["stats"][section],
            "{section}"
        );
    }
    let mut crossed_io = crossed["stats"]["ioShape"].clone();
    let mut within_io = within["stats"]["ioShape"].clone();
    for io in [&mut crossed_io, &mut within_io] {
        let map = io.as_object_mut().expect("ioShape is an object");
        map.remove("budgets");
        map.remove("wouldExceed");
    }
    assert_eq!(
        crossed_io, within_io,
        "the figures do not depend on budgets"
    );
}

/// A clock frozen past the receiver clock floor OTLP ingest enforces, which
/// [`FixedClock`] is below.
#[derive(Clone, Copy)]
struct OtlpClock(i64);

impl Clock for OtlpClock {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

const OTLP_NOW_NS: i64 = 1_700_000_000_000_000_000;
const NS_PER_SEC: i64 = 1_000_000_000;

/// Exports one cumulative histogram point per `(metric, exemplar trace id)` of
/// `points` through the OTLP metrics handler at `now_ns`. Each point carries
/// one exemplar of value 0.25, 30 seconds before `now_ns`; an empty trace id
/// is an exemplar taken outside any trace.
async fn ingest_histogram_exemplars(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    now_ns: i64,
    points: &[(&str, &[u8])],
) {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::metrics::v1::exemplar::Value as ExemplarValue;
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, Exemplar, Histogram, HistogramDataPoint, Metric, ResourceMetrics,
        ScopeMetrics, metric::Data,
    };

    let clock = OtlpClock(now_ns);
    let router = Arc::new(ravel_ingest::IngestRouter::new(
        ravel_ingest::IngestConfig {
            shard_count: 1,
            target_bytes: 8,
            flush_tick: Duration::from_millis(20),
            ..ravel_ingest::IngestConfig::default()
        },
        Arc::clone(store),
        Signal::Metrics,
        Arc::new(clock),
        Arc::new(ravel_ingest::PendingAckBudget::new(0)),
    ));
    let state = ravel_server::ingest::IngestState {
        router: Arc::clone(&router),
        limits: ravel_otlp::IngestLimits::default(),
        ack_deadline: Duration::from_secs(5),
        admission: Arc::new(ravel_ingest::AdmissionController::new(
            Arc::new(clock),
            ravel_ingest::AdmissionLimits::default(),
        )),
        recovery: None,
        provisioning: None,
        metadata_sink: None,
        normalize_metrics: Arc::new(
            ravel_server::normalize_reject_metrics::NormalizeRejectMetrics::new(),
        ),
        ipcrypt: ravel_server::ipcrypt::IpcryptPolicy::disabled(),
        budget: ravel_ingest::IngestByteBudget::shared(
            ravel_ingest::IngestByteBudgetLimit::Unlimited,
        ),
    };
    let metrics = points
        .iter()
        .map(|(name, trace_id)| Metric {
            name: (*name).to_string(),
            data: Some(Data::Histogram(Histogram {
                data_points: vec![HistogramDataPoint {
                    time_unix_nano: (now_ns - 60 * NS_PER_SEC) as u64,
                    count: 1,
                    sum: Some(0.25),
                    bucket_counts: vec![1, 0],
                    explicit_bounds: vec![0.5],
                    exemplars: vec![Exemplar {
                        time_unix_nano: (now_ns - 30 * NS_PER_SEC) as u64,
                        value: Some(ExemplarValue::AsDouble(0.25)),
                        trace_id: trace_id.to_vec(),
                        span_id: if trace_id.is_empty() {
                            Vec::new()
                        } else {
                            vec![1; 8]
                        },
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                aggregation_temporality: AggregationTemporality::Cumulative as i32,
            })),
            ..Default::default()
        })
        .collect();
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    ravel_server::ingest::handle_export(
        &state,
        tenant.clone(),
        ravel_ingest::WriteMode::Strict,
        request,
        now_ns,
    )
    .await
    .expect("metrics export");
    drop(state);
    let Ok(router) = Arc::try_unwrap(router) else {
        panic!("the metrics router is still shared");
    };
    router.shutdown().await;
}

/// Exports `spans`, each `(trace id, span id byte, name)`, through the OTLP
/// traces handler at `now_ns`.
async fn ingest_spans(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    now_ns: i64,
    spans: &[([u8; 16], u8, &str)],
) {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

    let clock = OtlpClock(now_ns);
    let router = Arc::new(ravel_ingest::SpanIngestRouter::new(
        ravel_ingest::IngestConfig {
            shard_count: 1,
            target_bytes: 8,
            flush_tick: Duration::from_millis(20),
            ..ravel_ingest::IngestConfig::default()
        },
        Arc::clone(store),
        Arc::new(clock),
        Arc::new(ravel_ingest::PendingAckBudget::new(0)),
    ));
    let state = ravel_server::traces_ingest::SpanIngestState {
        router: Arc::clone(&router),
        limits: ravel_otlp::SpanIngestLimits::default(),
        ack_deadline: Duration::from_secs(5),
        admission: Arc::new(ravel_ingest::AdmissionController::new(
            Arc::new(clock),
            ravel_ingest::AdmissionLimits::default(),
        )),
        store: Arc::clone(store),
        recovery: None,
        provisioning: None,
        normalize_metrics: Arc::new(
            ravel_server::normalize_reject_metrics::NormalizeRejectMetrics::new(),
        ),
        budget: ravel_ingest::IngestByteBudget::shared(
            ravel_ingest::IngestByteBudgetLimit::Unlimited,
        ),
        ipcrypt: ravel_server::ipcrypt::IpcryptPolicy::disabled(),
    };
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: spans
                    .iter()
                    .map(|(trace_id, span_id, name)| Span {
                        trace_id: trace_id.to_vec(),
                        span_id: vec![*span_id; 8],
                        name: (*name).to_string(),
                        start_time_unix_nano: (now_ns - 31 * NS_PER_SEC) as u64,
                        end_time_unix_nano: (now_ns - 30 * NS_PER_SEC) as u64,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    ravel_server::traces_ingest::handle_export_traces(
        &state,
        tenant.clone(),
        ravel_ingest::WriteMode::Strict,
        request,
        now_ns,
        None,
    )
    .await
    .expect("traces export");
    drop(state);
    let Ok(router) = Arc::try_unwrap(router) else {
        panic!("the spans router is still shared");
    };
    router.shutdown().await;
}

/// ADR-5697 decision 5: a metric's exemplars lead to their traces in one
/// statement. Both signals are written by the OTLP handlers and read through
/// `POST /api/v1/sql`.
///
/// `checkout` has an exemplar in the window that names `TRACE`, and one three
/// hours earlier that names it too, which only the request window excludes.
/// `payment` names another trace, which only the selector excludes. `idle` was
/// observed outside any trace.
///
/// FLIP (all-zero id): an `append_id` that stores the zero bytes gives the
/// `idle` row a trace id in the second statement.
/// FLIP (window): resolving the exemplars lane over a window that starts at
/// time zero returns the two `TRACE` spans twice in the first.
#[tokio::test]
async fn exemplars_join_spans_on_trace_id_returns_the_trace() {
    const TRACE: [u8; 16] = [0xAB; 16];
    const OTHER_TRACE: [u8; 16] = [0xCD; 16];

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("acme".to_string());
    ingest_histogram_exemplars(
        &store,
        &tenant,
        OTLP_NOW_NS - 3 * NS_PER_HOUR,
        &[("checkout", &TRACE)],
    )
    .await;
    ingest_histogram_exemplars(
        &store,
        &tenant,
        OTLP_NOW_NS,
        &[
            ("checkout", &TRACE),
            ("payment", &OTHER_TRACE),
            ("idle", &[]),
        ],
    )
    .await;
    ingest_spans(
        &store,
        &tenant,
        OTLP_NOW_NS,
        &[
            (TRACE, 1, "POST /checkout"),
            (TRACE, 2, "SELECT cart"),
            (OTHER_TRACE, 3, "POST /payment"),
        ],
    )
    .await;

    let app = {
        let catalog =
            Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
        router(SqlState {
            executor: Arc::new(SqlExecutor::new(
                catalog,
                SegmentFetcher::new(Arc::clone(&store)),
                LogSegmentFetcher::new(Arc::clone(&store)),
                ravel_sql::SpanSegmentFetcher::new(Arc::clone(&store)),
                SqlConfig::default(),
                1 << 30,
            )),
            tenant_resolver: Arc::new(StaticBearerTokenResolver::new(tokens(&[(
                "acme-token",
                "acme",
            )]))),
            store,
            clock: Arc::new(OtlpClock(OTLP_NOW_NS)),
            max_deadline: Duration::from_secs(30),
            query_accounting: Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
                std::collections::HashSet::new(),
            )),
            query_admission: ravel_query::QueryAdmissionController::shared(
                ravel_query::QueryConcurrencyLimit::Unlimited,
            ),
            audit_sink: Arc::new(ravel_maintain::NoopQueryAuditSink),
        })
    };
    let run = |query: &'static str| {
        let app = app.clone();
        async move {
            let payload = serde_json::json!({
                "query": query,
                "start": (OTLP_NOW_NS - NS_PER_HOUR) / NS_PER_SEC,
                "end": OTLP_NOW_NS / NS_PER_SEC,
            })
            .to_string();
            let (status, bytes) = post(&app, Some("acme-token"), None, payload).await;
            let value: Value = serde_json::from_slice(&bytes).expect("json");
            assert_eq!(status, StatusCode::OK, "{value}");
            value["data"]["rows"].clone()
        }
    };

    let ts = OTLP_NOW_NS - 30 * NS_PER_SEC;
    let trace = "ab".repeat(16);
    let rows = run(
        "SELECT exemplars.ts, exemplars.value, exemplars.trace_id, spans.name \
         FROM exemplars JOIN spans ON exemplars.trace_id = spans.trace_id \
         WHERE label(exemplars.labels, '__name__') = 'checkout_bucket' \
         ORDER BY spans.name",
    )
    .await;
    assert_eq!(
        rows,
        serde_json::json!([
            [ts, 0.25, trace, "POST /checkout"],
            [ts, 0.25, trace, "SELECT cart"],
        ])
    );

    let rows = run(
        "SELECT label(exemplars.labels, '__name__') AS metric, exemplars.trace_id, \
         exemplars.span_id, spans.name \
         FROM exemplars LEFT JOIN spans \
         ON exemplars.trace_id = spans.trace_id AND exemplars.span_id = spans.span_id \
         ORDER BY metric",
    )
    .await;
    assert_eq!(
        rows,
        serde_json::json!([
            ["checkout_bucket", trace, "01".repeat(8), "POST /checkout"],
            ["idle_bucket", null, null, null],
            ["payment_bucket", "cd".repeat(16), "01".repeat(8), null],
        ])
    );
}
