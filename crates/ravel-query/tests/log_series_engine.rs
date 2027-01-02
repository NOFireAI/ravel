//! Acceptance tests proving the log-derived series source (issue #1106,
//! `ravel_query::log_series`) is fully wired into the query engine and the
//! Prometheus-compatible HTTP handlers (issue #1108, ADR-1103 task T3): a
//! PromQL query naming `ravel_log_lines`/`ravel_log_bytes` is answered end to
//! end from real RLOG objects published as real `Signal::Logs` commit
//! records, through the same `Catalog`/`QueryEngine`/HTTP-router stack
//! `tests/e2e.rs` and `tests/erasure_e2e.rs` already drive for metrics.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::too_many_arguments)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use ravel_catalog::{
    Catalog, CatalogConfig, DEFAULT_CLOCK_SKEW_ALLOWANCE_NS, DEFAULT_FOLD_SAFETY_MARGIN_NS,
    DEFAULT_MAX_FLUSH_LIFETIME_NS,
};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{erasure, keys, publish, record, signal};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_promql::{InstantSample, LabelMatcher, Value};
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};
use ravel_query::distrib::client::{DistribError, SliceFetcher, SliceResponse};
use ravel_query::distrib::{Federation, RemoteCluster};
use ravel_query::http::{AppState, StaticBearerTokenResolver, router};
use ravel_query::{EngineConfig, QueryEngine, QueryError, RequestLimit};
use ravel_types::{CommitToken, Signal, TenantHash, TenantId, TimeRange};
use serde_json::Value as JsonValue;
use tower::ServiceExt;
use uuid::Uuid;

const NS: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS;
/// A fixed base far enough past the epoch that every test's fixture windows
/// (a few tens of seconds around it) sit comfortably inside `i64` ranges on
/// both the ts and ms axes, and past enough that `min_event_ts_ns`-based
/// sealing/pruning logic never mistakes it for "now".
const BASE: i64 = 1_700_000_000 * NS;
/// `now_ns` handed to every engine call: far enough past every fixture
/// timestamp that no staleness/lookback rule in the evaluator excludes a
/// sample, without depending on the wall clock (forbidden in workflow
/// scripts, and unnecessary here: the fixture is self-contained).
const NOW_NS: i64 = BASE + 3_600 * NS;
const DEADLINE: Duration = Duration::from_secs(5);

fn tenant(name: &str) -> TenantId {
    TenantId::new(name.to_string())
}

fn ms(ts_ns: i64) -> i64 {
    ts_ns / 1_000_000
}

/// The HTTP API's `time`/`start`/`end` params are Prometheus-style unix
/// seconds (`parse_timestamp_ms` treats a bare number as seconds and
/// converts to milliseconds internally), unlike the engine's direct
/// `instant`/`range` methods, which take milliseconds directly.
fn secs(ts_ns: i64) -> i64 {
    ts_ns / 1_000_000_000
}

fn identity(tenant_hash: TenantHash, seq: u64) -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: [3u8; 16],
        writer_epoch: 1,
        writer_seq: seq,
    }
}

/// A log record on the stream identified by `resource`, with the given
/// severity, body, and record-level attributes (used by the erasure test to
/// carry a `user.id` attribute matching a pending erasure predicate).
fn record(
    resource: &[(&str, AttrValue)],
    ts: i64,
    severity: &str,
    body: &str,
    record_attrs: &[(&str, &str)],
) -> LogRecord {
    let resource: Vec<(String, AttrValue)> = resource
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    let attrs: Vec<(String, AttrValue)> = record_attrs
        .iter()
        .map(|(k, v)| (k.to_string(), AttrValue::Str(v.to_string())))
        .collect();
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: severity.into(),
        body: body.into(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs,
    }
}

/// Writes one real RLOG object (via `RlogWriter`) and publishes a real
/// `Signal::Logs` commit record for it onto `store`, computing every commit
/// field by hand from `records` exactly as an ingest sink would (mirrors
/// `services/ravel-cli/tests/catalog_signal.rs`'s `publish_rlog`,
/// generalized to a caller-supplied record set spanning multiple streams).
/// Returns the published record's `CommitToken`, so a caller can force the
/// catalog to resolve this exact segment via `min_tokens` regardless of
/// whether it overlaps a query's time window.
async fn publish_log_segment(
    store: &MemoryStore,
    tenant_hash: TenantHash,
    seq: u64,
    records: &[LogRecord],
) -> CommitToken {
    let mut writer = RlogWriter::new(RlogConfig::default(), identity(tenant_hash, seq));
    for r in records {
        writer.push(r.clone()).expect("push log record");
    }
    let object = bytes::Bytes::from(writer.finish().expect("finish rlog"));
    let content_hash = *blake3::hash(&object).as_bytes();

    let min_ts = records.iter().map(|r| r.ts_ns).min().expect("nonempty");
    let max_ts = records.iter().map(|r| r.ts_ns).max().expect("nonempty");
    let min_observed = records
        .iter()
        .map(|r| r.observed_ts_ns)
        .min()
        .expect("nonempty");
    let max_observed = records
        .iter()
        .map(|r| r.observed_ts_ns)
        .max()
        .expect("nonempty");
    let series_count = records
        .iter()
        .map(|r| r.stream_id)
        .collect::<std::collections::HashSet<_>>()
        .len() as u64;

    let commit = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Logs,
        shard: 0,
        writer_id: Uuid::from_bytes([3u8; 16]),
        writer_epoch: 1,
        writer_seq: seq,
        object_size: object.len() as u64,
        content_hash,
        sample_count: records.len() as u64,
        series_count,
        min_event_ts_ns: min_ts,
        max_event_ts_ns: max_ts,
        min_ingest_ts_ns: min_observed,
        max_ingest_ts_ns: max_observed,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns: max_observed,
        ingest_hour_bucket: u32::try_from(max_observed / NS_PER_HOUR).expect("fits u32"),
    })
    .expect("valid logs commit record");
    let data_key = keys::reconstruct_data_key(&commit).expect("data key");
    publish::put_data_object(store, &data_key, object)
        .await
        .expect("put rlog data object");
    publish::publish(store, &commit, &RetryPolicy::default())
        .await
        .expect("publish logs commit record")
}

/// The two-stream, two-object fixture every test in this file builds on.
///
/// Object 1 (`fixture-a`): stream `s1` (`service.name=api`) with 5 ERROR
/// records at ts `BASE+0..=BASE+3*NS` (`BASE+2*NS` shared by two records) and
/// 3 INFO records at `BASE+4*NS..=BASE+6*NS`; the first two ERROR records
/// carry `user.id=u1` (for the pending-erasure test) and bodies "abc"/"de"
/// (regex fixture bodies, 3 and 2 bytes); the rest are 1-byte bodies "x".
/// Object 2 (`fixture-b`): stream `s2` (`service.name=worker`) with 4 ERROR
/// records at `BASE+7*NS..=BASE+10*NS`, each a 1-byte body "y".
///
/// `s1`/ERROR byte total: 3 + 2 + 1 + 1 + 1 = 8. `s1`/INFO byte total: 3.
/// `s2`/ERROR byte total: 4. `job="api"` total lines: 8. `job="worker"` total
/// lines: 4.
async fn fixture(store: &MemoryStore, tenant_hash: TenantHash) {
    let s1 = [("service.name", AttrValue::Str("api".to_string()))];
    let s2 = [("service.name", AttrValue::Str("worker".to_string()))];

    let a = vec![
        record(&s1, BASE, "ERROR", "abc", &[("user.id", "u1")]),
        record(&s1, BASE + NS, "ERROR", "de", &[("user.id", "u1")]),
        record(&s1, BASE + 2 * NS, "ERROR", "x", &[]),
        record(&s1, BASE + 2 * NS, "ERROR", "x", &[]),
        record(&s1, BASE + 3 * NS, "ERROR", "x", &[]),
        record(&s1, BASE + 4 * NS, "INFO", "x", &[]),
        record(&s1, BASE + 5 * NS, "INFO", "x", &[]),
        record(&s1, BASE + 6 * NS, "INFO", "x", &[]),
    ];
    let b = vec![
        record(&s2, BASE + 7 * NS, "ERROR", "y", &[]),
        record(&s2, BASE + 8 * NS, "ERROR", "y", &[]),
        record(&s2, BASE + 9 * NS, "ERROR", "y", &[]),
        record(&s2, BASE + 10 * NS, "ERROR", "y", &[]),
    ];
    publish_log_segment(store, tenant_hash, 0, &a).await;
    publish_log_segment(store, tenant_hash, 1, &b).await;
}

/// Publishes one RSEG segment carrying `target_rps{job="api"}` = `value` at
/// `ts`, for the log/metrics binop test. Mirrors `tests/e2e.rs`'s
/// `publish_segment`/`series_input`.
async fn publish_metric(
    store: &MemoryStore,
    tenant_id: &TenantId,
    tenant_hash: TenantHash,
    ts: i64,
    value: f64,
) {
    publish_metric_named(store, tenant_id, tenant_hash, "target_rps", 0, ts, value).await;
}

/// Same as `publish_metric`, naming the metric explicitly and taking an
/// explicit `writer_seq`: used to publish a second, unrelated series so a
/// postings-pruned resolve has something real to prune (issue #1214 finding
/// 1's plan-class test needs the metrics lane to resolve as
/// `SelectiveIndexed`, not `ExhaustiveScan`). Distinct `writer_seq` values
/// keep each call's `SegmentIdentity`/`NewCommitRecord` from colliding when
/// two segments share the same writer id.
async fn publish_metric_named(
    store: &MemoryStore,
    tenant_id: &TenantId,
    tenant_hash: TenantHash,
    metric: &str,
    writer_seq: u64,
    ts: i64,
    value: f64,
) {
    use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
    use ravel_types::{Label, LabelSet, Sample, SeriesId};

    let labels = LabelSet::new(vec![
        Label {
            name: "__name__".to_string(),
            value: metric.to_string(),
        },
        Label {
            name: "job".to_string(),
            value: "api".to_string(),
        },
    ])
    .expect("valid labels");
    let series_id = SeriesId::compute(tenant_id, metric, &labels).expect("series id");
    let input = SeriesInput {
        series_id,
        labels,
        samples: vec![Sample { ts_ns: ts, value }],
    };
    let seg_identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: Uuid::from_bytes([4u8; 16]).to_string(),
        writer_epoch: 1,
        writer_seq,
    };
    let written = SegmentWriter::write(
        vec![input],
        seg_identity,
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
        writer_id: Uuid::from_bytes([4u8; 16]),
        writer_epoch: 1,
        writer_seq,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: ts,
        ingest_hour_bucket: u32::try_from(ts / NS_PER_HOUR).expect("fits u32"),
    })
    .expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    publish::put_data_object(store, &data_key, written.bytes)
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

fn build_engine(store: Arc<MemoryStore>, config: EngineConfig) -> (QueryEngine, TenantId) {
    let tid = tenant("tenant-a");
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let catalog =
        Arc::new(Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog"));
    (QueryEngine::new(catalog, backend, config), tid)
}

fn build_router(store: Arc<MemoryStore>, config: EngineConfig, tenant_id: &TenantId) -> Router {
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let catalog =
        Arc::new(Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog"));
    let engine = Arc::new(QueryEngine::new(catalog, backend, config));
    let mut tokens = HashMap::new();
    tokens.insert("secret-a".to_string(), tenant_id.clone());
    let state = AppState::new(engine, Arc::new(StaticBearerTokenResolver::new(tokens)));
    router(state)
}

fn encode_query_param(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

async fn call(app: &Router, uri: &str, auth: Option<&str>) -> (StatusCode, JsonValue) {
    let mut builder = Request::builder().method("GET").uri(uri);
    if let Some(token) = auth {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    let request = builder.body(Body::empty()).expect("build request");
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("oneshot is infallible");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let json: JsonValue = serde_json::from_slice(&body).expect("parse response json");
    (status, json)
}

fn vector_results(body: &JsonValue) -> &Vec<JsonValue> {
    body["data"]["result"]
        .as_array()
        .expect("vector result array")
}

fn label<'a>(sample: &'a InstantSample, name: &str) -> Option<&'a str> {
    sample.labels.get(name)
}

async fn put_dreq(
    store: &MemoryStore,
    tenant_hash: TenantHash,
    matchers: &[(&str, &str)],
    window_start_ns: i64,
    window_end_ns: i64,
) {
    let request_id = Uuid::new_v4();
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: tenant_hash.0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 1,
        predicate: matchers
            .iter()
            .map(|(k, v)| ErasurePredicateMatcher {
                key: (*k).to_string(),
                value: (*v).to_string(),
            })
            .collect(),
        window_start_ns,
        window_end_ns,
        reason: String::new(),
    };
    let key = keys::erasure_request_key(&tenant_hash, Signal::Logs, request_id).expect("dreq key");
    store
        .put(
            &key,
            erasure::encode_request(&request),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put dreq");
}

// ---------------------------------------------------------------------------
// Core value contract: lines, bytes, range, regex.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn log_lines_aggregated_by_job_matches_the_fixture_totals() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());

    let (value, _coverage) = engine
        .instant(
            th,
            "sum by (job) (count_over_time(ravel_log_lines[1h]))",
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");
    let Value::Vector(vector) = value else {
        panic!("expected vector");
    };
    let mut totals: Vec<(String, f64)> = vector
        .iter()
        .map(|s| (label(s, "job").expect("job label").to_string(), s.value))
        .collect();
    totals.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        totals,
        vec![("api".to_string(), 8.0), ("worker".to_string(), 4.0)]
    );
}

#[tokio::test]
async fn log_bytes_summed_across_severities_matches_the_fixture_total() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());

    // `job="api"` splits into two series by `severity_text` (ERROR: 5
    // records, bytes 3+2+1+1+1=8; INFO: 3 records, bytes 1+1+1=3), so the
    // outer `sum` is required to see the combined 11-byte total across both.
    let (value, _coverage) = engine
        .instant(
            th,
            r#"sum(sum_over_time(ravel_log_bytes{job="api"}[1h]))"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");
    let Value::Vector(vector) = value else {
        panic!("expected vector");
    };
    assert_eq!(vector.len(), 1);
    assert!(
        (vector[0].value - 11.0).abs() < 1e-9,
        "expected 11 bytes total, got {}",
        vector[0].value
    );
}

#[tokio::test]
async fn body_regex_matcher_selects_only_matching_lines() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());

    // Only "abc" and "de" (the two `user.id=u1` records) match `^[a-e]+$`;
    // the other three ERROR bodies are all "x".
    let (value, _coverage) = engine
        .instant(
            th,
            r#"count_over_time(ravel_log_lines{job="api",severity_text="ERROR",__body__=~"^[a-e]+$"}[1h])"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");
    let Value::Vector(vector) = value else {
        panic!("expected vector");
    };
    assert_eq!(vector.len(), 1);
    assert!((vector[0].value - 2.0).abs() < 1e-9);
}

#[tokio::test]
async fn range_query_straddling_a_shared_timestamp_counts_both_records_at_it() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());

    // `s1`/ERROR carries records at BASE+0,1,2,2,3 (ts=BASE+2*NS shared by
    // two distinct records). A `[4s]` window straddling that shared
    // timestamp must count both copies, not collapse them to one: at
    // t=BASE+2s the window (t-4s, t] holds ts 0,1,2,2 (4 samples); at
    // t=BASE+3s it holds ts 0,1,2,2,3 (5 samples) -- the shared timestamp's
    // second copy is counted at both steps, proving it was never
    // deduplicated away.
    let (value, _coverage) = engine
        .range(
            th,
            r#"count_over_time(ravel_log_lines{job="api",severity_text="ERROR"}[4s])"#,
            ms(BASE + 2 * NS),
            ms(BASE + 3 * NS),
            1_000,
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");
    let Value::Matrix(matrix) = value else {
        panic!("expected matrix");
    };
    assert_eq!(matrix.len(), 1);
    let samples = &matrix[0].1;
    let values: Vec<f64> = samples.iter().map(|s| s.value).collect();
    assert_eq!(values, vec![4.0, 5.0]);
}

// ---------------------------------------------------------------------------
// Binop between a log series and a published metrics series.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn binop_between_aggregated_log_series_and_a_metrics_series() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    publish_metric(&store, &tid, th, BASE + 2 * NS, 3.0).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());

    let (value, _coverage) = engine
        .instant(
            th,
            r#"sum by (job) (count_over_time(ravel_log_lines{job="api"}[1h])) - target_rps{job="api"}"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");
    let Value::Vector(vector) = value else {
        panic!("expected vector");
    };
    assert_eq!(vector.len(), 1);
    assert!(
        (vector[0].value - 5.0).abs() < 1e-9,
        "8 log lines - 3 rps = 5"
    );
}

/// The same log/metrics binop as
/// `binop_between_aggregated_log_series_and_a_metrics_series`, but with a
/// second, unrelated metric segment and postings built for `Signal::Metrics`
/// so the metrics lane resolves with real pruning (`segments_pruned > 0`,
/// `PlanClass::SelectiveIndexed`). Issue #1214 finding 1's bug was that the
/// log lane unconditionally reported `PlanClass::ExhaustiveScan` regardless
/// of what it itself resolved -- the log lane's `resolve_unadmitted` call
/// always passes `name_filter: None`, so its own `segments_pruned` is
/// structurally always 0 and it has no basis to claim any class at all, let
/// alone the most severe one -- which would have dragged this query's
/// overall `plan_class` from `SelectiveIndexed` up to `ExhaustiveScan` by
/// `merge_plan_class`'s most-severe-wins rule, even though the log lane
/// resolved its own segments outside of any selector-based pruning. The fix
/// reports the log lane's contribution as `Unclassified`, which ranks below
/// `SelectiveIndexed`, so the metrics lane's real classification survives
/// the merge unharmed.
#[tokio::test]
async fn log_lane_never_escalates_a_selectively_indexed_metrics_lane_to_exhaustive_scan() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    publish_metric(&store, &tid, th, BASE + 2 * NS, 3.0).await;
    // Unrelated metric segment: pruned for the `target_rps` selector once
    // postings are built, fetched for a selector that names it instead.
    publish_metric_named(&store, &tid, th, "other_metric", 1, BASE + 2 * NS, 99.0).await;

    let backend: Arc<dyn ObjectStoreBackend> = store;
    let catalog = Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog");

    let hour = u32::try_from(BASE / NS_PER_HOUR).expect("hour fits u32");
    let fold_now_ns = (i64::from(hour) + 1) * NS_PER_HOUR
        + DEFAULT_MAX_FLUSH_LIFETIME_NS
        + DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
        + DEFAULT_FOLD_SAFETY_MARGIN_NS;
    let report = catalog
        .fold(&th, Signal::Metrics, Uuid::new_v4(), fold_now_ns, &[], None)
        .await
        .expect("fold");
    assert!(
        report.postings_built,
        "postings must build for this test to exercise pruning at all"
    );

    let engine = QueryEngine::new(Arc::new(catalog), backend, EngineConfig::default());

    let (_value, stats) = engine
        .instant_with_stats(
            th,
            r#"sum by (job) (count_over_time(ravel_log_lines{job="api"}[1h])) - target_rps{job="api"}"#,
            ms(BASE + 20 * NS),
            &[],
            fold_now_ns,
            DEADLINE,
        )
        .await
        .expect("query succeeds");

    assert_eq!(
        stats.segments_pruned, 2,
        "1 from the metrics lane's own unrelated-segment postings prune, plus 1 from the log \
         lane's own fetch_log_series pruning the job=\"worker\" fixture segment (its \
         STREAM_DIR doesn't match this query's job=\"api\" matcher); the log lane's own \
         catalog resolve still contributes 0 (name_filter: None never prunes there)"
    );
    assert_eq!(
        stats.io_shape.plan_class,
        ravel_query::io_shape::PlanClass::SelectiveIndexed,
        "the log lane resolved zero segments of its own choosing (name_filter: None never \
         prunes), and must not escalate the metrics lane's real SelectiveIndexed class to \
         ExhaustiveScan"
    );
}

/// `unfolded_records_served_from_cache` is a SUM over the two lanes, and the
/// log lane's term is the one no other test pins: the metrics-lane tests
/// exercise the other `into_shape` call site only.
///
/// The fixture makes the two adjacent `u64` arguments of that call differ on
/// purpose. Three log commit records sit in the resolve's padded listing
/// window and are prewarmed; only two of them name a segment this query's
/// range overlaps, so `include_l0_if_overlaps` drops the third and it never
/// becomes a resolved segment. The metrics lane contributes to neither count,
/// its records having been folded into a snapshot part.
///
/// FLIP: in `engine.rs`'s log-lane `into_shape` call, replacing
/// `log_resolve_snapshot.commit_record_cache_hits` with `0` makes the warm
/// figure 0, and transposing that argument with the segment one makes it 2.
/// Both fail the warm assertions below.
#[tokio::test]
async fn mixed_lane_records_served_from_cache_sums_the_log_lane_term() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    // A third log commit record in the same ingest hour, so the resolve's
    // listing pass prewarms it, carrying a record after this query's range end
    // so nothing of it is resolved as a segment.
    let s1 = [("service.name", AttrValue::Str("api".to_string()))];
    let late = vec![record(&s1, BASE + 30 * NS, "ERROR", "z", &[])];
    publish_log_segment(&store, th, 2, &late).await;
    publish_metric(&store, &tid, th, BASE + 2 * NS, 3.0).await;

    let backend: Arc<dyn ObjectStoreBackend> = store;
    let catalog = Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog");

    let hour = u32::try_from(BASE / NS_PER_HOUR).expect("hour fits u32");
    let fold_now_ns = (i64::from(hour) + 1) * NS_PER_HOUR
        + DEFAULT_MAX_FLUSH_LIFETIME_NS
        + DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
        + DEFAULT_FOLD_SAFETY_MARGIN_NS;
    catalog
        .fold(&th, Signal::Metrics, Uuid::new_v4(), fold_now_ns, &[], None)
        .await
        .expect("fold");

    let engine = QueryEngine::new(Arc::new(catalog), backend, EngineConfig::default());
    let query =
        r#"sum by (job) (count_over_time(ravel_log_lines{job="api"}[1h])) - target_rps{job="api"}"#;

    let (_value, cold) = engine
        .instant_with_stats(th, query, ms(BASE + 20 * NS), &[], fold_now_ns, DEADLINE)
        .await
        .expect("cold query succeeds");
    assert_eq!(
        cold.io_shape.unfolded_records_served_from_cache, 0,
        "nothing is resident before the first query, so every commit record this resolve \
         prewarms is a miss"
    );

    let (_value, warm) = engine
        .instant_with_stats(th, query, ms(BASE + 20 * NS), &[], fold_now_ns, DEADLINE)
        .await
        .expect("warm query succeeds");
    assert_eq!(
        warm.io_shape.unfolded_records_served_from_cache, 3,
        "the log lane's resolve prewarms all three log commit records in the padded listing \
         window and finds every one resident; the metrics lane adds none, its records being \
         folded into a snapshot part"
    );
    assert_eq!(
        warm.io_shape.unfolded_segments_resolved, 2,
        "only two of those three records name a segment overlapping the query's range, so the \
         record count and the segment count differ and a transposed argument cannot pass"
    );
}

// ---------------------------------------------------------------------------
// Nameless selectors and ordinary metric queries never touch Signal::Logs.
// ---------------------------------------------------------------------------

/// Wraps `inner` so every `get`/`list`/`list_delimited`/`head` touching a
/// `Signal::Logs` catalog or data key panics -- a hard, provable "never
/// called" rather than a counter a test could forget to assert on.
struct PanicsOnLogsTouch {
    inner: Arc<MemoryStore>,
}

fn touches_logs(key: &str) -> bool {
    key.contains(&format!("/{}/", Signal::Logs.key_prefix())) || key.contains(".rlog")
}

#[async_trait]
impl ObjectStoreBackend for PanicsOnLogsTouch {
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
        assert!(!touches_logs(key), "unexpected GET of a logs key: {key}");
        self.inner.get(key, range).await
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
        assert!(!touches_logs(key), "unexpected HEAD of a logs key: {key}");
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
        assert!(
            !touches_logs(prefix),
            "unexpected LIST of a logs prefix: {prefix}"
        );
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
        assert!(
            !touches_logs(prefix),
            "unexpected delimited LIST of a logs prefix: {prefix}"
        );
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

#[tokio::test]
async fn nameless_selector_returns_only_metrics_series_and_never_touches_logs() {
    let mem = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&mem, th).await;
    publish_metric(&mem, &tid, th, BASE + 2 * NS, 3.0).await;

    let guarded: Arc<dyn ObjectStoreBackend> = Arc::new(PanicsOnLogsTouch { inner: mem });
    let catalog =
        Arc::new(Catalog::new(guarded.clone(), CatalogConfig::default()).expect("catalog"));
    let engine = QueryEngine::new(catalog, guarded, EngineConfig::default());

    let (series, _coverage) = engine
        .resolve_series(
            th,
            &[LabelMatcher::equal("job", "api")],
            TimeRange {
                start_ns: BASE - NS,
                end_ns: BASE + 20 * NS,
            },
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("resolve succeeds");
    assert_eq!(series.len(), 1, "only the metrics series should match");
    assert_eq!(series[0].1.get("__name__"), Some("target_rps"));
}

#[tokio::test]
async fn ordinary_named_metric_query_never_resolves_signal_logs() {
    let mem = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&mem, th).await;
    publish_metric(&mem, &tid, th, BASE + 2 * NS, 3.0).await;

    let guarded: Arc<dyn ObjectStoreBackend> = Arc::new(PanicsOnLogsTouch { inner: mem });
    let tokens = {
        let mut m = HashMap::new();
        m.insert("secret-a".to_string(), tid.clone());
        m
    };
    let catalog =
        Arc::new(Catalog::new(guarded.clone(), CatalogConfig::default()).expect("catalog"));
    let engine = Arc::new(QueryEngine::new(catalog, guarded, EngineConfig::default()));
    let state = AppState::new(engine, Arc::new(StaticBearerTokenResolver::new(tokens)));
    let app = router(state);

    let uri = format!(
        "/api/v1/query?query={}&time={}",
        encode_query_param(r#"target_rps{job="api"}"#),
        secs(BASE + 20 * NS)
    );
    let (status, body) = call(&app, &uri, Some("secret-a")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(vector_results(&body).len(), 1);
}

/// `stats.phases[].segmentsOpened` for a log selector on `GET /api/v1/query`
/// (issue #3745): both objects' footers are decoded under `plan` to read
/// their STREAM_DIR, the `worker` object is pruned there, and only the `api`
/// object is scanned, without recording a second open under `scan`.
///
/// FLIPs, in `crates/ravel-query`: dropping the `add_segments_opened` in
/// `LogSegmentFetcher::fetch_stream_dir` reads `plan` 0 and `scan` 0;
/// counting an open in `scan_carried_accounted_with_tenant_uncounted` reads
/// `scan` 1.
#[tokio::test]
async fn log_selector_on_api_v1_query_counts_each_footer_once_under_plan() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    fixture(&store, tid.hash()).await;
    let app = build_router(store, EngineConfig::default(), &tid);

    let uri = format!(
        "/api/v1/query?query={}&time={}",
        encode_query_param(r#"sum(count_over_time(ravel_log_lines{job="api"}[1h]))"#),
        secs(BASE + 20 * NS)
    );
    let (status, body) = call(&app, &uri, Some("secret-a")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(vector_results(&body)[0]["value"][1], "8", "body: {body}");
    assert_eq!(
        segments_opened_by_phase(&body),
        [
            ("resolve", 0),
            ("plan", 2),
            ("probe", 0),
            ("scan", 0),
            ("keyIndex", 0),
            ("fetch", 0)
        ],
        "body: {body}"
    );
    // The scan did decode the matching object, from the bytes the plan read:
    // its zero is not for want of a scan.
    assert_eq!(
        phase_field(&body, "scan", "s3GetRequests"),
        0,
        "body: {body}"
    );
    assert!(
        phase_field(&body, "scan", "reusedRegionBytes") >= 1,
        "body: {body}"
    );
}

/// The count is per selector fetch, not per query (issue #3745): an
/// expression with two log selectors over the same two objects fetches once
/// per selector, and each fetch decodes both footers under `plan`, so `plan`
/// reads 2 x objects = 4. The engine does not dedupe objects across
/// selectors; a per-query count would read 2.
#[tokio::test]
async fn two_log_selectors_on_api_v1_query_count_each_footer_once_per_selector() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    fixture(&store, tid.hash()).await;
    let app = build_router(store, EngineConfig::default(), &tid);

    let uri = format!(
        "/api/v1/query?query={}&time={}",
        encode_query_param(
            r#"sum(count_over_time(ravel_log_lines{job="api"}[1h])) / sum(count_over_time(ravel_log_lines{job="worker"}[1h]))"#
        ),
        secs(BASE + 20 * NS)
    );
    let (status, body) = call(&app, &uri, Some("secret-a")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(vector_results(&body)[0]["value"][1], "2", "8 / 4: {body}");
    assert_eq!(
        segments_opened_by_phase(&body),
        [
            ("resolve", 0),
            ("plan", 4),
            ("probe", 0),
            ("scan", 0),
            ("keyIndex", 0),
            ("fetch", 0)
        ],
        "body: {body}"
    );
}

/// `stats.phases[name][key]` of a `/api/v1/query` response.
fn phase_field(body: &JsonValue, name: &str, key: &str) -> u64 {
    body["data"]["stats"]["phases"]
        .as_array()
        .unwrap_or_else(|| panic!("no phases: {body}"))
        .iter()
        .find(|p| p["phase"] == name)
        .unwrap_or_else(|| panic!("no {name} phase: {body}"))[key]
        .as_u64()
        .unwrap_or_else(|| panic!("{name}.{key} is a u64: {body}"))
}

/// `segmentsOpened` of every phase of a `/api/v1/query` response.
fn segments_opened_by_phase(body: &JsonValue) -> Vec<(&'static str, u64)> {
    ["resolve", "plan", "probe", "scan", "keyIndex", "fetch"]
        .into_iter()
        .map(|name| (name, phase_field(body, name, "segmentsOpened")))
        .collect()
}

// ---------------------------------------------------------------------------
// Budgets: max_samples / max_series -> HTTP 422.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn exceeding_max_samples_budget_for_a_log_selector_returns_422() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let config = EngineConfig {
        max_samples: 3,
        ..EngineConfig::default()
    };
    let app = build_router(store, config, &tid);

    let uri = format!(
        "/api/v1/query?query={}&time={}",
        encode_query_param(r#"ravel_log_lines{job="api"}"#),
        secs(BASE + 20 * NS)
    );
    let (status, body) = call(&app, &uri, Some("secret-a")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
    assert_eq!(body["errorType"], "execution");
}

#[tokio::test]
async fn exceeding_max_series_budget_for_a_log_selector_returns_422() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    // `job="api"` splits into 2 series (ERROR, INFO); a cap of 1 must trip.
    let config = EngineConfig {
        max_series: 1,
        ..EngineConfig::default()
    };
    let app = build_router(store, config, &tid);

    let uri = format!(
        "/api/v1/query?query={}&time={}",
        encode_query_param(r#"ravel_log_lines{job="api"}"#),
        secs(BASE + 20 * NS)
    );
    let (status, body) = call(&app, &uri, Some("secret-a")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
    assert_eq!(body["errorType"], "execution");
}

// ---------------------------------------------------------------------------
// Query-wide shared budget across two log selectors (ADR-1103 decision 4
// step 4): the same `PhaseAccounting` handle is threaded through every log
// plan's `fetch_log_series` call, so the second selector's segments are
// checked against the ceiling with the first selector's spend already
// counted.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn two_log_selectors_share_one_request_budget() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;

    // One selector alone reads each of the two objects once for its stream
    // directory, and its scan issues no request; two selectors read both
    // objects twice, so the combined count must exceed a budget of 3.
    let config = EngineConfig {
        max_s3_requests: RequestLimit::Bounded(3),
        ..EngineConfig::default()
    };
    let (engine, _tid) = build_engine(store, config);

    // `or` is PromQL's set operator: it unions the two vectors regardless of
    // label-set compatibility, so this exercises both log selectors without
    // a vector-matching error masking the budget outcome.
    let query = r#"count_over_time(ravel_log_lines{job="api"}[1h]) or count_over_time(ravel_log_lines{job="worker"}[1h])"#;
    let err = engine
        .instant(th, query, ms(BASE + 20 * NS), &[], NOW_NS, DEADLINE)
        .await
        .expect_err("combined budget must be exceeded");
    assert!(
        matches!(err, QueryError::RequestBudgetExceeded { .. }),
        "expected RequestBudgetExceeded, got {err:?}"
    );
}

// ---------------------------------------------------------------------------
// Federation: log series are never fanned out to a remote cluster, only
// flagged with a warning. A `SliceFetcher` whose `fetch` panics if called is
// a hard proof, not a counter a test could forget to assert on.
// ---------------------------------------------------------------------------

struct PanicsIfFetched;

#[async_trait]
impl SliceFetcher for PanicsIfFetched {
    async fn fetch(
        &self,
        _request: ravel_proto::queryfrag::v1::FetchRequest,
    ) -> Result<SliceResponse, DistribError> {
        panic!("a log-only query must never fan out to a remote cluster");
    }
}

#[tokio::test]
async fn log_only_query_warns_instead_of_federating() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());
    let federation = Arc::new(Federation::new(vec![RemoteCluster {
        name: "remote-1".to_string(),
        fetcher: Arc::new(PanicsIfFetched),
        tenant: None,
        skip_unavailable: false,
        soft_timeout: Duration::from_secs(1),
    }]));
    let engine = engine.with_federation(federation);

    let (_value, stats) = engine
        .instant_with_stats(
            th,
            r#"count_over_time(ravel_log_lines{job="api"}[1h])"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds without ever calling the remote fetcher");
    assert_eq!(
        stats.warnings,
        vec![
            "ravel_log_lines is answered by this cluster only; log series are not federated"
                .to_string()
        ]
    );
}

/// The same query on a coordinator whose only remote is keyed to a DIFFERENT
/// local tenant emits no warning: this tenant reaches no remote, so its whole
/// query is local and there is no fan-out the log selector was excluded from.
///
/// The case above cannot pin this on its own. Its remote is unkeyed, and an
/// unkeyed remote is reachable by every tenant, so `has_remotes_for` and a bare
/// "is a federation context installed" test agree there and the assertion holds
/// either way. Only a keyed remote the querying tenant does not match tells the
/// two apart.
#[tokio::test]
async fn log_only_query_does_not_warn_for_a_tenant_with_no_mapped_remote() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());
    let federation = Arc::new(Federation::new(vec![RemoteCluster {
        name: "remote-1".to_string(),
        fetcher: Arc::new(PanicsIfFetched),
        tenant: Some(tenant("tenant-b").hash()),
        skip_unavailable: false,
        soft_timeout: Duration::from_secs(1),
    }]));
    let engine = engine.with_federation(federation);

    let (_value, stats) = engine
        .instant_with_stats(
            th,
            r#"count_over_time(ravel_log_lines{job="api"}[1h])"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds without ever calling the remote fetcher");
    assert!(
        stats.warnings.is_empty(),
        "a tenant with no mapped remote federates nothing, so nothing was excluded from a \
         fan-out; got: {:?}",
        stats.warnings
    );
}

/// The discovery twin of the case above. `instant_with_stats` reaches one of
/// the two log-selector warning sites; `resolve_series_with_stats`, which backs
/// `/api/v1/series`, `/api/v1/labels` and `/api/v1/label/<name>/values`, reaches
/// the other. ADR-1295 decision 2 is a claim about both, and reverting either
/// one alone has to fail something.
#[tokio::test]
async fn log_discovery_does_not_warn_for_a_tenant_with_no_mapped_remote() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());
    let federation = Arc::new(Federation::new(vec![RemoteCluster {
        name: "remote-1".to_string(),
        fetcher: Arc::new(PanicsIfFetched),
        tenant: Some(tenant("tenant-b").hash()),
        skip_unavailable: false,
        soft_timeout: Duration::from_secs(1),
    }]));
    let engine = engine.with_federation(federation);

    let (series, stats) = engine
        .resolve_series_with_stats(
            th,
            &[LabelMatcher::equal("__name__", "ravel_log_lines")],
            TimeRange {
                start_ns: BASE - NS,
                end_ns: BASE + 20 * NS,
            },
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("discovery succeeds without ever calling the remote fetcher");
    assert!(
        !series.is_empty(),
        "the local log series must still be discovered, or the warning assertion below is \
         vacuous"
    );
    assert!(
        stats.warnings.is_empty(),
        "a tenant with no mapped remote federates nothing, so discovery excluded the log \
         selector from no fan-out; got: {:?}",
        stats.warnings
    );
}

// ---------------------------------------------------------------------------
// Pending erasure applies to log series through the engine, exactly as it
// does for metrics (tests/erasure_e2e.rs's pattern, `Signal::Logs` swapped
// in for `Signal::Metrics`).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pending_erasure_excludes_matching_log_records() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;

    let (value_before, _c) = {
        let (engine, _tid) = build_engine(store.clone(), EngineConfig::default());
        engine
            .instant(
                th,
                r#"count_over_time(ravel_log_lines{job="api",severity_text="ERROR"}[1h])"#,
                ms(BASE + 20 * NS),
                &[],
                NOW_NS,
                DEADLINE,
            )
            .await
            .expect("query succeeds")
    };
    let Value::Vector(before) = value_before else {
        panic!("expected vector");
    };
    assert!(
        (before[0].value - 5.0).abs() < 1e-9,
        "5 ERROR records before erasure"
    );

    // The two `user.id=u1` records (ts BASE, BASE+NS) fall inside this
    // window and must be excluded from the next resolve.
    put_dreq(&store, th, &[("user.id", "u1")], BASE - NS, BASE + 20 * NS).await;

    let (engine, _tid) = build_engine(store, EngineConfig::default());
    let (value_after, _c) = engine
        .instant(
            th,
            r#"count_over_time(ravel_log_lines{job="api",severity_text="ERROR"}[1h])"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");
    let Value::Vector(after) = value_after else {
        panic!("expected vector");
    };
    assert_eq!(after.len(), 1);
    assert!(
        (after[0].value - 3.0).abs() < 1e-9,
        "2 of 5 ERROR records erased, expected 3 remaining, got {}",
        after[0].value
    );
}

// ---------------------------------------------------------------------------
// /api/v1/series, /api/v1/labels, /api/v1/label/__name__/values,
// /api/v1/metadata for a log selector.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn series_endpoint_lists_log_series_for_a_log_selector() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let app = build_router(store, EngineConfig::default(), &tid);

    let matcher = encode_query_param(r#"ravel_log_lines{job="api"}"#);
    let window = format!("start={}&end={}", secs(BASE - NS), secs(NOW_NS));
    let uri = format!("/api/v1/series?match%5B%5D={matcher}&{window}");
    let (status, body) = call(&app, &uri, Some("secret-a")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let results = body["data"].as_array().expect("series result array");
    assert_eq!(
        results.len(),
        2,
        "job=api splits into ERROR and INFO series"
    );
    let mut severities: Vec<&str> = results
        .iter()
        .map(|s| s["severity_text"].as_str().expect("severity_text label"))
        .collect();
    severities.sort_unstable();
    assert_eq!(severities, vec!["ERROR", "INFO"]);
    for s in results {
        assert_eq!(s["__name__"], "ravel_log_lines");
        assert_eq!(s["job"], "api");
    }

    let (status, body) = call(
        &app,
        &format!("/api/v1/labels?match%5B%5D={matcher}&{window}"),
        Some("secret-a"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let mut names: Vec<&str> = body["data"]
        .as_array()
        .expect("labels array")
        .iter()
        .map(|v| v.as_str().expect("label name string"))
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        vec![
            "__name__",
            "job",
            "otel_scope_name",
            "otel_scope_version",
            "severity_text"
        ]
    );

    let (status, body) = call(
        &app,
        &format!("/api/v1/label/__name__/values?match%5B%5D={matcher}&{window}"),
        Some("secret-a"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let mut values: Vec<&str> = body["data"]
        .as_array()
        .expect("values array")
        .iter()
        .map(|v| v.as_str().expect("value string"))
        .collect();
    values.sort_unstable();
    // ADR-1103: a match[] selector naming a log metric brings in both
    // reserved names, not only the one the selector matched.
    assert_eq!(values, vec!["ravel_log_bytes", "ravel_log_lines"]);

    // No match[] at all: `__name__` values must include both reserved log
    // metric names even though nothing else in the request names them.
    let (status, body) = call(
        &app,
        &format!("/api/v1/label/__name__/values?{window}"),
        Some("secret-a"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let mut values: Vec<&str> = body["data"]
        .as_array()
        .expect("values array")
        .iter()
        .map(|v| v.as_str().expect("value string"))
        .collect();
    values.sort_unstable();
    assert!(values.contains(&"ravel_log_lines"));
    assert!(values.contains(&"ravel_log_bytes"));
}

#[tokio::test]
async fn metadata_endpoint_always_includes_the_two_reserved_log_metrics() {
    use ravel_cache::SystemClock;
    use ravel_query::http::{MetadataCache, MetadataCacheConfig};

    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let backend: Arc<dyn ObjectStoreBackend> = store;
    let catalog =
        Arc::new(Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog"));
    let engine = Arc::new(QueryEngine::new(
        catalog,
        backend.clone(),
        EngineConfig::default(),
    ));
    let cache = Arc::new(MetadataCache::new(
        backend,
        MetadataCacheConfig::default(),
        Arc::new(SystemClock),
    ));
    let mut tok = HashMap::new();
    tok.insert("secret-a".to_string(), tid);
    let state = AppState::new(engine, Arc::new(StaticBearerTokenResolver::new(tok)))
        .with_metadata_cache(cache);
    let app = router(state);

    let (status, body) = call(&app, "/api/v1/metadata", Some("secret-a")).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["data"]["ravel_log_lines"][0]["type"], "gauge");
    assert_eq!(
        body["data"]["ravel_log_lines"][0]["help"],
        "One sample per log line, value 1, derived from the logs signal at query time (ADR-1103); count_over_time counts lines."
    );
    assert_eq!(body["data"]["ravel_log_lines"][0]["unit"], "");
    assert_eq!(body["data"]["ravel_log_bytes"][0]["type"], "gauge");
    assert_eq!(
        body["data"]["ravel_log_bytes"][0]["help"],
        "One sample per log line whose value is the line body's length in bytes (ADR-1103); sum_over_time sums bytes."
    );
    assert_eq!(body["data"]["ravel_log_bytes"][0]["unit"], "bytes");
}

// ---------------------------------------------------------------------------
// Exact per-phase GET counts (pinned against observed behavior, matching
// tests/log_series.rs's own established convention for this kind of
// assertion: block layout, suffix length, and threshold config make the
// number infeasible to hand-derive from first principles).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn phase_accounting_reports_exact_get_counts_for_a_log_query() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());

    let (_value, stats) = engine
        .instant_with_stats(
            th,
            r#"count_over_time(ravel_log_lines{job="api"}[1h])"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");
    use ravel_query::QueryPhase;
    use ravel_types::accounting::AccountedOp;
    let pooled = stats.phase_accounting.pooled();
    // Pinned against observed behavior (tests/log_series.rs's own convention:
    // block layout and catalog round trips are infeasible to hand-derive).
    // Resolve: the Signal::Logs catalog snapshot resolve, generic per-query
    // overhead shared with a metrics query, not log-series-specific. Plan:
    // two GETs, one per candidate object, because stream discovery reads
    // every candidate's directory before any of them can be excluded:
    // object A's and object B's. Only A matches
    // `job="api"`; B is pruned out of the scan by that read, not before it.
    // Both objects are under the whole-object bound, so each of the two GETs
    // reads its object whole.
    // Scan: none. It decodes object A from the bytes the plan read.
    assert_eq!(
        stats
            .phase_accounting
            .phase(QueryPhase::Resolve)
            .s3_requests(AccountedOp::Get),
        3,
        "catalog snapshot resolve"
    );
    assert_eq!(
        stats
            .phase_accounting
            .phase(QueryPhase::Plan)
            .s3_requests(AccountedOp::Get),
        2,
        "one whole-object GET per candidate object"
    );
    assert_eq!(
        stats
            .phase_accounting
            .phase(QueryPhase::Probe)
            .s3_requests(AccountedOp::Get),
        0,
        "log fetch has no separate segment-catalog probe phase"
    );
    assert_eq!(
        stats
            .phase_accounting
            .phase(QueryPhase::Scan)
            .s3_requests(AccountedOp::Get),
        0,
        "object A is scanned from the bytes its plan read moved"
    );
    assert_eq!(
        pooled.s3_requests(AccountedOp::Get),
        5,
        "every GET this query issues is charged to exactly one phase"
    );
}

// ---------------------------------------------------------------------------
// Issue #1228: `stats.segments_pruned` for the logs lane must be
// `fetch_log_series`'s own per-segment pruning count, not the catalog
// resolve's `log_snapshot.segments_pruned`, which is structurally always 0
// for this lane (`resolve_unadmitted` always passes `name_filter: None`).
// ---------------------------------------------------------------------------

/// Publishes one single-record log segment on stream `job="x"` at `ts`, as
/// its own RLOG object (`writer_seq` distinguishes the five objects this
/// test publishes), returning its `CommitToken`.
async fn publish_single_record_segment(
    store: &MemoryStore,
    tenant_hash: TenantHash,
    writer_seq: u64,
    ts: i64,
) -> CommitToken {
    let s = [("service.name", AttrValue::Str("x".to_string()))];
    let records = vec![record(&s, ts, "ERROR", "x", &[])];
    publish_log_segment(store, tenant_hash, writer_seq, &records).await
}

#[tokio::test]
async fn logs_query_stats_report_the_lane_segments_pruned() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();

    // N=5 segments, one record each, all on the same `job="x"` stream so
    // only the per-segment time-window check (not stream-label pruning)
    // decides which are pruned. K=3 (seg0, seg1, seg4) lie outside the query
    // window below; seg2 (BASE+95s) and seg3 (BASE+105s) are inside it.
    //
    // `Catalog::resolve` itself already excludes a segment whose event range
    // does not overlap the query window before `fetch_log_series` ever runs
    // (`Catalog::process_bucket`'s `event_range.overlaps(&range)` filter), so
    // a segment genuinely outside the window never reaches this lane's own
    // pruning check via ordinary time-based listing. The three out-of-window
    // segments are instead forced into the resolved set via their
    // `CommitToken`s passed as `min_tokens` -- the same read-your-write path
    // a client uses to pin a specific just-published segment -- which
    // resolves by explicit key regardless of window overlap
    // (`Catalog::resolve_min_token`). `fetch_log_series` then applies its own
    // time-range check to these token-forced segments exactly as it would
    // to any other, pruning the three that don't overlap `[BASE+90s,
    // BASE+110s]`.
    let t0 = publish_single_record_segment(&store, th, 0, BASE).await;
    let t1 = publish_single_record_segment(&store, th, 1, BASE + 40 * NS).await;
    publish_single_record_segment(&store, th, 2, BASE + 95 * NS).await;
    publish_single_record_segment(&store, th, 3, BASE + 105 * NS).await;
    let t4 = publish_single_record_segment(&store, th, 4, BASE + 300 * NS).await;

    let (engine, _tid) = build_engine(store, EngineConfig::default());

    // `[20s]` at instant `BASE+110s` fetches the window `[BASE+90s,
    // BASE+110s]` (`selector_fetch_window`: `[instant - range, instant]`).
    let (_value, stats) = engine
        .instant_with_stats(
            th,
            r#"count_over_time(ravel_log_lines{job="x"}[20s])"#,
            ms(BASE + 110 * NS),
            &[t0, t1, t4],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");

    assert_eq!(
        stats.segments_pruned, 3,
        "3 of the 5 segments lie outside the query window and must be \
         pruned by fetch_log_series's own time-range check, not the \
         catalog resolve's structural 0 for this lane"
    );
    assert_eq!(
        stats.segments_fetched, 2,
        "seg2 (BASE+95s) and seg3 (BASE+105s) are the only two of the five \
         resolved segments inside [BASE+90s, BASE+110s]; a single-plan \
         query must report exactly the fetched set, not a count that lost \
         track of which segments they were"
    );
}

#[tokio::test]
async fn logs_query_stats_segments_pruned_zero_when_window_covers_every_segment() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();

    publish_single_record_segment(&store, th, 0, BASE).await;
    publish_single_record_segment(&store, th, 1, BASE + 40 * NS).await;
    publish_single_record_segment(&store, th, 2, BASE + 95 * NS).await;
    publish_single_record_segment(&store, th, 3, BASE + 105 * NS).await;
    publish_single_record_segment(&store, th, 4, BASE + 300 * NS).await;

    let (engine, _tid) = build_engine(store, EngineConfig::default());

    // `[400s]` at instant `BASE+300s` fetches `[BASE-100s, BASE+300s]`,
    // which covers every one of the five segments above, so ordinary
    // time-based listing resolves all of them and no `min_tokens` are
    // needed.
    let (_value, stats) = engine
        .instant_with_stats(
            th,
            r#"count_over_time(ravel_log_lines{job="x"}[400s])"#,
            ms(BASE + 300 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");

    assert_eq!(
        stats.segments_pruned, 0,
        "the window covers every segment, so the lane figure must be 0, \
         not the segment total"
    );
    assert_eq!(
        stats.segments_fetched, 5,
        "all 5 published segments are resolved and inside the window, so \
         the lane must report all 5 as fetched -- a resolve that silently \
         returned nothing must not pass the zero-pruned case above by \
         also fetching nothing"
    );
}

// ---------------------------------------------------------------------------
// The log lane's fetched/pruned figures are set-based over the union of
// segments any plan in the lane fetched (issue #1228). Every plan walks the
// same `log_snapshot.segments` slice, so a per-plan sum of `segments_pruned`
// double-counts a segment pruned by more than one plan and a per-plan max of
// `segments_fetched` under-counts a segment fetched by only one, and either
// puts `segments_pruned + segments_fetched` off `log_snapshot.segments.len()`.
// ---------------------------------------------------------------------------

/// Two log plans over the two-object `fixture()`, each pruning the OTHER
/// plan's segment at STREAM_DIR (`job="api"` prunes `fixture-b`,
/// `job="worker"` prunes `fixture-a`) and fetching its own, so each plan
/// alone is fetched=1/pruned=1. A per-plan sum of `segments_pruned` reports
/// pruned=2 over a 2-segment snapshot on a query that pruned nothing, and a
/// per-plan max of `segments_fetched` reports fetched=1 for a query that
/// fetched both segments. Under those semantics `segments_fetched == 2`
/// fails first (a `.max()` across plans in `QueryEngine::prefetch`'s log
/// lane), then `segments_pruned == 0` fails on a `+=` beside it. The union
/// reports the true set: both segments are fetched by some plan, so
/// fetched=2 and pruned=0 exactly.
#[tokio::test]
async fn two_log_plans_that_prune_different_segments_report_the_union() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());

    let (_value, stats) = engine
        .instant_with_stats(
            th,
            r#"count_over_time(ravel_log_lines{job="api"}[1h]) or count_over_time(ravel_log_lines{job="worker"}[1h])"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");

    assert_eq!(
        stats.segments_fetched, 2,
        "fixture-a is fetched by the job=\"api\" plan and fixture-b by the \
         job=\"worker\" plan; the union of what any plan fetched is both \
         segments"
    );
    assert_eq!(
        stats.segments_pruned, 0,
        "every segment in the 2-segment snapshot was fetched by some plan, \
         so nothing was actually pruned from the lane's perspective, even \
         though each individual plan pruned one segment of its own"
    );
}

/// A single-plan query whose selector matches no stream in one of the two
/// resolved segments, so the prune happens at STREAM_DIR (`matching_streams
/// .is_empty()` in `fetch_log_series`) -- the path an ordinary query hits,
/// as opposed to the time-window prune, which the catalog resolve already
/// filters out before `fetch_log_series` ever sees the segment in normal
/// operation (see `logs_query_stats_report_the_lane_segments_pruned`'s
/// `min_tokens` workaround to force a time-window prune to reach this lane
/// at all).
#[tokio::test]
async fn stream_dir_prune_counts_toward_segments_pruned() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    fixture(&store, th).await;
    let (engine, _tid) = build_engine(store, EngineConfig::default());

    let (_value, stats) = engine
        .instant_with_stats(
            th,
            r#"count_over_time(ravel_log_lines{job="api"}[1h])"#,
            ms(BASE + 20 * NS),
            &[],
            NOW_NS,
            DEADLINE,
        )
        .await
        .expect("query succeeds");

    assert_eq!(
        stats.segments_fetched, 1,
        "only fixture-a matches job=\"api\" at STREAM_DIR"
    );
    assert_eq!(
        stats.segments_pruned, 1,
        "fixture-b is pruned at STREAM_DIR: its only stream is \
         service.name=worker, which never matches job=\"api\""
    );
}

// ---------------------------------------------------------------------------
// Fan-out (issue #6015): the engine hands its own setting to the log lane.
// ---------------------------------------------------------------------------

/// Runs `fut`, releasing the lowest held log object each time it can only wait,
/// and returns its output and the number of distinct log objects held before
/// each release.
async fn open_log_objects<F: Future>(fut: F, gate: &GateHandle) -> (F::Output, Vec<usize>) {
    let mut fut = std::pin::pin!(fut);
    let mut open = Vec::new();
    loop {
        // Every other store call answers at once, so after these polls the
        // query waits for held GETs only.
        for _ in 0..64 {
            if let std::task::Poll::Ready(out) = futures::poll!(fut.as_mut()) {
                return (out, open);
            }
            tokio::task::yield_now().await;
        }
        let mut held: Vec<(String, u64)> = gate
            .held_details()
            .into_iter()
            .map(|(id, _, key)| (key, id))
            .collect();
        held.sort();
        let id = held.first().expect("a pending query must wait for a GET").1;
        held.dedup_by(|a, b| a.0 == b.0);
        open.push(held.len());
        assert!(gate.release(id));
    }
}

/// `promql_fetch_fanout` is the number of log objects an instant query and a
/// series request hold open; unset, `fetch_concurrency` is.
#[tokio::test]
async fn the_log_lane_reads_promql_fetch_fanout_objects_at_once() {
    let store = Arc::new(MemoryStore::new());
    let tid = tenant("tenant-a");
    let th = tid.hash();
    let api = [("service.name", AttrValue::Str("api".to_string()))];
    for seq in 0..7 {
        let ts = BASE + seq as i64 * NS;
        publish_log_segment(&store, th, seq, &[record(&api, ts, "INFO", "x", &[])]).await;
    }
    for (fan_out, want) in [(Some(3), 3usize), (Some(5), 5), (None, 2)] {
        let config = EngineConfig {
            promql_fetch_fanout: fan_out,
            fetch_concurrency: 2,
            store_get_concurrency: Some(64),
            ..EngineConfig::default()
        };
        let faults = Arc::new(FaultStore::new(Arc::clone(&store), FaultPlan::empty()));
        let gate = faults.hold(Op::Get, Some("/l/l0/".to_string()), Occurrence::Always);
        let backend: Arc<dyn ObjectStoreBackend> = faults;
        let catalog =
            Arc::new(Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog"));
        let engine = QueryEngine::new(catalog, backend, config);

        let query = r#"count_over_time(ravel_log_lines{job="api"}[1h])"#;
        let (out, open) = open_log_objects(
            engine.instant(th, query, ms(BASE + 20 * NS), &[], NOW_NS, DEADLINE),
            &gate,
        )
        .await;
        let (value, _) = out.expect("instant");
        let Value::Vector(samples) = value else {
            panic!("expected a vector, got {value:?}");
        };
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].value, 7.0);
        assert_eq!(open[0], want, "instant query, fan-out {fan_out:?}");
        assert_eq!(open.iter().max(), Some(&want));

        let matchers = [
            LabelMatcher::equal("__name__", "ravel_log_lines"),
            LabelMatcher::equal("job", "api"),
        ];
        let window = TimeRange {
            start_ns: BASE - NS,
            end_ns: NOW_NS,
        };
        let (out, open) = open_log_objects(
            engine.resolve_series(th, &matchers, window, &[], NOW_NS, DEADLINE),
            &gate,
        )
        .await;
        assert_eq!(out.expect("resolve_series").0.len(), 1);
        assert_eq!(open[0], want, "series request, fan-out {fan_out:?}");
        assert_eq!(open.iter().max(), Some(&want));
    }
}
