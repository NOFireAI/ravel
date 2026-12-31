//! The `exemplars` table on `POST /api/v1/sql` (ADR-5697 decision 5) beside
//! `GET /api/v1/query_exemplars`, both over one store of real RSEG segments.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parquet_exemplars.rs"]
mod parquet_exemplars;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_cpu_gate::{CpuGateConfig, InstantClock, ReadGate, ReadSite};
use ravel_ingest::Clock;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::http::StaticBearerTokenResolver;
use ravel_query::{EngineConfig, GetLimiter, LogSegmentFetcher, SegmentFetcher};
use ravel_segment::{
    ExemplarInput, IngestBounds, SegmentIdentity, SegmentVersion, SegmentWriter, SeriesInputV3,
    SeriesValues, ValueKind,
};
use ravel_server::exemplars::ExemplarsState;
use ravel_server::metrics::QueryAccountingMetrics;
use ravel_server::sql::SqlState;
use ravel_sql::{ParquetSources, SqlConfig, SqlError, SqlExecutor, SqlOutcome, SqlRequest};
use ravel_tenant_resolve::Principal;
use ravel_types::accounting::QueryAccounting;
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId, TimeRange};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
const NOW_NS: i64 = 4 * NS_PER_HOUR;
/// The ingest hour every fixture segment is committed under.
const HOUR: u32 = 3;
const TOKEN: &str = "acme-token";

struct FixedClock;

impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

fn tenant() -> TenantId {
    TenantId::new("acme".to_string())
}

/// `secs` seconds before the end of the query window.
fn ago(secs: i64) -> i64 {
    NOW_NS - secs * NS_PER_SEC
}

/// One series of `metric` with the extra `labels`, of `kind`, holding one
/// sample at `ts_ns`.
fn series(metric: &str, labels: &[(&str, &str)], kind: ValueKind, ts_ns: i64) -> SeriesInputV3 {
    let mut all = vec![Label {
        name: "__name__".to_string(),
        value: metric.to_string(),
    }];
    all.extend(labels.iter().map(|(name, value)| Label {
        name: (*name).to_string(),
        value: (*value).to_string(),
    }));
    let labels = LabelSet::new(all).expect("labels");
    SeriesInputV3 {
        series_id: SeriesId::compute(&tenant(), metric, &labels).expect("series id"),
        labels,
        value_kind: kind,
        values: SeriesValues::Scalar(vec![Sample { ts_ns, value: 1.0 }]),
    }
}

fn exemplar(
    of: &SeriesInputV3,
    ts_ns: i64,
    value: f64,
    ids: ([u8; 16], [u8; 8]),
    attrs: &[(&str, &str)],
) -> ExemplarInput {
    ExemplarInput {
        series_id: of.series_id,
        ts_ns,
        value,
        trace_id: ids.0,
        span_id: ids.1,
        attrs: attrs
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect(),
    }
}

/// Commits one segment of `series` and `exemplars` at `version`.
async fn publish_at(
    version: SegmentVersion,
    store: &dyn ObjectStoreBackend,
    seq: u64,
    series: Vec<SeriesInputV3>,
    exemplars: Vec<ExemplarInput>,
) {
    publish_bytes_of(version, store, seq, series, exemplars, |bytes| bytes).await;
}

/// [`publish_at`] storing what `stored` makes of the segment's bytes, under a
/// commit record that holds the hash and the size of those.
async fn publish_bytes_of(
    version: SegmentVersion,
    store: &dyn ObjectStoreBackend,
    seq: u64,
    series: Vec<SeriesInputV3>,
    exemplars: Vec<ExemplarInput>,
    stored: impl FnOnce(bytes::Bytes) -> bytes::Bytes,
) {
    let tenant_hash = tenant().hash();
    let writer_id = Uuid::from_u128(u128::from(seq));
    let written = SegmentWriter::write_histograms_with_exemplars_at(
        version,
        series,
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns: ago(60),
            max_ingest_ts_ns: ago(60),
        },
        exemplars,
    )
    .expect("write segment");
    let bytes = stored(written.bytes);
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: ago(60),
        max_ingest_ts_ns: ago(60),
        segment_format_version: u32::from(version.number()),
        created_unix_ns: ago(60),
        ingest_hour_bucket: HOUR,
    })
    .expect("commit record");
    let key = keys::reconstruct_data_key(&rec).expect("data key");
    publish::put_data_object(store, &key, bytes)
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

async fn publish_segment(
    store: &dyn ObjectStoreBackend,
    seq: u64,
    series: Vec<SeriesInputV3>,
    exemplars: Vec<ExemplarInput>,
) {
    publish_at(SegmentVersion::CURRENT, store, seq, series, exemplars).await;
}

/// Files a pending metrics erasure of the series whose `key` label is `value`.
async fn erase(store: &dyn ObjectStoreBackend, key: &str, value: &str) {
    let tenant_hash = tenant().hash();
    let request_id = Uuid::from_u128(900);
    let request = ravel_proto::commit::v1::ErasureRequest {
        format_version: 1,
        tenant_hash: tenant_hash.0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 1,
        predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
            key: key.to_string(),
            value: value.to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    store
        .put(
            &keys::erasure_request_key(&tenant_hash, Signal::Metrics, request_id).expect("key"),
            ravel_commit::erasure::encode_request(&request),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put erasure request");
}

/// The token of `globex`, a tenant with no stored exemplar.
const OTHER_TOKEN: &str = "globex-token";

fn other_tenant() -> TenantId {
    TenantId::new("globex".to_string())
}

/// Both tenants' tokens, `acme`'s with the capability `DROP TABLE` needs.
fn tokens() -> Arc<StaticBearerTokenResolver> {
    let principal = |tenant, ddl| Principal {
        tenant,
        ddl,
        ipcrypt: false,
        agents: false,
        agents_worker: false,
        agents_admin: false,
        subject: None,
    };
    Arc::new(StaticBearerTokenResolver::with_principals(HashMap::from([
        (TOKEN.to_string(), principal(tenant(), true)),
        (OTHER_TOKEN.to_string(), principal(other_tenant(), false)),
    ])))
}

fn query_accounting() -> Arc<QueryAccountingMetrics> {
    Arc::new(QueryAccountingMetrics::new(HashSet::new()))
}

fn executor(store: &Arc<dyn ObjectStoreBackend>, config: SqlConfig) -> SqlExecutor {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(store), CatalogConfig::default()).expect("catalog"));
    SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(store)),
        LogSegmentFetcher::new(Arc::clone(store)),
        ravel_sql::SpanSegmentFetcher::new(Arc::clone(store)),
        config,
        1 << 30,
    )
}

/// `query` on `executor` over the last hour, without the HTTP layer.
async fn execute(executor: &SqlExecutor, query: &str) -> Result<SqlOutcome, SqlError> {
    let request = SqlRequest {
        sql: query.to_string(),
        window: TimeRange {
            start_ns: NOW_NS - NS_PER_HOUR,
            end_ns: NOW_NS,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline: Duration::from_secs(30),
        row_window: false,
        max_rows: None,
        budgets: None,
    };
    executor.execute(tenant().hash(), &request).await
}

fn sql_app(
    store: &Arc<dyn ObjectStoreBackend>,
    config: SqlConfig,
    parquet: Option<ParquetSources>,
) -> Router {
    let executor = executor(store, config);
    let executor = match parquet {
        Some(sources) => executor.with_parquet_sources(sources),
        None => executor,
    };
    ravel_server::sql::router(SqlState {
        executor: Arc::new(executor),
        tenant_resolver: tokens(),
        store: Arc::clone(store),
        clock: Arc::new(FixedClock),
        max_deadline: Duration::from_secs(30),
        query_accounting: query_accounting(),
        query_admission: ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        audit_sink: Arc::new(ravel_maintain::NoopQueryAuditSink),
    })
}

async fn send(app: Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.oneshot(request).await.expect("infallible");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, serde_json::from_slice(&bytes).expect("json"))
}

/// `query` through `POST /api/v1/sql` over the last hour.
async fn sql_with(
    store: &Arc<dyn ObjectStoreBackend>,
    config: SqlConfig,
    query: &str,
) -> (StatusCode, Value) {
    post_sql(&sql_app(store, config, None), TOKEN, query).await
}

/// `query` through `app` as the tenant of `token`, over the last hour.
async fn post_sql(app: &Router, token: &str, query: &str) -> (StatusCode, Value) {
    let payload = json!({
        "query": query,
        "start": (NOW_NS - NS_PER_HOUR) / NS_PER_SEC,
        "end": NOW_NS / NS_PER_SEC,
    });
    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::from(payload.to_string()))
        .expect("request");
    send(app.clone(), request).await
}

/// The rows of `query`, which must succeed.
async fn rows(store: &Arc<dyn ObjectStoreBackend>, query: &str) -> Value {
    let (status, value) = sql_with(store, SqlConfig::default(), query).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    value["data"]["rows"].clone()
}

/// `selector` through `GET /api/v1/query_exemplars` over the last hour.
async fn endpoint(
    store: &Arc<dyn ObjectStoreBackend>,
    read_gate: Option<Arc<ReadGate>>,
    selector: &str,
) -> Value {
    let (status, value) = endpoint_answer(store, read_gate, selector).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    value
}

async fn endpoint_answer(
    store: &Arc<dyn ObjectStoreBackend>,
    read_gate: Option<Arc<ReadGate>>,
    selector: &str,
) -> (StatusCode, Value) {
    let app = ravel_server::exemplars::router(ExemplarsState {
        catalog: Arc::new(
            Catalog::new(Arc::clone(store), CatalogConfig::default()).expect("catalog"),
        ),
        store: Arc::clone(store),
        tenant_resolver: tokens(),
        clock: Arc::new(FixedClock),
        deadline: Duration::from_secs(30),
        engine_config: EngineConfig::default(),
        get_limiter: Arc::new(GetLimiter::new(8).expect("limiter")),
        read_gate,
        max_exemplars: 1_000,
        audit_sink: Arc::new(ravel_maintain::NoopQueryAuditSink),
        query_admission: ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        query_accounting: query_accounting(),
    });
    let query: String = selector.bytes().map(|b| format!("%{b:02X}")).collect();
    let request = Request::builder()
        .uri(format!(
            "/api/v1/query_exemplars?query={query}&start={}&end={}",
            (NOW_NS - NS_PER_HOUR) / NS_PER_SEC,
            NOW_NS / NS_PER_SEC
        ))
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .expect("request");
    send(app, request).await
}

/// The endpoint's exemplars as `[seconds, value, trace_id, span_id]`, sorted.
/// An id the endpoint leaves out is null.
fn endpoint_rows(body: &Value) -> Vec<Value> {
    let mut rows: Vec<Value> = body["data"]
        .as_array()
        .expect("data")
        .iter()
        .flat_map(|series| series["exemplars"].as_array().expect("exemplars"))
        .map(|exemplar| {
            let value: f64 = exemplar["value"]
                .as_str()
                .expect("value")
                .parse()
                .expect("float");
            json!([
                exemplar["timestamp"].as_f64().expect("timestamp"),
                value,
                exemplar["labels"]["trace_id"],
                exemplar["labels"]["span_id"],
            ])
        })
        .collect();
    rows.sort_by_key(Value::to_string);
    rows
}

/// The table's `ts, value, trace_id, span_id` rows in [`endpoint_rows`]' form.
fn table_rows(rows: &Value) -> Vec<Value> {
    let mut rows: Vec<Value> = rows
        .as_array()
        .expect("rows")
        .iter()
        .map(|row| {
            let ts = row[0].as_i64().expect("ts") as f64 / NS_PER_SEC as f64;
            json!([ts, row[1], row[2], row[3]])
        })
        .collect();
    rows.sort_by_key(Value::to_string);
    rows
}

const TRACE_A: [u8; 16] = [0xAA; 16];
const TRACE_B: [u8; 16] = [0xBB; 16];
const SPAN: [u8; 8] = [0x11; 8];
const NO_IDS: ([u8; 16], [u8; 8]) = ([0; 16], [0; 8]);

/// Three segments. The first holds `latency{route="a"}` and `latency{route="b"}`,
/// the second `latency{route="a"}` again and `errors`, the third no exemplar.
async fn publish_fixture(store: &dyn ObjectStoreBackend) {
    let a = series("latency", &[("route", "a")], ValueKind::Scalar, ago(600));
    let b = series("latency", &[("route", "b")], ValueKind::Scalar, ago(600));
    let errors = series("errors", &[], ValueKind::Scalar, ago(300));
    let quiet = series("latency", &[("route", "c")], ValueKind::Scalar, ago(200));
    let first = vec![
        exemplar(&a, ago(590), 0.5, (TRACE_A, SPAN), &[("region", "eu")]),
        exemplar(&b, ago(580), 1.5, (TRACE_B, SPAN), &[]),
        exemplar(&a, ago(570), 2.5, NO_IDS, &[]),
    ];
    let second = vec![
        exemplar(&a, ago(290), 3.5, (TRACE_B, SPAN), &[]),
        exemplar(&errors, ago(280), 4.5, (TRACE_A, SPAN), &[]),
    ];
    let a_later = series("latency", &[("route", "a")], ValueKind::Scalar, ago(300));
    publish_segment(store, 1, vec![a, b], first).await;
    publish_segment(store, 2, vec![a_later, errors], second).await;
    publish_segment(store, 3, vec![quiet], Vec::new()).await;
}

#[tokio::test]
async fn the_table_and_the_endpoint_return_the_same_exemplars() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;

    for (selector, predicate, count) in [
        ("latency", "label(labels, '__name__') = 'latency'", 4),
        (
            "latency{route=\"a\"}",
            "label(labels, '__name__') = 'latency' AND label(labels, 'route') = 'a'",
            3,
        ),
        (
            "latency{route=~\"b|c\"}",
            "label(labels, '__name__') = 'latency' AND label_match(labels, 'route', 'b|c')",
            1,
        ),
    ] {
        let expected = endpoint_rows(&endpoint(&store, None, selector).await);
        assert_eq!(expected.len(), count, "{selector}: {expected:?}");
        let table = rows(
            &store,
            &format!("SELECT ts, value, trace_id, span_id FROM exemplars WHERE {predicate}"),
        )
        .await;
        assert_eq!(table_rows(&table), expected, "{selector}");
    }
}

/// With no label predicate the scan returns every series, as `samples` does.
#[tokio::test]
async fn a_statement_with_no_label_predicate_reads_every_series() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    assert_eq!(
        rows(
            &store,
            "SELECT ts, value, label(labels, '__name__'), label(labels, 'route'), \
             label(exemplar_labels, 'region') FROM exemplars ORDER BY ts",
        )
        .await,
        json!([
            [ago(590), 0.5, "latency", "a", "eu"],
            [ago(580), 1.5, "latency", "b", null],
            [ago(570), 2.5, "latency", "a", null],
            [ago(290), 3.5, "latency", "a", null],
            [ago(280), 4.5, "errors", null, null],
        ])
    );
    assert_eq!(
        rows(
            &store,
            "SELECT count(DISTINCT label(labels, '__name__')) FROM samples"
        )
        .await,
        json!([[2]]),
        "samples admits the same shape"
    );
}

#[tokio::test]
async fn an_exemplar_with_no_trace_id_has_a_null_trace_id() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    assert_eq!(
        rows(
            &store,
            "SELECT value, trace_id, span_id FROM exemplars WHERE trace_id IS NULL",
        )
        .await,
        json!([[2.5, null, null]])
    );
}

/// The hex string literal is rewritten to binary for `exemplars.trace_id` as
/// it is for `spans.trace_id`.
#[tokio::test]
async fn a_hex_literal_filters_the_exemplars_trace_id() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    let hex = "aa".repeat(16);
    assert_eq!(
        rows(
            &store,
            &format!("SELECT value FROM exemplars WHERE trace_id = '{hex}' ORDER BY value"),
        )
        .await,
        json!([[0.5], [4.5]])
    );
}

/// FLIP: dropping the `is_erased_exemplar` test from the shared decode returns
/// the `route="a"` exemplars from both surfaces.
#[tokio::test]
async fn an_erased_exemplar_is_absent_from_the_table_and_the_endpoint() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    const QUERY: &str = "SELECT ts, value, trace_id, span_id FROM exemplars \
                         WHERE label(labels, '__name__') = 'latency'";
    assert_eq!(rows(&store, QUERY).await.as_array().expect("rows").len(), 4);

    erase(store.as_ref(), "route", "a").await;
    let kept = vec![json!([
        ago(580) as f64 / NS_PER_SEC as f64,
        1.5,
        "bb".repeat(16),
        "11".repeat(8)
    ])];
    assert_eq!(table_rows(&rows(&store, QUERY).await), kept);
    assert_eq!(
        endpoint_rows(&endpoint(&store, None, "latency").await),
        kept
    );
}

/// The segment GET fails for good: the statement is a 503 of the typed class
/// `samples` answers, with no partial rows and no store text.
#[tokio::test]
async fn a_failed_exemplar_read_is_a_typed_error() {
    const RAW: &str = "bucket=prod endpoint=s3.internal";
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::Permanent(RAW.to_string())).with_key_contains(".rseg"),
    );
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    let a = series("latency", &[], ValueKind::Scalar, ago(600));
    let ex = exemplar(&a, ago(590), 0.5, (TRACE_A, SPAN), &[]);
    publish_segment(store.as_ref(), 1, vec![a], vec![ex]).await;

    let (status, value) = sql_with(
        &store,
        SqlConfig::default(),
        "SELECT ts, value FROM exemplars",
    )
    .await;
    assert_eq!(faults.fault_count(Op::Get, FaultKind::Permanent), 1);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    assert_eq!(value["errorType"], "unavailable", "{value}");
    assert_eq!(value["error"], ravel_sql::MSG_UNAVAILABLE, "{value}");
    assert!(value.get("data").is_none(), "{value}");
}

/// Bytes corrupted on the way from the store are refused as corruption.
#[tokio::test]
async fn a_corrupt_exemplar_read_is_a_typed_error() {
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Get, ScriptedFault::CorruptRange).with_key_contains(".rseg"));
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    let a = series("latency", &[], ValueKind::Scalar, ago(600));
    let ex = exemplar(&a, ago(590), 0.5, (TRACE_A, SPAN), &[]);
    publish_segment(store.as_ref(), 1, vec![a], vec![ex]).await;

    let (status, value) = sql_with(&store, SqlConfig::default(), "SELECT ts FROM exemplars").await;
    assert_eq!(faults.fault_count(Op::Get, FaultKind::CorruptRange), 1);
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{value}");
    assert_eq!(value["errorType"], "internal", "{value}");
    assert_eq!(value["error"], ravel_sql::MSG_CORRUPT, "{value}");
}

/// Five segments over two-entry LIST pages: a scan that stops at a page
/// boundary loses rows.
#[tokio::test]
async fn a_paged_listing_loses_no_exemplar() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::with_page_size(2));
    for seq in 1..=5 {
        let a = series("latency", &[], ValueKind::Scalar, ago(600));
        let ex = exemplar(&a, ago(600 - seq), seq as f64, (TRACE_A, SPAN), &[]);
        publish_segment(store.as_ref(), seq as u64, vec![a], vec![ex]).await;
    }
    assert_eq!(
        rows(&store, "SELECT value FROM exemplars ORDER BY value").await,
        json!([[1.0], [2.0], [3.0], [4.0], [5.0]])
    );
}

/// The per-phase cost of one scan over three unfolded segments. The scan reads
/// each segment in one GET, the one without exemplars included, and the resolve
/// is the one a `samples` statement pays. The estimate admission reads sees the
/// same three segments and bytes.
#[tokio::test]
async fn one_scan_reports_its_exact_requests_per_phase() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    let phases = |value: &Value| -> Vec<(String, u64, u64)> {
        value["stats"]["phases"]
            .as_array()
            .expect("phases")
            .iter()
            .map(|phase| {
                (
                    phase["phase"].as_str().expect("name").to_string(),
                    phase["s3ListRequests"].as_u64().expect("lists"),
                    phase["s3GetRequests"].as_u64().expect("gets"),
                )
            })
            .collect()
    };
    let (status, value) = sql_with(
        &store,
        SqlConfig::default(),
        "SELECT ts, value FROM exemplars",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let expected = [
        ("resolve", 2, 4),
        ("plan", 0, 0),
        ("probe", 0, 0),
        ("scan", 0, 3),
        ("keyIndex", 0, 0),
        ("fetch", 0, 0),
    ]
    .map(|(name, lists, gets)| (name.to_string(), lists, gets));
    assert_eq!(phases(&value), expected, "{value}");
    let (status, samples) = sql_with(&store, SqlConfig::default(), "SELECT ts FROM samples").await;
    assert_eq!(status, StatusCode::OK, "{samples}");
    assert_eq!(phases(&samples)[0], expected[0], "{samples}");
    let object_bytes: u64 = {
        let mut total = 0;
        for meta in ravel_object_store::list_all(store.as_ref(), "")
            .await
            .expect("list")
        {
            if meta.key.ends_with(".rseg") {
                total += meta.size;
            }
        }
        total
    };
    let scan = &value["stats"]["phases"][3];
    assert_eq!(scan["s3GetWireBytes"], object_bytes, "{value}");
    let estimate = &value["stats"]["estimate"];
    assert_eq!(estimate["segments"], 3, "{value}");
    assert_eq!(estimate["estimatedStoreBytes"], object_bytes, "{value}");
}

/// An exemplar's timestamp can lie outside its segment's event bounds, so a
/// `ts` predicate filters records and drops no segment.
#[tokio::test]
async fn a_ts_predicate_keeps_an_exemplar_outside_its_segments_bounds() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let a = series("latency", &[], ValueKind::Scalar, ago(600));
    let exemplars = vec![
        exemplar(&a, ago(100), 1.0, (TRACE_A, SPAN), &[]),
        exemplar(&a, ago(590), 2.0, (TRACE_A, SPAN), &[]),
    ];
    publish_segment(store.as_ref(), 1, vec![a], exemplars).await;
    assert_eq!(
        rows(
            &store,
            "SELECT value FROM exemplars WHERE ts >= TIMESTAMP '1970-01-01T03:58:00Z'",
        )
        .await,
        json!([[1.0]])
    );
}

/// The same exemplar in two segments, as an L1 part and its input hold it
/// during the overlap window, is one row on both surfaces.
#[tokio::test]
async fn an_exemplar_stored_in_two_segments_is_one_row() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    for seq in 1..=2 {
        let a = series("latency", &[], ValueKind::Scalar, ago(600));
        let ex = exemplar(&a, ago(590), 0.5, (TRACE_A, SPAN), &[("region", "eu")]);
        publish_segment(store.as_ref(), seq, vec![a], vec![ex]).await;
    }
    assert_eq!(
        rows(&store, "SELECT count(*) FROM exemplars").await,
        json!([[1]])
    );
    assert_eq!(
        endpoint_rows(&endpoint(&store, None, "latency").await).len(),
        1
    );
}

/// Returning a delta series' exemplar does no temporality arithmetic, so both
/// surfaces return it.
#[tokio::test]
async fn a_delta_series_exemplar_is_returned_by_the_table_and_the_endpoint() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let delta = series("requests", &[], ValueKind::DeltaScalar, ago(600));
    let ex = exemplar(&delta, ago(590), 7.0, (TRACE_A, SPAN), &[]);
    publish_at(SegmentVersion::V8, store.as_ref(), 1, vec![delta], vec![ex]).await;

    let expected = vec![json!([
        ago(590) as f64 / NS_PER_SEC as f64,
        7.0,
        "aa".repeat(16),
        "11".repeat(8)
    ])];
    let table = rows(&store, "SELECT ts, value, trace_id, span_id FROM exemplars").await;
    assert_eq!(table_rows(&table), expected);
    assert_eq!(
        endpoint_rows(&endpoint(&store, None, "requests").await),
        expected
    );
}

/// The endpoint decodes on the read CPU gate (#2768): the gate's
/// `SegmentSection` site counts one dispatched job per segment that carries
/// exemplars, and none run inline.
#[tokio::test]
async fn the_endpoint_decodes_under_the_read_cpu_gate() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    let gate = Arc::new(ReadGate::new(
        CpuGateConfig {
            permits: 1,
            inline_floor_bytes: 0,
            eval_floor_samples: 0,
        },
        Arc::new(InstantClock::new()),
    ));
    let body = endpoint(&store, Some(Arc::clone(&gate)), "latency").await;
    assert_eq!(endpoint_rows(&body).len(), 4, "{body}");
    let snapshot = gate.snapshot();
    let site = snapshot
        .sites
        .iter()
        .find(|site| site.site == ReadSite::SegmentSection)
        .expect("site");
    assert_eq!((site.jobs, site.inline), (2, 0));
}

/// The statement's row ceiling refuses, it does not truncate.
#[tokio::test]
async fn a_scan_past_max_samples_is_refused() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    let config = |max_samples| SqlConfig {
        engine: EngineConfig {
            max_samples,
            ..EngineConfig::default()
        },
        ..SqlConfig::default()
    };
    const QUERY: &str = "SELECT ts FROM exemplars";
    let (status, value) = sql_with(&store, config(5), QUERY).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (status, value) = sql_with(&store, config(4), QUERY).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}");
    assert!(value.get("data").is_none(), "{value}");
}

/// The window selects segments and a `ts` predicate selects rows. The endpoint
/// applies both, so it leaves out an exemplar older than the window that sits
/// in a segment the window selects.
#[tokio::test]
async fn the_window_selects_segments_and_not_rows() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let a = series("latency", &[], ValueKind::Scalar, ago(600));
    let exemplars = vec![
        exemplar(&a, ago(4_000), 1.0, (TRACE_A, SPAN), &[]),
        exemplar(&a, ago(590), 2.0, (TRACE_A, SPAN), &[]),
    ];
    publish_segment(store.as_ref(), 1, vec![a], exemplars).await;
    assert_eq!(
        rows(&store, "SELECT value FROM exemplars ORDER BY value").await,
        json!([[1.0], [2.0]])
    );
    let endpoint = endpoint_rows(&endpoint(&store, None, "latency").await);
    assert_eq!(endpoint.len(), 1, "{endpoint:?}");
    assert_eq!(endpoint[0][1], 2.0);
}

/// `exemplar_labels` holds what the endpoint adds to the ids: the last value of
/// a repeated name, and no attribute that takes the name of an id.
#[tokio::test]
async fn exemplar_labels_match_the_endpoints_labels() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let a = series("latency", &[], ValueKind::Scalar, ago(600));
    let attrs = [("zone", "1"), ("zone", "2"), ("trace_id", "forged")];
    let ex = exemplar(&a, ago(590), 1.0, NO_IDS, &attrs);
    publish_segment(store.as_ref(), 1, vec![a], vec![ex]).await;
    assert_eq!(
        rows(
            &store,
            "SELECT label(exemplar_labels, 'zone'), label(exemplar_labels, 'trace_id'), trace_id \
             FROM exemplars",
        )
        .await,
        json!([["2", null, null]])
    );
    let body = endpoint(&store, None, "latency").await;
    assert_eq!(
        body["data"][0]["exemplars"][0]["labels"],
        json!({"zone": "2"})
    );
}

/// `statement`'s rows and its `(table, segments)` per `stats.signals` entry.
async fn rows_and_segments(
    store: &Arc<dyn ObjectStoreBackend>,
    statement: &str,
) -> (Value, Vec<(String, u64)>) {
    let (status, value) = sql_with(store, SqlConfig::default(), statement).await;
    assert_eq!(status, StatusCode::OK, "{statement}: {value}");
    let segments = value["stats"]["signals"]
        .as_array()
        .expect("signals")
        .iter()
        .map(|signal| {
            (
                signal["table"].as_str().expect("table").to_string(),
                signal["segments"].as_u64().expect("segments"),
            )
        })
        .collect();
    (value["data"]["rows"].clone(), segments)
}

/// Of the fixture's three folded segments one holds the metric `errors`. A name
/// filter on one side of a self-join leaves the snapshot whole, because the
/// other side reads it too. In a join with `samples` it prunes the snapshot of
/// the table it filters and leaves the other's whole. The rows are those of an
/// unfolded store in every case.
///
/// FLIP: pruning by the filter of any one scan drops the 0.5 row of the first
/// statement, and pruning both lanes by it drops rows of the last two counts.
#[tokio::test]
async fn a_name_filter_in_a_join_prunes_only_its_own_table() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(store.as_ref()).await;
    let report = Catalog::new(Arc::clone(&store), CatalogConfig::default())
        .expect("catalog")
        .fold(
            &tenant().hash(),
            Signal::Metrics,
            Uuid::from_u128(77),
            // Past the seal of the segments' ingest hour.
            NOW_NS + 2 * NS_PER_HOUR,
            &[],
            None,
        )
        .await
        .expect("fold");
    assert!(report.postings_built, "nothing prunes without postings");

    const ERRORS_A: &str = "label(a.labels, '__name__') = 'errors'";
    const ERRORS_B: &str = "label(b.labels, '__name__') = 'errors'";
    let self_join = |filter: &str| {
        format!(
            "SELECT b.value FROM exemplars a JOIN exemplars b ON a.trace_id = b.trace_id \
             WHERE {filter} ORDER BY b.value"
        )
    };
    let with_samples = |filter: &str| {
        format!("SELECT count(*) FROM exemplars a CROSS JOIN samples b WHERE {filter}")
    };
    let both = format!("{ERRORS_A} AND {ERRORS_B}");
    for (statement, rows, segments) in [
        (
            self_join(ERRORS_A),
            json!([[0.5], [4.5]]),
            vec![("exemplars", 3)],
        ),
        (self_join(&both), json!([[4.5]]), vec![("exemplars", 1)]),
        (
            with_samples(ERRORS_A),
            json!([[5]]),
            vec![("samples", 3), ("exemplars", 1)],
        ),
        (
            with_samples(ERRORS_B),
            json!([[5]]),
            vec![("samples", 1), ("exemplars", 3)],
        ),
    ] {
        let segments = segments
            .into_iter()
            .map(|(table, count)| (table.to_string(), count))
            .collect();
        assert_eq!(
            rows_and_segments(&store, &statement).await,
            (rows, segments),
            "{statement}"
        );
    }
}

/// The `(LIST, GET)` requests of a response's `resolve` phase.
fn resolve_requests(value: &Value) -> (u64, u64) {
    let resolve = &value["stats"]["phases"][0];
    assert_eq!(resolve["phase"], "resolve", "{value}");
    (
        resolve["s3ListRequests"].as_u64().expect("lists"),
        resolve["s3GetRequests"].as_u64().expect("gets"),
    )
}

/// A tenant with a Parquet table called `exemplars`, created before the signal
/// table had the name, and with stored exemplars. Every statement naming the
/// table is a 400 that costs one LIST and one GET, the look-up, and reads
/// neither table. It is no matter whether the server has a credential profile.
/// `DROP TABLE exemplars` frees the name, and another tenant's table changes
/// nothing for this one. A look-up the store fails is the store's error.
///
/// FLIP: without the look-up in `resolve_parquet_target` the first statement
/// answers 200 with the count of the signal table; with a look-up that ignores
/// its own store error the last statement does.
#[tokio::test]
async fn a_parquet_table_named_exemplars_is_refused_and_never_read() {
    let counted = parquet_exemplars::counted_store();
    let lake = parquet_exemplars::counted_store();
    let store: Arc<dyn ObjectStoreBackend> = counted.clone();
    publish_fixture(store.as_ref()).await;
    let app = |lake| {
        sql_app(
            &store,
            SqlConfig::default(),
            Some(parquet_exemplars::sources(&store, lake)),
        )
    };
    let (with_profile, without_profile) = (app(Some(&lake)), app(None));
    const COUNT: &str = "SELECT count(*) FROM exemplars";
    let refused = |status: StatusCode, value: &Value, statement: &str| {
        assert_eq!(status, StatusCode::BAD_REQUEST, "{statement}: {value}");
        assert_eq!(value["error"], parquet_exemplars::NAME_TAKEN, "{statement}");
        assert_eq!(value["errorType"], "bad_data", "{statement}");
        assert!(value.get("data").is_none(), "{statement}: {value}");
    };

    let other = other_tenant().hash();
    parquet_exemplars::create_table(store.as_ref(), &lake, &other, NOW_NS).await;
    let (status, value) = post_sql(&with_profile, TOKEN, COUNT).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["data"]["rows"], json!([[5]]), "another tenant's");
    let (status, value) = post_sql(&with_profile, OTHER_TOKEN, COUNT).await;
    refused(status, &value, COUNT);

    parquet_exemplars::create_table(store.as_ref(), &lake, &tenant().hash(), NOW_NS).await;
    let lake_reads = parquet_exemplars::reads(&lake);
    for app in [&with_profile, &without_profile] {
        for statement in parquet_exemplars::NAMING_STATEMENTS {
            let (lists, gets, heads) = parquet_exemplars::reads(&counted);
            let (status, value) = post_sql(app, TOKEN, statement).await;
            refused(status, &value, statement);
            assert_eq!(
                parquet_exemplars::reads(&counted),
                (lists + 1, gets + 1, heads),
                "the look-up and nothing after it: {statement}"
            );
        }
    }
    assert_eq!(parquet_exemplars::reads(&lake), lake_reads);
    let (status, value) = post_sql(&with_profile, TOKEN, "SELECT count(*) FROM samples").await;
    assert_eq!(status, StatusCode::OK, "{value}");

    let (status, value) = post_sql(&with_profile, TOKEN, "DROP TABLE exemplars").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["data"]["outcome"], "dropped", "{value}");
    let lake_reads = parquet_exemplars::reads(&lake);
    for statement in parquet_exemplars::NAMING_STATEMENTS {
        let (status, value) = post_sql(&with_profile, TOKEN, statement).await;
        assert_eq!(status, StatusCode::OK, "{statement}: {value}");
    }
    let (_, value) = post_sql(&with_profile, TOKEN, COUNT).await;
    assert_eq!(value["data"]["rows"], json!([[5]]), "the signal table");
    assert_eq!(parquet_exemplars::reads(&lake), lake_reads);
    let (status, value) = post_sql(&with_profile, OTHER_TOKEN, COUNT).await;
    refused(status, &value, COUNT);

    let faults = Arc::new(FaultStore::new(
        Arc::clone(&counted),
        FaultPlan::empty().with_rule(
            Rule::new(Op::List, ScriptedFault::Permanent("raw text".to_string()))
                .with_key_contains(parquet_exemplars::MANIFESTS),
        ),
    ));
    let faulted: Arc<dyn ObjectStoreBackend> = faults.clone();
    let app = sql_app(
        &faulted,
        SqlConfig::default(),
        Some(parquet_exemplars::sources(&faulted, Some(&lake))),
    );
    let (status, value) = post_sql(&app, TOKEN, COUNT).await;
    assert_eq!(faults.fault_count(Op::List, FaultKind::Permanent), 1);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{value}");
    assert_eq!(value["error"], ravel_sql::MSG_UNAVAILABLE, "{value}");
}

/// The look-up for a Parquet table of the name is in the `resolve` phase: one
/// LIST when the tenant never had one, and one GET more when it has a dropped
/// one. A server without Parquet sources makes no look-up, and neither does a
/// statement that does not name `exemplars`.
#[tokio::test]
async fn the_name_look_up_is_billed_to_the_resolve_phase() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let lake = parquet_exemplars::counted_store();
    publish_fixture(store.as_ref()).await;
    let app = |parquet| sql_app(&store, SqlConfig::default(), parquet);
    let sources = || Some(parquet_exemplars::sources(&store, Some(&lake)));
    const EXEMPLARS: &str = "SELECT ts FROM exemplars";
    let (_, value) = post_sql(&app(None), TOKEN, EXEMPLARS).await;
    assert_eq!(resolve_requests(&value), (2, 4), "no sources: {value}");
    let (_, value) = post_sql(&app(sources()), TOKEN, EXEMPLARS).await;
    assert_eq!(resolve_requests(&value), (3, 4), "no such table: {value}");
    let (_, value) = post_sql(&app(sources()), TOKEN, "SELECT ts FROM samples").await;
    assert_eq!(resolve_requests(&value), (2, 4), "not named: {value}");

    parquet_exemplars::create_table(store.as_ref(), &lake, &tenant().hash(), NOW_NS).await;
    let (status, value) = post_sql(&app(sources()), TOKEN, "DROP TABLE exemplars").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (_, value) = post_sql(&app(sources()), TOKEN, EXEMPLARS).await;
    assert_eq!(resolve_requests(&value), (3, 5), "a dropped table: {value}");
}

/// `bytes` with a trailer version one past the newest this build reads.
fn newer(bytes: bytes::Bytes) -> bytes::Bytes {
    let mut bytes = bytes.to_vec();
    let at = bytes.len() - ravel_segment::TRAILER_LEN as usize + 8;
    let version = ravel_segment::SUPPORTED_VERSIONS.newest() + 1;
    bytes[at..at + 2].copy_from_slice(&version.to_le_bytes());
    bytes::Bytes::from(bytes)
}

/// A genuine segment of a version this build does not read: the table refuses
/// it as `samples` does, with the version in the text. `/api/v1/query_exemplars`
/// answers its corruption error.
#[tokio::test]
async fn an_unsupported_segment_version_is_the_error_samples_answers() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let a = series("latency", &[], ValueKind::Scalar, ago(600));
    let ex = exemplar(&a, ago(590), 0.5, (TRACE_A, SPAN), &[]);
    let current = SegmentVersion::CURRENT;
    publish_bytes_of(current, store.as_ref(), 1, vec![a], vec![ex], newer).await;

    let config = SqlConfig::default;
    let (status, value) = sql_with(&store, config(), "SELECT ts FROM exemplars").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{value}");
    let version = u32::from(ravel_segment::SUPPORTED_VERSIONS.newest() + 1);
    assert_eq!(
        value["error"],
        ravel_query::unsupported_version_message(version),
        "{value}"
    );
    let (samples_status, samples) = sql_with(&store, config(), "SELECT ts FROM samples").await;
    assert_eq!(
        (samples_status, &samples["errorType"], &samples["error"]),
        (status, &value["errorType"], &value["error"])
    );
    let (status, value) = endpoint_answer(&store, None, "latency").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{value}");
}

/// The same trailer over bytes that do not match the commit record's hash is
/// damage, not another build's segment.
#[tokio::test]
async fn an_unsupported_version_over_damaged_bytes_is_corruption() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let a = series("latency", &[], ValueKind::Scalar, ago(600));
    let ex = exemplar(&a, ago(590), 0.5, (TRACE_A, SPAN), &[]);
    publish_segment(store.as_ref(), 1, vec![a], vec![ex]).await;
    let objects = ravel_object_store::list_all(store.as_ref(), "")
        .await
        .expect("list");
    let key = &objects
        .iter()
        .find(|meta| meta.key.ends_with(".rseg"))
        .expect("the segment")
        .key;
    let stored = store
        .get(key, ravel_object_store::GetRange::Full)
        .await
        .expect("get");
    store
        .put(key, newer(stored.data), PutOptions::default())
        .await
        .expect("damage the segment");

    let (status, value) = sql_with(&store, SqlConfig::default(), "SELECT ts FROM exemplars").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{value}");
    assert_eq!(value["error"], ravel_sql::MSG_CORRUPT, "{value}");
}

/// A store whose `nth` segment GET misses once, holding two segments of one
/// exemplar each, and an executor that reads one segment at a time.
async fn vanishing_segment(nth: u64) -> (Arc<FaultStore<MemoryStore>>, SqlExecutor) {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
            .with_key_contains(".rseg")
            .with_occurrence(Occurrence::Nth(nth)),
    );
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    for seq in 1..=2 {
        let a = series("latency", &[], ValueKind::Scalar, ago(600));
        let ex = exemplar(&a, ago(590), seq as f64, (TRACE_A, SPAN), &[]);
        publish_segment(store.as_ref(), seq, vec![a], vec![ex]).await;
    }
    let config = SqlConfig {
        engine: EngineConfig {
            sql_partition_count: Some(1),
            ..EngineConfig::default()
        },
        ..SqlConfig::default()
    };
    (faults, executor(&store, config))
}

/// docs/consistency-model.md: a segment that vanishes before the first batch is
/// answered by one new resolve and one retry.
#[tokio::test]
async fn a_segment_gone_before_the_first_batch_is_retried_once() {
    let (faults, executor) = vanishing_segment(1).await;
    let outcome = execute(&executor, "SELECT value FROM exemplars")
        .await
        .expect("the retry answers");
    assert_eq!(faults.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
    assert_eq!((outcome.stats.resolves, outcome.stats.attempts), (2, 2));
    assert_eq!(outcome.output.num_rows(), 2);
}

/// The other half: the first segment's batch is out when the second segment is
/// found gone, so the statement is `SnapshotInvalidated`. The store misses
/// once, so a retry would have answered.
#[tokio::test]
async fn a_segment_gone_after_the_first_batch_is_snapshot_invalidated() {
    let (faults, executor) = vanishing_segment(2).await;
    let error = execute(&executor, "SELECT value FROM exemplars")
        .await
        .expect_err("a batch was emitted");
    assert_eq!(faults.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
    assert!(matches!(error, SqlError::SnapshotInvalidated), "{error:?}");
}

/// The rows of `query` over exactly the segments of `snapshot`.
async fn pinned_rows(
    executor: &SqlExecutor,
    snapshot: ravel_catalog::Snapshot,
    query: &str,
) -> usize {
    use futures::TryStreamExt;
    let accounting = QueryAccounting::new();
    let batches: Vec<arrow::array::RecordBatch> = executor
        .plan_pinned(tenant().hash(), snapshot, query, &accounting, &[])
        .await
        .expect("plan")
        .execute()
        .await
        .expect("start")
        .try_collect()
        .await
        .expect("rows");
    batches.iter().map(|batch| batch.num_rows()).sum()
}

/// A real compaction of the exemplar's segment, read over the L0 segment and
/// the L1 part together, as a snapshot in the overlap window holds them.
///
/// FLIP: a scan that keeps every record returns two rows.
#[tokio::test]
async fn an_exemplar_in_an_l0_segment_and_its_l1_part_is_one_row() {
    use ravel_maintain::{Bucket, CompactionOutcome, CompactorConfig, FixedClock, compact_bucket};
    use ravel_sql::SegmentLevel;

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let a = series("latency", &[], ValueKind::Scalar, ago(600));
    let ex = exemplar(&a, ago(590), 0.5, (TRACE_A, SPAN), &[("region", "eu")]);
    publish_segment(store.as_ref(), 1, vec![a], vec![ex]).await;
    let b = series("latency", &[], ValueKind::Scalar, ago(500));
    publish_segment(store.as_ref(), 2, vec![b], Vec::new()).await;

    let window = TimeRange {
        start_ns: NOW_NS - NS_PER_HOUR,
        end_ns: NOW_NS,
    };
    let resolve = || async {
        Catalog::new(Arc::clone(&store), CatalogConfig::default())
            .expect("catalog")
            .resolve(&tenant().hash(), Signal::Metrics, window, &[], NOW_NS)
            .await
            .expect("resolve")
    };
    let inputs = resolve().await;
    // Past the seal of the segments' ingest hour.
    let clock = FixedClock::new(NOW_NS + 2 * NS_PER_HOUR);
    let bucket = Bucket::new(tenant().hash(), Signal::Metrics, 0, HOUR);
    let outcome = compact_bucket(store.as_ref(), &clock, &CompactorConfig::default(), &bucket)
        .await
        .expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { parts: 1, .. }),
        "{outcome:?}"
    );
    let part = resolve().await;
    let in_l0 = |snapshot: &ravel_catalog::Snapshot| -> Vec<bool> {
        snapshot
            .segments
            .iter()
            .map(|segment| matches!(segment.level, SegmentLevel::L0))
            .collect()
    };
    assert_eq!(in_l0(&inputs), [true, true]);
    assert_eq!(in_l0(&part), [false]);
    let mut both = inputs.clone();
    both.segments.extend(part.segments.iter().cloned());

    let executor = executor(&store, SqlConfig::default());
    const QUERY: &str = "SELECT ts, value, trace_id, exemplar_labels FROM exemplars";
    for (snapshot, holds) in [(inputs, "L0"), (part, "L1"), (both, "L0 and L1")] {
        assert_eq!(pinned_rows(&executor, snapshot, QUERY).await, 1, "{holds}");
    }
}
