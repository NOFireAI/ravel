//! `s3GetHttpRequests` in the statement stats of `POST /api/v1/sql`
//! (ADR-5171 decision 4, issue #5171): each `stats.phases[]` entry reports
//! its store GET calls as `s3GetRequests` and, beside it, those calls plus
//! the HTTP requests counted beyond one per call as `s3GetHttpRequests`;
//! `stats.accounting` reports the same two figures for the whole statement.
//!
//! The store here, [`TallyingStore`], simulates a chosen number of HTTP
//! requests per GET call by calling `ravel_object_store::tally_request` that
//! many times, as an adapter's HTTP connector does for a split read or a
//! retried one. `MemoryStore` alone issues none.
//!
//! The statement reads three RLOG objects through three phases with a
//! different read shape in each: `resolve` reads the catalog's commit records
//! whole, `plan` reads each data object's tail with a suffix GET (the
//! KEY_IDX probe), and `scan` reads each surviving data object whole.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use bytes::Bytes;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_ingest::Clock;
use ravel_logseg::key_index::KeyType;
use ravel_logseg::writer::ObjectIdentity as LogObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, tally_request,
};
use ravel_query::http::StaticBearerTokenResolver;
use ravel_query::{
    DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD, EngineConfig, LogSegmentFetcher, SegmentFetcher,
};
use ravel_sql::{
    DeclaredColumn, DeclaredType, KeyIndexDeclaration, SpanSegmentFetcher, SqlConfig, SqlExecutor,
    StaticDeclaredColumns,
};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantId};
use serde_json::Value;
use tower::ServiceExt;
use uuid::Uuid;

const TOKEN: &str = "acme-token";
const NS_PER_HOUR: i64 = 3_600_000_000_000;
const NOW_NS: i64 = 4 * NS_PER_HOUR;

const OBJECTS: usize = 3;
const BLOCKS: usize = 8;
const RECORDS_PER_BLOCK: usize = 16;
const RECORDS: usize = BLOCKS * RECORDS_PER_BLOCK;

/// HTTP requests the tallying store simulates for a suffix GET of a data
/// object: the plan phase's read.
const SUFFIX_REQUESTS: u64 = 4;
/// HTTP requests it simulates for a whole-object GET of a data object: the
/// scan phase's read.
const WHOLE_REQUESTS: u64 = 3;

const SQL: &str = "SELECT count(*) AS n FROM logs WHERE status_code = 400";

struct FixedClock;
impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        NOW_NS
    }
}

fn tenant() -> TenantId {
    TenantId::new("acme".to_string())
}

// ---- the store --------------------------------------------------------------

/// The shape of a GET call's range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum RangeKind {
    Whole,
    Suffix,
    Bounded,
}

fn kind_of(range: &GetRange) -> RangeKind {
    match range {
        GetRange::Full => RangeKind::Whole,
        GetRange::Suffix(_) => RangeKind::Suffix,
        GetRange::Range(..) => RangeKind::Bounded,
    }
}

/// One GET call a [`TallyingStore`] served.
#[derive(Debug, Clone)]
struct ServedGet {
    data_object: bool,
    kind: RangeKind,
    /// The HTTP requests the call simulated.
    requests: u64,
}

/// A decorator whose `get` calls [`tally_request`] once per simulated HTTP
/// request before it reads from the inner store. With `split` set, a suffix
/// GET of a data object simulates [`SUFFIX_REQUESTS`] requests and a
/// whole-object GET of one [`WHOLE_REQUESTS`]; every other GET, and every GET
/// with `split` unset, simulates one. Every other method delegates.
struct TallyingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    data_keys: Vec<String>,
    split: bool,
    served: Mutex<Vec<ServedGet>>,
}

impl TallyingStore {
    fn new(inner: Arc<dyn ObjectStoreBackend>, data_keys: Vec<String>, split: bool) -> Self {
        TallyingStore {
            inner,
            data_keys,
            split,
            served: Mutex::new(Vec::new()),
        }
    }

    /// Per `(is a data object, range kind)`: the GET calls served and the
    /// requests they simulated beyond one per call.
    fn served(&self) -> BTreeMap<(bool, RangeKind), (u64, u64)> {
        let mut by_shape = BTreeMap::new();
        for get in self
            .served
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            let entry: &mut (u64, u64) = by_shape.entry((get.data_object, get.kind)).or_default();
            entry.0 += 1;
            entry.1 += get.requests - 1;
        }
        by_shape
    }
}

#[async_trait]
impl ObjectStoreBackend for TallyingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let data_object = self.data_keys.iter().any(|k| k == key);
        let kind = kind_of(&range);
        let requests = match (self.split && data_object, kind) {
            (true, RangeKind::Suffix) => SUFFIX_REQUESTS,
            (true, RangeKind::Whole) => WHOLE_REQUESTS,
            _ => 1,
        };
        self.served
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ServedGet {
                data_object,
                kind,
                requests,
            });
        for _ in 0..requests {
            tally_request();
            tokio::task::yield_now().await;
        }
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

// ---- the fixture ------------------------------------------------------------

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A body wide enough that an object of [`RECORDS`] records clears the
/// fetcher's whole-object threshold.
fn body_of(object: usize, i: usize) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&((object * RECORDS + i) as u64).to_le_bytes());
    let mut pad = vec![0u8; 6 * 1024];
    hasher.finalize_xof().fill(&mut pad);
    format!("o{object}r{i:03}|{}", hex(&pad))
}

/// Writes and publishes one KEY_IDX-declared RLOG object whose every record
/// carries `status_code = 400`, and returns its data key.
async fn publish_log(store: &dyn ObjectStoreBackend, seq: usize) -> String {
    let tenant_hash = tenant().hash();
    let writer_id = Uuid::from_u128(5_171_000 + seq as u128);
    let mut writer = RlogWriter::new(
        RlogConfig {
            block_target_records: RECORDS_PER_BLOCK,
            ..RlogConfig::default()
        },
        LogObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq: seq as u64 + 1,
        },
    )
    .with_key_index_fields(vec![("status_code".to_string(), KeyType::I64)]);
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let (min, max) = (1_000 + seq as i64, 1_000 + ((RECORDS - 1) * 4 + seq) as i64);
    for i in 0..RECORDS {
        let ts = 1_000 + (i * 4 + seq) as i64;
        writer
            .push(LogRecord {
                stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: body_of(seq, i),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: vec![("status_code".to_string(), AttrValue::I64(400))],
            })
            .expect("push log record");
    }
    let bytes = writer.finish().expect("finish rlog object");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq as u64 + 1,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: RECORDS as u64,
        series_count: 1,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        min_ingest_ts_ns: min,
        max_ingest_ts_ns: max,
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: 10 + seq as i64,
        ingest_hour_bucket: 0,
    })
    .expect("valid log commit record");
    let key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&key, Bytes::from(bytes), Default::default())
        .await
        .expect("put log data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish log commit");
    key
}

/// A SQL router over `store` with no read cache, the fetcher's default
/// thresholds and two SQL partitions: each object sits between the
/// whole-object threshold and `plan_whole_object_bound()`, so the plan pass
/// probes its KEY_IDX with one suffix GET and the scan reads it whole.
fn sql_router(store: Arc<dyn ObjectStoreBackend>) -> Router {
    let catalog = Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(store.clone()),
        LogSegmentFetcher::new(store.clone()),
        SpanSegmentFetcher::new(store.clone()),
        SqlConfig {
            engine: EngineConfig {
                sql_partition_count: Some(2),
                ..EngineConfig::default()
            },
            ..SqlConfig::default()
        },
        1 << 30,
    )
    .with_declared_column_source(Arc::new(
        StaticDeclaredColumns::new(vec![DeclaredColumn::new("status_code", DeclaredType::I64)])
            .with_key_index(KeyIndexDeclaration {
                columns: vec!["status_code".to_string()],
                trace_id: false,
            }),
    ));
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), tenant());
    let state = ravel_server::sql::SqlState {
        executor: Arc::new(executor),
        tenant_resolver: Arc::new(StaticBearerTokenResolver::new(tokens)),
        store,
        clock: Arc::new(FixedClock),
        max_deadline: Duration::from_secs(60),
        query_accounting: Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
            std::collections::HashSet::new(),
        )),
        query_admission: ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        audit_sink: Arc::new(ravel_maintain::NoopQueryAuditSink),
    };
    ravel_server::sql::router(state)
}

async fn post_sql(app: &Router, sql: &str) -> Value {
    let payload = serde_json::json!({
        "query": sql,
        "start": 0.0,
        "end": NOW_NS as f64 / 1e9,
        "timeout": 60.0,
    })
    .to_string();
    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
        .body(Body::from(payload))
        .expect("build request");
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("oneshot is infallible");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let value: Value = serde_json::from_slice(&bytes).unwrap_or_else(|e| {
        panic!(
            "body is not JSON ({e}): {}",
            String::from_utf8_lossy(&bytes)
        )
    });
    assert_eq!(status, StatusCode::OK, "{sql}: {value}");
    assert_eq!(value["status"], "success", "{sql}: {value}");
    value
}

/// `(s3GetRequests, s3GetHttpRequests)` of every `stats.phases[]` entry, in
/// the response's order. Panics if an entry lacks either figure.
fn phase_gets(v: &Value) -> Vec<(String, u64, u64)> {
    entry_gets(&v["stats"]["phases"])
}

/// [`phase_gets`] over one rendered `phases` array.
fn entry_gets(phases: &Value) -> Vec<(String, u64, u64)> {
    phases
        .as_array()
        .unwrap_or_else(|| panic!("not a phases array: {phases}"))
        .iter()
        .map(|p| {
            let figure = |field: &str| {
                p[field]
                    .as_u64()
                    .unwrap_or_else(|| panic!("{field} is a u64 in {p}"))
            };
            (
                p["phase"].as_str().expect("phase name").to_string(),
                figure("s3GetRequests"),
                figure("s3GetHttpRequests"),
            )
        })
        .collect()
}

fn accounting_figure(v: &Value, field: &str) -> u64 {
    v["stats"]["accounting"][field]
        .as_u64()
        .unwrap_or_else(|| panic!("stats.accounting.{field} is a u64 in {v}"))
}

/// The three published data objects over one `MemoryStore`, with their keys.
async fn published_store() -> (Arc<dyn ObjectStoreBackend>, Vec<String>) {
    let mem: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let bound = LogSegmentFetcher::new(mem.clone()).plan_whole_object_bound();
    let mut data_keys = Vec::new();
    for seq in 0..OBJECTS {
        let key = publish_log(mem.as_ref(), seq).await;
        let size = mem.head(&key).await.expect("head").size;
        assert!(
            size > DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD && size <= bound,
            "object {seq} is {size} bytes, outside ({DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD}, {bound}]"
        );
        data_keys.push(key);
    }
    (mem, data_keys)
}

fn phases(figures: [(&str, u64, u64); 7]) -> Vec<(String, u64, u64)> {
    figures
        .into_iter()
        .map(|(phase, gets, http)| (phase.to_string(), gets, http))
        .collect()
}

/// The statement's figures with one HTTP request per store call, which are
/// also its figures over a store that issues none: 4 resolve GETs, 3 plan
/// GETs and 3 scan GETs, and `s3GetHttpRequests` equal to each.
fn one_request_per_call() -> Vec<(String, u64, u64)> {
    phases([
        ("resolve", 4, 4),
        ("plan", 3, 3),
        ("probe", 0, 0),
        ("scan", 3, 3),
        ("keyIndex", 0, 0),
        ("fetch", 0, 0),
        ("rollup", 0, 0),
    ])
}

/// One statement through `POST /api/v1/sql`, twice over the same objects:
/// through a store that simulates one HTTP request per GET call, and through
/// one that simulates [`SUFFIX_REQUESTS`] for each of the plan phase's three
/// suffix GETs, [`WHOLE_REQUESTS`] for each of the scan phase's three
/// whole-object GETs, and one for each of the resolve phase's four GETs.
///
/// - Each phase's `s3GetHttpRequests` is its own `s3GetRequests` plus its own
///   extra requests: plan 3 + 3 * 3 = 12, scan 3 + 3 * 2 = 9, resolve 4 + 0.
/// - `stats.accounting.s3GetHttpRequests` is the sum over the phases, 25, and
///   `stats.accounting.s3GetRequests` the sum of theirs, 10.
/// - Every `s3GetRequests` figure equals the one-request-per-call run's.
///
/// The expected extra requests are stated as literals and read back from the
/// calls the store served.
#[tokio::test]
async fn each_phase_reports_its_get_calls_plus_its_own_extra_http_requests() {
    let (mem, data_keys) = published_store().await;
    let single = Arc::new(TallyingStore::new(mem.clone(), data_keys.clone(), false));
    let split = Arc::new(TallyingStore::new(mem, data_keys, true));
    let base = post_sql(&sql_router(single.clone()), SQL).await;
    let got = post_sql(&sql_router(split.clone()), SQL).await;
    for v in [&base, &got] {
        assert_eq!(v["data"]["rows"][0][0], (OBJECTS * RECORDS) as u64, "{v}");
    }

    // What each store served, as (calls, requests beyond one per call): the
    // resolve phase's whole reads of catalog objects, the plan phase's suffix
    // reads and the scan phase's whole reads of data objects.
    let resolve_shape = (false, RangeKind::Whole);
    let plan_shape = (true, RangeKind::Suffix);
    let scan_shape = (true, RangeKind::Whole);
    assert_eq!(
        single.served(),
        BTreeMap::from([
            (resolve_shape, (4, 0)),
            (plan_shape, (3, 0)),
            (scan_shape, (3, 0)),
        ]),
    );
    let served = split.served();
    assert_eq!(
        served,
        BTreeMap::from([
            (resolve_shape, (4, 0)),
            (plan_shape, (3, 9)),
            (scan_shape, (3, 6)),
        ]),
    );

    assert_eq!(phase_gets(&base), one_request_per_call(), "{base}");
    let got_phases = phase_gets(&got);
    assert_eq!(
        got_phases,
        phases([
            ("resolve", 4, 4),
            ("plan", 3, 12),
            ("probe", 0, 0),
            ("scan", 3, 9),
            ("keyIndex", 0, 0),
            ("fetch", 0, 0),
            ("rollup", 0, 0),
        ]),
        "{got}"
    );
    // The same figures from the store's own record of each phase's calls.
    for (phase, shape) in [
        ("resolve", resolve_shape),
        ("plan", plan_shape),
        ("scan", scan_shape),
    ] {
        let (calls, extra) = served[&shape];
        let (_, gets, http) = got_phases
            .iter()
            .find(|(name, ..)| name == phase)
            .unwrap_or_else(|| panic!("no {phase} entry in {got}"));
        assert_eq!((*gets, *http), (calls, calls + extra), "{phase}: {got}");
    }

    // The statement reads one table, so that table's own `phases` under
    // `stats.signals` carry the statement's figures.
    let signals = got["stats"]["signals"]
        .as_array()
        .unwrap_or_else(|| panic!("no signals in {got}"));
    assert_eq!(signals.len(), 1, "{got}");
    assert_eq!(signals[0]["table"], "logs", "{got}");
    assert_eq!(entry_gets(&signals[0]["phases"]), got_phases, "{got}");

    // `stats.accounting` reports the sum over the phases, for both figures.
    for (v, gets, http) in [(&base, 10, 10), (&got, 10, 25)] {
        assert_eq!(accounting_figure(v, "s3GetRequests"), gets, "{v}");
        assert_eq!(accounting_figure(v, "s3GetHttpRequests"), http, "{v}");
        let by_phase = phase_gets(v);
        assert_eq!(
            by_phase.iter().map(|(_, gets, _)| gets).sum::<u64>(),
            gets,
            "{v}"
        );
        assert_eq!(
            by_phase.iter().map(|(_, _, http)| http).sum::<u64>(),
            http,
            "{v}"
        );
    }

    // `s3GetRequests` is unchanged by the extra requests, phase by phase.
    let calls_only = |v: &Value| -> Vec<(String, u64)> {
        phase_gets(v)
            .into_iter()
            .map(|(phase, gets, _)| (phase, gets))
            .collect()
    };
    assert_eq!(calls_only(&got), calls_only(&base));
}

/// Over a `MemoryStore`, which issues no HTTP request and so adds nothing to
/// a tally, a store call still counts once in `s3GetHttpRequests`: the figure
/// equals `s3GetRequests` in every phase and in `stats.accounting`.
#[tokio::test]
async fn a_store_that_issues_no_http_request_reports_one_per_store_call() {
    let (mem, _) = published_store().await;
    let v = post_sql(&sql_router(mem), SQL).await;
    assert_eq!(v["data"]["rows"][0][0], (OBJECTS * RECORDS) as u64, "{v}");
    assert_eq!(phase_gets(&v), one_request_per_call(), "{v}");
    assert_eq!(accounting_figure(&v, "s3GetRequests"), 10, "{v}");
    assert_eq!(accounting_figure(&v, "s3GetHttpRequests"), 10, "{v}");
}
