//! What the audit records of `/api/v1/query`, `/api/v1/query_range`,
//! `/api/v1/labels`, `/api/v1/label/{name}/values` and `/api/v1/series` say
//! about the run they record (ADR-5060 decision 8, issue #5070).
//!
//! Every test sends real requests through `ravel_query::http::router` and
//! reads the event the audit sink received. The rules they hold:
//!
//! - a field the surface cannot supply is absent and named in
//!   `query.receipt.unknown`, and a field that does not apply is absent and not
//!   named; neither is written as a zero or an empty digest;
//! - `query.window.basis` is `read` beside the window the engine read, and
//!   `instant` or `request` beside the times the request named;
//! - `query.status` is `error` whenever the caller receives an error
//!   (ADR-5479 decision 7).

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{erasure, keys, publish, record, signal};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_maintain::receipt::{ErasureSet, TenantReceiptKeys, object_set_digest};
use ravel_maintain::result_digest::{ColumnType, DigestTimeUnit, ResultDigester};
use ravel_maintain::{AuditEvent, MaintainError, QueryAuditSink, ReceiptKeys};
use ravel_memory::MemoryBudget;
use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};
use ravel_proto::queryfrag::v1 as pb;
use ravel_query::distrib::client::{DistribError, SliceFetcher, SliceResponse, SliceTiming};
use ravel_query::distrib::{Federation, RemoteCluster};
use ravel_query::erasure::ErasurePredicate;
use ravel_query::http::{AppState, StaticBearerTokenResolver, router};
use ravel_query::{ByteLimit, EngineConfig, QueryEngine, RequestLimit};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId, TimeRange};
use serde_json::Value as Json;
use tower::ServiceExt;
use uuid::Uuid;

const TOKEN: &str = "secret";
const TOKEN_KEY: [u8; 32] = [7; 32];
const NS: i64 = 1_000_000_000;
const MINUTE: i64 = 60;
/// The lookback a selector with no range reads.
const LOOKBACK_S: i64 = 5 * MINUTE;

fn tenant() -> TenantId {
    TenantId::new("acme".to_string())
}

fn tenant_keys() -> TenantReceiptKeys {
    ReceiptKeys::derive(&TOKEN_KEY).for_tenant(&tenant().hash())
}

/// The current minute's start, in seconds. The router reads the wall clock,
/// so the fixtures sit just before it.
fn now_s() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch");
    now.as_secs() as i64 / MINUTE * MINUTE
}

struct RecordingSink {
    events: Mutex<Vec<AuditEvent>>,
    keys: Option<Arc<ReceiptKeys>>,
}

#[async_trait]
impl QueryAuditSink for RecordingSink {
    async fn submit(&self, event: AuditEvent) -> Result<(), MaintainError> {
        self.events.lock().expect("lock").push(event);
        Ok(())
    }

    fn receipt_keys(&self) -> Option<Arc<ReceiptKeys>> {
        self.keys.clone()
    }
}

type Record = BTreeMap<String, String>;

struct App {
    router: Router,
    sink: Arc<RecordingSink>,
}

struct Setup {
    store: Arc<dyn ObjectStoreBackend>,
    config: EngineConfig,
    remotes: Vec<RemoteCluster>,
    keyed: bool,
    /// Whether the app has an audit sink.
    audited: bool,
    /// The bytes the catalog's memory budget holds, unlimited when `None`.
    catalog_bytes: Option<u64>,
}

impl Setup {
    fn new(store: impl ObjectStoreBackend + 'static) -> Self {
        Setup {
            store: Arc::new(store),
            config: EngineConfig::default(),
            remotes: Vec::new(),
            keyed: true,
            audited: true,
            catalog_bytes: None,
        }
    }

    /// An app of its own over `store`, with nothing cached yet.
    fn over(store: &Arc<MemoryStore>) -> Self {
        Setup {
            store: store.clone(),
            ..Setup::new(MemoryStore::new())
        }
    }

    fn app(self) -> App {
        let mut catalog =
            Catalog::new(Arc::clone(&self.store), CatalogConfig::default()).expect("catalog");
        if let Some(bytes) = self.catalog_bytes {
            catalog = catalog.with_memory_budget(Arc::new(MemoryBudget::new(bytes)));
        }
        let mut engine = QueryEngine::new(Arc::new(catalog), self.store, self.config);
        if !self.remotes.is_empty() {
            engine = engine.with_federation(Arc::new(Federation::new(self.remotes)));
        }
        let sink = Arc::new(RecordingSink {
            events: Mutex::default(),
            keys: self
                .keyed
                .then(|| Arc::new(ReceiptKeys::derive(&TOKEN_KEY))),
        });
        let tokens = HashMap::from([(TOKEN.to_string(), tenant())]);
        let mut state = AppState::new(
            Arc::new(engine),
            Arc::new(StaticBearerTokenResolver::new(tokens)),
        );
        if self.audited {
            state = state.with_audit_sink(sink.clone());
        }
        App {
            router: router(state),
            sink,
        }
    }
}

impl App {
    /// Answer `path` with `params`.
    async fn answer(&self, path: &str, params: &[(&str, &str)]) -> (StatusCode, Json) {
        let query: Vec<String> = params
            .iter()
            .map(|(name, value)| format!("{}={}", encode(name), encode(value)))
            .collect();
        let request = Request::builder()
            .uri(format!("{path}?{}", query.join("&")))
            .header("authorization", format!("Bearer {TOKEN}"))
            .body(Body::empty())
            .expect("request");
        let response = self
            .router
            .clone()
            .oneshot(request)
            .await
            .expect("infallible");
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, serde_json::from_slice(&body).expect("json"))
    }

    /// Answer `path` with `params`, and the one record it wrote.
    async fn get(&self, path: &str, params: &[(&str, &str)]) -> (StatusCode, Json, Record) {
        let (status, json) = self.answer(path, params).await;
        let mut events = std::mem::take(&mut *self.sink.events.lock().expect("lock"));
        assert_eq!(events.len(), 1, "one record for {path}");
        let record = events
            .remove(0)
            .attrs
            .into_iter()
            .map(|(name, value)| match value {
                AttrValue::Str(value) => (name, value),
                other => panic!("{name} is not a string: {other:?}"),
            })
            .collect();
        (status, json, record)
    }

    async fn instant(&self, query: &str, at_s: i64) -> (StatusCode, Json, Record) {
        let params = [("query", query), ("time", &at_s.to_string())];
        self.get("/api/v1/query", &params).await
    }

    async fn range(
        &self,
        query: &str,
        start_s: i64,
        end_s: i64,
        step_s: i64,
    ) -> (StatusCode, Json, Record) {
        let (start, end, step) = (start_s.to_string(), end_s.to_string(), step_s.to_string());
        let params = [
            ("query", query),
            ("start", &start),
            ("end", &end),
            ("step", &step),
        ];
        self.get("/api/v1/query_range", &params).await
    }
}

fn encode(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn field<'a>(record: &'a Record, name: &str) -> Option<&'a str> {
    record.get(&format!("query.{name}")).map(String::as_str)
}

fn unknown(record: &Record) -> Vec<&str> {
    field(record, "receipt.unknown")
        .map(|names| names.split(',').collect())
        .unwrap_or_default()
}

/// Asserts each `(field, value)`, `None` for a field that must be absent.
fn assert_fields(record: &Record, want: &[(&str, Option<&str>)]) {
    for (name, value) in want {
        assert_eq!(field(record, name), *value, "{name} of {record:?}");
    }
}

fn labels(pairs: &[(&str, &str)]) -> LabelSet {
    let labels = pairs.iter().map(|(name, value)| Label {
        name: name.to_string(),
        value: value.to_string(),
    });
    LabelSet::new(labels.collect()).expect("labels")
}

/// One series: its metric name, its `job` label, and its samples as seconds
/// and values.
type Series<'a> = (&'a str, &'a str, &'a [(i64, f64)]);

/// Publishes one metrics object holding `series` and returns its key.
async fn publish(store: &dyn ObjectStoreBackend, seq: u64, series: &[Series<'_>]) -> String {
    let tenant_hash = tenant().hash();
    let writer_id = Uuid::from_u128(7);
    let inputs = series
        .iter()
        .map(|(metric, job, samples)| {
            let labels = labels(&[("__name__", metric), ("job", job)]);
            SeriesInput {
                series_id: SeriesId::compute(&tenant(), metric, &labels).expect("series id"),
                labels,
                samples: samples
                    .iter()
                    .map(|(at_s, value)| Sample {
                        ts_ns: at_s * NS,
                        value: *value,
                    })
                    .collect(),
            }
        })
        .collect();
    let written = SegmentWriter::write(
        inputs,
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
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
    .expect("segment");
    let commit = record::build(NewCommitRecord {
        tenant_hash,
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
        created_unix_ns: written.summary.max_event_ts_ns,
        ingest_hour_bucket: u32::try_from(written.summary.max_event_ts_ns / (3_600 * NS))
            .expect("hour"),
    })
    .expect("commit record");
    let key = keys::reconstruct_data_key(&commit).expect("data key");
    publish::put_data_object(store, &key, written.bytes)
        .await
        .expect("put");
    publish::publish(store, &commit, &RetryPolicy::default())
        .await
        .expect("publish");
    key
}

/// Publishes one logs object holding one line at `at_s` and returns its key.
async fn publish_log(store: &dyn ObjectStoreBackend, at_s: i64) -> String {
    let tenant_hash = tenant().hash();
    let resource = [("service.name".to_string(), AttrValue::Str("api".into()))];
    let ts_ns = at_s * NS;
    let mut writer = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: [3; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    writer
        .push(LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1", &[]),
            ts_ns,
            observed_ts_ns: ts_ns,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: "line".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .expect("push");
    let object = bytes::Bytes::from(writer.finish().expect("rlog"));
    let commit = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Logs,
        shard: 0,
        writer_id: Uuid::from_bytes([3; 16]),
        writer_epoch: 1,
        writer_seq: 1,
        object_size: object.len() as u64,
        content_hash: *blake3::hash(&object).as_bytes(),
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: ts_ns,
        max_event_ts_ns: ts_ns,
        min_ingest_ts_ns: ts_ns,
        max_ingest_ts_ns: ts_ns,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns: ts_ns,
        ingest_hour_bucket: u32::try_from(ts_ns / (3_600 * NS)).expect("hour"),
    })
    .expect("commit record");
    let key = keys::reconstruct_data_key(&commit).expect("data key");
    publish::put_data_object(store, &key, object)
        .await
        .expect("put");
    publish::publish(store, &commit, &RetryPolicy::default())
        .await
        .expect("publish");
    key
}

/// Two objects a query near `now` reads, `up` of two jobs each, and one that
/// only a query of an hour earlier does.
async fn publish_fixture(store: &dyn ObjectStoreBackend, now: i64) -> Vec<String> {
    let recent = [(now - 120, 1.5), (now - 60, 2.5)];
    let a = publish(store, 1, &[("up", "a", &recent), ("up", "b", &recent)]).await;
    let b = publish(store, 2, &[("up", "c", &[(now - 60, 4.0)])]).await;
    publish(store, 3, &[("up", "old", &[(now - 3_600, 9.0)])]).await;
    vec![a, b]
}

/// The digest an auditor computes from the keys it lists itself.
fn digest_of(keys: &[String]) -> String {
    hex::encode(object_set_digest(keys.iter().map(String::as_str)))
}

struct Unavailable;

#[async_trait]
impl SliceFetcher for Unavailable {
    async fn fetch(&self, _request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
        Err(DistribError::Transport("down".to_string()))
    }
}

/// A remote that answers with no series of its own.
struct Healthy;

#[async_trait]
impl SliceFetcher for Healthy {
    async fn fetch(&self, _request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
        Ok(SliceResponse {
            scalar: Vec::new(),
            histogram: Vec::new(),
            partials: Vec::new(),
            accounting: Default::default(),
            stats: Default::default(),
            series_returned: 0,
            samples_returned: 0,
            status: pb::status::Code::Ok,
            status_message: String::new(),
            carried_abandoned_spend: false,
            timing: SliceTiming::default(),
        })
    }
}

fn remote(name: &str, fetcher: impl SliceFetcher + 'static) -> RemoteCluster {
    RemoteCluster {
        name: name.to_string(),
        fetcher: Arc::new(fetcher),
        tenant: None,
        skip_unavailable: true,
        soft_timeout: Duration::from_secs(5),
    }
}

/// The figures of `query.cost.<phase>`, by name.
fn cost(record: &Record, phase: &str) -> BTreeMap<String, u64> {
    let text = field(record, &format!("cost.{phase}"))
        .unwrap_or_else(|| panic!("a cost for {phase}: {record:?}"));
    text.split(',')
        .map(|pair| {
            let (name, value) = pair.split_once('=').expect("name=value");
            (name.to_string(), value.parse().expect("a number"))
        })
        .collect()
}

const PHASES: [&str; 7] = [
    "resolve", "plan", "probe", "scan", "keyIndex", "fetch", "rollup",
];

/// The request counts of each phase that has any, as `[get, list, head,
/// retried]`.
fn request_counts(record: &Record) -> Vec<(&'static str, [u64; 4])> {
    PHASES
        .into_iter()
        .map(|phase| {
            let cost = cost(record, phase);
            (
                phase,
                ["get", "list", "head", "retried"].map(|figure| cost[figure]),
            )
        })
        .filter(|(_, counts)| *counts != [0; 4])
        .collect()
}

fn cost_sum(record: &Record, figure: &str) -> u64 {
    PHASES.iter().map(|phase| cost(record, phase)[figure]).sum()
}

/// The receipt of an answered range query, whole: the objects are the two the
/// resolve returned, not the one outside the window, and each field the
/// surface has no value for is named.
#[tokio::test]
async fn a_promql_range_query_records_the_object_set_the_engine_fetched() {
    let store = MemoryStore::new();
    let now = now_s();
    let objects = publish_fixture(&store, now).await;
    let app = Setup::new(store).app();

    let (status, body, record) = app.range("up", now - 60, now, 30).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["stats"]["segmentsFetched"], 2, "{body}");

    let digest = digest_of(&objects);
    let no_erasure = ErasureSet::of(Some(&tenant_keys().erasure), Vec::new());
    let erasure = format!("v1:{}", hex::encode(no_erasure.digest.expect("a key")));
    let start = ((now - 60 - LOOKBACK_S) * NS).to_string();
    let end = (now * NS).to_string();
    assert_fields(
        &record,
        &[
            ("language", Some("promql")),
            ("status", Some("ok")),
            ("outcome", Some("ok")),
            ("refusal", None),
            ("window.basis", Some("read")),
            ("window_start_ns", Some(&start)),
            ("window_end_ns", Some(&end)),
            ("objects.digest", Some(&digest)),
            ("objects.count", Some("2")),
            ("objects.samples.digest", Some(&digest)),
            ("objects.samples.count", Some("2")),
            ("objects.samples.head", Some("none")),
            ("objects.logs.digest", None),
            ("erasure.count", Some("0")),
            ("erasure.digest", Some(&erasure)),
            ("coverage", Some("complete")),
            ("coverage.skipped", None),
            ("strategy", Some("exhaustive_scan")),
            ("strategy.count_index", None),
            ("budgets.requested", None),
            ("cost.basis", Some("phases")),
            ("cost.total", None),
            // Three steps of three series.
            ("result.state", Some("complete")),
            ("result.rows", Some("9")),
            ("result.digest.rows", Some("9")),
            ("result.unstable", None),
        ],
    );
    let enforced = field(&record, "budgets.enforced").expect("enforced budgets");
    let RequestLimit::Bounded(requests) = EngineConfig::default().max_s3_requests else {
        panic!("a bounded default");
    };
    assert_eq!(
        enforced,
        format!("bytes=unlimited,requests={requests},segments=1024")
    );
    assert_eq!(
        unknown(&record),
        [
            "budgets.exceeded",
            "budgets.report",
            "fingerprint",
            "result.key_id",
        ]
    );
    assert_eq!(
        request_counts(&record),
        [("resolve", [4, 2, 0, 0]), ("plan", [2, 0, 0, 0])]
    );
}

/// The object set of an instant query is the engine's own too, and a pending
/// erasure in the snapshot is counted and digested.
#[tokio::test]
async fn an_instant_query_records_its_object_set_and_the_pending_erasures() {
    let store = MemoryStore::new();
    let now = now_s();
    let objects = publish_fixture(&store, now).await;
    let request_id = Uuid::from_u128(1);
    let request = ErasureRequest {
        format_version: 1,
        tenant_hash: tenant().hash().0.to_vec(),
        signal: signal::to_proto(Signal::Metrics) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: 1,
        predicate: vec![ErasurePredicateMatcher {
            key: "job".to_string(),
            value: "a".to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: String::new(),
    };
    store
        .put(
            &keys::erasure_request_key(&tenant().hash(), Signal::Metrics, request_id).expect("key"),
            erasure::encode_request(&request),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put erasure");
    let app = Setup::new(store).app();

    let (_, body, record) = app.instant("up", now).await;
    assert_eq!(body["data"]["result"].as_array().map(Vec::len), Some(2));
    let predicate =
        ErasurePredicate::new(vec![("job".to_string(), "a".to_string())], 0, 0).canonical_bytes();
    let pending = ErasureSet::of(Some(&tenant_keys().erasure), vec![predicate]);
    assert_fields(
        &record,
        &[
            ("objects.digest", Some(&digest_of(&objects))),
            ("erasure.count", Some("1")),
            (
                "erasure.digest",
                Some(&format!(
                    "v1:{}",
                    hex::encode(pending.digest.expect("a key"))
                )),
            ),
        ],
    );
}

/// A query over both signals has one set for each table, and a total that is
/// the set of all their objects.
#[tokio::test]
async fn a_query_over_metrics_and_logs_records_each_table_and_their_union() {
    let store = MemoryStore::new();
    let now = now_s();
    let metrics = publish_fixture(&store, now).await;
    let log = publish_log(&store, now - 60).await;
    let app = Setup::new(store).app();

    let query = r#"up or count_over_time(ravel_log_lines{job="api"}[10m])"#;
    let (status, body, record) = app.instant(query, now).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["result"].as_array().map(Vec::len), Some(4));
    let all: Vec<String> = metrics.iter().chain([&log]).cloned().collect();
    assert_fields(
        &record,
        &[
            ("objects.digest", Some(&digest_of(&all))),
            ("objects.count", Some("3")),
            ("objects.samples.digest", Some(&digest_of(&metrics))),
            ("objects.samples.count", Some("2")),
            (
                "objects.logs.digest",
                Some(&digest_of(std::slice::from_ref(&log))),
            ),
            ("objects.logs.count", Some("1")),
            (
                "window_start_ns",
                Some(&((now - 10 * MINUTE) * NS).to_string()),
            ),
        ],
    );
}

/// An object the first attempt resolved is compacted away before it is read,
/// so that attempt is discarded and the query resolves again. The two resolves
/// return different sets, neither within the other: the record has the second
/// one's. The cost holds both attempts, with the first one's share as retried.
#[tokio::test]
async fn a_retried_query_records_the_answering_attempts_set_and_both_costs() {
    let store = MemoryStore::new();
    let now = now_s();
    let first = publish_fixture(&store, now).await;
    let faults = Arc::new(FaultStore::new(store, FaultPlan::empty()));
    let gate = faults.hold(Op::Get, Some(first[0].clone()), Occurrence::Nth(1));
    let mut setup = Setup::new(MemoryStore::new());
    setup.store = faults.clone();
    let app = setup.app();

    let ((status, body, record), replacement) = tokio::join!(app.instant("up", now), async {
        gate.wait_until_held(1).await;
        let replacement = publish(faults.as_ref(), 4, &[("up", "d", &[(now - 60, 5.0)])]).await;
        let vanished = keys::parse_data_key(&first[0]).expect("data key");
        let commit = keys::commit_key(
            &tenant().hash(),
            Signal::Metrics,
            vanished.shard,
            u32::try_from((now - 60) / 3_600).expect("hour"),
            vanished.writer_id,
            vanished.epoch,
            vanished.seq,
        )
        .expect("commit key");
        assert!(faults.head(&commit).await.is_ok(), "{commit}");
        for key in [&commit, &first[0]] {
            faults.delete(key).await.expect("delete");
        }
        for id in gate.held() {
            assert!(gate.release(id));
        }
        replacement
    });
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(jobs_sorted(&body), ["c", "d"]);
    let second = [first[1].clone(), replacement];
    assert_fields(
        &record,
        &[
            ("objects.digest", Some(&digest_of(&second))),
            ("objects.count", Some("2")),
            ("objects.samples.digest", Some(&digest_of(&second))),
            ("objects.samples.count", Some("2")),
        ],
    );
    assert_eq!(
        request_counts(&record),
        [("resolve", [5, 4, 0, 6]), ("plan", [4, 0, 0, 2])]
    );
}

/// The caller of each surface is refused with a 503, and its record says so:
/// the coverage gate is decided before the record is written (issue #5471).
/// With consent the same answer is served and recorded as partial.
#[tokio::test]
async fn an_unconsented_partial_answer_is_recorded_refused() {
    let store = MemoryStore::new();
    let now = now_s();
    let objects = publish_fixture(&store, now).await;
    let mut setup = Setup::new(store);
    setup.remotes = vec![remote("eu", Unavailable), remote("us", Unavailable)];
    let app = setup.app();

    let (start, end) = ((now - 60).to_string(), now.to_string());
    let window = [("start", start.as_str()), ("end", end.as_str())];
    let mut range = vec![("query", "up"), ("step", "30")];
    range.extend(window);
    let mut series = vec![("match[]", "up")];
    series.extend(window);
    let surfaces = [
        (
            "promql",
            "/api/v1/query",
            vec![("query", "up"), ("time", end.as_str())],
        ),
        ("promql", "/api/v1/query_range", range),
        ("labels", "/api/v1/labels", series.clone()),
        ("label_values", "/api/v1/label/job/values", series.clone()),
        ("series", "/api/v1/series", series),
    ];
    let digest = digest_of(&objects);
    for (language, path, mut params) in surfaces {
        let (status, body, refused) = app.get(path, &params).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {body}");
        assert_eq!(body["errorType"], "unavailable", "{path}");
        assert_fields(
            &refused,
            &[
                ("language", Some(language)),
                ("status", Some("error")),
                ("outcome", Some("refused")),
                ("refusal", Some("partial_coverage")),
                ("coverage", Some("partial")),
                ("coverage.skipped", Some("2")),
                ("objects.digest", Some(&digest)),
                ("cost.basis", Some("phases")),
                ("result.state", Some("none")),
                ("result.digest", None),
                ("result.rows", None),
            ],
        );
        assert!(unknown(&refused).contains(&"objects.remote"), "{path}");

        params.push(("allow_partial", "true"));
        let (status, body, served) = app.get(path, &params).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(body["partial"], true, "{path}");
        assert_fields(
            &served,
            &[
                ("status", Some("ok")),
                ("outcome", Some("ok")),
                ("refusal", None),
                ("coverage", Some("partial")),
                ("coverage.skipped", Some("2")),
                ("objects.digest", Some(&digest)),
            ],
        );
        assert!(unknown(&served).contains(&"objects.remote"), "{path}");
    }
}

/// A federated answer's digest is over this cluster's objects, and the record
/// says that the remote's are not in it, whether or not the remote answered. A
/// query that no remote is asked, for a log metric or with no selector, does
/// not say so.
#[tokio::test]
async fn a_federated_answer_names_the_remote_objects_unknown() {
    let store = Arc::new(MemoryStore::new());
    let now = now_s();
    let objects = publish_fixture(store.as_ref(), now).await;
    let app = |remotes| {
        let mut setup = Setup::new(MemoryStore::new());
        setup.store = store.clone();
        setup.remotes = remotes;
        setup.app()
    };
    let end = now.to_string();
    let start = (now - 60).to_string();
    let series = [
        ("match[]", "up"),
        ("start", start.as_str()),
        ("end", end.as_str()),
    ];

    let digest = digest_of(&objects);
    let federated = app(vec![remote("eu", Healthy)]);
    let local = app(Vec::new());
    let asked = [
        (true, federated.instant("up", now).await.2),
        (true, federated.range("up", now, now, 30).await.2),
        (true, federated.get("/api/v1/series", &series).await.2),
        (false, local.instant("up", now).await.2),
        (false, local.get("/api/v1/series", &series).await.2),
    ];
    for (remote, record) in &asked {
        assert_fields(
            record,
            &[
                ("status", Some("ok")),
                ("coverage", Some("complete")),
                ("objects.digest", Some(&digest)),
                ("objects.count", Some("2")),
            ],
        );
        assert_eq!(unknown(record).contains(&"objects.remote"), *remote);
        let names = unknown(record);
        assert!(names.is_sorted(), "{names:?}");
    }

    for query in ["1 + 1", "count_over_time(ravel_log_lines[5m])"] {
        let (status, body, record) = federated.instant(query, now).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(!unknown(&record).contains(&"objects.remote"), "{query}");
        assert_eq!(field(&record, "coverage"), Some("complete"), "{query}");
    }
}

#[tokio::test]
async fn a_promql_aggregate_is_flagged_unstable_and_a_bare_selector_is_not() {
    let store = MemoryStore::new();
    let now = now_s();
    publish_fixture(&store, now).await;
    let app = Setup::new(store).app();

    let stable = [
        "up",
        r#"up{job="a"} offset 1m"#,
        "(-up)",
        "up + on(job) up",
        "up or up",
        "abs(up)",
        "sort_desc(up)",
        "vector(1)",
        "1",
    ];
    let unstable = [
        "sum(up)",
        "avg by (job) (up)",
        "topk(1, up)",
        "rate(up[5m])",
        "sum_over_time(up[5m])",
        "1 + sum(up)",
        "abs(sum(up))",
        "-(sum(up))",
        "up / on() group_left() sum(up)",
        "histogram_quantile(0.9, up)",
        "max_over_time(up[5m:1m])",
    ];
    let cases = stable
        .iter()
        .map(|query| (*query, None))
        .chain(unstable.map(|query| (query, Some("float_aggregate"))));
    for (query, want) in cases {
        let (status, body, instant) = app.instant(query, now).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        let (status, body, range) = app.range(query, now - 60, now, 30).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        for record in [instant, range] {
            assert_eq!(field(&record, "result.unstable"), want, "{query}");
            assert!(!unknown(&record).contains(&"result.unstable"), "{query}");
            assert_eq!(field(&record, "result.state"), Some("complete"), "{query}");
        }
    }
}

/// The jobs of a result's series, in the order the response has them.
fn jobs(body: &Json) -> Vec<&str> {
    body["data"]["result"]
        .as_array()
        .expect("series")
        .iter()
        .map(|series| series["metric"]["job"].as_str().expect("job"))
        .collect()
}

fn jobs_sorted(body: &Json) -> Vec<&str> {
    let mut jobs = jobs(body);
    jobs.sort_unstable();
    jobs
}

/// `sort` and `sort_desc` hand back the same rows in opposite orders, as do
/// the two sides of `or`, and the digest does not move. A changed value, a
/// changed evaluation time and a missing row each move it.
#[tokio::test]
async fn the_same_series_in_any_order_give_the_same_digest() {
    let store = MemoryStore::new();
    let now = now_s();
    publish(
        &store,
        1,
        &[
            ("up", "a", &[(now - 60, 1.0)]),
            ("up", "b", &[(now - 60, 2.0)]),
        ],
    )
    .await;
    let app = Setup::new(store).app();
    let digest = |record: &Record| {
        field(record, "result.digest")
            .expect("a digest")
            .to_string()
    };

    let (_, ascending, first) = app.instant("sort(up)", now).await;
    let (_, descending, second) = app.instant("sort_desc(up)", now).await;
    assert_eq!(jobs(&ascending), ["a", "b"]);
    assert_eq!(jobs(&descending), ["b", "a"]);
    assert_eq!(digest(&first), digest(&second));

    let (a, b) = (r#"up{job="a"}"#, r#"up{job="b"}"#);
    let (_, _, left) = app.range(&format!("{a} or {b}"), now - 60, now, 30).await;
    let (_, _, right) = app.range(&format!("{b} or {a}"), now - 60, now, 30).await;
    assert_eq!(digest(&left), digest(&right));
    assert_eq!(field(&left, "result.rows"), Some("6"));

    let others = [
        app.instant("abs(-up) * 2", now).await.2,
        app.instant("up", now - 30).await.2,
        app.instant(a, now).await.2,
    ];
    let mut seen = BTreeSet::from([digest(&first)]);
    for other in &others {
        assert!(seen.insert(digest(other)), "{other:?}");
    }
}

/// The digest is the one the guide says how to compute: a row for each sample,
/// of the series' labels, the timestamp and the value's bits.
#[tokio::test]
async fn a_promql_digest_is_the_documented_one() {
    let store = MemoryStore::new();
    let now = now_s();
    publish(&store, 1, &[("up", "a", &[(now - 60, -0.0)])]).await;
    let app = Setup::new(store).app();

    let float_list = || ColumnType::List(Box::new(ColumnType::Float64));
    let spans = || {
        ColumnType::List(Box::new(ColumnType::Struct(vec![
            ("offset".to_string(), ColumnType::Int32),
            ("length".to_string(), ColumnType::UInt32),
        ])))
    };
    let histogram = ColumnType::Struct(vec![
        ("scale".to_string(), ColumnType::Int32),
        ("zero_threshold".to_string(), ColumnType::Float64),
        ("zero_count".to_string(), ColumnType::Float64),
        ("count".to_string(), ColumnType::Float64),
        ("sum".to_string(), ColumnType::Float64),
        ("positive_spans".to_string(), spans()),
        ("negative_spans".to_string(), spans()),
        ("positive_buckets".to_string(), float_list()),
        ("negative_buckets".to_string(), float_list()),
        ("custom_values".to_string(), float_list()),
    ]);
    // `labels` is `None` for a scalar, which has no series.
    let expected = |labels: Option<&[(&str, &str)]>, at_s: &[i64], bits: u64| {
        let columns = [
            (
                "labels",
                ColumnType::Map {
                    key: Box::new(ColumnType::String),
                    value: Box::new(ColumnType::String),
                },
            ),
            (
                "timestamp",
                ColumnType::Timestamp {
                    unit: DigestTimeUnit::Nanosecond,
                    zone: None,
                },
            ),
            ("value", ColumnType::Float64),
            ("histogram", histogram.clone()),
        ];
        let mut digester = ResultDigester::new(tenant_keys().result, &columns).expect("header");
        for at_s in at_s {
            digester
                .row(|row| {
                    match labels {
                        Some(labels) => {
                            row.map(labels.len())?;
                            for (name, value) in labels {
                                row.str(name)?;
                                row.str(value)?;
                            }
                        }
                        None => row.null(),
                    }
                    row.fixed((at_s * NS).to_le_bytes());
                    row.fixed(bits.to_le_bytes());
                    row.null();
                    Ok::<_, ravel_maintain::result_digest::ResultEncodeError>(())
                })
                .expect("row");
        }
        format!("v1:{}", hex::encode(digester.finish()))
    };

    let up: &[(&str, &str)] = &[("__name__", "up"), ("job", "a")];
    let negative_zero = (-0.0f64).to_bits();
    let (_, _, instant) = app.instant("up", now).await;
    assert_eq!(
        field(&instant, "result.digest"),
        Some(expected(Some(up), &[now], negative_zero).as_str())
    );
    let steps = [now - 60, now - 30, now];
    let (_, _, range) = app.range("up", now - 60, now, 30).await;
    assert_eq!(
        field(&range, "result.digest"),
        Some(expected(Some(up), &steps, negative_zero).as_str())
    );
    let two = 2.0f64.to_bits();
    let (_, _, scalar) = app.instant("1 + 1", now).await;
    assert_eq!(
        field(&scalar, "result.digest"),
        Some(expected(None, &[now], two).as_str())
    );
    // A range query answers a scalar as one unlabelled series.
    let (_, body, scalar) = app.range("1 + 1", now - 60, now, 30).await;
    assert_eq!(
        body["data"]["result"][0]["values"].as_array().map(Vec::len),
        Some(3)
    );
    assert_eq!(
        field(&scalar, "result.digest"),
        Some(expected(Some(&[]), &steps, two).as_str())
    );
}

/// The three metadata surfaces record what they resolved and how, and that
/// there is no result to digest. Two selectors resolve the same objects twice,
/// and each object counts once.
#[tokio::test]
async fn labels_and_series_calls_record_metadata_only_and_no_result_digest() {
    let store = MemoryStore::new();
    let now = now_s();
    let objects = publish_fixture(&store, now).await;
    let app = Setup::new(store).app();

    let (start, end) = ((now - 300).to_string(), now.to_string());
    let window = [("start", start.as_str()), ("end", end.as_str())];
    let mut two = vec![("match[]", r#"up{job="a"}"#), ("match[]", r#"up{job="c"}"#)];
    two.extend(window);
    let digest = digest_of(&objects);
    let (start_ns, end_ns) = (((now - 300) * NS).to_string(), (now * NS).to_string());
    for (language, path, params) in [
        ("labels", "/api/v1/labels", window.to_vec()),
        ("labels", "/api/v1/labels", two.clone()),
        ("label_values", "/api/v1/label/job/values", two.clone()),
        ("series", "/api/v1/series", two),
    ] {
        let (status, body, record) = app.get(path, &params).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_fields(
            &record,
            &[
                ("language", Some(language)),
                ("status", Some("ok")),
                ("outcome", Some("ok")),
                ("window.basis", Some("request")),
                ("window_start_ns", Some(&start_ns)),
                ("window_end_ns", Some(&end_ns)),
                ("objects.digest", Some(&digest)),
                ("objects.count", Some("2")),
                ("objects.samples.digest", Some(&digest)),
                ("objects.samples.count", Some("2")),
                ("objects.samples.head", Some("none")),
                ("strategy", Some("metadata_only")),
                ("coverage", Some("complete")),
                ("erasure.count", Some("0")),
                ("cost.basis", Some("phases")),
                ("result.state", Some("none")),
                ("result.digest", None),
                ("result.digest.rows", None),
                ("result.rows", None),
                ("result.unstable", None),
            ],
        );
        assert_eq!(cost_sum(&record, "retried"), 0, "{path}");
        assert_eq!(
            unknown(&record),
            [
                "budgets.exceeded",
                "budgets.report",
                "fingerprint",
                "result.key_id",
            ],
            "{path}"
        );
    }
}

/// The window is the one the engine read: the lookback, the range, the offset
/// and `@` all move it, and two selectors widen it to hold both. Its basis is
/// `read`. A query that reads nothing, or that has no plan, records the times
/// it asked for, with the basis of those.
#[tokio::test]
async fn a_promql_query_records_the_window_it_read_with_basis_read() {
    let store = MemoryStore::new();
    let now = now_s();
    publish_fixture(&store, now).await;
    let app = Setup::new(store).app();

    let pinned = format!("up @ {}", now - 600);
    let cases = [
        ("up", "read", now - LOOKBACK_S, now),
        ("up offset 1m", "read", now - 60 - LOOKBACK_S, now - 60),
        ("rate(up[10m])", "read", now - 600, now),
        ("up + rate(up[10m] offset 1m)", "read", now - 660, now),
        (
            "max_over_time(up[10m:1m])",
            "read",
            now - 600 - LOOKBACK_S,
            now,
        ),
        (pinned.as_str(), "read", now - 600 - LOOKBACK_S, now - 600),
        ("1 + 1", "instant", now, now),
        ("up +", "instant", now, now),
    ];
    for (query, basis, start_s, end_s) in cases {
        let (_, _, record) = app.instant(query, now).await;
        assert_fields(
            &record,
            &[
                ("window.basis", Some(basis)),
                ("window_start_ns", Some(&(start_s * NS).to_string())),
                ("window_end_ns", Some(&(end_s * NS).to_string())),
            ],
        );
    }
    // The last step of the grid is where a range query stops reading.
    let cases = [
        (
            "up offset 1m",
            "read",
            now - 100 - 60 - LOOKBACK_S,
            now - 10 - 60,
        ),
        ("1 + 1", "request", now - 100, now),
        ("up +", "request", now - 100, now),
    ];
    for (query, basis, start_s, end_s) in cases {
        let (_, _, record) = app.range(query, now - 100, now, 30).await;
        assert_fields(
            &record,
            &[
                ("window.basis", Some(basis)),
                ("window_start_ns", Some(&(start_s * NS).to_string())),
                ("window_end_ns", Some(&(end_s * NS).to_string())),
            ],
        );
    }
}

/// An instant query that returns a matrix has a row for each raw sample in the
/// range, not one for each of its three series.
#[tokio::test]
async fn an_instant_query_of_a_range_records_a_row_for_each_raw_sample() {
    let store = MemoryStore::new();
    let now = now_s();
    publish_fixture(&store, now).await;
    let app = Setup::new(store).app();
    let (_, body, record) = app.instant("up[5m]", now).await;
    assert_eq!(body["data"]["resultType"], "matrix", "{body}");
    assert_eq!(jobs_sorted(&body), ["a", "b", "c"]);
    assert_fields(
        &record,
        &[
            ("result.rows", Some("5")),
            ("result.digest.rows", Some("5")),
        ],
    );
}

/// A query with no selector looked and read nothing, which is an empty set and
/// not an unknown one.
#[tokio::test]
async fn a_query_with_no_selector_records_an_empty_object_set() {
    let app = Setup::new(MemoryStore::new()).app();
    let (_, _, record) = app.instant("1 + 1", now_s()).await;
    assert_fields(
        &record,
        &[
            ("objects.count", Some("0")),
            ("objects.digest", Some(&digest_of(&[]))),
            ("erasure.count", Some("0")),
            ("strategy", None),
            ("result.rows", Some("1")),
        ],
    );
    assert_eq!(
        unknown(&record),
        [
            "budgets.exceeded",
            "budgets.report",
            "fingerprint",
            "result.key_id",
            "strategy",
        ]
    );
}

/// A failed query records how it ended and its spend as one total, and names
/// what it could not hand back.
#[tokio::test]
async fn a_failed_query_records_how_it_ended() {
    let now = now_s();
    let default = EngineConfig::default();
    let bytes = EngineConfig {
        max_bytes_scanned: ByteLimit::Bounded(1),
        ..default
    };
    let requests = EngineConfig {
        max_s3_requests: RequestLimit::Bounded(1),
        ..default
    };
    let samples = EngineConfig {
        max_samples: 1,
        ..default
    };
    let cases = [
        (default, "up +", 400, "error", None),
        (bytes, "up", 422, "refused", Some("budget_bytes")),
        (requests, "up", 422, "refused", Some("budget_requests")),
        // No code names the sample cap.
        (samples, "up", 422, "refused", None),
    ];
    for (config, query, http, outcome, refusal) in cases {
        let store = MemoryStore::new();
        publish_fixture(&store, now).await;
        let mut setup = Setup::new(store);
        setup.config = config;
        let app = setup.app();
        let (status, body, record) = app.instant(query, now).await;
        assert_eq!(status.as_u16(), http, "{body}");
        assert_fields(
            &record,
            &[
                ("status", Some("error")),
                ("outcome", Some(outcome)),
                ("refusal", refusal),
                ("cost.basis", Some("pooled")),
                ("result.state", Some("none")),
                ("objects.digest", None),
                ("objects.count", None),
            ],
        );
        let mut want = vec![
            "budgets.exceeded",
            "budgets.report",
            "coverage",
            "erasure.count",
            "erasure.digest",
            "fingerprint",
            "objects.count",
            "objects.digest",
            "objects.tables",
            "result.key_id",
            "strategy",
        ];
        if outcome == "refused" && refusal.is_none() {
            want.insert(9, "refusal");
        }
        assert_eq!(unknown(&record), want, "{outcome} {refusal:?}");

        if let Some(refusal) = refusal {
            let params = [("match[]", "up")];
            let (status, body, record) = app.get("/api/v1/series", &params).await;
            assert_eq!(status.as_u16(), 422, "{body}");
            assert_fields(
                &record,
                &[
                    ("status", Some("error")),
                    ("outcome", Some("refused")),
                    ("refusal", Some(refusal)),
                ],
            );
        }
    }
}

/// The read is held until the paused clock passes the deadline.
#[tokio::test(start_paused = true)]
async fn a_query_past_its_deadline_is_recorded_as_a_timeout() {
    let store = MemoryStore::new();
    let now = now_s();
    publish_fixture(&store, now).await;
    let faults = Arc::new(FaultStore::new(store, FaultPlan::empty()));
    let gate = faults.hold(Op::Get, Some(".rseg".to_string()), Occurrence::Nth(1));
    let mut setup = Setup::new(MemoryStore::new());
    setup.store = faults.clone();
    let app = setup.app();

    let (status, body, record) = app.instant("up", now).await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
    drop(gate);
    assert_fields(
        &record,
        &[
            ("status", Some("error")),
            ("outcome", Some("timeout")),
            ("cost.basis", Some("pooled")),
        ],
    );
    assert_eq!(
        field(&record, "cost.total"),
        Some("get=6,list=2,head=0,wire_bytes=1196")
    );
}

/// A process with no key writes no digest it would have to key, and says why.
#[tokio::test]
async fn without_a_key_the_result_digest_is_named_unknown() {
    let store = MemoryStore::new();
    let now = now_s();
    let objects = publish_fixture(&store, now).await;
    let mut setup = Setup::new(store);
    setup.keyed = false;
    let app = setup.app();
    let (_, _, record) = app.instant("up", now).await;
    assert_fields(
        &record,
        &[
            ("objects.digest", Some(&digest_of(&objects))),
            ("erasure.count", Some("0")),
            ("erasure.digest", None),
            ("result.state", Some("no_key")),
            ("result.rows", Some("3")),
            ("result.digest", None),
            ("result.digest.rows", None),
        ],
    );
    for name in ["erasure.digest", "result.digest", "result.digest.rows"] {
        assert!(unknown(&record).contains(&name), "{name}");
    }
}

/// Publishes one metrics object and one log object an hour a fold at
/// [`now_s`] has sealed, and returns that hour's time.
async fn publish_sealed(store: &dyn ObjectStoreBackend) -> i64 {
    let at = now_s() - 4 * 3_600;
    publish(store, 11, &[("up", "a", &[(at, 1.0)])]).await;
    publish_log(store, at).await;
    at
}

async fn fold(store: &Arc<MemoryStore>, signal: Signal, at_s: i64) {
    Catalog::new(store.clone(), CatalogConfig::default())
        .expect("catalog")
        .fold(
            &tenant().hash(),
            signal,
            Uuid::from_u128(5),
            at_s * NS,
            &[],
            None,
        )
        .await
        .expect("fold");
}

/// The HEAD identity `SnapshotParts::head` reports for `signal` over
/// `window_s`, and what a resolve that returns no parts spends on the same
/// call, as `[get, list, head]`.
async fn oracle(
    store: &Arc<MemoryStore>,
    signal: Signal,
    window_s: (i64, i64),
) -> (Option<String>, [u64; 3]) {
    let fresh = || Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog");
    let range = TimeRange {
        start_ns: window_s.0 * NS,
        end_ns: window_s.1 * NS,
    };
    let (tenant, now_ns) = (tenant().hash(), now_s() * NS);
    let (_, _, parts) = fresh()
        .resolve_pruned_with_parts(
            &tenant,
            signal,
            range,
            &[],
            now_ns,
            None,
            &QueryAccounting::new(),
        )
        .await
        .expect("resolve");
    let plain = QueryAccounting::new();
    fresh()
        .resolve_pruned_with_admission(&tenant, signal, range, &[], now_ns, None, &plain)
        .await
        .expect("resolve");
    let spent = plain.snapshot();
    (
        parts.head().map(ToString::to_string),
        [AccountedOp::Get, AccountedOp::List, AccountedOp::Head].map(|op| spent.s3_requests(op)),
    )
}

fn resolve_requests(record: &Record) -> [u64; 3] {
    let cost = cost(record, "resolve");
    ["get", "list", "head"].map(|figure| cost[figure])
}

/// Each PromQL surface records the HEAD its own metrics resolve read, and a
/// fold between two queries changes what the second records.
///
/// FLIP: dropping the HEAD that `QueryEngine::resolve_unadmitted` gets from either
/// resolve records `none` on the surfaces whose lanes use it.
#[tokio::test]
async fn a_promql_query_records_the_head_of_its_metrics_resolve() {
    let store = Arc::new(MemoryStore::new());
    let at = publish_sealed(store.as_ref()).await;
    let now = now_s();
    let mut heads = Vec::new();
    for fold_at in [now, now + 3_600] {
        fold(&store, Signal::Metrics, fold_at).await;
        let (head, _) = oracle(&store, Signal::Metrics, (at - LOOKBACK_S, at)).await;
        let head = head.expect("a folded HEAD");
        let (start, end) = ((at - 60).to_string(), at.to_string());
        let window = [
            ("match[]", "up"),
            ("start", start.as_str()),
            ("end", end.as_str()),
        ];
        let app = Setup::over(&store).app();
        for (surface, (status, body, record)) in [
            ("query", app.instant("up", at).await),
            ("query_range", app.range("up", at - 60, at, 30).await),
            ("labels", app.get("/api/v1/labels", &window).await),
            ("series", app.get("/api/v1/series", &window).await),
        ] {
            assert_eq!(status, StatusCode::OK, "{surface}: {body}");
            assert_fields(
                &record,
                &[
                    ("objects.samples.count", Some("1")),
                    ("objects.samples.head", Some(&head)),
                    ("objects.logs.head", None),
                ],
            );
            assert!(!unknown(&record).iter().any(|name| name.ends_with(".head")));
        }
        heads.push(head);
    }
    assert_ne!(heads[0], heads[1], "the fold published another HEAD");
}

/// A query over metrics and logs records two HEADs, one for each table, and
/// `none` for the one that was not folded.
///
/// FLIP: dropping the signal filter in `head` (`src/http/receipt.rs`) puts one
/// lane's value, or none at all, on both tables.
#[tokio::test]
async fn a_query_over_two_tables_records_a_head_for_each() {
    let store = Arc::new(MemoryStore::new());
    let at = publish_sealed(store.as_ref()).await;
    let query = "up or count_over_time(ravel_log_lines[5m])";
    let window = (at - LOOKBACK_S, at);

    fold(&store, Signal::Logs, now_s()).await;
    let (logs, _) = oracle(&store, Signal::Logs, window).await;
    let (status, body, record) = Setup::over(&store).app().instant(query, at).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_fields(
        &record,
        &[
            ("objects.samples.head", Some("none")),
            ("objects.logs.head", logs.as_deref()),
        ],
    );

    fold(&store, Signal::Metrics, now_s()).await;
    let (metrics, _) = oracle(&store, Signal::Metrics, window).await;
    assert_ne!(metrics, logs);
    let (_, _, record) = Setup::over(&store).app().instant(query, at).await;
    assert_fields(
        &record,
        &[
            ("objects.samples.head", metrics.as_deref()),
            ("objects.logs.head", logs.as_deref()),
        ],
    );
}

/// The lanes that route nothing charge the catalog's memory budget for no
/// parts, so a budget that refuses every charge costs them neither the answer,
/// the HEAD nor a second resolve. With the audit off they do the same.
///
/// The request budget is what each query costs, pinned, and one request less
/// refuses it.
///
/// FLIP: resolving these lanes with the parts when the audit is on, and again
/// without when their charge is refused, goes past the request budget.
#[tokio::test]
async fn a_request_budget_that_fits_one_resolve_admits_the_lanes_without_parts() {
    let store = Arc::new(MemoryStore::new());
    let at = publish_sealed(store.as_ref()).await;
    let (start, end) = ((at - 60).to_string(), at.to_string());
    let window = |selector| {
        vec![
            ("match[]", selector),
            ("start", start.as_str()),
            ("end", end.as_str()),
        ]
    };
    let series = "/api/v1/series";
    let log_values = vec![
        ("query", "count_over_time(ravel_log_lines[5m])"),
        ("time", end.as_str()),
    ];
    for (lane, table, path, params, exact) in [
        ("metric discovery", "samples", series, window("up"), 5),
        (
            "log discovery",
            "logs",
            series,
            window("ravel_log_lines"),
            6,
        ),
        ("log values", "logs", "/api/v1/query", log_values, 6),
    ] {
        let app = |audited, max| {
            let mut setup = Setup::over(&store);
            setup.audited = audited;
            setup.catalog_bytes = Some(0);
            setup.config.max_s3_requests = RequestLimit::Bounded(max);
            setup.app()
        };
        for audited in [false, true] {
            let (status, body) = app(audited, exact).answer(path, &params).await;
            assert_eq!(status, StatusCode::OK, "{lane} audited={audited}: {body}");
            let (status, body) = app(audited, exact - 1).answer(path, &params).await;
            assert_ne!(status, StatusCode::OK, "{lane} audited={audited}: {body}");
        }
        let (_, _, record) = app(true, exact).get(path, &params).await;
        assert_eq!(resolve_requests(&record), [2, 2, 0], "{lane}");
        assert_fields(
            &record,
            &[
                (&format!("objects.{table}.count"), Some("1")),
                (&format!("objects.{table}.head"), Some("none")),
            ],
        );
    }
}

/// Reading the HEAD's identity adds no store request to any lane, folded or
/// not: each issues exactly what the resolve that returns no parts does.
///
/// FLIP: resolving a second time for the parts doubles every count.
#[tokio::test]
async fn the_head_adds_no_request_to_any_lanes_resolve() {
    let store = Arc::new(MemoryStore::new());
    let at = publish_sealed(store.as_ref()).await;
    let read = (at - LOOKBACK_S, at);
    let (start, end) = (read.0.to_string(), read.1.to_string());
    let window = |selector| {
        [
            ("match[]", selector),
            ("start", start.as_str()),
            ("end", end.as_str()),
        ]
    };
    let series = "/api/v1/series";
    let logs = "count_over_time(ravel_log_lines[5m])";
    // An app for each, so none answers from another's cache.
    let app = || Setup::over(&store).app();
    let mut seen = Vec::new();
    for folded in [false, true] {
        if folded {
            fold(&store, Signal::Metrics, now_s()).await;
            fold(&store, Signal::Logs, now_s()).await;
        }
        for (lane, signal, (status, body, record)) in [
            (
                "metric discovery",
                Signal::Metrics,
                // No name, so the resolve reads no postings, as the oracle's.
                app().get(series, &window(r#"{job="a"}"#)).await,
            ),
            (
                "log discovery",
                Signal::Logs,
                app().get(series, &window("ravel_log_lines")).await,
            ),
            ("log values", Signal::Logs, app().instant(logs, at).await),
        ] {
            assert_eq!(status, StatusCode::OK, "{lane}: {body}");
            let spent = resolve_requests(&record);
            let (_, plain) = oracle(&store, signal, read).await;
            assert_eq!(spent, plain, "{lane} folded={folded}");
            seen.push((lane, folded, spent));
        }
    }
    // `[get, list, head]`.
    assert_eq!(
        seen,
        [
            ("metric discovery", false, [2, 2, 0]),
            ("log discovery", false, [2, 2, 0]),
            ("log values", false, [2, 2, 0]),
            ("metric discovery", true, [2, 2, 0]),
            ("log discovery", true, [2, 2, 0]),
            ("log values", true, [2, 2, 0]),
        ]
    );
}
