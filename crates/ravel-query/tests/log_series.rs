//! Acceptance tests for [`ravel_query::log_series::fetch_log_series`]
//! (ADR-1103, issue #1106).
//!
//! Two RLOG objects with disjoint ts ranges and distinct stream identities
//! exercise: zero-GET ts-range pruning before any object touches the store,
//! per-phase (Plan vs Scan) GET accounting, stream-label derivation from
//! resource attributes, the `ravel_log_lines`/`ravel_log_bytes` value
//! contract, and the `max_series`/`max_samples` budgets. A `FaultStore` test
//! proves a store-level failure surfaces as `LogSeriesError::Fetch`, not a
//! panic or a silently wrong result.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{Catalog, CatalogConfig, SegmentLevel, SegmentRef};
use ravel_cpu_gate::{CpuGateConfig, InstantClock, JobSize, ReadGate, ReadSite};
use ravel_logseg::footer::kind;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_memory::MemoryBudget;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_promql::LabelMatcher;
use ravel_query::erasure::ErasurePredicate;
use ravel_query::log_series::{
    BODY_MATCHER_LABEL, LOG_BYTES_METRIC, LOG_LINES_METRIC, LogMetric, LogSeriesError,
    LogSeriesRequest, SEVERITY_LABEL, fetch_log_series,
};
use ravel_query::{
    ByteLimit, EngineConfig, LogFetchError, LogSegmentFetcher, PhaseAccounting, QueryEngine,
    QueryPhase, RequestLimit,
};
use ravel_types::accounting::AccountedOp;
use ravel_types::{METRIC_NAME_LABEL, Signal, TenantHash, TimeRange};
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([7u8; 16]);

/// An [`ObjectStoreBackend`] wrapper that counts `get` calls, so a test can
/// prove ts-range pruning skipped an object without touching storage.
struct CountingStore {
    inner: Arc<MemoryStore>,
    gets: AtomicU64,
    requests: std::sync::Mutex<Vec<GetRange>>,
}

impl CountingStore {
    fn new(inner: Arc<MemoryStore>) -> Self {
        CountingStore {
            inner,
            gets: AtomicU64::new(0),
            requests: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn get_count(&self) -> u64 {
        self.gets.load(Ordering::SeqCst)
    }

    /// Every `get` range, in issue order.
    fn requests(&self) -> Vec<GetRange> {
        self.requests.lock().expect("requests").clone()
    }
}

#[async_trait]
impl ObjectStoreBackend for CountingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().expect("requests").push(range);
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
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [7u8; 16],
        shard: 0,
        writer_id: [2u8; 16],
        writer_epoch: 1,
        writer_seq: 1,
    }
}

/// A record on the stream identified by `service.namespace`/`service.name`/
/// `service.instance.id` (so `stream_label_set`'s job/instance derivation has
/// something to derive), with the given severity and body.
fn record(
    namespace: &str,
    name: &str,
    instance: &str,
    ts: i64,
    severity: &str,
    body: &str,
) -> LogRecord {
    let resource = vec![
        (
            "service.namespace".to_string(),
            AttrValue::Str(namespace.to_string()),
        ),
        ("service.name".to_string(), AttrValue::Str(name.to_string())),
        (
            "service.instance.id".to_string(),
            AttrValue::Str(instance.to_string()),
        ),
    ];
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
        attrs: Vec::new(),
    }
}

/// Cuts a block every 3 records so a multi-block object exercises
/// `next_block` more than once, matching `log_fetcher.rs`'s own convention.
fn small_blocks() -> RlogConfig {
    RlogConfig {
        block_target_records: 3,
        ..RlogConfig::default()
    }
}

async fn write_object(store: &MemoryStore, key: &str, records: &[LogRecord]) -> SegmentRef {
    write_with(
        RlogWriter::new(small_blocks(), identity()),
        store,
        key,
        records,
    )
    .await
}

/// Like [`write_object`], but the writer stores a `stream_attrs` blob the
/// reader cannot decode instead of refusing it.
async fn write_object_unchecked(
    store: &MemoryStore,
    key: &str,
    records: &[LogRecord],
) -> SegmentRef {
    let w = RlogWriter::new(small_blocks(), identity()).with_unchecked_stream_attrs();
    write_with(w, store, key, records).await
}

async fn write_with(
    mut w: RlogWriter,
    store: &MemoryStore,
    key: &str,
    records: &[LogRecord],
) -> SegmentRef {
    for r in records {
        w.push(r.clone()).expect("push");
    }
    let bytes = w.finish().expect("finish");
    let size = bytes.len() as u64;
    store
        .put(key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put object");

    let min = records.iter().map(|r| r.ts_ns).min().expect("nonempty");
    let max = records.iter().map(|r| r.ts_ns).max().expect("nonempty");
    SegmentRef {
        data_object_key: key.to_string(),
        object_size: size,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        ingest_hour_bucket: 0,
        sample_count: records.len() as u64,
        series_count: 0,
        shard: 0,
        content_hash: [0u8; 32],
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        declared_column_stats: Default::default(),
    }
}

/// Object A: stream `pay/api`/`i-1`, ts 100..=110, severities INFO (ts != 105)
/// and ERROR (ts == 105), body "boom" at ts 105 and "ok" elsewhere. Object B:
/// stream `pay/worker`/`i-2`, ts 1000..=1010, all INFO/"ok". Disjoint ts
/// ranges and distinct stream identities.
async fn two_objects(store: &MemoryStore) -> (SegmentRef, SegmentRef) {
    let a: Vec<LogRecord> = (100..=110)
        .map(|ts| {
            if ts == 105 {
                record("pay", "api", "i-1", ts, "ERROR", "boom")
            } else {
                record("pay", "api", "i-1", ts, "INFO", "ok")
            }
        })
        .collect();
    let b: Vec<LogRecord> = (1000..=1010)
        .map(|ts| record("pay", "worker", "i-2", ts, "INFO", "ok"))
        .collect();
    let ref_a = write_object(store, "logs/a.rlog", &a).await;
    let ref_b = write_object(store, "logs/b.rlog", &b).await;
    (ref_a, ref_b)
}

/// A record on an arbitrary resource, for fixtures needing more than the
/// fixed `service.namespace`/`service.name`/`service.instance.id` shape
/// [`record`] provides: a resource missing `service.instance.id`, an extra
/// resource attribute (`k8s.pod.name`), or a non-scalar attribute value
/// (`tags`, list-valued) that must be excluded from the derived label set
/// rather than merely renamed.
fn resource_record(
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

fn full_window() -> TimeRange {
    TimeRange {
        start_ns: 0,
        end_ns: 1_000,
    }
}

/// ADR-1103 decisions 2/3 fixture (issue #1106 Finding 3): two objects, four
/// streams.
///
/// Object A: `s1` (`service.name=api`, `k8s.pod.name=p1`) with 5 ERROR
/// records at ts 100-103 (ts 102 shared by two of them; ts 100 and 101 carry
/// `user.id=u1` and a body containing "timeout") and 3 INFO records at ts
/// 104-106, plus `s2` (`service.name=worker`) with 4 ERROR records at ts
/// 107-110.
///
/// Object B: `s1` continuation with 2 more ERROR records at ts 300-301, `s3`
/// (`service.namespace=pay`, `service.name=api`, so `job="pay/api"` --
/// distinct from `s1`'s `job="api"`) with 1 ERROR record at ts 302, and `s4`
/// (`s1`'s exact resource plus a list-valued `tags` attribute, so its label
/// set equals `s1`'s even though its stream id -- and hence STREAM_DIR entry
/// and record count -- differ) with 1 ERROR record at ts 303.
///
/// Every body has a known length; the 8 `job="api"`,`severity_text="ERROR"`
/// bodies (5 from `s1` in A, 2 from `s1` in B, 1 from `s4`) are
/// "timeout-one" (11), "timeout-two-longer" (18), "err-c" (5), "err-d" (5),
/// "solo-exact-body" (15, unique across the whole fixture), "b-one" (5),
/// "b-two" (5), and "s4-body-x" (9) -- summing to exactly 73.
async fn promql_over_logs_fixture(store: &MemoryStore) -> (SegmentRef, SegmentRef) {
    let s1 = [
        ("service.name", AttrValue::Str("api".to_string())),
        ("k8s.pod.name", AttrValue::Str("p1".to_string())),
    ];
    let s2 = [("service.name", AttrValue::Str("worker".to_string()))];
    let s3 = [
        ("service.namespace", AttrValue::Str("pay".to_string())),
        ("service.name", AttrValue::Str("api".to_string())),
    ];
    let s4 = [
        ("service.name", AttrValue::Str("api".to_string())),
        ("k8s.pod.name", AttrValue::Str("p1".to_string())),
        (
            "tags",
            AttrValue::List(vec![AttrValue::Str("x".to_string())]),
        ),
    ];

    let a = vec![
        resource_record(&s1, 100, "ERROR", "timeout-one", &[("user.id", "u1")]),
        resource_record(
            &s1,
            101,
            "ERROR",
            "timeout-two-longer",
            &[("user.id", "u1")],
        ),
        resource_record(&s1, 102, "ERROR", "err-c", &[]),
        resource_record(&s1, 102, "ERROR", "err-d", &[]),
        resource_record(&s1, 103, "ERROR", "solo-exact-body", &[]),
        resource_record(&s1, 104, "INFO", "info-1", &[]),
        resource_record(&s1, 105, "INFO", "info-2", &[]),
        resource_record(&s1, 106, "INFO", "info-3", &[]),
        resource_record(&s2, 107, "ERROR", "work-1", &[]),
        resource_record(&s2, 108, "ERROR", "work-2", &[]),
        resource_record(&s2, 109, "ERROR", "work-3", &[]),
        resource_record(&s2, 110, "ERROR", "work-4", &[]),
    ];
    let b = vec![
        resource_record(&s1, 300, "ERROR", "b-one", &[]),
        resource_record(&s1, 301, "ERROR", "b-two", &[]),
        resource_record(&s3, 302, "ERROR", "pay-err-1", &[]),
        resource_record(&s4, 303, "ERROR", "s4-body-x", &[]),
    ];

    let ref_a = write_object(store, "logs/fixture-a.rlog", &a).await;
    let ref_b = write_object(store, "logs/fixture-b.rlog", &b).await;
    (ref_a, ref_b)
}

fn lines_request<'a>(matchers: &'a [LabelMatcher], window: TimeRange) -> LogSeriesRequest<'a> {
    LogSeriesRequest {
        metric: LogMetric::Lines,
        matchers,
        window,
        erasure: &[],
        max_samples: 1_000,
        max_series: 1_000,
        fan_out: 1,
        max_bytes_scanned: ByteLimit::Unlimited,
        max_s3_requests: RequestLimit::Unlimited,
        deadline: None,
    }
}

/// Acceptance test: a window overlapping only object A, filtered to stream
/// `job="pay/api"`, on `ravel_log_lines`. Object B is pruned by ts range
/// before any GET (zero-GET pruning). Object A's Plan phase reads only its
/// footer and STREAM_DIR section (ADR-1103 decision 2: no BLOCKS byte), and
/// its Scan phase then reads the projected column set for its surviving
/// blocks; no segment is read twice. `with_block_range_threshold(0)` routes
/// this (small, below the default 512 KiB threshold) fixture through the
/// same ranged probe-then-section path a production object above the
/// threshold takes, the way `log_fetcher.rs`'s own tests exercise that path
/// on small fixtures (e.g. `with_block_range_threshold(0)` at line 5753 and
/// others in that file).
#[tokio::test]
async fn log_series_fetch_counts_lines_and_bytes_exactly() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = two_objects(&mem).await;
    let raw = Arc::clone(&mem);
    let counting = Arc::new(CountingStore::new(mem));
    let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>)
        .with_block_range_threshold(0)
        .with_suffix_len(300);

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
    ];
    let window = TimeRange {
        start_ns: 90,
        end_ns: 120,
    };
    let req = lines_request(&matchers, window);
    let accounting = PhaseAccounting::new();

    let out = fetch_log_series(&fetcher, TENANT, &[ref_a, ref_b], &req, &accounting)
        .await
        .expect("fetch_log_series");

    assert_eq!(out.segments_fetched, 1, "only object A overlaps the window");
    assert_eq!(out.segments_pruned, 1, "object B is pruned by ts range");
    assert_eq!(
        out.records_scanned, 11,
        "all 11 of object A's records match the stream"
    );

    assert_eq!(out.series.len(), 2, "one series per distinct severity_text");
    let info = out
        .series
        .iter()
        .find(|s| s.labels.get("severity_text") == Some("INFO"))
        .expect("INFO series");
    let error = out
        .series
        .iter()
        .find(|s| s.labels.get("severity_text") == Some("ERROR"))
        .expect("ERROR series");
    assert_eq!(info.samples.len(), 10);
    assert_eq!(error.samples.len(), 1);
    assert!(
        info.samples.iter().all(|s| s.value == 1.0),
        "ravel_log_lines value is always 1.0"
    );
    assert_eq!(error.samples[0].ts_ns, 105);
    assert_eq!(info.labels.get("job"), Some("pay/api"));
    assert_eq!(info.labels.get("instance"), Some("i-1"));
    assert_eq!(info.labels.get(METRIC_NAME_LABEL), Some(LOG_LINES_METRIC));

    // Object B was pruned by ts range before any GET. Object A's GETs are
    // pinned one by one against its own footer, so a regression that adds or
    // removes a GET on this path is caught by name. `with_suffix_len(300)`
    // fixes the probe window so these counts do not depend on the object's
    // incidental total size. This fetcher has no cache, so nothing the Plan
    // phase read is reused by the Scan phase.
    //
    // Plan (2): the footer probe, then STREAM_DIR, which the 300-byte probe
    // does not reach. Scan (4): its own footer probe; SKIP_IDX and PAGE_DIR in
    // one coalesced GET (the probe reaches neither); STREAM_DIR, which the
    // probe reaches only part of, while FIELD_DIR after it lies wholly inside
    // the probe window and costs no GET; and one chunk run, because the
    // projection's pages across the 4 blocks `small_blocks()` cuts 11 records
    // into (one row group) coalesce into a single run at the default gap. No
    // BLOOM: the stream matcher resolves to a `StreamIn` arm, which the
    // reader never answers from BLOOM. The cap
    // (`MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT`, 4) cannot bind on one run: the
    // count is 4 because the probe carries FIELD_DIR, not because of
    // bridging.
    let snap = accounting.snapshot();
    let plan_gets = snap.phase(QueryPhase::Plan).s3_requests(AccountedOp::Get);
    let scan_gets = snap.phase(QueryPhase::Scan).s3_requests(AccountedOp::Get);
    assert_eq!(
        counting.get_count(),
        plan_gets + scan_gets,
        "every GET this fetch issues is charged to exactly one of Plan or Scan"
    );
    assert_eq!(
        plan_gets, 2,
        "Plan: one footer probe GET, one STREAM_DIR section GET"
    );
    assert_eq!(
        scan_gets, 4,
        "Scan: footer probe + SKIP_IDX/PAGE_DIR + STREAM_DIR + one chunk run"
    );

    let object_a = raw
        .get("logs/a.rlog", GetRange::Full)
        .await
        .expect("object A")
        .data;
    let f = ravel_logseg::footer::open(&object_a).expect("object A footer");
    let section = |k: u32| *f.section(k).expect("section present");
    let (stream_dir, field_dir) = (section(kind::STREAM_DIR), section(kind::FIELD_DIR));
    let (skip_idx, page_dir) = (section(kind::SKIP_IDX), section(kind::PAGE_DIR));
    let blocks = section(kind::BLOCKS);
    assert_eq!(
        field_dir.offset,
        stream_dir.offset + stream_dir.len,
        "the two directories are adjacent"
    );
    let probe_start = object_a.len() as u64 - 300;
    assert!(
        stream_dir.offset < probe_start && field_dir.offset >= probe_start,
        "fixture precondition: the 300-byte probe window starts inside \
         STREAM_DIR and holds FIELD_DIR"
    );
    assert_eq!(
        page_dir.offset,
        skip_idx.offset + skip_idx.len,
        "SKIP_IDX and PAGE_DIR are adjacent"
    );
    let requests = counting.requests();
    assert_eq!(
        requests[..2],
        [
            GetRange::Suffix(300),
            GetRange::Range(stream_dir.offset, stream_dir.offset + stream_dir.len),
        ],
        "Plan: the footer probe, then STREAM_DIR alone"
    );
    let scan = &requests[2..];
    assert_eq!(
        scan[..3],
        [
            GetRange::Suffix(300),
            GetRange::Range(skip_idx.offset, page_dir.offset + page_dir.len),
            GetRange::Range(stream_dir.offset, stream_dir.offset + stream_dir.len),
        ],
        "Scan: probe, SKIP_IDX+PAGE_DIR, STREAM_DIR"
    );
    let chunk_runs: Vec<&GetRange> = scan[3..]
        .iter()
        .filter(|r| {
            matches!(r, GetRange::Range(a, b)
                if *a >= blocks.offset && *b <= blocks.offset + blocks.len)
        })
        .collect();
    assert_eq!(
        (chunk_runs.len(), scan.len()),
        (1, 4),
        "Scan: exactly one chunk run inside BLOCKS, and nothing after it"
    );

    let plan_bytes = snap.phase(QueryPhase::Plan).total_s3_bytes();
    let scan_bytes = snap.phase(QueryPhase::Scan).total_s3_bytes();
    assert!(
        plan_bytes < scan_bytes,
        "Plan reads footer+STREAM_DIR only (no BLOCKS byte); Scan reads the \
         projected BLOCKS data too, so Plan must move strictly fewer bytes \
         (plan_bytes={plan_bytes}, scan_bytes={scan_bytes})"
    );
}

/// `ravel_log_bytes`: sample values are the record body's length, not `1.0`.
#[tokio::test]
async fn log_series_bytes_metric_values_are_body_lengths() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, _ref_b) = two_objects(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_BYTES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
    ];
    let window = TimeRange {
        start_ns: 90,
        end_ns: 120,
    };
    let req = LogSeriesRequest {
        metric: LogMetric::Bytes,
        ..lines_request(&matchers, window)
    };
    let accounting = PhaseAccounting::new();

    let out = fetch_log_series(&fetcher, TENANT, &[ref_a], &req, &accounting)
        .await
        .expect("fetch_log_series");

    let error = out
        .series
        .iter()
        .find(|s| s.labels.get("severity_text") == Some("ERROR"))
        .expect("ERROR series");
    assert_eq!(error.samples[0].value, "boom".len() as f64);
    let info = out
        .series
        .iter()
        .find(|s| s.labels.get("severity_text") == Some("INFO"))
        .expect("INFO series");
    assert!(info.samples.iter().all(|s| s.value == "ok".len() as f64));
}

/// A window disjoint from both objects prunes both by ts range with zero
/// GETs at all: the cheapest possible outcome for a query outside any
/// segment's span.
#[tokio::test]
async fn log_series_window_outside_both_segments_issues_zero_gets() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = two_objects(&mem).await;
    let counting = Arc::new(CountingStore::new(mem));
    let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>);

    let matchers = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
    let window = TimeRange {
        start_ns: 5_000,
        end_ns: 6_000,
    };
    let req = lines_request(&matchers, window);
    let accounting = PhaseAccounting::new();

    let out = fetch_log_series(&fetcher, TENANT, &[ref_a, ref_b], &req, &accounting)
        .await
        .expect("fetch_log_series");

    assert_eq!(out.segments_pruned, 2);
    assert_eq!(out.segments_fetched, 0);
    assert_eq!(out.records_scanned, 0);
    assert!(out.series.is_empty());
    assert_eq!(
        counting.get_count(),
        0,
        "both segments pruned by ts range before any GET"
    );
}

/// `max_series` trips as soon as a matching record would create a series
/// beyond the limit: with the two-severities fixture and `max_series = 1`,
/// the first-seen severity's series fits but the second's does not.
#[tokio::test]
async fn log_series_series_budget_trips_exactly() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, _ref_b) = two_objects(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    let matchers = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
    let window = TimeRange {
        start_ns: 90,
        end_ns: 120,
    };
    let req = LogSeriesRequest {
        max_series: 1,
        ..lines_request(&matchers, window)
    };
    let accounting = PhaseAccounting::new();

    let err = fetch_log_series(&fetcher, TENANT, &[ref_a], &req, &accounting)
        .await
        .expect_err("two severities exceed max_series=1");
    match err {
        LogSeriesError::SeriesExceeded { count, max } => {
            assert_eq!(count, 2);
            assert_eq!(max, 1);
        }
        other => panic!("expected SeriesExceeded, got {other:?}"),
    }
}

/// `max_samples` trips once the running record count exceeds the budget,
/// regardless of how many series it lands in.
#[tokio::test]
async fn log_series_samples_budget_trips_exactly() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, _ref_b) = two_objects(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    let matchers = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
    let window = TimeRange {
        start_ns: 90,
        end_ns: 120,
    };
    let req = LogSeriesRequest {
        max_samples: 5,
        ..lines_request(&matchers, window)
    };
    let accounting = PhaseAccounting::new();

    let err = fetch_log_series(&fetcher, TENANT, &[ref_a], &req, &accounting)
        .await
        .expect_err("11 records exceed max_samples=5");
    match err {
        LogSeriesError::SamplesExceeded { count, max } => {
            assert_eq!(count, 6);
            assert_eq!(max, 5);
        }
        other => panic!("expected SamplesExceeded, got {other:?}"),
    }
}

/// `max_s3_requests` trips at the exact request count `log_series_fetch_counts_lines_and_bytes_exactly`
/// pins for this same fixture and window (2 Plan GETs + 4 Scan GETs = 6 for
/// object A's one segment): `Bounded(5)` is one under that total, so the
/// check after the segment completes must fail with the exact count, never
/// silently truncate or round down to the budget.
#[tokio::test]
async fn log_series_request_budget_trips_exactly() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, _ref_b) = two_objects(&mem).await;
    let counting = Arc::new(CountingStore::new(mem));
    let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>)
        .with_block_range_threshold(0)
        .with_suffix_len(300);

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
    ];
    let window = TimeRange {
        start_ns: 90,
        end_ns: 120,
    };
    let req = LogSeriesRequest {
        max_s3_requests: RequestLimit::Bounded(5),
        ..lines_request(&matchers, window)
    };
    let accounting = PhaseAccounting::new();

    let err = fetch_log_series(&fetcher, TENANT, &[ref_a], &req, &accounting)
        .await
        .expect_err("6 requests exceed max_s3_requests=5");
    match err {
        LogSeriesError::RequestsExceeded { requests, max } => {
            assert_eq!(requests, 6);
            assert_eq!(max, 5);
        }
        other => panic!("expected RequestsExceeded, got {other:?}"),
    }
    assert_eq!(
        counting.get_count(),
        6,
        "accounted request count must equal the store's real GET count"
    );
}

/// A deadline already in the past is caught before the first segment's Plan
/// read, never mid-scan silently.
#[tokio::test]
async fn log_series_deadline_exceeded_before_any_fetch() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, _ref_b) = two_objects(&mem).await;
    let counting = Arc::new(CountingStore::new(mem));
    let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>);

    let matchers = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
    let window = TimeRange {
        start_ns: 90,
        end_ns: 120,
    };
    let req = LogSeriesRequest {
        deadline: Some(Instant::now()),
        ..lines_request(&matchers, window)
    };
    let accounting = PhaseAccounting::new();

    let err = fetch_log_series(&fetcher, TENANT, &[ref_a], &req, &accounting)
        .await
        .expect_err("deadline already elapsed");
    assert!(matches!(err, LogSeriesError::DeadlineExceeded));
    assert_eq!(
        counting.get_count(),
        0,
        "the deadline check runs before any GET"
    );
}

/// A store-level failure on the Plan-phase discovery GET surfaces as
/// `LogSeriesError::Fetch`, never a panic, and the fault fires exactly once.
#[tokio::test]
async fn log_series_store_fault_surfaces_as_fetch_error() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, _ref_b) = two_objects(&mem).await;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::Transient("injected".into()))
            .with_key_contains("a.rlog")
            .with_occurrence(Occurrence::Always),
    );
    let fault_store = Arc::new(FaultStore::new(mem, plan));
    let fetcher = LogSegmentFetcher::new(fault_store.clone() as Arc<dyn ObjectStoreBackend>);

    let matchers = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)];
    let window = TimeRange {
        start_ns: 90,
        end_ns: 120,
    };
    let req = lines_request(&matchers, window);
    let accounting = PhaseAccounting::new();

    let err = fetch_log_series(&fetcher, TENANT, &[ref_a], &req, &accounting)
        .await
        .expect_err("injected store fault");
    assert!(
        matches!(err, LogSeriesError::Fetch(_)),
        "expected Fetch, got {err:?}"
    );
    assert_eq!(
        fault_store.fault_count(Op::Get, ravel_object_store::fault::FaultKind::Transient),
        1,
        "the fault must have fired exactly once"
    );
}

/// Finding 3: `s1` (object A + object B) and `s4` (object B) share an
/// identical label set (`s4`'s only difference, a list-valued `tags`
/// resource attribute, is excluded from the label set entirely), so a
/// `job="api"`,`severity_text="ERROR"` selector merges their samples into
/// one series spanning both segments -- not two series that happen to sort
/// adjacently. Flip `series.entry(key)` in `fetch_log_series` (log_series.rs)
/// to key on `record.stream_id` instead of the label-set bytes and this test
/// fails with `series.len() == 3` (s1-in-A, s1-in-B, s4 no longer merge).
#[tokio::test]
async fn log_series_merges_streams_with_identical_label_sets() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "api"),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
    ];
    let req = lines_request(&matchers, full_window());
    let accounting = PhaseAccounting::new();

    let out = fetch_log_series(&fetcher, TENANT, &[ref_a, ref_b], &req, &accounting)
        .await
        .expect("fetch_log_series");

    assert_eq!(
        out.segments_fetched, 2,
        "both objects hold a job=api severity_text=ERROR stream"
    );
    assert_eq!(out.segments_pruned, 0);
    assert_eq!(
        out.series.len(),
        1,
        "s1 (A and B) and s4 (B) share a label set and merge into one series"
    );

    let series = &out.series[0];
    assert_eq!(
        series.samples.len(),
        8,
        "5 from s1 in A, 2 from s1 in B, 1 from s4 in B"
    );
    let mut tss: Vec<i64> = series.samples.iter().map(|s| s.ts_ns).collect();
    tss.sort_unstable();
    assert_eq!(tss, vec![100, 101, 102, 102, 103, 300, 301, 303]);

    let mut names: Vec<&str> = series.labels.iter().map(|l| l.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        vec![
            "__name__",
            "job",
            "k8s_pod_name",
            "otel_scope_name",
            "otel_scope_version",
            "severity_text",
        ],
        "no instance (never set), no tags (list-valued, excluded from the label set)"
    );
    assert_eq!(series.labels.get("job"), Some("api"));
    assert_eq!(series.labels.get("k8s_pod_name"), Some("p1"));
    assert_eq!(series.labels.get("instance"), None);
    assert_eq!(series.labels.get("tags"), None);
}

/// Finding 3: `ravel_log_bytes` over the same 8 records sums to exactly 73
/// (11 + 18 + 5 + 5 + 15 + 5 + 5 + 9, see [`promql_over_logs_fixture`]'s
/// doc). Flip `record.body.len() as f64` to `1.0` in `fetch_log_series` (the
/// `LogMetric::Bytes` arm) and this test fails with `sum == 8.0`.
#[tokio::test]
async fn log_series_bytes_metric_sums_all_body_lengths_exactly() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_BYTES_METRIC),
        LabelMatcher::equal("job", "api"),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
    ];
    let req = LogSeriesRequest {
        metric: LogMetric::Bytes,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();

    let out = fetch_log_series(&fetcher, TENANT, &[ref_a, ref_b], &req, &accounting)
        .await
        .expect("fetch_log_series");

    assert_eq!(out.series.len(), 1);
    assert_eq!(out.series[0].samples.len(), 8);
    let total: f64 = out.series[0].samples.iter().map(|s| s.value).sum();
    assert_eq!(
        total, 73.0,
        "sum of all 8 job=api severity=ERROR body lengths"
    );
}

/// Finding 3 (F2b's severity non-equality post-filter, applied here at
/// fixture scale): `severity_text=~"ERR.*"` matches all 8 ERROR records
/// (proving the regex postfilter runs, not just the equality fast path);
/// `severity_text!="ERROR"` matches `s1`'s 3 INFO records (`s4` carries none).
/// Flip the postfilter's `.all(...)` to `.any(...)` in `fetch_log_series` and
/// the `!=` case fails with `total == 11` (every record passes an `any` over
/// a single always-different-from-"ERROR"-once-negated matcher).
#[tokio::test]
async fn log_series_severity_regex_and_negation_counts() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let refs = [ref_a, ref_b];

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "api"),
        LabelMatcher::regex(SEVERITY_LABEL, "ERR.*").unwrap(),
    ];
    let req = lines_request(&matchers, full_window());
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect("fetch_log_series");
    let total: usize = out.series.iter().map(|s| s.samples.len()).sum();
    assert_eq!(
        total, 8,
        "severity_text=~\"ERR.*\" matches all 8 ERROR records"
    );

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "api"),
        LabelMatcher::not_equal(SEVERITY_LABEL, "ERROR"),
    ];
    let req = lines_request(&matchers, full_window());
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect("fetch_log_series");
    let total: usize = out.series.iter().map(|s| s.samples.len()).sum();
    assert_eq!(
        total, 3,
        "severity_text!=\"ERROR\" matches s1's 3 INFO records"
    );
}

/// Finding 1 (F1), at fixture scale: `__body__=~".*timeout.*"` finds the two
/// `user.id=u1` records, `!~".*timeout.*"` finds the other 6, an exact match
/// on the fixture's one unique body finds 1, and an unanchored `"timeout"`
/// pattern (no wildcards) finds 0 -- proving `__body__` regexes are fully
/// anchored. Flip `body_matchers` (log_series.rs) back to filtering
/// `stream_matchers`'s already-`__body__`-excluded list and every assertion
/// here fails: `.all()` over an empty slice is vacuously true, so all four
/// become "matches everything" (8, 8, 8, 8).
#[tokio::test]
async fn log_series_body_matcher_counts_on_the_fixture() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let refs = [ref_a, ref_b];

    async fn count(
        fetcher: &LogSegmentFetcher,
        refs: &[SegmentRef],
        matchers: &[LabelMatcher],
    ) -> usize {
        let req = lines_request(matchers, full_window());
        let accounting = PhaseAccounting::new();
        let out = fetch_log_series(fetcher, TENANT, refs, &req, &accounting)
            .await
            .expect("fetch_log_series");
        out.series.iter().map(|s| s.samples.len()).sum()
    }

    let base = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "api"),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
    ];

    let mut m = base.to_vec();
    m.push(LabelMatcher::regex(BODY_MATCHER_LABEL, ".*timeout.*").unwrap());
    assert_eq!(
        count(&fetcher, &refs, &m).await,
        2,
        "__body__=~\".*timeout.*\""
    );

    let mut m = base.to_vec();
    m.push(LabelMatcher::not_regex(BODY_MATCHER_LABEL, ".*timeout.*").unwrap());
    assert_eq!(
        count(&fetcher, &refs, &m).await,
        6,
        "__body__!~\".*timeout.*\""
    );

    let mut m = base.to_vec();
    m.push(LabelMatcher::equal(BODY_MATCHER_LABEL, "solo-exact-body"));
    assert_eq!(
        count(&fetcher, &refs, &m).await,
        1,
        "__body__ exact match on a unique body"
    );

    let mut m = base.to_vec();
    m.push(LabelMatcher::regex(BODY_MATCHER_LABEL, "timeout").unwrap());
    assert_eq!(
        count(&fetcher, &refs, &m).await,
        0,
        "unanchored \"timeout\" pattern requires the whole body to equal it"
    );
}

/// Finding 3: a windowless erasure on `user.id=u1` drops both records that
/// carry it (ts 100 and 101), leaving 6 of the 8 `job=api` ERROR samples, and
/// the `ravel_log_bytes` sum drops by exactly their two lengths (73 - 11 -
/// 18 = 44). A predicate windowed to `[101, 102)` erases only the ts=101
/// record, leaving 7. Flip `retain_log_records`'s `!p.has_window() ||
/// p.ts_in_window(...)` to `&&` in erasure.rs and the windowless case fails
/// (a predicate with no window has `has_window() == false`, so `&&` makes
/// its match always false and nothing is erased: `total == 8`).
#[tokio::test]
async fn log_series_erasure_excludes_matching_records_and_their_bytes() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let refs = [ref_a, ref_b];

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "api"),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
    ];

    let windowless = [ErasurePredicate::windowless(vec![(
        "user.id".to_string(),
        "u1".to_string(),
    )])];
    let req = LogSeriesRequest {
        erasure: &windowless,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect("fetch_log_series");
    let total: usize = out.series.iter().map(|s| s.samples.len()).sum();
    assert_eq!(total, 6, "windowless erasure drops both user.id=u1 records");

    let bytes_matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_BYTES_METRIC),
        LabelMatcher::equal("job", "api"),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
    ];
    let bytes_req = LogSeriesRequest {
        metric: LogMetric::Bytes,
        erasure: &windowless,
        ..lines_request(&bytes_matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &refs, &bytes_req, &accounting)
        .await
        .expect("fetch_log_series");
    let sum: f64 = out
        .series
        .iter()
        .flat_map(|s| &s.samples)
        .map(|s| s.value)
        .sum();
    assert_eq!(
        sum, 44.0,
        "73 total minus \"timeout-one\" (11) and \"timeout-two-longer\" (18)"
    );

    let windowed = [ErasurePredicate::new(
        vec![("user.id".to_string(), "u1".to_string())],
        101,
        102,
    )];
    let req = LogSeriesRequest {
        erasure: &windowed,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect("fetch_log_series");
    let total: usize = out.series.iter().map(|s| s.samples.len()).sum();
    assert_eq!(
        total, 7,
        "the [101, 102) window excludes ts=100, so only the ts=101 record is erased"
    );
}

/// Bodies of the five records each [`host_pair_fixture`] stream carries, at ts
/// 100..=104 in order: lengths 1..=5, so one stream's byte total is 15.
const HOST_PAIR_BODIES: [&str; 5] = ["a", "bb", "ccc", "dddd", "eeeee"];

/// Two streams whose records are identical except for the `host.name`
/// resource attribute (`h1` versus `h2`): `service.name=api` on both, five
/// INFO records each at ts 100..=104 with [`HOST_PAIR_BODIES`], and no
/// per-record attributes, so a predicate on `host.name` is visible only
/// through the merged resource + scope + record view (ADR-0064 decision 2).
/// `host.name` surfaces as the `host_name` label, so each stream is its own
/// series.
async fn host_pair_fixture(store: &MemoryStore) -> SegmentRef {
    let mut records = Vec::new();
    for host in ["h1", "h2"] {
        let resource = [
            ("service.name", AttrValue::Str("api".to_string())),
            ("host.name", AttrValue::Str(host.to_string())),
        ];
        for (ts, body) in (100..).zip(HOST_PAIR_BODIES) {
            records.push(resource_record(&resource, ts, "INFO", body, &[]));
        }
    }
    write_object(store, "logs/host-pair.rlog", &records).await
}

/// `(host_name, sample ts list, value sum)` per series, sorted by host.
async fn host_series(
    fetcher: &LogSegmentFetcher,
    seg_ref: &SegmentRef,
    metric: LogMetric,
    erasure: &[ErasurePredicate],
) -> Vec<(String, Vec<i64>, f64)> {
    let name = match metric {
        LogMetric::Lines => LOG_LINES_METRIC,
        LogMetric::Bytes => LOG_BYTES_METRIC,
    };
    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, name),
        LabelMatcher::equal("job", "api"),
    ];
    let req = LogSeriesRequest {
        metric,
        erasure,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(
        fetcher,
        TENANT,
        std::slice::from_ref(seg_ref),
        &req,
        &accounting,
    )
    .await
    .expect("fetch_log_series");
    let mut series: Vec<(String, Vec<i64>, f64)> = out
        .series
        .iter()
        .map(|s| {
            (
                s.labels
                    .get("host_name")
                    .expect("host_name label")
                    .to_string(),
                s.samples.iter().map(|x| x.ts_ns).collect(),
                s.samples.iter().map(|x| x.value).sum(),
            )
        })
        .collect();
    series.sort_by(|a, b| a.0.cmp(&b.0));
    series
}

fn host_predicate(host: &str) -> ErasurePredicate {
    ErasurePredicate::windowless(vec![("host.name".to_string(), host.to_string())])
}

/// Issue #2541: an erasure predicate naming only a resource attribute
/// (`host.name=h2`) erases that stream's records from `ravel_log_lines` and
/// `ravel_log_bytes`. The line count drops by exactly the erased stream's 5
/// records and its byte sum by exactly its 15 bytes, and the `host_name="h2"`
/// series is absent rather than present with no samples. The records carry no
/// per-record attributes, so the fetcher's `with_erasure` pre-filter cannot
/// see the subject; remove the `retain_unerased_log_records` call in
/// `fetch_log_series` and both erased assertions fail with h2 still present.
#[tokio::test]
async fn log_series_resource_only_erasure_drops_the_erased_stream() {
    let mem = Arc::new(MemoryStore::new());
    let seg_ref = host_pair_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let all_ts = vec![100, 101, 102, 103, 104];

    assert_eq!(
        host_series(&fetcher, &seg_ref, LogMetric::Lines, &[]).await,
        vec![
            ("h1".to_string(), all_ts.clone(), 5.0),
            ("h2".to_string(), all_ts.clone(), 5.0),
        ],
        "both streams counted before erasure"
    );
    assert_eq!(
        host_series(
            &fetcher,
            &seg_ref,
            LogMetric::Lines,
            &[host_predicate("h2")]
        )
        .await,
        vec![("h1".to_string(), all_ts.clone(), 5.0)],
        "10 lines minus the erased stream's 5; the h2 series is absent"
    );

    assert_eq!(
        host_series(&fetcher, &seg_ref, LogMetric::Bytes, &[]).await,
        vec![
            ("h1".to_string(), all_ts.clone(), 15.0),
            ("h2".to_string(), all_ts.clone(), 15.0),
        ],
        "both streams' bytes before erasure"
    );
    assert_eq!(
        host_series(
            &fetcher,
            &seg_ref,
            LogMetric::Bytes,
            &[host_predicate("h2")]
        )
        .await,
        vec![("h1".to_string(), all_ts, 15.0)],
        "30 bytes minus the erased stream's 15; the h2 series is absent"
    );
}

/// Issue #2541: a resource-only predicate windowed to `[101, 103)` erases only
/// the h2 records at ts 101 and 102 (bodies "bb" and "ccc"), leaving h2's
/// series with ts 100, 103 and 104 and h1 untouched. Fails with the
/// `retain_unerased_log_records` call in `fetch_log_series` removed (h2 keeps
/// all five samples).
#[tokio::test]
async fn log_series_windowed_resource_only_erasure_drops_only_its_window() {
    let mem = Arc::new(MemoryStore::new());
    let seg_ref = host_pair_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let windowed = [ErasurePredicate::new(
        vec![("host.name".to_string(), "h2".to_string())],
        101,
        103,
    )];

    assert_eq!(
        host_series(&fetcher, &seg_ref, LogMetric::Lines, &windowed).await,
        vec![
            ("h1".to_string(), vec![100, 101, 102, 103, 104], 5.0),
            ("h2".to_string(), vec![100, 103, 104], 3.0),
        ],
    );
    assert_eq!(
        host_series(&fetcher, &seg_ref, LogMetric::Bytes, &windowed).await,
        vec![
            ("h1".to_string(), vec![100, 101, 102, 103, 104], 15.0),
            ("h2".to_string(), vec![100, 103, 104], 10.0),
        ],
        "h2's 15 bytes minus \"bb\" (2) and \"ccc\" (3)"
    );
}

/// Issue #2541: predicates that match neither stream through the merged view
/// (a resource value no stream has, and a key no record or stream carries)
/// change nothing.
#[tokio::test]
async fn log_series_unrelated_resource_erasure_changes_nothing() {
    let mem = Arc::new(MemoryStore::new());
    let seg_ref = host_pair_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let unrelated = [
        host_predicate("h3"),
        ErasurePredicate::windowless(vec![("user.id".to_string(), "u1".to_string())]),
    ];

    for metric in [LogMetric::Lines, LogMetric::Bytes] {
        assert_eq!(
            host_series(&fetcher, &seg_ref, metric, &unrelated).await,
            host_series(&fetcher, &seg_ref, metric, &[]).await,
        );
    }
}

/// Issue #2541: a record whose `stream_attrs` blob does not decode, on a query
/// whose predicate needs the merged view to decide it, fails the query with
/// `LogSeriesError::Decode` rather than returning a count. The corrupt record
/// shares its stream id with a well-formed stream in an earlier segment, so
/// the Plan phase serves its labels from the per-query cache and never decodes
/// the corrupt blob; only the merged-view match does. Remove the
/// `retain_unerased_log_records` call in `fetch_log_series` and the query
/// succeeds with a count.
#[tokio::test]
async fn log_series_corrupt_stream_attrs_under_erasure_is_a_typed_error() {
    let mem = Arc::new(MemoryStore::new());
    let resource = [("service.name", AttrValue::Str("api".to_string()))];
    let good = resource_record(&resource, 100, "INFO", "ok", &[]);
    // A non-UTF-8 scope name, which `decode_stream_attrs` rejects. The writer
    // refuses such a blob, so this object bypasses that check on purpose to
    // put one in storage and exercise the reader.
    let mut corrupt = resource_record(&resource, 200, "INFO", "ok", &[]);
    let at = corrupt
        .stream_attrs
        .windows(5)
        .position(|w| w == b"scope")
        .expect("scope name in blob");
    corrupt.stream_attrs[at] = 0xFF;
    let ref_a = write_object(&mem, "logs/good.rlog", &[good]).await;
    let ref_b = write_object_unchecked(&mem, "logs/corrupt.rlog", &[corrupt]).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let refs = [ref_a, ref_b];

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "api"),
    ];

    // Control: with no pending predicate nothing decodes the corrupt blob (the
    // Plan phase serves the stream's labels from its cache), so the same refs
    // answer with one series. A Decode error here would mean the Plan phase
    // decoded it, and the assertion below would then pass for the wrong reason.
    let req = lines_request(&matchers, full_window());
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect("without a pending predicate the corrupt blob is never decoded");
    assert_eq!(out.series.len(), 1, "one job=api series over both segments");

    let erasure = [host_predicate("h2")];
    let req = LogSeriesRequest {
        erasure: &erasure,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let err = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect_err("a corrupt stream_attrs blob under erasure fails the query");
    assert!(
        matches!(err, LogSeriesError::Decode(_)),
        "expected LogSeriesError::Decode, got {err:?}"
    );
}

/// Finding 3: `job=~"api|worker"` selects `s1`+`s4` (merged, `job="api"`)
/// and `s2` (`job="worker"`) -- 2 series. `s3` (`job="pay/api"`) does not
/// match `"api|worker"` and is excluded. With `max_series: 1` the second
/// distinct series trips `SeriesExceeded`. Flip the anchoring `Self::compiled`
/// applies to a regex pattern (drop the `^(?:...)$` wrap in
/// `ravel-promql/src/source.rs`) and `s3` would also match unanchored
/// `"api|worker"` (its job value contains neither as a full match, so this
/// particular flip does not change this test's count, but the exact-count
/// assertion here is what catches a regression that widened the match set).
#[tokio::test]
async fn log_series_two_jobs_two_series_and_max_series_trips() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let refs = [ref_a, ref_b];

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::regex("job", "api|worker").unwrap(),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
    ];
    let req = lines_request(&matchers, full_window());
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect("fetch_log_series");
    assert_eq!(
        out.series.len(),
        2,
        "job=api (s1+s4 merged) and job=worker (s2)"
    );

    let req = LogSeriesRequest {
        max_series: 1,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let err = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect_err("two distinct job series exceed max_series=1");
    match err {
        LogSeriesError::SeriesExceeded { count, max } => {
            assert_eq!(count, 2);
            assert_eq!(max, 1);
        }
        other => panic!("expected SeriesExceeded, got {other:?}"),
    }
}

/// Finding 3 (F2b's no-matching-stream segment prune): `job="nomatch"`
/// matches no stream in either object, so both are pruned after Plan-phase
/// STREAM_DIR discovery and neither reaches Scan. Every GET this fetch
/// issues is therefore a Plan-phase STREAM_DIR read (one whole-object GET
/// per object, both fixture objects being under the default
/// `block_range_threshold`) and Scan issues none. Flip the `if
/// matching_streams.is_empty() { segments_pruned += 1; continue; }` guard in
/// `fetch_log_series` to a no-op and this test fails: `scan_gets` becomes
/// nonzero (both objects proceed to Scan despite matching no stream).
#[tokio::test]
async fn log_series_nomatch_job_prunes_both_segments_with_zero_scan_gets() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let counting = Arc::new(CountingStore::new(mem));
    let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>);
    let refs = [ref_a, ref_b];

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "nomatch"),
    ];
    let req = lines_request(&matchers, full_window());
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
        .await
        .expect("fetch_log_series");

    assert!(out.series.is_empty());
    assert_eq!(
        out.segments_pruned, 2,
        "no stream in either object has job=nomatch"
    );
    assert_eq!(out.segments_fetched, 0);

    let snap = accounting.snapshot();
    let plan_gets = snap.phase(QueryPhase::Plan).s3_requests(AccountedOp::Get);
    let scan_gets = snap.phase(QueryPhase::Scan).s3_requests(AccountedOp::Get);
    assert_eq!(
        scan_gets, 0,
        "Scan phase never runs: both segments pruned in Plan"
    );
    assert_eq!(
        plan_gets, 2,
        "one whole-object GET per object for STREAM_DIR discovery"
    );
    assert_eq!(
        counting.get_count(),
        plan_gets,
        "every GET this fetch issues is a Plan-phase STREAM_DIR read"
    );
}

/// Finding 3: a stream matcher on a label no series carries follows PromQL's
/// absent-as-empty-string rule (`ravel-promql/src/matchers.rs`):
/// `instance!=""` excludes every `job=api` series (absent reads as `""`, and
/// `"" != ""` is false), while `instance=""` and `instance!~".+"` keep all 11
/// `job=api` samples. Flip `LabelMatcher::is_match`'s `labels.get(&self.name)
/// .unwrap_or("")` to `.unwrap_or("<absent>")` and the `instance=""` case
/// fails (`"<absent>" == ""` is false, so it would exclude everything
/// instead of keeping it).
#[tokio::test]
async fn log_series_absent_label_matcher_follows_promql_empty_string_rule() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let refs = [ref_a, ref_b];

    let base = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "api"),
    ];

    for (extra, expect_total, label) in [
        (LabelMatcher::not_equal("instance", ""), 0, "instance!=\"\""),
        (LabelMatcher::equal("instance", ""), 11, "instance=\"\""),
        (
            LabelMatcher::not_regex("instance", ".+").unwrap(),
            11,
            "instance!~\".+\"",
        ),
    ] {
        let mut matchers = base.to_vec();
        matchers.push(extra);
        let req = lines_request(&matchers, full_window());
        let accounting = PhaseAccounting::new();
        let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
            .await
            .expect("fetch_log_series");
        let total: usize = out.series.iter().map(|s| s.samples.len()).sum();
        assert_eq!(
            total, expect_total,
            "{label}: instance is absent on every job=api series"
        );
    }
}

/// Finding 3: a window covering only object A's ts range fetches exactly one
/// segment.
#[tokio::test]
async fn log_series_window_covering_only_object_a_fetches_one_segment() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, ref_b) = promql_over_logs_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "api"),
    ];
    let window = TimeRange {
        start_ns: 0,
        end_ns: 200,
    };
    let req = lines_request(&matchers, window);
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &[ref_a, ref_b], &req, &accounting)
        .await
        .expect("fetch_log_series");

    assert_eq!(out.segments_fetched, 1, "only object A overlaps [0, 200]");
}

/// Finding 3 (#1106, log_series.rs:370): two
/// `severity_text` equality matchers must conjoin like every other pair of
/// matchers in a PromQL selector -- `severity_text="ERROR"` AND
/// `severity_text="INFO"` can never both hold for one record, so the
/// selector must return zero series, not every ERROR record. A second case
/// with two IDENTICAL equalities must behave exactly like a single one.
///
/// Object A ([`two_objects`]) has exactly one ERROR record (ts=105) among 10
/// INFO records on stream `job="pay/api"`. The scan pushes down the first
/// `severity_text` equality (`"ERROR"`) as a content predicate, so only that
/// one record reaches the per-record loop; `severity_post` then evaluates
/// every other `severity_text` matcher against it.
///
/// Demonstrated failing against the pre-fix code: before the fix,
/// `severity_postfilters` excluded every `Eq`-op `severity_text` matcher
/// unconditionally (`m.op != MatchOp::Eq`, no index tracking), so the second
/// `severity_text="INFO"` matcher was dropped along with the pushed-down
/// first one instead of surviving as a post-filter. With no post-filter left
/// to reject it, the single scanned ERROR record was accepted unconditionally
/// and this test's first case returned 1 series / 1 sample instead of the
/// empty result PromQL conjunction requires. The fix (log_series.rs:385,
/// `severity_postfilters`) keeps every `severity_text` matcher except the one
/// at `pushed_index`, so the second `severity_text="INFO"` matcher survives
/// as a post-filter and rejects the ERROR record: `"ERROR" != "INFO"`.
#[tokio::test]
async fn log_series_conflicting_severity_equalities_return_no_samples() {
    let mem = Arc::new(MemoryStore::new());
    let (ref_a, _ref_b) = two_objects(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    let window = TimeRange {
        start_ns: 90,
        end_ns: 120,
    };

    // Conflicting: ERROR and INFO can never both hold for one record.
    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
        LabelMatcher::equal(SEVERITY_LABEL, "INFO"),
    ];
    let req = lines_request(&matchers, window);
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(
        &fetcher,
        TENANT,
        std::slice::from_ref(&ref_a),
        &req,
        &accounting,
    )
    .await
    .expect("fetch_log_series");
    assert_eq!(
        out.series.len(),
        0,
        "severity_text=\"ERROR\" AND severity_text=\"INFO\" matches no record"
    );
    assert_eq!(
        out.records_scanned, 0,
        "the sole scanned ERROR record is rejected by the INFO post-filter"
    );

    // Identical: repeating the same equality changes nothing.
    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
        LabelMatcher::equal(SEVERITY_LABEL, "ERROR"),
    ];
    let req = lines_request(&matchers, window);
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &[ref_a], &req, &accounting)
        .await
        .expect("fetch_log_series");
    assert_eq!(
        out.series.len(),
        1,
        "two identical severity_text=\"ERROR\" equalities behave like one"
    );
    assert_eq!(out.series[0].samples.len(), 1);
    assert_eq!(out.series[0].samples[0].ts_ns, 105);
    assert_eq!(out.records_scanned, 1);
}

/// Finding 1 (F1), reproducing the review's exact bodies: `ok`, `ok`, `boom`,
/// `request timeout`. `__body__="ok"` finds the two exact matches,
/// `=~".*timeout.*"` finds the "request timeout" record, `!~".*timeout.*"`
/// finds the other three, and an unanchored `=~"timeout"` pattern (no
/// wildcards) finds none. Flip `body_matches`'s `.all(...)` to `.any(...)`
/// in log_series.rs and `!~".*timeout.*"` fails: `.any()` over one negated
/// matcher is the same predicate as `.all()` here (a single matcher), so the
/// flip that actually changes this test's outcome is the one already named
/// in `log_series_body_matcher_counts_on_the_fixture`'s doc (restoring the
/// `stream_matchers`-filtered list, which drops every `__body__` matcher and
/// makes all four counts here 4 instead of 2/1/3/0).
#[tokio::test]
async fn log_series_body_matcher_review_probe_ok_ok_boom_request_timeout() {
    let mem = Arc::new(MemoryStore::new());
    let resource = [("service.name", AttrValue::Str("bodyprobe".to_string()))];
    let records = vec![
        resource_record(&resource, 1, "INFO", "ok", &[]),
        resource_record(&resource, 2, "INFO", "ok", &[]),
        resource_record(&resource, 3, "INFO", "boom", &[]),
        resource_record(&resource, 4, "INFO", "request timeout", &[]),
    ];
    let ref_a = write_object(&mem, "logs/bodyprobe.rlog", &records).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let refs = [ref_a];
    let window = TimeRange {
        start_ns: 0,
        end_ns: 10,
    };

    async fn count(
        fetcher: &LogSegmentFetcher,
        refs: &[SegmentRef],
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> usize {
        let req = lines_request(matchers, window);
        let accounting = PhaseAccounting::new();
        let out = fetch_log_series(fetcher, TENANT, refs, &req, &accounting)
            .await
            .expect("fetch_log_series");
        out.series.iter().map(|s| s.samples.len()).sum()
    }

    let base = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "bodyprobe"),
    ];

    let mut m = base.to_vec();
    m.push(LabelMatcher::equal(BODY_MATCHER_LABEL, "ok"));
    assert_eq!(
        count(&fetcher, &refs, &m, window).await,
        2,
        "__body__=\"ok\""
    );

    let mut m = base.to_vec();
    m.push(LabelMatcher::regex(BODY_MATCHER_LABEL, ".*timeout.*").unwrap());
    assert_eq!(
        count(&fetcher, &refs, &m, window).await,
        1,
        "__body__=~\".*timeout.*\""
    );

    let mut m = base.to_vec();
    m.push(LabelMatcher::not_regex(BODY_MATCHER_LABEL, ".*timeout.*").unwrap());
    assert_eq!(
        count(&fetcher, &refs, &m, window).await,
        3,
        "__body__!~\".*timeout.*\""
    );

    let mut m = base.to_vec();
    m.push(LabelMatcher::regex(BODY_MATCHER_LABEL, "timeout").unwrap());
    assert_eq!(
        count(&fetcher, &refs, &m, window).await,
        0,
        "__body__=~\"timeout\" (unanchored) requires the whole body to equal it"
    );
}

/// Finding 2b (F3) item 4: `fetch_log_series`'s final per-series
/// `RlogWriter::finish` sorts every object's own rows by `(stream_ref, ts)`
/// (crates/ravel-logseg/src/writer.rs), so within one object the scan already
/// comes back ts-ascending regardless of push order: a single-object fixture
/// cannot exercise `fetch_log_series`'s own final
/// `samples.sort_by_key(|s| (s.ts_ns, s.value.to_bits()))`. Two objects for
/// the same stream can: each object is internally sorted, but the segment
/// loop pushes object A's records before object B's, so the per-series
/// `Vec<Sample>` accumulates [50, 60] then [10, 20] before the final sort
/// reorders it. Flip the sort key to a no-op and this test fails: the
/// samples come back in segment-scan order, [50, 60, 10, 20].
#[tokio::test]
async fn log_series_samples_come_back_ts_sorted_across_segments() {
    let mem = Arc::new(MemoryStore::new());
    let resource = [("service.name", AttrValue::Str("sortcheck".to_string()))];
    let later = vec![
        resource_record(&resource, 50, "INFO", "r1", &[]),
        resource_record(&resource, 60, "INFO", "r2", &[]),
    ];
    let earlier = vec![
        resource_record(&resource, 10, "INFO", "r3", &[]),
        resource_record(&resource, 20, "INFO", "r4", &[]),
    ];
    let ref_a = write_object(&mem, "logs/sort-a.rlog", &later).await;
    let ref_b = write_object(&mem, "logs/sort-b.rlog", &earlier).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "sortcheck"),
    ];
    let window = TimeRange {
        start_ns: 0,
        end_ns: 100,
    };
    let req = lines_request(&matchers, window);
    let accounting = PhaseAccounting::new();
    let out = fetch_log_series(&fetcher, TENANT, &[ref_a, ref_b], &req, &accounting)
        .await
        .expect("fetch_log_series");

    assert_eq!(out.series.len(), 1);
    let tss: Vec<i64> = out.series[0].samples.iter().map(|s| s.ts_ns).collect();
    assert_eq!(
        tss,
        vec![10, 20, 50, 60],
        "ascending, even though segment A (later timestamps) is scanned before segment B"
    );
}

/// ADR-1103 decision 1: samples sharing a timestamp within a series order by
/// value bits ascending, never by scan/insertion order. Two `ravel_log_bytes`
/// records at the identical timestamp with different body lengths (so
/// different values), written in both orders, must come back in the same
/// ascending-by-value sequence [1.0, 5.0] regardless of which order they were
/// written and scanned in. Flip the final sort key from
/// `(s.ts_ns, s.value.to_bits())` back to bare `s.ts_ns` and the
/// long-then-short fixture returns [5.0, 1.0] instead, failing this test
/// (`sort_by_key` is stable, so a tie keeps push/scan order).
#[tokio::test]
async fn log_series_equal_timestamp_samples_order_by_value_bits() {
    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_BYTES_METRIC),
        LabelMatcher::equal("job", "tiecheck"),
    ];
    let window = TimeRange {
        start_ns: 0,
        end_ns: 100,
    };

    let short_then_long = vec![
        resource_record(
            &[("service.name", AttrValue::Str("tiecheck".to_string()))],
            50,
            "INFO",
            "a",
            &[],
        ),
        resource_record(
            &[("service.name", AttrValue::Str("tiecheck".to_string()))],
            50,
            "INFO",
            "bbbbb",
            &[],
        ),
    ];
    let mem_a = Arc::new(MemoryStore::new());
    let ref_a = write_object(&mem_a, "logs/tie-a.rlog", &short_then_long).await;
    let fetcher_a = LogSegmentFetcher::new(mem_a as Arc<dyn ObjectStoreBackend>);
    let req_a = LogSeriesRequest {
        metric: LogMetric::Bytes,
        ..lines_request(&matchers, window)
    };
    let accounting_a = PhaseAccounting::new();
    let out_a = fetch_log_series(&fetcher_a, TENANT, &[ref_a], &req_a, &accounting_a)
        .await
        .expect("fetch_log_series");
    assert_eq!(out_a.series.len(), 1);
    let values_a: Vec<f64> = out_a.series[0].samples.iter().map(|s| s.value).collect();
    assert_eq!(
        values_a,
        vec![1.0, 5.0],
        "short body (1 byte) sorts before long body (5 bytes) at the shared timestamp"
    );

    let long_then_short = vec![
        resource_record(
            &[("service.name", AttrValue::Str("tiecheck".to_string()))],
            50,
            "INFO",
            "bbbbb",
            &[],
        ),
        resource_record(
            &[("service.name", AttrValue::Str("tiecheck".to_string()))],
            50,
            "INFO",
            "a",
            &[],
        ),
    ];
    let mem_b = Arc::new(MemoryStore::new());
    let ref_b = write_object(&mem_b, "logs/tie-b.rlog", &long_then_short).await;
    let fetcher_b = LogSegmentFetcher::new(mem_b as Arc<dyn ObjectStoreBackend>);
    let req_b = LogSeriesRequest {
        metric: LogMetric::Bytes,
        ..lines_request(&matchers, window)
    };
    let accounting_b = PhaseAccounting::new();
    let out_b = fetch_log_series(&fetcher_b, TENANT, &[ref_b], &req_b, &accounting_b)
        .await
        .expect("fetch_log_series");
    assert_eq!(out_b.series.len(), 1);
    let values_b: Vec<f64> = out_b.series[0].samples.iter().map(|s| s.value).collect();
    assert_eq!(
        values_b,
        vec![1.0, 5.0],
        "same ascending order even though the write/scan order was reversed"
    );
}

/// A single-stream, single-segment fixture for the `__body__` bloom-pruning
/// acceptance test (issue #1202): 12 INFO records at ts 1..=12, `small_blocks`
/// (`block_target_records: 3`) cutting them into blocks. Body at ts 4 is
/// "needle alpha found" (an exact-equality and an anchored-literal-regex
/// target); body at ts 7 is "needles-only" -- it contains "needle" as a
/// *substring* but tokenizes to the single token "needles", so no
/// `HasWord{word:"needle"}` bloom probe or `phrase_match` can match it. The
/// other ten bodies are ts-keyed fillers containing neither token.
async fn body_prune_fixture(store: &MemoryStore) -> SegmentRef {
    let records: Vec<LogRecord> = (1..=12)
        .map(|ts| {
            let body = match ts {
                4 => "needle alpha found".to_string(),
                7 => "needles-only".to_string(),
                _ => format!("filler-{ts}"),
            };
            record("prune", "check", "i-1", ts, "INFO", &body)
        })
        .collect();
    write_object(store, "logs/body-prune.rlog", &records).await
}

/// Issue #1202 acceptance test: `body_prune_literal` extracts a superset
/// literal from an extractable `__body__` matcher and pushes it as a
/// bloom-pruning `Predicate::HasWord`, so an equality or anchored-literal
/// regex matcher decodes only the one block holding its match, while a bare
/// `.*word.*` regex (no extractable literal) still decodes every block --
/// unchanged from before this change -- and both shapes return exactly the
/// same samples as the unpruned per-record filter alone would.
#[tokio::test]
async fn body_literal_prunes_blocks_without_changing_results() {
    let mem = Arc::new(MemoryStore::new());
    let seg = body_prune_fixture(&mem).await;
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);

    async fn run(
        fetcher: &LogSegmentFetcher,
        seg: &SegmentRef,
        body_matcher: LabelMatcher,
    ) -> ravel_query::log_series::LogSeriesOutput {
        let matchers = [
            LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
            body_matcher,
        ];
        let req = lines_request(&matchers, full_window());
        let accounting = PhaseAccounting::new();
        fetch_log_series(
            fetcher,
            TENANT,
            std::slice::from_ref(seg),
            &req,
            &accounting,
        )
        .await
        .expect("fetch_log_series")
    }

    // (ii) Exact equality: extracts the whole body as the literal, prunes to
    // the one block holding ts 4.
    let out = run(
        &fetcher,
        &seg,
        LabelMatcher::equal(BODY_MATCHER_LABEL, "needle alpha found"),
    )
    .await;
    assert_eq!(
        out.blocks_total, 4,
        "small_blocks cuts 12 records into 4 blocks of 3"
    );
    assert_eq!(
        out.blocks_scanned, 1,
        "the literal prunes to the one block holding ts 4"
    );
    let samples: Vec<_> = out.series.iter().flat_map(|s| s.samples.iter()).collect();
    assert_eq!(samples.len(), 1, "__body__=\"needle alpha found\"");
    assert_eq!(samples[0].ts_ns, 4);
    assert_eq!(samples[0].value, 1.0);

    // (iii) Anchored regex with no metacharacters: same literal, same prune.
    let out = run(
        &fetcher,
        &seg,
        LabelMatcher::regex(BODY_MATCHER_LABEL, "needle alpha found").unwrap(),
    )
    .await;
    assert_eq!(out.blocks_total, 4);
    assert_eq!(
        out.blocks_scanned, 1,
        "__body__=~\"needle alpha found\" extracts the whole (anchored) value, same as equality"
    );
    let samples: Vec<_> = out.series.iter().flat_map(|s| s.samples.iter()).collect();
    assert_eq!(samples.len(), 1, "__body__=~\"needle alpha found\"");
    assert_eq!(samples[0].ts_ns, 4);
    assert_eq!(samples[0].value, 1.0);

    // (iii-b) Two extractable `__body__` matchers on one selector: one
    // `Predicate::HasWord` arm is pushed per matcher, never collapsed, and the
    // conjunction of two supersets is still a superset of the conjunction. The
    // prune and the samples must be exactly what either arm alone produces.
    let out = {
        let matchers = [
            LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
            LabelMatcher::equal(BODY_MATCHER_LABEL, "needle alpha found"),
            LabelMatcher::regex(BODY_MATCHER_LABEL, "needle alpha found").unwrap(),
        ];
        let req = lines_request(&matchers, full_window());
        let accounting = PhaseAccounting::new();
        fetch_log_series(
            &fetcher,
            TENANT,
            std::slice::from_ref(&seg),
            &req,
            &accounting,
        )
        .await
        .expect("fetch_log_series")
    };
    assert_eq!(out.blocks_total, 4);
    assert_eq!(
        out.blocks_scanned, 1,
        "two extractable matchers push two arms and still prune to the one block holding ts 4"
    );
    let samples: Vec<_> = out.series.iter().flat_map(|s| s.samples.iter()).collect();
    assert_eq!(samples.len(), 1, "equality AND anchored regex on the body");
    assert_eq!(samples[0].ts_ns, 4);
    assert_eq!(samples[0].value, 1.0);

    // (iv) `.*needle.*` extracts no literal (no token-bounded run survives the
    // trim): every block is still decoded, and the per-record filter alone
    // finds both ts 4 ("needle alpha found") and ts 7 ("needles-only",
    // substring match, not a token match -- this is exactly why no literal
    // may be pushed here).
    let out = run(
        &fetcher,
        &seg,
        LabelMatcher::regex(BODY_MATCHER_LABEL, ".*needle.*").unwrap(),
    )
    .await;
    assert_eq!(out.blocks_total, 4);
    assert_eq!(
        out.blocks_scanned, 4,
        "no literal is extractable from .*needle.*, so no block is pruned"
    );
    let mut samples: Vec<_> = out
        .series
        .iter()
        .flat_map(|s| s.samples.iter())
        .map(|s| s.ts_ns)
        .collect();
    samples.sort_unstable();
    assert_eq!(samples, vec![4, 7], "__body__=~\".*needle.*\"");

    // Negated matcher: `body_prune_literal` must decline it (Ne/Nre always
    // None), so every one of the other 11 records still surfaces.
    let out = run(
        &fetcher,
        &seg,
        LabelMatcher::not_equal(BODY_MATCHER_LABEL, "needle alpha found"),
    )
    .await;
    assert_eq!(out.blocks_total, 4);
    assert_eq!(
        out.blocks_scanned, 4,
        "a negated matcher pushes no literal, so no block is pruned"
    );
    let total: usize = out.series.iter().map(|s| s.samples.len()).sum();
    assert_eq!(total, 11, "__body__!=\"needle alpha found\"");
}

// ---------------------------------------------------------------------------
// Fan-out (issue #6015): several segments in flight, one answer.
// ---------------------------------------------------------------------------

/// Which held GET a step of [`drive`] releases.
#[derive(Clone, Copy, Debug)]
enum Release {
    /// The GET of the lowest key, so segments finish in order.
    Oldest,
    /// The GET of the highest key, so later segments finish first.
    Newest,
    /// The GET of the key with the fewest releases, so segments advance
    /// together.
    Level,
}

/// The object keys with a held GET, each once, sorted.
fn held_keys(gate: &GateHandle) -> Vec<String> {
    let keys: BTreeSet<String> = gate
        .held_details()
        .into_iter()
        .map(|(_, _, key)| key)
        .collect();
    keys.into_iter().collect()
}

/// Polls `fut` until it is done or only waits for held GETs. The store under
/// the gate answers at once and nothing is spawned, so a few polls are enough;
/// a yield between them renews tokio's per-poll budget.
async fn settle<F: Future>(fut: &mut Pin<&mut F>) -> Poll<F::Output> {
    for _ in 0..8 {
        if let Poll::Ready(out) = futures::poll!(fut.as_mut()) {
            return Poll::Ready(out);
        }
        tokio::task::yield_now().await;
    }
    Poll::Pending
}

/// Per released GET, the keys held before the release and the key released.
type Steps = Vec<(Vec<String>, String)>;

/// Runs `fut` to its end, releasing one held GET each time it can only wait.
async fn drive<F: Future>(fut: F, gate: &GateHandle, release: Release) -> (F::Output, Steps) {
    drive_watching(fut, gate, release, 1_000, || {}).await
}

/// [`drive`] that fails at GET `most_gets + 1` and calls `watch` before each
/// release.
async fn drive_watching<F: Future>(
    fut: F,
    gate: &GateHandle,
    release: Release,
    most_gets: usize,
    mut watch: impl FnMut(),
) -> (F::Output, Steps) {
    let mut fut = std::pin::pin!(fut);
    let mut steps: Steps = Vec::new();
    loop {
        if let Poll::Ready(out) = settle(&mut fut).await {
            return (out, steps);
        }
        let mut held: Vec<(String, u64)> = gate
            .held_details()
            .into_iter()
            .map(|(id, _, key)| (key, id))
            .collect();
        held.sort();
        let (key, id) = match release {
            Release::Oldest => held.first(),
            Release::Newest => held.last(),
            Release::Level => held
                .iter()
                .min_by_key(|(key, _)| steps.iter().filter(|(_, k)| k == key).count()),
        }
        .expect("a pending fetch must wait for a held GET")
        .clone();
        assert!(steps.len() < most_gets, "more than {most_gets} GETs");
        watch();
        steps.push((held_keys(gate), key));
        assert!(gate.release(id));
    }
}

/// A fetcher over `mem` whose every GET is held until released.
fn held_fetcher(
    mem: &Arc<MemoryStore>,
    plan: FaultPlan,
) -> (
    LogSegmentFetcher,
    GateHandle,
    Arc<FaultStore<Arc<MemoryStore>>>,
) {
    let store = Arc::new(FaultStore::new(Arc::clone(mem), plan));
    let gate = store.hold(Op::Get, None, Occurrence::Always);
    let fetcher = LogSegmentFetcher::new(store.clone() as Arc<dyn ObjectStoreBackend>);
    (fetcher, gate, store)
}

fn segment_key(i: usize) -> String {
    format!("logs/s{i:02}.rlog")
}

/// `n` objects of 4 `job="pay/api"` records each, one series per object
/// (`instance`), keys in segment order.
async fn equal_segments(store: &MemoryStore, n: usize) -> Vec<SegmentRef> {
    let mut refs = Vec::new();
    for i in 0..n {
        let records: Vec<LogRecord> = (0..4)
            .map(|r| {
                let ts = (i * 10 + r) as i64;
                record("pay", "api", &format!("i-{i:02}"), ts, "INFO", "ok")
            })
            .collect();
        refs.push(write_object(store, &segment_key(i), &records).await);
    }
    refs
}

fn lines_matchers() -> [LabelMatcher; 1] {
    [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC)]
}

/// `r` with a `stream_attrs` blob that does not decode: a non-UTF-8 scope name.
fn with_undecodable_attrs(mut r: LogRecord) -> LogRecord {
    let at = r
        .stream_attrs
        .windows(5)
        .position(|w| w == b"scope")
        .expect("scope name in blob");
    r.stream_attrs[at] = 0xFF;
    r
}

/// Exactly `fan_out` segments are open at once while that many are left, and
/// at no step more, whichever segment finishes first.
#[tokio::test]
async fn fan_out_segments_are_open_at_once_and_never_more() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let matchers = lines_matchers();
    for fan_out in [1usize, 3, 8] {
        for release in [Release::Oldest, Release::Newest] {
            let (fetcher, gate, _) = held_fetcher(&mem, FaultPlan::empty());
            let req = LogSeriesRequest {
                fan_out,
                ..lines_request(&matchers, full_window())
            };
            let accounting = PhaseAccounting::new();
            let (out, steps) = drive(
                fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting),
                &gate,
                release,
            )
            .await;
            assert_eq!(out.expect("fetch_log_series").records_scanned, 64);

            let first: Vec<String> = (0..fan_out).map(segment_key).collect();
            assert_eq!(steps[0].0, first, "fan_out {fan_out}, {release:?}");
            let most = steps.iter().map(|(held, _)| held.len()).max();
            assert_eq!(most, Some(fan_out), "fan_out {fan_out}, {release:?}");
            assert_eq!(steps.len(), 16, "one plan GET each, and no scan GET");
            if matches!(release, Release::Oldest) {
                let open: Vec<usize> = steps.iter().map(|(held, _)| held.len()).collect();
                let want: Vec<usize> = (0..16).map(|s| fan_out.min(16 - s)).collect();
                assert_eq!(open, want, "a merged segment frees its place at once");
            }
        }
    }
}

/// An output and its cost in a form `==` compares bit for bit.
#[derive(Debug, PartialEq)]
struct Comparable {
    series: Vec<(ravel_types::LabelSet, Vec<(i64, u64)>)>,
    records_scanned: u64,
    segments_fetched: usize,
    segments_pruned: usize,
    fetched_segments: Vec<usize>,
    blocks_scanned: u64,
    blocks_total: u64,
    cost: ravel_query::PhaseAccountingSnapshot,
}

fn comparable(
    out: ravel_query::log_series::LogSeriesOutput,
    accounting: &PhaseAccounting,
) -> Comparable {
    Comparable {
        series: out
            .series
            .into_iter()
            .map(|s| {
                let samples = s
                    .samples
                    .iter()
                    .map(|p| (p.ts_ns, p.value.to_bits()))
                    .collect();
                (s.labels, samples)
            })
            .collect(),
        records_scanned: out.records_scanned,
        segments_fetched: out.segments_fetched,
        segments_pruned: out.segments_pruned,
        fetched_segments: out.fetched_segments,
        blocks_scanned: out.blocks_scanned,
        blocks_total: out.blocks_total,
        cost: accounting.snapshot(),
    }
}

/// `(instance, ts, body)` of one record of [`uneven_segments`].
type Row = (&'static str, i64, String);

/// Ten segments of unequal size: segment 3 has no matching stream, segment 6
/// is outside the window, streams `a` and `b` repeat across segments, and
/// segments 0, 4 and 9 hold `a` records at the same timestamps with different
/// bodies. Returns the refs and every record.
async fn uneven_segments(store: &MemoryStore) -> (Vec<SegmentRef>, Vec<Row>) {
    let shape: [(&[&'static str], i64, usize); 10] = [
        (&["a"], 100, 9),
        (&["a", "b"], 110, 2),
        (&["b"], 50, 14),
        (&["other"], 100, 5),
        (&["a", "erased"], 100, 7),
        (&["c"], 300, 1),
        (&["a"], 5_000, 6),
        (&["b", "c"], 120, 11),
        (&["erased"], 200, 4),
        (&["a", "b", "c"], 100, 4),
    ];
    let mut refs = Vec::new();
    let mut rows = Vec::new();
    for (i, (instances, start, count)) in shape.into_iter().enumerate() {
        let mut records = Vec::new();
        for &instance in instances {
            for n in 0..count {
                let ts = start + n as i64;
                let body = "x".repeat(1 + (i * 7 + n * 3) % 11);
                let job = if instance == "other" { "other" } else { "api" };
                records.push(record("pay", job, instance, ts, "INFO", &body));
                rows.push((instance, ts, body));
            }
        }
        refs.push(write_object(store, &segment_key(i), &records).await);
    }
    (refs, rows)
}

/// The answer, every count, and the requests and bytes of each phase are equal
/// at every fan-out and in both finishing orders, for whole-object and for
/// ranged reads, and the samples are the ones the records say.
#[tokio::test]
async fn output_and_cost_are_equal_at_every_fan_out() {
    let mem = Arc::new(MemoryStore::new());
    let (refs, rows) = uneven_segments(&mem).await;
    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_BYTES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
    ];
    let erasure = [ErasurePredicate::windowless(vec![(
        "service.instance.id".to_string(),
        "erased".to_string(),
    )])];

    let mut want: BTreeMap<String, Vec<(i64, u64)>> = BTreeMap::new();
    for (instance, ts, body) in &rows {
        if *ts <= 1_000 && ["a", "b", "c"].contains(instance) {
            let value = (body.len() as f64).to_bits();
            want.entry(instance.to_string())
                .or_default()
                .push((*ts, value));
        }
    }
    for samples in want.values_mut() {
        samples.sort_unstable();
    }

    for ranged in [false, true] {
        let mut baseline: Option<Comparable> = None;
        for fan_out in [1usize, 2, 8, 64] {
            for release in [Release::Oldest, Release::Newest] {
                let case = format!("fan_out {fan_out}, {release:?}, ranged {ranged}");
                let (mut fetcher, gate, _) = held_fetcher(&mem, FaultPlan::empty());
                if ranged {
                    fetcher = fetcher.with_block_range_threshold(0).with_suffix_len(300);
                }
                let req = LogSeriesRequest {
                    metric: LogMetric::Bytes,
                    erasure: &erasure,
                    fan_out,
                    ..lines_request(&matchers, full_window())
                };
                let accounting = PhaseAccounting::new();
                let (out, steps) = drive(
                    fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting),
                    &gate,
                    release,
                )
                .await;
                if fan_out > 1 && matches!(release, Release::Newest) {
                    let last_release = |i: usize| {
                        steps
                            .iter()
                            .rposition(|(_, key)| *key == segment_key(i))
                            .expect("segment was read")
                    };
                    assert!(
                        last_release(1) < last_release(0),
                        "{case}: segment 1 must finish before segment 0"
                    );
                }
                let got = comparable(out.expect("fetch_log_series"), &accounting);

                let series: BTreeMap<String, Vec<(i64, u64)>> = got
                    .series
                    .iter()
                    .map(|(labels, samples)| {
                        let instance = labels.get("instance").expect("instance label");
                        (instance.to_string(), samples.clone())
                    })
                    .collect();
                assert_eq!(series, want, "{case}");
                assert_eq!(got.series.len(), 3, "{case}");
                assert_eq!(got.records_scanned, 69, "{case}");
                assert_eq!(got.fetched_segments, [0, 1, 2, 4, 5, 7, 8, 9], "{case}");
                assert_eq!((got.segments_fetched, got.segments_pruned), (8, 2));
                assert!(got.blocks_total > 8, "several blocks per segment");
                match &baseline {
                    None => baseline = Some(got),
                    Some(baseline) => assert_eq!(&got, baseline, "{case}"),
                }
            }
        }
    }
}

/// Two segments fail and the later one fails first: the error names the
/// earlier one. At a fan-out of 1 the later one is not read at all.
#[tokio::test]
async fn the_error_is_the_earliest_failing_segments() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 8).await;
    let matchers = lines_matchers();
    for (fan_out, faults) in [(1usize, 1u64), (8, 2)] {
        let fault = |i: usize| {
            Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
                .with_key_contains(segment_key(i))
        };
        let plan = FaultPlan::empty().with_rule(fault(2)).with_rule(fault(5));
        let (fetcher, gate, store) = held_fetcher(&mem, plan);
        let req = LogSeriesRequest {
            fan_out,
            ..lines_request(&matchers, full_window())
        };
        let accounting = PhaseAccounting::new();
        let (out, steps) = drive(
            fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting),
            &gate,
            Release::Newest,
        )
        .await;
        match out.expect_err("segment 2 fails") {
            LogSeriesError::Fetch(LogFetchError::Store { key, .. }) => {
                assert_eq!(key, segment_key(2), "fan_out {fan_out}");
            }
            other => panic!("expected a store error, got {other:?}"),
        }
        assert_eq!(
            store.fault_count(Op::Get, FaultKind::Permanent),
            faults,
            "fan_out {fan_out}"
        );
        if fan_out == 8 {
            let released = |i: usize| {
                steps
                    .iter()
                    .position(|(_, key)| *key == segment_key(i))
                    .expect("segment was read")
            };
            assert!(released(5) < released(2), "segment 5 must fail first");
        }
    }
}

/// The same for two objects whose bytes do not decode.
#[tokio::test]
async fn the_error_is_the_earliest_corrupt_segments() {
    let mem = Arc::new(MemoryStore::new());
    let mut refs = equal_segments(&mem, 8).await;
    for i in [2usize, 5] {
        let garbage = bytes::Bytes::from(vec![0xA5u8; refs[i].object_size as usize]);
        refs[i].data_object_key = format!("logs/corrupt-{i}.rlog");
        mem.put(&refs[i].data_object_key, garbage, PutOptions::default())
            .await
            .expect("put garbage");
    }
    let matchers = lines_matchers();
    for fan_out in [1usize, 8] {
        let (fetcher, gate, _) = held_fetcher(&mem, FaultPlan::empty());
        let req = LogSeriesRequest {
            fan_out,
            ..lines_request(&matchers, full_window())
        };
        let accounting = PhaseAccounting::new();
        let mut fetch =
            std::pin::pin!(fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting));
        if fan_out == 8 {
            assert!(settle(&mut fetch).await.is_pending());
            let (id, _, _) = gate
                .held_details()
                .into_iter()
                .find(|(_, _, key)| key.contains("corrupt-5"))
                .expect("segment 5 is in flight");
            assert!(gate.release(id));
            assert!(
                settle(&mut fetch).await.is_pending(),
                "the corrupt segment 5 waits for the earlier ones"
            );
            assert!(!held_keys(&gate).iter().any(|k| k.contains("corrupt-5")));
        }
        let (out, _) = drive(fetch, &gate, Release::Newest).await;
        match out.expect_err("segment 2 is corrupt") {
            LogSeriesError::Fetch(LogFetchError::Corrupt { key, .. }) => {
                assert_eq!(key, "logs/corrupt-2.rlog", "fan_out {fan_out}");
            }
            other => panic!("expected Corrupt, got {other:?}"),
        }
    }
}

/// An undecodable `stream_attrs` blob is an error exactly when no earlier
/// segment holds a good one for the stream, whichever segment plans first.
#[tokio::test]
async fn an_undecodable_blob_is_judged_in_segment_order() {
    let mem = Arc::new(MemoryStore::new());
    let good = record("pay", "api", "i-1", 100, "INFO", "ok");
    let bad = with_undecodable_attrs(record("pay", "api", "i-1", 200, "INFO", "ok"));
    let good = write_object(&mem, "logs/good.rlog", &[good]).await;
    let bad = write_object_unchecked(&mem, "logs/bad.rlog", &[bad]).await;
    let matchers = lines_matchers();

    for fan_out in [1usize, 2] {
        for release in [Release::Oldest, Release::Newest] {
            for good_first in [true, false] {
                let refs = if good_first {
                    [good.clone(), bad.clone()]
                } else {
                    [bad.clone(), good.clone()]
                };
                let (fetcher, gate, _) = held_fetcher(&mem, FaultPlan::empty());
                let req = LogSeriesRequest {
                    fan_out,
                    ..lines_request(&matchers, full_window())
                };
                let accounting = PhaseAccounting::new();
                let (out, _) = drive(
                    fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting),
                    &gate,
                    release,
                )
                .await;
                let case = format!("fan_out {fan_out}, {release:?}, good first {good_first}");
                if good_first {
                    let out = out.expect("the earlier segment names the stream");
                    assert_eq!((out.records_scanned, out.series.len()), (2, 1), "{case}");
                } else {
                    let err = out.expect_err("no earlier segment names the stream");
                    assert!(matches!(err, LogSeriesError::Decode(_)), "{case}: {err:?}");
                }
            }
        }
    }
}

/// Every pair of `max_samples` and `max_series` around the totals gives, at
/// fan-outs 1 and 8 and in both finishing orders, what counting the records
/// one by one in segment order gives: success, or the limit the earliest
/// record trips.
#[tokio::test]
async fn count_limits_trip_at_the_same_record_at_every_fan_out() {
    // One letter per record, the record's severity. Each segment holds one
    // stream, so a series is an (instance, severity) pair and the scan returns
    // the records in timestamp order.
    let segments: [(&str, &str); 4] = [("x", "AAB"), ("y", "ACCCA"), ("x", "ABDD"), ("y", "EA")];
    let mem = Arc::new(MemoryStore::new());
    let mut refs = Vec::new();
    for (i, (instance, severities)) in segments.iter().enumerate() {
        let records: Vec<LogRecord> = severities
            .chars()
            .enumerate()
            .map(|(n, severity)| {
                let ts = (i * 10 + n) as i64;
                record("pay", "api", instance, ts, &severity.to_string(), "ok")
            })
            .collect();
        refs.push(write_object(&mem, &segment_key(i), &records).await);
    }
    let model = |max_samples: usize, max_series: usize| -> String {
        let mut series = BTreeSet::new();
        let mut samples = 0;
        for (instance, severities) in segments {
            for severity in severities.chars() {
                if series.insert((instance, severity)) && series.len() > max_series {
                    return format!("series {} {max_series}", series.len());
                }
                samples += 1;
                if samples > max_samples {
                    return format!("samples {samples} {max_samples}");
                }
            }
        }
        format!("ok {samples} {}", series.len())
    };
    assert_eq!(model(14, 6), "ok 14 6");
    assert_eq!(model(13, 6), "samples 14 13");
    assert_eq!(model(14, 5), "series 6 5");

    let matchers = lines_matchers();
    for max_samples in 0..=15 {
        for max_series in 0..=7 {
            for (fan_out, release) in [
                (1usize, Release::Oldest),
                (8, Release::Oldest),
                (8, Release::Newest),
            ] {
                let (fetcher, gate, _) = held_fetcher(&mem, FaultPlan::empty());
                let req = LogSeriesRequest {
                    max_samples,
                    max_series,
                    fan_out,
                    ..lines_request(&matchers, full_window())
                };
                let accounting = PhaseAccounting::new();
                let (out, _) = drive(
                    fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting),
                    &gate,
                    release,
                )
                .await;
                let got = match out {
                    Ok(out) => format!("ok {} {}", out.records_scanned, out.series.len()),
                    Err(LogSeriesError::SeriesExceeded { count, max }) => {
                        format!("series {count} {max}")
                    }
                    Err(LogSeriesError::SamplesExceeded { count, max }) => {
                        format!("samples {count} {max}")
                    }
                    Err(other) => panic!("unexpected error {other:?}"),
                };
                assert_eq!(
                    got,
                    model(max_samples, max_series),
                    "max_samples {max_samples}, max_series {max_series}, \
                     fan_out {fan_out}, {release:?}"
                );
            }
        }
    }
}

/// A limit tripped by a record before the one that fails the segment wins over
/// that failure: with `max_samples` 5, segment 1 trips it at its second match
/// and would fail on its fourth record, in its second block.
#[tokio::test]
async fn a_limit_tripped_before_a_failure_in_one_segment_wins() {
    let mem = Arc::new(MemoryStore::new());
    // The writer orders rows by stream id, and the corrupt record has to come
    // after the good ones.
    let mut streams: Vec<LogRecord> = (0..2)
        .map(|n| record("pay", "api", &format!("i-{n}"), 0, "INFO", "ok"))
        .collect();
    streams.sort_by_key(|r| r.stream_id);
    let at = |r: &LogRecord, ts: i64| LogRecord {
        ts_ns: ts,
        observed_ts_ns: ts,
        ..r.clone()
    };
    let (low, high) = (&streams[0], &streams[1]);
    let first: Vec<LogRecord> = (0..4).map(|n| at(high, n)).collect();
    let mut second: Vec<LogRecord> = (10..13).map(|n| at(low, n)).collect();
    second.push(with_undecodable_attrs(at(high, 20)));
    let refs = [
        write_object(&mem, &segment_key(0), &first).await,
        write_object_unchecked(&mem, &segment_key(1), &second).await,
    ];
    let fetcher = LogSegmentFetcher::new(mem as Arc<dyn ObjectStoreBackend>);
    let matchers = lines_matchers();
    // Any predicate makes the scan decode each record's blob.
    let erasure = [host_predicate("h-none")];
    for fan_out in [1usize, 8] {
        for (max_samples, trips) in [(5usize, true), (7, false)] {
            let req = LogSeriesRequest {
                max_samples,
                fan_out,
                erasure: &erasure,
                ..lines_request(&matchers, full_window())
            };
            let err = fetch_log_series(&fetcher, TENANT, &refs, &req, &PhaseAccounting::new())
                .await
                .expect_err("the eighth record is corrupt");
            if trips {
                assert!(
                    matches!(err, LogSeriesError::SamplesExceeded { count: 6, max: 5 }),
                    "fan_out {fan_out}: {err:?}"
                );
            } else {
                assert!(
                    matches!(err, LogSeriesError::Decode(_)),
                    "fan_out {fan_out}: {err:?}"
                );
            }
        }
    }
}

/// Runs one lines request over `refs` with every GET held. Returns the result
/// and the bytes and requests spent.
async fn run_limited(
    mem: &Arc<MemoryStore>,
    refs: &[SegmentRef],
    fan_out: usize,
    release: Release,
    max_bytes_scanned: ByteLimit,
    max_s3_requests: RequestLimit,
) -> (
    Result<ravel_query::log_series::LogSeriesOutput, LogSeriesError>,
    u64,
    u64,
) {
    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
    ];
    let (fetcher, gate, _) = held_fetcher(mem, FaultPlan::empty());
    let req = LogSeriesRequest {
        fan_out,
        max_bytes_scanned,
        max_s3_requests,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let (out, _) = drive(
        fetch_log_series(&fetcher, TENANT, refs, &req, &accounting),
        &gate,
        release,
    )
    .await;
    let spent = accounting.snapshot().pooled();
    (out, spent.total_s3_bytes(), spent.total_s3_requests())
}

/// A query whose total bytes or requests equal the limit passes and one over
/// it is refused, in both finishing orders. The last segments have no matching
/// stream: their stream directory reads count too.
#[tokio::test]
async fn accounting_limits_admit_the_exact_total_and_refuse_one_below() {
    let mem = Arc::new(MemoryStore::new());
    for others in [0usize, 2] {
        let mut refs = equal_segments(&mem, 10).await;
        for i in 10..10 + others {
            let other = record("pay", "other", "i-1", 100, "INFO", "ok");
            refs.push(write_object(&mem, &segment_key(i), &[other]).await);
        }
        let (_, bytes, requests) = run_limited(
            &mem,
            &refs,
            1,
            Release::Oldest,
            ByteLimit::Unlimited,
            RequestLimit::Unlimited,
        )
        .await;
        assert_eq!(
            requests,
            10 + others as u64,
            "one GET per segment, matching or not"
        );
        let sizes: Vec<u64> = refs.iter().map(|r| r.object_size).collect();
        assert_eq!(bytes, sizes.iter().sum::<u64>());

        for fan_out in [1usize, 8] {
            for release in [Release::Oldest, Release::Newest] {
                let case = format!("fan_out {fan_out}, {release:?}, others {others}");
                let run =
                    |bytes, requests| run_limited(&mem, &refs, fan_out, release, bytes, requests);
                let (out, ..) =
                    run(ByteLimit::Bounded(bytes), RequestLimit::Bounded(requests)).await;
                assert_eq!(out.expect(&case).records_scanned, 40);

                let (out, ..) = run(ByteLimit::Bounded(bytes - 1), RequestLimit::Unlimited).await;
                match out.expect_err(&case) {
                    LogSeriesError::BytesScannedExceeded { scanned, max } => {
                        assert_eq!((scanned, max), (bytes, bytes - 1), "{case}");
                    }
                    other => panic!("{case}: expected BytesScannedExceeded, got {other:?}"),
                }

                let (out, ..) =
                    run(ByteLimit::Unlimited, RequestLimit::Bounded(requests - 1)).await;
                match out.expect_err(&case) {
                    LogSeriesError::RequestsExceeded { requests: n, max } => {
                        assert_eq!((n, max), (requests, requests - 1), "{case}");
                    }
                    other => panic!("{case}: expected RequestsExceeded, got {other:?}"),
                }
            }
        }
    }
}

/// A limit the first segment already passes stops the query after that
/// segment: the spend past it is at most what the other segments in flight
/// had issued.
#[tokio::test]
async fn an_accounting_limit_overshoots_by_at_most_the_fan_out() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    for (fan_out, release, issued) in [
        (1usize, Release::Oldest, 1u64),
        (4, Release::Oldest, 4),
        (4, Release::Newest, 4),
    ] {
        let (out, _, spent) = run_limited(
            &mem,
            &refs,
            fan_out,
            release,
            ByteLimit::Unlimited,
            RequestLimit::Bounded(0),
        )
        .await;
        match out.expect_err("the first segment is over the limit") {
            LogSeriesError::RequestsExceeded { requests, max: 0 } => {
                assert_eq!(requests, issued, "fan_out {fan_out}, {release:?}");
            }
            other => panic!("expected RequestsExceeded, got {other:?}"),
        }
        assert_eq!(spent, issued, "nothing is issued after the refusal");
    }
}

/// With the deadline in the past no segment is read at any fan-out.
#[tokio::test]
async fn a_past_deadline_issues_no_get_at_any_fan_out() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let counting = Arc::new(CountingStore::new(mem));
    let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>);
    let matchers = lines_matchers();
    for fan_out in [1usize, 8, 64] {
        let req = LogSeriesRequest {
            fan_out,
            deadline: Some(Instant::now()),
            ..lines_request(&matchers, full_window())
        };
        let err = fetch_log_series(&fetcher, TENANT, &refs, &req, &PhaseAccounting::new())
            .await
            .expect_err("deadline already elapsed");
        assert!(matches!(err, LogSeriesError::DeadlineExceeded));
    }
    assert_eq!(counting.get_count(), 0);
}

/// How many GETs each segment got.
fn gets_by_key(steps: &Steps) -> BTreeMap<String, usize> {
    let mut gets = BTreeMap::new();
    for (_, key) in steps {
        *gets.entry(key.clone()).or_default() += 1;
    }
    gets
}

/// `n` segments, every one with `gets` GETs.
fn each_segment(n: usize, gets: usize) -> BTreeMap<String, usize> {
    (0..n).map(|i| (segment_key(i), gets)).collect()
}

fn assert_refused_memory(
    out: Result<ravel_query::log_series::LogSeriesOutput, LogSeriesError>,
    case: &str,
) {
    match out.expect_err(case) {
        LogSeriesError::Fetch(LogFetchError::FetchMemoryExhausted { .. }) => {}
        other => panic!("{case}: expected FetchMemoryExhausted, got {other:?}"),
    }
}

/// One finished run under a memory budget.
struct BudgetedRun {
    out: Result<ravel_query::log_series::LogSeriesOutput, LogSeriesError>,
    steps: Steps,
    /// The most bytes reserved while a GET was held.
    peak: u64,
    accounting: PhaseAccounting,
}

impl BudgetedRun {
    /// Every field of the output. The cost is left out: a second read adds to
    /// it.
    fn answer(self, case: &str) -> Comparable {
        let out = self.out.unwrap_or_else(|e| panic!("{case}: {e:?}"));
        comparable(out, &PhaseAccounting::new())
    }
}

/// Runs one bytes request over `refs` with every GET held. `ranged` reads each
/// object by its tail and its blocks instead of whole.
async fn run_budgeted(
    mem: &Arc<MemoryStore>,
    refs: &[SegmentRef],
    budget: &Arc<MemoryBudget>,
    fan_out: usize,
    release: Release,
    ranged: bool,
) -> BudgetedRun {
    let unlimited = (ByteLimit::Unlimited, RequestLimit::Unlimited);
    run_budgeted_within(mem, refs, budget, fan_out, release, ranged, unlimited).await
}

/// [`run_budgeted`] under a byte and a request limit.
async fn run_budgeted_within(
    mem: &Arc<MemoryStore>,
    refs: &[SegmentRef],
    budget: &Arc<MemoryBudget>,
    fan_out: usize,
    release: Release,
    ranged: bool,
    (max_bytes_scanned, max_s3_requests): (ByteLimit, RequestLimit),
) -> BudgetedRun {
    let matchers = [LabelMatcher::equal(METRIC_NAME_LABEL, LOG_BYTES_METRIC)];
    let (mut fetcher, gate, _) = held_fetcher(mem, FaultPlan::empty());
    if ranged {
        fetcher = fetcher.with_block_range_threshold(0).with_suffix_len(300);
    }
    let fetcher = fetcher.with_memory_budget(Arc::clone(budget));
    let req = LogSeriesRequest {
        metric: LogMetric::Bytes,
        fan_out,
        max_bytes_scanned,
        max_s3_requests,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let mut peak = 0;
    let (out, steps) = drive_watching(
        fetch_log_series(&fetcher, TENANT, refs, &req, &accounting),
        &gate,
        release,
        200,
        || peak = peak.max(budget.reserved()),
    )
    .await;
    BudgetedRun {
        out,
        steps,
        peak,
        accounting,
    }
}

const RELEASES: [Release; 3] = [Release::Oldest, Release::Newest, Release::Level];

fn largest_object(refs: &[SegmentRef]) -> u64 {
    refs.iter().map(|r| r.object_size).max().expect("nonempty")
}

/// With room for one object every fan-out answers what a fan-out of 1 does. A
/// segment refused before its first GET costs no extra GET.
#[tokio::test]
async fn a_memory_budget_for_one_object_answers_at_every_fan_out() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let limit = largest_object(&refs);
    let mut want: Option<Comparable> = None;
    for fan_out in [1usize, 2, 8, 64] {
        for release in RELEASES {
            let case = format!("fan_out {fan_out}, {release:?}");
            let budget = Arc::new(MemoryBudget::new(limit));
            let run = run_budgeted(&mem, &refs, &budget, fan_out, release, false).await;
            assert_eq!(budget.reserved(), 0, "{case}");
            assert_eq!(budget.accounted_refusals() > 0, fan_out > 1, "{case}");
            assert_eq!(run.steps.len(), 16, "{case}");
            assert_eq!(gets_by_key(&run.steps), each_segment(16, 1), "{case}");
            let got = run.answer(&case);
            assert_eq!(got.records_scanned, 64, "{case}");
            assert_eq!(got.fetched_segments, (0..16).collect::<Vec<_>>(), "{case}");
            match &want {
                None => want = Some(got),
                Some(want) => assert_eq!(&got, want, "{case}"),
            }
        }
    }
}

/// With room for three of the eight objects a fan-out of 8 wants, three are
/// read at once, the budget is not passed, and the answer is the one of a
/// fan-out of 1. No segment is read twice: the refused ones had no GET.
#[tokio::test]
async fn a_memory_budget_for_three_objects_answers_at_a_fan_out_of_eight() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let limit = 3 * largest_object(&refs);
    let budget = Arc::new(MemoryBudget::new(limit));
    let want = run_budgeted(&mem, &refs, &budget, 1, Release::Oldest, false)
        .await
        .answer("fan_out 1");
    let first_three: u64 = refs[..3].iter().map(|r| r.object_size).sum();
    for release in RELEASES {
        let case = format!("{release:?}");
        let budget = Arc::new(MemoryBudget::new(limit));
        let run = run_budgeted(&mem, &refs, &budget, 8, release, false).await;
        assert!(budget.accounted_refusals() > 0, "{case}");
        assert!(
            (first_three..=limit).contains(&run.peak),
            "{case}: peak {} of {limit}",
            run.peak
        );
        assert_eq!(budget.reserved(), 0, "{case}");
        assert_eq!(run.steps[0].0.len(), 3, "{case}: three objects fit");
        assert_eq!(gets_by_key(&run.steps), each_segment(16, 1), "{case}");
        assert_eq!(run.answer(&case), want, "{case}");
    }
}

/// `n` objects whose blocks are far larger than their tail, so that a ranged
/// scan needs more memory than the ranged plan before it.
async fn wide_segments(store: &MemoryStore, n: usize) -> Vec<SegmentRef> {
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut refs = Vec::new();
    for i in 0..n {
        let records: Vec<LogRecord> = (0..4)
            .map(|r| {
                let body: String = (0..250)
                    .map(|_| {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        format!("{seed:016x}")
                    })
                    .collect();
                let ts = (i * 10 + r) as i64;
                record("pay", "api", &format!("i-{i:02}"), ts, "INFO", &body)
            })
            .collect();
        refs.push(write_object(store, &segment_key(i), &records).await);
    }
    refs
}

/// A budget too small for one object refuses at every fan-out and leaves
/// nothing reserved. Where the plan fits and the scan does not, the second
/// read repeats the GETs the first segment had before its refusal once and no
/// more.
#[tokio::test]
async fn a_memory_budget_below_one_object_is_refused_at_every_fan_out() {
    let mem = Arc::new(MemoryStore::new());
    let refs = wide_segments(&mem, 16).await;
    // The ranged case is first: a read repeated without end runs into the GET
    // bound there, and would not return in the other one.
    let unlimited = Arc::new(MemoryBudget::unlimited());
    let alone = run_budgeted(&mem, &refs[..1], &unlimited, 1, Release::Oldest, true).await;
    let ranged_limit = alone.peak - 1;
    let budget = Arc::new(MemoryBudget::new(ranged_limit));
    let refused = run_budgeted(&mem, &refs[..1], &budget, 1, Release::Oldest, true).await;
    let gets_before_refusal = refused.steps.len();
    assert!(0 < gets_before_refusal && gets_before_refusal < alone.steps.len());

    for fan_out in [1usize, 2, 8, 64] {
        for release in RELEASES {
            let case = format!("ranged, fan_out {fan_out}, {release:?}");
            let budget = Arc::new(MemoryBudget::new(ranged_limit));
            let run = run_budgeted(&mem, &refs, &budget, fan_out, release, true).await;
            assert_eq!(budget.reserved(), 0, "{case}");
            let reads = if fan_out == 1 { 1 } else { 2 };
            let first = gets_by_key(&run.steps)[&segment_key(0)];
            assert_eq!(first, reads * gets_before_refusal, "{case}");
            assert_refused_memory(run.out, &case);
        }
    }

    let smallest = refs.iter().map(|r| r.object_size).min().expect("nonempty");
    for fan_out in [1usize, 2, 8, 64] {
        let case = format!("whole, fan_out {fan_out}");
        let budget = Arc::new(MemoryBudget::new(smallest - 1));
        let run = run_budgeted(&mem, &refs, &budget, fan_out, Release::Oldest, false).await;
        assert_eq!(budget.reserved(), 0, "{case}");
        assert_eq!(run.steps.len(), 0, "{case}: no GET without its bytes");
        let first_reads = fan_out.min(16) as u64;
        let second_reads = u64::from(fan_out > 1);
        assert_eq!(
            budget.accounted_refusals(),
            first_reads + second_reads,
            "{case}"
        );
        assert_refused_memory(run.out, &case);
    }
}

/// Another holder leaves room for one object and not for two: every fan-out
/// answers, and the other holder's bytes stay reserved.
#[tokio::test]
async fn a_memory_budget_shared_with_another_holder_answers() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let largest = largest_object(&refs);
    let budget = Arc::new(MemoryBudget::new(4 * largest));
    let other = budget.reserve(3 * largest).expect("reserve");
    let want = run_budgeted(&mem, &refs, &budget, 1, Release::Oldest, false)
        .await
        .answer("fan_out 1");
    assert_eq!(budget.accounted_refusals(), 0, "one object fits");
    for fan_out in [2usize, 8, 64] {
        for release in RELEASES {
            let case = format!("fan_out {fan_out}, {release:?}");
            let before = budget.accounted_refusals();
            let run = run_budgeted(&mem, &refs, &budget, fan_out, release, false).await;
            assert!(budget.accounted_refusals() > before, "{case}");
            assert_eq!(run.answer(&case), want, "{case}");
            assert_eq!(budget.reserved(), other.size(), "{case}");
        }
    }
}

/// From the second read of the first refused segment on, one segment is in
/// flight, although the whole budget is free again by then: it is the fetch and
/// not the budget that holds the others back.
#[tokio::test]
async fn one_segment_is_in_flight_after_a_memory_refusal() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 32).await;
    let largest = largest_object(&refs);
    let matchers = lines_matchers();
    for room in [1usize, 3] {
        for release in RELEASES {
            let case = format!("room {room}, {release:?}");
            let budget = Arc::new(MemoryBudget::new(64 * largest));
            let other = budget
                .reserve((64 - room as u64) * largest)
                .expect("reserve");
            let (fetcher, gate, _) = held_fetcher(&mem, FaultPlan::empty());
            let fetcher = fetcher.with_memory_budget(Arc::clone(&budget));
            let req = LogSeriesRequest {
                fan_out: 8,
                ..lines_request(&matchers, full_window())
            };
            let accounting = PhaseAccounting::new();
            let mut fetch =
                std::pin::pin!(fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting));
            assert!(settle(&mut fetch.as_mut()).await.is_pending());
            assert_eq!(budget.accounted_refusals(), 8 - room as u64, "{case}");
            drop(other);

            let (out, steps) = drive(fetch, &gate, release).await;
            assert_eq!(out.expect("fetch_log_series").records_scanned, 128);
            let second_read = steps
                .iter()
                .position(|(held, _)| held.contains(&segment_key(room)))
                .expect("the first refused segment is read again");
            assert_eq!(steps[0].0.len(), room, "{case}");
            let open: Vec<usize> = steps[second_read..]
                .iter()
                .map(|(held, _)| held.len())
                .collect();
            // Before it: the `room` segments that fit and the one each of them
            // started when it was merged.
            assert_eq!(open.len(), 32 - 2 * room, "{case}: one GET each");
            assert!(open.iter().all(|n| *n == 1), "{case}: {open:?}");
            assert_eq!(gets_by_key(&steps), each_segment(32, 1), "{case}");
            assert_eq!(budget.accounted_refusals(), 8 - room as u64, "{case}");
        }
    }
}

const FAN_OUTS: [usize; 4] = [1, 2, 8, 64];

/// One segment per entry, of one stream, and one record per letter, which is
/// the record's severity. All letters of a segment are its matches, in order.
async fn lettered_segments(store: &MemoryStore, segments: &[&str]) -> Vec<SegmentRef> {
    let mut refs = Vec::new();
    for (i, severities) in segments.iter().enumerate() {
        let records: Vec<LogRecord> = severities
            .chars()
            .enumerate()
            .map(|(n, severity)| {
                let ts = (i * 100 + n) as i64;
                record("pay", "api", "x", ts, &severity.to_string(), "ok")
            })
            .collect();
        refs.push(write_object(store, &segment_key(i), &records).await);
    }
    refs
}

/// Runs one lines request with every GET held, under `max_samples`,
/// `max_series` and a request limit.
async fn run_counted(
    mem: &Arc<MemoryStore>,
    refs: &[SegmentRef],
    budget: &Arc<MemoryBudget>,
    fan_out: usize,
    release: Release,
    (max_samples, max_series, max_s3_requests): (usize, usize, RequestLimit),
) -> BudgetedRun {
    let matchers = lines_matchers();
    let (fetcher, gate, _) = held_fetcher(mem, FaultPlan::empty());
    let fetcher = fetcher.with_memory_budget(Arc::clone(budget));
    let req = LogSeriesRequest {
        fan_out,
        max_samples,
        max_series,
        max_s3_requests,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let mut peak = 0;
    let (out, steps) = drive_watching(
        fetch_log_series(&fetcher, TENANT, refs, &req, &accounting),
        &gate,
        release,
        200,
        || peak = peak.max(budget.reserved()),
    )
    .await;
    BudgetedRun {
        out,
        steps,
        peak,
        accounting,
    }
}

/// Sixteen segments of 4 matches pass a limit of 13 at the second match of
/// segment 3. Every fan-out reports that count, and segment 0, which is next to
/// merge from the start, is read once.
#[tokio::test]
async fn the_sample_limit_reports_the_same_count_at_every_fan_out() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let unlimited = Arc::new(MemoryBudget::unlimited());
    for fan_out in FAN_OUTS {
        for release in RELEASES {
            let case = format!("fan_out {fan_out}, {release:?}");
            let limits = (13, 1_000, RequestLimit::Unlimited);
            let run = run_counted(&mem, &refs, &unlimited, fan_out, release, limits).await;
            assert_eq!(gets_by_key(&run.steps)[&segment_key(0)], 1, "{case}");
            let err = run.out.expect_err(&case);
            assert!(
                matches!(err, LogSeriesError::SamplesExceeded { count: 14, max: 13 }),
                "{case}: {err:?}"
            );
        }
    }
}

/// Segments 0 to 2 hold exactly `max_samples` matches, segment 3 is corrupt and
/// the later ones pass the limit together: the error is the corrupt segment's,
/// also when the ones before it were stopped and read again.
#[tokio::test]
async fn a_corrupt_segment_wins_over_later_ones_that_pass_the_sample_limit() {
    let mem = Arc::new(MemoryStore::new());
    let refs =
        lettered_segments(&mem, &["AA", "AAAA", "AAAA", "A", "AAAAAAAAA", "AAAAAAAAA"]).await;
    let garbage = bytes::Bytes::from(vec![0xA5u8; refs[3].object_size as usize]);
    mem.put(&segment_key(3), garbage, PutOptions::default())
        .await
        .expect("put garbage");
    let unlimited = Arc::new(MemoryBudget::unlimited());
    for fan_out in FAN_OUTS {
        for release in RELEASES {
            let case = format!("fan_out {fan_out}, {release:?}");
            let limits = (10, 1_000, RequestLimit::Unlimited);
            let run = run_counted(&mem, &refs, &unlimited, fan_out, release, limits).await;
            if fan_out >= 8 && matches!(release, Release::Newest) {
                let gets = gets_by_key(&run.steps);
                assert_eq!(gets[&segment_key(1)], 2, "{case}: stopped, read again");
                assert_eq!(gets[&segment_key(2)], 2, "{case}: stopped, read again");
            }
            match run.out.expect_err(&case) {
                LogSeriesError::Fetch(LogFetchError::Corrupt { key, .. }) => {
                    assert_eq!(key, segment_key(3), "{case}");
                }
                other => panic!("{case}: expected Corrupt, got {other:?}"),
            }
        }
    }
}

/// Segment 2 opens the third series at the ninth match, and the later segments
/// pass `max_samples` together: the series limit is the one reported.
#[tokio::test]
async fn an_early_series_limit_wins_over_later_segments_that_pass_the_sample_limit() {
    let mem = Arc::new(MemoryStore::new());
    let refs = lettered_segments(
        &mem,
        &["AA", "AAAA", "ABCA", "AAAAAAAAA", "AAAAAAAAA", "AAAAAAAAA"],
    )
    .await;
    let unlimited = Arc::new(MemoryBudget::unlimited());
    for fan_out in FAN_OUTS {
        for release in RELEASES {
            let case = format!("fan_out {fan_out}, {release:?}");
            let limits = (10, 2, RequestLimit::Unlimited);
            let run = run_counted(&mem, &refs, &unlimited, fan_out, release, limits).await;
            let err = run.out.expect_err(&case);
            assert!(
                matches!(err, LogSeriesError::SeriesExceeded { count: 3, max: 2 }),
                "{case}: {err:?}"
            );
        }
    }
}

/// A query of exactly `max_samples` matches answers, and no segment is stopped:
/// each one costs the GETs of a fan-out of 1.
#[tokio::test]
async fn exactly_max_samples_answers_without_a_second_read() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let unlimited = Arc::new(MemoryBudget::unlimited());
    let mut want: Option<Comparable> = None;
    for fan_out in FAN_OUTS {
        for release in RELEASES {
            let case = format!("fan_out {fan_out}, {release:?}");
            let limits = (64, 1_000, RequestLimit::Unlimited);
            let run = run_counted(&mem, &refs, &unlimited, fan_out, release, limits).await;
            assert_eq!(gets_by_key(&run.steps), each_segment(16, 1), "{case}");
            let got = run.answer(&case);
            assert_eq!(got.records_scanned, 64, "{case}");
            match &want {
                None => want = Some(got),
                Some(want) => assert_eq!(&got, want, "{case}"),
            }
        }
    }
}

/// Segment 1 is refused by the memory budget and segment 2 is stopped by the
/// matches of segment 3. Both are read again and merged, and segment 3 trips
/// the limit as at a fan-out of 1. The second read of segment 2 is in the
/// requests and the opens, and can make `max_s3_requests` the limit reported.
#[tokio::test]
async fn a_memory_refusal_and_a_stopped_segment_end_as_at_a_fan_out_of_one() {
    let mem = Arc::new(MemoryStore::new());
    let mut refs = lettered_segments(&mem, &["AA", "A", "AAA", "AAAAAAAAA"]).await;
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let body: String = (0..1_000)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            format!("{seed:016x}")
        })
        .collect();
    let big: Vec<LogRecord> = (100..103)
        .map(|ts| record("pay", "api", "x", ts, "A", &body))
        .collect();
    refs[1] = write_object(&mem, &segment_key(1), &big).await;
    let others: u64 = [0usize, 2, 3].iter().map(|&i| refs[i].object_size).sum();
    let limit = refs[1].object_size;
    assert!(others <= limit, "the others fit together, not beside it");

    for (fan_out, requests, opened) in [(1usize, 4u64, 4u64), (4, 5, 5), (64, 5, 5)] {
        let case = format!("fan_out {fan_out}");
        let run = async |max_s3_requests| {
            let budget = Arc::new(MemoryBudget::new(limit));
            let limits = (10, 1_000, max_s3_requests);
            let run = run_counted(&mem, &refs, &budget, fan_out, Release::Newest, limits).await;
            assert_eq!(budget.reserved(), 0, "{case}");
            assert_eq!(
                budget.accounted_refusals(),
                u64::from(fan_out > 1),
                "{case}"
            );
            run
        };
        let out = run(RequestLimit::Unlimited).await;
        let mut gets = each_segment(4, 1);
        if fan_out > 1 {
            gets.insert(segment_key(2), 2);
        }
        assert_eq!(gets_by_key(&out.steps), gets, "{case}");
        let spent = out.accounting.snapshot().pooled();
        assert_eq!(spent.total_s3_requests(), requests, "{case}");
        assert_eq!(spent.segments_opened, opened, "{case}");
        let err = out.out.expect_err(&case);
        assert!(
            matches!(err, LogSeriesError::SamplesExceeded { count: 11, max: 10 }),
            "{case}: {err:?}"
        );

        let err = run(RequestLimit::Bounded(4)).await.out.expect_err(&case);
        if fan_out == 1 {
            assert!(
                matches!(err, LogSeriesError::SamplesExceeded { count: 11, max: 10 }),
                "{case}: {err:?}"
            );
        } else {
            assert!(
                matches!(
                    err,
                    LogSeriesError::RequestsExceeded {
                        requests: 5,
                        max: 4
                    }
                ),
                "{case}: {err:?}"
            );
        }
    }
}

/// With the segments in step, all but the last of the first `fan_out` are
/// refused at their last GET. Each of those repeats the GETs it had before the
/// refusal, and every other segment costs the GETs of a fan-out of 1. The
/// accounting, both limits on it and the open count include the second reads.
#[tokio::test]
async fn a_memory_refusal_repeats_only_the_refused_segments() {
    let mem = Arc::new(MemoryStore::new());
    let refs = wide_segments(&mem, 8).await;
    let unlimited = Arc::new(MemoryBudget::unlimited());
    let base = run_budgeted(&mem, &refs, &unlimited, 1, Release::Oldest, true).await;
    let limit = base.peak;
    let base_gets = gets_by_key(&base.steps);
    assert_eq!(base.accounting.snapshot().pooled().segments_opened, 8);
    let want = base.answer("fan_out 1");

    for fan_out in [2usize, 4, 8] {
        let case = format!("fan_out {fan_out}");
        let run_within = async |bytes, requests| {
            let budget = Arc::new(MemoryBudget::new(limit));
            let within = (bytes, requests);
            let run =
                run_budgeted_within(&mem, &refs, &budget, fan_out, Release::Level, true, within)
                    .await;
            (run, budget.accounted_refusals())
        };
        let (run, refusals) = run_within(ByteLimit::Unlimited, RequestLimit::Unlimited).await;
        assert_eq!(refusals, fan_out as u64 - 1, "{case}");
        let mut want_gets = base_gets.clone();
        for i in 0..fan_out - 1 {
            *want_gets.get_mut(&segment_key(i)).expect("segment") += base_gets[&segment_key(i)] - 1;
        }
        assert_eq!(gets_by_key(&run.steps), want_gets, "{case}");
        let spent = run.accounting.snapshot().pooled();
        let (bytes, requests) = (spent.total_s3_bytes(), spent.total_s3_requests());
        assert_eq!(requests, run.steps.len() as u64, "{case}");
        assert_eq!(spent.segments_opened, 8 + refusals, "{case}");
        assert_eq!(run.answer(&case), want, "{case}");

        let (run, _) = run_within(ByteLimit::Bounded(bytes), RequestLimit::Bounded(requests)).await;
        assert_eq!(run.answer(&case), want, "{case}");
        let (run, _) = run_within(ByteLimit::Bounded(bytes - 1), RequestLimit::Unlimited).await;
        let err = run.out.expect_err(&case);
        assert!(
            matches!(err, LogSeriesError::BytesScannedExceeded { scanned, .. } if scanned == bytes),
            "{case}: {err:?}"
        );
        let (run, _) = run_within(ByteLimit::Unlimited, RequestLimit::Bounded(requests - 1)).await;
        let err = run.out.expect_err(&case);
        assert!(
            matches!(err, LogSeriesError::RequestsExceeded { requests: n, .. } if n == requests),
            "{case}: {err:?}"
        );
    }
}

/// A segment with an undecodable blob waits for the earlier ones to merge.
/// When one of those was refused, the read of the refused one must not wait
/// for it, and its blob is still judged in segment order. The refused one fits
/// only because the waiting ones dropped their objects, so those are read again
/// for their scan; one that is next to merge has nothing to wait for and is not.
#[tokio::test]
async fn a_refused_segment_does_not_wait_for_one_that_waits_for_its_merge() {
    let mem = Arc::new(MemoryStore::new());
    let good = |i: usize, instance: &str, n: usize| -> Vec<LogRecord> {
        (0..n)
            .map(|r| {
                let body = "x".repeat(1 + r % 7);
                record("pay", "api", instance, (i * 100 + r) as i64, "INFO", &body)
            })
            .collect()
    };
    for named in [true, false] {
        // Segment 1 is the one that does not fit, and the only earlier one
        // that can hold the stream of the undecodable blobs in 2 and 4.
        let holder = if named { "late" } else { "big" };
        let mut refs = vec![
            write_object(&mem, &segment_key(0), &good(0, "a", 2)).await,
            write_object(&mem, &segment_key(1), &good(1, holder, 45)).await,
        ];
        for i in 2..6 {
            let instance = if i % 2 == 0 { "late" } else { "b" };
            let mut records = good(i, instance, 2);
            if i % 2 == 0 {
                records = records.into_iter().map(with_undecodable_attrs).collect();
            }
            refs.push(write_object_unchecked(&mem, &segment_key(i), &records).await);
        }
        let limit: u64 = [0usize, 2, 3, 4, 5]
            .iter()
            .map(|&i| refs[i].object_size)
            .sum();
        assert!(refs[1].object_size <= limit);
        assert!(refs[1].object_size > limit - refs[0].object_size);

        let mut want = None;
        for fan_out in [1usize, 3, 6] {
            for release in RELEASES {
                let case = format!("named {named}, fan_out {fan_out}, {release:?}");
                let budget = Arc::new(MemoryBudget::new(limit));
                let run = run_budgeted(&mem, &refs, &budget, fan_out, release, false).await;
                assert_eq!(budget.accounted_refusals() > 0, fan_out > 1, "{case}");
                assert_eq!(budget.reserved(), 0, "{case}");
                if !named {
                    let err = run.out.expect_err(&case);
                    assert!(matches!(err, LogSeriesError::Decode(_)), "{case}: {err:?}");
                    continue;
                }
                let mut gets = each_segment(6, 1);
                for waited in [2usize, 4].into_iter().filter(|i| *i < fan_out) {
                    gets.insert(segment_key(waited), 2);
                }
                assert_eq!(gets_by_key(&run.steps), gets, "{case}");
                let got = run.answer(&case);
                assert_eq!((got.records_scanned, got.series.len()), (55, 3), "{case}");
                match &want {
                    None => want = Some(got),
                    Some(want) => assert_eq!(&got, want, "{case}"),
                }
            }
        }
    }
}

/// The service rounds of the log lane follow the fan-out its segments are read
/// at, not `fetch_concurrency`.
#[tokio::test]
async fn log_service_batches_follow_the_promql_fan_out() {
    let store = Arc::new(MemoryStore::new());
    let base = 1_700_000_000_000_000_000i64;
    for seq in 0..6u64 {
        let ts = base + seq as i64;
        let mut w = RlogWriter::new(
            small_blocks(),
            ObjectIdentity {
                writer_seq: seq,
                ..identity()
            },
        );
        w.push(record("pay", "api", "i-1", ts, "INFO", "ok"))
            .expect("push");
        let object = bytes::Bytes::from(w.finish().expect("finish"));
        let commit = ravel_commit::record::build(ravel_commit::record::NewCommitRecord {
            tenant_hash: TENANT,
            signal: Signal::Logs,
            shard: 0,
            writer_id: Uuid::from_bytes([2u8; 16]),
            writer_epoch: 1,
            writer_seq: seq,
            object_size: object.len() as u64,
            content_hash: *blake3::hash(&object).as_bytes(),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: ts,
            max_event_ts_ns: ts,
            min_ingest_ts_ns: ts,
            max_ingest_ts_ns: ts,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: ts,
            ingest_hour_bucket: u32::try_from(ts / 3_600_000_000_000).expect("fits u32"),
        })
        .expect("commit record");
        let key = ravel_commit::keys::reconstruct_data_key(&commit).expect("data key");
        ravel_commit::publish::put_data_object(store.as_ref(), &key, object)
            .await
            .expect("put");
        ravel_commit::publish::publish(store.as_ref(), &commit, &Default::default())
            .await
            .expect("publish");
    }

    for (fan_out, rounds) in [(2usize, 3u32), (4, 2), (6, 1)] {
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let catalog = Catalog::new(Arc::clone(&backend), CatalogConfig::default());
        let config = EngineConfig {
            fetch_concurrency: 3,
            promql_fetch_fanout: Some(fan_out),
            ..EngineConfig::default()
        };
        let engine = QueryEngine::new(Arc::new(catalog.expect("catalog")), backend, config);
        let (_, stats) = engine
            .instant_with_stats(
                TENANT,
                "count_over_time(ravel_log_lines[5m])",
                base / 1_000_000 + 1_000,
                &[],
                base + 3_600_000_000_000,
                Duration::from_secs(60),
            )
            .await
            .expect("query");
        assert_eq!(stats.segments_fetched, 6, "fan-out {fan_out}");
        assert_eq!(stats.io_shape.service_batches, rounds, "fan-out {fan_out}");
    }
}

/// An error and a dropped call both give back every byte the segments in
/// flight had reserved.
#[tokio::test]
async fn an_error_and_a_drop_release_the_reserved_bytes() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let largest = largest_object(&refs);
    let matchers = lines_matchers();
    let req = LogSeriesRequest {
        fan_out: 8,
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();

    let budget = Arc::new(MemoryBudget::new(8 * largest));
    let (fetcher, gate, _) = held_fetcher(
        &mem,
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
                .with_key_contains(segment_key(0)),
        ),
    );
    let fetcher = fetcher.with_memory_budget(Arc::clone(&budget));
    let in_flight: u64 = refs[..8].iter().map(|r| r.object_size).sum();
    for fails in [false, true] {
        let mut fetch = Box::pin(fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting));
        assert!(settle(&mut fetch.as_mut()).await.is_pending());
        assert_eq!(budget.reserved(), in_flight);
        if fails {
            // The newest hold of segment 0: the dropped call left its own.
            let (id, _, _) = gate
                .held_details()
                .into_iter()
                .rfind(|(_, _, key)| *key == segment_key(0))
                .expect("segment 0 is in flight");
            assert!(gate.release(id));
            assert!(matches!(
                settle(&mut fetch.as_mut()).await,
                Poll::Ready(Err(LogSeriesError::Fetch(LogFetchError::Store { .. })))
            ));
            // The finished future still exists: the segments in flight must
            // be gone with the return, not with the drop.
            assert_eq!(budget.reserved(), 0, "an error drops what was in flight");
        } else {
            drop(fetch);
            assert_eq!(budget.reserved(), 0, "a drop drops what was in flight");
        }
    }
}

// ---------------------------------------------------------------------------
// One read per object at or below `plan_whole_object_bound`: the scan uses the
// bytes of the plan read.
// ---------------------------------------------------------------------------

fn sizes(refs: &[SegmentRef]) -> u64 {
    refs.iter().map(|r| r.object_size).sum()
}

/// With no cache each matching object costs one GET and its stored bytes once,
/// under `plan`. `scan` reports no request and no wire byte, and the same bytes
/// as reused.
#[tokio::test]
async fn a_small_object_is_read_once_and_under_plan() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let stored = sizes(&refs);
    let matchers = lines_matchers();
    for fan_out in [1usize, 8] {
        let counting = Arc::new(CountingStore::new(Arc::clone(&mem)));
        let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>);
        assert!(largest_object(&refs) <= fetcher.plan_whole_object_bound());
        let req = LogSeriesRequest {
            fan_out,
            ..lines_request(&matchers, full_window())
        };
        let accounting = PhaseAccounting::new();
        let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
            .await
            .expect("fetch_log_series");
        assert_eq!((out.records_scanned, out.segments_fetched), (64, 16));
        assert_eq!(
            counting.requests(),
            [GetRange::Full; 16],
            "fan_out {fan_out}"
        );

        let snap = accounting.snapshot();
        let (plan, scan) = (snap.phase(QueryPhase::Plan), snap.phase(QueryPhase::Scan));
        assert_eq!(plan.total_s3_requests(), 16, "fan_out {fan_out}");
        assert_eq!(plan.total_s3_bytes(), stored, "fan_out {fan_out}");
        assert_eq!(scan.total_s3_requests(), 0, "fan_out {fan_out}");
        assert_eq!(scan.total_s3_bytes(), 0, "fan_out {fan_out}");
        assert_eq!((plan.bytes_reused, scan.bytes_reused), (0, stored));
        let pooled = snap.pooled();
        assert_eq!(pooled.total_s3_requests(), 16, "fan_out {fan_out}");
        assert_eq!(pooled.total_s3_bytes(), stored, "fan_out {fan_out}");
    }
}

/// An object with no matching stream costs its one GET and is not opened for a
/// scan, although its bytes are in hand.
#[tokio::test]
async fn a_small_object_without_a_matching_stream_is_read_once_and_not_scanned() {
    let mem = Arc::new(MemoryStore::new());
    let mut refs = equal_segments(&mem, 16).await;
    let other: Vec<LogRecord> = (0..4)
        .map(|r| record("pay", "other", "i-1", 70 + r, "INFO", "ok"))
        .collect();
    refs[7] = write_object(&mem, &segment_key(7), &other).await;
    let matching = sizes(&refs) - refs[7].object_size;
    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_LINES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
    ];
    for fan_out in [1usize, 8] {
        let counting = Arc::new(CountingStore::new(Arc::clone(&mem)));
        let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>);
        let req = LogSeriesRequest {
            fan_out,
            ..lines_request(&matchers, full_window())
        };
        let accounting = PhaseAccounting::new();
        let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
            .await
            .expect("fetch_log_series");
        assert_eq!(counting.get_count(), 16, "fan_out {fan_out}");
        assert_eq!((out.segments_fetched, out.segments_pruned), (15, 1));
        assert!(!out.fetched_segments.contains(&7), "fan_out {fan_out}");
        assert_eq!(out.records_scanned, 60, "fan_out {fan_out}");
        // 4 records in blocks of 3: two blocks per scanned object.
        assert_eq!((out.blocks_scanned, out.blocks_total), (30, 30));
        let scan = *accounting.snapshot().phase(QueryPhase::Scan);
        assert_eq!(scan.bytes_reused, matching, "fan_out {fan_out}");
        assert_eq!(scan.total_s3_requests(), 0, "fan_out {fan_out}");
    }
}

/// An object one byte above the bound keeps its ranged reads: the requests,
/// their bytes and the phase of each. At the bound it is one whole read.
#[tokio::test]
async fn an_object_above_the_bound_keeps_its_ranged_reads() {
    let mem = Arc::new(MemoryStore::new());
    let refs = wide_segments(&mem, 1).await;
    let size = refs[0].object_size;
    let matchers = lines_matchers();
    let run = async |bound: u64| {
        let counting = Arc::new(CountingStore::new(Arc::clone(&mem)));
        let fetcher = LogSegmentFetcher::new(counting.clone() as Arc<dyn ObjectStoreBackend>)
            .with_block_range_threshold(bound)
            .with_suffix_len(300);
        assert_eq!(fetcher.plan_whole_object_bound(), bound);
        let req = lines_request(&matchers, full_window());
        let accounting = PhaseAccounting::new();
        let out = fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting)
            .await
            .expect("fetch_log_series");
        assert_eq!(out.records_scanned, 4);
        let snap = accounting.snapshot();
        let of = |phase| {
            let phase = snap.phase(phase);
            (
                phase.total_s3_requests(),
                phase.total_s3_bytes(),
                phase.bytes_reused,
            )
        };
        (
            counting.requests(),
            of(QueryPhase::Plan),
            of(QueryPhase::Scan),
        )
    };

    let (requests, plan, scan) = run(size - 1).await;
    assert_eq!(size, 9148, "fixture precondition of the ranges below");
    assert_eq!(
        requests,
        [
            GetRange::Suffix(300),
            GetRange::Suffix(300),
            GetRange::Range(8674, 8850),
            GetRange::Range(0, 22),
        ]
    );
    assert_eq!((plan, scan), ((1, 300, 0), (3, 300 + 176 + 22, 0)));

    let (requests, plan, scan) = run(size).await;
    assert_eq!(requests, [GetRange::Full]);
    assert_eq!((plan, scan), ((1, size, 0), (0, 0, size)));
}

/// A fetcher whose scan opens wait for the gate's one permit, which the
/// returned sender's job holds until it is sent to.
async fn gated_fetcher(
    mem: &Arc<MemoryStore>,
    budget: &Arc<MemoryBudget>,
) -> (
    LogSegmentFetcher,
    Arc<ReadGate>,
    std::sync::mpsc::Sender<()>,
) {
    let gate = Arc::new(ReadGate::new(
        CpuGateConfig {
            inline_floor_bytes: 0,
            ..CpuGateConfig::with_permits(1)
        },
        Arc::new(InstantClock::new()),
    ));
    let (release, held) = std::sync::mpsc::channel::<()>();
    let holder = Arc::clone(&gate);
    tokio::spawn(async move {
        holder
            .run(ReadSite::LogBlock, JobSize::Bytes(1), move || held.recv())
            .await
    });
    while gate.free_permits() > 0 {
        tokio::task::yield_now().await;
    }
    let fetcher = LogSegmentFetcher::new(Arc::clone(mem) as Arc<dyn ObjectStoreBackend>)
        .with_memory_budget(Arc::clone(budget))
        .with_read_gate(Arc::clone(&gate));
    (fetcher, gate, release)
}

/// The bytes the plan step hands over stay reserved while the scan uses them,
/// one reservation per object, and go with the future when it is dropped there.
#[tokio::test]
async fn handed_over_bytes_are_reserved_during_the_scan_and_released_by_a_drop() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let matchers = lines_matchers();
    for fan_out in [1usize, 8] {
        for dropped in [true, false] {
            let case = format!("fan_out {fan_out}, dropped {dropped}");
            let budget = Arc::new(MemoryBudget::new(sizes(&refs)));
            let (fetcher, gate, release) = gated_fetcher(&mem, &budget).await;
            let req = LogSeriesRequest {
                fan_out,
                ..lines_request(&matchers, full_window())
            };
            let accounting = PhaseAccounting::new();
            let mut fetch = Box::pin(fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting));
            assert!(settle(&mut fetch.as_mut()).await.is_pending(), "{case}");
            assert_eq!(gate.queued(), fan_out as u64, "{case}: in their scans");
            let plan = *accounting.snapshot().phase(QueryPhase::Plan);
            assert_eq!(plan.total_s3_requests(), fan_out as u64, "{case}");
            assert_eq!(budget.reserved(), sizes(&refs[..fan_out]), "{case}");

            if dropped {
                drop(fetch);
            } else {
                release.send(()).expect("the holder waits");
                let out = fetch.await.expect("fetch_log_series");
                assert_eq!(out.records_scanned, 64, "{case}");
            }
            assert_eq!(budget.reserved(), 0, "{case}");
            assert_eq!(budget.accounted_refusals(), 0, "{case}");
        }
    }
}

/// A deadline that passes while the handed-over bytes are being scanned ends
/// the query at its first block and releases them.
#[tokio::test]
async fn a_deadline_during_the_scan_releases_the_handed_over_bytes() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let matchers = lines_matchers();
    let budget = Arc::new(MemoryBudget::new(sizes(&refs)));
    let (fetcher, gate, release) = gated_fetcher(&mem, &budget).await;
    let deadline = Instant::now() + Duration::from_secs(1);
    let req = LogSeriesRequest {
        fan_out: 8,
        deadline: Some(deadline),
        ..lines_request(&matchers, full_window())
    };
    let accounting = PhaseAccounting::new();
    let mut fetch = Box::pin(fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting));
    assert!(settle(&mut fetch.as_mut()).await.is_pending());
    assert_eq!(gate.queued(), 8, "in their scans");
    assert_eq!(budget.reserved(), sizes(&refs[..8]));
    tokio::time::sleep_until(deadline.into()).await;
    release.send(()).expect("the holder waits");
    let err = fetch.as_mut().await.expect_err("past the deadline");
    assert!(matches!(err, LogSeriesError::DeadlineExceeded), "{err:?}");
    drop(fetch);
    // A decode job that was running at the return holds its object until it ends.
    while gate.running() > 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(budget.reserved(), 0);
}

/// Nothing stays reserved after a query that ends in an error once the plan
/// read handed its bytes over: a block that does not decode, and each limit.
#[tokio::test]
async fn an_error_after_the_plan_read_releases_the_handed_over_bytes() {
    let mem = Arc::new(MemoryStore::new());
    let refs = equal_segments(&mem, 16).await;
    let broken = Arc::new(MemoryStore::new());
    let broken_refs = equal_segments(&broken, 16).await;
    let object = broken
        .get(&segment_key(2), GetRange::Full)
        .await
        .expect("segment 2")
        .data;
    let blocks = *ravel_logseg::footer::open(&object)
        .expect("footer")
        .section(kind::BLOCKS)
        .expect("BLOCKS");
    let mut bytes = object.to_vec();
    for byte in &mut bytes[blocks.offset as usize..(blocks.offset + blocks.len) as usize] {
        *byte ^= 0xA5;
    }
    broken
        .put(&segment_key(2), bytes.into(), PutOptions::default())
        .await
        .expect("put broken");

    let matchers = lines_matchers();
    let base = || lines_request(&matchers, full_window());
    for fan_out in [1usize, 8] {
        let cases = [
            ("broken block", &broken, &broken_refs, base()),
            (
                "samples",
                &mem,
                &refs,
                LogSeriesRequest {
                    max_samples: 5,
                    ..base()
                },
            ),
            (
                "series",
                &mem,
                &refs,
                LogSeriesRequest {
                    max_series: 1,
                    ..base()
                },
            ),
            (
                "bytes",
                &mem,
                &refs,
                LogSeriesRequest {
                    max_bytes_scanned: ByteLimit::Bounded(1),
                    ..base()
                },
            ),
            (
                "requests",
                &mem,
                &refs,
                LogSeriesRequest {
                    max_s3_requests: RequestLimit::Bounded(0),
                    ..base()
                },
            ),
        ];
        for (name, store, refs, req) in cases {
            let case = format!("{name}, fan_out {fan_out}");
            let budget = Arc::new(MemoryBudget::new(sizes(refs)));
            let fetcher = LogSegmentFetcher::new(Arc::clone(store) as Arc<dyn ObjectStoreBackend>)
                .with_memory_budget(Arc::clone(&budget));
            let req = LogSeriesRequest { fan_out, ..req };
            let accounting = PhaseAccounting::new();
            let mut fetch = Box::pin(fetch_log_series(&fetcher, TENANT, refs, &req, &accounting));
            let err = fetch.as_mut().await.expect_err(&case);
            let expected = match name {
                "broken block" => matches!(
                    &err,
                    LogSeriesError::Fetch(LogFetchError::Corrupt { key, .. })
                        if *key == segment_key(2)
                ),
                "samples" => matches!(err, LogSeriesError::SamplesExceeded { .. }),
                "series" => matches!(err, LogSeriesError::SeriesExceeded { .. }),
                "bytes" => matches!(err, LogSeriesError::BytesScannedExceeded { .. }),
                _ => matches!(err, LogSeriesError::RequestsExceeded { .. }),
            };
            assert!(expected, "{case}: {err:?}");
            let reused = accounting.snapshot().phase(QueryPhase::Scan).bytes_reused;
            assert!(reused > 0, "{case}: fails after the hand-over");
            // The finished future still exists: the bytes go with the return.
            assert_eq!(budget.reserved(), 0, "{case}");
        }
    }
}

/// A read cache changes no field of the answer. On a cold cache every object is
/// one miss and no hit, on a warm one it is one hit: the scan asks the cache
/// for nothing.
#[tokio::test]
async fn the_answer_is_equal_with_a_read_cache_and_each_object_is_looked_up_once() {
    let mem = Arc::new(MemoryStore::new());
    let (mut refs, _) = uneven_segments(&mem).await;
    for (i, seg) in refs.iter_mut().enumerate() {
        seg.content_hash = [i as u8 + 1; 32];
    }
    // Segment 6 is outside the window and is not read.
    let read = sizes(&refs) - refs[6].object_size;
    let matchers = [
        LabelMatcher::equal(METRIC_NAME_LABEL, LOG_BYTES_METRIC),
        LabelMatcher::equal("job", "pay/api"),
    ];
    let run = async |fetcher: &LogSegmentFetcher, fan_out: usize| {
        let req = LogSeriesRequest {
            metric: LogMetric::Bytes,
            fan_out,
            ..lines_request(&matchers, full_window())
        };
        let accounting = PhaseAccounting::new();
        let out = fetch_log_series(fetcher, TENANT, &refs, &req, &accounting)
            .await
            .expect("fetch_log_series");
        (
            comparable(out, &PhaseAccounting::new()),
            accounting.snapshot(),
        )
    };
    let uncached = LogSegmentFetcher::new(Arc::clone(&mem) as Arc<dyn ObjectStoreBackend>);
    let (want, _) = run(&uncached, 1).await;
    assert_eq!((want.segments_fetched, want.segments_pruned), (8, 2));
    for fan_out in [1usize, 8] {
        assert_eq!(run(&uncached, fan_out).await.0, want, "fan_out {fan_out}");
        let limits = CacheLimits::new(16 << 20, 100, 16 << 20);
        let cached = uncached.clone().with_cache(Arc::new(Cache::new(limits)));
        for (warm, gets, misses, hits, cache_bytes) in
            [(false, 9u64, 9u64, 0u64, 0u64), (true, 0, 0, 9, read)]
        {
            let case = format!("fan_out {fan_out}, warm {warm}");
            let (got, cost) = run(&cached, fan_out).await;
            assert_eq!(got, want, "{case}");
            let (plan, scan) = (cost.phase(QueryPhase::Plan), cost.phase(QueryPhase::Scan));
            assert_eq!(plan.total_s3_requests(), gets, "{case}");
            assert_eq!(
                (plan.cache_misses, plan.cache_hits, plan.cache_bytes),
                (misses, hits, cache_bytes),
                "{case}"
            );
            assert_eq!(
                (scan.cache_misses, scan.cache_hits, scan.cache_bytes),
                (0, 0, 0),
                "{case}"
            );
            assert_eq!(scan.total_s3_requests(), 0, "{case}");
        }
    }
}

/// With room for exactly the eight objects a fan-out of 8 holds, nothing is
/// refused and the peak is those eight: holding an object from its plan read to
/// its scan reserves it once. One byte less and the eighth is refused, and the
/// query answers the same.
#[tokio::test]
async fn a_budget_for_eight_objects_is_enough_for_a_fan_out_of_eight() {
    let mem = Arc::new(MemoryStore::new());
    let refs = wide_segments(&mem, 16).await;
    let room = refs.windows(8).map(sizes).max().expect("windows");
    let first = sizes(&refs[..8]);
    let unlimited = Arc::new(MemoryBudget::unlimited());
    let want = run_budgeted(&mem, &refs, &unlimited, 1, Release::Oldest, false)
        .await
        .answer("fan_out 1");
    for release in RELEASES {
        let case = format!("{release:?}");
        let budget = Arc::new(MemoryBudget::new(room));
        let run = run_budgeted(&mem, &refs, &budget, 8, release, false).await;
        assert_eq!(budget.accounted_refusals(), 0, "{case}");
        assert!((first..=room).contains(&run.peak), "{case}: {}", run.peak);
        assert_eq!(budget.reserved(), 0, "{case}");
        assert_eq!(run.answer(&case), want, "{case}");

        let budget = Arc::new(MemoryBudget::new(first - 1));
        let run = run_budgeted(&mem, &refs, &budget, 8, release, false).await;
        assert!(budget.accounted_refusals() > 0, "{case}");
        assert_eq!(budget.reserved(), 0, "{case}");
        assert_eq!(run.answer(&case), want, "{case}");
    }
}

/// A segment that waits for an earlier one to merge has given its object back,
/// and its scan reads the object again under `scan`. At a fan-out of 1 it has
/// nothing to wait for and reads it once.
#[tokio::test]
async fn a_segment_that_waits_for_its_merge_holds_no_object_bytes() {
    let mem = Arc::new(MemoryStore::new());
    let good: Vec<LogRecord> = (0..4)
        .map(|ts| record("pay", "api", "late", ts, "INFO", "ok"))
        .collect();
    let bad = with_undecodable_attrs(record("pay", "api", "late", 100, "INFO", "ok"));
    let refs = [
        write_object(&mem, &segment_key(0), &good).await,
        write_object_unchecked(&mem, &segment_key(1), &[bad]).await,
    ];
    let matchers = lines_matchers();
    for fan_out in [1usize, 2] {
        let budget = Arc::new(MemoryBudget::new(sizes(&refs)));
        let (fetcher, gate, _) = held_fetcher(&mem, FaultPlan::empty());
        let fetcher = fetcher.with_memory_budget(Arc::clone(&budget));
        let req = LogSeriesRequest {
            fan_out,
            ..lines_request(&matchers, full_window())
        };
        let accounting = PhaseAccounting::new();
        let mut reserved = Vec::new();
        let (out, steps) = drive_watching(
            fetch_log_series(&fetcher, TENANT, &refs, &req, &accounting),
            &gate,
            Release::Newest,
            10,
            || reserved.push(budget.reserved()),
        )
        .await;
        assert_eq!(out.expect("fetch_log_series").records_scanned, 5);
        let (first, second) = (refs[0].object_size, refs[1].object_size);
        let keys: Vec<&str> = steps.iter().map(|(_, key)| key.as_str()).collect();
        let (s0, s1) = (segment_key(0), segment_key(1));
        let scan = *accounting.snapshot().phase(QueryPhase::Scan);
        if fan_out == 1 {
            assert_eq!(keys, [&s0, &s1]);
            assert_eq!(reserved, [first, second]);
            assert_eq!((scan.total_s3_requests(), scan.total_s3_bytes()), (0, 0));
        } else {
            assert_eq!(keys, [&s1, &s0, &s1]);
            assert_eq!(reserved, [first + second, first, second]);
            assert_eq!(
                (scan.total_s3_requests(), scan.total_s3_bytes()),
                (1, second)
            );
        }
        assert_eq!(budget.reserved(), 0);
    }
}
