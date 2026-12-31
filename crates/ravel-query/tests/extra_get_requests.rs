//! The per-query count of HTTP requests behind GET calls (ADR-5171 decision
//! 2, issue #5171), driven through this crate's real fetch paths.
//!
//! Every site in this crate and in `ravel-catalog` that awaits a store GET
//! and charges it to a `QueryAccounting` handle installs a request tally around that one call and adds the tally's
//! count less one to the handle's `s3_get_extra_requests`. The store here,
//! [`TallyingStore`], simulates k HTTP requests per GET call by calling
//! `ravel_object_store::tally_request` k times, as an adapter's connector
//! does for a split read or a retried one. `MemoryStore` alone issues none.
//!
//! Each test names the charge site its fetch path runs through. Every figure
//! is exact, and is checked twice: against a literal, and against the calls
//! the store served.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use bytes::Bytes;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{SegmentLevel, SegmentRef};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, RequestTally};
use ravel_proto::catalog::v1::SnapshotKeyIndexLeafRef;
use ravel_query::key_index_route::{LeafRangeReader, StoreLeafReader};
use ravel_query::tally_test_support::TallyingStore;
use ravel_query::{
    CacheFetchError, LogFetchError, LogQuery, LogSegmentFetcher, PhaseAccounting, QueryPhase,
    SegmentFetcher, SpanSegmentFetcher,
};
use ravel_rspan::{
    ObjectIdentity as SpanObjectIdentity, RspanConfig, RspanWriter, SpanQuery, SpanRecord,
    StatusCode,
};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInputV3, SeriesValues};
use ravel_types::accounting::{AccountedOp, QueryAccounting, QueryAccountingSnapshot};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Label, LabelSet, TenantHash};
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([7u8; 16]);
const RLOG_KEY: &str = "t/extra-requests.rlog";
const RSEG_KEY: &str = "t/extra-requests.rseg";
const RSPAN_KEY: &str = "t/extra-requests.rspan";
const LEAF_KEY: &str = "t/extra-requests.kidx";
const LEAF_HASH: [u8; 32] = [41u8; 32];
const LEAF_LEN: u64 = 48;

/// A footer probe wide enough to hold a trailer and narrower than every
/// fixture object, so an open forced onto the ranged path reads ranges.
const PROBE: u64 = 64;

// ---- fixtures ---------------------------------------------------------------

fn seg_ref(key: &str, size: u64, content_hash: [u8; 32], format_version: u32) -> SegmentRef {
    SegmentRef {
        data_object_key: key.to_string(),
        object_size: size,
        min_event_ts_ns: 0,
        max_event_ts_ns: 25,
        ingest_hour_bucket: 0,
        sample_count: 4,
        series_count: 1,
        shard: 0,
        content_hash,
        writer_id: Uuid::from_u128(5),
        writer_epoch: 1,
        writer_seq: 1,
        created_unix_ns: 0,
        level: SegmentLevel::L0,
        segment_format_version: format_version,
        declared_column_stats: Default::default(),
    }
}

async fn put(store: &MemoryStore, key: &str, bytes: Vec<u8>) {
    store
        .put(key, Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put fixture object");
}

/// A store holding one RLOG object of 20 one-record blocks, and its ref.
async fn rlog_fixture() -> (Arc<MemoryStore>, SegmentRef) {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("extra-requests".to_string()),
    )];
    let mut writer = RlogWriter::new(
        RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        },
        ObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    for ts in 0..20 {
        writer
            .push(LogRecord {
                stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: format!("line {ts}"),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .expect("push record");
    }
    let bytes = writer.finish().expect("finish rlog object");
    assert!(bytes.len() as u64 > PROBE);
    let seg = seg_ref(
        RLOG_KEY,
        bytes.len() as u64,
        [19u8; 32],
        u32::from(ravel_logseg::footer::VERSION),
    );
    let store = Arc::new(MemoryStore::new());
    put(&store, RLOG_KEY, bytes).await;
    (store, seg)
}

/// A store holding one RSEG object with one scalar series, and its ref.
async fn rseg_fixture() -> (Arc<MemoryStore>, SegmentRef) {
    let writer_id = Uuid::from_u128(5);
    let labels = LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: "extra_requests_metric".to_string(),
    }])
    .expect("valid label set");
    let series_id = ravel_types::SeriesId::compute(
        &ravel_types::TenantId::new("t".to_string()),
        "extra_requests_metric",
        &labels,
    )
    .expect("series id");
    const NS: i64 = 1_000_000_000;
    let series = SeriesInputV3 {
        series_id,
        labels,
        value_kind: ravel_segment::ValueKind::Scalar,
        values: SeriesValues::Scalar(
            (0..4)
                .map(|i| ravel_types::Sample {
                    ts_ns: (1_000 + i) * NS,
                    value: i as f64,
                })
                .collect(),
        ),
    };
    let written = SegmentWriter::write_histograms(
        vec![series],
        SegmentIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write rseg object");
    assert!(written.bytes.len() as u64 > PROBE);
    let seg = SegmentRef {
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        ..seg_ref(
            RSEG_KEY,
            written.bytes.len() as u64,
            written.summary.blake3,
            u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
        )
    };
    let store = Arc::new(MemoryStore::new());
    put(&store, RSEG_KEY, written.bytes.to_vec()).await;
    (store, seg)
}

/// A store holding one RSPAN object of four spans, and its ref.
async fn rspan_fixture() -> (Arc<MemoryStore>, SegmentRef) {
    let mut writer = RspanWriter::new(
        RspanConfig::default(),
        SpanObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [30u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    for (id, start) in [(1u8, 0i64), (2, 5), (3, 10), (4, 15)] {
        writer.push(SpanRecord {
            trace_id: [id; 16],
            span_id: [id; 8],
            parent_span_id: None,
            name: "op".to_string(),
            start_ts_ns: start,
            end_ts_ns: start + 10,
            status_code: StatusCode::Unset,
            status_message: None,
            attrs: Vec::new(),
        });
    }
    let bytes = writer.finish().expect("finish rspan object");
    let seg = seg_ref(
        RSPAN_KEY,
        bytes.len() as u64,
        [23u8; 32],
        u32::from(ravel_rspan::footer::VERSION),
    );
    let store = Arc::new(MemoryStore::new());
    put(&store, RSPAN_KEY, bytes).await;
    (store, seg)
}

/// A store holding one opaque object at [`LEAF_KEY`], read by exact range.
async fn leaf_fixture() -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    put(&store, LEAF_KEY, (0..200u8).collect()).await;
    store
}

fn ram_cache() -> Arc<Cache<CacheFetchError>> {
    Arc::new(Cache::new(CacheLimits::new(
        16 * 1024 * 1024,
        100,
        16 * 1024 * 1024,
    )))
}

/// A store over `inner` where every GET call is one HTTP request.
fn one_request_per_call(inner: &Arc<MemoryStore>) -> Arc<TallyingStore> {
    Arc::new(TallyingStore::new(inner.clone(), |_, _| 1))
}

/// A store over `inner` tallying 5 requests for a whole-object read, 4 for a
/// suffix read and 3 for a bounded range.
fn by_range_kind(inner: &Arc<MemoryStore>) -> Arc<TallyingStore> {
    Arc::new(TallyingStore::by_range_kind(inner.clone()))
}

// ---- assertions -------------------------------------------------------------

fn gets(snap: &QueryAccountingSnapshot) -> u64 {
    snap.s3_requests(AccountedOp::Get)
}

/// `snap` with its extra GET requests zeroed: every figure that existed
/// before the counter did.
fn without_extra(snap: &QueryAccountingSnapshot) -> QueryAccountingSnapshot {
    QueryAccountingSnapshot {
        s3_get_extra_requests: 0,
        ..*snap
    }
}

/// The handle `snap` was taken from charged exactly the calls `store` served:
/// one logical GET per call, and each call's requests less one as extra.
fn assert_charged_for_every_call(snap: &QueryAccountingSnapshot, store: &TallyingStore) {
    assert_eq!(
        gets(snap),
        store.calls().len() as u64,
        "{:?}",
        store.calls()
    );
    assert_eq!(
        snap.s3_get_extra_requests(),
        store.extra_requests(),
        "{:?}",
        store.calls()
    );
}

/// A read through a one-request-per-call store adds no extra request, and a
/// read tallying more leaves every other figure as that read left it.
fn assert_only_the_extra_requests_differ(
    one_per_call: &QueryAccountingSnapshot,
    tallied: &QueryAccountingSnapshot,
) {
    assert_eq!(one_per_call.s3_get_extra_requests(), 0);
    assert_eq!(&without_extra(tallied), one_per_call);
}

// ---- drivers: one real fetch path each --------------------------------------

/// Metrics, ranged open: `SegmentFetcher::store_get` (fetcher.rs).
async fn metrics_ranged(store: Arc<TallyingStore>, seg: &SegmentRef, phases: &PhaseAccounting) {
    SegmentFetcher::new(store)
        .with_whole_object_threshold(0)
        .with_suffix_len(PROBE)
        .fetch_soa_phase_accounted(TENANT, seg, &[], phases)
        .await
        .expect("ranged metrics fetch");
}

/// Logs, ranged plan: `BlockRangeFetcher::store_get` (log_fetcher.rs).
async fn logs_ranged_plan(store: Arc<TallyingStore>, seg: &SegmentRef, plan: &QueryAccounting) {
    LogSegmentFetcher::new(store)
        .with_block_range_threshold(0)
        .with_projection_break_even_bytes(Some(0))
        .with_suffix_len(PROBE)
        .plan_segment(seg, TENANT, &LogQuery::new(i64::MIN, i64::MAX), plan)
        .await
        .expect("ranged plan")
        .expect("the segment overlaps the query");
}

/// Logs, untenanted whole-object fetch: `LogSegmentFetcher::fetch_accounted`.
async fn logs_whole_untenanted(
    store: Arc<TallyingStore>,
    seg: &SegmentRef,
    scan: &QueryAccounting,
) -> Result<(), LogFetchError> {
    LogSegmentFetcher::new(store)
        .fetch_accounted(seg, &LogQuery::new(i64::MIN, i64::MAX), scan)
        .await
        .map(|output| assert_eq!(output.expect("overlaps").records.len(), 20))
}

/// Logs, tenant-aware whole-object fetch through `fetcher`:
/// `LogSegmentFetcher::whole_object_bytes_unchecked`.
async fn logs_whole_tenant(fetcher: &LogSegmentFetcher, seg: &SegmentRef, scan: &QueryAccounting) {
    let output = fetcher
        .fetch_accounted_with_tenant(seg, TENANT, &LogQuery::new(i64::MIN, i64::MAX), scan)
        .await
        .expect("tenant-aware whole-object fetch")
        .expect("the segment overlaps the query");
    assert_eq!(output.records.len(), 20);
}

/// Logs, one exact key-index leaf range: `LogSegmentFetcher::read_leaf_range`.
async fn logs_leaf(fetcher: &LogSegmentFetcher, key_index: &QueryAccounting) {
    let bytes = fetcher
        .read_leaf_range(LEAF_KEY, LEAF_HASH, TENANT, 8, LEAF_LEN, key_index)
        .await
        .expect("leaf range");
    assert_eq!(bytes.len() as u64, LEAF_LEN);
}

/// Spans, whole-object fetch through `fetcher`:
/// `SpanSegmentFetcher::read_object_extent`.
async fn spans_whole(fetcher: &SpanSegmentFetcher, seg: &SegmentRef, accounting: &QueryAccounting) {
    let output = fetcher
        .fetch_accounted(
            seg,
            TENANT,
            &SpanQuery::ts_range(i64::MIN, i64::MAX),
            None,
            None,
            &[],
            accounting,
        )
        .await
        .expect("span fetch")
        .expect("the segment overlaps the query");
    assert_eq!(output.records.len(), 4);
}

// ---- per phase --------------------------------------------------------------

/// The reads of one logs statement, each charged to the phase handle a
/// statement passes for it: a ranged plan of the object (plan), a
/// whole-object fetch of it (scan) and one key-index leaf range (keyIndex).
async fn logs_statement(store: Arc<TallyingStore>, seg: &SegmentRef, statement: &PhaseAccounting) {
    logs_ranged_plan(store.clone(), seg, statement.plan()).await;
    logs_whole_untenanted(store.clone(), seg, statement.scan())
        .await
        .expect("whole-object fetch");
    logs_leaf(&LogSegmentFetcher::new(store), statement.key_index()).await;
}

/// Three phases, three request shapes: the plan phase's ranged reads tally 3
/// requests each, the scan phase's whole-object read tallies 5, and the
/// keyIndex phase's leaf read tallies 1. Each phase's snapshot shows the sum
/// of k minus 1 over its own calls, and its logical request and byte figures
/// are the ones the same statement reports over a store that issues one
/// request per call.
#[tokio::test]
async fn each_phase_counts_the_extra_requests_of_its_own_reads() {
    let (inner, seg) = rlog_fixture().await;
    put(&inner, LEAF_KEY, (0..200u8).collect()).await;

    let store = Arc::new(TallyingStore::new(inner.clone(), |key, range| {
        match (key, range) {
            (LEAF_KEY, _) => 1,
            (_, GetRange::Full) => 5,
            (_, GetRange::Suffix(_) | GetRange::Range(..)) => 3,
        }
    }));
    let statement = PhaseAccounting::new();
    logs_statement(store.clone(), &seg, &statement).await;
    let after = statement.snapshot();

    let plain = one_request_per_call(&inner);
    let before = PhaseAccounting::new();
    logs_statement(plain.clone(), &seg, &before).await;
    let before = before.snapshot();

    // The store saw the same calls both times: the tally changes no read.
    assert_eq!(plain.calls_by_kind(), store.calls_by_kind());
    let plan_calls: Vec<_> = store
        .calls()
        .into_iter()
        .filter(|call| call.key == RLOG_KEY && call.range != GetRange::Full)
        .collect();
    assert_eq!(
        plan_calls.len(),
        4,
        "the suffix probe and three tail ranges"
    );
    assert!(plan_calls.iter().all(|call| call.requests == 3));

    assert_eq!(gets(&after.plan), 4);
    assert_eq!(after.plan.s3_get_extra_requests(), 8, "four calls of 3");
    assert_eq!(gets(&after.scan), 1);
    assert_eq!(after.scan.s3_get_extra_requests(), 4, "one call of 5");
    assert_eq!(gets(&after.key_index), 1);
    assert_eq!(after.key_index.s3_get_extra_requests(), 0, "one call of 1");
    for phase in [QueryPhase::Resolve, QueryPhase::Probe, QueryPhase::Fetch] {
        assert_eq!(gets(after.phase(phase)), 0, "{phase:?}");
        assert_eq!(after.phase(phase).s3_get_extra_requests(), 0, "{phase:?}");
    }
    assert_eq!(after.pooled().s3_get_extra_requests(), 12);
    assert_eq!(
        after.pooled().s3_get_extra_requests(),
        store.extra_requests()
    );
    assert_eq!(
        after.pooled().total_s3_requests(),
        6,
        "the request total a budget reads counts calls, not HTTP requests"
    );

    for phase in QueryPhase::ALL {
        assert_only_the_extra_requests_differ(before.phase(phase), after.phase(phase));
    }
}

/// The metrics fetcher takes the statement's per-phase handle itself: one
/// ranged fetch charges two reads to plan, one to probe and one to scan, each
/// phase with the extra requests of its own calls.
///
/// Site: `SegmentFetcher::store_get`.
#[tokio::test]
async fn a_ranged_metrics_fetch_charges_each_phase_its_own_extra_requests() {
    let (inner, seg) = rseg_fixture().await;

    let plain = one_request_per_call(&inner);
    let before = PhaseAccounting::new();
    metrics_ranged(plain.clone(), &seg, &before).await;
    let before = before.snapshot();

    let store = by_range_kind(&inner);
    let phases = PhaseAccounting::new();
    metrics_ranged(store.clone(), &seg, &phases).await;
    let after = phases.snapshot();

    assert_eq!(plain.calls_by_kind(), store.calls_by_kind());
    assert_eq!(
        store.calls_by_kind(),
        (0, 0, 4),
        "the footer tail, the footer chase and two more ranges, all bounded: {:?}",
        store.calls()
    );
    let per_phase = QueryPhase::ALL.map(|phase| {
        let snap = after.phase(phase);
        (phase, gets(snap), snap.s3_get_extra_requests())
    });
    assert_eq!(
        per_phase,
        [
            (QueryPhase::Resolve, 0, 0),
            (QueryPhase::Plan, 2, 4),
            (QueryPhase::Probe, 1, 2),
            (QueryPhase::Scan, 1, 2),
            (QueryPhase::KeyIndex, 0, 0),
            (QueryPhase::Fetch, 0, 0),
            (QueryPhase::Rollup, 0, 0),
        ],
        "each phase's calls, and 2 extra requests per call of 3"
    );
    assert_eq!(
        after.pooled().s3_get_extra_requests(),
        store.extra_requests()
    );
    for phase in QueryPhase::ALL {
        assert_only_the_extra_requests_differ(before.phase(phase), after.phase(phase));
    }
}

// ---- one test per charge site -----------------------------------------------

/// Site: `SegmentFetcher::store_get`, on the whole-object open and through
/// the read cache. The cold run charges the one whole-object call's 4 extra
/// requests; a hot run of the same fetch over the warm cache issues no store
/// call and adds none.
#[tokio::test]
async fn a_whole_object_metrics_fetch_charges_cold_and_adds_nothing_hot() {
    let (inner, seg) = rseg_fixture().await;
    let store = by_range_kind(&inner);
    let fetcher = SegmentFetcher::new(store.clone()).with_cache(ram_cache());

    let accounting = QueryAccounting::new();
    fetcher
        .fetch_soa_accounted(TENANT, &seg, &[], &accounting)
        .await
        .expect("cold fetch");
    let cold = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (1, 0, 0));
    assert_eq!(gets(&cold), 1);
    assert_eq!(cold.s3_get_extra_requests(), 4);
    assert_charged_for_every_call(&cold, &store);

    fetcher
        .fetch_soa_accounted(TENANT, &seg, &[], &accounting)
        .await
        .expect("hot fetch");
    let hot = accounting.snapshot();
    assert_eq!(store.calls().len(), 1, "the hot run issued no store call");
    assert!(
        hot.cache_hits > cold.cache_hits,
        "the hot run was served from cache"
    );
    assert_eq!(gets(&hot), 1);
    assert_eq!(
        hot.s3_get_extra_requests(),
        4,
        "the hot run added no extra request"
    );
}

/// Site: `LogSegmentFetcher::fetch_accounted` (the untenanted whole-object
/// GET).
#[tokio::test]
async fn an_untenanted_log_fetch_charges_its_whole_object_read() {
    let (inner, seg) = rlog_fixture().await;

    let plain = one_request_per_call(&inner);
    let before = QueryAccounting::new();
    logs_whole_untenanted(plain, &seg, &before)
        .await
        .expect("fetch");

    let store = by_range_kind(&inner);
    let accounting = QueryAccounting::new();
    logs_whole_untenanted(store.clone(), &seg, &accounting)
        .await
        .expect("fetch");
    let snap = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (1, 0, 0));
    assert_eq!(gets(&snap), 1);
    assert_eq!(snap.s3_get_extra_requests(), 4);
    assert_eq!(snap.s3_bytes(AccountedOp::Get), seg.object_size);
    assert_only_the_extra_requests_differ(&before.snapshot(), &snap);
}

/// A GET that fails after its call tallied 3 requests adds 2 extra requests
/// and one logical request, and no bytes.
///
/// Sites: `LogSegmentFetcher::fetch_accounted` and
/// `SegmentFetcher::store_get`, which returns early on the error.
#[tokio::test]
async fn a_failed_get_that_tallied_three_adds_two_extra_and_one_logical_request() {
    let (inner, seg) = rlog_fixture().await;
    let store = Arc::new(TallyingStore::new(inner, |_, _| 3));
    store.fail_gets(true);
    let accounting = QueryAccounting::new();
    let err = logs_whole_untenanted(store.clone(), &seg, &accounting)
        .await
        .expect_err("the GET fails");
    assert!(matches!(err, LogFetchError::Store { .. }), "{err:?}");
    let snap = accounting.snapshot();
    assert_eq!(store.calls().len(), 1);
    assert_eq!(gets(&snap), 1);
    assert_eq!(snap.s3_get_extra_requests(), 2);
    assert_eq!(snap.s3_bytes(AccountedOp::Get), 0);

    let (inner, seg) = rseg_fixture().await;
    let store = Arc::new(TallyingStore::new(inner, |_, _| 3));
    store.fail_gets(true);
    let accounting = QueryAccounting::new();
    SegmentFetcher::new(store.clone())
        .fetch_soa_accounted(TENANT, &seg, &[], &accounting)
        .await
        .expect_err("the GET fails");
    let snap = accounting.snapshot();
    assert_eq!(store.calls().len(), 1);
    assert_eq!(gets(&snap), 1);
    assert_eq!(snap.s3_get_extra_requests(), 2);
    assert_eq!(snap.s3_bytes(AccountedOp::Get), 0);
}

/// Site: `LogSegmentFetcher::whole_object_bytes_unchecked`, the branch with
/// no cache to admit into.
#[tokio::test]
async fn a_tenant_log_fetch_with_no_cache_charges_its_whole_object_read() {
    let (inner, seg) = rlog_fixture().await;

    let before = QueryAccounting::new();
    logs_whole_tenant(
        &LogSegmentFetcher::new(one_request_per_call(&inner)),
        &seg,
        &before,
    )
    .await;

    let store = by_range_kind(&inner);
    let accounting = QueryAccounting::new();
    logs_whole_tenant(&LogSegmentFetcher::new(store.clone()), &seg, &accounting).await;
    let snap = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (1, 0, 0));
    assert_eq!(gets(&snap), 1);
    assert_eq!(snap.s3_get_extra_requests(), 4);
    assert_only_the_extra_requests_differ(&before.snapshot(), &snap);
}

/// Site: `LogSegmentFetcher::whole_object_bytes_unchecked`, the read-through
/// cache closure. A hot run over the warm cache adds nothing.
#[tokio::test]
async fn a_tenant_log_fetch_through_the_cache_charges_cold_and_adds_nothing_hot() {
    let (inner, seg) = rlog_fixture().await;
    let store = by_range_kind(&inner);
    let fetcher = LogSegmentFetcher::new(store.clone()).with_cache(ram_cache());

    let accounting = QueryAccounting::new();
    logs_whole_tenant(&fetcher, &seg, &accounting).await;
    let cold = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (1, 0, 0));
    assert_eq!(gets(&cold), 1);
    assert_eq!(cold.s3_get_extra_requests(), 4);
    assert_eq!(cold.cache_misses, 1);

    logs_whole_tenant(&fetcher, &seg, &accounting).await;
    let hot = accounting.snapshot();
    assert_eq!(store.calls().len(), 1, "the hot run issued no store call");
    assert_eq!(hot.cache_hits, 1);
    assert_eq!(gets(&hot), 1);
    assert_eq!(
        hot.s3_get_extra_requests(),
        4,
        "the hot run added no extra request"
    );
}

/// Site: `BlockRangeFetcher::store_get`, the ranged reads of a plan.
#[tokio::test]
async fn a_ranged_log_plan_charges_each_of_its_range_reads() {
    let (inner, seg) = rlog_fixture().await;

    let before = QueryAccounting::new();
    logs_ranged_plan(one_request_per_call(&inner), &seg, &before).await;

    let store = by_range_kind(&inner);
    let accounting = QueryAccounting::new();
    logs_ranged_plan(store.clone(), &seg, &accounting).await;
    let snap = accounting.snapshot();
    assert_eq!(
        store.calls_by_kind(),
        (0, 1, 3),
        "the suffix probe and three tail ranges: {:?}",
        store.calls()
    );
    assert_eq!(gets(&snap), 4);
    assert_eq!(
        snap.s3_get_extra_requests(),
        3 + 3 * 2,
        "a suffix of 4 and three ranges of 3"
    );
    assert_charged_for_every_call(&snap, &store);
    assert_only_the_extra_requests_differ(&before.snapshot(), &snap);
}

/// Site: `LogSegmentFetcher::read_leaf_range`, the branch with no cache.
#[tokio::test]
async fn a_log_leaf_read_with_no_cache_charges_its_range_read() {
    let inner = leaf_fixture().await;
    let store = by_range_kind(&inner);
    let accounting = QueryAccounting::new();
    logs_leaf(&LogSegmentFetcher::new(store.clone()), &accounting).await;
    let snap = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (0, 0, 1));
    assert_eq!(gets(&snap), 1);
    assert_eq!(snap.s3_get_extra_requests(), 2);
    assert_eq!(snap.s3_bytes(AccountedOp::Get), LEAF_LEN);
}

/// Site: `LogSegmentFetcher::read_leaf_range`, the read-through cache
/// closure. A hot run adds nothing.
#[tokio::test]
async fn a_log_leaf_read_through_the_cache_charges_cold_and_adds_nothing_hot() {
    let inner = leaf_fixture().await;
    let store = by_range_kind(&inner);
    let fetcher = LogSegmentFetcher::new(store.clone()).with_cache(ram_cache());
    let accounting = QueryAccounting::new();
    logs_leaf(&fetcher, &accounting).await;
    let cold = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (0, 0, 1));
    assert_eq!(gets(&cold), 1);
    assert_eq!(cold.s3_get_extra_requests(), 2);

    logs_leaf(&fetcher, &accounting).await;
    let hot = accounting.snapshot();
    assert_eq!(store.calls().len(), 1, "the hot run issued no store call");
    assert_eq!(gets(&hot), 1);
    assert_eq!(
        hot.s3_get_extra_requests(),
        2,
        "the hot run added no extra request"
    );
}

// The single-flight tests below fail when the two reads stop sharing one
// flight: the store then serves two calls, one of them the follower's.
// They do not tell a tally inside the cache's fetch closure from one around
// the whole cached read: a tally counts only requests polled under its own
// scope on its own task, and the cache runs the fetch closure only under the
// leader's poll, so either placement gives the follower 0.

/// Two reads of one leaf range overlap on a shared cache: the first leads the
/// cache's single flight and issues the one store call; the second follows
/// it. The leader's handle takes the call's extra requests and the follower's
/// takes none, as it takes no logical request.
#[tokio::test]
async fn a_single_flight_follower_adds_no_extra_request() {
    let inner = leaf_fixture().await;
    let store = by_range_kind(&inner);
    let fetcher = LogSegmentFetcher::new(store.clone()).with_cache(ram_cache());
    let (leader, follower) = (QueryAccounting::new(), QueryAccounting::new());
    tokio::join!(logs_leaf(&fetcher, &leader), logs_leaf(&fetcher, &follower));

    assert_eq!(store.calls().len(), 1, "one store call served both reads");
    let (leader, follower) = (leader.snapshot(), follower.snapshot());
    assert_eq!(gets(&leader), 1);
    assert_eq!(leader.s3_get_extra_requests(), 2);
    assert_eq!(gets(&follower), 0);
    assert_eq!(follower.s3_get_extra_requests(), 0);
    assert_eq!(follower.late_served_bytes, LEAF_LEN);
}

/// The single-flight case of `LogSegmentFetcher::whole_object_bytes_unchecked`,
/// the read-through cache closure: two tenant-aware whole-object fetches of
/// one object overlap on a shared cache. The leader's handle takes the one
/// whole-object call's 4 extra requests and the follower's takes none.
#[tokio::test]
async fn a_single_flight_follower_of_a_whole_object_log_fetch_adds_no_extra_request() {
    let (inner, seg) = rlog_fixture().await;
    let store = by_range_kind(&inner);
    let fetcher = LogSegmentFetcher::new(store.clone()).with_cache(ram_cache());
    let (leader, follower) = (QueryAccounting::new(), QueryAccounting::new());
    tokio::join!(
        logs_whole_tenant(&fetcher, &seg, &leader),
        logs_whole_tenant(&fetcher, &seg, &follower)
    );

    assert_eq!(
        store.calls_by_kind(),
        (1, 0, 0),
        "one store call served both"
    );
    let (leader, follower) = (leader.snapshot(), follower.snapshot());
    assert_eq!(gets(&leader), 1);
    assert_eq!(leader.s3_get_extra_requests(), 4);
    assert_charged_for_every_call(&leader, &store);
    assert_eq!(gets(&follower), 0);
    assert_eq!(follower.s3_get_extra_requests(), 0);
    assert_eq!(follower.late_served_bytes, seg.object_size);
}

/// The single-flight case of `SpanSegmentFetcher::read_object_extent`, the
/// read-through cache closure: two span fetches of one object overlap on a
/// shared cache. The leader's handle takes the one whole-object call's 4
/// extra requests and the follower's takes none.
#[tokio::test]
async fn a_single_flight_follower_of_a_span_fetch_adds_no_extra_request() {
    let (inner, seg) = rspan_fixture().await;
    let store = by_range_kind(&inner);
    let fetcher = SpanSegmentFetcher::new(store.clone()).with_cache(ram_cache());
    let (leader, follower) = (QueryAccounting::new(), QueryAccounting::new());
    tokio::join!(
        spans_whole(&fetcher, &seg, &leader),
        spans_whole(&fetcher, &seg, &follower)
    );

    assert_eq!(
        store.calls_by_kind(),
        (1, 0, 0),
        "one store call served both"
    );
    let (leader, follower) = (leader.snapshot(), follower.snapshot());
    assert_eq!(gets(&leader), 1);
    assert_eq!(leader.s3_get_extra_requests(), 4);
    assert_charged_for_every_call(&leader, &store);
    assert_eq!(gets(&follower), 0);
    assert_eq!(follower.s3_get_extra_requests(), 0);
    assert_eq!(follower.late_served_bytes, seg.object_size);
}

/// The single-flight case of `SegmentFetcher::store_get` under the metrics
/// cached read: two whole-object metrics fetches of one object overlap on a
/// shared cache. The leader's handle takes the one whole-object call's 4
/// extra requests and the follower's takes none.
#[tokio::test]
async fn a_single_flight_follower_of_a_metrics_fetch_adds_no_extra_request() {
    let (inner, seg) = rseg_fixture().await;
    let store = by_range_kind(&inner);
    let fetcher = SegmentFetcher::new(store.clone()).with_cache(ram_cache());
    let (leader, follower) = (QueryAccounting::new(), QueryAccounting::new());
    let (led, followed) = tokio::join!(
        fetcher.fetch_soa_accounted(TENANT, &seg, &[], &leader),
        fetcher.fetch_soa_accounted(TENANT, &seg, &[], &follower)
    );
    led.expect("leader fetch");
    followed.expect("follower fetch");

    assert_eq!(
        store.calls_by_kind(),
        (1, 0, 0),
        "one store call served both"
    );
    let (leader, follower) = (leader.snapshot(), follower.snapshot());
    assert_eq!(gets(&leader), 1);
    assert_eq!(leader.s3_get_extra_requests(), 4);
    assert_charged_for_every_call(&leader, &store);
    assert_eq!(gets(&follower), 0);
    assert_eq!(follower.s3_get_extra_requests(), 0);
    assert_eq!(follower.late_served_bytes, seg.object_size);
}

/// Site: `SpanSegmentFetcher::read_object_extent`, the branch with no cache.
#[tokio::test]
async fn a_span_fetch_with_no_cache_charges_its_read() {
    let (inner, seg) = rspan_fixture().await;

    let before = QueryAccounting::new();
    spans_whole(
        &SpanSegmentFetcher::new(one_request_per_call(&inner)),
        &seg,
        &before,
    )
    .await;

    let store = by_range_kind(&inner);
    let accounting = QueryAccounting::new();
    spans_whole(&SpanSegmentFetcher::new(store.clone()), &seg, &accounting).await;
    let snap = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (1, 0, 0));
    assert_eq!(gets(&snap), 1);
    assert_eq!(snap.s3_get_extra_requests(), 4);
    assert_only_the_extra_requests_differ(&before.snapshot(), &snap);
}

/// Site: `SpanSegmentFetcher::read_object_extent`, the read-through cache
/// closure. A hot run adds nothing.
#[tokio::test]
async fn a_span_fetch_through_the_cache_charges_cold_and_adds_nothing_hot() {
    let (inner, seg) = rspan_fixture().await;
    let store = by_range_kind(&inner);
    let fetcher = SpanSegmentFetcher::new(store.clone()).with_cache(ram_cache());
    let accounting = QueryAccounting::new();
    spans_whole(&fetcher, &seg, &accounting).await;
    let cold = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (1, 0, 0));
    assert_eq!(gets(&cold), 1);
    assert_eq!(cold.s3_get_extra_requests(), 4);

    spans_whole(&fetcher, &seg, &accounting).await;
    let hot = accounting.snapshot();
    assert_eq!(store.calls().len(), 1, "the hot run issued no store call");
    assert_eq!(gets(&hot), 1);
    assert_eq!(
        hot.s3_get_extra_requests(),
        4,
        "the hot run added no extra request"
    );
}

/// Site: `StoreLeafReader::read_range`, the uncached key-index leaf reader.
#[tokio::test]
async fn the_store_leaf_reader_charges_its_range_read() {
    let inner = leaf_fixture().await;
    let store = by_range_kind(&inner);
    let leaf = SnapshotKeyIndexLeafRef {
        key: LEAF_KEY.to_string(),
        ..Default::default()
    };
    let accounting = QueryAccounting::new();
    let bytes = StoreLeafReader::new(store.clone())
        .read_range(&leaf, 8..8 + LEAF_LEN, &accounting)
        .await
        .expect("leaf range");
    assert_eq!(bytes.len() as u64, LEAF_LEN);
    let snap = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (0, 0, 1));
    assert_eq!(gets(&snap), 1);
    assert_eq!(snap.s3_get_extra_requests(), 2);

    store.fail_gets(true);
    StoreLeafReader::new(store.clone())
        .read_range(&leaf, 8..8 + LEAF_LEN, &accounting)
        .await
        .expect_err("the GET fails");
    let snap = accounting.snapshot();
    assert_eq!(gets(&snap), 2);
    assert_eq!(
        snap.s3_get_extra_requests(),
        4,
        "the failed read's 2 as well"
    );
}

// ---- a spawned fetch --------------------------------------------------------

/// A fetch handed to another task: the tally is installed inside the spawned
/// future, at the store call, so the spawned task's requests are counted. A
/// tally the spawning task installs around the join sees none of them, which
/// is why the charge cannot be made from out there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fetch_on_a_spawned_task_counts_its_extra_requests() {
    let (inner, seg) = rseg_fixture().await;
    let store = by_range_kind(&inner);
    let accounting = QueryAccounting::new();
    let spawner = RequestTally::new();

    let task = tokio::spawn({
        let fetcher = SegmentFetcher::new(store.clone())
            .with_whole_object_threshold(0)
            .with_suffix_len(PROBE);
        let accounting = accounting.clone();
        async move {
            fetcher
                .fetch_soa_accounted(TENANT, &seg, &[], &accounting)
                .await
                .map(|(series, _)| series.len())
        }
    });
    let series = spawner
        .scope(task)
        .await
        .expect("the spawned fetch finishes")
        .expect("the spawned fetch succeeds");
    assert_eq!(series, 1);

    assert_eq!(
        spawner.requests(),
        0,
        "the spawning task's tally saw no request"
    );
    let snap = accounting.snapshot();
    assert_eq!(store.calls_by_kind(), (0, 0, 4));
    assert_eq!(gets(&snap), 4);
    assert_eq!(snap.s3_get_extra_requests(), 8, "four ranges of 3");
    assert_charged_for_every_call(&snap, &store);
}

/// `MemoryStore` issues no HTTP request and leaves a tally at 0, so a fetch
/// over it reports no extra request, and reports its logical requests as
/// before.
#[tokio::test]
async fn a_fetch_over_a_store_that_tallies_nothing_adds_no_extra_request() {
    let (inner, seg) = rlog_fixture().await;
    let backend: Arc<dyn ObjectStoreBackend> = inner;
    let accounting = QueryAccounting::new();
    LogSegmentFetcher::new(backend)
        .fetch_accounted(&seg, &LogQuery::new(i64::MIN, i64::MAX), &accounting)
        .await
        .expect("fetch")
        .expect("overlaps");
    let snap = accounting.snapshot();
    assert_eq!(gets(&snap), 1);
    assert_eq!(snap.s3_get_extra_requests(), 0);
}
