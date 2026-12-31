//! Integration tests for snapshot-backed resolve with listing
//! fallback (ADR-0020).
//!
//! Exercises `Catalog::resolve` against real `Catalog::fold` output built
//! through the public API (this is an external test, so it has no access to
//! crate-private helpers). Proves three things: resolving before a fold ever
//! ran (pure listing) and resolving after one (snapshot for sealed hours,
//! listing for the rest) return identical data for the same published
//! segments; every failure mode named in plan 5.3 degrades to listing rather
//! than an error or wrong data; and a stale HEAD cache only ever widens the
//! listed suffix, never breaks correctness.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use proptest::prelude::*;
use ravel_catalog::{
    Catalog, CatalogConfig, CatalogError, DEFAULT_CLOCK_SKEW_ALLOWANCE_NS,
    DEFAULT_FOLD_SAFETY_MARGIN_NS, DEFAULT_HEAD_CACHE_TTL_NS, DEFAULT_MAX_FLUSH_LIFETIME_NS,
};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_cpu_gate::MonotonicClock;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault, Sequence,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_proto::commit::v1::CommitRecord;
use ravel_types::{Signal, TenantHash, TimeRange};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const MARGIN_NS: i64 =
    DEFAULT_MAX_FLUSH_LIFETIME_NS + DEFAULT_CLOCK_SKEW_ALLOWANCE_NS + DEFAULT_FOLD_SAFETY_MARGIN_NS;

fn tenant() -> TenantHash {
    TenantHash([0xef; 16])
}

fn config(shard_count: u32) -> CatalogConfig {
    CatalogConfig {
        shard_count,
        ..Default::default()
    }
}

/// `now_ns` at which ingest hour `hour` has just sealed under default
/// margins (mirrors `Catalog::fold`'s own seal rule, `fold.rs`'s
/// `now_at_seal`, not reachable from here since it is crate-private).
fn now_at_seal(hour: u32) -> i64 {
    (i64::from(hour) + 1) * NS_PER_HOUR + MARGIN_NS
}

/// Reconstructs the HEAD object key the same way `fold::head_object_key`
/// does, from public `Signal`/`TenantHash` methods only.
fn head_key(tenant: &TenantHash, signal: Signal) -> String {
    format!("t/{}/catalog/{}/HEAD", tenant.to_hex(), signal.key_prefix())
}

fn full_window_range(start_hour: u32, now_ns: i64) -> TimeRange {
    TimeRange {
        start_ns: i64::from(start_hour) * NS_PER_HOUR,
        end_ns: now_ns,
    }
}

/// Build, PUT the data object, and publish a fully self-consistent commit
/// record for one segment. Each call uses a fresh writer id, so no two
/// segments ever collide on commit identity regardless of `seq`.
async fn publish_segment(
    store: &dyn ObjectStoreBackend,
    shard: u32,
    writer_id: Uuid,
    seq: u64,
    ingest_hour_bucket: u32,
    created_unix_ns: i64,
) -> CommitRecord {
    let payload = format!("seg-{shard}-{writer_id}-{seq}").into_bytes();
    let content_hash = *blake3::hash(&payload).as_bytes();
    let record = record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size: payload.len() as u64,
        content_hash,
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: created_unix_ns - 1_000,
        max_event_ts_ns: created_unix_ns,
        min_ingest_ts_ns: created_unix_ns - 1_000,
        max_ingest_ts_ns: created_unix_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket,
    })
    .expect("valid record");
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, Bytes::from(payload))
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
    record
}

// ---------------------------------------------------------------------------
// Counting store: records every GET key and every LIST prefix, so tests can
// assert exactly which path (snapshot or listing) served a given hour.
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct RequestLog {
    gets: Arc<Mutex<Vec<String>>>,
    lists: Arc<Mutex<Vec<String>>>,
}

impl RequestLog {
    fn get_count_for(&self, needle: &str) -> usize {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.contains(needle))
            .count()
    }

    fn list_count_for(&self, needle: &str) -> usize {
        self.lists
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.contains(needle))
            .count()
    }
}

struct CountingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    log: RequestLog,
}

impl CountingStore {
    fn new(inner: Arc<dyn ObjectStoreBackend>) -> (Arc<Self>, RequestLog) {
        let log = RequestLog::default();
        (
            Arc::new(CountingStore {
                inner,
                log: log.clone(),
            }),
            log,
        )
    }
}

#[async_trait]
impl ObjectStoreBackend for CountingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.log.gets.lock().unwrap().push(key.to_string());
        self.inner.get(key, range).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.log.lists.lock().unwrap().push(prefix.to_string());
        self.inner.list(prefix, page).await
    }
    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        // Log the listed prefix and forward to the inner store's native
        // start-after so the below-watermark skip is exercised as it is in
        // production (resolve lists one bounded LIST per shard, issue #730).
        self.log.lists.lock().unwrap().push(prefix.to_string());
        self.inner.list_after(prefix, start_after, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        // multipart: false to match the refusing default `put_multipart` this
        // double inherits.
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

// ---------------------------------------------------------------------------
// Snapshot-vs-listing equivalence
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// For any set of published segments spread across shards and sealed
    /// hours, `resolve` must return the exact same segment set whether it
    /// runs before any fold (pure Phase 1 listing) or after one (snapshot
    /// for every sealed hour, listing only for the trailing hot hour). The
    /// two paths share no code past `Catalog::resolve` itself, so agreement
    /// here is the load-bearing proof that folding is a pure optimization.
    #[test]
    fn resolve_after_fold_matches_resolve_before_fold(
        specs in proptest::collection::vec((0u32..3, 0u32..4, 0u64..1_000), 1..16)
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let store = Arc::new(MemoryStore::new());
            let base_hour = 2_000u32;
            let now_ns = now_at_seal(base_hour + 3);

            for (i, (shard, hour_offset, seq)) in specs.iter().enumerate() {
                let hour = base_hour + hour_offset;
                let created = i64::from(hour) * NS_PER_HOUR + 100_000_000 + (i as i64) * 1_000;
                publish_segment(store.as_ref(), *shard, Uuid::new_v4(), *seq, hour, created).await;
            }

            let range = full_window_range(base_hour, now_ns);

            let before_catalog = Catalog::new(store.clone(), config(3)).expect("catalog");
            let before = before_catalog
                .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
                .await
                .expect("resolve before fold");

            let fold_catalog = Catalog::new(store.clone(), config(3)).expect("catalog");
            fold_catalog
                .fold(&tenant(), Signal::Metrics, Uuid::new_v4(), now_ns, &[], None)
                .await
                .expect("fold");

            let after_catalog = Catalog::new(store.clone(), config(3)).expect("catalog");
            let after = after_catalog
                .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
                .await
                .expect("resolve after fold");

            assert_eq!(before, after);
        });
    }
}

// ---------------------------------------------------------------------------
// Snapshot path skips listing for sealed hours; hot hours are still listed
// ---------------------------------------------------------------------------

#[tokio::test]
async fn snapshot_watermark_serves_sealed_hours_without_listing() {
    let inner = Arc::new(MemoryStore::new());
    let base_hour = 3_000u32;
    let now_ns = now_at_seal(base_hour + 1);
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        1,
        base_hour,
        now_ns - 2 * NS_PER_HOUR,
    )
    .await;
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        2,
        base_hour + 1,
        now_ns - NS_PER_HOUR,
    )
    .await;

    let fold_catalog = Catalog::new(inner.clone(), config(1)).expect("catalog");
    let report = fold_catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");
    assert_eq!(report.watermark_hour, Some(base_hour + 1));

    let (counting, log) = CountingStore::new(inner.clone());
    let catalog = Catalog::new(counting, config(1)).expect("catalog");
    let range = full_window_range(base_hour, now_ns);
    let snapshot = catalog
        .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve");
    assert_eq!(snapshot.segments.len(), 2);

    let sealed_prefix_0 =
        keys::commit_shard_hour_prefix(&tenant(), Signal::Metrics, 0, base_hour).unwrap();
    let sealed_prefix_1 =
        keys::commit_shard_hour_prefix(&tenant(), Signal::Metrics, 0, base_hour + 1).unwrap();
    assert_eq!(
        log.list_count_for(&sealed_prefix_0),
        0,
        "hour at the watermark must never be listed"
    );
    assert_eq!(
        log.list_count_for(&sealed_prefix_1),
        0,
        "hour at the watermark must never be listed"
    );
    assert!(log.get_count_for("/HEAD") >= 1);
    assert!(log.get_count_for("/snap/") >= 1);
}

/// `Catalog::resolve` accepts a version 3 HEAD, one that names a rollup
/// manifest: the sealed hours come from the snapshot part and are never
/// listed, and the manifest is not read.
#[tokio::test]
async fn a_version_three_head_serves_sealed_hours_without_listing() {
    let inner = Arc::new(MemoryStore::new());
    let hour = 3_100u32;
    let now_ns = now_at_seal(hour);
    let created = now_ns - NS_PER_HOUR;
    publish_segment(inner.as_ref(), 0, Uuid::new_v4(), 1, hour, created).await;
    Catalog::new(inner.clone(), config(1))
        .expect("catalog")
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");

    let key = head_key(&tenant(), Signal::Metrics);
    let stored = inner.get(&key, GetRange::Full).await.expect("HEAD").data;
    let mut head = ravel_catalog::decode_head(&stored).expect("decodes");
    let blake3 = [0x5a; 32];
    let manifest =
        ravel_catalog::rollup_manifest_object_key(&tenant(), head.watermark_hour, &blake3);
    head.rollups = Some(ravel_proto::catalog::v1::SnapshotRollupRef {
        key: manifest,
        blake3: blake3.to_vec(),
        size: 1,
    });
    head.format_version = 3;
    let bytes = ravel_catalog::encode_head(&head).expect("a version 3 HEAD");
    inner
        .put(&key, Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put HEAD 3");

    let (counting, log) = CountingStore::new(inner.clone());
    let snapshot = Catalog::new(counting, config(1))
        .expect("catalog")
        .resolve(
            &tenant(),
            Signal::Metrics,
            full_window_range(hour, now_ns),
            &[],
            now_ns,
        )
        .await
        .expect("resolve");
    assert_eq!(snapshot.segments.len(), 1);
    let sealed = keys::commit_shard_hour_prefix(&tenant(), Signal::Metrics, 0, hour).unwrap();
    assert_eq!(log.list_count_for(&sealed), 0);
    assert!(log.get_count_for("/snap/") >= 1);
    assert_eq!(log.get_count_for(".rroot"), 0);
}

#[tokio::test]
async fn hours_above_watermark_are_listed_not_snapshot_served() {
    let inner = Arc::new(MemoryStore::new());
    let base_hour = 4_000u32;
    let now_ns = now_at_seal(base_hour);
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        1,
        base_hour,
        now_ns - NS_PER_HOUR,
    )
    .await;

    let fold_catalog = Catalog::new(inner.clone(), config(1)).expect("catalog");
    fold_catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");

    // Publish into the next, still-open hour after folding.
    let now_2 = now_ns + 100_000_000;
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        2,
        base_hour + 1,
        now_2 - 10_000_000,
    )
    .await;

    let (counting, log) = CountingStore::new(inner.clone());
    let catalog = Catalog::new(counting, config(1)).expect("catalog");
    let range = full_window_range(base_hour, now_2);
    let snapshot = catalog
        .resolve(&tenant(), Signal::Metrics, range, &[], now_2)
        .await
        .expect("resolve");
    assert_eq!(
        snapshot.segments.len(),
        2,
        "both the sealed and the still-open segment must be visible"
    );
    // The resolve lists one bounded LIST per shard (issue #730), resuming
    // strictly after the watermark, so the shard prefix (not the per-hour
    // prefix) is what reaches the store; the still-open hour above the
    // watermark falls inside that shard's bounded scan.
    let shard_prefix = keys::commit_shard_prefix(&tenant(), Signal::Metrics, 0).unwrap();
    assert!(
        log.list_count_for(&shard_prefix) >= 1,
        "the hour above the watermark must still be listed live, via the shard's bounded LIST"
    );
}

// ---------------------------------------------------------------------------
// Every failure mode falls back to listing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn absent_head_falls_back_to_full_listing() {
    let inner = Arc::new(MemoryStore::new());
    let hour = 5_000u32;
    let now_ns = now_at_seal(hour);
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        1,
        hour,
        now_ns - NS_PER_HOUR,
    )
    .await;

    let (counting, log) = CountingStore::new(inner);
    let catalog = Catalog::new(counting, config(1)).expect("catalog");
    let range = full_window_range(hour, now_ns);
    let snapshot = catalog
        .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve falls back cleanly when no snapshot has ever been folded");
    assert_eq!(snapshot.segments.len(), 1);
    // No fold has run, so the whole window is listed live: the resolve lists
    // one bounded LIST per shard (issue #730), so the shard prefix reaches the
    // store, not the per-hour prefix.
    let prefix = keys::commit_shard_prefix(&tenant(), Signal::Metrics, 0).unwrap();
    assert!(log.list_count_for(&prefix) >= 1);
}

#[tokio::test]
async fn corrupt_head_falls_back_to_full_listing() {
    let store = Arc::new(MemoryStore::new());
    let hour = 6_000u32;
    let now_ns = now_at_seal(hour);
    publish_segment(
        store.as_ref(),
        0,
        Uuid::new_v4(),
        1,
        hour,
        now_ns - NS_PER_HOUR,
    )
    .await;

    let fold_catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");

    store
        .put(
            &head_key(&tenant(), Signal::Metrics),
            Bytes::from_static(b"not a head"),
            PutOptions::default(),
        )
        .await
        .expect("overwrite head with garbage");

    let catalog = Catalog::new(store, config(1)).expect("catalog");
    let range = full_window_range(hour, now_ns);
    let snapshot = catalog
        .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve still succeeds by falling back to listing");
    assert_eq!(snapshot.segments.len(), 1);
}

#[tokio::test]
async fn corrupt_part_falls_back_to_full_listing() {
    let inner = MemoryStore::new();
    let plan = FaultPlan::empty()
        .with_rule(Rule::new(Op::Get, ScriptedFault::CorruptRange).with_key_contains("/snap/"));
    let store = Arc::new(FaultStore::new(inner, plan));

    let hour = 7_000u32;
    let now_ns = now_at_seal(hour);
    publish_segment(
        store.inner(),
        0,
        Uuid::new_v4(),
        1,
        hour,
        now_ns - NS_PER_HOUR,
    )
    .await;

    let fold_catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("first fold never reads an existing part");

    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let range = full_window_range(hour, now_ns);
    let snapshot = catalog
        .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve falls back to listing when the part is corrupt");
    assert_eq!(snapshot.segments.len(), 1);
    assert!(store.fault_count(Op::Get, FaultKind::CorruptRange) >= 1);
}

#[tokio::test]
async fn part_notfound_race_recovers_after_one_head_reread() {
    let inner = MemoryStore::new();
    let plan = FaultPlan::empty().with_sequence(
        Sequence::new(Op::Get)
            .with_key_contains("/snap/")
            .then_fault(ScriptedFault::NotFoundBlip)
            .then_passthrough(),
    );
    let store = Arc::new(FaultStore::new(inner, plan));

    let hour = 8_000u32;
    let now_ns = now_at_seal(hour);
    publish_segment(
        store.inner(),
        0,
        Uuid::new_v4(),
        1,
        hour,
        now_ns - NS_PER_HOUR,
    )
    .await;

    let fold_catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("first fold");

    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let range = full_window_range(hour, now_ns);
    let snapshot = catalog
        .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve recovers after the one allowed HEAD re-read");
    assert_eq!(snapshot.segments.len(), 1);
    assert_eq!(
        store.sequence_progress(0),
        2,
        "exactly one retry: the first part GET failed, the re-read's part GET succeeded"
    );
}

#[tokio::test]
async fn second_part_notfound_after_head_reread_gives_up_without_further_retry() {
    let inner = MemoryStore::new();
    let plan = FaultPlan::empty().with_sequence(
        Sequence::new(Op::Get)
            .with_key_contains("/snap/")
            .then_fault(ScriptedFault::NotFoundBlip)
            .then_fault(ScriptedFault::NotFoundBlip)
            .then_passthrough(),
    );
    let store = Arc::new(FaultStore::new(inner, plan));

    let hour = 9_000u32;
    let now_ns = now_at_seal(hour);
    publish_segment(
        store.inner(),
        0,
        Uuid::new_v4(),
        1,
        hour,
        now_ns - NS_PER_HOUR,
    )
    .await;

    let fold_catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("first fold");

    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let range = full_window_range(hour, now_ns);
    let snapshot = catalog
        .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve still returns correct data by falling back to listing");
    assert_eq!(snapshot.segments.len(), 1);
    assert_eq!(
        store.sequence_progress(0),
        2,
        "at most one HEAD re-read is allowed: a second part NotFound must not trigger a third part GET"
    );
}

#[tokio::test]
async fn shard_count_mismatch_against_snapshot_head_is_a_loud_error() {
    let store = Arc::new(MemoryStore::new());
    let hour = 10_000u32;
    let now_ns = now_at_seal(hour);
    publish_segment(
        store.as_ref(),
        0,
        Uuid::new_v4(),
        1,
        hour,
        now_ns - NS_PER_HOUR,
    )
    .await;

    let fold_catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");

    let mismatched = Catalog::new(store, config(2)).expect("catalog");
    let range = full_window_range(hour, now_ns);
    let err = mismatched
        .resolve(&tenant(), Signal::Metrics, range, &[], now_ns)
        .await
        .expect_err(
            "a shard_count mismatch against a HEAD this catalog is about to trust must be a hard error",
        );
    match err {
        CatalogError::FieldMismatch {
            field,
            expected,
            actual,
            ..
        } => {
            assert_eq!(field, "shard_count");
            assert_eq!(expected, "2");
            assert_eq!(actual, "1");
        }
        other => panic!("expected FieldMismatch, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Stale HEAD cache widens the listed suffix but never breaks correctness
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stale_head_cache_widens_listed_suffix_but_stays_correct() {
    let inner = Arc::new(MemoryStore::new());
    let base_hour = 11_000u32;
    let now_1 = now_at_seal(base_hour);
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        1,
        base_hour,
        now_1 - NS_PER_HOUR,
    )
    .await;

    let (counting, log) = CountingStore::new(inner.clone());
    let clock = Arc::new(TestMonoClock::default());
    let catalog = Catalog::new(counting, config(1))
        .expect("catalog")
        .with_monotonic_clock(clock.clone());
    catalog
        .fold(&tenant(), Signal::Metrics, Uuid::new_v4(), now_1, &[], None)
        .await
        .expect("first fold seals base_hour");

    let range_1 = full_window_range(base_hour, now_1);
    let first = catalog
        .resolve(&tenant(), Signal::Metrics, range_1, &[], now_1)
        .await
        .expect("resolve populates the head cache at watermark base_hour");
    assert_eq!(first.segments.len(), 1);

    // A second fold advances the watermark in the store to base_hour + 1,
    // but the cache entry from the resolve above (cached at `now_1`) is
    // still within its TTL for a resolve shortly after. The cache ages on the
    // injected monotonic clock, so it moves alongside the wall clock below.
    let hour_plus_one_prefix =
        keys::commit_shard_hour_prefix(&tenant(), Signal::Metrics, 0, base_hour + 1).unwrap();
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        2,
        base_hour + 1,
        now_1 - 500_000_000,
    )
    .await;
    catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_at_seal(base_hour + 1),
            &[],
            None,
        )
        .await
        .expect("second fold advances the watermark in the store to base_hour + 1");

    let now_2 = now_1 + 10_000_000_000;
    clock.set(10_000_000_000);
    let range_2 = full_window_range(base_hour, now_2);
    let second = catalog
        .resolve(&tenant(), Signal::Metrics, range_2, &[], now_2)
        .await
        .expect("resolve with a still-cached, now-stale HEAD");
    assert_eq!(
        second.segments.len(),
        2,
        "both segments are visible even though the cached HEAD is stale"
    );
    assert!(
        log.list_count_for(&hour_plus_one_prefix) >= 1,
        "the stale cached HEAD's watermark is one hour behind, so hour base_hour+1 must be listed"
    );

    let listed_before = log.list_count_for(&hour_plus_one_prefix);
    let now_3 = now_1 + DEFAULT_HEAD_CACHE_TTL_NS + 1;
    clock.set(TTL_NS + 1);
    let range_3 = full_window_range(base_hour, now_3);
    let third = catalog
        .resolve(&tenant(), Signal::Metrics, range_3, &[], now_3)
        .await
        .expect("resolve after the head cache ttl expires");
    assert_eq!(third.segments.len(), 2);
    assert_eq!(
        log.list_count_for(&hour_plus_one_prefix),
        listed_before,
        "once the head cache refreshes to watermark base_hour + 1, that hour is snapshot-served"
    );
}

// ---------------------------------------------------------------------------
// HEAD cache age is measured on the monotonic clock (ADR-1133, clock-reading
// amendment)
// ---------------------------------------------------------------------------

const TTL_NS: u64 = DEFAULT_HEAD_CACHE_TTL_NS as u64;

/// Monotonic clock under test control. `set` moves the current reading;
/// `script` replaces the queue of readings the next `now_nanos` calls return
/// in order, each becoming the current reading, before it falls back to the
/// current one.
#[derive(Default)]
struct TestMonoClock {
    state: Mutex<(u64, VecDeque<u64>)>,
}

impl TestMonoClock {
    fn set(&self, ns: u64) {
        self.state.lock().unwrap().0 = ns;
    }

    fn script(&self, readings: &[u64]) {
        self.state.lock().unwrap().1 = readings.iter().copied().collect();
    }

    fn scripted_left(&self) -> usize {
        self.state.lock().unwrap().1.len()
    }
}

impl MonotonicClock for TestMonoClock {
    fn now_nanos(&self) -> u64 {
        let mut state = self.state.lock().unwrap();
        if let Some(next) = state.1.pop_front() {
            state.0 = next;
        }
        state.0
    }
}

/// A catalog over one folded segment at `base_hour`, ageing its HEAD cache on
/// `clock`, behind a request log and a fault store a test can hold GETs on.
struct FoldedFixture {
    catalog: Catalog,
    log: RequestLog,
    fault: Arc<FaultStore<Arc<MemoryStore>>>,
    base_hour: u32,
    now_ns: i64,
}

impl FoldedFixture {
    async fn new(clock: Arc<TestMonoClock>) -> Self {
        let inner = Arc::new(MemoryStore::new());
        let base_hour = 12_000u32;
        let now_ns = now_at_seal(base_hour);
        publish_segment(
            inner.as_ref(),
            0,
            Uuid::new_v4(),
            1,
            base_hour,
            now_ns - NS_PER_HOUR,
        )
        .await;
        let fault = Arc::new(FaultStore::new(inner, FaultPlan::empty()));
        let (counting, log) = CountingStore::new(fault.clone());
        let catalog = Catalog::new(counting, config(1))
            .expect("catalog")
            .with_monotonic_clock(clock);
        catalog
            .fold(
                &tenant(),
                Signal::Metrics,
                Uuid::new_v4(),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold seals base_hour");
        FoldedFixture {
            catalog,
            log,
            fault,
            base_hour,
            now_ns,
        }
    }

    /// Resolve with wall-clock `now_ns`, asserting the folded segment is
    /// returned.
    async fn resolve(&self, now_ns: i64) {
        let snapshot = self
            .catalog
            .resolve(
                &tenant(),
                Signal::Metrics,
                full_window_range(self.base_hour, now_ns),
                &[],
                now_ns,
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1);
    }

    fn head_gets(&self) -> usize {
        self.log
            .get_count_for(&head_key(&tenant(), Signal::Metrics))
    }
}

/// The wall clock passed to resolve steps backwards while an entry is live.
/// The entry still expires exactly at `head_cache_ttl` on the monotonic
/// clock: served at the TTL, refused one nanosecond past it. A cache that
/// compared wall-clock `now_ns` would read a negative age and keep serving.
#[tokio::test]
async fn head_cache_expires_on_the_monotonic_clock_when_the_wall_clock_steps_back() {
    let clock = Arc::new(TestMonoClock::default());
    let fx = FoldedFixture::new(clock.clone()).await;
    let base = fx.head_gets();
    const MINUTE: i64 = 60_000_000_000;

    clock.set(1_000);
    fx.resolve(fx.now_ns).await;
    assert_eq!(fx.head_gets(), base + 1, "the first resolve reads HEAD");

    clock.set(1_000 + TTL_NS);
    fx.resolve(fx.now_ns - 10 * MINUTE).await;
    assert_eq!(
        fx.head_gets(),
        base + 1,
        "served at exactly head_cache_ttl on the monotonic clock"
    );

    clock.set(1_000 + TTL_NS + 1);
    fx.resolve(fx.now_ns - 20 * MINUTE).await;
    assert_eq!(
        fx.head_gets(),
        base + 2,
        "refused at head_cache_ttl + 1 ns although the wall clock went backwards"
    );
}

/// The resolve's entry reading (the stamp) and the cache check are separate
/// readings. The check takes its own, later one: with the stamp read at the
/// TTL and the check read one nanosecond past it, the entry is refused.
#[tokio::test]
async fn head_cache_check_takes_its_own_reading_not_the_resolve_entry_reading() {
    let clock = Arc::new(TestMonoClock::default());
    let fx = FoldedFixture::new(clock.clone()).await;
    let base = fx.head_gets();

    clock.set(0);
    fx.resolve(fx.now_ns).await;
    assert_eq!(fx.head_gets(), base + 1, "the first resolve reads HEAD");

    // Control: both readings at the TTL, the entry is served.
    clock.script(&[TTL_NS, TTL_NS]);
    fx.resolve(fx.now_ns).await;
    assert_eq!(
        fx.head_gets(),
        base + 1,
        "served when the check reads the TTL"
    );

    // Entry reading at the TTL, check reading one nanosecond later.
    clock.script(&[TTL_NS, TTL_NS + 1]);
    fx.resolve(fx.now_ns).await;
    assert_eq!(
        fx.head_gets(),
        base + 2,
        "the check's own later reading expires the entry"
    );
    assert_eq!(clock.scripted_left(), 0, "the resolve read the clock twice");
}

/// The cache stamp is read before the HEAD GET is issued. The GET is held
/// while the monotonic clock advances 5 s; the entry's age still counts from
/// before the GET, so it expires at the TTL measured from then, not from when
/// the GET returned.
#[tokio::test]
async fn head_cache_stamp_is_taken_before_the_head_get() {
    let clock = Arc::new(TestMonoClock::default());
    let fx = FoldedFixture::new(clock.clone()).await;
    let base = fx.head_gets();
    const HELD_NS: u64 = 5_000_000_000;

    clock.set(0);
    let gate = fx.fault.hold(
        Op::Get,
        Some(head_key(&tenant(), Signal::Metrics)),
        Occurrence::Nth(1),
    );
    let ((), released) = tokio::join!(fx.resolve(fx.now_ns), async {
        gate.wait_until_held(1).await;
        clock.set(HELD_NS);
        let held = gate.held();
        assert_eq!(held.len(), 1, "exactly the HEAD GET is held");
        gate.release(held[0])
    });
    assert!(released, "the held HEAD GET was released");
    assert_eq!(fx.head_gets(), base + 1, "the first resolve reads HEAD");

    clock.set(TTL_NS);
    fx.resolve(fx.now_ns).await;
    assert_eq!(
        fx.head_gets(),
        base + 1,
        "served at the TTL from the pre-GET stamp"
    );

    clock.set(TTL_NS + 1);
    fx.resolve(fx.now_ns).await;
    assert_eq!(
        fx.head_gets(),
        base + 2,
        "refused one nanosecond past the TTL counted from before the GET"
    );
}

async fn resolved_segments(catalog: &Catalog, hour: u32, now_ns: i64) -> usize {
    catalog
        .resolve(
            &tenant(),
            Signal::Metrics,
            full_window_range(hour, now_ns),
            &[],
            now_ns,
        )
        .await
        .expect("resolve")
        .segments
        .len()
}

/// A query resolve that finds no HEAD caches the `NotFound` for
/// `head_cache_ttl` on the monotonic clock, stamped before the GET; a
/// timeout is not cached; the fold's own HEAD read is not served from that
/// absence; and a HEAD published inside the TTL is read once it expires.
#[tokio::test]
async fn missing_head_is_cached_for_ttl_on_resolve_only() {
    let inner = Arc::new(MemoryStore::new());
    let hour = 13_000u32;
    let now_ns = now_at_seal(hour);
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        1,
        hour,
        now_ns - NS_PER_HOUR,
    )
    .await;
    let head = head_key(&tenant(), Signal::Metrics);
    let plan = FaultPlan::empty().with_sequence(
        Sequence::new(Op::Get)
            .with_key_contains(head.clone())
            .then_fault(ScriptedFault::Timeout)
            .then_passthrough(),
    );
    let fault = Arc::new(FaultStore::new(inner, plan));
    let (counting, log) = CountingStore::new(fault.clone());
    let clock = Arc::new(TestMonoClock::default());
    let catalog = Catalog::new(counting, config(1))
        .expect("catalog")
        .with_monotonic_clock(clock.clone());

    clock.set(0);
    assert_eq!(resolved_segments(&catalog, hour, now_ns).await, 1);
    assert_eq!(log.get_count_for(&head), 1, "the first resolve GETs HEAD");
    assert_eq!(fault.fault_count(Op::Get, FaultKind::Timeout), 1);

    assert_eq!(resolved_segments(&catalog, hour, now_ns).await, 1);
    assert_eq!(
        log.get_count_for(&head),
        2,
        "a timed-out HEAD GET is not cached; this GET returns NotFound"
    );

    clock.set(TTL_NS / 2);
    assert_eq!(resolved_segments(&catalog, hour, now_ns).await, 1);
    assert_eq!(
        log.get_count_for(&head),
        2,
        "the NotFound is served from cache inside the TTL"
    );

    let report = catalog
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold publishes HEAD inside the TTL");
    assert_eq!(report.watermark_hour, Some(hour));
    let after_fold = 3 + property_head_rereads();
    assert_eq!(
        log.get_count_for(&head),
        after_fold,
        "the fold GETs HEAD although the resolve cached its absence"
    );
    let snap_gets = log.get_count_for("/snap/");

    clock.set(TTL_NS);
    assert_eq!(resolved_segments(&catalog, hour, now_ns).await, 1);
    assert_eq!(
        log.get_count_for(&head),
        after_fold,
        "the absence, stamped before the GET at 0, is served at exactly the TTL"
    );
    assert_eq!(
        log.get_count_for("/snap/"),
        snap_gets,
        "inside the TTL the resolve lists rather than reading the new HEAD's parts"
    );

    clock.set(TTL_NS + 1);
    assert_eq!(resolved_segments(&catalog, hour, now_ns).await, 1);
    assert_eq!(
        log.get_count_for(&head),
        after_fold + 1,
        "past the TTL the resolve GETs HEAD again"
    );
    assert!(
        log.get_count_for("/snap/") > snap_gets,
        "the HEAD published inside the TTL is read and its parts served"
    );
}

/// HEAD GETs a fold issues beyond its own: one where assertions are
/// evaluated, the folded-HEAD property's re-read after the CAS.
fn property_head_rereads() -> usize {
    let on = std::cell::Cell::new(false);
    ravel_invariant::inv_sometimes!(
        {
            on.set(true);
            true
        },
        "ravel-catalog test: evaluations are captured",
        ""
    );
    usize::from(on.get())
}

/// Captures the message of every WARN event on this thread.
#[derive(Clone, Default)]
struct WarnCapture {
    messages: Arc<Mutex<Vec<String>>>,
}

impl WarnCapture {
    /// A fresh capture installed as this thread's default subscriber. A
    /// process-global default goes in first, once: with only thread-local
    /// subscribers, tracing rebuilds callsite interest from whichever of them
    /// are alive at that instant, so a sibling test's subscriber coming and
    /// going can leave a WARN callsite disabled for this thread.
    fn install() -> (Self, tracing::subscriber::DefaultGuard) {
        static GLOBAL: std::sync::Once = std::sync::Once::new();
        GLOBAL.call_once(|| {
            let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        });
        let capture = Self::default();
        let subscriber = {
            use tracing_subscriber::layer::SubscriberExt;
            tracing_subscriber::registry().with(capture.clone())
        };
        let guard = tracing::subscriber::set_default(subscriber);
        (capture, guard)
    }

    fn count(&self, needle: &str) -> usize {
        self.messages
            .lock()
            .unwrap()
            .iter()
            .filter(|message| message.contains(needle))
            .count()
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCapture {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if *event.metadata().level() != tracing::Level::WARN {
            return;
        }
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        self.messages.lock().unwrap().push(visitor.0);
    }
}

#[derive(Default)]
struct MessageVisitor(String);

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

/// Resolves the same window three times with the monotonic clock frozen at 0
/// over an unfolded segment whose Metrics HEAD key holds `head_bytes`, and
/// returns how many times the HEAD was read and how many WARNs contained
/// `warning`.
async fn resolve_thrice_over_head(head_bytes: Vec<u8>, warning: &str) -> (usize, usize) {
    let inner = Arc::new(MemoryStore::new());
    let hour = 14_000u32;
    let now_ns = now_at_seal(hour);
    publish_segment(
        inner.as_ref(),
        0,
        Uuid::new_v4(),
        1,
        hour,
        now_ns - NS_PER_HOUR,
    )
    .await;
    let head = head_key(&tenant(), Signal::Metrics);
    inner
        .put(&head, Bytes::from(head_bytes), PutOptions::default())
        .await
        .expect("put HEAD");
    let (counting, log) = CountingStore::new(inner);
    let clock = Arc::new(TestMonoClock::default());
    let catalog = Catalog::new(counting, config(1))
        .expect("catalog")
        .with_monotonic_clock(clock);

    let (capture, _guard) = WarnCapture::install();
    for _ in 0..3 {
        assert_eq!(resolved_segments(&catalog, hour, now_ns).await, 1);
    }
    (log.get_count_for(&head), capture.count(warning))
}

/// "Only a NotFound is cached": a HEAD that fails to decode is not cached as
/// an absence, so every resolve inside the TTL GETs it again and warns again.
#[tokio::test]
async fn undecodable_head_is_not_cached_and_warns_on_every_resolve() {
    let (head_gets, warnings) =
        resolve_thrice_over_head(b"not a head".to_vec(), "HEAD failed to decode").await;
    assert_eq!(head_gets, 3, "each resolve GETs the undecodable HEAD");
    assert_eq!(warnings, 3, "each resolve warns");
}

/// "Only a NotFound is cached": a HEAD whose signal does not match is not
/// cached as an absence, so every resolve inside the TTL GETs it again and
/// warns again.
#[tokio::test]
async fn signal_mismatched_head_is_not_cached_and_warns_on_every_resolve() {
    let logs_head = ravel_proto::catalog::v1::SnapshotHead {
        format_version: ravel_catalog::HEAD_FORMAT_VERSION_1,
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_proto::commit::v1::Signal::Logs as u32,
        shard_count: 1,
        watermark_hour: 10,
        parts: vec![ravel_proto::catalog::v1::SnapshotPartRef {
            key: "unused-part-key".to_string(),
            blake3: vec![0u8; 32],
            size: 1,
            entry_count: 0,
            watermark_hour: 10,
            min_hour: 0,
            column_stats: None,
            key_index: Vec::new(),
            retired_hours: Vec::new(),
        }],
        folder_id: Uuid::new_v4().into_bytes().to_vec(),
        created_unix_ns: 0,
        postings: None,
        shard_generation_count: 1,
        rollups: None,
    };
    let bytes = ravel_catalog::encode_head(&logs_head).expect("encode a Logs HEAD");
    let (head_gets, warnings) = resolve_thrice_over_head(bytes, "HEAD signal mismatch").await;
    assert_eq!(head_gets, 3, "each resolve GETs the mismatched HEAD");
    assert_eq!(warnings, 3, "each resolve warns");
}
