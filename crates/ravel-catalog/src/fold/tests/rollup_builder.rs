//! `Catalog::build_rollups`: which days it builds, what it names, and what it
//! costs. The tests that need ingest, compaction, erasure or a query are in
//! `crates/ravel-sim/tests`.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};

use ravel_commit::rng::{RngSource, SeededRng};
use ravel_memory::MemoryBudget;
use ravel_object_store::{Etag, PageToken, PutOutcome};
use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};

use super::*;
use crate::fold::rollup_builder::{request_overlaps_day, source_buckets};
use crate::snapshot_format::{
    HEAD_FORMAT_VERSION_3, RollupDay, decode_rollup_manifest, decode_rollup_part,
    rollup_coverage_digest, rollup_day_sources,
};
use crate::{RollupBuildFailure, RollupBuildLimits, RollupNotBuilt};

/// Unix days, each with one source bucket in shard 0 at its hour 5.
const DAY_A: u32 = 100;
const DAY_B: u32 = 101;
const DAY_C: u32 = 102;

/// The process that wrote every compacted part here.
const COMPACTOR: Uuid = Uuid::from_u128(0xC0);

/// Ingest hour `hour` of `day`.
fn hour(day: u32, hour: u32) -> u32 {
    day * 24 + hour
}

/// A time inside event hour `at`.
fn event_ns(at: u32) -> i64 {
    i64::from(at) * NS_PER_HOUR + NS_PER_HOUR / 2
}

/// The last ingest hour that can hold a sample of `day` at the default
/// `max_ingest_lag` of 2 h.
fn last_hour(day: u32) -> u32 {
    hour(day + 1, 2)
}

// ---- The store ----------------------------------------------------------------

type Hook = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

/// Logs every request, runs a hook just before a chosen one, and can derive an
/// object's version from its bytes, as a store whose version is an ETag does.
struct Rig {
    inner: Arc<MemoryStore>,
    faults: FaultStore<Arc<MemoryStore>>,
    by_content: bool,
    /// The next HEAD PUT takes effect and is answered as a lost CAS, as a store
    /// does that lost the response and retried the PUT itself.
    lose_head_response: AtomicBool,
    log: parking_lot::Mutex<Vec<(Op, String)>>,
    hooks: parking_lot::Mutex<Vec<(Op, &'static str, usize, Hook)>>,
}

fn content_version(data: &[u8]) -> Version {
    Version(blake3::hash(data).to_hex().to_string())
}

impl Rig {
    fn faulty(inner: &Arc<MemoryStore>, plan: FaultPlan) -> Arc<Self> {
        Arc::new(Rig {
            inner: Arc::clone(inner),
            faults: FaultStore::new(Arc::clone(inner), plan),
            by_content: false,
            lose_head_response: Default::default(),
            log: Default::default(),
            hooks: Default::default(),
        })
    }

    fn new(inner: &Arc<MemoryStore>) -> Arc<Self> {
        Self::faulty(inner, FaultPlan::empty())
    }

    fn by_content(inner: &Arc<MemoryStore>) -> Arc<Self> {
        Arc::new(Rig {
            inner: Arc::clone(inner),
            faults: FaultStore::new(Arc::clone(inner), FaultPlan::empty()),
            by_content: true,
            lose_head_response: Default::default(),
            log: Default::default(),
            hooks: Default::default(),
        })
    }

    /// Runs `hook` before the `nth` request (from 1) of `op` whose key contains
    /// `key` reaches the store.
    fn before<F>(
        &self,
        op: Op,
        key: &'static str,
        nth: usize,
        hook: impl FnOnce() -> F + Send + 'static,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        let hook: Hook = Box::new(move || Box::pin(hook()));
        self.hooks.lock().push((op, key, nth, hook));
    }

    async fn note(&self, op: Op, key: &str) {
        let due = {
            let mut log = self.log.lock();
            log.push((op, key.to_string()));
            let mut hooks = self.hooks.lock();
            let due = hooks.iter().position(|(on, part, nth, _)| {
                let seen = log.iter().filter(|(o, k)| o == on && k.contains(part));
                *on == op && key.contains(part) && seen.count() == *nth
            });
            due.map(|at| hooks.remove(at))
        };
        if let Some((_, _, _, hook)) = due {
            hook().await;
        }
    }

    fn hooks_left(&self) -> usize {
        self.hooks.lock().len()
    }

    fn count(&self, op: Op, key: &str) -> u64 {
        let log = self.log.lock();
        let matching = log.iter().filter(|(o, k)| *o == op && k.contains(key));
        matching.count() as u64
    }

    fn requests(&self) -> usize {
        self.log.lock().len()
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for Rig {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.note(Op::Put, key).await;
        if key.ends_with("/HEAD") && self.lose_head_response.swap(false, Ordering::SeqCst) {
            self.inner.put(key, data, opts).await?;
            return Err(StoreError::PreconditionFailed);
        }
        if !self.by_content {
            return self.faults.put(key, data, opts).await;
        }
        let version = content_version(&data);
        let mode = match opts.mode {
            PutMode::CasVersion(expected) => {
                let current = self.inner.get(key, GetRange::Full).await?;
                if content_version(&current.data) != expected {
                    return Err(StoreError::PreconditionFailed);
                }
                PutMode::CasVersion(current.version)
            }
            other => other,
        };
        let checksum = opts.checksum;
        self.faults
            .put(key, data, PutOptions { mode, checksum })
            .await?;
        Ok(PutOutcome {
            etag: Etag(version.0.clone()),
            version,
        })
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, StoreError> {
        self.note(Op::Get, key).await;
        let mut got = self.faults.get(key, range).await?;
        if self.by_content {
            got.version = content_version(&got.data);
        }
        Ok(got)
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.note(Op::Head, key).await;
        self.faults.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<ravel_object_store::ListPage, StoreError> {
        self.note(Op::List, prefix).await;
        self.faults.list(prefix, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, StoreError> {
        self.note(Op::List, prefix).await;
        self.faults.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.faults.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.faults.capabilities()
    }
}

// ---- Fixtures -----------------------------------------------------------------

/// A bucket whose one object is a compacted part with one sample in event hour
/// `event_hour`.
async fn compacted(store: &MemoryStore, shard: u32, ingest_hour: u32, event_hour: u32) {
    let at = event_ns(event_hour);
    publish_real_compaction(store, COMPACTOR, shard, ingest_hour, at, &["m"]).await;
}

/// An L0 object with one sample in event hour `event_hour`.
async fn uncompacted(store: &MemoryStore, seq: u64, ingest_hour: u32, event_hour: u32) {
    let writer = Uuid::from_u128(u128::from(seq));
    let ts_ns = event_ns(event_hour);
    publish_real_segment(store, 0, writer, seq, ingest_hour, ts_ns, &["m"]).await;
}

/// A fold at the clock that has just sealed `sealed`. It takes up what landed
/// late in the hours of `refold`.
async fn fold_at(store: Arc<dyn ObjectStoreBackend>, sealed: u32, refold: &[u32]) -> FoldReport {
    Catalog::new(store, config(2))
        .expect("catalog")
        .fold_with_refold_request(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_at_seal(sealed),
            &[],
            None,
            &RefoldRequest::from_hours(refold.iter().copied()),
        )
        .await
        .expect("fold")
}

/// A store in which each of `days` has one compacted source, folded at the
/// clock that settles all of them.
async fn world(days: &[u32]) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    for &day in days {
        compacted(&store, 0, hour(day, 5), hour(day, 5)).await;
    }
    let last = days.iter().max().expect("a day");
    fold_at(store.clone(), last_hour(*last), &[]).await;
    store
}

fn request() -> RollupPassRequest {
    RollupPassRequest {
        max_days: 10,
        start_day: None,
        max_bucket_lists: u64::MAX,
        min_compaction_inputs: 2,
        limits: RollupBuildLimits {
            max_part_bytes: 1 << 20,
            max_fetched_bytes: 1 << 30,
        },
        budget: Arc::new(MemoryBudget::new(1 << 28)),
        skip_ingest_lag_wait: false,
        default_retention_ns: None,
        skip_days: BTreeSet::new(),
    }
}

async fn view(now_ns: i64, catalog_head: u32, rollup: Option<u32>) -> compat::CompatView {
    let mut versions = BASELINE_CATALOG_VERSIONS.to_vec();
    versions[0].1 = catalog_head;
    versions.extend(rollup.map(|version| (compat::FAMILY_ROLLUP, version)));
    refreshed_compat_view(Arc::new(MemoryStore::new()), now_ns, Some(&versions)).await
}

/// One pass at the clock that has just sealed `sealed`, with the tier on.
async fn try_pass(
    store: Arc<dyn ObjectStoreBackend>,
    sealed: u32,
    request: &RollupPassRequest,
    ids: &dyn RngSource,
) -> Result<RollupPassReport, RollupPassError> {
    let now_ns = now_at_seal(sealed);
    let budget = Arc::clone(&request.budget);
    let done = Catalog::new(store, config(2))
        .expect("catalog")
        .with_compat_policy(Some(view(now_ns, 3, Some(1)).await))
        .build_rollups(&tenant(), now_ns, request, ids)
        .await;
    assert_eq!(budget.reserved(), 0, "the pass keeps no build charge");
    done
}

async fn pass(store: Arc<dyn ObjectStoreBackend>, sealed: u32, seed: u64) -> RollupPassReport {
    try_pass(store, sealed, &request(), &SeededRng::new(seed))
        .await
        .expect("pass")
}

async fn head_of(store: &MemoryStore) -> SnapshotHead {
    read_signal_head(store, Signal::Metrics).await
}

fn head_key() -> String {
    head_object_key(&tenant(), Signal::Metrics)
}

async fn put_head(store: &MemoryStore, bytes: Vec<u8>) {
    let put = store
        .put(&head_key(), bytes.into(), PutOptions::default())
        .await;
    put.expect("put HEAD");
}

/// The days HEAD names, after checking each against HEAD's own entries: its
/// digests and its stored parts. Empty when HEAD names no manifest.
async fn named(store: &MemoryStore) -> Vec<RollupDay> {
    let head = head_of(store).await;
    let Some(reference) = &head.rollups else {
        return Vec::new();
    };
    let manifest = crate::read_rollup_manifest(store, &tenant(), reference).await;
    let days = manifest.expect("the named manifest").days;
    let mut parts = Vec::new();
    for part_ref in &head.parts {
        let got = store.get(&part_ref.key, GetRange::Full).await.expect("get");
        let part = snapshot_format::decode_part(&got.data, &PartLimits::default());
        parts.push((part_ref, part.expect("part").entries));
    }
    for day in &days {
        let given = parts
            .iter()
            .map(|(part_ref, entries)| (*part_ref, &entries[..]));
        let sources = rollup_day_sources(day.day, given).expect("sources");
        for (hour, hashes) in sources.iter().enumerate() {
            let digest = rollup_coverage_digest(hashes).expect("ascending");
            assert_eq!(digest, day.coverage_digests[hour], "{} {hour}", day.day);
        }
        for part in &day.parts {
            let got = store.get(&part.key, GetRange::Full).await.expect("get");
            decode_rollup_part(&got.data).expect("a stored part");
        }
    }
    days
}

async fn named_days(store: &MemoryStore) -> Vec<u32> {
    named(store).await.iter().map(|day| day.day).collect()
}

async fn keys_with(store: &MemoryStore, suffix: &str) -> Vec<String> {
    let objects = list_all(store, "").await.expect("list");
    let keys = objects.into_iter().map(|object| object.key);
    keys.filter(|key| key.ends_with(suffix)).collect()
}

/// A stored erasure request over `[start, end)`.
async fn request_erasure(store: &MemoryStore, id: u128, window: (i64, i64)) {
    let request = erasure_request(id, window);
    let key = keys::erasure_request_key_for(&request).expect("key");
    let body = erasure::encode_request(&request);
    let options = PutOptions::create_if_absent();
    store.put(&key, body, options).await.expect("put");
}

fn erasure_request(id: u128, (start, end): (i64, i64)) -> ErasureRequest {
    ErasureRequest {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: signal::to_proto(Signal::Metrics) as i32,
        request_id: Uuid::from_u128(id).to_string(),
        created_unix_ns: 1,
        predicate: vec![ErasurePredicateMatcher {
            key: "user".to_string(),
            value: "u".to_string(),
        }],
        window_start_ns: start,
        window_end_ns: end,
        reason: String::new(),
    }
}

fn day_start_ns(day: u32) -> i64 {
    i64::from(hour(day, 0)) * NS_PER_HOUR
}

fn erasure_skip(id: u128) -> RollupDaySkip {
    RollupDaySkip::ErasureListed {
        request_id: Uuid::from_u128(id).to_string(),
    }
}

fn not_compacted(hour: u32, inputs: usize) -> RollupDaySkip {
    RollupDaySkip::NotCompacted {
        shard: 0,
        hour,
        inputs,
    }
}

/// The keys of the source objects HEAD names for ingest hour `hour`.
async fn source_keys(store: &MemoryStore, hour: u32) -> Vec<String> {
    let entries = collect_head_entries(store, &head_of(store).await).await;
    let of_hour = entries.iter().filter(|e| e.ingest_hour_bucket == hour);
    let hashes: Vec<String> = of_hour.map(|e| hex::encode(&e.content_hash[..8])).collect();
    let mut keys = keys_with(store, ".rseg").await;
    keys.retain(|key| hashes.iter().any(|hash| key.contains(hash)));
    keys
}

fn skips<const N: usize>(skipped: [(u32, RollupDaySkip); N]) -> BTreeMap<u32, RollupDaySkip> {
    skipped.into()
}

// ---- The gate -------------------------------------------------------------------

#[tokio::test]
async fn a_closed_gate_issues_no_request() {
    let store = world(&[DAY_A]).await;
    let before = store.get(&head_key(), GetRange::Full).await.expect("HEAD");
    let now_ns = now_at_seal(last_hour(DAY_A));
    let stale_since = now_ns - compat::COMPAT_VIEW_HORIZON_NS;
    let inactive = compat::RollupGateClosed::RollupInactive;
    let below = compat::RollupGateClosed::CatalogHeadBelow { active: 2 };
    let stale = compat::RollupGateClosed::Refused(compat::CompatRefusal::ViewStale {
        last_read_unix_ns: Some(stale_since),
        now_unix_ns: now_ns,
    });
    let no_record = refreshed_compat_view(Arc::new(MemoryStore::new()), now_ns, None).await;
    for (policy, expected) in [
        (None, compat::RollupGateClosed::NoPolicy),
        // The clock of this view stands where its last read was; the pass runs
        // at a later one.
        (Some(view(stale_since, 3, Some(1)).await), stale),
        (Some(view(now_ns, 3, Some(0)).await), inactive.clone()),
        // A record without an entry for the family, and no record at all.
        (Some(view(now_ns, 3, None).await), inactive.clone()),
        (Some(no_record), inactive.clone()),
        (Some(view(now_ns, 2, Some(1)).await), below),
        (Some(view(now_ns, 2, Some(0)).await), inactive),
    ] {
        let rig = Rig::new(&store);
        let report = Catalog::new(rig.clone(), config(1))
            .expect("catalog")
            .with_compat_policy(policy)
            .build_rollups(&tenant(), now_ns, &request(), &SeededRng::new(1))
            .await
            .expect("a closed gate is no error");
        assert_eq!(rig.requests(), 0, "{expected:?}");
        let only_the_reason = RollupPassReport {
            gate_closed: Some(expected),
            ..Default::default()
        };
        assert_eq!(report, only_the_reason);
    }
    let after = store.get(&head_key(), GetRange::Full).await.expect("HEAD");
    assert_eq!(after.version, before.version);
}

// ---- Which days -------------------------------------------------------------------

#[tokio::test]
async fn a_settled_day_is_built_and_named() {
    let store = world(&[DAY_A, DAY_B]).await;
    let report = pass(store.clone(), last_hour(DAY_B), 1).await;
    assert_eq!(report.considered, [DAY_A, DAY_B]);
    assert_eq!(report.built, [DAY_A, DAY_B]);
    assert_eq!(report.named, [DAY_A, DAY_B]);
    assert_eq!((report.head_writes, report.skipped.len()), (1, 0));
    assert_eq!(named_days(&store).await, [DAY_A, DAY_B]);

    let rig = Rig::new(&store);
    let again = pass(rig.clone(), last_hour(DAY_B), 2).await;
    assert_eq!(rig.count(Op::Put, ""), 0);
    assert_eq!(rig.count(Op::Get, "/HEAD"), 1);
    let idle = RollupPassReport {
        cost: again.cost,
        ..Default::default()
    };
    assert_eq!(again, idle);
}

/// The build runs on another thread, where the task-local that picks the fold's
/// handle is not set (ADR-5559 decision 1).
#[tokio::test]
async fn every_request_of_a_pass_goes_through_the_fold_handle() {
    let store = world(&[DAY_A]).await;
    let (query, fold) = (Rig::new(&store), Rig::new(&store));
    let now_ns = now_at_seal(last_hour(DAY_A));
    let report = Catalog::new(query.clone(), config(2))
        .expect("catalog")
        .with_fold_store(fold.clone())
        .with_compat_policy(Some(view(now_ns, 3, Some(1)).await))
        .build_rollups(&tenant(), now_ns, &request(), &SeededRng::new(1))
        .await
        .expect("pass");
    assert_eq!(report.named, [DAY_A]);
    assert!(
        fold.count(Op::Get, ".rseg") > 0,
        "the build read its source"
    );
    assert_eq!(query.requests(), 0);
}

#[tokio::test]
async fn the_day_limit_takes_the_oldest_first() {
    let store = world(&[DAY_A, DAY_B, DAY_C]).await;
    let limited = RollupPassRequest {
        max_days: 1,
        skip_days: BTreeSet::from([DAY_A]),
        ..request()
    };
    let rig = Rig::new(&store);
    let report = try_pass(rig.clone(), last_hour(DAY_C), &limited, &SeededRng::new(1)).await;
    let report = report.expect("pass");
    assert_eq!(report.considered, [DAY_A, DAY_B, DAY_C]);
    assert_eq!(report.built, [DAY_B]);
    let left = skips([
        (DAY_A, RollupDaySkip::Excluded),
        (DAY_C, RollupDaySkip::OverLimit),
    ]);
    assert_eq!(report.skipped, left);
    assert_eq!(report.next_start_day, Some(DAY_C));
    assert_eq!(report.cost.bucket_lists.requests, 1, "of day B alone");
    assert_eq!(rig.count(Op::List, "/c/"), 1);
    assert_eq!(named_days(&store).await, [DAY_B]);
}

/// Each rule of the choice alone, and what the override changes.
#[tokio::test]
async fn a_day_is_not_built_before_it_is_settled() {
    async fn both(store: &Arc<MemoryStore>, sealed: u32) -> [Option<RollupDaySkip>; 2] {
        let mut out = Vec::new();
        for skip_ingest_lag_wait in [false, true] {
            // A copy, so the first pass leaves the second one its work.
            let copy = Arc::new(MemoryStore::new());
            for object in list_all(store.as_ref(), "").await.expect("list") {
                let got = store.get(&object.key, GetRange::Full).await.expect("get");
                let options = PutOptions::default();
                copy.put(&object.key, got.data, options).await.expect("put");
            }
            let request = RollupPassRequest {
                skip_ingest_lag_wait,
                ..request()
            };
            let report = try_pass(copy.clone(), sealed, &request, &SeededRng::new(1)).await;
            let mut report = report.expect("pass");
            let reason = report.skipped.remove(&DAY_A);
            let built = if reason.is_some() {
                vec![]
            } else {
                vec![DAY_A]
            };
            assert_eq!(report.considered, [DAY_A]);
            assert_eq!(report.built, built);
            assert_eq!(named_days(&copy).await, built);
            out.push(reason);
        }
        out.try_into().expect("two")
    }
    let one_source = |event_hour| async move {
        let store = Arc::new(MemoryStore::new());
        compacted(&store, 0, hour(DAY_A, 5), event_hour).await;
        store
    };

    // The lag. The day is over and its last hour sealed, but a sample of it can
    // still come in through `last_hour`.
    let needed = last_hour(DAY_A);
    for sealed in [hour(DAY_B, 0), needed - 1] {
        let store = one_source(hour(DAY_A, 5)).await;
        fold_at(store.clone(), sealed, &[]).await;
        let waits = RollupDaySkip::NotSealed {
            needed,
            sealed: Some(sealed),
        };
        assert_eq!(both(&store, sealed).await, [Some(waits), None]);
    }
    let store = one_source(hour(DAY_A, 5)).await;
    fold_at(store.clone(), needed, &[]).await;
    assert_eq!(both(&store, needed).await, [None, None]);

    // An hour sealed by assertion is held open: the margin has not reached it.
    let store = one_source(hour(DAY_A, 5)).await;
    let source = hour(DAY_A, 5);
    Catalog::new(store.clone(), config(1))
        .expect("catalog")
        .fold_with_seal_through(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_at_seal(source - 1),
            &[],
            None,
            &RefoldRequest::new(),
            Some(source),
        )
        .await
        .expect("fold");
    assert_eq!(head_of(&store).await.watermark_hour, source);
    let open = |needed| {
        Some(RollupDaySkip::NotSealed {
            needed,
            sealed: Some(source - 1),
        })
    };
    assert_eq!(both(&store, source - 1).await, [open(needed), open(source)]);

    // No compaction record.
    let store = Arc::new(MemoryStore::new());
    uncompacted(&store, 1, source, source).await;
    uncompacted(&store, 2, source, source).await;
    fold_at(store.clone(), needed, &[]).await;
    let raw = not_compacted(source, 2);
    assert_eq!(both(&store, needed).await, [Some(raw.clone()), Some(raw)]);

    // A listed erasure request.
    let store = world(&[DAY_A]).await;
    request_erasure(&store, 9, (day_start_ns(DAY_B), day_start_ns(DAY_B) + 1)).await;
    let listed = erasure_skip(9);
    let refused = [Some(listed.clone()), Some(listed)];
    assert_eq!(both(&store, needed).await, refused);

    // A tombstone no fold has taken up.
    let store = world(&[DAY_A]).await;
    publish_tombstone(&store, 0, source).await;
    let retired = RollupDaySkip::Tombstoned {
        shard: 0,
        hour: source,
    };
    let refused = [Some(retired.clone()), Some(retired)];
    assert_eq!(both(&store, needed).await, refused);
}

/// `on_time` and `late` commit records, stamped by the store just before and at
/// the end of what the compactor's fence takes, are in the bucket when the fold
/// runs; `unfolded` more on-time ones land after it.
async fn uncompacted_bucket(on_time: u64, late: u64, unfolded: u64) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    let source = hour(DAY_A, 5);
    let config = config(1);
    let seal_ns = i64::from(source + 1) * NS_PER_HOUR
        + config.max_flush_lifetime_ns
        + config.clock_skew_allowance_ns;
    let cutoff_ms = u64::try_from(seal_ns / 1_000_000).expect("after 1970");
    let write = |stamp_ms: u64, seqs: std::ops::Range<u64>| {
        let store = Arc::clone(&store);
        async move {
            store.set_clock_ms(stamp_ms);
            for seq in seqs {
                uncompacted(&store, 1 + seq, source, source).await;
            }
        }
    };
    write(cutoff_ms - 1, 0..on_time).await;
    write(cutoff_ms, 10..10 + late).await;
    fold_at(store.clone(), last_hour(DAY_A), &[]).await;
    write(cutoff_ms - 1, 20..20 + unfolded).await;
    store
}

/// A bucket without a compaction record is settled when the compactor's plan
/// would hold fewer inputs than its minimum. The count is of the listing, where
/// HEAD can hold fewer records or late ones.
#[tokio::test]
async fn a_bucket_too_small_to_compact_is_settled() {
    let source = hour(DAY_A, 5);
    for ((on_time, late, unfolded), min_compaction_inputs, inputs) in [
        ((1, 0, 0), 2, None),
        ((2, 0, 0), 2, Some(2)),
        ((2, 0, 0), 3, None),
        ((1, 0, 0), 1, Some(1)),
        // HEAD holds one record and the bucket two.
        ((1, 0, 1), 2, Some(2)),
        // HEAD holds three records and compaction takes one.
        ((1, 2, 0), 2, None),
        ((2, 1, 0), 2, Some(2)),
        ((0, 2, 0), 2, None),
    ] {
        let store = uncompacted_bucket(on_time, late, unfolded).await;
        let request = RollupPassRequest {
            min_compaction_inputs,
            ..request()
        };
        let report = try_pass(
            store.clone(),
            last_hour(DAY_A),
            &request,
            &SeededRng::new(1),
        )
        .await
        .expect("pass");
        let case = format!("{on_time} {late} {unfolded} {min_compaction_inputs}");
        let refused = inputs.map(|inputs| (DAY_A, not_compacted(source, inputs)));
        assert_eq!(report.skipped, refused.into_iter().collect(), "{case}");
        let named = if inputs.is_none() {
            vec![DAY_A]
        } else {
            vec![]
        };
        assert_eq!(named_days(&store).await, named, "{case}");
        assert_eq!(report.cost.bucket_lists.requests, 1);
    }
}

/// HEAD names a source in the bucket and the bucket lists nothing.
#[tokio::test]
async fn a_bucket_that_lists_no_record_is_not_settled() {
    let store = uncompacted_bucket(1, 0, 0).await;
    for key in keys_with(&store, ".cmt").await {
        store.delete(&key).await.expect("delete");
    }
    let report = pass(store.clone(), last_hour(DAY_A), 1).await;
    let gone = not_compacted(hour(DAY_A, 5), 0);
    assert_eq!(report.skipped, skips([(DAY_A, gone)]));
    assert_eq!(report.cost.source_gets.requests, 0);
}

/// Three buckets, of which only the middle or only the last one is not settled.
#[tokio::test]
async fn one_unsettled_bucket_of_several_keeps_the_day_raw() {
    let hours = [3, 5, 9].map(|at| hour(DAY_A, at));
    for (at, tombstone) in [(1, false), (2, false), (1, true), (2, true)] {
        let store = Arc::new(MemoryStore::new());
        for (index, &source) in hours.iter().enumerate() {
            if index == at && !tombstone {
                uncompacted(&store, 1, source, source).await;
                uncompacted(&store, 2, source, source).await;
            } else {
                compacted(&store, 0, source, source).await;
            }
        }
        fold_at(store.clone(), last_hour(DAY_A), &[]).await;
        let reason = if tombstone {
            publish_tombstone(&store, 0, hours[at]).await;
            let hour = hours[at];
            RollupDaySkip::Tombstoned { shard: 0, hour }
        } else {
            not_compacted(hours[at], 2)
        };
        let rig = Rig::new(&store);
        let report = pass(rig.clone(), last_hour(DAY_A), 1).await;
        assert_eq!(report.skipped, skips([(DAY_A, reason)]));
        assert_eq!(report.built, Vec::<u32>::new());
        assert_eq!(named_days(&store).await, Vec::<u32>::new());
        // The listing ends at the unsettled bucket.
        assert_eq!(rig.count(Op::List, "/c/"), at as u64 + 1);
    }
}

/// Day A is refused by the last rule and the limit is one day. The bucket at
/// hour 0 of day B holds a source of A and one of B.
#[tokio::test]
async fn a_refused_day_does_not_count_and_a_shared_bucket_is_listed_once() {
    let store = Arc::new(MemoryStore::new());
    let shared = hour(DAY_B, 0);
    uncompacted(&store, 1, hour(DAY_A, 5), hour(DAY_A, 5)).await;
    uncompacted(&store, 2, hour(DAY_A, 5), hour(DAY_A, 5)).await;
    compacted(&store, 0, shared, hour(DAY_A, 23)).await;
    uncompacted(&store, 3, shared, shared).await;
    compacted(&store, 0, hour(DAY_C, 5), hour(DAY_C, 5)).await;
    fold_at(store.clone(), last_hour(DAY_C), &[]).await;
    let one = RollupPassRequest {
        max_days: 1,
        ..request()
    };
    let rig = Rig::new(&store);
    let report = try_pass(rig.clone(), last_hour(DAY_C), &one, &SeededRng::new(1)).await;
    let report = report.expect("pass");
    assert_eq!(report.built, [DAY_B]);
    let left = skips([
        (DAY_A, not_compacted(hour(DAY_A, 5), 2)),
        (DAY_C, RollupDaySkip::OverLimit),
    ]);
    assert_eq!(report.skipped, left);
    assert_eq!(report.next_start_day, Some(DAY_C));
    assert_eq!(
        rig.count(Op::List, "/c/"),
        2,
        "one of A, and the shared one"
    );

    // Both days settled, and three buckets between them with the shared one.
    let store = Arc::new(MemoryStore::new());
    compacted(&store, 0, hour(DAY_A, 5), hour(DAY_A, 5)).await;
    compacted(&store, 0, shared, hour(DAY_A, 23)).await;
    uncompacted(&store, 3, shared, shared).await;
    compacted(&store, 0, hour(DAY_B, 5), hour(DAY_B, 5)).await;
    fold_at(store.clone(), last_hour(DAY_B), &[]).await;
    let rig = Rig::new(&store);
    let report = pass(rig.clone(), last_hour(DAY_B), 1).await;
    assert_eq!(report.named, [DAY_A, DAY_B]);
    assert_eq!(rig.count(Op::List, "/c/"), 3);
    assert_eq!(report.cost.bucket_lists.requests, 3);

    // A bucket already found unsettled refuses the next day without a LIST.
    let store = Arc::new(MemoryStore::new());
    compacted(&store, 0, shared, hour(DAY_A, 23)).await;
    uncompacted(&store, 2, shared, shared).await;
    // Day B's first bucket, listed before the shared one.
    compacted(&store, 0, shared - 1, shared).await;
    fold_at(store.clone(), last_hour(DAY_B), &[]).await;
    publish_tombstone(&store, 0, shared).await;
    let rig = Rig::new(&store);
    let report = pass(rig.clone(), last_hour(DAY_B), 1).await;
    let retired = RollupDaySkip::Tombstoned {
        shard: 0,
        hour: shared,
    };
    let both = skips([(DAY_A, retired.clone()), (DAY_B, retired)]);
    assert_eq!(report.skipped, both);
    assert_eq!(rig.count(Op::List, "/c/"), 1);
}

/// Day A's source is corrupt, so its build fails in every pass.
#[tokio::test]
async fn a_day_that_always_fails_does_not_keep_the_others_from_being_named() {
    let day_d = DAY_C + 1;
    let store = world(&[DAY_A, DAY_B, DAY_C, day_d]).await;
    let bad = source_keys(&store, hour(DAY_A, 5)).await.remove(0);
    let garbage = Bytes::from_static(b"not a segment");
    let put = store.put(&bad, garbage, PutOptions::default()).await;
    put.expect("put");
    let mut start_day = None;
    let mut next = Vec::new();
    for seed in 0..5 {
        let one = RollupPassRequest {
            max_days: 1,
            start_day,
            ..request()
        };
        let report = try_pass(store.clone(), last_hour(day_d), &one, &SeededRng::new(seed)).await;
        start_day = report.expect("pass").next_start_day;
        next.push(start_day);
    }
    assert_eq!(named_days(&store).await, [DAY_B, DAY_C, day_d]);
    let days = [Some(DAY_B), Some(DAY_C), Some(day_d), Some(DAY_A), None];
    assert_eq!(next, days);
}

/// Three buckets a day.
#[tokio::test]
async fn the_list_limit_cuts_a_day_off_and_the_next_pass_starts_there() {
    let store = Arc::new(MemoryStore::new());
    for day in [DAY_A, DAY_B, DAY_C] {
        for at in [3, 5, 9] {
            compacted(&store, 0, hour(day, at), hour(day, at)).await;
        }
    }
    fold_at(store.clone(), last_hour(DAY_C), &[]).await;
    let cut = RollupDaySkip::ListLimit;
    // The first day may pass the limit. The second one is cut off before its
    // second bucket, or before its first. The start past every day is the oldest.
    let passes = [
        (
            4,
            None,
            4,
            DAY_A,
            skips([(DAY_B, cut.clone()), (DAY_C, cut.clone())]),
            Some(DAY_B),
        ),
        (0, Some(DAY_B), 3, DAY_B, skips([(DAY_C, cut)]), Some(DAY_C)),
        (3, Some(DAY_C + 1), 3, DAY_C, skips([]), None),
    ];
    for (seed, pass) in (1..).zip(passes) {
        let (max_bucket_lists, start_day, lists, built, skipped, next) = pass;
        let limited = RollupPassRequest {
            max_bucket_lists,
            start_day,
            ..request()
        };
        let rig = Rig::new(&store);
        let report = try_pass(
            rig.clone(),
            last_hour(DAY_C),
            &limited,
            &SeededRng::new(seed),
        )
        .await;
        let report = report.expect("pass");
        assert_eq!(rig.count(Op::List, "/c/"), lists);
        assert_eq!(report.cost.bucket_lists.requests, lists);
        assert_eq!((report.built, report.skipped), (vec![built], skipped));
        assert_eq!(report.next_start_day, next);
    }
    assert_eq!(named_days(&store).await, [DAY_A, DAY_B, DAY_C]);
}

/// The LISTs of a pass over 365 days, all named already or none settled.
#[tokio::test]
async fn the_lists_of_a_pass_over_a_year_are_exact() {
    const DAYS: u32 = 365;
    let days: Vec<u32> = (DAY_A..DAY_A + DAYS).collect();
    let sealed = last_hour(DAY_A + DAYS - 1);
    let store = world(&days).await;
    let all = RollupPassRequest {
        max_days: 365,
        ..request()
    };
    let report = try_pass(store.clone(), sealed, &all, &SeededRng::new(1)).await;
    assert_eq!(report.expect("pass").named, days);
    let rig = Rig::new(&store);
    let report = pass(rig.clone(), sealed, 2).await;
    assert_eq!(report.considered, Vec::<u32>::new());
    assert_eq!(rig.count(Op::List, ""), 1, "one page of idx/");
    assert_eq!(rig.count(Op::List, "/idx/"), 1);

    let store = Arc::new(MemoryStore::new());
    for &day in &days {
        for seq in [1, 2] {
            let seq = u64::from(day) * 10 + seq;
            uncompacted(&store, seq, hour(day, 5), hour(day, 5)).await;
        }
        compacted(&store, 0, hour(day, 9), hour(day, 9)).await;
    }
    fold_at(store.clone(), sealed, &[]).await;
    for (max_bucket_lists, lists, next) in [(u64::MAX, 365, None), (100, 100, Some(DAY_A + 100))] {
        let limited = RollupPassRequest {
            max_bucket_lists,
            ..request()
        };
        let rig = Rig::new(&store);
        let report = try_pass(rig.clone(), sealed, &limited, &SeededRng::new(1)).await;
        let report = report.expect("pass");
        assert_eq!(
            (report.considered.len(), report.next_start_day),
            (365, next)
        );
        assert_eq!(rig.count(Op::List, "/c/"), lists);
        assert_eq!(rig.count(Op::List, ""), lists + 1, "and one of del/");
    }
}

/// The days of one entry are those [`rollup_day_sources`] finds it a source of.
#[test]
fn a_source_belongs_to_the_days_its_event_bounds_reach() {
    let (start, end) = (day_start_ns(DAY_A), day_start_ns(DAY_B));
    for (min, max, days) in [
        // A sample at midnight belongs to the day it ends.
        (start, start, vec![DAY_A - 1]),
        (start + 1, start + 1, vec![DAY_A]),
        (end, end, vec![DAY_A]),
        (end + 1, end + 1, vec![DAY_B]),
        (start, end, vec![DAY_A - 1, DAY_A]),
        (start + 1, end, vec![DAY_A]),
        (end, end + 1, vec![DAY_A, DAY_B]),
        (start + 1, day_start_ns(DAY_C), vec![DAY_A, DAY_B]),
        // Before 1970, and across it.
        (-5, -1, vec![]),
        (-5, 0, vec![]),
        (-5, 1, vec![0]),
        (i64::MIN, day_start_ns(1) + 1, vec![0, 1]),
        (0, 0, vec![]),
    ] {
        let entry = SnapshotEntry {
            shard: 3,
            ingest_hour_bucket: hour(DAY_A, 7),
            content_hash: vec![7; 32],
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            ..Default::default()
        };
        let part_ref = SnapshotPartRef::default();
        let entries = [entry];
        let parts = [(&part_ref, &entries[..])];
        let buckets = source_buckets(&parts);
        assert_eq!(
            buckets.keys().copied().collect::<Vec<_>>(),
            days,
            "{min}..{max}"
        );
        for (_, buckets) in buckets {
            assert_eq!(buckets.0, BTreeSet::from([(3, hour(DAY_A, 7))]));
        }
        for day in [0, 1, DAY_A - 1, DAY_A, DAY_B, DAY_C] {
            let hours = rollup_day_sources(day, parts).expect("sources");
            let source = hours.iter().any(|hour| !hour.is_empty());
            assert_eq!(source, days.contains(&day), "{min}..{max} on {day}");
        }
    }
}

/// The window's start is inclusive, its end exclusive, zero is unset, and the
/// day is `(midnight, next midnight]`.
#[test]
fn a_request_overlaps_the_days_its_window_reaches() {
    let (start, end) = (day_start_ns(DAY_A), day_start_ns(DAY_B));
    for (from, to, overlaps) in [
        (0, 0, true),
        (end, 0, true),
        (end + 1, 0, false),
        (0, start + 2, true),
        (0, start + 1, false),
        (end, end + 1, true),
        (end + 1, end + 2, false),
        (start, start + 1, false),
        (start + 1, start + 2, true),
    ] {
        let request = erasure_request(1, (from, to));
        assert_eq!(
            request_overlaps_day(&request, DAY_A),
            overlaps,
            "{from}..{to}"
        );
    }
}

#[tokio::test]
async fn a_listed_request_with_a_done_still_blocks_its_day() {
    let store = world(&[DAY_A, DAY_B]).await;
    request_erasure(&store, 7, (day_start_ns(DAY_A) + 1, day_start_ns(DAY_B))).await;
    let id = Uuid::from_u128(7);
    let done = keys::erasure_completion_key(&tenant(), Signal::Metrics, id).expect("key");
    let options = PutOptions::create_if_absent();
    let put = store.put(&done, Bytes::from_static(b"done"), options).await;
    put.expect("put .done");
    let report = pass(store.clone(), last_hour(DAY_B), 1).await;
    assert_eq!(report.skipped, skips([(DAY_A, erasure_skip(7))]));
    assert_eq!(named_days(&store).await, [DAY_B]);

    // The sweep deletes the request and keeps the `.done`.
    let request_key = keys::erasure_request_key(&tenant(), Signal::Metrics, id).expect("key");
    store.delete(&request_key).await.expect("delete");
    let report = pass(store.clone(), last_hour(DAY_B), 2).await;
    assert_eq!(report.named, [DAY_A]);
    assert_eq!(named_days(&store).await, [DAY_A, DAY_B]);
}

// ---- Naming -----------------------------------------------------------------------

#[tokio::test]
async fn a_request_acknowledged_between_the_build_and_the_naming_drops_the_day() {
    let store = world(&[DAY_A, DAY_B]).await;
    let rig = Rig::new(&store);
    let window = (day_start_ns(DAY_A) + 1, day_start_ns(DAY_A) + 2);
    let acknowledged = Arc::clone(&store);
    // Day A is stored already and day B is about to be.
    rig.before(Op::Put, ".rday", 2, move || async move {
        request_erasure(&acknowledged, 3, window).await;
    });
    let report = pass(rig.clone(), last_hour(DAY_B), 1).await;
    assert_eq!(rig.hooks_left(), 0);
    assert_eq!(report.built, [DAY_A, DAY_B]);
    assert_eq!(report.named, [DAY_B]);
    assert_eq!(report.skipped, skips([(DAY_A, erasure_skip(3))]));
    assert_eq!(named_days(&store).await, [DAY_B]);
}

/// Days A and C are listed and B is built. Before B's naming CAS a fold takes
/// up a late record in one hour of A and in one of B.
#[tokio::test]
async fn naming_recomputes_every_day_against_the_head_it_writes() {
    let store = world(&[DAY_A, DAY_B, DAY_C]).await;
    let without_b = RollupPassRequest {
        skip_days: BTreeSet::from([DAY_B]),
        ..request()
    };
    let sealed = last_hour(DAY_C);
    let first = try_pass(store.clone(), sealed, &without_b, &SeededRng::new(1)).await;
    assert_eq!(first.expect("pass").named, [DAY_A, DAY_C]);

    let rig = Rig::new(&store);
    let folding = Arc::clone(&store);
    rig.before(Op::Put, "/HEAD", 1, move || async move {
        let (a, b) = (hour(DAY_A, 5), hour(DAY_B, 5));
        uncompacted(&folding, 11, a, hour(DAY_A, 7)).await;
        uncompacted(&folding, 12, b, hour(DAY_B, 7)).await;
        fold_at(folding.clone(), sealed, &[a, b]).await;
        assert_eq!(named_days(&folding).await, [DAY_C], "the fold drops A");
    });
    let report = pass(rig.clone(), sealed, 2).await;
    assert_eq!(rig.hooks_left(), 0);
    assert_eq!(report.built, [DAY_B]);
    assert_eq!(report.named, Vec::<u32>::new());
    assert_eq!(
        report.skipped,
        skips([(DAY_B, RollupDaySkip::SourcesChanged)])
    );
    assert_eq!(rig.count(Op::Put, "/HEAD"), 1, "the lost CAS and no other");
    assert_eq!(report.head_writes, 0);
    assert_eq!(report.cost.source_gets.requests, 1, "B is built once");
    assert_eq!(named_days(&store).await, [DAY_C]);
}

/// A fold of an hour that touches no day lands while the pass builds, so the
/// HEAD it read first is not the one it replaces.
#[tokio::test]
async fn naming_changes_only_the_reference_the_writer_id_and_the_version() {
    let store = world(&[DAY_A]).await;
    let first = head_of(&store).await;
    let rig = Rig::new(&store);
    let folding = Arc::clone(&store);
    rig.before(Op::Put, ".rday", 1, move || async move {
        let next = last_hour(DAY_A) + 1;
        compacted(&folding, 0, next, hour(DAY_C, 1)).await;
        fold_at(folding.clone(), next, &[]).await;
    });
    let replaced = Arc::new(parking_lot::Mutex::new(None));
    let (reading, slot) = (Arc::clone(&store), Arc::clone(&replaced));
    rig.before(Op::Put, "/HEAD", 1, move || async move {
        let head = head_of(&reading).await;
        *slot.lock() = Some(head);
    });
    let report = pass(rig.clone(), last_hour(DAY_A), 5).await;
    assert_eq!((report.head_writes, rig.hooks_left()), (1, 0));
    let replaced = replaced.lock().take().expect("the HEAD it replaced");
    assert_ne!(replaced.watermark_hour, first.watermark_hour);
    assert_ne!(replaced.parts, first.parts);

    let written = head_of(&store).await;
    assert!(replaced.rollups.is_none() && written.rollups.is_some());
    assert_eq!(written.format_version, HEAD_FORMAT_VERSION_3);
    assert_eq!(written.folder_id, SeededRng::new(5).new_uuid().as_bytes());
    let expected = SnapshotHead {
        rollups: written.rollups.clone(),
        folder_id: written.folder_id.clone(),
        format_version: written.format_version,
        ..replaced
    };
    assert_eq!(written, expected);
    assert_eq!(named_days(&store).await, [DAY_A]);
}

/// Over a store whose versions follow the content: the day is named, unnamed
/// because its part is gone, and named again from the same bytes.
#[tokio::test]
async fn no_naming_write_restores_an_earlier_head() {
    let store = world(&[DAY_A]).await;
    let rig = Rig::by_content(&store);
    let ids = SeededRng::new(1);
    let version = || async {
        let got = rig.get(&head_key(), GetRange::Full).await;
        got.expect("HEAD").version
    };
    let mut versions = vec![version().await];
    let mut manifests = Vec::new();
    for days in [&[DAY_A][..], &[], &[DAY_A]] {
        let report = try_pass(rig.clone(), last_hour(DAY_A), &request(), &ids).await;
        let report = report.expect("pass");
        assert_eq!(report.head_writes, 1);
        assert_eq!(named_days(&store).await, days);
        versions.push(version().await);
        manifests.push(head_of(&store).await.rollups);
        for key in keys_with(&store, ".rday").await {
            store.delete(&key).await.expect("delete");
        }
    }
    assert_eq!(manifests[0], manifests[2], "the same manifest again");
    let distinct: HashSet<&String> = versions.iter().map(|version| &version.0).collect();
    assert_eq!(distinct.len(), versions.len(), "{versions:?}");
}

#[tokio::test]
async fn an_id_handed_out_twice_is_refused() {
    struct OneId(Uuid);
    impl RngSource for OneId {
        fn jitter_ms(&self, _: u64) -> u64 {
            0
        }
        fn new_uuid(&self) -> Uuid {
            self.0
        }
    }
    let lost = Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
        .with_key_contains("/HEAD")
        .with_occurrence(Occurrence::Nth(1));
    let store = world(&[DAY_A]).await;
    let rig = Rig::faulty(&store, FaultPlan::empty().with_rule(lost));
    let id = Uuid::from_u128(4);
    let refused = |result: Result<RollupPassReport, RollupPassError>| {
        let failure = result.expect_err("a repeated id").failure;
        assert!(
            matches!(failure, RollupPassFailure::RepeatedWriterId { id: of } if of == id),
            "{failure:?}"
        );
    };
    let sealed = last_hour(DAY_A);
    refused(try_pass(rig.clone(), sealed, &request(), &OneId(id)).await);
    let kind = FaultKind::FailedConditionalWrite;
    assert_eq!(rig.faults.fault_count(Op::Put, kind), 1);
    assert_eq!(rig.count(Op::Put, "/HEAD"), 1);

    // The id HEAD carries.
    let mut head = head_of(&store).await;
    head.folder_id = id.as_bytes().to_vec();
    let bytes = snapshot_format::encode_head(&head).expect("encode");
    put_head(&store, bytes).await;
    refused(try_pass(store.clone(), sealed, &request(), &OneId(id)).await);
    assert_eq!(named_days(&store).await, Vec::<u32>::new());
}

#[tokio::test]
async fn a_pass_that_loses_every_cas_gives_up() {
    let lost = Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite).with_key_contains("/HEAD");
    let store = world(&[DAY_A]).await;
    let rig = Rig::faulty(&store, FaultPlan::empty().with_rule(lost));
    let sealed = last_hour(DAY_A);
    let error = try_pass(rig.clone(), sealed, &request(), &SeededRng::new(1)).await;
    let error = error.expect_err("no CAS wins");
    assert!(matches!(
        error.failure,
        RollupPassFailure::CasRetriesExhausted { attempts: 8 }
    ));
    let kind = FaultKind::FailedConditionalWrite;
    assert_eq!(rig.faults.fault_count(Op::Put, kind), 8);
    let cost = error.report.cost;
    assert_eq!(cost.head_puts.requests, 8);
    assert_eq!(
        cost.erasure_lists.requests, 9,
        "one more to choose the days"
    );
    assert_eq!(cost.source_gets.requests, 1);
    assert_eq!(cost.snapshot_part_gets.requests, 1);
    assert_eq!(
        (error.report.built, error.report.named),
        (vec![DAY_A], vec![])
    );
}

#[tokio::test]
async fn a_naming_write_whose_response_was_lost_is_not_counted_and_not_repeated() {
    let store = world(&[DAY_A]).await;
    let rig = Rig::new(&store);
    rig.lose_head_response.store(true, Ordering::SeqCst);
    let report = pass(rig.clone(), last_hour(DAY_A), 1).await;
    assert_eq!(report.named, [DAY_A]);
    assert_eq!((report.head_writes, report.cost.head_puts.requests), (0, 1));
    assert_eq!(rig.count(Op::Put, "/HEAD"), 1);
    assert_eq!(named_days(&store).await, [DAY_A]);
}

// ---- With the fold ------------------------------------------------------------------

#[tokio::test]
async fn a_fold_after_the_naming_write_carries_the_manifest() {
    let store = world(&[DAY_A]).await;
    pass(store.clone(), last_hour(DAY_A), 1).await;
    let named_by_the_pass = head_of(&store).await.rollups;
    let next = last_hour(DAY_A) + 1;
    compacted(&store, 0, next, hour(DAY_C, 1)).await;
    assert!(!fold_at(store.clone(), next, &[]).await.no_op);
    let head = head_of(&store).await;
    assert_eq!(head.watermark_hour, next);
    assert_eq!(head.rollups, named_by_the_pass);
    assert_eq!(named_days(&store).await, [DAY_A]);
}

/// With `catalog-head` at 3 and `rollup` at 0 a fold carries the manifest an
/// earlier pass named, and no further day is built.
#[tokio::test]
async fn at_catalog_head_3_and_rollup_0_a_named_manifest_is_carried_and_nothing_built() {
    let store = world(&[DAY_A, DAY_B]).await;
    let first = RollupPassRequest {
        max_days: 1,
        ..request()
    };
    let sealed = last_hour(DAY_B);
    let report = try_pass(store.clone(), sealed, &first, &SeededRng::new(1)).await;
    assert_eq!(report.expect("pass").named, [DAY_A]);

    let next = sealed + 1;
    compacted(&store, 0, next, hour(DAY_C, 1)).await;
    let now_ns = now_at_seal(next);
    let catalog = |store: Arc<dyn ObjectStoreBackend>, view| {
        let catalog = Catalog::new(store, config(2)).expect("catalog");
        catalog.with_compat_policy(Some(view))
    };
    let rollup_off = view(now_ns, 3, Some(0)).await;
    let folded = catalog(store.clone(), rollup_off.clone())
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await;
    assert!(!folded.expect("fold").no_op);
    let head = head_of(&store).await;
    assert_eq!(head.watermark_hour, next);
    assert_eq!(head.format_version, HEAD_FORMAT_VERSION_3);
    assert_eq!(named_days(&store).await, [DAY_A]);

    let rig = Rig::new(&store);
    let report = catalog(rig.clone(), rollup_off)
        .build_rollups(&tenant(), now_ns, &request(), &SeededRng::new(2))
        .await
        .expect("pass");
    let inactive = Some(compat::RollupGateClosed::RollupInactive);
    assert_eq!((report.gate_closed, rig.requests()), (inactive, 0));

    let report = pass(store.clone(), next, 3).await;
    assert_eq!(report.named, [DAY_B], "DAY_B was there to build");
}

/// The day has sources in two ingest hours and retention reaches the first.
#[tokio::test]
async fn a_retired_source_bucket_drops_the_day_and_never_rebuilds() {
    let store = Arc::new(MemoryStore::new());
    let (first, second) = (hour(DAY_A, 5), hour(DAY_A, 9));
    compacted(&store, 0, first, first).await;
    compacted(&store, 0, second, second).await;
    let sealed = last_hour(DAY_A);
    fold_at(store.clone(), sealed, &[]).await;
    // The tombstone's hour is past the retention at the clock of the pass.
    let retention_ns = now_at_seal(sealed) - i64::from(first + 1) * NS_PER_HOUR;
    let retained = RollupPassRequest {
        default_retention_ns: Some(retention_ns),
        ..request()
    };
    pass(store.clone(), sealed, 1).await;
    assert_eq!(named_days(&store).await, [DAY_A]);

    publish_tombstone(&store, 0, first).await;
    fold_at(store.clone(), sealed, &[first]).await;
    assert_eq!(named_days(&store).await, Vec::<u32>::new());
    for seed in 2..5 {
        let rig = Rig::new(&store);
        let report = try_pass(rig.clone(), sealed, &retained, &SeededRng::new(seed)).await;
        let report = report.expect("pass");
        assert_eq!(report.considered, [DAY_A], "the second hour is a source");
        let passed = skips([(DAY_A, RollupDaySkip::RetentionPassed)]);
        assert_eq!(report.skipped, passed);
        assert_eq!(rig.count(Op::Put, ""), 0);
        assert_eq!(rig.count(Op::List, ""), 0);
        fold_at(store.clone(), sealed + seed as u32, &[]).await;
    }

    // One hour less of clock against the same retention, and nothing of the day
    // can be retired: only the day's first hour decides.
    let kept = RollupPassRequest {
        default_retention_ns: Some(now_at_seal(sealed) - day_start_ns(DAY_A)),
        ..request()
    };
    let report = try_pass(store.clone(), sealed, &kept, &SeededRng::new(9)).await;
    assert_eq!(report.expect("pass").skipped, BTreeMap::new());
}

/// A sample five minutes into the day came in through the last ingest hour of
/// the day before. Retention takes that bucket 55 minutes before it can take one
/// of the day's own hours, and HEAD then shows the day without a trace of it.
#[tokio::test]
async fn a_day_past_the_retention_of_its_first_instant_is_not_named_again() {
    const MINUTE_NS: i64 = NS_PER_HOUR / 60;
    let store = Arc::new(MemoryStore::new());
    let early = hour(DAY_A, 0) - 1;
    let skewed_ns = day_start_ns(DAY_A) + 5 * MINUTE_NS;
    publish_real_compaction(&store, COMPACTOR, 0, early, skewed_ns, &["m"]).await;
    compacted(&store, 0, hour(DAY_A, 5), hour(DAY_A, 5)).await;
    let sealed = last_hour(DAY_A);
    fold_at(store.clone(), sealed, &[]).await;
    let retained = |past_midnight_ns: i64| RollupPassRequest {
        default_retention_ns: Some(now_at_seal(sealed) - day_start_ns(DAY_A) - past_midnight_ns),
        ..request()
    };
    let run = |store: Arc<MemoryStore>, past_ns: i64| async move {
        let request = retained(past_ns);
        let report = try_pass(store, sealed, &request, &SeededRng::new(1)).await;
        report.expect("pass")
    };
    assert_eq!(pass(store.clone(), sealed, 7).await.named, [DAY_A]);

    // Six minutes past the day's first instant the skewed sample is past the
    // retention, and its bucket retired.
    publish_tombstone(&store, 0, early).await;
    fold_at(store.clone(), sealed, &[early]).await;
    assert_eq!(named_days(&store).await, Vec::<u32>::new());
    for past_ns in [1, 6 * MINUTE_NS, 59 * MINUTE_NS] {
        let report = run(store.clone(), past_ns).await;
        assert_eq!(report.considered, [DAY_A], "hour 5 is still a source");
        let passed = skips([(DAY_A, RollupDaySkip::RetentionPassed)]);
        assert_eq!(report.skipped, passed, "{past_ns}");
        assert_eq!(named_days(&store).await, Vec::<u32>::new());
    }
    // At the first instant itself the rule does not refuse the day.
    assert_eq!(run(store, 0).await.named, [DAY_A]);
}

/// HEAD's `retired_hours` alone, on a part that keeps its entries.
#[tokio::test]
async fn a_day_whose_ingest_range_holds_a_retired_hour_is_not_built() {
    let store = Arc::new(MemoryStore::new());
    for at in [5, 9] {
        compacted(&store, 0, hour(DAY_A, at), hour(DAY_A, at)).await;
    }
    fold_at(store.clone(), last_hour(DAY_A), &[]).await;
    let mut head = head_of(&store).await;
    head.parts[0].retired_hours = vec![hour(DAY_A, 7)];
    head.format_version = head_format_version_for(&head);
    let bytes = snapshot_format::encode_head(&head).expect("encode");
    put_head(&store, bytes).await;
    let report = pass(store.clone(), last_hour(DAY_A), 1).await;
    let retired = RollupDaySkip::RetiredHour {
        hour: hour(DAY_A, 7),
    };
    assert_eq!(report.skipped, skips([(DAY_A, retired)]));
}

/// The samples every part of `day` was built from.
async fn stored_samples(store: &MemoryStore, day: &RollupDay) -> u64 {
    let mut samples = 0;
    for part in &day.parts {
        let got = store.get(&part.key, GetRange::Full).await.expect("get");
        let part = decode_rollup_part(&got.data).expect("part");
        let rows = part.series.iter().flat_map(|s| s.hours.iter().flatten());
        for row in rows {
            let crate::RollupHourRow::Float(row) = row else {
                panic!("float samples only");
            };
            samples += row.sample_count;
        }
    }
    samples
}

#[tokio::test]
async fn late_commit_makes_the_day_raw_until_rebuilt() {
    let store = world(&[DAY_A]).await;
    let (sealed, source) = (last_hour(DAY_A), hour(DAY_A, 5));
    pass(store.clone(), sealed, 1).await;
    let first = named(&store).await.remove(0);
    assert_eq!(stored_samples(&store, &first).await, 1);

    uncompacted(&store, 21, source, hour(DAY_A, 6)).await;
    fold_at(store.clone(), sealed, &[source]).await;
    assert_eq!(named_days(&store).await, Vec::<u32>::new());

    // The bucket has its compaction record beside the late one, so the day is
    // settled as soon as a fold has taken the late record up.
    let report = pass(store.clone(), sealed, 2).await;
    assert_eq!(report.named, [DAY_A]);
    let rebuilt = named(&store).await.remove(0);
    assert_ne!(rebuilt.coverage_digests, first.coverage_digests);
    assert_eq!(stored_samples(&store, &rebuilt).await, 2);
}

// ---- Objects already stored -----------------------------------------------------------

/// The one `.rday` key and its bytes, or the `.rroot`'s, as a pass over the
/// same sources stores them.
async fn object_of_a_pass(suffix: &str) -> (String, Bytes) {
    let store = world(&[DAY_A]).await;
    pass(store.clone(), last_hour(DAY_A), 1).await;
    let key = keys_with(&store, suffix).await.remove(0);
    let bytes = store.get(&key, GetRange::Full).await.expect("get").data;
    (key, bytes)
}

#[tokio::test]
async fn a_damaged_object_under_the_key_is_not_adopted() {
    let (part_key, _) = object_of_a_pass(".rday").await;
    let (manifest_key, _) = object_of_a_pass(".rroot").await;
    let part_damaged = RollupDaySkip::PartDamaged {
        key: part_key.clone(),
    };
    let manifest_damaged = RollupDaySkip::ManifestDamaged {
        key: manifest_key.clone(),
    };
    for (key, reason, built) in [
        (part_key, part_damaged, vec![]),
        (manifest_key, manifest_damaged, vec![DAY_A]),
    ] {
        let store = world(&[DAY_A]).await;
        let damaged = Bytes::from_static(b"damaged");
        let put = store.put(&key, damaged.clone(), PutOptions::default());
        put.await.expect("put");
        let before = head_of(&store).await;
        let rig = Rig::new(&store);
        let report = pass(rig.clone(), last_hour(DAY_A), 1).await;
        assert_eq!(report.built, built);
        assert_eq!(report.named, Vec::<u32>::new());
        assert_eq!(report.skipped, skips([(DAY_A, reason)]));
        assert_eq!(rig.count(Op::Put, &key), 1, "one PUT finds the damage");
        assert_eq!(report.cost.source_gets.requests, 1, "built once");
        assert_eq!(rig.count(Op::Put, "/HEAD"), 0);
        assert_eq!(head_of(&store).await, before);
        let stored = store.get(&key, GetRange::Full).await.expect("get").data;
        assert_eq!(stored, damaged);
    }
}

#[tokio::test]
async fn an_existing_part_with_the_right_bytes_is_adopted() {
    let (key, bytes) = object_of_a_pass(".rday").await;
    let store = world(&[DAY_A]).await;
    let put = store.put(&key, bytes.clone(), PutOptions::default());
    put.await.expect("put");
    let report = pass(store.clone(), last_hour(DAY_A), 1).await;
    assert_eq!(report.named, [DAY_A]);
    let size = bytes.len() as u64;
    let once = RequestTally {
        requests: 1,
        bytes: size,
    };
    assert_eq!(
        (report.cost.part_puts, report.cost.verify_gets),
        (once, once)
    );
    assert_eq!(named(&store).await[0].parts[0].key, key);
}

/// The pass adopts a stored part, and the sweep deletes it before the first or,
/// after a lost CAS, the second naming attempt. HEAD names no manifest.
#[tokio::test]
async fn a_first_manifest_does_not_name_a_part_the_sweep_deleted() {
    let (key, bytes) = object_of_a_pass(".rday").await;
    for attempt in [1, 2] {
        let store = world(&[DAY_A]).await;
        let put = store.put(&key, bytes.clone(), PutOptions::default());
        put.await.expect("put");
        let lost = Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
            .with_key_contains("/HEAD")
            .with_occurrence(Occurrence::Nth(1));
        let rig = Rig::faulty(&store, FaultPlan::empty().with_rule(lost));
        let (sweeping, swept) = (Arc::clone(&store), key.clone());
        rig.before(Op::Get, "/HEAD", 1 + attempt, move || async move {
            sweeping.delete(&swept).await.expect("delete");
        });
        let report = pass(rig.clone(), last_hour(DAY_A), 1).await;
        assert_eq!(rig.hooks_left(), 0);
        assert_eq!(report.built, [DAY_A]);
        let missing = RollupDaySkip::PartMissing { key: key.clone() };
        assert_eq!(report.skipped, skips([(DAY_A, missing)]));
        assert_eq!(report.cost.verify_gets.requests, 1, "the part was there");
        assert_eq!(rig.count(Op::Put, "/HEAD"), attempt as u64 - 1);
        assert_eq!(report.cost.idx_lists.requests, attempt as u64);
        assert!(head_of(&store).await.rollups.is_none());

        assert_eq!(
            pass(store.clone(), last_hour(DAY_A), 2).await.named,
            [DAY_A]
        );
        assert_eq!(named_days(&store).await, [DAY_A]);
    }
}

#[tokio::test]
async fn two_builders_of_one_day_write_the_same_bytes_and_name_one_manifest() {
    let store = world(&[DAY_A]).await;
    let sealed = last_hour(DAY_A);
    let rig = Rig::new(&store);
    let other = Arc::clone(&store);
    // The second builder does all its work between the first one's build and its
    // first PUT.
    rig.before(Op::Put, ".rday", 1, move || async move {
        assert_eq!(pass(other, sealed, 2).await.named, [DAY_A]);
    });
    let report = pass(rig.clone(), sealed, 1).await;
    assert_eq!(rig.hooks_left(), 0);
    assert_eq!((report.built, report.named), (vec![DAY_A], vec![DAY_A]));
    assert_eq!(report.cost.verify_gets.requests, 1, "the part was there");
    assert_eq!((report.head_writes, rig.count(Op::Put, "/HEAD")), (0, 0));
    assert_eq!(keys_with(&store, ".rday").await.len(), 1);
    assert_eq!(keys_with(&store, ".rroot").await.len(), 1);
    assert_eq!(named_days(&store).await, [DAY_A]);
}

// ---- Failures -----------------------------------------------------------------------

#[tokio::test]
async fn a_failure_of_one_day_does_not_stop_the_others() {
    // The key of day A's source object, found by its hash.
    let clean = world(&[DAY_A, DAY_B]).await;
    let head = head_of(&clean).await;
    let entries = collect_head_entries(clean.as_ref(), &head).await;
    let hash16 = hex::encode(&entries[0].content_hash[..8]);
    let all = keys_with(&clean, "").await;
    let source_key = all.iter().find(|key| key.contains(&hash16)).expect("a key");
    let commits = keys::commit_shard_hour_prefix(&tenant(), Signal::Metrics, 0, hour(DAY_A, 5));
    let commits = commits.expect("prefix");

    for (op, key, reason) in [
        (Op::Get, source_key.as_str(), "build"),
        (Op::Put, ".rday", "put"),
        (Op::List, commits.as_str(), "list"),
    ] {
        let store = world(&[DAY_A, DAY_B]).await;
        let rule = Rule::new(op, ScriptedFault::Timeout)
            .with_key_contains(key)
            .with_occurrence(Occurrence::Nth(1));
        let rig = Rig::faulty(&store, FaultPlan::empty().with_rule(rule));
        let report = pass(rig.clone(), last_hour(DAY_B), 1).await;
        assert_eq!(rig.faults.fault_count(op, FaultKind::Timeout), 1, "{key}");
        let skipped = report.skipped.get(&DAY_A).expect("day A fails");
        match reason {
            "build" => {
                let RollupDaySkip::BuildFailed { cause, error } = skipped else {
                    panic!("{skipped:?}");
                };
                let timed_out = RollupBuildFailure::Store {
                    key: source_key.clone(),
                    not_found: false,
                };
                assert_eq!(cause, &timed_out);
                assert!(error.contains(source_key), "{error}");
            }
            "put" => assert!(
                matches!(skipped, RollupDaySkip::PartPutFailed { key, .. } if key.ends_with(".rday"))
            ),
            _ => assert!(matches!(skipped, RollupDaySkip::BucketListFailed { .. })),
        }
        assert_eq!(report.named, [DAY_B], "{key}");
        assert_eq!(named_days(&store).await, [DAY_B], "{key}");
    }

    // A day the build declines.
    let store = world(&[DAY_A, DAY_B]).await;
    uncompacted(&store, 31, hour(DAY_A, 5), hour(DAY_A, 6)).await;
    fold_at(store.clone(), last_hour(DAY_B), &[hour(DAY_A, 5)]).await;
    let one_object = entries[1].object_size;
    let mut tight = request();
    tight.limits.max_fetched_bytes = one_object;
    let report = try_pass(store.clone(), last_hour(DAY_B), &tight, &SeededRng::new(1)).await;
    let report = report.expect("pass");
    let ceiling = report.skipped.get(&DAY_A).expect("declined");
    assert!(matches!(
        ceiling,
        RollupDaySkip::NotBuilt(RollupNotBuilt::FetchCeiling { ceiling, .. }) if *ceiling == one_object
    ));
    assert_eq!(report.named, [DAY_B]);
}

#[tokio::test]
async fn a_build_failure_names_its_cause() {
    let sealed = last_hour(DAY_A);
    let source = hour(DAY_A, 5);
    let cause = |report: RollupPassReport| match report.skipped.get(&DAY_A) {
        Some(RollupDaySkip::BuildFailed { cause, .. }) => cause.clone(),
        other => panic!("{other:?}"),
    };

    let store = world(&[DAY_A]).await;
    let small = RollupPassRequest {
        budget: Arc::new(MemoryBudget::new(10)),
        ..request()
    };
    let report = try_pass(store.clone(), sealed, &small, &SeededRng::new(1)).await;
    let refused = cause(report.expect("pass"));
    let size = collect_head_entries(store.as_ref(), &head_of(&store).await).await[0].object_size;
    let no_room = RollupBuildFailure::Memory {
        requested: size,
        reserved: 0,
        limit: 10,
    };
    assert_eq!(refused, no_room);

    let key = source_keys(&store, source).await.remove(0);
    let garbage = Bytes::from_static(b"not a segment");
    let put = store.put(&key, garbage, PutOptions::default()).await;
    put.expect("put");
    let corrupt = RollupBuildFailure::Source {
        key: Some(key.clone()),
    };
    assert_eq!(cause(pass(store.clone(), sealed, 1).await), corrupt);

    store.delete(&key).await.expect("delete");
    let not_found = true;
    let gone = RollupBuildFailure::Store { key, not_found };
    assert_eq!(cause(pass(store, sealed, 1).await), gone);
}

/// Every other store failure ends the pass, and HEAD stays as it was.
#[tokio::test]
async fn a_failure_of_head_the_manifest_or_the_erasure_listing_ends_the_pass() {
    let sealed = last_hour(DAY_B);
    for (op, key, nth) in [
        (Op::Get, "/HEAD", 1),
        (Op::Get, "/HEAD", 2),
        (Op::Get, ".rroot", 1),
        (Op::Get, ".rroot", 2),
        (Op::Get, ".csnap", 1),
        (Op::Get, "/config", 1),
        (Op::List, "/del/", 1),
        (Op::List, "/del/", 2),
        (Op::Put, ".rroot", 1),
        (Op::Put, "/HEAD", 1),
    ] {
        let store = world(&[DAY_A, DAY_B]).await;
        let first = RollupPassRequest {
            max_days: 1,
            ..request()
        };
        let named_a = try_pass(store.clone(), sealed, &first, &SeededRng::new(1)).await;
        assert_eq!(named_a.expect("pass").named, [DAY_A]);
        let before = head_of(&store).await;
        let rule = Rule::new(op, ScriptedFault::Timeout)
            .with_key_contains(key)
            .with_occurrence(Occurrence::Nth(nth));
        let rig = Rig::faulty(&store, FaultPlan::empty().with_rule(rule));
        let failed = try_pass(rig.clone(), sealed, &request(), &SeededRng::new(2)).await;
        let failed = failed.expect_err("the pass ends");
        assert_eq!(rig.faults.fault_count(op, FaultKind::Timeout), 1, "{key}");
        let typed = match &failed.failure {
            RollupPassFailure::Catalog(CatalogError::Store(StoreError::Timeout)) => {
                key != "/config"
            }
            RollupPassFailure::TenantConfig(_) => key == "/config",
            _ => false,
        };
        assert!(typed, "{key} {nth}: {failed:?}");
        assert_eq!(failed.report.named, Vec::<u32>::new());
        assert_eq!(head_of(&store).await, before, "{key} {nth}");
    }
}

// ---- Cost -----------------------------------------------------------------------------

/// Every request of a pass that names one day, by kind, against the store's own
/// log: two source buckets, one listed manifest and one listed request.
#[tokio::test]
async fn the_requests_of_a_built_day_are_exact() {
    let store = world(&[DAY_A]).await;
    pass(store.clone(), last_hour(DAY_A), 1).await;
    compacted(&store, 0, hour(DAY_B, 5), hour(DAY_B, 5)).await;
    compacted(&store, 1, hour(DAY_B, 6), hour(DAY_B, 6)).await;
    fold_at(store.clone(), last_hour(DAY_B), &[]).await;
    request_erasure(&store, 1, (day_start_ns(DAY_C) + 1, 0)).await;
    let size = |key: String| {
        let store = Arc::clone(&store);
        async move { store.head(&key).await.expect("stored").size }
    };
    let before = head_of(&store).await;
    let head_bytes = size(head_key()).await;
    let manifest = before.rollups.clone().expect("day A is named");
    let part_bytes: u64 = before.parts.iter().map(|part| part.size).sum();
    let entries = collect_head_entries(store.as_ref(), &before).await;
    let of_b = entries
        .iter()
        .filter(|e| e.ingest_hour_bucket >= hour(DAY_B, 0));
    let source_bytes: u64 = of_b.map(|entry| entry.object_size).sum();
    let request_key = keys::erasure_request_key(&tenant(), Signal::Metrics, Uuid::from_u128(1));
    let request_bytes = size(request_key.expect("key")).await;

    let rig = Rig::new(&store);
    let report = pass(rig.clone(), last_hour(DAY_B), 2).await;
    assert_eq!(report.named, [DAY_B]);
    let after = head_of(&store).await;
    let day = named(&store).await.remove(1);
    assert_eq!((before.parts.len(), day.parts.len()), (1, 1));
    let tally = |requests, bytes| RequestTally { requests, bytes };
    let expected = RollupPassCost {
        head_gets: tally(2, 2 * head_bytes),
        head_puts: tally(1, size(head_key()).await),
        snapshot_part_gets: tally(1, part_bytes),
        manifest_gets: tally(2, 2 * manifest.size),
        manifest_puts: tally(1, after.rollups.expect("named").size),
        idx_lists: tally(2, 0),
        tenant_config_gets: tally(1, 0),
        erasure_lists: tally(2, 0),
        erasure_gets: tally(2, 2 * request_bytes),
        bucket_lists: tally(2, 0),
        source_gets: tally(2, source_bytes),
        part_puts: tally(1, day.parts[0].size),
        verify_gets: tally(0, 0),
    };
    assert_eq!(report.cost, expected);
    for (op, key, count) in [
        (Op::Get, "/HEAD", 2),
        (Op::Put, "/HEAD", 1),
        (Op::Get, ".csnap", 1),
        (Op::Get, ".rroot", 2),
        (Op::Put, ".rroot", 1),
        (Op::List, "/idx/", 2),
        (Op::List, "/del/", 2),
        (Op::Get, "/del/", 2),
        (Op::List, "/c/", 2),
        (Op::Put, ".rday", 1),
        (Op::Get, "", 10),
        (Op::Put, "", 3),
        (Op::List, "", 6),
        (Op::Head, "", 0),
    ] {
        assert_eq!(rig.count(op, key), count, "{op:?} {key}");
    }

    // A pass that considers a day and stops at the wait: HEAD, its part and the
    // manifest, and nothing for the day.
    compacted(&store, 0, hour(DAY_C, 5), hour(DAY_C, 5)).await;
    fold_at(store.clone(), hour(DAY_C, 6), &[]).await;
    let rig = Rig::new(&store);
    let report = pass(rig.clone(), hour(DAY_C, 6), 3).await;
    assert_eq!(report.considered, [DAY_C]);
    assert_eq!(rig.count(Op::List, "/c/"), 0);
    assert_eq!(rig.count(Op::List, "/del/"), 0);
    let parts = head_of(&store).await.parts.len();
    assert_eq!(rig.requests(), 3 + parts);
}

/// The same for the pass that names the first manifest of a HEAD.
#[tokio::test]
async fn the_requests_of_a_first_naming_are_exact() {
    let store = world(&[DAY_A]).await;
    let rig = Rig::new(&store);
    let report = pass(rig.clone(), last_hour(DAY_A), 1).await;
    assert_eq!(report.named, [DAY_A]);
    let of_part = RollupPassCost {
        // Pinned above; the requests are counted below.
        head_gets: report.cost.head_gets,
        head_puts: report.cost.head_puts,
        snapshot_part_gets: report.cost.snapshot_part_gets,
        manifest_puts: report.cost.manifest_puts,
        source_gets: report.cost.source_gets,
        part_puts: report.cost.part_puts,
        tenant_config_gets: RequestTally {
            requests: 1,
            bytes: 0,
        },
        idx_lists: RequestTally {
            requests: 1,
            bytes: 0,
        },
        erasure_lists: RequestTally {
            requests: 2,
            bytes: 0,
        },
        bucket_lists: RequestTally {
            requests: 1,
            bytes: 0,
        },
        ..Default::default()
    };
    assert_eq!(report.cost, of_part);
    for (op, key, count) in [
        (Op::Get, "/HEAD", 2),
        (Op::Put, "/HEAD", 1),
        (Op::Get, ".csnap", 1),
        (Op::Get, ".rroot", 0),
        (Op::Put, ".rroot", 1),
        (Op::List, "/idx/", 1),
        (Op::List, "/del/", 2),
        (Op::List, "/c/", 1),
        (Op::Put, ".rday", 1),
        (Op::Get, "", 5),
        (Op::Put, "", 3),
        (Op::List, "", 4),
        (Op::Head, "", 0),
    ] {
        assert_eq!(rig.count(op, key), count, "{op:?} {key}");
    }
}

/// `decode_rollup_manifest` accepts what the pass wrote, whatever read it.
#[tokio::test]
async fn the_manifest_of_a_pass_decodes_to_the_day_it_built() {
    let (_, bytes) = object_of_a_pass(".rroot").await;
    let manifest = decode_rollup_manifest(&bytes).expect("decodes");
    assert_eq!(manifest.tenant_hash, tenant().0);
    let days: Vec<_> = manifest.days.iter().map(|day| day.day).collect();
    assert_eq!(days, [DAY_A]);
    let source = hour(DAY_A, 5);
    let hours = (
        manifest.days[0].min_ingest_hour,
        manifest.days[0].max_ingest_hour,
    );
    assert_eq!(hours, (source, source));
}
