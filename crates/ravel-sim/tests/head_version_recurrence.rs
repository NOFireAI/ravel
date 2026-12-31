//! What the first-sight rule of ADR-4747 needs from a HEAD write that changes
//! only `SnapshotHead.rollups` (field 14, ADR-0118): the real fold, erasure
//! rewrite and completion check run over a store whose version is a function of
//! the object's bytes, as `S3Store`'s is (its `Version` is the S3 ETag).
//!
//! The rule lets `.done` stand once HEAD's version differs from the one first
//! read after the rewrite record was listed. It rests on a replaced HEAD
//! version not coming back. A fold's HEAD carries its own `folder_id` and
//! `created_unix_ns`; a copy of HEAD that changes field 14 alone keeps both, so
//! a second such copy can restore the bytes of the first HEAD, and with them
//! its version. The two copies of `race` are written by the test, and show why
//! the builder's naming write carries a `folder_id` of its own.
//!
//! The rest runs the builder, `Catalog::build_rollups`, against the same fold,
//! erasure rewrite, completion check and catalog sweep.

#![allow(clippy::expect_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use ravel_catalog::compat::{
    CompatClock, CompatKeys, CompatView, FAMILY_CATALOG_HEAD, FAMILY_ROLLUP, create_compat,
};
use ravel_catalog::{
    Catalog, CatalogConfig, FoldReport, PartLimits, RollupBuildLimits, RollupDay, RollupDayBuild,
    RollupDaySkip, RollupManifest, RollupPassReport, RollupPassRequest, build_rollup_day,
    decode_head, decode_part, decode_rollup_part, encode_head, encode_rollup_manifest,
    head_format_version_for, read_rollup_manifest, rollup_manifest_object_key,
};
use ravel_commit::rng::SeededRng;
use ravel_commit::{erasure, keys, signal};
use ravel_ingest::{
    Clock, IngestConfig, IngestPoint, IngestRouter, IngestValue, PendingAckBudget, WriteMode,
};
use ravel_maintain::erasure_rewrite::{
    ErasureFirstSights, gather_erasure_completion, judge_erasure_completion,
};
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, FixedClock, LateCommitFence, MaintainMemo,
    NoLeases, SnapshotReachability, compact_bucket, erasure_rewrite_bucket,
    pending_erasure_requests, sweep_unreferenced_catalog_objects,
};
use ravel_memory::MemoryBudget;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, Etag, GetOutcome, GetRange, ListPage, ObjectMeta,
    ObjectStoreBackend, PageToken, PutMode, PutOptions, PutOutcome, StoreError, Version, list_all,
};
use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotHead, SnapshotPartRef, SnapshotRollupRef};
use ravel_proto::commit::v1::{ErasureCompletion, ErasurePredicateMatcher, ErasureRequest};
use ravel_proto::sys::v1::{CompatFamily, CompatRecord};
use ravel_segment::{ReaderLimits, decode_catalog_v5, open_from_full};
use ravel_types::{
    Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash, TenantId,
};
use tokio::sync::Notify;
use uuid::Uuid;

const HOUR_NS: i64 = 3_600_000_000_000;
/// The event day the rollup covers.
const DAY: u32 = 20_000;
/// The ingest hour of the day's only source.
const DAY_INGEST_HOUR: u32 = DAY * 24 + 6;
/// The ingest hour of the erased sample, a day later: above the first fold's
/// watermark, and outside the day.
const ERASED_INGEST_HOUR: u32 = DAY * 24 + 30;
const BOTH_HOURS: [u32; 2] = [DAY_INGEST_HOUR, ERASED_INGEST_HOUR];

fn hour_ns(hour: u32) -> i64 {
    i64::from(hour) * HOUR_NS
}

// ---- The store ----------------------------------------------------------------

/// Holds one fold at its first HEAD PUT.
#[derive(Default)]
struct Hold {
    reached: Notify,
    release: Notify,
    used: AtomicBool,
}

/// A view of one `MemoryStore`. With `by_content` a version is the hash of the
/// object's bytes; without it, the store's own counter.
struct View {
    inner: Arc<MemoryStore>,
    by_content: bool,
    hold: Option<Arc<Hold>>,
    /// LISTs of the erased hour's commit prefix.
    erased_hour_lists: AtomicU64,
}

fn content_version(data: &[u8]) -> Version {
    Version(blake3::hash(data).to_hex().to_string())
}

#[async_trait::async_trait]
impl ObjectStoreBackend for View {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        if let Some(hold) = &self.hold
            && key.ends_with("/HEAD")
            && !hold.used.swap(true, Ordering::SeqCst)
        {
            hold.reached.notify_one();
            hold.release.notified().await;
        }
        if !self.by_content {
            return self.inner.put(key, data, opts).await;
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
        self.inner
            .put(key, data, PutOptions { mode, checksum })
            .await?;
        Ok(PutOutcome {
            etag: Etag(version.0.clone()),
            version,
        })
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let whole = matches!(range, GetRange::Full);
        let mut got = self.inner.get(key, range).await?;
        if self.by_content && whole {
            got.version = content_version(&got.data);
        }
        Ok(got)
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        let erased =
            keys::commit_shard_hour_prefix(&hash(), Signal::Metrics, 0, ERASED_INGEST_HOUR)
                .expect("prefix");
        if prefix == erased {
            self.erased_hour_lists.fetch_add(1, Ordering::SeqCst);
        }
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

// ---- Fixtures -----------------------------------------------------------------

fn tenant() -> TenantId {
    TenantId::new("recurrence".to_string())
}

fn hash() -> TenantHash {
    tenant().hash()
}

struct TestClock(AtomicI64);

impl Clock for TestClock {
    fn now_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            tokio::time::sleep(dur).await;
            self.0.fetch_add(dur.as_nanos() as i64, Ordering::SeqCst);
        })
    }
}

fn point(series: &str, ts_ns: i64) -> IngestPoint {
    let label = |name: &str, value: &str| Label {
        name: name.to_string(),
        value: value.to_string(),
    };
    let labels = LabelSet::new(vec![label(METRIC_NAME_LABEL, "m"), label("series", series)]);
    let labels = labels.expect("labels");
    IngestPoint {
        series_id: SeriesId::compute(&tenant(), "m", &labels).expect("series id"),
        labels: Arc::new(labels),
        value: IngestValue::Scalar(Sample { ts_ns, value: 5.0 }),
    }
}

/// One acknowledged write in ingest hour `hour`, so one L0 object.
async fn write(store: &Arc<MemoryStore>, hour: u32, points: Vec<IngestPoint>) {
    write_as(store, u64::from(hour), hour, points).await;
}

/// [`write`] by the writer that `seed` gives.
async fn write_as(store: &Arc<MemoryStore>, seed: u64, hour: u32, points: Vec<IngestPoint>) {
    let config = IngestConfig {
        shard_count: 1,
        max_flush_delay: Duration::from_secs(1),
        ..IngestConfig::default()
    };
    let backend: Arc<dyn ObjectStoreBackend> = Arc::<MemoryStore>::clone(store);
    let router = IngestRouter::with_rng(
        config,
        backend,
        Signal::Metrics,
        Arc::new(TestClock(AtomicI64::new(hour_ns(hour) + HOUR_NS / 2))),
        Arc::new(SeededRng::new(seed)),
        Arc::new(PendingAckBudget::new(0)),
    );
    let deadline = Duration::from_secs(600);
    router
        .write_values(tenant(), points, WriteMode::Strict, deadline)
        .await
        .expect("write");
}

/// The content hash of every stored object.
async fn stored_hashes(store: &MemoryStore) -> BTreeSet<Vec<u8>> {
    let mut hashes = BTreeSet::new();
    for object in list_all(store, "").await.expect("list") {
        let got = store.get(&object.key, GetRange::Full).await.expect("get");
        hashes.insert(blake3::hash(&got.data).as_bytes().to_vec());
    }
    hashes
}

fn request() -> ErasureRequest {
    // The window holds the erased sample and misses the rollup's day, so
    // ADR-0118 decision (e) rule 2 lets the day be named while it is pending.
    ErasureRequest {
        format_version: 1,
        tenant_hash: hash().0.to_vec(),
        signal: signal::to_proto(Signal::Metrics) as i32,
        request_id: Uuid::from_u128(5790).to_string(),
        created_unix_ns: hour_ns(ERASED_INGEST_HOUR + 1),
        predicate: vec![ErasurePredicateMatcher {
            key: "series".to_string(),
            value: "erased".to_string(),
        }],
        window_start_ns: hour_ns(ERASED_INGEST_HOUR),
        window_end_ns: hour_ns(ERASED_INGEST_HOUR + 1),
        reason: String::new(),
    }
}

/// A request without a window: it covers every day.
fn request_without_window() -> ErasureRequest {
    ErasureRequest {
        window_start_ns: 0,
        window_end_ns: 0,
        ..request()
    }
}

async fn submit(store: &MemoryStore, request: &ErasureRequest) {
    let key = keys::erasure_request_key_for(request).expect("key");
    let options = PutOptions::create_if_absent();
    let put = store.put(&key, erasure::encode_request(request), options);
    put.await.expect("put request");
}

/// The `.done` of `request`, as the server's maintenance tick writes it.
async fn write_done(store: &MemoryStore, request: &ErasureRequest, now_ns: i64) {
    let completion = ErasureCompletion {
        format_version: erasure::FORMAT_VERSION,
        tenant_hash: request.tenant_hash.clone(),
        signal: request.signal,
        request_id: request.request_id.clone(),
        predicate_hash: vec![1; 32],
        requested_unix_ns: request.created_unix_ns,
        completed_unix_ns: now_ns,
        ..Default::default()
    };
    let key = keys::erasure_completion_key_for(&completion).expect("key");
    let options = PutOptions::create_if_absent();
    let put = store.put(&key, erasure::encode_completion(&completion), options);
    put.await.expect("put .done");
}

struct FixedCompatClock(i64);

impl CompatClock for FixedCompatClock {
    fn now_unix_ns(&self) -> i64 {
        self.0
    }
}

/// A policy with `catalog-head` active at 3 and `rollup` at 1.
async fn tier_on(now_ns: i64) -> CompatView {
    let store = Arc::new(MemoryStore::new());
    let compat_keys = CompatKeys::from_file_keys(&[[9; 32]]).expect("one key");
    let families = [(FAMILY_CATALOG_HEAD, 3), (FAMILY_ROLLUP, 1)];
    let families = families.map(|(family, version)| CompatFamily {
        family: family.to_string(),
        active_write_version: version,
        ..Default::default()
    });
    let record = CompatRecord {
        families: families.to_vec(),
        ..Default::default()
    };
    create_compat(store.as_ref(), &compat_keys, record)
        .await
        .expect("create sys/compat");
    let view = CompatView::new(store, compat_keys, Arc::new(FixedCompatClock(now_ns)));
    view.refresh().await.expect("refresh");
    view
}

fn completion_config() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

struct World {
    store: Arc<MemoryStore>,
    by_content: bool,
}

impl World {
    fn view(&self, hold: Option<Arc<Hold>>) -> Arc<View> {
        Arc::new(View {
            inner: Arc::clone(&self.store),
            by_content: self.by_content,
            hold,
            erased_hour_lists: AtomicU64::new(0),
        })
    }

    async fn fold(&self, view: Arc<View>, now_ns: i64, folder: u128) -> FoldReport {
        let config = CatalogConfig {
            shard_count: 1,
            ..CatalogConfig::default()
        };
        let catalog = Catalog::new(view, config).expect("catalog");
        let folder = Uuid::from_u128(folder);
        catalog
            .fold(&hash(), Signal::Metrics, folder, now_ns, &[], None)
            .await
            .expect("fold")
    }

    async fn head(&self) -> (String, SnapshotHead, Version) {
        let objects = list_all(&*self.store, "").await.expect("list");
        let head = objects.iter().find(|o| o.key.ends_with("/HEAD"));
        let key = head.expect("a HEAD").key.clone();
        let got = self.view(None).get(&key, GetRange::Full).await;
        let got = got.expect("get HEAD");
        (key, decode_head(&got.data).expect("head"), got.version)
    }

    async fn head_parts(&self) -> Vec<(SnapshotPartRef, Vec<SnapshotEntry>)> {
        let mut parts = Vec::new();
        for part_ref in self.head().await.1.parts {
            let got = self.store.get(&part_ref.key, GetRange::Full).await;
            let part = decode_part(&got.expect("get").data, &PartLimits::default());
            parts.push((part_ref, part.expect("part").entries));
        }
        parts
    }

    /// Whether HEAD names an object of `hashes`.
    async fn head_names_one_of(&self, hashes: &BTreeSet<Vec<u8>>) -> bool {
        let parts = self.head_parts().await;
        let mut entries = parts.iter().flat_map(|(_, entries)| entries);
        entries.any(|entry| hashes.contains(&entry.content_hash))
    }

    /// CASes a copy of the current HEAD with only field 14, and the version its
    /// content gives, changed. Returns the version HEAD then has.
    async fn name(&self, rollups: Option<SnapshotRollupRef>) -> Version {
        let (key, mut head, version) = self.head().await;
        head.rollups = rollups;
        head.format_version = head_format_version_for(&head);
        let bytes = Bytes::from(encode_head(&head).expect("encode"));
        let options = PutOptions {
            mode: PutMode::CasVersion(version),
            checksum: None,
        };
        let put = self.view(None).put(&key, bytes, options).await;
        put.expect("the CAS wins").version
    }

    /// Builds [`DAY`] from the current HEAD and stores its parts and manifest.
    async fn store_rollup(&self) -> SnapshotRollupRef {
        let parts = self.head_parts().await;
        let parts = parts.iter().map(|(part, entries)| (part, &entries[..]));
        let limits = RollupBuildLimits {
            max_part_bytes: 1 << 20,
            max_fetched_bytes: 1 << 30,
        };
        let budget = Arc::new(MemoryBudget::new(1 << 28));
        let built = build_rollup_day(&*self.store, &budget, &hash(), DAY, parts, limits)
            .await
            .expect("build");
        let RollupDayBuild::Built(built) = built else {
            panic!("the day has a sample");
        };
        for part in &built.parts {
            let bytes = Bytes::from(part.bytes.clone());
            let options = PutOptions::create_if_absent();
            let put = self.store.put(&part.part_ref.key, bytes, options).await;
            put.expect("put part");
        }
        let manifest = encode_rollup_manifest(&RollupManifest {
            tenant_hash: hash().0,
            days: vec![built.day.clone()],
        })
        .expect("manifest");
        let watermark_hour = self.head().await.1.watermark_hour;
        let reference = SnapshotRollupRef {
            key: rollup_manifest_object_key(&hash(), watermark_hour, &manifest.blake3),
            blake3: manifest.blake3.to_vec(),
            size: manifest.bytes.len() as u64,
        };
        let options = PutOptions::create_if_absent();
        let put = self
            .store
            .put(&reference.key, manifest.bytes.into(), options);
        put.await.expect("put manifest");
        reference
    }

    async fn compact(&self, hour: u32, now_ns: i64) {
        let bucket = Bucket::new(hash(), Signal::Metrics, 0, hour);
        let (clock, config) = (FixedClock::new(now_ns), CompactorConfig::default());
        let outcome = compact_bucket(&*self.store, &clock, &config, &bucket).await;
        let outcome = outcome.expect("compact");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { .. }),
            "{outcome:?}"
        );
    }

    /// One pass of the rollup builder over `view`.
    async fn build_rollups(
        &self,
        view: Arc<View>,
        now_ns: i64,
        ids: &SeededRng,
    ) -> RollupPassReport {
        let config = CatalogConfig {
            shard_count: 1,
            ..CatalogConfig::default()
        };
        let request = RollupPassRequest {
            max_days: 10,
            start_day: None,
            max_bucket_lists: u64::MAX,
            min_compaction_inputs: CompactorConfig::default().min_compaction_inputs,
            limits: RollupBuildLimits {
                max_part_bytes: 1 << 20,
                max_fetched_bytes: 1 << 30,
            },
            budget: Arc::new(MemoryBudget::new(1 << 28)),
            skip_ingest_lag_wait: false,
            default_retention_ns: None,
            skip_days: BTreeSet::new(),
        };
        Catalog::new(view, config)
            .expect("catalog")
            .with_compat_policy(Some(tier_on(now_ns).await))
            .build_rollups(&hash(), now_ns, &request, ids)
            .await
            .expect("pass")
    }

    /// The days of the manifest HEAD names, none when it names no manifest.
    async fn named_days(&self) -> Vec<RollupDay> {
        let Some(reference) = self.head().await.1.rollups else {
            return Vec::new();
        };
        let manifest = read_rollup_manifest(&*self.store, &hash(), &reference).await;
        manifest.expect("the named manifest").days
    }

    async fn stored(&self, key: &str) -> bool {
        self.store.head(key).await.is_ok()
    }

    /// The `series` label of every series in an object HEAD names, a segment or
    /// a rollup part, by decoding each.
    async fn series_head_names(&self) -> BTreeSet<String> {
        let mut series = BTreeSet::new();
        let mut take = |labels: &LabelSet| {
            series.extend(labels.get("series").map(str::to_string));
        };
        let mut objects = BTreeMap::new();
        for object in list_all(&*self.store, "").await.expect("list") {
            let got = self.store.get(&object.key, GetRange::Full).await;
            let data = got.expect("get").data;
            objects.insert(blake3::hash(&data).as_bytes().to_vec(), data);
        }
        for (_, entries) in self.head_parts().await {
            for entry in entries {
                let bytes = &objects[&entry.content_hash];
                let limits = ReaderLimits::default();
                let at = open_from_full(bytes, limits).expect("open");
                let catalog = decode_catalog_v5(&at.footer, at.version, bytes, limits);
                for series in catalog.expect("catalog") {
                    take(&series.entry.labels);
                }
            }
        }
        for part in self.named_days().await.iter().flat_map(|day| &day.parts) {
            let part = decode_rollup_part(&objects[&part.blake3.to_vec()]).expect("a rollup part");
            for series in part.series {
                assert!(series.hours.iter().any(Option::is_some));
                take(&series.series.labels);
            }
        }
        series
    }

    async fn sweep_catalog(&self, now_ns: i64) -> usize {
        let (clock, config) = (FixedClock::new(now_ns), CompactorConfig::default());
        let tenant = hash();
        let swept = sweep_unreferenced_catalog_objects(
            &*self.store,
            &clock,
            &config,
            &NoLeases,
            &tenant,
            Signal::Metrics,
        );
        swept.await.expect("sweep").deleted
    }

    /// One pass of the erasure worker over the buckets of `hours`, in the order
    /// the first-sight rule asks for. Returns whether it writes `.done`: no bucket
    /// blocks the request and no bucket is unresolved.
    async fn erasure_pass(
        &self,
        sights: &mut ErasureFirstSights,
        hours: &[u32],
        now_ns: i64,
    ) -> bool {
        let store = self.view(None);
        let clock = FixedClock::new(now_ns);
        let config = completion_config();
        let pending = pending_erasure_requests(&*store, &hash(), Signal::Metrics)
            .await
            .expect("pending");
        assert_eq!(pending.len(), 1);
        let buckets: Vec<Bucket> = (hours.iter())
            .map(|hour| Bucket::new(hash(), Signal::Metrics, 0, *hour))
            .collect();
        let mut memo = MaintainMemo::with_default_interval();
        for bucket in &buckets {
            erasure_rewrite_bucket(
                &*store, &clock, &config, &NoLeases, bucket, &pending, &mut memo,
            )
            .await
            .expect("rewrite");
        }
        let mut gathered = Vec::new();
        for bucket in &buckets {
            let gather = gather_erasure_completion(
                sights, &*store, &clock, &config, &NoLeases, bucket, &pending,
            );
            gathered.push(gather.await.expect("gather"));
        }
        let mut reach = SnapshotReachability::new();
        let mut clear = true;
        for bucket in &gathered {
            let judged = judge_erasure_completion(&mut reach, sights, &*store, bucket).await;
            let judged = judged.expect("judge");
            clear &= judged.blocked.is_empty() && !judged.unresolved;
        }
        clear
    }
}

// ---- The race -----------------------------------------------------------------

struct Outcome {
    /// HEAD's version when the held fold read it.
    base: Version,
    /// HEAD's version when the held fold's PUT was released.
    at_release: Version,
    /// The first and the second erasure pass's answer, both before the release.
    done: [bool; 2],
    /// Whether HEAD names the superseded object after the held fold returned.
    superseded_named: bool,
    /// LISTs of the erased hour by the held fold.
    lists: u64,
}

/// A fold lists the erased hour and is held at its HEAD PUT. The erasure
/// rewrite lands, a first pass takes its first sight, one HEAD write names the
/// rollup, and a second pass judges `.done`. With `put_back`, a second HEAD
/// write drops the day again before the fold is released.
async fn race(by_content: bool, put_back: bool) -> Outcome {
    let store = Arc::new(MemoryStore::new());
    let world = World {
        store: Arc::clone(&store),
        by_content,
    };
    let kept = point("kept", hour_ns(DAY_INGEST_HOUR));
    write(&store, DAY_INGEST_HOUR, vec![kept]).await;
    let first_now = hour_ns(ERASED_INGEST_HOUR);
    let first = world.fold(world.view(None), first_now, 1).await;
    assert!(!first.no_op && first.watermark_hour < Some(ERASED_INGEST_HOUR));
    let (_, _, base) = world.head().await;

    let before = stored_hashes(&store).await;
    let at = hour_ns(ERASED_INGEST_HOUR) + 1;
    let points = vec![point("kept", at), point("erased", at)];
    write(&store, ERASED_INGEST_HOUR, points).await;
    let after = stored_hashes(&store).await;
    let superseded: BTreeSet<Vec<u8>> = after.difference(&before).cloned().collect();

    let request = request();
    let id = Uuid::from_u128(5790);
    let key = keys::erasure_request_key(&hash(), Signal::Metrics, id).expect("key");
    let options = PutOptions::create_if_absent();
    let put = store.put(&key, erasure::encode_request(&request), options);
    put.await.expect("put request");

    let now_ns = hour_ns(ERASED_INGEST_HOUR + 30);
    let hold = Arc::new(Hold::default());
    let folding = world.view(Some(Arc::clone(&hold)));
    let held_fold = world.fold(Arc::clone(&folding), now_ns, 2);
    let others = async {
        hold.reached.notified().await;
        let mut sights = ErasureFirstSights::default();
        let first = world.erasure_pass(&mut sights, &BOTH_HOURS, now_ns).await;
        let reference = world.store_rollup().await;
        world.name(Some(reference)).await;
        let second = world.erasure_pass(&mut sights, &BOTH_HOURS, now_ns).await;
        if put_back {
            world.name(None).await;
        }
        let at_release = world.head().await.2;
        hold.release.notify_one();
        ([first, second], at_release)
    };
    let (_, (done, at_release)) = tokio::join!(held_fold, others);
    Outcome {
        base,
        at_release,
        done,
        superseded_named: world.head_names_one_of(&superseded).await,
        lists: folding.erased_hour_lists.load(Ordering::SeqCst),
    }
}

/// The rule holds while HEAD's bytes only move on: the naming write releases
/// `.done`, and the held fold loses its CAS and lists the hour again.
#[tokio::test(start_paused = true)]
async fn a_naming_write_makes_a_held_fold_list_again() {
    let out = race(true, false).await;
    assert_ne!(out.at_release, out.base);
    assert_eq!(out.done, [false, true]);
    assert_eq!(
        out.lists, 2,
        "the lost CAS makes the fold list the hour again"
    );
    assert!(!out.superseded_named);
}

/// The rule fails when a second write of field 14 alone puts HEAD's first bytes
/// back: the held fold wins its CAS on what it listed before the rewrite, and
/// HEAD names the superseded object after `.done` was allowed.
#[tokio::test(start_paused = true)]
async fn a_head_put_back_byte_for_byte_admits_a_stale_fold_after_done() {
    let out = race(true, true).await;
    assert_eq!(out.at_release, out.base, "the version came back");
    assert_eq!(out.done, [false, true]);
    assert_eq!(out.lists, 1, "the fold did not list the hour again");
    assert!(out.superseded_named);
}

/// The same writes over a store whose versions do not follow the content: the
/// held fold loses. `MemoryStore` alone cannot show the case above.
#[tokio::test(start_paused = true)]
async fn a_head_put_back_under_a_new_version_refuses_the_stale_fold() {
    let out = race(false, true).await;
    assert_ne!(out.at_release, out.base);
    assert_eq!(out.done, [false, true]);
    assert_eq!(out.lists, 2);
    assert!(!out.superseded_named);
}

// ---- The builder ----------------------------------------------------------------

/// [`DAY`]'s bucket with two writes compacted, folded at `now_ns`.
async fn settled_world(by_content: bool, points: Vec<IngestPoint>, now_ns: i64) -> World {
    let store = Arc::new(MemoryStore::new());
    let world = World {
        store: Arc::clone(&store),
        by_content,
    };
    write_as(&store, 1, DAY_INGEST_HOUR, points).await;
    let second = point("kept", hour_ns(DAY_INGEST_HOUR) + 1);
    write_as(&store, 2, DAY_INGEST_HOUR, vec![second]).await;
    world.compact(DAY_INGEST_HOUR, now_ns).await;
    world.fold(world.view(None), now_ns, 1).await;
    world
}

/// The builder takes a bucket without a compaction record as settled exactly
/// when the compactor, with its late-commit fence on, plans no compaction of it.
/// The bucket's writes hold samples of [`DAY`] and of the day after it.
#[tokio::test(start_paused = true)]
async fn the_builder_and_the_compactor_agree_on_a_bucket_too_small_to_compact() {
    let config = CompactorConfig {
        late_commit_fence: LateCommitFence::Enforce,
        ..CompactorConfig::default()
    };
    let hour = DAY * 24 + 25;
    let bucket = Bucket::new(hash(), Signal::Metrics, 0, hour);
    let cutoff_ms = u64::try_from(bucket.late_commit_cutoff_ns(&config) / 1_000_000);
    let cutoff_ms = cutoff_ms.expect("after 1970");
    let now_ns = hour_ns(DAY * 24 + 54);
    for (on_time, late, expected) in [
        (1, 0, CompactionOutcome::BelowMinInputs { count: 1 }),
        (1, 2, CompactionOutcome::BelowMinInputs { count: 1 }),
        (0, 2, CompactionOutcome::AllInputsLate { count: 2 }),
        (
            2,
            1,
            CompactionOutcome::Compacted {
                parts: 1,
                publish: ravel_maintain::PublishOutcome::Published,
            },
        ),
    ] {
        let store = Arc::new(MemoryStore::new());
        let world = World {
            store: Arc::clone(&store),
            by_content: false,
        };
        let stamps =
            std::iter::repeat_n(cutoff_ms - 1, on_time).chain(std::iter::repeat_n(cutoff_ms, late));
        for (seed, stamp_ms) in stamps.enumerate() {
            store.set_clock_ms(stamp_ms);
            let midnight = point("kept", hour_ns(DAY * 24 + 24));
            let next = point("kept", hour_ns(DAY * 24 + 24) + 1);
            write_as(&store, seed as u64, hour, vec![midnight, next]).await;
        }
        world.fold(world.view(None), now_ns, 1).await;
        let ids = SeededRng::new(7);
        let report = world.build_rollups(world.view(None), now_ns, &ids).await;
        let clock = FixedClock::new(now_ns);
        let outcome = compact_bucket(&*store, &clock, &config, &bucket).await;
        assert_eq!(outcome.expect("compact"), expected);
        if on_time == 2 {
            let raw = RollupDaySkip::NotCompacted {
                shard: 0,
                hour,
                inputs: on_time,
            };
            let both = BTreeMap::from([(DAY, raw.clone()), (DAY + 1, raw)]);
            assert_eq!(report.skipped, both);
        } else {
            assert_eq!(report.named, [DAY, DAY + 1], "{on_time} {late}");
        }
    }
}

/// The case of [`a_head_put_back_byte_for_byte_admits_a_stale_fold_after_done`]
/// with two naming writes of the builder in place of the two copies. The first
/// names the day; the second leaves it out because its part is gone, so its
/// HEAD differs from the first HEAD in `folder_id` alone.
#[tokio::test(start_paused = true)]
async fn a_fold_in_flight_across_two_naming_writes_cannot_publish_a_stale_entry() {
    let kept = point("kept", hour_ns(DAY_INGEST_HOUR));
    let first_now = hour_ns(ERASED_INGEST_HOUR);
    let world = settled_world(true, vec![kept], first_now).await;
    let store = Arc::clone(&world.store);
    let (_, first_head, base) = world.head().await;
    assert!(first_head.watermark_hour < ERASED_INGEST_HOUR);

    let before = stored_hashes(&store).await;
    let at = hour_ns(ERASED_INGEST_HOUR) + 1;
    let points = vec![point("kept", at), point("erased", at)];
    write(&store, ERASED_INGEST_HOUR, points).await;
    let after = stored_hashes(&store).await;
    let superseded: BTreeSet<Vec<u8>> = after.difference(&before).cloned().collect();
    submit(&store, &request()).await;

    let now_ns = hour_ns(ERASED_INGEST_HOUR + 30);
    let hold = Arc::new(Hold::default());
    let folding = world.view(Some(Arc::clone(&hold)));
    let held_fold = world.fold(Arc::clone(&folding), now_ns, 2);
    let others = async {
        hold.reached.notified().await;
        let ids = SeededRng::new(7);
        let mut sights = ErasureFirstSights::default();
        assert!(!world.erasure_pass(&mut sights, &BOTH_HOURS, now_ns).await);

        let report = world.build_rollups(world.view(None), now_ns, &ids).await;
        assert_eq!((report.named, report.head_writes), (vec![DAY], 1));
        assert!(
            world.erasure_pass(&mut sights, &BOTH_HOURS, now_ns).await,
            ".done"
        );

        let day = world.named_days().await.remove(0);
        store.delete(&day.parts[0].key).await.expect("delete");
        let report = world.build_rollups(world.view(None), now_ns, &ids).await;
        assert_eq!((report.dropped, report.head_writes), (vec![DAY], 1));

        let (_, head, version) = world.head().await;
        assert_ne!(version, base, "the version did not come back");
        assert_ne!(head.folder_id, first_head.folder_id);
        let same_but_for_the_writer = SnapshotHead {
            folder_id: first_head.folder_id.clone(),
            ..head
        };
        assert_eq!(same_but_for_the_writer, first_head);
        hold.release.notify_one();
    };
    tokio::join!(held_fold, others);
    assert_eq!(
        folding.erased_hour_lists.load(Ordering::SeqCst),
        2,
        "the lost CAS makes the fold list the hour again"
    );
    assert!(!world.head_names_one_of(&superseded).await);
    assert_eq!(world.head().await.1.watermark_hour, ERASED_INGEST_HOUR + 27);
}

#[tokio::test(start_paused = true)]
async fn the_sweep_keeps_a_named_day_and_deletes_its_parts_once_dropped() {
    let now_ns = hour_ns(ERASED_INGEST_HOUR);
    let kept = point("kept", hour_ns(DAY_INGEST_HOUR));
    let world = settled_world(false, vec![kept], now_ns).await;
    let ids = SeededRng::new(7);
    let report = world.build_rollups(world.view(None), now_ns, &ids).await;
    assert_eq!(report.named, [DAY]);
    let named = world.named_days().await.remove(0);
    let first_manifest = world.head().await.1.rollups.expect("a manifest");

    // Every object is past the protection horizon: the store's clock is at 0.
    world.sweep_catalog(now_ns).await;
    assert!(world.stored(&named.parts[0].key).await);
    assert!(world.stored(&first_manifest.key).await);

    // A late record in the day's bucket.
    let late = point("kept", hour_ns(DAY_INGEST_HOUR) + 2);
    write_as(&world.store, 3, DAY_INGEST_HOUR, vec![late]).await;
    let later_ns = now_ns + HOUR_NS;
    world.fold(world.view(None), later_ns, 2).await;
    assert_eq!(world.named_days().await, []);
    assert!(world.stored(&named.parts[0].key).await);
    assert!(world.sweep_catalog(later_ns).await >= 2);
    assert!(!world.stored(&named.parts[0].key).await);
    assert!(!world.stored(&first_manifest.key).await);

    let report = world.build_rollups(world.view(None), later_ns, &ids).await;
    assert_eq!(report.named, [DAY]);
    let rebuilt = world.named_days().await.remove(0);
    assert_ne!(rebuilt.parts[0].key, named.parts[0].key);
    world.sweep_catalog(later_ns).await;
    assert!(world.stored(&rebuilt.parts[0].key).await);
}

/// When the erasure request of a built day lands.
#[derive(Debug, Clone, Copy, PartialEq)]
enum RequestLands {
    /// After the day is named.
    AfterTheNaming,
    /// Between the naming attempt's erasure listing and its CAS, with the
    /// rewrite of the bucket and the first sight of HEAD.
    BeforeTheCas,
}

/// Ingest, compaction, build, request, rewrite, fold, completion, sweep.
async fn erasure_through_a_built_day(lands: RequestLands) {
    let now_ns = hour_ns(ERASED_INGEST_HOUR);
    let erased = point("erased", hour_ns(DAY_INGEST_HOUR));
    let kept = point("kept", hour_ns(DAY_INGEST_HOUR));
    let world = settled_world(true, vec![erased, kept], now_ns).await;
    let store = &world.store;
    let ids = SeededRng::new(7);
    let mut sights = ErasureFirstSights::default();
    let both = BTreeSet::from(["erased".to_string(), "kept".to_string()]);

    match lands {
        RequestLands::AfterTheNaming => {
            let report = world.build_rollups(world.view(None), now_ns, &ids).await;
            assert_eq!(report.named, [DAY]);
            submit(store, &request_without_window()).await;
            assert!(
                !world
                    .erasure_pass(&mut sights, &[DAY_INGEST_HOUR], now_ns)
                    .await
            );
        }
        RequestLands::BeforeTheCas => {
            let hold = Arc::new(Hold::default());
            let naming = world.build_rollups(world.view(Some(Arc::clone(&hold))), now_ns, &ids);
            let request = async {
                hold.reached.notified().await;
                submit(store, &request_without_window()).await;
                assert!(
                    !world
                        .erasure_pass(&mut sights, &[DAY_INGEST_HOUR], now_ns)
                        .await
                );
                hold.release.notify_one();
            };
            let (report, ()) = tokio::join!(naming, request);
            assert_eq!(report.named, [DAY], "the attempt listed no request");
        }
    }
    // HEAD's version is another one than the first sight's, or stays; either
    // way it names the bucket's old object and the day built from it.
    let named = world.named_days().await.remove(0);
    assert_eq!(world.series_head_names().await, both);
    for _ in 0..2 {
        assert!(
            !world
                .erasure_pass(&mut sights, &[DAY_INGEST_HOUR], now_ns)
                .await,
            "{lands:?}"
        );
    }
    let report = world.build_rollups(world.view(None), now_ns, &ids).await;
    assert_eq!(report.head_writes, 0);

    let later_ns = now_ns + HOUR_NS;
    world.fold(world.view(None), later_ns, 2).await;
    assert_eq!(world.named_days().await, []);
    // The pass that first sees the new HEAD may be the one that answers.
    let mut done = false;
    for _ in 0..2 {
        done = done
            || world
                .erasure_pass(&mut sights, &[DAY_INGEST_HOUR], later_ns)
                .await;
    }
    assert!(done);
    write_done(store, &request_without_window(), later_ns).await;
    let kept = BTreeSet::from(["kept".to_string()]);
    assert_eq!(world.series_head_names().await, kept);

    // The request is still listed.
    let report = world.build_rollups(world.view(None), later_ns, &ids).await;
    let blocked = RollupDaySkip::ErasureListed {
        request_id: request().request_id,
    };
    assert_eq!(report.skipped.get(&DAY), Some(&blocked));

    world.sweep_catalog(later_ns).await;
    assert!(!world.stored(&named.parts[0].key).await);
    let key = keys::erasure_request_key_for(&request()).expect("key");
    store.delete(&key).await.expect("delete");
    let report = world.build_rollups(world.view(None), later_ns, &ids).await;
    assert_eq!(report.named, [DAY]);
    assert_eq!(world.series_head_names().await, kept);
}

#[tokio::test(start_paused = true)]
async fn an_erasure_through_a_built_day_leaves_no_named_value() {
    erasure_through_a_built_day(RequestLands::AfterTheNaming).await;
}

/// The request the naming attempt could not see: `.done` waits for the fold
/// that drops the day, although the naming write itself moved HEAD on.
#[tokio::test(start_paused = true)]
async fn a_request_acknowledged_after_the_last_listing_holds_its_done() {
    erasure_through_a_built_day(RequestLands::BeforeTheCas).await;
}
