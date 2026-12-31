//! Erasure completion under a catalog HEAD that names a rollup manifest
//! (ADR-4747, metrics rollup amendment; ADR-0118).
//!
//! A rollup row holds sample values, so a request's `.done` waits while the
//! manifest of the HEAD the check read lists a stale day that the request's
//! scope covers, and while that manifest cannot be read, whichever rewrite
//! record names the request and whether or not one does. No code path creates
//! a first manifest, so each test encodes the objects and publishes the HEAD
//! edition that names them itself.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common::*;
use ravel_catalog::{
    ROLLUP_HOURS_PER_DAY, ROLLUP_MANIFEST_MAGIC, RollupDay, RollupFloatRow, RollupFloatSample,
    RollupHourRow, RollupHourRows, RollupManifest, RollupPart, RollupSeries, RollupSeriesRows,
    decode_rollup_part, encode_rollup_manifest, encode_rollup_part, rollup_coverage_digest,
    rollup_manifest_object_key, rollup_part_object_key,
};
use ravel_commit::{erasure, keys, signal};
use ravel_maintain::erasure_rewrite::{
    ErasureFirstSights, bucket_erasure_completion_with_reach, gather_erasure_completion,
    judge_erasure_completion,
};
use ravel_maintain::{
    Bucket, BucketErasureCompletion, CompactorConfig, ErasureRewriteOutcome, FixedClock,
    MaintainMemo, NoLeases, PendingErasureRequest, RollupHold, SnapshotReachability,
    bucket_erasure_completion, erasure_rewrite_bucket, sweep_superseded,
    sweep_unreferenced_catalog_objects,
};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend, PageToken,
    PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotHead, SnapshotRollupRef};
use ravel_proto::commit::v1::{
    ErasureCompletion, ErasurePredicateMatcher, ErasureRequest, RetentionTombstone,
};
use ravel_types::{LabelSet, SeriesId, Signal, TenantHash};
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

const SIGNAL: Signal = Signal::Metrics;

/// The rewritten hour, 100 hours behind the fold watermark, so a fold of the
/// default reconcile window (26 hours) leaves its entries as they are.
const OLD_HOUR: u32 = HOUR - 100;
/// Another rewritten hour, of an earlier day than [`OLD_HOUR`].
const OTHER_HOUR: u32 = OLD_HOUR - 48;

/// The value of the erased sample. No other sample has it.
const ERASED: f64 = 987_654.25;

const HELD_LINE: &str = "erasure completion withheld by ";

/// The pinned-query window (ADR-1133) zeroed, so the superseded-input sweep
/// waits for the protection horizon alone.
fn cfg() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

fn head_key() -> String {
    format!(
        "t/{}/catalog/{}/HEAD",
        tenant_hash().to_hex(),
        SIGNAL.key_prefix()
    )
}

fn day_of(hour: u32) -> u32 {
    hour / 24
}

/// A pending request erasing the series named `name`.
fn pending(n: u128, name: &str) -> PendingErasureRequest {
    let id = Uuid::from_u128(0x5730_0000 + n);
    PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), SIGNAL, id).expect("dreq key"),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: signal::to_proto(SIGNAL) as i32,
            request_id: id.to_string(),
            created_unix_ns: sealed_now_ns(),
            predicate: vec![ErasurePredicateMatcher {
                key: "__name__".to_string(),
                value: name.to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        },
    }
}

fn ids(list: &[&PendingErasureRequest]) -> HashSet<String> {
    list.iter().map(|p| p.request.request_id.clone()).collect()
}

/// The series `hour` holds: one that stays and two that requests erase.
fn series_of(hour: u32) -> Vec<RawSeries> {
    let ns = i64::from(hour) * NS_PER_HOUR;
    vec![
        raw_series("keep", &[], &[(ns + 1_000, 1.0)]),
        raw_series("victim", &[], &[(ns + 2_000, 5.0), (ns + 3_000, ERASED)]),
        raw_series("victim2", &[], &[(ns + 4_000, 7.0)]),
    ]
}

async fn put(store: &dyn ObjectStoreBackend, key: &str, bytes: Bytes) {
    store
        .put(key, bytes, PutOptions::default())
        .await
        .expect("put");
}

async fn read_head(store: &dyn ObjectStoreBackend) -> SnapshotHead {
    ravel_catalog::decode_head(&get_full(store, &head_key()).await).expect("HEAD decodes")
}

/// Fold a HEAD at `now_ns`, re-listing `hours` whatever their age. A re-list
/// runs only in a fold that advances the watermark.
async fn fold(mem: &Arc<MemoryStore>, now_ns: i64, folder: u128, hours: &[u32]) -> SnapshotHead {
    let store: Arc<dyn ObjectStoreBackend> = mem.clone();
    let config = ravel_catalog::CatalogConfig {
        shard_count: SHARD + 1,
        ..Default::default()
    };
    let report = ravel_catalog::Catalog::new(store, config)
        .expect("catalog")
        .fold_with_refold_request(
            &tenant_hash(),
            SIGNAL,
            Uuid::from_u128(folder),
            now_ns,
            &[],
            None,
            &ravel_catalog::RefoldRequest::from_hours(hours.iter().copied()),
        )
        .await
        .expect("fold publishes a HEAD");
    assert_eq!(report.refold_hours_reconciled, hours.len(), "{report:?}");
    read_head(mem.as_ref()).await
}

/// Every snapshot entry the parts of `head` hold.
async fn entries_of(store: &dyn ObjectStoreBackend, head: &SnapshotHead) -> Vec<SnapshotEntry> {
    let limits = ravel_catalog::PartLimits {
        max_snapshot_part_bytes: ravel_catalog::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
    };
    let mut entries = Vec::new();
    for part in &head.parts {
        assert_eq!(part.retired_hours, Vec::<u32>::new());
        let bytes = get_full(store, &part.key).await;
        let part = ravel_catalog::decode_part(&bytes, &limits).expect("part decodes");
        entries.extend(part.entries.iter().cloned());
    }
    entries
}

/// The key of the data object `entry` names.
fn data_key(entry: &SnapshotEntry) -> String {
    let hash: [u8; 32] = entry.content_hash.as_slice().try_into().unwrap();
    if entry.level == 0 {
        let writer: [u8; 16] = entry.writer_id.as_slice().try_into().unwrap();
        return keys::data_key(
            &tenant_hash(),
            SIGNAL,
            entry.shard,
            Uuid::from_bytes(writer),
            entry.writer_epoch,
            entry.writer_seq,
            &hash,
        )
        .unwrap();
    }
    let inputs: [u8; 32] = entry.writer_id.as_slice().try_into().unwrap();
    keys::l1_part_key(
        &tenant_hash(),
        SIGNAL,
        entry.shard,
        entry.ingest_hour_bucket,
        &hex::encode(&inputs[..8]),
        u32::try_from(entry.writer_epoch).unwrap(),
        &hex::encode(&hash[..8]),
    )
    .unwrap()
}

/// The float row of `samples`, ascending by timestamp.
fn float_row(samples: &[(i64, f64)]) -> RollupFloatRow {
    let at = |i: usize| RollupFloatSample {
        ts_ns: samples[i].0,
        value: samples[i].1,
    };
    let values = || samples.iter().map(|s| s.1);
    let resets: Vec<f64> = samples
        .windows(2)
        .filter(|w| w[1].1 < w[0].1)
        .map(|w| w[0].1)
        .collect();
    RollupFloatRow {
        sample_count: samples.len() as u64,
        resets: resets.len() as u64,
        changes: samples
            .windows(2)
            .filter(|w| w[1].1.to_bits() != w[0].1.to_bits())
            .count() as u64,
        min: values().fold(f64::INFINITY, f64::min),
        max: values().fold(f64::NEG_INFINITY, f64::max),
        first: at(0),
        last: at(samples.len() - 1),
        second_last: (samples.len() >= 2).then(|| at(samples.len() - 2)),
        reset_correction: resets.iter().sum::<f64>() + 0.0,
    }
}

/// Build and PUT the rollup part of `day` from what `head` names, as a fold
/// that published `head` would, and return the day's manifest entry.
async fn build_day(store: &dyn ObjectStoreBackend, head: &SnapshotHead, day: u32) -> RollupDay {
    let labels: BTreeMap<[u8; 16], (SeriesId, LabelSet)> = series_of(OLD_HOUR)
        .into_iter()
        .map(|(id, labels, _)| (id.0, (id, labels)))
        .collect();
    let mut sources = vec![BTreeSet::new(); ROLLUP_HOURS_PER_DAY];
    let mut ingest_hours = BTreeSet::new();
    let mut samples: BTreeMap<[u8; 16], BTreeMap<i64, f64>> = BTreeMap::new();
    let start = |hour: usize| (i64::from(day) * 24 + hour as i64) * NS_PER_HOUR;
    for entry in entries_of(store, head).await {
        let mut in_day = false;
        for (hour, hashes) in sources.iter_mut().enumerate() {
            if entry.max_event_ts_ns > start(hour) && entry.min_event_ts_ns <= start(hour + 1) {
                let hash: [u8; 32] = entry.content_hash.as_slice().try_into().unwrap();
                hashes.insert(hash);
                in_day = true;
            }
        }
        if !in_day {
            continue;
        }
        ingest_hours.insert(entry.ingest_hour_bucket);
        for (id, list) in read_scalar_samples(&get_full(store, &data_key(&entry)).await) {
            let of_series = samples.entry(id).or_default();
            of_series.extend(
                list.into_iter()
                    .map(|(ts, bits)| (ts, f64::from_bits(bits))),
            );
        }
    }
    let series = samples
        .into_iter()
        .map(|(id, samples)| {
            let (series_id, labels) = labels[&id].clone();
            let mut hours: RollupHourRows = Default::default();
            for (hour, row) in hours.iter_mut().enumerate() {
                let of_hour: Vec<(i64, f64)> = samples
                    .range(start(hour) + 1..=start(hour + 1))
                    .map(|(ts, value)| (*ts, *value))
                    .collect();
                if !of_hour.is_empty() {
                    *row = Some(RollupHourRow::Float(float_row(&of_hour)));
                }
            }
            RollupSeriesRows {
                series: RollupSeries { series_id, labels },
                hours,
            }
        })
        .collect();
    let hour_sources: Vec<Vec<[u8; 32]>> = sources
        .into_iter()
        .map(|s| s.into_iter().collect())
        .collect();
    let (min_ingest_hour, max_ingest_hour) = (
        *ingest_hours.first().unwrap(),
        *ingest_hours.last().unwrap(),
    );
    let mut coverage_digests = [[0; 32]; ROLLUP_HOURS_PER_DAY];
    for (digest, sources) in coverage_digests.iter_mut().zip(&hour_sources) {
        *digest = rollup_coverage_digest(sources).expect("ascending");
    }
    let part = encode_rollup_part(&RollupPart {
        tenant_hash: tenant_hash().0,
        day,
        min_ingest_hour,
        max_ingest_hour,
        hour_sources,
        series,
    })
    .expect("a valid rollup part");
    put(store, &part.part_ref.key, part.bytes.into()).await;
    RollupDay {
        day,
        coverage_digests,
        min_ingest_hour,
        max_ingest_hour,
        parts: vec![part.part_ref],
    }
}

/// PUT a manifest of `days`, ascending, and return the reference to it.
async fn put_manifest(
    store: &dyn ObjectStoreBackend,
    head: &SnapshotHead,
    days: Vec<RollupDay>,
) -> SnapshotRollupRef {
    let encoded = encode_rollup_manifest(&RollupManifest {
        tenant_hash: tenant_hash().0,
        days,
    })
    .expect("a valid manifest");
    let key = rollup_manifest_object_key(&tenant_hash(), head.watermark_hour, &encoded.blake3);
    let reference = SnapshotRollupRef {
        key: key.clone(),
        blake3: encoded.blake3.to_vec(),
        size: encoded.bytes.len() as u64,
    };
    put(store, &key, encoded.bytes.into()).await;
    reference
}

/// PUT `bytes` at `key` and return the reference that names them.
async fn put_naming(store: &dyn ObjectStoreBackend, key: &str, bytes: Bytes) -> SnapshotRollupRef {
    let reference = SnapshotRollupRef {
        key: key.to_string(),
        blake3: blake3::hash(&bytes).as_bytes().to_vec(),
        size: bytes.len() as u64,
    };
    put(store, key, bytes).await;
    reference
}

/// `manifest` with its envelope version one higher.
fn newer_version(manifest: &Bytes) -> Bytes {
    let mut newer = manifest.to_vec();
    newer[ROLLUP_MANIFEST_MAGIC.len()] += 1;
    newer.into()
}

/// The bytes of `head` naming `rollups`.
fn edition(head: &SnapshotHead, rollups: Option<&SnapshotRollupRef>) -> Bytes {
    let mut head = head.clone();
    head.rollups = rollups.cloned();
    head.format_version = ravel_catalog::head_format_version_for(&head);
    assert_eq!(head.format_version == 3, rollups.is_some());
    ravel_catalog::encode_head(&head)
        .expect("HEAD encodes")
        .into()
}

/// PUT a manifest of `days` and the edition of `head` that names it.
async fn publish(
    store: &dyn ObjectStoreBackend,
    head: &SnapshotHead,
    days: Vec<RollupDay>,
) -> SnapshotRollupRef {
    let reference = put_manifest(store, head, days).await;
    put(store, &head_key(), edition(head, Some(&reference))).await;
    reference
}

/// Rewrite `hour` for `requests`.
async fn rewrite(store: &dyn ObjectStoreBackend, hour: u32, requests: &[PendingErasureRequest]) {
    let mut memo = MaintainMemo::with_default_interval();
    let outcome = erasure_rewrite_bucket(
        store,
        &FixedClock::new(sealed_now_ns()),
        &cfg(),
        &NoLeases,
        &bucket_at(hour),
        requests,
        &mut memo,
    )
    .await
    .expect("rewrite");
    assert!(
        matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
        "{outcome:?}"
    );
}

/// Buckets whose rows requests erased, with the HEAD of before the rewrites
/// and the HEAD of a fold that re-listed every rewritten hour. The store's
/// HEAD is the later one, and neither names a manifest.
struct Rewritten {
    mem: Arc<MemoryStore>,
    before: SnapshotHead,
    after: SnapshotHead,
}

impl Rewritten {
    async fn new(hours: &[u32], requests: &[PendingErasureRequest]) -> Self {
        let mem = Arc::new(MemoryStore::new());
        seed(&mem, hours).await;
        let before = fold(&mem, sealed_now_ns(), 1, &[]).await;
        for &hour in hours {
            rewrite(mem.as_ref(), hour, requests).await;
        }
        let after = fold(&mem, sealed_now_ns() + 3 * NS_PER_HOUR, 2, hours).await;
        Rewritten { mem, before, after }
    }
}

/// An instant past the protection horizon of every rewrite of [`Rewritten`].
fn past_horizon() -> i64 {
    sealed_now_ns() + cfg().protection_horizon_ns + NS_PER_HOUR
}

impl Rewritten {
    /// Run the superseded-input sweep past the horizon, and check that the one
    /// input of each of `hours` is gone: its commit record and its data object.
    async fn sweep_inputs(&self, hours: &[u32]) {
        let mem = self.mem.as_ref();
        let inputs: Vec<String> = entries_of(mem, &self.before)
            .await
            .iter()
            .filter(|entry| hours.contains(&entry.ingest_hour_bucket))
            .map(data_key)
            .collect();
        assert_eq!(inputs.len(), hours.len());
        let swept = sweep_superseded(
            mem,
            &FixedClock::new(past_horizon()),
            &cfg(),
            &NoLeases,
            &tenant_hash(),
            SIGNAL,
            SHARD,
        )
        .await
        .expect("superseded sweep");
        assert_eq!(
            (swept.records_deleted, swept.data_deleted),
            (hours.len(), hours.len())
        );
        for key in inputs {
            assert!(
                matches!(mem.head(&key).await, Err(StoreError::NotFound)),
                "{key} is still stored"
            );
        }
    }
}

/// One L0 input in each of `hours`, and one in [`HOUR`] that puts the fold
/// watermark there.
async fn seed(mem: &Arc<MemoryStore>, hours: &[u32]) {
    for (n, &hour) in hours.iter().chain([&HOUR]).enumerate() {
        let writer = Uuid::from_u128(0xA0 + n as u128);
        let spec = InputSpec::new_at(hour, writer, 1, 1, series_of(hour));
        seed_input(mem.as_ref(), &spec).await;
    }
}

async fn complete(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    requests: &[PendingErasureRequest],
) -> BucketErasureCompletion {
    let clock = FixedClock::new(sealed_now_ns());
    bucket_erasure_completion(store, &clock, &cfg(), &NoLeases, bucket, requests)
        .await
        .expect("completion")
}

fn assert_clear(outcome: &BucketErasureCompletion, what: &str) {
    assert_eq!(outcome, &BucketErasureCompletion::default(), "{what}");
}

/// `requests` are withheld by `hold` and by nothing else.
fn assert_held(
    outcome: &BucketErasureCompletion,
    requests: &[&PendingErasureRequest],
    hold: RollupHold,
    what: &str,
) {
    let expected = BucketErasureCompletion {
        blocked: ids(requests),
        blocked_by_head: ids(requests),
        held_by_rollup: ids(requests).into_iter().map(|id| (id, hold)).collect(),
        ..Default::default()
    };
    assert_eq!(outcome, &expected, "{what}");
}

/// Installs `replacement` as HEAD once the first GET of HEAD has answered.
struct SwapAfterFirstHeadGet {
    inner: Arc<MemoryStore>,
    replacement: Bytes,
    swapped: AtomicBool,
}

#[async_trait::async_trait]
impl ObjectStoreBackend for SwapAfterFirstHeadGet {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        let got = self.inner.get(key, range).await;
        if key == head_key() && !self.swapped.swap(true, Ordering::SeqCst) {
            put(self.inner.as_ref(), key, self.replacement.clone()).await;
        }
        got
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

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

/// HEAD's entries are the rewritten ones, so the entry check is clear, and its
/// manifest still lists the day built before the rewrite. The request waits
/// until a HEAD edition drops the day, whether the edition names no manifest
/// or one that lists another day.
///
/// In the second leg HEAD is replaced right after the check read it, by an
/// edition whose entries give the day's digests. Rules out a check that skips
/// the digests when the entry check is clear, and one that compares them with
/// a HEAD read later than the one it judged.
#[tokio::test]
async fn completion_is_withheld_while_a_named_day_is_stale_over_a_rewritten_bucket() {
    let request = pending(0, "victim");
    let requests = std::slice::from_ref(&request);
    let world = Rewritten::new(&[OLD_HOUR], requests).await;
    let (mem, bucket) = (world.mem.as_ref(), bucket_at(OLD_HOUR));
    assert_clear(
        &complete(mem, &bucket, requests).await,
        "a HEAD that names no manifest",
    );

    let stale = build_day(mem, &world.before, day_of(OLD_HOUR)).await;
    let manifest = publish(mem, &world.after, vec![stale]).await;
    assert_held(
        &complete(mem, &bucket, requests).await,
        &[&request],
        RollupHold::StaleDay,
        "a stale day",
    );

    let racing = SwapAfterFirstHeadGet {
        inner: world.mem.clone(),
        replacement: edition(&world.before, Some(&manifest)),
        swapped: AtomicBool::new(false),
    };
    assert_held(
        &complete(&racing, &bucket, requests).await,
        &[&request],
        RollupHold::StaleDay,
        "a HEAD replaced after the read",
    );
    assert!(racing.swapped.load(Ordering::SeqCst));

    let recent = build_day(mem, &world.after, day_of(HOUR)).await;
    publish(mem, &world.after, vec![recent]).await;
    assert_clear(
        &complete(mem, &bucket, requests).await,
        "a manifest that lists another day",
    );
    put(mem, &head_key(), edition(&world.after, None)).await;
    assert_clear(&complete(mem, &bucket, requests).await, "no manifest");
}

/// The manifest lists the rewritten bucket's day, built from the entries HEAD
/// names now. The check read it, and the request is clear.
#[tokio::test]
async fn completion_is_not_withheld_when_every_digest_matches() {
    let request = pending(0, "victim");
    let requests = std::slice::from_ref(&request);
    let world = Rewritten::new(&[OLD_HOUR], requests).await;
    let day = build_day(world.mem.as_ref(), &world.after, day_of(OLD_HOUR)).await;
    assert_eq!(
        (day.min_ingest_hour, day.max_ingest_hour),
        (OLD_HOUR, OLD_HOUR)
    );
    let manifest = publish(world.mem.as_ref(), &world.after, vec![day]).await;

    let store = CountingStore::new(world.mem.clone());
    assert_clear(
        &complete(&store, &bucket_at(OLD_HOUR), requests).await,
        "every digest matches",
    );
    assert_eq!(store.gets(&manifest.key), 1);
}

/// One request rewrote two buckets, of two days. The manifest lists both days
/// and the earlier one is stale: only its bucket is withheld.
///
/// Rules out a check that blocks every request under a named manifest.
#[tokio::test]
async fn completion_is_not_withheld_by_a_stale_day_over_another_bucket() {
    let request = pending(0, "victim");
    let requests = std::slice::from_ref(&request);
    let world = Rewritten::new(&[OTHER_HOUR, OLD_HOUR], requests).await;
    let mem = world.mem.as_ref();
    let stale = build_day(mem, &world.before, day_of(OTHER_HOUR)).await;
    let current = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
    publish(mem, &world.after, vec![stale, current]).await;

    assert_clear(
        &complete(mem, &bucket_at(OLD_HOUR), requests).await,
        "the bucket whose day is current",
    );
    assert_held(
        &complete(mem, &bucket_at(OTHER_HOUR), requests).await,
        &[&request],
        RollupHold::StaleDay,
        "the bucket whose day is stale",
    );
}

/// The manifest lists a day whose digests match, so only the failure to read
/// it can withhold the request, and the request is clear once it is readable.
#[tokio::test]
async fn completion_is_withheld_when_the_manifest_cannot_be_read() {
    let request = pending(0, "victim");
    let requests = std::slice::from_ref(&request);
    let world = Rewritten::new(&[OLD_HOUR], requests).await;
    let (mem, bucket) = (world.mem.as_ref(), bucket_at(OLD_HOUR));
    let day = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
    let manifest = publish(mem, &world.after, vec![day]).await;
    let good = get_full(mem, &manifest.key).await;
    let unreadable = RollupHold::ManifestUnreadable;

    mem.delete(&manifest.key).await.unwrap();
    let missing = complete(mem, &bucket, requests).await;
    assert_held(&missing, &[&request], unreadable, "not found");

    // Bytes the reference does not name, then the same bytes under a reference
    // that names them.
    let garbage = Bytes::from_static(b"not a manifest");
    put(mem, &manifest.key, garbage.clone()).await;
    let mismatched = complete(mem, &bucket, requests).await;
    assert_held(&mismatched, &[&request], unreadable, "another object");
    let naming_garbage = SnapshotRollupRef {
        key: manifest.key.clone(),
        blake3: blake3::hash(&garbage).as_bytes().to_vec(),
        size: garbage.len() as u64,
    };
    put(
        mem,
        &head_key(),
        edition(&world.after, Some(&naming_garbage)),
    )
    .await;
    let undecodable = complete(mem, &bucket, requests).await;
    assert_held(&undecodable, &[&request], unreadable, "undecodable");

    // Each of these has the size and blake3 its reference names.
    let mut flipped = good.to_vec();
    *flipped.last_mut().unwrap() ^= 1;
    let foreign = TenantHash([9; 16]);
    let mut day = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
    for part in &mut day.parts {
        part.key = rollup_part_object_key(&foreign, day.day, &part.blake3);
    }
    let foreign = encode_rollup_manifest(&RollupManifest {
        tenant_hash: foreign.0,
        days: vec![day],
    })
    .expect("a valid manifest of another tenant");
    for (bytes, cause) in [
        (newer_version(&good), "newer version"),
        (flipped.into(), "checksum mismatch"),
        (foreign.bytes.into(), "foreign tenant"),
    ] {
        let naming = put_naming(mem, &manifest.key, bytes).await;
        put(mem, &head_key(), edition(&world.after, Some(&naming))).await;
        let refused = complete(mem, &bucket, requests).await;
        assert_held(&refused, &[&request], unreadable, cause);
    }

    put(mem, &manifest.key, good).await;
    put(mem, &head_key(), edition(&world.after, Some(&manifest))).await;
    let rule = Rule::new(Op::Get, ScriptedFault::Timeout).with_key_contains(manifest.key.clone());
    let faulted = FaultStore::new(world.mem.clone(), FaultPlan::empty().with_rule(rule));
    let failed = complete(&faulted, &bucket, requests).await;
    assert_held(&failed, &[&request], unreadable, "a failed GET");
    assert_eq!(
        faulted.fault_count(Op::Get, FaultKind::Timeout),
        1,
        "one GET, no retry"
    );

    assert_clear(
        &complete(mem, &bucket, requests).await,
        "a readable manifest",
    );
}

/// Three rewritten buckets and two requests through one cache: one GET of
/// HEAD, one of the manifest and one of each snapshot part, whether the
/// manifest is readable or not. The manifest adds that one GET and no LIST,
/// PUT or DELETE. A bucket whose own rows block both requests reads none, and the
/// per-call entry point reads HEAD and the manifest once a bucket.
///
/// Rules out a GET of the manifest per bucket, per request or per day.
#[tokio::test]
async fn completion_reads_the_rollup_manifest_once_per_head_read() {
    let requests = [pending(0, "victim"), pending(1, "victim2")];
    let both = [&requests[0], &requests[1]];
    let hours = [OLD_HOUR, OLD_HOUR + 1, OLD_HOUR + 2];
    let world = Rewritten::new(&hours, &requests).await;
    let mem = world.mem.as_ref();
    let clock = FixedClock::new(sealed_now_ns());
    let current = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
    let recent = build_day(mem, &world.after, day_of(HOUR)).await;
    let manifest = publish(mem, &world.after, vec![current, recent]).await;
    let parts = world.after.parts.len() as u64;

    let mut without_manifest = None;
    for (what, readable) in [("readable", true), ("missing", false)] {
        if !readable {
            mem.delete(&manifest.key).await.unwrap();
        }
        let store = CountingStore::new(world.mem.clone());
        let mut reach = SnapshotReachability::new();
        for hour in hours {
            let out = bucket_erasure_completion_with_reach(
                &mut reach,
                &store,
                &clock,
                &cfg(),
                &NoLeases,
                &bucket_at(hour),
                &requests,
            )
            .await
            .expect("completion");
            if readable {
                assert_clear(&out, what);
            } else {
                assert_held(&out, &both, RollupHold::ManifestUnreadable, what);
            }
        }
        assert_eq!(store.gets(&head_key()), 1, "{what}");
        assert_eq!(store.gets(&manifest.key), 1, "{what}");
        let catalog = CountingStore::<Arc<MemoryStore>>::total(&store.gets_matching("/catalog/"));
        assert_eq!(catalog, 2 + parts, "{what}: {:?}", store.gets_matching(""));
        assert_eq!(store.lists_matching("/catalog/"), BTreeMap::new());
        assert_eq!(store.puts_matching(""), BTreeMap::new());
        assert_eq!(store.deletes_matching(""), BTreeMap::new());
        let elsewhere = |counts: BTreeMap<String, u64>| -> BTreeMap<String, u64> {
            counts
                .into_iter()
                .filter(|(key, _)| !key.contains("/catalog/"))
                .collect()
        };
        let rest = (elsewhere(store.gets_matching("")), store.lists_matching(""));
        assert_eq!(without_manifest.get_or_insert(rest.clone()), &rest);
    }

    // The same buckets under the HEAD that names no manifest: the requests
    // outside the catalog are the same, and the catalog GETs are one fewer.
    put(mem, &head_key(), edition(&world.after, None)).await;
    let store = CountingStore::new(world.mem.clone());
    let mut reach = SnapshotReachability::new();
    for hour in hours {
        let out = bucket_erasure_completion_with_reach(
            &mut reach,
            &store,
            &clock,
            &cfg(),
            &NoLeases,
            &bucket_at(hour),
            &requests,
        )
        .await
        .expect("completion");
        assert_clear(&out, "no manifest");
    }
    let catalog = CountingStore::<Arc<MemoryStore>>::total(&store.gets_matching("/catalog/"));
    assert_eq!(catalog, 1 + parts);
    let (gets, lists) = without_manifest.expect("two legs ran");
    let mut plain_gets = store.gets_matching("");
    plain_gets.retain(|key, _| !key.contains("/catalog/"));
    assert_eq!(plain_gets, gets);
    assert_eq!(store.lists_matching(""), lists);

    // The manifest is still missing, so a read of it would withhold.
    put(mem, &head_key(), edition(&world.after, Some(&manifest))).await;
    let store = CountingStore::new(world.mem.clone());
    let unrewritten = complete(&store, &bucket_at(HOUR), &requests).await;
    assert_eq!(unrewritten.held_by_rollup, HashMap::new());
    assert_eq!(store.gets_matching("/catalog/"), BTreeMap::new());

    let store = CountingStore::new(world.mem.clone());
    for hour in hours {
        complete(&store, &bucket_at(hour), &requests).await;
    }
    assert_eq!(
        (store.gets(&head_key()), store.gets(&manifest.key)),
        (3, 3),
        "one of each a call"
    );
}

/// PUT a retention tombstone in the bucket of `hour`.
async fn put_tombstone(store: &dyn ObjectStoreBackend, hour: u32) {
    let tombstone = RetentionTombstone {
        format_version: 1,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: signal::to_proto(SIGNAL) as i32,
        shard: SHARD,
        ingest_hour_bucket: hour,
        retired_at_ns: 0,
        retention_window_ns: 0,
        record_count_observed: 0,
    };
    let key = keys::retention_tombstone_key_for(&tombstone).unwrap();
    let bytes = ravel_commit::record::encode_tombstone(&tombstone);
    put(store, &key, bytes).await;
}

/// The bucket was rewritten and then retired. HEAD names a manifest the store
/// does not hold, which withholds the request until the tombstone lands; then
/// the bucket is clear and neither HEAD nor the manifest is read.
#[tokio::test]
async fn a_tombstoned_bucket_completes_without_reading_the_manifest() {
    let request = pending(0, "victim");
    let requests = std::slice::from_ref(&request);
    let world = Rewritten::new(&[OLD_HOUR], requests).await;
    let (mem, bucket) = (world.mem.as_ref(), bucket_at(OLD_HOUR));
    let day = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
    let manifest = publish(mem, &world.after, vec![day]).await;
    mem.delete(&manifest.key).await.unwrap();
    assert_held(
        &complete(mem, &bucket, requests).await,
        &[&request],
        RollupHold::ManifestUnreadable,
        "before the tombstone",
    );

    put_tombstone(mem, OLD_HOUR).await;
    let store = CountingStore::new(world.mem.clone());
    assert_clear(&complete(&store, &bucket, requests).await, "retired");
    assert_eq!(store.gets_matching("/catalog/"), BTreeMap::new());
}

/// The manifest lists the day built before the rewrite. The superseded-input
/// sweep, which does not read the manifest, deletes the rewrite's inputs, so the
/// next pass has no chain to gate. `.done` still waits, until a HEAD without the
/// day is published.
///
/// Rules out a check that judges the manifest only for a request with a gated
/// chain.
#[tokio::test]
async fn the_rollup_hold_outlives_the_superseded_inputs_stale_day() {
    let request = pending(0, "victim");
    let requests = std::slice::from_ref(&request);
    let id = request.request.request_id.clone();
    let hours = [OLD_HOUR];
    let world = Rewritten::new(&hours, requests).await;
    let mem = world.mem.as_ref();
    let stale = build_day(mem, &world.before, day_of(OLD_HOUR)).await;
    let part = stale.parts[0].key.clone();
    assert!(holds_erased(mem, &part).await, "the part holds the value");
    publish(mem, &world.after, vec![stale]).await;
    let held = (false, HashMap::from([(id, RollupHold::StaleDay)]));

    let mut sights = ErasureFirstSights::default();
    let now = past_horizon();
    let with_inputs = erasure_pass(mem, &mut sights, now, &hours, &request).await;
    assert_eq!(with_inputs, held);
    world.sweep_inputs(&hours).await;
    let without_inputs = erasure_pass(mem, &mut sights, now, &hours, &request).await;
    assert_eq!(without_inputs, held, "the inputs are gone");
    assert_held(
        &complete(mem, &bucket_at(OLD_HOUR), requests).await,
        &[&request],
        RollupHold::StaleDay,
        "the per-call entry point",
    );
    assert!(named_by_head(mem).await.contains(&part));

    let recent = build_day(mem, &world.after, day_of(HOUR)).await;
    publish(mem, &world.after, vec![recent]).await;
    let released = erasure_pass(mem, &mut sights, now, &hours, &request).await;
    assert_eq!(released, (true, HashMap::new()));
    assert!(!named_by_head(mem).await.contains(&part));
}

/// As above under a manifest the check cannot use, whose day is current: one
/// the store does not hold, and one of a newer version. A readable manifest
/// whose digests match releases the request.
#[tokio::test]
async fn the_rollup_hold_outlives_the_superseded_inputs_unreadable_manifest() {
    let request = pending(0, "victim");
    let requests = std::slice::from_ref(&request);
    let id = request.request.request_id.clone();
    let held = (false, HashMap::from([(id, RollupHold::ManifestUnreadable)]));
    let hours = [OLD_HOUR];
    let now = past_horizon();
    for newer in [false, true] {
        let world = Rewritten::new(&hours, requests).await;
        let mem = world.mem.as_ref();
        let day = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
        let manifest = publish(mem, &world.after, vec![day]).await;
        let good = get_full(mem, &manifest.key).await;
        if newer {
            let naming = put_naming(mem, &manifest.key, newer_version(&good)).await;
            put(mem, &head_key(), edition(&world.after, Some(&naming))).await;
        } else {
            mem.delete(&manifest.key).await.unwrap();
        }

        let mut sights = ErasureFirstSights::default();
        let with_inputs = erasure_pass(mem, &mut sights, now, &hours, &request).await;
        assert_eq!(with_inputs, held, "newer version: {newer}");
        world.sweep_inputs(&hours).await;
        let without_inputs = erasure_pass(mem, &mut sights, now, &hours, &request).await;
        assert_eq!(without_inputs, held, "inputs gone, newer version: {newer}");

        put(mem, &manifest.key, good).await;
        put(mem, &head_key(), edition(&world.after, Some(&manifest))).await;
        let released = erasure_pass(mem, &mut sights, now, &hours, &request).await;
        assert_eq!(released, (true, HashMap::new()), "newer version: {newer}");
    }
}

/// With no superseded input left, a HEAD that does not decode, and one of a
/// newer version, withhold the request with a cause of their own, and so does a
/// snapshot part that is missing when a listed day has to be compared. An absent
/// HEAD and one that names no manifest hold nothing.
#[tokio::test]
async fn an_undecodable_head_withholds_done_for_an_ungated_request() {
    let request = pending(0, "victim");
    let requests = std::slice::from_ref(&request);
    let world = Rewritten::new(&[OLD_HOUR], requests).await;
    let (mem, bucket) = (world.mem.as_ref(), bucket_at(OLD_HOUR));
    world.sweep_inputs(&[OLD_HOUR]).await;
    assert_clear(&complete(mem, &bucket, requests).await, "no manifest");

    let mut newer = world.after.clone();
    newer.format_version = 4;
    let newer = Bytes::from(prost::Message::encode_to_vec(&newer));
    for (head, what) in [
        (Bytes::from_static(b"not a HEAD"), "undecodable"),
        (newer, "newer version"),
    ] {
        assert!(ravel_catalog::decode_head(&head).is_err(), "{what}");
        put(mem, &head_key(), head).await;
        let store = CountingStore::new(world.mem.clone());
        let held = complete(&store, &bucket, requests).await;
        assert_held(&held, &[&request], RollupHold::HeadUnreadable, what);
        for out in judge_all(mem, &[OLD_HOUR], requests).await {
            assert_held(&out, &[&request], RollupHold::HeadUnreadable, what);
        }
        assert_eq!(
            store.gets_matching("/catalog/"),
            BTreeMap::from([(head_key(), 1)]),
            "{what}"
        );
    }

    let day = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
    publish(mem, &world.after, vec![day]).await;
    assert_clear(&complete(mem, &bucket, requests).await, "a current day");
    mem.delete(&world.after.parts[0].key).await.unwrap();
    assert_held(
        &complete(mem, &bucket, requests).await,
        &[&request],
        RollupHold::HeadUnreadable,
        "a missing snapshot part",
    );

    mem.delete(&head_key()).await.unwrap();
    assert_clear(&complete(mem, &bucket, requests).await, "no HEAD");
}

/// Gather and judge each of `hours` for `requests` through one cache, as the
/// server's pass does.
async fn judge_all(
    store: &dyn ObjectStoreBackend,
    hours: &[u32],
    requests: &[PendingErasureRequest],
) -> Vec<BucketErasureCompletion> {
    let clock = FixedClock::new(past_horizon());
    let mut sights = ErasureFirstSights::default();
    let mut gathered = Vec::new();
    for &hour in hours {
        let bucket = bucket_at(hour);
        let one = gather_erasure_completion(
            &mut sights,
            store,
            &clock,
            &cfg(),
            &NoLeases,
            &bucket,
            requests,
        )
        .await
        .expect("gather");
        gathered.push(one);
    }
    let mut reach = SnapshotReachability::new();
    let mut judged = Vec::new();
    for one in &gathered {
        judged.push(
            judge_erasure_completion(&mut reach, &mut sights, store, one)
                .await
                .expect("judge"),
        );
    }
    judged
}

/// A request whose window reaches no record, so no rewrite record names it, is
/// pending beside one that rewrote a bucket. It waits while HEAD names a
/// manifest the store does not hold, since nothing tells which days that one
/// lists, whether or not the other request's inputs are still stored. Under a
/// readable manifest whose one stale day its window misses, only the other
/// request waits.
#[tokio::test]
async fn a_request_with_no_rewrite_is_judged_by_the_manifest() {
    let rewrote = pending(0, "victim");
    let mut idle = pending(1, "victim2");
    (idle.request.window_start_ns, idle.request.window_end_ns) = (1, 2);
    let world = Rewritten::new(&[OLD_HOUR], std::slice::from_ref(&rewrote)).await;
    let mem = world.mem.as_ref();
    let both = [rewrote.clone(), idle.clone()];
    let requests = std::slice::from_ref(&idle);

    for swept in [false, true] {
        if swept {
            world.sweep_inputs(&[OLD_HOUR]).await;
        }
        let recent = build_day(mem, &world.after, day_of(HOUR)).await;
        let manifest = publish(mem, &world.after, vec![recent]).await;
        mem.delete(&manifest.key).await.unwrap();
        let unreadable = RollupHold::ManifestUnreadable;
        for out in judge_all(mem, &[OLD_HOUR, HOUR], requests).await {
            assert_held(&out, &[&idle], unreadable, "the server's path");
        }
        for hour in [OLD_HOUR, HOUR] {
            let out = complete(mem, &bucket_at(hour), requests).await;
            assert_held(&out, &[&idle], unreadable, "per call");
        }
        assert_held(
            &complete(mem, &bucket_at(OLD_HOUR), &both).await,
            &[&rewrote, &idle],
            unreadable,
            "beside the request that rewrote the bucket",
        );
    }

    let stale = RollupDay {
        coverage_digests: [[0xee; 32]; ROLLUP_HOURS_PER_DAY],
        ..build_day(mem, &world.after, day_of(OLD_HOUR)).await
    };
    publish(mem, &world.after, vec![stale]).await;
    assert_held(
        &complete(mem, &bucket_at(OLD_HOUR), &both).await,
        &[&rewrote],
        RollupHold::StaleDay,
        "a day the window misses",
    );
}

/// Two requests rewrote three buckets and no superseded input is left. A pass
/// costs one GET of HEAD and one of the manifest, plus one of each snapshot part
/// only when the manifest lists a day over a rewritten bucket. It costs one GET
/// of HEAD alone when HEAD names no manifest, and none once each bucket holds a
/// retention tombstone. It issues no other catalog request.
///
/// Rules out a read of HEAD or the manifest per request or per bucket, and a
/// digest computed for a day no judged request rewrote a bucket of.
#[tokio::test]
async fn a_request_with_no_gated_chain_costs_one_head_read_and_one_manifest_get() {
    let requests = [pending(0, "victim"), pending(1, "victim2")];
    let hours = [OLD_HOUR, OLD_HOUR + 1, OLD_HOUR + 2];
    let world = Rewritten::new(&hours, &requests).await;
    let mem = world.mem.as_ref();
    world.sweep_inputs(&hours).await;
    let current = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
    let recent = build_day(mem, &world.after, day_of(HOUR)).await;
    assert!(recent.min_ingest_hour > OLD_HOUR + 2);
    let parts: Vec<String> = world.after.parts.iter().map(|p| p.key.clone()).collect();
    assert!(!parts.is_empty());

    let once = |keys: Vec<String>| -> BTreeMap<String, u64> {
        keys.into_iter().map(|key| (key, 1)).collect()
    };
    let requests = &requests;
    let catalog_gets = |what: &'static str| {
        let store = CountingStore::new(world.mem.clone());
        async move {
            for out in judge_all(&store, &hours, requests).await {
                assert_clear(&out, what);
            }
            assert_eq!(store.lists_matching("/catalog/"), BTreeMap::new(), "{what}");
            assert_eq!(store.puts_matching(""), BTreeMap::new(), "{what}");
            assert_eq!(store.deletes_matching(""), BTreeMap::new(), "{what}");
            store.gets_matching("/catalog/")
        }
    };

    let manifest = publish(mem, &world.after, vec![current, recent.clone()]).await;
    let mut expected = vec![head_key(), manifest.key];
    expected.extend(parts);
    assert_eq!(catalog_gets("a day over the buckets").await, once(expected));

    let manifest = publish(mem, &world.after, vec![recent]).await;
    assert_eq!(
        catalog_gets("a day over another bucket").await,
        once(vec![head_key(), manifest.key])
    );

    put(mem, &head_key(), edition(&world.after, None)).await;
    assert_eq!(catalog_gets("no manifest").await, once(vec![head_key()]));

    for hour in hours {
        put_tombstone(mem, hour).await;
    }
    assert_eq!(catalog_gets("retired").await, BTreeMap::new());
}

/// Everything the global subscriber wrote. A thread's own subscriber could
/// miss an event whose callsite another test's thread reached first.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Captured {
    type Writer = Captured;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

impl Captured {
    /// The lines holding [`HELD_LINE`] and `request_id` since the last call.
    fn take_held(&self, request_id: &str) -> Vec<String> {
        let bytes = std::mem::take(&mut *self.0.lock().unwrap());
        String::from_utf8_lossy(&bytes)
            .lines()
            .filter(|line| line.contains(HELD_LINE) && line.contains(request_id))
            .map(str::to_string)
            .collect()
    }
}

/// The WARN line of each hold names the request and which of the two causes
/// held it, once a pass however many buckets hold the request. A clear pass
/// logs none.
#[tokio::test]
async fn a_rollup_hold_logs_its_cause_once_a_pass() {
    let request = pending(0x106, "victim");
    let requests = std::slice::from_ref(&request);
    let hours = [OLD_HOUR, OLD_HOUR + 1];
    let world = Rewritten::new(&hours, requests).await;
    let mem = world.mem.as_ref();
    let stale = build_day(mem, &world.before, day_of(OLD_HOUR)).await;
    let manifest = publish(mem, &world.after, vec![stale]).await;

    let log = Captured::default();
    tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .init();
    let id = &request.request.request_id;
    let pass = || async {
        let mut reach = SnapshotReachability::new();
        for hour in hours {
            bucket_erasure_completion_with_reach(
                &mut reach,
                mem,
                &FixedClock::new(sealed_now_ns()),
                &cfg(),
                &NoLeases,
                &bucket_at(hour),
                requests,
            )
            .await
            .expect("completion");
        }
    };
    let assert_one = |lines: Vec<String>, cause: &str| {
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = &lines[0];
        assert!(line.contains(" WARN "), "{line}");
        for field in [
            format!("cause=\"{cause}\""),
            format!("request_id={id}"),
            format!("manifest={}", manifest.key),
        ] {
            assert!(line.contains(&field), "no {field} on {line}");
        }
    };

    pass().await;
    let lines = log.take_held(id);
    let day = format!("day {} is stale", day_of(OLD_HOUR));
    assert!(lines[0].contains(&day), "no {day} on {lines:?}");
    assert_one(lines, "stale_rollup_day");
    mem.delete(&manifest.key).await.unwrap();
    pass().await;
    assert_one(log.take_held(id), "rollup_manifest_unreadable");
    put(mem, &head_key(), edition(&world.after, None)).await;
    pass().await;
    assert_eq!(log.take_held(id), Vec::<String>::new());

    // With no superseded input left only the rollup condition reads HEAD.
    world.sweep_inputs(&hours).await;
    put(mem, &head_key(), Bytes::from_static(b"not a HEAD")).await;
    log.take_held(id);
    pass().await;
    let lines = log.take_held(id);
    assert_eq!(lines.len(), 1, "{lines:?}");
    let cause = "cause=\"catalog_head_unreadable\"";
    assert!(
        lines[0].contains(" WARN ") && lines[0].contains(cause),
        "{lines:?}"
    );
}

/// One erasure pass at `now_ns` over `hours`, through the calls the server's
/// pass makes: rewrite every bucket, gather and judge each, then write the
/// `.done` of `request` when no bucket blocked it and none deferred. Returns
/// whether it wrote one, and the rollup holds.
async fn erasure_pass(
    store: &dyn ObjectStoreBackend,
    sights: &mut ErasureFirstSights,
    now_ns: i64,
    hours: &[u32],
    request: &PendingErasureRequest,
) -> (bool, HashMap<String, RollupHold>) {
    let requests = std::slice::from_ref(request);
    let (done, holds) = judged_pass(store, sights, now_ns, hours, requests).await;
    if done.is_empty() {
        return (false, holds);
    }
    let completion = ErasureCompletion {
        format_version: erasure::FORMAT_VERSION,
        tenant_hash: tenant_hash().0.to_vec(),
        signal: request.request.signal,
        request_id: request.request.request_id.clone(),
        predicate_hash: vec![0x11; 32],
        bucket_drops: vec![],
        requested_unix_ns: request.request.created_unix_ns,
        completed_unix_ns: now_ns,
        deferral_cause: 0,
    };
    let key = keys::erasure_completion_key_for(&completion).unwrap();
    put(store, &key, erasure::encode_completion(&completion)).await;
    (true, holds)
}

/// Whether the object `key` holds the erased value: a data object decoded to
/// its samples, a rollup part to its rows, each value compared by bits. Any
/// other object must be of a kind that holds no sample value.
async fn holds_erased(store: &dyn ObjectStoreBackend, key: &str) -> bool {
    let is_erased = |value: f64| value.to_bits() == ERASED.to_bits();
    if key.contains("/l0/") || key.contains("/l1/") {
        let samples = read_scalar_samples(&get_full(store, key).await);
        return samples
            .values()
            .flatten()
            .any(|(_, bits)| is_erased(f64::from_bits(*bits)));
    }
    if key.ends_with(".rday") {
        let part = decode_rollup_part(&get_full(store, key).await).expect("a rollup part");
        return part.series.iter().any(|series| {
            series.hours.iter().flatten().any(|row| match row {
                RollupHourRow::Float(row) => {
                    let samples = [Some(row.first), row.second_last, Some(row.last)];
                    [row.min, row.max, row.reset_correction]
                        .into_iter()
                        .chain(samples.into_iter().flatten().map(|s| s.value))
                        .any(is_erased)
                }
                other => panic!("a float fixture has no {other:?}"),
            })
        });
    }
    let no_values = [
        "/HEAD", ".csnap", ".npost", ".kidx", ".rroot", ".cmt", ".rwr", ".dreq", ".done", ".cp",
    ];
    assert!(
        no_values.iter().any(|suffix| key.ends_with(suffix)),
        "{key} is of a kind this scan does not know"
    );
    false
}

/// The objects under `keys` that hold the erased value.
async fn holders(
    store: &dyn ObjectStoreBackend,
    keys: impl IntoIterator<Item = String>,
) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for key in keys {
        if holds_erased(store, &key).await {
            out.insert(key);
        }
    }
    out
}

/// Every data object and rollup part the current HEAD names, the latter
/// through its manifest.
async fn named_by_head(store: &dyn ObjectStoreBackend) -> BTreeSet<String> {
    let head = read_head(store).await;
    let mut named: BTreeSet<String> = entries_of(store, &head)
        .await
        .iter()
        .map(data_key)
        .collect();
    if let Some(rollups) = &head.rollups {
        let bytes = get_full(store, &rollups.key).await;
        let manifest = ravel_catalog::decode_rollup_manifest(&bytes).expect("a manifest");
        let parts = manifest.days.into_iter().flat_map(|day| day.parts);
        named.extend(parts.map(|part| part.key));
    }
    named
}

async fn every_key(store: &dyn ObjectStoreBackend) -> BTreeSet<String> {
    let listed = list_all(store, "").await.expect("LIST");
    listed.into_iter().map(|meta| meta.key).collect()
}

/// A request over a series whose day has a row holding the erased value as its
/// maximum. The day outlives the refold of the rewritten hour in two HEAD
/// editions, and `.done` is written only under the third, whose day was built
/// from the rewritten entries. At that moment nothing HEAD names holds the
/// value, and once the sweeps ran past the horizon nothing in the store does.
#[tokio::test]
async fn erasure_refold_leaves_no_rollup_holding_the_erased_value() {
    let request = pending(0, "victim");
    let mem = Arc::new(MemoryStore::new());
    let store = mem.as_ref();
    let day = day_of(OLD_HOUR);
    seed(&mem, &[OLD_HOUR]).await;
    let dreq = erasure::encode_request(&request.request);
    put(store, &request.request_key, dreq).await;

    let first = fold(&mem, sealed_now_ns(), 1, &[]).await;
    let stale_day = build_day(store, &first, day).await;
    let stale_part = stale_day.parts[0].key.clone();
    let decoded = decode_rollup_part(&get_full(store, &stale_part).await).unwrap();
    let max = decoded
        .series
        .iter()
        .flat_map(|series| series.hours.iter().flatten())
        .filter_map(|row| match row {
            RollupHourRow::Float(row) => Some(row.max),
            _ => None,
        })
        .fold(f64::NEG_INFINITY, f64::max);
    assert_eq!(max.to_bits(), ERASED.to_bits(), "the row holds the value");
    let stale_manifest = publish(store, &first, vec![stale_day.clone()]).await;

    // The tick that rewrites the bucket: HEAD names the superseded input.
    // The passes run past the horizon, so every ingest hour open at the
    // acknowledgement is sealed.
    let past = sealed_now_ns() + cfg().protection_horizon_ns + NS_PER_HOUR;
    let hours = [OLD_HOUR, HOUR];
    let mut sights = ErasureFirstSights::default();
    let (done, holds) = erasure_pass(store, &mut sights, past, &hours, &request).await;
    assert_eq!((done, holds), (false, HashMap::new()));

    // The day is carried over by a fold that re-lists the old hour by request
    // and the recent one by its reconcile window.
    put(store, &head_key(), edition(&first, None)).await;
    let second = fold(&mem, past + NS_PER_HOUR, 2, &[OLD_HOUR]).await;
    put(store, &head_key(), edition(&second, Some(&stale_manifest))).await;
    let named = holders(store, named_by_head(store).await).await;
    assert_eq!(named, BTreeSet::from([stale_part.clone()]));
    for tick in 2..4 {
        let now = past + tick * NS_PER_HOUR;
        let (done, holds) = erasure_pass(store, &mut sights, now, &hours, &request).await;
        assert!(!done, "tick {tick}");
        let id = request.request.request_id.clone();
        assert_eq!(holds, HashMap::from([(id, RollupHold::StaleDay)]));
    }

    // The day is rebuilt from the rewritten entries.
    let rebuilt = build_day(store, &second, day).await;
    publish(store, &second, vec![rebuilt]).await;
    let now = past + 4 * NS_PER_HOUR;
    let (done, holds) = erasure_pass(store, &mut sights, now, &hours, &request).await;
    assert_eq!((done, holds), (true, HashMap::new()));
    assert_eq!(
        holders(store, named_by_head(store).await).await,
        BTreeSet::new(),
        "nothing HEAD names holds the value when .done is written"
    );
    let still_stored = holders(store, every_key(store).await).await;
    assert!(still_stored.contains(&stale_part), "{still_stored:?}");
    assert!(still_stored.len() > 1, "{still_stored:?}");

    let swept_at = FixedClock::new(now + cfg().protection_horizon_ns + NS_PER_HOUR);
    let tenant = tenant_hash();
    sweep_unreferenced_catalog_objects(store, &swept_at, &cfg(), &NoLeases, &tenant, SIGNAL)
        .await
        .expect("catalog sweep");
    sweep_superseded(store, &swept_at, &cfg(), &NoLeases, &tenant, SIGNAL, SHARD)
        .await
        .expect("superseded sweep");
    let left = every_key(store).await;
    assert_eq!(holders(store, left.clone()).await, BTreeSet::new());
    assert!(!left.contains(&stale_manifest.key));
    assert!(named_by_head(store).await.is_subset(&left));
}

/// A pending request for `name` over the event times `from..to`, as offsets in
/// nanoseconds from the start of `hour`.
fn pending_in(n: u128, name: &str, hour: u32, from: i64, to: i64) -> PendingErasureRequest {
    let start = i64::from(hour) * NS_PER_HOUR;
    let mut request = pending(n, name);
    request.request.window_start_ns = start + from;
    request.request.window_end_ns = start + to;
    request
}

/// One erasure pass at `now_ns` over `hours` with every request of `pending`,
/// through the calls the server's pass makes: rewrite every bucket, then gather
/// and judge each. Returns the requests no bucket blocked, whose `.done` the
/// server writes at the end of such a pass, and the rollup holds.
async fn judged_pass(
    store: &dyn ObjectStoreBackend,
    sights: &mut ErasureFirstSights,
    now_ns: i64,
    hours: &[u32],
    pending: &[PendingErasureRequest],
) -> (HashSet<String>, HashMap<String, RollupHold>) {
    let clock = FixedClock::new(now_ns);
    let mut memo = MaintainMemo::with_default_interval();
    for &hour in hours {
        let bucket = bucket_at(hour);
        erasure_rewrite_bucket(
            store,
            &clock,
            &cfg(),
            &NoLeases,
            &bucket,
            pending,
            &mut memo,
        )
        .await
        .expect("rewrite");
    }
    let mut gathered = Vec::new();
    for &hour in hours {
        let bucket = bucket_at(hour);
        let one =
            gather_erasure_completion(sights, store, &clock, &cfg(), &NoLeases, &bucket, pending)
                .await
                .expect("gather");
        gathered.push(one);
    }
    let mut reach = SnapshotReachability::new();
    let mut done: HashSet<String> = pending
        .iter()
        .map(|p| p.request.request_id.clone())
        .collect();
    let mut holds = HashMap::new();
    for one in &gathered {
        let judged = judge_erasure_completion(&mut reach, sights, store, one)
            .await
            .expect("judge");
        assert!(!judged.unresolved);
        done.retain(|id| !judged.blocked.contains(id));
        holds.extend(judged.held_by_rollup);
    }
    (done, holds)
}

/// The rewrite records stored for the bucket of `hour`: each key with the
/// request ids its `drops` name and the number of its parts.
async fn rewrite_records(
    store: &dyn ObjectStoreBackend,
    hour: u32,
) -> BTreeMap<String, (HashSet<String>, usize)> {
    let prefix = keys::commit_shard_hour_prefix(&tenant_hash(), SIGNAL, SHARD, hour).unwrap();
    let mut records = BTreeMap::new();
    for meta in list_all(store, &prefix).await.expect("LIST") {
        if keys::parse_rewrite_record_key(&meta.key).is_err() {
            continue;
        }
        let record = erasure::decode_rewrite(&get_full(store, &meta.key).await).expect("a record");
        let named = record.drops.into_iter().map(|d| d.request_id).collect();
        records.insert(meta.key, (named, record.parts.len()));
    }
    records
}

/// A bucket of [`OLD_HOUR`] whose last sample is the erased value, rewritten
/// for a request over the event times of that sample only, and refolded. The
/// HEAD names a manifest that still lists the day built before the rewrite, as
/// a fold that failed to drop it would leave it.
struct StaleAfterFirst {
    mem: Arc<MemoryStore>,
    first: PendingErasureRequest,
    /// The HEAD of before the rewrite, which names no manifest.
    before: SnapshotHead,
    /// The day built before the rewrite, whose part holds the erased value.
    stale: RollupDay,
    /// The key of the rewrite record that names `first`.
    record: String,
}

impl StaleAfterFirst {
    /// `survivors` is whether the bucket also holds samples no request over
    /// "victim" matches, all before the window of `first`.
    async fn new(survivors: bool) -> Self {
        let mem = Arc::new(MemoryStore::new());
        let ns = i64::from(OLD_HOUR) * NS_PER_HOUR;
        let mut series = vec![raw_series("victim", &[], &[(ns + 5_000, ERASED)])];
        if survivors {
            series.push(raw_series("keep", &[], &[(ns + 1_000, 1.0)]));
            series.push(raw_series("victim2", &[], &[(ns + 2_000, 7.0)]));
        }
        let old = InputSpec::new_at(OLD_HOUR, Uuid::from_u128(0xB0), 1, 1, series);
        seed_input(mem.as_ref(), &old).await;
        let recent = InputSpec::new_at(HOUR, Uuid::from_u128(0xB1), 1, 1, series_of(HOUR));
        seed_input(mem.as_ref(), &recent).await;

        let before = fold(&mem, sealed_now_ns(), 1, &[]).await;
        let stale = build_day(mem.as_ref(), &before, day_of(OLD_HOUR)).await;
        assert!(holds_erased(mem.as_ref(), &stale.parts[0].key).await);
        let first = pending_in(0, "victim", OLD_HOUR, 4_000, 6_000);
        rewrite(mem.as_ref(), OLD_HOUR, std::slice::from_ref(&first)).await;
        let records = rewrite_records(mem.as_ref(), OLD_HOUR).await;
        let parts = usize::from(survivors);
        assert_eq!(
            records.values().collect::<Vec<_>>(),
            [&(ids(&[&first]), parts)]
        );
        let record = records.into_keys().next().unwrap();
        let world = StaleAfterFirst {
            mem,
            first,
            before,
            stale,
            record,
        };
        world.refold(3).await;
        world
    }

    /// Fold `hours` after [`sealed_now_ns`], re-listing [`OLD_HOUR`], and name
    /// the stale day again: the real fold drops it.
    async fn refold(&self, hours: i64) {
        let now = sealed_now_ns() + hours * NS_PER_HOUR;
        let head = fold(&self.mem, now, hours as u128, &[OLD_HOUR]).await;
        assert_eq!(head.rollups, None, "the fold dropped the only day");
        publish(self.mem.as_ref(), &head, vec![self.stale.clone()]).await;
    }

    /// HEAD still names the part that holds the erased value.
    async fn assert_still_named(&self) {
        assert!(
            named_by_head(self.mem.as_ref())
                .await
                .contains(&self.stale.parts[0].key)
        );
    }

    async fn sweep(&self) {
        sweep_superseded(
            self.mem.as_ref(),
            &FixedClock::new(past_horizon()),
            &cfg(),
            &NoLeases,
            &tenant_hash(),
            SIGNAL,
            SHARD,
        )
        .await
        .expect("superseded sweep");
    }

    fn held(&self) -> (RollupHold, String) {
        (RollupHold::StaleDay, self.first.request.request_id.clone())
    }
}

/// A request over a window is applied by a first rewrite. A second request then
/// rewrites the bucket, and its record does not name the first request, whose
/// window no surviving sample reaches. The sweep deletes the first record past
/// the horizon, so no stored record names the first request. HEAD still lists
/// the day built before the first rewrite, and `.done` waits for the fold that
/// drops it.
///
/// Rules out a check that judges the manifest only for a request a live rewrite
/// record or a gated chain names.
#[tokio::test]
async fn a_second_rewrite_that_does_not_name_the_request_keeps_the_rollup_hold() {
    let world = StaleAfterFirst::new(true).await;
    let mem = world.mem.as_ref();
    let hours = [OLD_HOUR, HOUR];
    let (hold, first_id) = world.held();
    let second = pending(1, "victim2");
    let both = [world.first.clone(), second.clone()];

    rewrite(mem, OLD_HOUR, &both).await;
    let mut records = rewrite_records(mem, OLD_HOUR).await;
    assert_eq!(records.len(), 2);
    assert_eq!(
        records.remove(&world.record),
        Some((ids(&[&world.first]), 1))
    );
    assert_eq!(
        records.into_values().collect::<Vec<_>>(),
        [(ids(&[&second]), 1)],
        "the second record does not name the first request"
    );
    world.refold(6).await;

    let mut sights = ErasureFirstSights::default();
    let now = past_horizon();
    let (done, _) = judged_pass(mem, &mut sights, now, &hours, &both).await;
    assert!(!done.contains(&first_id), "both records are stored");
    world.sweep().await;
    let records = rewrite_records(mem, OLD_HOUR).await;
    assert!(!records.contains_key(&world.record), "the record is swept");
    assert_eq!(records.len(), 1);

    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &both).await;
    world.assert_still_named().await;
    assert!(!done.contains(&first_id), "no record names the request");
    assert_eq!(holds.get(&first_id), Some(&hold));

    // The next fold that writes a HEAD drops the day.
    let head = fold(&world.mem, now + 9 * NS_PER_HOUR, 9, &[OLD_HOUR]).await;
    assert_eq!(head.rollups, None);
    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &both).await;
    assert!(done.contains(&first_id));
    assert_eq!(holds, HashMap::new());
}

/// As above for a bucket the first rewrite emptied and whose inputs are already
/// swept, so the chain that names the first request holds no object. The pass
/// that publishes the second rewrite still withholds `.done`, with the first
/// record stored. A manifest without the day releases it.
#[tokio::test]
async fn an_emptied_bucket_rewritten_again_keeps_the_rollup_hold() {
    let world = StaleAfterFirst::new(false).await;
    let mem = world.mem.as_ref();
    let hours = [OLD_HOUR, HOUR];
    let (hold, first_id) = world.held();
    world.sweep().await;
    let data = format!("t/{}/{}/l0/", tenant_hash().to_hex(), SIGNAL.key_prefix());
    let inputs = list_all(mem, &data).await.expect("LIST");
    assert_eq!(inputs.len(), 1, "only the input of HOUR is left");

    let mut sights = ErasureFirstSights::default();
    let now = past_horizon();
    let alone = std::slice::from_ref(&world.first);
    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, alone).await;
    assert_eq!(done, HashSet::new());
    assert_eq!(holds, HashMap::from([(first_id.clone(), hold)]));

    let both = [world.first.clone(), pending(1, "victim2")];
    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &both).await;
    let records = rewrite_records(mem, OLD_HOUR).await;
    assert_eq!(records.len(), 2, "this pass published the second record");
    assert!(records.contains_key(&world.record));
    world.assert_still_named().await;
    assert!(!done.contains(&first_id), "the chain holds no object");
    assert_eq!(holds.get(&first_id), Some(&hold));

    let head = read_head(mem).await;
    let recent = build_day(mem, &head, day_of(HOUR)).await;
    publish(mem, &head, vec![recent]).await;
    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &both).await;
    assert!(done.contains(&first_id));
    assert_eq!(holds, HashMap::new());
}

/// A request for a subject an earlier request already erased, over a window no
/// surviving sample reaches. No rewrite record names it, and it waits with the
/// earlier one while HEAD lists the day built before the rewrite, or names a
/// manifest that cannot be read. A readable manifest whose digests match
/// releases both.
#[tokio::test]
async fn a_later_request_for_an_erased_subject_is_held_by_the_rollup() {
    let world = StaleAfterFirst::new(true).await;
    let mem = world.mem.as_ref();
    let hours = [OLD_HOUR, HOUR];
    let later = pending_in(1, "victim", OLD_HOUR, 4_500, 5_500);
    let both = [world.first.clone(), later.clone()];
    let held = |hold: RollupHold| -> HashMap<String, RollupHold> {
        let both = ids(&[&both[0], &both[1]]);
        both.into_iter().map(|id| (id, hold)).collect()
    };

    let mut sights = ErasureFirstSights::default();
    let now = past_horizon();
    for swept in [false, true] {
        if swept {
            world.sweep().await;
        }
        let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &both).await;
        let records = rewrite_records(mem, OLD_HOUR).await;
        assert_eq!(
            records.values().collect::<Vec<_>>(),
            [&(ids(&[&both[0]]), 1)],
            "no record names the later request"
        );
        world.assert_still_named().await;
        assert_eq!(done, HashSet::new(), "inputs swept: {swept}");
        assert_eq!(holds, held(RollupHold::StaleDay));
    }

    let head = read_head(mem).await;
    let current = build_day(mem, &head, day_of(OLD_HOUR)).await;
    let manifest = publish(mem, &head, vec![current]).await;
    let good = get_full(mem, &manifest.key).await;
    mem.delete(&manifest.key).await.unwrap();
    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &both).await;
    assert_eq!(done, HashSet::new(), "an unreadable manifest");
    assert_eq!(holds, held(RollupHold::ManifestUnreadable));

    put(mem, &manifest.key, good).await;
    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &both).await;
    assert_eq!(done, ids(&[&both[0], &both[1]]));
    assert_eq!(holds, HashMap::new());
}

/// The first event nanosecond after `day`. The one before it, midnight, belongs
/// to `day`.
fn after_day(day: u32) -> i64 {
    (i64::from(day) + 1) * 24 * NS_PER_HOUR + 1
}

/// A window that starts one nanosecond after the stale day ends does not wait
/// for it, and no snapshot part is read to find that out. One that starts at
/// the day's last nanosecond waits. A manifest that cannot be read holds both,
/// since it does not say which days are stale.
#[tokio::test]
async fn a_request_whose_window_misses_every_stale_day_completes() {
    let world = StaleAfterFirst::new(true).await;
    let mem = world.mem.as_ref();
    let hours = [OLD_HOUR, HOUR];
    let window = |n, start, end| {
        let mut request = pending(n, "victim");
        (
            request.request.window_start_ns,
            request.request.window_end_ns,
        ) = (start, end);
        request
    };
    let end = after_day(day_of(OLD_HOUR));
    let misses = window(1, end, end + NS_PER_HOUR);
    let touches = window(2, end - 1, end);
    let all = [world.first.clone(), misses.clone(), touches.clone()];

    let mut sights = ErasureFirstSights::default();
    let now = past_horizon();
    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &all).await;
    assert_eq!(done, ids(&[&misses]));
    let held = |requests: &[&PendingErasureRequest], hold| -> HashMap<String, RollupHold> {
        ids(requests).into_iter().map(|id| (id, hold)).collect()
    };
    assert_eq!(holds, held(&[&world.first, &touches], RollupHold::StaleDay));

    let manifest = read_head(mem).await.rollups.expect("a manifest").key;
    let store = CountingStore::new(world.mem.clone());
    for out in judge_all(&store, &hours, std::slice::from_ref(&misses)).await {
        assert_clear(&out, "alone");
    }
    assert_eq!(
        store.gets_matching("/catalog/"),
        BTreeMap::from([(head_key(), 1), (manifest.clone(), 1)])
    );

    mem.delete(&manifest).await.unwrap();
    let (done, holds) = judged_pass(mem, &mut sights, now, &hours, &all).await;
    assert_eq!(done, HashSet::new());
    let every: Vec<&PendingErasureRequest> = all.iter().collect();
    assert_eq!(holds, held(&every, RollupHold::ManifestUnreadable));
}

/// A stale day built from two buckets, and a request whose window covers the
/// day and that no rewrite record names. With one of the buckets retired the
/// other still holds the request, since a digest does not say which bucket it
/// differs over. With both retired nothing does, although a live bucket outside
/// the day's ingest-hour range is judged under the same HEAD.
#[tokio::test]
async fn a_stale_day_holds_until_every_bucket_in_its_range_is_retired() {
    let half_hour = NS_PER_HOUR / 2;
    let idle = pending_in(1, "victim", OLD_HOUR, half_hour, half_hour + 1);
    let requests = std::slice::from_ref(&idle);
    let hours = [OLD_HOUR, OLD_HOUR + 1];
    let world = Rewritten::new(&hours, &[pending(0, "victim")]).await;
    let mem = world.mem.as_ref();
    let stale = build_day(mem, &world.before, day_of(OLD_HOUR)).await;
    assert_eq!(
        (stale.min_ingest_hour, stale.max_ingest_hour),
        (OLD_HOUR, OLD_HOUR + 1)
    );
    publish(mem, &world.after, vec![stale]).await;

    put_tombstone(mem, OLD_HOUR).await;
    let judged = judge_all(mem, &[OLD_HOUR, OLD_HOUR + 1, HOUR], requests).await;
    assert_clear(&judged[0], "retired");
    assert_held(&judged[1], &[&idle], RollupHold::StaleDay, "live");
    assert_clear(&judged[2], "outside the range");

    put_tombstone(mem, OLD_HOUR + 1).await;
    for out in judge_all(mem, &[OLD_HOUR, OLD_HOUR + 1, HOUR], requests).await {
        assert_clear(&out, "both retired");
    }
}

/// The catalog GETs of a pass over four buckets, one of which holds no object,
/// for requests that no rewrite record names. Nothing pending costs none. A
/// pending request costs one GET of HEAD, one of the manifest when HEAD names
/// one, and one of each snapshot part only when a listed day over a judged
/// bucket is in a request's scope, however many requests are pending. A pass
/// whose buckets are all retired costs none.
///
/// Rules out a read per request or per bucket, and a digest computed for a day
/// no pending request covers.
#[tokio::test]
async fn the_rollup_condition_costs_one_head_read_a_pass_while_a_request_is_pending() {
    let rewritten = [OLD_HOUR, OLD_HOUR + 1];
    let hours = [OLD_HOUR, OLD_HOUR + 1, OLD_HOUR + 2, HOUR];
    let world = Rewritten::new(&rewritten, &[pending(0, "victim")]).await;
    let mem = world.mem.as_ref();
    let half_hour = NS_PER_HOUR / 2;
    let inside = |n| pending_in(n, "victim", OLD_HOUR, half_hour, half_hour + 1);
    let outside = |n| pending_in(n, "victim", OLD_HOUR - 48, half_hour, half_hour + 1);
    let current = build_day(mem, &world.after, day_of(OLD_HOUR)).await;
    let manifest = put_manifest(mem, &world.after, vec![current]).await;
    let parts: Vec<String> = world.after.parts.iter().map(|p| p.key.clone()).collect();
    assert!(!parts.is_empty());

    let catalog_gets = |requests: Vec<PendingErasureRequest>| {
        let store = CountingStore::new(world.mem.clone());
        async move {
            for out in judge_all(&store, &hours, &requests).await {
                assert_clear(&out, "nothing is stale");
            }
            assert_eq!(store.lists_matching("/catalog/"), BTreeMap::new());
            assert_eq!(store.puts_matching(""), BTreeMap::new());
            assert_eq!(store.deletes_matching(""), BTreeMap::new());
            store.gets_matching("/catalog/")
        }
    };
    let once = |keys: &[String]| -> BTreeMap<String, u64> {
        keys.iter().map(|key| (key.clone(), 1)).collect()
    };

    assert_eq!(catalog_gets(vec![]).await, BTreeMap::new());
    assert_eq!(catalog_gets(vec![inside(1)]).await, once(&[head_key()]));
    put(mem, &head_key(), edition(&world.after, Some(&manifest))).await;
    assert_eq!(catalog_gets(vec![]).await, BTreeMap::new());
    let mut expected = vec![head_key(), manifest.key];
    assert_eq!(
        catalog_gets(vec![outside(1), outside(2)]).await,
        once(&expected)
    );
    expected.extend(parts);
    assert_eq!(
        catalog_gets(vec![outside(1), inside(2), inside(3)]).await,
        once(&expected)
    );
    for hour in hours {
        put_tombstone(mem, hour).await;
    }
    assert_eq!(catalog_gets(vec![inside(1)]).await, BTreeMap::new());
}

/// A logs request that a live rewrite record names. With its input stored the
/// entry check reads HEAD, once. With the input swept no chain is gated, and
/// neither entry point reads HEAD, which does not decode here and would hold
/// the request: the rollup condition is for metrics alone.
#[tokio::test]
async fn a_logs_request_with_no_gated_chain_reads_no_head() {
    let mem = Arc::new(MemoryStore::new());
    let ns = i64::from(HOUR) * NS_PER_HOUR;
    let records = [
        log_record(1, ns + 1_000, "stays"),
        log_record(2, ns + 2_000, "goes"),
    ];
    seed_rlog_input(mem.as_ref(), Uuid::from_u128(0xC0), 1, 1, &records).await;
    let bucket = logs_bucket();
    let mut request = pending(1, "unused").request;
    request.signal = signal::to_proto(Signal::Logs) as i32;
    request.predicate = vec![ErasurePredicateMatcher {
        key: "service.name".to_string(),
        value: "svc2".to_string(),
    }];
    let id = Uuid::parse_str(&request.request_id).unwrap();
    let requests = [PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), Signal::Logs, id).unwrap(),
        request,
    }];
    let clock = FixedClock::new(past_horizon());
    let mut memo = MaintainMemo::with_default_interval();
    let outcome = erasure_rewrite_bucket(
        mem.as_ref(),
        &clock,
        &cfg(),
        &NoLeases,
        &bucket,
        &requests,
        &mut memo,
    )
    .await
    .expect("rewrite");
    assert!(
        matches!(outcome, ErasureRewriteOutcome::Rewritten { parts: 1, .. }),
        "{outcome:?}"
    );

    let logs_head = head_key().replace(
        &format!("/catalog/{}/", SIGNAL.key_prefix()),
        &format!("/catalog/{}/", Signal::Logs.key_prefix()),
    );
    let store = CountingStore::new(mem.clone());
    complete(&store, &bucket, &requests).await;
    assert_eq!(
        store.gets_matching("/catalog/"),
        BTreeMap::from([(logs_head.clone(), 1)]),
        "a gated chain"
    );

    let later = FixedClock::new(past_horizon() + cfg().protection_horizon_ns + NS_PER_HOUR);
    let tenant = tenant_hash();
    let swept = sweep_superseded(
        mem.as_ref(),
        &later,
        &cfg(),
        &NoLeases,
        &tenant,
        Signal::Logs,
        SHARD,
    )
    .await
    .expect("superseded sweep");
    assert_eq!((swept.records_deleted, swept.data_deleted), (1, 1));
    put(mem.as_ref(), &logs_head, Bytes::from_static(b"not a HEAD")).await;

    let store = CountingStore::new(mem.clone());
    assert_clear(&complete(&store, &bucket, &requests).await, "per call");
    let mut sights = ErasureFirstSights::default();
    let gathered = gather_erasure_completion(
        &mut sights,
        &store,
        &later,
        &cfg(),
        &NoLeases,
        &bucket,
        &requests,
    )
    .await
    .expect("gather");
    let mut reach = SnapshotReachability::new();
    let judged = judge_erasure_completion(&mut reach, &mut sights, &store, &gathered)
        .await
        .expect("judge");
    assert_clear(&judged, "the server's path");
    assert_eq!(store.gets_matching("/catalog/"), BTreeMap::new());
}

/// The limit of the rollup condition. HEAD was not refolded since the first
/// request's rewrite, so the day built from its entries is current and holds
/// nothing. The first request waits on the entry check. A later one that no
/// record names is not held, by either.
#[tokio::test]
async fn a_current_day_does_not_hold_a_later_request_before_the_refold() {
    let world = StaleAfterFirst::new(true).await;
    let mem = world.mem.as_ref();
    publish(mem, &world.before, vec![world.stale.clone()]).await;
    let later = pending_in(1, "victim", OLD_HOUR, 4_500, 5_500);
    let both = [world.first.clone(), later.clone()];
    let mut sights = ErasureFirstSights::default();
    let hours = [OLD_HOUR, HOUR];
    let (done, holds) = judged_pass(mem, &mut sights, past_horizon(), &hours, &both).await;
    assert_eq!((done, holds), (ids(&[&later]), HashMap::new()));
}
