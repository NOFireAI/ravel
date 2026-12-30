//! The count-index lifecycle on the delete paths (ADR-5255 decision 8): each
//! test writes index objects and records carrying field 12 as fixtures, so it
//! controls the exact keys present. Compaction and `maintain migrate` write
//! both only with `CompactorConfig::count_index_build` on, which
//! `ravel-server` sets by default where the store's `sys/compat` allows it,
//! and `ravel-cli maintain migrate --count-index-build` sets for re-encodes.
//!
//! Every test that deletes asserts the exact keys deleted, through
//! [`DeleteLog`], which records each delete the store accepted.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use ravel_catalog::{DecodedPart, HEAD_FORMAT_VERSION_1};
use ravel_codec::didx::cidx_key;
use ravel_commit::{erasure, keys, record};
use ravel_object_store::fault::ScriptedFault;
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_proto::catalog::v1::{
    CountIndexCatalogRef, SnapshotEntry, SnapshotHead, SnapshotPartHeader, SnapshotPartRef,
};
use ravel_proto::commit::v1::{
    CompactionInputIdentity, CompactionPart, CompactionRecord, CountIndexRef, RetentionTombstone,
    RewriteDrop, RewriteRecord,
};
use ravel_types::{Signal, TenantHash};
use uuid::Uuid;

use super::*;
use crate::bucket::Bucket;
use crate::clock::FixedClock;
use crate::config::{CompactorConfig, NS_PER_HOUR};
use crate::reachability::{SnapshotBlock, SnapshotGate, SnapshotReachability};
use crate::retention::{RetentionOutcome, retention_sweep_bucket_with_reach};
use crate::sweep::{LeaseCheck, NoLeases, sweep_superseded, sweep_unreferenced_parts};

const SIGNAL: Signal = Signal::Logs;
const SHARD: u32 = 3;
/// A sealed hour well behind every clock these tests use.
const HOUR: u32 = 41;
const RETIRED_AT_NS: i64 = 100 * NS_PER_HOUR;
const WINDOW_NS: i64 = 10 * NS_PER_HOUR;
const INDEX_SIZE: u64 = 77;
/// The body of every object a fixture PUTs.
const OBJECT: &[u8] = b"object";

/// Unique to this module: the invariant capture is process-global and other
/// tests filter it by tenant (`sweep::tests` uses `[0x5a; 16]`).
fn tenant() -> TenantHash {
    TenantHash([0xc1; 16])
}

/// The pinned-query window (ADR-1133) zeroed, so a candidate's unnamed-since
/// marker is written and clears in the same pass.
fn cfg() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

/// A store wrapper that records every delete the inner store accepted and
/// the prefix of every LIST page request.
struct DeleteLog<S> {
    inner: S,
    deleted: Mutex<Vec<String>>,
    listed: Mutex<Vec<String>>,
}

impl<S> DeleteLog<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            deleted: Mutex::new(Vec::new()),
            listed: Mutex::new(Vec::new()),
        }
    }

    /// The LIST prefixes requested since the last call, in order.
    fn take_lists(&self) -> Vec<String> {
        std::mem::take(&mut *self.listed.lock().unwrap())
    }

    /// The keys deleted since the last call, less unnamed-since markers
    /// (`maint/unn/`), which the marker gate writes and retires on its own.
    fn take(&self) -> BTreeSet<String> {
        std::mem::take(&mut *self.deleted.lock().unwrap())
            .into_iter()
            .filter(|k| !k.contains("/maint/unn/"))
            .collect()
    }
}

#[async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for DeleteLog<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> std::result::Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> std::result::Result<GetOutcome, StoreError> {
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &str) -> std::result::Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> std::result::Result<ListPage, StoreError> {
        self.listed.lock().unwrap().push(prefix.to_string());
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> std::result::Result<DelimitedList, StoreError> {
        self.listed.lock().unwrap().push(prefix.to_string());
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> std::result::Result<(), StoreError> {
        self.inner.delete(key).await?;
        self.deleted.lock().unwrap().push(key.to_string());
        Ok(())
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// Holds every key under one prefix.
struct HoldPrefix(String);

impl LeaseCheck for HoldPrefix {
    fn is_protected(&self, key: &str) -> bool {
        key.starts_with(&self.0)
    }
}

fn index_ref(seed: u8) -> CountIndexRef {
    CountIndexRef {
        kind: 1,
        container_version: 1,
        blake3: vec![seed; 32],
        size: INDEX_SIZE,
    }
}

/// The `.cidx` key in `hour` of an index with `blake3` `[seed; 32]` built for
/// the record whose `input_set_hash` is `input_set_hash`.
fn index_key_at(hour: u32, input_set_hash: &[u8], seed: u8) -> String {
    cidx_key(
        &tenant().0,
        SIGNAL.key_prefix(),
        SHARD,
        hour,
        input_set_hash.try_into().unwrap(),
        &[seed; 32],
    )
    .unwrap()
}

fn index_key(input_set_hash: &[u8], seed: u8) -> String {
    index_key_at(HOUR, input_set_hash, seed)
}

/// A compaction record in `hour` over one L0 input, with one part per seed in
/// `parts` (sizes 1_000 + seed) and, when `index` is set, field 12 with
/// `blake3` `[index; 32]`. Stamped by content: version 3 with an index.
fn compaction_at(
    hour: u32,
    input_set_hash: u8,
    parts: &[u8],
    index: Option<u8>,
) -> CompactionRecord {
    let mut record = CompactionRecord {
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(SIGNAL).into(),
        shard: SHARD,
        ingest_hour_bucket: hour,
        level: 1,
        inputs: vec![CompactionInputIdentity {
            writer_id: Uuid::from_u128(u128::from(input_set_hash)).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        }],
        input_set_hash: vec![input_set_hash; 32],
        parts: parts
            .iter()
            .map(|&seed| CompactionPart {
                part_index: u32::from(seed),
                content_hash: vec![seed; 32],
                object_size: 1_000 + u64::from(seed),
                ..Default::default()
            })
            .collect(),
        count_index: index.map(index_ref),
        ..Default::default()
    };
    record::stamp_compaction_format_version(&mut record);
    record
}

fn compaction(input_set_hash: u8, parts: &[u8], index: Option<u8>) -> CompactionRecord {
    compaction_at(HOUR, input_set_hash, parts, index)
}

async fn put_bytes(store: &dyn ObjectStoreBackend, key: &str) {
    store
        .put(key, Bytes::from_static(OBJECT), PutOptions::default())
        .await
        .expect("seed put");
}

async fn present(store: &dyn ObjectStoreBackend, key: &str) -> bool {
    store.head(key).await.is_ok()
}

/// What [`put_compaction`] wrote.
struct Published {
    record_key: String,
    part_keys: Vec<String>,
    index_key: Option<String>,
}

/// PUT `record`, an object at each of its part keys and one at its index key.
async fn put_compaction(store: &dyn ObjectStoreBackend, record: &CompactionRecord) -> Published {
    let record_key = keys::compaction_record_key_for(record).expect("key");
    store
        .put(
            &record_key,
            record::encode_compaction(record),
            PutOptions::default(),
        )
        .await
        .expect("seed record");
    let mut part_keys = Vec::new();
    for part in &record.parts {
        let key = keys::reconstruct_l1_part_key(record, part).expect("part key");
        put_bytes(store, &key).await;
        part_keys.push(key);
    }
    let index_key = compaction_index(record).expect("index key").map(|t| t.key);
    if let Some(key) = &index_key {
        put_bytes(store, key).await;
    }
    Published {
        record_key,
        part_keys,
        index_key,
    }
}

/// A rewrite record superseding `below` with one part (seed `0xE0`) and an
/// index with `blake3` `[0xE1; 32]`, PUT with its part and index.
async fn put_rewrite_over(store: &dyn ObjectStoreBackend, below: &str) -> Published {
    let request_id = Uuid::from_u128(0x5266).to_string();
    let mut record = RewriteRecord {
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(SIGNAL).into(),
        shard: SHARD,
        ingest_hour_bucket: HOUR,
        inputs: Vec::new(),
        input_set_hash: erasure::compute_rewrite_input_set_hash(
            &[],
            Some(below),
            std::slice::from_ref(&request_id),
        )
        .to_vec(),
        parts: vec![CompactionPart {
            part_index: 0,
            content_hash: vec![0xE0; 32],
            object_size: 500,
            ..Default::default()
        }],
        drops: vec![RewriteDrop {
            request_id,
            dropped_count: 1,
        }],
        created_unix_ns: 0,
        superseded_record_key: below.to_string(),
        count_index: Some(index_ref(0xE1)),
        ..Default::default()
    };
    erasure::stamp_rewrite_format_version(&mut record);
    let record_key = keys::rewrite_record_key_for(&record).expect("key");
    store
        .put(
            &record_key,
            erasure::encode_rewrite(&record),
            PutOptions::default(),
        )
        .await
        .expect("seed rewrite");
    let part_key = keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("key");
    put_bytes(store, &part_key).await;
    let index_key = rewrite_index(&record).expect("key").map(|t| t.key);
    put_bytes(store, index_key.as_deref().unwrap()).await;
    Published {
        record_key,
        part_keys: vec![part_key],
        index_key,
    }
}

async fn put_tombstone(store: &dyn ObjectStoreBackend, hour: u32) -> (Bucket, String) {
    put_tombstone_for(store, SIGNAL, hour).await
}

async fn put_tombstone_for(
    store: &dyn ObjectStoreBackend,
    signal: Signal,
    hour: u32,
) -> (Bucket, String) {
    let tombstone = RetentionTombstone {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(signal) as i32,
        shard: SHARD,
        ingest_hour_bucket: hour,
        retired_at_ns: RETIRED_AT_NS,
        retention_window_ns: WINDOW_NS as u64,
        record_count_observed: 1,
    };
    let key = keys::retention_tombstone_key_for(&tombstone).expect("key");
    store
        .put(
            &key,
            record::encode_tombstone(&tombstone),
            PutOptions::default(),
        )
        .await
        .expect("seed tombstone");
    (Bucket::new(tenant(), signal, SHARD, hour), key)
}

/// One retention evaluation of `bucket` past its protection horizon.
async fn retention_pass(
    reach: &mut SnapshotReachability,
    store: &dyn ObjectStoreBackend,
    lease: &dyn LeaseCheck,
    bucket: &Bucket,
) -> crate::error::Result<RetentionOutcome> {
    let config = cfg();
    let now = RETIRED_AT_NS + config.protection_horizon_ns + 1;
    retention_sweep_bucket_with_reach(
        reach,
        store,
        &FixedClock::new(now),
        &config,
        Some(WINDOW_NS),
        lease,
        bucket,
    )
    .await
}

async fn cidx_bucket_keys(store: &dyn ObjectStoreBackend, hour: u32) -> Vec<String> {
    list_all(
        store,
        &cidx_bucket_prefix(&tenant(), SIGNAL, SHARD, hour).unwrap(),
    )
    .await
    .unwrap()
    .into_iter()
    .map(|m| m.key)
    .collect()
}

fn set(keys: &[&String]) -> BTreeSet<String> {
    keys.iter().map(|k| (*k).clone()).collect()
}

/// A level-1 snapshot entry for `record`'s part 0, as the fold writes it.
fn l1_entry(record: &CompactionRecord) -> SnapshotEntry {
    SnapshotEntry {
        level: 1,
        shard: record.shard,
        ingest_hour_bucket: record.ingest_hour_bucket,
        writer_id: record.input_set_hash.clone(),
        writer_epoch: u64::from(record.parts[0].part_index),
        writer_seq: 0,
        content_hash: record.parts[0].content_hash.clone(),
        object_size: record.parts[0].object_size,
        ..Default::default()
    }
}

/// The part header's copy of `record`'s field 12.
fn catalog_ref(record: &CompactionRecord) -> CountIndexCatalogRef {
    let index = record.count_index.as_ref().unwrap();
    CountIndexCatalogRef {
        shard: record.shard,
        ingest_hour: record.ingest_hour_bucket,
        input_set_hash: record.input_set_hash.clone(),
        kind: index.kind,
        container_version: index.container_version,
        blake3: index.blake3.clone(),
        size: index.size,
    }
}

fn head_key() -> String {
    crate::reachability::catalog_head_key(&tenant(), SIGNAL)
}

/// PUT a HEAD whose one part names `record`'s part 0 and carries its index
/// reference, as a fold that has not yet re-listed the hour leaves it.
async fn put_head_naming(store: &dyn ObjectStoreBackend, record: &CompactionRecord) {
    let signal = ravel_commit::signal::to_proto(SIGNAL) as u32;
    let bytes = ravel_catalog::encode_part_with_count_indexes(
        tenant().0,
        signal,
        SHARD + 1,
        0,
        HOUR,
        &[l1_entry(record)],
        &[catalog_ref(record)],
    )
    .expect("encode part");
    let part_key = format!("t/{}/catalog/l/snap/named.csnap", tenant().to_hex());
    store
        .put(&part_key, Bytes::from(bytes.clone()), PutOptions::default())
        .await
        .expect("seed part");
    let head = SnapshotHead {
        format_version: HEAD_FORMAT_VERSION_1,
        tenant_hash: tenant().0.to_vec(),
        signal,
        shard_count: SHARD + 1,
        watermark_hour: HOUR,
        parts: vec![SnapshotPartRef {
            key: part_key,
            blake3: blake3::hash(&bytes).as_bytes().to_vec(),
            size: bytes.len() as u64,
            entry_count: 1,
            watermark_hour: HOUR,
            min_hour: 0,
            column_stats: None,
            key_index: Vec::new(),
            retired_hours: Vec::new(),
        }],
        folder_id: vec![0u8; 16],
        created_unix_ns: 1,
        postings: None,
        shard_generation_count: 1,
        rollups: None,
    };
    store
        .put(
            &head_key(),
            Bytes::from(ravel_catalog::encode_head(&head).expect("encode HEAD")),
            PutOptions::default(),
        )
        .await
        .expect("seed HEAD");
}

/// A cache holding a HEAD whose one part's header carries `refs` and no
/// entry, with `retired_hours` on the HEAD's reference to it. `decode_part`
/// refuses a reference no entry of the part backs, so this isolates the
/// header-reference rule from the entry rule, which reaches the same answer on
/// every part a fold writes.
fn reach_with_header_refs(
    refs: Vec<CountIndexCatalogRef>,
    retired: Vec<u32>,
) -> SnapshotReachability {
    let signal = ravel_commit::signal::to_proto(SIGNAL) as u32;
    let part_key = format!("t/{}/catalog/l/snap/carried.csnap", tenant().to_hex());
    let head = SnapshotHead {
        format_version: HEAD_FORMAT_VERSION_1,
        tenant_hash: tenant().0.to_vec(),
        signal,
        shard_count: SHARD + 1,
        watermark_hour: HOUR + 23,
        parts: vec![SnapshotPartRef {
            key: part_key.clone(),
            blake3: vec![0u8; 32],
            size: 1,
            entry_count: 0,
            watermark_hour: HOUR + 23,
            min_hour: HOUR,
            column_stats: None,
            key_index: Vec::new(),
            retired_hours: retired,
        }],
        folder_id: vec![0u8; 16],
        created_unix_ns: 1,
        postings: None,
        shard_generation_count: 1,
        rollups: None,
    };
    let part = DecodedPart {
        header: SnapshotPartHeader {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal,
            shard_count: SHARD + 1,
            watermark_hour: HOUR + 23,
            min_hour: HOUR,
            count_indexes: refs,
            ..Default::default()
        },
        entries: Vec::new(),
    };
    SnapshotReachability::preloaded(head, vec![(part_key, part)])
}

/// The unreferenced-part age gate plus two hours: old objects (written at
/// store time 0) are past it.
fn past_unreferenced_gate() -> i64 {
    cfg().unreferenced_part_age_gate_ns() + 2 * NS_PER_HOUR
}

// --- Rule 3: unreferenced indexes -----------------------------------------

/// A builder crashed after its index PUT and before its record. Once a record
/// exists in the bucket, the orphan goes past `grace +
/// max_compaction_lifetime`, the named index stays, a fresh orphan (an
/// in-flight compaction's) stays, and an orphan in a bucket with neither a
/// record nor a tombstone stays. Deletes exactly one key: the old orphan.
///
/// Rules out a rule that ignores the age gate (it also deletes the fresh
/// index, two deletes) and one that does not need a record or tombstone (it
/// also deletes the orphan in the empty bucket).
#[tokio::test]
async fn crash_before_record_sweeps_orphan_index() {
    let mem = MemoryStore::new();
    let store = DeleteLog::new(mem);
    let published = put_compaction(&store, &compaction(0x11, &[0], Some(0x21))).await;
    let crashed = index_key(&[0x12; 32], 0x22);
    put_bytes(&store, &crashed).await;
    let other_bucket_orphan = index_key_at(HOUR + 1, &[0x13; 32], 0x23);
    put_bytes(&store, &other_bucket_orphan).await;
    let now = past_unreferenced_gate();
    // An in-flight compaction's index, written an hour before `now`.
    store
        .inner
        .set_clock_ms(u64::try_from((now - NS_PER_HOUR) / 1_000_000).unwrap());
    let fresh = index_key(&[0x14; 32], 0x24);
    put_bytes(&store, &fresh).await;

    // The full pass, whose report feeds the maintain metrics.
    let report = crate::sweep::sweep_shard(
        &store,
        &FixedClock::new(now),
        &cfg(),
        &NoLeases,
        &tenant(),
        SIGNAL,
        SHARD,
    )
    .await
    .expect("sweep");

    assert_eq!(
        (
            report.unreferenced_parts_deleted,
            report.unreferenced_parts_bytes
        ),
        (1, OBJECT.len() as u64)
    );
    assert_eq!(store.take(), set(&[&crashed]));
    for kept in [
        published.index_key.as_ref().unwrap(),
        &fresh,
        &other_bucket_orphan,
        &published.part_keys[0],
    ] {
        assert!(present(&store, kept).await, "{kept} kept");
    }
}

/// Two builders of one bucket wrote two index keys; the record's
/// `CreateIfAbsent` picked the first, which names its key. The loser's key is
/// unreferenced and goes; the winner's stays. Deletes exactly one key.
#[tokio::test]
async fn competing_builders_one_record() {
    let store = DeleteLog::new(MemoryStore::new());
    let winner = put_compaction(&store, &compaction(0x31, &[0], Some(0x41))).await;
    let loser = index_key(&[0x31; 32], 0x42);
    put_bytes(&store, &loser).await;

    let deleted = sweep_unreferenced_parts(
        &store,
        &FixedClock::new(past_unreferenced_gate()),
        &cfg(),
        &NoLeases,
        &tenant(),
        SIGNAL,
        SHARD,
    )
    .await
    .expect("sweep");

    assert_eq!(deleted, 1);
    assert_eq!(store.take(), set(&[&loser]));
    assert!(present(&store, winner.index_key.as_ref().unwrap()).await);
}

// --- Rule 2: superseded indexes -------------------------------------------

async fn superseded_pass(
    store: &dyn ObjectStoreBackend,
    lease: &dyn LeaseCheck,
) -> crate::sweep::SupersededSweepOutcome {
    let config = cfg();
    sweep_superseded(
        store,
        &FixedClock::new(config.protection_horizon_ns + 1),
        &config,
        lease,
        &tenant(),
        SIGNAL,
        SHARD,
    )
    .await
    .expect("superseded pass")
}

/// A rewrite supersedes a version 3 compaction record. While HEAD names the
/// record's part and index, nothing goes. Once HEAD no longer does, the pass
/// deletes the record's two parts and its index, then the record: three data
/// deletes and one record delete, and the rewrite's own part and index stay.
#[tokio::test]
async fn supersession_deletes_index() {
    let store = DeleteLog::new(MemoryStore::new());
    let c1 = compaction(0x51, &[0, 1], Some(0x61));
    let old = put_compaction(&store, &c1).await;
    let new = put_rewrite_over(&store, &old.record_key).await;
    put_head_naming(&store, &c1).await;

    let held = superseded_pass(&store, &NoLeases).await;
    assert_eq!(
        (
            held.data_deleted,
            held.records_deleted,
            held.held_by_snapshot
        ),
        (0, 0, 4),
        "two parts, the index and the record are held while HEAD names them"
    );
    assert_eq!(store.take(), BTreeSet::new());

    store.delete(&head_key()).await.expect("drop HEAD");
    store.take();
    // The full pass, whose report feeds the maintain metrics: the two parts
    // and the index, each at the size its record carries.
    let config = cfg();
    let report = crate::sweep::sweep_shard(
        &store,
        &FixedClock::new(config.protection_horizon_ns + 1),
        &config,
        &NoLeases,
        &tenant(),
        SIGNAL,
        SHARD,
    )
    .await
    .expect("sweep");
    assert_eq!(
        (
            report.superseded_data_deleted,
            report.superseded_records_deleted,
            report.superseded_data_bytes,
            report.unreferenced_parts_deleted
        ),
        (3, 1, 1_000 + 1_001 + INDEX_SIZE, 0)
    );
    let old_index = old.index_key.as_ref().unwrap();
    assert_eq!(
        store.take(),
        set(&[
            &old.part_keys[0],
            &old.part_keys[1],
            old_index,
            &old.record_key
        ])
    );
    assert!(present(&store, new.index_key.as_ref().unwrap()).await);
    assert!(present(&store, &new.part_keys[0]).await);
    assert!(present(&store, &new.record_key).await);
}

/// The superseded-input blocker reads the index references of the live part
/// headers, less a reference whose hour the HEAD's part reference retires.
/// Rules out a blocker that ignores `retired_hours` (the retired reference
/// would answer `Named`) and one that ignores header references (the live
/// reference would answer `Clear`).
#[tokio::test]
async fn supersession_blocker_reads_live_header_refs() {
    let c1 = compaction(0x52, &[0], Some(0x62));
    let wanted = [compaction_index(&c1).unwrap().unwrap().object];
    let store = MemoryStore::new();
    for (retired, want) in [
        (Vec::new(), SnapshotGate::Blocked(SnapshotBlock::Named)),
        (vec![HOUR], SnapshotGate::Clear),
    ] {
        let mut reach = reach_with_header_refs(vec![catalog_ref(&c1)], retired.clone());
        let gate = reach
            .object_gate(&store, &tenant(), SIGNAL, HOUR, &wanted)
            .await
            .expect("gate");
        assert_eq!(gate, want, "retired hours {retired:?}");
    }
}

// --- Retention -------------------------------------------------------------

/// A tombstoned bucket holds a version 3 record, its part, its index and an
/// index no record names. Retention deletes all five objects, the tombstone
/// last, and the bucket's `cidx/` prefix lists empty.
#[tokio::test]
async fn retention_deletes_index() {
    let store = DeleteLog::new(MemoryStore::new());
    let (bucket, tombstone) = put_tombstone(&store, HOUR).await;
    let c1 = put_compaction(&store, &compaction(0x71, &[0], Some(0x81))).await;
    let unnamed = index_key(&[0x72; 32], 0x82);
    put_bytes(&store, &unnamed).await;

    let outcome = retention_pass(&mut SnapshotReachability::new(), &store, &NoLeases, &bucket)
        .await
        .expect("retention");

    assert_eq!(outcome, RetentionOutcome::Swept);
    assert_eq!(
        store.take(),
        set(&[
            &c1.record_key,
            &c1.part_keys[0],
            c1.index_key.as_ref().unwrap(),
            &unnamed,
            &tombstone
        ])
    );
    assert!(cidx_bucket_keys(&store, HOUR).await.is_empty());
}

/// The HEAD's reference to a carried part retires the tombstoned hour, and the
/// part header still holds that hour's index reference. The retention gate
/// does not count it, so retention deletes the record, part, index and
/// tombstone. The same header with the hour not retired holds the bucket with
/// nothing deleted.
///
/// Rules out a blocker that ignores `retired_hours`: it holds the bucket in
/// both cases. See [`reach_with_header_refs`] for why the part has no entry.
#[tokio::test]
async fn retention_deletes_index_under_retired_hours() {
    for (retired, want) in [
        (
            Vec::new(),
            RetentionOutcome::BlockedBySnapshot(SnapshotBlock::Named),
        ),
        (vec![HOUR], RetentionOutcome::Swept),
    ] {
        let store = DeleteLog::new(MemoryStore::new());
        let (bucket, tombstone) = put_tombstone(&store, HOUR).await;
        let record = compaction(0x73, &[0], Some(0x83));
        let c1 = put_compaction(&store, &record).await;
        let mut reach = reach_with_header_refs(vec![catalog_ref(&record)], retired.clone());

        let outcome = retention_pass(&mut reach, &store, &NoLeases, &bucket)
            .await
            .expect("retention");

        assert_eq!(outcome, want, "retired hours {retired:?}");
        let deleted = store.take();
        if retired.is_empty() {
            assert_eq!(deleted, BTreeSet::new());
            assert!(present(&store, c1.index_key.as_ref().unwrap()).await);
        } else {
            assert_eq!(
                deleted,
                set(&[
                    &c1.record_key,
                    &c1.part_keys[0],
                    c1.index_key.as_ref().unwrap(),
                    &tombstone
                ])
            );
            assert!(cidx_bucket_keys(&store, HOUR).await.is_empty());
        }
    }
}

/// A pass deletes the record and its part, then fails on the index delete
/// (one injected fault). The rerun finds no record naming the index, deletes
/// it from the `cidx/` LIST, then the tombstone, and the prefix lists empty.
///
/// Rules out retention that deletes only the indexes a record names: after
/// the first pass no record names it, so it would stay, and the tombstone with
/// it.
#[tokio::test]
async fn retention_crash_between_record_and_index_delete() {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::Delete, ScriptedFault::Transient("crash".into()))
            .with_key_contains("/cidx/")
            .with_occurrence(Occurrence::Nth(1)),
    );
    let store = DeleteLog::new(FaultStore::new(MemoryStore::new(), plan));
    let (bucket, tombstone) = put_tombstone(&store, HOUR).await;
    let c1 = put_compaction(&store, &compaction(0x74, &[0], Some(0x84))).await;
    let index = c1.index_key.clone().unwrap();

    let first = retention_pass(&mut SnapshotReachability::new(), &store, &NoLeases, &bucket).await;
    assert!(first.is_err(), "the injected delete fault fails the pass");
    assert_eq!(store.inner.fault_count(Op::Delete, FaultKind::Transient), 1);
    assert_eq!(store.take(), set(&[&c1.record_key, &c1.part_keys[0]]));
    assert!(present(&store, &index).await);

    let second = retention_pass(&mut SnapshotReachability::new(), &store, &NoLeases, &bucket)
        .await
        .expect("rerun");
    assert_eq!(second, RetentionOutcome::Swept);
    assert_eq!(store.take(), set(&[&index, &tombstone]));
    assert_eq!(store.inner.fault_count(Op::Delete, FaultKind::Transient), 1);
    assert!(cidx_bucket_keys(&store, HOUR).await.is_empty());
}

// --- Legal hold ------------------------------------------------------------

/// A hold over the bucket's `cidx/` prefix and nothing else. Retention, whose
/// bucket is one all-or-nothing batch, deletes nothing. The superseded-input
/// pass holds the chain group the index is in and deletes nothing. The
/// unreferenced-part pass skips the held orphan index and deletes the
/// unheld orphan part beside it.
///
/// Rules out index deletes outside the hold-gated batch: retention and the
/// superseded pass would delete the records and parts.
#[tokio::test]
async fn legal_hold_blocks_index_delete() {
    let hold = HoldPrefix(cidx_bucket_prefix(&tenant(), SIGNAL, SHARD, HOUR).unwrap());

    let store = DeleteLog::new(MemoryStore::new());
    let (bucket, tombstone) = put_tombstone(&store, HOUR).await;
    let c1 = put_compaction(&store, &compaction(0x91, &[0], Some(0xA1))).await;
    let outcome = retention_pass(&mut SnapshotReachability::new(), &store, &hold, &bucket)
        .await
        .expect("retention");
    assert_eq!(outcome, RetentionOutcome::SweptPartial);
    assert_eq!(store.take(), BTreeSet::new());
    for key in [&c1.record_key, &c1.part_keys[0], &tombstone] {
        assert!(present(&store, key).await, "{key} kept");
    }

    let store = DeleteLog::new(MemoryStore::new());
    let old = put_compaction(&store, &compaction(0x92, &[0, 1], Some(0xA2))).await;
    put_rewrite_over(&store, &old.record_key).await;
    let held = superseded_pass(&store, &hold).await;
    assert_eq!(
        (
            held.chain_groups_held_by_legal_hold,
            held.data_deleted,
            held.records_deleted
        ),
        (1, 0, 0)
    );
    assert_eq!(store.take(), BTreeSet::new());

    let store = DeleteLog::new(MemoryStore::new());
    let c3 = compaction(0x93, &[0], Some(0xA3));
    put_compaction(&store, &c3).await;
    let orphan_index = index_key(&[0x94; 32], 0xA4);
    put_bytes(&store, &orphan_index).await;
    let orphan_part = keys::reconstruct_l1_part_key(
        &c3,
        &CompactionPart {
            part_index: 9,
            content_hash: vec![0x99; 32],
            ..Default::default()
        },
    )
    .unwrap();
    put_bytes(&store, &orphan_part).await;
    let deleted = sweep_unreferenced_parts(
        &store,
        &FixedClock::new(past_unreferenced_gate()),
        &cfg(),
        &hold,
        &tenant(),
        SIGNAL,
        SHARD,
    )
    .await
    .expect("sweep");
    assert_eq!(deleted, 1);
    assert_eq!(store.take(), set(&[&orphan_part]));
    assert!(present(&store, &orphan_index).await);
}

/// A compaction record in `HOUR` naming part 0, plus an orphan `l1/` part
/// and an orphan count index in the same shard-hour, all written at store
/// time 0, so past the unreferenced-part age gate. Returns the two orphans.
async fn put_shard_hour_orphans(store: &dyn ObjectStoreBackend) -> (String, String) {
    let record = compaction(0x95, &[0], Some(0xA5));
    put_compaction(store, &record).await;
    let orphan_part = keys::reconstruct_l1_part_key(
        &record,
        &CompactionPart {
            part_index: 9,
            content_hash: vec![0x9A; 32],
            ..Default::default()
        },
    )
    .unwrap();
    put_bytes(store, &orphan_part).await;
    let orphan_index = index_key(&[0x96; 32], 0xA6);
    put_bytes(store, &orphan_index).await;
    (orphan_part, orphan_index)
}

/// One full shard pass past the age gate; returns rule 3's delete counters.
async fn rule3_counters(store: &dyn ObjectStoreBackend, lease: &dyn LeaseCheck) -> (usize, u64) {
    let report = crate::sweep::sweep_shard(
        store,
        &FixedClock::new(past_unreferenced_gate()),
        &cfg(),
        lease,
        &tenant(),
        SIGNAL,
        SHARD,
    )
    .await
    .expect("sweep");
    (
        report.unreferenced_parts_deleted,
        report.unreferenced_parts_bytes,
    )
}

/// PUT one legal-hold set record per scope, as `ravel-cli hold` writes them.
async fn put_holds(store: &dyn ObjectStoreBackend, scopes: &[String]) {
    for (i, scope) in scopes.iter().enumerate() {
        crate::legal_hold::write_hold_set(
            store,
            &tenant(),
            Uuid::from_u128(0x5266_0000 + i as u128),
            1 + i as i64,
            scope,
            "shard hold",
        )
        .await
        .expect("hold");
    }
}

/// A shard hold in the form every hold written today has, the three prefixes
/// `l0/`, `c/` and `l1/` and no `cidx/` prefix. Rule 3 deletes neither the
/// orphan part nor the orphan index beside it: the index is held through its
/// `l1/` sibling prefix.
///
/// The unheld control deletes both, so the fixture is collectable. Rules out
/// a rule 3 that judges the index by its own key only (the index is deleted,
/// counters (1, 6)); one that checks the sibling against the pass snapshot
/// but not in the delete batch's hold re-read (the empty-snapshot case
/// deletes the index); and one that checks the shard-level `l1/` prefix
/// instead of the hour's (the hour hold case deletes the index).
#[tokio::test]
async fn shard_hold_blocks_orphan_index_delete() {
    use crate::legal_hold::{HoldSource, LegalHoldCheck, shard_hold_scopes};

    let object = OBJECT.len() as u64;
    let shard_scopes = shard_hold_scopes(&tenant(), SIGNAL, SHARD).unwrap();
    assert!(
        shard_scopes.iter().all(|s| !s.contains("/cidx/")),
        "{shard_scopes:?}"
    );

    // Control: no hold, both orphans go.
    let store = DeleteLog::new(MemoryStore::new());
    let (part, index) = put_shard_hour_orphans(&store).await;
    assert_eq!(rule3_counters(&store, &NoLeases).await, (2, 2 * object));
    assert_eq!(store.take(), set(&[&part, &index]));

    // The shard hold, read by the pass snapshot and by the batch re-read.
    let store = DeleteLog::new(MemoryStore::new());
    put_holds(&store, &shard_scopes).await;
    let (part, index) = put_shard_hour_orphans(&store).await;
    let lease = LegalHoldCheck::refresh(&store, &tenant())
        .await
        .expect("refresh");
    assert_eq!(lease.active_prefixes().len(), 3);
    assert_eq!(rule3_counters(&store, &lease).await, (0, 0));
    assert_eq!(store.take(), BTreeSet::new());
    for key in [&part, &index] {
        assert!(present(&store, key).await, "{key} kept");
    }

    // The same hold, durable before the batch re-read but absent from the
    // pass snapshot: the batch's own read must hold the index.
    let store = DeleteLog::new(MemoryStore::new());
    put_holds(&store, &shard_scopes).await;
    let (part, index) = put_shard_hour_orphans(&store).await;
    let source = Arc::new(HoldSource::new(tenant()));
    let lease = LegalHoldCheck::empty_with_source(Arc::clone(&source));
    assert_eq!(rule3_counters(&store, &lease).await, (0, 0));
    assert_eq!(source.reread_failures(), 0);
    assert_eq!(store.take(), BTreeSet::new());
    for key in [&part, &index] {
        assert!(present(&store, key).await, "{key} kept");
    }

    // A hold on the hour's `l1/` prefix alone also holds that hour's index.
    let store = DeleteLog::new(MemoryStore::new());
    let l1_hour = format!(
        "t/{}/{}/{}/{SHARD:04}/{}/",
        tenant().to_hex(),
        SIGNAL.key_prefix(),
        keys::L1_DIR,
        keys::ingest_hour_string(HOUR)
    );
    put_holds(&store, &[l1_hour]).await;
    let (part, index) = put_shard_hour_orphans(&store).await;
    let lease = LegalHoldCheck::refresh(&store, &tenant())
        .await
        .expect("refresh");
    assert_eq!(rule3_counters(&store, &lease).await, (0, 0));
    assert_eq!(store.take(), BTreeSet::new());
    for key in [&part, &index] {
        assert!(present(&store, key).await, "{key} kept");
    }
}

// --- Signals ----------------------------------------------------------------

/// Count indexes exist for logs only (ADR-5255 decision 1). On every other
/// signal, a retention pass that sweeps a tombstoned bucket, an unreferenced
/// sweep of the whole shard and a zoned shard pass issue no LIST under
/// `cidx/`. The same passes on logs do list it, which shows the store
/// wrapper sees those LISTs: retention twice (the physical sweep and the
/// verifying emptiness check), the shard sweep and the zoned pass once each.
///
/// Rules out a delete path that lists `cidx/` on every signal (every non-logs
/// row counts 1 or 2 where it wants 0) and one that skips the LIST on logs
/// too (the logs row counts 0).
#[tokio::test]
async fn only_the_logs_signal_lists_cidx() {
    let cidx_lists = |lists: Vec<String>| lists.iter().filter(|p| p.contains("/cidx/")).count();
    for signal in [
        Signal::Logs,
        Signal::Metrics,
        Signal::Spans,
        Signal::Profiles,
        Signal::Alerts,
        Signal::Audit,
    ] {
        let store = DeleteLog::new(MemoryStore::new());
        let (bucket, tombstone) = put_tombstone_for(&store, signal, HOUR).await;
        store.take_lists();

        let outcome = retention_pass(&mut SnapshotReachability::new(), &store, &NoLeases, &bucket)
            .await
            .expect("retention");
        assert_eq!(outcome, RetentionOutcome::Swept, "{signal:?}");
        assert_eq!(store.take(), set(&[&tombstone]), "{signal:?}");
        let retention = store.take_lists();
        assert!(!retention.is_empty(), "{signal:?}");

        let clock = FixedClock::new(past_unreferenced_gate());
        sweep_unreferenced_parts(&store, &clock, &cfg(), &NoLeases, &tenant(), signal, SHARD)
            .await
            .expect("unreferenced sweep");
        let unreferenced = store.take_lists();
        assert!(!unreferenced.is_empty(), "{signal:?}");

        crate::sweep::sweep_shard_zoned(
            &store,
            &clock,
            &cfg(),
            &NoLeases,
            &tenant(),
            signal,
            SHARD,
            &[HOUR],
        )
        .await
        .expect("zoned sweep");
        let zoned = store.take_lists();

        assert_eq!(
            COUNT_INDEX_LIST_SIGNALS.contains(&signal),
            signal_carries_count_indexes(signal),
            "{signal:?}"
        );
        let want = if signal == Signal::Logs {
            (2, 1, 1)
        } else {
            (0, 0, 0)
        };
        assert_eq!(
            (
                cidx_lists(retention),
                cidx_lists(unreferenced),
                cidx_lists(zoned)
            ),
            want,
            "{signal:?}"
        );
    }
}

// --- A refused `cidx/` LIST (issue #5464) -----------------------------------

/// `FaultStore` scripts no access-denied fault, so the refusal is a
/// `Permanent` fault with this message, which [`Denying`] reports as
/// [`StoreError::AccessDenied`], the class the S3 backend maps a 403 to.
const DENIED: &str = "denied by test policy";

/// Reports a LIST's scripted [`DENIED`] fault as [`StoreError::AccessDenied`].
struct Denying<S>(S);

#[async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for Denying<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> std::result::Result<PutOutcome, StoreError> {
        self.0.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> std::result::Result<GetOutcome, StoreError> {
        self.0.get(key, range).await
    }

    async fn head(&self, key: &str) -> std::result::Result<ObjectMeta, StoreError> {
        self.0.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> std::result::Result<ListPage, StoreError> {
        self.0.list(prefix, page).await.map_err(|err| match err {
            StoreError::Permanent(msg) if msg == DENIED => StoreError::AccessDenied(msg),
            other => other,
        })
    }

    async fn list_delimited(&self, prefix: &str) -> std::result::Result<DelimitedList, StoreError> {
        self.0.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> std::result::Result<(), StoreError> {
        self.0.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.0.capabilities()
    }
}

type FaultedStore = DeleteLog<Denying<FaultStore<Arc<MemoryStore>>>>;

/// `mem` behind a store that fails LISTs under `cidx/` with `fault`.
fn cidx_list_fails(
    mem: &Arc<MemoryStore>,
    fault: ScriptedFault,
    occurrence: Occurrence,
) -> FaultedStore {
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::List, fault)
            .with_key_contains("/cidx/")
            .with_occurrence(occurrence),
    );
    DeleteLog::new(Denying(FaultStore::new(Arc::clone(mem), plan)))
}

/// `mem` behind a store that refuses every LIST under `cidx/`.
fn cidx_list_denied(mem: &Arc<MemoryStore>) -> FaultedStore {
    cidx_list_fails(
        mem,
        ScriptedFault::Permanent(DENIED.into()),
        Occurrence::Always,
    )
}

fn refused_lists(store: &FaultedStore) -> u64 {
    store.inner.0.fault_count(Op::List, FaultKind::Permanent)
}

/// `(retention, sweep, gc)` of the logs refusal counter.
fn refused_counts() -> [u64; 3] {
    CountIndexListSite::ALL.map(|site| count_index_list_refused_total(SIGNAL, site))
}

fn refused_since(before: [u64; 3]) -> [u64; 3] {
    let after = refused_counts();
    std::array::from_fn(|i| after[i] - before[i])
}

#[derive(Clone, Default)]
struct WarnLog(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for WarnLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl WarnLog {
    /// Capture this thread's warnings until the guard drops.
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        // With one dispatcher registered, a callsite's interest is cached from
        // whichever thread reaches it first; a second, process-wide one keeps
        // interest computed across every live dispatcher instead.
        static KEEP_TWO_DISPATCHERS: std::sync::OnceLock<tracing::Dispatch> =
            std::sync::OnceLock::new();
        KEEP_TWO_DISPATCHERS
            .get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        let log = Self::default();
        let writer = log.clone();
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::WARN)
                .finish(),
        );
        (log, guard)
    }

    /// The refusal warnings captured so far.
    fn refusals(&self) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|l| l.contains("refused the LIST of a count-index prefix"))
            .map(str::to_string)
            .collect()
    }
}

/// One warning, naming `site`, `prefix` and the policy file to fix.
fn assert_one_refusal_warning(log: &WarnLog, site: &str, prefix: &str) {
    let lines = log.refusals();
    assert_eq!(lines.len(), 1, "{lines:?}");
    for want in [
        " WARN ",
        &format!("site=\"{site}\""),
        &format!("prefix=\"{prefix}\""),
        "count-index grant",
        "deploy/iam/maintain.json",
    ] {
        assert!(lines[0].contains(want), "{want} on {}", lines[0]);
    }
}

/// PUT an L0 commit record in `hour` and an object at its data key. Returns
/// both keys.
async fn put_l0(store: &dyn ObjectStoreBackend, hour: u32) -> (String, String) {
    let rec = record::build(record::NewCommitRecord {
        tenant_hash: tenant(),
        signal: SIGNAL,
        shard: SHARD,
        writer_id: Uuid::from_u128(0x5464),
        writer_epoch: 1,
        writer_seq: u64::from(hour),
        object_size: OBJECT.len() as u64,
        content_hash: [0x54; 32],
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: 1,
        max_event_ts_ns: 2,
        min_ingest_ts_ns: 1,
        max_ingest_ts_ns: 2,
        segment_format_version: 1,
        created_unix_ns: i64::from(hour) * NS_PER_HOUR,
        ingest_hour_bucket: hour,
    })
    .expect("commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    put_bytes(store, &data_key).await;
    let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
    store
        .put(&commit_key, record::encode(&rec), PutOptions::default())
        .await
        .expect("seed commit record");
    (commit_key, data_key)
}

async fn unreferenced_pass(store: &dyn ObjectStoreBackend) -> crate::error::Result<usize> {
    sweep_unreferenced_parts(
        store,
        &FixedClock::new(past_unreferenced_gate()),
        &cfg(),
        &NoLeases,
        &tenant(),
        SIGNAL,
        SHARD,
    )
    .await
}

/// Every key left of the logs `hour` bucket whose key names the hour: under
/// its commit prefix, `l1/` and `cidx/`, and its unnamed-since marker.
async fn bucket_keys(store: &dyn ObjectStoreBackend, hour: u32) -> Vec<String> {
    let hour = keys::ingest_hour_string(hour);
    list_all(store, &format!("t/{}/l/", tenant().to_hex()))
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .filter(|k| k.contains(&hour))
        .collect()
}

/// Retention of a tombstoned bucket whose `cidx/` LIST is refused deletes the
/// commit record, compaction record, L0 object and L1 part, and keeps the
/// tombstone and its marker beside the index it could not see. Both LISTs, before the deletes
/// and at the verifying check, are refused; the pass counts and warns once.
/// The next pass whose LIST is allowed deletes the index, then the tombstone,
/// and leaves nothing in the bucket.
///
/// Rules out a pass that stops on the refusal (an error, nothing deleted), one
/// that deletes the tombstone and strands the index, and one that keeps the
/// tombstone but never lists `cidx/` again.
#[tokio::test]
async fn a_refused_cidx_list_keeps_the_tombstone_until_the_index_is_deleted() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    let (bucket, tombstone) = put_tombstone(&mem, HOUR).await;
    let (commit, data) = put_l0(&mem, HOUR).await;
    let c1 = put_compaction(&mem, &compaction(0x91, &[0], Some(0xA1))).await;
    let index = c1.index_key.clone().unwrap();
    assert_eq!(
        BTreeSet::from_iter(bucket_keys(&mem, HOUR).await),
        set(&[
            &tombstone,
            &commit,
            &c1.record_key,
            &c1.part_keys[0],
            &index
        ])
    );
    let store = cidx_list_denied(&mem);
    let before = refused_counts();
    let (log, _guard) = WarnLog::capture();

    let outcome = retention_pass(&mut SnapshotReachability::new(), &store, &NoLeases, &bucket)
        .await
        .expect("a refused cidx/ LIST does not fail retention");

    assert_eq!(outcome, RetentionOutcome::SweptPartial);
    assert_eq!(
        store.take(),
        set(&[&commit, &data, &c1.record_key, &c1.part_keys[0]])
    );
    let marker = keys::retention_unnamed_marker_key(&tenant(), SIGNAL, SHARD, HOUR).unwrap();
    assert_eq!(
        BTreeSet::from_iter(bucket_keys(&mem, HOUR).await),
        set(&[&tombstone, &marker, &index])
    );
    assert_eq!(refused_lists(&store), 2, "both cidx/ LISTs were refused");
    assert_eq!(refused_since(before), [1, 0, 0]);
    let prefix = cidx_bucket_prefix(&tenant(), SIGNAL, SHARD, HOUR).unwrap();
    assert_one_refusal_warning(&log, "retention", &prefix);
    let kept = "tombstone kept until the count-index grant allows the list";
    assert!(log.refusals()[0].contains(kept), "{:?}", log.refusals());

    let lifted = DeleteLog::new(Arc::clone(&mem));
    let outcome = retention_pass(
        &mut SnapshotReachability::new(),
        &lifted,
        &NoLeases,
        &bucket,
    )
    .await
    .expect("next pass");
    assert_eq!(outcome, RetentionOutcome::Swept);
    assert_eq!(lifted.take(), set(&[&index, &tombstone]));
    assert_eq!(bucket_keys(&mem, HOUR).await, Vec::<String>::new());
    assert_eq!(refused_since(before), [1, 0, 0]);
}

/// Either of a pass's two `cidx/` LISTs refused on its own keeps the
/// tombstone, in a bucket that holds no index; the next pass, with neither
/// refused, deletes it.
///
/// Rules out a pass that judges the refusal at only one of the two LISTs.
#[tokio::test]
async fn one_refused_cidx_list_of_the_two_keeps_the_tombstone() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    for nth in [1, 2] {
        let mem = Arc::new(MemoryStore::new());
        let (bucket, tombstone) = put_tombstone(&mem, HOUR).await;
        let store = cidx_list_fails(
            &mem,
            ScriptedFault::Permanent(DENIED.into()),
            Occurrence::Nth(nth),
        );
        for (want, deleted) in [
            (RetentionOutcome::SweptPartial, BTreeSet::new()),
            (RetentionOutcome::Swept, set(&[&tombstone])),
        ] {
            let outcome =
                retention_pass(&mut SnapshotReachability::new(), &store, &NoLeases, &bucket)
                    .await
                    .expect("retention");
            assert_eq!(outcome, want, "LIST {nth} refused");
            assert_eq!(store.take(), deleted, "LIST {nth} refused");
            assert_eq!(refused_lists(&store), 1, "LIST {nth} refused");
        }
    }
}

/// Two tombstoned buckets of one shard in one pass, the first's `cidx/` prefix
/// refused and the second's allowed: the second is retired in that pass,
/// index and tombstone included.
///
/// Rules out a pass that keeps a tombstone whose own LIST succeeded, whether
/// for every logs bucket or for every bucket of a shard with one refusal.
#[tokio::test]
async fn an_allowed_cidx_list_retires_its_bucket_beside_a_refused_one() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    let (refused, kept) = put_tombstone(&mem, HOUR).await;
    let (allowed, tombstone) = put_tombstone(&mem, HOUR + 1).await;
    let (commit, data) = put_l0(&mem, HOUR + 1).await;
    let index = index_key_at(HOUR + 1, &[0x98; 32], 0xA8);
    put_bytes(&mem, &index).await;
    let plan = FaultPlan::empty().with_rule(
        Rule::new(Op::List, ScriptedFault::Permanent(DENIED.into()))
            .with_key_contains(cidx_bucket_prefix(&tenant(), SIGNAL, SHARD, HOUR).unwrap())
            .with_occurrence(Occurrence::Always),
    );
    let store = DeleteLog::new(Denying(FaultStore::new(Arc::clone(&mem), plan)));

    let mut pass = SnapshotReachability::new();
    let outcome = retention_pass(&mut pass, &store, &NoLeases, &refused)
        .await
        .expect("retention");
    assert_eq!(outcome, RetentionOutcome::SweptPartial);
    assert_eq!(refused_lists(&store), 2);
    assert_eq!(store.take(), BTreeSet::new());
    assert!(present(&mem, &kept).await);

    let outcome = retention_pass(&mut pass, &store, &NoLeases, &allowed)
        .await
        .expect("retention");
    assert_eq!(outcome, RetentionOutcome::Swept);
    assert_eq!(store.take(), set(&[&commit, &data, &index, &tombstone]));
    assert_eq!(bucket_keys(&mem, HOUR + 1).await, Vec::<String>::new());
}

/// Two tombstoned buckets of one shard in one retention pass: four refused
/// LISTs, one count and one warning. The next pass counts again.
///
/// Rules out counting per LIST (4) or per bucket (2).
#[tokio::test]
async fn a_retention_pass_reports_a_refused_shard_once() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    let mut buckets = Vec::new();
    for hour in [HOUR, HOUR + 1, HOUR + 2] {
        buckets.push(put_tombstone(&mem, hour).await.0);
    }
    let store = cidx_list_denied(&mem);
    let before = refused_counts();
    let (log, _guard) = WarnLog::capture();

    let mut pass = SnapshotReachability::new();
    for bucket in &buckets[..2] {
        let outcome = retention_pass(&mut pass, &store, &NoLeases, bucket)
            .await
            .expect("retention");
        assert_eq!(outcome, RetentionOutcome::SweptPartial);
    }
    assert_eq!(refused_lists(&store), 4);
    assert_eq!(refused_since(before), [1, 0, 0]);
    let first = cidx_bucket_prefix(&tenant(), SIGNAL, SHARD, HOUR).unwrap();
    assert_one_refusal_warning(&log, "retention", &first);

    retention_pass(
        &mut SnapshotReachability::new(),
        &store,
        &NoLeases,
        &buckets[2],
    )
    .await
    .expect("next pass");
    assert_eq!(refused_since(before), [2, 0, 0]);
    assert_eq!(log.refusals().len(), 2);
}

/// The unreferenced-part sweep whose `cidx/` LIST is refused deletes the
/// unreferenced part and leaves the named part and both indexes. Once the LIST
/// is allowed, the next sweep deletes exactly the strays: one in a bucket with
/// a record, one in a tombstoned bucket.
#[tokio::test]
async fn the_sweep_deletes_parts_when_the_cidx_list_is_refused_and_strays_later() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    let c1 = put_compaction(&mem, &compaction(0x92, &[0], Some(0xA2))).await;
    let losing = compaction(0x93, &[7], None);
    let orphan_part = keys::reconstruct_l1_part_key(&losing, &losing.parts[0]).expect("part key");
    put_bytes(&mem, &orphan_part).await;
    let stray = index_key(&[0x94; 32], 0xA4);
    put_bytes(&mem, &stray).await;
    put_tombstone(&mem, HOUR + 1).await;
    let tombstoned_stray = index_key_at(HOUR + 1, &[0x95; 32], 0xA5);
    put_bytes(&mem, &tombstoned_stray).await;
    let store = cidx_list_denied(&mem);
    let before = refused_counts();
    let (log, guard) = WarnLog::capture();

    let deleted = unreferenced_pass(&store)
        .await
        .expect("a refused cidx/ LIST does not fail the sweep");

    assert_eq!(deleted, 1);
    assert_eq!(store.take(), set(&[&orphan_part]));
    assert_eq!(refused_lists(&store), 1);
    assert_eq!(refused_since(before), [0, 1, 0]);
    let prefix = cidx_shard_prefix(&tenant(), SIGNAL, SHARD).unwrap();
    assert_one_refusal_warning(&log, "sweep", &prefix);
    drop(guard);

    let lifted = DeleteLog::new(Arc::clone(&mem));
    assert_eq!(unreferenced_pass(&lifted).await.expect("next sweep"), 2);
    assert_eq!(lifted.take(), set(&[&stray, &tombstoned_stray]));
    assert!(present(&mem, c1.index_key.as_ref().unwrap()).await);
    assert!(present(&mem, &c1.part_keys[0]).await);
    assert_eq!(refused_since(before), [0, 1, 0]);
}

/// A zoned sweep LISTs `cidx/` once per hour; refused on both of its hours, it
/// counts and warns once.
#[tokio::test]
async fn a_zoned_sweep_reports_a_refused_shard_once() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    let mem = Arc::new(MemoryStore::new());
    let store = cidx_list_denied(&mem);
    let before = refused_counts();
    let (log, _guard) = WarnLog::capture();

    crate::sweep::sweep_shard_zoned(
        &store,
        &FixedClock::new(past_unreferenced_gate()),
        &cfg(),
        &NoLeases,
        &tenant(),
        SIGNAL,
        SHARD,
        &[HOUR, HOUR + 1],
    )
    .await
    .expect("zoned sweep");

    assert_eq!(refused_lists(&store), 2);
    assert_eq!(refused_since(before), [0, 1, 0]);
    assert_eq!(log.refusals().len(), 1);
}

/// Every other error on the same LISTs fails the pass and counts nothing: a
/// retryable failure never reads as an empty prefix. Retention's first LIST
/// fails before any delete; its verifying LIST fails with the tombstone still
/// in place.
///
/// Rules out a tolerance of any LIST error.
#[tokio::test]
async fn any_other_cidx_list_error_still_fails_the_pass() {
    let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
    for fault in [
        ScriptedFault::Transient("blip".into()),
        ScriptedFault::Throttled { retry_after_ms: 1 },
        ScriptedFault::Timeout,
        ScriptedFault::Permanent("not a refusal".into()),
    ] {
        let kind = fault.kind();
        let mem = Arc::new(MemoryStore::new());
        let (bucket, tombstone) = put_tombstone(&mem, HOUR).await;
        let c1 = put_compaction(&mem, &compaction(0x96, &[0], Some(0xA6))).await;
        let losing = compaction(0x97, &[7], None);
        let orphan = keys::reconstruct_l1_part_key(&losing, &losing.parts[0]).expect("part key");
        put_bytes(&mem, &orphan).await;
        let before = refused_counts();

        let store = cidx_list_fails(&mem, fault.clone(), Occurrence::Always);
        let sweep = unreferenced_pass(&store).await;
        assert!(
            matches!(sweep, Err(MaintainError::Store(_))),
            "{kind:?}: {sweep:?}"
        );
        let retention =
            retention_pass(&mut SnapshotReachability::new(), &store, &NoLeases, &bucket).await;
        assert!(
            matches!(retention, Err(MaintainError::Store(_))),
            "{kind:?}: {retention:?}"
        );
        assert_eq!(store.inner.0.fault_count(Op::List, kind), 2);
        assert_eq!(store.take(), BTreeSet::new(), "{kind:?}");

        let store = cidx_list_fails(&mem, fault, Occurrence::Nth(2));
        let verifying =
            retention_pass(&mut SnapshotReachability::new(), &store, &NoLeases, &bucket).await;
        assert!(
            matches!(verifying, Err(MaintainError::Store(_))),
            "{kind:?}: {verifying:?}"
        );
        assert_eq!(store.inner.0.fault_count(Op::List, kind), 1);
        assert_eq!(
            store.take(),
            set(&[
                &c1.record_key,
                &c1.part_keys[0],
                &orphan,
                c1.index_key.as_ref().unwrap()
            ])
        );
        assert!(present(&mem, &tombstone).await, "{kind:?}");
        assert_eq!(refused_since(before), [0, 0, 0], "{kind:?}");
    }
}

// --- Keys -------------------------------------------------------------------

/// The index key a record derives sits under the record's own `t/<tenant>/`
/// segment, which is what the store's KMS routing sends through the tenant's
/// key (ADR-5255 decision 8, Encryption).
#[test]
fn cidx_put_uses_tenant_key() {
    let record = compaction(0xB1, &[0], Some(0xC1));
    let key = compaction_index(&record).unwrap().unwrap().key;
    assert!(
        key.starts_with(&format!("t/{}/l/cidx/0003/", tenant().to_hex())),
        "{key}"
    );
    assert!(ravel_object_store::routes_through_tenant_key(&key));
    let prefix = cidx_shard_prefix(&tenant(), SIGNAL, SHARD).unwrap();
    assert_eq!(parse_cidx_hour(&prefix, &key), Some(HOUR));
}

/// A key under `cidx/` that is not `<hour>/<16 hex>.<16 hex>.cidx` never
/// parses, so no rule deletes it.
#[test]
fn a_malformed_cidx_key_never_parses() {
    let prefix = cidx_shard_prefix(&tenant(), SIGNAL, SHARD).unwrap();
    let good = index_key(&[0xB2; 32], 0xC2);
    assert!(parse_cidx_hour(&prefix, &good).is_some());
    let hour = keys::ingest_hour_string(HOUR);
    for bad in [
        format!("{prefix}{hour}/stray"),
        format!("{prefix}{hour}/1111111111111111.2222222222222222.rseg"),
        format!("{prefix}{hour}/111111111111111.2222222222222222.cidx"),
        format!("{prefix}{hour}/1111111111111111.2222222222222222.x.cidx"),
        format!("{prefix}notanhour/1111111111111111.2222222222222222.cidx"),
    ] {
        assert_eq!(parse_cidx_hour(&prefix, &bad), None, "{bad}");
    }
}

/// The writer's key, the sweeps' key for a compaction and a rewrite record,
/// and the public key `maintain verify-custody` walks are one key, written
/// out here by hand so a change to the shared derivation fails this test
/// rather than moving every caller together.
#[test]
fn every_index_key_path_derives_the_literal_key() {
    const LITERAL: &str = "t/c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1/l/cidx/0003/19700102T17/\
                           abababababababab.cdcdcdcdcdcdcdcd.cidx";
    let input_set_hash = [0xab; 32];
    let index = index_ref(0xcd);
    let signal = ravel_commit::signal::to_proto(SIGNAL) as i32;

    let public =
        record_count_index_key(&tenant().0, signal, SHARD, HOUR, &input_set_hash, &index).unwrap();
    assert_eq!(public, LITERAL);

    let bucket = Bucket::new(tenant(), SIGNAL, SHARD, HOUR);
    assert_eq!(
        output_index_key(&bucket, &input_set_hash, &index).unwrap(),
        LITERAL
    );

    let compaction = CompactionRecord {
        tenant_hash: tenant().0.to_vec(),
        signal,
        shard: SHARD,
        ingest_hour_bucket: HOUR,
        input_set_hash: input_set_hash.to_vec(),
        count_index: Some(index.clone()),
        ..CompactionRecord::default()
    };
    assert_eq!(compaction_index(&compaction).unwrap().unwrap().key, LITERAL);

    let rewrite = RewriteRecord {
        tenant_hash: tenant().0.to_vec(),
        signal,
        shard: SHARD,
        ingest_hour_bucket: HOUR,
        input_set_hash: input_set_hash.to_vec(),
        count_index: Some(index),
        ..RewriteRecord::default()
    };
    assert_eq!(rewrite_index(&rewrite).unwrap().unwrap().key, LITERAL);
}
