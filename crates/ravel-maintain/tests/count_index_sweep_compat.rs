//! The sweeper that lists `cidx/` (ADR-5255 decision 8) over a bucket written
//! before count indexes existed: version 1 and 2 compaction records, a version
//! 1 rewrite record, and no `cidx/` key. It deletes exactly the keys the
//! sweeper before it deleted. The expected sets below were confirmed by
//! running this file unchanged against the tree before the change.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeSet;

use bytes::Bytes;
use common::CountingStore;
use ravel_commit::{erasure, keys, record};
use ravel_maintain::{
    Bucket, CompactorConfig, FixedClock, NoLeases, RetentionOutcome, SnapshotReachability,
    sweep_superseded, sweep_unreferenced_parts,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_proto::commit::v1::{
    CompactionInputIdentity, CompactionPart, CompactionRecord, RetentionTombstone, RewriteDrop,
    RewriteRecord,
};
use ravel_types::{Signal, TenantHash};
use uuid::Uuid;

const SIGNAL: Signal = Signal::Logs;
const SHARD: u32 = 3;
const HOUR: u32 = 41;
const NS_PER_HOUR: i64 = 3_600_000_000_000;
const RETIRED_AT_NS: i64 = 100 * NS_PER_HOUR;
const WINDOW_NS: i64 = 10 * NS_PER_HOUR;

fn tenant() -> TenantHash {
    TenantHash([0x5a; 16])
}

fn cfg() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

fn input() -> Vec<CompactionInputIdentity> {
    vec![CompactionInputIdentity {
        writer_id: Uuid::from_u128(7).to_string(),
        writer_epoch: 1,
        writer_seq: 1,
    }]
}

fn parts(seeds: &[u8]) -> Vec<CompactionPart> {
    seeds
        .iter()
        .zip(0u32..)
        .map(|(&seed, part_index)| CompactionPart {
            part_index,
            content_hash: vec![seed; 32],
            object_size: 100,
            ..Default::default()
        })
        .collect()
}

async fn put(store: &dyn ObjectStoreBackend, key: &str, data: Bytes) {
    store
        .put(key, data, PutOptions::default())
        .await
        .expect("seed put");
}

/// PUT `record` and an object at each of its part keys. Returns the record key
/// and the part keys.
async fn put_compaction(
    store: &dyn ObjectStoreBackend,
    record: &CompactionRecord,
) -> (String, Vec<String>) {
    let key = keys::compaction_record_key_for(record).unwrap();
    put(store, &key, record::encode_compaction(record)).await;
    let mut part_keys = Vec::new();
    for part in &record.parts {
        let part_key = keys::reconstruct_l1_part_key(record, part).unwrap();
        put(store, &part_key, Bytes::from_static(b"part")).await;
        part_keys.push(part_key);
    }
    (key, part_keys)
}

fn compaction_v1(hour: u32, input_set_hash: u8, seeds: &[u8]) -> CompactionRecord {
    CompactionRecord {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(SIGNAL).into(),
        shard: SHARD,
        ingest_hour_bucket: hour,
        level: 1,
        inputs: input(),
        input_set_hash: vec![input_set_hash; 32],
        parts: parts(seeds),
        ..Default::default()
    }
}

#[tokio::test]
async fn new_sweeper_old_records() {
    let store = CountingStore::new(MemoryStore::new());

    // HOUR: a version 1 record superseded by a version 2 record, and a part no
    // record names.
    let c1 = compaction_v1(HOUR, 0x11, &[0x41, 0x42]);
    let (c1_key, c1_parts) = put_compaction(&store, &c1).await;
    let c2 = CompactionRecord {
        format_version: record::COMPACTION_SUPERSEDING_FORMAT_VERSION,
        input_set_hash: erasure::compute_superseding_compaction_input_set_hash(&input(), &c1_key)
            .to_vec(),
        superseded_record_key: c1_key.clone(),
        parts: parts(&[0x43]),
        ..c1.clone()
    };
    let (c2_key, c2_parts) = put_compaction(&store, &c2).await;
    let stray = keys::reconstruct_l1_part_key(
        &c1,
        &CompactionPart {
            part_index: 9,
            content_hash: vec![0x49; 32],
            ..Default::default()
        },
    )
    .unwrap();
    put(&store, &stray, Bytes::from_static(b"part")).await;

    // HOUR + 1: a version 1 record superseded by a version 1 rewrite record.
    let c3 = compaction_v1(HOUR + 1, 0x13, &[0x44]);
    let (c3_key, c3_parts) = put_compaction(&store, &c3).await;
    let request_id = Uuid::from_u128(0x5266).to_string();
    let r1 = RewriteRecord {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(SIGNAL).into(),
        shard: SHARD,
        ingest_hour_bucket: HOUR + 1,
        inputs: Vec::new(),
        input_set_hash: erasure::compute_rewrite_input_set_hash(
            &[],
            Some(&c3_key),
            std::slice::from_ref(&request_id),
        )
        .to_vec(),
        parts: parts(&[0x45]),
        drops: vec![RewriteDrop {
            request_id,
            dropped_count: 1,
        }],
        created_unix_ns: 0,
        superseded_record_key: c3_key.clone(),
        count_index: None,
    };
    let r1_key = keys::rewrite_record_key_for(&r1).unwrap();
    put(&store, &r1_key, erasure::encode_rewrite(&r1)).await;
    let r1_part = keys::reconstruct_rewrite_part_key(&r1, &r1.parts[0]).unwrap();
    put(&store, &r1_part, Bytes::from_static(b"part")).await;

    // HOUR + 2: a tombstoned bucket with a version 1 record and its part.
    let c4 = compaction_v1(HOUR + 2, 0x14, &[0x46]);
    let (c4_key, c4_parts) = put_compaction(&store, &c4).await;
    let tombstone = RetentionTombstone {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: ravel_commit::signal::to_proto(SIGNAL) as i32,
        shard: SHARD,
        ingest_hour_bucket: HOUR + 2,
        retired_at_ns: RETIRED_AT_NS,
        retention_window_ns: WINDOW_NS as u64,
        record_count_observed: 1,
    };
    let tombstone_key = keys::retention_tombstone_key_for(&tombstone).unwrap();
    put(&store, &tombstone_key, record::encode_tombstone(&tombstone)).await;

    let config = cfg();
    let now = config.protection_horizon_ns + config.unreferenced_part_age_gate_ns() + 1;
    let clock = FixedClock::new(now);
    let superseded = sweep_superseded(&store, &clock, &config, &NoLeases, &tenant(), SIGNAL, SHARD)
        .await
        .expect("superseded pass");
    let unreferenced =
        sweep_unreferenced_parts(&store, &clock, &config, &NoLeases, &tenant(), SIGNAL, SHARD)
            .await
            .expect("unreferenced pass");
    let retention = ravel_maintain::retention::retention_sweep_bucket_with_reach(
        &mut SnapshotReachability::new(),
        &store,
        &FixedClock::new(RETIRED_AT_NS + config.protection_horizon_ns + 1),
        &config,
        Some(WINDOW_NS),
        &NoLeases,
        &Bucket::new(tenant(), SIGNAL, SHARD, HOUR + 2),
    )
    .await
    .expect("retention pass");

    assert_eq!(
        (superseded.data_deleted, superseded.records_deleted),
        (3, 2)
    );
    assert_eq!(unreferenced, 1);
    assert_eq!(retention, RetentionOutcome::Swept);
    let deleted: BTreeSet<String> = store
        .deletes_matching("")
        .into_iter()
        .filter(|(k, _)| !k.contains("/maint/unn/"))
        .map(|(k, n)| {
            assert_eq!(n, 1, "{k} deleted once");
            k
        })
        .collect();
    let expected: BTreeSet<String> = [
        c1_parts[0].clone(),
        c1_parts[1].clone(),
        c1_key,
        c3_parts[0].clone(),
        c3_key,
        stray,
        c4_key,
        c4_parts[0].clone(),
        tombstone_key,
    ]
    .into_iter()
    .collect();
    assert_eq!(deleted, expected);
    for kept in [&c2_key, &c2_parts[0], &r1_key, &r1_part] {
        assert!(store.head(kept).await.is_ok(), "{kept} kept");
    }
}
