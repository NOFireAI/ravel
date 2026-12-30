//! The RSEG version every maintenance producer writes follows the active
//! `rseg` version in `sys/compat` (ADR-4233 decision 3, ADR-5698 decision 2):
//! 7 while 7 is active and 8 once 8 is, through [`compact_bucket`], the L0
//! migration, the part re-encode and the erasure rewrite. Every assertion is
//! on the exact version, in both the record and the object's trailer.
//!
//! `sys/compat` is written with the catalog's own functions and read through a
//! real `CompatView`. Version 8 needs no feature; `format_drill.rs` covers the
//! drill version above it.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use common::*;
use prost::Message;
use ravel_commit::keys::{self, BucketEntry};
use ravel_commit::record;
use ravel_maintain::rewrite::{MigrateOutcome, ReencodeOutcome, reencode_compaction_parts};
use ravel_maintain::{
    CompactionOutcome, CompactorConfig, ErasureRewriteOutcome, FixedClock, MaintainError,
    MaintainMemo, NoLeases, PendingErasureRequest, compact_bucket, erasure_rewrite_bucket,
    migrate_bucket_format,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::{
    CommitRecord, CompactionRecord, ErasurePredicateMatcher, ErasureRequest, RewriteRecord,
};
use ravel_segment::{
    IngestBounds, ReaderLimits, SegmentIdentity, SegmentVersion, SegmentWriter, SeriesInputV3,
    SeriesValues, ValueKind, open_from_full,
};
use ravel_types::Signal;
use uuid::Uuid;

/// The common two-input bucket: `keep` and `victim`, 4 samples.
fn specs() -> [InputSpec; 2] {
    [
        InputSpec::new(
            Uuid::from_u128(1),
            10,
            1,
            vec![
                raw_series("keep", &[("k", "a")], &[(1_000, 1.0)]),
                raw_series("victim", &[("k", "b")], &[(1_000, 5.0)]),
            ],
        ),
        InputSpec::new(
            Uuid::from_u128(2),
            10,
            2,
            vec![
                raw_series("keep", &[("k", "a")], &[(2_000, -0.0)]),
                raw_series("victim", &[("k", "b")], &[(3_000, 3.0)]),
            ],
        ),
    ]
}

/// Seed `specs()`, each input written at its version by the segment writer and
/// recorded at it.
async fn seed_at(store: &dyn ObjectStoreBackend, versions: [SegmentVersion; 2]) {
    for (spec, version) in specs().iter().zip(versions) {
        let series = spec
            .series
            .iter()
            .map(|(id, labels, samples)| SeriesInputV3 {
                series_id: *id,
                labels: labels.clone(),
                value_kind: ValueKind::Scalar,
                values: SeriesValues::Scalar(samples.clone()),
            })
            .collect();
        let written = SegmentWriter::write_histograms_with_exemplars_at(
            version,
            series,
            SegmentIdentity {
                tenant_hash: tenant_hash().0,
                shard: SHARD,
                writer_id: spec.writer_id.to_string(),
                writer_epoch: spec.epoch,
                writer_seq: spec.seq,
            },
            IngestBounds {
                min_ingest_ts_ns: spec.created_unix_ns,
                max_ingest_ts_ns: spec.created_unix_ns,
            },
            Vec::new(),
        )
        .expect("write L0");
        let content_hash = written.summary.blake3;
        let data_key = keys::data_key(
            &tenant_hash(),
            Signal::Metrics,
            SHARD,
            spec.writer_id,
            spec.epoch,
            spec.seq,
            &content_hash,
        )
        .expect("data key");
        let rec = record::build(record::NewCommitRecord {
            tenant_hash: tenant_hash(),
            signal: Signal::Metrics,
            shard: SHARD,
            writer_id: spec.writer_id,
            writer_epoch: spec.epoch,
            writer_seq: spec.seq,
            object_size: written.bytes.len() as u64,
            content_hash,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: spec.created_unix_ns,
            max_ingest_ts_ns: spec.created_unix_ns,
            segment_format_version: u32::from(version.number()),
            created_unix_ns: spec.created_unix_ns,
            ingest_hour_bucket: spec.hour,
        })
        .expect("build commit record");
        put(store, &data_key, written.bytes).await;
        let key = keys::commit_key_for_record(&rec).expect("commit key");
        put(store, &key, record::encode(&rec)).await;
    }
}

async fn put(store: &dyn ObjectStoreBackend, key: &str, bytes: bytes::Bytes) {
    store
        .put(key, bytes, PutOptions::default())
        .await
        .expect("put");
}

async fn bucket_keys(
    store: &dyn ObjectStoreBackend,
    wanted: impl Fn(BucketEntry) -> bool,
) -> Vec<String> {
    let b = bucket();
    let prefix =
        keys::commit_shard_hour_prefix(&b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
            .unwrap();
    list_all(store, &prefix)
        .await
        .expect("list")
        .into_iter()
        .map(|m| m.key)
        .filter(|k| keys::partition_bucket_entry(k).is_ok_and(&wanted))
        .collect()
}

async fn compaction_records(store: &dyn ObjectStoreBackend) -> Vec<(String, CompactionRecord)> {
    let mut out = Vec::new();
    for key in bucket_keys(store, |e| matches!(e, BucketEntry::CompactionRecord(_))).await {
        let rec = CompactionRecord::decode(get_full(store, &key).await.as_ref()).unwrap();
        out.push((key, rec));
    }
    out
}

fn trailer_version(obj: &[u8]) -> u32 {
    let location = open_from_full(obj, ReaderLimits::default()).expect("open");
    u32::from(location.version)
}

type Samples = BTreeMap<[u8; 16], Vec<(i64, u64)>>;

/// `(recorded version, trailer version)` of every part, and the samples of all
/// of them.
async fn parts_of(
    store: &dyn ObjectStoreBackend,
    parts: impl IntoIterator<Item = (u32, String)>,
) -> (Vec<(u32, u32)>, Samples) {
    let (mut versions, mut samples) = (Vec::new(), Samples::new());
    for (recorded, key) in parts {
        let obj = get_full(store, &key).await;
        versions.push((recorded, trailer_version(&obj)));
        for (id, points) in read_scalar_samples(&obj) {
            samples.entry(id).or_default().extend(points);
        }
    }
    for points in samples.values_mut() {
        points.sort_unstable();
    }
    (versions, samples)
}

async fn compaction_parts(
    store: &dyn ObjectStoreBackend,
    rec: &CompactionRecord,
) -> (Vec<(u32, u32)>, Samples) {
    let parts: Vec<_> = rec
        .parts
        .iter()
        .map(|p| {
            let key = keys::reconstruct_l1_part_key(rec, p).unwrap();
            (p.segment_format_version, key)
        })
        .collect();
    parts_of(store, parts).await
}

fn clock() -> FixedClock {
    FixedClock::new(sealed_now_ns())
}

async fn compact(store: &dyn ObjectStoreBackend, config: &CompactorConfig) -> CompactionRecord {
    let outcome = compact_bucket(store, &clock(), config, &bucket())
        .await
        .expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let mut records = compaction_records(store).await;
    assert_eq!(records.len(), 1);
    records.remove(0).1
}

/// Record every commit record of the bucket at `version` without touching its
/// object: the bytes stay what the writer produced.
async fn stamp_inputs(store: &dyn ObjectStoreBackend, version: u32) {
    for key in bucket_keys(store, |e| matches!(e, BucketEntry::CommitRecord(_))).await {
        let mut rec = CommitRecord::decode(get_full(store, &key).await.as_ref()).unwrap();
        rec.segment_format_version = version;
        put(store, &key, record::encode(&rec)).await;
    }
}

async fn stores(active: u16) -> (Arc<MemoryStore>, CompactorConfig) {
    let store = Arc::new(MemoryStore::new());
    seed_at(store.as_ref(), [SegmentVersion::V7; 2]).await;
    activate_rseg(store.as_ref(), active).await;
    let config = compat_config(store.clone()).await;
    (store, config)
}

/// Compaction writes the active version: 7 while 7 is active, though this
/// build also writes 8, and 8 once 8 is active, though its inputs are 7 and
/// hold no delta series.
#[tokio::test]
async fn compaction_writes_the_active_rseg_version() {
    for active in [7u16, 8] {
        let (store, config) = stores(active).await;
        let rec = compact(store.as_ref(), &config).await;
        let (versions, samples) = compaction_parts(store.as_ref(), &rec).await;
        let v = u32::from(active);
        assert_eq!(versions, vec![(v, v)], "active {active}");
        assert_eq!(samples, expected_samples(&specs()));
    }
}

/// The L0 migration writes the active version. The inputs are recorded one
/// below it, so that both runs find something below target.
#[tokio::test]
async fn migration_writes_the_active_rseg_version() {
    for active in [7u16, 8] {
        let (store, config) = stores(active).await;
        let v = u32::from(active);
        stamp_inputs(store.as_ref(), v - 1).await;
        let outcome = migrate_bucket_format(store.as_ref(), &clock(), &config, &bucket(), v)
            .await
            .expect("migrate");
        assert!(
            matches!(outcome, MigrateOutcome::Rewritten { .. }),
            "{outcome:?}"
        );
        let records = compaction_records(store.as_ref()).await;
        assert_eq!(records.len(), 1);
        let (versions, samples) = compaction_parts(store.as_ref(), &records[0].1).await;
        assert_eq!(versions, vec![(v, v)], "active {active}");
        assert_eq!(samples, expected_samples(&specs()));
    }
}

/// The part re-encode writes the active version over parts recorded one below
/// it. At 8 the parts are 7 by their bytes too.
#[tokio::test]
async fn reencode_writes_the_active_rseg_version() {
    for active in [7u16, 8] {
        let (store, config) = stores(active).await;
        compact(store.as_ref(), &CompactorConfig::default()).await;
        let (predecessor, mut rec) = compaction_records(store.as_ref()).await.remove(0);
        let v = u32::from(active);
        for part in &mut rec.parts {
            assert_eq!(part.segment_format_version, 7);
            part.segment_format_version = v - 1;
        }
        put(
            store.as_ref(),
            &predecessor,
            record::encode_compaction(&rec),
        )
        .await;

        let later = FixedClock::new(sealed_now_ns() + 1_000);
        let outcome = reencode_compaction_parts(store.as_ref(), &later, &config, &bucket())
            .await
            .expect("re-encode");
        assert!(
            matches!(outcome, ReencodeOutcome::Reencoded { .. }),
            "{outcome:?}"
        );
        let successor = compaction_records(store.as_ref())
            .await
            .into_iter()
            .find(|(k, _)| *k != predecessor)
            .expect("a superseding record")
            .1;
        let (versions, samples) = compaction_parts(store.as_ref(), &successor).await;
        assert_eq!(versions, vec![(v, v)], "active {active}");
        assert_eq!(samples, expected_samples(&specs()));
    }
}

/// The erasure rewrite writes the active version.
#[tokio::test]
async fn erasure_rewrite_writes_the_active_rseg_version() {
    let request_id = Uuid::from_u128(0x5716);
    let request = PendingErasureRequest {
        request_key: keys::erasure_request_key(&tenant_hash(), Signal::Metrics, request_id)
            .expect("dreq key"),
        request: ErasureRequest {
            format_version: 1,
            tenant_hash: tenant_hash().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: request_id.to_string(),
            created_unix_ns: 0,
            predicate: vec![ErasurePredicateMatcher {
                key: "__name__".to_string(),
                value: "victim".to_string(),
            }],
            window_start_ns: 0,
            window_end_ns: 0,
            reason: String::new(),
        },
    };
    for active in [7u16, 8] {
        let (store, config) = stores(active).await;
        let outcome = erasure_rewrite_bucket(
            store.as_ref(),
            &clock(),
            &config,
            &NoLeases,
            &bucket(),
            std::slice::from_ref(&request),
            &mut MaintainMemo::with_default_interval(),
        )
        .await
        .expect("erase");
        assert!(
            matches!(outcome, ErasureRewriteOutcome::Rewritten { .. }),
            "{outcome:?}"
        );
        let is_rewrite = |e| matches!(e, BucketEntry::RewriteRecord(_));
        let records = bucket_keys(store.as_ref(), is_rewrite).await;
        assert_eq!(records.len(), 1);
        let rec =
            RewriteRecord::decode(get_full(store.as_ref(), &records[0]).await.as_ref()).unwrap();
        let parts: Vec<_> = rec
            .parts
            .iter()
            .map(|p| {
                let key = keys::reconstruct_rewrite_part_key(&rec, p).unwrap();
                (p.segment_format_version, key)
            })
            .collect();
        let (versions, samples) = parts_of(store.as_ref(), parts).await;
        let v = u32::from(active);
        assert_eq!(versions, vec![(v, v)], "active {active}");
        let mut kept = expected_samples(&specs());
        kept.remove(&series_id("victim", &[("k", "b")]).0);
        assert_eq!(kept.len(), 1);
        assert_eq!(samples, kept);
    }
}

/// A bucket holding one input at 7 and one at 8 compacts at 8 with every
/// sample kept.
#[tokio::test]
async fn a_bucket_holding_both_versions_compacts_at_8() {
    let store = Arc::new(MemoryStore::new());
    seed_at(store.as_ref(), [SegmentVersion::V7, SegmentVersion::V8]).await;
    activate_rseg(store.as_ref(), 8).await;
    let config = compat_config(store.clone()).await;
    let rec = compact(store.as_ref(), &config).await;
    let (versions, samples) = compaction_parts(store.as_ref(), &rec).await;
    assert_eq!(rec.inputs.len(), 2);
    assert_eq!(versions, vec![(8, 8)]);
    assert_eq!(samples, expected_samples(&specs()));
}

/// While 7 is active a run refuses an RSEG 8 input, which it could read but
/// would have to write back at 7, and writes no part.
#[tokio::test]
async fn a_run_writing_7_refuses_an_rseg_8_input() {
    let store = Arc::new(MemoryStore::new());
    seed_at(store.as_ref(), [SegmentVersion::V7, SegmentVersion::V8]).await;
    activate_rseg(store.as_ref(), 7).await;
    let config = compat_config(store.clone()).await;
    let err = compact_bucket(store.as_ref(), &clock(), &config, &bucket())
        .await
        .expect_err("refused");
    assert!(
        matches!(
            err,
            MaintainError::NewerThanWritable {
                version: 8,
                writable: 7,
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(compaction_records(store.as_ref()).await, Vec::new());
}
