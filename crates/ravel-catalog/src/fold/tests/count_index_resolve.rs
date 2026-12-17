//! ADR-5255 decisions 4, 5 and 9: a resolve carries the count-index
//! references of the `.csnap` parts it already reads, and groups the served
//! level-1 entries by (shard, ingest hour) for the index reader.

use ravel_proto::commit::v1::CountIndexRef;
use ravel_types::TimeRange;

use super::*;
use crate::snapshot::{Snapshot, SnapshotParts};
use crate::{CountIndexClaim, CountIndexGroup};

const HOUR: u32 = 10;

/// An indexed compaction record over `inputs` in (shard 0, `HOUR`), one
/// compaction part per `(min_event_ts_ns, max_event_ts_ns)` in `parts`, each
/// with a content hash derived from `tag` and its index.
async fn publish_parts_compaction(
    store: &MemoryStore,
    inputs: &[&CommitRecord],
    created_unix_ns: i64,
    parts: &[(i64, i64)],
    tag: &str,
    count_index: Option<CountIndexRef>,
) -> CompactionRecord {
    let input_ids: Vec<CompactionInputIdentity> = inputs
        .iter()
        .map(|r| CompactionInputIdentity {
            writer_id: r.writer_id.clone(),
            writer_epoch: r.writer_epoch,
            writer_seq: r.writer_seq,
        })
        .collect();
    let mut hasher = blake3::Hasher::new();
    for id in &input_ids {
        hasher.update(id.writer_id.as_bytes());
        hasher.update(&id.writer_epoch.to_le_bytes());
        hasher.update(&id.writer_seq.to_le_bytes());
    }
    let parts = parts
        .iter()
        .enumerate()
        .map(|(i, &(min_event_ts_ns, max_event_ts_ns))| {
            let payload = format!("{tag}-{i}").into_bytes();
            let index = u8::try_from(i).expect("few parts");
            CompactionPart {
                part_index: u32::from(index),
                first_series_id: vec![index; 16],
                last_series_id: vec![index; 16],
                content_hash: blake3::hash(&payload).as_bytes().to_vec(),
                object_size: payload.len() as u64,
                sample_count: 1,
                series_count: 1,
                run_count: 1,
                min_event_ts_ns,
                max_event_ts_ns,
                segment_format_version: 3,
                declared_column_stats: Vec::new(),
            }
        })
        .collect();
    let mut record = CompactionRecord {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: signal::to_proto(Signal::Metrics).into(),
        shard: 0,
        ingest_hour_bucket: HOUR,
        level: 1,
        inputs: input_ids,
        input_set_hash: hasher.finalize().as_bytes().to_vec(),
        parts,
        created_unix_ns,
        superseded_record_key: String::new(),
        count_index,
    };
    record::stamp_compaction_format_version(&mut record);
    let key = keys::compaction_record_key_for(&record).expect("compaction key");
    store
        .put(
            &key,
            Bytes::from(record.encode_to_vec()),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put compaction record");
    record
}

/// Fold once at `now_at_seal(HOUR + 1)`, with one L0 segment in the hour
/// after `HOUR` so the fold seals past it.
async fn fold_with_tail(store: &Arc<MemoryStore>) -> i64 {
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let now = now_at_seal(HOUR + 1);
    publish_segment(store, 0, Uuid::new_v4(), 1, HOUR + 1, now - NS_PER_HOUR).await;
    catalog
        .fold(&tenant(), Signal::Metrics, Uuid::new_v4(), now, &[], None)
        .await
        .expect("fold");
    now
}

/// Every event time from the start of `HOUR` to `now`.
fn hours_from(now: i64) -> TimeRange {
    TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: now,
    }
}

/// Resolve through a fresh catalog (cold caches) on the entry point that
/// returns the parts, with the accounting this resolve alone recorded.
async fn resolve_with_parts(
    store: &Arc<MemoryStore>,
    range: TimeRange,
    now: i64,
) -> (
    Snapshot,
    SnapshotParts,
    ravel_types::accounting::QueryAccountingSnapshot,
) {
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let accounting = QueryAccounting::new();
    let (snapshot, _origins, parts) = catalog
        .resolve_pruned_with_parts(
            &tenant(),
            Signal::Metrics,
            range,
            &[],
            now,
            None,
            &accounting,
        )
        .await
        .expect("resolve");
    (snapshot, parts, accounting.snapshot())
}

/// The content hash of part `index` of a record published with `tag`.
fn part_hash(tag: &str, index: usize) -> [u8; 32] {
    *blake3::hash(format!("{tag}-{index}").as_bytes()).as_bytes()
}

fn l1_hashes(snapshot: &Snapshot) -> Vec<[u8; 32]> {
    snapshot
        .segments
        .iter()
        .filter(|s| matches!(s.level, crate::SegmentLevel::L1 { .. }))
        .map(|s| s.content_hash)
        .collect()
}

/// A folded part whose header carries a reference hands it to the resolve
/// that read the part, and the hour's group is claimed by it. The resolve
/// issues the same requests as before references were carried: 2 GETs (HEAD
/// and the one part) and 2 LISTs (the listing suffix above the watermark
/// and the pending-erasure prefix), 4 in all.
#[tokio::test]
async fn resolve_carries_count_index_refs() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_segment(&store, 0, Uuid::new_v4(), 1, HOUR, created).await;
    let record = publish_parts_compaction(
        &store,
        &[&seg],
        created,
        &[(created - 1_000, created)],
        "carried",
        Some(tagged_count_index(0x5a)),
    )
    .await;
    let now = fold_with_tail(&store).await;

    let (snapshot, parts, cost) = resolve_with_parts(&store, hours_from(now), now).await;
    let expected = folded_count_index(&record);
    assert_eq!(parts.count_index_refs(), std::slice::from_ref(&expected));
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            served_hashes: vec![part_hash("carried", 0)],
            claim: CountIndexClaim::Single(expected),
        }]
    );
    assert_eq!(cost.s3_requests(AccountedOp::Get), 2, "{cost:?}");
    assert_eq!(cost.s3_requests(AccountedOp::List), 2, "{cost:?}");
    assert_eq!(cost.s3_requests(AccountedOp::Head), 0, "{cost:?}");
    assert_eq!(cost.total_s3_requests(), 4, "{cost:?}");
    assert!(
        parts.heap_bytes()
            > SnapshotParts::new(parts.parts.clone(), parts.origin.clone()).heap_bytes(),
        "the carried references are charged"
    );
}

/// A reference for an hour the part's HEAD ref retires is dropped with the
/// hour's entries: the resolve carries none and serves no group there.
#[tokio::test]
async fn retired_hour_refs_are_dropped() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_segment(&store, 0, Uuid::new_v4(), 1, HOUR, created).await;
    publish_parts_compaction(
        &store,
        &[&seg],
        created,
        &[(created - 1_000, created)],
        "retired",
        Some(tagged_count_index(0x6b)),
    )
    .await;
    let now = fold_with_tail(&store).await;

    let mut head = read_head(store.as_ref()).await;
    let part = head
        .parts
        .iter_mut()
        .find(|p| p.min_hour <= HOUR && HOUR <= p.watermark_hour)
        .expect("a part covers the hour");
    part.retired_hours = vec![HOUR];
    head.format_version = head_format_version_for(&head);
    store
        .put(
            &head_object_key(&tenant(), Signal::Metrics),
            Bytes::from(snapshot_format::encode_head(&head).expect("encode head")),
            PutOptions::default(),
        )
        .await
        .expect("put head");

    let (snapshot, parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    assert!(l1_hashes(&snapshot).is_empty(), "{snapshot:?}");
    assert_eq!(parts.count_index_refs(), []);
    assert_eq!(parts.count_index_groups(&snapshot), vec![]);
}

/// Two records of one hour, each with its own index, put two references in
/// one part header: the group is overlapping, and its hashes are both
/// records' parts.
#[tokio::test]
async fn two_refs_in_one_header_overlap_through_resolve() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg_a = publish_segment(&store, 0, Uuid::new_v4(), 1, HOUR, created).await;
    let seg_c = publish_segment(&store, 0, Uuid::new_v4(), 1, HOUR, created).await;
    let span = [(created - 1_000, created)];
    let a = publish_parts_compaction(
        &store,
        &[&seg_a],
        created,
        &span,
        "a",
        Some(tagged_count_index(0xa1)),
    )
    .await;
    let c = publish_parts_compaction(
        &store,
        &[&seg_c],
        created,
        &span,
        "c",
        Some(tagged_count_index(0xc1)),
    )
    .await;
    let now = fold_with_tail(&store).await;

    let (snapshot, parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    let refs = header_order(vec![folded_count_index(&a), folded_count_index(&c)]);
    assert_eq!(parts.count_index_refs(), refs.as_slice());
    let mut hashes = vec![part_hash("a", 0), part_hash("c", 0)];
    hashes.sort_unstable();
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            served_hashes: hashes,
            claim: CountIndexClaim::Overlapping(refs),
        }]
    );
}

/// A statement window that prunes one of a group's two objects still gets
/// both hashes in the group: validity compares the unpruned set.
#[tokio::test]
async fn group_hashes_are_unpruned() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_segment(&store, 0, Uuid::new_v4(), 1, HOUR, created).await;
    let early = created - NS_PER_HOUR / 2;
    let record = publish_parts_compaction(
        &store,
        &[&seg],
        created,
        &[(created - 1_000, created), (early - 1_000, early)],
        "split",
        Some(tagged_count_index(0x7c)),
    )
    .await;
    let now = fold_with_tail(&store).await;

    let window = TimeRange {
        start_ns: created - 10_000,
        end_ns: now,
    };
    let (snapshot, parts, _) = resolve_with_parts(&store, window, now).await;
    assert_eq!(
        l1_hashes(&snapshot),
        vec![part_hash("split", 0)],
        "the window prunes part 1"
    );
    let mut hashes = vec![part_hash("split", 0), part_hash("split", 1)];
    hashes.sort_unstable();
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            served_hashes: hashes,
            claim: CountIndexClaim::Single(folded_count_index(&record)),
        }]
    );
}

/// A late L0 segment of a compacted hour, and the L0-only hour after it, are
/// in no group.
#[tokio::test]
async fn late_l0_is_in_no_group() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_segment(&store, 0, Uuid::new_v4(), 1, HOUR, created).await;
    let record = publish_parts_compaction(
        &store,
        &[&seg],
        created,
        &[(created - 1_000, created)],
        "late",
        Some(tagged_count_index(0x8d)),
    )
    .await;
    let late = publish_segment(&store, 0, Uuid::new_v4(), 2, HOUR, created + 1_000).await;
    let now = fold_with_tail(&store).await;

    let (snapshot, parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    let late_hash: [u8; 32] = late.content_hash.as_slice().try_into().expect("32 bytes");
    assert!(
        snapshot
            .segments
            .iter()
            .any(|s| s.content_hash == late_hash && s.level == crate::SegmentLevel::L0),
        "the late L0 is served"
    );
    assert!(
        snapshot
            .segments
            .iter()
            .any(|s| s.ingest_hour_bucket == HOUR + 1),
        "the tail hour is served"
    );
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            served_hashes: vec![part_hash("late", 0)],
            claim: CountIndexClaim::Single(folded_count_index(&record)),
        }]
    );
}
