//! ADR-5255 decisions 1, 4, 5 and 9: a logs resolve carries the count-index
//! references of the `.csnap` parts it already reads, and groups the served
//! level-1 entries by (shard, ingest hour) for the index reader. A resolve of
//! any other signal collects nothing.

use ravel_proto::commit::v1::CountIndexRef;
use ravel_types::{CommitToken, TimeRange};

use super::*;
use crate::snapshot::{Snapshot, SnapshotParts};
use crate::{CountIndexClaim, CountIndexGroup};

const HOUR: u32 = 10;

/// A commit record for one segment of `signal` in (shard 0, `hour`), with a
/// fake payload whose data object is written only when `publish` is set,
/// together with the record.
async fn segment_record(
    store: &MemoryStore,
    signal: Signal,
    seq: u64,
    hour: u32,
    created_unix_ns: i64,
    publish: bool,
) -> CommitRecord {
    let writer_id = Uuid::new_v4();
    let payload = format!("seg-{signal:?}-{writer_id}-{seq}").into_bytes();
    let record = record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size: payload.len() as u64,
        content_hash: *blake3::hash(&payload).as_bytes(),
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: created_unix_ns - 1_000,
        max_event_ts_ns: created_unix_ns,
        min_ingest_ts_ns: created_unix_ns - 1_000,
        max_ingest_ts_ns: created_unix_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket: hour,
    })
    .expect("valid record");
    if publish {
        let data_key = keys::reconstruct_data_key(&record).expect("data key");
        publish::put_data_object(store, &data_key, Bytes::from(payload))
            .await
            .expect("put data object");
        publish::publish(store, &record, &RetryPolicy::default())
            .await
            .expect("publish");
    }
    record
}

async fn publish_seg(
    store: &MemoryStore,
    signal: Signal,
    seq: u64,
    hour: u32,
    created_unix_ns: i64,
) -> CommitRecord {
    segment_record(store, signal, seq, hour, created_unix_ns, true).await
}

fn input_ids(inputs: &[&CommitRecord]) -> Vec<CompactionInputIdentity> {
    inputs
        .iter()
        .map(|r| CompactionInputIdentity {
            writer_id: r.writer_id.clone(),
            writer_epoch: r.writer_epoch,
            writer_seq: r.writer_seq,
        })
        .collect()
}

/// An indexed compaction record of `signal` over `inputs` in (shard 0,
/// `hour`), one compaction part per `(min_event_ts_ns, max_event_ts_ns)` in
/// `parts`, each with a content hash derived from `tag` and its index.
#[allow(clippy::too_many_arguments)]
async fn publish_parts_compaction(
    store: &MemoryStore,
    signal: Signal,
    hour: u32,
    inputs: &[&CommitRecord],
    created_unix_ns: i64,
    parts: &[(i64, i64)],
    tag: &str,
    count_index: Option<CountIndexRef>,
) -> CompactionRecord {
    let input_ids = input_ids(inputs);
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
        signal: signal::to_proto(signal).into(),
        shard: 0,
        ingest_hour_bucket: hour,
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

/// [`publish_parts_compaction`] over logs in `HOUR` with one part.
async fn publish_logs_compaction(
    store: &MemoryStore,
    inputs: &[&CommitRecord],
    created_unix_ns: i64,
    tag: &str,
    count_index: Option<CountIndexRef>,
) -> CompactionRecord {
    publish_parts_compaction(
        store,
        Signal::Logs,
        HOUR,
        inputs,
        created_unix_ns,
        &[(created_unix_ns - 1_000, created_unix_ns)],
        tag,
        count_index,
    )
    .await
}

/// A logs erasure rewrite of `inputs` in (shard 0, `HOUR`) with one output
/// part whose content hash derives from `tag`.
async fn publish_logs_rewrite(
    store: &MemoryStore,
    inputs: &[&CommitRecord],
    created_unix_ns: i64,
    tag: &str,
    count_index: Option<CountIndexRef>,
) -> RewriteRecord {
    let mut input_ids = input_ids(inputs);
    input_ids.sort_by(|a, b| {
        (a.writer_id.as_str(), a.writer_epoch, a.writer_seq).cmp(&(
            b.writer_id.as_str(),
            b.writer_epoch,
            b.writer_seq,
        ))
    });
    let request_ids = vec![Uuid::new_v4().to_string()];
    let input_set_hash =
        erasure::compute_rewrite_input_set_hash(&input_ids, None, &request_ids).to_vec();
    let payload = format!("{tag}-0").into_bytes();
    let mut record = RewriteRecord {
        format_version: 1,
        tenant_hash: tenant().0.to_vec(),
        signal: signal::to_proto(Signal::Logs) as i32,
        shard: 0,
        ingest_hour_bucket: HOUR,
        inputs: input_ids,
        input_set_hash,
        parts: vec![CompactionPart {
            part_index: 0,
            first_series_id: vec![0u8; 16],
            last_series_id: vec![0xffu8; 16],
            content_hash: blake3::hash(&payload).as_bytes().to_vec(),
            object_size: payload.len() as u64,
            sample_count: 1,
            series_count: 1,
            run_count: 1,
            min_event_ts_ns: created_unix_ns - 1_000,
            max_event_ts_ns: created_unix_ns,
            segment_format_version: 3,
            declared_column_stats: Vec::new(),
        }],
        drops: request_ids
            .iter()
            .map(|request_id| RewriteDrop {
                request_id: request_id.clone(),
                dropped_count: 1,
            })
            .collect(),
        created_unix_ns,
        superseded_record_key: String::new(),
        count_index,
    };
    erasure::stamp_rewrite_format_version(&mut record);
    let key = keys::rewrite_record_key_for(&record).expect("rewrite key");
    store
        .put(
            &key,
            erasure::encode_rewrite(&record),
            PutOptions::default(),
        )
        .await
        .expect("put rewrite record");
    record
}

/// Fold `signal` once at `now_at_seal(last_hour)`, with one L0 segment in
/// `last_hour` so the fold seals through it.
async fn fold_through(
    store: &Arc<MemoryStore>,
    catalog_config: CatalogConfig,
    signal: Signal,
    last_hour: u32,
) -> i64 {
    let catalog = Catalog::new(store.clone(), catalog_config).expect("catalog");
    let now = now_at_seal(last_hour);
    publish_seg(store, signal, 1, last_hour, now - NS_PER_HOUR).await;
    catalog
        .fold(&tenant(), signal, Uuid::new_v4(), now, &[], None)
        .await
        .expect("fold");
    now
}

/// [`fold_through`] with the default one-shard config, sealing `HOUR + 1`.
async fn fold_with_tail(store: &Arc<MemoryStore>, signal: Signal) -> i64 {
    fold_through(store, config(1), signal, HOUR + 1).await
}

/// Every event time from the start of `HOUR` to `now`.
fn hours_from(now: i64) -> TimeRange {
    TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: now,
    }
}

/// Resolve `signal` through a fresh catalog (cold caches) on the entry point
/// that returns the parts, with the accounting this resolve alone recorded.
async fn resolve_parts_with(
    store: &Arc<MemoryStore>,
    signal: Signal,
    range: TimeRange,
    now: i64,
    tokens: &[CommitToken],
    name_filter: Option<&str>,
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
            signal,
            range,
            tokens,
            now,
            name_filter,
            &accounting,
        )
        .await
        .expect("resolve");
    (snapshot, parts, accounting.snapshot())
}

/// A logs resolve with no token and no name filter.
async fn resolve_with_parts(
    store: &Arc<MemoryStore>,
    range: TimeRange,
    now: i64,
) -> (
    Snapshot,
    SnapshotParts,
    ravel_types::accounting::QueryAccountingSnapshot,
) {
    resolve_parts_with(store, Signal::Logs, range, now, &[], None).await
}

/// The content hash of part `index` of a record published with `tag`.
fn part_hash(tag: &str, index: usize) -> [u8; 32] {
    *blake3::hash(format!("{tag}-{index}").as_bytes()).as_bytes()
}

fn sorted(mut hashes: Vec<[u8; 32]>) -> Vec<[u8; 32]> {
    hashes.sort_unstable();
    hashes
}

fn l1_hashes(snapshot: &Snapshot) -> Vec<[u8; 32]> {
    snapshot
        .segments
        .iter()
        .filter(|s| matches!(s.level, crate::SegmentLevel::L1 { .. }))
        .map(|s| s.content_hash)
        .collect()
}

/// A folded part whose header carries a reference hands it to the logs
/// resolve that read the part, and the hour's group is claimed by it. The
/// resolve issues the requests a resolve that returns no parts issues for
/// the same store, and the carriage is charged.
#[tokio::test]
async fn resolve_carries_count_index_refs() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let record = publish_logs_compaction(
        &store,
        &[&seg],
        created,
        "carried",
        Some(tagged_count_index(0x5a)),
    )
    .await;
    let now = fold_with_tail(&store, Signal::Logs).await;

    let (snapshot, parts, cost) = resolve_with_parts(&store, hours_from(now), now).await;
    let expected = folded_count_index(&record);
    assert_eq!(parts.count_index_refs(), std::slice::from_ref(&expected));
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &[part_hash("carried", 0)],
            other_hashes: Vec::new(),
            claim: CountIndexClaim::Single(&expected),
        }]
    );

    let plain = Catalog::new(store.clone(), config(1)).expect("catalog");
    let plain_accounting = QueryAccounting::new();
    plain
        .resolve_pruned_with_admission(
            &tenant(),
            Signal::Logs,
            hours_from(now),
            &[],
            now,
            None,
            &plain_accounting,
        )
        .await
        .expect("plain resolve");
    let plain_cost = plain_accounting.snapshot();
    for op in [AccountedOp::Get, AccountedOp::List, AccountedOp::Head] {
        assert_eq!(
            cost.s3_requests(op),
            plain_cost.s3_requests(op),
            "{op:?}: {cost:?} vs {plain_cost:?}"
        );
    }
    assert_eq!(cost.total_s3_requests(), plain_cost.total_s3_requests());

    let bare = SnapshotParts::new(parts.parts.clone(), parts.origin.clone());
    assert!(
        parts.heap_bytes() > bare.heap_bytes(),
        "the carried references are charged"
    );
    assert_eq!(parts.charged_bytes(), parts.heap_bytes());
    let clone = parts.clone();
    assert!(
        std::ptr::eq(
            clone.count_index_refs().as_ptr(),
            parts.count_index_refs().as_ptr()
        ),
        "a clone shares the carriage"
    );
}

/// With no HEAD the resolve lists the whole window: an indexed compaction's
/// group is `NotCollected`, not `Missing`.
#[tokio::test]
async fn unfolded_store_is_not_collected() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    publish_logs_compaction(
        &store,
        &[&seg],
        created,
        "unfolded",
        Some(tagged_count_index(0x15)),
    )
    .await;
    let now = now_at_seal(HOUR + 1);

    let (snapshot, parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    assert!(parts.parts.is_empty(), "no HEAD, no part");
    assert_eq!(parts.count_index_refs(), []);
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &[],
            other_hashes: vec![part_hash("unfolded", 0)],
            claim: CountIndexClaim::NotCollected,
        }]
    );
}

/// ADR-5255 decision 1: a metrics or spans resolve over the same shape of
/// store, whose folded part header carries a reference, collects nothing and
/// charges nothing for it: no reference, every group `NotCollected`, and the
/// same charge as the handles and origins alone.
#[tokio::test]
async fn non_logs_resolve_collects_and_charges_nothing() {
    for signal in [Signal::Metrics, Signal::Spans] {
        let store = Arc::new(MemoryStore::new());
        let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
        let seg = publish_seg(&store, signal, 1, HOUR, created).await;
        let record = publish_parts_compaction(
            &store,
            signal,
            HOUR,
            &[&seg],
            created,
            &[(created - 1_000, created)],
            "other",
            Some(tagged_count_index(0x3e)),
        )
        .await;
        let now = fold_with_tail(&store, signal).await;
        let head = read_signal_head(store.as_ref(), signal).await;
        let (_, header) = part_covering(store.as_ref(), &head, HOUR).await;
        assert_eq!(
            header.count_indexes,
            vec![folded_count_index(&record)],
            "{signal:?}: the part header carries the reference"
        );

        let (snapshot, parts, _) =
            resolve_parts_with(&store, signal, hours_from(now), now, &[], None).await;
        let bare = SnapshotParts::new(parts.parts.clone(), parts.origin.clone());
        assert!(!parts.parts.is_empty(), "{signal:?}: served from a part");
        assert_eq!(parts.charged_bytes(), bare.heap_bytes(), "{signal:?}");
        assert_eq!(parts.heap_bytes(), bare.heap_bytes(), "{signal:?}");
        assert_eq!(parts.count_index_refs(), [], "{signal:?}");
        assert_eq!(
            parts.count_index_groups(&snapshot),
            vec![CountIndexGroup {
                shard: 0,
                ingest_hour: HOUR,
                folded_hashes: &[],
                other_hashes: vec![part_hash("other", 0)],
                claim: CountIndexClaim::NotCollected,
            }],
            "{signal:?}"
        );
    }
}

/// A reference for an hour the part's HEAD ref retires is dropped with the
/// hour's entries: the resolve carries none and serves no group there.
#[tokio::test]
async fn retired_hour_refs_are_dropped() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    publish_logs_compaction(
        &store,
        &[&seg],
        created,
        "retired",
        Some(tagged_count_index(0x6b)),
    )
    .await;
    let now = fold_with_tail(&store, Signal::Logs).await;

    let mut head = read_signal_head(store.as_ref(), Signal::Logs).await;
    let part = head
        .parts
        .iter_mut()
        .find(|p| p.min_hour <= HOUR && HOUR <= p.watermark_hour)
        .expect("a part covers the hour");
    part.retired_hours = vec![HOUR];
    head.format_version = head_format_version_for(&head);
    store
        .put(
            &head_object_key(&tenant(), Signal::Logs),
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
    let seg_a = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let seg_c = publish_seg(&store, Signal::Logs, 2, HOUR, created).await;
    let a = publish_logs_compaction(
        &store,
        &[&seg_a],
        created,
        "a",
        Some(tagged_count_index(0xa1)),
    )
    .await;
    let c = publish_logs_compaction(
        &store,
        &[&seg_c],
        created,
        "c",
        Some(tagged_count_index(0xc1)),
    )
    .await;
    let now = fold_with_tail(&store, Signal::Logs).await;

    let (snapshot, parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    let refs = header_order(vec![folded_count_index(&a), folded_count_index(&c)]);
    assert_eq!(parts.count_index_refs(), refs.as_slice());
    let hashes = sorted(vec![part_hash("a", 0), part_hash("c", 0)]);
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &hashes,
            other_hashes: Vec::new(),
            claim: CountIndexClaim::Overlapping(&refs),
        }]
    );
}

/// A statement window that prunes one of a group's two objects still gets
/// both hashes in the group: validity compares the unpruned set.
#[tokio::test]
async fn group_hashes_are_unpruned() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let early = created - NS_PER_HOUR / 2;
    let record = publish_parts_compaction(
        &store,
        Signal::Logs,
        HOUR,
        &[&seg],
        created,
        &[(created - 1_000, created), (early - 1_000, early)],
        "split",
        Some(tagged_count_index(0x7c)),
    )
    .await;
    let now = fold_with_tail(&store, Signal::Logs).await;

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
    let hashes = sorted(vec![part_hash("split", 0), part_hash("split", 1)]);
    let expected = folded_count_index(&record);
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &hashes,
            other_hashes: Vec::new(),
            claim: CountIndexClaim::Single(&expected),
        }]
    );
}

/// A name filter does not narrow the carriage: a resolve with a filter that
/// names nothing returns the same references and groups as one without.
/// Logs parts carry no name postings (the fold builds them from RSEG
/// objects only), so the filter prunes no logs entry today; the carriage is
/// taken before name pruning either way.
#[tokio::test]
async fn name_filter_does_not_narrow_the_carriage() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let record = publish_logs_compaction(
        &store,
        &[&seg],
        created,
        "named",
        Some(tagged_count_index(0x4f)),
    )
    .await;
    let now = fold_with_tail(&store, Signal::Logs).await;

    let (plain_snapshot, plain_parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    let (snapshot, parts, _) = resolve_parts_with(
        &store,
        Signal::Logs,
        hours_from(now),
        now,
        &[],
        Some("no_such_name"),
    )
    .await;
    let expected = folded_count_index(&record);
    assert_eq!(parts.count_index_refs(), std::slice::from_ref(&expected));
    assert_eq!(
        parts.count_index_groups(&snapshot),
        plain_parts.count_index_groups(&plain_snapshot)
    );
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &[part_hash("named", 0)],
            other_hashes: Vec::new(),
            claim: CountIndexClaim::Single(&expected),
        }]
    );
}

/// A late L0 segment of a compacted hour, and the L0-only hour after it, are
/// in no group.
#[tokio::test]
async fn late_l0_is_in_no_group() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let record = publish_logs_compaction(
        &store,
        &[&seg],
        created,
        "late",
        Some(tagged_count_index(0x8d)),
    )
    .await;
    let late = publish_seg(&store, Signal::Logs, 2, HOUR, created + 1_000).await;
    let now = fold_with_tail(&store, Signal::Logs).await;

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
    let expected = folded_count_index(&record);
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &[part_hash("late", 0)],
            other_hashes: Vec::new(),
            claim: CountIndexClaim::Single(&expected),
        }]
    );
}

/// An hour served from a listing is `NotCollected`, never `Missing`, even
/// when its compaction record carries a reference: the resolve did not read
/// references for it. Holds for a window wholly above the watermark and for
/// the listed suffix of a window the parts also serve.
#[tokio::test]
async fn listed_hours_are_not_collected() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let folded = publish_logs_compaction(
        &store,
        &[&seg],
        created,
        "folded",
        Some(tagged_count_index(0x21)),
    )
    .await;
    fold_with_tail(&store, Signal::Logs).await;
    // Past the watermark (HOUR + 1) by more than the two-hour ingest lag the
    // resolve pads a window's start with.
    let listed_hour = HOUR + 4;
    let listed_created = i64::from(listed_hour) * NS_PER_HOUR + 1_000_000;
    let listed_seg = publish_seg(&store, Signal::Logs, 3, listed_hour, listed_created).await;
    publish_parts_compaction(
        &store,
        Signal::Logs,
        listed_hour,
        &[&listed_seg],
        listed_created,
        &[(listed_created - 1_000, listed_created)],
        "listed",
        Some(tagged_count_index(0x22)),
    )
    .await;
    let later = listed_created + NS_PER_HOUR;

    let above = TimeRange {
        start_ns: i64::from(listed_hour) * NS_PER_HOUR,
        end_ns: later,
    };
    let (snapshot, parts, _) = resolve_with_parts(&store, above, later).await;
    assert_eq!(parts.count_index_refs(), []);
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: listed_hour,
            folded_hashes: &[],
            other_hashes: vec![part_hash("listed", 0)],
            claim: CountIndexClaim::NotCollected,
        }]
    );

    let (snapshot, parts, _) = resolve_with_parts(
        &store,
        TimeRange {
            start_ns: i64::from(HOUR) * NS_PER_HOUR,
            end_ns: later,
        },
        later,
    )
    .await;
    let expected = folded_count_index(&folded);
    assert_eq!(parts.count_index_refs(), std::slice::from_ref(&expected));
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![
            CountIndexGroup {
                shard: 0,
                ingest_hour: HOUR,
                folded_hashes: &[part_hash("folded", 0)],
                other_hashes: Vec::new(),
                claim: CountIndexClaim::Single(&expected),
            },
            CountIndexGroup {
                shard: 0,
                ingest_hour: listed_hour,
                folded_hashes: &[],
                other_hashes: vec![part_hash("listed", 0)],
                claim: CountIndexClaim::NotCollected,
            },
        ]
    );
}

/// A token whose commit record was swept, compacted after the fold into a
/// record the parts do not hold, is served through that record's parts. They
/// join the folded group of their hour as other hashes beside the folded
/// one, under the folded part's claim, so the reader finds the index stale.
#[tokio::test]
async fn token_resolved_l1_joins_the_folded_group() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let folded = publish_logs_compaction(
        &store,
        &[&seg],
        created,
        "folded",
        Some(tagged_count_index(0x31)),
    )
    .await;
    let now = fold_with_tail(&store, Signal::Logs).await;

    let swept = segment_record(&store, Signal::Logs, 2, HOUR, created + 1_000, false).await;
    publish_logs_compaction(&store, &[&swept], created + 2_000, "after", None).await;
    let token = record::token_for(&swept).expect("token");

    let (snapshot, parts, _) =
        resolve_parts_with(&store, Signal::Logs, hours_from(now), now, &[token], None).await;
    assert_eq!(
        sorted(l1_hashes(&snapshot)),
        sorted(vec![part_hash("folded", 0), part_hash("after", 0)])
    );
    let expected = folded_count_index(&folded);
    let groups = parts.count_index_groups(&snapshot);
    assert_eq!(
        groups,
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &[part_hash("folded", 0)],
            other_hashes: vec![part_hash("after", 0)],
            claim: CountIndexClaim::Single(&expected),
        }]
    );
    assert!(!groups[0].served_set_equals_objects(&[part_hash("folded", 0)]));
}

/// A live rewrite's output parts are level-1 entries of the folded part: its
/// group holds the rewrite's output hash and the rewrite's reference claims
/// it.
#[tokio::test]
async fn rewrite_outputs_are_grouped_and_claimed() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let rewrite = publish_logs_rewrite(
        &store,
        &[&seg],
        created,
        "rewritten",
        Some(tagged_count_index(0x51)),
    )
    .await;
    let now = fold_with_tail(&store, Signal::Logs).await;

    let (snapshot, parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    let expected = folded_rewrite_count_index(&rewrite);
    assert_eq!(parts.count_index_refs(), std::slice::from_ref(&expected));
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &[part_hash("rewritten", 0)],
            other_hashes: Vec::new(),
            claim: CountIndexClaim::Single(&expected),
        }]
    );
}

/// Two compaction records of one hour whose inputs overlap: the one with the
/// larger input set wins, and the loser's parts and reference both leave
/// the group, so the winner's reference is the single claim.
#[tokio::test]
async fn overlap_loser_leaves_parts_and_ref() {
    let store = Arc::new(MemoryStore::new());
    let created = now_at_seal(HOUR + 1) - 2 * NS_PER_HOUR;
    let seg_a = publish_seg(&store, Signal::Logs, 1, HOUR, created).await;
    let seg_b = publish_seg(&store, Signal::Logs, 2, HOUR, created).await;
    let winner = publish_logs_compaction(
        &store,
        &[&seg_a, &seg_b],
        created,
        "winner",
        Some(tagged_count_index(0x61)),
    )
    .await;
    publish_logs_compaction(
        &store,
        &[&seg_b],
        created,
        "loser",
        Some(tagged_count_index(0x62)),
    )
    .await;
    let now = fold_with_tail(&store, Signal::Logs).await;

    let (snapshot, parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    assert_eq!(l1_hashes(&snapshot), vec![part_hash("winner", 0)]);
    let expected = folded_count_index(&winner);
    assert_eq!(parts.count_index_refs(), std::slice::from_ref(&expected));
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![CountIndexGroup {
            shard: 0,
            ingest_hour: HOUR,
            folded_hashes: &[part_hash("winner", 0)],
            other_hashes: Vec::new(),
            claim: CountIndexClaim::Single(&expected),
        }]
    );
}

/// A window over three folded parts (one hour each) collects every part's
/// references and groups, each group claimed by its own hour's reference,
/// and the charge is the carriage's exact size.
#[tokio::test]
async fn window_spanning_several_parts() {
    let store = Arc::new(MemoryStore::new());
    let cfg = CatalogConfig {
        shard_count: 1,
        snapshot_part_max_entries: 1,
        ..Default::default()
    };
    let last = HOUR + 2;
    let mut records = Vec::new();
    for (i, hour) in [HOUR, HOUR + 1].into_iter().enumerate() {
        let created = i64::from(hour) * NS_PER_HOUR + 1_000_000;
        let seq = u64::try_from(i).expect("small") + 10;
        let seg = publish_seg(&store, Signal::Logs, seq, hour, created).await;
        let tag = format!("h{hour}");
        let tagged = u8::try_from(0x70 + i).expect("small");
        records.push(
            publish_parts_compaction(
                &store,
                Signal::Logs,
                hour,
                &[&seg],
                created,
                &[(created - 1_000, created)],
                &tag,
                Some(tagged_count_index(tagged)),
            )
            .await,
        );
    }
    let now = fold_through(&store, cfg, Signal::Logs, last).await;

    let (snapshot, parts, _) = resolve_with_parts(&store, hours_from(now), now).await;
    assert_eq!(parts.parts.len(), 3, "one part per hour");
    let expected: Vec<CountIndexCatalogRef> = records.iter().map(folded_count_index).collect();
    assert_eq!(parts.count_index_refs(), expected.as_slice());
    let h0 = [part_hash(&format!("h{HOUR}"), 0)];
    let h1 = [part_hash(&format!("h{}", HOUR + 1), 0)];
    assert_eq!(
        parts.count_index_groups(&snapshot),
        vec![
            CountIndexGroup {
                shard: 0,
                ingest_hour: HOUR,
                folded_hashes: &h0,
                other_hashes: Vec::new(),
                claim: CountIndexClaim::Single(&expected[0]),
            },
            CountIndexGroup {
                shard: 0,
                ingest_hour: HOUR + 1,
                folded_hashes: &h1,
                other_hashes: Vec::new(),
                claim: CountIndexClaim::Single(&expected[1]),
            },
        ]
    );
    assert_eq!(parts.charged_bytes(), parts.heap_bytes());
}
