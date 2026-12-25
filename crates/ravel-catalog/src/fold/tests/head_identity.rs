//! ADR-5060 decision 8: a resolve reports the identity of the catalog HEAD it
//! read, from the bytes it already fetched.

use std::sync::atomic::{AtomicU64, Ordering};

use ravel_cpu_gate::MonotonicClock;
use ravel_types::TimeRange;
use ravel_types::accounting::AccountedOp;

use super::*;
use crate::head_identity::{HeadIdentity, canonical_head_digest};
use crate::snapshot::SnapshotParts;

const HOUR: u32 = 10;

/// A monotonic clock that reads what the test last stored.
#[derive(Default)]
struct ManualClock(AtomicU64);

impl MonotonicClock for ManualClock {
    fn now_nanos(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn head_key() -> String {
    head_object_key(&tenant(), Signal::Metrics)
}

/// The `v<version>:<32 hex>` of the shared digest over `head`.
fn displayed(head: &SnapshotHead) -> String {
    let digest = canonical_head_digest(head).expect("digest").to_hex();
    format!("v{}:{}", head.format_version, &digest.as_str()[..32])
}

/// Publish one metrics segment in `hour` and fold through it.
async fn fold_hour<S: ObjectStoreBackend + 'static>(
    store: &Arc<S>,
    memory: &MemoryStore,
    hour: u32,
) -> FoldReport {
    let now = now_at_seal(hour);
    publish_segment(memory, 0, Uuid::new_v4(), 1, hour, now - NS_PER_HOUR).await;
    Catalog::new(store.clone(), config(1))
        .expect("catalog")
        .fold(&tenant(), Signal::Metrics, Uuid::new_v4(), now, &[], None)
        .await
        .expect("fold")
}

/// Resolve `signal` from the start of `from_hour` to the seal of `HOUR + 1`.
async fn resolve_from(
    catalog: &Catalog,
    signal: Signal,
    from_hour: u32,
) -> (crate::Snapshot, SnapshotParts, QueryAccounting) {
    let accounting = QueryAccounting::new();
    let now = now_at_seal(from_hour.max(HOUR + 1));
    let range = TimeRange {
        start_ns: i64::from(from_hour) * NS_PER_HOUR,
        end_ns: now,
    };
    let (snapshot, _origins, parts) = catalog
        .resolve_pruned_with_parts(&tenant(), signal, range, &[], now, None, &accounting)
        .await
        .expect("resolve");
    (snapshot, parts, accounting)
}

async fn reported(catalog: &Catalog) -> HeadIdentity {
    let (_, parts, _) = resolve_from(catalog, Signal::Metrics, HOUR).await;
    *parts.head().expect("a HEAD was read")
}

/// The identity is `v<version>:<digest>` of the HEAD in the store, on every
/// entry point that returns the parts, and its digest is the one the fold
/// that published the HEAD reported.
#[tokio::test]
async fn a_resolve_reports_the_head_it_read() {
    let store = Arc::new(MemoryStore::new());
    let report = fold_hour(&store, &store, HOUR).await;
    let head = read_head(store.as_ref()).await;
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

    let identity = reported(&catalog).await;
    assert_eq!(identity.to_string(), displayed(&head));
    assert_eq!(identity.to_string().len(), "v1:".len() + 32);
    assert_eq!(identity.format_version(), 1);
    assert_eq!(identity.watermark_hour(), HOUR);
    assert_eq!(identity.digest_hex(), report.head_digest);

    let now = now_at_seal(HOUR + 1);
    let range = TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: now,
    };
    let (tenant, metrics) = (tenant(), Signal::Metrics);
    let accounting = QueryAccounting::new();
    let (_, _, timed, _) = catalog
        .resolve_pruned_with_parts_timed(&tenant, metrics, range, &[], now, None, &accounting)
        .await
        .expect("resolve");
    assert_eq!(timed.head(), Some(&identity));
    let (_, _, _, generations) = catalog
        .resolve_pruned_with_parts_and_generations(
            &tenant,
            metrics,
            range,
            &[],
            now,
            None,
            &accounting,
        )
        .await
        .expect("resolve");
    assert_eq!(generations.head(), Some(&identity));
    let (_, _, _, generations_timed, _) = catalog
        .resolve_pruned_with_parts_and_generations_timed(
            &tenant,
            metrics,
            range,
            &[],
            now,
            None,
            &accounting,
        )
        .await
        .expect("resolve");
    assert_eq!(generations_timed.head(), Some(&identity));
}

#[tokio::test]
async fn a_fold_between_two_resolves_changes_the_reported_head() {
    let store = Arc::new(MemoryStore::new());
    fold_hour(&store, &store, HOUR).await;
    let first_head = read_head(store.as_ref()).await;
    let first = reported(&Catalog::new(store.clone(), config(1)).expect("catalog")).await;

    fold_hour(&store, &store, HOUR + 1).await;
    let second_head = read_head(store.as_ref()).await;
    let second = reported(&Catalog::new(store.clone(), config(1)).expect("catalog")).await;

    assert_eq!(first.to_string(), displayed(&first_head));
    assert_eq!(second.to_string(), displayed(&second_head));
    assert_ne!(first.to_string(), second.to_string());
    assert_eq!(
        (first.watermark_hour(), second.watermark_hour()),
        (HOUR, HOUR + 1)
    );
}

/// No HEAD before the first fold, none for another signal after it, and none
/// from a HEAD that does not decode.
#[tokio::test]
async fn an_unfolded_signal_reports_no_head() {
    let store = Arc::new(MemoryStore::new());
    let now = now_at_seal(HOUR);
    publish_segment(&store, 0, Uuid::new_v4(), 1, HOUR, now - NS_PER_HOUR).await;
    let fresh = || Catalog::new(store.clone(), config(1)).expect("catalog");

    let (snapshot, parts, _) = resolve_from(&fresh(), Signal::Metrics, HOUR).await;
    assert_eq!(snapshot.segments.len(), 1);
    assert_eq!(parts.head(), None);

    fold_hour(&store, &store, HOUR).await;
    let (_, parts, _) = resolve_from(&fresh(), Signal::Audit, HOUR).await;
    assert_eq!(parts.head(), None);

    store
        .put(
            &head_key(),
            Bytes::from_static(b"\xff\xff"),
            PutOptions::default(),
        )
        .await
        .expect("corrupt HEAD");
    let (snapshot, parts, _) = resolve_from(&fresh(), Signal::Metrics, HOUR).await;
    assert_eq!(snapshot.segments.len(), 2);
    assert_eq!(parts.head(), None);
}

/// A resolve the HEAD cache serves reports the cached HEAD while the store
/// holds a newer one, up to and including the TTL, then the newer one.
#[tokio::test]
async fn a_cached_head_reports_the_cached_heads_identity_not_the_stores() {
    let store = Arc::new(MemoryStore::new());
    fold_hour(&store, &store, HOUR).await;
    let old_head = read_head(store.as_ref()).await;
    let clock = Arc::new(ManualClock::default());
    let catalog = Catalog::new(store.clone(), config(1))
        .expect("catalog")
        .with_monotonic_clock(clock.clone());
    // Warmed by a resolve that returns no parts, so the identity is first
    // asked of an entry the cache already holds.
    let now = now_at_seal(HOUR + 1);
    let range = TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: now,
    };
    catalog
        .resolve(&tenant(), Signal::Metrics, range, &[], now)
        .await
        .expect("warm");

    fold_hour(&store, &store, HOUR + 1).await;
    let new_head = read_head(store.as_ref()).await;
    assert_ne!(displayed(&old_head), displayed(&new_head));

    let ttl = u64::try_from(crate::DEFAULT_HEAD_CACHE_TTL_NS).expect("ttl");
    for age in [0, ttl] {
        clock.0.store(age, Ordering::SeqCst);
        let cached = reported(&catalog).await;
        assert_eq!(cached.to_string(), displayed(&old_head), "age {age}");
        assert_eq!(cached.watermark_hour(), HOUR);
    }
    clock.0.store(ttl + 1, Ordering::SeqCst);
    let refreshed = reported(&catalog).await;
    assert_eq!(refreshed.to_string(), displayed(&new_head));
    assert_eq!(refreshed.watermark_hour(), HOUR + 1);
}

/// `head` as another encoder may write it: the last fields first. Decoding
/// concatenated messages merges them, so both halves give one HEAD.
fn encoded_in_another_field_order(head: &SnapshotHead) -> Vec<u8> {
    let tail = SnapshotHead {
        folder_id: head.folder_id.clone(),
        created_unix_ns: head.created_unix_ns,
        shard_generation_count: head.shard_generation_count,
        ..SnapshotHead::default()
    };
    let front = SnapshotHead {
        folder_id: Vec::new(),
        created_unix_ns: 0,
        shard_generation_count: 0,
        ..head.clone()
    };
    let mut bytes = tail.encode_to_vec();
    bytes.extend(front.encode_to_vec());
    bytes
}

/// Two encodings of one HEAD, and the same HEAD written by another folder at
/// another time, give one identity. The HEAD of the first two legs has a zero
/// `folder_id` and creation time, so its stored bytes hash to the canonical
/// digest and only the field order tells the second leg from the first.
#[tokio::test]
async fn two_encodings_of_one_head_give_one_identity() {
    let store = Arc::new(MemoryStore::new());
    fold_hour(&store, &store, HOUR).await;
    let folded = read_head(store.as_ref()).await;
    let head = SnapshotHead {
        folder_id: vec![0; 16],
        created_unix_ns: 0,
        ..folded.clone()
    };
    let expected = displayed(&head);
    let stored = snapshot_format::encode_head(&head).expect("encode");
    assert_eq!(
        blake3::hash(&stored),
        canonical_head_digest(&head).expect("digest")
    );

    let reordered = encoded_in_another_field_order(&head);
    assert_ne!(reordered, stored);
    assert_eq!(
        snapshot_format::decode_head(&reordered).expect("decode"),
        head
    );
    assert_ne!(folded.folder_id, head.folder_id);
    assert_ne!(folded.created_unix_ns, head.created_unix_ns);
    let by_another_folder = snapshot_format::encode_head(&folded).expect("encode");

    for (leg, bytes) in [
        ("stored", stored),
        ("reordered", reordered),
        ("by another folder", by_another_folder),
    ] {
        store
            .put(&head_key(), Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put HEAD");
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        assert_eq!(reported(&catalog).await.to_string(), expected, "{leg}");
    }
}

/// A HEAD is reported when it was read, whether or not a segment came from
/// it: its part is gone, or its watermark is below the window.
#[tokio::test]
async fn a_head_that_served_no_segment_is_still_reported() {
    let store = Arc::new(MemoryStore::new());
    fold_hour(&store, &store, HOUR).await;
    let head = read_head(store.as_ref()).await;

    let above = Catalog::new(store.clone(), config(1)).expect("catalog");
    let (snapshot, parts, _) = resolve_from(&above, Signal::Metrics, HOUR + 20).await;
    assert!(snapshot.segments.is_empty());
    assert!(parts.parts.is_empty());
    assert_eq!(
        parts.head().map(ToString::to_string),
        Some(displayed(&head))
    );

    store.delete(&head.parts[0].key).await.expect("delete part");
    let listed = Catalog::new(store.clone(), config(1)).expect("catalog");
    let (snapshot, parts, _) = resolve_from(&listed, Signal::Metrics, HOUR).await;
    assert_eq!(snapshot.segments.len(), 1, "served by listing");
    assert!(parts.parts.is_empty());
    assert_eq!(
        parts.head().map(ToString::to_string),
        Some(displayed(&head))
    );
}

/// A cached HEAD whose part is gone makes the resolve read HEAD again; the
/// HEAD it then serves from is the one reported. The cache served the first
/// HEAD (its one hit, with the clock at the TTL) and the only HEAD GET is the
/// re-read, issued after the lost part's.
#[tokio::test]
async fn a_head_reread_after_a_lost_part_is_the_one_reported() {
    let store = OpLogStore::empty();
    fold_hour(&store, &store.inner, HOUR).await;
    let old_head = read_head(&store.inner).await;
    let clock = Arc::new(ManualClock::default());
    let catalog = Catalog::new(store.clone(), config(1))
        .expect("catalog")
        .with_monotonic_clock(clock.clone());
    // Caches HEAD but loads no part: the window starts above the watermark.
    let (_, parts, _) = resolve_from(&catalog, Signal::Metrics, HOUR + 20).await;
    assert_eq!(
        parts.head().map(ToString::to_string),
        Some(displayed(&old_head))
    );

    fold_hour(&store, &store.inner, HOUR + 1).await;
    let new_head = read_head(&store.inner).await;
    let (lost, replacement) = (&old_head.parts[0].key, &new_head.parts[0].key);
    assert_ne!(lost, replacement);
    store.inner.delete(lost).await.expect("delete part");

    let ttl = u64::try_from(crate::DEFAULT_HEAD_CACHE_TTL_NS).expect("ttl");
    clock.0.store(ttl, Ordering::SeqCst);
    store.clear();
    let (snapshot, parts, accounting) = resolve_from(&catalog, Signal::Metrics, HOUR).await;
    assert_eq!(snapshot.segments.len(), 2);

    let gets: Vec<String> = store
        .gets
        .lock()
        .expect("lock")
        .iter()
        .map(|(key, _)| key.clone())
        .collect();
    assert_eq!(gets, [lost.clone(), head_key(), replacement.clone()]);
    let accounted = accounting.snapshot();
    assert_eq!(accounted.cache_hits, 1);
    assert_eq!(accounted.s3_requests(AccountedOp::Get), 3);

    let identity = parts.head().expect("a HEAD was read");
    assert_eq!(identity.to_string(), displayed(&new_head));
    assert_eq!(identity.watermark_hour(), HOUR + 1);
}

/// `memory` behind a store whose `nth` GET of the HEAD fails.
fn failing_head_get(memory: &Arc<MemoryStore>, nth: u64) -> Arc<FaultStore<Arc<MemoryStore>>> {
    let rule = Rule::new(Op::Get, ScriptedFault::Permanent("HEAD GET refused".into()))
        .with_key_contains(head_key())
        .with_occurrence(Occurrence::Nth(nth));
    Arc::new(FaultStore::new(
        Arc::clone(memory),
        FaultPlan::empty().with_rule(rule),
    ))
}

/// The resolve lists instead and reports no HEAD, though the store holds one:
/// the next resolve reads and reports it.
#[tokio::test]
async fn a_failed_first_head_get_reports_no_head() {
    let memory = Arc::new(MemoryStore::new());
    fold_hour(&memory, &memory, HOUR).await;
    let head = read_head(memory.as_ref()).await;
    let store = failing_head_get(&memory, 1);
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");

    let (snapshot, parts, _) = resolve_from(&catalog, Signal::Metrics, HOUR).await;
    assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
    assert_eq!(snapshot.segments.len(), 1, "served by listing");
    assert!(parts.parts.is_empty());
    assert_eq!(parts.head(), None);

    assert_eq!(reported(&catalog).await.to_string(), displayed(&head));
    assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
}

/// The re-read after a lost part fails, so the first HEAD, the last one read
/// and accepted, stays the one reported.
#[tokio::test]
async fn a_failed_head_reread_reports_the_first_head() {
    let memory = Arc::new(MemoryStore::new());
    fold_hour(&memory, &memory, HOUR).await;
    let old_head = read_head(memory.as_ref()).await;
    let store = failing_head_get(&memory, 2);
    let catalog = Catalog::new(store.clone(), config(1))
        .expect("catalog")
        .with_monotonic_clock(Arc::new(ManualClock::default()));
    resolve_from(&catalog, Signal::Metrics, HOUR + 20).await;

    fold_hour(&memory, &memory, HOUR + 1).await;
    let new_head = read_head(memory.as_ref()).await;
    assert_ne!(displayed(&old_head), displayed(&new_head));
    memory
        .delete(&old_head.parts[0].key)
        .await
        .expect("delete part");
    assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 0);
    let (snapshot, parts, _) = resolve_from(&catalog, Signal::Metrics, HOUR).await;
    assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
    assert_eq!(snapshot.segments.len(), 2, "served by listing");
    assert!(parts.parts.is_empty());
    assert_eq!(
        parts.head().map(ToString::to_string),
        Some(displayed(&old_head))
    );
}
