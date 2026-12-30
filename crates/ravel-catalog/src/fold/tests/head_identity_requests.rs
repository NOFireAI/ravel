//! Reporting the HEAD a resolve read costs no store request, and without the
//! parts no memory reservation. The request figures were the same before the
//! resolve reported a HEAD.

use ravel_memory::MemoryBudget;
use ravel_types::TimeRange;
use ravel_types::accounting::AccountedOp;

use super::*;
use crate::head_identity::HeadIdentity;

/// What one resolve issued, by the object the request was for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Requests {
    head_pointer_gets: usize,
    part_gets: usize,
    other_gets: usize,
    lists: u64,
    heads: u64,
}

const COLD: Requests = Requests {
    head_pointer_gets: 1,
    part_gets: 1,
    other_gets: 1,
    lists: 2,
    heads: 0,
};
const WARM: Requests = Requests {
    head_pointer_gets: 0,
    part_gets: 0,
    other_gets: 0,
    lists: 2,
    heads: 0,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Entry {
    Admission,
    Head,
    Parts,
}

/// Resolve hours 10 and 11 through `entry` and count its requests at the
/// store, checking the caller's accounting against them. The HEAD is what the
/// entry reported, `None` from the one that reports none.
async fn resolve_counted(
    entry: Entry,
    catalog: &Catalog,
    store: &InstrumentedStore<OpLogStore>,
) -> (Requests, Option<HeadIdentity>) {
    let now = now_at_seal(11);
    let range = TimeRange {
        start_ns: 10 * NS_PER_HOUR,
        end_ns: now,
    };
    store.inner().clear();
    let before = store.metrics().snapshot();
    let accounting = QueryAccounting::new();
    let (tenant, metrics) = (tenant(), Signal::Metrics);
    let (snapshot, head) = match entry {
        Entry::Admission => {
            let (snapshot, _, _) = catalog
                .resolve_pruned_with_admission_timed(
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
            (snapshot, None)
        }
        Entry::Head => {
            let (snapshot, _, _, head, _) = catalog
                .resolve_pruned_with_head_timed(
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
            (snapshot, head)
        }
        Entry::Parts => {
            let (snapshot, _, parts) = catalog
                .resolve_pruned_with_parts(&tenant, metrics, range, &[], now, None, &accounting)
                .await
                .expect("resolve");
            assert_eq!(parts.parts.len(), 1);
            (snapshot, parts.head().copied())
        }
    };
    assert_eq!(snapshot.segments.len(), 2);
    let after = store.metrics().snapshot();

    let head_key = head_object_key(&tenant, metrics);
    let gets: Vec<String> = store
        .inner()
        .gets
        .lock()
        .expect("lock")
        .iter()
        .map(|(key, _)| key.clone())
        .collect();
    let head_pointer_gets = gets.iter().filter(|key| **key == head_key).count();
    let part_gets = gets.iter().filter(|key| key.ends_with(".csnap")).count();
    let requests = Requests {
        head_pointer_gets,
        part_gets,
        other_gets: gets.len() - head_pointer_gets - part_gets,
        lists: after.list_calls() - before.list_calls(),
        heads: after.head.calls - before.head.calls,
    };
    let accounted = accounting.snapshot();
    assert_eq!(accounted.s3_requests(AccountedOp::Get), gets.len() as u64);
    assert_eq!(accounted.s3_requests(AccountedOp::List), requests.lists);
    assert_eq!(accounted.s3_requests(AccountedOp::Head), requests.heads);
    (requests, head)
}

/// Hour 10 sealed by a fold and hour 11 listed.
async fn one_sealed_hour_and_one_listed() -> Arc<InstrumentedStore<OpLogStore>> {
    let store = Arc::new(InstrumentedStore::new(OpLogStore {
        inner: MemoryStore::new(),
        puts: std::sync::Mutex::new(Vec::new()),
        gets: std::sync::Mutex::new(Vec::new()),
    }));
    let memory = &store.inner().inner;
    let sealed = now_at_seal(10);
    publish_segment(memory, 0, Uuid::new_v4(), 1, 10, sealed - NS_PER_HOUR).await;
    Catalog::new(store.clone(), config(1))
        .expect("catalog")
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            sealed,
            &[],
            None,
        )
        .await
        .expect("fold");
    publish_segment(memory, 0, Uuid::new_v4(), 1, 11, sealed).await;
    store
}

/// One sealed hour and one listed hour, resolved cold and then with HEAD, the
/// part and the commit record cached, through every kind of entry point.
#[tokio::test]
async fn reporting_the_head_adds_no_store_request() {
    let store = one_sealed_hour_and_one_listed().await;
    for entry in [Entry::Admission, Entry::Head, Entry::Parts] {
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        let (cold, _) = resolve_counted(entry, &catalog, &store).await;
        let (warm, _) = resolve_counted(entry, &catalog, &store).await;
        assert_eq!((cold, warm), (COLD, WARM), "{entry:?}");
    }
}

/// A resolve that returns no parts reports the identity the parts carry and
/// reserves nothing for it: under a budget of exactly what the resolve
/// without an identity reserves, the decoded part, it is refused nothing. The
/// parts' own charge is refused there, so the budget does tell the two apart.
///
/// FLIP: `resolve_pruned_with_head_timed` returning `None` for the HEAD fails
/// the identity; going through `resolve_with_charged_parts` fails the refusal
/// count.
#[tokio::test]
async fn a_resolve_without_parts_reports_the_same_head_and_reserves_nothing_for_it() {
    let store = one_sealed_hour_and_one_listed().await;
    let budgeted = |bytes| {
        let budget = Arc::new(MemoryBudget::new(bytes));
        let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
        (catalog.with_memory_budget(budget.clone()), budget)
    };
    let (catalog, budget) = budgeted(u64::MAX);
    resolve_counted(Entry::Admission, &catalog, &store).await;
    let decoded = budget.reserved();
    assert!(decoded > 0, "the resolve decoded a part");
    let (catalog, _budget) = budgeted(u64::MAX);
    let (_, from_parts) = resolve_counted(Entry::Parts, &catalog, &store).await;
    assert!(from_parts.is_some(), "a HEAD was read");

    for (entry, head) in [(Entry::Admission, None), (Entry::Head, from_parts)] {
        let (catalog, budget) = budgeted(decoded);
        for requests in [COLD, WARM] {
            assert_eq!(
                resolve_counted(entry, &catalog, &store).await,
                (requests, head),
                "{entry:?}"
            );
            assert_eq!(budget.accounted_refusals(), 0, "{entry:?}");
            assert_eq!(budget.reserved(), decoded, "{entry:?}");
        }
        assert_eq!(catalog.decoded_cache_memory_evictions(), 0, "{entry:?}");
    }
    let (catalog, budget) = budgeted(decoded);
    let now = now_at_seal(11);
    let range = TimeRange {
        start_ns: 10 * NS_PER_HOUR,
        end_ns: now,
    };
    let (tenant, accounting) = (tenant(), QueryAccounting::new());
    let refused = catalog
        .resolve_pruned_with_parts(&tenant, Signal::Metrics, range, &[], now, None, &accounting)
        .await;
    assert!(matches!(refused, Err(CatalogError::MemoryExhausted(_))));
    assert!(budget.accounted_refusals() > 0);
}

/// With nothing folded there is no part to decode, so the resolve is refused
/// nothing by a budget of zero bytes, and it reports no HEAD.
#[tokio::test]
async fn an_unfolded_resolve_without_parts_reserves_nothing() {
    let store = Arc::new(MemoryStore::new());
    let now = now_at_seal(10);
    publish_segment(&store, 0, Uuid::new_v4(), 1, 10, now - NS_PER_HOUR).await;
    let budget = Arc::new(MemoryBudget::new(0));
    let catalog = Catalog::new(store, config(1))
        .expect("catalog")
        .with_memory_budget(budget.clone());
    let range = TimeRange {
        start_ns: 10 * NS_PER_HOUR,
        end_ns: now,
    };
    let (snapshot, _, _, head, _) = catalog
        .resolve_pruned_with_head_timed(
            &tenant(),
            Signal::Metrics,
            range,
            &[],
            now,
            None,
            &QueryAccounting::new(),
        )
        .await
        .expect("resolve");
    assert_eq!((snapshot.segments.len(), head), (1, None));
    assert_eq!((budget.accounted_refusals(), budget.reserved()), (0, 0));
}

/// A HEAD whose every field is fixed, so its digest is one value.
fn fixed_head() -> SnapshotHead {
    SnapshotHead {
        format_version: HEAD_FORMAT_VERSION_1,
        tenant_hash: vec![0x11; 16],
        signal: signal::to_proto(Signal::Metrics) as u32,
        shard_count: 4,
        watermark_hour: 500_000,
        parts: vec![SnapshotPartRef {
            key: "t/11/catalog/metrics/snap/fixed.csnap".to_string(),
            blake3: vec![0x22; 32],
            size: 123,
            entry_count: 7,
            min_hour: 499_990,
            watermark_hour: 500_000,
            ..SnapshotPartRef::default()
        }],
        postings: None,
        folder_id: vec![0x33; 16],
        created_unix_ns: 1_800_000_000_000_000_000,
        shard_generation_count: 1,
        rollups: None,
    }
}

/// The fold's HEAD digest of a fixed HEAD, taken from the fold before the
/// digest was shared with the resolve.
#[test]
fn the_canonical_digest_of_a_fixed_head_is_pinned() {
    assert_eq!(
        canonical_head_digest(&fixed_head())
            .expect("digest")
            .to_string(),
        "b034234e11661a216e93f197c269385fbd59a83e1ea65ab1a1afc0d538688f59"
    );
}
