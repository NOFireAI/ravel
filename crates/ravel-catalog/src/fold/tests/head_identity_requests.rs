//! Reporting the HEAD a resolve read costs no store request. The figures were
//! the same before the resolve reported a HEAD.

use ravel_types::TimeRange;
use ravel_types::accounting::AccountedOp;

use super::*;

/// What one resolve issued, by the object the request was for.
#[derive(Debug, PartialEq, Eq)]
struct Requests {
    head_pointer_gets: usize,
    part_gets: usize,
    other_gets: usize,
    lists: u64,
    heads: u64,
}

/// Resolve hours 10 and 11 with parts and count its requests at the store,
/// checking the caller's accounting against them.
async fn resolve_counted(catalog: &Catalog, store: &InstrumentedStore<OpLogStore>) -> Requests {
    let now = now_at_seal(11);
    let range = TimeRange {
        start_ns: 10 * NS_PER_HOUR,
        end_ns: now,
    };
    store.inner().clear();
    let before = store.metrics().snapshot();
    let accounting = QueryAccounting::new();
    let (snapshot, _, parts) = catalog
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
    assert_eq!(snapshot.segments.len(), 2);
    assert_eq!(parts.parts.len(), 1);
    let after = store.metrics().snapshot();

    let head_key = head_object_key(&tenant(), Signal::Metrics);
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
    requests
}

/// One sealed hour and one listed hour, resolved cold and then with HEAD, the
/// part and the commit record cached.
#[tokio::test]
async fn reporting_the_head_adds_no_store_request() {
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

    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let cold = resolve_counted(&catalog, &store).await;
    let warm = resolve_counted(&catalog, &store).await;
    assert_eq!(
        (cold, warm),
        (
            Requests {
                head_pointer_gets: 1,
                part_gets: 1,
                other_gets: 1,
                lists: 2,
                heads: 0,
            },
            Requests {
                head_pointer_gets: 0,
                part_gets: 0,
                other_gets: 0,
                lists: 2,
                heads: 0,
            }
        )
    );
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
