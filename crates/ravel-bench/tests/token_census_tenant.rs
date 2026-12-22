//! Which objects the token census reads: the fixture tenant resolved through
//! `token_census_tenant::resolve_served` serves exactly its four live objects,
//! including the L0 on shard 1 that only the reshard generation scans, and
//! none of the two L0 the compaction supersedes, which a listing of the
//! tenant's data objects would count.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use ravel_bench::token_census::selection::{OutputRefusal, OutputSelection};
use ravel_bench::token_census::{self, CensusConfig, OutputKey};
use ravel_bench::token_census_tenant::{
    FIXTURE_NOW_NS, FixtureObject, ShardSource, publish_fixture, resolve_served,
};
use ravel_catalog::SegmentLevel;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PageToken};
use ravel_types::{TenantHash, TenantId};

fn tenant() -> TenantHash {
    TenantId::new("token-census-fixture").hash()
}

/// Every data object under the tenant's logs prefix, as a listing sees them.
async fn listed_data_objects(store: &dyn ObjectStoreBackend) -> Vec<FixtureObject> {
    let prefix = format!("t/{}/l/", tenant().to_hex());
    let mut out = Vec::new();
    let mut page: Option<PageToken> = None;
    loop {
        let got = store.list(&prefix, page.take()).await.expect("list");
        out.extend(
            got.objects
                .into_iter()
                .filter(|o| o.key.ends_with(".rseg"))
                .map(|o| FixtureObject {
                    key: o.key,
                    size: o.size,
                }),
        );
        match got.next {
            Some(next) => page = Some(next),
            None => break,
        }
    }
    out.sort_by(|a, b| a.key.cmp(&b.key));
    out
}

/// (rows, blocks) of a decode-only census over `keys`.
async fn rows_blocks(store: &dyn ObjectStoreBackend, keys: &[String]) -> (u64, u64) {
    let mut bytes = Vec::new();
    for k in keys {
        bytes.push(store.get(k, GetRange::Full).await.expect("get").data);
    }
    let input: Vec<(&str, &[u8])> = keys
        .iter()
        .zip(&bytes)
        .map(|(k, b)| (k.as_str(), &b[..]))
        .collect();
    let c = token_census::census(&input, CensusConfig::default()).expect("census");
    (c.rows, c.blocks)
}

fn sorted(mut v: Vec<FixtureObject>) -> Vec<FixtureObject> {
    v.sort_by(|a, b| a.key.cmp(&b.key));
    v
}

#[tokio::test]
async fn fixture_serves_shard_one_and_the_part_and_no_superseded_l0() {
    // Page size 2 so every listing the resolve and the fold issue paginates.
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::with_page_size(2));
    let layout = publish_fixture(Arc::clone(&store), tenant()).await.unwrap();
    let served = resolve_served(Arc::clone(&store), tenant(), FIXTURE_NOW_NS, None)
        .await
        .unwrap();

    let got = sorted(
        served
            .segments
            .iter()
            .map(|s| FixtureObject {
                key: s.data_object_key.clone(),
                size: s.object_size,
            })
            .collect(),
    );
    assert_eq!(got, sorted(layout.served.clone()));
    assert_eq!(got.len(), 4);

    // The L0 on shard 1, hour 1: only generation 1 (2 shards) scans it.
    let shard1: Vec<_> = served.segments.iter().filter(|s| s.shard == 1).collect();
    assert_eq!(shard1.len(), 1);
    assert_eq!(shard1[0].level, SegmentLevel::L0);
    assert_eq!(shard1[0].ingest_hour_bucket, 1);

    assert_eq!(
        (
            served.shard_count,
            served.shard_generations,
            served.shard_source
        ),
        (2, 2, ShardSource::Record)
    );
    assert_eq!(served.watermark_hour, Some(0));
    assert_eq!(served.pending_erasure, 1);
    assert_eq!((served.objects_l0, served.objects_l1), (3, 1));

    // The census unit: three compaction outputs, by shard then hour, the
    // two hour-0 L0 in one output and each hour-1 object in its own.
    let outputs: Vec<(u32, u32, Vec<SegmentLevel>)> = served
        .outputs()
        .into_iter()
        .map(|(k, segs)| {
            (
                k.shard,
                k.ingest_hour_bucket,
                segs.iter().map(|s| s.level.clone()).collect(),
            )
        })
        .collect();
    assert_eq!(outputs.len(), 3);
    assert_eq!(
        outputs
            .iter()
            .map(|(s, h, l)| (*s, *h, l.len()))
            .collect::<Vec<_>>(),
        vec![(0, 0, 2), (0, 1, 1), (1, 1, 1)]
    );
    assert!(outputs[0].2.iter().all(|l| *l == SegmentLevel::L0));
    assert!(matches!(outputs[1].2[0], SegmentLevel::L1 { .. }));
    assert_eq!(outputs[2].2[0], SegmentLevel::L0);

    // live_bytes, rows and blocks are the served set's, exactly.
    let served_bytes: u64 = layout.served.iter().map(|o| o.size).sum();
    assert_eq!(served.live_bytes(), served_bytes);
    assert_eq!(served.live_bytes(), 2435);
    let keys: Vec<String> = got.iter().map(|o| o.key.clone()).collect();
    assert_eq!(rows_blocks(store.as_ref(), &keys).await, (13, 5));

    // A listing of data objects holds the superseded L0 too, and differs.
    let listed = listed_data_objects(store.as_ref()).await;
    let mut all = layout.served.clone();
    all.extend(layout.superseded.clone());
    assert_eq!(listed, sorted(all));
    let listed_bytes: u64 = listed.iter().map(|o| o.size).sum();
    assert_eq!(listed_bytes, 2435 + 563 + 544);
    let listed_keys: Vec<String> = listed.iter().map(|o| o.key.clone()).collect();
    assert_eq!(rows_blocks(store.as_ref(), &listed_keys).await, (16, 7));
    for s in &layout.superseded {
        assert!(!keys.contains(&s.key), "{} served", s.key);
    }
}

#[tokio::test]
async fn shard_count_flag_is_refused_against_the_record_and_required_without_one() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_fixture(Arc::clone(&store), tenant()).await.unwrap();
    let err = resolve_served(Arc::clone(&store), tenant(), FIXTURE_NOW_NS, Some(1))
        .await
        .err()
        .expect("--shard-count 1 against a 2-shard current generation");
    assert!(err.starts_with("--shard-count 1 disagrees"), "{err}");
    let agreed = resolve_served(Arc::clone(&store), tenant(), FIXTURE_NOW_NS, Some(2))
        .await
        .unwrap();
    assert_eq!(agreed.segments.len(), 4);

    let other = TenantId::new("no-record").hash();
    let err = resolve_served(Arc::clone(&store), other, FIXTURE_NOW_NS, None)
        .await
        .err()
        .expect("no record, no flag");
    assert!(err.starts_with("no provisioning record at "), "{err}");
    let flagged = resolve_served(Arc::clone(&store), other, FIXTURE_NOW_NS, Some(3))
        .await
        .unwrap();
    assert_eq!(
        (
            flagged.shard_count,
            flagged.shard_source,
            flagged.segments.len()
        ),
        (3, ShardSource::Flag, 0)
    );
}

fn key(shard: u32, ingest_hour_bucket: u32) -> OutputKey {
    OutputKey {
        shard,
        ingest_hour_bucket,
    }
}

/// Selecting outputs narrows the objects and every count taken from them, and
/// leaves the tenant's shard, watermark and erasure fields alone; an output
/// the tenant does not serve is refused by name, beside one it does serve too.
#[tokio::test]
async fn a_selection_narrows_the_counts_and_refuses_an_unserved_output() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::with_page_size(2));
    let layout = publish_fixture(Arc::clone(&store), tenant()).await.unwrap();
    let resolve = || resolve_served(Arc::clone(&store), tenant(), FIXTURE_NOW_NS, None);

    let all = resolve().await.unwrap();
    assert_eq!(all.selection, OutputSelection::All);
    let all = all.select(OutputSelection::All).unwrap();
    assert_eq!(all.segments.len(), 4);

    // Hour 1 on shard 0: the one L1 part, the fixture's third served object.
    let only = OutputSelection::new(&[key(0, 1)]).unwrap();
    let one = resolve().await.unwrap().select(only.clone()).unwrap();
    assert_eq!(one.selection, only);
    let keys: Vec<OutputKey> = one.outputs().iter().map(|(k, _)| *k).collect();
    assert_eq!(keys, [key(0, 1)]);
    assert_eq!(one.segments[0].data_object_key, layout.served[2].key);
    assert_eq!(one.live_bytes(), layout.served[2].size);
    assert_eq!((one.objects_l0, one.objects_l1), (0, 1));
    assert_eq!(
        (
            one.shard_count,
            one.shard_generations,
            one.watermark_hour,
            one.pending_erasure
        ),
        (2, 2, Some(0), 1)
    );

    // Shard 1 has no hour 0: refused though 0/1 is served.
    let some = OutputSelection::new(&[key(1, 0), key(0, 1), key(0, 7)]).unwrap();
    let refused = resolve().await.unwrap().select(some).err();
    assert_eq!(
        refused,
        Some(OutputRefusal::NotServed {
            missing: vec![key(0, 7), key(1, 0)],
            served: 3,
        })
    );
}
