//! Name postings over merged metrics objects, whose footers carry the id of
//! the process that merged them, and the identity check of an entry's object.

use super::*;

/// Two starts of a compacting process.
const COMPACTOR_A: Uuid = Uuid::from_u128(0xA11CE);
const COMPACTOR_B: Uuid = Uuid::from_u128(0xB0B);

/// A time inside ingest hour `hour`.
fn at(hour: u32) -> i64 {
    i64::from(hour) * NS_PER_HOUR + NS_PER_HOUR / 2
}

async fn l0(store: &MemoryStore, seq: u64, hour: u32, metrics: &[&str]) -> CommitRecord {
    let writer = Uuid::from_u128(u128::from(seq) + 1);
    publish_real_segment(store, 0, writer, seq, hour, at(hour), metrics).await
}

async fn merged(
    store: &MemoryStore,
    compactor: Uuid,
    hour: u32,
    metrics: &[&str],
) -> CompactionRecord {
    publish_real_compaction(store, compactor, 0, hour, at(hour), metrics).await
}

/// The postings HEAD names, each name with the `(level, ingest hour)` of the
/// entries at its ordinals, and the number of entries of the snapshot.
async fn postings_of(store: &MemoryStore) -> (Vec<(String, Vec<(u32, u32)>)>, usize) {
    let head = read_head(store).await;
    let entries = collect_head_entries(store, &head).await;
    let postings = head.postings.as_ref().expect("a postings ref");
    let object = store
        .get(&postings.key, GetRange::Full)
        .await
        .expect("postings object");
    let parts: Vec<[u8; 32]> = head
        .parts
        .iter()
        .map(|part| part.blake3.as_slice().try_into().expect("32 bytes"))
        .collect();
    let decoded = snapshot_format::decode_postings(
        &object.data,
        &snapshot_format::PostingsLimits::default(),
        &parts,
    )
    .expect("postings decode");
    assert_eq!(decoded.header.entry_count, entries.len() as u64);
    let names = decoded
        .names
        .into_iter()
        .map(|posting| {
            let held = posting.ordinals.iter().map(|&ordinal| {
                let entry = &entries[usize::try_from(ordinal).expect("ordinal")];
                (entry.level, entry.ingest_hour_bucket)
            });
            (posting.name, held.collect())
        })
        .collect();
    (names, entries.len())
}

fn named(expected: &[(&str, &[(u32, u32)])]) -> Vec<(String, Vec<(u32, u32)>)> {
    expected
        .iter()
        .map(|(name, held)| (name.to_string(), held.to_vec()))
        .collect()
}

fn l1_entry(record: &CompactionRecord) -> SnapshotEntry {
    build_l1_snapshot_entry(
        "record",
        record,
        &record.parts[0],
        &mut declared_stats::StampCoverage::default(),
    )
    .expect("entry")
}

/// The footer field the fetch of `entry`'s object is refused for.
async fn refused_field(store: &MemoryStore, entry: &SnapshotEntry) -> &'static str {
    match fetch_segment_names(store, &tenant(), Signal::Metrics, entry).await {
        Err(PostingsBuildError::Segment(SegmentError::IdentityMismatch(field))) => field,
        other => panic!("not refused by identity: {other:?}"),
    }
}

#[tokio::test]
async fn a_merged_entry_with_a_random_writer_id_gets_postings() {
    let store = Arc::new(MemoryStore::new());
    merged(&store, Uuid::new_v4(), 8, &["cpu", "disk"]).await;
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let report = fold_through(&catalog, Signal::Metrics, 10).await;
    assert!(report.postings_built, "{report:?}");
    assert_eq!(
        postings_of(&store).await,
        (named(&[("cpu", &[(1, 8)]), ("disk", &[(1, 8)])]), 1)
    );
}

/// The third merged object lands in an hour the first fold already covered,
/// so the second fold reconciles it and keeps the names of the first two.
#[tokio::test]
async fn level_0_and_merged_entries_of_two_compactors_all_get_postings() {
    let store = Arc::new(MemoryStore::new());
    l0(&store, 1, 5, &["cpu"]).await;
    merged(&store, COMPACTOR_A, 6, &["cpu", "disk"]).await;
    merged(&store, COMPACTOR_B, 8, &["net"]).await;
    l0(&store, 2, 9, &["disk"]).await;
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let report = fold_through(&catalog, Signal::Metrics, 10).await;
    assert!(report.postings_built, "{report:?}");
    let first = named(&[
        ("cpu", &[(0, 5), (1, 6)]),
        ("disk", &[(1, 6), (0, 9)]),
        ("net", &[(1, 8)]),
    ]);
    assert_eq!(postings_of(&store).await, (first, 4));

    merged(&store, COMPACTOR_B, 7, &["cpu"]).await;
    let report = fold_through(&catalog, Signal::Metrics, 11).await;
    assert!(report.postings_built && !report.rebuilt, "{report:?}");
    let second = named(&[
        ("cpu", &[(0, 5), (1, 6), (1, 7)]),
        ("disk", &[(1, 6), (0, 9)]),
        ("net", &[(1, 8)]),
    ]);
    assert_eq!(postings_of(&store).await, (second, 5));
}

/// Each case changes one footer field and leaves the record, and so the
/// entry, as it was.
#[tokio::test]
async fn a_merged_object_with_another_footer_identity_is_refused() {
    type Change = fn(&mut SegmentIdentity, &mut ravel_segment::CompactionMetaV4);
    let cases: [(&str, Change); 6] = [
        ("tenant_hash", |identity, _| identity.tenant_hash[0] ^= 1),
        ("shard", |identity, _| identity.shard += 1),
        ("ingest_hour_bucket", |_, meta| meta.ingest_hour_bucket += 1),
        ("input_set_hash", |_, meta| meta.input_set_hash[31] ^= 1),
        ("part_index", |_, meta| meta.part_index += 1),
        ("level", |_, meta| meta.level = 0),
    ];
    for (field, change) in cases {
        let store = MemoryStore::new();
        let record = merged_meta(0, 8);
        let mut footer = record.clone();
        let mut identity = SegmentIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: COMPACTOR_A.to_string(),
            writer_epoch: 0,
            writer_seq: 0,
        };
        change(&mut identity, &mut footer);
        let record =
            publish_merged_object(&store, 0, &record, identity, footer, at(8), &["cpu"]).await;
        assert_eq!(refused_field(&store, &l1_entry(&record)).await, field);
    }
}

#[tokio::test]
async fn a_level_0_object_of_another_writer_is_refused() {
    let store = MemoryStore::new();
    let written = l0(&store, 1, 8, &["cpu"]).await;
    let mut claimed = written.clone();
    claimed.writer_id = Uuid::from_u128(99).to_string();
    let from = keys::reconstruct_data_key(&written).expect("key");
    claimed.object_key = from.replace(&written.writer_id, &claimed.writer_id);
    let object = store.get(&from, GetRange::Full).await.expect("object");
    let to = keys::reconstruct_data_key(&claimed).expect("key");
    store
        .put(&to, object.data, PutOptions::create_if_absent())
        .await
        .expect("put");
    let mut coverage = declared_stats::StampCoverage::default();
    let mut entry = |record| build_snapshot_entry("record", record, &mut coverage).expect("entry");
    let (own, other) = (entry(&written), entry(&claimed));
    assert_eq!(refused_field(&store, &other).await, "writer_id");
    fetch_segment_names(&store, &tenant(), Signal::Metrics, &own)
        .await
        .expect("the writer's own entry is accepted");
}

#[tokio::test]
async fn fetch_segment_names_reads_a_merged_object_of_any_compactor() {
    let store = MemoryStore::new();
    let record = merged(&store, COMPACTOR_A, 8, &["cpu", "disk"]).await;
    let names = fetch_segment_names(&store, &tenant(), Signal::Metrics, &l1_entry(&record))
        .await
        .expect("names");
    let expected = ["cpu", "disk"].map(str::to_string);
    assert_eq!(names, HashSet::from(expected));
}

/// The data object keys a resolve at the seal of hour 10 returns.
async fn resolved(catalog: &Catalog, name: Option<&str>) -> Vec<String> {
    let range = ravel_types::TimeRange {
        start_ns: 0,
        end_ns: at(10),
    };
    let now = now_at_seal(10);
    let snapshot = catalog
        .resolve_pruned(&tenant(), Signal::Metrics, range, &[], now, name)
        .await
        .expect("resolve");
    let mut keys: Vec<String> = snapshot
        .segments
        .iter()
        .map(|segment| segment.data_object_key.clone())
        .collect();
    keys.sort_unstable();
    keys
}

#[tokio::test]
async fn resolve_by_name_leaves_out_merged_entries_without_the_metric() {
    let store = Arc::new(MemoryStore::new());
    let key = |record: &CompactionRecord| {
        keys::reconstruct_l1_part_key(record, &record.parts[0]).expect("key")
    };
    let cpu = key(&merged(&store, COMPACTOR_A, 6, &["cpu"]).await);
    let both = key(&merged(&store, COMPACTOR_A, 7, &["cpu", "disk"]).await);
    let net = key(&merged(&store, COMPACTOR_B, 8, &["net"]).await);
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_through(&catalog, Signal::Metrics, 10).await;
    let sorted = |keys: &[&String]| {
        let mut keys: Vec<String> = keys.iter().map(|key| key.to_string()).collect();
        keys.sort_unstable();
        keys
    };
    assert_eq!(resolved(&catalog, None).await, sorted(&[&cpu, &both, &net]));
    assert_eq!(
        resolved(&catalog, Some("cpu")).await,
        sorted(&[&cpu, &both])
    );
    assert_eq!(resolved(&catalog, Some("disk")).await, sorted(&[&both]));
    assert_eq!(resolved(&catalog, Some("net")).await, sorted(&[&net]));

    // The HEAD a fold that built no postings leaves: every name reads all.
    drop_postings(&store).await;
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    assert_eq!(
        resolved(&catalog, Some("net")).await,
        sorted(&[&cpu, &both, &net])
    );
}

/// Rewrites HEAD without its postings ref.
pub(super) async fn drop_postings(store: &MemoryStore) {
    let mut head = read_head(store).await;
    assert!(head.postings.take().is_some());
    let bytes = snapshot_format::encode_head(&head).expect("encode head");
    let key = head_object_key(&tenant(), Signal::Metrics);
    store
        .put(&key, Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put head");
}

/// A fold at an unchanged watermark writes nothing, so HEAD stays without
/// postings. The fold that seals the next hour decodes every entry, though
/// that hour holds no data.
#[tokio::test]
async fn missing_postings_come_back_with_the_next_sealed_hour() {
    let store = Arc::new(MemoryStore::new());
    l0(&store, 1, 5, &["cpu"]).await;
    merged(&store, COMPACTOR_A, 6, &["disk"]).await;
    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    fold_through(&catalog, Signal::Metrics, 10).await;
    drop_postings(&store).await;

    let catalog = Catalog::new(store.clone(), config(1)).expect("catalog");
    let idle = fold_through(&catalog, Signal::Metrics, 10).await;
    assert!(idle.no_op, "{idle:?}");
    assert!(read_head(store.as_ref()).await.postings.is_none());

    let sealed = fold_through(&catalog, Signal::Metrics, 11).await;
    assert!(sealed.postings_built && !sealed.rebuilt, "{sealed:?}");
    assert_eq!(sealed.entry_count, 2, "no entry was added");
    assert_eq!(
        postings_of(&store).await,
        (named(&[("cpu", &[(0, 5)]), ("disk", &[(1, 6)])]), 2)
    );
}
