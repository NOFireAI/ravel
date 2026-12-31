//! ADR-0118 decision (b) steps 4 and 6: a resolve hands out the rollup
//! reference of the HEAD whose parts it served, and for each whole event hour
//! the coverage digest of the entries it serves.

use proptest::prelude::*;
use ravel_cpu_gate::MonotonicClock;
use ravel_memory::MemoryBudget;
use ravel_proto::catalog::v1::SnapshotRollupRef;
use ravel_types::{CommitToken, TimeRange};

use super::*;
use crate::config::DEFAULT_MAX_INGEST_LAG_NS;
use crate::snapshot::{Snapshot, SnapshotParts};
use crate::snapshot_format::{rollup_coverage_digest, rollup_day_sources};
use crate::{NoRollupDigest, RollupReference};

type Digest = Result<[u8; 32], NoRollupDigest>;
type Parts = Vec<(SnapshotPartRef, Vec<SnapshotEntry>)>;

/// Unix hours. The folded hours cross midnight between days 100 and 101.
const FIRST: u32 = 100 * 24 + 10;
const LAST: u32 = 101 * 24 + 6;
/// No segment is ingested in this hour and the next, so event hour `GAP` has
/// no source.
const GAP: u32 = FIRST + 9;

fn at(hour: u32) -> i64 {
    i64::from(hour) * NS_PER_HOUR
}

/// From the first nanosecond of event hour `FIRST` to the middle of `LAST`.
fn window() -> TimeRange {
    TimeRange {
        start_ns: at(FIRST) + 1,
        end_ns: at(LAST) + NS_PER_HOUR / 2,
    }
}

/// Publishes a segment of `metric` with a sample at each end of
/// `[first_ns, last_ns]`.
async fn publish_span(
    store: &MemoryStore,
    (shard, seq): (u32, u64),
    metric: &str,
    ingest_hour: u32,
    (first_ns, last_ns): (i64, i64),
) -> CommitRecord {
    let labels = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: metric.to_string(),
    }])
    .expect("labels");
    let mut samples = vec![Sample {
        ts_ns: first_ns,
        value: 1.0,
    }];
    if last_ns > first_ns {
        samples.push(Sample {
            ts_ns: last_ns,
            value: 2.0,
        });
    }
    let series = SeriesInput {
        series_id: SeriesId::compute(&TenantId::new("rollup-resolve"), metric, &labels)
            .expect("series id"),
        labels,
        samples,
    };
    let writer_id = Uuid::from_u128(u128::from(seq) + 1);
    let created_unix_ns = at(ingest_hour);
    let (min_ingest_ts_ns, max_ingest_ts_ns) = (created_unix_ns, created_unix_ns + 1);
    let written = SegmentWriter::write(
        vec![series],
        SegmentIdentity {
            tenant_hash: tenant().0,
            shard,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns,
            max_ingest_ts_ns,
        },
    )
    .expect("segment");
    let record = record::build(NewCommitRecord {
        tenant_hash: tenant(),
        signal: Signal::Metrics,
        shard,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns,
        max_ingest_ts_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket: ingest_hour,
    })
    .expect("record");
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, written.bytes)
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
    record
}

/// In each ingest hour of `hours`: metric `a` on shard 0 over the half hours
/// before and after its start, metric `b` on shard 1 inside it.
async fn publish_hours(store: &MemoryStore, hours: std::ops::RangeInclusive<u32>) {
    let half = NS_PER_HOUR / 2;
    for hour in hours.filter(|h| ![GAP, GAP + 1].contains(h)) {
        let seq = u64::from(hour) * 10;
        let around = (at(hour) - half, at(hour) + half);
        publish_span(store, (0, seq), "a", hour, around).await;
        let inside = (at(hour) + 10, at(hour) + 20);
        publish_span(store, (1, seq + 1), "b", hour, inside).await;
    }
}

fn catalog_of<S: ObjectStoreBackend + 'static>(store: &Arc<S>, part_entries: usize) -> Catalog {
    let config = CatalogConfig {
        snapshot_part_max_entries: part_entries,
        ..config(2)
    };
    Catalog::new(store.clone(), config).expect("catalog")
}

async fn fold_through(store: &Arc<MemoryStore>, hour: u32, part_entries: usize) {
    catalog_of(store, part_entries)
        .fold(
            &tenant(),
            Signal::Metrics,
            Uuid::new_v4(),
            now_at_seal(hour),
            &[],
            None,
        )
        .await
        .expect("fold");
}

/// `FIRST..=LAST` published and folded.
async fn folded(part_entries: usize) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    publish_hours(&store, FIRST..=LAST).await;
    fold_through(&store, LAST, part_entries).await;
    store
}

async fn put_head(store: &MemoryStore, head: &SnapshotHead) {
    let mut head = head.clone();
    head.format_version = head_format_version_for(&head);
    store
        .put(
            &head_object_key(&tenant(), Signal::Metrics),
            Bytes::from(snapshot_format::encode_head(&head).expect("encode HEAD")),
            PutOptions::default(),
        )
        .await
        .expect("put HEAD");
}

/// A reference to a manifest that is not in the store: a resolve does not
/// read it.
fn manifest(tag: u8) -> SnapshotRollupRef {
    SnapshotRollupRef {
        key: format!("manifest-{tag}"),
        blake3: vec![tag; 32],
        size: 1,
    }
}

/// Makes the stored HEAD name `manifest(tag)`.
async fn name_manifest(store: &MemoryStore, tag: u8) -> SnapshotHead {
    let mut head = read_head(store).await;
    head.rollups = Some(manifest(tag));
    put_head(store, &head).await;
    head
}

/// The parts `head` names, decoded from the store.
async fn parts_of(store: &MemoryStore, head: &SnapshotHead) -> Parts {
    let mut parts = Vec::new();
    for part_ref in &head.parts {
        let got = store
            .get(&part_ref.key, GetRange::Full)
            .await
            .expect("part");
        let decoded = snapshot_format::decode_part(&got.data, &PartLimits::default());
        parts.push((part_ref.clone(), decoded.expect("part decodes").entries));
    }
    parts
}

fn digest_of(hashes: &[[u8; 32]]) -> [u8; 32] {
    rollup_coverage_digest(hashes).expect("strictly ascending")
}

/// The digest a rollup built from `parts` lists for event hour `hour`.
fn built_digest(parts: &Parts, hour: u32) -> [u8; 32] {
    let given = parts.iter().map(|(r, e)| (r, e.as_slice()));
    let sources = rollup_day_sources(hour / 24, given).expect("sources");
    digest_of(&sources[(hour % 24) as usize])
}

struct Ask<'a> {
    signal: Signal,
    range: TimeRange,
    tokens: &'a [CommitToken],
    now: i64,
    filter: Option<&'a str>,
}

impl Default for Ask<'_> {
    fn default() -> Self {
        Ask {
            signal: Signal::Metrics,
            range: window(),
            tokens: &[],
            now: now_at_seal(LAST),
            filter: None,
        }
    }
}

async fn resolve(catalog: &Catalog, ask: Ask<'_>) -> (Snapshot, SnapshotParts) {
    let (snapshot, _, _, parts, _) = catalog
        .resolve_pruned_with_rollups(
            &tenant(),
            ask.signal,
            ask.range,
            ask.tokens,
            ask.now,
            ask.filter,
            &QueryAccounting::new(),
        )
        .await
        .expect("resolve");
    (snapshot, parts)
}

fn digests(
    parts: &SnapshotParts,
    hours: impl IntoIterator<Item = u32>,
) -> std::collections::BTreeMap<u32, Digest> {
    hours
        .into_iter()
        .map(|hour| (hour, parts.rollup_hour_digest(hour)))
        .collect()
}

/// Over several parts, both shards and two days, with the name filter pruning
/// half of the entries.
///
/// FLIP: taking the digests from `Snapshot::segments`, which lacks metric `b`,
/// fails the comparison.
#[tokio::test]
async fn a_resolve_gives_the_digests_of_the_entries_it_serves() {
    let store = folded(8).await;
    let parts = parts_of(&store, &read_head(store.as_ref()).await).await;
    assert!(parts.len() > 2, "{} parts", parts.len());
    let shards: Vec<u32> = parts[0].1.iter().map(|e| e.shard).collect();
    assert!(shards.contains(&0) && shards.contains(&1));

    let ask = Ask {
        filter: Some("a"),
        ..Ask::default()
    };
    let (snapshot, served) = resolve(&catalog_of(&store, 8), ask).await;
    assert!(snapshot.segments_pruned > 0);

    let mut expected: std::collections::BTreeMap<u32, Digest> = (FIRST..LAST)
        .map(|hour| (hour, Ok(built_digest(&parts, hour))))
        .collect();
    let nothing = digest_of(&[]);
    let without_source: Vec<u32> = expected
        .iter()
        .filter(|(_, digest)| **digest == Ok(nothing))
        .map(|(hour, _)| *hour)
        .collect();
    assert_eq!(without_source, [GAP]);
    expected.insert(FIRST - 1, Err(NoRollupDigest::CutByRange));
    expected.insert(LAST, Err(NoRollupDigest::CutByRange));
    assert_eq!(digests(&served, FIRST - 1..=LAST), expected);
    assert_eq!(served.rollup_reference(), RollupReference::Absent);
}

/// The other hours keep theirs. A token adds a segment committed below the
/// watermark after the fold.
///
/// FLIP: not calling `remove_listed` leaves every hour its digest.
#[tokio::test]
async fn a_listed_segment_removes_the_digests_of_the_hours_it_overlaps() {
    let store = folded(100).await;
    let parts = parts_of(&store, &read_head(store.as_ref()).await).await;
    let half = NS_PER_HOUR / 2;
    let listed = LAST + 1;
    // The last sample on the closed end of hour FIRST + 2.
    let ends = (at(FIRST + 2) + half, at(FIRST + 3));
    publish_span(&store, (0, 1), "a", listed, ends).await;
    // The first sample on that end of hour FIRST + 5.
    let starts = (at(FIRST + 6), at(FIRST + 6) + 5);
    publish_span(&store, (0, 2), "a", listed, starts).await;
    // One sample, the first instant of hour FIRST + 12.
    let first = (at(FIRST + 12) + 1, at(FIRST + 12) + 1);
    publish_span(&store, (1, 3), "a", listed, first).await;
    let by_token = (at(FIRST + 14) + half, at(FIRST + 16) + half);
    let late = publish_span(&store, (0, 4), "a", FIRST - 5, by_token).await;
    let token = CommitToken {
        shard: 0,
        writer_id: late.writer_id.parse().expect("uuid"),
        epoch: 1,
        seq: 4,
        ingest_hour_bucket: FIRST - 5,
    };

    let catalog = catalog_of(&store, 100);
    let tokens = [token];
    for (tokens, removed) in [
        (&tokens[..0], &[2, 5, 6, 12][..]),
        (&tokens[..], &[2, 5, 6, 12, 14, 15, 16]),
    ] {
        let ask = Ask {
            tokens,
            ..Ask::default()
        };
        let (_, served) = resolve(&catalog, ask).await;
        let in_no_part = served.origin.iter().filter(|o| o.is_none()).count();
        assert_eq!(in_no_part, 3 + tokens.len());
        let expected = (FIRST..LAST)
            .map(|hour| {
                let digest = if removed.contains(&(hour - FIRST)) {
                    Err(NoRollupDigest::ListedSegment)
                } else {
                    Ok(built_digest(&parts, hour))
                };
                (hour, digest)
            })
            .collect();
        assert_eq!(digests(&served, FIRST..LAST), expected);
    }
}

/// One folded entry was ingested below the resolve's ingest hours and one
/// above them, both with samples inside its range. The resolve reads neither,
/// so the digests of their event hours are not those of a rollup that did.
#[tokio::test]
async fn an_entry_outside_the_extracted_ingest_hours_is_not_in_the_digest() {
    let store = Arc::new(MemoryStore::new());
    let (below, above) = (FIRST + 5, FIRST + 10);
    let inside = |hour| (at(hour) + 30, at(hour) + 40);
    // The range starts at `below + 3`, the default lag of 2 h before it.
    publish_span(&store, (0, 1), "a", below, inside(below + 3)).await;
    publish_span(&store, (0, 2), "a", above, inside(below + 3)).await;
    let read = publish_span(&store, (0, 3), "a", below + 1, inside(below + 3)).await;
    fold_through(&store, LAST, 100).await;
    let parts = parts_of(&store, &read_head(store.as_ref()).await).await;
    assert_eq!(parts[0].1.len(), 3);

    let ask = Ask {
        range: TimeRange {
            start_ns: at(below + 3) + 1,
            end_ns: at(below + 4),
        },
        now: at(above - 1),
        ..Ask::default()
    };
    let (snapshot, served) = resolve(&catalog_of(&store, 100), ask).await;
    let read: [u8; 32] = read.content_hash.try_into().expect("32 bytes");
    let hashes: Vec<_> = snapshot.segments.iter().map(|s| s.content_hash).collect();
    assert_eq!(hashes, [read]);
    let digest = served.rollup_hour_digest(below + 3);
    assert_eq!(digest, Ok(digest_of(&[read])));
    assert_ne!(digest, Ok(built_digest(&parts, below + 3)));
}

/// An exact name, a name prefix and a name nothing has.
#[tokio::test]
async fn a_name_filter_does_not_change_a_digest() {
    let store = folded(8).await;
    let catalog = catalog_of(&store, 8);
    let (unpruned, all) = resolve(&catalog, Ask::default()).await;
    assert_eq!(unpruned.segments_pruned, 0);
    let segments = unpruned.segments.len();
    for (filter, kept) in [("a", segments / 2), ("\u{1}b", segments / 2), ("c", 0)] {
        let ask = Ask {
            filter: Some(filter),
            ..Ask::default()
        };
        let (snapshot, served) = resolve(&catalog, ask).await;
        assert!(snapshot.segments_pruned > 0, "{filter:?} pruned nothing");
        assert!(snapshot.segments.len().abs_diff(kept) <= 1, "{filter:?}");
        assert_eq!(
            digests(&served, FIRST - 1..=LAST),
            digests(&all, FIRST - 1..=LAST),
            "{filter:?}"
        );
    }
    let given = digests(&all, FIRST..LAST);
    assert!(given.values().all(Result::is_ok), "{given:?}");
}

/// A retired ingest hour leaves the digest a rollup built before it would not
/// match. An hour the range cuts has none, by one nanosecond at either end and
/// although the range hides a listed segment in it.
///
/// FLIP: `whole_hours` taking every hour the range touches gives the cut hours
/// a digest.
#[tokio::test]
async fn a_retired_hour_and_an_hour_cut_by_the_range_give_no_match() {
    let store = folded(100).await;
    let mut head = read_head(store.as_ref()).await;
    let before = parts_of(&store, &head).await;
    // Sources of event hours FIRST + 3 and FIRST + 4.
    head.parts[0].retired_hours = vec![FIRST + 4];
    put_head(&store, &head).await;
    let after = parts_of(&store, &head).await;
    let catalog = catalog_of(&store, 100);
    let (_, served) = resolve(&catalog, Ask::default()).await;
    for hour in FIRST..LAST {
        let digest = served.rollup_hour_digest(hour);
        assert_eq!(digest, Ok(built_digest(&after, hour)), "{hour}");
        assert_eq!(
            digest != Ok(built_digest(&before, hour)),
            [FIRST + 3, FIRST + 4].contains(&hour),
            "{hour}"
        );
    }

    let hour = FIRST + 7;
    let hidden = (at(hour) + 5, at(hour) + 6);
    publish_span(&store, (0, 1), "a", LAST + 1, hidden).await;
    let whole = Ok(built_digest(&after, hour + 1));
    let cut = Err(NoRollupDigest::CutByRange);
    for (start_ns, end_ns, expected) in [
        (at(hour + 1) + 1, at(hour + 2), [cut, whole, cut]),
        (at(hour + 1), at(hour + 2) + 1, [cut, whole, cut]),
        (at(hour + 1) + 2, at(hour + 2), [cut, cut, cut]),
        (at(hour + 1) + 1, at(hour + 2) - 1, [cut, cut, cut]),
        (at(hour) + 7, at(hour + 2), [cut, whole, cut]),
    ] {
        let ask = Ask {
            range: TimeRange { start_ns, end_ns },
            ..Ask::default()
        };
        let (_, served) = resolve(&catalog, ask).await;
        assert!(served.origin.iter().all(Option::is_some), "hidden");
        let given = [hour, hour + 1, hour + 2].map(|h| served.rollup_hour_digest(h));
        assert_eq!(given, expected, "{start_ns}..={end_ns}");
    }
}

/// A monotonic clock that stands still, so a cached HEAD does not expire.
struct Stopped;

impl MonotonicClock for Stopped {
    fn now_nanos(&self) -> u64 {
        0
    }
}

/// How the resolve that lost the first HEAD's part goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reread {
    Served,
    HeadGetFails,
    SecondPartGone,
}

/// The resolve holds the first HEAD in its cache, naming manifest 1, and its
/// part is gone. The store's HEAD covers more hours and names manifest 2.
///
/// FLIP: giving the window of the second HEAD the first one fails the
/// reference of the first case.
#[tokio::test]
async fn the_reference_belongs_to_the_head_whose_parts_were_served() {
    for reread in [Reread::Served, Reread::HeadGetFails, Reread::SecondPartGone] {
        let memory = Arc::new(MemoryStore::new());
        publish_hours(&memory, FIRST..=LAST).await;
        fold_through(&memory, FIRST + 5, 100).await;
        let folded_first = read_head(memory.as_ref()).await;
        let first = name_manifest(&memory, 1).await;
        let first_parts = parts_of(&memory, &first).await;

        let gone = |key: &str| {
            Rule::new(Op::Get, ScriptedFault::NotFoundBlip).with_key_contains(key.to_string())
        };
        let mut plan = FaultPlan::empty().with_rule(gone(&first.parts[0].key));
        if reread == Reread::HeadGetFails {
            let refused = ScriptedFault::Permanent("HEAD GET refused".into());
            plan = plan.with_rule(
                Rule::new(Op::Get, refused)
                    .with_key_contains(head_object_key(&tenant(), Signal::Metrics))
                    .with_occurrence(Occurrence::Nth(2)),
            );
        }
        let store = Arc::new(FaultStore::new(Arc::clone(&memory), plan));
        let catalog = catalog_of(&store, 100).with_monotonic_clock(Arc::new(Stopped));
        // Caches the first HEAD and loads no part: the window is above it.
        let above = Ask {
            range: TimeRange {
                start_ns: at(LAST),
                end_ns: at(LAST) + 1,
            },
            ..Ask::default()
        };
        let (_, warm) = resolve(&catalog, above).await;
        assert!(warm.head().is_some());
        assert_eq!(warm.rollup_reference(), RollupReference::Absent);

        // The fold would look for manifest 1, so it gets the HEAD without it.
        put_head(&memory, &folded_first).await;
        fold_through(&memory, LAST, 100).await;
        let second = name_manifest(&memory, 2).await;
        let second_parts = parts_of(&memory, &second).await;
        assert_ne!(first.parts[0].key, second.parts[0].key);
        if reread == Reread::SecondPartGone {
            memory.delete(&second.parts[0].key).await.expect("delete");
        }

        let (snapshot, served) = resolve(&catalog, Ask::default()).await;
        assert_eq!(store.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
        let refused = u64::from(reread == Reread::HeadGetFails);
        assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), refused);
        assert!(!snapshot.segments.is_empty());
        if reread == Reread::Served {
            assert_eq!(
                served.rollup_reference(),
                RollupReference::Named(&manifest(2))
            );
            for hour in FIRST..LAST {
                let digest = served.rollup_hour_digest(hour);
                assert_eq!(digest, Ok(built_digest(&second_parts, hour)), "{hour}");
            }
            assert_ne!(
                served.rollup_hour_digest(FIRST + 7),
                Ok(built_digest(&first_parts, FIRST + 7))
            );
        } else {
            assert!(served.head().is_some(), "{reread:?} reports a HEAD");
            assert_eq!(served.rollup_reference(), RollupReference::Absent);
            assert_no_digest(&served);
        }
    }
}

/// No event hour of [`window`] has a digest because nothing came from parts.
fn assert_no_digest(served: &SnapshotParts) {
    for hour in FIRST..LAST {
        assert_eq!(
            served.rollup_hour_digest(hour),
            Err(NoRollupDigest::NotFromParts),
            "{hour}"
        );
    }
    for hour in [0, FIRST - 1, LAST, u32::MAX] {
        assert_eq!(
            served.rollup_hour_digest(hour),
            Err(NoRollupDigest::CutByRange)
        );
    }
}

/// One of several parts cannot be read, so the resolve lists the whole window;
/// or there is no HEAD at all.
#[tokio::test]
async fn a_resolve_that_falls_back_to_listing_gives_no_digest() {
    let memory = folded(8).await;
    let head = name_manifest(&memory, 1).await;
    let (read, readable) = resolve(&catalog_of(&memory, 8), Ask::default()).await;
    assert_eq!(
        readable.rollup_reference(),
        RollupReference::Named(&manifest(1))
    );

    let refused = Rule::new(Op::Get, ScriptedFault::Permanent("part GET refused".into()))
        .with_key_contains(head.parts[1].key.clone());
    let store = Arc::new(FaultStore::new(
        Arc::clone(&memory),
        FaultPlan::empty().with_rule(refused),
    ));
    let (listed, served) = resolve(&catalog_of(&store, 8), Ask::default()).await;
    assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
    assert_eq!(listed.segments, read.segments);
    assert!(served.origin.iter().all(Option::is_none));
    assert_eq!(served.rollup_reference(), RollupReference::Absent);
    assert_no_digest(&served);

    let unfolded = Arc::new(MemoryStore::new());
    publish_hours(&unfolded, FIRST..=LAST).await;
    let (_, served) = resolve(&catalog_of(&unfolded, 8), Ask::default()).await;
    assert_eq!(served.rollup_reference(), RollupReference::Absent);
    assert_no_digest(&served);
}

/// GET, LIST and HEAD requests of one resolve.
type Requests = (u64, u64, u64);

async fn counted(
    catalog: &Catalog,
    store: &InstrumentedStore<Arc<MemoryStore>>,
    collect: bool,
) -> (Requests, Snapshot, SnapshotParts) {
    let before = store.metrics().snapshot();
    let accounting = QueryAccounting::new();
    let (tenant, range, now) = (tenant(), window(), now_at_seal(LAST));
    let (snapshot, _, _, parts, _) = if collect {
        catalog
            .resolve_pruned_with_rollups(
                &tenant,
                Signal::Metrics,
                range,
                &[],
                now,
                None,
                &accounting,
            )
            .await
    } else {
        catalog
            .resolve_pruned_with_parts_and_generations_timed(
                &tenant,
                Signal::Metrics,
                range,
                &[],
                now,
                None,
                &accounting,
            )
            .await
    }
    .expect("resolve");
    let after = store.metrics().snapshot();
    let requests = (
        after.get.calls - before.get.calls,
        after.list_calls() - before.list_calls(),
        after.head.calls - before.head.calls,
    );
    (requests, snapshot, parts)
}

/// Cold GETs: HEAD, the part and the one listed commit record. Warm: none of the
/// three. The LISTs are one per shard and the one of `del/`. The collecting
/// resolve charges exactly the bytes of what it adds.
#[tokio::test]
async fn an_unasked_resolve_collects_nothing_and_issues_the_same_requests() {
    let memory = folded(100).await;
    name_manifest(&memory, 1).await;
    let listed = (at(FIRST + 2) + 1, at(FIRST + 2) + 2);
    publish_span(&memory, (0, 1), "a", LAST + 1, listed).await;
    let store = Arc::new(InstrumentedStore::new(Arc::clone(&memory)));

    let mut resolved = Vec::new();
    for collect in [false, true] {
        let budget = Arc::new(MemoryBudget::new(u64::MAX));
        let catalog = catalog_of(&store, 100).with_memory_budget(budget.clone());
        let (cold, ..) = counted(&catalog, &store, collect).await;
        let decoded = budget.reserved();
        let (warm, snapshot, parts) = counted(&catalog, &store, collect).await;
        assert_eq!((cold, warm), ((3, 3, 0), (0, 3, 0)), "collect {collect}");
        assert_eq!(parts.charged_bytes(), parts.heap_bytes());
        assert_eq!(budget.reserved(), decoded + parts.heap_bytes());
        resolved.push((snapshot, parts));
    }
    let [(plain_snapshot, plain), (snapshot, collected)] = &resolved[..] else {
        panic!("two resolves");
    };
    assert_eq!(plain_snapshot, snapshot);
    assert_eq!(plain.rollup_reference(), RollupReference::NotCollected);
    assert_eq!(
        plain.rollup_hour_digest(FIRST + 1),
        Err(NoRollupDigest::NotCollected)
    );
    assert_eq!(
        collected.rollup_reference(),
        RollupReference::Named(&manifest(1))
    );
    let added = collected.heap_bytes() - plain.heap_bytes();
    let rollups = collected.rollups.as_ref().expect("collected");
    assert_eq!(added, rollups.heap_bytes() as u64);
    assert_ne!(plain, collected);

    let ask = Ask {
        signal: Signal::Logs,
        ..Ask::default()
    };
    let (_, logs) = resolve(&catalog_of(&memory, 100), ask).await;
    assert_eq!(logs.rollup_reference(), RollupReference::NotCollected);
    assert_eq!(
        logs.rollup_hour_digest(FIRST + 1),
        Err(NoRollupDigest::NotCollected)
    );
}

/// The property's ingest hours are `BASE..BASE + 3 * PART_HOURS`, one part for
/// each `PART_HOURS`.
const BASE: u32 = 101 * 24 - 6;
const PART_HOURS: u32 = 4;
const WATERMARK: u32 = BASE + 3 * PART_HOURS - 1;

/// An instant on, one nanosecond off, or halfway between the hour bounds from
/// `BASE - 2` on.
fn instant() -> impl Strategy<Value = i64> {
    let offset = prop_oneof![Just(-1), Just(0), Just(1), Just(NS_PER_HOUR / 2)];
    (0..3 * PART_HOURS + 6, offset).prop_map(|(hour, offset)| at(BASE - 2 + hour) + offset)
}

fn span() -> impl Strategy<Value = (i64, i64)> {
    let hours = prop_oneof![3 => 0..2i64, 1 => 2..8i64];
    (instant(), hours, prop_oneof![Just(-1), Just(0), Just(1)])
        .prop_map(|(first, hours, offset)| (first, first.max(first + hours * NS_PER_HOUR + offset)))
}

fn store_parts(
    entries: Vec<(u32, u32, u8, (i64, i64))>,
    retired: &std::collections::BTreeSet<u32>,
) -> (Vec<SnapshotPartRef>, Vec<(String, Bytes)>) {
    let mut entries: Vec<SnapshotEntry> = entries
        .into_iter()
        .enumerate()
        .map(|(i, (hour, shard, hash, (first, last)))| SnapshotEntry {
            shard,
            ingest_hour_bucket: BASE + hour,
            writer_id: vec![1; 16],
            writer_epoch: 1,
            writer_seq: i as u64,
            content_hash: vec![hash; 32],
            object_size: 1,
            min_event_ts_ns: first,
            max_event_ts_ns: last,
            sample_count: 1,
            series_count: 1,
            segment_format_version: 1,
            ..SnapshotEntry::default()
        })
        .collect();
    entries.sort_by_key(|e| (e.ingest_hour_bucket, e.shard, e.writer_seq));
    (0..3)
        .map(|part| {
            let min_hour = BASE + part * PART_HOURS;
            let hours = min_hour..=min_hour + PART_HOURS - 1;
            let held: Vec<SnapshotEntry> = entries
                .iter()
                .filter(|e| hours.contains(&e.ingest_hour_bucket))
                .cloned()
                .collect();
            let bytes = snapshot_format::encode_part_ranged(
                tenant().0,
                signal::to_proto(Signal::Metrics) as u32,
                2,
                min_hour,
                *hours.end(),
                &held,
            )
            .expect("encode part");
            let key = format!("part-{part}");
            let part_ref = SnapshotPartRef {
                key: key.clone(),
                blake3: blake3::hash(&bytes).as_bytes().to_vec(),
                size: bytes.len() as u64,
                entry_count: held.len() as u64,
                min_hour,
                watermark_hour: *hours.end(),
                retired_hours: retired
                    .iter()
                    .map(|h| BASE + h)
                    .filter(|h| hours.contains(h))
                    .collect(),
                ..SnapshotPartRef::default()
            };
            (part_ref, (key, Bytes::from(bytes)))
        })
        .unzip()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// For each hour the resolve gives a digest for, the content hashes of the
    /// segments of that unpruned resolve that overlap the hour are the set
    /// behind the digest. An hour has one exactly when it lies inside the
    /// range, the resolve's first ingest hour is not above the watermark, and no
    /// segment from outside the parts overlaps the hour. The tests of the range
    /// and the overlap are written out here with [`TimeRange::overlaps`].
    #[test]
    fn a_digest_is_that_of_the_unpruned_segments_overlapping_its_hour(
        entries in prop::collection::vec((0..3 * PART_HOURS, 0..2u32, 0..12u8, span()), 0..40),
        retired in prop::collection::btree_set(0..3 * PART_HOURS, 0..3),
        listed in prop::collection::vec(span(), 0..3),
        ends in (instant(), instant()),
    ) {
        let range = TimeRange { start_ns: ends.0.min(ends.1), end_ns: ends.0.max(ends.1) };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (snapshot, served) = runtime.block_on(async {
            let store = Arc::new(MemoryStore::new());
            let (parts, objects) = store_parts(entries, &retired);
            for (key, bytes) in objects {
                store.put(&key, bytes, PutOptions::default()).await.expect("put part");
            }
            put_head(&store, &SnapshotHead {
                tenant_hash: tenant().0.to_vec(),
                signal: signal::to_proto(Signal::Metrics) as u32,
                shard_count: 2,
                watermark_hour: WATERMARK,
                parts,
                folder_id: vec![0; 16],
                shard_generation_count: 1,
                ..SnapshotHead::default()
            })
            .await;
            for (seq, span) in listed.into_iter().enumerate() {
                publish_span(&store, (0, seq as u64), "a", WATERMARK + 1, span).await;
            }
            let ask = Ask { range, now: at(WATERMARK + 2), ..Ask::default() };
            resolve(&catalog_of(&store, 100), ask).await
        });
        let first_ingest_hour = (range.start_ns - DEFAULT_MAX_INGEST_LAG_NS).div_euclid(NS_PER_HOUR);
        let from_parts = first_ingest_hour <= i64::from(WATERMARK);
        for hour in BASE - 4..WATERMARK + 12 {
            let bounds = TimeRange { start_ns: at(hour) + 1, end_ns: at(hour + 1) };
            let mut in_parts = Vec::new();
            let mut elsewhere = false;
            for (segment, origin) in snapshot.segments.iter().zip(&served.origin) {
                let span = TimeRange {
                    start_ns: segment.min_event_ts_ns,
                    end_ns: segment.max_event_ts_ns,
                };
                if span.overlaps(&bounds) {
                    in_parts.push(segment.content_hash);
                    elsewhere |= origin.is_none();
                }
            }
            in_parts.sort_unstable();
            in_parts.dedup();
            let whole = range.start_ns <= bounds.start_ns && bounds.end_ns <= range.end_ns;
            let expected = match (whole, from_parts, elsewhere) {
                (false, ..) => Err(NoRollupDigest::CutByRange),
                (true, false, _) => Err(NoRollupDigest::NotFromParts),
                (true, true, true) => Err(NoRollupDigest::ListedSegment),
                (true, true, false) => Ok(digest_of(&in_parts)),
            };
            prop_assert_eq!(served.rollup_hour_digest(hour), expected, "hour {}", hour);
        }
    }
}
