//! Count-index references in a resolved snapshot (ADR-5255 decisions 1, 4, 5
//! and 9, steps 1 and 2): what the `.csnap` parts a logs resolve read say
//! about each (shard, ingest hour) group of served level-1 entries, and the
//! set comparison the index reader decides `stale` with.

use std::collections::{BTreeMap, BTreeSet};

use ravel_proto::catalog::v1::CountIndexCatalogRef;

use crate::snapshot::{SegmentLevel, Snapshot};

/// One (shard, ingest hour) of folded level-1 content hashes, sorted and
/// distinct.
type FoldedGroup = ((u32, u32), Vec<[u8; 32]>);

/// The ingest hours a carriage was collected for: `[lower, upper]` without
/// `retired`, sorted and distinct.
#[derive(Debug, Clone, PartialEq)]
struct CollectedHours {
    lower: u32,
    upper: u32,
    retired: Vec<u32>,
}

impl CollectedHours {
    fn contains(&self, hour: u32) -> bool {
        (self.lower..=self.upper).contains(&hour) && self.retired.binary_search(&hour).is_err()
    }
}

/// What the folded parts one logs resolve read carry for the count-index
/// reader, restricted to the ingest hours the resolve served from those
/// parts. Hours a part's HEAD ref lists in `retired_hours` are not collected.
/// The default value collected nothing: every group it is asked about is
/// [`CountIndexClaim::NotCollected`].
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct CountIndexCarriage {
    /// The parts' `count_indexes`, equal references once, sorted as a part
    /// header sorts them: `(ingest_hour, shard, input_set_hash)`, then the
    /// remaining fields. A group's references are therefore adjacent.
    refs: Vec<CountIndexCatalogRef>,
    /// The content hash of every served level-1 entry of those parts, by
    /// `(shard, ingest_hour)`, before any event-time or name pruning. Sorted
    /// by key.
    folded_l1: Vec<FoldedGroup>,
    /// `None` when nothing was collected.
    collected: Option<CollectedHours>,
}

/// Builds a [`CountIndexCarriage`] over the hours `[lower, upper]`.
#[derive(Debug)]
pub(crate) struct CountIndexCarriageBuilder {
    refs: Vec<CountIndexCatalogRef>,
    folded_l1: BTreeMap<(u32, u32), Vec<[u8; 32]>>,
    hours: CollectedHours,
}

impl CountIndexCarriageBuilder {
    pub(crate) fn new(lower: u32, upper: u32) -> Self {
        CountIndexCarriageBuilder {
            refs: Vec::new(),
            folded_l1: BTreeMap::new(),
            hours: CollectedHours {
                lower,
                upper,
                retired: Vec::new(),
            },
        }
    }

    /// Marks `hours` retired: they are not collected, and nothing of theirs
    /// is added afterwards.
    pub(crate) fn retire(&mut self, hours: &[u32]) {
        self.hours.retired.extend(
            hours
                .iter()
                .filter(|h| (self.hours.lower..=self.hours.upper).contains(*h)),
        );
        self.hours.retired.sort_unstable();
        self.hours.retired.dedup();
    }

    /// Whether `hour` is collected: inside the range and not retired.
    pub(crate) fn collects(&self, hour: u32) -> bool {
        self.hours.contains(hour)
    }

    /// Adds `refs` (one part's header list).
    pub(crate) fn add_refs<'a>(
        &mut self,
        refs: impl IntoIterator<Item = &'a CountIndexCatalogRef>,
    ) {
        self.refs.extend(refs.into_iter().cloned());
    }

    /// Adds the content hash of one served level-1 entry.
    pub(crate) fn add_l1(&mut self, shard: u32, ingest_hour: u32, content_hash: [u8; 32]) {
        self.folded_l1
            .entry((shard, ingest_hour))
            .or_default()
            .push(content_hash);
    }

    /// The carriage, sorted, deduplicated and with every buffer at its
    /// length, so [`CountIndexCarriage::heap_bytes`] is what it holds.
    pub(crate) fn build(self) -> CountIndexCarriage {
        let CountIndexCarriageBuilder {
            mut refs,
            folded_l1,
            mut hours,
        } = self;
        refs.retain(|r| hours.contains(r.ingest_hour));
        refs.sort_by(|a, b| ref_order(a).cmp(&ref_order(b)));
        refs.dedup();
        refs.shrink_to_fit();
        for r in &mut refs {
            r.input_set_hash.shrink_to_fit();
            r.blake3.shrink_to_fit();
        }
        let mut groups: Vec<FoldedGroup> = folded_l1
            .into_iter()
            .filter(|((_, hour), _)| hours.contains(*hour))
            .map(|(key, mut hashes)| {
                hashes.sort_unstable();
                hashes.dedup();
                hashes.shrink_to_fit();
                (key, hashes)
            })
            .collect();
        groups.shrink_to_fit();
        hours.retired.shrink_to_fit();
        CountIndexCarriage {
            refs,
            folded_l1: groups,
            collected: Some(hours),
        }
    }
}

impl CountIndexCarriage {
    pub(crate) fn refs(&self) -> &[CountIndexCatalogRef] {
        &self.refs
    }

    /// Whether `ingest_hour` is one this carriage was collected for.
    pub(crate) fn collected(&self, ingest_hour: u32) -> bool {
        self.collected
            .as_ref()
            .is_some_and(|hours| hours.contains(ingest_hour))
    }

    /// The heap bytes this carriage holds, from each buffer's capacity, for
    /// the memory charge of the [`crate::SnapshotParts`] that carries it.
    pub(crate) fn heap_bytes(&self) -> usize {
        let refs = self.refs.capacity() * std::mem::size_of::<CountIndexCatalogRef>()
            + self
                .refs
                .iter()
                .map(|r| r.input_set_hash.capacity() + r.blake3.capacity())
                .sum::<usize>();
        let groups = self.folded_l1.capacity() * std::mem::size_of::<FoldedGroup>()
            + self
                .folded_l1
                .iter()
                .map(|(_, hashes)| hashes.capacity() * 32)
                .sum::<usize>();
        let retired = self
            .collected
            .as_ref()
            .map_or(0, |hours| hours.retired.capacity() * 4);
        refs + groups + retired
    }

    fn folded(&self, key: (u32, u32)) -> &[[u8; 32]] {
        self.folded_l1
            .binary_search_by(|(k, _)| k.cmp(&key))
            .map_or(&[], |i| self.folded_l1[i].1.as_slice())
    }

    /// The references naming `(shard, ingest_hour)`: adjacent in `refs`.
    fn refs_for(&self, shard: u32, ingest_hour: u32) -> &[CountIndexCatalogRef] {
        let key = (ingest_hour, shard);
        let start = self
            .refs
            .partition_point(|r| (r.ingest_hour, r.shard) < key);
        let end = self
            .refs
            .partition_point(|r| (r.ingest_hour, r.shard) <= key);
        &self.refs[start..end]
    }
}

type RefOrder<'a> = (u32, u32, &'a [u8], &'a [u8], u32, u32, u64);

fn ref_order(r: &CountIndexCatalogRef) -> RefOrder<'_> {
    (
        r.ingest_hour,
        r.shard,
        &r.input_set_hash,
        &r.blake3,
        r.kind,
        r.container_version,
        r.size,
    )
}

/// Which count index claims one group (ADR-5255 decision 9 step 2).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CountIndexClaim<'a> {
    /// Exactly one reference, from one part or equal copies from several.
    Single(&'a CountIndexCatalogRef),
    /// The resolve collected the parts' references for the group's hour and
    /// none names the group: the reader counts it `missing` and scans.
    Missing,
    /// Two or more different references name the group, whether one part
    /// header holds them or several parts do: the reader counts it
    /// `overlapping` and scans.
    Overlapping(&'a [CountIndexCatalogRef]),
    /// The resolve did not collect references for the group's hour: a signal
    /// other than logs, an hour served from a listing rather than from folded
    /// parts (above the watermark, or with no usable HEAD or part), a retired
    /// hour, or a [`crate::SnapshotParts`] that was not the one the resolve
    /// returned. Nothing was checked, so a reader states no reason the
    /// group has no index; it scans the group as uncovered (ADR-5255
    /// decision 9 step 5).
    NotCollected,
}

/// One (shard, ingest hour) group of served level-1 entries and the index
/// that claims it. Borrows from the [`crate::SnapshotParts`] it came from.
#[derive(Debug, Clone, PartialEq)]
pub struct CountIndexGroup<'a> {
    pub shard: u32,
    pub ingest_hour: u32,
    /// The content hashes of every level-1 entry the folded parts serve for
    /// the group, sorted and distinct, before the resolve's event-time window
    /// or name filter pruned them, as decision 4 (a) compares. Empty for a
    /// group whose hour was not collected.
    pub folded_hashes: &'a [[u8; 32]],
    /// The content hashes of the level-1 segments the snapshot holds for the
    /// group that `folded_hashes` does not (a listed or token-resolved
    /// record's parts), sorted and distinct.
    ///
    /// The served set is complete only for an hour served from folded parts.
    /// A listed hour's level-1 parts are pruned by event time before they
    /// reach the snapshot, so its set can miss parts outside the window. Such
    /// a group is always [`CountIndexClaim::NotCollected`]: the resolve
    /// collects only hours at or below the snapshot watermark, and lists only
    /// hours above it. That is safe because ADR-5255 decision 9 step 5 scans
    /// unfolded objects as uncovered, so a reader of a `NotCollected` group
    /// scans it and never compares its hashes with an index.
    pub other_hashes: Vec<[u8; 32]>,
    pub claim: CountIndexClaim<'a>,
}

impl CountIndexGroup<'_> {
    /// Every served level-1 content hash of the group: `folded_hashes` and
    /// `other_hashes`, which are disjoint.
    pub fn served_hashes(&self) -> impl Iterator<Item = &[u8; 32]> {
        self.folded_hashes.iter().chain(&self.other_hashes)
    }

    /// Whether the group's served hashes and the hashes an index's OBJECTS
    /// section lists are the same set (ADR-5255 decision 4 (a)): order and
    /// repeats in `objects` are ignored. `false` is `stale`.
    pub fn served_set_equals_objects(&self, objects: &[[u8; 32]]) -> bool {
        let listed: BTreeSet<&[u8; 32]> = objects.iter().collect();
        listed.len() == self.folded_hashes.len() + self.other_hashes.len()
            && self.served_hashes().all(|h| listed.contains(h))
    }
}

/// Groups the level-1 entries `snapshot` serves by `(shard, ingest_hour)`,
/// with the unpruned folded set from `carriage`, and attaches each group's
/// claim. A reference is matched to its group by `(shard, ingest_hour)`
/// alone, so one whose `input_set_hash` names no served entry is still
/// returned with the group's hashes, for the reader to find `stale`. A
/// reference whose group serves no level-1 entry is returned by no group.
/// Level-0 entries are in no group. Groups are in `(shard, ingest_hour)`
/// order. A folded group can have no object inside the statement's window:
/// the resolve served its hour, not necessarily its event times.
///
/// The returned groups borrow the carriage's hashes and references; only the
/// snapshot's level-1 hashes outside the folded set are copied.
pub(crate) fn count_index_groups<'a>(
    carriage: &'a CountIndexCarriage,
    snapshot: &Snapshot,
) -> Vec<CountIndexGroup<'a>> {
    let mut others: BTreeMap<(u32, u32), Vec<[u8; 32]>> = BTreeMap::new();
    for segment in &snapshot.segments {
        if !matches!(segment.level, SegmentLevel::L1 { .. }) {
            continue;
        }
        let key = (segment.shard, segment.ingest_hour_bucket);
        if carriage
            .folded(key)
            .binary_search(&segment.content_hash)
            .is_err()
        {
            others.entry(key).or_default().push(segment.content_hash);
        }
    }
    let mut keys: Vec<(u32, u32)> = carriage.folded_l1.iter().map(|(k, _)| *k).collect();
    keys.extend(others.keys().copied());
    keys.sort_unstable();
    keys.dedup();
    keys.into_iter()
        .map(|(shard, ingest_hour)| {
            let mut other_hashes = others.remove(&(shard, ingest_hour)).unwrap_or_default();
            other_hashes.sort_unstable();
            other_hashes.dedup();
            let claim = if !carriage.collected(ingest_hour) {
                CountIndexClaim::NotCollected
            } else {
                match carriage.refs_for(shard, ingest_hour) {
                    [] => CountIndexClaim::Missing,
                    [only] => CountIndexClaim::Single(only),
                    several => CountIndexClaim::Overlapping(several),
                }
            };
            CountIndexGroup {
                shard,
                ingest_hour,
                folded_hashes: carriage.folded((shard, ingest_hour)),
                other_hashes,
                claim,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use super::*;
    use crate::snapshot::SegmentRef;

    fn index_ref(shard: u32, ingest_hour: u32, record: u8, blake3: u8) -> CountIndexCatalogRef {
        CountIndexCatalogRef {
            shard,
            ingest_hour,
            input_set_hash: vec![record; 32],
            kind: 1,
            container_version: 1,
            blake3: vec![blake3; 32],
            size: 4096,
        }
    }

    /// A carriage collected over hours `[0, 100]` from `parts` (each one
    /// header's references) and `l1` (tags of folded level-1 hashes).
    fn carriage(
        parts: &[&[CountIndexCatalogRef]],
        l1: &[((u32, u32), &[u8])],
    ) -> CountIndexCarriage {
        let mut builder = CountIndexCarriageBuilder::new(0, 100);
        for part in parts {
            builder.add_refs(part.iter());
        }
        for ((shard, hour), tags) in l1 {
            for tag in *tags {
                builder.add_l1(*shard, *hour, [*tag; 32]);
            }
        }
        builder.build()
    }

    fn segment(shard: u32, hour: u32, hash: u8, level: SegmentLevel) -> SegmentRef {
        SegmentRef {
            data_object_key: format!("seg-{shard}-{hour}-{hash}"),
            object_size: 1,
            min_event_ts_ns: 0,
            max_event_ts_ns: 1,
            ingest_hour_bucket: hour,
            sample_count: 1,
            series_count: 1,
            shard,
            content_hash: [hash; 32],
            writer_id: uuid::Uuid::nil(),
            writer_epoch: 0,
            writer_seq: 0,
            created_unix_ns: 0,
            level,
            segment_format_version: 3,
            declared_column_stats: Default::default(),
        }
    }

    fn l1() -> SegmentLevel {
        SegmentLevel::L1 {
            input_set_hash: [0; 32],
            part_index: 0,
        }
    }

    /// Two parts each carrying the same reference for one group: one claim,
    /// not an overlap.
    #[test]
    fn equal_refs_from_two_parts_are_one() {
        let r = index_ref(0, 10, 0xa, 0x1);
        let carriage = carriage(
            &[std::slice::from_ref(&r), std::slice::from_ref(&r)],
            &[((0, 10), &[2, 1, 2])],
        );
        assert_eq!(carriage.refs(), std::slice::from_ref(&r));
        let groups = count_index_groups(&carriage, &Snapshot::default());
        assert_eq!(
            groups,
            vec![CountIndexGroup {
                shard: 0,
                ingest_hour: 10,
                folded_hashes: &[[1; 32], [2; 32]],
                other_hashes: Vec::new(),
                claim: CountIndexClaim::Single(&r),
            }]
        );
    }

    /// Two different references for one group, from two parts or from one
    /// header, are an overlap; the first one is never taken alone.
    #[test]
    fn two_different_refs_overlap() {
        let a = index_ref(0, 10, 0xa, 0x1);
        let c = index_ref(0, 10, 0xc, 0x2);
        let same_record_other_index = index_ref(0, 10, 0xa, 0x3);
        for parts in [
            vec![vec![a.clone()], vec![c.clone()]],
            vec![vec![c.clone(), a.clone()]],
        ] {
            let parts: Vec<&[CountIndexCatalogRef]> = parts.iter().map(Vec::as_slice).collect();
            let carriage = carriage(&parts, &[((0, 10), &[1])]);
            let groups = count_index_groups(&carriage, &Snapshot::default());
            assert_eq!(groups.len(), 1);
            assert_eq!(
                groups[0].claim,
                CountIndexClaim::Overlapping(&[a.clone(), c.clone()])
            );
        }
        // One record, two different indexes from two parts.
        let carriage = carriage(
            &[
                std::slice::from_ref(&a),
                std::slice::from_ref(&same_record_other_index),
            ],
            &[((0, 10), &[1])],
        );
        let groups = count_index_groups(&carriage, &Snapshot::default());
        assert_eq!(
            groups[0].claim,
            CountIndexClaim::Overlapping(&[a, same_record_other_index])
        );
    }

    /// A group with no reference is `Missing`; a reference for another shard
    /// of the same hour does not claim it; level-0 segments join no group; a
    /// level-1 segment from outside the parts joins its group as another
    /// hash, and one the parts already hold is not repeated; a reference whose
    /// group serves nothing is in no group.
    #[test]
    fn groups_key_on_shard_and_hour() {
        let r1 = index_ref(1, 10, 0xa, 0x1);
        let orphan = index_ref(2, 10, 0xb, 0x2);
        let carriage = carriage(
            &[&[r1.clone(), orphan]],
            &[((0, 10), &[1]), ((1, 10), &[2])],
        );
        let snapshot = Snapshot {
            segments: vec![
                segment(0, 10, 9, SegmentLevel::L0),
                segment(1, 10, 3, l1()),
                segment(1, 10, 2, l1()),
                segment(0, 12, 4, l1()),
            ],
            ..Snapshot::default()
        };
        let groups = count_index_groups(&carriage, &snapshot);
        assert_eq!(
            groups,
            vec![
                CountIndexGroup {
                    shard: 0,
                    ingest_hour: 10,
                    folded_hashes: &[[1; 32]],
                    other_hashes: Vec::new(),
                    claim: CountIndexClaim::Missing,
                },
                CountIndexGroup {
                    shard: 0,
                    ingest_hour: 12,
                    folded_hashes: &[],
                    other_hashes: vec![[4; 32]],
                    claim: CountIndexClaim::Missing,
                },
                CountIndexGroup {
                    shard: 1,
                    ingest_hour: 10,
                    folded_hashes: &[[2; 32]],
                    other_hashes: vec![[3; 32]],
                    claim: CountIndexClaim::Single(&r1),
                },
            ]
        );
    }

    /// A reference naming a record no served entry comes from still claims
    /// its (shard, hour) group, so the reader can classify it as stale.
    #[test]
    fn ref_for_unserved_record_still_claims_its_group() {
        let r = index_ref(0, 10, 0xee, 0x1);
        let carriage = carriage(&[std::slice::from_ref(&r)], &[((0, 10), &[1])]);
        let groups = count_index_groups(&carriage, &Snapshot::default());
        assert_eq!(groups[0].claim, CountIndexClaim::Single(&r));
        assert_eq!(groups[0].folded_hashes, &[[1; 32]]);
    }

    /// The default carriage, and a collected one asked about an hour outside
    /// its range or a retired hour, answer `NotCollected`, never `Missing`;
    /// a retired hour's references and hashes are not kept.
    #[test]
    fn uncollected_hours_are_not_collected_not_missing() {
        let snapshot = Snapshot {
            segments: vec![segment(0, 10, 1, l1())],
            ..Snapshot::default()
        };
        let empty = CountIndexCarriage::default();
        let groups = count_index_groups(&empty, &snapshot);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].claim, CountIndexClaim::NotCollected);
        assert_eq!(groups[0].other_hashes, vec![[1; 32]]);
        assert_eq!(empty.heap_bytes(), 0);

        let mut builder = CountIndexCarriageBuilder::new(5, 9);
        builder.add_refs([&index_ref(0, 7, 0xa, 0x1), &index_ref(0, 8, 0xb, 0x2)]);
        builder.add_l1(0, 7, [7; 32]);
        builder.add_l1(0, 8, [8; 32]);
        builder.retire(&[8, 20]);
        assert!(builder.collects(7) && !builder.collects(8) && !builder.collects(10));
        let carriage = builder.build();
        assert_eq!(carriage.refs(), &[index_ref(0, 7, 0xa, 0x1)]);
        let snapshot = Snapshot {
            segments: vec![
                segment(0, 7, 7, l1()),
                segment(0, 8, 8, l1()),
                segment(0, 10, 1, l1()),
            ],
            ..Snapshot::default()
        };
        let claims: Vec<_> = count_index_groups(&carriage, &snapshot)
            .into_iter()
            .map(|g| (g.ingest_hour, g.claim))
            .collect();
        let r7 = index_ref(0, 7, 0xa, 0x1);
        assert_eq!(
            claims,
            vec![
                (7, CountIndexClaim::Single(&r7)),
                (8, CountIndexClaim::NotCollected),
                (10, CountIndexClaim::NotCollected),
            ]
        );
    }

    /// `heap_bytes` is every buffer's allocation: the references and their
    /// two byte vectors, the group vector and each group's hashes, and the
    /// retired hours.
    #[test]
    fn heap_bytes_is_the_exact_allocation() {
        let mut builder = CountIndexCarriageBuilder::new(0, 100);
        builder.add_refs([&index_ref(0, 10, 0xa, 0x1), &index_ref(0, 10, 0xa, 0x1)]);
        builder.add_l1(0, 10, [1; 32]);
        builder.add_l1(0, 10, [2; 32]);
        builder.add_l1(0, 10, [1; 32]);
        builder.add_l1(1, 11, [3; 32]);
        builder.retire(&[50, 60]);
        let carriage = builder.build();
        let expected = std::mem::size_of::<CountIndexCatalogRef>()
            + 32
            + 32
            + 2 * std::mem::size_of::<FoldedGroup>()
            + 3 * 32
            + 2 * 4;
        assert_eq!(carriage.heap_bytes(), expected);
    }

    #[test]
    fn served_set_equals_objects_is_a_set_comparison() {
        let (a, b, c) = ([1; 32], [2; 32], [3; 32]);
        let folded = [a];
        let group = CountIndexGroup {
            shard: 0,
            ingest_hour: 0,
            folded_hashes: &folded,
            other_hashes: vec![b],
            claim: CountIndexClaim::Missing,
        };
        assert!(group.served_set_equals_objects(&[b, a]));
        assert!(group.served_set_equals_objects(&[a, b, a]));
        assert!(
            !group.served_set_equals_objects(&[a]),
            "served object unlisted"
        );
        assert!(
            !group.served_set_equals_objects(&[a, b, c]),
            "listed object not served"
        );
        assert!(!group.served_set_equals_objects(&[a, c]));
        let empty = CountIndexGroup {
            folded_hashes: &[],
            other_hashes: Vec::new(),
            ..group
        };
        assert!(empty.served_set_equals_objects(&[]));
    }
}
