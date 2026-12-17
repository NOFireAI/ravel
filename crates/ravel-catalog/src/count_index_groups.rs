//! Count-index references in a resolved snapshot (ADR-5255 decisions 4, 5
//! and 9, steps 1 and 2): what the `.csnap` parts a resolve read say about
//! each (shard, ingest hour) group of served level-1 entries, and the set
//! comparison the index reader decides `stale` with.

use std::collections::{BTreeMap, BTreeSet};

use ravel_proto::catalog::v1::CountIndexCatalogRef;

use crate::snapshot::{SegmentLevel, Snapshot};

/// What the folded parts one resolve read carry for the count-index reader,
/// restricted to the ingest hours the resolve served from those parts.
/// Hours a part's HEAD ref lists in `retired_hours` contribute nothing.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CountIndexCarriage {
    /// The parts' `count_indexes`, equal references once, sorted as a part
    /// header sorts them: `(ingest_hour, shard, input_set_hash)`, then the
    /// remaining fields.
    pub refs: Vec<CountIndexCatalogRef>,
    /// The content hash of every served level-1 entry of those parts, by
    /// `(shard, ingest_hour)`, before any event-time or name pruning.
    pub folded_l1: BTreeMap<(u32, u32), BTreeSet<[u8; 32]>>,
}

impl CountIndexCarriage {
    /// Adds `refs` (one part's header list), keeping equal references once.
    pub(crate) fn add_refs<'a>(
        &mut self,
        refs: impl IntoIterator<Item = &'a CountIndexCatalogRef>,
    ) {
        self.refs.extend(refs.into_iter().cloned());
        self.refs.sort_by(|a, b| ref_order(a).cmp(&ref_order(b)));
        self.refs.dedup();
    }

    /// The bytes this carriage holds, for the memory charge of the
    /// [`crate::SnapshotParts`] that carries it.
    pub(crate) fn heap_bytes(&self) -> usize {
        let refs: usize = self
            .refs
            .iter()
            .map(|r| {
                std::mem::size_of::<CountIndexCatalogRef>()
                    + r.input_set_hash.len()
                    + r.blake3.len()
            })
            .sum();
        let groups: usize = self
            .folded_l1
            .values()
            .map(|hashes| {
                std::mem::size_of::<((u32, u32), BTreeSet<[u8; 32]>)>() + 32 * hashes.len()
            })
            .sum();
        refs + groups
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
#[derive(Debug, Clone, PartialEq)]
pub enum CountIndexClaim {
    /// Exactly one reference, from one part or equal copies from several.
    Single(CountIndexCatalogRef),
    /// No part names a reference for the group: the reader counts it
    /// `missing` and scans.
    Missing,
    /// Two or more different references name the group, whether one part
    /// header holds them or several parts do: the reader counts it
    /// `overlapping` and scans.
    Overlapping(Vec<CountIndexCatalogRef>),
}

/// One (shard, ingest hour) group of served level-1 entries and the index
/// that claims it.
#[derive(Debug, Clone, PartialEq)]
pub struct CountIndexGroup {
    pub shard: u32,
    pub ingest_hour: u32,
    /// The content hashes of every level-1 object the snapshot serves for the
    /// group, sorted and distinct. For a group the parts hold, this is the
    /// set before the resolve's event-time window or name filter pruned it,
    /// as decision 4 (a) compares; a level-1 segment the snapshot holds from
    /// another source (a listed or token-resolved record) is added to it.
    pub served_hashes: Vec<[u8; 32]>,
    pub claim: CountIndexClaim,
}

/// Groups the level-1 entries `snapshot` serves by `(shard, ingest_hour)`,
/// with the unpruned folded set from `carriage`, and attaches each group's
/// claim. A reference is matched to its group by `(shard, ingest_hour)`
/// alone, so one whose `input_set_hash` names no served entry is still
/// returned with the group's hashes, for the reader to find `stale`. A
/// reference whose group serves no level-1 entry is returned by no group.
/// Level-0 entries are in no group. Groups are in `(shard, ingest_hour)`
/// order. A group the parts hold can have no object inside the statement's
/// window: the resolve served its hour, not necessarily its event times.
pub fn count_index_groups(
    carriage: &CountIndexCarriage,
    snapshot: &Snapshot,
) -> Vec<CountIndexGroup> {
    let mut hashes = carriage.folded_l1.clone();
    for segment in &snapshot.segments {
        if matches!(segment.level, SegmentLevel::L1 { .. }) {
            hashes
                .entry((segment.shard, segment.ingest_hour_bucket))
                .or_default()
                .insert(segment.content_hash);
        }
    }
    let mut refs: BTreeMap<(u32, u32), Vec<&CountIndexCatalogRef>> = BTreeMap::new();
    for r in &carriage.refs {
        let claimed = refs.entry((r.shard, r.ingest_hour)).or_default();
        if !claimed.contains(&r) {
            claimed.push(r);
        }
    }
    hashes
        .into_iter()
        .map(|((shard, ingest_hour), served)| {
            let claim = match refs.remove(&(shard, ingest_hour)).as_deref() {
                None | Some([]) => CountIndexClaim::Missing,
                Some([only]) => CountIndexClaim::Single((*only).clone()),
                Some(several) => {
                    CountIndexClaim::Overlapping(several.iter().map(|r| (*r).clone()).collect())
                }
            };
            CountIndexGroup {
                shard,
                ingest_hour,
                served_hashes: served.into_iter().collect(),
                claim,
            }
        })
        .collect()
}

/// Whether the served level-1 content hashes of a group and the hashes an
/// index's OBJECTS section lists are the same set (ADR-5255 decision 4 (a)):
/// order and repeats are ignored. `false` is `stale`.
pub fn served_set_equals_objects(served: &[[u8; 32]], objects: &[[u8; 32]]) -> bool {
    served.iter().collect::<BTreeSet<_>>() == objects.iter().collect::<BTreeSet<_>>()
}

#[cfg(test)]
mod tests {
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

    fn folded(groups: &[((u32, u32), &[u8])]) -> BTreeMap<(u32, u32), BTreeSet<[u8; 32]>> {
        groups
            .iter()
            .map(|(group, tags)| (*group, tags.iter().map(|t| [*t; 32]).collect()))
            .collect()
    }

    fn carriage(
        parts: &[&[CountIndexCatalogRef]],
        l1: &[((u32, u32), &[u8])],
    ) -> CountIndexCarriage {
        let mut carriage = CountIndexCarriage {
            refs: Vec::new(),
            folded_l1: folded(l1),
        };
        for part in parts {
            carriage.add_refs(part.iter());
        }
        carriage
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
            &[((0, 10), &[1, 2])],
        );
        assert_eq!(carriage.refs, vec![r.clone()]);
        let groups = count_index_groups(&carriage, &Snapshot::default());
        assert_eq!(
            groups,
            vec![CountIndexGroup {
                shard: 0,
                ingest_hour: 10,
                served_hashes: vec![[1; 32], [2; 32]],
                claim: CountIndexClaim::Single(r),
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
            vec![vec![a.clone(), c.clone()]],
        ] {
            let parts: Vec<&[CountIndexCatalogRef]> = parts.iter().map(Vec::as_slice).collect();
            let groups =
                count_index_groups(&carriage(&parts, &[((0, 10), &[1])]), &Snapshot::default());
            assert_eq!(groups.len(), 1);
            assert_eq!(
                groups[0].claim,
                CountIndexClaim::Overlapping(vec![a.clone(), c.clone()])
            );
        }
        // One record, two different indexes from two parts.
        let groups = count_index_groups(
            &carriage(
                &[
                    std::slice::from_ref(&a),
                    std::slice::from_ref(&same_record_other_index),
                ],
                &[((0, 10), &[1])],
            ),
            &Snapshot::default(),
        );
        assert_eq!(
            groups[0].claim,
            CountIndexClaim::Overlapping(vec![a, same_record_other_index])
        );
    }

    /// A group with no reference is `Missing`; a reference for another shard
    /// of the same hour does not claim it; level-0 segments join no group; a
    /// level-1 segment from outside the parts joins its group's hashes; a
    /// reference whose group serves nothing is in no group.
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
                    served_hashes: vec![[1; 32]],
                    claim: CountIndexClaim::Missing,
                },
                CountIndexGroup {
                    shard: 0,
                    ingest_hour: 12,
                    served_hashes: vec![[4; 32]],
                    claim: CountIndexClaim::Missing,
                },
                CountIndexGroup {
                    shard: 1,
                    ingest_hour: 10,
                    served_hashes: vec![[2; 32], [3; 32]],
                    claim: CountIndexClaim::Single(r1),
                },
            ]
        );
    }

    /// A reference naming a record no served entry comes from still claims
    /// its (shard, hour) group, so the reader can classify it as stale.
    #[test]
    fn ref_for_unserved_record_still_claims_its_group() {
        let r = index_ref(0, 10, 0xee, 0x1);
        let groups = count_index_groups(
            &carriage(&[std::slice::from_ref(&r)], &[((0, 10), &[1])]),
            &Snapshot::default(),
        );
        assert_eq!(groups[0].claim, CountIndexClaim::Single(r));
        assert_eq!(groups[0].served_hashes, vec![[1; 32]]);
    }

    #[test]
    fn served_set_equals_objects_is_a_set_comparison() {
        let (a, b, c) = ([1; 32], [2; 32], [3; 32]);
        assert!(served_set_equals_objects(&[a, b], &[b, a]));
        assert!(served_set_equals_objects(&[a, b], &[a, b, a]));
        assert!(served_set_equals_objects(&[], &[]));
        assert!(
            !served_set_equals_objects(&[a, b], &[a]),
            "served object unlisted"
        );
        assert!(
            !served_set_equals_objects(&[a], &[a, b]),
            "listed object not served"
        );
        assert!(!served_set_equals_objects(&[a, b], &[a, c]));
    }
}
