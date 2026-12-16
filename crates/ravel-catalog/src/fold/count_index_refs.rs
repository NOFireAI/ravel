//! The fold's copy of each live record's count-index reference (ADR-5255
//! decision 5), keyed by the record's bucket and `input_set_hash`, which a
//! level-1 entry carries in its `writer_id` slot.

use std::collections::BTreeMap;

use ravel_proto::catalog::v1::{CountIndexCatalogRef, SnapshotEntry};
use ravel_proto::commit::v1::CountIndexRef;

/// `(shard, ingest_hour, input_set_hash)` of a compaction or rewrite record.
type RecordId = (u32, u32, Vec<u8>);

/// References gathered by one fold attempt: carried from the previous parts'
/// headers, then replaced by what each live record the fold classifies
/// carries. A part takes only the references of the records its own level-1
/// entries come from, so a superseded, retired or erased record's reference
/// leaves the catalog with its entries.
#[derive(Debug, Default)]
pub(crate) struct CountIndexRefs {
    by_record: BTreeMap<RecordId, CountIndexCatalogRef>,
}

impl CountIndexRefs {
    /// Carry the references a previous part's header holds.
    pub(crate) fn carry(&mut self, refs: Vec<CountIndexCatalogRef>) {
        for r in refs {
            self.by_record
                .insert((r.shard, r.ingest_hour, r.input_set_hash.clone()), r);
        }
    }

    /// Record what a live record the fold classified carries in field 12:
    /// its reference, or none, which drops any carried one for that record.
    pub(crate) fn observe(
        &mut self,
        shard: u32,
        ingest_hour: u32,
        input_set_hash: &[u8],
        index: Option<&CountIndexRef>,
    ) {
        let id = (shard, ingest_hour, input_set_hash.to_vec());
        match index {
            Some(index) => {
                self.by_record.insert(
                    id,
                    CountIndexCatalogRef {
                        shard,
                        ingest_hour,
                        input_set_hash: input_set_hash.to_vec(),
                        kind: index.kind,
                        container_version: index.container_version,
                        blake3: index.blake3.clone(),
                        size: index.size,
                    },
                );
            }
            None => {
                self.by_record.remove(&id);
            }
        }
    }

    /// The references of the records `entries` holds a level-1 entry of, one
    /// per record, in entry order. `entries` is sorted by (hour, shard,
    /// writer_id, ...), so a record's entries are adjacent and the result is
    /// sorted by (ingest_hour, shard, input_set_hash).
    pub(crate) fn for_entries(&self, entries: &[SnapshotEntry]) -> Vec<CountIndexCatalogRef> {
        let mut out: Vec<CountIndexCatalogRef> = Vec::new();
        for entry in entries.iter().filter(|e| e.level == 1) {
            let same_as_last = out.last().is_some_and(|r| {
                r.shard == entry.shard
                    && r.ingest_hour == entry.ingest_hour_bucket
                    && r.input_set_hash == entry.writer_id
            });
            if same_as_last {
                continue;
            }
            let id = (
                entry.shard,
                entry.ingest_hour_bucket,
                entry.writer_id.clone(),
            );
            if let Some(r) = self.by_record.get(&id) {
                out.push(r.clone());
            }
        }
        out
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn l1(shard: u32, hour: u32, hash: u8, part: u64) -> SnapshotEntry {
        SnapshotEntry {
            level: 1,
            shard,
            ingest_hour_bucket: hour,
            writer_id: vec![hash; 32],
            writer_epoch: part,
            ..SnapshotEntry::default()
        }
    }

    fn index(tag: u8) -> CountIndexRef {
        CountIndexRef {
            kind: 1,
            container_version: 1,
            blake3: vec![tag; 32],
            size: u64::from(tag),
        }
    }

    /// Two records share bucket (shard 0, hour 10), so a map keyed by bucket
    /// instead of by record keeps one of their references and fails here; so
    /// does one that hands a record's entries the reference of a record
    /// observed later in the same bucket (0xab, which has no entries here).
    #[test]
    fn one_ref_per_record_in_entry_order_and_only_for_present_records() {
        let mut refs = CountIndexRefs::default();
        refs.observe(0, 10, &[0xaa; 32], Some(&index(1)));
        refs.observe(0, 10, &[0xa0; 32], Some(&index(5)));
        refs.observe(1, 10, &[0xbb; 32], Some(&index(2)));
        refs.observe(0, 11, &[0xcc; 32], Some(&index(3)));
        // A record with no entries in the part contributes nothing, in its
        // own bucket or in one a present record shares.
        refs.observe(0, 12, &[0xdd; 32], Some(&index(4)));
        refs.observe(0, 10, &[0xab; 32], Some(&index(6)));
        let entries = [
            l1(0, 10, 0xa0, 0),
            l1(0, 10, 0xaa, 0),
            l1(0, 10, 0xaa, 1),
            l1(1, 10, 0xbb, 0),
            SnapshotEntry {
                level: 0,
                ..l1(1, 10, 0xee, 0)
            },
            l1(0, 11, 0xcc, 0),
        ];
        let got = refs.for_entries(&entries);
        let tags: Vec<(u32, u32, u8, u8)> = got
            .iter()
            .map(|r| (r.ingest_hour, r.shard, r.input_set_hash[0], r.blake3[0]))
            .collect();
        assert_eq!(
            tags,
            vec![
                (10, 0, 0xa0, 5),
                (10, 0, 0xaa, 1),
                (10, 1, 0xbb, 2),
                (11, 0, 0xcc, 3)
            ]
        );
    }

    #[test]
    fn a_live_record_without_field_12_drops_a_carried_ref() {
        let mut refs = CountIndexRefs::default();
        refs.carry(vec![CountIndexCatalogRef {
            shard: 0,
            ingest_hour: 10,
            input_set_hash: vec![0xaa; 32],
            kind: 1,
            container_version: 1,
            blake3: vec![9; 32],
            size: 9,
        }]);
        assert_eq!(refs.for_entries(&[l1(0, 10, 0xaa, 0)]).len(), 1);
        refs.observe(0, 10, &[0xaa; 32], None);
        assert!(refs.for_entries(&[l1(0, 10, 0xaa, 0)]).is_empty());
    }
}
