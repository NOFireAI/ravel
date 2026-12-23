//! The commit records of units admission deferred after reading them (issue
//! #5446), kept in memory for each unit's next attempt.
//!
//! A commit record is written once under a key built from its writer identity,
//! so the record read for a key stays that key's record for as long as the key
//! exists. What changes between two attempts is the set of keys, and the
//! planning LIST each attempt makes shows it. So [`KeptRecords::take`] hands
//! records back only for exactly the planning commit keys they were read for.

use std::collections::VecDeque;

use prost::Message;

use crate::bucket::Bucket;
use crate::read::InputRecord;

/// The most buckets whose records are kept at once.
pub(crate) const MAX_KEPT_ENTRIES: usize = 4;

/// The most bytes of records kept at once, over every bucket, as
/// [`kept_bytes`] counts them.
pub(crate) const MAX_KEPT_BYTES: usize = 64 << 20;

/// What `records` count against [`MAX_KEPT_BYTES`]: the sum over them of the
/// commit key's length and the record's [`Message::encoded_len`]. An estimate
/// of their heap, not a measurement: the decoded structs, the allocator's
/// rounding and the entry's list of planning commit keys are left out.
pub(crate) fn kept_bytes(records: &[InputRecord]) -> usize {
    records.iter().fold(0usize, |sum, r| {
        sum.saturating_add(r.commit_key.len())
            .saturating_add(r.record.encoded_len())
    })
}

struct KeptEntry {
    bucket: Bucket,
    planning_keys: Vec<String>,
    records: Vec<InputRecord>,
    bytes: usize,
}

/// At most one entry per bucket, oldest first, within [`MAX_KEPT_ENTRIES`] and
/// [`MAX_KEPT_BYTES`].
#[derive(Default)]
pub(crate) struct KeptRecords {
    entries: VecDeque<KeptEntry>,
}

impl std::fmt::Debug for KeptRecords {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptRecords")
            .field("entries", &self.entries.len())
            .field("bytes", &self.bytes())
            .finish()
    }
}

impl KeptRecords {
    fn bytes(&self) -> usize {
        self.entries.iter().map(|e| e.bytes).sum()
    }

    /// Remove `bucket`'s entry and return its records when they were read for
    /// exactly `planning_keys`, in that order. An entry read for any other
    /// keys is dropped, so a caller handed `None` reads the store with nothing
    /// of the bucket left here.
    pub(crate) fn take(
        &mut self,
        bucket: &Bucket,
        planning_keys: &[String],
    ) -> Option<Vec<InputRecord>> {
        let at = self.entries.iter().position(|e| e.bucket == *bucket)?;
        let entry = self.entries.remove(at)?;
        (entry.planning_keys == planning_keys).then_some(entry.records)
    }

    /// Keep `records`, read for `planning_keys`, as `bucket`'s only entry,
    /// evicting the oldest entries until it fits, and return how many records
    /// were kept: 0 when they alone pass [`MAX_KEPT_BYTES`].
    pub(crate) fn keep(
        &mut self,
        bucket: &Bucket,
        planning_keys: Vec<String>,
        records: Vec<InputRecord>,
    ) -> usize {
        self.entries.retain(|e| e.bucket != *bucket);
        let bytes = kept_bytes(&records);
        if bytes > MAX_KEPT_BYTES {
            return 0;
        }
        while self.entries.len() >= MAX_KEPT_ENTRIES
            || self.bytes().saturating_add(bytes) > MAX_KEPT_BYTES
        {
            if self.entries.pop_front().is_none() {
                break;
            }
        }
        let kept = records.len();
        self.entries.push_back(KeptEntry {
            bucket: *bucket,
            planning_keys,
            records,
            bytes,
        });
        kept
    }

    /// The entries held and the bytes they count.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, usize) {
        (self.entries.len(), self.bytes())
    }

    /// The buckets held, oldest first.
    #[cfg(test)]
    pub(crate) fn buckets(&self) -> Vec<Bucket> {
        self.entries.iter().map(|e| e.bucket).collect()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use ravel_proto::commit::v1::CommitRecord;
    use ravel_types::{Signal, TenantId};

    use super::*;

    const MIB: usize = 1 << 20;

    fn bucket(shard: u32) -> Bucket {
        Bucket::new(TenantId::new("kept").hash(), Signal::Logs, shard, 495_000)
    }

    /// One record that counts exactly `bytes`: an empty record encodes to
    /// nothing, so the key is all of it.
    fn sized(bytes: usize) -> Vec<InputRecord> {
        let record = CommitRecord::default();
        assert_eq!(record.encoded_len(), 0);
        vec![InputRecord {
            commit_key: "k".repeat(bytes),
            record,
        }]
    }

    fn keys(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    fn shards(kept: &KeptRecords) -> Vec<u32> {
        kept.buckets().iter().map(|b| b.shard).collect()
    }

    /// A record counts its key's length plus its encoded length.
    #[test]
    fn a_record_counts_its_key_and_its_encoded_length() {
        let record = CommitRecord {
            writer_id: "w".repeat(36),
            ..CommitRecord::default()
        };
        // A tag byte, a length byte and the 36 bytes of the string.
        assert_eq!(record.encoded_len(), 38);
        let one = InputRecord {
            commit_key: "k".repeat(100),
            record,
        };
        assert_eq!(kept_bytes(&[one.clone(), one]), 2 * (100 + 38));
    }

    /// A fifth bucket evicts the oldest of four, and only it.
    #[test]
    fn a_fifth_entry_evicts_the_oldest_of_four() {
        assert_eq!(MAX_KEPT_ENTRIES, 4);
        let mut kept = KeptRecords::default();
        for shard in 1..=4 {
            assert_eq!(kept.keep(&bucket(shard), keys(&["a"]), sized(10)), 1);
            assert_eq!(kept.held(), (shard as usize, 10 * shard as usize));
        }
        assert_eq!(kept.keep(&bucket(5), keys(&["a"]), sized(10)), 1);
        assert_eq!(kept.held(), (4, 40));
        assert_eq!(shards(&kept), [2, 3, 4, 5]);
    }

    /// Entries that together pass the byte bound evict the oldest, as many as
    /// it takes and no more; a set exactly at the bound stands.
    #[test]
    fn entries_past_the_byte_bound_evict_the_oldest_first() {
        assert_eq!(MAX_KEPT_BYTES, 64 * MIB);
        let mut kept = KeptRecords::default();
        for (shard, mib) in [(1, 24), (2, 16), (3, 24)] {
            assert_eq!(kept.keep(&bucket(shard), keys(&["a"]), sized(mib * MIB)), 1);
        }
        assert_eq!(kept.held(), (3, 64 * MIB), "exactly at the bound");

        assert_eq!(kept.keep(&bucket(4), keys(&["a"]), sized(1)), 1);
        assert_eq!(kept.held(), (3, 40 * MIB + 1), "one eviction is enough");
        assert_eq!(shards(&kept), [2, 3, 4]);

        assert_eq!(kept.keep(&bucket(5), keys(&["a"]), sized(60 * MIB)), 1);
        assert_eq!(kept.held(), (2, 60 * MIB + 1), "two evictions are needed");
        assert_eq!(shards(&kept), [4, 5]);
    }

    /// An entry that alone passes the byte bound is not kept and evicts no
    /// other bucket's; one exactly at the bound is kept.
    #[test]
    fn an_entry_larger_than_the_byte_bound_is_not_kept() {
        let mut kept = KeptRecords::default();
        kept.keep(&bucket(1), keys(&["a"]), sized(10));
        let too_large = sized(MAX_KEPT_BYTES + 1);
        assert_eq!(kept.keep(&bucket(2), keys(&["a"]), too_large), 0);
        assert_eq!(kept.held(), (1, 10));
        assert_eq!(shards(&kept), [1]);

        assert_eq!(
            kept.keep(&bucket(2), keys(&["a"]), sized(MAX_KEPT_BYTES)),
            1
        );
        assert_eq!(kept.held(), (1, MAX_KEPT_BYTES));
        assert_eq!(shards(&kept), [2]);
    }

    /// Records come back for exactly the keys they were read for, in order,
    /// and once. Any other keys drop the entry, and another bucket's entry is
    /// left alone.
    #[test]
    fn records_are_taken_once_and_only_for_the_same_keys() {
        for other in [
            keys(&["a", "b", "c"]),
            keys(&["a"]),
            keys(&["a", "c"]),
            keys(&["b", "a"]),
            keys(&[]),
        ] {
            let mut kept = KeptRecords::default();
            kept.keep(&bucket(1), keys(&["a", "b"]), sized(10));
            kept.keep(&bucket(2), keys(&["a", "b"]), sized(20));
            assert!(kept.take(&bucket(1), &other).is_none(), "{other:?}");
            assert_eq!(kept.held(), (1, 20), "{other:?}: the entry is dropped");
            assert!(kept.take(&bucket(1), &keys(&["a", "b"])).is_none());
            let taken = kept.take(&bucket(2), &keys(&["a", "b"])).expect("kept");
            assert_eq!(taken.len(), 1);
            assert_eq!(taken[0].commit_key.len(), 20);
            assert_eq!(kept.held(), (0, 0));
        }
    }

    /// Keeping a bucket again replaces its entry.
    #[test]
    fn a_bucket_has_at_most_one_entry() {
        let mut kept = KeptRecords::default();
        kept.keep(&bucket(1), keys(&["a"]), sized(10));
        kept.keep(&bucket(1), keys(&["b"]), sized(30));
        assert_eq!(kept.held(), (1, 30));
        assert!(kept.take(&bucket(1), &keys(&["b"])).is_some());
    }
}
