//! The commit records units held when admission deferred them (issue #5446),
//! kept in memory for each unit's next attempt.
//!
//! A commit record is written once under a key built from its writer identity,
//! so the record read for a key stays that key's record for as long as the key
//! exists. What changes between two attempts is the set of keys, and the
//! planning LIST each attempt makes shows it. So [`KeptRecords::take`] hands
//! records back only for exactly the planning commit keys they were kept for.
//!
//! An attempt that took its records and is deferred again keeps them again, as
//! the newest entry. [`MAX_KEPT_ENTRIES`] and [`MAX_KEPT_BYTES`], with the
//! oldest entry evicted first, are the only limit on an entry's life: neither
//! its age nor how often it was reused ends it, and one whose bucket is never
//! attempted again stays until it is evicted. This memory is outside the grant
//! admission gives a unit that runs.

use std::collections::VecDeque;

use crate::bucket::Bucket;
use crate::read::InputRecord;

/// The most buckets whose records are kept at once.
pub(crate) const MAX_KEPT_ENTRIES: usize = 4;

/// The most bytes kept at once, over every bucket: a bound on the estimate of
/// heap [`kept_bytes`] makes, not on resident memory.
pub(crate) const MAX_KEPT_BYTES: usize = 64 << 20;

/// What an entry of `records` kept for `planning_keys` counts against
/// [`MAX_KEPT_BYTES`]: the heap the two vectors own as decoded. That is each
/// vector's capacity times its element's struct size, plus the capacity of
/// every string and byte field, down to the declared-column statistics. The
/// allocator's rounding and headers are left out, which makes this an
/// estimate.
pub(crate) fn kept_bytes(planning_keys: &Vec<String>, records: &Vec<InputRecord>) -> usize {
    let keys: usize = planning_keys.iter().map(String::capacity).sum();
    let owned: usize = records.iter().map(record_heap_bytes).sum();
    vec_bytes(planning_keys) + keys + vec_bytes(records) + owned
}

/// The heap `input` owns beyond its own struct.
fn record_heap_bytes(input: &InputRecord) -> usize {
    let record = &input.record;
    let stats: usize = record
        .declared_column_stats
        .iter()
        .map(|s| s.name.capacity() + s.sum_wide.capacity())
        .sum();
    input.commit_key.capacity()
        + record.tenant_hash.capacity()
        + record.writer_id.capacity()
        + record.object_key.capacity()
        + record.content_hash.capacity()
        + vec_bytes(&record.declared_column_stats)
        + stats
}

/// The buffer `items` owns, spare capacity included.
fn vec_bytes<T>(items: &Vec<T>) -> usize {
    items.capacity() * std::mem::size_of::<T>()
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

    /// Remove `bucket`'s entry and return its records when they were kept for
    /// exactly `planning_keys`, in that order. An entry kept for any other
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

    /// Keep `records`, those of `planning_keys`, as `bucket`'s only entry,
    /// evicting the oldest entries until it fits, and return how many records
    /// were kept: 0 when they alone pass [`MAX_KEPT_BYTES`].
    pub(crate) fn keep(
        &mut self,
        bucket: &Bucket,
        planning_keys: Vec<String>,
        records: Vec<InputRecord>,
    ) -> usize {
        self.entries.retain(|e| e.bucket != *bucket);
        let bytes = kept_bytes(&planning_keys, &records);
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
    use std::mem::size_of;

    use prost::Message;
    use ravel_proto::commit::v1::{CommitRecord, DeclaredColumnMinMax};
    use ravel_types::{Signal, TenantId};

    use super::*;

    const KIB: usize = 1 << 10;
    const MIB: usize = 1 << 20;

    fn bucket(shard: u32) -> Bucket {
        Bucket::new(TenantId::new("kept").hash(), Signal::Logs, shard, 495_000)
    }

    /// One record that, kept for the keys `names`, counts exactly `bytes`: the
    /// commit key is as long as the structs and `names` leave.
    fn sized(names: &[&str], bytes: usize) -> Vec<InputRecord> {
        let names: usize = names.iter().map(|n| size_of::<String>() + n.len()).sum();
        vec![InputRecord {
            commit_key: "k".repeat(bytes - size_of::<InputRecord>() - names),
            record: CommitRecord::default(),
        }]
    }

    fn keys(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    /// Keep an entry of one record that counts exactly `bytes`.
    fn keep(kept: &mut KeptRecords, shard: u32, names: &[&str], bytes: usize) -> usize {
        kept.keep(&bucket(shard), keys(names), sized(names, bytes))
    }

    /// One record with `stats` declared-column statistics, all empty.
    fn with_stats(stats: usize) -> Vec<InputRecord> {
        vec![InputRecord {
            commit_key: String::new(),
            record: CommitRecord {
                declared_column_stats: vec![DeclaredColumnMinMax::default(); stats],
                ..CommitRecord::default()
            },
        }]
    }

    fn shards(kept: &KeptRecords) -> Vec<u32> {
        kept.buckets().iter().map(|b| b.shard).collect()
    }

    /// An entry counts every struct it holds and every byte its strings and
    /// vectors own, at their capacity and not their length.
    #[test]
    fn an_entry_counts_its_structs_and_the_capacity_they_own() {
        let mut commit_key = String::with_capacity(200);
        commit_key.push_str(&"k".repeat(100));
        let mut stats = Vec::with_capacity(4);
        stats.push(DeclaredColumnMinMax {
            name: "n".repeat(10),
            sum_wide: vec![0; 16],
            ..DeclaredColumnMinMax::default()
        });
        let record = CommitRecord {
            tenant_hash: vec![0; 16],
            writer_id: "w".repeat(36),
            object_key: "o".repeat(150),
            content_hash: vec![0; 32],
            declared_column_stats: stats,
            ..CommitRecord::default()
        };
        let mut records = Vec::with_capacity(3);
        records.push(InputRecord { commit_key, record });

        let planning_keys = 2 * size_of::<String>() + 1 + 2;
        let owned = 200 + 16 + 36 + 150 + 32 + (10 + 16);
        assert_eq!(
            kept_bytes(&keys(&["a", "bb"]), &records),
            planning_keys
                + 3 * size_of::<InputRecord>()
                + owned
                + 4 * size_of::<DeclaredColumnMinMax>()
        );
    }

    /// Statistics that encode to a few bytes each count as the structs they
    /// decode to: an entry past the bound only by them is not kept, and two
    /// that pass it together do not stand together.
    ///
    /// Fails against a size taken from the encoded length.
    #[test]
    fn decoded_statistics_count_against_the_byte_bound() {
        let at_bound = MAX_KEPT_BYTES / size_of::<DeclaredColumnMinMax>();
        let past = with_stats(at_bound + 1);
        let encoded = past[0].record.encoded_len();
        assert!(encoded < MAX_KEPT_BYTES / 8, "{encoded}");
        let mut kept = KeptRecords::default();
        assert_eq!(kept.keep(&bucket(1), keys(&["a"]), past), 0);
        assert_eq!(kept.held(), (0, 0));

        for shard in [2, 3] {
            let half = with_stats(at_bound / 2 + 1);
            assert_eq!(kept.keep(&bucket(shard), keys(&["a"]), half), 1);
            assert_eq!(shards(&kept), [shard]);
        }
    }

    /// A fifth bucket evicts the oldest of four, and only it.
    #[test]
    fn a_fifth_entry_evicts_the_oldest_of_four() {
        assert_eq!(MAX_KEPT_ENTRIES, 4);
        let mut kept = KeptRecords::default();
        for shard in 1..=4 {
            assert_eq!(keep(&mut kept, shard, &["a"], KIB), 1);
            assert_eq!(kept.held(), (shard as usize, KIB * shard as usize));
        }
        assert_eq!(keep(&mut kept, 5, &["a"], KIB), 1);
        assert_eq!(kept.held(), (4, 4 * KIB));
        assert_eq!(shards(&kept), [2, 3, 4, 5]);
    }

    /// An entry taken and kept again is the newest one: the next eviction
    /// takes another bucket's.
    #[test]
    fn an_entry_kept_again_is_the_newest() {
        let mut kept = KeptRecords::default();
        for shard in 1..=4 {
            keep(&mut kept, shard, &["a"], KIB);
        }
        let taken = kept.take(&bucket(1), &keys(&["a"])).expect("kept");
        assert_eq!(kept.keep(&bucket(1), keys(&["a"]), taken), 1);
        assert_eq!(shards(&kept), [2, 3, 4, 1]);
        keep(&mut kept, 5, &["a"], KIB);
        assert_eq!(shards(&kept), [3, 4, 1, 5]);
    }

    /// Entries that together pass the byte bound evict the oldest, as many as
    /// it takes and no more; a set exactly at the bound stands.
    #[test]
    fn entries_past_the_byte_bound_evict_the_oldest_first() {
        assert_eq!(MAX_KEPT_BYTES, 64 * MIB);
        let mut kept = KeptRecords::default();
        for (shard, mib) in [(1, 24), (2, 16), (3, 24)] {
            assert_eq!(keep(&mut kept, shard, &["a"], mib * MIB), 1);
        }
        assert_eq!(kept.held(), (3, 64 * MIB), "exactly at the bound");

        assert_eq!(keep(&mut kept, 4, &["a"], KIB), 1);
        assert_eq!(kept.held(), (3, 40 * MIB + KIB), "one eviction is enough");
        assert_eq!(shards(&kept), [2, 3, 4]);

        assert_eq!(keep(&mut kept, 5, &["a"], 60 * MIB), 1);
        assert_eq!(kept.held(), (2, 60 * MIB + KIB), "two evictions are needed");
        assert_eq!(shards(&kept), [4, 5]);
    }

    /// An entry that alone passes the byte bound is not kept and evicts no
    /// other bucket's; one exactly at the bound is kept.
    #[test]
    fn an_entry_larger_than_the_byte_bound_is_not_kept() {
        let mut kept = KeptRecords::default();
        keep(&mut kept, 1, &["a"], KIB);
        assert_eq!(keep(&mut kept, 2, &["a"], MAX_KEPT_BYTES + 1), 0);
        assert_eq!(kept.held(), (1, KIB));
        assert_eq!(shards(&kept), [1]);

        assert_eq!(keep(&mut kept, 2, &["a"], MAX_KEPT_BYTES), 1);
        assert_eq!(kept.held(), (1, MAX_KEPT_BYTES));
        assert_eq!(shards(&kept), [2]);
    }

    /// Records come back for exactly the keys they were kept for, in order,
    /// and once per keep. Any other keys drop the entry, and another bucket's
    /// entry is left alone.
    #[test]
    fn records_are_taken_once_per_keep_and_only_for_the_same_keys() {
        for other in [
            keys(&["a", "b", "c"]),
            keys(&["a"]),
            keys(&["a", "c"]),
            keys(&["b", "a"]),
            keys(&[]),
        ] {
            let mut kept = KeptRecords::default();
            keep(&mut kept, 1, &["a", "b"], KIB);
            keep(&mut kept, 2, &["a", "b"], 2 * KIB);
            assert!(kept.take(&bucket(1), &other).is_none(), "{other:?}");
            assert_eq!(kept.held(), (1, 2 * KIB), "{other:?}: the entry is dropped");
            assert!(kept.take(&bucket(1), &keys(&["a", "b"])).is_none());
            let taken = kept.take(&bucket(2), &keys(&["a", "b"])).expect("kept");
            assert_eq!(taken.len(), 1);
            assert_eq!(kept_bytes(&keys(&["a", "b"]), &taken), 2 * KIB);
            assert_eq!(kept.held(), (0, 0));
        }
    }

    /// Keeping a bucket again replaces its entry.
    #[test]
    fn a_bucket_has_at_most_one_entry() {
        let mut kept = KeptRecords::default();
        keep(&mut kept, 1, &["a"], KIB);
        keep(&mut kept, 1, &["b"], 3 * KIB);
        assert_eq!(kept.held(), (1, 3 * KIB));
        assert!(kept.take(&bucket(1), &keys(&["b"])).is_some());
    }
}
