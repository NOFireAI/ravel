//! The fold's name-postings build: which names of the previous postings stay
//! valid for the new entry list, and the reads for the entries without one.

use std::collections::{BTreeMap, HashMap};

use ravel_proto::catalog::v1::SnapshotEntry;
use ravel_types::{Signal, TenantHash};

use super::{
    HeldLabelDicts, RequestCounters, fetch_segment_object, metrics_label_value_from_object,
    segment_names_of_series, segment_series_from_object, series_index,
};
use crate::catalog::Catalog;
use crate::snapshot_format::NamePostings;

/// blake3 over every field [`segment_object_identity`] reads from an entry:
/// two entries with one digest name one data object.
fn object_digest(entry: &SnapshotEntry) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&entry.level.to_le_bytes());
    hasher.update(&entry.shard.to_le_bytes());
    hasher.update(&entry.ingest_hour_bucket.to_le_bytes());
    hasher.update(&entry.writer_epoch.to_le_bytes());
    hasher.update(&entry.writer_seq.to_le_bytes());
    hasher.update(&(entry.writer_id.len() as u64).to_le_bytes());
    hasher.update(&entry.writer_id);
    hasher.update(&entry.content_hash);
    *hasher.finalize().as_bytes()
}

/// The data objects of the previous HEAD's entries, in that HEAD's order,
/// which is the order its postings' ordinals count in.
pub(super) struct PreviousObjects(Vec<[u8; 32]>);

impl PreviousObjects {
    /// `entries` are the previous HEAD's own, before the fold adds, drops or
    /// sorts any.
    pub(super) fn of(entries: &[SnapshotEntry]) -> Self {
        Self(entries.iter().map(object_digest).collect())
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }
}

/// What a postings build starts from: the names already known by the new
/// list's ordinals, and the ordinals whose objects have to be read.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct CarriedNames {
    by_name: BTreeMap<String, Vec<u64>>,
    to_read: Vec<usize>,
}

impl CarriedNames {
    /// Nothing known: every entry is read.
    pub(super) fn none(entries: &[SnapshotEntry]) -> Self {
        Self {
            by_name: BTreeMap::new(),
            to_read: (0..entries.len()).collect(),
        }
    }

    /// The names of every entry of `entries` whose data object `previous`
    /// holds, moved from its ordinal there to its ordinal here. `names` are
    /// the postings of exactly the entries of `previous`.
    pub(super) fn from_previous(
        previous: &PreviousObjects,
        names: Vec<NamePostings>,
        entries: &[SnapshotEntry],
    ) -> Self {
        let mut moved_to: Vec<Option<u64>> = vec![None; previous.len()];
        let mut to_read = Vec::new();
        let mut by_object: Option<HashMap<&[u8; 32], usize>> = None;
        for (ordinal, entry) in entries.iter().enumerate() {
            let object = object_digest(entry);
            // The map is built at the first entry that is not at its old
            // ordinal, which an append-only fold reaches at its new entries.
            let was_at = if by_object.is_none() && previous.0.get(ordinal) == Some(&object) {
                Some(ordinal)
            } else {
                by_object
                    .get_or_insert_with(|| {
                        previous
                            .0
                            .iter()
                            .enumerate()
                            .skip(ordinal)
                            .map(|(at, object)| (object, at))
                            .collect()
                    })
                    .get(&object)
                    .copied()
            };
            match was_at {
                Some(at) => moved_to[at] = Some(ordinal as u64),
                None => to_read.push(ordinal),
            }
        }
        let by_name = names
            .into_iter()
            .filter_map(|posting| {
                let mut ordinals: Vec<u64> = posting
                    .ordinals
                    .iter()
                    .filter_map(|&at| *moved_to.get(usize::try_from(at).ok()?)?)
                    .collect();
                ordinals.sort_unstable();
                (!ordinals.is_empty()).then_some((posting.name, ordinals))
            })
            .collect();
        Self { by_name, to_read }
    }
}

impl Catalog {
    /// The name postings of `entries`: the names in `carried`, and those of
    /// the objects it says to read. `None` on any failure (a fetch, identity
    /// check or decode error, or a series missing `__name__`), logged for the
    /// entry that fails: a postings build covers every entry or is not
    /// published.
    ///
    /// With `held_label_dicts`, each object read has its metrics
    /// `label_value` field offered to it under the entry's ordinal; an entry it
    /// holds is read by the leaf build with no GET.
    pub(super) async fn build_postings(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        entries: &[SnapshotEntry],
        carried: CarriedNames,
        mut held_label_dicts: Option<&mut HeldLabelDicts>,
        counters: &mut RequestCounters,
    ) -> Option<Vec<NamePostings>> {
        let CarriedNames {
            mut by_name,
            to_read,
        } = carried;
        for ordinal in to_read {
            let entry = &entries[ordinal];
            counters.get_requests += 1;
            let fetched = fetch_segment_object(self.store(), tenant, signal, entry).await;
            let mut charge = crate::BudgetCatalogCharge::new(self.memory_budget());
            let names = match fetched.and_then(|(_, data, location)| {
                let series = segment_series_from_object(&location, &data, &mut charge)?;
                let names = segment_names_of_series(&series)?;
                if let Some(held) = held_label_dicts.as_deref_mut() {
                    held.offer(ordinal, || {
                        metrics_label_value_from_object(tenant, &data, &location)
                    });
                    held.offer_series(ordinal, || series_index::entry_series_of_catalog(&series));
                }
                Ok(names)
            }) {
                Ok(names) => names,
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        tenant = %tenant.to_hex(),
                        shard = entry.shard,
                        ingest_hour_bucket = entry.ingest_hour_bucket,
                        "postings build aborted: segment fetch/decode failed"
                    );
                    return None;
                }
            };
            for name in names {
                by_name.entry(name).or_default().push(ordinal as u64);
            }
        }
        Some(
            by_name
                .into_iter()
                .map(|(name, mut ordinals)| {
                    ordinals.sort_unstable();
                    NamePostings { name, ordinals }
                })
                .collect(),
        )
    }
}
