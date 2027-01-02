//! The fold's name-postings build: which names of the previous postings stay
//! valid for the new entry list, and the reads for the entries without one.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use ravel_memory::MemoryBudget;
use ravel_object_store::ObjectStoreBackend;
use ravel_proto::catalog::v1::SnapshotEntry;
use ravel_segment::FooterLocation;
use ravel_types::{Signal, TenantHash};

use super::catalog_sections::{CatalogSections, CatalogSpan, open_rseg_footer};
use super::{
    HeldLabelDicts, KeyIdxReadCost, PostingsBuildError, RequestCounters, fetch_segment_at,
    metrics_label_value_from_object, segment_names_of_series, segment_object_identity,
    segment_series_from_object, series_index,
};
use crate::catalog::Catalog;
use crate::snapshot_format::NamePostings;

/// An object of at most this many bytes is read whole for its names, with one
/// GET. A larger one is read by range, a footer GET and a GET of its catalog
/// sections, unless the fold needs its whole bytes. The value is the one
/// `ravel-query` opens metrics segments by, `DEFAULT_WHOLE_OBJECT_THRESHOLD`,
/// which this crate cannot name because `ravel-query` depends on it.
pub(super) const POSTINGS_WHOLE_OBJECT_MAX_BYTES: u64 = 512 * 1024;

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

enum ObjectBytes {
    Whole(Bytes),
    Sections(CatalogSections),
}

/// An object read for its names, its identity checked and nothing decoded.
struct ReadObject {
    location: FooterLocation,
    bytes: ObjectBytes,
}

/// Reads the data object of `entry`, whole or by range. Both check the footer
/// identity; the ranged read does so before it asks for the sections.
async fn read_object(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    entry: &SnapshotEntry,
    whole: bool,
    cost: &mut KeyIdxReadCost,
) -> Result<ReadObject, PostingsBuildError> {
    let (key, expected) = segment_object_identity(tenant, signal, entry)?;
    if whole {
        cost.section_gets += 1;
        let (data, location) = fetch_segment_at(store, &key, &expected).await?;
        return Ok(ReadObject {
            location,
            bytes: ObjectBytes::Whole(data),
        });
    }
    let location = open_rseg_footer(store, &key, entry.object_size, cost).await?;
    expected.check(&location.footer)?;
    let span = CatalogSpan::of(&location.footer)?;
    let sections = span.read(store, &key, cost).await?;
    Ok(ReadObject {
        location,
        bytes: ObjectBytes::Sections(sections),
    })
}

/// The names of `object`, whose entry is at `ordinal`. An object held whole is
/// offered to `held` as well.
fn take_names(
    budget: &Arc<MemoryBudget>,
    tenant: &TenantHash,
    ordinal: usize,
    object: &ReadObject,
    held: Option<&mut HeldLabelDicts>,
) -> Result<HashSet<String>, PostingsBuildError> {
    let location = &object.location;
    let mut charge = crate::BudgetCatalogCharge::new(budget);
    let series = match &object.bytes {
        ObjectBytes::Whole(data) => segment_series_from_object(location, data, &mut charge)?,
        ObjectBytes::Sections(sections) => sections.series(location, &mut charge)?,
    };
    let names = segment_names_of_series(&series)?;
    if let (Some(held), ObjectBytes::Whole(data)) = (held, &object.bytes) {
        held.offer(ordinal, || {
            metrics_label_value_from_object(tenant, data, location)
        });
        held.offer_series(ordinal, || series_index::entry_series_of_catalog(&series));
    }
    Ok(names)
}

impl Catalog {
    /// The name postings of `entries`: the names in `carried`, and those of
    /// the objects it says to read. `None` on any failure (a fetch, identity
    /// check or decode error, or a series missing `__name__`), logged for the
    /// entry that fails: a postings build covers every entry or is not
    /// published.
    ///
    /// With `held_label_dicts`, an object it wants is read whole and its
    /// metrics `label_value` field offered to it under the entry's ordinal; an
    /// entry it holds is read by the leaf build with no GET.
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
            let whole = entry.object_size <= POSTINGS_WHOLE_OBJECT_MAX_BYTES
                || held_label_dicts
                    .as_deref()
                    .is_some_and(|held| held.wants(ordinal));
            let mut cost = KeyIdxReadCost::default();
            let read = read_object(self.store(), tenant, signal, entry, whole, &mut cost).await;
            counters.get_requests += cost.gets();
            let held = held_label_dicts.as_deref_mut();
            let names = match read
                .and_then(|object| take_names(self.memory_budget(), tenant, ordinal, &object, held))
            {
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
