//! The fold's name-postings build: which names of the previous postings stay
//! valid for the new entry list, and the reads for the entries without one.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use bytes::Bytes;
use futures::stream::{self, StreamExt};
use parking_lot::Mutex;
use ravel_memory::{MemoryBudget, Reservation};
use ravel_object_store::ObjectStoreBackend;
use ravel_proto::catalog::v1::SnapshotEntry;
use ravel_segment::{FooterLocation, SegmentError};
use ravel_types::{Signal, TenantHash};
use tokio::sync::Notify;

use super::catalog_sections::{CatalogSections, CatalogSpan, open_rseg_footer};
use super::{
    HeldLabelDicts, KEY_INDEX_FOOTER_SUFFIX_LEN, KeyIdxReadCost, PostingsBuildError,
    RequestCounters, fetch_segment_at, metrics_label_value_from_object, segment_names_of_series,
    segment_object_identity, segment_series_from_object, series_index,
};
use crate::catalog::Catalog;
use crate::snapshot_format::NamePostings;

/// An object of at most this many bytes is read whole for its names, with one
/// GET. A larger one is read by range, a footer GET and a GET of its catalog
/// sections, unless the fold needs its whole bytes. The value is the one
/// `ravel-query` opens metrics segments by, `DEFAULT_WHOLE_OBJECT_THRESHOLD`,
/// which this crate cannot name because `ravel-query` depends on it.
pub(super) const POSTINGS_WHOLE_OBJECT_MAX_BYTES: u64 = 512 * 1024;

/// Most object bytes the postings build holds or has requested ahead of the
/// entry whose names it takes next. That entry's own read is admitted on top,
/// so an object of any size is read.
pub(super) const POSTINGS_READ_AHEAD_MAX_BYTES: u64 = 64 << 20;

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

/// The reads in flight of one build, and what they may hold. A read is known
/// by its position in the build's read order.
struct ReadAhead<'b> {
    budget: &'b Arc<MemoryBudget>,
    max_bytes: u64,
    state: Mutex<ReadAheadState>,
    changed: Notify,
}

#[derive(Default)]
struct ReadAheadState {
    /// The read whose result is taken next.
    head: usize,
    bytes: u64,
    admitted: usize,
}

/// Bytes [`ReadAhead::admit`] let a read hold, given back on drop.
struct Admitted<'a> {
    ahead: &'a ReadAhead<'a>,
    bytes: u64,
    _charge: Option<Reservation>,
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        let mut state = self.ahead.state.lock();
        state.bytes -= self.bytes;
        state.admitted -= 1;
        drop(state);
        self.ahead.changed.notify_waiters();
    }
}

impl<'b> ReadAhead<'b> {
    fn new(budget: &'b Arc<MemoryBudget>, max_bytes: u64) -> Self {
        Self {
            budget,
            max_bytes,
            state: Mutex::new(ReadAheadState::default()),
            changed: Notify::new(),
        }
    }

    /// Waits until read `position` may hold `bytes`. The head read never
    /// waits, so the build goes on whatever the others hold. Any other read
    /// waits until its bytes fit beside the admitted ones and the memory
    /// budget grants them, or until it is the head.
    async fn admit(&self, position: usize, bytes: u64) -> Admitted<'_> {
        loop {
            // Created before the check, so a change after it is not missed.
            let changed = self.changed.notified();
            if let Some(admitted) = self.try_admit(position, bytes) {
                return admitted;
            }
            changed.await;
        }
    }

    fn try_admit(&self, position: usize, bytes: u64) -> Option<Admitted<'_>> {
        let mut state = self.state.lock();
        let charge = if position == state.head {
            None
        } else if state.bytes.saturating_add(bytes) <= self.max_bytes {
            Some(self.budget.reserve_best_effort(bytes).ok()?)
        } else {
            return None;
        };
        state.bytes = state.bytes.saturating_add(bytes);
        state.admitted += 1;
        Some(Admitted {
            ahead: self,
            bytes,
            _charge: charge,
        })
    }

    /// Makes `position` the head read.
    fn advance_to(&self, position: usize) {
        self.state.lock().head = position;
        self.changed.notify_waiters();
    }

    /// Whether any read holds bytes.
    fn any_admitted(&self) -> bool {
        self.state.lock().admitted > 0
    }
}

/// One object's read cost, added to the build's GET count on drop, so a read
/// abandoned in flight is counted too.
struct TalliedCost<'a> {
    cost: KeyIdxReadCost,
    gets: &'a AtomicU64,
}

impl Deref for TalliedCost<'_> {
    type Target = KeyIdxReadCost;
    fn deref(&self) -> &KeyIdxReadCost {
        &self.cost
    }
}

impl DerefMut for TalliedCost<'_> {
    fn deref_mut(&mut self) -> &mut KeyIdxReadCost {
        &mut self.cost
    }
}

impl Drop for TalliedCost<'_> {
    fn drop(&mut self) {
        self.gets.fetch_add(self.cost.gets(), Relaxed);
    }
}

enum ObjectBytes {
    Whole(Bytes),
    Sections(CatalogSections),
}

/// An object read for its names, its identity checked and nothing decoded.
struct ReadObject<'a> {
    location: FooterLocation,
    bytes: ObjectBytes,
    admitted: Option<Admitted<'a>>,
}

/// Reads the data object of `entry`, whole or by range. Both check the footer
/// identity; the ranged read does so before it asks for the sections.
async fn read_object<'a>(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    entry: &SnapshotEntry,
    whole: bool,
    (ahead, position): (&'a ReadAhead<'a>, usize),
    gets: &AtomicU64,
) -> Result<ReadObject<'a>, PostingsBuildError> {
    let (key, expected) = segment_object_identity(tenant, signal, entry)?;
    let mut cost = TalliedCost {
        cost: KeyIdxReadCost::default(),
        gets,
    };
    if whole {
        let admitted = ahead.admit(position, entry.object_size).await;
        cost.section_gets += 1;
        let (data, location) = fetch_segment_at(store, &key, &expected).await?;
        return Ok(ReadObject {
            location,
            bytes: ObjectBytes::Whole(data),
            admitted: Some(admitted),
        });
    }
    let footer = ahead.admit(position, KEY_INDEX_FOOTER_SUFFIX_LEN).await;
    let location = open_rseg_footer(store, &key, entry.object_size, &mut cost).await?;
    drop(footer);
    expected.check(&location.footer)?;
    let span = CatalogSpan::of(&location.footer)?;
    let admitted = ahead.admit(position, span.len()).await;
    let sections = span.read(store, &key, &mut cost).await?;
    Ok(ReadObject {
        location,
        bytes: ObjectBytes::Sections(sections),
        admitted: Some(admitted),
    })
}

/// Why an object gave no names.
struct NoNames {
    error: PostingsBuildError,
    /// The memory budget refused the decode.
    refused: bool,
}

/// The names of `object`, whose entry is at `ordinal`. An object held whole is
/// offered to `held` as well.
fn take_names(
    budget: &Arc<MemoryBudget>,
    tenant: &TenantHash,
    ordinal: usize,
    object: &ReadObject<'_>,
    held: Option<&mut HeldLabelDicts>,
) -> Result<HashSet<String>, NoNames> {
    let location = &object.location;
    let mut charge = crate::BudgetCatalogCharge::new(budget);
    let series = match &object.bytes {
        ObjectBytes::Whole(data) => segment_series_from_object(location, data, &mut charge),
        ObjectBytes::Sections(sections) => sections
            .series(location, &mut charge)
            .map_err(PostingsBuildError::from),
    };
    let names = series.and_then(|series| {
        let names = segment_names_of_series(&series)?;
        if let (Some(held), ObjectBytes::Whole(data)) = (held, &object.bytes) {
            held.offer(ordinal, || {
                metrics_label_value_from_object(tenant, data, location)
            });
            held.offer_series(ordinal, || series_index::entry_series_of_catalog(&series));
        }
        Ok(names)
    });
    names.map_err(|error| NoNames {
        refused: matches!(
            error,
            PostingsBuildError::Segment(SegmentError::CatalogChargeRefused)
        ),
        error,
    })
}

impl Catalog {
    /// The name postings of `entries`: the names in `carried`, and those of
    /// the objects it says to read. `None` on any failure (a fetch, identity
    /// check or decode error, or a series missing `__name__`), logged for the
    /// first entry in entry order that fails: a postings build covers every
    /// entry or is not published.
    ///
    /// Up to `fold_bucket_concurrency` objects are read at once for metrics,
    /// holding at most [`POSTINGS_READ_AHEAD_MAX_BYTES`] ahead of the entry
    /// taken next. Objects of another signal are read one at a time, because
    /// the first one ends the build: it is no RSEG object. Results are taken
    /// and decoded in entry order, one catalog at a time.
    ///
    /// With `held_label_dicts`, an object it wants is read whole and its
    /// metrics `label_value` field offered to it under the entry's ordinal; an
    /// entry it holds is read by the leaf build with no GET.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn build_postings(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        entries: &[SnapshotEntry],
        carried: CarriedNames,
        held_label_dicts: Option<&mut HeldLabelDicts>,
        counters: &mut RequestCounters,
    ) -> Option<Vec<NamePostings>> {
        let gets = AtomicU64::new(0);
        let CarriedNames {
            mut by_name,
            to_read,
        } = carried;
        let built = self
            .read_names(
                tenant,
                signal,
                entries,
                &to_read,
                held_label_dicts,
                &gets,
                &mut by_name,
            )
            .await;
        counters.get_requests += gets.load(Relaxed);
        if let Err((ordinal, error)) = built {
            let entry = &entries[ordinal];
            tracing::warn!(
                error = %error,
                tenant = %tenant.to_hex(),
                shard = entry.shard,
                ingest_hour_bucket = entry.ingest_hour_bucket,
                "postings build aborted: segment fetch/decode failed"
            );
            return None;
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

    /// Adds the names of the entries at `to_read` to `by_name`, or returns the
    /// first of them, in that order, that gives none.
    #[allow(clippy::too_many_arguments)]
    async fn read_names(
        &self,
        tenant: &TenantHash,
        signal: Signal,
        entries: &[SnapshotEntry],
        to_read: &[usize],
        mut held_label_dicts: Option<&mut HeldLabelDicts>,
        gets: &AtomicU64,
        by_name: &mut BTreeMap<String, Vec<u64>>,
    ) -> Result<(), (usize, PostingsBuildError)> {
        let whole: Vec<bool> = to_read
            .iter()
            .map(|&ordinal| {
                entries[ordinal].object_size <= POSTINGS_WHOLE_OBJECT_MAX_BYTES
                    || held_label_dicts
                        .as_deref()
                        .is_some_and(|held| held.wants(ordinal))
            })
            .collect();
        let concurrency = match signal {
            Signal::Metrics => self.config().fold_bucket_concurrency.max(1),
            _ => 1,
        };
        let budget = self.memory_budget();
        let ahead = ReadAhead::new(budget, POSTINGS_READ_AHEAD_MAX_BYTES);
        let (whole, ahead, store) = (&whole, &ahead, self.store());
        // Positions rather than borrowed items: a borrowed item makes the fold
        // future fail the `Send` bound the server's spawned fold loop needs.
        let reads_from = |first: usize, concurrency: usize| {
            stream::iter(first..to_read.len())
                .map(move |position| {
                    let entry = &entries[to_read[position]];
                    read_object(
                        store,
                        tenant,
                        signal,
                        entry,
                        whole[position],
                        (ahead, position),
                        gets,
                    )
                })
                .buffered(concurrency)
        };
        let mut reads = reads_from(0, concurrency);
        for (position, &ordinal) in to_read.iter().enumerate() {
            let Some(read) = reads.next().await else {
                break;
            };
            let mut object = read.map_err(|error| (ordinal, error))?;
            object.admitted = None;
            let mut names = take_names(
                budget,
                tenant,
                ordinal,
                &object,
                held_label_dicts.as_deref_mut(),
            );
            if names.as_ref().is_err_and(|none| none.refused) && ahead.any_admitted() {
                // The reads ahead hold budget this decode may fit in. They are
                // dropped, and read again one at a time.
                reads = reads_from(position + 1, 1);
                names = take_names(
                    budget,
                    tenant,
                    ordinal,
                    &object,
                    held_label_dicts.as_deref_mut(),
                );
            }
            for name in names.map_err(|none| (ordinal, none.error))? {
                by_name.entry(name).or_default().push(ordinal as u64);
            }
            drop(object);
            ahead.advance_to(position + 1);
        }
        Ok(())
    }
}
