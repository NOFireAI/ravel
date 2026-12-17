//! Per-statement re-fetch accounting (issue #5093): the object-store bytes and
//! GETs a statement fetches more than once for the same object.
//!
//! Accounting only: nothing here changes what is fetched. Every live GET the
//! RLOG fetcher issues ([`crate::LogSegmentFetcher`] and its
//! [`crate::BlockRangeFetcher`]) reports its byte interval to the
//! [`RefetchScope`] the fetcher carries, when it carries one. The tracker keeps,
//! per object key, the union of the intervals this statement has fetched, each
//! byte tagged with the entry and partition of the GET that first fetched it.
//! A GET whose interval overlaps that union adds the overlapping bytes to its
//! entry's re-fetch bytes and one to its entry's re-fetch GETs, and splits the
//! overlapping bytes by [`RefetchCause`]. Overlap is against the union, so
//! three reads of the same bytes count those bytes twice.
//!
//! # Entry
//!
//! A GET's entry is the `stats.phases` entry ([`QueryPhase`]) whose
//! accounting handle counted that GET's request and bytes, so an entry's
//! re-fetch figures are a part of its own GET figures. The fetcher cannot see
//! which entry a handle belongs to, so the caller that picks the handle
//! declares it: [`RefetchScope::entry`] names the entry of the handle every
//! call through the scope passes, and a GET read under
//! [`QueryPhase::KeyIndex`] is charged to [`QueryPhase::KeyIndex`], because
//! the fetcher counts those GETs on the call's separate key-index handle. A
//! caller that passes one fetcher clone handles of two entries gives each its
//! own clone ([`crate::LogSegmentFetcher::with_refetch_entry`]).
//!
//! A read-cache hit or a late serve issues no GET and reaches none of this. A
//! GET is reported when it completes, so of two concurrent GETs of the same
//! bytes the one that completes second is the re-fetch.
//!
//! # Bound
//!
//! The tracker stores at most [`REFETCH_MAX_INTERVALS`] intervals per
//! statement and [`REFETCH_MAX_INTERVALS_PER_OBJECT`] per object. Intervals of
//! one object are merged on insert where they touch and share an origin. A GET
//! whose insert would pass either bound is not stored and not compared: it is
//! counted as unattributed ([`RefetchCounts::unattributed_gets`] and
//! [`RefetchCounts::unattributed_bytes`]), so the re-fetch figures are a lower
//! bound whenever that count is nonzero. The state lives in the statement's
//! [`crate::PhaseAccounting`] and is dropped with it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use ravel_object_store::GetRange;

use crate::phase_accounting::{ProbeWireCounter, QueryPhase, WireKind};

/// The most intervals one statement's tracker stores, across every object.
pub const REFETCH_MAX_INTERVALS: usize = 1 << 17;

/// The most intervals one statement's tracker stores for one object.
pub const REFETCH_MAX_INTERVALS_PER_OBJECT: usize = 1 << 13;

/// Why a re-fetched byte was already this statement's: how the GET that
/// re-fetched it relates to the GET that first fetched it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefetchCause {
    /// The first fetch was charged to another entry (a plan read, then a
    /// scan open of the same bytes).
    OtherPhase,
    /// Same entry, another partition: two partitions of one scan opening one
    /// object, or two scans of the statement opening it.
    OtherPartition,
    /// Same entry, same partition of the same scan.
    SamePartition,
}

impl RefetchCause {
    /// Every cause, in [`Self::index`] order.
    pub const ALL: [RefetchCause; 3] = [
        RefetchCause::OtherPhase,
        RefetchCause::OtherPartition,
        RefetchCause::SamePartition,
    ];

    /// This cause's slot in [`RefetchCounts`].
    #[must_use]
    pub fn index(self) -> usize {
        match self {
            RefetchCause::OtherPhase => 0,
            RefetchCause::OtherPartition => 1,
            RefetchCause::SamePartition => 2,
        }
    }

    /// The `stats.refetch` key of this cause's byte figure.
    #[must_use]
    pub fn json_key(self) -> &'static str {
        match self {
            RefetchCause::OtherPhase => "otherPhaseWireBytes",
            RefetchCause::OtherPartition => "otherPartitionWireBytes",
            RefetchCause::SamePartition => "samePartitionWireBytes",
        }
    }
}

/// One partition of one scan of a statement. A partition index is unique only
/// within its scan, so two scans of one statement (a self-join, a `UNION
/// ALL`) are told apart by `scan`, an id unique among the statement's scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RefetchPartition {
    /// The scan's id.
    pub scan: u64,
    /// The partition's index within that scan.
    pub partition: usize,
}

/// The entry a GET was charged to and the partition it was issued for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Origin {
    entry: QueryPhase,
    partition: Option<RefetchPartition>,
}

impl Origin {
    /// How a GET from `self` relates to one from `first`.
    fn cause_against(self, first: Origin) -> RefetchCause {
        if self.entry != first.entry {
            RefetchCause::OtherPhase
        } else if self.partition != first.partition {
            RefetchCause::OtherPartition
        } else {
            RefetchCause::SamePartition
        }
    }
}

/// A half-open byte interval `[start, end)` of one object, fetched first by
/// `origin`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Interval {
    start: u64,
    end: u64,
    origin: Origin,
}

/// Point-in-time copy of a statement's re-fetch figures. Every byte figure is
/// WIRE bytes of live GETs: never cache-served, never decompressed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RefetchCounts {
    /// Re-fetched bytes per entry, indexed by [`QueryPhase::index`].
    phase_bytes: [u64; QueryPhase::ALL.len()],
    /// GETs that re-fetched any byte, per entry, same indexing.
    phase_gets: [u64; QueryPhase::ALL.len()],
    /// Re-fetched bytes per [`RefetchCause`], indexed by
    /// [`RefetchCause::index`]. Sums to the per-entry bytes.
    cause_bytes: [u64; RefetchCause::ALL.len()],
    /// GETs the bound kept the tracker from storing or comparing.
    pub unattributed_gets: u64,
    /// Wire bytes of those GETs.
    pub unattributed_bytes: u64,
}

impl RefetchCounts {
    /// Re-fetched wire bytes charged to the `phase` entry: a part of the GET
    /// bytes that entry's handle counted.
    #[must_use]
    pub fn phase_bytes(&self, phase: QueryPhase) -> u64 {
        self.phase_bytes[phase.index()]
    }

    /// GETs charged to the `phase` entry that re-fetched at least one byte: a
    /// part of the GETs that entry's handle counted.
    #[must_use]
    pub fn phase_gets(&self, phase: QueryPhase) -> u64 {
        self.phase_gets[phase.index()]
    }

    /// Re-fetched wire bytes of `cause`.
    #[must_use]
    pub fn cause_bytes(&self, cause: RefetchCause) -> u64 {
        self.cause_bytes[cause.index()]
    }

    /// Re-fetched wire bytes across every entry.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.phase_bytes
            .iter()
            .fold(0u64, |sum, b| sum.saturating_add(*b))
    }

    /// Field-wise saturating sum.
    #[must_use]
    pub fn saturating_add(&self, other: &RefetchCounts) -> RefetchCounts {
        let mut out = *self;
        for (a, b) in out.phase_bytes.iter_mut().zip(other.phase_bytes) {
            *a = a.saturating_add(b);
        }
        for (a, b) in out.phase_gets.iter_mut().zip(other.phase_gets) {
            *a = a.saturating_add(b);
        }
        for (a, b) in out.cause_bytes.iter_mut().zip(other.cause_bytes) {
            *a = a.saturating_add(b);
        }
        out.unattributed_gets = out
            .unattributed_gets
            .saturating_add(other.unattributed_gets);
        out.unattributed_bytes = out
            .unattributed_bytes
            .saturating_add(other.unattributed_bytes);
        out
    }
}

#[derive(Debug, Default)]
struct TrackerState {
    /// Per object key, its fetched intervals: sorted, disjoint, and no two
    /// that touch share an origin.
    objects: HashMap<Box<str>, Vec<Interval>>,
    /// Intervals stored across every object.
    stored: usize,
    counts: RefetchCounts,
}

/// One statement's re-fetch tracker. Shared by every clone of the
/// [`crate::PhaseAccounting`] that owns it, and reached from the fetcher
/// through a [`RefetchScope`].
#[derive(Debug, Default)]
pub struct RefetchTracker {
    state: Mutex<TrackerState>,
}

impl RefetchTracker {
    /// Point-in-time copy of the figures.
    #[must_use]
    pub fn snapshot(&self) -> RefetchCounts {
        self.lock().counts
    }

    /// Intervals stored now, across every object.
    #[must_use]
    pub fn stored_intervals(&self) -> usize {
        self.lock().stored
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TrackerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Record one live GET of `[start, start + len)` of `key`.
    fn record(&self, key: &str, start: u64, len: u64, origin: Origin) {
        self.record_bounded(
            key,
            start,
            len,
            origin,
            REFETCH_MAX_INTERVALS,
            REFETCH_MAX_INTERVALS_PER_OBJECT,
        );
    }

    fn record_bounded(
        &self,
        key: &str,
        start: u64,
        len: u64,
        origin: Origin,
        max_intervals: usize,
        max_per_object: usize,
    ) {
        if len == 0 {
            return;
        }
        let end = start.saturating_add(len);
        let mut guard = self.lock();
        let state = &mut *guard;
        let empty = Vec::new();
        let existing = state.objects.get(key).unwrap_or(&empty);

        let mut overlap = [0u64; RefetchCause::ALL.len()];
        let mut merged: Vec<Interval> = Vec::with_capacity(existing.len() + 1);
        let mut cursor = start;
        for iv in existing {
            if iv.end > cursor && iv.start < end {
                if iv.start > cursor {
                    push_merging(
                        &mut merged,
                        Interval {
                            start: cursor,
                            end: iv.start,
                            origin,
                        },
                    );
                }
                let s = iv.start.max(cursor);
                let e = iv.end.min(end);
                let slot = &mut overlap[origin.cause_against(iv.origin).index()];
                *slot = slot.saturating_add(e - s);
                cursor = e;
            } else if iv.start >= end && cursor < end {
                push_merging(
                    &mut merged,
                    Interval {
                        start: cursor,
                        end,
                        origin,
                    },
                );
                cursor = end;
            }
            push_merging(&mut merged, *iv);
        }
        if cursor < end {
            push_merging(
                &mut merged,
                Interval {
                    start: cursor,
                    end,
                    origin,
                },
            );
        }

        let grown = state
            .stored
            .saturating_sub(existing.len())
            .saturating_add(merged.len());
        if merged.len() > existing.len() && (merged.len() > max_per_object || grown > max_intervals)
        {
            state.counts.unattributed_gets = state.counts.unattributed_gets.saturating_add(1);
            state.counts.unattributed_bytes = state.counts.unattributed_bytes.saturating_add(len);
            return;
        }
        state.stored = grown;
        match state.objects.get_mut(key) {
            Some(slot) => *slot = merged,
            None => {
                state.objects.insert(key.into(), merged);
            }
        }

        let refetched = overlap.iter().fold(0u64, |a, b| a.saturating_add(*b));
        if refetched > 0 {
            let counts = &mut state.counts;
            let phase = origin.entry.index();
            counts.phase_bytes[phase] = counts.phase_bytes[phase].saturating_add(refetched);
            counts.phase_gets[phase] = counts.phase_gets[phase].saturating_add(1);
            for (slot, bytes) in counts.cause_bytes.iter_mut().zip(overlap) {
                *slot = slot.saturating_add(bytes);
            }
        }
    }
}

/// Append `iv` to sorted, disjoint `out`, joining it to the last interval when
/// the two touch and share an origin.
fn push_merging(out: &mut Vec<Interval>, iv: Interval) {
    if let Some(last) = out.last_mut()
        && last.end == iv.start
        && last.origin == iv.origin
    {
        last.end = iv.end;
        return;
    }
    out.push(iv);
}

/// The tracker a fetcher reports its GETs to, the entry its calls charge, and
/// the partition those GETs are issued for. A fetcher carries one through
/// [`crate::LogSegmentFetcher::with_refetch_scope`]; one that carries none
/// tracks nothing.
#[derive(Debug, Clone)]
pub struct RefetchScope {
    tracker: Arc<RefetchTracker>,
    entry: QueryPhase,
    partition: Option<RefetchPartition>,
    /// The statement's probe wire split (issue #5121) every
    /// [`QueryPhase::Probe`] GET through this scope is classified into.
    /// `None` records none.
    probe_wire: Option<Arc<ProbeWireCounter>>,
}

impl RefetchScope {
    pub(crate) fn new(
        tracker: Arc<RefetchTracker>,
        entry: QueryPhase,
        partition: Option<RefetchPartition>,
    ) -> Self {
        RefetchScope {
            tracker,
            entry,
            partition,
            probe_wire: None,
        }
    }

    /// This scope also classifying every probe-labelled GET into `counter`.
    #[must_use]
    pub(crate) fn with_probe_wire(mut self, counter: Arc<ProbeWireCounter>) -> Self {
        self.probe_wire = Some(counter);
        self
    }

    /// The entry whose handle every call through this scope passes as its
    /// accounting handle (see the [module docs](self)).
    #[must_use]
    pub fn entry(&self) -> QueryPhase {
        self.entry
    }

    /// This scope with calls charging `entry` instead; same tracker and
    /// partition.
    #[must_use]
    pub fn charging(mut self, entry: QueryPhase) -> Self {
        self.entry = entry;
        self
    }

    /// The entry a GET read under `read_phase` is charged to: the key-index
    /// entry for a KEY_IDX read, which the fetcher counts on the call's
    /// key-index handle, and [`Self::entry`] for every other read.
    #[must_use]
    pub fn entry_for(&self, read_phase: QueryPhase) -> QueryPhase {
        if read_phase == QueryPhase::KeyIndex {
            QueryPhase::KeyIndex
        } else {
            self.entry
        }
    }

    /// Count one live GET read under `read_phase` that returned `len` bytes
    /// of `kind` into the statement's probe wire split (issue #5121). Only a
    /// [`QueryPhase::Probe`] GET is counted, and only on a scope built by
    /// [`crate::PhaseAccounting::refetch_scope`].
    pub fn record_wire_kind(&self, read_phase: QueryPhase, kind: WireKind, len: u64) {
        if read_phase == QueryPhase::Probe
            && let Some(counter) = &self.probe_wire
        {
            counter.record(kind, len);
        }
    }

    /// Record one live GET of `key` for `range` that returned `len` bytes of
    /// an object of `total_size` bytes, read under `read_phase` (the
    /// fetcher's wire-byte label, which picks the entry only through
    /// [`Self::entry_for`]).
    pub fn record_get(
        &self,
        key: &str,
        range: &GetRange,
        len: u64,
        total_size: u64,
        read_phase: QueryPhase,
    ) {
        let start = match range {
            GetRange::Full => 0,
            GetRange::Range(start, _) => *start,
            GetRange::Suffix(_) => total_size.saturating_sub(len),
        };
        self.tracker.record(
            key,
            start,
            len,
            Origin {
                entry: self.entry_for(read_phase),
                partition: self.partition,
            },
        );
    }
}

/// [`RefetchScope::record_get`] when `scope` is set, and, for a
/// [`QueryPhase::Probe`] GET, the scope's probe wire split under `kind`.
pub(crate) fn note_get(
    scope: Option<&RefetchScope>,
    key: &str,
    range: &GetRange,
    len: u64,
    total_size: u64,
    read_phase: QueryPhase,
    kind: WireKind,
) {
    if let Some(scope) = scope {
        scope.record_get(key, range, len, total_size, read_phase);
        scope.record_wire_kind(read_phase, kind, len);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const fn part(scan: u64, partition: usize) -> Option<RefetchPartition> {
        Some(RefetchPartition { scan, partition })
    }

    const SCAN_P0: Origin = Origin {
        entry: QueryPhase::Scan,
        partition: part(0, 0),
    };
    const SCAN_P1: Origin = Origin {
        entry: QueryPhase::Scan,
        partition: part(0, 1),
    };
    const PLAN: Origin = Origin {
        entry: QueryPhase::Plan,
        partition: part(0, 0),
    };

    fn cause_bytes(c: &RefetchCounts) -> [u64; 3] {
        RefetchCause::ALL.map(|cause| c.cause_bytes(cause))
    }

    /// Three reads of the same 100 bytes, the second from another partition:
    /// the bytes count twice, and each re-read is compared with the GET that
    /// first fetched them. The third read is partition 0's own again, so it is
    /// `SamePartition`; partition 1's is `OtherPartition`.
    ///
    /// Fails against a tracker that compares each GET only with the previous
    /// GET of the key (the third read would be `OtherPartition`, against
    /// partition 1's read).
    #[test]
    fn three_reads_count_twice_against_the_first_fetch() {
        let t = RefetchTracker::default();
        t.record("k", 0, 100, SCAN_P0);
        t.record("k", 0, 100, SCAN_P1);
        t.record("k", 0, 100, SCAN_P0);
        let c = t.snapshot();
        assert_eq!(c.phase_bytes(QueryPhase::Scan), 200);
        assert_eq!(c.phase_gets(QueryPhase::Scan), 2);
        assert_eq!(cause_bytes(&c), [0, 100, 100]);
        assert_eq!(c.total_bytes(), 200);
        assert_eq!(t.stored_intervals(), 1);
    }

    /// Overlap is against the union of earlier intervals: a read covering two
    /// earlier disjoint reads re-fetches both, not only the latest.
    ///
    /// Fails against a tracker that compares only with the previous GET (it
    /// would report 100, the second read's bytes).
    #[test]
    fn overlap_is_against_the_union_of_earlier_reads() {
        let t = RefetchTracker::default();
        t.record("k", 0, 100, SCAN_P0);
        t.record("k", 100, 100, SCAN_P0);
        t.record("k", 0, 200, SCAN_P1);
        let c = t.snapshot();
        assert_eq!(c.phase_bytes(QueryPhase::Scan), 200);
        assert_eq!(c.phase_gets(QueryPhase::Scan), 1);
        assert_eq!(cause_bytes(&c), [0, 200, 0]);
    }

    /// A plan read and a scan read of overlapping bytes: the scan's share of
    /// the overlap is `OtherPhase` and is charged to the scan entry, the entry
    /// of the re-fetching GET. The uncovered tail is stored under the
    /// scan's origin, so a later plan re-read of it is `OtherPhase` too.
    #[test]
    fn another_phase_is_charged_to_the_refetching_phase() {
        let t = RefetchTracker::default();
        t.record("k", 50, 100, PLAN);
        t.record("k", 0, 200, SCAN_P0);
        let c = t.snapshot();
        assert_eq!(c.phase_bytes(QueryPhase::Scan), 100);
        assert_eq!(c.phase_bytes(QueryPhase::Plan), 0);
        assert_eq!(cause_bytes(&c), [100, 0, 0]);
        // [0,50) scan, [50,150) plan, [150,200) scan.
        assert_eq!(t.stored_intervals(), 3);

        t.record("k", 150, 10, PLAN);
        let c = t.snapshot();
        assert_eq!(c.phase_bytes(QueryPhase::Plan), 10);
        assert_eq!(c.phase_gets(QueryPhase::Plan), 1);
        assert_eq!(cause_bytes(&c), [110, 0, 0]);
    }

    /// Disjoint reads, reads of other objects and zero-length reads re-fetch
    /// nothing.
    #[test]
    fn disjoint_and_other_object_reads_refetch_nothing() {
        let t = RefetchTracker::default();
        t.record("a", 0, 100, SCAN_P0);
        t.record("a", 100, 100, SCAN_P1);
        t.record("b", 0, 100, SCAN_P0);
        t.record("a", 50, 0, SCAN_P0);
        assert_eq!(t.snapshot(), RefetchCounts::default());
        // `a` holds two intervals (different origins touch, unmerged), `b` one.
        assert_eq!(t.stored_intervals(), 3);
    }

    /// Touching same-origin reads merge into one interval, and a read filling
    /// the hole between two same-origin intervals merges all three.
    #[test]
    fn same_origin_intervals_merge_on_insert() {
        let t = RefetchTracker::default();
        t.record("k", 0, 10, SCAN_P0);
        t.record("k", 20, 10, SCAN_P0);
        assert_eq!(t.stored_intervals(), 2);
        t.record("k", 10, 10, SCAN_P0);
        assert_eq!(t.stored_intervals(), 1);
        t.record("k", 0, 30, SCAN_P0);
        assert_eq!(t.snapshot().cause_bytes(RefetchCause::SamePartition), 30);
        assert_eq!(t.stored_intervals(), 1);
    }

    /// At the per-statement bound a GET that would store a new interval is
    /// counted as unattributed, with its bytes, and neither stored nor
    /// compared; a GET wholly inside stored bytes still is.
    #[test]
    fn the_statement_bound_counts_further_gets_as_unattributed() {
        let t = RefetchTracker::default();
        let record = |key: &str, start: u64, len: u64, origin: Origin| {
            t.record_bounded(key, start, len, origin, 2, 8);
        };
        record("a", 0, 10, SCAN_P0);
        record("b", 0, 10, SCAN_P0);
        record("c", 0, 10, SCAN_P0);
        record("a", 20, 10, SCAN_P0);
        record("a", 0, 10, SCAN_P1);
        let c = t.snapshot();
        assert_eq!(c.unattributed_gets, 2, "c and a's second interval");
        assert_eq!(c.unattributed_bytes, 20);
        assert_eq!(c.cause_bytes(RefetchCause::OtherPartition), 10);
        assert_eq!(t.stored_intervals(), 2);
    }

    /// The per-object bound refuses a third interval of one object while
    /// another object still stores.
    #[test]
    fn the_object_bound_counts_further_gets_as_unattributed() {
        let t = RefetchTracker::default();
        let record = |key: &str, start: u64, origin: Origin| {
            t.record_bounded(key, start, 10, origin, 100, 2);
        };
        record("a", 0, SCAN_P0);
        record("a", 20, SCAN_P0);
        record("a", 40, SCAN_P0);
        record("b", 0, SCAN_P0);
        let c = t.snapshot();
        assert_eq!(c.unattributed_gets, 1);
        assert_eq!(c.unattributed_bytes, 10);
        assert_eq!(t.stored_intervals(), 3);
    }

    /// A suffix GET's interval ends at the object's end; a full GET's starts
    /// at zero.
    #[test]
    fn get_ranges_map_to_object_intervals() {
        let tracker = Arc::new(RefetchTracker::default());
        let scan = RefetchScope::new(Arc::clone(&tracker), QueryPhase::Scan, part(0, 0));
        let plan = scan.clone().charging(QueryPhase::Plan);
        plan.record_get("k", &GetRange::Suffix(40), 40, 1_000, QueryPhase::Plan);
        scan.record_get(
            "k",
            &GetRange::Range(950, 1_000),
            50,
            1_000,
            QueryPhase::Scan,
        );
        scan.record_get("k", &GetRange::Full, 1_000, 1_000, QueryPhase::Scan);
        let c = tracker.snapshot();
        // The range re-reads [960,1000) of the plan's suffix; the full GET
        // re-reads [950,1000).
        assert_eq!(c.phase_bytes(QueryPhase::Scan), 90);
        assert_eq!(c.cause_bytes(RefetchCause::OtherPhase), 80);
        assert_eq!(c.cause_bytes(RefetchCause::SamePartition), 10);
    }

    /// A GET is charged to the scope's entry whatever wire-byte label the
    /// fetcher read it under, except a KEY_IDX read, which is charged to the
    /// key-index entry. A scan open's suffix probe (read under `Probe`) and
    /// its block range (read under `Scan`) are both the scan entry's, so a
    /// block range over the probe's bytes is `SamePartition`, not
    /// `OtherPhase`.
    ///
    /// Fails against charging by the read label (the probe's re-read would be
    /// charged to `Probe`, an entry whose handle counted no GET).
    #[test]
    fn the_scope_entry_decides_the_charge_not_the_read_label() {
        let tracker = Arc::new(RefetchTracker::default());
        let scan = RefetchScope::new(Arc::clone(&tracker), QueryPhase::Scan, part(0, 0));
        scan.record_get("k", &GetRange::Suffix(100), 100, 1_000, QueryPhase::Probe);
        scan.record_get("k", &GetRange::Suffix(100), 100, 1_000, QueryPhase::Probe);
        scan.record_get(
            "k",
            &GetRange::Range(950, 1_000),
            50,
            1_000,
            QueryPhase::Scan,
        );
        scan.record_get(
            "k",
            &GetRange::Range(900, 920),
            20,
            1_000,
            QueryPhase::KeyIndex,
        );
        let c = tracker.snapshot();
        assert_eq!(c.phase_bytes(QueryPhase::Scan), 150);
        assert_eq!(c.phase_gets(QueryPhase::Scan), 2);
        assert_eq!(c.phase_bytes(QueryPhase::Probe), 0);
        assert_eq!(c.phase_gets(QueryPhase::Probe), 0);
        assert_eq!(c.phase_bytes(QueryPhase::KeyIndex), 20);
        assert_eq!(c.phase_gets(QueryPhase::KeyIndex), 1);
        assert_eq!(cause_bytes(&c), [20, 0, 150]);
        assert_eq!(scan.entry_for(QueryPhase::Plan), QueryPhase::Scan);
        assert_eq!(scan.entry_for(QueryPhase::KeyIndex), QueryPhase::KeyIndex);
    }

    /// Partition 0 of one scan and partition 0 of another scan of the same
    /// statement are different partitions.
    ///
    /// Fails against keying the partition by its index alone (the second
    /// scan's read would be `SamePartition`).
    #[test]
    fn the_same_partition_index_of_two_scans_is_another_partition() {
        let t = RefetchTracker::default();
        let other_scan = Origin {
            entry: QueryPhase::Scan,
            partition: part(1, 0),
        };
        t.record("k", 0, 100, SCAN_P0);
        t.record("k", 0, 100, other_scan);
        let c = t.snapshot();
        assert_eq!(cause_bytes(&c), [0, 100, 0]);
    }
}
