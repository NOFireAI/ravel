//! Per-statement re-fetch accounting (issue #5093): the object-store bytes and
//! GETs a statement fetches more than once for the same object.
//!
//! Accounting only: nothing here changes what is fetched. Every live GET the
//! RLOG fetcher issues ([`crate::LogSegmentFetcher`] and its
//! [`crate::BlockRangeFetcher`]) reports its byte interval to the
//! [`RefetchScope`] the fetcher carries, when it carries one. The tracker keeps,
//! per object key, the union of the intervals this statement has fetched, each
//! byte tagged with the phase and partition of the GET that first fetched it.
//! A GET whose interval overlaps that union adds the overlapping bytes to its
//! phase's re-fetch bytes and one to its phase's re-fetch GETs, and splits the
//! overlapping bytes by [`RefetchCause`]. Overlap is against the union, so
//! three reads of the same bytes count those bytes twice.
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

use crate::phase_accounting::QueryPhase;

/// The most intervals one statement's tracker stores, across every object.
pub const REFETCH_MAX_INTERVALS: usize = 1 << 17;

/// The most intervals one statement's tracker stores for one object.
pub const REFETCH_MAX_INTERVALS_PER_OBJECT: usize = 1 << 13;

/// Why a re-fetched byte was already this statement's: how the GET that
/// re-fetched it relates to the GET that first fetched it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefetchCause {
    /// The first fetch was in another [`QueryPhase`] (a plan read, then a
    /// scan read of the same bytes).
    OtherPhase,
    /// Same phase, another partition (two partitions opening one object).
    OtherPartition,
    /// Same phase, same partition.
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

/// The phase and partition a GET was issued under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Origin {
    phase: QueryPhase,
    partition: Option<usize>,
}

impl Origin {
    /// How a GET from `self` relates to one from `first`.
    fn cause_against(self, first: Origin) -> RefetchCause {
        if self.phase != first.phase {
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
    /// Re-fetched bytes per [`QueryPhase`], indexed by [`QueryPhase::index`].
    phase_bytes: [u64; QueryPhase::ALL.len()],
    /// GETs that re-fetched any byte, per phase, same indexing.
    phase_gets: [u64; QueryPhase::ALL.len()],
    /// Re-fetched bytes per [`RefetchCause`], indexed by
    /// [`RefetchCause::index`]. Sums to the per-phase bytes.
    cause_bytes: [u64; RefetchCause::ALL.len()],
    /// GETs the bound kept the tracker from storing or comparing.
    pub unattributed_gets: u64,
    /// Wire bytes of those GETs.
    pub unattributed_bytes: u64,
}

impl RefetchCounts {
    /// Re-fetched wire bytes charged to `phase`.
    #[must_use]
    pub fn phase_bytes(&self, phase: QueryPhase) -> u64 {
        self.phase_bytes[phase.index()]
    }

    /// GETs charged to `phase` that re-fetched at least one byte.
    #[must_use]
    pub fn phase_gets(&self, phase: QueryPhase) -> u64 {
        self.phase_gets[phase.index()]
    }

    /// Re-fetched wire bytes of `cause`.
    #[must_use]
    pub fn cause_bytes(&self, cause: RefetchCause) -> u64 {
        self.cause_bytes[cause.index()]
    }

    /// Re-fetched wire bytes across every phase.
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
            let phase = origin.phase.index();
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

/// The tracker a fetcher reports its GETs to, and the partition those GETs are
/// issued for. A fetcher carries one through
/// [`crate::LogSegmentFetcher::with_refetch_scope`]; one that carries none
/// tracks nothing.
#[derive(Debug, Clone)]
pub struct RefetchScope {
    tracker: Arc<RefetchTracker>,
    partition: Option<usize>,
}

impl RefetchScope {
    pub(crate) fn new(tracker: Arc<RefetchTracker>, partition: Option<usize>) -> Self {
        RefetchScope { tracker, partition }
    }

    /// Record one live GET of `key` for `range` that returned `len` bytes of
    /// an object of `total_size` bytes, issued under `phase`.
    pub fn record_get(
        &self,
        key: &str,
        range: &GetRange,
        len: u64,
        total_size: u64,
        phase: QueryPhase,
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
                phase,
                partition: self.partition,
            },
        );
    }
}

/// [`RefetchScope::record_get`] when `scope` is set.
pub(crate) fn note_get(
    scope: Option<&RefetchScope>,
    key: &str,
    range: &GetRange,
    len: u64,
    total_size: u64,
    phase: QueryPhase,
) {
    if let Some(scope) = scope {
        scope.record_get(key, range, len, total_size, phase);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const SCAN_P0: Origin = Origin {
        phase: QueryPhase::Scan,
        partition: Some(0),
    };
    const SCAN_P1: Origin = Origin {
        phase: QueryPhase::Scan,
        partition: Some(1),
    };
    const PLAN: Origin = Origin {
        phase: QueryPhase::Plan,
        partition: Some(0),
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
    /// the overlap is `OtherPhase` and is charged to the scan phase, the phase
    /// that issued the re-fetching GET. The uncovered tail is stored under the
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
        let scope = RefetchScope::new(Arc::clone(&tracker), Some(0));
        scope.record_get("k", &GetRange::Suffix(40), 40, 1_000, QueryPhase::Plan);
        scope.record_get(
            "k",
            &GetRange::Range(950, 1_000),
            50,
            1_000,
            QueryPhase::Scan,
        );
        scope.record_get("k", &GetRange::Full, 1_000, 1_000, QueryPhase::Scan);
        let c = tracker.snapshot();
        // The range re-reads [960,1000) of the plan's suffix; the full GET
        // re-reads [950,1000).
        assert_eq!(c.phase_bytes(QueryPhase::Scan), 90);
        assert_eq!(c.cause_bytes(RefetchCause::OtherPhase), 80);
        assert_eq!(c.cause_bytes(RefetchCause::SamePartition), 10);
    }
}
