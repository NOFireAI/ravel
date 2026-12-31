//! What a resolve hands a reader of stored rollups (ADR-0118 decision (b)
//! steps 4 and 6): the rollup reference of the HEAD whose parts it served, and
//! the coverage digest of the entries it serves for each whole event hour.
//!
//! A stored hour is exact only while the digest the manifest lists for it is
//! the digest given here, so an hour with any doubt about its sources gets no
//! digest and is read raw.

use std::collections::BTreeMap;
use std::ops::Range;

use ravel_proto::catalog::v1::SnapshotRollupRef;
use ravel_types::TimeRange;

use crate::snapshot::SegmentRef;
use crate::snapshot_format::{HOUR_NS, overlapped_hours, rollup_coverage_digest};

/// The rollup manifest that goes with the parts one resolve served
/// ([`crate::SnapshotParts::rollup_reference`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RollupReference<'a> {
    /// The resolve was not asked for rollup coverage, or its signal is not
    /// metrics.
    NotCollected,
    /// The HEAD whose parts were served names no manifest, or nothing was
    /// served from parts, for which every whole hour gives
    /// [`NoRollupDigest::NotFromParts`].
    Absent,
    /// `SnapshotHead` field 14 of the HEAD whose parts were served.
    Named(&'a SnapshotRollupRef),
}

/// Why an event hour has no coverage digest
/// ([`crate::SnapshotParts::rollup_hour_digest`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoRollupDigest {
    /// The resolve was not asked for rollup coverage, or its signal is not
    /// metrics.
    NotCollected,
    /// The hour does not lie wholly inside the resolved time range.
    CutByRange,
    /// A segment that came from the listing or from a commit token overlaps
    /// the hour. A stored rollup cannot cover it.
    ListedSegment,
    /// The resolve served no ingest hour from snapshot parts: no usable HEAD,
    /// a part it could not read, or a watermark below the window.
    NotFromParts,
}

/// Event hours from `first_hour` up to the next run's, all with one set of
/// sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HourRun {
    first_hour: u32,
    digest: [u8; 32],
}

/// The rollup coverage one resolve collected. Event hours are hours since the
/// Unix epoch, hour `k` being `(kH, (k+1)H]`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RollupCoverage {
    /// The event hours wholly inside the resolved range.
    whole_hours: Range<u32>,
    reference: Option<SnapshotRollupRef>,
    /// Ascending, the first at the start of `whole_hours`. Empty when nothing
    /// was served from parts.
    runs: Vec<HourRun>,
    /// The hours a listed or token-resolved segment overlaps, as inclusive
    /// intervals: ascending, with a gap between any two.
    listed: Vec<(u32, u32)>,
}

impl RollupCoverage {
    /// Coverage of a resolve over `range` that served nothing from parts.
    pub(crate) fn new(range: TimeRange) -> Self {
        RollupCoverage {
            whole_hours: whole_hours(range),
            reference: None,
            runs: Vec::new(),
            listed: Vec::new(),
        }
    }

    /// The part of the inclusive hour range `hours` that lies in whole hours.
    pub(crate) fn whole_hours_of(&self, (first, last): (i64, i64)) -> Option<(u32, u32)> {
        let first = first.max(i64::from(self.whole_hours.start));
        let last = last.min(i64::from(self.whole_hours.end) - 1);
        if first > last {
            return None;
        }
        Some((u32::try_from(first).ok()?, u32::try_from(last).ok()?))
    }

    /// Records the parts served: the reference of the HEAD that names them, and
    /// for each entry served its content hash and the hours
    /// [`Self::whole_hours_of`] gave for it.
    pub(crate) fn serve_from_parts(
        &mut self,
        reference: Option<SnapshotRollupRef>,
        sources: &[((u32, u32), [u8; 32])],
    ) {
        self.reference = reference;
        self.runs = digest_runs(&self.whole_hours, sources).unwrap_or_default();
    }

    /// Takes the digest from every hour one of `segments`, which are in no part
    /// served, overlaps.
    pub(crate) fn remove_listed<'a>(&mut self, segments: impl Iterator<Item = &'a SegmentRef>) {
        let mut hours: Vec<(u32, u32)> = segments
            .filter_map(|s| {
                self.whole_hours_of(overlapped_hours(s.min_event_ts_ns, s.max_event_ts_ns))
            })
            .collect();
        hours.sort_unstable();
        hours.dedup_by(|next, kept| {
            let joins = next.0 <= kept.1 + 1;
            if joins {
                kept.1 = kept.1.max(next.1);
            }
            joins
        });
        hours.shrink_to_fit();
        self.listed = hours;
    }

    pub(crate) fn reference(&self) -> Option<&SnapshotRollupRef> {
        self.reference.as_ref()
    }

    pub(crate) fn hour_digest(&self, event_hour: u32) -> Result<[u8; 32], NoRollupDigest> {
        if !self.whole_hours.contains(&event_hour) {
            return Err(NoRollupDigest::CutByRange);
        }
        let after = self.runs.partition_point(|r| r.first_hour <= event_hour);
        let Some(run) = self.runs[..after].last() else {
            return Err(NoRollupDigest::NotFromParts);
        };
        let after = self.listed.partition_point(|l| l.0 <= event_hour);
        match self.listed[..after].last() {
            Some(&(_, last)) if event_hour <= last => Err(NoRollupDigest::ListedSegment),
            _ => Ok(run.digest),
        }
    }

    /// The heap bytes a shared `RollupCoverage` holds, itself included.
    pub(crate) fn heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .reference
                .as_ref()
                .map_or(0, |r| r.key.capacity() + r.blake3.capacity())
            + self.runs.capacity() * std::mem::size_of::<HourRun>()
            + self.listed.capacity() * std::mem::size_of::<(u32, u32)>()
    }
}

/// The event hours `(kH, (k+1)H]` that lie wholly inside `range`, which is
/// closed at both ends: `kH + 1 >= start_ns` and `(k+1)H <= end_ns`.
fn whole_hours(range: TimeRange) -> Range<u32> {
    let bound = range.start_ns.saturating_sub(1);
    let start = bound.div_euclid(HOUR_NS) + i64::from(bound.rem_euclid(HOUR_NS) != 0);
    let end = range.end_ns.div_euclid(HOUR_NS);
    let hour = |h: i64| u32::try_from(h.max(0)).unwrap_or(u32::MAX);
    hour(start)..hour(end)
}

/// The digest of every hour of `hours`, one run for each stretch of hours with
/// the same sources, so the result grows with the number of sources and not
/// with the length of the range. `None` only if a digest is refused, which
/// leaves the hours without one.
fn digest_runs(hours: &Range<u32>, sources: &[((u32, u32), [u8; 32])]) -> Option<Vec<HourRun>> {
    let mut edges: Vec<(u32, bool, [u8; 32])> = sources
        .iter()
        .flat_map(|&((first, last), hash)| [(first, true, hash), (last + 1, false, hash)])
        .collect();
    edges.sort_unstable();
    let mut edges = edges.into_iter().peekable();
    // How many sources hold each hash: equal hashes count once in a digest.
    let mut held: BTreeMap<[u8; 32], usize> = BTreeMap::new();
    let mut hashes: Vec<[u8; 32]> = Vec::new();
    let mut runs = Vec::new();
    let mut first_hour = hours.start;
    while first_hour < hours.end {
        while let Some((_, starts, hash)) = edges.next_if(|edge| edge.0 <= first_hour) {
            let count = held.entry(hash).or_default();
            if starts {
                *count += 1;
            } else if *count > 1 {
                *count -= 1;
            } else {
                held.remove(&hash);
            }
        }
        hashes.clear();
        hashes.extend(held.keys());
        runs.push(HourRun {
            first_hour,
            digest: rollup_coverage_digest(&hashes)?,
        });
        first_hour = edges.peek().map_or(hours.end, |edge| edge.0);
    }
    runs.shrink_to_fit();
    Some(runs)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    /// One source that spans the whole time axis and one of an hour cost three
    /// runs, not one for each of the 2.5 million hours.
    #[test]
    fn an_unbounded_range_costs_one_run_for_each_change_of_sources() {
        let mut coverage = RollupCoverage::new(TimeRange {
            start_ns: i64::MIN,
            end_ns: i64::MAX,
        });
        let all = coverage
            .whole_hours_of(overlapped_hours(i64::MIN, i64::MAX))
            .expect("hours");
        assert_eq!(all, (0, 2_562_046));
        coverage.serve_from_parts(None, &[(all, [2; 32]), ((100, 100), [1; 32])]);
        assert_eq!(coverage.runs.len(), 3);
        let both = rollup_coverage_digest(&[[1; 32], [2; 32]]);
        let one = rollup_coverage_digest(&[[2; 32]]);
        for (hour, digest) in [(0, one), (99, one), (100, both), (101, one)] {
            assert_eq!(coverage.hour_digest(hour).ok(), digest, "{hour}");
        }
        assert_eq!(coverage.hour_digest(2_562_046).ok(), one);
        assert_eq!(
            coverage.hour_digest(2_562_047),
            Err(NoRollupDigest::CutByRange)
        );
        assert_eq!(
            coverage.heap_bytes(),
            std::mem::size_of::<RollupCoverage>() + 3 * 36
        );
    }
}
