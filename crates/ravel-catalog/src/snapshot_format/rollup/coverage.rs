//! Source coverage of a rollup's event hours (ADR-0118 decision (a), "Source
//! coverage, and how a day finds its parts").
//!
//! This is the one definition of which snapshot entries an event hour's rows
//! are computed from. The day build, the fold that carries a manifest forward
//! and the erasure completion check of ravel-maintain all call it, so a digest
//! one of them accepts is the digest the others accept. A resolve that collects
//! rollup coverage selects through the same `source_hours`, over the entries it
//! reads.
//!
//! - An event hour is left-open and right-closed, `(kH, (k+1)H]`. An entry
//!   whose last sample is exactly at `kH` is no source of hour `k`; one whose
//!   first sample is exactly at `(k+1)H` is.
//! - An entry is a source of every hour its event-time bounds overlap,
//!   whatever its shard, level or snapshot part.
//! - An entry of an ingest hour that its part's reference lists in
//!   `retired_hours` is no source, as a resolve skips it.
//! - Sources are a set of content hashes: two entries with equal hashes count
//!   once.

use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotPartRef};

use super::{
    HOUR_NS, ROLLUP_HOURS_PER_DAY, RollupDay, RollupFormatError, check_day, fixed,
    rollup_coverage_digest,
};

/// The first and last event hour, in hours since the Unix epoch, that samples
/// between `min_ts_ns` and `max_ts_ns`, both included, can sit in. A sample
/// exactly at `kH` is in hour `k - 1`, since hour `k` is `(kH, (k+1)H]`.
pub(crate) fn overlapped_hours(min_ts_ns: i64, max_ts_ns: i64) -> (i64, i64) {
    let hour_of = |ts_ns: i64| ts_ns.saturating_sub(1).div_euclid(HOUR_NS);
    (hour_of(min_ts_ns), hour_of(max_ts_ns))
}

/// The event hours `entry` is a source of, as [`overlapped_hours`], or `None`
/// for an entry of an ingest hour in `retired_hours`, the list of its part's
/// reference. The day build and a resolve both select through this.
pub(crate) fn source_hours(entry: &SnapshotEntry, retired_hours: &[u32]) -> Option<(i64, i64)> {
    retired_hours
        .binary_search(&entry.ingest_hour_bucket)
        .is_err()
        .then(|| overlapped_hours(entry.min_event_ts_ns, entry.max_event_ts_ns))
}

/// The sources of each event hour of `day` (unix days): content hashes,
/// strictly ascending, so [`rollup_coverage_digest`] accepts every list. See
/// the module docs for the rule. `parts` is every snapshot part one HEAD
/// names, each with that HEAD's reference to it.
pub fn rollup_day_sources<'a>(
    day: u32,
    parts: impl IntoIterator<Item = (&'a SnapshotPartRef, &'a [SnapshotEntry])>,
) -> Result<[Vec<[u8; 32]>; ROLLUP_HOURS_PER_DAY], RollupFormatError> {
    Ok(select_day_sources(day, parts)?.hours)
}

/// What [`select_day_sources`] chose for one day.
pub(crate) struct DaySources<'a> {
    /// The result of [`rollup_day_sources`].
    pub(crate) hours: [Vec<[u8; 32]>; ROLLUP_HOURS_PER_DAY],
    /// The entries behind those hashes, in the order given. Two of them can
    /// have equal hashes.
    pub(crate) entries: Vec<&'a SnapshotEntry>,
    /// Every retired ingest hour of every part given, unordered.
    pub(crate) retired_hours: Vec<u32>,
}

/// [`rollup_day_sources`] with the entries it chose, so a builder reads the
/// set its digests name.
pub(crate) fn select_day_sources<'a>(
    day: u32,
    parts: impl IntoIterator<Item = (&'a SnapshotPartRef, &'a [SnapshotEntry])>,
) -> Result<DaySources<'a>, RollupFormatError> {
    check_day(day)?;
    let day_start = i64::from(day) * ROLLUP_HOURS_PER_DAY as i64;
    let mut sources: [Vec<[u8; 32]>; ROLLUP_HOURS_PER_DAY] = Default::default();
    let mut chosen = Vec::new();
    let mut retired_hours = Vec::new();
    for (part_ref, entries) in parts {
        retired_hours.extend_from_slice(&part_ref.retired_hours);
        for entry in entries {
            let Some((first, last)) = source_hours(entry, &part_ref.retired_hours) else {
                continue;
            };
            let first = first.max(day_start);
            let last = last.min(day_start + ROLLUP_HOURS_PER_DAY as i64 - 1);
            if first > last {
                continue;
            }
            let content_hash = fixed("snapshot entry content_hash", &entry.content_hash)?;
            for hour in first..=last {
                sources[(hour - day_start) as usize].push(content_hash);
            }
            chosen.push(entry);
        }
    }
    for hashes in &mut sources {
        hashes.sort_unstable();
        hashes.dedup();
    }
    Ok(DaySources {
        hours: sources,
        entries: chosen,
        retired_hours,
    })
}

/// The event hours of `listed`, ascending, whose coverage digest is not the
/// one `parts` give. Empty for a day that is current. `parts` as in
/// [`rollup_day_sources`].
pub fn stale_rollup_hours<'a>(
    listed: &RollupDay,
    parts: impl IntoIterator<Item = (&'a SnapshotPartRef, &'a [SnapshotEntry])>,
) -> Result<Vec<usize>, RollupFormatError> {
    let sources = rollup_day_sources(listed.day, parts)?;
    Ok(sources
        .iter()
        .zip(&listed.coverage_digests)
        .enumerate()
        .filter(|(_, (hashes, digest))| rollup_coverage_digest(hashes).as_ref() != Some(*digest))
        .map(|(hour, _)| hour)
        .collect())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const DAY: u32 = 20_000;
    const DAY_START_NS: i64 = DAY as i64 * 24 * HOUR_NS;

    /// Content hash `[n; 32]`, bounds as offsets from the start of [`DAY`].
    fn entry(n: u8, ingest_hour_bucket: u32, min_ns: i64, max_ns: i64) -> SnapshotEntry {
        SnapshotEntry {
            ingest_hour_bucket,
            content_hash: vec![n; 32],
            min_event_ts_ns: DAY_START_NS + min_ns,
            max_event_ts_ns: DAY_START_NS + max_ns,
            ..Default::default()
        }
    }

    fn retiring(retired_hours: Vec<u32>) -> SnapshotPartRef {
        SnapshotPartRef {
            retired_hours,
            ..Default::default()
        }
    }

    fn sources(parts: &[(SnapshotPartRef, Vec<SnapshotEntry>)]) -> Vec<Vec<[u8; 32]>> {
        rollup_day_sources(DAY, parts.iter().map(|(r, e)| (r, e.as_slice())))
            .expect("hashes of 32 bytes")
            .to_vec()
    }

    /// One list per event hour, empty where `named` has none.
    fn by_hour(named: &[(usize, &[u8])]) -> Vec<Vec<[u8; 32]>> {
        let mut hours = vec![Vec::new(); ROLLUP_HOURS_PER_DAY];
        for (hour, ns) in named {
            hours[*hour] = ns.iter().map(|&n| [n; 32]).collect();
        }
        hours
    }

    #[test]
    fn the_hour_boundary_is_left_open() {
        // Hour 5 is (5H, 6H].
        let (start, end) = (5 * HOUR_NS, 6 * HOUR_NS);
        let entries = vec![
            entry(1, 0, start - 10, start),
            entry(2, 0, start + 1, start + 1),
            entry(3, 0, end, end),
            entry(4, 0, end, end + 10),
            entry(5, 0, end + 1, end + 10),
            // Midnight at the start of the day belongs to the day before, and
            // midnight at its end to hour 23.
            entry(6, 0, -10, 0),
            entry(7, 0, 24 * HOUR_NS, 24 * HOUR_NS),
            entry(8, 0, 24 * HOUR_NS + 1, 24 * HOUR_NS + 1),
        ];
        assert_eq!(
            sources(&[(retiring(Vec::new()), entries)]),
            by_hour(&[(4, &[1]), (5, &[2, 3, 4]), (6, &[4, 5]), (23, &[7])])
        );
    }

    #[test]
    fn sources_are_an_ascending_set_over_every_part_and_shard() {
        let mut other_shard = entry(1, 0, 1, 2 * HOUR_NS);
        other_shard.shard = 7;
        let parts = [
            (
                retiring(Vec::new()),
                vec![entry(9, 0, 1, 1), entry(4, 0, 1, 1)],
            ),
            (retiring(Vec::new()), vec![entry(4, 1, 2, 2), other_shard]),
        ];
        assert_eq!(sources(&parts), by_hour(&[(0, &[1, 4, 9]), (1, &[1])]));
    }

    #[test]
    fn an_entry_of_a_retired_hour_is_no_source() {
        let parts = [
            (
                retiring(vec![3]),
                vec![entry(1, 3, 1, 1), entry(2, 4, 1, 1)],
            ),
            (retiring(Vec::new()), vec![entry(5, 3, 1, 1)]),
        ];
        assert_eq!(sources(&parts), by_hour(&[(0, &[2, 5])]));
    }

    #[test]
    fn a_day_out_of_range_and_a_short_hash_are_refused() {
        let day = super::super::ROLLUP_MAX_DAY + 1;
        assert_eq!(
            rollup_day_sources(day, []),
            Err(RollupFormatError::DayOutOfRange(day))
        );
        let mut short = entry(1, 0, 1, 1);
        short.content_hash.pop();
        assert_eq!(
            rollup_day_sources(DAY, [(&retiring(Vec::new()), &[short][..])]),
            Err(RollupFormatError::BadLen {
                field: "snapshot entry content_hash",
                expected: 32,
                actual: 31,
            })
        );
    }

    #[test]
    fn stale_hours_are_those_whose_digest_differs() {
        let part = (retiring(Vec::new()), vec![entry(1, 0, 1, 2 * HOUR_NS)]);
        let empty = rollup_coverage_digest(&[]).expect("ascending");
        let mut listed = RollupDay {
            day: DAY,
            coverage_digests: [empty; ROLLUP_HOURS_PER_DAY],
            min_ingest_hour: 0,
            max_ingest_hour: 0,
            parts: Vec::new(),
        };
        let stale = |listed: &RollupDay| {
            stale_rollup_hours(listed, [(&part.0, part.1.as_slice())]).expect("comparable")
        };
        assert_eq!(stale(&listed), vec![0, 1]);
        listed.coverage_digests[0] = rollup_coverage_digest(&[[1; 32]]).expect("ascending");
        listed.coverage_digests[1] = listed.coverage_digests[0];
        assert_eq!(stale(&listed), Vec::<usize>::new());
    }
}
