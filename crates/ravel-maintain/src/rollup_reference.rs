//! The rollup manifest a catalog HEAD names (`SnapshotHead` field 14,
//! ADR-0118), as the two maintenance passes that decide from it read it: the
//! catalog sweep adds the parts it lists to its reference set, and the erasure
//! completion check compares the coverage digests of its days with HEAD's own
//! snapshot entries (ADR-4747, metrics rollup amendment).

use std::sync::Arc;

use ravel_catalog::{
    DecodedPart, ROLLUP_HOURS_PER_DAY, RollupFormatError, RollupManifest, decode_rollup_manifest,
    rollup_coverage_digest,
};
use ravel_cpu_gate::ReadSite;
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_proto::catalog::v1::{SnapshotPartRef, SnapshotRollupRef};
use ravel_types::{TenantHash, TimeRange};

use crate::config::NS_PER_HOUR;
use crate::error::{MaintainError, Result};
use crate::read_gate::MaintainReadGate;

/// Why a rollup manifest that HEAD names cannot be used. Both passes fail
/// closed on every variant and neither retries within the pass.
#[derive(Debug, thiserror::Error)]
pub enum RollupManifestUnusable {
    #[error("the store does not hold it")]
    NotFound,
    /// Any GET failure other than not-found.
    #[error("its GET failed: {0}")]
    GetFailed(#[source] StoreError),
    #[error("it is {actual} bytes long and HEAD names {expected}")]
    SizeMismatch { expected: u64, actual: u64 },
    #[error("its blake3 is not the one HEAD names")]
    HashMismatch,
    /// The bytes are the ones HEAD names, and a section fails its crc32c.
    #[error("{0}")]
    ChecksumMismatch(#[source] RollupFormatError),
    /// [`RollupFormatError::is_newer_format_version`] holds, for the manifest
    /// itself or for a part it lists.
    #[error("a newer build wrote it: {0}")]
    NewerVersion(#[source] RollupFormatError),
    #[error("it does not decode: {0}")]
    Undecodable(#[source] RollupFormatError),
    #[error("its header names tenant {actual}")]
    ForeignTenant { actual: String },
}

impl RollupManifestUnusable {
    /// The cause as the log lines print it.
    pub fn cause(&self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::GetFailed(_) => "get_failed",
            Self::SizeMismatch { .. } => "size_mismatch",
            Self::HashMismatch => "hash_mismatch",
            Self::ChecksumMismatch(_) => "checksum_mismatch",
            Self::NewerVersion(_) => "newer_version",
            Self::Undecodable(_) => "undecodable",
            Self::ForeignTenant { .. } => "foreign_tenant",
        }
    }

    fn from_decode(error: RollupFormatError) -> Self {
        if error.is_newer_format_version() {
            return Self::NewerVersion(error);
        }
        match error {
            RollupFormatError::ChecksumMismatch { .. } => Self::ChecksumMismatch(error),
            _ => Self::Undecodable(error),
        }
    }
}

/// One GET of the manifest `reference` names, checked against the reference's
/// size and blake3 and against `tenant`, and decoded. The outer `Err` is the
/// read gate returning no result.
pub(crate) async fn read_rollup_manifest(
    store: &dyn ObjectStoreBackend,
    read_gate: &MaintainReadGate,
    tenant: &TenantHash,
    reference: &SnapshotRollupRef,
) -> Result<std::result::Result<RollupManifest, RollupManifestUnusable>> {
    let data = match store.get(&reference.key, GetRange::Full).await {
        Ok(got) => got.data,
        Err(StoreError::NotFound) => return Ok(Err(RollupManifestUnusable::NotFound)),
        Err(error) => return Ok(Err(RollupManifestUnusable::GetFailed(error))),
    };
    let actual = data.len() as u64;
    let expected = reference.size;
    let blake3 = reference.blake3.clone();
    let tenant = *tenant;
    read_gate
        .run(ReadSite::Reachability, actual, move || {
            if actual != expected {
                return Err(RollupManifestUnusable::SizeMismatch { expected, actual });
            }
            if blake3::hash(&data).as_bytes().as_slice() != blake3.as_slice() {
                return Err(RollupManifestUnusable::HashMismatch);
            }
            let manifest =
                decode_rollup_manifest(&data).map_err(RollupManifestUnusable::from_decode)?;
            if manifest.tenant_hash != tenant.0 {
                return Err(RollupManifestUnusable::ForeignTenant {
                    actual: hex::encode(manifest.tenant_hash),
                });
            }
            Ok(manifest)
        })
        .await
}

/// Which half of the rollup condition withheld a `.done`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RollupHold {
    /// The manifest lists a day whose ingest-hour range holds the rewritten
    /// bucket and one of whose coverage digests is not the one HEAD's entries
    /// give.
    StaleDay,
    /// The manifest could not be read ([`RollupManifestUnusable`]).
    ManifestUnreadable,
}

impl RollupHold {
    /// The `cause` field of the WARN line that reports the hold.
    pub fn cause(self) -> &'static str {
        match self {
            RollupHold::StaleDay => "stale_rollup_day",
            RollupHold::ManifestUnreadable => "rollup_manifest_unreadable",
        }
    }
}

/// A day a manifest lists with at least one hour whose digest is not the one
/// HEAD's entries give.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StaleRollupDay {
    /// Unix days.
    pub(crate) day: u32,
    pub(crate) min_ingest_hour: u32,
    pub(crate) max_ingest_hour: u32,
    /// The event hours of the day that differ, ascending.
    pub(crate) hours: Vec<usize>,
}

/// The nanoseconds of event hour `hour` of `day`. A rollup hour is left-open
/// and right-closed, `(start, start + 1 h]`, and [`TimeRange`] is closed.
fn event_hour(day: u32, hour: usize) -> TimeRange {
    let start_ns = (i64::from(day) * 24 + hour as i64) * NS_PER_HOUR;
    TimeRange {
        start_ns: start_ns + 1,
        end_ns: start_ns + NS_PER_HOUR,
    }
}

/// The days of `manifest` that are stale against `parts`, every snapshot part
/// one HEAD names with its reference.
///
/// The sources of an event hour are the entries whose event-time bounds
/// overlap it ([`TimeRange::overlaps`], the test a resolve applies), less those
/// of an ingest hour the part's reference lists in `retired_hours`. They are a
/// set of content hashes: two entries with equal hashes count once, since a
/// coverage digest takes a strictly ascending list.
pub(crate) fn stale_rollup_days(
    manifest: &RollupManifest,
    parts: &[(SnapshotPartRef, Arc<DecodedPart>)],
) -> Result<Vec<StaleRollupDay>> {
    let mut sources: Vec<[Vec<[u8; 32]>; ROLLUP_HOURS_PER_DAY]> =
        manifest.days.iter().map(|_| Default::default()).collect();
    for (part_ref, part) in parts {
        for entry in &part.entries {
            if part_ref
                .retired_hours
                .binary_search(&entry.ingest_hour_bucket)
                .is_ok()
            {
                continue;
            }
            let content_hash: [u8; 32] =
                entry.content_hash.as_slice().try_into().map_err(|_| {
                    MaintainError::Invariant(format!(
                        "erasure completion: an entry of snapshot part {} has a content hash of \
                         {} bytes",
                        part_ref.key,
                        entry.content_hash.len()
                    ))
                })?;
            let span = TimeRange {
                start_ns: entry.min_event_ts_ns,
                end_ns: entry.max_event_ts_ns,
            };
            let first = manifest.days.partition_point(|d| {
                event_hour(d.day, ROLLUP_HOURS_PER_DAY - 1).end_ns < span.start_ns
            });
            for (day, hours) in manifest.days.iter().zip(&mut sources).skip(first) {
                if event_hour(day.day, 0).start_ns > span.end_ns {
                    break;
                }
                for (hour, hashes) in hours.iter_mut().enumerate() {
                    if event_hour(day.day, hour).overlaps(&span) {
                        hashes.push(content_hash);
                    }
                }
            }
        }
    }
    let mut stale = Vec::new();
    for (day, hours) in manifest.days.iter().zip(&mut sources) {
        let differing: Vec<usize> = hours
            .iter_mut()
            .zip(&day.coverage_digests)
            .enumerate()
            .filter_map(|(hour, (hashes, listed))| {
                hashes.sort_unstable();
                hashes.dedup();
                (rollup_coverage_digest(hashes).as_ref() != Some(listed)).then_some(hour)
            })
            .collect();
        if !differing.is_empty() {
            stale.push(StaleRollupDay {
                day: day.day,
                min_ingest_hour: day.min_ingest_hour,
                max_ingest_hour: day.max_ingest_hour,
                hours: differing,
            });
        }
    }
    Ok(stale)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use ravel_catalog::{PartLimits, RollupDay, decode_part, encode_part};
    use ravel_proto::catalog::v1::SnapshotEntry;

    use super::*;

    const DAY: u32 = 20_000;

    /// An entry with content hash `[n; 32]` of ingest hour `ingest_hour` whose
    /// samples span `min_ns..=max_ns`, both offsets from the start of [`DAY`].
    fn entry(n: u8, writer_seq: u64, ingest_hour: u32, min_ns: i64, max_ns: i64) -> SnapshotEntry {
        let start = i64::from(DAY) * 24 * NS_PER_HOUR;
        SnapshotEntry {
            level: 0,
            shard: 0,
            ingest_hour_bucket: ingest_hour,
            writer_id: vec![1; 16],
            writer_epoch: 1,
            writer_seq,
            content_hash: vec![n; 32],
            object_size: 1,
            min_event_ts_ns: start + min_ns,
            max_event_ts_ns: start + max_ns,
            sample_count: 1,
            series_count: 1,
            segment_format_version: 7,
            created_unix_ns: 0,
            declared_column_stats: Vec::new(),
        }
    }

    fn part(
        entries: &[SnapshotEntry],
        retired_hours: Vec<u32>,
    ) -> (SnapshotPartRef, Arc<DecodedPart>) {
        let watermark = (DAY + 1) * 24;
        let bytes = encode_part([0; 16], 0, 1, watermark, entries).expect("part encodes");
        let part = decode_part(&bytes, &PartLimits::default()).expect("part decodes");
        let part_ref = SnapshotPartRef {
            key: "part".to_string(),
            retired_hours,
            ..Default::default()
        };
        (part_ref, Arc::new(part))
    }

    /// A manifest of [`DAY`] whose sources are `sources`, by event hour, and
    /// nothing in every other hour.
    fn manifest(sources: &[(usize, &[[u8; 32]])]) -> RollupManifest {
        let empty = rollup_coverage_digest(&[]).expect("ascending");
        let mut coverage_digests = [empty; ROLLUP_HOURS_PER_DAY];
        for (hour, hashes) in sources {
            coverage_digests[*hour] = rollup_coverage_digest(hashes).expect("ascending");
        }
        RollupManifest {
            tenant_hash: [0; 16],
            days: vec![RollupDay {
                day: DAY,
                coverage_digests,
                min_ingest_hour: DAY * 24,
                max_ingest_hour: DAY * 24 + 23,
                parts: Vec::new(),
            }],
        }
    }

    /// The hours of [`DAY`] that `sources` states wrongly for `parts`.
    fn stale_hours(
        sources: &[(usize, &[[u8; 32]])],
        parts: &[(SnapshotPartRef, Arc<DecodedPart>)],
    ) -> Vec<usize> {
        let stale = stale_rollup_days(&manifest(sources), parts).expect("hashes of 32 bytes");
        stale.into_iter().flat_map(|day| day.hours).collect()
    }

    /// A sample exactly on an hour's end belongs to that hour, one nanosecond
    /// later to the next, and one at the day's start to the day before.
    #[test]
    fn an_event_hour_is_left_open_and_right_closed() {
        let hour = DAY * 24;
        let parts = [part(
            &[
                entry(1, 1, hour, NS_PER_HOUR, NS_PER_HOUR),
                entry(2, 2, hour, NS_PER_HOUR + 1, NS_PER_HOUR + 1),
                entry(3, 3, hour, 0, 0),
                entry(4, 4, hour, 24 * NS_PER_HOUR, 24 * NS_PER_HOUR),
                entry(5, 5, hour, 24 * NS_PER_HOUR + 1, 24 * NS_PER_HOUR + 1),
            ],
            Vec::new(),
        )];
        let sources: [(usize, &[[u8; 32]]); 3] =
            [(0, &[[1; 32]]), (1, &[[2; 32]]), (23, &[[4; 32]])];
        assert_eq!(stale_hours(&sources, &parts), Vec::<usize>::new());
        assert_eq!(stale_hours(&[], &parts), vec![0, 1, 23]);
    }

    /// An entry is a source of every hour its bounds reach, and two entries of
    /// one content hash, in one part or in two, count once.
    #[test]
    fn a_source_counts_once_in_every_hour_it_reaches() {
        let hour = DAY * 24;
        let spanning = |seq| entry(9, seq, hour, NS_PER_HOUR, 3 * NS_PER_HOUR);
        let parts = [
            part(&[spanning(1), spanning(2)], Vec::new()),
            part(&[spanning(3), entry(4, 4, hour, 1, 1)], Vec::new()),
        ];
        let nine: &[[u8; 32]] = &[[9; 32]];
        let sources = [(0, [[4; 32], [9; 32]].as_slice()), (1, nine), (2, nine)];
        assert_eq!(stale_hours(&sources, &parts), Vec::<usize>::new());
    }

    /// A resolve skips an entry of an ingest hour its part's reference retires,
    /// so the entry is no source; the same hour in another part still is.
    #[test]
    fn an_entry_of_a_retired_hour_is_no_source() {
        let hour = DAY * 24;
        let live = [part(&[entry(1, 1, hour, 1, 1)], Vec::new())];
        let retired = [
            part(&[entry(1, 1, hour, 1, 1)], vec![hour]),
            part(&[entry(2, 2, hour, 1, 1)], Vec::new()),
        ];
        assert_eq!(stale_hours(&[(0, &[[1; 32]])], &live), Vec::<usize>::new());
        assert_eq!(
            stale_hours(&[(0, &[[2; 32]])], &retired),
            Vec::<usize>::new()
        );
    }
}
