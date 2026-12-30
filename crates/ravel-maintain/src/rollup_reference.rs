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
