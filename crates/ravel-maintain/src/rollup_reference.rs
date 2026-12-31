//! The rollup manifest a catalog HEAD names (`SnapshotHead` field 14,
//! ADR-0118), as the two maintenance passes that decide from it read it: the
//! catalog sweep adds the parts it lists to its reference set, and the erasure
//! completion check compares the coverage digests of its days with HEAD's own
//! snapshot entries (ADR-4747, metrics rollup amendment).

use ravel_catalog::{
    ROLLUP_HOURS_PER_DAY, RollupFormatError, RollupManifest, decode_rollup_manifest,
};
use ravel_cpu_gate::ReadSite;
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_proto::catalog::v1::SnapshotRollupRef;
use ravel_proto::commit::v1::ErasureRequest;
use ravel_types::TenantHash;

use crate::config::NS_PER_HOUR;
use crate::erasure_rewrite::window_overlaps;
use crate::error::Result;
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

/// What the rollup condition needs of one pending request: its id and its
/// event-time window. The predicate, which holds the subject, stays out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RollupScope {
    pub(crate) request_id: String,
    window_start_ns: i64,
    window_end_ns: i64,
}

impl RollupScope {
    pub(crate) fn from_request(request: &ErasureRequest) -> Self {
        Self {
            request_id: request.request_id.clone(),
            window_start_ns: request.window_start_ns,
            window_end_ns: request.window_end_ns,
        }
    }

    /// Whether the request can erase a sample of event day `day` (unix days).
    /// Event hours are left-open and right-closed (ADR-0118 decision (a)), so
    /// the sample at midnight belongs to the day it ends.
    pub(crate) fn covers_day(&self, day: u32) -> bool {
        let start_ns = |day: i64| {
            day.saturating_mul(ROLLUP_HOURS_PER_DAY as i64)
                .saturating_mul(NS_PER_HOUR)
        };
        let day = i64::from(day);
        window_overlaps(
            (self.window_start_ns, self.window_end_ns),
            start_ns(day).saturating_add(1),
            start_ns(day + 1),
        )
    }
}

/// Why the rollup condition withheld a `.done`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RollupHold {
    /// The manifest lists a day the request's scope covers, whose ingest-hour
    /// range holds the judged bucket and one of whose coverage digests is not
    /// the one HEAD's entries give.
    StaleDay,
    /// The manifest could not be read ([`RollupManifestUnusable`]).
    ManifestUnreadable,
    /// HEAD, or a snapshot part it names, is present and could not be used, so
    /// whether it names a manifest, or which entries a day is compared with, is
    /// not known.
    HeadUnreadable,
}

impl RollupHold {
    /// The `cause` field of the WARN line that reports the hold.
    pub fn cause(self) -> &'static str {
        match self {
            RollupHold::StaleDay => "stale_rollup_day",
            RollupHold::ManifestUnreadable => "rollup_manifest_unreadable",
            RollupHold::HeadUnreadable => "catalog_head_unreadable",
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use bytes::Bytes;
    use ravel_catalog::{
        HEAD_FORMAT_VERSION_3, PartLimits, RollupDay, RollupPartRef, decode_part, encode_part,
        encode_rollup_manifest, rollup_coverage_digest, rollup_day_sources,
        rollup_manifest_object_key, rollup_part_object_key,
    };
    use ravel_object_store::PutOptions;
    use ravel_object_store::memory::MemoryStore;
    use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotHead, SnapshotPartRef};
    use ravel_types::{SeriesId, Signal};

    use super::*;
    use crate::reachability::SnapshotReachability;

    const DAY: u32 = 20_000;
    const TENANT: TenantHash = TenantHash([0x5a; 16]);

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

    /// The hold the completion check of `ingest_hour` finds for a request
    /// without a window, over a HEAD that names `parts` and a manifest of `day`
    /// alone.
    async fn hold(
        day: RollupDay,
        parts: &[(SnapshotPartRef, Vec<SnapshotEntry>)],
        ingest_hour: u32,
    ) -> Option<(RollupHold, String)> {
        let encoded = encode_rollup_manifest(&RollupManifest {
            tenant_hash: TENANT.0,
            days: vec![day],
        })
        .expect("a valid manifest");
        let key = rollup_manifest_object_key(&TENANT, 1, &encoded.blake3);
        let store = MemoryStore::new();
        let size = encoded.bytes.len() as u64;
        store
            .put(&key, Bytes::from(encoded.bytes), PutOptions::default())
            .await
            .expect("put the manifest");
        let head = SnapshotHead {
            format_version: HEAD_FORMAT_VERSION_3,
            tenant_hash: TENANT.0.to_vec(),
            parts: parts.iter().map(|(part_ref, _)| part_ref.clone()).collect(),
            rollups: Some(SnapshotRollupRef {
                key,
                blake3: encoded.blake3.to_vec(),
                size,
            }),
            ..Default::default()
        };
        let decoded = parts
            .iter()
            .map(|(part_ref, entries)| {
                let bytes = encode_part(TENANT.0, 0, 1, part_ref.watermark_hour, entries)
                    .expect("part encodes");
                let part = decode_part(&bytes, &PartLimits::default()).expect("part decodes");
                (part_ref.key.clone(), part)
            })
            .collect();
        SnapshotReachability::preloaded(head, decoded)
            .rollup_hold(&store, &TENANT, Signal::Metrics, ingest_hour, &scope(0, 0))
            .await
            .expect("the check answers")
            .map(|report| (report.hold, report.detail))
    }

    fn scope(window_start_ns: i64, window_end_ns: i64) -> RollupScope {
        RollupScope {
            request_id: "request".to_string(),
            window_start_ns,
            window_end_ns,
        }
    }

    /// A day is `(midnight, next midnight]` and a window `[start, end)`, each
    /// side of which is unset at zero.
    #[test]
    fn a_scope_covers_the_days_its_window_reaches() {
        let start = i64::from(DAY) * 24 * NS_PER_HOUR;
        let end = start + 24 * NS_PER_HOUR;
        for (from, to, covered) in [
            (0, 0, true),
            (end, 0, true),
            (end + 1, 0, false),
            (0, start + 2, true),
            (0, start + 1, false),
            (end, end + 1, true),
            (end + 1, end + 2, false),
            (start, start + 1, false),
            (start + 1, start + 2, true),
        ] {
            assert_eq!(scope(from, to).covers_day(DAY), covered, "{from}..{to}");
        }
    }

    /// Digests from the catalog's coverage helper are current for every hour,
    /// over a retired ingest hour, a content hash held twice and entries in two
    /// parts, and another digest in any one hour is stale in that hour.
    #[tokio::test]
    async fn the_completion_check_uses_the_catalog_coverage_helper() {
        let hour = DAY * 24;
        let part_ref = |key: &str, watermark_hour, retired_hours| SnapshotPartRef {
            key: key.to_string(),
            watermark_hour,
            retired_hours,
            ..Default::default()
        };
        let parts = [
            (
                part_ref("first", hour + 1, vec![hour]),
                vec![
                    entry(1, 1, hour, 1, 24 * NS_PER_HOUR),
                    entry(2, 2, hour + 1, NS_PER_HOUR, 3 * NS_PER_HOUR),
                    entry(2, 3, hour + 1, NS_PER_HOUR, 3 * NS_PER_HOUR),
                ],
            ),
            (
                part_ref("second", hour + 3, Vec::new()),
                vec![
                    entry(2, 4, hour + 2, NS_PER_HOUR, 3 * NS_PER_HOUR),
                    entry(3, 5, hour + 3, 2 * NS_PER_HOUR + 1, 24 * NS_PER_HOUR),
                ],
            ),
        ];
        let sources = rollup_day_sources(DAY, parts.iter().map(|(r, e)| (r, e.as_slice())))
            .expect("hashes of 32 bytes");
        // The bounds of hashes 1 and 2 touch (0, 1 h] at its end; 1 is of the
        // retired hour.
        assert_eq!(sources[0], [[2; 32]]);
        assert_eq!(sources[1], [[2; 32]]);
        assert_eq!(sources[2], [[2; 32], [3; 32]]);
        assert!(sources[3..].iter().all(|hashes| *hashes == [[3; 32]]));

        let day = RollupDay {
            day: DAY,
            coverage_digests: std::array::from_fn(|hour| {
                rollup_coverage_digest(&sources[hour]).expect("ascending")
            }),
            min_ingest_hour: hour,
            max_ingest_hour: hour + 3,
            parts: vec![RollupPartRef {
                key: rollup_part_object_key(&TENANT, DAY, &[7; 32]),
                blake3: [7; 32],
                size: 300,
                first_series_id: SeriesId([1; 16]),
                last_series_id: SeriesId([2; 16]),
                dictionary_offset: 100,
                dictionary_len: 10,
                row_index_offset: 110,
                row_index_len: 10,
            }],
        };
        assert_eq!(hold(day.clone(), &parts, hour + 1).await, None);
        for stale in 0..ROLLUP_HOURS_PER_DAY {
            let mut other = day.clone();
            other.coverage_digests[stale] = [0xee; 32];
            let held = hold(other, &parts, hour + 1).await;
            assert_eq!(
                held,
                Some((
                    RollupHold::StaleDay,
                    format!("day {DAY} is stale in event hours [{stale}]")
                ))
            );
        }
    }
}
