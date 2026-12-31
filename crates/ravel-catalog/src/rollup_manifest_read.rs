//! The catalog's read of a rollup manifest a HEAD names (`SnapshotHead` field
//! 14, ADR-0118): GET, size, blake3, decode, tenant, with a typed cause for
//! each way it can fail. Two more reads of a named manifest exist, which do not
//! call this one: `ravel-maintain`'s `rollup_reference.rs`, for the catalog
//! sweep and the erasure completion check, and `ravel-cli`'s `catalog.rs`, for
//! `catalog inspect` and `erase`.

use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_proto::catalog::v1::SnapshotRollupRef;
use ravel_types::TenantHash;

use crate::snapshot_format::{RollupFormatError, RollupManifest, decode_rollup_manifest};

/// Why the rollup manifest a HEAD names cannot be used.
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
    /// An isolation breach (ADR-0050 section 2), which the caller counts.
    #[error("its header names tenant {actual}")]
    ForeignTenant { actual: String },
}

impl RollupManifestUnusable {
    /// Object bytes the GET returned, given the reference that was read.
    pub(crate) fn fetched_bytes(&self, reference: &SnapshotRollupRef) -> u64 {
        match self {
            Self::NotFound | Self::GetFailed(_) => 0,
            Self::SizeMismatch { actual, .. } => *actual,
            Self::HashMismatch
            | Self::ChecksumMismatch(_)
            | Self::NewerVersion(_)
            | Self::Undecodable(_)
            | Self::ForeignTenant { .. } => reference.size,
        }
    }
}

/// One GET of the manifest `reference` names, checked with
/// [`check_rollup_manifest`]. It does not retry.
pub async fn read_rollup_manifest(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    reference: &SnapshotRollupRef,
) -> Result<RollupManifest, RollupManifestUnusable> {
    match store.get(&reference.key, GetRange::Full).await {
        Ok(got) => check_rollup_manifest(tenant, reference, &got.data),
        Err(StoreError::NotFound) => Err(RollupManifestUnusable::NotFound),
        Err(err) => Err(RollupManifestUnusable::GetFailed(err)),
    }
}

/// The checks and decode of [`read_rollup_manifest`] on bytes already read:
/// the size and blake3 of `reference`, then the decode, then the tenant. For a
/// caller that runs them on a thread of its own.
pub fn check_rollup_manifest(
    tenant: &TenantHash,
    reference: &SnapshotRollupRef,
    data: &[u8],
) -> Result<RollupManifest, RollupManifestUnusable> {
    let actual = data.len() as u64;
    if actual != reference.size {
        return Err(RollupManifestUnusable::SizeMismatch {
            expected: reference.size,
            actual,
        });
    }
    if blake3::hash(data).as_bytes().as_slice() != reference.blake3.as_slice() {
        return Err(RollupManifestUnusable::HashMismatch);
    }
    let manifest = decode_rollup_manifest(data).map_err(|err| match err {
        err if err.is_newer_format_version() => RollupManifestUnusable::NewerVersion(err),
        RollupFormatError::ChecksumMismatch { .. } => RollupManifestUnusable::ChecksumMismatch(err),
        err => RollupManifestUnusable::Undecodable(err),
    })?;
    if manifest.tenant_hash != tenant.0 {
        return Err(RollupManifestUnusable::ForeignTenant {
            actual: hex::encode(manifest.tenant_hash),
        });
    }
    Ok(manifest)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use bytes::Bytes;
    use ravel_object_store::PutOptions;
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::SeriesId;

    use super::*;
    use crate::fold::{rollup_manifest_object_key, rollup_part_object_key};
    use crate::snapshot_format::{
        ROLLUP_HOURS_PER_DAY, ROLLUP_MANIFEST_FORMAT_VERSION, RollupDay, RollupPartRef,
        encode_rollup_manifest,
    };

    const TENANT: TenantHash = TenantHash([7; 16]);

    fn manifest() -> RollupManifest {
        RollupManifest {
            tenant_hash: TENANT.0,
            days: vec![RollupDay {
                day: 9,
                coverage_digests: [[1; 32]; ROLLUP_HOURS_PER_DAY],
                min_ingest_hour: 216,
                max_ingest_hour: 217,
                parts: vec![RollupPartRef {
                    key: rollup_part_object_key(&TENANT, 9, &[2; 32]),
                    blake3: [2; 32],
                    size: 1_000,
                    first_series_id: SeriesId([1; 16]),
                    last_series_id: SeriesId([1; 16]),
                    dictionary_offset: 100,
                    dictionary_len: 10,
                    row_index_offset: 110,
                    row_index_len: 10,
                }],
            }],
        }
    }

    fn reference_to(bytes: &[u8]) -> SnapshotRollupRef {
        let blake3 = *blake3::hash(bytes).as_bytes();
        SnapshotRollupRef {
            key: rollup_manifest_object_key(&TENANT, 1, &blake3),
            blake3: blake3.to_vec(),
            size: bytes.len() as u64,
        }
    }

    /// What a read of `stored`, under a reference to `named`, gives.
    async fn read(
        named: &[u8],
        stored: Vec<u8>,
        tenant: TenantHash,
    ) -> Result<RollupManifest, RollupManifestUnusable> {
        let reference = reference_to(named);
        let store = MemoryStore::new();
        store
            .put(&reference.key, Bytes::from(stored), PutOptions::default())
            .await
            .expect("put");
        read_rollup_manifest(&store, &tenant, &reference).await
    }

    #[tokio::test]
    async fn a_manifest_read_reports_each_cause() {
        use RollupManifestUnusable as Cause;
        let bytes = encode_rollup_manifest(&manifest()).expect("valid").bytes;
        let whole = read(&bytes, bytes.clone(), TENANT).await;
        assert_eq!(whole.expect("usable"), manifest());

        let cut = read(&bytes, bytes[1..].to_vec(), TENANT).await;
        let (expected, actual) = (bytes.len() as u64, bytes.len() as u64 - 1);
        assert!(
            matches!(cut, Err(Cause::SizeMismatch { expected: e, actual: a }) if (e, a) == (expected, actual))
        );

        let mut flipped = bytes.clone();
        *flipped.last_mut().expect("bytes") ^= 1;
        let other = read(&bytes, flipped.clone(), TENANT).await;
        assert!(matches!(other, Err(Cause::HashMismatch)));
        // The reference names the damaged bytes themselves.
        let damaged = read(&flipped, flipped.clone(), TENANT).await;
        assert!(matches!(damaged, Err(Cause::ChecksumMismatch(_))));

        let mut newer = bytes.clone();
        newer[4] = ROLLUP_MANIFEST_FORMAT_VERSION + 1;
        let newer = read(&newer, newer.clone(), TENANT).await;
        assert!(matches!(newer, Err(Cause::NewerVersion(_))));
        let mut magic = bytes.clone();
        magic[0] ^= 1;
        let magic = read(&magic, magic.clone(), TENANT).await;
        assert!(matches!(magic, Err(Cause::Undecodable(_))));

        let foreign = read(&bytes, bytes.clone(), TenantHash([8; 16])).await;
        assert!(
            matches!(foreign, Err(Cause::ForeignTenant { actual }) if actual == TENANT.to_hex())
        );
    }

    #[tokio::test]
    async fn a_manifest_read_tells_absent_from_a_failed_get() {
        let bytes = encode_rollup_manifest(&manifest()).expect("valid").bytes;
        let reference = reference_to(&bytes);
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Timeout).with_occurrence(Occurrence::Nth(1)),
        );
        let store = FaultStore::new(MemoryStore::new(), plan);
        let failed = read_rollup_manifest(&store, &TENANT, &reference).await;
        assert!(matches!(failed, Err(RollupManifestUnusable::GetFailed(_))));
        assert_eq!(store.fault_count(Op::Get, FaultKind::Timeout), 1);
        let absent = read_rollup_manifest(&store, &TENANT, &reference).await;
        assert!(matches!(absent, Err(RollupManifestUnusable::NotFound)));
    }
}
