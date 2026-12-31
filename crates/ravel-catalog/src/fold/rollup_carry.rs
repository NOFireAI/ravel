//! How a fold carries the rollup manifest of the HEAD it replaces into the
//! HEAD it writes (ADR-0118 decision (d) rules 4, 6 and 7), and the verified
//! create-if-absent PUT of a rollup object (rule 8).
//!
//! A fold only ever removes days here. It names a manifest only when the HEAD
//! it replaces names one: the same object, or one with fewer of its days.

use std::collections::HashSet;

use bytes::Bytes;
use ravel_object_store::{GetRange, PutOptions, StoreError, UploadChecksum};
use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotPartRef, SnapshotRollupRef};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::{Signal, TenantHash};

use super::{RequestCounters, part_decode_error, rollup_manifest_object_key};
use crate::catalog::Catalog;
use crate::compat;
use crate::error::CatalogError;
use crate::snapshot_format::{
    RollupDay, RollupManifest, SnapshotFormatError, decode_rollup_manifest, encode_rollup_manifest,
    stale_rollup_hours,
};

/// Reads of an unusable manifest before the fold unnames it (rule 7).
const MANIFEST_READS: u32 = 2;

/// PUTs of one rollup object whose verify GET keeps finding nothing before the
/// write fails. Each round needs the object to be stored at the PUT and
/// deleted before the GET.
const ROLLUP_PUT_ROUNDS: u32 = 4;

/// The manifest a HEAD names, as one fold attempt read it.
pub(super) struct NamedManifest {
    reference: SnapshotRollupRef,
    manifest: RollupManifest,
    /// Every `.rday` key a listing begun after the manifest was read found;
    /// `None` when that listing failed.
    stored_parts: Option<HashSet<String>>,
}

/// Why a fold leaves a day out of the manifest it writes.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum DayDrop {
    /// Rule 6: a completed listing does not hold this part.
    MissingPart(String),
    /// Decision (f) rule 1: the new HEAD retires this hour of the day's source
    /// ingest-hour range.
    RetiredHour(u32),
    /// Rule 4: the coverage of these event hours is not the one the new
    /// HEAD's entries give.
    Stale(Vec<usize>),
}

/// What [`Catalog::put_rollup_object`] left under the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RollupPut {
    /// The store holds the bytes, written by this call or found and verified.
    Stored,
    /// The store holds other bytes under the key. The caller must not name it.
    Damaged,
}

/// The day's reason to go, checked against the parts and entries of the HEAD
/// this attempt is about to write.
pub(super) fn day_drop(
    day: &RollupDay,
    stored_parts: Option<&HashSet<String>>,
    parts: &[(&SnapshotPartRef, &[SnapshotEntry])],
) -> Result<Option<DayDrop>, SnapshotFormatError> {
    if let Some(stored) = stored_parts
        && let Some(part) = day.parts.iter().find(|part| !stored.contains(&part.key))
    {
        return Ok(Some(DayDrop::MissingPart(part.key.clone())));
    }
    let sources = day.min_ingest_hour..=day.max_ingest_hour;
    if let Some(&hour) = parts
        .iter()
        .flat_map(|(part_ref, _)| &part_ref.retired_hours)
        .find(|hour| sources.contains(hour))
    {
        return Ok(Some(DayDrop::RetiredHour(hour)));
    }
    let stale = stale_rollup_hours(day, parts.iter().copied())?;
    Ok((!stale.is_empty()).then_some(DayDrop::Stale(stale)))
}

impl Catalog {
    /// Reads the manifest `reference` names and then lists the stored `.rday`
    /// keys (ADR-0118 decision (d) rules 6 and 7). Called once per CAS attempt
    /// that will write a HEAD, before the attempt PUTs anything.
    ///
    /// `Ok(None)`, the new HEAD names no manifest: the store does not hold it,
    /// or two reads found bytes that are not the ones `reference` names or
    /// that do not decode.
    ///
    /// `Err`, the fold fails its cycle and writes nothing:
    /// - a newer build wrote the manifest, or a part it lists, as
    ///   [`SnapshotFormatError::NewerPart`];
    /// - its header names another tenant, an isolation breach (ADR-0050
    ///   section 2) like a snapshot part's;
    /// - the GET failed any other way;
    /// - an installed `sys/compat` policy does not hold `catalog-head` active
    ///   at 3, the version of a HEAD that names a manifest.
    ///
    /// A listing that fails is `stored_parts: None`: no day is judged by it.
    pub(super) async fn read_named_manifest(
        &self,
        tenant: &TenantHash,
        reference: &SnapshotRollupRef,
        now_ns: i64,
        counters: &mut RequestCounters,
    ) -> Result<Option<NamedManifest>, CatalogError> {
        let mut read = None;
        for attempt in 1..=MANIFEST_READS {
            counters.get_requests += 1;
            counters.rollup_manifest_gets += 1;
            let data = match self.store().get(&reference.key, GetRange::Full).await {
                Ok(got) => got.data,
                Err(StoreError::NotFound) => {
                    tracing::warn!(
                        tenant = %tenant.to_hex(),
                        manifest_key = %reference.key,
                        "the store does not hold the rollup manifest HEAD names; the new HEAD names none"
                    );
                    return Ok(None);
                }
                Err(err) => return Err(CatalogError::Store(err)),
            };
            match self.check_manifest(tenant, reference, &data)? {
                Ok(manifest) => {
                    read = Some(manifest);
                    break;
                }
                Err(defect) => tracing::warn!(
                    tenant = %tenant.to_hex(),
                    manifest_key = %reference.key,
                    attempt,
                    %defect,
                    "the rollup manifest HEAD names cannot be used"
                ),
            }
        }
        let Some(manifest) = read else {
            return Ok(None);
        };
        if let Some(view) = self.compat_policy()
            && let Err(refusal) = compat::rollup_head_gate(view, now_ns, None)
        {
            tracing::warn!(
                tenant = %tenant.to_hex(),
                manifest_key = %reference.key,
                %refusal,
                "catalog fold refused by the sys/compat write policy: HEAD names a rollup manifest and carrying it forward writes HEAD version 3; nothing written"
            );
            return Err(CatalogError::InvalidConfig(
                "the sys/compat write policy refuses the HEAD version 3 this fold needs to carry a rollup manifest forward",
            ));
        }
        let stored_parts = self.list_rollup_parts(tenant, counters).await?;
        Ok(Some(NamedManifest {
            reference: reference.clone(),
            manifest,
            stored_parts,
        }))
    }

    /// The manifest in `data`. The inner `Err` is a defect another read may
    /// not show; the outer one fails the fold.
    fn check_manifest(
        &self,
        tenant: &TenantHash,
        reference: &SnapshotRollupRef,
        data: &[u8],
    ) -> Result<Result<RollupManifest, String>, CatalogError> {
        if data.len() as u64 != reference.size {
            return Ok(Err(format!(
                "it is {} bytes long and HEAD names {}",
                data.len(),
                reference.size
            )));
        }
        if blake3::hash(data).as_bytes().as_slice() != reference.blake3.as_slice() {
            return Ok(Err("its blake3 is not the one HEAD names".to_string()));
        }
        let manifest = match decode_rollup_manifest(data) {
            Ok(manifest) => manifest,
            Err(err) if err.is_newer_format_version() => {
                return Err(part_decode_error(&reference.key, err.into()));
            }
            Err(err) => return Ok(Err(err.to_string())),
        };
        if manifest.tenant_hash != tenant.0 {
            self.record_isolation_breach();
            return Err(CatalogError::FieldMismatch {
                key: reference.key.clone(),
                field: "tenant_hash",
                expected: tenant.to_hex(),
                actual: hex::encode(manifest.tenant_hash),
            });
        }
        Ok(Ok(manifest))
    }

    /// Every `.rday` key under the tenant's metrics `idx/` prefix, or `None`
    /// when the store failed a page of the walk: a partial listing would report
    /// parts it did not reach as missing. Any other error fails the fold, a
    /// listed key of another tenant (ADR-0050 section 2) above all.
    async fn list_rollup_parts(
        &self,
        tenant: &TenantHash,
        counters: &mut RequestCounters,
    ) -> Result<Option<HashSet<String>>, CatalogError> {
        let prefix = format!(
            "t/{}/catalog/{}/idx/",
            tenant.to_hex(),
            Signal::Metrics.key_prefix()
        );
        let accounting = QueryAccounting::new();
        let listed = self.guarded_list_all(tenant, &prefix, &accounting).await;
        let pages = accounting.snapshot().s3_requests(AccountedOp::List);
        counters.list_requests += pages;
        counters.rollup_list_requests += pages;
        match listed {
            Ok(objects) => Ok(Some(
                objects
                    .into_iter()
                    .map(|object| object.key)
                    .filter(|key| key.ends_with(".rday"))
                    .collect(),
            )),
            Err(CatalogError::Store(err)) => {
                tracing::warn!(
                    error = %err,
                    tenant = %tenant.to_hex(),
                    "listing the rollup parts failed; this fold drops no day for a missing part"
                );
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// The reference the new HEAD carries (ADR-0118 decision (d) rule 4 and
    /// decision (f) rule 1): the one the old HEAD had when no day drops, one
    /// to a manifest of the remaining days when some do, `None` when the last
    /// one does. `parts` is every part of the new HEAD with its entries.
    ///
    /// The new manifest is PUT here, before the HEAD CAS. When its key holds
    /// damaged bytes the new HEAD names no manifest at all: the old manifest
    /// still lists the dropped days, so it cannot stand in.
    pub(super) async fn carry_manifest(
        &self,
        tenant: &TenantHash,
        named: &NamedManifest,
        parts: &[(&SnapshotPartRef, &[SnapshotEntry])],
        watermark_hour: u32,
        counters: &mut RequestCounters,
    ) -> Result<Option<SnapshotRollupRef>, CatalogError> {
        let mut kept: Vec<RollupDay> = Vec::with_capacity(named.manifest.days.len());
        let mut dropped: Vec<(u32, DayDrop)> = Vec::new();
        for day in &named.manifest.days {
            match day_drop(day, named.stored_parts.as_ref(), parts)? {
                Some(reason) => dropped.push((day.day, reason)),
                None => kept.push(day.clone()),
            }
        }
        if dropped.is_empty() {
            return Ok(Some(named.reference.clone()));
        }
        tracing::info!(
            tenant = %tenant.to_hex(),
            manifest_key = %named.reference.key,
            kept = kept.len(),
            ?dropped,
            "the fold drops rollup days from the manifest"
        );
        if kept.is_empty() {
            return Ok(None);
        }
        let encoded = encode_rollup_manifest(&RollupManifest {
            tenant_hash: named.manifest.tenant_hash,
            days: kept,
        })
        .map_err(SnapshotFormatError::from)?;
        let key = rollup_manifest_object_key(tenant, watermark_hour, &encoded.blake3);
        let size = encoded.bytes.len() as u64;
        let put = self
            .put_rollup_object(&key, &encoded.blake3, Bytes::from(encoded.bytes), counters)
            .await?;
        Ok(match put {
            RollupPut::Stored => Some(SnapshotRollupRef {
                key,
                blake3: encoded.blake3.to_vec(),
                size,
            }),
            RollupPut::Damaged => None,
        })
    }

    /// PUTs a content-addressed rollup object create-if-absent and says
    /// whether the key may be named (ADR-0118 decision (d) rule 8 and the
    /// model correction's added case). `blake3` is the hash of `bytes`, which
    /// `key` carries a prefix of.
    ///
    /// On `AlreadyExists` the stored object is read and its hash compared:
    /// equal is [`RollupPut::Stored`], different is [`RollupPut::Damaged`].
    /// When that read finds nothing, the object was deleted in between and is
    /// PUT again, the outcome taken as a first PUT's, up to
    /// [`ROLLUP_PUT_ROUNDS`] PUTs; after that, and on any other store error,
    /// the call fails.
    pub(super) async fn put_rollup_object(
        &self,
        key: &str,
        blake3: &[u8; 32],
        bytes: Bytes,
        counters: &mut RequestCounters,
    ) -> Result<RollupPut, CatalogError> {
        let crc = crc32c::crc32c(&bytes);
        for _ in 0..ROLLUP_PUT_ROUNDS {
            counters.put_requests += 1;
            counters.rollup_manifest_puts += 1;
            let opts = PutOptions::create_if_absent().with_checksum(UploadChecksum::Crc32c(crc));
            match self.store().put(key, bytes.clone(), opts).await {
                Ok(_) => return Ok(RollupPut::Stored),
                Err(StoreError::AlreadyExists) => {}
                Err(err) => return Err(CatalogError::Store(err)),
            }
            counters.get_requests += 1;
            counters.rollup_verify_gets += 1;
            match self.store().get(key, GetRange::Full).await {
                Ok(got) if blake3::hash(&got.data).as_bytes() == blake3 => {
                    return Ok(RollupPut::Stored);
                }
                Ok(_) => {
                    tracing::warn!(
                        key,
                        "a rollup object already stored under this key does not hold the bytes the key names; it is not named"
                    );
                    return Ok(RollupPut::Damaged);
                }
                Err(StoreError::NotFound) => {}
                Err(err) => return Err(CatalogError::Store(err)),
            }
        }
        tracing::warn!(
            key,
            rounds = ROLLUP_PUT_ROUNDS,
            "every PUT of a rollup object found its key taken and every read of the key found nothing; the fold fails"
        );
        Err(CatalogError::Store(StoreError::NotFound))
    }
}
