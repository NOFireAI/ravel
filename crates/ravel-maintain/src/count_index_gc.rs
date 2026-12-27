//! Count-index (`.cidx`) objects on the delete paths (ADR-5255 decision 8).
//!
//! An index lives and dies with the output that publishes it, under
//! `t/<tenant_hash>/<signal>/cidx/<shard>/<ingest_hour>/`, a sibling of `l1/`.
//! No rule here is new: the unreferenced-part sweep, the superseded-input
//! sweep, retention and the HEAD-reachability gate each extend to this one
//! more key, and these helpers are the one place that key is derived from a
//! record or a catalog reference. [`list_count_indexes`] is the one place a
//! maintenance pass LISTs under `cidx/`.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use ravel_codec::didx::{CIDX_KEY_DIR, CIDX_KEY_SUFFIX, cidx_key};
use ravel_commit::keys;
use ravel_object_store::{Listing, ObjectStoreBackend, StoreError, list_all_reporting};
use ravel_proto::catalog::v1::{CountIndexCatalogRef, SnapshotPartRef};
use ravel_proto::commit::v1::{CompactionRecord, CountIndexRef, RewriteRecord};
use ravel_types::{Signal, TenantHash};

use crate::error::{MaintainError, Result};
use crate::reachability::SnapshotObject;

/// One count index a record's field 12 names, as a delete target: its key,
/// derived from the record's own bucket and `input_set_hash` plus the
/// reference's `blake3`; the identity the HEAD-reachability gate matches it
/// on; and the `size` the reference carries.
pub(crate) struct IndexTarget {
    pub(crate) key: String,
    pub(crate) object: SnapshotObject,
    pub(crate) size: u64,
}

/// The `cidx/` key of the count index `index` that a compaction or rewrite
/// record names in its field 12, from the record's own `tenant_hash`,
/// `signal`, `shard`, `ingest_hour_bucket` and `input_set_hash` plus the
/// reference's `blake3` (ADR-5255 decision 4). The writer PUTs at this key,
/// the delete paths delete it and `maintain verify-custody` fetches it.
pub fn record_count_index_key(
    tenant_hash: &[u8],
    signal: i32,
    shard: u32,
    ingest_hour_bucket: u32,
    input_set_hash: &[u8],
    index: &CountIndexRef,
) -> Result<String> {
    let tenant: [u8; 16] = tenant_hash
        .try_into()
        .map_err(|_| invalid("tenant hash is not 16 bytes"))?;
    let signal = ravel_commit::signal::from_proto(signal)
        .map_err(|_| invalid(&format!("unknown signal {signal}")))?;
    let input_set_hash: [u8; 32] = input_set_hash
        .try_into()
        .map_err(|_| invalid("input_set_hash is not 32 bytes"))?;
    let blake3: [u8; 32] = index
        .blake3
        .as_slice()
        .try_into()
        .map_err(|_| invalid("blake3 is not 32 bytes"))?;
    cidx_key(
        &tenant,
        signal.key_prefix(),
        shard,
        ingest_hour_bucket,
        &input_set_hash,
        &blake3,
    )
    .map_err(|e| invalid(&e.to_string()))
}

fn invalid(what: &str) -> MaintainError {
    MaintainError::Invariant(format!("count index key: {what}"))
}

fn record_index_target(
    tenant_hash: &[u8],
    signal: i32,
    shard: u32,
    ingest_hour_bucket: u32,
    input_set_hash: &[u8],
    index: &CountIndexRef,
) -> Result<IndexTarget> {
    let key = record_count_index_key(
        tenant_hash,
        signal,
        shard,
        ingest_hour_bucket,
        input_set_hash,
        index,
    )?;
    let object = index_object(shard, ingest_hour_bucket, input_set_hash, &index.blake3)
        .ok_or_else(|| invalid("hashes shorter than 8 bytes"))?;
    Ok(IndexTarget {
        key,
        object,
        size: index.size,
    })
}

/// The index a compaction record names, or `None` when it carries no field
/// 12.
pub(crate) fn compaction_index(record: &CompactionRecord) -> Result<Option<IndexTarget>> {
    record
        .count_index
        .as_ref()
        .map(|index| {
            record_index_target(
                &record.tenant_hash,
                record.signal,
                record.shard,
                record.ingest_hour_bucket,
                &record.input_set_hash,
                index,
            )
        })
        .transpose()
}

/// The key of the index `index` names for an output of `bucket` published
/// under `input_set_hash`: the key [`compaction_index`] derives from the
/// record that carries `index`, so the writer PUTs where the sweeps look.
pub(crate) fn output_index_key(
    bucket: &crate::bucket::Bucket,
    input_set_hash: &[u8; 32],
    index: &CountIndexRef,
) -> Result<String> {
    record_count_index_key(
        &bucket.tenant_hash.0,
        ravel_commit::signal::to_proto(bucket.signal) as i32,
        bucket.shard,
        bucket.ingest_hour_bucket,
        input_set_hash,
        index,
    )
}

/// The index a rewrite record names, or `None` when it carries no field 12.
pub(crate) fn rewrite_index(record: &RewriteRecord) -> Result<Option<IndexTarget>> {
    record
        .count_index
        .as_ref()
        .map(|index| {
            record_index_target(
                &record.tenant_hash,
                record.signal,
                record.shard,
                record.ingest_hour_bucket,
                &record.input_set_hash,
                index,
            )
        })
        .transpose()
}

/// The identity the HEAD-reachability gate matches an index on: its bucket
/// and the two 16-hex components its key carries. Matching on the key's
/// components rather than the full hashes blocks every reference that names
/// the same key.
pub(crate) fn index_object(
    shard: u32,
    ingest_hour_bucket: u32,
    input_set_hash: &[u8],
    blake3: &[u8],
) -> Option<SnapshotObject> {
    Some(SnapshotObject::CountIndex {
        shard,
        ingest_hour_bucket,
        input_set_hash16: input_set_hash.get(..8)?.try_into().ok()?,
        blake3_16: blake3.get(..8)?.try_into().ok()?,
    })
}

/// [`index_object`] of a catalog part header's reference, or `None` when its
/// hashes are too short to name a key (`decode_part` refuses such a part).
pub(crate) fn catalog_ref_object(reference: &CountIndexCatalogRef) -> Option<SnapshotObject> {
    index_object(
        reference.shard,
        reference.ingest_hour,
        &reference.input_set_hash,
        &reference.blake3,
    )
}

/// The index references a live part header holds, less those whose ingest
/// hour the HEAD's reference to that part lists in `retired_hours`: resolve
/// skips that hour's entries, and a retired hour's reference is not a
/// reference either (ADR-5255 decision 8, the supersession row).
pub(crate) fn live_index_refs<'a>(
    part_ref: &'a SnapshotPartRef,
    refs: &'a [CountIndexCatalogRef],
) -> impl Iterator<Item = &'a CountIndexCatalogRef> + 'a {
    refs.iter().filter(move |r| {
        part_ref
            .retired_hours
            .binary_search(&r.ingest_hour)
            .is_err()
    })
}

/// Whether `signal` can hold count indexes. ADR-5255 decision 1 builds them
/// for logs only, so the delete paths LIST `cidx/` for logs and for no other
/// signal: a LIST there on any other signal is a request that finds nothing.
pub fn signal_carries_count_indexes(signal: Signal) -> bool {
    signal == Signal::Logs
}

/// `t/<tenant_hash_hex>/<signal>/cidx/<shard>/`.
pub fn cidx_shard_prefix(tenant: &TenantHash, signal: Signal, shard: u32) -> Result<String> {
    if shard > 9999 {
        return Err(MaintainError::Key(keys::KeyError::ShardOutOfRange(shard)));
    }
    Ok(format!(
        "t/{}/{}/{CIDX_KEY_DIR}/{shard:04}/",
        tenant.to_hex(),
        signal.key_prefix(),
    ))
}

/// `t/<tenant_hash_hex>/<signal>/cidx/<shard>/<ingest_hour>/`, one bucket's
/// indexes.
pub(crate) fn cidx_bucket_prefix(
    tenant: &TenantHash,
    signal: Signal,
    shard: u32,
    ingest_hour_bucket: u32,
) -> Result<String> {
    Ok(format!(
        "{}{}/",
        cidx_shard_prefix(tenant, signal, shard)?,
        keys::ingest_hour_string(ingest_hour_bucket)
    ))
}

/// The pass that issued a `cidx/` LIST: the `site` label of
/// `ravel_maintain_count_index_list_refused_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CountIndexListSite {
    /// Retention's physical sweep of a tombstoned bucket.
    Retention,
    /// The unreferenced-part sweep of a shard.
    Sweep,
    /// This module's own passes. It issues no LIST outside the two sites
    /// above, so this site's count is 0.
    Gc,
}

impl CountIndexListSite {
    pub const ALL: [Self; 3] = [Self::Retention, Self::Sweep, Self::Gc];

    pub fn name(self) -> &'static str {
        match self {
            Self::Retention => "retention",
            Self::Sweep => "sweep",
            Self::Gc => "gc",
        }
    }

    /// What the pass does about a refused LIST, for the warning.
    fn refusal_effect(self) -> &'static str {
        match self {
            Self::Retention => {
                "the pass deletes everything else in the bucket; tombstone kept until the \
                 count-index grant allows the list"
            }
            Self::Sweep | Self::Gc => {
                "the pass leaves the count indexes there and sweeps everything else"
            }
        }
    }
}

/// The signals whose passes LIST `cidx/`: those
/// [`signal_carries_count_indexes`] accepts.
pub const COUNT_INDEX_LIST_SIGNALS: [Signal; 1] = [Signal::Logs];

static LISTS_REFUSED: LazyLock<Mutex<HashMap<(Signal, CountIndexListSite), u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn lists_refused() -> MutexGuard<'static, HashMap<(Signal, CountIndexListSite), u64>> {
    LISTS_REFUSED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Passes of `signal` at `site` in this process whose `cidx/` LIST the store
/// refused, counted once per pass per (tenant, signal, shard). Backs
/// `ravel_maintain_count_index_list_refused_total`.
pub fn count_index_list_refused_total(signal: Signal, site: CountIndexListSite) -> u64 {
    lists_refused().get(&(signal, site)).copied().unwrap_or(0)
}

/// The shards one pass has already reported a refused `cidx/` LIST for, so
/// the pass warns and counts once per (tenant, signal, shard) however many
/// LISTs it issues there.
#[derive(Debug, Default)]
pub(crate) struct RefusedCountIndexLists {
    reported: HashSet<(TenantHash, Signal, u32)>,
}

impl RefusedCountIndexLists {
    fn note(
        &mut self,
        site: CountIndexListSite,
        (tenant, signal, shard): (&TenantHash, Signal, u32),
        prefix: &str,
        detail: &str,
    ) {
        if !self.reported.insert((*tenant, signal, shard)) {
            return;
        }
        *lists_refused().entry((signal, site)).or_insert(0) += 1;
        tracing::warn!(
            tenant_hash = %tenant.to_hex(),
            signal = signal.key_prefix(),
            shard,
            site = site.name(),
            prefix,
            error = detail,
            "the store refused the LIST of a count-index prefix: the count-index grant on cidx/ \
             is missing from this process's role (see deploy/iam/maintain.json); {}",
            site.refusal_effect()
        );
    }
}

/// What a `cidx/` LIST of a maintenance pass answered.
pub(crate) enum CountIndexListing {
    Listed(Listing),
    /// The store refused the LIST, so whether the prefix holds an index is
    /// unknown: a caller that concludes from absence must not read this as
    /// empty.
    Refused,
}

/// LIST the count indexes under `prefix`, a `cidx/` prefix of `shard`
/// (`(tenant, signal, shard)`). Every `cidx/` LIST of a maintenance pass goes
/// through here.
///
/// A LIST the store refuses as [`StoreError::AccessDenied`] answers
/// [`CountIndexListing::Refused`], not an error, so the pass still deletes the
/// data the indexes were derived from. Every other error is returned.
pub(crate) async fn list_count_indexes(
    store: &dyn ObjectStoreBackend,
    refused: &mut RefusedCountIndexLists,
    site: CountIndexListSite,
    shard: (&TenantHash, Signal, u32),
    prefix: &str,
) -> Result<CountIndexListing> {
    match list_all_reporting(store, prefix).await {
        Err(StoreError::AccessDenied(detail)) => {
            refused.note(site, shard, prefix, &detail);
            Ok(CountIndexListing::Refused)
        }
        listed => Ok(CountIndexListing::Listed(listed?)),
    }
}

/// The ingest hour of a key listed under `shard_prefix` (a
/// [`cidx_shard_prefix`]), or `None` when the rest of the key is not
/// `<ingest_hour>/<16 hex>.<16 hex>.cidx`. A key that does not parse is never
/// a delete candidate of the unreferenced sweep; retention still deletes it
/// when it retires the ingest hour the key sits under.
pub fn parse_cidx_hour(shard_prefix: &str, key: &str) -> Option<u32> {
    let rest = key.strip_prefix(shard_prefix)?;
    let (hour, file) = rest.split_once('/')?;
    let hour = keys::parse_ingest_hour_string(hour).ok()?;
    let mut parts = file.split('.');
    let (Some(a), Some(b), Some(suffix), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    let hex16 =
        |s: &str| s.len() == 16 && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
    (hex16(a) && hex16(b) && suffix == CIDX_KEY_SUFFIX).then_some(hour)
}

#[cfg(test)]
mod tests;
