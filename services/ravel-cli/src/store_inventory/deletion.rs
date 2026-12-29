//! The held and delayed objects of `store inventory --with-deletion-state`.
//!
//! The report's own listing says which objects exist. This module reads, with
//! GET, the records that name some of them for deletion or hold them, and puts
//! each current object in one of current, held, delayed or not known. It asks
//! `ravel-maintain`, whose sweep does the deleting, what each record names. The
//! catalog HEAD and the unnamed-since markers are not read: they can only block
//! a delete, so an object they block stays past the horizon.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::Context;
use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use ravel_commit::keys::{self, BucketEntry, KeyError};
use ravel_commit::record;
use ravel_maintain::read::list_bucket;
use ravel_maintain::{
    AUDIT_HOLD_SHARD, Bucket, GC_CONFIG_KEY, LeaseCheck, LegalHoldCheck, MaintainError,
    held_out_of_window, read_gc_config, read_superseded_units, sweep_delete_keys,
};
use ravel_object_store::{
    Capabilities, DelimitedList, Etag, GetOutcome, GetRange, ListPage, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError, Version, is_addressable_key,
};
use ravel_types::{Signal, TenantHash};
use serde::Serialize;

use super::{Counts, is_tenant, signal_of};

/// How many buckets, or tenants, are read at once.
const READS_IN_FLIGHT: usize = 16;

const QUARANTINE: &str = "quarantine/";

/// A current object of the report's listing.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Listed {
    pub(super) key: String,
    pub(super) bytes: u64,
}

/// The objects one record leaves undecided.
#[derive(Debug, Serialize)]
pub(super) struct NotKnownRecord {
    /// The key of the object that could not be read or is no record, or the
    /// prefix of the bucket whose records do not resolve.
    pub(super) record: String,
    pub(super) reason: String,
    #[serde(flatten)]
    pub(super) counts: Counts,
}

#[derive(Debug, Default, Serialize)]
pub(super) struct NotKnown {
    #[serde(flatten)]
    pub(super) counts: Counts,
    pub(super) records: Vec<NotKnownRecord>,
}

/// The `deletion_state` object of the JSON form, and the figures of the three
/// state rows.
#[derive(Debug, Default, Serialize)]
pub(super) struct DeletionState {
    #[serde(skip)]
    pub(super) current: Counts,
    #[serde(skip)]
    pub(super) held: Counts,
    /// What the walk of the listing counted as current, before any object was
    /// put in a row. The rows have to add up to it.
    #[serde(skip)]
    pub(super) listed: Counts,
    #[serde(skip)]
    pub(super) get_calls: u64,
    #[serde(skip)]
    pub(super) get_bytes: u64,
    /// `protection_horizon_ns` of `sys/gc`, `null` when it could not be read.
    pub(super) protection_horizon_ns: Option<i64>,
    /// Named for deletion, and the sweep may not delete it yet.
    pub(super) delayed_inside_horizon: Counts,
    /// Named for deletion, and the sweep has not run or is blocked.
    pub(super) delayed_past_horizon: Counts,
    /// The part of the held row that a record also names for deletion.
    pub(super) held_named_for_deletion: Counts,
    pub(super) not_known: NotKnown,
}

impl DeletionState {
    pub(super) fn delayed(&self) -> Counts {
        self.delayed_inside_horizon.plus(self.delayed_past_horizon)
    }

    /// Refuse rows that do not account for every listed current object, with
    /// or without objects whose state is not known.
    pub(super) fn check_partition(&self) -> anyhow::Result<()> {
        let rows = self
            .current
            .plus(self.held)
            .plus(self.delayed())
            .plus(self.not_known.counts);
        anyhow::ensure!(
            rows == self.listed,
            "the current, held, delayed and not known rows hold {} objects and {} bytes, but {} \
             current objects and {} bytes were listed",
            rows.objects,
            rows.bytes,
            self.listed.objects,
            self.listed.bytes
        );
        Ok(())
    }

    /// Refuse a report with objects whose state is not known.
    pub(super) fn check_all_known(&self) -> anyhow::Result<()> {
        let records: Vec<String> = self
            .not_known
            .records
            .iter()
            .map(|r| format!("{} ({})", r.record, r.reason))
            .collect();
        anyhow::ensure!(
            self.not_known.counts.objects == 0,
            "the state of {} objects and {} bytes is not known, because these records could not \
             be read: {}",
            self.not_known.counts.objects,
            self.not_known.counts.bytes,
            records.join("; ")
        );
        Ok(())
    }
}

/// Refuse a prefix that cuts through a tenant: the records that decide an
/// object's state are under other prefixes of the same tenant.
pub(super) fn check_prefix(prefix: &str) -> anyhow::Result<()> {
    let whole_tenants = "t/".starts_with(prefix)
        || prefix.strip_prefix("t/").is_some_and(|rest| {
            let hash = match rest.strip_suffix('/') {
                Some(hash) if hash.len() == 32 => hash,
                Some(_) => return false,
                None => rest,
            };
            hash.len() <= 32 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        });
    anyhow::ensure!(
        whole_tenants,
        "--with-deletion-state needs whole tenants, because the records that hold an object or \
         name it for deletion are under other prefixes of its tenant. Pass --prefix \
         t/<tenant_hash>/, or no --prefix, instead of {prefix:?}"
    );
    Ok(())
}

/// The listed objects in key order, and what a GET costs.
struct Records {
    store: Arc<dyn ObjectStoreBackend>,
    prefix: String,
    listed: Vec<Listed>,
    get_calls: AtomicU64,
    get_bytes: AtomicU64,
}

impl Records {
    /// The indexes of the listed keys that start with `prefix`.
    fn under(&self, prefix: &str) -> Range<usize> {
        let start = self.listed.partition_point(|o| o.key.as_str() < prefix);
        let len = self.listed[start..].partition_point(|o| o.key.starts_with(prefix));
        start..start + len
    }

    /// The listed keys that start with `prefix` and that a store operation can
    /// address, which are the ones a sweep's own listing gives.
    fn addressable(&self, prefix: &str) -> impl Iterator<Item = &Listed> {
        self.listed[self.under(prefix)]
            .iter()
            .filter(|o| is_addressable_key(&o.key))
    }

    fn index(&self, key: &str) -> Option<usize> {
        self.listed
            .binary_search_by(|o| o.key.as_str().cmp(key))
            .ok()
    }

    fn reader(self: &Arc<Self>) -> RecordReader {
        RecordReader {
            records: Arc::clone(self),
            bodies: Mutex::new(HashMap::new()),
            last: Mutex::new(None),
        }
    }
}

fn read_only(operation: &str) -> StoreError {
    StoreError::Unsupported {
        operation: format!("{operation} during store inventory"),
    }
}

/// The store as the readers of `ravel-maintain` see it for one bucket or one
/// tenant. A LIST is answered from the report's own listing and a GET of a key
/// that listing does not have is answered `NotFound`, both without a request.
/// Whole bodies are kept, so that reading a bucket twice costs one GET per
/// record. Every write is refused.
struct RecordReader {
    records: Arc<Records>,
    bodies: Mutex<HashMap<String, GetOutcome>>,
    last: Mutex<Option<String>>,
}

impl RecordReader {
    /// The key asked for last: the record a failed read stopped at.
    fn last_key(&self) -> Option<String> {
        self.last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// `err` as the failed read of the key asked for last, or of `prefix` when
    /// none was.
    fn unread(&self, prefix: &str, err: &anyhow::Error) -> Unread {
        Unread {
            record: self.last_key().unwrap_or_else(|| prefix.to_string()),
            reason: format!("{err:#}"),
        }
    }

    fn body(&self, key: &str) -> Option<GetOutcome> {
        self.bodies
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned()
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for RecordReader {
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(key.to_string());
        let records = &self.records;
        if key.starts_with(&records.prefix) && records.index(key).is_none() {
            return Err(StoreError::NotFound);
        }
        let whole = matches!(range, GetRange::Full);
        if whole && let Some(body) = self.body(key) {
            return Ok(body);
        }
        records.get_calls.fetch_add(1, Ordering::Relaxed);
        let got = match records.store.get(key, range).await {
            // `NotFound` would tell the sweep's readers that the record and
            // what it names were deleted, and the listing has both.
            Err(StoreError::NotFound) if records.index(key).is_some() => {
                return Err(StoreError::Permanent(
                    "the object is gone since it was listed".to_string(),
                ));
            }
            Err(StoreError::AccessDenied(detail)) => {
                return Err(StoreError::AccessDenied(format!(
                    "the credential may not read this object: {detail}"
                )));
            }
            got => got?,
        };
        records
            .get_bytes
            .fetch_add(got.data.len() as u64, Ordering::Relaxed);
        if whole {
            self.bodies
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key.to_string(), got.clone());
        }
        Ok(got)
    }

    async fn list(&self, prefix: &str, _page: Option<PageToken>) -> Result<ListPage, StoreError> {
        if !prefix.starts_with(&self.records.prefix) {
            return Err(read_only("a listing outside --prefix"));
        }
        let objects = self
            .records
            .addressable(prefix)
            .map(|o| ObjectMeta {
                key: o.key.clone(),
                size: o.bytes,
                etag: Etag(String::new()),
                version: Version(String::new()),
                last_modified_unix_ms: 0,
            })
            .collect();
        Ok(ListPage {
            objects,
            next: None,
            unaddressable: Vec::new(),
        })
    }

    async fn head(&self, _key: &str) -> Result<ObjectMeta, StoreError> {
        Err(read_only("head"))
    }

    async fn list_delimited(&self, _prefix: &str) -> Result<DelimitedList, StoreError> {
        Err(read_only("a delimited listing"))
    }

    async fn put(
        &self,
        _key: &str,
        _data: Bytes,
        _opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        Err(read_only("put"))
    }

    async fn delete(&self, _key: &str) -> Result<(), StoreError> {
        Err(read_only("delete"))
    }

    fn capabilities(&self) -> Capabilities {
        self.records.store.capabilities()
    }
}

/// Which side of the protection horizon a deletion unit is on.
/// docs/deletion-and-gc.md, "The GC/reader interlock": "A sweeper deletes an
/// anchored object once its own clock reads `now >= anchor +
/// protection_horizon`".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Inside,
    Past,
    /// `sys/gc` gave no horizon.
    Undecided,
}

/// Keys that the sweep deletes together, or not at all.
struct Unit {
    side: Side,
    keys: Vec<String>,
    /// The format-version hold covers the unit. docs/guides/operations/
    /// maintenance.md, "The format-version hold": "If any object carries a
    /// version that this build does not read, the sweep holds the bucket".
    version_held: bool,
}

/// What leaves objects undecided, and why: the key of an object, or the prefix
/// of a bucket when no one record of it is at fault.
#[derive(Debug, Clone)]
struct Unread {
    record: String,
    reason: String,
}

impl Unread {
    fn no_record(key: &str) -> Self {
        Unread {
            record: key.to_string(),
            reason: "the key is no record this build knows".to_string(),
        }
    }
}

/// The row of the report that one listed object is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
    Current,
    Held {
        /// A record also names the object for deletion.
        named: bool,
    },
    Inside,
    Past,
    /// Index of the [`Unread`] that leaves the object undecided.
    NotKnown(usize),
}

/// What the records say about one listed object.
#[derive(Debug, Clone, Default)]
struct Marks {
    /// An active hold scope covers the key.
    held: bool,
    /// The object is in a unit that a hold keeps whole.
    unit_held: bool,
    inside: bool,
    past: bool,
    /// A unit names it, and `sys/gc` gave no horizon.
    undecided: bool,
    /// Index of the [`Unread`] that leaves the object undecided.
    unread: Option<usize>,
}

impl Marks {
    fn row(&self) -> Row {
        // A hold on the object beats a record that names it. A hold on another
        // object of its unit does too, unless a unit without a hold names it.
        let named_only_by_held =
            self.unit_held && self.unread.is_none() && !self.past && !self.inside;
        if self.held || named_only_by_held {
            Row::Held {
                named: self.unit_held,
            }
        } else if let Some(index) = self.unread {
            Row::NotKnown(index)
        } else if self.past {
            Row::Past
        } else if self.inside {
            Row::Inside
        } else {
            Row::Current
        }
    }
}

/// One ingest-hour bucket that has a tombstone, a compaction record or a
/// rewrite record.
struct BucketWork {
    bucket: Bucket,
    /// `t/<tenant_hash>/<signal>/c/<shard>/<hour>/`.
    prefix: String,
    tombstone: Option<String>,
    /// Whether it has a compaction or rewrite record.
    supersedes: bool,
    /// The first key in the commit prefix that is no record.
    foreign: Option<String>,
}

impl BucketWork {
    /// The same bucket under another directory of its signal.
    fn sibling(&self, dir: &str) -> String {
        let bucket = &self.bucket;
        format!(
            "t/{}/{}/{dir}/{:04}/{}/",
            bucket.tenant_hash.to_hex(),
            bucket.signal.key_prefix(),
            bucket.shard,
            keys::ingest_hour_string(bucket.ingest_hour_bucket)
        )
    }

    /// The prefixes that hold the bucket's objects, its L0 data objects aside:
    /// their keys have no ingest hour.
    fn prefixes(&self) -> Vec<String> {
        let mut prefixes = vec![self.prefix.clone(), self.sibling(keys::L1_DIR)];
        prefixes.extend(self.count_index_prefix());
        prefixes
    }

    /// Count indexes exist for logs only (ADR-5255 decision 1).
    fn count_index_prefix(&self) -> Option<String> {
        (self.bucket.signal == Signal::Logs).then(|| self.sibling("cidx"))
    }
}

/// The tenant, signal, shard and hour of a key under a commit prefix, and the
/// length of its bucket prefix.
fn bucket_of(key: &str) -> Option<(Bucket, usize)> {
    let mut parts = key.splitn(7, '/');
    let (t, tenant, signal, c, shard, hour, file) = (
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
    );
    if t != "t" || c != "c" || shard.len() != 4 {
        return None;
    }
    let bucket = Bucket::new(
        TenantHash::from_hex(tenant).ok()?,
        signal_of(signal)?,
        shard.parse().ok()?,
        keys::parse_ingest_hour_string(hour).ok()?,
    );
    Some((bucket, key.len() - file.len()))
}

/// The buckets with a record that names something for deletion.
fn buckets(listed: &[Listed]) -> Vec<BucketWork> {
    let mut found: Vec<BucketWork> = Vec::new();
    for object in listed {
        let Some((bucket, prefix_len)) = bucket_of(&object.key) else {
            continue;
        };
        let prefix = &object.key[..prefix_len];
        if found.last().is_none_or(|work| work.prefix != prefix) {
            // The bucket before this one is complete.
            found.pop_if(|work| work.tombstone.is_none() && !work.supersedes);
            found.push(BucketWork {
                bucket,
                prefix: prefix.to_string(),
                tombstone: None,
                supersedes: false,
                foreign: None,
            });
        }
        let Some(work) = found.last_mut() else {
            continue;
        };
        match keys::partition_bucket_entry(&object.key) {
            Ok(BucketEntry::CommitRecord(_)) => {}
            Ok(BucketEntry::Tombstone(_)) => work.tombstone = Some(object.key.clone()),
            Ok(BucketEntry::CompactionRecord(_) | BucketEntry::RewriteRecord(_)) => {
                work.supersedes = true;
            }
            Err(_) => {
                work.foreign.get_or_insert_with(|| object.key.clone());
            }
        }
    }
    found.pop_if(|work| work.tombstone.is_none() && !work.supersedes);
    found
}

/// Everything a tombstoned bucket's physical sweep would delete.
///
/// docs/deletion-and-gc.md, "Sweep rules", retention: the targets are
/// "everything in a tombstoned bucket", under the precondition "now >=
/// tombstone.retired_at_ns + protection_horizon". The L0 data objects are the
/// ones the bucket's commit records name, as the sweep finds them.
async fn tombstoned_unit(
    reader: &RecordReader,
    work: &BucketWork,
    tombstone_key: &str,
    holds: &LegalHoldCheck,
    horizon_ns: Option<i64>,
    now_ns: i64,
) -> anyhow::Result<Unit> {
    let got = reader.get(tombstone_key, GetRange::Full).await?;
    let tombstone = record::decode_tombstone(&got.data)?;
    keys::verify_retention_tombstone_key(&tombstone, tombstone_key)?;
    let side = match horizon_ns {
        None => Side::Undecided,
        Some(horizon) if now_ns >= tombstone.retired_at_ns.saturating_add(horizon) => Side::Past,
        Some(_) => Side::Inside,
    };

    let listing = list_bucket(reader, &work.bucket).await?;
    let mut data_keys = Vec::new();
    for key in &listing.commit_keys {
        let got = reader.get(key, GetRange::Full).await?;
        let commit = record::decode(&got.data)?;
        anyhow::ensure!(
            keys::commit_key_for_record(&commit)? == *key,
            "the commit record names another key than its own"
        );
        data_keys.push(keys::reconstruct_data_key(&commit)?);
    }
    let keys_under = |prefix: String| -> Vec<String> {
        let objects = reader.records.addressable(&prefix);
        objects.map(|o| o.key.clone()).collect()
    };
    let part_keys = keys_under(work.sibling(keys::L1_DIR));
    let cidx_keys = work.count_index_prefix().map(keys_under);
    // A key class that the sweep starts to delete is a new argument here.
    let unit: Vec<String> = sweep_delete_keys(
        &listing,
        &data_keys,
        &part_keys,
        &cidx_keys.unwrap_or_default(),
        tombstone_key,
    )
    .map(str::to_string)
    .collect();

    // The sweep looks at the versions only in the pass that would delete.
    let version_held = side == Side::Past
        && !unit.iter().any(|key| holds.is_protected(key))
        && !held_out_of_window(reader, &work.bucket, &data_keys, &part_keys)
            .await?
            .is_empty();
    Ok(Unit {
        side,
        keys: unit,
        version_held,
    })
}

/// The inputs that the bucket's compaction and rewrite records replaced.
///
/// docs/deletion-and-gc.md, "Sweep rules", superseded input: the targets are
/// "L0 commit records + data objects named in a compaction or rewrite record's
/// input list; a whole superseded predecessor record together with the parts it
/// names", under the precondition "now >= record.created_unix_ns +
/// protection_horizon".
async fn superseded_units(
    reader: &RecordReader,
    work: &BucketWork,
    horizon_ns: Option<i64>,
    now_ns: i64,
) -> Result<Vec<Unit>, Unread> {
    let bucket = &work.bucket;
    let unresolved = |reason: String| Unread {
        record: work.prefix.clone(),
        reason,
    };
    let failed = |err: MaintainError| match err {
        // The sweep builds the keys that a record names after it has read other
        // records too, so the key asked for last need not be that record's. Only
        // `Malformed` is about the key of the record just read.
        MaintainError::Key(err) if !matches!(err, KeyError::Malformed { .. }) => {
            unresolved(err.to_string())
        }
        err => reader.unread(&work.prefix, &err.into()),
    };
    let unit = |side: Side| {
        move |keys: Vec<String>| Unit {
            side,
            keys,
            version_held: false,
        }
    };
    // At the end of time every record is past its horizon.
    let all = read_superseded_units(reader, i64::MAX, horizon_ns.unwrap_or(0), bucket)
        .await
        .map_err(failed)?;
    let mut refused = all.refused;
    let mut units = Vec::new();
    match horizon_ns {
        None => units.extend(all.units.into_iter().map(unit(Side::Undecided))),
        Some(horizon) => {
            let past = read_superseded_units(reader, now_ns, horizon, bucket)
                .await
                .map_err(failed)?;
            refused |= past.refused;
            units.extend(all.units.into_iter().map(unit(Side::Inside)));
            units.extend(past.units.into_iter().map(unit(Side::Past)));
        }
    }
    if refused {
        return Err(unresolved(
            "the bucket's compaction and rewrite records do not resolve to one supersession \
             chain, and the sweep refuses them too"
                .to_string(),
        ));
    }
    Ok(units)
}

/// The deletion units of one bucket.
async fn read_bucket(
    records: &Arc<Records>,
    work: &BucketWork,
    holds: &LegalHoldCheck,
    horizon_ns: Option<i64>,
    now_ns: i64,
) -> Result<Vec<Unit>, Unread> {
    if let Some(key) = &work.foreign {
        return Err(Unread::no_record(key));
    }
    let reader = records.reader();
    let mut units = Vec::new();
    if let Some(key) = &work.tombstone {
        let unit = tombstoned_unit(&reader, work, key, holds, horizon_ns, now_ns).await;
        units.push(unit.map_err(|err| reader.unread(&work.prefix, &err))?);
    }
    if work.supersedes {
        units.extend(superseded_units(&reader, work, horizon_ns, now_ns).await?);
    }
    Ok(units)
}

/// The hash of the tenant a key belongs to, a quarantined copy's included.
fn tenant_of(key: &str) -> Option<&str> {
    let hash = key
        .strip_prefix(QUARANTINE)
        .unwrap_or(key)
        .strip_prefix("t/")?
        .split('/')
        .next()?;
    is_tenant(hash).then_some(hash)
}

fn tenants(listed: &[Listed]) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    for hash in listed.iter().filter_map(|o| tenant_of(&o.key)) {
        if found.last().is_none_or(|last| last != hash) {
            found.push(hash.to_string());
        }
    }
    found.sort_unstable();
    found.dedup();
    found
}

/// The hold set of one tenant, folded from its audit records.
///
/// docs/deletion-and-gc.md, "Legal hold blocks deletes per delete batch": "A
/// legal hold whose set record was durable before a delete batch re-read the
/// hold set is honored by that batch".
async fn read_holds(records: &Arc<Records>, hash: &str) -> Result<LegalHoldCheck, Unread> {
    let reader = records.reader();
    let audit = format!("t/{hash}/{}/", Signal::Audit.key_prefix());
    // The refresh refuses such a key after it has read the records before it.
    let commits = format!("{audit}c/{AUDIT_HOLD_SHARD:04}/");
    let mut listed = records.addressable(&commits);
    if let Some(stray) = listed.find(|o| keys::partition_bucket_entry(&o.key).is_err()) {
        return Err(Unread::no_record(&stray.key));
    }
    let holds = async {
        let tenant = TenantHash::from_hex(hash)?;
        anyhow::Ok(LegalHoldCheck::refresh(&reader, &tenant).await?)
    };
    holds.await.map_err(|err| reader.unread(&audit, &err))
}

/// What the records say about every listed object.
struct Judged {
    records: Arc<Records>,
    /// Index for index with the listed objects.
    marks: Vec<Marks>,
    unread: Vec<Unread>,
    horizon_ns: Option<i64>,
}

async fn judge(
    store: Arc<dyn ObjectStoreBackend>,
    prefix: &str,
    mut listed: Vec<Listed>,
    now_ns: i64,
) -> anyhow::Result<Judged> {
    check_prefix(prefix)?;
    listed.sort_unstable();
    let records = Arc::new(Records {
        store,
        prefix: prefix.to_string(),
        listed,
        get_calls: AtomicU64::new(0),
        get_bytes: AtomicU64::new(0),
    });
    let listed = &records.listed;
    let mut marks = vec![Marks::default(); listed.len()];
    let mut unread: Vec<Unread> = Vec::new();

    let horizon = match read_gc_config(&records.reader()).await {
        Ok(Some((values, _))) => Ok(values.protection_horizon_ns),
        Ok(None) => Err("the bucket has no such object".to_string()),
        Err(err) => Err(err.to_string()),
    };
    let horizon_ns = horizon.as_ref().ok().copied();

    let tenants = tenants(listed);
    let read: Vec<Result<LegalHoldCheck, Unread>> = futures::stream::iter(&tenants)
        .map(|hash| read_holds(&records, hash))
        .buffered(READS_IN_FLIGHT)
        .collect()
        .await;
    let mut holds: HashMap<&str, LegalHoldCheck> = HashMap::new();
    for (hash, read) in tenants.iter().zip(read) {
        let scopes = [format!("t/{hash}/"), format!("{QUARANTINE}t/{hash}/")];
        let objects = scopes.iter().flat_map(|scope| records.under(scope));
        match read {
            Ok(check) => {
                for index in objects {
                    let key = &listed[index].key;
                    // The reaper judges a quarantined copy by its own key and
                    // by the key it had.
                    marks[index].held = check.is_protected(key)
                        || key
                            .strip_prefix(QUARANTINE)
                            .is_some_and(|original| check.is_protected(original));
                }
                holds.insert(hash, check);
            }
            Err(failed) => {
                objects.for_each(|index| marks[index].unread = Some(unread.len()));
                unread.push(failed);
            }
        }
    }

    // A tenant whose holds are not known has no object left to decide.
    let work: Vec<(BucketWork, &LegalHoldCheck)> = buckets(listed)
        .into_iter()
        .filter_map(|work| {
            let check = holds.get(work.bucket.tenant_hash.to_hex().as_str())?;
            Some((work, check))
        })
        .collect();
    let mut read = futures::stream::iter(&work)
        .map(|(work, check)| {
            let bucket = read_bucket(&records, work, check, horizon_ns, now_ns);
            bucket.map(move |units| (work, *check, units))
        })
        .buffered(READS_IN_FLIGHT);
    while let Some((work, check, units)) = read.next().await {
        match units {
            Ok(units) => units
                .iter()
                .for_each(|unit| mark_unit(&records, &mut marks, unit, check)),
            Err(failed) => {
                for index in bucket_objects(&records, work) {
                    marks[index].unread.get_or_insert(unread.len());
                }
                unread.push(failed);
            }
        }
    }
    drop(read);

    if let Err(reason) = horizon
        && marks.iter().any(|m| m.undecided)
    {
        for mark in marks.iter_mut().filter(|m| m.undecided) {
            mark.unread.get_or_insert(unread.len());
        }
        unread.push(Unread {
            record: GC_CONFIG_KEY.to_string(),
            reason,
        });
    }
    Ok(Judged {
        records,
        marks,
        unread,
        horizon_ns,
    })
}

/// The row of each object of `current`, by the name that the tests give it.
#[cfg(test)]
pub(super) async fn rows(
    store: Arc<dyn ObjectStoreBackend>,
    current: Vec<Listed>,
    now_ns: i64,
) -> anyhow::Result<Vec<(String, String)>> {
    let judged = judge(store, "", current, now_ns).await?;
    let named = judged.records.listed.iter().zip(&judged.marks);
    let name = |mark: &Marks| match mark.row() {
        Row::Held { named: true } => "HeldAndNamed".to_string(),
        Row::Held { named: false } => "Held".to_string(),
        row => format!("{row:?}"),
    };
    Ok(named.map(|(o, mark)| (o.key.clone(), name(mark))).collect())
}

/// Decide the state of every object of `current`, the current objects under
/// `prefix`. A record that cannot be read leaves its objects not known; only a
/// listing that the caller got wrong is an error. `listed` is what the caller
/// counted while it listed them.
pub(super) async fn decide(
    store: Arc<dyn ObjectStoreBackend>,
    prefix: &str,
    current: Vec<Listed>,
    listed: Counts,
    now_ns: i64,
) -> anyhow::Result<DeletionState> {
    let Judged {
        records,
        marks,
        unread,
        horizon_ns,
    } = judge(store, prefix, current, now_ns).await?;
    let mut state = DeletionState {
        listed,
        protection_horizon_ns: horizon_ns,
        ..DeletionState::default()
    };
    let mut not_known: Vec<NotKnownRecord> = unread
        .into_iter()
        .map(|failed| NotKnownRecord {
            record: failed.record,
            reason: failed.reason,
            counts: Counts::default(),
        })
        .collect();
    for (object, mark) in records.listed.iter().zip(&marks) {
        let row = match mark.row() {
            Row::Current => &mut state.current,
            Row::Held { named } => {
                if named {
                    state.held_named_for_deletion.add(object.bytes);
                }
                &mut state.held
            }
            Row::Inside => &mut state.delayed_inside_horizon,
            Row::Past => &mut state.delayed_past_horizon,
            Row::NotKnown(index) => {
                let record = not_known
                    .get_mut(index)
                    .context("an object is not known for no recorded reason")?;
                record.counts.add(object.bytes);
                &mut state.not_known.counts
            }
        };
        row.add(object.bytes);
    }
    not_known.retain(|record| record.counts.objects > 0);
    state.not_known.records = not_known;
    state.get_calls = records.get_calls.load(Ordering::Relaxed);
    state.get_bytes = records.get_bytes.load(Ordering::Relaxed);
    Ok(state)
}

/// Mark the listed objects of one unit.
///
/// A hold on one key keeps the unit. docs/deletion-and-gc.md, "Superseded
/// input and unreferenced part": "if a hold protects any one of them the whole
/// group is skipped for this pass and nothing in it is deleted". The retention
/// sweep applies the same rule to a bucket.
fn mark_unit(records: &Records, marks: &mut [Marks], unit: &Unit, holds: &LegalHoldCheck) {
    let held = unit.version_held || unit.keys.iter().any(|key| holds.is_protected(key));
    for index in unit.keys.iter().filter_map(|key| records.index(key)) {
        let mark = &mut marks[index];
        if held {
            mark.unit_held = true;
            continue;
        }
        match unit.side {
            Side::Inside => mark.inside = true,
            Side::Past => mark.past = true,
            Side::Undecided => mark.undecided = true,
        }
    }
}

/// Every listed object a bucket's records can name: what is under its own
/// prefixes, and the L0 data object of each of its commit records, which has
/// the writer, epoch and sequence number of the record in its key.
fn bucket_objects(records: &Records, work: &BucketWork) -> Vec<usize> {
    let bucket = &work.bucket;
    let mut found: Vec<usize> = Vec::new();
    for prefix in work.prefixes() {
        found.extend(records.under(&prefix));
    }
    for index in records.under(&work.prefix) {
        let Ok(commit) = keys::parse_commit_key(&records.listed[index].key) else {
            continue;
        };
        found.extend(records.under(&format!(
            "t/{}/{}/l0/{:04}/{}.{}.{:020}.",
            bucket.tenant_hash.to_hex(),
            bucket.signal.key_prefix(),
            bucket.shard,
            commit.writer_id,
            commit.epoch,
            commit.seq
        )));
    }
    found
}
