//! Input discovery and decode. Lists a sealed bucket, partitions its objects by key shape, decodes
//! every L0 commit record, sorts the inputs canonically, computes the
//! `input_set_hash`, and decodes each input segment's catalog down to
//! per-run absolute page ranges.
//!
//! Only catalog metadata is retained here: footers, the LABEL_DICT /
//! SERIES_IDS / SERIES_META sections, and (when present) the EXEMPLARS
//! section, whose records the merge copies verbatim into the output with only
//! their `series_index` remapped (ADR-0047 decision 3). Exemplar records are
//! small and bounded by the ingest admission cap, so they stay inside this
//! metadata bound. The verbatim TS/VAL/HIST page bytes are
//! fetched lazily during the merge ([`crate::build`]) with ranged GETs, so the
//! page data is one fetch window plus the series being materialized -- a
//! finished part releases its encoded bytes at its PUT (ADR-0979 decision 3), so
//! the parts are not a term -- not the whole bucket's page data
//! ([`crate::build`]'s header comment splits those terms and says which of them
//! a config knob sizes).
//!
//! The catalog metadata itself is retained for every input at once, from load
//! until the merge ends, so it is not bounded by one part or one series: it
//! holds one [`SeriesPlan`] and its [`RunPlan`]s per (input, series) entry and
//! grows with the input count times the series each input carries. A series'
//! label set is shared rather than copied per entry:
//! [`intern_catalog_labels`] points every input's plan for one series id at
//! the first input's copy, so the retained labels are one set per distinct
//! series in the bucket, whatever the input count (issue #3817).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::stream::{StreamExt, TryStreamExt, iter as stream_iter};
use ravel_commit::erasure::compute_compaction_input_set_hash;
use ravel_commit::keys::{self, BucketEntry};
use ravel_commit::record;
use ravel_object_store::{
    DrainStep, GetRange, MAX_LIST_PAGES, ObjectMeta, ObjectStoreBackend, StoreError, Unaddressable,
    drain_pages,
};
use ravel_proto::commit::v1::{CommitRecord, CompactionInputIdentity};
use ravel_segment::{
    ExemplarInput, FooterLocation, FooterOutcome, ReaderLimits, ValueKind, decode_catalog_v4,
    decode_catalog_v5, decode_exemplars_section, open_from_suffix, plan_ranges_v4,
};
use ravel_types::{LabelSet, SeriesId, Signal};

use crate::bucket::Bucket;
use crate::config::CompactorConfig;
use crate::error::{MaintainError, Result};
use crate::request_ledger::{
    PrespillStep, RequestLedger, RequestPhase, note_get, note_metadata, note_prespill,
    note_record_reads_in_flight, request_timer,
};
use ravel_cpu_gate::ReadSite;

/// Persistent section-kind numbers (docs/segment-format.md); not re-exported
/// by `ravel_segment`, named here as the format contract, same as ravel-bench.
const LABEL_DICT: u32 = 1;
const SERIES_IDS: u32 = 5;
const SERIES_META: u32 = 6;
const SERIES_IDX: u32 = 8;
const SERIES_META_CHUNKS: u32 = 9;
const EXEMPLARS: u32 = 10;

/// The partitioned result of listing a bucket's `c/<shard>/<hour>/` prefix
/// (partitions listed keys by shape). Unknown shapes are a hard
/// error surfaced by [`list_bucket`], never silently dropped.
#[derive(Debug, Default)]
pub struct BucketListing {
    /// Every listed L0 commit record key, on time or late (ADR-4561 R6). A
    /// planner takes its inputs from [`Self::planning_commit_keys`] instead.
    pub commit_keys: Vec<String>,
    /// The store's `last_modified` stamp of each of [`Self::commit_keys`], in
    /// unix milliseconds, index for index.
    pub commit_last_modified_ms: Vec<i64>,
    /// The commit records [`Self::classify_late`] found stamped at or after
    /// the bucket's late-commit cutoff (ADR-4561 R2), sorted. Empty until the
    /// listing is classified.
    pub late_commit_keys: Vec<String>,
    /// The cutoff the listing was classified under, in unix nanoseconds;
    /// `None` when it was not classified (the fence is off).
    pub late_commit_cutoff_ns: Option<i64>,
    /// Compaction record keys already present in the bucket.
    pub compaction_record_keys: Vec<String>,
    /// Selective-erasure rewrite record keys (`rw.<hash16>.cmt`, ADR-0064
    /// decision 3) present in the bucket. Recognized and surfaced here rather
    /// than treated as layout drift; the rewrite pass is what acts on
    /// them. Classifying them keeps `list_bucket` from hard-erroring on a
    /// bucket that has already been erased once.
    pub rewrite_record_keys: Vec<String>,
    /// The retention tombstone key, if the bucket is tombstoned.
    pub tombstone_key: Option<String>,
}

impl BucketListing {
    /// Split the commit records at `cutoff_ns` (ADR-4561 R2): a record whose
    /// stamp, in nanoseconds, is at or after the cutoff is late. Only commit
    /// records are classified. The split depends on the stamps alone, not on
    /// listing order or page boundaries.
    pub fn classify_late(&mut self, cutoff_ns: i64) {
        self.late_commit_keys = self
            .commit_keys
            .iter()
            .zip(&self.commit_last_modified_ms)
            .filter(|(_, ms)| is_late_stamp(**ms, cutoff_ns))
            .map(|(key, _)| key.clone())
            .collect();
        self.late_commit_cutoff_ns = Some(cutoff_ns);
    }

    /// The commit records a plan takes as its whole L0 set (ADR-4561 R4): every
    /// listed commit record less the late ones. On an unclassified listing this
    /// is [`Self::commit_keys`].
    pub fn planning_commit_keys(&self) -> Vec<String> {
        if ravel_invariant::inv_mutant!("catalog/plan-takes-late-record") {
            return self.commit_keys.clone();
        }
        if self.late_commit_keys.is_empty() {
            return self.commit_keys.clone();
        }
        self.commit_keys
            .iter()
            .filter(|key| self.late_commit_keys.binary_search(key).is_err())
            .cloned()
            .collect()
    }
}

/// Whether a commit record stamped `last_modified_ms` is late against
/// `cutoff_ns` (ADR-4561 R2).
pub fn is_late_stamp(last_modified_ms: i64, cutoff_ns: i64) -> bool {
    last_modified_ms.saturating_mul(1_000_000) >= cutoff_ns
}

/// List one bucket and classify every object by key shape.
/// A key matching no known shape is [`MaintainError::UnknownBucketEntry`]
/// (fail loud on layout drift), never skipped.
pub async fn list_bucket(store: &dyn ObjectStoreBackend, bucket: &Bucket) -> Result<BucketListing> {
    list_bucket_with_ledger(store, bucket, None).await
}

/// [`list_bucket`], counting each listing page into `ledger`'s
/// [`RequestPhase::List`] (ADR-0996 task 996-8). The listing drain is the same
/// one [`ravel_object_store::list_all`] performs, through the same
/// [`ravel_object_store::drain_pages`]; the only difference is a per-page hook,
/// so the request count is recorded where the page is fetched rather than
/// inferred afterwards from a total.
pub async fn list_bucket_with_ledger(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    ledger: Option<&RequestLedger>,
) -> Result<BucketListing> {
    let prefix = keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )?;
    let (metas, _) = list_all_counted(store, &prefix, ledger).await?;
    partition_bucket_listing(metas)
}

/// [`list_bucket`] over a strict listing (ADR-4233 decision 6): a key under the
/// bucket's prefix that the store cannot address fails with
/// [`MaintainError::UnaddressableKey`] instead of being left out.
pub(crate) async fn list_bucket_strict(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
) -> Result<BucketListing> {
    let prefix = keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )?;
    let (metas, unaddressable) = list_all_counted(store, &prefix, None).await?;
    refuse_unaddressable(&prefix, &unaddressable)?;
    partition_bucket_listing(metas)
}

/// [`list_bucket_strict`], counting each listing page into `ledger` like
/// [`list_bucket_with_ledger`]. The migrate walk's rewrite primitives plan from
/// this so a bucket holding a key the census cannot address fails the run
/// (ADR-4233 decision 6) rather than planning over a short listing, while still
/// charging the LIST under the request ledger's [`RequestPhase::List`].
pub(crate) async fn list_bucket_strict_with_ledger(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    ledger: Option<&RequestLedger>,
) -> Result<BucketListing> {
    let prefix = keys::commit_shard_hour_prefix(
        &bucket.tenant_hash,
        bucket.signal,
        bucket.shard,
        bucket.ingest_hour_bucket,
    )?;
    let (metas, unaddressable) = list_all_counted(store, &prefix, ledger).await?;
    refuse_unaddressable(&prefix, &unaddressable)?;
    partition_bucket_listing(metas)
}

/// [`MaintainError::UnaddressableKey`] naming the first of `unaddressable`'s
/// keys, when the listing of `prefix` skipped any.
pub(crate) fn refuse_unaddressable(prefix: &str, unaddressable: &Unaddressable) -> Result<()> {
    if unaddressable.count == 0 {
        return Ok(());
    }
    Err(MaintainError::UnaddressableKey {
        prefix: prefix.to_string(),
        key: unaddressable
            .sample
            .first()
            .map(|k| k.key.clone())
            .unwrap_or_default(),
        count: unaddressable.count,
    })
}

fn partition_bucket_listing(metas: Vec<ObjectMeta>) -> Result<BucketListing> {
    let mut listing = BucketListing::default();
    let mut commits: Vec<(String, i64)> = Vec::new();
    for meta in metas {
        match keys::partition_bucket_entry(&meta.key) {
            Ok(BucketEntry::CommitRecord(_)) => {
                commits.push((meta.key, meta.last_modified_unix_ms));
            }
            Ok(BucketEntry::CompactionRecord(_)) => listing.compaction_record_keys.push(meta.key),
            Ok(BucketEntry::RewriteRecord(_)) => listing.rewrite_record_keys.push(meta.key),
            Ok(BucketEntry::Tombstone(_)) => listing.tombstone_key = Some(meta.key),
            Err(keys::KeyError::UnknownBucketEntryShape(k)) => {
                return Err(MaintainError::UnknownBucketEntry(k));
            }
            Err(e) => return Err(MaintainError::Key(e)),
        }
    }
    // Deterministic order regardless of how the store paginated the listing.
    commits.sort();
    (listing.commit_keys, listing.commit_last_modified_ms) = commits.into_iter().unzip();
    listing.compaction_record_keys.sort();
    listing.rewrite_record_keys.sort();
    Ok(listing)
}

/// Drain every page of a listing, deduplicating by key per the cross-page
/// guarantee, recording one [`RequestPhase::List`] request per page.
///
/// Byte for byte the behaviour of [`ravel_object_store::list_all`]: both drain
/// through [`ravel_object_store::drain_pages`] with the same page ceiling, so
/// the dedup, the order check, and the typed refusal of a backend that repeats
/// its continuation token are identical. Only the counting hook is added, and a
/// listing response body is not visible at the store seam, so no byte figure
/// moves.
async fn list_all_counted(
    store: &dyn ObjectStoreBackend,
    prefix: &str,
    ledger: Option<&RequestLedger>,
) -> Result<(Vec<ObjectMeta>, Unaddressable)> {
    let mut out: Vec<ObjectMeta> = Vec::new();
    let unaddressable = drain_pages(
        prefix,
        None,
        MAX_LIST_PAGES,
        |_start_after, page_token| async move {
            // Recorded before the error check: a failed page was still spent.
            let timer = request_timer(ledger);
            let page = store.list(prefix, page_token).await;
            note_metadata(ledger, RequestPhase::List, timer);
            Ok(page?)
        },
        |meta: ObjectMeta| -> Result<DrainStep> {
            out.push(meta);
            Ok(DrainStep::Continue)
        },
    )
    .await?;
    Ok((out, unaddressable))
}

/// One decoded L0 input: its commit record plus the key it was listed at.
#[derive(Debug, Clone)]
pub struct InputRecord {
    pub commit_key: String,
    pub record: CommitRecord,
}

/// GET and decode every L0 commit record, verifying each record's key against
/// its own identity fields (ADR-0010 §7 discipline) and its signal against
/// the bucket, then sort the inputs canonically by
/// `(writer_id, writer_epoch, writer_seq)`.
///
/// The GETs run `concurrency` at a time: a compaction or a migration's bucket
/// rewrite passes [`crate::CompactorConfig::resolved_metadata_read_concurrency`],
/// every other caller in this crate
/// [`crate::CompactorConfig::input_read_concurrency`].
/// A bucket with hundreds of L0 inputs is otherwise one full store round trip
/// per input in sequence. Completion order does not reach the caller: the
/// canonical sort below re-establishes the one ordering the merge's tie-break
/// depends on, and `(writer_id, writer_epoch, writer_seq)` is unique per input
/// (it is what the commit key is built from), so the sort is total and the
/// result is identical at any concurrency.
pub async fn load_inputs(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    commit_keys: &[String],
    concurrency: usize,
) -> Result<Vec<InputRecord>> {
    load_inputs_with_ledger(store, bucket, commit_keys, concurrency, None).await
}

/// [`load_inputs`], counting each commit-record GET into `ledger`'s
/// [`RequestPhase::RecordRead`] with the response bytes it returned (ADR-0996
/// task 996-8), and the most of them in flight at once
/// ([`crate::RunLatencyReport::record_reads_in_flight_max`]).
pub async fn load_inputs_with_ledger(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    commit_keys: &[String],
    concurrency: usize,
    ledger: Option<&RequestLedger>,
) -> Result<Vec<InputRecord>> {
    // Box each GET future with an explicit `+ Send` bound before handing it to
    // `buffer_unordered`, the same workaround `crate::build::fetch_batch_pages`
    // documents: a bare `async` block borrowing the `&dyn ObjectStoreBackend`
    // makes rustc infer a late-bound lifetime whose `Send` it cannot prove is
    // general enough where the maintain loop is `tokio::spawn`ed.
    type InputFuture<'f> = Pin<Box<dyn Future<Output = Result<InputRecord>> + Send + 'f>>;
    let in_flight = AtomicU64::new(0);
    let futures: Vec<InputFuture<'_>> = commit_keys
        .iter()
        .map(|key| {
            Box::pin(load_one_input(store, bucket, key, &in_flight, ledger)) as InputFuture<'_>
        })
        .collect();
    let read: Result<Vec<InputRecord>> = stream_iter(futures)
        .buffer_unordered(concurrency.max(1))
        .try_collect()
        .await;
    note_prespill(ledger, PrespillStep::RecordReads);
    let mut inputs = read?;
    sort_canonically(&mut inputs);
    Ok(inputs)
}

/// Sort `inputs` by `(writer_id, writer_epoch, writer_seq)`, the canonical
/// order [`load_inputs`] returns them in.
pub(crate) fn sort_canonically(inputs: &mut [InputRecord]) {
    inputs.sort_by(|a, b| {
        (
            a.record.writer_id.as_str(),
            a.record.writer_epoch,
            a.record.writer_seq,
        )
            .cmp(&(
                b.record.writer_id.as_str(),
                b.record.writer_epoch,
                b.record.writer_seq,
            ))
    });
}

/// GET, decode and verify one L0 commit record, counted in `in_flight` while
/// its GET is. Named (not an inline `async`
/// block) so its future is `Send`-general over the borrowed store; see the
/// call site in [`load_inputs`].
async fn load_one_input(
    store: &dyn ObjectStoreBackend,
    bucket: &Bucket,
    key: &str,
    in_flight: &AtomicU64,
    ledger: Option<&RequestLedger>,
) -> Result<InputRecord> {
    note_record_reads_in_flight(ledger, in_flight.fetch_add(1, Ordering::Relaxed) + 1);
    let timer = request_timer(ledger);
    let got = store.get(key, GetRange::Full).await;
    in_flight.fetch_sub(1, Ordering::Relaxed);
    note_get(ledger, RequestPhase::RecordRead, timer, &got);
    let got = got?;
    let record = record::decode(&got.data)?;
    // The record's key must reconstruct to the key we listed it at.
    verify_commit_key(&record, key)?;
    verify_input_matches_bucket(bucket, &record)?;
    Ok(InputRecord {
        commit_key: key.to_string(),
        record,
    })
}

/// Verify a decoded commit record reconstructs to the key it was fetched at
/// (ADR-0010 §7 discipline). A corrupted-but-still-decodable record's own
/// identity fields, which `keys::reconstruct_data_key` later trusts, must not
/// name an object outside the tenant/shard/signal/hour the key it was stored
/// under implies. Shared by [`load_inputs`], the retention sweep, and the
/// superseded-input sweep.
pub(crate) fn verify_commit_key(record: &CommitRecord, key: &str) -> Result<()> {
    let expected = keys::commit_key_for_record(record)?;
    if expected == key {
        Ok(())
    } else {
        Err(MaintainError::Key(keys::KeyError::Malformed {
            key: key.to_string(),
            reason: format!("commit key does not match record identity (expected {expected:?})"),
        }))
    }
}

fn verify_input_matches_bucket(bucket: &Bucket, record: &CommitRecord) -> Result<()> {
    if record.tenant_hash.as_slice() != bucket.tenant_hash.0.as_slice() {
        return Err(MaintainError::Invariant(
            "input commit record tenant_hash does not match bucket".to_string(),
        ));
    }
    if record.shard != bucket.shard {
        return Err(MaintainError::Invariant(format!(
            "input commit record shard {} does not match bucket shard {}",
            record.shard, bucket.shard
        )));
    }
    if record.ingest_hour_bucket != bucket.ingest_hour_bucket {
        return Err(MaintainError::Invariant(format!(
            "input commit record hour {} does not match bucket hour {}",
            record.ingest_hour_bucket, bucket.ingest_hour_bucket
        )));
    }
    let signal = ravel_commit::signal::from_proto(record.signal)
        .map_err(|_| MaintainError::Invariant(format!("unknown signal {}", record.signal)))?;
    if signal != bucket.signal {
        return Err(MaintainError::SignalMismatch {
            expected: signal_name(bucket.signal),
            actual: signal_name(signal),
        });
    }
    Ok(())
}

fn signal_name(s: Signal) -> String {
    s.key_prefix().to_string()
}

/// Canonical version 1 `input_set_hash` for `inputs`. Inputs MUST already be
/// in canonical order (as [`load_inputs`] leaves them).
///
/// A thin wrapper over
/// [`ravel_commit::erasure::compute_compaction_input_set_hash`], the single
/// source of truth for this hash (issue #830): builds the identity list from
/// the decoded `InputRecord`s and delegates, so this crate carries no
/// hash-preimage logic of its own to drift from `ravel-catalog`'s
/// `seal_divergence`, which recomputes this hash from a version 1 record's
/// declared `inputs`. A version 2 (superseding) record's hash is
/// [`ravel_commit::erasure::compute_superseding_compaction_input_set_hash`]
/// instead.
pub fn input_set_hash(inputs: &[InputRecord]) -> [u8; 32] {
    let ids: Vec<CompactionInputIdentity> = inputs
        .iter()
        .map(|input| CompactionInputIdentity {
            writer_id: input.record.writer_id.clone(),
            writer_epoch: input.record.writer_epoch,
            writer_seq: input.record.writer_seq,
        })
        .collect();
    compute_compaction_input_set_hash(&ids)
}

/// One run's copy plan: dedup-priority provenance (from the input's COMMIT
/// RECORD), event-time bounds, sample count, and the
/// absolute byte ranges of its verbatim TS and VAL-or-HIST pages within the
/// input object. `page_abs` is the VAL page for a scalar series and the HIST
/// page for a histogram series (`kind` says which).
#[derive(Debug, Clone)]
pub struct RunPlan {
    pub created_unix_ns: i64,
    pub writer_epoch: u64,
    pub writer_seq: u64,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub sample_count: u32,
    pub ts_abs: (u64, u64),
    pub page_abs: (u64, u64),
    pub kind: ValueKind,
}

/// One series' merge input from one object: identity, labels, value kind, and
/// its ordered runs.
///
/// `labels` is shared: a series' label set is the same in every input that
/// carries it (its id is derived from them), so once a merge admits catalogs
/// through [`intern_catalog_labels`] every input's plan for one series points
/// at one allocation instead of holding its own copy.
#[derive(Debug, Clone)]
pub struct SeriesPlan {
    pub series_id: SeriesId,
    pub labels: Arc<LabelSet>,
    pub kind: ValueKind,
    pub runs: Vec<RunPlan>,
}

/// A merge group's key: the series id, then the value kind's encoding byte
/// (docs/segment-format.md, SERIES_META block 3). A series that carries two
/// kinds is two groups, adjacent in key order (ADR-0716 decision 1).
pub type SeriesKindKey = ([u8; 16], u8);

impl SeriesPlan {
    /// This plan's [`SeriesKindKey`].
    pub fn merge_key(&self) -> SeriesKindKey {
        (self.series_id.0, self.kind.to_byte())
    }
}

/// One merge group: every input's plan for one series and one value kind, each
/// with the index of its input, in canonical input order.
pub(crate) type KindGroup<'a> = Vec<(usize, &'a SeriesPlan)>;

/// Group every input's series by [`SeriesKindKey`]. `catalogs` is in canonical
/// input order, so each group is too, which is the run tie-break rule.
///
/// A group whose plans or runs disagree on the kind is a corrupt input and is
/// refused with [`MaintainError::Invariant`].
pub(crate) fn group_by_series_and_kind(
    catalogs: &[InputCatalog],
) -> Result<BTreeMap<SeriesKindKey, KindGroup<'_>>> {
    let mut groups: BTreeMap<SeriesKindKey, KindGroup<'_>> = BTreeMap::new();
    for (idx, catalog) in catalogs.iter().enumerate() {
        for series in &catalog.series {
            groups
                .entry(series.merge_key())
                .or_default()
                .push((idx, series));
        }
    }
    for group in groups.values() {
        let Some((_, first)) = group.first() else {
            continue;
        };
        let mixed = group.iter().any(|(_, plan)| {
            plan.kind != first.kind || plan.runs.iter().any(|run| run.kind != first.kind)
        });
        if mixed {
            return Err(MaintainError::Invariant(format!(
                "series {} has mixed value kinds across inputs",
                first.series_id.to_hex()
            )));
        }
    }
    Ok(groups)
}

/// Put `builds`, whose keys are distinct, in emission order and return the
/// index of the first build of every layer after the first, ascending.
///
/// A build's layer is its rank among the builds of its series id in kind-byte
/// order (ADR-0716, layered amendment). The order is by layer, then by series
/// id, so within a layer each id occurs once and the ids ascend. An output
/// object must not span two layers, which is the only part boundary a series
/// with more than one kind needs. With one build per id there is one layer, in
/// series-id order, and nothing is returned.
pub(crate) fn order_by_layer<T>(builds: &mut [T], key: impl Fn(&T) -> SeriesKindKey) -> Vec<usize> {
    builds.sort_unstable_by_key(&key);
    // The rank of every build that has one above 0.
    let mut ranks: BTreeMap<SeriesKindKey, usize> = BTreeMap::new();
    let mut layers = 1;
    let mut previous: Option<([u8; 16], usize)> = None;
    for build in builds.iter() {
        let key = key(build);
        let rank = match previous {
            Some((id, rank)) if id == key.0 => rank + 1,
            _ => 0,
        };
        if rank > 0 {
            ranks.insert(key, rank);
            layers = layers.max(rank + 1);
        }
        previous = Some((key.0, rank));
    }
    if ranks.is_empty() {
        return Vec::new();
    }
    let rank_of = |build: &T| ranks.get(&key(build)).copied().unwrap_or(0);
    builds.sort_unstable_by_key(|build| (rank_of(build), key(build)));
    (1..layers)
        .map(|layer| builds.partition_point(|build| rank_of(build) < layer))
        .collect()
}

/// One decoded input object ready for the merge: the data-object key to fetch
/// pages from, and its per-series catalog in series-id order.
#[derive(Debug, Clone)]
pub struct InputCatalog {
    pub object_key: String,
    pub series: Vec<SeriesPlan>,
    /// Every exemplar this input carries (ADR-0047 decision 3), in the
    /// object's own stored order, with `series_index` already resolved to the
    /// series id it named. The output writer resolves the id back into an
    /// index in the *output's* SERIES_IDS ordering, which is the whole remap:
    /// the record's other fields are copied verbatim and never merged,
    /// deduplicated, re-capped, or re-sampled.
    ///
    /// Empty when the input has no EXEMPLARS section, which is the common case
    /// and always legal. Unlike page bytes, these are retained (not fetched
    /// lazily during the merge): a record is ~40 bytes plus attributes and the
    /// admission cap bounds how many an object can hold, so this stays inside
    /// the "catalog metadata" memory bound rather than scaling with the
    /// bucket's data.
    pub exemplars: Vec<ExemplarInput>,
}

impl InputCatalog {
    /// The merge group an exemplar of `series_id` in this input belongs to: the
    /// series under the one kind this input records for it. Relies on `series`
    /// being in series-id order.
    ///
    /// An input that does not list the series is corrupt and is refused with
    /// [`MaintainError::Invariant`].
    pub(crate) fn exemplar_merge_key(&self, series_id: &SeriesId) -> Result<SeriesKindKey> {
        self.series
            .binary_search_by_key(&series_id.0, |plan| plan.series_id.0)
            .ok()
            .and_then(|index| self.series.get(index))
            .map(SeriesPlan::merge_key)
            .ok_or_else(|| {
                MaintainError::Invariant(format!(
                    "input {} carries an exemplar of series {}, which its catalog does not list",
                    self.object_key,
                    series_id.to_hex()
                ))
            })
    }

    /// Decoded heap this catalog holds while retained for planning, labels
    /// excluded: the series and run plan structs, the run vectors and the
    /// object key, plus the exemplar records shallowly. Charged to
    /// [`crate::config::MergeMemoryTracker::add_catalog_plan_bytes`].
    pub fn plan_heap_bytes(&self) -> u64 {
        let mut plans = std::mem::size_of::<InputCatalog>()
            + self.object_key.capacity()
            + self.series.capacity() * std::mem::size_of::<SeriesPlan>()
            + self.exemplars.capacity() * std::mem::size_of::<ExemplarInput>();
        for series in &self.series {
            plans += series.runs.capacity() * std::mem::size_of::<RunPlan>();
        }
        plans as u64
    }
}

/// Decoded heap one shared label set holds: its `Arc` allocation and each
/// label's two strings.
pub fn label_heap_bytes(labels: &LabelSet) -> u64 {
    let mut bytes = 2 * std::mem::size_of::<usize>()
        + std::mem::size_of::<LabelSet>()
        + labels.len() * std::mem::size_of::<ravel_types::Label>();
    for label in labels.iter() {
        bytes += label.name.len() + label.value.len();
    }
    bytes as u64
}

/// Label sets already retained by a merge's admitted catalogs, keyed by
/// series id. Lives for one bucket's catalog load.
pub type LabelInterner = HashMap<SeriesId, Arc<LabelSet>>;

/// Point every series plan of `catalog` at the label set an earlier admitted
/// catalog retained for the same series, or retain this catalog's own when
/// the series is new. Returns the label heap newly retained.
///
/// Admitting catalogs in canonical input order keeps the first input's label
/// set for each series, the one the merge used before it shared them, so the
/// merged output does not change.
pub fn intern_catalog_labels(interner: &mut LabelInterner, catalog: &mut InputCatalog) -> u64 {
    let mut retained = 0u64;
    for series in &mut catalog.series {
        match interner.get(&series.series_id) {
            Some(shared) => series.labels = Arc::clone(shared),
            None => {
                retained += label_heap_bytes(&series.labels);
                interner.insert(series.series_id, Arc::clone(&series.labels));
            }
        }
    }
    retained
}

/// Decode one input's catalog into per-run absolute page ranges, stamping
/// every run's provenance from the input's commit record.
///
/// Footer is located by a suffix probe (one GET, growing to a second GET only
/// if the probe missed the footer). The catalog sections are then read: an
/// object carrying the sparse catalog pair needs the whole object for the
/// sparse decode, but an object carrying the whole-section SERIES_META needs
/// only its three catalog sections, fetched by range. Either shape occurs at
/// L0: a busy shard flushes 4096+ series in one object, so the sparse branch
/// is a routine L0 input, not just a compacted output.
pub async fn load_input_catalog(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    input: &InputRecord,
) -> Result<InputCatalog> {
    let object_key = keys::reconstruct_data_key(&input.record)?;
    load_catalog_from_object(
        store,
        config,
        object_key,
        input.record.created_unix_ns,
        input.record.writer_epoch,
        input.record.writer_seq,
    )
    .await
}

/// The object-key-parametrized core of [`load_input_catalog`], generalized so
/// a caller with an object key from something other than an L0
/// [`InputRecord`] (an L1 compaction or rewrite part, which carries no
/// writer identity of its own) can still decode a catalog. `created_unix_ns`,
/// `writer_epoch`, and `writer_seq` stamp every [`RunPlan`]'s provenance
/// fields exactly as [`load_input_catalog`] does from its `InputRecord`. An
/// L1 part's runs each keep the provenance of the writes they came from,
/// which no single triple describes, so the erasure rewrite passes zeros and
/// restamps every run from the part's own stored catalog, per-sample
/// provenance column included, before it reads any provenance field.
pub async fn load_catalog_from_object(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    object_key: String,
    created_unix_ns: i64,
    writer_epoch: u64,
    writer_seq: u64,
) -> Result<InputCatalog> {
    let limits = ReaderLimits::default();
    let ledger = config.request_ledger.as_ref();

    // Locate the footer from a suffix probe.
    let timer = request_timer(ledger);
    let probe = store
        .get(&object_key, GetRange::Suffix(config.footer_probe_bytes))
        .await;
    note_get(ledger, RequestPhase::CatalogRead, timer, &probe);
    let probe = probe?;
    let total = probe.total_size;
    let loc = match open_from_suffix(&probe.data, total, limits)? {
        FooterOutcome::Ready(loc) => loc,
        FooterOutcome::NeedRange { offset, len } => {
            let timer = request_timer(ledger);
            let tail = store
                .get(&object_key, GetRange::Range(offset, offset + len))
                .await;
            note_get(ledger, RequestPhase::CatalogRead, timer, &tail);
            let tail = tail?;
            match open_from_suffix(&tail.data, total, limits)? {
                FooterOutcome::Ready(loc) => loc,
                FooterOutcome::NeedRange { .. } => {
                    return Err(MaintainError::Segment(
                        ravel_segment::SegmentError::Truncated,
                    ));
                }
            }
        }
    };
    crate::compat_policy::refuse_unknown_sections(
        &object_key,
        &loc.unknown_section_kinds,
        loc.version,
    )?;
    let sparse = catalog_is_sparse(&loc)?;
    let version = loc.version;
    let footer = loc.footer;
    let sections = if sparse {
        // Sparse decode needs the whole object. An L0 flush of 4096+ series is
        // ordinary (a busy shard reaches it in one flush), so this branch is a
        // routine input shape, not a rare one; the whole-object GET is the
        // stated cost of the sparse catalog decode, not evidence of a corner
        // case.
        let timer = request_timer(ledger);
        let whole = store.get(&object_key, GetRange::Full).await;
        note_get(ledger, RequestPhase::CatalogRead, timer, &whole);
        CatalogSections::Sparse(whole?.data)
    } else {
        CatalogSections::Dense {
            dict: get_section(store, &object_key, &footer, LABEL_DICT, ledger).await?,
            ids: get_section(store, &object_key, &footer, SERIES_IDS, ledger).await?,
            meta: get_section(store, &object_key, &footer, SERIES_META, ledger).await?,
        }
    };
    // An absent EXEMPLARS section is legal and the common case: this costs two
    // extra ranged GETs (the LABEL_DICT the attributes intern into, and the
    // section itself) only for an object that actually carries exemplars.
    // The fetch happens here, before the catalog decode below rather than
    // beside the exemplar decode, so the gated job can own the bytes; a
    // corrupt catalog section therefore pays these two GETs before it fails.
    let exemplar_sections = if footer.sections.iter().any(|s| s.kind == EXEMPLARS) {
        Some((
            get_section(store, &object_key, &footer, LABEL_DICT, ledger).await?,
            get_section(store, &object_key, &footer, EXEMPLARS, ledger).await?,
        ))
    } else {
        None
    };

    // Every decode of this catalog runs as one job on the read gate (ADR-1702),
    // sized by the bytes it decodes. The job owns the fetched sections.
    let bytes = sections.len()
        + exemplar_sections
            .as_ref()
            .map_or(0, |(dict, section)| dict.len() + section.len());
    let key = object_key.clone();
    let (series, exemplars) = config
        .read_gate
        .run(ReadSite::Compaction, bytes as u64, move || {
            let series = decode_catalog_plans(
                &footer,
                version,
                sections,
                created_unix_ns,
                writer_epoch,
                writer_seq,
                limits,
            )?;
            let exemplars =
                decode_input_exemplars(&key, &footer, limits, &series, exemplar_sections)?;
            Ok::<_, MaintainError>((series, exemplars))
        })
        .await??;

    Ok(InputCatalog {
        object_key,
        series,
        exemplars,
    })
}

/// The catalog sections of one input, as fetched for its decode.
enum CatalogSections {
    /// The whole object, for the sparse catalog.
    Sparse(bytes::Bytes),
    /// LABEL_DICT, SERIES_IDS and SERIES_META, for the whole-section catalog.
    Dense {
        dict: bytes::Bytes,
        ids: bytes::Bytes,
        meta: bytes::Bytes,
    },
}

impl CatalogSections {
    fn len(&self) -> usize {
        match self {
            CatalogSections::Sparse(whole) => whole.len(),
            CatalogSections::Dense { dict, ids, meta } => dict.len() + ids.len() + meta.len(),
        }
    }
}

/// Decode one input's catalog and plan every run's absolute page ranges,
/// stamping each [`RunPlan`] with the given provenance.
fn decode_catalog_plans(
    footer: &ravel_segment::Footer,
    version: u16,
    sections: CatalogSections,
    created_unix_ns: i64,
    writer_epoch: u64,
    writer_seq: u64,
    limits: ReaderLimits,
) -> Result<Vec<SeriesPlan>> {
    let entries = match sections {
        CatalogSections::Sparse(whole) => decode_catalog_v5(footer, version, &whole, limits)?,
        CatalogSections::Dense { dict, ids, meta } => {
            decode_catalog_v4(footer, version, &dict, &ids, &meta, limits)?
        }
    };

    // Absolute page ranges for every (series, run), in the same nested order
    // decode_catalog_v4/v5 produced the entries.
    let refs: Vec<&ravel_segment::SeriesEntryV4> = entries.iter().collect();
    let planned = plan_ranges_v4(footer, &refs)?;

    let mut series = Vec::with_capacity(entries.len());
    let mut planned_iter = planned.into_iter();
    for entry in &entries {
        let kind = entry.entry.value_kind;
        let mut runs = Vec::with_capacity(entry.runs.len());
        for run in &entry.runs {
            let range = planned_iter.next().ok_or_else(|| {
                MaintainError::Invariant("plan_ranges_v4 produced fewer ranges than runs".into())
            })?;
            let page_abs = match kind {
                ValueKind::Scalar | ValueKind::DeltaScalar => range.val_range,
                ValueKind::Histogram | ValueKind::DeltaHistogram => range.hist_range,
            };
            runs.push(RunPlan {
                created_unix_ns,
                writer_epoch,
                writer_seq,
                min_ts_ns: run.min_ts_ns,
                max_ts_ns: run.max_ts_ns,
                sample_count: run.sample_count,
                ts_abs: range.ts_range,
                page_abs,
                kind,
            });
        }
        series.push(SeriesPlan {
            series_id: entry.entry.series_id,
            labels: Arc::new(entry.entry.labels.clone()),
            kind,
            runs,
        });
    }
    if planned_iter.next().is_some() {
        return Err(MaintainError::Invariant(
            "plan_ranges_v4 produced more ranges than runs".into(),
        ));
    }
    Ok(series)
}

/// Whether an object carries the sparse catalog (SERIES_IDX kind 8 +
/// SERIES_META_CHUNKS kind 9) rather than the whole-section SERIES_META
/// (kind 6), decided by which sections the footer lists.
///
/// Presence, not the trailer version and not the series count, is the reader
/// contract: docs/segment-format.md's "Sparse catalog" section states that the
/// sparse-emission threshold is a writer-side constant and that "presence is
/// signalled by the sections themselves". Selecting on the version instead
/// would silently route every object written at some later version to the
/// whole-catalog branch, where it would look for a section the object does not
/// carry (ADR-0092 decision 7). The whole [`FooterLocation`] is taken rather
/// than just its footer so that `version` is visibly in scope and visibly
/// unused: this decision does not depend on it.
///
/// Fails closed on half a pair. The format doc makes "one half of the sparse
/// pair without the other" Corrupted, so it is reported as
/// [`ravel_segment::SegmentError::SparseSectionsIncomplete`], never resolved
/// to one branch or the other. `validate_sections` already rejects that shape
/// at open time; the check is repeated here so this branch never depends on a
/// caller having run it.
fn catalog_is_sparse(loc: &FooterLocation) -> Result<bool> {
    let has = |kind: u32| loc.footer.sections.iter().any(|s| s.kind == kind);
    match (has(SERIES_IDX), has(SERIES_META_CHUNKS)) {
        (true, true) => Ok(true),
        (false, false) => Ok(false),
        _ => Err(MaintainError::Segment(
            ravel_segment::SegmentError::SparseSectionsIncomplete,
        )),
    }
}

/// Decode one input's EXEMPLARS section (kind 10, ADR-0047) and resolve each
/// record's `series_index` to the series id it names, so the merge can hand the
/// records to the output writer and let it re-resolve the index against the
/// output's own SERIES_IDS ordering (docs/segment-format.md "Compaction rule").
///
/// `sections` is the object's LABEL_DICT and EXEMPLARS section bytes, or `None`
/// when the footer lists no EXEMPLARS section, which yields no exemplars.
///
/// `series` MUST be the object's catalog in SERIES_IDS order, which is what
/// `decode_catalog_v4`/`decode_catalog_v5` return: that ordering is what makes
/// `series_index` an index into it. The decoder already rejects an index at or
/// beyond `footer.series_count`, and a catalog whose length disagrees with
/// `series_count` is a corrupt object rather than something to index into
/// hopefully, so it fails loud here.
fn decode_input_exemplars(
    object_key: &str,
    footer: &ravel_segment::Footer,
    limits: ReaderLimits,
    series: &[SeriesPlan],
    sections: Option<(bytes::Bytes, bytes::Bytes)>,
) -> Result<Vec<ExemplarInput>> {
    let Some((dict, section)) = sections else {
        return Ok(Vec::new());
    };
    if series.len() as u64 != footer.series_count {
        return Err(MaintainError::Invariant(format!(
            "input {object_key} decoded {} series but its footer claims {}; \
             exemplar series_index values cannot be resolved",
            series.len(),
            footer.series_count
        )));
    }
    let records = decode_exemplars_section(footer, &dict, &section, limits)?;

    let mut out = Vec::with_capacity(records.len());
    for r in records {
        let idx = usize::try_from(r.series_index).map_err(|_| {
            MaintainError::Invariant("exemplar series_index overflows usize".into())
        })?;
        let plan = series.get(idx).ok_or_else(|| {
            MaintainError::Invariant(format!(
                "exemplar series_index {idx} is outside input {object_key}'s catalog"
            ))
        })?;
        out.push(ExemplarInput {
            series_id: plan.series_id,
            ts_ns: r.ts_ns,
            value: r.value,
            trace_id: r.trace_id,
            span_id: r.span_id,
            attrs: r.attrs,
        });
    }
    Ok(out)
}

async fn get_section(
    store: &dyn ObjectStoreBackend,
    key: &str,
    footer: &ravel_segment::Footer,
    kind: u32,
    ledger: Option<&RequestLedger>,
) -> Result<bytes::Bytes> {
    let section = footer
        .sections
        .iter()
        .find(|s| s.kind == kind)
        .ok_or(StoreError::Corrupted(format!(
            "missing section kind {kind}"
        )))?;
    let timer = request_timer(ledger);
    let got = store
        .get(
            key,
            GetRange::Range(section.offset, section.offset + section.len),
        )
        .await;
    note_get(ledger, RequestPhase::CatalogRead, timer, &got);
    Ok(got?.data)
}

/// A store wrapper that records the length of every suffix GET, for tests
/// that pin the footer probe size a catalog load requests.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(crate) mod probe_recorder {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use bytes::Bytes;
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{
        Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
        ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
    };

    #[derive(Default)]
    pub(crate) struct SuffixRecordingStore {
        inner: MemoryStore,
        suffixes: Mutex<Vec<u64>>,
    }

    impl SuffixRecordingStore {
        /// The requested length of every suffix GET, in issue order.
        pub(crate) fn suffix_lengths(&self) -> Vec<u64> {
            self.suffixes.lock().expect("lock").clone()
        }
    }

    #[async_trait]
    impl ObjectStoreBackend for SuffixRecordingStore {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            if let GetRange::Suffix(n) = range {
                self.suffixes.lock().expect("lock").push(n);
            }
            self.inner.get(key, range).await
        }

        async fn put_multipart<'a>(
            &'a self,
            key: &str,
        ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
            self.inner.put_multipart(key).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    //! Catalog-form selection (ADR-0092 decision 7): which of the two catalog
    //! bodies an input carries is read off the footer's section list, not off
    //! the trailer version and not off the series count.

    use ravel_segment::{
        IngestBounds, SUPPORTED_VERSIONS, SegmentError, SegmentIdentity, SegmentWriter, SeriesInput,
    };
    use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, TenantId};

    use super::*;

    const TENANT: &str = "acme";

    /// A real object above the sparse-emission threshold, written by the
    /// production writer, so its footer carries the SERIES_IDX +
    /// SERIES_META_CHUNKS pair exactly as a busy shard's L0 flush would.
    fn sparse_object() -> Vec<u8> {
        let tenant = TenantId::new(TENANT);
        let n = ravel_segment::V5_SPARSE_THRESHOLD as usize;
        let mut series = Vec::with_capacity(n);
        for i in 0..n {
            let metric = format!("m{i:05}");
            let labels = LabelSet::new(vec![Label {
                name: METRIC_NAME_LABEL.to_string(),
                value: metric.clone(),
            }])
            .expect("valid labels");
            series.push(SeriesInput {
                series_id: SeriesId::compute(&tenant, &metric, &labels).expect("series id"),
                labels,
                samples: vec![Sample {
                    ts_ns: i as i64 + 1,
                    value: i as f64,
                }],
            });
        }
        let identity = SegmentIdentity {
            tenant_hash: tenant.hash().0,
            shard: 3,
            writer_id: uuid::Uuid::from_u128(1).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 1,
            max_ingest_ts_ns: 1,
        };
        SegmentWriter::write(series, identity, bounds)
            .expect("write sparse object")
            .bytes
            .to_vec()
    }

    fn has_section(loc: &FooterLocation, kind: u32) -> bool {
        loc.footer.sections.iter().any(|s| s.kind == kind)
    }

    /// Rewrites the trailer's version field in place and recomputes
    /// `footer_crc32c` over the changed bytes, so the object is well formed at
    /// every other layer and only its version differs.
    fn set_trailer_version(bytes: &mut [u8], loc: &FooterLocation, version: u16) {
        let trailer = loc.trailer_offset as usize;
        let footer_bytes = &bytes[loc.footer_offset as usize..trailer];
        let footer_len = (trailer - loc.footer_offset as usize) as u32;
        let signal = bytes[trailer + 10];
        let reserved = bytes[trailer + 11];
        let magic = [
            bytes[trailer + 12],
            bytes[trailer + 13],
            bytes[trailer + 14],
            bytes[trailer + 15],
        ];
        let mut crc = crc32c::crc32c(footer_bytes);
        crc = crc32c::crc32c_append(crc, &footer_len.to_le_bytes());
        crc = crc32c::crc32c_append(crc, &version.to_le_bytes());
        crc = crc32c::crc32c_append(crc, &[signal, reserved]);
        crc = crc32c::crc32c_append(crc, &magic);
        bytes[trailer + 4..trailer + 8].copy_from_slice(&crc.to_le_bytes());
        bytes[trailer + 8..trailer + 10].copy_from_slice(&version.to_le_bytes());
    }

    /// An object carrying the sparse pair takes the sparse decode branch
    /// whatever its trailer version says. A version-keyed selection would send
    /// a future object down the whole-catalog branch, which then looks for a
    /// kind-6 SERIES_META the object does not carry.
    ///
    /// The full reader path cannot be driven with such an object: `parse_footer`
    /// rejects any version outside `SUPPORTED_VERSIONS` before the branch is
    /// reached, which the middle of this test asserts. So the branch selection
    /// is driven directly, on the footer decoded from the retrailered bytes.
    #[test]
    fn sparse_branch_selected_by_section_presence_not_version() {
        let mut bytes = sparse_object();
        let loc = ravel_segment::open_from_full(&bytes, ReaderLimits::default())
            .expect("open the sparse object");
        assert!(
            has_section(&loc, SERIES_IDX) && has_section(&loc, SERIES_META_CHUNKS),
            "the writer must have emitted the sparse pair"
        );
        assert!(
            !has_section(&loc, SERIES_META),
            "the sparse pair replaces the whole-section catalog"
        );
        assert!(
            catalog_is_sparse(&loc).expect("classify the untampered object"),
            "an object carrying the sparse pair is on the sparse branch"
        );

        // A trailer version other than the one this build writes.
        let other = SUPPORTED_VERSIONS.newest() + 1;
        set_trailer_version(&mut bytes, &loc, other);

        // The reader gate rejects it before the branch is reached, so the
        // branch is exercised directly below rather than through a load.
        let opened = ravel_segment::parse_footer(bytes.len() as u64, &bytes);
        assert!(
            matches!(opened, Err(SegmentError::UnsupportedVersion(v)) if v == other),
            "expected the version gate to reject the retrailered object, got {opened:?}"
        );

        // The retrailer changed no footer byte, so the section list the branch
        // reads is the object's own.
        let footer: ravel_segment::Footer =
            prost::Message::decode(&bytes[loc.footer_offset as usize..loc.trailer_offset as usize])
                .expect("decode the retrailered object's footer");
        assert_eq!(footer, loc.footer);
        let future = FooterLocation {
            footer,
            version: other,
            ..loc
        };
        assert!(
            catalog_is_sparse(&future).expect("classify the retrailered object"),
            "section presence, not the trailer version, selects the sparse branch"
        );
    }

    /// Half a sparse pair stays Corrupted (docs/segment-format.md validation:
    /// "one half of the sparse pair without the other"), never silently
    /// resolved to either branch.
    #[test]
    fn half_a_sparse_pair_is_corrupted() {
        let bytes = sparse_object();
        let loc = ravel_segment::open_from_full(&bytes, ReaderLimits::default())
            .expect("open the sparse object");

        for dropped in [SERIES_IDX, SERIES_META_CHUNKS] {
            let mut half = loc.clone();
            half.footer.sections.retain(|s| s.kind != dropped);
            assert!(
                has_section(&half, SERIES_IDX) != has_section(&half, SERIES_META_CHUNKS),
                "the fixture must carry exactly one half of the pair"
            );
            let got = catalog_is_sparse(&half);
            assert!(
                matches!(
                    got,
                    Err(MaintainError::Segment(
                        SegmentError::SparseSectionsIncomplete
                    ))
                ),
                "dropping section kind {dropped} must fail closed, got {got:?}"
            );
        }
    }
    /// Hands out the same continuation token on every `list` call, with one
    /// in-order key per page: the spinning backend `list_all_counted` used to
    /// page against forever before it drained through
    /// [`ravel_object_store::drain_pages`].
    struct RepeatingTokenStore {
        calls: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for RepeatingTokenStore {
        async fn put(
            &self,
            _key: &str,
            _data: bytes::Bytes,
            _opts: ravel_object_store::PutOptions,
        ) -> std::result::Result<ravel_object_store::PutOutcome, StoreError> {
            Err(StoreError::Permanent("put not supported".to_string()))
        }

        async fn get(
            &self,
            _key: &str,
            _range: GetRange,
        ) -> std::result::Result<ravel_object_store::GetOutcome, StoreError> {
            Err(StoreError::NotFound)
        }

        async fn head(&self, _key: &str) -> std::result::Result<ObjectMeta, StoreError> {
            Err(StoreError::NotFound)
        }

        async fn list(
            &self,
            prefix: &str,
            _page: Option<ravel_object_store::PageToken>,
        ) -> std::result::Result<ravel_object_store::ListPage, StoreError> {
            let seq = self
                .calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(ravel_object_store::ListPage {
                objects: vec![ObjectMeta {
                    key: format!("{prefix}{seq:08}"),
                    size: 0,
                    etag: ravel_object_store::Etag(String::new()),
                    version: ravel_object_store::Version(String::new()),
                    last_modified_unix_ms: 0,
                }],
                next: Some(ravel_object_store::PageToken("stuck".to_string())),
                unaddressable: Vec::new(),
            })
        }

        async fn list_delimited(
            &self,
            _prefix: &str,
        ) -> std::result::Result<ravel_object_store::DelimitedList, StoreError> {
            Err(StoreError::Permanent(
                "list_delimited not supported".to_string(),
            ))
        }

        async fn delete(&self, _key: &str) -> std::result::Result<(), StoreError> {
            Ok(())
        }

        fn capabilities(&self) -> ravel_object_store::Capabilities {
            ravel_object_store::Capabilities::mandatory()
        }
    }

    /// #1448 finding 2: `list_all_counted` claimed to be `list_all` plus a
    /// counting hook while draining with no bound of its own. A backend that
    /// repeats its continuation token must now stop it after exactly two
    /// pages with the typed store error, having recorded exactly one
    /// `RequestPhase::List` request per page issued.
    #[tokio::test]
    async fn list_all_counted_refuses_a_repeated_continuation_token() {
        let store = RepeatingTokenStore {
            calls: std::sync::atomic::AtomicU64::new(0),
        };
        let ledger = RequestLedger::new();

        let err = list_all_counted(&store, "t/bucket/", Some(&ledger))
            .await
            .expect_err("a repeated continuation token must be a typed error");
        assert!(
            matches!(
                &err,
                MaintainError::Store(StoreError::ListRepeatedToken { prefix })
                    if prefix == "t/bucket/"
            ),
            "got {err:?}"
        );
        assert_eq!(
            store.calls.load(std::sync::atomic::Ordering::Relaxed),
            2,
            "the drain detects the repeat on the second page and issues no third"
        );
        assert_eq!(
            ledger.report().phase(RequestPhase::List).requests,
            2,
            "the per-page counting hook fired once per page issued"
        );
    }

    /// The RSEG catalog load slices no section from its footer probe, so it
    /// keeps the shared 64 KiB probe rather than the larger RLOG one.
    #[tokio::test]
    async fn rseg_catalog_probe_uses_the_shared_64_kib_default() {
        let tenant = TenantId::new(TENANT);
        let series = (0..2)
            .map(|i| {
                let metric = format!("m{i}");
                let labels = LabelSet::new(vec![Label {
                    name: METRIC_NAME_LABEL.to_string(),
                    value: metric.clone(),
                }])
                .expect("valid labels");
                SeriesInput {
                    series_id: SeriesId::compute(&tenant, &metric, &labels).expect("series id"),
                    labels,
                    samples: vec![Sample {
                        ts_ns: i + 1,
                        value: i as f64,
                    }],
                }
            })
            .collect();
        let identity = SegmentIdentity {
            tenant_hash: tenant.hash().0,
            shard: 3,
            writer_id: uuid::Uuid::from_u128(1).to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 1,
            max_ingest_ts_ns: 1,
        };
        let bytes = SegmentWriter::write(series, identity, bounds)
            .expect("write object")
            .bytes;
        let store = probe_recorder::SuffixRecordingStore::default();
        store
            .put(
                "l0/rseg-probe",
                bytes,
                ravel_object_store::PutOptions::default(),
            )
            .await
            .expect("put");

        let config = CompactorConfig::default();
        let catalog = load_catalog_from_object(&store, &config, "l0/rseg-probe".into(), 1, 1, 1)
            .await
            .expect("load catalog");
        assert_eq!(catalog.series.len(), 2);
        assert_eq!(store.suffix_lengths(), [65_536]);
    }

    /// A listing of two commit records whose second is stamped at the cutoff,
    /// classified, so the fence leaves that one out of the plan.
    fn listing_with_one_late_record() -> BucketListing {
        let cutoff_ns = 2_000 * 1_000_000;
        let mut listing = BucketListing {
            commit_keys: vec!["c/0/1/a.1.1.cmt".into(), "c/0/1/b.1.1.cmt".into()],
            commit_last_modified_ms: vec![1_999, 2_000],
            ..Default::default()
        };
        listing.classify_late(cutoff_ns);
        assert_eq!(listing.late_commit_keys, ["c/0/1/b.1.1.cmt"]);
        listing
    }

    /// A catalog of one series whose plan says `plan` and whose one run says
    /// `run`.
    fn catalog_of(id: u8, plan: ValueKind, run: ValueKind) -> InputCatalog {
        InputCatalog {
            object_key: String::new(),
            series: vec![SeriesPlan {
                series_id: SeriesId([id; 16]),
                labels: Arc::default(),
                kind: plan,
                runs: vec![RunPlan {
                    created_unix_ns: 0,
                    writer_epoch: 0,
                    writer_seq: 0,
                    min_ts_ns: 0,
                    max_ts_ns: 0,
                    sample_count: 1,
                    ts_abs: (0, 0),
                    page_abs: (0, 0),
                    kind: run,
                }],
            }],
            exemplars: Vec::new(),
        }
    }

    /// The key orders by series id, then by the kind's encoding byte in
    /// docs/segment-format.md (0 = VAL_SCALAR, 1 = VAL_HISTOGRAM), whatever
    /// order the inputs come in, and each group keeps canonical input order.
    #[test]
    fn series_group_by_id_then_kind_encoding_byte() {
        use ValueKind::{Histogram, Scalar};
        let catalogs = [
            catalog_of(2, Scalar, Scalar),
            catalog_of(1, Histogram, Histogram),
            catalog_of(1, Scalar, Scalar),
            catalog_of(1, Histogram, Histogram),
        ];
        let groups: Vec<(SeriesKindKey, Vec<usize>)> = group_by_series_and_kind(&catalogs)
            .expect("homogeneous inputs")
            .into_iter()
            .map(|(key, group)| (key, group.into_iter().map(|(idx, _)| idx).collect()))
            .collect();
        assert_eq!(
            groups,
            [
                (([1; 16], 0), vec![2]),
                (([1; 16], 1), vec![1, 3]),
                (([2; 16], 0), vec![0]),
            ]
        );
    }

    /// `builds` as `(id, kind byte)` after [`order_by_layer`], and the layer
    /// starts it returns.
    fn layered(builds: &[(u8, u8)]) -> (Vec<(u8, u8)>, Vec<usize>) {
        let mut builds = builds.to_vec();
        let starts = order_by_layer(&mut builds, |&(id, kind)| ([id; 16], kind));
        (builds, starts)
    }

    /// One id in four kinds has ranks 0 to 3 in kind-byte order, whatever order
    /// the builds come in: four layers of one build.
    #[test]
    fn layers_rank_one_id_by_kind_byte() {
        for input in [
            [(7, 0), (7, 1), (7, 2), (7, 3)],
            [(7, 2), (7, 0), (7, 3), (7, 1)],
        ] {
            assert_eq!(
                layered(&input),
                (vec![(7, 0), (7, 1), (7, 2), (7, 3)], vec![1, 2, 3])
            );
        }
    }

    /// A build's layer is its rank among its own id's builds and not its kind:
    /// ids 2 and 4 have no kind 0, and their lowest kind is in layer 0.
    #[test]
    fn layers_mix_kinds_and_keep_ids_ascending() {
        assert_eq!(
            layered(&[
                (5, 0),
                (4, 3),
                (4, 1),
                (3, 1),
                (3, 0),
                (2, 1),
                (1, 3),
                (1, 2),
                (1, 0),
            ]),
            (
                vec![
                    (1, 0),
                    (2, 1),
                    (3, 0),
                    (4, 1),
                    (5, 0),
                    (1, 2),
                    (3, 1),
                    (4, 3),
                    (1, 3),
                ],
                vec![5, 8]
            )
        );
    }

    /// One build per id is one layer in id order, with no boundary, whatever
    /// the kinds are.
    #[test]
    fn layers_of_unmigrated_series_have_no_boundary() {
        assert_eq!(
            layered(&[(3, 1), (1, 1), (4, 0), (2, 0)]),
            (vec![(1, 1), (2, 0), (3, 1), (4, 0)], vec![])
        );
        assert_eq!(layered(&[]), (vec![], vec![]));
    }

    /// A run whose kind contradicts its series' plan is refused, not merged.
    #[test]
    fn a_group_holding_two_kinds_is_an_invariant_breach() {
        let catalogs = [
            catalog_of(1, ValueKind::Scalar, ValueKind::Scalar),
            catalog_of(1, ValueKind::Scalar, ValueKind::Histogram),
        ];
        let err = group_by_series_and_kind(&catalogs).expect_err("mixed group");
        assert!(
            matches!(&err, MaintainError::Invariant(m) if m.contains("mixed value kinds")),
            "got {err:?}"
        );
    }

    #[test]
    fn a_plan_leaves_the_late_record_out() {
        let listing = listing_with_one_late_record();
        assert_eq!(listing.planning_commit_keys(), ["c/0/1/a.1.1.cmt"]);
    }

    #[test]
    fn mutant_plan_takes_late_record_plans_the_late_record() {
        let Some(_mutant) = crate::publish::tests::scoped_mutant("catalog/plan-takes-late-record")
        else {
            return;
        };
        let listing = listing_with_one_late_record();
        assert_eq!(
            listing.planning_commit_keys(),
            ["c/0/1/a.1.1.cmt", "c/0/1/b.1.1.cmt"]
        );
    }
}
