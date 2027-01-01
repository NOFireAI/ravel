//! `maintain migrate --body-paths` (ADR-5699 decision 7): give stored log
//! objects a typed column for each body path their tenant declares.
//!
//! The job reads the tenant's declaration once, walks every logs bucket from
//! the first one, reads the footer of each object the bucket serves, and
//! rewrites a bucket when a served object's BODY_PATHS lacks a declared
//! `(path, type)` pair. It selects by that list and by nothing else: an object
//! at the current version can lack a path, and a path stored under another type
//! is not the declared one.
//!
//! It rewrites through the primitives the version walk uses: raw L0 records
//! through [`migrate_bucket_format`], the parts of a bucket's one compaction
//! record through the force 2 re-encode, with their claims, floor checks and
//! refusals. Both select by version on their own, and go past that check when
//! [`CompactorConfig::body_path_backfill`] is set.
//!
//! The job keeps no cursor and raises no floor. A finished bucket costs its
//! listing, its record reads and its footer reads on every run.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use ravel_catalog::DeclaredColumnType;
use ravel_catalog::compat::FAMILY_RLOG;
use ravel_commit::keys;
use ravel_commit::keys::KeyError;
use ravel_logseg::footer::{BodyPath, VERSION_6};
use ravel_logseg::{BodyPathColumn, BodyPathType, RlogConfig};
use ravel_object_store::ObjectStoreBackend;
use ravel_proto::commit::v1::CompactionRecord;
use ravel_types::{Signal, TenantHash};

use super::{
    MigrateBudget, MigrateHoldReason, MigrationPath, authoritative_compaction_records,
    late_commit_count, list_shard_hours, raw_served_commit_keys, scan_shard_count,
    with_floor_check,
};
use crate::bucket::Bucket;
use crate::catalog_load::load_in_input_order;
use crate::claim_guard::{Checkpoint, ClaimSkipReason};
use crate::clock::Clock;
use crate::compact::CompactionInputSkipReason;
use crate::config::CompactorConfig;
use crate::error::{MaintainError, PartIndexRefusalKind, Result};
use crate::publish::PublishOutcome;
use crate::read::{BucketListing, list_bucket_strict_with_ledger, load_inputs};
use crate::request_ledger::{RequestLedger, RequestPhase};
use crate::rewrite::{
    MigrateOutcome, ReencodeOutcome, migrate_bucket_format, reencode_compaction_parts_toward,
};

/// The RLOG version whose objects hold body paths, and the one the job writes.
pub const BODY_PATHS_RLOG_VERSION: u32 = VERSION_6 as u32;

/// The suffix of an object the job asks for first. A footer that does not fit
/// costs a second ranged GET.
const FOOTER_PROBE_BYTES: u64 = 16 * 1024;

/// The declared body paths one bucket rewrite adds to its output. The default
/// adds none. Only this module builds another one, so no other rewrite can be
/// given a declaration: a compaction's output is a function of its inputs.
#[derive(Debug, Clone, Default)]
pub struct BodyPathBackfill {
    /// Empty when no backfill is in flight.
    declared: Arc<[BodyPathColumn]>,
    /// The compaction record whose parts the job read, for a re-encode.
    record_key: Option<String>,
}

impl BodyPathBackfill {
    /// Whether the rewrite in flight is the job's.
    pub(crate) fn is_active(&self) -> bool {
        !self.declared.is_empty()
    }

    /// The declared paths in declaration order, none indexed.
    pub(crate) fn declared(&self) -> &[BodyPathColumn] {
        &self.declared
    }

    pub(crate) fn record_key(&self) -> Option<&str> {
        self.record_key.as_deref()
    }
}

/// What one [`backfill_body_paths`] run did, or with `dry_run` would do.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BodyPathsReport {
    /// The run wrote nothing and took no claim: [`Self::rewrites`] is what the
    /// same run without it would have started.
    pub dry_run: bool,
    /// The declared `(path, type)` pairs, in declaration order. Empty when the
    /// tenant declares none, and then the run listed nothing.
    pub declared: Vec<BodyPath>,
    pub buckets_examined: u64,
    /// Buckets whose every served object lists every declared pair.
    pub buckets_up_to_date: u64,
    pub rewrites: Vec<BodyPathsRewrite>,
    pub at_column_cap: Vec<BodyPathsAtCap>,
    pub skipped: Vec<BodyPathsSkip>,
    /// The requests of the job's own reads. A rewrite's requests are not in it.
    pub requests: BodyPathsRequests,
    /// The run stopped because its budget was spent. The next run starts from
    /// the first bucket.
    pub budget_exhausted: bool,
}

impl BodyPathsReport {
    /// Whether a bucket was left for an object this build cannot read or
    /// cannot rewrite.
    pub fn has_held_buckets(&self) -> bool {
        self.skipped.iter().any(|skip| {
            matches!(
                skip.reason,
                BodyPathsSkipReason::Held(_) | BodyPathsSkipReason::UnwritableInput { .. }
            )
        })
    }
}

/// One bucket the run rewrote, or with `dry_run` would have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyPathsRewrite {
    pub shard: u32,
    pub ingest_hour: u32,
    pub path: MigrationPath,
    /// The objects rewritten.
    pub objects: u64,
    /// Those of `objects` that lacked a declared path.
    pub lacking: u64,
    /// The L0 records the rewrite covers, which is what the budget counts.
    pub records: u64,
    /// The parts published; `None` in a dry run.
    pub parts: Option<usize>,
}

/// One bucket with objects that lack only paths a rewrite would leave without a
/// column again: the declaration is longer than the columns an object has.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyPathsAtCap {
    pub shard: u32,
    pub ingest_hour: u32,
    pub objects: u64,
}

/// One bucket the run left, or left in part, without a declared path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BodyPathsSkip {
    pub shard: u32,
    pub ingest_hour: u32,
    /// The objects left lacking a declared path; `None` when the run did not
    /// get to read every footer.
    pub lacking: Option<u64>,
    pub reason: BodyPathsSkipReason,
}

/// Why a [`BodyPathsSkip`] was left.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BodyPathsSkipReason {
    /// The bucket holds a retention tombstone.
    Tombstone,
    /// The bucket holds an erasure rewrite record, which nothing rewrites
    /// (ADR-1331).
    RewriteRecord,
    /// Compaction records of the bucket overlap, `largest_component` of them
    /// over the same inputs.
    ContestedOverlap { largest_component: usize },
    /// More than one compaction record is live, and a re-encode takes one.
    MultipleRecords { records: usize },
    /// The parts of the bucket's compaction record lack a path, and
    /// [`CompactorConfig::reencode_writer_enabled`] is off.
    ReencodeOff,
    /// L0 records served raw in a bucket that holds a compaction record: no
    /// primitive rewrites them.
    RawBesideCompaction,
    /// L0 records stored after the bucket's cutoff (ADR-4561 R4): no rewrite
    /// takes them as inputs.
    LateCommitRecords,
    /// The bucket is not sealed yet.
    NotSealed,
    /// The bucket's claim was not available.
    Claim { reason: ClaimSkipReason },
    /// The rewrite lost the bucket's claim at `at` and published nothing.
    Cancelled { at: Checkpoint },
    /// The bucket's records changed while the run was on it.
    RecordSetChanged,
    /// Another process published the record this rewrite was about to. Whether
    /// its parts hold the path is not known: the next run reads them.
    ConvergedOnAnotherRecord,
    /// The rewrite passed its deadline before its record PUT.
    PublishAbandoned,
    /// An input the writer refuses to rewrite.
    UnwritableInput {
        object_key: String,
        reason: CompactionInputSkipReason,
    },
    /// The merge refused the bucket for its part indexes.
    PartIndexRefusal { refusal: PartIndexRefusalKind },
    /// An object this build cannot read or carry forward.
    Held(MigrateHoldReason),
}

impl BodyPathsSkipReason {
    /// The reason's stable name in the command's output.
    pub fn name(&self) -> &'static str {
        match self {
            BodyPathsSkipReason::Tombstone => "tombstone",
            BodyPathsSkipReason::RewriteRecord => "rewrite_record",
            BodyPathsSkipReason::ContestedOverlap { .. } => "contested_overlap",
            BodyPathsSkipReason::MultipleRecords { .. } => "multiple_records",
            BodyPathsSkipReason::ReencodeOff => "reencode_off",
            BodyPathsSkipReason::RawBesideCompaction => "raw_beside_compaction",
            BodyPathsSkipReason::LateCommitRecords => "late_commit_records",
            BodyPathsSkipReason::NotSealed => "not_sealed",
            BodyPathsSkipReason::Claim { .. } => "claim",
            BodyPathsSkipReason::Cancelled { .. } => "cancelled",
            BodyPathsSkipReason::RecordSetChanged => "record_set_changed",
            BodyPathsSkipReason::ConvergedOnAnotherRecord => "converged_on_another_record",
            BodyPathsSkipReason::PublishAbandoned => "publish_abandoned",
            BodyPathsSkipReason::UnwritableInput { .. } => "unwritable_input",
            BodyPathsSkipReason::PartIndexRefusal { .. } => "part_index_refusal",
            BodyPathsSkipReason::Held(_) => "held",
        }
    }
}

/// The store requests of the job's own reads, by what they read. The three
/// reads before the walk (`sys/compat`, the tenant's config and its shard
/// history) are one GET each and are not counted here.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BodyPathsRequests {
    /// One delimited listing per shard.
    pub shard_lists: u64,
    /// Listing pages of the buckets.
    pub bucket_lists: u64,
    /// Commit, compaction and rewrite records read. A run that one of these
    /// reads ended counts every record it was about to read with that one.
    pub record_reads: u64,
    /// Ranged GETs of object footers.
    pub footer_reads: u64,
    /// The bytes those GETs returned.
    pub footer_bytes: u64,
}

/// A [`backfill_body_paths`] run that did not finish, with what it had done.
/// What `report` lists as rewritten is published.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct BodyPathsFailure {
    pub error: Box<MaintainError>,
    /// The `(shard, ingest hour)` whose examination or rewrite failed; `None`
    /// for a failure outside any bucket.
    pub stopped_at: Option<(u32, u32)>,
    pub report: Box<BodyPathsReport>,
}

impl From<MaintainError> for BodyPathsFailure {
    fn from(error: MaintainError) -> Self {
        BodyPathsFailure {
            error: Box::new(error),
            stopped_at: None,
            report: Box::default(),
        }
    }
}

/// Rewrite every logs bucket of `tenant_hash` that serves an object without a
/// body path the tenant declares.
///
/// The run is refused before its first request unless `config` carries a compat
/// policy under which `rlog` is active at [`BODY_PATHS_RLOG_VERSION`]. A
/// declaration that cannot be read is an error, and a tenant that declares no
/// path gets a report with an empty `declared`, before anything is listed.
///
/// `budget` counts the L0 records of the buckets a rewrite landed in. A bucket
/// that was skipped spends none, so one that can never be rewritten does not
/// stop each run at the same place.
///
/// A compat refusal of one bucket's rewrite ends the run there, as it does the
/// version walk; so does a store error, and so does a commit, compaction or
/// rewrite record that does not decode. A data object this build cannot read or
/// rewrite is a skip, and the run goes on.
pub async fn backfill_body_paths(
    store: &dyn ObjectStoreBackend,
    clock: &dyn Clock,
    config: &CompactorConfig,
    tenant_hash: TenantHash,
    configured_shards: u32,
    budget: MigrateBudget,
    dry_run: bool,
) -> std::result::Result<BodyPathsReport, BodyPathsFailure> {
    if config.compat_policy.is_none() {
        return Err(MaintainError::BodyPathsWithoutCompatPolicy.into());
    }
    crate::compat_policy::require_active_target(config, FAMILY_RLOG, BODY_PATHS_RLOG_VERSION)?;

    let declared = read_declaration(store, &tenant_hash).await?;
    let report = BodyPathsReport {
        dry_run,
        declared: declared
            .iter()
            .map(|d| BodyPath {
                path: d.path.clone(),
                ty: d.ty,
            })
            .collect(),
        ..BodyPathsReport::default()
    };
    if declared.is_empty() {
        return Ok(report);
    }

    let mut job = Job {
        store,
        clock,
        config: &with_floor_check(config),
        declared: declared.into(),
        ledger: RequestLedger::new(),
        report,
        spent: 0,
    };
    let mut at = None;
    match job
        .walk(tenant_hash, configured_shards, budget, &mut at)
        .await
    {
        Ok(()) => Ok(job.into_report()),
        Err(error) => Err(BodyPathsFailure {
            error: Box::new(error),
            stopped_at: at,
            report: Box::new(job.into_report()),
        }),
    }
}

/// The tenant's declared paths in declaration order, the whole stored list. A
/// tenant without a config record declares none.
async fn read_declaration(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
) -> Result<Vec<BodyPathColumn>> {
    let config = ravel_catalog::read_config(store, tenant_hash)
        .await
        .map_err(|source| MaintainError::TenantConfigRead {
            tenant_hash: tenant_hash.to_hex(),
            source: Box::new(source),
        })?;
    let Some((config, _)) = config else {
        return Ok(Vec::new());
    };
    let unusable = |source| MaintainError::BodyPathDeclaration {
        tenant_hash: tenant_hash.to_hex(),
        source,
    };
    config
        .body_paths()
        .map_err(unusable)?
        .into_iter()
        .map(|d| {
            let ty = match d.ty {
                DeclaredColumnType::Str => BodyPathType::Str,
                DeclaredColumnType::I64 => BodyPathType::I64,
                DeclaredColumnType::Bool => BodyPathType::Bool,
                DeclaredColumnType::Bytes => {
                    return Err(unusable(ravel_catalog::BodyPathError::UnsupportedType {
                        path: d.path,
                        ty: d.ty,
                    }));
                }
            };
            Ok(BodyPathColumn {
                path: d.path,
                ty,
                postings: false,
                key_index: false,
            })
        })
        .collect()
}

/// An object a bucket serves.
struct LiveObject {
    key: String,
    content_hash: Vec<u8>,
    origin: Origin,
}

/// The record that serves a [`LiveObject`].
#[derive(Clone, PartialEq, Eq)]
enum Origin {
    /// The L0 commit record at this key.
    Raw(String),
    /// A compaction record's part.
    CompactionPart,
    /// A rewrite record's part.
    RewritePart,
}

/// What an object's BODY_PATHS says against the declaration.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Listed {
    All,
    /// It lacks a path a rewrite would give a column.
    Lacks,
    /// It lacks only paths past the column cap.
    AtCap,
}

struct Job<'a> {
    store: &'a dyn ObjectStoreBackend,
    clock: &'a dyn Clock,
    config: &'a CompactorConfig,
    declared: Arc<[BodyPathColumn]>,
    /// Counts the job's listing pages and footer GETs; never installed on a
    /// rewrite's config.
    ledger: RequestLedger,
    report: BodyPathsReport,
    /// L0 records spent against the budget.
    spent: u64,
}

impl Job<'_> {
    fn into_report(mut self) -> BodyPathsReport {
        let own = self.ledger.report();
        self.report.requests.bucket_lists = own.phase(RequestPhase::List).requests;
        let footers = own.phase(RequestPhase::CatalogRead);
        self.report.requests.footer_reads = footers.requests;
        self.report.requests.footer_bytes = footers.wire_bytes_received;
        self.report
    }

    /// Every bucket of every shard, in order. `at` is the bucket in hand.
    async fn walk(
        &mut self,
        tenant_hash: TenantHash,
        configured_shards: u32,
        budget: MigrateBudget,
        at: &mut Option<(u32, u32)>,
    ) -> Result<()> {
        let shards =
            scan_shard_count(self.store, &tenant_hash, Signal::Logs, configured_shards).await?;
        for shard in 0..shards {
            *at = None;
            self.report.requests.shard_lists += 1;
            let hours = list_shard_hours(self.store, &tenant_hash, Signal::Logs, shard).await?;
            for hour in hours {
                *at = Some((shard, hour));
                let bucket = Bucket::new(tenant_hash, Signal::Logs, shard, hour);
                self.report.buckets_examined += 1;
                self.bucket(&bucket).await?;
                if budget.is_exhausted(self.spent) {
                    self.report.budget_exhausted = true;
                    return Ok(());
                }
            }
        }
        *at = None;
        Ok(())
    }

    fn skip(&mut self, bucket: &Bucket, lacking: Option<u64>, reason: BodyPathsSkipReason) {
        tracing::info!(
            shard = bucket.shard,
            ingest_hour = bucket.ingest_hour_bucket,
            reason = reason.name(),
            lacking,
            "the body path job left a bucket without a declared path"
        );
        self.report.skipped.push(BodyPathsSkip {
            shard: bucket.shard,
            ingest_hour: bucket.ingest_hour_bucket,
            lacking,
            reason,
        });
    }

    async fn bucket(&mut self, bucket: &Bucket) -> Result<()> {
        let listing =
            list_bucket_strict_with_ledger(self.store, bucket, Some(&self.ledger)).await?;
        if listing.tombstone_key.is_some() {
            self.skip(bucket, None, BodyPathsSkipReason::Tombstone);
            return Ok(());
        }
        let live = self.live_objects(bucket, &listing).await?;
        let listed = match self.read_footers(&live.objects).await? {
            Ok(listed) => listed,
            Err(reason) => {
                self.skip(bucket, None, BodyPathsSkipReason::Held(reason));
                return Ok(());
            }
        };

        let at_cap = count(&listed, |l| *l == Listed::AtCap);
        if at_cap > 0 {
            self.report.at_column_cap.push(BodyPathsAtCap {
                shard: bucket.shard,
                ingest_hour: bucket.ingest_hour_bucket,
                objects: at_cap,
            });
        }
        let lacking: Vec<&LiveObject> = live
            .objects
            .iter()
            .zip(&listed)
            .filter(|(_, l)| **l == Listed::Lacks)
            .map(|(o, _)| o)
            .collect();
        if lacking.is_empty() {
            if at_cap == 0 {
                self.report.buckets_up_to_date += 1;
            }
            return Ok(());
        }
        let total = lacking.len() as u64;

        // Nothing rewrites a bucket that holds a rewrite record, raw records
        // included.
        if live.has_rewrite_record {
            self.skip(bucket, Some(total), BodyPathsSkipReason::RewriteRecord);
            return Ok(());
        }
        if live.largest_component > 1 {
            let largest_component = live.largest_component;
            self.skip(
                bucket,
                Some(total),
                BodyPathsSkipReason::ContestedOverlap { largest_component },
            );
            return Ok(());
        }
        let now = self.clock.now_ns();
        if !bucket.is_sealed(now, self.config) {
            self.skip(bucket, Some(total), BodyPathsSkipReason::NotSealed);
            return Ok(());
        }

        let raw_lacking: Vec<String> = lacking
            .iter()
            .filter_map(|o| match &o.origin {
                Origin::Raw(commit_key) => Some(commit_key.clone()),
                _ => None,
            })
            .collect();
        let late = late_commit_count(bucket, &listing, &raw_lacking, self.config);
        let on_time = raw_lacking.len() as u64 - late;
        let parts_lacking = total - raw_lacking.len() as u64;
        if late > 0 {
            self.skip(bucket, Some(late), BodyPathsSkipReason::LateCommitRecords);
        }

        if live.records.is_empty() {
            if on_time > 0 {
                self.migrate_raw(bucket, &listing, now, on_time).await?;
            }
            return Ok(());
        }
        if on_time > 0 {
            self.skip(
                bucket,
                Some(on_time),
                BodyPathsSkipReason::RawBesideCompaction,
            );
        }
        if parts_lacking == 0 {
            return Ok(());
        }
        match live.records.as_slice() {
            [(key, record)] => self.reencode(bucket, key, record, parts_lacking).await,
            more => {
                let records = more.len();
                self.skip(
                    bucket,
                    Some(parts_lacking),
                    BodyPathsSkipReason::MultipleRecords { records },
                );
                Ok(())
            }
        }
    }

    /// The objects `bucket` serves, as `Catalog::resolve` picks them: the L0
    /// objects no authoritative record covers, and the parts of the live
    /// compaction and rewrite records.
    async fn live_objects(&mut self, bucket: &Bucket, listing: &BucketListing) -> Result<Live> {
        // Counted before the reads, so a run that one of them ends reports them.
        self.report.requests.record_reads +=
            (listing.compaction_record_keys.len() + listing.rewrite_record_keys.len()) as u64;
        let mut served = raw_served_commit_keys(self.store, bucket, listing).await?;
        self.report.requests.record_reads += served.keys.len() as u64;
        let inputs = load_inputs(
            self.store,
            bucket,
            &served.keys,
            self.config.resolved_metadata_read_concurrency(),
        )
        .await?;

        let mut objects = Vec::new();
        for input in inputs {
            objects.push(LiveObject {
                key: keys::reconstruct_data_key(&input.record)?,
                content_hash: input.record.content_hash,
                origin: Origin::Raw(input.commit_key),
            });
        }

        let authority = authoritative_compaction_records(
            bucket,
            &served.compaction_records,
            &served.rewrite_records,
        )?;
        let largest_component = super::largest_overlap_component(&served.compaction_records)?;
        let live_keys: HashSet<String> = authority
            .authoritative
            .iter()
            .map(|(key, _)| key.as_str())
            .filter(|key| !authority.rewrite_superseded.contains(key))
            .map(str::to_string)
            .collect();
        drop(authority);
        let records: Vec<(String, CompactionRecord)> =
            std::mem::take(&mut served.compaction_records)
                .into_iter()
                .filter(|(key, _)| live_keys.contains(key))
                .collect();
        for (_, record) in &records {
            for part in &record.parts {
                objects.push(LiveObject {
                    key: keys::reconstruct_l1_part_key(record, part)?,
                    content_hash: part.content_hash.clone(),
                    origin: Origin::CompactionPart,
                });
            }
        }

        let superseded: HashSet<&str> = served
            .rewrite_records
            .iter()
            .map(|(_, r)| r.superseded_record_key.as_str())
            .collect();
        for (key, record) in &served.rewrite_records {
            if superseded.contains(key.as_str()) {
                continue;
            }
            for part in &record.parts {
                objects.push(LiveObject {
                    key: keys::reconstruct_rewrite_part_key(record, part)?,
                    content_hash: part.content_hash.clone(),
                    origin: Origin::RewritePart,
                });
            }
        }
        Ok(Live {
            objects,
            records,
            largest_component,
            has_rewrite_record: !served.rewrite_records.is_empty(),
        })
    }

    /// What each object lists, in `objects` order, or the hold of the first one
    /// this build cannot read. A store error fails the run: an object that was
    /// not read is not one that lists every path.
    async fn read_footers(
        &self,
        objects: &[LiveObject],
    ) -> Result<std::result::Result<Vec<Listed>, MigrateHoldReason>> {
        type Load<'f> = Pin<
            Box<
                dyn Future<Output = Result<std::result::Result<Listed, MigrateHoldReason>>>
                    + Send
                    + 'f,
            >,
        >;
        let probe = FOOTER_PROBE_BYTES.min(self.config.rlog_footer_probe_bytes);
        let mut loads: Vec<Load<'_>> = Vec::with_capacity(objects.len());
        for object in objects {
            loads.push(Box::pin(async move {
                match crate::rlog::read_listed_body_paths(
                    self.store,
                    &object.key,
                    probe,
                    &self.ledger,
                )
                .await
                {
                    Ok(listed) => Ok(Ok(self.compare(&listed))),
                    Err(err) => {
                        let err = err.noting_version(&object.key, &object.content_hash);
                        match MigrateHoldReason::from_refusal(&err) {
                            Some(reason) => Ok(Err(reason)),
                            None => Err(err),
                        }
                    }
                }
            }));
        }
        let concurrency = self.config.resolved_metadata_read_concurrency();
        let read = load_in_input_order(loads, concurrency, None, |_| {}).await?;
        Ok(read.into_iter().collect())
    }

    /// The writer gives its columns to the declared paths first, in
    /// declaration order, so the ones a rewrite leaves out are those past the
    /// cap.
    fn compare(&self, listed: &[BodyPath]) -> Listed {
        let listed: HashSet<(&[String], BodyPathType)> =
            listed.iter().map(|p| (p.path.as_slice(), p.ty)).collect();
        let cap = RlogConfig::default().max_dynamic_columns;
        let missing = self
            .declared
            .iter()
            .position(|d| !listed.contains(&(d.path.as_slice(), d.ty)));
        match missing {
            None => Listed::All,
            Some(first) if first < cap => Listed::Lacks,
            Some(_) => Listed::AtCap,
        }
    }

    fn rewrite_config(&self, record_key: Option<String>) -> CompactorConfig {
        CompactorConfig {
            body_path_backfill: BodyPathBackfill {
                declared: self.declared.clone(),
                record_key,
            },
            ..self.config.clone()
        }
    }

    /// Rewrite the bucket's on-time L0 records, `lacking` of which lack a path.
    async fn migrate_raw(
        &mut self,
        bucket: &Bucket,
        listing: &BucketListing,
        now_ns: i64,
        lacking: u64,
    ) -> Result<()> {
        let all = listing.commit_keys.len() as u64;
        let objects = all - late_commit_count(bucket, listing, &listing.commit_keys, self.config);
        let mut done = BodyPathsRewrite {
            shard: bucket.shard,
            ingest_hour: bucket.ingest_hour_bucket,
            path: MigrationPath::L0Migration,
            objects,
            lacking,
            records: objects,
            parts: None,
        };
        if self.report.dry_run {
            if crate::late_commit::may_list_to_plan(bucket, now_ns, self.config) {
                self.landed(done);
            } else {
                self.skip(bucket, Some(lacking), BodyPathsSkipReason::NotSealed);
            }
            return Ok(());
        }
        let config = self.rewrite_config(None);
        let outcome = migrate_bucket_format(
            self.store,
            self.clock,
            &config,
            bucket,
            BODY_PATHS_RLOG_VERSION,
        )
        .await;
        let reason = match outcome {
            Ok(MigrateOutcome::Rewritten { parts, publish }) => match publish {
                PublishOutcome::Published => {
                    done.parts = Some(parts);
                    self.landed(done);
                    return Ok(());
                }
                PublishOutcome::Converged { .. } => BodyPathsSkipReason::ConvergedOnAnotherRecord,
                PublishOutcome::Abandoned => BodyPathsSkipReason::PublishAbandoned,
            },
            Ok(MigrateOutcome::NotSealed) => BodyPathsSkipReason::NotSealed,
            Ok(MigrateOutcome::Tombstoned) => BodyPathsSkipReason::Tombstone,
            Ok(MigrateOutcome::RewritePresent) => BodyPathsSkipReason::RewriteRecord,
            // With a backfill active, `UpToDate` is a bucket whose on-time
            // records are gone.
            Ok(
                MigrateOutcome::AlreadyCompacted
                | MigrateOutcome::RecordSetChanged
                | MigrateOutcome::UpToDate,
            ) => BodyPathsSkipReason::RecordSetChanged,
            Ok(MigrateOutcome::SkippedClaimed { reason }) => BodyPathsSkipReason::Claim { reason },
            Ok(MigrateOutcome::Cancelled { at }) => BodyPathsSkipReason::Cancelled { at },
            Err(err) => skip_for(err)?,
        };
        self.skip(bucket, Some(lacking), reason);
        Ok(())
    }

    /// Re-encode the parts of the bucket's one live record, `lacking` of which
    /// lack a path.
    async fn reencode(
        &mut self,
        bucket: &Bucket,
        record_key: &str,
        record: &CompactionRecord,
        lacking: u64,
    ) -> Result<()> {
        if !self.config.reencode_writer_enabled {
            self.skip(bucket, Some(lacking), BodyPathsSkipReason::ReencodeOff);
            return Ok(());
        }
        let mut done = BodyPathsRewrite {
            shard: bucket.shard,
            ingest_hour: bucket.ingest_hour_bucket,
            path: MigrationPath::Reencode,
            objects: record.parts.len() as u64,
            lacking,
            records: record.inputs.len() as u64,
            parts: None,
        };
        if self.report.dry_run {
            self.landed(done);
            return Ok(());
        }
        let config = self.rewrite_config(Some(record_key.to_string()));
        let outcome = reencode_compaction_parts_toward(
            self.store,
            self.clock,
            &config,
            bucket,
            Some(BODY_PATHS_RLOG_VERSION),
        )
        .await;
        let reason = match outcome {
            Ok(ReencodeOutcome::Reencoded { parts, publish, .. }) => match publish {
                PublishOutcome::Published => {
                    done.parts = Some(parts);
                    self.landed(done);
                    return Ok(());
                }
                PublishOutcome::Converged { .. } => BodyPathsSkipReason::ConvergedOnAnotherRecord,
                PublishOutcome::Abandoned => BodyPathsSkipReason::PublishAbandoned,
            },
            Ok(ReencodeOutcome::WriterDisabled) => BodyPathsSkipReason::ReencodeOff,
            Ok(ReencodeOutcome::Tombstoned) => BodyPathsSkipReason::Tombstone,
            Ok(ReencodeOutcome::RewritePresent) => BodyPathsSkipReason::RewriteRecord,
            Ok(ReencodeOutcome::ContestedOverlap { largest_component }) => {
                BodyPathsSkipReason::ContestedOverlap { largest_component }
            }
            Ok(ReencodeOutcome::MultipleRecords { records }) => {
                BodyPathsSkipReason::MultipleRecords { records }
            }
            Ok(
                ReencodeOutcome::NoCompactionRecord
                | ReencodeOutcome::RecordSetChanged
                | ReencodeOutcome::UpToDate,
            ) => BodyPathsSkipReason::RecordSetChanged,
            Ok(ReencodeOutcome::SkippedClaimed { reason }) => BodyPathsSkipReason::Claim { reason },
            Ok(ReencodeOutcome::Cancelled { at }) => BodyPathsSkipReason::Cancelled { at },
            Err(err) => skip_for(err)?,
        };
        self.skip(bucket, Some(lacking), reason);
        Ok(())
    }

    fn landed(&mut self, rewrite: BodyPathsRewrite) {
        self.spent += rewrite.records;
        self.report.rewrites.push(rewrite);
    }
}

/// What [`Job::live_objects`] found.
struct Live {
    objects: Vec<LiveObject>,
    /// The compaction records whose parts are served.
    records: Vec<(String, CompactionRecord)>,
    /// See [`super::largest_overlap_component`].
    largest_component: usize,
    has_rewrite_record: bool,
}

fn count<T>(items: &[T], keep: impl Fn(&T) -> bool) -> u64 {
    items.iter().filter(|i| keep(i)).count() as u64
}

/// The skip a rewrite's error is, or the error when it ends the run: a compat
/// refusal and a store failure do.
fn skip_for(err: MaintainError) -> Result<BodyPathsSkipReason> {
    if err.is_compat_refusal() {
        return Err(err);
    }
    if let Some(refusal) = err.part_index_refusal_kind() {
        return Ok(BodyPathsSkipReason::PartIndexRefusal { refusal });
    }
    match err {
        MaintainError::UnwritableInput {
            object_key, reason, ..
        } => Ok(BodyPathsSkipReason::UnwritableInput { object_key, reason }),
        // A re-encode numbers its parts without a record range, so a record
        // with too many of them runs past the part key's index instead.
        MaintainError::Key(KeyError::PartIndexOutOfRange(_)) => {
            Ok(BodyPathsSkipReason::PartIndexRefusal {
                refusal: PartIndexRefusalKind::KeySpace,
            })
        }
        err => match MigrateHoldReason::from_refusal(&err) {
            Some(reason) => Ok(BodyPathsSkipReason::Held(reason)),
            None => Err(err),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The refusals the same inputs meet on every run are skips, and a store
    /// error is not.
    #[test]
    fn a_part_index_refusal_is_a_skip_and_a_store_error_ends_the_run() {
        let refusals = [
            (
                MaintainError::PartRangeWindow {
                    range: 0,
                    first: 0,
                    limit: 1,
                    part_index: 1,
                },
                PartIndexRefusalKind::RangeWindow,
            ),
            (
                MaintainError::PartKeySpace {
                    records: 2,
                    quantum: 1,
                    keys: 1,
                },
                PartIndexRefusalKind::KeySpace,
            ),
            (
                MaintainError::Key(KeyError::PartIndexOutOfRange(10_000)),
                PartIndexRefusalKind::KeySpace,
            ),
        ];
        for (err, refusal) in refusals {
            let skipped = skip_for(err).ok();
            assert_eq!(
                skipped,
                Some(BodyPathsSkipReason::PartIndexRefusal { refusal })
            );
        }
        let store = MaintainError::Store(ravel_object_store::StoreError::Timeout);
        assert!(matches!(skip_for(store), Err(MaintainError::Store(_))));
    }
}
