//! The rollup builder (ADR-0118 decision (d), decision (f) and the builder
//! correction): [`Catalog::build_rollups`] chooses the settled UTC event days
//! of a metrics tenant that lack a current rollup, builds and stores each, and
//! names them in HEAD with a write of its own.
//!
//! What keeps a named day true to the HEAD that names it is `name_days`:
//! every CAS attempt judges every day, the built and the listed ones, against
//! the entries of the HEAD it read, and reads the erasure requests after it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::RangeInclusive;
use std::sync::Arc;

use bytes::Bytes;
use ravel_commit::keys::{self, BucketEntry};
use ravel_commit::rng::RngSource;
use ravel_memory::{MemoryBudget, Reservation};
use ravel_object_store::{ObjectMeta, PutMode, PutOptions, StoreError, UploadChecksum, Version};
use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotHead, SnapshotPartRef, SnapshotRollupRef};
use ravel_proto::commit::v1::ErasureRequest;
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::{Signal, TenantHash};
use uuid::Uuid;

use super::rollup_carry::{DayDrop, NamedManifest, RollupPut, RollupPutCost, day_drop};
use super::{
    HeadState, MAX_HEAD_CAS_ATTEMPTS, NS_PER_HOUR, RequestCounters, head_object_key,
    lists_a_rewrite_or_compaction, lists_a_tombstone, rollup_manifest_object_key,
};
use crate::catalog::{Catalog, as_fold};
use crate::compat::{RollupGateClosed, rollup_gate};
use crate::error::CatalogError;
use crate::rollup_build::{
    BuiltRollupDay, RollupBuildCost, RollupBuildError, RollupBuildFailure, RollupBuildLimits,
    RollupDayBuild, RollupNotBuilt, build_rollup_day_costed,
};
use crate::snapshot_format::{
    self, ROLLUP_HOURS_PER_DAY, ROLLUP_MAX_DAY, RollupDay, RollupManifest, SnapshotFormatError,
    encode_rollup_manifest,
};
use crate::tenant_config::{TenantConfigError, read_config_values, resolve_retention_window};

const NS_PER_SECOND: i64 = 1_000_000_000;
const NS_PER_DAY: i64 = NS_PER_HOUR * ROLLUP_HOURS_PER_DAY as i64;

/// What one [`Catalog::build_rollups`] call may do.
#[derive(Debug, Clone)]
pub struct RollupPassRequest {
    /// Days handed to the build at most. A day a rule refuses does not count; a
    /// day whose build fails does.
    pub max_days: usize,
    /// The day to begin at, from an earlier report's
    /// [`next_start_day`](RollupPassReport::next_start_day). The pass goes from
    /// there to the newest day and then on from the oldest. `None` begins at
    /// the oldest. A caller that passes `None` every time lets the oldest
    /// `max_days` days, when their builds fail in every pass, keep all others
    /// from being built.
    pub start_day: Option<u32>,
    /// Once the pass has issued this many LIST requests for source buckets it
    /// lists no further bucket, except for the first day it judges, which may
    /// pass the limit. A bucket's last LIST may too: the pages of one walk are
    /// not split.
    pub max_bucket_lists: u64,
    /// The compactor's `min_compaction_inputs`. Pass the compactor's value;
    /// another value costs a rebuild, never an answer: a higher one builds days
    /// that compaction then makes stale, a lower one leaves days raw.
    pub min_compaction_inputs: usize,
    pub limits: RollupBuildLimits,
    /// What the builds charge, see [`crate::build_rollup_day`], "Where to run
    /// it". The snapshot parts are charged to the catalog's own budget.
    pub budget: Arc<MemoryBudget>,
    /// Do not wait for `max_ingest_lag` after the end of a day, only until
    /// every ingest hour that holds a source of it is sealed. For a tenant
    /// whose data is backfilled. No other rule changes.
    pub skip_ingest_lag_wait: bool,
    /// The deployment's retention, as a fold takes it. A tenant's own
    /// `retention_ns` replaces it.
    pub default_retention_ns: Option<i64>,
    /// Days to leave alone: those an earlier report skipped for a reason that
    /// does not pass, such as [`RollupNotBuilt::DeltaSeries`]. Without them
    /// each pass reads such a day's sources again and spends `max_days` on it.
    pub skip_days: BTreeSet<u32>,
}

/// Calls on the store of one kind, and the object bytes they carried. Retries
/// inside the store are not counted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RequestTally {
    pub requests: u64,
    pub bytes: u64,
}

impl RequestTally {
    pub(super) fn add(&mut self, requests: u64, bytes: u64) {
        self.requests += requests;
        self.bytes += bytes;
    }

    fn merge(&mut self, other: RequestTally) {
        self.add(other.requests, other.bytes);
    }
}

/// The requests of one pass by kind. A LIST counts its pages and no bytes. The
/// bytes of a GET are those it returned, of a PUT those it was given.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RollupPassCost {
    pub head_gets: RequestTally,
    pub head_puts: RequestTally,
    pub snapshot_part_gets: RequestTally,
    pub manifest_gets: RequestTally,
    pub manifest_puts: RequestTally,
    /// The `idx/` walk for the stored `.rday` keys: one when the pass starts
    /// from a HEAD whose manifest it can use, and one in each naming attempt.
    pub idx_lists: RequestTally,
    /// The bytes are not known and stay 0.
    pub tenant_config_gets: RequestTally,
    pub erasure_lists: RequestTally,
    pub erasure_gets: RequestTally,
    /// Commit prefixes of the source buckets of the days judged.
    pub bucket_lists: RequestTally,
    pub source_gets: RequestTally,
    pub part_puts: RequestTally,
    /// Reads of a part or manifest found under its key.
    pub verify_gets: RequestTally,
}

/// Why a pass did not build a candidate day, or built it and did not name it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RollupDaySkip {
    #[error("the request leaves the day out")]
    Excluded,
    #[error("ingest hour {needed} is not sealed; the last sealed one is {sealed:?}")]
    NotSealed { needed: u32, sealed: Option<u32> },
    #[error("ingest hour {hour}, inside the range of the day's sources, is retired")]
    RetiredHour { hour: u32 },
    /// The day's first instant is past the retention: a source bucket of the
    /// day can be retired and already gone from HEAD, which does not record it.
    #[error("a source bucket of the day may be past its retention")]
    RetentionPassed,
    #[error("erasure request {request_id} overlaps the day")]
    ErasureListed { request_id: String },
    #[error("the pass reached its day limit")]
    OverLimit,
    /// Not judged, or not to the end.
    #[error("the pass reached its limit of bucket LISTs before it had judged the day")]
    ListLimit,
    #[error("listing a source bucket failed: {error}")]
    BucketListFailed { error: String },
    #[error("the source bucket of shard {shard}, hour {hour}, has a retention tombstone")]
    Tombstoned { shard: u32, hour: u32 },
    /// `inputs` is the count of commit records the compactor would take; 0 when
    /// the bucket lists no commit record at all.
    #[error(
        "the source bucket of shard {shard}, hour {hour}, has no compaction or rewrite record \
         and {inputs} commit records to compact"
    )]
    NotCompacted {
        shard: u32,
        hour: u32,
        inputs: usize,
    },
    #[error(transparent)]
    NotBuilt(#[from] RollupNotBuilt),
    /// `cause` is for the caller to branch on, `error` for a log.
    #[error("the build failed: {error}")]
    BuildFailed {
        cause: RollupBuildFailure,
        error: String,
    },
    #[error("storing part {key:?} failed: {error}")]
    PartPutFailed { key: String, error: String },
    #[error("other bytes are stored under part key {key:?}")]
    PartDamaged { key: String },
    /// The entries of the HEAD the pass would have replaced give the day other
    /// sources than it was built from.
    #[error("the day's sources changed after it was built")]
    SourcesChanged,
    #[error("the store no longer holds part {key:?}")]
    PartMissing { key: String },
    /// No HEAD was written.
    #[error("other bytes are stored under manifest key {key:?}")]
    ManifestDamaged { key: String },
}

/// What one pass did. All days are unix days, ascending.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RollupPassReport {
    /// Why the pass did nothing. It then issued no request.
    pub gate_closed: Option<RollupGateClosed>,
    /// Days with a source in HEAD that the manifest does not list, or lists
    /// with other sources. Each is in `built` or `skipped`.
    pub considered: Vec<u32>,
    /// Days whose parts are all stored. One that is not in `named` is in
    /// `skipped` as well.
    pub built: Vec<u32>,
    /// The days of `built` that HEAD named when the pass last read or wrote it.
    pub named: Vec<u32>,
    /// Listed days the pass's HEAD write left out.
    pub dropped: Vec<u32>,
    pub skipped: BTreeMap<u32, RollupDaySkip>,
    /// The first day a limit kept the pass from judging or building. Pass it as
    /// the next request's [`start_day`](RollupPassRequest::start_day). `None`
    /// when the pass got to every day, or ended before a limit cut one off. It is
    /// set before the naming, so a pass that fails there has it too. A caller
    /// that loses it starts at the oldest day again.
    pub next_start_day: Option<u32>,
    /// HEAD writes the store acknowledged to this pass: 0 or 1. A write whose
    /// response was lost can have taken effect and count 0 here: the store's own
    /// retry reports a conflict, and the next attempt finds the manifest
    /// already named and writes nothing. `named` is right then, and `dropped`
    /// is empty.
    pub head_writes: u64,
    pub cost: RollupPassCost,
}

/// Why a pass ended early.
#[derive(Debug, thiserror::Error)]
pub enum RollupPassFailure {
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    TenantConfig(#[from] TenantConfigError),
    #[error("HEAD does not decode; a fold rebuilds it")]
    HeadUndecodable,
    #[error("HEAD was there when the pass started and is gone")]
    HeadGone,
    #[error("the pass lost {attempts} HEAD CAS attempts")]
    CasRetriesExhausted { attempts: u32 },
    /// The caller's id source broke its contract.
    #[error("writer id {id} was handed out before, or is the one HEAD carries")]
    RepeatedWriterId { id: Uuid },
}

/// A pass that ended early, with what it did until then. HEAD names nothing of
/// it, unless the failure is the store's answer to the HEAD write itself.
#[derive(Debug, thiserror::Error)]
#[error("rollup build pass: {failure}")]
pub struct RollupPassError {
    #[source]
    pub failure: RollupPassFailure,
    pub report: Box<RollupPassReport>,
}

/// One snapshot part, decoded.
struct LoadedPart {
    entries: Vec<SnapshotEntry>,
    _charge: Reservation,
}

/// A HEAD as one read found it, with the entries of every part it names.
struct LoadedHead {
    head: SnapshotHead,
    version: Version,
    /// In the order of `head.parts`.
    parts: Vec<Arc<LoadedPart>>,
}

impl LoadedHead {
    fn parts(&self) -> Vec<(&SnapshotPartRef, &[SnapshotEntry])> {
        let entries = self.parts.iter().map(|part| part.entries.as_slice());
        self.head.parts.iter().zip(entries).collect()
    }
}

/// The source buckets of one day.
#[derive(Default)]
pub(super) struct DayBuckets(pub(super) BTreeSet<(u32, u32)>);

impl DayBuckets {
    /// `None` for a day with no source.
    fn hours(&self) -> Option<RangeInclusive<u32>> {
        let hours = || self.0.iter().map(|(_, hour)| *hour);
        Some(hours().min()?..=hours().max()?)
    }
}

/// What the listing of a source bucket says about settling.
#[derive(Clone, Copy)]
enum BucketState {
    Settled,
    Tombstoned,
    NotCompacted { inputs: usize },
}

impl BucketState {
    fn refusal(self, (shard, hour): (u32, u32)) -> Option<RollupDaySkip> {
        match self {
            BucketState::Settled => None,
            BucketState::Tombstoned => Some(RollupDaySkip::Tombstoned { shard, hour }),
            BucketState::NotCompacted { inputs } => Some(RollupDaySkip::NotCompacted {
                shard,
                hour,
                inputs,
            }),
        }
    }
}

/// Whether `request` can erase a sample of `day`. The request's window holds
/// its start and not its end, and a side at 0 is unset; the day is left-open
/// and right-closed, so the sample at midnight belongs to the day it ends.
pub(super) fn request_overlaps_day(request: &ErasureRequest, day: u32) -> bool {
    let start = i64::from(day) * NS_PER_DAY;
    let (from, to) = (request.window_start_ns, request.window_end_ns);
    (from == 0 || from <= start + NS_PER_DAY) && (to == 0 || to > start + 1)
}

fn overlapping_request(requests: &[ErasureRequest], day: u32) -> Option<RollupDaySkip> {
    let request = requests.iter().find(|r| request_overlaps_day(r, day))?;
    Some(RollupDaySkip::ErasureListed {
        request_id: request.request_id.clone(),
    })
}

/// The unix day of the event at `ts_ns`, and `None` outside `0..=ROLLUP_MAX_DAY`.
fn event_day(ts_ns: i64) -> Option<u32> {
    let day = ts_ns.checked_sub(1)?.div_euclid(NS_PER_DAY);
    u32::try_from(day).ok().filter(|day| *day <= ROLLUP_MAX_DAY)
}

/// The source buckets of every day that has a source, by the rule of
/// [`crate::rollup_day_sources`].
pub(super) fn source_buckets(
    parts: &[(&SnapshotPartRef, &[SnapshotEntry])],
) -> BTreeMap<u32, DayBuckets> {
    let mut days: BTreeMap<u32, DayBuckets> = BTreeMap::new();
    for (part_ref, entries) in parts {
        for entry in *entries {
            let hour = entry.ingest_hour_bucket;
            if entry.min_event_ts_ns > entry.max_event_ts_ns
                || entry.max_event_ts_ns <= 0
                || part_ref.retired_hours.contains(&hour)
            {
                continue;
            }
            let Some(first) = event_day(entry.min_event_ts_ns.max(1)) else {
                continue;
            };
            let last = event_day(entry.max_event_ts_ns).unwrap_or(ROLLUP_MAX_DAY);
            for day in first..=last {
                let buckets = &mut days.entry(day).or_default().0;
                buckets.insert((entry.shard, hour));
            }
        }
    }
    days
}

/// Which days the next manifest lists, given what the current
/// one lists and what was built, and why each other built day is not in it.
/// `parts` and `stored_parts` belong to the HEAD about to be replaced.
///
/// A listed day that is still current wins over a built one, so a second
/// builder of one day changes nothing.
fn days_to_name(
    listed: &[RollupDay],
    built: &BTreeMap<u32, RollupDay>,
    stored_parts: Option<&HashSet<String>>,
    requests: &[ErasureRequest],
    parts: &[(&SnapshotPartRef, &[SnapshotEntry])],
) -> Result<(Vec<RollupDay>, BTreeMap<u32, RollupDaySkip>), SnapshotFormatError> {
    let mut next = BTreeMap::new();
    let mut left_out = BTreeMap::new();
    for day in listed {
        if day_drop(day, stored_parts, parts)?.is_none() {
            next.insert(day.day, day.clone());
        }
    }
    for (&number, day) in built {
        if next.contains_key(&number) {
            continue;
        }
        let reason = match overlapping_request(requests, number) {
            Some(reason) => reason,
            None => match day_drop(day, stored_parts, parts)? {
                None => {
                    next.insert(number, day.clone());
                    continue;
                }
                Some(DayDrop::MissingPart(key)) => RollupDaySkip::PartMissing { key },
                Some(DayDrop::RetiredHour(hour)) => RollupDaySkip::RetiredHour { hour },
                Some(DayDrop::Stale(_)) => RollupDaySkip::SourcesChanged,
            },
        };
        left_out.insert(number, reason);
    }
    Ok((next.into_values().collect(), left_out))
}

impl Catalog {
    /// Builds the rollups of `tenant`'s settled metrics days that lack a
    /// current one and names them in HEAD (ADR-0118 decision (d) and the builder
    /// correction). No server path calls it yet.
    ///
    /// **Gate.** `rollup_gate` decides before any request. Closed, the report
    /// says why.
    ///
    /// **Which days.** A day that has a source in HEAD and no current entry in
    /// the manifest is considered, and built when all of these hold:
    /// - every ingest hour up to the one that holds `end(day) +
    ///   max_ingest_lag`, and every one that holds a source, is at or below
    ///   both HEAD's watermark and the hour the seal margin alone reaches
    ///   ([`RollupPassRequest::skip_ingest_lag_wait`] keeps the second half),
    /// - no ingest hour between the sources' lowest and highest is retired, and
    ///   the day's first instant is not past the retention,
    /// - no listed erasure request overlaps the day; one with a `.done` counts
    ///   until its record is swept,
    /// - every source bucket lists no tombstone, and either a compaction or
    ///   rewrite record or fewer commit records that the compactor would take
    ///   than [`RollupPassRequest::min_compaction_inputs`].
    ///
    /// Only the last rule costs LISTs, one walk for each source bucket, one
    /// after the other, up to the day's first unsettled bucket. The days that
    /// passed the other rules are taken from [`RollupPassRequest::start_day`]
    /// on, until `max_days` or `max_bucket_lists` ends the pass's choice.
    ///
    /// **Failures.** A store error while one day's buckets are listed, or a
    /// failure while it is built or stored, skips that day. A failure on HEAD, a
    /// snapshot part, the manifest, the tenant config or an erasure listing ends
    /// the pass, and so does a bucket listing that returns a key outside the
    /// bucket: the store broke its contract.
    ///
    /// **Naming.** One HEAD write for the whole pass, a copy of the HEAD it
    /// replaces but for field 14, `folder_id` and the version. A day whose
    /// sources changed, whose part is gone, or that a request now overlaps is
    /// left out. Nothing is written when the days would stay the same.
    ///
    /// `ids` gives the `folder_id` of each CAS attempt. It must not repeat one:
    /// equal HEAD bytes have equal versions on a store that derives them from
    /// content, and a version that comes back lets a stale fold win its CAS. A
    /// repeat within the call, or of the id HEAD carries, is
    /// [`RollupPassFailure::RepeatedWriterId`].
    ///
    /// **Memory.** The entries of every snapshot part HEAD names stay charged to
    /// the catalog's budget for the whole pass. When a refold replaces the parts
    /// meanwhile, the naming holds the new set beside the first one, and while
    /// it reads yet another HEAD, the parts that HEAD changed as well.
    ///
    /// **Where to run it.** On a tokio runtime. Each day is built on a
    /// `spawn_blocking` thread, which runs on when this future is dropped.
    pub async fn build_rollups(
        &self,
        tenant: &TenantHash,
        now_ns: i64,
        request: &RollupPassRequest,
        ids: &dyn RngSource,
    ) -> Result<RollupPassReport, RollupPassError> {
        let mut report = RollupPassReport::default();
        if let Err(closed) = rollup_gate(self.compat_policy(), now_ns, None) {
            report.gate_closed = Some(closed);
            return Ok(report);
        }
        match as_fold(self.rollup_pass(tenant, now_ns, request, ids, &mut report)).await {
            Ok(()) => Ok(report),
            Err(failure) => Err(RollupPassError {
                failure,
                report: Box::new(report),
            }),
        }
    }

    async fn rollup_pass(
        &self,
        tenant: &TenantHash,
        now_ns: i64,
        request: &RollupPassRequest,
        ids: &dyn RngSource,
        report: &mut RollupPassReport,
    ) -> Result<(), RollupPassFailure> {
        let Some(loaded) = self
            .load_head(tenant, &mut HashMap::new(), &mut report.cost)
            .await?
        else {
            return Ok(());
        };
        let loaded = Arc::new(loaded);
        let named = self
            .load_named(tenant, &loaded.head, now_ns, &mut report.cost)
            .await?;
        let parts = loaded.parts();
        let mut current = BTreeSet::new();
        let mut any_dropped = false;
        for day in named.iter().flat_map(|named| &named.manifest.days) {
            let stored = named.as_ref().and_then(|n| n.stored_parts.as_ref());
            match day_drop(day, stored, &parts).map_err(CatalogError::from)? {
                None => {
                    current.insert(day.day);
                }
                // Its sources are the ones listed: the drop below unnames it,
                // and a later pass finds it unlisted.
                Some(DayDrop::MissingPart(_)) => {
                    any_dropped = true;
                    current.insert(day.day);
                }
                Some(DayDrop::RetiredHour(_) | DayDrop::Stale(_)) => any_dropped = true,
            }
        }
        let mut candidates = source_buckets(&parts);
        candidates.retain(|day, _| !current.contains(day));
        report.considered = candidates.keys().copied().collect();

        let chosen = self
            .choose_days(tenant, now_ns, request, &loaded, candidates, report)
            .await?;
        let mut order: Vec<(u32, DayBuckets)> = chosen.into_iter().collect();
        let first = request.start_day.unwrap_or(0);
        let before = order.partition_point(|(day, _)| *day < first);
        order.rotate_left(before);
        let mut built = BTreeMap::new();
        let mut bucket_states = HashMap::new();
        let mut attempted = 0;
        let mut limit = None;
        for (at, (day, buckets)) in order.into_iter().enumerate() {
            if limit.is_none() && attempted >= request.max_days {
                limit = Some(RollupDaySkip::OverLimit);
            }
            if limit.is_none() {
                let max_lists = (at > 0).then_some(request.max_bucket_lists);
                let min_inputs = request.min_compaction_inputs;
                let cost = &mut report.cost;
                match self
                    .unsettled_bucket(
                        tenant,
                        &buckets,
                        min_inputs,
                        max_lists,
                        &mut bucket_states,
                        cost,
                    )
                    .await?
                {
                    None => {}
                    Some(RollupDaySkip::ListLimit) => limit = Some(RollupDaySkip::ListLimit),
                    Some(reason) => {
                        report.skipped.insert(day, reason);
                        continue;
                    }
                }
            }
            if let Some(limit) = &limit {
                report.next_start_day.get_or_insert(day);
                report.skipped.insert(day, limit.clone());
                continue;
            }
            attempted += 1;
            match self
                .build_and_store(tenant, day, &loaded, request, &mut report.cost)
                .await
            {
                Ok(rollup) => {
                    report.built.push(day);
                    built.insert(day, rollup);
                }
                Err(reason) => {
                    tracing::warn!(
                        tenant = %tenant.to_hex(),
                        day,
                        %reason,
                        "the rollup of a day was not built"
                    );
                    report.skipped.insert(day, reason);
                }
            }
        }
        if built.is_empty() && !any_dropped {
            return Ok(());
        }
        drop(parts);
        self.name_days(tenant, now_ns, &loaded, &built, ids, report)
            .await
    }

    /// The days of `candidates` that pass every rule HEAD, the tenant config
    /// and the erasure listing decide. The last two are read only when a day
    /// passes the rules before them.
    async fn choose_days(
        &self,
        tenant: &TenantHash,
        now_ns: i64,
        request: &RollupPassRequest,
        loaded: &LoadedHead,
        mut candidates: BTreeMap<u32, DayBuckets>,
        report: &mut RollupPassReport,
    ) -> Result<BTreeMap<u32, DayBuckets>, RollupPassFailure> {
        // A seal by assertion raises the watermark above the margin hour, and
        // the hours between them still take late commits.
        let sealed = self
            .margin_watermark_hour(now_ns)
            .map(|margin| margin.min(loaded.head.watermark_hour));
        let skipped = &mut report.skipped;
        let mut keep =
            |candidates: &mut BTreeMap<u32, DayBuckets>,
             refuse: &dyn Fn(u32, RangeInclusive<u32>) -> Option<RollupDaySkip>| {
                candidates.retain(|&day, buckets| {
                    let reason = buckets.hours().and_then(|hours| refuse(day, hours));
                    let kept = reason.is_none();
                    skipped.extend(reason.map(|reason| (day, reason)));
                    kept
                });
            };
        keep(&mut candidates, &|day, hours| {
            if request.skip_days.contains(&day) {
                return Some(RollupDaySkip::Excluded);
            }
            let mut needed = *hours.end();
            if !request.skip_ingest_lag_wait {
                let end_ns = (i64::from(day) + 1) * NS_PER_DAY;
                let last_ns = end_ns.saturating_add(self.config().max_ingest_lag_ns.max(0));
                let last = u32::try_from(last_ns / NS_PER_HOUR).unwrap_or(u32::MAX);
                needed = needed.max(last);
            }
            if sealed.is_none_or(|sealed| sealed < needed) {
                return Some(RollupDaySkip::NotSealed { needed, sealed });
            }
            let retired = loaded
                .head
                .parts
                .iter()
                .flat_map(|part| &part.retired_hours);
            let hour = retired.filter(|hour| hours.contains(hour)).min()?;
            Some(RollupDaySkip::RetiredHour { hour: *hour })
        });
        if candidates.is_empty() {
            return Ok(candidates);
        }

        report.cost.tenant_config_gets.add(1, 0);
        let config = read_config_values(self.store(), tenant).await?;
        let retention_ns = resolve_retention_window(config.as_ref(), request.default_retention_ns);
        keep(&mut candidates, &|day, _| {
            // Retention retires a bucket once its newest event is past, and a
            // source of the day has one after the day's midnight.
            let first_ns = i64::from(day) * NS_PER_DAY;
            let past = first_ns.saturating_add(retention_ns?) < now_ns;
            past.then_some(RollupDaySkip::RetentionPassed)
        });
        if candidates.is_empty() {
            return Ok(candidates);
        }

        let requests = self.erasure_requests(tenant, &mut report.cost).await?;
        keep(&mut candidates, &|day, _| {
            overlapping_request(&requests, day)
        });
        Ok(candidates)
    }

    /// Why one of `buckets` is not settled, `None` when all are. `states` holds
    /// what the pass has listed so far, and only a bucket that is not in it is
    /// listed. [`RollupDaySkip::ListLimit`] when `max_lists` requests are spent
    /// before that is known.
    async fn unsettled_bucket(
        &self,
        tenant: &TenantHash,
        buckets: &DayBuckets,
        min_inputs: usize,
        max_lists: Option<u64>,
        states: &mut HashMap<(u32, u32), BucketState>,
        cost: &mut RollupPassCost,
    ) -> Result<Option<RollupDaySkip>, RollupPassFailure> {
        let mut known = buckets.0.iter();
        let refused = known.find_map(|bucket| states.get(bucket)?.refusal(*bucket));
        if refused.is_some() {
            return Ok(refused);
        }
        for &(shard, hour) in &buckets.0 {
            if states.contains_key(&(shard, hour)) {
                continue;
            }
            if max_lists.is_some_and(|max| cost.bucket_lists.requests >= max) {
                return Ok(Some(RollupDaySkip::ListLimit));
            }
            let prefix = keys::commit_shard_hour_prefix(tenant, Signal::Metrics, shard, hour)
                .map_err(CatalogError::from)?;
            let accounting = QueryAccounting::new();
            let listing = self.guarded_list_all(tenant, &prefix, &accounting).await;
            let pages = accounting.snapshot().s3_requests(AccountedOp::List);
            cost.bucket_lists.add(pages, 0);
            let state = match listing {
                Ok(listing) => self.bucket_state(hour, &listing, min_inputs),
                Err(CatalogError::Store(err)) => {
                    let error = err.to_string();
                    return Ok(Some(RollupDaySkip::BucketListFailed { error }));
                }
                Err(err) => return Err(err.into()),
            };
            states.insert((shard, hour), state);
            let refused = state.refusal((shard, hour));
            if refused.is_some() {
                return Ok(refused);
            }
        }
        Ok(None)
    }

    /// Whether compaction is done with the sealed bucket of ingest hour `hour`,
    /// by its listing. `min_inputs` is the compactor's minimum, and the count
    /// held against it is the one the compactor plans from with its late-commit
    /// fence on (ADR-4561 R1, R2 and R4): the commit records the store stamped
    /// before the hour's seal, cut to a whole second.
    fn bucket_state(&self, hour: u32, listing: &[ObjectMeta], min_inputs: usize) -> BucketState {
        if lists_a_tombstone(listing) {
            return BucketState::Tombstoned;
        }
        if lists_a_rewrite_or_compaction(listing) {
            return BucketState::Settled;
        }
        let config = self.config();
        let seal_ns = ((i64::from(hour) + 1) * NS_PER_HOUR)
            .saturating_add(config.max_flush_lifetime_ns)
            .saturating_add(config.clock_skew_allowance_ns);
        let cutoff_ns = seal_ns - seal_ns.rem_euclid(NS_PER_SECOND);
        let (mut commits, mut inputs) = (0, 0);
        for meta in listing {
            let entry = keys::partition_bucket_entry(&meta.key);
            if matches!(entry, Ok(BucketEntry::CommitRecord(_))) {
                commits += 1;
                let stamp_ns = meta.last_modified_unix_ms.saturating_mul(1_000_000);
                inputs += usize::from(stamp_ns < cutoff_ns);
            }
        }
        // HEAD names a source in the bucket, so a listing without any record is
        // of a bucket that is gone.
        if commits > 0 && inputs < min_inputs {
            BucketState::Settled
        } else {
            BucketState::NotCompacted { inputs }
        }
    }

    /// Builds `day` on a blocking thread and stores its parts. Returns the
    /// manifest entry once every part is stored.
    async fn build_and_store(
        &self,
        tenant: &TenantHash,
        day: u32,
        loaded: &Arc<LoadedHead>,
        request: &RollupPassRequest,
        cost: &mut RollupPassCost,
    ) -> Result<RollupDay, RollupDaySkip> {
        let built = self.build_day(tenant, day, loaded, request, cost).await?;
        let BuiltRollupDay {
            day: rollup, parts, ..
        } = &*built;
        for part in parts {
            let mut put_cost = RollupPutCost::default();
            let key = &part.part_ref.key;
            let bytes = Bytes::copy_from_slice(&part.bytes);
            let put = self
                .put_rollup_object(key, &part.part_ref.blake3, bytes, &mut put_cost)
                .await;
            cost.part_puts.merge(put_cost.puts);
            cost.verify_gets.merge(put_cost.verify_gets);
            match put {
                Ok(RollupPut::Stored) => {}
                Ok(RollupPut::Damaged) => {
                    return Err(RollupDaySkip::PartDamaged { key: key.clone() });
                }
                Err(err) => {
                    return Err(RollupDaySkip::PartPutFailed {
                        key: key.clone(),
                        error: err.to_string(),
                    });
                }
            }
        }
        Ok(rollup.clone())
    }

    async fn build_day(
        &self,
        tenant: &TenantHash,
        day: u32,
        loaded: &Arc<LoadedHead>,
        request: &RollupPassRequest,
        cost: &mut RollupPassCost,
    ) -> Result<Box<BuiltRollupDay>, RollupDaySkip> {
        let store = self.store_handle();
        let budget = Arc::clone(&request.budget);
        let loaded = Arc::clone(loaded);
        let (tenant, limits) = (*tenant, request.limits);
        let runtime = tokio::runtime::Handle::current();
        let joined = tokio::task::spawn_blocking(move || {
            let mut cost = RollupBuildCost::default();
            let parts = loaded.parts();
            let build = build_rollup_day_costed(
                store.as_ref(),
                &budget,
                &tenant,
                day,
                parts,
                limits,
                &mut cost,
            );
            let outcome = runtime.block_on(build);
            (outcome, cost)
        })
        .await;
        let (outcome, build_cost) = joined.map_err(|err| RollupDaySkip::BuildFailed {
            cause: RollupBuildFailure::Other,
            error: err.to_string(),
        })?;
        cost.source_gets
            .add(build_cost.gets, build_cost.fetched_bytes);
        match outcome {
            Ok(RollupDayBuild::Built(built)) => Ok(built),
            Ok(RollupDayBuild::NotBuilt { reason, .. }) => Err(reason.into()),
            Err(err) => {
                if matches!(err, RollupBuildError::IsolationBreach { .. }) {
                    self.record_isolation_breach();
                }
                Err(RollupDaySkip::BuildFailed {
                    cause: err.failure(),
                    error: err.to_string(),
                })
            }
        }
    }

    /// Names the days of `built`, and unnames every listed day that is no
    /// longer current, in one HEAD CAS. A lost CAS repeats all of it but the
    /// builds.
    ///
    /// The order inside an attempt is what makes it safe: HEAD first, then the
    /// erasure requests, and the CAS on the version of that HEAD. A request
    /// acknowledged after the listing has rewritten nothing this HEAD names, so
    /// a day built from these entries is unnamed by the fold that takes up the
    /// rewrite, and the completion check holds `.done` until then. The exception
    /// is a source bucket that retention tombstones after the pass listed it:
    /// the completion check judges no tombstoned bucket, so `.done` can come
    /// while the day is still named (ADR-0118 decision (e) rule 4, ADR-4747
    /// residual 18).
    async fn name_days(
        &self,
        tenant: &TenantHash,
        now_ns: i64,
        started_from: &LoadedHead,
        built: &BTreeMap<u32, RollupDay>,
        ids: &dyn RngSource,
        report: &mut RollupPassReport,
    ) -> Result<(), RollupPassFailure> {
        // Keyed by the blake3 the reference carries, which the load checked.
        let mut loaded_parts: HashMap<Vec<u8>, Arc<LoadedPart>> = started_from
            .head
            .parts
            .iter()
            .zip(&started_from.parts)
            .map(|(part_ref, part)| (part_ref.blake3.clone(), Arc::clone(part)))
            .collect();
        let mut used_ids = HashSet::new();
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let LoadedHead {
                head,
                version,
                parts,
            } = self
                .load_head(tenant, &mut loaded_parts, &mut report.cost)
                .await?
                .ok_or(RollupPassFailure::HeadGone)?;
            let named = self
                .load_named(tenant, &head, now_ns, &mut report.cost)
                .await?;
            // A built part can be an object the sweep deleted after the pass
            // found it stored, also when no manifest was read.
            let unread;
            let stored_parts = match &named {
                Some(named) => named.stored_parts.as_ref(),
                None => {
                    unread = self.stored_rollup_parts(tenant, &mut report.cost).await?;
                    unread.as_ref()
                }
            };
            let requests = self.erasure_requests(tenant, &mut report.cost).await?;
            let listed = named.as_ref().map_or(&[][..], |n| &n.manifest.days);
            let entries: Vec<(&SnapshotPartRef, &[SnapshotEntry])> = head
                .parts
                .iter()
                .zip(parts.iter().map(|part| part.entries.as_slice()))
                .collect();
            let (days, mut left_out) =
                days_to_name(listed, built, stored_parts, &requests, &entries)
                    .map_err(CatalogError::from)?;

            // An unusable manifest with no day to take its place is left to
            // the fold (decision (d) rule 7).
            if days == listed {
                report.finish_naming(built, &days, left_out);
                return Ok(());
            }
            let dropped: Vec<u32> = listed
                .iter()
                .map(|day| day.day)
                .filter(|day| !days.iter().any(|kept| kept.day == *day))
                .collect();
            let rollups = match self
                .store_manifest(tenant, head.watermark_hour, &days, &mut report.cost)
                .await?
            {
                Ok(rollups) => rollups,
                Err(damaged_key) => {
                    // HEAD keeps the manifest it has.
                    let unchanged: Vec<RollupDay> = days
                        .into_iter()
                        .filter(|day| listed.contains(day))
                        .collect();
                    for &day in built.keys() {
                        if !unchanged.iter().any(|kept| kept.day == day) {
                            let key = damaged_key.clone();
                            left_out
                                .entry(day)
                                .or_insert(RollupDaySkip::ManifestDamaged { key });
                        }
                    }
                    report.finish_naming(built, &unchanged, left_out);
                    return Ok(());
                }
            };
            let id = ids.new_uuid();
            if !used_ids.insert(id) || head.folder_id == id.as_bytes() {
                return Err(RollupPassFailure::RepeatedWriterId { id });
            }
            if self
                .put_named_head(tenant, head, version, rollups, id, &mut report.cost)
                .await?
            {
                tracing::info!(
                    tenant = %tenant.to_hex(),
                    days = days.len(),
                    ?dropped,
                    "a rollup build pass wrote HEAD"
                );
                report.head_writes += 1;
                report.dropped = dropped;
                report.finish_naming(built, &days, left_out);
                return Ok(());
            }
        }
        Err(RollupPassFailure::CasRetriesExhausted {
            attempts: MAX_HEAD_CAS_ATTEMPTS,
        })
    }

    /// PUTs the manifest of `days`: the reference to it, `None` when there is no
    /// day, or the key when other bytes are stored under it.
    async fn store_manifest(
        &self,
        tenant: &TenantHash,
        watermark_hour: u32,
        days: &[RollupDay],
        cost: &mut RollupPassCost,
    ) -> Result<Result<Option<SnapshotRollupRef>, String>, CatalogError> {
        if days.is_empty() {
            return Ok(Ok(None));
        }
        let encoded = encode_rollup_manifest(&RollupManifest {
            tenant_hash: tenant.0,
            days: days.to_vec(),
        })
        .map_err(SnapshotFormatError::from)?;
        let key = rollup_manifest_object_key(tenant, watermark_hour, &encoded.blake3);
        let size = encoded.bytes.len() as u64;
        let mut put_cost = RollupPutCost::default();
        let put = self
            .put_rollup_object(&key, &encoded.blake3, encoded.bytes.into(), &mut put_cost)
            .await;
        cost.manifest_puts.merge(put_cost.puts);
        cost.verify_gets.merge(put_cost.verify_gets);
        Ok(match put? {
            RollupPut::Stored => Ok(Some(SnapshotRollupRef {
                key,
                blake3: encoded.blake3.to_vec(),
                size,
            })),
            RollupPut::Damaged => Err(key),
        })
    }

    /// CASes `head` with field 14 set to `rollups`, `folder_id` to `id` and the
    /// version its content then gives. `created_unix_ns` stays: the server's
    /// fold scheduler reads it as the time of the last fold. `false` is a lost
    /// CAS.
    async fn put_named_head(
        &self,
        tenant: &TenantHash,
        mut head: SnapshotHead,
        version: Version,
        rollups: Option<SnapshotRollupRef>,
        id: Uuid,
        cost: &mut RollupPassCost,
    ) -> Result<bool, CatalogError> {
        head.rollups = rollups;
        head.folder_id = id.as_bytes().to_vec();
        head.format_version = snapshot_format::head_format_version_for(&head);
        let bytes = snapshot_format::encode_head(&head)?;
        let options = PutOptions {
            mode: PutMode::CasVersion(version),
            checksum: Some(UploadChecksum::Crc32c(crc32c::crc32c(&bytes))),
        };
        cost.head_puts.add(1, bytes.len() as u64);
        let key = head_object_key(tenant, Signal::Metrics);
        match self.store().put(&key, bytes.into(), options).await {
            Ok(_) => Ok(true),
            Err(StoreError::PreconditionFailed) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    /// HEAD and every part it names. A part whose blake3 is a key of `known` is
    /// taken from there, and `known` ends up holding this HEAD's parts alone.
    async fn load_head(
        &self,
        tenant: &TenantHash,
        known: &mut HashMap<Vec<u8>, Arc<LoadedPart>>,
        cost: &mut RollupPassCost,
    ) -> Result<Option<LoadedHead>, RollupPassFailure> {
        let mut counters = RequestCounters::default();
        let key = head_object_key(tenant, Signal::Metrics);
        let state = self.get_head(&key, &mut counters).await;
        cost.head_gets.add(1, counters.catalog_get_bytes);
        let (head, version) = match state? {
            HeadState::Absent => return Ok(None),
            HeadState::Corrupt { .. } => return Err(RollupPassFailure::HeadUndecodable),
            HeadState::UnsupportedVersion { format_version } => {
                return Err(CatalogError::UnsupportedHeadVersion { format_version }.into());
            }
            HeadState::Valid { head, version } => (*head, version),
        };
        let mut parts = Vec::with_capacity(head.parts.len());
        for part_ref in &head.parts {
            if let Some(part) = known.get(&part_ref.blake3) {
                parts.push(Arc::clone(part));
                continue;
            }
            let mut counters = RequestCounters::default();
            let part = self
                .load_part_entries(tenant, part_ref, &mut counters)
                .await;
            cost.snapshot_part_gets.add(1, counters.catalog_get_bytes);
            let (entries, charge, _) = part?;
            parts.push(Arc::new(LoadedPart {
                entries,
                _charge: charge,
            }));
        }
        *known = head
            .parts
            .iter()
            .zip(&parts)
            .map(|(part_ref, part)| (part_ref.blake3.clone(), Arc::clone(part)))
            .collect();
        Ok(Some(LoadedHead {
            head,
            version,
            parts,
        }))
    }

    /// The manifest `head` names, read as a fold reads it.
    async fn load_named(
        &self,
        tenant: &TenantHash,
        head: &SnapshotHead,
        now_ns: i64,
        cost: &mut RollupPassCost,
    ) -> Result<Option<NamedManifest>, CatalogError> {
        let Some(reference) = &head.rollups else {
            return Ok(None);
        };
        let mut counters = RequestCounters::default();
        let named = self
            .read_named_manifest(tenant, reference, now_ns, &mut counters)
            .await;
        cost.manifest_gets
            .add(counters.rollup_manifest_gets, counters.catalog_get_bytes);
        cost.idx_lists.add(counters.rollup_list_requests, 0);
        named
    }

    /// The stored `.rday` keys, `None` when the store failed the listing.
    async fn stored_rollup_parts(
        &self,
        tenant: &TenantHash,
        cost: &mut RollupPassCost,
    ) -> Result<Option<HashSet<String>>, CatalogError> {
        let mut counters = RequestCounters::default();
        let stored = self.list_rollup_parts(tenant, &mut counters).await;
        cost.idx_lists.add(counters.rollup_list_requests, 0);
        stored
    }

    /// Every listed erasure request of the tenant's metrics, the ones with a
    /// `.done` included.
    async fn erasure_requests(
        &self,
        tenant: &TenantHash,
        cost: &mut RollupPassCost,
    ) -> Result<Vec<ErasureRequest>, CatalogError> {
        let accounting = QueryAccounting::new();
        let requests = self
            .list_pending_erasure(tenant, Signal::Metrics, &accounting)
            .await;
        let issued = accounting.snapshot();
        cost.erasure_lists
            .add(issued.s3_requests(AccountedOp::List), 0);
        cost.erasure_gets.add(
            issued.s3_requests(AccountedOp::Get),
            issued.s3_bytes(AccountedOp::Get),
        );
        requests
    }
}

impl RollupPassReport {
    /// Records which of the `built` days HEAD lists, `listed` being its days,
    /// and why it lists no others.
    fn finish_naming(
        &mut self,
        built: &BTreeMap<u32, RollupDay>,
        listed: &[RollupDay],
        left_out: BTreeMap<u32, RollupDaySkip>,
    ) {
        self.named = listed
            .iter()
            .map(|day| day.day)
            .filter(|day| built.contains_key(day))
            .collect();
        self.skipped.extend(left_out);
    }
}
