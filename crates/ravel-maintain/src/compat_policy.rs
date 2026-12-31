//! The `sys/compat` write policy maintenance writers obey (ADR-4233
//! decisions 3, 4 and 7).
//!
//! A [`MaintainCompatPolicy`] holds the process's [`CompatView`] and, per
//! format family, the versions this build writes and the family's baseline,
//! all read from the format crates. Installed in
//! [`CompactorConfig::compat_policy`], it makes every maintenance writer:
//!
//! - fix the version it writes for each family it touches once, at the run
//!   start, before any claim, build or PUT ([`CompatRun`]); a view older than
//!   [`ravel_catalog::compat::COMPAT_VIEW_HORIZON_NS`], an active version this build cannot write, or
//!   an absent `sys/compat` with an activation on record refuses the run;
//! - re-check the view's age before every PUT attempt of a data object or a
//!   record, retries included ([`CompatRun::before_put`]);
//! - raise the bucket's provisioning-record fence to the family's
//!   `activated_epoch` before its first PUT above the family baseline into a
//!   bucket that has a provisioning record (decision 4);
//! - refuse when its own publish lifetime exceeds the recorded `P`
//!   (`PublishLifetimeAboveCompat`, decision 7).
//!
//! Every refusal is counted under
//! `ravel_compat_publish_refused_total{family,reason}`
//! ([`compat_publish_refused_total`]). With no policy installed nothing here
//! runs and every writer emits its build's current version, as before.

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use futures::lock::Mutex as AsyncMutex;
use prost::Message;
use ravel_catalog::compat::{
    CompatClock, CompatRefusal, CompatView, FAMILY_COMMIT_RECORD, FAMILY_COMPACTION_RECORD,
    FAMILY_DIDX, FAMILY_REWRITE_RECORD, FAMILY_RLOG, FAMILY_ROLLUP, FAMILY_RSEG, FAMILY_RSPAN,
};
use ravel_catalog::{CompatFenceOutcome, provisioning_key, raise_compat_fence};
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_proto::sys::v1 as sysproto;
use ravel_types::{Signal, TenantHash};

use crate::bucket::Bucket;
use crate::config::CompactorConfig;
use crate::error::{MaintainError, Result};
use crate::request_ledger::{RequestPhase, note_get, request_timer};

/// `P` when `sys/compat` records none: the compiled `max_flush_lifetime` and
/// the default `max_compaction_lifetime`, one hour (ADR-4233 decision 7).
pub const DEFAULT_PUBLISH_LIFETIME_NS: i64 = 3_600 * 1_000_000_000;

/// The versions this build writes for one family, and the family's baseline:
/// the version a writer emits while `sys/compat` names none for the family.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FamilyVersions {
    pub writable: Vec<u16>,
    pub baseline: u16,
}

impl FamilyVersions {
    /// The build's table for `family`, from the format crates; `None` for a
    /// family no maintenance writer emits.
    pub fn for_family(family: &str) -> Option<FamilyVersions> {
        match family {
            FAMILY_RSEG => Some(FamilyVersions {
                writable: ravel_segment::SUPPORTED_VERSIONS
                    .versions()
                    .map(ravel_segment::SegmentVersion::number)
                    .collect(),
                baseline: ravel_segment::SegmentVersion::CURRENT.number(),
            }),
            FAMILY_RLOG => {
                let window = ravel_logseg::footer::SUPPORTED_VERSIONS;
                Some(FamilyVersions {
                    writable: (window.oldest()..=window.newest()).collect(),
                    baseline: ravel_logseg::footer::WriteVersion::CURRENT.number(),
                })
            }
            FAMILY_RSPAN => {
                let window = ravel_rspan::footer::SUPPORTED_VERSIONS;
                Some(FamilyVersions {
                    writable: (window.oldest()..=window.newest()).collect(),
                    baseline: ravel_rspan::footer::WriteVersion::CURRENT.number(),
                })
            }
            FAMILY_COMPACTION_RECORD => Some(FamilyVersions {
                writable: (record_version(ravel_commit::record::COMPACTION_FORMAT_VERSION)
                    ..=record_version(ravel_commit::record::COMPACTION_COUNT_INDEX_FORMAT_VERSION))
                    .collect(),
                baseline: record_version(ravel_commit::record::COMPACTION_FORMAT_VERSION),
            }),
            FAMILY_REWRITE_RECORD => Some(FamilyVersions {
                writable: (record_version(ravel_commit::erasure::FORMAT_VERSION)
                    ..=record_version(ravel_commit::erasure::REWRITE_COUNT_INDEX_FORMAT_VERSION))
                    .collect(),
                baseline: record_version(ravel_commit::erasure::FORMAT_VERSION),
            }),
            // Baseline 0, "write no index": a publisher passes 0 with the
            // container versions, and an answer of 0 or a refusal builds none.
            FAMILY_DIDX => Some(FamilyVersions {
                writable: std::iter::once(0)
                    .chain(ravel_catalog::compat::DIDX_CONTAINER_VERSIONS)
                    .collect(),
                baseline: 0,
            }),
            // Baseline 0, "write nothing": `ravel_catalog::compat::rollup_gate`
            // passes 0 with the same versions, and builds nothing at 0.
            FAMILY_ROLLUP => Some(FamilyVersions {
                writable: std::iter::once(0)
                    .chain(ravel_catalog::compat::ROLLUP_FAMILY_VERSIONS)
                    .collect(),
                baseline: 0,
            }),
            FAMILY_COMMIT_RECORD => Some(FamilyVersions::single(record_version(
                ravel_commit::record::FORMAT_VERSION,
            ))),
            _ => None,
        }
    }

    fn single(version: u16) -> FamilyVersions {
        FamilyVersions {
            writable: vec![version],
            baseline: version,
        }
    }
}

/// A record format version as the `u16` the compat families compare in. The
/// record constants are `u32` but small; one that did not fit would match no
/// active version and so refuse rather than truncate.
fn record_version(version: u32) -> u16 {
    u16::try_from(version).unwrap_or(u16::MAX)
}

/// The maintenance families a policy knows by default.
const MAINTAIN_FAMILIES: [&str; 7] = [
    FAMILY_RSEG,
    FAMILY_RLOG,
    FAMILY_RSPAN,
    FAMILY_COMPACTION_RECORD,
    FAMILY_REWRITE_RECORD,
    FAMILY_COMMIT_RECORD,
    FAMILY_DIDX,
];

/// The data family a signal's parts belong to; `None` for a signal no part
/// family covers.
pub fn part_family(signal: Signal) -> Option<&'static str> {
    match signal {
        Signal::Metrics => Some(FAMILY_RSEG),
        Signal::Logs | Signal::Alerts | Signal::Audit => Some(FAMILY_RLOG),
        Signal::Spans => Some(FAMILY_RSPAN),
        Signal::Profiles => None,
    }
}

/// The write policy handle maintenance writers consult. Built by the process
/// owner (server or CLI) around the view it refreshes; cheap to clone.
#[derive(Clone)]
pub struct MaintainCompatPolicy {
    view: CompatView,
    clock: Arc<dyn CompatClock>,
    families: Arc<BTreeMap<String, FamilyVersions>>,
}

impl std::fmt::Debug for MaintainCompatPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaintainCompatPolicy")
            .field("view", &self.view)
            .field("families", &self.families)
            .finish_non_exhaustive()
    }
}

impl MaintainCompatPolicy {
    /// A policy over `view`, judging staleness with `clock` (the clock the
    /// view stamps its reads with), and the build's own family table.
    pub fn new(view: CompatView, clock: Arc<dyn CompatClock>) -> Self {
        let families = MAINTAIN_FAMILIES
            .iter()
            .filter_map(|family| {
                FamilyVersions::for_family(family).map(|v| ((*family).to_string(), v))
            })
            .collect();
        MaintainCompatPolicy {
            view,
            clock,
            families: Arc::new(families),
        }
    }

    /// Replace one family's versions. For tests that need a build writing two
    /// versions of a family whose window has one without the `format-drill`
    /// feature.
    pub fn with_family(mut self, family: &str, versions: FamilyVersions) -> Self {
        Arc::make_mut(&mut self.families).insert(family.to_string(), versions);
        self
    }

    pub fn view(&self) -> &CompatView {
        &self.view
    }

    pub fn versions(&self, family: &str) -> Option<&FamilyVersions> {
        self.families.get(family)
    }

    pub fn now_unix_ns(&self) -> i64 {
        self.clock.now_unix_ns()
    }

    /// The recorded `P`, or [`DEFAULT_PUBLISH_LIFETIME_NS`] when the record
    /// is absent or carries zero.
    pub fn publish_lifetime_ns(&self) -> i64 {
        self.view
            .last_record()
            .map(|r| r.max_publish_lifetime_ns)
            .filter(|p| *p > 0)
            .unwrap_or(DEFAULT_PUBLISH_LIFETIME_NS)
    }

    /// The family's active write version as the view last saw it, or its
    /// baseline. No staleness check: for reporting and selection only.
    pub fn active_version(&self, family: &str) -> Option<u16> {
        let baseline = self.families.get(family)?.baseline;
        match self.view.seen_family(family) {
            Some(seen) => u16::try_from(seen.active_write_version).ok(),
            None => Some(baseline),
        }
    }

    /// Start a run of `run` writing `families` into a bucket identified by
    /// `bucket`, whose provisioning record is `record`. `lifetime_ns` is the
    /// longest the run may take from now to its last PUT; above the recorded
    /// `P` the run is refused. The refusal is counted and logged here.
    pub(crate) fn begin(
        &self,
        run: &'static str,
        families: &[&'static str],
        bucket: Option<(TenantHash, Signal)>,
        record: Option<&sysproto::ProvisioningRecord>,
        lifetime_ns: i64,
    ) -> Result<CompatRun> {
        self.begin_with_ceilings(run, families, &[], bucket, record, lifetime_ns)
    }

    /// [`Self::begin`] that also checks `ceilings`: families whose active
    /// version bounds what the run emits rather than naming it, because the
    /// run writes the version its content needs, at or below the active one.
    /// A ceiling whose active version is not writable refuses the run like a
    /// written family. A ceiling owes no fence, also when the run's content
    /// takes a record above the family's baseline: a compaction record that
    /// names a count index is version 3 (docs/compatibility.md).
    pub(crate) fn begin_with_ceilings(
        &self,
        run: &'static str,
        families: &[&'static str],
        ceilings: &[&'static str],
        bucket: Option<(TenantHash, Signal)>,
        record: Option<&sysproto::ProvisioningRecord>,
        lifetime_ns: i64,
    ) -> Result<CompatRun> {
        let now = self.now_unix_ns();
        let mut versions = Vec::with_capacity(families.len());
        let mut ceiling_versions = Vec::with_capacity(ceilings.len());
        let mut fence_epoch = 0u64;
        for family in families {
            let (writable, baseline) = self
                .families
                .get(*family)
                .map_or((&[][..], 0), |v| (v.writable.as_slice(), v.baseline));
            let version = self
                .view
                .write_policy(now, family, writable, baseline, record)
                .map_err(|refusal| {
                    refuse(
                        run,
                        family,
                        bucket.as_ref(),
                        CompatRunRefusal::Compat(refusal),
                    )
                })?;
            if version > baseline
                && let Some(seen) = self.view.seen_family(family)
            {
                fence_epoch = fence_epoch.max(seen.activated_epoch);
            }
            versions.push((*family, version));
        }
        // After the written families, so a refusal of the whole record (absent,
        // stale) is counted under the family the run writes.
        for family in ceilings {
            let (writable, baseline) = self
                .families
                .get(*family)
                .map_or((&[][..], 0), |v| (v.writable.as_slice(), v.baseline));
            let version = self
                .view
                .write_policy(now, family, writable, baseline, record)
                .map_err(|refusal| {
                    refuse(
                        run,
                        family,
                        bucket.as_ref(),
                        CompatRunRefusal::Compat(refusal),
                    )
                })?;
            ceiling_versions.push((*family, version));
        }
        let recorded = self
            .view
            .last_record()
            .map(|r| r.max_publish_lifetime_ns)
            .filter(|p| *p > 0);
        if let Some(record_ns) = recorded
            && lifetime_ns > record_ns
        {
            let family = families.first().copied().unwrap_or_default();
            return Err(refuse(
                run,
                family,
                bucket.as_ref(),
                CompatRunRefusal::PublishLifetimeAboveCompat {
                    process_ns: lifetime_ns,
                    record_ns,
                },
            ));
        }
        let fence = match (bucket, record) {
            (Some((tenant_hash, signal)), Some(record)) if record.compat_epoch < fence_epoch => {
                Some(PendingFence {
                    tenant_hash,
                    signal,
                    compat_epoch: fence_epoch,
                    raised: AsyncMutex::new(false),
                })
            }
            _ => None,
        };
        Ok(CompatRun {
            inner: Arc::new(RunInner {
                policy: self.clone(),
                run,
                started_unix_ns: now,
                versions,
                ceilings: ceiling_versions,
                bucket,
                bucket_compat_epoch: record.map_or(0, |r| r.compat_epoch),
                bucket_record: record.cloned(),
                fence,
            }),
        })
    }

    /// [`Self::begin`] for a writer into a signal with no provisioning record
    /// (audit, legal hold): no fence is ever raised.
    pub(crate) fn begin_unprovisioned(
        &self,
        run: &'static str,
        families: &[&'static str],
        lifetime_ns: i64,
    ) -> Result<CompatRun> {
        self.begin(run, families, None, None, lifetime_ns)
    }
}

/// Why a maintenance run refused to publish under the compat policy.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CompatRunRefusal {
    /// The view's own refusal: stale, unwritable active version, or an
    /// absent record with an activation on record.
    #[error(transparent)]
    Compat(CompatRefusal),
    /// The run's publish lifetime is above the `P` recorded in `sys/compat`.
    #[error(
        "publish lifetime {process_ns} ns is above the recorded max_publish_lifetime {record_ns} ns"
    )]
    PublishLifetimeAboveCompat { process_ns: i64, record_ns: i64 },
    /// A migrate target that is not the family's active write version.
    #[error("target version {target} is not the family's active write version {active}")]
    TargetNotActive { target: u32, active: u16 },
    /// A force-2 re-encode while `compaction-record` is not active at 2 or 3.
    #[error(
        "a force 2 re-encode writes compaction record version 2 and needs family compaction-record active at 2 or 3; active is {active}"
    )]
    CompactionRecordNotActive { active: u16 },
    /// Raising the bucket's provisioning-record fence failed; nothing above
    /// the baseline was written.
    #[error("raising the bucket's compat fence to epoch {compat_epoch} failed: {detail}")]
    FenceFailed { compat_epoch: u64, detail: String },
    /// `P` passed since the run start before the record PUT; the object is
    /// abandoned without its record.
    #[error("{elapsed_ns} ns since the run start is past the publish lifetime {lifetime_ns} ns")]
    PublishLifetimeExpired { elapsed_ns: i64, lifetime_ns: i64 },
}

impl CompatRunRefusal {
    /// The `reason` label of `ravel_compat_publish_refused_total`.
    pub fn reason(&self) -> &'static str {
        match self {
            CompatRunRefusal::Compat(CompatRefusal::ViewStale { .. }) => "view_stale",
            CompatRunRefusal::Compat(CompatRefusal::ActiveVersionNotWritable { .. }) => {
                "active_version_not_writable"
            }
            CompatRunRefusal::Compat(CompatRefusal::CompatRecordMissing { .. }) => {
                "compat_record_missing"
            }
            CompatRunRefusal::PublishLifetimeAboveCompat { .. } => "publish_lifetime_above_compat",
            CompatRunRefusal::TargetNotActive { .. } => "target_not_active",
            CompatRunRefusal::CompactionRecordNotActive { .. } => "compaction_record_not_active",
            CompatRunRefusal::FenceFailed { .. } => "fence_failed",
            CompatRunRefusal::PublishLifetimeExpired { .. } => "publish_lifetime_expired",
        }
    }
}

static REFUSED: LazyLock<Mutex<BTreeMap<(String, &'static str), u64>>> =
    LazyLock::new(Default::default);

/// Counter seam for `ravel_compat_publish_refused_total{family,reason}`:
/// maintenance publishes this process refused under the compat policy.
/// Process-wide and monotonic.
pub fn compat_publish_refused_total(family: &str, reason: &str) -> u64 {
    let map = REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
    map.iter()
        .filter(|((f, r), _)| f == family && *r == reason)
        .map(|(_, n)| *n)
        .sum()
}

/// Every nonzero `(family, reason, count)` of
/// `ravel_compat_publish_refused_total`, for an exporter.
pub fn compat_publish_refused_snapshot() -> Vec<(String, &'static str, u64)> {
    let map = REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
    map.iter()
        .map(|((family, reason), n)| (family.clone(), *reason, *n))
        .collect()
}

/// Count, log and wrap a refusal.
pub(crate) fn refuse(
    run: &'static str,
    family: &str,
    bucket: Option<&(TenantHash, Signal)>,
    refusal: CompatRunRefusal,
) -> MaintainError {
    {
        let mut map = REFUSED.lock().unwrap_or_else(PoisonError::into_inner);
        *map.entry((family.to_string(), refusal.reason()))
            .or_default() += 1;
    }
    tracing::warn!(
        run,
        family,
        reason = refusal.reason(),
        tenant_hash = bucket.map(|(t, _)| t.to_hex()),
        signal = ?bucket.map(|(_, s)| *s),
        error = %refusal,
        "maintenance: refusing to publish under the sys/compat write policy; nothing \
         further written (ADR-4233)"
    );
    MaintainError::CompatRefused {
        run,
        family: family.to_string(),
        refusal,
    }
}

/// The versions one run writes, fixed at its start, and the fence it owes
/// before its first PUT above a baseline. Cheap to clone; clones share the
/// fence state.
#[derive(Clone)]
pub struct CompatRun {
    inner: Arc<RunInner>,
}

struct RunInner {
    policy: MaintainCompatPolicy,
    run: &'static str,
    started_unix_ns: i64,
    versions: Vec<(&'static str, u16)>,
    ceilings: Vec<(&'static str, u16)>,
    bucket: Option<(TenantHash, Signal)>,
    /// The bucket's provisioning-record `compat_epoch` when the run began; 0
    /// for a run with no provisioning record.
    bucket_compat_epoch: u64,
    /// The bucket's provisioning record as the run read it, for the families
    /// a publisher asks about later without failing the run
    /// ([`CompatRun::optional_version`]).
    bucket_record: Option<sysproto::ProvisioningRecord>,
    fence: Option<PendingFence>,
}

struct PendingFence {
    tenant_hash: TenantHash,
    signal: Signal,
    compat_epoch: u64,
    raised: AsyncMutex<bool>,
}

impl std::fmt::Debug for CompatRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompatRun")
            .field("run", &self.inner.run)
            .field("started_unix_ns", &self.inner.started_unix_ns)
            .field("versions", &self.inner.versions)
            .field("ceilings", &self.inner.ceilings)
            .field(
                "fence_epoch",
                &self.inner.fence.as_ref().map(|f| f.compat_epoch),
            )
            .finish()
    }
}

impl CompatRun {
    /// The version this run writes for `family`, if the run covers it.
    pub fn version(&self, family: &str) -> Option<u16> {
        self.inner
            .versions
            .iter()
            .find(|(f, _)| *f == family)
            .map(|(_, v)| *v)
    }

    /// The active version that bounds what this run emits for `family`, if
    /// the run took the family as a ceiling.
    pub fn ceiling(&self, family: &str) -> Option<u16> {
        self.inner
            .ceilings
            .iter()
            .find(|(f, _)| *f == family)
            .map(|(_, v)| *v)
    }

    /// The version `family` answers now for this run's bucket through the
    /// view's write policy, for a family the run did not start with because
    /// its refusal must not fail the run: the count index's `didx` (ADR-5255
    /// writer-scope amendment). A refusal is returned, not counted or logged.
    pub(crate) fn optional_version(&self, family: &str) -> std::result::Result<u16, CompatRefusal> {
        let policy = &self.inner.policy;
        let (writable, baseline) = policy
            .families
            .get(family)
            .map_or((&[][..], 0), |v| (v.writable.as_slice(), v.baseline));
        policy.view.write_policy(
            policy.now_unix_ns(),
            family,
            writable,
            baseline,
            self.inner.bucket_record.as_ref(),
        )
    }

    /// Whether this run checked `family`, as a written family or a ceiling.
    fn covers(&self, family: &str) -> bool {
        self.version(family).is_some() || self.ceiling(family).is_some()
    }

    /// The bucket this run writes into, if it was started for one.
    pub fn bucket(&self) -> Option<(TenantHash, Signal)> {
        self.inner.bucket
    }

    pub fn started_unix_ns(&self) -> i64 {
        self.inner.started_unix_ns
    }

    pub fn policy(&self) -> &MaintainCompatPolicy {
        &self.inner.policy
    }

    /// The epoch this run raises the bucket's fence to before its first PUT,
    /// if it owes one.
    pub fn fence_epoch(&self) -> Option<u64> {
        self.inner.fence.as_ref().map(|f| f.compat_epoch)
    }

    fn primary_family(&self) -> &'static str {
        self.inner
            .versions
            .first()
            .map(|(f, _)| *f)
            .unwrap_or_default()
    }

    fn refuse(&self, refusal: CompatRunRefusal) -> MaintainError {
        refuse(
            self.inner.run,
            self.primary_family(),
            self.inner.bucket.as_ref(),
            refusal,
        )
    }

    /// Refuse, counted, when the view is at or past the horizon (a view no
    /// read has succeeded for always is) unless it is blind and the bucket is
    /// unfenced. Blind: no refresh has succeeded, no object was seen at
    /// `sys/compat`, and the refresh that finished last, if any, failed with
    /// `AccessDenied`. Unfenced: neither the recorded epoch nor the fence this
    /// run owes is above 0. Returns the instant checked.
    pub(crate) fn check_fresh(&self) -> Result<i64> {
        let policy = &self.inner.policy;
        let now = policy.now_unix_ns();
        let bucket_compat_epoch = self
            .inner
            .fence
            .as_ref()
            .map_or(self.inner.bucket_compat_epoch, |fence| {
                self.inner.bucket_compat_epoch.max(fence.compat_epoch)
            });
        policy
            .view
            .check_fresh(now, bucket_compat_epoch)
            .map_err(|refusal| self.refuse(CompatRunRefusal::Compat(refusal)))?;
        Ok(now)
    }

    /// Run before every PUT attempt of a data object or record, retries
    /// included: refuse as [`Self::check_fresh`] does, at or past the horizon
    /// unless the view is blind and the bucket unfenced, then raise the
    /// bucket's fence if this run owes one and has not raised it yet.
    pub(crate) async fn before_put(&self, store: &dyn ObjectStoreBackend) -> Result<()> {
        let now = self.check_fresh()?;
        let Some(fence) = self.inner.fence.as_ref() else {
            return Ok(());
        };
        let mut raised = fence.raised.lock().await;
        if *raised {
            return Ok(());
        }
        match raise_compat_fence(
            store,
            &fence.tenant_hash,
            fence.signal,
            fence.compat_epoch,
            now,
        )
        .await
        {
            Ok(outcome) => {
                if let CompatFenceOutcome::Raised { previous_epoch, .. } = outcome {
                    tracing::info!(
                        run = self.inner.run,
                        tenant_hash = %fence.tenant_hash.to_hex(),
                        signal = ?fence.signal,
                        previous_epoch,
                        compat_epoch = fence.compat_epoch,
                        "maintenance: raised the bucket's compat fence before its first \
                         publish above the baseline (ADR-4233 decision 4)"
                    );
                }
                *raised = true;
                Ok(())
            }
            Err(err) => Err(self.refuse(CompatRunRefusal::FenceFailed {
                compat_epoch: fence.compat_epoch,
                detail: err.to_string(),
            })),
        }
    }

    /// Run before a record PUT by a writer bound to `P` from its start (the
    /// audit and legal-hold writers): abandon once `P` has passed.
    pub(crate) fn before_record_put(&self) -> Result<()> {
        let policy = &self.inner.policy;
        let elapsed_ns = policy
            .now_unix_ns()
            .saturating_sub(self.inner.started_unix_ns);
        let lifetime_ns = policy.publish_lifetime_ns();
        if elapsed_ns >= lifetime_ns {
            return Err(self.refuse(CompatRunRefusal::PublishLifetimeExpired {
                elapsed_ns,
                lifetime_ns,
            }));
        }
        Ok(())
    }

    /// Refuse a run whose version choice is incompatible with what it was
    /// asked to write: counted and logged like every other refusal.
    pub(crate) fn refuse_with(&self, family: &str, refusal: CompatRunRefusal) -> MaintainError {
        refuse(self.inner.run, family, self.inner.bucket.as_ref(), refusal)
    }
}

/// [`CompatRun::before_put`] on an optional run; a no-op without one.
pub(crate) async fn before_put(
    compat: Option<&CompatRun>,
    store: &dyn ObjectStoreBackend,
) -> Result<()> {
    match compat {
        Some(run) => run.before_put(store).await,
        None => Ok(()),
    }
}

/// Start a run that writes `families` into `bucket`, before its claim: a
/// no-op returning `None` when `config` carries no policy. Reads the
/// bucket's provisioning record fresh, under [`RequestPhase::FloorRead`].
pub(crate) async fn begin_bucket_run(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    bucket: &Bucket,
    run: &'static str,
    families: &[&'static str],
) -> Result<Option<CompatRun>> {
    begin_bucket_run_with_ceilings(store, config, bucket, run, families, &[]).await
}

/// [`begin_bucket_run`] that also checks `ceilings`
/// ([`MaintainCompatPolicy::begin_with_ceilings`]). An outer run already in
/// `config` is reused when it covers every family and ceiling, and refused
/// with [`MaintainError::CompatRunBucketMismatch`] when it was started for
/// another bucket.
pub(crate) async fn begin_bucket_run_with_ceilings(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    bucket: &Bucket,
    run: &'static str,
    families: &[&'static str],
    ceilings: &[&'static str],
) -> Result<Option<CompatRun>> {
    let Some(policy) = config.compat_policy.as_ref() else {
        return Ok(None);
    };
    if let Some(outer) = config.compat_run.as_ref()
        && families
            .iter()
            .chain(ceilings)
            .all(|family| outer.covers(family))
    {
        if let Some((tenant_hash, signal)) = outer.bucket()
            && (tenant_hash != bucket.tenant_hash || signal != bucket.signal)
        {
            return Err(MaintainError::CompatRunBucketMismatch {
                run,
                bucket: format!("{}/{:?}", bucket.tenant_hash.to_hex(), bucket.signal),
                run_bucket: format!("{}/{signal:?}", tenant_hash.to_hex()),
            });
        }
        return Ok(Some(outer.clone()));
    }
    let key = provisioning_key(&bucket.tenant_hash, bucket.signal);
    let timer = request_timer(config.request_ledger.as_ref());
    let got = store.get(&key, GetRange::Full).await;
    note_get(
        config.request_ledger.as_ref(),
        RequestPhase::FloorRead,
        timer,
        &got,
    );
    let record = match got {
        Ok(outcome) => Some(
            sysproto::ProvisioningRecord::decode(outcome.data.as_ref())
                .map_err(|err| MaintainError::FormatFloorRead(format!("{key}: {err}")))?,
        ),
        Err(StoreError::NotFound) => None,
        Err(err) => return Err(MaintainError::Store(err)),
    };
    policy
        .begin_with_ceilings(
            run,
            families,
            ceilings,
            Some((bucket.tenant_hash, bucket.signal)),
            record.as_ref(),
            config.max_compaction_lifetime_ns,
        )
        .map(Some)
}

/// [`begin_bucket_run`] for a run that writes the bucket's part family and
/// publishes a compaction record, the shape compaction, migrate and
/// `rewrite_and_publish` use: `compaction-record` is a ceiling, since the
/// record is written at the version its content needs (version 1 for these
/// runs, or 3 when it names a count index), never above the active one.
pub(crate) async fn begin_compaction_run(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    bucket: &Bucket,
    run: &'static str,
) -> Result<Option<CompatRun>> {
    match part_family(bucket.signal) {
        Some(family) => {
            begin_bucket_run_with_ceilings(
                store,
                config,
                bucket,
                run,
                &[family],
                &[FAMILY_COMPACTION_RECORD],
            )
            .await
        }
        None => Ok(None),
    }
}

/// Refuse a `migrate` of `family` toward `target` before its walk when a policy
/// is installed and `target` is not the family's active write version (ADR-4233
/// decision 6). Each bucket's run checks again before its claim.
pub(crate) fn require_active_target(
    config: &CompactorConfig,
    family: &str,
    target: u32,
) -> Result<()> {
    let Some(policy) = config.compat_policy.as_ref() else {
        return Ok(());
    };
    let (writable, baseline) = policy
        .versions(family)
        .map_or((&[][..], 0), |v| (v.writable.as_slice(), v.baseline));
    let active = policy
        .view
        .write_policy(policy.now_unix_ns(), family, writable, baseline, None)
        .map_err(|refusal| refuse("migration", family, None, CompatRunRefusal::Compat(refusal)))?;
    if u32::from(active) != target {
        return Err(refuse(
            "migration",
            family,
            None,
            CompatRunRefusal::TargetNotActive { target, active },
        ));
    }
    Ok(())
}

/// The version `config`'s run in flight writes for `family`; `None` when no
/// run was started under a policy.
pub(crate) fn run_version(config: &CompactorConfig, family: &str) -> Option<u16> {
    config
        .compat_run
        .as_ref()
        .and_then(|run| run.version(family))
}

/// The part version `compat` writes for `signal`'s family, or the build's
/// current one with no run.
pub(crate) fn part_write_version(compat: Option<&CompatRun>, signal: Signal) -> Result<u32> {
    match part_family(signal).and_then(|family| compat?.version(family)) {
        Some(version) => Ok(u32::from(version)),
        // Alert and audit buckets compact as RLOG, though force 2 does not
        // re-encode them.
        None => match signal {
            Signal::Alerts | Signal::Audit => Ok(crate::rlog::OUTPUT_FORMAT_VERSION),
            other => crate::rewrite::current_part_version(other),
        },
    }
}

/// The RSEG version a compaction part is written at: the run's, or the
/// build's current one with no policy.
pub(crate) fn rseg_write_version(
    config: &CompactorConfig,
) -> Result<ravel_segment::SegmentVersion> {
    match run_version(config, FAMILY_RSEG) {
        None => Ok(ravel_segment::SegmentVersion::CURRENT),
        Some(v) => ravel_segment::SegmentVersion::from_number(v).ok_or_else(|| {
            MaintainError::Invariant(format!(
                "the compat run chose RSEG version {v}, outside the window"
            ))
        }),
    }
}

/// The RLOG version a part is written at: the run's, or the build's current
/// one with no policy.
pub(crate) fn rlog_write_version(
    config: &CompactorConfig,
) -> Result<ravel_logseg::footer::WriteVersion> {
    match run_version(config, FAMILY_RLOG) {
        None => Ok(ravel_logseg::footer::WriteVersion::CURRENT),
        Some(v) => ravel_logseg::footer::WriteVersion::new(v).map_err(|err| {
            MaintainError::Invariant(format!("the compat run chose RLOG version {v}: {err}"))
        }),
    }
}

/// The RSPAN version a part is written at: the run's, or the build's current
/// one with no policy.
pub(crate) fn rspan_write_version(
    config: &CompactorConfig,
) -> Result<ravel_rspan::footer::WriteVersion> {
    match run_version(config, FAMILY_RSPAN) {
        None => Ok(ravel_rspan::footer::WriteVersion::CURRENT),
        Some(v) => ravel_rspan::footer::WriteVersion::new(v).map_err(|err| {
            MaintainError::Invariant(format!("the compat run chose RSPAN version {v}: {err}"))
        }),
    }
}

/// Hazard H6 (ADR-4233 decision 4): refuse to re-encode an input whose reader
/// skipped section kinds this build does not know, since the re-encode would
/// drop them. The caller holds the bucket.
pub(crate) fn refuse_unknown_sections(
    object_key: &str,
    unknown_section_kinds: &[u32],
    recorded_version: u16,
) -> Result<()> {
    if unknown_section_kinds.is_empty() {
        return Ok(());
    }
    Err(MaintainError::UnknownSectionKinds {
        object_key: object_key.to_string(),
        kinds: unknown_section_kinds.to_vec(),
        recorded_version,
    })
}

/// Fixtures for tests that run maintenance under a compat policy: a manual
/// clock, the catalog's own `sys/compat` writers, and a refreshed view.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(crate) mod test_support {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};

    use ravel_catalog::compat::{
        COMPAT_FORMAT_VERSION, CompatClock, CompatKeys, CompatView, activate_family, create_compat,
    };
    use ravel_object_store::ObjectStoreBackend;
    use ravel_proto::sys::v1 as sysproto;

    use super::MaintainCompatPolicy;

    /// A wall-clock instant for the compat clock, independent of the
    /// maintenance clock a test drives sealing with.
    pub(crate) const T0: i64 = 1_800_000_000_000_000_000;

    #[derive(Debug)]
    pub(crate) struct ManualClock(AtomicI64);

    impl ManualClock {
        pub(crate) fn at(ns: i64) -> Arc<Self> {
            Arc::new(ManualClock(AtomicI64::new(ns)))
        }

        pub(crate) fn advance(&self, ns: i64) {
            self.0.fetch_add(ns, Ordering::SeqCst);
        }
    }

    impl CompatClock for ManualClock {
        fn now_unix_ns(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    pub(crate) fn keys() -> CompatKeys {
        CompatKeys::from_file_keys(&[[7; 32]]).expect("one key")
    }

    pub(crate) fn family(name: &str, version: u32) -> sysproto::CompatFamily {
        sysproto::CompatFamily {
            family: name.to_string(),
            active_write_version: version,
            ..Default::default()
        }
    }

    /// Create `sys/compat` naming `families`, with `P` = `publish_lifetime_ns`.
    pub(crate) async fn write_compat(
        store: &dyn ObjectStoreBackend,
        families: Vec<sysproto::CompatFamily>,
        publish_lifetime_ns: i64,
    ) {
        create_compat(
            store,
            &keys(),
            sysproto::CompatRecord {
                format_version: COMPAT_FORMAT_VERSION,
                baseline_release_major: 0,
                baseline_release_minor: 34,
                families,
                max_publish_lifetime_ns: publish_lifetime_ns,
                ..Default::default()
            },
        )
        .await
        .expect("create sys/compat");
    }

    /// Activate `version` of `family` with the catalog's own writer.
    pub(crate) async fn activate(store: &dyn ObjectStoreBackend, family: &str, version: u32) {
        activate_family(store, &keys(), family, version, "test", T0)
            .await
            .expect("activate");
    }

    /// A policy over a view of `store` read once at `clock`'s now.
    pub(crate) async fn policy(
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<ManualClock>,
    ) -> MaintainCompatPolicy {
        let view = CompatView::new(store, keys(), clock.clone());
        view.refresh().await.expect("refresh the view");
        MaintainCompatPolicy::new(view, clock)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use ravel_object_store::memory::MemoryStore;

    use super::test_support::{ManualClock, T0, activate, family, policy, write_compat};
    use super::*;
    use ravel_catalog::compat::COMPAT_VIEW_HORIZON_NS;

    const HOUR_NS: i64 = 3_600_000_000_000;

    fn record_at(compat_epoch: u64) -> sysproto::ProvisioningRecord {
        sysproto::ProvisioningRecord {
            compat_epoch,
            ..Default::default()
        }
    }

    fn bucket_id() -> (TenantHash, Signal) {
        (TenantHash([3; 16]), Signal::Metrics)
    }

    /// The family table is the format crates' own: every baseline is the
    /// version the crate's writer emits by default, and every writable set
    /// holds it.
    #[test]
    fn the_family_table_comes_from_the_format_crates() {
        let rseg = FamilyVersions::for_family(FAMILY_RSEG).expect("rseg");
        assert_eq!(
            rseg.baseline,
            ravel_segment::SegmentVersion::CURRENT.number()
        );
        assert!(
            rseg.writable
                .iter()
                .all(|v| ravel_segment::SUPPORTED_VERSIONS.contains(*v))
        );
        let rlog = FamilyVersions::for_family(FAMILY_RLOG).expect("rlog");
        assert_eq!(
            rlog.baseline,
            ravel_logseg::footer::WriteVersion::CURRENT.number()
        );
        assert_eq!(rlog.baseline, 5, "no RLOG producer writes 6 unasked");
        #[cfg(not(feature = "format-drill"))]
        assert_eq!(rlog.writable, vec![5, 6]);
        let rspan = FamilyVersions::for_family(FAMILY_RSPAN).expect("rspan");
        assert_eq!(
            rspan.baseline,
            ravel_rspan::footer::WriteVersion::CURRENT.number()
        );
        let compaction = FamilyVersions::for_family(FAMILY_COMPACTION_RECORD).expect("record");
        assert_eq!(compaction.baseline, 1);
        assert_eq!(compaction.writable, vec![1, 2, 3]);
        let rewrite = FamilyVersions::for_family(FAMILY_REWRITE_RECORD).expect("rewrite");
        assert_eq!((rewrite.writable, rewrite.baseline), (vec![1, 2], 1));
        let didx = FamilyVersions::for_family(FAMILY_DIDX).expect("didx");
        assert_eq!((didx.writable, didx.baseline), (vec![0, 1], 0));
        let rollup = FamilyVersions::for_family(FAMILY_ROLLUP).expect("rollup");
        assert_eq!((rollup.writable, rollup.baseline), (vec![0, 1], 0));
        for family in MAINTAIN_FAMILIES {
            let versions = FamilyVersions::for_family(family).expect("known family");
            assert!(versions.writable.contains(&versions.baseline), "{family}");
        }
        assert_eq!(FamilyVersions::for_family("profiles"), None);
    }

    /// A run at the baseline owes no fence; once the family is activated one
    /// above it, a run into a bucket fenced below the activation owes the
    /// activation's epoch, and a bucket already at it owes nothing.
    #[tokio::test]
    async fn a_run_above_the_baseline_owes_the_activation_fence() {
        let store = Arc::new(MemoryStore::new());
        let clock = ManualClock::at(T0);
        write_compat(store.as_ref(), vec![family(FAMILY_RSEG, 6)], HOUR_NS).await;
        let two = FamilyVersions {
            writable: vec![6, 7],
            baseline: 6,
        };
        let at_baseline = policy(store.clone(), clock.clone())
            .await
            .with_family(FAMILY_RSEG, two.clone());
        let run = at_baseline
            .begin(
                "test",
                &[FAMILY_RSEG],
                Some(bucket_id()),
                Some(&record_at(0)),
                0,
            )
            .expect("begin");
        assert_eq!(run.version(FAMILY_RSEG), Some(6));
        assert_eq!(run.fence_epoch(), None);

        activate(store.as_ref(), FAMILY_RSEG, 7).await;
        let activated = policy(store.clone(), clock.clone())
            .await
            .with_family(FAMILY_RSEG, two);
        let run = activated
            .begin(
                "test",
                &[FAMILY_RSEG],
                Some(bucket_id()),
                Some(&record_at(0)),
                0,
            )
            .expect("begin");
        assert_eq!(run.version(FAMILY_RSEG), Some(7));
        assert_eq!(run.fence_epoch(), Some(1));
        let fenced = activated
            .begin(
                "test",
                &[FAMILY_RSEG],
                Some(bucket_id()),
                Some(&record_at(1)),
                0,
            )
            .expect("begin");
        assert_eq!(fenced.fence_epoch(), None);
        let unprovisioned = activated
            .begin_unprovisioned("test", &[FAMILY_RSEG], 0)
            .expect("begin");
        assert_eq!(unprovisioned.fence_epoch(), None);
    }

    /// A run whose publish lifetime is above the recorded `P` is refused and
    /// counted; one at `P` starts.
    #[tokio::test]
    async fn a_lifetime_above_the_recorded_p_is_refused() {
        let store = Arc::new(MemoryStore::new());
        let clock = ManualClock::at(T0);
        write_compat(
            store.as_ref(),
            vec![family(FAMILY_RSPAN, 5)],
            60_000_000_000,
        )
        .await;
        let policy = policy(store, clock).await;
        let before = compat_publish_refused_total(FAMILY_RSPAN, "publish_lifetime_above_compat");

        let err = policy
            .begin_unprovisioned("test", &[FAMILY_RSPAN], 60_000_000_001)
            .expect_err("above P");

        assert!(
            matches!(
                err,
                MaintainError::CompatRefused {
                    refusal: CompatRunRefusal::PublishLifetimeAboveCompat {
                        process_ns: 60_000_000_001,
                        record_ns: 60_000_000_000,
                    },
                    ..
                }
            ),
            "{err:?}"
        );
        assert_eq!(
            compat_publish_refused_total(FAMILY_RSPAN, "publish_lifetime_above_compat"),
            before + 1
        );
        policy
            .begin_unprovisioned("test", &[FAMILY_RSPAN], 60_000_000_000)
            .expect("at P");
        assert_eq!(policy.publish_lifetime_ns(), 60_000_000_000);
    }

    /// `before_put` passes while the view is younger than the horizon and
    /// refuses from the horizon on, whatever the run start saw.
    #[tokio::test]
    async fn before_put_refuses_from_the_horizon_on() {
        let store = Arc::new(MemoryStore::new());
        let clock = ManualClock::at(T0);
        write_compat(store.as_ref(), vec![family(FAMILY_RSPAN, 5)], HOUR_NS).await;
        let policy = policy(store.clone(), clock.clone()).await;
        let run = policy
            .begin_unprovisioned("test", &[FAMILY_RSPAN], 0)
            .expect("begin");

        clock.advance(COMPAT_VIEW_HORIZON_NS - 1);
        run.before_put(store.as_ref())
            .await
            .expect("inside the horizon");
        clock.advance(1);
        let err = run
            .before_put(store.as_ref())
            .await
            .expect_err("at the horizon");
        assert!(
            matches!(
                err,
                MaintainError::CompatRefused {
                    refusal: CompatRunRefusal::Compat(CompatRefusal::ViewStale { .. }),
                    ..
                }
            ),
            "{err:?}"
        );
    }

    /// `run` as if its bucket's provisioning record had carried
    /// `bucket_compat_epoch` and the run owed a fence to `fence_epoch`. `begin`
    /// refuses a fenced bucket while the view has seen no record, so a run in
    /// that state is built here to pin `before_put`'s own check.
    fn with_bucket_epochs(
        run: &CompatRun,
        bucket_compat_epoch: u64,
        fence_epoch: Option<u64>,
    ) -> CompatRun {
        let (tenant_hash, signal) = bucket_id();
        CompatRun {
            inner: Arc::new(RunInner {
                policy: run.inner.policy.clone(),
                run: run.inner.run,
                started_unix_ns: run.inner.started_unix_ns,
                versions: run.inner.versions.clone(),
                ceilings: run.inner.ceilings.clone(),
                bucket: run.inner.bucket,
                bucket_compat_epoch,
                bucket_record: run.inner.bucket_record.clone(),
                fence: fence_epoch.map(|compat_epoch| PendingFence {
                    tenant_hash,
                    signal,
                    compat_epoch,
                    raised: AsyncMutex::new(false),
                }),
            }),
        }
    }

    fn assert_view_stale(err: &MaintainError) {
        assert!(
            matches!(
                err,
                MaintainError::CompatRefused {
                    refusal: CompatRunRefusal::Compat(CompatRefusal::ViewStale { .. }),
                    ..
                }
            ),
            "{err:?}"
        );
    }

    /// A view that has never seen a record refuses a PUT past the horizon on
    /// a fenced bucket, whether the fence was on the provisioning record when
    /// the run began or is the one the run owes.
    #[tokio::test]
    async fn a_never_seen_view_refuses_a_fenced_bucket_past_the_horizon() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = Arc::new(MemoryStore::new());
        let clock = ManualClock::at(T0);
        let policy = policy(store.clone(), clock.clone()).await;
        assert!(!policy.view().record_seen());
        let base = policy
            .begin(
                "test",
                &[FAMILY_RSEG],
                Some(bucket_id()),
                Some(&record_at(0)),
                0,
            )
            .expect("begin");
        let recorded = with_bucket_epochs(&base, 2, None);
        let owed = with_bucket_epochs(&base, 0, Some(2));

        clock.advance(COMPAT_VIEW_HORIZON_NS - 1);
        recorded
            .before_put(store.as_ref())
            .await
            .expect("inside the horizon");
        clock.advance(1);
        for run in [&recorded, &owed] {
            let err = run
                .before_put(store.as_ref())
                .await
                .expect_err("fenced, past the horizon");
            assert_view_stale(&err);
        }
    }

    /// A view whose read found no record writes an unfenced bucket inside
    /// the horizon and refuses it past the horizon: only a view that never
    /// read `sys/compat` is exempt.
    #[tokio::test]
    async fn a_view_that_read_no_record_refuses_an_unfenced_bucket_past_the_horizon() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = Arc::new(MemoryStore::new());
        let clock = ManualClock::at(T0);
        let policy = policy(store.clone(), clock.clone()).await;
        let run = policy
            .begin(
                "test",
                &[FAMILY_RSEG],
                Some(bucket_id()),
                Some(&record_at(0)),
                0,
            )
            .expect("begin");

        clock.advance(COMPAT_VIEW_HORIZON_NS - 1);
        run.before_put(store.as_ref())
            .await
            .expect("unfenced, inside the horizon");
        clock.advance(1);
        let err = run
            .before_put(store.as_ref())
            .await
            .expect_err("unfenced, past the horizon");
        assert_view_stale(&err);
    }

    /// A view that has seen a record refuses past the horizon on a fenced
    /// and an unfenced bucket alike.
    #[tokio::test]
    async fn a_seen_view_refuses_past_the_horizon_fenced_or_not() {
        let _serial = crate::test_serial::COUNTER_SERIAL.lock().await;
        let store = Arc::new(MemoryStore::new());
        let clock = ManualClock::at(T0);
        let rseg = u32::from(ravel_segment::SegmentVersion::CURRENT.number());
        write_compat(store.as_ref(), vec![family(FAMILY_RSEG, rseg)], HOUR_NS).await;
        let policy = policy(store.clone(), clock.clone()).await;
        let unfenced = policy
            .begin(
                "test",
                &[FAMILY_RSEG],
                Some(bucket_id()),
                Some(&record_at(0)),
                0,
            )
            .expect("begin unfenced");
        let fenced = policy
            .begin(
                "test",
                &[FAMILY_RSEG],
                Some(bucket_id()),
                Some(&record_at(2)),
                0,
            )
            .expect("begin fenced");

        clock.advance(COMPAT_VIEW_HORIZON_NS);
        for run in [&unfenced, &fenced] {
            let err = run
                .before_put(store.as_ref())
                .await
                .expect_err("seen, past the horizon");
            assert_view_stale(&err);
        }
    }

    /// `before_record_put` abandons once `P` has passed since the run start.
    #[tokio::test]
    async fn before_record_put_abandons_once_p_has_passed() {
        let store = Arc::new(MemoryStore::new());
        let clock = ManualClock::at(T0);
        write_compat(
            store.as_ref(),
            vec![family(FAMILY_RSPAN, 5)],
            60_000_000_000,
        )
        .await;
        let policy = policy(store, clock.clone()).await;
        let run = policy
            .begin_unprovisioned("test", &[FAMILY_RSPAN], 0)
            .expect("begin");

        clock.advance(59_999_999_999);
        run.before_record_put().expect("inside P");
        clock.advance(1);
        let err = run.before_record_put().expect_err("at P");
        assert!(
            matches!(
                err,
                MaintainError::CompatRefused {
                    refusal: CompatRunRefusal::PublishLifetimeExpired {
                        elapsed_ns: 60_000_000_000,
                        lifetime_ns: 60_000_000_000,
                    },
                    ..
                }
            ),
            "{err:?}"
        );
    }

    /// An outer run handed down for one bucket is reused there without a
    /// provisioning read, and refused with a typed error for any other bucket.
    #[tokio::test]
    async fn an_outer_run_is_refused_for_another_bucket() {
        let store = Arc::new(MemoryStore::new());
        let rseg = u32::from(ravel_segment::SegmentVersion::CURRENT.number());
        write_compat(store.as_ref(), vec![family(FAMILY_RSEG, rseg)], HOUR_NS).await;
        let policy = policy(store.clone(), ManualClock::at(T0)).await;
        let outer = policy
            .begin(
                "migration",
                &[FAMILY_RSEG],
                Some(bucket_id()),
                Some(&record_at(0)),
                0,
            )
            .expect("begin");
        let ledger = crate::request_ledger::RequestLedger::new();
        let config = CompactorConfig {
            compat_policy: Some(policy),
            compat_run: Some(outer),
            request_ledger: Some(ledger.clone()),
            ..CompactorConfig::default()
        };
        let (tenant_hash, signal) = bucket_id();

        let same = begin_bucket_run(
            store.as_ref(),
            &config,
            &Bucket::new(tenant_hash, signal, 0, 1),
            "compaction",
            &[FAMILY_RSEG],
        )
        .await
        .expect("same bucket");
        assert_eq!(
            same.and_then(|run| run.version(FAMILY_RSEG)),
            Some(u16::try_from(rseg).expect("u16"))
        );
        let err = begin_bucket_run(
            store.as_ref(),
            &config,
            &Bucket::new(TenantHash([4; 16]), signal, 0, 1),
            "compaction",
            &[FAMILY_RSEG],
        )
        .await
        .expect_err("another bucket");

        assert!(
            matches!(
                &err,
                MaintainError::CompatRunBucketMismatch {
                    run: "compaction",
                    bucket,
                    run_bucket,
                } if bucket.starts_with(&TenantHash([4; 16]).to_hex())
                    && run_bucket.starts_with(&tenant_hash.to_hex())
            ),
            "{err:?}"
        );
        assert_eq!(
            ledger.report().floor_read.requests,
            0,
            "no provisioning read"
        );
    }
}
