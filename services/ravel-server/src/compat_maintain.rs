//! The `sys/compat` maintenance units of the maintenance loop (`--mode
//! maintain`, and `--mode all` without `--disable-maintenance`; ADR-4233
//! decisions 6 and 7).
//!
//! One task, spawned beside the maintenance supervisor when the process has a
//! deployment key, ticks every [`CompatMaintainConfig::interval`] and runs:
//!
//! - **The late-write pass**, once a day per certified class-A family
//!   (`rseg`, `rlog`, `rspan`): [`ravel_maintain::late_write_pass`], owned by
//!   one live maintain process per family through the unit key
//!   `compat-late-write/<family>`. It is due when the family's watermark is
//!   [`LATE_WRITE_PASS_PERIOD_NS`] old, or not yet past the certificate's
//!   `certified_unix_ns` (a certificate no pass has verified). The pass's CAS
//!   makes a concurrent pass from another owner harmless.
//! - **Certify finalization**, after the pass on an uncontradicted family: a
//!   [`ravel_maintain::certify`] call at the certificate's own version. A
//!   certificate whose floor raises wait on a pass reports
//!   [`CertifyReport::FinalizationPending`] until the watermark passes
//!   `certified_unix_ns`, and the first call after that finishes the raises.
//!   With no pending raises it is refused as already certified before any
//!   write, and [`PROBE_TIMINGS`] keep its time gate shut, so it never starts a
//!   census.
//! - **Background migrate**, with `--background-migrate`:
//!   [`ravel_maintain::background_migrate_unit`] for every discovered tenant
//!   and provisioned signal this process owns the fold unit of, under
//!   [`BACKGROUND_MIGRATE_BUDGET`].
//!
//! Each tick's outcome is a [`CompatMaintainReport`], logged per family and
//! per walked bucket. The watermark, `contradicted` and finalization-pending
//! state also render on `/metrics` from the process's `sys/compat` view
//! ([`crate::metrics::CompatSnapshot`]).

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::FutureExt;
use ravel_catalog::compat::{
    CompatKeys, CompatView, FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN,
    certificate_finalization_pending, finalization_pending, read_compat,
};
use ravel_catalog::provisioning_key;
use ravel_maintain::compat_policy::part_family;
use ravel_maintain::worker_set::owns;
use ravel_maintain::{
    BackgroundMigrateOutcome, CertifyRefusal, CertifyReport, CertifyTimings, Clock,
    CompactorConfig, HeldClaims, LateWriteReport, MigrateBudget, WorkerSet,
    background_migrate_unit, certify, late_write_pass,
};
use ravel_object_store::{ForTask, ObjectStoreBackend, StoreError, StoreTask};
use ravel_types::{Signal, TenantHash};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::cluster::Membership;
use crate::fold::FOLD_UNIT_SHARD;
use crate::tenant_discovery::discover_and_restrict_by_lifecycle;

/// The class-A families the late-write pass covers.
pub const CERTIFIED_FAMILIES: [&str; 3] = [FAMILY_RSEG, FAMILY_RLOG, FAMILY_RSPAN];

/// How often a family's late-write pass is due: once a day.
pub const LATE_WRITE_PASS_PERIOD_NS: i64 = 24 * 3_600 * 1_000_000_000;

/// Default tick of the compat maintenance task.
pub const DEFAULT_COMPAT_MAINTAIN_INTERVAL: Duration = Duration::from_secs(3_600);

/// L0 records one background migrate unit rewrites per `(tenant, signal)` per
/// tick before it yields; the cursor resumes the walk next tick.
pub const BACKGROUND_MIGRATE_BUDGET: MigrateBudget = MigrateBudget {
    max_records: 10_000,
};

/// The signals with a provisioning record, so a format floor the background
/// unit can rest on. Alerts and audit have none.
const MIGRATE_SIGNALS: [Signal; 3] = [Signal::Metrics, Signal::Logs, Signal::Spans];

/// Timings for the finalization call. Its pending-raises and already-certified
/// paths read none of them; a `t_req_ns` this large holds the time gate shut,
/// so a call that finds the certificate contradicted after the pass read it
/// is refused before writing a census cursor.
pub const PROBE_TIMINGS: CertifyTimings = CertifyTimings {
    t_req_ns: i64::MAX / 4,
    max_flush_lifetime_ns: 0,
    clock_skew_allowance_ns: 0,
};

/// The compat maintenance knobs inside
/// [`crate::maintain::MaintenanceTaskConfig`].
#[derive(Clone)]
pub struct CompatMaintainConfig {
    /// Pause between ticks.
    pub interval: Duration,
    /// `Some` with `--background-migrate`: the budget of each background
    /// migrate unit.
    pub background_migrate: Option<MigrateBudget>,
    /// The `sys/compat` MAC keys, derived from the deployment key. `None`
    /// spawns no task: an unkeyed process installs no compat policy.
    pub keys: Option<CompatKeys>,
}

impl std::fmt::Debug for CompatMaintainConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompatMaintainConfig")
            .field("interval", &self.interval)
            .field("background_migrate", &self.background_migrate)
            .field("keys", &self.keys.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl Default for CompatMaintainConfig {
    fn default() -> Self {
        CompatMaintainConfig {
            interval: DEFAULT_COMPAT_MAINTAIN_INTERVAL,
            background_migrate: None,
            keys: None,
        }
    }
}

/// Everything one tick needs.
#[derive(Clone)]
pub struct CompatMaintainContext {
    pub store: Arc<dyn ObjectStoreBackend>,
    pub keys: CompatKeys,
    /// Refreshed after a tick that wrote `sys/compat`, so `/metrics` and the
    /// maintenance writers see the new watermark without waiting a refresh
    /// interval.
    pub view: CompatView,
    /// The maintenance compactor configuration, compat policy included.
    pub compactor: Arc<CompactorConfig>,
    pub worker: Arc<WorkerSet>,
    /// The process id background migrate takes bucket claims as, drawn once
    /// per process start. It differs from `worker`'s, which the maintenance
    /// tick claims as, so the walk stands down for a bucket the concurrently
    /// running tick holds rather than reclaiming it as its own.
    pub migrate_claim_process_id: Uuid,
    /// The process's table of held claims, which the walk's claims join.
    pub held_claims: HeldClaims,
    pub clock: Arc<dyn Clock>,
    pub shard_count: u32,
    pub fallback_allow: Option<Vec<TenantHash>>,
    pub background_migrate: Option<MigrateBudget>,
    pub interval: Duration,
}

/// What one tick did.
#[derive(Debug, Default)]
pub struct CompatMaintainReport {
    /// Why the tick read no family, when it read none.
    pub compat_read_error: Option<String>,
    /// One entry per certified class-A family this process owns.
    pub families: Vec<FamilyUnitReport>,
    /// One entry per `(tenant, signal)` background migrate unit run.
    pub migrate: Vec<MigrateUnitReport>,
    /// Why background migrate ran no unit this tick, when tenant discovery
    /// or the walk's task failed.
    pub migrate_error: Option<String>,
}

/// One family's late-write pass and finalization this tick.
#[derive(Debug)]
pub struct FamilyUnitReport {
    pub family: &'static str,
    pub late_write: LateWriteStep,
    pub finalize: FinalizeStep,
    /// The family's state after both steps, as this tick last read or wrote
    /// it.
    pub state: CertificateState,
}

/// The late-write pass step.
#[derive(Debug)]
pub enum LateWriteStep {
    /// The watermark is past the certificate and younger than a day.
    NotDue,
    Ran(LateWriteReport),
    Failed(String),
}

/// The certify finalization step.
#[derive(Debug)]
pub enum FinalizeStep {
    /// The family is contradicted: nothing to finalize, and a certify call
    /// would start a census.
    Contradicted,
    /// The certificate changed while this tick's late-write pass ran, so the
    /// version this tick read is stale; the next tick finalizes the new one.
    CertificateReplaced,
    Ran(CertifyReport),
    Failed(String),
}

/// A family's certificate state, from its `sys/compat` entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CertificateState {
    pub certificate_version: u32,
    pub certified_unix_ns: i64,
    pub watermark_unix_ns: i64,
    pub contradicted: bool,
    /// Uncontradicted, with the watermark not yet past `certified_unix_ns`:
    /// the state in which `certify` reports
    /// [`CertifyReport::FinalizationPending`] and the floor raises wait on a
    /// late-write pass.
    pub finalization_pending: bool,
}

impl CertificateState {
    /// The state of `entry`, or `None` when it carries no certificate.
    pub fn of(entry: &ravel_proto::sys::v1::CompatFamily) -> Option<CertificateState> {
        let certificate = entry.certificate.as_ref()?;
        let watermark_unix_ns = entry.late_writes_verified_through_unix_ns;
        Some(CertificateState {
            certificate_version: certificate.version,
            certified_unix_ns: certificate.certified_unix_ns,
            watermark_unix_ns,
            contradicted: entry.contradicted,
            finalization_pending: finalization_pending(entry),
        })
    }

    fn late_write_pass_due(&self, now_unix_ns: i64) -> bool {
        self.watermark_unix_ns <= self.certified_unix_ns
            || now_unix_ns.saturating_sub(self.watermark_unix_ns) >= LATE_WRITE_PASS_PERIOD_NS
    }
}

/// One background migrate unit's outcome.
#[derive(Debug)]
pub struct MigrateUnitReport {
    pub tenant: TenantHash,
    pub signal: Signal,
    pub family: &'static str,
    pub outcome: Result<BackgroundMigrateOutcome, String>,
}

/// The unit key whose owner runs `family`'s late-write pass.
pub fn late_write_unit_key(family: &str) -> String {
    format!("compat-late-write/{family}")
}

/// Run one tick against `live_set`.
pub async fn run_tick(ctx: &CompatMaintainContext, live_set: &[Uuid]) -> CompatMaintainReport {
    let mut report = CompatMaintainReport::default();
    let process_id = ctx.worker.process_id();
    let mut wrote = false;

    let control = ctx.store.for_task(StoreTask::Control);
    match read_compat(control.as_ref(), &ctx.keys).await {
        Ok(Some((record, _))) => {
            for family in CERTIFIED_FAMILIES {
                let Some(entry) = record.families.iter().find(|entry| entry.family == family)
                else {
                    continue;
                };
                let Some(state) = CertificateState::of(entry) else {
                    continue;
                };
                if !owns(late_write_unit_key(family).as_bytes(), process_id, live_set) {
                    continue;
                }
                let unit = run_family(ctx, family, state).await;
                wrote |= matches!(&unit.late_write, LateWriteStep::Ran(pass) if pass.certified)
                    || matches!(
                        &unit.finalize,
                        FinalizeStep::Ran(CertifyReport::Certified { .. })
                    );
                report.families.push(unit);
            }
        }
        Ok(None) => {}
        Err(err) => report.compat_read_error = Some(err.to_string()),
    }
    if wrote {
        crate::compat::refresh_once(&ctx.view).await;
    }

    if let Some(budget) = ctx.background_migrate {
        run_background_migrate(ctx, live_set, budget, &mut report).await;
    }
    report
}

/// One family's late-write pass and finalization.
///
/// Each takes one store for its `sys/` records and for the tenants' objects,
/// so the `sys/` calls count under the maintenance task too
/// (docs/object-store-contract.md, "Instrumentation decorator").
async fn run_family(
    ctx: &CompatMaintainContext,
    family: &'static str,
    before: CertificateState,
) -> FamilyUnitReport {
    let now = ctx.clock.now_ns();
    let mut state = before;
    let late_write = if before.late_write_pass_due(now) {
        match late_write_pass(
            ctx.store.as_ref(),
            &ctx.keys,
            now,
            family,
            ctx.compactor.clock_skew_allowance_ns,
        )
        .boxed()
        .await
        {
            Ok(pass) => {
                if pass.certified && !pass.certificate_replaced {
                    state.watermark_unix_ns = state.watermark_unix_ns.max(pass.watermark_unix_ns);
                    state.contradicted |= !pass.late_writes.is_empty();
                }
                LateWriteStep::Ran(pass)
            }
            Err(err) => LateWriteStep::Failed(err.to_string()),
        }
    } else {
        LateWriteStep::NotDue
    };

    let finalize = if state.contradicted {
        FinalizeStep::Contradicted
    } else if matches!(&late_write, LateWriteStep::Ran(pass) if pass.certificate_replaced) {
        FinalizeStep::CertificateReplaced
    } else {
        match certify(
            ctx.store.as_ref(),
            &ctx.keys,
            ctx.clock.now_ns(),
            family,
            state.certificate_version,
            PROBE_TIMINGS,
            Some(0),
        )
        .boxed()
        .await
        {
            Ok(outcome) => FinalizeStep::Ran(outcome),
            Err(err) => FinalizeStep::Failed(err.to_string()),
        }
    };
    state.finalization_pending = match &finalize {
        FinalizeStep::Contradicted => false,
        FinalizeStep::Ran(CertifyReport::FinalizationPending { .. }) => true,
        FinalizeStep::Ran(CertifyReport::Certified { .. }) => false,
        _ => certificate_finalization_pending(
            state.contradicted,
            state.watermark_unix_ns,
            state.certified_unix_ns,
        ),
    };
    FamilyUnitReport {
        family,
        late_write,
        finalize,
        state,
    }
}

async fn run_background_migrate(
    ctx: &CompatMaintainContext,
    live_set: &[Uuid],
    budget: MigrateBudget,
    report: &mut CompatMaintainReport,
) {
    let tenants =
        match discover_and_restrict_by_lifecycle(ctx.store.as_ref(), ctx.fallback_allow.as_deref())
            .await
        {
            Ok(outcome) => outcome.maintained,
            Err(err) => {
                report.migrate_error = Some(format!("tenant discovery failed: {err}"));
                return;
            }
        };
    let mut units = Vec::new();
    for tenant in tenants {
        for signal in MIGRATE_SIGNALS {
            let Some(family) = part_family(signal) else {
                continue;
            };
            if !ctx
                .worker
                .owns_unit(live_set, &tenant, signal, FOLD_UNIT_SHARD)
            {
                continue;
            }
            // A signal the tenant never provisioned has no floor to raise; any
            // other HEAD failure is left to the unit, which reports it.
            if let Err(StoreError::NotFound) =
                ctx.store.head(&provisioning_key(&tenant, signal)).await
            {
                continue;
            }
            units.push((tenant, signal, family));
        }
    }
    if units.is_empty() {
        return;
    }
    // The walk's re-encode path builds futures rustc cannot prove `Send` for
    // every lifetime, so it cannot run on a spawned task; it runs to
    // completion on a blocking thread driven by this runtime instead.
    let job = ctx.clone();
    // The walk's migrations publish into buckets the maintenance tick compacts
    // and rewrites for erasure, so they take the same bucket claim on the same
    // clock, under this walk's own process id. A participant already in the
    // configuration is dropped first, so the walk never claims under the
    // tick's.
    let unclaimed = CompactorConfig {
        claim_participant: None,
        ..CompactorConfig::clone(&ctx.compactor)
    };
    let compactor = crate::maintain::claiming(
        &unclaimed,
        ctx.migrate_claim_process_id,
        ctx.clock.clone(),
        &ctx.held_claims,
    )
    .into_owned();
    let runtime = tokio::runtime::Handle::current();
    // Dropping this tick (at shutdown) does not stop the blocking thread, so
    // the guard tells the walk to stop before its next unit.
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel_on_drop = CancelOnDrop(cancelled.clone());
    let walked = tokio::task::spawn_blocking(move || {
        runtime.block_on(walk_units(&job, &compactor, units, budget, &cancelled))
    })
    .await;
    match walked {
        Ok(reports) => report.migrate = reports,
        Err(err) => report.migrate_error = Some(format!("the walk task failed: {err}")),
    }
}

/// Sets its flag when dropped.
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Run `units` in order, stopping before the next unit once `cancelled` is
/// set. A unit already running finishes; its cursor resumes the walk later.
async fn walk_units(
    ctx: &CompatMaintainContext,
    compactor: &CompactorConfig,
    units: Vec<(TenantHash, Signal, &'static str)>,
    budget: MigrateBudget,
    cancelled: &AtomicBool,
) -> Vec<MigrateUnitReport> {
    let mut reports = Vec::with_capacity(units.len());
    for (tenant, signal, family) in units {
        if cancelled.load(Ordering::Relaxed) {
            break;
        }
        let outcome = background_migrate_unit(
            ctx.store.as_ref(),
            ctx.clock.as_ref(),
            compactor,
            tenant,
            signal,
            family,
            ctx.shard_count,
            budget,
        )
        .await
        .map_err(|err| err.to_string());
        reports.push(MigrateUnitReport {
            tenant,
            signal,
            family,
            outcome,
        });
    }
    reports
}

/// Log `report`: one line per family and per background migrate unit that did
/// something.
pub fn log_report(report: &CompatMaintainReport) {
    if let Some(err) = &report.compat_read_error {
        tracing::warn!(error = %err, "compat maintenance: could not read sys/compat; retried next tick");
    }
    for unit in &report.families {
        let family = unit.family;
        let state = unit.state;
        match &unit.late_write {
            LateWriteStep::NotDue => {}
            LateWriteStep::Ran(pass) if !pass.late_writes.is_empty() => {
                let first: Vec<&str> = pass
                    .late_writes
                    .iter()
                    .take(5)
                    .map(|late| late.record_key.as_str())
                    .collect();
                tracing::error!(
                    family,
                    late_writes = pass.late_writes.len(),
                    first = ?first,
                    certified_version = state.certificate_version,
                    "compat maintenance: the late-write pass found records below the certified \
                     version; the certificate is contradicted (ADR-4233 decision 7). Roll back \
                     to the release that reads both versions, migrate, and re-certify"
                );
            }
            LateWriteStep::Ran(pass) => tracing::info!(
                family,
                examined = pass.examined,
                watermark_unix_ns = pass.watermark_unix_ns,
                certificate_replaced = pass.certificate_replaced,
                "compat maintenance: late-write pass complete"
            ),
            LateWriteStep::Failed(err) => tracing::warn!(
                family,
                error = %err,
                "compat maintenance: late-write pass failed; retried next tick"
            ),
        }
        match &unit.finalize {
            FinalizeStep::Contradicted | FinalizeStep::CertificateReplaced => {}
            FinalizeStep::Ran(CertifyReport::Certified { version, .. }) => tracing::info!(
                family,
                version,
                "compat maintenance: certify finalization finished the certificate's floor raises"
            ),
            FinalizeStep::Ran(CertifyReport::FinalizationPending {
                version,
                certified_unix_ns,
                watermark_unix_ns,
            }) => tracing::info!(
                family,
                version,
                certified_unix_ns,
                watermark_unix_ns,
                "compat maintenance: certify finalization pending a late-write pass past the \
                 certificate"
            ),
            FinalizeStep::Ran(CertifyReport::Refused(CertifyRefusal::AlreadyCertified {
                ..
            })) => {}
            FinalizeStep::Ran(other) => tracing::warn!(
                family,
                outcome = ?other,
                "compat maintenance: unexpected certify finalization outcome"
            ),
            FinalizeStep::Failed(err) => tracing::warn!(
                family,
                error = %err,
                "compat maintenance: certify finalization failed; retried next tick"
            ),
        }
        tracing::debug!(
            family,
            certificate_version = state.certificate_version,
            watermark_unix_ns = state.watermark_unix_ns,
            contradicted = state.contradicted,
            finalization_pending = state.finalization_pending,
            "compat maintenance: family state"
        );
    }
    if let Some(err) = &report.migrate_error {
        tracing::warn!(error = %err, "background migrate: no unit ran this tick; retried next tick");
    }
    for unit in &report.migrate {
        let tenant = unit.tenant.to_hex();
        let signal = unit.signal.key_prefix();
        match &unit.outcome {
            Ok(BackgroundMigrateOutcome::NoPolicy | BackgroundMigrateOutcome::UpToDate { .. }) => {}
            Ok(BackgroundMigrateOutcome::DrainedUnderContradiction {
                active_version,
                floor,
            }) => tracing::debug!(
                tenant,
                signal,
                family = unit.family,
                active_version,
                floor,
                "background migrate: contradicted family already walked clean under this \
                 certificate and watermark; skipped"
            ),
            Ok(BackgroundMigrateOutcome::Walked {
                active_version,
                report,
                held,
            }) => {
                if held.is_empty() {
                    tracing::info!(
                        tenant,
                        signal,
                        family = unit.family,
                        active_version,
                        buckets_examined = report.buckets_examined,
                        buckets_migrated = report.buckets_migrated,
                        records_migrated = report.records_migrated,
                        "background migrate: walked toward the active version"
                    );
                } else {
                    tracing::warn!(
                        tenant,
                        signal,
                        family = unit.family,
                        active_version,
                        buckets_migrated = report.buckets_migrated,
                        held = held.len(),
                        holds = ?held,
                        "background migrate: walked with held buckets; the floor stays unraised"
                    );
                }
            }
            Ok(BackgroundMigrateOutcome::Refused { refusal }) => tracing::warn!(
                tenant,
                signal,
                family = unit.family,
                reason = refusal.reason(),
                "background migrate: refused by the compat policy"
            ),
            Err(err) => tracing::warn!(
                tenant,
                signal,
                family = unit.family,
                error = %err,
                "background migrate: unit failed; retried next tick"
            ),
        }
    }
}

/// Spawn the tick loop. It waits for the live set to admit this process, so
/// the first tick can own units, then ticks every `ctx.interval` until
/// `shutdown`.
pub fn spawn(
    ctx: CompatMaintainContext,
    mut live_rx: watch::Receiver<Membership>,
    mut shutdown: oneshot::Receiver<()>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let process_id = ctx.worker.process_id();
        tokio::select! {
            _ = &mut shutdown => return,
            admitted = live_rx.wait_for(|set| set.live.contains(&process_id)) => {
                if admitted.is_err() {
                    return;
                }
            }
        }
        let mut ticker = tokio::time::interval(ctx.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = &mut shutdown => return,
                _ = ticker.tick() => {}
            }
            let live_set = live_rx.borrow_and_update().live.clone();
            let tick = AssertUnwindSafe(run_tick(&ctx, &live_set)).catch_unwind();
            tokio::select! {
                _ = &mut shutdown => return,
                outcome = tick => match outcome {
                    Ok(report) => log_report(&report),
                    Err(_) => tracing::error!(
                        "compat maintenance: a tick panicked; the next tick runs on schedule"
                    ),
                },
            }
        }
    })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_catalog::compat::{COMPAT_FORMAT_VERSION, CompatClock, create_compat};
    use ravel_catalog::{
        AbsentPolicy, current_floor_from_store, provisioning_key, raise_compat_fence,
        validate_or_adopt,
    };
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_maintain::FixedClock;
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{GetRange, PutOptions};
    use ravel_proto::sys::v1 as sysproto;

    use super::*;

    const HOUR: i64 = 3_600_000_000_000;
    const ACTIVATED: i64 = 1_000;
    /// Far enough past `ACTIVATED` to clear certify's activation and `G_pre`
    /// terms.
    const NOW1: i64 = 400_000 * HOUR;
    /// The RSEG writer's version.
    const V_SEG: u32 = 7;
    const CERTIFY_CURSOR: &str = "sys/maintain/certify/rseg/cursor";

    fn ckeys() -> CompatKeys {
        CompatKeys::from_file_keys(&[[7; 32]]).expect("one key")
    }

    fn tenant() -> TenantHash {
        TenantHash([5; 16])
    }

    struct ViewClock(FixedClock);

    impl CompatClock for ViewClock {
        fn now_unix_ns(&self) -> i64 {
            self.0.now_ns()
        }
    }

    fn timings() -> CertifyTimings {
        CertifyTimings {
            t_req_ns: 30 * 1_000_000_000,
            max_flush_lifetime_ns: HOUR,
            clock_skew_allowance_ns: CompactorConfig::default().clock_skew_allowance_ns,
        }
    }

    fn context(store: Arc<MemoryStore>, clock: &FixedClock) -> CompatMaintainContext {
        let store: Arc<dyn ObjectStoreBackend> = store;
        CompatMaintainContext {
            store: store.clone(),
            keys: ckeys(),
            view: CompatView::new(store, ckeys(), Arc::new(ViewClock(clock.clone()))),
            compactor: Arc::new(CompactorConfig::default()),
            worker: Arc::new(WorkerSet::new(0, Duration::from_secs(60), 3, 1)),
            migrate_claim_process_id: Uuid::from_u128(0x3164_4448),
            held_claims: HeldClaims::new(),
            clock: Arc::new(clock.clone()),
            shard_count: 1,
            fallback_allow: None,
            background_migrate: None,
            interval: DEFAULT_COMPAT_MAINTAIN_INTERVAL,
        }
    }

    /// `sys/compat` with `rseg` active at `V_SEG` since `ACTIVATED`, its fence
    /// walk complete and `P` one hour, and a fenced one-shard metrics tenant.
    async fn seed_rseg(store: &MemoryStore) {
        create_compat(
            store,
            &ckeys(),
            sysproto::CompatRecord {
                format_version: COMPAT_FORMAT_VERSION,
                baseline_release_major: 0,
                baseline_release_minor: 34,
                families: vec![sysproto::CompatFamily {
                    family: FAMILY_RSEG.to_string(),
                    active_write_version: V_SEG,
                    activated_epoch: 1,
                    activated_unix_ns: ACTIVATED,
                    activated_by: "test".to_string(),
                    certificate: None,
                    fence_complete_unix_ns: ACTIVATED,
                    late_writes_verified_through_unix_ns: 0,
                    contradicted: false,
                }],
                compat_epoch: 1,
                max_publish_lifetime_ns: HOUR,
                adopted: Vec::new(),
                mac: Vec::new(),
            },
        )
        .await
        .expect("create sys/compat");
        validate_or_adopt(
            store,
            &tenant(),
            Signal::Metrics,
            1,
            ACTIVATED,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("provision");
        raise_compat_fence(store, &tenant(), Signal::Metrics, 1, ACTIVATED)
            .await
            .expect("fence");
    }

    /// Certify `rseg` at `NOW1` with the provisioning-record PUT faulted, so
    /// the certificate CAS lands and its floor raise does not: the state a
    /// crashed certify leaves, which only a late-write pass can finalize.
    async fn certify_unfinalized(store: &Arc<MemoryStore>) {
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Permanent("put down".to_string()))
                .with_key_contains(provisioning_key(&tenant(), Signal::Metrics)),
        );
        let faulted = FaultStore::new(store.clone(), plan);
        let result = certify(
            &faulted,
            &ckeys(),
            NOW1,
            FAMILY_RSEG,
            V_SEG,
            timings(),
            None,
        )
        .await;
        assert!(result.is_err(), "{result:?}");
        assert_eq!(faulted.fault_count(Op::Put, FaultKind::Permanent), 1);
        let entry = rseg_entry(store.as_ref()).await;
        let certificate = entry.certificate.expect("the CAS landed");
        assert_eq!(certificate.certified_unix_ns, NOW1);
        assert!(entry.late_writes_verified_through_unix_ns <= NOW1);
        assert_eq!(floor(store.as_ref()).await, None);
        assert!(cursor_present(store.as_ref()).await);
    }

    async fn rseg_entry(store: &dyn ObjectStoreBackend) -> sysproto::CompatFamily {
        read_compat(store, &ckeys())
            .await
            .expect("read")
            .expect("present")
            .0
            .families
            .into_iter()
            .find(|f| f.family == FAMILY_RSEG)
            .expect("rseg entry")
    }

    async fn floor(store: &dyn ObjectStoreBackend) -> Option<u32> {
        current_floor_from_store(store, &tenant(), Signal::Metrics, FAMILY_RSEG)
            .await
            .expect("floor")
    }

    async fn cursor_present(store: &dyn ObjectStoreBackend) -> bool {
        store.get(CERTIFY_CURSOR, GetRange::Full).await.is_ok()
    }

    /// A metrics commit record stamped `stamp`, landed at `modified_ns`.
    async fn seed_commit(store: &MemoryStore, stamp: u32, modified_ns: i64) -> String {
        store.set_clock_ms(u64::try_from(modified_ns / 1_000_000).expect("ms"));
        let ts_ns = NOW1;
        let commit = record::build(NewCommitRecord {
            tenant_hash: tenant(),
            signal: Signal::Metrics,
            shard: 0,
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            object_size: 1,
            content_hash: [1; 32],
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: ts_ns,
            max_event_ts_ns: ts_ns,
            min_ingest_ts_ns: ts_ns,
            max_ingest_ts_ns: ts_ns,
            segment_format_version: stamp,
            created_unix_ns: ts_ns,
            ingest_hour_bucket: u32::try_from(ts_ns.div_euclid(HOUR)).expect("hour"),
        })
        .expect("build commit");
        let key = ravel_commit::keys::commit_key_for_record(&commit).expect("commit key");
        store
            .put(&key, record::encode(&commit), PutOptions::default())
            .await
            .expect("put commit");
        key
    }

    fn only_family(report: &CompatMaintainReport) -> &FamilyUnitReport {
        assert_eq!(report.families.len(), 1, "{report:?}");
        &report.families[0]
    }

    /// ACCEPTANCE: one tick of the unit runs the late-write pass on a
    /// certificate whose floor raises a crashed certify left pending, and then
    /// finishes those raises, so the floor reaches the certified version
    /// without an operator re-running certify.
    ///
    /// DISTINGUISHING, wrong implementations this rules out:
    ///  1. a unit that runs the late-write pass and never calls certify leaves
    ///     the floor unraised: the `Some(V_SEG)` floor assertion fails.
    ///  2. a unit that calls certify before the pass gets `FinalizationPending`
    ///     (the watermark is not yet past the certificate) and raises nothing
    ///     this tick: the `Certified` and floor assertions fail.
    ///  3. a unit that does not refresh the process's view leaves `/metrics`
    ///     reporting the finalization as pending: the view assertion fails.
    #[tokio::test]
    async fn a_tick_runs_the_late_write_pass_then_finishes_pending_floor_raises() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        certify_unfinalized(&store).await;
        let clock = FixedClock::new(NOW1 + 2 * HOUR);
        let ctx = context(store.clone(), &clock);
        crate::compat::refresh_once(&ctx.view).await;
        let pending = CertificateState::of(&ctx.view.last_record().expect("read").families[0])
            .expect("certified");
        assert!(pending.finalization_pending, "{pending:?}");

        let report = run_tick(&ctx, &[ctx.worker.process_id()]).await;

        let unit = only_family(&report);
        assert_eq!(unit.family, FAMILY_RSEG);
        match &unit.late_write {
            LateWriteStep::Ran(pass) => {
                assert!(pass.late_writes.is_empty(), "{pass:?}");
                assert_eq!(pass.watermark_unix_ns, NOW1 + 2 * HOUR);
            }
            other => panic!("the pass is due on an unverified certificate: {other:?}"),
        }
        assert!(
            matches!(
                unit.finalize,
                FinalizeStep::Ran(CertifyReport::Certified { version: V_SEG, .. })
            ),
            "{:?}",
            unit.finalize
        );
        assert_eq!(
            unit.state,
            CertificateState {
                certificate_version: V_SEG,
                certified_unix_ns: NOW1,
                watermark_unix_ns: NOW1 + 2 * HOUR,
                contradicted: false,
                finalization_pending: false,
            }
        );
        assert_eq!(floor(store.as_ref()).await, Some(V_SEG));
        assert!(!cursor_present(store.as_ref()).await);
        let viewed = CertificateState::of(&ctx.view.last_record().expect("read").families[0])
            .expect("certified");
        assert_eq!(
            viewed, unit.state,
            "the view was refreshed after the writes"
        );
    }

    /// The pass runs once a day: a tick inside a day of the last pass leaves
    /// the watermark alone, and the first tick a day after it advances it.
    /// The finalization call that follows a finished certificate is refused
    /// as already certified and writes nothing.
    ///
    /// DISTINGUISHING: a unit that runs the pass every tick advances the
    /// watermark at `+1h`; a unit gated on `>` a day rather than `>=` skips
    /// the tick exactly a day later.
    #[tokio::test]
    async fn the_late_write_pass_runs_once_a_day() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        certify_unfinalized(&store).await;
        let first = NOW1 + 2 * HOUR;
        let clock = FixedClock::new(first);
        let ctx = context(store.clone(), &clock);
        let live = [ctx.worker.process_id()];
        run_tick(&ctx, &live).await;
        assert_eq!(
            rseg_entry(store.as_ref())
                .await
                .late_writes_verified_through_unix_ns,
            first
        );

        clock.set(first + HOUR);
        let report = run_tick(&ctx, &live).await;
        let unit = only_family(&report);
        assert!(matches!(unit.late_write, LateWriteStep::NotDue), "{unit:?}");
        assert!(
            matches!(
                unit.finalize,
                FinalizeStep::Ran(CertifyReport::Refused(
                    CertifyRefusal::AlreadyCertified { .. }
                ))
            ),
            "{unit:?}"
        );
        assert!(
            !cursor_present(store.as_ref()).await,
            "the probe started no census"
        );
        assert_eq!(
            rseg_entry(store.as_ref())
                .await
                .late_writes_verified_through_unix_ns,
            first
        );

        let day_later = first + LATE_WRITE_PASS_PERIOD_NS;
        clock.set(day_later);
        let report = run_tick(&ctx, &live).await;
        assert!(
            matches!(only_family(&report).late_write, LateWriteStep::Ran(_)),
            "{report:?}"
        );
        assert_eq!(
            rseg_entry(store.as_ref())
                .await
                .late_writes_verified_through_unix_ns,
            day_later
        );
    }

    /// A late write below the certified version contradicts the certificate,
    /// and the unit then skips finalization: the floor stays unraised so
    /// background migrate still rewrites the bucket holding it.
    ///
    /// DISTINGUISHING: a unit that finalizes regardless finishes the raises
    /// the crashed certify left (certify itself drops the finalizing cursor of
    /// a contradicted certificate, so the cursor assertion catches a unit that
    /// calls it at all).
    #[tokio::test]
    async fn a_late_write_contradicts_and_skips_finalization() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        certify_unfinalized(&store).await;
        let late = seed_commit(&store, V_SEG - 1, NOW1 + HOUR).await;
        let clock = FixedClock::new(NOW1 + 2 * HOUR);
        let ctx = context(store.clone(), &clock);

        let report = run_tick(&ctx, &[ctx.worker.process_id()]).await;

        let unit = only_family(&report);
        match &unit.late_write {
            LateWriteStep::Ran(pass) => assert_eq!(
                pass.late_writes,
                vec![ravel_maintain::LateWrite {
                    record_key: late,
                    version: V_SEG - 1,
                }]
            ),
            other => panic!("{other:?}"),
        }
        assert!(
            matches!(unit.finalize, FinalizeStep::Contradicted),
            "{unit:?}"
        );
        assert!(unit.state.contradicted && !unit.state.finalization_pending);
        assert!(rseg_entry(store.as_ref()).await.contradicted);
        assert_eq!(floor(store.as_ref()).await, None);
        assert!(cursor_present(store.as_ref()).await, "no certify call");
    }

    /// A certificate replaced while the tick's late-write pass ran is not
    /// finalized that tick: the version and certification time the tick read
    /// are stale, so the certify call is skipped and the next tick finalizes
    /// the new certificate.
    ///
    /// DISTINGUISHING: a unit that finalizes after a replaced pass calls
    /// certify with the stale version, and its step reports the certify
    /// outcome instead of `CertificateReplaced`; the record's watermark and
    /// `contradicted` flag stay as they were before the tick.
    #[tokio::test]
    async fn a_certificate_replaced_during_the_pass_skips_finalization() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        certify_unfinalized(&store).await;
        let held_key = seed_commit(&store, V_SEG, NOW1 + HOUR).await;
        let before = rseg_entry(store.as_ref()).await;
        let clock = FixedClock::new(NOW1 + 2 * HOUR);
        let faulted = Arc::new(FaultStore::new(store.clone(), FaultPlan::empty()));
        let gate = faulted.hold(Op::Get, Some(held_key), Occurrence::Nth(1));
        let mut ctx = context(store.clone(), &clock);
        ctx.store = faulted.clone();

        let replace = async {
            gate.wait_until_held(1).await;
            ravel_catalog::compat::update_compat(store.as_ref(), &ckeys(), |record| {
                let entry = record
                    .families
                    .iter_mut()
                    .find(|f| f.family == FAMILY_RSEG)
                    .expect("rseg");
                if let Some(certificate) = entry.certificate.as_mut() {
                    certificate.certified_unix_ns += 1;
                }
                Ok(())
            })
            .await
            .expect("replace the certificate");
            for id in gate.held() {
                assert!(gate.release(id));
            }
        };
        let live = [ctx.worker.process_id()];
        let (report, ()) = tokio::join!(run_tick(&ctx, &live), replace);

        let unit = only_family(&report);
        match &unit.late_write {
            LateWriteStep::Ran(pass) => assert!(pass.certificate_replaced, "{pass:?}"),
            other => panic!("{other:?}"),
        }
        assert!(
            matches!(unit.finalize, FinalizeStep::CertificateReplaced),
            "{unit:?}"
        );
        let entry = rseg_entry(store.as_ref()).await;
        assert_eq!(
            entry.certificate.map(|c| c.certified_unix_ns),
            Some(NOW1 + 1)
        );
        assert_eq!(
            entry.late_writes_verified_through_unix_ns,
            before.late_writes_verified_through_unix_ns
        );
        assert_eq!(entry.contradicted, before.contradicted);
        assert_eq!(floor(store.as_ref()).await, None);
        assert!(cursor_present(store.as_ref()).await);
    }

    /// Only the live-set owner of `compat-late-write/rseg` runs the unit.
    #[tokio::test]
    async fn a_process_that_does_not_own_the_family_runs_nothing() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        certify_unfinalized(&store).await;
        let clock = FixedClock::new(NOW1 + 2 * HOUR);
        let ctx = context(store.clone(), &clock);
        let other = Uuid::from_u128(42);
        assert!(!owns(
            late_write_unit_key(FAMILY_RSEG).as_bytes(),
            ctx.worker.process_id(),
            &[other]
        ));

        let report = run_tick(&ctx, &[other]).await;

        assert!(report.families.is_empty(), "{report:?}");
        assert_eq!(
            rseg_entry(store.as_ref())
                .await
                .late_writes_verified_through_unix_ns,
            NOW1
        );
        assert_eq!(floor(store.as_ref()).await, None);
    }

    /// OBSERVABILITY: a maintain scrape renders the watermark in seconds and
    /// the contradicted and finalization-pending flags for each certified
    /// family, from the view, and no other mode renders them.
    #[tokio::test]
    async fn a_maintain_scrape_renders_the_certificate_gauges() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        certify_unfinalized(&store).await;
        let clock = FixedClock::new(NOW1 + 2 * HOUR);
        let ctx = context(store.clone(), &clock);
        crate::compat::refresh_once(&ctx.view).await;
        let render = |mode| {
            let mut body = String::new();
            crate::metrics::render_compat_family(
                &mut body,
                mode,
                mode == crate::config::Mode::Maintain,
                &crate::metrics::CompatSnapshot::of(&ctx.view, clock.now_ns()),
            );
            body
        };
        let sample = |body: &str, name: &str| -> Vec<String> {
            body.lines()
                .filter(|line| line.starts_with(&format!("{name}{{")))
                .map(str::to_string)
                .collect()
        };
        let certified_seconds = NOW1 / 1_000_000_000;

        let body = render(crate::config::Mode::Maintain);
        assert_eq!(
            sample(&body, "ravel_compat_late_write_watermark_seconds"),
            vec![format!(
                "ravel_compat_late_write_watermark_seconds{{mode=\"maintain\",family=\"rseg\"}} {certified_seconds}"
            )]
        );
        assert_eq!(
            sample(&body, "ravel_compat_late_write_watermark_age_seconds"),
            vec![
                "ravel_compat_late_write_watermark_age_seconds{mode=\"maintain\",family=\"rseg\"} 7200"
                    .to_string()
            ]
        );
        assert_eq!(
            sample(&body, "ravel_compat_certificate_contradicted"),
            vec!["ravel_compat_certificate_contradicted{mode=\"maintain\",family=\"rseg\"} 0"]
        );
        assert_eq!(
            sample(&body, "ravel_compat_certify_finalization_pending"),
            vec!["ravel_compat_certify_finalization_pending{mode=\"maintain\",family=\"rseg\"} 1"]
        );

        seed_commit(&store, V_SEG - 1, NOW1 + HOUR).await;
        run_tick(&ctx, &[ctx.worker.process_id()]).await;
        let body = render(crate::config::Mode::Maintain);
        assert_eq!(
            sample(&body, "ravel_compat_late_write_watermark_seconds"),
            vec![format!(
                "ravel_compat_late_write_watermark_seconds{{mode=\"maintain\",family=\"rseg\"}} {}",
                certified_seconds + 2 * 3_600
            )]
        );
        // The pass advanced the watermark to its own start, the tick's now.
        assert_eq!(
            sample(&body, "ravel_compat_late_write_watermark_age_seconds"),
            vec![
                "ravel_compat_late_write_watermark_age_seconds{mode=\"maintain\",family=\"rseg\"} 0"
                    .to_string()
            ]
        );
        assert_eq!(
            sample(&body, "ravel_compat_certificate_contradicted"),
            vec!["ravel_compat_certificate_contradicted{mode=\"maintain\",family=\"rseg\"} 1"]
        );
        assert_eq!(
            sample(&body, "ravel_compat_certify_finalization_pending"),
            vec!["ravel_compat_certify_finalization_pending{mode=\"maintain\",family=\"rseg\"} 0"]
        );

        // `render` passes `runs_maintenance` only for maintain, so this is an
        // all process started with `--disable-maintenance`.
        let body = render(crate::config::Mode::All);
        for name in [
            "ravel_compat_late_write_watermark_seconds",
            "ravel_compat_late_write_watermark_age_seconds",
            "ravel_compat_certificate_contradicted",
            "ravel_compat_certify_finalization_pending",
        ] {
            assert!(
                !body.contains(name),
                "{name} rendered outside the maintenance loop"
            );
        }

        // An all process that runs the loop runs the units, and renders them.
        let mut body = String::new();
        crate::metrics::render_compat_family(
            &mut body,
            crate::config::Mode::All,
            true,
            &crate::metrics::CompatSnapshot::of(&ctx.view, clock.now_ns()),
        );
        assert_eq!(
            sample(&body, "ravel_compat_certificate_contradicted"),
            vec!["ravel_compat_certificate_contradicted{mode=\"all\",family=\"rseg\"} 1"]
        );
    }

    /// The real `/metrics` handler of a maintain process renders the
    /// watermark age as the scrape's wall-clock time minus the watermark, and
    /// a gateway process over the same view does not render it.
    #[tokio::test]
    async fn the_metrics_handler_renders_the_watermark_age_at_scrape_time() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        certify_unfinalized(&store).await;
        let clock = FixedClock::new(NOW1 + 2 * HOUR);
        let ctx = context(store.clone(), &clock);
        crate::compat::refresh_once(&ctx.view).await;
        assert_eq!(
            rseg_entry(store.as_ref())
                .await
                .late_writes_verified_through_unix_ns,
            NOW1
        );
        let catalog = |view: &CompatView| {
            Arc::new(
                ravel_catalog::Catalog::new(store.clone(), ravel_catalog::CatalogConfig::default())
                    .expect("catalog")
                    .with_compat_policy(Some(view.clone())),
            )
        };
        let series =
            "ravel_compat_late_write_watermark_age_seconds{mode=\"maintain\",family=\"rseg\"} ";

        let before_ns = crate::compat::SystemCompatClock.now_unix_ns();
        let body = crate::metrics::scrape_test_support::scrape_catalog(
            crate::config::Mode::Maintain,
            catalog(&ctx.view),
        )
        .await;
        let after_ns = crate::compat::SystemCompatClock.now_unix_ns();
        let ages: Vec<f64> = body
            .lines()
            .filter_map(|line| line.strip_prefix(series))
            .map(|value| value.parse().expect("float sample"))
            .collect();
        assert_eq!(ages.len(), 1, "{body}");
        let lowest = (before_ns - NOW1) as f64 / 1e9;
        let highest = (after_ns - NOW1) as f64 / 1e9;
        assert!(
            ages[0] >= lowest - 1e-3 && ages[0] <= highest + 1e-3,
            "age {} outside [{lowest}, {highest}]",
            ages[0]
        );

        let body = crate::metrics::scrape_test_support::scrape_catalog(
            crate::config::Mode::Gateway,
            catalog(&ctx.view),
        )
        .await;
        assert!(body.contains("ravel_compat_epoch"), "{body}");
        assert!(
            !body.contains("ravel_compat_late_write_watermark_age_seconds"),
            "{body}"
        );
    }

    /// A family without a certificate renders no watermark age sample, even
    /// in `--mode maintain`.
    #[tokio::test]
    async fn the_watermark_age_is_absent_without_a_certificate() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        let clock = FixedClock::new(NOW1 + 2 * HOUR);
        let ctx = context(store.clone(), &clock);
        crate::compat::refresh_once(&ctx.view).await;
        assert!(ctx.view.last_record().is_some());
        let mut body = String::new();
        crate::metrics::render_compat_family(
            &mut body,
            crate::config::Mode::Maintain,
            true,
            &crate::metrics::CompatSnapshot::of(&ctx.view, clock.now_ns()),
        );
        assert!(
            !body
                .lines()
                .any(|line| line.starts_with("ravel_compat_late_write_watermark_age_seconds{")),
            "{body}"
        );
    }

    /// With `--background-migrate`, a tick runs the background migrate unit
    /// for each discovered tenant's provisioned signals whose fold unit this
    /// process owns: the metrics walk raises the unraised floor to the active
    /// version, and the unprovisioned logs and spans run no unit (one would
    /// fail on the missing provisioning record every tick). A process that
    /// owns no fold unit runs none.
    #[tokio::test]
    async fn a_tick_runs_background_migrate_for_owned_tenants() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        let clock = FixedClock::new(NOW1);
        let mut ctx = context(store.clone(), &clock);
        crate::compat::refresh_once(&ctx.view).await;
        ctx.compactor = Arc::new(CompactorConfig {
            compat_policy: Some(ravel_maintain::MaintainCompatPolicy::new(
                ctx.view.clone(),
                Arc::new(ViewClock(clock.clone())),
            )),
            ..CompactorConfig::default()
        });
        ctx.background_migrate = Some(BACKGROUND_MIGRATE_BUDGET);
        assert_eq!(floor(store.as_ref()).await, None);

        let other = Uuid::from_u128(0xfeed);
        let report = run_tick(&ctx, &[other]).await;
        assert!(report.migrate.is_empty(), "{report:?}");
        assert_eq!(report.migrate_error, None);
        assert_eq!(floor(store.as_ref()).await, None);

        let report = run_tick(&ctx, &[ctx.worker.process_id()]).await;
        assert_eq!(report.migrate_error, None);
        let [unit] = report.migrate.as_slice() else {
            panic!("one provisioned signal, one unit: {report:?}");
        };
        assert_eq!(
            (unit.tenant, unit.signal, unit.family),
            (tenant(), Signal::Metrics, FAMILY_RSEG)
        );
        assert!(
            matches!(
                unit.outcome,
                Ok(BackgroundMigrateOutcome::Walked { ref held, .. }) if held.is_empty()
            ),
            "{:?}",
            unit.outcome
        );
        assert_eq!(floor(store.as_ref()).await, Some(V_SEG));
    }

    /// A walk whose tick is dropped stops before its next unit, and the unit
    /// already running finishes: here the tick's guard drops while the first
    /// unit's provisioning GET is held.
    ///
    /// DISTINGUISHING: a walk that does not check the flag between units runs
    /// the second unit too and reports two.
    #[tokio::test]
    async fn a_cancelled_walk_stops_before_its_next_unit() {
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        let clock = FixedClock::new(NOW1);
        let faulted = Arc::new(FaultStore::new(store.clone(), FaultPlan::empty()));
        let gate = faulted.hold(
            Op::Get,
            Some(provisioning_key(&tenant(), Signal::Metrics)),
            Occurrence::Nth(1),
        );
        let mut ctx = context(store.clone(), &clock);
        crate::compat::refresh_once(&ctx.view).await;
        ctx.store = faulted.clone();
        let compactor = CompactorConfig {
            compat_policy: Some(ravel_maintain::MaintainCompatPolicy::new(
                ctx.view.clone(),
                Arc::new(ViewClock(clock.clone())),
            )),
            ..CompactorConfig::default()
        };
        let unit = (tenant(), Signal::Metrics, FAMILY_RSEG);
        let cancelled = Arc::new(AtomicBool::new(false));
        let guard = CancelOnDrop(cancelled.clone());

        let cancel = async {
            gate.wait_until_held(1).await;
            drop(guard);
            for id in gate.held() {
                assert!(gate.release(id));
            }
        };
        let (reports, ()) = tokio::join!(
            walk_units(
                &ctx,
                &compactor,
                vec![unit, unit],
                BACKGROUND_MIGRATE_BUDGET,
                &cancelled
            ),
            cancel
        );

        let [only] = reports.as_slice() else {
            panic!("the second unit ran after the cancel: {reports:?}");
        };
        assert!(
            matches!(
                only.outcome,
                Ok(BackgroundMigrateOutcome::Walked { ref held, .. }) if held.is_empty()
            ),
            "{:?}",
            only.outcome
        );
        assert_eq!(floor(store.as_ref()).await, Some(V_SEG));
    }

    /// Background migrate takes the bucket claim the maintenance tick takes, on
    /// the process clock, and takes none with `--maintain-claims off`.
    ///
    /// A bucket holds a commit below the active version, and another process
    /// holds its claim, written by the store's clock one second before the
    /// process clock reads. With claims on, the walk stands down for that live
    /// claim. With claims off it takes no claim and goes on to the rewrite.
    ///
    /// DISTINGUISHING, wrong implementations this rules out:
    ///  1. a walk run on the base configuration, which carries no participant,
    ///     never stands down: the claims-on assertion fails.
    ///  2. a participant on the wall clock, years past the holder's lease,
    ///     steals the claim instead of standing down: the claims-on assertion
    ///     fails.
    ///  3. a walk that turns coordination on whatever `--maintain-claims` says
    ///     stands down with claims off too: the claims-off assertion fails.
    #[tokio::test]
    async fn background_migrate_takes_the_ticks_claim_unless_claims_are_off() {
        let now = NOW1 + 10 * HOUR;
        let lease = Duration::from_secs(300);
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        let commit = seed_commit(&store, V_SEG - 1, NOW1).await;
        let hour = u32::try_from(NOW1 / HOUR).expect("hour");
        store.set_clock_ms(u64::try_from((now - 1_000_000_000) / 1_000_000).expect("ms"));
        let holder = ravel_maintain::claim_guard::ClaimGuard::new(
            &ravel_maintain::Bucket::new(tenant(), Signal::Metrics, 0, hour),
            &ravel_maintain::ClaimParticipant::new(
                Uuid::from_u128(0xC1A1),
                Arc::new(FixedClock::new(now)) as Arc<dyn Clock>,
            ),
            ravel_fleet::claim::ClaimConfig {
                lease_duration: lease,
                ..ravel_fleet::claim::ClaimConfig::default()
            },
            None,
        );
        assert!(matches!(
            holder
                .acquire(store.as_ref())
                .await
                .expect("holder acquires"),
            ravel_maintain::claim_guard::Acquire::Acquired
        ));

        let clock = FixedClock::new(now);
        let mut ctx = context(store.clone(), &clock);
        crate::compat::refresh_once(&ctx.view).await;
        let base = CompactorConfig {
            compat_policy: Some(ravel_maintain::MaintainCompatPolicy::new(
                ctx.view.clone(),
                Arc::new(ViewClock(clock.clone())),
            )),
            claim_lease_duration: lease,
            ..CompactorConfig::default()
        };
        let stood_down = |report: &CompatMaintainReport| {
            let [unit] = report.migrate.as_slice() else {
                panic!("one provisioned signal, one unit: {report:?}");
            };
            match &unit.outcome {
                Ok(BackgroundMigrateOutcome::Walked { report, .. }) => {
                    report.not_migrated.iter().any(|bucket| {
                        matches!(
                            bucket.reason,
                            ravel_maintain::NotMigratedReason::ClaimSkipped { .. }
                        )
                    })
                }
                _ => false,
            }
        };
        let live = [ctx.worker.process_id()];

        for (claims, stands_down) in [
            (crate::config::MaintainClaimsArg::On, true),
            (crate::config::MaintainClaimsArg::Off, false),
        ] {
            ctx.compactor = Arc::new(CompactorConfig {
                coordination: claims.mode(),
                ..base.clone()
            });
            let mut report = CompatMaintainReport::default();
            run_background_migrate(&ctx, &live, BACKGROUND_MIGRATE_BUDGET, &mut report).await;
            assert_eq!(report.migrate_error, None);
            assert_eq!(
                stood_down(&report),
                stands_down,
                "--maintain-claims {claims:?}, commit {commit}: {report:?}"
            );
        }
    }

    /// Background migrate stands down for a live claim held under this
    /// process's worker id, the id the maintenance tick's compaction and
    /// erasure passes claim as. A participant reclaims a claim held under its
    /// own process id without waiting for it to expire, so a walk claiming as
    /// the tick's process id would take the bucket from a running erasure pass
    /// of the same process and migrate it. It stands down too when the
    /// configuration already carries a participant under the worker id: the
    /// walk installs its own rather than reusing that one.
    #[tokio::test]
    async fn background_migrate_stands_down_for_a_claim_the_ticks_process_id_holds() {
        let now = NOW1 + 10 * HOUR;
        let lease = Duration::from_secs(300);
        let store = Arc::new(MemoryStore::with_page_size(2));
        seed_rseg(&store).await;
        let commit = seed_commit(&store, V_SEG - 1, NOW1).await;
        let hour = u32::try_from(NOW1 / HOUR).expect("hour");
        let clock = FixedClock::new(now);
        let mut ctx = context(store.clone(), &clock);
        crate::compat::refresh_once(&ctx.view).await;
        let base = CompactorConfig {
            compat_policy: Some(ravel_maintain::MaintainCompatPolicy::new(
                ctx.view.clone(),
                Arc::new(ViewClock(clock.clone())),
            )),
            claim_lease_duration: lease,
            ..CompactorConfig::default()
        };

        store.set_clock_ms(u64::try_from((now - 1_000_000_000) / 1_000_000).expect("ms"));
        let tick = ravel_maintain::claim_guard::ClaimGuard::new(
            &ravel_maintain::Bucket::new(tenant(), Signal::Metrics, 0, hour),
            &ravel_maintain::ClaimParticipant::new(ctx.worker.process_id(), ctx.clock.clone()),
            ravel_fleet::claim::ClaimConfig {
                lease_duration: lease,
                ..ravel_fleet::claim::ClaimConfig::default()
            },
            None,
        );
        assert!(matches!(
            tick.acquire(store.as_ref()).await.expect("tick acquires"),
            ravel_maintain::claim_guard::Acquire::Acquired
        ));

        let ticks_participant =
            ravel_maintain::ClaimParticipant::new(ctx.worker.process_id(), ctx.clock.clone());
        for preinstalled in [None, Some(ticks_participant)] {
            let label = if preinstalled.is_some() {
                "participant pre-installed under the worker id"
            } else {
                "no participant pre-installed"
            };
            ctx.compactor = Arc::new(CompactorConfig {
                claim_participant: preinstalled,
                ..base.clone()
            });
            let mut report = CompatMaintainReport::default();
            run_background_migrate(
                &ctx,
                &[ctx.worker.process_id()],
                BACKGROUND_MIGRATE_BUDGET,
                &mut report,
            )
            .await;
            assert_eq!(report.migrate_error, None, "{label}");
            let [unit] = report.migrate.as_slice() else {
                panic!("{label}: one provisioned signal, one unit: {report:?}");
            };
            let Ok(BackgroundMigrateOutcome::Walked { report: walk, .. }) = &unit.outcome else {
                panic!(
                    "{label}: the walk stands down rather than going on to the rewrite: {report:?}"
                );
            };
            assert_eq!(
                (walk.buckets_migrated, walk.not_migrated.len()),
                (0, 1),
                "{label}, commit {commit}: {walk:?}"
            );
            assert!(
                matches!(
                    walk.not_migrated[0].reason,
                    ravel_maintain::NotMigratedReason::ClaimSkipped {
                        reason: ravel_maintain::ClaimSkipReason::HeldByAnother
                    }
                ),
                "{label}: {walk:?}"
            );
        }
    }

    /// The context the server spawns background migrate with claims under an
    /// id drawn from the process RNG, not the worker id the maintenance tick
    /// claims as: a context that reused the worker id would let the walk
    /// reclaim a bucket the tick holds.
    #[tokio::test]
    async fn the_spawned_context_draws_a_migrate_claim_id_apart_from_the_worker_id() {
        let clock = FixedClock::new(NOW1);
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let view = CompatView::new(store.clone(), ckeys(), Arc::new(ViewClock(clock.clone())));
        let compactor = Arc::new(CompactorConfig {
            compat_policy: Some(ravel_maintain::MaintainCompatPolicy::new(
                view,
                Arc::new(ViewClock(clock.clone())),
            )),
            ..CompactorConfig::default()
        });
        let config = crate::maintain::MaintenanceTaskConfig {
            compat: CompatMaintainConfig {
                keys: Some(ckeys()),
                background_migrate: Some(BACKGROUND_MIGRATE_BUDGET),
                ..CompatMaintainConfig::default()
            },
            ..crate::maintain::MaintenanceTaskConfig::default()
        };
        let worker = Arc::new(WorkerSet::new(0, Duration::from_secs(60), 3, 1));
        let clock: Arc<dyn Clock> = Arc::new(clock);
        const SEED: u64 = 4448;

        let ctx = crate::maintain::compat_maintain_context(
            &config,
            &store,
            &compactor,
            &worker,
            &ravel_commit::rng::SeededRng::new(SEED),
            &clock,
            &None,
            &HeldClaims::new(),
        )
        .expect("a keyed process with a compat policy spawns compat maintenance");

        assert_ne!(ctx.migrate_claim_process_id, ctx.worker.process_id());
        assert_eq!(
            ctx.migrate_claim_process_id,
            ravel_commit::rng::RngSource::new_uuid(&ravel_commit::rng::SeededRng::new(SEED)),
        );
    }

    /// A contradicted certificate is never finalization-pending, even with its
    /// watermark at the certified time: certify starts a census on it rather
    /// than finishing floor raises. A state that dropped the `contradicted`
    /// term reports 1 on the gauge here.
    #[test]
    fn a_contradicted_certificate_is_not_finalization_pending() {
        let entry = |contradicted| sysproto::CompatFamily {
            family: FAMILY_RSEG.to_string(),
            active_write_version: V_SEG,
            certificate: Some(sysproto::Certificate {
                version: V_SEG,
                certified_unix_ns: NOW1,
                ..Default::default()
            }),
            late_writes_verified_through_unix_ns: NOW1,
            contradicted,
            ..Default::default()
        };
        let state = |contradicted| CertificateState::of(&entry(contradicted)).expect("certified");

        assert!(state(false).finalization_pending, "{:?}", state(false));
        assert_eq!(
            state(true),
            CertificateState {
                certificate_version: V_SEG,
                certified_unix_ns: NOW1,
                watermark_unix_ns: NOW1,
                contradicted: true,
                finalization_pending: false,
            }
        );
    }

    /// The configuration's `Debug` never prints the MAC keys.
    #[test]
    fn the_config_debug_redacts_the_keys() {
        let config = CompatMaintainConfig {
            keys: Some(ckeys()),
            ..Default::default()
        };
        let printed = format!("{config:?}");
        assert!(printed.contains("<redacted>"), "{printed}");
    }
}
