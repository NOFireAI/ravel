//! `ravel-cli compat {init,activate,certify,verify,status}`: the operator
//! surface of the retained-data compatibility contract (ADR-4233).
//!
//! Every subcommand is a thin wrapper over the `ravel-maintain` library
//! (`init_compat`, `activate`, `certify`, `late_write_pass`) and the
//! `ravel-catalog` `sys/compat` reader, adding only argument parsing, typed
//! exit codes, and a machine-readable `--json` rendering. The library owns
//! every durable decision; this module never computes a version, a fence or a
//! certificate itself.
//!
//! `sys/compat` is MAC-signed under the deployment key the global
//! `--tenant-hash-key-file` names, not the maintain heartbeat key (T11,
//! #4246). An unkeyed store therefore builds no compat record: `init` and
//! `activate` refuse it through the library's own typed `Unkeyed` error, and
//! `certify`, `verify` and `status` (which must verify the record's MAC to
//! read it) refuse at the CLI boundary with the same reason.

use std::path::Path;
use std::sync::Arc;

use ravel_catalog::compat::{
    CompatClock, CompatKeys, FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN, finalization_pending,
    read_compat,
};
use ravel_maintain::{
    ActivateError, ActivateOutcome, ActivateRequest, CertifyRefusal, CertifyReport, CertifyTimings,
    CompatInitError, InitConfig, InitOutcome, WritableVersions, activate as lib_activate,
    certify as lib_certify, init_compat, late_write_pass,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_proto::sys::v1 as sysproto;
use ravel_types::TenantHash;
use serde_json::{Value, json};

/// Success: the command ran and nothing refused it.
pub const EXIT_OK: i32 = 0;
/// A precondition refused the command. Unkeyed store, a missing attestation,
/// an unwritable version, the certify time gate, a held member, and every
/// other library refusal land here; a certify refusal can leave the census
/// cursor for a rerun to resume. Not 2, which clap exits with on
/// a usage error before the command runs, and not 1, the exit of an error the
/// command returns (a store fault, an exhausted CAS retry, a malformed value),
/// so a script can tell a refusal from both.
pub const EXIT_REFUSED: i32 = 5;
/// A below-certified-version member or a late write contradicts the family:
/// `certify` returned `Contradicted`, or `verify` found late writes.
pub const EXIT_CONTRADICTED: i32 = 3;
/// The work is resumable but not finished: a `certify` run stopped on its
/// budget, or its certificate's finalization is still pending a late-write
/// pass.
pub const EXIT_PENDING: i32 = 4;

/// What one compat subcommand concluded: a typed exit code and the two
/// renderings the caller picks between with `--json`.
pub struct CompatOutcome {
    pub exit_code: i32,
    text: String,
    json: Value,
}

impl CompatOutcome {
    fn ok(text: String, json: Value) -> Self {
        CompatOutcome {
            exit_code: EXIT_OK,
            text,
            json,
        }
    }

    fn with_code(exit_code: i32, text: String, json: Value) -> Self {
        CompatOutcome {
            exit_code,
            text,
            json,
        }
    }

    /// A refusal: exit [`EXIT_REFUSED`], the reason in both renderings.
    fn refused(reason: impl Into<String>) -> Self {
        let reason = reason.into();
        CompatOutcome {
            exit_code: EXIT_REFUSED,
            text: format!("refused: {reason}\n"),
            json: json!({ "outcome": "refused", "reason": reason }),
        }
    }

    /// Write the chosen rendering to stdout.
    pub fn emit(&self, as_json: bool) {
        if as_json {
            let rendered =
                serde_json::to_string_pretty(&self.json).unwrap_or_else(|_| self.json.to_string());
            println!("{rendered}");
        } else {
            print!("{}", self.text);
        }
    }

    #[cfg(test)]
    fn json(&self) -> &Value {
        &self.json
    }
}

/// A fixed wall-clock reading, captured once per invocation. The library's
/// activation CAS loop and `init` both read the clock through this trait; a
/// single CLI invocation needs only one reading, and injecting it keeps the
/// tests deterministic (CLAUDE.md: time is injected, no `SystemTime::now()` in
/// logic under test).
struct FixedClock(i64);

impl CompatClock for FixedClock {
    fn now_unix_ns(&self) -> i64 {
        self.0
    }
}

/// Build the `sys/compat` MAC keys from the deployment key file the global
/// `--tenant-hash-key-file` names, or `None` when the store is unkeyed. The
/// same 32-byte deployment key doubles as the v2 tenant-hash key and the
/// `sys/compat` MAC key (T11, #4246), parsed through the shared loader.
pub fn load_compat_keys(key_file: Option<&Path>) -> anyhow::Result<Option<CompatKeys>> {
    let Some(path) = key_file else {
        return Ok(None);
    };
    let raw = std::fs::read(path)
        .map_err(|e| anyhow::anyhow!("could not read --tenant-hash-key-file {path:?}: {e}"))?;
    let key = crate::tenancy::parse_deployment_key(&raw)
        .map_err(|e| anyhow::anyhow!("invalid --tenant-hash-key-file {}: {e}", path.display()))?;
    let keys = CompatKeys::from_file_keys(&[key])
        .map_err(|e| anyhow::anyhow!("deriving the sys/compat key: {e}"))?;
    Ok(Some(keys))
}

/// The unkeyed-store refusal `certify`/`verify`/`status` raise before touching
/// the store, matching the wording of the library's own `Unkeyed` errors that
/// `init`/`activate` raise.
const UNKEYED_READ_REFUSAL: &str = "no --tenant-hash-key-file configured: sys/compat is MAC-signed under the deployment key, so \
     an unkeyed store carries no compat record to read";

fn is_class_a(family: &str) -> bool {
    family == FAMILY_RSEG || family == FAMILY_RLOG || family == FAMILY_RSPAN
}

// ---------------------------------------------------------------------------
// init
// ---------------------------------------------------------------------------

/// `compat init`: adopt the store at the baseline (ADR-4233 decision 1). Runs
/// the census and creates `sys/compat`, or returns the record already present
/// when it matches. Refuses an unkeyed store (typed `Unkeyed`), any object
/// outside the baseline read set, and a divergent existing record.
pub async fn init(
    store: Arc<dyn ObjectStoreBackend>,
    keys: Option<CompatKeys>,
    now_ns: i64,
    config: InitConfig,
) -> anyhow::Result<CompatOutcome> {
    let clock = FixedClock(now_ns);
    match init_compat(store.as_ref(), keys.as_ref(), &clock, &config).await {
        Ok(report) => Ok(render_init(&report)),
        Err(err) => classify_init_error(err),
    }
}

fn render_init(report: &ravel_maintain::InitReport) -> CompatOutcome {
    let outcome = match report.outcome {
        InitOutcome::Created => "created",
        InitOutcome::AlreadyInitialized => "already-initialized",
    };
    let record = &report.record;
    let mut text = String::new();
    text.push_str(&format!("compat init: {outcome}\n"));
    text.push_str(&format!(
        "baseline: v{}.{}\n",
        record.baseline_release_major, record.baseline_release_minor
    ));
    text.push_str(&format!("compat_epoch: {}\n", record.compat_epoch));
    text.push_str(&format!(
        "max_publish_lifetime_ns: {}\n",
        record.max_publish_lifetime_ns
    ));
    text.push_str("families:\n");
    for family in &record.families {
        text.push_str(&format!(
            "  {}: active_write_version={}\n",
            family.family, family.active_write_version
        ));
    }
    if let Some(census) = &report.census {
        text.push_str(&format!(
            "census: tenants={} objects_checked={} objects_ignored={} objects_vanished={}\n",
            census.tenants, census.objects_checked, census.objects_ignored, census.objects_vanished
        ));
    }
    if !record.adopted.is_empty() {
        text.push_str("adopted:\n");
        for adopted in &record.adopted {
            text.push_str(&format!(
                "  {} v{}: {}\n",
                adopted.family, adopted.version, adopted.count
            ));
        }
    }

    let families: Vec<Value> = record
        .families
        .iter()
        .map(|f| json!({ "family": f.family, "active_write_version": f.active_write_version }))
        .collect();
    let adopted: Vec<Value> = record
        .adopted
        .iter()
        .map(|a| json!({ "family": a.family, "version": a.version, "count": a.count }))
        .collect();
    let census = report.census.as_ref().map(|c| {
        json!({
            "tenants": c.tenants,
            "objects_checked": c.objects_checked,
            "objects_ignored": c.objects_ignored,
            "objects_vanished": c.objects_vanished,
        })
    });
    CompatOutcome::ok(
        text,
        json!({
            "outcome": outcome,
            "baseline_release_major": record.baseline_release_major,
            "baseline_release_minor": record.baseline_release_minor,
            "compat_epoch": record.compat_epoch,
            "max_publish_lifetime_ns": record.max_publish_lifetime_ns,
            "families": families,
            "adopted": adopted,
            "census": census,
        }),
    )
}

/// A census/create fault (a listing error, a GET failure, a MAC mismatch)
/// propagates as an error (exit 1); a refusal the operator must fix is a typed
/// [`EXIT_REFUSED`] outcome that writes nothing.
fn classify_init_error(err: CompatInitError) -> anyhow::Result<CompatOutcome> {
    match err {
        CompatInitError::Unkeyed
        | CompatInitError::InvalidPublishLifetime { .. }
        | CompatInitError::NoBaselineVersion { .. }
        | CompatInitError::Unreadable { .. }
        | CompatInitError::UnknownBucketEntry { .. }
        | CompatInitError::NoFamilyForSignal { .. }
        | CompatInitError::ProvisioningFenced { .. }
        | CompatInitError::OutsideReadSet { .. }
        | CompatInitError::RecordDiffers { .. } => Ok(CompatOutcome::refused(err.to_string())),
        // A store, listing or MAC fault: not operator-correctable here.
        CompatInitError::List(_) | CompatInitError::Get { .. } | CompatInitError::Compat(_) => {
            Err(anyhow::Error::new(err))
        }
    }
}

// ---------------------------------------------------------------------------
// activate
// ---------------------------------------------------------------------------

/// The CLI shape of one `compat activate` invocation.
pub struct ActivateArgs {
    pub family: String,
    pub version: u32,
    /// The operator attestation (ADR-4233 decision 4, prerequisite amendment):
    /// every pre-baseline (v0.33.x) process is terminated before the first
    /// activation above the baseline. Activation refuses without it.
    pub pre_baseline_processes_terminated: bool,
    /// The operator attestation (ADR-4233 blind-view amendment): every writer
    /// role can read `sys/compat`. An IAM grant that must hold at every
    /// activation, the library's `writer_roles_can_read_compat`; activation
    /// refuses without it.
    pub writer_roles_can_read_compat: bool,
    /// The operator identity recorded in the family entry's `activated_by`.
    pub activated_by: String,
    /// Tenants named by the alert rules file whose leases are parked on an
    /// `rlog` activation even before they hold an alert key.
    pub alert_rule_tenants: Vec<TenantHash>,
    pub clock_skew_allowance_ns: i64,
}

/// The residual the `--pre-baseline-processes-terminated` attestation does not
/// close, stated in the refusal and in `--help` (ADR-4233 audit-retention and
/// prerequisite amendments): a pre-baseline maintain process that outlives the
/// rollout still deletes alert history and audit objects by age with no
/// version hold, and no fence or pass detects that deletion.
pub const PRE_BASELINE_RESIDUAL: &str = "a pre-baseline (v0.33.x) maintain process that outlives the rollout still deletes alert \
     history and audit objects by age with no version hold; no fence and no late-write pass \
     detects that deletion, so terminating every pre-baseline process is the only control";

/// The residual the `--writer-roles-can-read-compat` attestation leaves: the
/// CLI cannot check an IAM grant, so a writer role that was not granted read
/// on `sys/compat` never sees the activation.
pub const WRITER_ROLE_RESIDUAL: &str = "the flag is an attestation the CLI cannot check: a writer role not granted read on \
     sys/compat keeps writing the baseline version to unprovisioned paths and to buckets it \
     first touches after the activation";

/// The `--writer-roles-can-read-compat` refusal, for the library's
/// [`ActivateError::WriterRolesCannotReadCompat`].
fn writer_role_refusal() -> String {
    format!(
        "activate requires --writer-roles-can-read-compat: every writer role must be able to \
         read sys/compat at every activation, or a writer that cannot read it never sees the \
         activation (ADR-4233). Residual even with the flag: {WRITER_ROLE_RESIDUAL}"
    )
}

/// `compat activate --family F --version N+1` (ADR-4233 decision 3). Refuses
/// unless both attestations are given: `--pre-baseline-processes-terminated`,
/// which only the CLI checks, and `--writer-roles-can-read-compat`, which
/// alone sets the library's `writer_roles_can_read_compat`. Both are recorded
/// in the family entry's `activated_by`.
///
/// `writable` is this build's writable-version table; the dispatch passes
/// [`WritableVersions::current`]. A version it does not list is refused as
/// `NotWritable`. For some families it lists versions above the baseline
/// (`rseg` 8, `compaction-record` 2 and 3, `rewrite-record` 2, `didx` 1,
/// `catalog-head` 3 and `rollup` 1), and those can be activated.
pub async fn activate(
    store: Arc<dyn ObjectStoreBackend>,
    keys: Option<CompatKeys>,
    now_ns: i64,
    writable: WritableVersions,
    args: ActivateArgs,
) -> anyhow::Result<CompatOutcome> {
    if !args.pre_baseline_processes_terminated {
        // Refuse before any read or write, naming the other attestation too
        // when it is also missing.
        let also = if args.writer_roles_can_read_compat {
            String::new()
        } else {
            format!(" Also missing: {}", writer_role_refusal())
        };
        return Ok(CompatOutcome::refused(format!(
            "activate requires --pre-baseline-processes-terminated: ADR-4233 decision 4 rests the \
             guarantee for pre-baseline processes on terminating every one before the first \
             activation above the baseline. Residual even with the flag: \
             {PRE_BASELINE_RESIDUAL}.{also}"
        )));
    }

    // Both attestations are recorded in `activated_by`; no sys/compat field
    // is added for them (a new field would be a proto change needing its own
    // ADR). Without the writer-role attestation the library refuses before
    // any write, so this string is stored only when both were given.
    let activated_by = format!(
        "{}; attests: pre-baseline-processes-terminated, writer-roles-can-read-compat",
        args.activated_by
    );
    let request = ActivateRequest {
        family: args.family.clone(),
        version: args.version,
        activated_by,
        writer_roles_can_read_compat: args.writer_roles_can_read_compat,
        alert_rule_tenants: args.alert_rule_tenants,
        clock_skew_allowance_ns: args.clock_skew_allowance_ns,
        resume_from: None,
    };
    let clock = FixedClock(now_ns);
    match lib_activate(store.as_ref(), keys.as_ref(), &clock, &writable, &request).await {
        Ok(report) => Ok(render_activate(&report)),
        Err(err) => classify_activate_error(err),
    }
}

/// What `compat activate --family compaction-record --version 3` prints
/// (ADR-5255 decision 6, binary rollback).
pub const COMPACTION_RECORD_3_ROLLBACK_LIMIT: &str = "compaction-record is now active at 3: a build \
     older than this release cannot write the active version and refuses to publish \
     compaction records (ActiveVersionNotWritable), and cannot read a version 3 record once one \
     exists. Activation cannot be lowered, so rollback below this release is no longer an \
     ordinary binary rollback: roll forward only";

/// What `compat activate --family catalog-head --version 3` prints
/// (ADR-0118 residual 8).
pub const CATALOG_HEAD_3_ROLLBACK_LIMIT: &str = "catalog-head is now active at 3: a build that \
     reads only HEAD versions 1 and 2 refuses every fold, of every signal \
     (ActiveVersionNotWritable). Activation cannot be lowered, so there is no supported rollback \
     to such a build: roll back only to one that reads HEAD version 3. This build has no server \
     path, schedule or command that names a rollup, the one use of HEAD version 3, so it gains \
     nothing from this activation";

/// What `compat activate --family rollup --version 1` prints.
pub const ROLLUP_1_ROLLBACK_LIMIT: &str = "rollup is now active at 1, and activation cannot be \
     lowered. This build has no server path, schedule or command that builds a rollup, so it \
     gains nothing from this activation. Before any process runs a build that builds rollups, \
     every process that folds must run a build that carries a rollup manifest forward (#5731), \
     and every process that runs maintenance (the erasure completion check and the catalog \
     sweep) must run a build with #5798: an older completion check can report an erasure done \
     while a rollup still holds the erased value. Release 0.41.0 has neither change, so do not \
     roll back to it from then on";

/// What an activation makes impossible, if this build knows of anything: for the
/// run that activates the version, and for a rerun that resumes that
/// activation's pending fence walk, since the first run may have died before
/// it printed anything.
fn binary_rollback_limit(report: &ravel_maintain::ActivateReport) -> Option<&'static str> {
    use ravel_catalog::compat::{FAMILY_CATALOG_HEAD, FAMILY_COMPACTION_RECORD, FAMILY_ROLLUP};

    const COMPACTION_RECORD: u32 = ravel_commit::record::COMPACTION_COUNT_INDEX_FORMAT_VERSION;
    let version = match report.outcome {
        ActivateOutcome::Activated { version, .. } => version,
        ActivateOutcome::ResumedPendingWalk => report.active_write_version,
    };
    match (report.family.as_str(), version) {
        (FAMILY_COMPACTION_RECORD, COMPACTION_RECORD) => Some(COMPACTION_RECORD_3_ROLLBACK_LIMIT),
        (FAMILY_CATALOG_HEAD, ravel_catalog::HEAD_FORMAT_VERSION_3) => {
            Some(CATALOG_HEAD_3_ROLLBACK_LIMIT)
        }
        (FAMILY_ROLLUP, 1) => Some(ROLLUP_1_ROLLBACK_LIMIT),
        _ => None,
    }
}

fn render_activate(report: &ravel_maintain::ActivateReport) -> CompatOutcome {
    let outcome = match report.outcome {
        ActivateOutcome::Activated { .. } => "activated",
        ActivateOutcome::ResumedPendingWalk => "resumed-pending-walk",
    };
    let walk = &report.walk;
    let mut text = String::new();
    match report.outcome {
        ActivateOutcome::Activated {
            previous_version,
            version,
        } => text.push_str(&format!(
            "compat activate: {} {} -> {}\n",
            report.family, previous_version, version
        )),
        ActivateOutcome::ResumedPendingWalk => text.push_str(&format!(
            "compat activate: {} resumed a pending fence walk; nothing newly activated\n",
            report.family
        )),
    }
    text.push_str(&format!(
        "active_write_version: {}\n",
        report.active_write_version
    ));
    text.push_str(&format!(
        "fence walk: tenants={} buckets_raised={} buckets_already_fenced={} \
         buckets_unprovisioned={} leases_created={} leases_replaced={} leases_already_parked={} \
         complete={}\n",
        walk.tenants,
        walk.buckets_raised,
        walk.buckets_already_fenced,
        walk.buckets_unprovisioned,
        walk.leases_created,
        walk.leases_replaced,
        walk.leases_already_parked,
        walk.complete,
    ));
    if let Some(ahead) = report.stamp_ahead_of_clock_ns {
        text.push_str(&format!(
            "warning: activation stamped {ahead} ns past this clock, beyond the skew allowance\n"
        ));
    }
    if let Some(failure) = &walk.failure {
        text.push_str(&format!("fence walk incomplete: {failure}\n"));
    }
    let rollback_limit = binary_rollback_limit(report);
    if let Some(limit) = rollback_limit {
        text.push_str(&format!("binary rollback limit: {limit}\n"));
    }

    // An incomplete fence walk blocks certification until it is resumed; a
    // completed activation whose walk finished is success.
    let exit_code = if walk.complete { EXIT_OK } else { EXIT_PENDING };
    let json = json!({
        "outcome": outcome,
        "family": report.family,
        "active_write_version": report.active_write_version,
        "stamp_ahead_of_clock_ns": report.stamp_ahead_of_clock_ns,
        "binary_rollback_limit": rollback_limit,
        "fence_walk": {
            "tenants": walk.tenants,
            "buckets_raised": walk.buckets_raised,
            "buckets_already_fenced": walk.buckets_already_fenced,
            "buckets_unprovisioned": walk.buckets_unprovisioned,
            "leases_created": walk.leases_created,
            "leases_replaced": walk.leases_replaced,
            "leases_already_parked": walk.leases_already_parked,
            "complete": walk.complete,
            "fence_complete_unix_ns": walk.fence_complete_unix_ns,
            "failure": walk.failure.as_ref().map(ToString::to_string),
        },
    });
    CompatOutcome::with_code(exit_code, text, json)
}

fn classify_activate_error(err: ActivateError) -> anyhow::Result<CompatOutcome> {
    match err {
        ActivateError::WriterRolesCannotReadCompat => {
            Ok(CompatOutcome::refused(writer_role_refusal()))
        }
        ActivateError::Unkeyed
        | ActivateError::RecordAbsent
        | ActivateError::FamilyNotInRecord { .. }
        | ActivateError::ZeroTarget { .. }
        | ActivateError::PrerequisiteNotActive { .. }
        | ActivateError::NotWritable { .. }
        | ActivateError::NotAboveActive { .. }
        | ActivateError::VersionJump { .. } => Ok(CompatOutcome::refused(err.to_string())),
        // A CAS race that exhausted its attempts, or a store/decode fault: the
        // operator retries rather than fixing an input.
        ActivateError::Contended { .. } | ActivateError::Compat(_) => Err(anyhow::Error::new(err)),
    }
}

// ---------------------------------------------------------------------------
// certify
// ---------------------------------------------------------------------------

/// The CLI shape of one `compat certify` invocation.
pub struct CertifyArgs {
    pub family: String,
    pub version: u32,
    /// `--budget-records`: cap the `(tenant, signal, shard)` units one run
    /// covers. `None` is no cap. A budgeted run that stops leaves the
    /// resumable cursor and reports `incomplete`.
    pub budget_records: Option<usize>,
    pub max_flush_lifetime_ns: i64,
    pub t_req_ns: i64,
    pub clock_skew_allowance_ns: i64,
}

/// `compat certify --family F --version N+1` (ADR-4233 decision 7). Produces
/// the certificate a reader-retiring release accepts, or reports why it did
/// not: a precondition refusal (including the time gate), a contradiction, a
/// held member, a budget-stopped run, or a finalization still pending a
/// late-write pass.
pub async fn certify(
    store: Arc<dyn ObjectStoreBackend>,
    keys: Option<CompatKeys>,
    now_ns: i64,
    args: CertifyArgs,
) -> anyhow::Result<CompatOutcome> {
    let Some(keys) = keys else {
        return Ok(CompatOutcome::refused(UNKEYED_READ_REFUSAL));
    };
    let timings = CertifyTimings {
        t_req_ns: args.t_req_ns,
        max_flush_lifetime_ns: args.max_flush_lifetime_ns,
        clock_skew_allowance_ns: args.clock_skew_allowance_ns,
    };
    let report = lib_certify(
        store.as_ref(),
        &keys,
        now_ns,
        &args.family,
        args.version,
        timings,
        args.budget_records,
    )
    .await?;
    Ok(render_certify(&args.family, &report))
}

fn render_certify(family: &str, report: &CertifyReport) -> CompatOutcome {
    match report {
        CertifyReport::Certified {
            version,
            member_count,
            buckets_scanned,
            newest_created_unix_ns,
        } => {
            let text = format!(
                "compat certify: {family} v{version} certified\n\
                 member_count: {member_count}\n\
                 buckets_scanned: {buckets_scanned}\n\
                 newest_created_unix_ns: {newest_created_unix_ns}\n"
            );
            CompatOutcome::ok(
                text,
                json!({
                    "outcome": "certified",
                    "family": family,
                    "version": version,
                    "member_count": member_count,
                    "buckets_scanned": buckets_scanned,
                    "newest_created_unix_ns": newest_created_unix_ns,
                }),
            )
        }
        CertifyReport::Contradicted {
            member_key,
            found_version,
        } => CompatOutcome::with_code(
            EXIT_CONTRADICTED,
            format!(
                "compat certify: {family} contradicted by {member_key} at version {found_version}\n"
            ),
            json!({
                "outcome": "contradicted",
                "family": family,
                "member_key": member_key,
                "found_version": found_version,
            }),
        ),
        CertifyReport::HeldMember {
            member_key,
            version,
        } => CompatOutcome::with_code(
            EXIT_REFUSED,
            format!(
                "compat certify: {family} blocked by a member this build cannot read: \
                 {member_key} at version {version}\n"
            ),
            json!({
                "outcome": "held-member",
                "family": family,
                "member_key": member_key,
                "version": version,
            }),
        ),
        CertifyReport::Incomplete { units_examined } => CompatOutcome::with_code(
            EXIT_PENDING,
            format!(
                "compat certify: {family} incomplete, budget stopped after {units_examined} \
                 units; rerun to resume from the cursor\n"
            ),
            json!({
                "outcome": "incomplete",
                "family": family,
                "units_examined": units_examined,
            }),
        ),
        CertifyReport::FinalizationPending {
            version,
            certified_unix_ns,
            watermark_unix_ns,
        } => CompatOutcome::with_code(
            EXIT_PENDING,
            format!(
                "compat certify: {family} v{version} certificate written, finalization pending a \
                 late-write pass (certified_unix_ns={certified_unix_ns}, \
                 watermark_unix_ns={watermark_unix_ns})\n"
            ),
            json!({
                "outcome": "finalization-pending",
                "family": family,
                "version": version,
                "certified_unix_ns": certified_unix_ns,
                "watermark_unix_ns": watermark_unix_ns,
            }),
        ),
        CertifyReport::Refused(refusal) => CompatOutcome::refused(certify_refusal_reason(refusal)),
    }
}

fn certify_refusal_reason(refusal: &CertifyRefusal) -> String {
    match refusal {
        CertifyRefusal::NotClassAFamily { family } => {
            format!("{family} is not a class-A data family (rseg, rlog, rspan)")
        }
        CertifyRefusal::CompatRecordAbsent => {
            "sys/compat is absent; run compat init first".to_string()
        }
        CertifyRefusal::FamilyNotInRecord { family } => {
            format!("family {family} has no entry in sys/compat")
        }
        CertifyRefusal::PublishLifetimeAbsent => {
            "sys/compat records no max_publish_lifetime_ns (P); the time precondition needs it"
                .to_string()
        }
        CertifyRefusal::TargetAboveActive { target, active } => {
            format!("target version {target} is above the active write version {active}")
        }
        CertifyRefusal::FenceWalkIncomplete => {
            "the activation's fence walk has not finished; rerun compat activate to resume it"
                .to_string()
        }
        CertifyRefusal::TimeGate {
            now_ns,
            not_before_ns,
        } => format!(
            "the time precondition S is gated on has not passed: now={now_ns}, \
             not_before={not_before_ns}"
        ),
        CertifyRefusal::BucketRecentlyFenced {
            tenant_hash,
            signal,
            not_before_ns,
        } => format!(
            "tenant {tenant_hash} signal {signal:?} was fenced too recently for its G_pre; \
             not before {not_before_ns}"
        ),
        CertifyRefusal::BucketUnfenced {
            tenant_hash,
            signal,
            compat_epoch,
            activated_epoch,
        } => format!(
            "tenant {tenant_hash} signal {signal:?} is fenced at epoch {compat_epoch}, below the \
             activation epoch {activated_epoch}"
        ),
        CertifyRefusal::TenantSetChanged => {
            "the tenant set changed since the census; rerun certify".to_string()
        }
        CertifyRefusal::IncompleteListing {
            prefix,
            unaddressable,
        } => format!("incomplete listing under {prefix}: {unaddressable} unaddressable keys"),
        CertifyRefusal::UnexpectedShardEntry { key } => {
            format!("{key} is not a shard directory under its bucket prefix")
        }
        CertifyRefusal::TargetBelowCertificate { target, certified } => format!(
            "family already carries a certificate at version {certified}, above the target {target}"
        ),
        CertifyRefusal::AlreadyCertified { version } => {
            format!("family already carries an uncontradicted certificate at version {version}")
        }
        CertifyRefusal::MemberAbsent { member_key } => {
            format!("member {member_key} is absent or vanished mid-census")
        }
        CertifyRefusal::MemberCorrupt { member_key } => {
            format!("member {member_key} has a structurally corrupt trailer")
        }
        CertifyRefusal::StampTrailerMismatch {
            member_key,
            stamp,
            trailer,
        } => format!("member {member_key} stamps version {stamp} but its trailer reads {trailer}"),
        CertifyRefusal::CompatChangedDuringCensus => {
            "sys/compat changed during the census; a later run starts a fresh census".to_string()
        }
        CertifyRefusal::CompatRecordRaced => {
            "sys/compat was replaced during the certificate CAS; rerun to resume the cursor"
                .to_string()
        }
        CertifyRefusal::ConcurrentCertify => {
            "another certify run created or replaced the certify cursor first, so this run's \
             conditional write on it failed; nothing holds the cursor, and a rerun resumes from \
             whatever cursor is there"
                .to_string()
        }
    }
}

// ---------------------------------------------------------------------------
// verify / status
// ---------------------------------------------------------------------------

/// `compat verify` (ADR-4233 decision 7). Runs the late-write pass for the
/// class-A families that carry a certificate (or only `--family` when given;
/// a family outside class A is refused, as `certify` refuses it), then prints every family's active version, epoch, fence-complete time,
/// certificate, contradicted flag and watermark. Exits [`EXIT_CONTRADICTED`]
/// when any family is contradicted or a pass found a late write.
pub async fn verify(
    store: Arc<dyn ObjectStoreBackend>,
    keys: Option<CompatKeys>,
    now_ns: i64,
    family: Option<String>,
    clock_skew_allowance_ns: i64,
) -> anyhow::Result<CompatOutcome> {
    let Some(keys) = keys else {
        return Ok(CompatOutcome::refused(UNKEYED_READ_REFUSAL));
    };
    if let Some(f) = family.as_ref().filter(|f| !is_class_a(f)) {
        return Ok(CompatOutcome::refused(certify_refusal_reason(
            &CertifyRefusal::NotClassAFamily { family: f.clone() },
        )));
    }

    // Pick the class-A families to run the pass over: the one named, or every
    // class-A family that carries a certificate.
    let Some((record, _version)) = read_compat(store.as_ref(), &keys).await? else {
        return Ok(render_absent("verify"));
    };
    let targets: Vec<String> = match &family {
        Some(f) => vec![f.clone()],
        None => record
            .families
            .iter()
            .filter(|f| is_class_a(&f.family) && f.certificate.is_some())
            .map(|f| f.family.clone())
            .collect(),
    };

    let mut pass_findings: Vec<Value> = Vec::new();
    let mut found_late_write = false;
    for target in &targets {
        let report = late_write_pass(
            store.as_ref(),
            &keys,
            now_ns,
            target,
            clock_skew_allowance_ns,
        )
        .await?;
        if !report.late_writes.is_empty() {
            found_late_write = true;
        }
        pass_findings.push(json!({
            "family": target,
            "examined": report.examined,
            "certified": report.certified,
            "certificate_replaced": report.certificate_replaced,
            "watermark_unix_ns": report.watermark_unix_ns,
            "late_writes": report
                .late_writes
                .iter()
                .map(|lw| json!({ "record_key": lw.record_key, "version": lw.version }))
                .collect::<Vec<_>>(),
        }));
    }

    // Re-read so the printed snapshot reflects any `contradicted` the pass set.
    let Some((record, _version)) = read_compat(store.as_ref(), &keys).await? else {
        return Ok(render_absent("verify"));
    };
    let contradicted = record.families.iter().any(|f| f.contradicted);
    let exit_code = if found_late_write || contradicted {
        EXIT_CONTRADICTED
    } else {
        EXIT_OK
    };
    Ok(render_snapshot(
        "verify",
        &record,
        Some(pass_findings),
        exit_code,
    ))
}

/// `compat status` (ADR-4233 decision 3). A read-only snapshot of `sys/compat`:
/// every family's active version, epoch, fence-complete time, certificate,
/// contradicted flag and watermark. Runs no pass and always exits
/// [`EXIT_OK`].
pub async fn status(
    store: Arc<dyn ObjectStoreBackend>,
    keys: Option<CompatKeys>,
) -> anyhow::Result<CompatOutcome> {
    let Some(keys) = keys else {
        return Ok(CompatOutcome::refused(UNKEYED_READ_REFUSAL));
    };
    let Some((record, _version)) = read_compat(store.as_ref(), &keys).await? else {
        return Ok(render_absent("status"));
    };
    Ok(render_snapshot("status", &record, None, EXIT_OK))
}

fn render_absent(command: &str) -> CompatOutcome {
    CompatOutcome::ok(
        format!("compat {command}: sys/compat is absent; run compat init first\n"),
        json!({ "outcome": "absent" }),
    )
}

/// The per-family rendering shared by `verify` and `status`.
/// `finalization_pending` is [`finalization_pending`]: an uncontradicted
/// certificate whose watermark is not strictly past `certified_unix_ns`, the
/// condition the retired-reader gate refuses and the maintain job reports.
fn render_snapshot(
    command: &str,
    record: &sysproto::CompatRecord,
    pass_findings: Option<Vec<Value>>,
    exit_code: i32,
) -> CompatOutcome {
    let mut text = String::new();
    text.push_str(&format!(
        "compat {command}: baseline v{}.{} compat_epoch={} max_publish_lifetime_ns={}\n",
        record.baseline_release_major,
        record.baseline_release_minor,
        record.compat_epoch,
        record.max_publish_lifetime_ns,
    ));
    let mut families_json = Vec::new();
    for family in &record.families {
        let (cert_text, cert_json) = match &family.certificate {
            Some(cert) => (
                format!(
                    "certificate=v{} (certified_unix_ns={}, member_count={}, buckets_scanned={})",
                    cert.version, cert.certified_unix_ns, cert.member_count, cert.buckets_scanned
                ),
                json!({
                    "version": cert.version,
                    "certified_unix_ns": cert.certified_unix_ns,
                    "member_count": cert.member_count,
                    "newest_created_unix_ns": cert.newest_created_unix_ns,
                    "buckets_scanned": cert.buckets_scanned,
                }),
            ),
            None => ("certificate=none".to_string(), Value::Null),
        };
        let finalization_pending = finalization_pending(family);
        text.push_str(&format!(
            "  {}: active_write_version={} activated_epoch={} fence_complete_unix_ns={} \
             contradicted={} watermark_unix_ns={} {} finalization_pending={}\n",
            family.family,
            family.active_write_version,
            family.activated_epoch,
            family.fence_complete_unix_ns,
            family.contradicted,
            family.late_writes_verified_through_unix_ns,
            cert_text,
            finalization_pending,
        ));
        families_json.push(json!({
            "family": family.family,
            "active_write_version": family.active_write_version,
            "activated_epoch": family.activated_epoch,
            "activated_unix_ns": family.activated_unix_ns,
            "activated_by": family.activated_by,
            "fence_complete_unix_ns": family.fence_complete_unix_ns,
            "contradicted": family.contradicted,
            "watermark_unix_ns": family.late_writes_verified_through_unix_ns,
            "finalization_pending": finalization_pending,
            "certificate": cert_json,
        }));
    }

    let mut json = json!({
        "outcome": command,
        "baseline_release_major": record.baseline_release_major,
        "baseline_release_minor": record.baseline_release_minor,
        "compat_epoch": record.compat_epoch,
        "max_publish_lifetime_ns": record.max_publish_lifetime_ns,
        "families": families_json,
    });
    if let Some(findings) = pass_findings {
        json["late_write_passes"] = Value::Array(findings);
    }
    CompatOutcome::with_code(exit_code, text, json)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use ravel_object_store::memory::MemoryStore;

    const T0: i64 = 1_800_000_000_000_000_000;
    const HOUR_NS: i64 = 3_600 * 1_000_000_000;

    fn keys() -> CompatKeys {
        CompatKeys::from_file_keys(&[[7u8; 32]]).expect("one key")
    }

    fn init_config() -> InitConfig {
        InitConfig {
            baseline_release_major: 0,
            baseline_release_minor: 34,
            max_publish_lifetime_ns: HOUR_NS,
        }
    }

    fn store() -> Arc<dyn ObjectStoreBackend> {
        Arc::new(MemoryStore::new())
    }

    // ---- init ----

    #[tokio::test]
    async fn init_success_creates_record() {
        let store = store();
        let out = init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init runs");
        assert_eq!(out.exit_code, EXIT_OK);
        assert_eq!(out.json()["outcome"], "created");
        // The record is now present and names the rseg family.
        let families = out.json()["families"].as_array().expect("families array");
        assert!(
            families.iter().any(|f| f["family"] == FAMILY_RSEG),
            "families: {families:?}"
        );
    }

    #[tokio::test]
    async fn init_refuses_unkeyed_store() {
        let store = store();
        let out = init(store, None, T0, init_config())
            .await
            .expect("init returns a typed refusal, not an error");
        assert_eq!(out.exit_code, EXIT_REFUSED);
        assert_eq!(out.json()["outcome"], "refused");
        let reason = out.json()["reason"].as_str().expect("reason");
        assert!(
            reason.contains("unkeyed") || reason.contains("MACed"),
            "reason names the unkeyed cause: {reason}"
        );
    }

    #[tokio::test]
    async fn init_is_idempotent() {
        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("first init");
        let out = init(store, Some(keys()), T0, init_config())
            .await
            .expect("second init");
        assert_eq!(out.exit_code, EXIT_OK);
        assert_eq!(out.json()["outcome"], "already-initialized");
    }

    // ---- activate ----

    fn activate_args(terminated: bool, writer_roles: bool) -> ActivateArgs {
        ActivateArgs {
            family: FAMILY_RSEG.to_string(),
            version: 8,
            pre_baseline_processes_terminated: terminated,
            writer_roles_can_read_compat: writer_roles,
            activated_by: "operator".to_string(),
            alert_rule_tenants: Vec::new(),
            clock_skew_allowance_ns: 60 * 1_000_000_000,
        }
    }

    #[tokio::test]
    async fn activate_refuses_without_attestation() {
        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        let out = activate(
            store.clone(),
            Some(keys()),
            T0,
            WritableVersions::current(),
            activate_args(false, true),
        )
        .await
        .expect("activate returns a typed refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED);
        let reason = out.json()["reason"].as_str().expect("reason");
        assert!(
            reason.contains("pre-baseline-processes-terminated"),
            "reason names the prerequisite flag: {reason}"
        );
        assert!(
            !reason.contains("--writer-roles-can-read-compat"),
            "the writer-role attestation was given: {reason}"
        );
        // Nothing was activated: rseg stays at the baseline.
        let st = status(store, Some(keys())).await.expect("status");
        let rseg = st.json()["families"]
            .as_array()
            .expect("families")
            .iter()
            .find(|f| f["family"] == FAMILY_RSEG)
            .expect("rseg entry")
            .clone();
        assert_eq!(rseg["active_write_version"], 7);
        assert_eq!(rseg["activated_epoch"], 0);
    }

    #[tokio::test]
    async fn activate_refuses_unwritable_version() {
        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        // An earlier release's table, which does not write rseg 8.
        let out = activate(
            store,
            Some(keys()),
            T0,
            WritableVersions::current().with_family(FAMILY_RSEG, vec![7]),
            activate_args(true, true),
        )
        .await
        .expect("activate returns a typed refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED);
        let reason = out.json()["reason"].as_str().expect("reason");
        assert!(
            reason.contains("does not write"),
            "reason names the unwritable version: {reason}"
        );
    }

    #[tokio::test]
    async fn activate_success_records_attestation_in_activated_by() {
        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        let out = activate(
            store.clone(),
            Some(keys()),
            T0,
            WritableVersions::current(),
            activate_args(true, true),
        )
        .await
        .expect("activate runs");
        assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
        assert_eq!(out.json()["outcome"], "activated");
        assert_eq!(out.json()["active_write_version"], 8);
        assert_eq!(out.json()["fence_walk"]["complete"], true);
        // The attestation is recorded in activated_by.
        let st = status(store, Some(keys())).await.expect("status");
        let rseg = st.json()["families"]
            .as_array()
            .expect("families")
            .iter()
            .find(|f| f["family"] == FAMILY_RSEG)
            .expect("rseg")
            .clone();
        assert_eq!(rseg["active_write_version"], 8);
        let activated_by = rseg["activated_by"].as_str().expect("activated_by");
        assert_eq!(
            activated_by,
            "operator; attests: pre-baseline-processes-terminated, writer-roles-can-read-compat",
            "activated_by records both attestations"
        );
    }

    fn family_args(family: &str, version: u32) -> ActivateArgs {
        ActivateArgs {
            family: family.to_string(),
            version,
            ..activate_args(true, true)
        }
    }

    /// The `didx` activation order through the CLI: refused (exit 5) with the
    /// missing step until `compaction-record` is at 3 and `rewrite-record` at
    /// 2; of these activations `compaction-record 3` alone prints the
    /// binary-rollback limit, in the text and in `--json`'s
    /// `binary_rollback_limit`.
    #[tokio::test]
    async fn didx_activation_order_and_the_rollback_limit_reach_the_cli_output() {
        use ravel_catalog::compat::{FAMILY_COMPACTION_RECORD, FAMILY_DIDX, FAMILY_REWRITE_RECORD};

        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        let run = |family: &'static str, version: u32| {
            activate(
                store.clone(),
                Some(keys()),
                T0,
                WritableVersions::current(),
                family_args(family, version),
            )
        };

        let out = run(FAMILY_DIDX, 1).await.expect("typed refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED);
        let reason = out.json()["reason"].as_str().expect("reason");
        assert!(
            reason.contains("compat activate --family compaction-record --version 2"),
            "{reason}"
        );
        let out = run(FAMILY_DIDX, 0).await.expect("typed refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED);

        let out = run(FAMILY_COMPACTION_RECORD, 2).await.expect("activate");
        assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
        assert_eq!(out.json()["binary_rollback_limit"], Value::Null);
        assert!(!out.text.contains("binary rollback limit"), "{}", out.text);

        let out = run(FAMILY_COMPACTION_RECORD, 3).await.expect("activate");
        assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
        assert_eq!(
            out.json()["binary_rollback_limit"],
            COMPACTION_RECORD_3_ROLLBACK_LIMIT
        );
        assert!(
            out.text.contains(&format!(
                "binary rollback limit: {COMPACTION_RECORD_3_ROLLBACK_LIMIT}"
            )),
            "{}",
            out.text
        );

        let out = run(FAMILY_DIDX, 1).await.expect("typed refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED);
        let reason = out.json()["reason"].as_str().expect("reason");
        assert!(
            reason.contains("compat activate --family rewrite-record --version 2"),
            "{reason}"
        );
        let out = run(FAMILY_REWRITE_RECORD, 2).await.expect("activate");
        assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
        let out = run(FAMILY_DIDX, 1).await.expect("activate");
        assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
        assert_eq!(out.json()["active_write_version"], 1);
        assert_eq!(out.json()["binary_rollback_limit"], Value::Null);
    }

    /// A first `compat activate --family compaction-record --version 3` that
    /// died after its `sys/compat` write and before its fence walk finished
    /// printed nothing. The rerun resumes the walk and prints the
    /// binary-rollback limit, in the text and in `--json`; a resumed walk of
    /// `compaction-record` 2 does not.
    #[tokio::test]
    async fn rollback_limit_prints_when_a_rerun_resumes_compaction_record_3() {
        use ravel_catalog::compat::{FAMILY_COMPACTION_RECORD, activate_family};

        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        let run = |version: u32| {
            activate(
                store.clone(),
                Some(keys()),
                T0,
                WritableVersions::current(),
                family_args(FAMILY_COMPACTION_RECORD, version),
            )
        };

        for version in [2, 3] {
            // The interrupted first run: its CAS landed, its walk never ran.
            activate_family(
                store.as_ref(),
                &keys(),
                FAMILY_COMPACTION_RECORD,
                version,
                "operator",
                T0,
            )
            .await
            .expect("the first run's activation");

            let out = run(version).await.expect("rerun");
            assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
            assert_eq!(out.json()["outcome"], "resumed-pending-walk");
            assert_eq!(out.json()["active_write_version"], version);
            assert_eq!(out.json()["fence_walk"]["complete"], true);
            if version == 3 {
                assert_eq!(
                    out.json()["binary_rollback_limit"],
                    COMPACTION_RECORD_3_ROLLBACK_LIMIT
                );
                assert!(
                    out.text.contains(&format!(
                        "binary rollback limit: {COMPACTION_RECORD_3_ROLLBACK_LIMIT}"
                    )),
                    "{}",
                    out.text
                );
            } else {
                assert_eq!(out.json()["binary_rollback_limit"], Value::Null);
                assert!(!out.text.contains("binary rollback limit"), "{}", out.text);
            }
        }
    }

    /// Each activation of the rollup order prints what cannot be undone after it,
    /// when it activates and when a rerun resumes its fence walk.
    #[tokio::test]
    async fn catalog_head_3_and_rollup_1_print_what_they_make_impossible() {
        use ravel_catalog::compat::{FAMILY_CATALOG_HEAD, FAMILY_ROLLUP, activate_family};

        let head = "binary rollback limit: catalog-head is now active at 3: a build that reads \
                    only HEAD versions 1 and 2 refuses every fold, of every signal \
                    (ActiveVersionNotWritable). Activation cannot be lowered, so there is no \
                    supported rollback to such a build: roll back only to one that reads HEAD \
                    version 3. This build has no server path, schedule or command that names a \
                    rollup, the one use of HEAD version 3, so it gains nothing from this \
                    activation\n";
        let rollup = "binary rollback limit: rollup is now active at 1, and activation cannot be \
                      lowered. This build has no server path, schedule or command that builds a \
                      rollup, so it gains nothing from this activation. Before any process runs \
                      a build that builds rollups, every process that folds must run a build \
                      that carries a rollup manifest forward (#5731), and every process that \
                      runs maintenance (the erasure completion check and the catalog sweep) \
                      must run a build with #5798: an older completion check can report an \
                      erasure done while a rollup still holds the erased value. Release 0.41.0 \
                      has neither change, so do not roll back to it from then on\n";
        for resumed in [false, true] {
            let store = store();
            init(store.clone(), Some(keys()), T0, init_config())
                .await
                .expect("init");
            for (family, version, printed) in
                [(FAMILY_CATALOG_HEAD, 3, head), (FAMILY_ROLLUP, 1, rollup)]
            {
                if resumed {
                    // The interrupted first run: its CAS landed, its walk never ran.
                    activate_family(&*store, &keys(), family, version, "operator", T0)
                        .await
                        .expect("the first run's activation");
                }
                let (writable, args) = (WritableVersions::current(), family_args(family, version));
                let out = activate(store.clone(), Some(keys()), T0, writable, args).await;
                let out = out.expect("activate");
                assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
                let outcome = ["activated", "resumed-pending-walk"][usize::from(resumed)];
                assert_eq!(out.json()["outcome"], outcome);
                assert!(out.text.ends_with(printed), "{}", out.text);
                let limit = out.json()["binary_rollback_limit"].clone();
                let limit = limit.as_str().expect("a limit");
                assert_eq!(format!("binary rollback limit: {limit}\n"), printed);
            }
        }
    }

    async fn rseg_status(store: Arc<dyn ObjectStoreBackend>) -> Value {
        let st = status(store, Some(keys())).await.expect("status");
        st.json()["families"]
            .as_array()
            .expect("families")
            .iter()
            .find(|f| f["family"] == FAMILY_RSEG)
            .expect("rseg")
            .clone()
    }

    /// `--pre-baseline-processes-terminated` alone does not attest the
    /// writer-role grant: the library's `WriterRolesCannotReadCompat` refuses,
    /// and the refusal names the flag and its residual. Nothing is activated.
    #[tokio::test]
    async fn pre_baseline_attestation_alone_refuses_with_the_writer_role_reason() {
        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        let out = activate(
            store.clone(),
            Some(keys()),
            T0,
            WritableVersions::current(),
            activate_args(true, false),
        )
        .await
        .expect("activate returns a typed refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED, "json: {}", out.json());
        let reason = out.json()["reason"].as_str().expect("reason");
        assert_eq!(reason, writer_role_refusal());
        assert!(
            reason.starts_with("activate requires --writer-roles-can-read-compat:"),
            "{reason}"
        );
        assert!(
            reason.contains(
                "keeps writing the baseline version to unprovisioned paths and to buckets it \
                 first touches after the activation"
            ),
            "the refusal names the residual: {reason}"
        );
        let rseg = rseg_status(store).await;
        assert_eq!(rseg["active_write_version"], 7);
        assert_eq!(rseg["activated_epoch"], 0);
    }

    /// With neither attestation the refusal names both flags.
    #[tokio::test]
    async fn activate_without_either_attestation_names_both_flags() {
        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        let out = activate(
            store.clone(),
            Some(keys()),
            T0,
            WritableVersions::current(),
            activate_args(false, false),
        )
        .await
        .expect("activate returns a typed refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED);
        let reason = out.json()["reason"].as_str().expect("reason");
        assert!(
            reason.starts_with("activate requires --pre-baseline-processes-terminated:"),
            "{reason}"
        );
        assert!(reason.contains(&writer_role_refusal()), "{reason}");
        assert_eq!(rseg_status(store).await["active_write_version"], 7);
    }

    // ---- certify ----

    fn certify_args(version: u32) -> CertifyArgs {
        CertifyArgs {
            family: FAMILY_RSEG.to_string(),
            version,
            budget_records: None,
            max_flush_lifetime_ns: HOUR_NS,
            t_req_ns: 30 * 1_000_000_000,
            clock_skew_allowance_ns: 60 * 1_000_000_000,
        }
    }

    async fn init_and_activate(store: &Arc<dyn ObjectStoreBackend>) {
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        activate(
            store.clone(),
            Some(keys()),
            T0,
            WritableVersions::current(),
            activate_args(true, true),
        )
        .await
        .expect("activate");
    }

    #[tokio::test]
    async fn certify_refuses_before_time_gate() {
        let store = store();
        init_and_activate(&store).await;
        // now == activation time: H + P + T_req has not elapsed.
        let out = certify(store, Some(keys()), T0, certify_args(8))
            .await
            .expect("certify runs");
        assert_eq!(out.exit_code, EXIT_REFUSED);
        let reason = out.json()["reason"].as_str().expect("reason");
        assert!(
            reason.contains("time precondition"),
            "reason names the time gate: {reason}"
        );
    }

    #[tokio::test]
    async fn certify_refuses_unkeyed_store() {
        let store = store();
        let out = certify(store, None, T0, certify_args(8))
            .await
            .expect("certify returns a typed refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED);
        let reason = out.json()["reason"].as_str().expect("reason");
        assert!(reason.contains("unkeyed"), "reason: {reason}");
    }

    /// `ConcurrentCertify` is a lost conditional write on the cursor, not a
    /// lock another run holds: the reason says so and that a rerun resumes.
    #[test]
    fn concurrent_certify_reason_names_the_lost_conditional_write() {
        let reason = certify_refusal_reason(&CertifyRefusal::ConcurrentCertify);
        assert_eq!(
            reason,
            "another certify run created or replaced the certify cursor first, so this run's \
             conditional write on it failed; nothing holds the cursor, and a rerun resumes from \
             whatever cursor is there"
        );
        assert!(!reason.contains("owns"), "{reason}");
    }

    /// The full sequence through the CLI: init adopts, activate raises rseg to
    /// 8 and completes its fence walk, certify (after the time gate, over an
    /// empty corpus with nothing to migrate) writes the certificate, and
    /// verify reports it. Migration is the empty-corpus no-op here: the census
    /// finds no member below the target, which is the condition certify
    /// requires; a non-empty corpus's migration is the `maintain migrate` /
    /// server half of #4248.
    #[tokio::test]
    async fn compat_activate_migrate_certify_verify_round_trip() {
        let store = store();
        init_and_activate(&store).await;

        // Past the time gate: now = activation + 2h clears H (10m) + P (1h) +
        // T_req (30s) + skew (60s) with margin, and no provisioned bucket adds
        // a G_pre term on the empty corpus.
        let now_certify = T0 + 2 * HOUR_NS;
        let out = certify(store.clone(), Some(keys()), now_certify, certify_args(8))
            .await
            .expect("certify runs");
        assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
        assert_eq!(out.json()["outcome"], "certified");
        assert_eq!(out.json()["version"], 8);

        // verify runs the late-write pass and reports the certificate. A pass
        // that starts at the certificate's own instant leaves the watermark
        // equal to `certified_unix_ns`, which the retired-reader gate does not
        // accept, so finalization is still pending; one that starts later
        // advances the watermark past it and clears it.
        for (now_verify, pending) in [(now_certify, true), (now_certify + 1, false)] {
            let out = verify(
                store.clone(),
                Some(keys()),
                now_verify,
                Some(FAMILY_RSEG.to_string()),
                60 * 1_000_000_000,
            )
            .await
            .expect("verify runs");
            assert_eq!(out.exit_code, EXIT_OK, "json: {}", out.json());
            let rseg = out.json()["families"]
                .as_array()
                .expect("families")
                .iter()
                .find(|f| f["family"] == FAMILY_RSEG)
                .expect("rseg")
                .clone();
            assert_eq!(rseg["certificate"]["version"], 8);
            assert_eq!(rseg["certificate"]["certified_unix_ns"], now_certify);
            assert_eq!(rseg["watermark_unix_ns"], now_verify);
            assert_eq!(rseg["contradicted"], false);
            assert_eq!(rseg["finalization_pending"], pending, "rseg: {rseg}");
        }
    }

    // ---- verify / status ----

    const CERTIFIED: i64 = T0 + HOUR_NS;

    /// A store whose rseg entry carries a certificate at [`CERTIFIED`] with
    /// the given watermark and `contradicted` flag.
    async fn certified_store(watermark: i64, contradicted: bool) -> Arc<dyn ObjectStoreBackend> {
        let store = store();
        ravel_catalog::compat::create_compat(
            store.as_ref(),
            &keys(),
            sysproto::CompatRecord {
                format_version: ravel_catalog::compat::COMPAT_FORMAT_VERSION,
                families: vec![sysproto::CompatFamily {
                    family: FAMILY_RSEG.to_string(),
                    active_write_version: 8,
                    certificate: Some(sysproto::Certificate {
                        version: 8,
                        certified_unix_ns: CERTIFIED,
                        ..Default::default()
                    }),
                    late_writes_verified_through_unix_ns: watermark,
                    contradicted,
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .expect("create sys/compat");
        store
    }

    /// `finalization_pending` in `status` and `verify` is the retired-reader
    /// gate's refusal: true while an uncontradicted certificate's watermark is
    /// at or below `certified_unix_ns`, false once it is strictly past, and
    /// false for a contradicted certificate whatever its watermark. Fails a
    /// strict `<` (the equality row) and a test that ignores `contradicted`
    /// (the contradicted rows).
    #[tokio::test]
    async fn finalization_pending_matches_the_gate_at_the_boundary() {
        let cases = [
            (CERTIFIED - 1, false, true),
            (CERTIFIED, false, true),
            (CERTIFIED + 1, false, false),
            (CERTIFIED - 1, true, false),
            (CERTIFIED, true, false),
        ];
        for (watermark, contradicted, pending) in cases {
            let store = certified_store(watermark, contradicted).await;
            let label = format!("watermark {watermark} contradicted {contradicted}");

            let st = status(store.clone(), Some(keys())).await.expect("status");
            assert_eq!(
                st.json()["families"][0]["finalization_pending"],
                pending,
                "{label}"
            );
            assert!(
                st.text
                    .contains(&format!("finalization_pending={pending}\n")),
                "{label}: {}",
                st.text
            );

            // A class-A family with no entry runs a pass that changes
            // nothing, so verify renders the same record through its own path.
            let vf = verify(store, Some(keys()), T0, Some("rlog".to_string()), 0)
                .await
                .expect("verify");
            assert_eq!(
                vf.json()["families"][0]["finalization_pending"],
                pending,
                "{label}"
            );
        }
    }

    /// `verify --family` with a family outside class A refuses naming it, as
    /// `certify` does, and runs no pass.
    #[tokio::test]
    async fn verify_refuses_a_family_outside_class_a() {
        for family in ["csnap", "rseg-typo"] {
            let store = certified_store(CERTIFIED + 1, false).await;
            let before = every_object(store.as_ref()).await;
            let out = verify(store.clone(), Some(keys()), T0, Some(family.to_string()), 0)
                .await
                .expect("verify returns a refusal");
            assert_eq!(out.exit_code, EXIT_REFUSED, "{family}");
            assert!(
                out.text
                    .contains(&format!("{family} is not a class-A data family")),
                "{family}: {}",
                out.text
            );
            assert_eq!(every_object(store.as_ref()).await, before, "{family}");
        }
    }

    /// Every object's key, etag and version, for a before/after comparison.
    async fn every_object(store: &dyn ObjectStoreBackend) -> Vec<(String, String, String)> {
        let mut objects = Vec::new();
        let mut page = None;
        loop {
            let listed = store.list("", page).await.expect("list");
            objects.extend(listed.objects.into_iter().map(|meta| {
                (
                    meta.key,
                    format!("{:?}", meta.etag),
                    format!("{:?}", meta.version),
                )
            }));
            match listed.next {
                Some(next) => page = Some(next),
                None => return objects,
            }
        }
    }

    #[tokio::test]
    async fn status_refuses_unkeyed_store() {
        let store = store();
        let out = status(store, None).await.expect("status returns a refusal");
        assert_eq!(out.exit_code, EXIT_REFUSED);
    }

    #[tokio::test]
    async fn status_reports_absent_record() {
        let store = store();
        let out = status(store, Some(keys())).await.expect("status runs");
        assert_eq!(out.exit_code, EXIT_OK);
        assert_eq!(out.json()["outcome"], "absent");
    }

    #[tokio::test]
    async fn status_prints_every_family_field() {
        let store = store();
        init(store.clone(), Some(keys()), T0, init_config())
            .await
            .expect("init");
        let out = status(store, Some(keys())).await.expect("status runs");
        assert_eq!(out.exit_code, EXIT_OK);
        let families = out.json()["families"].as_array().expect("families");
        let rseg = families
            .iter()
            .find(|f| f["family"] == FAMILY_RSEG)
            .expect("rseg");
        // Every field the deliverable names is present.
        for key in [
            "active_write_version",
            "activated_epoch",
            "fence_complete_unix_ns",
            "contradicted",
            "watermark_unix_ns",
            "finalization_pending",
            "certificate",
        ] {
            assert!(rseg.get(key).is_some(), "missing {key} in {rseg}");
        }
    }
}
