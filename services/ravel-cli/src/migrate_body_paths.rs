//! `maintain migrate --body-paths`: give a tenant's stored log objects a typed
//! column for each body path it declares (ADR-5699 decision 7, issue #5762).
//!
//! The job is [`backfill_body_paths`]. This module reads `sys/compat` through
//! the [`CompatView`] ravel-server builds its own policy on, installs the
//! policy on the job's config, and prints the report.

use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use ravel_catalog::compat::{
    CompatClock, CompatError, CompatKeys, CompatView, DEFAULT_COMPAT_REFRESH_INTERVAL,
};
use ravel_logseg::BodyPathType;
use ravel_maintain::{
    BODY_PATHS_RLOG_VERSION, BodyPathsFailure, BodyPathsReport, BodyPathsSkip, BodyPathsSkipReason,
    Clock, CompactorConfig, MaintainCompatPolicy, MigrateBudget, backfill_body_paths,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_types::{Signal, TenantHash};

use crate::maintain::{MigrateSwitches, migrate_error, migration_path_name};
use crate::reencode_index::{FailedRead, LiveCompatClock, ViewRefresh, first_read};

/// Why `maintain migrate --body-paths` is refused before it touches the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BodyPathsSwitchError {
    #[error("--body-paths is for --signal logs only: no other signal has log bodies")]
    NotLogs,
    #[error(
        "--body-paths cannot be combined with --target-version: it selects objects by the body \
         paths they list, whatever their version, and writes RLOG version 6"
    )]
    WithTargetVersion,
    #[error("--body-paths cannot be combined with --family: it rewrites rlog objects only")]
    WithFamily,
    #[error(
        "--body-paths cannot be combined with --count-index-build: the job builds no count index \
         for the outputs it writes"
    )]
    WithCountIndexBuild,
    #[error(
        "--body-paths needs --tenant-hash-key-file: body paths are written only where sys/compat \
         has rlog active at version 6, and sys/compat is MAC-signed under the deployment key"
    )]
    Unkeyed,
}

/// `sys/compat` could not be read, so the job was refused before it listed
/// anything.
#[derive(Debug, thiserror::Error)]
#[error(
    "--body-paths: sys/compat could not be read (attempts: {attempts}), so nothing was listed or \
     rewritten: {cause}"
)]
pub struct BodyPathsCompatUnread {
    pub attempts: u32,
    /// The error of the last attempt that ended.
    pub cause: CompatError,
}

impl From<FailedRead> for BodyPathsCompatUnread {
    fn from(FailedRead { attempts, cause }: FailedRead) -> Self {
        BodyPathsCompatUnread { attempts, cause }
    }
}

/// `--body-paths`, given: the keys `sys/compat` is read with and the clock its
/// reads are aged against.
#[derive(Clone)]
pub struct BodyPathsSwitch {
    keys: CompatKeys,
    clock: Arc<dyn CompatClock>,
}

impl BodyPathsSwitch {
    /// The switch on the wall clock.
    pub fn new(keys: CompatKeys) -> Self {
        Self::with_clock(keys, Arc::new(LiveCompatClock))
    }

    pub fn with_clock(keys: CompatKeys, clock: Arc<dyn CompatClock>) -> Self {
        BodyPathsSwitch { keys, clock }
    }

    /// The switch from the command line: `None` without `--body-paths`, which
    /// reads no key file, and refused without one.
    pub fn from_args(
        body_paths: bool,
        key_file: Option<&Path>,
    ) -> anyhow::Result<Option<BodyPathsSwitch>> {
        if !body_paths {
            return Ok(None);
        }
        match crate::compat::load_compat_keys(key_file)? {
            Some(keys) => Ok(Some(BodyPathsSwitch::new(keys))),
            None => Err(BodyPathsSwitchError::Unkeyed.into()),
        }
    }
}

impl std::fmt::Debug for BodyPathsSwitch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BodyPathsSwitch")
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

/// Refuse the flags the job does not take.
pub(crate) fn check_flags(
    signal: Signal,
    target_version: Option<u32>,
    family: Option<&str>,
    switches: &MigrateSwitches,
) -> Result<(), BodyPathsSwitchError> {
    if signal != Signal::Logs {
        return Err(BodyPathsSwitchError::NotLogs);
    }
    if target_version.is_some() {
        return Err(BodyPathsSwitchError::WithTargetVersion);
    }
    if family.is_some() {
        return Err(BodyPathsSwitchError::WithFamily);
    }
    if switches.count_index_build.is_some() {
        return Err(BodyPathsSwitchError::WithCountIndexBuild);
    }
    Ok(())
}

/// Run the job under `config` with the store's compat policy on it, and print
/// its report to `out`. A run that stopped part way prints what it did first.
///
/// An error for a run that did not finish, [`crate::maintain::MigrateCompatRefused`]
/// when the compat policy refused it, and for one that left a bucket holding an
/// object this build cannot read or cannot rewrite.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    out: &mut dyn Write,
    store: Arc<dyn ObjectStoreBackend>,
    clock: &dyn Clock,
    config: CompactorConfig,
    switch: &BodyPathsSwitch,
    tenant: &str,
    tenant_hash: TenantHash,
    shards: u32,
    budget_records: u64,
    dry_run: bool,
) -> anyhow::Result<()> {
    let view = CompatView::new(
        Arc::clone(&store),
        switch.keys.clone(),
        Arc::clone(&switch.clock),
    );
    first_read(&view)
        .await
        .map_err(BodyPathsCompatUnread::from)?;
    let _refresh = ViewRefresh::spawn(view.clone(), DEFAULT_COMPAT_REFRESH_INTERVAL);
    let config = CompactorConfig {
        compat_policy: Some(MaintainCompatPolicy::new(view, Arc::clone(&switch.clock))),
        ..config
    };
    let budget = MigrateBudget {
        max_records: budget_records,
    };
    let result = backfill_body_paths(
        store.as_ref(),
        clock,
        &config,
        tenant_hash,
        shards,
        budget,
        dry_run,
    )
    .await;
    match result {
        Ok(report) => {
            write!(out, "{}", report_text(tenant, budget_records, &report))?;
            verdict(tenant, &report)
        }
        Err(BodyPathsFailure {
            error,
            stopped_at,
            report,
        }) => {
            // A run refused before its walk has nothing to report.
            if !report.declared.is_empty() {
                write!(out, "{}", partial_text(tenant, budget_records, &report))?;
            }
            if let Some((shard, hour)) = stopped_at {
                writeln!(out, "stopped_at: shard={shard} hour={hour}")?;
            }
            Err(migrate_error(*error, stopped_at))
        }
    }
}

/// A finished run's exit verdict. A bucket skipped for a reason a later run can
/// clear, or one the operator clears, is in the report and does not fail it.
fn verdict(tenant: &str, report: &BodyPathsReport) -> anyhow::Result<()> {
    if report.has_held_buckets() {
        anyhow::bail!(
            "migrate --body-paths left bucket(s) of tenant {tenant} that hold an object this \
             build cannot read or cannot rewrite; the skipped line(s) above with reason=held or \
             reason=unwritable_input name them. Running it again does not change that while the \
             object is there"
        );
    }
    Ok(())
}

fn type_name(ty: BodyPathType) -> &'static str {
    match ty {
        BodyPathType::Str => "str",
        BodyPathType::I64 => "i64",
        BodyPathType::Bool => "bool",
    }
}

/// The report of a run that reached its end or its budget.
fn report_text(tenant: &str, budget_records: u64, report: &BodyPathsReport) -> String {
    let mut out = format!("tenant: {tenant}\nsignal: Logs\n");
    if report.declared.is_empty() {
        out.push_str(
            "body_paths_declared: 0\n\
             # The tenant declares no body path, so nothing was listed and nothing was done.\n",
        );
        return out;
    }
    out.push_str(&figures(budget_records, report));
    out.push_str(&format!("walk_complete: {}\n", !report.budget_exhausted));
    if report.budget_exhausted {
        out.push_str(
            "# The budget is spent, so buckets may remain. The job keeps no cursor: the \
             next run starts from the first bucket and passes the finished ones at the price of \
             their footer reads.\n",
        );
    }
    if report.dry_run {
        out.push_str(
            "# Dry run: nothing was written and no claim was taken. Each to_rewrite line is a \
             bucket a run without --dry-run rewrites, unless the rewrite is refused or finds the \
             bucket claimed.\n",
        );
    }
    out
}

/// The report of a run that an error ended.
fn partial_text(tenant: &str, budget_records: u64, report: &BodyPathsReport) -> String {
    format!(
        "tenant: {tenant}\nsignal: Logs\n{}walk_complete: false\n",
        figures(budget_records, report)
    )
}

fn figures(budget_records: u64, report: &BodyPathsReport) -> String {
    let mut out = format!(
        "rlog_version: {BODY_PATHS_RLOG_VERSION}\nbudget_records: {budget_records}\n\
         body_paths_declared: {}\n",
        report.declared.len()
    );
    for path in &report.declared {
        out.push_str(&format!(
            "body_path: type={} path={:?}\n",
            type_name(path.ty),
            path.path
        ));
    }
    out.push_str(&format!(
        "buckets_examined: {}\nbuckets_up_to_date: {}\n",
        report.buckets_examined, report.buckets_up_to_date
    ));
    let (count, line) = if report.dry_run {
        ("buckets_to_rewrite", "to_rewrite")
    } else {
        ("buckets_rewritten", "rewritten")
    };
    out.push_str(&format!("{count}: {}\n", report.rewrites.len()));
    for r in &report.rewrites {
        let parts = r.parts.map(|n| format!(" parts={n}")).unwrap_or_default();
        out.push_str(&format!(
            "{line}: shard={} hour={} path={} objects={} lacking={} records={}{parts}\n",
            r.shard,
            r.ingest_hour,
            migration_path_name(r.path),
            r.objects,
            r.lacking,
            r.records
        ));
    }
    out.push_str(&format!(
        "buckets_at_column_cap: {}\n",
        report.at_column_cap.len()
    ));
    for b in &report.at_column_cap {
        out.push_str(&format!(
            "at_column_cap: shard={} hour={} objects={}\n",
            b.shard, b.ingest_hour, b.objects
        ));
    }
    if !report.at_column_cap.is_empty() {
        out.push_str(
            "# An at_column_cap object lacks only declared paths past the columns an object has. \
             A rewrite would leave them without one again, so it is not rewritten for them.\n",
        );
    }
    out.push_str(&format!("skipped_lines: {}\n", report.skipped.len()));
    for skip in &report.skipped {
        out.push_str(&skipped_line(skip));
    }
    let r = &report.requests;
    out.push_str(&format!(
        "shard_list_requests: {}\nbucket_list_requests: {}\nrecord_get_requests: {}\n\
         footer_get_requests: {}\nfooter_get_bytes: {}\n",
        r.shard_lists, r.bucket_lists, r.record_reads, r.footer_reads, r.footer_bytes
    ));
    out
}

fn skipped_line(skip: &BodyPathsSkip) -> String {
    let lacking = match skip.lacking {
        Some(n) => n.to_string(),
        None => "unread".to_string(),
    };
    let detail = match &skip.reason {
        BodyPathsSkipReason::ContestedOverlap { largest_component } => {
            format!(" largest_component={largest_component}")
        }
        BodyPathsSkipReason::MultipleRecords { records } => format!(" records={records}"),
        BodyPathsSkipReason::Claim { reason } => format!(" claim_reason={}", reason.name()),
        BodyPathsSkipReason::Cancelled { at } => format!(" checkpoint={}", at.name()),
        BodyPathsSkipReason::UnwritableInput { object_key, reason } => {
            format!(" cause={} object_key={object_key:?}", reason.name())
        }
        BodyPathsSkipReason::PartIndexRefusal { refusal } => {
            format!(" refusal={}", refusal.name())
        }
        BodyPathsSkipReason::Held(reason) => format!(" cause={:?}", reason.to_string()),
        BodyPathsSkipReason::Tombstone
        | BodyPathsSkipReason::RewriteRecord
        | BodyPathsSkipReason::ReencodeOff
        | BodyPathsSkipReason::RawBesideCompaction
        | BodyPathsSkipReason::LateCommitRecords
        | BodyPathsSkipReason::NotSealed
        | BodyPathsSkipReason::RecordSetChanged
        | BodyPathsSkipReason::ConvergedOnAnotherRecord
        | BodyPathsSkipReason::PublishAbandoned => String::new(),
    };
    format!(
        "skipped: shard={} hour={} lacking={lacking} reason={}{detail}\n",
        skip.shard,
        skip.ingest_hour,
        skip.reason.name()
    )
}
