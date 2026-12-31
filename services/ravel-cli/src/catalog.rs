//! `ravel-cli catalog` subcommands beyond `list` (ADR-0020): `fold`
//! (one-shot), `inspect` (decode HEAD, every referenced snapshot part, and
//! the rollup manifest with its parts' headers), and `verify` (re-list sealed
//! commit records and diff against the snapshot). Built strictly against
//! `ravel-catalog`'s public API.
//!
//! Every one of the three is per (tenant, signal), exactly as
//! `ravel_catalog::Catalog::fold` and the ADR-0020 resolve are: a tenant's
//! logs snapshot is a different object from its metrics snapshot, and folding
//! one leaves the other untouched. `--signal` selects which, defaulting to
//! metrics.

use std::sync::Arc;
use std::time::Duration;

use ravel_catalog::{
    COMPAT_KEY, CatalogConfig, FoldReport, KeyIndexRebuildError, KeyIndexRebuildOptions,
    KeyIndexRebuildReport, PartLimits, RefoldRequest, RollupFormatError, RollupManifest,
    RollupPartRef, SeriesIndexOverCapPart,
};
use ravel_maintain::RollupManifestUnusable;
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_proto::catalog::v1::{
    RollupPartHeader, SnapshotColumnStatsPartRef, SnapshotKeyIndexLeafRef, SnapshotRollupRef,
};
use ravel_types::{Signal, TenantHash, TenantId};
use uuid::Uuid;

use crate::maintain::SignalArg;
use crate::store::{StoreSelection, TaskCallMeter, TaskCalls, require_tenant_data_present};

/// HEAD object key (docs/catalog-and-mvcc.md key layout, frozen format).
/// Duplicated here rather than imported: `ravel-catalog` only exposes the
/// equivalent helper as `pub(crate)` (`ravel_server::fold` duplicates it the
/// same way, for the same reason).
pub(crate) fn head_key(tenant: &TenantHash, signal: Signal) -> String {
    format!("t/{}/catalog/{}/HEAD", tenant.to_hex(), signal.key_prefix())
}

/// The seal margin a fold runs with: the sum an ingest hour's end must be
/// older than before the fold trusts the hour to be sealed
/// (docs/catalog-and-mvcc.md "Sealed hours"). Reported next to the watermark so
/// an operator can see what `--max-flush-lifetime` did.
fn seal_margin_ns(config: &CatalogConfig) -> anyhow::Result<i64> {
    config
        .max_flush_lifetime_ns
        .checked_add(config.clock_skew_allowance_ns)
        .and_then(|n| n.checked_add(config.fold_safety_margin_ns))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "--max-flush-lifetime is too large: the seal margin \
                 (max_flush_lifetime + clock_skew_allowance + fold_safety_margin) \
                 overflows"
            )
        })
}

/// Folds one signal's catalog snapshot for a tenant. Returns the report and the
/// exact text it printed, so a caller (the tests) can assert on both rather
/// than on stdout.
///
/// `signal` picks which snapshot is folded. A logs or spans tenant is folded
/// only when `signal` names it: folding metrics on a logs tenant seals nothing
/// and publishes an empty metrics HEAD, leaving every logs query to re-derive
/// its snapshot by listing and reading every commit record (issue #718).
///
/// `max_flush_lifetime_ns`, when given, replaces
/// [`CatalogConfig::max_flush_lifetime_ns`] for this invocation only, moving
/// the seal margin and so the watermark this fold may advance to.
/// `clock_skew_allowance_ns` and `fold_safety_margin_ns` keep their defaults:
/// the override asserts that no writer is still flushing, not that the
/// folder's clock is exact.
///
/// `selection` is which store `--store` resolved to. It is the report's first
/// line, and a fold over a tenant prefix that holds nothing at all on the
/// defaulted memory store is refused rather than reported as a fold that
/// sealed nothing (issue #1024).
///
/// `json`, when `true`, prints the whole [`FoldReport`] as JSON instead of
/// the human-readable field-by-field report. Both forms carry every field
/// (#1598): the human-readable report used to print 10 of `FoldReport`'s
/// fields and silently omit the rest. No count is given here on purpose,
/// because the struct grows and a number in this comment goes stale without
/// anything failing;
/// `services/ravel-cli/tests/catalog_fold_report.rs` derives the expected key
/// set from `FoldReport`'s own `Serialize`, so a field added and not printed
/// fails there. (An earlier version of this comment counted the report's
/// printed LINES, three of which (`store`, `signal`, `seal_margin`) are not
/// `FoldReport` fields at all.)
#[allow(clippy::too_many_arguments)]
pub async fn fold(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    fold_with_writers_stopped(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        false,
        false,
        now_ns,
        json,
    )
    .await
}

/// [`fold`], plus `--writers-stopped` (ADR-2677 decision 1). With
/// `writers_stopped`, the fold seals through the hour bucket of `now_ns` as
/// well as every hour the seal margin seals, so the hour in progress is folded
/// now rather than once the margin has passed it. That is an assertion that no
/// writer will publish into the current hour or any earlier one: a commit
/// published into a sealed hour is folded by a later fold only until the
/// seal margin passes that hour, and after that stays invisible to queries
/// that carry no commit token until a HEAD rebuild. `now_ns` itself is not moved.
///
/// `build_key_index_leaves` sets [`CatalogConfig::build_key_index_leaves`]
/// for this fold: `catalog fold` passes `true` unless `--no-key-index-leaves`
/// is given; [`fold`] passes `false`.
#[allow(clippy::too_many_arguments)]
pub async fn fold_with_writers_stopped(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    writers_stopped: bool,
    build_key_index_leaves: bool,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    fold_with_part_cap(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        writers_stopped,
        build_key_index_leaves,
        None,
        now_ns,
        json,
    )
    .await
}

/// [`fold_with_writers_stopped`], plus `--snapshot-part-max-entries`:
/// `Some(n)` replaces [`CatalogConfig::snapshot_part_max_entries`]
/// ([`ravel_catalog::DEFAULT_SNAPSHOT_PART_MAX_ENTRIES`]) for this fold only,
/// so a part the fold writes holds at most `n` entries. `Some(0)` is refused
/// before the store is read. Both report forms name the value used.
#[allow(clippy::too_many_arguments)]
pub async fn fold_with_part_cap(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    writers_stopped: bool,
    build_key_index_leaves: bool,
    snapshot_part_max_entries: Option<usize>,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    fold_with_key_index_budget(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        writers_stopped,
        build_key_index_leaves,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        snapshot_part_max_entries,
        now_ns,
        json,
    )
    .await
}

/// [`fold_with_part_cap`], plus `--key-index-build-max-pairs`: sets
/// [`CatalogConfig::key_index_build_max_pairs`] for this fold, the pair
/// budget past which the leaf build of one part runs in several
/// passes over disjoint key8 ranges (ADR-3692 decision 5). The metrics label
/// index takes its [`CatalogConfig`] default, on.
#[allow(clippy::too_many_arguments)]
pub async fn fold_with_key_index_budget(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    writers_stopped: bool,
    build_key_index_leaves: bool,
    key_index_build_max_pairs: u64,
    snapshot_part_max_entries: Option<usize>,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    fold_with_metrics_label_index(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        writers_stopped,
        build_key_index_leaves,
        key_index_build_max_pairs,
        CatalogConfig::default().metrics_label_index,
        snapshot_part_max_entries,
        now_ns,
        json,
    )
    .await
}

/// [`fold_with_key_index_budget`], plus `--no-metrics-label-index`: sets
/// [`CatalogConfig::metrics_label_index`] for this fold (the CLI passes the
/// opt-out's negation), so with `build_key_index_leaves` a metrics fold
/// builds the `label_value` leaf from each object's LABEL_DICT (ADR-3694
/// decision 2). Without `build_key_index_leaves` it changes nothing.
#[allow(clippy::too_many_arguments)]
pub async fn fold_with_metrics_label_index(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    writers_stopped: bool,
    build_key_index_leaves: bool,
    key_index_build_max_pairs: u64,
    metrics_label_index: bool,
    snapshot_part_max_entries: Option<usize>,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    fold_with_retention_default(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        writers_stopped,
        build_key_index_leaves,
        key_index_build_max_pairs,
        metrics_label_index,
        snapshot_part_max_entries,
        None,
        now_ns,
        json,
    )
    .await
}

/// [`fold_with_metrics_label_index`], plus `--retention-default`: the
/// deployment-default retention window passed to the fold as
/// `default_retention_ns`. A tenant whose durable config record carries its
/// own `retention_ns` keeps that window; any other tenant gets this one, and
/// with it the fold's retention-frontier reconcile.
#[allow(clippy::too_many_arguments)]
pub async fn fold_with_retention_default(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    writers_stopped: bool,
    build_key_index_leaves: bool,
    key_index_build_max_pairs: u64,
    metrics_label_index: bool,
    snapshot_part_max_entries: Option<usize>,
    default_retention_ns: Option<i64>,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    fold_with_metrics_series_index(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        writers_stopped,
        build_key_index_leaves,
        key_index_build_max_pairs,
        metrics_label_index,
        CatalogConfig::default().metrics_series_index,
        snapshot_part_max_entries,
        default_retention_ns,
        now_ns,
        json,
    )
    .await
}

/// [`fold_with_retention_default`], plus `--metrics-series-index`: sets
/// [`CatalogConfig::metrics_series_index`] for this fold, so with
/// `build_key_index_leaves` and `metrics_label_index` a metrics fold also
/// builds the three series-index fields (ADR-4146 decision 2). Without both
/// it changes nothing.
#[allow(clippy::too_many_arguments)]
pub async fn fold_with_metrics_series_index(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    writers_stopped: bool,
    build_key_index_leaves: bool,
    key_index_build_max_pairs: u64,
    metrics_label_index: bool,
    metrics_series_index: bool,
    snapshot_part_max_entries: Option<usize>,
    default_retention_ns: Option<i64>,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    fold_with_refold_hours(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        writers_stopped,
        build_key_index_leaves,
        key_index_build_max_pairs,
        metrics_label_index,
        metrics_series_index,
        snapshot_part_max_entries,
        default_retention_ns,
        None,
        now_ns,
        json,
    )
    .await
}

/// [`fold_with_metrics_series_index`], plus `--refold-from-hour` and
/// `--refold-to-hour` (issue #1920): the fold re-lists the ingest hours
/// `refold_hours` names through the catalog's targeted re-fold pass
/// ([`ravel_catalog::RefoldRequest`]), including hours outside its reconcile
/// window, and the report gains the five [`RefoldFigures`] keys
/// ([`refold_figures`]).
///
/// A reversed range, one ending after the hour bucket of `now_ns`, and one
/// longer than [`refold_hours_cap`] are refused before the store is read.
/// When `refold_hours_unsealed` or `refold_hours_not_advanced` is above 0 the
/// report is printed and then [`RefoldHoursLeft`] is returned: the fold
/// itself succeeded and HEAD is published.
#[allow(clippy::too_many_arguments)]
pub async fn fold_with_refold_hours(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    writers_stopped: bool,
    build_key_index_leaves: bool,
    key_index_build_max_pairs: u64,
    metrics_label_index: bool,
    metrics_series_index: bool,
    snapshot_part_max_entries: Option<usize>,
    default_retention_ns: Option<i64>,
    refold_hours: Option<RefoldHours>,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    fold_with_series_index_cap(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        writers_stopped,
        build_key_index_leaves,
        key_index_build_max_pairs,
        metrics_label_index,
        metrics_series_index,
        CatalogConfig::default().metrics_series_index_max_ratio_ppm,
        snapshot_part_max_entries,
        default_retention_ns,
        refold_hours,
        now_ns,
        json,
    )
    .await
}

/// [`fold_with_refold_hours`], plus `--metrics-series-index-max-ratio-ppm`:
/// sets [`CatalogConfig::metrics_series_index_max_ratio_ppm`], the byte cap
/// on one part's three series-index fields, for this fold.
#[allow(clippy::too_many_arguments)]
pub async fn fold_with_series_index_cap(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    writers_stopped: bool,
    build_key_index_leaves: bool,
    key_index_build_max_pairs: u64,
    metrics_label_index: bool,
    metrics_series_index: bool,
    metrics_series_index_max_ratio_ppm: u32,
    snapshot_part_max_entries: Option<usize>,
    default_retention_ns: Option<i64>,
    refold_hours: Option<RefoldHours>,
    now_ns: i64,
    json: bool,
) -> anyhow::Result<(FoldReport, String)> {
    let refold_request = match refold_hours {
        Some(hours) => hours.request(now_ns)?,
        None => RefoldRequest::new(),
    };
    if default_retention_ns.is_some_and(|ns| ns <= 0) {
        anyhow::bail!("--retention-default must be greater than zero");
    }
    if snapshot_part_max_entries == Some(0) {
        anyhow::bail!(
            "--snapshot-part-max-entries must be at least 1 (the most entries one snapshot part \
             holds); 0 was given"
        );
    }
    let seal_through_hour = if writers_stopped {
        Some(hour_bucket(now_ns)?)
    } else {
        None
    };
    fold_core(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        seal_through_hour,
        build_key_index_leaves,
        key_index_build_max_pairs,
        metrics_label_index,
        metrics_series_index,
        metrics_series_index_max_ratio_ppm,
        snapshot_part_max_entries,
        default_retention_ns,
        &refold_request,
        now_ns,
        json,
        None,
    )
    .await
}

/// The ingest-hour bucket `now_ns` falls in.
fn hour_bucket(now_ns: i64) -> anyhow::Result<u32> {
    u32::try_from(now_ns.div_euclid(NS_PER_HOUR))
        .map_err(|_| anyhow::anyhow!("clock reading {now_ns} ns has no ingest-hour bucket"))
}

const NS_PER_HOUR: i64 = 3_600 * 1_000_000_000;

/// A catalog with provisioning enforcement on, exactly as the server's query
/// path builds one: an enforcing fold reads the tenant's real shard-generation
/// history and stamps a correct `shard_generation_count` and fan-out ceiling,
/// instead of short-circuiting to the single implicit generation 0 and
/// enumerating only `0..--shards` (ADR-0052 sections 4/5, Finding 3). Without
/// this the fold is blind to any reshard and writes an under-scanning HEAD.
pub(crate) fn enforcing_catalog(
    store: Arc<dyn ObjectStoreBackend>,
    config: CatalogConfig,
) -> Result<ravel_catalog::Catalog, ravel_catalog::CatalogError> {
    Ok(ravel_catalog::Catalog::new(store, config)?.with_provisioning_enforcement())
}

/// Why `--metrics-series-index` was refused before any fold or rebuild ran.
#[derive(Debug, thiserror::Error)]
pub enum SeriesIndexRefusal {
    /// The store holds a `sys/compat` record. Its MAC keys are not available
    /// here, so the record is not decoded: its presence alone means an active
    /// version gates what may be written.
    #[error(
        "--metrics-series-index refused: {COMPAT_KEY} exists on this store, and \
         --metrics-series-index writes key-index leaves at version 3, which no active \
         version on this store admits; activation is tracked by issue #4545"
    )]
    CompatPresent,
    /// Whether `sys/compat` exists could not be learned.
    #[error(
        "--metrics-series-index refused: could not check whether {COMPAT_KEY} exists on this \
         store: {0}"
    )]
    CompatUnknown(StoreError),
}

/// Refuses `--metrics-series-index` on a store that holds an object at
/// [`COMPAT_KEY`]: the series index writes key-index leaves at version 3, and
/// nothing can activate that version yet (#4545). Any store error other than
/// `NotFound` refuses too. With `metrics_series_index` off it issues no
/// request.
pub async fn refuse_series_index_on_compat_store(
    store: &dyn ObjectStoreBackend,
    metrics_series_index: bool,
) -> Result<(), SeriesIndexRefusal> {
    if !metrics_series_index {
        return Ok(());
    }
    match store.head(COMPAT_KEY).await {
        Ok(_) => Err(SeriesIndexRefusal::CompatPresent),
        Err(StoreError::NotFound) => Ok(()),
        Err(err) => Err(SeriesIndexRefusal::CompatUnknown(err)),
    }
}

/// The testable core of [`fold`]. `column_stats_ceiling_override`, when
/// `Some`, replaces the per-part column-statistics ceiling (normally
/// [`ravel_catalog::DEFAULT_MAX_COLUMN_STATS_BYTES`], 256 MiB) via
/// [`ravel_catalog::Catalog::set_column_stats_part_ceiling_for_test`], so a
/// test can force the degrade loop at a few kilobytes instead of a
/// multi-hundred-megabyte fixture. `fold` always passes `None`; no CLI flag
/// exposes this, exactly as `now_ns` is threaded as a plain parameter rather
/// than read from `SystemTime::now()` internally (#1598).
#[allow(clippy::too_many_arguments)]
pub async fn fold_inner(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    now_ns: i64,
    json: bool,
    column_stats_ceiling_override: Option<u64>,
) -> anyhow::Result<(FoldReport, String)> {
    fold_core(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        max_flush_lifetime_ns,
        None,
        false,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        false,
        false,
        CatalogConfig::default().metrics_series_index_max_ratio_ppm,
        None,
        None,
        &RefoldRequest::new(),
        now_ns,
        json,
        column_stats_ceiling_override,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn fold_core(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    max_flush_lifetime_ns: Option<i64>,
    seal_through_hour: Option<u32>,
    build_key_index_leaves: bool,
    key_index_build_max_pairs: u64,
    metrics_label_index: bool,
    metrics_series_index: bool,
    metrics_series_index_max_ratio_ppm: u32,
    snapshot_part_max_entries: Option<usize>,
    default_retention_ns: Option<i64>,
    refold_request: &RefoldRequest,
    now_ns: i64,
    json: bool,
    column_stats_ceiling_override: Option<u64>,
) -> anyhow::Result<(FoldReport, String)> {
    let (store, meter) = TaskCallMeter::wrap(store);
    refuse_series_index_on_compat_store(store.as_ref(), metrics_series_index).await?;
    let mut catalog_config = CatalogConfig {
        shard_count,
        build_key_index_leaves,
        key_index_build_max_pairs,
        metrics_label_index,
        metrics_series_index,
        metrics_series_index_max_ratio_ppm,
        ..CatalogConfig::default()
    };
    if let Some(ns) = max_flush_lifetime_ns {
        catalog_config.max_flush_lifetime_ns = ns;
    }
    if let Some(entries) = snapshot_part_max_entries {
        catalog_config.snapshot_part_max_entries = entries;
    }
    let part_max_entries = catalog_config.snapshot_part_max_entries;
    let reconcile_window_hours = catalog_config.fold_reconcile_window_hours;
    let seal_margin_ns = seal_margin_ns(&catalog_config)?;
    let tenant_hash = TenantId::new(tenant).hash();
    require_tenant_data_present(
        selection,
        store.as_ref(),
        "catalog fold",
        tenant,
        &tenant_hash,
    )
    .await?;
    let mut catalog = enforcing_catalog(store, catalog_config)
        .map_err(|err| anyhow::anyhow!("failed to build catalog: {err}"))?;
    if let Some(ceiling) = column_stats_ceiling_override {
        catalog.set_column_stats_part_ceiling_for_test(ceiling);
    }

    let folder_id = Uuid::new_v4();
    let report = catalog
        .fold_with_seal_through(
            &tenant_hash,
            signal.to_signal(),
            folder_id,
            now_ns,
            &[],
            default_retention_ns,
            refold_request,
            seal_through_hour,
        )
        .await
        .map_err(|err| anyhow::anyhow!("fold failed: {err}"))?;

    let figures = if refold_request.is_empty() {
        None
    } else {
        match refold_figures(
            refold_request,
            RefoldFoldOutcome::from(&report),
            reconcile_window_hours,
        ) {
            Ok(figures) => Some(figures),
            Err(err) => {
                let out = render_fold_report(
                    &report,
                    selection,
                    signal,
                    seal_margin_ns,
                    part_max_entries,
                    None,
                    &meter.calls(),
                    json,
                )?;
                print!("{out}");
                anyhow::bail!(
                    "catalog fold of tenant {tenant} signal {}: the fold itself succeeded and \
                     its HEAD is published, but the refold figures could not be computed: {err}",
                    signal_word(signal.to_signal()),
                );
            }
        }
    };
    let out = render_fold_report(
        &report,
        selection,
        signal,
        seal_margin_ns,
        part_max_entries,
        figures,
        &meter.calls(),
        json,
    )?;
    print!("{out}");
    if let Some(figures) = figures
        && figures.pending() > 0
    {
        return Err(anyhow::Error::new(RefoldHoursLeft {
            tenant: tenant.to_string(),
            signal: signal.to_signal(),
            figures,
            report,
        }));
    }
    Ok((report, out))
}

/// The process exit code `ravel-cli catalog fold` uses for a
/// [`RefoldHoursLeft`]. 1 stays every other error, and 2 is clap's usage
/// error.
pub const REFOLD_HOURS_LEFT_EXIT: i32 = 3;

/// `--refold-from-hour` and `--refold-to-hour`: an inclusive range of
/// ingest-hour buckets (hours since the Unix epoch).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefoldHours {
    pub from_hour: u32,
    pub to_hour: u32,
}

/// The most hours one `--refold-from-hour`/`--refold-to-hour` range may name:
/// the per-fold cap of the catalog's targeted re-fold pass, which re-lists the
/// oldest that many and remembers nothing between folds, so a longer range
/// would re-list the same oldest hours on every run.
pub fn refold_hours_cap() -> u32 {
    CatalogConfig::default().frontier_reconcile_max_hours
}

impl RefoldHours {
    /// The request this range makes of a fold at `now_ns`. Refuses a reversed
    /// range, one longer than [`refold_hours_cap`], and one ending after the
    /// hour bucket of `now_ns`, an hour that has not begun.
    pub fn request(self, now_ns: i64) -> anyhow::Result<RefoldRequest> {
        let RefoldHours { from_hour, to_hour } = self;
        if from_hour > to_hour {
            anyhow::bail!(
                "--refold-from-hour {from_hour} is later than --refold-to-hour {to_hour}; \
                 the range is inclusive and runs oldest first"
            );
        }
        let hours = u64::from(to_hour - from_hour) + 1;
        let cap = refold_hours_cap();
        if hours > u64::from(cap) {
            anyhow::bail!(
                "--refold-from-hour {from_hour} through --refold-to-hour {to_hour} names {hours} \
                 hours, more than the {cap} one fold re-lists; split the range into runs of at \
                 most {cap} hours"
            );
        }
        let now_hour = hour_bucket(now_ns)?;
        if to_hour > now_hour {
            anyhow::bail!(
                "--refold-to-hour {to_hour} is later than the current ingest hour {now_hour}: \
                 that hour has not begun"
            );
        }
        Ok(RefoldRequest::from_hours(from_hour..=to_hour))
    }
}

/// The five figures `--refold-from-hour`/`--refold-to-hour` add to the fold
/// report. Every requested hour is in exactly one of the last four, so they
/// sum to `asked`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefoldFigures {
    /// Hours requested.
    pub asked: u64,
    /// Requested hours this fold re-listed.
    pub relisted: u64,
    /// Sealed requested hours below the reconcile window of a fold that
    /// advanced the watermark that its targeted pass did not re-list: no
    /// snapshot entry names them, or the retention frontier pass listed them.
    /// Nothing is left to do for them.
    pub not_named: u64,
    /// Requested hours above the watermark, which the seal margin has not
    /// passed yet.
    pub unsealed: u64,
    /// Sealed requested hours a fold that did not advance the watermark did
    /// not show re-listed: hours an earlier `--writers-stopped` fold holds
    /// open, and hours no snapshot entry names, which the report does not
    /// tell apart.
    pub not_advanced: u64,
}

impl RefoldFigures {
    /// Requested hours a later run of the same command can still re-list.
    pub fn pending(&self) -> u64 {
        self.unsealed + self.not_advanced
    }
}

/// The report keys of the five figures, in the order both report forms print
/// them.
fn refold_figure_lines(figures: RefoldFigures) -> [(&'static str, u64); 5] {
    [
        ("refold_hours_asked", figures.asked),
        ("refold_hours_relisted", figures.relisted),
        ("refold_hours_not_named", figures.not_named),
        ("refold_hours_unsealed", figures.unsealed),
        ("refold_hours_not_advanced", figures.not_advanced),
    ]
}

/// The part of a [`FoldReport`] [`refold_figures`] reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefoldFoldOutcome {
    pub previous_watermark_hour: Option<u32>,
    pub watermark_hour: Option<u32>,
    pub rebuilt: bool,
    pub refold_hours_reconciled: usize,
}

impl From<&FoldReport> for RefoldFoldOutcome {
    fn from(report: &FoldReport) -> Self {
        Self {
            previous_watermark_hour: report.previous_watermark_hour,
            watermark_hour: report.watermark_hour,
            rebuilt: report.rebuilt,
            refold_hours_reconciled: report.refold_hours_reconciled,
        }
    }
}

impl RefoldFoldOutcome {
    fn advanced(&self) -> bool {
        matches!(
            (self.previous_watermark_hour, self.watermark_hour),
            (Some(previous), Some(current)) if current > previous
        )
    }
}

/// Sorts each of `requested` into one [`RefoldFigures`] cause for the fold
/// that produced `outcome`.
///
/// Requested hours above the watermark are unsealed. A first fold or a
/// rebuild derives every hour at or below its watermark from the commit
/// layout, so it re-lists every sealed requested hour. A fold that advanced
/// the watermark lists every hour from `lo` (`previous watermark -
/// reconcile_window_hours`) through the new watermark, named or empty, and
/// its targeted pass re-lists `refold_hours_reconciled` requested hours below
/// `lo`; the rest below `lo` are not named. Any other fold re-lists only what
/// its targeted pass reports, and every other sealed requested hour is not
/// advanced: such a fold runs the targeted pass with the hours an earlier
/// `--writers-stopped` fold holds open excluded and the hours no snapshot
/// entry names dropped, and the report does not say which of the two an
/// unlisted hour is.
///
/// Refuses, rather than clamps, a `refold_hours_reconciled` the requested
/// hours cannot account for, and any result whose causes do not sum to
/// `asked`.
pub fn refold_figures(
    requested: &RefoldRequest,
    outcome: RefoldFoldOutcome,
    reconcile_window_hours: u32,
) -> anyhow::Result<RefoldFigures> {
    let asked = requested.len() as u64;
    let count = |keep: &dyn Fn(u32) -> bool| requested.hours().filter(|h| keep(*h)).count() as u64;
    let reconciled = outcome.refold_hours_reconciled as u64;
    let sealed = outcome
        .watermark_hour
        .map_or(0, |watermark| count(&|h| h <= watermark));
    let unsealed = asked - sealed;
    let (relisted, not_named, not_advanced) =
        match (outcome.previous_watermark_hour, outcome.watermark_hour) {
            (None, Some(_)) => (sealed, 0, 0),
            (_, Some(_)) if outcome.rebuilt => (sealed, 0, 0),
            (Some(previous), Some(watermark)) if outcome.advanced() => {
                let lo = previous.saturating_sub(reconcile_window_hours);
                let in_window = count(&|h| (lo..=watermark).contains(&h));
                let below = count(&|h| h < lo);
                let not_named = below.checked_sub(reconciled).ok_or_else(|| {
                    anyhow::anyhow!(
                        "refold_hours_reconciled {reconciled} is more than the {below} requested \
                         hours below the reconcile window floor {lo} (refold_hours_asked \
                         {asked}, watermark_hour {watermark})"
                    )
                })?;
                (reconciled + in_window, not_named, 0)
            }
            _ => {
                let not_advanced = sealed.checked_sub(reconciled).ok_or_else(|| {
                    anyhow::anyhow!(
                        "refold_hours_reconciled {reconciled} is more than the {sealed} sealed \
                         requested hours (refold_hours_asked {asked}, watermark_hour {:?})",
                        outcome.watermark_hour
                    )
                })?;
                (reconciled, 0, not_advanced)
            }
        };
    let figures = RefoldFigures {
        asked,
        relisted,
        not_named,
        unsealed,
        not_advanced,
    };
    let sum = [relisted, not_named, unsealed, not_advanced]
        .into_iter()
        .try_fold(0u64, u64::checked_add);
    if sum != Some(asked) {
        anyhow::bail!(
            "refold_hours_relisted {relisted}, refold_hours_not_named {not_named}, \
             refold_hours_unsealed {unsealed} and refold_hours_not_advanced {not_advanced} do \
             not sum to refold_hours_asked {asked}"
        );
    }
    Ok(figures)
}

/// `catalog fold --refold-from-hour/--refold-to-hour` left requested hours a
/// later run of the same command can re-list: `refold_hours_unsealed` or
/// `refold_hours_not_advanced` is above 0. Returned after the report is
/// printed and HEAD is published; `ravel-cli` exits
/// [`REFOLD_HOURS_LEFT_EXIT`] on it.
#[derive(Debug)]
pub struct RefoldHoursLeft {
    pub tenant: String,
    pub signal: Signal,
    pub figures: RefoldFigures,
    pub report: FoldReport,
}

impl std::fmt::Display for RefoldHoursLeft {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let RefoldFigures {
            asked,
            relisted,
            not_named,
            unsealed,
            not_advanced,
        } = self.figures;
        write!(
            f,
            "catalog fold of tenant {} signal {}: {} of the {asked} requested hours are not \
             re-listed yet (refold_hours_relisted {relisted}). The fold itself succeeded and \
             its HEAD is published.",
            self.tenant,
            signal_word(self.signal),
            self.figures.pending(),
        )?;
        if unsealed > 0 {
            let watermark = self
                .report
                .watermark_hour
                .map_or_else(|| "none".to_string(), |hour| hour.to_string());
            write!(
                f,
                " refold_hours_unsealed {unsealed}: those hours are above watermark_hour \
                 {watermark}, so the seal margin has not passed them; run the same command \
                 again once the seal margin passes them."
            )?;
        }
        if not_advanced > 0 {
            write!(
                f,
                " refold_hours_not_advanced {not_advanced}: this fold did not advance the \
                 watermark, and the report does not show those hours re-listed; run the same \
                 command again once its fold can advance the watermark: normally within the \
                 hour, when the next hour seals, and after a --writers-stopped fold, once the \
                 seal margin passes the watermark that fold raised."
            )?;
        }
        if not_named > 0 {
            write!(
                f,
                " refold_hours_not_named {not_named}: no snapshot entry names those hours, or \
                 the retention frontier pass listed them; they need nothing."
            )?;
        }
        Ok(())
    }
}

impl std::error::Error for RefoldHoursLeft {}

/// Add [`TaskCalls::FIELD`] to a JSON report, refusing one that has it.
fn insert_task_calls(value: &mut serde_json::Value, calls: &TaskCalls) -> anyhow::Result<()> {
    let calls = serde_json::to_value(calls)
        .map_err(|err| anyhow::anyhow!("failed to serialize the store calls: {err}"))?;
    let Some(obj) = value.as_object_mut() else {
        anyhow::bail!("the report did not serialize to a JSON object");
    };
    if obj.insert(TaskCalls::FIELD.to_string(), calls).is_some() {
        anyhow::bail!(
            "the report now has a `{0}` field, which collides with the report-level key of the \
             same name; rename one of them",
            TaskCalls::FIELD
        );
    }
    Ok(())
}

/// Renders a [`FoldReport`] either as JSON (`json: true`) or as the
/// human-readable field-by-field report (`json: false`). Both forms print
/// every field on the struct: a reader without `--json` must never be
/// missing a counter the JSON form carries (#1598).
#[allow(clippy::too_many_arguments)]
fn render_fold_report(
    report: &FoldReport,
    selection: StoreSelection,
    signal: SignalArg,
    seal_margin_ns: i64,
    snapshot_part_max_entries: usize,
    refold: Option<RefoldFigures>,
    calls: &TaskCalls,
    json: bool,
) -> anyhow::Result<String> {
    if json {
        // stdout must be ONE JSON document: `--json | jq .put_requests` is the
        // whole point of the flag, and a `store:` line above the body makes
        // every consumer skip a first line by undocumented convention. The
        // store selection still has to be visible (#1024), so it becomes a
        // field instead: `jq .store` reads `memory (default)`, which is harder
        // to miss than a header line, not easier.
        let mut value = serde_json::to_value(report)
            .map_err(|err| anyhow::anyhow!("failed to serialize fold report: {err}"))?;
        let header = selection.header();
        let store_value = header.strip_prefix("store: ").unwrap_or(&header);
        match value.as_object_mut() {
            Some(obj) => {
                // The three lines the human report carries that are not
                // `FoldReport` fields. All three belong in the machine-readable
                // form too: `--json` exists for a harness reading these
                // counters, and a report that does not say WHICH signal was
                // folded cannot be filed against a tenant that has more than
                // one.
                let seal_margin = humantime::format_duration(Duration::from_nanos(
                    u64::try_from(seal_margin_ns).unwrap_or(0),
                ))
                .to_string();
                for (key, value) in [
                    ("store", store_value.to_string()),
                    ("signal", signal_word(signal.to_signal()).to_string()),
                    ("seal_margin", seal_margin),
                ] {
                    // Refuse rather than overwrite. These three are not
                    // `FoldReport` fields today; if the struct ever gains one
                    // of these names, silently replacing its value would make
                    // `--json` disagree with the human report about a real
                    // counter, which is the class of drift this flag exists to
                    // end.
                    if obj
                        .insert(key.to_string(), serde_json::Value::String(value))
                        .is_some()
                    {
                        anyhow::bail!(
                            "FoldReport now has a `{key}` field, which collides with the \
                             report-level key of the same name; rename one of them"
                        );
                    }
                }
            }
            // `FoldReport` is a struct, so this is unreachable today. Fail
            // loudly rather than silently dropping the store from the output.
            None => anyhow::bail!("fold report did not serialize to a JSON object"),
        }
        if let Some(obj) = value.as_object_mut()
            && obj
                .insert(
                    "snapshot_part_max_entries".to_string(),
                    serde_json::Value::from(snapshot_part_max_entries),
                )
                .is_some()
        {
            anyhow::bail!(
                "FoldReport now has a `snapshot_part_max_entries` field, which collides with the \
                 report-level key of the same name; rename one of them"
            );
        }
        if let Some(figures) = refold {
            for (key, figure) in refold_figure_lines(figures) {
                if let Some(obj) = value.as_object_mut()
                    && obj
                        .insert(key.to_string(), serde_json::Value::from(figure))
                        .is_some()
                {
                    anyhow::bail!(
                        "FoldReport now has a `{key}` field, which collides with the \
                         report-level key of the same name; rename one of them"
                    );
                }
            }
        }
        insert_task_calls(&mut value, calls)?;
        let body = serde_json::to_string_pretty(&value)
            .map_err(|err| anyhow::anyhow!("failed to serialize fold report: {err}"))?;
        return Ok(format!("{body}\n"));
    }
    let mut out = String::new();
    out.push_str(&format!("{}\n", selection.header()));
    out.push_str(&format!("signal: {}\n", signal_word(signal.to_signal())));
    out.push_str(&format!("no_op: {}\n", report.no_op));
    out.push_str(&format!("rebuilt: {}\n", report.rebuilt));
    out.push_str(&format!(
        "previous_watermark_hour: {:?}\n",
        report.previous_watermark_hour
    ));
    out.push_str(&format!("watermark_hour: {:?}\n", report.watermark_hour));
    out.push_str(&format!(
        "seal_margin: {}\n",
        humantime::format_duration(Duration::from_nanos(
            u64::try_from(seal_margin_ns).unwrap_or(0)
        ))
    ));
    out.push_str(&format!(
        "seal_through_hour: {:?}\n",
        report.seal_through_hour
    ));
    out.push_str(&format!(
        "snapshot_part_max_entries: {snapshot_part_max_entries}\n"
    ));
    out.push_str(&format!("buckets_folded: {}\n", report.buckets_folded));
    out.push_str(&format!("entry_count: {}\n", report.entry_count));
    out.push_str(&format!("part_bytes: {}\n", report.part_bytes));
    out.push_str(&format!("parts_total: {}\n", report.parts_total));
    out.push_str(&format!("parts_reused: {}\n", report.parts_reused));
    out.push_str(&format!("list_requests: {}\n", report.list_requests));
    out.push_str(&format!("get_requests: {}\n", report.get_requests));
    out.push_str(&format!("put_requests: {}\n", report.put_requests));
    out.push_str(&format!("postings_built: {}\n", report.postings_built));
    out.push_str(&format!("postings_bytes: {}\n", report.postings_bytes));
    out.push_str(&format!(
        "column_stats_part_objects_built: {}\n",
        report.column_stats_part_objects_built
    ));
    out.push_str(&format!(
        "column_stats_dictionaries_dropped: {}\n",
        report.column_stats_dictionaries_dropped
    ));
    out.push_str(&format!(
        "layout_drift_count: {}\n",
        report.layout_drift_count
    ));
    out.push_str(&format!(
        "frontier_hours_reconciled: {}\n",
        report.frontier_hours_reconciled
    ));
    out.push_str(&format!(
        "frontier_hours_deferred: {}\n",
        report.frontier_hours_deferred
    ));
    out.push_str(&format!(
        "refold_hours_reconciled: {}\n",
        report.refold_hours_reconciled
    ));
    if let Some(figures) = refold {
        for (key, figure) in refold_figure_lines(figures) {
            out.push_str(&format!("{key}: {figure}\n"));
        }
    }
    out.push_str(&format!("stamped_records: {}\n", report.stamped_records));
    out.push_str(&format!("stamped_entries: {}\n", report.stamped_entries));
    out.push_str(&format!(
        "key_index_ranged_gets: {}\n",
        report.key_index_ranged_gets
    ));
    out.push_str(&format!(
        "key_index_bytes_read: {}\n",
        report.key_index_bytes_read
    ));
    out.push_str(&format!(
        "key_index_leaves_written: {}\n",
        report.key_index_leaves_written
    ));
    out.push_str(&format!(
        "key_index_leaf_bytes_written: {}\n",
        report.key_index_leaf_bytes_written
    ));
    out.push_str(&format!(
        "key_index_uncovered_entries: {}\n",
        report.key_index_uncovered_entries
    ));
    out.push_str(&format!(
        "key_index_sections_read: {}\n",
        report.key_index_sections_read
    ));
    out.push_str(&format!(
        "key_index_entries_carried: {}\n",
        report.key_index_entries_carried
    ));
    out.push_str(&format!(
        "key_index_build_passes: {}\n",
        report.key_index_build_passes
    ));
    out.push_str(&format!(
        "key_index_pair_budget: {}\n",
        report.key_index_pair_budget
    ));
    // The same object `--json` carries, keys in name order.
    let field_pairs = serde_json::to_string(&report.key_index_field_pairs)
        .map_err(|err| anyhow::anyhow!("failed to serialize key_index_field_pairs: {err}"))?;
    out.push_str(&format!("key_index_field_pairs: {field_pairs}\n"));
    out.push_str(&format!(
        "key_index_switch_off_over_leaves: {}\n",
        report.key_index_switch_off_over_leaves
    ));
    out.push_str(&format!(
        "key_index_parts_missing_declared_leaves: {}\n",
        report.key_index_parts_missing_declared_leaves
    ));
    out.push_str(&format!(
        "key_index_leaf_gets: {}\n",
        report.key_index_leaf_gets
    ));
    out.push_str(&format!(
        "key_index_carry_peak_held_bytes: {}\n",
        report.key_index_carry_peak_held_bytes
    ));
    out.push_str(&format!(
        "metrics_label_index_parts_over_cap: {}\n",
        report.metrics_label_index_parts_over_cap
    ));
    out.push_str(&format!(
        "metrics_series_index_parts_over_cap: {}\n",
        report.metrics_series_index_parts_over_cap
    ));
    push_over_cap_parts(
        &mut out,
        "metrics_series_index_over_cap_parts",
        &report.metrics_series_index_over_cap_parts,
    );
    out.push_str(&format!(
        "metrics_label_index_parts_erasure_gated: {}\n",
        report.metrics_label_index_parts_erasure_gated
    ));
    out.push_str(&format!(
        "metrics_label_index_erasure_list_requests: {}\n",
        report.metrics_label_index_erasure_list_requests
    ));
    out.push_str(&format!("sealed_part_puts: {}\n", report.sealed_part_puts));
    out.push_str(&format!(
        "sealed_day_leaf_puts: {}\n",
        report.sealed_day_leaf_puts
    ));
    out.push_str(&format!(
        "sealed_day_previous_leaf_gets: {}\n",
        report.sealed_day_previous_leaf_gets
    ));
    out.push_str(&format!(
        "key_index_unchanged_section_gets: {}\n",
        report.key_index_unchanged_section_gets
    ));
    out.push_str(&format!(
        "newer_part_peek_gets: {}\n",
        report.newer_part_peek_gets
    ));
    out.push_str(&format!(
        "commit_record_gets: {}\n",
        report.commit_record_gets
    ));
    out.push_str(&format!(
        "rollup_manifest_gets: {}\n",
        report.rollup_manifest_gets
    ));
    out.push_str(&format!(
        "rollup_verify_gets: {}\n",
        report.rollup_verify_gets
    ));
    out.push_str(&format!(
        "rollup_list_requests: {}\n",
        report.rollup_list_requests
    ));
    out.push_str(&format!(
        "rollup_manifest_puts: {}\n",
        report.rollup_manifest_puts
    ));
    out.push_str(&format!("head_digest: {}\n", report.head_digest));
    // The same array `--json` carries.
    let retired_hours = serde_json::to_string(&report.retired_hours)
        .map_err(|err| anyhow::anyhow!("failed to serialize retired_hours: {err}"))?;
    out.push_str(&format!("retired_hours: {retired_hours}\n"));
    out.push_str(&calls.text());
    Ok(out)
}

/// `catalog fold --rebuild-key-index` (ADR-2707 decision 4, "Lifecycle"):
/// attaches key-index leaves to the parts in the signal's HEAD that lack a
/// ref for a declared field, or for `field` only, without re-encoding any
/// part. See [`ravel_catalog::Catalog::rebuild_key_index`].
///
/// It seals no hour and reads no commit record, so `--writers-stopped`,
/// which the command accepts as the plain fold's assertion, has nothing to
/// change here and is not passed in. On an error that leaves earlier batches
/// published, the partial report is printed before the error is returned, so
/// what landed is never silent.
#[allow(clippy::too_many_arguments)]
pub async fn rebuild_key_index(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    field: Option<String>,
    batch_entries: u64,
    metrics_label_index: bool,
    json: bool,
) -> anyhow::Result<(KeyIndexRebuildReport, String)> {
    rebuild_key_index_at_budget(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        field,
        batch_entries,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        None,
        metrics_label_index,
        json,
    )
    .await
}

/// [`rebuild_key_index`], plus `--key-index-build-max-pairs`, which sets
/// [`CatalogConfig::key_index_build_max_pairs`], the pair budget the repair
/// builds each part under, and `--key-index-repair-hold-bytes`, which sets
/// [`CatalogConfig::key_index_repair_hold_bytes`], the section bytes the
/// repair keeps for one part across its passes (`None` derives it from the
/// pair budget).
#[allow(clippy::too_many_arguments)]
pub async fn rebuild_key_index_at_budget(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    field: Option<String>,
    batch_entries: u64,
    key_index_build_max_pairs: u64,
    key_index_repair_hold_bytes: Option<u64>,
    metrics_label_index: bool,
    json: bool,
) -> anyhow::Result<(KeyIndexRebuildReport, String)> {
    rebuild_key_index_with_series_index(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        field,
        batch_entries,
        key_index_build_max_pairs,
        key_index_repair_hold_bytes,
        metrics_label_index,
        CatalogConfig::default().metrics_series_index,
        json,
    )
    .await
}

/// [`rebuild_key_index_at_budget`], plus `--metrics-series-index`, which sets
/// [`CatalogConfig::metrics_series_index`]
/// ([`rebuild_key_index_outcome_with_series_index`]).
#[allow(clippy::too_many_arguments)]
pub async fn rebuild_key_index_with_series_index(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    field: Option<String>,
    batch_entries: u64,
    key_index_build_max_pairs: u64,
    key_index_repair_hold_bytes: Option<u64>,
    metrics_label_index: bool,
    metrics_series_index: bool,
    json: bool,
) -> anyhow::Result<(KeyIndexRebuildReport, String)> {
    rebuild_key_index_with_series_index_cap(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        field,
        batch_entries,
        key_index_build_max_pairs,
        key_index_repair_hold_bytes,
        metrics_label_index,
        metrics_series_index,
        CatalogConfig::default().metrics_series_index_max_ratio_ppm,
        json,
    )
    .await
}

/// [`rebuild_key_index_with_series_index`], plus
/// `--metrics-series-index-max-ratio-ppm`, which sets
/// [`CatalogConfig::metrics_series_index_max_ratio_ppm`], the byte cap on one
/// part's three series-index fields.
#[allow(clippy::too_many_arguments)]
pub async fn rebuild_key_index_with_series_index_cap(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    field: Option<String>,
    batch_entries: u64,
    key_index_build_max_pairs: u64,
    key_index_repair_hold_bytes: Option<u64>,
    metrics_label_index: bool,
    metrics_series_index: bool,
    metrics_series_index_max_ratio_ppm: u32,
    json: bool,
) -> anyhow::Result<(KeyIndexRebuildReport, String)> {
    let (result, out) = rebuild_key_index_outcome_with_series_index(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        field,
        batch_entries,
        key_index_build_max_pairs,
        key_index_repair_hold_bytes,
        metrics_label_index,
        metrics_series_index,
        metrics_series_index_max_ratio_ppm,
        json,
    )
    .await?;
    print!("{out}");
    result
        .map(|report| (report, out))
        .map_err(|err| anyhow::anyhow!("key-index rebuild failed for tenant {tenant:?}: {err}"))
}

/// The testable core of [`rebuild_key_index`]: the rebuild's own result and
/// the text the command prints for it, which is empty for an error that
/// carries no report (one raised before any batch ran).
/// `metrics_label_index` sets [`CatalogConfig::metrics_label_index`], without
/// which a metrics rebuild is refused. Builds at the default pair budget.
#[allow(clippy::too_many_arguments)]
pub async fn rebuild_key_index_outcome(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    field: Option<String>,
    batch_entries: u64,
    metrics_label_index: bool,
    json: bool,
) -> anyhow::Result<(Result<KeyIndexRebuildReport, KeyIndexRebuildError>, String)> {
    rebuild_key_index_outcome_at_budget(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        field,
        batch_entries,
        ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS,
        None,
        metrics_label_index,
        json,
    )
    .await
}

/// [`rebuild_key_index_outcome`] at the pair budget
/// `key_index_build_max_pairs`, which sets
/// [`CatalogConfig::key_index_build_max_pairs`], and the section hold cap
/// `key_index_repair_hold_bytes`, which sets
/// [`CatalogConfig::key_index_repair_hold_bytes`].
#[allow(clippy::too_many_arguments)]
pub async fn rebuild_key_index_outcome_at_budget(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    field: Option<String>,
    batch_entries: u64,
    key_index_build_max_pairs: u64,
    key_index_repair_hold_bytes: Option<u64>,
    metrics_label_index: bool,
    json: bool,
) -> anyhow::Result<(Result<KeyIndexRebuildReport, KeyIndexRebuildError>, String)> {
    rebuild_key_index_outcome_with_series_index(
        store,
        selection,
        tenant,
        shard_count,
        signal,
        field,
        batch_entries,
        key_index_build_max_pairs,
        key_index_repair_hold_bytes,
        metrics_label_index,
        CatalogConfig::default().metrics_series_index,
        CatalogConfig::default().metrics_series_index_max_ratio_ppm,
        json,
    )
    .await
}

/// [`rebuild_key_index_outcome_at_budget`], plus `--metrics-series-index`,
/// which sets [`CatalogConfig::metrics_series_index`]: with it and
/// `metrics_label_index` a metrics rebuild also attaches the three
/// series-index fields (ADR-4146 decision 2) to every part that lacks them,
/// under the byte cap `metrics_series_index_max_ratio_ppm`
/// ([`CatalogConfig::metrics_series_index_max_ratio_ppm`]).
#[allow(clippy::too_many_arguments)]
pub async fn rebuild_key_index_outcome_with_series_index(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    shard_count: u32,
    signal: SignalArg,
    field: Option<String>,
    batch_entries: u64,
    key_index_build_max_pairs: u64,
    key_index_repair_hold_bytes: Option<u64>,
    metrics_label_index: bool,
    metrics_series_index: bool,
    metrics_series_index_max_ratio_ppm: u32,
    json: bool,
) -> anyhow::Result<(Result<KeyIndexRebuildReport, KeyIndexRebuildError>, String)> {
    let (store, meter) = TaskCallMeter::wrap(store);
    refuse_series_index_on_compat_store(store.as_ref(), metrics_series_index).await?;
    let tenant_hash = TenantId::new(tenant).hash();
    require_tenant_data_present(
        selection,
        store.as_ref(),
        "catalog fold --rebuild-key-index",
        tenant,
        &tenant_hash,
    )
    .await?;
    let catalog = enforcing_catalog(
        store,
        CatalogConfig {
            shard_count,
            key_index_build_max_pairs,
            key_index_repair_hold_bytes,
            metrics_label_index,
            metrics_series_index,
            metrics_series_index_max_ratio_ppm,
            ..CatalogConfig::default()
        },
    )
    .map_err(|err| anyhow::anyhow!("failed to build catalog: {err}"))?;
    let options = KeyIndexRebuildOptions {
        field,
        batch_entries,
    };
    let result = catalog
        .rebuild_key_index(&tenant_hash, signal.to_signal(), &options)
        .await;
    let report = match &result {
        Ok(report) => Some(report),
        Err(err) => err.report(),
    };
    let out = match report {
        Some(report) => render_rebuild_report(report, selection, signal, &meter.calls(), json)?,
        None => String::new(),
    };
    Ok((result, out))
}

/// Renders a [`KeyIndexRebuildReport`] as JSON or as `name: value` lines,
/// `largest_unindexed_part_entries` first after the store and signal: it bounds what one attempt can
/// cost when a part exceeds `--batch-entries`.
pub fn render_rebuild_report(
    report: &KeyIndexRebuildReport,
    selection: StoreSelection,
    signal: SignalArg,
    calls: &TaskCalls,
    json: bool,
) -> anyhow::Result<String> {
    if json {
        let mut value = serde_json::to_value(report)
            .map_err(|err| anyhow::anyhow!("failed to serialize rebuild report: {err}"))?;
        let header = selection.header();
        let store_value = header.strip_prefix("store: ").unwrap_or(&header);
        let Some(obj) = value.as_object_mut() else {
            anyhow::bail!("rebuild report did not serialize to a JSON object");
        };
        for (key, value) in [
            ("store", store_value.to_string()),
            ("signal", signal_word(signal.to_signal()).to_string()),
        ] {
            if obj
                .insert(key.to_string(), serde_json::Value::String(value))
                .is_some()
            {
                anyhow::bail!(
                    "KeyIndexRebuildReport now has a `{key}` field, which collides with the \
                     report-level key of the same name; rename one of them"
                );
            }
        }
        insert_task_calls(&mut value, calls)?;
        let body = serde_json::to_string_pretty(&value)
            .map_err(|err| anyhow::anyhow!("failed to serialize rebuild report: {err}"))?;
        return Ok(format!("{body}\n"));
    }
    let mut out = String::new();
    out.push_str(&format!("{}\n", selection.header()));
    out.push_str(&format!("signal: {}\n", signal_word(signal.to_signal())));
    out.push_str(&format!(
        "largest_unindexed_part_entries: {}\n",
        report.largest_unindexed_part_entries
    ));
    out.push_str(&format!("fields: {}\n", report.fields.join(",")));
    out.push_str(&format!("parts_unindexed: {}\n", report.parts_unindexed));
    out.push_str(&format!("parts_rebuilt: {}\n", report.parts_rebuilt));
    out.push_str(&format!("parts_deferred: {}\n", report.parts_deferred));
    out.push_str(&format!(
        "parts_with_refused_leaves: {}\n",
        report.parts_with_refused_leaves
    ));
    out.push_str(&format!("leaves_written: {}\n", report.leaves_written));
    out.push_str(&format!(
        "leaf_bytes_written: {}\n",
        report.leaf_bytes_written
    ));
    out.push_str(&format!(
        "section_bytes_read: {}\n",
        report.section_bytes_read
    ));
    out.push_str(&format!("ranged_gets: {}\n", report.ranged_gets));
    out.push_str(&format!(
        "footer_phase_ranged_gets: {}\n",
        report.footer_phase_ranged_gets
    ));
    out.push_str(&format!(
        "footer_phase_bytes_read: {}\n",
        report.footer_phase_bytes_read
    ));
    out.push_str(&format!(
        "section_phase_ranged_gets: {}\n",
        report.section_phase_ranged_gets
    ));
    out.push_str(&format!(
        "section_phase_bytes_read: {}\n",
        report.section_phase_bytes_read
    ));
    out.push_str(&format!(
        "key_index_build_max_pairs: {}\n",
        report.key_index_build_max_pairs
    ));
    out.push_str(&format!(
        "section_hold_cap_bytes: {}\n",
        report.section_hold_cap_bytes
    ));
    out.push_str(&format!(
        "section_hold_entries: {}\n",
        report.section_hold_entries
    ));
    out.push_str(&format!(
        "section_hold_peak_bytes: {}\n",
        report.section_hold_peak_bytes
    ));
    out.push_str(&format!("passes: {}\n", report.passes));
    out.push_str(&format!(
        "passes_per_field: {}\n",
        field_counts(&report.passes_per_field)
    ));
    out.push_str(&format!("sections_read: {}\n", report.sections_read));
    out.push_str(&format!(
        "field_pairs: {}\n",
        field_counts(&report.field_pairs)
    ));
    out.push_str(&format!("leaf_prefix_gets: {}\n", report.leaf_prefix_gets));
    out.push_str(&format!(
        "leaf_prefix_bytes_read: {}\n",
        report.leaf_prefix_bytes_read
    ));
    out.push_str(&format!(
        "uncovered_entries: {}\n",
        report.uncovered_entries
    ));
    out.push_str(&format!("parts_over_cap: {}\n", report.parts_over_cap));
    out.push_str(&format!(
        "series_index_parts_over_cap: {}\n",
        report.series_index_parts_over_cap
    ));
    push_over_cap_parts(
        &mut out,
        "series_index_over_cap_parts",
        &report.series_index_over_cap_parts,
    );
    out.push_str(&format!(
        "parts_erasure_gated: {}\n",
        report.parts_erasure_gated
    ));
    out.push_str(&format!(
        "erasure_list_requests: {}\n",
        report.erasure_list_requests
    ));
    out.push_str(&format!(
        "erasure_get_requests: {}\n",
        report.erasure_get_requests
    ));
    out.push_str(&format!("attempt_count: {}\n", report.attempt_count));
    for (i, attempt) in (1u64..).zip(&report.attempts) {
        // Only the batch that stopped the run is listed past `attempt_count`.
        let stopped = if i > report.attempt_count {
            " (stopped before publish)"
        } else {
            ""
        };
        out.push_str(&format!(
            "attempt {i}{stopped}: parts={} part_gets={} ranged_gets={} \
             footer_phase_ranged_gets={} section_phase_ranged_gets={} passes={} \
             sections_read={} leaf_puts={} head_cas_tries={} parts_published={}\n",
            attempt.parts,
            attempt.part_gets,
            attempt.ranged_gets,
            attempt.footer_phase_ranged_gets,
            attempt.section_phase_ranged_gets,
            attempt.passes,
            attempt.sections_read,
            attempt.leaf_puts,
            attempt.head_cas_tries,
            attempt.parts_published
        ));
    }
    out.push_str(&calls.text());
    Ok(out)
}

/// One `key: part=...` line per over-cap part, or `key: 0` when there is
/// none. A byte-cap part gives `leaf_bytes` and `field_bytes`, a body-ceiling
/// part `body_bytes` and `body_ceiling`; whichever pair is absent is omitted.
fn push_over_cap_parts(out: &mut String, key: &str, parts: &[SeriesIndexOverCapPart]) {
    if parts.is_empty() {
        out.push_str(&format!("{key}: 0\n"));
        return;
    }
    for part in parts {
        let mut line = format!("{key}: part={}", part.part_blake3);
        if let Some(leaf_bytes) = part.leaf_bytes {
            line.push_str(&format!(" leaf_bytes={leaf_bytes}"));
        }
        line.push_str(&format!(" cap={}", part.cap));
        if let Some(field_bytes) = &part.field_bytes {
            line.push_str(&format!(" field_bytes={}", field_counts(field_bytes)));
        }
        if let Some(body_bytes) = part.body_bytes {
            line.push_str(&format!(" body_bytes={body_bytes}"));
        }
        if let Some(body_ceiling) = part.body_ceiling {
            line.push_str(&format!(" body_ceiling={body_ceiling}"));
        }
        line.push_str(&format!(
            " field_pairs={} classes={} series={}\n",
            field_counts(&part.field_pairs),
            part.classes,
            part.series
        ));
        out.push_str(&line);
    }
}

/// `name=count` pairs joined by commas, in field name order; `none` for an
/// empty map.
fn field_counts(counts: &std::collections::BTreeMap<String, u64>) -> String {
    if counts.is_empty() {
        return "none".to_string();
    }
    counts
        .iter()
        .map(|(field, count)| format!("{field}={count}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// The word for a stamp entry's `declared_type` tag (ADR-0090's
/// `TypedAttrColumnType` numbers), `UNKNOWN` for a number it does not define.
fn declared_type_word(tag: u32) -> &'static str {
    use ravel_types::declared_stats::{
        TYPED_ATTR_COLUMN_TYPE_BOOL, TYPED_ATTR_COLUMN_TYPE_BYTES, TYPED_ATTR_COLUMN_TYPE_F64,
        TYPED_ATTR_COLUMN_TYPE_I64, TYPED_ATTR_COLUMN_TYPE_STR, TYPED_ATTR_COLUMN_TYPE_UNSPECIFIED,
    };
    match tag {
        TYPED_ATTR_COLUMN_TYPE_UNSPECIFIED => "UNSPECIFIED",
        TYPED_ATTR_COLUMN_TYPE_STR => "STR",
        TYPED_ATTR_COLUMN_TYPE_I64 => "I64",
        TYPED_ATTR_COLUMN_TYPE_BOOL => "BOOL",
        TYPED_ATTR_COLUMN_TYPE_BYTES => "BYTES",
        TYPED_ATTR_COLUMN_TYPE_F64 => "F64",
        _ => "UNKNOWN",
    }
}

fn stamp_value_text(value: Option<&ravel_proto::commit::v1::DeclaredColumnStatValue>) -> String {
    use ravel_proto::commit::v1::declared_column_stat_value::Kind;
    match value.map(|v| v.kind.as_ref()) {
        None => "ABSENT".to_string(),
        Some(None) => "EMPTY".to_string(),
        Some(Some(Kind::I64(v))) => v.to_string(),
        Some(Some(Kind::B(b))) => b.to_string(),
    }
}

/// Field 7 as the inspectors print it: the exact decimal of a 16-byte
/// little-endian two's complement value, `INVALID(<n> bytes)` for any other
/// nonzero length, `ABSENT` when empty.
fn sum_wide_text(sum_wide: &[u8]) -> String {
    match <[u8; 16]>::try_from(sum_wide) {
        Ok(bytes) => i128::from_le_bytes(bytes).to_string(),
        Err(_) if sum_wide.is_empty() => "ABSENT".to_string(),
        Err(_) => format!("INVALID({} bytes)", sum_wide.len()),
    }
}

/// One declared-column stamp entry (ADR-0873, with ADR-4628's fields 6 to 8)
/// as it sits on the wire, not as a reader validates it: an entry a reader
/// drops still prints, and each absent field prints `ABSENT`, never `0`.
pub fn declared_stamp_entry_text(entry: &ravel_proto::commit::v1::DeclaredColumnMinMax) -> String {
    format!(
        "name={:?} declared_type={} ({}) min={} max={} null_count={} sum={} sum_wide={} \
         zero_count={}",
        entry.name,
        entry.declared_type,
        declared_type_word(entry.declared_type),
        stamp_value_text(entry.min.as_ref()),
        stamp_value_text(entry.max.as_ref()),
        entry.null_count,
        entry
            .sum
            .map_or_else(|| "ABSENT".to_string(), |s| s.to_string()),
        sum_wide_text(&entry.sum_wide),
        entry
            .zero_count
            .map_or_else(|| "ABSENT".to_string(), |z| z.to_string()),
    )
}

/// A carrier's stamp lines, each prefixed with `indent`: one `stamp[i]:` line
/// per wire entry, then `stamp: entries=<wire count> kept=<kept>`, where
/// `kept` is what the carrier's reader keeps (`covered().len()` of
/// `read_commit_record`, `read_compaction_part` or `read_snapshot_entry`).
pub fn declared_stamp_lines(
    entries: &[ravel_proto::commit::v1::DeclaredColumnMinMax],
    kept: usize,
    indent: &str,
) -> Vec<String> {
    let mut lines: Vec<String> = entries
        .iter()
        .enumerate()
        .map(|(i, entry)| format!("{indent}stamp[{i}]: {}", declared_stamp_entry_text(entry)))
        .collect();
    lines.push(format!(
        "{indent}stamp: entries={} kept={kept}",
        entries.len()
    ));
    lines
}

/// The catalog-side mirror of a stamp entry as its commit-side twin, field
/// for field, so one formatter prints both.
pub fn catalog_stamp_entry_to_commit(
    entry: &ravel_proto::catalog::v1::DeclaredColumnMinMax,
) -> ravel_proto::commit::v1::DeclaredColumnMinMax {
    use ravel_proto::catalog::v1::declared_column_stat_value::Kind as CatalogKind;
    use ravel_proto::commit::v1::DeclaredColumnStatValue;
    use ravel_proto::commit::v1::declared_column_stat_value::Kind;
    let value = |v: &ravel_proto::catalog::v1::DeclaredColumnStatValue| DeclaredColumnStatValue {
        kind: v.kind.as_ref().map(|k| match k {
            CatalogKind::I64(v) => Kind::I64(*v),
            CatalogKind::B(b) => Kind::B(*b),
        }),
    };
    ravel_proto::commit::v1::DeclaredColumnMinMax {
        name: entry.name.clone(),
        declared_type: entry.declared_type,
        min: entry.min.as_ref().map(value),
        max: entry.max.as_ref().map(value),
        null_count: entry.null_count,
        sum: entry.sum,
        sum_wide: entry.sum_wide.clone(),
        zero_count: entry.zero_count,
    }
}

/// A snapshot entry's stamp lines: [`declared_stamp_lines`] over its field 15,
/// with `kept` from `ravel_catalog::read_snapshot_entry`.
pub fn snapshot_entry_stamp_lines(
    entry: &ravel_proto::catalog::v1::SnapshotEntry,
    indent: &str,
) -> Vec<String> {
    let wire: Vec<_> = entry
        .declared_column_stats
        .iter()
        .map(catalog_stamp_entry_to_commit)
        .collect();
    let kept = ravel_catalog::read_snapshot_entry(entry).covered().len();
    declared_stamp_lines(&wire, kept, indent)
}

/// The per-part census `catalog inspect` prints under `entries (decoded):`.
/// `stamped` counts entries with at least one stamp entry; each `with_`
/// figure counts entries having at least one stamp entry that carries that
/// field on the wire.
pub fn snapshot_stamp_census_line(entries: &[ravel_proto::catalog::v1::SnapshotEntry]) -> String {
    let count = |pred: &dyn Fn(&ravel_proto::catalog::v1::DeclaredColumnMinMax) -> bool| {
        entries
            .iter()
            .filter(|e| e.declared_column_stats.iter().any(pred))
            .count()
    };
    format!(
        "    stamps: entries={} stamped={} with_sum={} with_sum_wide={} with_zero_count={}",
        entries.len(),
        count(&|_| true),
        count(&|s| s.sum.is_some()),
        count(&|s| !s.sum_wide.is_empty()),
        count(&|s| s.zero_count.is_some()),
    )
}

/// The data object key a snapshot entry names, derived the way the catalog
/// derives it for a fetch: level 0 is an ingest object keyed by its writer
/// identity and content hash; level 1 is a compaction or rewrite part, whose
/// `writer_id` carries the input-set hash and `writer_epoch` the part index.
/// `Err` holds why the key cannot be derived from this entry.
fn snapshot_entry_data_key(
    tenant_hash: &TenantHash,
    signal: Signal,
    entry: &ravel_proto::catalog::v1::SnapshotEntry,
) -> Result<String, String> {
    let content_hash: [u8; 32] = entry
        .content_hash
        .as_slice()
        .try_into()
        .map_err(|_| format!("content_hash is {} bytes, not 32", entry.content_hash.len()))?;
    match entry.level {
        0 => {
            let writer_id: [u8; 16] = entry
                .writer_id
                .as_slice()
                .try_into()
                .map_err(|_| format!("writer_id is {} bytes, not 16", entry.writer_id.len()))?;
            ravel_commit::keys::data_key(
                tenant_hash,
                signal,
                entry.shard,
                Uuid::from_bytes(writer_id),
                entry.writer_epoch,
                entry.writer_seq,
                &content_hash,
            )
            .map_err(|err| err.to_string())
        }
        1 => {
            let input_set_hash: [u8; 32] = entry.writer_id.as_slice().try_into().map_err(|_| {
                format!(
                    "level 1 writer_id is {} bytes, not 32",
                    entry.writer_id.len()
                )
            })?;
            let part_index = u32::try_from(entry.writer_epoch)
                .map_err(|_| format!("part index {} exceeds u32", entry.writer_epoch))?;
            ravel_commit::keys::l1_part_key(
                tenant_hash,
                signal,
                entry.shard,
                entry.ingest_hour_bucket,
                &hex::encode(&input_set_hash[..8]),
                part_index,
                &hex::encode(&content_hash[..8]),
            )
            .map_err(|err| err.to_string())
        }
        other => Err(format!("level {other} is neither 0 nor 1")),
    }
}

/// One snapshot entry under `catalog inspect --entries`: its identity and
/// data object key, then its stamp lines. A key that cannot be derived
/// prints as `UNDERIVABLE(<reason>)` and the listing goes on.
fn snapshot_entry_lines(
    index: usize,
    tenant_hash: &TenantHash,
    signal: Signal,
    entry: &ravel_proto::catalog::v1::SnapshotEntry,
) -> Vec<String> {
    let key = match snapshot_entry_data_key(tenant_hash, signal, entry) {
        Ok(key) => key,
        Err(reason) => format!("UNDERIVABLE({reason})"),
    };
    let mut lines = vec![format!(
        "      entry[{index}] level={} shard={} ingest_hour_bucket={} writer_id={} \
         writer_epoch={} writer_seq={} key={key}",
        entry.level,
        entry.shard,
        entry.ingest_hour_bucket,
        hex::encode(&entry.writer_id),
        entry.writer_epoch,
        entry.writer_seq,
    )];
    lines.extend(snapshot_entry_stamp_lines(entry, "        "));
    lines
}

pub async fn inspect(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    signal: SignalArg,
    json: bool,
    entries: bool,
) -> anyhow::Result<()> {
    if json {
        let value = render_inspect_json(store, selection, tenant, signal).await?;
        let body = serde_json::to_string_pretty(&value)
            .map_err(|err| anyhow::anyhow!("failed to serialize the HEAD report: {err}"))?;
        println!("{body}");
        return Ok(());
    }
    let mut out = String::new();
    let result =
        render_inspect_with_entries(store, selection, tenant, signal, entries, &mut out).await;
    // Print whatever was rendered even on error: a part fetch/decode failure
    // partway through must not discard the HEAD fields and every earlier
    // part's ref this call already rendered -- an operator inspecting a
    // damaged catalog needs exactly that partial output, not just the error
    // string for the one part that failed.
    print!("{out}");
    result
}

/// Decodes the tenant's HEAD for `signal` and every referenced snapshot part into
/// the human-readable report `inspect` prints, appending into `out` as it
/// goes so a failure partway through still leaves everything rendered so far
/// in `out` for the caller to print. Returns `Err` (with `out` still holding
/// everything rendered before the failure) on a fetch/decode error; `inspect`
/// is a thin wrapper that always prints `out`, then propagates the result.
///
/// A multi-part HEAD (epic EH multi-part fold) carries more than one snapshot
/// part, each covering a disjoint `[min_hour, watermark_hour]` hour range
/// (docs/catalog-and-mvcc.md, ADR-0063). The report lists every part with its
/// range and the total part count; a single-part HEAD is the special case of
/// one part whose range starts at hour 0.
///
/// A part whose header names a tenant other than `tenant` fails the command
/// before its entries are decoded (ADR-0050 §2). Nothing counts it: the
/// isolation-breach counter lives on a server's `Catalog`, and this command
/// holds none.
///
/// A HEAD that names a rollup manifest (field 14, ADR-0118) gets the manifest
/// and each rollup part's header after the snapshot parts. A snapshot part
/// that fails the command ends it before the manifest is read.
pub async fn render_inspect(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    signal: SignalArg,
    out: &mut String,
) -> anyhow::Result<()> {
    render_inspect_with_entries(store, selection, tenant, signal, false, out).await
}

/// [`render_inspect`], and with `entries` (`catalog inspect --entries`) each
/// decoded entry's identity and stamp lines under its part's census line.
pub async fn render_inspect_with_entries(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    signal: SignalArg,
    entries: bool,
    out: &mut String,
) -> anyhow::Result<()> {
    let tenant_hash = TenantId::new(tenant).hash();
    out.push_str(&format!("{}\n", selection.header()));
    require_tenant_data_present(
        selection,
        store.as_ref(),
        "catalog inspect",
        tenant,
        &tenant_hash,
    )
    .await?;
    let key = head_key(&tenant_hash, signal.to_signal());

    let head_bytes = match store.get(&key, GetRange::Full).await {
        Ok(outcome) => outcome.data,
        Err(err) => {
            out.push_str(&format!("HEAD at {key} is absent or unreadable: {err}\n"));
            return Ok(());
        }
    };
    let head = ravel_catalog::decode_head(&head_bytes)
        .map_err(|err| anyhow::anyhow!("HEAD at {key} is corrupt: {err}"))?;

    out.push_str(&format!("format_version: {}\n", head.format_version));
    out.push_str(&format!(
        "tenant_hash: {}\n",
        hex::encode(&head.tenant_hash)
    ));
    // Both the word and the numeric proto value: the word is what an operator
    // reads, the number is what is actually on the object, and the two differing
    // from the `--signal` that was asked for is itself the finding.
    out.push_str(&format!(
        "signal: {} ({})\n",
        head_signal_word(head.signal),
        head.signal
    ));
    out.push_str(&format!("shard_count: {}\n", head.shard_count));
    out.push_str(&format!("watermark_hour: {}\n", head.watermark_hour));
    out.push_str(&format!(
        "folder_id: {}\n",
        format_uuid_bytes(&head.folder_id)
    ));
    out.push_str(&format!("created_unix_ns: {}\n", head.created_unix_ns));
    out.push_str(&format!(
        "rollups (field 14): {}\n",
        format_rollup_ref(head.rollups.as_ref())
    ));
    out.push_str(&format!("parts: {}\n", head.parts.len()));

    let limits = PartLimits::default();
    for (index, part_ref) in head.parts.iter().enumerate() {
        // The hour range is read from the HEAD-level ref (its `min_hour` is
        // mirrored from the covering part header, ADR-0063), so the range is
        // reported even before the part object is fetched and decoded.
        out.push_str(&format!(
            "  part[{index}] range={}..={} key={} blake3={} size={} entry_count={}\n",
            part_ref.min_hour,
            part_ref.watermark_hour,
            part_ref.key,
            hex::encode(&part_ref.blake3),
            part_ref.size,
            part_ref.entry_count
        ));
        // Before the fetch, for the same reason the `range=` line above is:
        // `part_ref.column_stats` comes from the HEAD protobuf already in hand
        // and needs neither the object nor a successful decode. Emitting it
        // after the `?`-returning fetch would omit the line entirely for a part
        // whose object is missing or corrupt, which is the omitted-line-versus-
        // unset-field ambiguity this output exists to remove, on exactly the
        // parts worth inspecting.
        out.push_str(&format!(
            "    column_stats (field 7): {}\n",
            format_column_stats_part_ref(part_ref.column_stats.as_ref())
        ));
        format_key_index_refs(&part_ref.key_index, out);
        out.push_str(&format!(
            "    retired_hours (field 9): {}\n",
            format_retired_hours(&part_ref.retired_hours)
        ));
        let got = store
            .get(&part_ref.key, GetRange::Full)
            .await
            .map_err(|err| anyhow::anyhow!("failed to fetch part {}: {err}", part_ref.key))?;
        let decoded = ravel_catalog::decode_part_for_tenant(&tenant_hash, &got.data, &limits)
            .map_err(|err| match err {
                ravel_catalog::PartTenantError::ForeignTenant { expected, actual } => {
                    anyhow::anyhow!(
                        "part {} names tenant {actual}, expected {expected}: refusing to decode \
                         a foreign part",
                        part_ref.key
                    )
                }
                ravel_catalog::PartTenantError::Corrupt(err) => {
                    anyhow::anyhow!("part {} is corrupt: {err}", part_ref.key)
                }
            })?;
        out.push_str(&format!(
            "    header: format_version={} min_hour={} watermark_hour={} shard_count={} entry_count={} entries_uncompressed_len={}\n",
            decoded.header.format_version,
            decoded.header.min_hour,
            decoded.header.watermark_hour,
            decoded.header.shard_count,
            decoded.header.entry_count,
            decoded.header.entries_uncompressed_len
        ));
        out.push_str(&format!(
            "    entries (decoded): {}\n",
            decoded.entries.len()
        ));
        out.push_str(&snapshot_stamp_census_line(&decoded.entries));
        out.push('\n');
        if entries {
            for (i, entry) in decoded.entries.iter().enumerate() {
                for line in snapshot_entry_lines(i, &tenant_hash, signal.to_signal(), entry) {
                    out.push_str(&line);
                    out.push('\n');
                }
            }
        }
    }
    if let Some(reference) = &head.rollups {
        render_rollups(store.as_ref(), &tenant_hash, reference, out).await?;
    }
    Ok(())
}

/// One GET of the rollup manifest `reference` names, checked against the
/// reference's size and blake3 and against `tenant_hash`, and decoded.
///
/// The causes are the ones the catalog sweep reports. Its own reader is
/// private to ravel-maintain and takes that crate's read gate.
pub(crate) async fn read_rollup_manifest(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    reference: &SnapshotRollupRef,
) -> Result<RollupManifest, RollupManifestUnusable> {
    let data = match store.get(&reference.key, GetRange::Full).await {
        Ok(got) => got.data,
        Err(StoreError::NotFound) => return Err(RollupManifestUnusable::NotFound),
        Err(err) => return Err(RollupManifestUnusable::GetFailed(err)),
    };
    let actual = data.len() as u64;
    if actual != reference.size {
        return Err(RollupManifestUnusable::SizeMismatch {
            expected: reference.size,
            actual,
        });
    }
    if blake3::hash(&data).as_bytes().as_slice() != reference.blake3.as_slice() {
        return Err(RollupManifestUnusable::HashMismatch);
    }
    let manifest = ravel_catalog::decode_rollup_manifest(&data).map_err(|err| {
        if err.is_newer_format_version() {
            return RollupManifestUnusable::NewerVersion(err);
        }
        match err {
            RollupFormatError::ChecksumMismatch { .. } => {
                RollupManifestUnusable::ChecksumMismatch(err)
            }
            _ => RollupManifestUnusable::Undecodable(err),
        }
    })?;
    if manifest.tenant_hash != tenant_hash.0 {
        return Err(RollupManifestUnusable::ForeignTenant {
            actual: hex::encode(manifest.tenant_hash),
        });
    }
    Ok(manifest)
}

/// Appends the rollup manifest `reference` names, and the header of each part
/// it lists, to `out`.
///
/// Prints no row, no sample value and no label value: a rollup row holds raw
/// sample values and this output is pasted into tickets. The dictionary and
/// the rows are not fetched, only each part's header
/// ([`read_rollup_part_header`]).
///
/// A manifest that cannot be used is one line with its cause, then the error.
/// A part that cannot be used is one line under its reference; the parts and
/// days after it are still printed, and the error comes at the end.
async fn render_rollups(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    reference: &SnapshotRollupRef,
    out: &mut String,
) -> anyhow::Result<()> {
    let manifest = match read_rollup_manifest(store, tenant_hash, reference).await {
        Ok(manifest) => manifest,
        Err(unusable) => {
            out.push_str(&format!(
                "rollup manifest: UNUSABLE cause={}: {unusable}\n",
                unusable.cause()
            ));
            return Err(match unusable {
                RollupManifestUnusable::ForeignTenant { actual } => anyhow::anyhow!(
                    "rollup manifest {} names tenant {actual}, expected {}: refusing to print a \
                     foreign manifest",
                    reference.key,
                    tenant_hash.to_hex()
                ),
                other => anyhow::anyhow!(
                    "rollup manifest {} cannot be used ({}): {other}",
                    reference.key,
                    other.cause()
                ),
            });
        }
    };
    out.push_str(&format!("rollup manifest: days={}\n", manifest.days.len()));
    let no_source = ravel_catalog::rollup_coverage_digest(&[]);
    let mut parts = 0usize;
    let mut unusable_parts = 0usize;
    for (day_index, day) in manifest.days.iter().enumerate() {
        let digests: Vec<Option<&[u8; 32]>> = day
            .coverage_digests
            .iter()
            .map(|digest| (Some(*digest) != no_source).then_some(digest))
            .collect();
        out.push_str(&format!(
            "  rollup_day[{day_index}] day={} ({}) ingest_hours={}..={} hours_with_sources={}/{} \
             parts={}\n",
            utc_date(day.day),
            day.day,
            day.min_ingest_hour,
            day.max_ingest_hour,
            digests.iter().flatten().count(),
            digests.len(),
            day.parts.len()
        ));
        let digests: Vec<String> = digests
            .iter()
            .enumerate()
            .map(|(hour, digest)| match digest {
                Some(digest) => format!("{hour:02}={}", hex::encode(&digest[..8])),
                None => format!("{hour:02}=EMPTY"),
            })
            .collect();
        out.push_str(&format!("    coverage_digests: {}\n", digests.join(" ")));
        for (part_index, part_ref) in day.parts.iter().enumerate() {
            parts += 1;
            out.push_str(&format!(
                "    rollup_part[{part_index}] key={} blake3={} size={} series_ids={}..={} \
                 dictionary_offset={} dictionary_len={} row_index_offset={} row_index_len={}\n",
                part_ref.key,
                hex::encode(part_ref.blake3),
                part_ref.size,
                hex::encode(part_ref.first_series_id.0),
                hex::encode(part_ref.last_series_id.0),
                part_ref.dictionary_offset,
                part_ref.dictionary_len,
                part_ref.row_index_offset,
                part_ref.row_index_len
            ));
            match read_rollup_part_header(store, tenant_hash, part_ref).await {
                Ok(header) => out.push_str(&format!(
                    "      header: {}\n",
                    format_rollup_part_header(&header)
                )),
                Err(reason) => {
                    unusable_parts += 1;
                    out.push_str(&format!("      header: UNUSABLE: {reason:#}\n"));
                }
            }
        }
    }
    if unusable_parts > 0 {
        anyhow::bail!(
            "{unusable_parts} of the {parts} parts that rollup manifest {} lists cannot be used; \
             each has an UNUSABLE line in the report",
            reference.key
        );
    }
    Ok(())
}

/// One ranged GET of a rollup part's envelope and header: the bytes before the
/// dictionary, whose offset the manifest gives. Checks the object's size
/// against the manifest, the header's checksum and the header's tenant. The
/// part's blake3 covers bytes this does not read, so it is not checked.
async fn read_rollup_part_header(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    part_ref: &RollupPartRef,
) -> anyhow::Result<RollupPartHeader> {
    let got = match store
        .get(
            &part_ref.key,
            GetRange::Range(0, part_ref.dictionary_offset),
        )
        .await
    {
        Ok(got) => got,
        Err(StoreError::NotFound) => anyhow::bail!("not found: the store does not hold it"),
        Err(err) => anyhow::bail!("its GET failed: {err}"),
    };
    if got.total_size != part_ref.size {
        anyhow::bail!(
            "it is {} bytes long and the manifest names {}",
            got.total_size,
            part_ref.size
        );
    }
    let header = decode_rollup_part_header(&got.data).map_err(|err| {
        if err.is_newer_format_version() {
            anyhow::anyhow!("a newer build wrote it: {err}")
        } else {
            anyhow::anyhow!("its header does not decode: {err}")
        }
    })?;
    if header.tenant_hash != tenant_hash.0 {
        anyhow::bail!(
            "its header names tenant {}, expected {}: refusing to print a foreign part",
            hex::encode(&header.tenant_hash),
            tenant_hash.to_hex()
        );
    }
    Ok(header)
}

/// Decodes the envelope and header of a rollup part from exactly the bytes
/// before its dictionary (docs/catalog-and-mvcc.md, "Rollup objects"). The
/// content hashes of `hour_sources` are not checked, since only their count is
/// printed. ravel-catalog exports a decoder of the whole part only.
fn decode_rollup_part_header(bytes: &[u8]) -> Result<RollupPartHeader, RollupFormatError> {
    use prost::Message;

    let (prefix, rest) = bytes
        .split_first_chunk::<12>()
        .ok_or(RollupFormatError::Truncated)?;
    let [m0, m1, m2, m3, version, r0, r1, r2, l0, l1, l2, l3] = *prefix;
    if [m0, m1, m2, m3] != ravel_catalog::ROLLUP_PART_MAGIC {
        return Err(RollupFormatError::BadMagic);
    }
    if version != ravel_catalog::ROLLUP_PART_FORMAT_VERSION {
        return Err(RollupFormatError::UnsupportedVersion {
            object: "rollup part",
            version: u32::from(version),
        });
    }
    if [r0, r1, r2] != [0; 3] {
        return Err(RollupFormatError::ReservedNonZero);
    }
    let (header, _) = rest
        .split_last_chunk::<4>()
        .ok_or(RollupFormatError::Truncated)?;
    if header.len() as u64 != u64::from(u32::from_le_bytes([l0, l1, l2, l3])) {
        return Err(RollupFormatError::SectionBounds { section: "header" });
    }
    let (checked, crc) = bytes
        .split_last_chunk::<4>()
        .ok_or(RollupFormatError::Truncated)?;
    if crc32c::crc32c(checked) != u32::from_le_bytes(*crc) {
        return Err(RollupFormatError::ChecksumMismatch { section: "header" });
    }
    let header =
        RollupPartHeader::decode(header).map_err(|err| RollupFormatError::ProtoDecode {
            section: "header",
            detail: err.to_string(),
        })?;
    if header.format_version != u32::from(version) {
        return Err(RollupFormatError::HeaderVersionMismatch {
            header: header.format_version,
            envelope: version,
        });
    }
    if header.signal != ravel_commit::signal::to_proto(Signal::Metrics) as u32 {
        return Err(RollupFormatError::NotMetrics(header.signal));
    }
    if header.resolution_seconds != ravel_catalog::ROLLUP_RESOLUTION_SECONDS {
        return Err(RollupFormatError::UnsupportedResolution(
            header.resolution_seconds,
        ));
    }
    if header.day > ravel_catalog::ROLLUP_MAX_DAY {
        return Err(RollupFormatError::DayOutOfRange(header.day));
    }
    if header.min_ingest_hour > header.max_ingest_hour {
        return Err(RollupFormatError::IngestHoursInverted {
            min: header.min_ingest_hour,
            max: header.max_ingest_hour,
        });
    }
    let lengths = [
        ("tenant_hash", 16, header.tenant_hash.len()),
        ("first_series_id", 16, header.first_series_id.len()),
        ("last_series_id", 16, header.last_series_id.len()),
        (
            "hour_sources",
            ravel_catalog::ROLLUP_HOURS_PER_DAY,
            header.hour_sources.len(),
        ),
    ];
    for (field, expected, actual) in lengths {
        if actual != expected {
            return Err(RollupFormatError::BadLen {
                field,
                expected,
                actual,
            });
        }
    }
    Ok(header)
}

/// A rollup part's header fields on one line. Each event hour's sources, a
/// list of content hashes, print as their count.
fn format_rollup_part_header(header: &RollupPartHeader) -> String {
    let sources: Vec<String> = header
        .hour_sources
        .iter()
        .map(|hour| hour.content_hash.len().to_string())
        .collect();
    format!(
        "format_version={} signal={} day={} ({}) resolution_seconds={} series_count={} \
         series_ids={}..={} dictionary_len={} row_index_len={} rows_len={} ingest_hours={}..={} \
         sources_per_hour={}",
        header.format_version,
        head_signal_word(header.signal),
        utc_date(header.day),
        header.day,
        header.resolution_seconds,
        header.series_count,
        hex::encode(&header.first_series_id),
        hex::encode(&header.last_series_id),
        header.dictionary_len,
        header.row_index_len,
        header.rows_len,
        header.min_ingest_hour,
        header.max_ingest_hour,
        sources.join(",")
    )
}

/// `day` (unix days) as `YYYY-MM-DD`.
fn utc_date(day: u32) -> String {
    let hour = ravel_commit::keys::ingest_hour_string(day.saturating_mul(24));
    match (hour.get(..4), hour.get(4..6), hour.get(6..8)) {
        (Some(year), Some(month), Some(day)) => format!("{year}-{month}-{day}"),
        _ => hour,
    }
}

/// The JSON form of `catalog inspect --json`: the HEAD fields and every part
/// ref, each with its `retired_hours` (field 9, ADR-3939 decision 6), read
/// from HEAD alone. An absent HEAD is `"head": null`; a corrupt one fails.
pub async fn render_inspect_json(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    signal: SignalArg,
) -> anyhow::Result<serde_json::Value> {
    let tenant_hash = TenantId::new(tenant).hash();
    require_tenant_data_present(
        selection,
        store.as_ref(),
        "catalog inspect",
        tenant,
        &tenant_hash,
    )
    .await?;
    let key = head_key(&tenant_hash, signal.to_signal());
    let head_bytes = match store.get(&key, GetRange::Full).await {
        Ok(outcome) => outcome.data,
        Err(ravel_object_store::StoreError::NotFound) => {
            return Ok(serde_json::json!({ "head_key": key, "head": null }));
        }
        Err(err) => return Err(anyhow::anyhow!("HEAD at {key} is unreadable: {err}")),
    };
    let head = ravel_catalog::decode_head(&head_bytes)
        .map_err(|err| anyhow::anyhow!("HEAD at {key} is corrupt: {err}"))?;
    let parts: Vec<serde_json::Value> = head
        .parts
        .iter()
        .map(|part_ref| {
            serde_json::json!({
                "min_hour": part_ref.min_hour,
                "watermark_hour": part_ref.watermark_hour,
                "key": part_ref.key,
                "blake3": hex::encode(&part_ref.blake3),
                "size": part_ref.size,
                "entry_count": part_ref.entry_count,
                "key_index_leaves": part_ref.key_index.len(),
                "retired_hours": part_ref.retired_hours,
            })
        })
        .collect();
    let rollups = head.rollups.as_ref().map(|reference| {
        serde_json::json!({
            "key": reference.key,
            "blake3": hex::encode(&reference.blake3),
            "size": reference.size,
        })
    });
    Ok(serde_json::json!({
        "head_key": key,
        "head": {
            "format_version": head.format_version,
            "tenant_hash": hex::encode(&head.tenant_hash),
            "signal": head_signal_word(head.signal),
            "shard_count": head.shard_count,
            "watermark_hour": head.watermark_hour,
            "folder_id": format_uuid_bytes(&head.folder_id),
            "created_unix_ns": head.created_unix_ns,
            "rollups": rollups,
            "parts": parts,
        },
    }))
}

/// A part's retired hours (field 9, ADR-3939 decision 6), comma-separated,
/// or `NONE` when the list is empty.
fn format_retired_hours(hours: &[u32]) -> String {
    if hours.is_empty() {
        return "NONE".to_string();
    }
    hours
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

/// Formats a `SnapshotColumnStatsPartRef` (per-part field 7, ADR-1413) as a
/// `key=... size=...` line, or `ABSENT` when the field is unset. Printing
/// `ABSENT` rather than omitting the line matters: an omitted line and an
/// unset field are otherwise indistinguishable to a reader (#1598).
fn format_column_stats_part_ref(r: Option<&SnapshotColumnStatsPartRef>) -> String {
    match r {
        Some(r) => format!("key={} size={}", r.key, r.size),
        None => "ABSENT".to_string(),
    }
}

/// Formats HEAD field 14 (`SnapshotRollupRef`, ADR-0118) as a `key=...
/// blake3=... size=...` line, or `ABSENT` when the field is unset, for the
/// reason [`format_column_stats_part_ref`] gives.
fn format_rollup_ref(r: Option<&SnapshotRollupRef>) -> String {
    match r {
        Some(r) => format!(
            "key={} blake3={} size={}",
            r.key,
            hex::encode(&r.blake3),
            r.size
        ),
        None => "ABSENT".to_string(),
    }
}

/// Appends a part's `key_index` refs (field 8, ADR-2707 decision 4): a
/// `key_index (field 8): N` line, `ABSENT` when there are none, then one line
/// per (field, key slice) leaf.
fn format_key_index_refs(refs: &[SnapshotKeyIndexLeafRef], out: &mut String) {
    if refs.is_empty() {
        out.push_str("    key_index (field 8): ABSENT\n");
        return;
    }
    out.push_str(&format!("    key_index (field 8): {}\n", refs.len()));
    for r in refs {
        out.push_str(&format!(
            "      field={} slice={:#018x}..={:#018x} entry_count={} uncovered_count={} key={}\n",
            r.field, r.key8_lo, r.key8_hi, r.entry_count, r.uncovered_count, r.key
        ));
    }
}

/// The `--signal` spelling of a [`Signal`], so every report names the signal
/// with the same word the flag accepts.
fn signal_word(signal: Signal) -> &'static str {
    match signal {
        Signal::Metrics => "metrics",
        Signal::Logs => "logs",
        Signal::Spans => "spans",
        Signal::Profiles => "profiles",
        Signal::Alerts => "alerts",
        Signal::Audit => "audit",
    }
}

/// The same word for a `SnapshotHead.signal` field as read off the object,
/// which is a raw proto enum value and so can be a value no signal maps to.
fn head_signal_word(raw: u32) -> &'static str {
    match i32::try_from(raw)
        .ok()
        .and_then(|value| ravel_commit::signal::from_proto(value).ok())
    {
        Some(signal) => signal_word(signal),
        None => "unknown",
    }
}

fn format_identity(id: &ravel_catalog::EntryIdentity) -> String {
    format!(
        "shard={} ingest_hour_bucket={} writer_id={} writer_epoch={} writer_seq={}",
        id.0,
        id.1,
        Uuid::from_bytes(id.2),
        id.3,
        id.4
    )
}

fn format_uuid_bytes(bytes: &[u8]) -> String {
    <[u8; 16]>::try_from(bytes)
        .map(|raw| Uuid::from_bytes(raw).to_string())
        .unwrap_or_else(|_| hex::encode(bytes))
}

/// Decodes a column-statistics (`.cstat`) object's envelope and header
/// (ADR-0850/ADR-0942/ADR-1413) and prints it. `bytes` is the whole object,
/// already read by the caller (a local file or an object-store key, via
/// [`crate::store::read_bytes`]).
pub fn inspect_cstat(bytes: &[u8]) -> anyhow::Result<()> {
    let mut out = String::new();
    let result = render_inspect_cstat(bytes, &mut out);
    print!("{out}");
    result
}

/// Renders `inspect_cstat`'s report into `out`. The header is read with
/// [`ravel_catalog::decode_column_stats_header`], which never decompresses
/// the body, so an object whose declared `body_uncompressed_len` exceeds the
/// decode ceiling still yields every header field and the over-ceiling
/// verdict rather than an error -- exactly the object no full decode can
/// ever read (#1598). Only when the object is under ceiling does this go on
/// to fully decode it (which does decompress) for the per-column
/// `dictionary_present` listing.
pub fn render_inspect_cstat(bytes: &[u8], out: &mut String) -> anyhow::Result<()> {
    let peek = ravel_catalog::decode_column_stats_header(bytes)
        .map_err(|err| anyhow::anyhow!("cstat envelope/header is corrupt: {err}"))?;
    out.push_str(&format!("envelope_version: {}\n", peek.envelope_version));
    out.push_str(&format!("header_len: {}\n", peek.header_len));
    out.push_str(&format!("format_version: {}\n", peek.header.format_version));
    out.push_str(&format!(
        "tenant_hash: {}\n",
        hex::encode(&peek.header.tenant_hash)
    ));
    out.push_str(&format!("signal: {}\n", peek.header.signal));
    out.push_str(&format!(
        "part_blake3: {}\n",
        peek.header
            .part_blake3
            .iter()
            .map(hex::encode)
            .collect::<Vec<_>>()
            .join(",")
    ));
    out.push_str(&format!("segment_count: {}\n", peek.header.segment_count));
    out.push_str(&format!(
        "body_uncompressed_len: {}\n",
        peek.header.body_uncompressed_len
    ));

    let ceiling = ravel_catalog::DEFAULT_MAX_COLUMN_STATS_BYTES;
    let over_ceiling = peek.header.body_uncompressed_len > ceiling;
    out.push_str(&format!(
        "over_ceiling (body_uncompressed_len > {ceiling}): {over_ceiling}\n"
    ));
    if over_ceiling {
        out.push_str(
            "dictionary_present listing: unavailable, body_uncompressed_len exceeds the \
             decode ceiling and no reader can decompress this object\n",
        );
        return Ok(());
    }

    let limits = ravel_catalog::ColumnStatsLimits::default();
    let decoded = ravel_catalog::decode_column_stats(bytes, &limits)
        .map_err(|err| anyhow::anyhow!("cstat body is corrupt: {err}"))?;
    for segment in &decoded.segments {
        for column in &segment.columns {
            out.push_str(&format!(
                "  segment shard={} ingest_hour_bucket={} writer_epoch={} writer_seq={} \
                 column={} dictionary_present={}\n",
                segment.shard,
                segment.ingest_hour_bucket,
                segment.writer_epoch,
                segment.writer_seq,
                column.name,
                column.dictionary_present
            ));
        }
    }
    Ok(())
}

/// Verifies per-part key-index leaves (`.kidx`, ADR-2707 decision 4) and
/// prints them. Each leaf is `(key, whole object bytes)`, already read by
/// the caller.
pub fn inspect_kidx(leaves: &[(String, Vec<u8>)], entries: bool) -> anyhow::Result<()> {
    let leaves: Vec<(&str, &[u8])> = leaves
        .iter()
        .map(|(key, bytes)| (key.as_str(), bytes.as_slice()))
        .collect();
    let mut out = String::new();
    let result = render_inspect_kidx(&leaves, entries, &mut out);
    print!("{out}");
    result
}

/// Renders `inspect_kidx`'s report into `out`. Every frame of every leaf is
/// decoded and checked with [`ravel_catalog::verify_key_index_leaf`], and
/// several leaves must be the slices of one (part, field)
/// ([`ravel_catalog::check_key_index_leaf_set`]), before anything is
/// printed, so a corrupt leaf or set prints nothing and returns the typed
/// rejection. One leaf is verified on its own, so a single partial slice of
/// a split (part, field) inspects; its report has no `leaf:` line. The
/// bucket median is the lower median of the per-bucket entry counts.
pub fn render_inspect_kidx(
    leaves: &[(&str, &[u8])],
    entries: bool,
    out: &mut String,
) -> anyhow::Result<()> {
    let limits = ravel_catalog::KeyIndexLeafLimits::default();
    let mut summaries = Vec::with_capacity(leaves.len());
    for (key, bytes) in leaves {
        let summary = ravel_catalog::verify_key_index_leaf(bytes, &limits)
            .map_err(|err| anyhow::anyhow!("kidx leaf {key} failed verification: {err}"))?;
        summaries.push(summary);
    }
    if summaries.len() > 1 {
        ravel_catalog::check_key_index_leaf_set(&summaries)
            .map_err(|err| anyhow::anyhow!("kidx leaves are not one slice set: {err}"))?;
    }
    for ((key, _), summary) in leaves.iter().zip(&summaries) {
        if leaves.len() > 1 {
            out.push_str(&format!("leaf: {key}\n"));
        }
        render_kidx_summary(summary, entries, out);
    }
    if leaves.len() > 1 {
        out.push_str(&format!(
            "slice set: {} leaves agree and tile the key space\n",
            leaves.len()
        ));
    }
    Ok(())
}

fn render_kidx_summary(
    summary: &ravel_catalog::KeyIndexLeafSummary,
    entries: bool,
    out: &mut String,
) {
    let header = &summary.header;
    let signal = i32::try_from(header.signal)
        .ok()
        .and_then(|raw| ravel_commit::signal::from_proto(raw).ok())
        .map_or_else(|| "unknown".to_string(), |signal| format!("{signal:?}"));
    out.push_str(&format!("format_version: {}\n", header.format_version));
    out.push_str(&format!(
        "tenant_hash: {}\n",
        hex::encode(&header.tenant_hash)
    ));
    out.push_str(&format!("signal: {} ({signal})\n", header.signal));
    out.push_str(&format!(
        "part_blake3: {}\n",
        hex::encode(&header.part_blake3)
    ));
    out.push_str(&format!("field: {}\n", header.field));
    out.push_str(&format!(
        "key_type: {} ({:?})\n",
        header.key_type, summary.key_type
    ));
    out.push_str(&format!(
        "entry_kind: {} ({:?})\n",
        header.entry_kind, summary.entry_kind
    ));
    out.push_str(&format!("key8_lo: {:#018x}\n", header.key8_lo));
    out.push_str(&format!("key8_hi: {:#018x}\n", header.key8_hi));
    out.push_str(&format!("bucket_bits: {}\n", header.bucket_bits));
    out.push_str(&format!("entry_count: {}\n", header.entry_count));
    out.push_str(&format!("part_entry_count: {}\n", header.part_entry_count));
    out.push_str(&format!(
        "uncovered_entry_ordinals: {:?}\n",
        header.uncovered_entry_ordinals
    ));
    out.push_str(&format!("body_len: {}\n", header.body_len));
    out.push_str(&format!("prefix_len: {}\n", summary.prefix_len));
    out.push_str(&format!("size: {}\n", summary.size));
    out.push_str(&format!("blake3: {}\n", hex::encode(summary.blake3)));
    out.push_str(&format!(
        "body_uncompressed_len: {}\n",
        summary.body_uncompressed_len
    ));

    let mut counts = summary.bucket_entry_counts.clone();
    counts.sort_unstable();
    let empty = counts.iter().filter(|&&count| count == 0).count();
    let min = counts.first().copied().unwrap_or(0);
    let median = counts
        .get(counts.len().saturating_sub(1) / 2)
        .copied()
        .unwrap_or(0);
    let max = counts.last().copied().unwrap_or(0);
    out.push_str(&format!(
        "buckets: {} min={min} median={median} max={max} empty={empty}\n",
        counts.len()
    ));

    if entries {
        let mut cursor = 0usize;
        for (bucket, &count) in summary.bucket_entry_counts.iter().enumerate() {
            let end = cursor.saturating_add(count as usize);
            for entry in summary.entries.get(cursor..end).unwrap_or_default() {
                out.push_str(&format!(
                    "  bucket={bucket} key8={} entry_ordinal={} blocks={:?}\n",
                    hex::encode(entry.key8),
                    entry.entry_ordinal,
                    entry.blocks
                ));
            }
            for posting in summary.postings.get(cursor..end).unwrap_or_default() {
                out.push_str(&format!(
                    "  bucket={bucket} key8={} values={:?}\n",
                    hex::encode(posting.key8),
                    posting.values
                ));
            }
            cursor = end;
        }
    }
}

/// Re-lists every sealed commit record directly from the store and diffs it
/// against the current snapshot's entries. Exits nonzero (via the returned
/// error) only for divergences that indicate the folder under-counted:
/// sealed commit records missing from the snapshot, or present with a
/// mismatched `content_hash`. Snapshot entries with no matching commit
/// record are reported but never fail verification: retention deleting a
/// commit record after it has been folded produces exactly this shape and is
/// expected, not a divergence.
pub async fn verify(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    tenant: &str,
    signal: SignalArg,
) -> anyhow::Result<()> {
    let tenant_hash = TenantId::new(tenant).hash();
    selection.print_header();
    require_tenant_data_present(
        selection,
        store.as_ref(),
        "catalog verify",
        tenant,
        &tenant_hash,
    )
    .await?;

    // The comparison itself lives in `ravel-catalog` (ADR-0059 decision 2) so
    // the scheduled scrubber and this CLI share one implementation. This
    // command keeps its own presentation: the `println!` report and the nonzero
    // exit (via `anyhow::bail!`) on a real divergence. The catalog only counts
    // a part naming another tenant, which fails the command; its default
    // memory budget is unlimited, so the part decode charge never refuses.
    let catalog = ravel_catalog::Catalog::new(store.clone(), CatalogConfig::default())
        .map_err(|err| anyhow::anyhow!("failed to build catalog: {err}"))?;
    let report = match ravel_catalog::verify_seal_divergence(
        store.as_ref(),
        &catalog,
        &tenant_hash,
        signal.to_signal(),
    )
    .await
    .map_err(|err| anyhow::anyhow!("{err}"))?
    {
        Some(report) => report,
        None => {
            let key = head_key(&tenant_hash, signal.to_signal());
            println!("no HEAD found at {key}; nothing folded yet, nothing to verify");
            return Ok(());
        }
    };

    println!("signal: {}", signal_word(signal.to_signal()));
    println!("watermark_hour: {}", report.watermark_hour);
    println!(
        "sealed commit records (re-listed): {}",
        report.sealed_record_count
    );
    println!("snapshot entries: {}", report.snapshot_entry_count);
    println!("missing from snapshot: {}", report.missing.len());
    for id in &report.missing {
        println!("  MISSING {}", format_identity(id));
    }
    println!("content_hash mismatches: {}", report.mismatched.len());
    for id in &report.mismatched {
        println!("  MISMATCH {}", format_identity(id));
    }
    println!(
        "snapshot entries with no matching sealed commit record (expected once retention \
         deletes folded commit records): {}",
        report.orphaned.len()
    );
    for id in &report.orphaned {
        println!("  ORPHAN {}", format_identity(id));
    }

    if report.has_divergence() {
        anyhow::bail!(
            "catalog verify found {} missing and {} mismatched entries against the sealed commit history",
            report.missing.len(),
            report.mismatched.len(),
        );
    }
    println!("catalog verify: snapshot matches the sealed commit history");
    Ok(())
}

/// Stamp entries shared by the inspector rendering tests: one per field
/// shape, over a carrier of [`stamp_fixture::ROWS`] rows.
#[cfg(test)]
pub(crate) mod stamp_fixture {
    use ravel_proto::commit::v1::declared_column_stat_value::Kind;
    use ravel_proto::commit::v1::{DeclaredColumnMinMax, DeclaredColumnStatValue};

    pub(crate) const ROWS: u64 = 10;
    /// Ten rows of 2^62: the sum leaves i64, so it sits in field 7.
    pub(crate) const WIDE_SUM: i128 = 10 * (1i128 << 62);

    fn i64v(v: i64) -> Option<DeclaredColumnStatValue> {
        Some(DeclaredColumnStatValue {
            kind: Some(Kind::I64(v)),
        })
    }

    fn boolv(b: bool) -> Option<DeclaredColumnStatValue> {
        Some(DeclaredColumnStatValue {
            kind: Some(Kind::B(b)),
        })
    }

    /// Valid: field 6 and field 8.
    pub(crate) fn narrow() -> DeclaredColumnMinMax {
        DeclaredColumnMinMax {
            name: "AdvEngineID".to_string(),
            declared_type: 2,
            min: i64v(0),
            max: i64v(3),
            null_count: 0,
            sum: Some(12),
            sum_wide: Vec::new(),
            zero_count: Some(4),
        }
    }

    /// Valid: field 7 past i64::MAX and a zero count of 0.
    pub(crate) fn wide() -> DeclaredColumnMinMax {
        DeclaredColumnMinMax {
            name: "UserID".to_string(),
            declared_type: 2,
            min: i64v(1 << 62),
            max: i64v(1 << 62),
            null_count: 0,
            sum: None,
            sum_wide: WIDE_SUM.to_le_bytes().to_vec(),
            zero_count: Some(0),
        }
    }

    /// Valid: a BOOL column, which carries no sum.
    pub(crate) fn boolean() -> DeclaredColumnMinMax {
        DeclaredColumnMinMax {
            name: "IsMobile".to_string(),
            declared_type: 3,
            min: boolv(false),
            max: boolv(true),
            null_count: 2,
            sum: None,
            sum_wide: Vec::new(),
            zero_count: Some(3),
        }
    }

    /// A stamp written before ADR-4628: none of fields 6 to 8.
    pub(crate) fn pre_adr() -> DeclaredColumnMinMax {
        DeclaredColumnMinMax {
            name: "ResolutionWidth".to_string(),
            declared_type: 2,
            min: i64v(800),
            max: i64v(1920),
            null_count: 1,
            sum: None,
            sum_wide: Vec::new(),
            zero_count: None,
        }
    }

    /// Breaks decision 2's first clause: fields 6 and 7 both present.
    pub(crate) fn both_sums() -> DeclaredColumnMinMax {
        DeclaredColumnMinMax {
            name: "Both".to_string(),
            declared_type: 2,
            min: i64v(1 << 62),
            max: i64v(1 << 62),
            null_count: 0,
            sum: Some(5),
            sum_wide: WIDE_SUM.to_le_bytes().to_vec(),
            zero_count: None,
        }
    }

    /// The five entries every rendering test carries, in order.
    pub(crate) fn entries() -> Vec<DeclaredColumnMinMax> {
        vec![narrow(), wide(), boolean(), pre_adr(), both_sums()]
    }

    /// The stamp lines of [`entries`] at `indent`: five wire entries, four
    /// kept (the both-sums entry is dropped).
    pub(crate) fn lines(indent: &str) -> Vec<String> {
        [
            "stamp[0]: name=\"AdvEngineID\" declared_type=2 (I64) min=0 max=3 null_count=0 \
             sum=12 sum_wide=ABSENT zero_count=4",
            "stamp[1]: name=\"UserID\" declared_type=2 (I64) min=4611686018427387904 \
             max=4611686018427387904 null_count=0 sum=ABSENT sum_wide=46116860184273879040 \
             zero_count=0",
            "stamp[2]: name=\"IsMobile\" declared_type=3 (BOOL) min=false max=true \
             null_count=2 sum=ABSENT sum_wide=ABSENT zero_count=3",
            "stamp[3]: name=\"ResolutionWidth\" declared_type=2 (I64) min=800 max=1920 \
             null_count=1 sum=ABSENT sum_wide=ABSENT zero_count=ABSENT",
            "stamp[4]: name=\"Both\" declared_type=2 (I64) min=4611686018427387904 \
             max=4611686018427387904 null_count=0 sum=5 sum_wide=46116860184273879040 \
             zero_count=ABSENT",
            "stamp: entries=5 kept=4",
        ]
        .iter()
        .map(|l| format!("{indent}{l}"))
        .collect()
    }

    /// The commit-side entry as its catalog-side mirror.
    pub(crate) fn to_catalog(
        entry: &DeclaredColumnMinMax,
    ) -> ravel_proto::catalog::v1::DeclaredColumnMinMax {
        use ravel_proto::catalog::v1::declared_column_stat_value::Kind as CatalogKind;
        let value =
            |v: &DeclaredColumnStatValue| ravel_proto::catalog::v1::DeclaredColumnStatValue {
                kind: v.kind.as_ref().map(|k| match k {
                    Kind::I64(v) => CatalogKind::I64(*v),
                    Kind::B(b) => CatalogKind::B(*b),
                }),
            };
        ravel_proto::catalog::v1::DeclaredColumnMinMax {
            name: entry.name.clone(),
            declared_type: entry.declared_type,
            min: entry.min.as_ref().map(value),
            max: entry.max.as_ref().map(value),
            null_count: entry.null_count,
            sum: entry.sum,
            sum_wide: entry.sum_wide.clone(),
            zero_count: entry.zero_count,
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use ravel_object_store::PutOptions;
    use ravel_object_store::memory::MemoryStore;
    use ravel_proto::catalog::v1::{SnapshotHead, SnapshotPartRef};

    const NS_PER_HOUR: i64 = 3_600_000_000_000;

    /// Multi-part fold (epic EH): a tenant's HEAD can carry more than one
    /// snapshot part, each covering a disjoint `[min_hour, watermark_hour]`
    /// hour range. `catalog inspect` must list every part with its range and
    /// the correct total count, not assume a single part.
    #[tokio::test]
    async fn inspect_lists_every_part_range_of_a_multi_part_head() {
        let store = Arc::new(MemoryStore::new());
        let tenant = "cli-inspect-multipart";
        let tenant_hash = TenantId::new(tenant).hash();

        // Three disjoint, ascending hour ranges. The head-level ref carries the
        // range (mirrored from each covering part header, ADR-0063); the part
        // object need only decode, so an empty entry set at the matching
        // watermark is enough.
        let ranges = [(0u32, 5u32), (6, 11), (12, 20)];
        let mut parts = Vec::new();
        for (index, (min_hour, watermark_hour)) in ranges.iter().enumerate() {
            let part_bytes = ravel_catalog::encode_part(tenant_hash.0, 0, 1, *watermark_hour, &[])
                .expect("encode part");
            let key = format!("t/{}/catalog/m/snap/part{index}.rcs", tenant_hash.to_hex());
            store
                .put(
                    &key,
                    part_bytes.clone().into(),
                    PutOptions::create_if_absent(),
                )
                .await
                .expect("put part");
            parts.push(SnapshotPartRef {
                key,
                // inspect never verifies the ref blake3 against the fetched
                // bytes; any 32-byte value satisfies `decode_head`.
                blake3: vec![index as u8; 32],
                size: part_bytes.len() as u64,
                entry_count: 0,
                watermark_hour: *watermark_hour,
                min_hour: *min_hour,
                column_stats: None,
                // Part 1 carries a two-slice leaf set for one field; the
                // others carry none.
                key_index: if index == 1 {
                    [(0u64, 0x7fff_u64, 3u64), (0x8000, u64::MAX, 4)]
                        .into_iter()
                        .map(|(lo, hi, entry_count)| SnapshotKeyIndexLeafRef {
                            key: format!("t/x/catalog/m/idx/leaf{lo:x}.kidx"),
                            blake3: vec![9u8; 32],
                            size: 64,
                            field: "user_id".to_string(),
                            key_type: 2,
                            key8_lo: lo,
                            key8_hi: hi,
                            prefix_len: 32,
                            bucket_bits: 1,
                            entry_count,
                            uncovered_count: 2,
                            part_blake3: vec![index as u8; 32],
                        })
                        .collect()
                } else {
                    Vec::new()
                },
                retired_hours: Vec::new(),
            });
        }

        let head = SnapshotHead {
            format_version: ravel_catalog::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant_hash.0.to_vec(),
            signal: 0,
            shard_count: 1,
            watermark_hour: 20,
            parts,
            folder_id: vec![0u8; 16],
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        let head_bytes = ravel_catalog::encode_head(&head).expect("encode head");
        store
            .put(
                &head_key(&tenant_hash, Signal::Metrics),
                head_bytes.into(),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let mut report = String::new();
        render_inspect(
            store.clone(),
            StoreSelection::explicit(crate::store::StoreKind::Memory),
            tenant,
            SignalArg::Metrics,
            &mut report,
        )
        .await
        .expect("inspect renders");

        // Total part count.
        assert!(
            report.contains("parts: 3"),
            "report must state the total part count, got:\n{report}"
        );
        // Every part's range, in order.
        assert!(
            report.contains("part[0] range=0..=5"),
            "missing part[0] range, got:\n{report}"
        );
        assert!(
            report.contains("part[1] range=6..=11"),
            "missing part[1] range, got:\n{report}"
        );
        assert!(
            report.contains("part[2] range=12..=20"),
            "missing part[2] range, got:\n{report}"
        );
        // Every part's key_index refs (field 8): ABSENT for a part with none,
        // one line per (field, slice) leaf otherwise.
        assert_eq!(
            report.matches("    key_index (field 8): ABSENT\n").count(),
            2,
            "parts 0 and 2 carry no leaves, got:\n{report}"
        );
        assert!(
            report.contains(
                "    key_index (field 8): 2\n\
                 \x20     field=user_id slice=0x0000000000000000..=0x0000000000007fff entry_count=3 uncovered_count=2 key=t/x/catalog/m/idx/leaf0.kidx\n\
                 \x20     field=user_id slice=0x0000000000008000..=0xffffffffffffffff entry_count=4 uncovered_count=2 key=t/x/catalog/m/idx/leaf8000.kidx\n"
            ),
            "part 1's two slices, got:\n{report}"
        );
    }

    /// A HEAD naming a part encoded for another tenant fails `inspect` with
    /// both tenant hashes in the error, after rendering the parts before it,
    /// and decodes none of the foreign part's entries.
    ///
    /// FLIP: decode with `decode_part` and no tenant check, and the command
    /// succeeds with an `entries (decoded)` line for the foreign part.
    #[tokio::test]
    async fn inspect_refuses_a_foreign_part() {
        let store = Arc::new(MemoryStore::new());
        let tenant = "cli-inspect-foreign";
        let tenant_hash = TenantId::new(tenant).hash();
        let foreign_hash = TenantId::new("cli-inspect-foreign-other").hash();

        let mut parts = Vec::new();
        for (index, (part_tenant, min_hour, watermark_hour)) in
            [(tenant_hash, 0u32, 5u32), (foreign_hash, 6, 11)]
                .into_iter()
                .enumerate()
        {
            let part_bytes = ravel_catalog::encode_part(part_tenant.0, 0, 1, watermark_hour, &[])
                .expect("encode part");
            let key = format!("t/{}/catalog/m/snap/part{index}.rcs", tenant_hash.to_hex());
            store
                .put(
                    &key,
                    part_bytes.clone().into(),
                    PutOptions::create_if_absent(),
                )
                .await
                .expect("put part");
            parts.push(SnapshotPartRef {
                key,
                blake3: blake3::hash(&part_bytes).as_bytes().to_vec(),
                size: part_bytes.len() as u64,
                entry_count: 0,
                watermark_hour,
                min_hour,
                column_stats: None,
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            });
        }
        let head = SnapshotHead {
            format_version: ravel_catalog::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant_hash.0.to_vec(),
            signal: 0,
            shard_count: 1,
            watermark_hour: 11,
            parts,
            folder_id: vec![0u8; 16],
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        store
            .put(
                &head_key(&tenant_hash, Signal::Metrics),
                ravel_catalog::encode_head(&head)
                    .expect("encode head")
                    .into(),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let mut report = String::new();
        let err = render_inspect(
            store.clone(),
            StoreSelection::explicit(crate::store::StoreKind::Memory),
            tenant,
            SignalArg::Metrics,
            &mut report,
        )
        .await
        .expect_err("a foreign part fails the command");
        let message = err.to_string();
        assert!(message.contains(&tenant_hash.to_hex()), "{message}");
        assert!(message.contains(&foreign_hash.to_hex()), "{message}");
        assert!(
            message.contains("refusing to decode a foreign part"),
            "{message}"
        );
        assert!(
            report.contains("part[1] range=6..=11"),
            "the foreign part's HEAD ref is still rendered, got:\n{report}"
        );
        assert_eq!(
            report.matches("entries (decoded)").count(),
            1,
            "only the tenant's own part is decoded, got:\n{report}"
        );
    }

    /// Finding 3: the CLI `catalog fold` path must be enforcing, so it reads the
    /// tenant's real shard-generation history and stamps a correct
    /// `shard_generation_count`, rather than short-circuiting to the single
    /// implicit generation 0. A tenant with a reshard history (gen0, gen1) must
    /// produce a HEAD with `shard_generation_count` 2; a non-enforcing fold would
    /// stamp 1 (blind to the reshard) and under-scan.
    #[tokio::test]
    async fn fold_is_enforcing_and_stamps_real_generation_count() {
        let store = Arc::new(MemoryStore::new());
        let tenant = "cli-fold-enforcing";
        let tenant_hash = TenantId::new(tenant).hash();

        ravel_catalog::validate_or_adopt(
            store.as_ref(),
            &tenant_hash,
            Signal::Metrics,
            1,
            0,
            ravel_catalog::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("create generation 0");
        let now = crate::now_ns().expect("now");
        let activation = (now / NS_PER_HOUR) as u32 + 10;
        ravel_catalog::append_generation(
            store.as_ref(),
            &tenant_hash,
            Signal::Metrics,
            2,
            activation,
            now,
        )
        .await
        .expect("append generation 1");

        fold(
            store.clone(),
            StoreSelection::explicit(crate::store::StoreKind::Memory),
            tenant,
            1,
            SignalArg::Metrics,
            None,
            now,
            false,
        )
        .await
        .expect("cli fold");

        let head_bytes = store
            .get(&head_key(&tenant_hash, Signal::Metrics), GetRange::Full)
            .await
            .expect("HEAD present after fold")
            .data;
        let head = ravel_catalog::decode_head(&head_bytes).expect("decode head");
        assert_eq!(
            head.shard_generation_count, 2,
            "an enforcing CLI fold reads the real generation history (sgc 2), not \
             the implicit generation 0 (sgc 1)"
        );
    }

    /// The fold report's ADR-3939 harness figures reach both the text form
    /// and the `--json` document, each under its field name.
    #[tokio::test]
    async fn fold_report_renders_the_adr_3939_figures_in_text_and_json() {
        let store = Arc::new(MemoryStore::new());
        let catalog =
            ravel_catalog::Catalog::new(store, CatalogConfig::default()).expect("catalog");
        let mut report = catalog
            .fold(
                &TenantId::new("cli-fold-figures").hash(),
                Signal::Logs,
                Uuid::new_v4(),
                0,
                &[],
                None,
            )
            .await
            .expect("fold");
        report.sealed_part_puts = 3;
        report.sealed_day_leaf_puts = 5;
        report.sealed_day_previous_leaf_gets = 7;
        report.key_index_unchanged_section_gets = 11;
        report.newer_part_peek_gets = 13;
        report.commit_record_gets = 23;
        report.rollup_manifest_gets = 29;
        report.rollup_verify_gets = 31;
        report.rollup_list_requests = 37;
        report.rollup_manifest_puts = 41;
        report.head_digest = "ab".repeat(32);
        report.retired_hours = vec![17, 19];
        let render = |json| {
            render_fold_report(
                &report,
                StoreSelection::explicit(crate::store::StoreKind::Memory),
                SignalArg::Logs,
                0,
                1,
                None,
                &TaskCalls::default(),
                json,
            )
            .expect("render")
        };

        let value: serde_json::Value = serde_json::from_str(&render(true)).expect("one JSON doc");
        for (field, want) in [
            ("sealed_part_puts", serde_json::json!(3)),
            ("sealed_day_leaf_puts", serde_json::json!(5)),
            ("sealed_day_previous_leaf_gets", serde_json::json!(7)),
            ("key_index_unchanged_section_gets", serde_json::json!(11)),
            ("newer_part_peek_gets", serde_json::json!(13)),
            ("commit_record_gets", serde_json::json!(23)),
            ("rollup_manifest_gets", serde_json::json!(29)),
            ("rollup_verify_gets", serde_json::json!(31)),
            ("rollup_list_requests", serde_json::json!(37)),
            ("rollup_manifest_puts", serde_json::json!(41)),
            ("head_digest", serde_json::json!("ab".repeat(32))),
            ("retired_hours", serde_json::json!([17, 19])),
        ] {
            assert_eq!(value[field], want, "{field}");
        }

        let text = render(false);
        for line in [
            "sealed_part_puts: 3".to_string(),
            "sealed_day_leaf_puts: 5".to_string(),
            "sealed_day_previous_leaf_gets: 7".to_string(),
            "key_index_unchanged_section_gets: 11".to_string(),
            "newer_part_peek_gets: 13".to_string(),
            "commit_record_gets: 23".to_string(),
            "rollup_manifest_gets: 29".to_string(),
            "rollup_verify_gets: 31".to_string(),
            "rollup_list_requests: 37".to_string(),
            "rollup_manifest_puts: 41".to_string(),
            format!("head_digest: {}", "ab".repeat(32)),
            "retired_hours: [17,19]".to_string(),
        ] {
            assert_eq!(
                text.lines().filter(|got| *got == line).count(),
                1,
                "{line}\n{text}"
            );
        }
    }

    /// One part over the series-index byte cap and one with a key over the
    /// leaf body ceiling, as both reports list them.
    fn over_cap_parts() -> Vec<SeriesIndexOverCapPart> {
        let fields = |a, b, c| {
            std::collections::BTreeMap::from([
                ("class_objects".to_string(), a),
                ("series_class".to_string(), b),
                ("series_label".to_string(), c),
            ])
        };
        vec![
            SeriesIndexOverCapPart {
                part_blake3: "aa".repeat(32),
                leaf_bytes: Some(600),
                cap: 500,
                field_bytes: Some(fields(100, 200, 300)),
                body_bytes: None,
                body_ceiling: None,
                field_pairs: fields(4, 5, 6),
                classes: 2,
                series: 3,
            },
            SeriesIndexOverCapPart {
                part_blake3: "bb".repeat(32),
                leaf_bytes: None,
                cap: 700,
                field_bytes: None,
                body_bytes: Some(90),
                body_ceiling: Some(80),
                field_pairs: fields(7, 8, 9),
                classes: 1,
                series: 1,
            },
        ]
    }

    /// The text line each part of [`over_cap_parts`] renders to under `key`.
    fn over_cap_lines(key: &str) -> [String; 2] {
        [
            format!(
                "{key}: part={} leaf_bytes=600 cap=500 \
                 field_bytes=class_objects=100,series_class=200,series_label=300 \
                 field_pairs=class_objects=4,series_class=5,series_label=6 classes=2 series=3",
                "aa".repeat(32)
            ),
            format!(
                "{key}: part={} cap=700 body_bytes=90 body_ceiling=80 \
                 field_pairs=class_objects=7,series_class=8,series_label=9 classes=1 series=1",
                "bb".repeat(32)
            ),
        ]
    }

    /// The fold report's text form prints one line per over-cap series-index
    /// part with every figure `--json` carries for it, and `: 0` for none.
    #[tokio::test]
    async fn fold_report_renders_each_over_cap_series_index_part() {
        let store = Arc::new(MemoryStore::new());
        let catalog =
            ravel_catalog::Catalog::new(store, CatalogConfig::default()).expect("catalog");
        let mut report = catalog
            .fold(
                &TenantId::new("cli-fold-over-cap").hash(),
                Signal::Metrics,
                Uuid::new_v4(),
                0,
                &[],
                None,
            )
            .await
            .expect("fold");
        let render = |report: &FoldReport| {
            render_fold_report(
                report,
                StoreSelection::explicit(crate::store::StoreKind::Memory),
                SignalArg::Metrics,
                0,
                1,
                None,
                &TaskCalls::default(),
                false,
            )
            .expect("render")
        };
        let key = "metrics_series_index_over_cap_parts";
        let empty = render(&report);
        assert_eq!(
            empty
                .lines()
                .filter(|l| l.starts_with(key))
                .collect::<Vec<_>>(),
            vec![format!("{key}: 0")],
            "{empty}"
        );

        report.metrics_series_index_parts_over_cap = 2;
        report.metrics_series_index_over_cap_parts = over_cap_parts();
        let text = render(&report);
        assert_eq!(
            text.lines()
                .filter(|l| l.starts_with(key))
                .collect::<Vec<_>>(),
            over_cap_lines(key).to_vec(),
            "{text}"
        );
    }

    /// The rebuild report's text form lists over-cap series-index parts the
    /// same way.
    #[test]
    fn rebuild_report_renders_each_over_cap_series_index_part() {
        let report = KeyIndexRebuildReport {
            series_index_parts_over_cap: 2,
            series_index_over_cap_parts: over_cap_parts(),
            ..KeyIndexRebuildReport::default()
        };
        let text = render_rebuild_report(
            &report,
            StoreSelection::explicit(crate::store::StoreKind::Memory),
            SignalArg::Metrics,
            &TaskCalls::default(),
            false,
        )
        .expect("render");
        let key = "series_index_over_cap_parts";
        assert_eq!(
            text.lines()
                .filter(|l| l.starts_with(key))
                .collect::<Vec<_>>(),
            over_cap_lines(key).to_vec(),
            "{text}"
        );
    }

    mod rebuild_budget {
        use super::*;
        use crate::store::StoreKind;
        use bytes::Bytes;
        use ravel_commit::keys;
        use ravel_commit::publish::{self, RetryPolicy};
        use ravel_commit::record::{self, NewCommitRecord};
        use ravel_rspan::{ObjectIdentity, RspanConfig, RspanWriter, SpanRecord, StatusCode};

        const TENANT: &str = "cli-rebuild-key-index-budget";
        const MEMORY: StoreSelection = StoreSelection::explicit(StoreKind::Memory);
        const NOW_NS: i64 = 500_000 * NS_PER_HOUR;
        const TRACES: u8 = 3;

        /// A spans tenant whose one part, folded with the leaf build off,
        /// holds one RSPAN object with `TRACES` distinct trace ids. Returns
        /// the store and the object's bytes.
        async fn folded_without_leaves() -> (Arc<MemoryStore>, Bytes) {
            let store = Arc::new(MemoryStore::new());
            let tenant_hash = TenantId::new(TENANT).hash();
            let writer_id = Uuid::from_u128(1);
            let mut writer = RspanWriter::new(
                RspanConfig::default(),
                ObjectIdentity {
                    tenant_hash: tenant_hash.0,
                    shard: 0,
                    writer_id: *writer_id.as_bytes(),
                    writer_epoch: 1,
                    writer_seq: 1,
                },
            );
            let base_ts = NOW_NS - 3 * NS_PER_HOUR;
            for i in 0..TRACES {
                writer.push(SpanRecord {
                    trace_id: [i + 1; 16],
                    span_id: [i + 1; 8],
                    parent_span_id: None,
                    name: "op".to_string(),
                    start_ts_ns: base_ts + i64::from(i),
                    end_ts_ns: base_ts + i64::from(i) + 10,
                    status_code: StatusCode::Unset,
                    status_message: None,
                    attrs: Vec::new(),
                });
            }
            let bytes = Bytes::from(writer.finish().expect("finish"));
            let commit = record::build(NewCommitRecord {
                tenant_hash,
                signal: Signal::Spans,
                shard: 0,
                writer_id,
                writer_epoch: 1,
                writer_seq: 1,
                object_size: bytes.len() as u64,
                content_hash: *blake3::hash(&bytes).as_bytes(),
                sample_count: u64::from(TRACES),
                series_count: 1,
                min_event_ts_ns: base_ts,
                max_event_ts_ns: base_ts + 100,
                min_ingest_ts_ns: base_ts,
                max_ingest_ts_ns: base_ts + 100,
                segment_format_version: 1,
                created_unix_ns: base_ts,
                ingest_hour_bucket: u32::try_from(base_ts.div_euclid(NS_PER_HOUR))
                    .expect("fits u32"),
            })
            .expect("valid record");
            let data_key = keys::reconstruct_data_key(&commit).expect("data key");
            publish::put_data_object(store.as_ref(), &data_key, bytes.clone())
                .await
                .expect("put data object");
            publish::publish(store.as_ref(), &commit, &RetryPolicy::default())
                .await
                .expect("publish");
            let (report, _) = fold_with_writers_stopped(
                Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
                MEMORY,
                TENANT,
                1,
                SignalArg::Spans,
                None,
                false,
                false,
                NOW_NS,
                true,
            )
            .await
            .expect("fold succeeds");
            assert_eq!(report.entry_count, 1);
            assert_eq!(report.key_index_leaves_written, 0, "folded with leaves off");
            (store, bytes)
        }

        /// The rebuild at `budget` with the section hold off.
        async fn rebuild_at(budget: u64) -> KeyIndexRebuildReport {
            rebuild_json_at(budget, Some(0)).await.0
        }

        /// The rebuild at `budget` and section hold cap `hold` with `--json`:
        /// the report, the printed JSON, and the RSPAN object's bytes.
        async fn rebuild_json_at(
            budget: u64,
            hold: Option<u64>,
        ) -> (KeyIndexRebuildReport, String, Bytes) {
            rebuild_printed_at(budget, hold, true).await
        }

        async fn rebuild_printed_at(
            budget: u64,
            hold: Option<u64>,
            json: bool,
        ) -> (KeyIndexRebuildReport, String, Bytes) {
            let (store, object) = folded_without_leaves().await;
            let (report, printed) = rebuild_key_index_at_budget(
                store as Arc<dyn ObjectStoreBackend>,
                MEMORY,
                TENANT,
                1,
                SignalArg::Spans,
                None,
                ravel_catalog::DEFAULT_KEY_INDEX_REBUILD_BATCH_ENTRIES,
                budget,
                hold,
                false,
                json,
            )
            .await
            .expect("rebuild");
            (report, printed, object)
        }

        /// The KEY_IDX section length of the fixture's RSPAN object.
        fn key_idx_len(object: &Bytes) -> u64 {
            match ravel_rspan::footer::open_from_suffix(object, object.len() as u64)
                .expect("footer")
            {
                ravel_rspan::footer::SuffixOutcome::Ready(footer) => {
                    footer
                        .section(ravel_rspan::footer::kind::KEY_IDX)
                        .expect("a KEY_IDX section")
                        .len
                }
                ravel_rspan::footer::SuffixOutcome::NeedRange { .. } => {
                    panic!("the whole object holds its footer")
                }
            }
        }

        /// Issue #4348: `--json` carries the budget, the passes, the pairs
        /// and the ranged reads split by phase. At a budget of one pair, with
        /// the section hold off, the part's three trace ids take three
        /// passes; each reads the object's footer with one suffix GET, which
        /// returns the whole object since it is under the 8 KiB suffix, and
        /// its KEY_IDX section with one range GET of exactly the section's
        /// length.
        #[tokio::test]
        async fn the_json_report_carries_the_passes_and_phase_costs() {
            let (report, printed, object) = rebuild_json_at(1, Some(0)).await;
            let key_idx_len = key_idx_len(&object);
            let object_len = object.len() as u64;
            assert!(object_len < 8 * 1024, "{object_len}");
            assert_ne!(object_len, key_idx_len);
            let passes = u64::from(TRACES);
            let value: serde_json::Value =
                serde_json::from_str(&printed).expect("one JSON document");
            assert_eq!(value["key_index_build_max_pairs"], 1, "{printed}");
            assert_eq!(value["passes"], passes, "{printed}");
            assert_eq!(
                value["passes_per_field"],
                serde_json::json!({ "trace_id": passes }),
                "{printed}"
            );
            assert_eq!(value["sections_read"], passes, "{printed}");
            assert_eq!(
                value["field_pairs"],
                serde_json::json!({ "trace_id": u64::from(TRACES) }),
                "{printed}"
            );
            assert_eq!(value["footer_phase_ranged_gets"], passes, "{printed}");
            assert_eq!(value["section_phase_ranged_gets"], passes, "{printed}");
            assert_eq!(value["ranged_gets"], 2 * passes, "{printed}");
            assert_eq!(
                value["footer_phase_bytes_read"],
                passes * object_len,
                "{printed}"
            );
            assert_eq!(
                value["section_phase_bytes_read"],
                passes * key_idx_len,
                "{printed}"
            );
            assert_eq!(
                value["section_bytes_read"],
                passes * (object_len + key_idx_len),
                "{printed}"
            );
            let attempt = &value["attempts"][0];
            assert_eq!(attempt["passes"], passes, "{printed}");
            assert_eq!(attempt["sections_read"], passes, "{printed}");
            assert_eq!(attempt["footer_phase_ranged_gets"], passes, "{printed}");
            assert_eq!(attempt["section_phase_ranged_gets"], passes, "{printed}");
            assert_eq!(report.passes, passes);
        }

        /// `--key-index-build-max-pairs` reaches `Catalog::rebuild_key_index`
        /// (issue #4297): at the default budget the part's three trace ids
        /// build in one pass, a suffix GET and a section GET, and one leaf; at
        /// a budget of one pair each pass holds one trace id, so the build
        /// takes three passes, each with its own two GETs and its own leaf.
        #[tokio::test]
        async fn the_pair_budget_reaches_the_rebuild() {
            let default = rebuild_at(ravel_catalog::DEFAULT_KEY_INDEX_BUILD_MAX_PAIRS).await;
            let narrow = rebuild_at(1).await;
            assert_eq!(
                (
                    default.parts_rebuilt,
                    default.ranged_gets,
                    default.leaves_written
                ),
                (1, 2, 1)
            );
            assert_eq!(
                (
                    narrow.parts_rebuilt,
                    narrow.ranged_gets,
                    narrow.leaves_written
                ),
                (1, 6, 3)
            );
        }

        /// Issue #4376: under the default section hold cap, derived from a
        /// budget of one pair as 2,000,000,000 - 88 = 1,999,999,912 bytes,
        /// the three passes read the object's footer and KEY_IDX section
        /// once, and the JSON and text reports carry the cap, the one entry
        /// held and the section's length as the peak held. The leaves are
        /// the three the unheld run writes.
        #[tokio::test]
        async fn the_reports_carry_the_section_hold() {
            let (report, printed, object) = rebuild_json_at(1, None).await;
            let key_idx_len = key_idx_len(&object);
            let object_len = object.len() as u64;
            let value: serde_json::Value =
                serde_json::from_str(&printed).expect("one JSON document");
            assert_eq!(value["passes"], u64::from(TRACES), "{printed}");
            assert_eq!(
                value["section_hold_cap_bytes"], 1_999_999_912u64,
                "{printed}"
            );
            assert_eq!(value["section_hold_entries"], 1, "{printed}");
            assert_eq!(value["section_hold_peak_bytes"], key_idx_len, "{printed}");
            assert_eq!(value["footer_phase_ranged_gets"], 1, "{printed}");
            assert_eq!(value["section_phase_ranged_gets"], 1, "{printed}");
            assert_eq!(value["footer_phase_bytes_read"], object_len, "{printed}");
            assert_eq!(value["section_phase_bytes_read"], key_idx_len, "{printed}");
            assert_eq!(report.leaves_written, u64::from(TRACES));

            let (_, text, _) = rebuild_printed_at(1, None, false).await;
            for line in [
                "section_hold_cap_bytes: 1999999912".to_string(),
                "section_hold_entries: 1".to_string(),
                format!("section_hold_peak_bytes: {key_idx_len}"),
                "footer_phase_ranged_gets: 1".to_string(),
                "section_phase_ranged_gets: 1".to_string(),
            ] {
                assert_eq!(
                    text.lines().filter(|l| *l == line).count(),
                    1,
                    "{line:?} in {text}"
                );
            }
            let (_, unheld, _) = rebuild_printed_at(1, Some(0), false).await;
            for line in [
                "section_hold_cap_bytes: 0",
                "section_hold_entries: 0",
                "section_hold_peak_bytes: 0",
                "footer_phase_ranged_gets: 3",
            ] {
                assert_eq!(
                    unheld.lines().filter(|l| *l == line).count(),
                    1,
                    "{line:?} in {unheld}"
                );
            }
        }
    }

    fn stamped_snapshot_entry(
        writer: u8,
        stats: &[ravel_proto::commit::v1::DeclaredColumnMinMax],
    ) -> ravel_proto::catalog::v1::SnapshotEntry {
        ravel_proto::catalog::v1::SnapshotEntry {
            level: 0,
            shard: 0,
            ingest_hour_bucket: 10,
            writer_id: vec![writer; 16],
            writer_epoch: 1,
            writer_seq: u64::from(writer),
            content_hash: vec![0xBB; 32],
            object_size: 4_096,
            min_event_ts_ns: 0,
            max_event_ts_ns: 100,
            sample_count: super::stamp_fixture::ROWS,
            series_count: 1,
            segment_format_version: 4,
            created_unix_ns: 1_000,
            declared_column_stats: stats.iter().map(super::stamp_fixture::to_catalog).collect(),
        }
    }

    /// Each field prints its own presence: ABSENT for a missing field, never
    /// 0, and fields 6 and 7 apart.
    #[test]
    fn a_stamp_entry_prints_every_field_present_and_absent() {
        use super::stamp_fixture::*;
        let mut entry = narrow();
        assert_eq!(
            declared_stamp_entry_text(&entry),
            "name=\"AdvEngineID\" declared_type=2 (I64) min=0 max=3 null_count=0 sum=12 \
             sum_wide=ABSENT zero_count=4"
        );
        entry.sum = None;
        entry.zero_count = None;
        entry.min = None;
        entry.max = Some(ravel_proto::commit::v1::DeclaredColumnStatValue { kind: None });
        assert_eq!(
            declared_stamp_entry_text(&entry),
            "name=\"AdvEngineID\" declared_type=2 (I64) min=ABSENT max=EMPTY null_count=0 \
             sum=ABSENT sum_wide=ABSENT zero_count=ABSENT"
        );
        entry.sum = Some(0);
        entry.zero_count = Some(0);
        entry.declared_type = 9;
        assert_eq!(
            declared_stamp_entry_text(&entry),
            "name=\"AdvEngineID\" declared_type=9 (UNKNOWN) min=ABSENT max=EMPTY null_count=0 \
             sum=0 sum_wide=ABSENT zero_count=0"
        );
    }

    /// Field 7 prints as the exact i128 decimal at 16 bytes, past i64 in
    /// both directions, and as INVALID with its length otherwise.
    #[test]
    fn sum_wide_prints_the_exact_decimal_or_invalid() {
        let mut entry = super::stamp_fixture::wide();
        let text = |e: &ravel_proto::commit::v1::DeclaredColumnMinMax| {
            let line = declared_stamp_entry_text(e);
            let start = line.find(" sum_wide=").expect("a sum_wide field") + 1;
            let end = line.find(" zero_count=").expect("a zero_count field");
            line[start..end].to_string()
        };
        assert_eq!(text(&entry), "sum_wide=46116860184273879040");
        entry.sum_wide = (i128::from(i64::MIN) - 1).to_le_bytes().to_vec();
        assert_eq!(text(&entry), "sum_wide=-9223372036854775809");
        entry.sum_wide = vec![0xFF; 15];
        assert_eq!(text(&entry), "sum_wide=INVALID(15 bytes)");
        entry.sum_wide = vec![1; 17];
        assert_eq!(text(&entry), "sum_wide=INVALID(17 bytes)");
    }

    /// The lines print the wire entries, the both-sums entry included, while
    /// kept counts what the reader keeps: an entry that breaks a decision 2
    /// clause shows as kept below entries.
    #[test]
    fn the_stamp_lines_show_the_wire_and_kept_shows_the_drop() {
        use super::stamp_fixture::*;
        let record = ravel_proto::commit::v1::CommitRecord {
            sample_count: ROWS,
            declared_column_stats: entries(),
            ..Default::default()
        };
        let kept = ravel_commit::declared_stats::read_commit_record(&record)
            .covered()
            .len();
        assert_eq!(kept, 4);
        assert_eq!(
            declared_stamp_lines(&record.declared_column_stats, kept, "  "),
            lines("  ")
        );
        // A zero count above the non-null count breaks a decision 2 clause.
        let mut bad = narrow();
        bad.zero_count = Some(ROWS + 1);
        let record = ravel_proto::commit::v1::CommitRecord {
            sample_count: ROWS,
            declared_column_stats: vec![bad, pre_adr()],
            ..Default::default()
        };
        let kept = ravel_commit::declared_stats::read_commit_record(&record)
            .covered()
            .len();
        assert_eq!(
            declared_stamp_lines(&record.declared_column_stats, kept, "")
                .last()
                .map(String::as_str),
            Some("stamp: entries=2 kept=1")
        );
        let entry = stamped_snapshot_entry(1, &record.declared_column_stats);
        assert_eq!(
            snapshot_entry_stamp_lines(&entry, "")
                .last()
                .map(String::as_str),
            Some("stamp: entries=2 kept=1")
        );
    }

    /// `catalog inspect` over a `.csnap` part carrying the fields: the census
    /// line under `entries (decoded):`, and with `--entries` each entry's
    /// identity and stamp lines, compared line for line.
    #[tokio::test]
    async fn inspect_prints_the_stamp_census_and_each_entry_stamp() {
        use super::stamp_fixture;
        let store = Arc::new(MemoryStore::new());
        let tenant = "cli-inspect-stamps";
        let tenant_hash = TenantId::new(tenant).hash();
        let entries = vec![
            stamped_snapshot_entry(1, &stamp_fixture::entries()),
            stamped_snapshot_entry(2, &[stamp_fixture::pre_adr()]),
            stamped_snapshot_entry(3, &[]),
            ravel_proto::catalog::v1::SnapshotEntry {
                level: 1,
                writer_id: [[0xC1; 8], [0xC2; 8], [0xC3; 8], [0xC4; 8]].concat(),
                writer_epoch: 2,
                writer_seq: 0,
                ..stamped_snapshot_entry(4, &[])
            },
        ];
        let part_bytes =
            ravel_catalog::encode_part(tenant_hash.0, 0, 1, 20, &entries).expect("encode part");
        let key = format!("t/{}/catalog/m/snap/part0.rcs", tenant_hash.to_hex());
        store
            .put(
                &key,
                part_bytes.clone().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put part");
        let head = SnapshotHead {
            format_version: ravel_catalog::HEAD_FORMAT_VERSION_1,
            tenant_hash: tenant_hash.0.to_vec(),
            signal: 0,
            shard_count: 1,
            watermark_hour: 20,
            parts: vec![SnapshotPartRef {
                key,
                blake3: vec![0; 32],
                size: part_bytes.len() as u64,
                entry_count: 4,
                watermark_hour: 20,
                min_hour: 0,
                column_stats: None,
                key_index: Vec::new(),
                retired_hours: Vec::new(),
            }],
            folder_id: vec![0u8; 16],
            created_unix_ns: 0,
            postings: None,
            shard_generation_count: 1,
            rollups: None,
        };
        store
            .put(
                &head_key(&tenant_hash, Signal::Metrics),
                ravel_catalog::encode_head(&head)
                    .expect("encode head")
                    .into(),
                PutOptions::default(),
            )
            .await
            .expect("put head");

        let render = |entries: bool| {
            let store = store.clone();
            async move {
                let mut report = String::new();
                render_inspect_with_entries(
                    store,
                    StoreSelection::explicit(crate::store::StoreKind::Memory),
                    tenant,
                    SignalArg::Metrics,
                    entries,
                    &mut report,
                )
                .await
                .expect("inspect renders");
                report
            }
        };
        let after_count = |report: &str| -> Vec<String> {
            let lines: Vec<String> = report.lines().map(str::to_string).collect();
            let at = lines
                .iter()
                .position(|l| l == "    entries (decoded): 4")
                .unwrap_or_else(|| panic!("no entries line in:\n{report}"));
            lines[at + 1..].to_vec()
        };
        let census = "    stamps: entries=4 stamped=2 with_sum=1 with_sum_wide=1 with_zero_count=1"
            .to_string();

        let plain = render(false).await;
        assert_eq!(after_count(&plain), vec![census.clone()], "{plain}");

        let t = tenant_hash.to_hex();
        let l0_key = |writer: &str, seq: &str| {
            format!(
                "key=t/{t}/m/l0/0000/{w}-{w2}-{w2}-{w2}-{w6}.1.{seq}.bbbbbbbbbbbbbbbb.rseg",
                w = writer.repeat(4),
                w2 = writer.repeat(2),
                w6 = writer.repeat(6),
            )
        };
        let listed = render(true).await;
        let mut want = vec![
            census,
            format!(
                "      entry[0] level=0 shard=0 ingest_hour_bucket=10 writer_id={} \
                 writer_epoch=1 writer_seq=1 {}",
                "01".repeat(16),
                l0_key("01", "00000000000000000001")
            ),
        ];
        want.extend(stamp_fixture::lines("        "));
        want.push(format!(
            "      entry[1] level=0 shard=0 ingest_hour_bucket=10 writer_id={} \
             writer_epoch=1 writer_seq=2 {}",
            "02".repeat(16),
            l0_key("02", "00000000000000000002")
        ));
        want.push(
            "        stamp[0]: name=\"ResolutionWidth\" declared_type=2 (I64) min=800 max=1920 \
             null_count=1 sum=ABSENT sum_wide=ABSENT zero_count=ABSENT"
                .to_string(),
        );
        want.push("        stamp: entries=1 kept=1".to_string());
        want.push(format!(
            "      entry[2] level=0 shard=0 ingest_hour_bucket=10 writer_id={} \
             writer_epoch=1 writer_seq=3 {}",
            "03".repeat(16),
            l0_key("03", "00000000000000000003")
        ));
        want.push("        stamp: entries=0 kept=0".to_string());
        want.push(format!(
            "      entry[3] level=1 shard=0 ingest_hour_bucket=10 writer_id={}{}{}{} \
             writer_epoch=2 writer_seq=0 \
             key=t/{t}/m/l1/0000/19700101T10/c1c1c1c1c1c1c1c1.0002.bbbbbbbbbbbbbbbb.rseg",
            "c1".repeat(8),
            "c2".repeat(8),
            "c3".repeat(8),
            "c4".repeat(8),
        ));
        want.push("        stamp: entries=0 kept=0".to_string());
        assert_eq!(after_count(&listed), want, "{listed}");
    }

    /// An entry whose key cannot be derived prints `UNDERIVABLE(<reason>)`
    /// in place of the key, whole line compared, and the listing still
    /// renders its stamp lines. The part codec refuses these entries, so
    /// they are rendered directly rather than through a stored part.
    #[test]
    fn an_underivable_entry_key_prints_its_reason() {
        let tenant_hash = TenantId::new("cli-inspect-underivable").hash();
        let base = stamped_snapshot_entry(5, &[]);
        let line = |entry: ravel_proto::catalog::v1::SnapshotEntry| {
            snapshot_entry_lines(0, &tenant_hash, Signal::Logs, &entry)
        };
        let lines = line(ravel_proto::catalog::v1::SnapshotEntry {
            writer_id: vec![5; 15],
            ..base.clone()
        });
        assert_eq!(
            lines,
            vec![
                format!(
                    "      entry[0] level=0 shard=0 ingest_hour_bucket=10 writer_id={} \
                     writer_epoch=1 writer_seq=5 key=UNDERIVABLE(writer_id is 15 bytes, not 16)",
                    "05".repeat(15)
                ),
                "        stamp: entries=0 kept=0".to_string(),
            ]
        );
        let key_of = |entry: ravel_proto::catalog::v1::SnapshotEntry| {
            let first = line(entry).remove(0);
            let at = first.find(" key=").expect("a key field");
            first[at + 1..].to_string()
        };
        assert_eq!(
            key_of(ravel_proto::catalog::v1::SnapshotEntry {
                content_hash: vec![0xBB; 31],
                ..base.clone()
            }),
            "key=UNDERIVABLE(content_hash is 31 bytes, not 32)"
        );
        assert_eq!(
            key_of(ravel_proto::catalog::v1::SnapshotEntry {
                level: 2,
                ..base.clone()
            }),
            "key=UNDERIVABLE(level 2 is neither 0 nor 1)"
        );
        let level1 = ravel_proto::catalog::v1::SnapshotEntry {
            level: 1,
            writer_id: vec![0xC1; 32],
            ..base.clone()
        };
        assert_eq!(
            key_of(ravel_proto::catalog::v1::SnapshotEntry {
                writer_epoch: u64::from(u32::MAX) + 1,
                ..level1.clone()
            }),
            "key=UNDERIVABLE(part index 4294967296 exceeds u32)"
        );
        assert_eq!(
            key_of(ravel_proto::catalog::v1::SnapshotEntry {
                writer_id: vec![0xC1; 16],
                ..level1.clone()
            }),
            "key=UNDERIVABLE(level 1 writer_id is 16 bytes, not 32)"
        );
        assert_eq!(
            key_of(ravel_proto::catalog::v1::SnapshotEntry {
                writer_epoch: 10_000,
                ..level1
            }),
            "key=UNDERIVABLE(part index 10000 exceeds the 4-digit key width (max 9999))"
        );
        assert_eq!(
            key_of(ravel_proto::catalog::v1::SnapshotEntry {
                shard: 10_000,
                ..base
            }),
            "key=UNDERIVABLE(shard 10000 exceeds the 4-digit key width (max 9999))"
        );
    }

    fn outcome(
        previous_watermark_hour: Option<u32>,
        watermark_hour: Option<u32>,
        rebuilt: bool,
        refold_hours_reconciled: usize,
    ) -> RefoldFoldOutcome {
        RefoldFoldOutcome {
            previous_watermark_hour,
            watermark_hour,
            rebuilt,
            refold_hours_reconciled,
        }
    }

    /// `(asked, relisted, not_named, unsealed, not_advanced)`, after
    /// asserting the last four sum to `asked`.
    fn figures(
        from: u32,
        to: u32,
        outcome: RefoldFoldOutcome,
    ) -> anyhow::Result<(u64, u64, u64, u64, u64)> {
        let f = refold_figures(&RefoldRequest::from_hours(from..=to), outcome, 26)?;
        assert_eq!(
            f.relisted + f.not_named + f.unsealed + f.not_advanced,
            f.asked,
            "{f:?}"
        );
        Ok((f.asked, f.relisted, f.not_named, f.unsealed, f.not_advanced))
    }

    #[test]
    fn refold_figures_follow_the_kind_of_fold() {
        let figures = |from, to, outcome| figures(from, to, outcome).expect("figures");
        // First fold: every requested hour at or below the watermark.
        assert_eq!(
            figures(5, 205, outcome(None, Some(200), false, 0)),
            (201, 196, 0, 5, 0)
        );
        // First fold that sealed nothing.
        assert_eq!(
            figures(5, 5, outcome(None, None, false, 0)),
            (1, 0, 0, 1, 0)
        );
        // Rebuild: the same rule, whatever the previous watermark.
        assert_eq!(
            figures(5, 205, outcome(Some(300), Some(200), true, 0)),
            (201, 196, 0, 5, 0)
        );
        // Advancing fold from 200 to 201: lo = 174, so 174..=201 (28 hours)
        // are listed anyway, the targeted pass reported 3 of the 74 below
        // that, and 202..=210 are unsealed.
        assert_eq!(
            figures(100, 210, outcome(Some(200), Some(201), false, 3)),
            (111, 31, 71, 9, 0)
        );
        // Inside the window alone, nothing from the targeted pass.
        assert_eq!(
            figures(199, 200, outcome(Some(201), Some(202), false, 0)),
            (2, 2, 0, 0, 0)
        );
        // The window floor saturates at hour 0.
        assert_eq!(
            figures(0, 3, outcome(Some(10), Some(11), false, 0)),
            (4, 4, 0, 0, 0)
        );
        // No advance: only the targeted pass counts, held-open hours or not.
        assert_eq!(
            figures(195, 201, outcome(Some(201), Some(201), false, 0)),
            (7, 0, 0, 0, 7)
        );
        assert_eq!(
            figures(5, 201, outcome(Some(201), Some(201), false, 1)),
            (197, 1, 0, 0, 196)
        );
        assert_eq!(
            figures(200, 203, outcome(Some(201), Some(201), false, 0)),
            (4, 0, 0, 2, 2)
        );
    }

    #[test]
    fn refold_figures_refuse_a_reconciled_count_the_request_cannot_hold() {
        // Advancing: one reconciled, but no requested hour sits below lo.
        let err = figures(199, 200, outcome(Some(201), Some(202), false, 1))
            .expect_err("underflow below lo");
        assert!(
            err.to_string().contains(
                "refold_hours_reconciled 1 is more than the 0 requested hours below the \
                 reconcile window floor 175"
            ),
            "{err}"
        );
        // Not advancing: two reconciled out of one sealed requested hour.
        let err = figures(5, 5, outcome(Some(201), Some(201), false, 2))
            .expect_err("underflow of the sealed hours");
        assert!(
            err.to_string()
                .contains("refold_hours_reconciled 2 is more than the 1 sealed requested hours"),
            "{err}"
        );
        // Nothing sealed, yet the targeted pass reported an hour.
        figures(5, 5, outcome(None, None, false, 1)).expect_err("nothing sealed");
    }

    #[test]
    fn refold_hours_accept_exactly_the_cap() {
        let cap = refold_hours_cap();
        let now = 1_000 * NS_PER_HOUR;
        let request = RefoldHours {
            from_hour: 1,
            to_hour: cap,
        }
        .request(now)
        .expect("exactly the cap");
        assert_eq!(request.len(), cap as usize);
        let err = RefoldHours {
            from_hour: 1,
            to_hour: cap + 1,
        }
        .request(now)
        .expect_err("cap + 1");
        assert!(
            err.to_string().contains(&format!(
                "names {} hours, more than the {cap} one fold re-lists; split the range into \
                 runs of at most {cap} hours",
                cap + 1
            )),
            "{err}"
        );
    }

    #[test]
    fn refold_hours_refuse_a_reversed_range_and_an_hour_not_begun() {
        let now = 100 * NS_PER_HOUR + 1;
        let err = RefoldHours {
            from_hour: 6,
            to_hour: 5,
        }
        .request(now)
        .expect_err("reversed");
        assert!(err.to_string().contains("--refold-from-hour 6"), "{err}");
        let err = RefoldHours {
            from_hour: 5,
            to_hour: 101,
        }
        .request(now)
        .expect_err("not begun");
        assert!(
            err.to_string()
                .contains("--refold-to-hour 101 is later than the current ingest hour 100"),
            "{err}"
        );
        let request = RefoldHours {
            from_hour: 98,
            to_hour: 100,
        }
        .request(now)
        .expect("the current hour is allowed");
        assert_eq!(request.hours().collect::<Vec<_>>(), vec![98, 99, 100]);
    }
}
