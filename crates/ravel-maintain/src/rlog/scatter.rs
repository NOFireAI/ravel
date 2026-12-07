//! The one-pass scatter route's entry (issue #3853, phase 4; issue #4963;
//! ADR-3853, scatter amendment S1, S2, S4, S6).
//!
//! With [`CompactorConfig::rlog_scatter_route`] on, the merge calls
//! [`scatter_merge`] where it would call `two_level_merge`, and nowhere
//! else. The route spills the unit's rows to scratch ([`spill_inputs`]) and
//! builds the published parts from them ([`build_parts`]). It either returns
//! the parts it built or a [`ScatterRefusal`], after which the merge runs
//! `two_level_merge` exactly as with the switch off. Checks, in the order
//! they run:
//!
//! 1. Before any read, [`precheck`]: an input with a sort descriptor, a
//!    stored-size target below the memory split target, range cutting off,
//!    or no scratch directory refuses.
//! 2. With the worker counts known,
//!    [`crate::compact::check_unit_estimate_after_plan`] (issue #4927): a
//!    unit the model says cannot publish inside its lifetime stops with an
//!    error, not a refusal.
//! 3. Before the first block GET, the unit reserves the route's scratch need
//!    ([`CompactorConfig::rlog_scatter_scratch_need_percent`] of its inputs'
//!    stored bytes, by default the two-level merge's ADR-3853 D2 figure). A
//!    refused admission is a refusal.
//! 4. During the spill, every extent write is charged to a
//!    [`RouteAllowance`], which refuses a write that would take the spill's
//!    bytes past that need or the unit past `--maintain-scratch-max-bytes`.
//! 5. After the spill, [`crate::compact::check_run_deadline`] at
//!    [`DeadlineAbandonReason::BetweenLevels`] stops a unit past its
//!    deadline with an error.
//! 6. After the spill, [`decide`]: a gathered row with a residual attribute
//!    that has no column in its input, more distinct dynamic column `(name,
//!    type)` pairs than the published writer's column cap, or a spilled row
//!    total other than the unit's record count refuses. The overflow check
//!    also covers the moved typed attribute occurrence the emit stage
//!    refuses ([`super::scatter_emit::ScatterIneligible`]): the ranged
//!    gatherer moves an `attrs_raw` pair into a column cell only for a pair
//!    its object has no column for, and counts that row as overflowed.
//! 7. [`plan_windows`] replays the build's windows from the spill's chunk
//!    entries and refuses a carry over the window budget.
//! 8. [`build_parts`] lands each part through `finalize_part`, which checks
//!    the run deadline before the part's PUT.
//!
//! Every refusal is decided in steps 1 to 7, before [`build_parts`] starts,
//! so before any part PUT. Any error the build returns, including a refusal
//! it could still raise, propagates as a [`MaintainError`]
//! ([`build_error`]), so the merge never falls back after a part has
//! landed. On a refusal the route drops its extents and closes its scratch
//! unit, which gives the reservation back, before it returns, logs one line
//! and counts the unit's rows as fallback rows on the request ledger.
//! Errors other than refusals propagate unchanged.

use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use ravel_logseg::{LogStreamId, RlogConfig};
use ravel_object_store::{ObjectStoreBackend, StoreError};

use super::scatter_build::{
    ScatterBuildError, ScatterBuildPlan, ScatterBuildStats, build_parts, plan_windows,
};
use super::scatter_spill::{DEFAULT_GROUP_MEMORY_BYTES, SpillError, SpillParams, spill_inputs};
use super::{
    LevelStop, MergeOutput, OutputSpec, RangeCut, RlogInputCatalog, ScratchCap, ScratchReservation,
    ScratchUnit, TwoLevelTarget, level2_encode_builders, level2_ranges, lock_scratch_dir,
    scratch_blocking, usable_cores,
};
use crate::bucket::Bucket;
use crate::compact::DeadlineAbandonReason;
use crate::config::CompactorConfig;
use crate::error::{MaintainError, Result};
use crate::rlog_scratch_extent::{ExtentError, ExtentReader, ScratchAllowance};

/// Why the scatter route declined a unit, which the two-level merge then
/// builds. Every variant is decided before the route's first part PUT.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(super) enum ScatterRefusal {
    /// Input `input` carries a sort descriptor (ADR-3853 S2).
    #[error("input {input} carries a sort descriptor")]
    SortDescriptor { input: usize },
    /// The stored-size target sits below the memory split target, where the
    /// row path closes parts on an exact-encode probe.
    #[error("stored-size target {stored_target} is below the memory split target {memory_target}")]
    StoredTargetBelowMemory {
        stored_target: u64,
        memory_target: u64,
    },
    /// The merge does not cut its output into ranges.
    #[error("range cutting is off")]
    RangeCutOff,
    /// No scratch directory is configured.
    #[error("no scratch directory is configured")]
    NoScratchDir,
    /// The scratch directory could not admit the unit's need.
    #[error(
        "scratch admission refused a need of {need} bytes with {free} free and {reserved} reserved"
    )]
    ScratchHeadroom { need: u64, free: u64, reserved: u64 },
    /// An extent write would have taken the spill past the unit's need.
    #[error("an extent write of {bytes} bytes would pass the unit's scratch need of {need}")]
    ScratchNeed { bytes: u64, need: u64 },
    /// An extent write would have taken the scratch directory past
    /// `--maintain-scratch-max-bytes`.
    #[error("an extent write of {bytes} bytes would pass the scratch cap of {max_bytes}")]
    ScratchCap { bytes: u64, max_bytes: u64 },
    /// Gathered rows carry a residual attribute whose `(name, type)` has no
    /// column in their input object.
    #[error("{rows} gathered rows carry a residual attribute with no column in their input")]
    ColumnOverflow { rows: u64 },
    /// The unit holds more distinct dynamic column `(name, type)` pairs than
    /// the published writer's column cap.
    #[error("the unit holds more than {cap} distinct dynamic column (name, type) pairs")]
    ColumnPairs { cap: usize },
    /// The spill's row total is not the unit's record count.
    #[error("spilled {spilled} rows ({stream_rows} by stream) of the unit's {records}")]
    RowTotal {
        spilled: u64,
        stream_rows: u64,
        records: u64,
    },
    /// A stream would carry more than the window budget into its next window.
    #[error(
        "stream {stream} would carry {carried} bytes into its next window, over the window \
         budget of {budget}"
    )]
    CarryOverBudget {
        stream: u32,
        carried: u64,
        budget: u64,
    },
}

impl ScatterRefusal {
    /// The refusal's `fallback_reason` label, stable across releases.
    pub(super) fn label(&self) -> &'static str {
        match self {
            ScatterRefusal::SortDescriptor { .. } => "sort_descriptor",
            ScatterRefusal::StoredTargetBelowMemory { .. } => "stored_target_below_memory",
            ScatterRefusal::RangeCutOff => "range_cut_off",
            ScatterRefusal::NoScratchDir => "no_scratch_dir",
            ScatterRefusal::ScratchHeadroom { .. } => "scratch_headroom",
            ScatterRefusal::ScratchNeed { .. } => "scratch_need",
            ScatterRefusal::ScratchCap { .. } => "scratch_cap",
            ScatterRefusal::ColumnOverflow { .. } => "column_overflow",
            ScatterRefusal::ColumnPairs { .. } => "column_pairs",
            ScatterRefusal::RowTotal { .. } => "row_total",
            ScatterRefusal::CarryOverBudget { .. } => "carry_over_budget",
        }
    }
}

/// What [`scatter_merge`] did with a unit.
pub(super) enum ScatterOutcome {
    /// The route published the unit.
    Built(MergeOutput),
    /// The route declined the unit and released its scratch; the two-level
    /// merge builds it. [`fall_back`] has logged the refusal and put its
    /// label on the request ledger.
    Refused,
}

/// The unit the merge hands the route: where its parts go, its inputs in
/// canonical order and its stream order.
pub(super) struct ScatterUnit<'a> {
    pub(super) store: &'a dyn ObjectStoreBackend,
    pub(super) config: &'a CompactorConfig,
    pub(super) bucket: &'a Bucket,
    pub(super) input_set_hash: &'a [u8; 32],
    pub(super) dry_run: bool,
    pub(super) retain_bytes: bool,
    pub(super) catalogs: &'a Arc<[RlogInputCatalog]>,
    pub(super) stream_ids: &'a [LogStreamId],
    pub(super) range_cut: RangeCut,
}

/// Settings a test pins in place of the route's derived ones.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RouteTuning {
    pub(super) spill_workers: Option<usize>,
    pub(super) group_memory_bytes: Option<u64>,
    pub(super) window_budget_bytes: Option<u64>,
    pub(super) column_pair_cap: Option<usize>,
}

#[cfg(test)]
thread_local! {
    /// The calling thread's [`RouteTuning`], read once when a route starts.
    pub(super) static ROUTE_TUNING: std::cell::Cell<RouteTuning> =
        const { std::cell::Cell::new(RouteTuning {
            spill_workers: None,
            group_memory_bytes: None,
            window_budget_bytes: None,
            column_pair_cap: None,
        }) };
}

fn route_tuning() -> RouteTuning {
    #[cfg(test)]
    {
        ROUTE_TUNING.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        RouteTuning::default()
    }
}

/// How one route run is sized, from the unit's core share and resident
/// ceiling `U`.
#[derive(Debug, Clone)]
struct RoutePlan {
    share: usize,
    spill: SpillParams,
    range_workers: usize,
    encode_tasks: usize,
    window_budget_bytes: u64,
}

impl RoutePlan {
    /// The spill runs one decode worker per core of the share, each group
    /// under `U / workers` and at most [`DEFAULT_GROUP_MEMORY_BYTES`]. The
    /// build runs level 2's `W2` range workers, each under `U / W2`: `E` part
    /// builders take at most half of that ([`level2_encode_builders`]) and
    /// the window budget is what they leave. The column pair cap is the
    /// published writer's dynamic column cap.
    fn new(config: &CompactorConfig, tuning: &RouteTuning) -> Self {
        let share = config.unit_core_share(usable_cores());
        let ceiling = config.merge_resident_ceiling();
        let part_target = config.rlog_memory_target_bytes();
        let spill_workers = tuning
            .spill_workers
            .or(config.rlog_scatter_spill_workers)
            .unwrap_or(share)
            .max(1);
        let group_memory_bytes = tuning
            .group_memory_bytes
            .or(config.rlog_scatter_group_memory_bytes)
            .unwrap_or_else(|| {
                DEFAULT_GROUP_MEMORY_BYTES
                    .min(ceiling / spill_workers as u64)
                    .max(1)
            });
        let range_workers = config.level2_workers.unwrap_or(share).max(1);
        let per_worker = ceiling / range_workers as u64;
        let encode_tasks = config
            .rlog_scatter_encode_tasks
            .unwrap_or_else(|| level2_encode_builders(share, per_worker / 2, 0, 0, part_target))
            .max(1);
        let window_budget_bytes = tuning.window_budget_bytes.unwrap_or_else(|| {
            per_worker
                .saturating_sub((encode_tasks as u64).saturating_mul(part_target))
                .max(1)
        });
        RoutePlan {
            share,
            spill: SpillParams {
                group_memory_bytes,
                decode_workers: spill_workers,
                column_pair_cap: tuning
                    .column_pair_cap
                    .unwrap_or(RlogConfig::default().max_dynamic_columns),
                ..SpillParams::for_unit(config)
            },
            range_workers,
            encode_tasks,
            window_budget_bytes,
        }
    }
}

/// The unit's scratch allowance on the route: every extent write is charged
/// against the unit's admitted need and, under a configured cap, against
/// `--maintain-scratch-max-bytes` through the unit's [`ScratchCap`]. A
/// refused write charges neither, and the first refusal's limit is kept for
/// the [`ScatterRefusal`].
struct RouteAllowance {
    need: u64,
    cap: Option<ScratchCap>,
    state: Mutex<AllowanceState>,
}

#[derive(Debug, Default)]
struct AllowanceState {
    used: u64,
    refused: Option<ScatterRefusal>,
}

impl RouteAllowance {
    fn new(need: u64, cap: Option<ScratchCap>) -> Self {
        RouteAllowance {
            need,
            cap,
            state: Mutex::new(AllowanceState::default()),
        }
    }

    /// The first refusal, if any write was refused.
    fn refused(&self) -> Option<ScatterRefusal> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refused
            .clone()
    }
}

impl ScratchAllowance for RouteAllowance {
    fn charge(&self, bytes: u64) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let used = state.used.saturating_add(bytes);
        let refusal = if used > self.need {
            Some(ScatterRefusal::ScratchNeed {
                bytes,
                need: self.need,
            })
        } else {
            match &self.cap {
                Some(cap) if !cap.charge(bytes) => Some(ScatterRefusal::ScratchCap {
                    bytes,
                    max_bytes: cap.max_bytes,
                }),
                _ => None,
            }
        };
        match refusal {
            Some(refusal) => {
                state.refused.get_or_insert(refusal);
                false
            }
            None => {
                state.used = used;
                true
            }
        }
    }
}

/// The route's scratch need in percent of its inputs' stored bytes. A test's
/// `SCRATCH_NEED_PERCENT` override, which the two-level merge reads too, wins
/// over the configuration.
fn route_need_percent(config: &CompactorConfig) -> u64 {
    #[cfg(test)]
    if let Some(percent) = super::SCRATCH_NEED_PERCENT.with(std::cell::Cell::get) {
        return percent;
    }
    u64::from(config.rlog_scatter_scratch_need_percent)
}

/// Check 1 of the module docs: the scratch directory the route runs in, or
/// the refusal of a unit the route cannot take, decided from the
/// configuration alone. `keyed_input` is the first input carrying a sort
/// descriptor.
fn precheck(
    config: &CompactorConfig,
    keyed_input: Option<usize>,
    range_cut: RangeCut,
) -> std::result::Result<&Path, ScatterRefusal> {
    if let Some(input) = keyed_input {
        return Err(ScatterRefusal::SortDescriptor { input });
    }
    let stored_target = config.rlog_stored_target_bytes();
    let memory_target = config.rlog_memory_target_bytes();
    if stored_target < memory_target {
        return Err(ScatterRefusal::StoredTargetBelowMemory {
            stored_target,
            memory_target,
        });
    }
    if range_cut != RangeCut::On {
        return Err(ScatterRefusal::RangeCutOff);
    }
    config
        .scratch_dir
        .as_deref()
        .ok_or(ScatterRefusal::NoScratchDir)
}

/// Check 6 of the module docs, over what the spill of a unit holding
/// `unit_rows` records reports, with `pair_cap` the spill's column pair cap.
fn decide(
    overflow_rows: u64,
    column_pairs_capped: bool,
    pair_cap: usize,
    spilled_rows: u64,
    stream_rows: &[u64],
    unit_rows: u64,
) -> Option<ScatterRefusal> {
    if overflow_rows > 0 {
        return Some(ScatterRefusal::ColumnOverflow {
            rows: overflow_rows,
        });
    }
    if column_pairs_capped {
        return Some(ScatterRefusal::ColumnPairs { cap: pair_cap });
    }
    let by_stream = stream_rows.iter().fold(0u64, |a, n| a.saturating_add(*n));
    if spilled_rows != unit_rows || by_stream != unit_rows {
        return Some(ScatterRefusal::RowTotal {
            spilled: spilled_rows,
            stream_rows: by_stream,
            records: unit_rows,
        });
    }
    None
}

/// The spill's writer ranges: level 2's ranges over an upper bound of each
/// stream's rows, every candidate block of the stream counted whole. A
/// reader range's scratch is released once the build has built every stream
/// in it, so these set only how early scratch is given back.
fn spill_ranges(
    catalogs: &[RlogInputCatalog],
    stream_ids: &[LogStreamId],
    quantum: u64,
) -> Result<Vec<Range<u32>>> {
    let mut estimates = vec![0u64; stream_ids.len()];
    for catalog in catalogs {
        for entry in catalog.reader.stream_dir().entries() {
            let Ok(ordinal) = stream_ids.binary_search(&entry.stream_id) else {
                return Err(MaintainError::Invariant(format!(
                    "input {} carries stream {} outside the unit's stream order",
                    catalog.object_key,
                    entry.stream_id.to_hex()
                )));
            };
            let Some(locs) = catalog.reader.stream_blocks(&entry.stream_id)? else {
                continue;
            };
            let rows = locs
                .iter()
                .flat_map(|loc| loc.block_indices().iter())
                .filter_map(|b| catalog.pricing.block_rows.get(*b))
                .fold(0u64, |a, n| a.saturating_add(u64::from(*n)));
            if let Some(e) = estimates.get_mut(ordinal) {
                *e = e.saturating_add(rows);
            }
        }
    }
    level2_ranges(&estimates, quantum)
        .into_iter()
        .filter(|r| !r.is_empty())
        .map(|r| {
            let start = u32::try_from(r.start);
            let end = u32::try_from(r.end);
            match (start, end) {
                (Ok(start), Ok(end)) => Ok(start..end),
                _ => Err(MaintainError::Invariant(format!(
                    "stream range {r:?} past u32"
                ))),
            }
        })
        .collect()
}

/// An extent failure as the merge reports it: a filesystem error as a
/// permanent store error, as the two-level merge reports its scratch errors,
/// anything else as an invariant breach.
fn extent_error(e: ExtentError) -> MaintainError {
    match e {
        ExtentError::Io { .. } => {
            MaintainError::Store(StoreError::Permanent(format!("scatter scratch: {e}")))
        }
        other => MaintainError::Invariant(format!("scatter scratch: {other}")),
    }
}

/// A build failure as the merge reports it. The build starts only after
/// every refusal has been decided, so nothing it returns falls back.
fn build_error(e: ScatterBuildError) -> MaintainError {
    match e {
        ScatterBuildError::Maintain(e) => e,
        ScatterBuildError::Extent(e) => extent_error(e),
        other @ (ScatterBuildError::Ineligible(_)
        | ScatterBuildError::Order { .. }
        | ScatterBuildError::CarryOverBudget { .. }) => {
            MaintainError::Invariant(format!("scatter build after the route's checks: {other}"))
        }
    }
}

/// Drop the spill's readers, which removes their extents, on the blocking
/// pool.
async fn drop_readers<R: Send + 'static>(readers: R) {
    if let Err(e) = scratch_blocking(move || {
        drop(readers);
        Ok(())
    })
    .await
    {
        tracing::warn!(error = %e, "scatter route extent drop failed");
    }
}

/// What one route run inside its scratch unit ended with: the parts and the
/// build's figures, or a refusal with the rows the spill had read when it was
/// decided (`None` when the spill stopped partway).
enum InUnit {
    Built(MergeOutput, ScatterBuildStats),
    Refused(ScatterRefusal, Option<u64>),
}

/// Run the route for `unit` (see the module docs), publishing with `output`.
/// Returns the parts it built, or the refusal after which the caller runs the
/// two-level merge; the route's scratch is released either way before this
/// returns. Counts the unit's rows on the request ledger as scatter rows or
/// fallback rows.
pub(super) async fn scatter_merge(
    unit: &ScatterUnit<'_>,
    output: &OutputSpec,
) -> Result<ScatterOutcome> {
    let config = unit.config;
    let tuning = route_tuning();
    let unit_rows = unit
        .catalogs
        .iter()
        .fold(0u64, |a, c| a.saturating_add(c.record_count));
    let keyed_input = unit
        .catalogs
        .iter()
        .position(|c| c.sort_descriptor.is_some());
    let scratch_dir = match precheck(config, keyed_input, unit.range_cut) {
        Ok(dir) => dir,
        Err(refusal) => return Ok(fall_back(unit, refusal, unit_rows, Some(0))),
    };
    let plan = RoutePlan::new(config, &tuning);
    crate::compact::check_unit_estimate_after_plan(
        config,
        None,
        unit_rows,
        plan.spill.decode_workers,
        plan.range_workers,
        plan.share,
    )?;
    let ranges = spill_ranges(unit.catalogs, unit.stream_ids, config.rlog_range_records)?;

    let stored = unit
        .catalogs
        .iter()
        .fold(0u64, |a, c| a.saturating_add(c.object_size));
    let need = stored
        .saturating_mul(route_need_percent(config))
        .div_ceil(100);
    let dir = scratch_dir.to_path_buf();
    scratch_blocking(move || {
        std::fs::create_dir_all(&dir).map_err(|e| {
            MaintainError::Store(StoreError::Permanent(format!(
                "scratch directory {}: {e}",
                dir.display()
            )))
        })?;
        lock_scratch_dir(&dir)
    })
    .await?;
    let reservation =
        match ScratchReservation::admit(scratch_dir, config.scratch_max_bytes, need).await {
            Ok(reservation) => reservation,
            Err(MaintainError::ScratchHeadroom {
                need,
                free,
                reserved,
                ..
            }) => {
                let refusal = ScatterRefusal::ScratchHeadroom {
                    need,
                    free,
                    reserved,
                };
                return Ok(fall_back(unit, refusal, unit_rows, Some(0)));
            }
            Err(e) => return Err(e),
        };
    let allowance = Arc::new(RouteAllowance::new(
        need,
        reservation.cap(config.scratch_max_bytes),
    ));
    let scratch = ScratchUnit::open(scratch_dir, unit.input_set_hash, reservation).await?;
    let ran = run_in_unit(
        unit,
        output,
        scratch.store.root(),
        scratch_dir,
        &ranges,
        allowance,
        &plan,
        unit_rows,
    )
    .await;
    // The reservation is given back here, before a refusal reaches the
    // two-level merge's admission.
    scratch.close().await;
    match ran? {
        InUnit::Built(merged, stats) => {
            if let Some(ledger) = &config.request_ledger {
                ledger.record_scatter_rows(unit_rows);
            }
            tracing::info!(
                signal = ?unit.bucket.signal,
                shard = unit.bucket.shard,
                ingest_hour_bucket = unit.bucket.ingest_hour_bucket,
                rows = unit_rows,
                parts = merged.parts.len(),
                windows = stats.windows,
                peak_carried_bytes = stats.peak_carried_bytes,
                peak_held_bytes = stats.peak_held_bytes,
                scratch_need_bytes = need,
                stored_bytes = stored,
                spill_workers = plan.spill.decode_workers,
                group_memory_bytes = plan.spill.group_memory_bytes,
                range_workers = plan.range_workers,
                encode_tasks = plan.encode_tasks,
                window_budget_bytes = plan.window_budget_bytes,
                read_ns = stats.read_ns,
                order_ns = stats.order_ns,
                append_ns = stats.append_ns,
                cut_ns = stats.cut_ns,
                encode_ns = stats.encode_ns,
                "scatter route built the unit"
            );
            Ok(ScatterOutcome::Built(merged))
        }
        InUnit::Refused(refusal, rows_read) => Ok(fall_back(unit, refusal, unit_rows, rows_read)),
    }
}

/// Log and count a refusal, after the route's scratch is released.
fn fall_back(
    unit: &ScatterUnit<'_>,
    refusal: ScatterRefusal,
    unit_rows: u64,
    rows_read: Option<u64>,
) -> ScatterOutcome {
    if let Some(ledger) = &unit.config.request_ledger {
        ledger.record_scatter_fallback(unit_rows, refusal.label());
    }
    tracing::info!(
        signal = ?unit.bucket.signal,
        shard = unit.bucket.shard,
        ingest_hour_bucket = unit.bucket.ingest_hour_bucket,
        reason = refusal.label(),
        detail = %refusal,
        rows_read,
        unit_rows,
        "scatter route refused the unit; the two-level merge builds it (rows_read is absent when the spill stopped partway)"
    );
    ScatterOutcome::Refused
}

/// Steps 4 to 8 of the module docs inside the unit's scratch directory
/// `unit_dir`. The spill's extents are gone when this returns, whatever it
/// returns.
#[allow(clippy::too_many_arguments)]
async fn run_in_unit(
    unit: &ScatterUnit<'_>,
    output: &OutputSpec,
    unit_dir: &Path,
    scratch_dir: &Path,
    ranges: &[Range<u32>],
    allowance: Arc<RouteAllowance>,
    plan: &RoutePlan,
    unit_rows: u64,
) -> Result<InUnit> {
    let config = unit.config;
    let stop = LevelStop::new(1);
    let spilled = match spill_inputs(
        unit.store,
        config,
        unit.catalogs,
        unit.stream_ids,
        unit_dir,
        ranges,
        Arc::clone(&allowance) as Arc<dyn ScratchAllowance>,
        &plan.spill,
        &stop,
    )
    .await
    {
        Ok(spilled) => spilled,
        Err(SpillError::ScratchRefused { bytes, path }) => {
            let Some(refusal) = allowance.refused() else {
                return Err(MaintainError::Invariant(format!(
                    "scatter spill refused a {bytes}-byte write to {} the allowance did not refuse",
                    path.display()
                )));
            };
            return Ok(InUnit::Refused(refusal, None));
        }
        Err(SpillError::KeyedInput { input }) => {
            return Ok(InUnit::Refused(
                ScatterRefusal::SortDescriptor { input },
                Some(0),
            ));
        }
        Err(e @ SpillError::Ranges { .. }) => {
            return Err(MaintainError::Invariant(e.to_string()));
        }
        Err(SpillError::Extent(e)) => return Err(extent_error(e)),
        Err(SpillError::Maintain(e)) => return Err(e),
    };
    let readers: Arc<[ExtentReader]> = spilled.readers.into();
    let checked = crate::compact::check_run_deadline(config, DeadlineAbandonReason::BetweenLevels)
        .map(|()| {
            decide(
                spilled.overflow_rows,
                spilled.column_pairs_capped,
                plan.spill.column_pair_cap,
                spilled.rows,
                &spilled.stream_rows,
                unit_rows,
            )
        });
    let refusal = match checked {
        Ok(refusal) => refusal,
        Err(e) => {
            drop_readers(readers).await;
            return Err(e);
        }
    };
    if let Some(refusal) = refusal {
        drop_readers(readers).await;
        return Ok(InUnit::Refused(refusal, Some(spilled.rows)));
    }

    let build_plan = ScatterBuildPlan {
        range_workers: plan.range_workers,
        encode_tasks: plan.encode_tasks,
        window_budget_bytes: plan.window_budget_bytes,
        costs: Some(Arc::new(spilled.fragment_costs)),
        width_ns: 1,
        max_open_heads: usize::MAX,
        #[cfg(test)]
        encode_hold: None,
    };
    match plan_windows(
        Arc::clone(&readers),
        spilled.stream_rows.clone(),
        &build_plan,
    )
    .await
    {
        Ok(_) => {}
        Err(ScatterBuildError::CarryOverBudget {
            stream,
            carried,
            budget,
        }) => {
            drop_readers(readers).await;
            let refusal = ScatterRefusal::CarryOverBudget {
                stream,
                carried,
                budget,
            };
            return Ok(InUnit::Refused(refusal, Some(spilled.rows)));
        }
        Err(e) => {
            drop_readers(readers).await;
            return Err(build_error(e));
        }
    }

    let target = TwoLevelTarget {
        store: unit.store,
        config,
        bucket: unit.bucket,
        input_set_hash: unit.input_set_hash,
        dry_run: unit.dry_run,
        retain_bytes: unit.retain_bytes,
        scratch_dir,
    };
    let output = OutputSpec {
        identity: output.identity,
        indexed_fields: output.indexed_fields.clone(),
        key_index_fields: output.key_index_fields.clone(),
        declared: Arc::clone(&output.declared),
        writer: Arc::clone(&output.writer),
    };
    let built = build_parts(
        &target,
        Arc::clone(&readers),
        &spilled.stream_rows,
        &build_plan,
        output,
    )
    .await;
    drop_readers(readers).await;
    let built = built.map_err(build_error)?;
    Ok(InUnit::Built(
        MergeOutput {
            parts: built.parts,
            input_record_count: unit_rows,
            output_record_count: built.stats.rows,
        },
        built.stats,
    ))
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    fn config() -> CompactorConfig {
        CompactorConfig {
            scratch_dir: Some(std::path::PathBuf::from("/scratch")),
            ..CompactorConfig::default()
        }
    }

    #[test]
    fn route_need_reads_the_config_field_and_defaults_to_the_two_level_need() {
        assert_eq!(
            u64::from(crate::config::DEFAULT_RLOG_SCATTER_SCRATCH_NEED_PERCENT),
            super::super::scratch_need_percent()
        );
        assert_eq!(route_need_percent(&config()), 130);
        let wide = CompactorConfig {
            rlog_scatter_scratch_need_percent: 600,
            ..config()
        };
        assert_eq!(route_need_percent(&wide), 600);
        assert_eq!(super::super::scratch_need_percent(), 130);
        super::super::SCRATCH_NEED_PERCENT.with(|p| p.set(Some(7)));
        let overridden = route_need_percent(&wide);
        super::super::SCRATCH_NEED_PERCENT.with(|p| p.set(None));
        assert_eq!(overridden, 7);
    }

    #[test]
    fn route_plan_takes_the_measurement_knobs_and_derives_without_them() {
        let base = CompactorConfig {
            merge_resident_ceiling_bytes: Some(4 << 30),
            level2_workers: Some(2),
            ..config()
        };
        let derived = RoutePlan::new(&base, &RouteTuning::default());
        assert_eq!(derived.spill.decode_workers, derived.share);
        assert_eq!(
            derived.spill.group_memory_bytes,
            DEFAULT_GROUP_MEMORY_BYTES.min((4 << 30) / derived.share as u64)
        );
        assert_eq!(derived.range_workers, 2);

        let knobs = CompactorConfig {
            rlog_scatter_group_memory_bytes: Some(1 << 30),
            rlog_scatter_spill_workers: Some(3),
            rlog_scatter_encode_tasks: Some(5),
            ..base
        };
        let plan = RoutePlan::new(&knobs, &RouteTuning::default());
        assert_eq!(plan.spill.group_memory_bytes, 1 << 30);
        assert_eq!(plan.spill.decode_workers, 3);
        assert_eq!(plan.encode_tasks, 5);
        assert_eq!(plan.range_workers, 2);
    }

    #[test]
    fn precheck_refuses_in_order_before_any_read() {
        let base = config();
        assert_eq!(
            precheck(&base, None, RangeCut::On),
            Ok(Path::new("/scratch"))
        );
        assert_eq!(
            precheck(&base, Some(3), RangeCut::Off),
            Err(ScatterRefusal::SortDescriptor { input: 3 })
        );
        let below = CompactorConfig {
            rlog_max_l1_part_bytes: Some(base.rlog_memory_target_bytes() - 1),
            ..config()
        };
        assert_eq!(
            precheck(&below, None, RangeCut::On),
            Err(ScatterRefusal::StoredTargetBelowMemory {
                stored_target: base.rlog_memory_target_bytes() - 1,
                memory_target: base.rlog_memory_target_bytes(),
            })
        );
        let equal = CompactorConfig {
            rlog_max_l1_part_bytes: Some(base.rlog_memory_target_bytes()),
            ..config()
        };
        assert!(precheck(&equal, None, RangeCut::On).is_ok());
        assert_eq!(
            precheck(&base, None, RangeCut::Off),
            Err(ScatterRefusal::RangeCutOff)
        );
        let no_scratch = CompactorConfig {
            scratch_dir: None,
            ..config()
        };
        assert_eq!(
            precheck(&no_scratch, None, RangeCut::On),
            Err(ScatterRefusal::NoScratchDir)
        );
    }

    #[test]
    fn decide_refuses_overflow_then_pairs_then_row_total() {
        assert_eq!(decide(0, false, 1000, 10, &[4, 6], 10), None);
        assert_eq!(
            decide(2, true, 1000, 9, &[4, 6], 10),
            Some(ScatterRefusal::ColumnOverflow { rows: 2 })
        );
        assert_eq!(
            decide(0, true, 1000, 9, &[4, 6], 10),
            Some(ScatterRefusal::ColumnPairs { cap: 1000 })
        );
        assert_eq!(
            decide(0, false, 1000, 9, &[4, 6], 10),
            Some(ScatterRefusal::RowTotal {
                spilled: 9,
                stream_rows: 10,
                records: 10,
            })
        );
        assert_eq!(
            decide(0, false, 1000, 10, &[4, 5], 10),
            Some(ScatterRefusal::RowTotal {
                spilled: 10,
                stream_rows: 9,
                records: 10,
            })
        );
    }

    #[test]
    fn refusal_labels_are_distinct() {
        let all = [
            ScatterRefusal::SortDescriptor { input: 0 },
            ScatterRefusal::StoredTargetBelowMemory {
                stored_target: 0,
                memory_target: 1,
            },
            ScatterRefusal::RangeCutOff,
            ScatterRefusal::NoScratchDir,
            ScatterRefusal::ScratchHeadroom {
                need: 1,
                free: 0,
                reserved: 0,
            },
            ScatterRefusal::ScratchNeed { bytes: 1, need: 0 },
            ScatterRefusal::ScratchCap {
                bytes: 1,
                max_bytes: 0,
            },
            ScatterRefusal::ColumnOverflow { rows: 1 },
            ScatterRefusal::ColumnPairs { cap: 1 },
            ScatterRefusal::RowTotal {
                spilled: 0,
                stream_rows: 0,
                records: 1,
            },
            ScatterRefusal::CarryOverBudget {
                stream: 0,
                carried: 2,
                budget: 1,
            },
        ];
        let labels: std::collections::BTreeSet<&str> =
            all.iter().map(ScatterRefusal::label).collect();
        assert_eq!(labels.len(), all.len());
    }

    #[test]
    fn allowance_refuses_past_the_need_and_charges_nothing() {
        let allowance = RouteAllowance::new(10, None);
        assert!(allowance.charge(6));
        assert!(!allowance.charge(5));
        assert_eq!(
            allowance.refused(),
            Some(ScatterRefusal::ScratchNeed { bytes: 5, need: 10 })
        );
        assert!(allowance.charge(4));
        assert!(!allowance.charge(1));
        assert_eq!(
            allowance.refused(),
            Some(ScatterRefusal::ScratchNeed { bytes: 5, need: 10 }),
            "the first refusal is the one reported"
        );
    }

    #[test]
    fn allowance_refuses_past_the_cap_within_the_need() {
        let dir = std::path::PathBuf::from(format!(
            "/scatter-allowance-cap-test-{}",
            std::process::id()
        ));
        let cap = ScratchCap {
            dir: dir.clone(),
            unit: u64::MAX,
            need: 4,
            baseline: 2,
            max_bytes: 10,
        };
        let allowance = RouteAllowance::new(100, Some(cap));
        assert!(allowance.charge(8), "baseline 2 + written 8 fits 10");
        assert!(!allowance.charge(1));
        assert_eq!(
            allowance.refused(),
            Some(ScatterRefusal::ScratchCap {
                bytes: 1,
                max_bytes: 10,
            })
        );
        super::super::SCRATCH_RESERVED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&dir);
    }

    #[test]
    fn build_errors_never_fall_back() {
        use super::super::scatter_emit::ScatterError;
        let mismatch = build_error(ScatterBuildError::from(ScatterError::SchemaMismatch));
        assert!(
            matches!(&mismatch, MaintainError::Invariant(m) if m.contains("typed attribute schema")),
            "{mismatch:?}"
        );
        let carry = build_error(ScatterBuildError::CarryOverBudget {
            stream: 1,
            carried: 2,
            budget: 1,
        });
        assert!(
            matches!(&carry, MaintainError::Invariant(m) if m.starts_with("scatter build after the route's checks")),
            "{carry:?}"
        );
        let io = extent_error(ExtentError::Io {
            what: "write",
            path: std::path::PathBuf::from("/scratch/x"),
            source: std::io::Error::other("disk"),
        });
        assert!(
            matches!(io, MaintainError::Store(StoreError::Permanent(_))),
            "{io:?}"
        );
    }
}
