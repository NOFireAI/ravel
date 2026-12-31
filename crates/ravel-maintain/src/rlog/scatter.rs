//! The one-pass scatter route's entry (issue #3853, phase 4; issue #4963;
//! ADR-3853, scatter amendment S1, S2, S4, S6).
//!
//! With [`CompactorConfig::rlog_scatter_route`] on, the merge calls
//! [`scatter_merge`] where it would call `two_level_merge`, and for a unit
//! the single-level merge would build that
//! [`CompactorConfig::rlog_scatter_min_unit_rows`] widens the route to
//! (`super::scatter_widened`), and nowhere else. The route spills the unit's
//! rows to scratch ([`spill_inputs`]) and builds the published parts from
//! them ([`build_parts`]). It either returns the parts it built or a
//! [`ScatterRefusal`], after which the unit runs the merge its
//! [`ScatterFallback`] names, exactly as with the switch off. Checks, in the
//! order they run:
//!
//! 1. Before any read, [`precheck`]: an input with a sort descriptor, a
//!    stored-size target below the memory split target, range cutting off,
//!    or no scratch directory refuses.
//! 2. [`RoutePlan::new`] sizes the spill's workers and the build's range
//!    workers, encode tasks and window budget under the unit's resident
//!    ceiling ([`spill_sizing`], [`build_sizing`]), lowering an unpinned
//!    worker count to fit it. One worker of either stage that does not fit,
//!    or a configured spill worker, range worker, group memory or encode
//!    task setting under which the configured count does not, refuses.
//! 3. With the worker counts known,
//!    [`crate::compact::route_estimate_past_lifetime`] (issues #4927,
//!    #3853): a unit the route's own model
//!    ([`crate::compact::estimate_route_secs`], or
//!    [`crate::compact::estimate_budgeted_route_secs`] for a unit under
//!    [`CompactorConfig::rlog_unit_cpu_budget`]) says cannot publish inside
//!    its lifetime at these counts refuses. The check records no abandon on the run's deadline, so the
//!    fallback merge's own deadline checks decide whether the unit runs or is
//!    abandoned, the two-level merge's after-plan estimate check, at its own
//!    worker counts, among them.
//! 4. Before the first block GET, the unit reserves its scratch need
//!    ([`CompactorConfig::rlog_scatter_scratch_need_percent`] of its inputs'
//!    stored bytes, by default the two-level merge's figure, ADR-3853 D2). A
//!    refused admission is a refusal.
//! 5. During the spill, every extent write is charged to a
//!    [`RouteAllowance`], which refuses a write that would take the spill's
//!    bytes past that need or the unit past `--maintain-scratch-max-bytes`.
//! 6. After the spill, [`crate::compact::check_run_deadline`] at
//!    [`DeadlineAbandonReason::BetweenLevels`], or at
//!    [`DeadlineAbandonReason::BeforePartPut`] for a
//!    [`ScatterFallback::SingleLevel`] unit, stops a unit past its deadline
//!    with an error.
//! 7. After the spill, [`decide`]: a gathered row with a residual attribute
//!    that has no column in its input, or more distinct dynamic column
//!    `(name, type)` pairs than the published writer's column cap leaves
//!    after the output's body paths, refuses.
//!    The overflow check also covers the moved typed attribute occurrence
//!    the emit stage refuses ([`super::scatter_emit::ScatterIneligible`]):
//!    the ranged gatherer moves an `attrs_raw` pair into a column cell only
//!    for a pair its object has no column for, and counts that row as
//!    overflowed. A spilled row total other than the inputs' footer total
//!    is not a refusal: [`spill_inputs`] returns it as an invariant error.
//! 8. [`plan_windows`] replays the build's windows from the spill's chunk
//!    entries, one reader range at a time, and refuses a carry over the
//!    window budget.
//! 9. [`build_parts`] lands each part through `finalize_part`, which checks
//!    the run deadline before the part's PUT.
//!
//! Every refusal is decided in steps 1 to 8, before [`build_parts`] starts,
//! so before any part PUT. Any error the build returns, including a refusal
//! it could still raise, propagates as a [`MaintainError`]
//! ([`build_error`]), so the merge never falls back after a part has
//! landed. On a refusal the route drops its extents and closes its scratch
//! unit, which gives the reservation back, before it returns, logs one line
//! and counts the unit's rows as fallback rows on the request ledger.
//! Errors other than refusals propagate unchanged.
//!
//! # The count index
//!
//! With [`CompactorConfig::count_index_scatter_build`] and
//! [`CompactorConfig::count_index_build`] both on, the build of a logs output
//! also builds its count index ([`ScatterUnit::index_plan`],
//! docs/adrs/5255-persistent-count-index.md decision 7), under one builder
//! budget its range workers share and [`build_sizing`] takes out of the
//! unit's ceiling. The result leaves in [`MergeOutput::count_index`] with the
//! committed parts' block counts, as a two-level merge's does, and the
//! publish step takes it from there ([`crate::publish`]).

use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use ravel_logseg::{LogStreamId, RlogConfig};
use ravel_object_store::{ObjectStoreBackend, StoreError};

use super::count_index::IndexPlan;
use super::scatter_build::{
    ScatterBuildError, ScatterBuildPlan, ScatterBuildStats, WindowPlan, build_parts, plan_windows,
};
use super::scatter_spill::{
    DEFAULT_GROUP_MEMORY_BYTES, SpillError, SpillParams, add_counters, input_estimate, spill_inputs,
};
use super::{
    LevelStop, MergeOutput, OutputSpec, RangeCut, RlogInputCatalog, ScratchCap, ScratchReservation,
    ScratchUnit, TwoLevelTarget, level2_ranges, prepare_and_lock_scratch_root, scratch_blocking,
    usable_cores,
};
use crate::bucket::Bucket;
use crate::compact::DeadlineAbandonReason;
use crate::config::{CompactorConfig, ScratchPunch};
use crate::error::{MaintainError, Result};
use crate::rlog_scratch_extent::{
    ExtentConfig, ExtentCounters, ExtentError, ExtentReader, ScratchAllowance,
};
use crate::scratch_root::ScratchRoot;
use crate::unit_cpu::UnitCpu;
use crate::unit_impact::{UnitScratch, byte_seconds};

/// Why the scatter route declined a unit, which the merge its
/// [`ScatterFallback`] names then builds. Every variant is decided before the
/// route's first part PUT.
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
    /// the published writer's column cap leaves after the output's body paths.
    #[error("the unit holds more than {cap} distinct dynamic column (name, type) pairs")]
    ColumnPairs { cap: usize },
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
    /// `workers` workers of the `stage` stage need more than the unit's
    /// resident ceiling, and no fewer may run ([`build_sizing`],
    /// [`spill_sizing_capped`]).
    #[error("{workers} {stage} workers need {need} bytes, over the unit's ceiling of {ceiling}")]
    WorkerMemory {
        stage: &'static str,
        workers: usize,
        need: u64,
        ceiling: u64,
    },
    /// At the plan's worker counts, the unit's estimated finish passes its
    /// lifetime ([`crate::compact::route_estimate_past_lifetime`]).
    #[error(
        "at {spill_workers} spill and {range_workers} range workers the unit's estimated finish \
         of {finish_ms} ms passes its lifetime of {lifetime_ms} ms"
    )]
    EstimateOverLifetime {
        spill_workers: usize,
        range_workers: usize,
        finish_ms: u64,
        lifetime_ms: u64,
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
            ScatterRefusal::CarryOverBudget { .. } => "carry_over_budget",
            ScatterRefusal::WorkerMemory { .. } => "worker_memory",
            ScatterRefusal::EstimateOverLifetime { .. } => "estimate_over_lifetime",
        }
    }
}

/// What [`scatter_merge`] did with a unit.
pub(super) enum ScatterOutcome {
    /// The route published the unit.
    Built(Box<MergeOutput>),
    /// The route declined the unit and released its scratch; the merge the
    /// unit's [`ScatterFallback`] names builds it. [`fall_back`] has logged
    /// the refusal and put its label on the request ledger.
    Refused,
}

/// The merge that builds a unit the route refuses: the one it runs with the
/// route off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ScatterFallback {
    /// The two-level merge, for a unit the D0 refusal would stop.
    TwoLevel,
    /// The single-level merge, for a unit `super::scatter_widened` admitted.
    SingleLevel,
}

impl ScatterFallback {
    /// The `fallback` field of the route's refusal line.
    pub(super) fn label(self) -> &'static str {
        match self {
            ScatterFallback::TwoLevel => "two_level",
            ScatterFallback::SingleLevel => "single_level",
        }
    }

    /// The merge as the refusal line's message names it.
    fn merge_name(self) -> &'static str {
        match self {
            ScatterFallback::TwoLevel => "two-level",
            ScatterFallback::SingleLevel => "single-level",
        }
    }

    /// The checkpoint of the deadline check after the spill. A single-level
    /// unit has no levels to be between, and no part of it has been PUT yet.
    fn after_spill(self) -> DeadlineAbandonReason {
        match self {
            ScatterFallback::TwoLevel => DeadlineAbandonReason::BetweenLevels,
            ScatterFallback::SingleLevel => DeadlineAbandonReason::BeforePartPut,
        }
    }
}

/// The unit the merge hands the route: where its parts go, its inputs in
/// canonical order, its stream order and the merge that builds it on a
/// refusal.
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
    /// [`IndexPlan::Build`] builds the output's count index beside its parts;
    /// [`IndexPlan::NotBuilt`] reports its reason and builds none.
    pub(super) index_plan: IndexPlan,
    pub(super) fallback: ScatterFallback,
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

/// What set a worker count, the encode task count or the group memory of
/// the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerBound {
    /// The unit's core share.
    Cores,
    /// The unit's resident ceiling `U`: the derived cap did not fit it. The
    /// cap is the core share, or for a unit on the low-priority pool the
    /// physical cores plus one, so a count bound by memory can be above the
    /// share.
    Memory,
    /// A [`CompactorConfig`] knob, or under test a [`RouteTuning`] pin.
    Configured,
    /// The route's fixed default, [`DEFAULT_GROUP_MEMORY_BYTES`].
    Default,
    /// The spill's cap for a unit on the low-priority pool, the physical
    /// cores plus one, above the core share ([`spill_sizing_capped`]).
    PhysicalCores,
}

impl WorkerBound {
    fn label(self) -> &'static str {
        match self {
            WorkerBound::Cores => "cores",
            WorkerBound::Memory => "memory",
            WorkerBound::Configured => "configured",
            WorkerBound::Default => "default",
            WorkerBound::PhysicalCores => "physical_cores",
        }
    }
}

/// The share of a range worker's memory its window budget keeps at least:
/// `ceil(S / 4)` of a share `S`.
const WINDOW_FLOOR_DIVISOR: u64 = 4;

/// How the build's range workers are sized ([`build_sizing`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BuildSizing {
    range_workers: usize,
    encode_tasks: usize,
    window_budget_bytes: u64,
    /// `S = U / range_workers`, what one range worker may hold.
    worker_share_bytes: u64,
    bound: WorkerBound,
}

/// The least share one range worker needs at `part_target` to hold `parts`
/// part targets in three quarters of it, `ceil(4 x parts x part_target / 3)`.
/// Two parts (its open part and one encoding) is the least it ever holds.
fn range_worker_need(part_target: u64, parts: usize) -> u64 {
    part_target
        .max(1)
        .saturating_mul(4)
        .saturating_mul(parts.max(2) as u64)
        .div_ceil(3)
}

/// The sizing of `workers` range workers under `ceiling` with `share` cores,
/// or `None` when one worker's share does not cover its need: the window
/// floor `ceil(S / 4)` and, in the rest, the parts a worker holds (its open
/// part and the ones encoding, at least two). With `encode_tasks` configured,
/// `E` is that count, and the share must hold `max(E, 2)` parts.
fn sizing_at(
    ceiling: u64,
    part_target: u64,
    share: usize,
    workers: usize,
    encode_tasks: Option<usize>,
) -> Option<BuildSizing> {
    let workers = workers.max(1);
    let worker_share = ceiling / workers as u64;
    let room = worker_share.saturating_sub(worker_share.div_ceil(WINDOW_FLOOR_DIVISOR));
    let part_target = part_target.max(1);
    let parts = usize::try_from(room / part_target).unwrap_or(usize::MAX);
    let encode_tasks = match encode_tasks {
        Some(e) => e.max(1),
        None => parts.min(share.max(1)),
    };
    if parts < encode_tasks.max(2) {
        return None;
    }
    // `E == 1` still holds two parts (`ScatterBuildPlan::encode_tasks`).
    let held = (encode_tasks.max(2) as u64).saturating_mul(part_target);
    Some(BuildSizing {
        range_workers: workers,
        encode_tasks,
        window_budget_bytes: worker_share.saturating_sub(held),
        worker_share_bytes: worker_share,
        bound: WorkerBound::Cores,
    })
}

/// The build's range workers under the unit's ceiling `U`, at
/// `part_target`, on `share` cores, with `configured` the configured count
/// and `encode_tasks` the configured encode tasks per range worker.
///
/// A range worker holds at once its window, its open part and the closed
/// parts encoding beside it. Its share `S = U / W` keeps a window floor of
/// `ceil(S / 4)`, and the rest holds `max(E, 2)` part targets, where `E` is
/// the configured count, or else the most part targets that fit there, at
/// most `share`. A configured `E` is not lowered or capped at `share`. The
/// window budget is `S` less those parts, so at least the floor. `W` is the
/// largest count up to `share` whose share fits that, so it falls with
/// memory, down to 1. A configured count is not lowered. When the count does
/// not fit, the route refuses with [`ScatterRefusal::WorkerMemory`].
///
/// `index_budget` is what the unit's count-index builders may hold together,
/// 0 when the route builds none ([`scatter_index_budget`]). It is taken out
/// of `U` once, before `U` is divided, so `S = (U - index_budget) / W` and
/// the workers' shares plus the builders' stay within `U` at any `W`. Each
/// worker's builder then gets `index_budget / W` of it when the build starts
/// ([`super::count_index::start`]), beside its `S` and not out of it. A
/// refusal's need counts the budget too.
fn build_sizing(
    ceiling: u64,
    index_budget: u64,
    part_target: u64,
    share: usize,
    configured: Option<usize>,
    encode_tasks: Option<usize>,
) -> std::result::Result<BuildSizing, ScatterRefusal> {
    let refuse = |workers: usize| ScatterRefusal::WorkerMemory {
        stage: "build",
        workers,
        need: range_worker_need(part_target, encode_tasks.unwrap_or(2))
            .saturating_mul(workers as u64)
            .saturating_add(index_budget),
        ceiling,
    };
    let ceiling = ceiling.saturating_sub(index_budget);
    if let Some(workers) = configured {
        let workers = workers.max(1);
        return sizing_at(ceiling, part_target, share, workers, encode_tasks)
            .map(|s| BuildSizing {
                bound: WorkerBound::Configured,
                ..s
            })
            .ok_or_else(|| refuse(workers));
    }
    let share = share.max(1);
    (1..=share)
        .rev()
        .find_map(|w| sizing_at(ceiling, part_target, share, w, encode_tasks))
        .map(|s| BuildSizing {
            bound: if s.range_workers == share {
                WorkerBound::Cores
            } else {
                WorkerBound::Memory
            },
            ..s
        })
        .ok_or_else(|| refuse(1))
}

/// The bytes a route run under `config` keeps for its count-index builders:
/// one [`CompactorConfig::count_index_builder_budget_bytes`] with both
/// [`CompactorConfig::count_index_build`] and
/// [`CompactorConfig::count_index_scatter_build`] on, else 0. It reads the
/// configuration alone, so the route's plan and admission's prediction of it
/// ([`predicted_route_workers`]) agree; a unit that then starts no builder,
/// one of another signal say, runs with that much less.
fn scatter_index_budget(config: &CompactorConfig) -> u64 {
    if config.count_index_build && config.count_index_scatter_build {
        config.count_index_builder_budget_bytes
    } else {
        0
    }
}

/// The spill knobs [`CompactorConfig`] sets: unlike a [`RouteTuning`] pin,
/// a configured worker count is checked against the unit's memory.
#[derive(Debug, Clone, Copy, Default)]
struct SpillConfigured {
    /// [`CompactorConfig::rlog_scatter_spill_workers`].
    workers: Option<usize>,
    /// [`CompactorConfig::rlog_scatter_group_memory_bytes`].
    group_memory_bytes: Option<u64>,
}

/// [`spill_sizing_capped`] with the derived count capped at `share`, as for
/// every unit not on the low-priority pool.
#[cfg(test)]
fn spill_sizing(
    ceiling: u64,
    share: usize,
    largest_input: u64,
    configured: SpillConfigured,
    tuning: &RouteTuning,
) -> std::result::Result<(usize, u64, WorkerBound), ScatterRefusal> {
    spill_sizing_capped(ceiling, share, share, largest_input, configured, tuning)
}

/// The spill's decode workers and group memory under `ceiling` on `share`
/// cores, a derived count capped at `cap`, with `largest_input` the largest
/// input's group price ([`input_estimate`]), the configured knobs and the
/// pins of `tuning`.
///
/// A group holds inputs up to its group memory `G`, or one input over it,
/// so a worker holds up to `max(G, largest_input)`. `G` is the configured
/// group memory, or else `min(512 MiB, U / W)`. `W` is the configured count
/// as given, even above `share`, or else the largest count up to
/// `max(cap, share)` whose workers hold that within `U`, down to 1. The cap
/// is the share for every unit but one on the low-priority pool, whose cap
/// [`RoutePlan::new`] raises to the physical cores plus one. A derived count
/// at the cap is bound by [`WorkerBound::Cores`] when the cap is the share
/// and by [`WorkerBound::PhysicalCores`] when it is above it, and one below
/// the cap by [`WorkerBound::Memory`]. A configured count whose
/// workers do not fit `U` together, or one worker that does not, refuses
/// with [`ScatterRefusal::WorkerMemory`]. A [`RouteTuning`] pin wins over
/// the configuration, and a pinned count is not checked.
fn spill_sizing_capped(
    ceiling: u64,
    share: usize,
    cap: usize,
    largest_input: u64,
    configured: SpillConfigured,
    tuning: &RouteTuning,
) -> std::result::Result<(usize, u64, WorkerBound), ScatterRefusal> {
    let group_memory_bytes = tuning.group_memory_bytes.or(configured.group_memory_bytes);
    let group = |workers: usize| {
        group_memory_bytes.unwrap_or_else(|| {
            DEFAULT_GROUP_MEMORY_BYTES
                .min(ceiling / workers.max(1) as u64)
                .max(1)
        })
    };
    let need = |w: usize| (w as u64).saturating_mul(group(w).max(largest_input));
    let refuse = |w: usize| ScatterRefusal::WorkerMemory {
        stage: "spill",
        workers: w,
        need: need(w),
        ceiling,
    };
    if let Some(workers) = tuning.spill_workers {
        let workers = workers.max(1);
        return Ok((workers, group(workers), WorkerBound::Configured));
    }
    if let Some(workers) = configured.workers {
        let workers = workers.max(1);
        return if need(workers) <= ceiling {
            Ok((workers, group(workers), WorkerBound::Configured))
        } else {
            Err(refuse(workers))
        };
    }
    let share = share.max(1);
    let cap = cap.max(share);
    match (1..=cap).rev().find(|w| need(*w) <= ceiling) {
        Some(w) if w == cap && cap > share => Ok((w, group(w), WorkerBound::PhysicalCores)),
        Some(w) if w == cap => Ok((w, group(w), WorkerBound::Cores)),
        Some(w) => Ok((w, group(w), WorkerBound::Memory)),
        None => Err(refuse(1)),
    }
}

/// The spill sizing ([`spill_sizing_capped`], its derived count capped at
/// `spill_cap`) and the build sizing ([`build_sizing`]) of a route run under
/// `ceiling` on `share` cores, with `largest_input` the largest input's
/// group price and the configured knobs of `config`. The spill is sized
/// first, so a unit both stages refuse reports the spill's refusal. The
/// count-index budget is taken out of the build's ceiling only: the builders
/// start with the build, after the spill has ended.
/// [`RoutePlan::new`] and [`predicted_route_workers`] both size through it;
/// only the first passes a cap above the share.
fn route_sizing(
    config: &CompactorConfig,
    tuning: &RouteTuning,
    ceiling: u64,
    share: usize,
    spill_cap: usize,
    largest_input: u64,
) -> std::result::Result<((usize, u64, WorkerBound), BuildSizing), ScatterRefusal> {
    let spill_configured = SpillConfigured {
        workers: config.rlog_scatter_spill_workers,
        group_memory_bytes: config.rlog_scatter_group_memory_bytes,
    };
    let spill = spill_sizing_capped(
        ceiling,
        share,
        spill_cap,
        largest_input,
        spill_configured,
        tuning,
    )?;
    let build = build_sizing(
        ceiling,
        scatter_index_budget(config),
        config.rlog_memory_target_bytes(),
        share,
        config.level2_workers,
        config.rlog_scatter_encode_tasks,
    )?;
    Ok((spill, build))
}

/// The spill workers and range workers the route would run a unit with
/// under a resident `ceiling` and a core `share` the caller gives, sized as
/// [`RoutePlan::new`] sizes them for a unit not on the low-priority pool,
/// with the route's tuning ([`route_tuning`]): the spill's derived count is
/// capped at `share` whatever
/// [`CompactorConfig::rlog_unit_cpu_low_priority`] says, so a unit on the
/// pool can run more spill workers than this gives. `None` when either
/// stage's sizing refuses with [`ScatterRefusal::WorkerMemory`].
///
/// `largest_input` stands in for what the route sizes the spill on, the
/// largest input's decoded group price ([`input_estimate`]). A smaller
/// figure gives at least as many spill workers; the range workers do not
/// read it.
pub(super) fn predicted_route_workers(
    config: &CompactorConfig,
    ceiling: u64,
    share: usize,
    largest_input: u64,
) -> Option<(usize, usize)> {
    let ((spill_workers, _, _), build) = route_sizing(
        config,
        &route_tuning(),
        ceiling,
        share,
        share,
        largest_input,
    )
    .ok()?;
    Some((spill_workers, build.range_workers))
}

/// How one route run is sized, from the unit's core share and resident
/// ceiling `U`.
#[derive(Debug, Clone)]
struct RoutePlan {
    share: usize,
    spill: SpillParams,
    spill_bound: WorkerBound,
    /// What set the spill's group memory: [`WorkerBound::Configured`],
    /// [`WorkerBound::Default`] for the 512 MiB cap, or
    /// [`WorkerBound::Memory`] for `U / W` under it.
    group_bound: WorkerBound,
    range_workers: usize,
    encode_tasks: usize,
    /// What set `E`: [`WorkerBound::Configured`], [`WorkerBound::Cores`]
    /// when it is the core share, or [`WorkerBound::Memory`] when the
    /// worker's share holds fewer parts.
    encode_bound: WorkerBound,
    window_budget_bytes: u64,
    worker_share_bytes: u64,
    range_bound: WorkerBound,
    /// The unit's CPU budget of `share` permits under
    /// [`CompactorConfig::rlog_unit_cpu_budget`], else none, with an idle
    /// tier under [`CompactorConfig::rlog_unit_cpu_idle_cores`], bounded
    /// over every budgeted unit of the process at the usable cores and at
    /// the idle CPU the process measures (issue #5202). For a unit of
    /// [`low_priority_unit`] under
    /// [`CompactorConfig::rlog_unit_cpu_low_priority`] with the budget off, a
    /// low-priority budget of the usable cores' permits on the process's
    /// low-priority pool ([`UnitCpu::low_priority`]), or none when the
    /// process has no such pool. The spill and the build take their permits
    /// from this one budget.
    cpu: UnitCpu,
    /// The scratch the unit holds on disk, which its spill's extents update.
    unit_scratch: Arc<UnitScratch>,
}

/// Whether `config` runs its unit on the low-priority pool, when the
/// process has one: the setting on, the unit CPU budget off, and a plan
/// that holds the unit on the CPU share, limited with reason `Share` or
/// `ShareRoute`. Not a whole-machine plan, no plan, nor a deadline-widened
/// one on any core count.
fn low_priority_unit(config: &CompactorConfig) -> bool {
    config.rlog_unit_cpu_low_priority
        && !config.rlog_unit_cpu_budget
        && config.unit_cpu.is_some_and(|plan| {
            plan.limited()
                && matches!(
                    plan.reason,
                    crate::cpu_share::CpuShareReason::Share
                        | crate::cpu_share::CpuShareReason::ShareRoute
                )
        })
}

/// Whether a unit of `config` punches holes in the scratch it releases
/// ([`ExtentConfig::punch_released`]), `low_priority` being whether it runs
/// on the low-priority pool. [`CompactorConfig::rlog_scatter_scratch_punch`]
/// decides it. Under [`ScratchPunch::Auto`] a unit punches except on that pool
/// and under the plain unit CPU budget, the arm of [`RoutePlan::new`] that
/// takes [`UnitCpu::for_unit`], on any core count. The punches throttle the
/// build, so there the punch stays wherever no measured run shows ingest keeps
/// its cores without it (issue #5385): with idle cores, and for a unit with
/// neither the budget nor the pool, whether the setting is off or left it out
/// ([`low_priority_unit`], [`low_priority_cpu`]).
fn punches_released_scratch(config: &CompactorConfig, low_priority: bool) -> bool {
    match config.rlog_scatter_scratch_punch {
        ScratchPunch::Auto => {
            !low_priority && (!config.rlog_unit_cpu_budget || config.rlog_unit_cpu_idle_cores)
        }
        ScratchPunch::Release => true,
        ScratchPunch::Off => false,
    }
}

/// The `scratch_punch` value of the route's log line: the
/// [`crate::config::ScratchPunch`] name of what the unit does, `release` when
/// it punches and `off` when it does not.
fn scratch_punch_label(punch_released: bool) -> &'static str {
    if punch_released { "release" } else { "off" }
}

/// The low-priority budget of a unit of [`low_priority_unit`], when the
/// process has a low-priority pool.
fn low_priority_cpu(config: &CompactorConfig, usable: usize) -> Option<UnitCpu> {
    low_priority_unit(config)
        .then(|| UnitCpu::low_priority(usable))
        .filter(UnitCpu::is_low_priority)
}

/// The budget the unit CPU budget settings give a unit of `share` cores that
/// is not on the low-priority pool, or none.
fn settings_cpu(config: &CompactorConfig, share: usize, usable: usize) -> UnitCpu {
    match (config.rlog_unit_cpu_budget, config.rlog_unit_cpu_idle_cores) {
        (true, true) => UnitCpu::for_unit_with_idle(share, usable),
        (true, false) => UnitCpu::for_unit(share),
        (false, _) => UnitCpu::off(),
    }
}

/// The CPU mode a unit's merge planning runs under, built only by a plan
/// large enough to leave the unit's task.
pub(super) enum PlanCpu<'a> {
    /// No budget: the unit cannot take the route.
    Unbudgeted,
    /// The mode [`RoutePlan::new`] gives the unit, as a budget of the plan's
    /// own. The plan has given every permit back before the route starts and
    /// builds its budget, so the unit never runs on both at once.
    Route {
        config: &'a CompactorConfig,
        share: usize,
        usable: usize,
    },
}

impl<'a> PlanCpu<'a> {
    pub(super) fn of(config: &'a CompactorConfig, share: usize, usable: usize) -> Self {
        if config.rlog_scatter_route {
            PlanCpu::Route {
                config,
                share,
                usable,
            }
        } else {
            PlanCpu::Unbudgeted
        }
    }

    pub(super) fn build(&self) -> UnitCpu {
        match self {
            PlanCpu::Unbudgeted => UnitCpu::off(),
            PlanCpu::Route {
                config,
                share,
                usable,
            } => low_priority_cpu(config, *usable)
                .unwrap_or_else(|| settings_cpu(config, *share, *usable)),
        }
    }
}

impl RoutePlan {
    /// The spill's workers and group memory from [`spill_sizing_capped`], the
    /// build's range workers, `E` and window budget from [`build_sizing`].
    /// The column pair cap is the published writer's dynamic column cap.
    ///
    /// The configured knobs, each `None` by default:
    /// - [`CompactorConfig::rlog_scatter_spill_workers`] runs that many
    ///   spill workers as given, even above the core share (the spill waits
    ///   on object-store fetches more than on cores), and refuses when they
    ///   do not fit `U` together.
    /// - [`CompactorConfig::rlog_scatter_group_memory_bytes`] is the group
    ///   memory `G` as given; a derived spill worker count falls until its
    ///   workers fit `U` with it, and a configured one refuses when they do
    ///   not.
    /// - [`CompactorConfig::rlog_scatter_encode_tasks`] is `E` as given; a
    ///   derived range worker count falls until each worker's share holds
    ///   `max(E, 2)` parts above the window floor, and a configured one
    ///   refuses when it does not.
    /// - [`CompactorConfig::level2_workers`] is the range worker count,
    ///   refused when one worker's share does not fit.
    ///
    /// Each refusal is [`ScatterRefusal::WorkerMemory`], as is one worker of
    /// either stage that does not fit `U`. A configured value is logged with
    /// its bound as `configured`.
    ///
    /// The unit's CPU mode is decided before the spill is sized. A unit of
    /// [`low_priority_unit`] asks for a low-priority budget
    /// ([`UnitCpu::low_priority`] on the usable cores). When it gets one, the
    /// spill's derived count is capped at `max(share, P + 1)`, `P` being the
    /// physical cores of the process's affinity mask capped by the usable
    /// cores ([`crate::unit_cpu::physical_cores`]), or at the share when
    /// those cannot be read. Every other unit, and one whose process has no
    /// low-priority pool, is sized at the share and takes the budget the
    /// unit CPU budget settings give it, or none.
    fn new(
        config: &CompactorConfig,
        tuning: &RouteTuning,
        largest_input: u64,
    ) -> std::result::Result<Self, ScatterRefusal> {
        let usable = usable_cores();
        let share = config.unit_core_share(usable);
        let ceiling = config.merge_resident_ceiling();
        let low_priority = low_priority_cpu(config, usable);
        let spill_cap = match low_priority {
            Some(_) => crate::unit_cpu::physical_cores(usable)
                .map_or(share, |physical| share.max(physical.saturating_add(1))),
            None => share,
        };
        let ((spill_workers, group_memory_bytes, spill_bound), build) =
            route_sizing(config, tuning, ceiling, share, spill_cap, largest_input)?;
        let group_bound = if tuning
            .group_memory_bytes
            .or(config.rlog_scatter_group_memory_bytes)
            .is_some()
        {
            WorkerBound::Configured
        } else if group_memory_bytes == DEFAULT_GROUP_MEMORY_BYTES {
            WorkerBound::Default
        } else {
            WorkerBound::Memory
        };
        let encode_bound = if config.rlog_scatter_encode_tasks.is_some() {
            WorkerBound::Configured
        } else if build.encode_tasks == share.max(1) {
            WorkerBound::Cores
        } else {
            WorkerBound::Memory
        };
        let punch_released = punches_released_scratch(config, low_priority.is_some());
        let cpu = match low_priority {
            Some(cpu) => cpu,
            None => settings_cpu(config, share, usable),
        };
        let unit_scratch = UnitScratch::new();
        Ok(RoutePlan {
            share,
            spill: SpillParams {
                group_memory_bytes,
                decode_workers: spill_workers,
                column_pair_cap: tuning
                    .column_pair_cap
                    .unwrap_or(RlogConfig::default().max_dynamic_columns),
                extent: ExtentConfig {
                    punch_released,
                    ..ExtentConfig::default()
                },
                cpu: cpu.clone(),
                unit_scratch: Some(Arc::clone(&unit_scratch)),
                ..SpillParams::for_unit(config)
            },
            spill_bound,
            group_bound,
            range_workers: build.range_workers,
            encode_tasks: build.encode_tasks,
            encode_bound,
            window_budget_bytes: tuning
                .window_budget_bytes
                .unwrap_or(build.window_budget_bytes),
            worker_share_bytes: build.worker_share_bytes,
            range_bound: build.bound,
            cpu,
            unit_scratch,
        })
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

/// Check 1 of the module docs: the scratch directory the route runs in, or
/// the refusal of a unit the route cannot take, decided from the
/// configuration alone. `keyed_input` is the first input carrying a sort
/// descriptor.
fn precheck(
    config: &CompactorConfig,
    keyed_input: Option<usize>,
    range_cut: RangeCut,
) -> std::result::Result<ScratchRoot, ScatterRefusal> {
    if let Some(input) = keyed_input {
        return Err(ScatterRefusal::SortDescriptor { input });
    }
    config_check(config, range_cut)
}

/// The part of check 1 the configuration alone decides: everything but the
/// sort descriptor of an input. Admission reads it, through
/// [`super::scatter_route_available`], before a unit's catalogs are read.
pub(super) fn config_check(
    config: &CompactorConfig,
    range_cut: RangeCut,
) -> std::result::Result<ScratchRoot, ScatterRefusal> {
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
    config.scratch_root().ok_or(ScatterRefusal::NoScratchDir)
}

/// Whether [`precheck`] would pass a unit of `catalogs`: no input carries a
/// sort descriptor and [`config_check`] passes. The merge asks this before
/// it widens the route to a unit, so one [`precheck`] would refuse for its
/// inputs or its settings does not reach the route and counts no fallback.
/// Under an established scratch root the directory is read anew each time
/// ([`CompactorConfig::scratch_root`]), so a root lost between this call and
/// [`precheck`] still refuses a widened unit with
/// [`ScatterRefusal::NoScratchDir`] and counts a fallback.
pub(super) fn widen_eligible(
    config: &CompactorConfig,
    catalogs: &[RlogInputCatalog],
    range_cut: RangeCut,
) -> bool {
    catalogs.iter().all(|c| c.sort_descriptor.is_none()) && config_check(config, range_cut).is_ok()
}

/// Check 7 of the module docs, over what the spill reports, with `pair_cap`
/// the spill's column pair cap.
fn decide(
    overflow_rows: u64,
    column_pairs_capped: bool,
    pair_cap: usize,
) -> Option<ScatterRefusal> {
    if overflow_rows > 0 {
        return Some(ScatterRefusal::ColumnOverflow {
            rows: overflow_rows,
        });
    }
    if column_pairs_capped {
        return Some(ScatterRefusal::ColumnPairs { cap: pair_cap });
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

/// The route's scratch need as a percentage of its inputs' stored bytes:
/// [`CompactorConfig::rlog_scatter_scratch_need_percent`], or under test the
/// override the two-level merge's need reads too.
fn route_need_percent(config: &CompactorConfig) -> u64 {
    #[cfg(test)]
    if let Some(percent) = super::SCRATCH_NEED_PERCENT.with(std::cell::Cell::get) {
        return percent;
    }
    u64::from(config.rlog_scatter_scratch_need_percent)
}

/// The spill's wall time, stage times and what its read windows measured, as
/// [`super::scatter_spill::Spilled`] reports them, for the route's line.
#[derive(Debug, Clone, Copy)]
struct SpillRead {
    wall_ns: u64,
    fetch_wait_ns: u64,
    decode_ns_sum: u64,
    partition_ns_sum: u64,
    push_ns_sum: u64,
    read_ahead_inputs_max: usize,
    read_ahead_bytes_peak: u64,
    carry_inputs: usize,
}

/// What one route run inside its scratch unit ended with: the parts, the
/// build's figures, the window plan they were checked against, the spill's
/// read figures and the readers' counters summed after the build, or a
/// refusal with the rows the spill had read when it was decided (`None` when
/// the spill stopped partway). A built unit's last figure is its scratch
/// held over time, in byte-nanoseconds, read as its build ended.
enum InUnit {
    Built(
        Box<MergeOutput>,
        Box<ScatterBuildStats>,
        WindowPlan,
        SpillRead,
        ExtentCounters,
        u128,
    ),
    Refused(ScatterRefusal, Option<u64>),
}

/// Run the route for `unit` (see the module docs), publishing with `output`.
/// Returns the parts it built, or the refusal after which the caller runs the
/// merge `unit.fallback` names; the route's scratch is released either way
/// before this returns. Counts the unit's rows on the request ledger as
/// scatter rows or fallback rows.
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
    let scratch_root = match precheck(config, keyed_input, unit.range_cut) {
        Ok(root) => root,
        Err(refusal) => return Ok(fall_back(unit, refusal, unit_rows, Some(0))),
    };
    let largest_input = unit
        .catalogs
        .iter()
        .try_fold(0u64, |a, c| input_estimate(c).map(|e| a.max(e)))?;
    let mut plan = match RoutePlan::new(config, &tuning, largest_input) {
        Ok(plan) => plan,
        Err(refusal) => return Ok(fall_back(unit, refusal, unit_rows, Some(0))),
    };
    // The writer gives the output's body paths their columns first.
    plan.spill.column_pair_cap = plan
        .spill
        .column_pair_cap
        .saturating_sub(output.writer.body_paths.len());
    // Recording nothing on the run's deadline, so the fallback merge's own
    // deadline checks after a refusal still count the run's first abandon.
    if let Some(past) = crate::compact::route_estimate_past_lifetime(
        config,
        unit_rows,
        plan.spill.decode_workers,
        plan.range_workers,
        plan.share,
    ) {
        let refusal = ScatterRefusal::EstimateOverLifetime {
            spill_workers: plan.spill.decode_workers,
            range_workers: plan.range_workers,
            finish_ms: past.finish_ms,
            lifetime_ms: past.lifetime_ms,
        };
        return Ok(fall_back(unit, refusal, unit_rows, Some(0)));
    }
    let ranges = spill_ranges(unit.catalogs, unit.stream_ids, config.rlog_range_records)?;

    let stored = unit
        .catalogs
        .iter()
        .fold(0u64, |a, c| a.saturating_add(c.object_size));
    let need = stored
        .saturating_mul(route_need_percent(config))
        .div_ceil(100);
    // A changed established root is not a refusal of the route: it fails the
    // unit, whichever merge a refusal would have sent it to.
    prepare_and_lock_scratch_root(config, &scratch_root).await?;
    let scratch_dir = scratch_root.path();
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
    let scratch =
        ScratchUnit::open(config, &scratch_root, unit.input_set_hash, reservation).await?;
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
    // The reservation is given back here, before a refusal reaches a
    // two-level merge's admission.
    scratch.close().await;
    match ran? {
        InUnit::Built(merged, stats, planned, spill_read, extents, scratch_byte_ns) => {
            plan.unit_scratch.note_built(extents.peak_live_bytes, need);
            if let Some(ledger) = &config.request_ledger {
                ledger.record_scatter_rows(unit_rows);
            }
            let cpu = plan.cpu.snapshot();
            let cpu_idle = plan.cpu.idle_snapshot();
            let cpu_oncpu = plan.cpu.oncpu_snapshot();
            tracing::info!(
                signal = ?unit.bucket.signal,
                shard = unit.bucket.shard,
                ingest_hour_bucket = unit.bucket.ingest_hour_bucket,
                rows = unit_rows,
                parts = merged.parts.len(),
                windows = stats.windows,
                planned_windows = planned.windows,
                peak_carried_bytes = stats.peak_carried_bytes,
                planned_peak_carried_bytes = planned.peak_carried_bytes,
                peak_held_bytes = stats.peak_held_bytes,
                largest_fragment_bytes = stats.largest_fragment_bytes,
                smallest_fragment_bytes = stats.smallest_fragment_bytes,
                fragments_past_recorded = stats.fragments_past_recorded,
                peak_window_tracked_bytes = stats.peak_window_tracked_bytes,
                scratch_need_bytes = need,
                stored_bytes = stored,
                scratch_punch = scratch_punch_label(plan.spill.extent.punch_released),
                scratch_punch_calls = extents.punch_calls,
                scratch_punch_bytes = extents.punch_bytes,
                scratch_allocated_peak_bytes = extents.peak_allocated_bytes,
                scratch_allocated_byte_seconds = byte_seconds(scratch_byte_ns),
                spill_workers = plan.spill.decode_workers,
                cpu_share_reason = config.unit_cpu.map_or("none", |c| c.reason.label()),
                cpu_share_cores = config.unit_cpu.map(|c| c.cores),
                group_memory_bytes = plan.spill.group_memory_bytes,
                spill_worker_bound = plan.spill_bound.label(),
                group_memory_bound = plan.group_bound.label(),
                range_workers = plan.range_workers,
                encode_tasks = plan.encode_tasks,
                encode_task_bound = plan.encode_bound.label(),
                window_budget_bytes = plan.window_budget_bytes,
                worker_share_bytes = plan.worker_share_bytes,
                range_worker_bound = plan.range_bound.label(),
                spill_wall_ns = spill_read.wall_ns,
                spill_fetch_wait_ns = spill_read.fetch_wait_ns,
                spill_decode_ns_sum = spill_read.decode_ns_sum,
                spill_partition_ns_sum = spill_read.partition_ns_sum,
                spill_push_ns_sum = spill_read.push_ns_sum,
                read_ahead_inputs_max = spill_read.read_ahead_inputs_max,
                read_ahead_bytes_peak = spill_read.read_ahead_bytes_peak,
                spill_carry_inputs = spill_read.carry_inputs,
                read_ns = stats.read_ns,
                order_ns = stats.order_ns,
                append_ns = stats.append_ns,
                cut_ns = stats.cut_ns,
                encode_ns = stats.encode_ns,
                encode_sections_sort_group_ns = stats.encode.sections.sort_group_ns,
                encode_sections_column_build_ns = stats.encode.sections.column_build_ns,
                encode_sections_page_encode_ns = stats.encode.sections.page_encode_ns,
                encode_sections_group_layout_ns = stats.encode.sections.group_layout_ns,
                encode_sections_section_zstd_ns = stats.encode.sections.section_zstd_ns,
                encode_sections_bloom_ns = stats.encode.sections.bloom_ns,
                encode_sections_bloom_gather_ns = stats.encode.bloom_stages.bloom_gather_ns,
                encode_sections_bloom_feed_ns = stats.encode.bloom_stages.bloom_feed_ns,
                encode_sections_bloom_finish_ns = stats.encode.bloom_stages.bloom_finish_ns,
                encode_sections_bloom_section_encode_ns =
                    stats.encode.bloom_stages.bloom_section_encode_ns,
                encode_sections_postings_ns = stats.encode.sections.postings_ns,
                encode_sections_skip_key_idx_ns = stats.encode.sections.skip_key_idx_ns,
                encode_sections_framing_ns = stats.encode.sections.framing_ns,
                bloom_short_texts = stats.encode.bloom.short_texts,
                bloom_keys = stats.encode.bloom.keys,
                bloom_keys_cached = stats.encode.bloom.keys_cached,
                bloom_probes = stats.encode.bloom.probes,
                bloom_staged = stats.encode.bloom.staged,
                bloom_hashed = stats.encode.bloom.hashed,
                cpu_budget_cores = cpu.cores,
                cpu_peak_running = cpu.peak_running,
                cpu_wait_ns = cpu.wait_ns,
                cpu_busy_ns = cpu.busy_ns,
                cpu_busy_oncpu_ns = cpu_oncpu.busy_ns,
                cpu_idle_cores = cpu_idle.cores,
                cpu_idle_peak_running = cpu_idle.peak_running,
                cpu_idle_busy_ns = cpu_idle.busy_ns,
                cpu_idle_busy_oncpu_ns = cpu_oncpu.idle_busy_ns,
                cpu_low_priority = plan.cpu.is_low_priority(),
                cpu_sched_policy = plan.cpu.sched_policy(),
                "scatter route built the unit"
            );
            Ok(ScatterOutcome::Built(merged))
        }
        InUnit::Refused(refusal, rows_read) => Ok(fall_back(unit, refusal, unit_rows, rows_read)),
    }
}

#[cfg(test)]
thread_local! {
    /// What the merge memory tracker held when the route last refused a unit
    /// on this thread.
    pub(super) static LIVE_AT_REFUSAL: std::cell::Cell<Option<crate::config::MergeLiveBytes>> =
        const { std::cell::Cell::new(None) };
}

/// Log and count a refusal, after the route's scratch is released, and tell
/// admission the bucket's next attempt cannot count on the route
/// ([`crate::compact::note_route_refused`]).
fn fall_back(
    unit: &ScatterUnit<'_>,
    refusal: ScatterRefusal,
    unit_rows: u64,
    rows_read: Option<u64>,
) -> ScatterOutcome {
    #[cfg(test)]
    LIVE_AT_REFUSAL.with(|l| {
        l.set(
            unit.config
                .merge_memory_tracker
                .as_ref()
                .map(crate::config::MergeMemoryTracker::live_bytes),
        );
    });
    if let Some(ledger) = &unit.config.request_ledger {
        ledger.record_scatter_fallback(unit_rows, refusal.label());
    }
    crate::compact::note_route_refused(unit.config);
    tracing::info!(
        signal = ?unit.bucket.signal,
        shard = unit.bucket.shard,
        ingest_hour_bucket = unit.bucket.ingest_hour_bucket,
        reason = refusal.label(),
        detail = %refusal,
        rows_read,
        unit_rows,
        fallback = unit.fallback.label(),
        "scatter route refused the unit; the {} merge builds it (rows_read is absent when the spill stopped partway)",
        unit.fallback.merge_name()
    );
    ScatterOutcome::Refused
}

/// Steps 5 to 9 of the module docs inside the unit's scratch directory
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
    let spill_read = SpillRead {
        wall_ns: spilled.spill_wall_ns,
        fetch_wait_ns: spilled.fetch_wait_ns,
        decode_ns_sum: spilled.decode_ns_sum,
        partition_ns_sum: spilled.partition_ns_sum,
        push_ns_sum: spilled.push_ns_sum,
        read_ahead_inputs_max: spilled.read_ahead_inputs_max,
        read_ahead_bytes_peak: spilled.read_ahead_bytes_peak,
        carry_inputs: spilled.carry_inputs,
    };
    let readers: Arc<[ExtentReader]> = spilled.readers.into();
    let checked =
        crate::compact::check_run_deadline(config, unit.fallback.after_spill()).map(|()| {
            decide(
                spilled.overflow_rows,
                spilled.column_pairs_capped,
                plan.spill.column_pair_cap,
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
        cpu: plan.cpu.clone(),
        #[cfg(test)]
        encode_hold: None,
    };
    let windows = match plan_windows(
        Arc::clone(&readers),
        spilled.stream_rows.clone(),
        &build_plan,
        config.merge_memory_tracker.clone(),
    )
    .await
    {
        Ok(windows) => windows,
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
    };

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
        unit.index_plan,
    )
    .await;
    let scratch_byte_ns = plan.unit_scratch.byte_ns();
    let mut extents = ExtentCounters::default();
    for reader in readers.iter() {
        add_counters(&mut extents, &reader.counters());
    }
    drop_readers(readers).await;
    let built = built.map_err(build_error)?;
    Ok(InUnit::Built(
        Box::new(MergeOutput {
            parts: built.parts,
            input_record_count: unit_rows,
            output_record_count: built.stats.rows,
            count_index: built.count_index,
            count_index_parts: built.count_index_parts,
        }),
        Box::new(built.stats),
        windows,
        spill_read,
        extents,
        scratch_byte_ns,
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

    /// With a count-index budget `B` the build is sized as it is under
    /// `U - B` without one: a derived worker count falls to fit it, and a
    /// refusal names the need with `B` in it against the whole ceiling. The
    /// budget is taken once whatever the worker count, only with both
    /// switches on, and admission's prediction takes it too.
    #[test]
    fn the_count_index_budget_comes_out_of_the_build_ceiling_once() {
        let gib = 1u64 << 30;
        let budget = 2 * gib;
        for (ceiling, configured) in [
            (16 * gib, None),
            (64 * gib, None),
            (16 * gib, Some(4)),
            (64 * gib, Some(4)),
        ] {
            let with = build_sizing(ceiling, budget, MEASURED_PART, 16, configured, None);
            let less = build_sizing(ceiling - budget, 0, MEASURED_PART, 16, configured, None);
            assert_eq!(with, less, "{ceiling} {configured:?}");
            let sized = with.expect("fits");
            assert!(
                sized.worker_share_bytes * sized.range_workers as u64 + budget <= ceiling,
                "{sized:?}"
            );
        }
        let workers = |ceiling, budget| {
            build_sizing(ceiling, budget, MEASURED_PART, 16, None, None)
                .expect("fits")
                .range_workers
        };
        assert_eq!((workers(16 * gib, 0), workers(16 * gib, budget)), (5, 4));

        let need = range_worker_need(MEASURED_PART, 2);
        for (ceiling, budget) in [(need + 99, 100), (50, 100)] {
            assert_eq!(
                build_sizing(ceiling, budget, MEASURED_PART, 16, None, None),
                Err(ScatterRefusal::WorkerMemory {
                    stage: "build",
                    workers: 1,
                    need: need + budget,
                    ceiling,
                })
            );
        }
        assert!(build_sizing(need + 100, 100, MEASURED_PART, 16, None, None).is_ok());

        let at = |build, scatter_build| CompactorConfig {
            count_index_build: build,
            count_index_scatter_build: scatter_build,
            count_index_builder_budget_bytes: budget,
            rlog_l1_part_memory_target_bytes: Some(MEASURED_PART),
            level2_workers: None,
            ..config()
        };
        for (build, scatter_build, want) in [
            (true, true, 4),
            (true, false, 5),
            (false, true, 5),
            (false, false, 5),
        ] {
            let got = predicted_route_workers(&at(build, scatter_build), 16 * gib, 16, 0);
            assert_eq!(got.map(|w| w.1), Some(want), "{build} {scatter_build}");
        }
        assert!(!CompactorConfig::default().count_index_scatter_build);
    }

    /// The part target of the measured shard-hour run (ADR-3853, #4982
    /// correction).
    const MEASURED_PART: u64 = 1_160_184_320;

    #[test]
    fn range_workers_window_budget_and_encode_tasks_fit_the_ceiling() {
        use WorkerBound::{Configured, Cores, Memory};
        let gib = 1u64 << 30;
        let need = range_worker_need(MEASURED_PART, 2);
        assert_eq!(need, 3_093_824_854);
        // (cores, U, configured W, configured E) -> (W, E, window budget, S, bound)
        type Row = (
            usize,
            u64,
            Option<usize>,
            Option<usize>,
            (usize, usize, u64, u64, WorkerBound),
        );
        let table: [Row; 13] = [
            (
                16,
                4 * gib,
                None,
                None,
                (1, 2, 1_974_598_656, 4 * gib, Memory),
            ),
            (16, need, None, None, (1, 2, 773_456_214, need, Memory)),
            (
                16,
                16 * gib,
                None,
                None,
                (5, 2, 1_115_605_196, 3_435_973_836, Memory),
            ),
            (
                16,
                64 * gib,
                None,
                None,
                (16, 2, 1_974_598_656, 4 * gib, Cores),
            ),
            (
                8,
                64 * gib,
                None,
                None,
                (8, 5, 2_789_012_992, 8 * gib, Cores),
            ),
            (
                1,
                4 * gib,
                None,
                None,
                (1, 1, 1_974_598_656, 4 * gib, Cores),
            ),
            (
                16,
                4 * gib,
                Some(1),
                None,
                (1, 2, 1_974_598_656, 4 * gib, Configured),
            ),
            (
                16,
                64 * gib,
                Some(4),
                None,
                (4, 11, 4_417_841_664, 16 * gib, Configured),
            ),
            (
                2,
                20 * gib,
                None,
                None,
                (2, 2, 8_417_049_600, 10 * gib, Cores),
            ),
            // A configured E: the range workers fall until each share holds
            // E parts above the window floor.
            (
                16,
                64 * gib,
                None,
                Some(5),
                (8, 5, 2_789_012_992, 8 * gib, Memory),
            ),
            // A configured E above the core share is used as given.
            (
                2,
                64 * gib,
                None,
                Some(8),
                (2, 8, 25_078_263_808, 32 * gib, Cores),
            ),
            // E = 1 still holds two parts.
            (
                16,
                64 * gib,
                None,
                Some(1),
                (16, 1, 1_974_598_656, 4 * gib, Cores),
            ),
            (
                16,
                64 * gib,
                Some(4),
                Some(3),
                (4, 3, 13_699_316_224, 16 * gib, Configured),
            ),
        ];
        for (cores, ceiling, configured, encode, (w, e, budget, share, bound)) in table {
            let got = build_sizing(ceiling, 0, MEASURED_PART, cores, configured, encode);
            assert_eq!(
                got,
                Ok(BuildSizing {
                    range_workers: w,
                    encode_tasks: e,
                    window_budget_bytes: budget,
                    worker_share_bytes: share,
                    bound,
                }),
                "{cores} cores, U = {ceiling}, configured {configured:?}, E {encode:?}"
            );
            let held = (e.max(2) as u64) * MEASURED_PART;
            assert_eq!(budget + held, share);
            assert!(budget >= share.div_ceil(4), "the window floor holds");
            assert!(share * w as u64 <= ceiling);
        }
        assert_eq!(
            build_sizing(need - 1, 0, MEASURED_PART, 16, None, None),
            Err(ScatterRefusal::WorkerMemory {
                stage: "build",
                workers: 1,
                need,
                ceiling: need - 1,
            })
        );
        assert_eq!(
            build_sizing(4 * gib, 0, MEASURED_PART, 16, Some(2), None),
            Err(ScatterRefusal::WorkerMemory {
                stage: "build",
                workers: 2,
                need: 2 * need,
                ceiling: 4 * gib,
            })
        );
        // A configured E that no single range worker's share holds refuses, as
        // does one a configured range worker count's shares do not.
        assert_eq!(
            build_sizing(4 * gib, 0, MEASURED_PART, 16, None, Some(5)),
            Err(ScatterRefusal::WorkerMemory {
                stage: "build",
                workers: 1,
                need: 7_734_562_134,
                ceiling: 4 * gib,
            })
        );
        assert_eq!(
            build_sizing(64 * gib, 0, MEASURED_PART, 16, Some(16), Some(5)),
            Err(ScatterRefusal::WorkerMemory {
                stage: "build",
                workers: 16,
                need: 16 * 7_734_562_134,
                ceiling: 64 * gib,
            })
        );
        assert_eq!(range_worker_need(MEASURED_PART, 5), 7_734_562_134);
    }

    #[test]
    fn spill_workers_hold_their_largest_input_under_the_ceiling() {
        use WorkerBound::{Configured, Cores, Memory};
        let gib = 1u64 << 30;
        let free = RouteTuning::default();
        let none = SpillConfigured::default();
        let mib = 1u64 << 20;
        let group = DEFAULT_GROUP_MEMORY_BYTES;
        assert_eq!(
            spill_sizing(8 * gib, 16, 0, none, &free),
            Ok((16, group, Cores))
        );
        assert_eq!(
            spill_sizing(8 * gib, 16, group, none, &free),
            Ok((16, group, Cores))
        );
        assert_eq!(
            spill_sizing(8 * gib, 16, group + 1, none, &free),
            Ok((15, group, Memory))
        );
        // A ceiling over its workers below the default: the group memory is
        // that share, and the worker count is the one a 256 MiB default gives.
        // (U, cores, largest input) -> (W, G, bound).
        for (ceiling, cores, largest, want) in [
            (4 * gib, 16, 0, (16, 256 * mib, Cores)),
            (4 * gib, 16, 256 * mib, (16, 256 * mib, Cores)),
            (4 * gib, 16, 256 * mib + 1, (15, 4 * gib / 15, Memory)),
            (gib, 3, 0, (3, gib / 3, Cores)),
            (5 * gib, 16, 400 * mib, (12, 5 * gib / 12, Memory)),
            (gib, 8, 0, (8, 128 * mib, Cores)),
        ] {
            assert!(want.1 < group, "U = {ceiling}, {cores} cores");
            assert_eq!(
                spill_sizing(ceiling, cores, largest, none, &free),
                Ok(want),
                "U = {ceiling}, {cores} cores, largest {largest}"
            );
        }
        assert_eq!(
            spill_sizing(4 * gib, 16, gib, none, &free),
            Ok((4, group, Memory))
        );
        assert_eq!(
            spill_sizing(gib, 16, 0, none, &free),
            Ok((16, gib / 16, Cores))
        );
        assert_eq!(
            spill_sizing(4 * gib, 16, 4 * gib, none, &free),
            Ok((1, group, Memory))
        );
        assert_eq!(
            spill_sizing(4 * gib, 16, 4 * gib + 1, none, &free),
            Err(ScatterRefusal::WorkerMemory {
                stage: "spill",
                workers: 1,
                need: 4 * gib + 1,
                ceiling: 4 * gib,
            })
        );
        let pinned = RouteTuning {
            spill_workers: Some(3),
            group_memory_bytes: Some(7),
            ..RouteTuning::default()
        };
        assert_eq!(
            spill_sizing(4 * gib, 16, 8 * gib, none, &pinned),
            Ok((3, 7, Configured))
        );

        // The configured knobs. (U, cores, largest input, configured W,
        // configured G) -> (W, G, bound) or the refusal's (W, need).
        type Row = (
            u64,
            usize,
            u64,
            Option<usize>,
            Option<u64>,
            std::result::Result<(usize, u64, WorkerBound), (usize, u64)>,
        );
        let table: [Row; 9] = [
            // The earlier default, given explicitly, is used as given.
            (
                16 * gib,
                16,
                0,
                None,
                Some(268_435_456),
                Ok((16, 256 * mib, Cores)),
            ),
            // A configured count above the core share that fits is used as given.
            (16 * gib, 16, 0, Some(32), None, Ok((32, group, Configured))),
            // One whose workers do not fit together refuses.
            (
                4 * gib,
                16,
                200 * mib,
                Some(32),
                None,
                Err((32, 32 * 200 * mib)),
            ),
            // A configured group memory is used, and bounds the derived count.
            (4 * gib, 16, 0, None, Some(gib), Ok((4, gib, Memory))),
            (16 * gib, 2, 0, None, Some(gib), Ok((2, gib, Cores))),
            (4 * gib, 16, 2 * gib, None, Some(gib), Ok((2, gib, Memory))),
            (4 * gib, 16, 0, Some(4), Some(gib), Ok((4, gib, Configured))),
            (4 * gib, 16, 0, Some(8), Some(gib), Err((8, 8 * gib))),
            (4 * gib, 16, 0, None, Some(8 * gib), Err((1, 8 * gib))),
        ];
        for (ceiling, cores, largest, workers, group_memory_bytes, want) in table {
            let configured = SpillConfigured {
                workers,
                group_memory_bytes,
            };
            let want = want.map_err(|(workers, need)| ScatterRefusal::WorkerMemory {
                stage: "spill",
                workers,
                need,
                ceiling,
            });
            assert_eq!(
                spill_sizing(ceiling, cores, largest, configured, &free),
                want,
                "U = {ceiling}, {cores} cores, largest {largest}, {configured:?}"
            );
        }
        // A test pin wins over the configuration.
        let configured = SpillConfigured {
            workers: Some(32),
            group_memory_bytes: Some(gib),
        };
        assert_eq!(
            spill_sizing(4 * gib, 16, 8 * gib, configured, &pinned),
            Ok((3, 7, Configured))
        );
    }

    /// Issue #3853: under a share of 2 of 8 cores the route sizes its spill
    /// decode workers, range workers and encode tasks from the share: 2
    /// each for a unit alone (k = 1), 1 each for one of two (k = 2). With no
    /// share the same unit alone sizes all three from the 8 host cores. The
    /// spill's default decode workers ([`SpillParams::for_unit`]) follow the
    /// same share, and the build starts the plan's range workers with its
    /// `E` each ([`ScatterBuildPlan`] takes both from the route plan).
    #[test]
    fn route_plan_sizes_from_the_cpu_share() {
        use crate::cpu_share::{CpuShareReason, UnitCpuPlan};
        let gib = 1u64 << 30;
        let share = UnitCpuPlan {
            usable_cores: 8,
            cores: 2,
            reason: CpuShareReason::Share,
        };
        let at = |units: usize, plan: Option<UnitCpuPlan>| CompactorConfig {
            merge_cursor_budget_bytes: 1024 * gib,
            merge_resident_ceiling_bytes: Some(1024 * gib),
            unit_concurrency: units,
            unit_cpu: plan,
            ..config()
        };
        let counts = |c: &CompactorConfig| {
            super::super::USABLE_CORES_OVERRIDE.with(|o| o.set(Some(8)));
            let plan = RoutePlan::new(c, &RouteTuning::default(), 0);
            let spill_default = SpillParams::for_unit(c).decode_workers;
            super::super::USABLE_CORES_OVERRIDE.with(|o| o.set(None));
            let plan = plan.expect("fits");
            (
                plan.share,
                plan.spill.decode_workers,
                spill_default,
                plan.range_workers,
                plan.encode_tasks,
            )
        };
        assert_eq!(counts(&at(1, Some(share))), (2, 2, 2, 2, 2));
        assert_eq!(counts(&at(2, Some(share))), (1, 1, 1, 1, 1));
        assert_eq!(counts(&at(1, None)), (8, 8, 8, 8, 8));
        let whole = UnitCpuPlan::whole(8, CpuShareReason::MaintainMode);
        assert_eq!(counts(&at(1, Some(whole))), (8, 8, 8, 8, 8));
    }

    type Pool = crate::unit_cpu::MaintainCpuPool;
    type Priority = crate::unit_cpu::PoolPriority;
    type Plan = crate::cpu_share::UnitCpuPlan;
    type Reason = crate::cpu_share::CpuShareReason;

    /// A plan of `cores` of `usable` cores for `reason`.
    fn cpu_plan(cores: usize, usable: usize, reason: Reason) -> Plan {
        Plan {
            usable_cores: usable,
            cores,
            reason,
        }
    }

    /// [`RoutePlan::new`] for `c` with no tuning and a largest input of 0,
    /// on `usable` usable cores of which `physical` are physical cores
    /// (`None` for a topology that cannot be read), with the low-priority
    /// seam giving `pool`; and how often the seam was asked.
    fn plan_on(
        c: &CompactorConfig,
        usable: usize,
        physical: Option<usize>,
        pool: Option<Arc<Pool>>,
    ) -> (RoutePlan, u64) {
        let (seam, _scope) = Pool::scoped_low_priority(pool);
        super::super::USABLE_CORES_OVERRIDE.with(|o| o.set(Some(usable)));
        crate::unit_cpu::PHYSICAL_CORES_OVERRIDE.with(|o| o.set(Some(physical)));
        let plan = RoutePlan::new(c, &RouteTuning::default(), 0);
        crate::unit_cpu::PHYSICAL_CORES_OVERRIDE.with(|o| o.set(None));
        super::super::USABLE_CORES_OVERRIDE.with(|o| o.set(None));
        (plan.expect("fits"), seam.asked())
    }

    /// Issue #5385: which units punch holes in released scratch. The table
    /// holds the decision and, for the same config, what [`RoutePlan::new`]
    /// hands the spill's extent writers, on 8 usable cores with a
    /// low-priority pool to be had unless the row says otherwise: only a unit
    /// under the plain unit CPU budget, on its share or on every core, and a
    /// unit that runs on the low-priority pool do without the punch. With the
    /// low-priority setting on, a unit that does not run on the pool punches:
    /// one widened for its deadline, one planned on the whole machine, and one
    /// whose process has no pool (issue #5417).
    #[test]
    fn only_a_unit_under_the_plain_cpu_budget_or_on_the_pool_does_not_punch_released_scratch() {
        let gib = 1u64 << 30;
        let (_process, _own_process) = crate::unit_cpu::ProcessCpu::scoped();
        let pool = Pool::start_reporting(8, Priority::Nice19).expect("pool");
        let share = Some(cpu_plan(3, 8, Reason::Share));
        let widened = Some(cpu_plan(5, 8, Reason::DeadlineWidening));
        let whole = Some(Plan::whole(8, Reason::IdleWidening));
        // (what, budget, idle cores, low priority set, plan, the unit runs
        // at low priority, punch)
        let rows = [
            ("budget off", false, false, false, share, false, true),
            ("budget on", true, false, false, share, false, false),
            (
                "budget on, idle cores",
                true,
                true,
                false,
                share,
                false,
                true,
            ),
            ("low priority", false, false, true, share, true, false),
            (
                "low set, deadline",
                false,
                false,
                true,
                widened,
                false,
                true,
            ),
            ("low set, whole", false, false, true, whole, false, true),
            ("low set, no pool", false, false, true, share, false, true),
            (
                "idle cores, budget off",
                false,
                true,
                false,
                share,
                false,
                true,
            ),
            (
                "budget on, deadline",
                true,
                false,
                false,
                widened,
                false,
                false,
            ),
            ("budget on, whole", true, false, false, whole, false, false),
            ("budget on, low set", true, false, true, share, false, false),
        ];
        for (what, budget, idle, low, unit_cpu, runs_low, punch) in rows {
            let c = CompactorConfig {
                merge_cursor_budget_bytes: 1024 * gib,
                merge_resident_ceiling_bytes: Some(1024 * gib),
                rlog_unit_cpu_budget: budget,
                rlog_unit_cpu_idle_cores: idle,
                rlog_unit_cpu_low_priority: low,
                unit_cpu,
                ..config()
            };
            assert_eq!(punches_released_scratch(&c, runs_low), punch, "{what}");
            let pool = (what != "low set, no pool").then(|| Arc::clone(&pool));
            let (plan, _) = plan_on(&c, 8, Some(4), pool);
            assert_eq!(plan.cpu.is_low_priority(), runs_low, "{what}");
            assert_eq!(plan.spill.extent.punch_released, punch, "{what}");
        }
    }

    /// Issue #5385: [`CompactorConfig::rlog_scatter_scratch_punch`] over
    /// every CPU mode, on 8 usable cores with a low-priority pool to be had:
    /// what the setting resolves to, what [`RoutePlan::new`] hands the
    /// spill's extent writers, and the value the route's line logs. `auto`
    /// follows the CPU mode; `release` and `off` hold in all four.
    #[test]
    fn punch_setting_is_independent_of_cpu_mode() {
        use ScratchPunch::{Auto, Off, Release};
        let gib = 1u64 << 30;
        let (_process, _own_process) = crate::unit_cpu::ProcessCpu::scoped();
        let pool = Pool::start_reporting(8, Priority::Nice19).expect("pool");
        assert_eq!(config().rlog_scatter_scratch_punch, Auto, "the default");
        // (CPU mode, budget, idle cores, low priority, setting, punch, logged)
        let rows = [
            ("no budget", false, false, false, Auto, true, "release"),
            ("no budget", false, false, false, Release, true, "release"),
            ("no budget", false, false, false, Off, false, "off"),
            ("budget", true, false, false, Auto, false, "off"),
            ("budget", true, false, false, Release, true, "release"),
            ("budget", true, false, false, Off, false, "off"),
            ("idle cores", true, true, false, Auto, true, "release"),
            ("idle cores", true, true, false, Release, true, "release"),
            ("idle cores", true, true, false, Off, false, "off"),
            ("low priority", false, false, true, Auto, false, "off"),
            ("low priority", false, false, true, Release, true, "release"),
            ("low priority", false, false, true, Off, false, "off"),
        ];
        for (mode, budget, idle, low, setting, punch, logged) in rows {
            let what = format!("{mode}, {setting:?}");
            let c = CompactorConfig {
                merge_cursor_budget_bytes: 1024 * gib,
                merge_resident_ceiling_bytes: Some(1024 * gib),
                rlog_unit_cpu_budget: budget,
                rlog_unit_cpu_idle_cores: idle,
                rlog_unit_cpu_low_priority: low,
                rlog_scatter_scratch_punch: setting,
                unit_cpu: Some(cpu_plan(3, 8, Reason::Share)),
                ..config()
            };
            assert_eq!(punches_released_scratch(&c, low), punch, "{what}");
            let (plan, _) = plan_on(&c, 8, Some(4), Some(Arc::clone(&pool)));
            assert_eq!(plan.cpu.is_low_priority(), low, "{what}");
            let handed = plan.spill.extent.punch_released;
            assert_eq!(handed, punch, "{what}");
            assert_eq!(scratch_punch_label(handed), logged, "{what}");
        }
    }

    /// Issue #5350. On 8 usable cores of 4 physical, under a ceiling that
    /// holds every count here, with the seam giving a pool of 8 stated nice
    /// 19: the setting moves a unit planned `share` or `share_route` on
    /// fewer than the usable cores to a low-priority budget of 8 permits
    /// with no share permits, 5 spill workers and the share's range
    /// workers, also at `k = 2`. A deadline-widened plan on 5 or 8 cores, a
    /// whole-machine plan, a share of 8 of 8 and no plan run as with the
    /// setting off. With the unit CPU budget on the unit gets the budget of
    /// its share. With the setting off the seam is not asked. With the seam
    /// giving no pool, or a pool whose threads read back no low priority,
    /// the unit has no budget and 3 spill workers.
    #[test]
    fn the_low_priority_pool_takes_only_share_and_share_route_units_with_a_low_priority_pool() {
        let gib = 1u64 << 30;
        let (_process, _own_process) = crate::unit_cpu::ProcessCpu::scoped();
        let nice19 = Pool::start_reporting(8, Priority::Nice19).expect("pool");
        let unchanged = Pool::start_reporting(8, Priority::Unchanged).expect("pool");
        let at = |low: bool, budget: bool, units: usize, plan: Option<Plan>| CompactorConfig {
            merge_cursor_budget_bytes: 1024 * gib,
            merge_resident_ceiling_bytes: Some(1024 * gib),
            rlog_unit_cpu_low_priority: low,
            rlog_unit_cpu_budget: budget,
            unit_concurrency: units,
            unit_cpu: plan,
            ..config()
        };
        let share3 = Some(cpu_plan(3, 8, Reason::Share));
        // (what, config, pool, low priority, permits, share cores, spill
        // workers, range workers)
        type Row = (
            &'static str,
            CompactorConfig,
            Option<Arc<Pool>>,
            (bool, usize, usize, usize, usize),
        );
        let on = Some(Arc::clone(&nice19));
        let rows: Vec<Row> = vec![
            (
                "share 3 of 8",
                at(true, false, 1, share3),
                on.clone(),
                (true, 8, 0, 5, 3),
            ),
            (
                "share_route 3 of 8",
                at(true, false, 1, Some(cpu_plan(3, 8, Reason::ShareRoute))),
                on.clone(),
                (true, 8, 0, 5, 3),
            ),
            (
                "share 2 of 8 at k = 2",
                at(true, false, 2, Some(cpu_plan(2, 8, Reason::Share))),
                on.clone(),
                (true, 8, 0, 5, 1),
            ),
            (
                "deadline_widening 5 of 8",
                at(
                    true,
                    false,
                    1,
                    Some(cpu_plan(5, 8, Reason::DeadlineWidening)),
                ),
                on.clone(),
                (false, 0, 0, 5, 5),
            ),
            (
                "deadline_widening 8 of 8",
                at(
                    true,
                    false,
                    1,
                    Some(cpu_plan(8, 8, Reason::DeadlineWidening)),
                ),
                on.clone(),
                (false, 0, 0, 8, 8),
            ),
            (
                "idle_widening on 8",
                at(true, false, 1, Some(Plan::whole(8, Reason::IdleWidening))),
                on.clone(),
                (false, 0, 0, 8, 8),
            ),
            (
                "maintain_mode on 8",
                at(true, false, 1, Some(Plan::whole(8, Reason::MaintainMode))),
                on.clone(),
                (false, 0, 0, 8, 8),
            ),
            (
                "share 8 of 8",
                at(true, false, 1, Some(cpu_plan(8, 8, Reason::Share))),
                on.clone(),
                (false, 0, 0, 8, 8),
            ),
            (
                "no plan",
                at(true, false, 1, None),
                on.clone(),
                (false, 0, 0, 8, 8),
            ),
            (
                "the unit CPU budget on, share 3 of 8",
                at(true, true, 1, share3),
                on.clone(),
                (false, 0, 3, 3, 3),
            ),
            (
                "the setting off, share 3 of 8",
                at(false, false, 1, share3),
                on.clone(),
                (false, 0, 0, 3, 3),
            ),
            (
                "share 3 of 8, no pool",
                at(true, false, 1, share3),
                None,
                (false, 0, 0, 3, 3),
            ),
            (
                "share 3 of 8, a pool stated unchanged",
                at(true, false, 1, share3),
                Some(Arc::clone(&unchanged)),
                (false, 0, 0, 3, 3),
            ),
        ];
        for (what, c, pool, want) in rows {
            let (plan, asked) = plan_on(&c, 8, Some(4), pool);
            let got = (
                plan.cpu.is_low_priority(),
                plan.cpu.idle_snapshot().cores,
                plan.cpu.snapshot().cores,
                plan.spill.decode_workers,
                plan.range_workers,
            );
            assert_eq!(got, want, "{what}");
            assert_eq!(
                plan.cpu.sched_policy(),
                if want.0 { "nice19" } else { "none" },
                "{what}"
            );
            if what == "the setting off, share 3 of 8" {
                assert_eq!(asked, 0, "{what}: the seam was asked");
            }
            if what.ends_with("no pool") || what.ends_with("stated unchanged") {
                assert_eq!(asked, 1, "{what}");
                assert!(plan.cpu.budget().is_none(), "{what}: a budget");
            }
        }
    }

    /// Issue #5350. A unit on the low-priority pool derives its spill
    /// workers up to `max(share, P + 1)` that fit the ceiling: 5 with bound
    /// `physical_cores` on a share of 3 of 8 usable cores of 4 physical
    /// ones, and 5 on a share of 2 of 4 usable cores of 4 physical. With the
    /// physical cores unreadable it stops at the share of 3, bound `cores`,
    /// and on a share of 7 at the share too, bound `cores`. A configured
    /// count of 2 or 9 runs as given. The range workers and encode tasks are
    /// those of the same config with the setting off. Under a ceiling the
    /// cap does not fit the count falls to what fits, bound `memory`. The
    /// price does not follow: [`predicted_route_workers`] at a share of 3
    /// gives 3 spill workers, and the route model prices 5 spill workers on
    /// a share of 3 bit for bit as 3.
    #[test]
    fn a_low_priority_unit_derives_five_spill_workers_on_eight_vcpus_of_four_cores() {
        let gib = 1u64 << 30;
        let nice19 = Pool::start_reporting(8, Priority::Nice19).expect("pool");
        let at = |low: bool, cores: usize, usable: usize, workers: Option<usize>| CompactorConfig {
            merge_cursor_budget_bytes: 1024 * gib,
            merge_resident_ceiling_bytes: Some(1024 * gib),
            rlog_unit_cpu_low_priority: low,
            rlog_scatter_spill_workers: workers,
            unit_cpu: Some(cpu_plan(cores, usable, Reason::Share)),
            ..config()
        };
        // (what, share cores, usable cores, physical cores, configured
        // spill workers, spill workers, bound)
        type Row = (
            &'static str,
            usize,
            usize,
            Option<usize>,
            Option<usize>,
            usize,
            &'static str,
        );
        let rows: [Row; 6] = [
            (
                "share 3 of 8 on 4",
                3,
                8,
                Some(4),
                None,
                5,
                "physical_cores",
            ),
            ("share 3 of 8, unreadable", 3, 8, None, None, 3, "cores"),
            ("share 7 of 8 on 4", 7, 8, Some(4), None, 7, "cores"),
            (
                "share 2 of 4 on 4",
                2,
                4,
                Some(4),
                None,
                5,
                "physical_cores",
            ),
            ("configured 2", 3, 8, Some(4), Some(2), 2, "configured"),
            ("configured 9", 3, 8, Some(4), Some(9), 9, "configured"),
        ];
        for (what, cores, usable, physical, configured, workers, bound) in rows {
            let (plan, _) = plan_on(
                &at(true, cores, usable, configured),
                usable,
                physical,
                Some(Arc::clone(&nice19)),
            );
            assert!(plan.cpu.is_low_priority(), "{what}");
            assert_eq!(
                (plan.spill.decode_workers, plan.spill_bound.label()),
                (workers, bound),
                "{what}"
            );
            let (off, _) = plan_on(
                &at(false, cores, usable, configured),
                usable,
                physical,
                Some(Arc::clone(&nice19)),
            );
            assert_eq!(
                (plan.range_workers, plan.encode_tasks),
                (off.range_workers, off.encode_tasks),
                "{what}: the range workers and encode tasks follow the share"
            );
        }

        let free = RouteTuning::default();
        let none = SpillConfigured::default();
        let group = DEFAULT_GROUP_MEMORY_BYTES;
        assert_eq!(
            spill_sizing_capped(4 * gib, 3, 5, gib, none, &free),
            Ok((4, group, WorkerBound::Memory))
        );
        assert_eq!(
            spill_sizing_capped(4 * gib, 3, 5, 2 * gib, none, &free),
            Ok((2, group, WorkerBound::Memory))
        );
        assert_eq!(
            spill_sizing(4 * gib, 3, 2 * gib, none, &free),
            Ok((2, group, WorkerBound::Memory))
        );

        let (seam, _scope) = Pool::scoped_low_priority(Some(Arc::clone(&nice19)));
        crate::unit_cpu::PHYSICAL_CORES_OVERRIDE.with(|o| o.set(Some(Some(4))));
        let predicted = predicted_route_workers(&at(true, 3, 8, None), 1024 * gib, 3, 0);
        crate::unit_cpu::PHYSICAL_CORES_OVERRIDE.with(|o| o.set(None));
        assert_eq!(predicted, Some((3, 3)));
        assert_eq!(seam.asked(), 0);

        let five = crate::compact::estimate_route_secs(137_262_256, 5, 3, 3);
        let three = crate::compact::estimate_route_secs(137_262_256, 3, 3, 3);
        assert_eq!(five.to_bits(), three.to_bits(), "{five} and {three}");
        assert!((five - 947.11).abs() < 0.01, "{five}");
    }

    /// [`predicted_route_workers`] at a config's own ceiling and core share
    /// gives the spill and range workers [`RoutePlan::new`] sizes, and
    /// `None` exactly when the plan refuses, on 8 usable cores. Each row also
    /// states the expected counts. A third of the ceiling and a share of 1
    /// given in place of the config's own give 1 and 1.
    #[test]
    fn predicted_route_workers_match_the_route_plan() {
        use crate::cpu_share::{CpuShareReason, UnitCpuPlan};
        let gib = 1u64 << 30;
        let mib = 1u64 << 20;
        let two_of_eight = UnitCpuPlan {
            usable_cores: 8,
            cores: 2,
            reason: CpuShareReason::Share,
        };
        let at = |ceiling: u64| CompactorConfig {
            merge_cursor_budget_bytes: ceiling,
            merge_resident_ceiling_bytes: Some(ceiling),
            ..config()
        };
        type Row = (&'static str, CompactorConfig, u64, Option<(usize, usize)>);
        let table: [Row; 13] = [
            (
                "share plan, k = 1",
                CompactorConfig {
                    unit_cpu: Some(two_of_eight),
                    ..at(1024 * gib)
                },
                0,
                Some((2, 2)),
            ),
            (
                "share plan, k = 2",
                CompactorConfig {
                    unit_cpu: Some(two_of_eight),
                    unit_concurrency: 2,
                    ..at(1024 * gib)
                },
                0,
                Some((1, 1)),
            ),
            ("no plan", at(1024 * gib), 0, Some((8, 8))),
            (
                "spill workers configured above the share",
                CompactorConfig {
                    rlog_scatter_spill_workers: Some(32),
                    ..at(1024 * gib)
                },
                0,
                Some((32, 8)),
            ),
            (
                "group memory configured",
                CompactorConfig {
                    rlog_scatter_group_memory_bytes: Some(256 * gib),
                    ..at(1024 * gib)
                },
                0,
                Some((4, 8)),
            ),
            (
                "encode tasks configured",
                CompactorConfig {
                    rlog_scatter_encode_tasks: Some(5),
                    ..at(8 * gib)
                },
                0,
                Some((8, 4)),
            ),
            (
                "encode tasks derived at the same ceiling",
                at(8 * gib),
                0,
                Some((8, 8)),
            ),
            (
                "range workers configured",
                CompactorConfig {
                    level2_workers: Some(3),
                    ..at(1024 * gib)
                },
                0,
                Some((8, 3)),
            ),
            (
                "largest input holds the spill",
                at(16 * gib),
                4 * gib,
                Some((4, 8)),
            ),
            (
                "ceiling holds the range workers",
                at(4 * gib),
                0,
                Some((8, 5)),
            ),
            (
                "one spill worker does not fit",
                at(4 * gib),
                4 * gib + 1,
                None,
            ),
            (
                "configured spill workers do not fit",
                CompactorConfig {
                    rlog_scatter_spill_workers: Some(32),
                    ..at(4 * gib)
                },
                200 * mib,
                None,
            ),
            ("one range worker does not fit", at(512 * mib), 0, None),
        ];
        for (name, config, largest_input, want) in table {
            super::super::USABLE_CORES_OVERRIDE.with(|o| o.set(Some(8)));
            let plan = RoutePlan::new(&config, &RouteTuning::default(), largest_input);
            super::super::USABLE_CORES_OVERRIDE.with(|o| o.set(None));
            let planned = plan.ok().map(|p| (p.spill.decode_workers, p.range_workers));
            let predicted = predicted_route_workers(
                &config,
                config.merge_resident_ceiling(),
                config.unit_core_share(8),
                largest_input,
            );
            assert_eq!(planned, want, "{name}: the route plan");
            assert_eq!(predicted, want, "{name}: the prediction");
        }

        let whole = at(1024 * gib);
        assert_eq!(
            predicted_route_workers(&whole, whole.merge_resident_ceiling(), 8, 0),
            Some((8, 8))
        );
        assert_eq!(
            predicted_route_workers(&whole, whole.merge_resident_ceiling() / 3, 1, 0),
            Some((1, 1)),
            "the given ceiling and share, not the config's own"
        );
        assert_eq!(
            predicted_route_workers(&whole, 4 * gib, 8, 0),
            Some((8, 5)),
            "the given ceiling holds the range workers, not the config's own"
        );
    }

    /// The plan logs each configured knob's bound as `configured`, and a
    /// derived one by what set it.
    #[test]
    fn route_plan_reports_configured_knobs_as_configured() {
        let gib = 1u64 << 30;
        let base = CompactorConfig {
            merge_resident_ceiling_bytes: Some(64 * gib),
            ..config()
        };
        let share = base.unit_core_share(usable_cores());
        let derived = RoutePlan::new(&base, &RouteTuning::default(), 0).expect("fits");
        assert_eq!(derived.spill.decode_workers, share);
        assert_eq!(derived.spill_bound, WorkerBound::Cores);
        assert_ne!(derived.group_bound, WorkerBound::Configured);
        assert_ne!(derived.encode_bound, WorkerBound::Configured);

        let knobs = CompactorConfig {
            rlog_scatter_spill_workers: Some(share * 4),
            rlog_scatter_group_memory_bytes: Some(1 << 20),
            rlog_scatter_encode_tasks: Some(3),
            level2_workers: Some(1),
            ..base
        };
        let plan = RoutePlan::new(&knobs, &RouteTuning::default(), 0).expect("fits");
        assert_eq!(
            (
                plan.spill.decode_workers,
                plan.spill.group_memory_bytes,
                plan.encode_tasks
            ),
            (share * 4, 1 << 20, 3)
        );
        assert_eq!(
            [plan.spill_bound, plan.group_bound, plan.encode_bound].map(WorkerBound::label),
            ["configured"; 3]
        );
    }

    #[test]
    fn route_need_reads_the_config_field_and_defaults_to_300_apart_from_the_two_level_need() {
        assert_eq!(
            crate::config::DEFAULT_RLOG_SCATTER_SCRATCH_NEED_PERCENT,
            300
        );
        assert_eq!(super::super::scratch_need_percent(), 130);
        assert_eq!(route_need_percent(&config()), 300);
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
    fn precheck_refuses_in_order_before_any_read() {
        let base = config();
        assert_eq!(
            precheck(&base, None, RangeCut::On).map(|root| root.path().to_path_buf()),
            Ok(std::path::PathBuf::from("/scratch"))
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
    fn decide_refuses_overflow_then_pairs() {
        assert_eq!(decide(0, false, 1000), None);
        assert_eq!(
            decide(2, true, 1000),
            Some(ScatterRefusal::ColumnOverflow { rows: 2 })
        );
        assert_eq!(
            decide(0, true, 1000),
            Some(ScatterRefusal::ColumnPairs { cap: 1000 })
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
            ScatterRefusal::CarryOverBudget {
                stream: 0,
                carried: 2,
                budget: 1,
            },
            ScatterRefusal::WorkerMemory {
                stage: "build",
                workers: 1,
                need: 2,
                ceiling: 1,
            },
            ScatterRefusal::EstimateOverLifetime {
                spill_workers: 1,
                range_workers: 1,
                finish_ms: 2,
                lifetime_ms: 1,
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
