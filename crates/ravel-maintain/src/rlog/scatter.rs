//! The one-pass scatter route's entry (issue #3853, phase 4; issue #4963;
//! ADR-3853, scatter amendment S1, S2, S4, S6).
//!
//! With [`CompactorConfig::rlog_scatter_route`] on, the merge calls
//! [`scatter_merge`] where it would call `two_level_merge`, and, with
//! [`CompactorConfig::rlog_scatter_min_unit_rows`] set, for a compaction
//! unit the single-level merge would build that `super::scatter_widened`
//! admits (ADR-3853, widened route amendment), and nowhere else. The route
//! spills the unit's rows to scratch ([`spill_inputs`]) and builds the
//! published parts from them ([`build_parts`]). It either returns the parts
//! it built or a [`ScatterRefusal`], after which the merge runs the merge
//! the unit's [`ScatterFallback`] names exactly as with the switch off.
//! Checks, in the order they run:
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
//!    two-level merge's own after-plan estimate check, at its own worker
//!    counts, decides whether the unit runs or is abandoned.
//! 4. Before the first block GET, the unit reserves its scratch need
//!    ([`CompactorConfig::rlog_scatter_scratch_need_percent`] of its inputs'
//!    stored bytes, by default the two-level merge's figure, ADR-3853 D2). A
//!    refused admission is a refusal.
//! 5. During the spill, every extent write is charged to a
//!    [`RouteAllowance`], which refuses a write that would take the spill's
//!    bytes past that need or the unit past `--maintain-scratch-max-bytes`.
//! 6. After the spill, [`crate::compact::check_run_deadline`] at
//!    [`DeadlineAbandonReason::BetweenLevels`] (for a widened unit,
//!    [`DeadlineAbandonReason::BeforePartPut`]: it has no levels) stops a
//!    unit past its deadline with an error.
//! 7. After the spill, [`decide`]: a gathered row with a residual attribute
//!    that has no column in its input, or more distinct dynamic column
//!    `(name, type)` pairs than the published writer's column cap, refuses.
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
//! and counts the unit's rows as fallback rows on the request ledger. A
//! widened unit refused during or after its spill also enters the route memo
//! ([`widen_refused_before`]). Errors other than refusals propagate
//! unchanged, except that a widened unit's scratch fault before its build
//! is the refusal `scratch_io` ([`widened_scratch_fault`]).

use std::collections::HashSet;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use ravel_logseg::{LogStreamId, RlogConfig};
use ravel_object_store::{ObjectStoreBackend, StoreError};
use ravel_types::{Signal, TenantHash};

use super::scatter_build::{
    ScatterBuildError, ScatterBuildPlan, ScatterBuildStats, WindowPlan, build_parts, plan_windows,
};
use super::scatter_spill::{
    DEFAULT_GROUP_MEMORY_BYTES, SpillError, SpillParams, input_estimate, spill_inputs,
};
use super::{
    LevelStop, MergeOutput, OutputSpec, RangeCut, RlogInputCatalog, ScratchCap, ScratchReservation,
    ScratchUnit, TwoLevelTarget, level2_ranges, prepare_and_lock_scratch_root, scratch_blocking,
    usable_cores,
};
use crate::bucket::Bucket;
use crate::compact::DeadlineAbandonReason;
use crate::config::CompactorConfig;
use crate::error::{MaintainError, Result};
use crate::rlog_scratch_extent::{ExtentError, ExtentReader, ScratchAllowance};
use crate::scratch_root::ScratchRoot;
use crate::unit_cpu::UnitCpu;

/// Why the scatter route declined a unit, which the merge its
/// [`ScatterFallback`] names then builds. Every variant is decided before
/// the route's first part PUT.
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
    /// [`spill_sizing`]).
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
    /// A widened unit's scratch failed before or during its spill: the root
    /// could not be prepared or locked, the reservation or the unit
    /// directory could not be made, or an extent hit a filesystem error or
    /// read back corrupt ([`widened_scratch_fault`]).
    #[error("a scratch fault before the route's build: {detail}")]
    ScratchIo { detail: String },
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
            ScatterRefusal::ScratchIo { .. } => "scratch_io",
        }
    }
}

/// What [`scatter_merge`] did with a unit.
pub(super) enum ScatterOutcome {
    /// The route published the unit.
    Built(MergeOutput),
    /// The route declined the unit and released its scratch; the merge the
    /// unit's [`ScatterFallback`] names builds it. [`fall_back`] has logged
    /// the refusal and put its label on the request ledger.
    Refused,
}

/// The merge that builds a unit the route refuses: the one the unit would
/// have run with the route off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ScatterFallback {
    /// A unit ADR-3853 D0 sends to the two-level merge.
    TwoLevel,
    /// A unit D0 leaves on the single-level merge, which reached the route
    /// through `super::scatter_widened` (ADR-3853, widened route amendment).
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
    /// Run on the unit directory once the route has opened it, before the
    /// spill, so a test can fault the spill's scratch writes.
    pub(super) static AFTER_SCRATCH_OPEN: std::cell::Cell<Option<fn(&Path)>> =
        const { std::cell::Cell::new(None) };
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
    /// The unit's resident ceiling `U`: the core share did not fit it.
    Memory,
    /// A [`CompactorConfig`] knob, or under test a [`RouteTuning`] pin.
    Configured,
    /// The route's fixed default, [`DEFAULT_GROUP_MEMORY_BYTES`].
    Default,
}

impl WorkerBound {
    fn label(self) -> &'static str {
        match self {
            WorkerBound::Cores => "cores",
            WorkerBound::Memory => "memory",
            WorkerBound::Configured => "configured",
            WorkerBound::Default => "default",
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
fn build_sizing(
    ceiling: u64,
    part_target: u64,
    share: usize,
    configured: Option<usize>,
    encode_tasks: Option<usize>,
) -> std::result::Result<BuildSizing, ScatterRefusal> {
    let refuse = |workers: usize| ScatterRefusal::WorkerMemory {
        stage: "build",
        workers,
        need: range_worker_need(part_target, encode_tasks.unwrap_or(2))
            .saturating_mul(workers as u64),
        ceiling,
    };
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

/// The spill knobs [`CompactorConfig`] sets: unlike a [`RouteTuning`] pin,
/// a configured worker count is checked against the unit's memory.
#[derive(Debug, Clone, Copy, Default)]
struct SpillConfigured {
    /// [`CompactorConfig::rlog_scatter_spill_workers`].
    workers: Option<usize>,
    /// [`CompactorConfig::rlog_scatter_group_memory_bytes`].
    group_memory_bytes: Option<u64>,
}

/// The spill's decode workers and group memory under `ceiling` on `share`
/// cores, with `largest_input` the largest input's group price
/// ([`input_estimate`]), the configured knobs and the pins of `tuning`.
///
/// A group holds inputs up to its group memory `G`, or one input over it,
/// so a worker holds up to `max(G, largest_input)`. `G` is the configured
/// group memory, or else `min(256 MiB, U / W)`. `W` is the configured count
/// as given, even above `share`, or else the largest count up to `share`
/// whose workers hold that within `U`, down to 1. A configured count whose
/// workers do not fit `U` together, or one worker that does not, refuses
/// with [`ScatterRefusal::WorkerMemory`]. A [`RouteTuning`] pin wins over
/// the configuration, and a pinned count is not checked.
fn spill_sizing(
    ceiling: u64,
    share: usize,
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
    match (1..=share).rev().find(|w| need(*w) <= ceiling) {
        Some(w) if w == share => Ok((w, group(w), WorkerBound::Cores)),
        Some(w) => Ok((w, group(w), WorkerBound::Memory)),
        None => Err(refuse(1)),
    }
}

/// How one route run is sized, from the unit's core share and resident
/// ceiling `U`.
#[derive(Debug, Clone)]
struct RoutePlan {
    share: usize,
    spill: SpillParams,
    spill_bound: WorkerBound,
    /// What set the spill's group memory: [`WorkerBound::Configured`],
    /// [`WorkerBound::Default`] for the 256 MiB cap, or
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
    /// the idle CPU the process measures (issue #5202). The
    /// spill and the build take their permits from this one budget.
    cpu: UnitCpu,
}

impl RoutePlan {
    /// The spill's workers and group memory from [`spill_sizing`], the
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
    fn new(
        config: &CompactorConfig,
        tuning: &RouteTuning,
        largest_input: u64,
    ) -> std::result::Result<Self, ScatterRefusal> {
        let usable = usable_cores();
        let share = config.unit_core_share(usable);
        let ceiling = config.merge_resident_ceiling();
        let spill_configured = SpillConfigured {
            workers: config.rlog_scatter_spill_workers,
            group_memory_bytes: config.rlog_scatter_group_memory_bytes,
        };
        let (spill_workers, group_memory_bytes, spill_bound) =
            spill_sizing(ceiling, share, largest_input, spill_configured, tuning)?;
        let group_bound = if tuning
            .group_memory_bytes
            .or(spill_configured.group_memory_bytes)
            .is_some()
        {
            WorkerBound::Configured
        } else if group_memory_bytes == DEFAULT_GROUP_MEMORY_BYTES {
            WorkerBound::Default
        } else {
            WorkerBound::Memory
        };
        let build = build_sizing(
            ceiling,
            config.rlog_memory_target_bytes(),
            share,
            config.level2_workers,
            config.rlog_scatter_encode_tasks,
        )?;
        let encode_bound = if config.rlog_scatter_encode_tasks.is_some() {
            WorkerBound::Configured
        } else if build.encode_tasks == share.max(1) {
            WorkerBound::Cores
        } else {
            WorkerBound::Memory
        };
        let cpu = match (config.rlog_unit_cpu_budget, config.rlog_unit_cpu_idle_cores) {
            (true, true) => UnitCpu::for_unit_with_idle(share, usable),
            (true, false) => UnitCpu::for_unit(share),
            (false, _) => UnitCpu::off(),
        };
        Ok(RoutePlan {
            share,
            spill: SpillParams {
                group_memory_bytes,
                decode_workers: spill_workers,
                column_pair_cap: tuning
                    .column_pair_cap
                    .unwrap_or(RlogConfig::default().max_dynamic_columns),
                cpu: cpu.clone(),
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

/// Whether a unit the single-level merge would build is eligible for the
/// widened route (ADR-3853, widened route amendment): no input carries a sort
/// descriptor and [`config_check`] passes, so [`precheck`] cannot refuse it.
pub(super) fn widen_eligible(
    config: &CompactorConfig,
    catalogs: &[RlogInputCatalog],
    range_cut: RangeCut,
) -> bool {
    catalogs.iter().all(|c| c.sort_descriptor.is_none()) && config_check(config, range_cut).is_ok()
}

/// The key of the route memo: a bucket's tenant, signal and shard, so the
/// memo covers every ingest hour of the shard.
type MemoKey = (TenantHash, Signal, u32);

fn memo_key(bucket: &Bucket) -> MemoKey {
    (bucket.tenant_hash, bucket.signal, bucket.shard)
}

/// The route memo: shards whose widened unit the route refused during or
/// after its spill. Entries are only added, so a lock a panicking holder
/// poisoned is recovered as it stands.
#[derive(Debug, Default)]
pub(super) struct RouteMemo(Mutex<HashSet<MemoKey>>);

impl RouteMemo {
    /// Whether the memo holds `bucket`'s tenant, signal and shard.
    pub(super) fn contains(&self, bucket: &Bucket) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&memo_key(bucket))
    }

    /// Add `bucket`'s tenant, signal and shard; false when already held.
    pub(super) fn insert(&self, bucket: &Bucket) -> bool {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(memo_key(bucket))
    }
}

/// The process's route memo, for the life of the process.
#[cfg(not(test))]
static ROUTE_MEMO: std::sync::LazyLock<RouteMemo> = std::sync::LazyLock::new(RouteMemo::default);

#[cfg(test)]
thread_local! {
    /// The route memo under test, one per thread so parallel tests do not
    /// share it.
    static ROUTE_MEMO: RouteMemo = RouteMemo::default();
}

/// Run `f` over the route memo.
fn with_memo<T>(f: impl FnOnce(&RouteMemo) -> T) -> T {
    #[cfg(not(test))]
    {
        f(&ROUTE_MEMO)
    }
    #[cfg(test)]
    {
        ROUTE_MEMO.with(f)
    }
}

/// Whether the route refused a widened unit of `bucket`'s tenant, signal and
/// shard during or after its spill earlier in this process, so a later unit
/// of that shard does not pay the spill again.
pub(super) fn widen_refused_before(bucket: &Bucket) -> bool {
    with_memo(|memo| memo.contains(bucket))
}

/// The refusals that enter the route memo: each is decided during or after
/// the spill, so a widened unit refused with one has paid for spill work it
/// discards. `scratch_cap` is decided during the spill too but stays out:
/// [`RouteAllowance::charge`] refuses `scratch_need` first, so the unit's own
/// charge on the cap stays at the need its admission fitted under the cap,
/// and the cap refuses only on what the directory's other units hold, which
/// changes as they finish and says nothing about the shard's next unit.
fn memo_refusal(refusal: &ScatterRefusal) -> bool {
    matches!(
        refusal,
        ScatterRefusal::ScratchNeed { .. }
            | ScatterRefusal::ColumnOverflow { .. }
            | ScatterRefusal::ColumnPairs { .. }
            | ScatterRefusal::CarryOverBudget { .. }
    )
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

/// Whether an extent failure is the scratch volume's rather than the route's
/// own: a filesystem error, a frame that read back corrupt or in another
/// build's format, or a writer an earlier such error left incomplete.
fn scratch_volume_fault(e: &ExtentError) -> bool {
    matches!(
        e,
        ExtentError::Io { .. }
            | ExtentError::Corrupt { .. }
            | ExtentError::StaleFormat { .. }
            | ExtentError::WriterFailed
    )
}

/// A scratch fault `error` before the route's build: for a widened unit the
/// refusal `scratch_io`, since the single-level merge that builds it on a
/// refusal needs no scratch; for a D0 unit `error` itself, since the
/// two-level merge needs scratch too.
fn widened_scratch_fault(
    unit: &ScatterUnit<'_>,
    error: MaintainError,
) -> std::result::Result<ScatterRefusal, MaintainError> {
    match unit.fallback {
        ScatterFallback::SingleLevel => Ok(ScatterRefusal::ScratchIo {
            detail: error.to_string(),
        }),
        ScatterFallback::TwoLevel => Err(error),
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

/// The spill's wall time and what its read windows measured, as
/// [`super::scatter_spill::Spilled`] reports them, for the route's line.
#[derive(Debug, Clone, Copy)]
struct SpillRead {
    wall_ns: u64,
    fetch_wait_ns: u64,
    read_ahead_inputs_max: usize,
    read_ahead_bytes_peak: u64,
    carry_inputs: usize,
}

/// What one route run inside its scratch unit ended with: the parts, the
/// build's figures, the window plan they were checked against and the
/// spill's read figures, or a refusal with the rows the spill had read when
/// it was decided (`None` when the spill stopped partway).
enum InUnit {
    Built(MergeOutput, Box<ScatterBuildStats>, WindowPlan, SpillRead),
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
    let plan = match RoutePlan::new(config, &tuning, largest_input) {
        Ok(plan) => plan,
        Err(refusal) => return Ok(fall_back(unit, refusal, unit_rows, Some(0))),
    };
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
    // A scratch fault from here to the end of the spill fails a D0 unit
    // whole, as the two-level merge would fail it, and refuses a widened one
    // ([`widened_scratch_fault`]). Nothing is published before the build.
    if let Err(e) = prepare_and_lock_scratch_root(config, &scratch_root).await {
        let refusal = widened_scratch_fault(unit, e)?;
        return Ok(fall_back(unit, refusal, unit_rows, Some(0)));
    }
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
            Err(e) => {
                let refusal = widened_scratch_fault(unit, e)?;
                return Ok(fall_back(unit, refusal, unit_rows, Some(0)));
            }
        };
    let allowance = Arc::new(RouteAllowance::new(
        need,
        reservation.cap(config.scratch_max_bytes),
    ));
    let scratch =
        match ScratchUnit::open(config, &scratch_root, unit.input_set_hash, reservation).await {
            Ok(scratch) => scratch,
            Err(e) => {
                let refusal = widened_scratch_fault(unit, e)?;
                return Ok(fall_back(unit, refusal, unit_rows, Some(0)));
            }
        };
    #[cfg(test)]
    if let Some(hook) = AFTER_SCRATCH_OPEN.with(std::cell::Cell::get) {
        hook(scratch.store.root());
    }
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
    // fallback merge.
    scratch.close().await;
    match ran? {
        InUnit::Built(merged, stats, planned, spill_read) => {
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
                encode_sections_postings_ns = stats.encode.sections.postings_ns,
                encode_sections_skip_key_idx_ns = stats.encode.sections.skip_key_idx_ns,
                encode_sections_framing_ns = stats.encode.sections.framing_ns,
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
                "scatter route built the unit"
            );
            Ok(ScatterOutcome::Built(merged))
        }
        InUnit::Refused(refusal, rows_read) => Ok(fall_back(unit, refusal, unit_rows, rows_read)),
    }
}

/// Log and count a refusal, after the route's scratch is released, and tell
/// admission the bucket's next attempt cannot count on the route
/// ([`crate::compact::note_route_refused`]). A widened unit refused during
/// or after its spill enters the route memo ([`widen_refused_before`]).
fn fall_back(
    unit: &ScatterUnit<'_>,
    refusal: ScatterRefusal,
    unit_rows: u64,
    rows_read: Option<u64>,
) -> ScatterOutcome {
    if let Some(ledger) = &unit.config.request_ledger {
        ledger.record_scatter_fallback(unit_rows, refusal.label());
    }
    crate::compact::note_route_refused(unit.config);
    match unit.fallback {
        ScatterFallback::TwoLevel => tracing::info!(
            signal = ?unit.bucket.signal,
            shard = unit.bucket.shard,
            ingest_hour_bucket = unit.bucket.ingest_hour_bucket,
            reason = refusal.label(),
            detail = %refusal,
            rows_read,
            unit_rows,
            fallback = unit.fallback.label(),
            "scatter route refused the unit; the two-level merge builds it (rows_read is absent when the spill stopped partway)"
        ),
        ScatterFallback::SingleLevel => tracing::info!(
            signal = ?unit.bucket.signal,
            shard = unit.bucket.shard,
            ingest_hour_bucket = unit.bucket.ingest_hour_bucket,
            reason = refusal.label(),
            detail = %refusal,
            rows_read,
            unit_rows,
            fallback = unit.fallback.label(),
            "scatter route refused the unit; the single-level merge builds it (rows_read is absent when the spill stopped partway)"
        ),
    }
    if unit.fallback == ScatterFallback::SingleLevel
        && memo_refusal(&refusal)
        && with_memo(|memo| memo.insert(unit.bucket))
    {
        tracing::info!(
            tenant = %unit.bucket.tenant_hash.to_hex(),
            signal = ?unit.bucket.signal,
            shard = unit.bucket.shard,
            ingest_hour_bucket = unit.bucket.ingest_hour_bucket,
            reason = refusal.label(),
            "scatter route memo holds the shard; its later single-level units skip the route in this process"
        );
    }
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
        Err(SpillError::Extent(e)) if scratch_volume_fault(&e) => {
            let refusal = widened_scratch_fault(unit, extent_error(e))?;
            return Ok(InUnit::Refused(refusal, None));
        }
        Err(SpillError::Extent(e)) => return Err(extent_error(e)),
        Err(SpillError::Maintain(e)) => return Err(e),
    };
    let spill_read = SpillRead {
        wall_ns: spilled.spill_wall_ns,
        fetch_wait_ns: spilled.fetch_wait_ns,
        read_ahead_inputs_max: spilled.read_ahead_inputs_max,
        read_ahead_bytes_peak: spilled.read_ahead_bytes_peak,
        carry_inputs: spilled.carry_inputs,
    };
    let readers: Arc<[ExtentReader]> = spilled.readers.into();
    let after_spill = match unit.fallback {
        ScatterFallback::TwoLevel => DeadlineAbandonReason::BetweenLevels,
        ScatterFallback::SingleLevel => DeadlineAbandonReason::BeforePartPut,
    };
    let checked = crate::compact::check_run_deadline(config, after_spill).map(|()| {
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
        Box::new(built.stats),
        windows,
        spill_read,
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
            let got = build_sizing(ceiling, MEASURED_PART, cores, configured, encode);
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
            build_sizing(need - 1, MEASURED_PART, 16, None, None),
            Err(ScatterRefusal::WorkerMemory {
                stage: "build",
                workers: 1,
                need,
                ceiling: need - 1,
            })
        );
        assert_eq!(
            build_sizing(4 * gib, MEASURED_PART, 16, Some(2), None),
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
            build_sizing(4 * gib, MEASURED_PART, 16, None, Some(5)),
            Err(ScatterRefusal::WorkerMemory {
                stage: "build",
                workers: 1,
                need: 7_734_562_134,
                ceiling: 4 * gib,
            })
        );
        assert_eq!(
            build_sizing(64 * gib, MEASURED_PART, 16, Some(16), Some(5)),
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
        let group = DEFAULT_GROUP_MEMORY_BYTES;
        assert_eq!(
            spill_sizing(4 * gib, 16, 0, none, &free),
            Ok((16, group, Cores))
        );
        assert_eq!(
            spill_sizing(4 * gib, 16, group, none, &free),
            Ok((16, group, Cores))
        );
        assert_eq!(
            spill_sizing(4 * gib, 16, group + 1, none, &free),
            Ok((15, group, Memory))
        );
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
        let mib = 1u64 << 20;
        type Row = (
            u64,
            usize,
            u64,
            Option<usize>,
            Option<u64>,
            std::result::Result<(usize, u64, WorkerBound), (usize, u64)>,
        );
        let table: [Row; 8] = [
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

    /// A route unit's cap charge stays at its admitted need, so `scratch_cap`
    /// refuses it only while another unit of the directory holds more than it
    /// did at admission, and the shard's next unit fits once that unit is
    /// gone. The refusal stays out of the route memo.
    #[test]
    fn a_scratch_cap_refusal_turns_on_other_units_and_stays_out_of_the_memo() {
        use super::super::{SCRATCH_RESERVED, ScratchCharge};
        let dir = std::path::PathBuf::from(format!(
            "/scatter-cap-transient-test-{}",
            std::process::id()
        ));
        let set = |unit: u64, charge: Option<ScratchCharge>| {
            let mut reserved = SCRATCH_RESERVED
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let units = reserved.entry(dir.clone()).or_default();
            match charge {
                Some(charge) => units.insert(unit, charge),
                None => units.remove(&unit),
            };
        };
        let charge = |need, written| {
            Some(ScratchCharge {
                need,
                written,
                orphaned: false,
            })
        };
        // Baseline 2, the route unit's need 10 and another unit's need 10 fit
        // the cap of 22 exactly, as admission left them.
        let (route, other) = (u64::MAX - 1, u64::MAX - 2);
        let route_allowance = || {
            set(route, charge(10, 0));
            RouteAllowance::new(
                10,
                Some(ScratchCap {
                    dir: dir.clone(),
                    unit: route,
                    need: 10,
                    baseline: 2,
                    max_bytes: 22,
                }),
            )
        };
        set(other, charge(10, 0));
        let alone = route_allowance();
        assert!(alone.charge(10), "the whole need fits beside an idle unit");
        assert_eq!(alone.refused(), None);

        let refused = route_allowance();
        assert!(refused.charge(4));
        set(other, charge(10, 11));
        assert!(!refused.charge(1));
        let refusal = refused.refused().expect("a refusal");
        assert_eq!(
            refusal,
            ScatterRefusal::ScratchCap {
                bytes: 1,
                max_bytes: 22,
            }
        );
        assert!(!memo_refusal(&refusal));

        set(other, None);
        let next = route_allowance();
        assert!(next.charge(10), "the next unit fits once the other is gone");
        assert_eq!(next.refused(), None);
        SCRATCH_RESERVED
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

    fn memo_bucket(tenant: &str, signal: Signal, shard: u32, hour: u32) -> Bucket {
        Bucket::new(
            ravel_types::TenantId::new(tenant).hash(),
            signal,
            shard,
            hour,
        )
    }

    /// The route memo type the process static holds: an entry covers every
    /// hour of its tenant, signal and shard and nothing else, and a second
    /// insert reports the entry already held.
    #[test]
    fn route_memo_holds_one_tenant_signal_and_shard() {
        let memo = RouteMemo::default();
        let held = memo_bucket("t1", Signal::Logs, 3, 10);
        assert!(!memo.contains(&held));
        assert!(memo.insert(&held));
        assert!(!memo.insert(&memo_bucket("t1", Signal::Logs, 3, 11)));
        assert!(memo.contains(&held));
        assert!(memo.contains(&memo_bucket("t1", Signal::Logs, 3, 99)));
        for (name, other) in [
            ("another shard", memo_bucket("t1", Signal::Logs, 4, 10)),
            ("another tenant", memo_bucket("t2", Signal::Logs, 3, 10)),
            ("another signal", memo_bucket("t1", Signal::Spans, 3, 10)),
        ] {
            assert!(!memo.contains(&other), "{name}");
        }
        assert_eq!(memo.0.lock().unwrap().len(), 1);
    }

    /// A holder that panics poisons the memo's lock; the memo still answers
    /// and still takes entries, with what it held before the panic.
    #[test]
    fn route_memo_recovers_a_poisoned_lock() {
        let memo = Arc::new(RouteMemo::default());
        let held = memo_bucket("t1", Signal::Logs, 3, 10);
        assert!(memo.insert(&held));
        let poisoner = Arc::clone(&memo);
        let panicked = std::thread::spawn(move || {
            let _guard = poisoner.0.lock().unwrap();
            panic!("poison the route memo");
        })
        .join();
        assert!(panicked.is_err());
        assert!(memo.0.is_poisoned());
        assert!(memo.contains(&held));
        let other = memo_bucket("t1", Signal::Logs, 4, 10);
        assert!(!memo.contains(&other));
        assert!(memo.insert(&other));
        assert!(memo.contains(&other));
    }

    /// The memo the merge asks: an entry for one shard leaves another shard,
    /// tenant or signal free to reach the route.
    #[test]
    fn a_memo_entry_leaves_other_shards_tenants_and_signals_open() {
        let held = memo_bucket("memo-scope", Signal::Logs, 3, 10);
        assert!(with_memo(|memo| memo.insert(&held)));
        assert!(widen_refused_before(&held));
        assert!(widen_refused_before(&memo_bucket(
            "memo-scope",
            Signal::Logs,
            3,
            11
        )));
        for (name, other) in [
            (
                "another shard",
                memo_bucket("memo-scope", Signal::Logs, 4, 10),
            ),
            (
                "another tenant",
                memo_bucket("memo-other", Signal::Logs, 3, 10),
            ),
            (
                "another signal",
                memo_bucket("memo-scope", Signal::Spans, 3, 10),
            ),
        ] {
            assert!(!widen_refused_before(&other), "{name}");
        }
    }

    /// A widened unit's scratch fault is the refusal `scratch_io`, outside the
    /// memo; a D0 unit's is the error itself. Only volume faults among extent
    /// errors count as scratch faults.
    #[test]
    fn a_scratch_fault_refuses_only_a_widened_unit() {
        let fault = || MaintainError::ScratchFreeUnreadable {
            path: std::path::PathBuf::from("/scratch"),
            error: "statvfs: EIO".to_string(),
        };
        let store = ravel_object_store::memory::MemoryStore::new();
        let config = config();
        let bucket = memo_bucket("t1", Signal::Logs, 3, 10);
        let catalogs: Arc<[RlogInputCatalog]> = Arc::from(Vec::new());
        let unit_with = |fallback| ScatterUnit {
            store: &store,
            config: &config,
            bucket: &bucket,
            input_set_hash: &[0u8; 32],
            dry_run: false,
            retain_bytes: false,
            catalogs: &catalogs,
            stream_ids: &[],
            range_cut: RangeCut::On,
            fallback,
        };
        let refusal = widened_scratch_fault(&unit_with(ScatterFallback::SingleLevel), fault())
            .expect("a widened unit refuses");
        assert_eq!(refusal.label(), "scratch_io");
        assert!(refusal.to_string().contains("statvfs: EIO"), "{refusal}");
        assert!(!memo_refusal(&refusal));
        let error = widened_scratch_fault(&unit_with(ScatterFallback::TwoLevel), fault())
            .expect_err("a D0 unit fails");
        assert!(
            matches!(error, MaintainError::ScratchFreeUnreadable { .. }),
            "{error:?}"
        );
        let path = std::path::PathBuf::from("/scratch/x");
        assert!(scratch_volume_fault(&ExtentError::Io {
            what: "write",
            path: path.clone(),
            source: std::io::Error::other("disk"),
        }));
        assert!(scratch_volume_fault(&ExtentError::WriterFailed));
        assert!(!scratch_volume_fault(&ExtentError::InvalidFragment(
            "not sorted".to_string()
        )));
        assert!(!scratch_volume_fault(&ExtentError::Range {
            range: 0,
            why: "released",
        }));
    }
}
