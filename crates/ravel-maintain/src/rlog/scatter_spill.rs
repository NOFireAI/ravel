//! The spill stage of the one-pass scatter route (issue #3853, phase 4;
//! issue #4961; ADR-3853, scatter amendment S1 steps 1 and 2, S4, S5).
//!
//! [`spill_inputs`] reads a unit's L0 inputs once and writes their rows to the
//! unit's scratch as per-stream fragments. The inputs, in canonical order, are
//! cut into consecutive *groups* ([`plan_groups`]): as many inputs as fit
//! [`SpillParams::group_memory_bytes`] by [`InputPlan::estimate`], at least
//! one. Decode workers take whole groups from a shared counter, so one worker
//! handles a group and the group's inputs are consecutive. For a group, the
//! worker:
//!
//! 1. fetches each input's row groups with one ranged GET each, the next
//!    inputs' while the current one decodes and the next group's first
//!    input's once the group's own are issued (see Read-ahead below), decodes
//!    each block once and gathers all its rows in run form with the ranged
//!    gatherer's `gather_runs` under [`SpillParams::runs`], so no `LogRecord`
//!    is built and a cell constant over a stream's run of rows, when the
//!    gather admits the run and the cell's column, is held once for the run
//!    (ADR-3853, run-space input amendment, R3). Which columns may join a
//!    run's set is [`RunGatherConfig::admit`], by default
//!    [`ravel_logseg::ranged::RunAdmit::ConsistentColumns`]: a column mixed
//!    in any qualifying run of a block stays cell-form for the whole block;
//! 2. for each stream present in the group, in the unit's stream order,
//!    appends that stream's rows from every input of the group (inputs in
//!    canonical order, each input's rows in stored order) into one
//!    [`RunBatchBuilder`] and takes the stream's batch
//!    ([`partition_group`]);
//! 3. pushes the batch with [`ExtentWriter::push_run_pieces`] as one
//!    fragment: one piece per input that has rows of the stream, the piece's
//!    input ordinal being the input's index in canonical order, and each
//!    row's source row ordinal its position in its input object.
//!
//! The build reads the fragments back in run form
//! ([`ExtentReader::read_entries_runs`]) and holds each as the
//! [`RunLogBatch`] read back, never expanded. For each fragment pushed the
//! spill records its [`fragment_cost`] ([`Spilled::fragment_costs`]), the
//! figure the build charges the fragment against its window and its
//! tracker, unless the batch read back costs more
//! (`scatter_build::Held::charge`).
//!
//! Each worker owns one [`ExtentWriter`] over the caller's output ranges, and
//! [`Spilled`] hands the finished readers back with what the caller decides
//! eligibility from. This stage never falls back on its own.
//!
//! An unkeyed input stores a stream's rows in `(ts, push order)` order, so a
//! piece's rows are already in the `(ts, source row)` order
//! `push_run_pieces` requires. An input with a sort descriptor is refused with
//! [`SpillError::KeyedInput`] before any block is fetched (ADR-3853 S2).
//!
//! # Bounds
//!
//! A worker charges the row data it holds to the unit's
//! [`crate::MergeMemoryTracker`] while it holds it: an input's row groups
//! as fetched bytes, from when the input enters the worker's read window
//! (at their catalog lengths, each set to the landed length as it lands)
//! until that row group's blocks are gathered, a decoded block as decoded
//! bytes (its pre-decode ceiling, then its view's heap estimate) until it is
//! gathered, and a group's gathered batches plus each built stream batch as
//! pass rows until the group is pushed. A gathered or built batch is charged
//! at [`RunLogBatch::heap_bytes`]: its cell tier plus its run tier, so a
//! run-form value counts in its run column's table, not once per row it
//! stands for. The
//! partition's run index, the
//! append sources and the builder's lookup tables are not charged.
//! [`Spilled::peak_tracked_bytes`] is the high-water mark of those charges
//! summed over the workers. Extent writes are charged to the caller's
//! [`ScratchAllowance`]; a refusal is [`SpillError::ScratchRefused`]. On any
//! error every writer and reader of the spill is dropped, which removes its
//! subdirectory, before the call returns. The claim checkpoint is reached
//! after every group and at the spacing level 1 uses
//! ([`lease_renewal_spacing`]): every so many landed row groups, and every so
//! many decoded blocks, counted once each input's decode returns. A worker
//! checks the caller's [`LevelStop`], and the first error of any worker,
//! before it takes the next group and before it hands each input to its
//! decode.
//!
//! Fetches run on the caller's task. Decoding, partitioning and every
//! extent call run on the blocking pool through [`scratch_blocking`], where
//! the two-level merge runs its scratch filesystem work. Under
//! [`SpillParams::cpu`] with a budget (ADR-3853, unit CPU budget amendment)
//! an input's decode and a group's push each hold one of the unit's permits
//! while they run, on the same pool under a share permit and on the
//! maintenance CPU pool under an idle or low-priority one; opening, finishing and dropping an
//! extent take none. A carried input (below) is fetched under no permit and
//! decoded as its group's first input, under one.
//!
//! # Read-ahead
//!
//! While one input of a group decodes, the worker keeps the GETs of the
//! group's next inputs in flight ([`ReadWindow`]), so an input's fetch
//! overlaps the decodes before it.
//!
//! Once the window has issued every GET of its group, the worker claims the
//! next group from the shared counter and fetches that group's first input
//! as well (the *carry*, [`Carry`]), so that input's fetch overlaps the
//! current group's remaining decodes and its push. A worker holds one carry
//! at most. It claims a group ahead only when it may carry the group's
//! first input, and never one of the last `workers - 1` groups
//! ([`SpillContext::claim_ahead`]); a group no worker claims ahead goes to
//! the worker that asks for one next. A group claimed ahead stays with its
//! worker, even when another worker runs out of groups first. A group
//! whose first input was not carried starts by waiting for that input with
//! nothing to decode.
//!
//! Two things bound the window and the carry, and the core share is
//! neither:
//!
//! - **Requests.** A worker has at most `input_read_concurrency` GETs in
//!   flight, the current input's and the carry's included, which is the
//!   count [`lease_renewal_spacing`] sizes the fetch spacing for. A group
//!   is claimed ahead only while one of those GETs is free.
//! - **Bytes.** The window stays inside its group, and an input is fetched
//!   ahead only while its fetched bytes are within its own group price
//!   ([`admit_ahead`]). The group plan counts every input of the group at
//!   that price, and an input ahead has decoded nothing, so the bytes ahead
//!   take room the plan already counts. The carry belongs to the next
//!   group, so the plan leaves room for it: groups are cut at
//!   [`SpillParams::group_memory_bytes`] less the largest input's fetched
//!   bytes, and an input is carried only while its fetched bytes are within
//!   its own price and, added to the current group's prices, within the
//!   whole share ([`admit_carry`]). The spill reserves nothing past the
//!   share for either. A smaller share cuts shorter groups and so a shorter
//!   window, down to none for a group of one input. An input over its price
//!   is fetched once it is the worker's current input, the one it waits for
//!   with no decode running.
//!
//! The window and the carry change when a GET is issued, not which GETs
//! are: one per row group holding a candidate block, each once.
//! [`Spilled::fetch_wait_ns`], [`Spilled::read_ahead_inputs_max`],
//! [`Spilled::read_ahead_bytes_peak`] and [`Spilled::carry_inputs`] report
//! what they did. A worker that stops inside a group drops its window and
//! its carry: the GETs in flight are dropped unfinished, the row groups
//! landed and not yet decoded are freed, and their charges are released
//! ([`read_group`]).
//!
//! # Stage times
//!
//! [`Spilled::decode_ns_sum`], [`Spilled::partition_ns_sum`] and
//! [`Spilled::push_ns_sum`] split the workers' time by stage. The timers
//! start inside the job a stage runs in, which [`cpu_step`] starts once it
//! holds a permit. They read the clock twice per input decoded, twice per
//! fragment pushed, twice per group partitioned and twice per writer
//! finished, and not once per row. The clock is [`SpillParams::clock`].
//!
//! [`super::scatter::scatter_merge`] runs this stage when
//! `CompactorConfig::rlog_scatter_route` is on.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::{Future, poll_fn};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use bytes::Bytes;
use ravel_logseg::ranged::RunGatherConfig;
use ravel_logseg::{
    LogSegError, LogStreamId, RunAppendSource, RunBatchBuilder, RunLogBatch, SetCap, StreamBlockLoc,
};
use ravel_object_store::ObjectStoreBackend;

use super::scatter_build::{FragmentCosts, fragment_cost, fragment_first_key};
use super::{
    LevelStop, RenewalSpacing, RlogInputCatalog, block_decode_ceiling_bytes, fetch_block,
    lease_renewal_spacing, pass_block_cost, scratch_blocking, usable_cores,
};
use crate::config::{CompactorConfig, MergeMemoryTracker};
use crate::error::MaintainError;
use crate::rlog_scratch_extent::{
    ExtentConfig, ExtentCounters, ExtentError, ExtentReader, ExtentWriter, Piece, ScratchAllowance,
    StreamKey,
};
use crate::unit_cpu::UnitCpu;
use crate::unit_impact::UnitScratch;

/// [`SpillParams::group_memory_bytes`] by default.
pub(super) const DEFAULT_GROUP_MEMORY_BYTES: u64 = 512 << 20;

/// [`SpillParams::column_pair_cap`] by default.
pub(super) const DEFAULT_COLUMN_PAIR_CAP: usize = 4096;

/// What one spill is sized by.
#[derive(Clone, Debug)]
pub(super) struct SpillParams {
    /// The bytes one group may hold, compared with the sum of its inputs'
    /// [`InputPlan::estimate`]. A group holds at least one input.
    pub(super) group_memory_bytes: u64,
    /// Decode workers. The spill runs `min(max(decode_workers, 1), groups)`
    /// of them, so none when there are no inputs.
    pub(super) decode_workers: usize,
    /// The most distinct dynamic column `(name, type)` pairs counted
    /// ([`Spilled::column_pairs`]).
    pub(super) column_pair_cap: usize,
    /// Every worker's extent writer configuration.
    pub(super) extent: ExtentConfig,
    /// How the gather admits run-form columns. Its set cap also bounds each
    /// stream batch the partition builds.
    pub(super) runs: RunGatherConfig,
    /// The unit's CPU budget, or none. With one, each input's decode and
    /// each group's push wait for one of its permits and run under it
    /// ([`cpu_step`]): on the blocking pool under a share permit, on the
    /// maintenance CPU pool under an idle or low-priority one.
    pub(super) cpu: UnitCpu,
    /// What the stage timers read.
    pub(super) clock: StageClock,
    /// Told of every change of the scratch the spill's extents hold, or
    /// none.
    pub(super) unit_scratch: Option<Arc<UnitScratch>>,
}

impl SpillParams {
    /// The defaults for a unit run under `config`: a
    /// [`DEFAULT_GROUP_MEMORY_BYTES`] group share, one decode worker per
    /// core of the unit's share ([`CompactorConfig::unit_core_share`]) and
    /// [`spill_gather_config`].
    pub(super) fn for_unit(config: &CompactorConfig) -> Self {
        SpillParams {
            group_memory_bytes: DEFAULT_GROUP_MEMORY_BYTES,
            decode_workers: config.unit_core_share(usable_cores()),
            column_pair_cap: DEFAULT_COLUMN_PAIR_CAP,
            extent: ExtentConfig::default(),
            runs: spill_gather_config(),
            cpu: UnitCpu::off(),
            clock: StageClock::default(),
            unit_scratch: None,
        }
    }
}

/// The spill's gather configuration: [`RunGatherConfig::default`]'s minimum
/// run and column admission
/// ([`ravel_logseg::ranged::RunAdmit::ConsistentColumns`]), with a set cap
/// of one set per `min_run_rows` rows. A block of `n` rows holds at most
/// `n / min_run_rows` runs long enough to carry a set, so this cap never
/// refuses a set; which columns join a set is the admission rule's. An
/// input block can hold hundreds of short stream runs with distinct sets,
/// more than the 256 per 8,192 rows that [`SetCap::DEFAULT`] admits.
pub(super) fn spill_gather_config() -> RunGatherConfig {
    let base = RunGatherConfig::default();
    RunGatherConfig {
        set_cap: SetCap {
            sets: 1,
            per_rows: base.min_run_rows.max(1),
        },
        ..base
    }
}

/// Why a spill failed. Whatever the variant, no extent of the spill is left
/// in the unit's directory when [`spill_inputs`] returns it.
#[derive(Debug, thiserror::Error)]
pub(super) enum SpillError {
    /// The unit's scratch allowance refused an extent write.
    #[error("scatter spill: the scratch allowance refused a {bytes}-byte write to {path:?}")]
    ScratchRefused {
        /// The bytes the refused write would have written.
        bytes: u64,
        /// The extent it would have written to.
        path: PathBuf,
    },
    /// Input `input` carries a sort descriptor, so its stored order is not
    /// `(stream, ts)` and the route does not apply (ADR-3853 S2).
    #[error("scatter spill: input {input} carries a sort descriptor")]
    KeyedInput {
        /// The input's index in canonical order.
        input: usize,
    },
    /// The output ranges do not cover the unit's stream ordinals.
    #[error("scatter spill: output ranges {ranges:?} do not cover stream ordinals 0..{streams}")]
    Ranges {
        /// The ranges given.
        ranges: Vec<Range<u32>>,
        /// The unit's stream count.
        streams: usize,
    },
    /// Any other extent writer or reader failure.
    #[error("scatter spill: {0}")]
    Extent(ExtentError),
    /// A store, claim, decode or invariant failure.
    #[error(transparent)]
    Maintain(#[from] MaintainError),
}

impl From<ExtentError> for SpillError {
    fn from(e: ExtentError) -> Self {
        match e {
            ExtentError::ReservationExhausted { bytes, path } => {
                SpillError::ScratchRefused { bytes, path }
            }
            other => SpillError::Extent(other),
        }
    }
}

impl From<LogSegError> for SpillError {
    fn from(e: LogSegError) -> Self {
        SpillError::Maintain(e.into())
    }
}

fn invariant(msg: String) -> SpillError {
    SpillError::Maintain(MaintainError::Invariant(msg))
}

/// What a spill wrote and saw.
#[derive(Debug)]
pub(super) struct Spilled {
    /// One reader per decode worker, in worker order, each over the caller's
    /// ranges. A stream's fragments may sit in several readers.
    pub(super) readers: Vec<ExtentReader>,
    /// Rows spilled of each stream, in the unit's stream order.
    pub(super) stream_rows: Vec<u64>,
    /// Rows spilled, the inputs' footer record counts summed.
    pub(super) rows: u64,
    /// Gathered rows carrying a residual attribute whose `(name, type)` has no
    /// column in its input object, the gatherer's `overflow_rows` summed.
    pub(super) overflow_rows: u64,
    /// Distinct dynamic column `(name, type)` pairs over every gathered batch,
    /// counted up to [`SpillParams::column_pair_cap`].
    pub(super) column_pairs: usize,
    /// Whether a pair went uncounted because the cap was reached.
    pub(super) column_pairs_capped: bool,
    /// The high-water mark of the bytes the workers held charged at once.
    pub(super) peak_tracked_bytes: u64,
    /// The readers' counters summed field by field; the summed
    /// `peak_live_bytes` and `peak_allocated_bytes` bound the writers' joint
    /// peaks from above.
    pub(super) counters: ExtentCounters,
    /// Groups the inputs were cut into.
    pub(super) groups: usize,
    /// Decode workers that ran.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) workers: usize,
    /// Row group GETs issued.
    pub(super) fetches: u64,
    /// Blocks decoded.
    pub(super) blocks: u64,
    /// Every fragment's recorded window cost ([`fragment_cost`] of the batch
    /// pushed) by stream ordinal and smallest row key, for the build's
    /// windows.
    pub(super) fragment_costs: FragmentCosts,
    /// What the fragments pushed hold in run form ([`RunTally`]).
    pub(super) run_tally: RunTally,
    /// The spill's wall time, from its first check to its last worker's
    /// reader, on tokio's clock.
    pub(super) spill_wall_ns: u64,
    /// The time the workers waited on a row group GET with no decode of
    /// their own running, summed over the workers, on tokio's clock.
    pub(super) fetch_wait_ns: u64,
    /// The time spent decoding inputs: each input's fetched row groups
    /// decoded and gathered into rows ([`WorkerState::decode_input`]).
    ///
    /// Like the two sums below it is wall time on tokio's clock, read on the
    /// thread the stage runs on and summed over the workers, so with more
    /// than one worker it can exceed [`Self::spill_wall_ns`]. It leaves out
    /// the wait for a fetch ([`Self::fetch_wait_ns`]), for a permit of the
    /// unit's CPU budget and for a thread to run on.
    pub(super) decode_ns_sum: u64,
    /// The time spent partitioning groups: assigning each group's rows to
    /// their streams and building each stream's batch and piece table
    /// ([`partition_group`]), with the memory charge, window cost and run
    /// counts of each fragment.
    ///
    /// Summed over the workers, so it can exceed [`Self::spill_wall_ns`]. It
    /// leaves out the pushes made in between, the waits
    /// [`Self::decode_ns_sum`] leaves out, and freeing the group's rows once
    /// it is pushed.
    pub(super) partition_ns_sum: u64,
    /// The time spent in the extent writers: each fragment's
    /// [`ExtentWriter::push_run_pieces`], its encoding, compression and
    /// scratch writes included, and each worker's [`ExtentWriter::finish`],
    /// which takes no permit.
    ///
    /// Summed over the workers, so it can exceed [`Self::spill_wall_ns`]. It
    /// leaves out the waits [`Self::decode_ns_sum`] leaves out and creating
    /// the writers. A push blocked on the scratch volume counts here.
    pub(super) push_ns_sum: u64,
    /// The most inputs any one worker had admitted to its read window ahead
    /// of its current input at once.
    pub(super) read_ahead_inputs_max: usize,
    /// The most fetched bytes any one worker held charged at once for
    /// inputs ahead of its current input.
    pub(super) read_ahead_bytes_peak: u64,
    /// The groups whose first input a worker admitted to a [`Carry`] while
    /// it still held the group before.
    pub(super) carry_inputs: usize,
}

/// What the fragments a spill pushed hold, in run form, summed over them.
/// Every figure counts the batches as handed to
/// [`ExtentWriter::push_run_pieces`], before each frame clips its runs at
/// its piece boundaries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct RunTally {
    /// Attribute cells the run tier carries, each counted once per row it
    /// stands for: for each run, its rows times the pairs of its set. The
    /// expansion would hold these as cells.
    pub(super) run_form_cells: u64,
    /// Dynamic column cells of the cell tier, one per present cell; residual
    /// attributes are not counted.
    pub(super) cell_form_cells: u64,
    /// Runs, those of the empty set included.
    pub(super) runs: u64,
    /// Non-empty constant sets, counted per fragment.
    pub(super) sets: u64,
}

impl RunTally {
    fn add_fragment(&mut self, batch: &RunLogBatch) {
        for k in 0..batch.num_runs() {
            if let Some((rows, set)) = batch.run(k) {
                let pairs = batch.set(set as usize).len() as u64;
                self.run_form_cells += rows.len() as u64 * pairs;
            }
        }
        self.cell_form_cells += batch
            .cells()
            .dyn_columns
            .iter()
            .map(|c| c.cells.len() as u64)
            .sum::<u64>();
        self.runs += batch.num_runs() as u64;
        self.sets += batch.num_sets().saturating_sub(1) as u64;
    }

    fn absorb(&mut self, other: &RunTally) {
        self.run_form_cells += other.run_form_cells;
        self.cell_form_cells += other.cell_form_cells;
        self.runs += other.runs;
        self.sets += other.sets;
    }
}

impl Spilled {
    /// Whether any gathered row reported overflow.
    #[cfg(test)]
    pub(super) fn has_overflow(&self) -> bool {
        self.overflow_rows > 0
    }
}

/// How one input is read: computed from its catalog alone, before any
/// block is fetched.
#[derive(Debug)]
struct InputPlan {
    /// Each row group holding a candidate block of one of the input's
    /// streams, by ascending start, with those blocks ascending and each
    /// listed once. A decode that gathers fewer rows than the footer counts
    /// is refused ([`WorkerState::decode_input`]).
    groups: Vec<(StreamBlockLoc, Vec<usize>)>,
    /// The unit stream ordinal of each of the input's stream refs.
    ordinals: Vec<u32>,
    /// The object-global row ordinal of each block's first row.
    first_rows: Vec<u64>,
    /// What the input is priced at against the group share: each block's
    /// decoded ceiling ([`block_decode_ceiling_bytes`]), summed.
    estimate: u64,
    /// The bytes its row group GETs ask for: the byte lengths of `groups`,
    /// summed.
    raw: u64,
}

fn plan_input(
    catalog: &RlogInputCatalog,
    stream_ids: &[LogStreamId],
) -> Result<InputPlan, SpillError> {
    let entries = catalog.reader.stream_dir().entries();
    let mut ordinals = Vec::with_capacity(entries.len());
    let mut groups: BTreeMap<u64, (StreamBlockLoc, BTreeSet<usize>)> = BTreeMap::new();
    for entry in entries {
        let ordinal = stream_ids.binary_search(&entry.stream_id).map_err(|_| {
            invariant(format!(
                "input {} carries stream {} outside the unit's stream order",
                catalog.object_key,
                entry.stream_id.to_hex()
            ))
        })?;
        ordinals.push(
            u32::try_from(ordinal)
                .map_err(|_| invariant(format!("stream ordinal {ordinal} past u32")))?,
        );
        let Some(locs) = catalog.reader.stream_blocks(&entry.stream_id)? else {
            continue;
        };
        for loc in locs {
            let (_, blocks) = groups
                .entry(loc.start())
                .or_insert_with(|| (loc.clone(), BTreeSet::new()));
            blocks.extend(loc.block_indices().iter().copied());
        }
    }
    let block_rows = &catalog.pricing.block_rows;
    let mut first_rows = Vec::with_capacity(block_rows.len());
    let mut at = 0u64;
    for &rows in block_rows {
        first_rows.push(at);
        at = at.saturating_add(u64::from(rows));
    }
    let estimate = input_estimate(catalog)?;
    let groups: Vec<(StreamBlockLoc, Vec<usize>)> = groups
        .into_values()
        .map(|(loc, blocks)| (loc, blocks.into_iter().collect()))
        .collect();
    let raw = groups
        .iter()
        .fold(0u64, |a, (loc, _)| a.saturating_add(loc.byte_len()));
    Ok(InputPlan {
        groups,
        ordinals,
        first_rows,
        estimate,
        raw,
    })
}

/// What a group prices `catalog`'s input at ([`InputPlan::estimate`]): each
/// block's decoded ceiling ([`block_decode_ceiling_bytes`]), summed.
pub(super) fn input_estimate(catalog: &RlogInputCatalog) -> Result<u64, MaintainError> {
    (0..catalog.pricing.block_rows.len()).try_fold(0u64, |a, block| {
        Ok(a.saturating_add(block_decode_ceiling_bytes(&catalog.pricing, block)?))
    })
}

/// Cut inputs priced at `estimates`, in order, into consecutive groups: a
/// group closes before the input that would take its sum past `share`, and
/// holds at least one input.
fn plan_groups(estimates: &[u64], share: u64) -> Vec<Range<usize>> {
    let mut groups = Vec::new();
    let mut start = 0usize;
    let mut held = 0u64;
    for (i, &estimate) in estimates.iter().enumerate() {
        if i > start && held.saturating_add(estimate) > share {
            groups.push(start..i);
            start = i;
            held = 0;
        }
        held = held.saturating_add(estimate);
    }
    if start < estimates.len() {
        groups.push(start..estimates.len());
    }
    groups
}

/// Whether a worker may fetch an input ahead of the one it is decoding:
/// `raw` is the input's fetched bytes and `estimate` its group price
/// ([`InputPlan::raw`], [`InputPlan::estimate`]), and `ahead_raw` and
/// `ahead_estimate` are the same two figures summed over the inputs the
/// worker already holds ahead.
///
/// The group plan counts each input of the group at its estimate, and an
/// input ahead has decoded nothing yet. It is admitted while its own
/// fetched bytes are within its own estimate and the fetched bytes ahead,
/// with it, are within the estimates ahead, with it. The first condition
/// keeps the second true as inputs leave the front of the window one at a
/// time, which a sum alone would not: an input over its estimate could
/// enter on the slack of an earlier one and outlast it.
fn admit_ahead(ahead_raw: u64, ahead_estimate: u64, raw: u64, estimate: u64) -> bool {
    raw <= estimate && ahead_raw.saturating_add(raw) <= ahead_estimate.saturating_add(estimate)
}

/// Whether a worker holding a group priced at `group_estimate` (its inputs'
/// [`InputPlan::estimate`], summed) may fetch the next group's first input,
/// of `raw` fetched bytes and price `estimate`, before it is done with its
/// own group. `share` is [`SpillParams::group_memory_bytes`].
///
/// The input's fetched bytes must be within its own price, as for an input
/// ahead inside a group ([`admit_ahead`]), and within what the worker's
/// group leaves of the share. The group plan cuts groups at the share less
/// the largest input's fetched bytes, so the second condition holds for
/// every group but one of a single input priced over that cut.
fn admit_carry(group_estimate: u64, share: u64, raw: u64, estimate: u64) -> bool {
    raw <= estimate && group_estimate.saturating_add(raw) <= share
}

/// Whether `ranges` cover `0..streams` exactly: ascending, disjoint and with
/// no gap.
fn ranges_cover(ranges: &[Range<u32>], streams: usize) -> bool {
    let mut next = 0u64;
    for r in ranges {
        if u64::from(r.start) != next || r.end <= r.start {
            return false;
        }
        next = u64::from(r.end);
    }
    next == streams as u64
}

/// The bytes a spill's workers hold charged, and their high-water mark.
#[derive(Debug, Default)]
struct SpillMeter {
    live: AtomicU64,
    peak: AtomicU64,
}

impl SpillMeter {
    fn add(&self, bytes: u64) {
        let now = self
            .live
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        self.peak.fetch_max(now, Ordering::Relaxed);
    }

    /// Release `bytes`, never more than an [`Self::add`] charged.
    fn release(&self, bytes: u64) {
        self.live.fetch_sub(bytes, Ordering::Relaxed);
    }
}

/// One worker's charges against the unit's tracker and the spill's meter,
/// released at drop. Owned, so it moves into blocking jobs with the worker.
#[derive(Debug)]
struct SpillCharges {
    tracker: Option<MergeMemoryTracker>,
    meter: Arc<SpillMeter>,
    fetched: u64,
    decoded: u64,
    held: u64,
}

impl SpillCharges {
    fn new(tracker: Option<MergeMemoryTracker>, meter: Arc<SpillMeter>) -> Self {
        SpillCharges {
            tracker,
            meter,
            fetched: 0,
            decoded: 0,
            held: 0,
        }
    }

    fn fetched(&mut self, bytes: u64) {
        if let Some(t) = &self.tracker {
            t.block_fetched(bytes);
        }
        self.meter.add(bytes);
        self.fetched = self.fetched.saturating_add(bytes);
    }

    fn release_fetched(&mut self, bytes: u64) {
        let bytes = bytes.min(self.fetched);
        if let Some(t) = &self.tracker {
            t.fetch_released(bytes);
        }
        self.meter.release(bytes);
        self.fetched -= bytes;
    }

    /// Move `bytes` of the fetched charge to `to`, which releases them from
    /// then on. Both must charge the same tracker and meter, which see
    /// nothing of the move.
    fn hand_fetched(&mut self, to: &mut SpillCharges, bytes: u64) {
        let bytes = bytes.min(self.fetched);
        self.fetched -= bytes;
        to.fetched = to.fetched.saturating_add(bytes);
    }

    fn decoded(&mut self, bytes: u64) {
        if let Some(t) = &self.tracker {
            t.block_decoded(0, bytes);
        }
        self.meter.add(bytes);
        self.decoded = self.decoded.saturating_add(bytes);
    }

    fn release_decoded(&mut self, bytes: u64) {
        let bytes = bytes.min(self.decoded);
        if let Some(t) = &self.tracker {
            t.block_released(bytes);
        }
        self.meter.release(bytes);
        self.decoded -= bytes;
    }

    fn held(&mut self, bytes: u64) {
        if let Some(t) = &self.tracker {
            t.add_pass_row_bytes(bytes);
        }
        self.meter.add(bytes);
        self.held = self.held.saturating_add(bytes);
    }

    fn release_held(&mut self, bytes: u64) {
        let bytes = bytes.min(self.held);
        if let Some(t) = &self.tracker {
            t.release_pass_row_bytes(bytes);
        }
        self.meter.release(bytes);
        self.held -= bytes;
    }
}

impl Drop for SpillCharges {
    fn drop(&mut self) {
        self.release_fetched(self.fetched);
        self.release_decoded(self.decoded);
        self.release_held(self.held);
    }
}

/// One decoded block's rows, gathered, with where each row goes.
#[derive(Debug)]
struct GatheredBlock {
    /// The input's index in canonical order.
    input: u32,
    batch: RunLogBatch,
    /// Each batch row's ordinal in its input object.
    source_rows: Vec<u64>,
    /// The batch's runs of one stream, as `(unit stream ordinal, start, end)`
    /// over batch rows, in row order.
    runs: Vec<(u32, u32, u32)>,
}

impl GatheredBlock {
    fn heap_bytes(&self) -> u64 {
        let rows = self.source_rows.capacity() * std::mem::size_of::<u64>();
        let runs = self.runs.capacity() * std::mem::size_of::<(u32, u32, u32)>();
        (self.batch.heap_bytes() + rows + runs) as u64
    }
}

/// Distinct dynamic column `(name, type)` pairs, counted up to a cap.
#[derive(Debug, Default)]
struct ColumnPairs {
    /// Name to a bit per type byte.
    seen: HashMap<String, u8>,
    count: usize,
    capped: bool,
}

impl ColumnPairs {
    fn note(&mut self, name: &str, type_byte: u8, cap: usize) {
        let bit = 1u8.checked_shl(u32::from(type_byte)).unwrap_or(0);
        if let Some(bits) = self.seen.get_mut(name) {
            if *bits & bit != 0 {
                return;
            }
            if self.count >= cap {
                self.capped = true;
                return;
            }
            *bits |= bit;
        } else {
            if self.count >= cap {
                self.capped = true;
                return;
            }
            self.seen.insert(name.to_string(), bit);
        }
        self.count += 1;
    }

    fn absorb(&mut self, other: &ColumnPairs, cap: usize) {
        self.capped |= other.capped;
        for (name, bits) in &other.seen {
            for t in 0..8u8 {
                if bits & (1 << t) != 0 {
                    self.note(name, t, cap);
                }
            }
        }
    }
}

/// One worker's time in each stage, in nanoseconds, for
/// [`Spilled::decode_ns_sum`], [`Spilled::partition_ns_sum`] and
/// [`Spilled::push_ns_sum`].
#[derive(Clone, Copy, Debug, Default)]
struct StageTimes {
    decode_ns: u64,
    partition_ns: u64,
    push_ns: u64,
}

/// The clock the stage timers read: tokio's. Outside tests it has no
/// fields, so a read is `tokio::time::Instant::now()` and nothing else.
#[derive(Clone, Debug, Default)]
pub(super) struct StageClock {
    /// What a test reads in place of tokio's clock.
    #[cfg(test)]
    steps: Option<Arc<StepClock>>,
}

impl StageClock {
    #[inline]
    fn now(&self) -> tokio::time::Instant {
        #[cfg(test)]
        if let Some(steps) = &self.steps {
            return steps.now();
        }
        tokio::time::Instant::now()
    }
}

/// A test's stage clock, shared by every worker of a spill. Each read moves
/// the reading thread's time on by `step` and no other thread's, so an
/// interval timed inside one job is `step` times the reads that job made
/// since the interval began, whatever the other workers read meanwhile.
#[cfg(test)]
#[derive(Debug)]
struct StepClock {
    base: tokio::time::Instant,
    step: std::time::Duration,
    /// The reads made, over every thread.
    reads: AtomicU64,
}

#[cfg(test)]
impl StepClock {
    fn new(step: std::time::Duration) -> Self {
        StepClock {
            base: tokio::time::Instant::now(),
            step,
            reads: AtomicU64::new(0),
        }
    }

    fn now(&self) -> tokio::time::Instant {
        thread_local! {
            static THREAD_READS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
        }
        self.reads.fetch_add(1, Ordering::Relaxed);
        let read = THREAD_READS.with(|reads| {
            reads.set(reads.get() + 1);
            reads.get()
        });
        self.base + self.step * read
    }
}

/// A stage timer: each [`Self::split`] is one clock read, which ends one
/// stage's stretch and starts the next one's.
struct Lap<'c> {
    clock: &'c StageClock,
    at: tokio::time::Instant,
}

impl<'c> Lap<'c> {
    fn start(clock: &'c StageClock) -> Self {
        Lap {
            clock,
            at: clock.now(),
        }
    }

    /// Nanoseconds since the start or the last split.
    fn split(&mut self) -> u64 {
        let now = self.clock.now();
        let since = now.saturating_duration_since(self.at);
        self.at = now;
        u64::try_from(since.as_nanos()).unwrap_or(u64::MAX)
    }
}

/// What one worker counted.
#[derive(Debug)]
struct WorkerTally {
    stream_rows: Vec<u64>,
    rows: u64,
    overflow_rows: u64,
    column_pairs: ColumnPairs,
    fetches: u64,
    blocks: u64,
    fragment_costs: FragmentCosts,
    run_tally: RunTally,
    stages: StageTimes,
}

/// A worker's owned state, moved into each of its blocking jobs and back.
struct WorkerState {
    writer: Option<ExtentWriter>,
    builder: RunBatchBuilder,
    /// How the worker's gathers admit run-form columns.
    gather: RunGatherConfig,
    charges: SpillCharges,
    clock: StageClock,
    tally: WorkerTally,
    /// Extent bytes already noted on the request ledger.
    noted_scratch_bytes: u64,
}

impl WorkerState {
    /// Decode and gather every block of input `input` from its fetched row
    /// groups, `fetched` parallel to `plan.groups`, releasing each row group
    /// once its blocks are gathered.
    fn decode_input(
        &mut self,
        catalog: &RlogInputCatalog,
        plan: &InputPlan,
        input: usize,
        fetched: Vec<Bytes>,
        pair_cap: usize,
    ) -> Result<Vec<GatheredBlock>, SpillError> {
        let mut lap = Lap::start(&self.clock);
        let input_ordinal =
            u32::try_from(input).map_err(|_| invariant(format!("input {input} past u32")))?;
        if fetched.len() != plan.groups.len() {
            return Err(invariant(format!(
                "input {input}: {} row groups fetched for {} planned",
                fetched.len(),
                plan.groups.len()
            )));
        }
        let mut out = Vec::new();
        let mut rows = 0u64;
        for ((loc, blocks), data) in plan.groups.iter().zip(fetched) {
            for &block in blocks {
                let ceiling = block_decode_ceiling_bytes(&catalog.pricing, block)?;
                self.charges.decoded(ceiling);
                let view = catalog
                    .reader
                    .block_rows_for_refs(loc, block, &data, |_| true)?;
                let heap = view.heap_estimate();
                if heap > ceiling {
                    self.charges.decoded(heap - ceiling);
                } else {
                    self.charges.release_decoded(ceiling - heap);
                }
                let gathered = view
                    .gatherer()
                    .gather_runs(0..view.row_count(), &self.gather)?;
                let first_row = *plan.first_rows.get(block).ok_or_else(|| {
                    invariant(format!("input {input} block {block} past its SKIP_IDX"))
                })?;
                let source_rows: Vec<u64> = gathered
                    .block_rows
                    .iter()
                    .map(|&r| first_row + u64::from(r))
                    .collect();
                let mut runs = Vec::new();
                for (sref, range) in view.stream_runs() {
                    let ordinal = *plan.ordinals.get(sref as usize).ok_or_else(|| {
                        invariant(format!(
                            "input {input} block {block} names stream ref {sref}"
                        ))
                    })?;
                    let (Ok(start), Ok(end)) =
                        (u32::try_from(range.start), u32::try_from(range.end))
                    else {
                        return Err(invariant(format!("block {block} rows past u32")));
                    };
                    runs.push((ordinal, start, end));
                    let tally = self
                        .tally
                        .stream_rows
                        .get_mut(ordinal as usize)
                        .ok_or_else(|| {
                            invariant(format!("stream ordinal {ordinal} past the unit"))
                        })?;
                    *tally += range.len() as u64;
                }
                drop(view);
                self.charges.release_decoded(heap);
                rows += gathered.batch.num_rows() as u64;
                self.tally.overflow_rows += gathered.overflow_rows as u64;
                for c in &gathered.batch.cells().dyn_columns {
                    self.tally
                        .column_pairs
                        .note(&c.name, c.field_type.to_u8(), pair_cap);
                }
                for c in gathered.batch.run_columns() {
                    self.tally
                        .column_pairs
                        .note(c.name(), c.field_type().to_u8(), pair_cap);
                }
                let block = GatheredBlock {
                    input: input_ordinal,
                    batch: gathered.batch,
                    source_rows,
                    runs,
                };
                self.charges.held(block.heap_bytes());
                out.push(block);
                self.tally.blocks += 1;
            }
            let len = data.len() as u64;
            drop(data);
            self.charges.release_fetched(len);
        }
        if rows != catalog.record_count {
            return Err(invariant(format!(
                "input {input} gathered {rows} rows of the {} its footer holds",
                catalog.record_count
            )));
        }
        self.tally.rows += rows;
        self.tally.stages.decode_ns += lap.split();
        Ok(out)
    }

    /// Partition `blocks` by stream and push each stream's batch as one
    /// fragment, then release the group's held charges.
    fn push_group(
        &mut self,
        blocks: Vec<GatheredBlock>,
        stream_ids: &[LogStreamId],
    ) -> Result<(), SpillError> {
        let mut lap = Lap::start(&self.clock);
        let WorkerState {
            writer,
            builder,
            charges,
            tally,
            ..
        } = self;
        let writer = writer
            .as_mut()
            .ok_or_else(|| invariant("scatter spill worker has no writer".to_string()))?;
        partition_group(
            &blocks,
            stream_ids,
            builder,
            &mut |key, pieces, rows, batch| {
                let heap = batch.heap_bytes() as u64;
                charges.held(heap);
                tally.stages.partition_ns += lap.split();
                let pushed = writer.push_run_pieces(key, pieces, rows, batch);
                tally.stages.push_ns += lap.split();
                charges.release_held(heap);
                pushed?;
                let first = fragment_first_key(pieces, rows, batch.cells()).ok_or_else(|| {
                    invariant(format!(
                        "stream {} pushed a fragment of no rows",
                        key.ordinal
                    ))
                })?;
                let cost = fragment_cost(batch);
                tally.run_tally.add_fragment(batch);
                if tally
                    .fragment_costs
                    .insert((key.ordinal, first), cost)
                    .is_some()
                {
                    return Err(invariant(format!(
                        "stream {} pushed two fragments from {first:?}",
                        key.ordinal
                    )));
                }
                Ok(())
            },
        )?;
        tally.stages.partition_ns += lap.split();
        drop(blocks);
        let held = self.charges.held;
        self.charges.release_held(held);
        Ok(())
    }

    /// The extent bytes written since the last call.
    fn scratch_bytes_since_noted(&mut self) -> u64 {
        let written = self
            .writer
            .as_ref()
            .map_or(self.noted_scratch_bytes, |w| w.counters().bytes_written);
        let delta = written.saturating_sub(self.noted_scratch_bytes);
        self.noted_scratch_bytes = written;
        delta
    }
}

/// What [`partition_group`] hands each stream's fragment to.
type EmitFragment<'e> =
    dyn FnMut(StreamKey, &[Piece], &[u64], &RunLogBatch) -> Result<(), SpillError> + 'e;

/// For each stream with rows in `blocks`, in unit stream order, append the
/// stream's runs from every block, in block order, into `builder` and hand
/// the taken batch to `emit` with its piece table and source row ordinals.
/// `blocks` are in (canonical input, stored) order, so a stream's pieces come
/// out in ascending input ordinal and each piece's rows in stored order.
/// Returns the fragments emitted.
fn partition_group(
    blocks: &[GatheredBlock],
    stream_ids: &[LogStreamId],
    builder: &mut RunBatchBuilder,
    emit: &mut EmitFragment<'_>,
) -> Result<u64, SpillError> {
    let mut sources = blocks
        .iter()
        .map(|b| RunAppendSource::new(&b.batch))
        .collect::<Result<Vec<_>, _>>()?;
    let mut order: Vec<(u32, u32, u32, u32)> =
        Vec::with_capacity(blocks.iter().map(|b| b.runs.len()).sum());
    for (slot, b) in blocks.iter().enumerate() {
        let slot = u32::try_from(slot).map_err(|_| invariant(format!("block slot {slot}")))?;
        order.extend(
            b.runs
                .iter()
                .map(|&(ordinal, start, end)| (ordinal, slot, start, end)),
        );
    }
    order.sort_unstable();
    let mut pieces: Vec<Piece> = Vec::new();
    let mut source_rows: Vec<u64> = Vec::new();
    let mut fragments = 0u64;
    let mut at = 0usize;
    while let Some(&(ordinal, ..)) = order.get(at) {
        pieces.clear();
        source_rows.clear();
        while let Some(&(o, slot, start, end)) = order.get(at) {
            if o != ordinal {
                break;
            }
            let (block, source) = match (blocks.get(slot as usize), sources.get_mut(slot as usize))
            {
                (Some(b), Some(s)) => (b, s),
                _ => return Err(invariant(format!("block slot {slot} past the group"))),
            };
            let rows = start as usize..end as usize;
            builder.append_rows(source, rows.clone())?;
            source_rows.extend_from_slice(block.source_rows.get(rows).ok_or_else(|| {
                invariant(format!("run {start}..{end} past its block's source rows"))
            })?);
            match pieces.last_mut() {
                Some(p) if p.input_ordinal == block.input => p.rows += end - start,
                _ => pieces.push(Piece {
                    input_ordinal: block.input,
                    rows: end - start,
                }),
            }
            at += 1;
        }
        let batch = builder.take()?;
        let id = *stream_ids
            .get(ordinal as usize)
            .ok_or_else(|| invariant(format!("stream ordinal {ordinal} past the unit")))?;
        emit(StreamKey { ordinal, id }, &pieces, &source_rows, &batch)?;
        fragments += 1;
    }
    Ok(fragments)
}

/// The first error any worker returned; once set, every worker stops before
/// its next group.
#[derive(Default)]
struct SpillHalt {
    stopped: AtomicBool,
    first: Mutex<Option<SpillError>>,
}

impl SpillHalt {
    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    fn fail(&self, error: SpillError) {
        let mut first = self.first.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.stopped.swap(true, Ordering::AcqRel) {
            *first = Some(error);
        }
    }

    fn take(&self) -> Option<SpillError> {
        self.first
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

/// What the workers' read windows and carries measured, for
/// [`Spilled::fetch_wait_ns`], [`Spilled::read_ahead_inputs_max`],
/// [`Spilled::read_ahead_bytes_peak`] and [`Spilled::carry_inputs`].
#[derive(Debug, Default)]
struct WindowMeter {
    fetch_wait_ns: AtomicU64,
    inputs_max: AtomicUsize,
    bytes_peak: AtomicU64,
    carry_inputs: AtomicUsize,
}

/// What every worker of one spill shares.
struct SpillContext<'a> {
    store: &'a dyn ObjectStoreBackend,
    config: &'a CompactorConfig,
    catalogs: Arc<[RlogInputCatalog]>,
    plans: Arc<[InputPlan]>,
    stream_ids: Arc<[LogStreamId]>,
    groups: Vec<Range<usize>>,
    /// The index of the next group no worker has claimed.
    next: AtomicUsize,
    /// [`SpillParams::group_memory_bytes`].
    share: u64,
    /// The decode workers running.
    workers: usize,
    pair_cap: usize,
    renew_every_fetches: usize,
    renew_every_blocks: usize,
    stop: &'a LevelStop,
    halt: SpillHalt,
    meter: Arc<SpillMeter>,
    windows: WindowMeter,
    cpu: UnitCpu,
}

impl SpillContext<'_> {
    /// What a worker returns once another worker failed or the caller
    /// stopped the spill, and `None` until then.
    fn stopped(&self) -> Option<SpillError> {
        if self.halt.is_stopped() {
            return Some(invariant(
                "scatter spill worker stopped by another worker".to_string(),
            ));
        }
        if self.stop.is_stopped() {
            return Some(self.stop.halted().into());
        }
        None
    }

    fn input(&self, input: usize) -> Result<(&RlogInputCatalog, &InputPlan), SpillError> {
        match (self.catalogs.get(input), self.plans.get(input)) {
            (Some(catalog), Some(plan)) => Ok((catalog, plan)),
            _ => Err(invariant(format!("input {input} past the unit"))),
        }
    }

    /// Claim the next unclaimed group for a worker whose current group is
    /// priced at `group_estimate`, if that worker may carry the group's
    /// first input ([`admit_carry`]), the input has a row group to fetch
    /// and the group is not one of the last `workers - 1`. `None` leaves
    /// the counter as it was, so the group goes to the worker that asks for
    /// one next.
    ///
    /// The last `workers - 1` groups stay unclaimed so that a busy worker
    /// never holds a group back from another worker that has none: with as
    /// many groups as workers, each worker still takes one.
    fn claim_ahead(&self, group_estimate: u64) -> Option<Range<usize>> {
        let mut index = self.next.load(Ordering::Relaxed);
        loop {
            if index.saturating_add(self.workers) > self.groups.len() {
                return None;
            }
            let group = self.groups.get(index)?;
            let plan = self.plans.get(group.start)?;
            if plan.groups.is_empty()
                || !admit_carry(group_estimate, self.share, plan.raw, plan.estimate)
            {
                return None;
            }
            match self.next.compare_exchange_weak(
                index,
                index + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(group.clone()),
                Err(now) => index = now,
            }
        }
    }
}

/// Nanoseconds since `since` on tokio's clock, which a paused test runtime
/// steps exactly.
fn elapsed_ns(since: tokio::time::Instant) -> u64 {
    u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Run `job` on the blocking pool, as [`scratch_blocking`] does.
async fn blocking<R, F>(job: F) -> Result<R, SpillError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    Ok(scratch_blocking(move || Ok(job())).await?)
}

/// Run the CPU-bound step `job` of a spill worker. With a unit CPU budget it
/// waits for a permit first and runs under it, on the blocking pool under a
/// share permit and on the maintenance CPU pool under an idle or a
/// low-priority one; with none it runs on the blocking pool as [`blocking`]
/// runs it. Either way a panic in `job` is the
/// invariant error [`scratch_blocking`] reports. `first_held` marks the
/// steps a test's probe may hold.
async fn cpu_step<R, F>(cpu: UnitCpu, first_held: bool, job: F) -> Result<R, SpillError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let job = cpu.probed(first_held, job);
    let permit = cpu
        .permit()
        .await
        .map_err(|e| invariant(format!("scatter spill step: {e}")))?;
    match permit {
        None => blocking(job).await,
        Some(permit) => permit.run_joined(job).await.map_err(|e| {
            SpillError::Maintain(MaintainError::Invariant(format!(
                "scratch filesystem task: {e}"
            )))
        }),
    }
}

/// Spill `catalogs` (the unit's inputs, in canonical order) into extents under
/// `unit_dir`, one writer per decode worker over `ranges`, charging every
/// extent write to `allowance`; see the module docs.
///
/// `stream_ids` is the unit's stream order: the sorted union of the inputs'
/// stream ids, already checked for blob conflicts by the caller, which the
/// stream ordinals index. `ranges` must cover `0..stream_ids.len()`,
/// ascending and with no gap or overlap. `config` supplies the memory
/// tracker, the request ledger, the claim guard, the read concurrency and the
/// lease. A set `stop` stops every worker before its next group or its next
/// input's decode, whichever comes first.
#[allow(clippy::too_many_arguments)]
pub(super) async fn spill_inputs(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    catalogs: &Arc<[RlogInputCatalog]>,
    stream_ids: &[LogStreamId],
    unit_dir: &Path,
    ranges: &[Range<u32>],
    allowance: Arc<dyn ScratchAllowance>,
    params: &SpillParams,
    stop: &LevelStop,
) -> Result<Spilled, SpillError> {
    let started = tokio::time::Instant::now();
    if !ranges_cover(ranges, stream_ids.len()) {
        return Err(SpillError::Ranges {
            ranges: ranges.to_vec(),
            streams: stream_ids.len(),
        });
    }
    if let Some(input) = catalogs.iter().position(|c| c.sort_descriptor.is_some()) {
        return Err(SpillError::KeyedInput { input });
    }
    if u32::try_from(catalogs.len()).is_err() {
        return Err(invariant(format!("{} inputs past u32", catalogs.len())));
    }
    let plans = catalogs
        .iter()
        .map(|c| plan_input(c, stream_ids))
        .collect::<Result<Vec<_>, _>>()?;
    spill_planned(
        store, config, catalogs, stream_ids, unit_dir, ranges, allowance, params, stop, plans,
        started,
    )
    .await
}

/// [`spill_inputs`] from its inputs' plans on: `plans` is parallel to
/// `catalogs`, which the caller checked, and `started` is when the spill
/// began.
#[allow(clippy::too_many_arguments)]
async fn spill_planned(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    catalogs: &Arc<[RlogInputCatalog]>,
    stream_ids: &[LogStreamId],
    unit_dir: &Path,
    ranges: &[Range<u32>],
    allowance: Arc<dyn ScratchAllowance>,
    params: &SpillParams,
    stop: &LevelStop,
    plans: Vec<InputPlan>,
    started: tokio::time::Instant,
) -> Result<Spilled, SpillError> {
    let estimates: Vec<u64> = plans.iter().map(|p| p.estimate).collect();
    // Room for a carry beside any group: no input fetches more than this.
    let largest_raw = plans.iter().map(|p| p.raw).max().unwrap_or(0);
    let groups = plan_groups(
        &estimates,
        params.group_memory_bytes.saturating_sub(largest_raw),
    );
    let workers = params.decode_workers.max(1).min(groups.len());
    let mut largest_group = 0u64;
    let mut largest_block = 0u64;
    for (catalog, plan) in catalogs.iter().zip(&plans) {
        for (loc, blocks) in &plan.groups {
            largest_group = largest_group.max(loc.byte_len());
            for &block in blocks {
                largest_block = largest_block.max(pass_block_cost(&catalog.pricing, block)?);
            }
        }
    }
    let (renew_every_fetches, renew_every_blocks) =
        lease_renewal_spacing(config, largest_group, largest_block);

    let meter = Arc::new(SpillMeter::default());
    let writers = {
        let unit_dir = unit_dir.to_path_buf();
        let ranges = ranges.to_vec();
        let extent = params.extent.clone();
        let unit_scratch = params.unit_scratch.clone();
        blocking(move || {
            (0..workers)
                .map(|_| {
                    ExtentWriter::create(
                        &unit_dir,
                        ranges.clone(),
                        extent.clone(),
                        Arc::clone(&allowance),
                    )
                    .map(|writer| writer.for_unit(unit_scratch.clone()))
                })
                .collect::<Result<Vec<_>, ExtentError>>()
        })
        .await??
    };
    let states: Vec<WorkerState> = writers
        .into_iter()
        .map(|writer| WorkerState {
            writer: Some(writer),
            builder: RunBatchBuilder::with_set_cap(params.runs.set_cap),
            gather: params.runs,
            charges: SpillCharges::new(config.merge_memory_tracker.clone(), Arc::clone(&meter)),
            clock: params.clock.clone(),
            tally: WorkerTally {
                stream_rows: vec![0; stream_ids.len()],
                rows: 0,
                overflow_rows: 0,
                column_pairs: ColumnPairs::default(),
                fetches: 0,
                blocks: 0,
                fragment_costs: FragmentCosts::new(),
                run_tally: RunTally::default(),
                stages: StageTimes::default(),
            },
            noted_scratch_bytes: 0,
        })
        .collect();
    let group_count = groups.len();
    let ctx = SpillContext {
        store,
        config,
        catalogs: Arc::clone(catalogs),
        plans: plans.into(),
        stream_ids: Arc::from(stream_ids),
        groups,
        next: AtomicUsize::new(0),
        share: params.group_memory_bytes,
        workers,
        pair_cap: params.column_pair_cap,
        renew_every_fetches,
        renew_every_blocks,
        stop,
        halt: SpillHalt::default(),
        meter: Arc::clone(&meter),
        windows: WindowMeter::default(),
        cpu: params.cpu.clone(),
    };
    let done = futures::future::join_all(states.into_iter().map(|s| spill_worker(&ctx, s))).await;
    let finished: Vec<(ExtentReader, WorkerTally)> = done.into_iter().flatten().collect();
    if let Some(e) = ctx.halt.take() {
        if let Err(drop_error) = blocking(move || drop(finished)).await {
            tracing::warn!(error = %drop_error, "scatter spill reader drop failed");
        }
        return Err(e);
    }
    if finished.len() != workers {
        return Err(invariant(format!(
            "{} of {workers} spill workers finished",
            finished.len()
        )));
    }

    let mut stream_rows = vec![0u64; stream_ids.len()];
    let mut pairs = ColumnPairs::default();
    let mut spilled = Spilled {
        readers: Vec::with_capacity(workers),
        stream_rows: Vec::new(),
        rows: 0,
        overflow_rows: 0,
        column_pairs: 0,
        column_pairs_capped: false,
        peak_tracked_bytes: meter.peak.load(Ordering::Relaxed),
        counters: ExtentCounters::default(),
        groups: group_count,
        workers,
        fetches: 0,
        blocks: 0,
        fragment_costs: FragmentCosts::new(),
        run_tally: RunTally::default(),
        spill_wall_ns: 0,
        fetch_wait_ns: ctx.windows.fetch_wait_ns.load(Ordering::Relaxed),
        decode_ns_sum: 0,
        partition_ns_sum: 0,
        push_ns_sum: 0,
        read_ahead_inputs_max: ctx.windows.inputs_max.load(Ordering::Relaxed),
        read_ahead_bytes_peak: ctx.windows.bytes_peak.load(Ordering::Relaxed),
        carry_inputs: ctx.windows.carry_inputs.load(Ordering::Relaxed),
    };
    let mut costs_recorded = 0usize;
    for (reader, tally) in finished {
        for (sum, n) in stream_rows.iter_mut().zip(&tally.stream_rows) {
            *sum += n;
        }
        spilled.rows += tally.rows;
        spilled.overflow_rows += tally.overflow_rows;
        spilled.fetches += tally.fetches;
        spilled.blocks += tally.blocks;
        pairs.absorb(&tally.column_pairs, params.column_pair_cap);
        costs_recorded += tally.fragment_costs.len();
        spilled.fragment_costs.extend(tally.fragment_costs);
        spilled.run_tally.absorb(&tally.run_tally);
        spilled.decode_ns_sum += tally.stages.decode_ns;
        spilled.partition_ns_sum += tally.stages.partition_ns;
        spilled.push_ns_sum += tally.stages.push_ns;
        add_counters(&mut spilled.counters, &reader.counters());
        spilled.readers.push(reader);
    }
    if spilled.fragment_costs.len() != costs_recorded
        || costs_recorded as u64 != spilled.counters.fragments_written
    {
        return Err(invariant(format!(
            "spill recorded {costs_recorded} fragment costs under {} keys for {} fragments",
            spilled.fragment_costs.len(),
            spilled.counters.fragments_written
        )));
    }
    let footer_rows = catalogs.iter().map(|c| c.record_count).sum::<u64>();
    if spilled.rows != footer_rows || stream_rows.iter().sum::<u64>() != footer_rows {
        return Err(invariant(format!(
            "spilled {} rows of the {footer_rows} the inputs' footers hold",
            spilled.rows
        )));
    }
    spilled.stream_rows = stream_rows;
    spilled.column_pairs = pairs.count;
    spilled.column_pairs_capped = pairs.capped;
    spilled.spill_wall_ns = elapsed_ns(started);
    tracing::info!(
        inputs = catalogs.len(),
        streams = stream_ids.len(),
        groups = spilled.groups,
        workers,
        rows = spilled.rows,
        fragments = spilled.counters.fragments_written,
        scratch_bytes = spilled.counters.bytes_written,
        peak_tracked_bytes = spilled.peak_tracked_bytes,
        overflow_rows = spilled.overflow_rows,
        column_pairs = spilled.column_pairs,
        run_form_cells = spilled.run_tally.run_form_cells,
        cell_form_cells = spilled.run_tally.cell_form_cells,
        runs = spilled.run_tally.runs,
        run_sets = spilled.run_tally.sets,
        spill_wall_ns = spilled.spill_wall_ns,
        fetch_wait_ns = spilled.fetch_wait_ns,
        decode_ns_sum = spilled.decode_ns_sum,
        partition_ns_sum = spilled.partition_ns_sum,
        push_ns_sum = spilled.push_ns_sum,
        read_ahead_inputs_max = spilled.read_ahead_inputs_max,
        read_ahead_bytes_peak = spilled.read_ahead_bytes_peak,
        spill_carry_inputs = spilled.carry_inputs,
        "scatter spill wrote the unit's rows to scratch"
    );
    Ok(spilled)
}

/// `into += from`, field by field. The writers' peaks are summed too, and
/// they need not fall at the same moment, so a summed `peak_live_bytes` or
/// `peak_allocated_bytes` is an upper bound on the writers' joint peak.
pub(super) fn add_counters(into: &mut ExtentCounters, from: &ExtentCounters) {
    into.fragments_written += from.fragments_written;
    into.pieces_written += from.pieces_written;
    into.rows_written += from.rows_written;
    into.payload_bytes += from.payload_bytes;
    into.write_calls += from.write_calls;
    into.bytes_written += from.bytes_written;
    into.directory_spills += from.directory_spills;
    into.fragments_read += from.fragments_read;
    into.pieces_read += from.pieces_read;
    into.rows_read += from.rows_read;
    into.read_calls += from.read_calls;
    into.bytes_read += from.bytes_read;
    into.live_bytes += from.live_bytes;
    into.peak_live_bytes += from.peak_live_bytes;
    into.allocated_bytes += from.allocated_bytes;
    into.peak_allocated_bytes += from.peak_allocated_bytes;
    into.punch_calls += from.punch_calls;
    into.punch_bytes += from.punch_bytes;
}

/// One worker: its groups, then its writer finished into a reader. On an
/// error the worker's writer is dropped on the blocking pool, which removes
/// its subdirectory, and the error goes to the spill's halt.
async fn spill_worker(
    ctx: &SpillContext<'_>,
    state: WorkerState,
) -> Option<(ExtentReader, WorkerTally)> {
    let mut slot = Some(state);
    let result = worker_groups(ctx, &mut slot).await;
    let result: Result<(), SpillError> = match (result, slot.take()) {
        (Ok(()), Some(mut state)) => {
            let writer = state.writer.take();
            let clock = state.clock.clone();
            let finish = blocking(move || {
                let mut lap = Lap::start(&clock);
                let finished = writer.map(ExtentWriter::finish);
                (finished, lap.split())
            });
            match finish.await {
                Ok((Some(Ok(reader)), finish_ns)) => {
                    state.tally.stages.push_ns += finish_ns;
                    if let Some(l) = &ctx.config.request_ledger {
                        let written = reader.counters().bytes_written;
                        l.record_scratch_write(written.saturating_sub(state.noted_scratch_bytes));
                    }
                    return Some((reader, state.tally));
                }
                Ok((Some(Err(e)), _)) => Err(e.into()),
                Ok((None, _)) => Err(invariant("scatter spill worker has no writer".to_string())),
                Err(e) => Err(e),
            }
        }
        (Ok(()), None) => Err(invariant("scatter spill worker lost its state".to_string())),
        (Err(e), state) => {
            if let Some(state) = state
                && let Err(drop_error) = blocking(move || drop(state)).await
            {
                tracing::warn!(error = %drop_error, "scatter spill writer drop failed");
            }
            Err(e)
        }
    };
    if let Err(e) = result {
        ctx.halt.fail(e);
    }
    None
}

/// Take groups until none is left, the spill halts or the caller stops it.
/// `slot` holds the worker's state except while a blocking job has it.
///
/// A group comes from the worker's [`Carry`] when it claimed one ahead, and
/// from the shared counter otherwise. The carry's GETs are polled beside
/// the group's push, which the worker is otherwise parked on. Any return
/// with an error drops the carry, which drops its GETs and releases its
/// charges.
async fn worker_groups<'f>(
    ctx: &'f SpillContext<'_>,
    slot: &mut Option<WorkerState>,
) -> Result<(), SpillError> {
    let mut fetch_renewal = RenewalSpacing::new(ctx.renew_every_fetches);
    let mut block_renewal = RenewalSpacing::new(ctx.renew_every_blocks);
    let lost = || invariant("scatter spill worker lost its state".to_string());
    let mut carry: Option<Carry<'f>> = None;
    loop {
        if let Some(stopped) = ctx.stopped() {
            return Err(stopped);
        }
        let window = match carry.take() {
            Some(ahead) => ReadWindow::seeded(ctx, ahead)?,
            None => {
                let index = ctx.next.fetch_add(1, Ordering::Relaxed);
                let Some(group) = ctx.groups.get(index).cloned() else {
                    return Ok(());
                };
                ReadWindow::new(ctx, group)?
            }
        };
        let blocks = read_group(
            ctx,
            slot,
            window,
            &mut carry,
            &mut fetch_renewal,
            &mut block_renewal,
        )
        .await?;
        let mut state = slot.take().ok_or_else(lost)?;
        let stream_ids = Arc::clone(&ctx.stream_ids);
        let mut push = std::pin::pin!(cpu_step(ctx.cpu.clone(), false, move || {
            let pushed = state.push_group(blocks, &stream_ids);
            (state, pushed)
        }));
        // A carry GET that fails is kept until the push returns the state.
        let mut carry_failed: Option<SpillError> = None;
        let joined = poll_fn(|cx| {
            if let Some(ahead) = carry.as_mut()
                && let Err(e) = ahead.poll_landings(cx)
            {
                carry = None;
                carry_failed = Some(e);
            }
            push.as_mut().poll(cx)
        })
        .await;
        let (mut state, pushed) = joined?;
        let written = state.scratch_bytes_since_noted();
        *slot = Some(state);
        if let Some(l) = &ctx.config.request_ledger {
            l.record_scratch_write(written);
        }
        pushed?;
        if let Some(e) = carry_failed {
            return Err(e);
        }
        crate::claim_guard::checkpoint(
            ctx.config,
            ctx.store,
            crate::claim_guard::Checkpoint::MergeLoop,
        )
        .await?;
    }
}

/// One input's decode off the worker's task: the worker's state handed back,
/// with the input's gathered blocks.
type Decoded = (WorkerState, Result<Vec<GatheredBlock>, SpillError>);

/// A [`Decoded`] in progress.
type DecodeJob = Pin<Box<dyn Future<Output = Result<Decoded, SpillError>> + Send>>;

/// What a worker waiting inside a group woke for.
enum GroupEvent {
    /// A row group landed and no decode finished.
    Landed,
    /// The decode finished.
    Decoded(Box<Result<Decoded, SpillError>>),
    /// A GET failed.
    Failed(SpillError),
}

/// Fetch and decode the inputs of `window`'s group, in canonical order, and
/// return their gathered blocks in that order. While one input decodes off
/// the worker's task the worker keeps the GETs of the group's next inputs
/// in flight through the [`ReadWindow`], and once those are all issued it
/// claims the next group and fetches its first input into `carry`.
///
/// On any error the window and the carry are dropped first, which drops
/// their GETs in flight and the row groups they hold and releases their
/// charges, and then a decode still running is waited for, so `slot` holds
/// the worker's state again when this returns.
async fn read_group<'f>(
    ctx: &'f SpillContext<'_>,
    slot: &mut Option<WorkerState>,
    mut window: ReadWindow<'f>,
    carry: &mut Option<Carry<'f>>,
    fetch_renewal: &mut RenewalSpacing,
    block_renewal: &mut RenewalSpacing,
) -> Result<Vec<GatheredBlock>, SpillError> {
    let mut decode: Option<DecodeJob> = None;
    let mut blocks: Vec<GatheredBlock> = Vec::new();
    let read = drive_group(
        ctx,
        slot,
        &mut window,
        carry,
        &mut decode,
        &mut blocks,
        fetch_renewal,
        block_renewal,
    )
    .await;
    drop(window);
    if read.is_err() {
        *carry = None;
    }
    if let Some(job) = decode.take()
        && let Ok((state, _)) = job.await
    {
        *slot = Some(state);
    }
    read.map(|()| blocks)
}

/// [`read_group`]'s loop. The decode's join handle, the window's GETs and
/// the carry's are polled together in one `poll_fn`: a GET issued ahead
/// advances only when something polls it, and the worker is otherwise
/// parked on the decode. `decode` is `None` whenever no decode is running,
/// so the caller can tell whether one is left to wait for.
#[allow(clippy::too_many_arguments)]
async fn drive_group<'f>(
    ctx: &'f SpillContext<'_>,
    slot: &mut Option<WorkerState>,
    window: &mut ReadWindow<'f>,
    carry: &mut Option<Carry<'f>>,
    decode: &mut Option<DecodeJob>,
    blocks: &mut Vec<GatheredBlock>,
    fetch_renewal: &mut RenewalSpacing,
    block_renewal: &mut RenewalSpacing,
) -> Result<(), SpillError> {
    let lost = || invariant("scatter spill worker lost its state".to_string());
    let mut left = window.left();
    while left > 0 {
        let stopped = ctx.stopped();
        match stopped {
            Some(stopped) if decode.is_none() => return Err(stopped),
            // A decode is still running: issue nothing more and wait for it.
            Some(_) => {}
            None => {
                window.issue(ctx, decode.is_some())?;
                window.carry_ahead(ctx, carry)?;
            }
        }
        if decode.is_none() {
            if let Some((input, fetched, charged)) = window.take_landed() {
                let mut state = slot.take().ok_or_else(lost)?;
                window.charges.hand_fetched(&mut state.charges, charged);
                state.tally.fetches += fetched.len() as u64;
                let catalogs = Arc::clone(&ctx.catalogs);
                let plans = Arc::clone(&ctx.plans);
                let pair_cap = ctx.pair_cap;
                *decode = Some(Box::pin(cpu_step(ctx.cpu.clone(), true, move || {
                    let decoded = match (catalogs.get(input), plans.get(input)) {
                        (Some(catalog), Some(plan)) => {
                            state.decode_input(catalog, plan, input, fetched, pair_cap)
                        }
                        _ => Err(invariant(format!("input {input} past the unit"))),
                    };
                    (state, decoded)
                })));
                continue;
            }
            if window.in_flight == 0 {
                return Err(invariant(format!(
                    "scatter spill worker has {left} inputs of its group left and no GET in flight"
                )));
            }
        }
        window.note(ctx, decode.is_some(), carry.as_ref());
        let waiting = decode.is_none().then(tokio::time::Instant::now);
        let event = poll_fn(|cx| {
            // The group's own GETs first, in the order they were issued.
            let landed = window.poll_landings(cx).and_then(|landed| {
                let carried = carry.as_mut().map_or(Ok(0), |a| a.poll_landings(cx))?;
                Ok(landed + carried)
            });
            let landed = match landed {
                Ok(landed) => landed,
                Err(e) => return Poll::Ready(GroupEvent::Failed(e)),
            };
            if let Some(job) = decode.as_mut()
                && let Poll::Ready(done) = job.as_mut().poll(cx)
            {
                *decode = None;
                return Poll::Ready(GroupEvent::Decoded(Box::new(done)));
            }
            if landed > 0 {
                Poll::Ready(GroupEvent::Landed)
            } else {
                Poll::Pending
            }
        })
        .await;
        if let Some(since) = waiting {
            ctx.windows
                .fetch_wait_ns
                .fetch_add(elapsed_ns(since), Ordering::Relaxed);
        }
        // The state goes back into `slot` before anything below can fail.
        let decoded = match event {
            GroupEvent::Landed => None,
            GroupEvent::Failed(e) => return Err(e),
            GroupEvent::Decoded(done) => {
                let (state, decoded) = (*done)?;
                *slot = Some(state);
                Some(decoded?)
            }
        };
        let carried = carry.as_mut().map_or(0, Carry::take_landings);
        for _ in 0..window.take_landings() + carried {
            fetch_renewal.tick(ctx.config, ctx.store).await?;
        }
        if let Some(decoded) = decoded {
            for _ in 0..decoded.len() {
                block_renewal.tick(ctx.config, ctx.store).await?;
            }
            blocks.extend(decoded);
            left -= 1;
        }
    }
    Ok(())
}

/// One row group GET, boxed so a window can hold GETs of several inputs.
type GroupFetch<'f> = Pin<Box<dyn Future<Output = Result<Bytes, MaintainError>> + Send + 'f>>;

/// One planned row group of an input in a [`ReadWindow`] or a [`Carry`].
enum GroupSlot<'f> {
    /// Not issued: the worker's GETs in flight were at the cap.
    Queued,
    /// In flight, with the bytes its location asks for.
    InFlight(u64, GroupFetch<'f>),
    Landed(Bytes),
}

/// One input of a [`ReadWindow`], or the one a [`Carry`] holds.
struct WindowInput<'f> {
    /// The input's index in canonical order.
    input: usize,
    /// Parallel to the input's planned row groups.
    slots: Vec<GroupSlot<'f>>,
    /// The row groups issued, a prefix of `slots`.
    issued: usize,
    /// The row groups not landed yet, issued or not.
    missing: usize,
    /// The fetched bytes charged for it: [`InputPlan::raw`] when it was
    /// admitted, each row group's share replaced by what landed.
    charged: u64,
    /// [`InputPlan::estimate`].
    estimate: u64,
}

impl<'f> WindowInput<'f> {
    /// `input` as admitted, no GET issued. The caller charges `plan.raw`.
    fn admitted(input: usize, plan: &InputPlan) -> Self {
        WindowInput {
            input,
            slots: plan.groups.iter().map(|_| GroupSlot::Queued).collect(),
            issued: 0,
            missing: plan.groups.len(),
            charged: plan.raw,
            estimate: plan.estimate,
        }
    }

    fn all_issued(&self) -> bool {
        self.issued >= self.slots.len()
    }

    /// Issue the GET of the next row group not issued. The caller counts it
    /// in flight.
    fn issue_next(&mut self, ctx: &'f SpillContext<'_>) -> Result<(), SpillError> {
        let (catalog, plan) = ctx.input(self.input)?;
        let (Some((loc, _)), Some(slot)) = (
            plan.groups.get(self.issued),
            self.slots.get_mut(self.issued),
        ) else {
            return Err(invariant(format!(
                "input {} row group {} past its plan",
                self.input, self.issued
            )));
        };
        *slot = GroupSlot::InFlight(
            loc.byte_len(),
            Box::pin(fetch_block(
                ctx.store,
                &catalog.object_key,
                loc,
                ctx.config.request_ledger.as_ref(),
            )),
        );
        self.issued += 1;
        Ok(())
    }

    /// Poll the input's GETs in flight, in the order issued, and keep what
    /// landed, each taken off `in_flight` and its charge in `charges` set to
    /// the landed length. Returns the row groups that landed in this call,
    /// or the first GET error.
    fn poll_landings(
        &mut self,
        cx: &mut Context<'_>,
        charges: &mut SpillCharges,
        in_flight: &mut usize,
    ) -> Result<usize, SpillError> {
        let mut landed = 0usize;
        if self.missing == 0 {
            return Ok(landed);
        }
        let issued = self.issued;
        for slot in self.slots.iter_mut().take(issued) {
            let GroupSlot::InFlight(asked, fetch) = slot else {
                continue;
            };
            let Poll::Ready(got) = fetch.as_mut().poll(cx) else {
                continue;
            };
            let asked = *asked;
            *in_flight -= 1;
            let data = match got {
                Ok(data) => data,
                Err(e) => {
                    *slot = GroupSlot::Queued;
                    return Err(e.into());
                }
            };
            let len = data.len() as u64;
            if len > asked {
                charges.fetched(len - asked);
            } else {
                charges.release_fetched(asked - len);
            }
            self.charged = self.charged.saturating_sub(asked).saturating_add(len);
            *slot = GroupSlot::Landed(data);
            self.missing -= 1;
            landed += 1;
        }
        Ok(landed)
    }
}

/// The first input of the group a worker claimed ahead, admitted while the
/// worker still holds the group before it, with its row group GETs.
///
/// A worker admits it once its [`ReadWindow`] has issued every GET of its
/// group, a GET is free under `input_read_concurrency` and
/// [`SpillContext::claim_ahead`] hands it a group. The carry's GETs count
/// against that cap with the window's. Its fetched bytes are charged when
/// it is admitted and set right as each row group lands. The next
/// [`ReadWindow`] takes it over as its first input
/// ([`ReadWindow::seeded`]); dropping it instead drops its GETs and its
/// landed row groups and releases what it has charged.
struct Carry<'f> {
    /// The group claimed, whose first input `held` is.
    group: Range<usize>,
    held: WindowInput<'f>,
    /// GETs issued and not landed.
    in_flight: usize,
    /// Row groups landed since [`Self::take_landings`] was last called.
    landings: usize,
    charges: SpillCharges,
}

impl<'f> Carry<'f> {
    /// The carry of `group`'s first input, charged and with no GET issued.
    fn admit(ctx: &'f SpillContext<'_>, group: Range<usize>) -> Result<Self, SpillError> {
        let (_, plan) = ctx.input(group.start)?;
        let mut charges = SpillCharges::new(
            ctx.config.merge_memory_tracker.clone(),
            Arc::clone(&ctx.meter),
        );
        charges.fetched(plan.raw);
        Ok(Carry {
            held: WindowInput::admitted(group.start, plan),
            group,
            in_flight: 0,
            landings: 0,
            charges,
        })
    }

    /// Issue the input's GETs, in planned order, while the worker has fewer
    /// than `input_read_concurrency` in flight: these and the `others` its
    /// window has.
    fn issue(&mut self, ctx: &'f SpillContext<'_>, others: usize) -> Result<(), SpillError> {
        let cap = ctx.config.input_read_concurrency.max(1);
        while !self.held.all_issued() && others.saturating_add(self.in_flight) < cap {
            self.held.issue_next(ctx)?;
            self.in_flight += 1;
        }
        Ok(())
    }

    /// Poll the GETs in flight and keep what landed. Returns the row groups
    /// that landed in this call, or the first GET error, after which the
    /// carry is only fit to be dropped.
    fn poll_landings(&mut self, cx: &mut Context<'_>) -> Result<usize, SpillError> {
        if self.in_flight == 0 {
            return Ok(0);
        }
        let landed = self
            .held
            .poll_landings(cx, &mut self.charges, &mut self.in_flight)?;
        self.landings += landed;
        Ok(landed)
    }

    /// The row groups landed since the last call, for the claim renewal
    /// spacing.
    fn take_landings(&mut self) -> usize {
        std::mem::take(&mut self.landings)
    }
}

/// One worker's reads of one group: the inputs it has admitted and not yet
/// handed to a decode, in canonical order, with their row group GETs.
///
/// The front input is the worker's *current* input while no decode runs:
/// the one it waits for, which is admitted unconditionally, since the
/// worker has nothing else to do. Every other input in the window is
/// *ahead*, and so is the front one while a decode runs. An input is
/// admitted ahead only under [`admit_ahead`], which holds the bytes
/// fetched ahead to the group price of the inputs they belong to, a price
/// the group plan already counts. A window does not reach past its group.
///
/// At most `input_read_concurrency` GETs are in flight for the whole
/// window, the current input's included. GETs are issued in (canonical
/// input, planned row group) order, and an input is admitted only once the
/// one before it has every row group issued. Once the group's last GET is
/// issued the window issues nothing more, and the GETs the cap leaves free
/// go to the worker's [`Carry`] ([`Self::carry_ahead`]).
///
/// An input's fetched bytes are charged when it is admitted and set right
/// as each row group lands. Dropping the window drops its GETs and its
/// landed row groups and releases what it still has charged.
struct ReadWindow<'f> {
    inputs: VecDeque<WindowInput<'f>>,
    /// The next input of the group to admit.
    next: usize,
    /// The group's end.
    end: usize,
    /// The group's inputs' [`InputPlan::estimate`], summed.
    group_estimate: u64,
    /// GETs issued and not landed.
    in_flight: usize,
    /// `charged` and `estimate` summed over `inputs`.
    raw: u64,
    estimate: u64,
    /// Row groups landed since [`Self::take_landings`] was last called.
    landings: usize,
    charges: SpillCharges,
}

impl<'f> ReadWindow<'f> {
    fn new(ctx: &SpillContext<'_>, group: Range<usize>) -> Result<Self, SpillError> {
        let end = group.end.max(group.start);
        let plans = ctx
            .plans
            .get(group.start..end)
            .ok_or_else(|| invariant(format!("group {group:?} past the unit")))?;
        Ok(ReadWindow {
            inputs: VecDeque::new(),
            next: group.start,
            end,
            group_estimate: plans
                .iter()
                .fold(0u64, |a, plan| a.saturating_add(plan.estimate)),
            in_flight: 0,
            raw: 0,
            estimate: 0,
            landings: 0,
            charges: SpillCharges::new(
                ctx.config.merge_memory_tracker.clone(),
                Arc::clone(&ctx.meter),
            ),
        })
    }

    /// The window of the group `carry` claimed, with the carried input as
    /// its first: admitted, its GETs issued so far still in flight or
    /// landed, and its charge moved to the window.
    fn seeded(ctx: &SpillContext<'_>, carry: Carry<'f>) -> Result<Self, SpillError> {
        let Carry {
            group,
            held,
            in_flight,
            landings,
            mut charges,
        } = carry;
        let mut window = Self::new(ctx, group)?;
        let charged = charges.fetched;
        charges.hand_fetched(&mut window.charges, charged);
        window.next += 1;
        window.in_flight = in_flight;
        window.landings = landings;
        window.raw = held.charged;
        window.estimate = held.estimate;
        window.inputs.push_back(held);
        Ok(window)
    }

    /// The group's inputs not yet handed to a decode.
    fn left(&self) -> usize {
        self.inputs.len() + (self.end - self.next)
    }

    /// Whether every GET of the group has been issued.
    fn all_issued(&self) -> bool {
        self.next >= self.end && self.inputs.back().is_none_or(WindowInput::all_issued)
    }

    /// Once every GET of the group is issued: claim the next group and
    /// admit its first input into `carry`, if the worker holds no carry, a
    /// GET is free under the cap and [`SpillContext::claim_ahead`] allows
    /// it; then issue the carry's GETs the cap leaves free. The caller has
    /// checked that the worker is not stopped.
    fn carry_ahead(
        &self,
        ctx: &'f SpillContext<'_>,
        carry: &mut Option<Carry<'f>>,
    ) -> Result<(), SpillError> {
        if !self.all_issued() {
            return Ok(());
        }
        if carry.is_none()
            && self.in_flight < ctx.config.input_read_concurrency.max(1)
            && let Some(group) = ctx.claim_ahead(self.group_estimate)
        {
            *carry = Some(Carry::admit(ctx, group)?);
            ctx.windows.carry_inputs.fetch_add(1, Ordering::Relaxed);
        }
        match carry.as_mut() {
            Some(ahead) => ahead.issue(ctx, self.in_flight),
            None => Ok(()),
        }
    }

    /// The inputs ahead, their charged bytes and their estimates, with a
    /// decode running or not.
    fn ahead(&self, decoding: bool) -> (usize, u64, u64) {
        match self.inputs.front() {
            Some(current) if !decoding => (
                self.inputs.len() - 1,
                self.raw.saturating_sub(current.charged),
                self.estimate.saturating_sub(current.estimate),
            ),
            _ => (self.inputs.len(), self.raw, self.estimate),
        }
    }

    /// Record what is ahead on the spill's window meter: the window's
    /// inputs ahead and the worker's carry.
    fn note(&self, ctx: &SpillContext<'_>, decoding: bool, carry: Option<&Carry<'_>>) {
        let (mut inputs, mut raw, _) = self.ahead(decoding);
        if let Some(ahead) = carry {
            inputs += 1;
            raw = raw.saturating_add(ahead.held.charged);
        }
        ctx.windows.inputs_max.fetch_max(inputs, Ordering::Relaxed);
        ctx.windows.bytes_peak.fetch_max(raw, Ordering::Relaxed);
    }

    /// Issue every GET the cap allows and admit every input the cap and
    /// [`admit_ahead`] allow, in order, stopping at the first that has to
    /// wait.
    fn issue(&mut self, ctx: &'f SpillContext<'_>, decoding: bool) -> Result<(), SpillError> {
        let cap = ctx.config.input_read_concurrency.max(1);
        loop {
            if let Some(last) = self.inputs.back_mut()
                && !last.all_issued()
            {
                if self.in_flight >= cap {
                    return Ok(());
                }
                last.issue_next(ctx)?;
                self.in_flight += 1;
                continue;
            }
            if self.next >= self.end {
                return Ok(());
            }
            let input = self.next;
            let (_, plan) = ctx.input(input)?;
            let current = self.inputs.is_empty() && !decoding;
            if !current {
                let (_, ahead_raw, ahead_estimate) = self.ahead(decoding);
                let get_free = self.in_flight < cap || plan.groups.is_empty();
                if !get_free || !admit_ahead(ahead_raw, ahead_estimate, plan.raw, plan.estimate) {
                    return Ok(());
                }
            }
            self.charges.fetched(plan.raw);
            self.raw = self.raw.saturating_add(plan.raw);
            self.estimate = self.estimate.saturating_add(plan.estimate);
            self.inputs.push_back(WindowInput::admitted(input, plan));
            self.next += 1;
        }
    }

    /// Poll every GET in flight, in the order issued, and keep what landed.
    /// Returns the row groups that landed in this call, or the first GET
    /// error, after which the window is only fit to be dropped.
    fn poll_landings(&mut self, cx: &mut Context<'_>) -> Result<usize, SpillError> {
        let mut landed = 0usize;
        for held in self.inputs.iter_mut() {
            if self.in_flight == 0 {
                break;
            }
            let before = held.charged;
            let polled = held.poll_landings(cx, &mut self.charges, &mut self.in_flight);
            self.raw = self.raw.saturating_sub(before).saturating_add(held.charged);
            landed += polled?;
        }
        self.landings += landed;
        Ok(landed)
    }

    /// The row groups landed since the last call, for the claim renewal
    /// spacing.
    fn take_landings(&mut self) -> usize {
        std::mem::take(&mut self.landings)
    }

    /// The front input, once every row group of it has landed: its index,
    /// its row groups in planned order and the bytes charged for it, which
    /// stay charged to the window until [`SpillCharges::hand_fetched`]
    /// moves them.
    fn take_landed(&mut self) -> Option<(usize, Vec<Bytes>, u64)> {
        if self.inputs.front()?.missing > 0 {
            return None;
        }
        let head = self.inputs.pop_front()?;
        self.raw = self.raw.saturating_sub(head.charged);
        self.estimate = self.estimate.saturating_sub(head.estimate);
        let fetched = head
            .slots
            .into_iter()
            .filter_map(|slot| match slot {
                GroupSlot::Landed(data) => Some(data),
                _ => None,
            })
            .collect();
        Some((head.input, fetched, head.charged))
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::single_range_in_vec_init
)]
mod tests {
    use std::collections::{BTreeSet, HashMap};
    use std::sync::Mutex;
    use std::sync::atomic::AtomicU64;

    use async_trait::async_trait;
    use proptest::prelude::*;
    use ravel_logseg::{
        AttrValue, ColumnarLogBatch, FieldType, LogRecord, ObjectIdentity, Predicate, RlogConfig,
        RlogReader, RlogWriter, stream_attrs_bytes,
    };
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{
        Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
        PageToken, PutOptions, PutOutcome, StoreError, list_all,
    };
    use ravel_types::logstream::{canonical_attr_bytes, log_stream_id};

    use super::super::{
        SCRATCH_UNIT_PREFIX, ScratchReservation, ScratchUnit, load_catalog_from_object,
        scratch_reserved,
    };
    use super::*;
    use crate::request_ledger::{RequestLedger, RequestPhase};
    use crate::rlog_scratch_extent::ByteAllowance;
    use crate::unit_cpu::probe::StepProbe;

    const T0: i64 = 1_700_000_000_000_000_000;

    /// A [`MemoryStore`] counting every ranged GET per `(key, start, end)`,
    /// each of which takes `delay` on tokio's clock when one is set, and
    /// the most ranged GETs it had in flight at once.
    #[derive(Default)]
    struct CountingStore {
        inner: MemoryStore,
        ranged: Mutex<HashMap<(String, u64, u64), u64>>,
        delay: Mutex<std::time::Duration>,
        /// Ranged GETs whose delay ran to its end.
        delayed: AtomicU64,
        flying: AtomicUsize,
        flying_max: AtomicUsize,
    }

    impl CountingStore {
        fn reset(&self) {
            self.ranged.lock().expect("lock").clear();
            self.flying_max.store(0, Ordering::Relaxed);
        }

        fn set_delay(&self, delay: std::time::Duration) {
            *self.delay.lock().expect("lock") = delay;
        }

        fn flying_max(&self) -> usize {
            self.flying_max.load(Ordering::Relaxed)
        }

        fn ranged(&self) -> HashMap<(String, u64, u64), u64> {
            self.ranged.lock().expect("lock").clone()
        }
    }

    #[async_trait]
    impl ObjectStoreBackend for CountingStore {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> std::result::Result<PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(
            &self,
            key: &str,
            range: GetRange,
        ) -> std::result::Result<GetOutcome, StoreError> {
            if let GetRange::Range(s, e) = &range {
                *self
                    .ranged
                    .lock()
                    .expect("lock")
                    .entry((key.to_string(), *s, *e))
                    .or_default() += 1;
                let delay = *self.delay.lock().expect("lock");
                if !delay.is_zero() {
                    let flying = self.flying.fetch_add(1, Ordering::Relaxed) + 1;
                    self.flying_max.fetch_max(flying, Ordering::Relaxed);
                    tokio::time::sleep(delay).await;
                    self.delayed.fetch_add(1, Ordering::Relaxed);
                    self.flying.fetch_sub(1, Ordering::Relaxed);
                }
            }
            self.inner.get(key, range).await
        }

        async fn put_multipart<'a>(
            &'a self,
            key: &str,
        ) -> std::result::Result<Box<dyn MultipartUpload + 'a>, StoreError> {
            self.inner.put_multipart(key).await
        }

        async fn head(&self, key: &str) -> std::result::Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> std::result::Result<ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> std::result::Result<DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> std::result::Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }
    }

    fn stream_ident(n: u32) -> (LogStreamId, Vec<u8>) {
        let res = vec![(
            "service.name".to_string(),
            AttrValue::Str(format!("svc{n}")),
        )];
        (
            log_stream_id(&res, "scope", "1", &[]),
            stream_attrs_bytes(&res, "scope", "1", &[]),
        )
    }

    /// The mixed attribute shape of the scratch extent tests: strings of
    /// varying length, a low-cardinality string, an integer, a name carried
    /// with two types, a float with a NaN payload and -0.0, a bool, a nested
    /// map or plain bytes, and within-record duplicates (residuals).
    fn mixed_attrs(i: usize, salt: i64) -> Vec<(String, AttrValue)> {
        let mut attrs = vec![
            (
                "unique".to_string(),
                AttrValue::Str(format!("u-{salt}-{i}-{}", "x".repeat(i % 7))),
            ),
            (
                "level".to_string(),
                AttrValue::Str(["a", "b", "c"][i % 3].into()),
            ),
            ("n".to_string(), AttrValue::I64(i as i64 - 3)),
        ];
        match i % 4 {
            0 => attrs.push(("maybe".into(), AttrValue::Str(String::new()))),
            1 => {}
            2 => attrs.push(("maybe".into(), AttrValue::Str("v".into()))),
            _ => attrs.push(("maybe".into(), AttrValue::I64(4))),
        }
        attrs.push((
            "f".into(),
            AttrValue::F64(match i % 3 {
                0 => f64::from_bits(0x7ff8_0000_0000_0123),
                1 => -0.0,
                _ => 1.5,
            }),
        ));
        attrs.push(("ok".into(), AttrValue::Bool(i.is_multiple_of(2))));
        if i % 2 == 1 {
            attrs.push((
                "nested".into(),
                AttrValue::Map(vec![
                    (
                        "z".into(),
                        AttrValue::List(vec![AttrValue::I64(1), AttrValue::Str("q".into())]),
                    ),
                    ("a".into(), AttrValue::Bytes(vec![0, 255])),
                ]),
            ));
        } else {
            attrs.push(("nested".into(), AttrValue::Bytes(vec![1, 2, 3])));
        }
        if i.is_multiple_of(3) {
            attrs.push(("level".into(), AttrValue::Str("dup".into())));
            attrs.push(("n".into(), AttrValue::I64(99)));
        }
        attrs
    }

    fn rec(
        stream: &(LogStreamId, Vec<u8>),
        ts: i64,
        body: String,
        attrs: Vec<(String, AttrValue)>,
        i: usize,
    ) -> LogRecord {
        LogRecord {
            stream_id: stream.0,
            stream_attrs: stream.1.clone(),
            ts_ns: ts,
            observed_ts_ns: ts + (i as i64 % 5),
            severity_num: (i % 24) as u8,
            severity_text: if i.is_multiple_of(5) {
                String::new()
            } else {
                "INFO".into()
            },
            body: if i.is_multiple_of(5) {
                String::new()
            } else {
                body
            },
            trace_id: i.is_multiple_of(2).then_some([i as u8; 16]),
            span_id: (i % 3 == 1).then_some([0xee; 8]),
            flags: (i % 3) as u32,
            attrs,
        }
    }

    /// How a fixture's inputs are generated.
    #[derive(Clone, Copy, Debug)]
    struct Spec {
        inputs: usize,
        streams: u32,
        block_records: usize,
        group_blocks: usize,
        /// The inputs' dynamic column cap; `None` for the writer's default.
        max_columns: Option<usize>,
    }

    /// The input whose stream 0 spans several blocks.
    const LONG_INPUT: usize = 5;
    /// The only input carrying the last stream.
    const SOLO_INPUT: usize = 7;

    /// Input `i`'s records. Stream `s < streams - 1` is carried by input `i`
    /// unless `(i + s) % 4 == 1`, with 1 to 5 rows, two rows of a stream
    /// sharing each timestamp; stream 0 of [`LONG_INPUT`] has 40 rows; the
    /// last stream is carried by [`SOLO_INPUT`] alone. Inputs `i` and
    /// `i + 3` share timestamps.
    fn input_records(i: usize, spec: &Spec, idents: &[(LogStreamId, Vec<u8>)]) -> Vec<LogRecord> {
        let mut out = Vec::new();
        let solo = spec.streams - 1;
        for s in 0..spec.streams {
            let rows = if s == solo {
                if i == SOLO_INPUT { 3 } else { 0 }
            } else if s == 0 && i == LONG_INPUT {
                40
            } else if (i + s as usize) % 4 == 1 {
                0
            } else {
                1 + (i * 7 + s as usize * 3) % 5
            };
            for k in 0..rows {
                let ts = T0 + (k as i64 / 2) * 10 + (i % 3) as i64;
                let n = i * 1000 + s as usize * 50 + k;
                out.push(rec(
                    &idents[s as usize],
                    ts,
                    format!("in{i} s{s} k{k}"),
                    mixed_attrs(n, i as i64),
                    n,
                ));
            }
        }
        out
    }

    fn write_object(records: &[LogRecord], cfg: RlogConfig, seq: u64) -> Bytes {
        let identity = ObjectIdentity {
            tenant_hash: [0xC9; 16],
            shard: 0,
            writer_id: [0x9C; 16],
            writer_epoch: 1,
            writer_seq: seq,
        };
        let mut w = RlogWriter::new(cfg, identity);
        for r in records {
            w.push(r.clone()).expect("push");
        }
        Bytes::from(w.finish().expect("finish"))
    }

    /// One spilled or expected row: its input, its ordinal in that input
    /// object, and a fingerprint of every field.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Seen {
        input: u32,
        source_row: u64,
        fp: Vec<u8>,
    }

    struct Fixture {
        store: Arc<CountingStore>,
        catalogs: Arc<[RlogInputCatalog]>,
        stream_ids: Vec<LogStreamId>,
        /// Per stream ordinal, the input rows of the stream in (canonical
        /// input, stored) order.
        expected: Vec<Vec<Seen>>,
        objects: Vec<Bytes>,
    }

    async fn build(spec: Spec) -> Fixture {
        let idents: Vec<_> = (0..spec.streams).map(stream_ident).collect();
        let store = Arc::new(CountingStore::default());
        let mut keys = Vec::new();
        let mut objects = Vec::new();
        for i in 0..spec.inputs {
            let records = input_records(i, &spec, &idents);
            let cfg = RlogConfig {
                block_target_records: spec.block_records,
                group_target_blocks: spec.group_blocks,
                max_dynamic_columns: spec
                    .max_columns
                    .unwrap_or(RlogConfig::default().max_dynamic_columns),
                ..RlogConfig::default()
            };
            let bytes = write_object(&records, cfg, i as u64 + 1);
            let key = format!("spill/input-{i:04}.rlog");
            store
                .put(&key, bytes.clone(), PutOptions::default())
                .await
                .expect("put");
            keys.push(key);
            objects.push(bytes);
        }
        fixture_over(store, keys, objects).await
    }

    /// The catalogs of `keys`, in order, and the sorted union of their
    /// stream ids.
    async fn catalogs_over(
        store: &CountingStore,
        keys: Vec<String>,
    ) -> (Arc<[RlogInputCatalog]>, Vec<LogStreamId>) {
        let mut catalogs = Vec::new();
        for key in keys {
            catalogs.push(
                load_catalog_from_object(store, &CompactorConfig::default(), key, true)
                    .await
                    .expect("catalog"),
            );
        }
        let mut ids = BTreeSet::new();
        for c in &catalogs {
            ids.extend(c.reader.stream_dir().entries().iter().map(|e| e.stream_id));
        }
        (catalogs.into(), ids.into_iter().collect())
    }

    async fn fixture_over(
        store: Arc<CountingStore>,
        keys: Vec<String>,
        objects: Vec<Bytes>,
    ) -> Fixture {
        let (catalogs, stream_ids) = catalogs_over(&store, keys).await;
        let mut expected = vec![Vec::new(); stream_ids.len()];
        for (i, bytes) in objects.iter().enumerate() {
            for (r, record) in decode_all(bytes).iter().enumerate() {
                let ordinal = stream_ids.binary_search(&record.stream_id).expect("stream");
                expected[ordinal].push(Seen {
                    input: i as u32,
                    source_row: r as u64,
                    fp: record_fp(record),
                });
            }
        }
        store.reset();
        Fixture {
            store,
            catalogs,
            stream_ids,
            expected,
            objects,
        }
    }

    fn decode_all(bytes: &[u8]) -> Vec<LogRecord> {
        let reader = RlogReader::new(bytes, &RlogConfig::default()).expect("open");
        reader.scan(&Predicate::And(Vec::new())).expect("scan").0
    }

    fn attr_fp(name: &str, value: AttrValue) -> Vec<u8> {
        canonical_attr_bytes(&[(name.to_string(), value)])
    }

    #[allow(clippy::too_many_arguments)]
    fn fp_of(
        fixed: (i64, i64, u8, u32),
        severity_text: &[u8],
        body: &[u8],
        trace: Option<&[u8]>,
        span: Option<&[u8]>,
        stream: &LogStreamId,
        blob: &[u8],
        mut attrs: Vec<Vec<u8>>,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&fixed.0.to_le_bytes());
        out.extend_from_slice(&fixed.1.to_le_bytes());
        out.push(fixed.2);
        out.extend_from_slice(&fixed.3.to_le_bytes());
        for v in [severity_text, body, blob] {
            out.extend_from_slice(&(v.len() as u64).to_le_bytes());
            out.extend_from_slice(v);
        }
        for v in [trace, span] {
            match v {
                Some(v) => {
                    out.push(1);
                    out.extend_from_slice(v);
                }
                None => out.push(0),
            }
        }
        out.extend_from_slice(&stream.0);
        attrs.sort();
        out.extend_from_slice(&(attrs.len() as u64).to_le_bytes());
        for a in attrs {
            out.extend_from_slice(&(a.len() as u64).to_le_bytes());
            out.extend_from_slice(&a);
        }
        out
    }

    /// Every field of `r`, its attributes as a multiset.
    fn record_fp(r: &LogRecord) -> Vec<u8> {
        fp_of(
            (r.ts_ns, r.observed_ts_ns, r.severity_num, r.flags),
            r.severity_text.as_bytes(),
            r.body.as_bytes(),
            r.trace_id.as_ref().map(|t| &t[..]),
            r.span_id.as_ref().map(|s| &s[..]),
            &r.stream_id,
            &r.stream_attrs,
            r.attrs.iter().map(|(k, v)| attr_fp(k, v.clone())).collect(),
        )
    }

    /// [`record_fp`] of the record each row of `b` stands for: its column
    /// cells and residuals together as the attribute multiset.
    fn batch_fps(b: &ColumnarLogBatch) -> Vec<Vec<u8>> {
        let mut trace = 0usize;
        let mut span = 0usize;
        let mut slots = vec![0usize; b.dyn_columns.len()];
        (0..b.num_rows)
            .map(|i| {
                let t = b.trace_id_validity.get(i).then(|| {
                    trace += 1;
                    &b.trace_id[(trace - 1) * 16..trace * 16]
                });
                let s = b.span_id_validity.get(i).then(|| {
                    span += 1;
                    &b.span_id[(span - 1) * 8..span * 8]
                });
                let mut attrs = Vec::new();
                for (c, col) in b.dyn_columns.iter().enumerate() {
                    if col.validity.get(i) {
                        attrs.push(attr_fp(&col.name, col.cells.value(slots[c]).expect("cell")));
                        slots[c] += 1;
                    }
                }
                for (k, v) in &b.residual_attrs[i] {
                    attrs.push(attr_fp(k, v.clone()));
                }
                let sref = b.stream_refs[i] as usize;
                fp_of(
                    (
                        b.ts_ns[i],
                        b.observed_ts_ns[i],
                        b.severity_num[i],
                        b.flags[i],
                    ),
                    b.severity_text.get(i),
                    b.body.get(i),
                    t,
                    s,
                    &b.stream_ids[sref],
                    &b.stream_attrs[sref],
                    attrs,
                )
            })
            .collect()
    }

    /// One fragment read back.
    #[derive(Debug)]
    struct Frag {
        ordinal: u32,
        reader: usize,
        pieces: Vec<Piece>,
        rows: Vec<Seen>,
    }

    fn read_back(spilled: &Spilled) -> Vec<Frag> {
        let mut out = Vec::new();
        for (reader_index, reader) in spilled.readers.iter().enumerate() {
            for range in 0..reader.ranges().len() {
                let entries = reader.entries(range).expect("entries");
                let frags = reader.read_entries(&entries).expect("read");
                for f in frags {
                    let fps = batch_fps(&f.batch);
                    let mut rows = Vec::with_capacity(fps.len());
                    for (input, span) in f.runs() {
                        for i in span {
                            rows.push(Seen {
                                input,
                                source_row: f.source_rows[i],
                                fp: fps[i].clone(),
                            });
                        }
                    }
                    out.push(Frag {
                        ordinal: f.stream.ordinal,
                        reader: reader_index,
                        pieces: f.pieces().to_vec(),
                        rows,
                    });
                }
            }
        }
        out.sort_by_key(|f| (f.ordinal, f.pieces[0].input_ordinal));
        out
    }

    /// Each stream's rows read back, fragments in (stream, lowest input)
    /// order.
    fn per_stream(frags: &[Frag], streams: usize) -> Vec<Vec<Seen>> {
        let mut out = vec![Vec::new(); streams];
        for f in frags {
            out[f.ordinal as usize].extend(f.rows.iter().cloned());
        }
        out
    }

    fn assert_rows(got: &[Vec<Seen>], want: &[Vec<Seen>], label: &str) {
        assert_eq!(got.len(), want.len(), "{label}: stream count");
        for (s, (g, w)) in got.iter().zip(want).enumerate() {
            if let Some(i) = (0..g.len().max(w.len())).find(|&i| g.get(i) != w.get(i)) {
                let brief = |x: Option<&Seen>| x.map(|x| (x.input, x.source_row));
                panic!(
                    "{label}: stream {s} row {i} differs: got {:?} (fp equal: {}), want {:?}; \
                     {} rows read back, {} expected",
                    brief(g.get(i)),
                    g.get(i).map(|x| &x.fp) == w.get(i).map(|x| &x.fp),
                    brief(w.get(i)),
                    g.len(),
                    w.len()
                );
            }
        }
    }

    /// The run-length encoding of `rows`' inputs as a piece table.
    fn pieces_of(rows: &[Seen]) -> Vec<Piece> {
        let mut out: Vec<Piece> = Vec::new();
        for r in rows {
            match out.last_mut() {
                Some(p) if p.input_ordinal == r.input => p.rows += 1,
                _ => out.push(Piece {
                    input_ordinal: r.input,
                    rows: 1,
                }),
            }
        }
        out
    }

    fn unit_dir() -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ravel-scatter-spill-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("unit dir");
        dir
    }

    /// Output ranges of `width` stream ordinals over `streams`.
    fn ranges_of(streams: usize, width: u32) -> Vec<Range<u32>> {
        (0..streams as u32)
            .step_by(width as usize)
            .map(|s| s..(s + width).min(streams as u32))
            .collect()
    }

    fn params(group_memory_bytes: u64, decode_workers: usize) -> SpillParams {
        SpillParams {
            group_memory_bytes,
            decode_workers,
            column_pair_cap: DEFAULT_COLUMN_PAIR_CAP,
            extent: ExtentConfig {
                buffer_budget_bytes: 16 << 10,
                ..ExtentConfig::default()
            },
            runs: RunGatherConfig::default(),
            cpu: UnitCpu::off(),
            clock: StageClock::default(),
            unit_scratch: None,
        }
    }

    /// The spill's gather cap admits a set for every run a block can hold:
    /// a block of `n` rows has at most `n / min_run_rows` runs of
    /// `min_run_rows` rows or more. Its minimum run and column admission
    /// are the default's, consistent columns.
    #[test]
    fn spill_gather_cap_admits_every_run_a_block_can_hold() {
        let config = spill_gather_config();
        assert_eq!(config.min_run_rows, RunGatherConfig::default().min_run_rows);
        assert_eq!(
            config.admit,
            ravel_logseg::ranged::RunAdmit::ConsistentColumns
        );
        let min_rows = config.min_run_rows.max(1);
        for n in (0..=1 << 20)
            .step_by(97)
            .chain([1, 4, 5_618, 8_192, 65_536])
        {
            assert!(
                config.set_cap.sets_for(n) >= n / min_rows,
                "{n} rows: cap {}, runs {}",
                config.set_cap.sets_for(n),
                n / min_rows
            );
        }
    }

    async fn spill_with(
        f: &Fixture,
        config: &CompactorConfig,
        params: &SpillParams,
        unit: &Path,
        allowance: Arc<dyn ScratchAllowance>,
    ) -> Result<Spilled, SpillError> {
        let stop = LevelStop::new(1);
        spill_inputs(
            &*f.store,
            config,
            &f.catalogs,
            &f.stream_ids,
            unit,
            &ranges_of(f.stream_ids.len(), 7),
            allowance,
            params,
            &stop,
        )
        .await
    }

    async fn spill(f: &Fixture, params: &SpillParams) -> (Spilled, PathBuf) {
        let unit = unit_dir();
        let spilled = spill_with(
            f,
            &CompactorConfig::default(),
            params,
            &unit,
            Arc::new(ByteAllowance::new(u64::MAX)),
        )
        .await
        .expect("spill");
        (spilled, unit)
    }

    /// The estimate of one input, so a share holds a known count of them.
    fn input_estimate(f: &Fixture) -> u64 {
        f.catalogs
            .iter()
            .map(|c| plan_input(c, &f.stream_ids).expect("plan").estimate)
            .max()
            .expect("inputs")
    }

    fn main_spec() -> Spec {
        Spec {
            inputs: 41,
            streams: 31,
            block_records: 16,
            group_blocks: 2,
            max_columns: None,
        }
    }

    /// The fixture has what the tests below rely on: at least 40 inputs and
    /// 30 streams, a stream carried by one input only, a stream spanning
    /// blocks of one input, and several blocks and row groups per input.
    #[tokio::test]
    async fn the_main_fixture_has_the_shapes_the_tests_need() {
        let f = build(main_spec()).await;
        assert!(f.catalogs.len() >= 40);
        assert!(f.stream_ids.len() >= 30);
        let solo = f
            .expected
            .iter()
            .filter(|rows| rows.iter().all(|r| r.input == rows[0].input))
            .count();
        assert!(solo >= 1, "a stream carried by one input only");
        for c in f.catalogs.iter() {
            assert!(
                c.pricing.block_rows.len() >= 3,
                "{} blocks",
                c.pricing.block_rows.len()
            );
        }
        let long = &f.catalogs[LONG_INPUT];
        let first_block = u64::from(long.pricing.block_rows[0]);
        let spanning = f.expected.iter().any(|rows| {
            let mine: Vec<_> = rows
                .iter()
                .filter(|r| r.input == LONG_INPUT as u32)
                .collect();
            mine.iter().any(|r| r.source_row < first_block)
                && mine.iter().any(|r| r.source_row >= first_block)
        });
        assert!(
            spanning,
            "a stream of input {LONG_INPUT} spans its first two blocks"
        );
    }

    /// Every input row comes back exactly once, in its stream, in (canonical
    /// input, stored) order, with every field and its object-global source
    /// row ordinal; each fragment's piece table lists its inputs and their
    /// row counts; the totals equal the footers'.
    #[tokio::test]
    async fn every_row_comes_back_in_its_stream_in_input_and_stored_order() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 3;
        let (spilled, unit) = spill(&f, &params(share, 2)).await;
        let footers: u64 = f.catalogs.iter().map(|c| c.record_count).sum();
        assert_eq!(spilled.rows, footers);
        let want_stream_rows: Vec<u64> = f.expected.iter().map(|r| r.len() as u64).collect();
        assert_eq!(spilled.stream_rows, want_stream_rows);
        assert_eq!(spilled.counters.rows_written, footers);
        assert!(spilled.groups > 1, "{} groups", spilled.groups);
        let frags = read_back(&spilled);
        assert_rows(
            &per_stream(&frags, f.stream_ids.len()),
            &f.expected,
            "spilled",
        );
        for frag in &frags {
            let lowest = frag.pieces[0].input_ordinal;
            let highest = frag.pieces[frag.pieces.len() - 1].input_ordinal;
            let want: Vec<Seen> = f.expected[frag.ordinal as usize]
                .iter()
                .filter(|r| (lowest..=highest).contains(&r.input))
                .cloned()
                .collect();
            assert_eq!(frag.pieces, pieces_of(&want), "stream {}", frag.ordinal);
        }
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// The ordinal a row carries is its place in its input object, counted
    /// across blocks: the rows of [`LONG_INPUT`]'s stream 0 past its first
    /// block carry ordinals past that block's row count.
    #[tokio::test]
    async fn source_row_ordinals_count_across_blocks() {
        let f = build(main_spec()).await;
        let (spilled, unit) = spill(&f, &params(u64::MAX, 1)).await;
        let frags = read_back(&spilled);
        let first_block = u64::from(f.catalogs[LONG_INPUT].pricing.block_rows[0]);
        let ordinal = f
            .stream_ids
            .binary_search(&stream_ident(0).0)
            .expect("stream 0");
        let rows: Vec<u64> = frags
            .iter()
            .filter(|fr| fr.ordinal as usize == ordinal)
            .flat_map(|fr| fr.rows.iter())
            .filter(|r| r.input == LONG_INPUT as u32)
            .map(|r| r.source_row)
            .collect();
        assert_eq!(rows.len(), 40);
        let want: Vec<u64> = f.expected[ordinal]
            .iter()
            .filter(|r| r.input == LONG_INPUT as u32)
            .map(|r| r.source_row)
            .collect();
        assert_eq!(rows, want);
        assert!(
            rows.iter().filter(|&&r| r >= first_block).count() >= 20,
            "{rows:?}"
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// One input per group and every input in one group read back the same
    /// rows per stream; with one group each stream is one fragment holding
    /// one piece per input carrying it, and with one input per group every
    /// fragment holds one piece.
    #[tokio::test]
    async fn group_share_does_not_change_the_rows() {
        let f = build(main_spec()).await;
        let (tiny, tiny_unit) = spill(&f, &params(1, 1)).await;
        let (whole, whole_unit) = spill(&f, &params(u64::MAX, 1)).await;
        assert_eq!(tiny.groups, f.catalogs.len());
        assert_eq!(whole.groups, 1);
        let tiny_frags = read_back(&tiny);
        let whole_frags = read_back(&whole);
        let streams = f.stream_ids.len();
        assert_rows(
            &per_stream(&tiny_frags, streams),
            &f.expected,
            "one input per group",
        );
        assert_rows(&per_stream(&whole_frags, streams), &f.expected, "one group");
        assert_eq!(whole_frags.len(), streams);
        for frag in &whole_frags {
            assert_eq!(frag.pieces, pieces_of(&f.expected[frag.ordinal as usize]));
        }
        let pairs: usize = f.expected.iter().map(|rows| pieces_of(rows).len()).sum();
        assert_eq!(tiny_frags.len(), pairs);
        assert!(tiny_frags.iter().all(|fr| fr.pieces.len() == 1));
        drop((tiny, whole));
        std::fs::remove_dir_all(&tiny_unit).expect("cleanup");
        std::fs::remove_dir_all(&whole_unit).expect("cleanup");
    }

    /// One and three decode workers give the same per-stream rows once the
    /// fragments are ordered by (stream, lowest input), and with three each
    /// worker's reader holds fragments.
    #[tokio::test]
    async fn worker_count_does_not_change_the_rows() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 2;
        let (one, one_unit) = spill(&f, &params(share, 1)).await;
        let (three, three_unit) = spill(&f, &params(share, 3)).await;
        assert_eq!((one.workers, three.workers), (1, 3));
        assert_eq!(three.readers.len(), 3);
        let streams = f.stream_ids.len();
        let one_frags = read_back(&one);
        let three_frags = read_back(&three);
        for w in 0..3 {
            assert!(
                three_frags.iter().any(|fr| fr.reader == w),
                "worker {w} wrote nothing"
            );
        }
        let one_rows = per_stream(&one_frags, streams);
        assert_rows(&one_rows, &f.expected, "one worker");
        assert_rows(
            &per_stream(&three_frags, streams),
            &one_rows,
            "three workers",
        );
        drop((one, three));
        std::fs::remove_dir_all(&one_unit).expect("cleanup");
        std::fs::remove_dir_all(&three_unit).expect("cleanup");
    }

    /// Every row group of every input is fetched by exactly one ranged GET,
    /// noted once on the ledger, and the spill decodes as many blocks as the
    /// inputs hold, with one and with three workers: 120 row groups and 203
    /// blocks on this fixture.
    #[tokio::test]
    async fn each_row_group_is_fetched_exactly_once() {
        let f = build(main_spec()).await;
        let mut extents: BTreeSet<(String, u64, u64)> = BTreeSet::new();
        for c in f.catalogs.iter() {
            for e in c.reader.stream_dir().entries() {
                for loc in c
                    .reader
                    .stream_blocks(&e.stream_id)
                    .expect("blocks")
                    .expect("some")
                {
                    extents.insert((c.object_key.clone(), loc.start(), loc.end()));
                }
            }
        }
        let blocks: usize = f.catalogs.iter().map(|c| c.pricing.block_rows.len()).sum();
        assert_eq!(
            (extents.len(), blocks),
            (120, 203),
            "the fixture's row groups and blocks"
        );
        let share = input_estimate(&f) * 2;
        for workers in [1, 3] {
            f.store.reset();
            let ledger = RequestLedger::new();
            let config = CompactorConfig {
                request_ledger: Some(ledger.clone()),
                ..CompactorConfig::default()
            };
            let unit = unit_dir();
            let spilled = spill_with(
                &f,
                &config,
                &params(share, workers),
                &unit,
                Arc::new(ByteAllowance::new(u64::MAX)),
            )
            .await
            .expect("spill");
            let got = f.store.ranged();
            for extent in &extents {
                assert_eq!(
                    got.get(extent),
                    Some(&1),
                    "{extent:?} with {workers} workers"
                );
            }
            assert_eq!(got.values().sum::<u64>(), 120);
            assert_eq!(got.len(), 120);
            assert_eq!((spilled.fetches, spilled.blocks), (120, 203));
            assert_eq!(ledger.report().phase(RequestPhase::BlockRead).requests, 120);
            assert_eq!(
                ledger.report().scratch_write_bytes,
                spilled.counters.bytes_written
            );
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    fn overflow_spec() -> Spec {
        Spec {
            inputs: 6,
            streams: 5,
            block_records: 8,
            group_blocks: 2,
            max_columns: Some(3),
        }
    }

    /// Rows of `bytes` carrying an attribute whose `(name, type)` has no
    /// column in the object's FIELD_DIR, counted from a whole-object decode.
    fn rows_without_a_column(bytes: &[u8]) -> u64 {
        let reader = RlogReader::new(bytes, &RlogConfig::default()).expect("open");
        let columns: BTreeSet<(String, FieldType)> = reader
            .directories()
            .field_dir()
            .entries()
            .iter()
            .map(|e| (e.name.clone(), e.ty))
            .collect();
        let ty = |v: &AttrValue| match v {
            AttrValue::Str(_) => FieldType::Str,
            AttrValue::I64(_) => FieldType::I64,
            AttrValue::F64(_) => FieldType::F64,
            AttrValue::Bool(_) => FieldType::Bool,
            AttrValue::Bytes(_) | AttrValue::List(_) | AttrValue::Map(_) => FieldType::Bytes,
        };
        decode_all(bytes)
            .iter()
            .filter(|r| {
                r.attrs
                    .iter()
                    .any(|(k, v)| !columns.contains(&(k.clone(), ty(v))))
            })
            .count() as u64
    }

    /// Inputs written under a dynamic column cap of 3 carry residual
    /// attributes with no column: the spill reports exactly the rows that
    /// carry one and still returns every row; the main fixture reports none.
    #[tokio::test]
    async fn overflowed_attributes_are_reported() {
        let f = build(overflow_spec()).await;
        let want: u64 = f.objects.iter().map(|b| rows_without_a_column(b)).sum();
        assert!(want > 0, "the cap overflowed");
        let (spilled, unit) = spill(&f, &params(u64::MAX, 1)).await;
        assert!(spilled.has_overflow());
        assert_eq!(spilled.overflow_rows, want);
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "overflowed",
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");

        let clean = build(main_spec()).await;
        let (spilled, unit) = spill(&clean, &params(u64::MAX, 2)).await;
        assert!(!spilled.has_overflow());
        assert_eq!(spilled.overflow_rows, 0);
        // unique, level, n, maybe (Str and I64), f, ok, nested.
        assert_eq!(
            (spilled.column_pairs, spilled.column_pairs_capped),
            (8, false)
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Column pairs past the cap are not counted, and the cap is reported.
    #[tokio::test]
    async fn column_pairs_stop_at_the_cap() {
        let f = build(main_spec()).await;
        let mut p = params(u64::MAX, 1);
        p.column_pair_cap = 5;
        let (spilled, unit) = spill(&f, &p).await;
        assert_eq!(
            (spilled.column_pairs, spilled.column_pairs_capped),
            (5, true)
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// An allowance smaller than the spill's scratch need is refused with
    /// [`SpillError::ScratchRefused`], whether it refuses the first write or
    /// a later one. The unit tracker then holds nothing, the unit's directory
    /// holds only its store's marker, so its scratch store lists clean, and
    /// closing the unit removes it and gives its reservation back.
    #[tokio::test]
    async fn a_refused_scratch_write_leaves_nothing_behind() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 2;
        let (whole, whole_unit) = spill(&f, &params(share, 3)).await;
        let need = whole.counters.bytes_written;
        drop(whole);
        std::fs::remove_dir_all(&whole_unit).expect("cleanup");
        for (limit, workers) in [(0, 1), (need / 2, 3), (need - 1, 2)] {
            let scratch = unit_dir();
            let reservation = ScratchReservation::admit(&scratch, None, 0)
                .await
                .expect("admit");
            let unit = ScratchUnit::open(
                &CompactorConfig::default(),
                &crate::scratch_root::ScratchRoot::Configured(scratch.clone()),
                &[0x5A; 32],
                reservation,
            )
            .await
            .expect("unit");
            let root = unit.store.root().to_path_buf();
            let allowance = Arc::new(ByteAllowance::new(limit));
            let tracker = MergeMemoryTracker::new();
            let config = CompactorConfig {
                merge_memory_tracker: Some(tracker.clone()),
                ..CompactorConfig::default()
            };
            let result = spill_with(
                &f,
                &config,
                &params(share, workers),
                &root,
                allowance.clone(),
            )
            .await;
            match result {
                Err(SpillError::ScratchRefused { bytes, .. }) => {
                    assert!(allowance.used() + bytes > limit, "limit {limit}");
                }
                other => panic!("limit {limit}: {other:?}"),
            }
            assert!(tracker.peak_pass_row_bytes() > 0, "limit {limit}");
            let live = tracker.live_bytes();
            assert_eq!(
                (live.fetched, live.decoded, live.pass_rows),
                (0, 0, 0),
                "limit {limit}"
            );
            let left: Vec<String> = std::fs::read_dir(&root)
                .expect("unit dir")
                .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
                .collect();
            assert_eq!(left, vec![".ravel-scratch".to_string()], "limit {limit}");
            assert!(
                list_all(&*unit.store, "").await.expect("lists").is_empty(),
                "limit {limit}"
            );
            unit.close().await;
            let units = std::fs::read_dir(&scratch)
                .expect("scratch dir")
                .filter(|e| {
                    e.as_ref()
                        .expect("entry")
                        .file_name()
                        .to_string_lossy()
                        .starts_with(SCRATCH_UNIT_PREFIX)
                })
                .count();
            assert_eq!(units, 0, "limit {limit}");
            assert_eq!(scratch_reserved(&scratch), 0);
            std::fs::remove_dir_all(&scratch).expect("cleanup");
        }
    }

    /// An input with a sort descriptor, and ranges that leave a stream out,
    /// are refused before any block is fetched.
    #[tokio::test]
    async fn keyed_inputs_and_short_ranges_are_refused_before_any_fetch() {
        let f = build(main_spec()).await;
        let unit = unit_dir();
        let stop = LevelStop::new(1);
        let n = f.stream_ids.len() as u32;
        let short = spill_inputs(
            &*f.store,
            &CompactorConfig::default(),
            &f.catalogs,
            &f.stream_ids,
            &unit,
            &[0..n - 1],
            Arc::new(ByteAllowance::new(u64::MAX)),
            &params(u64::MAX, 1),
            &stop,
        )
        .await;
        assert!(matches!(short, Err(SpillError::Ranges { .. })), "{short:?}");
        let mut keyed: Vec<RlogInputCatalog> = f.catalogs.to_vec();
        keyed[3].sort_descriptor = Some(ravel_logseg::SortDescriptor {
            bucket_width: ravel_logseg::SortBucketWidth::OneHour,
            key_columns: vec![ravel_logseg::SortKeyColumn {
                name: "level".to_string(),
                ty: ravel_logseg::SortKeyType::Str,
            }],
        });
        let keyed: Arc<[RlogInputCatalog]> = keyed.into();
        let refused = spill_inputs(
            &*f.store,
            &CompactorConfig::default(),
            &keyed,
            &f.stream_ids,
            &unit,
            &[0..n],
            Arc::new(ByteAllowance::new(u64::MAX)),
            &params(u64::MAX, 1),
            &stop,
        )
        .await;
        assert!(
            matches!(refused, Err(SpillError::KeyedInput { input: 3 })),
            "{refused:?}"
        );
        assert!(f.store.ranged().is_empty());
        assert_eq!(std::fs::read_dir(&unit).expect("unit").count(), 0);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// A stopped [`LevelStop`] stops the spill before its first group, and
    /// the writers' directories are gone.
    #[tokio::test]
    async fn a_stopped_level_stops_the_spill() {
        let f = build(main_spec()).await;
        let unit = unit_dir();
        let stop = LevelStop::new(1);
        stop.fail(MaintainError::Invariant("stop".to_string()));
        let result = spill_inputs(
            &*f.store,
            &CompactorConfig::default(),
            &f.catalogs,
            &f.stream_ids,
            &unit,
            &[0..f.stream_ids.len() as u32],
            Arc::new(ByteAllowance::new(u64::MAX)),
            &params(1, 2),
            &stop,
        )
        .await;
        assert!(matches!(result, Err(SpillError::Maintain(_))), "{result:?}");
        assert!(f.store.ranged().is_empty());
        assert_eq!(std::fs::read_dir(&unit).expect("unit").count(), 0);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// `params` under a budget of `cores` permits, or none, with `probe`
    /// installed.
    fn budgeted(
        params: SpillParams,
        cores: Option<usize>,
        probe: StepProbe,
    ) -> (SpillParams, Arc<StepProbe>) {
        let probe = Arc::new(probe);
        let cpu = match cores {
            Some(cores) => UnitCpu::for_unit(cores),
            None => UnitCpu::off(),
        };
        let params = SpillParams {
            cpu: cpu.with_probe(Arc::clone(&probe)),
            ..params
        };
        (params, probe)
    }

    /// Four spill workers under a budget of 2, the first two input decodes
    /// held inside their bodies: the two hold both permits, a third worker's
    /// decode waits, and the probe, which counts inside the steps
    /// themselves, sees 2 at once and never 3. The same spill with no
    /// budget runs a third step beside the two held decodes. Both spill the
    /// same rows.
    #[tokio::test]
    async fn a_budget_of_two_runs_two_spill_steps_at_once_and_no_budget_runs_more() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 2;
        let streams = f.stream_ids.len();

        let (on, on_probe) = budgeted(params(share, 4), Some(2), StepProbe::holding(2));
        let (spilled, unit) = spill(&f, &on).await;
        assert_eq!(spilled.workers, 4);
        let seen = on_probe.report();
        assert!(!seen.timed_out, "the held decodes were not released");
        assert_eq!(seen.peak, 2, "steps at once under a budget of 2: {seen:?}");
        let budget = on.cpu.budget().expect("budget");
        let cpu = budget.snapshot();
        assert_eq!((cpu.cores, cpu.peak_running), (2, 2), "{cpu:?}");
        assert!(cpu.busy_ns > 0, "{cpu:?}");
        assert_eq!((budget.free_permits(), budget.running()), (2, 0));
        let on_rows = per_stream(&read_back(&spilled), streams);
        assert_rows(&on_rows, &f.expected, "budget 2");
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");

        let (off, off_probe) = budgeted(params(share, 4), None, StepProbe::holding(2));
        let (spilled, unit) = spill(&f, &off).await;
        let seen_off = off_probe.report();
        assert!(!seen_off.timed_out, "the held decodes were not released");
        assert!(
            seen_off.peak > 2,
            "steps at once with no budget: {seen_off:?}"
        );
        assert_eq!(seen_off.entered, seen.entered, "both run the same steps");
        assert_rows(
            &per_stream(&read_back(&spilled), streams),
            &on_rows,
            "no budget",
        );
        println!(
            "spill steps at once: {} under a budget of 2, {} with none",
            seen.peak, seen_off.peak
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Issue #5350. Four spill workers under a low-priority budget of 2
    /// permits on a pool of 2: every step the budget counts, one decode per
    /// input and one push per group (41 and 19, so 60 steps), enters on a
    /// pool thread, at most 2 at once, and the spill's rows are those of the same spill with no
    /// budget, none of whose steps runs on a pool thread.
    #[tokio::test]
    async fn every_spill_step_of_a_low_priority_unit_runs_on_the_maintenance_pool() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 2;
        let streams = f.stream_ids.len();

        let pool = crate::unit_cpu::MaintainCpuPool::start(2).expect("pool");
        let probe = Arc::new(StepProbe::counting());
        let on = SpillParams {
            cpu: UnitCpu::low_priority_on(2, pool).with_probe(Arc::clone(&probe)),
            ..params(share, 4)
        };
        let (spilled, unit) = spill(&f, &on).await;
        assert_eq!(spilled.workers, 4);
        assert_eq!(
            (f.catalogs.len(), spilled.groups),
            (41, 19),
            "inputs and groups"
        );
        let steps = (f.catalogs.len() + spilled.groups) as u64;
        let seen = probe.report();
        assert_eq!(
            (seen.entered, seen.pool_steps),
            (steps, steps),
            "{} decodes and {} pushes: {seen:?}",
            f.catalogs.len(),
            spilled.groups
        );
        assert!(seen.peak <= 2, "steps at once on 2 permits: {seen:?}");
        let budget = on.cpu.budget().expect("budget");
        assert_eq!(budget.granted(), steps);
        assert_eq!((budget.free_permits(), budget.idle_running()), (2, 0));
        let on_rows = per_stream(&read_back(&spilled), streams);
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");

        let (off, off_probe) = budgeted(params(share, 4), None, StepProbe::counting());
        let (spilled, unit) = spill(&f, &off).await;
        let seen_off = off_probe.report();
        assert_eq!(
            (seen_off.entered, seen_off.pool_steps),
            (steps, 0),
            "{seen_off:?}"
        );
        let off_rows = per_stream(&read_back(&spilled), streams);
        assert_rows(&on_rows, &off_rows, "low priority");
        assert_rows(&off_rows, &f.expected, "no budget");
        println!(
            "low priority: {steps} spill steps ({} decodes, {} pushes) on the pool, {} at once",
            f.catalogs.len(),
            spilled.groups,
            seen.peak
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Four spill workers under a budget of 2, over groups cut with room for
    /// a carry, so workers claim groups ahead and carry their first inputs.
    /// A carried input is decoded under a permit like any other: the budget
    /// hands out one permit per input decode and one per group push and no
    /// other, the probe counts that many steps inside their bodies, and with
    /// the first two decodes held there the most at once is 2 on the probe
    /// and on the budget. Every row comes back.
    #[tokio::test]
    async fn a_carried_inputs_decode_runs_under_the_unit_budget() {
        let f = build(main_spec()).await;
        let largest_raw = input_raws(&f).into_iter().max().expect("inputs");
        let share = input_estimate(&f) + largest_raw;

        let (on, probe) = budgeted(params(share, 4), Some(2), StepProbe::holding(2));
        let (spilled, unit) = spill(&f, &on).await;
        assert_eq!(spilled.workers, 4);
        assert!(
            spilled.carry_inputs > 0,
            "no input was carried over {} groups",
            spilled.groups
        );
        let steps = (f.catalogs.len() + spilled.groups) as u64;
        let seen = probe.report();
        assert!(!seen.timed_out, "the held decodes were not released");
        assert_eq!(seen.peak, 2, "steps at once under a budget of 2: {seen:?}");
        assert_eq!(seen.entered, steps, "a decode per input, a push per group");
        let budget = on.cpu.budget().expect("budget");
        let cpu = budget.snapshot();
        assert_eq!((cpu.cores, cpu.peak_running), (2, 2), "{cpu:?}");
        assert_eq!(budget.granted(), steps, "one permit per step: {seen:?}");
        assert_eq!((budget.free_permits(), budget.running()), (2, 0));
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "carried under a budget of 2",
        );
        println!(
            "carried {} inputs over {} groups of {} inputs: peak {} of 2, {} permits",
            spilled.carry_inputs,
            spilled.groups,
            f.catalogs.len(),
            cpu.peak_running,
            budget.granted()
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// A group push the scratch allowance refuses fails the spill with the
    /// refusal it fails with under no budget, and a step that panics fails
    /// it with the invariant error a panicked scratch task is reported as.
    /// Every permit is back either way.
    #[tokio::test]
    async fn a_failed_or_panicking_spill_step_fails_the_spill_and_gives_its_permit_back() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 2;
        for cores in [None, Some(2)] {
            let (refused, _) = budgeted(params(share, 3), cores, StepProbe::counting());
            let unit = unit_dir();
            let result = spill_with(
                &f,
                &CompactorConfig::default(),
                &refused,
                &unit,
                Arc::new(ByteAllowance::new(0)),
            )
            .await;
            assert!(
                matches!(result, Err(SpillError::ScratchRefused { .. })),
                "budget {cores:?}: {result:?}"
            );
            if let Some(budget) = refused.cpu.budget() {
                assert_eq!((budget.free_permits(), budget.running()), (2, 0));
            }
            std::fs::remove_dir_all(&unit).expect("cleanup");

            // The fourth step to enter is past each worker's first decode.
            for nth in [1, 4] {
                let (panicking, _) =
                    budgeted(params(share, 3), cores, StepProbe::panicking_at(nth));
                let unit = unit_dir();
                let result = spill_with(
                    &f,
                    &CompactorConfig::default(),
                    &panicking,
                    &unit,
                    Arc::new(ByteAllowance::new(u64::MAX)),
                )
                .await;
                match result {
                    Err(SpillError::Maintain(MaintainError::Invariant(msg))) => assert!(
                        msg.starts_with("scratch filesystem task: ") && msg.contains("panicked"),
                        "budget {cores:?}, step {nth}: {msg}"
                    ),
                    other => panic!("budget {cores:?}, step {nth}: {other:?}"),
                }
                if let Some(budget) = panicking.cpu.budget() {
                    assert_eq!((budget.free_permits(), budget.running()), (2, 0));
                }
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }
        }
    }

    /// The unit tracker sees every charge the spill reports, its live terms
    /// are back to zero after a spill, and a group's gathered rows are given
    /// back once the group is pushed: with one input per group the peak is
    /// under a quarter of the peak with all 41 inputs in one group.
    #[tokio::test]
    async fn a_group_is_released_once_pushed() {
        let f = build(main_spec()).await;
        let mut peaks = Vec::new();
        for share in [1, u64::MAX] {
            let tracker = MergeMemoryTracker::new();
            let config = CompactorConfig {
                merge_memory_tracker: Some(tracker.clone()),
                ..CompactorConfig::default()
            };
            let unit = unit_dir();
            let spilled = spill_with(
                &f,
                &config,
                &params(share, 1),
                &unit,
                Arc::new(ByteAllowance::new(u64::MAX)),
            )
            .await
            .expect("spill");
            assert!(tracker.peak_pass_row_bytes() > 0);
            assert!(tracker.peak_fetched_bytes() > 0);
            assert!(tracker.peak_cursor_decoded_bytes() > 0);
            assert_eq!(tracker.peak_read_side_bytes(), spilled.peak_tracked_bytes);
            let live = tracker.live_bytes();
            assert_eq!((live.fetched, live.decoded, live.pass_rows), (0, 0, 0));
            peaks.push(spilled.peak_tracked_bytes);
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
        assert!(peaks[0] * 4 < peaks[1], "peaks {peaks:?}");
    }

    /// The streams of [`cluster_fixture`].
    const CLUSTER_STREAMS: u32 = 10;
    /// The rows of each stream in each input of [`cluster_fixture`].
    const CLUSTER_ROWS: usize = 6;

    /// Six inputs of [`CLUSTER_STREAMS`] streams of [`CLUSTER_ROWS`] rows,
    /// each input one block: over a stream's rows in one input, `cpu`,
    /// `zone`, `ok` and `ratio` hold one value and `seq` varies.
    async fn cluster_fixture() -> Fixture {
        let idents: Vec<_> = (0..CLUSTER_STREAMS).map(stream_ident).collect();
        let store = Arc::new(CountingStore::default());
        let mut keys = Vec::new();
        let mut objects = Vec::new();
        for i in 0..6usize {
            let mut records = Vec::new();
            for (s, ident) in idents.iter().enumerate() {
                for k in 0..CLUSTER_ROWS {
                    let n = i * 1000 + s * 50 + k;
                    let attrs = vec![
                        ("cpu".to_string(), AttrValue::I64(s as i64)),
                        ("zone".to_string(), AttrValue::Str(format!("z{}", s % 3))),
                        ("ok".to_string(), AttrValue::Bool(s % 2 == 0)),
                        ("ratio".to_string(), AttrValue::F64(-0.0)),
                        ("seq".to_string(), AttrValue::I64(n as i64)),
                    ];
                    let ts = T0 + k as i64 * 10 + i as i64;
                    records.push(rec(ident, ts, format!("in{i} s{s} k{k}"), attrs, n));
                }
            }
            let bytes = write_object(&records, RlogConfig::default(), i as u64 + 1);
            let key = format!("spill/cluster-{i:04}.rlog");
            store
                .put(&key, bytes.clone(), PutOptions::default())
                .await
                .expect("put");
            keys.push(key);
            objects.push(bytes);
        }
        fixture_over(store, keys, objects).await
    }

    /// Each fragment's recorded window cost is [`fragment_cost`] of the
    /// pushed run-form batch, its cell tier and its run tier, replayed here
    /// over the same gathered blocks with a fresh builder; on a fixture whose
    /// constant cells are run-form, the costs sum to less than their
    /// expansions' would. The rows read back are the input rows.
    #[tokio::test]
    async fn fragment_costs_count_the_run_form_not_the_expansion() {
        let f = cluster_fixture().await;
        let (spilled, unit) = spill(&f, &params(u64::MAX, 1)).await;
        assert_eq!(spilled.groups, 1);
        let constant_cells = 6 * u64::from(CLUSTER_STREAMS) * CLUSTER_ROWS as u64 * 4;
        assert_eq!(spilled.run_tally.run_form_cells, constant_cells);
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "cluster",
        );

        let mut state = WorkerState {
            writer: None,
            builder: RunBatchBuilder::new(),
            gather: RunGatherConfig::default(),
            charges: SpillCharges::new(None, Arc::new(SpillMeter::default())),
            clock: StageClock::default(),
            tally: WorkerTally {
                stream_rows: vec![0; f.stream_ids.len()],
                rows: 0,
                overflow_rows: 0,
                column_pairs: ColumnPairs::default(),
                fetches: 0,
                blocks: 0,
                fragment_costs: FragmentCosts::new(),
                run_tally: RunTally::default(),
                stages: StageTimes::default(),
            },
            noted_scratch_bytes: 0,
        };
        let mut blocks = Vec::new();
        for (i, catalog) in f.catalogs.iter().enumerate() {
            let plan = plan_input(catalog, &f.stream_ids).expect("plan");
            let mut fetched = Vec::new();
            for (loc, _) in &plan.groups {
                fetched.push(
                    fetch_block(&*f.store, &catalog.object_key, loc, None)
                        .await
                        .expect("fetch"),
                );
            }
            blocks.extend(
                state
                    .decode_input(catalog, &plan, i, fetched, DEFAULT_COLUMN_PAIR_CAP)
                    .expect("decode"),
            );
        }
        let mut want = FragmentCosts::new();
        let mut expanded = 0u64;
        let mut builder = RunBatchBuilder::new();
        partition_group(
            &blocks,
            &f.stream_ids,
            &mut builder,
            &mut |key, pieces, rows, b| {
                let first = fragment_first_key(pieces, rows, b.cells()).expect("first key");
                want.insert((key.ordinal, first), fragment_cost(b));
                expanded +=
                    fragment_cost(&RunLogBatch::from_cells(b.to_columnar()?).expect("cells"));
                Ok(())
            },
        )
        .expect("partition");
        assert_eq!(spilled.fragment_costs, want);
        let recorded: u64 = spilled.fragment_costs.values().sum();
        assert!(
            recorded < expanded,
            "{recorded} bytes recorded, {expanded} expanded"
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    fn prop_spec() -> Spec {
        Spec {
            inputs: 12,
            streams: 9,
            block_records: 8,
            group_blocks: 2,
            max_columns: None,
        }
    }

    fn prop_fixture() -> &'static Fixture {
        static FIXTURE: std::sync::OnceLock<Fixture> = std::sync::OnceLock::new();
        FIXTURE.get_or_init(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(build(prop_spec()))
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        /// Whatever the group share, the worker count and the writer's
        /// buffer, every input row comes back in its stream in (canonical
        /// input, stored) order with its source row ordinal.
        #[test]
        fn rows_are_conserved_for_any_share_and_workers(
            share_inputs in prop_oneof![Just(0u64), 1u64..13, Just(u64::MAX)],
            workers in 1usize..5,
            buffer in prop_oneof![Just(1usize), Just(4096usize), Just(8 << 20)],
        ) {
            let f = prop_fixture();
            let share = input_estimate(f).saturating_mul(share_inputs);
            let mut p = params(share, workers);
            p.extent.buffer_budget_bytes = buffer;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            let (spilled, unit) = runtime.block_on(spill(f, &p));
            prop_assert_eq!(spilled.rows, f.catalogs.iter().map(|c| c.record_count).sum::<u64>());
            let got = per_stream(&read_back(&spilled), f.stream_ids.len());
            for (s, (g, w)) in got.iter().zip(&f.expected).enumerate() {
                let first = (0..g.len().max(w.len())).find(|&i| g.get(i) != w.get(i));
                let brief = |x: Option<&Seen>| x.map(|x| (x.input, x.source_row));
                prop_assert!(
                    first.is_none(),
                    "stream {} differs first at row {:?}: got {:?}, want {:?}",
                    s,
                    first,
                    brief(first.and_then(|i| g.get(i))),
                    brief(first.and_then(|i| w.get(i)))
                );
            }
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// A unit's defaults: the 512 MiB share, and one decode worker per core
    /// of the unit's share.
    #[test]
    fn unit_defaults_follow_the_core_share() {
        super::super::USABLE_CORES_OVERRIDE.with(|c| c.set(Some(12)));
        let config = CompactorConfig {
            unit_concurrency: 3,
            ..CompactorConfig::default()
        };
        let p = SpillParams::for_unit(&config);
        super::super::USABLE_CORES_OVERRIDE.with(|c| c.set(None));
        assert_eq!(p.decode_workers, 4);
        assert_eq!(p.group_memory_bytes, 512 << 20);
        assert_eq!(p.column_pair_cap, DEFAULT_COLUMN_PAIR_CAP);
    }

    /// The groups close before the input that would pass the share, hold at
    /// least one input, and cover the inputs in order.
    #[test]
    fn groups_cut_consecutive_inputs_at_the_share() {
        assert_eq!(plan_groups(&[4, 4, 4, 4, 4], 8), [0..2, 2..4, 4..5]);
        assert_eq!(plan_groups(&[9, 1, 9], 8), [0..1, 1..2, 2..3]);
        assert_eq!(plan_groups(&[3, 3, 3], u64::MAX), [0..3]);
        assert_eq!(plan_groups(&[3, 3], 0), [0..1, 1..2]);
        assert!(plan_groups(&[], 8).is_empty());
    }

    /// The inputs of [`window_spec`].
    const WINDOW_INPUTS: usize = 10;

    /// [`WINDOW_INPUTS`] inputs of one row group each.
    fn window_spec() -> Spec {
        Spec {
            inputs: WINDOW_INPUTS,
            streams: 6,
            block_records: 16,
            group_blocks: 64,
            max_columns: None,
        }
    }

    fn input_key(i: usize) -> String {
        format!("spill/input-{i:04}.rlog")
    }

    /// `f`'s objects on a [`FaultStore`] over a fresh [`CountingStore`].
    async fn gated_store(f: &Fixture) -> Arc<FaultStore<CountingStore>> {
        faulted_store(f, FaultPlan::empty()).await
    }

    /// `f`'s objects on a [`FaultStore`] under `plan`, over a fresh
    /// [`CountingStore`]. `plan` must let the PUTs through.
    async fn faulted_store(f: &Fixture, plan: FaultPlan) -> Arc<FaultStore<CountingStore>> {
        let store = FaultStore::new(CountingStore::default(), plan);
        for (catalog, bytes) in f.catalogs.iter().zip(&f.objects) {
            store
                .put(&catalog.object_key, bytes.clone(), PutOptions::default())
                .await
                .expect("put");
        }
        Arc::new(store)
    }

    /// A spill of `f` running on its own task against `store`.
    struct Spawned {
        task: tokio::task::JoinHandle<Result<Spilled, SpillError>>,
        unit: PathBuf,
        stop: Arc<LevelStop>,
    }

    fn spawn_spill(
        store: Arc<dyn ObjectStoreBackend>,
        f: &Fixture,
        config: CompactorConfig,
        params: SpillParams,
    ) -> Spawned {
        let allowance = Arc::new(ByteAllowance::new(u64::MAX));
        spawn_spill_with(store, f, config, params, allowance)
    }

    /// [`spawn_spill`] charging its extent writes to `allowance`.
    fn spawn_spill_with(
        store: Arc<dyn ObjectStoreBackend>,
        f: &Fixture,
        config: CompactorConfig,
        params: SpillParams,
        allowance: Arc<dyn ScratchAllowance>,
    ) -> Spawned {
        let unit = unit_dir();
        let stop = Arc::new(LevelStop::new(1));
        let (catalogs, stream_ids) = (Arc::clone(&f.catalogs), f.stream_ids.clone());
        let (dir, token) = (unit.clone(), Arc::clone(&stop));
        let task = tokio::spawn(async move {
            spill_inputs(
                &*store,
                &config,
                &catalogs,
                &stream_ids,
                &dir,
                &ranges_of(stream_ids.len(), 7),
                allowance,
                &params,
                &token,
            )
            .await
        });
        Spawned { task, unit, stop }
    }

    /// The keys of the GETs `gate` holds, in the order they were issued,
    /// once `want` are held and the spill's task has run until it parks.
    /// Gives up waiting after five seconds, so a spill that never issues
    /// `want` fails its caller's comparison instead of hanging.
    async fn held_keys(gate: &GateHandle, want: usize) -> Vec<String> {
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            gate.wait_until_held(want),
        )
        .await;
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        gate.held_details()
            .into_iter()
            .map(|(_, _, key)| key)
            .collect()
    }

    /// One worker over one group of [`WINDOW_INPUTS`] one-row-group inputs
    /// at `input_read_concurrency` 4 keeps four GETs in flight, the current
    /// input's and the next three inputs', in canonical order: four are
    /// held before any is released, and four again after each release while
    /// an input is left to issue.
    #[tokio::test]
    async fn a_worker_reads_the_next_inputs_ahead_while_it_decodes() {
        let f = build(window_spec()).await;
        for c in f.catalogs.iter() {
            let plan = plan_input(c, &f.stream_ids).expect("plan");
            assert_eq!(plan.groups.len(), 1, "{}: one row group", c.object_key);
        }
        let store = gated_store(&f).await;
        let gate = store.hold(
            Op::Get,
            Some("spill/input-".to_string()),
            Occurrence::Always,
        );
        let config = CompactorConfig {
            input_read_concurrency: 4,
            ..CompactorConfig::default()
        };
        let spawned = spawn_spill(
            Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
            &f,
            config,
            params(u64::MAX, 1),
        );
        for released in 0..WINDOW_INPUTS {
            let want: Vec<String> = (released..WINDOW_INPUTS.min(released + 4))
                .map(input_key)
                .collect();
            assert_eq!(
                held_keys(&gate, want.len()).await,
                want,
                "GETs held after {released} releases"
            );
            assert_eq!(gate.held_count(), want.len());
            let first = gate.held()[0];
            assert!(gate.release(first));
        }
        let spilled = spawned.task.await.expect("join").expect("spill");
        let got = store.inner().ranged();
        assert_eq!(got.len(), WINDOW_INPUTS, "{got:?}");
        assert_eq!(got.values().sum::<u64>(), WINDOW_INPUTS as u64);
        assert_eq!(spilled.fetches, WINDOW_INPUTS as u64);
        assert_eq!((spilled.groups, spilled.workers), (1, 1));
        // Inputs 1 to 4 are ahead while input 0 decodes. How many more a
        // decode still running lets in depends on when this test released
        // the next GET, so the figure is bounded here and pinned in the
        // tests that do not race a decode.
        let raws = input_raws(&f);
        assert!(
            (4..WINDOW_INPUTS).contains(&spilled.read_ahead_inputs_max),
            "{} inputs ahead",
            spilled.read_ahead_inputs_max
        );
        assert!(
            (raws[1..=4].iter().sum::<u64>()..=raws[1..].iter().sum::<u64>())
                .contains(&spilled.read_ahead_bytes_peak),
            "{} bytes ahead of {raws:?}",
            spilled.read_ahead_bytes_peak
        );
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "gated",
        );

        // The same group with nothing read ahead: every input priced at
        // zero, under its fetched bytes.
        let (plain, plain_unit) = spill_priced(&f, &params(u64::MAX, 1), |_, _| 0).await;
        assert_eq!(
            (
                plain.groups,
                plain.read_ahead_inputs_max,
                plain.read_ahead_bytes_peak
            ),
            (1, 0, 0)
        );
        let reference = f.store.ranged();
        assert_eq!(
            (reference.len(), reference.values().sum::<u64>()),
            (WINDOW_INPUTS, WINDOW_INPUTS as u64)
        );
        assert_eq!(
            (
                spilled.rows,
                &spilled.stream_rows,
                spilled.counters.fragments_written
            ),
            (
                plain.rows,
                &plain.stream_rows,
                plain.counters.fragments_written
            )
        );
        assert_eq!(written(&spilled), written(&plain));
        drop((spilled, plain));
        std::fs::remove_dir_all(&spawned.unit).expect("cleanup");
        std::fs::remove_dir_all(&plain_unit).expect("cleanup");
    }

    /// Each input's fetched bytes ([`InputPlan::raw`]), in canonical order.
    fn input_raws(f: &Fixture) -> Vec<u64> {
        f.catalogs
            .iter()
            .map(|c| plan_input(c, &f.stream_ids).expect("plan").raw)
            .collect()
    }

    /// A spill of `f` with each input's group price replaced by `price` of
    /// its index and its plan.
    async fn spill_priced(
        f: &Fixture,
        params: &SpillParams,
        price: impl Fn(usize, &InputPlan) -> u64,
    ) -> (Spilled, PathBuf) {
        let mut plans: Vec<InputPlan> = f
            .catalogs
            .iter()
            .map(|c| plan_input(c, &f.stream_ids).expect("plan"))
            .collect();
        for (i, plan) in plans.iter_mut().enumerate() {
            plan.estimate = price(i, plan);
        }
        let unit = unit_dir();
        let stop = LevelStop::new(1);
        let spilled = spill_planned(
            &*f.store,
            &CompactorConfig::default(),
            &f.catalogs,
            &f.stream_ids,
            &unit,
            &ranges_of(f.stream_ids.len(), 7),
            Arc::new(ByteAllowance::new(u64::MAX)),
            params,
            &stop,
            plans,
            tokio::time::Instant::now(),
        )
        .await
        .expect("spill");
        (spilled, unit)
    }

    /// What a spill wrote, fragment by fragment, for comparing two spills.
    fn written(spilled: &Spilled) -> Vec<(u32, usize, Vec<Piece>, Vec<Seen>)> {
        read_back(spilled)
            .into_iter()
            .map(|f| (f.ordinal, f.reader, f.pieces, f.rows))
            .collect()
    }

    /// With every GET taking a fixed delay `d` on a paused clock, one worker
    /// over one group of [`WINDOW_INPUTS`] inputs spends `d` per batch of
    /// `input_read_concurrency` GETs, not `d` per input: 3 `d` at 4, 1 at
    /// 32 and 10 at 1, where each GET is issued as the one before it lands.
    /// A decode takes no time on that clock (the current-thread runtime
    /// does not advance it while a blocking task runs), so the spill's
    /// wall time and its workers' fetch wait are exactly that.
    #[tokio::test(start_paused = true)]
    async fn fetches_of_a_group_overlap_on_the_clock() {
        let f = build(window_spec()).await;
        let delay = std::time::Duration::from_millis(40);
        f.store.set_delay(delay);
        // (input_read_concurrency, delays, inputs ahead at most)
        for (concurrency, delays, ahead) in [(4usize, 3u32, 7usize), (32, 1, 9), (1, 10, 1)] {
            let config = CompactorConfig {
                input_read_concurrency: concurrency,
                ..CompactorConfig::default()
            };
            let unit = unit_dir();
            let started = tokio::time::Instant::now();
            let spilled = spill_with(
                &f,
                &config,
                &params(u64::MAX, 1),
                &unit,
                Arc::new(ByteAllowance::new(u64::MAX)),
            )
            .await
            .expect("spill");
            let want = delay * delays;
            // hygiene-allow: wall-clock -- start_paused: elapsed() reads tokio's injected clock
            assert_eq!(started.elapsed(), want, "at {concurrency} GETs in flight");
            let want_ns = want.as_nanos() as u64;
            assert_eq!(
                (
                    spilled.spill_wall_ns,
                    spilled.fetch_wait_ns,
                    spilled.read_ahead_inputs_max
                ),
                (want_ns, want_ns, ahead),
                "at {concurrency} GETs in flight"
            );
            assert_eq!(spilled.fetches, WINDOW_INPUTS as u64);
            assert_rows(
                &per_stream(&read_back(&spilled), f.stream_ids.len()),
                &f.expected,
                "delayed",
            );
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    fn stage_sums(spilled: &Spilled) -> [u64; 3] {
        [
            spilled.decode_ns_sum,
            spilled.partition_ns_sum,
            spilled.push_ns_sum,
        ]
    }

    /// `params` with its stage timers on a [`StepClock`], and that clock.
    fn stepped(params: SpillParams) -> (SpillParams, Arc<StepClock>) {
        let steps = Arc::new(StepClock::new(std::time::Duration::from_nanos(1_009)));
        let clock = StageClock {
            steps: Some(Arc::clone(&steps)),
        };
        (SpillParams { clock, ..params }, steps)
    }

    /// The groups a spill of `f` at `share` cuts and the fragments it
    /// writes: one per stream with a row in a group, from the fixture's own
    /// rows.
    fn groups_and_fragments(f: &Fixture, share: u64) -> (u64, u64) {
        let plans: Vec<InputPlan> = f
            .catalogs
            .iter()
            .map(|c| plan_input(c, &f.stream_ids).expect("plan"))
            .collect();
        let estimates: Vec<u64> = plans.iter().map(|p| p.estimate).collect();
        let largest_raw = plans.iter().map(|p| p.raw).max().expect("inputs");
        let groups = plan_groups(&estimates, share - largest_raw);
        let fragments = groups
            .iter()
            .map(|group| {
                f.expected
                    .iter()
                    .filter(|rows| rows.iter().any(|r| group.contains(&(r.input as usize))))
                    .count() as u64
            })
            .sum();
        (groups.len() as u64, fragments)
    }

    /// Spill `f` at `share` under `on` with the stage timers on a
    /// [`StepClock`], and check each stage sum against the clock's step
    /// times the intervals the fixture gives that stage:
    ///
    /// - decode: one per input;
    /// - partition: one before each of a group's pushes and one after its
    ///   last, so one per fragment and one more per group;
    /// - push: one per fragment and one per writer finished, a writer per
    ///   worker.
    ///
    /// The clock is read twice per input, group, fragment and writer.
    async fn assert_stage_sums_are_exact(f: &Fixture, share: u64, on: SpillParams, label: &str) {
        let writers = on.decode_workers as u64;
        let inputs = f.catalogs.len() as u64;
        let (groups, fragments) = groups_and_fragments(f, share);
        assert_eq!((inputs, groups), (41, 19), "{label}");
        let (on, steps) = stepped(on);
        let (spilled, unit) = spill(f, &on).await;
        assert_eq!(
            (
                spilled.workers as u64,
                spilled.groups as u64,
                spilled.counters.fragments_written
            ),
            (writers, groups, fragments),
            "{label}: workers, groups and fragments"
        );
        let step = steps.step.as_nanos() as u64;
        assert_eq!(
            stage_sums(&spilled),
            [inputs, fragments + groups, fragments + writers].map(|n| n * step),
            "{label}: decode, partition and push at {step} ns a read, {fragments} fragments"
        );
        assert_eq!(
            steps.reads.load(Ordering::Relaxed),
            2 * (inputs + groups + fragments + writers),
            "{label}: clock reads"
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// One worker over the main fixture in 19 groups of two or three inputs,
    /// its stage timers on a clock that moves one step per read: each stage
    /// sum is exactly one step per interval of that stage
    /// ([`assert_stage_sums_are_exact`]), so every input, group and fragment
    /// and the writer's finish is counted, once and under its own stage.
    #[tokio::test]
    async fn one_workers_stage_sums_count_every_interval() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 2;
        assert_stage_sums_are_exact(&f, share, params(share, 1), "1 worker").await;
    }

    /// Four workers over the same groups, under a unit budget of 4 permits
    /// and of 1: the decode and partition sums are exactly the one worker's,
    /// and the push sum exceeds it by the three more writers finished, so
    /// every worker's time is in each sum.
    #[tokio::test]
    async fn four_workers_stage_sums_count_every_interval() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 2;
        for permits in [4usize, 1] {
            let (on, _) = budgeted(params(share, 4), Some(permits), StepProbe::counting());
            let label = format!("4 workers, {permits} permits");
            assert_stage_sums_are_exact(&f, share, on, &label).await;
        }
    }

    /// On the real clock, with one worker and with four, each under a unit
    /// budget of 4 permits and of 1: the three stage sums add to no more
    /// than the workers times the spill's wall time, since one worker's
    /// stages never overlap, and decode and partition add to no more than
    /// the time the budget measured inside its permits, so neither holds a
    /// wait for one (at 1 permit four workers wait for most of the spill).
    /// Load stretches both sides of each bound alike. That nothing is
    /// missing from the sums is the exact tests' claim, not this one's.
    #[tokio::test]
    async fn stage_sums_stay_within_the_wall_time_and_the_permits_busy_time() {
        let f = build(main_spec()).await;
        let share = input_estimate(&f) * 2;
        for (workers, permits) in [(1usize, 4usize), (1, 1), (4, 4), (4, 1)] {
            let (on, _) = budgeted(params(share, workers), Some(permits), StepProbe::counting());
            let (spilled, unit) = spill(&f, &on).await;
            assert_eq!((spilled.workers, spilled.groups), (workers, 19));
            let cpu = on.cpu.snapshot();
            let sums = stage_sums(&spilled);
            let wall = spilled.spill_wall_ns;
            assert!(
                sums.iter().sum::<u64>() <= workers as u64 * wall,
                "{workers} workers, {permits} permits: {sums:?} past {workers} times {wall}"
            );
            assert!(
                sums[0] + sums[1] <= cpu.busy_ns,
                "{workers} workers, {permits} permits: {sums:?} hold more than the steps' {cpu:?}"
            );
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// A store that takes 40 ms per GET, one GET at a time, on a paused
    /// clock that only the store's delay moves: the ten delays are the
    /// spill's whole wall time and its fetch wait, and none of the three
    /// stage sums holds any of them. With no delay all five are zero.
    #[tokio::test(start_paused = true)]
    async fn a_slow_fetch_raises_the_fetch_wait_and_no_stage_sum() {
        let f = build(window_spec()).await;
        let config = CompactorConfig {
            input_read_concurrency: 1,
            ..CompactorConfig::default()
        };
        for (delay_ms, delayed) in [(0u64, 0u64), (40, WINDOW_INPUTS as u64)] {
            let delay = std::time::Duration::from_millis(delay_ms);
            f.store.set_delay(delay);
            let unit = unit_dir();
            let spilled = spill_with(
                &f,
                &config,
                &params(u64::MAX, 1),
                &unit,
                Arc::new(ByteAllowance::new(u64::MAX)),
            )
            .await
            .expect("spill");
            assert_eq!(f.store.delayed.load(Ordering::Relaxed), delayed);
            let waited = delay.as_nanos() as u64 * delayed;
            assert_eq!(
                (spilled.spill_wall_ns, spilled.fetch_wait_ns),
                (waited, waited)
            );
            assert_eq!(stage_sums(&spilled), [0, 0, 0], "at {delay:?} per GET");
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// The cap on GETs in flight spans the inputs of a window. Over one
    /// group of 41 inputs of two or more row groups each, 120 in all, with
    /// every GET taking a fixed delay on a paused clock, one worker at
    /// `input_read_concurrency` 3 never has more than 3 GETs in flight,
    /// issues each row group's GET once, and takes one delay per 3 row
    /// groups, 40 delays. A `metadata_read_concurrency` above or below that
    /// changes none of it.
    ///
    /// Fails against a worker capped at the metadata read width.
    #[tokio::test(start_paused = true)]
    async fn the_request_cap_spans_the_inputs_of_a_window() {
        let f = build(main_spec()).await;
        let row_groups: usize = f
            .catalogs
            .iter()
            .map(|c| {
                let plan = plan_input(c, &f.stream_ids).expect("plan");
                assert!(plan.groups.len() >= 2, "{}", c.object_key);
                assert!(plan.raw <= plan.estimate, "{}", c.object_key);
                plan.groups.len()
            })
            .sum();
        assert_eq!(row_groups, 120, "the fixture's row groups");
        let delay = std::time::Duration::from_millis(40);
        f.store.set_delay(delay);
        for metadata_read_concurrency in [None, Some(1), Some(64)] {
            let what = format!("metadata_read_concurrency {metadata_read_concurrency:?}");
            let config = CompactorConfig {
                input_read_concurrency: 3,
                metadata_read_concurrency,
                ..CompactorConfig::default()
            };
            f.store.reset();
            let unit = unit_dir();
            let started = tokio::time::Instant::now();
            let spilled = spill_with(
                &f,
                &config,
                &params(u64::MAX, 1),
                &unit,
                Arc::new(ByteAllowance::new(u64::MAX)),
            )
            .await
            .expect("spill");
            // hygiene-allow: wall-clock -- start_paused: elapsed() reads tokio's injected clock
            assert_eq!(started.elapsed(), delay * 40, "{what}");
            assert_eq!(f.store.flying_max(), 3, "{what}");
            let got = f.store.ranged();
            assert_eq!(
                (got.len(), got.values().sum::<u64>(), spilled.fetches),
                (row_groups, row_groups as u64, row_groups as u64),
                "{what}"
            );
            assert_eq!((spilled.groups, spilled.workers), (1, 1), "{what}");
            assert_rows(
                &per_stream(&read_back(&spilled), f.stream_ids.len()),
                &f.expected,
                &what,
            );
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// The group share bounds the window and the carry. Over six inputs of
    /// one estimate `E`, one row group each and at most `R` fetched bytes,
    /// a share of `k E + R` cuts groups of `k` inputs, and one worker has
    /// the other `k - 1` inputs of its group ahead and the next group's
    /// first input carried: 4, 2 and 1 inputs ahead at `k` of 4, 2 and 1,
    /// with 1, 2 and 5 inputs carried. A share of `4 E` cuts groups of 3,
    /// since the plan keeps `R` back, and one of `E` cuts groups of one
    /// input and carries nothing, since the group's price leaves no room in
    /// the share. The bytes ahead are the fetched bytes of the largest such
    /// set, within the share less the current input's estimate.
    #[tokio::test]
    async fn the_group_share_bounds_the_inputs_read_ahead() {
        let f = cluster_fixture().await;
        let plans: Vec<InputPlan> = f
            .catalogs
            .iter()
            .map(|c| plan_input(c, &f.stream_ids).expect("plan"))
            .collect();
        let estimate = plans[0].estimate;
        for plan in &plans {
            assert_eq!((plan.estimate, plan.groups.len()), (estimate, 1));
            assert!(plan.raw <= plan.estimate, "{plan:?}");
        }
        let largest_raw = plans.iter().map(|p| p.raw).max().expect("inputs");
        let estimates = vec![estimate; plans.len()];
        // (share, groups, inputs ahead at most, inputs carried)
        for (share, groups, ahead, carried) in [
            (estimate * 4 + largest_raw, 2usize, 4usize, 1usize),
            (estimate * 2 + largest_raw, 3, 2, 2),
            (estimate + largest_raw, 6, 1, 5),
            (estimate * 4, 2, 3, 1),
            (estimate, 6, 0, 0),
        ] {
            let (spilled, unit) = spill(&f, &params(share, 1)).await;
            let cut = plan_groups(&estimates, share - largest_raw);
            let bytes = cut
                .iter()
                .enumerate()
                .map(|(g, group)| {
                    let window: u64 = plans[group.start + 1..group.end]
                        .iter()
                        .map(|p| p.raw)
                        .sum();
                    let carry = match cut.get(g + 1) {
                        Some(next) if carried > 0 => plans[next.start].raw,
                        _ => 0,
                    };
                    window + carry
                })
                .max()
                .expect("groups");
            assert_eq!(
                (
                    spilled.groups,
                    spilled.read_ahead_inputs_max,
                    spilled.read_ahead_bytes_peak,
                    spilled.carry_inputs
                ),
                (groups, ahead, bytes, carried),
                "a share of {share} at an estimate of {estimate}"
            );
            assert!(bytes <= share - estimate, "{bytes} ahead of {share}");
            assert_eq!(bytes == 0, ahead == 0);
            // The share prices decoded bytes. A group of two or more inputs
            // holds its charges within it, the carry's included. A group
            // of one input holds its own fetched bytes beside its whole
            // estimate, carry or none, so its peak is within the share
            // plus one input's fetched bytes.
            let room = if spilled.groups == plans.len() {
                share + largest_raw
            } else {
                share
            };
            assert!(
                spilled.peak_tracked_bytes <= room,
                "a peak of {} at a share of {share}",
                spilled.peak_tracked_bytes
            );
            assert_rows(
                &per_stream(&read_back(&spilled), f.stream_ids.len()),
                &f.expected,
                "share",
            );
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// [`admit_ahead`]: an input enters the window while its fetched bytes
    /// are within its estimate and the window's, with it, within the
    /// window's estimates, with it.
    #[test]
    fn an_input_is_admitted_ahead_within_its_estimate() {
        // (ahead_raw, ahead_estimate, raw, estimate), admitted
        let table = [
            ((0, 0, 0, 0), true),
            ((0, 0, 5, 5), true),
            ((0, 0, 4, 5), true),
            // Over its own estimate, alone and behind inputs with slack.
            ((0, 0, 6, 5), false),
            ((1, 100, 6, 5), false),
            // The window at its estimates, then over them by one byte, then
            // back within them through the input's own slack.
            ((10, 10, 5, 5), true),
            ((11, 10, 5, 5), false),
            ((11, 10, 4, 5), true),
            ((u64::MAX, u64::MAX, 1, 1), true),
            ((0, 0, u64::MAX, u64::MAX), true),
            ((0, 0, u64::MAX, u64::MAX - 1), false),
        ];
        for ((ahead_raw, ahead_estimate, raw, estimate), want) in table {
            assert_eq!(
                admit_ahead(ahead_raw, ahead_estimate, raw, estimate),
                want,
                "{raw} of {estimate} behind {ahead_raw} of {ahead_estimate}"
            );
        }
    }

    /// An input whose fetched bytes pass its group price is not fetched
    /// ahead, and nor is any input behind it: with input 2 of ten priced one
    /// byte under its fetched bytes in one group, the worker has input 1
    /// ahead of input 0, nothing ahead of input 1, and inputs 3 to 9 ahead
    /// of input 2 once that is its current input.
    #[tokio::test]
    async fn an_input_over_its_estimate_waits_for_its_turn() {
        let f = build(window_spec()).await;
        let raws = input_raws(&f);
        let (spilled, unit) = spill_priced(&f, &params(u64::MAX, 1), |i, plan| {
            assert!(plan.raw <= plan.estimate, "input {i}: {plan:?}");
            if i == 2 { plan.raw - 1 } else { plan.estimate }
        })
        .await;
        assert_eq!(
            (
                spilled.groups,
                spilled.read_ahead_inputs_max,
                spilled.read_ahead_bytes_peak
            ),
            (1, 7, raws[3..].iter().sum::<u64>())
        );
        assert_eq!(spilled.fetches, WINDOW_INPUTS as u64);
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "priced",
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// A stop between two inputs drops the window. With inputs 1 to 4 in
    /// flight behind input 0's decode, the level's stop token is set and
    /// input 1's GET released: the spill returns the stop, the tracker's
    /// live terms are zero, the three GETs still in flight never reach the
    /// store, no further GET was issued and the writer's directory is gone.
    #[tokio::test]
    async fn a_stop_between_inputs_drops_the_window_and_its_charges() {
        let f = build(window_spec()).await;
        let raws = input_raws(&f);
        let store = gated_store(&f).await;
        let gate = store.hold(
            Op::Get,
            Some("spill/input-".to_string()),
            Occurrence::Always,
        );
        let tracker = MergeMemoryTracker::new();
        let config = CompactorConfig {
            input_read_concurrency: 4,
            merge_memory_tracker: Some(tracker.clone()),
            ..CompactorConfig::default()
        };
        let spawned = spawn_spill(
            Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
            &f,
            config,
            params(u64::MAX, 1),
        );
        let keys = |inputs: Range<usize>| inputs.map(input_key).collect::<Vec<_>>();
        assert_eq!(held_keys(&gate, 4).await, keys(0..4));
        assert_eq!(
            tracker.live_bytes().fetched,
            raws[..4].iter().sum::<u64>(),
            "an input's fetched bytes are charged when it enters the window"
        );
        assert!(gate.release(gate.held()[0]));
        assert_eq!(held_keys(&gate, 4).await, keys(1..5));
        assert!(tracker.live_bytes().fetched >= raws[1..5].iter().sum::<u64>());

        spawned.stop.fail(MaintainError::ClaimLost {
            at: "deadline_between_levels",
        });
        assert!(gate.release(gate.held()[0]));
        let result = spawned.task.await.expect("join");
        assert!(
            matches!(
                &result,
                Err(SpillError::Maintain(MaintainError::Invariant(m)))
                    if m.contains("stopped by another worker")
            ),
            "{result:?}"
        );
        let live = tracker.live_bytes();
        assert_eq!((live.fetched, live.decoded, live.pass_rows), (0, 0, 0));

        let dropped = gate.held_details();
        assert_eq!(
            dropped
                .iter()
                .map(|(_, _, key)| key.clone())
                .collect::<Vec<_>>(),
            keys(2..5),
            "no GET was issued after the stop"
        );
        for (id, ..) in dropped {
            assert!(gate.release(id));
        }
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        let mut reached: Vec<String> = store
            .inner()
            .ranged()
            .into_iter()
            .map(|((key, ..), n)| {
                assert_eq!(n, 1, "{key}");
                key
            })
            .collect();
        reached.sort();
        assert_eq!(reached, keys(0..2), "the dropped GETs reached the store");
        assert_eq!(std::fs::read_dir(&spawned.unit).expect("unit").count(), 0);
        std::fs::remove_dir_all(&spawned.unit).expect("cleanup");
    }

    fn cluster_key(i: usize) -> String {
        format!("spill/cluster-{i:04}.rlog")
    }

    /// A gate on every GET of [`cluster_fixture`]'s inputs.
    fn cluster_gate(store: &FaultStore<CountingStore>) -> GateHandle {
        store.hold(
            Op::Get,
            Some("spill/cluster-".to_string()),
            Occurrence::Always,
        )
    }

    /// The group share that cuts [`cluster_fixture`]'s six inputs into
    /// groups of `inputs` and leaves room for a carry: `inputs` estimates
    /// and the largest input's fetched bytes.
    fn cluster_share(f: &Fixture, inputs: u64) -> u64 {
        let largest_raw = input_raws(f).into_iter().max().expect("inputs");
        input_estimate(f) * inputs + largest_raw
    }

    /// The tracker's live fetched bytes once they are `want`, or what they
    /// are after five seconds of waiting for a decode on the blocking pool
    /// to release its input.
    async fn fetched_settles(tracker: &MergeMemoryTracker, want: u64) -> u64 {
        for _ in 0..5_000 {
            if tracker.live_bytes().fetched == want {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        tracker.live_bytes().fetched
    }

    /// [`admit_carry`]: the next group's first input is carried while its
    /// fetched bytes are within its own estimate and, added to the current
    /// group's price, within the share.
    #[test]
    fn an_input_is_carried_within_its_estimate_and_the_share() {
        // (group_estimate, share, raw, estimate), admitted
        let table = [
            ((0, 0, 0, 0), true),
            ((10, 15, 5, 5), true),
            ((10, 15, 4, 5), true),
            // Over its own estimate, with room left in the share.
            ((10, 100, 6, 5), false),
            // One byte past the share, from the group and from the share.
            ((11, 15, 5, 5), false),
            ((10, 14, 5, 5), false),
            // A group priced at the whole share leaves room for nothing.
            ((15, 15, 1, 1), false),
            ((15, 15, 0, 0), true),
            ((u64::MAX, u64::MAX, 1, 1), true),
        ];
        for ((group_estimate, share, raw, estimate), want) in table {
            assert_eq!(
                admit_carry(group_estimate, share, raw, estimate),
                want,
                "{raw} of {estimate} beside {group_estimate} of {share}"
            );
        }
    }

    /// While a group's last input decodes, the worker has the next group's
    /// first input in flight and nothing else. One worker over three groups
    /// of two inputs at `input_read_concurrency` 4, every GET gated: the
    /// GETs of inputs 0 and 1 and of input 2, the next group's first, are
    /// held before any is released. With input 0 decoded, the runtime's one
    /// blocking thread parked and input 1 released, input 1's decode is
    /// handed to the pool and cannot finish: the only GET held is input
    /// 2's, charged beside input 1's bytes. Once the decode runs, group 1
    /// starts from that GET, with input 3 and input 4, the last group's
    /// first, behind it. Two inputs are carried, each row group is fetched
    /// once and every row comes back.
    #[test]
    fn a_worker_fetches_the_next_groups_first_input_while_it_decodes() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let f = cluster_fixture().await;
            let raws = input_raws(&f);
            let store = gated_store(&f).await;
            let gate = cluster_gate(&store);
            let tracker = MergeMemoryTracker::new();
            let config = CompactorConfig {
                input_read_concurrency: 4,
                merge_memory_tracker: Some(tracker.clone()),
                ..CompactorConfig::default()
            };
            let spawned = spawn_spill(
                Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
                &f,
                config,
                params(cluster_share(&f, 2), 1),
            );
            let keys = |inputs: Range<usize>| inputs.map(cluster_key).collect::<Vec<_>>();
            let reached = || {
                let mut keys: Vec<String> = store
                    .inner()
                    .ranged()
                    .into_iter()
                    .map(|((key, ..), n)| {
                        assert_eq!(n, 1, "{key}");
                        key
                    })
                    .collect();
                keys.sort();
                keys
            };
            assert_eq!(held_keys(&gate, 3).await, keys(0..3));
            assert_eq!(tracker.live_bytes().fetched, raws[..3].iter().sum::<u64>());

            // Input 0 decodes and gives back its fetched bytes.
            assert!(gate.release(gate.held()[0]));
            let ahead = raws[1] + raws[2];
            assert_eq!(fetched_settles(&tracker, ahead).await, ahead);
            assert_eq!(held_keys(&gate, 2).await, keys(1..3));

            // Input 1's decode queues behind a job that holds the pool's
            // one thread, so the worker stays parked on it.
            let (unpark, parked) = std::sync::mpsc::channel::<()>();
            let parking = tokio::task::spawn_blocking(move || parked.recv().is_ok());
            assert!(gate.release(gate.held()[0]));
            assert_eq!(
                held_keys(&gate, 1).await,
                keys(2..3),
                "GETs held while the group's last input decodes"
            );
            assert_eq!(reached(), keys(0..2));
            assert_eq!(tracker.live_bytes().fetched, ahead);

            unpark.send(()).expect("unpark");
            assert!(parking.await.expect("join"));
            assert_eq!(held_keys(&gate, 3).await, keys(2..5));
            assert_eq!(
                tracker.live_bytes().fetched,
                raws[2..5].iter().sum::<u64>(),
                "the carried input stays charged as the next window's first"
            );
            assert!(gate.release(gate.held()[0]));
            assert!(gate.release(gate.held()[0]));
            assert_eq!(held_keys(&gate, 2).await, keys(4..6));
            assert!(gate.release(gate.held()[0]));
            assert!(gate.release(gate.held()[0]));

            let spilled = spawned.task.await.expect("join").expect("spill");
            assert_eq!(
                (
                    spilled.groups,
                    spilled.workers,
                    spilled.carry_inputs,
                    spilled.fetches
                ),
                (3, 1, 2, 6)
            );
            assert_eq!(reached(), keys(0..6));
            let live = tracker.live_bytes();
            assert_eq!((live.fetched, live.decoded, live.pass_rows), (0, 0, 0));
            assert_rows(
                &per_stream(&read_back(&spilled), f.stream_ids.len()),
                &f.expected,
                "carried",
            );
            drop(spilled);
            std::fs::remove_dir_all(&spawned.unit).expect("cleanup");
        });
    }

    /// A group is claimed ahead only while a GET is free under the cap. One
    /// worker over groups of two inputs at `input_read_concurrency` 2 has
    /// inputs 0 and 1 in flight and charged and nothing else: input 2, the
    /// next group's first, is neither fetched nor charged. Once input 0 has
    /// landed and decoded, input 2's GET is held behind input 1's and its
    /// bytes are charged. Two inputs are carried over the three groups.
    #[tokio::test]
    async fn a_group_is_claimed_ahead_only_while_a_get_is_free() {
        let f = cluster_fixture().await;
        let raws = input_raws(&f);
        let store = gated_store(&f).await;
        let gate = cluster_gate(&store);
        let tracker = MergeMemoryTracker::new();
        let config = CompactorConfig {
            input_read_concurrency: 2,
            merge_memory_tracker: Some(tracker.clone()),
            ..CompactorConfig::default()
        };
        let spawned = spawn_spill(
            Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
            &f,
            config,
            params(cluster_share(&f, 2), 1),
        );
        let keys = |inputs: Range<usize>| inputs.map(cluster_key).collect::<Vec<_>>();
        assert_eq!(held_keys(&gate, 2).await, keys(0..2));
        assert_eq!(tracker.live_bytes().fetched, raws[..2].iter().sum::<u64>());

        assert!(gate.release(gate.held()[0]));
        let ahead = raws[1] + raws[2];
        assert_eq!(fetched_settles(&tracker, ahead).await, ahead);
        assert_eq!(held_keys(&gate, 2).await, keys(1..3));

        while !spawned.task.is_finished() {
            for id in gate.held() {
                assert!(gate.release(id));
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let spilled = spawned.task.await.expect("join").expect("spill");
        assert_eq!(
            (spilled.groups, spilled.carry_inputs, spilled.fetches),
            (3, 2, 6)
        );
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "claimed under the cap",
        );
        drop(spilled);
        std::fs::remove_dir_all(&spawned.unit).expect("cleanup");
    }

    /// A scratch allowance that admits every write and, once armed, holds
    /// the next one until `release` gets a message or loses its sender.
    struct HeldAllowance {
        armed: AtomicBool,
        entered: tokio::sync::Notify,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl HeldAllowance {
        /// Whether a write is held, waiting up to five seconds for one.
        async fn holds_a_write(&self) -> bool {
            tokio::time::timeout(std::time::Duration::from_secs(5), self.entered.notified())
                .await
                .is_ok()
        }
    }

    impl ScratchAllowance for HeldAllowance {
        fn charge(&self, _bytes: u64) -> bool {
            if self.armed.swap(false, Ordering::AcqRel) {
                self.entered.notify_one();
                let _ = self.release.lock().expect("lock").recv();
            }
            true
        }
    }

    /// The carry's GET advances while its worker is parked on a group's
    /// push. One worker over groups of two inputs, every extent write
    /// charged at once, has inputs 0 and 1 decoded and its push of group 0
    /// held inside the scratch allowance, with input 2's GET, the carry,
    /// the only one held. Released, that GET reaches the store while the
    /// push is still held. Once the push returns, group 1 starts from the
    /// carried input, with input 3 and the next carry, input 4, in flight.
    #[tokio::test]
    async fn the_carry_is_fetched_while_its_worker_pushes() {
        let f = cluster_fixture().await;
        let raws = input_raws(&f);
        let store = gated_store(&f).await;
        let gate = cluster_gate(&store);
        let tracker = MergeMemoryTracker::new();
        let config = CompactorConfig {
            input_read_concurrency: 4,
            merge_memory_tracker: Some(tracker.clone()),
            ..CompactorConfig::default()
        };
        let (release, held) = std::sync::mpsc::channel::<()>();
        let allowance = Arc::new(HeldAllowance {
            armed: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: Mutex::new(held),
        });
        let mut spill_params = params(cluster_share(&f, 2), 1);
        spill_params.extent.buffer_budget_bytes = 1;
        let spawned = spawn_spill_with(
            Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
            &f,
            config,
            spill_params,
            Arc::clone(&allowance) as Arc<dyn ScratchAllowance>,
        );
        let keys = |inputs: Range<usize>| inputs.map(cluster_key).collect::<Vec<_>>();
        let reached = || {
            let mut keys: Vec<String> = store
                .inner()
                .ranged()
                .into_iter()
                .map(|((key, ..), _)| key)
                .collect();
            keys.sort();
            keys
        };
        assert_eq!(held_keys(&gate, 3).await, keys(0..3));

        allowance.armed.store(true, Ordering::Release);
        assert!(gate.release(gate.held()[0]));
        assert!(gate.release(gate.held()[0]));
        assert!(
            allowance.holds_a_write().await,
            "group 0's push charged no extent write"
        );
        assert_eq!(held_keys(&gate, 1).await, keys(2..3));
        assert_eq!(reached(), keys(0..2));

        assert!(gate.release(gate.held()[0]));
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            reached(),
            keys(0..3),
            "the carry's GET reached the store during the push"
        );
        assert_eq!(gate.held_count(), 0, "no GET was issued during the push");
        assert_eq!(tracker.live_bytes().fetched, raws[2]);

        release.send(()).expect("release the push");
        assert_eq!(held_keys(&gate, 2).await, keys(3..5));
        assert!(gate.release(gate.held()[0]));
        assert!(gate.release(gate.held()[0]));
        assert_eq!(held_keys(&gate, 1).await, keys(5..6));
        assert!(gate.release(gate.held()[0]));
        let spilled = spawned.task.await.expect("join").expect("spill");
        assert_eq!(
            (spilled.groups, spilled.carry_inputs, spilled.fetches),
            (3, 2, 6)
        );
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "pushed",
        );
        drop(spilled);
        std::fs::remove_dir_all(&spawned.unit).expect("cleanup");
    }

    /// One worker over six groups of one input each, every GET taking a
    /// fixed delay `d` of 40 ms on a paused clock. The worker fetches each
    /// group's first input with the group before it, so the GETs land two
    /// at a time: the spill's wall time and its fetch wait are exactly 3
    /// `d`, 120 ms, with five inputs carried and two GETs in flight at
    /// most. With no carry each input is waited for in turn, 6 `d`. At
    /// `input_read_concurrency` 1 the carry's GET waits for the current
    /// input's, so the spill takes 6 `d`, 240 ms, with the same five inputs
    /// carried, and the store never has two GETs in flight.
    #[tokio::test(start_paused = true)]
    async fn the_next_groups_first_fetch_overlaps_on_the_clock() {
        let f = cluster_fixture().await;
        let share = cluster_share(&f, 1);
        let delay = std::time::Duration::from_millis(40);
        f.store.set_delay(delay);
        // (input_read_concurrency, delays, GETs in flight at most)
        for (concurrency, delays, flying) in [(32usize, 3u32, 2usize), (1, 6, 1)] {
            f.store.reset();
            let config = CompactorConfig {
                input_read_concurrency: concurrency,
                ..CompactorConfig::default()
            };
            let unit = unit_dir();
            let started = tokio::time::Instant::now();
            let spilled = spill_with(
                &f,
                &config,
                &params(share, 1),
                &unit,
                Arc::new(ByteAllowance::new(u64::MAX)),
            )
            .await
            .expect("spill");
            let want = delay * delays;
            // hygiene-allow: wall-clock -- start_paused: elapsed() reads tokio's injected clock
            assert_eq!(started.elapsed(), want, "at {concurrency} GETs in flight");
            let want_ns = want.as_nanos() as u64;
            assert_eq!(
                (
                    spilled.spill_wall_ns,
                    spilled.fetch_wait_ns,
                    spilled.groups,
                    spilled.carry_inputs,
                    spilled.read_ahead_inputs_max
                ),
                (want_ns, want_ns, 6, 5, 1),
                "at {concurrency} GETs in flight"
            );
            assert_eq!(
                f.store.flying_max(),
                flying,
                "at {concurrency} GETs in flight"
            );
            let got = f.store.ranged();
            assert_eq!(
                (got.len(), got.values().sum::<u64>(), spilled.fetches),
                (6, 6, 6)
            );
            assert_rows(
                &per_stream(&read_back(&spilled), f.stream_ids.len()),
                &f.expected,
                "carried on the clock",
            );
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// An input whose fetched bytes pass its group price is not carried,
    /// as it is not fetched ahead inside a group. The six one-input groups
    /// of the test above with input 1 priced one byte under its fetched
    /// bytes: the worker waits for input 0 alone, fetches input 1 once it
    /// is its current input and carries inputs 2 to 5, four inputs, in
    /// exactly 4 delays, 160 ms, where five inputs carried take 3.
    #[tokio::test(start_paused = true)]
    async fn an_input_over_its_estimate_is_not_carried() {
        let f = cluster_fixture().await;
        let delay = std::time::Duration::from_millis(40);
        f.store.set_delay(delay);
        let (spilled, unit) = spill_priced(&f, &params(cluster_share(&f, 1), 1), |i, plan| {
            assert!(plan.raw <= plan.estimate, "input {i}: {plan:?}");
            if i == 1 { plan.raw - 1 } else { plan.estimate }
        })
        .await;
        let want_ns = (delay * 4).as_nanos() as u64;
        assert_eq!(
            (
                spilled.spill_wall_ns,
                spilled.fetch_wait_ns,
                spilled.groups,
                spilled.carry_inputs
            ),
            (want_ns, want_ns, 6, 4)
        );
        assert_eq!(spilled.fetches, 6);
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "priced carry",
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// The cap on GETs in flight spans a window and the carry beside it.
    /// Over 41 inputs of two or more row groups each, 120 in all, cut into
    /// 11 groups, with every GET taking a fixed delay on a paused clock,
    /// one worker at `input_read_concurrency` 3 carries the first input of
    /// every group after the first, never has more than 3 GETs in flight,
    /// issues each row group's GET once, and so takes no fewer than one
    /// delay per 3 row groups, 40 delays.
    #[tokio::test(start_paused = true)]
    async fn the_request_cap_spans_the_window_and_the_carry() {
        let f = build(main_spec()).await;
        let plans: Vec<InputPlan> = f
            .catalogs
            .iter()
            .map(|c| plan_input(c, &f.stream_ids).expect("plan"))
            .collect();
        for plan in &plans {
            assert!(plan.groups.len() >= 2 && plan.raw <= plan.estimate);
        }
        let row_groups: usize = plans.iter().map(|p| p.groups.len()).sum();
        assert_eq!(row_groups, 120, "the fixture's row groups");
        let largest_raw = plans.iter().map(|p| p.raw).max().expect("inputs");
        let share = input_estimate(&f) * 3 + largest_raw;
        let delay = std::time::Duration::from_millis(40);
        f.store.set_delay(delay);
        let config = CompactorConfig {
            input_read_concurrency: 3,
            ..CompactorConfig::default()
        };
        let unit = unit_dir();
        let started = tokio::time::Instant::now();
        let spilled = spill_with(
            &f,
            &config,
            &params(share, 1),
            &unit,
            Arc::new(ByteAllowance::new(u64::MAX)),
        )
        .await
        .expect("spill");
        assert_eq!(f.store.flying_max(), 3);
        let estimates: Vec<u64> = plans.iter().map(|p| p.estimate).collect();
        assert_eq!(plan_groups(&estimates, share - largest_raw).len(), 11);
        assert_eq!(
            (spilled.groups, spilled.workers, spilled.carry_inputs),
            (11, 1, 10)
        );
        let got = f.store.ranged();
        assert_eq!(
            (got.len(), got.values().sum::<u64>(), spilled.fetches),
            (row_groups, row_groups as u64, row_groups as u64)
        );
        // hygiene-allow: wall-clock -- start_paused: elapsed() reads tokio's injected clock
        assert!(started.elapsed() >= delay * 40, "{:?}", started.elapsed());
        assert!(spilled.peak_tracked_bytes <= share);
        assert_rows(
            &per_stream(&read_back(&spilled), f.stream_ids.len()),
            &f.expected,
            "capped carry",
        );
        drop(spilled);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// The last `workers - 1` groups are not claimed ahead. Three workers
    /// over three groups each take one group, so each worker's reader holds
    /// fragments and no input is carried; over six groups a worker claims
    /// ahead, and every row comes back either way.
    #[tokio::test]
    async fn a_worker_leaves_the_last_groups_to_the_other_workers() {
        let f = cluster_fixture().await;
        for (share_inputs, groups) in [(2u64, 3usize), (1, 6)] {
            let (spilled, unit) = spill(&f, &params(cluster_share(&f, share_inputs), 3)).await;
            assert_eq!((spilled.groups, spilled.workers), (groups, 3));
            let frags = read_back(&spilled);
            if groups == 3 {
                assert_eq!(spilled.carry_inputs, 0);
                for w in 0..3 {
                    assert!(frags.iter().any(|fr| fr.reader == w), "worker {w}");
                }
            } else {
                assert!(
                    (1..=4).contains(&spilled.carry_inputs),
                    "{} inputs carried",
                    spilled.carry_inputs
                );
            }
            assert_rows(
                &per_stream(&frags, f.stream_ids.len()),
                &f.expected,
                "three workers",
            );
            drop(spilled);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// A stop drops the carry with the window. One worker over groups of
    /// two inputs at `input_read_concurrency` 4 has inputs 0 and 1 in
    /// flight and input 2, the next group's first, carried, all three
    /// charged. The level's stop token is set and input 0's GET released:
    /// the spill returns the stop, the tracker's live terms are zero, the
    /// GETs of inputs 1 and 2 never reach the store, no further GET was
    /// issued and the writer's directory is gone.
    #[tokio::test]
    async fn a_stop_drops_the_carry_and_its_charges() {
        let f = cluster_fixture().await;
        let raws = input_raws(&f);
        let store = gated_store(&f).await;
        let gate = cluster_gate(&store);
        let tracker = MergeMemoryTracker::new();
        let config = CompactorConfig {
            input_read_concurrency: 4,
            merge_memory_tracker: Some(tracker.clone()),
            ..CompactorConfig::default()
        };
        let spawned = spawn_spill(
            Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
            &f,
            config,
            params(cluster_share(&f, 2), 1),
        );
        let keys = |inputs: Range<usize>| inputs.map(cluster_key).collect::<Vec<_>>();
        assert_eq!(held_keys(&gate, 3).await, keys(0..3));
        assert_eq!(
            tracker.live_bytes().fetched,
            raws[..3].iter().sum::<u64>(),
            "the carried input's fetched bytes are charged with the group's"
        );

        spawned.stop.fail(MaintainError::ClaimLost {
            at: "deadline_between_levels",
        });
        assert!(gate.release(gate.held()[0]));
        let result = spawned.task.await.expect("join");
        assert!(
            matches!(
                &result,
                Err(SpillError::Maintain(MaintainError::Invariant(m)))
                    if m.contains("stopped by another worker")
            ),
            "{result:?}"
        );
        let live = tracker.live_bytes();
        assert_eq!((live.fetched, live.decoded, live.pass_rows), (0, 0, 0));

        let dropped = gate.held_details();
        assert_eq!(
            dropped
                .iter()
                .map(|(_, _, key)| key.clone())
                .collect::<Vec<_>>(),
            keys(1..3),
            "no GET was issued after the stop"
        );
        for (id, ..) in dropped {
            assert!(gate.release(id));
        }
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        let reached: Vec<String> = store
            .inner()
            .ranged()
            .into_iter()
            .map(|((key, ..), n)| {
                assert_eq!(n, 1, "{key}");
                key
            })
            .collect();
        assert_eq!(reached, keys(0..1), "the dropped GETs reached the store");
        assert_eq!(std::fs::read_dir(&spawned.unit).expect("unit").count(), 0);
        std::fs::remove_dir_all(&spawned.unit).expect("cleanup");
    }

    /// A carry GET that fails fails the spill. One worker over groups of
    /// two inputs has inputs 0 and 1 in flight and input 2 carried, whose
    /// GET the store fails once it is released: the spill returns that
    /// error, the fault fired once, the tracker's live terms are zero, the
    /// GETs of inputs 0 and 1 never reach the store and the writer's
    /// directory is gone.
    #[tokio::test]
    async fn a_failed_carry_get_fails_the_spill_and_releases_its_charges() {
        let f = cluster_fixture().await;
        let raws = input_raws(&f);
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("carry lost".to_string()))
                .with_key_contains(cluster_key(2)),
        );
        let store = faulted_store(&f, plan).await;
        let gate = cluster_gate(&store);
        let tracker = MergeMemoryTracker::new();
        let config = CompactorConfig {
            input_read_concurrency: 4,
            merge_memory_tracker: Some(tracker.clone()),
            ..CompactorConfig::default()
        };
        let spawned = spawn_spill(
            Arc::clone(&store) as Arc<dyn ObjectStoreBackend>,
            &f,
            config,
            params(cluster_share(&f, 2), 1),
        );
        let keys = |inputs: Range<usize>| inputs.map(cluster_key).collect::<Vec<_>>();
        assert_eq!(held_keys(&gate, 3).await, keys(0..3));
        assert_eq!(tracker.live_bytes().fetched, raws[..3].iter().sum::<u64>());

        assert!(gate.release(gate.held()[2]));
        let result = spawned.task.await.expect("join");
        assert!(
            matches!(&result, Err(SpillError::Maintain(e)) if e.to_string().contains("carry lost")),
            "{result:?}"
        );
        assert_eq!(
            store
                .counters_snapshot()
                .get(&(Op::Get, FaultKind::Permanent)),
            Some(&1)
        );
        let live = tracker.live_bytes();
        assert_eq!((live.fetched, live.decoded, live.pass_rows), (0, 0, 0));

        let dropped = gate.held_details();
        assert_eq!(
            dropped
                .iter()
                .map(|(_, _, key)| key.clone())
                .collect::<Vec<_>>(),
            keys(0..2)
        );
        for (id, ..) in dropped {
            assert!(gate.release(id));
        }
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(
            store.inner().ranged().is_empty(),
            "no GET reached the store"
        );
        assert_eq!(std::fs::read_dir(&spawned.unit).expect("unit").count(), 0);
        std::fs::remove_dir_all(&spawned.unit).expect("cleanup");
    }

    /// Wall-clock cost per row of each spill phase over 100 inputs of the
    /// real shape (9,400 rows over 1,250 streams each, the mixed attribute
    /// shape), single worker, five repetitions with the load average beside
    /// each: read plus decode plus gather, the partition, and `push_run_pieces`,
    /// with scratch bytes per row, plus one whole `spill_inputs` run per
    /// repetition. The hand-rolled phases run under the route's own gather
    /// configuration ([`spill_gather_config`] for the gather and the
    /// partition's builder), the one `spill_inputs` takes through
    /// [`SpillParams::for_unit`]. The group memory is pinned at 256 MiB, the
    /// value the bands were measured at. Each median is checked against a band
    /// set around what this fixture measured on a 16-vCPU x86_64 executor, and
    /// the median of each stage sum the `spill_inputs` runs report is within
    /// 25 percent of the hand-rolled phase it names. Run in release:
    /// `cargo test --release -p ravel-maintain --lib
    /// rlog::scatter_spill::tests::probe -- --ignored --nocapture`.
    #[test]
    #[ignore = "measurement probe, run in release"]
    fn probe_spill_phases() {
        const INPUTS: usize = 100;
        const STREAMS: u32 = 1_250;
        const ROWS_PER_INPUT: usize = 9_400;
        const ROWS: u64 = (INPUTS * ROWS_PER_INPUT) as u64;
        const REPS: usize = 5;
        const GROUP_MEMORY_BYTES: u64 = 256 << 20;
        let idents: Vec<_> = (0..STREAMS).map(stream_ident).collect();
        let input = |i: usize| -> Vec<LogRecord> {
            let mut out = Vec::with_capacity(ROWS_PER_INPUT);
            for (s, ident) in idents.iter().enumerate() {
                let rows = if s % 25 < 13 { 8 } else { 7 };
                let base = T0 + ((i * 7919 + s * 31) % 4096) as i64 * 1_000;
                for k in 0..rows {
                    let n = s * 8 + k;
                    out.push(rec(
                        ident,
                        base + k as i64 * 3,
                        format!("body {i} {s} {k}"),
                        mixed_attrs(n, i as i64),
                        n,
                    ));
                }
            }
            out
        };
        let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
        let objects: Vec<Bytes> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    let input = &input;
                    scope.spawn(move || {
                        (t..INPUTS)
                            .step_by(threads)
                            .map(|i| {
                                let records = input(i);
                                assert_eq!(records.len(), ROWS_PER_INPUT);
                                (
                                    i,
                                    write_object(&records, RlogConfig::default(), i as u64 + 1),
                                )
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            let mut all: Vec<(usize, Bytes)> = handles
                .into_iter()
                .flat_map(|h| h.join().expect("writer thread"))
                .collect();
            all.sort_by_key(|(i, _)| *i);
            all.into_iter().map(|(_, b)| b).collect()
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let store = Arc::new(CountingStore::default());
        let mut keys = Vec::new();
        for (i, bytes) in objects.iter().enumerate() {
            let key = format!("probe/input-{i:04}.rlog");
            runtime
                .block_on(store.put(&key, bytes.clone(), PutOptions::default()))
                .expect("put");
            keys.push(key);
        }
        let (catalogs, stream_ids) = runtime.block_on(catalogs_over(&store, keys));
        assert_eq!(stream_ids.len(), STREAMS as usize);
        let plans: Vec<InputPlan> = catalogs
            .iter()
            .map(|c| plan_input(c, &stream_ids).expect("plan"))
            .collect();
        let estimates: Vec<u64> = plans.iter().map(|p| p.estimate).collect();
        let groups = plan_groups(&estimates, GROUP_MEMORY_BYTES);
        assert_eq!(groups.len(), 3, "groups at the pinned share");
        let ranges = ranges_of(stream_ids.len(), 64);
        let loadavg = || {
            std::fs::read_to_string("/proc/loadavg")
                .map(|l| l.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
                .unwrap_or_else(|_| "unknown".into())
        };
        let ns_row = |d: std::time::Duration| d.as_nanos() as f64 / ROWS as f64;
        let mut results: Vec<[f64; 5]> = Vec::new();
        let mut stage_results: Vec<[f64; 3]> = Vec::new();
        for rep in 0..REPS {
            let load = loadavg();
            let unit = unit_dir();
            let meter = Arc::new(SpillMeter::default());
            let mut state = WorkerState {
                writer: Some(
                    ExtentWriter::create(
                        &unit,
                        ranges.clone(),
                        ExtentConfig::default(),
                        Arc::new(ByteAllowance::new(u64::MAX)),
                    )
                    .expect("writer"),
                ),
                builder: RunBatchBuilder::with_set_cap(spill_gather_config().set_cap),
                gather: spill_gather_config(),
                charges: SpillCharges::new(None, Arc::clone(&meter)),
                clock: StageClock::default(),
                tally: WorkerTally {
                    stream_rows: vec![0; stream_ids.len()],
                    rows: 0,
                    overflow_rows: 0,
                    column_pairs: ColumnPairs::default(),
                    fetches: 0,
                    blocks: 0,
                    fragment_costs: FragmentCosts::new(),
                    run_tally: RunTally::default(),
                    stages: StageTimes::default(),
                },
                noted_scratch_bytes: 0,
            };
            let mut read = std::time::Duration::ZERO;
            let mut partition = std::time::Duration::ZERO;
            let mut push = std::time::Duration::ZERO;
            let mut fragments = 0u64;
            for group in &groups {
                let t = std::time::Instant::now();
                let mut blocks = Vec::new();
                for i in group.clone() {
                    let fetched: Vec<Bytes> = plans[i]
                        .groups
                        .iter()
                        .map(|(loc, _)| {
                            runtime
                                .block_on(fetch_block(&*store, &catalogs[i].object_key, loc, None))
                                .expect("fetch")
                        })
                        .collect();
                    blocks.extend(
                        state
                            .decode_input(
                                &catalogs[i],
                                &plans[i],
                                i,
                                fetched,
                                DEFAULT_COLUMN_PAIR_CAP,
                            )
                            .expect("decode"),
                    );
                }
                read += t.elapsed();
                let t = std::time::Instant::now();
                let mut pushing = std::time::Duration::ZERO;
                let WorkerState {
                    writer, builder, ..
                } = &mut state;
                let writer = writer.as_mut().expect("writer");
                fragments += partition_group(&blocks, &stream_ids, builder, &mut |k, p, s, b| {
                    let t = std::time::Instant::now();
                    writer.push_run_pieces(k, p, s, b)?;
                    pushing += t.elapsed();
                    Ok(())
                })
                .expect("partition");
                partition += t.elapsed() - pushing;
                push += pushing;
                drop(blocks);
                let held = state.charges.held;
                state.charges.release_held(held);
            }
            let t = std::time::Instant::now();
            let reader = state
                .writer
                .take()
                .expect("writer")
                .finish()
                .expect("finish");
            push += t.elapsed();
            let c = reader.counters();
            assert_eq!(state.tally.rows, ROWS);
            assert_eq!(c.rows_written, ROWS);
            assert_eq!(fragments, groups.len() as u64 * u64::from(STREAMS));
            assert_eq!(c.fragments_written, fragments);
            let bytes_row = c.bytes_written as f64 / ROWS as f64;
            drop(reader);
            std::fs::remove_dir_all(&unit).expect("cleanup");

            let unit = unit_dir();
            let t = std::time::Instant::now();
            let stop = LevelStop::new(1);
            let whole = runtime
                .block_on(spill_inputs(
                    &*store,
                    &CompactorConfig::default(),
                    &catalogs,
                    &stream_ids,
                    &unit,
                    &ranges,
                    Arc::new(ByteAllowance::new(u64::MAX)),
                    &SpillParams {
                        group_memory_bytes: GROUP_MEMORY_BYTES,
                        decode_workers: 1,
                        ..SpillParams::for_unit(&CompactorConfig::default())
                    },
                    &stop,
                ))
                .expect("spill");
            let whole_ns = ns_row(t.elapsed());
            assert_eq!(whole.rows, ROWS);
            assert_eq!(whole.counters.fragments_written, fragments);
            let sums = stage_sums(&whole);
            assert!(sums.iter().sum::<u64>() <= whole.spill_wall_ns, "{sums:?}");
            let stages = sums.map(|ns| ns as f64 / ROWS as f64);
            let peak = whole.peak_tracked_bytes;
            assert!(peak <= GROUP_MEMORY_BYTES, "{peak} bytes tracked at peak");
            drop(whole);
            std::fs::remove_dir_all(&unit).expect("cleanup");

            let row = [
                ns_row(read),
                ns_row(partition),
                ns_row(push),
                bytes_row,
                whole_ns,
            ];
            eprintln!(
                "probe rep={rep} load=[{load}] groups={} inputs_per_group={:.1} \
                 rows_per_fragment={:.0} read_decode_gather_ns_row={:.0} partition_ns_row={:.0} \
                 push_ns_row={:.0} partition_plus_push_ns_row={:.0} scratch_bytes_row={:.1} \
                 spill_inputs_ns_row={:.0} spill_stage_ns_row={stages:.0?} \
                 peak_tracked_bytes={peak}",
                groups.len(),
                INPUTS as f64 / groups.len() as f64,
                ROWS as f64 / fragments as f64,
                row[0],
                row[1],
                row[2],
                row[1] + row[2],
                row[3],
                row[4],
            );
            results.push(row);
            stage_results.push(stages);
        }
        let median = |k: usize| {
            let mut v: Vec<f64> = results.iter().map(|r| r[k]).collect();
            v.sort_by(f64::total_cmp);
            v[v.len() / 2]
        };
        let (read, partition, push, bytes_row, whole) =
            (median(0), median(1), median(2), median(3), median(4));
        eprintln!(
            "probe median read_decode_gather_ns_row={read:.0} partition_ns_row={partition:.0} \
             push_ns_row={push:.0} partition_plus_push_ns_row={:.0} scratch_bytes_row={bytes_row:.1} \
             spill_inputs_ns_row={whole:.0}",
            partition + push
        );
        // The spill's own stage sums use the stage boundaries timed above.
        // The two are separate runs on the real clock, so a loaded box can
        // put them more than 25 percent apart with no defect. The check
        // stays only because the probe is ignored by default; the exact
        // check is `assert_stage_sums_are_exact`.
        for (k, name, timed) in [
            (0, "decode", read),
            (1, "partition", partition),
            (2, "push", push),
        ] {
            let mut v: Vec<f64> = stage_results.iter().map(|r| r[k]).collect();
            v.sort_by(f64::total_cmp);
            let reported = v[v.len() / 2];
            // hygiene-allow: wall-clock -- an ignored measurement probe; wall time is its subject
            assert!(
                (0.75..1.25).contains(&(reported / timed)),
                "{name}: the spill reports {reported:.0} ns/row, the probe {timed:.0}"
            );
        }
        // The bands are the medians this fixture measured on a 16-vCPU
        // x86_64 executor, about 30 percent either side: read, decode and
        // gather 541 ns/row, partition plus push 692 (issue #3853's target is
        // 700), spill_inputs 1,326, scratch 13.1 bytes/row. Another host
        // class needs its own bands.
        // hygiene-allow: wall-clock -- an ignored measurement probe; wall time is its subject
        assert!(
            (380.0..700.0).contains(&read),
            "read+decode+gather {read:.0} ns/row"
        );
        assert!(
            (12.0..14.5).contains(&bytes_row),
            "{bytes_row:.1} scratch bytes/row"
        );
        // hygiene-allow: wall-clock -- an ignored measurement probe; wall time is its subject
        assert!(
            (930.0..1_720.0).contains(&whole),
            "spill_inputs {whole:.0} ns/row"
        );
        // hygiene-allow: wall-clock -- an ignored measurement probe; wall time is its subject
        assert!(
            (480.0..900.0).contains(&(partition + push)),
            "partition+push {:.0} ns/row",
            partition + push
        );
    }
}
