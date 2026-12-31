//! The build stage of the one-pass scatter route (issue #3853, phase 4;
//! issue #4962): published L1 parts built from the fragments the spill wrote
//! to scratch, in the order the two-level merge emits the same rows.
//!
//! The ranges, their part-index windows, the records before each range and
//! the split of ranges over range workers are level 2's: [`level2_ranges`],
//! [`RangeWindows`], the `befores` sums and [`level2_assignment`]. Each range
//! worker builds its streams one at a time:
//!
//! - It lists every reader's chunk entries for the stream and sorts them by
//!   their lower bound, the smallest [`OrderKey`] any of their rows can
//!   carry ([`entry_lower_bound`]).
//! - A window loads entries in that order until the bytes it holds,
//!   carried rows included, reach the window budget; it always loads at
//!   least one. Each fragment counts at its window charge ([`Held::charge`]):
//!   the run-form [`fragment_cost`] the spill recorded for it, or that of
//!   the batch read back where it is larger. The window charges the tracker
//!   the same figure.
//! - The window's bound is the lower bound of the first entry still
//!   unloaded, and no unloaded row is below it. Every held row below the
//!   bound is emitted in [`ScatterOrderIter`] order; the rows at or above it
//!   are carried into the next window. When no entry is left, every held
//!   row is emitted.
//! - A carry larger than the window budget is refused with
//!   [`ScatterBuildError::CarryOverBudget`] rather than held.
//!
//! Fragments are read in run form ([`ExtentReader::read_entries_runs`]) and
//! never expanded: the order reads only each row's timestamp, input and
//! source row. Emitted rows are appended into a [`RunBatchBuilder`], one
//! [`RunAppendSource`] per held fragment and window, so a fragment's sets are
//! mapped once per source and batch, equal sets meet as one destination set
//! and equal adjacent runs join. The batch is taken at [`EMIT_BATCH_ROWS`]
//! rows and at each window's end, and cut into parts by [`PartCutter`],
//! which closes each part at the row `PartSink` closes it at and hands each
//! part's rows to its writer through [`RlogWriter::push_runs`]. Closed parts
//! encode on their own tasks through
//! the read gate, at most `max(E - 1, 1)` per worker waiting beside the open
//! part as `PartSink`'s pipeline allows, and land through `finalize_part` in
//! part-index order. A reader
//! range's scratch is released once every stream in it is built.
//!
//! When the caller asks for a count index ([`build_parts`]'s `index_plan`),
//! each range worker runs one [`CountIndexWorker`] over the parts it writes,
//! as a two-level merge's level-2 workers do: an encode stages the body
//! tokens the writer hands it, [`PartLanding`] commits them once their
//! blocks match the bytes the part is PUT with, and the workers' builders
//! merge once every part has landed.
//!
//! [`super::scatter::scatter_merge`] runs this stage when
//! `CompactorConfig::rlog_scatter_route` is on, after [`plan_windows`] has
//! replayed its windows and found no carry over the budget. The route sets
//! no bound on open heads, since the window budget already bounds what a
//! window holds, so [`ScatterBuildError::Order`] cannot come from a route
//! build. A caller that does set a bound owns that fallback and has to
//! decide it before the first part is PUT: this stage reports the error as
//! it meets it, which can be after earlier streams' parts landed.
//!
//! # The unit CPU budget
//!
//! Under [`ScatterBuildPlan::cpu`] with a budget (ADR-3853, unit CPU budget
//! amendment) each of these steps holds one of the unit's permits while it
//! runs: a range worker's entry listing, a window's scratch read, a window
//! step
//! ([`WindowWork::emit`]: order, append and cut), a part's encode and a
//! part's read-back in `finalize_part`. The window step then runs on the
//! blocking pool, or under a low-priority budget, or an idle permit, on the
//! maintenance CPU pool, where an encode and a read-back run too, without
//! the read gate; with no budget it runs on the range worker's own task.
//! Either way it is the same step, and it stops at the first batch whose
//! cut closes a part, so the closed parts are queued behind the worker's
//! encoding parts before the rows after them are cut.

use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use ravel_logseg::key_index::KeyType;
use ravel_logseg::writer::{EncodeStats, ObjectIdentity, WriteStats};
use ravel_logseg::{
    ColumnarLogBatch, LogSegError, LogStreamId, RlogWriter, RunAppendSource, RunBatchBuilder,
    RunLogBatch,
};
use ravel_object_store::ObjectStoreBackend;
use tracing::instrument::WithSubscriber;

use super::count_index::{
    self, CountIndexResult, CountIndexWorker, IndexPlan, StagingSlot, WorkerDone,
};
use super::scatter_emit::{DeclaredRuns, ScatterError, ScatterIneligible, run_row_estimates};
use super::{
    BodyCellCharge, DeclaredSchema, DeclaredStatAccum, LevelStop, OutputSpec, PartBuilder,
    PartLanding, PartWriterSettings, PendingEncode, PendingPart, RangeCutter, RangeWindows,
    RenewalSpacing, StoreProxy, TwoLevelTarget, lease_renewal_spacing, level2_assignment,
    level2_ranges, level2_streams, note_published_encode, part_keys, serve_store_calls,
};
use crate::bucket::Bucket;
use crate::build::BuiltPart;
use crate::config::{CompactorConfig, MergeCharges, MergeMemoryTracker};
use crate::error::MaintainError;
use crate::rlog_scatter_order::{
    OrderKey, ScatterOrderConfig, ScatterOrderError, ScatterOrderIter, ScatterOrderStats,
    StreamFragment,
};
use crate::rlog_scratch_extent::{
    ChunkEntry, ExtentError, ExtentReader, FullKey, Piece, ScratchFragment,
};
use crate::unit_cpu::{UnitCpu, UnitCpuError};

/// Rows at which the build takes the batch it is appending into and hands it
/// to the part cutter. A batch also ends at each window's end, and one append
/// may take it past this.
pub(super) const EMIT_BATCH_ROWS: usize = 8192;

/// Why a scatter build failed.
#[derive(Debug, thiserror::Error)]
pub(super) enum ScatterBuildError {
    #[error("scatter route not eligible: {0}")]
    Ineligible(#[from] ScatterIneligible),
    #[error(transparent)]
    Maintain(#[from] MaintainError),
    #[error("scatter build scratch read: {0}")]
    Extent(#[from] ExtentError),
    /// Stream `stream`'s held rows could not be ordered: more overlapping
    /// runs than the open-head budget, or rows out of key order.
    #[error("scatter build stream {stream}: {source}")]
    Order {
        stream: u32,
        #[source]
        source: ScatterOrderError,
    },
    /// The rows stream `stream` carries into its next window hold more than
    /// the window budget.
    #[error(
        "scatter build stream {stream} carries {carried} bytes into its next window, \
         over the window budget of {budget}"
    )]
    CarryOverBudget {
        stream: u32,
        carried: u64,
        budget: u64,
    },
}

impl From<ScatterError> for ScatterBuildError {
    fn from(e: ScatterError) -> Self {
        match e {
            ScatterError::Ineligible(e) => ScatterBuildError::Ineligible(e),
            // Every batch the build appends is gathered under the one schema
            // the merge holds, so a mismatch is a plumbing defect, not a
            // reason to fall back.
            ScatterError::SchemaMismatch => invariant(
                "scatter build: rows gathered under another typed attribute schema".to_string(),
            ),
            ScatterError::Maintain(e) => ScatterBuildError::Maintain(e),
        }
    }
}

impl From<LogSegError> for ScatterBuildError {
    fn from(e: LogSegError) -> Self {
        ScatterBuildError::Maintain(e.into())
    }
}

fn invariant(msg: String) -> ScatterBuildError {
    ScatterBuildError::Maintain(MaintainError::Invariant(msg))
}

/// How a scatter build runs.
#[derive(Clone)]
pub(super) struct ScatterBuildPlan {
    /// Range workers to start, capped at the ranges and at least 1, as level
    /// 2's `W2`.
    pub(super) range_workers: usize,
    /// `E`: the part builders each range worker holds at once, the open one
    /// included, except that one closed part always may encode while the
    /// next fills, so `E == 1` holds two, as `PartSink` does.
    pub(super) encode_tasks: usize,
    /// The bytes at which a range worker's window stops loading: its loaded
    /// fragments, carried ones included, each at its window charge
    /// ([`Held::charge`]). The window charges the tracker the same figure,
    /// so what a window holds and has charged after its load is at most
    /// this plus the last fragment it loaded.
    pub(super) window_budget_bytes: u64,
    /// Each fragment's [`fragment_cost`] as the spill recorded it from the
    /// batch it pushed, so the windows, and with them every carry refusal,
    /// follow from the readers' entries alone ([`plan_windows`]) while no
    /// fragment reads back past its recorded cost ([`Held::charge`]). `None`
    /// charges each fragment its [`fragment_cost`] as read back instead.
    pub(super) costs: Option<Arc<FragmentCosts>>,
    /// The merge's coarse width `W` in nanoseconds; 1 when no input has a
    /// sort descriptor.
    pub(super) width_ns: i64,
    /// The most runs one window may hold open at once
    /// ([`ScatterOrderConfig::max_open_heads`]).
    pub(super) max_open_heads: usize,
    /// The unit's CPU budget, or none. With one, each range worker's scratch
    /// reads and window steps run under one of its permits ([`cpu_step`]):
    /// on the blocking pool under a share permit, on the maintenance CPU
    /// pool under an idle or low-priority one. A part encode holds a permit
    /// until the encode is over, and asks the read gate only under a share
    /// permit ([`UnitCpu::run_gated`]). With none,
    /// the reads run on the blocking pool, the window step on the range
    /// worker's own task and the encode through the read gate alone.
    pub(super) cpu: UnitCpu,
    /// Holds the first encode behind later ones ([`EncodeHold`]).
    #[cfg(test)]
    pub(super) encode_hold: Option<Arc<EncodeHold>>,
}

/// What one scatter build did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ScatterBuildStats {
    pub(super) streams: u64,
    pub(super) rows: u64,
    /// Windows that loaded at least one fragment.
    pub(super) windows: u64,
    pub(super) fragments_loaded: u64,
    /// Batches handed to the part cutter.
    pub(super) batches: u64,
    /// Run-form cells in the batches handed to the part cutter: per run, its
    /// rows times its set's pairs. Zero when no fragment carried a run tier.
    pub(super) run_cells: u64,
    /// Distinct non-empty constant sets some run names, per batch handed to
    /// the part cutter, summed over the batches.
    pub(super) run_sets: u64,
    /// Order statistics: counts summed, `peak_open_heads` and
    /// `overlap_depth` the largest of any window.
    pub(super) order: ScatterOrderStats,
    /// The most bytes one window carried into the next, at the fragments'
    /// window charges.
    pub(super) peak_carried_bytes: u64,
    /// The most bytes one window held after its load, at the fragments'
    /// window charges: what the window charged the tracker.
    pub(super) peak_held_bytes: u64,
    /// The largest window charge of any one fragment loaded.
    pub(super) largest_fragment_bytes: u64,
    /// The smallest window charge of any one fragment loaded, 0 when none
    /// was.
    pub(super) smallest_fragment_bytes: u64,
    /// Fragments whose [`fragment_cost`] as read back passed the cost the
    /// spill recorded, each charged its own figure ([`Held::charge`]).
    pub(super) fragments_past_recorded: u64,
    /// The most bytes any one range worker's windows had charged to its
    /// tracker at once (its decoded term's peak), 0 without a tracker. It is
    /// at most `window_budget_bytes` plus [`Self::largest_fragment_bytes`].
    pub(super) peak_window_tracked_bytes: u64,
    /// Time in [`ExtentReader::read_entries_runs`].
    pub(super) read_ns: u64,
    /// Time building each fragment's keys and runs and ordering them.
    pub(super) order_ns: u64,
    /// Time in [`RunAppendSource::new`], [`RunBatchBuilder::append_row_runs`]
    /// and [`RunBatchBuilder::take`].
    pub(super) append_ns: u64,
    /// Time cutting batches into parts.
    pub(super) cut_ns: u64,
    /// Time encoding parts, summed over the encode tasks.
    pub(super) encode_ns: u64,
    /// Each part's encode split by section and the staging counts of its
    /// block blooms, summed over the parts that encoded. Every part's
    /// sections lie inside its share of [`Self::encode_ns`]. A part encoded
    /// into a count-index staging adds nothing here: the writer's token-sink
    /// encode returns no split.
    pub(super) encode: EncodeStats,
}

impl ScatterBuildStats {
    fn absorb(&mut self, o: &ScatterBuildStats) {
        self.smallest_fragment_bytes = match (self.fragments_loaded, o.fragments_loaded) {
            (_, 0) => self.smallest_fragment_bytes,
            (0, _) => o.smallest_fragment_bytes,
            _ => self.smallest_fragment_bytes.min(o.smallest_fragment_bytes),
        };
        self.streams += o.streams;
        self.rows += o.rows;
        self.windows += o.windows;
        self.fragments_loaded += o.fragments_loaded;
        self.batches += o.batches;
        self.run_cells += o.run_cells;
        self.run_sets += o.run_sets;
        self.absorb_order(&o.order);
        self.peak_carried_bytes = self.peak_carried_bytes.max(o.peak_carried_bytes);
        self.peak_held_bytes = self.peak_held_bytes.max(o.peak_held_bytes);
        self.largest_fragment_bytes = self.largest_fragment_bytes.max(o.largest_fragment_bytes);
        self.fragments_past_recorded += o.fragments_past_recorded;
        self.peak_window_tracked_bytes = self
            .peak_window_tracked_bytes
            .max(o.peak_window_tracked_bytes);
        self.read_ns += o.read_ns;
        self.order_ns += o.order_ns;
        self.append_ns += o.append_ns;
        self.cut_ns += o.cut_ns;
        self.encode_ns += o.encode_ns;
        self.encode.add(&o.encode);
    }

    fn absorb_order(&mut self, o: &ScatterOrderStats) {
        let s = &mut self.order;
        s.rows_emitted += o.rows_emitted;
        s.fast_path_rows += o.fast_path_rows;
        s.merge_path_rows += o.merge_path_rows;
        s.runs += o.runs;
        s.peak_open_heads = s.peak_open_heads.max(o.peak_open_heads);
        s.overlap_depth = s.overlap_depth.max(o.overlap_depth);
    }
}

/// One reader range's scratch release: which, and every reader's
/// [`crate::rlog_scratch_extent::ExtentCounters::live_bytes`] summed just
/// after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ScratchReleaseNote {
    pub(super) reader: usize,
    pub(super) range: usize,
    pub(super) live_after: u64,
}

/// A scatter build's parts, in part-index order, and what it did.
pub(super) struct ScatterBuild {
    pub(super) parts: Vec<BuiltPart>,
    pub(super) stats: ScatterBuildStats,
    /// The workers' merged count index, or why there is none; `None` when
    /// the caller's plan was [`IndexPlan::Off`].
    pub(super) count_index: Option<CountIndexResult>,
    /// Each part the workers' builders committed with its checked block
    /// count, as [`super::MergeOutput::count_index_parts`] holds them.
    pub(super) count_index_parts: Vec<(u32, u64)>,
    /// Every reader range's release, in release order.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) scratch_releases: Vec<ScratchReleaseNote>,
}

/// Holds the first part encode a build spawns until the second and third
/// have finished, then for [`Self::LINGER`] more, so a test sees encodes
/// complete out of part order and the landing has time to see it. A build
/// under a hold needs at least three parts.
#[cfg(test)]
pub(super) struct EncodeHold {
    spawned: AtomicUsize,
    later_done: tokio::sync::Semaphore,
    /// Part indexes in the order their encodes finished.
    pub(super) finished: std::sync::Mutex<Vec<u32>>,
}

#[cfg(test)]
impl EncodeHold {
    const LINGER: std::time::Duration = std::time::Duration::from_millis(20);

    pub(super) fn new() -> Self {
        EncodeHold {
            spawned: AtomicUsize::new(0),
            later_done: tokio::sync::Semaphore::new(0),
            finished: std::sync::Mutex::new(Vec::new()),
        }
    }
}

/// The smallest [`OrderKey`] any row of `e` can carry under width `w`. With
/// `w == 1` that is `e.first` itself, the entry's smallest `(ts, input,
/// row)`. Otherwise a row's bucket is at least `e.first`'s and, in that
/// bucket, its input is at least `e.lowest_input`.
fn entry_lower_bound(e: &ChunkEntry, w: i64) -> OrderKey {
    if w == 1 {
        OrderKey {
            bucket: e.first.ts_ns,
            input: e.first.input_ordinal,
            row: e.first.source_row,
        }
    } else {
        OrderKey {
            bucket: e.first.ts_ns.div_euclid(w),
            input: e.lowest_input,
            row: 0,
        }
    }
}

/// The bytes a fragment held in run form as `batch` costs a window: the
/// batch's heap ([`RunLogBatch::heap_bytes`], its cell tier and its run tier,
/// so a run-form value counts once in its run column's table, not once per
/// row it stands for), plus a source row ordinal and an [`OrderKey`] per
/// row. The build holds each loaded fragment as the [`RunLogBatch`]
/// [`ExtentReader::read_entries_runs`] returns and never expands it; the
/// runs it is split into are not counted (one `HeldRun` per piece at width
/// 1, the width a route build runs at, and at most one per row at a larger
/// width). This is the one cost the spill records for the batch it pushes
/// and the build computes for the batch it reads back ([`Held::charge`]).
pub(super) fn fragment_cost(batch: &RunLogBatch) -> u64 {
    let per_row = std::mem::size_of::<u64>() + std::mem::size_of::<OrderKey>();
    (batch.heap_bytes() as u64)
        .saturating_add((batch.num_rows() as u64).saturating_mul(per_row as u64))
}

/// Each fragment's [`fragment_cost`] as the spill recorded it, by stream
/// ordinal and the fragment's smallest row key, which no other fragment of
/// the stream holds.
pub(super) type FragmentCosts = HashMap<(u32, FullKey), u64>;

/// The smallest row key of a fragment pushed with `pieces`, `source_rows`
/// and `batch`: each piece's rows are sorted by `(ts, source row)`, so it is
/// the least of the pieces' first rows. `None` for a fragment with no rows.
pub(super) fn fragment_first_key(
    pieces: &[Piece],
    source_rows: &[u64],
    batch: &ColumnarLogBatch,
) -> Option<FullKey> {
    let mut at = 0usize;
    let mut first: Option<FullKey> = None;
    for p in pieces {
        if p.rows > 0 {
            let key = FullKey {
                ts_ns: *batch.ts_ns.get(at)?,
                input_ordinal: p.input_ordinal,
                source_row: *source_rows.get(at)?,
            };
            first = Some(first.map_or(key, |f| f.min(key)));
        }
        at = at.checked_add(p.rows as usize)?;
    }
    first
}

/// Run the blocking scratch call `job` on tokio's blocking pool, logging to
/// the caller's tracing dispatcher.
async fn blocking<R, F>(job: F) -> Result<R, ScatterBuildError>
where
    F: FnOnce() -> Result<R, ScatterBuildError> + Send + 'static,
    R: Send + 'static,
{
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    match tokio::task::spawn_blocking(move || tracing::dispatcher::with_default(&dispatch, job))
        .await
    {
        Ok(done) => done,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(invariant(format!("scatter build scratch task: {e}"))),
    }
}

/// Where a range worker's step runs when the unit has no CPU budget.
#[derive(Debug, Clone, Copy)]
enum Unbudgeted {
    /// On tokio's blocking pool ([`blocking`]): a scratch read.
    Blocking,
    /// On the range worker's own task: the window step.
    Inline,
}

fn cpu_error(e: UnitCpuError) -> ScatterBuildError {
    invariant(format!("scatter build step: {e}"))
}

/// Run the CPU-bound step `job` of a range worker. With a unit CPU budget it
/// waits for a permit and runs under it, logging to the caller's tracing
/// dispatcher: on tokio's blocking pool under a share permit, on the
/// maintenance CPU pool under an idle or a low-priority one. A panic in it
/// resumes here. With none it runs where `unbudgeted` says.
async fn cpu_step<R, F>(
    cpu: &UnitCpu,
    unbudgeted: Unbudgeted,
    job: F,
) -> Result<R, ScatterBuildError>
where
    F: FnOnce() -> Result<R, ScatterBuildError> + Send + 'static,
    R: Send + 'static,
{
    let job = cpu.probed(false, job);
    match cpu.permit().await.map_err(cpu_error)? {
        Some(permit) => permit.run(job).await.map_err(cpu_error)?,
        None => match unbudgeted {
            Unbudgeted::Blocking => blocking(job).await,
            Unbudgeted::Inline => job(),
        },
    }
}

fn elapsed_ns(since: std::time::Instant) -> u64 {
    u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// The stop token every range worker of one build shares: [`LevelStop`] for
/// `finalize_part` and the halted error, plus the first worker's own error.
struct BuildStop {
    level: LevelStop,
    first: std::sync::Mutex<Option<ScatterBuildError>>,
}

impl BuildStop {
    fn new() -> Self {
        BuildStop {
            level: LevelStop::new(2),
            first: std::sync::Mutex::new(None),
        }
    }

    fn is_stopped(&self) -> bool {
        self.level.is_stopped()
    }

    /// Record `error` unless a worker stopped first, and stop the rest.
    fn fail(&self, error: ScatterBuildError) {
        let mut first = self
            .first
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !self.level.is_stopped() {
            *first = Some(error);
        }
        self.level.fail(MaintainError::Invariant(
            "scatter build stopped".to_string(),
        ));
    }

    fn halted(&self) -> ScatterBuildError {
        self.level.halted().into()
    }

    fn take(&self) -> Option<ScatterBuildError> {
        self.first
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

/// Per reader and reader range, the streams of the range not yet built; a
/// range is released when its count reaches zero.
struct ScratchLive {
    live: Vec<Vec<AtomicUsize>>,
    notes: std::sync::Mutex<Vec<ScratchReleaseNote>>,
}

impl ScratchLive {
    /// Counts over `readers`' ranges, each refused unless it lies within the
    /// `streams` streams the build covers.
    fn new(readers: &[ExtentReader], streams: usize) -> Result<Self, ScatterBuildError> {
        let mut live = Vec::with_capacity(readers.len());
        for (i, reader) in readers.iter().enumerate() {
            let mut counts = Vec::with_capacity(reader.ranges().len());
            for (k, r) in reader.ranges().iter().enumerate() {
                if r.start > r.end || r.end as usize > streams {
                    return Err(invariant(format!(
                        "reader {i} range {k} holds streams {r:?}, past the {streams} built"
                    )));
                }
                counts.push(AtomicUsize::new(r.len()));
            }
            live.push(counts);
        }
        Ok(ScratchLive {
            live,
            notes: std::sync::Mutex::new(Vec::new()),
        })
    }

    /// Count stream `stream` built, returning the `(reader, range)` pairs it
    /// was the last stream of.
    fn finish_stream(
        &self,
        readers: &[ExtentReader],
        stream: u32,
    ) -> Result<Vec<(usize, usize)>, ScatterBuildError> {
        let mut drained = Vec::new();
        for (i, (reader, counts)) in readers.iter().zip(&self.live).enumerate() {
            let ranges = reader.ranges();
            let k = ranges.partition_point(|r| r.end <= stream);
            let (Some(range), Some(count)) = (ranges.get(k), counts.get(k)) else {
                continue;
            };
            if !range.contains(&stream) {
                continue;
            }
            let before = count
                .try_update(Ordering::AcqRel, Ordering::Acquire, |c| c.checked_sub(1))
                .map_err(|_| {
                    invariant(format!(
                        "stream {stream} finished twice in reader {i} range {k}"
                    ))
                })?;
            if before == 1 {
                drained.push((i, k));
            }
        }
        Ok(drained)
    }

    /// Release `(reader, range)` and note the scratch left live.
    fn release(
        &self,
        readers: &[ExtentReader],
        reader: usize,
        range: usize,
    ) -> Result<(), ScatterBuildError> {
        let mut notes = self
            .notes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(r) = readers.get(reader) else {
            return Err(invariant(format!("no reader {reader} to release")));
        };
        r.release_range(range)?;
        let live_after = readers
            .iter()
            .map(|r| r.counters().live_bytes)
            .fold(0u64, u64::saturating_add);
        notes.push(ScratchReleaseNote {
            reader,
            range,
            live_after,
        });
        Ok(())
    }

    /// Refused unless every reader range was released.
    fn check_drained(&self) -> Result<(), ScatterBuildError> {
        for (i, counts) in self.live.iter().enumerate() {
            for (k, c) in counts.iter().enumerate() {
                let left = c.load(Ordering::Acquire);
                if left != 0 {
                    return Err(invariant(format!(
                        "reader {i} range {k} has {left} streams never built"
                    )));
                }
            }
        }
        Ok(())
    }

    fn take_notes(&self) -> Vec<ScratchReleaseNote> {
        std::mem::take(
            &mut *self
                .notes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }
}

/// One strictly increasing run of a held fragment's rows, and the first row
/// of it not yet emitted.
struct HeldRun {
    rows: Range<usize>,
    next: usize,
}

/// A loaded fragment with every row's [`OrderKey`] and its rows split into
/// strictly increasing runs: at each piece boundary and wherever a key does
/// not exceed the one before it, which within a piece happens only when
/// `W > 1` puts rows of one bucket out of row order.
struct Held {
    frag: ScratchFragment<RunLogBatch>,
    keys: Vec<OrderKey>,
    runs: Vec<HeldRun>,
    /// [`fragment_cost`] of the batch as read back: what it holds.
    resident: u64,
    /// [`fragment_cost`] as the spill recorded it ([`ScatterBuildPlan::costs`]),
    /// or [`Self::resident`] without recorded costs.
    recorded: u64,
}

impl Held {
    /// `frag`, read for `entry` of stream `ordinal` (id `id`), checked against
    /// both.
    fn new(
        frag: ScratchFragment<RunLogBatch>,
        entry: &ChunkEntry,
        ordinal: u32,
        id: LogStreamId,
        w: i64,
    ) -> Result<Self, ScatterBuildError> {
        let n = frag.batch.num_rows();
        if frag.stream.ordinal != ordinal || frag.stream.id != id || frag.stream != entry.stream {
            return Err(invariant(format!(
                "fragment of stream {:?} read for stream {ordinal} ({id:?})",
                frag.stream
            )));
        }
        if frag.source_rows.len() != n
            || frag.batch.cells().ts_ns.len() != n
            || n != entry.rows as usize
        {
            return Err(invariant(format!(
                "fragment of stream {ordinal} has {n} rows, {} source rows and {} timestamps \
                 for an entry of {}",
                frag.source_rows.len(),
                frag.batch.cells().ts_ns.len(),
                entry.rows
            )));
        }
        let ts = &frag.batch.cells().ts_ns;
        let mut keys: Vec<OrderKey> = Vec::with_capacity(n);
        let mut runs = Vec::new();
        for (input, rows) in frag.runs() {
            if rows.start != keys.len() || rows.end > n {
                return Err(invariant(format!(
                    "fragment of stream {ordinal} has a piece at rows {rows:?} after {}",
                    keys.len()
                )));
            }
            let mut start = rows.start;
            for i in rows.clone() {
                let key = OrderKey {
                    bucket: ts[i].div_euclid(w),
                    input,
                    row: frag.source_rows[i],
                };
                if i > start && keys.last().is_some_and(|prev| key <= *prev) {
                    runs.push(HeldRun {
                        rows: start..i,
                        next: start,
                    });
                    start = i;
                }
                keys.push(key);
            }
            if start < rows.end {
                runs.push(HeldRun {
                    rows: start..rows.end,
                    next: start,
                });
            }
        }
        if keys.len() != n {
            return Err(invariant(format!(
                "fragment of stream {ordinal} has pieces over {} of its {n} rows",
                keys.len()
            )));
        }
        let resident = fragment_cost(&frag.batch);
        Ok(Held {
            frag,
            keys,
            runs,
            resident,
            recorded: resident,
        })
    }

    /// What the fragment counts against its window and charges the tracker:
    /// the recorded cost, or what it holds where that is more. The batch
    /// read back holds the pushed batch's content, but its buffers are
    /// allocated by the decoder, not by the builder that grew the pushed
    /// ones, so the two heaps can differ. Where the decoded heap is the
    /// larger, [`ScatterBuildStats::fragments_past_recorded`] counts the
    /// fragment, and its window can load fewer fragments than
    /// [`plan_windows`] replayed: the build's windows and carries then
    /// follow the charges, not the plan, and the build goes on unless a
    /// carry passes the budget.
    fn charge(&self) -> u64 {
        self.recorded.max(self.resident)
    }

    fn done(&self) -> bool {
        self.runs.iter().all(|r| r.next >= r.rows.end)
    }
}

/// Rows of one held run, as the order iterator reads them. A run holds rows
/// of one piece, so of one input. Keys come from the slice computed once per
/// row when the fragment was loaded, which already carries the splits a
/// width above 1 makes, so the view does not recompute them.
struct RunView<'a> {
    keys: &'a [OrderKey],
    ts: &'a [i64],
}

impl StreamFragment for RunView<'_> {
    fn input_ordinal(&self) -> u32 {
        self.keys.first().map_or(0, |k| k.input)
    }

    fn len(&self) -> usize {
        self.keys.len()
    }

    fn ts(&self, index: usize) -> i64 {
        self.ts[index]
    }

    fn row_ordinal(&self, index: usize) -> u64 {
        self.keys[index].row
    }

    fn key_at(&self, index: usize, _quantum_ns: i64) -> OrderKey {
        self.keys[index]
    }
}

/// One window's emission: per held fragment in emission order, the row
/// ranges to append, and each run's new first unemitted row.
struct WindowOrder {
    groups: Vec<(usize, Vec<Range<usize>>)>,
    cuts: Vec<(usize, usize, usize)>,
    stats: ScatterOrderStats,
}

/// Order every held row below `bound` (every held row when `None`).
fn order_window(
    held: &[Held],
    bound: Option<OrderKey>,
    config: ScatterOrderConfig,
    stream: u32,
) -> Result<WindowOrder, ScatterBuildError> {
    let mut views = Vec::new();
    let mut at = Vec::new();
    let mut cuts = Vec::new();
    for (h, f) in held.iter().enumerate() {
        for (r, run) in f.runs.iter().enumerate() {
            let Some(keys) = f.keys.get(run.next..run.rows.end) else {
                continue;
            };
            let cut = run.next + bound.map_or(keys.len(), |b| keys.partition_point(|k| *k < b));
            if cut == run.next {
                continue;
            }
            views.push(RunView {
                keys: &f.keys[run.next..cut],
                ts: &f.frag.batch.cells().ts_ns[run.next..cut],
            });
            at.push((h, run.next));
            cuts.push((h, r, cut));
        }
    }
    let order = |source| ScatterBuildError::Order { stream, source };
    let mut iter = ScatterOrderIter::new(&views, config).map_err(order)?;
    let mut groups: Vec<(usize, Vec<Range<usize>>)> = Vec::new();
    for run in &mut iter {
        let run = run.map_err(order)?;
        let Some(&(h, base)) = at.get(run.fragment) else {
            return Err(invariant(format!(
                "order run of fragment {} past the {} views",
                run.fragment,
                at.len()
            )));
        };
        let rows = base + run.rows.start..base + run.rows.end;
        match groups.last_mut() {
            Some((last, ranges)) if *last == h => match ranges.last_mut() {
                Some(prev) if prev.end == rows.start => prev.end = rows.end,
                _ => ranges.push(rows),
            },
            _ => groups.push((h, vec![rows])),
        }
    }
    Ok(WindowOrder {
        groups,
        cuts,
        stats: iter.stats(),
    })
}

/// The recorded cost of `entry` of stream `ordinal` when `costs` is given,
/// else `resident`.
fn window_cost(
    costs: Option<&FragmentCosts>,
    ordinal: u32,
    entry: &ChunkEntry,
    resident: u64,
) -> Result<u64, ScatterBuildError> {
    match costs {
        None => Ok(resident),
        Some(costs) => costs.get(&(ordinal, entry.first)).copied().ok_or_else(|| {
            invariant(format!(
                "no recorded cost for the fragment of stream {ordinal} at {:?}",
                entry.first
            ))
        }),
    }
}

/// One window's load: entries from `next` on until the window charges held
/// ([`Held::charge`]) reach `budget` with `carried` already held, at least
/// one. Returns the entries back, the first one still unloaded, the
/// fragments, and the time spent in reads and in building keys. The load is
/// one [`cpu_step`] under `cpu`.
#[allow(clippy::too_many_arguments)]
async fn load_window(
    cpu: &UnitCpu,
    readers: Arc<[ExtentReader]>,
    costs: Option<Arc<FragmentCosts>>,
    pending: Vec<(usize, ChunkEntry)>,
    next: usize,
    carried: u64,
    budget: u64,
    ordinal: u32,
    id: LogStreamId,
    w: i64,
) -> Result<(Vec<(usize, ChunkEntry)>, usize, Vec<Held>, u64, u64), ScatterBuildError> {
    cpu_step(cpu, Unbudgeted::Blocking, move || {
        let mut next = next;
        let mut held = Vec::new();
        let mut bytes = carried;
        let mut read_ns = 0u64;
        let mut key_ns = 0u64;
        while let Some(&(r, entry)) = pending.get(next) {
            if !held.is_empty() && bytes >= budget {
                break;
            }
            let Some(reader) = readers.get(r) else {
                return Err(invariant(format!("no reader {r} for stream {ordinal}")));
            };
            let started = std::time::Instant::now();
            let mut frags = reader.read_entries_runs(std::slice::from_ref(&entry))?;
            read_ns += elapsed_ns(started);
            let (Some(frag), true) = (frags.pop(), frags.is_empty()) else {
                return Err(invariant(format!(
                    "one entry of stream {ordinal} read back as other than one fragment"
                )));
            };
            let started = std::time::Instant::now();
            let mut h = Held::new(frag, &entry, ordinal, id, w)?;
            key_ns += elapsed_ns(started);
            h.recorded = window_cost(costs.as_deref(), ordinal, &entry, h.resident)?;
            bytes = bytes.saturating_add(h.charge());
            held.push(h);
            next += 1;
        }
        Ok((pending, next, held, read_ns, key_ns))
    })
    .await
}

/// Each stream's chunk entries, each beside the index of its reader.
type StreamEntries = Vec<Vec<(usize, ChunkEntry)>>;

/// Every reader's chunk entries for `streams`, per stream sorted by
/// `(lower bound, lowest input, first key, reader)`, each stream's checked to
/// carry one id and `stream_records[j]` rows in all; and the largest frame.
fn list_entries(
    readers: &[ExtentReader],
    streams: Range<usize>,
    stream_records: &[u64],
    w: i64,
) -> Result<(StreamEntries, u64), ScatterBuildError> {
    let mut by_stream: StreamEntries = streams.clone().map(|_| Vec::new()).collect();
    let mut largest = 0u64;
    for (i, reader) in readers.iter().enumerate() {
        for (k, range) in reader.ranges().iter().enumerate() {
            if range.end as usize <= streams.start || range.start as usize >= streams.end {
                continue;
            }
            for e in reader.entries(k)? {
                let j = e.stream.ordinal as usize;
                if !streams.contains(&j) {
                    continue;
                }
                largest = largest.max(u64::from(e.len));
                by_stream[j - streams.start].push((i, e));
            }
        }
    }
    check_and_sort(&mut by_stream, streams.start, stream_records, w)?;
    Ok((by_stream, largest))
}

/// Check each stream's entries in `by_stream`, stream `first + offset` at
/// `offset`, to carry one id and `stream_records[j]` rows in all, and sort
/// them by `(lower bound, lowest input, first key, reader)`.
fn check_and_sort(
    by_stream: &mut StreamEntries,
    first: usize,
    stream_records: &[u64],
    w: i64,
) -> Result<(), ScatterBuildError> {
    for (offset, entries) in by_stream.iter_mut().enumerate() {
        let j = first + offset;
        let want = stream_records.get(j).copied().unwrap_or(0);
        let mut rows = 0u64;
        for (_, e) in entries.iter() {
            if entries
                .first()
                .is_some_and(|(_, f)| f.stream.id != e.stream.id)
            {
                return Err(invariant(format!(
                    "stream {j} has fragments of two stream ids"
                )));
            }
            rows = rows.saturating_add(u64::from(e.rows));
        }
        if rows != want {
            return Err(invariant(format!(
                "stream {j} has {rows} rows in scratch, {want} in the tally"
            )));
        }
        entries.sort_by_key(|(r, e)| (entry_lower_bound(e, w), e.lowest_input, e.first, *r));
    }
    Ok(())
}

/// The window charges `held` counts.
fn window_bytes(held: &[Held]) -> u64 {
    held.iter().fold(0u64, |a, h| a.saturating_add(h.charge()))
}

/// What [`plan_windows`] found the build's windows to be. The route logs it
/// beside the build's [`ScatterBuildStats::windows`] and
/// [`ScatterBuildStats::peak_carried_bytes`], and its differential test
/// asserts the two equal on every unit the route builds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct WindowPlan {
    /// Windows over every stream that load at least one fragment.
    pub(super) windows: u64,
    /// The most window cost one window carries into the next.
    pub(super) peak_carried_bytes: u64,
}

/// What [`plan_windows`] charges the tracker per listed chunk entry: the
/// entry as [`ExtentReader::peek_entries`] returns it and its copy beside its
/// reader index.
pub(super) const PLAN_ENTRY_BYTES: u64 =
    (std::mem::size_of::<ChunkEntry>() + std::mem::size_of::<(usize, ChunkEntry)>()) as u64;

/// Replay every stream's window loop from the readers' chunk entries and
/// `plan.costs`, reading no fragment, and refuse with
/// [`ScatterBuildError::CarryOverBudget`] the first stream, in ordinal
/// order, whose carry passes `plan.window_budget_bytes`. The build loads the
/// same entries in the same order, counts the same costs and holds a
/// fragment into the next window exactly when its largest row key reaches
/// the next window's bound, so a plan that passes is a build that never
/// refuses a carry, unless a fragment read back holds more than its
/// recorded cost: the build charges that one what it holds
/// ([`Held::charge`]) and counts it in
/// [`ScatterBuildStats::fragments_past_recorded`].
///
/// The pass runs reader range by reader range, every reader sharing one
/// range list. Resident at once: one range's chunk entries over every
/// reader, each as [`ExtentReader::peek_entries`] listed it (that call keeps
/// nothing it decodes) and as copied beside its reader index, plus the
/// `(last key, cost)` pairs of the stream being replayed. A range's entries
/// are charged to `tracker`'s decoded term at [`PLAN_ENTRY_BYTES`] each as
/// they are listed, and released before the next range is listed. Not
/// counted here: `plan.costs`, which the caller holds for the whole unit,
/// and the directory entries a reader kept in memory from its spill.
///
/// Refused with an invariant error under a width other than 1, where a
/// fragment's rows are not ordered by their full keys and its largest key
/// does not say whether the window emits it, without `plan.costs`, when the
/// readers' range lists differ, and when a stream in no reader range has
/// rows in the tally.
pub(super) async fn plan_windows(
    readers: Arc<[ExtentReader]>,
    stream_records: Vec<u64>,
    plan: &ScatterBuildPlan,
    tracker: Option<MergeMemoryTracker>,
) -> Result<WindowPlan, ScatterBuildError> {
    if plan.width_ns != 1 {
        return Err(invariant(format!(
            "scatter window plan at width {}, not 1",
            plan.width_ns
        )));
    }
    let Some(costs) = plan.costs.clone() else {
        return Err(invariant(
            "scatter window plan without recorded costs".to_string(),
        ));
    };
    let budget = plan.window_budget_bytes;
    blocking(move || {
        let ranges: Vec<Range<u32>> = readers
            .first()
            .map(|r| r.ranges().to_vec())
            .unwrap_or_default();
        if let Some(i) = readers.iter().position(|r| r.ranges() != ranges.as_slice()) {
            return Err(invariant(format!(
                "reader {i}'s ranges differ from reader 0's"
            )));
        }
        let uncovered = |from: usize, to: usize| {
            (from..to)
                .find(|j| stream_records.get(*j).is_some_and(|n| *n != 0))
                .map(|j| {
                    invariant(format!(
                        "stream {j} has rows in the tally and is in no reader range"
                    ))
                })
        };
        let mut covered = 0usize;
        for (k, r) in ranges.iter().enumerate() {
            let (start, end) = (r.start as usize, r.end as usize);
            if start < covered || start > end || end > stream_records.len() {
                return Err(invariant(format!(
                    "reader range {k} holds streams {r:?}, after {covered} of {}",
                    stream_records.len()
                )));
            }
            if let Some(e) = uncovered(covered, start) {
                return Err(e);
            }
            covered = end;
        }
        if let Some(e) = uncovered(covered, stream_records.len()) {
            return Err(e);
        }

        let mut charges = MergeCharges::new(tracker.as_ref());
        let mut found = WindowPlan::default();
        for (k, r) in ranges.iter().enumerate() {
            let span = r.start as usize..r.end as usize;
            let mut by_stream: StreamEntries = span.clone().map(|_| Vec::new()).collect();
            let mut charged = 0u64;
            for (i, reader) in readers.iter().enumerate() {
                let listed = reader.peek_entries(k)?;
                let bytes = (listed.len() as u64).saturating_mul(PLAN_ENTRY_BYTES);
                charges.decoded(0, bytes);
                charged = charged.saturating_add(bytes);
                for e in listed {
                    let j = e.stream.ordinal as usize;
                    let Some(slot) = j
                        .checked_sub(span.start)
                        .and_then(|offset| by_stream.get_mut(offset))
                    else {
                        return Err(invariant(format!(
                            "reader {i} range {k} lists stream {j}, outside {span:?}"
                        )));
                    };
                    slot.push((i, e));
                }
            }
            check_and_sort(&mut by_stream, span.start, &stream_records, 1)?;
            for (offset, pending) in by_stream.iter().enumerate() {
                let j = span.start + offset;
                let ordinal =
                    u32::try_from(j).map_err(|_| invariant(format!("stream {j} past u32")))?;
                replay_stream(ordinal, pending, &costs, budget, &mut found)?;
            }
            drop(by_stream);
            charges.release_decoded(charged);
        }
        Ok(found)
    })
    .await
}

/// [`plan_windows`] for stream `ordinal`, its entries `pending` sorted as
/// [`list_entries`] sorts them, adding its windows and carry to `found`.
fn replay_stream(
    ordinal: u32,
    pending: &[(usize, ChunkEntry)],
    costs: &FragmentCosts,
    budget: u64,
    found: &mut WindowPlan,
) -> Result<(), ScatterBuildError> {
    let mut next = 0usize;
    let mut held: Vec<(FullKey, u64)> = Vec::new();
    while next < pending.len() {
        let mut bytes = held.iter().fold(0u64, |a, h| a.saturating_add(h.1));
        let mut loaded = false;
        while let Some((_, e)) = pending.get(next) {
            if loaded && bytes >= budget {
                break;
            }
            let cost = window_cost(Some(costs), ordinal, e, 0)?;
            bytes = bytes.saturating_add(cost);
            held.push((e.last, cost));
            next += 1;
            loaded = true;
        }
        found.windows += 1;
        let Some((_, bound)) = pending.get(next) else {
            break;
        };
        held.retain(|(last, _)| *last >= bound.first);
        let carried = held.iter().fold(0u64, |a, h| a.saturating_add(h.1));
        found.peak_carried_bytes = found.peak_carried_bytes.max(carried);
        if carried > budget {
            return Err(ScatterBuildError::CarryOverBudget {
                stream: ordinal,
                carried,
                budget,
            });
        }
    }
    Ok(())
}

/// The open part of a [`PartCutter`].
struct OpenPart {
    writer: RlogWriter,
    estimate: u64,
    rows: u64,
    first_stream_id: Option<LogStreamId>,
    last_stream_id: Option<LogStreamId>,
    declared_accum: DeclaredStatAccum,
}

/// A part a [`PartCutter`] closed, not yet encoded.
struct ClosedPart {
    writer: RlogWriter,
    part_index: u32,
    first_stream_id: Option<LogStreamId>,
    last_stream_id: Option<LogStreamId>,
    declared_accum: DeclaredStatAccum,
    estimate: u64,
    /// Closed on the memory split target, not by a range's end or the finish.
    on_memory: bool,
}

/// `ColumnarPartBuilder`'s cut, made incremental: the same memory split
/// target, [`RangeCutter`], part numbering, estimates, stream bounds and
/// declared-stat fold, with closed parts handed out as they close
/// ([`Self::take_closed`]) rather than at the finish. Each batch holds one
/// stream's rows and the caller ends every stream itself.
struct PartCutter {
    identity: ObjectIdentity,
    indexed_fields: Vec<String>,
    key_index_fields: Vec<(String, KeyType)>,
    declared: Arc<DeclaredSchema>,
    writer: Arc<PartWriterSettings>,
    body_cells: BodyCellCharge,
    memory_target: u64,
    range: RangeCutter,
    part_index: u32,
    current: Option<OpenPart>,
    closed: Vec<ClosedPart>,
}

impl PartCutter {
    fn new(output: OutputSpec, memory_target: u64, range: RangeCutter, part_index: u32) -> Self {
        PartCutter {
            identity: output.identity,
            indexed_fields: output.indexed_fields,
            key_index_fields: output.key_index_fields,
            declared: output.declared,
            body_cells: BodyCellCharge::new(&output.writer.body_paths),
            writer: output.writer,
            memory_target,
            range,
            part_index,
            current: None,
            closed: Vec::new(),
        }
    }

    /// The open part's estimate, the writer term.
    fn open_estimate(&self) -> u64 {
        self.current.as_ref().map_or(0, |p| p.estimate)
    }

    fn take_closed(&mut self) -> Vec<ClosedPart> {
        std::mem::take(&mut self.closed)
    }

    /// Push every row of `batch`, closing a part at each row whose estimate
    /// takes the part to the memory split target. The estimate is taken per
    /// row ([`run_row_estimates`] and [`BodyCellCharge::heap`]); the declared stats fold each part's rows
    /// once the part's share of the batch is known ([`DeclaredRuns`]), so a
    /// run cut by a part boundary folds into each part only the rows it
    /// holds.
    fn push(&mut self, batch: RunLogBatch) -> Result<(), ScatterBuildError> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let cells = batch.cells();
        if cells.ts_ns.len() != n {
            return Err(invariant(format!(
                "batch of {n} rows has short row columns"
            )));
        }
        let blob_lens: Vec<usize> = cells.stream_attrs.iter().map(Vec::len).collect();
        let estimates = run_row_estimates(&batch, &blob_lens)?;
        // Rows `start..` are counted into the open part but not yet in its
        // writer or its declared fold.
        let mut start = 0;
        {
            let mut declared = DeclaredRuns::new(&self.declared, &batch)?;
            for (row, &estimate) in estimates.iter().enumerate() {
                let stream_id = cells
                    .stream_refs
                    .get(row)
                    .and_then(|&r| cells.stream_ids.get(r as usize))
                    .copied()
                    .ok_or_else(|| invariant(format!("row {row} has no stream")))?;
                let memory_target = self.memory_target;
                let body_cells = self.body_cells.heap(cells.body.get(row));
                let part = self.open_part()?;
                part.estimate = part
                    .estimate
                    .saturating_add(estimate)
                    .saturating_add(body_cells);
                part.rows += 1;
                part.first_stream_id =
                    Some(part.first_stream_id.map_or(stream_id, |m| m.min(stream_id)));
                part.last_stream_id =
                    Some(part.last_stream_id.map_or(stream_id, |m| m.max(stream_id)));
                if part.estimate >= memory_target {
                    declared.observe_rows(&mut part.declared_accum, start..row + 1)?;
                    let rows = batch.slice(start..row + 1)?;
                    self.write(rows)?;
                    start = row + 1;
                    self.close_part(true)?;
                }
            }
            if start < n {
                let Some(part) = self.current.as_mut() else {
                    return Err(invariant(format!("rows {start}..{n} have no open part")));
                };
                declared.observe_rows(&mut part.declared_accum, start..n)?;
            }
        }
        match start {
            0 => self.write(batch),
            s if s < n => self.write(batch.slice(s..n)?),
            _ => Ok(()),
        }
    }

    /// Mark the end of one stream's rows, as `PartSink`'s `end_stream` does:
    /// when that closes the open range, the part in progress closes and the
    /// next part is numbered from the new range's first index.
    fn end_stream(&mut self) -> Result<(), ScatterBuildError> {
        if !self.range.end_stream() {
            return Ok(());
        }
        let cutter = self.range;
        if self.current.as_ref().is_some_and(|p| p.rows > 0) {
            self.close_part(false)?;
        }
        if cutter.first < u64::from(self.part_index) {
            return Err(invariant(format!(
                "range {} opens at part index {} below the {} already used",
                cutter.range, cutter.first, self.part_index
            )));
        }
        self.part_index = u32::try_from(cutter.first).map_err(|_| cutter.refusal(cutter.first))?;
        Ok(())
    }

    /// Close the trailing part, after the check `PartSink`'s finish makes:
    /// the cutter must have seen the records its windows were drawn for.
    fn finish(&mut self) -> Result<(), ScatterBuildError> {
        if self.range.emitted != self.range.end {
            return Err(invariant(format!(
                "a scatter build cutting ranges emitted through record {} of the {} its \
                 windows were drawn for",
                self.range.emitted, self.range.end
            )));
        }
        if self.current.as_ref().is_some_and(|p| p.rows > 0) {
            self.close_part(false)?;
        }
        Ok(())
    }

    /// The open part, opened first if none is, after the cutter's window
    /// check and its count of the row about to join it.
    fn open_part(&mut self) -> Result<&mut OpenPart, ScatterBuildError> {
        if self.current.is_none() {
            if u64::from(self.part_index) >= self.range.open_limit() {
                return Err(self.range.refusal(u64::from(self.part_index)).into());
            }
            self.current = Some(OpenPart {
                writer: PartBuilder::configured_writer(
                    &self.identity,
                    &self.indexed_fields,
                    &self.key_index_fields,
                    &self.writer,
                ),
                estimate: 0,
                rows: 0,
                first_stream_id: None,
                last_stream_id: None,
                declared_accum: DeclaredStatAccum::new(Arc::clone(&self.declared)),
            });
        }
        self.range.push();
        self.current
            .as_mut()
            .ok_or_else(|| invariant("no open part".to_string()))
    }

    fn write(&mut self, rows: RunLogBatch) -> Result<(), ScatterBuildError> {
        let Some(part) = self.current.as_mut() else {
            return Err(invariant(format!(
                "{} rows have no open part",
                rows.num_rows()
            )));
        };
        part.writer.push_runs(rows)?;
        Ok(())
    }

    fn close_part(&mut self, on_memory: bool) -> Result<(), ScatterBuildError> {
        let Some(part) = self.current.take() else {
            return Ok(());
        };
        self.closed.push(ClosedPart {
            writer: part.writer,
            part_index: self.part_index,
            first_stream_id: part.first_stream_id,
            last_stream_id: part.last_stream_id,
            declared_accum: part.declared_accum,
            estimate: part.estimate,
            on_memory,
        });
        self.part_index = self
            .part_index
            .checked_add(1)
            .ok_or_else(|| invariant("part index past u32::MAX".to_string()))?;
        Ok(())
    }
}

/// Where a range worker's closed parts go: each encodes on its own task
/// through the read gate, and the oldest lands through `finalize_part` once
/// more than `max(E - 1, 1)` wait, so parts land in part-index order.
struct Landing<'a> {
    store: &'a dyn ObjectStoreBackend,
    bucket: &'a Bucket,
    config: &'a CompactorConfig,
    input_set_hash: &'a [u8; 32],
    dry_run: bool,
    retain_bytes: bool,
    tracker: Option<&'a MergeMemoryTracker>,
    stop: &'a LevelStop,
    builders: usize,
    pending: VecDeque<PendingPart>,
    parts: Vec<BuiltPart>,
    encode_ns: Arc<AtomicU64>,
    encode_totals: Arc<std::sync::Mutex<EncodeStats>>,
    cpu: &'a UnitCpu,
    /// This range worker's count-index builder, when the build has one.
    count_index: Option<CountIndexWorker>,
    #[cfg(test)]
    hold: Option<Arc<EncodeHold>>,
    /// Whether this worker has yet to spawn its first encode, and that
    /// encode's signal that it is inside its body: under a step probe the
    /// worker waits for it before it goes on.
    #[cfg(test)]
    first_encode: bool,
    #[cfg(test)]
    first_entered: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl Landing<'_> {
    /// Queue `part` behind the ones still encoding, moving its bytes to the
    /// in-flight writer term, then land the oldest parts until
    /// `max(E - 1, 1)` wait.
    async fn queue(&mut self, part: ClosedPart) -> Result<(), ScatterBuildError> {
        if let Some(t) = self.tracker {
            if part.on_memory {
                t.note_memory_target_flush();
            }
            t.add_writer_in_flight(part.estimate);
        }
        let staging = self.count_index.as_ref().and_then(CountIndexWorker::stage);
        note_published_encode(self.config, self.count_index.as_ref());
        let task = self.spawn_encode(part.writer, part.part_index, part.estimate, staging.clone());
        self.pending.push_back(PendingPart {
            encoded: PendingEncode::Task(task),
            part_index: part.part_index,
            first_stream_id: part.first_stream_id,
            last_stream_id: part.last_stream_id,
            declared_accum: part.declared_accum,
            charged: part.estimate,
            staging,
        });
        #[cfg(test)]
        if let Some(entered) = self.first_entered.take() {
            // An encode that failed before its body dropped the sender.
            let _ = entered.await;
        }
        let waiting = self.builders.saturating_sub(1).max(1);
        while self.pending.len() > waiting {
            self.land_oldest().await?;
        }
        Ok(())
    }

    /// Encode `writer` on its own task, through the read gate, sized by the
    /// part's memory estimate, staging its body tokens into `staging` when
    /// there is one. Under a unit CPU budget the task takes a
    /// permit before it asks the gate and gives it back once the gate has
    /// returned, so no more of the unit's encodes are at the gate than the
    /// budget has share permits. An encode that gets a permit of the
    /// budget's idle tier runs on the maintenance CPU pool and does not ask
    /// the gate ([`UnitCpu::run_gated`]).
    fn spawn_encode(
        &mut self,
        writer: RlogWriter,
        part_index: u32,
        size: u64,
        staging: Option<StagingSlot>,
    ) -> tokio::task::JoinHandle<Result<(Vec<u8>, WriteStats), MaintainError>> {
        let gate = self.config.read_gate.clone();
        let input_set_hash = *self.input_set_hash;
        let encode_ns = Arc::clone(&self.encode_ns);
        let encode_totals = Arc::clone(&self.encode_totals);
        let cpu = self.cpu.clone();
        #[cfg(test)]
        let hold = self
            .hold
            .clone()
            .map(|h| (h.spawned.fetch_add(1, Ordering::SeqCst), h));
        #[cfg(test)]
        let probe = cpu.probe().map(|probe| {
            let entered = std::mem::replace(&mut self.first_encode, false).then(|| {
                let (entered, wait) = tokio::sync::oneshot::channel();
                self.first_entered = Some(wait);
                entered
            });
            (probe, entered)
        });
        tokio::spawn(
            async move {
                #[cfg(test)]
                if let Some((0, h)) = &hold
                    && let Ok(permit) = h.later_done.acquire_many(2).await
                {
                    permit.forget();
                    tokio::time::sleep(EncodeHold::LINGER).await;
                }
                let encode = move || {
                    // A worker's first encode says it is inside, then is held
                    // there when the probe holds it.
                    #[cfg(test)]
                    let _inside = probe.map(|(probe, entered)| {
                        let inside = probe.enter(entered.is_some());
                        if let Some(entered) = entered {
                            let _ = entered.send(());
                        }
                        inside.hold();
                        inside
                    });
                    let started = std::time::Instant::now();
                    let encoded = match staging {
                        Some(slot) => PartBuilder::finish_part(
                            writer,
                            &input_set_hash,
                            part_index,
                            Some(slot),
                        )
                        .map(|(bytes, stats)| (bytes, stats, EncodeStats::default())),
                        None => writer
                            .finish_compacted_with_encode_stats(
                                1,
                                input_set_hash.to_vec(),
                                part_index,
                            )
                            .map_err(MaintainError::from),
                    };
                    encode_ns.fetch_add(elapsed_ns(started), Ordering::Relaxed);
                    encoded.map(|(bytes, stats, encode)| {
                        encode_totals
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .add(&encode);
                        (bytes, stats)
                    })
                };
                let encoded = cpu
                    .run_gated(&gate, size, "scatter build encode", encode)
                    .await?;
                #[cfg(test)]
                if let Some((ordinal, h)) = &hold {
                    h.finished
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(part_index);
                    if matches!(ordinal, 1 | 2) {
                        h.later_done.add_permits(1);
                    }
                }
                encoded
            }
            .with_current_subscriber(),
        )
    }

    /// Wait for the oldest queued part's encode, PUT it, and release its
    /// in-flight charge.
    async fn land_oldest(&mut self) -> Result<(), ScatterBuildError> {
        let Some(part) = self.pending.pop_front() else {
            return Ok(());
        };
        let landing = PartLanding {
            store: self.store,
            bucket: self.bucket,
            config: self.config,
            input_set_hash: self.input_set_hash,
            dry_run: self.dry_run,
            retain_bytes: self.retain_bytes,
            tracker: self.tracker,
            stop: Some(self.stop),
            cpu: Some(self.cpu),
            count_index: self.count_index.as_ref(),
        };
        let built = landing.land(part).await?;
        self.parts.push(built);
        Ok(())
    }

    /// Land every part still encoding, then end the count-index builder,
    /// whose stagings are all committed by then.
    async fn finish(mut self) -> Result<(Vec<BuiltPart>, Option<WorkerDone>), ScatterBuildError> {
        while !self.pending.is_empty() {
            self.land_oldest().await?;
        }
        let index = self.count_index.take().map(CountIndexWorker::finish);
        Ok((std::mem::take(&mut self.parts), index))
    }
}

/// An error return or unwind drops the landing with encodes in flight and the
/// open part charged; the next merge on the tracker must read neither.
impl Drop for Landing<'_> {
    fn drop(&mut self) {
        for part in self.pending.drain(..) {
            if let PendingEncode::Task(task) = &part.encoded {
                task.abort();
            }
            if let Some(t) = self.tracker {
                t.release_writer_in_flight(part.charged);
            }
        }
        if let Some(t) = self.tracker {
            t.set_writer_bytes(0);
        }
    }
}

/// What every range worker of one build reads, borrowed.
struct BuildWork<'a> {
    store: &'a dyn ObjectStoreBackend,
    bucket: &'a Bucket,
    input_set_hash: &'a [u8; 32],
    dry_run: bool,
    retain_bytes: bool,
    readers: &'a Arc<[ExtentReader]>,
    stream_records: &'a [u64],
    ranges: &'a [Range<usize>],
    windows: RangeWindows,
    /// The records before each range, aligned with `ranges`, then the total.
    befores: &'a [u64],
    plan: &'a ScatterBuildPlan,
    stop: &'a BuildStop,
    scratch: &'a Arc<ScratchLive>,
}

/// The run-form cells of `batch`, one per row of a run per pair of the run's
/// set, and its distinct non-empty sets some run names.
fn run_form_counts(batch: &RunLogBatch) -> (u64, u64) {
    let mut named = vec![false; batch.num_sets()];
    let mut cells = 0u64;
    let mut k = 0;
    while let Some((rows, s)) = batch.run(k) {
        k += 1;
        let pairs = batch.set(s as usize).len() as u64;
        if pairs == 0 {
            continue;
        }
        cells = cells.saturating_add(pairs.saturating_mul(rows.len() as u64));
        if let Some(n) = named.get_mut(s as usize) {
            *n = true;
        }
    }
    (cells, named.iter().filter(|n| **n).count() as u64)
}

/// One range worker's window charges on its tracker, owned so the window
/// step takes them to the thread it runs on: the decoded bytes of the
/// fragments held and the pass rows of the batch being cut. Each method
/// makes the tracker call [`MergeCharges`] makes under the same name, and
/// the drop releases what is still charged.
struct WindowCharges {
    tracker: Option<MergeMemoryTracker>,
    decoded: u64,
    pass_rows: u64,
}

impl WindowCharges {
    fn new(tracker: Option<&MergeMemoryTracker>) -> Self {
        WindowCharges {
            tracker: tracker.cloned(),
            decoded: 0,
            pass_rows: 0,
        }
    }

    fn decoded(&mut self, bytes: u64) {
        if let Some(t) = &self.tracker {
            t.block_decoded(0, bytes);
            self.decoded = self.decoded.saturating_add(bytes);
        }
    }

    fn release_decoded(&mut self, bytes: u64) {
        let bytes = bytes.min(self.decoded);
        if let Some(t) = &self.tracker {
            t.block_released(bytes);
        }
        self.decoded -= bytes;
    }

    fn add_pass_rows(&mut self, bytes: u64) {
        if let Some(t) = &self.tracker {
            t.add_pass_row_bytes(bytes);
            self.pass_rows = self.pass_rows.saturating_add(bytes);
        }
    }

    fn release_pass_rows(&mut self, bytes: u64) {
        let bytes = bytes.min(self.pass_rows);
        if let Some(t) = &self.tracker {
            t.release_pass_row_bytes(bytes);
        }
        self.pass_rows -= bytes;
    }
}

impl Drop for WindowCharges {
    fn drop(&mut self) {
        if let Some(t) = &self.tracker {
            t.block_released(self.decoded);
            t.release_pass_row_bytes(self.pass_rows);
        }
    }
}

/// What a window's rows go into: the batch being appended, the cutter, the
/// worker's charges and its counts.
struct WindowOut {
    builder: RunBatchBuilder,
    cutter: PartCutter,
    charges: WindowCharges,
    stats: ScatterBuildStats,
}

impl WindowOut {
    /// Take the batch being appended, if it holds rows, and cut it. Returns
    /// whether a batch was cut.
    fn take_and_push(&mut self) -> Result<bool, ScatterBuildError> {
        if self.builder.is_empty() {
            return Ok(false);
        }
        let started = std::time::Instant::now();
        let batch = self.builder.take()?;
        self.stats.append_ns += elapsed_ns(started);
        let (run_cells, run_sets) = run_form_counts(&batch);
        self.stats.run_cells += run_cells;
        self.stats.run_sets += run_sets;
        let heap = batch.heap_bytes() as u64;
        self.charges.add_pass_rows(heap);
        let started = std::time::Instant::now();
        let pushed = self.cutter.push(batch);
        self.stats.cut_ns += elapsed_ns(started);
        self.charges.release_pass_rows(heap);
        pushed?;
        self.stats.batches += 1;
        Ok(true)
    }

    /// Charge the open part to the tracker's writer term.
    fn charge_open_part(&self) {
        if let Some(t) = &self.charges.tracker {
            t.set_writer_bytes(self.cutter.open_estimate());
        }
    }
}

/// One window's emission: every held row below `bound` (every held row when
/// `None`) of stream `stream`, ordered under `config`. `resume` is the
/// window's order once made and its first group not yet appended, set when a
/// step stops at a part close.
struct WindowEmit {
    bound: Option<OrderKey>,
    config: ScatterOrderConfig,
    stream: u32,
    resume: Option<(WindowOrder, usize)>,
}

/// What a range worker's window step owns while it runs, so the step can run
/// on another thread than the worker's: the fragments the stream holds and
/// where their rows go.
struct WindowWork {
    held: Vec<Held>,
    out: WindowOut,
}

impl WindowWork {
    /// Run `emit` until a part closes or the window ends: order the window
    /// (once), append its rows in that order, and cut the batch at
    /// [`EMIT_BATCH_ROWS`] rows. A cut that closes no part charges the open
    /// part and goes on. A cut that closes one stops the step, which returns
    /// the emission still to run, so the caller queues the part before the
    /// rows after it are cut. At the window's end the spent fragments are
    /// released and the last batch cut, and nothing is left to run.
    ///
    /// Returns what is left of `emit`, and whether a batch was cut since the
    /// open part was last charged.
    fn emit(
        &mut self,
        mut emit: WindowEmit,
    ) -> Result<(Option<WindowEmit>, bool), ScatterBuildError> {
        let WindowWork { held, out } = self;
        let (order, mut at) = match emit.resume.take() {
            Some(resume) => resume,
            None => {
                let started = std::time::Instant::now();
                let order = order_window(held, emit.bound, emit.config, emit.stream)?;
                out.stats.order_ns += elapsed_ns(started);
                out.stats.absorb_order(&order.stats);
                (order, 0)
            }
        };
        {
            // A source's maps hold for one built batch, and a step stops
            // only just after a batch was taken, so the sources of a resumed
            // window start where the ones before them would have.
            let mut sources: Vec<Option<RunAppendSource<'_>>> = held.iter().map(|_| None).collect();
            while let Some((h, rows)) = order.groups.get(at) {
                let started = std::time::Instant::now();
                let (Some(slot), Some(f)) = (sources.get_mut(*h), held.get(*h)) else {
                    return Err(invariant(format!("order group of fragment {h} not held")));
                };
                let src = match slot {
                    Some(src) => src,
                    None => slot.insert(RunAppendSource::new(&f.frag.batch)?),
                };
                out.builder.append_row_runs(src, rows)?;
                out.stats.append_ns += elapsed_ns(started);
                at += 1;
                if out.builder.num_rows() >= EMIT_BATCH_ROWS && out.take_and_push()? {
                    if out.cutter.closed.is_empty() {
                        out.charge_open_part();
                    } else {
                        emit.resume = Some((order, at));
                        return Ok((Some(emit), true));
                    }
                }
            }
        }
        for &(h, r, cut) in &order.cuts {
            if let Some(run) = held.get_mut(h).and_then(|f| f.runs.get_mut(r)) {
                run.next = cut;
            }
        }
        let charges = &mut out.charges;
        held.retain(|h| {
            if h.done() {
                charges.release_decoded(h.charge());
                false
            } else {
                true
            }
        });
        // Taken once the window's spent fragments are released, so the batch
        // holds at most what one window emitted.
        let cut = out.take_and_push()?;
        Ok((None, cut))
    }
}

/// One range worker's emission state: its window work and the landing.
struct Emitter<'a> {
    cpu: &'a UnitCpu,
    /// `None` only while a window step has it.
    work: Option<WindowWork>,
    landing: Landing<'a>,
    tracker: Option<&'a MergeMemoryTracker>,
}

fn lost_window_work() -> ScatterBuildError {
    invariant("scatter build worker lost its window work".to_string())
}

impl Emitter<'_> {
    fn work(&mut self) -> Result<&mut WindowWork, ScatterBuildError> {
        self.work.as_mut().ok_or_else(lost_window_work)
    }

    /// Emit one window: run its step ([`WindowWork::emit`]) as a
    /// [`cpu_step`] until nothing of it is left, queueing the parts each
    /// step closed before the next one runs.
    async fn emit_window(&mut self, emit: WindowEmit) -> Result<(), ScatterBuildError> {
        let mut left = Some(emit);
        while let Some(emit) = left.take() {
            let mut work = self.work.take().ok_or_else(lost_window_work)?;
            let (work, rest, cut) = cpu_step(self.cpu, Unbudgeted::Inline, move || {
                let (rest, cut) = work.emit(emit)?;
                Ok((work, rest, cut))
            })
            .await?;
            self.work = Some(work);
            if cut {
                self.drain().await?;
            }
            left = rest;
        }
        Ok(())
    }

    /// Take the batch being appended, if it holds rows, and cut it, as a
    /// [`cpu_step`].
    async fn take_and_push(&mut self) -> Result<(), ScatterBuildError> {
        if self.work()?.out.builder.is_empty() {
            return Ok(());
        }
        let mut work = self.work.take().ok_or_else(lost_window_work)?;
        let (work, cut) = cpu_step(self.cpu, Unbudgeted::Inline, move || {
            let cut = work.out.take_and_push()?;
            Ok((work, cut))
        })
        .await?;
        self.work = Some(work);
        if cut {
            self.drain().await?;
        }
        Ok(())
    }

    /// Charge the open part and queue every part the cutter closed.
    async fn drain(&mut self) -> Result<(), ScatterBuildError> {
        let out = &mut self.work.as_mut().ok_or_else(lost_window_work)?.out;
        let closed = out.cutter.take_closed();
        // The open part is charged before the closed ones queue, so a closed
        // part's rows are not also charged as the open part's.
        if let Some(t) = self.tracker {
            t.set_writer_bytes(out.cutter.open_estimate());
        }
        for part in closed {
            self.landing.queue(part).await?;
        }
        Ok(())
    }
}

/// Build the `assigned` ranges of `work`, in order, into published parts under
/// `config`, the worker's share of the build's. The cutter is seeded at the
/// first assigned range, so the parts are numbered as level 2's range worker
/// numbers them. The stop token is checked before each range and each window,
/// and by `finalize_part` before each part PUT. `count_index` is the worker's
/// count-index builder, when the build has one.
async fn build_worker_ranges(
    work: &BuildWork<'_>,
    assigned: Range<usize>,
    config: &CompactorConfig,
    output: OutputSpec,
    count_index: Option<CountIndexWorker>,
) -> Result<WorkerOutput, ScatterBuildError> {
    let plan = work.plan;
    let w = plan.width_ns;
    let streams = level2_streams(work.ranges, &assigned);
    let tracker = config.merge_memory_tracker.as_ref();
    let (Some(&before), Some(&end)) = (
        work.befores.get(assigned.start),
        work.befores.get(assigned.end),
    ) else {
        return Err(invariant(format!(
            "scatter build ranges {assigned:?} pass the {} range starts",
            work.befores.len()
        )));
    };
    let cutter = RangeCutter::seeded(work.windows, before, assigned.start as u64, end)?;
    let first = u32::try_from(cutter.first).map_err(|_| cutter.refusal(cutter.first))?;
    let (mut entries, largest) = {
        let readers = Arc::clone(work.readers);
        let streams = streams.clone();
        let stream_records = work.stream_records.to_vec();
        cpu_step(&plan.cpu, Unbudgeted::Blocking, move || {
            list_entries(&readers, streams, &stream_records, w)
        })
        .await?
    };
    let mut renewal = RenewalSpacing::new(lease_renewal_spacing(config, largest, largest).1);
    let order_config = ScatterOrderConfig {
        quantum_ns: w,
        max_open_heads: plan.max_open_heads,
    };
    let budget = plan.window_budget_bytes;
    let mut emit = Emitter {
        cpu: &plan.cpu,
        work: Some(WindowWork {
            held: Vec::new(),
            out: WindowOut {
                builder: RunBatchBuilder::new(),
                cutter: PartCutter::new(output, config.rlog_memory_target_bytes(), cutter, first),
                charges: WindowCharges::new(tracker),
                stats: ScatterBuildStats::default(),
            },
        }),
        landing: Landing {
            store: work.store,
            bucket: work.bucket,
            config,
            input_set_hash: work.input_set_hash,
            dry_run: work.dry_run,
            retain_bytes: work.retain_bytes,
            tracker,
            stop: &work.stop.level,
            builders: plan.encode_tasks,
            pending: VecDeque::new(),
            parts: Vec::new(),
            encode_ns: Arc::new(AtomicU64::new(0)),
            encode_totals: Arc::default(),
            cpu: &plan.cpu,
            count_index,
            #[cfg(test)]
            hold: plan.encode_hold.clone(),
            #[cfg(test)]
            first_encode: true,
            #[cfg(test)]
            first_entered: None,
        },
        tracker,
    };
    let assigned_count = assigned.len() as u64;
    for r in assigned {
        if work.stop.is_stopped() {
            return Err(work.stop.halted());
        }
        let Some(range) = work.ranges.get(r) else {
            return Err(invariant(format!(
                "scatter build range {r} is not among {} ranges",
                work.ranges.len()
            )));
        };
        let open = emit.work()?.out.cutter.range.range;
        if open != r as u64 {
            return Err(invariant(format!(
                "scatter build range {r} starts while the cut holds range {open} open"
            )));
        }
        for j in range.clone() {
            let pending = entries
                .get_mut(j - streams.start)
                .map(std::mem::take)
                .ok_or_else(|| invariant(format!("stream {j} has no entry list")))?;
            let ordinal =
                u32::try_from(j).map_err(|_| invariant(format!("stream {j} past u32")))?;
            build_stream(
                work,
                config,
                &mut emit,
                &mut renewal,
                ordinal,
                pending,
                order_config,
                budget,
            )
            .await?;
            emit.take_and_push().await?;
            let out = &mut emit.work()?.out;
            out.cutter.end_stream()?;
            out.stats.streams += 1;
            emit.drain().await?;
            for (reader, k) in work.scratch.finish_stream(work.readers, ordinal)? {
                let readers = Arc::clone(work.readers);
                let scratch = Arc::clone(work.scratch);
                blocking(move || scratch.release(&readers, reader, k)).await?;
            }
        }
    }
    let cutter = &mut emit.work()?.out.cutter;
    let cut = cutter.range.ranges();
    if cut != assigned_count {
        return Err(invariant(format!(
            "scatter build worker cut {cut} ranges from its records, assigned {assigned_count}"
        )));
    }
    cutter.finish()?;
    emit.drain().await?;
    let Emitter { landing, work, .. } = emit;
    let work = work.ok_or_else(lost_window_work)?;
    let mut stats = work.out.stats;
    // Dropped before the landing finishes, which releases the charges.
    drop(work);
    let encode_ns = Arc::clone(&landing.encode_ns);
    let encode_totals = Arc::clone(&landing.encode_totals);
    let (parts, index) = landing.finish().await?;
    stats.encode_ns = encode_ns.load(Ordering::Relaxed);
    stats.encode = *encode_totals
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Ok((parts, stats, index))
}

/// Build stream `ordinal` from its entries `pending`, sorted as
/// [`list_entries`] sorts them, window by window, appending its rows in merge
/// order into `emit`.
#[allow(clippy::too_many_arguments)]
async fn build_stream(
    work: &BuildWork<'_>,
    config: &CompactorConfig,
    emit: &mut Emitter<'_>,
    renewal: &mut RenewalSpacing,
    ordinal: u32,
    mut pending: Vec<(usize, ChunkEntry)>,
    order_config: ScatterOrderConfig,
    budget: u64,
) -> Result<(), ScatterBuildError> {
    let w = order_config.quantum_ns;
    let Some(id) = pending.first().map(|(_, e)| e.stream.id) else {
        return Ok(());
    };
    let mut next = 0usize;
    loop {
        if work.stop.is_stopped() {
            return Err(work.stop.halted());
        }
        if next < pending.len() {
            let carried = window_bytes(&emit.work()?.held);
            let (back, after, loaded, read_ns, key_ns) = load_window(
                &work.plan.cpu,
                Arc::clone(work.readers),
                work.plan.costs.clone(),
                pending,
                next,
                carried,
                budget,
                ordinal,
                id,
                w,
            )
            .await?;
            pending = back;
            next = after;
            let WindowWork { held, out } = emit.work()?;
            let WindowOut { charges, stats, .. } = out;
            stats.windows += 1;
            stats.read_ns += read_ns;
            stats.order_ns += key_ns;
            for h in loaded {
                charges.decoded(h.charge());
                stats.largest_fragment_bytes = stats.largest_fragment_bytes.max(h.charge());
                stats.smallest_fragment_bytes = if stats.fragments_loaded == 0 {
                    h.charge()
                } else {
                    stats.smallest_fragment_bytes.min(h.charge())
                };
                if h.resident > h.recorded {
                    stats.fragments_past_recorded += 1;
                }
                stats.fragments_loaded += 1;
                stats.rows += h.keys.len() as u64;
                held.push(h);
                renewal.tick(config, work.store).await?;
            }
            let holding = window_bytes(held);
            stats.peak_held_bytes = stats.peak_held_bytes.max(holding);
        }
        let bound = pending.get(next).map(|(_, e)| entry_lower_bound(e, w));
        emit.emit_window(WindowEmit {
            bound,
            config: order_config,
            stream: ordinal,
            resume: None,
        })
        .await?;
        let WindowWork { held, out } = emit.work()?;
        if next >= pending.len() {
            if !held.is_empty() {
                return Err(invariant(format!(
                    "stream {ordinal} holds rows after its last window"
                )));
            }
            return Ok(());
        }
        let carried = window_bytes(held);
        out.stats.peak_carried_bytes = out.stats.peak_carried_bytes.max(carried);
        if carried > budget {
            return Err(ScatterBuildError::CarryOverBudget {
                stream: ordinal,
                carried,
                budget,
            });
        }
    }
}

/// What every range worker of a multi-worker build shares, owned so each
/// worker runs as its own task: the readers and ranges, the stop token, and
/// the target store, reached through a [`StoreProxy`] the caller's task
/// serves.
struct BuildShared {
    store: StoreProxy,
    bucket: Bucket,
    input_set_hash: [u8; 32],
    dry_run: bool,
    retain_bytes: bool,
    readers: Arc<[ExtentReader]>,
    stream_records: Vec<u64>,
    ranges: Vec<Range<usize>>,
    windows: RangeWindows,
    befores: Vec<u64>,
    plan: ScatterBuildPlan,
    stop: Arc<BuildStop>,
    scratch: Arc<ScratchLive>,
}

/// A range worker's parts, what it did, and its ended count-index builder.
type WorkerOutput = (Vec<BuiltPart>, ScatterBuildStats, Option<WorkerDone>);

/// One range worker task: `worker` of `workers`, building into `count_index`
/// when given. An error stops every worker
/// through the shared token and yields `None`.
async fn build_worker(
    shared: Arc<BuildShared>,
    worker: usize,
    workers: usize,
    config: CompactorConfig,
    output: OutputSpec,
    count_index: Option<CountIndexWorker>,
) -> Option<WorkerOutput> {
    let work = BuildWork {
        store: &shared.store,
        bucket: &shared.bucket,
        input_set_hash: &shared.input_set_hash,
        dry_run: shared.dry_run,
        retain_bytes: shared.retain_bytes,
        readers: &shared.readers,
        stream_records: &shared.stream_records,
        ranges: &shared.ranges,
        windows: shared.windows,
        befores: &shared.befores,
        plan: &shared.plan,
        stop: &shared.stop,
        scratch: &shared.scratch,
    };
    let assigned = level2_assignment(shared.ranges.len(), workers, worker);
    match build_worker_ranges(&work, assigned, &config, output, count_index).await {
        Ok(done) => Some(done),
        Err(e) => {
            shared.stop.fail(e);
            None
        }
    }
}

/// A build's range worker tasks, aborted if the build is dropped before they
/// end.
struct BuildTasks(Vec<tokio::task::JoinHandle<Option<WorkerOutput>>>);

impl BuildTasks {
    /// Every worker's result. A worker task that panicked resumes the panic
    /// here.
    async fn join(&mut self, stop: &BuildStop) -> Vec<Option<WorkerOutput>> {
        futures::future::join_all(self.0.iter_mut().map(|task| async move {
            match task.await {
                Ok(done) => done,
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(e) => {
                    stop.fail(invariant(format!("scatter build worker task: {e}")));
                    None
                }
            }
        }))
        .await
    }
}

impl Drop for BuildTasks {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

/// Build the published parts of a unit whose rows `readers` hold, one reader
/// per spill worker, with `stream_records[j]` rows for stream ordinal `j`, in
/// the order the two-level merge emits them, under `plan`. Returns the parts
/// in part-index order.
///
/// Under [`IndexPlan::Build`] the range workers started, however many of the
/// plan's the ranges leave, share one
/// [`CompactorConfig::count_index_builder_budget_bytes`] equally. The merged
/// index, or the reason there is none, comes back in
/// [`ScatterBuild::count_index`]; no failure of it fails the build.
///
/// Refused before any read: a stored-size target below the memory split
/// target ([`ScatterIneligible::StoredTargetBelowMemory`]), a width that is
/// not positive, more streams than `u32` ordinals, a reader range past the
/// streams, and a unit too large for the part key space. Refused while
/// building, the parts landed so far having been PUT: a stream whose
/// carry passes the window budget ([`ScatterBuildError::CarryOverBudget`]),
/// a window whose runs overlap past `max_open_heads`
/// ([`ScatterBuildError::Order`]), and scratch that disagrees with the
/// tally.
pub(super) async fn build_parts(
    target: &TwoLevelTarget<'_>,
    readers: Arc<[ExtentReader]>,
    stream_records: &[u64],
    plan: &ScatterBuildPlan,
    output: OutputSpec,
    index_plan: IndexPlan,
) -> Result<ScatterBuild, ScatterBuildError> {
    let config = target.config;
    let memory_target = config.rlog_memory_target_bytes();
    let stored_target = config.rlog_stored_target_bytes();
    if stored_target < memory_target {
        return Err(ScatterIneligible::StoredTargetBelowMemory {
            stored_target,
            memory_target,
        }
        .into());
    }
    if plan.width_ns <= 0 {
        return Err(invariant(format!(
            "scatter build width {} is not positive",
            plan.width_ns
        )));
    }
    let n = stream_records.len();
    if u32::try_from(n).is_err() {
        return Err(invariant(format!("{n} streams pass the u32 ordinals")));
    }
    let tally_overflow = || invariant("scatter build record tally overflows u64".to_string());
    let unit_records = stream_records
        .iter()
        .try_fold(0u64, |a, n| a.checked_add(*n))
        .ok_or_else(tally_overflow)?;
    let quantum = config.rlog_range_records;
    let ranges = level2_ranges(stream_records, quantum);
    let windows = RangeWindows::new(unit_records, quantum, part_keys())?;
    let mut befores: Vec<u64> = Vec::with_capacity(ranges.len() + 1);
    let mut before = 0u64;
    for range in &ranges {
        befores.push(before);
        for n in stream_records.get(range.clone()).unwrap_or_default() {
            before = before.checked_add(*n).ok_or_else(tally_overflow)?;
        }
    }
    befores.push(before);
    let scratch = Arc::new(ScratchLive::new(&readers, n)?);
    let workers = plan.range_workers.min(ranges.len()).max(1);
    let tracker = config.merge_memory_tracker.as_ref();
    let trackers: Vec<MergeMemoryTracker> =
        (0..workers).map(|_| MergeMemoryTracker::new()).collect();
    let configs: Vec<CompactorConfig> = trackers
        .iter()
        .map(|t| CompactorConfig {
            merge_memory_tracker: tracker.map(|_| t.clone()),
            ..config.clone()
        })
        .collect();
    let (index_workers, not_built) = count_index::start(
        index_plan,
        config.count_index_builder_budget_bytes,
        workers,
        config.count_index_report.as_ref(),
    );
    let mut index_workers = index_workers.into_iter();
    let stop = Arc::new(BuildStop::new());
    let done: Vec<WorkerOutput> = if workers == 1 {
        let work = BuildWork {
            store: target.store,
            bucket: target.bucket,
            input_set_hash: target.input_set_hash,
            dry_run: target.dry_run,
            retain_bytes: target.retain_bytes,
            readers: &readers,
            stream_records,
            ranges: &ranges,
            windows,
            befores: &befores,
            plan,
            stop: &stop,
            scratch: &scratch,
        };
        let Some(worker_config) = configs.first() else {
            return Err(invariant("scatter build planned no worker".to_string()));
        };
        let done = build_worker_ranges(
            &work,
            0..ranges.len(),
            worker_config,
            output,
            index_workers.next(),
        )
        .await;
        if let Some(t) = tracker {
            t.absorb_level2_workers(&trackers);
        }
        vec![done?]
    } else {
        let (store, store_calls) = StoreProxy::open(target.store, None);
        let shared = Arc::new(BuildShared {
            store,
            bucket: *target.bucket,
            input_set_hash: *target.input_set_hash,
            dry_run: target.dry_run,
            retain_bytes: target.retain_bytes,
            readers: Arc::clone(&readers),
            stream_records: stream_records.to_vec(),
            ranges,
            windows,
            befores,
            plan: plan.clone(),
            stop: Arc::clone(&stop),
            scratch: Arc::clone(&scratch),
        });
        let mut tasks = BuildTasks(
            configs
                .into_iter()
                .enumerate()
                .map(|(worker, worker_config)| {
                    let output = OutputSpec {
                        identity: output.identity,
                        indexed_fields: output.indexed_fields.clone(),
                        key_index_fields: output.key_index_fields.clone(),
                        declared: Arc::clone(&output.declared),
                        writer: Arc::clone(&output.writer),
                    };
                    tokio::spawn(
                        build_worker(
                            Arc::clone(&shared),
                            worker,
                            workers,
                            worker_config,
                            output,
                            index_workers.next(),
                        )
                        .with_current_subscriber(),
                    )
                })
                .collect(),
        );
        drop(shared);
        let (done, ()) = tokio::join!(
            tasks.join(&stop),
            serve_store_calls(target.store, store_calls)
        );
        if let Some(t) = tracker {
            t.absorb_level2_workers(&trackers);
        }
        if let Some(e) = stop.take() {
            return Err(e);
        }
        let done: Option<Vec<_>> = done.into_iter().collect();
        done.ok_or_else(|| invariant("a scatter build worker ended without a result".into()))?
    };
    let mut stats = ScatterBuildStats::default();
    let mut parts: Vec<BuiltPart> = Vec::new();
    let mut indexes: Vec<WorkerDone> = Vec::new();
    for (worker_parts, worker_stats, index) in done {
        stats.absorb(&worker_stats);
        parts.extend(worker_parts);
        indexes.extend(index);
    }
    // A range worker's tracker takes decoded charges from its windows alone.
    if tracker.is_some() {
        stats.peak_window_tracked_bytes = trackers
            .iter()
            .map(MergeMemoryTracker::peak_cursor_decoded_bytes)
            .max()
            .unwrap_or(0);
    }
    if let Some(w) = parts
        .windows(2)
        .find(|w| w[0].part.part_index >= w[1].part.part_index)
    {
        return Err(invariant(format!(
            "scatter build landed part {} after part {}",
            w[1].part.part_index, w[0].part.part_index
        )));
    }
    if stats.rows != unit_records {
        return Err(invariant(format!(
            "scatter build read {} rows back for a tally of {unit_records}",
            stats.rows
        )));
    }
    scratch.check_drained()?;
    let published: Vec<u32> = parts.iter().map(|p| p.part.part_index).collect();
    let (count_index, count_index_parts) =
        count_index::finish_output(not_built, indexes, &published);
    tracing::info!(
        rows = stats.rows,
        batches = stats.batches,
        run_cells = stats.run_cells,
        run_sets = stats.run_sets,
        "scatter build handed run-form batches to the writers"
    );
    Ok(ScatterBuild {
        parts,
        stats,
        count_index,
        count_index_parts,
        scratch_releases: scratch.take_notes(),
    })
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};

    use proptest::prelude::*;
    use ravel_logseg::footer::WriteVersion;
    use ravel_logseg::ranged::RunGatherConfig;
    use ravel_logseg::record::canonical_value_bytes;
    use ravel_logseg::{
        AttrValue, BloomScope, FieldType, LogRecord, PageChoice, stream_attrs_bytes,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::declared_stats::DeclaredStatType;
    use ravel_types::{Signal, TenantHash};

    use ravel_cpu_gate::{CpuGateConfig, InstantClock, ReadGate, ReadSite};

    use super::super::{PartSink, estimate_record};
    use super::*;
    use crate::config::MergeLiveBytes;
    use crate::read_gate::MaintainReadGate;
    use crate::rlog_scratch_extent::{ByteAllowance, ExtentConfig, ExtentWriter, Piece, StreamKey};
    use crate::unit_cpu::probe::{PROBE_PANIC, StepProbe};
    use crate::unit_cpu::{
        MaintainCpuPool, ProcessCpu, UnitCpuBudget, UnitCpuIdleSnapshot, UnitCpuSnapshot,
    };

    const HOUR: i64 = 3_600_000_000_000;
    const T0: i64 = 472_222 * HOUR;
    const INPUT_SET_HASH: [u8; 32] = [0x5A; 32];
    /// The inputs a stream's rows are drawn from.
    const INPUTS: u32 = 6;
    /// Row timestamps fall on `TS_STEPS` points `TS_STEP` apart, so equal
    /// timestamps are common within and across inputs.
    const TS_STEP: i64 = 90_000_000_000;
    const TS_STEPS: u64 = 120;
    /// Large enough that no fixture's overlapping runs reach it.
    const MAX_OPEN_HEADS: usize = 1 << 16;

    /// A seeded xorshift, so every fixture is reproducible from its spec.
    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Self {
            Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
        }

        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
    }

    /// One row: the input it came from, its ordinal there, and the record.
    #[derive(Clone)]
    struct Row {
        input: u32,
        source_row: u64,
        record: LogRecord,
    }

    /// One fragment as a spill worker writes it: the reader it lands in and
    /// its pieces, each an input and its rows, as indexes into the stream's
    /// rows sorted by `(ts, source row)`.
    struct Frag {
        reader: usize,
        pieces: Vec<(u32, Vec<usize>)>,
    }

    struct Fixture {
        ids: Vec<LogStreamId>,
        blobs: Vec<Vec<u8>>,
        rows: Vec<Vec<Row>>,
        frags: Vec<Vec<Frag>>,
        /// Streams per reader range.
        reader_range: u32,
    }

    impl Fixture {
        fn stream_records(&self) -> Vec<u64> {
            self.rows.iter().map(|r| r.len() as u64).collect()
        }

        fn total(&self) -> u64 {
            self.stream_records().iter().sum()
        }

        fn estimate(&self) -> u64 {
            self.rows
                .iter()
                .flatten()
                .map(|r| estimate_record(&r.record))
                .sum()
        }

        fn reader_ranges(&self) -> Vec<Range<u32>> {
            let n = self.rows.len() as u32;
            (0..n)
                .step_by(self.reader_range as usize)
                .map(|s| s..(s + self.reader_range).min(n))
                .collect()
        }
    }

    /// The shape a fixture is drawn with.
    #[derive(Clone, Copy, Debug)]
    struct Spec {
        seed: u64,
        streams: usize,
        /// Rows per stream are drawn from `1..=max_rows`.
        max_rows: u64,
        /// Stream `.0` holds `.1` rows.
        big: Option<(usize, u64)>,
        /// A stream holding one row.
        single: Option<usize>,
        /// Inputs per stream are drawn from `1..=max_inputs`.
        max_inputs: u32,
        /// In timestamp order, a stream's rows switch input after runs drawn
        /// from `1..=interleave` rows.
        interleave: u64,
        /// Rows per fragment are drawn per stream from `1..=max_frag`.
        max_frag: u64,
        /// A row moves to a later fragment by up to this many rows.
        spread: u64,
        readers: usize,
        reader_range: u32,
    }

    impl Spec {
        /// The cross's fixture: 14 streams, one over every quantum the cross
        /// takes but the whole unit, one of a single row, up to 6 inputs.
        fn cross(seed: u64) -> Self {
            Spec {
                seed,
                streams: 14,
                max_rows: 160,
                big: Some((3, 600)),
                single: Some(9),
                max_inputs: INPUTS,
                interleave: 4,
                max_frag: 48,
                spread: 12,
                readers: 3,
                reader_range: 5,
            }
        }
    }

    fn stream_id(j: usize) -> LogStreamId {
        let mut id = [0x5C; 16];
        id[..4].copy_from_slice(&(j as u32).to_be_bytes());
        LogStreamId(id)
    }

    /// Stream `j`'s attributes: declared values at stream level on one stream
    /// in three, a scope-level one on the next, none on the third.
    fn blob(j: usize) -> Vec<u8> {
        let service = (
            "service.name".to_string(),
            AttrValue::Str(format!("svc-{j}")),
        );
        match j % 3 {
            0 => stream_attrs_bytes(
                &[
                    service,
                    ("code".to_string(), AttrValue::I64(j as i64)),
                    ("ok".to_string(), AttrValue::Bool(j.is_multiple_of(2))),
                ],
                "scope",
                "1.0",
                &[],
            ),
            1 => stream_attrs_bytes(
                &[service],
                "scope",
                "1.0",
                &[("ok".to_string(), AttrValue::Bool(false))],
            ),
            _ => stream_attrs_bytes(&[service], "scope", "1.0", &[]),
        }
    }

    /// Row attributes of mixed kinds, any of them absent. A declared name
    /// appears at most once per record but at varying kinds across rows: the
    /// order of several occurrences of one name in a record is the one thing
    /// the columnar fold does not see (`DeclaredCells`).
    fn attrs(rng: &mut Rng, i: u64) -> Vec<(String, AttrValue)> {
        let r = rng.next();
        let mut out = Vec::new();
        if r & 1 != 0 {
            out.push((
                "region".to_string(),
                AttrValue::Str(["eu", "us", "ap"][((r >> 1) % 3) as usize].to_string()),
            ));
        }
        match (r >> 4) % 4 {
            0 => {}
            1 => out.push((
                "code".to_string(),
                AttrValue::I64(((r >> 8) % 9) as i64 - 2),
            )),
            2 => out.push(("code".to_string(), AttrValue::Str("late".to_string()))),
            _ => out.push(("code".to_string(), AttrValue::I64(100 + (i % 7) as i64))),
        }
        match (r >> 12) % 4 {
            0 => {}
            1 => out.push(("ok".to_string(), AttrValue::Bool(r & (1 << 14) != 0))),
            2 => out.push(("ok".to_string(), AttrValue::I64(1))),
            _ => out.push(("ok".to_string(), AttrValue::Bool(true))),
        }
        if r & (1 << 16) != 0 {
            out.push((
                "blob".to_string(),
                AttrValue::Bytes(vec![((r >> 17) % 4) as u8; ((r >> 20) % 3) as usize]),
            ));
        }
        if r & (1 << 24) != 0 {
            out.push(("n".to_string(), AttrValue::I64(((r >> 25) % 1000) as i64)));
        }
        if r & (1 << 40) != 0 {
            out.push(("flag".to_string(), AttrValue::Bool(r & (1 << 41) != 0)));
        }
        if (r >> 42).is_multiple_of(4) {
            out.push((
                "request".to_string(),
                AttrValue::Str(format!("req-{:x}", r >> 44)),
            ));
        }
        out
    }

    fn record(j: usize, blob: &[u8], ts_ns: i64, i: u64, rng: &mut Rng) -> LogRecord {
        LogRecord {
            stream_id: stream_id(j),
            stream_attrs: blob.to_vec(),
            ts_ns,
            observed_ts_ns: ts_ns + i as i64,
            severity_num: (i % 24) as u8 + 1,
            severity_text: ["INFO", "WARN", ""][(i % 3) as usize].to_string(),
            body: format!("line {} of {j}", i % 17),
            trace_id: (!i.is_multiple_of(4)).then(|| {
                let mut t = [0u8; 16];
                t[..8].copy_from_slice(&ts_ns.to_be_bytes());
                t[8..].copy_from_slice(&i.to_be_bytes());
                t
            }),
            span_id: i.is_multiple_of(5).then(|| i.to_be_bytes()),
            flags: (i % 3) as u32,
            attrs: attrs(rng, i),
        }
    }

    /// A fixture drawn from `spec`. An input's source rows run in stream
    /// order and, within a stream, by hour and a jittered timestamp, so a
    /// piece sorted by `(ts, source row)` is not always in `(bucket, input,
    /// row)` order when `W > 1`.
    fn fixture(spec: &Spec) -> Fixture {
        let mut rng = Rng::new(spec.seed);
        let n = spec.streams;
        let ids: Vec<LogStreamId> = (0..n).map(stream_id).collect();
        let blobs: Vec<Vec<u8>> = (0..n).map(blob).collect();
        let mut next_source = [0u64; INPUTS as usize];
        let mut rows = Vec::with_capacity(n);
        let mut frags = Vec::with_capacity(n);
        for (j, stream_blob) in blobs.iter().enumerate() {
            let count = match (spec.big, spec.single) {
                (Some((b, big)), _) if b == j => big,
                (_, Some(s)) if s == j => 1,
                _ => 1 + rng.below(spec.max_rows),
            };
            let k = 1 + rng.below(u64::from(spec.max_inputs.clamp(1, INPUTS))) as usize;
            let mut all: Vec<u32> = (0..INPUTS).collect();
            for i in (1..all.len()).rev() {
                all.swap(i, rng.below(i as u64 + 1) as usize);
            }
            let mut inputs = all[..k].to_vec();
            inputs.sort_unstable();
            let mut ts: Vec<i64> = (0..count)
                .map(|_| T0 + rng.below(TS_STEPS) as i64 * TS_STEP)
                .collect();
            ts.sort_unstable();
            let mut row_input = Vec::with_capacity(ts.len());
            while row_input.len() < ts.len() {
                let input = inputs[rng.below(k as u64) as usize];
                let run = 1 + rng.below(spec.interleave) as usize;
                row_input.extend(std::iter::repeat_n(input, run));
            }
            row_input.truncate(ts.len());
            let mut stream_rows: Vec<Row> = ts
                .iter()
                .enumerate()
                .map(|(i, &ts)| Row {
                    input: row_input[i],
                    source_row: 0,
                    record: record(j, stream_blob, ts, i as u64, &mut rng),
                })
                .collect();
            for &input in &inputs {
                let mut mine: Vec<(i64, i64, usize)> = stream_rows
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| r.input == input)
                    .map(|(i, r)| {
                        let ts = r.record.ts_ns;
                        (ts, ts + (rng.below(3) as i64 - 1) * TS_STEP, i)
                    })
                    .collect();
                mine.sort_by_key(|&(ts, jitter, i)| (ts.div_euclid(HOUR), jitter, i));
                for (_, _, i) in mine {
                    stream_rows[i].source_row = next_source[input as usize];
                    next_source[input as usize] += 1;
                }
            }
            let order = {
                let mut order: Vec<usize> = (0..stream_rows.len()).collect();
                order.sort_by_key(|&i| (stream_rows[i].record.ts_ns, stream_rows[i].input));
                order
            };
            let per_frag = 1 + rng.below(spec.max_frag);
            let last = (stream_rows.len() as u64).saturating_sub(1) / per_frag;
            let mut by_frag: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
            for (rank, &i) in order.iter().enumerate() {
                let f = ((rank as u64 + rng.below(spec.spread + 1)) / per_frag).min(last);
                by_frag.entry(f).or_default().push(i);
            }
            let stream_frags = by_frag
                .into_values()
                .map(|members| {
                    let mut pieces: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
                    for i in members {
                        pieces.entry(stream_rows[i].input).or_default().push(i);
                    }
                    let pieces = pieces
                        .into_iter()
                        .map(|(input, mut rows)| {
                            rows.sort_by_key(|&i| {
                                (stream_rows[i].record.ts_ns, stream_rows[i].source_row)
                            });
                            (input, rows)
                        })
                        .collect();
                    Frag {
                        reader: rng.below(spec.readers as u64) as usize,
                        pieces,
                    }
                })
                .collect();
            rows.push(stream_rows);
            frags.push(stream_frags);
        }
        Fixture {
            ids,
            blobs,
            rows,
            frags,
            reader_range: spec.reader_range,
        }
    }

    /// A unit directory under the system temp dir, removed on drop.
    struct UnitDir(PathBuf);

    impl UnitDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "ravel-scatter-build-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir).expect("unit dir");
            UnitDir(dir)
        }
    }

    impl Drop for UnitDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn extent_config() -> ExtentConfig {
        ExtentConfig {
            buffer_budget_bytes: 4096,
            extent_target_bytes: 64 << 10,
            directory_memory_budget_bytes: 512,
            zstd_level: Some(1),
            ..ExtentConfig::default()
        }
    }

    /// `fx`'s fragments written by `readers` spill workers, fragment `f`
    /// going to worker `f.reader % readers`.
    fn spill(fx: &Fixture, unit: &Path, readers: usize) -> Arc<[ExtentReader]> {
        spill_with(fx, unit, readers, extent_config())
    }

    fn spill_with(
        fx: &Fixture,
        unit: &Path,
        readers: usize,
        config: ExtentConfig,
    ) -> Arc<[ExtentReader]> {
        let ranges = fx.reader_ranges();
        let mut writers: Vec<ExtentWriter> = (0..readers)
            .map(|_| {
                ExtentWriter::create(
                    unit,
                    ranges.clone(),
                    config.clone(),
                    Arc::new(ByteAllowance::new(u64::MAX)),
                )
                .expect("writer")
            })
            .collect();
        for (j, frags) in fx.frags.iter().enumerate() {
            for f in frags {
                let mut records = Vec::new();
                let mut source_rows = Vec::new();
                let mut pieces = Vec::new();
                for (input, rows) in &f.pieces {
                    pieces.push(Piece {
                        input_ordinal: *input,
                        rows: rows.len() as u32,
                    });
                    for &r in rows {
                        records.push(fx.rows[j][r].record.clone());
                        source_rows.push(fx.rows[j][r].source_row);
                    }
                }
                let batch = ColumnarLogBatch::from_records(&records);
                let stream = StreamKey {
                    ordinal: j as u32,
                    id: fx.ids[j],
                };
                writers[f.reader % readers]
                    .push_pieces(stream, &pieces, &source_rows, &batch)
                    .expect("push");
            }
        }
        let readers: Vec<ExtentReader> = writers
            .into_iter()
            .map(|w| w.finish().expect("finish"))
            .collect();
        Arc::from(readers)
    }

    /// The largest bytes one fragment of `readers` counts against a window.
    fn largest_heap(readers: &[ExtentReader]) -> u64 {
        let mut largest = 0;
        for r in readers {
            for k in 0..r.ranges().len() {
                let entries = r.entries(k).expect("entries");
                for f in r.read_entries_runs(&entries).expect("read") {
                    largest = largest.max(fragment_cost(&f.batch));
                }
            }
        }
        largest
    }

    fn live_scratch(readers: &[ExtentReader]) -> u64 {
        readers.iter().map(|r| r.counters().live_bytes).sum()
    }

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            tenant_hash: [0xC9; 16],
            shard: 9,
            writer_id: [0x9C; 16],
            writer_epoch: 4,
            writer_seq: 41,
        }
    }

    fn bucket() -> Bucket {
        Bucket::new(TenantHash([0xC9; 16]), Signal::Logs, 9, 495_000)
    }

    fn part_writer() -> PartWriterSettings {
        PartWriterSettings {
            zstd_level: 1,
            page_choice: PageChoice::Estimated,
            sort_descriptor: None,
            clustering_generation: 0,
            bloom_scope: BloomScope::All,
            body_paths: Vec::new(),
            token_blooms: true,
            group_target_blocks: 2,
            block_target_records: 64,
            write_version: WriteVersion::CURRENT,
        }
    }

    fn schema(fx: &Fixture) -> Arc<DeclaredSchema> {
        let declared = [
            ("code".to_string(), DeclaredStatType::I64),
            ("ok".to_string(), DeclaredStatType::Bool),
        ];
        let streams: BTreeMap<LogStreamId, Vec<u8>> = fx
            .ids
            .iter()
            .copied()
            .zip(fx.blobs.iter().cloned())
            .collect();
        Arc::new(DeclaredSchema::build(&declared, &streams, true))
    }

    fn output(fx: &Fixture) -> OutputSpec {
        OutputSpec {
            identity: identity(),
            indexed_fields: vec!["region".to_string()],
            key_index_fields: vec![("region".to_string(), KeyType::Str)],
            declared: schema(fx),
            writer: Arc::new(part_writer()),
        }
    }

    fn config(memory_target: u64, quantum: u64, tracker: bool) -> CompactorConfig {
        CompactorConfig {
            rlog_l1_part_memory_target_bytes: Some(memory_target),
            rlog_max_l1_part_bytes: Some(memory_target.saturating_mul(4)),
            rlog_range_records: quantum,
            merge_memory_tracker: tracker.then(MergeMemoryTracker::new),
            ..CompactorConfig::default()
        }
    }

    /// One point of the build's cross.
    #[derive(Clone, Copy, Debug)]
    struct Case {
        w: i64,
        workers: usize,
        budget: u64,
        encode: usize,
    }

    fn plan(case: &Case) -> ScatterBuildPlan {
        ScatterBuildPlan {
            range_workers: case.workers,
            encode_tasks: case.encode,
            window_budget_bytes: case.budget,
            costs: None,
            width_ns: case.w,
            max_open_heads: MAX_OPEN_HEADS,
            cpu: UnitCpu::off(),
            encode_hold: None,
        }
    }

    /// Each stream's rows in the merge's order under width `w`: a stable sort
    /// by `(ts / w, input ordinal, row ordinal)`.
    fn merge_order(fx: &Fixture, w: i64) -> Vec<Vec<LogRecord>> {
        fx.rows
            .iter()
            .map(|rows| {
                let mut sorted: Vec<&Row> = rows.iter().collect();
                sorted.sort_by_key(|r| (r.record.ts_ns.div_euclid(w), r.input, r.source_row));
                sorted.into_iter().map(|r| r.record.clone()).collect()
            })
            .collect()
    }

    /// The row path: each stream's rows in merge order through a
    /// [`PartSink`] cutting the whole unit into ranges, a stream end after
    /// each stream.
    async fn row_path(fx: &Fixture, w: i64, config: &CompactorConfig) -> Vec<BuiltPart> {
        let store = MemoryStore::new();
        let bucket = bucket();
        let out = output(fx);
        let mut sink = PartSink {
            store: &store,
            bucket: &bucket,
            config,
            input_set_hash: &INPUT_SET_HASH,
            identity: out.identity,
            indexed_fields: out.indexed_fields,
            key_index_fields: out.key_index_fields,
            declared: out.declared,
            writer: out.writer,
            tracker: config.merge_memory_tracker.as_ref(),
            dry_run: true,
            retain_bytes: true,
            current: None,
            parts: Vec::new(),
            part_index: 0,
            read_ledger: None,
            level: None,
            run: None,
            pipeline: None,
            memory_target: config.rlog_memory_target_bytes(),
            stored_target: config.rlog_stored_target_bytes(),
            range: Some(
                RangeCutter::new(fx.total(), config.rlog_range_records, part_keys())
                    .expect("cutter"),
            ),
            stop: None,
            count_index: None,
        };
        for stream in merge_order(fx, w) {
            for r in stream {
                sink.push(r).await.expect("row path push");
            }
            sink.end_stream().await.expect("row path stream end");
        }
        sink.finish().await.expect("row path finish")
    }

    async fn scatter_path(
        fx: &Fixture,
        readers: Arc<[ExtentReader]>,
        unit: &Path,
        plan: &ScatterBuildPlan,
        config: &CompactorConfig,
        store: &MemoryStore,
        dry_run: bool,
    ) -> Result<ScatterBuild, ScatterBuildError> {
        let bucket = bucket();
        let target = TwoLevelTarget {
            store,
            config,
            bucket: &bucket,
            input_set_hash: &INPUT_SET_HASH,
            dry_run,
            retain_bytes: true,
            scratch_dir: unit,
        };
        build_parts(
            &target,
            readers,
            &fx.stream_records(),
            plan,
            output(fx),
            IndexPlan::Off,
        )
        .await
    }

    /// The parts agree in count, order, key, bytes and published metadata.
    fn assert_same(want: &[BuiltPart], got: &[BuiltPart], what: &str) {
        assert_eq!(want.len(), got.len(), "{what}: part count");
        for (w, g) in want.iter().zip(got) {
            assert_eq!(w.key, g.key, "{what}: key");
            assert_eq!(w.part, g.part, "{what}: part {}", w.part.part_index);
            assert!(
                w.bytes.is_some() && w.bytes == g.bytes,
                "{what}: part {} bytes differ",
                w.part.part_index
            );
            assert_eq!(w.put_already_existed, g.put_already_existed, "{what}");
        }
    }

    /// The scatter build, from 3 readers of 14 streams (one over every
    /// quantum but the whole unit's, one of a single row) interleaved over up
    /// to 6 inputs, publishes the row path's parts byte for byte, keys and
    /// metadata included, in the same order: under three quanta, three widths,
    /// one and two range workers, a window budget of a few fragments and an
    /// unbounded one, and one and three encode tasks. Every case cuts at
    /// least 4 parts, counts each row once, notes the row path's count of
    /// memory-target flushes, splits a stream over windows under the small
    /// budget, and leaves the tracker's live terms and the scratch at zero.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_build_publishes_the_row_paths_parts_across_the_cross() {
        let fx = fixture(&Spec::cross(11));
        let t = fx.total();
        let memory_target = fx.estimate() / 6;
        let biggest = fx.rows.iter().map(Vec::len).max().unwrap_or(0) as u64;
        let tiny = {
            let unit = UnitDir::new();
            8 * largest_heap(&spill(&fx, &unit.0, 3))
        };
        for quantum in [t / 9, t / 4, t] {
            assert!(
                quantum == t || biggest > quantum,
                "a stream must pass quantum {quantum}"
            );
            for w in [1, 2 * TS_STEP, HOUR] {
                let row_config = config(memory_target, quantum, true);
                let reference = row_path(&fx, w, &row_config).await;
                assert!(reference.len() >= 4, "{} parts", reference.len());
                let row_tracker = row_config.merge_memory_tracker.as_ref().expect("tracker");
                assert_eq!(row_tracker.probes_run(), 0);
                assert!(row_tracker.memory_target_flushes() > 0);
                for workers in [1, 2] {
                    for budget in [tiny, u64::MAX] {
                        for encode in [1, 3] {
                            let case = Case {
                                w,
                                workers,
                                budget,
                                encode,
                            };
                            let what = format!("quantum {quantum} {case:?}");
                            let unit = UnitDir::new();
                            let readers = spill(&fx, &unit.0, 3);
                            let config = config(memory_target, quantum, true);
                            let store = MemoryStore::new();
                            let built = scatter_path(
                                &fx,
                                Arc::clone(&readers),
                                &unit.0,
                                &plan(&case),
                                &config,
                                &store,
                                true,
                            )
                            .await
                            .unwrap_or_else(|e| panic!("{what}: {e}"));
                            assert_same(&reference, &built.parts, &what);
                            assert_eq!(built.stats.rows, t, "{what}");
                            assert_eq!(built.stats.streams, fx.rows.len() as u64, "{what}");
                            if budget == tiny {
                                assert!(built.stats.windows > built.stats.streams, "{what}");
                            }
                            let tracker = config.merge_memory_tracker.as_ref().expect("tracker");
                            assert_eq!(
                                tracker.memory_target_flushes(),
                                row_tracker.memory_target_flushes(),
                                "{what}"
                            );
                            assert_eq!(tracker.live_bytes(), MergeLiveBytes::default(), "{what}");
                            assert_eq!(live_scratch(&readers), 0, "{what}");
                        }
                    }
                }
            }
        }
    }

    /// A window budget of 8 fragments' bytes builds what one window per
    /// stream builds, over more windows than streams, and no window holds
    /// more than the budget plus one fragment. The emit batch ends at each
    /// window's end, so the small budget cuts more batches than streams.
    #[tokio::test]
    async fn a_small_window_builds_what_one_window_per_stream_builds() {
        let fx = fixture(&Spec::cross(23));
        let quantum = fx.total() / 4;
        let config = config(fx.estimate() / 5, quantum, false);
        let mut builds = Vec::new();
        let mut largest = 0;
        for budget in [None, Some(8)] {
            let unit = UnitDir::new();
            let readers = spill(&fx, &unit.0, 3);
            largest = largest_heap(&readers);
            let budget = budget.map_or(u64::MAX, |k| k * largest);
            let case = Case {
                w: 1,
                workers: 1,
                budget,
                encode: 2,
            };
            let built = scatter_path(
                &fx,
                readers,
                &unit.0,
                &plan(&case),
                &config,
                &MemoryStore::new(),
                true,
            )
            .await
            .expect("build");
            builds.push((budget, built));
        }
        let streams = fx.rows.len() as u64;
        let (_, whole) = &builds[0];
        let (budget, small) = &builds[1];
        assert_eq!(whole.stats.windows, streams);
        assert!(
            small.stats.windows > streams,
            "{} windows for {streams} streams",
            small.stats.windows
        );
        assert!(small.stats.peak_held_bytes <= budget + largest);
        assert!(small.stats.peak_carried_bytes > 0);
        assert_eq!(whole.stats.batches, streams);
        assert!(
            small.stats.batches > streams,
            "{} batches for {streams} streams",
            small.stats.batches
        );
        assert_same(&whole.parts, &small.parts, "small window");
    }

    /// One reader holding every fragment builds what three readers holding
    /// them between them build.
    #[tokio::test]
    async fn one_reader_builds_what_three_readers_build() {
        let fx = fixture(&Spec::cross(37));
        let config = config(fx.estimate() / 5, fx.total() / 3, false);
        let mut builds = Vec::new();
        for readers in [1, 3] {
            let unit = UnitDir::new();
            let spilled = spill(&fx, &unit.0, readers);
            assert_eq!(spilled.len(), readers);
            let case = Case {
                w: 2 * TS_STEP,
                workers: 2,
                budget: 1 << 20,
                encode: 2,
            };
            let built = scatter_path(
                &fx,
                spilled,
                &unit.0,
                &plan(&case),
                &config,
                &MemoryStore::new(),
                true,
            )
            .await
            .expect("build");
            builds.push(built);
        }
        assert!(builds[0].parts.len() >= 4);
        assert_same(&builds[0].parts, &builds[1].parts, "1 vs 3 readers");
    }

    /// Stream 0: 200 rows of input 0 in one fragment, and one row of input 1
    /// at the second timestamp in another. Stream 1: 60 rows of input 2 in
    /// three fragments.
    fn carry_fixture() -> Fixture {
        let mut rng = Rng::new(5);
        let ids = vec![stream_id(0), stream_id(1)];
        let blobs = vec![blob(0), blob(1)];
        let mut first: Vec<Row> = (0..200)
            .map(|i| Row {
                input: 0,
                source_row: i,
                record: record(0, &blobs[0], T0 + i as i64 * TS_STEP, i, &mut rng),
            })
            .collect();
        first.push(Row {
            input: 1,
            source_row: 0,
            record: record(0, &blobs[0], T0 + TS_STEP, 200, &mut rng),
        });
        let second: Vec<Row> = (0..60)
            .map(|i| Row {
                input: 2,
                source_row: i,
                record: record(1, &blobs[1], T0 + i as i64 * TS_STEP, i, &mut rng),
            })
            .collect();
        Fixture {
            ids,
            blobs,
            rows: vec![first, second],
            frags: vec![
                vec![
                    Frag {
                        reader: 0,
                        pieces: vec![(0, (0..200).collect())],
                    },
                    Frag {
                        reader: 1,
                        pieces: vec![(1, vec![200])],
                    },
                ],
                (0..3)
                    .map(|f| Frag {
                        reader: f,
                        pieces: vec![(2, (f * 20..f * 20 + 20).collect())],
                    })
                    .collect(),
            ],
            reader_range: 1,
        }
    }

    /// A stream whose rows above the next fragment's lower bound outgrow the
    /// window budget is refused with the carry and the budget, and no part
    /// is PUT; the same unit under an unbounded window PUTs every part it
    /// builds.
    #[tokio::test]
    async fn a_carry_over_the_window_budget_is_refused_before_any_part_is_put() {
        let fx = carry_fixture();
        let config = config(fx.estimate() / 4, fx.total(), false);
        let unit = UnitDir::new();
        let readers = spill(&fx, &unit.0, 3);
        let first = {
            let entries = readers[0].entries(0).expect("entries");
            let frags = readers[0].read_entries_runs(&entries).expect("read");
            fragment_cost(&frags[0].batch)
        };
        let store = MemoryStore::new();
        let case = Case {
            w: 1,
            workers: 1,
            budget: first / 2,
            encode: 1,
        };
        let refused = scatter_path(&fx, readers, &unit.0, &plan(&case), &config, &store, false)
            .await
            .err()
            .expect("refused");
        let ScatterBuildError::CarryOverBudget {
            stream,
            carried,
            budget,
        } = refused
        else {
            panic!("refused with {refused}");
        };
        assert_eq!((stream, carried, budget), (0, first, first / 2));
        let objects = ravel_object_store::list_all(&store, "")
            .await
            .expect("list");
        assert!(objects.is_empty(), "{} objects PUT", objects.len());

        let unit = UnitDir::new();
        let readers = spill(&fx, &unit.0, 3);
        let case = Case {
            budget: u64::MAX,
            ..case
        };
        let built = scatter_path(&fx, readers, &unit.0, &plan(&case), &config, &store, false)
            .await
            .expect("build");
        assert!(built.parts.len() >= 2);
        let objects = ravel_object_store::list_all(&store, "")
            .await
            .expect("list");
        assert_eq!(objects.len(), built.parts.len());
    }

    /// The window plan holds one reader range's chunk entries at once: the
    /// tracker's decoded peak is the largest range's entries over every
    /// reader at [`PLAN_ENTRY_BYTES`] each, below the unit's, nothing stays
    /// charged, and no reader keeps a decoded directory entry it did not
    /// hold before the plan.
    #[tokio::test]
    async fn the_window_plan_holds_one_ranges_entries_at_once() {
        let fx = fixture(&Spec::cross(41));
        let unit = UnitDir::new();
        let readers = spill(&fx, &unit.0, 3);
        let ranges = fx.reader_ranges().len();
        let mut per_range = vec![0u64; ranges];
        let mut costs = FragmentCosts::new();
        for r in readers.iter() {
            for (k, n) in per_range.iter_mut().enumerate() {
                for e in r.peek_entries(k).expect("peek") {
                    *n += 1;
                    costs.insert((e.stream.ordinal, e.first), u64::from(e.rows));
                }
            }
        }
        let unit_entries: u64 = per_range.iter().sum();
        let largest = per_range.iter().copied().max().expect("a range");
        assert!(ranges >= 3, "{ranges} ranges");
        assert!(
            per_range.iter().all(|n| *n > 0) && largest < unit_entries,
            "{per_range:?}"
        );
        let kept: Vec<usize> = readers.iter().map(ExtentReader::kept_entries).collect();
        assert!(
            (kept.iter().sum::<usize>() as u64) < unit_entries / 2,
            "the spill left most entries on disk: {kept:?} of {unit_entries}"
        );

        let tracker = MergeMemoryTracker::new();
        let plan = ScatterBuildPlan {
            costs: Some(Arc::new(costs)),
            ..plan(&Case {
                w: 1,
                workers: 1,
                budget: u64::MAX,
                encode: 1,
            })
        };
        let found = plan_windows(
            Arc::clone(&readers),
            fx.stream_records(),
            &plan,
            Some(tracker.clone()),
        )
        .await
        .expect("plan");
        assert_eq!(found.windows, fx.rows.len() as u64, "one window a stream");
        assert_eq!(
            tracker.peak_cursor_decoded_bytes(),
            largest * PLAN_ENTRY_BYTES,
            "{per_range:?}"
        );
        assert_eq!(tracker.live_bytes(), MergeLiveBytes::default());
        let after: Vec<usize> = readers.iter().map(ExtentReader::kept_entries).collect();
        assert_eq!(after, kept, "the plan kept decoded directory entries");
    }

    /// What a fragment counts against its window when the spill recorded a
    /// cost other than what it reads back as, under a window budget of 8
    /// fragments, one range worker and a tracker.
    #[derive(Clone, Copy, Debug)]
    enum Recorded {
        /// No recorded costs: each fragment charged its cost as read back.
        None,
        /// Every recorded cost 1 byte, below every fragment's
        /// [`fragment_cost`] as read back.
        Below,
        /// Every recorded cost the largest fragment's [`fragment_cost`] as
        /// read back, at or above every fragment's.
        Largest,
    }

    /// One [`Recorded`] leg: its window budget, the largest fragment's
    /// [`fragment_cost`] as read back, the plan over its recorded costs and
    /// the build.
    async fn charge_leg(
        fx: &Fixture,
        config: &CompactorConfig,
        recorded: Recorded,
    ) -> (u64, u64, Option<WindowPlan>, ScatterBuild) {
        let unit = UnitDir::new();
        let readers = spill(fx, &unit.0, 3);
        let largest = largest_heap(&readers);
        let budget = 8 * largest;
        let cost = match recorded {
            Recorded::None => None,
            Recorded::Below => Some(1),
            Recorded::Largest => Some(largest),
        };
        let costs = cost.map(|cost| {
            let mut costs = FragmentCosts::new();
            for r in readers.iter() {
                for k in 0..r.ranges().len() {
                    for e in r.peek_entries(k).expect("peek") {
                        costs.insert((e.stream.ordinal, e.first), cost);
                    }
                }
            }
            Arc::new(costs)
        });
        let plan = ScatterBuildPlan {
            costs,
            ..plan(&Case {
                w: 1,
                workers: 1,
                budget,
                encode: 2,
            })
        };
        let planned = match plan.costs {
            Some(_) => Some(
                plan_windows(Arc::clone(&readers), fx.stream_records(), &plan, None)
                    .await
                    .expect("plan"),
            ),
            None => None,
        };
        let built = scatter_path(
            fx,
            readers,
            &unit.0,
            &plan,
            config,
            &MemoryStore::new(),
            true,
        )
        .await
        .unwrap_or_else(|e| panic!("{recorded:?}: {e}"));
        (budget, largest, planned, built)
    }

    /// Each fragment is charged the larger of its recorded cost and its
    /// [`fragment_cost`] as read back ([`Held::charge`]), against its window
    /// and to the tracker alike.
    ///
    /// With every recorded cost 1 byte, below what every fragment reads back
    /// as, the build counts every fragment in `fragments_past_recorded` and
    /// charges each its cost as read back: its windows, carry, window peak,
    /// largest and smallest charge and tracked peak equal those of the build
    /// without recorded costs, the tracked peak equals the most a window
    /// held and is at most the budget plus the largest fragment, and it
    /// publishes the same parts. The plan, replaying the 1-byte costs, loads
    /// every stream in one window, fewer windows than the build loads: the
    /// build follows its charges, not the plan, and does not refuse.
    ///
    /// With every recorded cost the largest fragment's, the build charges
    /// every fragment that recorded figure (largest and smallest charge
    /// equal), counts none past its recorded cost, and its windows and
    /// carry are the plan's, over more windows than streams.
    #[tokio::test]
    async fn each_fragment_is_charged_the_larger_of_recorded_and_read_back() {
        let fx = fixture(&Spec::cross(23));
        let config = config(fx.estimate() / 5, fx.total() / 4, true);
        let streams = fx.rows.len() as u64;
        let (_, _, _, unrecorded) = charge_leg(&fx, &config, Recorded::None).await;
        let u = &unrecorded.stats;
        assert_eq!(u.fragments_past_recorded, 0, "{u:?}");

        let (budget, largest, planned, below) = charge_leg(&fx, &config, Recorded::Below).await;
        let s = &below.stats;
        assert!(s.fragments_loaded > streams, "{s:?}");
        assert_eq!(s.fragments_past_recorded, s.fragments_loaded, "{s:?}");
        assert_eq!(s.largest_fragment_bytes, largest, "{s:?}");
        assert_eq!(
            (
                s.windows,
                s.peak_carried_bytes,
                s.peak_held_bytes,
                s.largest_fragment_bytes,
                s.smallest_fragment_bytes,
                s.peak_window_tracked_bytes,
            ),
            (
                u.windows,
                u.peak_carried_bytes,
                u.peak_held_bytes,
                u.largest_fragment_bytes,
                u.smallest_fragment_bytes,
                u.peak_window_tracked_bytes,
            ),
            "charged other than read back without recorded costs"
        );
        assert_eq!(s.peak_window_tracked_bytes, s.peak_held_bytes, "{s:?}");
        assert!(
            s.peak_window_tracked_bytes <= budget + s.largest_fragment_bytes,
            "{s:?} over a budget of {budget}"
        );
        assert!(s.windows > streams, "{s:?}");
        let planned = planned.expect("planned");
        assert_eq!(planned.windows, streams, "{planned:?}");
        assert_same(&unrecorded.parts, &below.parts, "recorded below read back");

        let (budget, largest, planned, high) = charge_leg(&fx, &config, Recorded::Largest).await;
        let s = &high.stats;
        assert_eq!(s.fragments_past_recorded, 0, "{s:?}");
        assert_eq!(
            (s.largest_fragment_bytes, s.smallest_fragment_bytes),
            (largest, largest),
            "{s:?}"
        );
        assert!(u.smallest_fragment_bytes < largest, "{u:?}");
        let planned = planned.expect("planned");
        assert_eq!(
            (planned.windows, planned.peak_carried_bytes),
            (s.windows, s.peak_carried_bytes),
            "the plan and the build disagree: {s:?}"
        );
        assert!(s.windows > streams, "{s:?}");
        assert_eq!(s.peak_window_tracked_bytes, s.peak_held_bytes, "{s:?}");
        assert!(
            s.peak_window_tracked_bytes <= budget + s.largest_fragment_bytes,
            "{s:?} over a budget of {budget}"
        );
        assert_same(&unrecorded.parts, &high.parts, "recorded at the largest");
    }

    /// The window plan refuses with an invariant error a width other than 1,
    /// a plan without recorded costs, readers whose range lists differ, and
    /// a stream with rows in the tally that no reader range holds; the same
    /// readers, costs and tally pass.
    #[tokio::test]
    async fn the_window_plan_refuses_what_it_cannot_replay() {
        let fx = fixture(&Spec::cross(41));
        let unit = UnitDir::new();
        let readers = spill(&fx, &unit.0, 3);
        assert!(fx.reader_ranges().len() > 1);
        let mut costs = FragmentCosts::new();
        for r in readers.iter() {
            for k in 0..r.ranges().len() {
                for e in r.peek_entries(k).expect("peek") {
                    costs.insert((e.stream.ordinal, e.first), 1);
                }
            }
        }
        let base = ScatterBuildPlan {
            costs: Some(Arc::new(costs)),
            ..plan(&Case {
                w: 1,
                workers: 1,
                budget: u64::MAX,
                encode: 1,
            })
        };
        let refused = |got: Result<WindowPlan, ScatterBuildError>, want: &str| match got {
            Err(ScatterBuildError::Maintain(MaintainError::Invariant(m))) if m.contains(want) => {}
            other => panic!("want an invariant error with {want:?}, got {other:?}"),
        };
        plan_windows(Arc::clone(&readers), fx.stream_records(), &base, None)
            .await
            .expect("the plan as given");
        let wide = ScatterBuildPlan {
            width_ns: 2,
            ..base.clone()
        };
        refused(
            plan_windows(Arc::clone(&readers), fx.stream_records(), &wide, None).await,
            "at width 2, not 1",
        );
        let costless = ScatterBuildPlan {
            costs: None,
            ..base.clone()
        };
        refused(
            plan_windows(Arc::clone(&readers), fx.stream_records(), &costless, None).await,
            "without recorded costs",
        );
        let mut records = fx.stream_records();
        records.push(1);
        refused(
            plan_windows(Arc::clone(&readers), records, &base, None).await,
            "is in no reader range",
        );
        let empty = |ranges: Vec<Range<u32>>| {
            ExtentWriter::create(
                &unit.0,
                ranges,
                extent_config(),
                Arc::new(ByteAllowance::new(u64::MAX)),
            )
            .expect("writer")
            .finish()
            .expect("finish")
        };
        let mixed: Arc<[ExtentReader]> = Arc::from(vec![
            empty(fx.reader_ranges()),
            empty(std::iter::once(0..fx.rows.len() as u32).collect()),
        ]);
        refused(
            plan_windows(mixed, fx.stream_records(), &base, None).await,
            "ranges differ",
        );
    }

    /// Each reader range of each reader is released once, in range order for
    /// one range worker: the live scratch falls with every release and ends
    /// at zero.
    #[tokio::test]
    async fn scratch_is_released_range_by_range_down_to_zero() {
        let fx = fixture(&Spec::cross(41));
        let config = config(fx.estimate() / 5, fx.total() / 4, false);
        let unit = UnitDir::new();
        let readers = spill(&fx, &unit.0, 3);
        let mut live = live_scratch(&readers);
        let ranges = fx.reader_ranges().len();
        for (i, r) in readers.iter().enumerate() {
            for k in 0..ranges {
                assert!(
                    !r.entries(k).expect("entries").is_empty(),
                    "reader {i} range {k}"
                );
            }
        }
        let case = Case {
            w: 1,
            workers: 1,
            budget: 1 << 20,
            encode: 1,
        };
        let built = scatter_path(
            &fx,
            Arc::clone(&readers),
            &unit.0,
            &plan(&case),
            &config,
            &MemoryStore::new(),
            true,
        )
        .await
        .expect("build");
        let notes = &built.scratch_releases;
        assert_eq!(notes.len(), 3 * ranges);
        let mut seen: Vec<(usize, usize)> = notes.iter().map(|n| (n.reader, n.range)).collect();
        let by_range: Vec<usize> = seen.iter().map(|&(_, k)| k).collect();
        assert!(by_range.windows(2).all(|w| w[0] <= w[1]), "{by_range:?}");
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), 3 * ranges);
        for n in notes {
            assert!(n.live_after < live, "{n:?} after {live}");
            live = n.live_after;
        }
        assert_eq!(live, 0);
        assert_eq!(live_scratch(&readers), 0);
    }

    /// With the first part's encode held until the second's and third's have
    /// finished, the parts still land in part-index order, and are the row
    /// path's.
    #[tokio::test]
    async fn parts_land_in_part_index_order_when_encodes_finish_out_of_order() {
        let fx = fixture(&Spec::cross(53));
        let config = config(fx.estimate() / 6, fx.total() / 3, false);
        let reference = row_path(&fx, 1, &config).await;
        assert!(reference.len() >= 3, "{} parts", reference.len());
        let unit = UnitDir::new();
        let readers = spill(&fx, &unit.0, 3);
        let hold = Arc::new(EncodeHold::new());
        let plan = ScatterBuildPlan {
            encode_hold: Some(Arc::clone(&hold)),
            ..plan(&Case {
                w: 1,
                workers: 1,
                budget: 1 << 20,
                encode: 3,
            })
        };
        let built = scatter_path(
            &fx,
            readers,
            &unit.0,
            &plan,
            &config,
            &MemoryStore::new(),
            true,
        )
        .await
        .expect("build");
        let finished = hold.finished.lock().expect("finished").clone();
        let at = |index: u32| finished.iter().position(|&i| i == index);
        let first = at(0).expect("part 0");
        assert!(at(1).expect("part 1") < first, "{finished:?}");
        assert!(at(2).expect("part 2") < first, "{finished:?}");
        assert_same(&reference, &built.parts, "held encode");
    }

    /// The unit the CPU budget tests build: the cross's 14 streams cut at a
    /// ninth of their rows, with a memory target of an eighteenth of their
    /// estimate and a window budget of 8 fragments.
    struct CpuFixture {
        fx: Fixture,
        quantum: u64,
        memory_target: u64,
        window_budget: u64,
    }

    fn cpu_fixture() -> CpuFixture {
        let fx = fixture(&Spec::cross(67));
        let window_budget = {
            let unit = UnitDir::new();
            8 * largest_heap(&spill(&fx, &unit.0, 3))
        };
        CpuFixture {
            quantum: fx.total() / 9,
            memory_target: fx.estimate() / 18,
            window_budget,
            fx,
        }
    }

    /// What one build of a [`CpuFixture`] runs under: its budget or none, a
    /// probe reading the read gate's running count as each step enters, and
    /// that gate, which has a permit for every encode three range workers
    /// can have in flight and no inline floor, so every encode is a gate job.
    struct CpuSetup {
        cpu: UnitCpu,
        probe: Arc<StepProbe>,
        gate: Arc<ReadGate>,
    }

    fn cpu_setup(budget: Option<usize>, probe: StepProbe) -> CpuSetup {
        let cpu = match budget {
            Some(cores) => UnitCpu::for_unit(cores),
            None => UnitCpu::off(),
        };
        cpu_setup_under(cpu, probe)
    }

    /// [`cpu_setup`] for a budget of `cores` share permits, alone on a
    /// process of `cores + idle` usable cores, so with at most `idle` idle
    /// permits, on its own pool of `idle` threads.
    fn cpu_setup_with_idle(cores: usize, idle: usize, probe: StepProbe) -> CpuSetup {
        let pool = MaintainCpuPool::start(idle).expect("pool");
        assert_eq!(pool.threads(), idle);
        let budget = UnitCpuBudget::with_idle(
            cores,
            cores + idle,
            Arc::new(ProcessCpu::default()),
            pool,
            Arc::new(InstantClock::new()),
        );
        cpu_setup_under(UnitCpu::budgeted(budget), probe)
    }

    fn cpu_setup_under(cpu: UnitCpu, probe: StepProbe) -> CpuSetup {
        let gate = Arc::new(ReadGate::new(
            CpuGateConfig {
                inline_floor_bytes: 0,
                ..CpuGateConfig::with_permits(16)
            },
            Arc::new(InstantClock::new()),
        ));
        let sampled = Arc::clone(&gate);
        let probe = Arc::new(probe.sampling(move || sampled.running()));
        CpuSetup {
            cpu: cpu.with_probe(Arc::clone(&probe)),
            probe,
            gate,
        }
    }

    /// Build `f` with `workers` range workers of 3 encode tasks under `setup`.
    async fn cpu_build(
        f: &CpuFixture,
        setup: &CpuSetup,
        workers: usize,
        max_open_heads: usize,
    ) -> Result<ScatterBuild, ScatterBuildError> {
        let config = CompactorConfig {
            read_gate: MaintainReadGate::new(Arc::clone(&setup.gate)),
            ..config(f.memory_target, f.quantum, false)
        };
        let plan = ScatterBuildPlan {
            cpu: setup.cpu.clone(),
            max_open_heads,
            ..plan(&Case {
                w: 1,
                workers,
                budget: f.window_budget,
                encode: 3,
            })
        };
        let unit = UnitDir::new();
        let readers = spill(&f.fx, &unit.0, 3);
        scatter_path(
            &f.fx,
            readers,
            &unit.0,
            &plan,
            &config,
            &MemoryStore::new(),
            true,
        )
        .await
    }

    /// How many of `parts` each of `workers` range workers built: a worker
    /// numbers its parts from the first index of its first range.
    fn parts_per_worker(f: &CpuFixture, workers: usize, parts: &[BuiltPart]) -> Vec<usize> {
        let records = f.fx.stream_records();
        let ranges = level2_ranges(&records, f.quantum);
        let windows = RangeWindows::new(f.fx.total(), f.quantum, part_keys()).expect("windows");
        let firsts: Vec<u64> = (0..workers)
            .map(|w| {
                let assigned = level2_assignment(ranges.len(), workers, w);
                let streams = level2_streams(&ranges, &assigned);
                windows.first(records[..streams.start].iter().sum())
            })
            .collect();
        (0..workers)
            .map(|w| {
                let end = firsts.get(w + 1).copied().unwrap_or(u64::MAX);
                parts
                    .iter()
                    .filter(|p| (firsts[w]..end).contains(&u64::from(p.part.part_index)))
                    .count()
            })
            .collect()
    }

    /// Wait for every permit of `setup`'s budget to be back. A build that
    /// failed aborts its encode tasks, and an aborted task gives its permit
    /// up when the runtime drops it.
    async fn permits_back(setup: &CpuSetup) {
        let Some(budget) = setup.cpu.budget() else {
            return;
        };
        let cores = budget.snapshot().cores;
        // With an idle tier the budget is alone on its process, whose room
        // is then every usable core.
        let idle = budget.idle_snapshot().cores;
        let room = if idle == 0 { 0 } else { cores + idle };
        for _ in 0..6000 {
            if budget.free_permits() == cores
                && budget.running() == 0
                && budget.idle_room() == room
                && budget.idle_running() == 0
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!(
            "{} of {cores} permits free, {} running; room for {} of {room} on the process, {} \
             idle running",
            budget.free_permits(),
            budget.running(),
            budget.idle_room(),
            budget.idle_running()
        );
    }

    /// Three range workers of three encode tasks under a budget of 3, each
    /// worker's first encode held inside its body: the three hold every
    /// permit, the next step a worker asks for waits, and the probe, which
    /// counts inside the steps themselves, sees 3 at once and never 4. The
    /// same build with no budget runs a fourth step beside the three held
    /// encodes, which is what shows the probe measures the overshoot. Both
    /// publish the row path's parts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_budget_of_three_runs_three_steps_at_once_and_no_budget_runs_more() {
        let f = cpu_fixture();
        let reference = row_path(&f.fx, 1, &config(f.memory_target, f.quantum, false)).await;

        let on = cpu_setup(Some(3), StepProbe::holding(3));
        let built = cpu_build(&f, &on, 3, MAX_OPEN_HEADS)
            .await
            .expect("budgeted build");
        let per_worker = parts_per_worker(&f, 3, &built.parts);
        assert!(
            built.parts.len() >= 6 && per_worker.iter().all(|n| *n >= 2),
            "each worker needs a step after its first encode: {per_worker:?}"
        );
        let seen = on.probe.report();
        assert!(!seen.timed_out, "the held encodes were not released");
        assert_eq!(seen.peak, 3, "steps at once under a budget of 3: {seen:?}");
        let cpu = on.cpu.snapshot();
        assert_eq!((cpu.cores, cpu.peak_running), (3, 3), "{cpu:?}");
        assert!(cpu.busy_ns > 0, "{cpu:?}");
        permits_back(&on).await;
        assert_same(&reference, &built.parts, "budget 3");

        let off = cpu_setup(None, StepProbe::holding(3));
        let unbudgeted = cpu_build(&f, &off, 3, MAX_OPEN_HEADS)
            .await
            .expect("build with no budget");
        let seen_off = off.probe.report();
        assert!(!seen_off.timed_out, "the held encodes were not released");
        assert!(
            seen_off.peak > 3,
            "steps at once with no budget: {seen_off:?}"
        );
        assert_eq!(off.cpu.snapshot(), UnitCpuSnapshot::default());
        assert_eq!(seen_off.entered, seen.entered, "both run the same steps");
        assert_same(&reference, &unbudgeted.parts, "no budget");
        println!(
            "steps at once: {} under a budget of 3, {} with none",
            seen.peak, seen_off.peak
        );
    }

    /// Under a budget of 2 the read gate runs no third job of the unit: its
    /// running count, read as each step enters, peaks at 2 with two encodes
    /// held inside their gate jobs. Every part is two gate jobs at the
    /// compaction site, its encode and its read-back. With no budget and
    /// three encodes held, the gate runs all three.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_read_gate_runs_no_more_of_a_units_encodes_than_its_budget() {
        let f = cpu_fixture();
        let on = cpu_setup(Some(2), StepProbe::holding(2));
        let built = cpu_build(&f, &on, 3, MAX_OPEN_HEADS)
            .await
            .expect("budgeted build");
        let seen = on.probe.report();
        assert!(!seen.timed_out, "the held encodes were not released");
        assert_eq!(
            (seen.sampled_peak, seen.peak),
            (2, 2),
            "gate jobs and steps at once under a budget of 2: {seen:?}"
        );
        assert_eq!(on.cpu.snapshot().peak_running, 2);
        let gate = on.gate.snapshot();
        let compaction = gate
            .sites
            .iter()
            .find(|s| s.site == ReadSite::Compaction)
            .expect("compaction site");
        assert_eq!(
            (compaction.jobs, compaction.inline, gate.running),
            (2 * built.parts.len() as u64, 0, 0),
            "{gate:?}"
        );

        let off = cpu_setup(None, StepProbe::holding(3));
        cpu_build(&f, &off, 3, MAX_OPEN_HEADS)
            .await
            .expect("build with no budget");
        let seen_off = off.probe.report();
        assert!(!seen_off.timed_out, "the held encodes were not released");
        assert!(
            seen_off.sampled_peak > 2,
            "gate jobs at once with no budget: {seen_off:?}"
        );
        println!(
            "gate jobs at once: {} under a budget of 2, {} with none",
            seen.sampled_peak, seen_off.sampled_peak
        );
    }

    /// [`cpu_fixture`]'s unit cut at a fifteenth of its rows with a memory
    /// target of a thirtieth of its estimate, so that each of five range
    /// workers builds at least two parts.
    fn five_worker_fixture() -> CpuFixture {
        let f = cpu_fixture();
        CpuFixture {
            quantum: f.fx.total() / 15,
            memory_target: f.fx.estimate() / 30,
            ..f
        }
    }

    /// The gate's compaction site: jobs, inline runs, and jobs running now.
    fn gate_compaction(setup: &CpuSetup) -> (u64, u64, u64) {
        let gate = setup.gate.snapshot();
        let compaction = gate
            .sites
            .iter()
            .find(|s| s.site == ReadSite::Compaction)
            .expect("compaction site");
        (compaction.jobs, compaction.inline, gate.running)
    }

    /// Five range workers of three encode tasks under a budget of 2, alone
    /// on a process of 5 usable cores and so with 3 idle cores, each
    /// worker's first encode held inside its body: the five hold both
    /// share permits and the 3 idle permits the process allows, the next
    /// step a worker asks for waits, and the probe, which counts inside
    /// the steps themselves, sees 5 at once and never 6. The share's
    /// permits peak at exactly 2 and the idle tier's at exactly 3. The same
    /// build under a budget of 2 with no idle tier, two encodes held, runs
    /// 2 steps at once and none on the idle tier. Both publish the row
    /// path's parts from the same steps.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_budget_of_two_with_three_idle_cores_runs_five_steps_at_once_and_never_six() {
        let f = five_worker_fixture();
        let reference = row_path(&f.fx, 1, &config(f.memory_target, f.quantum, false)).await;

        let on = cpu_setup_with_idle(2, 3, StepProbe::holding(5));
        let built = cpu_build(&f, &on, 5, MAX_OPEN_HEADS)
            .await
            .expect("build on idle cores");
        let per_worker = parts_per_worker(&f, 5, &built.parts);
        assert!(
            per_worker.iter().all(|n| *n >= 2),
            "each worker needs a step after its first encode: {per_worker:?}"
        );
        let seen = on.probe.report();
        assert!(!seen.timed_out, "the held encodes were not released");
        assert_eq!(seen.peak, 5, "steps at once on 2 + 3 permits: {seen:?}");
        let (cpu, idle) = (on.cpu.snapshot(), on.cpu.idle_snapshot());
        assert_eq!((cpu.cores, cpu.peak_running), (2, 2), "{cpu:?}");
        assert_eq!((idle.cores, idle.peak_running), (3, 3), "{idle:?}");
        assert!(cpu.busy_ns > 0 && idle.busy_ns > 0, "{cpu:?} {idle:?}");
        permits_back(&on).await;
        assert_same(&reference, &built.parts, "budget 2, idle 3");

        let off = cpu_setup(Some(2), StepProbe::holding(2));
        let share_only = cpu_build(&f, &off, 5, MAX_OPEN_HEADS)
            .await
            .expect("build on the share alone");
        let seen_off = off.probe.report();
        assert!(!seen_off.timed_out, "the held encodes were not released");
        assert_eq!(seen_off.peak, 2, "steps at once on the share: {seen_off:?}");
        let cpu_off = off.cpu.snapshot();
        assert_eq!((cpu_off.cores, cpu_off.peak_running), (2, 2), "{cpu_off:?}");
        assert_eq!(off.cpu.idle_snapshot(), UnitCpuIdleSnapshot::default());
        assert_eq!(seen_off.entered, seen.entered, "both run the same steps");
        permits_back(&off).await;
        assert_same(&reference, &share_only.parts, "budget 2, no idle tier");
        println!(
            "steps at once: {} on 2 + 3 permits (share peak {}, idle peak {}), {} on the share \
             alone; parts per worker {per_worker:?}",
            seen.peak, cpu.peak_running, idle.peak_running, seen_off.peak
        );
    }

    /// An encode or read-back under an idle permit is no read gate job.
    /// Under a budget of 2 with 3 idle cores and five encodes held, the
    /// gate's running count, read as each step enters, peaks at exactly 2,
    /// the share's permits, while 5 steps run. Every part is an encode and
    /// a read-back; each is a gate job at the compaction site or ran under
    /// an idle permit, and at least the 3 encodes held on the idle tier did
    /// the latter. With no idle tier every one of them is a gate job, as
    /// before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_encode_under_an_idle_permit_is_no_read_gate_job() {
        let f = five_worker_fixture();
        let on = cpu_setup_with_idle(2, 3, StepProbe::holding(5));
        let built = cpu_build(&f, &on, 5, MAX_OPEN_HEADS)
            .await
            .expect("build on idle cores");
        let seen = on.probe.report();
        assert!(!seen.timed_out, "the held encodes were not released");
        assert_eq!(
            (seen.sampled_peak, seen.peak),
            (2, 5),
            "gate jobs and steps at once on 2 + 3 permits: {seen:?}"
        );
        let off_gate = on.cpu.budget().expect("budget").off_gate();
        let steps = 2 * built.parts.len() as u64;
        assert!((3..steps).contains(&off_gate), "{off_gate} of {steps}");
        assert_eq!(gate_compaction(&on), (steps - off_gate, 0, 0));
        permits_back(&on).await;

        let off = cpu_setup(Some(2), StepProbe::holding(2));
        let share_only = cpu_build(&f, &off, 5, MAX_OPEN_HEADS)
            .await
            .expect("build on the share alone");
        let seen_off = off.probe.report();
        assert!(!seen_off.timed_out, "the held encodes were not released");
        assert_eq!(
            (seen_off.sampled_peak, seen_off.peak),
            (2, 2),
            "{seen_off:?}"
        );
        assert_eq!(share_only.parts.len(), built.parts.len());
        assert_eq!(off.cpu.budget().expect("budget").off_gate(), 0);
        assert_eq!(gate_compaction(&off), (steps, 0, 0));
        println!(
            "{steps} encodes and read-backs: {off_gate} off the gate on 2 + 3 permits, 0 on the \
             share alone; gate jobs at once {} and {}",
            seen.sampled_peak, seen_off.sampled_peak
        );
    }

    /// [`cpu_setup`] for a low-priority budget of `permits` permits on its
    /// own pool of `permits` threads, which the budget takes as it is.
    fn cpu_setup_low_priority(permits: usize, probe: StepProbe) -> CpuSetup {
        let pool = MaintainCpuPool::start(permits).expect("pool");
        assert_eq!(pool.threads(), permits);
        cpu_setup_under(UnitCpu::low_priority_on(permits, pool), probe)
    }

    /// [`cpu_setup_under`] on a gate whose inline floor is `floor` bytes.
    fn cpu_setup_floored(cpu: UnitCpu, probe: StepProbe, floor: u64) -> CpuSetup {
        let gate = Arc::new(ReadGate::new(
            CpuGateConfig {
                inline_floor_bytes: floor,
                ..CpuGateConfig::with_permits(16)
            },
            Arc::new(InstantClock::new()),
        ));
        let sampled = Arc::clone(&gate);
        let probe = Arc::new(probe.sampling(move || sampled.running()));
        CpuSetup {
            cpu: cpu.with_probe(Arc::clone(&probe)),
            probe,
            gate,
        }
    }

    /// Wait for every permit of `setup`'s low-priority budget to be back:
    /// all free and none held.
    async fn low_priority_permits_back(setup: &CpuSetup) {
        let budget = setup.cpu.budget().expect("a budget");
        assert!(budget.is_low_priority());
        let permits = budget.idle_snapshot().cores;
        for _ in 0..6000 {
            if budget.free_permits() == permits && budget.idle_running() == 0 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!(
            "{} of {permits} permits free, {} held",
            budget.free_permits(),
            budget.idle_running()
        );
    }

    /// [`a_window_step_stopped_by_a_part_close_resumes_where_it_stopped`]'s
    /// unit: one stream of 20,000 rows in a single window beside two small
    /// ones, cut in parts of about a ninth of the unit.
    fn one_big_stream_fixture() -> CpuFixture {
        let fx = fixture(&Spec {
            seed: 71,
            streams: 3,
            max_rows: 64,
            big: Some((1, 20_000)),
            single: None,
            max_inputs: INPUTS,
            interleave: 4,
            max_frag: 4096,
            spread: 12,
            readers: 3,
            reader_range: 5,
        });
        CpuFixture {
            quantum: fx.total(),
            memory_target: fx.estimate() / 9,
            window_budget: fx.estimate().saturating_mul(64),
            fx,
        }
    }

    /// Issue #5350. On the one-thread runtime, a build under a low-priority
    /// budget of 3 permits on a pool of 3 runs every step it counts on the
    /// pool's threads: the entry listing, a read per window, the window
    /// steps, more of them than windows, and an encode and a read-back per
    /// part, and none on the range worker's thread. With no budget the
    /// window steps run on the range worker's thread and none on the pool;
    /// under the unit CPU budget none runs on either, which shows the probe
    /// tells the pool from the blocking pool. All three publish the row
    /// path's parts.
    #[tokio::test]
    async fn every_step_of_a_low_priority_build_runs_on_the_maintenance_pool() {
        let f = one_big_stream_fixture();
        let reference = row_path(&f.fx, 1, &config(f.memory_target, f.quantum, false)).await;
        assert!(reference.len() >= 6, "{} parts", reference.len());
        let mut entered = Vec::new();
        for leg in ["low priority", "no budget", "budget 3"] {
            let setup = match leg {
                "low priority" => cpu_setup_low_priority(3, StepProbe::counting()),
                "no budget" => cpu_setup(None, StepProbe::counting()),
                _ => cpu_setup(Some(3), StepProbe::counting()),
            };
            let built = cpu_build(&f, &setup, 1, MAX_OPEN_HEADS)
                .await
                .unwrap_or_else(|e| panic!("{leg}: {e}"));
            assert_same(&reference, &built.parts, leg);
            let stats = &built.stats;
            assert_eq!((stats.streams, stats.windows), (3, 3), "{leg}");
            let seen = setup.probe.report();
            let steps = seen.entered;
            let window_steps = steps - 1 - stats.windows - 2 * built.parts.len() as u64;
            assert!(
                window_steps > stats.windows,
                "{leg}: {window_steps} window steps over {} windows",
                stats.windows
            );
            let (pool_steps, home_steps) = match leg {
                "low priority" => (steps, 0),
                "no budget" => (0, window_steps),
                _ => (0, 0),
            };
            assert_eq!(
                (seen.pool_steps, seen.home_steps),
                (pool_steps, home_steps),
                "{leg}: steps on the pool and on the range worker's thread, of {steps} steps \
                 and {window_steps} window steps"
            );
            println!(
                "{leg}: {steps} steps, {window_steps} window steps, {} on the pool, {} on the \
                 range worker's thread",
                seen.pool_steps, seen.home_steps
            );
            entered.push(steps);
            if leg == "low priority" {
                low_priority_permits_back(&setup).await;
            } else {
                permits_back(&setup).await;
            }
        }
        assert!(entered.iter().all(|e| *e == entered[0]), "{entered:?}");
    }

    /// Issue #5350. Five range workers under a low-priority budget of 8
    /// permits on a pool of 8: the read gate runs none of the unit's
    /// encodes and read-backs, as jobs or inline, its running count read as
    /// each step enters stays 0, and each of the two per part ran off the
    /// gate. With no budget each is a gate job. On a gate whose inline floor
    /// is above every part the low-priority build still asks the gate for
    /// nothing, while with no budget each runs inline, which is what makes
    /// jobs 0 and inline runs 0 mean off the gate.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_low_priority_build_asks_the_read_gate_for_nothing() {
        let f = five_worker_fixture();
        for floor in [0, u64::MAX] {
            let low = if floor == 0 {
                cpu_setup_low_priority(8, StepProbe::counting())
            } else {
                let pool = MaintainCpuPool::start(8).expect("pool");
                cpu_setup_floored(
                    UnitCpu::low_priority_on(8, pool),
                    StepProbe::counting(),
                    floor,
                )
            };
            let built = cpu_build(&f, &low, 5, MAX_OPEN_HEADS)
                .await
                .expect("low-priority build");
            let steps = 2 * built.parts.len() as u64;
            assert!(steps >= 20, "{steps} encodes and read-backs");
            assert_eq!(gate_compaction(&low), (0, 0, 0), "floor {floor}");
            let seen = low.probe.report();
            assert_eq!(seen.sampled_peak, 0, "floor {floor}: {seen:?}");
            let off_gate = low.cpu.budget().expect("budget").off_gate();
            assert_eq!(off_gate, steps, "floor {floor}");
            low_priority_permits_back(&low).await;

            let off = if floor == 0 {
                cpu_setup(None, StepProbe::counting())
            } else {
                cpu_setup_floored(UnitCpu::off(), StepProbe::counting(), floor)
            };
            let unbudgeted = cpu_build(&f, &off, 5, MAX_OPEN_HEADS)
                .await
                .expect("build with no budget");
            assert_eq!(unbudgeted.parts.len(), built.parts.len());
            let want = if floor == 0 {
                (steps, 0, 0)
            } else {
                (0, steps, 0)
            };
            assert_eq!(gate_compaction(&off), want, "floor {floor}, no budget");
            println!("floor {floor}: {steps} encodes and read-backs, {off_gate} off the gate");
        }
    }

    /// Issue #5350. Five range workers of three encode tasks under a
    /// low-priority budget of 4 permits on a pool of 4, each worker's first
    /// encode held inside its body: the four hold every permit, the next
    /// step waits, and the probe sees 4 at once and never 5. The idle
    /// figures carry the 4 permits and their peak, the share figures are 0,
    /// every permit comes back, and the parts are the row path's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_low_priority_build_runs_as_many_steps_as_it_has_permits_and_builds_the_same_parts() {
        let f = five_worker_fixture();
        let reference = row_path(&f.fx, 1, &config(f.memory_target, f.quantum, false)).await;
        let on = cpu_setup_low_priority(4, StepProbe::holding(4));
        let built = cpu_build(&f, &on, 5, MAX_OPEN_HEADS)
            .await
            .expect("low-priority build");
        let seen = on.probe.report();
        assert!(!seen.timed_out, "the held encodes were not released");
        assert_eq!(seen.peak, 4, "steps at once on 4 permits: {seen:?}");
        let (cpu, idle) = (on.cpu.snapshot(), on.cpu.idle_snapshot());
        assert_eq!((idle.cores, idle.peak_running), (4, 4), "{idle:?}");
        assert_eq!((cpu.cores, cpu.peak_running), (0, 0), "{cpu:?}");
        assert!(idle.busy_ns > 0, "{idle:?}");
        low_priority_permits_back(&on).await;
        assert_same(&reference, &built.parts, "low priority, 4 permits");
        println!(
            "low priority: {} steps at once on 4 permits, {} parts",
            seen.peak,
            built.parts.len()
        );
    }

    /// A budget of 1 runs one step at a time, and budgets of 1 and 3 publish
    /// byte for byte what no budget publishes, which is the row path's
    /// parts, from the same steps, windows, batches and fragments.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_budget_of_one_runs_one_step_at_a_time_and_builds_the_same_parts() {
        let f = cpu_fixture();
        let reference = row_path(&f.fx, 1, &config(f.memory_target, f.quantum, false)).await;
        assert!(reference.len() >= 6, "{} parts", reference.len());
        let counts = |s: &ScatterBuildStats| (s.rows, s.windows, s.batches, s.fragments_loaded);

        let off = cpu_setup(None, StepProbe::counting());
        let unbudgeted = cpu_build(&f, &off, 3, MAX_OPEN_HEADS)
            .await
            .expect("build with no budget");
        assert_same(&reference, &unbudgeted.parts, "no budget");
        let steps = off.probe.report().entered;

        for cores in [3usize, 1] {
            let what = format!("budget {cores}");
            let on = cpu_setup(Some(cores), StepProbe::counting());
            let built = cpu_build(&f, &on, 3, MAX_OPEN_HEADS)
                .await
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_same(&reference, &built.parts, &what);
            assert_same(&unbudgeted.parts, &built.parts, &what);
            assert_eq!(counts(&built.stats), counts(&unbudgeted.stats), "{what}");
            let seen = on.probe.report();
            let cpu = on.cpu.snapshot();
            assert_eq!(seen.entered, steps, "{what}: the same steps");
            assert_eq!(cpu.cores, cores, "{what}");
            assert!(
                seen.peak <= cores && cpu.peak_running <= cores as u64,
                "{what}: {seen:?} {cpu:?}"
            );
            if cores == 1 {
                assert_eq!((seen.peak, cpu.peak_running), (1, 1), "{what}");
            }
            assert!(cpu.busy_ns > 0, "{what}: {cpu:?}");
            permits_back(&on).await;
        }
    }

    /// One stream of 20,000 rows held in a single window, with parts of
    /// about a ninth of the unit: the window's step cuts a batch at every
    /// 8,192 rows, each of those cuts closes parts, and the step stops there
    /// and takes the window up again at the next order group. With no
    /// budget and under budgets of 3 and 1 the build publishes the row
    /// path's parts, and runs more window steps than it has windows.
    ///
    /// The runtime has one thread, the test's, which runs the range worker.
    /// With no budget every window step runs on it and no other step does;
    /// under a budget no step runs on it.
    #[tokio::test]
    async fn a_window_step_stopped_by_a_part_close_resumes_where_it_stopped() {
        let fx = fixture(&Spec {
            seed: 71,
            streams: 3,
            max_rows: 64,
            big: Some((1, 20_000)),
            single: None,
            max_inputs: INPUTS,
            interleave: 4,
            max_frag: 4096,
            spread: 12,
            readers: 3,
            reader_range: 5,
        });
        let f = CpuFixture {
            quantum: fx.total(),
            memory_target: fx.estimate() / 9,
            window_budget: fx.estimate().saturating_mul(64),
            fx,
        };
        let reference = row_path(&f.fx, 1, &config(f.memory_target, f.quantum, false)).await;
        assert!(reference.len() >= 6, "{} parts", reference.len());
        for budget in [None, Some(3), Some(1)] {
            let what = format!("budget {budget:?}");
            let setup = cpu_setup(budget, StepProbe::counting());
            let built = cpu_build(&f, &setup, 1, MAX_OPEN_HEADS)
                .await
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_same(&reference, &built.parts, &what);
            let stats = &built.stats;
            assert_eq!(
                (stats.streams, stats.windows, stats.rows),
                (3, 3, f.fx.total()),
                "{what}: one window a stream"
            );
            // Every step but a window step is counted by something else: the
            // one worker's entry listing, a read per window, and an encode
            // and a read-back per part.
            let seen = setup.probe.report();
            let steps = seen.entered;
            let window_steps = steps - 1 - stats.windows - 2 * built.parts.len() as u64;
            assert!(
                stats.batches >= stats.windows + 2 && window_steps >= stats.windows + 2,
                "{what}: {window_steps} window steps of {steps} steps, {} batches, {} windows",
                stats.batches,
                stats.windows
            );
            let on_the_workers_thread = if budget.is_some() { 0 } else { window_steps };
            assert_eq!(
                seen.home_steps, on_the_workers_thread,
                "{what}: steps on the range worker's thread, of {window_steps} window steps"
            );
            println!(
                "{what}: {window_steps} window steps over {} windows, {} batches, {} parts, \
                 {} steps on the range worker's thread",
                stats.windows,
                stats.batches,
                built.parts.len(),
                seen.home_steps
            );
            permits_back(&setup).await;
        }
    }

    /// A window step that fails (one open head, where the fixture's runs
    /// overlap) fails the build with the error it fails with under no
    /// budget. An entry listing, a scratch read or a window step that panics
    /// panics the build with the same payload, and an encode that panics
    /// fails it with the
    /// read gate's error. Every permit is back in each case, with one range
    /// worker and with three.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_or_panicking_step_fails_the_build_and_gives_its_permit_back() {
        use futures::FutureExt;

        let f = cpu_fixture();
        for workers in [1, 3] {
            let mut errors = Vec::new();
            for budget in [None, Some(3)] {
                let setup = cpu_setup(budget, StepProbe::counting());
                let err = cpu_build(&f, &setup, workers, 1)
                    .await
                    .err()
                    .expect("one open head is refused");
                assert!(
                    matches!(err, ScatterBuildError::Order { .. }),
                    "{workers} workers, budget {budget:?}: {err}"
                );
                errors.push(err.to_string());
                permits_back(&setup).await;
            }
            // Which worker's stream is refused first is a race between the
            // workers, so only one worker reports the same stream each time.
            if workers == 1 {
                assert_eq!(errors[0], errors[1]);
            }

            // A worker's steps enter in order: its entry listing, its first
            // scratch read, its first window step, and only then an encode.
            // So the first three steps of a build are never an encode, the
            // first is an entry listing, and with one worker the next two
            // are the read and the window step.
            for nth in [1, 2, 3] {
                for budget in [None, Some(3)] {
                    let setup = cpu_setup(budget, StepProbe::panicking_at(nth));
                    let build = cpu_build(&f, &setup, workers, MAX_OPEN_HEADS);
                    let payload = std::panic::AssertUnwindSafe(build)
                        .catch_unwind()
                        .await
                        .err()
                        .expect("the build panics");
                    assert_eq!(
                        payload.downcast_ref::<String>().map(String::as_str),
                        Some(PROBE_PANIC),
                        "{workers} workers, step {nth}, budget {budget:?}"
                    );
                    permits_back(&setup).await;
                }
            }

            // A panicking encode is a read gate job the gate reports as an
            // error, with a budget and without.
            let mut errors = Vec::new();
            for budget in [None, Some(3)] {
                let setup = cpu_setup(budget, StepProbe::panicking_at_first_holdable());
                let err = cpu_build(&f, &setup, workers, MAX_OPEN_HEADS)
                    .await
                    .err()
                    .expect("a panicked encode fails the build");
                assert!(
                    matches!(
                        err,
                        ScatterBuildError::Maintain(MaintainError::GateJob(
                            ravel_cpu_gate::CpuGateError::Panicked
                        ))
                    ),
                    "{workers} workers, budget {budget:?}: {err}"
                );
                errors.push(err.to_string());
                permits_back(&setup).await;
            }
            assert_eq!(errors[0], errors[1], "{workers} workers");
        }
    }

    const PROBE_ROWS: u64 = 1_999_600;

    /// The probe's unit: 1,250 streams, 200 of 8,192 rows in two 4,096-row
    /// fragments and 1,050 of 344 rows in one, 1,999,600 rows in all. One
    /// stream in three interleaves up to 6 inputs in 8-row runs; the rest
    /// hold one input each.
    fn probe_fixture() -> Fixture {
        let mut rng = Rng::new(0x5CA7);
        let n = 1250;
        let blobs: Vec<Vec<u8>> = (0..n).map(blob).collect();
        let mut next_source = [0u64; INPUTS as usize];
        let mut rows = Vec::with_capacity(n);
        let mut frags = Vec::with_capacity(n);
        for (j, stream_blob) in blobs.iter().enumerate() {
            let (count, per_frag) = if j % 25 < 4 { (8192, 4096) } else { (344, 344) };
            let inputs: Vec<u32> = if j % 3 == 0 {
                (0..1 + (j / 3) as u32 % INPUTS).collect()
            } else {
                vec![j as u32 % INPUTS]
            };
            let mut ts: Vec<i64> = (0..count)
                .map(|_| T0 + rng.below(TS_STEPS) as i64 * TS_STEP)
                .collect();
            ts.sort_unstable();
            let mut stream_rows: Vec<Row> = ts
                .iter()
                .enumerate()
                .map(|(i, &ts)| Row {
                    input: inputs[(i / 8) % inputs.len()],
                    source_row: 0,
                    record: record(j, stream_blob, ts, i as u64, &mut rng),
                })
                .collect();
            for r in &mut stream_rows {
                r.source_row = next_source[r.input as usize];
                next_source[r.input as usize] += 1;
            }
            let stream_frags = (0..count / per_frag)
                .map(|f| {
                    let mut pieces: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
                    for (i, r) in stream_rows
                        .iter()
                        .enumerate()
                        .skip(f * per_frag)
                        .take(per_frag)
                    {
                        pieces.entry(r.input).or_default().push(i);
                    }
                    Frag {
                        reader: j + f,
                        pieces: pieces.into_iter().collect(),
                    }
                })
                .collect();
            rows.push(stream_rows);
            frags.push(stream_frags);
        }
        Fixture {
            ids: (0..n).map(stream_id).collect(),
            blobs,
            rows,
            frags,
            reader_range: 125,
        }
    }

    /// The build's cost per row on one range worker and one encode task, over
    /// [`probe_fixture`]'s unit spilled by 3 workers, 5 reps. Expected before
    /// the first run, in ns per row: read 200, order 40, append 150, part
    /// build and encode 1,500. The probe fails when the median of read, order
    /// and append passes 900.
    #[test]
    #[ignore = "release probe: cargo test --release -p ravel-maintain --lib \
                scatter_build_probe -- --ignored --nocapture"]
    fn scatter_build_probe() {
        const REPS: usize = 5;
        let fx = probe_fixture();
        assert_eq!(fx.total(), PROBE_ROWS);
        let big = fx.rows.iter().filter(|r| r.len() == 8192).count();
        let interleaved = fx
            .frags
            .iter()
            .filter(|f| f.iter().any(|f| f.pieces.len() > 1))
            .count();
        assert_eq!((fx.rows.len(), big), (1250, 200));
        println!("streams 1250, big {big}, interleaved {interleaved}, rows {PROBE_ROWS}");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("runtime");
        let config = CompactorConfig::default();
        let case = Case {
            w: 1,
            workers: 1,
            budget: 64 << 20,
            encode: 1,
        };
        let per_row = |ns: u64| ns as f64 / PROBE_ROWS as f64;
        let mut fronts = Vec::with_capacity(REPS);
        for rep in 0..REPS {
            let load = std::fs::read_to_string("/proc/loadavg").unwrap_or_default();
            let unit = UnitDir::new();
            let readers = spill_with(&fx, &unit.0, 3, ExtentConfig::default());
            let started = std::time::Instant::now();
            let built = runtime
                .block_on(scatter_path(
                    &fx,
                    readers,
                    &unit.0,
                    &plan(&case),
                    &config,
                    &MemoryStore::new(),
                    true,
                ))
                .expect("build");
            let wall = started.elapsed().as_nanos() as u64;
            let s = built.stats;
            assert_eq!(s.rows, PROBE_ROWS);
            let front = per_row(s.read_ns) + per_row(s.order_ns) + per_row(s.append_ns);
            println!(
                "rep {rep}: read {:.0} order {:.0} append {:.0} build+encode {:.0} \
                 front {front:.0} wall {:.0} ns/row, {} parts, {} windows; loadavg {}",
                per_row(s.read_ns),
                per_row(s.order_ns),
                per_row(s.append_ns),
                per_row(s.cut_ns) + per_row(s.encode_ns),
                per_row(wall),
                built.parts.len(),
                s.windows,
                load.trim(),
            );
            fronts.push(front);
        }
        fronts.sort_by(f64::total_cmp);
        let median = fronts[REPS / 2];
        println!("median read+order+append {median:.0} ns/row");
        assert!(median <= 900.0, "read+order+append {median:.0} ns/row");
    }

    fn arb_spec() -> impl Strategy<Value = Spec> {
        (
            any::<u64>(),
            1usize..8,
            1u64..40,
            1u32..=INPUTS,
            1u64..8,
            1u64..24,
            0u64..8,
            1usize..=3,
            1u32..=4,
        )
            .prop_map(
                |(
                    seed,
                    streams,
                    max_rows,
                    max_inputs,
                    interleave,
                    max_frag,
                    spread,
                    readers,
                    reader_range,
                )| Spec {
                    seed,
                    streams,
                    max_rows,
                    big: None,
                    single: None,
                    max_inputs,
                    interleave,
                    max_frag,
                    spread,
                    readers,
                    reader_range,
                },
            )
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 48,
            ..ProptestConfig::default()
        })]

        /// Any fixture, width, quantum, worker count, encode count and window
        /// budget: the build publishes the row path's parts, or refuses a
        /// carry over a budget of a few fragments, which an unbounded budget
        /// then builds.
        #[test]
        fn the_build_publishes_the_row_paths_parts_or_refuses_the_carry(
            spec in arb_spec(),
            w in prop::sample::select(vec![1, TS_STEP, 3 * TS_STEP, HOUR]),
            quantum_eighths in 1u64..=8,
            parts in 1u64..6,
            workers in 1usize..=3,
            encode in 1usize..=3,
            budget_fragments in prop::option::of(1u64..4),
        ) {
            let fx = fixture(&spec);
            let quantum = (fx.total() * quantum_eighths / 8).max(1);
            let config = config((fx.estimate() / parts).max(1), quantum, false);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let reference = row_path(&fx, w, &config).await;
                let unit = UnitDir::new();
                let readers = spill(&fx, &unit.0, spec.readers);
                let budget = budget_fragments.map_or(u64::MAX, |k| k * largest_heap(&readers));
                let case = Case { w, workers, budget, encode };
                let built = scatter_path(
                    &fx, readers, &unit.0, &plan(&case), &config, &MemoryStore::new(), true,
                )
                .await;
                match built {
                    Ok(built) => assert_same(&reference, &built.parts, &format!("{case:?}")),
                    Err(ScatterBuildError::CarryOverBudget { .. }) if budget < u64::MAX => {
                        let unit = UnitDir::new();
                        let readers = spill(&fx, &unit.0, spec.readers);
                        let case = Case { budget: u64::MAX, ..case };
                        let built = scatter_path(
                            &fx, readers, &unit.0, &plan(&case), &config, &MemoryStore::new(),
                            true,
                        )
                        .await
                        .expect("unbounded build");
                        assert_same(&reference, &built.parts, &format!("{case:?}"));
                    }
                    Err(e) => panic!("{case:?}: {e}"),
                }
            });
        }
    }

    /// The shape a run-form fixture is drawn with ([`run_fixture`]).
    #[derive(Clone, Copy, Debug)]
    struct RunShape {
        seed: u64,
        streams: usize,
        /// Rows per stream.
        rows: u64,
        /// Inputs per stream, at most [`INPUTS`].
        inputs: u32,
        /// In timestamp order, a stream's rows switch input every
        /// `interleave` rows.
        interleave: u64,
        /// Rows per fragment.
        per_frag: u64,
        /// Typed attribute `ok` and attribute `tenant` only on even inputs.
        absent_on_odd_inputs: bool,
        /// Attribute `bucket` holds one value over this many rows of a
        /// stream, a new one for each; 0 leaves it out.
        bucket_rows: u64,
        /// Rows per block of each input object.
        block_rows: usize,
        readers: usize,
        reader_range: u32,
    }

    impl RunShape {
        /// One input per stream: every constant column is constant over the
        /// whole stream except `code`, which changes once, mid-stream.
        fn long_runs() -> Self {
            RunShape {
                seed: 3,
                streams: 6,
                rows: 400,
                inputs: 1,
                interleave: 400,
                per_frag: 90,
                absent_on_odd_inputs: false,
                bucket_rows: 0,
                block_rows: 256,
                readers: 3,
                reader_range: 2,
            }
        }

        /// Four inputs per stream, switching every 6 rows by timestamp, each
        /// carrying constant sets of the same content.
        fn interleaved() -> Self {
            RunShape {
                seed: 5,
                inputs: 4,
                interleave: 6,
                per_frag: 40,
                ..Self::long_runs()
            }
        }

        /// [`Self::interleaved`] with `ok` and `tenant` absent on odd
        /// inputs, so a stream's set changes at every input switch.
        fn absent_in_some_inputs() -> Self {
            RunShape {
                seed: 7,
                absent_on_odd_inputs: true,
                ..Self::interleaved()
            }
        }

        /// Two streams of 3,000 rows each, one input, in 4-row blocks, whose
        /// `bucket` value changes every 4 rows, so each block is one gathered
        /// run with its own set: 750 distinct sets in a stream's batch under
        /// one window per stream, past the 256 the batch's set cap allows.
        fn past_the_set_cap() -> Self {
            RunShape {
                seed: 9,
                streams: 2,
                rows: 3_000,
                inputs: 1,
                interleave: 3_000,
                per_frag: 200,
                absent_on_odd_inputs: false,
                bucket_rows: 4,
                block_rows: 4,
                readers: 2,
                reader_range: 1,
            }
        }
    }

    /// Row `i` of `count` of stream `j`, from input `input`: run-shaped
    /// attributes. `region`, `env` and, on even streams, `mixed` are
    /// constant over the stream; `ratio` (F64: -0.0 then 0.0, two NaN
    /// payloads, or 1.5), `raw` (Bytes) and the [`run_nested`] values change
    /// once, at the stream's middle row, so the run tier carries every kind;
    /// `req`, `n` and, on odd streams, `mixed` differ on every row.
    ///
    /// A `List` or `Map` stored in a FIELD_DIR column reads back as the
    /// `Bytes` of its canonical encoding, so the rows hold [`run_nested`]
    /// values in that form: it is what an object hands the row path, and
    /// the run gather only lifts FIELD_DIR columns into the run tier. A run
    /// column holding the nested originals is built in
    /// [`with_nested_originals`].
    ///
    /// The declared names occur at two type bytes in one record, the higher
    /// byte last as an object rebuilds the record (FIELD_DIR order), so the
    /// higher one is the occurrence the record layer resolves to. `code` is
    /// Str then I64 on even streams, I64 then Bool on odd ones, the I64
    /// changing once at the middle row: both join the run tier in a stream
    /// run of at least the gather's minimum length on one side of that row,
    /// and the I64 stays in the cell tier in a run across it. `ok`, absent on
    /// odd inputs under `absent_on_odd_inputs` as untyped `tenant` is, has
    /// one occurrence per tier: on even streams a per-row I64 in the cell
    /// tier and a constant Bool in the run tier, on odd streams a constant
    /// I64 in the run tier and a per-row Bool in the cell tier.
    fn run_attrs(
        shape: &RunShape,
        j: usize,
        input: u32,
        i: u64,
        count: u64,
    ) -> Vec<(String, AttrValue)> {
        let first_half = i < count / 2;
        let odd = !j.is_multiple_of(2);
        let code = AttrValue::I64(j as i64 + if first_half { 0 } else { 50 });
        let mut out = vec![
            (
                "region".to_string(),
                AttrValue::Str(["eu", "us", "ap"][j % 3].to_string()),
            ),
            ("env".to_string(), AttrValue::Str(format!("env-{}", j % 2))),
        ];
        if odd {
            out.push(("code".to_string(), code));
            out.push(("code".to_string(), AttrValue::Bool(true)));
        } else {
            out.push(("code".to_string(), AttrValue::Str(format!("c{j}"))));
            out.push(("code".to_string(), code));
        }
        if !shape.absent_on_odd_inputs || input.is_multiple_of(2) {
            if odd {
                out.push(("ok".to_string(), AttrValue::I64(j as i64)));
                out.push(("ok".to_string(), AttrValue::Bool(i.is_multiple_of(3))));
            } else {
                out.push(("ok".to_string(), AttrValue::I64((i % 3) as i64)));
                out.push(("ok".to_string(), AttrValue::Bool(j.is_multiple_of(4))));
            }
            out.push(("tenant".to_string(), AttrValue::Str(format!("t{}", j % 4))));
        }
        let nan = |payload: u64| f64::from_bits(0x7FF8_0000_0000_0000 | payload);
        let ratio = match (j % 3, first_half) {
            (0, true) => -0.0,
            (0, false) => 0.0,
            (1, true) => nan(0xBEEF),
            (1, false) => nan(0x1234),
            _ => 1.5,
        };
        out.push(("ratio".to_string(), AttrValue::F64(ratio)));
        out.push((
            "raw".to_string(),
            AttrValue::Bytes(vec![j as u8; 3 + usize::from(first_half)]),
        ));
        for (name, value) in run_nested(j, first_half) {
            out.push((
                name.to_string(),
                AttrValue::Bytes(canonical_value_bytes(&value)),
            ));
        }
        out.push(("req".to_string(), AttrValue::Str(format!("r{i}"))));
        out.push(("n".to_string(), AttrValue::I64((i * 7 % 13) as i64)));
        out.push((
            "mixed".to_string(),
            AttrValue::Str(if j.is_multiple_of(2) {
                "m".to_string()
            } else {
                format!("m{i}")
            }),
        ));
        if let Some(bucket) = i.checked_div(shape.bucket_rows) {
            out.push(("bucket".to_string(), AttrValue::I64(bucket as i64)));
        }
        out
    }

    /// The nested attributes of stream `j`'s rows in either half: `tags`, a
    /// `List`, and `labels`, a `Map`.
    fn run_nested(j: usize, first_half: bool) -> [(&'static str, AttrValue); 2] {
        [
            (
                "tags",
                AttrValue::List(vec![
                    AttrValue::I64(j as i64),
                    AttrValue::Str(format!("t{}", u8::from(first_half))),
                ]),
            ),
            (
                "labels",
                AttrValue::Map(vec![
                    ("az".to_string(), AttrValue::Str(format!("z{j}"))),
                    ("rack".to_string(), AttrValue::I64(i64::from(first_half))),
                ]),
            ),
        ]
    }

    /// `batch` with every run column entry that is the canonical encoding of
    /// a [`run_nested`] value of one of `streams` streams carrying that value
    /// as its nested original, or `None` when no entry is one.
    fn with_nested_originals(batch: &RunLogBatch, streams: usize) -> Option<RunLogBatch> {
        use ravel_logseg::{DynCells, RunColumn};

        let originals: HashMap<Vec<u8>, AttrValue> = (0..streams)
            .flat_map(|j| [true, false].map(|half| run_nested(j, half)))
            .flatten()
            .map(|(_, v)| (canonical_value_bytes(&v), v))
            .collect();
        let mut nested = 0;
        let run_columns: Vec<RunColumn> = batch
            .run_columns()
            .iter()
            .map(|column| {
                let DynCells::Bytes(b) = column.values() else {
                    return column.clone();
                };
                let values: Vec<AttrValue> = (0..b.values.len())
                    .map(|slot| {
                        let bytes = b.values.get(slot);
                        match originals.get(bytes) {
                            Some(v) => {
                                nested += 1;
                                v.clone()
                            }
                            None => AttrValue::Bytes(bytes.to_vec()),
                        }
                    })
                    .collect();
                let cells = DynCells::from_values(FieldType::Bytes, &values).expect("cells");
                RunColumn::new(column.name().to_string(), cells)
            })
            .collect();
        if nested == 0 {
            return None;
        }
        let mut set_pairs = Vec::new();
        let mut set_ends = Vec::with_capacity(batch.num_sets());
        for s in 0..batch.num_sets() {
            set_pairs.extend_from_slice(batch.set(s));
            set_ends.push(set_pairs.len() as u32);
        }
        let (mut run_sets, mut run_ends) = (Vec::new(), Vec::new());
        for k in 0..batch.num_runs() {
            let (rows, s) = batch.run(k).expect("run");
            run_sets.push(s);
            run_ends.push(rows.end as u32);
        }
        Some(
            RunLogBatch::new(
                batch.cells().clone(),
                run_columns,
                set_pairs,
                set_ends,
                run_sets,
                run_ends,
            )
            .expect("nested run batch"),
        )
    }

    /// A fixture drawn from `shape` whose source rows are each input
    /// object's row ordinals: an input's rows are numbered by `(stream,
    /// ts, row)`, the order its object stores them in, so [`spill_runs`]
    /// can write each input as an object and gather it back.
    fn run_fixture(shape: &RunShape) -> Fixture {
        let mut rng = Rng::new(shape.seed);
        let n = shape.streams;
        let ids: Vec<LogStreamId> = (0..n).map(stream_id).collect();
        let blobs: Vec<Vec<u8>> = (0..n).map(blob).collect();
        let mut next_source = [0u64; INPUTS as usize];
        let mut rows = Vec::with_capacity(n);
        let mut frags = Vec::with_capacity(n);
        for (j, stream_blob) in blobs.iter().enumerate() {
            let count = shape.rows;
            let k = shape.inputs.clamp(1, INPUTS);
            let inputs: Vec<u32> = (0..k).map(|x| (x + j as u32) % INPUTS).collect();
            let mut stream_rows: Vec<Row> = (0..count)
                .map(|i| {
                    let ts = T0 + (i / 2) as i64 * TS_STEP;
                    let input = inputs[((i / shape.interleave.max(1)) % u64::from(k)) as usize];
                    let mut record = record(j, stream_blob, ts, i, &mut rng);
                    record.body = format!("row {i} of {j}");
                    record.attrs = run_attrs(shape, j, input, i, count);
                    Row {
                        input,
                        source_row: 0,
                        record,
                    }
                })
                .collect();
            for row in &mut stream_rows {
                row.source_row = next_source[row.input as usize];
                next_source[row.input as usize] += 1;
            }
            let per_frag = shape.per_frag.max(1);
            let mut by_frag: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
            for i in 0..stream_rows.len() {
                by_frag.entry(i as u64 / per_frag).or_default().push(i);
            }
            let stream_frags = by_frag
                .into_values()
                .map(|members| {
                    let mut pieces: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
                    for i in members {
                        pieces.entry(stream_rows[i].input).or_default().push(i);
                    }
                    Frag {
                        reader: rng.below(shape.readers as u64) as usize,
                        pieces: pieces.into_iter().collect(),
                    }
                })
                .collect();
            rows.push(stream_rows);
            frags.push(stream_frags);
        }
        Fixture {
            ids,
            blobs,
            rows,
            frags,
            reader_range: shape.reader_range,
        }
    }

    /// One input's object, gathered block by block in run form.
    struct GatheredInput {
        blocks: Vec<RunLogBatch>,
        /// Object row ordinal to `(block, batch row)`.
        at: HashMap<u64, (usize, usize)>,
    }

    /// Input `input`'s rows of `fx`, written as one RLOG object in source
    /// row order and gathered back with [`RangedGatherer::gather_runs`],
    /// each gathered row checked to be the fixture row of its ordinal.
    ///
    /// [`RangedGatherer::gather_runs`]: ravel_logseg::ranged::RangedGatherer::gather_runs
    fn gather_input(
        fx: &Fixture,
        input: u32,
        block_rows: usize,
        gather: &RunGatherConfig,
    ) -> GatheredInput {
        use ravel_logseg::footer::{kind, open};
        use ravel_logseg::{RlogConfig, RlogRangeReader, read_section};

        let mut mine: Vec<&Row> = fx
            .rows
            .iter()
            .flatten()
            .filter(|r| r.input == input)
            .collect();
        mine.sort_by_key(|r| r.source_row);
        let cfg = RlogConfig {
            block_target_records: block_rows,
            ..RlogConfig::default()
        };
        let mut writer = RlogWriter::new(cfg, identity());
        for r in &mine {
            writer.push(r.record.clone()).expect("push");
        }
        let object = writer.finish().expect("finish");
        let ftr = open(&object).expect("footer");
        let section = |k: u32| {
            read_section(&object, ftr.section(k).expect("section"), &cfg).expect("section")
        };
        let page_dir = ftr
            .section(kind::PAGE_DIR)
            .map(|d| read_section(&object, d, &cfg).expect("PAGE_DIR"));
        let reader = RlogRangeReader::from_sections_with_page_dir(
            &ftr,
            &section(kind::STREAM_DIR),
            &section(kind::FIELD_DIR),
            &section(kind::SKIP_IDX),
            page_dir.as_deref(),
        )
        .expect("range reader");
        let mut locs = BTreeMap::new();
        let ids: Vec<LogStreamId> = reader
            .stream_dir()
            .entries()
            .iter()
            .map(|e| e.stream_id)
            .collect();
        for id in &ids {
            for loc in reader.stream_blocks(id).expect("blocks").expect("stream") {
                for &b in loc.block_indices() {
                    locs.entry(b).or_insert_with(|| loc.clone());
                }
            }
        }
        let mut out = GatheredInput {
            blocks: Vec::new(),
            at: HashMap::new(),
        };
        let mut first = 0u64;
        for (b, loc) in locs {
            let bytes = &object[loc.start() as usize..loc.end() as usize];
            let view = reader
                .block_rows_for_refs(&loc, b, bytes, |_| true)
                .expect("block rows");
            let gathered = view
                .gatherer()
                .gather_runs(0..view.row_count(), gather)
                .expect("gather_runs");
            let cells = gathered.batch.cells();
            for (k, &row) in gathered.block_rows.iter().enumerate() {
                let ordinal = first + u64::from(row);
                let want = &mine[ordinal as usize].record;
                assert_eq!(
                    cells.body.get(k),
                    want.body.as_bytes(),
                    "input {input} row {ordinal}"
                );
                assert_eq!(cells.ts_ns[k], want.ts_ns, "input {input} row {ordinal}");
                out.at.insert(ordinal, (out.blocks.len(), k));
            }
            first += view.row_count() as u64;
            out.blocks.push(gathered.batch);
        }
        assert_eq!(
            first,
            mine.len() as u64,
            "input {input}: every row gathered"
        );
        out
    }

    /// Run-form cells of `batch`: per run, its rows times its set's pairs.
    fn run_cells_of(batch: &RunLogBatch) -> u64 {
        run_form_counts(batch).0
    }

    /// `fx`'s fragments in run form: each input gathered in run form
    /// ([`gather_input`]), each fragment's pieces partitioned through a
    /// [`RunBatchBuilder`] and written with
    /// [`ExtentWriter::push_run_pieces`]. Returns the readers and the
    /// run-form cells the fragments carry.
    fn spill_runs(
        fx: &Fixture,
        unit: &Path,
        readers: usize,
        block_rows: usize,
        gather: &RunGatherConfig,
    ) -> (Arc<[ExtentReader]>, u64) {
        let inputs: BTreeMap<u32, GatheredInput> = (0..INPUTS)
            .filter(|x| fx.rows.iter().flatten().any(|r| r.input == *x))
            .map(|x| (x, gather_input(fx, x, block_rows, gather)))
            .collect();
        let ranges = fx.reader_ranges();
        let mut writers: Vec<ExtentWriter> = (0..readers)
            .map(|_| {
                ExtentWriter::create(
                    unit,
                    ranges.clone(),
                    extent_config(),
                    Arc::new(ByteAllowance::new(u64::MAX)),
                )
                .expect("writer")
            })
            .collect();
        let mut run_cells = 0u64;
        for (j, frags) in fx.frags.iter().enumerate() {
            for f in frags {
                let mut builder = RunBatchBuilder::new();
                let mut sources: HashMap<(u32, usize), RunAppendSource<'_>> = HashMap::new();
                let mut source_rows = Vec::new();
                let mut pieces = Vec::new();
                for (input, rows) in &f.pieces {
                    pieces.push(Piece {
                        input_ordinal: *input,
                        rows: rows.len() as u32,
                    });
                    let gathered = &inputs[input];
                    for &r in rows {
                        let row = &fx.rows[j][r];
                        let (b, k) = gathered.at[&row.source_row];
                        let src = sources.entry((*input, b)).or_insert_with(|| {
                            RunAppendSource::new(&gathered.blocks[b]).expect("source")
                        });
                        builder.append_rows(src, k..k + 1).expect("append");
                        source_rows.push(row.source_row);
                    }
                }
                drop(sources);
                let batch = builder.finish().expect("batch");
                run_cells += run_cells_of(&batch);
                let stream = StreamKey {
                    ordinal: j as u32,
                    id: fx.ids[j],
                };
                writers[f.reader % readers]
                    .push_run_pieces(stream, &pieces, &source_rows, &batch)
                    .expect("push");
            }
        }
        let readers: Vec<ExtentReader> = writers
            .into_iter()
            .map(|w| w.finish().expect("finish"))
            .collect();
        (Arc::from(readers), run_cells)
    }

    /// Whether some part of `parts` opens inside the stream the part before
    /// it closes in, so a cut falls inside one stream's rows.
    fn cuts_inside_a_stream(parts: &[BuiltPart]) -> bool {
        parts
            .windows(2)
            .any(|w| w[0].part.last_series_id == w[1].part.first_series_id)
    }

    /// The run-form route over every run fixture: fragments written in run
    /// form build the row path's parts, keys, bytes and part metadata
    /// (declared stats included), under one and two range workers, one
    /// window per stream and windows of a few fragments, and one reader and
    /// the shape's readers; the cell-form spill of the same rows builds them too. Every
    /// fixture cuts a part inside a stream whose constant columns are
    /// run-form. Below the set cap every run-form cell of the fragments
    /// reaches the writers run-form; past it, under one window per stream,
    /// some go cell-form and the rest stay run-form.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_build_publishes_the_row_paths_parts_from_run_form_fragments() {
        let gather = RunGatherConfig::default();
        for shape in [
            RunShape::long_runs(),
            RunShape::interleaved(),
            RunShape::absent_in_some_inputs(),
            RunShape::past_the_set_cap(),
        ] {
            let fx = run_fixture(&shape);
            let memory_target = fx.estimate() / 7;
            let quantum = fx.total() / 3;
            let row_config = config(memory_target, quantum, false);
            let reference = row_path(&fx, 1, &row_config).await;
            assert!(reference.len() >= 4, "{shape:?}: {} parts", reference.len());
            assert!(cuts_inside_a_stream(&reference), "{shape:?}");
            let tiny = {
                let unit = UnitDir::new();
                let (readers, _) = spill_runs(&fx, &unit.0, 3, shape.block_rows, &gather);
                3 * largest_heap(&readers)
            };
            for readers in [1, shape.readers] {
                for workers in [1, 2] {
                    for budget in [tiny, u64::MAX] {
                        let case = Case {
                            w: 1,
                            workers,
                            budget,
                            encode: 2,
                        };
                        let what = format!("{shape:?} {readers} readers {case:?}");
                        let unit = UnitDir::new();
                        let (spilled, fragment_cells) =
                            spill_runs(&fx, &unit.0, readers, shape.block_rows, &gather);
                        assert!(fragment_cells > 0, "{what}: no run-form fragment");
                        let config = config(memory_target, quantum, true);
                        let built = scatter_path(
                            &fx,
                            Arc::clone(&spilled),
                            &unit.0,
                            &plan(&case),
                            &config,
                            &MemoryStore::new(),
                            true,
                        )
                        .await
                        .unwrap_or_else(|e| panic!("{what}: {e}"));
                        assert_same(&reference, &built.parts, &what);
                        assert_eq!(built.stats.rows, fx.total(), "{what}");
                        if shape.bucket_rows == 0 {
                            assert_eq!(built.stats.run_cells, fragment_cells, "{what}");
                        } else if budget == tiny {
                            // Windows of a few fragments take batches too small
                            // for their sets to pass the cap.
                            assert!(built.stats.run_cells <= fragment_cells, "{what}");
                        } else {
                            assert!(
                                built.stats.run_cells > 0 && built.stats.run_cells < fragment_cells,
                                "{what}: {} run-form cells of {fragment_cells}",
                                built.stats.run_cells
                            );
                        }
                        assert!(built.stats.run_sets > 0, "{what}");
                        if budget == tiny {
                            assert!(built.stats.windows > built.stats.streams, "{what}");
                        }
                        let tracker = config.merge_memory_tracker.as_ref().expect("tracker");
                        assert_eq!(tracker.live_bytes(), MergeLiveBytes::default(), "{what}");
                        assert_eq!(live_scratch(&spilled), 0, "{what}");
                    }
                }
            }
            let unit = UnitDir::new();
            let cells = spill(&fx, &unit.0, shape.readers);
            let case = Case {
                w: 1,
                workers: 2,
                budget: u64::MAX,
                encode: 2,
            };
            let built = scatter_path(
                &fx,
                cells,
                &unit.0,
                &plan(&case),
                &config(memory_target, quantum, false),
                &MemoryStore::new(),
                true,
            )
            .await
            .expect("cell-form build");
            assert_same(&reference, &built.parts, &format!("{shape:?} cell form"));
            assert_eq!(
                (built.stats.run_cells, built.stats.run_sets),
                (0, 0),
                "{shape:?}"
            );
        }
    }

    /// The declared fold's state, without the per-record epochs, which
    /// count folds rather than rows.
    type FoldState = Vec<(
        Option<(i64, i64, u64, u64, i128)>,
        Option<(bool, bool, u64, u64)>,
    )>;

    fn fold_state(a: &DeclaredStatAccum) -> FoldState {
        a.cols
            .iter()
            .map(|c| {
                (
                    c.i64_run
                        .map(|r| (r.min, r.max, r.non_null, r.zero_count, r.sum)),
                    c.bool_run.map(|r| (r.min, r.max, r.non_null, r.zero_count)),
                )
            })
            .collect()
    }

    /// What one run-form batch holds that the folds and estimates treat
    /// apart, so a fixture is checked to reach each path.
    #[derive(Debug, Default, Clone, Copy)]
    struct RunCoverage {
        /// A set holding one declared name at two type bytes.
        set_dual_kind: bool,
        /// A row holding a declared name in the cell tier at a higher type
        /// byte than its set holds the name at.
        cell_over_set: bool,
        /// The same with the set's type byte the higher.
        set_over_cell: bool,
        run_bytes: bool,
        run_list: bool,
        run_map: bool,
        run_negative_zero: bool,
        run_nan_payload: bool,
    }

    impl RunCoverage {
        fn merge(&mut self, o: RunCoverage) {
            self.set_dual_kind |= o.set_dual_kind;
            self.cell_over_set |= o.cell_over_set;
            self.set_over_cell |= o.set_over_cell;
            self.run_bytes |= o.run_bytes;
            self.run_list |= o.run_list;
            self.run_map |= o.run_map;
            self.run_negative_zero |= o.run_negative_zero;
            self.run_nan_payload |= o.run_nan_payload;
        }

        fn of(batch: &RunLogBatch, schema: &DeclaredSchema) -> RunCoverage {
            use ravel_logseg::DynCells;

            let mut cov = RunCoverage::default();
            for column in batch.run_columns() {
                match column.values() {
                    DynCells::Bytes(b) => {
                        for slot in 0..b.values.len() {
                            match b.nested_at(slot) {
                                Some(AttrValue::List(_)) => cov.run_list = true,
                                Some(AttrValue::Map(_)) => cov.run_map = true,
                                Some(_) => {}
                                None => cov.run_bytes = true,
                            }
                        }
                    }
                    DynCells::F64(v) => {
                        for x in v {
                            cov.run_negative_zero |= x.to_bits() == (-0.0f64).to_bits();
                            cov.run_nan_payload |= x.is_nan() && x.to_bits() != f64::NAN.to_bits();
                        }
                    }
                    _ => {}
                }
            }
            // Per set, each declared name's type bytes.
            let set_kinds: Vec<Vec<(&str, u8)>> = (0..batch.num_sets())
                .map(|s| {
                    batch
                        .set(s)
                        .iter()
                        .map(|&(c, _)| &batch.run_columns()[c as usize])
                        .filter(|c| schema.index.contains_key(c.name()))
                        .map(|c| (c.name(), c.field_type().to_u8()))
                        .collect()
                })
                .collect();
            for kinds in &set_kinds {
                cov.set_dual_kind |= kinds
                    .iter()
                    .any(|a| kinds.iter().any(|b| a.0 == b.0 && a.1 != b.1));
            }
            for k in 0..batch.num_runs() {
                let (rows, s) = batch.run(k).expect("run");
                for row in rows {
                    for col in &batch.cells().dyn_columns {
                        if !schema.index.contains_key(col.name.as_str()) || !col.validity.get(row) {
                            continue;
                        }
                        let cell = col.field_type.to_u8();
                        for &(name, set) in &set_kinds[s as usize] {
                            if name == col.name {
                                cov.cell_over_set |= cell > set;
                                cov.set_over_cell |= set > cell;
                            }
                        }
                    }
                }
            }
            cov
        }
    }

    /// Every run-form fragment of every run fixture, and the batches its
    /// rows build: [`run_row_estimates`] equals [`row_estimates`] of the
    /// expansion row by row, and [`DeclaredRuns`] folding the rows in
    /// segments, a new accumulator at each cut, leaves each accumulator as
    /// [`DeclaredCells`] folding the same rows of the expansion one by one.
    /// The batches hold a set with one declared name at two type bytes, rows
    /// whose cell tier holds a declared name at a type byte above and below
    /// the one their set holds it at, and run columns of Bytes, -0.0 and
    /// NaN-payload F64 values ([`RunCoverage`]); each batch is checked again
    /// with its run columns' List and Map entries carrying their nested
    /// originals ([`with_nested_originals`]).
    ///
    /// [`row_estimates`]: super::super::scatter_emit::row_estimates
    /// [`DeclaredCells`]: super::super::scatter_emit::DeclaredCells
    #[test]
    fn run_form_estimates_and_declared_folds_equal_the_expansions() {
        use super::super::scatter_emit::{DeclaredCells, row_estimates};

        let gather = RunGatherConfig::default();
        let mut batches = 0;
        let mut coverage = RunCoverage::default();
        for shape in [
            RunShape::long_runs(),
            RunShape::absent_in_some_inputs(),
            RunShape::past_the_set_cap(),
        ] {
            let fx = run_fixture(&shape);
            let schema = schema(&fx);
            let unit = UnitDir::new();
            let (readers, _) = spill_runs(&fx, &unit.0, 1, shape.block_rows, &gather);
            let mut frags = Vec::new();
            for k in 0..readers[0].ranges().len() {
                frags.extend(readers[0].read_range_runs(k).expect("read"));
            }
            // Each stream's fragments joined, so batches span inputs and sets
            // past the cap.
            let mut joined: Vec<RunLogBatch> = Vec::new();
            for j in 0..fx.ids.len() {
                let mut builder = RunBatchBuilder::new();
                for f in frags.iter().filter(|f| f.stream.ordinal == j as u32) {
                    let mut src = RunAppendSource::new(&f.batch).expect("source");
                    builder
                        .append_rows(&mut src, 0..f.batch.num_rows())
                        .expect("append");
                }
                joined.push(builder.finish().expect("joined"));
            }
            let nested: Vec<RunLogBatch> = frags
                .iter()
                .map(|f| &f.batch)
                .chain(&joined)
                .filter_map(|b| with_nested_originals(b, fx.ids.len()))
                .collect();
            for batch in frags.iter().map(|f| &f.batch).chain(&joined).chain(&nested) {
                batches += 1;
                coverage.merge(RunCoverage::of(batch, &schema));
                let flat = batch.to_columnar().expect("expand");
                let lens: Vec<usize> = flat.stream_attrs.iter().map(Vec::len).collect();
                assert_eq!(
                    run_row_estimates(batch, &lens).expect("run estimates"),
                    row_estimates(&flat, &lens).expect("row estimates"),
                    "{shape:?}"
                );
                let n = batch.num_rows();
                for cuts in [vec![], vec![n / 3, n / 2 + 1], (1..n).step_by(7).collect()] {
                    let mut runs = DeclaredRuns::new(&schema, batch).expect("runs");
                    let mut cells = DeclaredCells::new(&schema, &flat);
                    let mut start = 0;
                    for end in cuts.into_iter().chain([n]) {
                        if end <= start {
                            continue;
                        }
                        let mut want = DeclaredStatAccum::new(Arc::clone(&schema));
                        for _ in start..end {
                            cells.observe_next(&mut want).expect("row fold");
                        }
                        let mut got = DeclaredStatAccum::new(Arc::clone(&schema));
                        runs.observe_rows(&mut got, start..end).expect("run fold");
                        assert_eq!(
                            fold_state(&got),
                            fold_state(&want),
                            "{shape:?} {start}..{end}"
                        );
                        start = end;
                    }
                }
            }
        }
        assert!(batches > 20, "{batches} batches");
        let RunCoverage {
            set_dual_kind,
            cell_over_set,
            set_over_cell,
            run_bytes,
            run_list,
            run_map,
            run_negative_zero,
            run_nan_payload,
        } = coverage;
        assert!(
            set_dual_kind
                && cell_over_set
                && set_over_cell
                && run_bytes
                && run_list
                && run_map
                && run_negative_zero
                && run_nan_payload,
            "{coverage:?}"
        );
    }
}
