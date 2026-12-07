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
//! 1. fetches each input's row groups with one ranged GET each, decodes each
//!    block once and gathers all its rows with the ranged gatherer, so no
//!    `LogRecord` is built;
//! 2. for each stream present in the group, in the unit's stream order,
//!    appends that stream's rows from every input of the group (inputs in
//!    canonical order, each input's rows in stored order) into one
//!    [`ColumnarBatchBuilder`] and takes the stream's batch
//!    ([`partition_group`]);
//! 3. pushes the batch with [`ExtentWriter::push_pieces`] as one fragment: one
//!    piece per input that has rows of the stream, the piece's input ordinal
//!    being the input's index in canonical order, and each row's source row
//!    ordinal its position in its input object.
//!
//! Each worker owns one [`ExtentWriter`] over the caller's output ranges, and
//! [`Spilled`] hands the finished readers back with what the caller decides
//! eligibility from. This stage never falls back on its own.
//!
//! An unkeyed input stores a stream's rows in `(ts, push order)` order, so a
//! piece's rows are already in the `(ts, source row)` order `push_pieces`
//! requires. An input with a sort descriptor is refused with
//! [`SpillError::KeyedInput`] before any block is fetched (ADR-3853 S2).
//!
//! # Bounds
//!
//! Every byte a worker holds is charged to the unit's
//! [`crate::MergeMemoryTracker`] while held: a fetched row group as fetched
//! bytes until its blocks are decoded, a decoded block as decoded bytes until
//! it is gathered, and a group's gathered batches plus each built stream
//! batch as pass rows until the group is pushed. [`Spilled::peak_tracked_bytes`]
//! is the high-water mark of those charges summed over the workers. Extent
//! writes are charged to the caller's [`ScratchAllowance`]; a refusal is
//! [`SpillError::ScratchRefused`], and every writer's subdirectory is removed
//! before the call returns. The claim checkpoint is reached at the spacing
//! level 1 uses ([`lease_renewal_spacing`]) and after every group. A worker
//! checks the caller's [`LevelStop`], and the first error of any worker,
//! before it takes the next group.
//!
//! Fetches run on the caller's task, `input_read_concurrency` in flight per
//! worker. Decoding, partitioning and every extent call run on the blocking
//! pool through [`scratch_blocking`], where the two-level merge runs its
//! scratch filesystem work.
//!
//! Nothing calls this module in production yet.
#![cfg_attr(not(test), allow(dead_code))]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures::stream::{StreamExt, TryStreamExt, iter as stream_iter};
use ravel_logseg::columnar_batch::{AppendSource, ColumnarBatchBuilder, ColumnarLogBatch};
use ravel_logseg::{LogSegError, LogStreamId, StreamBlockLoc};
use ravel_object_store::ObjectStoreBackend;

use super::{
    LevelStop, RenewalSpacing, RlogInputCatalog, block_decode_ceiling_bytes, fetch_block,
    lease_renewal_spacing, pass_block_cost, scratch_blocking, usable_cores,
};
use crate::config::{CompactorConfig, MergeMemoryTracker};
use crate::error::MaintainError;
use crate::rlog_scratch_extent::{
    ExtentConfig, ExtentCounters, ExtentError, ExtentReader, ExtentWriter, Piece,
    ScratchAllowance, StreamKey,
};

/// [`SpillParams::group_memory_bytes`] by default.
pub(super) const DEFAULT_GROUP_MEMORY_BYTES: u64 = 256 << 20;

/// [`SpillParams::column_pair_cap`] by default.
pub(super) const DEFAULT_COLUMN_PAIR_CAP: usize = 4096;

/// What one spill is sized by.
#[derive(Clone, Debug)]
pub(super) struct SpillParams {
    /// The bytes one group may hold, compared with the sum of its inputs'
    /// [`InputPlan::estimate`]. A group holds at least one input.
    pub(super) group_memory_bytes: u64,
    /// Decode workers; at least 1 runs, and never more than there are groups.
    pub(super) decode_workers: usize,
    /// The most distinct dynamic column `(name, type)` pairs counted
    /// ([`Spilled::column_pairs`]).
    pub(super) column_pair_cap: usize,
    /// Every worker's extent writer configuration.
    pub(super) extent: ExtentConfig,
}

impl SpillParams {
    /// The defaults for a unit run under `config`: a
    /// [`DEFAULT_GROUP_MEMORY_BYTES`] group share and one decode worker per
    /// core of the unit's share ([`CompactorConfig::unit_core_share`]).
    pub(super) fn for_unit(config: &CompactorConfig) -> Self {
        SpillParams {
            group_memory_bytes: DEFAULT_GROUP_MEMORY_BYTES,
            decode_workers: config.unit_core_share(usable_cores()),
            column_pair_cap: DEFAULT_COLUMN_PAIR_CAP,
            extent: ExtentConfig::default(),
        }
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
    /// `peak_live_bytes` bounds the writers' joint peak from above.
    pub(super) counters: ExtentCounters,
    /// Groups the inputs were cut into.
    pub(super) groups: usize,
    /// Decode workers that ran.
    pub(super) workers: usize,
    /// Row group GETs issued.
    pub(super) fetches: u64,
    /// Blocks decoded.
    pub(super) blocks: u64,
}

impl Spilled {
    /// Whether any gathered row reported overflow.
    pub(super) fn has_overflow(&self) -> bool {
        self.overflow_rows > 0
    }
}

/// How one input is read: computed from its catalog alone, before any
/// block is fetched.
#[derive(Debug)]
struct InputPlan {
    /// Each row group holding a block of the input, by ascending start, with
    /// its blocks ascending. Every block appears exactly once.
    groups: Vec<(StreamBlockLoc, Vec<usize>)>,
    /// The unit stream ordinal of each of the input's stream refs.
    ordinals: Vec<u32>,
    /// The object-global row ordinal of each block's first row.
    first_rows: Vec<u64>,
    /// What the input is priced at against the group share: each block's
    /// decoded ceiling ([`block_decode_ceiling_bytes`]), summed.
    estimate: u64,
}

fn plan_input(catalog: &RlogInputCatalog, stream_ids: &[LogStreamId]) -> Result<InputPlan, SpillError> {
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
    let mut estimate = 0u64;
    for (block, &rows) in block_rows.iter().enumerate() {
        first_rows.push(at);
        at = at.saturating_add(u64::from(rows));
        estimate = estimate.saturating_add(block_decode_ceiling_bytes(&catalog.pricing, block)?);
    }
    Ok(InputPlan {
        groups: groups
            .into_values()
            .map(|(loc, blocks)| (loc, blocks.into_iter().collect()))
            .collect(),
        ordinals,
        first_rows,
        estimate,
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
    batch: ColumnarLogBatch,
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

/// What one worker counted.
#[derive(Debug)]
struct WorkerTally {
    stream_rows: Vec<u64>,
    rows: u64,
    overflow_rows: u64,
    column_pairs: ColumnPairs,
    fetches: u64,
    blocks: u64,
}

/// A worker's owned state, moved into each of its blocking jobs and back.
struct WorkerState {
    writer: Option<ExtentWriter>,
    builder: ColumnarBatchBuilder,
    charges: SpillCharges,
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
                let gathered = view.gatherer().gather(0..view.row_count())?;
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
                        invariant(format!("input {input} block {block} names stream ref {sref}"))
                    })?;
                    let (Ok(start), Ok(end)) = (u32::try_from(range.start), u32::try_from(range.end))
                    else {
                        return Err(invariant(format!("block {block} rows past u32")));
                    };
                    runs.push((ordinal, start, end));
                    let tally = self
                        .tally
                        .stream_rows
                        .get_mut(ordinal as usize)
                        .ok_or_else(|| invariant(format!("stream ordinal {ordinal} past the unit")))?;
                    *tally += range.len() as u64;
                }
                drop(view);
                self.charges.release_decoded(heap);
                rows += gathered.batch.num_rows as u64;
                self.tally.overflow_rows += gathered.overflow_rows as u64;
                for c in &gathered.batch.dyn_columns {
                    self.tally
                        .column_pairs
                        .note(&c.name, c.field_type.to_u8(), pair_cap);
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
        Ok(out)
    }

    /// Partition `blocks` by stream and push each stream's batch as one
    /// fragment, then release the group's held charges.
    fn push_group(
        &mut self,
        blocks: Vec<GatheredBlock>,
        stream_ids: &[LogStreamId],
    ) -> Result<(), SpillError> {
        let WorkerState {
            writer,
            builder,
            charges,
            ..
        } = self;
        let writer = writer
            .as_mut()
            .ok_or_else(|| invariant("scatter spill worker has no writer".to_string()))?;
        partition_group(&blocks, stream_ids, builder, &mut |key, pieces, rows, batch| {
            let heap = batch.heap_bytes() as u64;
            charges.held(heap);
            let pushed = writer.push_pieces(key, pieces, rows, batch);
            charges.release_held(heap);
            Ok(pushed?)
        })?;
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
    dyn FnMut(StreamKey, &[Piece], &[u64], &ColumnarLogBatch) -> Result<(), SpillError> + 'e;

/// For each stream with rows in `blocks`, in unit stream order, append the
/// stream's runs from every block, in block order, into `builder` and hand
/// the taken batch to `emit` with its piece table and source row ordinals.
/// `blocks` are in (canonical input, stored) order, so a stream's pieces come
/// out in ascending input ordinal and each piece's rows in stored order.
/// Returns the fragments emitted.
fn partition_group(
    blocks: &[GatheredBlock],
    stream_ids: &[LogStreamId],
    builder: &mut ColumnarBatchBuilder,
    emit: &mut EmitFragment<'_>,
) -> Result<u64, SpillError> {
    let sources = blocks
        .iter()
        .map(|b| AppendSource::new(&b.batch))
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
            let (block, source) = match (blocks.get(slot as usize), sources.get(slot as usize)) {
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

/// What every worker of one spill shares.
struct SpillContext<'a> {
    store: &'a dyn ObjectStoreBackend,
    config: &'a CompactorConfig,
    catalogs: Arc<[RlogInputCatalog]>,
    plans: Arc<[InputPlan]>,
    stream_ids: Arc<[LogStreamId]>,
    groups: Vec<Range<usize>>,
    next: AtomicUsize,
    pair_cap: usize,
    renew_every_fetches: usize,
    renew_every_blocks: usize,
    stop: &'a LevelStop,
    halt: SpillHalt,
}

/// Run `job` on the blocking pool, as [`scratch_blocking`] does.
async fn blocking<R, F>(job: F) -> Result<R, SpillError>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    Ok(scratch_blocking(move || Ok(job())).await?)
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
/// lease. A set `stop` stops every worker before its next group.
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
    let estimates: Vec<u64> = plans.iter().map(|p| p.estimate).collect();
    let groups = plan_groups(&estimates, params.group_memory_bytes);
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
        blocking(move || {
            (0..workers)
                .map(|_| {
                    ExtentWriter::create(
                        &unit_dir,
                        ranges.clone(),
                        extent.clone(),
                        Arc::clone(&allowance),
                    )
                })
                .collect::<Result<Vec<_>, ExtentError>>()
        })
        .await??
    };
    let states: Vec<WorkerState> = writers
        .into_iter()
        .map(|writer| WorkerState {
            writer: Some(writer),
            builder: ColumnarBatchBuilder::new(),
            charges: SpillCharges::new(config.merge_memory_tracker.clone(), Arc::clone(&meter)),
            tally: WorkerTally {
                stream_rows: vec![0; stream_ids.len()],
                rows: 0,
                overflow_rows: 0,
                column_pairs: ColumnPairs::default(),
                fetches: 0,
                blocks: 0,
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
        pair_cap: params.column_pair_cap,
        renew_every_fetches,
        renew_every_blocks,
        stop,
        halt: SpillHalt::default(),
    };
    let done = futures::future::join_all(states.into_iter().map(|s| spill_worker(&ctx, s))).await;
    let mut finished: Vec<(ExtentReader, WorkerTally)> = done.into_iter().flatten().collect();
    if let Some(e) = ctx.halt.take() {
        blocking(move || finished.clear()).await?;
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
    };
    for (reader, tally) in finished {
        for (sum, n) in stream_rows.iter_mut().zip(&tally.stream_rows) {
            *sum += n;
        }
        spilled.rows += tally.rows;
        spilled.overflow_rows += tally.overflow_rows;
        spilled.fetches += tally.fetches;
        spilled.blocks += tally.blocks;
        pairs.absorb(&tally.column_pairs, params.column_pair_cap);
        add_counters(&mut spilled.counters, &reader.counters());
        spilled.readers.push(reader);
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
        "scatter spill wrote the unit's rows to scratch"
    );
    Ok(spilled)
}

/// `into += from`, field by field.
fn add_counters(into: &mut ExtentCounters, from: &ExtentCounters) {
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
            match blocking(move || writer.map(ExtentWriter::finish)).await {
                Ok(Some(Ok(reader))) => {
                    if let Some(l) = &ctx.config.request_ledger {
                        let written = reader.counters().bytes_written;
                        l.record_scratch_write(written.saturating_sub(state.noted_scratch_bytes));
                    }
                    return Some((reader, state.tally));
                }
                Ok(Some(Err(e))) => Err(e.into()),
                Ok(None) => Err(invariant("scatter spill worker has no writer".to_string())),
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
async fn worker_groups(
    ctx: &SpillContext<'_>,
    slot: &mut Option<WorkerState>,
) -> Result<(), SpillError> {
    let mut fetch_renewal = RenewalSpacing::new(ctx.renew_every_fetches);
    let mut block_renewal = RenewalSpacing::new(ctx.renew_every_blocks);
    let lost = || invariant("scatter spill worker lost its state".to_string());
    loop {
        if ctx.halt.is_stopped() {
            return Err(invariant(
                "scatter spill worker stopped by another worker".to_string(),
            ));
        }
        if ctx.stop.is_stopped() {
            return Err(ctx.stop.halted().into());
        }
        let index = ctx.next.fetch_add(1, Ordering::Relaxed);
        let Some(group) = ctx.groups.get(index).cloned() else {
            return Ok(());
        };
        let mut blocks: Vec<GatheredBlock> = Vec::new();
        for input in group {
            let state = slot.as_mut().ok_or_else(lost)?;
            let fetched = fetch_input(ctx, input, &mut state.charges, &mut fetch_renewal).await?;
            state.tally.fetches += fetched.len() as u64;
            let mut state = slot.take().ok_or_else(lost)?;
            let catalogs = Arc::clone(&ctx.catalogs);
            let plans = Arc::clone(&ctx.plans);
            let pair_cap = ctx.pair_cap;
            let (state, decoded) = blocking(move || {
                let decoded = match (catalogs.get(input), plans.get(input)) {
                    (Some(catalog), Some(plan)) => {
                        state.decode_input(catalog, plan, input, fetched, pair_cap)
                    }
                    _ => Err(invariant(format!("input {input} past the unit"))),
                };
                (state, decoded)
            })
            .await?;
            *slot = Some(state);
            let decoded = decoded?;
            for _ in 0..decoded.len() {
                block_renewal.tick(ctx.config, ctx.store).await?;
            }
            blocks.extend(decoded);
        }
        let mut state = slot.take().ok_or_else(lost)?;
        let stream_ids = Arc::clone(&ctx.stream_ids);
        let (mut state, pushed) = blocking(move || {
            let pushed = state.push_group(blocks, &stream_ids);
            (state, pushed)
        })
        .await?;
        let written = state.scratch_bytes_since_noted();
        *slot = Some(state);
        if let Some(l) = &ctx.config.request_ledger {
            l.record_scratch_write(written);
        }
        pushed?;
        crate::claim_guard::checkpoint(
            ctx.config,
            ctx.store,
            crate::claim_guard::Checkpoint::MergeLoop,
        )
        .await?;
    }
}

/// Fetch every row group of input `input`, `input_read_concurrency` in
/// flight, in the order of its plan, charging each as it lands.
async fn fetch_input(
    ctx: &SpillContext<'_>,
    input: usize,
    charges: &mut SpillCharges,
    renewal: &mut RenewalSpacing,
) -> Result<Vec<Bytes>, SpillError> {
    let (Some(catalog), Some(plan)) = (ctx.catalogs.get(input), ctx.plans.get(input)) else {
        return Err(invariant(format!("input {input} past the unit")));
    };
    let ledger = ctx.config.request_ledger.as_ref();
    let mut landed = stream_iter(
        plan.groups
            .iter()
            .map(|(loc, _)| fetch_block(ctx.store, &catalog.object_key, loc, ledger)),
    )
    .buffered(ctx.config.input_read_concurrency.max(1));
    let mut out = Vec::with_capacity(plan.groups.len());
    while let Some(data) = landed.try_next().await? {
        charges.fetched(data.len() as u64);
        out.push(data);
        renewal.tick(ctx.config, ctx.store).await?;
    }
    Ok(out)
}
