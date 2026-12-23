//! The merge plan (ADR-3819), derived from resident catalog metadata alone,
//! and how its stream pass runs (issue #5418).
//!
//! The plan has two passes. The row group pass walks each input's own stream
//! directory once, with one [`RlogRangeReader::stream_blocks`] call per entry
//! ([`InputStreams::read`]). It collects the input's candidate row groups and
//! block costs, and keeps for the second pass which merged streams the input
//! carries and each one's candidate blocks. The stream pass prices every
//! merged stream from those tables. It makes no reader call, and an input that
//! does not carry a stream costs that stream nothing.
//!
//! The stream pass works on runs of consecutive streams ([`StreamInputs::price`]).
//! A stream's figures depend on that stream's own visits only, so the runs can
//! be priced in any order and on any thread. [`in_stream_order`] puts them back
//! in stream order, and when several streams would fail, the first in stream
//! order gives the error.
//!
//! A two-level merge's own plans run the stream pass on the calling thread
//! ([`plan_merge_with`]). A unit's plan ([`plan_unit_merge`]) does so below
//! [`OFFLOAD_MIN_VISITS`] visits. From there on it runs the pass off the
//! unit's task, on at most the unit's core share of threads, each under a
//! permit of the unit's CPU budget when it has one.
//!
//! [`RlogRangeReader::stream_blocks`]: ravel_logseg::RlogRangeReader::stream_blocks

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::future::join_all;
use ravel_logseg::LogStreamId;

use super::{
    InputCursorPricing, MergePlan, MergeReadMode, PendingCursor, RlogInputCatalog,
    block_decode_ceiling_bytes, block_past_skip_index, hot_split, lease_renewal_spacing,
    loc_metadata_bytes_of, pass_block_cost, reservation_batches,
};
use crate::config::CompactorConfig;
use crate::error::{MaintainError, Result};
use crate::request_ledger::{PrespillStep, RequestLedger, note_prespill};
use crate::unit_cpu::UnitCpu;

/// The visits from which a unit's stream pass leaves the unit's task. A visit
/// is one merged stream on one input that carries it.
pub(super) const OFFLOAD_MIN_VISITS: usize = 65_536;

/// The most consecutive streams one run of the stream pass prices. A worker
/// holds one [`PendingCursor`] and one raw term per visit of its run.
const MAX_RUN_STREAMS: usize = 32;

/// The runs a worker gets on average when the streams are few enough to cut
/// runs shorter than [`MAX_RUN_STREAMS`].
const RUNS_PER_WORKER: usize = 4;

#[cfg(test)]
thread_local! {
    /// What a unit's plan reads in place of [`OFFLOAD_MIN_VISITS`].
    pub(super) static OFFLOAD_MIN_VISITS_OVERRIDE: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    /// The `stream_blocks` calls this module made on this thread. The stream
    /// pass has no reader to call.
    pub(super) static STREAM_BLOCKS_CALLS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

fn offload_min_visits() -> usize {
    #[cfg(test)]
    if let Some(visits) = OFFLOAD_MIN_VISITS_OVERRIDE.with(std::cell::Cell::get) {
        return visits;
    }
    OFFLOAD_MIN_VISITS
}

/// Decide how [`super::merge_catalogs`] reads its inputs (ADR-3819), from
/// resident catalog metadata alone.
///
/// The resident path is taken when `raw + floor + c <= ceiling`, where `raw` is
/// every input's candidate row groups, `floor` is the pass floor
/// ([`CompactorConfig::rlog_memory_target_bytes`]), and `c` is the largest
/// worst-case charge of a stream left on cursors (D3), counted without the
/// cursors' `2 * G` raw term since resident reads hold no raw bytes of their
/// own. Otherwise the fetch-per-pass path is taken when the same holds with
/// `raw` replaced by the `input_read_concurrency` largest groups and `c` by the
/// cursor charge with its raw term, and otherwise every stream goes through the
/// cursor merge. The pass budget is what is left after `raw` (or the in-flight
/// groups) and `c`.
///
/// A stream's estimate, which picks the D3 streams, is what a pass of that
/// stream alone holds: the [`pass_block_cost`] of each of its candidate blocks
/// on every input carrying it, the whole block's decoded ceiling whatever share
/// of its rows the stream owns, since a pass holds a decoded block whole until
/// its last wanted row is emitted. [`MergePlan::cut`] sizes passes by the same
/// costs over the union of a range's blocks, so a pass never holds more than
/// the pass budget, and no pass is retried.
///
/// A stream's worst-case cursor charge is the largest reservation-batch sum
/// [`super::merge_stream_into_parts`] would admit for it, capped at
/// [`CompactorConfig::merge_cursor_budget_bytes`], which the cursor budget
/// never lets a stream's charge exceed. The D3 set is the smallest prefix `k`
/// of the streams by descending estimate such that the next stream's estimate
/// fits a pass budget computed with `c` over that prefix.
///
/// `stream_ids` are the merged streams, strictly ascending; any other order is
/// an [`MaintainError::Invariant`].
pub(super) fn plan_merge(
    config: &CompactorConfig,
    catalogs: &[RlogInputCatalog],
    stream_ids: &[LogStreamId],
    width_ns: i64,
) -> Result<MergePlan> {
    plan_merge_with(
        config,
        catalogs,
        stream_ids,
        width_ns,
        config.merge_resident_ceiling(),
        config.rlog_memory_target_bytes(),
    )
}

/// [`plan_merge`] under an explicit `ceiling` and pass `floor`: a two-level
/// merge plans each level-1 group under its share of the ceiling with the run
/// target as the floor (ADR-3853 D1).
pub(super) fn plan_merge_with(
    config: &CompactorConfig,
    catalogs: &[RlogInputCatalog],
    stream_ids: &[LogStreamId],
    width_ns: i64,
    ceiling: u64,
    floor: u64,
) -> Result<MergePlan> {
    Prepared::read(config, catalogs, stream_ids, width_ns, ceiling, floor)?.finish_here(config)
}

/// A unit's plan and the workers its stream pass was split over.
#[derive(Debug)]
pub(super) struct UnitPlan {
    pub(super) plan: MergePlan,
    /// 1 when the stream pass ran on one thread, on the unit's task or off it.
    pub(super) stream_workers: usize,
}

/// [`plan_merge`] for a unit of `share` cores. The row group pass runs on the
/// calling task and ends `ledger`'s [`PrespillStep::PlanRowGroups`]. The
/// stream pass and the choice of read mode run there too below
/// [`OFFLOAD_MIN_VISITS`] visits, and off it under `cpu` otherwise
/// ([`Prepared::finish_off_task`]).
pub(super) async fn plan_unit_merge(
    config: &CompactorConfig,
    catalogs: &[RlogInputCatalog],
    stream_ids: &[LogStreamId],
    width_ns: i64,
    share: usize,
    cpu: impl FnOnce() -> UnitCpu,
    ledger: Option<&RequestLedger>,
) -> Result<UnitPlan> {
    let prepared = Prepared::read(
        config,
        catalogs,
        stream_ids,
        width_ns,
        config.merge_resident_ceiling(),
        config.rlog_memory_target_bytes(),
    )?;
    note_prespill(ledger, PrespillStep::PlanRowGroups);
    if prepared.inputs.visits() < offload_min_visits() {
        return Ok(UnitPlan {
            plan: prepared.finish_here(config)?,
            stream_workers: 1,
        });
    }
    let cpu = cpu();
    let workers = share.min(cpu.permits().unwrap_or(share));
    prepared.finish_off_task(config, &cpu, workers).await
}

/// One merged stream an input carries.
#[derive(Debug)]
struct CarriedStream {
    /// Where its candidate blocks end in [`InputStreams::blocks`]. They start
    /// where the previous stream's end.
    blocks_end: usize,
    /// Its position in merged stream-id order.
    stream: u32,
    /// The row groups its candidate blocks fall in, one location each.
    locs: u32,
}

/// What the stream pass reads of one block.
#[derive(Debug)]
struct BlockFigures {
    /// [`block_decode_ceiling_bytes`].
    ceiling: u64,
    /// [`pass_block_cost`].
    cost: u64,
    /// Stored bytes of the block's row group; 0 for a block no stream's
    /// candidates name.
    group_bytes: u64,
    min_ts: i64,
    max_ts: i64,
    rows: u32,
}

/// One input as the stream pass reads it: owned, so the pass can run off the
/// unit's task without the catalogs.
#[derive(Debug, Default)]
struct InputStreams {
    /// The merged streams with a candidate block on this input, ascending.
    carried: Vec<CarriedStream>,
    /// Each carried stream's ascending candidate block indices, end to end.
    blocks: Vec<usize>,
    /// By block index.
    figures: Vec<BlockFigures>,
}

/// What the row group pass reads of one input.
struct ReadInput {
    streams: InputStreams,
    /// Its candidate row group extents, ascending.
    groups: Vec<(u64, u64)>,
    /// [`pass_block_cost`] by block index.
    block_costs: Vec<u64>,
}

impl InputStreams {
    /// Walks `catalog`'s stream directory once. A directory entry outside
    /// `stream_ids` adds its row groups only.
    fn read(catalog: &RlogInputCatalog, stream_ids: &[LogStreamId]) -> Result<ReadInput> {
        let pricing = &catalog.pricing;
        let entries = catalog.reader.stream_dir().entries();
        let mut extents: BTreeSet<(u64, u64)> = BTreeSet::new();
        // The stored bytes of each block's row group, once a location named it.
        let mut group_bytes: Vec<Option<u64>> = vec![None; pricing.block_rows.len()];
        let mut carried = Vec::with_capacity(entries.len());
        let mut blocks: Vec<usize> = Vec::with_capacity(entries.len());
        let mut next = 0usize;
        for entry in entries {
            #[cfg(test)]
            STREAM_BLOCKS_CALLS.with(|c| c.set(c.get() + 1));
            let Some(locs) = catalog.reader.stream_blocks(&entry.stream_id)? else {
                continue;
            };
            // A location spans its blocks' whole row group, so every stream
            // that names a block gives the same extent for it.
            for loc in &locs {
                let mut known = true;
                for &block in loc.block_indices() {
                    match group_bytes.get_mut(block) {
                        Some(Some(_)) => {}
                        Some(slot) => {
                            *slot = Some(loc.byte_len());
                            known = false;
                        }
                        None => known = false,
                    }
                }
                if !known {
                    extents.insert((loc.start(), loc.end()));
                }
            }
            if locs.is_empty() {
                continue;
            }
            let Some(stream) = position_from(stream_ids, &mut next, &entry.stream_id) else {
                continue;
            };
            blocks.extend(locs.iter().flat_map(|l| l.block_indices().iter().copied()));
            carried.push(CarriedStream {
                blocks_end: blocks.len(),
                stream: to_u32(stream)?,
                locs: to_u32(locs.len())?,
            });
        }
        let costs = (0..pricing.block_rows.len())
            .map(|b| pass_block_cost(pricing, b))
            .collect::<Result<Vec<u64>>>()?;
        let figures = block_figures(pricing, &costs, &group_bytes)?;
        Ok(ReadInput {
            streams: InputStreams {
                carried,
                blocks,
                figures,
            },
            groups: extents.into_iter().collect(),
            block_costs: costs,
        })
    }

    /// The carried streams in `streams`, each with its candidate blocks.
    fn visits(&self, streams: &Range<usize>) -> impl Iterator<Item = (&CarriedStream, &[usize])> {
        let first = self
            .carried
            .partition_point(|c| (c.stream as usize) < streams.start);
        let mut start = first
            .checked_sub(1)
            .and_then(|before| self.carried.get(before))
            .map_or(0, |c| c.blocks_end);
        let end = streams.end;
        self.carried
            .iter()
            .skip(first)
            .take_while(move |c| (c.stream as usize) < end)
            .map(move |c| {
                let blocks = self.blocks.get(start..c.blocks_end).unwrap_or_default();
                start = c.blocks_end;
                (c, blocks)
            })
    }
}

/// `id`'s position in the strictly ascending `stream_ids`, looked for from
/// `next` on, which moves past it. The ids asked for ascend.
fn position_from(stream_ids: &[LogStreamId], next: &mut usize, id: &LogStreamId) -> Option<usize> {
    let rest = stream_ids.get(*next..)?;
    let at = if rest.first() == Some(id) {
        Ok(0)
    } else {
        rest.binary_search(id)
    };
    match at {
        Ok(at) => {
            let position = *next + at;
            *next = position + 1;
            Some(position)
        }
        Err(at) => {
            *next += at;
            None
        }
    }
}

fn to_u32(n: usize) -> Result<u32> {
    u32::try_from(n).map_err(|_| MaintainError::Invariant(format!("merge plan count {n} past u32")))
}

fn block_figures(
    pricing: &InputCursorPricing,
    costs: &[u64],
    group_bytes: &[Option<u64>],
) -> Result<Vec<BlockFigures>> {
    if pricing.block_ts.len() < pricing.block_rows.len() {
        return Err(MaintainError::Invariant(format!(
            "input block framing disagrees: {} blocks with rows, {} with ts bounds",
            pricing.block_rows.len(),
            pricing.block_ts.len()
        )));
    }
    let blocks = pricing.block_rows.iter().zip(&pricing.block_ts);
    blocks
        .zip(costs.iter().zip(group_bytes))
        .enumerate()
        .map(|(b, ((&rows, &(min_ts, max_ts)), (&cost, group)))| {
            Ok(BlockFigures {
                ceiling: block_decode_ceiling_bytes(pricing, b)?,
                cost,
                group_bytes: group.unwrap_or(0),
                min_ts,
                max_ts,
                rows,
            })
        })
        .collect()
}

/// What the plan needs of one merged stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StreamFigures {
    /// [`MergePlan::estimates`]'s entry.
    estimate: u64,
    /// The stream's worst-case cursor charge without its raw term.
    pub(super) d3_resident: u64,
    /// The same with it.
    pub(super) d3_fetched: u64,
}

/// The figures of consecutive streams, in stream order.
#[derive(Debug, Default)]
struct PricedStreams {
    streams: Vec<StreamFigures>,
    /// The largest [`pass_block_cost`] of any visited block.
    largest_block: u64,
    /// [`MergePlan::predicted_decoded_rows`] over these streams.
    decoded_rows: u64,
}

/// A visit whose candidate block has no [`BlockFigures`]: the block is past
/// the input's SKIP_IDX block count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct UnframedBlock {
    pub(super) stream: usize,
    pub(super) input: usize,
}

/// One stream's visits so far.
#[derive(Debug, Default)]
struct StreamVisits {
    estimate: u64,
    carriers: Vec<PendingCursor>,
    /// Each carrier's `2 * G` raw term, aligned with `carriers`. It belongs to
    /// the visit, not to the input: another stream on the same input has
    /// another one.
    two_g: Vec<u64>,
}

/// Every input as the stream pass reads it, and the pass's parameters.
#[derive(Debug)]
struct StreamInputs {
    inputs: Vec<InputStreams>,
    streams: usize,
    width_ns: i64,
    /// [`CompactorConfig::merge_cursor_budget_bytes`].
    budget: u64,
}

impl StreamInputs {
    fn visits(&self) -> usize {
        self.inputs.iter().map(|i| i.carried.len()).sum()
    }

    /// Prices the merged streams `run`, one input after another, so each
    /// stream's carriers come out in input order. `scratch` is kept between
    /// calls for its allocations. When visits fail, the error names the
    /// first failing stream and that stream's first failing input.
    fn price(
        &self,
        run: Range<usize>,
        scratch: &mut Vec<StreamVisits>,
    ) -> std::result::Result<PricedStreams, UnframedBlock> {
        if scratch.len() < run.len() {
            scratch.resize_with(run.len(), StreamVisits::default);
        }
        for visits in scratch.iter_mut() {
            visits.estimate = 0;
            visits.carriers.clear();
            visits.two_g.clear();
        }
        let mut priced = PricedStreams::default();
        let mut failed: Option<UnframedBlock> = None;
        for (input_index, input) in self.inputs.iter().enumerate() {
            // Past a failure only an earlier stream can still change the error.
            let wanted = run.start..failed.map_or(run.end, |f| f.stream);
            for (carried, blocks) in input.visits(&wanted) {
                let stream = carried.stream as usize;
                let mut max_group = 0u64;
                let mut ceiling = 0u64;
                let mut lower_bound = i64::MAX;
                let mut upper_bound = i64::MIN;
                let mut estimate = 0u64;
                let mut unframed = false;
                for &block in blocks {
                    let Some(figures) = input.figures.get(block) else {
                        unframed = true;
                        break;
                    };
                    max_group = max_group.max(figures.group_bytes);
                    ceiling = ceiling.max(figures.ceiling);
                    lower_bound = lower_bound.min(figures.min_ts);
                    upper_bound = upper_bound.max(figures.max_ts);
                    estimate = estimate.saturating_add(figures.cost);
                    priced.largest_block = priced.largest_block.max(figures.cost);
                    priced.decoded_rows =
                        priced.decoded_rows.saturating_add(u64::from(figures.rows));
                }
                if unframed {
                    failed = Some(UnframedBlock {
                        stream,
                        input: input_index,
                    });
                    break;
                }
                let two_g = max_group.saturating_mul(2);
                let rest = loc_metadata_bytes_of(u64::from(carried.locs), blocks.len() as u64)
                    .saturating_add(ceiling);
                if let Some(visits) = scratch.get_mut(stream - run.start) {
                    visits.estimate = visits.estimate.saturating_add(estimate);
                    visits.two_g.push(two_g);
                    visits.carriers.push(PendingCursor {
                        input_index,
                        lower_bound,
                        upper_bound,
                        reservation: two_g.saturating_add(rest),
                    });
                }
            }
        }
        if let Some(failed) = failed {
            return Err(failed);
        }
        priced.streams = scratch
            .iter()
            .take(run.len())
            .map(|visits| self.stream_figures(visits))
            .collect();
        Ok(priced)
    }

    fn stream_figures(&self, visits: &StreamVisits) -> StreamFigures {
        let mut worst_held = 0u64;
        let mut worst_fetched = 0u64;
        // The batches cut `carriers` in order, so its raw terms are read in
        // step with them.
        let mut raw_terms = visits.two_g.iter();
        for batch in reservation_batches(&visits.carriers, self.width_ns, self.budget) {
            let mut held = 0u64;
            let mut fetched = 0u64;
            for (cursor, two_g) in batch.iter().zip(raw_terms.by_ref()) {
                fetched = fetched.saturating_add(cursor.reservation);
                held = held.saturating_add(cursor.reservation.saturating_sub(*two_g));
            }
            worst_fetched = worst_fetched.max(fetched);
            worst_held = worst_held.max(held);
        }
        StreamFigures {
            estimate: visits.estimate,
            d3_resident: worst_held.min(self.budget),
            d3_fetched: worst_fetched.min(self.budget),
        }
    }

    /// [`MergePlan::stream_blocks`].
    fn stream_blocks(&self) -> Vec<Vec<(usize, Vec<usize>)>> {
        let mut out: Vec<Vec<(usize, Vec<usize>)>> = vec![Vec::new(); self.streams];
        for (input_index, input) in self.inputs.iter().enumerate() {
            for (carried, blocks) in input.visits(&(0..self.streams)) {
                if let Some(of) = out.get_mut(carried.stream as usize) {
                    of.push((input_index, blocks.to_vec()));
                }
            }
        }
        out
    }
}

/// Hands out runs of consecutive streams, in order, to the workers of one
/// stream pass.
struct RunQueue {
    streams: usize,
    run: usize,
    next: AtomicUsize,
    stopped: AtomicBool,
}

impl RunQueue {
    fn new(streams: usize, workers: usize) -> Self {
        RunQueue {
            streams,
            run: streams
                .div_ceil(workers.max(1).saturating_mul(RUNS_PER_WORKER))
                .clamp(1, MAX_RUN_STREAMS),
            next: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
        }
    }

    fn runs(&self) -> usize {
        self.streams.div_ceil(self.run)
    }

    /// The next run and its index, or `None` when none is left or the pass
    /// stopped. The stop is read before the claim, so a run once claimed is
    /// priced: every run before a failed one has been claimed and gives its
    /// figures or its own error.
    fn claim(&self) -> Option<(usize, Range<usize>)> {
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        let index = self.next.fetch_add(1, Ordering::Relaxed);
        if index >= self.runs() {
            return None;
        }
        let start = index * self.run;
        Some((index, start..(start + self.run).min(self.streams)))
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }
}

/// Stops the workers of a stream pass whose caller stopped waiting.
struct StopOnDrop(Arc<RunQueue>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.stop();
    }
}

type PricedRun = (usize, std::result::Result<PricedStreams, UnframedBlock>);

/// One worker's part of the stream pass: prices runs of `queue` until none is
/// left or one fails.
fn price_runs(inputs: &StreamInputs, queue: &RunQueue) -> Vec<PricedRun> {
    let mut scratch = Vec::new();
    let mut done = Vec::new();
    while let Some((index, run)) = queue.claim() {
        let priced = inputs.price(run, &mut scratch);
        if priced.is_err() {
            queue.stop();
        }
        done.push((index, priced));
    }
    done
}

/// Joins the runs in stream order, whatever order they were priced in, or
/// returns the failure of the first failed run.
fn in_stream_order(mut runs: Vec<PricedRun>) -> std::result::Result<PricedStreams, UnframedBlock> {
    runs.sort_unstable_by_key(|(index, _)| *index);
    let mut all = PricedStreams::default();
    for (_, run) in runs {
        let run = run?;
        all.streams.extend(run.streams);
        all.largest_block = all.largest_block.max(run.largest_block);
        all.decoded_rows = all.decoded_rows.saturating_add(run.decoded_rows);
    }
    Ok(all)
}

/// Runs `job` off the calling task: under a permit of `cpu` where that
/// permit's steps run, or on tokio's blocking pool with no budget. A panic in
/// it is the error returned.
async fn off_task<R, F>(cpu: &UnitCpu, job: F) -> Result<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    fn failed(e: impl std::fmt::Display) -> MaintainError {
        MaintainError::Invariant(format!("merge plan step: {e}"))
    }
    let job = cpu.probed(true, job);
    match cpu.permit().await.map_err(failed)? {
        Some(permit) => permit.run_joined(job).await.map_err(failed),
        None => {
            let dispatch = tracing::dispatcher::get_default(Clone::clone);
            tokio::task::spawn_blocking(move || tracing::dispatcher::with_default(&dispatch, job))
                .await
                .map_err(failed)
        }
    }
}

/// A plan after its row group pass.
pub(super) struct Prepared {
    inputs: StreamInputs,
    totals: Totals,
}

/// What the row group pass leaves for the choice of read mode.
struct Totals {
    /// Per input, its candidate row group extents, ascending.
    groups: Vec<Vec<(u64, u64)>>,
    block_costs: Vec<Vec<u64>>,
    raw_bytes: u64,
    /// The `input_read_concurrency` largest row groups, summed.
    in_flight: u64,
    largest_group: u64,
    input_records: u64,
    input_blocks: usize,
    ceiling: u64,
    floor: u64,
}

impl Prepared {
    pub(super) fn read(
        config: &CompactorConfig,
        catalogs: &[RlogInputCatalog],
        stream_ids: &[LogStreamId],
        width_ns: i64,
        ceiling: u64,
        floor: u64,
    ) -> Result<Self> {
        if !stream_ids.is_sorted_by(|a, b| a < b) {
            return Err(MaintainError::Invariant(
                "the merge plan's streams are not strictly ascending".to_string(),
            ));
        }
        let mut inputs = Vec::with_capacity(catalogs.len());
        let mut groups: Vec<Vec<(u64, u64)>> = Vec::with_capacity(catalogs.len());
        let mut block_costs: Vec<Vec<u64>> = Vec::with_capacity(catalogs.len());
        for catalog in catalogs {
            let read = InputStreams::read(catalog, stream_ids)?;
            inputs.push(read.streams);
            groups.push(read.groups);
            block_costs.push(read.block_costs);
        }
        let mut lens: Vec<u64> = groups
            .iter()
            .flatten()
            .map(|(s, e)| e.saturating_sub(*s))
            .collect();
        lens.sort_unstable_by(|a, b| b.cmp(a));
        let sum = |lens: &[u64]| lens.iter().fold(0u64, |a, l| a.saturating_add(*l));
        let concurrency = config.input_read_concurrency.max(1);
        let totals = Totals {
            raw_bytes: sum(&lens),
            in_flight: sum(lens.get(..concurrency).unwrap_or(&lens)),
            largest_group: lens.first().copied().unwrap_or(0),
            groups,
            block_costs,
            input_records: catalogs
                .iter()
                .fold(0u64, |a, c| a.saturating_add(c.record_count)),
            input_blocks: catalogs
                .iter()
                .fold(0usize, |a, c| a.saturating_add(c.pricing.block_rows.len())),
            ceiling,
            floor,
        };
        Ok(Prepared {
            inputs: StreamInputs {
                inputs,
                streams: stream_ids.len(),
                width_ns,
                budget: config.merge_cursor_budget_bytes,
            },
            totals,
        })
    }

    /// The stream pass and the choice of read mode, on the calling thread.
    fn finish_here(self, config: &CompactorConfig) -> Result<MergePlan> {
        let priced = self.price_here().map_err(|_| block_past_skip_index())?;
        let spacing = self.totals.spacing(config, &priced);
        self.totals.choose(&self.inputs, priced, spacing)
    }

    fn price_here(&self) -> std::result::Result<PricedStreams, UnframedBlock> {
        let queue = RunQueue::new(self.inputs.streams, 1);
        in_stream_order(price_runs(&self.inputs, &queue))
    }

    /// Every stream's figures, priced on the calling thread.
    #[cfg(test)]
    pub(super) fn stream_figures(&self) -> std::result::Result<Vec<StreamFigures>, UnframedBlock> {
        self.price_here().map(|priced| priced.streams)
    }

    /// The stream pass and the choice of read mode, off the calling task. At
    /// most `workers` steps run at once, and never more than there are runs of
    /// streams; each holds a permit of `cpu`, when it has a budget, until it
    /// returns. Returns once every step it started has returned, whether or
    /// not one failed.
    pub(super) async fn finish_off_task(
        self,
        config: &CompactorConfig,
        cpu: &UnitCpu,
        workers: usize,
    ) -> Result<UnitPlan> {
        let Prepared { inputs, totals } = self;
        let inputs = Arc::new(inputs);
        let (priced, stream_workers) = price_off_task(&inputs, cpu, workers).await?;
        let priced = priced.map_err(|_| block_past_skip_index())?;
        let spacing = totals.spacing(config, &priced);
        let plan = off_task(cpu, move || totals.choose(&inputs, priced, spacing)).await??;
        Ok(UnitPlan {
            plan,
            stream_workers,
        })
    }

    /// Every stream's figures, priced off the calling task.
    #[cfg(test)]
    pub(super) async fn stream_figures_off_task(
        self,
        cpu: &UnitCpu,
        workers: usize,
    ) -> Result<std::result::Result<Vec<StreamFigures>, UnframedBlock>> {
        let (priced, _) = price_off_task(&Arc::new(self.inputs), cpu, workers).await?;
        Ok(priced.map(|priced| priced.streams))
    }
}

/// The stream pass on up to `workers` steps at once, and the count it used
/// ([`Prepared::finish_off_task`]).
async fn price_off_task(
    inputs: &Arc<StreamInputs>,
    cpu: &UnitCpu,
    workers: usize,
) -> Result<(std::result::Result<PricedStreams, UnframedBlock>, usize)> {
    let queue = Arc::new(RunQueue::new(inputs.streams, workers));
    let workers = workers.min(queue.runs()).max(1);
    let stop = StopOnDrop(Arc::clone(&queue));
    let steps = (0..workers).map(|_| {
        let (inputs, queue) = (Arc::clone(inputs), Arc::clone(&queue));
        let stop = &stop;
        async move {
            let step = off_task(cpu, move || price_runs(&inputs, &queue)).await;
            if step.is_err() {
                stop.0.stop();
            }
            step
        }
    });
    let mut runs = Vec::with_capacity(queue.runs());
    for step in join_all(steps).await {
        runs.extend(step?);
    }
    Ok((in_stream_order(runs), workers))
}

impl Totals {
    fn spacing(&self, config: &CompactorConfig, priced: &PricedStreams) -> (usize, usize) {
        lease_renewal_spacing(config, self.largest_group, priced.largest_block)
    }

    /// Picks the read mode from every stream's figures.
    fn choose(
        self,
        inputs: &StreamInputs,
        priced: PricedStreams,
        (renew_every_fetches, renew_every_blocks): (usize, usize),
    ) -> Result<MergePlan> {
        let Totals {
            groups,
            block_costs,
            raw_bytes,
            in_flight,
            input_records,
            input_blocks,
            ceiling,
            floor,
            ..
        } = self;
        let streams = inputs.streams;
        if priced.streams.len() != streams {
            return Err(MaintainError::Invariant(format!(
                "the merge plan priced {} of {streams} streams",
                priced.streams.len()
            )));
        }
        let predicted_decoded_rows = priced.decoded_rows;
        let estimates: Vec<u64> = priced.streams.iter().map(|s| s.estimate).collect();

        let cursor_plan = |compared_bytes: u64, estimates: Vec<u64>| MergePlan {
            mode: MergeReadMode::Cursor,
            pass_budget: 0,
            hot: vec![true; streams],
            estimates,
            stream_blocks: Vec::new(),
            block_costs: Vec::new(),
            raw_bytes,
            compared_bytes,
            ceiling_bytes: ceiling,
            groups: Vec::new(),
            renew_every_fetches,
            renew_every_blocks,
            predicted_decoded_rows,
            input_records,
            input_blocks,
        };
        // No pass budget can reach the floor under a ceiling below it; the sum
        // logged is the fetch-per-pass one with no hot stream, the smallest any
        // mode could have compared.
        if ceiling == 0 || ceiling < floor {
            return Ok(cursor_plan(in_flight.saturating_add(floor), estimates));
        }

        let mut order: Vec<usize> = (0..streams).collect();
        order.sort_by(|&a, &b| estimates[b].cmp(&estimates[a]).then(a.cmp(&b)));

        let d3_resident: Vec<u64> = priced.streams.iter().map(|s| s.d3_resident).collect();
        let resident_base = ceiling.saturating_sub(raw_bytes);
        let (resident_hot, resident_c) = hot_split(&order, &estimates, &d3_resident, resident_base);
        let resident_compared = raw_bytes.saturating_add(floor).saturating_add(resident_c);
        let resident_budget = resident_base.saturating_sub(resident_c);
        let (chosen, compared_bytes) = if resident_compared <= ceiling && resident_budget > 0 {
            (
                Some((MergeReadMode::Resident, resident_hot, resident_budget)),
                resident_compared,
            )
        } else {
            let d3_fetched: Vec<u64> = priced.streams.iter().map(|s| s.d3_fetched).collect();
            let base = ceiling.saturating_sub(in_flight);
            let (hot, c) = hot_split(&order, &estimates, &d3_fetched, base);
            let pass_budget = base.saturating_sub(c);
            let compared = in_flight.saturating_add(c).saturating_add(floor);
            let fits = compared <= ceiling && pass_budget > 0;
            (
                fits.then_some((MergeReadMode::FetchPerPass, hot, pass_budget)),
                compared,
            )
        };
        let Some((mode, hot_count, pass_budget)) = chosen else {
            return Ok(cursor_plan(compared_bytes, estimates));
        };
        let mut hot = vec![false; streams];
        for &j in order.iter().take(hot_count) {
            hot[j] = true;
        }
        Ok(MergePlan {
            mode,
            pass_budget,
            hot,
            estimates,
            stream_blocks: inputs.stream_blocks(),
            block_costs,
            raw_bytes,
            compared_bytes,
            ceiling_bytes: ceiling,
            groups: if mode == MergeReadMode::Resident {
                groups
            } else {
                Vec::new()
            },
            renew_every_fetches,
            renew_every_blocks,
            predicted_decoded_rows,
            input_records,
            input_blocks,
        })
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn run(estimates: &[u64], largest_block: u64, decoded_rows: u64) -> PricedStreams {
        PricedStreams {
            streams: estimates
                .iter()
                .map(|&estimate| StreamFigures {
                    estimate,
                    d3_resident: 0,
                    d3_fetched: 0,
                })
                .collect(),
            largest_block,
            decoded_rows,
        }
    }

    /// Runs that finished in another order come out in stream order, with the
    /// largest block and the decoded rows of all of them. The largest block is
    /// in the middle run.
    #[test]
    fn runs_join_in_stream_order_whatever_order_they_finished_in() {
        let runs = vec![
            (2, Ok(run(&[5], 3, 100))),
            (0, Ok(run(&[1, 2], 7, 10))),
            (1, Ok(run(&[3, 4], 9, 1))),
        ];
        let all = in_stream_order(runs).expect("no run failed");
        let estimates: Vec<u64> = all.streams.iter().map(|s| s.estimate).collect();
        assert_eq!(estimates, [1, 2, 3, 4, 5]);
        assert_eq!(all.largest_block, 9);
        assert_eq!(all.decoded_rows, 111);
    }

    /// Of several failed runs, the earliest in stream order gives the error.
    #[test]
    fn the_first_failed_run_in_stream_order_gives_the_error() {
        let failed = |stream, input| UnframedBlock { stream, input };
        let runs = vec![
            (3, Err(failed(9, 0))),
            (0, Ok(run(&[1], 1, 1))),
            (1, Err(failed(4, 6))),
        ];
        assert_eq!(in_stream_order(runs).expect_err("two failed"), failed(4, 6));
    }

    /// A stopped queue hands out nothing more, and the runs it hands out cover
    /// every stream once, in order.
    #[test]
    fn a_queue_covers_every_stream_once_and_stops() {
        for (streams, workers) in [(0, 1), (1, 3), (7, 2), (200, 3), (1_221, 3)] {
            let queue = RunQueue::new(streams, workers);
            let mut next = 0;
            while let Some((_, run)) = queue.claim() {
                assert_eq!(run.start, next, "{streams} streams, {workers} workers");
                assert!((1..=MAX_RUN_STREAMS).contains(&run.len()));
                next = run.end;
            }
            assert_eq!(next, streams, "{workers} workers");
        }
        let queue = RunQueue::new(200, 3);
        assert!(queue.claim().is_some());
        queue.stop();
        assert!(queue.claim().is_none());
    }
}
