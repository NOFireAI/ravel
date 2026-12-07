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
//!   least one.
//! - The window's bound is the lower bound of the first entry still
//!   unloaded, and no unloaded row is below it. Every held row below the
//!   bound is emitted in [`ScatterOrderIter`] order; the rows at or above it
//!   are carried into the next window. When no entry is left, every held
//!   row is emitted.
//! - A carry larger than the window budget is refused with
//!   [`ScatterBuildError::CarryOverBudget`] rather than held.
//!
//! Emitted rows are appended into a [`ColumnarBatchBuilder`], taken as a
//! batch of at least [`EMIT_BATCH_ROWS`] rows and at the stream's end, and
//! cut into parts by [`PartCutter`], which closes each part at the row
//! `PartSink` closes it at. Closed parts encode on their own tasks through
//! the read gate, at most `E` per worker held at once, the open one
//! included, and land through `finalize_part` in part-index order. A reader
//! range's scratch is released once every stream in it is built.
//!
//! Nothing calls this module in production yet.
#![cfg_attr(not(test), allow(dead_code))]

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use ravel_logseg::columnar_batch::{AppendSource, ColumnarBatchBuilder};
use ravel_logseg::key_index::KeyType;
use ravel_logseg::writer::{ObjectIdentity, WriteStats};
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, DynCells, DynColumn, LogSegError, LogStreamId, RlogWriter,
};
use ravel_object_store::ObjectStoreBackend;
use ravel_types::declared_stats::{DeclaredStatType, DeclaredStatValue};
use tracing::instrument::WithSubscriber;

use super::scatter_emit::{ScatterError, ScatterIneligible, row_estimates};
use super::{
    DeclaredSchema, DeclaredStatAccum, LevelStop, OutputSpec, PartBuilder, PartWriterSettings,
    PendingEncode, PendingPart, PendingValue, RangeCutter, RangeWindows, RenewalSpacing, Running,
    StoreProxy, TwoLevelTarget, finalize_part, lease_renewal_spacing, level2_assignment,
    level2_ranges, level2_streams, part_keys, serve_store_calls,
};
use crate::bucket::Bucket;
use crate::build::BuiltPart;
use crate::config::{CompactorConfig, MergeCharges, MergeMemoryTracker};
use crate::error::MaintainError;
use crate::rlog_scatter_order::{
    OrderKey, ScatterOrderConfig, ScatterOrderError, ScatterOrderIter, ScatterOrderStats,
    StreamFragment,
};
use crate::rlog_scratch_extent::{ChunkEntry, ExtentError, ExtentReader, ScratchFragment};
use ravel_cpu_gate::ReadSite;

/// Rows at which the build takes the batch it is appending into and hands it
/// to the part cutter. A batch also ends at each stream's end, and one append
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
    CarryOverBudget { stream: u32, carried: u64, budget: u64 },
}

impl From<ScatterError> for ScatterBuildError {
    fn from(e: ScatterError) -> Self {
        match e {
            ScatterError::Ineligible(e) => ScatterBuildError::Ineligible(e),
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
    /// included; at least one closed part encodes while the next fills.
    pub(super) encode_tasks: usize,
    /// The bytes one range worker's window may hold: its loaded fragments,
    /// carried ones included ([`held_heap_bytes`]).
    pub(super) window_budget_bytes: u64,
    /// The merge's coarse width `W` in nanoseconds; 1 when no input has a
    /// sort descriptor.
    pub(super) width_ns: i64,
    /// The most runs one window may hold open at once
    /// ([`ScatterOrderConfig::max_open_heads`]).
    pub(super) max_open_heads: usize,
    /// Holds the first encode until the second has finished.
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
    /// Order statistics: counts summed, `peak_open_heads` and
    /// `overlap_depth` the largest of any window.
    pub(super) order: ScatterOrderStats,
    /// The most bytes one window carried into the next.
    pub(super) peak_carried_bytes: u64,
    /// The most bytes one window held after its load.
    pub(super) peak_held_bytes: u64,
    /// Time in [`ExtentReader::read_entries`].
    pub(super) read_ns: u64,
    /// Time building each fragment's keys and runs and ordering them.
    pub(super) order_ns: u64,
    /// Time in [`AppendSource::new`], [`ColumnarBatchBuilder::append_row_runs`]
    /// and [`ColumnarBatchBuilder::take`].
    pub(super) append_ns: u64,
    /// Time cutting batches into parts.
    pub(super) cut_ns: u64,
    /// Time encoding parts, summed over the encode tasks.
    pub(super) encode_ns: u64,
}

impl ScatterBuildStats {
    fn absorb(&mut self, o: &ScatterBuildStats) {
        self.streams += o.streams;
        self.rows += o.rows;
        self.windows += o.windows;
        self.fragments_loaded += o.fragments_loaded;
        self.batches += o.batches;
        self.absorb_order(&o.order);
        self.peak_carried_bytes = self.peak_carried_bytes.max(o.peak_carried_bytes);
        self.peak_held_bytes = self.peak_held_bytes.max(o.peak_held_bytes);
        self.read_ns += o.read_ns;
        self.order_ns += o.order_ns;
        self.append_ns += o.append_ns;
        self.cut_ns += o.cut_ns;
        self.encode_ns += o.encode_ns;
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
    /// Every reader range's release, in release order.
    pub(super) scratch_releases: Vec<ScratchReleaseNote>,
}

/// Holds the first part encode a build spawns until the second has finished,
/// so a test sees encodes complete out of part order.
#[cfg(test)]
pub(super) struct EncodeHold {
    spawned: AtomicUsize,
    second_done: tokio::sync::Semaphore,
    /// Part indexes in the order their encodes finished.
    pub(super) finished: std::sync::Mutex<Vec<u32>>,
}

#[cfg(test)]
impl EncodeHold {
    pub(super) fn new() -> Self {
        EncodeHold {
            spawned: AtomicUsize::new(0),
            second_done: tokio::sync::Semaphore::new(0),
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

/// The bytes a held fragment of `rows` rows over `batch` counts against a
/// window: the batch's heap, its source row ordinals and its keys.
fn held_heap_bytes(batch: &ColumnarLogBatch, rows: usize) -> u64 {
    let per_row = std::mem::size_of::<u64>() + std::mem::size_of::<OrderKey>();
    (batch.heap_bytes() as u64).saturating_add((rows as u64).saturating_mul(per_row as u64))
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
    frag: ScratchFragment,
    keys: Vec<OrderKey>,
    runs: Vec<HeldRun>,
    heap: u64,
}

impl Held {
    /// `frag`, read for `entry` of stream `ordinal` (id `id`), checked against
    /// both.
    fn new(
        frag: ScratchFragment,
        entry: &ChunkEntry,
        ordinal: u32,
        id: LogStreamId,
        w: i64,
    ) -> Result<Self, ScatterBuildError> {
        let n = frag.batch.num_rows;
        if frag.stream.ordinal != ordinal || frag.stream.id != id || frag.stream != entry.stream {
            return Err(invariant(format!(
                "fragment of stream {:?} read for stream {ordinal} ({id:?})",
                frag.stream
            )));
        }
        if frag.source_rows.len() != n || frag.batch.ts_ns.len() != n || n != entry.rows as usize
        {
            return Err(invariant(format!(
                "fragment of stream {ordinal} has {n} rows, {} source rows and {} timestamps \
                 for an entry of {}",
                frag.source_rows.len(),
                frag.batch.ts_ns.len(),
                entry.rows
            )));
        }
        let ts = &frag.batch.ts_ns;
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
        let heap = held_heap_bytes(&frag.batch, n);
        Ok(Held {
            frag,
            keys,
            runs,
            heap,
        })
    }

    fn done(&self) -> bool {
        self.runs.iter().all(|r| r.next >= r.rows.end)
    }
}

/// Rows of one held run, as the order iterator reads them: keys come from the
/// precomputed slice, since a run may span pieces of several inputs.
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
                ts: &f.frag.batch.ts_ns[run.next..cut],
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

/// One window's load: entries from `next` on until the bytes held reach
/// `budget` with `carried` already held, at least one. Returns the entries
/// back, the first one still unloaded, the fragments, and the time spent in
/// reads and in building keys.
#[allow(clippy::too_many_arguments)]
async fn load_window(
    readers: Arc<[ExtentReader]>,
    pending: Vec<(usize, ChunkEntry)>,
    next: usize,
    carried: u64,
    budget: u64,
    ordinal: u32,
    id: LogStreamId,
    w: i64,
) -> Result<(Vec<(usize, ChunkEntry)>, usize, Vec<Held>, u64, u64), ScatterBuildError> {
    blocking(move || {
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
            let mut frags = reader.read_entries(std::slice::from_ref(&entry))?;
            read_ns += elapsed_ns(started);
            let (Some(frag), true) = (frags.pop(), frags.is_empty()) else {
                return Err(invariant(format!(
                    "one entry of stream {ordinal} read back as other than one fragment"
                )));
            };
            let started = std::time::Instant::now();
            let h = Held::new(frag, &entry, ordinal, id, w)?;
            key_ns += elapsed_ns(started);
            bytes = bytes.saturating_add(h.heap);
            held.push(h);
            next += 1;
        }
        Ok((pending, next, held, read_ns, key_ns))
    })
    .await
}

/// Every reader's chunk entries for `streams`, per stream sorted by
/// `(lower bound, lowest input, first key, reader)`, each stream's checked to
/// carry one id and `stream_records[j]` rows in all; and the largest frame.
fn list_entries(
    readers: &[ExtentReader],
    streams: Range<usize>,
    stream_records: &[u64],
    w: i64,
) -> Result<(Vec<Vec<(usize, ChunkEntry)>>, u64), ScatterBuildError> {
    let mut by_stream: Vec<Vec<(usize, ChunkEntry)>> = streams.clone().map(|_| Vec::new()).collect();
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
    for (offset, entries) in by_stream.iter_mut().enumerate() {
        let j = streams.start + offset;
        let want = stream_records.get(j).copied().unwrap_or(0);
        let mut rows = 0u64;
        for (_, e) in entries.iter() {
            if entries.first().is_some_and(|(_, f)| f.stream.id != e.stream.id) {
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
    Ok((by_stream, largest))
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
    /// takes the part to the memory split target.
    fn push(&mut self, batch: ColumnarLogBatch) -> Result<(), ScatterBuildError> {
        let n = batch.num_rows;
        if n == 0 {
            return Ok(());
        }
        if batch.ts_ns.len() != n {
            return Err(invariant(format!("batch of {n} rows has short row columns")));
        }
        let blob_lens: Vec<usize> = batch.stream_attrs.iter().map(Vec::len).collect();
        let estimates = row_estimates(&batch, &blob_lens)?;
        // Rows `start..` are counted into the open part but not yet in its
        // writer.
        let mut start = 0;
        {
            let mut cells = DeclaredCells::new(&self.declared, &batch);
            for (row, &estimate) in estimates.iter().enumerate() {
                let stream_id = batch
                    .stream_refs
                    .get(row)
                    .and_then(|&r| batch.stream_ids.get(r as usize))
                    .copied()
                    .ok_or_else(|| invariant(format!("row {row} has no stream")))?;
                let part = self.open_part()?;
                part.estimate = part.estimate.saturating_add(estimate);
                part.rows += 1;
                part.first_stream_id =
                    Some(part.first_stream_id.map_or(stream_id, |m| m.min(stream_id)));
                part.last_stream_id =
                    Some(part.last_stream_id.map_or(stream_id, |m| m.max(stream_id)));
                cells.observe_next(&mut part.declared_accum)?;
                if part.estimate >= self.memory_target {
                    let rows = batch.slice(start..row + 1)?;
                    self.write(rows)?;
                    start = row + 1;
                    self.close_part(true)?;
                }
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

    fn write(&mut self, rows: ColumnarLogBatch) -> Result<(), ScatterBuildError> {
        let Some(part) = self.current.as_mut() else {
            return Err(invariant(format!(
                "{} rows have no open part",
                rows.num_rows
            )));
        };
        part.writer.push_columnar(rows)?;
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

/// One batch's declared columns, walked one row at a time in row order: the
/// cursor a [`DeclaredStatAccum`] folds rows from. `scatter_emit`'s, over a
/// plain batch.
struct DeclaredCells<'a> {
    batch: &'a ColumnarLogBatch,
    /// `(declared column index, dynamic column, next cell slot)` for every
    /// dynamic column whose name is declared, in FIELD_DIR order
    /// (`(name bytes, type byte)`), the order the rebuilt record lists their
    /// occurrences in.
    cols: Vec<(usize, &'a DynColumn, usize)>,
    next_row: usize,
}

impl<'a> DeclaredCells<'a> {
    fn new(schema: &DeclaredSchema, batch: &'a ColumnarLogBatch) -> Self {
        let mut cols: Vec<(usize, &DynColumn, usize)> = batch
            .dyn_columns
            .iter()
            .filter_map(|c| schema.index.get(c.name.as_str()).map(|&i| (i, c, 0)))
            .collect();
        cols.sort_by(|a, b| {
            a.1.name
                .as_bytes()
                .cmp(b.1.name.as_bytes())
                .then_with(|| a.1.field_type.to_u8().cmp(&b.1.field_type.to_u8()))
        });
        Self {
            batch,
            cols,
            next_row: 0,
        }
    }

    /// Fold the next row into `accum`, leaving it as
    /// [`DeclaredStatAccum::observe_record`] leaves it for the rebuilt
    /// record: the row's column cells of declared names in FIELD_DIR order,
    /// then its residuals in order, the last occurrence of a name winning.
    fn observe_next(&mut self, accum: &mut DeclaredStatAccum) -> Result<(), ScatterBuildError> {
        let row = self.next_row;
        self.next_row += 1;
        let batch = self.batch;
        let mut winners: Vec<(usize, PendingValue)> = Vec::new();
        for (i, col, slot) in &mut self.cols {
            if !col.validity.get(row) {
                continue;
            }
            let at = *slot;
            *slot += 1;
            let value = match &col.cells {
                DynCells::I64(v) => v.get(at).map(|v| PendingValue::I64(*v)),
                DynCells::Bool(v) => v.get(at).map(|b| PendingValue::Bool(*b)),
                cells => (at < cells.len()).then_some(PendingValue::Other),
            };
            let value = value
                .ok_or_else(|| invariant(format!("column {:?} has no cell {at}", col.name)))?;
            winners.push((*i, value));
        }
        if accum.cols.is_empty() {
            return Ok(());
        }
        let stream_id = batch
            .stream_refs
            .get(row)
            .and_then(|&r| batch.stream_ids.get(r as usize))
            .ok_or_else(|| invariant(format!("row {row} has no stream")))?;
        let residuals = batch
            .residual_attrs
            .get(row)
            .ok_or_else(|| invariant(format!("row {row} has no residual list")))?;
        let DeclaredStatAccum {
            schema,
            cols,
            touched,
            epoch,
        } = accum;
        *epoch += 1;
        touched.clear();
        let residual_winners = residuals.iter().filter_map(|(name, value)| {
            let i = *schema.index.get(name.as_str())?;
            Some((
                i,
                match value {
                    AttrValue::I64(v) => PendingValue::I64(*v),
                    AttrValue::Bool(b) => PendingValue::Bool(*b),
                    _ => PendingValue::Other,
                },
            ))
        });
        for (i, value) in winners.into_iter().chain(residual_winners) {
            let Some(c) = cols.get_mut(i) else {
                continue;
            };
            if c.mention_epoch != *epoch {
                c.mention_epoch = *epoch;
                touched.push(i);
            }
            c.pending = Some(value);
        }
        for &i in touched.iter() {
            let Some(c) = cols.get_mut(i) else {
                continue;
            };
            let winner = c.pending.take();
            match (schema.cols[i].1, winner) {
                (DeclaredStatType::I64, Some(PendingValue::I64(v))) => match &mut c.i64_run {
                    Some(run) => run.observe(v),
                    None => c.i64_run = Some(Running::start(v)),
                },
                (DeclaredStatType::Bool, Some(PendingValue::Bool(b))) => match &mut c.bool_run {
                    Some(run) => run.observe(b),
                    None => c.bool_run = Some(Running::start(b)),
                },
                _ => {}
            }
        }
        for (i, value) in schema.fallbacks_for(*stream_id) {
            let Some(c) = cols.get_mut(*i) else {
                continue;
            };
            if c.mention_epoch == *epoch {
                continue;
            }
            match value {
                DeclaredStatValue::I64(v) => match &mut c.i64_run {
                    Some(run) => run.observe(*v),
                    None => c.i64_run = Some(Running::start(*v)),
                },
                DeclaredStatValue::Bool(b) => match &mut c.bool_run {
                    Some(run) => run.observe(*b),
                    None => c.bool_run = Some(Running::start(*b)),
                },
            }
        }
        Ok(())
    }
}

/// Where a range worker's closed parts go: each encodes on its own task
/// through the read gate, and the oldest lands through `finalize_part` once
/// more than `E - 1` wait, so parts land in part-index order.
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
    #[cfg(test)]
    hold: Option<Arc<EncodeHold>>,
}

impl Landing<'_> {
    /// Queue `part` behind the ones still encoding, moving its bytes to the
    /// in-flight writer term, then land the oldest parts until `E - 1` wait.
    async fn queue(&mut self, part: ClosedPart) -> Result<(), ScatterBuildError> {
        if let Some(t) = self.tracker {
            if part.on_memory {
                t.note_memory_target_flush();
            }
            t.add_writer_in_flight(part.estimate);
        }
        let task = self.spawn_encode(part.writer, part.part_index, part.estimate);
        self.pending.push_back(PendingPart {
            encoded: PendingEncode::Task(task),
            part_index: part.part_index,
            first_stream_id: part.first_stream_id,
            last_stream_id: part.last_stream_id,
            declared_accum: part.declared_accum,
            charged: part.estimate,
        });
        let waiting = self.builders.saturating_sub(1).max(1);
        while self.pending.len() > waiting {
            self.land_oldest().await?;
        }
        Ok(())
    }

    /// Encode `writer` on its own task, through the read gate, sized by the
    /// part's memory estimate.
    fn spawn_encode(
        &self,
        writer: RlogWriter,
        part_index: u32,
        size: u64,
    ) -> tokio::task::JoinHandle<Result<(Vec<u8>, WriteStats), MaintainError>> {
        let gate = self.config.read_gate.clone();
        let input_set_hash = *self.input_set_hash;
        let encode_ns = Arc::clone(&self.encode_ns);
        #[cfg(test)]
        let hold = self
            .hold
            .clone()
            .map(|h| (h.spawned.fetch_add(1, Ordering::SeqCst), h));
        tokio::spawn(
            async move {
                #[cfg(test)]
                if let Some((0, h)) = &hold
                    && let Ok(permit) = h.second_done.acquire().await
                {
                    permit.forget();
                }
                let encoded = gate
                    .run(ReadSite::Compaction, size, move || {
                        let started = std::time::Instant::now();
                        let encoded = writer
                            .finish_compacted_with_stats(1, input_set_hash.to_vec(), part_index)
                            .map_err(MaintainError::from);
                        encode_ns.fetch_add(elapsed_ns(started), Ordering::Relaxed);
                        encoded
                    })
                    .await?;
                #[cfg(test)]
                if let Some((ordinal, h)) = &hold {
                    h.finished
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(part_index);
                    if *ordinal == 1 {
                        h.second_done.add_permits(1);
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
        let charged = part.charged;
        let landed = self.land(part).await;
        if let Some(t) = self.tracker {
            t.release_writer_in_flight(charged);
        }
        let built = landed?;
        crate::claim_guard::checkpoint(
            self.config,
            self.store,
            crate::claim_guard::Checkpoint::PartBoundary,
        )
        .await?;
        let retained = built.bytes.as_ref().map_or(0, |b| b.len() as u64);
        self.parts.push(built);
        if let Some(t) = self.tracker {
            t.add_retained_part_bytes(retained);
        }
        Ok(())
    }

    async fn land(&self, part: PendingPart) -> Result<BuiltPart, MaintainError> {
        let (object, stats) = part.encoded.wait().await?;
        finalize_part(
            self.store,
            self.bucket,
            self.config,
            object,
            stats,
            part.first_stream_id,
            part.last_stream_id,
            self.input_set_hash,
            part.part_index,
            self.dry_run,
            self.retain_bytes,
            &part.declared_accum,
            Some(self.stop),
        )
        .await
    }

    async fn finish(mut self) -> Result<Vec<BuiltPart>, ScatterBuildError> {
        while !self.pending.is_empty() {
            self.land_oldest().await?;
        }
        Ok(std::mem::take(&mut self.parts))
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

/// One range worker's emission state: the batch being appended, the cutter
/// and the landing.
struct Emitter<'a> {
    builder: ColumnarBatchBuilder,
    cutter: PartCutter,
    landing: Landing<'a>,
    charges: MergeCharges<'a>,
    tracker: Option<&'a MergeMemoryTracker>,
    stats: ScatterBuildStats,
}

impl Emitter<'_> {
    /// Take the batch being appended, if it holds rows, and cut it.
    async fn take_and_push(&mut self) -> Result<(), ScatterBuildError> {
        if self.builder.is_empty() {
            return Ok(());
        }
        let started = std::time::Instant::now();
        let batch = self.builder.take()?;
        self.stats.append_ns += elapsed_ns(started);
        let heap = batch.heap_bytes() as u64;
        self.charges.add_pass_rows(heap);
        let started = std::time::Instant::now();
        let pushed = self.cutter.push(batch);
        self.stats.cut_ns += elapsed_ns(started);
        self.charges.release_pass_rows(heap);
        pushed?;
        self.stats.batches += 1;
        self.drain().await
    }

    /// Queue every part the cutter closed and charge the open one.
    async fn drain(&mut self) -> Result<(), ScatterBuildError> {
        for part in self.cutter.take_closed() {
            self.landing.queue(part).await?;
        }
        if let Some(t) = self.tracker {
            t.set_writer_bytes(self.cutter.open_estimate());
        }
        Ok(())
    }
}

/// Build the `assigned` ranges of `work`, in order, into published parts under
/// `config`, the worker's share of the build's. The cutter is seeded at the
/// first assigned range, so the parts are numbered as level 2's range worker
/// numbers them. The stop token is checked before each range and each window,
/// and by `finalize_part` before each part PUT.
async fn build_worker_ranges(
    work: &BuildWork<'_>,
    assigned: Range<usize>,
    config: &CompactorConfig,
    output: OutputSpec,
) -> Result<(Vec<BuiltPart>, ScatterBuildStats), ScatterBuildError> {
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
        blocking(move || list_entries(&readers, streams, &stream_records, w)).await?
    };
    let mut renewal = RenewalSpacing::new(lease_renewal_spacing(config, largest, largest).1);
    let order_config = ScatterOrderConfig {
        quantum_ns: w,
        max_open_heads: plan.max_open_heads,
    };
    let budget = plan.window_budget_bytes;
    let mut emit = Emitter {
        builder: ColumnarBatchBuilder::new(),
        cutter: PartCutter::new(output, config.rlog_memory_target_bytes(), cutter, first),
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
            #[cfg(test)]
            hold: plan.encode_hold.clone(),
        },
        charges: MergeCharges::new(tracker),
        tracker,
        stats: ScatterBuildStats::default(),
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
        let open = emit.cutter.range.range;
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
            emit.cutter.end_stream()?;
            emit.drain().await?;
            emit.stats.streams += 1;
            for (reader, k) in work.scratch.finish_stream(work.readers, ordinal)? {
                let readers = Arc::clone(work.readers);
                let scratch = Arc::clone(work.scratch);
                blocking(move || scratch.release(&readers, reader, k)).await?;
            }
        }
    }
    let cut = emit.cutter.range.ranges();
    if cut != assigned_count {
        return Err(invariant(format!(
            "scatter build worker cut {cut} ranges from its records, assigned {assigned_count}"
        )));
    }
    emit.cutter.finish()?;
    emit.drain().await?;
    let Emitter {
        landing,
        mut stats,
        charges,
        ..
    } = emit;
    drop(charges);
    let encode_ns = Arc::clone(&landing.encode_ns);
    let parts = landing.finish().await?;
    stats.encode_ns = encode_ns.load(Ordering::Relaxed);
    Ok((parts, stats))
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
    let mut held: Vec<Held> = Vec::new();
    loop {
        if work.stop.is_stopped() {
            return Err(work.stop.halted());
        }
        if next < pending.len() {
            let carried: u64 = held.iter().map(|h| h.heap).sum();
            let (back, after, loaded, read_ns, key_ns) = load_window(
                Arc::clone(work.readers),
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
            emit.stats.windows += 1;
            emit.stats.read_ns += read_ns;
            emit.stats.order_ns += key_ns;
            for h in loaded {
                emit.charges.decoded(0, h.heap);
                emit.stats.fragments_loaded += 1;
                emit.stats.rows += h.keys.len() as u64;
                held.push(h);
                renewal.tick(config, work.store).await?;
            }
            let holding: u64 = held.iter().map(|h| h.heap).sum();
            emit.stats.peak_held_bytes = emit.stats.peak_held_bytes.max(holding);
        }
        let bound = pending.get(next).map(|(_, e)| entry_lower_bound(e, w));
        let started = std::time::Instant::now();
        let order = order_window(&held, bound, order_config, ordinal)?;
        emit.stats.order_ns += elapsed_ns(started);
        emit.stats.absorb_order(&order.stats);
        {
            let mut sources: Vec<Option<AppendSource<'_>>> = held.iter().map(|_| None).collect();
            for (h, rows) in &order.groups {
                let started = std::time::Instant::now();
                let (Some(slot), Some(f)) = (sources.get_mut(*h), held.get(*h)) else {
                    return Err(invariant(format!("order group of fragment {h} not held")));
                };
                let src = match slot {
                    Some(src) => src,
                    None => slot.insert(AppendSource::new(&f.frag.batch)?),
                };
                emit.builder.append_row_runs(src, rows)?;
                emit.stats.append_ns += elapsed_ns(started);
                if emit.builder.num_rows() >= EMIT_BATCH_ROWS {
                    emit.take_and_push().await?;
                }
            }
        }
        for &(h, r, cut) in &order.cuts {
            if let Some(run) = held.get_mut(h).and_then(|f| f.runs.get_mut(r)) {
                run.next = cut;
            }
        }
        let charges = &mut emit.charges;
        held.retain(|h| {
            if h.done() {
                charges.release_decoded(h.heap);
                false
            } else {
                true
            }
        });
        if next >= pending.len() {
            if !held.is_empty() {
                return Err(invariant(format!(
                    "stream {ordinal} holds rows after its last window"
                )));
            }
            return Ok(());
        }
        let carried: u64 = held.iter().map(|h| h.heap).sum();
        emit.stats.peak_carried_bytes = emit.stats.peak_carried_bytes.max(carried);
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

type WorkerOutput = (Vec<BuiltPart>, ScatterBuildStats);

/// One range worker task: `worker` of `workers`. An error stops every worker
/// through the shared token and yields `None`.
async fn build_worker(
    shared: Arc<BuildShared>,
    worker: usize,
    workers: usize,
    config: CompactorConfig,
    output: OutputSpec,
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
    match build_worker_ranges(&work, assigned, &config, output).await {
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
        let done = build_worker_ranges(&work, 0..ranges.len(), worker_config, output).await;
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
    for (worker_parts, worker_stats) in done {
        stats.absorb(&worker_stats);
        parts.extend(worker_parts);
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
    Ok(ScatterBuild {
        parts,
        stats,
        scratch_releases: scratch.take_notes(),
    })
}
