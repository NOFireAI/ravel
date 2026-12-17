//! Building a [`RunLogBatch`] from row ranges of other run batches (ADR-3853,
//! run-space input amendment, task RS-L2).
//!
//! [`RunBatchBuilder`] is the run-form counterpart of
//! [`ColumnarBatchBuilder`]: the cell tier of every appended row moves
//! through a `ColumnarBatchBuilder`, and the run tier is rebuilt at the
//! destination. A constant set is identified by its content, the
//! `(name, type, value)` of each pair, values compared by bytes and `F64` by
//! bit pattern, never by a source's set id, so equal sets from different
//! sources become one destination set and equal adjacent runs join.
//! [`RunAppendSource`] holds the per-source maps, so a source set is mapped
//! once per source and batch, not once per row or run; a set appended
//! cell-form is looked up again, by its kept content hash, at each later run.

use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

use ravel_types::logstream::AttrValue;

use crate::columnar_batch::{
    AppendSource, Bitmap, ColumnarBatchBuilder, ColumnarLogBatch, DynCells, DynColumn,
    PrehashedMap, key_hash,
};
use crate::error::LogSegError;
use crate::run_batch::{RunColumn, RunLogBatch};

/// The bound on distinct non-empty constant sets in one run-form batch
/// (ADR-3853 R6). A batch of `rows` rows may hold
///
/// ```text
/// sets_for(rows) = max(sets, ceil(sets * rows / per_rows))
/// ```
///
/// non-empty sets, and `sets` flat when `per_rows` is 0. The cap scales with
/// the batch and never falls below `sets`, whatever the row count. This is
/// the one statement of the rule; [`RunBatchBuilder`] appends a run whose
/// new set would pass it cell-form instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SetCap {
    /// Distinct non-empty sets allowed per `per_rows` rows, and at least
    /// this many in any batch.
    pub sets: usize,
    /// The row count `sets` is stated for; 0 means a flat cap of `sets`.
    pub per_rows: usize,
}

impl SetCap {
    /// The starting value of ADR-3853 R6: 256 distinct sets per 8,192 rows.
    pub const DEFAULT: SetCap = SetCap {
        sets: 256,
        per_rows: 8_192,
    };

    /// Distinct non-empty sets a batch of `rows` rows may hold:
    /// `max(sets, ceil(sets * rows / per_rows))`, or `sets` when `per_rows`
    /// is 0. Saturates at `usize::MAX`.
    pub fn sets_for(&self, rows: usize) -> usize {
        if self.per_rows == 0 {
            return self.sets;
        }
        let scaled = (self.sets as u128 * rows as u128).div_ceil(self.per_rows as u128);
        self.sets.max(usize::try_from(scaled).unwrap_or(usize::MAX))
    }
}

impl Default for SetCap {
    fn default() -> Self {
        Self::DEFAULT
    }
}

const UNMAPPED: u32 = u32::MAX;

static NEXT_BUILDER_ID: AtomicU64 = AtomicU64::new(1);

/// What a source set maps to in the destination batch being built.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mapped {
    Unmapped,
    /// A destination set id.
    Set(u32),
    /// Appended cell-form: index into [`RunAppendSource::fallback`].
    Fallback(u32),
}

/// A source set appended cell-form.
#[derive(Clone, Debug)]
struct FallbackSet {
    /// The set's [`content_hash`].
    hash: u64,
    /// `(cell-form column, entry)` of each pair, in the builder's
    /// cell-form value store.
    cells: Vec<(u32, u32)>,
}

/// A [`RunLogBatch`] prepared for [`RunBatchBuilder`] appends: its cell tier
/// as an [`AppendSource`], and the maps from its run columns, value entries
/// and sets to the destination's, filled lazily, so each is resolved once per
/// source and built batch; a set mapped cell-form is checked again at each
/// later run of it. The maps belong to one builder and one built
/// batch; appending to another builder, or after [`RunBatchBuilder::take`],
/// starts them afresh.
#[derive(Debug)]
pub struct RunAppendSource<'a> {
    batch: &'a RunLogBatch,
    cells: AppendSource<'a>,
    /// The builder id and batch epoch the maps below hold for.
    mapped_for: (u64, u64),
    /// Source run column to destination run column, or [`UNMAPPED`].
    columns: Vec<u32>,
    /// Per source run column, source entry to destination entry, or
    /// [`UNMAPPED`]; empty until the column is first used.
    entries: Vec<Vec<u32>>,
    sets: Vec<Mapped>,
    fallback: Vec<FallbackSet>,
}

impl<'a> RunAppendSource<'a> {
    /// Prepares `batch`; refused as [`AppendSource::new`] refuses its cell
    /// tier.
    pub fn new(batch: &'a RunLogBatch) -> Result<Self, LogSegError> {
        Ok(RunAppendSource {
            batch,
            cells: AppendSource::new(batch.cells())?,
            mapped_for: (0, 0),
            columns: Vec::new(),
            entries: Vec::new(),
            sets: Vec::new(),
            fallback: Vec::new(),
        })
    }

    /// The prepared batch.
    pub fn batch(&self) -> &'a RunLogBatch {
        self.batch
    }

    /// The prepared batch's row count.
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    fn sync(&mut self, builder: u64, epoch: u64) {
        if self.mapped_for == (builder, epoch) {
            return;
        }
        let columns = self.batch.run_columns().len();
        self.mapped_for = (builder, epoch);
        self.columns.clear();
        self.columns.resize(columns, UNMAPPED);
        self.entries.clear();
        self.entries.resize(columns, Vec::new());
        self.sets.clear();
        self.sets.resize(self.batch.num_sets(), Mapped::Unmapped);
        self.fallback.clear();
    }

    fn entry_slot(&mut self, c: usize) -> &mut Vec<u32> {
        let entries = &mut self.entries[c];
        if entries.is_empty() {
            entries.resize(self.batch.run_columns()[c].values().len(), UNMAPPED);
        }
        entries
    }
}

/// One destination run column and its value index.
#[derive(Debug)]
struct DestColumn {
    name: String,
    values: DynCells,
    /// [`value_hash`] to the entries of that hash. The hash is the map hash:
    /// entries of one hash are told apart by [`same_value`].
    index: PrehashedMap<Vec<u32>>,
}

/// The values of cell-form sets for one `(name, type)`, kept apart from the
/// run tables until [`RunBatchBuilder::take`] merges them into the cell tier.
#[derive(Debug)]
struct CellFormColumn {
    name: String,
    values: DynCells,
}

/// Builds a [`RunLogBatch`] from rows of any number of source run batches,
/// moved in the order given, as [`ColumnarBatchBuilder`] does for
/// [`ColumnarLogBatch`]: [`Self::append_rows`] moves one row range,
/// [`Self::append_row_runs`] a list of them.
///
/// The built batch's [`RunLogBatch::to_columnar`] carries, row for row, the
/// cells `ColumnarBatchBuilder` gives for the same appends of the sources'
/// `to_columnar` batches. Its cell tier is what `ColumnarBatchBuilder` builds
/// from the sources' cell tiers, plus the cells of runs appended cell-form.
/// Its run tier:
///
/// - interns each source run column by `(name, type)` and each value entry
///   by content (bytes for `Str` and `Bytes`, the nested original too for a
///   nested `Bytes` value, the bit pattern for `F64`), so destination tables
///   hold distinct values;
/// - maps a source set to the destination set of equal content, compared
///   first against the set of the last run appended and only then by a
///   content hash, adding the set when no equal one exists;
/// - joins a run to the last one when both carry the same destination set,
///   whichever source each came from;
/// - holds at most [`SetCap::sets_for`] of the rows held distinct non-empty
///   sets. The cap is tested before a new set's columns and values are
///   interned: a source set whose content is not already a destination set
///   once that many exist is appended cell-form, as cells of its run's rows,
///   and adds nothing to the run tables. Each later run of that source set
///   looks its content up again, and is run-form once the content is a
///   destination set or the cap for the grown batch admits a new set. A set
///   whose content is already a destination set stays run-form past the
///   cap;
/// - lists only run columns some set names, in `(name, type)` order, each
///   holding only values some set references.
///
/// A cell-tier column that receives cell-form run values loses its
/// dictionary. Appends refuse what [`ColumnarBatchBuilder::append_row_runs`]
/// refuses, and a batch past `u32::MAX` rows. A failure in the run tier
/// leaves the builder refusing every later append and [`Self::take`]; a
/// column whose cell-form run values pass its byte limit is refused at
/// [`Self::take`].
#[derive(Debug)]
pub struct RunBatchBuilder {
    id: u64,
    epoch: u64,
    cap: SetCap,
    cells: ColumnarBatchBuilder,
    columns: Vec<DestColumn>,
    /// Name to `(type, destination run column)`.
    column_of: HashMap<String, Vec<(u8, u32)>>,
    /// Each set's pairs, ascending by destination run column.
    set_pairs: Vec<(u32, u32)>,
    set_ends: Vec<u32>,
    /// [`content_hash`] to the sets of that hash. The hash is the map hash:
    /// sets of one hash are told apart by [`Self::same_content`].
    set_index: PrehashedMap<Vec<u32>>,
    run_sets: Vec<u32>,
    run_ends: Vec<u32>,
    cell_form: Vec<CellFormColumn>,
    /// Name to `(type, cell-form column)`.
    cell_form_of: HashMap<String, Vec<(u8, u32)>>,
    /// `(first row, end row, cell-form column, entry)` of each cell-form run
    /// value.
    fallback: Vec<(u32, u32, u32, u32)>,
    poisoned: bool,
}

impl Default for RunBatchBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl RunBatchBuilder {
    /// A builder holding zero rows, with [`SetCap::DEFAULT`].
    pub fn new() -> Self {
        Self::with_set_cap(SetCap::DEFAULT)
    }

    /// A builder holding zero rows, with distinct sets bounded by `cap`.
    pub fn with_set_cap(cap: SetCap) -> Self {
        RunBatchBuilder {
            id: NEXT_BUILDER_ID.fetch_add(1, Ordering::Relaxed),
            epoch: 0,
            cap,
            cells: ColumnarBatchBuilder::new(),
            columns: Vec::new(),
            column_of: HashMap::new(),
            set_pairs: Vec::new(),
            set_ends: vec![0],
            set_index: PrehashedMap::default(),
            run_sets: Vec::new(),
            run_ends: Vec::new(),
            cell_form: Vec::new(),
            cell_form_of: HashMap::new(),
            fallback: Vec::new(),
            poisoned: false,
        }
    }

    /// The set cap.
    pub fn set_cap(&self) -> SetCap {
        self.cap
    }

    /// Rows appended so far.
    pub fn num_rows(&self) -> usize {
        self.cells.num_rows()
    }

    /// Whether no row has been appended.
    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }

    /// Destination sets so far, the empty set 0 included.
    pub fn num_sets(&self) -> usize {
        self.set_ends.len()
    }

    /// Appends rows `rows` of `src`, in order.
    pub fn append_rows(
        &mut self,
        src: &mut RunAppendSource<'_>,
        rows: Range<usize>,
    ) -> Result<(), LogSegError> {
        self.append_row_runs(src, std::slice::from_ref(&rows))
    }

    /// Appends rows `runs[0]`, then `runs[1]`, and so on, of `src`. Runs may
    /// be single rows, in any order, and may repeat rows.
    pub fn append_row_runs(
        &mut self,
        src: &mut RunAppendSource<'_>,
        runs: &[Range<usize>],
    ) -> Result<(), LogSegError> {
        if self.poisoned {
            return Err(poisoned());
        }
        let n = src.num_rows();
        let mut added = 0usize;
        for r in runs {
            if r.start > r.end || r.end > n {
                return Err(LogSegError::LimitExceeded(format!(
                    "rows {r:?} of a source of {n} rows"
                )));
            }
            added += r.len();
        }
        let base = self.cells.num_rows();
        base.checked_add(added)
            .filter(|t| u32::try_from(*t).is_ok())
            .ok_or_else(|| LogSegError::LimitExceeded("batch rows past u32::MAX".into()))?;
        if added == 0 {
            return Ok(());
        }
        src.sync(self.id, self.epoch);
        self.cells.append_row_runs(&src.cells, runs)?;

        self.poisoned = true;
        let ends = src.batch.run_ends();
        let sets = src.batch.run_sets();
        let mut at = base;
        for r in runs {
            let mut k = ends.partition_point(|&e| e as usize <= r.start);
            let mut row = r.start;
            while row < r.end {
                let end = (ends[k] as usize).min(r.end);
                let dest_end = at + (end - row);
                match self.map_set(src, sets[k] as usize, dest_end)? {
                    Mapped::Set(d) => self.push_run(dest_end, d),
                    Mapped::Fallback(f) => {
                        self.push_run(dest_end, 0);
                        for &(c, e) in &src.fallback[f as usize].cells {
                            self.fallback.push((at as u32, dest_end as u32, c, e));
                        }
                    }
                    Mapped::Unmapped => return Err(unmapped()),
                }
                at = dest_end;
                row = end;
                k += 1;
            }
        }
        self.poisoned = false;
        Ok(())
    }

    /// The built batch, leaving this builder empty. Refused, and the
    /// builder left refusing, after a failed append; refused too when a
    /// column's cell-form run values pass its byte limit, or the batch fails
    /// [`RunLogBatch::new`]. A refused take has already moved the rows out,
    /// so it too leaves the builder refusing every later append and take.
    pub fn take(&mut self) -> Result<RunLogBatch, LogSegError> {
        if self.poisoned {
            return Err(poisoned());
        }
        self.poisoned = true;
        let cells = self.cells.take()?;
        let columns = std::mem::take(&mut self.columns);
        let mut set_pairs = std::mem::take(&mut self.set_pairs);
        let set_ends = std::mem::replace(&mut self.set_ends, vec![0]);
        let run_sets = std::mem::take(&mut self.run_sets);
        let run_ends = std::mem::take(&mut self.run_ends);
        let cell_form = std::mem::take(&mut self.cell_form);
        let fallback = std::mem::take(&mut self.fallback);
        self.column_of.clear();
        self.cell_form_of.clear();
        self.set_index.clear();
        self.epoch += 1;

        let cells = merge_fallback(cells, &cell_form, &fallback)?;

        let mut used = vec![false; columns.len()];
        for &(c, _) in &set_pairs {
            used[c as usize] = true;
        }
        let mut order: Vec<usize> = (0..columns.len()).filter(|&c| used[c]).collect();
        order.sort_by(|&a, &b| dest_key(&columns[a]).cmp(&dest_key(&columns[b])));
        let mut remap = vec![UNMAPPED; columns.len()];
        for (to, &from) in order.iter().enumerate() {
            remap[from] = to as u32;
        }
        for p in &mut set_pairs {
            p.0 = remap[p.0 as usize];
        }
        let mut start = 0;
        for &end in &set_ends {
            set_pairs[start..end as usize].sort_unstable();
            start = end as usize;
        }
        let mut columns: Vec<Option<DestColumn>> = columns.into_iter().map(Some).collect();
        let run_columns = order
            .iter()
            .filter_map(|&c| columns[c].take())
            .map(|c| RunColumn::new(c.name, c.values))
            .collect();
        let batch = RunLogBatch::new(cells, run_columns, set_pairs, set_ends, run_sets, run_ends)?;
        self.poisoned = false;
        Ok(batch)
    }

    /// The built batch; see [`Self::take`].
    pub fn finish(mut self) -> Result<RunLogBatch, LogSegError> {
        self.take()
    }

    fn push_run(&mut self, end: usize, set: u32) {
        let end = end as u32;
        match (self.run_sets.last(), self.run_ends.last_mut()) {
            (Some(&last), Some(e)) if last == set => *e = end,
            _ => {
                self.run_sets.push(set);
                self.run_ends.push(end);
            }
        }
    }

    /// The destination of source set `s` for a run ending at row `rows`:
    /// the empty set for an empty one, the last run's set when equal, else
    /// the equal set found by content hash, else a new set while the cap for
    /// `rows` rows allows, else cell-form. A run-form mapping is kept for
    /// the batch; a cell-form one is looked up again at the next run, with
    /// no table writes until the set is admitted.
    fn map_set(
        &mut self,
        src: &mut RunAppendSource<'_>,
        s: usize,
        rows: usize,
    ) -> Result<Mapped, LogSegError> {
        let cached = src.sets[s];
        let hash = match cached {
            Mapped::Set(_) => return Ok(cached),
            Mapped::Fallback(f) => src.fallback[f as usize].hash,
            Mapped::Unmapped => {
                if src.batch.set(s).is_empty() {
                    src.sets[s] = Mapped::Set(0);
                    return Ok(Mapped::Set(0));
                }
                if let Some(d) = self.match_last_set(src, s) {
                    src.sets[s] = Mapped::Set(d);
                    return Ok(Mapped::Set(d));
                }
                content_hash(src.batch, s)
            }
        };
        let mapped = if let Some(d) = self.find_set(src, s, hash) {
            Mapped::Set(d)
        } else if self.set_ends.len() - 1 < self.cap.sets_for(rows) {
            let pairs = self.resolve_pairs(src, s)?;
            Mapped::Set(self.add_set(pairs, hash)?)
        } else if let Mapped::Fallback(_) = cached {
            cached
        } else {
            let f = u32::try_from(src.fallback.len()).map_err(|_| {
                LogSegError::LimitExceeded("more than u32::MAX cell-form sets".into())
            })?;
            let cells = self.cell_form_cells(src, s)?;
            src.fallback.push(FallbackSet { hash, cells });
            Mapped::Fallback(f)
        };
        src.sets[s] = mapped;
        Ok(mapped)
    }

    /// The last run's set when source set `s` has its content.
    fn match_last_set(&self, src: &mut RunAppendSource<'_>, s: usize) -> Option<u32> {
        let &last = self.run_sets.last()?;
        (last != 0 && self.same_content(src, s, last)).then_some(last)
    }

    /// The destination set with source set `s`'s content, `hash` being its
    /// [`content_hash`], found without interning anything.
    fn find_set(&self, src: &mut RunAppendSource<'_>, s: usize, hash: u64) -> Option<u32> {
        self.set_index
            .get(&hash)?
            .iter()
            .copied()
            .find(|&d| self.same_content(src, s, d))
    }

    /// Whether destination set `d` has source set `s`'s content, comparing
    /// values directly; records the entry maps it proves on a match.
    fn same_content(&self, src: &mut RunAppendSource<'_>, s: usize, d: u32) -> bool {
        let held = set_of(&self.set_pairs, &self.set_ends, d as usize);
        let pairs = src.batch.set(s);
        if held.len() != pairs.len() {
            return false;
        }
        let mut proven = Vec::with_capacity(pairs.len());
        for &(c, e) in pairs {
            let Some(dc) = self.lookup_column(src, c as usize) else {
                return false;
            };
            let Ok(i) = held.binary_search_by_key(&dc, |p| p.0) else {
                return false;
            };
            let de = held[i].1;
            let values = src.batch.run_columns()[c as usize].values();
            if !same_value(
                values,
                e as usize,
                &self.columns[dc as usize].values,
                de as usize,
            ) {
                return false;
            }
            proven.push((c as usize, e as usize, de));
        }
        for (c, e, de) in proven {
            src.entry_slot(c)[e] = de;
        }
        true
    }

    /// Source set `s`'s values copied into the cell-form store, one
    /// `(cell-form column, entry)` per pair.
    fn cell_form_cells(
        &mut self,
        src: &RunAppendSource<'_>,
        s: usize,
    ) -> Result<Vec<(u32, u32)>, LogSegError> {
        let batch = src.batch;
        let mut cells = Vec::with_capacity(batch.set(s).len());
        for &(c, e) in batch.set(s) {
            let column = &batch.run_columns()[c as usize];
            let ft = column.field_type();
            let held = self
                .cell_form_of
                .get(column.name())
                .and_then(|v| v.iter().find(|(t, _)| *t == ft.to_u8()))
                .map(|&(_, fc)| fc);
            let fc = match held {
                Some(fc) => fc,
                None => {
                    let fc = u32::try_from(self.cell_form.len()).map_err(|_| {
                        LogSegError::LimitExceeded("more than u32::MAX cell-form columns".into())
                    })?;
                    self.cell_form.push(CellFormColumn {
                        name: column.name().to_string(),
                        values: DynCells::new(ft),
                    });
                    self.cell_form_of
                        .entry(column.name().to_string())
                        .or_default()
                        .push((ft.to_u8(), fc));
                    fc
                }
            };
            let values = &mut self.cell_form[fc as usize].values;
            let fe = u32::try_from(values.len()).map_err(|_| {
                LogSegError::LimitExceeded("more than u32::MAX cell-form values".into())
            })?;
            values.push_from(column.values(), e as usize)?;
            cells.push((fc, fe));
        }
        Ok(cells)
    }

    /// The destination run column of source run column `c`, without adding
    /// one.
    fn lookup_column(&self, src: &mut RunAppendSource<'_>, c: usize) -> Option<u32> {
        if src.columns[c] != UNMAPPED {
            return Some(src.columns[c]);
        }
        let column = &src.batch.run_columns()[c];
        let ft = column.field_type().to_u8();
        let (_, dc) = *self
            .column_of
            .get(column.name())?
            .iter()
            .find(|(t, _)| *t == ft)?;
        src.columns[c] = dc;
        Some(dc)
    }

    fn intern_column(
        &mut self,
        src: &mut RunAppendSource<'_>,
        c: usize,
    ) -> Result<u32, LogSegError> {
        if let Some(dc) = self.lookup_column(src, c) {
            return Ok(dc);
        }
        let column = &src.batch.run_columns()[c];
        let dc = u32::try_from(self.columns.len())
            .map_err(|_| LogSegError::LimitExceeded("more than u32::MAX run columns".into()))?;
        self.columns.push(DestColumn {
            name: column.name().to_string(),
            values: DynCells::new(column.field_type()),
            index: PrehashedMap::default(),
        });
        self.column_of
            .entry(column.name().to_string())
            .or_default()
            .push((column.field_type().to_u8(), dc));
        src.columns[c] = dc;
        Ok(dc)
    }

    fn intern_entry(
        &mut self,
        src: &mut RunAppendSource<'_>,
        c: usize,
        dc: u32,
        e: usize,
    ) -> Result<u32, LogSegError> {
        let held = src.entry_slot(c)[e];
        if held != UNMAPPED {
            return Ok(held);
        }
        let values = src.batch.run_columns()[c].values();
        let dest = &mut self.columns[dc as usize];
        let hash = value_hash(values, e);
        let found = dest.index.get(&hash).and_then(|candidates| {
            candidates
                .iter()
                .copied()
                .find(|&de| same_value(values, e, &dest.values, de as usize))
        });
        let de = match found {
            Some(de) => de,
            None => {
                let de = u32::try_from(dest.values.len()).map_err(|_| {
                    LogSegError::LimitExceeded("more than u32::MAX run values".into())
                })?;
                dest.values.push_from(values, e)?;
                dest.index.entry(hash).or_default().push(de);
                de
            }
        };
        src.entry_slot(c)[e] = de;
        Ok(de)
    }

    /// Source set `s` as destination pairs, ascending by run column,
    /// interning its columns and values.
    fn resolve_pairs(
        &mut self,
        src: &mut RunAppendSource<'_>,
        s: usize,
    ) -> Result<Vec<(u32, u32)>, LogSegError> {
        let batch = src.batch;
        let mut pairs = Vec::with_capacity(batch.set(s).len());
        for &(c, e) in batch.set(s) {
            let dc = self.intern_column(src, c as usize)?;
            let de = self.intern_entry(src, c as usize, dc, e as usize)?;
            pairs.push((dc, de));
        }
        pairs.sort_unstable();
        Ok(pairs)
    }

    /// Adds a set of `pairs`, `hash` being its [`content_hash`].
    fn add_set(&mut self, pairs: Vec<(u32, u32)>, hash: u64) -> Result<u32, LogSegError> {
        let d = u32::try_from(self.set_ends.len())
            .map_err(|_| LogSegError::LimitExceeded("more than u32::MAX sets".into()))?;
        self.set_pairs.extend_from_slice(&pairs);
        let end = u32::try_from(self.set_pairs.len())
            .map_err(|_| LogSegError::LimitExceeded("more than u32::MAX set pairs".into()))?;
        self.set_ends.push(end);
        self.set_index.entry(hash).or_default().push(d);
        Ok(d)
    }
}

fn set_of<'p>(pairs: &'p [(u32, u32)], ends: &[u32], s: usize) -> &'p [(u32, u32)] {
    let start = if s == 0 { 0 } else { ends[s - 1] as usize };
    &pairs[start..ends[s] as usize]
}

fn dest_key(c: &DestColumn) -> (&str, u8) {
    (c.name.as_str(), c.values.field_type().to_u8())
}

/// `cells` with each cell-form run value of `fallback` placed on its rows,
/// in the cell-tier column of its `(name, type)`, added at the end when
/// missing. A column that receives one loses its dictionary.
fn merge_fallback(
    mut cells: ColumnarLogBatch,
    columns: &[CellFormColumn],
    fallback: &[(u32, u32, u32, u32)],
) -> Result<ColumnarLogBatch, LogSegError> {
    let mut by_column: BTreeMap<u32, Vec<(usize, usize, usize)>> = BTreeMap::new();
    for &(start, end, c, e) in fallback {
        by_column
            .entry(c)
            .or_default()
            .push((start as usize, end as usize, e as usize));
    }
    let n = cells.num_rows;
    for (c, spans) in by_column {
        let run = &columns[c as usize];
        let ft = run.values.field_type();
        let at = cells
            .dyn_columns
            .iter()
            .position(|d| d.name == run.name && d.field_type == ft);
        let merged = {
            let old = at.map(|i| &cells.dyn_columns[i]);
            let mut out = DynCells::new(ft);
            let mut validity = Bitmap::with_capacity(n);
            let mut slot = 0usize;
            let mut copy_old = |rows: Range<usize>,
                                out: &mut DynCells,
                                validity: &mut Bitmap|
             -> Result<(), LogSegError> {
                for row in rows {
                    match old {
                        Some(o) if o.validity.get(row) => {
                            out.push_from(&o.cells, slot)?;
                            slot += 1;
                            validity.push(true);
                        }
                        _ => validity.push(false),
                    }
                }
                Ok(())
            };
            let mut row = 0;
            for (start, end, e) in spans {
                copy_old(row..start, &mut out, &mut validity)?;
                for _ in start..end {
                    out.push_from(&run.values, e)?;
                    validity.push(true);
                }
                row = end;
            }
            copy_old(row..n, &mut out, &mut validity)?;
            DynColumn {
                name: run.name.clone(),
                field_type: ft,
                cells: out,
                validity,
            }
        };
        let has_dicts = !cells.dyn_col_dicts.is_empty();
        match at {
            Some(i) => {
                cells.dyn_columns[i] = merged;
                if has_dicts {
                    cells.dyn_col_dicts[i] = None;
                }
            }
            None => {
                cells.dyn_columns.push(merged);
                if has_dicts {
                    cells.dyn_col_dicts.push(None);
                }
            }
        }
    }
    if cells.dyn_col_dicts.iter().all(Option::is_none) {
        cells.dyn_col_dicts.clear();
    }
    Ok(cells)
}

/// Whether cell `i` of `a` and cell `j` of `b` hold the same value: equal
/// bytes for `Str`, equal bytes and equal nested original (or neither) for
/// `Bytes`, equal bit patterns for `F64`.
fn same_value(a: &DynCells, i: usize, b: &DynCells, j: usize) -> bool {
    match (a, b) {
        (DynCells::Str(x), DynCells::Str(y)) => x.get(i) == y.get(j),
        (DynCells::Bytes(x), DynCells::Bytes(y)) => {
            x.values.get(i) == y.values.get(j)
                && match (x.nested_at(i), y.nested_at(j)) {
                    (None, None) => true,
                    (Some(p), Some(q)) => attr_bits_eq(p, q),
                    _ => false,
                }
        }
        (DynCells::I64(x), DynCells::I64(y)) => x[i] == y[j],
        (DynCells::F64(x), DynCells::F64(y)) => x[i].to_bits() == y[j].to_bits(),
        (DynCells::Bool(x), DynCells::Bool(y)) => x[i] == y[j],
        _ => false,
    }
}

/// Structural equality with floats compared by bit pattern.
fn attr_bits_eq(a: &AttrValue, b: &AttrValue) -> bool {
    match (a, b) {
        (AttrValue::F64(x), AttrValue::F64(y)) => x.to_bits() == y.to_bits(),
        (AttrValue::List(x), AttrValue::List(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| attr_bits_eq(p, q))
        }
        (AttrValue::Map(x), AttrValue::Map(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y)
                    .all(|((kp, p), (kq, q))| kp == kq && attr_bits_eq(p, q))
        }
        _ => a == b,
    }
}

/// Cell `i` of a column as a hash input: equal input for every two cells
/// [`same_value`] calls equal.
struct CellKey<'a>(&'a DynCells, usize);

impl Hash for CellKey<'_> {
    fn hash<H: Hasher>(&self, h: &mut H) {
        let i = self.1;
        match self.0 {
            DynCells::Str(v) => v.get(i).hash(h),
            DynCells::Bytes(b) => {
                b.nested_at(i).is_some().hash(h);
                b.values.get(i).hash(h);
            }
            DynCells::I64(v) => v[i].hash(h),
            DynCells::F64(v) => v[i].to_bits().hash(h),
            DynCells::Bool(v) => v[i].hash(h),
        }
    }
}

#[cfg(test)]
thread_local! {
    /// The value every [`value_hash`] and [`content_hash`] on this thread
    /// returns while set, so a test puts distinct values in one bucket.
    static FORCED_HASH: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// A hash equal for every two cells [`same_value`] calls equal: one
/// [`key_hash`] of the cell, the tenant-keyed SipHash (#3228).
fn value_hash(cells: &DynCells, i: usize) -> u64 {
    #[cfg(test)]
    if let Some(forced) = FORCED_HASH.get() {
        return forced;
    }
    key_hash(CellKey(cells, i))
}

/// A hash of source set `s`'s content, equal for every two sets whose pairs
/// match by `(name, type)` and [`same_value`], in any pair order: the
/// wrapping sum of one [`key_hash`] per pair.
fn content_hash(batch: &RunLogBatch, s: usize) -> u64 {
    #[cfg(test)]
    if let Some(forced) = FORCED_HASH.get() {
        return forced;
    }
    let mut sum = 0u64;
    for &(c, e) in batch.set(s) {
        let column = &batch.run_columns()[c as usize];
        let pair = key_hash((
            column.name(),
            column.field_type().to_u8(),
            CellKey(column.values(), e as usize),
        ));
        sum = sum.wrapping_add(pair);
    }
    sum
}

fn poisoned() -> LogSegError {
    LogSegError::LimitExceeded(
        "an earlier append or take failed partway, so the builder holds an incomplete row set"
            .into(),
    )
}

fn unmapped() -> LogSegError {
    LogSegError::MalformedColumnarBatch("a source set was left unmapped".into())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_types::logstream::LogStreamId;

    use super::*;
    use crate::record::{FieldType, LogRecord, canonical_value_bytes};
    use crate::run_batch::RunColumn;

    /// `n` rows of one stream, no attributes, as one run of the empty set.
    fn source(n: usize) -> RunLogBatch {
        let records: Vec<LogRecord> = (0..n as i64)
            .map(|ts_ns| LogRecord {
                stream_id: LogStreamId([0; 16]),
                stream_attrs: vec![0],
                ts_ns,
                observed_ts_ns: ts_ns,
                severity_num: 0,
                severity_text: "INFO".into(),
                body: format!("b{ts_ns}"),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .collect();
        RunLogBatch::new(
            ColumnarLogBatch::from_records(&records),
            Vec::new(),
            Vec::new(),
            vec![0],
            vec![0],
            vec![n as u32],
        )
        .expect("source")
    }

    fn assert_poisoned<T: std::fmt::Debug>(result: Result<T, LogSegError>, what: &str) {
        match result {
            Err(LogSegError::LimitExceeded(msg)) => {
                assert!(msg.contains("failed partway"), "{what}: {msg}")
            }
            other => panic!("{what} after a failed take: {other:?}"),
        }
    }

    /// A take that fails after moving the rows out, here at
    /// [`RunLogBatch::new`] over a run naming a set that does not exist,
    /// leaves the builder refusing the next take and the next append instead
    /// of returning a batch without the appended rows.
    #[test]
    fn a_failed_take_refuses_every_later_take_and_append() {
        let src_batch = source(3);
        let mut src = RunAppendSource::new(&src_batch).expect("source");
        let mut b = RunBatchBuilder::new();
        b.append_rows(&mut src, 0..3).expect("append");
        assert_eq!(b.run_sets.len(), 1, "one run");
        b.run_sets[0] = 99;

        match b.take() {
            Err(LogSegError::MalformedColumnarBatch(msg)) => {
                assert!(msg.contains("99"), "the refusal names the set: {msg}")
            }
            other => panic!("take over a run of set 99: {other:?}"),
        }
        assert_poisoned(b.take(), "take");
        assert_poisoned(b.append_rows(&mut src, 0..1), "append");
        assert_poisoned(b.take(), "take after the refused append");
    }

    /// `values.len()` rows, row `i` a run of its own whose set is the one
    /// pair `(name, values[i])`.
    fn one_value_runs(name: &str, ft: FieldType, values: &[AttrValue]) -> RunLogBatch {
        let n = values.len() as u32;
        RunLogBatch::new(
            source(values.len()).cells().clone(),
            vec![RunColumn::new(
                name.into(),
                DynCells::from_values(ft, values).expect("values"),
            )],
            (0..n).map(|e| (0, e)).collect(),
            (0..=n).collect(),
            (1..=n).collect(),
            (1..=n).collect(),
        )
        .expect("source")
    }

    /// Restores unforced hashing when a test ends, on a panic too.
    struct ForcedHash;

    impl ForcedHash {
        fn set(hash: u64) -> Self {
            FORCED_HASH.set(Some(hash));
            ForcedHash
        }
    }

    impl Drop for ForcedHash {
        fn drop(&mut self) {
            FORCED_HASH.set(None);
        }
    }

    /// With every value hash and every content hash forced to one number,
    /// distinct values stay distinct table entries and distinct sets stay
    /// distinct destination sets, and equal ones from a second source still
    /// join them: the hash only picks the bucket, [`same_value`] and
    /// [`RunBatchBuilder::same_content`] decide.
    #[test]
    fn values_and_sets_forced_into_one_hash_bucket_stay_distinct() {
        let list = AttrValue::List(vec![AttrValue::I64(1)]);
        let list_bytes = AttrValue::Bytes(canonical_value_bytes(&list));
        let cases: Vec<(FieldType, Vec<AttrValue>)> = vec![
            (
                FieldType::Str,
                vec![
                    AttrValue::Str("a".into()),
                    AttrValue::Str("b".into()),
                    AttrValue::Str(String::new()),
                ],
            ),
            (
                FieldType::I64,
                vec![AttrValue::I64(1), AttrValue::I64(2), AttrValue::I64(-1)],
            ),
            (
                FieldType::F64,
                vec![
                    AttrValue::F64(0.0),
                    AttrValue::F64(-0.0),
                    AttrValue::F64(f64::NAN),
                ],
            ),
            (
                FieldType::Bool,
                vec![AttrValue::Bool(false), AttrValue::Bool(true)],
            ),
            // Equal bytes, one with a nested original: two values.
            (FieldType::Bytes, vec![list, list_bytes]),
        ];
        let _forced = ForcedHash::set(7);
        for (ft, values) in cases {
            let n = values.len();
            let reversed: Vec<AttrValue> = values.iter().rev().cloned().collect();
            let first = one_value_runs("k", ft, &values);
            let second = one_value_runs("k", ft, &reversed);
            let mut b = RunBatchBuilder::new();
            for batch in [&first, &second] {
                let mut src = RunAppendSource::new(batch).expect("source");
                b.append_rows(&mut src, 0..n).expect("append");
            }

            assert_eq!(b.num_sets(), n + 1, "{ft:?}: the empty set and {n} more");
            assert_eq!(b.columns.len(), 1, "{ft:?}");
            assert_eq!(b.columns[0].values.len(), n, "{ft:?}: {n} table entries");
            // The collision happened: one bucket holds every value, and one
            // every set.
            assert_eq!(
                b.columns[0].index.get(&7).map(Vec::len),
                Some(n),
                "{ft:?}: value bucket"
            );
            assert_eq!(b.columns[0].index.len(), 1, "{ft:?}");
            assert_eq!(
                b.set_index.get(&7).map(Vec::len),
                Some(n),
                "{ft:?}: set bucket"
            );
            assert_eq!(b.set_index.len(), 1, "{ft:?}");

            let built = b.take().expect("take");
            // The second source's first run carries the first source's last
            // value, so those two runs join.
            assert_eq!(built.num_runs(), 2 * n - 1, "{ft:?}");
            let cells = built.to_columnar().expect("to_columnar");
            assert_eq!(cells.dyn_columns.len(), 1, "{ft:?}");
            let got: Vec<AttrValue> = (0..2 * n)
                .map(|slot| cells.dyn_columns[0].cells.value(slot).expect("value"))
                .collect();
            let want: Vec<&AttrValue> = values.iter().chain(&reversed).collect();
            assert_eq!(got.len(), want.len(), "{ft:?}");
            for (row, (g, w)) in got.iter().zip(want).enumerate() {
                assert!(attr_bits_eq(g, w), "{ft:?} row {row}: {g:?} is not {w:?}");
            }
        }
    }

    /// The index maps are keyed by the tenant-keyed [`key_hash`] of the value
    /// and of the set's one pair, and hash that key to itself: one keyed
    /// SipHash per lookup, none with fixed keys.
    #[test]
    fn index_maps_pass_the_keyed_hash_through() {
        use std::hash::BuildHasher;

        let src_batch = one_value_runs("k", FieldType::Str, &[AttrValue::Str("a".into())]);
        let mut src = RunAppendSource::new(&src_batch).expect("source");
        let mut b = RunBatchBuilder::new();
        b.append_rows(&mut src, 0..1).expect("append");

        let value = key_hash(b"a".as_slice());
        let set = key_hash(("k", FieldType::Str.to_u8(), b"a".as_slice()));
        assert_eq!(value_hash(src_batch.run_columns()[0].values(), 0), value);
        assert_eq!(content_hash(&src_batch, 1), set);
        let index = &b.columns[0].index;
        assert_eq!(index.keys().copied().collect::<Vec<_>>(), [value]);
        assert_eq!(b.set_index.keys().copied().collect::<Vec<_>>(), [set]);
        assert_eq!(index.hasher().hash_one(value), value);
        assert_eq!(b.set_index.hasher().hash_one(set), set);
    }
}
