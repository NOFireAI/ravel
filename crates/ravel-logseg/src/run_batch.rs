//! Run-form log batches for run-space compaction (ADR-3853, issue #3853).
//!
//! A [`RunLogBatch`] is a [`ColumnarLogBatch`] (the cell tier) plus a run
//! tier: rows are split into runs, each run names one constant set, and a
//! constant set lists `(run column, value entry)` pairs that hold on every
//! row of the run. A dynamic attribute constant over a run of rows is then
//! carried once per run instead of once per row.
//!
//! The meaning of a run batch is [`RunLogBatch::to_columnar`]: a row in run
//! `k` carries cell `(name, type)` = `values[entry]` for each pair of the
//! run's set, plus its cell-tier cells. A `(name, type)` is never listed in
//! a row's set and present in that row's cell tier at once; the same name
//! with another type in the other tier is a separate occurrence, as it is
//! within the cell tier. Non-canonical input is legal: equal adjacent runs,
//! duplicate table values, and table entries or sets nothing references.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;

use ravel_types::logstream::LogStreamId;

use crate::columnar_batch::{
    Bitmap, ColumnarLogBatch, DynCells, DynColumn, StrColumnDict, VarBytes,
};
use crate::error::LogSegError;
use crate::record::{FieldType, canonical_value_bytes};

/// One run-form dynamic column: an attribute name, its type, and a table of
/// values that constant sets refer to by entry. The table may repeat values
/// and hold entries no set refers to.
#[derive(Clone, Debug, PartialEq)]
pub struct RunColumn {
    name: String,
    values: DynCells,
}

impl RunColumn {
    /// A run column named `name` whose table is `values`; its type is the
    /// type of `values`.
    pub fn new(name: String, values: DynCells) -> Self {
        RunColumn { name, values }
    }

    /// The attribute name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The column type: the [`DynCells`] variant of the table.
    pub fn field_type(&self) -> FieldType {
        self.values.field_type()
    }

    /// The value table.
    pub fn values(&self) -> &DynCells {
        &self.values
    }
}

/// Why [`RunLogBatch::new`] or [`RunLogBatch::from_cells`] refused its input.
#[derive(Debug, thiserror::Error)]
pub enum RunBatchError {
    /// The cell tier fails [`ColumnarLogBatch::validate`] (its structural
    /// checks alone, for [`RunLogBatch::new_trusted`]).
    #[error("cell tier: {0}")]
    Cells(LogSegError),
    /// The batch has more rows than a `u32` run end can address.
    #[error("{0} rows exceed the u32 run-end range")]
    TooManyRows(usize),
    /// Run column `index` is not strictly after the one before it in
    /// `(name, type)` order, so the two repeat a pair or are out of order.
    #[error("run column {index} is not strictly after run column {} in (name, type) order", index - 1)]
    RunColumnOrder { index: usize },
    /// Run column `index`'s name or a table value is one the cell tier
    /// refuses as a dynamic column (on structural grounds alone, for
    /// [`RunLogBatch::new_trusted`]).
    #[error("run column {index}: {source}")]
    RunColumnRefused { index: usize, source: LogSegError },
    /// `set_ends` is empty, does not start with the empty set 0, decreases,
    /// or does not end at the pair count.
    #[error("set ends malformed: {0}")]
    SetEnds(String),
    /// A pair of `set` names a run column past the run column count.
    #[error("set {set} names run column {column} but there are {columns}")]
    SetColumnOutOfRange {
        set: usize,
        column: u32,
        columns: usize,
    },
    /// A pair of `set` names a value entry past its column's table.
    #[error("set {set} names entry {entry} of run column {column}, whose table has {entries}")]
    ValueEntryOutOfRange {
        set: usize,
        column: u32,
        entry: u32,
        entries: usize,
    },
    /// `set` lists run column `column`, one `(name, type)`, twice.
    #[error("set {set} lists run column {column} twice")]
    SetRepeatsColumn { set: usize, column: u32 },
    /// `run_sets` and `run_ends` have different lengths.
    #[error("{sets} run set ids but {ends} run ends")]
    RunLengths { sets: usize, ends: usize },
    /// Run `run`'s end is not strictly after the previous run's (or 0).
    #[error("run {run} ends at {end}, not after the previous end")]
    RunEndsNotAscending { run: usize, end: u32 },
    /// The last run does not end at `num_rows`.
    #[error("runs end at {end} but the batch has {num_rows} rows")]
    RunEndsTotal { end: usize, num_rows: usize },
    /// Run `run` names a set past the set count.
    #[error("run {run} names set {set} but there are {sets}")]
    SetIdOutOfRange { run: usize, set: u32, sets: usize },
    /// Row `row`'s set lists run column `column` and the cell tier also has
    /// a cell of the same `(name, type)` on that row.
    #[error("row {row} has run column {column} ({name:?}) in its set and in its cell tier")]
    BothTiers {
        row: usize,
        column: usize,
        name: String,
    },
}

impl From<RunBatchError> for LogSegError {
    fn from(e: RunBatchError) -> Self {
        match e {
            RunBatchError::Cells(inner) => inner,
            other => LogSegError::MalformedColumnarBatch(other.to_string()),
        }
    }
}

/// A [`ColumnarLogBatch`] with a run tier of constant sets. See the module
/// documentation for the meaning; [`Self::to_columnar`] is its definition.
#[derive(Clone, Debug)]
pub struct RunLogBatch {
    /// Fixed columns, streams, residual attributes and cell-form dynamic
    /// columns.
    cells: ColumnarLogBatch,
    /// Strictly ascending by `(name, type)`.
    run_columns: Vec<RunColumn>,
    /// `(run column, value entry)`, sets laid end to end.
    set_pairs: Vec<(u32, u32)>,
    /// Set `s` is `set_pairs[set_ends[s - 1]..set_ends[s]]`; `set_ends[0]`
    /// is 0, so set 0 is empty.
    set_ends: Vec<u32>,
    /// The set id of each run.
    run_sets: Vec<u32>,
    /// The exclusive row end of each run, strictly ascending, the last at
    /// `num_rows`.
    run_ends: Vec<u32>,
}

const NO_ENTRY: u32 = u32::MAX;

fn vec_heap<T>(v: &Vec<T>) -> usize {
    v.capacity() * std::mem::size_of::<T>()
}

impl RunLogBatch {
    /// A run batch from its parts, refused with a typed error unless:
    ///
    /// - `cells` passes [`ColumnarLogBatch::validate`] and has at most
    ///   `u32::MAX` rows;
    /// - `run_columns` is strictly ascending by `(name, type)`, and each one
    ///   passes `validate` as the only dynamic column of a batch with one
    ///   row per table entry, so a name or value the cell tier refuses is
    ///   refused here too;
    /// - `set_ends` starts with 0 (set 0 is empty), never decreases, and
    ///   ends at `set_pairs.len()`;
    /// - every pair names an existing run column and entry, and no set lists
    ///   a run column twice;
    /// - `run_sets` and `run_ends` have one entry per run, every set id is
    ///   below the set count, and the ends are strictly ascending from 0 and
    ///   end at `num_rows` (no runs when `num_rows` is 0);
    /// - no row has a `(name, type)` in its set and present in the cell tier.
    pub fn new(
        cells: ColumnarLogBatch,
        run_columns: Vec<RunColumn>,
        set_pairs: Vec<(u32, u32)>,
        set_ends: Vec<u32>,
        run_sets: Vec<u32>,
        run_ends: Vec<u32>,
    ) -> Result<Self, RunBatchError> {
        Self::build(
            cells,
            run_columns,
            set_pairs,
            set_ends,
            run_sets,
            run_ends,
            true,
        )
    }

    /// [`Self::new`] for parts whose content was already validated: every
    /// check `new` makes except the content pass of
    /// [`ColumnarLogBatch::validate`], over the cell tier and over each run
    /// column's table. It skips exactly the UTF-8 of `Str` cells, the
    /// canonical bytes of nested `List`/`Map` cells against their stored
    /// bytes, and dictionary entries against cell bytes. It still refuses,
    /// as `new` does, everything an index, a length or the batch's meaning
    /// depends on: the cell tier's structural checks (lengths, offsets,
    /// validity counts, column types, repeated columns, nested slot order,
    /// dictionary id ranges), run column order, set ends, pair and entry
    /// ranges, run ends and set ids, and a `(name, type)` in both tiers on
    /// one row.
    ///
    /// Only for bytes a reader can prove are bytes a writer produced from a
    /// batch it validated, such as a checksummed local spill read back by
    /// the process that wrote it, or for a producer whose content is valid by
    /// construction. [`Self::validate`] runs the skipped pass.
    ///
    /// [`RangedGatherer::gather_runs`] is such a producer, and builds its
    /// batch by the same checks. For each kind of content skipped here:
    ///
    /// - A `Str` cell or run value is checked as it is gathered: a plain page
    ///   cell on each row, a dictionary entry when a row first takes it as a
    ///   cell and when a run would take it run-form. One that is not UTF-8 is
    ///   left absent. A `Str` value from `attrs_raw` was decoded as text.
    /// - A nested cell is pushed by [`DynCells::push_value`], which stores the
    ///   canonical bytes of the original it keeps. No run value is nested.
    /// - A dictionary cell's bytes are copied from the batch dictionary entry
    ///   its id names, and a value from elsewhere takes the id of an entry
    ///   with its bytes.
    ///
    /// The tests of `rlog_run_gather` and of the gather run
    /// [`Self::validate`] on the batches they gather.
    ///
    /// [`RangedGatherer::gather_runs`]: crate::ranged::RangedGatherer::gather_runs
    pub fn new_trusted(
        cells: ColumnarLogBatch,
        run_columns: Vec<RunColumn>,
        set_pairs: Vec<(u32, u32)>,
        set_ends: Vec<u32>,
        run_sets: Vec<u32>,
        run_ends: Vec<u32>,
    ) -> Result<Self, RunBatchError> {
        Self::build(
            cells,
            run_columns,
            set_pairs,
            set_ends,
            run_sets,
            run_ends,
            false,
        )
    }

    /// The batch of a run gather: the checks of [`Self::new_trusted`], whose
    /// doc says why the gather's content needs no second pass.
    pub(crate) fn from_gather(
        cells: ColumnarLogBatch,
        run_columns: Vec<RunColumn>,
        set_pairs: Vec<(u32, u32)>,
        set_ends: Vec<u32>,
        run_sets: Vec<u32>,
        run_ends: Vec<u32>,
    ) -> Result<Self, RunBatchError> {
        Self::build(
            cells,
            run_columns,
            set_pairs,
            set_ends,
            run_sets,
            run_ends,
            false,
        )
    }

    /// The content pass [`Self::new_trusted`] skips:
    /// [`ColumnarLogBatch::validate`] of the cell tier, then each run
    /// column's table validated as [`Self::new`] validates it. A batch
    /// [`Self::new`] built passes.
    pub fn validate(&self) -> Result<(), RunBatchError> {
        self.cells.validate().map_err(RunBatchError::Cells)?;
        for (index, column) in self.run_columns.iter().enumerate() {
            check_run_values(&column.values)
                .map_err(|source| RunBatchError::RunColumnRefused { index, source })?;
        }
        Ok(())
    }

    fn build(
        cells: ColumnarLogBatch,
        run_columns: Vec<RunColumn>,
        set_pairs: Vec<(u32, u32)>,
        set_ends: Vec<u32>,
        run_sets: Vec<u32>,
        run_ends: Vec<u32>,
        content: bool,
    ) -> Result<Self, RunBatchError> {
        cells.check(content).map_err(RunBatchError::Cells)?;
        let n = cells.num_rows;
        if u32::try_from(n).is_err() {
            return Err(RunBatchError::TooManyRows(n));
        }
        let mut checked: Vec<RunColumn> = Vec::with_capacity(run_columns.len());
        for (index, column) in run_columns.into_iter().enumerate() {
            if checked
                .last()
                .is_some_and(|prev| column_key(prev) >= column_key(&column))
            {
                return Err(RunBatchError::RunColumnOrder { index });
            }
            let column = check_run_column(column, content)
                .map_err(|source| RunBatchError::RunColumnRefused { index, source })?;
            checked.push(column);
        }
        let run_columns = checked;

        if set_ends.first() != Some(&0) {
            return Err(RunBatchError::SetEnds(
                "set_ends must start with 0, the empty set 0".into(),
            ));
        }
        if let Some(s) = (1..set_ends.len()).find(|&s| set_ends[s] < set_ends[s - 1]) {
            return Err(RunBatchError::SetEnds(format!(
                "set_ends[{s}] is {} but set_ends[{}] is {}",
                set_ends[s],
                s - 1,
                set_ends[s - 1],
            )));
        }
        let last = set_ends.last().copied().unwrap_or(0) as usize;
        if last != set_pairs.len() {
            return Err(RunBatchError::SetEnds(format!(
                "set_ends ends at {last} but there are {} pairs",
                set_pairs.len()
            )));
        }
        let mut last_set = vec![usize::MAX; run_columns.len()];
        for s in 0..set_ends.len() {
            for &(column, entry) in &set_pairs[set_start(&set_ends, s)..set_ends[s] as usize] {
                let Some(c) = run_columns.get(column as usize) else {
                    return Err(RunBatchError::SetColumnOutOfRange {
                        set: s,
                        column,
                        columns: run_columns.len(),
                    });
                };
                if entry as usize >= c.values.len() {
                    return Err(RunBatchError::ValueEntryOutOfRange {
                        set: s,
                        column,
                        entry,
                        entries: c.values.len(),
                    });
                }
                if last_set[column as usize] == s {
                    return Err(RunBatchError::SetRepeatsColumn { set: s, column });
                }
                last_set[column as usize] = s;
            }
        }

        if run_sets.len() != run_ends.len() {
            return Err(RunBatchError::RunLengths {
                sets: run_sets.len(),
                ends: run_ends.len(),
            });
        }
        let mut prev = 0u32;
        for (run, &end) in run_ends.iter().enumerate() {
            if end <= prev {
                return Err(RunBatchError::RunEndsNotAscending { run, end });
            }
            prev = end;
        }
        if prev as usize != n {
            return Err(RunBatchError::RunEndsTotal {
                end: prev as usize,
                num_rows: n,
            });
        }
        if let Some((run, &set)) = run_sets
            .iter()
            .enumerate()
            .find(|(_, s)| **s as usize >= set_ends.len())
        {
            return Err(RunBatchError::SetIdOutOfRange {
                run,
                set,
                sets: set_ends.len(),
            });
        }

        let batch = RunLogBatch {
            cells,
            run_columns,
            set_pairs,
            set_ends,
            run_sets,
            run_ends,
        };
        let cell_of = batch.cell_column_of_run_column();
        for k in 0..batch.run_ends.len() {
            let rows = batch.run_rows(k);
            for &(column, _) in batch.set(batch.run_sets[k] as usize) {
                let Some(ci) = cell_of[column as usize] else {
                    continue;
                };
                let validity = &batch.cells.dyn_columns[ci].validity;
                if let Some(row) = rows.clone().find(|&r| validity.get(r)) {
                    return Err(RunBatchError::BothTiers {
                        row,
                        column: column as usize,
                        name: batch.run_columns[column as usize].name.clone(),
                    });
                }
            }
        }
        Ok(batch)
    }

    /// `cells` with no run columns and, unless it has no rows, one run of
    /// the empty set 0. Refused when `cells` fails
    /// [`ColumnarLogBatch::validate`] or has more than `u32::MAX` rows.
    pub fn from_cells(cells: ColumnarLogBatch) -> Result<Self, RunBatchError> {
        let n = u32::try_from(cells.num_rows)
            .map_err(|_| RunBatchError::TooManyRows(cells.num_rows))?;
        let (run_sets, run_ends) = if n == 0 {
            (Vec::new(), Vec::new())
        } else {
            (vec![0], vec![n])
        };
        Self::new(cells, Vec::new(), Vec::new(), vec![0], run_sets, run_ends)
    }

    /// Row count.
    pub fn num_rows(&self) -> usize {
        self.cells.num_rows
    }

    /// The cell tier.
    pub fn cells(&self) -> &ColumnarLogBatch {
        &self.cells
    }

    /// The run columns, strictly ascending by `(name, type)`.
    pub fn run_columns(&self) -> &[RunColumn] {
        &self.run_columns
    }

    /// Number of constant sets, set 0 (empty) included.
    pub fn num_sets(&self) -> usize {
        self.set_ends.len()
    }

    /// The `(run column, value entry)` pairs of set `s`; empty past the set
    /// count.
    pub fn set(&self, s: usize) -> &[(u32, u32)] {
        if s >= self.set_ends.len() {
            return &[];
        }
        &self.set_pairs[set_start(&self.set_ends, s)..self.set_ends[s] as usize]
    }

    /// Number of runs.
    pub fn num_runs(&self) -> usize {
        self.run_ends.len()
    }

    /// The rows and set id of run `k`, or `None` past the run count.
    pub fn run(&self, k: usize) -> Option<(Range<usize>, u32)> {
        let set = *self.run_sets.get(k)?;
        Some((self.run_rows(k), set))
    }

    /// The exclusive row end of each run, strictly ascending.
    pub(crate) fn run_ends(&self) -> &[u32] {
        &self.run_ends
    }

    /// The set id of each run, parallel to [`Self::run_ends`].
    pub(crate) fn run_sets(&self) -> &[u32] {
        &self.run_sets
    }

    /// Heap bytes allocated by the cell tier ([`ColumnarLogBatch::heap_bytes`])
    /// and the run tier (capacity, not length).
    pub fn heap_bytes(&self) -> usize {
        let columns: usize = self
            .run_columns
            .iter()
            .map(|c| c.name.capacity() + c.values.heap_bytes())
            .sum();
        self.cells.heap_bytes()
            + vec_heap(&self.run_columns)
            + columns
            + vec_heap(&self.set_pairs)
            + vec_heap(&self.set_ends)
            + vec_heap(&self.run_sets)
            + vec_heap(&self.run_ends)
    }

    /// The batch every row of which carries its cell-tier cells and its
    /// set's run values.
    ///
    /// Dynamic columns come in this order: the cell tier's, each holding
    /// its run-form cells too, then every run column of a `(name, type)`
    /// the cell tier lacks and some run's set lists, in `(name, type)`
    /// order. A cell-tier column no set of any run lists is unchanged,
    /// dictionary included. A cell-tier column some run's set lists keeps a
    /// dictionary only if it had one and is `Str` or `Bytes`; that
    /// dictionary holds the column's distinct cell values in byte order. A
    /// run-only column has none. A column past [`crate::VAR_BYTES_MAX`]
    /// bytes is refused with [`LogSegError::LimitExceeded`].
    pub fn to_columnar(&self) -> Result<ColumnarLogBatch, LogSegError> {
        let entries = self.entry_table();
        let listed = self.listed_in(&entries, 0..self.num_rows());
        let cell_of = self.cell_column_of_run_column();
        let mut run_of: HashMap<(&str, u8), usize> = HashMap::new();
        for (rc, c) in self.run_columns.iter().enumerate() {
            run_of.insert(column_key(c), rc);
        }

        let mut out = self.cells.clone();
        let has_dicts = !self.cells.dyn_col_dicts.is_empty();
        let mut columns = Vec::with_capacity(self.cells.dyn_columns.len());
        let mut dicts = Vec::with_capacity(self.cells.dyn_columns.len());
        for (ci, c) in self.cells.dyn_columns.iter().enumerate() {
            let dict = self.cells.dyn_col_dicts.get(ci).cloned().flatten();
            match run_of.get(&(c.name.as_str(), c.field_type.to_u8())) {
                Some(&rc) if listed[rc] => {
                    let merged = self.expand(Some(c), rc, &entries[rc])?;
                    dicts.push(sorted_dict(&merged.cells, dict.is_some()));
                    columns.push(merged);
                }
                _ => {
                    dicts.push(dict);
                    columns.push(c.clone());
                }
            }
        }
        for rc in 0..self.run_columns.len() {
            if cell_of[rc].is_none() && listed[rc] {
                columns.push(self.expand(None, rc, &entries[rc])?);
                dicts.push(None);
            }
        }
        out.dyn_columns = columns;
        out.dyn_col_dicts = if has_dicts { dicts } else { Vec::new() };
        Ok(out)
    }

    /// [`Self::to_columnar`], consuming the batch, with the same result.
    /// With no run columns the cell tier is returned as it is. Otherwise the
    /// cell tier moves into the result: its fixed columns and every dynamic
    /// column no run's set lists, dictionary included, are not copied, and
    /// only a column some set lists is rebuilt, from its cells and the run
    /// values.
    pub fn into_columnar(mut self) -> Result<ColumnarLogBatch, LogSegError> {
        if self.run_columns.is_empty() {
            return Ok(self.cells);
        }
        let entries = self.entry_table();
        let listed = self.listed_in(&entries, 0..self.num_rows());
        let cell_of = self.cell_column_of_run_column();
        let cell_columns = std::mem::take(&mut self.cells.dyn_columns);
        let cell_dicts = std::mem::take(&mut self.cells.dyn_col_dicts);
        let has_dicts = !cell_dicts.is_empty();
        let mut run_of: HashMap<(&str, u8), usize> = HashMap::new();
        for (rc, c) in self.run_columns.iter().enumerate() {
            run_of.insert(column_key(c), rc);
        }

        let mut columns = Vec::with_capacity(cell_columns.len());
        let mut dicts = Vec::with_capacity(cell_columns.len());
        let mut cell_dicts = cell_dicts.into_iter();
        for c in cell_columns {
            let dict = cell_dicts.next().flatten();
            let rc = run_of
                .get(&(c.name.as_str(), c.field_type.to_u8()))
                .copied();
            match rc {
                Some(rc) if listed[rc] => {
                    let merged = self.expand(Some(&c), rc, &entries[rc])?;
                    dicts.push(sorted_dict(&merged.cells, dict.is_some()));
                    columns.push(merged);
                }
                _ => {
                    dicts.push(dict);
                    columns.push(c);
                }
            }
        }
        for rc in 0..self.run_columns.len() {
            if cell_of[rc].is_none() && listed[rc] {
                columns.push(self.expand(None, rc, &entries[rc])?);
                dicts.push(None);
            }
        }
        self.cells.dyn_columns = columns;
        self.cells.dyn_col_dicts = if has_dicts { dicts } else { Vec::new() };
        Ok(self.cells)
    }

    /// Rows `range` of this batch as a run batch of their own, in order:
    /// runs are clipped to `range` and rebased to its start, never
    /// reordered or joined, and the run columns and sets are kept whole.
    ///
    /// `slice(r).to_columnar()` equals `to_columnar()?.slice(r)`. To keep
    /// that so, the cell tier is [`ColumnarLogBatch::slice`]'s, with two
    /// differences: a cell-tier column with no cell in `range` but run-form
    /// cells there stays, empty, at its place; and a cell-tier column some
    /// run's set lists keeps a dictionary in the form [`Self::to_columnar`]
    /// gives it. A range past `num_rows` is refused with
    /// [`LogSegError::LimitExceeded`].
    pub fn slice(&self, range: Range<usize>) -> Result<RunLogBatch, LogSegError> {
        let sliced = self.cells.slice(range.clone())?;
        let mut run_sets = Vec::new();
        let mut run_ends = Vec::new();
        for k in 0..self.run_ends.len() {
            let rows = self.run_rows(k);
            let (lo, hi) = (rows.start.max(range.start), rows.end.min(range.end));
            if lo < hi {
                run_sets.push(self.run_sets[k]);
                run_ends.push(to_u32(hi - range.start)?);
            }
        }

        let entries = self.entry_table();
        let listed_any = self.listed_in(&entries, 0..self.num_rows());
        let listed_here = self.listed_in(&entries, range.clone());
        let mut run_of: HashMap<(&str, u8), usize> = HashMap::new();
        for (rc, c) in self.run_columns.iter().enumerate() {
            run_of.insert(column_key(c), rc);
        }

        let had_dicts = !sliced.dyn_col_dicts.is_empty();
        let mut sliced_dicts = sliced.dyn_col_dicts.into_iter();
        let mut sliced_columns = sliced.dyn_columns.into_iter().peekable();
        let mut columns = Vec::new();
        let mut dicts = Vec::new();
        for (ci, c) in self.cells.dyn_columns.iter().enumerate() {
            let key = (c.name.as_str(), c.field_type.to_u8());
            let rc = run_of.get(&key).copied();
            let (column, dict) = match sliced_columns.peek() {
                Some(s) if s.name == c.name && s.field_type == c.field_type => {
                    let dict = if had_dicts {
                        sliced_dicts.next().flatten()
                    } else {
                        None
                    };
                    match sliced_columns.next() {
                        Some(s) => (s, dict),
                        None => continue,
                    }
                }
                _ if rc.is_some_and(|rc| listed_here[rc]) => {
                    let mut validity = Bitmap::with_capacity(range.len());
                    validity.pad_to(range.len());
                    let empty = DynColumn {
                        name: c.name.clone(),
                        field_type: c.field_type,
                        cells: DynCells::new(c.field_type),
                        validity,
                    };
                    let dict = self
                        .cells
                        .dyn_col_dicts
                        .get(ci)
                        .and_then(Option::as_ref)
                        .map(|_| StrColumnDict {
                            distinct: Vec::new(),
                            ids: Vec::new(),
                        });
                    (empty, dict)
                }
                _ => continue,
            };
            let dict = if rc.is_some_and(|rc| listed_any[rc]) {
                sorted_dict(&column.cells, dict.is_some())
            } else {
                dict
            };
            columns.push(column);
            dicts.push(dict);
        }
        let cells = ColumnarLogBatch {
            dyn_columns: columns,
            dyn_col_dicts: if dicts.iter().any(Option::is_some) {
                dicts
            } else {
                Vec::new()
            },
            ..sliced
        };
        RunLogBatch::new(
            cells,
            self.run_columns.clone(),
            self.set_pairs.clone(),
            self.set_ends.clone(),
            run_sets,
            run_ends,
        )
        .map_err(LogSegError::from)
    }

    fn run_rows(&self, k: usize) -> Range<usize> {
        let start = if k == 0 {
            0
        } else {
            self.run_ends[k - 1] as usize
        };
        start..self.run_ends[k] as usize
    }

    /// For each run column, the cell-tier column of the same `(name, type)`.
    fn cell_column_of_run_column(&self) -> Vec<Option<usize>> {
        let mut by_key: HashMap<(&str, u8), usize> = HashMap::new();
        for (ci, c) in self.cells.dyn_columns.iter().enumerate() {
            by_key.insert((c.name.as_str(), c.field_type.to_u8()), ci);
        }
        self.run_columns
            .iter()
            .map(|c| by_key.get(&column_key(c)).copied())
            .collect()
    }

    /// `table[rc][s]`: the entry set `s` gives run column `rc`, or
    /// [`NO_ENTRY`].
    fn entry_table(&self) -> Vec<Vec<u32>> {
        let mut table = vec![vec![NO_ENTRY; self.set_ends.len()]; self.run_columns.len()];
        let mut start = 0;
        for (s, &end) in self.set_ends.iter().enumerate() {
            for &(column, entry) in &self.set_pairs[start..end as usize] {
                table[column as usize][s] = entry;
            }
            start = end as usize;
        }
        table
    }

    /// For each run column, whether the set of a run overlapping `rows`
    /// lists it.
    fn listed_in(&self, entries: &[Vec<u32>], rows: Range<usize>) -> Vec<bool> {
        let mut listed = vec![false; self.run_columns.len()];
        for k in 0..self.run_ends.len() {
            let run = self.run_rows(k);
            if run.start.max(rows.start) >= run.end.min(rows.end) {
                continue;
            }
            let s = self.run_sets[k] as usize;
            for (rc, l) in listed.iter_mut().enumerate() {
                *l |= entries[rc][s] != NO_ENTRY;
            }
        }
        listed
    }

    /// Run column `rc` over all rows, with `cell`'s cells on the rows whose
    /// set does not list it.
    fn expand(
        &self,
        cell: Option<&DynColumn>,
        rc: usize,
        entries: &[u32],
    ) -> Result<DynColumn, LogSegError> {
        let run = &self.run_columns[rc];
        let n = self.num_rows();
        let mut cells = DynCells::new(run.field_type());
        let mut validity = Bitmap::with_capacity(n);
        let mut slot = 0usize;
        for k in 0..self.run_ends.len() {
            let rows = self.run_rows(k);
            let entry = entries[self.run_sets[k] as usize];
            if entry != NO_ENTRY {
                for _ in rows {
                    cells.push_from(&run.values, entry as usize)?;
                    validity.push(true);
                }
                continue;
            }
            for row in rows {
                match cell {
                    Some(c) if c.validity.get(row) => {
                        cells.push_from(&c.cells, slot)?;
                        slot += 1;
                        validity.push(true);
                    }
                    _ => validity.push(false),
                }
            }
        }
        Ok(DynColumn {
            name: run.name.clone(),
            field_type: run.field_type(),
            cells,
            validity,
        })
    }
}

fn column_key(c: &RunColumn) -> (&str, u8) {
    (c.name.as_str(), c.field_type().to_u8())
}

fn set_start(set_ends: &[u32], s: usize) -> usize {
    if s == 0 { 0 } else { set_ends[s - 1] as usize }
}

fn to_u32(v: usize) -> Result<u32, LogSegError> {
    u32::try_from(v).map_err(|_| LogSegError::LimitExceeded(format!("{v} rows past u32")))
}

/// The dictionary [`RunLogBatch::to_columnar`] gives a cell-tier column some
/// run's set lists: none unless `had` and the column is `Str` or `Bytes`,
/// else its distinct cell values in byte order.
fn sorted_dict(cells: &DynCells, had: bool) -> Option<StrColumnDict> {
    if !had || !matches!(cells, DynCells::Str(_) | DynCells::Bytes(_)) {
        return None;
    }
    let mut index: BTreeMap<&[u8], u32> = BTreeMap::new();
    for slot in 0..cells.len() {
        index.insert(cells.bytes_at(slot).unwrap_or_default(), 0);
    }
    for (i, id) in index.values_mut().enumerate() {
        *id = i as u32;
    }
    let ids = (0..cells.len())
        .map(|slot| index[cells.bytes_at(slot).unwrap_or_default()])
        .collect();
    Some(StrColumnDict {
        distinct: index.keys().map(|k| k.to_vec()).collect(),
        ids,
    })
}

/// Checks `column` the way the cell tier checks a dynamic column, with
/// [`ColumnarLogBatch::validate`] when `content` and with its structural
/// checks alone otherwise: as the only one of a batch with one row per
/// table entry, every row present. Hands the column back unless refused.
fn check_run_column(column: RunColumn, content: bool) -> Result<RunColumn, LogSegError> {
    let n = column.values.len();
    let mut empty = VarBytes::with_capacity(n, 0);
    for _ in 0..n {
        empty.push(&[]);
    }
    let mut validity = Bitmap::with_capacity(n);
    for _ in 0..n {
        validity.push(true);
    }
    let mut absent = Bitmap::with_capacity(n);
    absent.pad_to(n);
    let field_type = column.values.field_type();
    let probe = ColumnarLogBatch {
        num_rows: n,
        ts_ns: vec![0; n],
        observed_ts_ns: vec![0; n],
        severity_num: vec![0; n],
        flags: vec![0; n],
        severity_text: empty.clone(),
        body: empty,
        trace_id: Vec::new(),
        trace_id_validity: absent.clone(),
        span_id: Vec::new(),
        span_id_validity: absent,
        stream_refs: vec![0; n],
        stream_ids: vec![LogStreamId([0; 16])],
        stream_attrs: vec![Vec::new()],
        dyn_columns: vec![DynColumn {
            name: column.name,
            field_type,
            cells: column.values,
            validity,
        }],
        dyn_col_dicts: Vec::new(),
        residual_attrs: vec![Vec::new(); n],
    };
    probe.check(content)?;
    let mut columns = probe.dyn_columns;
    let c = columns.pop().ok_or_else(|| {
        LogSegError::MalformedColumnarBatch("run column probe lost its column".into())
    })?;
    Ok(RunColumn {
        name: c.name,
        values: c.cells,
    })
}

/// The content checks [`check_run_column`] adds when `content` is set, over
/// a table that already passed its structural checks: every `Str` value is
/// UTF-8 and every nested original's canonical bytes are its stored bytes.
fn check_run_values(values: &DynCells) -> Result<(), LogSegError> {
    let malformed = |why: String| Err(LogSegError::MalformedColumnarBatch(why));
    match values {
        DynCells::Str(v) => {
            if let Some(entry) = (0..v.len()).find(|&i| std::str::from_utf8(v.get(i)).is_err()) {
                return malformed(format!("table entry {entry} is not UTF-8"));
            }
        }
        DynCells::Bytes(b) => {
            for (slot, value) in &b.nested {
                if canonical_value_bytes(value) != b.values.get(*slot as usize) {
                    return malformed(format!(
                        "table entry {slot} differs from its nested value's canonical bytes"
                    ));
                }
            }
        }
        DynCells::I64(_) | DynCells::F64(_) | DynCells::Bool(_) => {}
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::record::LogRecord;
    use ravel_types::logstream::AttrValue;

    fn rec(stream: u8, attrs: Vec<(&str, AttrValue)>) -> LogRecord {
        LogRecord {
            stream_id: LogStreamId([stream; 16]),
            stream_attrs: vec![stream],
            ts_ns: 1_000 + i64::from(stream),
            observed_ts_ns: 2_000,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!("body {stream}"),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        }
    }

    fn str_cells(values: &[&str]) -> DynCells {
        let values: Vec<AttrValue> = values
            .iter()
            .map(|v| AttrValue::Str(v.to_string()))
            .collect();
        DynCells::from_values(FieldType::Str, &values).expect("str cells")
    }

    /// Four rows; row 1 has `k` as an I64 cell and row 3 `r` as a Str cell.
    fn four_rows() -> ColumnarLogBatch {
        ColumnarLogBatch::from_records(&[
            rec(1, vec![]),
            rec(1, vec![("k", AttrValue::I64(7))]),
            rec(2, vec![]),
            rec(2, vec![("r", AttrValue::Str("cell".into()))]),
        ])
    }

    /// `four_rows` with run column `k`/Str (entries "v", "w") and `r`/Str
    /// (entry "run"): set 1 = {k: "v", r: "run"}, set 2 = {k: "w"}; runs
    /// rows 0..2 set 1, rows 2..3 set 0, rows 3..4 set 2.
    fn mixed() -> RunLogBatch {
        RunLogBatch::new(
            four_rows(),
            vec![
                RunColumn::new("k".into(), str_cells(&["v", "w"])),
                RunColumn::new("r".into(), str_cells(&["run"])),
            ],
            vec![(0, 0), (1, 0), (0, 1)],
            vec![0, 2, 3],
            vec![1, 0, 2],
            vec![2, 3, 4],
        )
        .expect("mixed batch")
    }

    fn column<'a>(b: &'a ColumnarLogBatch, name: &str, ft: FieldType) -> &'a DynColumn {
        b.dyn_columns
            .iter()
            .find(|c| c.name == name && c.field_type == ft)
            .expect("column")
    }

    fn rows_of(c: &DynColumn, rows: usize) -> Vec<Option<AttrValue>> {
        let mut slot = 0;
        (0..rows)
            .map(|r| {
                c.validity.get(r).then(|| {
                    slot += 1;
                    c.cells.value(slot - 1).expect("value")
                })
            })
            .collect()
    }

    fn s(v: &str) -> Option<AttrValue> {
        Some(AttrValue::Str(v.into()))
    }

    #[test]
    fn from_cells_round_trips_with_and_without_dictionaries() {
        for b in [
            four_rows(),
            four_rows().with_dictionaries(),
            ColumnarLogBatch::new(),
        ] {
            let r = RunLogBatch::from_cells(b.clone()).expect("from_cells");
            assert_eq!(r.num_runs(), usize::from(b.num_rows > 0));
            assert_eq!(r.to_columnar().expect("to_columnar"), b);
        }
    }

    #[test]
    fn same_name_other_type_is_a_second_occurrence() {
        let out = mixed().to_columnar().expect("to_columnar");
        out.validate().expect("valid");
        let names: Vec<(&str, FieldType)> = out
            .dyn_columns
            .iter()
            .map(|c| (c.name.as_str(), c.field_type))
            .collect();
        assert_eq!(
            names,
            [
                ("k", FieldType::I64),
                ("r", FieldType::Str),
                ("k", FieldType::Str)
            ]
        );
        assert_eq!(
            rows_of(column(&out, "k", FieldType::I64), 4),
            [None, Some(AttrValue::I64(7)), None, None]
        );
        assert_eq!(
            rows_of(column(&out, "k", FieldType::Str), 4),
            [s("v"), s("v"), None, s("w")]
        );
        assert_eq!(
            rows_of(column(&out, "r", FieldType::Str), 4),
            [s("run"), s("run"), None, s("cell")]
        );
    }

    #[test]
    fn slice_clips_and_rebases_runs() {
        let r = mixed();
        let sliced = r.slice(1..4).expect("slice");
        let runs: Vec<(Range<usize>, u32)> = (0..sliced.num_runs())
            .filter_map(|k| sliced.run(k))
            .collect();
        assert_eq!(runs, [(0..1, 1), (1..2, 0), (2..3, 2)]);
        assert_eq!(
            sliced.to_columnar().expect("sliced"),
            r.to_columnar()
                .expect("whole")
                .slice(1..4)
                .expect("cell slice")
        );
        let inner = r.slice(1..2).expect("inner slice");
        assert_eq!(inner.run(0), Some((0..1, 1)));
        assert_eq!(inner.num_runs(), 1);
        assert_eq!(r.slice(2..2).expect("empty").num_runs(), 0);
        assert!(matches!(r.slice(3..5), Err(LogSegError::LimitExceeded(_))));
    }

    /// Rows 2..4 hold `r` only run-form, though the cell tier lists `r`: the
    /// slice keeps the column at its cell-tier place, so the expanded column
    /// order matches the cell slice of the expansion.
    #[test]
    fn slice_keeps_a_run_only_stretch_of_a_cell_column_in_place() {
        let b = ColumnarLogBatch::from_records(&[
            rec(1, vec![("r", AttrValue::Str("cell".into()))]),
            rec(1, vec![("a", AttrValue::Bool(true))]),
            rec(1, vec![("a", AttrValue::Bool(false))]),
            rec(1, vec![]),
        ])
        .with_dictionaries();
        let r = RunLogBatch::new(
            b,
            vec![RunColumn::new("r".into(), str_cells(&["z", "b"]))],
            vec![(0, 0), (0, 1)],
            vec![0, 1, 2],
            vec![0, 1, 2],
            vec![1, 3, 4],
        )
        .expect("batch");
        let whole = r.to_columnar().expect("whole");
        let r_at = whole
            .dyn_columns
            .iter()
            .position(|c| c.name == "r")
            .expect("r");
        let dict = whole.dyn_col_dicts[r_at]
            .as_ref()
            .expect("r keeps a dictionary");
        assert_eq!(
            dict.distinct,
            [b"b".to_vec(), b"cell".to_vec(), b"z".to_vec()]
        );
        assert_eq!(dict.ids, [1, 2, 2, 0]);
        for range in [2..4, 1..3, 3..4, 0..1] {
            let sliced = r.slice(range.clone()).expect("slice");
            assert_eq!(
                sliced.to_columnar().expect("sliced"),
                whole.slice(range.clone()).expect("cell slice"),
                "{range:?}"
            );
        }
        let tail = r.slice(3..4).expect("tail");
        assert_eq!(tail.cells().dyn_columns[0].name, "r");
        assert_eq!(tail.cells().dyn_columns[0].cells.len(), 0);
    }

    #[test]
    fn non_canonical_input_is_legal() {
        let b = ColumnarLogBatch::from_records(&[rec(1, vec![]), rec(1, vec![]), rec(1, vec![])]);
        let r = RunLogBatch::new(
            b,
            vec![RunColumn::new("a".into(), str_cells(&["x", "x", "unused"]))],
            vec![(0, 0), (0, 1), (0, 0)],
            vec![0, 1, 2, 3, 3],
            vec![1, 1, 2],
            vec![1, 2, 3],
        )
        .expect("non-canonical batch");
        let out = r.to_columnar().expect("to_columnar");
        assert_eq!(
            rows_of(column(&out, "a", FieldType::Str), 3),
            [s("x"), s("x"), s("x")]
        );
        assert!(r.heap_bytes() > r.cells().heap_bytes());
    }

    fn try_new(
        cells: ColumnarLogBatch,
        columns: Vec<RunColumn>,
        pairs: Vec<(u32, u32)>,
        set_ends: Vec<u32>,
        run_sets: Vec<u32>,
        run_ends: Vec<u32>,
    ) -> RunBatchError {
        let trusted = RunLogBatch::new_trusted(
            cells.clone(),
            columns.clone(),
            pairs.clone(),
            set_ends.clone(),
            run_sets.clone(),
            run_ends.clone(),
        )
        .expect_err("refused by new_trusted");
        let e = RunLogBatch::new(cells, columns, pairs, set_ends, run_sets, run_ends)
            .expect_err("refused by new");
        assert_eq!(trusted.to_string(), e.to_string());
        e
    }

    fn one_column() -> Vec<RunColumn> {
        vec![RunColumn::new("a".into(), str_cells(&["x"]))]
    }

    #[test]
    fn refuses_a_malformed_cell_tier() {
        let mut b = four_rows();
        b.flags.pop();
        let e = try_new(b, vec![], vec![], vec![0], vec![0], vec![4]);
        assert!(matches!(
            e,
            RunBatchError::Cells(LogSegError::MalformedColumnarBatch(_))
        ));
    }

    #[test]
    fn refuses_run_columns_out_of_order_or_repeated() {
        let two = |a: &str, b: &str| {
            vec![
                RunColumn::new(a.into(), str_cells(&["x"])),
                RunColumn::new(b.into(), str_cells(&["x"])),
            ]
        };
        for columns in [two("b", "a"), two("a", "a")] {
            let e = try_new(four_rows(), columns, vec![], vec![0], vec![0], vec![4]);
            assert!(
                matches!(e, RunBatchError::RunColumnOrder { index: 1 }),
                "{e}"
            );
        }
        let by_type = vec![
            RunColumn::new("a".into(), DynCells::I64(vec![1])),
            RunColumn::new("a".into(), str_cells(&["x"])),
        ];
        let e = try_new(four_rows(), by_type, vec![], vec![0], vec![0], vec![4]);
        assert!(
            matches!(e, RunBatchError::RunColumnOrder { index: 1 }),
            "{e}"
        );
    }

    #[test]
    fn refuses_a_run_column_value_the_cell_tier_refuses() {
        let mut not_utf8 = VarBytes::new();
        not_utf8.push(&[0xFF, 0xFE]);
        let nested_mismatch = DynCells::Bytes(crate::columnar_batch::BytesCells {
            values: {
                let mut v = VarBytes::new();
                v.push(b"not canonical");
                v
            },
            nested: vec![(0, AttrValue::List(vec![AttrValue::I64(1)]))],
        });
        for values in [DynCells::Str(not_utf8), nested_mismatch] {
            let column = vec![RunColumn::new("a".into(), values)];
            let refused = |e: &RunBatchError| {
                matches!(
                    e,
                    RunBatchError::RunColumnRefused {
                        index: 0,
                        source: LogSegError::MalformedColumnarBatch(_)
                    }
                )
            };
            let e = RunLogBatch::new(
                four_rows(),
                column.clone(),
                vec![],
                vec![0],
                vec![0],
                vec![4],
            )
            .expect_err("refused");
            assert!(refused(&e), "{e}");
            let trusted =
                RunLogBatch::new_trusted(four_rows(), column, vec![], vec![0], vec![0], vec![4])
                    .expect("new_trusted skips the content pass");
            let e = trusted.validate().expect_err("validate runs it");
            assert!(refused(&e), "{e}");
        }
    }

    #[test]
    fn new_trusted_skips_only_the_cell_tier_content_pass() {
        let mut b = four_rows();
        let ci = b
            .dyn_columns
            .iter()
            .position(|c| matches!(c.cells, DynCells::Str(_)))
            .expect("a Str column");
        let DynCells::Str(v) = &mut b.dyn_columns[ci].cells else {
            unreachable!("matched above")
        };
        let mut bad = VarBytes::new();
        for i in 0..v.len() {
            bad.push(if i == 0 { &[0xFF] } else { v.get(i) });
        }
        *v = bad;
        let e = RunLogBatch::new(b.clone(), vec![], vec![], vec![0], vec![0], vec![4])
            .expect_err("new runs the content pass");
        assert!(
            matches!(
                e,
                RunBatchError::Cells(LogSegError::MalformedColumnarBatch(_))
            ),
            "{e}"
        );
        let trusted = RunLogBatch::new_trusted(b, vec![], vec![], vec![0], vec![0], vec![4])
            .expect("new_trusted skips it");
        let e = trusted.validate().expect_err("validate runs it");
        assert!(
            matches!(
                e,
                RunBatchError::Cells(LogSegError::MalformedColumnarBatch(_))
            ),
            "{e}"
        );
        mixed().validate().expect("a batch new built validates");
    }

    /// The gather's constructor makes the structural checks: a validity bitmap
    /// one row short is refused, in the words [`RunLogBatch::new`] uses.
    #[test]
    fn from_gather_refuses_a_validity_bitmap_one_row_short() {
        let mut b = four_rows();
        let c = &mut b.dyn_columns[0];
        let mut short = Bitmap::new();
        (0..3).for_each(|r| short.push(c.validity.get(r)));
        c.validity = short;
        type Build = fn(
            ColumnarLogBatch,
            Vec<RunColumn>,
            Vec<(u32, u32)>,
            Vec<u32>,
            Vec<u32>,
            Vec<u32>,
        ) -> Result<RunLogBatch, RunBatchError>;
        for build in [RunLogBatch::from_gather as Build, RunLogBatch::new] {
            let e = build(b.clone(), vec![], vec![], vec![0], vec![0], vec![4])
                .expect_err("a short validity bitmap is refused")
                .to_string();
            assert!(
                e.contains("validity describes 3 rows but num_rows is 4"),
                "{e}"
            );
        }
    }

    #[test]
    fn into_columnar_moves_an_unlisted_cell_tier_without_copying() {
        let i64_ptr = |b: &ColumnarLogBatch| match &column(b, "k", FieldType::I64).cells {
            DynCells::I64(v) => v.as_ptr(),
            other => panic!("k/I64 holds {other:?}"),
        };
        let b = four_rows();
        let (ts, k) = (b.ts_ns.as_ptr(), i64_ptr(&b));
        let out = RunLogBatch::from_cells(b)
            .expect("from_cells")
            .into_columnar()
            .expect("into_columnar");
        assert_eq!((out.ts_ns.as_ptr(), i64_ptr(&out)), (ts, k));

        // `mixed` lists k/Str and r/Str; the cell tier's k/I64 is unlisted.
        let r = mixed();
        let expected = r.to_columnar().expect("to_columnar");
        let (ts, k) = (r.cells().ts_ns.as_ptr(), i64_ptr(r.cells()));
        let out = r.into_columnar().expect("into_columnar");
        assert_eq!((out.ts_ns.as_ptr(), i64_ptr(&out)), (ts, k));
        assert_eq!(out, expected);
    }

    #[test]
    fn refuses_malformed_set_ends() {
        for set_ends in [vec![], vec![1, 1], vec![0, 1, 0], vec![0, 2]] {
            let e = try_new(
                four_rows(),
                one_column(),
                vec![(0, 0)],
                set_ends.clone(),
                vec![0],
                vec![4],
            );
            assert!(matches!(e, RunBatchError::SetEnds(_)), "{set_ends:?}: {e}");
        }
    }

    #[test]
    fn refuses_a_pair_past_its_tables() {
        let e = try_new(
            four_rows(),
            one_column(),
            vec![(1, 0)],
            vec![0, 1],
            vec![1],
            vec![4],
        );
        assert!(matches!(
            e,
            RunBatchError::SetColumnOutOfRange {
                set: 1,
                column: 1,
                columns: 1
            }
        ));
        let e = try_new(
            four_rows(),
            one_column(),
            vec![(0, 1)],
            vec![0, 1],
            vec![1],
            vec![4],
        );
        assert!(matches!(
            e,
            RunBatchError::ValueEntryOutOfRange {
                set: 1,
                column: 0,
                entry: 1,
                entries: 1
            }
        ));
    }

    #[test]
    fn refuses_a_set_listing_one_column_twice() {
        let columns = vec![RunColumn::new("a".into(), str_cells(&["x", "y"]))];
        let e = try_new(
            four_rows(),
            columns,
            vec![(0, 0), (0, 1)],
            vec![0, 2],
            vec![1],
            vec![4],
        );
        assert!(matches!(
            e,
            RunBatchError::SetRepeatsColumn { set: 1, column: 0 }
        ));
    }

    #[test]
    fn refuses_malformed_runs() {
        let e = try_new(four_rows(), vec![], vec![], vec![0], vec![0], vec![2, 4]);
        assert!(matches!(e, RunBatchError::RunLengths { sets: 1, ends: 2 }));
        for (ends, bad) in [(vec![0, 4], 0), (vec![2, 2, 4], 1), (vec![3, 1, 4], 1)] {
            let sets = vec![0; ends.len()];
            let e = try_new(four_rows(), vec![], vec![], vec![0], sets, ends.clone());
            assert!(
                matches!(e, RunBatchError::RunEndsNotAscending { run, .. } if run == bad),
                "{ends:?}: {e}"
            );
        }
        for ends in [vec![3], vec![2, 5], vec![]] {
            let sets = vec![0; ends.len()];
            let e = try_new(four_rows(), vec![], vec![], vec![0], sets, ends.clone());
            assert!(
                matches!(e, RunBatchError::RunEndsTotal { num_rows: 4, .. }),
                "{ends:?}: {e}"
            );
        }
        let e = try_new(four_rows(), vec![], vec![], vec![0], vec![0, 1], vec![2, 4]);
        assert!(matches!(
            e,
            RunBatchError::SetIdOutOfRange {
                run: 1,
                set: 1,
                sets: 1
            }
        ));
    }

    #[test]
    fn refuses_a_pair_in_both_tiers_on_one_row() {
        let columns = vec![RunColumn::new("k".into(), DynCells::I64(vec![3]))];
        let e = try_new(
            four_rows(),
            columns,
            vec![(0, 0)],
            vec![0, 1],
            vec![0, 1],
            vec![1, 4],
        );
        assert!(
            matches!(&e, RunBatchError::BothTiers { row: 1, column: 0, name } if name == "k"),
            "{e}"
        );
        let refused: LogSegError = e.into();
        assert!(matches!(refused, LogSegError::MalformedColumnarBatch(_)));
    }
}
