//! Gathering decoded block rows into a [`ColumnarLogBatch`] without building a
//! [`LogRecord`](crate::LogRecord) per row (issue #3853, phase 3).
//!
//! The batch a gather yields equals
//! [`ColumnarLogBatch::from_records`] over the records
//! `rebuild_record` would build for the same rows, except that a dynamic
//! `Str`/`Bytes` column the block holds in dictionary form arrives with a
//! [`StrColumnDict`] in [`ColumnarLogBatch::dyn_col_dicts`]. Each STREAM_DIR
//! blob is cloned once per batch, not once per row, and a FIELD_DIR column
//! name is cloned per output column and per residual attribute, not per
//! cell.
//!
//! A non-UTF-8 cell in a dynamic `Str` column is an absent attribute here, as
//! it is to `rebuild_record`, whether it would be a column cell or a residual.
//!
//! [`BlockPlan::gather_runs`] yields the same rows as a [`RunLogBatch`]: a
//! FIELD_DIR column it admits for a stream run (one value on every row of a
//! long enough run, under the set cap, and by default consistent over every
//! long enough run of the call) is held once in that run's constant set, and
//! its cells there stay out of the cell tier. When the block has no
//! `attrs_raw` column and no two of its FIELD_DIR columns share a
//! `(name, type)`, each run's rows walk only the columns present on some row
//! of the run and not run-form on it; any other block walks every column on
//! every row.

use std::cell::Cell;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use ravel_types::logstream::AttrValue;

use crate::block::{DecodedBlock, I64Column, StrColumn, any_cell_in};
use crate::columnar_batch::{
    Bitmap, ColumnarLogBatch, DynCells, DynColumn, StrColumnDict, attr_field_type,
};
use crate::dict_values::DictValues;
use crate::error::LogSegError;
use crate::field_dir::FieldDir;
use crate::ranged::{RunAdmit, RunGatherConfig, RunGatherPaths};
use crate::reader::decode_canonical_attrs_into;
use crate::record::{
    COL_ATTRS_RAW, COL_BODY, COL_FLAGS, COL_OBSERVED_TS, COL_SEVERITY_NUM, COL_SEVERITY_TEXT,
    COL_SPAN_ID, COL_STREAM_REF, COL_TRACE_ID, COL_TS, FieldType,
};
use crate::run_batch::{RunColumn, RunLogBatch};
use crate::stream_dir::StreamDir;

/// A dictionary-shaped column under construction: the block dictionary it
/// reads through, the batch id each referenced entry took, and the ids.
struct DictBuild {
    source: Arc<DictValues>,
    /// Batch id per referenced source entry.
    remap: Remap,
    distinct: Vec<Vec<u8>>,
    ids: Vec<u32>,
    /// Interner for values that reach this column from another source (an
    /// `attrs_raw` cell, or a second FIELD_DIR column of the same name and
    /// type); built on first use.
    extra: Option<HashMap<Vec<u8>, u32>>,
}

/// Batch id per source entry. A call gathering few rows against a large
/// dictionary maps only the entries it references, so its setup does not
/// scale with the dictionary.
enum Remap {
    /// `u32::MAX` until a kept row references the entry.
    Dense(Vec<u32>),
    Sparse(HashMap<usize, u32>),
}

impl Remap {
    fn new(entries: usize, rows: usize) -> Self {
        if entries <= rows.saturating_mul(4) {
            Remap::Dense(vec![u32::MAX; entries])
        } else {
            Remap::Sparse(HashMap::new())
        }
    }

    fn get(&self, key: usize) -> Option<u32> {
        match self {
            Remap::Dense(v) => v.get(key).copied().filter(|&id| id != u32::MAX),
            Remap::Sparse(m) => m.get(&key).copied(),
        }
    }

    fn set(&mut self, key: usize, id: u32) {
        match self {
            Remap::Dense(v) => {
                if let Some(slot) = v.get_mut(key) {
                    *slot = id;
                }
            }
            Remap::Sparse(m) => {
                m.insert(key, id);
            }
        }
    }
}

impl DictBuild {
    fn new(source: Arc<DictValues>, rows: usize) -> Self {
        let remap = Remap::new(source.len(), rows);
        DictBuild {
            source,
            remap,
            distinct: Vec::new(),
            ids: Vec::new(),
            extra: None,
        }
    }

    fn intern_new(&mut self, bytes: &[u8]) -> Result<u32, LogSegError> {
        let id = u32::try_from(self.distinct.len())
            .map_err(|_| LogSegError::LimitExceeded("dictionary past u32::MAX entries".into()))?;
        self.distinct.push(bytes.to_vec());
        if let Some(extra) = &mut self.extra {
            extra.insert(bytes.to_vec(), id);
        }
        Ok(id)
    }

    /// The batch id of source entry `key`, assigning one on first reference.
    /// Under `utf8` the entry is checked to be UTF-8 then, once per valid
    /// entry; a non-UTF-8 entry is `None`, an absent cell, as
    /// `rebuild_record` treats it.
    fn key(&mut self, key: usize, utf8: bool) -> Result<Option<u32>, LogSegError> {
        if let Some(id) = self.remap.get(key) {
            return Ok(Some(id));
        }
        let bytes = self
            .source
            .entry(key)
            .ok_or_else(|| LogSegError::Corrupted(format!("dictionary key {key} out of range")))?
            .to_vec();
        if utf8 && std::str::from_utf8(&bytes).is_err() {
            return Ok(None);
        }
        let id = match self.extra.as_ref().and_then(|m| m.get(&bytes)) {
            Some(&id) => id,
            None => self.intern_new(&bytes)?,
        };
        self.remap.set(key, id);
        Ok(Some(id))
    }

    /// The batch id of `bytes` arriving from a source other than `source`.
    fn value(&mut self, bytes: &[u8]) -> Result<u32, LogSegError> {
        if self.extra.is_none() {
            let map = self
                .distinct
                .iter()
                .enumerate()
                .map(|(i, v)| (v.clone(), i as u32))
                .collect();
            self.extra = Some(map);
        }
        if let Some(&id) = self.extra.as_ref().and_then(|m| m.get(bytes)) {
            return Ok(id);
        }
        self.intern_new(bytes)
    }
}

/// One output dynamic column under construction.
struct ColBuild {
    name: String,
    ty: FieldType,
    cells: DynCells,
    validity: Bitmap,
    dict: Option<DictBuild>,
    /// The output row (plus one) whose cell this column last took, so a
    /// later same-`(name, type)` attribute of that row becomes a residual.
    taken: usize,
    /// Output rows of the call.
    rows: usize,
    /// Whether some row carries this column run-form, so the cell tier keeps
    /// the column, empty or not, at its `(name, type)` place.
    run_form: bool,
}

impl ColBuild {
    fn new(name: String, ty: FieldType, rows: usize) -> Self {
        ColBuild {
            name,
            ty,
            cells: DynCells::new(ty),
            validity: Bitmap::with_capacity(rows),
            dict: None,
            taken: 0,
            rows,
            run_form: false,
        }
    }

    /// Output row `row` carries this column run-form: no cell, but a later
    /// attribute of the same `(name, type)` in the row is a residual.
    fn take_run(&mut self, row: usize) {
        self.taken = row + 1;
        self.run_form = true;
    }

    fn mark(&mut self, row: usize) {
        self.validity.pad_to(row);
        self.validity.push(true);
        self.taken = row + 1;
    }

    /// Takes `bytes` as this column's cell for output row `row`. Non-UTF-8
    /// bytes in a `Str` column leave the cell absent, as `rebuild_record`
    /// leaves the attribute out of the record.
    fn push_bytes(&mut self, row: usize, bytes: &[u8]) -> Result<(), LogSegError> {
        match &mut self.cells {
            DynCells::Str(v) => {
                if std::str::from_utf8(bytes).is_err() {
                    return Ok(());
                }
                v.try_push(bytes)?;
            }
            DynCells::Bytes(b) => b.values.try_push(bytes)?,
            other => {
                return Err(LogSegError::Corrupted(format!(
                    "a byte value cannot be a cell of a {:?} column",
                    other.field_type()
                )));
            }
        }
        if let Some(d) = &mut self.dict {
            let id = d.value(bytes)?;
            d.ids.push(id);
        }
        self.mark(row);
        Ok(())
    }

    /// Takes source dictionary entry `key` of `source` as the cell for `row`.
    fn push_key(
        &mut self,
        row: usize,
        source: &Arc<DictValues>,
        key: usize,
    ) -> Result<(), LogSegError> {
        let same = self
            .dict
            .as_ref()
            .is_some_and(|d| Arc::ptr_eq(&d.source, source));
        if self.dict.is_none() && self.cells.is_empty() {
            self.dict = Some(DictBuild::new(Arc::clone(source), self.rows));
        } else if !same {
            let bytes = source.entry(key).ok_or_else(|| {
                LogSegError::Corrupted(format!("dictionary key {key} out of range"))
            })?;
            return self.push_bytes(row, bytes);
        }
        let Some(d) = &mut self.dict else {
            return Err(LogSegError::Corrupted("dictionary column lost".into()));
        };
        let utf8 = matches!(self.cells, DynCells::Str(_));
        let Some(id) = d.key(key, utf8)? else {
            return Ok(());
        };
        let bytes = d
            .distinct
            .get(id as usize)
            .ok_or_else(|| LogSegError::Corrupted("dictionary id out of range".into()))?;
        match &mut self.cells {
            DynCells::Str(v) => v.try_push(bytes)?,
            DynCells::Bytes(b) => b.values.try_push(bytes)?,
            other => {
                return Err(LogSegError::Corrupted(format!(
                    "a byte value cannot be a cell of a {:?} column",
                    other.field_type()
                )));
            }
        }
        d.ids.push(id);
        self.mark(row);
        Ok(())
    }

    fn push_value(&mut self, row: usize, value: &AttrValue) -> Result<(), LogSegError> {
        if self.dict.is_some() {
            if let AttrValue::Str(s) = value {
                return self.push_bytes(row, s.as_bytes());
            }
            if let AttrValue::Bytes(b) = value {
                return self.push_bytes(row, b);
            }
            // A List or Map keeps its original beside the canonical bytes,
            // which only the plain shape carries.
            self.dict = None;
        }
        self.cells.push_value(value)?;
        self.mark(row);
        Ok(())
    }
}

/// A block row position as a gather takes it: `usize` from a whole-object
/// scan, `u32` from the ranged view.
pub(crate) trait BlockRow: Copy {
    fn at(self) -> usize;
}

impl BlockRow for usize {
    fn at(self) -> usize {
        self
    }
}

impl BlockRow for u32 {
    fn at(self) -> usize {
        self as usize
    }
}

fn type_slot(ty: FieldType) -> usize {
    match ty {
        FieldType::Str => 0,
        FieldType::I64 => 1,
        FieldType::F64 => 2,
        FieldType::Bool => 3,
        FieldType::Bytes => 4,
    }
}

/// The decoded column one FIELD_DIR entry's cells come from.
#[derive(Clone, Copy)]
enum EntryCells<'b> {
    Str(&'b StrColumn),
    I64(&'b I64Column),
    F64(&'b [Option<u64>]),
    Bool(&'b [Option<bool>]),
}

impl EntryCells<'_> {
    /// Whether some block row in `rows` is present in the column.
    fn any_in(&self, rows: &Range<usize>) -> bool {
        match self {
            EntryCells::Str(c) => c.any_present_in(rows),
            EntryCells::I64(c) => c.any_valid_in(rows),
            EntryCells::F64(c) => any_cell_in(c, rows),
            EntryCells::Bool(c) => any_cell_in(c, rows),
        }
    }
}

/// The block rows from the lowest of `rows` to the highest: exactly `rows`
/// when they are consecutive, and a range holding them all otherwise.
fn row_span<R: BlockRow>(rows: &[R]) -> Range<usize> {
    let (lo, hi) = rows.iter().fold((usize::MAX, 0), |(lo, hi), r| {
        (lo.min(r.at()), hi.max(r.at() + 1))
    });
    lo.min(hi)..hi
}

/// A FIELD_DIR entry the block holds a column for.
struct EntryPlan<'b> {
    name: &'b str,
    ty: FieldType,
    /// The output column a first occurrence of this entry's `(name, type)`
    /// fills, as an index into [`BlockPlan::template`].
    col: usize,
    cells: EntryCells<'b>,
}

/// Everything a gather over one decoded block needs that does not depend on
/// which rows it gathers: the resolved fixed columns, the FIELD_DIR entries
/// the block holds a column for, and the object's `(name, type)` columns.
/// Built once per block and shared by every gather over it.
pub(crate) struct BlockPlan<'b> {
    stream_dir: &'b StreamDir,
    stream_ref: Option<&'b I64Column>,
    ts: Option<&'b I64Column>,
    observed: Option<&'b I64Column>,
    severity: Option<&'b I64Column>,
    flags: Option<&'b I64Column>,
    severity_text: Option<&'b StrColumn>,
    body: Option<&'b StrColumn>,
    trace: Option<&'b [Option<Vec<u8>>]>,
    span: Option<&'b [Option<Vec<u8>>]>,
    attrs_raw: Option<&'b StrColumn>,
    /// One entry per distinct FIELD_DIR `(name, type)`, in first-entry order.
    template: Vec<(&'b str, FieldType)>,
    /// Index into `template` by name and [`type_slot`].
    by_name: HashMap<&'b str, [Option<usize>; 5]>,
    /// The FIELD_DIR entries `block` holds a column for, in directory order.
    entries: Vec<EntryPlan<'b>>,
    /// Whether a run gather may walk a per-run entry list: the block has no
    /// `attrs_raw` column and no two `entries` share a `(name, type)`, so no
    /// row can give an output column a second value.
    listed_runs: bool,
    /// Run gathers over this block by the row loop they took, for tests.
    paths: Cell<RunGatherPaths>,
}

/// One gather's output.
pub(crate) struct Gathered {
    pub(crate) batch: ColumnarLogBatch,
    /// The object's stream ref of each batch stream, parallel to
    /// `batch.stream_ids`.
    pub(crate) stream_refs: Vec<u32>,
    /// Rows whose `attrs_raw` holds a pair whose `(name, type)` has no
    /// FIELD_DIR entry.
    pub(crate) overflow_rows: usize,
}

/// One run-form gather's output.
pub(crate) struct GatheredRuns {
    pub(crate) batch: RunLogBatch,
    /// The object's stream ref of each batch stream, parallel to the cell
    /// tier's `stream_ids`.
    pub(crate) stream_refs: Vec<u32>,
    /// As [`Gathered::overflow_rows`].
    pub(crate) overflow_rows: usize,
}

/// The value a FIELD_DIR column holds on every row of a stream run, as the
/// decoded column holds it: a dictionary key, or the value itself (an `f64`
/// by bit pattern).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum RunValue {
    Key(usize),
    I64(i64),
    F64(u64),
    Bool(bool),
}

/// The run tier of one gather, laid out as [`RunLogBatch::new`] takes it,
/// plus which [`BlockPlan::entries`] each set takes run-form.
struct RunPlan {
    columns: Vec<RunColumn>,
    set_pairs: Vec<(u32, u32)>,
    set_ends: Vec<u32>,
    run_sets: Vec<u32>,
    run_ends: Vec<u32>,
    /// Per set, the indexes into [`BlockPlan::entries`] it takes run-form.
    set_entries: Vec<Vec<usize>>,
}

/// One run column under construction: the values its sets name, and the
/// table entry each decoded value took, so a value is copied once per
/// column and dictionary key within one gather.
struct TableBuild {
    values: DynCells,
    entry_of: HashMap<RunValue, u32>,
}

/// The output columns of one gather. A column is created when a row first
/// gives it a value, so a gather over a few rows of a wide object pays for
/// the columns those rows use, not for every FIELD_DIR entry.
struct CallColumns {
    /// Index into `cols` per [`BlockPlan::template`] entry, `usize::MAX`
    /// until created.
    slot: Vec<usize>,
    /// Index into `cols` per `(name, type)` with no FIELD_DIR entry.
    extra: HashMap<String, [Option<usize>; 5]>,
    cols: Vec<ColBuild>,
}

impl CallColumns {
    fn new(template: usize) -> Self {
        CallColumns {
            slot: vec![usize::MAX; template],
            extra: HashMap::new(),
            cols: Vec::new(),
        }
    }

    fn template_col(&mut self, template: &[(&str, FieldType)], t: usize, rows: usize) -> usize {
        if self.slot[t] == usize::MAX {
            let (name, ty) = template[t];
            self.slot[t] = self.cols.len();
            self.cols.push(ColBuild::new(name.to_string(), ty, rows));
        }
        self.slot[t]
    }

    fn extra_col(&mut self, name: &str, ty: FieldType, rows: usize) -> usize {
        if let Some(Some(i)) = self.extra.get(name).map(|slots| slots[type_slot(ty)]) {
            return i;
        }
        let i = self.cols.len();
        self.cols.push(ColBuild::new(name.to_string(), ty, rows));
        self.extra.entry(name.to_string()).or_insert([None; 5])[type_slot(ty)] = Some(i);
        i
    }

    /// Whether the column of template entry `t` already took output row
    /// `row`'s cell.
    fn taken(&self, t: usize, row: usize) -> bool {
        let i = self.slot[t];
        i != usize::MAX && self.cols[i].taken == row + 1
    }

    /// Moves the columns into `out`, a batch of `n` rows, in `(name, type)`
    /// order, as `from_records` lists them. A column no kept row has a cell in
    /// is left out, since the writer would give it a FIELD_DIR entry, unless
    /// some row carries it run-form.
    fn finish(self, n: usize, out: &mut ColumnarLogBatch) {
        let mut cols = self.cols;
        cols.retain(|c| !c.cells.is_empty() || c.run_form);
        cols.sort_by(|a, b| {
            a.name
                .cmp(&b.name)
                .then_with(|| a.ty.to_u8().cmp(&b.ty.to_u8()))
        });
        let any_dict = cols.iter().any(|c| c.dict.is_some());
        for mut c in cols {
            c.validity.pad_to(n);
            if any_dict {
                out.dyn_col_dicts.push(c.dict.map(|d| StrColumnDict {
                    distinct: d.distinct,
                    ids: d.ids,
                }));
            }
            out.dyn_columns.push(DynColumn {
                name: c.name,
                field_type: c.ty,
                cells: c.cells,
                validity: c.validity,
            });
        }
    }
}

impl<'b> BlockPlan<'b> {
    /// The plan for gathers over `block`, which must be a decode of every
    /// column: a fixed column it lacks is a `Corrupted` error at the first
    /// gathered row, as it is for `rebuild_record`.
    pub(crate) fn new(
        stream_dir: &'b StreamDir,
        field_dir: &'b FieldDir,
        block: &'b DecodedBlock,
    ) -> Self {
        let mut template = Vec::new();
        let mut by_name: HashMap<&'b str, [Option<usize>; 5]> = HashMap::new();
        let mut entries: Vec<EntryPlan<'b>> = Vec::new();
        let mut held: Vec<bool> = Vec::new();
        let mut shared_column = false;
        for e in field_dir.entries() {
            let slots = by_name.entry(e.name.as_str()).or_insert([None; 5]);
            let col = *slots[type_slot(e.ty)].get_or_insert_with(|| {
                template.push((e.name.as_str(), e.ty));
                template.len() - 1
            });
            let cells = match e.ty {
                FieldType::Str | FieldType::Bytes => {
                    block.str_column(e.column_id).map(EntryCells::Str)
                }
                FieldType::I64 => block.i64_column(e.column_id).map(EntryCells::I64),
                FieldType::F64 => block.f64_col(e.column_id).map(EntryCells::F64),
                FieldType::Bool => block.bool_col(e.column_id).map(EntryCells::Bool),
            };
            if let Some(cells) = cells {
                held.resize(template.len(), false);
                shared_column |= std::mem::replace(&mut held[col], true);
                entries.push(EntryPlan {
                    name: e.name.as_str(),
                    ty: e.ty,
                    col,
                    cells,
                });
            }
        }
        let attrs_raw = block.str_column(COL_ATTRS_RAW);
        BlockPlan {
            stream_dir,
            stream_ref: block.i64_column(COL_STREAM_REF),
            ts: block.i64_column(COL_TS),
            observed: block.i64_column(COL_OBSERVED_TS),
            severity: block.i64_column(COL_SEVERITY_NUM),
            flags: block.i64_column(COL_FLAGS),
            severity_text: block.str_column(COL_SEVERITY_TEXT),
            body: block.str_column(COL_BODY),
            trace: block.fixed_col(COL_TRACE_ID),
            span: block.fixed_col(COL_SPAN_ID),
            attrs_raw,
            template,
            by_name,
            entries,
            listed_runs: attrs_raw.is_none() && !shared_column,
            paths: Cell::default(),
        }
    }

    /// Run gathers over this block so far, by the row loop they took.
    pub(crate) fn run_paths(&self) -> RunGatherPaths {
        self.paths.get()
    }

    /// The batch holding block rows `rows`, in that order, as
    /// [`ColumnarLogBatch::from_records`] would build it from the records
    /// `rebuild_record` yields for them (see the module docs for the one
    /// difference, the dictionary shape).
    pub(crate) fn gather<R: BlockRow>(&self, rows: &[R]) -> Result<Gathered, LogSegError> {
        let n = rows.len();
        let mut out = ColumnarLogBatch::new();
        out.num_rows = n;
        let stream_refs = self.gather_streams(rows, &mut out)?;
        self.gather_fixed(rows, &mut out)?;
        let overflow_rows = self.gather_dynamic(rows, &mut out, None)?;
        Ok(Gathered {
            batch: out,
            stream_refs,
            overflow_rows,
        })
    }

    /// Block rows `rows`, in that order, as a [`RunLogBatch`] whose
    /// [`RunLogBatch::to_columnar`] equals [`Self::gather`] of the same rows
    /// apart from the dictionary shape.
    ///
    /// Rows are split into stream runs, maximal runs of consecutive rows of
    /// one stream. On a run of at least `config.min_run_rows` rows, a
    /// FIELD_DIR column that is the first of its `(name, type)` the block
    /// holds and holds one value on every row of the run (a present
    /// dictionary key compared by key, an `i64`, an `f64` by bit pattern, a
    /// `bool`) joins the run's constant set; a `Str` value must be UTF-8.
    /// Under [`RunAdmit::ConsistentColumns`] a first pass over the call's
    /// qualifying runs first excludes, for the whole call, every column some
    /// qualifying run holds mixed (two values, or present on some rows only).
    /// A plain string page and everything else stays cell-form. Each run is
    /// one run of the batch, of set 0 when nothing joins. A run whose set
    /// would be a new distinct one past [`crate::SetCap::sets_for`] the rows
    /// keeps set 0 and its cells cell-form.
    pub(crate) fn gather_runs<R: BlockRow>(
        &self,
        rows: &[R],
        config: &RunGatherConfig,
    ) -> Result<GatheredRuns, LogSegError> {
        self.gather_runs_by(rows, config, self.listed_runs)
    }

    /// [`Self::gather_runs`] by the per-run entry list when `listed`, else by
    /// the general row loop.
    fn gather_runs_by<R: BlockRow>(
        &self,
        rows: &[R],
        config: &RunGatherConfig,
        listed: bool,
    ) -> Result<GatheredRuns, LogSegError> {
        let mut paths = self.paths.get();
        if listed {
            paths.listed += 1;
        } else {
            paths.general += 1;
        }
        self.paths.set(paths);
        let n = rows.len();
        let mut out = ColumnarLogBatch::new();
        out.num_rows = n;
        let stream_refs = self.gather_streams(rows, &mut out)?;
        self.gather_fixed(rows, &mut out)?;
        let plan = self.plan_runs(rows, &out.stream_refs, config, listed)?;
        let overflow_rows = if listed {
            self.gather_listed(rows, &mut out, &plan)?;
            0
        } else {
            self.gather_dynamic(rows, &mut out, Some(&plan))?
        };
        let batch = RunLogBatch::from_gather(
            out,
            plan.columns,
            plan.set_pairs,
            plan.set_ends,
            plan.run_sets,
            plan.run_ends,
        )?;
        Ok(GatheredRuns {
            batch,
            stream_refs,
            overflow_rows,
        })
    }

    /// [`Self::gather_runs`] by the general row loop whatever the block
    /// holds: the oracle the tests compare it against.
    pub(crate) fn gather_runs_general<R: BlockRow>(
        &self,
        rows: &[R],
        config: &RunGatherConfig,
    ) -> Result<GatheredRuns, LogSegError> {
        self.gather_runs_by(rows, config, false)
    }

    /// The run tier of [`Self::gather_runs`] over `rows`, whose batch-local
    /// stream refs are `local_refs`. Under `listed` an entry absent over a
    /// whole run is found so by its presence bits, not row by row.
    fn plan_runs<R: BlockRow>(
        &self,
        rows: &[R],
        local_refs: &[u32],
        config: &RunGatherConfig,
        listed: bool,
    ) -> Result<RunPlan, LogSegError> {
        let n = rows.len();
        let to_u32 = |v: usize| {
            u32::try_from(v).map_err(|_| LogSegError::LimitExceeded(format!("{v} past u32")))
        };
        // Only the first entry of a `(name, type)` the block holds takes the
        // column cell on every row it is present on.
        let mut seen_col = vec![false; self.template.len()];
        let first: Vec<bool> = self
            .entries
            .iter()
            .map(|e| !std::mem::replace(&mut seen_col[e.col], true))
            .collect();
        let limit = config.set_cap.sets_for(n);
        let min_rows = config.min_run_rows.max(1);
        let consistent = config.admit == RunAdmit::ConsistentColumns;

        // First pass: each run's constant columns, and under
        // `ConsistentColumns` the columns some qualifying run holds mixed.
        // A column is not compared again once excluded.
        let mut excluded = vec![false; self.entries.len()];
        let mut constants: Vec<(usize, RunValue)> = Vec::new();
        // Per run: its end row and the end of its pairs in `constants`.
        let mut runs: Vec<(usize, usize)> = Vec::new();
        let mut start = 0usize;
        while start < n {
            let sref = local_refs[start];
            let end = start
                + local_refs[start..]
                    .iter()
                    .take_while(|&&r| r == sref)
                    .count();
            if end - start >= min_rows {
                let run_rows = &rows[start..end];
                let span = row_span(run_rows);
                for (ei, e) in self.entries.iter().enumerate() {
                    if !first[ei] || excluded[ei] {
                        continue;
                    }
                    if listed && !e.cells.any_in(&span) {
                        continue;
                    }
                    match run_class(e, run_rows) {
                        RunClass::Constant(v) => constants.push((ei, v)),
                        RunClass::Absent => {}
                        RunClass::Mixed => excluded[ei] = consistent,
                    }
                }
            }
            runs.push((end, constants.len()));
            start = end;
        }

        let mut set_of: HashMap<Vec<(usize, RunValue)>, u32> = HashMap::new();
        let mut sets: Vec<Vec<(usize, u32)>> = vec![Vec::new()];
        let mut tables: Vec<Option<TableBuild>> = (0..self.entries.len()).map(|_| None).collect();
        let mut run_sets = Vec::with_capacity(runs.len());
        let mut run_ends = Vec::with_capacity(runs.len());
        let mut content: Vec<(usize, RunValue)> = Vec::new();
        let mut pairs_start = 0usize;
        for &(end, pairs_end) in &runs {
            let mut set = 0u32;
            content.clear();
            content.extend(
                constants[pairs_start..pairs_end]
                    .iter()
                    .filter(|&&(ei, _)| !excluded[ei]),
            );
            pairs_start = pairs_end;
            if !content.is_empty() {
                if let Some(&id) = set_of.get(&content) {
                    set = id;
                } else if set_of.len() < limit {
                    let mut pairs = Vec::with_capacity(content.len());
                    for &(ei, v) in &content {
                        let table = tables[ei].get_or_insert_with(|| TableBuild {
                            values: DynCells::new(self.entries[ei].ty),
                            entry_of: HashMap::new(),
                        });
                        let entry = match table.entry_of.get(&v) {
                            Some(&entry) => entry,
                            None => {
                                let entry = to_u32(table.values.len())?;
                                push_run_value(&mut table.values, &self.entries[ei], v)?;
                                table.entry_of.insert(v, entry);
                                entry
                            }
                        };
                        pairs.push((ei, entry));
                    }
                    set = to_u32(sets.len())?;
                    sets.push(pairs);
                    set_of.insert(content.clone(), set);
                }
            }
            run_sets.push(set);
            run_ends.push(to_u32(end)?);
        }

        // Run columns in `(name, type)` order, as `RunLogBatch::new` takes
        // them; entries holding a table are distinct `(name, type)`s.
        let mut order: Vec<usize> = (0..tables.len())
            .filter(|&ei| tables[ei].is_some())
            .collect();
        order.sort_by(|&a, &b| {
            let (a, b) = (&self.entries[a], &self.entries[b]);
            a.name
                .cmp(b.name)
                .then_with(|| a.ty.to_u8().cmp(&b.ty.to_u8()))
        });
        let mut rc_of = vec![u32::MAX; tables.len()];
        let mut columns = Vec::with_capacity(order.len());
        for (rc, &ei) in order.iter().enumerate() {
            rc_of[ei] = to_u32(rc)?;
            if let Some(t) = tables[ei].take() {
                columns.push(RunColumn::new(self.entries[ei].name.to_string(), t.values));
            }
        }
        let mut set_pairs = Vec::new();
        let mut set_ends = Vec::with_capacity(sets.len());
        let mut set_entries = Vec::with_capacity(sets.len());
        for pairs in sets {
            let mut mapped: Vec<(u32, u32)> = pairs
                .iter()
                .map(|&(ei, entry)| (rc_of[ei], entry))
                .collect();
            mapped.sort_unstable();
            set_pairs.extend(mapped);
            set_ends.push(to_u32(set_pairs.len())?);
            set_entries.push(pairs.into_iter().map(|(ei, _)| ei).collect());
        }
        Ok(RunPlan {
            columns,
            set_pairs,
            set_ends,
            run_sets,
            run_ends,
            set_entries,
        })
    }

    /// Stream identity: each used STREAM_DIR entry once, in id order. Returns
    /// the object's stream ref of each batch stream.
    fn gather_streams<R: BlockRow>(
        &self,
        rows: &[R],
        out: &mut ColumnarLogBatch,
    ) -> Result<Vec<u32>, LogSegError> {
        let entries = self.stream_dir.entries();
        let mut srefs: Vec<u32> = Vec::with_capacity(rows.len());
        for &row in rows {
            let sref = self
                .stream_ref
                .and_then(|c| c.get(row.at()))
                .ok_or_else(|| {
                    LogSegError::Corrupted(format!("missing i64 col {COL_STREAM_REF}"))
                })?;
            let sref = u32::try_from(sref)
                .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
            if entries.get(sref as usize).is_none() {
                return Err(LogSegError::Corrupted("stream_ref out of range".into()));
            }
            srefs.push(sref);
        }
        let mut used: Vec<u32> = srefs.clone();
        used.sort_unstable();
        used.dedup();
        used.sort_by_key(|&s| entries[s as usize].stream_id);
        // (object ref, batch ref), by object ref.
        let mut local: Vec<(u32, u32)> = used
            .iter()
            .enumerate()
            .map(|(i, &s)| (s, i as u32))
            .collect();
        local.sort_unstable_by_key(|&(s, _)| s);
        for &s in &used {
            out.stream_ids.push(entries[s as usize].stream_id);
            out.stream_attrs.push(entries[s as usize].blob.clone());
        }
        out.stream_refs.reserve(srefs.len());
        for s in srefs {
            let i = local
                .binary_search_by_key(&s, |&(o, _)| o)
                .map_err(|_| LogSegError::Corrupted("stream_ref lost".into()))?;
            out.stream_refs.push(local[i].1);
        }
        Ok(used)
    }

    fn gather_fixed<R: BlockRow>(
        &self,
        rows: &[R],
        out: &mut ColumnarLogBatch,
    ) -> Result<(), LogSegError> {
        let n = rows.len();
        let fixed = |col: Option<&I64Column>, id: u32, row: usize| {
            col.and_then(|c| c.get(row))
                .ok_or_else(|| LogSegError::Corrupted(format!("missing i64 col {id}")))
        };
        out.ts_ns.reserve(n);
        out.observed_ts_ns.reserve(n);
        out.severity_num.reserve(n);
        out.flags.reserve(n);
        for &row in rows {
            let row = row.at();
            out.ts_ns.push(fixed(self.ts, COL_TS, row)?);
            out.observed_ts_ns
                .push(fixed(self.observed, COL_OBSERVED_TS, row)?);
            out.severity_num
                .push(fixed(self.severity, COL_SEVERITY_NUM, row)? as u8);
            out.flags.push(fixed(self.flags, COL_FLAGS, row)? as u32);
            for (col, dst) in [
                (self.severity_text, &mut out.severity_text),
                (self.body, &mut out.body),
            ] {
                let bytes = col.and_then(|c| c.cell(row)).unwrap_or_default();
                std::str::from_utf8(bytes)
                    .map_err(|_| LogSegError::Corrupted("value not utf-8".into()))?;
                dst.try_push(bytes)?;
            }
            for (col, width, what, buf, validity) in [
                (
                    self.trace,
                    16,
                    "trace_id width",
                    &mut out.trace_id,
                    &mut out.trace_id_validity,
                ),
                (
                    self.span,
                    8,
                    "span_id width",
                    &mut out.span_id,
                    &mut out.span_id_validity,
                ),
            ] {
                match col.and_then(|c| c.get(row)).and_then(Option::as_ref) {
                    Some(id) if id.len() == width => {
                        buf.extend_from_slice(id);
                        validity.push(true);
                    }
                    Some(_) => return Err(LogSegError::Corrupted(what.into())),
                    None => validity.push(false),
                }
            }
        }
        Ok(())
    }

    /// Dynamic attributes, in the order `rebuild_record` lists them: FIELD_DIR
    /// columns in directory order, then the row's `attrs_raw` pairs. The first
    /// occurrence of a `(name, type)` takes the column cell; a later one in the
    /// same row is a residual. Returns how many rows hold an `attrs_raw` pair
    /// with no FIELD_DIR entry.
    ///
    /// Under a `runs` plan, an entry its row's set takes run-form gives the
    /// row no cell but still takes the `(name, type)` for the row.
    fn gather_dynamic<R: BlockRow>(
        &self,
        rows: &[R],
        out: &mut ColumnarLogBatch,
        runs: Option<&RunPlan>,
    ) -> Result<usize, LogSegError> {
        let n = rows.len();
        let mut columns = CallColumns::new(self.template.len());
        let template = self.template.as_slice();
        out.residual_attrs = vec![Vec::new(); n];
        let mut raw_pairs: Vec<(String, AttrValue)> = Vec::new();
        let mut overflow_rows = 0usize;
        // Whether each entry is run-form on the current run, and where that
        // run ends.
        let mut run_form = vec![false; self.entries.len()];
        let mut run = 0usize;
        let mut run_end = 0usize;
        for (out_row, &row) in rows.iter().enumerate() {
            let row = row.at();
            if let Some(plan) = runs
                && out_row >= run_end
            {
                run_form.fill(false);
                while plan
                    .run_ends
                    .get(run)
                    .is_some_and(|&e| e as usize <= out_row)
                {
                    run += 1;
                }
                run_end = plan.run_ends.get(run).map_or(n, |&e| e as usize);
                let set = plan.run_sets.get(run).copied().unwrap_or(0) as usize;
                for &ei in plan.set_entries.get(set).map_or(&[][..], Vec::as_slice) {
                    run_form[ei] = true;
                }
            }
            for (ei, e) in self.entries.iter().enumerate() {
                if run_form[ei] {
                    let ci = columns.template_col(template, e.col, n);
                    columns.cols[ci].take_run(out_row);
                    continue;
                }
                let first = !columns.taken(e.col, out_row);
                match e.cells {
                    EntryCells::Str(sc) => match sc {
                        StrColumn::Dict(d) => {
                            let Some(key) = d.key(row) else { continue };
                            if first {
                                let ci = columns.template_col(template, e.col, n);
                                columns.cols[ci].push_key(out_row, d.values(), key as usize)?;
                            } else {
                                let bytes = d.values().entry(key as usize).ok_or_else(|| {
                                    LogSegError::Corrupted("dictionary key out of range".into())
                                })?;
                                if let Some(v) = byte_value(e.ty, bytes) {
                                    out.residual_attrs[out_row].push((e.name.to_string(), v));
                                }
                            }
                        }
                        StrColumn::Plain(_) => {
                            let Some(bytes) = sc.cell(row) else { continue };
                            if first {
                                let ci = columns.template_col(template, e.col, n);
                                columns.cols[ci].push_bytes(out_row, bytes)?;
                            } else if let Some(v) = byte_value(e.ty, bytes) {
                                out.residual_attrs[out_row].push((e.name.to_string(), v));
                            }
                        }
                    },
                    EntryCells::I64(_) | EntryCells::F64(_) | EntryCells::Bool(_) => {
                        let value = match e.cells {
                            EntryCells::I64(c) => c.get(row).map(AttrValue::I64),
                            EntryCells::F64(c) => c
                                .get(row)
                                .copied()
                                .flatten()
                                .map(|bits| AttrValue::F64(f64::from_bits(bits))),
                            EntryCells::Bool(c) => {
                                c.get(row).copied().flatten().map(AttrValue::Bool)
                            }
                            EntryCells::Str(_) => None,
                        };
                        let Some(value) = value else { continue };
                        if first {
                            let ci = columns.template_col(template, e.col, n);
                            columns.cols[ci].push_value(out_row, &value)?;
                        } else {
                            out.residual_attrs[out_row].push((e.name.to_string(), value));
                        }
                    }
                }
            }
            let Some(raw) = self.attrs_raw.and_then(|c| c.cell(row)) else {
                continue;
            };
            raw_pairs.clear();
            decode_canonical_attrs_into(raw, &mut raw_pairs)?;
            let mut overflowed = false;
            for (name, value) in raw_pairs.drain(..) {
                let ty = attr_field_type(&value);
                let ci = match self
                    .by_name
                    .get(name.as_str())
                    .and_then(|slots| slots[type_slot(ty)])
                {
                    Some(t) => columns.template_col(template, t, n),
                    None => {
                        overflowed = true;
                        columns.extra_col(&name, ty, n)
                    }
                };
                let col = &mut columns.cols[ci];
                if col.taken == out_row + 1 {
                    out.residual_attrs[out_row].push((name, value));
                } else {
                    col.push_value(out_row, &value)?;
                }
            }
            overflow_rows += usize::from(overflowed);
        }

        columns.finish(n, out);
        Ok(overflow_rows)
    }

    /// [`Self::gather_dynamic`] under the plan `plan` for a block whose
    /// `listed_runs` holds: each run's rows walk only the entries that can
    /// give the run a cell ([`Self::list_entries`]), and a run-form entry
    /// marks its column once per run. No row has an `attrs_raw` pair, so none
    /// overflows.
    fn gather_listed<R: BlockRow>(
        &self,
        rows: &[R],
        out: &mut ColumnarLogBatch,
        plan: &RunPlan,
    ) -> Result<(), LogSegError> {
        let n = rows.len();
        let mut columns = CallColumns::new(self.template.len());
        out.residual_attrs = vec![Vec::new(); n];
        let mut run_form = vec![false; self.entries.len()];
        let mut listed: Vec<usize> = Vec::with_capacity(self.entries.len());
        // The output column and decoded column of each listed entry.
        let mut cells: Vec<(usize, EntryCells<'b>)> = Vec::with_capacity(self.entries.len());
        let mut start = 0usize;
        for (&end, &set) in plan.run_ends.iter().zip(&plan.run_sets) {
            let end = end as usize;
            let set = plan
                .set_entries
                .get(set as usize)
                .map_or(&[][..], Vec::as_slice);
            for &ei in set {
                run_form[ei] = true;
                let ci = columns.template_col(&self.template, self.entries[ei].col, n);
                columns.cols[ci].run_form = true;
            }
            let run_rows = &rows[start..end];
            self.list_entries(run_rows, &run_form, &mut listed);
            cells.clear();
            for &ei in &listed {
                let e = &self.entries[ei];
                cells.push((columns.template_col(&self.template, e.col, n), e.cells));
            }
            for (out_row, &row) in (start..end).zip(run_rows) {
                let row = row.at();
                for &(ci, cells) in &cells {
                    let col = &mut columns.cols[ci];
                    match cells {
                        EntryCells::Str(StrColumn::Dict(d)) => {
                            if let Some(key) = d.key(row) {
                                col.push_key(out_row, d.values(), key as usize)?;
                            }
                        }
                        EntryCells::Str(StrColumn::Plain(p)) => {
                            if let Some(bytes) = p.cell(row) {
                                col.push_bytes(out_row, bytes)?;
                            }
                        }
                        EntryCells::I64(c) => {
                            if let Some(v) = c.get(row) {
                                col.push_value(out_row, &AttrValue::I64(v))?;
                            }
                        }
                        EntryCells::F64(c) => {
                            if let Some(bits) = c.get(row).copied().flatten() {
                                col.push_value(out_row, &AttrValue::F64(f64::from_bits(bits)))?;
                            }
                        }
                        EntryCells::Bool(c) => {
                            if let Some(v) = c.get(row).copied().flatten() {
                                col.push_value(out_row, &AttrValue::Bool(v))?;
                            }
                        }
                    }
                }
            }
            for &ei in set {
                run_form[ei] = false;
            }
            start = end;
        }
        columns.finish(n, out);
        Ok(())
    }

    /// Fills `listed` with the indexes into `entries` that can give a row of
    /// `rows` a cell, in directory order: every entry not in `run_form` that
    /// is present on some row of their span.
    fn list_entries<R: BlockRow>(&self, rows: &[R], run_form: &[bool], listed: &mut Vec<usize>) {
        let span = row_span(rows);
        listed.clear();
        listed.extend(
            self.entries
                .iter()
                .enumerate()
                .filter(|&(ei, e)| !run_form[ei] && e.cells.any_in(&span))
                .map(|(ei, _)| ei),
        );
    }
}

/// The batch holding block rows `rows` of `block`, in that order (see
/// [`BlockPlan::gather`]).
pub(crate) fn gather_rows(
    stream_dir: &StreamDir,
    field_dir: &FieldDir,
    block: &DecodedBlock,
    rows: &[usize],
) -> Result<ColumnarLogBatch, LogSegError> {
    BlockPlan::new(stream_dir, field_dir, block)
        .gather(rows)
        .map(|g| g.batch)
}

/// How one FIELD_DIR column reads over the rows of one stream run.
enum RunClass {
    /// The same value on every row.
    Constant(RunValue),
    /// Absent on every row, including a `Str` dictionary entry that is not
    /// UTF-8 on every row (an absent cell to `rebuild_record`).
    Absent,
    /// Two rows differ, present on some rows only, or a plain string page,
    /// which never joins a set.
    Mixed,
}

/// How entry `e` reads over block rows `rows`: one compare per row, against
/// the first row's stored cell.
fn run_class<R: BlockRow>(e: &EntryPlan<'_>, rows: &[R]) -> RunClass {
    fn class<T: PartialEq + Copy>(
        head: Option<T>,
        mut rest: impl Iterator<Item = Option<T>>,
    ) -> Option<Option<T>> {
        rest.all(|v| v == head).then_some(head)
    }
    let Some((head, rest)) = rows.split_first() else {
        return RunClass::Absent;
    };
    let held = match e.cells {
        EntryCells::Str(StrColumn::Dict(d)) => {
            let Some(key) = class(d.key(head.at()), rest.iter().map(|r| d.key(r.at()))) else {
                return RunClass::Mixed;
            };
            let Some(key) = key.and_then(|k| usize::try_from(k).ok()) else {
                return RunClass::Absent;
            };
            let utf8 = d
                .values()
                .entry(key)
                .is_some_and(|b| e.ty != FieldType::Str || std::str::from_utf8(b).is_ok());
            return if utf8 {
                RunClass::Constant(RunValue::Key(key))
            } else {
                RunClass::Absent
            };
        }
        EntryCells::Str(StrColumn::Plain(_)) => return RunClass::Mixed,
        EntryCells::I64(c) => class(c.get(head.at()), rest.iter().map(|r| c.get(r.at())))
            .map(|v| v.map(RunValue::I64)),
        EntryCells::F64(c) => class(
            c.get(head.at()).copied().flatten(),
            rest.iter().map(|r| c.get(r.at()).copied().flatten()),
        )
        .map(|v| v.map(RunValue::F64)),
        EntryCells::Bool(c) => class(
            c.get(head.at()).copied().flatten(),
            rest.iter().map(|r| c.get(r.at()).copied().flatten()),
        )
        .map(|v| v.map(RunValue::Bool)),
    };
    match held {
        None => RunClass::Mixed,
        Some(None) => RunClass::Absent,
        Some(Some(v)) => RunClass::Constant(v),
    }
}

/// Appends `v`, a value of entry `e`'s decoded column, to `values`.
fn push_run_value(
    values: &mut DynCells,
    e: &EntryPlan<'_>,
    v: RunValue,
) -> Result<(), LogSegError> {
    match (values, v) {
        (values, RunValue::Key(key)) => {
            let EntryCells::Str(StrColumn::Dict(d)) = e.cells else {
                return Err(LogSegError::Corrupted(
                    "run key of a non-dictionary column".into(),
                ));
            };
            let bytes = d.values().entry(key).ok_or_else(|| {
                LogSegError::Corrupted(format!("dictionary key {key} out of range"))
            })?;
            match values {
                DynCells::Str(s) => s.try_push(bytes),
                DynCells::Bytes(b) => b.values.try_push(bytes),
                other => Err(LogSegError::Corrupted(format!(
                    "a byte value cannot be a cell of a {:?} column",
                    other.field_type()
                ))),
            }
        }
        (DynCells::I64(c), RunValue::I64(x)) => {
            c.push(x);
            Ok(())
        }
        (DynCells::F64(c), RunValue::F64(bits)) => {
            c.push(f64::from_bits(bits));
            Ok(())
        }
        (DynCells::Bool(c), RunValue::Bool(x)) => {
            c.push(x);
            Ok(())
        }
        (other, _) => Err(LogSegError::Corrupted(format!(
            "run value does not match a {:?} column",
            other.field_type()
        ))),
    }
}

/// The attribute value a `Str` or `Bytes` column's stored bytes rebuild to;
/// `None` for non-UTF-8 bytes in a `Str` column, which `rebuild_record`
/// leaves out of the record.
fn byte_value(ty: FieldType, bytes: &[u8]) -> Option<AttrValue> {
    match ty {
        FieldType::Str => String::from_utf8(bytes.to_vec()).ok().map(AttrValue::Str),
        _ => Some(AttrValue::Bytes(bytes.to_vec())),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::block::PlainColumn;
    use crate::dict_values::Validity;
    use crate::field_dir::FieldEntry;
    use crate::reader::rebuild_record;
    use crate::run_batch_builder::SetCap;
    use crate::stream_dir::StreamEntry;
    use ravel_types::logstream::{LogStreamId, canonical_attr_bytes};

    /// Two streams; the blocks below take their rows' stream refs from it.
    fn streams() -> StreamDir {
        StreamDir::new(
            (0..2u8)
                .map(|n| StreamEntry {
                    stream_id: LogStreamId([n; 16]),
                    blob: vec![n],
                    first_blk: 0,
                    last_blk: 0,
                })
                .collect(),
        )
    }

    fn fields(columns: &[(&str, FieldType, u32)]) -> FieldDir {
        FieldDir::new(
            columns
                .iter()
                .map(|&(name, ty, column_id)| FieldEntry {
                    name: name.to_string(),
                    ty,
                    column_id,
                    present_blocks: 1,
                    null_count: 0,
                })
                .collect(),
        )
    }

    /// A block whose rows belong to the streams `refs`, with the integer
    /// columns `ints` beside the fixed ones.
    fn block(refs: &[i64], ints: Vec<(u32, Vec<Option<i64>>)>) -> DecodedBlock {
        let n = refs.len();
        let refs: Vec<Option<i64>> = refs.iter().copied().map(Some).collect();
        let mut cols = vec![(COL_STREAM_REF, I64Column::from_options(&refs))];
        for id in [COL_TS, COL_OBSERVED_TS, COL_SEVERITY_NUM, COL_FLAGS] {
            cols.push((id, I64Column::from_options(&vec![Some(1); n])));
        }
        cols.extend(
            ints.iter()
                .map(|(id, cells)| (*id, I64Column::from_options(cells))),
        );
        DecodedBlock::with_i64_columns(n, cols)
    }

    const EVERY_RUN: RunGatherConfig = RunGatherConfig {
        min_run_rows: 4,
        set_cap: SetCap::DEFAULT,
        admit: RunAdmit::EveryRun,
    };

    /// Gathers `rows` of `block` both ways, asserts both valid, equal to each
    /// other field for field and, expanded, to the records `rebuild_record`
    /// gives, and returns the first with the paths it took.
    fn both(
        fd: &FieldDir,
        block: &DecodedBlock,
        rows: &[u32],
        config: &RunGatherConfig,
    ) -> (GatheredRuns, RunGatherPaths) {
        let sd = streams();
        let plan = BlockPlan::new(&sd, fd, block);
        let got = plan.gather_runs(rows, config).expect("gather_runs");
        let paths = plan.run_paths();
        let want = plan
            .gather_runs_general(rows, config)
            .expect("general gather");
        got.batch.validate().expect("gather_runs content");
        want.batch.validate().expect("general gather content");
        let rebuilt: Vec<crate::LogRecord> = rows
            .iter()
            .map(|r| rebuild_record(&sd, fd, block, r.at()).expect("rebuild"))
            .collect();
        let mut expanded = got.batch.to_columnar().expect("to_columnar");
        expanded.dyn_col_dicts.clear();
        assert_eq!(expanded, ColumnarLogBatch::from_records(&rebuilt));
        assert_eq!(got.batch.cells(), want.batch.cells());
        assert_eq!(got.batch.run_columns(), want.batch.run_columns());
        assert_eq!(got.batch.num_sets(), want.batch.num_sets());
        for s in 0..got.batch.num_sets() {
            assert_eq!(got.batch.set(s), want.batch.set(s), "set {s}");
        }
        assert_eq!(got.batch.num_runs(), want.batch.num_runs());
        for k in 0..got.batch.num_runs() {
            assert_eq!(got.batch.run(k), want.batch.run(k), "run {k}");
        }
        assert_eq!(got.stream_refs, want.stream_refs);
        assert_eq!(got.overflow_rows, want.overflow_rows);
        (got, paths)
    }

    /// Two FIELD_DIR columns of one `(name, type)`, which `FieldDir::decode`
    /// refuses and only a built directory holds: the second one's cells are
    /// residuals where the first has one, so the block takes the general row
    /// loop.
    #[test]
    fn a_repeated_name_and_type_takes_the_general_path() {
        let fd = fields(&[("k", FieldType::I64, 10), ("k", FieldType::I64, 11)]);
        let b = block(
            &[0; 4],
            vec![
                (10, vec![Some(1), Some(1), None, Some(2)]),
                (11, vec![Some(5), None, Some(6), Some(7)]),
            ],
        );
        let (got, paths) = both(&fd, &b, &[0, 1, 2, 3], &EVERY_RUN);
        assert_eq!((paths.listed, paths.general), (0, 1));
        let k = |v| vec![("k".to_string(), AttrValue::I64(v))];
        assert_eq!(
            got.batch.cells().residual_attrs,
            vec![k(5), Vec::new(), Vec::new(), k(7)]
        );
    }

    /// One name under two types is two columns, and a repeated `(name, type)`
    /// the block holds one column for is one: both blocks take the list.
    #[test]
    fn a_name_of_two_types_takes_the_listed_path() {
        let fd = fields(&[("k", FieldType::Str, 12), ("k", FieldType::I64, 10)]);
        let mut b = block(&[0; 4], vec![(10, vec![Some(1), None, Some(2), None])]);
        b.insert_str_column(
            12,
            StrColumn::dict_for_test(&[b"x".to_vec()], &[0; 4]).expect("dict"),
        );
        let (_, paths) = both(&fd, &b, &[0, 1, 2, 3], &EVERY_RUN);
        assert_eq!((paths.listed, paths.general), (1, 0));

        let fd = fields(&[("k", FieldType::I64, 10), ("k", FieldType::I64, 99)]);
        let (_, paths) = both(&fd, &b, &[0, 1, 2, 3], &EVERY_RUN);
        assert_eq!((paths.listed, paths.general), (1, 0));
    }

    /// A `Str` entry that is not UTF-8 is present to the presence test and an
    /// absent cell to the gather, in dictionary and plain form: on some rows
    /// of a run, and on every row of one, where the column is dropped.
    #[test]
    fn a_non_utf8_entry_is_listed_and_gives_no_cell() {
        let bad = vec![0xff, 0xfe];
        let fd = fields(&[("k", FieldType::Str, 12), ("only_bad", FieldType::Str, 13)]);
        let mut b = block(&[0, 0, 0, 0, 1, 1, 1, 1], Vec::new());
        let ids = [0u32, 1, 0, 1, 1, 1, 1, 1];
        let values = [b"a".to_vec(), bad.clone()];
        let cells: Vec<Option<Vec<u8>>> = ids
            .iter()
            .map(|&i| Some(values[i as usize].clone()))
            .collect();
        for col in [
            StrColumn::dict_for_test(&values, &ids).expect("dict"),
            StrColumn::Plain(Arc::new(PlainColumn::from_cells(&cells).expect("plain"))),
        ] {
            b.insert_str_column(12, col);
            b.insert_str_column(
                13,
                StrColumn::dict_for_test(std::slice::from_ref(&bad), &[0; 8]).expect("dict"),
            );
            for admit in [RunAdmit::EveryRun, RunAdmit::ConsistentColumns] {
                let config = RunGatherConfig { admit, ..EVERY_RUN };
                let (got, paths) = both(&fd, &b, &[0, 1, 2, 3, 4, 5, 6, 7], &config);
                assert_eq!((paths.listed, paths.general), (1, 0));
                let cols = &got.batch.cells().dyn_columns;
                assert_eq!(cols.len(), 1);
                assert_eq!(cols[0].name, "k");
                assert_eq!(cols[0].cells.len(), 2);
                assert!(got.batch.run_columns().is_empty());
            }
        }
    }

    /// The bytes of slot `slot` of the cell-tier column `name`.
    fn cell<'a>(got: &'a GatheredRuns, name: &str, slot: usize) -> &'a [u8] {
        let cols = &got.batch.cells().dyn_columns;
        let col = cols.iter().find(|c| c.name == name).expect("column");
        col.cells.bytes_at(slot).expect("byte column")
    }

    /// Stored string bytes no writer produces, in a plain page and in a
    /// dictionary of four entries, with and without an `attrs_raw` page: the
    /// row holding them has no cell, or the cell of its `attrs_raw` pair of
    /// the same name, and every other row its own value. `tier` is run-form
    /// from an entry other than its dictionary's first.
    #[test]
    fn a_non_utf8_string_is_absent_and_the_other_rows_keep_their_values() {
        let fd = fields(&[("k", FieldType::Str, 12), ("tier", FieldType::Str, 13)]);
        let values = [
            b"a".to_vec(),
            vec![0xff, 0xfe],
            b"c".to_vec(),
            b"d".to_vec(),
        ];
        let ids = [0u32, 1, 2, 3, 2, 0];
        let cells: Vec<Option<Vec<u8>>> = ids
            .iter()
            .map(|&i| Some(values[i as usize].clone()))
            .collect();
        let raw = |v: &str| canonical_attr_bytes(&[("k".into(), AttrValue::Str(v.into()))]);
        for col in [
            StrColumn::Plain(Arc::new(PlainColumn::from_cells(&cells).expect("plain"))),
            StrColumn::dict_for_test(&values, &ids).expect("dict"),
        ] {
            let mut b = block(&[0; 6], Vec::new());
            b.insert_str_column(12, col);
            let tiers = [b"bronze".to_vec(), b"gold".to_vec()];
            b.insert_str_column(13, StrColumn::dict_for_test(&tiers, &[1; 6]).expect("dict"));
            let (got, paths) = both(&fd, &b, &[0, 1, 2, 3, 4, 5], &EVERY_RUN);
            assert_eq!((paths.listed, paths.general), (1, 0));
            let k: Vec<&[u8]> = (0..5).map(|slot| cell(&got, "k", slot)).collect();
            assert_eq!(k, [b"a", b"c", b"d", b"c", b"a"]);
            assert!(!got.batch.cells().dyn_columns[0].validity.get(1));
            let tier = &got.batch.run_columns()[0];
            assert_eq!(tier.name(), "tier");
            assert_eq!(tier.values().bytes_at(0), Some(&b"gold"[..]));

            let pairs = [None, Some(raw("late")), None, Some(raw("dup")), None, None];
            let pairs = PlainColumn::from_cells(&pairs).expect("attrs_raw");
            b.insert_str_column(COL_ATTRS_RAW, StrColumn::Plain(Arc::new(pairs)));
            let (got, paths) = both(&fd, &b, &[0, 1, 2, 3, 4, 5], &EVERY_RUN);
            assert_eq!((paths.listed, paths.general), (0, 1));
            assert_eq!(cell(&got, "k", 1), b"late");
            let residuals = &got.batch.cells().residual_attrs;
            assert!(residuals[1].is_empty());
            assert_eq!(residuals[3], [("k".into(), AttrValue::Str("dup".into()))]);
        }
    }

    /// A `Bytes` column that starts in dictionary form and then takes a list
    /// and a map from `attrs_raw`, on rows its page is absent on: the column
    /// loses its dictionary and holds both nested originals beside their
    /// canonical bytes. A list on a row whose page cell is present is a
    /// residual. The writer gives the first `Bytes` value of a row the page
    /// cell, so it does not write such a block.
    #[test]
    fn a_dictionary_column_takes_nested_cells_from_attrs_raw() {
        let fd = fields(&[("y", FieldType::Bytes, 12)]);
        let mut b = block(&[0; 5], Vec::new());
        let values = [vec![0xff], b"b".to_vec()];
        let ids = [Some(1), Some(0), None, None, Some(1)];
        let col = StrColumn::dict_with_absent_for_test(&values, &ids).expect("dict");
        b.insert_str_column(12, col);
        let list = |i| AttrValue::List(vec![AttrValue::I64(i), AttrValue::F64(-0.0)]);
        let map = AttrValue::Map(vec![("a".into(), list(3)), ("b".into(), list(4))]);
        let raw = |v: &AttrValue| Some(canonical_attr_bytes(&[("y".into(), v.clone())]));
        let pairs = [None, raw(&list(1)), raw(&list(2)), raw(&map), None];
        let pairs = PlainColumn::from_cells(&pairs).expect("attrs_raw");
        b.insert_str_column(COL_ATTRS_RAW, StrColumn::Plain(Arc::new(pairs)));

        let (got, paths) = both(&fd, &b, &[0, 1, 2, 3, 4], &EVERY_RUN);
        assert_eq!((paths.listed, paths.general), (0, 1));
        let cells = got.batch.cells();
        assert!(cells.dyn_col_dicts.is_empty());
        let y = &cells.dyn_columns[0].cells;
        let y: Vec<AttrValue> = (0..y.len())
            .map(|slot| y.value(slot).expect("value"))
            .collect();
        let bytes = |v: &[u8]| AttrValue::Bytes(v.to_vec());
        assert_eq!(y, [bytes(b"b"), bytes(&[0xff]), list(2), map, bytes(b"b")]);
        assert_eq!(cells.residual_attrs[1], [("y".into(), list(1))]);
    }

    /// `body` and `severity_text` have no absent form: bytes that are not
    /// UTF-8 refuse the gather, as they refuse the record rebuild.
    #[test]
    fn a_non_utf8_body_or_severity_text_is_refused() {
        let fd = fields(&[]);
        let sd = streams();
        for id in [COL_BODY, COL_SEVERITY_TEXT] {
            let mut b = block(&[0; 4], Vec::new());
            let cells = [None, None, Some(vec![0xff]), None];
            let col = PlainColumn::from_cells(&cells).expect("plain");
            b.insert_str_column(id, StrColumn::Plain(Arc::new(col)));
            let plan = BlockPlan::new(&sd, &fd, &b);
            let refused = plan.gather_runs(&[0u32, 1, 2, 3], &EVERY_RUN).err();
            let rebuild = rebuild_record(&sd, &fd, &b, 2).err();
            for e in [refused, rebuild] {
                let e = e.expect("refused").to_string();
                assert!(e.contains("value not utf-8"), "column {id}: {e}");
            }
            let rest = plan.gather_runs(&[0u32, 1, 3], &EVERY_RUN);
            rest.expect("the other rows")
                .batch
                .validate()
                .expect("valid");
        }
    }

    /// The list a run's rows walk: directory order, though `late` is present
    /// before `early` in the run, with the run-form entry and the entry
    /// absent on the run's rows left out. The batch does not depend on the
    /// order, since each listed entry fills a column of its own, so the list
    /// is pinned here.
    #[test]
    fn a_runs_entries_are_listed_in_directory_order() {
        let fd = fields(&[
            ("absent", FieldType::I64, 10),
            ("early", FieldType::I64, 11),
            ("late", FieldType::I64, 12),
            ("run_form", FieldType::I64, 13),
        ]);
        let b = block(
            &[0, 1, 1, 1, 1, 0],
            vec![
                (10, vec![Some(1), None, None, None, None, Some(1)]),
                (11, vec![None, None, None, None, Some(1), None]),
                (12, vec![None, Some(1), Some(2), None, None, None]),
                (13, vec![Some(9); 6]),
            ],
        );
        let sd = streams();
        let plan = BlockPlan::new(&sd, &fd, &b);
        let mut listed = vec![7];
        plan.list_entries(&[1u32, 2, 3, 4], &[false, false, false, true], &mut listed);
        assert_eq!(listed, vec![1, 2]);
        both(&fd, &b, &[0, 1, 2, 3, 4, 5], &EVERY_RUN);
    }

    /// A gather of rows that are not consecutive in the block: the span also
    /// covers rows left out, so an entry present only on those is listed and
    /// gives no cell.
    #[test]
    fn a_run_over_scattered_rows_equals_the_general_gather() {
        let fd = fields(&[("a", FieldType::I64, 10), ("b", FieldType::I64, 11)]);
        let b = block(
            &[0; 8],
            vec![
                (
                    10,
                    vec![None, Some(1), None, Some(1), None, None, None, None],
                ),
                (
                    11,
                    vec![Some(3), None, Some(4), None, None, Some(5), None, Some(6)],
                ),
            ],
        );
        for rows in [&[0u32, 2, 5, 7][..], &[7, 5, 2, 0], &[4, 6], &[]] {
            let (got, paths) = both(&fd, &b, rows, &EVERY_RUN);
            assert_eq!((paths.listed, paths.general), (1, 0));
            assert!(got.batch.cells().dyn_columns.iter().all(|c| c.name == "b"));
        }
    }

    /// Every column shape's range test against a look at each row, over every
    /// range of a block past two presence words, ranges past its end included.
    #[test]
    fn a_presence_range_test_reads_exactly_its_rows() {
        let n = 131usize;
        for present in [
            &[][..],
            &[0],
            &[7, 8],
            &[63],
            &[64],
            &[127, 128],
            &[130],
            &[5, 70, 129],
        ] {
            let on: Vec<bool> = (0..n).map(|r| present.contains(&r)).collect();
            let ints: Vec<Option<i64>> = on.iter().map(|&p| p.then_some(0)).collect();
            let int_col = I64Column::from_options(&ints);
            let full = I64Column::from_options(&vec![Some(0); n]);
            let floats: Vec<Option<u64>> = on.iter().map(|&p| p.then_some(0)).collect();
            let bools: Vec<Option<bool>> = on.iter().map(|&p| p.then_some(false)).collect();
            let ids: Vec<Option<u32>> = on.iter().map(|&p| p.then_some(0)).collect();
            let dict = StrColumn::dict_with_absent_for_test(&[Vec::new()], &ids).expect("dict");
            let cells: Vec<Option<Vec<u8>>> = on.iter().map(|&p| p.then(Vec::new)).collect();
            let plain = StrColumn::Plain(Arc::new(PlainColumn::from_cells(&cells).expect("plain")));
            let mut bits = Validity::unset(n);
            present.iter().for_each(|&r| bits.set(r));
            for start in 0..n + 2 {
                for end in start..n + 3 {
                    let range = start..end;
                    let want = range.clone().any(|r| on.get(r) == Some(&true));
                    let what = format!("{present:?} {range:?}");
                    assert_eq!(bits.any_set_in(&range), want, "{what}");
                    for cells in [
                        EntryCells::I64(&int_col),
                        EntryCells::F64(&floats),
                        EntryCells::Bool(&bools),
                        EntryCells::Str(&dict),
                        EntryCells::Str(&plain),
                    ] {
                        assert_eq!(cells.any_in(&range), want, "{what}");
                    }
                    assert_eq!(
                        EntryCells::I64(&full).any_in(&range),
                        start < end && start < n,
                        "{what}"
                    );
                }
            }
        }
    }
}
