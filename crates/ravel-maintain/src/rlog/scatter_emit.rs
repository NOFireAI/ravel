//! Part cuts and declared statistics for the one-pass scatter route, computed
//! from columnar rows (issue #3853, phase 4; ADR-3853, scatter amendment S3).
//!
//! The row path closes an L1 part on [`PartBuilder::estimate`], the sum of
//! [`estimate_record`] over the part's rebuilt records, and stamps the part
//! from [`DeclaredStatAccum::observe_record`] over the same records. The
//! scatter route holds gathered [`ColumnarLogBatch`] rows instead, so this
//! module reproduces both from the columns: [`row_estimates`] gives every
//! row's [`estimate_record`] figure, [`DeclaredStatAccum::observe_batch`]
//! leaves the fold in the state per-record folding leaves it, and
//! [`ColumnarPartBuilder`] closes each part at the row [`PartSink`] closes it
//! at and encodes it with [`RlogWriter::push_columnar`] on the writer
//! [`PartBuilder::configured_writer`] returns.
//!
//! The scatter build holds [`RunLogBatch`] rows, whose constant sets carry a
//! cell once per run. [`run_row_estimates`] gives the same per-row figures
//! as [`row_estimates`] of the expansion, taking a set's byte sum and cell
//! count once per set, and [`DeclaredRuns`] leaves every declared column's
//! running statistics where [`DeclaredCells`] over the expansion leaves
//! them, folding a stretch of rows
//! that share a set and a stream, with no other declared occurrence, once.
//!
//! Two shapes are refused with [`ScatterIneligible`] rather than
//! approximated:
//!
//! - A stored-size target below the memory split target. There the row path
//!   closes a part on an exact-encode probe of its buffered records, which a
//!   columnar part does not run. At or above the memory target the probe
//!   cannot fire, because a part's payload proxy is no larger than its heap
//!   estimate (the `const` assertions beside [`estimate_stored_record`]).
//! - A row in which an `attrs_raw` occurrence of a declared column was moved
//!   into a column cell by the gather (the source object overflowed its
//!   dynamic-column cap) while the row holds another occurrence of that name.
//!   The record layer resolves the name to its last occurrence, and the
//!   gathered row no longer records where the moved one stood.
//!
//! The scatter build calls [`run_row_estimates`] and [`DeclaredRuns`], and
//! returns [`ScatterError`]. [`ColumnarPartBuilder`], [`ScatterRows`] and
//! [`DeclaredStatAccum::observe_batch`] have no production caller, and
//! neither have [`row_estimates`] and [`DeclaredCells`]: those two are the
//! oracles the run-form tests check [`run_row_estimates`] and
//! [`DeclaredRuns`] against over the expansion of each run batch, row by
//! row and cut by cut.
#![cfg_attr(not(test), allow(dead_code))]

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use ravel_logseg::key_index::KeyType;
use ravel_logseg::writer::{ObjectIdentity, WriteStats};
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, DynCells, DynColumn, LogSegError, LogStreamId, RlogWriter,
    RowBlock, RunLogBatch,
};
use ravel_types::declared_stats::{DeclaredStatType, DeclaredStatValue};

use super::{
    ATTR_SLOT_BYTES, BodyCellCharge, ColumnAccum, DeclaredSchema, DeclaredStatAccum, PartBuilder,
    PartWriterSettings, PendingValue, RECORD_SLOT_BYTES, RangeCutter, Running, RunningValue,
    alloc_estimate, attr_value_estimate,
};
#[cfg(doc)]
use super::{PartSink, estimate_record, estimate_stored_record};
use crate::error::MaintainError;

/// A shape on which the columnar answer could differ from the row path's, so
/// the scatter route declines it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(super) enum ScatterIneligible {
    /// The stored-size target sits below the memory split target, where the
    /// row path closes parts on an exact-encode probe.
    #[error("stored-size target {stored_target} is below the memory split target {memory_target}")]
    StoredTargetBelowMemory {
        stored_target: u64,
        memory_target: u64,
    },
    /// Gathered row `row` holds an overflowed occurrence of declared column
    /// `name` that the gather moved into a column cell, beside another
    /// occurrence of the same name.
    #[error("row {row} holds an overflowed occurrence of declared column {name:?} beside another")]
    MovedDeclaredOccurrence { row: usize, name: String },
}

/// Why a scatter-route call failed: an ineligible shape, or an error the row
/// path would report too.
#[derive(Debug, thiserror::Error)]
pub(super) enum ScatterError {
    #[error("scatter route not eligible: {0}")]
    Ineligible(#[from] ScatterIneligible),
    /// The rows were checked against a different [`DeclaredSchema`] from the
    /// one they are folded or joined with, so their eligibility says nothing
    /// about the occurrences this fold resolves.
    #[error("columnar rows were checked against a different declared schema")]
    SchemaMismatch,
    #[error(transparent)]
    Maintain(#[from] MaintainError),
}

impl From<LogSegError> for ScatterError {
    fn from(e: LogSegError) -> Self {
        ScatterError::Maintain(e.into())
    }
}

fn invariant(msg: String) -> ScatterError {
    ScatterError::Maintain(MaintainError::Invariant(msg))
}

/// Gathered rows whose occurrences of `schema`'s declared columns resolve,
/// column by column, to the occurrence the rebuilt record resolves them to.
/// The property holds for `schema` only, so the rows carry it, and every fold
/// or join refuses rows checked against another schema with
/// [`ScatterError::SchemaMismatch`]. Built only by [`Self::gather`], and kept
/// so by [`Self::slice`] and [`Self::append`], which move whole rows.
///
/// Schemas compare by [`Arc::ptr_eq`]: a merge builds one schema and shares
/// it through an [`Arc`] with every part, and nothing mutates it behind the
/// [`Arc`], so the same pointer means the same columns, types and fallbacks.
/// A separately built schema with equal contents is refused, which declines
/// the route rather than stamping.
#[derive(Clone)]
pub(super) struct ScatterRows {
    batch: ColumnarLogBatch,
    schema: Arc<DeclaredSchema>,
}

impl std::fmt::Debug for ScatterRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScatterRows")
            .field("batch", &self.batch)
            .field("schema", &Arc::as_ptr(&self.schema))
            .finish()
    }
}

impl ScatterRows {
    /// The surviving rows `range` of `block` ([`RowBlock::gather`]), refused
    /// with [`ScatterIneligible::MovedDeclaredOccurrence`] when a row is the
    /// shape the module docs describe.
    ///
    /// A block with no `attrs_raw` page costs nothing beyond the gather. A
    /// block with one decodes each row's `attrs_raw` a second time: every
    /// pair the gather did not keep as a residual it moved into a column, so
    /// a declared name with more `attrs_raw` pairs than residuals was moved.
    pub(super) fn gather(
        block: &RowBlock,
        range: Range<usize>,
        declared: &Arc<DeclaredSchema>,
    ) -> Result<Self, ScatterError> {
        let batch = block.gather(range.clone())?;
        let schema = Arc::clone(declared);
        let view = block.view();
        if declared.index.is_empty() || !view.has_attrs_raw_page() {
            return Ok(Self { batch, schema });
        }
        let mut pairs: Vec<(String, AttrValue)> = Vec::new();
        for (row, i) in range.enumerate() {
            pairs.clear();
            view.decode_attrs_raw_into(i, &mut pairs)?;
            let residuals = batch.residual_attrs.get(row).map_or(&[][..], Vec::as_slice);
            if pairs.len() == residuals.len() {
                continue;
            }
            let mut excess: HashMap<&str, i64> = HashMap::new();
            for (name, _) in &pairs {
                if declared.index.contains_key(name.as_str()) {
                    *excess.entry(name.as_str()).or_default() += 1;
                }
            }
            for (name, _) in residuals {
                if let Some(n) = excess.get_mut(name.as_str()) {
                    *n -= 1;
                }
            }
            for (name, moved) in &excess {
                if *moved <= 0 {
                    continue;
                }
                let cells = batch
                    .dyn_columns
                    .iter()
                    .filter(|c| c.name == *name && c.validity.get(row))
                    .count();
                let others = residuals.iter().filter(|(n, _)| n == name).count();
                if cells + others > 1 {
                    return Err(ScatterIneligible::MovedDeclaredOccurrence {
                        row,
                        name: (*name).to_string(),
                    }
                    .into());
                }
            }
        }
        Ok(Self { batch, schema })
    }

    /// Rows `range`, in order ([`ColumnarLogBatch::slice`]), checked against
    /// the same schema.
    pub(super) fn slice(&self, range: Range<usize>) -> Result<Self, ScatterError> {
        Ok(Self {
            batch: self.batch.slice(range)?,
            schema: Arc::clone(&self.schema),
        })
    }

    /// Append `other`'s rows after this batch's ([`ColumnarLogBatch::append`]).
    /// Refused with [`ScatterError::SchemaMismatch`], leaving `self`
    /// unchanged, when `other` was checked against another schema.
    pub(super) fn append(&mut self, other: &ScatterRows) -> Result<(), ScatterError> {
        self.check_schema(&other.schema)?;
        Ok(self.batch.append(&other.batch)?)
    }

    /// Ok when these rows were checked against `schema`.
    fn check_schema(&self, schema: &Arc<DeclaredSchema>) -> Result<(), ScatterError> {
        if Arc::ptr_eq(&self.schema, schema) {
            Ok(())
        } else {
            Err(ScatterError::SchemaMismatch)
        }
    }

    pub(super) fn len(&self) -> usize {
        self.batch.num_rows
    }
}

/// The heap a cell's value owns, as [`attr_value_estimate`] charges the
/// value the rebuilt record holds there: the original `List` or `Map` for a
/// nested `Bytes` cell.
fn cell_estimate(cells: &DynCells, slot: usize) -> Result<u64, ScatterError> {
    let missing = || invariant(format!("dynamic column has no cell {slot}"));
    Ok(match cells {
        DynCells::Str(v) => {
            if slot >= v.len() {
                return Err(missing());
            }
            alloc_estimate(v.get(slot).len() as u64)
        }
        DynCells::Bytes(b) => match b.nested_at(slot) {
            Some(original) => attr_value_estimate(original),
            None => {
                if slot >= b.values.len() {
                    return Err(missing());
                }
                alloc_estimate(b.values.get(slot).len() as u64)
            }
        },
        DynCells::I64(_) | DynCells::F64(_) | DynCells::Bool(_) => {
            if slot >= cells.len() {
                return Err(missing());
            }
            0
        }
    })
}

/// Row `i`'s [`estimate_record`] figure for the record the reader rebuilds
/// from row `i` of `batch`, without building it. `stream_blob_lens[r]` is
/// the length of stream `r`'s STREAM_DIR blob, parallel to
/// `batch.stream_ids`.
///
/// The estimate is a sum of per-attribute terms plus a term for the
/// attribute count, so the order the batch lists a row's cells and residuals
/// in does not change it.
pub(super) fn row_estimates(
    batch: &ColumnarLogBatch,
    stream_blob_lens: &[usize],
) -> Result<Vec<u64>, ScatterError> {
    let (mut est, attr_counts) = row_terms(batch, stream_blob_lens)?;
    add_slot_terms(&mut est, &attr_counts);
    Ok(est)
}

/// [`row_estimates`] of [`RunLogBatch::to_columnar`] of `batch`, without
/// expanding it. A constant set's byte sum and cell count are taken once per
/// set and added to every row of each run that names it; the attribute slot
/// term, which is not linear in the cell count, is then taken per row over
/// the row's cell-tier, residual and set cells together.
pub(super) fn run_row_estimates(
    batch: &RunLogBatch,
    stream_blob_lens: &[usize],
) -> Result<Vec<u64>, ScatterError> {
    let (mut est, mut attr_counts) = row_terms(batch.cells(), stream_blob_lens)?;
    let mut sets: Vec<(u64, u64)> = Vec::with_capacity(batch.num_sets());
    for s in 0..batch.num_sets() {
        let mut bytes = 0u64;
        let pairs = batch.set(s);
        for &(c, entry) in pairs {
            let column = batch
                .run_columns()
                .get(c as usize)
                .ok_or_else(|| invariant(format!("set {s} names run column {c}")))?;
            bytes = bytes
                .saturating_add(alloc_estimate(column.name().len() as u64))
                .saturating_add(cell_estimate(column.values(), entry as usize)?);
        }
        sets.push((bytes, pairs.len() as u64));
    }
    for k in 0..batch.num_runs() {
        let Some((rows, s)) = batch.run(k) else {
            break;
        };
        let &(bytes, cells) = sets
            .get(s as usize)
            .ok_or_else(|| invariant(format!("run {k} names set {s}")))?;
        if cells == 0 {
            continue;
        }
        let (Some(est), Some(counts)) = (est.get_mut(rows.clone()), attr_counts.get_mut(rows))
        else {
            return Err(invariant(format!("run {k} passes the batch's rows")));
        };
        for (e, count) in est.iter_mut().zip(counts) {
            *e = e.saturating_add(bytes);
            *count += cells;
        }
    }
    add_slot_terms(&mut est, &attr_counts);
    Ok(est)
}

/// The attribute slot term of each row, added last: one allocation of
/// `count * ATTR_SLOT_BYTES` over all of a row's attributes.
fn add_slot_terms(est: &mut [u64], attr_counts: &[u64]) {
    for (e, &count) in est.iter_mut().zip(attr_counts) {
        *e = e.saturating_add(alloc_estimate(count.saturating_mul(ATTR_SLOT_BYTES)));
    }
}

/// Every term of [`row_estimates`] but the slot term, and each row's
/// attribute count, over the batch's residuals and dynamic column cells.
fn row_terms(
    batch: &ColumnarLogBatch,
    stream_blob_lens: &[usize],
) -> Result<(Vec<u64>, Vec<u64>), ScatterError> {
    let n = batch.num_rows;
    if stream_blob_lens.len() != batch.stream_ids.len() {
        return Err(invariant(format!(
            "{} stream blob lengths for {} streams",
            stream_blob_lens.len(),
            batch.stream_ids.len()
        )));
    }
    if batch.stream_refs.len() != n
        || batch.residual_attrs.len() != n
        || batch.severity_text.len() != n
        || batch.body.len() != n
    {
        return Err(invariant(format!(
            "batch of {n} rows has short row columns"
        )));
    }
    let mut est = Vec::with_capacity(n);
    let mut attr_counts: Vec<u64> = Vec::with_capacity(n);
    for row in 0..n {
        let stream_ref = batch.stream_refs[row] as usize;
        let blob_len = stream_blob_lens
            .get(stream_ref)
            .ok_or_else(|| invariant(format!("row {row} names stream {stream_ref}")))?;
        let mut e = RECORD_SLOT_BYTES;
        e = e.saturating_add(alloc_estimate(*blob_len as u64));
        e = e.saturating_add(alloc_estimate(batch.severity_text.get(row).len() as u64));
        e = e.saturating_add(alloc_estimate(batch.body.get(row).len() as u64));
        let residuals = &batch.residual_attrs[row];
        for (k, v) in residuals {
            e = e.saturating_add(alloc_estimate(k.len() as u64));
            e = e.saturating_add(attr_value_estimate(v));
        }
        est.push(e);
        attr_counts.push(residuals.len() as u64);
    }
    for col in &batch.dyn_columns {
        let key = alloc_estimate(col.name.len() as u64);
        let mut slot = 0usize;
        for row in 0..n {
            if !col.validity.get(row) {
                continue;
            }
            let cell = cell_estimate(&col.cells, slot)?;
            est[row] = est[row].saturating_add(key).saturating_add(cell);
            attr_counts[row] += 1;
            slot += 1;
        }
    }
    Ok((est, attr_counts))
}

/// One batch's declared columns under `schema`, walked one row at a time in
/// row order: the cursor a [`DeclaredStatAccum`] over that schema folds rows
/// from. The caller answers for the batch having been gathered under
/// `schema`: [`ScatterRows`] carries that pairing, and the build stage passes
/// the one schema its merge holds.
pub(super) struct DeclaredCells<'a> {
    batch: &'a ColumnarLogBatch,
    /// `(declared column index, dynamic column, next cell slot)` for every
    /// dynamic column whose name is declared, in FIELD_DIR order
    /// (`(name bytes, type byte)`), the order the rebuilt record lists their
    /// occurrences in.
    cols: Vec<(usize, &'a DynColumn, usize)>,
    next_row: usize,
}

impl<'a> DeclaredCells<'a> {
    pub(super) fn new(schema: &DeclaredSchema, batch: &'a ColumnarLogBatch) -> Self {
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
    pub(super) fn observe_next(
        &mut self,
        accum: &mut DeclaredStatAccum,
    ) -> Result<(), ScatterError> {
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

/// One occurrence of a declared name on a row: the declared column, the
/// occurrence's type byte, and its value.
type Occurrence = (usize, u8, PendingValue);

/// [`DeclaredCells`] over a [`RunLogBatch`]: rows folded in row order leave
/// each declared column's running statistics in an accumulator where
/// [`DeclaredCells`] over [`RunLogBatch::to_columnar`] leaves them, without
/// expanding the batch. A set's declared occurrences are
/// resolved once per set. A stretch of consecutive rows folded into one
/// accumulator that carry one set, belong to one stream and hold no declared
/// occurrence in the cell tier or the residuals is folded once, with its row
/// count; every other row is folded on its own.
pub(super) struct DeclaredRuns<'a> {
    batch: &'a RunLogBatch,
    /// `(declared column index, type byte, dynamic column, next cell slot)`
    /// for every cell-tier dynamic column whose name is declared.
    cols: Vec<(usize, u8, &'a DynColumn, usize)>,
    /// Per set, its declared occurrences, one per declared column: the
    /// highest type byte of that name, which FIELD_DIR order lists last.
    sets: Vec<Vec<Occurrence>>,
    /// The run holding `next_row`, or a run before it.
    run: usize,
    next_row: usize,
    /// One row's occurrences, reused.
    scratch: Vec<Occurrence>,
}

/// The value of a declared occurrence at cell `at` of `cells`.
fn pending_at(cells: &DynCells, at: usize) -> Option<PendingValue> {
    match cells {
        DynCells::I64(v) => v.get(at).map(|v| PendingValue::I64(*v)),
        DynCells::Bool(v) => v.get(at).map(|b| PendingValue::Bool(*b)),
        cells => (at < cells.len()).then_some(PendingValue::Other),
    }
}

impl<'a> DeclaredRuns<'a> {
    pub(super) fn new(
        schema: &DeclaredSchema,
        batch: &'a RunLogBatch,
    ) -> Result<Self, ScatterError> {
        let cols = batch
            .cells()
            .dyn_columns
            .iter()
            .filter_map(|c| {
                let i = *schema.index.get(c.name.as_str())?;
                Some((i, c.field_type.to_u8(), c, 0))
            })
            .collect();
        let mut sets = Vec::with_capacity(batch.num_sets());
        for s in 0..batch.num_sets() {
            let mut found: Vec<Occurrence> = Vec::new();
            for &(c, entry) in batch.set(s) {
                let column = batch
                    .run_columns()
                    .get(c as usize)
                    .ok_or_else(|| invariant(format!("set {s} names run column {c}")))?;
                let Some(&i) = schema.index.get(column.name()) else {
                    continue;
                };
                let value = pending_at(column.values(), entry as usize).ok_or_else(|| {
                    invariant(format!(
                        "run column {:?} has no entry {entry}",
                        column.name()
                    ))
                })?;
                found.push((i, column.field_type().to_u8(), value));
            }
            found.sort_by_key(|&(i, ty, _)| (i, ty));
            let mut resolved: Vec<Occurrence> = Vec::with_capacity(found.len());
            for o in found {
                match resolved.last_mut() {
                    Some(last) if last.0 == o.0 => *last = o,
                    _ => resolved.push(o),
                }
            }
            sets.push(resolved);
        }
        Ok(Self {
            batch,
            cols,
            sets,
            run: 0,
            next_row: 0,
            scratch: Vec::new(),
        })
    }

    /// Fold rows `rows`, the next rows not yet folded, into `accum`.
    pub(super) fn observe_rows(
        &mut self,
        accum: &mut DeclaredStatAccum,
        rows: Range<usize>,
    ) -> Result<(), ScatterError> {
        if rows.start != self.next_row || rows.end > self.batch.num_rows() {
            return Err(invariant(format!(
                "declared fold of rows {rows:?} at row {} of {}",
                self.next_row,
                self.batch.num_rows()
            )));
        }
        let cells = self.batch.cells();
        let fold = !accum.cols.is_empty();
        // `(set, stream ref, rows)` of the stretch not yet folded.
        let mut pending: Option<(u32, u32, u64)> = None;
        for row in rows.clone() {
            let set = loop {
                match self.batch.run(self.run) {
                    Some((r, s)) if r.end > row => break s,
                    Some(_) => self.run += 1,
                    None => return Err(invariant(format!("row {row} is in no run"))),
                }
            };
            self.scratch.clear();
            for (i, ty, col, slot) in &mut self.cols {
                if !col.validity.get(row) {
                    continue;
                }
                let at = *slot;
                *slot += 1;
                let value = pending_at(&col.cells, at)
                    .ok_or_else(|| invariant(format!("column {:?} has no cell {at}", col.name)))?;
                self.scratch.push((*i, *ty, value));
            }
            if !fold {
                continue;
            }
            let stream_ref = *cells
                .stream_refs
                .get(row)
                .ok_or_else(|| invariant(format!("row {row} has no stream")))?;
            let residuals = cells
                .residual_attrs
                .get(row)
                .ok_or_else(|| invariant(format!("row {row} has no residual list")))?;
            let schema = &accum.schema;
            let declared_residual = residuals
                .iter()
                .any(|(name, _)| schema.index.contains_key(name.as_str()));
            if self.scratch.is_empty() && !declared_residual {
                match &mut pending {
                    Some((s, r, count)) if *s == set && *r == stream_ref => *count += 1,
                    _ => {
                        if let Some(p) = pending.take() {
                            self.fold_stretch(accum, p)?;
                        }
                        pending = Some((set, stream_ref, 1));
                    }
                }
                continue;
            }
            if let Some(p) = pending.take() {
                self.fold_stretch(accum, p)?;
            }
            let set_occurrences = self
                .sets
                .get(set as usize)
                .ok_or_else(|| invariant(format!("row {row} names set {set}")))?;
            self.scratch.extend_from_slice(set_occurrences);
            self.scratch.sort_by_key(|&(i, ty, _)| (i, ty));
            let stream_id = stream_of(cells, stream_ref)?;
            let schema = Arc::clone(&accum.schema);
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
            let occurrences = self.scratch.iter().map(|&(i, _, v)| (i, v));
            fold_occurrences(accum, occurrences.chain(residual_winners), stream_id, 1);
        }
        if let Some(p) = pending.take() {
            self.fold_stretch(accum, p)?;
        }
        self.next_row = rows.end;
        Ok(())
    }

    /// Fold `rows` rows of set `set` and stream ref `stream_ref`, none
    /// holding a declared occurrence outside the set, at once.
    fn fold_stretch(
        &self,
        accum: &mut DeclaredStatAccum,
        (set, stream_ref, rows): (u32, u32, u64),
    ) -> Result<(), ScatterError> {
        let occurrences = self
            .sets
            .get(set as usize)
            .ok_or_else(|| invariant(format!("a run names set {set}")))?;
        let stream_id = stream_of(self.batch.cells(), stream_ref)?;
        fold_occurrences(
            accum,
            occurrences.iter().map(|&(i, _, v)| (i, v)),
            stream_id,
            rows,
        );
        Ok(())
    }
}

fn stream_of(batch: &ColumnarLogBatch, stream_ref: u32) -> Result<LogStreamId, ScatterError> {
    batch
        .stream_ids
        .get(stream_ref as usize)
        .copied()
        .ok_or_else(|| invariant(format!("stream ref {stream_ref} past the batch's streams")))
}

/// Fold `rows` identical rows of stream `stream_id` into `accum`, each
/// holding `occurrences` in record order, last occurrence of a name winning,
/// as [`DeclaredStatAccum::observe_record`] folds each of them.
fn fold_occurrences(
    accum: &mut DeclaredStatAccum,
    occurrences: impl Iterator<Item = (usize, PendingValue)>,
    stream_id: LogStreamId,
    rows: u64,
) {
    let DeclaredStatAccum {
        schema,
        cols,
        touched,
        epoch,
    } = accum;
    *epoch += 1;
    touched.clear();
    for (i, value) in occurrences {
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
            (DeclaredStatType::I64, Some(PendingValue::I64(v))) => observe_i64(c, v, rows),
            (DeclaredStatType::Bool, Some(PendingValue::Bool(b))) => observe_bool(c, b, rows),
            _ => {}
        }
    }
    for (i, value) in schema.fallbacks_for(stream_id) {
        let Some(c) = cols.get_mut(*i) else {
            continue;
        };
        if c.mention_epoch == *epoch {
            continue;
        }
        match value {
            DeclaredStatValue::I64(v) => observe_i64(c, *v, rows),
            DeclaredStatValue::Bool(b) => observe_bool(c, *b, rows),
        }
    }
}

/// `rows` observations of `v`, as many [`Running::observe`] calls leave it.
fn observe_i64(c: &mut ColumnAccum, v: i64, rows: u64) {
    if rows == 0 {
        return;
    }
    let run = c.i64_run.get_or_insert_with(|| {
        let mut run = Running::start(v);
        run.non_null = 0;
        run.zero_count = 0;
        run.sum = 0;
        run
    });
    run.min = run.min.min(v);
    run.max = run.max.max(v);
    run.non_null += rows;
    if v.is_zero() {
        run.zero_count += rows;
    }
    run.sum += i128::from(v) * i128::from(rows);
}

/// `rows` observations of `b`, as many [`Running::observe`] calls leave it.
fn observe_bool(c: &mut ColumnAccum, b: bool, rows: u64) {
    if rows == 0 {
        return;
    }
    let run = c.bool_run.get_or_insert_with(|| {
        let mut run = Running::start(b);
        run.non_null = 0;
        run.zero_count = 0;
        run
    });
    run.min = run.min.min(b);
    run.max = run.max.max(b);
    run.non_null += rows;
    if b.is_zero() {
        run.zero_count += rows;
    }
}

impl DeclaredStatAccum {
    /// Fold every row of `rows`, leaving the accumulator in the state
    /// [`Self::observe_record`] over each row's rebuilt record, in row order,
    /// leaves it. Refused with [`ScatterError::SchemaMismatch`], before any
    /// row is folded, when `rows` were checked against another schema.
    pub(super) fn observe_batch(&mut self, rows: &ScatterRows) -> Result<(), ScatterError> {
        rows.check_schema(&self.schema)?;
        let mut cells = DeclaredCells::new(&rows.schema, &rows.batch);
        for _ in 0..rows.len() {
            cells.observe_next(self)?;
        }
        Ok(())
    }
}

/// The part a [`ColumnarPartBuilder`] is filling.
struct OpenColumnarPart {
    writer: RlogWriter,
    estimate: u64,
    rows: u64,
    first_stream_id: Option<LogStreamId>,
    last_stream_id: Option<LogStreamId>,
    min_ts_ns: i64,
    max_ts_ns: i64,
    declared_accum: DeclaredStatAccum,
}

/// What [`PartSink`]'s flush hands `finalize_part` for a part besides its
/// object, plus the counts the footer also records.
pub(super) struct ColumnarPartMeta {
    pub(super) part_index: u32,
    /// The part's inclusive stream-id bounds, as [`PartBuilder`] keeps them.
    pub(super) first_stream_id: Option<LogStreamId>,
    pub(super) last_stream_id: Option<LogStreamId>,
    pub(super) rows: u64,
    pub(super) min_ts_ns: i64,
    pub(super) max_ts_ns: i64,
    /// Sum of [`row_estimates`] over the part's rows.
    pub(super) estimate: u64,
    pub(super) declared_accum: DeclaredStatAccum,
}

/// A part a [`ColumnarPartBuilder`] closed, not yet encoded.
pub(super) struct ClosedColumnarPart {
    pub(super) meta: ColumnarPartMeta,
    writer: RlogWriter,
}

impl ClosedColumnarPart {
    /// Encode the part as [`PartBuilder`]'s encode does.
    pub(super) fn encode(
        self,
        input_set_hash: &[u8; 32],
    ) -> Result<(Vec<u8>, WriteStats, ColumnarPartMeta)> {
        let (object, stats) = self.writer.finish_compacted_with_stats(
            1,
            input_set_hash.to_vec(),
            self.meta.part_index,
        )?;
        Ok((object, stats, self.meta))
    }
}

type Result<T, E = MaintainError> = std::result::Result<T, E>;

/// [`PartSink`]'s part cutting over columnar rows: the same memory split
/// target, the same [`RangeCutter`], the same part numbering, and the same
/// per-part estimate, stream bounds and declared-stat fold, advanced one row
/// at a time so a part closes at the row the row path closes it at, inside a
/// batch when that is where the target falls.
///
/// Rows arrive in the merge's emission order: each stream's rows
/// contiguously, streams one after another. A row whose stream differs from
/// the row before it ends the earlier stream as [`Self::end_stream`] does,
/// so a batch may span streams; the caller may also call
/// [`Self::end_stream`] itself, and a second call with no row between is a
/// no-op, as a sink's end of an empty stream is.
///
/// Not wired: no memory tracker and no read gate, and closed parts are
/// returned for the caller to encode.
pub(super) struct ColumnarPartBuilder {
    identity: ObjectIdentity,
    indexed_fields: Vec<String>,
    key_index_fields: Vec<(String, KeyType)>,
    declared: Arc<DeclaredSchema>,
    writer: Arc<PartWriterSettings>,
    memory_target: u64,
    range: Option<RangeCutter>,
    part_index: u32,
    /// The stream of the last row pushed since the last end of stream.
    open_stream: Option<LogStreamId>,
    current: Option<OpenColumnarPart>,
    closed: Vec<ClosedColumnarPart>,
}

impl ColumnarPartBuilder {
    /// A builder over [`PartBuilder::new`]'s inputs plus the sink's targets,
    /// cutter and first part index. Refused with
    /// [`ScatterIneligible::StoredTargetBelowMemory`] when `stored_target <
    /// memory_target`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        identity: &ObjectIdentity,
        indexed_fields: &[String],
        key_index_fields: &[(String, KeyType)],
        declared: Arc<DeclaredSchema>,
        writer: Arc<PartWriterSettings>,
        memory_target: u64,
        stored_target: u64,
        range: Option<RangeCutter>,
        part_index: u32,
    ) -> Result<Self, ScatterError> {
        if stored_target < memory_target {
            return Err(ScatterIneligible::StoredTargetBelowMemory {
                stored_target,
                memory_target,
            }
            .into());
        }
        Ok(Self {
            identity: *identity,
            indexed_fields: indexed_fields.to_vec(),
            key_index_fields: key_index_fields.to_vec(),
            declared,
            writer,
            memory_target,
            range,
            part_index,
            open_stream: None,
            current: None,
            closed: Vec::new(),
        })
    }

    /// Push every row of `rows`, closing a part at each row whose estimate
    /// takes the part to the memory split target. Refused with
    /// [`ScatterError::SchemaMismatch`], before any row is counted, when
    /// `rows` were checked against another schema than the builder's.
    pub(super) fn push_rows(&mut self, rows: &ScatterRows) -> Result<(), ScatterError> {
        rows.check_schema(&self.declared)?;
        let batch = &rows.batch;
        let n = batch.num_rows;
        if n == 0 {
            return Ok(());
        }
        if batch.ts_ns.len() != n {
            return Err(invariant(format!(
                "batch of {n} rows has short row columns"
            )));
        }
        let blob_lens: Vec<usize> = batch.stream_attrs.iter().map(Vec::len).collect();
        let estimates = row_estimates(batch, &blob_lens)?;
        let charge = BodyCellCharge::new(&self.writer.body_paths);
        let mut cells = DeclaredCells::new(&rows.schema, &rows.batch);
        // Rows `start..` are counted into the open part but not yet in its
        // writer.
        let mut start = 0;
        for (row, &estimate) in estimates.iter().enumerate() {
            let stream_id = batch
                .stream_refs
                .get(row)
                .and_then(|&r| batch.stream_ids.get(r as usize))
                .copied()
                .ok_or_else(|| invariant(format!("row {row} has no stream")))?;
            if self.open_stream.is_some_and(|s| s != stream_id) {
                self.write_rows(rows, start..row)?;
                start = row;
                self.end_stream()?;
            }
            let body_cells = charge.heap(batch.body.get(row));
            let part = self.open_part()?;
            part.estimate = part
                .estimate
                .saturating_add(estimate)
                .saturating_add(body_cells);
            part.rows += 1;
            part.first_stream_id =
                Some(part.first_stream_id.map_or(stream_id, |m| m.min(stream_id)));
            part.last_stream_id = Some(part.last_stream_id.map_or(stream_id, |m| m.max(stream_id)));
            let ts = batch.ts_ns[row];
            if part.rows == 1 {
                part.min_ts_ns = ts;
                part.max_ts_ns = ts;
            } else {
                part.min_ts_ns = part.min_ts_ns.min(ts);
                part.max_ts_ns = part.max_ts_ns.max(ts);
            }
            cells.observe_next(&mut part.declared_accum)?;
            let over_memory = part.estimate >= self.memory_target;
            self.open_stream = Some(stream_id);
            if over_memory {
                self.write_rows(rows, start..row + 1)?;
                start = row + 1;
                self.close_part()?;
            }
        }
        self.write_rows(rows, start..n)
    }

    /// Mark the end of one stream's rows, as [`PartSink`]'s `end_stream`
    /// does: when that closes the open range, the part in progress closes and
    /// the next part is numbered from the new range's first index.
    pub(super) fn end_stream(&mut self) -> Result<(), ScatterError> {
        self.open_stream = None;
        let Some(cutter) = self.range.as_mut() else {
            return Ok(());
        };
        if !cutter.end_stream() {
            return Ok(());
        }
        let cutter = *cutter;
        if self.current.as_ref().is_some_and(|p| p.rows > 0) {
            self.close_part()?;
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

    /// Close the trailing part and return every closed part in order, after
    /// the check [`PartSink`]'s finish makes: a cutter must have seen the
    /// records its windows were drawn for.
    pub(super) fn finish(mut self) -> Result<Vec<ClosedColumnarPart>, ScatterError> {
        if let Some(cutter) = &self.range
            && cutter.emitted != cutter.end
        {
            return Err(invariant(format!(
                "a columnar part builder cutting ranges emitted through record {} of the {} \
                 its windows were drawn for",
                cutter.emitted, cutter.end
            )));
        }
        if self.current.as_ref().is_some_and(|p| p.rows > 0) {
            self.close_part()?;
        }
        Ok(self.closed)
    }

    /// The open part, opened first if none is, after the cutter's window
    /// check and its count of the row about to join it.
    fn open_part(&mut self) -> Result<&mut OpenColumnarPart, ScatterError> {
        if self.current.is_none() {
            if let Some(cutter) = &self.range
                && u64::from(self.part_index) >= cutter.open_limit()
            {
                return Err(cutter.refusal(u64::from(self.part_index)).into());
            }
            self.current = Some(OpenColumnarPart {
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
                min_ts_ns: 0,
                max_ts_ns: 0,
                declared_accum: DeclaredStatAccum::new(Arc::clone(&self.declared)),
            });
        }
        if let Some(cutter) = self.range.as_mut() {
            cutter.push();
        }
        self.current
            .as_mut()
            .ok_or_else(|| invariant("no open part".to_string()))
    }

    /// Hand rows `range` of `rows` to the open part's writer.
    fn write_rows(&mut self, rows: &ScatterRows, range: Range<usize>) -> Result<(), ScatterError> {
        if range.is_empty() {
            return Ok(());
        }
        let Some(part) = self.current.as_mut() else {
            return Err(invariant(format!("rows {range:?} have no open part")));
        };
        part.writer.push_columnar(rows.batch.slice(range)?)?;
        Ok(())
    }

    fn close_part(&mut self) -> Result<(), ScatterError> {
        let Some(part) = self.current.take() else {
            return Ok(());
        };
        self.closed.push(ClosedColumnarPart {
            meta: ColumnarPartMeta {
                part_index: self.part_index,
                first_stream_id: part.first_stream_id,
                last_stream_id: part.last_stream_id,
                rows: part.rows,
                min_ts_ns: part.min_ts_ns,
                max_ts_ns: part.max_ts_ns,
                estimate: part.estimate,
                declared_accum: part.declared_accum,
            },
            writer: part.writer,
        });
        self.part_index = self
            .part_index
            .checked_add(1)
            .ok_or_else(|| invariant("part index past u32::MAX".to_string()))?;
        Ok(())
    }
}

/// The parts of ravel-logseg's RLOG parity support
/// (`crates/ravel-logseg/tests/support/parity.rs`) these tests use, copied
/// rather than included: that file names ravel-logseg's `stage-timing`
/// feature, which a build can turn on without this crate's own, and including
/// it then fails to compile. A change to either copy is made to both.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod parity {
    use ravel_logseg::footer::WriteVersion;
    use ravel_logseg::key_index::KeyType;
    use ravel_logseg::{
        AttrValue, BloomScope, LogRecord, LogStreamId, ObjectIdentity, PageChoice, RlogConfig,
        SortBucketWidth, SortDescriptor, SortKeyColumn, SortKeyType, stream_attrs_bytes,
    };

    pub(super) const HOUR: i64 = 3_600_000_000_000;
    pub(super) const T0: i64 = 472_222 * HOUR;
    const GENERATION: u64 = 7;
    pub(super) const INPUT_SET_HASH: [u8; 32] = [0x5A; 32];

    /// Three streams, with ids deliberately not in first-seen order.
    pub(super) const STREAMS: [LogStreamId; 3] = [
        LogStreamId([0x33; 16]),
        LogStreamId([0x11; 16]),
        LogStreamId([0x22; 16]),
    ];

    pub(super) fn identity() -> ObjectIdentity {
        ObjectIdentity {
            tenant_hash: [0xC9; 16],
            shard: 9,
            writer_id: [0x9C; 16],
            writer_epoch: 4,
            writer_seq: 41,
        }
    }

    pub(super) fn stream_attrs(stream: usize) -> Vec<u8> {
        stream_attrs_bytes(
            &[(
                "service.name".to_string(),
                AttrValue::Str(format!("svc-{stream}")),
            )],
            "scope",
            "1.0",
            &[],
        )
    }

    /// One point of the compactor's settings cross.
    #[derive(Clone, Debug)]
    pub(super) struct Settings {
        pub(super) zstd_level: i32,
        pub(super) page_choice: PageChoice,
        pub(super) group_target_blocks: usize,
        pub(super) block_target_records: usize,
        pub(super) write_version: WriteVersion,
        pub(super) indexed_fields: Vec<String>,
        pub(super) key_index_fields: Vec<(String, KeyType)>,
        pub(super) sort_descriptor: Option<SortDescriptor>,
        pub(super) clustering_generation: u64,
        pub(super) bloom_scope: BloomScope,
    }

    /// Every write version the compactor can select: the build's supported
    /// window.
    fn write_versions() -> Vec<WriteVersion> {
        let window = ravel_logseg::footer::SUPPORTED_VERSIONS;
        (window.oldest()..=window.newest())
            .map(|v| WriteVersion::new(v).expect("version in window"))
            .collect()
    }

    fn region_key() -> SortDescriptor {
        SortDescriptor {
            bucket_width: SortBucketWidth::OneHour,
            key_columns: vec![SortKeyColumn {
                name: "region".to_string(),
                ty: SortKeyType::Str,
            }],
        }
    }

    /// The full settings cross (issue #4906 deliverable 1).
    pub(super) fn settings_cross() -> Vec<Settings> {
        let default = RlogConfig::default();
        let indexed: [Vec<String>; 3] = [
            vec![],
            vec!["region".to_string()],
            vec!["absent.field".to_string()],
        ];
        let key_index: [Vec<(String, KeyType)>; 2] =
            [vec![], vec![("region".to_string(), KeyType::Str)]];
        let sort: [(Option<SortDescriptor>, u64); 3] = [
            (None, 0),
            (None, GENERATION),
            (Some(region_key()), GENERATION),
        ];
        let blooms = [
            BloomScope::All,
            BloomScope::Undeclared {
                declared: vec!["region".to_string()],
            },
            BloomScope::Text,
        ];
        let mut out = Vec::new();
        for zstd_level in [1, 3] {
            for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
                for group_target_blocks in [1, default.group_target_blocks] {
                    for block_target_records in [1024, default.block_target_records] {
                        for write_version in write_versions() {
                            for indexed_fields in &indexed {
                                for key_index_fields in &key_index {
                                    for (sort_descriptor, clustering_generation) in &sort {
                                        for bloom_scope in &blooms {
                                            out.push(Settings {
                                                zstd_level,
                                                page_choice,
                                                group_target_blocks,
                                                block_target_records,
                                                write_version,
                                                indexed_fields: indexed_fields.clone(),
                                                key_index_fields: key_index_fields.clone(),
                                                sort_descriptor: sort_descriptor.clone(),
                                                clustering_generation: *clustering_generation,
                                                bloom_scope: bloom_scope.clone(),
                                            });
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        out
    }

    pub(super) fn rec(
        stream: usize,
        ts_ns: i64,
        body: String,
        attrs: Vec<(String, AttrValue)>,
    ) -> LogRecord {
        LogRecord {
            stream_id: STREAMS[stream],
            stream_attrs: stream_attrs(stream),
            ts_ns,
            observed_ts_ns: ts_ns + 1,
            severity_num: (stream as u8) * 4 + 1,
            severity_text: ["INFO", "WARN", ""][stream].to_string(),
            body,
            trace_id: (stream != 1).then(|| {
                let mut t = [0u8; 16];
                t[..8].copy_from_slice(&ts_ns.to_be_bytes());
                t
            }),
            span_id: None,
            flags: stream as u32,
            attrs,
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use proptest::prelude::*;
    use ravel_logseg::{
        AttrValue, ColumnSelection, LogRecord, LogStreamId, Predicate, RlogConfig, RlogReader,
        RlogWriter, stream_attrs_bytes,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::declared_stats::DeclaredStatType;
    use ravel_types::{Signal, TenantHash};

    use super::super::{
        DeclaredSchema, DeclaredStatAccum, PartSink, PartWriterSettings, RangeCutter,
        estimate_record, finalize_part,
    };
    use super::parity::{self, HOUR, INPUT_SET_HASH, STREAMS, Settings, T0, identity};
    use super::*;
    use crate::bucket::Bucket;
    use crate::build::BuiltPart;
    use crate::config::CompactorConfig;

    const CASES: u32 = 256;

    /// The declared columns the tests stamp: an I64 and a BOOL column, and
    /// one of each whose name also carries other value kinds.
    const DECLARED: [(&str, DeclaredStatType); 4] = [
        ("code", DeclaredStatType::I64),
        ("ok", DeclaredStatType::Bool),
        ("mixed", DeclaredStatType::I64),
        ("shade", DeclaredStatType::Bool),
    ];

    /// Attribute names the generators draw from: the declared ones and three
    /// that are not.
    const NAMES: [&str; 7] = ["code", "ok", "mixed", "shade", "ratio", "tags", "region"];

    /// Stream indexes into [`STREAMS`] in the order the merge emits them.
    fn stream_order() -> Vec<usize> {
        let mut order = vec![0, 1, 2];
        order.sort_by_key(|&s| STREAMS[s]);
        order
    }

    fn record(
        stream: usize,
        ts_ns: i64,
        body: String,
        attrs: Vec<(String, AttrValue)>,
        blobs: &[Vec<u8>],
    ) -> LogRecord {
        let mut r = parity::rec(stream, ts_ns, body, attrs);
        r.stream_attrs = blobs[stream].clone();
        r
    }

    /// One input object per stream holding records, in emission order.
    fn input_objects(
        records: &[LogRecord],
        block_target: usize,
        max_columns: usize,
    ) -> Vec<Vec<u8>> {
        stream_order()
            .into_iter()
            .filter_map(|s| {
                let mine: Vec<LogRecord> = records
                    .iter()
                    .filter(|r| r.stream_id == STREAMS[s])
                    .cloned()
                    .collect();
                if mine.is_empty() {
                    return None;
                }
                let cfg = RlogConfig {
                    block_target_records: block_target,
                    group_target_blocks: 2,
                    max_dynamic_columns: max_columns,
                    ..RlogConfig::default()
                };
                let mut w = RlogWriter::new(cfg, identity());
                for r in mine {
                    w.push(r).expect("push");
                }
                Some(w.finish().expect("input object"))
            })
            .collect()
    }

    /// Every row of `objects`, gathered block by block and appended into one
    /// batch, and the records the reader rebuilds from the same rows, in the
    /// same order.
    fn gathered(
        objects: &[Vec<u8>],
        schema: &Arc<DeclaredSchema>,
    ) -> Result<(ScatterRows, Vec<LogRecord>), ScatterError> {
        let mut rows: Option<ScatterRows> = None;
        let mut records = Vec::new();
        for object in objects {
            let object = object.as_slice();
            let reader = RlogReader::new(object, &RlogConfig::default()).expect("reader");
            let all = Predicate::And(vec![]);
            let mut owned = reader
                .scan_blocks(&all, &[], &ColumnSelection::all())
                .expect("scan");
            let mut rebuilt = reader
                .scan_blocks(&all, &[], &ColumnSelection::all())
                .expect("scan");
            while let Some(block) = owned.next_row_block(object).expect("row block") {
                let block_records = rebuilt
                    .next_block(object)
                    .expect("block")
                    .expect("same blocks");
                assert_eq!(block.len(), block_records.len());
                let batch = ScatterRows::gather(&block, 0..block.len(), schema)?;
                match rows.as_mut() {
                    Some(r) => r.append(&batch)?,
                    None => rows = Some(batch),
                }
                records.extend(block_records);
            }
        }
        Ok((rows.expect("at least one block"), records))
    }

    fn schema(blobs: &[Vec<u8>]) -> Arc<DeclaredSchema> {
        schema_of(&DECLARED, blobs)
    }

    fn schema_of(declared: &[(&str, DeclaredStatType)], blobs: &[Vec<u8>]) -> Arc<DeclaredSchema> {
        let declared: Vec<(String, DeclaredStatType)> = declared
            .iter()
            .map(|(n, t)| ((*n).to_string(), *t))
            .collect();
        let streams: BTreeMap<LogStreamId, Vec<u8>> =
            (0..3).map(|s| (STREAMS[s], blobs[s].clone())).collect();
        Arc::new(DeclaredSchema::build(&declared, &streams, true))
    }

    type RunI64 = Option<(i64, i64, u64, u64, i128)>;
    type RunBool = Option<(bool, bool, u64, u64)>;
    type AccumState = (u64, Vec<usize>, Vec<(RunI64, RunBool, u64, bool)>);

    /// Every field of an accumulator. `touched` is sorted: it is the
    /// per-record scratch list, cleared before each record, and its order
    /// follows attribute order, which a moved occurrence changes.
    fn state(a: &DeclaredStatAccum) -> AccumState {
        let mut touched = a.touched.clone();
        touched.sort_unstable();
        let cols = a
            .cols
            .iter()
            .map(|c| {
                (
                    c.i64_run
                        .map(|r| (r.min, r.max, r.non_null, r.zero_count, r.sum)),
                    c.bool_run.map(|r| (r.min, r.max, r.non_null, r.zero_count)),
                    c.mention_epoch,
                    c.pending.is_some(),
                )
            })
            .collect();
        (a.epoch, touched, cols)
    }

    fn arb_value() -> impl Strategy<Value = AttrValue> {
        let scalar = prop_oneof![
            "[a-c]{0,3}".prop_map(AttrValue::Str),
            (-3i64..4).prop_map(AttrValue::I64),
            any::<i64>().prop_map(AttrValue::I64),
            prop_oneof![Just(0.0f64), Just(-0.0f64), Just(f64::NAN), -2.0f64..2.0]
                .prop_map(AttrValue::F64),
            any::<bool>().prop_map(AttrValue::Bool),
            proptest::collection::vec(any::<u8>(), 0..4).prop_map(AttrValue::Bytes),
        ];
        scalar.prop_recursive(2, 8, 3, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..3).prop_map(AttrValue::List),
                proptest::collection::vec(("[a-b]{1,2}", inner), 0..3).prop_map(AttrValue::Map),
            ]
        })
    }

    /// Attributes over [`NAMES`] at any value kind, repeated names included,
    /// absent names being those not drawn.
    fn arb_attrs(max: usize) -> impl Strategy<Value = Vec<(String, AttrValue)>> {
        proptest::collection::vec(
            (
                prop::sample::select(NAMES.to_vec()).prop_map(str::to_string),
                arb_value(),
            ),
            0..max,
        )
    }

    /// A STREAM_DIR blob whose resource and scope sets may carry declared
    /// names at any kind.
    fn arb_blob() -> impl Strategy<Value = Vec<u8>> {
        (arb_attrs(3), arb_attrs(3))
            .prop_map(|(resource, scope)| stream_attrs_bytes(&resource, "scope", "1.0", &scope))
    }

    /// `(stream blobs, records, input block target, dynamic-column cap)`.
    #[allow(clippy::type_complexity)]
    fn arb_case() -> impl Strategy<Value = (Vec<Vec<u8>>, Vec<LogRecord>, usize, usize)> {
        let default_cap = RlogConfig::default().max_dynamic_columns;
        (
            proptest::collection::vec(arb_blob(), 3),
            proptest::collection::vec((0..3usize, 0..3 * HOUR, "[a-z ]{0,6}", arb_attrs(7)), 1..40),
            prop::sample::select(vec![3usize, 16, 1024]),
            prop::sample::select(vec![default_cap, default_cap, 2]),
        )
            .prop_map(|(blobs, raw, block_target, cap)| {
                let records = raw
                    .into_iter()
                    .map(|(stream, dt, body, attrs)| record(stream, T0 + dt, body, attrs, &blobs))
                    .collect();
                (blobs, records, block_target, cap)
            })
    }

    fn nested_cells(batch: &ColumnarLogBatch) -> usize {
        batch
            .dyn_columns
            .iter()
            .map(|c| match &c.cells {
                DynCells::Bytes(b) => (0..b.values.len())
                    .filter(|&i| b.nested_at(i).is_some())
                    .count(),
                _ => 0,
            })
            .sum()
    }

    /// A list or map the gather promotes out of `attrs_raw` lands as a nested
    /// Bytes cell, and its estimate is the nested value's, as the record's is.
    #[test]
    fn a_promoted_nested_value_is_estimated_as_the_record_estimates_it() {
        let blobs = corpus_blobs();
        let nested = |i: i64| {
            vec![
                ("aaa".to_string(), AttrValue::Str("first".into())),
                (
                    "tags".to_string(),
                    AttrValue::List(vec![AttrValue::I64(i), AttrValue::Str("tag".into())]),
                ),
                (
                    "region".to_string(),
                    AttrValue::Map(vec![("az".into(), AttrValue::Str(format!("z{i}")))]),
                ),
            ]
        };
        let records: Vec<LogRecord> = (0..4)
            .map(|i| record(1, T0 + i, format!("n{i}"), nested(i), &blobs))
            .collect();
        let objects = input_objects(&records, 1024, 1);
        let (rows, rebuilt) = gathered(&objects, &Arc::default()).expect("gather");
        assert!(nested_cells(&rows.batch) > 0, "no nested cell was promoted");
        let lens: Vec<usize> = rows.batch.stream_attrs.iter().map(Vec::len).collect();
        let got = row_estimates(&rows.batch, &lens).expect("estimates");
        let want: Vec<u64> = rebuilt.iter().map(estimate_record).collect();
        assert_eq!(got, want);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(CASES))]

        #[test]
        fn row_estimates_equal_estimate_record_of_each_rebuilt_row(
            (_blobs, records, block_target, cap) in arb_case()
        ) {
            let objects = input_objects(&records, block_target, cap);
            let (rows, rebuilt) =
                gathered(&objects, &Arc::default()).expect("no declared columns");
            let lens: Vec<usize> = rows.batch.stream_attrs.iter().map(Vec::len).collect();
            let got = row_estimates(&rows.batch, &lens).expect("estimates");
            let want: Vec<u64> = rebuilt.iter().map(estimate_record).collect();
            prop_assert_eq!(got, want);
        }
    }

    /// Run as a [`TestRunner`] rather than in `proptest!` so the cases that
    /// reach the comparison can be counted: at least half of [`CASES`] must,
    /// since only the third of cases drawn with a cap of two can be refused.
    #[test]
    fn observe_batch_leaves_the_state_observe_record_leaves() {
        use std::sync::atomic::{AtomicU32, Ordering};

        use proptest::test_runner::TestRunner;

        let reached = AtomicU32::new(0);
        let mut runner = TestRunner::new(ProptestConfig {
            source_file: Some(file!()),
            ..ProptestConfig::with_cases(CASES)
        });
        let result = runner.run(
            &(arb_case(), 0.0f64..=1.0),
            |((blobs, records, block_target, cap), cut)| {
                let schema = schema(&blobs);
                let objects = input_objects(&records, block_target, cap);
                let (rows, rebuilt) = match gathered(&objects, &schema) {
                    Ok(gathered) => gathered,
                    Err(ScatterError::Ineligible(
                        e @ ScatterIneligible::MovedDeclaredOccurrence { .. },
                    )) => {
                        // Only an overflowed object can hold the refused shape.
                        prop_assert!(cap < RlogConfig::default().max_dynamic_columns, "{e}");
                        return Ok(());
                    }
                    Err(e) => panic!("gather: {e}"),
                };
                let n = rows.len();
                let at = ((n as f64) * cut) as usize;
                let mut by_batch = DeclaredStatAccum::new(Arc::clone(&schema));
                by_batch
                    .observe_batch(&rows.slice(0..at).expect("head"))
                    .expect("observe");
                by_batch
                    .observe_batch(&rows.slice(at..n).expect("tail"))
                    .expect("observe");
                let mut by_record = DeclaredStatAccum::new(schema);
                for r in &rebuilt {
                    by_record.observe_record(r);
                }
                prop_assert_eq!(state(&by_batch), state(&by_record));
                prop_assert_eq!(
                    by_batch.build_stamps(n as u64),
                    by_record.build_stamps(n as u64)
                );
                reached.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        );
        if let Err(e) = result {
            panic!("{e}");
        }
        let reached = reached.into_inner();
        eprintln!("observe_batch comparison reached in {reached} cases");
        assert!(
            reached >= CASES / 2,
            "{reached} of {CASES} cases reached the comparison"
        );
    }

    /// Stream blobs carrying declared values: an I64 and a BOOL fallback on
    /// one stream, a wrong-kind `code` and a scope-level BOOL on another, and
    /// none on the third.
    fn corpus_blobs() -> Vec<Vec<u8>> {
        vec![
            stream_attrs_bytes(
                &[
                    ("code".to_string(), AttrValue::I64(41)),
                    ("ok".to_string(), AttrValue::Bool(true)),
                ],
                "scope",
                "1.0",
                &[],
            ),
            stream_attrs_bytes(
                &[("code".to_string(), AttrValue::Str("x".to_string()))],
                "scope",
                "1.0",
                &[("shade".to_string(), AttrValue::Bool(false))],
            ),
            parity::stream_attrs(2),
        ]
    }

    /// Records with every attribute shape the gather routes, declared names
    /// at their declared kind, at other kinds and repeated within a record.
    fn corpus(n: usize, blobs: &[Vec<u8>]) -> Vec<LogRecord> {
        let mut x: u64 = 0xA076_1D64_78BD_642F;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        (0..n)
            .map(|i| {
                let r = next();
                let stream = (r % 3) as usize;
                let ts = T0 + ((r >> 8) % (3 * HOUR as u64)) as i64;
                let mut attrs = Vec::new();
                if r & (1 << 30) != 0 {
                    attrs.push((
                        "region".to_string(),
                        AttrValue::Str(["eu", "us", "ap"][((r >> 31) % 3) as usize].to_string()),
                    ));
                }
                if r & (1 << 33) != 0 {
                    attrs.push(("request".to_string(), AttrValue::Str(format!("req-{r:x}"))));
                }
                if r & (1 << 34) != 0 {
                    attrs.push((
                        "code".to_string(),
                        AttrValue::I64(((r >> 35) % 9) as i64 - 2),
                    ));
                }
                if r & (1 << 40) != 0 {
                    attrs.push((
                        "mixed".to_string(),
                        match (r >> 41) % 4 {
                            0 => AttrValue::Str(format!("m{}", (r >> 43) % 3)),
                            1 => AttrValue::I64(((r >> 43) % 5) as i64),
                            2 => AttrValue::Bool(r & (1 << 43) != 0),
                            _ => AttrValue::Bytes(vec![((r >> 43) % 3) as u8]),
                        },
                    ));
                }
                if r & (1 << 45) != 0 {
                    attrs.push((
                        "ratio".to_string(),
                        AttrValue::F64(((r >> 46) % 4) as f64 / 4.0 - 0.5),
                    ));
                }
                if r & (1 << 50) != 0 {
                    attrs.push(("ok".to_string(), AttrValue::Bool(r & (1 << 51) != 0)));
                }
                if r & (1 << 52) != 0 {
                    attrs.push((
                        "shade".to_string(),
                        if r & (1 << 53) != 0 {
                            AttrValue::Bool(r & (1 << 54) != 0)
                        } else {
                            AttrValue::Str("grey".to_string())
                        },
                    ));
                }
                if r & (1 << 58) != 0 {
                    attrs.push((
                        "tags".to_string(),
                        AttrValue::List(vec![
                            AttrValue::Str("t".into()),
                            AttrValue::I64(i as i64 % 2),
                        ]),
                    ));
                }
                if r & (1 << 60) != 0 {
                    attrs.push((
                        "ctx".to_string(),
                        AttrValue::Map(vec![("k".to_string(), AttrValue::I64(i as i64 % 3))]),
                    ));
                }
                if i % 23 == 0 {
                    attrs.push(("code".to_string(), AttrValue::I64(100 + (i as i64 % 7))));
                }
                if i % 31 == 0 {
                    attrs.push(("code".to_string(), AttrValue::Str("late".to_string())));
                }
                record(
                    stream,
                    ts,
                    format!("line {} of {}", i % 13, stream),
                    attrs,
                    blobs,
                )
            })
            .collect()
    }

    fn part_writer(s: &Settings) -> PartWriterSettings {
        PartWriterSettings {
            zstd_level: s.zstd_level,
            page_choice: s.page_choice,
            sort_descriptor: s.sort_descriptor.clone(),
            clustering_generation: s.clustering_generation,
            bloom_scope: s.bloom_scope.clone(),
            body_paths: Vec::new(),
            token_blooms: true,
            group_target_blocks: s.group_target_blocks,
            block_target_records: s.block_target_records,
            write_version: s.write_version,
        }
    }

    fn bucket() -> Bucket {
        Bucket::new(TenantHash([0xC9; 16]), Signal::Logs, 9, 495_000)
    }

    /// The inputs both builders take, beyond the rows.
    struct Shape {
        schema: Arc<DeclaredSchema>,
        memory_target: u64,
        range: Option<RangeCutter>,
    }

    /// What one path produced: the published parts, and the ranges its cutter
    /// held records in.
    type Outcome = Result<(Vec<BuiltPart>, Option<u64>), String>;

    /// The row path: `records` through a [`PartSink`], a stream end after each
    /// stream's records.
    async fn row_path(s: &Settings, records: &[LogRecord], shape: &Shape) -> Outcome {
        let store = MemoryStore::new();
        let bucket = bucket();
        let config = CompactorConfig::default();
        let mut sink = PartSink {
            store: &store,
            bucket: &bucket,
            config: &config,
            input_set_hash: &INPUT_SET_HASH,
            identity: identity(),
            indexed_fields: s.indexed_fields.clone(),
            key_index_fields: s.key_index_fields.clone(),
            declared: Arc::clone(&shape.schema),
            writer: Arc::new(part_writer(s)),
            tracker: None,
            dry_run: true,
            retain_bytes: true,
            current: None,
            parts: Vec::new(),
            part_index: 0,
            read_ledger: None,
            level: None,
            run: None,
            pipeline: None,
            memory_target: shape.memory_target,
            stored_target: shape.memory_target,
            range: shape.range,
            stop: None,
            count_index: None,
        };
        let mut open: Option<LogStreamId> = None;
        for r in records {
            if open.is_some_and(|s| s != r.stream_id) {
                sink.end_stream().await.map_err(|e| e.to_string())?;
            }
            open = Some(r.stream_id);
            sink.push(r.clone()).await.map_err(|e| e.to_string())?;
        }
        sink.end_stream().await.map_err(|e| e.to_string())?;
        let ranges = sink.range.map(|c| c.ranges());
        let parts = sink.finish().await.map_err(|e| e.to_string())?;
        Ok((parts, ranges))
    }

    /// The columnar path: `rows` through a [`ColumnarPartBuilder`] in batches
    /// of `batch` rows, each closed part encoded and published as
    /// [`PartSink`] publishes it, and checked against the metadata the
    /// builder carried for it.
    async fn columnar_path(
        s: &Settings,
        rows: &ScatterRows,
        rebuilt: &[LogRecord],
        batch: usize,
        shape: &Shape,
    ) -> Outcome {
        let mut builder = ColumnarPartBuilder::new(
            &identity(),
            &s.indexed_fields,
            &s.key_index_fields,
            Arc::clone(&shape.schema),
            Arc::new(part_writer(s)),
            shape.memory_target,
            shape.memory_target,
            shape.range,
            0,
        )
        .map_err(|e| e.to_string())?;
        let n = rows.len();
        let mut at = 0;
        while at < n {
            let end = (at + batch).min(n);
            let piece = rows.slice(at..end).map_err(|e| e.to_string())?;
            builder.push_rows(&piece).map_err(|e| e.to_string())?;
            at = end;
        }
        builder.end_stream().map_err(|e| e.to_string())?;
        let ranges = builder.range.map(|c| c.ranges());
        let closed = builder.finish().map_err(|e| e.to_string())?;
        let store = MemoryStore::new();
        let bucket = bucket();
        let config = CompactorConfig::default();
        let mut parts = Vec::new();
        let mut first_row = 0;
        for part in closed {
            let (object, stats, meta) = part.encode(&INPUT_SET_HASH).map_err(|e| e.to_string())?;
            let end_row = first_row + meta.rows as usize;
            let want: u64 = rebuilt
                .get(first_row..end_row)
                .ok_or_else(|| format!("parts hold more than {} rows", rebuilt.len()))?
                .iter()
                .map(estimate_record)
                .sum();
            if meta.estimate != want {
                return Err(format!(
                    "part {} estimate {} where its records sum to {want}",
                    meta.part_index, meta.estimate
                ));
            }
            first_row = end_row;
            let built = finalize_part(
                &store,
                &bucket,
                &config,
                object,
                stats,
                meta.first_stream_id,
                meta.last_stream_id,
                &INPUT_SET_HASH,
                meta.part_index,
                true,
                true,
                &meta.declared_accum,
                None,
                None,
            )
            .await
            .map_err(|e| e.to_string())?;
            let carried = (
                meta.rows,
                meta.min_ts_ns,
                meta.max_ts_ns,
                meta.first_stream_id.map(|id| id.0.to_vec()),
                meta.last_stream_id.map(|id| id.0.to_vec()),
            );
            let p = &built.part;
            let footer = (
                p.sample_count,
                p.min_event_ts_ns,
                p.max_event_ts_ns,
                Some(p.first_series_id.clone()),
                Some(p.last_series_id.clone()),
            );
            if carried != footer {
                return Err(format!(
                    "part {} carried {carried:?}, published {footer:?}",
                    meta.part_index
                ));
            }
            parts.push(built);
        }
        Ok((parts, ranges))
    }

    /// The published parts' row counts, cumulative: the rows the parts were
    /// cut after.
    fn cut_rows(parts: &[BuiltPart]) -> Vec<u64> {
        parts
            .iter()
            .scan(0, |at, p| {
                *at += p.part.sample_count;
                Some(*at)
            })
            .collect()
    }

    /// Ok when both outcomes agree, holding the row path's parts when both
    /// succeeded.
    fn compare(row: &Outcome, col: &Outcome) -> Result<Option<Vec<BuiltPart>>, String> {
        match (row, col) {
            (Ok((rp, rr)), Ok((cp, cr))) => {
                if cut_rows(rp) != cut_rows(cp) {
                    return Err(format!(
                        "cut rows differ: row {:?} columnar {:?}",
                        cut_rows(rp),
                        cut_rows(cp)
                    ));
                }
                if rr != cr {
                    return Err(format!("ranges differ: row {rr:?} columnar {cr:?}"));
                }
                for (r, c) in rp.iter().zip(cp) {
                    if r.bytes != c.bytes {
                        return Err(format!("part {} bytes differ", r.part.part_index));
                    }
                    if (&r.key, &r.part, r.put_already_existed)
                        != (&c.key, &c.part, c.put_already_existed)
                    {
                        return Err(format!(
                            "part metadata differs: row {:?} columnar {:?}",
                            r.part, c.part
                        ));
                    }
                }
                Ok(Some(rp.clone()))
            }
            (Err(re), Err(ce)) if re == ce => Ok(None),
            (r, c) => Err(format!(
                "outcomes differ: row {:?} columnar {:?}",
                r.as_ref().err(),
                c.as_ref().err()
            )),
        }
    }

    /// The corpus as the merge would emit it, gathered, with its rebuilt
    /// records, the schema, and a memory target cutting it about six ways.
    fn prepared(
        n: usize,
        block_target: usize,
    ) -> (ScatterRows, Vec<LogRecord>, Arc<DeclaredSchema>, u64) {
        let blobs = corpus_blobs();
        let schema = schema(&blobs);
        let objects = input_objects(
            &corpus(n, &blobs),
            block_target,
            RlogConfig::default().max_dynamic_columns,
        );
        let (rows, rebuilt) = gathered(&objects, &schema).expect("eligible corpus");
        let total: u64 = rebuilt.iter().map(estimate_record).sum();
        (rows, rebuilt, schema, total / 6)
    }

    /// How many tests share the settings cross. One test over the whole cross
    /// is the longest in the crate, and nextest runs separate tests in
    /// parallel.
    const CROSS_SHARDS: usize = 4;

    #[tokio::test]
    async fn builders_cut_encode_and_stamp_identically_under_every_setting_shard_0() {
        builders_agree_on_cross_shard(0).await;
    }

    #[tokio::test]
    async fn builders_cut_encode_and_stamp_identically_under_every_setting_shard_1() {
        builders_agree_on_cross_shard(1).await;
    }

    #[tokio::test]
    async fn builders_cut_encode_and_stamp_identically_under_every_setting_shard_2() {
        builders_agree_on_cross_shard(2).await;
    }

    #[tokio::test]
    async fn builders_cut_encode_and_stamp_identically_under_every_setting_shard_3() {
        builders_agree_on_cross_shard(3).await;
    }

    /// Compares both builders under every [`CROSS_SHARDS`]th setting of the
    /// cross, starting at `shard`.
    async fn builders_agree_on_cross_shard(shard: usize) {
        let (rows, rebuilt, schema, memory_target) = prepared(900, 64);
        let t = rebuilt.len() as u64;
        let shape = Shape {
            schema,
            memory_target,
            range: Some(RangeCutter::new(t, t / 4, super::super::PART_KEYS).expect("cutter")),
        };
        let residual_rows = rows
            .batch
            .residual_attrs
            .iter()
            .filter(|r| !r.is_empty())
            .count();
        assert!(residual_rows > 0, "{residual_rows} residual rows");
        let cross = parity::settings_cross();
        let settings: Vec<_> = cross
            .iter()
            .enumerate()
            .skip(shard)
            .step_by(CROSS_SHARDS)
            .collect();
        assert_eq!(settings.len(), cross.len() / CROSS_SHARDS);
        let mut failures = Vec::new();
        let mut checked = 0;
        for &(k, s) in &settings {
            let row = row_path(s, &rebuilt, &shape).await;
            for batch in [1, 7, 8192] {
                let col = columnar_path(s, &rows, &rebuilt, batch, &shape).await;
                match compare(&row, &col) {
                    Ok(Some(parts)) => {
                        checked += 1;
                        if k == 0 && batch == 7 {
                            let (_, ranges) = row.as_ref().expect("row path");
                            assert!(parts.len() >= 4, "{} parts", parts.len());
                            assert!(ranges.is_some_and(|r| r >= 2), "{ranges:?} ranges");
                            let cuts = cut_rows(&parts);
                            assert!(
                                cuts.iter().any(|c| c % 7 != 0),
                                "every cut fell on a batch end: {cuts:?}"
                            );
                            assert!(
                                parts
                                    .iter()
                                    .all(|p| !p.part.declared_column_stats.is_empty()),
                                "a part stamped no declared column"
                            );
                        }
                    }
                    Ok(None) => failures.push(format!("both paths failed under {s:?}")),
                    Err(e) => failures.push(format!("batch {batch}: {e}; settings {s:?}")),
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} of {} runs diverge; first: {}",
            failures.len(),
            settings.len() * 3,
            failures[0]
        );
        assert_eq!(checked, settings.len() * 3);
    }

    #[tokio::test]
    async fn a_batch_of_8192_rows_splits_across_parts_as_the_row_path_cuts() {
        let (rows, rebuilt, schema, memory_target) = prepared(9_000, 1024);
        let t = rebuilt.len() as u64;
        assert!(t > 8192);
        let shape = Shape {
            schema,
            memory_target,
            range: Some(RangeCutter::new(t, t / 4, super::super::PART_KEYS).expect("cutter")),
        };
        for s in parity::settings_cross().iter().step_by(97) {
            let row = row_path(s, &rebuilt, &shape).await;
            for batch in [8192, rows.len()] {
                let col = columnar_path(s, &rows, &rebuilt, batch, &shape).await;
                let parts = compare(&row, &col)
                    .unwrap_or_else(|e| panic!("batch {batch}: {e}; settings {s:?}"))
                    .expect("both paths succeed");
                assert!(parts.len() >= 4, "{} parts", parts.len());
                assert!(cut_rows(&parts).iter().any(|c| *c < 8192 && *c > 0));
            }
        }
    }

    #[test]
    fn a_stored_target_below_the_memory_target_is_refused() {
        let new = |stored: u64| {
            ColumnarPartBuilder::new(
                &identity(),
                &[],
                &[],
                Arc::new(DeclaredSchema::default()),
                Arc::new(part_writer(&parity::settings_cross()[0])),
                1_000,
                stored,
                None,
                0,
            )
        };
        match new(999) {
            Err(ScatterError::Ineligible(ScatterIneligible::StoredTargetBelowMemory {
                stored_target: 999,
                memory_target: 1_000,
            })) => {}
            Err(e) => panic!("wrong refusal: {e}"),
            Ok(_) => panic!("a stored target below the memory target was accepted"),
        }
        assert!(new(1_000).is_ok());
        assert!(new(u64::MAX).is_ok());
    }

    /// A part opened while the cutter's window is spent is refused at the
    /// row the row path refuses it at, with the same error, even when the
    /// rows arrive in one batch whose end would have widened the window.
    #[tokio::test]
    async fn a_spent_part_window_is_refused_at_the_row_the_row_path_refuses() {
        let blobs = corpus_blobs();
        let records: Vec<LogRecord> = (0..100)
            .map(|i| record(1, T0 + i, format!("r{i}"), Vec::new(), &blobs))
            .collect();
        let objects = input_objects(&records, 1024, RlogConfig::default().max_dynamic_columns);
        let schema = schema(&blobs);
        let (rows, rebuilt) = gathered(&objects, &schema).expect("eligible");
        let shape = Shape {
            schema,
            memory_target: rebuilt[..30].iter().map(estimate_record).sum(),
            range: Some(RangeCutter::new(100, 50, 2).expect("cutter")),
        };
        let s = &parity::settings_cross()[0];
        let want = MaintainError::PartRangeWindow {
            range: 0,
            first: 0,
            limit: 1,
            part_index: 1,
        }
        .to_string();
        let row = row_path(s, &rebuilt, &shape).await;
        assert_eq!(row.as_ref().err(), Some(&want));
        for batch in [1, 7, 100] {
            let col = columnar_path(s, &rows, &rebuilt, batch, &shape).await;
            assert_eq!(col.as_ref().err(), Some(&want), "batch {batch}");
        }
    }

    /// An overflowed `attrs_raw` occurrence the gather moves into a column
    /// beside another occurrence of the same declared name is refused. Under
    /// a cap of one, `(code, Str)` takes the only column. Row 1's second Str
    /// overflows as a duplicate and its I64 overflows past the cap; the
    /// canonical `attrs_raw` order puts the Str first, so the record resolves
    /// `code` to the I64. The gather moves the I64 into a free cell and leaves
    /// the Str a residual, which the columnar fold sees last. The same rows
    /// with the name undeclared are eligible.
    #[test]
    fn a_moved_declared_occurrence_beside_another_is_refused() {
        let blobs = corpus_blobs();
        let objects = input_objects(&moved_occurrence_records(&blobs), 1024, 1);
        let schema = schema(&blobs);
        match gathered(&objects, &schema) {
            Err(ScatterError::Ineligible(ScatterIneligible::MovedDeclaredOccurrence {
                row: 1,
                name,
            })) if name == "code" => {}
            Err(e) => panic!("wrong refusal: {e}"),
            Ok(_) => panic!("the moved occurrence was accepted"),
        }
        let (rows, _) = gathered(&objects, &Arc::default()).expect("undeclared");
        assert_eq!(rows.len(), 2);
    }

    /// [`DECLARED`] with `code` renamed: as many columns of the same types,
    /// so only the schema's identity tells it from [`schema`]'s.
    const RENAMED: [(&str, DeclaredStatType); 4] = [
        ("level", DeclaredStatType::I64),
        ("ok", DeclaredStatType::Bool),
        ("mixed", DeclaredStatType::I64),
        ("shade", DeclaredStatType::Bool),
    ];

    /// The rows of [`moved_occurrence_records`] gathered against a schema
    /// without `code`, which passes them, and the rows of an eligible corpus
    /// gathered against `schema`.
    fn checked_apart(
        blobs: &[Vec<u8>],
        schema: &Arc<DeclaredSchema>,
    ) -> (ScatterRows, ScatterRows) {
        let renamed = schema_of(&RENAMED, blobs);
        assert_eq!(renamed.cols.len(), schema.cols.len());
        let moved = input_objects(&moved_occurrence_records(blobs), 1024, 1);
        let (stray, _) = gathered(&moved, &renamed).expect("code is undeclared there");
        let eligible = input_objects(
            &corpus(40, blobs),
            1024,
            RlogConfig::default().max_dynamic_columns,
        );
        let (rows, _) = gathered(&eligible, schema).expect("eligible corpus");
        (stray, rows)
    }

    /// Rows checked against a schema without `code` hold the moved occurrence
    /// [`a_moved_declared_occurrence_beside_another_is_refused`] refuses under
    /// the merge's schema, where the record resolves row 1's `code` to 8.
    /// Both folds refuse them before touching any state.
    #[test]
    fn rows_checked_against_another_schema_are_refused_by_both_folds() {
        let blobs = corpus_blobs();
        let schema = schema(&blobs);
        let (stray, rows) = checked_apart(&blobs, &schema);

        let mut by_record = DeclaredStatAccum::new(Arc::clone(&schema));
        for r in &moved_occurrence_records(&blobs) {
            by_record.observe_record(r);
        }
        let code = *schema.index.get("code").expect("declared");
        assert_eq!(by_record.cols[code].i64_run.map(|r| r.max), Some(8));

        let mut accum = DeclaredStatAccum::new(Arc::clone(&schema));
        accum.observe_batch(&rows).expect("matching schema");
        let before = (state(&accum), accum.build_stamps(40));
        match accum.observe_batch(&stray) {
            Err(ScatterError::SchemaMismatch) => {}
            Err(e) => panic!("wrong refusal: {e}"),
            Ok(()) => panic!("observe_batch folded rows checked against another schema"),
        }
        assert_eq!((state(&accum), accum.build_stamps(40)), before);

        let mut builder = ColumnarPartBuilder::new(
            &identity(),
            &[],
            &[],
            Arc::clone(&schema),
            Arc::new(part_writer(&parity::settings_cross()[0])),
            u64::MAX,
            u64::MAX,
            Some(RangeCutter::new(1_000, 1_000, super::super::PART_KEYS).expect("cutter")),
            0,
        )
        .expect("builder");
        builder.push_rows(&rows).expect("matching schema");
        let snapshot = |b: &ColumnarPartBuilder| {
            let part = b.current.as_ref().expect("open part");
            (
                part.estimate,
                part.rows,
                state(&part.declared_accum),
                b.range,
                b.part_index,
                b.closed.len(),
                b.open_stream,
            )
        };
        let before = snapshot(&builder);
        assert_eq!(before.1, 40);
        assert!(before.0 > 0);
        match builder.push_rows(&stray) {
            Err(ScatterError::SchemaMismatch) => {}
            Err(e) => panic!("wrong refusal: {e}"),
            Ok(()) => panic!("push_rows took rows checked against another schema"),
        }
        assert_eq!(snapshot(&builder), before);
    }

    /// Rows checked against different schemas do not join, and a schema built
    /// apart with equal contents is another schema.
    #[test]
    fn append_refuses_rows_checked_against_another_schema() {
        let blobs = corpus_blobs();
        let schema = schema(&blobs);
        let (stray, rows) = checked_apart(&blobs, &schema);
        let mut joined = rows.clone();
        match joined.append(&stray) {
            Err(ScatterError::SchemaMismatch) => {}
            Err(e) => panic!("wrong refusal: {e}"),
            Ok(()) => panic!("append joined rows checked against two schemas"),
        }
        assert_eq!(joined.len(), rows.len());
        let mut twin = DeclaredStatAccum::new(self::schema(&blobs));
        assert!(matches!(
            twin.observe_batch(&rows),
            Err(ScatterError::SchemaMismatch)
        ));
        joined
            .append(&rows.slice(0..3).expect("slice"))
            .expect("same schema");
        assert_eq!(joined.len(), rows.len() + 3);
    }

    /// Row 1 holds two Str occurrences of `code` and an I64 one after them.
    fn moved_occurrence_records(blobs: &[Vec<u8>]) -> Vec<LogRecord> {
        vec![
            record(
                1,
                T0,
                "a".into(),
                vec![("code".into(), AttrValue::I64(7))],
                blobs,
            ),
            record(
                1,
                T0 + 1,
                "b".into(),
                vec![
                    ("code".into(), AttrValue::Str("column".into())),
                    ("code".into(), AttrValue::Str("residual".into())),
                    ("code".into(), AttrValue::I64(8)),
                ],
                blobs,
            ),
        ]
    }
}
