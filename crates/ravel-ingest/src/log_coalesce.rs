//! Coalescing of small columnar pieces in a log shard buffer (issue #5285).
//!
//! The direct OTLP log path submits one piece per request per shard, a few
//! hundred rows each (ADR-5213). Every piece carries its own column
//! directory: a [`DynColumn`] with its buffers for each distinct attribute
//! column it holds, each with a validity bitmap over the piece's rows. At
//! ADR-2467's sparse shapes most pieces hold most of the keys, so a buffer of
//! small pieces holds one directory per piece where the row flush builds one
//! batch, and the flush pushes every piece into the writer.
//!
//! A shard buffer therefore tracks the run of small batches at its end
//! ([`PieceTail`]) and, once that run holds [`COALESCE_MARK_ROWS`] rows or
//! [`COALESCE_MARK_BYTES`] bytes of buffered estimate, replaces it with one
//! batch ([`merge_batches`]): the same rows in the same order, as
//! [`ColumnarLogBatch::append`] would join them. The merge reads its inputs
//! and builds its output at its exact final size, so the buffer holds the
//! inputs and the output at once only while one merge runs, and the run it
//! merges is bounded by the marks. A merge is not made when it would hold
//! more column directory and bitmap bytes than its inputs (pieces with
//! disjoint columns), or when it would copy more than
//! [`COALESCE_COPY_PER_COLUMN`] rows and cells per column instance it removes
//! (pieces of few, dense columns, where the copy costs more CPU than the
//! encode saves).
//!
//! [`LogIngestMetrics`] counts each merge made and the pieces it folded, and
//! each run past a mark whose merge a rule refused, by [`PieceMergeRefusal`]:
//! a dictionary, a stream with two blobs, directory bytes, or copy cost.
//! Only runs made of submitted pieces are counted: pieces handed back between
//! shards form runs of their own, cut from the submitted pieces before and
//! after them, which merge but are not counted. A run of submitted pieces
//! that a hand-back lands in the middle of is therefore not merged with the
//! handed-back pieces.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use ravel_logseg::{
    Bitmap, BytesCells, ColumnarLogBatch, DynCells, DynColumn, FieldType, VarBytes,
};
use ravel_types::logstream::LogStreamId;

use crate::log_metrics::{LogIngestMetrics, PieceMergeRefusal};

/// Rows of small batches at the end of a shard buffer at which they are merged
/// into one. A batch of this many rows or more is never merged.
pub(crate) const COALESCE_MARK_ROWS: usize = 4_096;

/// Bytes of buffered estimate ([`crate::log_shard`]'s `est_columnar_bytes`, the
/// bytes a batch's buffers hold plus its struct) of small batches at the end of a shard buffer
/// at which they are merged into one. A batch of this estimate or more is
/// never merged.
pub(crate) const COALESCE_MARK_BYTES: usize = 4 << 20;

/// Rows and cells a merge may copy per column instance it removes (a
/// [`DynColumn`] of one input whose column another input also holds). The
/// copy costs CPU per row and cell, and the writer's encode saves CPU per
/// column instance; `log_shard`'s `coalesced_pieces_encode_cpu_probe`
/// measures both sides.
pub(crate) const COALESCE_COPY_PER_COLUMN: usize = 64;

/// Whether a batch of `rows` rows and buffered estimate `est_bytes` may be
/// merged with its neighbours.
fn is_small(rows: usize, est_bytes: usize) -> bool {
    rows < COALESCE_MARK_ROWS && est_bytes < COALESCE_MARK_BYTES
}

/// The run of small batches at the end of a columnar shard buffer, the
/// batches the next coalesce merges.
#[derive(Debug, Default)]
pub(crate) struct PieceTail {
    /// Index of the run's first batch in the buffer.
    from: usize,
    /// Rows in the run.
    rows: usize,
    /// Buffered estimate of the run.
    est_bytes: usize,
    /// Leaves every run as it is, for the tests that compare against the
    /// uncoalesced buffer.
    #[cfg(test)]
    pub(crate) disabled: bool,
}

impl PieceTail {
    /// Starts an empty run after the first `len` batches, which are left
    /// alone from now on.
    pub(crate) fn restart(&mut self, len: usize) {
        self.from = len;
        self.rows = 0;
        self.est_bytes = 0;
    }

    /// Accounts the batch just pushed as the last of `batches`, whose buffered
    /// estimate is `est_bytes`, and merges the run once it passes a mark.
    /// Returns whether it merged. The merged batch is at or past a mark, so it
    /// is left alone from then on, as is a run whose merge is not made.
    /// `metrics`, when given, counts the merge, or the rule that refused it.
    /// Submitted pieces pass it; pieces handed back between shards pass none
    /// and form runs of their own, so a counted run holds submitted pieces
    /// only.
    pub(crate) fn pushed(
        &mut self,
        batches: &mut Vec<ColumnarLogBatch>,
        est_bytes: usize,
        metrics: Option<&LogIngestMetrics>,
    ) -> bool {
        let Some(last) = batches.last() else {
            self.restart(0);
            return false;
        };
        if !is_small(last.num_rows, est_bytes) || self.from >= batches.len() {
            self.restart(batches.len());
            return false;
        }
        self.rows += last.num_rows;
        self.est_bytes += est_bytes;
        if is_small(self.rows, self.est_bytes) || batches.len() - self.from < 2 {
            return false;
        }
        #[cfg(test)]
        if self.disabled {
            self.restart(batches.len());
            return false;
        }
        let outcome = batches
            .get(self.from..)
            .map_or(Err(NotMerged::Malformed), |run| {
                merge_batches(run).map(|merged| (merged, run.len()))
            });
        let merged = match outcome {
            Ok((merged, inputs)) => {
                batches.truncate(self.from);
                batches.push(merged);
                if let Some(metrics) = metrics {
                    metrics.record_piece_merge(inputs);
                }
                true
            }
            Err(NotMerged::Refused(reason)) => {
                if let Some(metrics) = metrics {
                    metrics.record_piece_merge_refused(reason);
                }
                false
            }
            Err(NotMerged::Malformed) => false,
        };
        self.restart(batches.len());
        merged
    }
}

/// Why [`merge_batches`] left a run as it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotMerged {
    /// A merge rule refused the run.
    Refused(PieceMergeRefusal),
    /// An input's buffers disagree with each other or with its row count, or
    /// a count overflowed. Not a rule. The checks run in one pass over the
    /// run, and a run is labelled by the first rule that refuses it, so a
    /// malformed run that also trips a rule first (a dictionary in the same
    /// batch, two blobs in an earlier one) is counted under that rule; a run
    /// refused only for malformed input is not counted.
    Malformed,
}

/// Bytes one dynamic column of a batch holds besides its cells and validity
/// bits: its [`DynColumn`], its name, and the leading offset of a `Str` or
/// `Bytes` column.
fn column_overhead(name: &str, field_type: FieldType) -> usize {
    let leading_offset = match field_type {
        FieldType::Str | FieldType::Bytes => size_of::<u32>(),
        FieldType::I64 | FieldType::F64 | FieldType::Bool => 0,
    };
    size_of::<DynColumn>() + name.len() + leading_offset
}

/// One dynamic column of the merged batch.
struct PlannedColumn<'a> {
    name: &'a str,
    field_type: FieldType,
    cells: usize,
    value_bytes: usize,
    nested: usize,
    /// The last input that holds this column, to refuse an input holding it
    /// twice.
    last_input: usize,
}

/// What [`merge_batches`] builds, read off its inputs before anything is
/// built: the merged directories and the size of every buffer.
struct Plan<'a> {
    rows: usize,
    severity_text_bytes: usize,
    body_bytes: usize,
    trace_id_bytes: usize,
    span_id_bytes: usize,
    /// `(input, stream index)` of each merged stream's first appearance.
    streams: Vec<(usize, usize)>,
    /// Per input, the merged index of each of its streams.
    stream_map: Vec<Vec<u32>>,
    columns: Vec<PlannedColumn<'a>>,
    /// Per input, the merged index of each of its dynamic columns.
    column_map: Vec<Vec<usize>>,
}

impl<'a> Plan<'a> {
    /// The plan for `batches`, or why they are not merged: a batch with a
    /// dictionary, a stream id with two different blobs, a merge that would
    /// hold more directory and bitmap bytes than its inputs or copy more than
    /// [`COALESCE_COPY_PER_COLUMN`] rows and cells per column instance it
    /// removes, each a [`NotMerged::Refused`], or a batch whose buffers
    /// disagree with its row count, [`NotMerged::Malformed`].
    fn of(batches: &'a [ColumnarLogBatch]) -> Result<Self, NotMerged> {
        use NotMerged::{Malformed, Refused};
        let mut plan = Plan {
            rows: 0,
            severity_text_bytes: 0,
            body_bytes: 0,
            trace_id_bytes: 0,
            span_id_bytes: 0,
            streams: Vec::new(),
            stream_map: Vec::with_capacity(batches.len()),
            columns: Vec::new(),
            column_map: Vec::with_capacity(batches.len()),
        };
        let mut stream_index: HashMap<LogStreamId, u32> = HashMap::new();
        let mut column_index: HashMap<(&str, u8), usize> = HashMap::new();
        let mut input_directory_bytes = 0usize;
        let mut column_instances = 0usize;
        let mut cells = 0usize;
        for (i, b) in batches.iter().enumerate() {
            let n = b.num_rows;
            let per_row = [
                b.ts_ns.len(),
                b.observed_ts_ns.len(),
                b.severity_num.len(),
                b.flags.len(),
                b.severity_text.len(),
                b.body.len(),
                b.trace_id_validity.len(),
                b.span_id_validity.len(),
                b.stream_refs.len(),
                b.residual_attrs.len(),
            ];
            if !b.dyn_col_dicts.is_empty() {
                return Err(Refused(PieceMergeRefusal::Dictionary));
            }
            if per_row.iter().any(|&len| len != n) || b.stream_ids.len() != b.stream_attrs.len() {
                return Err(Malformed);
            }
            plan.rows = plan.rows.checked_add(n).ok_or(Malformed)?;
            plan.severity_text_bytes += b.severity_text.data().len();
            plan.body_bytes += b.body.data().len();
            plan.trace_id_bytes += b.trace_id.len();
            plan.span_id_bytes += b.span_id.len();

            let mut streams = Vec::with_capacity(b.stream_ids.len());
            for (s, (id, blob)) in b.stream_ids.iter().zip(&b.stream_attrs).enumerate() {
                let merged = match stream_index.entry(*id) {
                    Entry::Occupied(e) => {
                        let (fi, fs) = *plan.streams.get(*e.get() as usize).ok_or(Malformed)?;
                        let first = batches
                            .get(fi)
                            .and_then(|f| f.stream_attrs.get(fs))
                            .ok_or(Malformed)?;
                        if first != blob {
                            return Err(Refused(PieceMergeRefusal::TwoBlobs));
                        }
                        *e.get()
                    }
                    Entry::Vacant(e) => {
                        let merged = u32::try_from(plan.streams.len()).map_err(|_| Malformed)?;
                        plan.streams.push((i, s));
                        *e.insert(merged)
                    }
                };
                streams.push(merged);
            }
            plan.stream_map.push(streams);

            let mut columns = Vec::with_capacity(b.dyn_columns.len());
            for c in &b.dyn_columns {
                if c.validity.len() != n || c.cells.field_type() != c.field_type {
                    return Err(Malformed);
                }
                input_directory_bytes = input_directory_bytes
                    .saturating_add(column_overhead(&c.name, c.field_type))
                    .saturating_add(c.validity.bytes().len());
                let k = *column_index
                    .entry((c.name.as_str(), c.field_type.to_u8()))
                    .or_insert_with(|| {
                        plan.columns.push(PlannedColumn {
                            name: c.name.as_str(),
                            field_type: c.field_type,
                            cells: 0,
                            value_bytes: 0,
                            nested: 0,
                            last_input: usize::MAX,
                        });
                        plan.columns.len() - 1
                    });
                let planned = plan.columns.get_mut(k).ok_or(Malformed)?;
                if planned.last_input == i {
                    return Err(Malformed);
                }
                planned.last_input = i;
                planned.cells += c.cells.len();
                column_instances += 1;
                cells += c.cells.len();
                match &c.cells {
                    DynCells::Str(v) => planned.value_bytes += v.data().len(),
                    DynCells::Bytes(b) => {
                        planned.value_bytes += b.values.data().len();
                        planned.nested += b.nested.len();
                    }
                    DynCells::I64(_) | DynCells::F64(_) | DynCells::Bool(_) => {}
                }
                columns.push(k);
            }
            plan.column_map.push(columns);
        }
        let merged_directory_bytes = plan
            .columns
            .iter()
            .map(|c| column_overhead(c.name, c.field_type) + plan.rows.div_ceil(8))
            .fold(0usize, usize::saturating_add);
        if merged_directory_bytes > input_directory_bytes {
            return Err(Refused(PieceMergeRefusal::DirectoryBytes));
        }
        let removed = column_instances.saturating_sub(plan.columns.len());
        if removed.saturating_mul(COALESCE_COPY_PER_COLUMN) < cells.saturating_add(plan.rows) {
            return Err(Refused(PieceMergeRefusal::CopyCost));
        }
        Ok(plan)
    }
}

/// `batches` as one batch: their rows in order, streams and dynamic columns
/// in order of first appearance, a column absent from a batch null over that
/// batch's rows. That is the batch [`ColumnarLogBatch::append`] builds by
/// appending each batch to the first, so the writer stores the same object
/// from it as from the batches pushed one by one. Every buffer is allocated at
/// its final size.
///
/// Why not, with nothing changed, when the batches are not merged (see
/// [`Plan::of`]) or one is malformed where it is read.
pub(crate) fn merge_batches(batches: &[ColumnarLogBatch]) -> Result<ColumnarLogBatch, NotMerged> {
    let plan = Plan::of(batches)?;
    build(batches, &plan).ok_or(NotMerged::Malformed)
}

/// The batch [`merge_batches`] makes from `batches` by `plan`; `None` where an
/// input is malformed.
fn build(batches: &[ColumnarLogBatch], plan: &Plan<'_>) -> Option<ColumnarLogBatch> {
    let rows = plan.rows;
    let mut out = ColumnarLogBatch::new();
    out.num_rows = rows;
    out.ts_ns = Vec::with_capacity(rows);
    out.observed_ts_ns = Vec::with_capacity(rows);
    out.severity_num = Vec::with_capacity(rows);
    out.flags = Vec::with_capacity(rows);
    out.severity_text = VarBytes::with_capacity(rows, plan.severity_text_bytes);
    out.body = VarBytes::with_capacity(rows, plan.body_bytes);
    out.trace_id = Vec::with_capacity(plan.trace_id_bytes);
    out.trace_id_validity = Bitmap::with_capacity(rows);
    out.span_id = Vec::with_capacity(plan.span_id_bytes);
    out.span_id_validity = Bitmap::with_capacity(rows);
    out.stream_refs = Vec::with_capacity(rows);
    out.residual_attrs = Vec::with_capacity(rows);
    out.stream_ids = Vec::with_capacity(plan.streams.len());
    out.stream_attrs = Vec::with_capacity(plan.streams.len());
    for &(i, s) in &plan.streams {
        let b = batches.get(i)?;
        out.stream_ids.push(*b.stream_ids.get(s)?);
        out.stream_attrs.push(b.stream_attrs.get(s)?.clone());
    }
    out.dyn_columns = plan
        .columns
        .iter()
        .map(|c| DynColumn {
            name: c.name.to_owned(),
            field_type: c.field_type,
            cells: match c.field_type {
                FieldType::Bytes => DynCells::Bytes(BytesCells {
                    values: VarBytes::with_capacity(c.cells, c.value_bytes),
                    nested: Vec::with_capacity(c.nested),
                }),
                other => DynCells::with_capacity(other, c.cells, c.value_bytes),
            },
            validity: Bitmap::with_capacity(rows),
        })
        .collect();

    let mut base = 0;
    for (i, b) in batches.iter().enumerate() {
        let n = b.num_rows;
        out.ts_ns.extend_from_slice(&b.ts_ns);
        out.observed_ts_ns.extend_from_slice(&b.observed_ts_ns);
        out.severity_num.extend_from_slice(&b.severity_num);
        out.flags.extend_from_slice(&b.flags);
        copy_values(&mut out.severity_text, &b.severity_text)?;
        copy_values(&mut out.body, &b.body)?;
        let traced = copy_bits(&mut out.trace_id_validity, &b.trace_id_validity, base, n)?;
        let spanned = copy_bits(&mut out.span_id_validity, &b.span_id_validity, base, n)?;
        if b.trace_id.len() != traced * 16 || b.span_id.len() != spanned * 8 {
            return None;
        }
        out.trace_id.extend_from_slice(&b.trace_id);
        out.span_id.extend_from_slice(&b.span_id);
        let streams = plan.stream_map.get(i)?;
        for &r in &b.stream_refs {
            out.stream_refs.push(*streams.get(r as usize)?);
        }
        out.residual_attrs.extend(b.residual_attrs.iter().cloned());
        let columns = plan.column_map.get(i)?;
        for (c, &k) in b.dyn_columns.iter().zip(columns) {
            let dst = out.dyn_columns.get_mut(k)?;
            let present = copy_bits(&mut dst.validity, &c.validity, base, n)?;
            if present != c.cells.len() {
                return None;
            }
            copy_cells(&mut dst.cells, &c.cells)?;
        }
        base += n;
    }
    for c in &mut out.dyn_columns {
        c.validity.pad_to(rows);
    }
    Some(out)
}

/// Appends `src`'s `rows` presence bits to `dst`, which describes `base` rows
/// or fewer, as rows `base..base + rows`, and returns how many are set.
/// Visits only the set bits; `None` if `src` does not describe `rows` rows.
fn copy_bits(dst: &mut Bitmap, src: &Bitmap, base: usize, rows: usize) -> Option<usize> {
    if src.len() != rows {
        return None;
    }
    let mut set = 0;
    for (k, &byte) in src.bytes().iter().enumerate() {
        let mut bits = byte;
        while bits != 0 {
            let row = k * 8 + bits.trailing_zeros() as usize;
            if row >= rows {
                return None;
            }
            dst.pad_to(base + row);
            dst.push(true);
            set += 1;
            bits &= bits - 1;
        }
    }
    dst.pad_to(base + rows);
    Some(set)
}

/// Appends every value of `src` to `dst`; `None` if `src`'s offsets do not
/// address its bytes or `dst` refuses a value.
fn copy_values(dst: &mut VarBytes, src: &VarBytes) -> Option<()> {
    let data = src.data();
    for w in src.offsets().windows(2) {
        let value = data.get(w[0] as usize..w[1] as usize)?;
        dst.try_push(value).ok()?;
    }
    Some(())
}

/// Appends every cell of `src` to `dst`, a column of the same type; `None`
/// otherwise or where `src` is malformed.
fn copy_cells(dst: &mut DynCells, src: &DynCells) -> Option<()> {
    match (dst, src) {
        (DynCells::Str(d), DynCells::Str(s)) => copy_values(d, s),
        (DynCells::Bytes(d), DynCells::Bytes(s)) => {
            let base = d.values.len();
            let cells = s.values.len();
            copy_values(&mut d.values, &s.values)?;
            for (slot, value) in &s.nested {
                let slot = *slot as usize;
                if slot >= cells {
                    return None;
                }
                d.nested
                    .push((u32::try_from(base + slot).ok()?, value.clone()));
            }
            Some(())
        }
        (DynCells::I64(d), DynCells::I64(s)) => {
            d.extend_from_slice(s);
            Some(())
        }
        (DynCells::F64(d), DynCells::F64(s)) => {
            d.extend_from_slice(s);
            Some(())
        }
        (DynCells::Bool(d), DynCells::Bool(s)) => {
            d.extend_from_slice(s);
            Some(())
        }
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use proptest::prelude::*;
    use ravel_logseg::stream_attrs_bytes;
    use ravel_otlp::logs_normalize::NormalizedLogRecord;
    use ravel_types::logstream::{AttrValue, log_stream_id};

    use super::*;
    use crate::log_shard::est_columnar_bytes;

    const ATTRS: usize = 10;

    fn record(stream: usize, ts_ns: i64, body: &str) -> NormalizedLogRecord {
        let res = vec![(
            "service.name".to_string(),
            AttrValue::Str(format!("svc-{stream}")),
        )];
        NormalizedLogRecord {
            stream_id: log_stream_id(&res, "scope", "", &[]),
            stream_attrs: stream_attrs_bytes(&res, "scope", "", &[]).into(),
            ts_ns,
            observed_ts_ns: ts_ns,
            severity_num: 9,
            severity_text: "INFO".to_string(),
            body: body.to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        }
    }

    fn batch(records: &[NormalizedLogRecord]) -> ColumnarLogBatch {
        ColumnarLogBatch::try_from_rows(records).expect("the rows build a batch")
    }

    /// `batches` joined by [`ColumnarLogBatch::append`], the oracle.
    fn appended(batches: &[ColumnarLogBatch]) -> ColumnarLogBatch {
        let mut out = batches[0].clone();
        for b in &batches[1..] {
            out.append(b).expect("the batches append");
        }
        out
    }

    /// Whether every buffer of `b` is at its length: a clone allocates each
    /// buffer at its length.
    fn at_final_size(b: &ColumnarLogBatch) -> bool {
        b.heap_bytes() == b.clone().heap_bytes()
    }

    /// Column directory and bitmap bytes, the figure [`Plan::of`] compares.
    fn directory_bytes(b: &ColumnarLogBatch) -> usize {
        b.dyn_columns
            .iter()
            .map(|c| column_overhead(&c.name, c.field_type) + c.validity.bytes().len())
            .sum()
    }

    /// The bytes [`est_columnar_bytes`] charges `b` once per batch rather than
    /// per row or cell: the `ColumnarLogBatch` struct, its column directory
    /// and bitmaps ([`directory_bytes`]), every offset of its body and
    /// severity text, its trace and span id bitmaps, and its stream
    /// directory. A merge keeps the rest, so the pieces' summed charge
    /// exceeds the merged batch's by exactly the drop in this figure
    /// (ADR-5200 decision 1).
    fn per_batch_bytes(b: &ColumnarLogBatch) -> usize {
        size_of::<ColumnarLogBatch>()
            + directory_bytes(b)
            + size_of::<u32>() * (b.body.offsets().len() + b.severity_text.offsets().len())
            + b.trace_id_validity.bytes().len()
            + b.span_id_validity.bytes().len()
            + b.stream_ids.len() * (size_of::<LogStreamId>() + size_of::<Vec<u8>>())
            + b.stream_attrs.iter().map(Vec::len).sum::<usize>()
    }

    /// Rows `start..start + rows` of ADR-2467's sparse shape: 10 distinct
    /// attributes per row drawn from `keys` keys, over 100 streams, as
    /// tests/mixed_shape_memory.rs builds them.
    fn sparse_piece(start: usize, rows: usize, keys: usize) -> ColumnarLogBatch {
        let records: Vec<NormalizedLogRecord> = (start..start + rows)
            .map(|row| {
                let mut r = record(row % 100, 1_000 + row as i64, &format!("log line {row}"));
                let mut j = 0;
                while r.attrs.len() < ATTRS {
                    let x = (row as u64)
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(j as u64 * 1_442_695_040_888_963_407);
                    let k = ((x >> 17) as usize + j * (keys / ATTRS).max(1)) % keys;
                    j += 1;
                    let name = format!("attr.{k:05}");
                    if r.attrs.iter().all(|(n, _)| *n != name) {
                        r.attrs
                            .push((name, AttrValue::Str(format!("value-{}", row % 997))));
                    }
                }
                r
            })
            .collect();
        batch(&records)
    }

    /// Nine 500-row pieces at 1,000 keys merge into the batch `append` builds,
    /// charged less than the pieces by exactly what the merge keeps once
    /// instead of once per piece, every buffer at its final size, and fewer
    /// heap bytes than the pieces.
    #[test]
    fn sparse_pieces_merge_into_the_appended_batch() {
        let pieces: Vec<ColumnarLogBatch> =
            (0..9).map(|p| sparse_piece(p * 500, 500, 1_000)).collect();
        let merged = merge_batches(&pieces).expect("the pieces merge");
        assert!(merged == appended(&pieces), "merge differs from append");
        let dropped =
            pieces.iter().map(est_columnar_bytes).sum::<usize>() - est_columnar_bytes(&merged);
        assert_eq!(
            dropped,
            pieces.iter().map(per_batch_bytes).sum::<usize>() - per_batch_bytes(&merged)
        );
        // Eight of the nine `ColumnarLogBatch` structs go, 472 bytes each on a
        // 64-bit target; the rest is the column directories, offsets, bitmaps
        // and stream directories the merge keeps once.
        assert_eq!(size_of::<ColumnarLogBatch>(), 472);
        assert_eq!(dropped, 8 * 472 + 1_323_992);
        assert!(at_final_size(&merged));
        let pieces_heap: usize = pieces.iter().map(ColumnarLogBatch::heap_bytes).sum();
        assert!(
            merged.heap_bytes() < pieces_heap,
            "merged {} bytes, pieces {pieces_heap}",
            merged.heap_bytes()
        );
    }

    /// A row's attributes: names from a small set so columns overlap across
    /// batches, a repeated `(name, type)` within a record (a residual), and
    /// every value type, nested ones included.
    fn attr_strategy() -> impl Strategy<Value = (String, AttrValue)> {
        let value = prop_oneof![
            "[a-z]{0,6}".prop_map(AttrValue::Str),
            any::<i64>().prop_map(AttrValue::I64),
            any::<f64>().prop_map(AttrValue::F64),
            any::<bool>().prop_map(AttrValue::Bool),
            proptest::collection::vec(any::<u8>(), 0..6).prop_map(AttrValue::Bytes),
            proptest::collection::vec(any::<i64>().prop_map(AttrValue::I64), 0..3)
                .prop_map(AttrValue::List),
        ];
        ("[a-d]", value)
    }

    fn row_strategy() -> impl Strategy<Value = NormalizedLogRecord> {
        (
            0usize..4,
            0i64..3,
            "[a-z]{0,8}",
            proptest::collection::vec(attr_strategy(), 0..5),
            proptest::option::of(any::<[u8; 16]>()),
            proptest::option::of(any::<[u8; 8]>()),
        )
            .prop_map(|(stream, ts, body, attrs, trace_id, span_id)| {
                let mut r = record(stream, ts, &body);
                r.attrs = attrs;
                r.trace_id = trace_id;
                r.span_id = span_id;
                r
            })
    }

    /// Runs of 2 to 5 batches of 0 to 11 rows each, so a run can hold an
    /// empty batch.
    fn runs_strategy() -> impl Strategy<Value = Vec<Vec<NormalizedLogRecord>>> {
        proptest::collection::vec(proptest::collection::vec(row_strategy(), 0..12), 2..6)
    }

    /// Whether merging `batches` into `oracle` would hold more column
    /// directory and bitmap bytes than `batches`.
    fn grows_the_directory(batches: &[ColumnarLogBatch], oracle: &ColumnarLogBatch) -> bool {
        directory_bytes(oracle) > batches.iter().map(directory_bytes).sum::<usize>()
    }

    /// Whether [`COALESCE_COPY_PER_COLUMN`] refuses merging `batches` into
    /// `oracle`, counted off both independently of [`Plan::of`].
    fn copies_too_much(batches: &[ColumnarLogBatch], oracle: &ColumnarLogBatch) -> bool {
        let instances: usize = batches.iter().map(|b| b.dyn_columns.len()).sum();
        let removed = instances - oracle.dyn_columns.len();
        let cells: usize = oracle.dyn_columns.iter().map(|c| c.cells.len()).sum();
        removed * COALESCE_COPY_PER_COLUMN < cells + oracle.num_rows
    }

    /// The property below checks the merged batch only when the merge is made,
    /// so most generated runs must be merged for it to say anything.
    #[test]
    fn most_generated_runs_are_merged() {
        use proptest::strategy::ValueTree;
        let mut runner = proptest::test_runner::TestRunner::deterministic();
        let strategy = runs_strategy();
        let mut merged = 0;
        for _ in 0..256 {
            let runs = strategy
                .new_tree(&mut runner)
                .expect("a generated run")
                .current();
            let batches: Vec<ColumnarLogBatch> = runs.iter().map(|r| batch(r)).collect();
            merged += usize::from(merge_batches(&batches).is_ok());
        }
        assert!(merged >= 192, "{merged} of 256 generated runs merged");
    }

    proptest! {
        /// Any run of batches merges into the batch `append` builds from it,
        /// charged the pieces' sum less what the merge keeps once instead of
        /// once per piece, with every buffer at its final size, unless the merge would hold more directory and bitmap bytes
        /// than its inputs or copy too much per column it removes, the two
        /// refusals these inputs can reach.
        #[test]
        fn merged_batches_equal_the_appended_batches(runs in runs_strategy()) {
            let batches: Vec<ColumnarLogBatch> = runs.iter().map(|r| batch(r)).collect();
            let oracle = appended(&batches);
            match merge_batches(&batches) {
                Ok(merged) => {
                    prop_assert!(merged == oracle);
                    prop_assert!(merged.validate().is_ok());
                    prop_assert_eq!(
                        batches.iter().map(est_columnar_bytes).sum::<usize>()
                            - est_columnar_bytes(&merged),
                        batches.iter().map(per_batch_bytes).sum::<usize>()
                            - per_batch_bytes(&merged)
                    );
                    prop_assert!(at_final_size(&merged));
                }
                Err(NotMerged::Refused(PieceMergeRefusal::DirectoryBytes)) => {
                    prop_assert!(grows_the_directory(&batches, &oracle));
                }
                Err(NotMerged::Refused(PieceMergeRefusal::CopyCost)) => {
                    prop_assert!(!grows_the_directory(&batches, &oracle));
                    prop_assert!(copies_too_much(&batches, &oracle));
                }
                Err(other) => prop_assert!(false, "refused as {:?}", other),
            }
        }

        /// The reverse direction: a run a skip rule applies to is not merged.
        /// The generated run is checked against the two size rules as it is,
        /// then made to break `skip`'s rule (a dictionary on one batch, or a
        /// later batch giving a stream an earlier batch holds another blob)
        /// and checked again.
        #[test]
        fn a_run_a_skip_rule_refuses_is_not_merged(
            runs in runs_strategy(),
            skip in prop_oneof![Just(Skip::Dictionary), Just(Skip::TwoBlobs)],
            at in any::<proptest::sample::Index>(),
        ) {
            let mut batches: Vec<ColumnarLogBatch> = runs.iter().map(|r| batch(r)).collect();
            let oracle = appended(&batches);
            if grows_the_directory(&batches, &oracle) || copies_too_much(&batches, &oracle) {
                prop_assert!(merge_batches(&batches).is_err(), "a size rule applies");
            }
            match skip {
                Skip::Dictionary => {
                    let i = at.index(batches.len());
                    let b = std::mem::replace(&mut batches[i], ColumnarLogBatch::new())
                        .with_dictionaries();
                    prop_assume!(!b.dyn_col_dicts.is_empty());
                    batches[i] = b;
                }
                Skip::TwoBlobs => {
                    let i = 1 + at.index(batches.len() - 1);
                    let (earlier, later) = batches.split_at_mut(i);
                    let shared = later[0]
                        .stream_ids
                        .iter()
                        .position(|id| earlier.iter().any(|b| b.stream_ids.contains(id)));
                    prop_assume!(shared.is_some());
                    if let Some(s) = shared {
                        later[0].stream_attrs[s].push(0);
                    }
                }
            }
            prop_assert!(merge_batches(&batches).is_err(), "{skip:?} applies");
        }
    }

    /// The rule [`a_run_a_skip_rule_refuses_is_not_merged`] makes a run break.
    #[derive(Clone, Copy, Debug)]
    enum Skip {
        Dictionary,
        TwoBlobs,
    }

    /// One record of stream 0 with one string attribute `k`.
    fn with_attr(ts_ns: i64) -> NormalizedLogRecord {
        let mut r = record(0, ts_ns, "x");
        r.attrs = vec![("k".into(), AttrValue::Str("v".into()))];
        r
    }

    #[test]
    fn a_batch_with_a_dictionary_is_not_merged() {
        let a = batch(&[with_attr(1)]);
        let b = batch(&[with_attr(2)]);
        assert!(merge_batches(&[a.clone(), b.clone()]).is_ok());
        let b = b.with_dictionaries();
        assert!(!b.dyn_col_dicts.is_empty());
        assert_eq!(
            merge_batches(&[a, b]).err(),
            Some(NotMerged::Refused(PieceMergeRefusal::Dictionary))
        );
    }

    /// The writer refuses a stream id with two blobs at flush; a merge leaves
    /// such batches as they are, so the flush still sees both blobs.
    #[test]
    fn a_stream_with_two_blobs_is_not_merged() {
        let a = batch(&[with_attr(1)]);
        let mut b = batch(&[with_attr(2)]);
        assert!(merge_batches(&[a.clone(), b.clone()]).is_ok());
        b.stream_attrs[0].push(0);
        assert_eq!(
            merge_batches(&[a, b]).err(),
            Some(NotMerged::Refused(PieceMergeRefusal::TwoBlobs))
        );
    }

    /// Batches of one dense column: a merge would copy 2,000 cells and
    /// rows to remove one column instance, past the 64 per instance allowed.
    #[test]
    fn batches_of_few_dense_columns_are_not_merged() {
        let dense = |n: i64| batch(&(0..n).map(with_attr).collect::<Vec<_>>());
        assert_eq!(
            merge_batches(&[dense(500), dense(500)]).err(),
            Some(NotMerged::Refused(PieceMergeRefusal::CopyCost))
        );
        assert!(merge_batches(&[dense(16), dense(16)]).is_ok());
    }

    /// Two batches with disjoint columns would hold every column's bitmap
    /// over both batches' rows: not merged.
    #[test]
    fn batches_with_disjoint_columns_are_not_merged() {
        let rows = |prefix: &str| -> Vec<NormalizedLogRecord> {
            (0..16)
                .map(|i| {
                    let mut r = record(0, i, "x");
                    r.attrs = (0..50)
                        .map(|k| (format!("{prefix}{k}"), AttrValue::I64(k)))
                        .collect();
                    r
                })
                .collect()
        };
        let a = batch(&rows("a"));
        let b = batch(&rows("b"));
        let same = batch(&rows("a"));
        assert!(merge_batches(&[a.clone(), same]).is_ok());
        assert_eq!(
            merge_batches(&[a, b]).err(),
            Some(NotMerged::Refused(PieceMergeRefusal::DirectoryBytes))
        );
    }

    /// Pushes `batch` the way a shard buffer does and returns whether the tail
    /// merged.
    fn push(
        tail: &mut PieceTail,
        batches: &mut Vec<ColumnarLogBatch>,
        b: ColumnarLogBatch,
    ) -> bool {
        let est = est_columnar_bytes(&b);
        batches.push(b);
        tail.pushed(batches, est, Some(&LogIngestMetrics::default()))
    }

    fn rows_of(batches: &[ColumnarLogBatch]) -> Vec<usize> {
        batches.iter().map(|b| b.num_rows).collect()
    }

    /// 500-row pieces stay as they are up to 4,000 rows; the ninth takes the
    /// run past 4,096 and the nine merge, and the next run starts after them.
    #[test]
    fn the_tail_merges_once_it_passes_the_row_mark() {
        let mut tail = PieceTail::default();
        let mut batches = Vec::new();
        let mut merges = Vec::new();
        for p in 0..18 {
            merges.push(push(
                &mut tail,
                &mut batches,
                sparse_piece(p * 500, 500, 100),
            ));
            if p == 7 {
                assert_eq!(rows_of(&batches), vec![500; 8]);
            }
        }
        let expected: Vec<bool> = (0..18).map(|p| p == 8 || p == 17).collect();
        assert_eq!(merges, expected);
        assert_eq!(rows_of(&batches), vec![4_500, 4_500]);
        let pieces: Vec<ColumnarLogBatch> =
            (0..18).map(|p| sparse_piece(p * 500, 500, 100)).collect();
        assert!(batches[0] == appended(&pieces[..9]));
        assert!(batches[1] == appended(&pieces[9..]));
    }

    /// The 40 pieces of `mixed_shape_memory`'s 20,000-row, 1,000-key shape
    /// merge nine at a time into four 4,500-row batches; the last four
    /// pieces, 2,000 rows, never reach the row mark and stay as they are.
    #[test]
    fn forty_sparse_pieces_leave_the_last_four_unmerged() {
        let mut tail = PieceTail::default();
        let mut batches = Vec::new();
        let merges: Vec<bool> = (0..40)
            .map(|p| push(&mut tail, &mut batches, sparse_piece(p * 500, 500, 1_000)))
            .collect();
        let expected: Vec<bool> = (0..40).map(|p| p % 9 == 8).collect();
        assert_eq!(merges, expected);
        let mut want = vec![4_500; 4];
        want.extend([500; 4]);
        assert_eq!(rows_of(&batches), want);
    }

    /// Ten-row pieces of 100,000-byte bodies pass the byte mark at the fifth
    /// piece, far below the row mark.
    #[test]
    fn the_tail_merges_once_it_passes_the_byte_mark() {
        let body = "b".repeat(100_000);
        let piece = || {
            let records: Vec<NormalizedLogRecord> = (0..10)
                .map(|i| {
                    let mut r = with_attr(i);
                    r.body = body.clone();
                    r
                })
                .collect();
            batch(&records)
        };
        let one = est_columnar_bytes(&piece());
        assert!(4 * one < COALESCE_MARK_BYTES && 5 * one >= COALESCE_MARK_BYTES);
        let mut tail = PieceTail::default();
        let mut batches = Vec::new();
        let merges: Vec<bool> = (0..5)
            .map(|_| push(&mut tail, &mut batches, piece()))
            .collect();
        assert_eq!(merges, vec![false, false, false, false, true]);
        assert_eq!(rows_of(&batches), vec![50]);
    }

    /// A batch at or past the row mark is left alone and ends the run: the
    /// pieces before it are not merged with the pieces after it.
    #[test]
    fn a_large_batch_ends_the_run() {
        let mut tail = PieceTail::default();
        let mut batches = Vec::new();
        for p in 0..4 {
            assert!(!push(
                &mut tail,
                &mut batches,
                sparse_piece(p * 500, 500, 100)
            ));
        }
        assert!(!push(
            &mut tail,
            &mut batches,
            sparse_piece(2_000, 5_000, 100)
        ));
        for p in 0..9 {
            let merged = push(
                &mut tail,
                &mut batches,
                sparse_piece(7_000 + p * 500, 500, 100),
            );
            assert_eq!(merged, p == 8);
        }
        assert_eq!(rows_of(&batches), vec![500, 500, 500, 500, 5_000, 4_500]);
    }

    /// A run whose merge is not made stays as it was, and the next piece
    /// starts a new run.
    #[test]
    fn a_refused_merge_leaves_the_run_and_restarts_it() {
        let disjoint = |p: usize| {
            let records: Vec<NormalizedLogRecord> = (0..500)
                .map(|i| {
                    let mut r = record(0, i, "x");
                    r.attrs = (0..2)
                        .map(|k| {
                            (
                                format!("p{p}.{}", (i as usize * 2 + k) % 1_000),
                                AttrValue::I64(1),
                            )
                        })
                        .collect();
                    r
                })
                .collect();
            batch(&records)
        };
        let mut tail = PieceTail::default();
        let mut batches = Vec::new();
        for p in 0..9 {
            assert!(!push(&mut tail, &mut batches, disjoint(p)));
        }
        assert_eq!(rows_of(&batches), vec![500; 9]);
        for p in 0..9 {
            let merged = push(&mut tail, &mut batches, sparse_piece(p * 500, 500, 100));
            assert_eq!(merged, p == 8);
        }
        assert_eq!(batches.len(), 10);
        assert_eq!(batches[9].num_rows, 4_500);
    }
}
