//! One batch's blocks encoded from the owned block input
//! ([`ColumnarBlockInput`], one `ColumnValue` per cell as `writer.rs` builds it
//! today) and from the borrowed one ([`BorrowedBlockInput`]), for the parity,
//! allocation and probe tests of issue #4959.
#![allow(dead_code)]

use std::ops::Range;

use ravel_logseg::block::{
    BlockStrDict, BlockWriteOut, BorrowedBlockInput, CellRef, ColumnPlan, ColumnarBlockInput,
    PageChoice, write_block_borrowed_with, write_block_columnar_with,
};
use ravel_logseg::record::{ColumnValue, FieldType};
use ravel_logseg::{ColumnarLogBatch, LogSegError};

/// First dynamic column id; 0..=9 are the fixed columns.
pub const FIRST_DYN: u32 = 10;

/// How the borrowed input is laid out.
#[derive(Clone, Copy, Debug, Default)]
pub struct Layout {
    /// Each row's cells in reverse column order instead of batch order.
    pub reverse_within_row: bool,
    /// Leave out the cells of dictionary-shaped plans, which the encoder does
    /// not read.
    pub omit_dict_cells: bool,
}

/// A column's batch-wide dictionary values and each row's id into them.
pub type ColumnDict = (Vec<Vec<u8>>, Vec<Option<u32>>);

/// A batch with everything both inputs need precomputed, so each block is cut
/// from it as `writer.rs`'s block loop cuts one.
pub struct Prepared<'b> {
    pub batch: &'b ColumnarLogBatch,
    /// One plan per dynamic column, column id `FIRST_DYN + column index`.
    pub plans: Vec<ColumnPlan>,
    /// Per column, per row: the row's dense slot in the column's cells.
    slots: Vec<Vec<Option<usize>>>,
    /// Per column: a batch-wide dictionary and one id per row, for the Str
    /// and Bytes columns given in dictionary shape.
    pub dicts: Vec<Option<ColumnDict>>,
    /// Per row: its stat winners, by column id.
    pub stats: Vec<Vec<(u32, ColumnValue)>>,
    /// Per row: an `attrs_raw` value when the row has residual attributes.
    attrs_raw: Vec<Option<Vec<u8>>>,
    trace_slot: Vec<Option<usize>>,
    span_slot: Vec<Option<usize>>,
}

fn dense_slots(present: impl Iterator<Item = bool>) -> Vec<Option<usize>> {
    let mut next = 0;
    present
        .map(|p| {
            p.then(|| {
                next += 1;
                next - 1
            })
        })
        .collect()
}

impl<'b> Prepared<'b> {
    /// `dict_every`: every Str or Bytes column whose index is a multiple of it
    /// is given in dictionary shape; 0 gives none.
    pub fn new(batch: &'b ColumnarLogBatch, dict_every: usize) -> Self {
        let n = batch.num_rows;
        let plans: Vec<ColumnPlan> = batch
            .dyn_columns
            .iter()
            .enumerate()
            .map(|(ci, c)| ColumnPlan {
                column_id: FIRST_DYN + ci as u32,
                ty: c.field_type,
            })
            .collect();
        let slots: Vec<Vec<Option<usize>>> = batch
            .dyn_columns
            .iter()
            .map(|c| dense_slots((0..n).map(|r| c.validity.get(r))))
            .collect();
        let dicts = batch
            .dyn_columns
            .iter()
            .enumerate()
            .map(|(ci, c)| {
                let string = matches!(c.field_type, FieldType::Str | FieldType::Bytes);
                if !string || dict_every == 0 || ci % dict_every != 0 {
                    return None;
                }
                let mut dict: Vec<Vec<u8>> = vec![b"\xffnever referenced".to_vec()];
                let ids = slots[ci]
                    .iter()
                    .map(|s| {
                        s.map(|slot| {
                            let v = c.cells.bytes_at(slot).expect("string column");
                            match dict.iter().position(|d| d == v) {
                                Some(i) => i as u32,
                                None => {
                                    dict.push(v.to_vec());
                                    (dict.len() - 1) as u32
                                }
                            }
                        })
                    })
                    .collect();
                Some((dict, ids))
            })
            .collect();
        let stats = (0..n)
            .map(|r| {
                let mut row = Vec::new();
                for (ci, c) in batch.dyn_columns.iter().enumerate() {
                    let cid = FIRST_DYN + ci as u32;
                    match (c.field_type, slots[ci][r]) {
                        (FieldType::I64 | FieldType::F64 | FieldType::Bool, Some(slot)) => {
                            row.push((cid, c.cells.column_value(slot)));
                        }
                        // A winner off the row's resource layer.
                        (FieldType::I64, None) if r % 4 == 0 => {
                            row.push((cid, ColumnValue::I64(r as i64 - 2)));
                        }
                        // A winner of another type, which counts as null.
                        (FieldType::F64, None) if r % 7 == 0 => {
                            row.push((cid, ColumnValue::Str(b"other".to_vec())));
                        }
                        _ => {}
                    }
                }
                row
            })
            .collect();
        let attrs_raw = batch
            .residual_attrs
            .iter()
            .map(|res| (!res.is_empty()).then(|| format!("{res:?}").into_bytes()))
            .collect();
        Prepared {
            batch,
            plans,
            slots,
            dicts,
            stats,
            attrs_raw,
            trace_slot: dense_slots((0..n).map(|r| batch.trace_id_validity.get(r))),
            span_slot: dense_slots((0..n).map(|r| batch.span_id_validity.get(r))),
        }
    }

    fn trace(&self, r: usize) -> Option<&[u8]> {
        self.trace_slot[r].map(|s| &self.batch.trace_id[s * 16..s * 16 + 16])
    }

    fn span(&self, r: usize) -> Option<&[u8]> {
        self.span_slot[r].map(|s| &self.batch.span_id[s * 8..s * 8 + 8])
    }

    /// The borrowed cells of `rows`, row by row, and their row ends.
    pub fn borrowed_cells(
        &self,
        rows: Range<usize>,
        layout: Layout,
    ) -> (Vec<(u32, CellRef<'b>)>, Vec<u32>) {
        let mut cells = Vec::new();
        let mut ends = Vec::with_capacity(rows.len());
        for r in rows {
            let start = cells.len();
            for (ci, c) in self.batch.dyn_columns.iter().enumerate() {
                if layout.omit_dict_cells && self.dicts[ci].is_some() {
                    continue;
                }
                if let Some(slot) = self.slots[ci][r] {
                    cells.push((FIRST_DYN + ci as u32, CellRef::of(&c.cells, slot)));
                }
            }
            if layout.reverse_within_row {
                cells[start..].reverse();
            }
            ends.push(cells.len() as u32);
        }
        (cells, ends)
    }

    /// The stat winners of `rows`, row by row, and their row ends.
    pub fn stat_cells(&self, rows: Range<usize>) -> (Vec<(u32, ColumnValue)>, Vec<u32>) {
        let mut cells = Vec::new();
        let mut ends = Vec::with_capacity(rows.len());
        for r in rows {
            cells.extend(self.stats[r].iter().cloned());
            ends.push(cells.len() as u32);
        }
        (cells, ends)
    }

    /// Per plan, the owned cells of `rows` (`writer.rs`'s `values_v`: empty
    /// for a dictionary-shaped plan).
    pub fn owned_values(&self, rows: Range<usize>) -> Vec<Vec<Option<ColumnValue>>> {
        self.batch
            .dyn_columns
            .iter()
            .enumerate()
            .map(|(ci, c)| {
                if self.dicts[ci].is_some() {
                    return Vec::new();
                }
                rows.clone()
                    .map(|r| self.slots[ci][r].map(|slot| c.cells.column_value(slot)))
                    .collect()
            })
            .collect()
    }

    /// Per plan, the stat winners of `rows` (`writer.rs`'s `stat_v`).
    pub fn owned_stats(&self, rows: Range<usize>) -> Vec<Vec<Option<ColumnValue>>> {
        let mut out: Vec<Vec<Option<ColumnValue>>> =
            self.plans.iter().map(|_| vec![None; rows.len()]).collect();
        for (li, r) in rows.enumerate() {
            for (cid, v) in &self.stats[r] {
                out[(cid - FIRST_DYN) as usize][li] = Some(v.clone());
            }
        }
        out
    }

    fn dict_ids(&self, rows: Range<usize>) -> Vec<Option<Vec<Option<u32>>>> {
        self.dicts
            .iter()
            .map(|d| d.as_ref().map(|(_, ids)| ids[rows.clone()].to_vec()))
            .collect()
    }

    fn str_dicts<'s>(
        &'s self,
        ids: &'s [Option<Vec<Option<u32>>>],
    ) -> Vec<Option<BlockStrDict<'s>>> {
        self.dicts
            .iter()
            .zip(ids)
            .map(|(d, ids)| match (d, ids) {
                (Some((dict, _)), Some(ids)) => Some(BlockStrDict { dict, ids }),
                _ => None,
            })
            .collect()
    }

    /// Encodes `rows` from the owned input.
    pub fn encode_owned(
        &self,
        rows: Range<usize>,
        zstd_level: i32,
        choice: PageChoice,
    ) -> Result<BlockWriteOut, LogSegError> {
        let values = self.owned_values(rows.clone());
        let stats = self.owned_stats(rows.clone());
        let ids = self.dict_ids(rows.clone());
        let str_dicts = self.str_dicts(&ids);
        self.with_fixed(rows, |f| {
            write_block_columnar_with(
                &ColumnarBlockInput {
                    n: f.ts.len(),
                    ts: &f.ts,
                    observed_ts: &f.obs,
                    stream_ref: &f.sref,
                    severity_num: &f.sev,
                    flags: &f.flags,
                    severity_text: &f.sev_text,
                    body: &f.body,
                    trace_present: &f.trace_present,
                    trace_vals: &f.trace_vals,
                    span_present: &f.span_present,
                    span_vals: &f.span_vals,
                    attrs_raw_present: &f.raw_present,
                    attrs_raw_vals: &f.raw_vals,
                    plans: &self.plans,
                    values: &values,
                    stat_values: &stats,
                    str_dicts: &str_dicts,
                },
                zstd_level,
                choice,
            )
        })
    }

    /// Encodes `rows` from the borrowed input.
    pub fn encode_borrowed(
        &self,
        rows: Range<usize>,
        zstd_level: i32,
        choice: PageChoice,
        layout: Layout,
    ) -> Result<BlockWriteOut, LogSegError> {
        let (cells, cell_ends) = self.borrowed_cells(rows.clone(), layout);
        self.encode_borrowed_cells(rows, zstd_level, choice, &cells, &cell_ends)
    }

    /// Encodes `rows` from the borrowed input with the caller's dynamic
    /// cells, so a test can hand the encoder a broken cell list.
    pub fn encode_borrowed_cells(
        &self,
        rows: Range<usize>,
        zstd_level: i32,
        choice: PageChoice,
        cells: &[(u32, CellRef<'_>)],
        cell_ends: &[u32],
    ) -> Result<BlockWriteOut, LogSegError> {
        let (stat_cells, stat_ends) = self.stat_cells(rows.clone());
        let ids = self.dict_ids(rows.clone());
        let str_dicts = self.str_dicts(&ids);
        self.with_fixed(rows, |f| {
            write_block_borrowed_with(
                &BorrowedBlockInput {
                    n: f.ts.len(),
                    ts: &f.ts,
                    observed_ts: &f.obs,
                    stream_ref: &f.sref,
                    severity_num: &f.sev,
                    flags: &f.flags,
                    severity_text: &f.sev_text,
                    body: &f.body,
                    trace_present: &f.trace_present,
                    trace_vals: &f.trace_vals,
                    span_present: &f.span_present,
                    span_vals: &f.span_vals,
                    attrs_raw_present: &f.raw_present,
                    attrs_raw_vals: &f.raw_vals,
                    plans: &self.plans,
                    cells,
                    cell_ends,
                    stat_cells: &stat_cells,
                    stat_ends: &stat_ends,
                    str_dicts: &str_dicts,
                },
                zstd_level,
                choice,
            )
        })
    }

    fn with_fixed<T>(&self, rows: Range<usize>, f: impl FnOnce(&Fixed<'_>) -> T) -> T {
        let b = self.batch;
        let fixed = Fixed {
            ts: b.ts_ns[rows.clone()].to_vec(),
            obs: b.observed_ts_ns[rows.clone()].to_vec(),
            sref: b.stream_refs[rows.clone()].to_vec(),
            sev: b.severity_num[rows.clone()].to_vec(),
            flags: b.flags[rows.clone()].to_vec(),
            sev_text: rows.clone().map(|r| b.severity_text.get(r)).collect(),
            body: rows.clone().map(|r| b.body.get(r)).collect(),
            trace_present: rows.clone().map(|r| self.trace(r).is_some()).collect(),
            trace_vals: rows.clone().filter_map(|r| self.trace(r)).collect(),
            span_present: rows.clone().map(|r| self.span(r).is_some()).collect(),
            span_vals: rows.clone().filter_map(|r| self.span(r)).collect(),
            raw_present: rows.clone().map(|r| self.attrs_raw[r].is_some()).collect(),
            raw_vals: rows.filter_map(|r| self.attrs_raw[r].as_deref()).collect(),
        };
        f(&fixed)
    }
}

struct Fixed<'a> {
    ts: Vec<i64>,
    obs: Vec<i64>,
    sref: Vec<u32>,
    sev: Vec<u8>,
    flags: Vec<u32>,
    sev_text: Vec<&'a [u8]>,
    body: Vec<&'a [u8]>,
    trace_present: Vec<bool>,
    trace_vals: Vec<&'a [u8]>,
    span_present: Vec<bool>,
    span_vals: Vec<&'a [u8]>,
    raw_present: Vec<bool>,
    raw_vals: Vec<&'a [u8]>,
}

/// Every field of two encoded blocks equal, or which one differs.
pub fn same_block(a: &BlockWriteOut, b: &BlockWriteOut) -> Result<(), String> {
    if a.descs != b.descs {
        return Err(format!("descs differ: {:?} / {:?}", a.descs, b.descs));
    }
    if a.payload != b.payload {
        return Err(format!(
            "payload differs ({} / {} bytes)",
            a.payload.len(),
            b.payload.len()
        ));
    }
    if a.stats != b.stats {
        return Err(format!("stats differ: {:?} / {:?}", a.stats, b.stats));
    }
    if a.str_values != b.str_values {
        return Err("str_values differ".to_string());
    }
    let meta = |o: &BlockWriteOut| {
        (
            o.record_count,
            o.min_ts,
            o.max_ts,
            o.min_stream_ref,
            o.max_stream_ref,
        )
    };
    if meta(a) != meta(b) {
        return Err(format!("meta differs: {:?} / {:?}", meta(a), meta(b)));
    }
    Ok(())
}

/// `rows` cut into blocks of `target` rows, the last one short.
pub fn blocks(rows: usize, target: usize) -> Vec<Range<usize>> {
    let target = target.max(1);
    (0..rows.div_ceil(target))
        .map(|i| i * target..((i + 1) * target).min(rows))
        .collect()
}
