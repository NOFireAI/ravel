//! Allocation pin for the block encoder's borrowed input (issue #4959).
//!
//! The owned input carries one `ColumnValue` per cell, so building it for a
//! block allocates once per string and bytes cell. The borrowed input carries
//! `CellRef`s into the batch, so the allocations of building it and encoding
//! it do not grow with the cell count. Each arm encodes `ROWS` rows and then
//! `2 * ROWS` rows from the same batch; the difference between the two counts
//! is what the extra `ROWS` rows cost.
//!
//! This file contains EXACTLY ONE test on purpose: it installs the
//! instrumented global allocator, which counts every allocation in the
//! process, so a second test running concurrently in the same binary would
//! pollute the count.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/borrowed_block.rs"]
mod borrowed_block;

use std::alloc::System;
use std::ops::Range;

use borrowed_block::{Layout, Prepared, same_block};
use ravel_logseg::block::{BlockWriteOut, PageChoice};
use ravel_logseg::{AttrValue, ColumnarLogBatch, LogRecord, LogStreamId, stream_attrs_bytes};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const ROWS: usize = 1_024;
const STR_COLUMNS: usize = 6;
const BYTES_COLUMNS: usize = 2;

/// Every row carries every column, each string and bytes column with four
/// distinct values, so the encoder's per-distinct-value work is the same for
/// `ROWS` and `2 * ROWS` rows.
fn records() -> Vec<LogRecord> {
    let stream_attrs = stream_attrs_bytes(&[], "scope", "1.0", &[]);
    (0..2 * ROWS)
        .map(|i| {
            let mut attrs = Vec::new();
            for c in 0..STR_COLUMNS {
                attrs.push((format!("s{c}"), AttrValue::Str(format!("v{}", (i + c) % 4))));
            }
            for c in 0..BYTES_COLUMNS {
                attrs.push((format!("b{c}"), AttrValue::Bytes(vec![c as u8; 1 + i % 4])));
            }
            attrs.push(("n".to_string(), AttrValue::I64(i as i64 % 9)));
            attrs.push(("ok".to_string(), AttrValue::Bool(i % 3 == 0)));
            LogRecord {
                stream_id: LogStreamId([1; 16]),
                stream_attrs: stream_attrs.clone(),
                ts_ns: 1_000 + i as i64,
                observed_ts_ns: 1_000 + i as i64,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: "same body".to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            }
        })
        .collect()
}

fn allocations(f: impl FnOnce() -> BlockWriteOut) -> (usize, BlockWriteOut) {
    let region = Region::new(GLOBAL);
    let out = f();
    let stats = region.change();
    (stats.allocations + stats.reallocations, out)
}

#[test]
fn borrowed_input_allocates_nothing_per_cell() {
    let records = records();
    let batch = ColumnarLogBatch::from_records(&records);
    let prepared = Prepared::new(&batch, 0);
    let string_cells_per_row = STR_COLUMNS + BYTES_COLUMNS;
    for choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        let owned = |rows: Range<usize>| {
            allocations(|| prepared.encode_owned(rows, 3, choice).expect("owned"))
        };
        let borrowed = |rows: Range<usize>| {
            allocations(|| {
                prepared
                    .encode_borrowed(rows, 3, choice, Layout::default())
                    .expect("borrowed")
            })
        };
        // Warm any lazily built state before counting.
        let _ = owned(0..ROWS);
        let _ = borrowed(0..ROWS);

        let (owned_one, a) = owned(0..ROWS);
        let (borrowed_one, b) = borrowed(0..ROWS);
        same_block(&a, &b).expect("same block");
        let (owned_two, a) = owned(0..2 * ROWS);
        let (borrowed_two, b) = borrowed(0..2 * ROWS);
        same_block(&a, &b).expect("same block");
        let owned_extra = owned_two - owned_one;
        let borrowed_extra = borrowed_two.saturating_sub(borrowed_one);
        println!(
            "{choice:?}: owned {owned_one} -> {owned_two} (+{owned_extra}), \
             borrowed {borrowed_one} -> {borrowed_two} (+{borrowed_extra}) \
             for {ROWS} more rows of {string_cells_per_row} string and bytes cells"
        );
        assert!(
            owned_extra >= ROWS * string_cells_per_row,
            "{choice:?}: the owned input allocates per string cell, +{owned_extra}"
        );
        assert!(
            borrowed_extra <= BORROWED_EXTRA_MAX,
            "{choice:?}: {ROWS} more rows cost the borrowed input +{borrowed_extra} allocations"
        );
    }
}

/// Doubling a block regrows each buffer that holds a column's values or
/// pages a bounded number of times, whatever the row count.
const BORROWED_EXTRA_MAX: usize = 64;
