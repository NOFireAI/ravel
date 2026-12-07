//! Allocation pin for the columnar writer's block loop (issue #4969).
//!
//! The block loop hands the encoder each present in-budget cell as a
//! `CellRef` into the batch, so building a block's cell list and encoding it
//! allocates nothing per string or bytes cell. The test flushes `ROWS` and
//! then `2 * ROWS` records through `push_columnar`, both under one block, and
//! pins the difference between the two allocation counts: what the extra
//! `ROWS` rows of eight string and bytes cells each cost.
//!
//! This file contains EXACTLY ONE test on purpose: it installs the
//! instrumented global allocator, which counts every allocation in the
//! process, so a second test running concurrently in the same binary would
//! pollute the count.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::alloc::System;

use ravel_logseg::{
    AttrValue, ColumnarLogBatch, LogRecord, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter,
    stream_attrs_bytes,
};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const ROWS: usize = 1_024;
const STR_COLUMNS: usize = 6;
const BYTES_COLUMNS: usize = 2;

/// Every row carries every column, each string and bytes column with four
/// distinct values, so the per-distinct-value work (page dictionaries, bloom
/// keys) is the same for `ROWS` and `2 * ROWS` rows. `n` and `ok` are tracked
/// names (numeric, so NumStat-eligible) whose stamp copies are plain values.
fn records(rows: usize) -> Vec<LogRecord> {
    let stream_attrs = stream_attrs_bytes(&[], "scope", "1.0", &[]);
    (0..rows)
        .map(|i| {
            let mut attrs = Vec::new();
            for c in 0..STR_COLUMNS {
                attrs.push((
                    format!("s{c}"),
                    AttrValue::Str(format!("value {}", (i + c) % 4)),
                ));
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

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0u8; 16],
        shard: 0,
        writer_id: [0u8; 16],
        writer_epoch: 0,
        writer_seq: 0,
    }
}

/// Allocations plus reallocations of `finish` over one columnar flush of
/// `rows` records. Building the records and the batch is setup, not counted.
fn flush(rows: usize) -> usize {
    let batch = ColumnarLogBatch::from_records(&records(rows));
    let mut w = RlogWriter::new(RlogConfig::default(), identity());
    w.push_columnar(batch).expect("push_columnar");
    let region = Region::new(GLOBAL);
    w.finish().expect("finish");
    let stats = region.change();
    stats.allocations + stats.reallocations
}

#[test]
fn columnar_block_loop_allocates_nothing_per_cell() {
    assert!(4 * ROWS <= RlogConfig::default().block_target_records);
    // Warm any lazily built state before counting.
    let _ = flush(ROWS);
    let one = flush(ROWS);
    let two = flush(2 * ROWS);
    let four = flush(4 * ROWS);
    let per_row = STR_COLUMNS + BYTES_COLUMNS;
    println!(
        "columnar flush allocations: {ROWS} rows {one}, {} rows {two}, {} rows {four}; \
         +{} for the second {ROWS} rows, +{} for the next {} rows ({per_row} string \
         and bytes cells per row)",
        2 * ROWS,
        4 * ROWS,
        two.saturating_sub(one),
        four.saturating_sub(two),
        2 * ROWS
    );
    for (from, to, rows) in [(one, two, ROWS), (two, four, 2 * ROWS)] {
        let extra = to.saturating_sub(from);
        assert!(
            extra <= EXTRA_MAX,
            "{rows} more rows of {per_row} string and bytes cells cost the columnar \
             flush +{extra} allocations, want at most {EXTRA_MAX}"
        );
    }
}

/// Bound on the allocations a growth step adds. Growing the block regrows
/// each per-block buffer (the cell list, the gathered fixed columns, the
/// pages) a bounded number of times, whatever the row count: measured +85
/// for the second 1,024 rows and +73 for the next 2,048. Copying each string
/// and bytes cell, as the loop did before issue #4969, measured +9,299 for
/// the second 1,024 rows.
const EXTRA_MAX: usize = 128;
