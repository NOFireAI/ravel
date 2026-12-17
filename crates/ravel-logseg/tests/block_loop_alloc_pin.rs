//! Allocation pin for the columnar writer's block loop (issue #3853).
//!
//! `RlogWriter::finish` on the columnar path gathers each block's fixed
//! columns, plans and dictionary ids into buffers it keeps across blocks, and
//! probes the object dictionary of a dictionary-shaped column once per entry
//! of the batch column's own dictionary, not once per cell. Two figures pin
//! that, each the difference between two flushes so the object's one-time
//! setup cancels:
//!
//! - what a second block of the same shape costs: a flush of two blocks less
//!   a flush of one, and the third block costs what the second does;
//! - what [`BLOCK_ROWS`] more rows cost inside one block: a flush of one
//!   block of twice the rows less a flush of one block.
//!
//! Every block holds the same rows but for their timestamps, so neither
//! figure counts a new dictionary value, POSTINGS term or bloom token.
//!
//! This file contains EXACTLY ONE test on purpose: it installs the
//! instrumented global allocator, which counts every allocation in the
//! process, so a second test running concurrently in the same binary would
//! pollute the count.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::alloc::System;

use ravel_logseg::footer::{kind, open};
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, LogRecord, LogStreamId, ObjectIdentity, RlogConfig, RlogWriter,
    read_section, stream_attrs_bytes,
};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const BLOCK_ROWS: usize = 256;
/// String and bytes columns the writer takes in dictionary shape.
const DICT_STRS: usize = 4;
/// String columns the writer takes cell by cell.
const PLAIN_STRS: usize = 2;

/// Record `i`. Everything but the timestamp depends on `i % BLOCK_ROWS`
/// alone, so each block of `BLOCK_ROWS` consecutive records repeats the one
/// before it.
fn record(i: usize, stream_attrs: &[u8]) -> LogRecord {
    let r = i % BLOCK_ROWS;
    let mut attrs = Vec::new();
    for c in 0..DICT_STRS {
        attrs.push((
            format!("d{c}"),
            AttrValue::Str(format!("d{c}-{}", (r + c) % 8)),
        ));
    }
    attrs.push(("db".to_string(), AttrValue::Bytes(vec![7u8; 1 + r % 4])));
    for c in 0..PLAIN_STRS {
        attrs.push((format!("p{c}"), AttrValue::Str(format!("p{c}-{}", r % 5))));
    }
    if r.is_multiple_of(2) {
        attrs.push(("half".to_string(), AttrValue::Str(format!("h{}", r % 6))));
    }
    attrs.push(("n0".to_string(), AttrValue::I64(r as i64 % 9)));
    attrs.push(("n1".to_string(), AttrValue::I64(r as i64 * 3)));
    attrs.push(("ok".to_string(), AttrValue::Bool(r.is_multiple_of(3))));
    LogRecord {
        stream_id: LogStreamId([1; 16]),
        stream_attrs: stream_attrs.to_vec(),
        ts_ns: 1_700_000_000_000_000_000 + i as i64,
        observed_ts_ns: 1_700_000_000_000_000_500 + i as i64,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: format!("request {} served", r % 16),
        trace_id: Some([r as u8; 16]),
        span_id: Some([r as u8; 8]),
        flags: 1,
        attrs,
    }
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

fn block_counts(object: &[u8]) -> Vec<u32> {
    let cfg = RlogConfig::default();
    let ftr = open(object).expect("open");
    let raw = read_section(object, ftr.section(kind::PAGE_DIR).expect("PAGE_DIR"), &cfg)
        .expect("read PAGE_DIR");
    let dir = PageDir::decode(&raw).expect("decode PAGE_DIR");
    dir.groups.iter().map(|g| g.block_count).collect()
}

/// Allocations and reallocations of one flush of `rows` records cut into
/// blocks of `block_rows`. Only `finish`, where the block loop runs, is under
/// the counter.
fn flush(rows: usize, block_rows: usize) -> usize {
    let stream_attrs = stream_attrs_bytes(
        &[(
            "service.name".to_string(),
            AttrValue::Str("svc".to_string()),
        )],
        "scope",
        "1",
        &[],
    );
    let records: Vec<LogRecord> = (0..rows).map(|i| record(i, &stream_attrs)).collect();
    let mut batch = ColumnarLogBatch::try_from_records(&records)
        .expect("batch")
        .with_dictionaries();
    let mut plain = 0;
    for (column, dict) in batch.dyn_columns.iter().zip(&mut batch.dyn_col_dicts) {
        if column.name.starts_with('p') || column.name == "half" {
            *dict = None;
            plain += 1;
        }
    }
    assert_eq!(plain, PLAIN_STRS + 1, "the cell-by-cell string columns");
    let dict_shaped = batch.dyn_col_dicts.iter().flatten().count();
    assert_eq!(dict_shaped, DICT_STRS + 1, "the dictionary-shaped columns");
    let cfg = RlogConfig {
        block_target_records: block_rows,
        ..RlogConfig::default()
    };
    let mut w = RlogWriter::new(cfg, identity()).with_indexed_fields(vec!["d0".to_string()]);
    w.push_columnar(batch).expect("push_columnar");
    let region = Region::new(GLOBAL);
    let object = w.finish().expect("finish");
    let stats = region.change();
    assert_eq!(
        block_counts(&object),
        vec![rows.div_ceil(block_rows) as u32],
        "{rows} rows in blocks of {block_rows}"
    );
    stats.allocations + stats.reallocations
}

/// What the second block of a flush costs, and the third. It was 3276 while
/// the block loop built its buffers anew for each block, copied a key for
/// every probe of the object dictionary and copied every distinct string of
/// a block for the row group dictionary decision.
const SECOND_BLOCK: usize = 1822;

/// What `BLOCK_ROWS` more rows cost a one-block flush. It was 2459 while each
/// cell of a dictionary-shaped column copied a key to probe the object
/// dictionary: 1280 of them here, one per row for each of the five
/// dictionary-shaped columns.
const MORE_ROWS: usize = 1166;

#[test]
fn a_second_block_costs_a_pinned_number_of_allocations() {
    // Warm any lazily built state before counting.
    let _ = flush(BLOCK_ROWS, BLOCK_ROWS);

    let one = flush(BLOCK_ROWS, BLOCK_ROWS);
    let two = flush(2 * BLOCK_ROWS, BLOCK_ROWS);
    let three = flush(3 * BLOCK_ROWS, BLOCK_ROWS);
    let wide = flush(2 * BLOCK_ROWS, 2 * BLOCK_ROWS);
    let second = two - one;
    let third = three - two;
    let more_rows = wide - one;
    println!(
        "one block {one}, two {two} (+{second}), three {three} (+{third}); \
         one block of {} rows {wide} (+{more_rows})",
        2 * BLOCK_ROWS
    );
    assert_eq!(second, SECOND_BLOCK, "the second block's allocations");
    assert_eq!(third, SECOND_BLOCK, "the third block's allocations");
    assert_eq!(more_rows, MORE_ROWS, "{BLOCK_ROWS} more rows in one block");
}
