//! Timing probe for the block encoder's borrowed input (issue #4959), on one
//! 8,192-row block of the ingest shape (`benches/common/ingest_shape.rs`).
//! Fixture only: it times the two inputs against each other and asserts that
//! both encode the same block, not a speed.
//!
//! The owned arm builds its cells as `writer.rs`'s block loop does today: a
//! per-row `Vec<(u32, ColumnValue)>` seeded with the previous row's length,
//! one `column_value` per present cell, a sort by column id, then each value
//! moved into a per-plan `vec![None; n]`. The borrowed arm pushes one
//! `CellRef` per present cell into a flat list and one row end per row. Both
//! arms share the fixed columns, the dense slot table and the plans, built
//! once outside the timed region, and neither carries stat winners.
//!
//! Expectation, written before the first run: the encode alone is equal
//! within noise (same staging code), and the build-and-encode total is 5 to
//! 20 percent lower for the borrowed arm, because the owned arm makes one
//! allocation per string cell (about 24 per row here).
//!
//! The borrowed encode includes regrouping the row-major cells by plan, which
//! the owned arm does in its build; the encode columns compare that against
//! the owned encode alone.
//!
//! Run with
//! `cargo test --release -p ravel-logseg --test borrowed_block_probe -- --ignored --nocapture`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[allow(dead_code)]
#[path = "../benches/common/ingest_shape.rs"]
mod ingest_shape;

use std::hint::black_box;
use std::time::{Duration, Instant};

use ravel_logseg::ColumnarLogBatch;
use ravel_logseg::block::{
    BlockStrDict, BlockWriteOut, BorrowedBlockInput, CellRef, ColumnPlan, ColumnarBlockInput,
    PageChoice, write_block_borrowed_with, write_block_columnar_with,
};
use ravel_logseg::record::ColumnValue;

const ROWS: usize = 8_192;
const REPS: usize = 7;
const FIRST_DYN: u32 = 10;
const ZSTD_LEVEL: i32 = 3;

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
    absent: Vec<bool>,
}

fn fixed(b: &ColumnarLogBatch) -> Fixed<'_> {
    let n = b.num_rows;
    let mut trace_slot = 0;
    let mut span_slot = 0;
    let mut trace_vals = Vec::new();
    let mut span_vals = Vec::new();
    for r in 0..n {
        if b.trace_id_validity.get(r) {
            trace_vals.push(&b.trace_id[trace_slot * 16..trace_slot * 16 + 16]);
            trace_slot += 1;
        }
        if b.span_id_validity.get(r) {
            span_vals.push(&b.span_id[span_slot * 8..span_slot * 8 + 8]);
            span_slot += 1;
        }
    }
    Fixed {
        ts: b.ts_ns.clone(),
        obs: b.observed_ts_ns.clone(),
        sref: b.stream_refs.clone(),
        sev: b.severity_num.clone(),
        flags: b.flags.clone(),
        sev_text: (0..n).map(|r| b.severity_text.get(r)).collect(),
        body: (0..n).map(|r| b.body.get(r)).collect(),
        trace_present: (0..n).map(|r| b.trace_id_validity.get(r)).collect(),
        trace_vals,
        span_present: (0..n).map(|r| b.span_id_validity.get(r)).collect(),
        span_vals,
        absent: vec![false; n],
    }
}

struct Timing {
    build: Duration,
    encode: Duration,
    out: BlockWriteOut,
}

fn owned_arm(
    b: &ColumnarLogBatch,
    f: &Fixed<'_>,
    slots: &[Vec<Option<usize>>],
    plans: &[ColumnPlan],
    no_dicts: &[Option<BlockStrDict<'_>>],
) -> Timing {
    let n = b.num_rows;
    let start = Instant::now();
    let mut blk_cols: Vec<Vec<(u32, ColumnValue)>> = Vec::with_capacity(n);
    let mut prev_cols_len = 0;
    for row in slots {
        let mut cols: Vec<(u32, ColumnValue)> = Vec::with_capacity(prev_cols_len);
        for (ci, c) in b.dyn_columns.iter().enumerate() {
            if let Some(dense) = row[ci] {
                cols.push((FIRST_DYN + ci as u32, c.cells.column_value(dense)));
            }
        }
        cols.sort_by_key(|(cid, _)| *cid);
        prev_cols_len = cols.len();
        blk_cols.push(cols);
    }
    let mut values: Vec<Vec<Option<ColumnValue>>> = plans.iter().map(|_| vec![None; n]).collect();
    for (li, cols) in blk_cols.into_iter().enumerate() {
        for (cid, cv) in cols {
            values[(cid - FIRST_DYN) as usize][li] = Some(cv);
        }
    }
    let stat_values: Vec<Vec<Option<ColumnValue>>> = plans.iter().map(|_| vec![None; n]).collect();
    let build = start.elapsed();
    let start = Instant::now();
    let out = write_block_columnar_with(
        &ColumnarBlockInput {
            n,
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
            attrs_raw_present: &f.absent,
            attrs_raw_vals: &[],
            plans,
            values: &values,
            stat_values: &stat_values,
            str_dicts: no_dicts,
        },
        ZSTD_LEVEL,
        PageChoice::Exhaustive,
    )
    .expect("owned");
    let encode = start.elapsed();
    drop(black_box(values));
    Timing { build, encode, out }
}

fn borrowed_arm(
    b: &ColumnarLogBatch,
    f: &Fixed<'_>,
    slots: &[Vec<Option<usize>>],
    plans: &[ColumnPlan],
    no_dicts: &[Option<BlockStrDict<'_>>],
) -> Timing {
    let n = b.num_rows;
    let start = Instant::now();
    let mut cells: Vec<(u32, CellRef<'_>)> = Vec::new();
    let mut cell_ends: Vec<u32> = Vec::with_capacity(n);
    for row in slots {
        for (ci, c) in b.dyn_columns.iter().enumerate() {
            if let Some(dense) = row[ci] {
                cells.push((FIRST_DYN + ci as u32, CellRef::of(&c.cells, dense)));
            }
        }
        cell_ends.push(cells.len() as u32);
    }
    let stat_ends = vec![0u32; n];
    let build = start.elapsed();
    let start = Instant::now();
    let out = write_block_borrowed_with(
        &BorrowedBlockInput {
            n,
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
            attrs_raw_present: &f.absent,
            attrs_raw_vals: &[],
            plans,
            cells: &cells,
            cell_ends: &cell_ends,
            stat_cells: &[],
            stat_ends: &stat_ends,
            str_dicts: no_dicts,
        },
        ZSTD_LEVEL,
        PageChoice::Exhaustive,
    )
    .expect("borrowed");
    let encode = start.elapsed();
    drop(black_box(cells));
    Timing { build, encode, out }
}

fn load_average() -> String {
    std::fs::read_to_string("/proc/loadavg")
        .map(|s| s.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
        .unwrap_or_else(|_| "unavailable".to_string())
}

fn per_row(d: Duration) -> f64 {
    d.as_nanos() as f64 / ROWS as f64
}

#[test]
#[ignore = "timing probe; run in release with --ignored --nocapture"]
fn borrowed_block_probe() {
    let records = ingest_shape::ingest_records(ROWS);
    let batch = ColumnarLogBatch::from_records(&records);
    assert_eq!(batch.num_rows, ROWS);
    let f = fixed(&batch);
    let by_column: Vec<Vec<Option<usize>>> = batch
        .dyn_columns
        .iter()
        .map(|c| {
            let mut next = 0;
            (0..ROWS)
                .map(|r| {
                    c.validity.get(r).then(|| {
                        next += 1;
                        next - 1
                    })
                })
                .collect()
        })
        .collect();
    let slots: Vec<Vec<Option<usize>>> = (0..ROWS)
        .map(|r| by_column.iter().map(|c| c[r]).collect())
        .collect();
    let plans: Vec<ColumnPlan> = batch
        .dyn_columns
        .iter()
        .enumerate()
        .map(|(ci, c)| ColumnPlan {
            column_id: FIRST_DYN + ci as u32,
            ty: c.field_type,
        })
        .collect();
    let no_dicts: Vec<Option<BlockStrDict<'_>>> = plans.iter().map(|_| None).collect();
    let cells: usize = slots.iter().flatten().filter(|s| s.is_some()).count();
    println!(
        "{ROWS} rows, {} dynamic columns, {cells} cells, zstd {ZSTD_LEVEL}, Exhaustive",
        plans.len()
    );
    println!(
        "rep first    load(1 5 15)     owned build/encode/total   borrowed build/encode/total  (ns/row)"
    );
    let mut encodes = (Vec::new(), Vec::new());
    let mut totals = (Vec::new(), Vec::new());
    for rep in 0..REPS {
        let load = load_average();
        let (owned, borrowed) = if rep % 2 == 0 {
            let o = owned_arm(&batch, &f, &slots, &plans, &no_dicts);
            (o, borrowed_arm(&batch, &f, &slots, &plans, &no_dicts))
        } else {
            let b = borrowed_arm(&batch, &f, &slots, &plans, &no_dicts);
            (owned_arm(&batch, &f, &slots, &plans, &no_dicts), b)
        };
        assert!(owned.out.payload == borrowed.out.payload, "rep {rep}");
        assert_eq!(owned.out.descs, borrowed.out.descs, "rep {rep}");
        let o = (per_row(owned.build), per_row(owned.encode));
        let b = (per_row(borrowed.build), per_row(borrowed.encode));
        println!(
            "{rep:>3} {:<8} {load:<16} {:>7.0} {:>7.0} {:>7.0}    {:>7.0} {:>7.0} {:>7.0}",
            if rep % 2 == 0 { "owned" } else { "borrowed" },
            o.0,
            o.1,
            o.0 + o.1,
            b.0,
            b.1,
            b.0 + b.1,
        );
        encodes.0.push(o.1);
        encodes.1.push(b.1);
        totals.0.push(o.0 + o.1);
        totals.1.push(b.0 + b.1);
    }
    let median = |v: &mut Vec<f64>| {
        v.sort_by(f64::total_cmp);
        v[v.len() / 2]
    };
    for (what, (owned, borrowed)) in [("encode", &mut encodes), ("total", &mut totals)] {
        assert_eq!((owned.len(), borrowed.len()), (REPS, REPS));
        let (o, b) = (median(owned), median(borrowed));
        println!(
            "median {what} ns/row: owned {o:.0}, borrowed {b:.0}, borrowed/owned {:.3}",
            b / o
        );
    }
}
