//! The columnar writer's block loop refills one set of buffers for every
//! block: the gathered fixed columns, the block's plans and per-column cell
//! counts, its dictionary ids, and the marks that say which dictionary
//! entries a block's bloom already took (issue #3853). Each case here builds
//! an object of several blocks whose column sets differ from one block to the
//! next, once through [`RlogWriter::push`] of every record and once through
//! [`RlogWriter::push_columnar`], and asserts the two objects are the same
//! bytes. The row path builds each block from that block's rows alone and has
//! none of those buffers, so a buffer that reaches a block with the previous
//! block's contents shows as a difference.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parity.rs"]
mod parity;

use parity::{Built, STREAMS, T0, first_differing_section, footer_shape, stats_key, stream_attrs};
use proptest::prelude::*;
use ravel_logseg::{AttrValue, ColumnarLogBatch, LogRecord, PageChoice, RlogConfig, RlogWriter};

/// The dynamic columns a row can carry, in the order a record lists them.
/// Sorted by name they are `b0`, `n0`, `ok`, `s0`, `s1`, `s2`, so a budget of
/// four columns sends `s1` and `s2` to `attrs_raw`.
const POOL: [&str; 6] = ["s0", "s1", "s2", "b0", "n0", "ok"];

/// The string and bytes columns of [`POOL`], which a batch can carry in
/// dictionary shape.
const DICT_POOL: [&str; 4] = ["s0", "s1", "s2", "b0"];

const S0: [&str; 4] = ["alpha one", "beta two", "gamma", ""];
const S2: [&str; 3] = ["x", "yy", "zzz"];

fn value(column: usize, v: u8) -> AttrValue {
    match POOL[column] {
        "s0" => AttrValue::Str(S0[v as usize % S0.len()].to_string()),
        "s1" => AttrValue::Str(format!("v{}", v % 3)),
        "s2" => AttrValue::Str(S2[v as usize % S2.len()].to_string()),
        "b0" => AttrValue::Bytes(vec![v; 1 + v as usize % 3]),
        "n0" => AttrValue::I64(i64::from(v) - 2),
        _ => AttrValue::Bool(v.is_multiple_of(2)),
    }
}

/// What every row of one block has in common: which columns its rows may
/// carry, and whether they carry a trace id and a span id.
#[derive(Clone, Debug)]
struct BlockSpec {
    columns: [bool; 6],
    trace: bool,
    span: bool,
}

/// One row: a value seed per column, whether the row carries each column its
/// block allows, and a body seed.
#[derive(Clone, Debug)]
struct RowSpec {
    values: [u8; 6],
    present: [bool; 6],
    body: u8,
}

#[derive(Clone, Debug)]
struct Case {
    block_rows: usize,
    blocks: Vec<BlockSpec>,
    rows: Vec<RowSpec>,
    max_dynamic_columns: usize,
    group_target_blocks: usize,
    page_choice: PageChoice,
    /// Which of [`DICT_POOL`] the batches carry in dictionary shape.
    dict: [bool; 4],
}

impl Case {
    /// The case's records, on one stream with ascending timestamps, so block
    /// `k` of the object holds rows `k * block_rows..(k + 1) * block_rows`.
    fn records(&self) -> Vec<LogRecord> {
        let stream = stream_attrs(0);
        self.rows
            .iter()
            .enumerate()
            .map(|(i, row)| {
                let block = &self.blocks[i / self.block_rows];
                let attrs = (0..POOL.len())
                    .filter(|&c| block.columns[c] && row.present[c])
                    .map(|c| (POOL[c].to_string(), value(c, row.values[c])))
                    .collect();
                LogRecord {
                    stream_id: STREAMS[0],
                    stream_attrs: stream.clone(),
                    ts_ns: T0 + i as i64,
                    observed_ts_ns: T0 + i as i64 + i64::from(row.body % 2),
                    severity_num: 1 + row.body % 3,
                    severity_text: ["INFO", "WARN", ""][row.body as usize % 3].to_string(),
                    body: format!("line {} of the block", row.body % 5),
                    trace_id: block.trace.then_some([row.body.max(1); 16]),
                    span_id: block.span.then_some([row.body.max(1); 8]),
                    flags: u32::from(row.body % 2),
                    attrs,
                }
            })
            .collect()
    }

    /// Whether any row of block `k` carries column `c`.
    fn block_has(&self, k: usize, c: usize) -> bool {
        self.blocks[k].columns[c]
            && self.rows[k * self.block_rows..(k + 1) * self.block_rows]
                .iter()
                .any(|row| row.present[c])
    }

    /// Column `c` is in some block and in none of the rows of the next.
    fn drops_a_column(&self) -> bool {
        (1..self.blocks.len())
            .any(|k| (0..POOL.len()).any(|c| self.block_has(k - 1, c) && !self.block_has(k, c)))
    }

    /// A block carries trace ids and the next carries none.
    fn drops_trace(&self) -> bool {
        self.blocks.windows(2).any(|w| w[0].trace && !w[1].trace)
    }

    fn writer(&self) -> RlogWriter {
        let cfg = RlogConfig {
            block_target_records: self.block_rows,
            group_target_blocks: self.group_target_blocks,
            max_dynamic_columns: self.max_dynamic_columns,
            page_choice: self.page_choice,
            ..RlogConfig::default()
        };
        RlogWriter::new(cfg, parity::identity()).with_indexed_fields(vec!["s0".to_string()])
    }
}

fn finish(w: RlogWriter) -> Built {
    w.finish_with_stats()
        .map(|(bytes, stats)| (bytes, stats_key(&stats)))
        .map_err(|e| e.to_string())
}

fn write_rows(case: &Case, records: &[LogRecord]) -> Built {
    let mut w = case.writer();
    for r in records {
        w.push(r.clone()).map_err(|e| e.to_string())?;
    }
    finish(w)
}

/// The columnar path over `records` as two batches cut at `cut`, each with
/// the case's dictionary-shaped columns.
fn write_columnar(case: &Case, records: &[LogRecord], cut: usize) -> Built {
    let mut w = case.writer();
    for part in [&records[..cut], &records[cut..]] {
        let mut batch = ColumnarLogBatch::try_from_records(part)
            .map_err(|e| e.to_string())?
            .with_dictionaries();
        for (column, dict) in batch.dyn_columns.iter().zip(&mut batch.dyn_col_dicts) {
            let shaped = DICT_POOL
                .iter()
                .zip(case.dict)
                .any(|(name, on)| on && *name == column.name);
            if !shaped {
                *dict = None;
            }
        }
        if batch.dyn_col_dicts.iter().all(Option::is_none) {
            batch.dyn_col_dicts.clear();
        }
        w.push_columnar(batch).map_err(|e| e.to_string())?;
    }
    finish(w)
}

/// Asserts both paths build the same object, of one block per [`BlockSpec`],
/// and returns how many dynamic columns fell past the budget.
fn assert_parity(case: &Case, cut: usize) -> Result<u32, String> {
    let records = case.records();
    let (row, row_stats) = write_rows(case, &records).map_err(|e| format!("row path: {e}"))?;
    let (col, col_stats) =
        write_columnar(case, &records, cut).map_err(|e| format!("columnar path: {e}"))?;
    if row != col {
        return Err(format!(
            "bytes differ in {} (cut {cut}): {case:?}",
            first_differing_section(&row, &col)
        ));
    }
    if row_stats != col_stats {
        return Err(format!(
            "stats differ, row {row_stats:?} columnar {col_stats:?}: {case:?}"
        ));
    }
    let (blocks, _) = footer_shape(&row)?;
    if blocks != case.blocks.len() as u64 {
        return Err(format!(
            "{blocks} blocks for {} block specs: {case:?}",
            case.blocks.len()
        ));
    }
    let (.., dynamic_columns_overflowed, _, _) = row_stats;
    Ok(dynamic_columns_overflowed)
}

fn row(values: [u8; 6], body: u8) -> RowSpec {
    RowSpec {
        values,
        present: [true; 6],
        body,
    }
}

/// Three blocks of four rows. The first and third carry every column, a
/// trace id and a span id; the second carries `s0` alone, with no trace id
/// and no span id. So `s1`, `s2`, `b0`, `n0` and `ok` are present in block 1
/// and absent in block 2, and so are `attrs_raw` values wherever the budget
/// sends `s1` and `s2` there. `s0` holds "beta two" in all three blocks, so
/// each block's bloom has to take that dictionary entry again.
fn first_block_wider_than_the_second(
    max_dynamic_columns: usize,
    group_target_blocks: usize,
    page_choice: PageChoice,
    dict: [bool; 4],
) -> Case {
    let wide = BlockSpec {
        columns: [true; 6],
        trace: true,
        span: true,
    };
    let narrow = BlockSpec {
        columns: [true, false, false, false, false, false],
        trace: false,
        span: false,
    };
    let rows = vec![
        row([0, 0, 0, 1, 0, 0], 1),
        row([1, 1, 1, 2, 5, 1], 2),
        row([0, 2, 2, 3, 9, 0], 3),
        row([1, 0, 1, 1, 7, 1], 4),
        row([1, 0, 0, 0, 0, 0], 2),
        row([2, 0, 0, 0, 0, 0], 3),
        row([2, 0, 0, 0, 0, 0], 4),
        row([3, 0, 0, 0, 0, 0], 1),
        row([2, 2, 0, 3, 1, 1], 4),
        row([1, 1, 2, 2, 4, 0], 3),
        row([0, 0, 1, 1, 8, 1], 2),
        row([1, 2, 2, 3, 3, 0], 1),
    ];
    Case {
        block_rows: 4,
        blocks: vec![wide.clone(), narrow, wide],
        rows,
        max_dynamic_columns,
        group_target_blocks,
        page_choice,
        dict,
    }
}

#[test]
fn a_column_in_the_first_block_and_not_in_the_second() {
    let mut checked = 0;
    for max_dynamic_columns in [4, 1000] {
        for group_target_blocks in [1, 32] {
            for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
                for dict in [[false; 4], [true; 4], [true, false, true, false]] {
                    let case = first_block_wider_than_the_second(
                        max_dynamic_columns,
                        group_target_blocks,
                        page_choice,
                        dict,
                    );
                    assert!(case.drops_a_column() && case.drops_trace());
                    for cut in [0, 4, 6] {
                        let overflowed =
                            assert_parity(&case, cut).unwrap_or_else(|e| panic!("{e}"));
                        // Six columns: a budget of four leaves `s1` and `s2`
                        // to `attrs_raw`.
                        let expected = if max_dynamic_columns == 4 { 2 } else { 0 };
                        assert_eq!(overflowed, expected, "budget {max_dynamic_columns}");
                        checked += 1;
                    }
                }
            }
        }
    }
    assert_eq!(checked, 72);
}

fn arb_block() -> impl Strategy<Value = BlockSpec> {
    (
        prop::array::uniform6(any::<bool>()),
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(|(columns, trace, span)| BlockSpec {
            columns,
            trace,
            span,
        })
}

fn arb_row() -> impl Strategy<Value = RowSpec> {
    (
        prop::array::uniform6(0u8..4),
        prop::array::uniform6(prop::bool::weighted(0.8)),
        0u8..8,
    )
        .prop_map(|(values, present, body)| RowSpec {
            values,
            present,
            body,
        })
}

/// Two to six blocks of one to four rows each, with a cut for the two
/// batches of the columnar path.
fn arb_case() -> impl Strategy<Value = (Case, usize)> {
    (1..=4usize, 2..=6usize)
        .prop_flat_map(|(block_rows, blocks)| {
            (
                Just(block_rows),
                proptest::collection::vec(arb_block(), blocks),
                proptest::collection::vec(arb_row(), block_rows * blocks),
                prop::sample::select(vec![2usize, 4, 1000]),
                prop::sample::select(vec![1usize, 2, 32]),
                any::<bool>(),
                prop::array::uniform4(any::<bool>()),
                any::<prop::sample::Index>(),
            )
        })
        .prop_map(
            |(
                block_rows,
                blocks,
                rows,
                max_dynamic_columns,
                group_target_blocks,
                est,
                dict,
                cut,
            )| {
                let cut = cut.index(rows.len() + 1);
                let case = Case {
                    block_rows,
                    blocks,
                    rows,
                    max_dynamic_columns,
                    group_target_blocks,
                    page_choice: if est {
                        PageChoice::Estimated
                    } else {
                        PageChoice::Exhaustive
                    },
                    dict,
                };
                (case, cut)
            },
        )
}

/// Random cases of the property below.
const CASES: u32 = 256;

/// Random column sets per block. At least half the cases must hold a column
/// that some block carries and the next does not, and at least a tenth a
/// block with trace ids followed by one with none.
#[test]
fn blocks_of_differing_column_sets_build_the_row_path_object() {
    use proptest::test_runner::{Config, TestCaseError, TestRunner};
    use std::cell::Cell;

    let cases = Cell::new(0u32);
    let dropped_column = Cell::new(0u32);
    let dropped_trace = Cell::new(0u32);
    let mut runner = TestRunner::new(Config {
        cases: CASES,
        source_file: Some(file!()),
        ..Config::default()
    });
    let run = runner.run(&arb_case(), |(case, cut)| {
        assert_parity(&case, cut).map_err(TestCaseError::fail)?;
        cases.set(cases.get() + 1);
        dropped_column.set(dropped_column.get() + u32::from(case.drops_a_column()));
        dropped_trace.set(dropped_trace.get() + u32::from(case.drops_trace()));
        Ok(())
    });
    if let Err(e) = run {
        panic!("{e}");
    }
    let (cases, dropped_column, dropped_trace) =
        (cases.get(), dropped_column.get(), dropped_trace.get());
    assert!(cases >= CASES, "{cases} cases");
    assert!(
        dropped_column * 2 >= cases,
        "{dropped_column} of {cases} cases drop a column between two blocks"
    );
    assert!(
        dropped_trace * 10 >= cases,
        "{dropped_trace} of {cases} cases drop trace ids between two blocks"
    );
}
