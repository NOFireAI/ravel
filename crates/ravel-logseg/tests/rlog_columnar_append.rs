//! Moving columnar rows by range and in a given run order with
//! [`ColumnarBatchBuilder`] (issue #4950, issue #3853 phase 4).
//!
//! A batch built by appending row ranges, or row runs in any order, from
//! sources with different column sets and dictionary shapes equals
//! [`ColumnarLogBatch::from_records`] over the same rows in the same order,
//! row for row and cell for cell after dictionaries are resolved, residuals
//! and nested originals included; it passes [`ColumnarLogBatch::validate`];
//! its dictionaries follow the stated rule; and [`RlogWriter::push_columnar`]
//! writes it byte-identically to the `from_records` batch under every writer
//! setting the RLOG compactor applies.
#![allow(clippy::expect_used, clippy::unwrap_used)]
// A call's runs are a list of ranges; `vec![0..2]` is a list of one run.
#![allow(clippy::single_range_in_vec_init)]

#[path = "support/parity.rs"]
mod parity;

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;

use parity::*;
use proptest::prelude::*;
use ravel_logseg::columnar_batch::{AppendSource, ColumnarBatchBuilder};
use ravel_logseg::{
    AttrValue, ColumnSelection, ColumnarLogBatch, DynCells, FieldType, LogRecord, LogSegError,
    PageChoice, Predicate, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes,
};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn shuffle<T>(&mut self, v: &mut [T]) {
        for i in (1..v.len()).rev() {
            let j = self.below(i + 1);
            v.swap(i, j);
        }
    }
}

/// How a source batch is built from its records.
#[derive(Clone, Copy, Debug)]
enum Shape {
    /// `from_records`: no dictionaries.
    Plain,
    /// `from_records` with every string column dictionary-shaped.
    Dict,
    /// [`Shape::Dict`] with each dictionary reversed and holding entries no
    /// id references.
    PaddedDict,
    /// Gathered from a decoded RLOG block: dictionaries only on columns
    /// stored with dictionary pages.
    Gathered,
}

const SHAPES: [Shape; 4] = [
    Shape::Plain,
    Shape::Dict,
    Shape::PaddedDict,
    Shape::Gathered,
];

/// A source batch and the records of its rows, in row order.
struct Source {
    batch: ColumnarLogBatch,
    records: Vec<LogRecord>,
}

/// `b` with every dictionary reversed and `extra` entries added that no id
/// references.
fn padded(mut b: ColumnarLogBatch, extra: &[&[u8]]) -> ColumnarLogBatch {
    for d in b.dyn_col_dicts.iter_mut().flatten() {
        let shift = extra.len() as u32;
        let mut distinct: Vec<Vec<u8>> = extra.iter().map(|e| e.to_vec()).collect();
        distinct.append(&mut d.distinct);
        distinct.reverse();
        let len = distinct.len() as u32;
        d.distinct = distinct;
        for id in &mut d.ids {
            *id = len - 1 - (*id + shift);
        }
    }
    b
}

fn source(records: &[LogRecord], shape: Shape) -> Source {
    let batch = match shape {
        Shape::Plain => ColumnarLogBatch::from_records(records),
        Shape::Dict => ColumnarLogBatch::from_records(records).with_dictionaries(),
        Shape::PaddedDict => padded(
            ColumnarLogBatch::from_records(records).with_dictionaries(),
            &[b"never", b"unused"],
        ),
        Shape::Gathered if !records.is_empty() => {
            let cfg = RlogConfig {
                block_target_records: 100_000,
                page_choice: PageChoice::Exhaustive,
                ..RlogConfig::default()
            };
            let mut w = RlogWriter::new(cfg, identity());
            for r in records {
                w.push(r.clone()).expect("push");
            }
            let object = w.finish().expect("input object");
            let reader = RlogReader::new(&object, &RlogConfig::default()).expect("reader");
            let all = Predicate::And(vec![]);
            let mut owned = reader
                .scan_blocks(&all, &[], &ColumnSelection::all())
                .expect("scan");
            let mut rebuilt = reader
                .scan_blocks(&all, &[], &ColumnSelection::all())
                .expect("scan");
            let block = owned
                .next_row_block(&object)
                .expect("row block")
                .expect("one block");
            let records = rebuilt
                .next_block(&object)
                .expect("block")
                .expect("one block");
            assert!(owned.next_row_block(&object).expect("block").is_none());
            let batch = block.gather(0..block.len()).expect("gather");
            return Source { batch, records };
        }
        Shape::Gathered => ColumnarLogBatch::from_records(records),
    };
    Source {
        batch,
        records: records.to_vec(),
    }
}

/// Records with every attribute shape: low-cardinality strings, a
/// high-cardinality string, an i64, an f64, a bool, raw bytes, a list, a
/// name whose type changes by row, absent attributes, and a within-record
/// duplicate.
fn rich_corpus(n: usize, seed: u64) -> Vec<LogRecord> {
    let mut rng = Rng(seed | 1);
    (0..n)
        .map(|i| {
            let r = rng.next();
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
                attrs.push(("code".to_string(), AttrValue::I64(((r >> 35) % 9) as i64)));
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
                    "blob".to_string(),
                    AttrValue::Bytes(vec![(r >> 53) as u8 % 3, 0xFF]),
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
            if i % 29 == 0 {
                attrs.push(("region".to_string(), AttrValue::Str("dup".to_string())));
            }
            rec(stream, ts, format!("line {} of {}", i % 13, stream), attrs)
        })
        .collect()
}

/// `records` with source `k`'s column set: all columns; no `code`, `blob`
/// or `tags`; `code` as a string and no `region`; or only the first
/// attribute.
fn reshape(k: usize, records: &[LogRecord]) -> Vec<LogRecord> {
    records
        .iter()
        .cloned()
        .map(|mut r| {
            match k % 4 {
                0 => {}
                1 => r
                    .attrs
                    .retain(|(n, _)| !matches!(n.as_str(), "code" | "blob" | "tags")),
                2 => {
                    r.attrs.retain(|(n, _)| n != "region");
                    for (n, v) in &mut r.attrs {
                        if let ("code", AttrValue::I64(x)) = (n.as_str(), &*v) {
                            *v = AttrValue::Str(format!("c{x}"));
                        }
                    }
                }
                _ => r.attrs.truncate(1),
            }
            r
        })
        .collect()
}

/// Four sources of 150 rows, one per column set, each column set meeting
/// a different source shape per seed.
fn sources(seed: u64) -> Vec<Source> {
    let records = rich_corpus(600, seed);
    (0..4)
        .map(|k| {
            source(
                &reshape(k, &records[k * 150..(k + 1) * 150]),
                SHAPES[(k + seed as usize) % 4],
            )
        })
        .collect()
}

/// Cuts `0..n` into consecutive ranges of `lens` rows each, the last one
/// clipped.
fn tile(rng: &mut Rng, n: usize, lens: Range<usize>) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < n {
        let len = lens.start + rng.below(lens.len());
        out.push(at..(at + len).min(n));
        at = (at + len).min(n);
    }
    out
}

/// One append: a source and the runs it moves.
type Call = (usize, Vec<Range<usize>>);

/// Every row of every source in pieces of up to 40 rows (some empty), each
/// one `append_rows` call, in a random order across sources.
fn piece_calls(rng: &mut Rng, sources: &[Source]) -> Vec<Call> {
    let mut calls: Vec<Call> = Vec::new();
    for (s, src) in sources.iter().enumerate() {
        for r in tile(rng, src.batch.num_rows, 0..41) {
            calls.push((s, vec![r]));
        }
    }
    rng.shuffle(&mut calls);
    calls
}

/// Every row of every source in runs of one to three rows, permuted, then
/// grouped into `append_row_runs` calls of up to 50 runs, the calls in a
/// random order across sources.
fn run_calls(rng: &mut Rng, sources: &[Source]) -> Vec<Call> {
    let mut calls: Vec<Call> = Vec::new();
    for (s, src) in sources.iter().enumerate() {
        let mut runs = tile(rng, src.batch.num_rows, 1..4);
        rng.shuffle(&mut runs);
        while !runs.is_empty() {
            let take = (1 + rng.below(50)).min(runs.len());
            calls.push((s, runs.drain(..take).collect()));
        }
    }
    rng.shuffle(&mut calls);
    calls
}

/// The batch `calls` build and the records of its rows, in order.
fn build(sources: &[Source], calls: &[Call]) -> (ColumnarLogBatch, Vec<LogRecord>) {
    let prepared: Vec<AppendSource<'_>> = sources
        .iter()
        .map(|s| AppendSource::new(&s.batch).expect("prepare"))
        .collect();
    let mut builder = ColumnarBatchBuilder::new();
    let mut records = Vec::new();
    for (s, runs) in calls {
        if let [one] = runs.as_slice() {
            builder
                .append_rows(&prepared[*s], one.clone())
                .expect("append_rows");
        } else {
            builder
                .append_row_runs(&prepared[*s], runs)
                .expect("append_row_runs");
        }
        for r in runs {
            records.extend_from_slice(&sources[*s].records[r.clone()]);
        }
        assert_eq!(builder.num_rows(), records.len());
    }
    (builder.finish().expect("finish"), records)
}

/// One row of a batch, independent of stream and column order: its fixed
/// fields, stream identity, column cells sorted by `(name, type)` with each
/// value resolved (a nested cell to its original), and residuals.
type CanonRow = (
    (i64, i64, u8, u32),
    (Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>),
    ([u8; 16], Vec<u8>),
    Vec<(String, u8, String)>,
    Vec<(String, AttrValue)>,
);

/// The rows of `batch` in order, after [`ColumnarLogBatch::validate`]
/// accepts it.
fn canon(batch: &ColumnarLogBatch) -> Vec<CanonRow> {
    batch.validate().expect("valid batch");
    let mut trace_slot = 0;
    let mut span_slot = 0;
    let mut slots = vec![0usize; batch.dyn_columns.len()];
    (0..batch.num_rows)
        .map(|row| {
            let trace = batch.trace_id_validity.get(row).then(|| {
                trace_slot += 1;
                batch.trace_id_at(trace_slot - 1).to_vec()
            });
            let span = batch.span_id_validity.get(row).then(|| {
                span_slot += 1;
                batch.span_id_at(span_slot - 1).to_vec()
            });
            let sref = batch.stream_refs[row] as usize;
            let mut cells = Vec::new();
            for (ci, c) in batch.dyn_columns.iter().enumerate() {
                if c.validity.get(row) {
                    let v = c.cells.value(slots[ci]).expect("cell");
                    slots[ci] += 1;
                    cells.push((c.name.clone(), c.field_type.to_u8(), format!("{v:?}")));
                }
            }
            cells.sort();
            (
                (
                    batch.ts_ns[row],
                    batch.observed_ts_ns[row],
                    batch.severity_num[row],
                    batch.flags[row],
                ),
                (
                    batch.severity_text.get(row).to_vec(),
                    batch.body.get(row).to_vec(),
                    trace,
                    span,
                ),
                (batch.stream_ids[sref].0, batch.stream_attrs[sref].clone()),
                cells,
                batch.residual_attrs[row].clone(),
            )
        })
        .collect()
}

/// Asserts every dictionary resolves each id to its cell's bytes, holds no
/// entry twice and no entry no id references.
fn assert_dicts_sound(batch: &ColumnarLogBatch) {
    batch.validate().expect("valid batch");
    for (c, d) in batch.dyn_columns.iter().zip(&batch.dyn_col_dicts) {
        let Some(d) = d else { continue };
        assert_eq!(d.ids.len(), c.cells.len(), "column {:?}", c.name);
        for (slot, id) in d.ids.iter().enumerate() {
            assert_eq!(
                d.distinct[*id as usize].as_slice(),
                c.cells.bytes_at(slot).expect("string column"),
                "column {:?} slot {slot}",
                c.name
            );
        }
        let unique: HashSet<&Vec<u8>> = d.distinct.iter().collect();
        assert_eq!(unique.len(), d.distinct.len(), "column {:?}", c.name);
        let used: HashSet<u32> = d.ids.iter().copied().collect();
        assert_eq!(used.len(), d.distinct.len(), "column {:?}", c.name);
    }
}

/// Per `(name, type)` the calls move a cell of: whether every moved cell
/// came from a dictionary-shaped `Str`/`Bytes` source column, the rule the
/// built column's dictionary follows.
fn expected_dict_shape(sources: &[Source], calls: &[Call]) -> BTreeMap<(String, u8), bool> {
    let mut out = BTreeMap::new();
    for (s, runs) in calls {
        let b = &sources[*s].batch;
        for (ci, c) in b.dyn_columns.iter().enumerate() {
            if !runs
                .iter()
                .any(|r| r.clone().any(|row| c.validity.get(row)))
            {
                continue;
            }
            let dict = matches!(c.field_type, FieldType::Str | FieldType::Bytes)
                && b.dyn_col_dicts.get(ci).is_some_and(Option::is_some);
            *out.entry((c.name.clone(), c.field_type.to_u8()))
                .or_insert(true) &= dict;
        }
    }
    out
}

fn dict_shape(batch: &ColumnarLogBatch) -> BTreeMap<(String, u8), bool> {
    batch
        .dyn_columns
        .iter()
        .enumerate()
        .map(|(ci, c)| {
            let dict = batch.dyn_col_dicts.get(ci).is_some_and(Option::is_some);
            ((c.name.clone(), c.field_type.to_u8()), dict)
        })
        .collect()
}

/// Asserts `calls` over `sources` build the `from_records` batch of their
/// rows, with sound dictionaries following the stated rule.
fn assert_built(sources: &[Source], calls: &[Call], what: &str) {
    let (built, records) = build(sources, calls);
    assert_eq!(
        canon(&built),
        canon(&ColumnarLogBatch::from_records(&records)),
        "{what}"
    );
    assert_dicts_sound(&built);
    assert_eq!(
        dict_shape(&built),
        expected_dict_shape(sources, calls),
        "{what}"
    );
}

#[test]
fn append_rows_equals_from_records_over_any_partition() {
    let (mut dict_columns, mut plain_str_columns) = (0, 0);
    for seed in 0..8u64 {
        let sources = sources(seed);
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let calls = piece_calls(&mut rng, &sources);
        assert_built(&sources, &calls, &format!("seed {seed}"));
        for (k, dict) in expected_dict_shape(&sources, &calls) {
            match (k.1, dict) {
                (_, true) => dict_columns += 1,
                (1 | 5, false) => plain_str_columns += 1,
                _ => {}
            }
        }
    }
    assert!(dict_columns > 0 && plain_str_columns > 0);
}

#[test]
fn append_row_runs_equals_from_records_of_permuted_runs() {
    for seed in 0..8u64 {
        let sources = sources(seed);
        let mut rng = Rng(seed.wrapping_mul(0xD1B5_4A32_D192_ED03) | 1);
        let calls = run_calls(&mut rng, &sources);
        assert!(calls.iter().any(|(_, runs)| runs.len() > 1));
        assert_built(&sources, &calls, &format!("seed {seed}"));
    }
}

/// The batches one emit pushes: calls built into a batch, taken whenever it
/// holds at least `rows` rows, and the `from_records` batches of the same
/// rows cut at the same points.
fn emitted(
    sources: &[Source],
    calls: &[Call],
    rows: usize,
) -> (Vec<ColumnarLogBatch>, Vec<ColumnarLogBatch>) {
    let prepared: Vec<AppendSource<'_>> = sources
        .iter()
        .map(|s| AppendSource::new(&s.batch).expect("prepare"))
        .collect();
    let mut builder = ColumnarBatchBuilder::new();
    let (mut built, mut expected, mut records) = (Vec::new(), Vec::new(), Vec::new());
    for (i, (s, runs)) in calls.iter().enumerate() {
        builder
            .append_row_runs(&prepared[*s], runs)
            .expect("append");
        for r in runs {
            records.extend_from_slice(&sources[*s].records[r.clone()]);
        }
        if builder.num_rows() >= rows || i + 1 == calls.len() {
            built.push(builder.take().expect("take"));
            expected.push(ColumnarLogBatch::from_records(&records));
            records.clear();
        }
    }
    assert!(builder.is_empty());
    (built, expected)
}

#[test]
fn every_compactor_setting_writes_built_batches_identically() {
    let sources = sources(3);
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let mut calls = piece_calls(&mut rng, &sources);
    calls.extend(run_calls(&mut rng, &sources));
    let (built, expected) = emitted(&sources, &calls, 400);
    assert!(built.len() > 1, "{} batches", built.len());
    assert!(
        built
            .iter()
            .any(|b| b.dyn_col_dicts.iter().any(Option::is_some)),
        "no built batch carries a dictionary"
    );
    for (b, e) in built.iter().zip(&expected) {
        assert_eq!(canon(b), canon(e));
    }
    let cross = settings_cross();
    let mut failures = Vec::new();
    for s in &cross {
        let write = |batches: &[ColumnarLogBatch]| {
            let mut w = writer(s);
            for b in batches {
                w.push_columnar(b.clone()).expect("push_columnar");
            }
            finish(w)
        };
        let (got, want) = (write(&built), write(&expected));
        match (&got, &want) {
            (Ok(g), Ok(w)) if g == w => {}
            (Ok((g, _)), Ok((w, _))) => failures.push(format!(
                "settings {s:?}: first differing section {}",
                first_differing_section(w, g)
            )),
            _ => failures.push(format!("settings {s:?}: {got:?} / {want:?}")),
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} settings diverge; first: {}",
        failures.len(),
        cross.len(),
        failures[0]
    );
}

/// One record of stream 0 per attribute list, in order.
fn rows(attrs: &[Vec<(&str, AttrValue)>]) -> Vec<LogRecord> {
    attrs
        .iter()
        .enumerate()
        .map(|(i, a)| {
            rec(
                0,
                T0 + i as i64,
                format!("row {i}"),
                a.iter().map(|(k, v)| (k.to_string(), v.clone())).collect(),
            )
        })
        .collect()
}

fn s(v: &str) -> AttrValue {
    AttrValue::Str(v.to_string())
}

fn column<'b>(
    batch: &'b ColumnarLogBatch,
    name: &str,
    ty: FieldType,
) -> &'b ravel_logseg::DynColumn {
    batch
        .dyn_columns
        .iter()
        .find(|c| c.name == name && c.field_type == ty)
        .unwrap_or_else(|| panic!("column {name:?} {ty:?}"))
}

fn presence(c: &ravel_logseg::DynColumn, rows: usize) -> Vec<bool> {
    (0..rows).map(|r| c.validity.get(r)).collect()
}

#[test]
fn differing_column_sets_union_with_nulls_in_both_orders() {
    let a = source(
        &rows(&[vec![("x", s("a0"))], vec![("x", s("a1"))]]),
        Shape::Plain,
    );
    let b = source(
        &rows(&[
            vec![("y", AttrValue::I64(1))],
            vec![("y", AttrValue::I64(2))],
            vec![],
        ]),
        Shape::Plain,
    );
    let both = [a, b];
    for (order, x_present, y_present) in [
        (
            [0, 1],
            [true, true, false, false, false],
            [false, false, true, true, false],
        ),
        (
            [1, 0],
            [false, false, false, true, true],
            [true, true, false, false, false],
        ),
    ] {
        let calls: Vec<Call> = order
            .iter()
            .map(|&s| (s, vec![0..both[s].batch.num_rows]))
            .collect();
        assert_built(&both, &calls, &format!("order {order:?}"));
        let (built, _) = build(&both, &calls);
        assert_eq!(built.dyn_columns.len(), 2);
        let x = column(&built, "x", FieldType::Str);
        assert_eq!(presence(x, 5), x_present, "order {order:?}");
        assert_eq!(x.cells.len(), 2);
        let y = column(&built, "y", FieldType::I64);
        assert_eq!(presence(y, 5), y_present, "order {order:?}");
        assert_eq!(y.cells.len(), 2);
    }
}

/// Distinguishes null padding from padding with empty strings: rows from a
/// source without the column must be absent, not present and empty.
#[test]
fn a_column_missing_from_a_source_is_null_over_its_rows() {
    let without = source(&rows(&[vec![], vec![], vec![]]), Shape::Plain);
    let with = source(
        &rows(&[vec![("x", s("v0"))], vec![("x", s("v1"))]]),
        Shape::Dict,
    );
    let both = [without, with];
    // The column first appears after three rows exist, and three more rows
    // follow it from the source without it.
    let calls: Vec<Call> = vec![(0, vec![0..3]), (1, vec![0..2]), (0, vec![0..3])];
    assert_built(&both, &calls, "late column");
    let (built, _) = build(&both, &calls);
    let x = column(&built, "x", FieldType::Str);
    assert_eq!(
        presence(x, 8),
        [false, false, false, true, true, false, false, false]
    );
    assert_eq!(x.cells.len(), 2);
    assert_eq!(x.cells.value(0).expect("cell"), s("v0"));
    assert_eq!(x.cells.value(1).expect("cell"), s("v1"));
}

#[test]
fn one_name_with_two_types_makes_two_columns() {
    let a = source(&rows(&[vec![("k", s("one"))]]), Shape::Dict);
    let b = source(&rows(&[vec![("k", AttrValue::I64(1))]]), Shape::Plain);
    let both = [a, b];
    let calls: Vec<Call> = vec![(0, vec![0..1]), (1, vec![0..1]), (0, vec![0..1])];
    assert_built(&both, &calls, "two types");
    let (built, _) = build(&both, &calls);
    assert_eq!(built.dyn_columns.len(), 2);
    assert_eq!(
        presence(column(&built, "k", FieldType::Str), 3),
        [true, false, true]
    );
    assert_eq!(
        presence(column(&built, "k", FieldType::I64), 3),
        [false, true, false]
    );
    // The string column took only dictionary-shaped cells.
    let str_at = built
        .dyn_columns
        .iter()
        .position(|c| c.field_type == FieldType::Str)
        .expect("string column");
    assert!(built.dyn_col_dicts[str_at].is_some());
}

/// Two sources whose dictionaries hold overlapping and disjoint values under
/// different ids and entries no id references. Distinguishes merging by
/// value from concatenating source ids unchanged.
#[test]
fn dictionaries_merge_by_value_across_different_ids() {
    let a = source(
        &rows(&[
            vec![("r", s("eu")), ("q", s("a"))],
            vec![("r", s("us")), ("q", s("b"))],
            vec![("r", s("eu"))],
        ]),
        Shape::PaddedDict,
    );
    let b = source(
        &rows(&[
            vec![("r", s("ap")), ("q", s("c"))],
            vec![("r", s("us")), ("q", s("d"))],
            vec![("r", s("ap"))],
        ]),
        Shape::Dict,
    );
    let both = [a, b];
    // Source b's ids differ from a's for the same value: a's dictionary is
    // reversed and padded.
    let ida = |name: &str, v: &[u8]| {
        let ci = both[0]
            .batch
            .dyn_columns
            .iter()
            .position(|c| c.name == name)
            .expect("column");
        let d = both[0].batch.dyn_col_dicts[ci].as_ref().expect("dict");
        d.distinct.iter().position(|e| e == v).expect("entry")
    };
    assert_ne!(ida("r", b"us"), 1);
    let calls: Vec<Call> = vec![(1, vec![1..3]), (0, vec![0..3]), (1, vec![0..1])];
    assert_built(&both, &calls, "merge by value");
    let (built, _) = build(&both, &calls);
    let dict = |name: &str| {
        let ci = built
            .dyn_columns
            .iter()
            .position(|c| c.name == name)
            .expect("column");
        built.dyn_col_dicts[ci].clone().expect("dictionary-shaped")
    };
    let r = dict("r");
    assert_eq!(r.distinct, [b"us".to_vec(), b"ap".to_vec(), b"eu".to_vec()]);
    assert_eq!(r.ids, [0, 1, 2, 0, 2, 1]);
    let q = dict("q");
    assert_eq!(
        q.distinct,
        [b"d".to_vec(), b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
    );
    assert_eq!(q.ids, [0, 1, 2, 3]);
    for d in [&r, &q] {
        assert!(!d.distinct.iter().any(|e| e == b"never" || e == b"unused"));
    }
}

/// The fallback rule: a column stays dictionary-shaped while every cell
/// moved into it came from a dictionary-shaped source column; the first
/// cell from a plain one makes it plain, in either order, and a plain
/// source that moves no cell of the column leaves it alone.
#[test]
fn a_plain_contribution_makes_only_its_column_plain() {
    let dict = source(
        &rows(&[vec![("p", s("x")), ("d", s("y"))], vec![("p", s("z"))]]),
        Shape::Dict,
    );
    let plain = source(
        &rows(&[vec![("p", s("x"))], vec![("other", s("w"))]]),
        Shape::Plain,
    );
    let both = [dict, plain];
    for calls in [
        vec![(0, vec![0..2]), (1, vec![0..2])],
        vec![(1, vec![0..2]), (0, vec![0..2])],
    ] {
        assert_built(&both, &calls, &format!("{calls:?}"));
        let (built, _) = build(&both, &calls);
        let shape = dict_shape(&built);
        assert!(!shape[&("p".to_string(), 1)], "{calls:?}");
        assert!(shape[&("d".to_string(), 1)], "{calls:?}");
        assert!(!shape[&("other".to_string(), 1)], "{calls:?}");
    }
    // Row 1 of the plain source holds no cell of `p` or `d`.
    let calls: Vec<Call> = vec![(0, vec![0..2]), (1, vec![1..2])];
    assert_built(&both, &calls, "no plain cell");
    let (built, _) = build(&both, &calls);
    assert!(dict_shape(&built)[&("p".to_string(), 1)]);
    // Every cell plain: no dictionary at all.
    let calls: Vec<Call> = vec![(1, vec![0..2])];
    let (built, _) = build(&both, &calls);
    assert!(built.dyn_col_dicts.is_empty());
}

/// Distinguishes emitting runs in the order given from emitting them
/// ascending.
#[test]
fn append_row_runs_keeps_the_given_run_order() {
    let src = source(
        &rows(
            &(0..7)
                .map(|i| vec![("i", AttrValue::I64(i))])
                .collect::<Vec<_>>(),
        ),
        Shape::Plain,
    );
    let calls: Vec<Call> = vec![(0, vec![5..7, 0..2, 4..5, 2..3, 3..3, 2..3])];
    let (built, _) = build(std::slice::from_ref(&src), &calls);
    let order: Vec<i64> = (0..built.num_rows)
        .map(|slot| match built.dyn_columns[0].cells.value(slot) {
            Ok(AttrValue::I64(v)) => v,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(order, [5, 6, 0, 1, 4, 2, 2]);
    assert_built(std::slice::from_ref(&src), &calls, "given order");
}

#[test]
fn a_stream_blob_conflict_is_refused_before_anything_changes() {
    let good = source(&rows(&[vec![("x", s("a"))], vec![]]), Shape::Plain);
    // Stream 2 is new to the builder and precedes the conflict, so the
    // refusal must take it back out.
    let mut conflicting = vec![rec(
        2,
        T0,
        "new".into(),
        vec![("x", s("b"))]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )];
    let mut clash = rec(0, T0, "clash".into(), vec![("z".to_string(), s("c"))]);
    clash.stream_attrs = stream_attrs_bytes(
        &[("service.name".to_string(), s("other"))],
        "scope",
        "1.0",
        &[],
    );
    conflicting.push(clash);
    let bad = source(&conflicting, Shape::Plain);
    let (good_src, bad_src) = (
        AppendSource::new(&good.batch).expect("prepare"),
        AppendSource::new(&bad.batch).expect("prepare"),
    );
    let mut builder = ColumnarBatchBuilder::new();
    builder.append_rows(&good_src, 0..2).expect("append");
    let refused = builder.append_rows(&bad_src, 0..2);
    assert!(
        matches!(refused, Err(LogSegError::InconsistentStreamAttrs(_))),
        "{refused:?}"
    );
    assert_eq!(builder.num_rows(), 2);
    // The row of stream 2 alone is fine, and lands after the refusal.
    builder.append_rows(&bad_src, 0..1).expect("append");
    builder.append_rows(&good_src, 1..2).expect("append");
    let built = builder.finish().expect("finish");
    let mut records = good.records.clone();
    records.push(bad.records[0].clone());
    records.push(good.records[1].clone());
    assert_eq!(
        canon(&built),
        canon(&ColumnarLogBatch::from_records(&records))
    );
    assert_eq!(built.stream_ids, [STREAMS[0], STREAMS[2]]);
    assert!(!built.dyn_columns.iter().any(|c| c.name == "z"));
}

#[test]
fn a_run_past_the_source_is_refused_before_anything_changes() {
    let src = source(&rows(&[vec![("x", s("a"))], vec![]]), Shape::Plain);
    let prepared = AppendSource::new(&src.batch).expect("prepare");
    let mut builder = ColumnarBatchBuilder::new();
    let refused = builder.append_row_runs(&prepared, &[0..1, 1..3]);
    assert!(
        matches!(refused, Err(LogSegError::LimitExceeded(_))),
        "{refused:?}"
    );
    assert!(builder.is_empty());
    builder.append_rows(&prepared, 0..2).expect("append");
    let built = builder.finish().expect("finish");
    assert_eq!(canon(&built), canon(&src.batch));
}

#[test]
fn a_structurally_malformed_source_is_refused_when_prepared() {
    let src = source(&rows(&[vec![("x", s("a"))], vec![]]), Shape::Plain);
    let mut short = src.batch.clone();
    short.ts_ns.pop();
    assert!(matches!(
        AppendSource::new(&short),
        Err(LogSegError::MalformedColumnarBatch(_))
    ));
    let mut bad_ref = src.batch.clone();
    bad_ref.stream_refs[1] = 9;
    assert!(matches!(
        AppendSource::new(&bad_ref),
        Err(LogSegError::MalformedColumnarBatch(_))
    ));
    // Content is left to the final validate: a non-UTF-8 string cell is
    // moved unchanged and the built batch fails validate.
    let mut not_utf8 = src.batch.clone();
    if let DynCells::Str(v) = &mut not_utf8.dyn_columns[0].cells {
        let mut fresh = ravel_logseg::VarBytes::new();
        fresh.push(&[0xFF]);
        *v = fresh;
    }
    let prepared = AppendSource::new(&not_utf8).expect("structure is sound");
    let mut builder = ColumnarBatchBuilder::new();
    builder.append_rows(&prepared, 0..2).expect("append");
    let built = builder.finish().expect("finish");
    assert!(matches!(
        built.validate(),
        Err(LogSegError::MalformedColumnarBatch(_))
    ));
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]

    /// Random records in two sources of random shapes, moved as random
    /// pieces and as permuted runs: both builds equal `from_records` of
    /// the rows they move.
    #[test]
    fn random_pieces_and_runs_equal_from_records(
        a in arb_records(40),
        b in arb_records(40),
        shapes in (0..4usize, 0..4usize),
        seed in any::<u64>(),
    ) {
        let sources = [source(&a, SHAPES[shapes.0]), source(&reshape(2, &b), SHAPES[shapes.1])];
        let mut rng = Rng(seed | 1);
        for calls in [piece_calls(&mut rng, &sources), run_calls(&mut rng, &sources)] {
            let (built, records) = build(&sources, &calls);
            prop_assert_eq!(canon(&built), canon(&ColumnarLogBatch::from_records(&records)));
            prop_assert_eq!(dict_shape(&built), expected_dict_shape(&sources, &calls));
        }
    }
}
