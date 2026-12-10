//! Building run batches from run-batch fragments with [`RunBatchBuilder`]
//! (issue #3853, run-space merge and encode, task RS-L2).
//!
//! Over random source run batches whose run columns cover every cell type
//! (I64; F64 with 0.0, -0.0 and NaN payloads; Bool; Bytes with nested List
//! and Map originals; Str with empty values), with one name under two types
//! and cell-tier columns of the same names, moved as random pieces and as
//! permuted runs, with the set cap forced low or left at its default:
//!
//! - the built batch's `to_columnar()` carries, row for row, exactly the
//!   cells [`ColumnarBatchBuilder`] builds from the same appends of the
//!   sources' `to_columnar()` batches, floats compared by bit pattern;
//! - its run tables hold distinct values, its sets distinct contents, no two
//!   adjacent runs share a set, and it holds no more non-empty sets than the
//!   cap allows;
//! - a builder reused after `take` builds the second batch as a fresh one
//!   would.
#![allow(clippy::expect_used, clippy::unwrap_used)]
// A call's runs are a list of ranges; `vec![0..2]` is a list of one run.
#![allow(clippy::single_range_in_vec_init)]

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;

use proptest::prelude::*;
use ravel_logseg::columnar_batch::{AppendSource, ColumnarBatchBuilder};
use ravel_logseg::record::canonical_value_bytes;
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, DynCells, FieldType, LogRecord, LogStreamId, RunAppendSource,
    RunBatchBuilder, RunColumn, RunLogBatch, SetCap,
};

const NAMES: [&str; 3] = ["a", "f", "k"];

fn field_type(v: &AttrValue) -> FieldType {
    match v {
        AttrValue::Str(_) => FieldType::Str,
        AttrValue::I64(_) => FieldType::I64,
        AttrValue::F64(_) => FieldType::F64,
        AttrValue::Bool(_) => FieldType::Bool,
        AttrValue::Bytes(_) | AttrValue::List(_) | AttrValue::Map(_) => FieldType::Bytes,
    }
}

/// A value's identity, floats by bit pattern, nested originals included.
fn key(v: &AttrValue) -> String {
    match v {
        AttrValue::Str(s) => format!("s{s:?}"),
        AttrValue::I64(x) => format!("i{x}"),
        AttrValue::F64(x) => format!("f{:016x}", x.to_bits()),
        AttrValue::Bool(x) => format!("b{x}"),
        AttrValue::Bytes(x) => format!("y{x:?}"),
        AttrValue::List(xs) => format!("l[{}]", xs.iter().map(key).collect::<Vec<_>>().join(",")),
        AttrValue::Map(xs) => format!(
            "m[{}]",
            xs.iter()
                .map(|(k, v)| format!("{k:?}={}", key(v)))
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

const NAN_PAYLOAD: u64 = 0x7FF8_0000_0000_0001;

fn arb_f64() -> impl Strategy<Value = f64> {
    prop_oneof![
        Just(0.0),
        Just(-0.0),
        Just(f64::NAN),
        Just(f64::from_bits(NAN_PAYLOAD)),
        Just(1.5),
    ]
}

fn arb_leaf() -> impl Strategy<Value = AttrValue> {
    prop_oneof![
        1 => "[ab]{0,1}".prop_map(AttrValue::Str),
        1 => (0i64..2).prop_map(AttrValue::I64),
        3 => arb_f64().prop_map(AttrValue::F64),
        1 => any::<bool>().prop_map(AttrValue::Bool),
        1 => prop::collection::vec(0u8..2, 0..2).prop_map(AttrValue::Bytes),
    ]
}

fn arb_value() -> impl Strategy<Value = AttrValue> {
    prop_oneof![
        6 => arb_leaf(),
        1 => prop::collection::vec(arb_leaf(), 0..2).prop_map(AttrValue::List),
        1 => prop::collection::vec(("[x]", arb_leaf()), 0..2).prop_map(AttrValue::Map),
    ]
}

fn rec(stream: u8, ts_ns: i64, attrs: Vec<(String, AttrValue)>) -> LogRecord {
    LogRecord {
        stream_id: LogStreamId([stream; 16]),
        stream_attrs: vec![stream],
        ts_ns,
        observed_ts_ns: ts_ns + 1,
        severity_num: stream,
        severity_text: "INFO".into(),
        body: format!("b{ts_ns}"),
        trace_id: (stream == 1).then_some([stream; 16]),
        span_id: None,
        flags: 0,
        attrs,
    }
}

/// The parts of one random source run batch.
#[derive(Debug, Clone)]
struct Case {
    rows: Vec<(u8, Vec<(usize, AttrValue)>)>,
    tables: Vec<(usize, AttrValue)>,
    sets: Vec<Vec<(usize, usize)>>,
    runs: Vec<(usize, usize)>,
    dicts: bool,
}

fn arb_case() -> impl Strategy<Value = Case> {
    (
        prop::collection::vec(
            (
                0u8..3,
                prop::collection::vec((0..NAMES.len(), arb_value()), 0..3),
            ),
            0..20,
        ),
        prop::collection::vec((0..NAMES.len(), arb_value()), 0..8),
        prop::collection::vec(
            prop::collection::vec((any::<usize>(), any::<usize>()), 0..3),
            0..5,
        ),
        prop::collection::vec((1usize..6, any::<usize>()), 1..8),
        any::<bool>(),
    )
        .prop_map(|(rows, tables, sets, runs, dicts)| Case {
            rows,
            tables,
            sets,
            runs,
            dicts,
        })
}

/// The run batch `case` describes. A row's cell-tier attribute of a
/// `(name, type)` its run's set lists is dropped, as the contract requires.
fn source(case: &Case, ts0: i64) -> RunLogBatch {
    let mut by_key: BTreeMap<(String, u8), Vec<AttrValue>> = BTreeMap::new();
    for (name, v) in &case.tables {
        by_key
            .entry((NAMES[*name].to_string(), field_type(v).to_u8()))
            .or_default()
            .push(v.clone());
    }
    let columns: Vec<RunColumn> = by_key
        .iter()
        .map(|((name, ft), values)| {
            let ft = FieldType::from_u8(*ft).unwrap();
            RunColumn::new(name.clone(), DynCells::from_values(ft, values).unwrap())
        })
        .collect();

    let mut pairs: Vec<(u32, u32)> = Vec::new();
    let mut set_ends = vec![0u32];
    let mut listed: Vec<Vec<(String, u8)>> = vec![Vec::new()];
    if !columns.is_empty() {
        for set in &case.sets {
            let mut seen = Vec::new();
            for &(c, e) in set {
                let c = c % columns.len();
                if seen.contains(&c) {
                    continue;
                }
                seen.push(c);
                pairs.push((c as u32, (e % columns[c].values().len()) as u32));
            }
            set_ends.push(pairs.len() as u32);
            listed.push(
                seen.iter()
                    .map(|&c| {
                        (
                            columns[c].name().to_string(),
                            columns[c].field_type().to_u8(),
                        )
                    })
                    .collect(),
            );
        }
    }

    let n = case.rows.len();
    let mut run_sets = Vec::new();
    let mut run_ends = Vec::new();
    let mut at = 0;
    for &(len, set) in &case.runs {
        if at >= n {
            break;
        }
        at = (at + len).min(n);
        run_sets.push((set % set_ends.len()) as u32);
        run_ends.push(at as u32);
    }
    if at < n {
        run_sets.push(0);
        run_ends.push(n as u32);
    }

    let mut records = Vec::with_capacity(n);
    let mut run = 0;
    for (row, (stream, attrs)) in case.rows.iter().enumerate() {
        while run_ends[run] as usize <= row {
            run += 1;
        }
        let set = &listed[run_sets[run] as usize];
        let mut kept: Vec<(String, AttrValue)> = Vec::new();
        for (name, v) in attrs {
            let k = (NAMES[*name].to_string(), field_type(v).to_u8());
            if !set.contains(&k) {
                kept.push((k.0, v.clone()));
            }
        }
        records.push(rec(*stream, ts0 + row as i64, kept));
    }
    let mut cells = ColumnarLogBatch::try_from_records(&records).expect("cell tier");
    if case.dicts {
        cells = cells.with_dictionaries();
    }
    RunLogBatch::new(cells, columns, pairs, set_ends, run_sets, run_ends)
        .expect("generated batch is valid")
}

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

/// Every row of every source in pieces of up to 8 rows (some empty), each
/// one `append_rows` call, in a random order across sources.
fn piece_calls(rng: &mut Rng, sizes: &[usize]) -> Vec<Call> {
    let mut calls: Vec<Call> = Vec::new();
    for (s, &n) in sizes.iter().enumerate() {
        for r in tile(rng, n, 0..9) {
            calls.push((s, vec![r]));
        }
    }
    rng.shuffle(&mut calls);
    calls
}

/// Every row of every source in runs of one to three rows, permuted, then
/// grouped into `append_row_runs` calls of up to 6 runs, the calls in a
/// random order across sources.
fn run_calls(rng: &mut Rng, sizes: &[usize]) -> Vec<Call> {
    let mut calls: Vec<Call> = Vec::new();
    for (s, &n) in sizes.iter().enumerate() {
        let mut runs = tile(rng, n, 1..4);
        rng.shuffle(&mut runs);
        while !runs.is_empty() {
            let take = (1 + rng.below(6)).min(runs.len());
            calls.push((s, runs.drain(..take).collect()));
        }
    }
    rng.shuffle(&mut calls);
    calls
}

/// One row: fixed fields, stream, its dynamic cells as `(name, type, value
/// key)` sorted, and its residuals keyed.
type Row = (
    (i64, i64, u8, u32, Vec<u8>, Vec<u8>, bool),
    [u8; 16],
    Vec<(String, u8, String)>,
    Vec<(String, String)>,
);

fn rows(b: &ColumnarLogBatch) -> Vec<Row> {
    b.validate().expect("valid batch");
    let mut cells: Vec<Vec<(String, u8, String)>> = vec![Vec::new(); b.num_rows];
    for c in &b.dyn_columns {
        let mut slot = 0;
        for (r, row) in cells.iter_mut().enumerate() {
            if c.validity.get(r) {
                let v = c.cells.value(slot).expect("value");
                row.push((c.name.clone(), c.field_type.to_u8(), key(&v)));
                slot += 1;
            }
        }
    }
    cells
        .into_iter()
        .enumerate()
        .map(|(r, mut cells)| {
            cells.sort();
            (
                (
                    b.ts_ns[r],
                    b.observed_ts_ns[r],
                    b.severity_num[r],
                    b.flags[r],
                    b.severity_text.get(r).to_vec(),
                    b.body.get(r).to_vec(),
                    b.trace_id_validity.get(r),
                ),
                b.stream_ids[b.stream_refs[r] as usize].0,
                cells,
                b.residual_attrs[r]
                    .iter()
                    .map(|(n, v)| (n.clone(), key(v)))
                    .collect(),
            )
        })
        .collect()
}

/// Asserts the run tier is canonical: distinct table values per column,
/// every table entry referenced by some set, distinct set contents, no two
/// adjacent runs on one set, and at most
/// `cap.sets_for(rows)` non-empty sets.
fn assert_canonical(b: &RunLogBatch, cap: SetCap) {
    for c in b.run_columns() {
        let values: Vec<String> = (0..c.values().len())
            .map(|e| key(&c.values().value(e).expect("value")))
            .collect();
        let unique: HashSet<&String> = values.iter().collect();
        assert_eq!(
            unique.len(),
            values.len(),
            "column {:?} repeats a value",
            c.name()
        );
    }
    let mut contents = HashSet::new();
    let mut named = vec![false; b.run_columns().len()];
    let mut referenced: Vec<Vec<bool>> = b
        .run_columns()
        .iter()
        .map(|c| vec![false; c.values().len()])
        .collect();
    for s in 0..b.num_sets() {
        for &(c, e) in b.set(s) {
            named[c as usize] = true;
            referenced[c as usize][e as usize] = true;
        }
        let mut set = b.set(s).to_vec();
        set.sort_unstable();
        assert!(
            contents.insert(set),
            "set {s} repeats another set's content"
        );
    }
    assert!(named.iter().all(|n| *n), "a run column no set names");
    for (c, entries) in referenced.iter().enumerate() {
        for (e, r) in entries.iter().enumerate() {
            assert!(
                *r,
                "entry {e} of run column {:?} no set references",
                b.run_columns()[c].name()
            );
        }
    }
    for k in 1..b.num_runs() {
        assert_ne!(
            b.run(k - 1).unwrap().1,
            b.run(k).unwrap().1,
            "runs {k} and before"
        );
    }
    assert!(
        b.num_sets() - 1 <= cap.sets_for(b.num_rows()),
        "{} sets past the cap",
        b.num_sets() - 1
    );
}

/// Builds `calls` over `sources` with a [`RunBatchBuilder`] and, over the
/// sources' expansions, with a [`ColumnarBatchBuilder`], taking both after
/// call `cut`, and asserts each pair of batches carries the same rows.
/// Returns the run batches.
fn check(sources: &[RunLogBatch], calls: &[Call], cap: SetCap, cut: usize) -> Vec<RunLogBatch> {
    let expanded: Vec<ColumnarLogBatch> = sources
        .iter()
        .map(|s| s.to_columnar().expect("to_columnar"))
        .collect();
    let oracle_sources: Vec<AppendSource<'_>> = expanded
        .iter()
        .map(|b| AppendSource::new(b).expect("prepare"))
        .collect();
    let mut run_sources: Vec<RunAppendSource<'_>> = sources
        .iter()
        .map(|b| RunAppendSource::new(b).expect("prepare"))
        .collect();
    let mut oracle = ColumnarBatchBuilder::new();
    let mut builder = RunBatchBuilder::with_set_cap(cap);
    let mut built = Vec::new();
    let mut want = Vec::new();
    for (i, (s, runs)) in calls.iter().enumerate() {
        if i == cut {
            built.push(builder.take().expect("take"));
            want.push(oracle.take().expect("oracle take"));
        }
        if let [one] = runs.as_slice() {
            builder
                .append_rows(&mut run_sources[*s], one.clone())
                .expect("append_rows");
        } else {
            builder
                .append_row_runs(&mut run_sources[*s], runs)
                .expect("append_row_runs");
        }
        oracle
            .append_row_runs(&oracle_sources[*s], runs)
            .expect("oracle append");
        assert_eq!(builder.num_rows(), oracle.num_rows());
    }
    built.push(builder.finish().expect("finish"));
    want.push(oracle.finish().expect("oracle finish"));
    for (b, w) in built.iter().zip(&want) {
        assert_eq!(rows(&b.to_columnar().expect("to_columnar")), rows(w));
        assert_canonical(b, cap);
    }
    built
}

fn caps() -> impl Strategy<Value = SetCap> {
    prop_oneof![
        (0usize..4).prop_map(|sets| SetCap { sets, per_rows: 0 }),
        Just(SetCap::DEFAULT),
        (1usize..3, 1usize..6).prop_map(|(sets, per_rows)| SetCap { sets, per_rows }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Three random sources moved as random pieces and as permuted runs:
    /// each build expands to the rows `ColumnarBatchBuilder` builds from the
    /// expanded sources, with a canonical run tier inside the cap.
    #[test]
    fn expanded_build_equals_columnar_build(
        cases in prop::collection::vec(arb_case(), 3),
        cap in caps(),
        seed in any::<u64>(),
        cut in any::<usize>(),
    ) {
        let sources: Vec<RunLogBatch> = cases
            .iter()
            .enumerate()
            .map(|(i, c)| source(c, 1_000 * i as i64))
            .collect();
        let sizes: Vec<usize> = sources.iter().map(RunLogBatch::num_rows).collect();
        let mut rng = Rng(seed | 1);
        for calls in [piece_calls(&mut rng, &sizes), run_calls(&mut rng, &sizes)] {
            let cut = cut % (calls.len() + 1);
            check(&sources, &calls, cap, cut);
        }
    }
}

fn plain(n: usize, ts0: i64) -> ColumnarLogBatch {
    let records: Vec<LogRecord> = (0..n).map(|r| rec(0, ts0 + r as i64, Vec::new())).collect();
    ColumnarLogBatch::from_records(&records)
}

/// A batch of `n` rows of stream 0, no cell-tier attributes, with run
/// column `name` holding `values` and set `1 + i` = `{name: values[i]}`;
/// `runs` lists `(end, set)`.
fn one_column(n: usize, name: &str, values: &[AttrValue], runs: &[(u32, u32)]) -> RunLogBatch {
    let ft = field_type(&values[0]);
    let column = RunColumn::new(name.into(), DynCells::from_values(ft, values).unwrap());
    let pairs: Vec<(u32, u32)> = (0..values.len() as u32).map(|e| (0, e)).collect();
    let set_ends: Vec<u32> = (0..=values.len() as u32).collect();
    RunLogBatch::new(
        plain(n, 0),
        vec![column],
        pairs,
        set_ends,
        runs.iter().map(|r| r.1).collect(),
        runs.iter().map(|r| r.0).collect(),
    )
    .expect("batch")
}

fn runs_of(b: &RunLogBatch) -> Vec<(Range<usize>, u32)> {
    (0..b.num_runs()).map(|k| b.run(k).unwrap()).collect()
}

/// The value set `s` of `b` gives its only column.
fn set_value(b: &RunLogBatch, s: u32) -> AttrValue {
    let &[(c, e)] = b.set(s as usize) else {
        panic!("set {s} is not one pair")
    };
    b.run_columns()[c as usize]
        .values()
        .value(e as usize)
        .unwrap()
}

/// Source `b` numbers the same content as set 2 that `a` numbers as set 1,
/// and its set 1 holds another value: identity by content maps both to one
/// destination set and joins their runs.
#[test]
fn equal_sets_from_two_sources_join_by_content() {
    let x = AttrValue::Str("x".into());
    let y = AttrValue::Str("y".into());
    let a = one_column(3, "a", std::slice::from_ref(&x), &[(3, 1)]);
    let b = one_column(4, "a", &[y.clone(), x.clone()], &[(2, 2), (4, 1)]);
    let calls: Vec<Call> = vec![(0, vec![0..3]), (1, vec![0..4])];
    let built = check(&[a, b], &calls, SetCap::DEFAULT, usize::MAX)
        .pop()
        .unwrap();
    assert_eq!(runs_of(&built), [(0..5, 1), (5..7, 2)]);
    assert_eq!(set_value(&built, 1), x);
    assert_eq!(set_value(&built, 2), y);
}

/// 0.0 and -0.0, and two NaN payloads, are four values: adjacent runs of
/// them stay four runs on four sets, each keeping its bit pattern.
#[test]
fn float_values_are_identified_by_bit_pattern() {
    let floats = [0.0, -0.0, f64::NAN, f64::from_bits(NAN_PAYLOAD)];
    let sources: Vec<RunLogBatch> = floats
        .iter()
        .map(|&v| one_column(2, "f", &[AttrValue::F64(v)], &[(2, 1)]))
        .collect();
    let calls: Vec<Call> = (0..4).map(|s| (s, vec![0..2])).collect();
    let built = check(&sources, &calls, SetCap::DEFAULT, usize::MAX)
        .pop()
        .unwrap();
    assert_eq!(
        runs_of(&built),
        [(0..2, 1), (2..4, 2), (4..6, 3), (6..8, 4)]
    );
    for (s, v) in floats.iter().enumerate() {
        let AttrValue::F64(got) = set_value(&built, s as u32 + 1) else {
            panic!("not f64")
        };
        assert_eq!(got.to_bits(), v.to_bits(), "set {}", s + 1);
    }
}

/// A `Bytes` value equal to a nested `List`'s canonical bytes is another
/// value: the nested original is part of identity.
#[test]
fn a_nested_original_is_part_of_identity() {
    let list = AttrValue::List(vec![AttrValue::I64(1)]);
    let raw = AttrValue::Bytes(canonical_value_bytes(&list));
    let a = one_column(2, "k", std::slice::from_ref(&list), &[(2, 1)]);
    let b = one_column(2, "k", std::slice::from_ref(&raw), &[(2, 1)]);
    let calls: Vec<Call> = vec![(0, vec![0..2]), (1, vec![0..2])];
    let built = check(&[a, b], &calls, SetCap::DEFAULT, usize::MAX)
        .pop()
        .unwrap();
    assert_eq!(runs_of(&built), [(0..2, 1), (2..4, 2)]);
    assert_eq!(set_value(&built, 1), list);
    assert_eq!(set_value(&built, 2), raw);
}

/// With a cap of one set, the first set is run-form, a second new set is
/// appended cell-form without entering the run table, and a later run of
/// the first set's content stays run-form.
#[test]
fn a_run_past_the_set_cap_is_appended_cell_form() {
    let x = AttrValue::Str("x".into());
    let y = AttrValue::Str("y".into());
    let a = one_column(6, "a", &[x.clone(), y.clone()], &[(2, 1), (4, 2), (6, 1)]);
    let cap = SetCap {
        sets: 1,
        per_rows: 0,
    };
    let calls: Vec<Call> = vec![(0, vec![0..1]), (0, vec![1..6])];
    let built = check(&[a], &calls, cap, usize::MAX).pop().unwrap();
    assert_eq!(built.num_sets(), 2);
    assert_eq!(set_value(&built, 1), x);
    assert_eq!(runs_of(&built), [(0..2, 1), (2..4, 0), (4..6, 1)]);
    let [column] = built.run_columns() else {
        panic!("not one run column")
    };
    assert_eq!(
        column.values().len(),
        1,
        "a cell-form value in the run table"
    );
    let (present, values) = cell_form(&built, "a");
    assert_eq!(present, [false, false, true, true, false, false]);
    assert_eq!(values, [y.clone(), y]);
}

/// The cell-tier column `name` of type `Str` in `b`: which of its rows hold
/// a value, and the values held.
fn cell_form(b: &RunLogBatch, name: &str) -> (Vec<bool>, Vec<AttrValue>) {
    let cells = b.cells();
    let column = cells
        .dyn_columns
        .iter()
        .find(|c| c.name == name && c.field_type == FieldType::Str)
        .expect("cell-form column");
    let present = (0..b.num_rows()).map(|r| column.validity.get(r)).collect();
    let values = (0..column.cells.len())
        .map(|s| column.cells.value(s).unwrap())
        .collect();
    (present, values)
}

/// Under a cap of one set per 4 rows, source `b`'s set `{a: y}` falls back
/// at row 1; source `a` then adds `{a: y}` once the batch has 5 rows and
/// the cap is 2. `b`'s later run of `{a: y}` looks its content up again
/// and is run-form on that set.
#[test]
fn a_cell_form_set_turns_run_form_once_another_source_adds_it() {
    let x = AttrValue::Str("x".into());
    let y = AttrValue::Str("y".into());
    let a = one_column(3, "a", std::slice::from_ref(&y), &[(3, 1)]);
    let b = one_column(
        5,
        "a",
        &[x.clone(), y.clone()],
        &[(2, 1), (3, 2), (4, 1), (5, 2)],
    );
    let cap = SetCap {
        sets: 1,
        per_rows: 4,
    };
    let calls: Vec<Call> = vec![
        (1, vec![0..1]),
        (1, vec![2..3]),
        (0, vec![0..3]),
        (1, vec![3..5]),
    ];
    let built = check(&[a, b], &calls, cap, usize::MAX).pop().unwrap();
    assert_eq!(
        runs_of(&built),
        [(0..1, 1), (1..2, 0), (2..5, 2), (5..6, 1), (6..7, 2)]
    );
    assert_eq!(set_value(&built, 1), x);
    assert_eq!(set_value(&built, 2), y);
    let (present, values) = cell_form(&built, "a");
    assert_eq!(present, [false, true, false, false, false, false, false]);
    assert_eq!(values, [y]);
}

/// Under a cap of one set per 4 rows, `{a: y}` falls back at row 1 of a
/// 2-row batch; its next run ends at row 8, where the cap is 2, and is
/// admitted run-form.
#[test]
fn a_cell_form_set_turns_run_form_once_the_cap_grows() {
    let x = AttrValue::Str("x".into());
    let y = AttrValue::Str("y".into());
    let b = one_column(
        8,
        "a",
        &[x.clone(), y.clone()],
        &[(1, 1), (2, 2), (6, 1), (8, 2)],
    );
    let cap = SetCap {
        sets: 1,
        per_rows: 4,
    };
    let built = check(&[b], &[(0, vec![0..8])], cap, usize::MAX)
        .pop()
        .unwrap();
    assert_eq!(
        runs_of(&built),
        [(0..1, 1), (1..2, 0), (2..6, 1), (6..8, 2)]
    );
    assert_eq!(set_value(&built, 1), x);
    assert_eq!(set_value(&built, 2), y);
    let (present, values) = cell_form(&built, "a");
    assert_eq!(
        present,
        [false, true, false, false, false, false, false, false]
    );
    assert_eq!(values, [y]);
}

/// Cell-form run values merge into the cell-tier column of their
/// `(name, type)` at their rows, and that column loses its dictionary.
#[test]
fn cell_form_values_merge_into_a_dictionary_column() {
    let records: Vec<LogRecord> = (0..4)
        .map(|r| {
            let attrs = if r < 2 {
                vec![("a".to_string(), AttrValue::Str("c".into()))]
            } else {
                Vec::new()
            };
            rec(0, r, attrs)
        })
        .collect();
    let cells = ColumnarLogBatch::from_records(&records).with_dictionaries();
    assert!(cells.dyn_col_dicts[0].is_some());
    let x = AttrValue::Str("x".into());
    let column = RunColumn::new(
        "a".into(),
        DynCells::from_values(FieldType::Str, std::slice::from_ref(&x)).unwrap(),
    );
    let src = RunLogBatch::new(
        cells,
        vec![column],
        vec![(0, 0)],
        vec![0, 1],
        vec![0, 1],
        vec![2, 4],
    )
    .expect("batch");
    let cap = SetCap {
        sets: 0,
        per_rows: 0,
    };
    let built = check(&[src], &[(0, vec![0..4])], cap, usize::MAX)
        .pop()
        .unwrap();
    assert_eq!(built.num_sets(), 1);
    assert!(built.run_columns().is_empty());
    let cells = built.cells();
    assert_eq!(cells.dyn_columns.len(), 1);
    let a = &cells.dyn_columns[0];
    assert_eq!(a.validity.count_present(), 4);
    let values: Vec<AttrValue> = (0..4).map(|s| a.cells.value(s).unwrap()).collect();
    assert_eq!(
        values,
        [
            AttrValue::Str("c".into()),
            AttrValue::Str("c".into()),
            x.clone(),
            x
        ]
    );
    assert!(cells.dyn_col_dicts.iter().all(Option::is_none));
}

/// The same appends under the default cap keep every run run-form.
#[test]
fn under_the_cap_every_run_is_run_form() {
    let x = AttrValue::Str("x".into());
    let y = AttrValue::Str("y".into());
    let a = one_column(6, "a", &[x, y], &[(2, 1), (4, 2), (6, 1)]);
    let calls: Vec<Call> = vec![(0, vec![0..1]), (0, vec![1..6])];
    let built = check(&[a], &calls, SetCap::DEFAULT, usize::MAX)
        .pop()
        .unwrap();
    assert_eq!(built.num_sets(), 3);
    assert_eq!(runs_of(&built), [(0..2, 1), (2..4, 2), (4..6, 1)]);
    assert!(built.cells().dyn_columns.is_empty());
}

#[test]
fn the_default_cap_scales_with_rows() {
    let cap = SetCap::DEFAULT;
    assert_eq!((cap.sets, cap.per_rows), (256, 8_192));
    assert_eq!(cap.sets_for(0), 256);
    assert_eq!(cap.sets_for(8_192), 256);
    assert_eq!(cap.sets_for(8_193), 257);
    assert_eq!(cap.sets_for(16_384), 512);
    let flat = SetCap {
        sets: 3,
        per_rows: 0,
    };
    assert_eq!(flat.sets_for(1_000_000), 3);
}

/// `sets_for(rows) = max(sets, ceil(sets * rows / per_rows))`: a batch
/// smaller than `per_rows` still gets `sets`, never a scaled-down share.
#[test]
fn the_cap_never_falls_below_sets() {
    let cap = SetCap {
        sets: 4,
        per_rows: 8,
    };
    assert_eq!(cap.sets_for(0), 4);
    assert_eq!(cap.sets_for(1), 4);
    assert_eq!(cap.sets_for(8), 4);
    assert_eq!(cap.sets_for(9), 5);
    assert_eq!(cap.sets_for(17), 9);
    let dense = SetCap {
        sets: 4,
        per_rows: 1,
    };
    assert_eq!(dense.sets_for(usize::MAX), usize::MAX);
}
