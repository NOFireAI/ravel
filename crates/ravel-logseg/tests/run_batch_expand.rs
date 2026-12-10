//! [`RunLogBatch`] expansion and slicing (issue #3853, run-space merge and
//! encode, task L1).
//!
//! Over random batches whose run columns cover every [`DynCells`] type (I64;
//! F64 with -0.0 and NaN payloads; Bool; Bytes with nested List and Map
//! originals; Str with empty values), mixed with cell-tier columns of the
//! same names, of the same and of other types:
//!
//! - `from_cells(b).to_columnar()` equals `b`;
//! - every row of `to_columnar()` carries exactly its cell-tier cells plus
//!   its set's run values, compared by bit pattern, as separate occurrences
//!   where a name has two types;
//! - `slice(r).to_columnar()` equals `to_columnar().slice(r)`;
//! - `into_columnar()` equals `to_columnar()`, for the batch and for
//!   `from_cells` of its cell tier;
//! - `new_trusted` of the same parts builds a batch that expands to the same
//!   batch and passes `validate`.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::ops::Range;

use proptest::prelude::*;
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, DynCells, FieldType, LogRecord, LogStreamId, RunColumn,
    RunLogBatch,
};

const NAMES: [&str; 3] = ["a", "b", "k"];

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

fn arb_f64() -> impl Strategy<Value = f64> {
    prop_oneof![
        Just(0.0),
        Just(-0.0),
        Just(f64::NAN),
        Just(f64::from_bits(0x7FF8_0000_0000_0001)),
        Just(f64::from_bits(0xFFF0_0000_0000_0002)),
        -2.0f64..2.0,
    ]
}

fn arb_value() -> impl Strategy<Value = AttrValue> {
    let leaf = prop_oneof![
        "[a-c]{0,2}".prop_map(AttrValue::Str),
        (-2i64..3).prop_map(AttrValue::I64),
        arb_f64().prop_map(AttrValue::F64),
        any::<bool>().prop_map(AttrValue::Bool),
        prop::collection::vec(0u8..3, 0..3).prop_map(AttrValue::Bytes),
    ];
    prop_oneof![
        4 => leaf.clone(),
        1 => prop::collection::vec(leaf.clone(), 0..3).prop_map(AttrValue::List),
        1 => prop::collection::vec(("[xy]", leaf), 0..3).prop_map(AttrValue::Map),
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

/// The parts of a random run batch.
#[derive(Debug, Clone)]
struct Case {
    rows: Vec<(u8, Vec<(usize, AttrValue)>)>,
    tables: Vec<(usize, AttrValue)>,
    sets: Vec<Vec<(usize, usize)>>,
    runs: Vec<(usize, usize)>,
    dicts: bool,
    cut: (usize, usize),
}

fn arb_case() -> impl Strategy<Value = Case> {
    (
        prop::collection::vec(
            (
                0u8..3,
                prop::collection::vec((0..NAMES.len(), arb_value()), 0..4),
            ),
            0..24,
        ),
        prop::collection::vec((0..NAMES.len(), arb_value()), 0..10),
        prop::collection::vec(
            prop::collection::vec((any::<usize>(), any::<usize>()), 0..4),
            0..4,
        ),
        prop::collection::vec((1usize..6, any::<usize>()), 1..10),
        any::<bool>(),
        (any::<usize>(), any::<usize>()),
    )
        .prop_map(|(rows, tables, sets, runs, dicts, cut)| Case {
            rows,
            tables,
            sets,
            runs,
            dicts,
            cut,
        })
}

struct Built {
    batch: RunLogBatch,
    trusted: RunLogBatch,
    cells: ColumnarLogBatch,
    range: Range<usize>,
}

fn build(case: &Case) -> Built {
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
            if set.contains(&k) {
                continue;
            }
            // Residuals hold AttrValue, whose `==` fails on NaN; keep only
            // Str duplicates so `ColumnarLogBatch` equality stays exact.
            let dup = kept
                .iter()
                .any(|(n, w)| *n == k.0 && field_type(w).to_u8() == k.1);
            if dup && field_type(v) != FieldType::Str {
                continue;
            }
            kept.push((k.0, v.clone()));
        }
        records.push(rec(*stream, 1_000 + row as i64, kept));
    }
    let mut cells = ColumnarLogBatch::try_from_records(&records).expect("cell tier");
    if case.dicts {
        cells = cells.with_dictionaries();
    }
    let trusted = RunLogBatch::new_trusted(
        cells.clone(),
        columns.clone(),
        pairs.clone(),
        set_ends.clone(),
        run_sets.clone(),
        run_ends.clone(),
    )
    .expect("generated batch is structurally valid");
    let batch = RunLogBatch::new(cells.clone(), columns, pairs, set_ends, run_sets, run_ends)
        .expect("generated batch is valid");
    let (x, y) = (case.cut.0 % (n + 1), case.cut.1 % (n + 1));
    Built {
        batch,
        trusted,
        cells,
        range: x.min(y)..x.max(y),
    }
}

type RowCells = Vec<Vec<(String, u8, String)>>;

/// Each row's dynamic cells as `(name, type, value key)`, sorted.
fn row_cells(b: &ColumnarLogBatch) -> RowCells {
    let mut rows: RowCells = vec![Vec::new(); b.num_rows];
    for c in &b.dyn_columns {
        let mut slot = 0;
        for (r, row) in rows.iter_mut().enumerate() {
            if c.validity.get(r) {
                let v = c.cells.value(slot).expect("value");
                row.push((c.name.clone(), c.field_type.to_u8(), key(&v)));
                slot += 1;
            }
        }
    }
    for row in &mut rows {
        row.sort();
    }
    rows
}

/// What the meaning says each row carries: its cell-tier cells plus its
/// set's run values.
fn expected_cells(b: &RunLogBatch) -> RowCells {
    let mut rows = row_cells(b.cells());
    for k in 0..b.num_runs() {
        let (range, set) = b.run(k).unwrap();
        for &(c, e) in b.set(set as usize) {
            let column = &b.run_columns()[c as usize];
            let v = column.values().value(e as usize).unwrap();
            for row in &mut rows[range.clone()] {
                row.push((
                    column.name().to_string(),
                    column.field_type().to_u8(),
                    key(&v),
                ));
            }
        }
    }
    for row in &mut rows {
        row.sort();
    }
    rows
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn from_cells_round_trips(case in arb_case()) {
        let built = build(&case);
        let r = RunLogBatch::from_cells(built.cells.clone()).expect("from_cells");
        prop_assert_eq!(r.to_columnar().expect("to_columnar"), built.cells);
    }

    #[test]
    fn expansion_carries_cells_and_set_values(case in arb_case()) {
        let built = build(&case);
        let out = built.batch.to_columnar().expect("to_columnar");
        out.validate().expect("expansion validates");
        prop_assert_eq!(out.num_rows, built.batch.num_rows());
        prop_assert_eq!(row_cells(&out), expected_cells(&built.batch));
    }

    #[test]
    fn into_columnar_equals_to_columnar(case in arb_case()) {
        let built = build(&case);
        let expected = built.batch.to_columnar().expect("to_columnar");
        prop_assert_eq!(built.batch.into_columnar().expect("into_columnar"), expected);
        let r = RunLogBatch::from_cells(built.cells.clone()).expect("from_cells");
        prop_assert_eq!(r.into_columnar().expect("into_columnar"), built.cells);
    }

    #[test]
    fn new_trusted_builds_what_new_builds(case in arb_case()) {
        let built = build(&case);
        built.trusted.validate().expect("trusted batch validates");
        prop_assert_eq!(built.trusted.num_runs(), built.batch.num_runs());
        prop_assert_eq!(built.trusted.num_sets(), built.batch.num_sets());
        prop_assert_eq!(built.trusted.run_columns(), built.batch.run_columns());
        prop_assert_eq!(
            built.trusted.to_columnar().expect("trusted to_columnar"),
            built.batch.to_columnar().expect("to_columnar")
        );
    }

    #[test]
    fn slice_commutes_with_expansion(case in arb_case()) {
        let built = build(&case);
        let range = built.range.clone();
        let sliced = built.batch.slice(range.clone()).expect("slice");
        prop_assert_eq!(sliced.num_rows(), range.len());
        let whole = built.batch.to_columnar().expect("to_columnar");
        prop_assert_eq!(
            sliced.to_columnar().expect("sliced to_columnar"),
            whole.slice(range).expect("cell slice")
        );
    }
}
