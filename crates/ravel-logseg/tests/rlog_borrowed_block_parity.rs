//! The block encoder's borrowed input (issue #4959) against its owned input:
//! for the same rows, `write_block_borrowed_with` and
//! `write_block_columnar_with` emit the same descriptors, payload, stats,
//! string values and block metadata, under both page choices, both zstd
//! levels the parity suite uses, block targets from one row to 8192, with and
//! without dictionary-shaped string columns, and whatever order a row's cells
//! come in. The jobs encoder is covered by `block.rs`'s own tests, since it is
//! crate-private.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/borrowed_block.rs"]
mod borrowed_block;

use borrowed_block::*;
use proptest::prelude::*;
use ravel_logseg::block::{CellRef, ColumnPlan, PageChoice};
use ravel_logseg::record::{ColumnValue, FieldType};
use ravel_logseg::{AttrValue, ColumnarLogBatch, LogRecord, LogSegError, LogStreamId};

const T0: i64 = 1_700_000_000_000_000_000;
const STREAMS: [LogStreamId; 3] = [
    LogStreamId([0x33; 16]),
    LogStreamId([0x11; 16]),
    LogStreamId([0x22; 16]),
];
const LEVELS: [i32; 2] = [1, 3];
const CHOICES: [PageChoice; 2] = [PageChoice::Exhaustive, PageChoice::Estimated];
const LAYOUTS: [Layout; 3] = [
    Layout {
        reverse_within_row: false,
        omit_dict_cells: false,
    },
    Layout {
        reverse_within_row: true,
        omit_dict_cells: false,
    },
    Layout {
        reverse_within_row: true,
        omit_dict_cells: true,
    },
];

fn stream_attrs(stream: usize) -> Vec<u8> {
    ravel_logseg::stream_attrs_bytes(
        &[(
            "service.name".to_string(),
            AttrValue::Str(format!("svc-{stream}")),
        )],
        "scope",
        "1.0",
        &[],
    )
}

fn record(i: usize, stream: usize, ts: i64, attrs: Vec<(String, AttrValue)>) -> LogRecord {
    LogRecord {
        stream_id: STREAMS[stream],
        stream_attrs: stream_attrs(stream),
        ts_ns: ts,
        observed_ts_ns: if i.is_multiple_of(3) { ts } else { ts + 1 },
        severity_num: (stream as u8) * 4 + 1,
        severity_text: ["INFO", "WARN", ""][stream].to_string(),
        body: format!("line {} of stream {stream}", i % 13),
        trace_id: (stream != 1).then(|| (ts as u128 ^ i as u128).to_be_bytes()),
        span_id: i.is_multiple_of(4).then(|| (i as u64).to_be_bytes()),
        flags: stream as u32,
        attrs,
    }
}

/// A deterministic corpus over every cell kind: a dictionary-friendly string
/// on almost every row, a high-cardinality one, strings that are often empty,
/// integers, floats with NaN and -0.0, bools, bytes (some empty), nested
/// values, a name seen as a string and as an integer, a sparse column on about
/// one row in 40, a within-record duplicate, and a column present only in the
/// last fifth of the rows, so it is absent from whole blocks.
fn corpus(n: usize) -> Vec<LogRecord> {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    (0..n)
        .map(|i| {
            let r = next();
            let bit = |b: u32| r & (1 << b) != 0;
            let stream = (r % 3) as usize;
            let mut attrs = Vec::new();
            if !bit(10) || !bit(11) {
                attrs.push(s("svc", ["a", "b", "c"][(r >> 12) as usize % 3]));
            }
            if bit(14) || bit(15) {
                attrs.push(s("req", &format!("{:x}", r >> 16)));
            }
            if bit(20) {
                attrs.push(s("txt", ["", "", "x"][(r >> 21) as usize % 3]));
            }
            if bit(23) {
                attrs.push(("code".into(), AttrValue::I64((r >> 24) as i64 % 50 - 9)));
            }
            if bit(30) {
                let f = [f64::NAN, -0.0, 0.0, 1.5, -2.25][(r >> 31) as usize % 5];
                attrs.push(("lat".into(), AttrValue::F64(f)));
            }
            if bit(34) {
                attrs.push(("ok".into(), AttrValue::Bool(bit(35))));
            }
            if bit(36) {
                let len = (r >> 37) as usize % 4;
                attrs.push(("blob".into(), AttrValue::Bytes(vec![0xB0; len])));
            }
            if bit(40) && bit(41) {
                attrs.push((
                    "nested".into(),
                    if bit(42) {
                        AttrValue::List(vec![AttrValue::I64(i as i64), AttrValue::Str("l".into())])
                    } else {
                        AttrValue::Map(vec![("k".into(), AttrValue::Bool(bit(43)))])
                    },
                ));
            }
            if bit(44) {
                attrs.push((
                    "mixed".into(),
                    if bit(45) {
                        AttrValue::Str(format!("m{}", (r >> 46) % 4))
                    } else {
                        AttrValue::I64((r >> 46) as i64 % 7)
                    },
                ));
            }
            if (r >> 50) % 40 == 0 {
                attrs.push(s("sparse", "rare"));
            }
            if i % 97 == 0 {
                attrs.push(s("svc", "dup"));
            }
            if i * 5 >= n * 4 {
                attrs.push(s("late", &format!("t{}", i % 3)));
            }
            record(i, stream, T0 + (r >> 8) as i64 % 1_000_000, attrs)
        })
        .collect()
}

fn s(name: &str, value: &str) -> (String, AttrValue) {
    (name.to_string(), AttrValue::Str(value.to_string()))
}

/// Encodes every block of `batch` cut at `target` rows both ways, under every
/// level, choice and layout, and returns the first difference.
fn check(batch: &ColumnarLogBatch, target: usize, dict_every: usize) -> Result<usize, String> {
    let prepared = Prepared::new(batch, dict_every);
    let mut compared = 0;
    for rows in blocks(batch.num_rows, target) {
        for level in LEVELS {
            for choice in CHOICES {
                let owned = prepared
                    .encode_owned(rows.clone(), level, choice)
                    .map_err(|e| format!("owned: {e}"))?;
                for layout in LAYOUTS {
                    let borrowed = prepared
                        .encode_borrowed(rows.clone(), level, choice, layout)
                        .map_err(|e| format!("borrowed {layout:?}: {e}"))?;
                    same_block(&owned, &borrowed).map_err(|e| {
                        format!(
                            "rows {rows:?} level {level} {choice:?} {layout:?} dict_every {dict_every}: {e}"
                        )
                    })?;
                    compared += 1;
                }
            }
        }
    }
    Ok(compared)
}

#[test]
fn corpus_blocks_are_identical_under_every_setting() {
    let small = ColumnarLogBatch::from_records(&corpus(40));
    let large = ColumnarLogBatch::from_records(&corpus(9_000));
    let types: Vec<FieldType> = large.dyn_columns.iter().map(|c| c.field_type).collect();
    for ty in [
        FieldType::I64,
        FieldType::F64,
        FieldType::Bool,
        FieldType::Str,
        FieldType::Bytes,
    ] {
        assert!(
            types.contains(&ty),
            "corpus has no {ty:?} column: {types:?}"
        );
    }
    assert!(
        large.residual_attrs.iter().any(|r| !r.is_empty()),
        "corpus has no within-record duplicate"
    );
    for (batch, targets) in [(&small, &[1, 2, 3, 7][..]), (&large, &[1024, 8192][..])] {
        for &target in targets {
            for dict_every in [0, 2] {
                let compared = check(batch, target, dict_every).unwrap_or_else(|e| panic!("{e}"));
                let blocks = batch.num_rows.div_ceil(target);
                assert!(blocks > 1, "target {target}: {blocks} block");
                assert_eq!(compared, blocks * 12, "target {target}");
            }
        }
    }
}

/// One column present only in the first row, one only in the last, and one
/// on alternating rows, each as a string, bytes and integer column.
#[test]
fn sparse_presence_keeps_each_value_on_its_row() {
    let n = 9;
    let records: Vec<LogRecord> = (0..n)
        .map(|i| {
            let mut attrs = Vec::new();
            for (name, on) in [("first", i == 0), ("last", i == n - 1), ("alt", i % 2 == 1)] {
                if on {
                    attrs.push((format!("{name}.s"), AttrValue::Str(format!("{name}{i}"))));
                    attrs.push((format!("{name}.b"), AttrValue::Bytes(vec![i as u8; 2])));
                    attrs.push((format!("{name}.i"), AttrValue::I64(i as i64 * 11)));
                }
            }
            record(i, i % 3, T0 + i as i64, attrs)
        })
        .collect();
    let batch = ColumnarLogBatch::from_records(&records);
    for target in [n, 4, 1] {
        for dict_every in [0, 3] {
            check(&batch, target, dict_every).unwrap_or_else(|e| panic!("{e}"));
        }
    }
    // The last row's values moved one row earlier encode differently, so the
    // check above would see a shift.
    let prepared = Prepared::new(&batch, 0);
    let honest = prepared
        .encode_borrowed(0..n, 3, PageChoice::Exhaustive, Layout::default())
        .expect("encode");
    let (cells, mut ends) = prepared.borrowed_cells(0..n, Layout::default());
    assert!(ends[n - 1] > ends[n - 2], "the last row has cells");
    ends[n - 2] = ends[n - 1];
    let shifted = prepared
        .encode_borrowed_cells(0..n, 3, PageChoice::Exhaustive, &cells, &ends)
        .expect("encode");
    assert!(same_block(&honest, &shifted).is_err());
}

/// An empty string or bytes value is a present cell, not an absent one.
#[test]
fn empty_and_absent_values_stay_distinct() {
    let values = [Some(""), None, Some("a"), Some(""), None];
    let rows = |absent_as_empty: bool| -> Vec<LogRecord> {
        values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let v = match (v, absent_as_empty) {
                    (Some(v), _) => Some(*v),
                    (None, true) => Some(""),
                    (None, false) => None,
                };
                let attrs = v
                    .map(|v| {
                        vec![
                            ("e.s".to_string(), AttrValue::Str(v.to_string())),
                            ("e.b".to_string(), AttrValue::Bytes(v.as_bytes().to_vec())),
                        ]
                    })
                    .unwrap_or_default();
                record(i, 0, T0 + i as i64, attrs)
            })
            .collect()
    };
    let with_absent = ColumnarLogBatch::from_records(&rows(false));
    let all_empty = ColumnarLogBatch::from_records(&rows(true));
    for batch in [&with_absent, &all_empty] {
        check(batch, values.len(), 0).unwrap_or_else(|e| panic!("{e}"));
        check(batch, values.len(), 1).unwrap_or_else(|e| panic!("{e}"));
    }
    for choice in CHOICES {
        let a = Prepared::new(&with_absent, 0)
            .encode_borrowed(0..values.len(), 3, choice, Layout::default())
            .expect("encode");
        let b = Prepared::new(&all_empty, 0)
            .encode_borrowed(0..values.len(), 3, choice, Layout::default())
            .expect("encode");
        assert!(same_block(&a, &b).is_err(), "{choice:?}");
    }
}

fn refused(result: Result<ravel_logseg::block::BlockWriteOut, LogSegError>, reason: &str) {
    match result {
        Err(LogSegError::MalformedColumnarBatch(m)) => assert!(m.contains(reason), "{m}"),
        Err(other) => panic!("expected MalformedColumnarBatch ({reason}), got {other}"),
        Ok(_) => panic!("encoded, expected a refusal ({reason})"),
    }
}

/// A bytes cell handed over as a string cell (or the reverse) is refused,
/// though both would store the same page bytes.
#[test]
fn cell_of_another_type_than_its_plan_is_refused() {
    let records: Vec<LogRecord> = (0..4)
        .map(|i| {
            let attrs = vec![
                ("b".to_string(), AttrValue::Bytes(vec![i as u8])),
                ("s".to_string(), AttrValue::Str(format!("s{i}"))),
            ];
            record(i, 0, T0 + i as i64, attrs)
        })
        .collect();
    let batch = ColumnarLogBatch::from_records(&records);
    let prepared = Prepared::new(&batch, 0);
    assert_eq!(prepared.plans[0].ty, FieldType::Bytes);
    let (cells, ends) = prepared.borrowed_cells(0..4, Layout::default());
    assert!(matches!(cells[0].1, CellRef::Bytes(_)), "{:?}", cells[0]);
    prepared
        .encode_borrowed_cells(0..4, 3, PageChoice::Exhaustive, &cells, &ends)
        .expect("well-typed cells encode");
    for swap in [0, 1] {
        let mut bad = cells.clone();
        bad[swap].1 = match bad[swap].1 {
            CellRef::Bytes(v) => CellRef::Str(v),
            CellRef::Str(v) => CellRef::Bytes(v),
            other => other,
        };
        refused(
            prepared.encode_borrowed_cells(0..4, 3, PageChoice::Exhaustive, &bad, &ends),
            "row 0's column",
        );
    }
}

#[test]
fn cell_ref_borrows_what_column_value_copies() {
    let batch = ColumnarLogBatch::from_records(&corpus(200));
    let mut kinds = Vec::new();
    for c in &batch.dyn_columns {
        for slot in 0..c.validity.count_present() {
            let owned = c.cells.column_value(slot);
            let borrowed = CellRef::of(&c.cells, slot);
            assert_eq!(borrowed, CellRef::from(&owned), "{} slot {slot}", c.name);
            assert_eq!(borrowed.field_type(), c.field_type);
            kinds.push(borrowed.field_type());
        }
    }
    assert!(kinds.contains(&FieldType::Bytes) && kinds.contains(&FieldType::Str));
    let owned = ColumnValue::Bytes(vec![1, 2]);
    assert_eq!(CellRef::from(&owned), CellRef::Bytes(&[1, 2]));
}

#[test]
fn malformed_cell_lists_are_refused() {
    let batch = ColumnarLogBatch::from_records(&corpus(6));
    let prepared = Prepared::new(&batch, 0);
    let (cells, ends) = prepared.borrowed_cells(0..6, Layout::default());
    let encode = |cells: &[(u32, CellRef<'_>)], ends: &[u32]| {
        prepared.encode_borrowed_cells(0..6, 3, PageChoice::Exhaustive, cells, ends)
    };
    refused(encode(&cells, &ends[..5]), "5 row ends for 6 rows");
    let mut short = ends.clone();
    short[5] -= 1;
    refused(encode(&cells, &short), "row ends stop at");
    let mut backwards = ends.clone();
    backwards[1] = 0;
    backwards[0] = ends[1];
    refused(encode(&cells, &backwards), "row 1 ends at 0");
    let mut unknown = cells.clone();
    unknown[0].0 = 9_999;
    refused(encode(&unknown, &ends), "column 9999, which has no plan");
    let mut twice = cells.clone();
    let first_row = ends[0] as usize;
    assert!(first_row >= 1);
    twice.insert(0, cells[0]);
    let mut twice_ends = ends.clone();
    for e in &mut twice_ends {
        *e += 1;
    }
    refused(encode(&twice, &twice_ends), "twice");

    let mut stat_twice = Prepared::new(&batch, 0);
    let (row, cid) = (0..6)
        .find_map(|r| stat_twice.stats[r].first().map(|(cid, _)| (r, *cid)))
        .expect("a row with a stat winner");
    let winner = stat_twice.stats[row][0].clone();
    stat_twice.stats[row].push(winner);
    refused(
        stat_twice.encode_borrowed(0..6, 3, PageChoice::Exhaustive, Layout::default()),
        &format!("block input stat winners: row {row} has column {cid} twice"),
    );

    let mut short_dicts = Prepared::new(&batch, 0);
    short_dicts.plans.push(ColumnPlan {
        column_id: 9_000,
        ty: FieldType::I64,
    });
    let n_plans = short_dicts.plans.len();
    refused(
        short_dicts.encode_borrowed(0..6, 3, PageChoice::Exhaustive, Layout::default()),
        &format!("{} entries for {n_plans} plans", n_plans - 1),
    );

    let mut two_plans = Prepared::new(&batch, 0);
    let first = two_plans.plans[0];
    two_plans.plans.push(first);
    two_plans.dicts.push(None);
    refused(
        two_plans.encode_borrowed(0..6, 3, PageChoice::Exhaustive, Layout::default()),
        &format!("column {} has two plans", first.column_id),
    );
}

/// A dictionary-shaped plan's cells are not read, but each is still checked
/// against its plan's type.
#[test]
fn dict_plan_cells_are_checked() {
    let batch = ColumnarLogBatch::from_records(&corpus(40));
    let prepared = Prepared::new(&batch, 1);
    let (mut cells, ends) = prepared.borrowed_cells(0..40, Layout::default());
    let at = cells
        .iter()
        .position(|(cid, c)| {
            matches!(c, CellRef::Str(_)) && prepared.dicts[(cid - FIRST_DYN) as usize].is_some()
        })
        .expect("a string cell of a dictionary-shaped plan");
    if let CellRef::Str(v) = cells[at].1 {
        cells[at].1 = CellRef::Bytes(v);
    }
    refused(
        prepared.encode_borrowed_cells(0..40, 3, PageChoice::Exhaustive, &cells, &ends),
        "is not of type Str",
    );
}

/// Records with every cell kind, over three streams, with a column present
/// only in the last rows.
fn arb_records(max: usize) -> impl Strategy<Value = Vec<LogRecord>> {
    let f64s = prop_oneof![
        any::<f64>(),
        Just(f64::NAN),
        Just(-0.0),
        Just(f64::from_bits(0x7ff8_0000_0000_0001)),
    ];
    let nested = prop_oneof![
        any::<i64>().prop_map(|v| AttrValue::List(vec![AttrValue::I64(v)])),
        "[a-b]{0,2}".prop_map(|v| AttrValue::Map(vec![("k".into(), AttrValue::Str(v))])),
    ];
    let attrs = (
        (
            prop::option::weighted(0.9, "[a-c]{0,1}"),
            prop::option::weighted(0.7, "[a-z0-9]{4,12}"),
            prop::option::weighted(0.6, -5i64..1_000),
            prop::option::weighted(0.4, f64s),
            prop::option::weighted(0.4, any::<bool>()),
        ),
        (
            prop::option::weighted(0.4, prop::collection::vec(any::<u8>(), 0..4)),
            prop::option::weighted(0.3, nested),
            prop::option::of(prop_oneof![
                "[x-z]{1,2}".prop_map(AttrValue::Str),
                any::<i64>().prop_map(AttrValue::I64),
            ]),
            prop::option::weighted(0.03, "[a-b]{0,2}"),
            prop::option::weighted(0.05, "[a-d]{1,2}"),
        ),
    )
        .prop_map(
            |((svc, req, code, lat, ok), (blob, nested, mixed, sparse, dup))| {
                let mut a: Vec<(String, AttrValue)> = Vec::new();
                let mut put = |k: &str, v: Option<AttrValue>| {
                    if let Some(v) = v {
                        a.push((k.to_string(), v));
                    }
                };
                put("mixed", mixed);
                put("svc", svc.map(AttrValue::Str));
                put("req", req.map(AttrValue::Str));
                put("code", code.map(AttrValue::I64));
                put("lat", lat.map(AttrValue::F64));
                put("ok", ok.map(AttrValue::Bool));
                put("blob", blob.map(AttrValue::Bytes));
                put("nested", nested);
                put("sparse", sparse.map(AttrValue::Str));
                put("svc", dup.map(AttrValue::Str));
                a
            },
        );
    prop::collection::vec((0..3usize, 0..1_000_000i64, attrs), 1..=max).prop_map(|rows| {
        let n = rows.len();
        rows.into_iter()
            .enumerate()
            .map(|(i, (stream, dt, mut attrs))| {
                if i * 3 >= n * 2 {
                    attrs.push(("late".to_string(), AttrValue::Str(format!("t{}", i % 2))));
                }
                record(i, stream, T0 + dt, attrs)
            })
            .collect()
    })
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 128,
        ..ProptestConfig::default()
    })]

    #[test]
    fn random_rows_encode_identically(
        records in arb_records(120),
        target in prop::sample::select(vec![1usize, 2, 3, 7, 50, 1024]),
        dict_every in 0usize..3,
    ) {
        let batch = ColumnarLogBatch::from_records(&records);
        let compared = check(&batch, target, dict_every).map_err(TestCaseError::fail)?;
        prop_assert_eq!(compared, records.len().div_ceil(target) * 12);
    }
}
