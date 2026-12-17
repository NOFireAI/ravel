//! Gathering decoded RLOG block rows into a [`ColumnarLogBatch`]
//! ([`RowBlock::gather`]), and the batch's [`ColumnarLogBatch::slice`] and
//! [`ColumnarLogBatch::append`] (issue #4930, issue #3853 phase 3).
//!
//! A gathered batch equals [`ColumnarLogBatch::from_records`] over the rows
//! the reader rebuilds, column for column, apart from the dictionary shape it
//! adds; and an object written by [`RlogWriter::push_columnar`] from gathered,
//! sliced and appended batches is byte-identical to the object
//! [`RlogWriter::push`] writes from the rebuilt records, under every writer
//! setting the RLOG compactor applies.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parity.rs"]
mod parity;

use std::collections::HashSet;

use parity::*;
use proptest::prelude::*;
use ravel_logseg::{
    AttrValue, ColumnSelection, ColumnarLogBatch, DynCells, LogRecord, PageChoice, Predicate,
    RlogConfig, RlogReader, RlogWriter, RowBlock,
};

/// The object the gather reads: `records` through the row path with the given
/// block and row-group targets and page choice, and at most `max_columns`
/// dynamic columns, so attributes past it land in `attrs_raw`.
fn input_object(
    records: &[LogRecord],
    block_target: usize,
    group_target: usize,
    page_choice: PageChoice,
    max_columns: usize,
) -> Vec<u8> {
    let cfg = RlogConfig {
        block_target_records: block_target,
        group_target_blocks: group_target,
        page_choice,
        max_dynamic_columns: max_columns,
        ..RlogConfig::default()
    };
    let mut w = RlogWriter::new(cfg, identity());
    for r in records {
        w.push(r.clone()).expect("push");
    }
    w.finish().expect("input object")
}

/// Every block of `object`, decoded with every column, and the records the
/// reader rebuilds from each.
fn blocks(object: &[u8]) -> Vec<(RowBlock, Vec<LogRecord>)> {
    let reader = RlogReader::new(object, &RlogConfig::default()).expect("reader");
    let all = Predicate::And(vec![]);
    let mut owned = reader
        .scan_blocks(&all, &[], &ColumnSelection::all())
        .expect("scan");
    let mut rebuilt = reader
        .scan_blocks(&all, &[], &ColumnSelection::all())
        .expect("scan");
    let mut out = Vec::new();
    while let Some(block) = owned.next_row_block(object).expect("row block") {
        let records = rebuilt
            .next_block(object)
            .expect("block")
            .expect("same blocks");
        assert_eq!(block.len(), records.len());
        out.push((block, records));
    }
    assert!(rebuilt.next_block(object).expect("block").is_none());
    out
}

/// `batch` without its dictionary shape, which `from_records` never adds.
fn plain(batch: &ColumnarLogBatch) -> ColumnarLogBatch {
    let mut b = batch.clone();
    b.dyn_col_dicts.clear();
    b
}

/// Asserts every dictionary of `batch` resolves each id to its cell's bytes
/// and holds no entry twice.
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
    }
}

/// Asserts every dictionary entry of `batch` is referenced by some id: the
/// shape a gather and a slice leave.
fn assert_dicts_narrow(batch: &ColumnarLogBatch) {
    for (c, d) in batch.dyn_columns.iter().zip(&batch.dyn_col_dicts) {
        let Some(d) = d else { continue };
        let used: HashSet<u32> = d.ids.iter().copied().collect();
        assert_eq!(used.len(), d.distinct.len(), "column {:?}", c.name);
    }
}

/// One row of a batch, independent of stream and column order: its fixed
/// fields, stream identity, column cells sorted by `(name, type)`, and
/// residuals.
type CanonRow = (
    (i64, i64, u8, u32),
    (Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>),
    ([u8; 16], Vec<u8>),
    Vec<(String, u8, String)>,
    Vec<(String, AttrValue)>,
);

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

/// Records with every attribute shape the gather routes: low-cardinality
/// strings (dictionary pages), a high-cardinality string (plain pages), an
/// i64, an f64, a bool, raw bytes, a list, a name that is a string, an i64,
/// a bool or bytes depending on the row, absent attributes, and a within-record
/// duplicate.
fn rich_corpus(n: usize) -> Vec<LogRecord> {
    let mut x: u64 = 0xD1B5_4A32_D192_ED03;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    (0..n)
        .map(|i| {
            let r = next();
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

/// The input shapes the gather tests read: dictionary and plain pages, one
/// block per group and several, and a column budget small enough that most
/// attributes land in `attrs_raw`.
fn input_shapes() -> Vec<(usize, usize, PageChoice, usize)> {
    let full = RlogConfig::default().max_dynamic_columns;
    vec![
        (64, 4, PageChoice::Exhaustive, full),
        (64, 4, PageChoice::Estimated, full),
        (97, 1, PageChoice::Exhaustive, full),
        (64, 4, PageChoice::Exhaustive, 3),
        (1024, 32, PageChoice::Estimated, full),
    ]
}

#[test]
fn gather_equals_from_records_of_rebuilt_rows() {
    let records = rich_corpus(600);
    let (mut dict_columns, mut plain_str_columns, mut residual_rows) = (0, 0, 0);
    for (block_target, group_target, page_choice, max_columns) in input_shapes() {
        let object = input_object(
            &records,
            block_target,
            group_target,
            page_choice,
            max_columns,
        );
        let blocks = blocks(&object);
        assert!(
            blocks.len() > 1 || block_target >= 600,
            "{} blocks",
            blocks.len()
        );
        for (block, rebuilt) in &blocks {
            let n = block.len();
            for range in [0..n, 0..n / 2, n / 3..n, n / 2..n / 2, 1..n.min(2)] {
                let gathered = block.gather(range.clone()).expect("gather");
                assert_dicts_sound(&gathered);
                assert_dicts_narrow(&gathered);
                let expected = ColumnarLogBatch::from_records(&rebuilt[range.clone()]);
                assert_eq!(
                    plain(&gathered),
                    expected,
                    "range {range:?} of a {n}-row block, input {block_target}/{group_target}/{page_choice:?}/{max_columns}"
                );
                if range == (0..n) {
                    for (c, d) in gathered.dyn_columns.iter().zip(
                        gathered
                            .dyn_col_dicts
                            .iter()
                            .map(Some)
                            .chain(std::iter::repeat(None)),
                    ) {
                        match (&c.cells, d.and_then(Option::as_ref)) {
                            (_, Some(_)) => dict_columns += 1,
                            (DynCells::Str(_), None) => plain_str_columns += 1,
                            _ => {}
                        }
                    }
                    residual_rows += gathered
                        .residual_attrs
                        .iter()
                        .filter(|r| !r.is_empty())
                        .count();
                }
            }
        }
    }
    assert!(dict_columns > 0, "no gathered column was dictionary-shaped");
    assert!(plain_str_columns > 0, "no gathered string column was plain");
    assert!(
        residual_rows > 0,
        "no gathered row had a residual attribute"
    );
}

#[test]
fn gather_leaves_a_missing_attribute_null() {
    let records = vec![
        rec(
            0,
            T0,
            "a".into(),
            vec![("region".into(), AttrValue::Str("eu".into()))],
        ),
        rec(0, T0 + 1, "b".into(), vec![]),
        rec(
            1,
            T0 + 2,
            "c".into(),
            vec![("region".into(), AttrValue::Str("eu".into()))],
        ),
    ];
    let object = input_object(&records, 1024, 32, PageChoice::Exhaustive, 64);
    let blocks = blocks(&object);
    let (block, rebuilt) = &blocks[0];
    let gathered = block.gather(0..block.len()).expect("gather");
    let region = gathered
        .dyn_columns
        .iter()
        .find(|c| c.name == "region")
        .expect("region column");
    let present: Vec<bool> = (0..gathered.num_rows)
        .map(|r| region.validity.get(r))
        .collect();
    let rows_with: Vec<bool> = rebuilt.iter().map(|r| !r.attrs.is_empty()).collect();
    assert_eq!(present, rows_with);
    assert_eq!(region.cells.len(), 2);
    assert_eq!(plain(&gathered), ColumnarLogBatch::from_records(rebuilt));
}

#[test]
fn gather_refuses_a_projected_block() {
    let records = rich_corpus(10);
    let object = input_object(&records, 1024, 32, PageChoice::Exhaustive, 64);
    let reader = RlogReader::new(object.as_slice(), &RlogConfig::default()).expect("reader");
    let mut scan = reader
        .scan_blocks(&Predicate::And(vec![]), &[], &ColumnSelection::fixed_only())
        .expect("scan");
    let block = scan
        .next_row_block(object.as_slice())
        .expect("block")
        .expect("one block");
    assert!(block.gather(0..block.len()).is_err());
    let all = blocks(&object);
    assert!(all[0].0.gather(0..all[0].0.len() + 1).is_err());
}

#[test]
fn slice_then_append_round_trips() {
    let records = rich_corpus(400);
    let object = input_object(&records, 64, 4, PageChoice::Exhaustive, 64);
    for (block, rebuilt) in blocks(&object) {
        let whole = block.gather(0..block.len()).expect("gather");
        let n = whole.num_rows;
        for cut in [0, 1, n / 3, n / 2, n - 1, n] {
            let mut joined = whole.slice(0..cut).expect("head");
            let tail = whole.slice(cut..n).expect("tail");
            assert_dicts_sound(&joined);
            assert_dicts_sound(&tail);
            assert_dicts_narrow(&joined);
            assert_dicts_narrow(&tail);
            assert_eq!(
                canon(&tail),
                canon(&ColumnarLogBatch::from_records(&rebuilt[cut..]))
            );
            joined.append(&tail).expect("append");
            assert_dicts_sound(&joined);
            assert_eq!(canon(&joined), canon(&whole), "cut {cut} of {n}");
        }
        // Three pieces, appended in order onto an empty batch.
        let mut joined = ColumnarLogBatch::new();
        for range in [0..n / 4, n / 4..n / 2, n / 2..n] {
            joined
                .append(&whole.slice(range).expect("piece"))
                .expect("append");
        }
        assert_dicts_sound(&joined);
        assert_eq!(canon(&joined), canon(&whole));
    }
    let whole = ColumnarLogBatch::from_records(&records[..3]);
    assert!(whole.slice(2..4).is_err());
}

#[test]
fn a_slice_keeps_only_the_streams_and_columns_its_rows_use() {
    let records = vec![
        rec(
            0,
            T0,
            "a".into(),
            vec![("region".into(), AttrValue::Str("eu".into()))],
        ),
        rec(
            1,
            T0 + 1,
            "b".into(),
            vec![("code".into(), AttrValue::I64(4))],
        ),
    ];
    let batch = ColumnarLogBatch::from_records(&records).with_dictionaries();
    let second = batch.slice(1..2).expect("slice");
    assert_eq!(second.stream_ids, vec![STREAMS[1]]);
    assert_eq!(second.stream_refs, vec![0]);
    let names: Vec<&str> = second.dyn_columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["code"]);
    assert!(second.dyn_col_dicts.is_empty());
    assert_eq!(second, ColumnarLogBatch::from_records(&records[1..]));
}

#[test]
fn append_unions_differing_column_sets_with_nulls() {
    let a_records = vec![
        rec(
            0,
            T0,
            "a".into(),
            vec![
                ("region".into(), AttrValue::Str("eu".into())),
                ("code".into(), AttrValue::I64(1)),
            ],
        ),
        rec(
            1,
            T0 + 1,
            "b".into(),
            vec![("region".into(), AttrValue::Str("us".into()))],
        ),
    ];
    let b_records = vec![
        rec(
            2,
            T0 + 2,
            "c".into(),
            vec![
                ("mixed".into(), AttrValue::Str("x".into())),
                ("code".into(), AttrValue::I64(2)),
                ("ok".into(), AttrValue::Bool(true)),
            ],
        ),
        rec(
            0,
            T0 + 3,
            "d".into(),
            vec![
                ("region".into(), AttrValue::Str("ap".into())),
                ("code".into(), AttrValue::Str("two".into())),
            ],
        ),
    ];
    let mut joined = ColumnarLogBatch::from_records(&a_records).with_dictionaries();
    joined
        .append(&ColumnarLogBatch::from_records(&b_records))
        .expect("append");
    assert_dicts_sound(&joined);
    let all: Vec<LogRecord> = a_records.iter().chain(&b_records).cloned().collect();
    assert_eq!(canon(&joined), canon(&ColumnarLogBatch::from_records(&all)));
    let column = |name: &str, ty: u8| {
        joined
            .dyn_columns
            .iter()
            .find(|c| c.name == name && c.field_type.to_u8() == ty)
            .expect("column")
    };
    let mixed = column("mixed", ravel_logseg::FieldType::Str.to_u8());
    assert_eq!(
        (0..4).map(|r| mixed.validity.get(r)).collect::<Vec<_>>(),
        vec![false, false, true, false]
    );
    assert_eq!(mixed.cells.len(), 1);
    let code_str = column("code", ravel_logseg::FieldType::Str.to_u8());
    assert_eq!(code_str.cells.len(), 1);
    assert!(code_str.validity.get(3));
    // `region` was dictionary-shaped on the left only, and stays so.
    let ri = joined
        .dyn_columns
        .iter()
        .position(|c| c.name == "region")
        .expect("region");
    let d = joined.dyn_col_dicts[ri]
        .as_ref()
        .expect("region dictionary");
    assert_eq!(d.ids.len(), 3);

    // Plain on the left, dictionary-shaped on the right: the left's cells are
    // interned and the column stays dictionary-shaped.
    let mut left = ColumnarLogBatch::from_records(&a_records);
    left.append(&ColumnarLogBatch::from_records(&b_records).with_dictionaries())
        .expect("append");
    assert_dicts_sound(&left);
    assert_eq!(canon(&left), canon(&ColumnarLogBatch::from_records(&all)));
    let ri = left
        .dyn_columns
        .iter()
        .position(|c| c.name == "region")
        .expect("region");
    assert_eq!(
        left.dyn_col_dicts[ri]
            .as_ref()
            .expect("region dictionary")
            .ids
            .len(),
        3
    );

    // A stream listed with a different blob is refused, and nothing changes.
    let before = joined.clone();
    let mut other = ColumnarLogBatch::from_records(&b_records[..1]);
    other.stream_attrs[0] = b"other blob".to_vec();
    assert!(joined.append(&other).is_err());
    assert_eq!(joined, before);
}

#[test]
fn append_refuses_a_string_column_past_its_byte_limit_unchanged() {
    let records = vec![rec(0, T0, "ab".into(), vec![])];
    let mut batch = ColumnarLogBatch::from_records(&records);
    let mut body = ravel_logseg::VarBytes::with_byte_limit(1, 2, 4);
    body.push(b"ab");
    batch.body = body;
    let before = batch.clone();
    let other = ColumnarLogBatch::from_records(&[rec(0, T0 + 1, "abc".into(), vec![])]);
    assert!(matches!(
        batch.append(&other),
        Err(ravel_logseg::LogSegError::LimitExceeded(_))
    ));
    assert_eq!(batch, before);
    let fits = ColumnarLogBatch::from_records(&[rec(0, T0 + 1, "cd".into(), vec![])]);
    batch.append(&fits).expect("within the limit");
    assert_eq!(batch.num_rows, 2);
}

/// Two batches whose dictionaries hold the same values under different ids,
/// plus entries no id references.
fn dict_batches(records: &[LogRecord], cut: usize) -> (ColumnarLogBatch, ColumnarLogBatch) {
    let pad = |mut b: ColumnarLogBatch, extra: &[&[u8]]| {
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
    };
    let a = pad(
        ColumnarLogBatch::from_records(&records[..cut]).with_dictionaries(),
        &[b"never", b"unused"],
    );
    let b = pad(
        ColumnarLogBatch::from_records(&records[cut..]).with_dictionaries(),
        &[b"unused", b"orphan"],
    );
    (a, b)
}

#[test]
fn append_remaps_dictionary_ids_and_keeps_unreferenced_entries_harmless() {
    let records = corpus(300);
    let (mut a, b) = dict_batches(&records, 120);
    a.validate().expect("left");
    b.validate().expect("right");
    assert!(
        a.dyn_col_dicts
            .iter()
            .flatten()
            .any(|d| d.distinct.iter().any(|e| e == b"never"))
    );
    a.append(&b).expect("append");
    assert_dicts_sound(&a);
    assert_eq!(canon(&a), canon(&ColumnarLogBatch::from_records(&records)));

    let cross = settings_cross();
    for s in cross.iter().step_by(37) {
        let row = write_rows(s, &records).expect("row object");
        let mut w = writer(s);
        w.push_columnar(a.clone()).expect("push");
        let col = finish(w).expect("columnar object");
        assert!(
            row == col,
            "settings {s:?}: {}",
            first_differing_section(&row.0, &col.0)
        );
        // The same two batches pushed unmerged, unreferenced entries and all.
        let (a2, b2) = dict_batches(&records, 120);
        let mut w = writer(s);
        w.push_columnar(a2).expect("push");
        w.push_columnar(b2).expect("push");
        let col = finish(w).expect("columnar object");
        assert!(
            row == col,
            "settings {s:?}: {}",
            first_differing_section(&row.0, &col.0)
        );
    }
}

/// The batches one compaction part pushes: each block gathered whole, cut at
/// `cuts` (fractions of the block, in thousandths), with every second piece
/// appended onto the piece before it, across block boundaries too.
fn part_batches(blocks: &[(RowBlock, Vec<LogRecord>)], cuts: &[usize]) -> Vec<ColumnarLogBatch> {
    let mut pieces = Vec::new();
    for (block, _) in blocks {
        let n = block.len();
        let whole = block.gather(0..n).expect("gather");
        let mut bounds: Vec<usize> = cuts.iter().map(|c| c * n / 1000).collect();
        bounds.push(0);
        bounds.push(n);
        bounds.sort_unstable();
        bounds.dedup();
        for w in bounds.windows(2) {
            pieces.push(whole.slice(w[0]..w[1]).expect("slice"));
        }
    }
    let mut out: Vec<ColumnarLogBatch> = Vec::new();
    for (i, piece) in pieces.into_iter().enumerate() {
        match out.last_mut() {
            Some(last) if i % 2 == 1 => last.append(&piece).expect("append"),
            _ => out.push(piece),
        }
    }
    out
}

/// The columnar object from `batches` and the row object from `records`
/// under `s`, compared. `Ok(Some((blocks, groups)))` when both built and
/// matched, `Ok(None)` when both failed alike.
fn compare(
    s: &Settings,
    records: &[LogRecord],
    batches: &[ColumnarLogBatch],
) -> Result<Option<(u64, usize)>, String> {
    let row = write_rows(s, records);
    let mut w = writer(s);
    for b in batches {
        w.push_columnar(b.clone())
            .map_err(|e| format!("push_columnar: {e}"))?;
    }
    let col = finish(w);
    match (&row, &col) {
        (Ok((rb, rs)), Ok((cb, cs))) => {
            if rb != cb {
                return Err(format!(
                    "bytes differ ({} records, {} batches): first differing section {}, settings {s:?}",
                    records.len(),
                    batches.len(),
                    first_differing_section(rb, cb)
                ));
            }
            if rs != cs {
                return Err(format!(
                    "write stats differ: {rs:?} / {cs:?}, settings {s:?}"
                ));
            }
            footer_shape(rb).map(Some)
        }
        (Err(re), Err(ce)) if re == ce => Ok(None),
        (r, c) => Err(format!(
            "outcomes differ: row {:?} columnar {:?}, settings {s:?}",
            r.as_ref().err(),
            c.as_ref().err()
        )),
    }
}

#[test]
fn every_compactor_setting_writes_gathered_batches_identically() {
    let records = rich_corpus(1_100);
    let object = input_object(&records, 256, 2, PageChoice::Exhaustive, 64);
    let blocks = blocks(&object);
    assert!(blocks.len() >= 4, "{} input blocks", blocks.len());
    let rebuilt: Vec<LogRecord> = blocks.iter().flat_map(|(_, r)| r.clone()).collect();
    let batches = part_batches(&blocks, &[250, 600]);
    assert!(batches.len() > blocks.len(), "{} batches", batches.len());
    let mut failures = Vec::new();
    let mut multi = 0;
    let cross = settings_cross();
    for s in &cross {
        match compare(s, &rebuilt, &batches) {
            Ok(Some((b, g))) => {
                if b > 1 && g > 1 {
                    multi += 1;
                }
            }
            Ok(None) => failures.push(format!("both paths failed under {s:?}")),
            Err(e) => failures.push(e),
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} settings diverge; first: {}",
        failures.len(),
        cross.len(),
        failures[0]
    );
    assert!(
        multi > 0,
        "no setting wrote a multi-block, multi-group object"
    );
}

const CASES: u32 = 256;

#[derive(Debug, Default)]
struct Tally {
    compared: u32,
    both_failed: u32,
    multi_block_multi_group: u32,
    max_batches: usize,
}

/// Random records written as an input object under a random block and
/// row-group target, read back, gathered, sliced at random points and
/// appended pairwise, then written under a random point of the compactor's
/// settings cross with a random output block and group target. The columnar
/// object must equal the row object of the rebuilt records. At least 90% of
/// cases must reach the byte comparison, and at least one must write a
/// multi-block, multi-group object.
#[test]
fn random_gathered_batches_build_the_row_object() {
    use proptest::test_runner::{Config, TestCaseError, TestRunner};
    use std::cell::RefCell;

    let cross = settings_cross();
    let tally = RefCell::new(Tally::default());
    let mut runner = TestRunner::new(Config {
        cases: CASES,
        source_file: Some(file!()),
        ..Config::default()
    });
    let strategy = (
        arb_records(200).prop_filter("an input object needs a record", |r| !r.is_empty()),
        prop::sample::select(vec![1usize, 3, 7, 50, 1024]),
        prop::sample::select(vec![1usize, 2, 32]),
        prop::sample::select(vec![PageChoice::Exhaustive, PageChoice::Estimated]),
        proptest::collection::vec(0usize..=1000, 0..3),
        any::<prop::sample::Index>(),
        prop::sample::select(vec![1usize, 2, 7, 1024]),
        prop::sample::select(vec![1usize, 2, 32]),
    );
    let run = runner.run(
        &strategy,
        |(records, in_block, in_group, page_choice, cuts, pick, out_block, out_group)| {
            let object = input_object(&records, in_block, in_group, page_choice, 64);
            let blocks = blocks(&object);
            let rebuilt: Vec<LogRecord> = blocks.iter().flat_map(|(_, r)| r.clone()).collect();
            let batches = part_batches(&blocks, &cuts);
            let s = Settings {
                block_target_records: out_block,
                group_target_blocks: out_group,
                ..cross[pick.index(cross.len())].clone()
            };
            let outcome = compare(&s, &rebuilt, &batches).map_err(TestCaseError::fail)?;
            let mut t = tally.borrow_mut();
            t.max_batches = t.max_batches.max(batches.len());
            match outcome {
                Some((b, g)) => {
                    t.compared += 1;
                    if b > 1 && g > 1 {
                        t.multi_block_multi_group += 1;
                    }
                }
                None => t.both_failed += 1,
            }
            Ok(())
        },
    );
    if let Err(e) = run {
        panic!("{e}");
    }
    let t = tally.into_inner();
    let total = t.compared + t.both_failed;
    assert!(total >= CASES, "{t:?}");
    assert!(
        u64::from(t.compared) * 10 >= u64::from(total) * 9,
        "only {} of {total} cases reached the byte comparison: {t:?}",
        t.compared
    );
    assert!(t.multi_block_multi_group > 0, "{t:?}");
    assert!(t.max_batches > 1, "{t:?}");
    println!("gather parity tally: {t:?}");
}
