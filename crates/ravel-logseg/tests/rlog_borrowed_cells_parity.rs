//! The columnar writer's block loop hands the encoder borrowed cells, row by
//! row, each at its dense rank within its batch column (issue #4969). These
//! cases build the same records through [`RlogWriter::push`] and through
//! [`RlogWriter::push_columnar`] and assert the objects are byte-identical,
//! over the shapes where a cell can land in the wrong row: a column present
//! in few rows, a tracked name, a row with no dynamic cell, a block made only
//! of absent cells, an overflowed column, and dictionary-shaped batches.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parity.rs"]
mod parity;

use parity::*;
use proptest::prelude::*;
use ravel_logseg::{AttrValue, BloomScope, ColumnarLogBatch, LogRecord, RlogConfig, RlogWriter};

/// [`parity::writer`] with the dynamic column budget set to `max_dyn`.
fn writer_with(s: &Settings, max_dyn: usize) -> RlogWriter {
    let cfg = RlogConfig {
        zstd_level: s.zstd_level,
        page_choice: s.page_choice,
        group_target_blocks: s.group_target_blocks,
        block_target_records: s.block_target_records,
        max_dynamic_columns: max_dyn,
        ..RlogConfig::default()
    };
    RlogWriter::new(cfg, identity())
        .with_write_version(s.write_version)
        .with_indexed_fields(s.indexed_fields.clone())
        .with_key_index_fields(s.key_index_fields.clone())
        .with_sort_descriptor(s.sort_descriptor.clone(), s.clustering_generation)
        .with_bloom_scope(s.bloom_scope.clone())
}

/// How the records reach the columnar writer.
#[derive(Clone, Copy, Debug)]
struct Shape {
    /// Cut into two batches at this record.
    cut: usize,
    /// Each batch's string columns in dictionary shape.
    dict_first: bool,
    dict_second: bool,
}

fn batch(records: &[LogRecord], dict: bool) -> ColumnarLogBatch {
    let b = ColumnarLogBatch::from_records(records);
    if dict { b.with_dictionaries() } else { b }
}

/// Asserts the columnar object equals the row object, byte for byte, with
/// the same write stats (or both paths fail with the same error). Returns the
/// row object's level-0 block count when both built one.
fn assert_same(
    s: &Settings,
    max_dyn: usize,
    records: &[LogRecord],
    shape: Shape,
) -> Result<Option<usize>, String> {
    let mut rw = writer_with(s, max_dyn);
    for r in records {
        rw.push(r.clone()).map_err(|e| e.to_string())?;
    }
    let row = finish(rw);
    let mut cw = writer_with(s, max_dyn);
    let cut = shape.cut.min(records.len());
    cw.push_columnar(batch(&records[..cut], shape.dict_first))
        .map_err(|e| e.to_string())?;
    cw.push_columnar(batch(&records[cut..], shape.dict_second))
        .map_err(|e| e.to_string())?;
    let col = finish(cw);
    match (&row, &col) {
        (Ok((rb, rs)), Ok((cb, cs))) => {
            if rb != cb {
                return Err(format!(
                    "bytes differ ({} records, {shape:?}, max_dyn {max_dyn}): first differing \
                     section {}, settings {s:?}",
                    records.len(),
                    first_differing_section(rb, cb)
                ));
            }
            if rs != cs {
                return Err(format!(
                    "write stats differ: row {rs:?} columnar {cs:?}, settings {s:?}"
                ));
            }
            Ok(Some(blocks_and_groups(rb).0))
        }
        (Err(re), Err(ce)) if re == ce => Ok(None),
        (r, c) => Err(format!(
            "outcomes differ ({shape:?}, max_dyn {max_dyn}): row {:?} columnar {:?}, settings {s:?}",
            r.as_ref().err(),
            c.as_ref().err()
        )),
    }
}

/// The settings points the fixed cases run under: no tracked names, then
/// `rare` and `code` tracked (`rare` a sparse indexed string, `code` an
/// indexed and NumStat-eligible i64), each under two bloom scopes.
fn settings(block_target_records: usize) -> Vec<Settings> {
    let base = settings_cross()[0].clone();
    let mut out = Vec::new();
    for indexed in [vec![], vec!["rare".to_string(), "code".to_string()]] {
        for bloom_scope in [
            BloomScope::All,
            BloomScope::Undeclared {
                declared: vec!["region".to_string()],
            },
        ] {
            out.push(Settings {
                block_target_records,
                group_target_blocks: 2,
                indexed_fields: indexed.clone(),
                bloom_scope,
                ..base.clone()
            });
        }
    }
    out
}

fn shapes(n: usize) -> [Shape; 3] {
    [
        Shape {
            cut: n,
            dict_first: false,
            dict_second: false,
        },
        Shape {
            cut: n / 3,
            dict_first: true,
            dict_second: true,
        },
        Shape {
            cut: n / 2,
            dict_first: false,
            dict_second: true,
        },
    ]
}

/// One record of the fixed corpus: `region` on most rows, `rare` (string) on
/// one row in 37, `blob` (bytes) on one in 53, `code` on one in 5, `nested`
/// (a map, stored as bytes) on one in 41, and every 11th row with no
/// attribute at all.
fn sparse_record(i: usize) -> LogRecord {
    let mut attrs = Vec::new();
    if !i.is_multiple_of(11) {
        if i % 7 != 3 {
            attrs.push((
                "region".to_string(),
                AttrValue::Str(["eu", "us", "ap"][i % 3].to_string()),
            ));
        }
        if i % 37 == 4 {
            attrs.push(("rare".to_string(), AttrValue::Str(format!("rare word {i}"))));
        }
        if i % 53 == 9 {
            attrs.push((
                "blob".to_string(),
                AttrValue::Bytes(vec![i as u8; 1 + i % 5]),
            ));
        }
        if i % 5 == 2 {
            attrs.push(("code".to_string(), AttrValue::I64((i % 13) as i64 - 4)));
        }
        if i % 41 == 6 {
            attrs.push((
                "nested".to_string(),
                AttrValue::Map(vec![("k".to_string(), AttrValue::I64(i as i64))]),
            ));
        }
    }
    rec(
        i % 3,
        T0 + i as i64 * 1_000,
        format!("line {}", i % 17),
        attrs,
    )
}

#[test]
fn sparse_tracked_and_empty_rows_build_identical_objects() {
    let records: Vec<LogRecord> = (0..700).map(sparse_record).collect();
    let mut compared = 0;
    for s in settings(64) {
        for shape in shapes(records.len()) {
            for max_dyn in [RlogConfig::default().max_dynamic_columns, 3] {
                let blocks = assert_same(&s, max_dyn, &records, shape).unwrap();
                assert!(blocks.is_some_and(|b| b > 4), "{blocks:?} blocks");
                compared += 1;
            }
        }
    }
    assert_eq!(compared, 4 * 3 * 2);
}

/// Stream 1 sorts first (its id is the smallest), so its 16 earliest rows,
/// which carry no attribute, fill the first two 8-row blocks alone: two
/// blocks with no dynamic cell, ahead of blocks with sparse ones.
#[test]
fn blocks_of_only_absent_cells_build_identical_objects() {
    let mut records: Vec<LogRecord> = (0..16)
        .map(|i| rec(1, T0 + i, format!("quiet {i}"), Vec::new()))
        .collect();
    records.extend((16..80).map(|i| {
        let mut r = sparse_record(i);
        r.stream_id = STREAMS[1];
        r.stream_attrs = stream_attrs(1);
        r.ts_ns = T0 + i as i64;
        r
    }));
    for s in settings(8) {
        for shape in shapes(records.len()) {
            let blocks = assert_same(&s, 64, &records, shape).unwrap();
            assert_eq!(blocks, Some(10));
        }
    }
    // Every row absent of every dynamic column: no block has a cell.
    let quiet: Vec<LogRecord> = records[..16].to_vec();
    for s in settings(8) {
        for shape in shapes(quiet.len()) {
            assert_eq!(assert_same(&s, 64, &quiet, shape).unwrap(), Some(2));
        }
    }
}

/// A record's attributes over six names of every stored type, each present
/// with its own probability, `mixed` a string on some records and an i64 on
/// others, and a repeated `rare` for the within-record duplicate path.
fn arb_attrs() -> impl Strategy<Value = Vec<(String, AttrValue)>> {
    (
        prop::option::weighted(0.6, "[a-c]{0,3}"),
        prop::option::weighted(0.08, "[a-z ]{0,12}"),
        prop::option::weighted(0.15, prop::collection::vec(any::<u8>(), 0..4)),
        prop::option::weighted(0.3, -3i64..40),
        prop::option::weighted(
            0.2,
            prop_oneof![Just(0.5f64), Just(-0.0f64), Just(f64::NAN)],
        ),
        prop::option::weighted(0.25, any::<bool>()),
        prop::option::weighted(
            0.2,
            prop_oneof![
                "[x-z]{1,2}".prop_map(AttrValue::Str),
                (0i64..5).prop_map(AttrValue::I64),
            ],
        ),
        prop::option::weighted(0.05, "[a-c]{1,2}"),
    )
        .prop_map(|(region, rare, blob, code, ratio, ok, mixed, dup)| {
            let mut attrs = Vec::new();
            if let Some(v) = mixed {
                attrs.push(("mixed".to_string(), v));
            }
            if let Some(v) = rare {
                attrs.push(("rare".to_string(), AttrValue::Str(v)));
            }
            if let Some(v) = region {
                attrs.push(("region".to_string(), AttrValue::Str(v)));
            }
            if let Some(v) = blob {
                attrs.push(("blob".to_string(), AttrValue::Bytes(v)));
            }
            if let Some(v) = code {
                attrs.push(("code".to_string(), AttrValue::I64(v)));
            }
            if let Some(v) = ratio {
                attrs.push(("ratio".to_string(), AttrValue::F64(v)));
            }
            if let Some(v) = ok {
                attrs.push(("ok".to_string(), AttrValue::Bool(v)));
            }
            if let Some(v) = dup {
                attrs.push(("rare".to_string(), AttrValue::Str(v)));
            }
            attrs
        })
}

fn arb_records(max: usize) -> impl Strategy<Value = Vec<LogRecord>> {
    proptest::collection::vec(
        (0..3usize, 0..3 * HOUR, "[a-z ]{0,10}", arb_attrs())
            .prop_map(|(stream, dt, body, attrs)| rec(stream, T0 + dt, body, attrs)),
        0..=max,
    )
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, ..ProptestConfig::default() })]

    /// Generated records under a random point of the compactor's settings
    /// cross, a random block target, column budget and batch shape.
    #[test]
    fn generated_records_build_identical_objects(
        records in arb_records(120),
        pick in any::<prop::sample::Index>(),
        block_target in prop::sample::select(vec![1usize, 3, 8, 1024]),
        max_dyn in prop::sample::select(vec![2usize, 5, 64]),
        cut in any::<prop::sample::Index>(),
        dict_first in any::<bool>(),
        dict_second in any::<bool>(),
    ) {
        let cross = settings_cross();
        let mut s = cross[pick.index(cross.len())].clone();
        s.block_target_records = block_target;
        if !s.indexed_fields.is_empty() {
            s.indexed_fields.push("rare".to_string());
            s.indexed_fields.push("blob".to_string());
        }
        let shape = Shape { cut: cut.index(records.len() + 1), dict_first, dict_second };
        assert_same(&s, max_dyn, &records, shape).map_err(TestCaseError::fail)?;
    }
}
