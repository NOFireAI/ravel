//! RLOG 6 body-path columns (ADR-5699 decisions 3 and 5): what a writer given
//! declared paths stores, what a reader answers from it, and which objects a
//! reader refuses.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashSet};

use proptest::prelude::*;
use ravel_logseg::body_path::{BODY_COLUMN_PREFIX, encode_body_path};
use ravel_logseg::field_dir::{FieldDir, FieldEntry, FieldOrigin};
use ravel_logseg::footer::{
    BodyPath, COMP_NONE, LogFooter, MAGIC, RESERVED, SIGNAL_LOGS, SortBucketWidth, SortDescriptor,
    SortKeyColumn, SortKeyType, TRAILER_LEN, VERSION, VERSION_6, WriteVersion, kind, open,
    write_footer_and_trailer,
};
use ravel_logseg::key_index::{KeyType, key_index_fields, key8_i64, key8_str, probe_ranged};
use ravel_logseg::postings::{PostingsSection, term_key};
use ravel_logseg::record::{COL_BODY, COL_STREAM_REF, COL_TS, ColumnValue, FIRST_DYNAMIC_COL};
use ravel_logseg::rlog_bloom::RlogBloomSection;
use ravel_logseg::skip_index::SkipIndex;
use ravel_logseg::writer::WriteStats;
use ravel_logseg::{
    AttrValue, BloomScope, BodyPathColumn, BodyPathSource, BodyPathType, ColumnSelection,
    ColumnarLogBatch, DynCells, FieldSel, FieldType, LogRecord, LogSegError, LogStreamId,
    ObjectIdentity, Predicate, RlogConfig, RlogReader, RlogWriter, RunColumn, RunLogBatch,
    WordTree, read_section, stream_attrs_bytes,
};

const T0: i64 = 1_700_000_000_000_000_000;

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0xA1; 16],
        shard: 3,
        writer_id: [0x1A; 16],
        writer_epoch: 5,
        writer_seq: 50,
    }
}

/// Record `i`, at a timestamp of its own, on one stream: the object holds the
/// records in the order they are given.
fn rec(i: usize, body: &str, attrs: Vec<(String, AttrValue)>) -> LogRecord {
    LogRecord {
        stream_id: LogStreamId([0x11; 16]),
        stream_attrs: stream_attrs_bytes(
            &[("service.name".to_string(), AttrValue::Str("api".into()))],
            "scope",
            "1.0",
            &[],
        ),
        ts_ns: T0 + i as i64,
        observed_ts_ns: T0 + i as i64 + 1,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: body.to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs,
    }
}

fn bodies(texts: &[&str]) -> Vec<LogRecord> {
    texts
        .iter()
        .enumerate()
        .map(|(i, t)| rec(i, t, Vec::new()))
        .collect()
}

fn path(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

fn column(keys: &[&str], ty: BodyPathType) -> BodyPathColumn {
    BodyPathColumn {
        path: path(keys),
        ty,
        postings: false,
        key_index: false,
    }
}

fn listed(keys: &[&str], ty: BodyPathType) -> BodyPath {
    BodyPath {
        path: path(keys),
        ty,
    }
}

/// The three ways a writer takes records.
#[derive(Clone, Copy, Debug)]
enum Shape {
    Rows,
    Columnar,
    Runs,
}

const SHAPES: [Shape; 3] = [Shape::Rows, Shape::Columnar, Shape::Runs];

/// `records` as one run-form batch: an attribute every record carries once with
/// one value is a run column, the others are cells.
fn run_batch(records: &[LogRecord]) -> RunLogBatch {
    let once = |r: &LogRecord, name: &str| r.attrs.iter().filter(|(n, _)| n == name).count() == 1;
    let mut shared: Vec<(String, AttrValue)> = records[0]
        .attrs
        .iter()
        .filter(|(n, v)| {
            matches!(v, AttrValue::Str(_))
                && records
                    .iter()
                    .all(|r| once(r, n) && r.attrs.iter().any(|(m, w)| m == n && w == v))
        })
        .cloned()
        .collect();
    shared.sort_by(|a, b| a.0.cmp(&b.0));
    let cells: Vec<LogRecord> = records
        .iter()
        .cloned()
        .map(|mut r| {
            r.attrs.retain(|(n, _)| !shared.iter().any(|(m, _)| m == n));
            r
        })
        .collect();
    let columns: Vec<RunColumn> = shared
        .iter()
        .map(|(n, v)| {
            let values = DynCells::from_values(FieldType::Str, std::slice::from_ref(v));
            RunColumn::new(n.clone(), values.expect("cells"))
        })
        .collect();
    let pairs: Vec<(u32, u32)> = (0..columns.len() as u32).map(|c| (c, 0)).collect();
    let end = pairs.len() as u32;
    RunLogBatch::new(
        ColumnarLogBatch::from_records(&cells),
        columns,
        pairs,
        vec![0, end],
        vec![1],
        vec![records.len() as u32],
    )
    .expect("run batch")
}

fn push(w: &mut RlogWriter, shape: Shape, records: &[LogRecord]) {
    match shape {
        Shape::Rows => {
            for r in records {
                w.push(r.clone()).expect("push");
            }
        }
        Shape::Columnar => w
            .push_columnar(ColumnarLogBatch::from_records(records))
            .expect("push_columnar"),
        Shape::Runs => w.push_runs(run_batch(records)).expect("push_runs"),
    }
}

fn writer(cfg: RlogConfig, version: u16, paths: &[BodyPathColumn]) -> RlogWriter {
    RlogWriter::new(cfg, identity())
        .with_write_version(WriteVersion::new(version).expect("in the window"))
        .with_body_paths(paths.to_vec())
}

fn write_with(
    shape: Shape,
    version: u16,
    cfg: RlogConfig,
    paths: &[BodyPathColumn],
    records: &[LogRecord],
) -> (Vec<u8>, WriteStats) {
    let mut w = writer(cfg, version, paths);
    push(&mut w, shape, records);
    w.finish_with_stats().expect("finish")
}

fn write(shape: Shape, version: u16, paths: &[BodyPathColumn], records: &[LogRecord]) -> Vec<u8> {
    write_with(shape, version, RlogConfig::default(), paths, records).0
}

fn section(object: &[u8], k: u32) -> Vec<u8> {
    let ftr = open(object).expect("open");
    let desc = ftr.section(k).expect("section");
    read_section(object, desc, &RlogConfig::default()).expect("read section")
}

fn field_dir(object: &[u8]) -> FieldDir {
    let ftr = open(object).expect("open");
    FieldDir::decode_for(&ftr, &section(object, kind::FIELD_DIR), 1000).expect("FIELD_DIR")
}

/// Every record's value at body path `keys`, in timestamp order. Panics when
/// the object has no column for it.
fn body_values(object: &[u8], keys: &[&str], ty: BodyPathType) -> Vec<Option<ColumnValue>> {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(object, &cfg).expect("reader");
    let columns = ColumnSelection::fixed_only().with_body_path(path(keys), ty);
    let mut scan = reader
        .scan_blocks(&Predicate::And(vec![]), &[], &columns)
        .expect("scan");
    let mut out = BTreeMap::new();
    while let Some(view) = scan.next_block_columnar(object).expect("block") {
        let id = view
            .resolve_body_path(keys, ty)
            .expect("a column for the path")
            .column_id;
        for i in 0..view.surviving_count() {
            let value = match ty {
                BodyPathType::Str => view.bytes_at(id, i).map(|v| ColumnValue::Str(v.to_vec())),
                BodyPathType::I64 => view.i64_at(id, i).map(ColumnValue::I64),
                BodyPathType::Bool => view.bool_at(id, i).map(ColumnValue::Bool),
            };
            out.insert(view.ts(i).expect("ts"), value);
        }
    }
    out.into_values().collect()
}

fn scan(object: &[u8], pred: &Predicate) -> Vec<LogRecord> {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(object, &cfg).expect("reader");
    let mut rows = reader.scan(pred).expect("scan").0;
    rows.sort_by_key(|r| r.ts_ns);
    rows
}

fn s(v: &str) -> Option<ColumnValue> {
    Some(ColumnValue::Str(v.as_bytes().to_vec()))
}

fn i(v: i64) -> Option<ColumnValue> {
    Some(ColumnValue::I64(v))
}

fn b(v: bool) -> Option<ColumnValue> {
    Some(ColumnValue::Bool(v))
}

#[test]
fn rlog6_round_trips_body_path_columns_and_body_paths_list() {
    let records = bodies(&[
        r#"{"user":{"id":7,"name":"ada"},"ok":true}"#,
        r#"{"user":{"id":-9223372036854775808,"name":"caf\u00e9"},"ok":false}"#,
        r#"{"user":{"id":"7","name":"","x":[1,{"id":9}]}}"#,
        "plain text",
        r#"{"user":{"id":1,"name":"cut"},"ok":true"#,
        r#"{"user":{"id":2},"user":{"id":3,"name":"second"},"ok":null}"#,
        r#"{"user":{"id":1.5}}"#,
        r#"[{"user":{"id":4}}]"#,
        "",
    ]);
    let paths = [
        column(&["user", "name"], BodyPathType::Str),
        column(&["user", "id"], BodyPathType::I64),
        column(&["ok"], BodyPathType::Bool),
    ];
    for shape in SHAPES {
        let (object, stats) = write_with(shape, VERSION_6, RlogConfig::default(), &paths, &records);
        let ftr = open(&object).expect("open");
        assert_eq!(ftr.version, VERSION_6, "{shape:?}");

        let want = vec![
            listed(&["user", "name"], BodyPathType::Str),
            listed(&["user", "id"], BodyPathType::I64),
            listed(&["ok"], BodyPathType::Bool),
        ];
        assert_eq!(ftr.body_paths, want, "{shape:?}");
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(&object, &cfg).expect("reader");
        assert_eq!(reader.body_paths(), want, "{shape:?}");

        assert_eq!(
            body_values(&object, &["user", "name"], BodyPathType::Str),
            vec![
                s("ada"),
                s("caf\u{e9}"),
                s(""),
                None,
                None,
                None,
                None,
                None,
                None
            ],
            "{shape:?}"
        );
        assert_eq!(
            body_values(&object, &["user", "id"], BodyPathType::I64),
            vec![i(7), i(i64::MIN), None, None, None, i(2), None, None, None],
            "{shape:?}"
        );
        assert_eq!(
            body_values(&object, &["ok"], BodyPathType::Bool),
            vec![b(true), b(false), None, None, None, None, None, None, None],
            "{shape:?}"
        );

        let entry = |name: String, ty, column_id, null_count| FieldEntry {
            origin: FieldOrigin::BodyPath,
            name,
            ty,
            column_id,
            present_blocks: 1,
            null_count,
        };
        assert_eq!(
            field_dir(&object).all_entries(),
            [
                entry(encode_body_path(&["ok"]), FieldType::Bool, 12, 7),
                entry(encode_body_path(&["user", "id"]), FieldType::I64, 11, 6),
                entry(encode_body_path(&["user", "name"]), FieldType::Str, 10, 6),
            ],
            "{shape:?}"
        );
        assert_eq!(FIRST_DYNAMIC_COL, 10);
        // The fifth body is cut short; the empty and plain ones are not JSON
        // objects at all.
        assert_eq!(stats.bodies_unparsed, 1, "{shape:?}");
        assert_eq!(stats.body_paths_over_cap, 0, "{shape:?}");
    }
}

/// Records of two streams in descending time order, pushed in two parts: the
/// writer stores them in another order, by stream and time or by a clustering
/// key, and each keeps the value of its own body.
#[test]
fn a_reordered_record_keeps_its_own_body_values() {
    let paths = [
        column(&["user", "id"], BodyPathType::I64),
        column(&["user", "name"], BodyPathType::Str),
    ];
    let records: Vec<LogRecord> = (0..24)
        .map(|n: usize| {
            let body = match n % 5 {
                0 => format!(r#"{{"other":{n}}}"#),
                _ => format!(r#"{{"user":{{"id":{n},"name":"u{n}"}}}}"#),
            };
            let key = ["us", "eu", "ap"][n % 3];
            let attrs = vec![("k".to_string(), AttrValue::Str(key.into()))];
            let service = AttrValue::Str(["api", "db"][n % 2].into());
            LogRecord {
                stream_id: LogStreamId([0x20 - (n % 2) as u8; 16]),
                stream_attrs: stream_attrs_bytes(
                    &[("service.name".to_string(), service)],
                    "scope",
                    "1.0",
                    &[],
                ),
                ..rec(24 - n, &body, attrs)
            }
        })
        .collect();
    // `body_values` answers in ascending time order: 23 down to 0.
    let ids: Vec<_> = (0..24)
        .rev()
        .map(|n| if n % 5 == 0 { None } else { i(n) })
        .collect();
    let names: Vec<_> = (0..24)
        .rev()
        .map(|n| {
            if n % 5 == 0 {
                None
            } else {
                s(&format!("u{n}"))
            }
        })
        .collect();
    let by_key = SortDescriptor {
        bucket_width: SortBucketWidth::SixHours,
        key_columns: vec![SortKeyColumn {
            name: "k".into(),
            ty: SortKeyType::Str,
        }],
    };

    let mut orders = Vec::new();
    for descriptor in [None, Some(by_key)] {
        for shape in SHAPES {
            let mut w = writer(RlogConfig::default(), VERSION_6, &paths)
                .with_sort_descriptor(descriptor.clone(), 1);
            push(&mut w, shape, &records[..13]);
            push(&mut w, shape, &records[13..]);
            let object = w.finish_with_stats().expect("finish").0;
            let what = format!("{shape:?}, by key: {}", descriptor.is_some());
            assert_eq!(
                body_values(&object, &["user", "id"], BodyPathType::I64),
                ids,
                "{what}"
            );
            assert_eq!(
                body_values(&object, &["user", "name"], BodyPathType::Str),
                names,
                "{what}"
            );
            let cfg = RlogConfig::default();
            let reader = RlogReader::new(&object, &cfg).expect("reader");
            let stored = reader.scan(&Predicate::And(vec![])).expect("scan").0;
            orders.push(stored.iter().map(|r| r.ts_ns).collect::<Vec<_>>());
        }
    }
    let pushed: Vec<i64> = records.iter().map(|r| r.ts_ns).collect();
    for order in &orders {
        assert_ne!(*order, pushed, "the writer moved the records");
    }
    assert_ne!(orders[0], orders[3], "the clustering key was applied");
}

#[test]
fn attribute_user_dot_id_and_body_path_user_id_are_two_columns() {
    let user_id = || encode_body_path(&["user", "id"]);
    let records: Vec<LogRecord> = [("a1", "b1"), ("a2", "b2"), ("b1", "a1")]
        .iter()
        .enumerate()
        .map(|(n, (attribute, body))| {
            rec(
                n,
                &format!(r#"{{"user":{{"id":"{body}"}}}}"#),
                vec![
                    ("user.id".into(), AttrValue::Str(attribute.to_string())),
                    (user_id(), AttrValue::Str(format!("encoded-{attribute}"))),
                ],
            )
        })
        .collect();
    let paths = [column(&["user", "id"], BodyPathType::Str)];
    for shape in SHAPES {
        let object = write(shape, VERSION_6, &paths, &records);
        let dir = field_dir(&object);
        let attribute = dir.column("user.id", FieldType::Str).expect("attribute");
        assert_eq!(attribute.origin, FieldOrigin::Attribute);
        let named_like_the_path = dir.column(&user_id(), FieldType::Str).expect("attribute");
        assert_eq!(named_like_the_path.origin, FieldOrigin::Attribute);
        let body = dir
            .body_path_column(&["user", "id"], BodyPathType::Str)
            .expect("body path");
        assert_eq!(body.origin, FieldOrigin::BodyPath);
        assert_ne!(attribute.column_id, body.column_id);
        assert_ne!(named_like_the_path.column_id, body.column_id);
        assert_eq!(dir.entries().len(), 2);
        assert_eq!(dir.len(), 3);

        assert_eq!(
            body_values(&object, &["user", "id"], BodyPathType::Str),
            vec![s("b1"), s("b2"), s("a1")]
        );

        // Every lookup by attribute name answers from the attributes alone.
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(&object, &cfg).expect("reader");
        for (selection, name, want) in [
            (
                ColumnSelection::fixed_only().with_attr("user.id"),
                "user.id".to_string(),
                ["a1", "a2", "b1"],
            ),
            (
                ColumnSelection::fixed_only().with_attr(user_id()),
                user_id(),
                ["encoded-a1", "encoded-a2", "encoded-b1"],
            ),
        ] {
            let mut scan = reader
                .scan_blocks(&Predicate::And(vec![]), &[], &selection)
                .expect("scan");
            let view = scan.next_block_columnar(&object).expect("block").unwrap();
            let id = view.resolve_attr(&name, FieldType::Str).unwrap().column_id;
            let got: Vec<&[u8]> = (0..3).map(|n| view.bytes_at(id, n).unwrap()).collect();
            assert_eq!(got, want.map(str::as_bytes));
            assert_eq!(view.bytes_at(body.column_id, 0), None, "not selected");
            let names: Vec<&str> = view.attr_columns().map(|(n, _)| n).collect();
            assert_eq!(names, ["4:user2:id", "user.id"]);
        }

        let equals = |field: String, value: &str| Predicate::Equals {
            field: FieldSel::Attr(field),
            value: AttrValue::Str(value.into()),
        };
        let hits = |p| {
            scan(&object, &p)
                .iter()
                .map(|r| r.ts_ns - T0)
                .collect::<Vec<_>>()
        };
        assert_eq!(hits(equals("user.id".into(), "b1")), [2]);
        assert_eq!(hits(equals(user_id(), "b1")), [] as [i64; 0]);

        // A rebuilt record carries its own attributes and nothing else.
        for (got, want) in scan(&object, &Predicate::And(vec![])).iter().zip(&records) {
            let mut attrs = got.attrs.clone();
            attrs.sort_by(|a, b| a.0.cmp(&b.0));
            let mut expected = want.attrs.clone();
            expected.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(attrs, expected);
        }
    }
}

#[test]
fn body_bytes_equal_those_of_the_same_records_written_as_rlog5() {
    let texts: Vec<String> = (0..500)
        .map(|n| match n % 4 {
            0 => format!(r#"{{ "user" : {{"id":{n}}} , "msg":"caf\u00e9 {n}" }}"#),
            1 => format!("plain {n}"),
            2 => format!(r#"{{"user":{{"id":{n}"#),
            _ => String::new(),
        })
        .collect();
    let records = bodies(&texts.iter().map(String::as_str).collect::<Vec<_>>());
    let paths = [
        column(&["user", "id"], BodyPathType::I64),
        column(&["msg"], BodyPathType::Str),
    ];
    let cfg = RlogConfig {
        block_target_records: 64,
        ..RlogConfig::default()
    };
    // The stored body column of every row group, as it lies in the object.
    let stored = |object: &[u8]| -> Vec<Vec<u8>> {
        let reader = RlogReader::new(object, &cfg).expect("reader");
        (0..reader.row_group_count())
            .map(|g| {
                let (at, len) = reader.column_chunk_range(g, COL_BODY).expect("body chunk");
                object[at as usize..(at + len) as usize].to_vec()
            })
            .collect()
    };
    for shape in SHAPES {
        let v5 = write_with(shape, VERSION, cfg, &paths, &records).0;
        let v6 = write_with(shape, VERSION_6, cfg, &paths, &records).0;
        assert_eq!(open(&v6).unwrap().block_count, 8, "{shape:?}");
        assert_eq!(stored(&v5), stored(&v6), "{shape:?}");
        let read: Vec<String> = scan(&v6, &Predicate::And(vec![]))
            .into_iter()
            .map(|r| r.body)
            .collect();
        assert_eq!(read, texts, "{shape:?}");
    }
}

/// `object` with its footer passed through `edit`, resealed with matching
/// checksums at the version the footer then names. `edit` also gets the bytes
/// before the footer, to append a section to.
fn reseal(object: &[u8], edit: impl FnOnce(&mut LogFooter, &mut Vec<u8>)) -> Vec<u8> {
    let mut ftr = open(object).expect("open");
    let mut out = object[..footer_range(object).start].to_vec();
    edit(&mut ftr, &mut out);
    write_footer_and_trailer(&mut out, &ftr);
    out
}

fn footer_range(object: &[u8]) -> std::ops::Range<usize> {
    let end = object.len() - TRAILER_LEN;
    let len = u32::from_le_bytes(object[end..end + 4].try_into().unwrap());
    end - len as usize..end
}

/// `object` with `bytes` as its FIELD_DIR, uncompressed and checksummed.
fn with_field_dir(object: &[u8], bytes: &[u8]) -> Vec<u8> {
    reseal(object, |ftr, out| set_field_dir(ftr, out, bytes))
}

fn set_field_dir(ftr: &mut LogFooter, out: &mut Vec<u8>, bytes: &[u8]) {
    let at = out.len() as u64;
    out.extend_from_slice(bytes);
    let desc = ftr
        .sections
        .iter_mut()
        .find(|d| d.kind == kind::FIELD_DIR)
        .expect("FIELD_DIR");
    desc.offset = at;
    desc.len = bytes.len() as u64;
    desc.uncomp_len = bytes.len() as u64;
    desc.comp = COMP_NONE;
    desc.crc32c = crc32c::crc32c(bytes);
}

fn refusal(object: &[u8]) -> String {
    match RlogReader::new(object, &RlogConfig::default()) {
        Ok(_) => panic!("the object opened"),
        Err(LogSegError::Corrupted(why)) => why,
        Err(other) => panic!("not Corrupted: {other:?}"),
    }
}

/// One attribute `k` and one body path `user.id`.
fn small(version: u16) -> Vec<u8> {
    let records = [rec(
        0,
        r#"{"user":{"id":7}}"#,
        vec![("k".into(), AttrValue::Str("v".into()))],
    )];
    let paths = [column(&["user", "id"], BodyPathType::I64)];
    write(Shape::Rows, version, &paths, &records)
}

#[test]
fn rlog5_object_with_origin_byte_or_body_paths_is_rejected() {
    let v5 = small(VERSION);
    let dir = section(&v5, kind::FIELD_DIR);
    // The control: resealing alone leaves an object that opens.
    assert!(RlogReader::new(&with_field_dir(&v5, &dir), &RlogConfig::default()).is_ok());

    let with_origins = with_field_dir(&v5, &field_dir(&v5).encode(VERSION_6));
    let why = refusal(&with_origins);
    assert!(why.contains("field_dir") || why.contains("varint"), "{why}");

    let with_list = reseal(&v5, |ftr, _| {
        ftr.body_paths = vec![listed(&["user", "id"], BodyPathType::I64)];
    });
    let why = refusal(&with_list);
    assert!(why.contains("version 5 object lists 1 body paths"), "{why}");

    // A whole version 6 object under a version 5 trailer.
    let relabelled = reseal(&small(VERSION_6), |ftr, _| ftr.version = VERSION);
    let why = refusal(&relabelled);
    assert!(why.contains("version 5 object lists 1 body paths"), "{why}");
}

#[test]
fn unknown_origin_byte_is_rejected() {
    let v6 = small(VERSION_6);
    let dir = section(&v6, kind::FIELD_DIR);
    assert_eq!(
        &dir[..5],
        &[2, 0, 0, 0, 0],
        "two entries, an attribute first"
    );
    assert!(RlogReader::new(&with_field_dir(&v6, &dir), &RlogConfig::default()).is_ok());
    for origin in 2..=u8::MAX {
        let mut bad = dir.clone();
        bad[4] = origin;
        let why = refusal(&with_field_dir(&v6, &bad));
        assert_eq!(why, format!("field_dir bad origin {origin}"));
    }
}

#[test]
fn a_body_path_entry_that_is_no_body_path_is_rejected() {
    let v6 = small(VERSION_6);
    let entries = field_dir(&v6).all_entries().to_vec();
    let refused = |edit: &dyn Fn(&mut Vec<FieldEntry>)| {
        let mut entries = entries.clone();
        edit(&mut entries);
        // `encode` writes entries as given, so a directory `decode` refuses can
        // be built from them.
        refusal(&with_field_dir(
            &v6,
            &FieldDir::new(entries).encode(VERSION_6),
        ))
    };
    for name in [
        "", "user.id", "4:user2:", "0:", "4:user0:", "04:user", "9:user",
    ] {
        let why = refused(&|e| e[1].name = name.into());
        assert!(why.contains("body path"), "{name:?}: {why}");
    }
    for ty in [FieldType::F64, FieldType::Bytes] {
        let why = refused(&|e| e[1].ty = ty);
        assert!(why.contains("has type"), "{ty:?}: {why}");
    }
    let why = refused(&|e| {
        let mut second = e[1].clone();
        second.name = encode_body_path(&["a"]);
        second.column_id += 1;
        e.push(second);
    });
    assert_eq!(why, "field_dir not ascending");
}

#[test]
fn body_paths_entry_without_a_column_and_column_without_an_entry_are_rejected() {
    let v6 = small(VERSION_6);
    let with_list = |list: Vec<BodyPath>| reseal(&v6, |ftr, _| ftr.body_paths = list);
    let id = || listed(&["user", "id"], BodyPathType::I64);
    assert!(RlogReader::new(&with_list(vec![id()]), &RlogConfig::default()).is_ok());

    let why = refusal(&with_list(vec![
        id(),
        listed(&["user", "name"], BodyPathType::Str),
    ]));
    assert!(why.contains("listed but has no column"), "{why}");
    // The type is part of what names a column, and an attribute is not one.
    let why = refusal(&with_list(vec![listed(&["user", "id"], BodyPathType::Str)]));
    assert!(why.contains("listed but has no column"), "{why}");
    let why = refusal(&with_list(vec![id(), listed(&["k"], BodyPathType::Str)]));
    assert!(why.contains("listed but has no column"), "{why}");

    let why = refusal(&with_list(Vec::new()));
    assert_eq!(why, "1 body path columns but 0 listed body paths");

    let why = refusal(&with_list(vec![id(), id()]));
    assert!(why.contains("twice"), "{why}");
    let why = refusal(&with_list(vec![listed(&[], BodyPathType::I64)]));
    assert!(why.contains("empty"), "{why}");
    let why = refusal(&with_list(vec![listed(&["user", ""], BodyPathType::I64)]));
    assert!(why.contains("empty"), "{why}");
}

#[test]
fn a_path_no_record_has_is_listed_and_reads_null() {
    let records = bodies(&[r#"{"a":1}"#, "text", r#"{"a":2}"#]);
    let paths = [
        column(&["nobody"], BodyPathType::Str),
        column(&["a"], BodyPathType::I64),
        column(&["a"], BodyPathType::Bool),
    ];
    for shape in SHAPES {
        let object = write(shape, VERSION_6, &paths, &records);
        assert_eq!(
            open(&object).unwrap().body_paths,
            vec![
                listed(&["nobody"], BodyPathType::Str),
                listed(&["a"], BodyPathType::I64),
                listed(&["a"], BodyPathType::Bool),
            ],
            "{shape:?}"
        );
        assert_eq!(
            body_values(&object, &["nobody"], BodyPathType::Str),
            vec![None; 3],
            "{shape:?}"
        );
        assert_eq!(
            body_values(&object, &["a"], BodyPathType::Bool),
            vec![None; 3],
            "{shape:?}"
        );
        let dir = field_dir(&object);
        let entry = dir
            .body_path_column(&["nobody"], BodyPathType::Str)
            .expect("a column");
        assert_eq!((entry.present_blocks, entry.null_count), (0, 3));
    }
}

#[test]
fn a_path_over_the_column_cap_is_left_out_of_body_paths() {
    let records = vec![rec(
        0,
        r#"{"a":1,"b":2,"c":3}"#,
        vec![("k".into(), AttrValue::Str("v".into()))],
    )];
    let paths = [
        column(&["a"], BodyPathType::I64),
        column(&["b"], BodyPathType::I64),
        column(&["c"], BodyPathType::I64),
    ];
    let cfg = RlogConfig {
        max_dynamic_columns: 2,
        ..RlogConfig::default()
    };
    for shape in SHAPES {
        let (object, stats) = write_with(shape, VERSION_6, cfg, &paths, &records);
        assert_eq!(
            open(&object).unwrap().body_paths,
            vec![
                listed(&["a"], BodyPathType::I64),
                listed(&["b"], BodyPathType::I64)
            ],
            "{shape:?}"
        );
        assert_eq!(stats.body_paths_over_cap, 1, "{shape:?}");
        assert_eq!(field_dir(&object).len(), 2, "{shape:?}");
        // The attribute found no column left and is kept in `attrs_raw`.
        assert_eq!(scan(&object, &Predicate::And(vec![])), records, "{shape:?}");
    }
}

#[test]
fn a_version_5_write_is_the_same_with_and_without_declared_paths() {
    let mut records = bodies(&[r#"{"user":{"id":7}}"#, "text", r#"{"user":{"id":"x"}}"#]);
    records[0].attrs = vec![("user.id".into(), AttrValue::Str("a".into()))];
    let mut indexed = column(&["user", "id"], BodyPathType::Str);
    indexed.postings = true;
    indexed.key_index = true;
    let paths = [indexed, column(&["user", "id"], BodyPathType::I64)];
    for shape in SHAPES {
        let plain = write(shape, VERSION, &[], &records);
        assert_eq!(open(&plain).unwrap().version, VERSION);
        assert_eq!(write(shape, VERSION, &paths, &records), plain, "{shape:?}");
    }
}

#[test]
fn body_path_columns_are_indexed_as_declared() {
    // Two records a block.
    let texts: Vec<String> = (0..8)
        .map(|n| format!(r#"{{"id":{},"name":"n{}"}}"#, n / 2, n / 2))
        .collect();
    let records = bodies(&texts.iter().map(String::as_str).collect::<Vec<_>>());
    let cfg = RlogConfig {
        block_target_records: 2,
        ..RlogConfig::default()
    };
    let mut id = column(&["id"], BodyPathType::I64);
    id.postings = true;
    id.key_index = true;
    let mut name = column(&["name"], BodyPathType::Str);
    name.postings = true;
    name.key_index = true;
    let plain = column(&["name", "x"], BodyPathType::Str);
    for shape in SHAPES {
        let nothing_declared = BloomScope::Undeclared {
            declared: Default::default(),
        };
        for scope in [BloomScope::All, BloomScope::Text, nothing_declared] {
            let mut w = writer(cfg, VERSION_6, &[id.clone(), name.clone(), plain.clone()])
                .with_bloom_scope(scope.clone());
            push(&mut w, shape, &records);
            let object = w.finish().expect("finish");
            let ftr = open(&object).expect("open");
            assert_eq!(ftr.block_count, 4);

            let postings = section(&object, kind::POSTINGS);
            let postings = PostingsSection::parse(&postings).expect("POSTINGS");
            let probe = |column_id, v: ColumnValue| postings.probe(column_id, &term_key(&v));
            assert_eq!(probe(10, ColumnValue::I64(2)).unwrap(), Some(vec![2]));
            assert_eq!(
                probe(11, ColumnValue::Str(b"n3".to_vec())).unwrap(),
                Some(vec![3])
            );
            assert_eq!(
                probe(11, ColumnValue::Str(b"n4".to_vec())).unwrap(),
                Some(vec![])
            );
            assert_eq!(probe(12, ColumnValue::Str(b"n3".to_vec())).unwrap(), None);

            let read = |r: std::ops::Range<u64>| {
                Ok::<_, LogSegError>(object[r.start as usize..r.end as usize].to_vec())
            };
            let id_key = format!("{BODY_COLUMN_PREFIX}{}", encode_body_path(&["id"]));
            let name_key = format!("{BODY_COLUMN_PREFIX}{}", encode_body_path(&["name"]));
            assert_eq!(
                key_index_fields(&ftr, read).expect("KEY_IDX"),
                vec![
                    (id_key.clone(), KeyType::I64),
                    (name_key.clone(), KeyType::Str)
                ]
            );
            assert_eq!(
                probe_ranged(&ftr, &id_key, KeyType::I64, &key8_i64(1), read).unwrap(),
                Some(vec![1])
            );
            assert_eq!(
                probe_ranged(&ftr, &name_key, KeyType::Str, &key8_str("n2"), read).unwrap(),
                Some(vec![2])
            );

            let skip = SkipIndex::decode(&section(&object, kind::SKIP_IDX), u64::MAX).unwrap();
            for (block, entry) in skip.l0.iter().enumerate() {
                let stats: Vec<(u32, u64, u64, u32)> = entry
                    .stats
                    .iter()
                    .filter(|s| s.column_id >= FIRST_DYNAMIC_COL)
                    .map(|s| (s.column_id, s.min_bits, s.max_bits, s.null_count))
                    .collect();
                assert_eq!(stats, [(10, block as u64, block as u64, 0)]);
            }

            let dir = field_dir(&object);
            let bloom = section(&object, kind::BLOOM);
            let bloom = RlogBloomSection::parse(&bloom, &dir).expect("BLOOM");
            assert_eq!(bloom.covers(11), scope == BloomScope::All);
            assert!(!bloom.covers(10), "BLOOM covers string columns only");
        }
    }
}

/// An attribute key field whose name a body path's could be is left out of a
/// KEY_IDX that has both, so a probe by that name finds body values only.
#[test]
fn an_attribute_under_the_reserved_prefix_gets_no_key_index_in_version_6() {
    let reserved = format!("{BODY_COLUMN_PREFIX}{}", encode_body_path(&["id"]));
    let records = vec![rec(
        0,
        r#"{"id":"body"}"#,
        vec![
            (reserved.clone(), AttrValue::Str("attribute".into())),
            ("k".into(), AttrValue::Str("v".into())),
        ],
    )];
    let mut id = column(&["id"], BodyPathType::Str);
    id.key_index = true;
    let attribute_fields = vec![
        (reserved.clone(), KeyType::Str),
        ("k".to_string(), KeyType::Str),
    ];
    for shape in SHAPES {
        for (version, value, absent) in [
            (VERSION, "attribute", "body"),
            (VERSION_6, "body", "attribute"),
        ] {
            let mut w = writer(RlogConfig::default(), version, std::slice::from_ref(&id))
                .with_key_index_fields(attribute_fields.clone());
            push(&mut w, shape, &records);
            let object = w.finish().expect("finish");
            let ftr = open(&object).expect("open");
            let read = |r: std::ops::Range<u64>| {
                Ok::<_, LogSegError>(object[r.start as usize..r.end as usize].to_vec())
            };
            let probe = |v: &str| {
                probe_ranged(&ftr, &reserved, KeyType::Str, &key8_str(v), read).expect("probe")
            };
            assert_eq!(probe(value), Some(vec![0]), "{shape:?} {version}");
            assert_eq!(probe(absent), Some(vec![]), "{shape:?} {version}");
            assert_eq!(
                probe_ranged(&ftr, "k", KeyType::Str, &key8_str("v"), read).unwrap(),
                Some(vec![0])
            );
        }
    }
}

#[test]
fn a_writer_refuses_paths_that_name_no_column() {
    let refused = |paths: Vec<BodyPathColumn>| {
        for shape in SHAPES {
            let mut w = writer(RlogConfig::default(), VERSION_6, &paths);
            push(&mut w, shape, &bodies(&["{}"]));
            match w.finish() {
                Err(LogSegError::LimitExceeded(_)) => {}
                other => panic!("{paths:?} as {shape:?}: {:?}", other.map(|o| o.len())),
            }
        }
    };
    refused(vec![column(&[], BodyPathType::Str)]);
    refused(vec![column(&["a", ""], BodyPathType::Str)]);
    refused(vec![column(&["a"], BodyPathType::Str); 2]);
    let mut keyed_bool = column(&["a"], BodyPathType::Bool);
    keyed_bool.key_index = true;
    refused(vec![keyed_bool]);
    // KEY_IDX tells its fields apart by name alone.
    let keyed = |ty| BodyPathColumn {
        key_index: true,
        ..column(&["a"], ty)
    };
    refused(vec![keyed(BodyPathType::Str), keyed(BodyPathType::I64)]);
}

/// A body: JSON that has the declared paths often, or text that does not parse.
fn arb_body() -> impl Strategy<Value = String> {
    let leaf = prop_oneof![
        any::<i64>().prop_map(|v| v.to_string()),
        "[a-z\u{e9}]{0,4}".prop_map(|v| format!("\"{v}\"")),
        any::<bool>().prop_map(|v| v.to_string()),
        Just("null".to_string()),
        Just("1.5".to_string()),
        Just(r#""\u00e9\n""#.to_string()),
    ];
    let object = proptest::collection::vec(("[ab]", leaf), 0..4).prop_map(|members| {
        let members: Vec<String> = members
            .into_iter()
            .map(|(k, v)| format!("\"{k}\":{v}"))
            .collect();
        format!("{{{}}}", members.join(","))
    });
    prop_oneof![
        6 => (object.clone(), object.clone()).prop_map(|(a, b)| {
            format!("{{\"a\":{a},\"b\":{b},\"c\":true}}")
        }),
        2 => object,
        1 => (0..20usize, Just(r#"{"a":{"b":"cut off"}}"#))
            .prop_map(|(n, t)| t[..n].to_string()),
        1 => "[a-z ]{0,8}",
    ]
}

fn arb_records() -> impl Strategy<Value = Vec<LogRecord>> {
    let attrs = (
        any::<bool>(),
        proptest::collection::vec(("[ab]", any::<i64>().prop_map(AttrValue::I64)), 0..2),
    );
    (
        proptest::collection::vec((arb_body(), attrs), 1..40),
        any::<bool>(),
    )
        .prop_map(|(rows, shared)| {
            rows.into_iter()
                .enumerate()
                .map(|(n, (body, (own, mut attrs)))| {
                    let region = if shared || own { "eu" } else { "us" };
                    attrs.push(("region".to_string(), AttrValue::Str(region.into())));
                    rec(n, &body, attrs)
                })
                .collect()
        })
}

fn arb_paths() -> impl Strategy<Value = Vec<BodyPathColumn>> {
    let all: Vec<BodyPathColumn> = [
        &["a"] as &[&str],
        &["b"],
        &["c"],
        &["a", "a"],
        &["a", "b"],
        &["b", "a"],
    ]
    .iter()
    .flat_map(|keys| {
        [BodyPathType::Str, BodyPathType::I64, BodyPathType::Bool]
            .into_iter()
            .map(|ty| column(keys, ty))
    })
    .collect();
    let len = all.len();
    (
        proptest::sample::subsequence(all, 0..=len).prop_shuffle(),
        any::<u32>(),
    )
        .prop_map(|(mut paths, bits)| {
            let mut keyed = std::collections::BTreeSet::new();
            for (n, p) in paths.iter_mut().enumerate() {
                p.postings = bits >> (n % 32) & 1 == 1;
                p.key_index = p.ty != BodyPathType::Bool
                    && bits >> ((n + 7) % 32) & 1 == 1
                    && keyed.insert(p.path.clone());
            }
            paths
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Rows, cells and runs of the same records are one object, byte for byte.
    #[test]
    fn the_three_input_shapes_write_the_same_bytes(
        records in arb_records(),
        paths in arb_paths(),
        cap in prop_oneof![Just(1000usize), 0..12usize],
        block_target_records in 1..40usize,
        version in prop_oneof![Just(VERSION), Just(VERSION_6)],
    ) {
        let cfg = RlogConfig {
            max_dynamic_columns: cap,
            block_target_records,
            ..RlogConfig::default()
        };
        let (rows, stats) = write_with(Shape::Rows, version, cfg, &paths, &records);
        for shape in [Shape::Columnar, Shape::Runs] {
            let (other, other_stats) = write_with(shape, version, cfg, &paths, &records);
            prop_assert!(rows == other, "{shape:?} differs from rows");
            prop_assert_eq!(stats.bodies_unparsed, other_stats.bodies_unparsed);
            prop_assert_eq!(stats.body_paths_over_cap, other_stats.body_paths_over_cap);
        }
    }
}

/// One way to damage a run of bytes. Positions are taken modulo its length.
#[derive(Clone, Debug)]
enum Damage {
    Truncate(usize),
    Flip(usize, u8),
    Insert(usize, u8),
    Remove(usize),
    Append(Vec<u8>),
}

fn arb_damage() -> impl Strategy<Value = Damage> {
    prop_oneof![
        any::<usize>().prop_map(Damage::Truncate),
        (any::<usize>(), 1..=u8::MAX).prop_map(|(at, x)| Damage::Flip(at, x)),
        (any::<usize>(), any::<u8>()).prop_map(|(at, v)| Damage::Insert(at, v)),
        any::<usize>().prop_map(Damage::Remove),
        proptest::collection::vec(any::<u8>(), 1..12).prop_map(Damage::Append),
    ]
}

fn damage(bytes: &[u8], how: &Damage) -> Vec<u8> {
    let mut out = bytes.to_vec();
    let at = |n: &usize| n % bytes.len();
    match how {
        Damage::Truncate(n) => out.truncate(at(n)),
        Damage::Flip(n, x) => out[at(n)] ^= x,
        Damage::Insert(n, v) => out.insert(at(n), *v),
        Damage::Remove(n) => {
            out.remove(at(n));
        }
        Damage::Append(tail) => out.extend_from_slice(tail),
    }
    out
}

/// `object` with `footer` as its footer bytes, under a trailer whose length and
/// checksum match them.
fn with_footer_bytes(object: &[u8], footer: &[u8]) -> Vec<u8> {
    let range = footer_range(object);
    let version = open(object).expect("open").version;
    let mut out = object[..range.start].to_vec();
    out.extend_from_slice(footer);
    let len = (footer.len() as u32).to_le_bytes();
    let mut tail = version.to_le_bytes().to_vec();
    tail.extend_from_slice(&[SIGNAL_LOGS, RESERVED]);
    tail.extend_from_slice(&MAGIC);
    let mut crc = crc32c::crc32c(footer);
    crc = crc32c::crc32c_append(crc, &len);
    crc = crc32c::crc32c_append(crc, &tail);
    out.extend_from_slice(&len);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&tail);
    out
}

/// What an object that opened may claim about its body paths, whatever was done
/// to it: the list and the columns are the same set, under the version's rules.
fn assert_consistent(object: &[u8]) -> Result<(), TestCaseError> {
    let cfg = RlogConfig::default();
    let Ok(reader) = RlogReader::new(object, &cfg) else {
        return Ok(());
    };
    let ftr = open(object).expect("the reader opened it");
    let dir = field_dir(object);
    let mut listed: Vec<(String, u8)> = reader
        .body_paths()
        .iter()
        .map(|p| (encode_body_path(&p.path), p.ty.field_type().to_u8()))
        .collect();
    listed.sort();
    let columns: Vec<(String, u8)> = dir
        .body_path_entries()
        .iter()
        .map(|e| (e.name.clone(), e.ty.to_u8()))
        .collect();
    prop_assert_eq!(&listed, &columns);
    prop_assert!(ftr.version >= VERSION_6 || columns.is_empty());
    // A scan of it fails or answers; it does not panic.
    let _ = reader.scan(&Predicate::And(vec![]));
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    /// Damage under the original checksums is refused, and so is a cut object.
    /// Damage under matching checksums is refused with a typed error, or leaves
    /// an object whose BODY_PATHS and body-path columns still agree.
    #[test]
    fn a_damaged_field_dir_or_body_paths_is_a_typed_error(
        version in prop_oneof![Just(VERSION), Just(VERSION_6)],
        paths in arb_paths(),
        records in arb_records(),
        how in arb_damage(),
        cut in any::<usize>(),
    ) {
        let object = write(Shape::Rows, version, &paths, &records);
        prop_assert!(RlogReader::new(&object, &RlogConfig::default()).is_ok());
        let is_refused = |o: &[u8]| RlogReader::new(o, &RlogConfig::default()).is_err();

        let dir = section(&object, kind::FIELD_DIR);
        let damaged = damage(&dir, &how);
        if damaged != dir {
            let stale = reseal(&object, |ftr, out| {
                set_field_dir(ftr, out, &damaged);
                let desc = ftr.sections.iter_mut().find(|d| d.kind == kind::FIELD_DIR).unwrap();
                desc.crc32c = crc32c::crc32c(&dir);
            });
            prop_assert!(is_refused(&stale), "a stale FIELD_DIR checksum passed");
            assert_consistent(&with_field_dir(&object, &damaged))?;
        }

        let range = footer_range(&object);
        let footer = object[range.clone()].to_vec();
        let damaged = damage(&footer, &how);
        if damaged != footer {
            let mut stale = object[..range.start].to_vec();
            stale.extend_from_slice(&damaged);
            let mut trailer = object[range.end..].to_vec();
            trailer[..4].copy_from_slice(&(damaged.len() as u32).to_le_bytes());
            stale.extend_from_slice(&trailer);
            prop_assert!(is_refused(&stale), "a stale footer checksum passed");
            assert_consistent(&with_footer_bytes(&object, &damaged))?;
        }

        prop_assert!(is_refused(&object[..cut % object.len()]));
    }
}

/// A selection naming a path with its body as the other source reads the
/// body of an object that has no column of the path and type, and of no other
/// object. The view says which of the two a block holds.
#[test]
fn a_path_or_body_selection_is_decided_by_the_object_and_the_type() {
    const I64: BodyPathType = BodyPathType::I64;
    let records: Vec<LogRecord> = [r#"{"n":1}"#, "text"]
        .iter()
        .enumerate()
        .map(|(i, body)| rec(i, body, vec![("n".into(), AttrValue::I64(9))]))
        .collect();
    let n_i64 = [column(&["n"], BodyPathType::I64)];
    let n_str = [column(&["n"], BodyPathType::Str)];
    let or_body = ColumnSelection::fixed_only().with_body_path_or_body(path(&["n"]), I64);
    let path_only = ColumnSelection::fixed_only().with_body_path(path(&["n"]), I64);
    let keys = &["n"];
    for (name, version, paths, has_column) in [
        ("version 5", 5, &[][..], false),
        ("version 6 without the path", VERSION_6, &[], false),
        ("the path at another type", VERSION_6, &n_str, false),
        ("the path", VERSION_6, &n_i64, true),
    ] {
        let object = write(Shape::Rows, version, paths, &records);
        let dir = field_dir(&object);
        let column = dir.body_path_column(keys, I64).map(|e| e.column_id);
        assert_eq!(column.is_some(), has_column, "{name}");
        let base = HashSet::from([COL_TS, COL_STREAM_REF]);
        let with = |id: u32| {
            let mut ids = base.clone();
            ids.insert(id);
            Some(ids)
        };
        assert_eq!(
            or_body.resolve(&dir),
            with(column.unwrap_or(COL_BODY)),
            "{name}"
        );
        assert_eq!(
            path_only.resolve(&dir),
            column.map_or(Some(base.clone()), with),
            "{name}"
        );

        let source = |columns: &ColumnSelection| {
            let cfg = RlogConfig::default();
            let reader = RlogReader::new(&object, &cfg).expect("reader");
            let mut scan = reader
                .scan_blocks(&Predicate::And(vec![]), &[], columns)
                .expect("scan");
            let view = scan
                .next_block_columnar(&object)
                .expect("block")
                .expect("one block");
            view.body_path_source(keys, I64)
        };
        let is_column = |s: &BodyPathSource| matches!(s, BodyPathSource::Column(c) if Some(c.column_id) == column);
        for columns in [&or_body, &ColumnSelection::all()] {
            match source(columns) {
                BodyPathSource::Body => assert!(!has_column, "{name}"),
                s => assert!(has_column && is_column(&s), "{name}: {s:?}"),
            }
        }
        match source(&path_only) {
            BodyPathSource::NotSelected => assert!(!has_column, "{name}"),
            s => assert!(is_column(&s), "{name}: {s:?}"),
        }
        // `body` selected beside an extracted path that was not.
        let s = source(&ColumnSelection::fixed_only().with_body());
        assert_eq!(
            matches!(s, BodyPathSource::NotSelected),
            has_column,
            "{name}: {s:?}"
        );
    }
}

// --- predicate arms -----------------------------------------------------------

/// Two records a block.
fn two_a_block() -> RlogConfig {
    RlogConfig {
        block_target_records: 2,
        ..RlogConfig::default()
    }
}

/// Eight records in four blocks. Block `b` holds `{"k":b,"s":"v b"}` and a
/// record whose `k` and `s` have the other type. The attributes named `k`,
/// `s` and as the two paths are encoded hold values no body has.
fn typed_records() -> Vec<LogRecord> {
    (0..8)
        .map(|i| {
            let block = i / 2;
            let body = if i % 2 == 0 {
                format!(r#"{{"k":{block},"s":"v {block}"}}"#)
            } else {
                format!(r#"{{"k":"v {block}","s":{block}}}"#)
            };
            let names = ["k".to_string(), "s".to_string()]
                .into_iter()
                .chain([encode_body_path(&["k"]), encode_body_path(&["s"])])
                .chain([
                    format!("{BODY_COLUMN_PREFIX}{}", encode_body_path(&["k"])),
                    format!("{BODY_COLUMN_PREFIX}{}", encode_body_path(&["s"])),
                ]);
            let attrs = names
                .enumerate()
                .map(|(n, name)| {
                    let value = if n % 2 == 0 {
                        AttrValue::I64(900)
                    } else {
                        AttrValue::Str("attribute".into())
                    };
                    (name, value)
                })
                .collect();
            rec(i, &body, attrs)
        })
        .collect()
}

/// The object of [`typed_records`] with `paths` listed, every attribute and
/// path indexed.
fn typed_object(shape: Shape, version: u16, paths: &[(&str, BodyPathType)]) -> Vec<u8> {
    let paths: Vec<BodyPathColumn> = paths
        .iter()
        .map(|(key, ty)| BodyPathColumn {
            postings: true,
            ..column(&[*key], *ty)
        })
        .collect();
    let records = typed_records();
    let indexed = records[0].attrs.iter().map(|(n, _)| n.clone()).collect();
    let mut w = writer(two_a_block(), version, &paths).with_indexed_fields(indexed);
    push(&mut w, shape, &records);
    let object = w.finish().expect("finish");
    assert_eq!(open(&object).expect("open").block_count, 4);
    object
}

/// The blocks left after the skip index, POSTINGS and BLOOM, and the rows, of
/// a scan of `object` with `prune` as its prune arm.
fn pruned(object: &[u8], content: &Predicate, prune: &[Predicate]) -> ([u32; 3], Vec<i64>) {
    let cfg = two_a_block();
    let reader = RlogReader::new(object, &cfg).expect("reader");
    let (rows, stats) = reader.scan_pruned(content, prune).expect("scan");
    assert!(!stats.postings_degraded && !stats.bloom_degraded);
    (
        [
            stats.blocks_after_skip,
            stats.blocks_after_postings,
            stats.blocks_after_bloom,
        ],
        rows.iter().map(|r| r.ts_ns - T0).collect(),
    )
}

/// A prune arm on a body path reads the index entries of the column of its full
/// `(path, type)` pair, and nothing else: an object without the pair keeps every
/// block, whatever other type it lists the path at and whatever its attributes
/// are called.
#[test]
fn a_body_path_arm_prunes_only_the_object_that_lists_the_pair() {
    use BodyPathType::{I64, Str};
    let field = |key: &str| FieldSel::BodyPath(path(&[key]));
    let range = |min: i64, max: i64| Predicate::NumRange {
        field: field("k"),
        ty: FieldType::I64,
        min: Some(min as u64),
        max: Some(max as u64),
    };
    let not_eq = |value| Predicate::NumNotEq {
        field: field("k"),
        value,
    };
    let equals = |key: &str, value: &str| Predicate::Equals {
        field: field(key),
        value: AttrValue::Str(value.into()),
    };
    let all = |blocks: &[usize]| -> Vec<i64> {
        blocks
            .iter()
            .flat_map(|b| [2 * *b as i64, 2 * *b as i64 + 1])
            .collect()
    };
    let every = || ([4, 4, 4], all(&[0, 1, 2, 3]));
    // Each arm with what the object listing all four pairs answers.
    let cases = [
        (range(1, 2), ([2, 2, 2], all(&[1, 2]))),
        (range(2, 2), ([1, 1, 1], all(&[2]))),
        (range(900, 900), ([0, 0, 0], vec![])),
        (not_eq(3), ([3, 3, 3], all(&[0, 1, 2]))),
        (not_eq(900), every()),
        (equals("s", "v 1"), ([4, 1, 1], all(&[1]))),
        (equals("s", "attribute"), ([4, 0, 0], vec![])),
        // The path's i64 column beside the str one does not hide it.
        (equals("k", "v 3"), ([4, 1, 1], all(&[3]))),
    ];
    let content = Predicate::And(Vec::new());
    for shape in SHAPES {
        let listed = typed_object(
            shape,
            VERSION_6,
            &[("k", I64), ("k", Str), ("s", I64), ("s", Str)],
        );
        // `s` at i64 and `k` at neither: no arm above reads either column.
        let other_type = typed_object(shape, VERSION_6, &[("s", I64)]);
        let none = typed_object(shape, VERSION_6, &[]);
        let v5 = typed_object(shape, VERSION, &[]);
        for (arm, want) in &cases {
            let arm = std::slice::from_ref(arm);
            assert_eq!(pruned(&listed, &content, arm), *want, "{shape:?} {arm:?}");
            for object in [&other_type, &none, &v5] {
                assert_eq!(pruned(object, &content, arm), every(), "{shape:?} {arm:?}");
            }
        }
        // The path at str only: its i64 arms prune nothing and its str arm does.
        let str_only = typed_object(shape, VERSION_6, &[("k", Str)]);
        let arm = |p: Predicate| pruned(&str_only, &content, &[p]);
        assert_eq!(arm(range(1, 2)), every());
        assert_eq!(arm(not_eq(3)), every());
        assert_eq!(arm(equals("k", "v 3")), ([4, 1, 1], all(&[3])));

        // An attribute selector of any of the names reads the attribute.
        for name in [
            "k".to_string(),
            encode_body_path(&["k"]),
            format!("{BODY_COLUMN_PREFIX}{}", encode_body_path(&["k"])),
        ] {
            let attribute = |value: i64| Predicate::NumRange {
                field: FieldSel::Attr(name.clone()),
                ty: FieldType::I64,
                min: Some(value as u64),
                max: Some(value as u64),
            };
            for object in [&listed, &none, &v5] {
                assert_eq!(pruned(object, &content, &[attribute(900)]), every());
                assert_eq!(
                    pruned(object, &content, &[attribute(2)]),
                    ([0, 0, 0], vec![])
                );
            }
        }
    }
}

/// An exact arm on a body path keeps the same rows whether the object has the
/// column or the body text alone, under a selection that names neither, and
/// BLOOM prunes for it only where it covers the column.
#[test]
fn a_body_path_content_arm_keeps_the_same_rows_in_every_object() {
    let s = || FieldSel::BodyPath(path(&["s"]));
    let k = || FieldSel::BodyPath(path(&["k"]));
    let word = |w: &str| Predicate::HasWord {
        field: s(),
        word: w.into(),
    };
    let equals = |field, value| Predicate::Equals { field, value };
    let tree = WordTree::And(vec![
        WordTree::Leaf("v".into()),
        WordTree::Not(Box::new(WordTree::Leaf("1".into()))),
    ]);
    // The arm, its rows, and the blocks a BLOOM covering `s` leaves.
    let cases = [
        (word("v"), vec![0, 2, 4, 6], 4),
        (word("2"), vec![4], 1),
        (word("attribute"), vec![], 0),
        (
            Predicate::AnyHasWord {
                field: s(),
                words: vec!["1".into(), "3".into()],
            },
            vec![2, 6],
            2,
        ),
        (
            Predicate::HasWordTree { field: s(), tree },
            vec![0, 4, 6],
            4,
        ),
        (equals(s(), AttrValue::Str("v 3".into())), vec![6], 1),
        (equals(s(), AttrValue::Str("x".repeat(65))), vec![], 4),
        (equals(s(), AttrValue::I64(3)), vec![7], 4),
        (equals(k(), AttrValue::I64(3)), vec![6], 4),
        (equals(k(), AttrValue::I64(900)), vec![], 4),
        (equals(k(), AttrValue::Bool(true)), vec![], 4),
        (equals(k(), AttrValue::F64(3.0)), vec![], 4),
        (equals(k(), AttrValue::Bytes(vec![3])), vec![], 4),
    ];
    let cfg = two_a_block();
    let listed = [
        column(&["s"], BodyPathType::Str),
        column(&["k"], BodyPathType::I64),
    ];
    let wrong = [column(&["s"], BodyPathType::I64)];
    for (name, version, paths, scope, covered) in [
        ("listed", VERSION_6, &listed[..], BloomScope::All, true),
        ("no bloom", VERSION_6, &listed, BloomScope::Text, false),
        ("other type", VERSION_6, &wrong, BloomScope::All, false),
        ("no path", VERSION_6, &[], BloomScope::All, false),
        ("version 5", VERSION, &[], BloomScope::All, false),
    ] {
        let mut w = writer(cfg, version, paths).with_bloom_scope(scope);
        push(&mut w, Shape::Rows, &typed_records());
        let object = w.finish().expect("finish");
        let reader = RlogReader::new(&object, &cfg).expect("reader");
        for (arm, want, blocks) in &cases {
            let mut scan = reader
                .scan_blocks(arm, &[], &ColumnSelection::fixed_only())
                .expect("scan");
            let mut got = Vec::new();
            while let Some(rows) = scan.next_block(&object).expect("block") {
                got.extend(rows.iter().map(|r| r.ts_ns - T0));
            }
            assert_eq!(got, *want, "{name}: {arm:?}");
            let left = if covered { *blocks } else { 4 };
            assert_eq!(scan.stats().blocks_after_bloom, left, "{name}: {arm:?}");
        }
    }
}
