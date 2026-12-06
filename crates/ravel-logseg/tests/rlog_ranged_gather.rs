//! The columnar gather on the ranged block view (issue #4946, issue #3853
//! phase 4): [`StreamBlockRows::gather`] and [`RangedGatherer::gather`]
//! return a view's rows as a [`ColumnarLogBatch`] equal to
//! [`ColumnarLogBatch::from_records`] over the records the same view yields
//! through `rebuild_record`, apart from the dictionary shape; the result names
//! each row's block row and object-local stream ref; `overflow_rows` counts
//! exactly the rows holding a residual attribute with no column in the object;
//! the view's stream filter holds; and [`StreamBlockRows::stream_runs`] covers
//! the view's rows once, in order, in maximal runs.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parity.rs"]
mod parity;

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::time::Instant;

use parity::write_versions;
use proptest::prelude::*;
use ravel_logseg::field_dir::FieldDir;
use ravel_logseg::footer::{WriteVersion, kind, open};
use ravel_logseg::ranged::GatheredRows;
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, FieldType, LogRecord, LogStreamId, ObjectIdentity, PageChoice,
    RlogConfig, RlogRangeReader, RlogWriter, StreamBlockLoc, StreamBlockRows, read_section,
    stream_attrs_bytes,
};

const HOUR: i64 = 3_600_000_000_000;
const T0: i64 = 472_222 * HOUR;

fn sid(n: u32) -> LogStreamId {
    let mut a = [0u8; 16];
    a[..4].copy_from_slice(&n.to_be_bytes());
    // Ids not in first-seen order, so the batch's id-ordered streams differ
    // from the object's refs.
    a[15] = (n as u8).wrapping_mul(37);
    LogStreamId(a)
}

fn stream_blob(n: u32) -> Vec<u8> {
    stream_attrs_bytes(
        &[
            (
                "service.name".to_string(),
                AttrValue::Str(format!("svc-{n}")),
            ),
            ("host.id".to_string(), AttrValue::I64(i64::from(n % 7))),
        ],
        "scope",
        "1.0",
        &[],
    )
}

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0xC9; 16],
        shard: 9,
        writer_id: [0x9C; 16],
        writer_epoch: 4,
        writer_seq: 41,
    }
}

/// One writer setting: block target, group target, page choice, column cap.
type Shape = (usize, usize, PageChoice, usize);

fn shapes() -> Vec<Shape> {
    let full = RlogConfig::default().max_dynamic_columns;
    vec![
        (64, 2, PageChoice::Exhaustive, full),
        (97, 1, PageChoice::Estimated, full),
        (64, 3, PageChoice::Exhaustive, 4),
        (4096, 32, PageChoice::Estimated, full),
    ]
}

fn write_object(records: &[LogRecord], shape: Shape, version: WriteVersion) -> Vec<u8> {
    let (block_target, group_target, page_choice, max_columns) = shape;
    let cfg = RlogConfig {
        block_target_records: block_target,
        group_target_blocks: group_target,
        page_choice,
        max_dynamic_columns: max_columns,
        ..RlogConfig::default()
    };
    let mut w = RlogWriter::new(cfg, identity()).with_write_version(version);
    for r in records {
        w.push(r.clone()).expect("push");
    }
    w.finish().expect("finish")
}

fn range_reader(object: &[u8]) -> RlogRangeReader {
    let cfg = RlogConfig::default();
    let ftr = open(object).expect("open footer");
    let section = |k: u32| {
        read_section(object, ftr.section(k).expect("section present"), &cfg).expect("section")
    };
    let page_dir = ftr
        .section(kind::PAGE_DIR)
        .map(|d| read_section(object, d, &cfg).expect("PAGE_DIR"));
    RlogRangeReader::from_sections_with_page_dir(
        &ftr,
        &section(kind::STREAM_DIR),
        &section(kind::FIELD_DIR),
        &section(kind::SKIP_IDX),
        page_dir.as_deref(),
    )
    .expect("range reader")
}

/// The object's FIELD_DIR `(name, type)` pairs: the attributes that have a
/// column.
fn columned(object: &[u8]) -> HashSet<(String, u8)> {
    let ftr = open(object).expect("open footer");
    let bytes = read_section(
        object,
        ftr.section(kind::FIELD_DIR).expect("FIELD_DIR"),
        &RlogConfig::default(),
    )
    .expect("FIELD_DIR");
    FieldDir::decode(&bytes, u64::MAX)
        .expect("decode FIELD_DIR")
        .entries()
        .iter()
        .map(|e| (e.name.clone(), e.ty.to_u8()))
        .collect()
}

fn field_type(v: &AttrValue) -> FieldType {
    match v {
        AttrValue::Str(_) => FieldType::Str,
        AttrValue::I64(_) => FieldType::I64,
        AttrValue::F64(_) => FieldType::F64,
        AttrValue::Bool(_) => FieldType::Bool,
        AttrValue::Bytes(_) | AttrValue::List(_) | AttrValue::Map(_) => FieldType::Bytes,
    }
}

/// Whether `r` carries an attribute whose `(name, type)` has no column: the
/// oracle for `overflow_rows`, from the record and FIELD_DIR alone.
fn overflows(r: &LogRecord, columned: &HashSet<(String, u8)>) -> bool {
    r.attrs
        .iter()
        .any(|(k, v)| !columned.contains(&(k.clone(), field_type(v).to_u8())))
}

/// Every block of the object with the loc of its row group, keyed by block.
fn block_locs(reader: &RlogRangeReader) -> BTreeMap<usize, StreamBlockLoc> {
    let ids: Vec<LogStreamId> = reader
        .stream_dir()
        .entries()
        .iter()
        .map(|e| e.stream_id)
        .collect();
    let mut out = BTreeMap::new();
    for id in &ids {
        for loc in reader
            .stream_blocks(id)
            .expect("stream_blocks")
            .expect("stream present")
        {
            for &b in loc.block_indices() {
                out.entry(b).or_insert_with(|| loc.clone());
            }
        }
    }
    out
}

fn view<'r>(
    reader: &'r RlogRangeReader,
    object: &[u8],
    block: usize,
    loc: &StreamBlockLoc,
    wanted: impl Fn(u32) -> bool,
) -> StreamBlockRows<'r> {
    let bytes = &object[loc.start() as usize..loc.end() as usize];
    reader
        .block_rows_for_refs(loc, block, bytes, wanted)
        .expect("block rows")
}

fn plain(batch: &ColumnarLogBatch) -> ColumnarLogBatch {
    let mut b = batch.clone();
    b.dyn_col_dicts.clear();
    b
}

/// Every dictionary resolves each id to its cell's bytes, holds no entry
/// twice and no entry no id references.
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

/// What one checked object contributed, so a test can assert its fixture
/// exercised each path.
#[derive(Default)]
struct Seen {
    blocks: usize,
    runs: usize,
    multi_stream_blocks: usize,
    dict_columns: usize,
    /// Window gathers of a dictionary column whose block holds more than
    /// four distinct values per window row, the calls that map dictionary
    /// entries sparsely.
    sparse_dict_calls: usize,
    residual_rows: usize,
    overflow_rows: usize,
}

/// Asserts `got`, the gather of view rows `range`, against the records the
/// view rebuilt and the view itself.
fn assert_gather(
    got: &GatheredRows,
    range: &Range<usize>,
    rebuilt: &[LogRecord],
    block_rows: &[u32],
    refs: &[u32],
    columned: &HashSet<(String, u8)>,
    what: &str,
) -> Result<(), TestCaseError> {
    assert_dicts_sound(&got.batch);
    let expected = ColumnarLogBatch::from_records(&rebuilt[range.clone()]);
    prop_assert_eq!(plain(&got.batch), expected, "{}: rows {:?}", what, range);
    prop_assert_eq!(&got.block_rows[..], &block_rows[range.clone()], "{}", what);
    for (i, r) in rebuilt[range.clone()].iter().enumerate() {
        prop_assert_eq!(got.batch.ts_ns[i], r.ts_ns, "{}: ts of row {}", what, i);
        prop_assert_eq!(got.stream_ref(i), Some(refs[range.start + i]), "{}", what);
        let local = got.batch.stream_refs[i] as usize;
        prop_assert_eq!(got.batch.stream_ids[local], r.stream_id, "{}", what);
    }
    prop_assert_eq!(got.batch_stream_refs.len(), got.batch.stream_ids.len());
    let oracle = rebuilt[range.clone()]
        .iter()
        .filter(|r| overflows(r, columned))
        .count();
    prop_assert_eq!(
        got.overflow_rows,
        oracle,
        "{}: overflow rows {:?}",
        what,
        range
    );
    prop_assert_eq!(got.has_overflow(), oracle > 0, "{}", what);
    Ok(())
}

/// For every block of `object`: the gather of the whole view and of every
/// stream run and of every one- and three-row window equals the rebuilt records,
/// through one gatherer per block, and the convenience `gather` agrees with it.
fn check_object(object: &[u8], what: &str) -> Result<Seen, TestCaseError> {
    let reader = range_reader(object);
    let columned = columned(object);
    let mut seen = Seen::default();
    for (b, loc) in block_locs(&reader) {
        let mut v = view(&reader, object, b, &loc, |_| true);
        let n = v.row_count();
        let block_rows = v.block_rows().to_vec();
        let refs: Vec<u32> = (0..n).map(|i| v.row_stream_ref(i).expect("ref")).collect();
        let runs: Vec<(u32, Range<usize>)> = v.stream_runs().collect();
        let windows: Vec<Range<usize>> = [1, 3]
            .into_iter()
            .flat_map(|len| (0..=n.saturating_sub(len)).map(move |i| i..(i + len).min(n)))
            .collect();
        let (whole, per_run, per_window, convenience) = {
            let g = v.gatherer();
            let whole = g.gather(0..n).expect("gather whole");
            let per_run: Vec<GatheredRows> = runs
                .iter()
                .map(|(_, r)| g.gather(r.clone()).expect("gather run"))
                .collect();
            let per_window: Vec<GatheredRows> = windows
                .iter()
                .map(|r| g.gather(r.clone()).expect("gather window"))
                .collect();
            let convenience = v.gather(0..n).expect("gather");
            (whole, per_run, per_window, convenience)
        };
        let rebuilt: Vec<LogRecord> = v.by_ref().collect::<Result<_, _>>().expect("rebuild");
        prop_assert_eq!(rebuilt.len(), n);
        let label = format!("{what}, block {b}");
        assert_gather(
            &whole,
            &(0..n),
            &rebuilt,
            &block_rows,
            &refs,
            &columned,
            &label,
        )?;
        prop_assert_eq!(&convenience, &whole, "{}", label);
        for ((_, r), got) in runs.iter().zip(&per_run) {
            assert_gather(got, r, &rebuilt, &block_rows, &refs, &columned, &label)?;
            prop_assert_eq!(got.batch_stream_refs.len(), 1, "a run is one stream");
        }
        for (r, got) in windows.iter().zip(&per_window) {
            assert_gather(got, r, &rebuilt, &block_rows, &refs, &columned, &label)?;
        }
        seen.blocks += 1;
        seen.runs += runs.len();
        seen.multi_stream_blocks += usize::from(runs.len() > 1);
        seen.dict_columns += whole.batch.dyn_col_dicts.iter().flatten().count();
        let whole_distinct = |name: &str| {
            whole
                .batch
                .dyn_columns
                .iter()
                .zip(&whole.batch.dyn_col_dicts)
                .find(|(c, _)| c.name == name)
                .and_then(|(_, d)| d.as_ref())
                .map_or(0, |d| d.distinct.len())
        };
        seen.sparse_dict_calls += per_window
            .iter()
            .filter(|got| {
                got.batch
                    .dyn_columns
                    .iter()
                    .zip(&got.batch.dyn_col_dicts)
                    .any(|(c, d)| d.is_some() && whole_distinct(&c.name) > 4 * got.batch.num_rows)
            })
            .count();
        seen.residual_rows += whole
            .batch
            .residual_attrs
            .iter()
            .filter(|r| !r.is_empty())
            .count();
        seen.overflow_rows += whole.overflow_rows;
    }
    Ok(seen)
}

/// Records over `streams` streams, interleaved, with every attribute shape the
/// gather routes: a low-cardinality string (dictionary pages), a
/// high-cardinality string (plain pages), an i64, an f64 (with -0.0 and a NaN
/// payload), a bool, bytes, a nested map holding a list, a name whose type
/// changes by row, absent attributes, a within-record duplicate of a columned
/// name, and rare names sorted last, so a low column cap leaves them in
/// `attrs_raw`.
fn corpus(n: usize, streams: u32, seed: u64) -> Vec<LogRecord> {
    let mut x: u64 = seed | 1;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    (0..n)
        .map(|i| {
            let r = next();
            let s = (r % u64::from(streams)) as u32;
            let ts = T0 + ((r >> 8) % (3 * HOUR as u64)) as i64;
            let mut attrs = vec![(
                "c.host".to_string(),
                AttrValue::Str(format!("host-{}", (r >> 50) % 24)),
            )];
            if r & (1 << 30) != 0 {
                attrs.push((
                    "a.region".to_string(),
                    AttrValue::Str(["eu", "us", "ap"][((r >> 31) % 3) as usize].to_string()),
                ));
            }
            if r & (1 << 33) != 0 {
                attrs.push(("b.req".to_string(), AttrValue::Str(format!("req-{r:x}"))));
            }
            if r & (1 << 34) != 0 {
                attrs.push(("code".to_string(), AttrValue::I64(((r >> 35) % 9) as i64)));
            }
            if r & (1 << 38) != 0 {
                attrs.push((
                    "ratio".to_string(),
                    AttrValue::F64(match (r >> 39) % 4 {
                        0 => -0.0,
                        1 => f64::from_bits(f64::NAN.to_bits() | 0x5),
                        k => k as f64 / 4.0,
                    }),
                ));
            }
            if r & (1 << 41) != 0 {
                attrs.push(("ok".to_string(), AttrValue::Bool(r & (1 << 42) != 0)));
            }
            if r & (1 << 43) != 0 {
                attrs.push((
                    "blob".to_string(),
                    AttrValue::Bytes(vec![(r >> 44) as u8 % 3, 0xFF]),
                ));
            }
            if r & (1 << 46) != 0 {
                attrs.push((
                    "nested".to_string(),
                    AttrValue::Map(vec![
                        ("k".to_string(), AttrValue::I64(i as i64 % 3)),
                        (
                            "l".to_string(),
                            AttrValue::List(vec![
                                AttrValue::Str("t".into()),
                                AttrValue::Bool(true),
                            ]),
                        ),
                    ]),
                ));
            }
            if r & (1 << 48) != 0 {
                attrs.push((
                    "mixed".to_string(),
                    match (r >> 49) % 3 {
                        0 => AttrValue::Str(format!("m{}", (r >> 51) % 3)),
                        1 => AttrValue::I64(((r >> 51) % 5) as i64),
                        _ => AttrValue::Bool(r & (1 << 51) != 0),
                    },
                ));
            }
            if r % 23 == 0 {
                attrs.push((
                    format!("zz.rare{}", (r >> 53) % 4),
                    AttrValue::Str("rare".to_string()),
                ));
            }
            if i % 29 == 0 {
                attrs.push(("a.region".to_string(), AttrValue::Str("dup".to_string())));
            }
            LogRecord {
                stream_id: sid(s),
                stream_attrs: stream_blob(s),
                ts_ns: ts,
                observed_ts_ns: ts + 1,
                severity_num: (s % 4) as u8 * 4 + 1,
                severity_text: ["INFO", "WARN", ""][(s % 3) as usize].to_string(),
                body: format!("line {} of {}", i % 13, s),
                trace_id: (r & (1 << 55) != 0).then(|| {
                    let mut t = [0u8; 16];
                    t[..8].copy_from_slice(&ts.to_be_bytes());
                    t
                }),
                span_id: (r & (1 << 56) != 0).then(|| r.to_le_bytes()),
                flags: s,
                attrs,
            }
        })
        .collect()
}

#[test]
fn ranged_gather_equals_from_records_of_rebuilt_rows() {
    let records = corpus(700, 9, 0xD1B5_4A32_D192_ED03);
    let mut total = Seen::default();
    let mut objects = 0;
    for version in write_versions() {
        for shape in shapes() {
            let object = write_object(&records, shape, version);
            let what = format!("version {}, shape {shape:?}", version.number());
            let seen = check_object(&object, &what).expect("gather equality");
            assert!(seen.blocks > 1 || shape.0 >= records.len(), "{what}");
            if shape.3 < RlogConfig::default().max_dynamic_columns {
                assert!(seen.overflow_rows > 0, "{what}: the cap left no overflow");
            } else {
                assert_eq!(
                    seen.overflow_rows, 0,
                    "{what}: overflow with no cap pressure"
                );
            }
            total.blocks += seen.blocks;
            total.runs += seen.runs;
            total.multi_stream_blocks += seen.multi_stream_blocks;
            total.dict_columns += seen.dict_columns;
            total.sparse_dict_calls += seen.sparse_dict_calls;
            total.residual_rows += seen.residual_rows;
            objects += 1;
        }
    }
    assert_eq!(objects, write_versions().len() * shapes().len());
    assert!(
        total.multi_stream_blocks > 0,
        "no block interleaved streams"
    );
    assert!(total.runs > total.blocks, "no block held more than one run");
    assert!(
        total.dict_columns > 0,
        "no gathered column was dictionary-shaped"
    );
    assert!(
        total.sparse_dict_calls > 0,
        "no window gathered from a dictionary much larger than itself"
    );
    assert!(total.residual_rows > 0, "no gathered row had a residual");
}

#[test]
fn ranged_gather_honours_the_row_filter() {
    let records = corpus(500, 9, 0x9E37_79B9_7F4A_7C15);
    let object = write_object(
        &records,
        (64, 2, PageChoice::Exhaustive, 1000),
        WriteVersion::CURRENT,
    );
    let reader = range_reader(&object);
    let columned = columned(&object);
    let wanted = |r: u32| r % 3 != 1;
    let mut excluded = 0usize;
    for (b, loc) in block_locs(&reader) {
        let all = view(&reader, &object, b, &loc, |_| true);
        let expected_rows: Vec<u32> = (0..all.row_count())
            .filter(|&i| wanted(all.row_stream_ref(i).expect("ref")))
            .map(|i| all.block_rows()[i])
            .collect();
        excluded += all.row_count() - expected_rows.len();

        let mut v = view(&reader, &object, b, &loc, wanted);
        let n = v.row_count();
        assert_eq!(v.block_rows(), expected_rows.as_slice(), "block {b}");
        let refs: Vec<u32> = (0..n).map(|i| v.row_stream_ref(i).expect("ref")).collect();
        let got = v.gather(0..n).expect("gather");
        let per_run: Vec<(Range<usize>, GatheredRows)> = {
            let g = v.gatherer();
            v.stream_runs()
                .map(|(_, r)| (r.clone(), g.gather(r).expect("gather run")))
                .collect()
        };
        let block_rows = v.block_rows().to_vec();
        let rebuilt: Vec<LogRecord> = v.by_ref().collect::<Result<_, _>>().expect("rebuild");
        assert_eq!(got.batch.num_rows, expected_rows.len(), "block {b}");
        assert_eq!(got.block_rows, expected_rows, "block {b}");
        for i in 0..n {
            assert!(wanted(got.stream_ref(i).expect("ref")), "block {b} row {i}");
        }
        let what = format!("filtered block {b}");
        assert_gather(
            &got,
            &(0..n),
            &rebuilt,
            &block_rows,
            &refs,
            &columned,
            &what,
        )
        .expect("filtered gather");
        for (r, g) in &per_run {
            assert_gather(g, r, &rebuilt, &block_rows, &refs, &columned, &what)
                .expect("filtered run");
        }
    }
    assert!(excluded > 0, "the filter excluded no row");
}

#[test]
fn overflow_flag_is_set_exactly_for_ranges_holding_an_overflow_row() {
    let records = corpus(400, 5, 0x2545_F491_4F6C_DD1D);
    let object = write_object(
        &records,
        (64, 2, PageChoice::Exhaustive, 4),
        WriteVersion::CURRENT,
    );
    let reader = range_reader(&object);
    let columned = columned(&object);
    assert!(columned.contains(&("a.region".to_string(), FieldType::Str.to_u8())));
    assert!(!columned.iter().any(|(name, _)| name.starts_with("zz.")));
    let (mut set, mut clear, mut duplicate_only) = (0, 0, 0);
    for (b, loc) in block_locs(&reader) {
        let mut v = view(&reader, &object, b, &loc, |_| true);
        let n = v.row_count();
        let flags: Vec<(bool, usize)> = {
            let g = v.gatherer();
            (0..n)
                .map(|i| {
                    let got = g.gather(i..i + 1).expect("gather row");
                    (got.has_overflow(), got.batch.residual_attrs[0].len())
                })
                .collect()
        };
        let rebuilt: Vec<LogRecord> = v.by_ref().collect::<Result<_, _>>().expect("rebuild");
        for (i, (&(flag, residuals), r)) in flags.iter().zip(&rebuilt).enumerate() {
            assert_eq!(flag, overflows(r, &columned), "block {b} row {i}");
            set += usize::from(flag);
            clear += usize::from(!flag);
            duplicate_only += usize::from(!flag && residuals > 0);
        }
        // A range is flagged exactly when one of its rows is.
        let g = v.gatherer();
        for start in 0..n {
            let end = (start + 5).min(n);
            let got = g.gather(start..end).expect("gather range");
            let any = flags[start..end].iter().any(|&(f, _)| f);
            assert_eq!(got.has_overflow(), any, "block {b} rows {start}..{end}");
            let count = flags[start..end].iter().filter(|&&(f, _)| f).count();
            assert_eq!(got.overflow_rows, count, "block {b} rows {start}..{end}");
        }
    }
    assert!(set > 0 && clear > 0, "{set} flagged, {clear} clear");
    assert!(
        duplicate_only > 0,
        "no row held only a duplicate of a columned attribute"
    );
}

/// Asserts `runs` tiles `0..view.row_count()` in order with maximal runs of
/// one stream each.
fn assert_runs_tile(v: &StreamBlockRows<'_>, what: &str) {
    let mut next = 0usize;
    let mut previous: Option<u32> = None;
    for (stream_ref, r) in v.stream_runs() {
        assert_eq!(r.start, next, "{what}: runs are contiguous");
        assert!(r.end > r.start, "{what}: an empty run");
        for i in r.clone() {
            assert_eq!(v.row_stream_ref(i), Some(stream_ref), "{what}: row {i}");
        }
        assert_ne!(previous, Some(stream_ref), "{what}: runs are maximal");
        previous = Some(stream_ref);
        next = r.end;
    }
    assert_eq!(next, v.row_count(), "{what}: runs cover every row");
}

#[test]
fn stream_runs_cover_every_row_once_in_order() {
    let records = corpus(600, 7, 0x1234_5678_9ABC_DEF1);
    let object = write_object(
        &records,
        (97, 2, PageChoice::Exhaustive, 1000),
        WriteVersion::CURRENT,
    );
    let reader = range_reader(&object);
    let mut runs = 0usize;
    for (b, loc) in block_locs(&reader) {
        let mut all = view(&reader, &object, b, &loc, |_| true);
        assert_runs_tile(&all, &format!("block {b}"));
        runs += all.stream_runs().count();
        // Advancing the iterator does not move the runs.
        let before: Vec<_> = all.stream_runs().collect();
        all.next().expect("a row").expect("rebuild");
        assert_eq!(all.stream_runs().collect::<Vec<_>>(), before, "block {b}");
        let filtered = view(&reader, &object, b, &loc, |r| r % 2 == 0);
        assert_runs_tile(&filtered, &format!("filtered block {b}"));
    }
    // A one-stream view is one run.
    let id = sid(3);
    let locs = reader.stream_blocks(&id).expect("blocks").expect("present");
    for loc in &locs {
        let bytes = &object[loc.start() as usize..loc.end() as usize];
        for &b in loc.block_indices() {
            let v = reader.block_rows_in_group(loc, b, bytes).expect("rows");
            assert_runs_tile(&v, &format!("stream view, block {b}"));
            let got: Vec<_> = v.stream_runs().collect();
            let stream_ref = reader.stream_dir().stream_ref(&id).expect("ref");
            assert!(got.len() <= 1);
            assert!(got.iter().all(|(s, _)| *s == stream_ref));
        }
    }
    assert!(
        runs > block_locs(&reader).len(),
        "no block held several runs"
    );
}

#[test]
fn a_range_past_the_view_is_refused() {
    let records = corpus(50, 3, 7);
    let object = write_object(
        &records,
        (4096, 32, PageChoice::Exhaustive, 1000),
        WriteVersion::CURRENT,
    );
    let reader = range_reader(&object);
    let (b, loc) = block_locs(&reader).into_iter().next().expect("a block");
    let v = view(&reader, &object, b, &loc, |_| true);
    let n = v.row_count();
    assert!(v.gather(0..n + 1).is_err());
    assert!(v.gather(n..n).expect("empty range").batch.num_rows == 0);
}

fn arb_value() -> impl Strategy<Value = AttrValue> {
    let leaf = prop_oneof![
        any::<i64>().prop_map(AttrValue::I64),
        any::<f64>().prop_map(AttrValue::F64),
        Just(AttrValue::F64(-0.0)),
        any::<bool>().prop_map(AttrValue::Bool),
        "[a-c]{0,3}".prop_map(AttrValue::Str),
        proptest::collection::vec(any::<u8>(), 0..3).prop_map(AttrValue::Bytes),
    ];
    leaf.prop_recursive(2, 6, 3, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..3).prop_map(AttrValue::List),
            proptest::collection::vec(("[a-z]{1,2}", inner), 0..3).prop_map(AttrValue::Map),
        ]
    })
}

fn arb_records() -> impl Strategy<Value = Vec<LogRecord>> {
    let name = prop::sample::select(vec!["a", "b", "c", "dup", "z.x", "z.y"]);
    let record = (
        0u32..6,
        0..3 * HOUR,
        "[a-z ]{0,6}",
        proptest::option::of(any::<[u8; 16]>()),
        proptest::collection::vec((name.prop_map(String::from), arb_value()), 0..5),
    )
        .prop_map(|(s, dt, body, trace, attrs)| LogRecord {
            stream_id: sid(s),
            stream_attrs: stream_blob(s),
            ts_ns: T0 + dt,
            observed_ts_ns: T0 + dt,
            severity_num: s as u8,
            severity_text: String::new(),
            body,
            trace_id: trace,
            span_id: None,
            flags: s,
            attrs,
        });
    proptest::collection::vec(record, 1..120)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn ranged_gather_equals_rebuilt_rows_for_any_records(
        records in arb_records(),
        block_target in 3usize..40,
        group_target in 1usize..4,
        estimated in any::<bool>(),
        low_cap in any::<bool>(),
    ) {
        let page_choice = if estimated { PageChoice::Estimated } else { PageChoice::Exhaustive };
        let cap = if low_cap { 3 } else { 1000 };
        for version in write_versions() {
            let object = write_object(&records, (block_target, group_target, page_choice, cap), version);
            check_object(&object, &format!("version {}", version.number()))?;
        }
    }
}

/// Throughput probe, fixture-only: one block of about 9,400 rows over about
/// 1,250 streams, the shape of a real L0 input. Compares gathering the whole
/// block once and slicing per stream run against gathering per run. Run with
/// `cargo test --release -p ravel-logseg --test rlog_ranged_gather --
/// --ignored --nocapture probe`.
#[test]
#[ignore = "throughput probe; prints figures"]
fn probe_gather_whole_and_slice_against_gather_per_run() {
    const ROWS: usize = 9_400;
    const STREAMS: u32 = 1_250;
    let mut records = corpus(ROWS, STREAMS, 0xA076_1D64_78BD_642F);
    for (i, r) in records.iter_mut().enumerate() {
        // Every stream present: the corpus draws streams at random.
        let s = (i as u32) % STREAMS;
        r.stream_id = sid(s);
        r.stream_attrs = stream_blob(s);
    }
    let object = write_object(
        &records,
        (16_384, 32, PageChoice::Exhaustive, 1000),
        WriteVersion::CURRENT,
    );
    let reader = range_reader(&object);
    let locs = block_locs(&reader);
    assert_eq!(locs.len(), 1, "the probe object is one block");
    let (b, loc) = locs.into_iter().next().expect("a block");
    let v = view(&reader, &object, b, &loc, |_| true);
    let runs: Vec<Range<usize>> = v.stream_runs().map(|(_, r)| r).collect();
    let n = v.row_count();
    assert_eq!(n, ROWS);
    assert_eq!(runs.len(), STREAMS as usize, "one run per stream");
    let loadavg = || {
        std::fs::read_to_string("/proc/loadavg")
            .map(|s| s.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
            .unwrap_or_else(|_| "n/a".into())
    };
    let shape = v.gather(0..n).expect("gather");
    let dicts: Vec<(String, usize)> = shape
        .batch
        .dyn_columns
        .iter()
        .zip(&shape.batch.dyn_col_dicts)
        .filter_map(|(c, d)| d.as_ref().map(|d| (c.name.clone(), d.distinct.len())))
        .collect();
    println!(
        "probe block: {n} rows, {} runs, {} dynamic columns, dictionary columns (name, distinct) {dicts:?}",
        runs.len(),
        shape.batch.dyn_columns.len()
    );
    const REPS: usize = 6;
    let mut whole_ns = Vec::new();
    let mut gather_ns = Vec::new();
    let mut per_run_ns = Vec::new();
    for rep in 0..REPS * 2 {
        let whole_first = rep % 2 == 0;
        let load = loadavg();
        let t = Instant::now();
        let rows_out = if whole_first {
            let g = v.gatherer();
            let whole = g.gather(0..n).expect("gather");
            gather_ns.push(t.elapsed().as_nanos() as f64);
            let mut rows = 0;
            for r in &runs {
                rows += whole.batch.slice(r.clone()).expect("slice").num_rows;
            }
            rows
        } else {
            let g = v.gatherer();
            let mut rows = 0;
            for r in &runs {
                rows += g.gather(r.clone()).expect("gather run").batch.num_rows;
            }
            rows
        };
        let ns = t.elapsed().as_nanos() as f64;
        assert_eq!(rows_out, n, "every row gathered once");
        let arm = if whole_first {
            "whole+slice"
        } else {
            "per-run"
        };
        println!(
            "probe rep {rep:2} {arm:11} {:9.1} ns/row {:9.1} ns/run  load {load}",
            ns / n as f64,
            ns / runs.len() as f64
        );
        if whole_first {
            whole_ns.push(ns);
        } else {
            per_run_ns.push(ns);
        }
    }
    let median = |v: &mut Vec<f64>| {
        v.sort_by(|a, b| a.total_cmp(b));
        v[v.len() / 2]
    };
    let (w, g, p) = (
        median(&mut whole_ns),
        median(&mut gather_ns),
        median(&mut per_run_ns),
    );
    println!(
        "probe median whole+slice {:.1} ns/row (gather {:.1}, slices {:.1}), per-run {:.1} ns/row {:.1} ns/run, per-run/whole+slice {:.2}",
        w / n as f64,
        g / n as f64,
        (w - g) / n as f64,
        p / n as f64,
        p / runs.len() as f64,
        p / w
    );
    assert_eq!(whole_ns.len(), REPS);
    assert_eq!(gather_ns.len(), REPS);
    assert_eq!(per_run_ns.len(), REPS);
}
