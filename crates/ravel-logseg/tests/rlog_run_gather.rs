//! The run-form gather on the ranged block view (issue #3853, run-space
//! merge and encode, task RS-L5): [`RangedGatherer::gather_runs`] over any
//! range of a view equals [`RangedGatherer::gather`] of that range once
//! expanded with [`RunLogBatch::to_columnar`], apart from the dictionary
//! shape, and its block rows, stream refs and overflow count equal the
//! gather's. Each run is one stream run of the range; a run shorter than the
//! minimum run length carries the empty set; the distinct non-empty sets stay
//! within the cap. A fixed fixture pins the run, set and run-form cell
//! counts, and two fixtures pin the cases a wrong implementation gets wrong:
//! a dictionary key read through another block's dictionary, and a run with
//! an absent row taken as constant.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parity.rs"]
mod parity;

use std::collections::BTreeMap;
use std::ops::Range;

use parity::write_versions;
use proptest::prelude::*;
use ravel_logseg::SetCap;
use ravel_logseg::footer::kind;
use ravel_logseg::footer::{WriteVersion, open};
use ravel_logseg::ranged::{GatheredRows, GatheredRunRows, RangedGatherer, RunGatherConfig};
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, LogRecord, LogStreamId, ObjectIdentity, PageChoice, RlogConfig,
    RlogRangeReader, RlogWriter, RunLogBatch, StreamBlockLoc, StreamBlockRows, read_section,
    stream_attrs_bytes,
};

const HOUR: i64 = 3_600_000_000_000;
const T0: i64 = 472_222 * HOUR;

fn sid(n: u32) -> LogStreamId {
    let mut a = [0u8; 16];
    a[..4].copy_from_slice(&n.to_be_bytes());
    a[15] = (n as u8).wrapping_mul(37);
    LogStreamId(a)
}

fn stream_blob(n: u32) -> Vec<u8> {
    stream_attrs_bytes(
        &[(
            "service.name".to_string(),
            AttrValue::Str(format!("svc-{n}")),
        )],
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

/// Block target, group target, page choice, column cap.
type Shape = (usize, usize, PageChoice, usize);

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
) -> StreamBlockRows<'r> {
    let bytes = &object[loc.start() as usize..loc.end() as usize];
    reader
        .block_rows_for_refs(loc, block, bytes, |_| true)
        .expect("block rows")
}

fn plain(batch: &ColumnarLogBatch) -> ColumnarLogBatch {
    let mut b = batch.clone();
    b.dyn_col_dicts.clear();
    b
}

/// Rows carried run-form: each run's length times its set's size.
fn run_form_cells(batch: &RunLogBatch) -> usize {
    (0..batch.num_runs())
        .map(|k| {
            let (rows, set) = batch.run(k).expect("run");
            rows.len() * batch.set(set as usize).len()
        })
        .sum()
}

/// What the checks saw, so a test can assert its fixture reached each path.
#[derive(Default, Debug)]
struct Seen {
    gathers: usize,
    runs: usize,
    set_runs: usize,
    run_form_cells: usize,
    capped_runs: usize,
}

/// Asserts `got` (the run-form gather of `range` under `config`) against
/// `want` (the gather of the same range).
fn assert_runs(
    got: &GatheredRunRows,
    want: &GatheredRows,
    range: &Range<usize>,
    config: &RunGatherConfig,
    what: &str,
    seen: &mut Seen,
) -> Result<(), TestCaseError> {
    let expanded = got.batch.to_columnar().expect("to_columnar");
    expanded.validate().expect("expanded batch valid");
    prop_assert_eq!(
        plain(&expanded),
        plain(&want.batch),
        "{}: rows {:?}, {:?}",
        what,
        range,
        config
    );
    prop_assert_eq!(&got.block_rows, &want.block_rows, "{}", what);
    prop_assert_eq!(&got.batch_stream_refs, &want.batch_stream_refs, "{}", what);
    prop_assert_eq!(got.overflow_rows, want.overflow_rows, "{}", what);

    // Runs are exactly the stream runs of the range.
    let refs = &got.batch.cells().stream_refs;
    let mut stream_runs = Vec::new();
    let mut start = 0;
    while start < refs.len() {
        let len = refs[start..]
            .iter()
            .take_while(|&&r| r == refs[start])
            .count();
        stream_runs.push(start..start + len);
        start += len;
    }
    let runs: Vec<(Range<usize>, u32)> = (0..got.batch.num_runs())
        .map(|k| got.batch.run(k).expect("run"))
        .collect();
    prop_assert_eq!(
        runs.iter().map(|(r, _)| r.clone()).collect::<Vec<_>>(),
        stream_runs,
        "{}: runs are the stream runs",
        what
    );
    let mut used = std::collections::BTreeSet::new();
    for (rows, set) in &runs {
        if rows.len() < config.min_run_rows {
            prop_assert_eq!(*set, 0, "{}: a short run carries the empty set", what);
        }
        if *set != 0 {
            used.insert(*set);
        }
    }
    let limit = config.set_cap.sets_for(range.len());
    prop_assert!(
        used.len() <= limit,
        "{}: {} sets past {}",
        what,
        used.len(),
        limit
    );
    seen.gathers += 1;
    seen.runs += runs.len();
    seen.set_runs += runs.iter().filter(|(_, s)| *s != 0).count();
    seen.run_form_cells += run_form_cells(&got.batch);
    seen.capped_runs += usize::from(used.len() == limit && limit > 0);
    Ok(())
}

fn configs() -> Vec<RunGatherConfig> {
    vec![
        RunGatherConfig::default(),
        RunGatherConfig {
            min_run_rows: 1,
            set_cap: SetCap {
                sets: 1,
                per_rows: 0,
            },
        },
        RunGatherConfig {
            min_run_rows: 2,
            set_cap: SetCap {
                sets: 0,
                per_rows: 0,
            },
        },
    ]
}

fn ranges(n: usize, runs: &[Range<usize>]) -> Vec<Range<usize>> {
    let mut out = vec![0..n, 0..n / 2, n / 2..n, n / 3..n - n / 3];
    out.extend(runs.iter().cloned());
    for len in [1, 5] {
        out.extend(
            (0..=n.saturating_sub(len))
                .step_by(3)
                .map(|i| i..(i + len).min(n)),
        );
    }
    out
}

fn check_gatherer(
    g: &RangedGatherer<'_>,
    n: usize,
    runs: &[Range<usize>],
    what: &str,
    seen: &mut Seen,
) -> Result<(), TestCaseError> {
    for range in ranges(n, runs) {
        let want = g.gather(range.clone()).expect("gather");
        for config in configs() {
            let got = g.gather_runs(range.clone(), &config).expect("gather_runs");
            assert_runs(&got, &want, &range, &config, what, seen)?;
        }
    }
    Ok(())
}

/// For every block of `object`, every range [`ranges`] lists under every
/// [`configs`] entry.
fn check_object(object: &[u8], what: &str) -> Result<Seen, TestCaseError> {
    let reader = range_reader(object);
    let mut seen = Seen::default();
    for (b, loc) in block_locs(&reader) {
        let v = view(&reader, object, b, &loc);
        let n = v.row_count();
        let runs: Vec<Range<usize>> = v.stream_runs().map(|(_, r)| r).collect();
        check_gatherer(
            &v.gatherer(),
            n,
            &runs,
            &format!("{what}, block {b}"),
            &mut seen,
        )?;
    }
    Ok(seen)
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

/// The stream-shaped attributes of a record of stream `s`: each mostly
/// constant per stream, with `mask` dropping or changing some of them on
/// some rows, so runs hold constant columns, absent rows and changes.
fn stream_attrs_of(s: u32, mask: u16) -> Vec<(String, AttrValue)> {
    let mut attrs = Vec::new();
    if mask & 0b111 != 0 {
        attrs.push(("k.svc".to_string(), AttrValue::Str(format!("svc{s}"))));
    }
    let bump = i64::from(mask & 0b11_000 == 0b11_000);
    attrs.push((
        "k.code".to_string(),
        AttrValue::I64(i64::from(s) * 10 + bump),
    ));
    if mask & 0b110_0000 != 0 {
        let f = match s % 4 {
            0 => -0.0,
            1 => f64::from_bits(f64::NAN.to_bits() | 0x5),
            2 => 0.0,
            _ => 1.5,
        };
        attrs.push(("k.ratio".to_string(), AttrValue::F64(f)));
    }
    attrs.push(("k.on".to_string(), AttrValue::Bool(s.is_multiple_of(2))));
    if mask & 0b1_1000_0000 != 0 {
        attrs.push(("k.blob".to_string(), AttrValue::Bytes(vec![s as u8, 0xFF])));
    }
    if mask & 0b10_0000_0000 != 0 {
        attrs.push(("k.empty".to_string(), AttrValue::Str(String::new())));
    }
    attrs
}

fn arb_records() -> impl Strategy<Value = Vec<LogRecord>> {
    let name = prop::sample::select(vec!["a", "k.svc", "k.code", "z.x"]);
    let record = (
        0u32..5,
        0..3 * HOUR,
        any::<u16>(),
        proptest::collection::vec((name.prop_map(String::from), arb_value()), 0..3),
    )
        .prop_map(|(s, dt, mask, extra)| {
            let mut attrs = stream_attrs_of(s, mask);
            attrs.extend(extra);
            LogRecord {
                stream_id: sid(s),
                stream_attrs: stream_blob(s),
                ts_ns: T0 + dt,
                observed_ts_ns: T0 + dt,
                severity_num: s as u8,
                severity_text: String::new(),
                body: "b".to_string(),
                trace_id: None,
                span_id: None,
                flags: s,
                attrs,
            }
        });
    proptest::collection::vec(record, 1..160)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn gather_runs_expands_to_gather_for_any_records(
        records in arb_records(),
        block_target in 3usize..48,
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

/// The proptest's generator over a fixed seed reaches every path: run-form
/// cells, runs of the empty set, the set cap, several streams per block.
#[test]
fn fixed_corpus_reaches_every_path() {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let records: Vec<LogRecord> = (0..600)
        .map(|_| {
            let r = next();
            let s = (r % 7) as u32;
            let ts = T0 + ((r >> 8) % (3 * HOUR as u64)) as i64;
            let mut attrs = stream_attrs_of(s, (r >> 40) as u16);
            if r % 17 == 0 {
                attrs.push(("k.svc".to_string(), AttrValue::I64(3)));
            }
            if r % 19 == 0 {
                attrs.push(("k.code".to_string(), AttrValue::I64(4)));
            }
            LogRecord {
                stream_id: sid(s),
                stream_attrs: stream_blob(s),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 1,
                severity_text: String::new(),
                body: "b".to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            }
        })
        .collect();
    let mut total = Seen::default();
    for shape in [
        (64, 2, PageChoice::Exhaustive, 1000),
        (97, 1, PageChoice::Estimated, 1000),
        (40, 3, PageChoice::Exhaustive, 3),
    ] {
        let object = write_object(&records, shape, WriteVersion::CURRENT);
        let seen = check_object(&object, &format!("{shape:?}")).expect("parity");
        total.gathers += seen.gathers;
        total.runs += seen.runs;
        total.set_runs += seen.set_runs;
        total.run_form_cells += seen.run_form_cells;
        total.capped_runs += seen.capped_runs;
    }
    assert!(total.set_runs > 0, "{total:?}");
    assert!(total.runs > total.set_runs, "{total:?}");
    assert!(total.run_form_cells > 0, "{total:?}");
    assert!(total.capped_runs > 0, "{total:?}");
}

fn rec(s: u32, i: i64, attrs: Vec<(&str, AttrValue)>) -> LogRecord {
    LogRecord {
        stream_id: sid(s),
        stream_attrs: stream_blob(s),
        ts_ns: T0 + i,
        observed_ts_ns: T0 + i,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: format!("row {i}"),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
    }
}

fn str_value(s: &str) -> AttrValue {
    AttrValue::Str(s.to_string())
}

/// The single block of `object` as a view over every stream.
fn only_block<'r>(reader: &'r RlogRangeReader, object: &[u8]) -> StreamBlockRows<'r> {
    let locs = block_locs(reader);
    assert_eq!(locs.len(), 1, "fixture is one block");
    let (b, loc) = locs.into_iter().next().expect("one block");
    view(reader, object, b, &loc)
}

/// Three streams in one block: stream 1, six rows, `env`, `code`, `ratio`
/// (-0.0) and `on` constant; stream 2, five rows, `code` constant and `env`
/// absent on one row; stream 3, three rows, below the minimum run of 4.
/// Under a flat cap of 256 sets, pins three runs, two non-empty sets plus set
/// 0, and 6 x 4 + 5 x 3 = 39 run-form cells (stream 2 carries `code`,
/// `ratio` and `on`). At the default 256 sets per 8,192 rows, 14 rows admit
/// one set, so stream 2 stays cell-form.
#[test]
fn run_and_set_counts_are_pinned_on_a_fixture() {
    let mut records = Vec::new();
    for i in 0..6 {
        records.push(rec(
            1,
            i,
            vec![
                ("env", str_value("prod")),
                ("code", AttrValue::I64(7)),
                ("ratio", AttrValue::F64(-0.0)),
                ("on", AttrValue::Bool(true)),
            ],
        ));
    }
    for i in 0..5 {
        let mut attrs = vec![
            ("code", AttrValue::I64(9)),
            ("ratio", AttrValue::F64(0.5)),
            ("on", AttrValue::Bool(false)),
        ];
        if i != 2 {
            attrs.push(("env", str_value("dev")));
        }
        records.push(rec(2, 10 + i, attrs));
    }
    for i in 0..3 {
        records.push(rec(
            3,
            20 + i,
            vec![("env", str_value("prod")), ("code", AttrValue::I64(7))],
        ));
    }
    for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        let object = write_object(&records, (64, 1, page_choice, 1000), WriteVersion::CURRENT);
        let reader = range_reader(&object);
        let v = only_block(&reader, &object);
        let g = v.gatherer();
        let flat = RunGatherConfig {
            set_cap: SetCap {
                sets: 256,
                per_rows: 0,
            },
            ..RunGatherConfig::default()
        };
        let got = g.gather_runs(0..14, &flat).expect("gather_runs");
        let want = g.gather(0..14).expect("gather");
        assert_runs(
            &got,
            &want,
            &(0..14),
            &flat,
            "fixture",
            &mut Seen::default(),
        )
        .expect("parity");
        let b = &got.batch;
        assert_eq!(b.num_runs(), 3, "{page_choice:?}");
        assert_eq!(b.num_sets(), 3, "{page_choice:?}");
        let sets: Vec<u32> = (0..3).map(|k| b.run(k).expect("run").1).collect();
        assert_eq!(sets, vec![1, 2, 0], "{page_choice:?}");
        assert_eq!(b.set(1).len(), 4, "{page_choice:?}");
        assert_eq!(b.set(2).len(), 3, "{page_choice:?}");
        assert_eq!(run_form_cells(b), 39, "{page_choice:?}");
        let names: Vec<&str> = b.run_columns().iter().map(|c| c.name()).collect();
        assert_eq!(names, vec!["code", "env", "on", "ratio"], "{page_choice:?}");
        // The cell tier keeps only stream 2's `env` cells and stream 3's.
        let cells = |name: &str| {
            b.cells()
                .dyn_columns
                .iter()
                .find(|c| c.name == name)
                .map_or(0, |c| c.cells.len())
        };
        assert_eq!(cells("env"), 4 + 3, "{page_choice:?}");
        assert_eq!(cells("code"), 3, "{page_choice:?}");
        assert_eq!(cells("ratio"), 0, "{page_choice:?}");

        // The default cap is the builder's: 14 rows admit
        // `SetCap::DEFAULT.sets_for(14)` = 256 sets, so both streams' sets
        // stay run-form, as under the flat cap.
        let default = RunGatherConfig::default();
        assert_eq!(default.set_cap, SetCap::DEFAULT);
        assert_eq!(default.set_cap.sets_for(14), 256);
        let got = g.gather_runs(0..14, &default).expect("gather_runs");
        assert_runs(
            &got,
            &want,
            &(0..14),
            &default,
            "default",
            &mut Seen::default(),
        )
        .expect("parity");
        let sets: Vec<u32> = (0..3).map(|k| got.batch.run(k).expect("run").1).collect();
        assert_eq!(sets, vec![1, 2, 0], "{page_choice:?}");
        assert_eq!(run_form_cells(&got.batch), 39, "{page_choice:?}");

        // A cap of one set per 8,192 rows admits one set in 14 rows: the
        // second distinct set falls back and stream 2 stays cell-form.
        let capped = RunGatherConfig {
            set_cap: SetCap {
                sets: 1,
                per_rows: 8_192,
            },
            ..RunGatherConfig::default()
        };
        assert_eq!(capped.set_cap.sets_for(14), 1);
        let got = g.gather_runs(0..14, &capped).expect("gather_runs");
        assert_runs(
            &got,
            &want,
            &(0..14),
            &capped,
            "capped",
            &mut Seen::default(),
        )
        .expect("parity");
        let sets: Vec<u32> = (0..3).map(|k| got.batch.run(k).expect("run").1).collect();
        assert_eq!(sets, vec![1, 0, 0], "{page_choice:?}");
        assert_eq!(run_form_cells(&got.batch), 24, "{page_choice:?}");
    }
}

/// Two streams of four rows, each in a block of its own row group, so each
/// block's dictionary for `env` holds one entry under the same key: a value
/// remembered by key from block 0 would give block 1 `"a"` for `"b"`.
#[test]
fn a_dictionary_key_reads_through_its_own_blocks_dictionary() {
    let mut records = Vec::new();
    for (s, value) in [(1, "a"), (2, "b")] {
        for i in 0..4 {
            records.push(rec(
                s,
                i64::from(s) * 10 + i,
                vec![("env", str_value(value))],
            ));
        }
    }
    for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        let object = write_object(&records, (4, 1, page_choice, 1000), WriteVersion::CURRENT);
        let reader = range_reader(&object);
        let locs = block_locs(&reader);
        assert_eq!(locs.len(), 2, "one block per stream");
        let mut values = Vec::new();
        for (b, loc) in &locs {
            let v = view(&reader, &object, *b, loc);
            let g = v.gatherer();
            let got = g
                .gather_runs(0..4, &RunGatherConfig::default())
                .expect("gather_runs");
            let want = g.gather(0..4).expect("gather");
            assert_runs(
                &got,
                &want,
                &(0..4),
                &RunGatherConfig::default(),
                &format!("block {b}"),
                &mut Seen::default(),
            )
            .expect("parity");
            assert_eq!(run_form_cells(&got.batch), 4, "env run-form in block {b}");
            let col = &got.batch.run_columns()[0];
            values.push(col.values().bytes_at(0).expect("str").to_vec());
        }
        assert_eq!(values, vec![b"a".to_vec(), b"b".to_vec()]);
    }
}

/// One stream of six rows with `env` absent on row 3 and `code` absent on
/// row 2: neither is constant over the run, so both stay cell-form and the
/// absent rows stay absent; `on`, present on every row, is run-form.
#[test]
fn an_absent_row_keeps_a_column_cell_form() {
    let mut records = Vec::new();
    for i in 0..6 {
        let mut attrs = vec![("on", AttrValue::Bool(true))];
        if i != 3 {
            attrs.push(("env", str_value("x")));
        }
        if i != 2 {
            attrs.push(("code", AttrValue::I64(7)));
        }
        records.push(rec(1, i, attrs));
    }
    for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        let object = write_object(&records, (64, 1, page_choice, 1000), WriteVersion::CURRENT);
        let reader = range_reader(&object);
        let v = only_block(&reader, &object);
        let g = v.gatherer();
        let got = g
            .gather_runs(0..6, &RunGatherConfig::default())
            .expect("gather_runs");
        let want = g.gather(0..6).expect("gather");
        assert_runs(
            &got,
            &want,
            &(0..6),
            &RunGatherConfig::default(),
            "absent row",
            &mut Seen::default(),
        )
        .expect("parity");
        let names: Vec<&str> = got.batch.run_columns().iter().map(|c| c.name()).collect();
        assert_eq!(names, vec!["on"], "{page_choice:?}");
        assert_eq!(run_form_cells(&got.batch), 6, "{page_choice:?}");
    }
}

/// A range past the view is refused, as `gather` refuses it.
#[test]
fn a_range_past_the_view_is_refused() {
    let records: Vec<LogRecord> = (0..5)
        .map(|i| rec(1, i, vec![("env", str_value("x"))]))
        .collect();
    let object = write_object(
        &records,
        (64, 1, PageChoice::Exhaustive, 1000),
        WriteVersion::CURRENT,
    );
    let reader = range_reader(&object);
    let v = only_block(&reader, &object);
    let g = v.gatherer();
    let config = RunGatherConfig::default();
    assert!(g.gather_runs(0..6, &config).is_err());
    let empty = g.gather_runs(5..5, &config).expect("empty range");
    assert_eq!(empty.batch.num_rows(), 0);
    assert_eq!(empty.batch.num_runs(), 0);
}
