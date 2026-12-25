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
//! an absent row taken as constant. Every check runs under both
//! [`RunAdmit`] rules, and four fixtures pin what
//! [`RunAdmit::ConsistentColumns`] changes: a per-row column constant over
//! most runs by chance, a column present for half the streams, a value that
//! changes inside one run, and a single-run call.
//!
//! The gather also equals, field for field, the one the general row loop
//! gives, for any records and any [`RunGatherConfig`], and fixed cases pin
//! which of the two row loops a block takes.
//!
//! [`RunLogBatch::validate`], the content pass the gather does not run,
//! accepts every batch these checks compare; the fixed whole-block cases are
//! also compared with the records the view rebuilds.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parity.rs"]
mod parity;

use std::collections::BTreeMap;
use std::ops::Range;

use parity::write_versions;
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::TestRunner;
use ravel_logseg::SetCap;
use ravel_logseg::footer::kind;
use ravel_logseg::footer::{WriteVersion, open};
use ravel_logseg::ranged::{
    GatheredRows, GatheredRunRows, RangedGatherer, RunAdmit, RunGatherConfig, RunGatherPaths,
};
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

/// Asserts [`RunLogBatch::validate`] accepts a gathered batch.
fn assert_valid(got: &GatheredRunRows, what: &str) -> Result<(), TestCaseError> {
    let content = got.batch.validate();
    prop_assert!(content.is_ok(), "{}: {:?}", what, content);
    Ok(())
}

/// Asserts `got` (the run-form gather of `range` under `config`) valid and
/// against `want` (the gather of the same range).
fn assert_runs(
    got: &GatheredRunRows,
    want: &GatheredRows,
    range: &Range<usize>,
    config: &RunGatherConfig,
    what: &str,
    seen: &mut Seen,
) -> Result<(), TestCaseError> {
    assert_valid(got, what)?;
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

fn configs(admit: RunAdmit) -> Vec<RunGatherConfig> {
    vec![
        RunGatherConfig {
            admit,
            ..RunGatherConfig::default()
        },
        RunGatherConfig {
            min_run_rows: 1,
            set_cap: SetCap {
                sets: 1,
                per_rows: 0,
            },
            admit,
        },
        RunGatherConfig {
            min_run_rows: 2,
            set_cap: SetCap {
                sets: 0,
                per_rows: 0,
            },
            admit,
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
    admit: RunAdmit,
    what: &str,
    seen: &mut Seen,
) -> Result<(), TestCaseError> {
    for range in ranges(n, runs) {
        let want = g.gather(range.clone()).expect("gather");
        for config in configs(admit) {
            let got = g.gather_runs(range.clone(), &config).expect("gather_runs");
            assert_runs(&got, &want, &range, &config, what, seen)?;
        }
    }
    Ok(())
}

/// For every block of `object`, every range [`ranges`] lists under every
/// [`configs`] entry of rule `admit`.
fn check_object(object: &[u8], admit: RunAdmit, what: &str) -> Result<Seen, TestCaseError> {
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
            admit,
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

fn arb_records(max_rows: usize) -> impl Strategy<Value = Vec<LogRecord>> {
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
    proptest::collection::vec(record, 1..max_rows)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn gather_runs_expands_to_gather_for_any_records(
        records in arb_records(160),
        block_target in 3usize..48,
        group_target in 1usize..4,
        estimated in any::<bool>(),
        low_cap in any::<bool>(),
        consistent in any::<bool>(),
    ) {
        let admit = if consistent { RunAdmit::ConsistentColumns } else { RunAdmit::EveryRun };
        let page_choice = if estimated { PageChoice::Estimated } else { PageChoice::Exhaustive };
        let cap = if low_cap { 3 } else { 1000 };
        for version in write_versions() {
            let object = write_object(&records, (block_target, group_target, page_choice, cap), version);
            check_object(&object, admit, &format!("version {} {admit:?}", version.number()))?;
        }
    }
}

/// Asserts both batches valid and `got` equal to `want` field for field: the
/// cell tier, the run columns, every set's pairs, every run's end and set, the
/// stream refs, the block rows and the overflow count.
fn assert_same_batch(
    got: &GatheredRunRows,
    want: &GatheredRunRows,
    what: &str,
) -> Result<(), TestCaseError> {
    assert_valid(got, what)?;
    assert_valid(want, what)?;
    prop_assert_eq!(got.batch.cells(), want.batch.cells(), "{}: cells", what);
    prop_assert_eq!(
        got.batch.run_columns(),
        want.batch.run_columns(),
        "{}: run columns",
        what
    );
    let sets = |b: &RunLogBatch| {
        (0..b.num_sets())
            .map(|s| b.set(s).to_vec())
            .collect::<Vec<_>>()
    };
    prop_assert_eq!(sets(&got.batch), sets(&want.batch), "{}: sets", what);
    let runs = |b: &RunLogBatch| (0..b.num_runs()).map(|k| b.run(k)).collect::<Vec<_>>();
    prop_assert_eq!(runs(&got.batch), runs(&want.batch), "{}: runs", what);
    prop_assert_eq!(&got.block_rows, &want.block_rows, "{}: block rows", what);
    prop_assert_eq!(
        &got.batch_stream_refs,
        &want.batch_stream_refs,
        "{}: stream refs",
        what
    );
    prop_assert_eq!(got.overflow_rows, want.overflow_rows, "{}: overflow", what);
    Ok(())
}

/// Every block of `object`, every range [`ranges`] lists: `gather_runs`
/// under `config` against the general row loop. Returns the paths the
/// `gather_runs` calls took.
fn check_general_parity(
    object: &[u8],
    config: &RunGatherConfig,
    what: &str,
) -> Result<RunGatherPaths, TestCaseError> {
    let reader = range_reader(object);
    let mut took = RunGatherPaths::default();
    for (b, loc) in block_locs(&reader) {
        let v = view(&reader, object, b, &loc);
        let g = v.gatherer();
        let runs: Vec<Range<usize>> = v.stream_runs().map(|(_, r)| r).collect();
        for range in ranges(v.row_count(), &runs) {
            let before = g.run_gather_paths();
            let got = g.gather_runs(range.clone(), config).expect("gather_runs");
            let after = g.run_gather_paths();
            took.listed += after.listed - before.listed;
            took.general += after.general - before.general;
            let want = g
                .gather_runs_general(range.clone(), config)
                .expect("general gather");
            let what = format!("{what}, block {b}, rows {range:?}, {config:?}");
            assert_same_batch(&got, &want, &what)?;
        }
    }
    Ok(took)
}

fn arb_config() -> impl Strategy<Value = RunGatherConfig> {
    (0usize..7, 0usize..5, 0usize..24, any::<bool>()).prop_map(
        |(min_run_rows, sets, per_rows, consistent)| RunGatherConfig {
            min_run_rows,
            set_cap: SetCap { sets, per_rows },
            admit: if consistent {
                RunAdmit::ConsistentColumns
            } else {
                RunAdmit::EveryRun
            },
        },
    )
}

/// One object of the general-loop parity test: its records and its shape.
#[derive(Debug)]
struct ParityCase {
    records: Vec<LogRecord>,
    /// Each record holds at most one attribute of a name and no `List` or
    /// `Map`, under a column cap the names do not reach, so no block has an
    /// `attrs_raw` page and every gather takes the listed path.
    plain_attrs: bool,
    shape: Shape,
}

/// Blocks of up to 199 rows, so a stream run can cross 64-row presence words.
/// Most cases have `plain_attrs`: a block with an `attrs_raw` page takes the
/// general loop, which the test would compare with itself.
fn arb_parity_case() -> impl Strategy<Value = ParityCase> {
    (
        arb_records(400),
        prop::bool::weighted(0.9),
        3usize..200,
        1usize..4,
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(
            |(mut records, plain_attrs, block_target, group_target, estimated, low_cap)| {
                if plain_attrs {
                    for r in &mut records {
                        let mut seen = std::collections::BTreeSet::new();
                        r.attrs.retain(|(k, v)| {
                            !matches!(v, AttrValue::List(_) | AttrValue::Map(_))
                                && seen.insert(k.clone())
                        });
                    }
                }
                let page_choice = if estimated {
                    PageChoice::Estimated
                } else {
                    PageChoice::Exhaustive
                };
                let cap = if low_cap && !plain_attrs { 3 } else { 1000 };
                ParityCase {
                    records,
                    plain_attrs,
                    shape: (block_target, group_target, page_choice, cap),
                }
            },
        )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn gather_runs_equals_the_general_gather_for_any_records(
        case in arb_parity_case(),
        config in arb_config(),
    ) {
        for version in write_versions() {
            let object = write_object(&case.records, case.shape, version);
            let paths =
                check_general_parity(&object, &config, &format!("version {}", version.number()))?;
            if case.plain_attrs {
                prop_assert_eq!(paths.general, 0);
            }
        }
    }
}

/// Over a fixed seed, at least two thirds of the blocks
/// [`arb_parity_case`] generates take the listed path, and some of those hold
/// more than 130 rows.
#[test]
fn most_generated_parity_blocks_take_the_listed_path() {
    let mut runner = TestRunner::deterministic();
    let strategy = arb_parity_case();
    let mut blocks = RunGatherPaths::default();
    let mut long_listed = 0usize;
    for _ in 0..64 {
        let case = strategy.new_tree(&mut runner).expect("case").current();
        let object = write_object(&case.records, case.shape, WriteVersion::CURRENT);
        let reader = range_reader(&object);
        for (b, loc) in block_locs(&reader) {
            let v = view(&reader, &object, b, &loc);
            let g = v.gatherer();
            let got = g
                .gather_runs(0..v.row_count(), &RunGatherConfig::default())
                .expect("gather_runs");
            assert_valid(&got, "generated").expect("valid");
            let paths = g.run_gather_paths();
            blocks.listed += paths.listed;
            blocks.general += paths.general;
            long_listed += usize::from(paths == LISTED && v.row_count() > 130);
        }
    }
    let total = blocks.listed + blocks.general;
    assert!(blocks.listed * 3 >= total * 2, "{blocks:?}");
    assert!(long_listed > 0, "{blocks:?}");
}

/// The proptest's generator over a fixed seed reaches every path under each
/// rule: run-form cells, runs of the empty set, the set cap, several streams
/// per block.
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
    for admit in [RunAdmit::EveryRun, RunAdmit::ConsistentColumns] {
        let mut total = Seen::default();
        for shape in [
            (64, 2, PageChoice::Exhaustive, 1000),
            (97, 1, PageChoice::Estimated, 1000),
            (40, 3, PageChoice::Exhaustive, 3),
        ] {
            let object = write_object(&records, shape, WriteVersion::CURRENT);
            let seen = check_object(&object, admit, &format!("{shape:?}")).expect("parity");
            total.gathers += seen.gathers;
            total.runs += seen.runs;
            total.set_runs += seen.set_runs;
            total.run_form_cells += seen.run_form_cells;
            total.capped_runs += seen.capped_runs;
        }
        assert!(total.set_runs > 0, "{admit:?} {total:?}");
        assert!(total.runs > total.set_runs, "{admit:?} {total:?}");
        assert!(total.run_form_cells > 0, "{admit:?} {total:?}");
        assert!(total.capped_runs > 0, "{admit:?} {total:?}");
    }

    // The same records with no name repeated in a record, under a column cap
    // that holds every name and under one that sends some to `attrs_raw`.
    let mut single = records.clone();
    for r in &mut single {
        let mut seen = std::collections::BTreeSet::new();
        r.attrs.retain(|(k, _)| seen.insert(k.clone()));
    }
    let shape = |cap| (64, 2, PageChoice::Estimated, cap);
    for (cap, all_listed) in [(1000, true), (3, false)] {
        let object = write_object(&single, shape(cap), WriteVersion::CURRENT);
        for config in RULES.map(admit_config) {
            let paths = check_general_parity(&object, &config, "corpus").expect("parity");
            assert!(paths.listed + paths.general > 0);
            assert_eq!(paths.general == 0, all_listed, "cap {cap}: {paths:?}");
            assert_eq!(paths.listed == 0, !all_listed, "cap {cap}: {paths:?}");
        }
    }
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
/// Under [`RunAdmit::EveryRun`] and a flat cap of 256 sets, pins three runs,
/// two non-empty sets plus set 0, and 6 x 4 + 5 x 3 = 39 run-form cells
/// (stream 2 carries `code`, `ratio` and `on`). Under the default
/// [`RunAdmit::ConsistentColumns`], `env`, mixed in stream 2's run, is
/// cell-form on every row: 6 x 3 + 5 x 3 = 33. A cap of one set per 8,192
/// rows admits one set in 14 rows, so stream 2 stays cell-form.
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
            admit: RunAdmit::EveryRun,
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
        let every_run = RunGatherConfig {
            admit: RunAdmit::EveryRun,
            ..RunGatherConfig::default()
        };
        assert_eq!(every_run.set_cap, SetCap::DEFAULT);
        assert_eq!(every_run.set_cap.sets_for(14), 256);
        let got = g.gather_runs(0..14, &every_run).expect("gather_runs");
        assert_runs(
            &got,
            &want,
            &(0..14),
            &every_run,
            "every run",
            &mut Seen::default(),
        )
        .expect("parity");
        let sets: Vec<u32> = (0..3).map(|k| got.batch.run(k).expect("run").1).collect();
        assert_eq!(sets, vec![1, 2, 0], "{page_choice:?}");
        assert_eq!(run_form_cells(&got.batch), 39, "{page_choice:?}");

        // The default rule: `env` is present on four of stream 2's five rows,
        // so it is cell-form on every row of the call, stream 1's included.
        let default = RunGatherConfig::default();
        assert_eq!(default.admit, RunAdmit::ConsistentColumns);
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
        let b = &got.batch;
        let sets: Vec<u32> = (0..3).map(|k| b.run(k).expect("run").1).collect();
        assert_eq!(sets, vec![1, 2, 0], "{page_choice:?}");
        assert_eq!(b.set(1).len(), 3, "{page_choice:?}");
        assert_eq!(b.set(2).len(), 3, "{page_choice:?}");
        assert_eq!(run_form_cells(b), 33, "{page_choice:?}");
        let names: Vec<&str> = b.run_columns().iter().map(|c| c.name()).collect();
        assert_eq!(names, vec!["code", "on", "ratio"], "{page_choice:?}");
        assert_eq!(cell_count(b, "env"), 6 + 4 + 3, "{page_choice:?}");

        // A cap of one set per 8,192 rows admits one set in 14 rows: the
        // second distinct set falls back and stream 2 stays cell-form.
        let capped = RunGatherConfig {
            set_cap: SetCap {
                sets: 1,
                per_rows: 8_192,
            },
            admit: RunAdmit::EveryRun,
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
    assert_valid(&empty, "empty range").expect("valid");
    assert_eq!(empty.batch.num_rows(), 0);
    assert_eq!(empty.batch.num_runs(), 0);
}

/// Cells column `name` holds in the cell tier.
fn cell_count(b: &RunLogBatch, name: &str) -> usize {
    b.cells()
        .dyn_columns
        .iter()
        .filter(|c| c.name == name)
        .map(|c| c.cells.len())
        .sum()
}

/// The content of set `set` read through the public accessors: each pair's
/// column name and value, an `f64` by bit pattern.
fn set_content(b: &RunLogBatch, set: u32) -> Vec<(String, String)> {
    b.set(set as usize)
        .iter()
        .map(|&(c, e)| {
            let col = &b.run_columns()[c as usize];
            let value = match col.values().value(e as usize).expect("run value") {
                AttrValue::F64(f) => format!("F64 bits {:#x}", f.to_bits()),
                other => format!("{other:?}"),
            };
            (col.name().to_string(), value)
        })
        .collect()
}

/// Each run's stream and set content, in run order.
fn run_contents(b: &RunLogBatch) -> Vec<(LogStreamId, Vec<(String, String)>)> {
    (0..b.num_runs())
        .map(|k| {
            let (rows, set) = b.run(k).expect("run");
            let cells = b.cells();
            let stream = cells.stream_ids[cells.stream_refs[rows.start] as usize];
            (stream, set_content(b, set))
        })
        .collect()
}

/// Run-form cells, distinct set contents, and each stream's set contents in
/// call order, over a sequence of calls.
#[derive(Default, Debug)]
struct Calls {
    run_form_cells: usize,
    distinct: std::collections::BTreeSet<Vec<(String, String)>>,
    by_stream: BTreeMap<LogStreamId, Vec<Vec<(String, String)>>>,
}

impl Calls {
    /// Gathers `range` of `g` under `config`, checks it against the gather,
    /// and adds it.
    fn add(&mut self, g: &RangedGatherer<'_>, range: Range<usize>, config: &RunGatherConfig) {
        let got = g.gather_runs(range.clone(), config).expect("gather_runs");
        let want = g.gather(range.clone()).expect("gather");
        assert_runs(&got, &want, &range, config, "fixture", &mut Seen::default()).expect("parity");
        self.run_form_cells += run_form_cells(&got.batch);
        for (stream, content) in run_contents(&got.batch) {
            if !content.is_empty() {
                self.distinct.insert(content.clone());
            }
            self.by_stream.entry(stream).or_default().push(content);
        }
    }

    fn distinct_per_stream(&self) -> Vec<usize> {
        self.by_stream
            .values()
            .map(|c| c.iter().collect::<std::collections::BTreeSet<_>>().len())
            .collect()
    }
}

fn admit_config(admit: RunAdmit) -> RunGatherConfig {
    RunGatherConfig {
        admit,
        ..RunGatherConfig::default()
    }
}

const RULES: [RunAdmit; 2] = [RunAdmit::EveryRun, RunAdmit::ConsistentColumns];

/// Fixture (a): four objects, each one block holding one six-row run of each
/// of four streams, as consecutive L0 objects do. `svc`, `zone` and `code`
/// are constant per stream. `status` varies per row: in object `k` stream
/// `s` holds 200 or 503 on every row by `(k + s) % 2`, except stream `k`,
/// whose row 2 holds 404. Each call has one mixed run, so under
/// `ConsistentColumns` `status` is cell-form everywhere and a stream's runs
/// carry one set content: 4 x 4 x 6 x 3 = 288 run-form cells, 4 contents.
/// Under `EveryRun` a stream's runs carry `status` 200, `status` 503, or
/// neither: 4 x (3 x 6 x 4 + 6 x 3) = 360 cells, 3 contents per stream, 12.
#[test]
fn a_per_row_column_constant_by_chance_stays_out_of_sets() {
    for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        let objects: Vec<Vec<u8>> = (0..4u32)
            .map(|k| {
                let mut records = Vec::new();
                for s in 0..4u32 {
                    for i in 0..6i64 {
                        let status = if k == s && i == 2 {
                            404
                        } else if (k + s).is_multiple_of(2) {
                            200
                        } else {
                            503
                        };
                        records.push(rec(
                            s,
                            i64::from(k) * 100 + i64::from(s) * 10 + i,
                            vec![
                                ("svc", str_value(&format!("svc{s}"))),
                                ("zone", str_value(if s % 2 == 0 { "a" } else { "b" })),
                                ("code", AttrValue::I64(i64::from(s) * 10)),
                                ("status", AttrValue::I64(status)),
                            ],
                        ));
                    }
                }
                write_object(&records, (64, 1, page_choice, 1000), WriteVersion::CURRENT)
            })
            .collect();
        for admit in RULES {
            let mut calls = Calls::default();
            let mut status_cells = 0;
            for object in &objects {
                let reader = range_reader(object);
                let v = only_block(&reader, object);
                assert_eq!(v.row_count(), 24);
                calls.add(&v.gatherer(), 0..24, &admit_config(admit));
                let got = v
                    .gatherer()
                    .gather_runs(0..24, &admit_config(admit))
                    .expect("gather_runs");
                status_cells += cell_count(&got.batch, "status");
            }
            let consecutive_equal = calls
                .by_stream
                .values()
                .all(|c| c.windows(2).all(|w| w[0] == w[1]));
            match admit {
                RunAdmit::ConsistentColumns => {
                    assert!(consecutive_equal, "{page_choice:?} {calls:?}");
                    assert_eq!(calls.run_form_cells, 288, "{page_choice:?}");
                    assert_eq!(calls.distinct.len(), 4, "{page_choice:?}");
                    assert_eq!(calls.distinct_per_stream(), vec![1; 4], "{page_choice:?}");
                    assert_eq!(status_cells, 96, "{page_choice:?}");
                    for content in &calls.distinct {
                        let names: Vec<&str> = content.iter().map(|(n, _)| n.as_str()).collect();
                        assert_eq!(names, vec!["code", "svc", "zone"], "{page_choice:?}");
                    }
                }
                RunAdmit::EveryRun => {
                    assert!(!consecutive_equal, "{page_choice:?} {calls:?}");
                    assert_eq!(calls.run_form_cells, 360, "{page_choice:?}");
                    assert_eq!(calls.distinct.len(), 12, "{page_choice:?}");
                    assert_eq!(calls.distinct_per_stream(), vec![3; 4], "{page_choice:?}");
                    assert_eq!(status_cells, 4 * 6, "{page_choice:?}");
                }
            }
        }
    }
}

/// Fixture (b): four streams of six rows in one block; `svc` per stream on
/// every row, `tier` on every row of streams 0 and 1 and on no row of
/// streams 2 and 3. Absent on whole runs, `tier` is consistent and joins the
/// sets of streams 0 and 1 under both rules: 2 x 6 x 2 + 2 x 6 = 36 run-form
/// cells, 4 set contents.
#[test]
fn a_column_absent_on_whole_runs_is_admitted_where_present() {
    let mut records = Vec::new();
    for s in 0..4u32 {
        for i in 0..6i64 {
            let mut attrs = vec![("svc", str_value(&format!("svc{s}")))];
            if s < 2 {
                attrs.push(("tier", str_value(if s == 0 { "gold" } else { "silver" })));
            }
            records.push(rec(s, i64::from(s) * 10 + i, attrs));
        }
    }
    for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        let object = write_object(&records, (64, 1, page_choice, 1000), WriteVersion::CURRENT);
        let reader = range_reader(&object);
        let v = only_block(&reader, &object);
        for admit in RULES {
            let mut calls = Calls::default();
            calls.add(&v.gatherer(), 0..24, &admit_config(admit));
            assert_eq!(calls.run_form_cells, 36, "{page_choice:?} {admit:?}");
            assert_eq!(calls.distinct.len(), 4, "{page_choice:?} {admit:?}");
            let with_tier = calls
                .distinct
                .iter()
                .filter(|c| c.iter().any(|(n, _)| n == "tier"))
                .count();
            assert_eq!(with_tier, 2, "{page_choice:?} {admit:?}");
            let got = v
                .gatherer()
                .gather_runs(0..24, &admit_config(admit))
                .expect("gather_runs");
            assert_eq!(
                cell_count(&got.batch, "tier"),
                0,
                "{page_choice:?} {admit:?}"
            );
        }
    }
}

/// Fixture (c): three streams of eight rows in one block; `svc` per stream,
/// `ver` per stream except that stream 1's changes from 2 to 9 at its row 4.
/// Under `ConsistentColumns` `ver` is cell-form on all 24 rows of the call:
/// 3 x 8 = 24 run-form cells. Under `EveryRun` streams 0 and 2 carry it: 40.
/// A call over stream 0's run alone admits `ver` under both: 16.
#[test]
fn a_value_change_inside_one_run_excludes_the_column_for_the_call() {
    let mut records = Vec::new();
    for s in 0..3u32 {
        for i in 0..8i64 {
            let ver = if s == 1 && i >= 4 {
                9
            } else {
                i64::from(s) + 1
            };
            records.push(rec(
                s,
                i64::from(s) * 10 + i,
                vec![
                    ("svc", str_value(&format!("svc{s}"))),
                    ("ver", AttrValue::I64(ver)),
                ],
            ));
        }
    }
    for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        let object = write_object(&records, (64, 1, page_choice, 1000), WriteVersion::CURRENT);
        let reader = range_reader(&object);
        let v = only_block(&reader, &object);
        let runs: Vec<Range<usize>> = v.stream_runs().map(|(_, r)| r).collect();
        assert_eq!(runs, vec![0..8, 8..16, 16..24]);
        for admit in RULES {
            let mut calls = Calls::default();
            calls.add(&v.gatherer(), 0..24, &admit_config(admit));
            let got = v
                .gatherer()
                .gather_runs(0..24, &admit_config(admit))
                .expect("gather_runs");
            let (cells, ver_cells) = match admit {
                RunAdmit::ConsistentColumns => (24, 24),
                RunAdmit::EveryRun => (40, 8),
            };
            assert_eq!(calls.run_form_cells, cells, "{page_choice:?} {admit:?}");
            assert_eq!(calls.distinct.len(), 3, "{page_choice:?} {admit:?}");
            assert_eq!(
                cell_count(&got.batch, "ver"),
                ver_cells,
                "{page_choice:?} {admit:?}"
            );

            let mut alone = Calls::default();
            alone.add(&v.gatherer(), 0..8, &admit_config(admit));
            assert_eq!(alone.run_form_cells, 16, "{page_choice:?} {admit:?}");
        }
    }
}

/// Fixture (d): one stream of ten rows, `svc` and `status` on every row
/// alike and `seq` per row. A single run decides alone, so both rules carry
/// `status` and `svc` run-form: 2 x 10 = 20 cells, one set content.
#[test]
fn a_single_run_call_admits_as_every_run() {
    let records: Vec<LogRecord> = (0..10)
        .map(|i| {
            rec(
                1,
                i,
                vec![
                    ("svc", str_value("svc1")),
                    ("status", AttrValue::I64(200)),
                    ("seq", AttrValue::I64(i)),
                ],
            )
        })
        .collect();
    for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        let object = write_object(&records, (64, 1, page_choice, 1000), WriteVersion::CURRENT);
        let reader = range_reader(&object);
        let v = only_block(&reader, &object);
        for admit in RULES {
            let mut calls = Calls::default();
            calls.add(&v.gatherer(), 0..10, &admit_config(admit));
            assert_eq!(calls.run_form_cells, 20, "{page_choice:?} {admit:?}");
            assert_eq!(calls.distinct.len(), 1, "{page_choice:?} {admit:?}");
            let names: Vec<&str> = calls
                .distinct
                .iter()
                .flat_map(|c| c.iter().map(|(n, _)| n.as_str()))
                .collect();
            assert_eq!(names, vec!["status", "svc"], "{page_choice:?} {admit:?}");
        }
    }
}

/// This thread's CPU time in nanoseconds, from `/proc/thread-self/schedstat`.
fn thread_cpu_ns() -> u64 {
    let text = std::fs::read_to_string("/proc/thread-self/schedstat").expect("schedstat");
    text.split_whitespace()
        .next()
        .and_then(|v| v.parse().ok())
        .expect("schedstat cpu ns")
}

/// The fixture (a) shape at about 600 stream runs (issue #3853): four
/// one-block objects of 150 streams, nine rows each, with 21 columns
/// constant per stream and 8 per-row columns whose dominant value has
/// probability `q` per row (0.726 makes a nine-row run constant with
/// probability 0.056, 0.99362 with 0.944: the two roots of the measured
/// 0.105 flips per column per run boundary). The objects are written with
/// `PageChoice::Estimated`, which gives every string column a dictionary
/// page here; `Exhaustive` writes this shape's string columns as plain
/// pages, which never join a set. Prints, per rule, the run-form
/// share of attribute cells, distinct set contents per stream and
/// `gather_runs` thread CPU per row (median of 10 interleaved rounds). The
/// share drop's pre-registration, carried from issue #3853, is at most 0.06
/// in both regimes; the test prints it as a hit or a miss and does not fail
/// on it (the high regime misses it, since the rule gives up the cells
/// constant over a run by chance). The share drop bands it fails outside,
/// 0.005..0.03 (low) and 0.22..0.30 (high), are regression bands set from
/// the 2026-12-11 run, not the pre-registration. It also fails unless
/// `ConsistentColumns` gives one content per stream and CPU per row within
/// 10 percent of `EveryRun`'s.
///
/// Run with `cargo test --release -p ravel-logseg --test rlog_run_gather
/// measure -- --ignored --nocapture`.
#[test]
#[ignore = "measurement; run in release with --ignored --nocapture"]
fn measure_consistent_admission() {
    const STREAMS: u32 = 150;
    const ROWS: i64 = 9;
    const OBJECTS: u32 = 4;
    let total_cells = (21 + 8) * (STREAMS as usize) * (ROWS as usize) * (OBJECTS as usize);
    for (regime, q, drop_band) in [("low", 0.726, 0.005..0.03), ("high", 0.99362, 0.22..0.30)] {
        let mut x: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let objects: Vec<Vec<u8>> = (0..OBJECTS)
            .map(|k| {
                let mut records = Vec::new();
                for s in 0..STREAMS {
                    for i in 0..ROWS {
                        let mut attrs: Vec<(String, AttrValue)> = (0..21)
                            .map(|c| {
                                let v = if c % 3 == 0 {
                                    AttrValue::I64(i64::from(s) * 100 + c)
                                } else {
                                    AttrValue::Str(format!("c{c}-{s}"))
                                };
                                (format!("c{c:02}"), v)
                            })
                            .collect();
                        for c in 0..8 {
                            let r = next();
                            let pick = if (r % 1_000_000) as f64 / 1e6 < q {
                                0
                            } else {
                                1 + (r >> 32) % 3
                            };
                            let v = if c % 2 == 0 {
                                AttrValue::Str(["ok", "a", "b", "c"][pick as usize].to_string())
                            } else {
                                AttrValue::I64(pick as i64)
                            };
                            attrs.push((format!("r{c}"), v));
                        }
                        let mut r = rec(s, i64::from(k) * 1_000 + i, Vec::new());
                        r.attrs = attrs;
                        records.push(r);
                    }
                }
                write_object(
                    &records,
                    (2_000, 1, PageChoice::Estimated, 1000),
                    WriteVersion::CURRENT,
                )
            })
            .collect();
        let readers: Vec<RlogRangeReader> = objects.iter().map(|o| range_reader(o)).collect();
        let views: Vec<StreamBlockRows<'_>> = readers
            .iter()
            .zip(&objects)
            .map(|(r, o)| only_block(r, o))
            .collect();
        let gatherers: Vec<RangedGatherer<'_>> = views.iter().map(|v| v.gatherer()).collect();
        let rows: usize = views.iter().map(StreamBlockRows::row_count).sum();
        assert_eq!(
            rows,
            (STREAMS as usize) * (ROWS as usize) * (OBJECTS as usize)
        );

        let mut share = [0.0f64; 2];
        let mut per_stream = [0.0f64; 2];
        for (ri, admit) in RULES.into_iter().enumerate() {
            let config = admit_config(admit);
            let mut calls = Calls::default();
            let mut cell_tier = 0;
            for (g, v) in gatherers.iter().zip(&views) {
                calls.add(g, 0..v.row_count(), &config);
                let got = g
                    .gather_runs(0..v.row_count(), &config)
                    .expect("gather_runs");
                cell_tier += got
                    .batch
                    .cells()
                    .dyn_columns
                    .iter()
                    .map(|c| c.cells.len())
                    .sum::<usize>();
            }
            assert_eq!(calls.run_form_cells + cell_tier, total_cells, "{admit:?}");
            assert_eq!(calls.by_stream.len(), STREAMS as usize, "{admit:?}");
            share[ri] = calls.run_form_cells as f64 / total_cells as f64;
            let d = calls.distinct_per_stream();
            per_stream[ri] = d.iter().sum::<usize>() as f64 / d.len() as f64;
        }

        let mut cpu: [Vec<f64>; 2] = [Vec::new(), Vec::new()];
        for round in 0..10 {
            for step in 0..2 {
                let ri = (round + step) % 2;
                let config = admit_config(RULES[ri]);
                let start = thread_cpu_ns();
                for _ in 0..20 {
                    for (g, v) in gatherers.iter().zip(&views) {
                        let got = g
                            .gather_runs(0..v.row_count(), &config)
                            .expect("gather_runs");
                        std::hint::black_box(&got);
                    }
                }
                let spent = thread_cpu_ns() - start;
                cpu[ri].push(spent as f64 / (20 * rows) as f64);
            }
        }
        let median = |v: &mut Vec<f64>| {
            v.sort_by(f64::total_cmp);
            (v[4] + v[5]) / 2.0
        };
        let cpu_old = median(&mut cpu[0]);
        let cpu_new = median(&mut cpu[1]);
        let drop = share[0] - share[1];
        let ratio = cpu_new / cpu_old;
        println!(
            "{regime}: share every_run {:.4} consistent {:.4} drop {drop:.4} (registered <= 0.06: {}); \
             contents per stream every_run {:.3} consistent {:.3}; \
             gather_runs cpu ns/row every_run {cpu_old:.1} consistent {cpu_new:.1} ratio {ratio:.3}",
            share[0],
            share[1],
            if drop <= 0.06 { "hit" } else { "miss" },
            per_stream[0],
            per_stream[1],
        );
        assert!(drop_band.contains(&drop), "{regime}: share drop {drop:.4}");
        assert!(
            (per_stream[1] - 1.0).abs() < f64::EPSILON,
            "{regime}: {}",
            per_stream[1]
        );
        assert!(
            (0.90..=1.10).contains(&ratio),
            "{regime}: cpu ratio {ratio:.3}"
        );
    }
}

/// The one block of `records` gathered whole under `config`, checked against
/// the general row loop, the plain gather and the records the view rebuilds,
/// with the paths the first of those gathers took.
fn whole_block(
    records: &[LogRecord],
    page_choice: PageChoice,
    config: &RunGatherConfig,
) -> (GatheredRunRows, RunGatherPaths) {
    whole_block_capped(records, page_choice, 1000, config)
}

/// [`whole_block`] of an object written with at most `cap` dynamic columns.
fn whole_block_capped(
    records: &[LogRecord],
    page_choice: PageChoice,
    cap: usize,
    config: &RunGatherConfig,
) -> (GatheredRunRows, RunGatherPaths) {
    let object = write_object(records, (512, 1, page_choice, cap), WriteVersion::CURRENT);
    let reader = range_reader(&object);
    let v = only_block(&reader, &object);
    let all = 0..v.row_count();
    let g = v.gatherer();
    let got = g.gather_runs(all.clone(), config).expect("gather_runs");
    let paths = g.run_gather_paths();
    let general = g
        .gather_runs_general(all.clone(), config)
        .expect("general gather");
    let what = format!("{page_choice:?} {config:?}");
    assert_same_batch(&got, &general, &what).expect("general parity");
    let want = g.gather(all.clone()).expect("gather");
    assert_runs(&got, &want, &all, config, &what, &mut Seen::default()).expect("parity");
    let rebuilt: Vec<LogRecord> = only_block(&reader, &object)
        .collect::<Result<_, _>>()
        .expect("rebuild");
    let expanded = got.batch.to_columnar().expect("to_columnar");
    assert_eq!(
        plain(&expanded),
        ColumnarLogBatch::from_records(&rebuilt),
        "{what}: rebuilt records"
    );
    (got, paths)
}

/// One run gather, by the per-run entry list.
const LISTED: RunGatherPaths = RunGatherPaths {
    listed: 1,
    general: 0,
};

const CHOICES: [PageChoice; 2] = [PageChoice::Exhaustive, PageChoice::Estimated];

/// The rows of the cell tier's column `name` that hold a cell.
fn cell_rows(b: &RunLogBatch, name: &str) -> Vec<usize> {
    b.cells()
        .dyn_columns
        .iter()
        .filter(|c| c.name == name)
        .flat_map(|c| (0..b.num_rows()).filter(|&r| c.validity.get(r)))
        .collect()
}

/// `code` is constant over stream 1's five rows and varies over stream 2's,
/// so under [`RunAdmit::EveryRun`] it is run-form on the first run and
/// cell-form on the second.
#[test]
fn a_column_run_form_on_one_run_is_cell_form_on_the_next() {
    let mut records = Vec::new();
    for i in 0..5 {
        records.push(rec(1, i, vec![("code", AttrValue::I64(7))]));
    }
    for i in 0..5 {
        records.push(rec(2, 10 + i, vec![("code", AttrValue::I64(i))]));
    }
    for page_choice in CHOICES {
        let (got, paths) = whole_block(&records, page_choice, &admit_config(RunAdmit::EveryRun));
        assert_eq!(paths, LISTED, "{page_choice:?}");
        assert_eq!(run_form_cells(&got.batch), 5, "{page_choice:?}");
        assert_eq!(cell_rows(&got.batch, "code"), vec![5, 6, 7, 8, 9]);
    }
}

/// Every type of column absent on the whole of stream 1's run and present on
/// every row of stream 2's, where its values differ: the first run leaves it
/// out and the second keeps all five cells.
#[test]
fn a_column_absent_on_a_whole_run_keeps_the_next_runs_cells() {
    let mut records = Vec::new();
    for i in 0..5 {
        records.push(rec(1, i, vec![("on_all", AttrValue::I64(i))]));
    }
    for i in 0..5 {
        records.push(rec(
            2,
            10 + i,
            vec![
                ("on_all", AttrValue::I64(i)),
                ("s", str_value(&format!("v{i}"))),
                ("i", AttrValue::I64(i)),
                ("f", AttrValue::F64(i as f64)),
                ("b", AttrValue::Bool(i % 2 == 0)),
                ("y", AttrValue::Bytes(vec![i as u8, 0xFF])),
            ],
        ));
    }
    for page_choice in CHOICES {
        for admit in RULES {
            let (got, paths) = whole_block(&records, page_choice, &admit_config(admit));
            assert_eq!(paths, LISTED, "{page_choice:?}");
            for name in ["s", "i", "f", "b", "y"] {
                assert_eq!(
                    cell_rows(&got.batch, name),
                    vec![5, 6, 7, 8, 9],
                    "{page_choice:?} {admit:?} {name}"
                );
            }
        }
    }
}

/// A column present on a run's last row alone, for every type: a presence
/// test one row short of the run's end loses the cell.
#[test]
fn a_cell_on_a_runs_last_row_alone_is_kept() {
    let mut records = Vec::new();
    for s in 1..=2u32 {
        for i in 0..5 {
            let mut attrs = vec![("on_all", AttrValue::I64(i))];
            if i == 4 {
                attrs.extend([
                    ("s", str_value("v")),
                    ("i", AttrValue::I64(3)),
                    ("f", AttrValue::F64(-0.0)),
                    ("b", AttrValue::Bool(true)),
                    ("y", AttrValue::Bytes(vec![0xFF])),
                ]);
            }
            records.push(rec(s, i64::from(s) * 10 + i, attrs));
        }
    }
    for page_choice in CHOICES {
        for admit in RULES {
            let (got, paths) = whole_block(&records, page_choice, &admit_config(admit));
            assert_eq!(paths, LISTED, "{page_choice:?}");
            for name in ["s", "i", "f", "b", "y"] {
                assert_eq!(
                    cell_rows(&got.batch, name),
                    vec![4, 9],
                    "{page_choice:?} {admit:?} {name}"
                );
            }
        }
    }
}

/// One block of 460 rows whose runs cross 64-row presence words: a column of
/// each kind (plain string, dictionary string, integer, float, bool) that is
/// present on the rows `present` lists and nowhere else. By run:
///
/// - 0..70, 320..335 and 400..460: present on some rows, absent on others;
/// - 70..150: present on its last row alone, a word past its first row's;
/// - 150..230: present on its first row alone;
/// - 230..320: ends on a word boundary, present on its last row alone;
/// - 335..400: absent on every row, over two words.
#[test]
fn sparse_columns_over_runs_that_cross_presence_words_keep_their_cells() {
    let runs = [
        0..70usize,
        70..150,
        150..230,
        230..320,
        320..335,
        335..400,
        400..460,
    ];
    let mut present: Vec<usize> = (0..70).step_by(5).collect();
    present.extend([149, 150, 319, 322, 331]);
    present.extend((403..460).step_by(7));

    let mut records = Vec::new();
    for (s, rows) in (1u32..).zip(&runs) {
        for i in rows.clone() {
            let mut attrs = vec![("env", AttrValue::I64(i64::from(s)))];
            if present.contains(&i) {
                let unique = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                attrs.extend([
                    ("plain", str_value(&format!("{unique:016x}"))),
                    ("dict", str_value(["alpha-alpha", "beta-beta"][i % 2])),
                    ("i", AttrValue::I64(i as i64)),
                    ("f", AttrValue::F64(i as f64)),
                    ("b", AttrValue::Bool(i % 2 == 0)),
                ]);
            }
            records.push(rec(s, i as i64, attrs));
        }
    }

    for page_choice in CHOICES {
        for admit in RULES {
            let (got, paths) = whole_block(&records, page_choice, &admit_config(admit));
            assert_eq!(paths, LISTED, "{page_choice:?} {admit:?}");
            let got_runs: Vec<Range<usize>> = (0..got.batch.num_runs())
                .map(|k| got.batch.run(k).expect("run").0)
                .collect();
            assert_eq!(got_runs, runs, "{page_choice:?} {admit:?}");
            assert_eq!(run_form_cells(&got.batch), 460, "{page_choice:?} {admit:?}");
            for name in ["plain", "dict", "i", "f", "b"] {
                assert_eq!(
                    cell_rows(&got.batch, name),
                    present,
                    "{page_choice:?} {admit:?} {name}"
                );
            }
            let cells = got.batch.cells();
            let dictionary = |name: &str| {
                let c = cells.dyn_columns.iter().position(|c| c.name == name);
                cells.dyn_col_dicts[c.expect("column")].is_some()
            };
            assert!(dictionary("dict"), "{page_choice:?} {admit:?}");
            assert!(!dictionary("plain"), "{page_choice:?} {admit:?}");
        }
    }
}

/// A run of three rows is under the minimum of four, so its constant column
/// stays cell-form beside a run that carries the column run-form.
#[test]
fn a_run_under_the_minimum_stays_cell_form() {
    let mut records = Vec::new();
    for i in 0..3 {
        records.push(rec(1, i, vec![("env", AttrValue::I64(1))]));
    }
    for i in 0..4 {
        records.push(rec(2, 10 + i, vec![("env", AttrValue::I64(1))]));
    }
    for page_choice in CHOICES {
        let (got, paths) = whole_block(&records, page_choice, &RunGatherConfig::default());
        assert_eq!(paths, LISTED, "{page_choice:?}");
        let sets: Vec<u32> = (0..2).map(|k| got.batch.run(k).expect("run").1).collect();
        assert_eq!(sets, vec![0, 1], "{page_choice:?}");
        assert_eq!(cell_rows(&got.batch, "env"), vec![0, 1, 2]);
    }
}

/// A run-form column with no cell on any row keeps its empty column in the
/// cell tier.
#[test]
fn a_run_form_column_with_no_cell_stays_in_the_cell_tier() {
    let records: Vec<LogRecord> = (0..4)
        .map(|i| rec(1, i, vec![("env", AttrValue::I64(1))]))
        .collect();
    for page_choice in CHOICES {
        let (got, paths) = whole_block(&records, page_choice, &RunGatherConfig::default());
        assert_eq!(paths, LISTED, "{page_choice:?}");
        let names: Vec<(&str, usize)> = got
            .batch
            .cells()
            .dyn_columns
            .iter()
            .map(|c| (c.name.as_str(), c.cells.len()))
            .collect();
        assert_eq!(names, vec![("env", 0)], "{page_choice:?}");
    }
}

/// A block with an `attrs_raw` page takes the general row loop: once for an
/// attribute past the object's column cap, once for a record repeating a
/// `(name, type)`, whose second value the writer stores there.
#[test]
fn a_block_with_an_attrs_raw_page_takes_the_general_path() {
    let general = RunGatherPaths {
        listed: 0,
        general: 1,
    };
    let repeated: Vec<LogRecord> = (0..5)
        .map(|i| {
            let mut attrs = vec![("env", AttrValue::I64(1))];
            if i == 2 {
                attrs.push(("env", AttrValue::I64(9)));
            }
            rec(1, i, attrs)
        })
        .collect();
    for page_choice in CHOICES {
        let (got, paths) = whole_block(&repeated, page_choice, &RunGatherConfig::default());
        assert_eq!(paths, general, "{page_choice:?}");
        assert_eq!(got.overflow_rows, 0, "{page_choice:?}");
        assert_eq!(
            got.batch.cells().residual_attrs[2],
            vec![("env".to_string(), AttrValue::I64(9))],
            "{page_choice:?}"
        );

        let records: Vec<LogRecord> = (0..5)
            .map(|i| {
                rec(
                    1,
                    i,
                    vec![("a", AttrValue::I64(1)), ("b", AttrValue::I64(2))],
                )
            })
            .collect();
        let object = write_object(&records, (64, 1, page_choice, 1), WriteVersion::CURRENT);
        let reader = range_reader(&object);
        let v = only_block(&reader, &object);
        let g = v.gatherer();
        let config = RunGatherConfig::default();
        let got = g.gather_runs(0..5, &config).expect("gather_runs");
        assert_valid(&got, "overflow").expect("valid");
        assert_eq!(g.run_gather_paths(), general, "{page_choice:?}");
        assert_eq!(got.overflow_rows, 5, "{page_choice:?}");
    }
}

/// Nested and repeated attributes. `y` is bytes on some rows and a list or map
/// on others. Under a cap of one column `y` is in `attrs_raw` alone, and its
/// first value of a row there is a cell that keeps its list or map. Under a cap
/// that holds `y` the writer stores a record's first value as resolved bytes in
/// its page, and the cell is those bytes. Under both, the row's other `y`
/// values, and a second `env`, are residuals in `attrs_raw` order.
#[test]
fn nested_and_repeated_attributes_are_cells_and_residuals_as_rebuilt() {
    let list = |i: i64| AttrValue::List(vec![AttrValue::I64(i), str_value("x")]);
    let map = |i: i64| {
        AttrValue::Map(vec![
            ("b".to_string(), list(i)),
            ("a".to_string(), AttrValue::F64(-0.0)),
        ])
    };
    let records: Vec<LogRecord> = (0..12)
        .map(|i| {
            let mut attrs = vec![("env", str_value("prod"))];
            match i % 4 {
                0 => attrs.push(("y", AttrValue::Bytes(vec![(i / 8) as u8, 0xFF]))),
                1 => attrs.push(("y", list(i))),
                2 => attrs.push(("y", map(i))),
                _ => attrs.extend([("y", list(i)), ("y", map(i)), ("y", list(i + 1))]),
            }
            if i == 5 {
                attrs.push(("env", str_value("dup")));
            }
            rec(1, i, attrs)
        })
        .collect();
    for (page_choice, cap) in CHOICES.into_iter().flat_map(|c| [(c, 1), (c, 1000)]) {
        for admit in RULES {
            let (got, paths) = whole_block_capped(&records, page_choice, cap, &admit_config(admit));
            let what = format!("{page_choice:?} cap {cap} {admit:?}");
            assert_eq!((paths.listed, paths.general), (0, 1), "{what}");
            assert_eq!(got.overflow_rows, if cap == 1 { 12 } else { 0 }, "{what}");
            let cells = got.batch.cells();
            let y = cells.dyn_columns.iter().find(|c| c.name == "y");
            let y = &y.expect("y").cells;
            assert_eq!(y.len(), 12, "{what}");
            for i in 0..12i64 {
                let value = y.value(i as usize).expect("value");
                match i % 4 {
                    0 => assert_eq!(value, AttrValue::Bytes(vec![(i / 8) as u8, 0xFF])),
                    _ if cap > 1 => assert!(matches!(value, AttrValue::Bytes(_)), "{what} {i}"),
                    2 => assert!(matches!(value, AttrValue::Map(_)), "{what} {i}"),
                    _ => assert_eq!(value, list(i), "{what} {i}"),
                }
            }
            let residuals: Vec<usize> = cells.residual_attrs.iter().map(Vec::len).collect();
            assert_eq!(residuals, [0, 0, 0, 2, 0, 1, 0, 2, 0, 0, 0, 2], "{what}");
            assert_eq!(
                cells.residual_attrs[5],
                vec![("env".to_string(), str_value("dup"))],
                "{what}"
            );
            assert_eq!(
                cells.residual_attrs[7][0],
                ("y".to_string(), list(8)),
                "{what}"
            );
        }
    }
}
