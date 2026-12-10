//! Run-form writer input parity (issue #3853, ADR-3853 run-space input
//! amendment R5): [`RlogWriter::push_runs`] of a sequence of [`RunLogBatch`]es
//! writes the bytes, and the write stats, that [`RlogWriter::push_columnar`] of
//! each batch's [`RunLogBatch::to_columnar`] writes, or fails with the same
//! error.
//!
//! The random cases cross both `PageChoice` values with the compactor's other
//! writer settings, small block, row-group, block-byte and dynamic-column
//! budgets, and one to three batches pushed into one object. Their batches
//! may be non-canonical (equal adjacent runs, duplicate table values,
//! unreferenced entries and sets), may mix run-form and cell-form occurrences
//! of one `(name, type)`, may carry F64 run values with -0.0 and NaN payloads,
//! and get a stream-level column grant from one stream. The fixtures pin the
//! shapes the random cases reach only by chance.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/parity.rs"]
mod parity;

use std::collections::BTreeMap;

use parity::{Settings, T0, first_differing_section, footer_shape, settings_cross, stats_key};
use proptest::prelude::*;
use ravel_logseg::{
    AttrValue, ColumnarLogBatch, DynCells, FieldType, LogRecord, LogStreamId, PageChoice,
    RlogConfig, RlogWriter, RunColumn, RunLogBatch, stream_attrs_bytes,
};

/// Attribute names: `region` is the settings cross's indexed, KEY_IDX and
/// sort key field; `g` is the stream-level grant's name.
const NAMES: [&str; 5] = ["a", "code", "g", "region", "z"];

const STREAMS: [LogStreamId; 3] = parity::STREAMS;

/// Stream 1's blob carries `g` as an I64, which the build grants a column of
/// its own (`stream_level_column_eligible`), so it joins the object-wide
/// column set without any batch carrying it.
fn stream_attrs(stream: usize) -> Vec<u8> {
    let mut resource = vec![(
        "service.name".to_string(),
        AttrValue::Str(format!("svc-{stream}")),
    )];
    if stream == 1 {
        resource.push(("g".to_string(), AttrValue::I64(7)));
    }
    stream_attrs_bytes(&resource, "scope", "1.0", &[])
}

fn rec(stream: usize, ts_ns: i64, body: String, attrs: Vec<(String, AttrValue)>) -> LogRecord {
    LogRecord {
        stream_id: STREAMS[stream],
        stream_attrs: stream_attrs(stream),
        ts_ns,
        observed_ts_ns: ts_ns + 1,
        severity_num: (stream as u8) * 4 + 1,
        severity_text: ["INFO", "WARN", ""][stream].to_string(),
        body,
        trace_id: (stream != 1).then(|| {
            let mut t = [0u8; 16];
            t[..8].copy_from_slice(&ts_ns.to_be_bytes());
            t
        }),
        span_id: None,
        flags: stream as u32,
        attrs,
    }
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

/// The writer settings of one case: a point of the compactor's cross plus
/// the budgets the run tier interacts with.
#[derive(Clone, Debug)]
struct Case {
    settings: Settings,
    block_max_bytes: usize,
    max_dynamic_columns: usize,
    postings_max_distinct: usize,
}

fn writer(c: &Case) -> RlogWriter {
    let s = &c.settings;
    let cfg = RlogConfig {
        zstd_level: s.zstd_level,
        page_choice: s.page_choice,
        group_target_blocks: s.group_target_blocks,
        block_target_records: s.block_target_records,
        block_max_bytes: c.block_max_bytes,
        max_dynamic_columns: c.max_dynamic_columns,
        postings_max_distinct: c.postings_max_distinct,
        ..RlogConfig::default()
    };
    RlogWriter::new(cfg, parity::identity())
        .with_write_version(s.write_version)
        .with_indexed_fields(s.indexed_fields.clone())
        .with_key_index_fields(s.key_index_fields.clone())
        .with_sort_descriptor(s.sort_descriptor.clone(), s.clustering_generation)
        .with_bloom_scope(s.bloom_scope.clone())
}

type Built = Result<(Vec<u8>, parity::StatsKey), String>;

fn finish(w: RlogWriter) -> Built {
    w.finish_compacted_with_stats(1, parity::INPUT_SET_HASH.to_vec(), parity::PART_INDEX)
        .map(|(bytes, stats)| (bytes, stats_key(&stats)))
        .map_err(|e| e.to_string())
}

fn write_runs(c: &Case, batches: &[RunLogBatch]) -> Built {
    let mut w = writer(c);
    for b in batches {
        w.push_runs(b.clone()).map_err(|e| e.to_string())?;
    }
    finish(w)
}

fn write_expanded(c: &Case, batches: &[RunLogBatch]) -> Built {
    let mut w = writer(c);
    for b in batches {
        let cells = b.to_columnar().expect("expansion");
        w.push_columnar(cells).map_err(|e| e.to_string())?;
    }
    finish(w)
}

/// Asserts both arms agree; returns the run arm's result.
fn assert_parity(c: &Case, batches: &[RunLogBatch]) -> Result<Built, String> {
    let runs = write_runs(c, batches);
    let cells = write_expanded(c, batches);
    match (&runs, &cells) {
        (Ok((rb, rs)), Ok((cb, cs))) => {
            if rb != cb {
                return Err(format!(
                    "bytes differ: first differing section {}, case {c:?}",
                    first_differing_section(cb, rb)
                ));
            }
            if rs != cs {
                return Err(format!(
                    "write stats differ: runs {rs:?} cells {cs:?}, case {c:?}"
                ));
            }
        }
        (Err(re), Err(ce)) if re == ce => {}
        (r, e) => {
            return Err(format!(
                "outcomes differ: runs {:?} cells {:?}, case {c:?}",
                r.as_ref().map(|_| ()),
                e.as_ref().map(|_| ())
            ));
        }
    }
    Ok(runs)
}

/// One generated batch: rows `(stream, ts offset, attrs)`, the run columns'
/// table values, sets as `(column pick, entry pick)` lists, runs as
/// `(length, set pick)`, and whether the cell tier is dictionary-shaped.
/// One generated row: its stream, its ts offset, and its attributes as
/// `(name pick, value)`.
type RowSpec = (usize, i64, Vec<(usize, AttrValue)>);

#[derive(Clone, Debug)]
struct BatchSpec {
    rows: Vec<RowSpec>,
    tables: Vec<(usize, AttrValue)>,
    sets: Vec<Vec<(usize, usize)>>,
    runs: Vec<(usize, usize)>,
    dicts: bool,
}

/// The run batch `spec` describes. Run columns are the distinct
/// `(name, type)`s of `tables`, each table in generation order, so a value
/// may repeat and an entry may go unreferenced. A row's attribute whose
/// `(name, type)` its run's set lists is left out, so no row carries one
/// `(name, type)` in both tiers.
fn build(spec: &BatchSpec) -> RunLogBatch {
    let mut by_key: BTreeMap<(String, u8), Vec<AttrValue>> = BTreeMap::new();
    for (name, v) in &spec.tables {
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
    let keys: Vec<(String, u8)> = by_key.keys().cloned().collect();

    let mut pairs: Vec<(u32, u32)> = Vec::new();
    let mut set_ends = vec![0u32];
    let mut listed: Vec<Vec<usize>> = vec![Vec::new()];
    if !columns.is_empty() {
        for set in &spec.sets {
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
            listed.push(seen);
        }
    }

    let n = spec.rows.len();
    let mut run_sets = Vec::new();
    let mut run_ends = Vec::new();
    let mut at = 0;
    for &(len, set) in &spec.runs {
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
    for (row, (stream, dt, attrs)) in spec.rows.iter().enumerate() {
        while run_ends[run] as usize <= row {
            run += 1;
        }
        let set = &listed[run_sets[run] as usize];
        let kept: Vec<(String, AttrValue)> = attrs
            .iter()
            .filter(|(name, v)| {
                let k = (NAMES[*name].to_string(), field_type(v).to_u8());
                !set.iter().any(|&c| keys[c] == k)
            })
            .map(|(name, v)| (NAMES[*name].to_string(), v.clone()))
            .collect();
        records.push(rec(*stream, T0 + dt, format!("row {row}"), kept));
    }
    let mut cells = ColumnarLogBatch::try_from_records(&records).expect("cell tier");
    if spec.dicts {
        cells = cells.with_dictionaries();
    }
    RunLogBatch::new(cells, columns, pairs, set_ends, run_sets, run_ends)
        .expect("generated batch is valid")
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
        3 => "[a-c]{0,2}".prop_map(AttrValue::Str),
        1 => "[a-c]{40,60}".prop_map(AttrValue::Str),
        2 => (-2i64..3).prop_map(AttrValue::I64),
        1 => arb_f64().prop_map(AttrValue::F64),
        1 => any::<bool>().prop_map(AttrValue::Bool),
        1 => prop::collection::vec(0u8..3, 0..3).prop_map(AttrValue::Bytes),
    ];
    prop_oneof![
        6 => leaf.clone(),
        1 => prop::collection::vec(leaf.clone(), 0..3).prop_map(AttrValue::List),
        1 => prop::collection::vec(("[xy]", leaf), 0..3).prop_map(AttrValue::Map),
    ]
}

fn arb_batch() -> impl Strategy<Value = BatchSpec> {
    (
        prop::collection::vec(
            (
                0usize..3,
                0..3 * parity::HOUR,
                prop::collection::vec((0..NAMES.len(), arb_value()), 0..4),
            ),
            0..40,
        ),
        prop::collection::vec((0..NAMES.len(), arb_value()), 0..10),
        prop::collection::vec(
            prop::collection::vec((any::<usize>(), any::<usize>()), 0..4),
            0..5,
        ),
        prop::collection::vec((1usize..9, any::<usize>()), 1..12),
        any::<bool>(),
    )
        .prop_map(|(rows, tables, sets, runs, dicts)| BatchSpec {
            rows,
            tables,
            sets,
            runs,
            dicts,
        })
}

const BLOCK_TARGETS: [usize; 5] = [1, 2, 3, 7, 1024];
const GROUP_TARGETS: [usize; 3] = [1, 2, 32];
const BLOCK_MAX_BYTES: [usize; 3] = [300, 1_500, 8 << 20];
const MAX_DYNAMIC_COLUMNS: [usize; 5] = [1, 2, 3, 5, 1000];

/// Random cases. Each writes two objects.
const CASES: u32 = 512;

#[derive(Debug, Default)]
struct Tally {
    compared: u32,
    both_failed: u32,
    with_run_cells: u32,
    multi_block: u32,
    overflowed: u32,
}

/// Random batches, both arms, under a random settings point. At least 90% of
/// cases must reach the byte comparison, and the run must include run cells
/// in objects of several blocks and objects whose column budget overflowed.
#[test]
fn random_run_batches_write_the_expanded_objects() {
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
        prop::collection::vec(arb_batch(), 1..4),
        any::<prop::sample::Index>(),
        prop::sample::select(BLOCK_TARGETS.to_vec()),
        prop::sample::select(GROUP_TARGETS.to_vec()),
        prop::sample::select(BLOCK_MAX_BYTES.to_vec()),
        prop::sample::select(MAX_DYNAMIC_COLUMNS.to_vec()),
        any::<bool>(),
    );
    let run = runner.run(
        &strategy,
        |(specs, pick, block_target, group_target, block_max_bytes, max_cols, estimated)| {
            let case = Case {
                settings: Settings {
                    block_target_records: block_target,
                    group_target_blocks: group_target,
                    page_choice: if estimated {
                        PageChoice::Estimated
                    } else {
                        PageChoice::Exhaustive
                    },
                    ..cross[pick.index(cross.len())].clone()
                },
                block_max_bytes,
                max_dynamic_columns: max_cols,
                postings_max_distinct: RlogConfig::default().postings_max_distinct,
            };
            let batches: Vec<RunLogBatch> = specs.iter().map(build).collect();
            let built = assert_parity(&case, &batches).map_err(TestCaseError::fail)?;
            let run_cells = batches.iter().any(has_run_cells);
            let mut t = tally.borrow_mut();
            match built {
                Ok((bytes, stats)) => {
                    t.compared += 1;
                    if run_cells {
                        t.with_run_cells += 1;
                        let (blocks, _) = footer_shape(&bytes).map_err(TestCaseError::fail)?;
                        if blocks > 1 {
                            t.multi_block += 1;
                        }
                        if stats.6 > 0 {
                            t.overflowed += 1;
                        }
                    }
                }
                Err(_) => t.both_failed += 1,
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
    assert!(t.with_run_cells * 2 >= t.compared, "{t:?}");
    assert!(t.multi_block > 0, "{t:?}");
    assert!(t.overflowed > 0, "{t:?}");
}

/// Whether some row of `b` carries a run-form cell.
fn has_run_cells(b: &RunLogBatch) -> bool {
    (0..b.num_runs()).any(|k| b.run(k).is_some_and(|(_, s)| !b.set(s as usize).is_empty()))
}

// ---- fixtures -------------------------------------------------------------

fn settings(page_choice: PageChoice) -> Case {
    let base = settings_cross()
        .into_iter()
        .find(|s| {
            s.indexed_fields == ["region".to_string()]
                && !s.key_index_fields.is_empty()
                && s.sort_descriptor.is_none()
                && s.page_choice == page_choice
                && s.zstd_level == 3
        })
        .expect("settings point");
    Case {
        settings: Settings {
            block_target_records: 4,
            group_target_blocks: 2,
            ..base
        },
        block_max_bytes: 8 << 20,
        max_dynamic_columns: 1000,
        postings_max_distinct: RlogConfig::default().postings_max_distinct,
    }
}

fn str_column(name: &str, values: &[&str]) -> RunColumn {
    let values: Vec<AttrValue> = values
        .iter()
        .map(|v| AttrValue::Str(v.to_string()))
        .collect();
    RunColumn::new(
        name.into(),
        DynCells::from_values(FieldType::Str, &values).unwrap(),
    )
}

fn cells_of(records: &[LogRecord], dicts: bool) -> ColumnarLogBatch {
    let b = ColumnarLogBatch::try_from_records(records).expect("cells");
    if dicts { b.with_dictionaries() } else { b }
}

/// The parity of `batches` under both page choices, each pushed into one
/// object; returns the Exhaustive object's bytes and stats.
fn both_choices(mut case: Case, batches: &[RunLogBatch]) -> (Vec<u8>, parity::StatsKey) {
    let mut first = None;
    for choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
        case.settings.page_choice = choice;
        let built = assert_parity(&case, batches).unwrap_or_else(|e| panic!("{e}"));
        let built = built.unwrap_or_else(|e| panic!("both arms failed: {e}"));
        first.get_or_insert(built);
    }
    first.expect("two choices")
}

/// `region` is run-form on stream 0's rows and cell-form on stream 2's, in
/// one batch and across two, with and without dictionaries.
#[test]
fn a_name_run_form_in_one_stream_and_cell_form_in_another() {
    for dicts in [false, true] {
        for choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
            let mut records = Vec::new();
            for i in 0..6 {
                records.push(rec(0, T0 + i, format!("s0 {i}"), vec![]));
            }
            for i in 0..6 {
                records.push(rec(
                    2,
                    T0 + i,
                    format!("s2 {i}"),
                    vec![(
                        "region".to_string(),
                        AttrValue::Str(["eu", "us"][i as usize % 2].to_string()),
                    )],
                ));
            }
            let batch = RunLogBatch::new(
                cells_of(&records, dicts),
                vec![str_column("region", &["ap"])],
                vec![(0, 0)],
                vec![0, 1],
                vec![1, 0],
                vec![6, 12],
            )
            .expect("batch");
            let (bytes, _) = both_choices(settings(choice), std::slice::from_ref(&batch));
            assert!(footer_shape(&bytes).expect("shape").0 > 1);

            let second = RunLogBatch::from_cells(cells_of(&records[6..], dicts)).expect("cells");
            let first = RunLogBatch::new(
                cells_of(&records[..6], dicts),
                vec![str_column("region", &["ap"])],
                vec![(0, 0)],
                vec![0, 1],
                vec![1],
                vec![6],
            )
            .expect("first batch");
            both_choices(settings(choice), &[first, second]);
        }
    }
}

/// Run column `z` fits the two-column budget within its own batch; once the
/// second batch's `b` and stream 1's granted `g` join the object-wide set,
/// `z` sorts past the budget and folds into `attrs_raw`.
#[test]
fn a_run_column_falls_past_the_budget_only_once_every_batch_is_counted() {
    let mut case = settings(PageChoice::Exhaustive);
    case.max_dynamic_columns = 2;
    let first: Vec<LogRecord> = (0..5)
        .map(|i| rec(0, T0 + i, format!("z {i}"), vec![]))
        .collect();
    let second: Vec<LogRecord> = (0..5)
        .map(|i| {
            rec(
                1,
                T0 + i,
                format!("b {i}"),
                vec![("b".to_string(), AttrValue::Str(format!("v{i}")))],
            )
        })
        .collect();
    let runs = RunLogBatch::new(
        cells_of(&first, false),
        vec![str_column("z", &["zz"])],
        vec![(0, 0)],
        vec![0, 1],
        vec![1],
        vec![5],
    )
    .expect("run batch");
    let cells = RunLogBatch::from_cells(cells_of(&second, false)).expect("cell batch");

    let (_, alone) = both_choices(case.clone(), std::slice::from_ref(&runs));
    assert_eq!((alone.5, alone.6), (1, 0), "z alone: used, overflowed");
    let (_, joined) = both_choices(case, &[runs, cells]);
    assert_eq!(
        (joined.5, joined.6),
        (2, 1),
        "z past b and g: used, overflowed"
    );
}

/// F64 run values -0.0, +0.0 and three NaN payloads, numeric columns NumStat
/// folds, next to cell-form values of the same column in other runs.
#[test]
fn negative_zero_and_nan_payloads_in_run_values() {
    let floats = [
        -0.0,
        0.0,
        f64::NAN,
        f64::from_bits(0x7FF8_0000_0000_0001),
        f64::from_bits(0xFFF0_0000_0000_0002),
    ];
    let column = RunColumn::new(
        "a".into(),
        DynCells::from_values(
            FieldType::F64,
            &floats
                .iter()
                .map(|&f| AttrValue::F64(f))
                .collect::<Vec<_>>(),
        )
        .unwrap(),
    );
    let records: Vec<LogRecord> = (0..20)
        .map(|i| {
            let attrs = if i % 5 == 4 {
                vec![("a".to_string(), AttrValue::F64(-0.0))]
            } else {
                vec![]
            };
            rec((i % 2) as usize, T0 + i, format!("f {i}"), attrs)
        })
        .collect();
    let mut set_ends = vec![0];
    let mut pairs = Vec::new();
    for e in 0..floats.len() as u32 {
        pairs.push((0, e));
        set_ends.push(pairs.len() as u32);
    }
    // Runs of 4 rows naming sets 1..=5 in turn, each followed by a one-row
    // run of set 0 where the row's own cell sits.
    let mut run_sets = Vec::new();
    let mut run_ends = Vec::new();
    for k in 0..4u32 {
        run_sets.extend([1 + k % 5, 0]);
        run_ends.extend([k * 5 + 4, k * 5 + 5]);
    }
    let batch = RunLogBatch::new(
        cells_of(&records, false),
        vec![column],
        pairs,
        set_ends,
        run_sets,
        run_ends,
    )
    .expect("batch");
    let mut case = settings(PageChoice::Exhaustive);
    case.settings.block_target_records = 3;
    both_choices(case, &[batch]);
}

/// Equal adjacent runs, duplicate table values, unreferenced entries and
/// sets, and runs naming 256 and 300 distinct set ids, at and past the
/// per-batch cap of 256 (ADR-3853 R6). Set ids 1 to `sets` hold one entry
/// each and the runs name every one of them but set 2; set `sets + 1` is
/// unreferenced.
#[test]
fn non_canonical_batches_at_and_past_the_set_cap() {
    for sets in [257usize, 301] {
        let n = sets * 2;
        let records: Vec<LogRecord> = (0..n)
            .map(|i| rec(i % 3, T0 + (i as i64 % 97), format!("n {i}"), vec![]))
            .collect();
        let values: Vec<String> = (0..sets).map(|i| format!("v{}", i % (sets / 2))).collect();
        let mut table: Vec<&str> = values.iter().map(String::as_str).collect();
        table.push("unreferenced");
        let column = str_column("region", &table);
        let mut pairs = Vec::new();
        let mut set_ends = vec![0u32];
        for e in 0..sets as u32 {
            pairs.push((0, e));
            set_ends.push(pairs.len() as u32);
        }
        // An unreferenced set, then runs of two rows each, the first two
        // runs naming the same set (equal adjacent runs).
        pairs.push((0, 0));
        set_ends.push(pairs.len() as u32);
        let mut run_sets = Vec::new();
        let mut run_ends = Vec::new();
        for k in 0..sets as u32 {
            run_sets.push(if k == 1 { 1 } else { 1 + k });
            run_ends.push(2 * (k + 1));
        }
        let batch = RunLogBatch::new(
            cells_of(&records, true),
            vec![column],
            pairs,
            set_ends,
            run_sets,
            run_ends,
        )
        .expect("batch");
        let named: std::collections::BTreeSet<u32> = (0..batch.num_runs())
            .filter_map(|k| batch.run(k))
            .map(|(_, set)| set)
            .collect();
        assert_eq!(named.len(), sets - 1);
        let mut case = settings(PageChoice::Exhaustive);
        case.settings.block_target_records = 64;
        both_choices(case, &[batch]);
    }
}

/// A 100-byte run value adds 102 to every row's block-size estimate, not to
/// the run's first row only: rows estimate 40 + body (3 or 4) + severity
/// text (4) + 102, 149 or 150 bytes, so a 1,000-byte block takes six rows and
/// 30 rows cut into exactly five blocks.
#[test]
fn set_bytes_feed_every_row_of_the_block_cut_estimate() {
    let records: Vec<LogRecord> = (0..30)
        .map(|i| rec(0, T0 + i, format!("e {i}"), vec![]))
        .collect();
    let long = "x".repeat(100);
    let batch = RunLogBatch::new(
        cells_of(&records, false),
        vec![str_column("a", &[long.as_str()])],
        vec![(0, 0)],
        vec![0, 1],
        vec![1],
        vec![30],
    )
    .expect("batch");
    let mut case = settings(PageChoice::Exhaustive);
    case.settings.block_target_records = 1024;
    case.block_max_bytes = 1_000;
    let (bytes, _) = both_choices(case, &[batch]);
    assert_eq!(footer_shape(&bytes).expect("shape").0, 5);
}

/// Whether column `column_id` of `object` stores a row-group dictionary page
/// in some row group.
fn has_group_dict(object: &[u8], column_id: u32) -> bool {
    use ravel_logseg::encoding::Enc;
    use ravel_logseg::footer::{kind, open};
    use ravel_logseg::page_dir::PageDir;
    let ftr = open(object).expect("open");
    let desc = ftr.section(kind::PAGE_DIR).expect("PAGE_DIR");
    let bytes =
        ravel_logseg::read_section(object, desc, &RlogConfig::default()).expect("read PAGE_DIR");
    let dir = PageDir::decode(&bytes).expect("decode PAGE_DIR");
    dir.groups.iter().any(|g| {
        g.chunks
            .iter()
            .filter(|c| c.column_id == column_id)
            .any(|c| c.pages.iter().any(|p| p.enc == Enc::DictPage))
    })
}

/// The run column's group dictionary under budget `budget`: 100 rows of one
/// stream in ten blocks of ten, every block one run of one of two 20-byte
/// values.
fn group_dict_object(budget: usize) -> Vec<u8> {
    let records: Vec<LogRecord> = (0..100)
        .map(|i| rec(0, T0 + i, "b".to_string(), vec![]))
        .collect();
    let left = "l".repeat(20);
    let right = "r".repeat(20);
    let batch = RunLogBatch::new(
        cells_of(&records, false),
        vec![str_column("a", &[left.as_str(), right.as_str()])],
        vec![(0, 0), (0, 1)],
        vec![0, 1, 2],
        (0..10).map(|k| 1 + k % 2).collect(),
        (1..=10).map(|k| k * 10).collect(),
    )
    .expect("batch");
    let mut case = settings(PageChoice::Exhaustive);
    case.settings.block_target_records = 10;
    case.settings.group_target_blocks = 32;
    case.block_max_bytes = budget;
    both_choices(case, &[batch]).0
}

/// Run-form rows charge the row-group dictionary budget four id bytes per
/// row, as their expansion does. Per block of ten rows, the constant
/// severity text `INFO` and body `b` charge 40 id bytes each (plus 4 and 1
/// bytes of value once), and `a` 40 id bytes plus 20 per new value: 145
/// bytes after block 1, 285 after block 2, 120 more per block after that.
/// The columns are charged in column id order, `a` last. At a 1,000-byte
/// budget block 8 takes the total from 885 to 965 through severity text and
/// body, and `a`'s 40 to 1,005: `a` is the column that crosses the budget,
/// and keeps its per-block pages, while the other two stay under it with
/// `a`'s bytes freed. Charged once per run, four bytes per block, `a` would
/// stay far under the budget and keep a group dictionary. With the budget
/// out of reach it keeps one.
#[test]
fn run_rows_charge_the_group_dictionary_budget_per_row() {
    use ravel_logseg::record::{COL_BODY, COL_SEVERITY_TEXT, FIRST_DYNAMIC_COL};
    let column_a = FIRST_DYNAMIC_COL;
    let tight = group_dict_object(1_000);
    assert!(!has_group_dict(&tight, column_a));
    assert!(has_group_dict(&tight, COL_BODY));
    assert!(has_group_dict(&tight, COL_SEVERITY_TEXT));
    assert!(has_group_dict(&group_dict_object(8 << 20), column_a));
}

// ---- constant slots stamped once per set (RS-L4) ---------------------------

fn typed_column(name: &str, ft: FieldType, values: &[AttrValue]) -> RunColumn {
    RunColumn::new(name.into(), DynCells::from_values(ft, values).unwrap())
}

/// One set per entry of run column 0: set `k` (from 1) names entry `k - 1`.
fn one_set_per_entry(entries: u32) -> (Vec<(u32, u32)>, Vec<u32>) {
    let pairs: Vec<(u32, u32)> = (0..entries).map(|e| (0, e)).collect();
    let set_ends: Vec<u32> = (0..=entries).collect();
    (pairs, set_ends)
}

/// `region` (indexed, KEY_IDX) is run-form on stream 0's rows and reaches
/// stream 2's rows only as a residual attribute, so it folds into
/// `attrs_raw` there and its slot is stamped row by row everywhere. Run rows
/// 0 to 3 also carry a residual `region`, which overrides their run value,
/// and fill or end a four-row block whichever stream sorts first: a constant
/// stamp there would add the run value's term to a block without it.
#[test]
fn a_name_run_form_in_one_stream_and_overflowed_in_another() {
    for dicts in [false, true] {
        let mut records = Vec::new();
        for i in 0..6 {
            records.push(rec(0, T0 + i, format!("s0 {i}"), vec![]));
        }
        for i in 0..6 {
            records.push(rec(2, T0 + i, format!("s2 {i}"), vec![]));
        }
        let mut cells = cells_of(&records, dicts);
        for (row, extras) in cells.residual_attrs.iter_mut().enumerate() {
            if row != 4 && row != 5 {
                extras.push((
                    "region".to_string(),
                    AttrValue::Str(["eu", "us"][row % 2].to_string()),
                ));
            }
        }
        let batch = RunLogBatch::new(
            cells,
            vec![str_column("region", &["ap"])],
            vec![(0, 0)],
            vec![0, 1],
            vec![1, 0],
            vec![6, 12],
        )
        .expect("batch");
        let (bytes, _) = both_choices(settings(PageChoice::Exhaustive), &[batch]);
        assert!(footer_shape(&bytes).expect("shape").0 > 1);
    }
}

/// Stream 0's resource carries `region = "seed"` (indexed, KEY_IDX) and
/// `a = 1` (NumStat). Rows 0-3 and 12-15 override both from the run tier
/// (`region = "ap"`, `a = 2`); rows 4-7 keep the stream values; rows 8-11
/// override `region` cell-form (`"eu"`) and row 9 also overrides `code`
/// (stream value 5, run value 9) cell-form. `region` and `code` have a cell-form
/// occurrence, so their slots are stamped row by row; `a` has none, so it is
/// stamped once per (set, stream, block) and its stream value overridden on
/// the run rows only. With four rows per block, block 2 holds only the
/// cell-form override rows: a constant stamp of `region` there would add the
/// stream's `"seed"` term to that block.
#[test]
fn a_record_overriding_the_stream_value_on_some_rows() {
    let blob = stream_attrs_bytes(
        &[
            ("service.name".to_string(), AttrValue::Str("svc-0".into())),
            ("region".to_string(), AttrValue::Str("seed".into())),
            ("a".to_string(), AttrValue::I64(1)),
            ("code".to_string(), AttrValue::I64(5)),
        ],
        "scope",
        "1.0",
        &[],
    );
    for dicts in [false, true] {
        let records: Vec<LogRecord> = (0..16)
            .map(|i| {
                let mut attrs = Vec::new();
                if (8..12).contains(&i) {
                    attrs.push(("region".to_string(), AttrValue::Str("eu".into())));
                }
                if i == 9 {
                    attrs.push(("code".to_string(), AttrValue::I64(11)));
                }
                let mut r = rec(0, T0 + i, format!("o {i}"), attrs);
                r.stream_attrs = blob.clone();
                r
            })
            .collect();
        let batch = RunLogBatch::new(
            cells_of(&records, dicts),
            vec![
                typed_column("a", FieldType::I64, &[AttrValue::I64(2)]),
                typed_column("code", FieldType::I64, &[AttrValue::I64(9)]),
                str_column("region", &["ap"]),
            ],
            vec![(0, 0), (1, 0), (2, 0)],
            vec![0, 3],
            vec![1, 0, 1],
            vec![4, 12, 16],
        )
        .expect("batch");
        // Without KEY_IDX first, so a stray term is the first section to
        // differ rather than a stray key.
        for key_index in [false, true] {
            let mut case = settings(PageChoice::Exhaustive);
            if !key_index {
                case.settings.key_index_fields.clear();
            }
            let (bytes, _) = both_choices(case, std::slice::from_ref(&batch));
            assert_eq!(footer_shape(&bytes).expect("shape").0, 4);
        }
    }
}

/// F64 run column `f` and I64 run column `code`, run-form only, so their
/// slots are stamped once per (set, stream, block) and every row of a run
/// takes the winner: -0.0, +0.0 and three NaN payloads over two streams,
/// each stream ending in a four-row set 0 run whose rows count in the
/// NumStat `null_count`. With four-row blocks, each stream's first block
/// holds set 1, set 2 and set 1 again, and set 1 recurs in a later block.
#[test]
fn negative_zero_and_nan_in_a_run_column_feeding_numstat() {
    let floats = [
        -0.0,
        0.0,
        f64::NAN,
        f64::from_bits(0x7FF8_0000_0000_0001),
        f64::from_bits(0xFFF0_0000_0000_0002),
    ];
    let f_values: Vec<AttrValue> = floats.iter().map(|&f| AttrValue::F64(f)).collect();
    let code_values: Vec<AttrValue> = (0..floats.len() as i64).map(AttrValue::I64).collect();
    let records: Vec<LogRecord> = (0..40)
        .map(|i| rec((i / 20) as usize, T0 + i, format!("f {i}"), vec![]))
        .collect();
    let mut pairs = Vec::new();
    let mut set_ends = vec![0u32];
    for e in 0..floats.len() as u32 {
        pairs.extend([(0, e), (1, e)]);
        set_ends.push(pairs.len() as u32);
    }
    // Per stream of 20 rows: `(set, rows)` runs, ending at row 16, then a
    // four-row run of set 0.
    let mut run_sets = Vec::new();
    let mut run_ends = Vec::new();
    for stream in 0..2u32 {
        let mut end = stream * 20;
        for (set, rows) in [(1u32, 1u32), (2, 2), (1, 1), (3, 3), (4, 3), (5, 3), (1, 3)] {
            end += rows;
            run_sets.push(set);
            run_ends.push(end);
        }
        run_sets.push(0);
        run_ends.push(stream * 20 + 20);
    }
    for dicts in [false, true] {
        let batch = RunLogBatch::new(
            cells_of(&records, dicts),
            vec![
                typed_column("code", FieldType::I64, &code_values),
                typed_column("f", FieldType::F64, &f_values),
            ],
            pairs.clone(),
            set_ends.clone(),
            run_sets.clone(),
            run_ends.clone(),
        )
        .expect("batch");
        both_choices(settings(PageChoice::Exhaustive), &[batch]);
    }
}

/// `region`, indexed and run-form only, takes `distinct` values in runs of
/// two rows, each value twice; the POSTINGS cap is three distinct terms.
/// Three values stay under it; four cross it, in the block that meets the
/// fourth, and the field is reported capped.
#[test]
fn a_run_form_term_past_the_postings_cap() {
    for (distinct, capped) in [(3u32, 0u32), (4, 1)] {
        let values: Vec<String> = (0..distinct).map(|v| format!("r{v}")).collect();
        let table: Vec<&str> = values.iter().map(String::as_str).collect();
        let rows = 4 * distinct as usize;
        let records: Vec<LogRecord> = (0..rows)
            .map(|i| rec(0, T0 + i as i64, format!("p {i}"), vec![]))
            .collect();
        let (pairs, set_ends) = one_set_per_entry(distinct);
        let run_sets: Vec<u32> = (0..2 * distinct).map(|k| 1 + k % distinct).collect();
        let run_ends: Vec<u32> = (1..=2 * distinct).map(|k| 2 * k).collect();
        let batch = RunLogBatch::new(
            cells_of(&records, false),
            vec![str_column("region", &table)],
            pairs,
            set_ends,
            run_sets,
            run_ends,
        )
        .expect("batch");
        let mut case = settings(PageChoice::Exhaustive);
        case.postings_max_distinct = 3;
        let (_, stats) = both_choices(case, &[batch]);
        assert_eq!(stats.0, capped, "capped fields at {distinct} terms");
        let expected_total = if capped == 0 { u64::from(distinct) } else { 0 };
        assert_eq!(stats.3, expected_total, "distinct terms at {distinct}");
    }
}
