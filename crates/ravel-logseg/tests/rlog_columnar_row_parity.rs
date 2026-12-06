//! Row and columnar write-path parity under every writer setting the RLOG
//! compactor applies (issue #4906). `ravel-maintain`'s `build_writer` sets the
//! zstd level, page choice, blocks per row group and records per block on an
//! otherwise default [`RlogConfig`], then the write version, the POSTINGS and
//! KEY_IDX fields, the sort descriptor with its clustering generation and the
//! bloom scope, and finishes with `finish_compacted_with_stats`. Each case here
//! builds one object from [`RlogWriter::push`] of every record and the same
//! object from [`RlogWriter::push_columnar`] (one batch, and two batches), and
//! asserts the bytes are identical.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use proptest::prelude::*;
use ravel_logseg::footer::{SortBucketWidth, SortKeyColumn, SortKeyType, WriteVersion, kind, open};
use ravel_logseg::key_index::KeyType;
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::skip_index::SkipIndex;
use ravel_logseg::writer::WriteStats;
use ravel_logseg::{
    AttrValue, BloomScope, ColumnarLogBatch, LogRecord, LogStreamId, ObjectIdentity, PageChoice,
    RlogConfig, RlogWriter, SortDescriptor, read_section, stream_attrs_bytes,
};

const HOUR: i64 = 3_600_000_000_000;
const T0: i64 = 472_222 * HOUR;
const GENERATION: u64 = 7;
const INPUT_SET_HASH: [u8; 32] = [0x5A; 32];
const PART_INDEX: u32 = 2;

/// Three streams, with ids deliberately not in first-seen order.
const STREAMS: [LogStreamId; 3] = [
    LogStreamId([0x33; 16]),
    LogStreamId([0x11; 16]),
    LogStreamId([0x22; 16]),
];

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0xC9; 16],
        shard: 9,
        writer_id: [0x9C; 16],
        writer_epoch: 4,
        writer_seq: 41,
    }
}

fn stream_attrs(stream: usize) -> Vec<u8> {
    stream_attrs_bytes(
        &[(
            "service.name".to_string(),
            AttrValue::Str(format!("svc-{stream}")),
        )],
        "scope",
        "1.0",
        &[],
    )
}

/// One point of the compactor's settings cross.
#[derive(Clone, Debug)]
struct Settings {
    zstd_level: i32,
    page_choice: PageChoice,
    group_target_blocks: usize,
    block_target_records: usize,
    write_version: WriteVersion,
    indexed_fields: Vec<String>,
    key_index_fields: Vec<(String, KeyType)>,
    sort_descriptor: Option<SortDescriptor>,
    clustering_generation: u64,
    bloom_scope: BloomScope,
}

/// Every write version the compactor can select: the build's supported window.
fn write_versions() -> Vec<WriteVersion> {
    #[cfg(not(feature = "format-drill"))]
    let versions = vec![WriteVersion::CURRENT];
    #[cfg(feature = "format-drill")]
    let versions = vec![
        WriteVersion::CURRENT,
        WriteVersion::new(ravel_logseg::footer::VERSION_DRILL).expect("drill version in window"),
    ];
    versions
}

fn region_key() -> SortDescriptor {
    SortDescriptor {
        bucket_width: SortBucketWidth::OneHour,
        key_columns: vec![SortKeyColumn {
            name: "region".to_string(),
            ty: SortKeyType::Str,
        }],
    }
}

/// The full settings cross (issue #4906 deliverable 1).
fn settings_cross() -> Vec<Settings> {
    let default = RlogConfig::default();
    let indexed: [Vec<String>; 3] = [
        vec![],
        vec!["region".to_string()],
        vec!["absent.field".to_string()],
    ];
    let key_index: [Vec<(String, KeyType)>; 2] =
        [vec![], vec![("region".to_string(), KeyType::Str)]];
    let sort: [(Option<SortDescriptor>, u64); 3] = [
        (None, 0),
        (None, GENERATION),
        (Some(region_key()), GENERATION),
    ];
    let blooms = [
        BloomScope::All,
        BloomScope::Undeclared {
            declared: vec!["region".to_string()],
        },
        BloomScope::Text,
    ];
    let mut out = Vec::new();
    for zstd_level in [1, 3] {
        for page_choice in [PageChoice::Exhaustive, PageChoice::Estimated] {
            for group_target_blocks in [1, default.group_target_blocks] {
                for block_target_records in [1024, default.block_target_records] {
                    for write_version in write_versions() {
                        for indexed_fields in &indexed {
                            for key_index_fields in &key_index {
                                for (sort_descriptor, clustering_generation) in &sort {
                                    for bloom_scope in &blooms {
                                        out.push(Settings {
                                            zstd_level,
                                            page_choice,
                                            group_target_blocks,
                                            block_target_records,
                                            write_version,
                                            indexed_fields: indexed_fields.clone(),
                                            key_index_fields: key_index_fields.clone(),
                                            sort_descriptor: sort_descriptor.clone(),
                                            clustering_generation: *clustering_generation,
                                            bloom_scope: bloom_scope.clone(),
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    out
}

/// The writer `build_writer` in `ravel-maintain` builds, before any push.
fn writer(s: &Settings) -> RlogWriter {
    let cfg = RlogConfig {
        zstd_level: s.zstd_level,
        page_choice: s.page_choice,
        group_target_blocks: s.group_target_blocks,
        block_target_records: s.block_target_records,
        ..RlogConfig::default()
    };
    RlogWriter::new(cfg, identity())
        .with_write_version(s.write_version)
        .with_indexed_fields(s.indexed_fields.clone())
        .with_key_index_fields(s.key_index_fields.clone())
        .with_sort_descriptor(s.sort_descriptor.clone(), s.clustering_generation)
        .with_bloom_scope(s.bloom_scope.clone())
}

/// Every `WriteStats` field, named so a field added later fails to compile
/// here until it is compared. The `stage-timing` fields are wall-clock and
/// differ between any two builds, so they are named and dropped.
type StatsKey = (u32, u64, u32, u64, u32, u32, u32);

fn stats_key(s: &WriteStats) -> StatsKey {
    let WriteStats {
        postings_capped_fields,
        postings_bytes,
        postings_indexed_fields,
        postings_distinct_total,
        postings_distinct_max,
        dynamic_columns_used,
        dynamic_columns_overflowed,
        #[cfg(feature = "stage-timing")]
            bloom_total_ns: _,
        #[cfg(feature = "stage-timing")]
            bloom_blocks: _,
    } = *s;
    (
        postings_capped_fields,
        postings_bytes,
        postings_indexed_fields,
        postings_distinct_total,
        postings_distinct_max,
        dynamic_columns_used,
        dynamic_columns_overflowed,
    )
}

type Built = Result<(Vec<u8>, StatsKey), String>;

fn finish(w: RlogWriter) -> Built {
    w.finish_compacted_with_stats(1, INPUT_SET_HASH.to_vec(), PART_INDEX)
        .map(|(bytes, stats)| (bytes, stats_key(&stats)))
        .map_err(|e| e.to_string())
}

fn write_rows(s: &Settings, records: &[LogRecord]) -> Built {
    let mut w = writer(s);
    for r in records {
        w.push(r.clone()).map_err(|e| e.to_string())?;
    }
    finish(w)
}

/// The test's record-to-batch conversion: the library's own
/// [`ColumnarLogBatch::from_records`].
fn to_batch(records: &[LogRecord]) -> ColumnarLogBatch {
    ColumnarLogBatch::from_records(records)
}

/// The columnar path over `records` cut at each of `cuts`, one batch per
/// piece. An empty piece is still pushed: the writer accepts and drops it.
fn write_columnar(s: &Settings, records: &[LogRecord], cuts: &[usize]) -> Built {
    let mut w = writer(s);
    let mut start = 0;
    for &cut in cuts.iter().chain(std::iter::once(&records.len())) {
        w.push_columnar(to_batch(&records[start..cut]))
            .map_err(|e| e.to_string())?;
        start = cut;
    }
    finish(w)
}

/// The name of a footer section kind.
fn kind_name(k: u32) -> String {
    match k {
        kind::STREAM_DIR => "STREAM_DIR".into(),
        kind::FIELD_DIR => "FIELD_DIR".into(),
        kind::BLOCKS => "BLOCKS".into(),
        kind::SKIP_IDX => "SKIP_IDX".into(),
        kind::BLOOM => "BLOOM".into(),
        kind::POSTINGS => "POSTINGS".into(),
        kind::PAGE_DIR => "PAGE_DIR".into(),
        kind::KEY_IDX => "KEY_IDX".into(),
        other => format!("kind {other}"),
    }
}

/// The first section, in footer order, whose descriptor or bytes differ
/// between two objects, or `footer` when every section matches and the
/// difference is in the footer or trailer.
fn first_differing_section(row: &[u8], col: &[u8]) -> String {
    let (Ok(a), Ok(b)) = (open(row), open(col)) else {
        return "footer (one object does not open)".into();
    };
    for (i, sa) in a.sections.iter().enumerate() {
        let Some(sb) = b.sections.get(i) else {
            return format!(
                "{} (columnar object has no section {i})",
                kind_name(sa.kind)
            );
        };
        if sa.kind != sb.kind {
            return format!(
                "section {i}: row has {}, columnar has {}",
                kind_name(sa.kind),
                kind_name(sb.kind)
            );
        }
        let bytes = |o: &[u8], d: &ravel_logseg::footer::SectionDesc| {
            o.get(d.offset as usize..(d.offset + d.len) as usize)
                .map(<[u8]>::to_vec)
        };
        if sa != sb || bytes(row, sa) != bytes(col, sb) {
            return kind_name(sa.kind);
        }
    }
    if b.sections.len() > a.sections.len() {
        return format!(
            "{} (row object has no section {})",
            kind_name(b.sections[a.sections.len()].kind),
            a.sections.len()
        );
    }
    "footer".into()
}

/// How a parity case ended when both paths agreed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    /// Both paths built an object and every shape's bytes were compared; the
    /// object's footer `block_count` and its PAGE_DIR row-group count.
    Compared { blocks: u64, groups: usize },
    /// Both paths failed with the same error.
    BothFailed,
}

/// `(footer block_count, PAGE_DIR row groups)` of a finished object.
fn footer_shape(object: &[u8]) -> Result<(u64, usize), String> {
    let ftr = open(object).map_err(|e| format!("open: {e}"))?;
    let desc = ftr
        .section(kind::PAGE_DIR)
        .ok_or_else(|| "no PAGE_DIR section".to_string())?;
    let bytes = read_section(object, desc, &RlogConfig::default())
        .map_err(|e| format!("read PAGE_DIR: {e}"))?;
    let dir = PageDir::decode(&bytes).map_err(|e| format!("decode PAGE_DIR: {e}"))?;
    Ok((ftr.block_count, dir.groups.len()))
}

/// Asserts the columnar path builds the row path's object (or fails with the
/// same error) for `records` cut into batches at each of `shapes`.
fn assert_parity(
    s: &Settings,
    records: &[LogRecord],
    shapes: &[&[usize]],
) -> Result<Outcome, String> {
    let row = write_rows(s, records);
    for cuts in shapes {
        let col = write_columnar(s, records, cuts);
        match (&row, &col) {
            (Ok((rb, rs)), Ok((cb, cs))) => {
                if rb != cb {
                    return Err(format!(
                        "bytes differ (cuts {cuts:?}, {} records): first differing section {}, settings {s:?}",
                        records.len(),
                        first_differing_section(rb, cb)
                    ));
                }
                if rs != cs {
                    return Err(format!(
                        "write stats differ (cuts {cuts:?}): row {rs:?} columnar {cs:?}, settings {s:?}"
                    ));
                }
            }
            (Err(re), Err(ce)) => {
                if re != ce {
                    return Err(format!(
                        "errors differ (cuts {cuts:?}): row {re:?} columnar {ce:?}"
                    ));
                }
            }
            (r, c) => {
                return Err(format!(
                    "one path failed (cuts {cuts:?}): row ok {} columnar ok {}: {:?} / {:?}, settings {s:?}",
                    r.is_ok(),
                    c.is_ok(),
                    r.as_ref().err(),
                    c.as_ref().err()
                ));
            }
        }
    }
    match &row {
        Ok((bytes, _)) => {
            let (blocks, groups) = footer_shape(bytes)?;
            Ok(Outcome::Compared { blocks, groups })
        }
        Err(_) => Ok(Outcome::BothFailed),
    }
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

/// A record's attributes: `region` is a string or absent, `code` an i64 or
/// absent, `mixed` a string on some records and an i64 on others, and a
/// repeated `region` exercises the within-record duplicate path.
fn arb_attrs() -> impl Strategy<Value = Vec<(String, AttrValue)>> {
    (
        prop::option::weighted(0.7, "[a-d]{0,3}"),
        prop::option::weighted(0.6, -3i64..1_000),
        prop::option::of(prop_oneof![
            "[x-z]{1,2}".prop_map(AttrValue::Str),
            any::<i64>().prop_map(AttrValue::I64),
        ]),
        prop::option::weighted(0.05, "[a-d]{1,2}"),
    )
        .prop_map(|(region, code, mixed, dup)| {
            let mut attrs = Vec::new();
            if let Some(v) = mixed {
                attrs.push(("mixed".to_string(), v));
            }
            if let Some(v) = region {
                attrs.push(("region".to_string(), AttrValue::Str(v)));
            }
            if let Some(v) = code {
                attrs.push(("code".to_string(), AttrValue::I64(v)));
            }
            if let Some(v) = dup {
                attrs.push(("region".to_string(), AttrValue::Str(v)));
            }
            attrs
        })
}

/// Records over three streams in arbitrary order, timestamps across three
/// hours in arbitrary order, from zero records to `max`.
fn arb_records(max: usize) -> impl Strategy<Value = Vec<LogRecord>> {
    proptest::collection::vec(
        (0..3usize, 0..3 * HOUR, "[a-z ]{0,10}", arb_attrs())
            .prop_map(|(stream, dt, body, attrs)| rec(stream, T0 + dt, body, attrs)),
        0..=max,
    )
}

/// A deterministic corpus of `n` records shaped like [`arb_records`]'s, large
/// enough with `n > 1024` that the 1024-record block target cuts it into
/// several blocks and `group_target_blocks = 1` into several row groups.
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
            let stream = (r % 3) as usize;
            let ts = T0 + ((r >> 8) % (3 * HOUR as u64)) as i64;
            let mut attrs = Vec::new();
            if r & (1 << 40) != 0 {
                attrs.push((
                    "mixed".to_string(),
                    if r & (1 << 41) != 0 {
                        AttrValue::Str(format!("m{}", (r >> 42) % 5))
                    } else {
                        AttrValue::I64(((r >> 42) % 7) as i64)
                    },
                ));
            }
            if r & (1 << 50) != 0 {
                attrs.push((
                    "region".to_string(),
                    AttrValue::Str(["eu", "us", "ap", ""][((r >> 51) % 4) as usize].to_string()),
                ));
            }
            if r & (1 << 55) != 0 {
                attrs.push((
                    "code".to_string(),
                    AttrValue::I64(((r >> 56) % 40) as i64 - 3),
                ));
            }
            if i % 97 == 0 {
                attrs.push(("region".to_string(), AttrValue::Str("dup".to_string())));
            }
            rec(stream, ts, format!("line {} of {}", i % 13, stream), attrs)
        })
        .collect()
}

/// `(level-0 blocks, row groups)` of an object.
fn blocks_and_groups(object: &[u8]) -> (usize, usize) {
    let ftr = open(object).expect("open");
    let cfg = RlogConfig::default();
    let section = |k| read_section(object, ftr.section(k).expect("section"), &cfg).expect("read");
    let skip = SkipIndex::decode(&section(kind::SKIP_IDX), u64::MAX).expect("SKIP_IDX");
    let dir = PageDir::decode(&section(kind::PAGE_DIR)).expect("PAGE_DIR");
    (skip.l0.len(), dir.groups.len())
}

/// The full cross, each point over a single-record object, an empty one, and
/// a fixed corpus: 1,100 records where the block target is 1024, so the object
/// has several blocks and, at one block per group, several row groups; 300
/// records where it is the default, which fits one block either way.
#[test]
fn every_compactor_setting_builds_identical_objects() {
    let cross = settings_cross();
    assert_eq!(cross.len(), 864 * write_versions().len());
    let multi_block = corpus(1_100);
    let one_block = corpus(300);
    let single = corpus(1);
    let mut failures = Vec::new();
    let mut checked = 0;
    for s in &cross {
        let corpus = if s.block_target_records == 1024 {
            &multi_block
        } else {
            &one_block
        };
        for records in [&corpus[..], &single[..], &[][..]] {
            checked += 1;
            let mid = records.len() / 2;
            if let Err(e) = assert_parity(s, records, &[&[], &[mid]]) {
                failures.push(e);
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {checked} cases diverge; first: {}",
        failures.len(),
        failures[0]
    );

    let shape = |group_target_blocks| {
        let s = Settings {
            group_target_blocks,
            block_target_records: 1024,
            ..cross[0].clone()
        };
        blocks_and_groups(&write_rows(&s, &multi_block).expect("row path").0)
    };
    let (blocks, groups) = shape(1);
    assert!(blocks >= 2, "{blocks} blocks");
    assert_eq!(groups, blocks);
    assert_eq!(shape(RlogConfig::default().group_target_blocks).1, 1);
}

/// Records per random case, at most. With the small block targets below this
/// gives objects of many blocks and many row groups.
const RECORD_MAX: usize = 200;

/// Random cases. Each builds one row object and three columnar ones.
const CASES: u32 = 512;

/// Block targets the random cases draw from: small ones that cut a
/// `RECORD_MAX`-record object into many blocks, and the compactor's real
/// values. The writer refuses none of them; its smallest effective target is
/// one record per block (zero behaves as one).
const BLOCK_TARGETS: [usize; 6] = [1, 2, 3, 7, 1024, 8192];

/// Row-group targets the random cases draw from, ending with the default.
/// Zero behaves as one block per group, so one is the smallest.
const GROUP_TARGETS: [usize; 4] = [1, 2, 3, 32];

/// What the random cases reached, tallied across the run.
#[derive(Debug, Default)]
struct Tally {
    compared: u32,
    both_failed: u32,
    max_blocks: u64,
    max_groups: usize,
    partial_last_block: u32,
    partial_last_group: u32,
}

/// Random records under a random point of the cross with a random block and
/// row-group target, as one batch, two batches cut at a random row, and an
/// empty batch followed by all rows. At least 90% of cases must reach the byte
/// comparison, and the run must include objects with several blocks, several
/// row groups, a short last block and a short last group.
#[test]
fn random_records_under_random_settings_build_identical_objects() {
    use proptest::test_runner::{Config, FileFailurePersistence, TestCaseError, TestRunner};
    use std::cell::RefCell;

    let cross = settings_cross();
    let tally = RefCell::new(Tally::default());
    let mut runner = TestRunner::new(Config {
        cases: CASES,
        source_file: Some(file!()),
        failure_persistence: Some(Box::new(FileFailurePersistence::WithSource(
            "proptest-regressions",
        ))),
        ..Config::default()
    });
    let strategy = (
        arb_records(RECORD_MAX),
        any::<prop::sample::Index>(),
        prop::sample::select(BLOCK_TARGETS.to_vec()),
        prop::sample::select(GROUP_TARGETS.to_vec()),
        any::<prop::sample::Index>(),
    );
    let run = runner.run(
        &strategy,
        |(records, pick, block_target, group_target, cut)| {
            let s = Settings {
                block_target_records: block_target,
                group_target_blocks: group_target,
                ..cross[pick.index(cross.len())].clone()
            };
            let cut = cut.index(records.len() + 1);
            let outcome =
                assert_parity(&s, &records, &[&[], &[cut], &[0]]).map_err(TestCaseError::fail)?;
            let mut t = tally.borrow_mut();
            match outcome {
                Outcome::Compared { blocks, groups } => {
                    t.compared += 1;
                    t.max_blocks = t.max_blocks.max(blocks);
                    t.max_groups = t.max_groups.max(groups);
                    if blocks > 1 && records.len() % block_target != 0 {
                        t.partial_last_block += 1;
                    }
                    if groups > 1 && blocks % group_target as u64 != 0 {
                        t.partial_last_group += 1;
                    }
                }
                Outcome::BothFailed => t.both_failed += 1,
            }
            Ok(())
        },
    );
    if let Err(e) = run {
        panic!("{e}");
    }
    let t = tally.into_inner();
    let total = t.compared + t.both_failed;
    assert_eq!(total, CASES, "{t:?}");
    assert!(
        u64::from(t.compared) * 10 >= u64::from(total) * 9,
        "only {} of {total} cases reached the byte comparison: {t:?}",
        t.compared
    );
    assert!(t.max_blocks > 1, "no case had more than one block: {t:?}");
    assert!(
        t.max_groups > 1,
        "no case had more than one row group: {t:?}"
    );
    assert!(
        t.partial_last_block > 0,
        "no case had a short last block: {t:?}"
    );
    assert!(
        t.partial_last_group > 0,
        "no case had a short last group: {t:?}"
    );
    println!("random parity tally: {t:?}");
}
