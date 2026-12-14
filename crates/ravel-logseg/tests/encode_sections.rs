//! What a compacted write reports beside its bytes (issue #3853): the encode
//! split by section and the staging counts of its block blooms.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashSet;
use std::time::Instant;

use ravel_logseg::footer::open;
use ravel_logseg::tokenizer::tokens;
use ravel_logseg::writer::{BloomStaging, EncodeStats};
use ravel_logseg::{AttrValue, ColumnarLogBatch, LogRecord, RlogConfig, RlogWriter};
use ravel_types::logstream::log_stream_id;

#[path = "support/cluster_fixture.rs"]
mod support;
use support::{RECORDS, cluster_records, identity};

const INPUT_SET_HASH: [u8; 32] = [7; 32];

const SECTION_FIELDS: [&str; 9] = [
    "sort_group_ns",
    "column_build_ns",
    "page_encode_ns",
    "group_layout_ns",
    "section_zstd_ns",
    "bloom_ns",
    "postings_ns",
    "skip_key_idx_ns",
    "framing_ns",
];

fn compacted(w: RlogWriter) -> (Vec<u8>, EncodeStats) {
    let (bytes, _, encode) = w
        .finish_compacted_with_encode_stats(1, INPUT_SET_HASH.to_vec(), 0)
        .expect("finish_compacted_with_encode_stats");
    (bytes, encode)
}

/// The cluster fixture as one compacted columnar part: every section is
/// named, and the sections sum to at most the time measured around
/// `finish_compacted_with_encode_stats` and to at least half of it. The band is a
/// sanity check that the sections cover the encode, not a timing pin.
#[test]
fn a_compacted_part_reports_every_section_within_its_encode_time() {
    let records = cluster_records(RECORDS);
    let mut w = RlogWriter::new(RlogConfig::default(), identity());
    w.push_columnar(ColumnarLogBatch::from_records(&records))
        .expect("push_columnar");
    let started = Instant::now();
    let (bytes, stats) = compacted(w);
    let measured = u64::try_from(started.elapsed().as_nanos()).expect("ns");
    assert_eq!(open(&bytes).expect("open").record_count, RECORDS as u64);

    let sections = stats.sections;
    let fields = sections.fields();
    assert_eq!(fields.map(|(name, _)| name), SECTION_FIELDS);
    let sum: u64 = fields.iter().map(|(_, ns)| ns).sum();
    assert_eq!(sum, sections.total_ns());
    eprintln!(
        "sections {sum} ns of {measured} ns measured, ratio {:.4}: {fields:?}",
        sum as f64 / measured as f64
    );
    // hygiene-allow: wall-clock -- the subject is two readings of one
    // monotonic clock: the sections' window lies inside the measured one.
    assert!(sum <= measured, "{sum} ns of sections in {measured} ns");
    // hygiene-allow: wall-clock -- the same two windows: the measured one
    // holds only the call's entry and return outside the sections, so load
    // would have to stall there for as long as the whole encode to bring
    // the sections under half.
    assert!(sum >= measured / 2, "{sum} ns of sections in {measured} ns");
    // The sections this corpus spends its encode in.
    for name in [
        "sort_group_ns",
        "column_build_ns",
        "page_encode_ns",
        "bloom_ns",
    ] {
        let ns = fields.iter().find(|(n, _)| *n == name).expect(name).1;
        assert!(ns > 0, "{name} in {fields:?}");
    }
}

/// Asking for the encode stats changes no byte of the part, on either
/// path, and a row-major writer times no section.
#[test]
fn encode_stats_leave_the_parts_bytes_alone() {
    let records = cluster_records(RECORDS);
    let columnar = || {
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        w.push_columnar(ColumnarLogBatch::from_records(&records))
            .expect("push_columnar");
        w
    };
    let rows = || {
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        for r in records.clone() {
            w.push(r).expect("push");
        }
        w
    };
    let plain = |w: RlogWriter| {
        w.finish_compacted(1, INPUT_SET_HASH.to_vec(), 0)
            .expect("finish_compacted")
    };
    let (col_bytes, _) = compacted(columnar());
    assert!(col_bytes == plain(columnar()), "columnar bytes");
    let (row_bytes, row_stats) = compacted(rows());
    assert!(row_bytes == plain(rows()), "row bytes");
    assert_eq!(row_stats.sections.total_ns(), 0);
}

const ROWS: usize = 30;
const TOKENS: usize = 5;
const BLOCK_ROWS: usize = 10;
const BLOCKS: usize = 3;
const WORDS: [&str; TOKENS] = ["alpha", "bravo", "charlie", "delta", "echo"];

/// 30 rows of one stream in 3 blocks of 10, with a constant one-word body
/// and severity text and one string column `c` holding `tok <word>` over 5
/// words in rotation, so a block holds every value twice and never twice in
/// a row.
fn token_records() -> Vec<LogRecord> {
    let res = vec![("service.name".to_string(), AttrValue::Str("s".into()))];
    let id = log_stream_id(&res, "", "", &[]);
    let blob = ravel_logseg::stream_attrs_bytes(&res, "", "", &[]);
    (0..ROWS)
        .map(|i| LogRecord {
            stream_id: id,
            stream_attrs: blob.clone(),
            ts_ns: 1_000 + i as i64,
            observed_ts_ns: 1_000 + i as i64,
            severity_num: 9,
            severity_text: "info".to_string(),
            body: "b".to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![(
                "c".to_string(),
                AttrValue::Str(format!("tok {}", WORDS[i % TOKENS])),
            )],
        })
        .collect()
}

/// The staging counts are sums over the part's blocks, each block with a
/// bloom of its own, and `hashed` counts each distinct key of the part once:
/// the 3 blocks stage the same 13 keys, and one builder serves them all.
///
/// Per block: the body and the severity text are each tokenized once into
/// their one word and their exact bytes, 2 keys of which the second hits the
/// key front cache, so each probes and stages 1; their other 9 rows are
/// answered by the value front cache and offer no key. Column `c` is
/// tokenized once per distinct value, 5 times, into `tok`, its word and its
/// exact bytes, 15 keys: `tok` hits the key front cache for 4 of the 5, the
/// other 11 probe and are staged. The second 5 rows of `c` offer no key.
/// That is 19 keys, 6 cached, 13 probes and 13 staged in a block, and
/// 3 times that in the part.
#[test]
fn bloom_staging_counts_are_exact_sums_over_the_parts_blocks() {
    let cfg = RlogConfig {
        block_target_records: BLOCK_ROWS,
        ..RlogConfig::default()
    };
    let records = token_records();
    let batch = ColumnarLogBatch::from_records(&records);
    assert!(
        batch.dyn_col_dicts.is_empty(),
        "every cell takes the plain path"
    );
    let mut col = RlogWriter::new(cfg, identity());
    col.push_columnar(batch).expect("push_columnar");
    let (col_bytes, col_stats) = compacted(col);
    assert_eq!(
        open(&col_bytes).expect("open").block_count,
        BLOCKS as u64,
        "{ROWS} rows in blocks of {BLOCK_ROWS}"
    );

    let per_block_keys = 2 + 2 + 3 * TOKENS as u64;
    let per_block_cached = 1 + 1 + (TOKENS as u64 - 1);
    let per_block_staged = per_block_keys - per_block_cached;
    assert_eq!(
        (per_block_keys, per_block_cached, per_block_staged),
        (19, 6, 13)
    );
    let expected = BloomStaging {
        keys: 57,
        keys_cached: 18,
        probes: 39,
        staged: 39,
        hashed: 13,
    };
    assert_eq!(expected.keys, BLOCKS as u64 * per_block_keys);
    assert_eq!(expected.keys_cached, BLOCKS as u64 * per_block_cached);
    assert_eq!(expected.staged, BLOCKS as u64 * per_block_staged);
    assert_eq!(expected.hashed, per_block_staged);
    assert_eq!(col_stats.bloom, expected);

    // No value of this corpus repeats in consecutive rows, so the row path
    // offers its blooms the same calls.
    let mut row = RlogWriter::new(cfg, identity());
    for r in records {
        row.push(r).expect("push");
    }
    let (row_bytes, row_stats) = compacted(row);
    assert!(row_bytes == col_bytes, "the two paths write one object");
    assert_eq!(row_stats.bloom, expected);
}

/// The bloom keys of `records`, by field: each word token of the body, the
/// severity text and every string attribute, and the value itself when it is
/// at most 64 bytes. Counted here from the records, not read from a builder.
fn bloom_keys(records: &[LogRecord]) -> HashSet<(String, Vec<u8>)> {
    let mut keys = HashSet::new();
    let mut add = |field: String, value: &str| {
        for token in tokens(value) {
            keys.insert((field.clone(), token));
        }
        if value.len() <= 64 {
            keys.insert((field, value.as_bytes().to_vec()));
        }
    };
    for r in records {
        add("body".to_string(), &r.body);
        add("severity_text".to_string(), &r.severity_text);
        for (name, value) in &r.attrs {
            if let AttrValue::Str(s) = value {
                add(format!("attr.{name}"), s);
            }
        }
    }
    keys
}

/// The cluster fixture's counts, where probes exceed staged keys, so each
/// `BloomStaging` field is told from the others: the figures
/// `bloom_staging_cluster.rs` pins for the same object's blocks.
///
/// `hashed` is the object's distinct keys, 48,100, not the 52,763 its two
/// blocks stage between them: 4,663 keys of the second block were staged by
/// the first, and the object's one builder hashed them there. Both figures
/// are counted from the records as well.
#[test]
fn bloom_staging_maps_each_staging_count_on_the_cluster_fixture() {
    let records = cluster_records(RECORDS);
    let mut w = RlogWriter::new(RlogConfig::default(), identity());
    w.push_columnar(ColumnarLogBatch::from_records(&records))
        .expect("push_columnar");
    let (bytes, stats) = compacted(w);
    assert_eq!(
        stats.bloom,
        BloomStaging {
            keys: 410_111,
            keys_cached: 85_992,
            probes: 324_119,
            staged: 52_763,
            hashed: 48_100,
        }
    );

    // The fixture is sorted as the writer sorts it, so the object's two
    // blocks are the two halves of `records`.
    assert_eq!(open(&bytes).expect("open").block_count, 2);
    let (first, second) = records.split_at(RECORDS / 2);
    let (first, second) = (bloom_keys(first), bloom_keys(second));
    assert_eq!(
        (first.len() + second.len()) as u64,
        stats.bloom.staged,
        "each block's distinct keys, summed"
    );
    assert_eq!(first.intersection(&second).count(), 4_663);
    assert_eq!(
        first.union(&second).count() as u64,
        stats.bloom.hashed,
        "the object's distinct keys"
    );
}
