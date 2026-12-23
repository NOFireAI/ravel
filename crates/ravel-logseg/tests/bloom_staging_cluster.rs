//! Token bloom staging over the cluster request shape (issue #4980): the
//! columnar writer's staging counts, pinned at or below those of the block
//! loop that encoded owned value pages, and the object it writes, compared
//! with the row path's.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use ravel_logseg::bloom::StagingCounts;
use ravel_logseg::footer::{kind, open};
use ravel_logseg::writer::bloom_probe::take_staging_counts;
use ravel_logseg::{AttrValue, ColumnarLogBatch, LogRecord, RlogConfig, RlogWriter, read_section};
use ravel_types::logstream::log_stream_id;

#[path = "support/cluster_fixture.rs"]
mod support;
use support::{RECORDS, cluster_records, identity, write_columnar, write_rows};

/// The columnar path's counts over the fixture on the owned-page block loop
/// (commit ea48c2013), which fed each string column's page in block row
/// order. Its `texts` and tokenized values held one body per record: every
/// fixture body is over 64 bytes, and such a body now goes to the tokenizer
/// without an `insert_text` call, so the figures below leave the bodies out.
/// Measured: 484,198 texts and 44,689 tokenized, less 16,384 bodies.
const OWNED_PAGE_TEXTS: u64 = 467_814;
const OWNED_PAGE_TOKENIZED: u64 = 28_305;
const OWNED_PAGE_KEYS: u64 = 410_111;
const OWNED_PAGE_PROBES: u64 = 324_119;
const OWNED_PAGE_STAGED: u64 = 52_763;

fn per_record(name: &str, c: StagingCounts) {
    let n = RECORDS as f64;
    eprintln!(
        "{name} per record: texts {:.4}, skipped {:.4}, tokenized {:.4}, keys {:.4}, \
         keys cached {:.4}, probes {:.4}, staged {:.4}",
        c.texts as f64 / n,
        c.texts_skipped as f64 / n,
        (c.texts - c.texts_skipped) as f64 / n,
        c.keys as f64 / n,
        c.keys_cached as f64 / n,
        c.probes as f64 / n,
        c.staged as f64 / n,
    );
}

#[test]
fn cluster_staging_is_at_or_below_the_owned_page_loop() {
    let records = cluster_records(RECORDS);
    assert!(records.iter().all(|r| r.body.len() > 64));
    let batch = ColumnarLogBatch::from_records(&records);
    assert!(
        batch.dyn_col_dicts.is_empty(),
        "every cell takes the plain path"
    );
    take_staging_counts();
    write_columnar(batch);
    let c = take_staging_counts();
    per_record("columnar", c);

    assert_eq!(
        c,
        StagingCounts {
            texts: 93_901,
            texts_skipped: 65_596,
            keys: 410_111,
            keys_cached: 330_270,
            probes: 79_841,
            staged: 52_763,
        }
    );
    assert_eq!(c.keys_cached + c.probes, c.keys);
    assert!(c.texts <= OWNED_PAGE_TEXTS);
    assert!(c.texts - c.texts_skipped <= OWNED_PAGE_TOKENIZED);
    assert!(c.keys <= OWNED_PAGE_KEYS);
    assert!(c.probes <= OWNED_PAGE_PROBES);
    assert_eq!(c.staged, OWNED_PAGE_STAGED);
}

#[test]
fn cluster_columnar_object_equals_row_object() {
    let records = cluster_records(RECORDS);
    let batch = ColumnarLogBatch::from_records(&records);
    let row = write_rows(records);
    let col = write_columnar(batch);
    let ftr = open(&row).expect("open");
    let bloom = read_section(
        &row,
        ftr.section(kind::BLOOM).expect("BLOOM"),
        &RlogConfig::default(),
    )
    .expect("read BLOOM");
    assert!(!bloom.is_empty());
    assert!(col == row, "the columnar path writes the row path's object");
}

/// Two string columns that hold the same value on every row, and a third that
/// alternates, over blocks of four rows. A run of equal cells is skipped only
/// inside one column of one block: the value is staged again under the next
/// column and again in the next block, whose bloom is a new filter.
#[test]
fn equal_cell_runs_restart_at_every_column_and_block() {
    let cfg = RlogConfig {
        block_target_records: 4,
        ..RlogConfig::default()
    };
    let res = vec![("service.name".to_string(), AttrValue::Str("s".into()))];
    let id = log_stream_id(&res, "", "", &[]);
    let blob = ravel_logseg::stream_attrs_bytes(&res, "", "", &[]);
    let records: Vec<LogRecord> = (0..10)
        .map(|i| LogRecord {
            stream_id: id,
            stream_attrs: blob.clone(),
            ts_ns: 1_000 + i,
            observed_ts_ns: 1_000 + i,
            severity_num: 9,
            severity_text: "info".to_string(),
            body: "b".to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![
                ("a".to_string(), AttrValue::Str("same value".into())),
                ("b".to_string(), AttrValue::Str("same value".into())),
                (
                    "c".to_string(),
                    AttrValue::Str(["x", "y"][i as usize % 2].into()),
                ),
            ],
        })
        .collect();
    let batch = ColumnarLogBatch::from_records(&records);
    let mut row = RlogWriter::new(cfg, identity());
    for r in records {
        row.push(r).expect("push");
    }
    let row = row.finish().expect("finish");
    take_staging_counts();
    let mut col = RlogWriter::new(cfg, identity());
    col.push_columnar(batch).expect("push_columnar");
    let col = col.finish().expect("finish");
    let c = take_staging_counts();
    assert!(col == row, "the columnar path writes the row path's object");
    // Blocks of 4, 4 and 2 rows. Per block of n rows: n body and n severity
    // calls, one `a` and one `b` call, and n `c` calls, since `c` changes
    // every row: 10 + 10 + 3 + 3 + 10 calls. Each block tokenizes 6 values
    // (body, severity, `a`, `b`, `x`, `y`) into 14 keys: 3 for each of `a`
    // and `b` (two words and the exact value), 2 for each other value, whose
    // one word is also its exact value, so that second key hits the key
    // cache and 10 keys are staged.
    assert_eq!(
        c,
        StagingCounts {
            texts: 36,
            texts_skipped: 18,
            keys: 42,
            keys_cached: 12,
            probes: 30,
            staged: 30,
        }
    );
}
