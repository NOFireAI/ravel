//! The writer's body token sink (docs/adrs/5255-persistent-count-index.md
//! decision 7, "One tokenization, counts before dedup"): per block, a row
//! counts once for each distinct body token, value front-cache hits included,
//! and attaching a sink leaves the object's bytes unchanged.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};

use ravel_logseg::bloom::TokenSink;
use ravel_logseg::columns::ColumnSelection;
use ravel_logseg::tokenizer::for_each_token;
use ravel_logseg::writer::bloom_probe::take_staging_counts;
use ravel_logseg::{
    BodyTokenSink, ColumnarLogBatch, Predicate, RlogConfig, RlogReader, RlogWriter,
};

#[path = "support/bloom_fixture.rs"]
mod support;
use support::{fixture_records, identity, writer};

/// Per block, each body token and the rows holding it.
#[derive(Default)]
struct BlockCounts {
    blocks: Vec<BTreeMap<Vec<u8>, u64>>,
    row: BTreeSet<Vec<u8>>,
    open: bool,
    calls: u64,
}

impl BlockCounts {
    fn close_row(&mut self) {
        let row = std::mem::take(&mut self.row);
        if let Some(block) = self.blocks.last_mut() {
            for t in row {
                *block.entry(t).or_default() += 1;
            }
        }
    }
}

impl TokenSink for BlockCounts {
    fn token(&mut self, token: &[u8]) {
        assert!(self.open, "a token outside a block");
        self.calls += 1;
        self.row.insert(token.to_vec());
    }
}

impl BodyTokenSink for BlockCounts {
    fn begin_block(&mut self) {
        assert!(!self.open, "begin_block inside a block");
        self.open = true;
        self.blocks.push(BTreeMap::new());
    }

    fn begin_row(&mut self) {
        self.close_row();
    }

    fn end_block(&mut self) {
        self.close_row();
        self.open = false;
    }
}

/// What a scan of the object's blocks counts: per block, each body token and
/// the rows holding it.
fn scanned_counts(object: &[u8]) -> Vec<BTreeMap<Vec<u8>, u64>> {
    let reader = RlogReader::new(object, &RlogConfig::default()).expect("open");
    let mut scan = reader
        .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
        .expect("scan");
    let mut out = Vec::new();
    while let Some(rows) = scan.next_block(object).expect("block") {
        let mut block: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
        for r in rows {
            let mut distinct = BTreeSet::new();
            for_each_token(&r.body, |t| {
                distinct.insert(t.to_vec());
            });
            for t in distinct {
                *block.entry(t).or_default() += 1;
            }
        }
        out.push(block);
    }
    out
}

fn compacted(w: RlogWriter, sink: Option<&mut BlockCounts>) -> Vec<u8> {
    match sink {
        None => w.finish_compacted_with_stats(1, vec![7; 32], 0),
        Some(s) => w.finish_compacted_with_token_sink(1, vec![7; 32], 0, s),
    }
    .expect("encode")
    .0
}

/// 8,192 rows whose body is `error error` in one block give `error` a count
/// of 8,192: the value front cache skips every row after the first, and the
/// sink still counts each of them once.
#[test]
fn count_before_dedup_8192_identical_bodies() {
    let mut records = fixture_records(8_192);
    for r in &mut records {
        r.body = "error error".to_string();
    }
    let cfg = RlogConfig {
        block_target_records: 8_192,
        block_max_bytes: 1 << 30,
        ..RlogConfig::default()
    };
    let mut w = RlogWriter::new(cfg, identity());
    for r in records {
        w.push(r).expect("push");
    }
    let _ = take_staging_counts();
    let mut sink = BlockCounts::default();
    let object = compacted(w, Some(&mut sink));
    let staging = take_staging_counts();
    assert_eq!(sink.blocks.len(), 1, "one block");
    assert_eq!(sink.blocks[0].len(), 1, "one distinct token");
    assert_eq!(sink.blocks[0].get(&b"error"[..]), Some(&8_192));
    // The body and severity text of every row after the first hit the cache.
    assert!(
        staging.texts_skipped >= 2 * 8_191,
        "cache hits: {staging:?}"
    );
    // A hit replays one memoized token where a miss hands over both, so most
    // rows were counted from the memo (attribute values sharing the cache
    // evict the body's slot now and then).
    assert!(
        (8_193..8_192 + 8_192 / 2).contains(&sink.calls),
        "{} sink calls",
        sink.calls
    );
    assert_eq!(scanned_counts(&object), sink.blocks);
}

/// Over a mixed fixture of several blocks, the row path's sink counts equal
/// a scan of the object, and the object is the sink-less object, with token
/// blooms on and off.
#[test]
fn row_path_counts_equal_a_scan_and_bytes_do_not_move() {
    for token_blooms in [true, false] {
        let records = fixture_records(3 * 8_192 + 17);
        let mut sink = BlockCounts::default();
        let with = {
            let mut w = writer(token_blooms);
            for r in records.clone() {
                w.push(r).expect("push");
            }
            compacted(w, Some(&mut sink))
        };
        let without = {
            let mut w = writer(token_blooms);
            for r in records {
                w.push(r).expect("push");
            }
            compacted(w, None)
        };
        assert_eq!(with, without, "token_blooms {token_blooms}");
        assert_eq!(sink.blocks.len(), 4);
        assert_eq!(scanned_counts(&with), sink.blocks);
    }
}

/// The columnar path counts what the row path counts, and its object does not
/// move either.
#[test]
fn columnar_path_counts_equal_a_scan_and_bytes_do_not_move() {
    for token_blooms in [true, false] {
        let records = fixture_records(2 * 8_192 + 5);
        let batch = ColumnarLogBatch::from_records(&records);
        let mut sink = BlockCounts::default();
        let with = {
            let mut w = writer(token_blooms);
            w.push_columnar(batch.clone()).expect("push");
            compacted(w, Some(&mut sink))
        };
        let without = {
            let mut w = writer(token_blooms);
            w.push_columnar(batch).expect("push");
            compacted(w, None)
        };
        assert_eq!(with, without, "token_blooms {token_blooms}");
        assert_eq!(sink.blocks.len(), 3);
        assert_eq!(scanned_counts(&with), sink.blocks);
    }
}
