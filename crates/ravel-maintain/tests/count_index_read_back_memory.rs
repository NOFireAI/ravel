//! The count-index read-back of a probe-closed part stays inside the
//! builder's share plus the block bound it reserves
//! (docs/adrs/5255-persistent-count-index.md, probe read-back amendment).
//!
//! dhat's `HeapStats::max_bytes` is the live-byte maximum its global
//! allocator keeps on every allocation and free, counted from the profiler's
//! start, so this binary holds this one test only.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use ravel_logseg::columns::ColumnSelection;
use ravel_logseg::tokenizer::for_each_token;
use ravel_logseg::{
    AttrValue, LogRecord, ObjectIdentity, Predicate, RlogConfig, RlogReader, RlogWriter,
    stream_attrs_bytes,
};
use ravel_maintain::count_index_read_back_probe;
use ravel_types::logstream::log_stream_id;

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const STREAMS: u32 = 8;
const ROWS: i64 = 16_384;
/// Bytes of each stream's resource attribute, which a row-form decode copies
/// into every record of the stream.
const ATTR_BYTES: usize = 4 << 10;
const SHARE: u64 = 4 << 20;

fn pad(seed: u64) -> String {
    let mut z = seed;
    (0..ATTR_BYTES)
        .map(|_| {
            z = z
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            char::from(b"abcdefghijklmnopqrstuvwxyz0123456789"[((z >> 33) % 36) as usize])
        })
        .collect()
}

fn part() -> Vec<u8> {
    let streams: Vec<_> = (0..STREAMS)
        .map(|s| {
            let res = vec![
                (
                    "service.name".to_string(),
                    AttrValue::Str(format!("svc{s}")),
                ),
                ("host.tags".to_string(), AttrValue::Str(pad(u64::from(s)))),
            ];
            (
                log_stream_id(&res, "scope", "1", &[]),
                stream_attrs_bytes(&res, "scope", "1", &[]),
            )
        })
        .collect();
    let mut w = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: [7; 16],
            shard: 0,
            writer_id: [1; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    for i in 0..ROWS {
        let (id, attrs) = &streams[(i % i64::from(STREAMS)) as usize];
        w.push(LogRecord {
            stream_id: *id,
            stream_attrs: attrs.clone(),
            ts_ns: 1_000 + i,
            observed_ts_ns: 1_000 + i,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!("error disk full on node{} retry {}", i % 50, i % 7),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .expect("push");
    }
    w.finish_compacted(1, vec![9; 32], 0).expect("encode")
}

/// The peak live bytes `f` allocates above what was live when it started.
fn peak<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let profiler = dhat::Profiler::builder().testing().build();
    let r = f();
    let stats = dhat::HeapStats::get();
    drop(profiler);
    (r, stats.max_bytes as u64)
}

/// The read-back of a part whose streams carry 4 KiB resource attributes,
/// in blocks of thousands of rows, peaks within the builder's share plus the
/// largest block bound it reserved. A row-form decode of the same blocks
/// (`next_block`, which copies each stream's attributes into every record)
/// peaks above that, so the fixture tells the two apart.
#[test]
fn read_back_memory_stays_within_share_and_block_bound() {
    let object = part();
    let reader = RlogReader::new(&object, &RlogConfig::default()).expect("open");
    let skip = reader.directories();
    let rows: Vec<u32> = skip
        .skip_index()
        .l0
        .iter()
        .map(|e| e.record_count)
        .collect();
    assert!(
        rows.iter().all(|r| *r >= 4_096),
        "blocks of thousands of rows: {rows:?}"
    );

    let (probe, columnar_peak) = peak(|| count_index_read_back_probe(&object, SHARE));
    let probe = probe.expect("read back");
    assert!(!probe.abandoned && !probe.outcome.refused, "{probe:?}");
    assert_eq!(probe.outcome.blocks_decoded, rows.len() as u64);
    let bound = probe.outcome.peak_reserved;

    let (tokens, row_peak) = peak(|| {
        let reader = RlogReader::new(&object, &RlogConfig::default()).expect("open");
        let mut scan = reader
            .scan_blocks(
                &Predicate::And(Vec::new()),
                &[],
                &ColumnSelection::fixed_only().with_body(),
            )
            .expect("scan");
        let mut tokens = 0u64;
        while let Some(records) = scan.next_block(&object[..]).expect("block") {
            for r in &records {
                for_each_token(&r.body, |_| tokens += 1);
            }
        }
        tokens
    });
    eprintln!(
        "blocks {rows:?}: read-back peak {columnar_peak} B, share {SHARE} B, block bound {bound} B; \
         row-form decode peak {row_peak} B over {tokens} tokens"
    );
    assert!(
        columnar_peak <= SHARE + bound,
        "the read-back peaked at {columnar_peak} B, over the {SHARE} B share plus the {bound} B bound"
    );
    assert!(
        row_peak > SHARE + bound,
        "a row-form decode peaks at {row_peak} B, within {SHARE} + {bound} B: the fixture does not \
         tell the two apart"
    );
}
