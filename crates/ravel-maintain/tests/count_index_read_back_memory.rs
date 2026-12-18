//! Each block of a probe-closed part's count-index read-back allocates no
//! more than the bound the read-back reserves for it
//! (docs/adrs/5255-persistent-count-index.md, probe read-back amendment).
//!
//! dhat's `HeapStats::max_bytes` is the live-byte maximum its global
//! allocator keeps on every allocation and free, counted from the profiler's
//! start over the blocks allocated since, so a profiler started right before
//! a block's decode and read right before the next one measures that block.
//! This binary holds this one test only.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use ravel_logseg::encoding::Enc;
use ravel_logseg::record::COL_BODY;
use ravel_logseg::{
    AttrValue, LogRecord, ObjectIdentity, RlogConfig, RlogReader, RlogWriter, stream_attrs_bytes,
};
use ravel_maintain::count_index_read_back_blocks;
use ravel_types::logstream::log_stream_id;

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const BLOCK_ROWS: usize = 64;
const BLOCKS: usize = 8;
/// Bytes of each body, large enough that the body pages, not the per-row
/// terms, carry each block's bound.
const BODY_BYTES: usize = 2 << 10;

/// `bytes` bytes of distinct, poorly compressing words drawn from `seed`.
fn soup(seed: u64, bytes: usize) -> String {
    let mut z = seed;
    let mut out = String::with_capacity(bytes + 17);
    while out.len() < bytes {
        z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = z;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        out.push_str(&format!("{:x} ", x ^ (x >> 31)));
    }
    out
}

/// Row `i`'s body.
type BodyOf = Box<dyn Fn(usize) -> String>;

/// A part of [`BLOCKS`] blocks of [`BLOCK_ROWS`] rows, four blocks per row
/// group, whose row `i` has body `body(i)`.
fn part(body: impl Fn(usize) -> String) -> Vec<u8> {
    let res = vec![(
        "service.name".to_string(),
        AttrValue::Str("svc".to_string()),
    )];
    let mut w = RlogWriter::new(
        RlogConfig {
            block_target_records: BLOCK_ROWS,
            group_target_blocks: 4,
            ..RlogConfig::default()
        },
        ObjectIdentity {
            tenant_hash: [7; 16],
            shard: 0,
            writer_id: [1; 16],
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    for i in 0..BLOCK_ROWS * BLOCKS {
        w.push(LogRecord {
            stream_id: log_stream_id(&res, "scope", "1", &[]),
            stream_attrs: stream_attrs_bytes(&res, "scope", "1", &[]),
            ts_ns: 1_000 + i as i64,
            observed_ts_ns: 1_000 + i as i64,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: body(i),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .expect("push");
    }
    w.finish_compacted(1, vec![9; 32], 0).expect("encode")
}

/// How every block of `object` stores its body: the encoding of its body
/// page, and whether its row group has a body dictionary page.
fn body_encodings(object: &[u8]) -> Vec<(Enc, bool)> {
    let dirs = RlogReader::new(object, &RlogConfig::default())
        .expect("open")
        .directories();
    let page_dir = dirs.page_dir();
    (0..dirs.skip_index().l0.len() as u32)
        .map(|b| {
            let pages = page_dir.block_pages(b).expect("pages");
            let body: Vec<Enc> = pages
                .iter()
                .filter(|p| p.desc.column_id == COL_BODY && p.desc.enc != Enc::Bitmap)
                .map(|p| p.desc.enc)
                .collect();
            assert_eq!(body.len(), 1, "block {b}: one body page: {body:?}");
            let dict = page_dir
                .block_dict_pages(b)
                .expect("dict pages")
                .iter()
                .any(|p| p.desc.column_id == COL_BODY);
            (body[0], dict)
        })
        .collect()
}

/// Per block, the bound the read-back computed for it and the peak bytes
/// its decode and staging allocated, with nothing charged.
fn block_peaks(object: &[u8]) -> Vec<(usize, u64, u64)> {
    let mut out: Vec<(usize, u64, u64)> = Vec::with_capacity(BLOCKS * 2);
    let mut open: Option<(usize, u64, dhat::Profiler)> = None;
    let close = |open: &mut Option<(usize, u64, dhat::Profiler)>,
                 out: &mut Vec<(usize, u64, u64)>| {
        if let Some((block, bound, profiler)) = open.take() {
            let peak = dhat::HeapStats::get().max_bytes as u64;
            drop(profiler);
            out.push((block, bound, peak));
        }
    };
    count_index_read_back_blocks(object, &mut |block, bound| {
        close(&mut open, &mut out);
        open = Some((block, bound, dhat::Profiler::builder().testing().build()));
    })
    .expect("read back");
    close(&mut open, &mut out);
    out
}

/// Decision 7 as amended, "Memory": on parts whose bodies are stored plain,
/// through a row group dictionary (tags 12 and 13) and through each block's
/// own dictionary (tag 7), each block's decode and staging peaks at no more
/// than the bound the read-back reserves for that block before decoding it.
#[test]
fn read_back_memory_stays_within_each_block_bound() {
    let shared: Vec<String> = (0..4).map(|v| soup(100 + v, BODY_BYTES)).collect();
    let kinds: [(&str, BodyOf, (Enc, bool)); 3] = [
        (
            "plain",
            Box::new(|i| soup(i as u64, BODY_BYTES)),
            (Enc::Plain, false),
        ),
        (
            "row group dictionary",
            Box::new(move |i| shared[i % shared.len()].clone()),
            (Enc::DictIds, true),
        ),
        (
            "per-block dictionary",
            Box::new(|i| soup((10_000 + i / BLOCK_ROWS * 16 + i % 16) as u64, BODY_BYTES)),
            (Enc::Dict, false),
        ),
    ];
    for (kind, body, encoding) in kinds {
        let object = part(body);
        let encodings = body_encodings(&object);
        assert_eq!(encodings, vec![encoding; BLOCKS], "{kind}: the body pages");
        let peaks = block_peaks(&object);
        assert_eq!(
            peaks.iter().map(|p| p.0).collect::<Vec<_>>(),
            (0..BLOCKS).collect::<Vec<_>>(),
            "{kind}: every block measured once"
        );
        for &(block, bound, peak) in &peaks {
            eprintln!("{kind}: block {block} peak {peak} B, bound {bound} B");
            assert!(
                peak <= bound,
                "{kind}: block {block} peaked at {peak} B, over its {bound} B bound"
            );
        }
    }
}
