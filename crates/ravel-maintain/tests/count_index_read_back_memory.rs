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
use ravel_logseg::rlog_codec::MAX_DICT_ENTRIES;
use ravel_logseg::{
    AttrValue, LogRecord, ObjectIdentity, PageChoice, RlogConfig, RlogReader, RlogWriter,
    stream_attrs_bytes,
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

/// How a part is cut: rows per block, blocks, and blocks per row group.
#[derive(Clone, Copy)]
struct Shape {
    block_rows: usize,
    blocks: usize,
    group_blocks: usize,
    /// Whether each block picks its string page by the dictionary heuristic
    /// rather than by stored size.
    estimated: bool,
}

/// The shape of the plain and small-dictionary parts.
const SMALL: Shape = Shape {
    block_rows: BLOCK_ROWS,
    blocks: BLOCKS,
    group_blocks: 4,
    estimated: false,
};

/// A part of `shape` whose row `i` has body `body(i)`.
fn part(shape: Shape, body: impl Fn(usize) -> String) -> Vec<u8> {
    let res = vec![(
        "service.name".to_string(),
        AttrValue::Str("svc".to_string()),
    )];
    let mut w = RlogWriter::new(
        RlogConfig {
            block_target_records: shape.block_rows,
            group_target_blocks: shape.group_blocks,
            page_choice: if shape.estimated {
                PageChoice::Estimated
            } else {
                PageChoice::Exhaustive
            },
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
    for i in 0..shape.block_rows * shape.blocks {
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
/// page, and the uncompressed length of its row group's body dictionary page,
/// if it has one.
fn body_encodings(object: &[u8]) -> Vec<(Enc, Option<u64>)> {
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
                .find(|p| p.desc.column_id == COL_BODY)
                .map(|p| p.desc.uncomp_len);
            (body[0], dict)
        })
        .collect()
}

/// Per block, the bound the read-back computed for it and the peak bytes
/// its decode and staging allocated, with nothing charged.
fn block_peaks(object: &[u8]) -> Vec<(usize, u64, u64)> {
    let mut out: Vec<(usize, u64, u64)> = Vec::with_capacity(64);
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

/// The `k`th of [`MAX_DICT_ENTRIES`] distinct bodies: four hex digits, in
/// an order that does not sort, so the bodies compress poorly.
fn tiny_body(k: usize) -> String {
    format!("{:04x}", (k as u16).wrapping_mul(0x9e37))
}

/// Decision 7 as amended, "Memory": on parts whose bodies are stored plain,
/// through a row group dictionary (tags 12 and 13) and through each block's
/// own dictionary (tag 7), each block's decode and staging peaks at no more
/// than the bound the read-back reserves for that block before decoding it.
/// Two more row group dictionaries pin the dictionary page's price: one of
/// more than 2 MiB holding eight long bodies, whose per-entry term the entry
/// cap leaves at the cap, and one at the decoders' entry cap of tiny entries,
/// where the per-entry term carries the bound.
#[test]
fn read_back_memory_stays_within_each_block_bound() {
    let shared: Vec<String> = (0..4).map(|v| soup(100 + v, BODY_BYTES)).collect();
    let long: Vec<String> = (0..8).map(|v| soup(200 + v, 272 << 10)).collect();
    let cap = MAX_DICT_ENTRIES as usize;
    let at_cap = Shape {
        block_rows: 8192,
        blocks: 4 * cap / 8192,
        group_blocks: 4 * cap / 8192,
        // Tiny bodies store smaller plain; the heuristic keeps them in a
        // dictionary.
        estimated: true,
    };
    let kinds: [(&str, Shape, BodyOf, (Enc, bool)); 5] = [
        (
            "plain",
            SMALL,
            Box::new(|i| soup(i as u64, BODY_BYTES)),
            (Enc::Plain, false),
        ),
        (
            "row group dictionary",
            SMALL,
            Box::new(move |i| shared[i % shared.len()].clone()),
            (Enc::DictIds, true),
        ),
        (
            "per-block dictionary",
            SMALL,
            Box::new(|i| soup((10_000 + i / BLOCK_ROWS * 16 + i % 16) as u64, BODY_BYTES)),
            (Enc::Dict, false),
        ),
        (
            "large row group dictionary",
            Shape {
                block_rows: 16,
                blocks: 4,
                group_blocks: 2,
                estimated: false,
            },
            Box::new(move |i| long[i % long.len()].clone()),
            (Enc::DictIds, true),
        ),
        (
            "row group dictionary at the entry cap",
            at_cap,
            // Each block holds 4,096 bodies twice each, and the group's second
            // half repeats its first, so the group holds each of the cap's
            // bodies four times.
            Box::new(move |i| tiny_body((i / 2) % cap)),
            (Enc::DictIds, true),
        ),
    ];
    for (kind, shape, body, (enc, dict)) in kinds {
        let object = part(shape, body);
        let encodings = body_encodings(&object);
        assert_eq!(
            encodings
                .iter()
                .map(|e| (e.0, e.1.is_some()))
                .collect::<Vec<_>>(),
            vec![(enc, dict); shape.blocks],
            "{kind}: the body pages"
        );
        let dict_len = encodings[0].1.unwrap_or(0);
        match kind {
            "large row group dictionary" => {
                assert!(
                    dict_len >= 2 << 20,
                    "{kind}: a {dict_len} B dictionary page"
                );
            }
            "row group dictionary at the entry cap" => {
                // The count's three-byte varint, then each entry's length
                // byte and bytes: the page holds every one of the cap's
                // bodies.
                let page: u64 = 3 + (0..cap).map(|k| 1 + tiny_body(k).len() as u64).sum::<u64>();
                assert_eq!(dict_len, page, "{kind}: the dictionary page");
            }
            _ => {}
        }
        let peaks = block_peaks(&object);
        assert_eq!(
            peaks.iter().map(|p| p.0).collect::<Vec<_>>(),
            (0..shape.blocks).collect::<Vec<_>>(),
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
