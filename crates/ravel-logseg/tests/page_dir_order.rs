//! Evidence for ADR-5060 decision 2.5 (issue #5065): do the RLOG readers
//! depend on the physical order of column chunks inside BLOCKS, or only on the
//! offsets PAGE_DIR records?
//!
//! Each test takes a writer-produced object with several row groups and
//! columns, moves its column chunks to a new physical order inside BLOCKS,
//! rewrites PAGE_DIR's chunk offsets, recomputes every checksum the format
//! defines over the bytes that changed (the BLOCKS and PAGE_DIR section crcs
//! and the footer crc; page and block crcs cover bytes that do not change),
//! and asserts that the read entry points that resolve a page through PAGE_DIR
//! return the same rows, the same bloom verdicts and the same prune results as
//! on the original object. Not compared here: `column_chunk_range`,
//! `from_source_reusing`, the decoded-cache path, `next_block_ts_bounds` and
//! `skip_next_block`, `stream_ts_bounds`, `stream_runs`, `gatherer`,
//! `gather_runs` and `key_index::probe_ranged`.
//! Two deliberately wrong rewrites show the readers refuse an object whose
//! PAGE_DIR was not rewritten or whose PAGE_DIR section crc was not
//! recomputed. A stale BLOCKS section crc is accepted and reads identically
//! through the compared entry points, which do not verify it
//! (docs/log-segment-format.md).
#![allow(clippy::expect_used)]

use std::sync::OnceLock;

use bytes::Bytes;
use proptest::prelude::*;
use ravel_logseg::footer::{
    COMP_ZSTD, LogFooter, TRAILER_LEN, kind, open, trailer_version,
    write_footer_and_trailer_versioned,
};
use ravel_logseg::key_index::{KeyType, key8_i64, key8_str, probe_source};
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::record::COL_BODY;
use ravel_logseg::rlog_bloom::RlogBloomSection;
use ravel_logseg::{
    AttrValue, ColumnSelection, FieldSel, LogRecord, LogSegError, LogStreamId, ObjectIdentity,
    Predicate, RlogConfig, RlogRangeReader, RlogReader, RlogWriter, ScanStats, SegmentDirectories,
    SparseObject, read_section, stream_attrs_bytes,
};

const RECORDS: usize = 600;

fn sid(n: u8) -> LogStreamId {
    LogStreamId([n; 16])
}

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0x51; 16],
        shard: 3,
        writer_id: [0x15; 16],
        writer_epoch: 2,
        writer_seq: 9,
    }
}

/// Three streams; `body` carries a word (`rareN`) that appears in only a few
/// blocks so bloom pruning has something to prune, and `user` is absent on a
/// third of the rows so its chunks carry presence pages. With
/// `repetitive_body` every row group's body has a handful of distinct values,
/// so the writer may store the body chunk on a row-group dictionary page.
fn corpus(repetitive_body: bool) -> Vec<LogRecord> {
    (0..RECORDS)
        .map(|i| {
            let s = (i % 3) as u8;
            let body = if repetitive_body {
                format!("alpha beta rare{} gamma", i / 60)
            } else {
                format!("request {i} served rare{} path /p/{}", i / 60, i % 17)
            };
            let mut attrs = vec![
                ("code".to_string(), AttrValue::I64((i % 9) as i64)),
                ("path".to_string(), AttrValue::Str(format!("/p/{}", i % 17))),
            ];
            if i % 3 != 0 {
                attrs.push(("user".to_string(), AttrValue::Str(format!("u{}", i % 11))));
            }
            LogRecord {
                stream_id: sid(s + 1),
                stream_attrs: stream_attrs_bytes(
                    &[(
                        "service.name".to_string(),
                        AttrValue::Str(format!("svc{s}")),
                    )],
                    "scope",
                    "1",
                    &[],
                ),
                ts_ns: 1_000_000 + i as i64 * 1_000,
                observed_ts_ns: 2_000_000 + i as i64 * 1_000,
                severity_num: 9 + (i % 4) as u8,
                severity_text: ["INFO", "WARN", "ERROR"][i % 3].to_string(),
                body,
                trace_id: None,
                span_id: None,
                flags: (i % 2) as u32,
                attrs,
            }
        })
        .collect()
}

fn write(repetitive_body: bool) -> Vec<u8> {
    let cfg = RlogConfig {
        block_target_records: 16,
        group_target_blocks: 4,
        ..RlogConfig::default()
    };
    let mut w = RlogWriter::new(cfg, identity())
        .with_indexed_fields(vec!["user".to_string()])
        .with_key_index_fields(vec![
            ("code".to_string(), KeyType::I64),
            ("path".to_string(), KeyType::Str),
        ]);
    for r in corpus(repetitive_body) {
        w.push(r).expect("push");
    }
    w.finish().expect("finish")
}

/// The two fixtures, built once per test binary.
fn fixtures() -> &'static [Vec<u8>; 2] {
    static F: OnceLock<[Vec<u8>; 2]> = OnceLock::new();
    F.get_or_init(|| [write(false), write(true)])
}

fn page_dir_of(object: &[u8]) -> PageDir {
    let ftr = open(object).expect("open footer");
    let raw = read_section(
        object,
        ftr.section(kind::PAGE_DIR).expect("PAGE_DIR present"),
        &RlogConfig::default(),
    )
    .expect("read PAGE_DIR");
    PageDir::decode(&raw).expect("decode PAGE_DIR")
}

/// `(group index, chunk index within the group)`, in PAGE_DIR order.
type ChunkKey = (usize, usize);

fn chunk_keys(dir: &PageDir) -> Vec<ChunkKey> {
    dir.groups
        .iter()
        .enumerate()
        .flat_map(|(g, group)| (0..group.chunks.len()).map(move |c| (g, c)))
        .collect()
}

/// Every chunk except the body chunks keeps its relative order; every row
/// group's body chunk then follows, in group order, as one region at the end
/// of BLOCKS.
fn body_last(dir: &PageDir) -> Vec<ChunkKey> {
    let keys = chunk_keys(dir);
    let is_body = |&(g, c): &ChunkKey| dir.groups[g].chunks[c].column_id == COL_BODY;
    let mut order: Vec<ChunkKey> = keys.iter().copied().filter(|k| !is_body(k)).collect();
    order.extend(keys.iter().copied().filter(is_body));
    order
}

/// Which parts of the rewrite to perform. Both `true` is the correct rewrite;
/// each `false` is a plausible wrong implementation the tests rule out.
#[derive(Clone, Copy)]
struct Rewrite {
    page_dir: bool,
    page_dir_crc: bool,
    blocks_crc: bool,
}

const CORRECT: Rewrite = Rewrite {
    page_dir: true,
    page_dir_crc: true,
    blocks_crc: true,
};

/// Moves BLOCKS' column chunks into `order` and rebuilds the object around
/// them: PAGE_DIR re-encoded with the new chunk offsets (same compression),
/// every section after PAGE_DIR shifted by its length change, and the footer
/// rewritten with the new section table under the object's own trailer
/// version.
fn permute(object: &[u8], order: &[ChunkKey], how: Rewrite) -> Vec<u8> {
    let ftr = open(object).expect("open footer");
    let blocks = *ftr.section(kind::BLOCKS).expect("BLOCKS");
    let pd = *ftr.section(kind::PAGE_DIR).expect("PAGE_DIR");
    let dir = page_dir_of(object);

    // The writer layout this rewrite starts from: chunks tile BLOCKS from 0,
    // in PAGE_DIR order, with no gap (docs/log-segment-format.md "BLOCKS").
    let keys = chunk_keys(&dir);
    let mut at = 0u64;
    for &(g, c) in &keys {
        let (offset, len) = dir.groups[g].chunks[c].extent().expect("extent");
        assert_eq!(offset, at, "writer chunk ({g}, {c}) is not column-major");
        at += len;
    }
    assert_eq!(at, blocks.len, "chunks do not tile BLOCKS");
    let mut sorted = order.to_vec();
    sorted.sort_unstable();
    assert_eq!(sorted, keys, "order is not a permutation of the chunks");

    let blocks_start = blocks.offset as usize;
    let old_blocks = &object[blocks_start..blocks_start + blocks.len as usize];
    let mut new_blocks = Vec::with_capacity(old_blocks.len());
    let mut new_dir = dir.clone();
    for &(g, c) in order {
        let (offset, len) = dir.groups[g].chunks[c].extent().expect("extent");
        new_dir.groups[g].chunks[c].offset = new_blocks.len() as u64;
        new_blocks.extend_from_slice(&old_blocks[offset as usize..(offset + len) as usize]);
    }
    new_dir.reindex();

    let footer_len = u32::from_le_bytes(
        object[object.len() - TRAILER_LEN..object.len() - TRAILER_LEN + 4]
            .try_into()
            .expect("4 bytes"),
    ) as usize;
    let area_end = object.len() - TRAILER_LEN - footer_len;
    let pd_start = pd.offset as usize;
    let pd_end = pd_start + pd.len as usize;
    for s in &ftr.sections {
        if s.kind != kind::PAGE_DIR {
            let end = s.offset + s.len;
            assert!(
                end <= pd.offset || s.offset >= pd_end as u64,
                "section {} overlaps PAGE_DIR",
                s.kind
            );
        }
    }

    let (pd_stored, pd_uncomp) = if how.page_dir {
        let raw = new_dir.encode();
        let stored = if pd.comp == COMP_ZSTD {
            zstd::bulk::compress(&raw, 3).expect("zstd")
        } else {
            raw.clone()
        };
        (stored, raw.len() as u64)
    } else {
        (object[pd_start..pd_end].to_vec(), pd.uncomp_len)
    };

    let mut out = Vec::with_capacity(object.len() + 64);
    out.extend_from_slice(&object[..pd_start]);
    out[blocks_start..blocks_start + new_blocks.len()].copy_from_slice(&new_blocks);
    out.extend_from_slice(&pd_stored);
    out.extend_from_slice(&object[pd_end..area_end]);
    let delta = pd_stored.len() as i64 - pd.len as i64;

    let mut footer: LogFooter = ftr.clone();
    for s in &mut footer.sections {
        if s.kind == kind::PAGE_DIR {
            s.len = pd_stored.len() as u64;
            s.uncomp_len = pd_uncomp;
            if how.page_dir_crc {
                s.crc32c = crc32c::crc32c(&pd_stored);
            }
        } else if s.offset >= pd_end as u64 {
            s.offset = (s.offset as i64 + delta) as u64;
        }
        if s.kind == kind::BLOCKS && how.blocks_crc {
            s.crc32c = crc32c::crc32c(&new_blocks);
        }
    }
    let version = trailer_version(object).expect("trailer version");
    write_footer_and_trailer_versioned(&mut out, &footer, version);
    out
}

/// Every PAGE_DIR chunk's `(column_id, offset)`, group by group.
fn chunk_offsets(object: &[u8], column: Option<u32>) -> Vec<Vec<(u32, u64)>> {
    page_dir_of(object)
        .groups
        .iter()
        .map(|g| {
            g.chunks
                .iter()
                .filter(|c| column.is_none_or(|col| c.column_id == col))
                .map(|c| (c.column_id, c.offset))
                .collect()
        })
        .collect()
}

fn predicates() -> Vec<(Predicate, Vec<Predicate>)> {
    let body = |w: &str| Predicate::HasWord {
        field: FieldSel::Body,
        word: w.to_string(),
    };
    let ts = Predicate::TsRange {
        min_ns: 1_100_000,
        max_ns: 1_300_000,
    };
    vec![
        (Predicate::And(Vec::new()), Vec::new()),
        (body("rare3"), Vec::new()),
        (body("nowhere"), Vec::new()),
        (
            Predicate::AnyHasWord {
                field: FieldSel::Body,
                words: vec!["rare1".to_string(), "rare7".to_string()],
            },
            Vec::new(),
        ),
        (
            Predicate::Equals {
                field: FieldSel::Attr("user".to_string()),
                value: AttrValue::Str("u4".to_string()),
            },
            Vec::new(),
        ),
        (
            Predicate::Equals {
                field: FieldSel::Attr("code".to_string()),
                value: AttrValue::I64(5),
            },
            Vec::new(),
        ),
        (
            Predicate::Equals {
                field: FieldSel::SeverityText,
                value: AttrValue::Str("WARN".to_string()),
            },
            Vec::new(),
        ),
        (ts.clone(), Vec::new()),
        (Predicate::StreamIn(vec![sid(2)]), Vec::new()),
        (
            Predicate::Contains {
                key: "path".to_string(),
                needle: "/p/1".to_string(),
                negated: false,
            },
            Vec::new(),
        ),
        (Predicate::And(vec![body("rare2"), ts.clone()]), Vec::new()),
        (Predicate::And(Vec::new()), vec![ts]),
    ]
}

fn projections() -> Vec<ColumnSelection> {
    vec![
        ColumnSelection::all(),
        ColumnSelection::fixed_only(),
        ColumnSelection::fixed_only().with_body(),
        ColumnSelection::fixed_only()
            .with_severity_text()
            .with_attr("user"),
    ]
}

/// One `next_block_columnar` block: record count, survivors, and every row's
/// `ts` and `body` as the view serves them.
type ColumnarBlock = (usize, usize, Vec<(Option<i64>, Option<Vec<u8>>)>);

/// Everything the public read surface returns for one object.
#[derive(Debug, PartialEq)]
struct Observed {
    scans: Vec<(Vec<LogRecord>, ScanStats)>,
    projected: Vec<(Vec<usize>, Vec<Vec<LogRecord>>, ScanStats)>,
    columnar: Vec<Vec<ColumnarBlock>>,
    row_blocks: Vec<Vec<(Vec<usize>, ravel_logseg::ColumnarLogBatch)>>,
    subsets: Vec<Vec<LogRecord>>,
    raw_subsets: Vec<Vec<LogRecord>>,
    decoded_dirs: Vec<LogRecord>,
    ranged: Vec<RangedStream>,
    key_probes: Vec<Option<Vec<u32>>>,
    bloom: Vec<Vec<bool>>,
}

#[derive(Debug, PartialEq)]
struct RangedStream {
    span: Vec<LogRecord>,
    span_blocks: usize,
    locs: Vec<(Vec<usize>, Vec<LogRecord>)>,
    in_group: Vec<Vec<LogRecord>>,
    gathered: Vec<ravel_logseg::ranged::GatheredRows>,
    for_refs: Vec<ravel_logseg::ranged::GatheredRows>,
}

fn reader(object: &[u8]) -> Result<RlogReader<'_>, LogSegError> {
    RlogReader::new(object, &RlogConfig::default())
}

fn range_reader(object: &[u8]) -> Result<RlogRangeReader, LogSegError> {
    let cfg = RlogConfig::default();
    let ftr = open(object)?;
    let section = |k: u32| -> Result<Vec<u8>, LogSegError> {
        read_section(object, ftr.section(k).expect("section present"), &cfg)
    };
    let page_dir = section(kind::PAGE_DIR)?;
    RlogRangeReader::from_sections_with_page_dir(
        &ftr,
        &section(kind::STREAM_DIR)?,
        &section(kind::FIELD_DIR)?,
        &section(kind::SKIP_IDX)?,
        Some(&page_dir),
    )
}

fn slice(object: &[u8], start: u64, end: u64) -> &[u8] {
    &object[start as usize..end as usize]
}

/// What the public read surface returns for `object`, and the bytes its
/// open decompressed. Every `ScanStats` is taken net of those open bytes:
/// they count the directory sections, and a rewritten PAGE_DIR's varint
/// offsets can change its decompressed length by a few bytes without any
/// reader doing different work.
fn observe(object: &[u8]) -> Result<(Observed, u64), LogSegError> {
    let r = reader(object)?;
    let dirs: SegmentDirectories =
        RlogReader::<[u8]>::decode_directories(object, &RlogConfig::default())?;
    let open_bytes = dirs.open_decompressed_bytes();
    let net = |mut s: ScanStats| {
        s.decompressed_bytes = s
            .decompressed_bytes
            .checked_sub(open_bytes)
            .expect("scan counts the open's decompression");
        s
    };
    let preds = predicates();

    let mut scans = Vec::new();
    for (content, prune) in &preds {
        let (rows, stats) = r.scan_pruned(content, prune)?;
        scans.push((rows, net(stats)));
    }
    // `scan` is `scan_pruned` with no prune list; check it is still that.
    let (rows, stats) = r.scan(&preds[1].0)?;
    assert_eq!((rows, net(stats)), scans[1]);

    let mut projected = Vec::new();
    let mut columnar = Vec::new();
    let mut row_blocks = Vec::new();
    for (content, prune) in &preds {
        for cols in projections() {
            let mut cur = r.scan_blocks(content, prune, &cols)?;
            let survivors = cur.survivor_block_indices();
            let mut blocks = Vec::new();
            while let Some(rows) = cur.next_block(object)? {
                blocks.push(rows);
            }
            projected.push((survivors, blocks, net(cur.stats())));

            let mut cur = r.scan_blocks(content, prune, &cols)?;
            let mut views = Vec::new();
            while let Some(v) = cur.next_block_columnar(object)? {
                let rows = (0..v.record_count())
                    .map(|i| (v.ts(i), v.body(i).map(<[u8]>::to_vec)))
                    .collect();
                views.push((v.record_count(), v.surviving_count(), rows));
            }
            columnar.push(views);
        }
        let mut cur = r.scan_blocks(content, prune, &ColumnSelection::all())?;
        let mut gathered = Vec::new();
        while let Some(b) = cur.next_row_block(object)? {
            gathered.push((b.rows().to_vec(), b.gather(0..b.len())?));
        }
        row_blocks.push(gathered);
    }

    let total = r.scan_blocks(&preds[0].0, &[], &ColumnSelection::all())?;
    let every: Vec<usize> = total.survivor_block_indices();
    let picks: Vec<Vec<usize>> = vec![
        every.iter().copied().step_by(3).collect(),
        every.iter().rev().copied().step_by(5).collect(),
        every.last().copied().into_iter().collect(),
    ];
    let mut subsets = Vec::new();
    for pick in &picks {
        let mut cur = r.scan_blocks_subset(&preds[0].0, &[], &ColumnSelection::all(), pick)?;
        let mut rows = Vec::new();
        while let Some(b) = cur.next_block(object)? {
            rows.extend(b);
        }
        subsets.push(rows);
    }
    let mut raw_subsets = Vec::new();
    for (content, prune) in &preds {
        let expected = r
            .scan_blocks(content, prune, &ColumnSelection::all())?
            .survivor_block_indices();
        let wanted: Vec<usize> = expected.iter().copied().step_by(2).collect();
        let mut cur =
            r.scan_blocks_raw_subset(content, prune, &ColumnSelection::all(), &wanted, &expected)?;
        let mut rows = Vec::new();
        while let Some(b) = cur.next_block(object)? {
            rows.extend(b);
        }
        raw_subsets.push(rows);
    }

    let decoded_dirs = RlogReader::from_decoded(object, &dirs).scan(&preds[0].0)?.0;

    let rr = range_reader(object)?;
    let mut ranged = Vec::new();
    for s in 1..=4u8 {
        let id = sid(s);
        let Some(span) = rr.stream_block_span(&id)? else {
            assert_eq!(s, 4, "stream {s} missing");
            continue;
        };
        let span_rows = rr.decode_stream(&span, slice(object, span.start(), span.end()))?;
        let locs = rr.stream_blocks(&id)?.expect("stream has blocks");
        let mut loc_rows = Vec::new();
        let mut in_group = Vec::new();
        let mut gathered = Vec::new();
        let mut for_refs = Vec::new();
        for loc in &locs {
            let bytes = slice(object, loc.start(), loc.end());
            loc_rows.push((loc.block_indices().to_vec(), rr.decode_block(loc, bytes)?));
            for &b in loc.block_indices() {
                in_group.push(rr.decode_block_in_group(loc, b, bytes)?);
                let rows = rr.block_rows_in_group(loc, b, bytes)?;
                gathered.push(rows.gather(0..rows.row_count())?);
                let rows = rr.block_rows_for_refs(loc, b, bytes, |_| true)?;
                for_refs.push(rows.gather(0..rows.row_count())?);
            }
        }
        ranged.push(RangedStream {
            span: span_rows,
            span_blocks: span.block_count(),
            locs: loc_rows,
            in_group,
            gathered,
            for_refs,
        });
    }

    let ftr = open(object)?;
    let mut key_probes = Vec::new();
    for v in [0i64, 5, 8, 99] {
        key_probes.push(probe_source(
            &ftr,
            object,
            "code",
            KeyType::I64,
            &key8_i64(v),
        )?);
    }
    for v in ["/p/3", "/p/16", "/q"] {
        key_probes.push(probe_source(
            &ftr,
            object,
            "path",
            KeyType::Str,
            &key8_str(v),
        )?);
    }

    let field_dir = ravel_logseg::field_dir::FieldDir::decode(
        &read_section(
            object,
            ftr.section(kind::FIELD_DIR).expect("FIELD_DIR"),
            &RlogConfig::default(),
        )?,
        1 << 16,
        ftr.version,
    )?;
    let bloom_desc = ftr.section(kind::BLOOM).expect("BLOOM");
    let bloom_bytes = slice(
        object,
        bloom_desc.offset,
        bloom_desc.offset + bloom_desc.len,
    );
    let bloom_section = RlogBloomSection::parse(bloom_bytes, &field_dir)?;
    let tokens: [&[u8]; 5] = [b"rare0", b"rare3", b"rare9", b"alpha", b"nowhere"];
    let mut bloom = Vec::new();
    for i in 0..bloom_section.len() {
        let entry = bloom_section.entry(i)?;
        bloom.push(
            tokens
                .iter()
                .map(|t| entry.may_contain(COL_BODY, t))
                .collect(),
        );
    }

    Ok((
        Observed {
            scans,
            projected,
            columnar,
            row_blocks,
            subsets,
            raw_subsets,
            decoded_dirs,
            ranged,
            key_probes,
            bloom,
        },
        open_bytes,
    ))
}

fn page_dir_uncomp_len(object: &[u8]) -> u64 {
    open(object)
        .expect("open footer")
        .section(kind::PAGE_DIR)
        .expect("PAGE_DIR")
        .uncomp_len
}

/// A sparse source holding the whole object except the bytes of every body
/// chunk: a read that touches any body byte fails with `Unplaced`.
fn without_body(object: &[u8]) -> SparseObject {
    let ftr = open(object).expect("open footer");
    let blocks = ftr.section(kind::BLOCKS).expect("BLOCKS");
    let mut body: Vec<(u64, u64)> = page_dir_of(object)
        .groups
        .iter()
        .flat_map(|g| g.chunks.iter())
        .filter(|c| c.column_id == COL_BODY)
        .map(|c| {
            let (o, l) = c.extent().expect("extent");
            (blocks.offset + o, blocks.offset + o + l)
        })
        .collect();
    body.sort_unstable();
    let mut src = SparseObject::new(object.len() as u64);
    let mut at = 0u64;
    for (s, e) in body.into_iter().chain([(object.len() as u64, 0)]) {
        if s > at {
            src.place(at, Bytes::copy_from_slice(slice(object, at, s)))
                .expect("place");
        }
        at = at.max(e);
    }
    src
}

/// Rows a scan that never asks for `body` returns, read from a source with
/// every body byte missing.
fn scan_without_body(object: &[u8]) -> Result<Vec<Vec<LogRecord>>, LogSegError> {
    let src = without_body(object);
    let r = RlogReader::from_source(&src, &RlogConfig::default())?;
    let cols = ColumnSelection::fixed_only()
        .with_severity_text()
        .with_attr("user");
    let mut out = Vec::new();
    for (content, prune) in predicates() {
        if matches!(
            content,
            Predicate::HasWord { .. } | Predicate::AnyHasWord { .. }
        ) || matches!(&content, Predicate::And(a) if !a.is_empty())
        {
            continue;
        }
        let mut cur = r.scan_blocks(&content, &prune, &cols)?;
        let mut rows = Vec::new();
        while let Some(b) = cur.next_block(&src)? {
            rows.extend(b);
        }
        out.push(rows);
    }
    Ok(out)
}

fn assert_same_reads(original: &[u8], permuted: &[u8], what: &str) {
    let (before, open_before) = observe(original).expect("observe original");
    let (after, open_after) = observe(permuted).expect("observe permuted");
    // The open's decompression differs by exactly PAGE_DIR's length change.
    assert_eq!(
        i128::from(open_after) - i128::from(open_before),
        i128::from(page_dir_uncomp_len(permuted)) - i128::from(page_dir_uncomp_len(original)),
        "{what}: open decompressed bytes"
    );
    // Field by field, naming the first differing element, so a failure says
    // which entry point diverged without printing every row of the object.
    macro_rules! same {
        ($($field:ident),*) => {$(
            assert_eq!(
                before.$field.len(),
                after.$field.len(),
                "{what}: {} length differs under permuted order",
                stringify!($field)
            );
            for (i, (b, a)) in before.$field.iter().zip(&after.$field).enumerate() {
                assert!(
                    b == a,
                    "{what}: {}[{i}] differs under permuted order:\n{b:?}\nvs\n{a:?}",
                    stringify!($field)
                );
            }
        )*};
    }
    for (i, (b, a)) in before.scans.iter().zip(&after.scans).enumerate() {
        assert!(b.0 == a.0, "{what}: scans[{i}] rows differ");
        assert_eq!(b.1, a.1, "{what}: scans[{i}] stats differ");
    }
    same!(
        scans,
        projected,
        columnar,
        row_blocks,
        subsets,
        raw_subsets,
        decoded_dirs,
        ranged,
        key_probes,
        bloom
    );
    assert_eq!(before, after, "{what}: readers differ under permuted order");
    assert_eq!(
        scan_without_body(original).expect("original without body"),
        scan_without_body(permuted).expect("permuted without body"),
        "{what}: a scan without body differs"
    );
}

#[test]
fn fixtures_have_the_shape_the_tests_need() {
    for (i, object) in fixtures().iter().enumerate() {
        let dir = page_dir_of(object);
        assert!(dir.groups.len() >= 5, "fixture {i}: row groups");
        assert!(
            dir.groups.iter().all(|g| g.chunks.len() >= 8),
            "fixture {i}: columns per group"
        );
        assert!(
            dir.groups
                .iter()
                .all(|g| g.chunks.iter().any(|c| c.column_id == COL_BODY)),
            "fixture {i}: a body chunk in every group"
        );
        let (obs, _) = observe(object).expect("observe");
        assert_eq!(obs.scans[0].0.len(), RECORDS, "fixture {i}: all rows");
        // Prune results the comparison is about must actually prune.
        let (rows, stats) = &obs.scans[1];
        assert!(!rows.is_empty(), "fixture {i}: rare3 matches");
        assert!(
            stats.blocks_after_bloom < stats.blocks_after_skip,
            "fixture {i}: bloom prunes rare3: {stats:?}"
        );
        assert!(obs.key_probes.iter().any(Option::is_some));
        assert!(obs.bloom.iter().any(|v| v[1]) && obs.bloom.iter().any(|v| !v[1]));
        assert!(
            obs.ranged.iter().any(|s| s.locs.len() > 1),
            "fixture {i}: a stream spans several row groups"
        );
        // The body-less source really is missing the body: a scan that wants
        // it fails, so `scan_without_body` succeeding means no body read.
        let src = without_body(object);
        let r = RlogReader::from_source(&src, &RlogConfig::default()).expect("open sparse");
        let mut cur = r
            .scan_blocks(
                &Predicate::And(Vec::new()),
                &[],
                &ColumnSelection::fixed_only().with_body(),
            )
            .expect("scan");
        let err = cur.next_block(&src).expect_err("body bytes are absent");
        assert!(matches!(err, LogSegError::Unplaced { .. }), "{err:?}");
        assert!(!scan_without_body(object).expect("no body").is_empty());
    }
    // The repetitive body is stored on row-group dictionaries, the varied one
    // is not, so both chunk shapes move.
    let dict_body = |o: &[u8]| {
        page_dir_of(o)
            .groups
            .iter()
            .flat_map(|g| g.chunks.iter())
            .any(|c| c.column_id == COL_BODY && c.dict_page().is_some())
    };
    assert!(!dict_body(&fixtures()[0]));
    assert!(dict_body(&fixtures()[1]));
}

#[test]
fn body_contiguous_layout_reads_identically() {
    for (i, object) in fixtures().iter().enumerate() {
        let dir = page_dir_of(object);
        let permuted = permute(object, &body_last(&dir), CORRECT);

        // The permutation moved bytes: every group's body chunk sits
        // somewhere else, and the body chunks now tile the end of BLOCKS in
        // group order.
        let before = chunk_offsets(object, Some(COL_BODY));
        let after = chunk_offsets(&permuted, Some(COL_BODY));
        for (g, (b, a)) in before.iter().zip(&after).enumerate() {
            assert_ne!(b, a, "fixture {i}: group {g} body chunk did not move");
        }
        let pdir = page_dir_of(&permuted);
        let blocks_len = open(&permuted)
            .expect("open")
            .section(kind::BLOCKS)
            .expect("BLOCKS")
            .len;
        let mut body_extents: Vec<(u64, u64)> = pdir
            .groups
            .iter()
            .flat_map(|g| g.chunks.iter())
            .filter(|c| c.column_id == COL_BODY)
            .map(|c| c.extent().expect("extent"))
            .collect();
        let body_total: u64 = body_extents.iter().map(|e| e.1).sum();
        let mut at = blocks_len - body_total;
        for (o, l) in body_extents.drain(..) {
            assert_eq!(o, at, "fixture {i}: body region is contiguous");
            at += l;
        }
        assert_eq!(at, blocks_len);
        assert_ne!(object, &permuted);

        assert_same_reads(object, &permuted, &format!("fixture {i} body-last"));
    }
}

#[test]
fn permutation_without_page_dir_rewrite_is_refused() {
    for object in fixtures() {
        let dir = page_dir_of(object);
        let stale = permute(
            object,
            &body_last(&dir),
            Rewrite {
                page_dir: false,
                ..CORRECT
            },
        );
        // The directories still open: PAGE_DIR is untouched and consistent.
        let r = reader(&stale).expect("open");
        let err = r
            .scan(&Predicate::And(Vec::new()))
            .expect_err("stale PAGE_DIR must not decode");
        match &err {
            LogSegError::Corrupted(m) => {
                assert!(m.starts_with("page crc mismatch for column"), "{m}")
            }
            other => panic!("unexpected error {other:?}"),
        }
        let rr = range_reader(&stale).expect("range reader");
        let span = rr
            .stream_block_span(&sid(1))
            .expect("span")
            .expect("stream 1");
        let err = rr
            .decode_stream(&span, slice(&stale, span.start(), span.end()))
            .expect_err("stale PAGE_DIR must not decode in the range reader");
        assert!(
            matches!(&err, LogSegError::Corrupted(m) if m.contains("crc mismatch")),
            "{err:?}"
        );
    }
}

/// Whether `object`'s footer entry for `section_kind` still matches the
/// section's stored bytes.
fn section_crc_matches(object: &[u8], section_kind: u32) -> bool {
    let ftr = open(object).expect("open footer");
    let s = ftr.section(section_kind).expect("section");
    crc32c::crc32c(slice(object, s.offset, s.offset + s.len)) == s.crc32c
}

#[test]
fn permutation_with_stale_page_dir_crc_is_refused() {
    for object in fixtures() {
        let dir = page_dir_of(object);
        let stale = permute(
            object,
            &body_last(&dir),
            Rewrite {
                page_dir_crc: false,
                ..CORRECT
            },
        );
        assert!(!section_crc_matches(&stale, kind::PAGE_DIR));
        assert!(section_crc_matches(&stale, kind::BLOCKS));
        match reader(&stale).map(|_| ()) {
            Err(LogSegError::Corrupted(m)) => assert_eq!(m, "section crc mismatch"),
            other => panic!("expected a section crc refusal, got {other:?}"),
        }
        match range_reader(&stale).map(|_| ()) {
            Err(LogSegError::Corrupted(m)) => assert_eq!(m, "section crc mismatch"),
            other => panic!("expected a section crc refusal, got {other:?}"),
        }
    }
}

/// The writer stores a BLOCKS `Section.crc32c`, but `RlogReader::scan` does
/// not verify it: BLOCKS is read by page and by block, and the per-page and
/// per-block crcs are the checks on its bytes (docs/log-segment-format.md, the
/// paragraph after the checksum table). A permutation that leaves the BLOCKS
/// section crc stale reads exactly like one that recomputes it through every
/// entry point `assert_same_reads` compares.
#[test]
fn permutation_with_stale_blocks_crc_reads_identically() {
    for (i, object) in fixtures().iter().enumerate() {
        let dir = page_dir_of(object);
        let stale = permute(
            object,
            &body_last(&dir),
            Rewrite {
                blocks_crc: false,
                ..CORRECT
            },
        );
        assert!(!section_crc_matches(&stale, kind::BLOCKS));
        assert!(section_crc_matches(&stale, kind::PAGE_DIR));
        assert_same_reads(object, &stale, &format!("fixture {i} stale BLOCKS crc"));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// Any order of the chunks inside BLOCKS reads the same, so long as
    /// PAGE_DIR names where each chunk went.
    #[test]
    fn any_chunk_order_reads_identically(
        which in 0usize..2,
        perm in Just((0..4096usize).collect::<Vec<_>>()).prop_shuffle(),
    ) {
        let object = &fixtures()[which];
        let dir = page_dir_of(object);
        let keys = chunk_keys(&dir);
        prop_assert!(keys.len() <= perm.len(), "fixture has more chunks than the permutation");
        // The shuffled ids below `keys.len()`, in shuffled order, are a
        // uniform permutation of the chunks.
        let order: Vec<ChunkKey> =
            perm.iter().filter(|&&i| i < keys.len()).map(|&i| keys[i]).collect();
        prop_assume!(order != keys);
        let permuted = permute(object, &order, CORRECT);
        prop_assert_ne!(chunk_offsets(object, None), chunk_offsets(&permuted, None));
        assert_same_reads(object, &permuted, &format!("fixture {which} order {order:?}"));
    }
}
