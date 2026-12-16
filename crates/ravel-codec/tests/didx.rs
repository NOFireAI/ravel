//! The derived-index container and the count-index codec
//! (docs/adrs/5255-persistent-count-index.md decisions 3 and 4), read only
//! through the ranged API a reader uses: a tail read, one DICT block, one
//! payload. Layout facts the tests rely on (offsets inside the prefix, the
//! trailer and the directory) are taken from docs/catalog-and-mvcc.md,
//! "Derived-index objects", not from the codec, so a drift between the two
//! fails here.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::ops::Range;

use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use prost::Message;
use ravel_codec::count_index::{
    CI_CAP, CountIndexBuilder, CountIndexOutput, CountIndexStats, CountStream, IndexedTerm,
};
use ravel_codec::didx::{
    COUNT_INDEX_GRAMMAR_VERSION, CountIndexBinding, CountIndexMeta, CoveredObject, DictEntry,
    DidxError, FORM_BITSET, FORM_DENSE, MAX_BUILDER_ID_BYTES, MAX_NEED_MORE_BYTES, MAX_OBJECTS,
    ParsedTail, Section,
    TAIL_READ_BYTES, TailRead, Unsupported, cidx_key, decode_dict_block, decode_payload,
    encode_count_index, parse_tail, payload_form_for,
};
use ravel_codec::tokenizer::{TOKENIZER_ID, TokenizerId};
use ravel_proto::catalog::v1::DerivedIndexHeader;

// Layout constants from docs/catalog-and-mvcc.md, "Derived-index objects".
const PREFIX_LEN: usize = 24;
const TRAILER_LEN: usize = 16;
const DIR_ENTRY_LEN: usize = 21;
const SECTIONS: usize = 5;
// Directory order: DICT, PAYLOAD, OBJECTS, SPARSE, META.
const DICT: usize = 0;
const PAYLOAD: usize = 1;
const OBJECTS: usize = 2;
const SPARSE: usize = 3;
const META: usize = 4;

fn binding() -> CountIndexBinding {
    CountIndexBinding {
        tenant_hash: [0x5a; 16],
        signal: 2,
        shard: 7,
        ingest_hour: 495_734,
        input_set_hash: [0x11; 32],
    }
}

fn meta() -> CountIndexMeta {
    CountIndexMeta {
        builder_budget_bytes: 160 << 20,
        builder_id: "ravel-maintain test".to_string(),
    }
}

fn stats(tokenizer: TokenizerId) -> CountIndexStats {
    CountIndexStats {
        tokenizer,
        share_bytes: 0,
        evictions: 0,
        room_refusals: 0,
        filter_refusals: 0,
        peak_accounted_bytes: 0,
        merge_peak_bytes: 0,
        merge_dropped: 0,
        passing_terms: 0,
    }
}

type Terms = BTreeMap<Vec<u8>, Vec<(u64, u64)>>;
/// A term's `(df, rows_total, counts)` as a reader decodes it.
type Answer = (u64, u64, Vec<(u64, u64)>);
type BindingEdit = fn(&mut CountIndexBinding);

fn output(total_blocks: u64, terms: &Terms) -> CountIndexOutput {
    CountIndexOutput {
        total_blocks,
        terms: terms
            .iter()
            .map(|(t, c)| IndexedTerm {
                term: t.clone(),
                df: c.len() as u64,
                rows_total: c.iter().map(|&(_, r)| r).sum(),
                counts: CountStream::from_counts(c.iter().copied()).unwrap(),
            })
            .collect(),
        stats: stats(TOKENIZER_ID),
        abandoned: None,
    }
}

fn objects(block_counts: &[u32]) -> Vec<CoveredObject> {
    block_counts
        .iter()
        .enumerate()
        .map(|(i, &block_count)| CoveredObject {
            content_hash: *blake3::hash(&(i as u64).to_le_bytes()).as_bytes(),
            block_count,
        })
        .collect()
}

fn tail_of(object: &[u8]) -> &[u8] {
    let n = object.len().min(TAIL_READ_BYTES as usize);
    &object[object.len() - n..]
}

/// Reads like a reader: the tail, then each range `NeedMore` names. Returns
/// the parsed tail and the extra ranges fetched.
fn read_tail(
    object: &[u8],
    expected: &CountIndexBinding,
) -> Result<(ParsedTail, Vec<Range<u64>>), DidxError> {
    read_tail_from(object, tail_of(object).len(), expected)
}

/// [`read_tail`] from a first read of the object's last `first` bytes. Each
/// range asked for is at most `MAX_NEED_MORE_BYTES`.
fn read_tail_from(
    object: &[u8],
    first: usize,
    expected: &CountIndexBinding,
) -> Result<(ParsedTail, Vec<Range<u64>>), DidxError> {
    let size = object.len() as u64;
    let mut start = object.len() - first;
    let mut extra = Vec::new();
    // Trailer, prefix, META and OBJECTS at most.
    for _ in 0..4 {
        match parse_tail(&object[start..], size, expected)? {
            TailRead::Parsed(t) => return Ok((*t, extra)),
            TailRead::NeedMore(r) => {
                assert_eq!(r.end, start as u64, "NeedMore ends where the bytes start");
                assert!(r.start < r.end);
                assert!(r.end - r.start <= MAX_NEED_MORE_BYTES, "{r:?}");
                start = r.start as usize;
                extra.push(r);
            }
        }
    }
    panic!("parse_tail asked for more four times");
}

fn slice(object: &[u8], r: &Range<u64>) -> Vec<u8> {
    object[r.start as usize..r.end as usize].to_vec()
}

/// One term's counts through the ranged API, `None` when not indexed.
fn ranged_counts(
    tail: &ParsedTail,
    object: &[u8],
    term: &[u8],
) -> Result<Option<Answer>, DidxError> {
    let Some(block) = tail.dict_block_for(term) else {
        return Ok(None);
    };
    let Some(entry) = tail.lookup_term(&block, &slice(object, &block.range), term)? else {
        return Ok(None);
    };
    let stream = tail.decode_payload(&slice(object, &tail.payload_range(&entry)), &entry)?;
    let counts = stream.iter().collect::<Result<Vec<_>, _>>().unwrap();
    Ok(Some((entry.df, entry.rows_total, counts)))
}

fn le_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn le_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// The documented layout, read from the bytes.
struct Layout {
    prefix_offset: usize,
    header: Range<usize>,
    dir: Range<usize>,
    /// (offset, len) per section, in directory order.
    sections: Vec<Range<usize>>,
}

fn layout(object: &[u8]) -> Layout {
    let n = object.len();
    let trailer = &object[n - TRAILER_LEN..];
    assert_eq!(&trailer[12..16], b"RDXT");
    let prefix_offset = le_u64(trailer, 0) as usize;
    let prefix = &object[prefix_offset..prefix_offset + PREFIX_LEN];
    assert_eq!(&prefix[..4], b"RDX1");
    let header_len = le_u32(prefix, 8) as usize;
    let dir_len = le_u32(prefix, 12) as usize;
    assert_eq!(dir_len, SECTIONS * DIR_ENTRY_LEN);
    let header = prefix_offset + PREFIX_LEN..prefix_offset + PREFIX_LEN + header_len;
    let dir = header.end..header.end + dir_len;
    assert_eq!(dir.end + TRAILER_LEN, n);
    let sections = (0..SECTIONS)
        .map(|i| {
            let e = &object[dir.start + i * DIR_ENTRY_LEN..];
            let off = le_u64(e, 1) as usize;
            off..off + le_u64(e, 9) as usize
        })
        .collect();
    Layout {
        prefix_offset,
        header,
        dir,
        sections,
    }
}

/// Rebuilds the object with valid crcs after `edit` changes the container
/// version, the kind, the header, or OBJECTS, SPARSE and META (passed in
/// that order, each kept at its length).
fn reseal(
    object: &[u8],
    edit: impl FnOnce(&mut [u8; PREFIX_LEN], &mut DerivedIndexHeader, &mut [Vec<u8>; 3]),
) -> Vec<u8> {
    let l = layout(object);
    let mut prefix: [u8; PREFIX_LEN] = object[l.prefix_offset..l.prefix_offset + PREFIX_LEN]
        .try_into()
        .unwrap();
    let mut header = DerivedIndexHeader::decode(&object[l.header.clone()]).unwrap();
    let kinds = [OBJECTS, SPARSE, META];
    let mut tail_sections = kinds.map(|k| object[l.sections[k].clone()].to_vec());
    edit(&mut prefix, &mut header, &mut tail_sections);
    let mut out = object[..l.sections[OBJECTS].start].to_vec();
    let mut dir = object[l.dir.clone()].to_vec();
    for (k, bytes) in kinds.iter().zip(&tail_sections) {
        assert_eq!(bytes.len(), l.sections[*k].len());
        out.extend_from_slice(bytes);
        let at = k * DIR_ENTRY_LEN + 17;
        dir[at..at + 4].copy_from_slice(&crc32c::crc32c(bytes).to_le_bytes());
    }
    let header = header.encode_to_vec();
    prefix[8..12].copy_from_slice(&(header.len() as u32).to_le_bytes());
    let hcrc = crc32c::crc32c_append(crc32c::crc32c(&prefix[..16]), &header);
    prefix[16..20].copy_from_slice(&hcrc.to_le_bytes());
    prefix[20..24].copy_from_slice(&crc32c::crc32c(&dir).to_le_bytes());
    out.extend_from_slice(&prefix);
    out.extend_from_slice(&header);
    out.extend_from_slice(&dir);
    out.extend_from_slice(&object[object.len() - TRAILER_LEN..]);
    out
}

/// The section kind bytes, in directory order.
const SECTION_KINDS: [u8; SECTIONS] = [2, 4, 1, 3, 5];
/// A directory listing a five-section body in object order.
const IN_ORDER: [usize; SECTIONS] = [0, 1, 2, 3, 4];

/// An object's header bytes and its sections as `(kind, bytes)`, in object
/// order.
fn parts(object: &[u8]) -> (Vec<u8>, Vec<(u8, Vec<u8>)>) {
    let l = layout(object);
    let sections = SECTION_KINDS
        .iter()
        .zip(&l.sections)
        .map(|(&k, r)| (k, object[r.clone()].to_vec()))
        .collect();
    (object[l.header.clone()].to_vec(), sections)
}

/// What [`assemble`] writes.
struct Frame<'a> {
    version: u8,
    kind: u8,
    header: &'a [u8],
    /// Sections, in object order.
    body: &'a [(u8, Vec<u8>)],
    /// The directory's entries, as indexes into `body`.
    dir_order: &'a [usize],
    /// Bytes between the directory and the trailer.
    extra: &'a [u8],
    /// Edits the prefix before `header_crc32c` is computed over it.
    edit_prefix: fn(&mut [u8; PREFIX_LEN]),
}

/// A container version 1, kind 1 frame of `body`.
fn frame<'a>(header: &'a [u8], body: &'a [(u8, Vec<u8>)], dir_order: &'a [usize]) -> Frame<'a> {
    Frame {
        version: 1,
        kind: 1,
        header,
        body,
        dir_order,
        extra: &[],
        edit_prefix: |_| {},
    }
}

/// Writes a container with every crc valid, laid out as the doc states: the
/// sections, then the prefix (`dir_len` and `dir_crc32c` of the directory
/// written, then `edit_prefix`), the header, the directory, `extra` and the
/// trailer.
fn assemble(f: &Frame) -> Vec<u8> {
    let mut out = Vec::new();
    let mut offsets = Vec::new();
    for (_, bytes) in f.body {
        offsets.push(out.len() as u64);
        out.extend_from_slice(bytes);
    }
    let mut dir = Vec::new();
    for &i in f.dir_order {
        let (kind, bytes) = &f.body[i];
        dir.push(*kind);
        dir.extend_from_slice(&offsets[i].to_le_bytes());
        dir.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        dir.extend_from_slice(&crc32c::crc32c(bytes).to_le_bytes());
    }
    let prefix_offset = (out.len() as u64).to_le_bytes();
    let mut prefix = [0u8; PREFIX_LEN];
    prefix[..4].copy_from_slice(b"RDX1");
    prefix[4] = f.version;
    prefix[5] = f.kind;
    prefix[8..12].copy_from_slice(&(f.header.len() as u32).to_le_bytes());
    prefix[12..16].copy_from_slice(&(dir.len() as u32).to_le_bytes());
    prefix[20..24].copy_from_slice(&crc32c::crc32c(&dir).to_le_bytes());
    (f.edit_prefix)(&mut prefix);
    let hcrc = crc32c::crc32c_append(crc32c::crc32c(&prefix[..16]), f.header);
    prefix[16..20].copy_from_slice(&hcrc.to_le_bytes());
    out.extend_from_slice(&prefix);
    out.extend_from_slice(f.header);
    out.extend_from_slice(&dir);
    out.extend_from_slice(f.extra);
    out.extend_from_slice(&prefix_offset);
    out.extend_from_slice(&crc32c::crc32c(&prefix_offset).to_le_bytes());
    out.extend_from_slice(b"RDXT");
    out
}

fn corrupt_reason(r: Result<impl std::fmt::Debug, DidxError>) -> (Section, String) {
    match r {
        Err(DidxError::Corrupt { section, reason }) => (section, reason),
        other => panic!("expected Corrupt, got {other:?}"),
    }
}

fn corrupt_section(r: Result<impl std::fmt::Debug, DidxError>) -> Section {
    corrupt_reason(r).0
}

/// `n` distinct terms of `len` bytes.
fn terms_of_len(n: usize, len: usize) -> Vec<Vec<u8>> {
    (0..n)
        .map(|i| {
            let mut t = format!("{i:08}").into_bytes();
            t.resize(len, b'x');
            t
        })
        .collect()
}

/// A fixture with three DICT blocks and both payload forms.
fn fixture() -> (Vec<u8>, Terms) {
    let blocks = objects(&[3, 5, 2, 6]);
    let total = 16u64;
    let mut terms = Terms::new();
    for (i, t) in terms_of_len(300, 9).into_iter().enumerate() {
        let i = i as u64;
        let counts: Vec<(u64, u64)> = if i.is_multiple_of(2) {
            (0..total).map(|b| (b, 1 + (b * i) % 40)).collect()
        } else {
            vec![(i % 8, 1 + i), (8 + i % 8, 2)]
        };
        terms.insert(t, counts);
    }
    let enc = encode_count_index(&binding(), &blocks, &output(total, &terms), &meta()).unwrap();
    assert_eq!(enc.blake3, *blake3::hash(&enc.bytes).as_bytes());
    (enc.bytes, terms)
}

#[test]
fn fixture_reads_back_through_the_ranged_api() {
    let (object, terms) = fixture();
    let (tail, extra) = read_tail(&object, &binding()).unwrap();
    assert!(extra.is_empty());
    assert_eq!(tail.dict_block_count(), 3);
    assert_eq!(tail.meta().term_count, 300);
    assert_eq!(tail.meta().grammar_version, COUNT_INDEX_GRAMMAR_VERSION);
    assert_eq!((tail.meta().divisor, tail.meta().cap), (16, 4096));
    assert_eq!(tail.meta().builder_budget_bytes, 160 << 20);
    assert_eq!(tail.meta().builder_id, "ravel-maintain test");
    assert_eq!(tail.object_block_ranges(), vec![0..3, 3..8, 8..10, 10..16]);
    for (t, counts) in &terms {
        let rows: u64 = counts.iter().map(|&(_, r)| r).sum();
        assert_eq!(
            ranged_counts(&tail, &object, t).unwrap(),
            Some((counts.len() as u64, rows, counts.clone()))
        );
    }
    for absent in [&b"0"[..], b"00000000y", b"zzz", b"00000150xx"] {
        assert_eq!(ranged_counts(&tail, &object, absent).unwrap(), None);
    }
    assert_eq!(tail.verify_whole(&object).unwrap().len(), 300);
}

#[test]
fn real_builder_output_round_trips() {
    let mut b = CountIndexBuilder::new(160 << 20, TOKENIZER_ID).unwrap();
    let rows: [&[&str]; 4] = [
        &["error", "disk", "full"],
        &["error", "timeout"],
        &["ok"],
        &["error", "ok", "ok"],
    ];
    for block in 0..20u64 {
        b.begin_block().unwrap();
        for (i, row) in rows.iter().enumerate() {
            if !(block + i as u64).is_multiple_of(3) {
                b.add_row(row.iter().map(|s| s.as_bytes())).unwrap();
            }
        }
        b.end_block().unwrap();
    }
    let out = b.finish(20, 1 << 30).unwrap();
    assert!(!out.terms.is_empty());
    let enc = encode_count_index(&binding(), &objects(&[12, 8]), &out, &meta()).unwrap();
    let (tail, _) = read_tail(&enc.bytes, &binding()).unwrap();
    for t in &out.terms {
        let want: Vec<(u64, u64)> = t.counts.iter().collect::<Result<_, _>>().unwrap();
        assert_eq!(
            ranged_counts(&tail, &enc.bytes, &t.term).unwrap(),
            Some((t.df, t.rows_total, want))
        );
    }
}

/// Random outputs: small ones, and ones over 1,700 objects that take the
/// NeedMore path. Every term decodes back exactly through the ranged API,
/// and an output carrying a term over 64 bytes is refused at encode.
#[test]
fn cidx_round_trip() {
    let small = (
        prop::collection::vec(1u32..=6, 1..40),
        prop::collection::vec(prop::collection::vec(any::<u8>(), 1..=64), 0..300),
    );
    let large = (
        prop::collection::vec(1u32..=1, 1_750..1_900),
        prop::collection::vec(prop::collection::vec(any::<u8>(), 1..=64), 0..12),
    );
    let strategy = (
        prop_oneof![3 => small, 1 => large],
        any::<u64>(),
        prop::option::weighted(0.1, 65usize..=200),
    );
    let mut runner = TestRunner::new(Config {
        cases: 96,
        source_file: Some(file!()),
        ..Config::default()
    });
    let need_more_cases = std::cell::Cell::new(0u32);
    let refused_cases = std::cell::Cell::new(0u32);
    runner
        .run(&strategy, |((block_counts, raw_terms), seed, long)| {
            let total: u64 = block_counts.iter().map(|&b| u64::from(b)).sum();
            let mut terms = Terms::new();
            for (i, t) in raw_terms.into_iter().enumerate() {
                let mut state = seed ^ (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let mut next = || {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    state >> 33
                };
                // Density from just over 1/16 to every block.
                let keep = 1 + next() % 16;
                let mut counts: Vec<(u64, u64)> = Vec::new();
                for b in 0..total {
                    if next() % 16 >= keep {
                        continue;
                    }
                    let rows = match next() % 8 {
                        0 => 1 + next() % u64::from(u32::MAX),
                        1..=3 => 1,
                        _ => 1 + next() % 300,
                    };
                    counts.push((b, rows));
                }
                if counts.len() as u64 * 16 > total {
                    terms.insert(t, counts);
                }
            }
            while terms.len() > CI_CAP {
                terms.pop_last();
            }
            let blocks = objects(&block_counts);
            if let Some(len) = long {
                let mut with_long = terms.clone();
                with_long.insert(vec![b'q'; len], (0..total).map(|b| (b, 1)).collect());
                let r =
                    encode_count_index(&binding(), &blocks, &output(total, &with_long), &meta());
                prop_assert!(matches!(r, Err(DidxError::Encode(_))), "{r:?}");
                refused_cases.set(refused_cases.get() + 1);
            }
            let enc = encode_count_index(&binding(), &blocks, &output(total, &terms), &meta())
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let (tail, extra) = read_tail(&enc.bytes, &binding())
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let l = layout(&enc.bytes);
            let tail_start = enc.bytes.len() - tail_of(&enc.bytes).len();
            let objects_at = l.sections[OBJECTS].start;
            if objects_at < tail_start {
                prop_assert_eq!(extra, vec![objects_at as u64..tail_start as u64]);
                need_more_cases.set(need_more_cases.get() + 1);
            } else {
                prop_assert!(extra.is_empty());
            }
            prop_assert_eq!(&tail.objects, &blocks);
            prop_assert_eq!(tail.meta().total_blocks, total);
            prop_assert_eq!(tail.meta().term_count, terms.len() as u64);
            for (t, counts) in &terms {
                let rows: u64 = counts.iter().map(|&(_, r)| r).sum();
                let got = ranged_counts(&tail, &enc.bytes, t)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                prop_assert_eq!(got, Some((counts.len() as u64, rows, counts.clone())));
            }
            let all = tail
                .verify_whole(&enc.bytes)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(all.len(), terms.len());
            Ok(())
        })
        .unwrap();
    assert!(need_more_cases.get() > 0, "no case took the NeedMore path");
    assert!(
        refused_cases.get() > 0,
        "no case carried a term over 64 bytes"
    );
}

#[test]
fn cidx_each_range_validates() {
    let (object, terms) = fixture();
    let l = layout(&object);
    let n = object.len();
    let read = |o: &[u8]| read_tail(o, &binding()).map(|_| ());
    let flip = |at: usize| {
        let mut o = object.clone();
        o[at] ^= 0x40;
        o
    };

    // Every byte of the tail. A byte under a crc fails that crc, so the
    // reason names it: a check of the bytes' grammar alone does not pass
    // here. The prefix's magic is checked as the prefix; its bytes 4..16
    // and header_crc32c under the header's crc, before the container
    // version is read; its dir_crc32c against the directory.
    let p = l.prefix_offset;
    // A header_len flip either still ends the header before the trailer,
    // and fails the header's crc, or does not, and the prefix is refused
    // before any crc can be located.
    for at in p + 8..p + 12 {
        let (section, reason) = corrupt_reason(read(&flip(at)));
        match section {
            Section::Header => assert!(reason.contains("crc32c"), "byte {at}: {reason}"),
            Section::Prefix => assert!(reason.contains("past the trailer"), "byte {at}: {reason}"),
            other => panic!("byte {at}: {other:?} {reason}"),
        }
    }
    let regions = [
        (n - TRAILER_LEN..n - 4, Section::Trailer, true),
        (n - 4..n, Section::Trailer, false),
        (p..p + 4, Section::Prefix, false),
        (p + 4..p + 8, Section::Header, true),
        (p + 12..p + 20, Section::Header, true),
        (p + 20..p + 24, Section::Directory, true),
        (l.header.clone(), Section::Header, true),
        (l.dir.clone(), Section::Directory, true),
        (l.sections[OBJECTS].clone(), Section::Objects, true),
        (l.sections[SPARSE].clone(), Section::Sparse, true),
        (l.sections[META].clone(), Section::Meta, true),
    ];
    for (range, want, by_crc) in regions {
        for at in range {
            let (section, reason) = corrupt_reason(read(&flip(at)));
            assert_eq!(section, want, "byte {at}: {reason}");
            if by_crc {
                assert!(reason.contains("crc32c"), "byte {at}: {reason}");
            }
        }
    }

    // DICT and PAYLOAD are outside what the tail parse interprets; a flip
    // there leaves it valid and fails the one range that holds it.
    let (tail, _) = read_tail(&object, &binding()).unwrap();
    let block = tail.dict_block(1).unwrap();
    let term = terms.keys().nth(200).unwrap();
    assert_eq!(tail.dict_block_for(term), Some(block.clone()));
    for at in block.range.start as usize..block.range.end as usize {
        let o = flip(at);
        let (t, _) = read_tail(&o, &binding()).unwrap();
        let r = t.lookup_term(&block, &slice(&o, &block.range), term);
        let (section, reason) = corrupt_reason(r);
        assert_eq!(section, Section::Dict, "DICT byte {at}");
        assert!(reason.contains("crc32c"), "DICT byte {at}: {reason}");
        // The other blocks still answer.
        assert!(
            ranged_counts(&t, &o, terms.keys().next().unwrap())
                .unwrap()
                .is_some()
        );
    }
    let entry = tail
        .lookup_term(&block, &slice(&object, &block.range), term)
        .unwrap()
        .unwrap();
    let pr = tail.payload_range(&entry);
    for at in pr.start as usize..pr.end as usize {
        let o = flip(at);
        let (t, _) = read_tail(&o, &binding()).unwrap();
        let e = t
            .lookup_term(&block, &slice(&o, &block.range), term)
            .unwrap()
            .unwrap();
        let r = t.decode_payload(&slice(&o, &t.payload_range(&e)), &e);
        let (section, reason) = corrupt_reason(r);
        assert_eq!(section, Section::Payload, "payload byte {at}");
        assert!(reason.contains("crc32c"), "payload byte {at}: {reason}");
    }

    // A payload that keeps df, rows_total and its length but moves rows
    // between blocks decodes under every grammar check; only the entry's
    // crc32c refuses it, and no count comes back.
    let odd = terms.keys().nth(201).unwrap();
    let mut moved = terms.clone();
    let c = moved.get_mut(odd).unwrap();
    let (a, b) = (c[0].1, c[1].1);
    assert_ne!(a, b);
    c[0].1 = b;
    c[1].1 = a;
    let other = encode_count_index(
        &binding(),
        &objects(&[3, 5, 2, 6]),
        &output(16, &moved),
        &meta(),
    )
    .unwrap()
    .bytes;
    let (other_tail, _) = read_tail(&other, &binding()).unwrap();
    let ob = other_tail.dict_block_for(odd).unwrap();
    let oe = other_tail
        .lookup_term(&ob, &slice(&other, &ob.range), odd)
        .unwrap()
        .unwrap();
    let e = tail
        .lookup_term(&block, &slice(&object, &block.range), odd)
        .unwrap()
        .unwrap();
    let (pr, opr) = (tail.payload_range(&e), other_tail.payload_range(&oe));
    // DICT's compressed size can differ, so the ranges can start apart.
    assert_eq!(pr.end - pr.start, opr.end - opr.start);
    let mut spliced = object.clone();
    spliced[pr.start as usize..pr.end as usize].copy_from_slice(&slice(&other, &opr));
    assert_ne!(spliced, object);
    let r = tail.decode_payload(&slice(&spliced, &pr), &e);
    let (section, reason) = corrupt_reason(r);
    assert_eq!(section, Section::Payload);
    assert!(reason.contains("crc32c"), "{reason}");
    // A whole-object read catches the same flips through the section crcs.
    let o = flip(l.sections[DICT].start);
    let (t, _) = read_tail(&o, &binding()).unwrap();
    assert_eq!(corrupt_section(t.verify_whole(&o)), Section::Dict);
    let o = flip(l.sections[PAYLOAD].end - 1);
    let (t, _) = read_tail(&o, &binding()).unwrap();
    assert_eq!(corrupt_section(t.verify_whole(&o)), Section::Payload);
}

#[test]
fn truncated_or_short_tails_are_typed() {
    let (object, _) = fixture();
    let size = object.len() as u64;
    // Every truncation of the object read as a whole object of that size.
    for len in 0..object.len() {
        let r = parse_tail(&object[..len], len as u64, &binding());
        assert!(
            matches!(r, Err(DidxError::Corrupt { .. })),
            "len {len}: {r:?}"
        );
    }
    // A tail shorter than the trailer asks for the rest, never guesses.
    for len in [0usize, 5, 15, 16, 30] {
        match parse_tail(&object[object.len() - len..], size, &binding()).unwrap() {
            TailRead::NeedMore(r) => assert_eq!(r.end, size - len as u64),
            TailRead::Parsed(_) => panic!("parsed from {len} bytes"),
        }
    }
    let r = parse_tail(&object, size - 1, &binding());
    assert_eq!(corrupt_section(r), Section::Trailer);
}

#[test]
fn header_field_mismatch_is_corrupt() {
    let (object, _) = fixture();
    let fields: [(&str, BindingEdit); 5] = [
        ("tenant_hash", |b| b.tenant_hash[3] ^= 1),
        ("signal", |b| b.signal = 1),
        ("shard", |b| b.shard += 1),
        ("ingest_hour", |b| b.ingest_hour -= 1),
        ("input_set_hash", |b| b.input_set_hash[31] ^= 1),
    ];
    for (name, change) in fields {
        let mut want = binding();
        change(&mut want);
        match read_tail(&object, &want) {
            Err(DidxError::Corrupt {
                section: Section::Header,
                reason,
            }) => assert!(reason.contains(name), "{name}: {reason}"),
            other => panic!("{name}: {other:?}"),
        }
    }
    // OBJECTS no longer hashing to the header's digest is corrupt too.
    let o = reseal(&object, |_, h, _| h.objects_digest[0] ^= 1);
    match read_tail(&o, &binding()) {
        Err(DidxError::Corrupt {
            section: Section::Objects,
            reason,
        }) => assert!(reason.contains("objects_digest"), "{reason}"),
        other => panic!("{other:?}"),
    }
    // A reseal that changes nothing reads back.
    assert!(read_tail(&reseal(&object, |_, _, _| {}), &binding()).is_ok());
}

#[test]
fn unknown_container_kind_or_grammar_is_incompatible() {
    use Unsupported::*;
    let (object, _) = fixture();
    let (header, body) = parts(&object);
    assert_eq!(assemble(&frame(&header, &body, &IN_ORDER)), object);

    // META of a grammar version 2, of another length than version 1's.
    let mut v2 = body.clone();
    v2[META].1 = vec![2, 0, 0xa5, 0x5a, 7];
    let mut sixth = v2.clone();
    sixth.push((6, b"a section grammar 1 does not have".to_vec()));
    let mut meta_first = v2.clone();
    meta_first.rotate_right(1);
    let kind2_body = vec![(1u8, b"abc".to_vec())];
    let v2_header: &[u8] = b"a container version 2 header";

    let cases: Vec<(&str, Vec<u8>, Unsupported)> = vec![
        (
            "container version 2",
            reseal(&object, |p, _, _| p[4] = 2),
            ContainerVersion,
        ),
        (
            "container version 2 using the reserved bytes, both length-free \
             prefix words and bytes between the directory and the trailer",
            assemble(&Frame {
                version: 2,
                header: v2_header,
                extra: &[0xee; 13],
                edit_prefix: |p| {
                    p[6..8].copy_from_slice(&[7, 9]);
                    p[12..16].copy_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
                    p[20..24].copy_from_slice(&[1, 2, 3, 4]);
                },
                ..frame(&header, &body, &IN_ORDER)
            }),
            ContainerVersion,
        ),
        ("kind 2", reseal(&object, |p, _, _| p[5] = 2), Kind),
        (
            "kind 2 with a smaller directory and header",
            assemble(&Frame {
                kind: 2,
                header: b"k2",
                ..frame(&header, &kind2_body, &[0])
            }),
            Kind,
        ),
        (
            "grammar version 2",
            assemble(&frame(&header, &v2, &IN_ORDER)),
            GrammarVersion,
        ),
        (
            "grammar version 2 with a sixth section",
            assemble(&frame(&header, &sixth, &[0, 1, 2, 3, 4, 5])),
            GrammarVersion,
        ),
        (
            "grammar version 2 with a reordered directory",
            assemble(&frame(&header, &v2, &[4, 3, 2, 1, 0])),
            GrammarVersion,
        ),
        (
            "grammar version 2 with META first in the object",
            assemble(&frame(&header, &meta_first, &IN_ORDER)),
            GrammarVersion,
        ),
        (
            "20-byte tokenizer_tables",
            reseal(&object, |_, h, _| h.tokenizer_tables.extend([0; 4])),
            Tokenizer,
        ),
        (
            "tokenizer rules",
            reseal(&object, |_, h, _| h.tokenizer_rules = 2),
            Tokenizer,
        ),
        (
            "tokenizer tables",
            reseal(&object, |_, h, _| h.tokenizer_tables[0] ^= 1),
            Tokenizer,
        ),
        (
            "binding kind",
            reseal(&object, |_, h, _| h.binding_kind = 2),
            BindingKind,
        ),
        (
            "column",
            reseal(&object, |_, h, _| h.column_id = "attrs".into()),
            Column,
        ),
        (
            "token class",
            reseal(&object, |_, h, _| h.token_class = 2),
            TokenClass,
        ),
    ];
    // Every case is checked before the assertion, so a run lists each one
    // that misreads. Each is read from the usual tail and from a first read
    // of the trailer alone.
    let mut wrong = Vec::new();
    for (name, o, want) in &cases {
        for first in [tail_of(o).len(), TRAILER_LEN] {
            match read_tail_from(o, first, &binding()) {
                Err(DidxError::Incompatible { what, .. }) if what == *want => {}
                other => wrong.push(format!("{name} (first read {first}): {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // The same bytes changed without resealing fail their crc: corrupt, not
    // incompatible.
    let l = layout(&object);
    let mut o = object.clone();
    o[l.prefix_offset + 4] = 2;
    assert_eq!(corrupt_section(read_tail(&o, &binding())), Section::Header);
    let mut o = object.clone();
    o[l.sections[META].start] = 2;
    assert_eq!(corrupt_section(read_tail(&o, &binding())), Section::Meta);
}

/// The worst case for the tail: every first term in SPARSE 64 bytes and the
/// longest builder id.
fn wide_object(object_count: usize, term_count: usize) -> Vec<u8> {
    wide_object_under(object_count, term_count, TOKENIZER_ID)
}

fn wide_object_under(object_count: usize, term_count: usize, tokenizer: TokenizerId) -> Vec<u8> {
    let total = object_count as u64;
    let df = total / 16 + 1;
    let mut terms = Terms::new();
    for (i, t) in terms_of_len(term_count, 64).into_iter().enumerate() {
        let start = (i as u64 * 7) % (total - df);
        terms.insert(t, (start..start + df).map(|b| (b, 1 + b % 3)).collect());
    }
    let m = CountIndexMeta {
        builder_budget_bytes: u64::MAX,
        builder_id: "b".repeat(MAX_BUILDER_ID_BYTES),
    };
    let blocks = objects(&vec![1; object_count]);
    let mut out = output(total, &terms);
    out.stats.tokenizer = tokenizer;
    encode_count_index(&binding(), &blocks, &out, &m)
        .unwrap()
        .bytes
}

/// OBJECTS, SPARSE and META of the largest object the encoder writes take
/// exactly the cap; a range one byte over it is refused, not fetched.
#[test]
fn need_more_is_capped_at_the_largest_tail_sections() {
    assert_eq!(MAX_NEED_MORE_BYTES, 362_451);
    let object = wide_object(MAX_OBJECTS, CI_CAP);
    let l = layout(&object);
    let held = (l.prefix_offset - l.sections[OBJECTS].start) as u64;
    assert_eq!(held, MAX_NEED_MORE_BYTES);
    let (tail, extra) = read_tail(&object, &binding()).unwrap();
    assert_eq!(extra.len(), 1);
    assert_eq!(tail.objects.len(), MAX_OBJECTS);

    let last = |o: &[u8]| {
        let n = o.len();
        parse_tail(&o[n - TAIL_READ_BYTES as usize..], n as u64, &binding())
    };
    let need = |o: &[u8]| match last(o) {
        Ok(TailRead::NeedMore(r)) => r.end - r.start,
        other => panic!("expected NeedMore, got {other:?}"),
    };
    // OBJECTS grown under a valid crc, sized so the range lands on the cap.
    let (header, body) = parts(&fixture().0);
    let with_objects = |len: usize| {
        let mut b = body.clone();
        b[OBJECTS].1 = vec![0x33; len];
        assemble(&frame(&header, &b, &IN_ORDER))
    };
    let probe = MAX_NEED_MORE_BYTES as usize;
    let at_cap = probe + (MAX_NEED_MORE_BYTES - need(&with_objects(probe))) as usize;
    assert_eq!(need(&with_objects(at_cap)), MAX_NEED_MORE_BYTES);
    let (section, reason) = corrupt_reason(last(&with_objects(at_cap + 1)));
    assert_eq!(section, Section::Directory);
    assert!(reason.contains("at most 362451"), "{reason}");

    // A prefix further back than the cap: refused at the trailer.
    let far = vec![0; (MAX_NEED_MORE_BYTES + TAIL_READ_BYTES) as usize];
    let o = assemble(&Frame {
        extra: &far,
        ..frame(&header, &body, &IN_ORDER)
    });
    assert_eq!(corrupt_section(last(&o)), Section::Trailer);
}

/// An index bound to another shard-hour, or under another tokenizer, is
/// refused from the first tail read when OBJECTS starts before it.
#[test]
fn a_wrongly_bound_or_incompatible_index_costs_no_second_read() {
    let first = |o: &[u8], want: &CountIndexBinding| {
        let n = o.len();
        parse_tail(&o[n - TAIL_READ_BYTES as usize..], n as u64, want)
    };
    let object = wide_object(1_800, CI_CAP);
    assert!(matches!(
        first(&object, &binding()),
        Ok(TailRead::NeedMore(_))
    ));
    let mut want = binding();
    want.shard += 1;
    match first(&object, &want) {
        Err(DidxError::Corrupt {
            section: Section::Header,
            reason,
        }) => assert!(reason.contains("shard"), "{reason}"),
        other => panic!("{other:?}"),
    }
    let other = TokenizerId {
        rules: TOKENIZER_ID.rules + 1,
        tables: TOKENIZER_ID.tables,
    };
    let object = wide_object_under(1_800, CI_CAP, other);
    assert!(matches!(
        first(&object, &binding()),
        Err(DidxError::Incompatible {
            what: Unsupported::Tokenizer,
            ..
        })
    ));
}

#[test]
fn encode_refuses_an_output_with_no_blocks() {
    for blocks in [&[0u32][..], &[0, 0]] {
        let r = encode_count_index(
            &binding(),
            &objects(blocks),
            &output(0, &Terms::new()),
            &meta(),
        );
        match r {
            Err(DidxError::Encode(reason)) => assert!(reason.contains("no blocks"), "{reason}"),
            other => panic!("{blocks:?}: {other:?}"),
        }
    }
    let one = encode_count_index(
        &binding(),
        &objects(&[1]),
        &output(1, &Terms::new()),
        &meta(),
    )
    .unwrap();
    assert!(read_tail(&one.bytes, &binding()).is_ok());
}

#[test]
fn tail_read_holds_sections_up_to_1700_objects() {
    let object = wide_object(1_700, 4_096);
    let l = layout(&object);
    // The figure docs/catalog-and-mvcc.md "Reading" states: 2,720 bytes
    // besides 36 per object.
    let held = object.len() - l.sections[OBJECTS].start;
    assert_eq!(held, 63_920);
    assert_eq!(held - 36 * 1_700, 2_720);
    let (tail, extra) = read_tail(&object, &binding()).unwrap();
    assert!(extra.is_empty());
    assert_eq!(tail.objects.len(), 1_700);
    assert_eq!(tail.meta().term_count, 4_096);

    let object = wide_object(1_800, 4_096);
    let l = layout(&object);
    let size = object.len() as u64;
    let tail_start = size - TAIL_READ_BYTES;
    match parse_tail(&object[tail_start as usize..], size, &binding()).unwrap() {
        TailRead::NeedMore(r) => {
            assert_eq!(r, l.sections[OBJECTS].start as u64..tail_start);
        }
        TailRead::Parsed(_) => panic!("1,800 objects fit the tail"),
    }
    let (tail, extra) = read_tail(&object, &binding()).unwrap();
    assert_eq!(extra.len(), 1);
    assert_eq!(tail.objects.len(), 1_800);

    // The derived bound: 1,744 objects fit, 1,745 do not.
    for (objects, fits) in [(1_744, true), (1_745, false)] {
        let (_, extra) = read_tail(&wide_object(objects, 4_096), &binding()).unwrap();
        assert_eq!(extra.is_empty(), fits, "{objects} objects");
    }
}

#[test]
fn payload_form_is_smaller_of_dense_and_bitset() {
    // A sparse term: the bitset form is smaller.
    let sparse: Vec<(u64, u64)> = vec![(3, 900), (200, 1)];
    let (form, b, d) = payload_form_for(&sparse, 256).unwrap();
    assert!(b < d, "{b} {d}");
    assert_eq!(form, FORM_BITSET);
    // A term in every block with large counts: the dense form is smaller.
    let dense: Vec<(u64, u64)> = (0..256).map(|b| (b, 1 + b % 5)).collect();
    let (form, b, d) = payload_form_for(&dense, 256).unwrap();
    assert!(d < b, "{b} {d}");
    assert_eq!(form, FORM_DENSE);
    // The tie rule: equal sizes take the bitset form. Eight blocks, one row
    // each: bitset 1 byte plus a zero-width run (1 byte), dense a 1-bit run
    // (1 + 1 bytes).
    let tie: Vec<(u64, u64)> = (0..8).map(|b| (b, 1)).collect();
    assert_eq!(payload_form_for(&tie, 8).unwrap(), (FORM_BITSET, 2, 2));

    // The encoded entries carry those forms.
    let mut terms = Terms::new();
    terms.insert(b"dense".to_vec(), (0..8).map(|b| (b, 1 + b % 5)).collect());
    terms.insert(b"tie".to_vec(), tie);
    let out = output(8, &terms);
    let enc = encode_count_index(&binding(), &objects(&[8]), &out, &meta()).unwrap();
    let (tail, _) = read_tail(&enc.bytes, &binding()).unwrap();
    let forms: Vec<(Vec<u8>, u8)> = tail
        .verify_whole(&enc.bytes)
        .unwrap()
        .into_iter()
        .map(|e| (e.term, e.form))
        .collect();
    assert_eq!(
        forms,
        vec![
            (b"dense".to_vec(), FORM_DENSE),
            (b"tie".to_vec(), FORM_BITSET)
        ]
    );
}

#[test]
fn encode_refuses_what_the_format_cannot_hold() {
    let mut terms = Terms::new();
    terms.insert(b"a".to_vec(), vec![(0, 1), (1, 1)]);
    let blocks = objects(&[2]);
    let refused = |r: Result<_, DidxError>| assert!(matches!(r, Err(DidxError::Encode(_))));
    // Blocks that do not sum to the output's.
    refused(encode_count_index(
        &binding(),
        &objects(&[3]),
        &output(2, &terms),
        &meta(),
    ));
    // An object listed twice.
    let mut twice = objects(&[1, 1]);
    twice[1].content_hash = twice[0].content_hash;
    refused(encode_count_index(
        &binding(),
        &twice,
        &output(2, &terms),
        &meta(),
    ));
    // No objects.
    refused(encode_count_index(
        &binding(),
        &[],
        &output(2, &terms),
        &meta(),
    ));
    // A term failing CI(1/16): one block of 16.
    let mut rare = Terms::new();
    rare.insert(b"r".to_vec(), vec![(0, 1)]);
    refused(encode_count_index(
        &binding(),
        &objects(&[16]),
        &output(16, &rare),
        &meta(),
    ));
    // Terms out of order.
    let mut out = output(2, &terms);
    out.terms.push(out.terms[0].clone());
    refused(encode_count_index(&binding(), &blocks, &out, &meta()));
    // df disagreeing with the counts.
    let mut out = output(2, &terms);
    out.terms[0].df = 1;
    refused(encode_count_index(&binding(), &blocks, &out, &meta()));
    // An abandoned output.
    let mut out = output(2, &terms);
    out.abandoned = Some(ravel_codec::count_index::AbandonCause::MergeOverBudget);
    refused(encode_count_index(&binding(), &blocks, &out, &meta()));
    // A builder id over the bound.
    let long_id = CountIndexMeta {
        builder_budget_bytes: 0,
        builder_id: "x".repeat(MAX_BUILDER_ID_BYTES + 1),
    };
    refused(encode_count_index(
        &binding(),
        &blocks,
        &output(2, &terms),
        &long_id,
    ));
    // Over the cap.
    let many: Terms = terms_of_len(CI_CAP + 1, 8)
        .into_iter()
        .map(|t| (t, vec![(0, 1), (1, 1)]))
        .collect();
    refused(encode_count_index(
        &binding(),
        &blocks,
        &output(2, &many),
        &meta(),
    ));
}

#[test]
fn count_stream_from_counts_refuses_unordered_or_zero() {
    assert!(CountStream::from_counts([(1, 1), (1, 2)]).is_err());
    assert!(CountStream::from_counts([(2, 1), (1, 2)]).is_err());
    assert!(CountStream::from_counts([(0, 0)]).is_err());
    assert!(CountStream::from_counts([(0, u64::from(u32::MAX) + 1)]).is_err());
    let pairs = vec![(0, 3), (5, 1), (6, u64::from(u32::MAX)), (90, 2)];
    let s = CountStream::from_counts(pairs.clone()).unwrap();
    assert_eq!(s.iter().collect::<Result<Vec<_>, _>>().unwrap(), pairs);
    assert_eq!(CountStream::from_counts([]).unwrap().iter().count(), 0);
}

#[test]
fn cidx_key_components_match_l1_part_key() {
    use ravel_types::{Signal, TenantHash};
    let th = [0xab; 16];
    let ish = [0x11; 32];
    let b3 = [0x22; 32];
    for hour in [0u32, 1, 23, 24, 495_734, 1_000_000, u32::MAX] {
        for (signal, shard) in [
            (Signal::Logs, 0u32),
            (Signal::Logs, 7),
            (Signal::Metrics, 9999),
        ] {
            let key = cidx_key(&th, signal.key_prefix(), shard, hour, &ish, &b3).unwrap();
            let l1 = ravel_commit::keys::l1_part_key(
                &TenantHash(th),
                signal,
                shard,
                hour,
                &hex::encode(&ish[..8]),
                0,
                &hex::encode(&b3[..8]),
            )
            .unwrap();
            let want = l1
                .replacen("/l1/", "/cidx/", 1)
                .replace(".0000.", ".")
                .replace(".rseg", ".cidx");
            assert_eq!(key, want);
        }
    }
    assert_eq!(
        cidx_key(&th, "l", 3, 495_734, &ish, &b3).unwrap(),
        format!(
            "t/{}/l/cidx/0003/20260721T14/1111111111111111.2222222222222222.cidx",
            "ab".repeat(16)
        )
    );
    assert!(matches!(
        cidx_key(&th, "l", 10_000, 0, &ish, &b3),
        Err(DidxError::Key(_))
    ));
    assert!(matches!(
        cidx_key(&th, "l/x", 0, 0, &ish, &b3),
        Err(DidxError::Key(_))
    ));
}

/// The fuzz target's seed is a container version 1 object written by an
/// earlier build. It must keep decoding, both so the fuzzer starts past
/// every crc and because a version 1 object stays readable.
#[test]
fn fuzz_seed_object_still_decodes() {
    let object = include_bytes!("../fuzz/corpus/decode_cidx/cidx_object");
    let (tail, extra) = read_tail(object, &binding()).unwrap();
    assert!(extra.is_empty());
    assert_eq!(tail.meta().term_count, 140);
    assert_eq!(tail.meta().builder_id, "fuzz seed");
    assert_eq!(tail.dict_block_count(), 2);
    assert_eq!(tail.verify_whole(object).unwrap().len(), 140);
    // w0137: blocks 1 and 9, rows 138 and 2.
    assert_eq!(
        ranged_counts(&tail, object, b"w0137").unwrap(),
        Some((2, 140, vec![(1, 138), (9, 2)]))
    );
}

/// Bytes under a passing crc that break the grammar are corrupt, refused
/// before any allocation their fields would size.
#[test]
fn grammar_breaks_under_a_passing_crc_are_corrupt() {
    let (object, _) = fixture();
    let objects_corrupt = |count: u32| {
        let o = reseal(&object, |_, h, s| {
            s[0][..4].copy_from_slice(&count.to_le_bytes());
            h.objects_digest = blake3::hash(&s[0]).as_bytes().to_vec();
        });
        corrupt_section(read_tail(&o, &binding()))
    };
    assert_eq!(objects_corrupt(MAX_OBJECTS as u32 + 1), Section::Objects);
    assert_eq!(objects_corrupt(u32::MAX), Section::Objects);
    assert_eq!(objects_corrupt(5), Section::Objects);
    // SPARSE claiming more blocks than its bytes hold.
    let o = reseal(&object, |_, _, s| {
        s[1][..4].copy_from_slice(&u32::MAX.to_le_bytes())
    });
    assert_eq!(corrupt_section(read_tail(&o, &binding())), Section::Sparse);
    // META's term count over its cap.
    let o = reseal(&object, |_, _, s| {
        s[2][34..42].copy_from_slice(&u64::MAX.to_le_bytes())
    });
    assert_eq!(corrupt_section(read_tail(&o, &binding())), Section::Meta);

    // DICT blocks whose terms are unsorted or repeated.
    let block = |terms: &[&[u8]]| {
        let mut raw = vec![terms.len() as u8];
        for (i, t) in terms.iter().enumerate() {
            raw.extend_from_slice(&[0, t.len() as u8]);
            raw.extend_from_slice(t);
            // df 1, rows_total 1, bitset form, payload i..i+1, crc 0.
            raw.extend_from_slice(&[1, 1, FORM_BITSET, i as u8, 1, 0, 0, 0, 0]);
        }
        let mut frame = zstd::bulk::compress(&raw, 3).unwrap();
        let crc = crc32c::crc32c(&frame);
        frame.extend_from_slice(&crc.to_le_bytes());
        decode_dict_block(&frame)
    };
    assert_eq!(block(&[b"a", b"b"]).unwrap().len(), 2);
    assert_eq!(corrupt_section(block(&[b"b", b"a"])), Section::Dict);
    assert_eq!(corrupt_section(block(&[b"a", b"a"])), Section::Dict);
    // A suffix length of u64::MAX after a shared prefix is refused, not added
    // to: a valid entry "a", then one sharing its byte.
    let mut raw = vec![2, 0, 1, b'a', 1, 1, FORM_BITSET, 0, 1, 0, 0, 0, 0, 1];
    raw.extend_from_slice(&[0xff; 9]);
    raw.push(0x01);
    let mut frame = zstd::bulk::compress(&raw, 3).unwrap();
    let crc = crc32c::crc32c(&frame);
    frame.extend_from_slice(&crc.to_le_bytes());
    assert_eq!(corrupt_section(decode_dict_block(&frame)), Section::Dict);

    // A payload whose decoded blocks disagree with df, or rows with
    // rows_total.
    let payload = |form: u8, bytes: &[u8], df: u64, rows_total: u64| {
        let entry = DictEntry {
            term: b"t".to_vec(),
            df,
            rows_total,
            form,
            payload_offset: 0,
            payload_len: bytes.len() as u64,
            payload_crc32c: crc32c::crc32c(bytes),
        };
        decode_payload(bytes, &entry, 8)
    };
    // Bitset: blocks 0 and 1, then a run of width 0 (one row each).
    let bitset = [0b11, 0];
    assert_eq!(
        payload(FORM_BITSET, &bitset, 2, 2).unwrap(),
        vec![(0, 1), (1, 1)]
    );
    assert_eq!(
        corrupt_section(payload(FORM_BITSET, &bitset, 3, 3)),
        Section::Payload
    );
    assert_eq!(
        corrupt_section(payload(FORM_BITSET, &bitset, 2, 5)),
        Section::Payload
    );
    // Dense: eight 1-bit values 1,1,0,...: blocks 0 and 1.
    let dense = [1, 0b11];
    assert_eq!(
        payload(FORM_DENSE, &dense, 2, 2).unwrap(),
        vec![(0, 1), (1, 1)]
    );
    assert_eq!(
        corrupt_section(payload(FORM_DENSE, &dense, 1, 1)),
        Section::Payload
    );
    assert_eq!(
        corrupt_section(payload(FORM_DENSE, &[1, 0b11, 0], 2, 2)),
        Section::Payload
    );
}

#[derive(Debug, Clone)]
enum Mutation {
    Flip { at: usize, bit: u8 },
    Overwrite { at: usize, bytes: Vec<u8> },
    Truncate { len: usize },
}

/// Mutated objects and arbitrary bytes through the whole ranged read: no
/// panic, and every term either fails or answers exactly what the unmutated
/// object answers.
#[test]
fn cidx_mutation_never_gives_a_wrong_count() {
    let (object, terms) = fixture();
    let mutation = prop_oneof![
        (any::<usize>(), 0u8..8).prop_map(|(at, bit)| Mutation::Flip { at, bit }),
        (any::<usize>(), prop::collection::vec(any::<u8>(), 1..=4))
            .prop_map(|(at, bytes)| Mutation::Overwrite { at, bytes }),
        any::<usize>().prop_map(|len| Mutation::Truncate { len }),
    ];
    let probe: Vec<&Vec<u8>> = terms.keys().step_by(37).collect();
    let mut runner = TestRunner::new(Config {
        // At least 512; PROPTEST_CASES raises it.
        cases: Config::default().cases.max(512),
        source_file: Some(file!()),
        ..Config::default()
    });
    runner
        .run(
            &(mutation, prop::collection::vec(any::<u8>(), 0..512)),
            |(m, noise)| {
                let mut o = object.clone();
                match m {
                    Mutation::Flip { at, bit } => {
                        let n = o.len();
                        o[at % n] ^= 1 << bit;
                    }
                    Mutation::Overwrite { at, bytes } => {
                        let start = at % o.len();
                        for (slot, b) in o[start..].iter_mut().zip(&bytes) {
                            *slot = *b;
                        }
                    }
                    Mutation::Truncate { len } => o.truncate(len % o.len()),
                }
                let _ = read_tail(&noise, &binding());
                let Ok((tail, _)) = read_tail(&o, &binding()) else {
                    return Ok(());
                };
                for t in &probe {
                    if let Ok(got) = ranged_counts(&tail, &o, t) {
                        let want =
                            ranged_counts(&read_tail(&object, &binding()).unwrap().0, &object, t)
                                .unwrap();
                        prop_assert_eq!(got, want);
                    }
                }
                let _ = tail.verify_whole(&o);
                Ok(())
            },
        )
        .unwrap();
}
