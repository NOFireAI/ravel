//! Reader behaviour over BLOOM coverage (docs/log-segment-format.md "BLOOM"):
//! a column the covered-column list omits never prunes, whichever predicate
//! arm names it, and a covered list that fails its crc prunes nothing.
#![allow(clippy::expect_used)]

use crate::bloom::BloomBuilder;
use crate::field_dir::FieldDir;
use crate::footer::{kind, open, write_footer_and_trailer};
use crate::record::{COL_BODY, COL_SEVERITY_TEXT};
use crate::rlog_bloom::{RlogBloomSection, encode_rlog_bloom_section};
use crate::{
    AttrValue, FieldSel, FieldType, LogRecord, LogSegError, LogStreamId, ObjectIdentity, Predicate,
    RlogConfig, RlogReader, RlogWriter, read_section, stream_attrs_bytes,
};

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0x5A; 16],
        shard: 1,
        writer_id: [0xA5; 16],
        writer_epoch: 1,
        writer_seq: 1,
    }
}

fn record(i: i64, body: &str, note: &str) -> LogRecord {
    LogRecord {
        stream_id: LogStreamId([0x33; 16]),
        stream_attrs: stream_attrs_bytes(
            &[("service.name".to_string(), AttrValue::Str("svc".into()))],
            "scope",
            "1.0",
            &[],
        ),
        ts_ns: 1_700_000_000_000_000_000 + i,
        observed_ts_ns: 1_700_000_000_000_000_000 + i,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: body.to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![
            ("note".to_string(), AttrValue::Str(note.to_string())),
            ("region".to_string(), AttrValue::Str("west".to_string())),
        ],
    }
}

fn records() -> Vec<LogRecord> {
    vec![
        record(0, "request alpha", "needle in here"),
        record(1, "request beta", "only hay here"),
    ]
}

/// One block holding `records()`, with `note` left out of BLOOM entirely.
fn object_without_note_coverage() -> Vec<u8> {
    let mut w = RlogWriter::new(RlogConfig::default(), identity()).with_bloom_scope(
        crate::writer::BloomScope::Undeclared {
            declared: vec!["note".to_string()],
        },
    );
    for r in records() {
        w.push(r).expect("push");
    }
    w.finish().expect("finish")
}

fn field_dir_of(object: &[u8]) -> FieldDir {
    let ftr = open(object).expect("open");
    let desc = ftr.section(kind::FIELD_DIR).expect("FIELD_DIR");
    let raw = read_section(object, desc, &RlogConfig::default()).expect("read FIELD_DIR");
    FieldDir::decode(&raw, u64::MAX, ftr.version).expect("decode FIELD_DIR")
}

fn str_column(dir: &FieldDir, name: &str) -> u32 {
    dir.column(name, FieldType::Str).expect(name).column_id
}

fn bloom_raw_of(object: &[u8]) -> Vec<u8> {
    let ftr = open(object).expect("open");
    let desc = ftr.section(kind::BLOOM).expect("BLOOM");
    read_section(object, desc, &RlogConfig::default()).expect("read BLOOM")
}

/// `object` with its BLOOM section replaced by `bloom`, appended after the
/// last section and pointed at by a rewritten footer. Readers locate sections
/// only through the footer, so the old BLOOM bytes become unread padding.
fn with_bloom(object: &[u8], bloom: Vec<u8>) -> Vec<u8> {
    let n = object.len();
    let footer_len = u32::from_le_bytes(object[n - 16..n - 12].try_into().expect("4 bytes"));
    let mut out = object[..n - 16 - footer_len as usize].to_vec();
    let mut ftr = open(object).expect("open");
    let desc = ftr
        .sections
        .iter_mut()
        .find(|s| s.kind == kind::BLOOM)
        .expect("BLOOM");
    desc.offset = out.len() as u64;
    desc.len = bloom.len() as u64;
    desc.uncomp_len = bloom.len() as u64;
    desc.crc32c = crc32c::crc32c(&bloom);
    out.extend_from_slice(&bloom);
    write_footer_and_trailer(&mut out, &ftr);
    out
}

fn has_word(field: FieldSel, word: &str) -> Predicate {
    Predicate::HasWord {
        field,
        word: word.to_string(),
    }
}

fn equals(field: FieldSel, value: &str) -> Predicate {
    Predicate::Equals {
        field,
        value: AttrValue::Str(value.to_string()),
    }
}

fn bodies(rows: &[LogRecord]) -> Vec<&str> {
    rows.iter().map(|r| r.body.as_str()).collect()
}

/// Scans `object` for `pred` and asserts the single block reached the exact
/// scan with a parsed, undegraded BLOOM section.
fn scan_unpruned(object: &[u8], pred: &Predicate) -> Vec<LogRecord> {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(object, &cfg).expect("reader");
    let (rows, stats) = reader.scan(pred).expect("scan");
    assert_eq!(stats.blocks_total, 1, "{pred:?}");
    assert!(!stats.bloom_degraded, "{pred:?}");
    assert_eq!(stats.blocks_after_postings, 1, "{pred:?}");
    assert_eq!(
        stats.blocks_after_bloom, 1,
        "{pred:?}: an uncovered column must not prune the block"
    );
    assert_eq!(stats.blocks_scanned, 1, "{pred:?}");
    rows
}

/// Asserts that `pred`, on a covered column and absent from the block, prunes
/// it: the object's bloom is live, so a survival elsewhere is about coverage.
fn assert_pruned(object: &[u8], pred: &Predicate) {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(object, &cfg).expect("reader");
    let (rows, stats) = reader.scan(pred).expect("scan");
    assert!(rows.is_empty(), "{pred:?}");
    assert!(!stats.bloom_degraded, "{pred:?}");
    assert_eq!(stats.blocks_after_postings, 1, "{pred:?}");
    assert_eq!(stats.blocks_after_bloom, 0, "{pred:?}");
}

/// A word predicate on a column BLOOM does not cover builds no bloom arm: the
/// block survives bloom pruning untouched and the exact scan decides row by
/// row. The block holds a matching and a non-matching row, so pruning on the
/// uncovered column (its filter holds no token for it) loses the match, and
/// treating an uncovered column as matching without the exact scan returns the
/// other row too.
#[test]
fn bloom_arm_skips_uncovered_column() {
    let object = object_without_note_coverage();
    let dir = field_dir_of(&object);
    let bloom_raw = bloom_raw_of(&object);
    let section = RlogBloomSection::parse(&bloom_raw, &dir).expect("parse BLOOM");
    assert_eq!(
        section.covered(),
        [COL_SEVERITY_TEXT, COL_BODY, str_column(&dir, "region")].as_slice()
    );
    assert!(!section.covers(str_column(&dir, "note")));

    let rows = scan_unpruned(&object, &has_word(FieldSel::Attr("note".into()), "needle"));
    assert_eq!(bodies(&rows), ["request alpha"]);
    assert_pruned(&object, &has_word(FieldSel::Attr("region".into()), "east"));

    // The same holds for an `AnyHasWord` arm.
    let any = |name: &str, words: &[&str]| Predicate::AnyHasWord {
        field: FieldSel::Attr(name.into()),
        words: words.iter().map(|w| w.to_string()).collect(),
    };
    let rows = scan_unpruned(&object, &any("note", &["absent", "needle"]));
    assert_eq!(bodies(&rows), ["request alpha"]);
    assert_pruned(&object, &any("region", &["east", "north"]));
}

/// The Equals arm honours coverage the same way HasWord does. The value is a
/// short string on an uncovered `Str` attribute, the one shape the Equals arm
/// would otherwise probe the filter for, and no filter holds it.
#[test]
fn bloom_equals_arm_skips_uncovered_column() {
    let object = object_without_note_coverage();
    let value = "needle in here";
    assert!(value.len() <= 64);

    let rows = scan_unpruned(&object, &equals(FieldSel::Attr("note".into()), value));
    assert_eq!(bodies(&rows), ["request alpha"]);
    assert_pruned(&object, &equals(FieldSel::Attr("region".into()), "east"));
}

/// `body` and `severity_text` are covered because the writer lists them, not
/// because they are fixed columns. A section that lists only `region`, with a
/// filter holding only `region`'s keys, must not prune on either of them.
#[test]
fn body_and_severity_text_are_covered_only_when_listed() {
    let written = object_without_note_coverage();
    let region = str_column(&field_dir_of(&written), "region");
    let mut builder = BloomBuilder::new(RlogConfig::default().bloom_seed);
    builder.insert(region, b"west");
    let object = with_bloom(
        &written,
        encode_rlog_bloom_section(&[region], &[builder.finish_exact()]),
    );
    let section = bloom_raw_of(&object);
    let parsed = RlogBloomSection::parse(&section, &field_dir_of(&object)).expect("parse");
    assert_eq!(parsed.covered(), [region].as_slice());

    let rows = scan_unpruned(&object, &has_word(FieldSel::Body, "alpha"));
    assert_eq!(bodies(&rows), ["request alpha"]);
    let rows = scan_unpruned(&object, &equals(FieldSel::Body, "request beta"));
    assert_eq!(bodies(&rows), ["request beta"]);
    let rows = scan_unpruned(&object, &has_word(FieldSel::SeverityText, "INFO"));
    assert_eq!(bodies(&rows), ["request alpha", "request beta"]);
    let rows = scan_unpruned(&object, &equals(FieldSel::SeverityText, "INFO"));
    assert_eq!(bodies(&rows), ["request alpha", "request beta"]);
    assert_pruned(&object, &has_word(FieldSel::Attr("region".into()), "east"));
}

/// One flipped byte in the covered list, with every entry left intact, turns
/// `region` into `note`: an ascending list of real columns that every
/// structural check accepts. The list crc refuses it as `Corrupted`, so the
/// scan degrades to no bloom pruning and returns the match. Accepting the list
/// would probe `note` in a filter that holds no key for it and drop the row.
#[test]
fn flipped_coverage_list_is_refused_and_prunes_nothing() {
    let mut object = object_without_note_coverage();
    let dir = field_dir_of(&object);
    let (note, region) = (str_column(&dir, "note"), str_column(&dir, "region"));
    let original = bloom_raw_of(&object);
    let intact = RlogBloomSection::parse(&original, &dir).expect("parse");
    assert_eq!(
        intact.covered(),
        [COL_SEVERITY_TEXT, COL_BODY, region].as_slice()
    );
    intact.entry(0).expect("the entry set is valid");

    // BLOOM is stored uncompressed: `covered_count` (4 bytes), then one varint
    // byte per id below 128, so `region` is the section's seventh byte.
    let bloom = open(&object)
        .expect("open")
        .section(kind::BLOOM)
        .copied()
        .expect("BLOOM");
    let at = bloom.offset as usize + 4 + 2;
    assert!(note < 128 && region < 128);
    assert_eq!(object[at], region as u8);
    object[at] = note as u8;

    let cfg = RlogConfig::default();
    let reader = RlogReader::new(&object, &cfg).expect("reader");
    let (rows, stats) = reader
        .scan(&has_word(FieldSel::Attr("note".into()), "needle"))
        .expect("scan");
    assert_eq!(bodies(&rows), ["request alpha"]);
    assert!(stats.bloom_degraded, "the flipped list must be refused");
    assert_eq!(stats.blocks_after_postings, 1);
    assert_eq!(stats.blocks_after_bloom, 1);

    // A covered word absent from the block prunes nothing either: the whole
    // section is refused, not only the flipped id.
    let (rows, stats) = reader
        .scan(&has_word(FieldSel::Attr("region".into()), "east"))
        .expect("scan");
    assert!(rows.is_empty());
    assert!(stats.bloom_degraded);
    assert_eq!(stats.blocks_after_bloom, 1);

    // The stored bytes, sliced as the scan path does: `read_section` would
    // check the footer's whole-section crc, which the scan never consults.
    let stored = &object[bloom.offset as usize..(bloom.offset + bloom.len) as usize];
    match RlogBloomSection::parse(stored, &dir) {
        Err(LogSegError::Corrupted(m)) => {
            assert_eq!(m, "bloom covered column list crc mismatch");
        }
        Err(other) => panic!("expected Corrupted, got {other:?}"),
        Ok(s) => panic!("flipped list parsed as {:?}", s.covered()),
    }
}

/// A scan with no arm BLOOM could answer does not read the section, so a
/// covered-column list that fails its crc does not set `bloom_degraded` for
/// it. The cut-off is the one `bloom_arms` applies: an `Equals` on a string
/// of 64 bytes reads the section and degrades, one of 65 bytes does not.
///
/// Prove-the-test: reading BLOOM whatever the arms in `scan_blocks` sets
/// the flag on the predicate-free scan, and moving the cut-off by one byte
/// either way flips one of the two `Equals` assertions.
#[test]
fn a_scan_with_no_bloom_shaped_arm_leaves_a_corrupt_bloom_unread() {
    let mut object = object_without_note_coverage();
    let dir = field_dir_of(&object);
    let (note, region) = (str_column(&dir, "note"), str_column(&dir, "region"));
    let bloom = open(&object)
        .expect("open")
        .section(kind::BLOOM)
        .copied()
        .expect("BLOOM");
    let at = bloom.offset as usize + 4 + 2;
    assert_eq!(object[at], region as u8);
    object[at] = note as u8;

    let cfg = RlogConfig::default();
    let reader = RlogReader::new(&object, &cfg).expect("reader");
    let (rows, stats) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
    assert_eq!(rows.len(), 2);
    assert!(
        !stats.bloom_degraded,
        "a predicate-free scan reads no BLOOM"
    );

    let equals = |len: usize| Predicate::Equals {
        field: FieldSel::Attr("region".into()),
        value: AttrValue::Str("w".repeat(len)),
    };
    let (rows, stats) = reader.scan(&equals(64)).expect("scan");
    assert!(rows.is_empty());
    assert!(stats.bloom_degraded, "a 64-byte Equals reads BLOOM");
    let (rows, stats) = reader.scan(&equals(65)).expect("scan");
    assert!(rows.is_empty());
    assert!(!stats.bloom_degraded, "a 65-byte Equals reads no BLOOM");
}

/// A BLOOM entry whose own crc fails is not a section degrade: the section
/// still parses, `bloom_degraded` stays clear, and only that entry's block
/// skips bloom pruning and reaches the exact scan. The entry's filter bits are
/// left intact and only its stored crc is flipped, so a reader that skipped
/// the entry crc would prune the block on the absent word, and one that
/// treated the failure as a degrade would set the flag.
#[test]
fn corrupt_bloom_entry_leaves_only_its_block_unpruned() {
    let mut object = object_without_note_coverage();
    let absent = has_word(FieldSel::Attr("region".into()), "east");
    assert_pruned(&object, &absent);

    let bloom = open(&object)
        .expect("open")
        .section(kind::BLOOM)
        .copied()
        .expect("BLOOM");
    let raw = bloom_raw_of(&object);
    let intact = RlogBloomSection::parse(&raw, &field_dir_of(&object)).expect("parse");
    assert_eq!(intact.len(), 1, "one block, one entry");
    // The last entry runs to the section's end, so its crc is the one u32
    // that matches the crc of every byte after it.
    let crc_at: Vec<usize> = (0..raw.len().saturating_sub(4))
        .filter(|&p| raw[p..p + 4] == crc32c::crc32c(&raw[p + 4..]).to_le_bytes())
        .collect();
    assert_eq!(crc_at.len(), 1, "the entry crc sits in front of its bytes");
    object[bloom.offset as usize + crc_at[0]] ^= 0x01;

    let section = bloom_raw_of_unchecked(&object);
    let parsed = RlogBloomSection::parse(&section, &field_dir_of(&object))
        .expect("an entry crc is not checked at parse");
    match parsed.entry(0) {
        Err(LogSegError::Corrupted(m)) => assert_eq!(m, "bloom entry 0 crc mismatch"),
        Err(other) => panic!("expected Corrupted, got {other:?}"),
        Ok(_) => panic!("the flipped entry crc was accepted"),
    }

    let cfg = RlogConfig::default();
    let reader = RlogReader::new(&object, &cfg).expect("reader");
    let (rows, stats) = reader.scan(&absent).expect("scan");
    assert!(rows.is_empty());
    assert!(!stats.bloom_degraded, "one bad entry is not a bad section");
    assert_eq!(stats.blocks_after_postings, 1);
    assert_eq!(stats.blocks_after_bloom, 1, "the block must not be pruned");
    assert_eq!(stats.blocks_scanned, 1);
}

/// The stored BLOOM bytes sliced straight from the object, as the scan path
/// reads them, without the whole-section crc `read_section` checks.
fn bloom_raw_of_unchecked(object: &[u8]) -> Vec<u8> {
    let desc = open(object)
        .expect("open")
        .section(kind::BLOOM)
        .copied()
        .expect("BLOOM");
    object[desc.offset as usize..(desc.offset + desc.len) as usize].to_vec()
}

/// Each BLOOM entry's `m_bits` and the number of set bits in its filter,
/// walked straight from the section layout.
fn filter_bits(section: &[u8]) -> Vec<(u64, u32)> {
    use crate::varint::get_uvarint;
    let u32_at = |pos: &mut usize| {
        let v = u32::from_le_bytes(section[*pos..*pos + 4].try_into().expect("4 bytes"));
        *pos += 4;
        v
    };
    let mut pos = 0usize;
    let covered = u32_at(&mut pos);
    for _ in 0..covered {
        get_uvarint(section, &mut pos).expect("covered id");
    }
    u32_at(&mut pos);
    let count = u32_at(&mut pos);
    let mut out = Vec::new();
    for _ in 0..count {
        let len = get_uvarint(section, &mut pos).expect("entry len") as usize;
        u32_at(&mut pos);
        let entry = &section[pos..pos + len];
        pos += len;
        let mut at = 0usize;
        let m_bits = get_uvarint(entry, &mut at).expect("m_bits");
        let bits = &entry[at + 1 + 8..];
        assert_eq!(bits.len() as u64, m_bits / 8);
        out.push((m_bits, bits.iter().map(|b| b.count_ones()).sum()));
    }
    assert_eq!(pos, section.len());
    out
}

fn all_rows(object: &[u8]) -> Vec<LogRecord> {
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(object, &cfg).expect("reader");
    let (rows, _) = reader
        .scan(&Predicate::TsRange {
            min_ns: i64::MIN,
            max_ns: i64::MAX,
        })
        .expect("scan");
    rows
}

/// `without_token_blooms` writes a valid version-5 BLOOM: an empty covered
/// list the parser accepts, and one 512-bit filter per block with no bit set,
/// on the row path and on the columnar path. Every record reads back
/// unchanged, and a word predicate that a live bloom would prune scans the
/// block instead. The same records under the default writer cover `body` and
/// set bits, so the zero counts are the setting's doing.
#[test]
fn without_token_blooms_writes_empty_covered_list_and_empty_filters() {
    let row_path = {
        let mut w = RlogWriter::new(RlogConfig::default(), identity()).without_token_blooms();
        for r in records() {
            w.push(r).expect("push");
        }
        w.finish().expect("finish")
    };
    let columnar_path = {
        let mut w = RlogWriter::new(RlogConfig::default(), identity()).without_token_blooms();
        w.push_columnar(crate::ColumnarLogBatch::from_records(&records()).with_dictionaries())
            .expect("push_columnar");
        w.finish().expect("finish")
    };
    for object in [&row_path, &columnar_path] {
        let raw = bloom_raw_of(object);
        let section = RlogBloomSection::parse(&raw, &field_dir_of(object)).expect("parse BLOOM");
        assert!(section.covered().is_empty());
        assert_eq!(section.len(), 1);
        section.entry(0).expect("entry");
        assert_eq!(filter_bits(&raw), [(512, 0)]);
        assert_eq!(all_rows(object), records());
        let rows = scan_unpruned(object, &has_word(FieldSel::Body, "beta"));
        assert_eq!(bodies(&rows), ["request beta"]);
    }

    let mut w = RlogWriter::new(RlogConfig::default(), identity());
    for r in records() {
        w.push(r).expect("push");
    }
    let default = w.finish().expect("finish");
    let raw = bloom_raw_of(&default);
    let section = RlogBloomSection::parse(&raw, &field_dir_of(&default)).expect("parse BLOOM");
    assert!(section.covers(COL_BODY));
    assert!(filter_bits(&raw).iter().all(|&(_, set)| set > 0));
}
