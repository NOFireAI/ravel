//! Shared by the RLOG parity tests (issues #4906 and #4930): the RLOG
//! compactor's writer settings cross, the writer it builds, the record
//! generators, and the section-level diff of two objects. Each test binary
//! includes it with `#[path]` and uses only part of it.
#![allow(dead_code)]

use proptest::prelude::*;
use ravel_logseg::footer::{SortBucketWidth, SortKeyColumn, SortKeyType, WriteVersion, kind, open};
use ravel_logseg::key_index::KeyType;
use ravel_logseg::page_dir::PageDir;
use ravel_logseg::skip_index::SkipIndex;
use ravel_logseg::writer::WriteStats;
use ravel_logseg::{
    AttrValue, BloomScope, LogRecord, LogStreamId, ObjectIdentity, PageChoice, RlogConfig,
    RlogWriter, SortDescriptor, read_section, stream_attrs_bytes,
};

pub const HOUR: i64 = 3_600_000_000_000;
pub const T0: i64 = 472_222 * HOUR;
pub const GENERATION: u64 = 7;
pub const INPUT_SET_HASH: [u8; 32] = [0x5A; 32];
pub const PART_INDEX: u32 = 2;

/// Three streams, with ids deliberately not in first-seen order.
pub const STREAMS: [LogStreamId; 3] = [
    LogStreamId([0x33; 16]),
    LogStreamId([0x11; 16]),
    LogStreamId([0x22; 16]),
];

pub fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0xC9; 16],
        shard: 9,
        writer_id: [0x9C; 16],
        writer_epoch: 4,
        writer_seq: 41,
    }
}

pub fn stream_attrs(stream: usize) -> Vec<u8> {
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
pub struct Settings {
    pub zstd_level: i32,
    pub page_choice: PageChoice,
    pub group_target_blocks: usize,
    pub block_target_records: usize,
    pub write_version: WriteVersion,
    pub indexed_fields: Vec<String>,
    pub key_index_fields: Vec<(String, KeyType)>,
    pub sort_descriptor: Option<SortDescriptor>,
    pub clustering_generation: u64,
    pub bloom_scope: BloomScope,
}

/// Every write version the compactor can select: the build's supported window.
pub fn write_versions() -> Vec<WriteVersion> {
    #[cfg(not(feature = "format-drill"))]
    let versions = vec![WriteVersion::CURRENT];
    #[cfg(feature = "format-drill")]
    let versions = vec![
        WriteVersion::CURRENT,
        WriteVersion::new(ravel_logseg::footer::VERSION_DRILL).expect("drill version in window"),
    ];
    versions
}

pub fn region_key() -> SortDescriptor {
    SortDescriptor {
        bucket_width: SortBucketWidth::OneHour,
        key_columns: vec![SortKeyColumn {
            name: "region".to_string(),
            ty: SortKeyType::Str,
        }],
    }
}

/// The full settings cross (issue #4906 deliverable 1).
pub fn settings_cross() -> Vec<Settings> {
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
pub fn writer(s: &Settings) -> RlogWriter {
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
pub type StatsKey = (u32, u64, u32, u64, u32, u32, u32);

pub fn stats_key(s: &WriteStats) -> StatsKey {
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

pub type Built = Result<(Vec<u8>, StatsKey), String>;

pub fn finish(w: RlogWriter) -> Built {
    w.finish_compacted_with_stats(1, INPUT_SET_HASH.to_vec(), PART_INDEX)
        .map(|(bytes, stats)| (bytes, stats_key(&stats)))
        .map_err(|e| e.to_string())
}

pub fn write_rows(s: &Settings, records: &[LogRecord]) -> Built {
    let mut w = writer(s);
    for r in records {
        w.push(r.clone()).map_err(|e| e.to_string())?;
    }
    finish(w)
}


/// The name of a footer section kind.
pub fn kind_name(k: u32) -> String {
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
pub fn first_differing_section(row: &[u8], col: &[u8]) -> String {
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


/// `(footer block_count, PAGE_DIR row groups)` of a finished object.
pub fn footer_shape(object: &[u8]) -> Result<(u64, usize), String> {
    let ftr = open(object).map_err(|e| format!("open: {e}"))?;
    let desc = ftr
        .section(kind::PAGE_DIR)
        .ok_or_else(|| "no PAGE_DIR section".to_string())?;
    let bytes = read_section(object, desc, &RlogConfig::default())
        .map_err(|e| format!("read PAGE_DIR: {e}"))?;
    let dir = PageDir::decode(&bytes).map_err(|e| format!("decode PAGE_DIR: {e}"))?;
    Ok((ftr.block_count, dir.groups.len()))
}


pub fn rec(stream: usize, ts_ns: i64, body: String, attrs: Vec<(String, AttrValue)>) -> LogRecord {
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
pub fn arb_attrs() -> impl Strategy<Value = Vec<(String, AttrValue)>> {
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
pub fn arb_records(max: usize) -> impl Strategy<Value = Vec<LogRecord>> {
    proptest::collection::vec(
        (0..3usize, 0..3 * HOUR, "[a-z ]{0,10}", arb_attrs())
            .prop_map(|(stream, dt, body, attrs)| rec(stream, T0 + dt, body, attrs)),
        0..=max,
    )
}

/// A deterministic corpus of `n` records shaped like [`arb_records`]'s, large
/// enough with `n > 1024` that the 1024-record block target cuts it into
/// several blocks and `group_target_blocks = 1` into several row groups.
pub fn corpus(n: usize) -> Vec<LogRecord> {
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
pub fn blocks_and_groups(object: &[u8]) -> (usize, usize) {
    let ftr = open(object).expect("open");
    let cfg = RlogConfig::default();
    let section = |k| read_section(object, ftr.section(k).expect("section"), &cfg).expect("read");
    let skip = SkipIndex::decode(&section(kind::SKIP_IDX), u64::MAX).expect("SKIP_IDX");
    let dir = PageDir::decode(&section(kind::PAGE_DIR)).expect("PAGE_DIR");
    (skip.l0.len(), dir.groups.len())
}

