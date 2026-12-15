//! Row versus columnar RLOG writer encode CPU over published L1 parts (issue
//! #3853, phase 3, task T1b).
//!
//! Takes RLOG L1 parts, decodes every record of each, and re-encodes the part
//! three ways with the writer settings the compactor used:
//!
//! - `row`: `RlogWriter::push` of the decoded `LogRecord`s, which is how the
//!   compactor encodes a part today;
//! - `columnar`: `RlogWriter::push_columnar` of a `ColumnarLogBatch` built from
//!   the decoded rows (`ColumnarLogBatch::try_from_records`);
//! - `columnar_dict`: the same batch with every Str/Bytes column carrying its
//!   dictionary shape (`ColumnarLogBatch::with_dictionaries`).
//!
//! Each encode is timed with the thread CPU clock of the encoding thread and
//! with wall time; the batch build of the two columnar arms is timed on its
//! own. Repetitions run interleaved across the arms, the arm order rotating per
//! repetition. The first encode of every arm must reproduce the original part
//! byte for byte; a mismatch names the first differing section. A part the row arm does not
//! reproduce means the recovered settings are wrong, and the run stops there.
//!
//! The settings are recovered from the part itself where the bytes carry
//! them: identity, level, input set hash, part index, sort descriptor and
//! clustering generation from the footer; the write version from the trailer;
//! the bloom scope from BLOOM's covered column list; the indexed fields from
//! POSTINGS; the KEY_IDX fields from the KEY_IDX header. The zstd level, page
//! choice, blocks per row group and records per block are not recorded in an
//! RLOG object, so they come from flags whose defaults are the values the
//! compactor writes a published part with.
//!
//! Input is `--parts-dir DIR` (a directory of `.rseg` part objects copied from
//! a bucket) or `--fixture`, which builds a small synthetic L0 bucket with
//! ravel-logseg and compacts it with `ravel_maintain::compact_bucket` on a
//! `MemoryStore`.
//!
//! Measurement only. One JSON document goes to stdout, a table to stderr. The
//! exit status is non-zero on any byte mismatch and unless every input part
//! was measured and every arm processed exactly the record count the input
//! parts' footers sum to.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::time::Instant;

use bytes::Bytes;
use clap::Parser;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use ravel_commit::keys;
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::footer::{self, LogFooter, kind};
use ravel_logseg::key_index::{self, KeyType};
use ravel_logseg::postings::PostingsSection;
use ravel_logseg::rlog_bloom::RlogBloomSection;
use ravel_logseg::{
    AttrValue, BloomScope, ColumnSelection, ColumnarLogBatch, FieldType, LogRecord, ObjectIdentity,
    PageChoice, Predicate, RlogConfig, RlogReader, RlogWriter, SortDescriptor, WriteVersion,
    read_section, stream_attrs_bytes,
};
use ravel_maintain::{Bucket, CompactionOutcome, CompactorConfig, FixedClock, compact_bucket};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantId};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Parser, Debug)]
#[command(about = "Row versus columnar RLOG writer encode CPU over L1 parts (issue #3853)")]
struct Args {
    /// Directory of RLOG L1 part objects (`.rseg` files) copied from a bucket.
    #[arg(long, conflicts_with = "fixture")]
    parts_dir: Option<PathBuf>,
    /// Build a small synthetic L0 bucket and compact it instead of reading
    /// --parts-dir.
    #[arg(long)]
    fixture: bool,
    /// L0 objects in the --fixture bucket.
    #[arg(long, default_value_t = 24)]
    fixture_inputs: usize,
    /// Records per L0 object in the --fixture bucket.
    #[arg(long, default_value_t = 4_000)]
    fixture_records: usize,
    /// `CompactorConfig::rlog_l1_part_memory_target_bytes` for the --fixture
    /// compaction, so a small bucket closes more than one part.
    #[arg(long, default_value_t = 8 << 20)]
    fixture_part_memory_target_bytes: u64,
    /// Encodes per part and arm, interleaved across the arms.
    #[arg(long, default_value_t = 5)]
    repetitions: usize,
    /// The zstd level the parts were written with. An RLOG object does not
    /// record it; the default is the compactor's.
    #[arg(long, default_value_t = ravel_maintain::config::DEFAULT_RLOG_ZSTD_LEVEL)]
    zstd_level: i32,
    /// The page choice the parts were written with: `estimated` (the
    /// compactor's) or `exhaustive`.
    #[arg(long, default_value = "estimated", value_parser = parse_page_choice)]
    page_choice: PageChoice,
    /// Blocks per row group the parts were written with.
    #[arg(long, default_value_t = RlogConfig::default().group_target_blocks)]
    group_target_blocks: usize,
    /// Records per block the parts were written with.
    #[arg(long, default_value_t = RlogConfig::default().block_target_records)]
    block_target_records: usize,
    /// Parts the thread-count arm encodes in parallel under the columnar arm.
    #[arg(long, default_value_t = 1)]
    threads: usize,
    /// Rows per run the feed arm gathers on its own before appending it to
    /// its emit batch. At least 1.
    #[arg(long, default_value_t = 8)]
    feed_run_rows: usize,
    /// `MIN,MAX`: exit 1 unless `feed_ratio` appears exactly once in the
    /// report and lies in the closed band. Without it the figure is reported
    /// and not checked.
    #[arg(long, value_parser = parse_band)]
    expect_feed_ratio: Option<(f64, f64)>,
}

fn parse_band(s: &str) -> Result<(f64, f64), String> {
    let (lo, hi) = s
        .split_once(',')
        .ok_or_else(|| format!("band {s:?}, want MIN,MAX"))?;
    let lo: f64 = lo.trim().parse().map_err(|e| format!("band min: {e}"))?;
    let hi: f64 = hi.trim().parse().map_err(|e| format!("band max: {e}"))?;
    if !lo.is_finite() || !hi.is_finite() || lo > hi {
        return Err(format!("band {s:?}, want finite MIN <= MAX"));
    }
    Ok((lo, hi))
}

fn parse_page_choice(s: &str) -> Result<PageChoice, String> {
    match s {
        "estimated" => Ok(PageChoice::Estimated),
        "exhaustive" => Ok(PageChoice::Exhaustive),
        other => Err(format!(
            "page choice {other:?}, want estimated or exhaustive"
        )),
    }
}

/// The writer settings an RLOG object does not record.
#[derive(Clone, Copy, Debug)]
struct WriterFlags {
    zstd_level: i32,
    page_choice: PageChoice,
    group_target_blocks: usize,
    block_target_records: usize,
}

impl WriterFlags {
    fn from_args(args: &Args) -> Self {
        WriterFlags {
            zstd_level: args.zstd_level,
            page_choice: args.page_choice,
            group_target_blocks: args.group_target_blocks,
            block_target_records: args.block_target_records,
        }
    }

    fn rlog_config(&self) -> RlogConfig {
        RlogConfig {
            zstd_level: self.zstd_level,
            page_choice: self.page_choice,
            group_target_blocks: self.group_target_blocks,
            block_target_records: self.block_target_records,
            ..RlogConfig::default()
        }
    }
}

// ---------------------------------------------------------------------------
// Settings recovered from a part.

/// Everything `build_writer` in ravel-maintain's rlog.rs sets on the writer of
/// a published part, plus the compaction identity `finish_compacted` stamps.
#[derive(Clone, Debug)]
struct PartSettings {
    cfg: RlogConfig,
    identity: ObjectIdentity,
    level: u32,
    input_set_hash: Vec<u8>,
    part_index: u32,
    write_version: WriteVersion,
    indexed_fields: Vec<String>,
    key_index_fields: Vec<(String, KeyType)>,
    sort_descriptor: Option<SortDescriptor>,
    clustering_generation: u64,
    bloom_scope: BloomScope,
    token_blooms: bool,
}

impl PartSettings {
    fn writer(&self) -> RlogWriter {
        let mut w = RlogWriter::new(self.cfg, self.identity)
            .with_write_version(self.write_version)
            .with_indexed_fields(self.indexed_fields.clone())
            .with_key_index_fields(self.key_index_fields.clone())
            .with_sort_descriptor(self.sort_descriptor.clone(), self.clustering_generation)
            .with_bloom_scope(self.bloom_scope.clone());
        if !self.token_blooms {
            w = w.without_token_blooms();
        }
        w
    }

    fn finish(&self, w: RlogWriter) -> Result<Vec<u8>, String> {
        w.finish_compacted(self.level, self.input_set_hash.clone(), self.part_index)
            .map_err(|e| format!("encode: {e}"))
    }

    /// The part of the settings that does not vary per part, for the report.
    fn summary(&self) -> String {
        let scope = match (&self.bloom_scope, self.token_blooms) {
            (_, false) => "none".to_string(),
            (BloomScope::All, true) => "all".to_string(),
            (BloomScope::Undeclared { declared }, true) => {
                format!("undeclared(-{})", declared.len())
            }
            (BloomScope::Text, true) => "text".to_string(),
        };
        format!(
            "write_version={} indexed={:?} key_idx={:?} sort={:?} generation={} bloom={scope}",
            self.write_version.number(),
            self.indexed_fields,
            self.key_index_fields
                .iter()
                .map(|(n, t)| format!("{n}:{t:?}"))
                .collect::<Vec<_>>(),
            self.sort_descriptor.as_ref().map(|d| d
                .key_columns
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<_>>()),
            self.clustering_generation,
        )
    }
}

fn section_bytes(bytes: &[u8], footer: &LogFooter, k: u32) -> Result<Option<Vec<u8>>, String> {
    let read_cfg = RlogConfig::default();
    match footer.section(k) {
        None => Ok(None),
        Some(desc) => read_section(bytes, desc, &read_cfg)
            .map(Some)
            .map_err(|e| format!("section {}: {e}", section_name(k))),
    }
}

/// Recovers the writer settings of `bytes`. `extra_indexed` names fields to
/// index beyond the ones POSTINGS shows an uncapped dictionary for: a capped
/// field's entry carries no column id a probe can see.
fn recover_settings(
    bytes: &[u8],
    footer: &LogFooter,
    flags: &WriterFlags,
    extra_indexed: &[String],
) -> Result<PartSettings, String> {
    let read_cfg = RlogConfig::default();
    let reader = RlogReader::new(bytes, &read_cfg).map_err(|e| format!("open: {e}"))?;
    let dirs = reader.directories();
    let field_dir = dirs.field_dir();

    let write_version = footer::trailer_version(bytes)
        .and_then(WriteVersion::new)
        .map_err(|e| format!("trailer version: {e}"))?;

    let bloom =
        section_bytes(bytes, footer, kind::BLOOM)?.ok_or_else(|| "no BLOOM section".to_string())?;
    let bloom = RlogBloomSection::parse(&bloom, field_dir).map_err(|e| format!("BLOOM: {e}"))?;
    let covered: HashSet<u32> = bloom.covered().iter().copied().collect();
    let (token_blooms, bloom_scope) = if covered.is_empty() {
        (false, BloomScope::All)
    } else {
        let uncovered: Vec<String> = field_dir
            .entries()
            .iter()
            .filter(|e| e.ty == FieldType::Str && !covered.contains(&e.column_id))
            .map(|e| e.name.clone())
            .collect();
        if uncovered.is_empty() {
            (true, BloomScope::All)
        } else {
            (
                true,
                BloomScope::Undeclared {
                    declared: uncovered,
                },
            )
        }
    };

    let mut indexed_fields: Vec<String> = Vec::new();
    if let Some(postings) = section_bytes(bytes, footer, kind::POSTINGS)? {
        let section = PostingsSection::parse(&postings).map_err(|e| format!("POSTINGS: {e}"))?;
        for e in field_dir.entries() {
            let probed = section
                .probe(e.column_id, b"")
                .map_err(|err| format!("POSTINGS probe: {err}"))?;
            if probed.is_some() && !indexed_fields.contains(&e.name) {
                indexed_fields.push(e.name.clone());
            }
        }
    }
    for name in extra_indexed {
        if !indexed_fields.contains(name) {
            indexed_fields.push(name.clone());
        }
    }

    let key_index_fields = key_index::key_index_fields(footer, |r| {
        bytes
            .get(r.start as usize..r.end as usize)
            .ok_or_else(|| ravel_logseg::LogSegError::Corrupted("KEY_IDX range".into()))
    })
    .map_err(|e| format!("KEY_IDX: {e}"))?;

    Ok(PartSettings {
        cfg: flags.rlog_config(),
        identity: ObjectIdentity {
            tenant_hash: footer.tenant_hash,
            shard: footer.shard,
            writer_id: footer.writer_id,
            writer_epoch: footer.writer_epoch,
            writer_seq: footer.writer_seq,
        },
        level: footer.level,
        input_set_hash: footer.input_set_hash.clone(),
        part_index: footer.part_index,
        write_version,
        indexed_fields,
        key_index_fields,
        sort_descriptor: footer.sort_descriptor.clone(),
        clustering_generation: footer.clustering_generation,
        bloom_scope,
        token_blooms,
    })
}

/// Attribute names with more distinct values in `records` than the writer's
/// POSTINGS cap: the only fields whose POSTINGS entry can be a capped one.
fn high_cardinality_fields(records: &[LogRecord], cap: usize) -> Vec<String> {
    let mut distinct: HashMap<&str, HashSet<String>> = HashMap::new();
    for r in records {
        for (name, value) in &r.attrs {
            let set = distinct.entry(name.as_str()).or_default();
            if set.len() <= cap {
                set.insert(format!("{value:?}"));
            }
        }
    }
    let mut out: Vec<String> = distinct
        .into_iter()
        .filter(|(_, v)| v.len() > cap)
        .map(|(k, _)| k.to_string())
        .collect();
    out.sort();
    out
}

// ---------------------------------------------------------------------------
// Decode.

/// One part, decoded.
struct DecodedPart {
    name: String,
    original: Vec<u8>,
    footer: LogFooter,
    records: Vec<LogRecord>,
}

/// The settings that reproduce a part under the row arm, and the fields the
/// capped-field retry added to the indexed fields (empty when it did not run).
struct RecoveredSettings {
    settings: PartSettings,
    capped_retry: Vec<String>,
}

type Decoder<'a> = &'a dyn Fn(&str, Vec<u8>) -> Result<DecodedPart, String>;
type Recoverer<'a> = &'a dyn Fn(&DecodedPart, &WriterFlags) -> Result<RecoveredSettings, String>;
type Gatherer<'a> = &'a dyn Fn(&[u8]) -> Result<Vec<ColumnarLogBatch>, String>;
type Feeder<'a> = &'a dyn Fn(&[u8], usize) -> Result<Vec<ColumnarLogBatch>, String>;
type Encoder<'a> = &'a dyn Fn(&PartSettings, Input) -> Result<Vec<u8>, String>;

/// Reads the footer of `bytes` and decodes every record.
fn decode_part(name: &str, bytes: Vec<u8>) -> Result<DecodedPart, String> {
    let footer = footer::open(&bytes).map_err(|e| format!("{name}: footer: {e}"))?;
    let read_cfg = RlogConfig::default();
    let reader = RlogReader::new(&bytes, &read_cfg).map_err(|e| format!("{name}: open: {e}"))?;
    let (records, _) = reader
        .scan(&Predicate::And(Vec::new()))
        .map_err(|e| format!("{name}: scan: {e}"))?;
    Ok(DecodedPart {
        name: name.to_string(),
        original: bytes,
        footer,
        records,
    })
}

/// Decodes every block of `bytes` to a `RowBlock` and gathers each whole
/// block into a `ColumnarLogBatch`, rebuilding no `LogRecord`.
fn gather_part(bytes: &[u8]) -> Result<Vec<ColumnarLogBatch>, String> {
    let read_cfg = RlogConfig::default();
    let reader = RlogReader::new(bytes, &read_cfg).map_err(|e| format!("open: {e}"))?;
    let mut scan = reader
        .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
        .map_err(|e| format!("scan_blocks: {e}"))?;
    let mut out = Vec::new();
    while let Some(block) = scan
        .next_row_block(bytes)
        .map_err(|e| format!("next_row_block: {e}"))?
    {
        if !block.is_empty() {
            out.push(
                block
                    .gather(0..block.len())
                    .map_err(|e| format!("gather: {e}"))?,
            );
        }
    }
    Ok(out)
}

/// Rows the feed arm's emit batch holds before it is handed to the writer.
const FEED_EMIT_ROWS: usize = 8192;

/// The columnar feed model of issue #5201: decodes every block of `bytes` to a
/// `RowBlock`, splits its rows into consecutive runs of `run_rows`, gathers each
/// run on its own and appends it to an emit batch. The emit batch is handed
/// over (pushed to the result) once it holds [`FEED_EMIT_ROWS`] rows or more,
/// and at the end of the part. The runs come from one source in order.
fn feed_part(bytes: &[u8], run_rows: usize) -> Result<Vec<ColumnarLogBatch>, String> {
    if run_rows == 0 {
        return Err("feed run rows must be at least 1".into());
    }
    let read_cfg = RlogConfig::default();
    let reader = RlogReader::new(bytes, &read_cfg).map_err(|e| format!("open: {e}"))?;
    let mut scan = reader
        .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
        .map_err(|e| format!("scan_blocks: {e}"))?;
    let mut out = Vec::new();
    let mut emit = ColumnarLogBatch::new();
    while let Some(block) = scan
        .next_row_block(bytes)
        .map_err(|e| format!("next_row_block: {e}"))?
    {
        let mut at = 0;
        while at < block.len() {
            let end = (at + run_rows).min(block.len());
            let run = block.gather(at..end).map_err(|e| format!("gather: {e}"))?;
            emit.append(&run).map_err(|e| format!("append: {e}"))?;
            at = end;
            if emit.num_rows >= FEED_EMIT_ROWS {
                out.push(std::mem::replace(&mut emit, ColumnarLogBatch::new()));
            }
        }
    }
    if emit.num_rows > 0 {
        out.push(emit);
    }
    Ok(out)
}

/// Recovers the settings of a decoded part. When the part has POSTINGS, a
/// probe row encode checks them, and a POSTINGS difference retries once with
/// every high-cardinality attribute indexed, since a capped field's entry
/// carries no column id a probe can see.
fn part_settings(part: &DecodedPart, flags: &WriterFlags) -> Result<RecoveredSettings, String> {
    let name = &part.name;
    let (bytes, footer) = (&part.original, &part.footer);
    let mut settings =
        recover_settings(bytes, footer, flags, &[]).map_err(|e| format!("{name}: {e}"))?;
    let mut capped_retry = Vec::new();
    if footer.section(kind::POSTINGS).is_some() {
        let probe = settings.finish({
            let mut w = settings.writer();
            for r in part.records.iter().cloned() {
                w.push(r).map_err(|e| format!("{name}: push: {e}"))?;
            }
            w
        })?;
        if first_difference(bytes, &probe).as_deref() == Some("POSTINGS") {
            let extra =
                high_cardinality_fields(&part.records, RlogConfig::default().postings_max_distinct);
            settings = recover_settings(bytes, footer, flags, &extra)
                .map_err(|e| format!("{name}: {e}"))?;
            capped_retry = extra;
        }
    }
    Ok(RecoveredSettings {
        settings,
        capped_retry,
    })
}

// ---------------------------------------------------------------------------
// Byte comparison.

fn section_name(k: u32) -> String {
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

/// `None` when `encoded` equals `original` byte for byte; otherwise the first
/// section, in the original's section order, whose stored bytes differ, or
/// `footer` when every section matches.
fn first_difference(original: &[u8], encoded: &[u8]) -> Option<String> {
    if original == encoded {
        return None;
    }
    let (Ok(a), Ok(b)) = (footer::open(original), footer::open(encoded)) else {
        return Some("footer (does not open)".into());
    };
    let stored = |bytes: &[u8], f: &LogFooter, k: u32| -> Option<Vec<u8>> {
        let d = f.section(k)?;
        bytes
            .get(d.offset as usize..(d.offset + d.len) as usize)
            .map(<[u8]>::to_vec)
    };
    let mut kinds: Vec<u32> = a.sections.iter().map(|s| s.kind).collect();
    for s in &b.sections {
        if !kinds.contains(&s.kind) {
            kinds.push(s.kind);
        }
    }
    for k in kinds {
        if stored(original, &a, k) != stored(encoded, &b, k) {
            return Some(section_name(k));
        }
    }
    Some("footer".into())
}

// ---------------------------------------------------------------------------
// Arms and measurement.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Row,
    Columnar,
    ColumnarDict,
    Gather,
    Feed,
}

const ARM_COUNT: usize = 5;

const ARMS: [Arm; ARM_COUNT] = [
    Arm::Row,
    Arm::Columnar,
    Arm::ColumnarDict,
    Arm::Gather,
    Arm::Feed,
];

impl Arm {
    fn name(self) -> &'static str {
        match self {
            Arm::Row => "row",
            Arm::Columnar => "columnar",
            Arm::ColumnarDict => "columnar_dict",
            Arm::Gather => "gather",
            Arm::Feed => "feed",
        }
    }

    fn index(self) -> usize {
        match self {
            Arm::Row => 0,
            Arm::Columnar => 1,
            Arm::ColumnarDict => 2,
            Arm::Gather => 3,
            Arm::Feed => 4,
        }
    }
}

/// Columnar encodes whose settings differ from the part's on purpose, so
/// their output differs from the original by design.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variation {
    /// zstd level 1 instead of the part's level.
    Zstd1,
    /// Token blooms off (`without_token_blooms`).
    NoTokenBlooms,
    /// The indexed fields the POSTINGS probe sees, without the fields the
    /// capped-field retry added.
    PostingsOriginal,
}

const VARIATIONS: [Variation; 3] = [
    Variation::Zstd1,
    Variation::NoTokenBlooms,
    Variation::PostingsOriginal,
];

impl Variation {
    fn name(self) -> &'static str {
        match self {
            Variation::Zstd1 => "zstd1",
            Variation::NoTokenBlooms => "no_token_blooms",
            Variation::PostingsOriginal => "postings_original",
        }
    }

    fn index(self) -> usize {
        match self {
            Variation::Zstd1 => 0,
            Variation::NoTokenBlooms => 1,
            Variation::PostingsOriginal => 2,
        }
    }

    /// The settings of this variation of `settings`. `uncapped` is the part's
    /// settings recovered without the capped-field retry.
    fn settings(self, settings: &PartSettings, uncapped: &PartSettings) -> PartSettings {
        let mut s = settings.clone();
        match self {
            Variation::Zstd1 => s.cfg.zstd_level = 1,
            Variation::NoTokenBlooms => s.token_blooms = false,
            Variation::PostingsOriginal => s.indexed_fields = uncapped.indexed_fields.clone(),
        }
        s
    }

    /// Whether this variation changes the setting it varies on `settings`.
    fn differs(self, settings: &PartSettings, uncapped: &PartSettings) -> bool {
        let v = self.settings(settings, uncapped);
        match self {
            Variation::Zstd1 => v.cfg.zstd_level != settings.cfg.zstd_level,
            Variation::NoTokenBlooms => v.token_blooms != settings.token_blooms,
            Variation::PostingsOriginal => v.indexed_fields != settings.indexed_fields,
        }
    }
}

/// One encode of one part under one variation.
#[derive(Clone, Copy, Debug, Default)]
struct VariationSample {
    encode_cpu_s: f64,
    bytes: u64,
}

/// One columnar encode split by section, with the page zstd replayed apart.
#[cfg(feature = "stage-timing")]
#[derive(Clone, Copy, Debug)]
struct SectionSample {
    /// Wall time of writer construction, `push_columnar` and
    /// `finish_compacted_with_sections`, including the drop of the input
    /// batch the finish consumes.
    encode_wall_s: f64,
    sections: ravel_logseg::writer::EncodeSections,
    /// Wall time to recompress the part's row-group dictionary pages
    /// (`DictPage`, `DictIds`) at the part's level.
    replay_dict_s: f64,
    /// The same for every other page at or above the compression floor.
    replay_other_s: f64,
    identical: bool,
}

/// One encode of one part under one arm.
#[derive(Clone, Copy, Debug, Default)]
struct Sample {
    /// Thread CPU of writer construction, push and finish.
    encode_cpu_s: f64,
    encode_wall_s: f64,
    /// Thread CPU of building the arm's input from the decoded rows: zero for
    /// the row arm (a clone, untimed), the `ColumnarLogBatch` build for the
    /// columnar arms, the decode, per-run gather and append of the feed arm.
    build_cpu_s: f64,
}

/// What one part contributed: its decode and every sample, indexed
/// `[arm][repetition]`.
struct PartResult {
    name: String,
    footer_records: u64,
    records: u64,
    bytes: u64,
    /// Thread CPU of the `rebuild_record` decode (`RlogReader::scan`).
    decode_cpu_s: f64,
    /// Thread CPU of the block decode to `RowBlock` plus `gather`.
    decode_gather_cpu_s: f64,
    /// Rows the gather decode produced.
    gathered_records: u64,
    /// Rows the feed arm's first repetition handed to the writer.
    fed_records: u64,
    /// Thread CPU of settings recovery, including the POSTINGS probe encode.
    settings_cpu_s: f64,
    samples: [Vec<Sample>; ARM_COUNT],
    /// Indexed `[variation][repetition]`.
    variations: [Vec<VariationSample>; 3],
    /// Indexed by variation: whether its settings differ from the part's.
    variation_differs: [bool; 3],
    #[cfg(feature = "stage-timing")]
    sections: Vec<SectionSample>,
    settings: String,
    part_settings: PartSettings,
    capped_retry: Vec<String>,
}

/// A part some arm did not reproduce.
#[derive(Debug)]
struct Mismatch {
    part: String,
    arm: Arm,
    section: String,
}

enum Input {
    Rows(Vec<LogRecord>),
    Batch(Box<ColumnarLogBatch>),
    Batches(Vec<ColumnarLogBatch>),
}

fn build_input(
    arm: Arm,
    records: &[LogRecord],
    gathered: &[ColumnarLogBatch],
) -> Result<Input, String> {
    match arm {
        Arm::Gather => Ok(Input::Batches(gathered.to_vec())),
        Arm::Feed => Err("the feed arm's input is built by measure_part".into()),
        Arm::Row => Ok(Input::Rows(records.to_vec())),
        Arm::Columnar => ColumnarLogBatch::try_from_records(records)
            .map(|b| Input::Batch(Box::new(b)))
            .map_err(|e| format!("batch: {e}")),
        Arm::ColumnarDict => ColumnarLogBatch::try_from_records(records)
            .map(|b| Input::Batch(Box::new(b.with_dictionaries())))
            .map_err(|e| format!("batch: {e}")),
    }
}

fn encode(settings: &PartSettings, input: Input) -> Result<Vec<u8>, String> {
    let mut w = settings.writer();
    match input {
        Input::Rows(records) => {
            for r in records {
                w.push(r).map_err(|e| format!("push: {e}"))?;
            }
        }
        Input::Batch(batch) => w
            .push_columnar(*batch)
            .map_err(|e| format!("push_columnar: {e}"))?,
        Input::Batches(batches) => {
            for b in batches {
                w.push_columnar(b)
                    .map_err(|e| format!("push_columnar: {e}"))?;
            }
        }
    }
    settings.finish(w)
}

/// One columnar encode closed with `finish_compacted_with_sections`: the
/// bytes, the wall time of writer construction, push and finish, and the
/// writer's section split of it.
#[cfg(feature = "stage-timing")]
fn encode_with_sections(
    settings: &PartSettings,
    batch: ColumnarLogBatch,
) -> Result<(Vec<u8>, f64, ravel_logseg::writer::EncodeSections), String> {
    let w0 = Instant::now();
    let mut w = settings.writer();
    w.push_columnar(batch)
        .map_err(|e| format!("push_columnar: {e}"))?;
    let (bytes, _, sections) = w
        .finish_compacted_with_sections(
            settings.level,
            settings.input_set_hash.clone(),
            settings.part_index,
        )
        .map_err(|e| format!("encode: {e}"))?;
    Ok((bytes, w0.elapsed().as_secs_f64(), sections))
}

/// Wall time to zstd-compress, at `level`, the encoded form of every page of
/// `bytes` at or above the compression floor: `(row-group dictionary pages,
/// every other page)`. The writer's page sealing ran this compression inside
/// its page sections, so the breakdown moves it to the zstd row. It is a lower
/// bound: a page the writer compressed and then did not store (a per-block
/// page a row-group dictionary replaced, an unchosen candidate) is not in
/// PAGE_DIR.
#[cfg(feature = "stage-timing")]
fn replay_page_zstd(bytes: &[u8], footer: &LogFooter, level: i32) -> Result<(f64, f64), String> {
    use ravel_logseg::encoding::Enc;
    use ravel_logseg::page::{COMP_ZSTD, COMPRESSION_FLOOR};
    let blocks =
        section_bytes(bytes, footer, kind::BLOCKS)?.ok_or_else(|| "no BLOCKS".to_string())?;
    let read_cfg = RlogConfig::default();
    let reader = RlogReader::new(bytes, &read_cfg).map_err(|e| format!("open: {e}"))?;
    let dirs = reader.directories();
    let (mut dict_s, mut other_s) = (0.0, 0.0);
    for group in &dirs.page_dir().groups {
        for chunk in &group.chunks {
            let offsets = chunk
                .page_offsets()
                .ok_or_else(|| "PAGE_DIR offsets overflow".to_string())?;
            for (page, at) in chunk.pages.iter().zip(offsets) {
                if page.uncomp_len < COMPRESSION_FLOOR as u64 {
                    continue;
                }
                let stored = blocks
                    .get(at as usize..(at + page.len) as usize)
                    .ok_or_else(|| format!("page at {at} past BLOCKS"))?;
                let encoded = if page.comp == COMP_ZSTD {
                    zstd::bulk::decompress(stored, page.uncomp_len as usize)
                        .map_err(|e| format!("page at {at}: {e}"))?
                } else {
                    stored.to_vec()
                };
                let t = Instant::now();
                let z = zstd::bulk::compress(&encoded, level)
                    .map_err(|e| format!("page at {at}: {e}"))?;
                let s = t.elapsed().as_secs_f64();
                std::hint::black_box(z);
                if matches!(page.enc, Enc::DictPage | Enc::DictIds) {
                    dict_s += s;
                } else {
                    other_s += s;
                }
            }
        }
    }
    Ok((dict_s, other_s))
}

/// The steps `measure_part` times: the `rebuild_record` decode, the gather
/// decode, settings recovery, the encode, and the thread CPU clock in
/// seconds.
#[derive(Clone, Copy)]
struct Steps<'a> {
    decode: Decoder<'a>,
    gather: Gatherer<'a>,
    feed: Feeder<'a>,
    /// Rows per run of the feed arm.
    feed_run_rows: usize,
    recover: Recoverer<'a>,
    encode: Encoder<'a>,
    cpu: &'a dyn Fn() -> f64,
}

/// Decodes one part, recovers its settings, and encodes it `repetitions`
/// times under every arm, the arm order rotating per repetition. The decode
/// and the settings recovery are timed in separate windows. Returns the
/// samples and the arms that did not reproduce the part; `Err` when the part
/// cannot be decoded or encoded at all.
fn measure_part(
    name: &str,
    bytes: Vec<u8>,
    flags: &WriterFlags,
    repetitions: usize,
    steps: Steps<'_>,
) -> Result<(PartResult, Vec<Mismatch>), String> {
    let cpu = steps.cpu;
    let d0 = cpu();
    let part = (steps.decode)(name, bytes)?;
    let decode_cpu_s = cpu() - d0;
    let g0 = cpu();
    let gathered = (steps.gather)(&part.original).map_err(|e| format!("{name}: {e}"))?;
    let decode_gather_cpu_s = cpu() - g0;
    let gathered_records: u64 = gathered.iter().map(|b| b.num_rows as u64).sum();
    let s0 = cpu();
    let RecoveredSettings {
        settings,
        capped_retry,
    } = (steps.recover)(&part, flags)?;
    let settings_cpu_s = cpu() - s0;
    let uncapped = if capped_retry.is_empty() {
        settings.clone()
    } else {
        recover_settings(&part.original, &part.footer, flags, &[])
            .map_err(|e| format!("{name}: {e}"))?
    };

    let mut samples: [Vec<Sample>; ARM_COUNT] = Default::default();
    let mut variations: [Vec<VariationSample>; 3] = Default::default();
    #[cfg(feature = "stage-timing")]
    let mut sections: Vec<SectionSample> = Vec::new();
    let mut mismatches: Vec<Mismatch> = Vec::new();
    let mut fed_records = 0u64;
    for rep in 0..repetitions {
        for k in 0..ARMS.len() {
            let arm = ARMS[(rep + k) % ARMS.len()];
            let b0 = cpu();
            let input = if arm == Arm::Feed {
                let batches = (steps.feed)(&part.original, steps.feed_run_rows)
                    .map_err(|e| format!("{name}: {e}"))?;
                if rep == 0 {
                    fed_records = batches.iter().map(|b| b.num_rows as u64).sum();
                }
                Input::Batches(batches)
            } else {
                build_input(arm, &part.records, &gathered).map_err(|e| format!("{name}: {e}"))?
            };
            let build_cpu_s = if matches!(arm, Arm::Row | Arm::Gather) {
                0.0
            } else {
                cpu() - b0
            };
            let w0 = Instant::now();
            let c0 = cpu();
            let out = (steps.encode)(&settings, input).map_err(|e| format!("{name}: {e}"))?;
            let encode_cpu_s = cpu() - c0;
            let encode_wall_s = w0.elapsed().as_secs_f64();
            samples[arm.index()].push(Sample {
                encode_cpu_s,
                encode_wall_s,
                build_cpu_s,
            });
            if rep == 0
                && let Some(section) = first_difference(&part.original, &out)
            {
                mismatches.push(Mismatch {
                    part: name.to_string(),
                    arm,
                    section,
                });
            }
        }
        for v in VARIATIONS {
            let vs = v.settings(&settings, &uncapped);
            let input = build_input(Arm::Columnar, &part.records, &gathered)
                .map_err(|e| format!("{name}: {e}"))?;
            let c0 = cpu();
            let out = (steps.encode)(&vs, input).map_err(|e| format!("{name}: {e}"))?;
            let encode_cpu_s = cpu() - c0;
            variations[v.index()].push(VariationSample {
                encode_cpu_s,
                bytes: out.len() as u64,
            });
        }
        #[cfg(feature = "stage-timing")]
        {
            let batch = ColumnarLogBatch::try_from_records(&part.records)
                .map_err(|e| format!("{name}: batch: {e}"))?;
            let (out, encode_wall_s, s) =
                encode_with_sections(&settings, batch).map_err(|e| format!("{name}: {e}"))?;
            let (replay_dict_s, replay_other_s) =
                replay_page_zstd(&part.original, &part.footer, settings.cfg.zstd_level)
                    .map_err(|e| format!("{name}: {e}"))?;
            sections.push(SectionSample {
                encode_wall_s,
                sections: s,
                replay_dict_s,
                replay_other_s,
                identical: out == part.original,
            });
        }
        if rep == 0 && mismatches.iter().any(|m| m.arm == Arm::Row) {
            break;
        }
    }
    Ok((
        PartResult {
            name: part.name,
            footer_records: part.footer.record_count,
            records: part.records.len() as u64,
            bytes: part.original.len() as u64,
            decode_cpu_s,
            decode_gather_cpu_s,
            gathered_records,
            fed_records,
            settings_cpu_s,
            samples,
            variations,
            variation_differs: VARIATIONS.map(|v| v.differs(&settings, &uncapped)),
            #[cfg(feature = "stage-timing")]
            sections,
            settings: if capped_retry.is_empty() {
                settings.summary()
            } else {
                format!("{} capped_retry={capped_retry:?}", settings.summary())
            },
            part_settings: settings,
            capped_retry,
        },
        mismatches,
    ))
}

fn thread_cpu_s() -> f64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as f64 + t.tv_nsec as f64 * 1e-9
}

/// The thread-count arm over every measured part.
#[derive(Clone, Copy, Debug, Default)]
struct ThreadsResult {
    threads: usize,
    parts: usize,
    records: u64,
    /// Summed per round: from every worker holding its batch to every worker
    /// done encoding.
    wall_s: f64,
    /// Summed over the workers' encode windows.
    encode_cpu_s: f64,
    parts_byte_identical: usize,
}

/// Encodes the parts under the columnar arm, `threads` at a time. Each round
/// decodes and builds its parts' batches untimed, one worker per part, then
/// releases every worker at once; the round's wall time runs from that
/// release until the last worker finishes, and each worker times its own
/// encode with its thread CPU clock.
fn threads_arm(
    work: &[(&str, &[u8], &PartSettings)],
    threads: usize,
) -> Result<ThreadsResult, String> {
    let mut r = ThreadsResult {
        threads,
        ..ThreadsResult::default()
    };
    for round in work.chunks(threads.max(1)) {
        let barrier = Barrier::new(round.len() + 1);
        let (wall_s, outcomes) = std::thread::scope(|s| {
            let handles: Vec<_> = round
                .iter()
                .map(|&(name, bytes, settings)| {
                    let barrier = &barrier;
                    s.spawn(move || -> Result<(u64, f64, bool), String> {
                        let prepared = decode_part(name, bytes.to_vec()).and_then(|p| {
                            ColumnarLogBatch::try_from_records(&p.records)
                                .map(|b| (b, p.records.len() as u64))
                                .map_err(|e| format!("{name}: batch: {e}"))
                        });
                        barrier.wait();
                        let out = prepared.and_then(|(batch, records)| {
                            let c0 = thread_cpu_s();
                            let out = encode(settings, Input::Batch(Box::new(batch)));
                            let cpu_s = thread_cpu_s() - c0;
                            out.map(|o| (records, cpu_s, o.as_slice() == bytes))
                                .map_err(|e| format!("{name}: {e}"))
                        });
                        barrier.wait();
                        out
                    })
                })
                .collect();
            barrier.wait();
            let t0 = Instant::now();
            barrier.wait();
            let wall_s = t0.elapsed().as_secs_f64();
            let outcomes: Vec<Result<(u64, f64, bool), String>> = handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .map_err(|_| "threads arm worker panicked".to_string())
                        .and_then(|o| o)
                })
                .collect();
            (wall_s, outcomes)
        });
        r.wall_s += wall_s;
        for o in outcomes {
            let (records, cpu_s, identical) = o?;
            r.parts += 1;
            r.records += records;
            r.encode_cpu_s += cpu_s;
            r.parts_byte_identical += usize::from(identical);
        }
    }
    Ok(r)
}

// ---------------------------------------------------------------------------
// Aggregation and checks.

/// Median, min, max and (max - min) / median of `values`.
fn spread(mut values: Vec<f64>) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_by(f64::total_cmp);
    let n = values.len();
    let median = if n % 2 == 1 {
        values[n / 2]
    } else {
        (values[n / 2 - 1] + values[n / 2]) / 2.0
    };
    let (min, max) = (values[0], values[n - 1]);
    json!({
        "median": median,
        "min": min,
        "max": max,
        "spread_pct": if median > 0.0 { (max - min) / median * 100.0 } else { 0.0 },
        "repetitions": n,
    })
}

/// Records each arm encoded in its first repetition, summed over the parts
/// that reached it.
fn arm_records(parts: &[PartResult]) -> [u64; ARM_COUNT] {
    let mut out = [0u64; ARM_COUNT];
    for p in parts {
        for arm in ARMS {
            if !p.samples[arm.index()].is_empty() {
                out[arm.index()] += p.records;
            }
        }
    }
    out
}

/// What the input held before any part was measured: every part read from
/// --parts-dir or published by the fixture compaction, and the sum of their
/// footer record counts.
#[derive(Clone, Copy, Debug)]
struct InputTotals {
    parts: usize,
    footer_records: u64,
}

fn input_totals(parts: &[(String, Vec<u8>)]) -> Result<InputTotals, String> {
    let mut footer_records = 0u64;
    for (name, bytes) in parts {
        footer_records += footer::open(bytes)
            .map_err(|e| format!("{name}: footer: {e}"))?
            .record_count;
    }
    Ok(InputTotals {
        parts: parts.len(),
        footer_records,
    })
}

/// One failure per arm whose processed records differ from `expected`, the
/// sum of the input parts' footer record counts.
fn check_counts(expected: u64, processed: &[u64; ARM_COUNT]) -> Vec<String> {
    ARMS.iter()
        .filter(|arm| processed[arm.index()] != expected)
        .map(|arm| {
            format!(
                "arm {}: processed {} records, the input parts' footers sum to {expected}",
                arm.name(),
                processed[arm.index()]
            )
        })
        .collect()
}

fn per_record_us(parts: &[PartResult], arm: Arm, records: u64, f: fn(&Sample) -> f64) -> Value {
    let reps = parts
        .iter()
        .map(|p| p.samples[arm.index()].len())
        .min()
        .unwrap_or(0);
    let totals: Vec<f64> = (0..reps)
        .map(|rep| {
            let s: f64 = parts.iter().map(|p| f(&p.samples[arm.index()][rep])).sum();
            s * 1e6 / records.max(1) as f64
        })
        .collect();
    spread(totals)
}

fn variations_report(parts: &[PartResult]) -> Value {
    VARIATIONS
        .iter()
        .map(|&v| {
            let i = v.index();
            let reached: Vec<&PartResult> = parts
                .iter()
                .filter(|p| !p.variations[i].is_empty())
                .collect();
            let records: u64 = reached.iter().map(|p| p.records).sum();
            let original_bytes: u64 = reached.iter().map(|p| p.bytes).sum();
            let bytes: u64 = reached.iter().map(|p| p.variations[i][0].bytes).sum();
            let reps = reached
                .iter()
                .map(|p| p.variations[i].len())
                .min()
                .unwrap_or(0);
            let cpu: Vec<f64> = (0..reps)
                .map(|rep| {
                    let s: f64 = reached
                        .iter()
                        .map(|p| p.variations[i][rep].encode_cpu_s)
                        .sum();
                    s * 1e6 / records.max(1) as f64
                })
                .collect();
            json!({
                "variation": v.name(),
                "definition": match v {
                    Variation::Zstd1 => "columnar arm with zstd level 1",
                    Variation::NoTokenBlooms => "columnar arm with without_token_blooms",
                    Variation::PostingsOriginal => "columnar arm indexing only the fields the POSTINGS probe sees, without the capped-field retry's additions",
                },
                "parts": reached.len(),
                "records": records,
                "bytes": bytes,
                "original_bytes": original_bytes,
                "bytes_vs_original_pct": (bytes as f64 / original_bytes.max(1) as f64 - 1.0) * 100.0,
                "parts_with_settings_unlike_the_part": reached.iter().filter(|p| p.variation_differs[i]).count(),
                "encode_thread_cpu_us_per_record": spread(cpu),
            })
        })
        .collect()
}

/// The largest share of the measured encode the breakdown may leave
/// unattributed.
#[cfg(feature = "stage-timing")]
const MAX_UNATTRIBUTED_PCT: f64 = 5.0;

/// The columnar encode split into the breakdown rows, summed over every part
/// and repetition, with the failures it shows: a sample that did not
/// reproduce the part, sections summing to more than the measured encode,
/// an unattributed remainder above `MAX_UNATTRIBUTED_PCT`, or a negative
/// row (the page zstd replay exceeding the page sections it is taken from).
#[cfg(feature = "stage-timing")]
fn encode_sections_report(parts: &[PartResult]) -> (Value, Vec<String>) {
    let mut failures = Vec::new();
    let mut sum = ravel_logseg::writer::EncodeSections::default();
    let (mut wall_s, mut replay_dict_s, mut replay_other_s) = (0.0, 0.0, 0.0);
    let (mut records, mut samples, mut identical) = (0u64, 0usize, 0usize);
    for p in parts {
        for s in &p.sections {
            let x = &s.sections;
            sum.sort_group_ns += x.sort_group_ns;
            sum.column_build_ns += x.column_build_ns;
            sum.page_encode_ns += x.page_encode_ns;
            sum.group_layout_ns += x.group_layout_ns;
            sum.section_zstd_ns += x.section_zstd_ns;
            sum.bloom_ns += x.bloom_ns;
            sum.postings_ns += x.postings_ns;
            sum.skip_key_idx_ns += x.skip_key_idx_ns;
            sum.framing_ns += x.framing_ns;
            wall_s += s.encode_wall_s;
            replay_dict_s += s.replay_dict_s;
            replay_other_s += s.replay_other_s;
            records += p.records;
            samples += 1;
            identical += usize::from(s.identical);
        }
    }
    let ns = |v: u64| v as f64 * 1e-9;
    let replay_s = replay_dict_s + replay_other_s;
    let attributed_s = ns(sum.sort_group_ns
        + sum.column_build_ns
        + sum.page_encode_ns
        + sum.group_layout_ns
        + sum.section_zstd_ns
        + sum.bloom_ns
        + sum.postings_ns
        + sum.skip_key_idx_ns
        + sum.framing_ns);
    let rows: [(&str, f64); 9] = [
        ("sort_and_grouping", ns(sum.sort_group_ns)),
        (
            "string_and_dictionary_column_build",
            ns(sum.column_build_ns),
        ),
        (
            "page_encoding_and_page_choice",
            ns(sum.page_encode_ns + sum.group_layout_ns) - replay_s,
        ),
        ("zstd", ns(sum.section_zstd_ns) + replay_s),
        ("bloom_staging_and_build", ns(sum.bloom_ns)),
        ("postings", ns(sum.postings_ns)),
        ("skip_idx_and_key_idx", ns(sum.skip_key_idx_ns)),
        ("section_framing", ns(sum.framing_ns)),
        ("unattributed", wall_s - attributed_s),
    ];
    let per_record = |s: f64| s * 1e6 / records.max(1) as f64;
    let share = |s: f64| {
        if wall_s > 0.0 {
            s / wall_s * 100.0
        } else {
            0.0
        }
    };
    let unattributed_pct = share(wall_s - attributed_s);
    if samples == 0 {
        failures.push("encode sections: no samples".to_string());
    }
    if identical != samples {
        failures.push(format!(
            "encode sections: {} of {samples} encodes differ from the original",
            samples - identical
        ));
    }
    if attributed_s > wall_s {
        failures.push(format!(
            "encode sections sum to {:.1} % of the measured encode, more than all of it",
            share(attributed_s)
        ));
    }
    if unattributed_pct > MAX_UNATTRIBUTED_PCT {
        failures.push(format!(
            "encode sections leave {unattributed_pct:.1} % of the measured encode unattributed, above {MAX_UNATTRIBUTED_PCT} %"
        ));
    }
    // A negative `unattributed` row is the attributed-sum failure above.
    for &(name, s) in &rows[..rows.len() - 1] {
        if s < 0.0 {
            failures.push(format!(
                "encode section row {name} is negative: {:.3} us per record",
                per_record(s)
            ));
        }
    }
    let doc = json!({
        "available": true,
        "clock": "wall",
        "samples": samples,
        "records": records,
        "parts_byte_identical_samples": identical,
        "encode_wall_us_per_record": per_record(wall_s),
        "attributed_pct": share(attributed_s),
        "unattributed_pct": unattributed_pct,
        "rows": rows.iter().map(|&(name, s)| json!({
            "section": name,
            "us_per_record": per_record(s),
            "share_pct": share(s),
        })).collect::<Vec<_>>(),
        "writer_sections_us_per_record": {
            "sort_group": per_record(ns(sum.sort_group_ns)),
            "column_build": per_record(ns(sum.column_build_ns)),
            "page_encode": per_record(ns(sum.page_encode_ns)),
            "group_layout": per_record(ns(sum.group_layout_ns)),
            "section_zstd": per_record(ns(sum.section_zstd_ns)),
            "bloom": per_record(ns(sum.bloom_ns)),
            "postings": per_record(ns(sum.postings_ns)),
            "skip_key_idx": per_record(ns(sum.skip_key_idx_ns)),
            "framing": per_record(ns(sum.framing_ns)),
        },
        "page_zstd_replay_us_per_record": {
            "row_group_dictionary_pages": per_record(replay_dict_s),
            "other_pages": per_record(replay_other_s),
            "bound": "lower",
        },
    });
    (doc, failures)
}

#[cfg(not(feature = "stage-timing"))]
fn encode_sections_report(_parts: &[PartResult]) -> (Value, Vec<String>) {
    (
        json!({"available": false, "reason": "built without --features stage-timing"}),
        Vec::new(),
    )
}

fn threads_report(t: &ThreadsResult, expected_records: u64) -> (Value, Vec<String>) {
    let mut failures = Vec::new();
    if t.records != expected_records {
        failures.push(format!(
            "threads arm: processed {} records, the input parts' footers sum to {expected_records}",
            t.records
        ));
    }
    if t.parts_byte_identical != t.parts {
        failures.push(format!(
            "threads arm: {} of {} parts differ from the original",
            t.parts - t.parts_byte_identical,
            t.parts
        ));
    }
    let doc = json!({
        "threads": t.threads,
        "parts": t.parts,
        "records": t.records,
        "wall_s": t.wall_s,
        "records_per_wall_s": if t.wall_s > 0.0 { t.records as f64 / t.wall_s } else { 0.0 },
        "encode_thread_cpu_us_per_record": t.encode_cpu_s * 1e6 / t.records.max(1) as f64,
        "parts_byte_identical": t.parts_byte_identical,
    });
    (doc, failures)
}

fn report(
    parts: &[PartResult],
    mismatches: &[Mismatch],
    totals: InputTotals,
    input: Value,
    flags: &WriterFlags,
    repetitions: usize,
    threads: Option<&ThreadsResult>,
    feed_run_rows: usize,
) -> (Value, Vec<String>) {
    let footer_records: u64 = parts.iter().map(|p| p.footer_records).sum();
    let decoded_records: u64 = parts.iter().map(|p| p.records).sum();
    let bytes: u64 = parts.iter().map(|p| p.bytes).sum();
    let processed = arm_records(parts);
    let mut failures = check_counts(totals.footer_records, &processed);
    if parts.len() != totals.parts {
        failures.push(format!(
            "measured {} of the {} input parts",
            parts.len(),
            totals.parts
        ));
    }
    if decoded_records != footer_records {
        failures.push(format!(
            "decoded {decoded_records} records, the measured parts' footers sum to {footer_records}"
        ));
    }
    let gathered_records: u64 = parts.iter().map(|p| p.gathered_records).sum();
    if gathered_records != footer_records {
        failures.push(format!(
            "gather decode produced {gathered_records} rows, the measured parts' footers sum to {footer_records}"
        ));
    }
    let fed_records: u64 = parts.iter().map(|p| p.fed_records).sum();
    if fed_records != totals.footer_records {
        failures.push(format!(
            "feed arm handed the writer {fed_records} rows, the input parts' footers sum to {}",
            totals.footer_records
        ));
    }
    let (sections, section_failures) = encode_sections_report(parts);
    failures.extend(section_failures);
    let threads = threads.map(|t| {
        let (doc, f) = threads_report(t, totals.footer_records);
        failures.extend(f);
        doc
    });
    for m in mismatches {
        failures.push(format!(
            "part {}: arm {} differs from the original, first in {}",
            m.part,
            m.arm.name(),
            m.section
        ));
    }
    if parts.is_empty() {
        failures.push("no parts".into());
    }
    let mut settings: BTreeMap<String, usize> = BTreeMap::new();
    for p in parts {
        *settings.entry(p.settings.clone()).or_default() += 1;
    }
    let arms: Vec<Value> = ARMS
        .iter()
        .map(|&arm| {
            let records = processed[arm.index()];
            let reached = parts
                .iter()
                .filter(|p| !p.samples[arm.index()].is_empty())
                .count();
            let identical = reached - mismatches.iter().filter(|m| m.arm == arm).count();
            json!({
                "arm": arm.name(),
                "available": true,
                "api": match arm {
                    Arm::Row => "RlogWriter::push",
                    Arm::Columnar => "ColumnarLogBatch::try_from_records + RlogWriter::push_columnar",
                    Arm::ColumnarDict => "ColumnarLogBatch::try_from_records + with_dictionaries + RlogWriter::push_columnar",
                    Arm::Gather => "BlockScan::next_row_block + RowBlock::gather per block + RlogWriter::push_columnar per batch",
                    Arm::Feed => "BlockScan::next_row_block + RowBlock::gather per run of --feed-run-rows rows + ColumnarLogBatch::append into an emit batch + RlogWriter::push_columnar per 8192 rows",
                },
                "parts": reached,
                "records": records,
                "bytes": parts.iter().filter(|p| !p.samples[arm.index()].is_empty()).map(|p| p.bytes).sum::<u64>(),
                "parts_byte_identical": identical,
                "encode_thread_cpu_us_per_record": per_record_us(parts, arm, records, |s| s.encode_cpu_s),
                "encode_wall_us_per_record": per_record_us(parts, arm, records, |s| s.encode_wall_s),
                "batch_build_thread_cpu_us_per_record": per_record_us(parts, arm, records, |s| s.build_cpu_s),
                "encode_plus_build_thread_cpu_us_per_record": per_record_us(parts, arm, records, |s| s.encode_cpu_s + s.build_cpu_s),
            })
        })
        .collect();
    let decode_rebuild_us =
        parts.iter().map(|p| p.decode_cpu_s).sum::<f64>() * 1e6 / footer_records.max(1) as f64;
    let feed_records = processed[Arm::Feed.index()];
    let feed_window = per_record_us(parts, Arm::Feed, feed_records, |s| s.build_cpu_s);
    let feed_encode = per_record_us(parts, Arm::Feed, feed_records, |s| s.encode_cpu_s);
    let row_encode = per_record_us(parts, Arm::Row, processed[Arm::Row.index()], |s| {
        s.encode_cpu_s
    });
    let median = |v: &Value| v["median"].as_f64();
    let feed_ratio = match (
        median(&feed_window),
        median(&feed_encode),
        median(&row_encode),
    ) {
        (Some(w), Some(e), Some(r)) if r + decode_rebuild_us > 0.0 => {
            json!((w + e) / (decode_rebuild_us + r))
        }
        _ => Value::Null,
    };
    let doc = json!({
        "tool": "rlog_writer_path_ab",
        "issue": 3853,
        "build": if cfg!(debug_assertions) { "debug" } else { "release" },
        "host": host_info(),
        "input": input,
        "writer_flags": {
            "zstd_level": flags.zstd_level,
            "page_choice": format!("{:?}", flags.page_choice),
            "group_target_blocks": flags.group_target_blocks,
            "block_target_records": flags.block_target_records,
        },
        "recovered_settings": settings.iter().map(|(s, n)| json!({"settings": s, "parts": n})).collect::<Vec<_>>(),
        "repetitions": repetitions,
        "input_parts": totals.parts,
        "input_footer_records": totals.footer_records,
        "parts": parts.len(),
        "footer_records": footer_records,
        "bytes": bytes,
        "decode_thread_cpu_us_per_record": decode_rebuild_us,
        "decode_rebuild_us_per_record": decode_rebuild_us,
        "decode_gather_us_per_record": parts.iter().map(|p| p.decode_gather_cpu_s).sum::<f64>() * 1e6 / footer_records.max(1) as f64,
        "gathered_records": gathered_records,
        "feed_run_rows": feed_run_rows,
        "feed_records": fed_records,
        "feed_decode_gather_append_us_per_record": feed_window,
        "feed_encode_us_per_record": feed_encode,
        "feed_ratio": feed_ratio,
        "settings_recovery_thread_cpu_us_per_record": parts.iter().map(|p| p.settings_cpu_s).sum::<f64>() * 1e6 / footer_records.max(1) as f64,
        "arms": arms,
        "variations": variations_report(parts),
        "encode_sections": sections,
        "threads_arm": threads,
        "part_detail": parts.iter().map(|p| json!({
            "part": p.name,
            "footer_records": p.footer_records,
            "records": p.records,
            "bytes": p.bytes,
            "capped_retry": p.capped_retry,
        })).collect::<Vec<_>>(),
        "failures": failures,
    });
    (doc, failures)
}

/// Every value stored under a `feed_ratio` key anywhere in `doc`.
fn feed_ratio_figures<'a>(doc: &'a Value, out: &mut Vec<&'a Value>) {
    match doc {
        Value::Object(map) => {
            for (k, v) in map {
                if k == "feed_ratio" {
                    out.push(v);
                }
                feed_ratio_figures(v, out);
            }
        }
        Value::Array(items) => items.iter().for_each(|v| feed_ratio_figures(v, out)),
        _ => {}
    }
}

/// The `--expect-feed-ratio` check: `feed_ratio` must be present exactly once
/// in `doc`, numeric, and inside the closed band `(min, max)`.
fn check_feed_ratio(doc: &Value, band: (f64, f64)) -> Result<f64, String> {
    let mut found = Vec::new();
    feed_ratio_figures(doc, &mut found);
    match found.as_slice() {
        [] => Err("feed_ratio missing from the report".into()),
        [one] => {
            let r = one
                .as_f64()
                .ok_or_else(|| format!("feed_ratio is {one}, not a number"))?;
            if r.is_finite() && r >= band.0 && r <= band.1 {
                Ok(r)
            } else {
                Err(format!(
                    "feed_ratio {r:.4} outside the expected band {},{}",
                    band.0, band.1
                ))
            }
        }
        many => Err(format!(
            "feed_ratio appears {} times in the report",
            many.len()
        )),
    }
}

fn host_info() -> Value {
    let mem_kb = std::fs::read_to_string("/proc/meminfo").ok().and_then(|t| {
        t.lines()
            .find(|l| l.starts_with("MemTotal:"))
            .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
    });
    json!({
        "arch": std::env::consts::ARCH,
        "nproc": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "mem_total_kib": mem_kb,
        "kernel": std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default().trim(),
    })
}

fn print_table(doc: &Value) {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "parts {}/{}  records {}  bytes {}  repetitions {}  decode {:.3} us/record  settings {:.3} us/record",
        doc["parts"],
        doc["input_parts"],
        doc["footer_records"],
        doc["bytes"],
        doc["repetitions"],
        doc["decode_thread_cpu_us_per_record"]
            .as_f64()
            .unwrap_or(0.0),
        doc["settings_recovery_thread_cpu_us_per_record"]
            .as_f64()
            .unwrap_or(0.0)
    );
    let _ = writeln!(
        out,
        "{:<14} {:>10} {:>8} {:>12} {:>12} {:>10} {:>12} {:>12}",
        "arm", "records", "ident", "enc cpu us", "spread %", "wall us", "build us", "enc+build"
    );
    let m = |v: &Value| v["median"].as_f64().unwrap_or(f64::NAN);
    for a in doc["arms"].as_array().into_iter().flatten() {
        let _ = writeln!(
            out,
            "{:<14} {:>10} {:>8} {:>12.3} {:>12.1} {:>10.3} {:>12.3} {:>12.3}",
            a["arm"].as_str().unwrap_or(""),
            a["records"],
            format!("{}/{}", a["parts_byte_identical"], a["parts"]),
            m(&a["encode_thread_cpu_us_per_record"]),
            a["encode_thread_cpu_us_per_record"]["spread_pct"]
                .as_f64()
                .unwrap_or(f64::NAN),
            m(&a["encode_wall_us_per_record"]),
            m(&a["batch_build_thread_cpu_us_per_record"]),
            m(&a["encode_plus_build_thread_cpu_us_per_record"]),
        );
    }
    let _ = writeln!(
        out,
        "decode rebuild {:.3} us/record  decode gather {:.3} us/record",
        doc["decode_rebuild_us_per_record"].as_f64().unwrap_or(0.0),
        doc["decode_gather_us_per_record"].as_f64().unwrap_or(0.0)
    );
    let _ = writeln!(
        out,
        "feed run rows {}: decode+gather+append {:.3} us/record  encode {:.3} us/record  feed_ratio {}",
        doc["feed_run_rows"],
        m(&doc["feed_decode_gather_append_us_per_record"]),
        m(&doc["feed_encode_us_per_record"]),
        match doc["feed_ratio"].as_f64() {
            Some(r) => format!("{r:.4}"),
            None => "missing".to_string(),
        },
    );
    for v in doc["variations"].as_array().into_iter().flatten() {
        let _ = writeln!(
            out,
            "variation {:<18} enc cpu {:>8.3} us/record  bytes {} ({:+.2} % vs original)",
            v["variation"].as_str().unwrap_or(""),
            m(&v["encode_thread_cpu_us_per_record"]),
            v["bytes"],
            v["bytes_vs_original_pct"].as_f64().unwrap_or(f64::NAN),
        );
    }
    let sections = &doc["encode_sections"];
    if sections["available"].as_bool() == Some(true) {
        let _ = writeln!(
            out,
            "encode sections (wall, {:.3} us/record):",
            sections["encode_wall_us_per_record"]
                .as_f64()
                .unwrap_or(f64::NAN)
        );
        for r in sections["rows"].as_array().into_iter().flatten() {
            let _ = writeln!(
                out,
                "  {:<36} {:>8.3} us/record {:>6.1} %",
                r["section"].as_str().unwrap_or(""),
                r["us_per_record"].as_f64().unwrap_or(f64::NAN),
                r["share_pct"].as_f64().unwrap_or(f64::NAN),
            );
        }
    }
    let t = &doc["threads_arm"];
    if !t.is_null() {
        let _ = writeln!(
            out,
            "threads {}: {} records, {:.0} records/wall s, {:.3} us/record encode cpu, {}/{} parts identical",
            t["threads"],
            t["records"],
            t["records_per_wall_s"].as_f64().unwrap_or(f64::NAN),
            t["encode_thread_cpu_us_per_record"]
                .as_f64()
                .unwrap_or(f64::NAN),
            t["parts_byte_identical"],
            t["parts"],
        );
    }
    for f in doc["failures"].as_array().into_iter().flatten() {
        let _ = writeln!(out, "FAIL {}", f.as_str().unwrap_or(""));
    }
    eprint!("{out}");
}

// ---------------------------------------------------------------------------
// Inputs.

fn read_parts_dir(dir: &Path) -> Result<Vec<(String, Vec<u8>)>, String> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "rseg"))
        .collect();
    paths.sort();
    if paths.is_empty() {
        return Err(format!("{}: no .rseg files", dir.display()));
    }
    paths
        .into_iter()
        .map(|p| {
            std::fs::read(&p)
                .map(|b| (p.display().to_string(), b))
                .map_err(|e| format!("{}: {e}", p.display()))
        })
        .collect()
}

const TENANT: &str = "rlog-writer-path-ab";
const SHARD: u32 = 0;
const HOUR: u32 = 495_000;
const NS_PER_HOUR: i64 = 3_600_000_000_000;
const OBJECT_SPAN_NS: i64 = 700_000_000;

/// Shape of the synthetic bucket `--fixture` compacts.
#[derive(Clone, Copy, Debug)]
struct FixtureShape {
    inputs: usize,
    records: usize,
    part_memory_target_bytes: u64,
}

fn fixture_records(index: usize, records: usize) -> Vec<LogRecord> {
    const WORDS: [&str; 16] = [
        "request",
        "completed",
        "failed",
        "retrying",
        "upstream",
        "timeout",
        "cache",
        "miss",
        "user",
        "session",
        "query",
        "rows",
        "worker",
        "queue",
        "lease",
        "flushed",
    ];
    const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
    let mut rng = StdRng::seed_from_u64(0x3853 ^ index as u64);
    let streams: Vec<(ravel_types::logstream::LogStreamId, Vec<u8>)> = (0..40)
        .map(|s| {
            let res = vec![
                (
                    "app".to_string(),
                    AttrValue::Str(format!("app-{:02}", s / 8)),
                ),
                ("pod".to_string(), AttrValue::Str(format!("pod-{s:03}"))),
            ];
            (
                log_stream_id(&res, "", "", &[]),
                stream_attrs_bytes(&res, "", "", &[]),
            )
        })
        .collect();
    let start = i64::from(HOUR) * NS_PER_HOUR + index as i64 * OBJECT_SPAN_NS;
    let mut out: Vec<LogRecord> = (0..records)
        .map(|_| {
            let (id, blob) = &streams[rng.random_range(0..streams.len())];
            let ts = start + rng.random_range(0..OBJECT_SPAN_NS);
            let mut attrs = vec![(
                "method".to_string(),
                AttrValue::Str(METHODS[rng.random_range(0..METHODS.len())].to_string()),
            )];
            if rng.random::<f64>() < 0.7 {
                attrs.push((
                    "request_id".to_string(),
                    AttrValue::Str(format!("{:016x}", rng.random::<u64>())),
                ));
            }
            attrs.push((
                "status".to_string(),
                AttrValue::I64([200, 200, 201, 404, 500][rng.random_range(0..5)]),
            ));
            if rng.random::<f64>() < 0.5 {
                attrs.push((
                    "user".to_string(),
                    AttrValue::Str(format!("user-{}", rng.random_range(0..300))),
                ));
            }
            if rng.random::<f64>() < 0.3 {
                attrs.push((
                    "latency".to_string(),
                    AttrValue::F64(rng.random::<f64>() * 100.0),
                ));
            }
            let body = (0..rng.random_range(4..12))
                .map(|_| WORDS[rng.random_range(0..WORDS.len())])
                .collect::<Vec<_>>()
                .join(" ");
            LogRecord {
                stream_id: *id,
                stream_attrs: blob.clone(),
                ts_ns: ts,
                observed_ts_ns: ts + 1_000,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body,
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            }
        })
        .collect();
    out.sort_by_key(|r| (r.stream_id, r.ts_ns));
    out
}

/// Builds the synthetic L0 bucket, compacts it with `compact_bucket`, and
/// returns the published L1 parts, named by part index.
fn fixture_parts(shape: FixtureShape) -> Result<Vec<(String, Vec<u8>)>, String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("runtime: {e}"))?;
    rt.block_on(async move {
        let store = MemoryStore::new();
        let th = TenantId::new(TENANT).hash();
        let writer_id = Uuid::from_u128(0x3853);
        for index in 0..shape.inputs {
            let records = fixture_records(index, shape.records);
            let seq = index as u64 + 1;
            let min_ts = records.iter().map(|r| r.ts_ns).min().unwrap_or(0);
            let max_ts = records.iter().map(|r| r.ts_ns).max().unwrap_or(0);
            let streams = records
                .iter()
                .map(|r| r.stream_id)
                .collect::<HashSet<_>>()
                .len() as u64;
            let count = records.len() as u64;
            let mut w = RlogWriter::new(
                RlogConfig::default(),
                ObjectIdentity {
                    tenant_hash: th.0,
                    shard: SHARD,
                    writer_id: writer_id.into_bytes(),
                    writer_epoch: 1,
                    writer_seq: seq,
                },
            );
            for r in records {
                w.push(r).map_err(|e| format!("L0 push: {e}"))?;
            }
            let bytes = Bytes::from(w.finish().map_err(|e| format!("L0 finish: {e}"))?);
            let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();
            let data_key =
                keys::data_key(&th, Signal::Logs, SHARD, writer_id, 1, seq, &content_hash)
                    .map_err(|e| format!("data key: {e}"))?;
            let created = i64::from(HOUR) * NS_PER_HOUR + seq as i64 * OBJECT_SPAN_NS;
            let rec = record::build(NewCommitRecord {
                tenant_hash: th,
                signal: Signal::Logs,
                shard: SHARD,
                writer_id,
                writer_epoch: 1,
                writer_seq: seq,
                object_size: bytes.len() as u64,
                content_hash,
                sample_count: count,
                series_count: streams,
                min_event_ts_ns: min_ts,
                max_event_ts_ns: max_ts,
                min_ingest_ts_ns: created,
                max_ingest_ts_ns: created,
                segment_format_version: u32::from(footer::VERSION),
                created_unix_ns: created,
                ingest_hour_bucket: HOUR,
            })
            .map_err(|e| format!("commit record: {e}"))?;
            store
                .put(&data_key, bytes, PutOptions::default())
                .await
                .map_err(|e| format!("put L0: {e}"))?;
            let commit_key =
                keys::commit_key_for_record(&rec).map_err(|e| format!("commit key: {e}"))?;
            store
                .put(&commit_key, record::encode(&rec), PutOptions::default())
                .await
                .map_err(|e| format!("put commit: {e}"))?;
        }
        let bucket = Bucket::new(th, Signal::Logs, SHARD, HOUR);
        let clock = FixedClock::new((i64::from(HOUR) + 4) * NS_PER_HOUR);
        let config = CompactorConfig {
            rlog_l1_part_memory_target_bytes: Some(shape.part_memory_target_bytes),
            // Without a scratch directory the route can only refuse; keep it
            // off so the A/B's compaction records no refusal.
            rlog_scatter_route: false,
            ..CompactorConfig::default()
        };
        match compact_bucket(&store, &clock, &config, &bucket)
            .await
            .map_err(|e| format!("compact_bucket: {e}"))?
        {
            CompactionOutcome::Compacted { .. } => {}
            other => return Err(format!("compaction did not compact: {other:?}")),
        }
        let listing = ravel_maintain::read::list_bucket(&store, &bucket)
            .await
            .map_err(|e| format!("list bucket: {e}"))?;
        let rec_key = listing
            .compaction_record_keys
            .first()
            .ok_or_else(|| "no compaction record".to_string())?;
        let got = store
            .get(rec_key, GetRange::Full)
            .await
            .map_err(|e| format!("get record: {e}"))?;
        let crec = record::decode_compaction(got.data.as_ref())
            .map_err(|e| format!("decode compaction record: {e}"))?;
        let mut parts = Vec::new();
        for p in &crec.parts {
            let key = keys::reconstruct_l1_part_key(&crec, p).map_err(|e| format!("key: {e}"))?;
            let data = store
                .get(&key, GetRange::Full)
                .await
                .map_err(|e| format!("get part: {e}"))?
                .data;
            parts.push((format!("fixture-part-{}", p.part_index), data.to_vec()));
        }
        Ok(parts)
    })
}

// ---------------------------------------------------------------------------

/// Measures every part in order. Stops at the first part the row arm does not
/// reproduce, since every later figure would rest on wrong settings.
fn run(
    parts: Vec<(String, Vec<u8>)>,
    flags: &WriterFlags,
    repetitions: usize,
    steps: Steps<'_>,
) -> Result<(Vec<PartResult>, Vec<Mismatch>), String> {
    let mut results = Vec::with_capacity(parts.len());
    let mut mismatches = Vec::new();
    for (name, bytes) in parts {
        let (r, m) = measure_part(&name, bytes, flags, repetitions, steps)?;
        results.push(r);
        let stop = m.iter().any(|m| m.arm == Arm::Row);
        mismatches.extend(m);
        if stop {
            break;
        }
    }
    Ok((results, mismatches))
}

const PRODUCTION_STEPS: Steps<'static> = Steps {
    decode: &decode_part,
    gather: &gather_part,
    feed: &feed_part,
    feed_run_rows: 8,
    recover: &part_settings,
    encode: &encode,
    cpu: &thread_cpu_s,
};

/// Runs the thread-count arm over the measured parts, `results` being the
/// prefix of `parts` that `run` measured.
fn run_threads(
    parts: &[(String, Vec<u8>)],
    results: &[PartResult],
    threads: usize,
) -> Result<ThreadsResult, String> {
    let work: Vec<(&str, &[u8], &PartSettings)> = parts
        .iter()
        .zip(results)
        .map(|((name, bytes), r)| (name.as_str(), bytes.as_slice(), &r.part_settings))
        .collect();
    threads_arm(&work, threads)
}

/// Why the run stopped at `part`, naming the capped-field retry when it ran,
/// since a retry that indexes a field the original did not leaves POSTINGS
/// different.
fn row_stop_message(part: &PartResult) -> String {
    if part.capped_retry.is_empty() {
        format!(
            "part {} did not reproduce under the row arm: the recovered writer settings are wrong (zstd level, page choice or targets?)",
            part.name
        )
    } else {
        format!(
            "part {} did not reproduce under the row arm after the POSTINGS capped-field retry indexed {:?}: one of those fields may not be indexed in the original, or the zstd level, page choice or targets are wrong",
            part.name, part.capped_retry
        )
    }
}

fn validate_feed_run_rows(n: usize) -> Result<(), String> {
    if n == 0 {
        Err("--feed-run-rows must be at least 1".into())
    } else {
        Ok(())
    }
}

fn main() {
    let args = Args::parse();
    if args.repetitions == 0 || args.threads == 0 {
        eprintln!("--repetitions and --threads must be at least 1");
        std::process::exit(2);
    }
    if let Err(e) = validate_feed_run_rows(args.feed_run_rows) {
        eprintln!("{e}");
        std::process::exit(2);
    }
    let flags = WriterFlags::from_args(&args);
    let (parts, input) = match (&args.parts_dir, args.fixture) {
        (Some(dir), false) => (
            read_parts_dir(dir),
            json!({"mode": "parts-dir", "dir": dir.display().to_string()}),
        ),
        (None, true) => (
            fixture_parts(FixtureShape {
                inputs: args.fixture_inputs,
                records: args.fixture_records,
                part_memory_target_bytes: args.fixture_part_memory_target_bytes,
            }),
            json!({
                "mode": "fixture",
                "inputs": args.fixture_inputs,
                "records_per_input": args.fixture_records,
                "part_memory_target_bytes": args.fixture_part_memory_target_bytes,
            }),
        ),
        _ => {
            eprintln!("give exactly one of --parts-dir DIR or --fixture");
            std::process::exit(2);
        }
    };
    let parts = parts.unwrap_or_else(|e| {
        eprintln!("input: {e}");
        std::process::exit(2);
    });
    let totals = input_totals(&parts).unwrap_or_else(|e| {
        eprintln!("input: {e}");
        std::process::exit(2);
    });
    let steps = Steps {
        feed_run_rows: args.feed_run_rows,
        ..PRODUCTION_STEPS
    };
    let (results, mismatches) =
        run(parts.clone(), &flags, args.repetitions, steps).unwrap_or_else(|e| {
            eprintln!("measure: {e}");
            std::process::exit(1);
        });
    let threads = run_threads(&parts, &results, args.threads).unwrap_or_else(|e| {
        eprintln!("threads arm: {e}");
        std::process::exit(1);
    });
    let (doc, failures) = report(
        &results,
        &mismatches,
        totals,
        input,
        &flags,
        args.repetitions,
        Some(&threads),
        args.feed_run_rows,
    );
    println!(
        "{}",
        serde_json::to_string_pretty(&doc).expect("serialize report")
    );
    print_table(&doc);
    if let Some(r) = results
        .iter()
        .find(|r| r.samples[Arm::Row.index()].len() < args.repetitions)
    {
        eprintln!("{}", row_stop_message(r));
    }
    let mut band_failed = false;
    if let Some(band) = args.expect_feed_ratio
        && let Err(e) = check_feed_ratio(&doc, band)
    {
        eprintln!("FAIL {e}");
        band_failed = true;
    }
    if !failures.is_empty() || band_failed {
        std::process::exit(1);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use std::cell::Cell;

    /// Drops the encode-sections unattributed-share failure, which compares
    /// wall-clock times and a loaded runner can trip on its own (#5123), for
    /// tests that pin something other than that timing claim.
    fn without_wall_share(failures: Vec<String>) -> Vec<String> {
        failures
            .into_iter()
            .filter(|f| !f.contains("of the measured encode unattributed"))
            .collect()
    }

    fn flags() -> WriterFlags {
        WriterFlags {
            zstd_level: ravel_maintain::config::DEFAULT_RLOG_ZSTD_LEVEL,
            page_choice: PageChoice::Estimated,
            group_target_blocks: RlogConfig::default().group_target_blocks,
            block_target_records: RlogConfig::default().block_target_records,
        }
    }

    fn small_fixture() -> Vec<(String, Vec<u8>)> {
        let parts = fixture_parts(FixtureShape {
            inputs: 6,
            records: 1_500,
            part_memory_target_bytes: 1 << 20,
        })
        .expect("fixture parts");
        assert!(parts.len() >= 2, "fixture closed {} parts", parts.len());
        parts
    }

    fn measure(parts: Vec<(String, Vec<u8>)>) -> (Vec<PartResult>, Vec<Mismatch>) {
        run(parts, &flags(), 1, PRODUCTION_STEPS).expect("run")
    }

    #[test]
    fn row_arm_reproduces_published_parts_exactly() {
        let parts = small_fixture();
        let n = parts.len();
        let (results, mismatches) = measure(parts);
        assert_eq!(results.len(), n);
        let row: Vec<&Mismatch> = mismatches.iter().filter(|m| m.arm == Arm::Row).collect();
        assert!(row.is_empty(), "row arm mismatches: {row:?}");
        assert!(
            results
                .iter()
                .all(|r| r.samples[Arm::Row.index()].len() == 1)
        );
    }

    #[test]
    fn columnar_arms_reproduce_published_parts_exactly() {
        let (results, mismatches) = measure(small_fixture());
        assert!(mismatches.is_empty(), "mismatches: {mismatches:?}");
        for arm in [Arm::Columnar, Arm::ColumnarDict, Arm::Gather] {
            assert!(results.iter().all(|r| r.samples[arm.index()].len() == 1));
        }
    }

    #[test]
    fn feed_arm_reproduces_published_parts_exactly() {
        let parts = small_fixture();
        let n = parts.len();
        let expected: u64 = input_totals(&parts).expect("totals").footer_records;
        for run_rows in [1, 8, 8192] {
            let steps = Steps {
                feed_run_rows: run_rows,
                ..PRODUCTION_STEPS
            };
            let (results, mismatches) = run(parts.clone(), &flags(), 1, steps).expect("run");
            assert_eq!(results.len(), n, "run rows {run_rows}");
            let feed: Vec<&Mismatch> = mismatches.iter().filter(|m| m.arm == Arm::Feed).collect();
            assert!(feed.is_empty(), "run rows {run_rows}: {feed:?}");
            assert!(
                results
                    .iter()
                    .all(|r| r.samples[Arm::Feed.index()].len() == 1),
                "run rows {run_rows}"
            );
            let fed: u64 = results.iter().map(|r| r.fed_records).sum();
            assert_eq!(fed, expected, "run rows {run_rows}");
            for r in &results {
                assert_eq!(r.fed_records, r.footer_records, "run rows {run_rows}");
            }
        }
    }

    /// The emit batch is handed over at 8192 rows: a part past that size
    /// yields a full batch and a partial last one.
    #[test]
    fn feed_emit_batches_split_at_8192_rows() {
        let part = fixture_parts(FixtureShape {
            inputs: 6,
            records: 1_500,
            part_memory_target_bytes: 1 << 30,
        })
        .expect("fixture parts");
        let (_, bytes) = part.first().expect("one part");
        let records = footer::open(bytes).expect("footer").record_count as usize;
        assert!(records > FEED_EMIT_ROWS, "part holds {records} rows");
        let batches = feed_part(bytes, 8).expect("feed");
        let sizes: Vec<usize> = batches.iter().map(|b| b.num_rows).collect();
        assert_eq!(sizes.iter().sum::<usize>(), records);
        assert!(
            sizes[..sizes.len() - 1]
                .iter()
                .all(|&n| n >= FEED_EMIT_ROWS)
        );
        assert!(sizes.len() >= 2, "{sizes:?}");
    }

    #[test]
    fn feed_ratio_band_refuses_a_missing_duplicated_or_outside_figure() {
        let band = (0.74, 0.88);
        let missing = json!({"parts": 1});
        assert!(
            check_feed_ratio(&missing, band)
                .expect_err("missing")
                .contains("missing")
        );
        let null = json!({"feed_ratio": null});
        assert!(check_feed_ratio(&null, band).is_err());
        let duplicated = json!({"feed_ratio": 0.8, "nested": {"feed_ratio": 0.8}});
        assert!(
            check_feed_ratio(&duplicated, band)
                .expect_err("duplicated")
                .contains("2 times")
        );
        for outside in [0.73, 0.89] {
            let doc = json!({ "feed_ratio": outside });
            assert!(
                check_feed_ratio(&doc, band)
                    .expect_err("outside")
                    .contains("outside")
            );
        }
        for inside in [0.74, 0.8, 0.88] {
            let doc = json!({ "feed_ratio": inside });
            assert_eq!(check_feed_ratio(&doc, band), Ok(inside));
        }
        // The real document carries the figure exactly once.
        let parts = small_fixture();
        let totals = input_totals(&parts).expect("totals");
        let (results, mismatches) = measure(parts);
        let (doc, _) = report(
            &results,
            &mismatches,
            totals,
            Value::Null,
            &flags(),
            1,
            None,
            8,
        );
        let r = check_feed_ratio(&doc, (0.0, f64::MAX)).expect("present once");
        assert!(r > 0.0);
        assert!(check_feed_ratio(&doc, (r + 1.0, r + 2.0)).is_err());
        assert_eq!(parse_band("0.74,0.88"), Ok((0.74, 0.88)));
        assert!(parse_band("0.9,0.1").is_err());
        assert!(parse_band("0.9").is_err());
    }

    #[test]
    fn feed_run_rows_zero_is_refused() {
        assert!(validate_feed_run_rows(0).is_err());
        assert!(validate_feed_run_rows(1).is_ok());
        let part = small_fixture().remove(0).1;
        assert!(feed_part(&part, 0).is_err());
    }

    /// A 3,000-record part written with every setting the footer and
    /// sections carry set away from its default, POSTINGS included.
    fn non_default_part() -> Vec<u8> {
        let records = fixture_records(0, 3_000);
        let f = flags();
        let descriptor = SortDescriptor {
            bucket_width: ravel_logseg::SortBucketWidth::OneHour,
            key_columns: vec![ravel_logseg::SortKeyColumn {
                name: "method".into(),
                ty: ravel_logseg::SortKeyType::Str,
            }],
        };
        let mut w = RlogWriter::new(
            f.rlog_config(),
            ObjectIdentity {
                tenant_hash: [7; 16],
                shard: 3,
                writer_id: [9; 16],
                writer_epoch: 0,
                writer_seq: 0,
            },
        )
        .with_indexed_fields(vec!["user".into(), "status".into()])
        .with_key_index_fields(vec![("request_id".into(), KeyType::Str)])
        .with_sort_descriptor(Some(descriptor), 4)
        .with_bloom_scope(BloomScope::Undeclared {
            declared: vec!["request_id".into()],
        });
        for r in records {
            w.push(r).expect("push");
        }
        w.finish_compacted(1, vec![5; 32], 2)
            .expect("finish_compacted")
    }

    /// A part written with every setting the footer and sections carry set
    /// away from its default reproduces under the row arm from recovered
    /// settings alone.
    #[test]
    fn recovered_settings_reproduce_a_non_default_part() {
        let f = flags();
        let original = non_default_part();
        let footer = footer::open(&original).expect("footer");
        let s = recover_settings(&original, &footer, &f, &[]).expect("recover");
        assert_eq!(
            s.key_index_fields,
            vec![("request_id".into(), KeyType::Str)]
        );
        assert_eq!(s.clustering_generation, 4);
        let (results, mismatches) = measure(vec![("synthetic".into(), original)]);
        assert!(mismatches.is_empty(), "mismatches: {mismatches:?}");
        assert_eq!(results[0].records, 3_000);
    }

    #[test]
    fn record_count_check_passes_on_a_complete_run() {
        let parts = small_fixture();
        let totals = input_totals(&parts).expect("totals");
        let (results, mismatches) = measure(parts);
        let (_, failures) = report(
            &results,
            &mismatches,
            totals,
            Value::Null,
            &flags(),
            1,
            None,
            8,
        );
        let failures = without_wall_share(failures);
        assert!(failures.is_empty(), "{failures:?}");
    }

    /// A zstd level the parts were not written with makes the row arm miss
    /// the first part, so the run stops there. Every arm's record count is
    /// then short of the input's footer sum, which only a comparison against
    /// the whole input can see.
    #[test]
    fn record_count_check_fails_when_the_run_stops_early() {
        let parts = small_fixture();
        let n = parts.len();
        let totals = input_totals(&parts).expect("totals");
        let wrong = WriterFlags {
            zstd_level: 19,
            ..flags()
        };
        let (results, mismatches) = run(parts, &wrong, 1, PRODUCTION_STEPS).expect("run");
        assert_eq!(results.len(), 1, "the run did not stop at the first part");
        assert!(mismatches.iter().any(|m| m.arm == Arm::Row));
        let first = results[0].footer_records;
        assert!(first < totals.footer_records);
        let (_, failures) = report(
            &results,
            &mismatches,
            totals,
            Value::Null,
            &wrong,
            1,
            None,
            8,
        );
        for arm in ARMS {
            let want = format!(
                "arm {}: processed {first} records, the input parts' footers sum to {}",
                arm.name(),
                totals.footer_records
            );
            assert!(failures.contains(&want), "missing {want:?} in {failures:?}");
        }
        let want = format!("measured 1 of the {n} input parts");
        assert!(failures.contains(&want), "missing {want:?} in {failures:?}");
    }

    /// A part indexed on one capped field whose records carry a second,
    /// unindexed, high-cardinality attribute: the capped-field retry indexes
    /// both, the row arm misses, and the stop message names the retry.
    #[test]
    fn capped_retry_is_named_when_the_row_arm_misses() {
        let cap = RlogConfig::default().postings_max_distinct;
        let records: Vec<LogRecord> = fixture_records(0, cap + 500)
            .into_iter()
            .enumerate()
            .map(|(i, mut r)| {
                r.attrs
                    .push(("req".into(), AttrValue::Str(format!("r{i}"))));
                r.attrs
                    .push(("sess".into(), AttrValue::Str(format!("s{i}"))));
                r
            })
            .collect();
        let f = flags();
        let mut w = RlogWriter::new(
            f.rlog_config(),
            ObjectIdentity {
                tenant_hash: [7; 16],
                shard: 0,
                writer_id: [9; 16],
                writer_epoch: 0,
                writer_seq: 0,
            },
        )
        .with_indexed_fields(vec!["req".into()]);
        for r in records {
            w.push(r).expect("push");
        }
        let original = w.finish_compacted(1, vec![5; 32], 0).expect("finish");
        let (results, mismatches) = measure(vec![("capped".into(), original)]);
        assert!(
            mismatches.iter().any(|m| m.arm == Arm::Row),
            "{mismatches:?}"
        );
        assert_eq!(
            results[0].capped_retry,
            vec!["req".to_string(), "sess".to_string()]
        );
        let msg = row_stop_message(&results[0]);
        assert!(
            msg.contains("capped-field retry") && msg.contains("\"sess\""),
            "{msg}"
        );
    }

    #[test]
    fn same_length_byte_change_is_a_mismatch_named_by_section() {
        let (_, bytes) = small_fixture().remove(0);
        let footer = footer::open(&bytes).expect("footer");
        let blocks = footer.section(kind::BLOCKS).expect("BLOCKS");
        let mut changed = bytes.clone();
        let at = (blocks.offset + blocks.len / 2) as usize;
        changed[at] ^= 0xFF;
        assert_eq!(changed.len(), bytes.len());
        assert_eq!(first_difference(&bytes, &bytes), None);
        assert_eq!(
            first_difference(&bytes, &changed).as_deref(),
            Some("BLOCKS")
        );
    }

    thread_local! {
        static VIRTUAL_S: Cell<f64> = const { Cell::new(0.0) };
    }

    /// Each read advances the virtual clock by one microsecond.
    fn virtual_cpu() -> f64 {
        VIRTUAL_S.with(|v| {
            let now = v.get() + 1e-6;
            v.set(now);
            now
        })
    }

    const DECODE_COST_S: f64 = 1_000.0;

    const SETTINGS_COST_S: f64 = 100_000.0;

    fn costly_decode(name: &str, bytes: Vec<u8>) -> Result<DecodedPart, String> {
        let part = decode_part(name, bytes)?;
        VIRTUAL_S.with(|v| v.set(v.get() + DECODE_COST_S));
        Ok(part)
    }

    fn costly_settings(part: &DecodedPart, f: &WriterFlags) -> Result<RecoveredSettings, String> {
        let s = part_settings(part, f)?;
        VIRTUAL_S.with(|v| v.set(v.get() + SETTINGS_COST_S));
        Ok(s)
    }

    /// The settings recovery, which runs a probe row encode when the part
    /// has POSTINGS, is timed in its own window and not in the decode figure.
    #[test]
    fn decode_figure_excludes_settings_recovery() {
        let bytes = non_default_part();
        assert!(
            footer::open(&bytes)
                .expect("footer")
                .section(kind::POSTINGS)
                .is_some()
        );
        let steps = Steps {
            decode: &costly_decode,
            gather: &gather_part,
            feed: &feed_part,
            feed_run_rows: 8,
            recover: &costly_settings,
            encode: &encode,
            cpu: &virtual_cpu,
        };
        let (r, mismatches) = measure_part("p", bytes, &flags(), 1, steps).expect("measure");
        assert!(mismatches.is_empty(), "{mismatches:?}");
        assert!(
            r.decode_cpu_s >= DECODE_COST_S && r.decode_cpu_s < SETTINGS_COST_S,
            "decode {}",
            r.decode_cpu_s
        );
        assert!(
            r.settings_cpu_s >= SETTINGS_COST_S && r.settings_cpu_s < SETTINGS_COST_S + 1.0,
            "settings {}",
            r.settings_cpu_s
        );
    }

    #[test]
    fn encode_figure_excludes_decode() {
        let (_, bytes) = small_fixture().remove(0);
        let steps = Steps {
            decode: &costly_decode,
            gather: &gather_part,
            feed: &feed_part,
            feed_run_rows: 8,
            recover: &part_settings,
            encode: &encode,
            cpu: &virtual_cpu,
        };
        let (r, mismatches) = measure_part("p", bytes, &flags(), 3, steps).expect("measure");
        assert!(mismatches.is_empty(), "{mismatches:?}");
        assert!(r.decode_cpu_s >= DECODE_COST_S, "decode {}", r.decode_cpu_s);
        for arm in ARMS {
            assert_eq!(r.samples[arm.index()].len(), 3);
            for s in &r.samples[arm.index()] {
                assert!(
                    s.encode_cpu_s > 0.0 && s.encode_cpu_s < 1.0,
                    "arm {} encode {} includes the decode",
                    arm.name(),
                    s.encode_cpu_s
                );
                assert!(s.build_cpu_s < 1.0);
            }
        }
    }

    /// The gather decode builds batches with no `LogRecord`, covers every
    /// row of every part, and `push_columnar` of those batches reproduces the
    /// part byte for byte.
    #[test]
    fn gather_arm_reproduces_the_original_bytes() {
        let parts = small_fixture();
        for (name, bytes) in &parts {
            let footer = footer::open(bytes).expect("footer");
            let batches = gather_part(bytes).expect("gather");
            let read_cfg = RlogConfig::default();
            let reader = RlogReader::new(bytes, &read_cfg).expect("open");
            let blocks = reader.directories().page_dir().block_count();
            assert_eq!(batches.len() as u64, blocks, "{name}: one batch per block");
            let rows: u64 = batches.iter().map(|b| b.num_rows as u64).sum();
            assert_eq!(rows, footer.record_count, "{name}");
            let settings = recover_settings(bytes, &footer, &flags(), &[]).expect("recover");
            let out = encode(&settings, Input::Batches(batches)).expect("encode");
            assert_eq!(first_difference(bytes, &out), None, "{name}");
        }
        let (results, mismatches) = measure(parts);
        assert!(
            !mismatches.iter().any(|m| m.arm == Arm::Gather),
            "{mismatches:?}"
        );
        for r in &results {
            assert_eq!(r.samples[Arm::Gather.index()].len(), 1);
            assert_eq!(r.gathered_records, r.footer_records);
        }
    }

    const GATHER_COST_S: f64 = 10_000.0;

    const ENCODE_COST_S: f64 = 1_000_000.0;

    fn costly_gather(bytes: &[u8]) -> Result<Vec<ColumnarLogBatch>, String> {
        let batches = gather_part(bytes)?;
        VIRTUAL_S.with(|v| v.set(v.get() + GATHER_COST_S));
        Ok(batches)
    }

    fn costly_encode(settings: &PartSettings, input: Input) -> Result<Vec<u8>, String> {
        let out = encode(settings, input)?;
        VIRTUAL_S.with(|v| v.set(v.get() + ENCODE_COST_S));
        Ok(out)
    }

    /// The gather decode figure holds the block decode and gather alone: not
    /// the encode of the gathered batches, nor the `rebuild_record` decode.
    #[test]
    fn gather_decode_figure_excludes_the_encode() {
        let (_, bytes) = small_fixture().remove(0);
        let steps = Steps {
            decode: &costly_decode,
            gather: &costly_gather,
            feed: &feed_part,
            feed_run_rows: 8,
            recover: &part_settings,
            encode: &costly_encode,
            cpu: &virtual_cpu,
        };
        let (r, mismatches) = measure_part("p", bytes, &flags(), 1, steps).expect("measure");
        assert!(mismatches.is_empty(), "{mismatches:?}");
        assert!(
            r.decode_gather_cpu_s >= GATHER_COST_S && r.decode_gather_cpu_s < GATHER_COST_S + 1.0,
            "gather decode {}",
            r.decode_gather_cpu_s
        );
        assert!(
            r.decode_cpu_s >= DECODE_COST_S && r.decode_cpu_s < DECODE_COST_S + 1.0,
            "rebuild decode {}",
            r.decode_cpu_s
        );
        let gather = &r.samples[Arm::Gather.index()][0];
        assert!(
            gather.encode_cpu_s >= ENCODE_COST_S && gather.build_cpu_s == 0.0,
            "{gather:?}"
        );
    }

    /// Every variation runs on every part; zstd level 1 changes the bytes.
    #[test]
    fn variation_arms_run_and_zstd1_changes_the_bytes() {
        let (results, mismatches) = measure(small_fixture());
        assert!(mismatches.is_empty(), "{mismatches:?}");
        for r in &results {
            for v in VARIATIONS {
                let s = &r.variations[v.index()];
                assert_eq!(s.len(), 1, "{} {}", r.name, v.name());
                assert!(s[0].bytes > 0 && s[0].encode_cpu_s > 0.0);
            }
            assert_ne!(
                r.variations[Variation::Zstd1.index()][0].bytes,
                r.bytes,
                "{}",
                r.name
            );
            assert_ne!(
                r.variations[Variation::NoTokenBlooms.index()][0].bytes,
                r.bytes,
                "{}",
                r.name
            );
        }
    }

    /// `parts_with_settings_unlike_the_part` counts only the parts where the
    /// variation changes the part's settings: none for `zstd1` when the parts
    /// are taken as level 1, and none for `no_token_blooms` on a part without
    /// token blooms.
    #[test]
    fn variation_count_skips_parts_the_variation_leaves_unchanged() {
        let parts = small_fixture();
        let n = parts.len();
        let count = |results: &[PartResult], v: Variation| {
            variations_report(results)[v.index()]["parts_with_settings_unlike_the_part"]
                .as_u64()
                .expect("count")
        };
        let (results, _) = measure(parts.clone());
        assert_ne!(flags().zstd_level, 1);
        assert_eq!(count(&results, Variation::Zstd1), n as u64);
        assert_eq!(count(&results, Variation::NoTokenBlooms), n as u64);
        let level1 = WriterFlags {
            zstd_level: 1,
            ..flags()
        };
        let (results, _) = run(parts, &level1, 1, PRODUCTION_STEPS).expect("run");
        assert!(!results.is_empty());
        assert_eq!(count(&results, Variation::Zstd1), 0);
        assert_eq!(
            count(&results, Variation::NoTokenBlooms),
            results.len() as u64
        );
        let mut no_blooms = results[0].part_settings.clone();
        no_blooms.token_blooms = false;
        assert!(!Variation::NoTokenBlooms.differs(&no_blooms, &no_blooms));
        assert!(Variation::NoTokenBlooms.differs(&results[0].part_settings, &no_blooms));
    }

    /// A page zstd replay longer than the page sections it is taken from
    /// leaves the page row negative, and the report fails it.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn negative_section_row_fails_the_report() {
        // This test pins the negative-row failure only (#5123).
        let (mut results, mismatches) = measure(small_fixture());
        assert!(mismatches.is_empty(), "{mismatches:?}");
        let (_, failures) = encode_sections_report(&results);
        let failures = without_wall_share(failures);
        assert!(failures.is_empty(), "{failures:?}");
        results[0].sections[0].replay_dict_s += 1e3;
        let (doc, failures) = encode_sections_report(&results);
        let failures = without_wall_share(failures);
        assert_eq!(failures.len(), 1, "{failures:?} {doc}");
        assert!(
            failures[0].contains("page_encoding_and_page_choice"),
            "{failures:?}"
        );
    }

    /// On a part where the capped-field retry ran, `postings_original`
    /// indexes fewer fields than the columnar arm.
    #[test]
    fn postings_original_drops_the_capped_retry_fields() {
        let part = non_default_part();
        let footer = footer::open(&part).expect("footer");
        let retried =
            recover_settings(&part, &footer, &flags(), &["request_id".into()]).expect("recover");
        let uncapped = recover_settings(&part, &footer, &flags(), &[]).expect("recover");
        let v = Variation::PostingsOriginal.settings(&retried, &uncapped);
        assert!(retried.indexed_fields.contains(&"request_id".to_string()));
        assert!(!v.indexed_fields.contains(&"request_id".to_string()));
        assert_eq!(v.indexed_fields, uncapped.indexed_fields);
    }

    /// The thread-count arm encodes every record of every part exactly once,
    /// reproducing each part, and the report fails a short count.
    #[test]
    fn threads_arm_processes_every_record_once() {
        let parts = small_fixture();
        let totals = input_totals(&parts).expect("totals");
        let (results, mismatches) = measure(parts.clone());
        assert!(mismatches.is_empty(), "{mismatches:?}");
        for threads in [1, 3] {
            let t = run_threads(&parts, &results, threads).expect("threads");
            assert_eq!(t.records, totals.footer_records, "threads {threads}");
            assert_eq!(t.parts, parts.len());
            assert_eq!(t.parts_byte_identical, parts.len());
            assert!(t.wall_s > 0.0 && t.encode_cpu_s > 0.0);
            let (_, failures) = report(
                &results,
                &mismatches,
                totals,
                Value::Null,
                &flags(),
                1,
                Some(&t),
                8,
            );
            let failures = without_wall_share(failures);
            assert!(failures.is_empty(), "{failures:?}");
        }
        let short = ThreadsResult {
            records: totals.footer_records - 1,
            ..run_threads(&parts, &results, 2).expect("threads")
        };
        let (_, failures) = threads_report(&short, totals.footer_records);
        assert_eq!(failures.len(), 1, "{failures:?}");
    }

    /// The breakdown rows sum to the measured encode within
    /// `MAX_UNATTRIBUTED_PCT`, no section is charged twice (the attributed
    /// sum never exceeds the encode), and every row is non-negative.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn section_shares_sum_to_the_encode() {
        // The unattributed share compares wall-clock times, which a loaded
        // runner can push over the bound on one measurement (#5123). A real
        // overrun fails every attempt; noise rarely spoils three in a row.
        const ATTEMPTS: usize = 3;
        let mut attempt = 0;
        let (results, doc) = loop {
            attempt += 1;
            let (results, mismatches) =
                run(small_fixture(), &flags(), 3, PRODUCTION_STEPS).expect("run");
            assert!(mismatches.is_empty(), "{mismatches:?}");
            let (doc, failures) = encode_sections_report(&results);
            let unattributed = doc["unattributed_pct"].as_f64().expect("unattributed");
            if failures.is_empty() && (0.0..=MAX_UNATTRIBUTED_PCT).contains(&unattributed) {
                break (results, doc);
            }
            assert!(
                attempt < ATTEMPTS,
                "after {ATTEMPTS} attempts: {failures:?}, unattributed {unattributed} % {doc}"
            );
        };
        let rows = doc["rows"].as_array().expect("rows");
        assert_eq!(rows.len(), 9);
        let total: f64 = rows
            .iter()
            .map(|r| r["share_pct"].as_f64().expect("share"))
            .sum();
        assert!((total - 100.0).abs() < 1e-6, "rows sum to {total} %");
        for r in rows {
            assert!(r["us_per_record"].as_f64().expect("us") >= 0.0, "{r}");
        }
        for r in &results {
            for s in &r.sections {
                assert!(s.identical, "{}", r.name);
                assert!(s.sections.bloom_ns > 0 && s.sections.page_encode_ns > 0);
            }
        }
    }
}
