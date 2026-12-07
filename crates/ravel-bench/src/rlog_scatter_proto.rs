//! A one-pass RLOG merge pipeline over a directory of L0 objects, timed by
//! stage (issue #4944, #3853 phase 4). Measurement only: nothing here is a
//! production path, and the merge in ravel-maintain does not call it.
//!
//! The pipeline is built from the public building blocks:
//!
//! - `census`: every L0 footer and STREAM_DIR, the canonical
//!   `(writer_id, writer_epoch, writer_seq)` input order, the global stream
//!   order and its cut into stream-ordinal ranges;
//! - `decode_gather`: each input's blocks decoded once and gathered
//!   ([`ravel_logseg::RowBlock::gather`]) into per-stream columnar fragments;
//! - `scatter_write`: every fragment pushed into an
//!   [`ExtentWriter`], which is then finished;
//! - `order_read`: each range read back and each stream put in merge order
//!   by [`ScatterOrderIter`] at a 1 ns quantum, the runs sliced and appended
//!   into ordered batches;
//! - `encode`: the ordered batches pushed into an [`RlogWriter`] with
//!   `push_columnar`, a part cut once the summed `heap_bytes` of its batches
//!   reaches the part target.
//!
//! Each stage is timed with the thread CPU clock and with wall time on every
//! thread that runs it, summed over threads.
//!
//! [`run`] checks that every stage saw the same rows, in total and per
//! stream, and, given a directory of L1 parts, compares each stream's row
//! sequence with the parts' by a per-row fingerprint ([`FINGERPRINT_FIELDS`]).

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Instant;

use ravel_logseg::footer::{self, LogFooter, SuffixOutcome, kind};
use ravel_logseg::key_index::{self, KeyType};
use ravel_logseg::postings::PostingsSection;
use ravel_logseg::record::canonical_value_bytes;
use ravel_logseg::rlog_bloom::RlogBloomSection;
use ravel_logseg::stream_dir::StreamDir;
use ravel_logseg::{
    AttrValue, BloomScope, ColumnSelection, ColumnarLogBatch, FieldType, LogStreamId,
    ObjectIdentity, PageChoice, Predicate, RlogConfig, RlogReader, RlogWriter, SortDescriptor,
    WriteVersion, decode_section, read_section,
};
use ravel_maintain::rlog_scatter_order::{
    ScatterOrderConfig, ScatterOrderIter, ScatterOrderStats, StreamFragment,
};
use ravel_maintain::rlog_scratch_extent::{
    ByteAllowance, ExtentConfig, ExtentCounters, ExtentReader, ExtentWriter, ScratchAllowance,
    ScratchFragment, StreamKey,
};
use serde_json::{Value, json};
use uuid::Uuid;

/// The part target the task names: the encoder cuts a part once the summed
/// `heap_bytes` of the batches pushed into it reaches this.
pub const DEFAULT_PART_TARGET_BYTES: u64 = 1_572_864_000;

/// The stages, in pipeline order. Each appears exactly once under `stages`
/// in the report.
pub const STAGES: [&str; 5] = [
    "census",
    "decode_gather",
    "scatter_write",
    "order_read",
    "encode",
];

/// The fields the per-row fingerprint covers. Stream identity is not in it:
/// rows are compared within a stream, and each stream's STREAM_DIR blob is
/// compared on its own.
pub const FINGERPRINT_FIELDS: [&str; 9] = [
    "ts_ns",
    "observed_ts_ns",
    "severity_num",
    "flags",
    "severity_text",
    "body",
    "trace_id (presence and bytes)",
    "span_id (presence and bytes)",
    "attributes: the multiset of (name, value type, canonical value bytes) over dynamic \
     columns and residual attributes",
];

/// What a run reads, where it writes, and its knobs.
#[derive(Clone, Debug)]
pub struct Options {
    /// Directory of L0 `.rseg` objects of one bucket.
    pub l0_dir: PathBuf,
    /// Directory the extent writer creates its subdirectory in.
    pub scratch_dir: PathBuf,
    /// Where encoded parts are written; `None` counts and drops them.
    pub out_dir: Option<PathBuf>,
    /// Directory of the L1 parts the real merge published from the same
    /// inputs, for writer settings and parity.
    pub l1_dir: Option<PathBuf>,
    /// Threads for `decode_gather` (per input) and `encode` (per part).
    pub threads: usize,
    /// Use only the first N inputs in canonical order.
    pub max_inputs: Option<usize>,
    /// The extent writer's scratch allowance.
    pub scratch_limit_bytes: u64,
    /// Estimated rows per stream-ordinal range.
    pub range_rows: u64,
    /// Most rows in one fragment.
    pub fragment_rows: usize,
    /// Rows per ordered batch handed to the encoder.
    pub batch_rows: usize,
    /// See [`DEFAULT_PART_TARGET_BYTES`].
    pub part_target_bytes: u64,
    /// [`ScatterOrderConfig::max_open_heads`].
    pub max_open_heads: usize,
    /// Keep every stream's emitted `(ts, input, row)` sequence in the
    /// report.
    pub record_emitted: bool,
    /// Faults a test injects.
    pub hooks: TestHooks,
}

impl Options {
    /// Options with the defaults the binary uses.
    pub fn new(l0_dir: PathBuf, scratch_dir: PathBuf) -> Self {
        Options {
            l0_dir,
            scratch_dir,
            out_dir: None,
            l1_dir: None,
            threads: 1,
            max_inputs: None,
            scratch_limit_bytes: u64::MAX,
            range_rows: 4_000_000,
            fragment_rows: 65_536,
            batch_rows: 65_536,
            part_target_bytes: DEFAULT_PART_TARGET_BYTES,
            max_open_heads: ravel_maintain::rlog_scatter_order::DEFAULT_MAX_OPEN_HEADS,
            record_emitted: false,
            hooks: TestHooks::default(),
        }
    }
}

/// Faults a test injects so it can show a check failing.
#[derive(Clone, Copy, Debug, Default)]
pub struct TestHooks {
    /// Drop the last row of the first fragment read back from range 0 (the
    /// whole fragment when it holds one row), as a truncated scratch read
    /// would.
    pub truncate_first_read_fragment: bool,
    /// On one thread, decode and push the inputs to scratch in reverse
    /// canonical order, so fragments arrive in an order that is not the
    /// canonical one.
    pub scatter_in_reverse_input_order: bool,
}

/// One input as the report names it, at its canonical ordinal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputIdentity {
    pub name: String,
    pub writer_id: Uuid,
    pub writer_epoch: u64,
    pub writer_seq: u64,
}

/// One emitted row: its timestamp, canonical input ordinal and row ordinal
/// in that input's stored order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EmittedRow {
    pub ts_ns: i64,
    pub input: u32,
    pub row: u64,
}

/// What [`run`] produced.
#[derive(Debug)]
pub struct RunReport {
    /// The JSON document the binary prints.
    pub doc: Value,
    /// Every failed check; empty on a clean run.
    pub failures: Vec<String>,
    /// The inputs by canonical ordinal.
    pub inputs: Vec<InputIdentity>,
    /// Each stream's emitted rows, when [`Options::record_emitted`] is set.
    pub emitted: BTreeMap<LogStreamId, Vec<EmittedRow>>,
}

/// The binary's exit status for a run: 0 clean, 1 a failed check, 2 a
/// refusal or an error.
pub fn exit_code(result: &Result<RunReport, String>) -> i32 {
    match result {
        Ok(r) if r.failures.is_empty() => 0,
        Ok(_) => 1,
        Err(_) => 2,
    }
}

// ---------------------------------------------------------------------------
// Timing.

/// Thread CPU and wall time spent in one stage, summed over the threads and
/// segments that ran it.
#[derive(Clone, Copy, Debug, Default)]
struct StageTime {
    cpu_ns: u64,
    wall_ns: u64,
}

impl StageTime {
    fn add(&mut self, other: StageTime) {
        self.cpu_ns += other.cpu_ns;
        self.wall_ns += other.wall_ns;
    }
}

fn thread_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    u64::try_from(t.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(t.tv_nsec).unwrap_or(0)
}

/// Runs `f` on this thread and adds its thread CPU and wall time to `acc`.
fn timed<T>(acc: &mut StageTime, f: impl FnOnce() -> T) -> T {
    let cpu = thread_cpu_ns();
    let wall = Instant::now();
    let out = f();
    acc.cpu_ns += thread_cpu_ns().saturating_sub(cpu);
    acc.wall_ns += u64::try_from(wall.elapsed().as_nanos()).unwrap_or(u64::MAX);
    out
}

// ---------------------------------------------------------------------------
// Census.

struct Input {
    path: PathBuf,
    name: String,
    footer: LogFooter,
    writer_id: Uuid,
}

struct Census {
    /// Inputs in canonical order.
    inputs: Vec<Input>,
    /// Every stream id in the selected inputs, by ordinal.
    streams: Vec<LogStreamId>,
    ordinal_of: HashMap<LogStreamId, u32>,
    ranges: Vec<Range<u32>>,
    /// Inputs whose file name parsed and agreed with the footer.
    names_checked: usize,
}

fn io_err(path: &Path, what: &str) -> impl FnOnce(std::io::Error) -> String {
    let p = path.display().to_string();
    let what = what.to_string();
    move |e| format!("{p}: {what}: {e}")
}

fn read_at(file: &mut File, offset: u64, len: u64, path: &Path) -> Result<Vec<u8>, String> {
    let len = usize::try_from(len).map_err(|_| format!("{}: range too long", path.display()))?;
    let mut buf = vec![0u8; len];
    file.seek(SeekFrom::Start(offset))
        .map_err(io_err(path, "seek"))?;
    file.read_exact(&mut buf).map_err(io_err(path, "read"))?;
    Ok(buf)
}

/// The footer of the object at `path`, from a suffix read.
fn read_footer(path: &Path) -> Result<(File, LogFooter), String> {
    const SUFFIX: u64 = 64 << 10;
    let mut file = File::open(path).map_err(io_err(path, "open"))?;
    let size = file.metadata().map_err(io_err(path, "stat"))?.len();
    let take = size.min(SUFFIX);
    let suffix = read_at(&mut file, size - take, take, path)?;
    let footer = match footer::open_from_suffix(&suffix, size)
        .map_err(|e| format!("{}: footer: {e}", path.display()))?
    {
        SuffixOutcome::Ready(f) => f,
        SuffixOutcome::NeedRange { offset, len } => {
            let tail = read_at(&mut file, offset, len, path)?;
            match footer::open_from_suffix(&tail, size)
                .map_err(|e| format!("{}: footer: {e}", path.display()))?
            {
                SuffixOutcome::Ready(f) => f,
                SuffixOutcome::NeedRange { .. } => {
                    return Err(format!("{}: footer range did not cover it", path.display()));
                }
            }
        }
    };
    Ok((file, footer))
}

/// `(writer_id, epoch, seq)` from an L0 key's basename,
/// `<writer_id>.<epoch>.<seq:020>.<hash16>.rseg`, when it has that shape.
fn parse_l0_name(name: &str) -> Option<(Uuid, u64, u64)> {
    let parts: Vec<&str> = name.split('.').collect();
    let [writer, epoch, seq, hash, "rseg"] = parts.as_slice() else {
        return None;
    };
    if hash.len() != 16 || seq.len() != 20 {
        return None;
    }
    Some((
        Uuid::parse_str(writer).ok()?,
        epoch.parse().ok()?,
        seq.parse().ok()?,
    ))
}

fn list_rseg(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(io_err(dir, "list"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "rseg"))
        .collect();
    paths.sort();
    if paths.is_empty() {
        return Err(format!("{}: no .rseg files", dir.display()));
    }
    Ok(paths)
}

fn census(opts: &Options) -> Result<Census, String> {
    let mut inputs = Vec::new();
    let mut names_checked = 0;
    for path in list_rseg(&opts.l0_dir)? {
        let (_, footer) = read_footer(&path)?;
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        if footer.level != 0 {
            return Err(format!(
                "{name}: level {} is not an L0 object",
                footer.level
            ));
        }
        if let Some(d) = &footer.sort_descriptor {
            return Err(format!(
                "{name}: carries a sort descriptor ({:?} buckets); this pipeline orders by \
                 (ts, input, row) at 1 ns and does not reproduce a clustered merge",
                d.bucket_width
            ));
        }
        let writer_id = Uuid::from_bytes(footer.writer_id);
        if let Some(parsed) = parse_l0_name(&name) {
            if parsed != (writer_id, footer.writer_epoch, footer.writer_seq) {
                return Err(format!(
                    "{name}: footer identity {writer_id}.{}.{} disagrees with the name",
                    footer.writer_epoch, footer.writer_seq
                ));
            }
            names_checked += 1;
        }
        inputs.push(Input {
            path,
            name,
            footer,
            writer_id,
        });
    }
    if let Some(first) = inputs.first() {
        let (th, shard) = (first.footer.tenant_hash, first.footer.shard);
        if let Some(other) = inputs
            .iter()
            .find(|i| i.footer.tenant_hash != th || i.footer.shard != shard)
        {
            return Err(format!(
                "{} and {} are from different tenants or shards",
                first.name, other.name
            ));
        }
    }
    // The canonical input order (`load_inputs` in ravel-maintain's read.rs
    // sorts commit records by the writer id's string form, then epoch, then
    // seq).
    inputs.sort_by_cached_key(|i| {
        (
            i.writer_id.to_string(),
            i.footer.writer_epoch,
            i.footer.writer_seq,
        )
    });
    if let Some(w) = inputs.windows(2).find(|w| {
        (
            w[0].writer_id,
            w[0].footer.writer_epoch,
            w[0].footer.writer_seq,
        ) == (
            w[1].writer_id,
            w[1].footer.writer_epoch,
            w[1].footer.writer_seq,
        )
    }) {
        return Err(format!(
            "{} and {} carry the same writer identity",
            w[0].name, w[1].name
        ));
    }
    if let Some(n) = opts.max_inputs {
        inputs.truncate(n);
    }
    if inputs.is_empty() {
        return Err("no inputs selected".into());
    }

    // STREAM_DIR has no per-stream row count, so a stream's rows in one
    // input are estimated from its share of the input's block spans.
    let mut est_rows: BTreeMap<LogStreamId, u64> = BTreeMap::new();
    let cfg = RlogConfig::default();
    for input in &inputs {
        let desc = input
            .footer
            .section(kind::STREAM_DIR)
            .ok_or_else(|| format!("{}: no STREAM_DIR", input.name))?;
        let mut file = File::open(&input.path).map_err(io_err(&input.path, "open"))?;
        let stored = read_at(&mut file, desc.offset, desc.len, &input.path)?;
        let raw = decode_section(&stored, desc, &cfg)
            .map_err(|e| format!("{}: STREAM_DIR: {e}", input.name))?;
        let dir = StreamDir::decode(&raw, input.footer.stream_count)
            .map_err(|e| format!("{}: STREAM_DIR: {e}", input.name))?;
        let spans: Vec<u64> = dir
            .entries()
            .iter()
            .map(|e| u64::from(e.last_blk.saturating_sub(e.first_blk)) + 1)
            .collect();
        let total_span: u64 = spans.iter().sum::<u64>().max(1);
        for (e, span) in dir.entries().iter().zip(spans) {
            let est =
                u128::from(input.footer.record_count) * u128::from(span) / u128::from(total_span);
            *est_rows.entry(e.stream_id).or_default() += u64::try_from(est).unwrap_or(u64::MAX);
        }
    }
    let streams: Vec<LogStreamId> = est_rows.keys().copied().collect();
    let n = u32::try_from(streams.len()).map_err(|_| "too many streams".to_string())?;
    let ordinal_of: HashMap<LogStreamId, u32> = streams
        .iter()
        .enumerate()
        .map(|(i, id)| (*id, i as u32))
        .collect();
    let mut ranges = Vec::new();
    let (mut start, mut acc) = (0u32, 0u64);
    for (i, est) in est_rows.values().enumerate() {
        acc = acc.saturating_add(*est);
        if acc >= opts.range_rows.max(1) {
            let end = i as u32 + 1;
            ranges.push(start..end);
            start = end;
            acc = 0;
        }
    }
    if start < n {
        ranges.push(start..n);
    }
    Ok(Census {
        inputs,
        streams,
        ordinal_of,
        ranges,
        names_checked,
    })
}

// ---------------------------------------------------------------------------
// decode_gather and scatter_write.

struct Fragment {
    stream: StreamKey,
    source_rows: Vec<u64>,
    batch: ColumnarLogBatch,
}

struct Gathered {
    input: u32,
    rows: u64,
    fragments: Vec<Fragment>,
}

/// Decodes input `ordinal` once and gathers its rows into per-stream
/// fragments of at most `fragment_rows` rows. A stream's rows in one input
/// are contiguous in stored order, so a fragment only grows across a block
/// boundary when the next block starts with the same stream.
fn decode_gather(
    input: &Input,
    ordinal: u32,
    ordinal_of: &HashMap<LogStreamId, u32>,
    fragment_rows: usize,
) -> Result<Gathered, String> {
    let name = &input.name;
    let bytes = std::fs::read(&input.path).map_err(io_err(&input.path, "read"))?;
    let cfg = RlogConfig::default();
    let reader = RlogReader::new(&bytes, &cfg).map_err(|e| format!("{name}: open: {e}"))?;
    let mut scan = reader
        .scan_blocks(&Predicate::And(vec![]), &[], &ColumnSelection::all())
        .map_err(|e| format!("{name}: scan: {e}"))?;
    let cap = fragment_rows.max(1);
    let mut fragments = Vec::new();
    let mut pending: Option<Fragment> = None;
    let mut next_row: u64 = 0;
    while let Some(block) = scan
        .next_row_block(&bytes)
        .map_err(|e| format!("{name}: block: {e}"))?
    {
        let n = block.len();
        if n == 0 {
            continue;
        }
        let batch = block
            .gather(0..n)
            .map_err(|e| format!("{name}: gather: {e}"))?;
        let mut start = 0;
        while start < n {
            let r = batch.stream_refs[start];
            let end = start
                + batch.stream_refs[start..]
                    .iter()
                    .take_while(|&&x| x == r)
                    .count();
            let id = *batch
                .stream_ids
                .get(r as usize)
                .ok_or_else(|| format!("{name}: stream ref {r} out of range"))?;
            let stream_ordinal = *ordinal_of
                .get(&id)
                .ok_or_else(|| format!("{name}: stream missing from STREAM_DIR census"))?;
            let stream = StreamKey {
                ordinal: stream_ordinal,
                id,
            };
            let mut s = start;
            while s < end {
                if pending.as_ref().is_some_and(|p| p.stream != stream) {
                    fragments.extend(pending.take());
                }
                let held = pending.as_ref().map_or(0, |p| p.batch.num_rows);
                let e = end.min(s + (cap - held));
                let piece = batch
                    .slice(s..e)
                    .map_err(|err| format!("{name}: slice: {err}"))?;
                let rows = (next_row + s as u64)..(next_row + e as u64);
                match pending.as_mut() {
                    Some(p) => {
                        p.batch
                            .append(&piece)
                            .map_err(|err| format!("{name}: append: {err}"))?;
                        p.source_rows.extend(rows);
                    }
                    None => {
                        pending = Some(Fragment {
                            stream,
                            source_rows: rows.collect(),
                            batch: piece,
                        });
                    }
                }
                if pending.as_ref().is_some_and(|p| p.batch.num_rows >= cap) {
                    fragments.extend(pending.take());
                }
                s = e;
            }
            start = end;
        }
        next_row += n as u64;
    }
    fragments.extend(pending.take());
    Ok(Gathered {
        input: ordinal,
        rows: next_row,
        fragments,
    })
}

/// Per-stream row counts at each checkpoint, indexed by stream ordinal.
struct Counts {
    gathered: Vec<u64>,
    written: Vec<u64>,
    read_back: Vec<u64>,
    encoded: Vec<u64>,
}

fn scatter_push(
    writer: &mut ExtentWriter,
    gathered: &Gathered,
    written: &mut [u64],
) -> Result<(), String> {
    for f in &gathered.fragments {
        writer
            .push(f.stream, gathered.input, &f.source_rows, &f.batch)
            .map_err(|e| format!("extent push: {e}"))?;
        written[f.stream.ordinal as usize] += f.batch.num_rows as u64;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// order_read and encode.

/// A fragment read back from scratch, as the order iterator sees it.
struct ReadFragment(ScratchFragment);

impl StreamFragment for ReadFragment {
    fn input_ordinal(&self) -> u32 {
        self.0.input_ordinal
    }
    fn len(&self) -> usize {
        self.0.batch.num_rows
    }
    fn ts(&self, index: usize) -> i64 {
        self.0.batch.ts_ns[index]
    }
    fn row_ordinal(&self, index: usize) -> u64 {
        self.0.source_rows[index]
    }
}

/// Everything `build_writer` in ravel-maintain's rlog.rs sets on the writer
/// of a published part, plus the compaction identity `finish_compacted`
/// stamps (the same recovery `rlog_writer_path_ab` does).
#[derive(Clone, Debug)]
struct PartSettings {
    cfg: RlogConfig,
    identity: ObjectIdentity,
    level: u32,
    input_set_hash: Vec<u8>,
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

    fn summary(&self) -> Value {
        json!({
            "zstd_level": self.cfg.zstd_level,
            "page_choice": format!("{:?}", self.cfg.page_choice),
            "group_target_blocks": self.cfg.group_target_blocks,
            "block_target_records": self.cfg.block_target_records,
            "write_version": self.write_version.number(),
            "indexed_fields": self.indexed_fields,
            "key_index_fields": self.key_index_fields.iter()
                .map(|(n, t)| format!("{n}:{t:?}")).collect::<Vec<_>>(),
            "bloom_scope": match (&self.bloom_scope, self.token_blooms) {
                (_, false) => "none".to_string(),
                (BloomScope::All, true) => "all".to_string(),
                (BloomScope::Undeclared { declared }, true) => {
                    format!("undeclared(-{})", declared.len())
                }
                (BloomScope::Text, true) => "text".to_string(),
            },
            "level": self.level,
        })
    }
}

/// Defaults: `RlogConfig::default()` and an `RlogWriter::new` writer, level
/// 1, the input set hash a blake3 over the inputs' identities.
fn default_settings(census: &Census) -> Result<PartSettings, String> {
    let first = census
        .inputs
        .first()
        .ok_or_else(|| "no inputs".to_string())?;
    let mut h = blake3::Hasher::new();
    for i in &census.inputs {
        h.update(i.writer_id.as_bytes());
        h.update(&i.footer.writer_epoch.to_le_bytes());
        h.update(&i.footer.writer_seq.to_le_bytes());
    }
    Ok(PartSettings {
        cfg: RlogConfig::default(),
        identity: ObjectIdentity {
            tenant_hash: first.footer.tenant_hash,
            shard: first.footer.shard,
            writer_id: [0; 16],
            writer_epoch: 0,
            writer_seq: 0,
        },
        level: 1,
        input_set_hash: h.finalize().as_bytes().to_vec(),
        write_version: WriteVersion::CURRENT,
        indexed_fields: Vec::new(),
        key_index_fields: Vec::new(),
        sort_descriptor: None,
        clustering_generation: 0,
        bloom_scope: BloomScope::All,
        token_blooms: true,
    })
}

fn section_bytes(bytes: &[u8], footer: &LogFooter, k: u32) -> Result<Option<Vec<u8>>, String> {
    match footer.section(k) {
        None => Ok(None),
        Some(desc) => read_section(bytes, desc, &RlogConfig::default())
            .map(Some)
            .map_err(|e| format!("section {k}: {e}")),
    }
}

/// The writer settings of L1 part `bytes`, as `rlog_writer_path_ab`
/// recovers them, without its retry for capped POSTINGS fields (that needs
/// rebuilt records). The zstd level, page choice, blocks per group and
/// records per block are not recorded in an object; they are taken as the
/// compactor sets them: `Estimated` pages (its `L1_PAGE_CHOICE`) and the
/// `DEFAULT_RLOG_ZSTD_LEVEL`, with `RlogConfig::default()` group and block
/// targets.
fn recover_settings(bytes: &[u8], footer: &LogFooter) -> Result<PartSettings, String> {
    let reader =
        RlogReader::new(bytes, &RlogConfig::default()).map_err(|e| format!("open: {e}"))?;
    let directories = reader.directories();
    let field_dir = directories.field_dir();
    let write_version = footer::trailer_version(bytes)
        .and_then(WriteVersion::new)
        .map_err(|e| format!("trailer version: {e}"))?;
    let bloom =
        section_bytes(bytes, footer, kind::BLOOM)?.ok_or_else(|| "no BLOOM section".to_string())?;
    let bloom = RlogBloomSection::parse(&bloom, field_dir).map_err(|e| format!("BLOOM: {e}"))?;
    let covered: std::collections::HashSet<u32> = bloom.covered().iter().copied().collect();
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
    let key_index_fields = key_index::key_index_fields(footer, |r| {
        bytes
            .get(r.start as usize..r.end as usize)
            .ok_or_else(|| ravel_logseg::LogSegError::Corrupted("KEY_IDX range".into()))
    })
    .map_err(|e| format!("KEY_IDX: {e}"))?;
    Ok(PartSettings {
        cfg: RlogConfig {
            zstd_level: ravel_maintain::config::DEFAULT_RLOG_ZSTD_LEVEL,
            page_choice: PageChoice::Estimated,
            ..RlogConfig::default()
        },
        identity: ObjectIdentity {
            tenant_hash: footer.tenant_hash,
            shard: footer.shard,
            writer_id: footer.writer_id,
            writer_epoch: footer.writer_epoch,
            writer_seq: footer.writer_seq,
        },
        level: footer.level,
        input_set_hash: footer.input_set_hash.clone(),
        write_version,
        indexed_fields,
        key_index_fields,
        sort_descriptor: footer.sort_descriptor.clone(),
        clustering_generation: footer.clustering_generation,
        bloom_scope,
        token_blooms,
    })
}

/// One finished part.
struct PartDone {
    bytes: u64,
    records: u64,
}

fn finish_part(
    settings: &PartSettings,
    writer: RlogWriter,
    part_index: u32,
    time: &mut StageTime,
    out_dir: Option<&Path>,
) -> Result<PartDone, String> {
    let bytes = timed(time, || {
        writer.finish_compacted(settings.level, settings.input_set_hash.clone(), part_index)
    })
    .map_err(|e| format!("encode part {part_index}: {e}"))?;
    let records = footer::open(&bytes)
        .map_err(|e| format!("encoded part {part_index}: {e}"))?
        .record_count;
    if let Some(dir) = out_dir {
        let path = dir.join(format!("part-{part_index:05}.rseg"));
        std::fs::write(&path, &bytes).map_err(io_err(&path, "write"))?;
    }
    Ok(PartDone {
        bytes: bytes.len() as u64,
        records,
    })
}

type PartJob = (u32, RlogWriter);

/// Pushes ordered batches into the current part's writer and cuts parts.
/// Finished inline with one thread, on workers otherwise.
struct Encoder<'a> {
    settings: &'a PartSettings,
    target: u64,
    out_dir: Option<&'a Path>,
    current: Option<RlogWriter>,
    estimate: u64,
    next_part: u32,
    time: StageTime,
    parts: Vec<PartDone>,
    jobs: Option<mpsc::SyncSender<PartJob>>,
}

impl Encoder<'_> {
    fn push(&mut self, batch: ColumnarLogBatch) -> Result<(), String> {
        let settings = self.settings;
        let w = self.current.get_or_insert_with(|| settings.writer());
        let heap = batch.heap_bytes() as u64;
        timed(&mut self.time, || w.push_columnar(batch))
            .map_err(|e| format!("push_columnar: {e}"))?;
        self.estimate += heap;
        if self.estimate >= self.target {
            self.cut()?;
        }
        Ok(())
    }

    fn cut(&mut self) -> Result<(), String> {
        let Some(w) = self.current.take() else {
            return Ok(());
        };
        let part = self.next_part;
        self.next_part += 1;
        self.estimate = 0;
        match &self.jobs {
            Some(tx) => tx
                .send((part, w))
                .map_err(|_| "encode workers stopped".to_string()),
            None => {
                let done = finish_part(self.settings, w, part, &mut self.time, self.out_dir)?;
                self.parts.push(done);
                Ok(())
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Fingerprints and parity.

fn put_bytes(h: &mut blake3::Hasher, b: &[u8]) {
    h.update(&(b.len() as u64).to_le_bytes());
    h.update(b);
}

fn attr_entry(name: &str, value: &AttrValue) -> Vec<u8> {
    let tag: u8 = match value {
        AttrValue::Str(_) => 0,
        AttrValue::I64(_) => 1,
        AttrValue::F64(_) => 2,
        AttrValue::Bool(_) => 3,
        AttrValue::Bytes(_) => 4,
        AttrValue::List(_) => 5,
        AttrValue::Map(_) => 6,
    };
    let canonical = canonical_value_bytes(value);
    let mut out = Vec::with_capacity(name.len() + canonical.len() + 17);
    out.extend_from_slice(&(name.len() as u64).to_le_bytes());
    out.extend_from_slice(name.as_bytes());
    out.push(tag);
    out.extend_from_slice(&(canonical.len() as u64).to_le_bytes());
    out.extend_from_slice(&canonical);
    out
}

/// One stream's rows in order: each row's fingerprint and timestamp.
#[derive(Default)]
struct StreamRows {
    blob: Vec<u8>,
    rows: Vec<(u128, i64)>,
}

/// Appends every row of `batch` to its stream's sequence in `out`.
fn fingerprint_batch(
    batch: &ColumnarLogBatch,
    out: &mut BTreeMap<LogStreamId, StreamRows>,
) -> Result<(), String> {
    let mut col_slots = vec![0usize; batch.dyn_columns.len()];
    let (mut trace_slot, mut span_slot) = (0usize, 0usize);
    for row in 0..batch.num_rows {
        let mut h = blake3::Hasher::new();
        h.update(&batch.ts_ns[row].to_le_bytes());
        h.update(&batch.observed_ts_ns[row].to_le_bytes());
        h.update(&[batch.severity_num[row]]);
        h.update(&batch.flags[row].to_le_bytes());
        put_bytes(&mut h, batch.severity_text.get(row));
        put_bytes(&mut h, batch.body.get(row));
        if batch.trace_id_validity.get(row) {
            h.update(&[1]);
            h.update(batch.trace_id_at(trace_slot));
            trace_slot += 1;
        } else {
            h.update(&[0]);
        }
        if batch.span_id_validity.get(row) {
            h.update(&[1]);
            h.update(batch.span_id_at(span_slot));
            span_slot += 1;
        } else {
            h.update(&[0]);
        }
        let mut attrs: Vec<Vec<u8>> = Vec::new();
        for (c, col) in batch.dyn_columns.iter().enumerate() {
            if col.validity.get(row) {
                let value = col
                    .cells
                    .value(col_slots[c])
                    .map_err(|e| format!("column {}: {e}", col.name))?;
                col_slots[c] += 1;
                attrs.push(attr_entry(&col.name, &value));
            }
        }
        for (name, value) in &batch.residual_attrs[row] {
            attrs.push(attr_entry(name, value));
        }
        attrs.sort_unstable();
        h.update(&(attrs.len() as u64).to_le_bytes());
        for a in &attrs {
            h.update(a);
        }
        let digest = h.finalize();
        let mut fp = [0u8; 16];
        fp.copy_from_slice(&digest.as_bytes()[..16]);
        let r = batch.stream_refs[row] as usize;
        let id = *batch
            .stream_ids
            .get(r)
            .ok_or_else(|| format!("stream ref {r} out of range"))?;
        let entry = out.entry(id).or_default();
        if entry.rows.is_empty() {
            entry.blob = batch.stream_attrs.get(r).cloned().unwrap_or_default();
        }
        entry.rows.push((u128::from_le_bytes(fp), batch.ts_ns[row]));
    }
    Ok(())
}

/// Decodes the L1 parts in `dir` in part order into per-stream sequences;
/// also returns the first part's bytes and footer, for writer settings.
fn read_l1(dir: &Path) -> Result<L1Parts, String> {
    let mut parts = Vec::new();
    for path in list_rseg(dir)? {
        let bytes = std::fs::read(&path).map_err(io_err(&path, "read"))?;
        let footer = footer::open(&bytes).map_err(|e| format!("{}: {e}", path.display()))?;
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        parts.push((footer.part_index, name, bytes, footer));
    }
    parts.sort_by_key(|p| p.0);
    if let Some(w) = parts.windows(2).find(|w| w[0].0 == w[1].0) {
        return Err(format!(
            "{} and {} share part index {}",
            w[0].1, w[1].1, w[0].0
        ));
    }
    let mut streams = BTreeMap::new();
    let cfg = RlogConfig::default();
    let mut records = 0;
    for (_, name, bytes, footer) in &parts {
        records += footer.record_count;
        let reader = RlogReader::new(bytes, &cfg).map_err(|e| format!("{name}: open: {e}"))?;
        let mut scan = reader
            .scan_blocks(&Predicate::And(vec![]), &[], &ColumnSelection::all())
            .map_err(|e| format!("{name}: scan: {e}"))?;
        while let Some(block) = scan
            .next_row_block(bytes)
            .map_err(|e| format!("{name}: block: {e}"))?
        {
            if block.is_empty() {
                continue;
            }
            let batch = block
                .gather(0..block.len())
                .map_err(|e| format!("{name}: gather: {e}"))?;
            fingerprint_batch(&batch, &mut streams).map_err(|e| format!("{name}: {e}"))?;
        }
    }
    let first = parts
        .into_iter()
        .next()
        .map(|(_, name, bytes, footer)| (name, bytes, footer));
    Ok(L1Parts {
        first,
        streams,
        records,
    })
}

struct L1Parts {
    first: Option<(String, Vec<u8>, LogFooter)>,
    streams: BTreeMap<LogStreamId, StreamRows>,
    records: u64,
}

fn hex_id(id: &LogStreamId) -> String {
    id.0.iter().fold(String::with_capacity(32), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// Compares the pipeline's per-stream sequences with the L1 parts'.
fn parity(
    emitted: &BTreeMap<LogStreamId, StreamRows>,
    l1: &BTreeMap<LogStreamId, StreamRows>,
) -> Value {
    let mut first: Option<Value> = None;
    let mut rows_compared = 0u64;
    let mut mismatched_streams = 0u64;
    let mut multiset_ok = true;
    let empty = StreamRows::default();
    let mut ids: Vec<&LogStreamId> = emitted.keys().chain(l1.keys()).collect();
    ids.sort();
    ids.dedup();
    for id in &ids {
        let a = emitted.get(id).unwrap_or(&empty);
        let b = l1.get(id).unwrap_or(&empty);
        rows_compared += a.rows.len().max(b.rows.len()) as u64;
        let pos = a.rows.iter().zip(&b.rows).position(|(x, y)| x != y);
        let differs = pos.is_some() || a.rows.len() != b.rows.len();
        let blob_differs = !a.rows.is_empty() && !b.rows.is_empty() && a.blob != b.blob;
        if differs || blob_differs {
            mismatched_streams += 1;
        }
        if differs {
            let mut sa = a.rows.clone();
            let mut sb = b.rows.clone();
            sa.sort_unstable();
            sb.sort_unstable();
            multiset_ok &= sa == sb;
        }
        if (differs || blob_differs) && first.is_none() {
            let at = pos.unwrap_or(a.rows.len().min(b.rows.len()));
            let side = |rows: &[(u128, i64)]| match rows.get(at) {
                Some((fp, ts)) => json!({"fingerprint": format!("{fp:032x}"), "ts_ns": ts}),
                None => Value::Null,
            };
            first = Some(json!({
                "stream": hex_id(id),
                "position": at,
                "stream_attrs_differ": blob_differs,
                "pipeline": side(&a.rows),
                "l1": side(&b.rows),
                "pipeline_rows": a.rows.len(),
                "l1_rows": b.rows.len(),
            }));
        }
    }
    json!({
        "ran": true,
        "fingerprint_fields": FINGERPRINT_FIELDS,
        "rows_compared": rows_compared,
        "streams_compared": ids.len(),
        "mismatched_streams": mismatched_streams,
        "sequence_match": mismatched_streams == 0,
        "multiset_match": multiset_ok,
        "first_mismatch": first,
    })
}

// ---------------------------------------------------------------------------
// The run.

/// Accumulated order iterator stats over every stream.
#[derive(Default)]
struct OrderTotals {
    rows_emitted: u64,
    fast_path_rows: u64,
    merge_path_rows: u64,
    runs: u64,
    max_overlap_depth: usize,
    max_peak_open_heads: usize,
    streams: u64,
}

impl OrderTotals {
    fn add(&mut self, s: &ScatterOrderStats) {
        self.rows_emitted += s.rows_emitted;
        self.fast_path_rows += s.fast_path_rows;
        self.merge_path_rows += s.merge_path_rows;
        self.runs += s.runs;
        self.max_overlap_depth = self.max_overlap_depth.max(s.overlap_depth);
        self.max_peak_open_heads = self.max_peak_open_heads.max(s.peak_open_heads);
        self.streams += 1;
    }
}

/// State phase 3 carries across ranges.
struct OrderState<'a> {
    opts: &'a Options,
    counts: &'a mut Counts,
    order_time: StageTime,
    totals: OrderTotals,
    emitted: BTreeMap<LogStreamId, Vec<EmittedRow>>,
    fingerprints: Option<BTreeMap<LogStreamId, StreamRows>>,
    read_fragments: u64,
}

impl OrderState<'_> {
    /// Orders one range's fragments stream by stream and hands the ordered
    /// batches to `enc`.
    fn order_range(
        &mut self,
        frags: Vec<ReadFragment>,
        enc: &mut Encoder<'_>,
    ) -> Result<(), String> {
        let mut i = 0;
        while i < frags.len() {
            let stream = frags[i].0.stream;
            let n = frags[i..]
                .iter()
                .take_while(|f| f.0.stream == stream)
                .count();
            if frags[i + n..].iter().any(|f| f.0.stream == stream) {
                return Err(format!(
                    "stream {} read back in two separate runs",
                    stream.ordinal
                ));
            }
            self.order_stream(stream, &frags[i..i + n], enc)?;
            i += n;
        }
        Ok(())
    }

    fn order_stream(
        &mut self,
        stream: StreamKey,
        frags: &[ReadFragment],
        enc: &mut Encoder<'_>,
    ) -> Result<(), String> {
        let config = ScatterOrderConfig {
            quantum_ns: 1,
            max_open_heads: self.opts.max_open_heads,
        };
        let mut t = StageTime::default();
        let mut iter = timed(&mut t, || ScatterOrderIter::new(frags, config))
            .map_err(|e| format!("stream {}: {e}", stream.ordinal))?;
        let batch_rows = self.opts.batch_rows.max(1);
        let mut done = false;
        while !done {
            let mut runs = Vec::new();
            let built = timed(&mut t, || -> Result<ColumnarLogBatch, String> {
                let mut out = ColumnarLogBatch::new();
                while out.num_rows < batch_rows {
                    let Some(run) = iter.next() else {
                        done = true;
                        break;
                    };
                    let run = run.map_err(|e| format!("stream {}: {e}", stream.ordinal))?;
                    let f = &frags[run.fragment].0;
                    if run.rows.start == 0 && run.rows.end == f.batch.num_rows && out.is_empty() {
                        out = f.batch.clone();
                    } else {
                        let piece = f
                            .batch
                            .slice(run.rows.clone())
                            .map_err(|e| format!("slice: {e}"))?;
                        out.append(&piece).map_err(|e| format!("append: {e}"))?;
                    }
                    runs.push(run);
                }
                Ok(out)
            })?;
            if self.opts.record_emitted {
                let rows = self.emitted.entry(stream.id).or_default();
                for run in &runs {
                    let f = &frags[run.fragment].0;
                    rows.extend(run.rows.clone().map(|r| EmittedRow {
                        ts_ns: f.batch.ts_ns[r],
                        input: f.input_ordinal,
                        row: f.source_rows[r],
                    }));
                }
            }
            if built.is_empty() {
                continue;
            }
            if built.stream_ids != [stream.id] {
                return Err(format!(
                    "stream {}: ordered batch holds other streams",
                    stream.ordinal
                ));
            }
            if let Some(fps) = self.fingerprints.as_mut() {
                fingerprint_batch(&built, fps)?;
            }
            self.counts.encoded[stream.ordinal as usize] += built.num_rows as u64;
            enc.push(built)?;
        }
        self.order_time.add(t);
        self.totals.add(&iter.stats());
        Ok(())
    }
}

fn read_range_fragments(
    reader: &mut ExtentReader,
    range: usize,
    hooks: &TestHooks,
    read_back: &mut [u64],
) -> Result<Vec<ReadFragment>, String> {
    let mut frags = reader
        .read_range(range)
        .map_err(|e| format!("read range {range}: {e}"))?;
    if hooks.truncate_first_read_fragment
        && range == 0
        && let Some(f) = frags.first_mut()
    {
        let n = f.batch.num_rows;
        if n > 1 {
            f.batch = f.batch.slice(0..n - 1).map_err(|e| format!("hook: {e}"))?;
            f.source_rows.truncate(n - 1);
        } else {
            frags.remove(0);
        }
    }
    for f in &frags {
        read_back[f.stream.ordinal as usize] += f.batch.num_rows as u64;
    }
    Ok(frags.into_iter().map(ReadFragment).collect())
}

fn peak_rss_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))
        .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
}

/// The host the run measured on.
pub fn host_info() -> Value {
    let mem_kb = std::fs::read_to_string("/proc/meminfo").ok().and_then(|t| {
        t.lines()
            .find(|l| l.starts_with("MemTotal:"))
            .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
    });
    json!({
        "arch": std::env::consts::ARCH,
        "nproc": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "mem_total_kib": mem_kb,
    })
}

fn per_row(ns: u64, rows: u64) -> f64 {
    if rows == 0 {
        0.0
    } else {
        ns as f64 / rows as f64 / 1_000.0
    }
}

fn counters_json(c: &ExtentCounters) -> Value {
    json!({
        "fragments_written": c.fragments_written,
        "rows_written": c.rows_written,
        "payload_bytes": c.payload_bytes,
        "bytes_written": c.bytes_written,
        "write_calls": c.write_calls,
        "directory_spills": c.directory_spills,
        "fragments_read": c.fragments_read,
        "read_calls": c.read_calls,
        "bytes_read": c.bytes_read,
        "peak_live_bytes": c.peak_live_bytes,
    })
}

/// Runs the pipeline over `opts.l0_dir`. `Err` is a refusal or an I/O or
/// codec error; a failed check is a [`RunReport::failures`] entry.
pub fn run(opts: &Options) -> Result<RunReport, String> {
    let threads = opts.threads.max(1);
    let started = Instant::now();
    let mut stage: BTreeMap<&str, StageTime> =
        STAGES.iter().map(|s| (*s, StageTime::default())).collect();
    let mut elapsed: BTreeMap<&str, u64> = BTreeMap::new();

    // Phase 1: census.
    let phase = Instant::now();
    let mut t = StageTime::default();
    let census = timed(&mut t, || census(opts))?;
    stage.insert("census", t);
    elapsed.insert("1_census", phase.elapsed().as_nanos() as u64);
    let n_streams = census.streams.len();
    let footer_rows: u64 = census.inputs.iter().map(|i| i.footer.record_count).sum();
    let mut counts = Counts {
        gathered: vec![0; n_streams],
        written: vec![0; n_streams],
        read_back: vec![0; n_streams],
        encoded: vec![0; n_streams],
    };

    // Phase 2: decode_gather and scatter_write.
    let phase = Instant::now();
    let allowance: Arc<dyn ScratchAllowance> =
        Arc::new(ByteAllowance::new(opts.scratch_limit_bytes));
    let mut scatter = StageTime::default();
    let mut writer = timed(&mut scatter, || {
        ExtentWriter::create(
            &opts.scratch_dir,
            census.ranges.clone(),
            ExtentConfig::default(),
            allowance,
        )
    })
    .map_err(|e| format!("extent writer: {e}"))?;
    let mut decode = StageTime::default();
    let mut gathered_total = 0u64;
    let mut take = |g: Gathered,
                    writer: &mut ExtentWriter,
                    scatter: &mut StageTime,
                    counts: &mut Counts|
     -> Result<(), String> {
        let input_rows = census.inputs[g.input as usize].footer.record_count;
        if g.rows != input_rows {
            return Err(format!(
                "{}: decoded {} rows, footer says {input_rows}",
                census.inputs[g.input as usize].name, g.rows
            ));
        }
        for f in &g.fragments {
            counts.gathered[f.stream.ordinal as usize] += f.batch.num_rows as u64;
            gathered_total += f.batch.num_rows as u64;
        }
        timed(scatter, || scatter_push(writer, &g, &mut counts.written))
    };
    if threads == 1 {
        let mut order: Vec<usize> = (0..census.inputs.len()).collect();
        if opts.hooks.scatter_in_reverse_input_order {
            order.reverse();
        }
        for i in order {
            let input = &census.inputs[i];
            let g = timed(&mut decode, || {
                decode_gather(input, i as u32, &census.ordinal_of, opts.fragment_rows)
            })?;
            take(g, &mut writer, &mut scatter, &mut counts)?;
        }
    } else {
        let next = AtomicUsize::new(0);
        std::thread::scope(|s| -> Result<(), String> {
            let (tx, rx) = mpsc::sync_channel::<Result<(Gathered, StageTime), String>>(threads);
            for _ in 0..threads {
                let tx = tx.clone();
                let (next, census) = (&next, &census);
                s.spawn(move || {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some(input) = census.inputs.get(i) else {
                            break;
                        };
                        let mut t = StageTime::default();
                        let g = timed(&mut t, || {
                            decode_gather(input, i as u32, &census.ordinal_of, opts.fragment_rows)
                        });
                        if tx.send(g.map(|g| (g, t))).is_err() {
                            break;
                        }
                    }
                });
            }
            drop(tx);
            for msg in rx {
                let (g, t) = msg?;
                decode.add(t);
                take(g, &mut writer, &mut scatter, &mut counts)?;
            }
            Ok(())
        })?;
    }
    let mut reader =
        timed(&mut scatter, || writer.finish()).map_err(|e| format!("extent finish: {e}"))?;
    stage.insert("decode_gather", decode);
    stage.insert("scatter_write", scatter);
    elapsed.insert(
        "2_decode_gather+scatter_write",
        phase.elapsed().as_nanos() as u64,
    );

    // Phase 3: order_read and encode.
    let l1 = match &opts.l1_dir {
        Some(dir) => Some(read_l1(dir)?),
        None => None,
    };
    let (settings, settings_source) = match l1.as_ref().and_then(|l| l.first.as_ref()) {
        Some((name, bytes, footer)) => (
            recover_settings(bytes, footer).map_err(|e| format!("{name}: settings: {e}"))?,
            format!(
                "recovered from L1 part {name}; zstd level, page choice, blocks per group and \
                 records per block are the compactor's defaults (an object does not record \
                 them); capped POSTINGS fields are not recovered"
            ),
        ),
        None => (
            default_settings(&census)?,
            "RlogConfig defaults (no --l1-dir)".to_string(),
        ),
    };
    let phase = Instant::now();
    let mut state = OrderState {
        opts,
        counts: &mut counts,
        order_time: StageTime::default(),
        totals: OrderTotals::default(),
        emitted: BTreeMap::new(),
        fingerprints: l1.as_ref().map(|_| BTreeMap::new()),
        read_fragments: 0,
    };
    let out_dir = opts.out_dir.as_deref();
    if let Some(dir) = out_dir {
        std::fs::create_dir_all(dir).map_err(io_err(dir, "create"))?;
    }
    let mut encode_time = StageTime::default();
    let mut parts: Vec<PartDone> = Vec::new();
    let n_ranges = reader.ranges().len();
    let mut drive = |enc: &mut Encoder<'_>, state: &mut OrderState<'_>| -> Result<(), String> {
        for range in 0..n_ranges {
            let mut t = StageTime::default();
            let frags = timed(&mut t, || {
                read_range_fragments(&mut reader, range, &opts.hooks, &mut state.counts.read_back)
            })?;
            state.order_time.add(t);
            state.read_fragments += frags.len() as u64;
            state.order_range(frags, enc)?;
        }
        enc.cut()
    };
    if threads == 1 {
        let mut enc = Encoder {
            settings: &settings,
            target: opts.part_target_bytes,
            out_dir,
            current: None,
            estimate: 0,
            next_part: 0,
            time: StageTime::default(),
            parts: Vec::new(),
            jobs: None,
        };
        drive(&mut enc, &mut state)?;
        encode_time.add(enc.time);
        parts = enc.parts;
    } else {
        std::thread::scope(|s| -> Result<(), String> {
            let (tx, rx) = mpsc::sync_channel::<PartJob>(1);
            let rx = Arc::new(Mutex::new(rx));
            let settings = &settings;
            let handles: Vec<_> = (0..threads - 1)
                .map(|_| {
                    let rx = Arc::clone(&rx);
                    s.spawn(
                        move || -> Result<(Vec<(u32, PartDone)>, StageTime), String> {
                            let mut t = StageTime::default();
                            let mut done = Vec::new();
                            loop {
                                let job = rx
                                    .lock()
                                    .map_err(|_| "encode job queue poisoned".to_string())?
                                    .recv();
                                let Ok((part, w)) = job else {
                                    break;
                                };
                                done.push((part, finish_part(settings, w, part, &mut t, out_dir)?));
                            }
                            Ok((done, t))
                        },
                    )
                })
                .collect();
            let mut enc = Encoder {
                settings,
                target: opts.part_target_bytes,
                out_dir,
                current: None,
                estimate: 0,
                next_part: 0,
                time: StageTime::default(),
                parts: Vec::new(),
                jobs: Some(tx),
            };
            let driven = drive(&mut enc, &mut state);
            enc.jobs = None;
            encode_time.add(enc.time);
            let mut finished = Vec::new();
            for h in handles {
                let (done, t) = h
                    .join()
                    .map_err(|_| "encode worker panicked".to_string())??;
                encode_time.add(t);
                finished.extend(done);
            }
            driven?;
            finished.sort_by_key(|(p, _)| *p);
            parts = finished.into_iter().map(|(_, d)| d).collect();
            Ok(())
        })?;
    }
    let order_time = state.order_time;
    let totals = std::mem::take(&mut state.totals);
    let emitted = std::mem::take(&mut state.emitted);
    let fingerprints = state.fingerprints.take();
    let read_fragments = state.read_fragments;
    drop(state);
    stage.insert("order_read", order_time);
    stage.insert("encode", encode_time);
    elapsed.insert("3_order_read+encode", phase.elapsed().as_nanos() as u64);
    let extent = reader.counters();
    drop(reader);
    let total_elapsed = started.elapsed().as_nanos() as u64;

    // Checks.
    let mut failures = Vec::new();
    let sum = |v: &[u64]| v.iter().sum::<u64>();
    let encoded_footer_rows: u64 = parts.iter().map(|p| p.records).sum();
    let totals_json = json!({
        "footer_rows": footer_rows,
        "gathered": gathered_total,
        "scratch_written": sum(&counts.written),
        "extent_rows_written": extent.rows_written,
        "read_back": sum(&counts.read_back),
        "order_emitted": totals.rows_emitted,
        "encoded": sum(&counts.encoded),
        "encoded_part_footer_rows": encoded_footer_rows,
    });
    if let Some(map) = totals_json.as_object() {
        for (k, v) in map {
            if v.as_u64() != Some(footer_rows) {
                failures.push(format!("row count {k} = {v}, footer rows {footer_rows}"));
            }
        }
    }
    let mut stream_mismatches = 0u64;
    for o in 0..n_streams {
        let c = [
            counts.gathered[o],
            counts.written[o],
            counts.read_back[o],
            counts.encoded[o],
        ];
        if c.iter().any(|&x| x != c[0]) {
            stream_mismatches += 1;
            if stream_mismatches <= 5 {
                failures.push(format!(
                    "stream {o} ({}): gathered {} written {} read back {} encoded {}",
                    hex_id(&census.streams[o]),
                    c[0],
                    c[1],
                    c[2],
                    c[3]
                ));
            }
        }
    }
    if stream_mismatches > 5 {
        failures.push(format!(
            "{} more streams with mismatched counts",
            stream_mismatches - 5
        ));
    }

    if totals.fast_path_rows + totals.merge_path_rows != totals.rows_emitted {
        failures.push(format!(
            "order iterator: fast path {} + merge path {} rows != {} emitted",
            totals.fast_path_rows, totals.merge_path_rows, totals.rows_emitted
        ));
    }

    let parity_json = match (&l1, &fingerprints) {
        (Some(l1), Some(fps)) => {
            let p = parity(fps, &l1.streams);
            if p["sequence_match"] != json!(true) {
                failures.push(format!(
                    "parity with --l1-dir failed (multiset match: {}); first mismatch {}",
                    p["multiset_match"], p["first_mismatch"]
                ));
            }
            if l1.records != footer_rows {
                failures.push(format!(
                    "L1 parts hold {} rows, inputs {footer_rows}",
                    l1.records
                ));
            }
            p
        }
        _ => json!({"ran": false}),
    };

    let rows = footer_rows;
    let mut stages_json = serde_json::Map::new();
    let (mut cpu_total, mut wall_total) = (0u64, 0u64);
    for name in STAGES {
        let t = stage.get(name).copied().unwrap_or_default();
        cpu_total += t.cpu_ns;
        wall_total += t.wall_ns;
        stages_json.insert(
            name.to_string(),
            json!({
                "cpu_us_per_row": per_row(t.cpu_ns, rows),
                "wall_us_per_row": per_row(t.wall_ns, rows),
                "cpu_ms": t.cpu_ns as f64 / 1e6,
                "wall_ms": t.wall_ns as f64 / 1e6,
            }),
        );
    }
    let doc = json!({
        "tool": "rlog_scatter_proto",
        "host": host_info(),
        "threads": threads,
        "inputs": census.inputs.len(),
        "input_names_checked": census.names_checked,
        "rows": rows,
        "streams": n_streams,
        "ranges": census.ranges.len(),
        "fragments_read": read_fragments,
        "stages": Value::Object(stages_json),
        "total": {
            "cpu_us_per_row": per_row(cpu_total, rows),
            "wall_us_per_row": per_row(wall_total, rows),
            "elapsed_wall_us_per_row": per_row(total_elapsed, rows),
            "elapsed_wall_ms": total_elapsed as f64 / 1e6,
            "elapsed_includes_l1_parity": l1.is_some(),
            "phase_elapsed_ms": elapsed.iter()
                .map(|(k, v)| ((*k).to_string(), json!(*v as f64 / 1e6)))
                .collect::<serde_json::Map<_, _>>(),
        },
        "peak_rss_kib": peak_rss_kib(),
        "peak_rss_includes_l1_parity": l1.is_some(),
        "scratch": {
            "bytes_written": extent.bytes_written,
            "bytes_read": extent.bytes_read,
            "counters": counters_json(&extent),
        },
        "encoded": {
            "parts": parts.len(),
            "bytes": parts.iter().map(|p| p.bytes).sum::<u64>(),
            "part_target_bytes": opts.part_target_bytes,
            "written_to": opts.out_dir.as_ref().map(|p| p.display().to_string()),
        },
        "order": {
            "streams": totals.streams,
            "runs": totals.runs,
            "rows_emitted": totals.rows_emitted,
            "fast_path_rows": totals.fast_path_rows,
            "merge_path_rows": totals.merge_path_rows,
            "max_overlap_depth": totals.max_overlap_depth,
            "max_peak_open_heads": totals.max_peak_open_heads,
            "max_open_heads": opts.max_open_heads,
        },
        "writer_settings": {
            "source": settings_source,
            "settings": settings.summary(),
        },
        "counts": totals_json,
        "streams_with_mismatched_counts": stream_mismatches,
        "parity": parity_json,
    });
    failures.extend(stage_figure_failures(&doc));
    let inputs = census
        .inputs
        .iter()
        .map(|i| InputIdentity {
            name: i.name.clone(),
            writer_id: i.writer_id,
            writer_epoch: i.footer.writer_epoch,
            writer_seq: i.footer.writer_seq,
        })
        .collect();
    let doc = with_failures(doc, &failures);
    Ok(RunReport {
        doc,
        failures,
        inputs,
        emitted,
    })
}

fn with_failures(mut doc: Value, failures: &[String]) -> Value {
    if let Some(map) = doc.as_object_mut() {
        map.insert("failures".into(), json!(failures));
    }
    doc
}

/// Every stage's key present exactly once in the serialized document, with
/// both per-row figures numbers.
pub fn stage_figure_failures(doc: &Value) -> Vec<String> {
    let text = doc.to_string();
    let mut out = Vec::new();
    for name in STAGES {
        let key = format!("\"{name}\":");
        let n = text.matches(&key).count();
        if n != 1 {
            out.push(format!("stage {name} appears {n} times in the report"));
        }
        for fig in ["cpu_us_per_row", "wall_us_per_row"] {
            if !doc["stages"][name][fig].is_number() {
                out.push(format!("stage {name} has no {fig}"));
            }
        }
    }
    out
}

/// The report as a text table.
pub fn table(doc: &Value) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "rlog_scatter_proto: {} inputs, {} rows, {} streams, {} ranges, {} threads",
        doc["inputs"], doc["rows"], doc["streams"], doc["ranges"], doc["threads"]
    );
    let _ = writeln!(
        s,
        "{:<16}{:>14}{:>14}",
        "stage", "cpu us/row", "wall us/row"
    );
    for name in STAGES {
        let st = &doc["stages"][name];
        let _ = writeln!(
            s,
            "{name:<16}{:>14.3}{:>14.3}",
            st["cpu_us_per_row"].as_f64().unwrap_or(f64::NAN),
            st["wall_us_per_row"].as_f64().unwrap_or(f64::NAN)
        );
    }
    let total = &doc["total"];
    let _ = writeln!(
        s,
        "{:<16}{:>14.3}{:>14.3}  (elapsed {:.3} us/row)",
        "total",
        total["cpu_us_per_row"].as_f64().unwrap_or(f64::NAN),
        total["wall_us_per_row"].as_f64().unwrap_or(f64::NAN),
        total["elapsed_wall_us_per_row"]
            .as_f64()
            .unwrap_or(f64::NAN)
    );
    let o = &doc["order"];
    let _ = writeln!(
        s,
        "order: runs {} fast-path rows {} merge-path rows {} max overlap depth {}",
        o["runs"], o["fast_path_rows"], o["merge_path_rows"], o["max_overlap_depth"]
    );
    let _ = writeln!(
        s,
        "scratch: written {} B read {} B; encoded {} parts {} B; peak RSS {} KiB",
        doc["scratch"]["bytes_written"],
        doc["scratch"]["bytes_read"],
        doc["encoded"]["parts"],
        doc["encoded"]["bytes"],
        doc["peak_rss_kib"]
    );
    let _ = writeln!(s, "writer settings: {}", doc["writer_settings"]["source"]);
    let p = &doc["parity"];
    if p["ran"] == json!(true) {
        let _ = writeln!(
            s,
            "parity: rows {} streams {} sequence match {} multiset match {}",
            p["rows_compared"], p["streams_compared"], p["sequence_match"], p["multiset_match"]
        );
    } else {
        let _ = writeln!(s, "parity: not run (no --l1-dir)");
    }
    s
}
