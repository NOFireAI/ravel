//! Scratch extents for the one-pass scatter compaction route (issue #3853,
//! phase 4, task T4a).
//!
//! The route scatters each L0 input's rows by stream into *fragments*, one
//! stream's rows from one input sorted by `(ts, source row ordinal)` and
//! carried as one [`ColumnarLogBatch`], and later reads them back one output
//! stream range at a time. [`ExtentWriter`] buffers fragments per range and
//! appends them, many per write call, to large extent files under the unit's
//! scratch directory; [`ExtentReader`] reads one range's fragments back,
//! verifying each frame's crc32c.
//!
//! # Not durable, not published
//!
//! Scratch is never durable state (ADR-3853 D2): a restart discards every
//! extent and the unit rebuilds from object storage. The layout below is
//! private to one process, unversioned on the wire and never published, so
//! it is not one of the frozen formats. Every frame still starts with
//! [`MAGIC`] and [`FORMAT`], so a file left by a different build is refused
//! as [`ExtentError::StaleFormat`] rather than misread.
//!
//! # Frame
//!
//! An extent file is a sequence of frames. A frame is a 12-byte header
//! (`MAGIC`, `FORMAT`, a kind byte, a flags byte whose bit 0 marks a zstd
//! body, one reserved zero byte, and the uncompressed payload length as a
//! little-endian `u32`) followed by the body. The crc32c of the whole frame,
//! header included, lives in the in-memory chunk directory, never in the
//! file, so a reader checks the bytes it got against what the writer wrote.
//!
//! # Fragment payload
//!
//! The payload is a flat, single-pass serialization of the batch's own
//! buffers: unsigned LEB128 for counts, lengths, flags and ids; zigzag
//! LEB128 deltas for `ts_ns` (sorted, so deltas are small), and
//! `observed_ts_ns` as its difference from `ts_ns`; packed bitmaps for
//! validity and `Bool` cells; raw bytes for string data, trace and span ids,
//! and `f64` bit patterns (NaN payloads and `-0.0` survive). The source row
//! ordinals ride in the payload as zigzag deltas. Every dynamic column is
//! carried by `(name, type)`, its validity, its cells and, for a `Bytes`
//! column, the original of each nested `List`/`Map` cell; a column's
//! dictionary shape and every row's residual attributes are carried as they
//! are. Nothing in it depends on an output writer's field ids.
//!
//! Why this and not the RLOG block codec or Arrow IPC: a fragment holds
//! about 8 rows, so per-column page headers, dictionaries and bloom filters
//! would outweigh the rows, and the round trip must reproduce the batch
//! exactly (dictionary shape, residuals, nested originals), which a block
//! rebuild does not promise. A fragment is written once and read once, so a
//! format with no index beyond the chunk directory costs nothing. zstd level
//! 1 per frame is optional; a frame keeps the raw body when compression does
//! not make it smaller.
//!
//! # Write calls and scratch accounting
//!
//! The writer encodes each fragment on [`ExtentWriter::push`] into its
//! range's pending buffer and issues one `write_all` per flush, when the
//! pending bytes reach [`ExtentConfig::buffer_budget_bytes`] or at
//! [`ExtentWriter::finish`]. Each flush lays its frames out range by range,
//! so one range's frames in one extent are a contiguous region and the
//! reader fetches that region with one read. Every append is charged to the
//! unit's [`ScratchAllowance`] first; a refused charge is
//! [`ExtentError::ReservationExhausted`] with nothing written.
//!
//! All I/O here is blocking; the route runs it on the blocking pool, as the
//! two-level merge runs its scratch filesystem work.

use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::io::Write;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ravel_logseg::columnar_batch::{
    Bitmap, BytesCells, ColumnarLogBatch, DynCells, DynColumn, StrColumnDict, VarBytes,
};
use ravel_logseg::record::FieldType;
use ravel_logseg::{AttrValue, LogStreamId};

/// The first four bytes of every scratch frame.
pub const MAGIC: [u8; 4] = *b"RvSx";
/// The scratch layout this build writes and reads.
pub const FORMAT: u8 = 1;
/// The frame kind of a fragment.
const KIND_FRAGMENT: u8 = 1;
/// The frame kind of a spilled chunk-directory segment.
const KIND_DIRECTORY: u8 = 2;
/// Flags bit 0: the body is one zstd frame.
const FLAG_ZSTD: u8 = 1;
/// Bytes of a frame header.
pub const FRAME_HEADER_BYTES: usize = 12;
/// The deepest `List`/`Map` nesting a payload decode follows.
const MAX_ATTR_DEPTH: usize = 128;
/// The name prefix of a writer's subdirectory under the unit's scratch
/// directory.
const EXTENT_DIR_PREFIX: &str = "scatter-extents-";
/// The spilled chunk directory's file name.
const DIRECTORY_FILE: &str = "directory.spill";

/// The unit's hold on its scratch directory: [`Self::charge`] admits a write
/// of `bytes` or refuses it, before it is issued. It mirrors the two-level
/// merge's per-unit cap (`ScratchCap::charge` in `rlog.rs`), which the route
/// adapts to this trait.
pub trait ScratchAllowance: Send + Sync {
    /// Whether the unit may write `bytes` more; a refusal charges nothing.
    fn charge(&self, bytes: u64) -> bool;
}

/// A fixed byte allowance: admits writes until their sum would pass
/// `limit`.
#[derive(Debug)]
pub struct ByteAllowance {
    limit: u64,
    used: AtomicU64,
}

impl ByteAllowance {
    /// An allowance of `limit` bytes, none used.
    pub fn new(limit: u64) -> Self {
        ByteAllowance {
            limit,
            used: AtomicU64::new(0),
        }
    }

    /// Bytes charged so far.
    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }
}

impl ScratchAllowance for ByteAllowance {
    fn charge(&self, bytes: u64) -> bool {
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|&next| next <= self.limit)
            })
            .is_ok()
    }
}

/// Why an extent operation failed.
#[derive(Debug, thiserror::Error)]
pub enum ExtentError {
    /// The unit's scratch allowance refused an append; nothing was written.
    #[error("scratch allowance refused a {bytes}-byte append to {path:?}; nothing written")]
    ReservationExhausted {
        /// The bytes the refused append would have written.
        bytes: u64,
        /// The file it would have written to.
        path: PathBuf,
    },
    /// A frame's bytes do not match what the writer wrote: crc mismatch, a
    /// short read, or a payload that does not decode to the batch the chunk
    /// directory describes.
    #[error("corrupt scratch frame in {path:?} at offset {offset}: {why}")]
    Corrupt {
        /// The extent or directory file.
        path: PathBuf,
        /// The frame's byte offset in it.
        offset: u64,
        /// What did not match.
        why: String,
    },
    /// A frame carries another build's magic or format byte.
    #[error("scratch frame in {path:?} at offset {offset} is not this build's format: {why}")]
    StaleFormat {
        /// The extent or directory file.
        path: PathBuf,
        /// The frame's byte offset in it.
        offset: u64,
        /// The magic or format found.
        why: String,
    },
    /// A fragment the writer refuses: not one stream, not sorted, outside
    /// every range, or a row count that disagrees with its batch.
    #[error("scratch fragment refused: {0}")]
    InvalidFragment(String),
    /// The writer's configuration or ranges are unusable.
    #[error("scratch extent configuration refused: {0}")]
    InvalidConfig(String),
    /// A range index past the reader's ranges, or one already read (its
    /// extents may be gone).
    #[error("scratch range {range}: {why}")]
    Range {
        /// The range index.
        range: usize,
        /// Why it cannot be read.
        why: &'static str,
    },
    /// A filesystem call failed.
    #[error("scratch {what} {path:?}: {source}")]
    Io {
        /// The operation.
        what: &'static str,
        /// Its path.
        path: PathBuf,
        /// The error.
        source: std::io::Error,
    },
}

type Result<T> = std::result::Result<T, ExtentError>;

fn io_err<'a>(
    what: &'static str,
    path: &'a Path,
) -> impl FnOnce(std::io::Error) -> ExtentError + 'a {
    move |source| ExtentError::Io {
        what,
        path: path.to_path_buf(),
        source,
    }
}

/// The writer's knobs.
#[derive(Clone, Debug)]
pub struct ExtentConfig {
    /// Flush the pending frames once they hold at least this many bytes.
    /// Pending frames and the flush buffer together hold up to twice this.
    pub buffer_budget_bytes: usize,
    /// Start a new extent file when a flush would take the current one past
    /// this many bytes (an extent never splits a flush).
    pub extent_target_bytes: u64,
    /// Spill the in-memory chunk directory to scratch once its entries take
    /// more than this many bytes.
    pub directory_memory_budget_bytes: usize,
    /// zstd level per frame, or `None` for raw frames.
    pub zstd_level: Option<i32>,
}

impl Default for ExtentConfig {
    fn default() -> Self {
        ExtentConfig {
            buffer_budget_bytes: 8 << 20,
            extent_target_bytes: 256 << 20,
            directory_memory_budget_bytes: 64 << 20,
            zstd_level: Some(1),
        }
    }
}

/// A stream's global identity: its ordinal in the unit's stream key order,
/// which the output ranges partition, and its id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamKey {
    /// The stream's position in the unit's global stream order.
    pub ordinal: u32,
    /// The stream id.
    pub id: LogStreamId,
}

/// A row's full merge key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FullKey {
    /// The row's timestamp.
    pub ts_ns: i64,
    /// The input the row came from, in canonical input order.
    pub input_ordinal: u32,
    /// The row's ordinal in that input.
    pub source_row: u64,
}

/// One chunk-directory entry: where a fragment's frame is and what it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkEntry {
    /// The fragment's stream.
    pub stream: StreamKey,
    /// The fragment's input.
    pub input_ordinal: u32,
    /// The key of its first row.
    pub first: FullKey,
    /// The key of its last row.
    pub last: FullKey,
    /// Its row count.
    pub rows: u32,
    /// The extent file holding the frame.
    pub extent: u32,
    /// The frame's offset in that extent.
    pub offset: u64,
    /// The frame's length, header included.
    pub len: u32,
    /// The crc32c of the whole frame.
    pub crc: u32,
}

impl ChunkEntry {
    /// The directory order: stream, then input, then first key.
    fn order_key(&self) -> (StreamKey, u32, FullKey) {
        (self.stream, self.input_ordinal, self.first)
    }
}

/// A fragment read back from scratch.
#[derive(Clone, Debug, PartialEq)]
pub struct ScratchFragment {
    /// The fragment's stream.
    pub stream: StreamKey,
    /// The fragment's input.
    pub input_ordinal: u32,
    /// Each row's ordinal in its input.
    pub source_rows: Vec<u64>,
    /// The rows.
    pub batch: ColumnarLogBatch,
}

/// What the extents cost, so the route's scratch traffic is measurable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExtentCounters {
    /// Fragments pushed.
    pub fragments_written: u64,
    /// Rows pushed.
    pub rows_written: u64,
    /// Uncompressed payload bytes of the fragments pushed, headers excluded.
    pub payload_bytes: u64,
    /// `write_all` calls issued, extent appends and directory spills.
    pub write_calls: u64,
    /// Bytes written to scratch, frames as stored (headers and compressed
    /// bodies), extents and directory spills.
    pub bytes_written: u64,
    /// Directory spills.
    pub directory_spills: u64,
    /// Fragments read back.
    pub fragments_read: u64,
    /// Positioned reads issued.
    pub read_calls: u64,
    /// Bytes those reads returned, as stored.
    pub bytes_read: u64,
    /// Scratch bytes on disk now: written less what the reader has deleted.
    pub live_bytes: u64,
    /// The most `live_bytes` has been.
    pub peak_live_bytes: u64,
}

impl ExtentCounters {
    fn wrote(&mut self, bytes: u64) {
        self.write_calls += 1;
        self.bytes_written += bytes;
        self.live_bytes += bytes;
        self.peak_live_bytes = self.peak_live_bytes.max(self.live_bytes);
    }
}

/// One spilled run of a range's directory entries.
#[derive(Clone, Copy, Debug)]
struct SpillSegment {
    offset: u64,
    len: u32,
    crc: u32,
}

/// One range's share of the chunk directory.
#[derive(Debug, Default)]
struct RangeDirectory {
    entries: Vec<ChunkEntry>,
    spilled: Vec<SpillSegment>,
    extents: BTreeSet<u32>,
}

/// One range's frames not yet written.
#[derive(Debug, Default)]
struct PendingRange {
    bytes: Vec<u8>,
    /// Entries whose `offset` is relative to `bytes` and whose `extent` is
    /// set at flush.
    entries: Vec<ChunkEntry>,
}

/// An extent file.
#[derive(Debug)]
struct Extent {
    path: PathBuf,
    file: File,
    len: u64,
}

/// Buffers fragments and appends them to extent files under one unit's
/// scratch directory. Dropping a writer that was not finished removes its
/// subdirectory, so nothing it wrote reaches a later reader.
pub struct ExtentWriter {
    /// The writer's own subdirectory; `None` once handed to a reader.
    dir: Option<PathBuf>,
    config: ExtentConfig,
    ranges: Vec<Range<u32>>,
    allowance: Arc<dyn ScratchAllowance>,
    pending: Vec<PendingRange>,
    pending_bytes: usize,
    flush_buf: Vec<u8>,
    payload_buf: Vec<u8>,
    extents: Vec<Extent>,
    directory: Vec<RangeDirectory>,
    in_memory_entries: usize,
    spill: Option<Extent>,
    counters: ExtentCounters,
}

impl std::fmt::Debug for ExtentWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtentWriter")
            .field("dir", &self.dir)
            .field("ranges", &self.ranges)
            .field("counters", &self.counters)
            .finish_non_exhaustive()
    }
}

impl ExtentWriter {
    /// A writer for fragments whose streams fall in `ranges` (stream ordinal
    /// ranges, each non-empty, ascending and disjoint), in a new subdirectory
    /// of `unit_dir`, charging every append to `allowance`.
    pub fn create(
        unit_dir: &Path,
        ranges: Vec<Range<u32>>,
        config: ExtentConfig,
        allowance: Arc<dyn ScratchAllowance>,
    ) -> Result<Self> {
        if config.buffer_budget_bytes == 0 || config.extent_target_bytes == 0 {
            return Err(ExtentError::InvalidConfig(
                "buffer_budget_bytes and extent_target_bytes must be positive".into(),
            ));
        }
        if let Some(i) = ranges.iter().position(|r| r.is_empty()) {
            return Err(ExtentError::InvalidConfig(format!("range {i} is empty")));
        }
        if let Some(i) = ranges.windows(2).position(|w| w[1].start < w[0].end) {
            return Err(ExtentError::InvalidConfig(format!(
                "range {} does not start after range {i} ends",
                i + 1
            )));
        }
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let seq = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = unit_dir.join(format!(
            "{EXTENT_DIR_PREFIX}{}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir(&dir).map_err(io_err("create directory", &dir))?;
        let n = ranges.len();
        Ok(ExtentWriter {
            dir: Some(dir),
            config,
            ranges,
            allowance,
            pending: (0..n).map(|_| PendingRange::default()).collect(),
            pending_bytes: 0,
            flush_buf: Vec::new(),
            payload_buf: Vec::new(),
            extents: Vec::new(),
            directory: (0..n).map(|_| RangeDirectory::default()).collect(),
            in_memory_entries: 0,
            spill: None,
            counters: ExtentCounters::default(),
        })
    }

    /// The writer's subdirectory.
    pub fn dir(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    /// The counters so far.
    pub fn counters(&self) -> ExtentCounters {
        self.counters
    }

    fn dir_path(&self) -> Result<&Path> {
        self.dir
            .as_deref()
            .ok_or_else(|| ExtentError::InvalidConfig("writer already finished".into()))
    }

    /// Buffer one fragment: `batch` holds `stream`'s rows from input
    /// `input_ordinal`, sorted by `(ts, source row)`, with `source_rows[i]`
    /// row `i`'s ordinal in that input. Flushes when the pending frames reach
    /// the buffer budget.
    pub fn push(
        &mut self,
        stream: StreamKey,
        input_ordinal: u32,
        source_rows: &[u64],
        batch: &ColumnarLogBatch,
    ) -> Result<()> {
        let invalid = |why: String| Err(ExtentError::InvalidFragment(why));
        let n = batch.num_rows;
        if n == 0 {
            return invalid("a fragment holds at least one row".into());
        }
        let Ok(rows) = u32::try_from(n) else {
            return invalid(format!("{n} rows is more than a fragment holds"));
        };
        if source_rows.len() != n {
            return invalid(format!(
                "{} source row ordinals for {n} rows",
                source_rows.len()
            ));
        }
        batch
            .validate()
            .map_err(|e| ExtentError::InvalidFragment(e.to_string()))?;
        if batch.stream_ids.as_slice() != [stream.id] {
            return invalid(format!(
                "a fragment carries exactly stream {}, the batch lists {} streams",
                stream.id.to_hex(),
                batch.stream_ids.len()
            ));
        }
        if let Some(i) = (1..n).find(|&i| {
            (batch.ts_ns[i], source_rows[i]) <= (batch.ts_ns[i - 1], source_rows[i - 1])
        }) {
            return invalid(format!(
                "row {i} does not sort after row {} by (ts, source row)",
                i - 1
            ));
        }
        let Some(range) = self.range_of(stream.ordinal) else {
            return invalid(format!(
                "stream ordinal {} is in none of the writer's ranges",
                stream.ordinal
            ));
        };

        self.payload_buf.clear();
        encode_payload(&mut self.payload_buf, source_rows, batch)?;
        let raw_len = u32::try_from(self.payload_buf.len()).map_err(|_| {
            ExtentError::InvalidFragment(format!(
                "a {}-byte payload does not fit a frame",
                self.payload_buf.len()
            ))
        })?;
        let compressed = match self.config.zstd_level {
            Some(level) => {
                let z = zstd::bulk::compress(&self.payload_buf, level)
                    .map_err(io_err("compress fragment", Path::new("")))?;
                (z.len() < self.payload_buf.len()).then_some(z)
            }
            None => None,
        };
        let pending = &mut self.pending[range];
        let rel = pending.bytes.len();
        let flags = if compressed.is_some() { FLAG_ZSTD } else { 0 };
        push_header(&mut pending.bytes, KIND_FRAGMENT, flags, raw_len);
        pending
            .bytes
            .extend_from_slice(compressed.as_deref().unwrap_or(&self.payload_buf));
        let frame_len = pending.bytes.len() - rel;
        let Ok(len) = u32::try_from(frame_len) else {
            pending.bytes.truncate(rel);
            return invalid(format!("a {frame_len}-byte frame does not fit"));
        };
        let crc = crc32c::crc32c(&pending.bytes[rel..]);
        let key = |i: usize| FullKey {
            ts_ns: batch.ts_ns[i],
            input_ordinal,
            source_row: source_rows[i],
        };
        pending.entries.push(ChunkEntry {
            stream,
            input_ordinal,
            first: key(0),
            last: key(n - 1),
            rows,
            extent: 0,
            offset: rel as u64,
            len,
            crc,
        });
        self.pending_bytes += len as usize;
        self.counters.fragments_written += 1;
        self.counters.rows_written += u64::from(rows);
        self.counters.payload_bytes += u64::from(raw_len);
        if self.pending_bytes >= self.config.buffer_budget_bytes {
            self.flush()?;
        }
        Ok(())
    }

    fn range_of(&self, ordinal: u32) -> Option<usize> {
        let i = self.ranges.partition_point(|r| r.end <= ordinal);
        self.ranges
            .get(i)
            .is_some_and(|r| r.contains(&ordinal))
            .then_some(i)
    }

    /// Append every pending frame to the current extent in one write call,
    /// range by range, after charging the allowance.
    pub fn flush(&mut self) -> Result<()> {
        if self.pending_bytes == 0 {
            return Ok(());
        }
        let total = self.pending_bytes as u64;
        let dir = self.dir_path()?.to_path_buf();
        let roll = self
            .extents
            .last()
            .is_none_or(|e| e.len > 0 && e.len + total > self.config.extent_target_bytes);
        let extent_id = if roll {
            self.extents.len()
        } else {
            self.extents.len() - 1
        };
        let extent_path = dir.join(format!("extent-{extent_id:06}"));
        if !self.allowance.charge(total) {
            return Err(ExtentError::ReservationExhausted {
                bytes: total,
                path: extent_path,
            });
        }
        let Ok(extent_u32) = u32::try_from(extent_id) else {
            return Err(ExtentError::InvalidConfig("more than u32::MAX extents".into()));
        };
        if roll {
            let file = File::options()
                .append(true)
                .create_new(true)
                .read(true)
                .open(&extent_path)
                .map_err(io_err("create extent", &extent_path))?;
            self.extents.push(Extent {
                path: extent_path.clone(),
                file,
                len: 0,
            });
        }
        let base = self.extents[extent_id].len;
        self.flush_buf.clear();
        self.flush_buf.reserve(self.pending_bytes);
        for (range, pending) in self.pending.iter_mut().enumerate() {
            if pending.entries.is_empty() {
                continue;
            }
            let at = base + self.flush_buf.len() as u64;
            let directory = &mut self.directory[range];
            directory.extents.insert(extent_u32);
            for mut entry in pending.entries.drain(..) {
                entry.extent = extent_u32;
                entry.offset += at;
                directory.entries.push(entry);
                self.in_memory_entries += 1;
            }
            self.flush_buf.extend_from_slice(&pending.bytes);
            pending.bytes.clear();
        }
        let extent = &mut self.extents[extent_id];
        extent
            .file
            .write_all(&self.flush_buf)
            .map_err(io_err("append extent", &extent_path))?;
        extent.len += total;
        self.counters.wrote(total);
        self.pending_bytes = 0;
        if self.in_memory_entries * size_of::<ChunkEntry>() > self.config.directory_memory_budget_bytes
        {
            self.spill_directory()?;
        }
        Ok(())
    }

    /// Write every in-memory directory entry to the spill file in one call,
    /// one frame per range, and drop them from memory.
    fn spill_directory(&mut self) -> Result<()> {
        let path = self.dir_path()?.join(DIRECTORY_FILE);
        let base = self.spill.as_ref().map_or(0, |s| s.len);
        self.flush_buf.clear();
        let mut segments = Vec::new();
        for (range, directory) in self.directory.iter().enumerate() {
            if directory.entries.is_empty() {
                continue;
            }
            self.payload_buf.clear();
            encode_entries(&mut self.payload_buf, &directory.entries);
            let raw_len = u32::try_from(self.payload_buf.len()).map_err(|_| {
                ExtentError::InvalidConfig("a directory segment past u32::MAX bytes".into())
            })?;
            let rel = self.flush_buf.len();
            push_header(&mut self.flush_buf, KIND_DIRECTORY, 0, raw_len);
            self.flush_buf.extend_from_slice(&self.payload_buf);
            let frame = &self.flush_buf[rel..];
            segments.push((
                range,
                SpillSegment {
                    offset: base + rel as u64,
                    len: frame.len() as u32,
                    crc: crc32c::crc32c(frame),
                },
            ));
        }
        if segments.is_empty() {
            return Ok(());
        }
        let total = self.flush_buf.len() as u64;
        if !self.allowance.charge(total) {
            return Err(ExtentError::ReservationExhausted { bytes: total, path });
        }
        if self.spill.is_none() {
            let file = File::options()
                .append(true)
                .create_new(true)
                .read(true)
                .open(&path)
                .map_err(io_err("create directory spill", &path))?;
            self.spill = Some(Extent {
                path: path.clone(),
                file,
                len: 0,
            });
        }
        if let Some(spill) = self.spill.as_mut() {
            spill
                .file
                .write_all(&self.flush_buf)
                .map_err(io_err("append directory spill", &path))?;
            spill.len += total;
        }
        for (range, segment) in segments {
            let directory = &mut self.directory[range];
            directory.spilled.push(segment);
            directory.entries.clear();
        }
        self.in_memory_entries = 0;
        self.counters.wrote(total);
        self.counters.directory_spills += 1;
        Ok(())
    }

    /// Flush what is pending and hand the extents to a reader.
    pub fn finish(mut self) -> Result<ExtentReader> {
        self.flush()?;
        let dir = self.dir.take();
        let mut extent_refs = vec![0usize; self.extents.len()];
        for directory in &self.directory {
            for &e in &directory.extents {
                if let Some(refs) = extent_refs.get_mut(e as usize) {
                    *refs += 1;
                }
            }
        }
        let spill_refs = self
            .directory
            .iter()
            .filter(|d| !d.spilled.is_empty())
            .count();
        let extents = std::mem::take(&mut self.extents)
            .into_iter()
            .zip(extent_refs)
            .map(|(extent, refs)| Some((extent, refs)))
            .collect();
        let ranges = std::mem::take(&mut self.ranges);
        let read = vec![false; ranges.len()];
        Ok(ExtentReader {
            dir,
            ranges,
            directory: std::mem::take(&mut self.directory),
            extents,
            spill: self.spill.take().map(|s| (s, spill_refs)),
            read,
            counters: self.counters,
        })
    }
}

impl Drop for ExtentWriter {
    fn drop(&mut self) {
        if let Some(dir) = self.dir.take() {
            remove_extent_dir(&dir);
        }
    }
}

fn remove_extent_dir(dir: &Path) {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => tracing::warn!(
            dir = %dir.display(),
            error = %e,
            "scatter scratch extent removal failed; the next process to lock the scratch directory reclaims it"
        ),
    }
}

/// Reads one stream range's fragments back from the extents an
/// [`ExtentWriter`] finished. Each range is read once: once every range
/// using an extent has been read, the extent is deleted. Dropping the reader
/// removes the writer's subdirectory.
pub struct ExtentReader {
    dir: Option<PathBuf>,
    ranges: Vec<Range<u32>>,
    directory: Vec<RangeDirectory>,
    /// Each extent with the count of unread ranges that use it; `None` once
    /// deleted.
    extents: Vec<Option<(Extent, usize)>>,
    spill: Option<(Extent, usize)>,
    read: Vec<bool>,
    counters: ExtentCounters,
}

impl std::fmt::Debug for ExtentReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtentReader")
            .field("dir", &self.dir)
            .field("ranges", &self.ranges)
            .field("counters", &self.counters)
            .finish_non_exhaustive()
    }
}

impl ExtentReader {
    /// The stream ordinal ranges, as the writer was given them.
    pub fn ranges(&self) -> &[Range<u32>] {
        &self.ranges
    }

    /// The counters, the writer's included.
    pub fn counters(&self) -> ExtentCounters {
        self.counters
    }

    /// The chunk directory entries of range `range`, in directory order:
    /// stream, input, first key. Reads spilled segments, verifying each.
    pub fn entries(&mut self, range: usize) -> Result<Vec<ChunkEntry>> {
        let Some(directory) = self.directory.get(range) else {
            return Err(ExtentError::Range {
                range,
                why: "past the reader's ranges",
            });
        };
        let mut entries = Vec::new();
        if !directory.spilled.is_empty() {
            let Some((spill, _)) = &self.spill else {
                return Err(ExtentError::Range {
                    range,
                    why: "its spilled directory is gone",
                });
            };
            for segment in &directory.spilled {
                let counters = &mut self.counters;
                let mut frame = vec![0u8; segment.len as usize];
                read_at(&spill.file, &spill.path, segment.offset, &mut frame)?;
                counters.read_calls += 1;
                counters.bytes_read += u64::from(segment.len);
                let payload = check_frame(
                    &frame,
                    segment.crc,
                    KIND_DIRECTORY,
                    &spill.path,
                    segment.offset,
                )?;
                decode_entries(&payload, &mut entries).map_err(|why| ExtentError::Corrupt {
                    path: spill.path.clone(),
                    offset: segment.offset,
                    why,
                })?;
            }
        }
        entries.extend_from_slice(&directory.entries);
        entries.sort_by_key(ChunkEntry::order_key);
        Ok(entries)
    }

    /// Range `range`'s fragments, in directory order, each frame's crc
    /// verified. One read per extent region the range occupies. A range is
    /// read once; its extents are deleted once no unread range uses them.
    pub fn read_range(&mut self, range: usize) -> Result<Vec<ScratchFragment>> {
        match self.read.get(range) {
            None => {
                return Err(ExtentError::Range {
                    range,
                    why: "past the reader's ranges",
                });
            }
            Some(true) => {
                return Err(ExtentError::Range {
                    range,
                    why: "already read",
                });
            }
            Some(false) => {}
        }
        let entries = self.entries(range)?;
        self.read[range] = true;

        let mut regions: HashMap<u32, (u64, u64)> = HashMap::new();
        for e in &entries {
            let end = e.offset + u64::from(e.len);
            regions
                .entry(e.extent)
                .and_modify(|(lo, hi)| {
                    *lo = (*lo).min(e.offset);
                    *hi = (*hi).max(end);
                })
                .or_insert((e.offset, end));
        }
        let mut loaded: HashMap<u32, (u64, Vec<u8>)> = HashMap::with_capacity(regions.len());
        for (&extent, &(lo, hi)) in &regions {
            let Some(Some((file, _))) = self.extents.get(extent as usize) else {
                return Err(ExtentError::Range {
                    range,
                    why: "an extent it uses is gone",
                });
            };
            let mut buf = vec![0u8; (hi - lo) as usize];
            read_at(&file.file, &file.path, lo, &mut buf)?;
            self.counters.read_calls += 1;
            self.counters.bytes_read += hi - lo;
            loaded.insert(extent, (lo, buf));
        }

        let mut out = Vec::with_capacity(entries.len());
        for e in &entries {
            let (path, (lo, region)) = match (
                self.extents.get(e.extent as usize),
                loaded.get(&e.extent),
            ) {
                (Some(Some((file, _))), Some(region)) => (&file.path, region),
                _ => {
                    return Err(ExtentError::Range {
                        range,
                        why: "an extent it uses is gone",
                    });
                }
            };
            let start = (e.offset - lo) as usize;
            let frame = region
                .get(start..start + e.len as usize)
                .ok_or_else(|| ExtentError::Corrupt {
                    path: path.clone(),
                    offset: e.offset,
                    why: "frame past the region read".into(),
                })?;
            let payload = check_frame(frame, e.crc, KIND_FRAGMENT, path, e.offset)?;
            let corrupt = |why: String| ExtentError::Corrupt {
                path: path.clone(),
                offset: e.offset,
                why,
            };
            let (source_rows, batch) = decode_payload(&payload).map_err(corrupt)?;
            check_decoded(e, &source_rows, &batch).map_err(corrupt)?;
            out.push(ScratchFragment {
                stream: e.stream,
                input_ordinal: e.input_ordinal,
                source_rows,
                batch,
            });
        }
        self.counters.fragments_read += out.len() as u64;
        self.release(range);
        Ok(out)
    }

    /// Drop range `range`'s hold on its extents and spilled directory,
    /// deleting each one no unread range uses.
    fn release(&mut self, range: usize) {
        let Some(directory) = self.directory.get_mut(range) else {
            return;
        };
        directory.entries = Vec::new();
        let spilled = !std::mem::take(&mut directory.spilled).is_empty();
        let used = std::mem::take(&mut directory.extents);
        for extent in used {
            if let Some(slot) = self.extents.get_mut(extent as usize) {
                let done = slot.as_mut().is_some_and(|(_, refs)| {
                    *refs = refs.saturating_sub(1);
                    *refs == 0
                });
                if done && let Some((file, _)) = slot.take() {
                    delete_file(file, &mut self.counters);
                }
            }
        }
        if spilled {
            let done = self.spill.as_mut().is_some_and(|(_, refs)| {
                *refs = refs.saturating_sub(1);
                *refs == 0
            });
            if done && let Some((file, _)) = self.spill.take() {
                delete_file(file, &mut self.counters);
            }
        }
    }
}

fn delete_file(extent: Extent, counters: &mut ExtentCounters) {
    let Extent { path, file, len } = extent;
    drop(file);
    match std::fs::remove_file(&path) {
        Ok(()) => counters.live_bytes = counters.live_bytes.saturating_sub(len),
        Err(e) => tracing::warn!(
            path = %path.display(),
            error = %e,
            "scatter scratch extent delete failed; it goes with the unit's directory"
        ),
    }
}

impl Drop for ExtentReader {
    fn drop(&mut self) {
        if let Some(dir) = self.dir.take() {
            remove_extent_dir(&dir);
        }
    }
}

fn read_at(file: &File, path: &Path, offset: u64, buf: &mut [u8]) -> Result<()> {
    file.read_exact_at(buf, offset).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            ExtentError::Corrupt {
                path: path.to_path_buf(),
                offset,
                why: format!("short read of {} bytes", buf.len()),
            }
        } else {
            ExtentError::Io {
                what: "read",
                path: path.to_path_buf(),
                source: e,
            }
        }
    })
}

fn push_header(out: &mut Vec<u8>, kind: u8, flags: u8, raw_len: u32) {
    out.extend_from_slice(&MAGIC);
    out.push(FORMAT);
    out.push(kind);
    out.push(flags);
    out.push(0);
    out.extend_from_slice(&raw_len.to_le_bytes());
}

/// Check a frame's magic, format and crc, and return its payload,
/// decompressed.
fn check_frame<'a>(
    frame: &'a [u8],
    crc: u32,
    kind: u8,
    path: &Path,
    offset: u64,
) -> Result<std::borrow::Cow<'a, [u8]>> {
    let corrupt = |why: String| ExtentError::Corrupt {
        path: path.to_path_buf(),
        offset,
        why,
    };
    let Some(header) = frame.get(..FRAME_HEADER_BYTES) else {
        return Err(corrupt(format!("a {}-byte frame has no header", frame.len())));
    };
    if header[..4] != MAGIC || header[4] != FORMAT {
        return Err(ExtentError::StaleFormat {
            path: path.to_path_buf(),
            offset,
            why: format!(
                "magic {:02x?} format {} where this build writes {:02x?} format {FORMAT}",
                &header[..4],
                header[4],
                MAGIC
            ),
        });
    }
    let found = crc32c::crc32c(frame);
    if found != crc {
        return Err(corrupt(format!(
            "crc32c {found:08x} where the directory recorded {crc:08x}"
        )));
    }
    if header[5] != kind {
        return Err(corrupt(format!("frame kind {} where {kind} was expected", header[5])));
    }
    let raw_len = u32::from_le_bytes([header[8], header[9], header[10], header[11]]) as usize;
    let body = &frame[FRAME_HEADER_BYTES..];
    match header[6] {
        0 => Ok(std::borrow::Cow::Borrowed(body)),
        FLAG_ZSTD => {
            let raw = zstd::bulk::decompress(body, raw_len)
                .map_err(|e| corrupt(format!("zstd body: {e}")))?;
            if raw.len() != raw_len {
                return Err(corrupt(format!(
                    "zstd body decoded to {} bytes, the header says {raw_len}",
                    raw.len()
                )));
            }
            Ok(std::borrow::Cow::Owned(raw))
        }
        flags => Err(corrupt(format!("unknown frame flags {flags:#04x}"))),
    }
}

/// The decoded fragment agrees with its directory entry.
fn check_decoded(
    e: &ChunkEntry,
    source_rows: &[u64],
    batch: &ColumnarLogBatch,
) -> std::result::Result<(), String> {
    let n = batch.num_rows;
    if n != e.rows as usize || n == 0 {
        return Err(format!("{n} rows where the directory recorded {}", e.rows));
    }
    if batch.stream_ids.as_slice() != [e.stream.id] {
        return Err("the batch's stream is not the directory's".into());
    }
    let key = |i: usize| FullKey {
        ts_ns: batch.ts_ns[i],
        input_ordinal: e.input_ordinal,
        source_row: source_rows[i],
    };
    if key(0) != e.first || key(n - 1) != e.last {
        return Err("first or last key differs from the directory's".into());
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Payload encoding.

fn put_uvar(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_ivar(out: &mut Vec<u8>, v: i64) {
    put_uvar(out, ((v << 1) ^ (v >> 63)) as u64);
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_uvar(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// A bitmap's first `rows` bits, packed.
fn put_bitmap(out: &mut Vec<u8>, bitmap: &Bitmap, rows: usize) {
    let start = out.len();
    out.resize(start + rows.div_ceil(8), 0);
    for row in 0..rows {
        if bitmap.get(row) {
            out[start + row / 8] |= 1 << (row % 8);
        }
    }
}

fn put_var_bytes(out: &mut Vec<u8>, v: &VarBytes) {
    for w in v.offsets().windows(2) {
        put_uvar(out, u64::from(w[1].wrapping_sub(w[0])));
    }
    out.extend_from_slice(v.data());
}

fn put_attr(out: &mut Vec<u8>, value: &AttrValue) {
    match value {
        AttrValue::Str(s) => {
            out.push(1);
            put_bytes(out, s.as_bytes());
        }
        AttrValue::I64(v) => {
            out.push(2);
            put_ivar(out, *v);
        }
        AttrValue::F64(v) => {
            out.push(3);
            out.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        AttrValue::Bool(v) => {
            out.push(4);
            out.push(u8::from(*v));
        }
        AttrValue::Bytes(b) => {
            out.push(5);
            put_bytes(out, b);
        }
        AttrValue::List(items) => {
            out.push(6);
            put_uvar(out, items.len() as u64);
            for item in items {
                put_attr(out, item);
            }
        }
        AttrValue::Map(entries) => {
            out.push(7);
            put_uvar(out, entries.len() as u64);
            for (k, v) in entries {
                put_bytes(out, k.as_bytes());
                put_attr(out, v);
            }
        }
    }
}

/// Serialize a validated single-stream batch and its source row ordinals.
fn encode_payload(out: &mut Vec<u8>, source_rows: &[u64], b: &ColumnarLogBatch) -> Result<()> {
    let n = b.num_rows;
    put_uvar(out, n as u64);
    let mut prev = 0u64;
    for &s in source_rows {
        put_ivar(out, s.wrapping_sub(prev) as i64);
        prev = s;
    }
    let mut prev = 0i64;
    for &ts in &b.ts_ns {
        put_ivar(out, ts.wrapping_sub(prev));
        prev = ts;
    }
    for (&obs, &ts) in b.observed_ts_ns.iter().zip(&b.ts_ns) {
        put_ivar(out, obs.wrapping_sub(ts));
    }
    out.extend_from_slice(&b.severity_num);
    for &f in &b.flags {
        put_uvar(out, u64::from(f));
    }
    put_var_bytes(out, &b.severity_text);
    put_var_bytes(out, &b.body);
    put_bitmap(out, &b.trace_id_validity, n);
    out.extend_from_slice(&b.trace_id);
    put_bitmap(out, &b.span_id_validity, n);
    out.extend_from_slice(&b.span_id);
    let (Some(id), Some(attrs)) = (b.stream_ids.first(), b.stream_attrs.first()) else {
        return Err(ExtentError::InvalidFragment("a fragment carries one stream".into()));
    };
    out.extend_from_slice(&id.0);
    put_bytes(out, attrs);

    put_uvar(out, b.dyn_columns.len() as u64);
    for c in &b.dyn_columns {
        put_bytes(out, c.name.as_bytes());
        out.push(c.field_type.to_u8());
        put_bitmap(out, &c.validity, n);
        match &c.cells {
            DynCells::Str(v) => put_var_bytes(out, v),
            DynCells::Bytes(cells) => {
                put_var_bytes(out, &cells.values);
                put_uvar(out, cells.nested.len() as u64);
                for (slot, value) in &cells.nested {
                    put_uvar(out, u64::from(*slot));
                    put_attr(out, value);
                }
            }
            DynCells::I64(v) => v.iter().for_each(|&x| put_ivar(out, x)),
            DynCells::F64(v) => v
                .iter()
                .for_each(|x| out.extend_from_slice(&x.to_bits().to_le_bytes())),
            DynCells::Bool(v) => {
                let start = out.len();
                out.resize(start + v.len().div_ceil(8), 0);
                for (i, &x) in v.iter().enumerate() {
                    if x {
                        out[start + i / 8] |= 1 << (i % 8);
                    }
                }
            }
        }
    }

    if b.dyn_col_dicts.is_empty() {
        out.push(0);
    } else {
        out.push(1);
        for dict in &b.dyn_col_dicts {
            match dict {
                None => out.push(0),
                Some(d) => {
                    out.push(1);
                    put_uvar(out, d.distinct.len() as u64);
                    for v in &d.distinct {
                        put_bytes(out, v);
                    }
                    for &id in &d.ids {
                        put_uvar(out, u64::from(id));
                    }
                }
            }
        }
    }

    for row in &b.residual_attrs {
        put_uvar(out, row.len() as u64);
        for (k, v) in row {
            put_bytes(out, k.as_bytes());
            put_attr(out, v);
        }
    }
    Ok(())
}

fn encode_entries(out: &mut Vec<u8>, entries: &[ChunkEntry]) {
    put_uvar(out, entries.len() as u64);
    for e in entries {
        put_uvar(out, u64::from(e.stream.ordinal));
        out.extend_from_slice(&e.stream.id.0);
        put_uvar(out, u64::from(e.input_ordinal));
        for k in [e.first, e.last] {
            put_ivar(out, k.ts_ns);
            put_uvar(out, k.source_row);
        }
        put_uvar(out, u64::from(e.rows));
        put_uvar(out, u64::from(e.extent));
        put_uvar(out, e.offset);
        put_uvar(out, u64::from(e.len));
        out.extend_from_slice(&e.crc.to_le_bytes());
    }
}

// ---------------------------------------------------------------------------
// Payload decoding. Every read is bounds-checked; a malformed payload is an
// error string, never a panic.

type DecResult<T> = std::result::Result<T, String>;

struct Dec<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Dec<'a> {
    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn take(&mut self, n: usize) -> DecResult<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&e| e <= self.buf.len())
            .ok_or_else(|| format!("{n} bytes wanted at {}, {} left", self.pos, self.remaining()))?;
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn u8(&mut self) -> DecResult<u8> {
        Ok(self.take(1)?[0])
    }

    fn array<const N: usize>(&mut self) -> DecResult<[u8; N]> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }

    fn uvar(&mut self) -> DecResult<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            v |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err("varint longer than 10 bytes".into())
    }

    fn ivar(&mut self) -> DecResult<i64> {
        let z = self.uvar()?;
        Ok(((z >> 1) as i64) ^ -((z & 1) as i64))
    }

    fn u32var(&mut self) -> DecResult<u32> {
        let v = self.uvar()?;
        u32::try_from(v).map_err(|_| format!("{v} does not fit a u32"))
    }

    /// A count of items each taking at least `min_bytes` bytes: refused when
    /// the payload cannot hold that many, so no allocation outgrows it.
    fn count(&mut self, min_bytes: usize) -> DecResult<usize> {
        let v = self.uvar()?;
        let n = usize::try_from(v).map_err(|_| format!("count {v} overflows"))?;
        if n.saturating_mul(min_bytes.max(1)) > self.remaining() && min_bytes > 0 {
            return Err(format!("count {n} exceeds the {} bytes left", self.remaining()));
        }
        Ok(n)
    }

    fn bytes(&mut self) -> DecResult<&'a [u8]> {
        let n = self.count(1)?;
        self.take(n)
    }

    fn string(&mut self) -> DecResult<String> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| "name is not UTF-8".into())
    }

    fn bitmap(&mut self, rows: usize) -> DecResult<Bitmap> {
        let bits = self.take(rows.div_ceil(8))?;
        let mut b = Bitmap::with_capacity(rows);
        for row in 0..rows {
            b.push((bits[row / 8] >> (row % 8)) & 1 == 1);
        }
        Ok(b)
    }

    fn var_bytes(&mut self, values: usize) -> DecResult<VarBytes> {
        let mut lens = Vec::with_capacity(values.min(self.remaining()));
        let mut total = 0usize;
        for _ in 0..values {
            let len = usize::try_from(self.uvar()?).map_err(|_| "length overflows")?;
            total = total.checked_add(len).ok_or("lengths overflow")?;
            lens.push(len);
        }
        let data = self.take(total)?;
        let mut out = VarBytes::with_capacity(values, total);
        let mut at = 0;
        for len in lens {
            out.try_push(&data[at..at + len]).map_err(|e| e.to_string())?;
            at += len;
        }
        Ok(out)
    }

    fn attr(&mut self, depth: usize) -> DecResult<AttrValue> {
        if depth > MAX_ATTR_DEPTH {
            return Err("attribute nesting too deep".into());
        }
        Ok(match self.u8()? {
            1 => AttrValue::Str(self.string()?),
            2 => AttrValue::I64(self.ivar()?),
            3 => AttrValue::F64(f64::from_bits(u64::from_le_bytes(self.array()?))),
            4 => AttrValue::Bool(match self.u8()? {
                0 => false,
                1 => true,
                b => return Err(format!("bool byte {b}")),
            }),
            5 => AttrValue::Bytes(self.bytes()?.to_vec()),
            6 => {
                let n = self.count(1)?;
                let mut items = Vec::with_capacity(n);
                for _ in 0..n {
                    items.push(self.attr(depth + 1)?);
                }
                AttrValue::List(items)
            }
            7 => {
                let n = self.count(2)?;
                let mut entries = Vec::with_capacity(n);
                for _ in 0..n {
                    let k = self.string()?;
                    entries.push((k, self.attr(depth + 1)?));
                }
                AttrValue::Map(entries)
            }
            tag => return Err(format!("attribute tag {tag}")),
        })
    }
}

fn decode_payload(buf: &[u8]) -> DecResult<(Vec<u64>, ColumnarLogBatch)> {
    let mut d = Dec { buf, pos: 0 };
    let n = d.count(3)?;
    let mut source_rows = Vec::with_capacity(n);
    let mut prev = 0u64;
    for _ in 0..n {
        prev = prev.wrapping_add(d.ivar()? as u64);
        source_rows.push(prev);
    }
    let mut b = ColumnarLogBatch::new();
    b.num_rows = n;
    let mut prev = 0i64;
    b.ts_ns.reserve(n);
    for _ in 0..n {
        prev = prev.wrapping_add(d.ivar()?);
        b.ts_ns.push(prev);
    }
    b.observed_ts_ns.reserve(n);
    for i in 0..n {
        b.observed_ts_ns.push(b.ts_ns[i].wrapping_add(d.ivar()?));
    }
    b.severity_num = d.take(n)?.to_vec();
    b.flags.reserve(n);
    for _ in 0..n {
        b.flags.push(d.u32var()?);
    }
    b.severity_text = d.var_bytes(n)?;
    b.body = d.var_bytes(n)?;
    b.trace_id_validity = d.bitmap(n)?;
    b.trace_id = d.take(b.trace_id_validity.count_present() * 16)?.to_vec();
    b.span_id_validity = d.bitmap(n)?;
    b.span_id = d.take(b.span_id_validity.count_present() * 8)?.to_vec();
    b.stream_ids = vec![LogStreamId(d.array()?)];
    b.stream_attrs = vec![d.bytes()?.to_vec()];
    b.stream_refs = vec![0; n];

    let columns = d.count(3)?;
    b.dyn_columns.reserve(columns);
    for _ in 0..columns {
        let name = d.string()?;
        let type_byte = d.u8()?;
        let field_type =
            FieldType::from_u8(type_byte).ok_or_else(|| format!("field type {type_byte}"))?;
        let validity = d.bitmap(n)?;
        let present = validity.count_present();
        let cells = match field_type {
            FieldType::Str => DynCells::Str(d.var_bytes(present)?),
            FieldType::Bytes => {
                let values = d.var_bytes(present)?;
                let nested_count = d.count(2)?;
                let mut nested = Vec::with_capacity(nested_count);
                for _ in 0..nested_count {
                    let slot = d.u32var()?;
                    nested.push((slot, d.attr(0)?));
                }
                DynCells::Bytes(BytesCells { values, nested })
            }
            FieldType::I64 => {
                let mut v = Vec::with_capacity(present.min(d.remaining()));
                for _ in 0..present {
                    v.push(d.ivar()?);
                }
                DynCells::I64(v)
            }
            FieldType::F64 => {
                let raw = d.take(present.checked_mul(8).ok_or("f64 cells overflow")?)?;
                DynCells::F64(
                    raw.chunks_exact(8)
                        .map(|c| {
                            let mut a = [0u8; 8];
                            a.copy_from_slice(c);
                            f64::from_bits(u64::from_le_bytes(a))
                        })
                        .collect(),
                )
            }
            FieldType::Bool => {
                let bits = d.take(present.div_ceil(8))?;
                DynCells::Bool(
                    (0..present)
                        .map(|i| (bits[i / 8] >> (i % 8)) & 1 == 1)
                        .collect(),
                )
            }
        };
        b.dyn_columns.push(DynColumn {
            name,
            field_type,
            cells,
            validity,
        });
    }

    match d.u8()? {
        0 => {}
        1 => {
            b.dyn_col_dicts.reserve(columns);
            for c in 0..columns {
                match d.u8()? {
                    0 => b.dyn_col_dicts.push(None),
                    1 => {
                        let distinct_count = d.count(1)?;
                        let mut distinct = Vec::with_capacity(distinct_count);
                        for _ in 0..distinct_count {
                            distinct.push(d.bytes()?.to_vec());
                        }
                        let cells = b.dyn_columns[c].cells.len();
                        let mut ids = Vec::with_capacity(cells.min(d.remaining()));
                        for _ in 0..cells {
                            ids.push(d.u32var()?);
                        }
                        b.dyn_col_dicts.push(Some(StrColumnDict { distinct, ids }));
                    }
                    flag => return Err(format!("dictionary flag {flag}")),
                }
            }
        }
        flag => return Err(format!("dictionaries flag {flag}")),
    }

    b.residual_attrs.reserve(n);
    for _ in 0..n {
        let count = d.count(2)?;
        let mut row = Vec::with_capacity(count);
        for _ in 0..count {
            let k = d.string()?;
            row.push((k, d.attr(0)?));
        }
        b.residual_attrs.push(row);
    }
    if d.remaining() != 0 {
        return Err(format!("{} trailing bytes", d.remaining()));
    }
    b.validate().map_err(|e| e.to_string())?;
    Ok((source_rows, b))
}

fn decode_entries(buf: &[u8], out: &mut Vec<ChunkEntry>) -> DecResult<()> {
    let mut d = Dec { buf, pos: 0 };
    let n = d.count(30)?;
    out.reserve(n);
    for _ in 0..n {
        let ordinal = d.u32var()?;
        let id = LogStreamId(d.array()?);
        let input_ordinal = d.u32var()?;
        let mut key = || -> DecResult<FullKey> {
            Ok(FullKey {
                ts_ns: d.ivar()?,
                input_ordinal,
                source_row: d.uvar()?,
            })
        };
        let first = key()?;
        let last = key()?;
        out.push(ChunkEntry {
            stream: StreamKey { ordinal, id },
            input_ordinal,
            first,
            last,
            rows: d.u32var()?,
            extent: d.u32var()?,
            offset: d.uvar()?,
            len: d.u32var()?,
            crc: u32::from_le_bytes(d.array()?),
        });
    }
    if d.remaining() != 0 {
        return Err(format!("{} trailing bytes", d.remaining()));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    // TESTS
}
