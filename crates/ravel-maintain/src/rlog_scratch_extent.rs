//! Scratch extents for the one-pass scatter compaction route (issue #3853,
//! phase 4, task T4a).
//!
//! The route scatters each L0 input's rows by stream into *fragments* and
//! later reads them back one output stream range at a time. A fragment is
//! one stream's rows carried as one [`RunLogBatch`] (a [`ColumnarLogBatch`]
//! with a run tier of constant sets; a columnar push carries
//! [`RunLogBatch::from_cells`] of its batch), split into
//! *pieces*: a piece is one input's rows, sorted by `(ts, source row
//! ordinal)`, and the pieces follow each other in strictly ascending input
//! ordinal ([`Piece`], [`ExtentWriter::push_pieces`]). Across pieces
//! timestamps may go backwards, so a reader treats each piece as one sorted
//! run. [`ExtentWriter`] buffers fragments per range and appends them, many
//! per write call, to large extent files under the unit's scratch
//! directory; [`ExtentReader`] reads them back, verifying each frame's
//! crc32c, either one whole range at a time or by any set of a range's
//! chunk entries ([`ExtentReader::read_entries_runs`], the run-form read the
//! scatter build uses, or [`ExtentReader::read_entries`]), so a stream too
//! large to hold at once can be loaded in windows chosen from the entries'
//! first and last keys, by several threads sharing one reader.
//!
//! # Not durable, not published
//!
//! Scratch is never durable state (ADR-3853 D2): a restart discards every
//! extent and the unit rebuilds from object storage. The layout below is
//! private to one process, unversioned on the wire and never published, so
//! it is not one of the frozen formats. Every frame still starts with
//! [`MAGIC`] and [`FORMAT`], so a frame whose magic or format byte is not
//! this build's is refused as [`ExtentError::StaleFormat`] rather than
//! misread.
//!
//! # Frame
//!
//! An extent file is a sequence of frames. A frame is a 12-byte header
//! (`MAGIC`, `FORMAT`, a kind byte, a flags byte whose bit 0 marks a zstd
//! body and bit 1 an lz4 block body, one reserved zero byte, and the
//! uncompressed payload length as a little-endian `u32`) followed by the
//! body. The crc32c of the whole frame,
//! header included, lives in the chunk directory (in memory, or in its own
//! spill file), not in the extent, so a reader checks the bytes it got
//! against what the writer wrote.
//!
//! # Fragment payload
//!
//! The payload opens with the piece table: the piece count, then for each
//! piece its input ordinal (the first as it is, each later one as its
//! difference from the one before, so at least 1) and its row count, all
//! unsigned LEB128. Then the cell section, a flat, single-pass
//! serialization of the cell tier's own buffers (only cell-form cells):
//! unsigned LEB128 for counts, lengths, flags and ids;
//! zigzag LEB128 deltas for `ts_ns` (sorted within a piece, so deltas are
//! small), and `observed_ts_ns` as its difference from `ts_ns`; packed
//! bitmaps for validity and `Bool` cells; raw bytes for string data, trace
//! and span ids, and `f64` bit patterns (NaN payloads and `-0.0` survive).
//! The source row ordinals ride in the payload as zigzag deltas. Every
//! dynamic column is carried by `(name, type)`, its validity, its cells
//! and, for a `Bytes` column, the original of each nested `List`/`Map`
//! cell; a column's dictionary shape and every row's residual attributes
//! are carried as they are. Nothing in it depends on an output writer's
//! field ids. The rows of the batch are the pieces' rows concatenated in
//! piece order; a decode refuses a table that is empty, holds an empty
//! piece, repeats or lowers an input ordinal, or whose row counts do not
//! sum to the batch's.
//!
//! The payload ends with the run tier: the run column count, then each run
//! column's name, type byte, table entry count and table, its cells laid
//! out as a column's present cells are (nested originals included); the set
//! count, then each set's pair count and `(run column, entry)` pairs, set 0
//! first; then, piece by piece, the piece's run count and each run's set id
//! and row end relative to the piece's first row. A run that spans a piece
//! boundary is written once per piece, clipped as [`RunLogBatch::slice`]
//! clips it, so every piece's runs are whole within it and end at its row
//! count, which a decode checks.
//!
//! A decode checks the structure, everything an index or a length depends
//! on, and builds the batch through [`RunLogBatch::new_trusted`], which
//! checks the cell tier's structure, each run column's, and each set and
//! run, and not their content (the UTF-8 of `Str` cells and table entries,
//! nested cells and entries against their bytes, dictionary entries against
//! cell bytes): the writer validated the batch, run tier included, before
//! encoding it, and the frame's crc32c proves the bytes read are the bytes
//! it wrote.
//!
//! Why this and not the RLOG block codec or Arrow IPC: the round trip must
//! reproduce the batch exactly (dictionary shape, residuals, nested
//! originals), which the tests here pin field by field, and a fragment of a
//! few rows would be outweighed by per-column page headers, dictionaries
//! and bloom filters. A fragment is written once and read once, so a format
//! with no index beyond the chunk directory costs nothing. Each fragment
//! body is one lz4 block, or one standalone zstd frame when
//! [`ExtentConfig::zstd_level`] names a level; a frame keeps the raw body
//! when compression does not make it smaller. The writer compresses zstd
//! through one context it keeps. Each read call takes a set of read buffers
//! and a decompression context; between calls a reader keeps at most
//! `READ_SCRATCH_KEEP_SETS` (two) such sets, each of at most
//! `READ_SCRATCH_KEEP_BYTES` (16 MiB), and frees any other when its call
//! returns.
//!
//! # Chunk directory
//!
//! Each fragment has one [`ChunkEntry`]: its stream, row and piece counts,
//! lowest and highest input ordinal, the smallest first key and the largest
//! last key over its pieces, and where its frame is. Every one of those is
//! exact, not a loose bound: the keys are the smallest and largest
//! [`FullKey`] of any row in the fragment. A range's entries are listed in
//! directory order, stream, then lowest input ordinal, then first key; for
//! a fragment of many pieces that is a stable listing order, not the merge
//! order of its rows. A read checks the decoded piece table against the
//! entry: piece count, rows, input ordinal bounds and key bounds.
//!
//! # Write calls and scratch accounting
//!
//! [`ExtentWriter::push_pieces`] checks a fragment before it encodes
//! anything: the piece table (non-empty, no empty piece, input ordinals
//! strictly ascending, row counts summing to the batch's), one source row
//! ordinal per row, [`ColumnarLogBatch::validate`] once over the whole
//! batch, exactly one stream and that stream's id, `(ts, source row)`
//! strictly increasing inside each piece, and a stream ordinal inside one of
//! the writer's ranges. A refused fragment writes nothing.
//! [`ExtentWriter::push_run_pieces`] checks the same, with
//! [`RunLogBatch::validate`] in place of [`ColumnarLogBatch::validate`], so
//! the run tier's table entries are validated once too, on write.
//! [`ExtentReader::read_range`] and [`ExtentReader::read_entries`] hand back
//! [`RunLogBatch::into_columnar`] of each fragment; their `_runs` forms hand
//! back the run batch.
//!
//! The writer encodes each fragment on [`ExtentWriter::push_pieces`] into
//! its range's pending buffer and issues one `write_all` per flush, when the
//! pending bytes reach [`ExtentConfig::buffer_budget_bytes`] or at
//! [`ExtentWriter::finish`]. Each flush lays its frames out range by range,
//! so one range's frames from one flush are contiguous, and the reader
//! fetches each contiguous run of a range's frames with one read and never
//! reads another range's frames. Every append is charged to the
//! unit's [`ScratchAllowance`] first; a refused charge is
//! [`ExtentError::ReservationExhausted`] with nothing written.
//!
//! All I/O here is blocking; an async caller runs it on the blocking pool.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use ravel_logseg::columnar_batch::{
    Bitmap, BytesCells, ColumnarLogBatch, DynCells, DynColumn, StrColumnDict, VarBytes,
};
use ravel_logseg::record::FieldType;
use ravel_logseg::run_batch::{RunColumn, RunLogBatch};
use ravel_logseg::{AttrValue, LogStreamId};

use crate::unit_impact::UnitScratch;

/// The first four bytes of every scratch frame.
pub const MAGIC: [u8; 4] = *b"RvSx";
/// The scratch layout this build writes and reads: 2 carries a piece table
/// in every fragment payload and piece bounds in every spilled directory
/// entry; 3 adds lz4 block bodies ([`FLAG_LZ4`]); 4 adds the run tier to
/// every fragment payload.
pub const FORMAT: u8 = 4;
/// The frame kind of a fragment.
const KIND_FRAGMENT: u8 = 1;
/// The frame kind of a spilled chunk-directory segment.
const KIND_DIRECTORY: u8 = 2;
/// Flags bit 0: the body is one zstd frame.
const FLAG_ZSTD: u8 = 1;
/// Flags bit 1: the body is one lz4 block.
const FLAG_LZ4: u8 = 2;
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
/// of `bytes` or refuses it, before it is issued. It has the shape of the
/// two-level merge's per-unit cap (`ScratchCap::charge` in `rlog.rs`), so
/// that cap can implement it.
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
    /// A fragment read back whole and checked whose run tier
    /// [`RunLogBatch::into_columnar`] refuses to expand (a column past the
    /// byte limit), so only the run-form reads can return it.
    #[error("scratch fragment in {path:?} at offset {offset} does not expand to columnar: {why}")]
    Expand {
        /// The extent file.
        path: PathBuf,
        /// The frame's byte offset in it.
        offset: u64,
        /// Why the expansion refused it.
        why: String,
    },
    /// The writer's configuration or ranges are unusable.
    #[error("scratch extent configuration refused: {0}")]
    InvalidConfig(String),
    /// A range index past the reader's ranges, or one already read or
    /// released (its bytes may be gone).
    #[error("scratch range {range}: {why}")]
    Range {
        /// The range index.
        range: usize,
        /// Why it cannot be read.
        why: &'static str,
    },
    /// A chunk entry this reader did not list: another writer's, or one whose
    /// stream, keys, extent, offset, length or crc match none of its chunks.
    #[error("scratch chunk entry at extent {extent} offset {offset} is not this reader's: {why}")]
    UnknownEntry {
        /// The entry's extent.
        extent: u32,
        /// The entry's offset.
        offset: u64,
        /// Why it is refused.
        why: &'static str,
    },
    /// An earlier append failed after its bytes were charged, so the
    /// writer's extents may no longer match its directory and a retry would
    /// charge those bytes again; the unit rebuilds from object storage.
    #[error("scratch extent writer failed earlier; its extents are incomplete")]
    WriterFailed,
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
    /// Pending frames and the flush buffer together hold about twice this
    /// (one frame more than the budget, copied once).
    pub buffer_budget_bytes: usize,
    /// Start a new extent file when a flush would take the current one past
    /// this many bytes (an extent never splits a flush).
    pub extent_target_bytes: u64,
    /// Spill the in-memory chunk directory to scratch once its entries take
    /// more than this many bytes.
    pub directory_memory_budget_bytes: usize,
    /// zstd level per frame, or `None` for lz4 block frames.
    pub zstd_level: Option<i32>,
    /// Whether a release punches the range's frames out of an extent that
    /// is still in use, on Linux. When false the release still deletes an
    /// extent no unreleased range uses and truncates the tail of one in use
    /// ([`ExtentReader::release_range`]), and the frames between stay on
    /// disk until one of those.
    pub punch_released: bool,
}

/// lz4 block frames. On the 57-field profile fixture at 4 GiB of group
/// memory, push + read back took 5.15 us/record against zstd 1's 5.73 and
/// zstd -1's 5.80, for scratch at 3.15x stored against 2.25x and 2.82x; raw
/// frames wrote more than the 6x scratch need those runs set (two runs
/// each, benchmarks/rlog-compaction/scatter-scratch-2026-12-07.md).
const DEFAULT_ZSTD_LEVEL: Option<i32> = None;

impl Default for ExtentConfig {
    fn default() -> Self {
        ExtentConfig {
            buffer_budget_bytes: 8 << 20,
            extent_target_bytes: 256 << 20,
            directory_memory_budget_bytes: 64 << 20,
            zstd_level: DEFAULT_ZSTD_LEVEL,
            punch_released: true,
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

/// One input's rows in a fragment: the input and how many rows. A
/// fragment's pieces are in strictly ascending input ordinal and its rows
/// are theirs concatenated in piece order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Piece {
    /// The input the piece's rows came from, in canonical input order.
    pub input_ordinal: u32,
    /// The piece's row count, at least 1.
    pub rows: u32,
}

/// One chunk-directory entry: where a fragment's frame is and what it holds.
/// Every field describing the fragment is exact for the whole fragment, so
/// a caller can plan a window from entries alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkEntry {
    /// The fragment's stream.
    pub stream: StreamKey,
    /// The lowest input ordinal of its pieces (its first piece's).
    pub lowest_input: u32,
    /// The highest input ordinal of its pieces (its last piece's).
    pub highest_input: u32,
    /// The smallest first key over its pieces: the smallest key of any of
    /// its rows.
    pub first: FullKey,
    /// The largest last key over its pieces: the largest key of any of its
    /// rows.
    pub last: FullKey,
    /// Its row count.
    pub rows: u32,
    /// Its piece count.
    pub pieces: u32,
    /// The extent file holding the frame.
    pub extent: u32,
    /// The frame's offset in that extent.
    pub offset: u64,
    /// The frame's length, header included.
    pub len: u32,
    /// The crc32c of the whole frame.
    pub crc: u32,
    /// The writer that wrote the frame, so a reader refuses an entry of
    /// another writer's extents.
    writer: u64,
}

impl ChunkEntry {
    /// The directory order: stream, then lowest input, then first key.
    fn order_key(&self) -> (StreamKey, u32, FullKey) {
        (self.stream, self.lowest_input, self.first)
    }
}

/// A fragment read back from scratch: its rows and the piece table that
/// splits them by input. Each piece's rows are a sorted run by `(ts, source
/// row)`; [`Self::piece_rows`] gives a piece's rows as a range of the
/// batch's rows, without copying them.
///
/// `B` is the batch form: a [`ColumnarLogBatch`] from [`ExtentReader::read_range`]
/// and [`ExtentReader::read_entries`], a [`RunLogBatch`] from their `_runs`
/// forms.
#[derive(Clone, Debug, PartialEq)]
pub struct ScratchFragment<B = ColumnarLogBatch> {
    /// The fragment's stream.
    pub stream: StreamKey,
    /// Each row's ordinal in its piece's input.
    pub source_rows: Vec<u64>,
    /// The rows.
    pub batch: B,
    pieces: Vec<Piece>,
    /// `starts[k]` is piece `k`'s first row; one more entry than pieces,
    /// the last the row count.
    starts: Vec<usize>,
}

impl<B> ScratchFragment<B> {
    fn new(stream: StreamKey, pieces: Vec<Piece>, source_rows: Vec<u64>, batch: B) -> Self {
        let mut starts = Vec::with_capacity(pieces.len() + 1);
        let mut at = 0usize;
        starts.push(at);
        for p in &pieces {
            at += p.rows as usize;
            starts.push(at);
        }
        ScratchFragment {
            stream,
            source_rows,
            batch,
            pieces,
            starts,
        }
    }

    /// The piece table, in piece order (strictly ascending input ordinal).
    pub fn pieces(&self) -> &[Piece] {
        &self.pieces
    }

    /// Piece `piece`'s rows, as a range of the batch's rows, or `None` past
    /// the last piece.
    pub fn piece_rows(&self, piece: usize) -> Option<Range<usize>> {
        Some(*self.starts.get(piece)?..*self.starts.get(piece + 1)?)
    }

    /// Piece `piece`'s input ordinal, or `None` past the last piece.
    pub fn piece_input(&self, piece: usize) -> Option<u32> {
        self.pieces.get(piece).map(|p| p.input_ordinal)
    }

    /// Each piece as its input ordinal and its rows' range, in piece order.
    pub fn piece_ranges(&self) -> impl Iterator<Item = (u32, Range<usize>)> + '_ {
        self.pieces
            .iter()
            .zip(self.starts.windows(2))
            .map(|(p, w)| (p.input_ordinal, w[0]..w[1]))
    }

    /// [`Self::piece_ranges`], under the name the scatter route's callers
    /// use. Each item is a piece, not a run of the run tier.
    pub fn runs(&self) -> impl Iterator<Item = (u32, Range<usize>)> + '_ {
        self.piece_ranges()
    }
}

/// What the extents cost, so the route's scratch traffic is measurable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExtentCounters {
    /// Fragments pushed.
    pub fragments_written: u64,
    /// Pieces of the fragments pushed.
    pub pieces_written: u64,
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
    /// Fragments read back, by [`ExtentReader::read_range`],
    /// [`ExtentReader::read_entries`] and their `_runs` forms.
    pub fragments_read: u64,
    /// Pieces of the fragments read back.
    pub pieces_read: u64,
    /// Rows of the fragments read back.
    pub rows_read: u64,
    /// Positioned reads issued, extent regions and directory spill segments.
    pub read_calls: u64,
    /// Bytes those reads returned, as stored.
    pub bytes_read: u64,
    /// Scratch bytes still held: written, less the frames of every released
    /// range and the directory spill file once deleted. A range's frames
    /// leave this figure when it is released, whether or not the platform
    /// gave their file space back at once.
    pub live_bytes: u64,
    /// The most `live_bytes` has been. Writes add to `live_bytes` and a
    /// release takes its range's bytes off at once, so a released range does
    /// not count toward a peak reached after its release.
    pub peak_live_bytes: u64,
    /// Scratch bytes still on disk: written, less the bytes punched out,
    /// truncated away and deleted, each byte taken off once. A released
    /// range's frames stay in this figure until one of the three gives their
    /// space back. It counts frame bytes, not file-system blocks, so the
    /// blocks a punch frees can be fewer ([`Self::punch_bytes`]).
    pub allocated_bytes: u64,
    /// The most `allocated_bytes` has been.
    pub peak_allocated_bytes: u64,
    /// Hole punches that succeeded, one per contiguous run of a released
    /// range's frames in an extent still in use. 0 with
    /// [`ExtentConfig::punch_released`] off, and off Linux.
    pub punch_calls: u64,
    /// Bytes of the runs those punches covered. The file system frees the
    /// whole blocks inside a run, so it can free less.
    pub punch_bytes: u64,
}

impl ExtentCounters {
    /// `bytes` were appended to scratch. `unit` is told of it, as
    /// [`Self::freed`] tells it.
    fn wrote(&mut self, bytes: u64, unit: Option<&UnitScratch>) {
        self.write_calls += 1;
        self.bytes_written += bytes;
        self.live_bytes += bytes;
        self.peak_live_bytes = self.peak_live_bytes.max(self.live_bytes);
        self.allocated_bytes += bytes;
        self.peak_allocated_bytes = self.peak_allocated_bytes.max(self.allocated_bytes);
        if let Some(unit) = unit {
            unit.wrote(bytes);
        }
    }

    /// `bytes` of scratch went back to the file system.
    fn freed(&mut self, bytes: u64, unit: Option<&UnitScratch>) {
        let bytes = bytes.min(self.allocated_bytes);
        self.allocated_bytes -= bytes;
        if let Some(unit) = unit {
            unit.freed(bytes);
        }
    }
}

/// One spilled run of a range's directory entries.
#[derive(Clone, Copy, Debug)]
struct SpillSegment {
    offset: u64,
    len: u32,
    crc: u32,
}

/// One range's frames in one extent.
#[derive(Clone, Copy, Debug, Default)]
struct ExtentShare {
    /// The bytes of the range's frames there.
    bytes: u64,
    /// The end offset of its last frame there.
    end: u64,
}

/// One range's share of the chunk directory.
#[derive(Debug, Default)]
struct RangeDirectory {
    entries: Vec<ChunkEntry>,
    spilled: Vec<SpillSegment>,
    extents: BTreeMap<u32, ExtentShare>,
    /// Reader side: `spilled` is decoded into `entries`, which are sorted.
    sorted: bool,
}

impl RangeDirectory {
    /// Whether `e` is one of the range's entries; they must be sorted.
    fn holds(&self, e: &ChunkEntry) -> bool {
        let key = e.order_key();
        let from = self.entries.partition_point(|x| x.order_key() < key);
        self.entries[from..]
            .iter()
            .take_while(|x| x.order_key() == key)
            .any(|x| x == e)
    }
}

/// The index of the range holding stream ordinal `ordinal`.
fn range_index(ranges: &[Range<u32>], ordinal: u32) -> Option<usize> {
    let i = ranges.partition_point(|r| r.end <= ordinal);
    ranges
        .get(i)
        .is_some_and(|r| r.contains(&ordinal))
        .then_some(i)
}

/// A writer's frame compression.
enum Compressor {
    Lz4,
    Zstd(zstd::bulk::Compressor<'static>),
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
    /// Unique among the process's writers; stamped on every entry.
    id: u64,
    config: ExtentConfig,
    ranges: Vec<Range<u32>>,
    allowance: Arc<dyn ScratchAllowance>,
    pending: Vec<PendingRange>,
    pending_bytes: usize,
    flush_buf: Vec<u8>,
    payload_buf: Vec<u8>,
    /// The fragment being pushed's runs, `(row end, set)`.
    run_buf: Vec<(u32, u32)>,
    /// How every frame is compressed, into `compressed_buf`; `None` writes
    /// raw frames, which only tests ask for.
    compressor: Option<Compressor>,
    compressed_buf: Vec<u8>,
    extents: Vec<Extent>,
    directory: Vec<RangeDirectory>,
    in_memory_entries: usize,
    spill: Option<Extent>,
    counters: ExtentCounters,
    unit: Option<Arc<UnitScratch>>,
    /// An append failed after the allowance was charged for it.
    failed: bool,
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
        let dir = unit_dir.join(format!("{EXTENT_DIR_PREFIX}{}-{seq}", std::process::id()));
        let compressor = match config.zstd_level {
            Some(level) => Compressor::Zstd(
                zstd::bulk::Compressor::new(level)
                    .map_err(io_err("create compression context", Path::new("")))?,
            ),
            None => Compressor::Lz4,
        };
        std::fs::create_dir(&dir).map_err(io_err("create directory", &dir))?;
        let n = ranges.len();
        Ok(ExtentWriter {
            dir: Some(dir),
            id: seq,
            config,
            ranges,
            allowance,
            pending: (0..n).map(|_| PendingRange::default()).collect(),
            pending_bytes: 0,
            flush_buf: Vec::new(),
            payload_buf: Vec::new(),
            run_buf: Vec::new(),
            compressor: Some(compressor),
            compressed_buf: Vec::new(),
            extents: Vec::new(),
            directory: (0..n).map(|_| RangeDirectory::default()).collect(),
            in_memory_entries: 0,
            spill: None,
            counters: ExtentCounters::default(),
            unit: None,
            failed: false,
        })
    }

    /// Report every change of [`ExtentCounters::allocated_bytes`], here and
    /// in the reader [`Self::finish`] returns, to `unit`.
    pub(crate) fn for_unit(mut self, unit: Option<Arc<UnitScratch>>) -> Self {
        self.unit = unit;
        self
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

    /// Buffer one fragment of one piece: `batch` holds `stream`'s rows from
    /// input `input_ordinal`, sorted by `(ts, source row)`, with
    /// `source_rows[i]` row `i`'s ordinal in that input. It is
    /// [`Self::push_pieces`] with one piece of all the batch's rows.
    pub fn push(
        &mut self,
        stream: StreamKey,
        input_ordinal: u32,
        source_rows: &[u64],
        batch: &ColumnarLogBatch,
    ) -> Result<()> {
        let n = batch.num_rows;
        let Ok(rows) = u32::try_from(n) else {
            return Err(ExtentError::InvalidFragment(format!(
                "{n} rows is more than a fragment holds"
            )));
        };
        self.push_pieces(
            stream,
            &[Piece {
                input_ordinal,
                rows,
            }],
            source_rows,
            batch,
        )
    }

    /// Buffer one fragment: `batch` holds `stream`'s rows from the inputs of
    /// `pieces`, piece by piece in piece order, each piece's rows sorted by
    /// `(ts, source row)`, with `source_rows[i]` row `i`'s ordinal in its
    /// piece's input. Flushes when the pending frames reach the buffer
    /// budget.
    ///
    /// Refused with [`ExtentError::InvalidFragment`], nothing written and
    /// the writer still usable: an empty piece table or batch, an empty
    /// piece, input ordinals not strictly ascending, piece row counts that
    /// do not sum to the batch's rows, a source row count that is not the
    /// batch's, a batch that fails [`ColumnarLogBatch::validate`] or does
    /// not carry exactly `stream`, rows not strictly increasing by `(ts,
    /// source row)` inside a piece, or a stream outside every range.
    ///
    /// It is [`Self::push_run_pieces`] of [`RunLogBatch::from_cells`] of
    /// `batch`, and writes the same bytes, without copying the batch.
    pub fn push_pieces(
        &mut self,
        stream: StreamKey,
        pieces: &[Piece],
        source_rows: &[u64],
        batch: &ColumnarLogBatch,
    ) -> Result<()> {
        if self.failed {
            return Err(ExtentError::WriterFailed);
        }
        self.run_buf.clear();
        self.run_buf
            .push((u32::try_from(batch.num_rows).unwrap_or(u32::MAX), 0));
        self.push_checked(stream, pieces, source_rows, batch, None)
    }

    /// Buffer one run-form fragment: [`Self::push_pieces`] with `batch`'s
    /// run tier carried as it is, refused on the same grounds with
    /// [`RunLogBatch::validate`] in place of [`ColumnarLogBatch::validate`],
    /// so a table entry the cell tier would refuse is refused here. The
    /// frame carries `batch`'s runs clipped to each piece as
    /// [`RunLogBatch::slice`] clips them, so a run that spans a piece
    /// boundary reads back as one run per piece.
    pub fn push_run_pieces(
        &mut self,
        stream: StreamKey,
        pieces: &[Piece],
        source_rows: &[u64],
        batch: &RunLogBatch,
    ) -> Result<()> {
        if self.failed {
            return Err(ExtentError::WriterFailed);
        }
        self.run_buf.clear();
        for k in 0..batch.num_runs() {
            if let Some((rows, set)) = batch.run(k) {
                self.run_buf
                    .push((u32::try_from(rows.end).unwrap_or(u32::MAX), set));
            }
        }
        self.push_checked(stream, pieces, source_rows, batch.cells(), Some(batch))
    }

    /// The checks and the append of [`Self::push_pieces`]: `batch` is the
    /// cell tier, `runs` the run batch it belongs to (`None` for a columnar
    /// push), and `run_buf` holds the runs as `(row end, set)`. The cells,
    /// and a run batch's table entries, are validated here, once.
    fn push_checked(
        &mut self,
        stream: StreamKey,
        pieces: &[Piece],
        source_rows: &[u64],
        batch: &ColumnarLogBatch,
        runs: Option<&RunLogBatch>,
    ) -> Result<()> {
        let invalid = |why: String| Err(ExtentError::InvalidFragment(why));
        let n = batch.num_rows;
        if n == 0 {
            return invalid("a fragment holds at least one row".into());
        }
        let Ok(rows) = u32::try_from(n) else {
            return invalid(format!("{n} rows is more than a fragment holds"));
        };
        let Ok(piece_count) = u32::try_from(pieces.len()) else {
            return invalid(format!(
                "{} pieces is more than a fragment holds",
                pieces.len()
            ));
        };
        let (Some(first_piece), Some(last_piece)) = (pieces.first(), pieces.last()) else {
            return invalid("a fragment holds at least one piece".into());
        };
        if let Some(k) = pieces.iter().position(|p| p.rows == 0) {
            return invalid(format!("piece {k} is empty"));
        }
        if let Some(k) = pieces
            .windows(2)
            .position(|w| w[1].input_ordinal <= w[0].input_ordinal)
        {
            return invalid(format!(
                "piece {} input {} does not follow piece {k} input {}",
                k + 1,
                pieces[k + 1].input_ordinal,
                pieces[k].input_ordinal
            ));
        }
        let piece_rows: u64 = pieces.iter().map(|p| u64::from(p.rows)).sum();
        if piece_rows != u64::from(rows) {
            return invalid(format!("pieces hold {piece_rows} rows, the batch {n}"));
        }
        if source_rows.len() != n {
            return invalid(format!(
                "{} source row ordinals for {n} rows",
                source_rows.len()
            ));
        }
        match runs {
            None => batch.validate().map_err(|e| e.to_string()),
            Some(r) => r.validate().map_err(|e| e.to_string()),
        }
        .map_err(ExtentError::InvalidFragment)?;
        if batch.stream_ids.as_slice() != [stream.id] {
            return invalid(format!(
                "a fragment carries exactly stream {}, the batch lists {} streams",
                stream.id.to_hex(),
                batch.stream_ids.len()
            ));
        }
        let key = |i: usize, input_ordinal: u32| FullKey {
            ts_ns: batch.ts_ns[i],
            input_ordinal,
            source_row: source_rows[i],
        };
        let mut first = key(0, first_piece.input_ordinal);
        let mut last = first;
        let mut start = 0usize;
        for (k, p) in pieces.iter().enumerate() {
            let end = start + p.rows as usize;
            if let Some(i) = (start + 1..end).find(|&i| {
                (batch.ts_ns[i], source_rows[i]) <= (batch.ts_ns[i - 1], source_rows[i - 1])
            }) {
                return invalid(format!(
                    "row {i} of piece {k} does not sort after row {} by (ts, source row)",
                    i - 1
                ));
            }
            first = first.min(key(start, p.input_ordinal));
            last = last.max(key(end - 1, p.input_ordinal));
            start = end;
        }
        let Some(range) = self.range_of(stream.ordinal) else {
            return invalid(format!(
                "stream ordinal {} is in none of the writer's ranges",
                stream.ordinal
            ));
        };

        self.payload_buf.clear();
        encode_payload(&mut self.payload_buf, pieces, source_rows, batch)?;
        encode_run_tier(&mut self.payload_buf, pieces, runs, &self.run_buf)?;
        let raw_len = u32::try_from(self.payload_buf.len()).map_err(|_| {
            ExtentError::InvalidFragment(format!(
                "a {}-byte payload does not fit a frame",
                self.payload_buf.len()
            ))
        })?;
        let payload = &self.payload_buf;
        let flags = match self.compressor.as_mut() {
            Some(Compressor::Lz4) => {
                // Grown, never shrunk, so it is zero-filled only as it grows.
                let bound = lz4_flex::block::get_maximum_output_size(payload.len());
                if self.compressed_buf.len() < bound {
                    self.compressed_buf.resize(bound, 0);
                }
                let n = lz4_flex::block::compress_into(payload, &mut self.compressed_buf)
                    .map_err(|e| ExtentError::InvalidFragment(format!("lz4: {e}")))?;
                (n < payload.len()).then_some((FLAG_LZ4, n))
            }
            Some(Compressor::Zstd(z)) => {
                self.compressed_buf.clear();
                self.compressed_buf
                    .reserve(zstd::zstd_safe::compress_bound(payload.len()));
                z.compress_to_buffer(payload, &mut self.compressed_buf)
                    .map_err(io_err("compress fragment", Path::new("")))?;
                let n = self.compressed_buf.len();
                (n < payload.len()).then_some((FLAG_ZSTD, n))
            }
            None => None,
        };
        let (flags, body) = match flags {
            Some((flags, n)) => (flags, &self.compressed_buf[..n]),
            None => (0, &payload[..]),
        };
        let pending = &mut self.pending[range];
        let rel = pending.bytes.len();
        push_header(&mut pending.bytes, KIND_FRAGMENT, flags, raw_len);
        pending.bytes.extend_from_slice(body);
        let frame_len = pending.bytes.len() - rel;
        let Ok(len) = u32::try_from(frame_len) else {
            pending.bytes.truncate(rel);
            return invalid(format!("a {frame_len}-byte frame does not fit"));
        };
        let crc = crc32c::crc32c(&pending.bytes[rel..]);
        pending.entries.push(ChunkEntry {
            stream,
            lowest_input: first_piece.input_ordinal,
            highest_input: last_piece.input_ordinal,
            first,
            last,
            rows,
            pieces: piece_count,
            extent: 0,
            offset: rel as u64,
            len,
            crc,
            writer: self.id,
        });
        self.pending_bytes += len as usize;
        self.counters.fragments_written += 1;
        self.counters.pieces_written += u64::from(piece_count);
        self.counters.rows_written += u64::from(rows);
        self.counters.payload_bytes += u64::from(raw_len);
        if self.pending_bytes >= self.config.buffer_budget_bytes {
            self.flush()?;
        }
        Ok(())
    }

    fn range_of(&self, ordinal: u32) -> Option<usize> {
        range_index(&self.ranges, ordinal)
    }

    /// Append every pending frame to the current extent in one write call,
    /// range by range, after charging the allowance.
    pub fn flush(&mut self) -> Result<()> {
        if self.failed {
            return Err(ExtentError::WriterFailed);
        }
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
        let Ok(extent_u32) = u32::try_from(extent_id) else {
            return Err(ExtentError::InvalidConfig(
                "more than u32::MAX extents".into(),
            ));
        };
        if !self.allowance.charge(total) {
            return Err(ExtentError::ReservationExhausted {
                bytes: total,
                path: extent_path,
            });
        }
        // The charge is not refunded, so any failure past it fails the
        // writer: a retry would charge the same pending bytes again.
        if roll {
            let file = match File::options()
                .append(true)
                .create_new(true)
                .read(true)
                .open(&extent_path)
            {
                Ok(file) => file,
                Err(e) => {
                    self.failed = true;
                    return Err(io_err("create extent", &extent_path)(e));
                }
            };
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
            let share = directory.extents.entry(extent_u32).or_default();
            share.bytes += pending.bytes.len() as u64;
            share.end = at + pending.bytes.len() as u64;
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
        if let Err(e) = extent.file.write_all(&self.flush_buf) {
            self.failed = true;
            return Err(io_err("append extent", &extent_path)(e));
        }
        extent.len += total;
        self.counters.wrote(total, self.unit.as_deref());
        self.pending_bytes = 0;
        if self.in_memory_entries * size_of::<ChunkEntry>()
            > self.config.directory_memory_budget_bytes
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
            let file = match File::options()
                .append(true)
                .create_new(true)
                .read(true)
                .open(&path)
            {
                Ok(file) => file,
                Err(e) => {
                    self.failed = true;
                    return Err(io_err("create directory spill", &path)(e));
                }
            };
            self.spill = Some(Extent {
                path: path.clone(),
                file,
                len: 0,
            });
        }
        if let Some(spill) = self.spill.as_mut() {
            if let Err(e) = spill.file.write_all(&self.flush_buf) {
                self.failed = true;
                return Err(io_err("append directory spill", &path)(e));
            }
            spill.len += total;
        }
        for (range, segment) in segments {
            let directory = &mut self.directory[range];
            directory.spilled.push(segment);
            directory.entries.clear();
        }
        self.in_memory_entries = 0;
        self.counters.wrote(total, self.unit.as_deref());
        self.counters.directory_spills += 1;
        Ok(())
    }

    /// Flush what is pending and hand the extents to a reader.
    pub fn finish(mut self) -> Result<ExtentReader> {
        self.flush()?;
        let dir = self.dir.take();
        let mut extent_refs = vec![0usize; self.extents.len()];
        for directory in &self.directory {
            for &e in directory.extents.keys() {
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
            .map(|(Extent { path, file, len }, refs)| {
                Some(ExtentSlot {
                    file: Arc::new(ExtentFile { path, file }),
                    refs,
                    len,
                    punched: BTreeMap::new(),
                })
            })
            .collect();
        let ranges = std::mem::take(&mut self.ranges);
        let n = ranges.len();
        Ok(ExtentReader {
            dir,
            ranges,
            state: Mutex::new(ReaderState {
                writer: self.id,
                directory: std::mem::take(&mut self.directory),
                extents,
                spill: self.spill.take().map(|s| (s, spill_refs)),
                read: vec![false; n],
                released: vec![false; n],
                counters: self.counters,
                unit: self.unit.take(),
                punch_released: self.config.punch_released,
                punch_failed: false,
            }),
            scratch: Mutex::new(Vec::new()),
        })
    }
}

impl Drop for ExtentWriter {
    fn drop(&mut self) {
        if let Some(dir) = self.dir.take()
            && remove_extent_dir(&dir)
        {
            self.counters
                .freed(self.counters.allocated_bytes, self.unit.as_deref());
        }
    }
}

/// Remove a writer's subdirectory, logging a failure. Whether it is gone.
fn remove_extent_dir(dir: &Path) -> bool {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(e) => {
            tracing::warn!(
                dir = %dir.display(),
                error = %e,
                "scatter scratch extent removal failed; the next process to lock the scratch directory reclaims it"
            );
            false
        }
    }
}

/// An extent file as the reader holds it. Reads in flight hold it too, so a
/// release that deletes the file never closes it under one of them.
#[derive(Debug)]
struct ExtentFile {
    path: PathBuf,
    file: File,
}

/// A live extent.
#[derive(Debug)]
struct ExtentSlot {
    file: Arc<ExtentFile>,
    /// Unreleased ranges with frames in it.
    refs: usize,
    /// Its length on disk: written, less any tail truncated away.
    len: u64,
    /// The runs punched out of `0..len`, start to end, adjacent ones joined,
    /// so that a truncation or a delete does not count their bytes as freed
    /// again.
    punched: BTreeMap<u64, u64>,
}

impl ExtentSlot {
    /// Record `lo..hi` as punched. Released runs do not overlap: a frame
    /// belongs to one range, and a range is released once.
    fn note_punched(&mut self, mut lo: u64, mut hi: u64) {
        if let Some((&start, &end)) = self.punched.range(..lo).next_back()
            && end == lo
        {
            lo = start;
        }
        if let Some(end) = self.punched.remove(&hi) {
            hi = end;
        }
        self.punched.insert(lo, hi);
    }

    /// The bytes of `from..len` still on disk, forgetting the runs punched
    /// there. `from` is 0 or the end of an unreleased frame, so no punched
    /// run crosses it.
    fn take_allocated_from(&mut self, from: u64) -> u64 {
        let punched: u64 = self
            .punched
            .split_off(&from)
            .iter()
            .map(|(lo, hi)| hi - lo)
            .sum();
        (self.len - from).saturating_sub(punched)
    }
}

/// What the reader's methods change, behind its one lock.
#[derive(Debug)]
struct ReaderState {
    /// The writer whose entries this reader accepts.
    writer: u64,
    directory: Vec<RangeDirectory>,
    /// `None` once deleted.
    extents: Vec<Option<ExtentSlot>>,
    /// The directory spill file with the count of ranges whose spilled
    /// segments are not yet decoded.
    spill: Option<(Extent, usize)>,
    /// [`ExtentReader::read_range`] or [`ExtentReader::read_range_runs`]
    /// was called on the range.
    read: Vec<bool>,
    /// The range's frames are released.
    released: Vec<bool>,
    counters: ExtentCounters,
    unit: Option<Arc<UnitScratch>>,
    /// The writer's [`ExtentConfig::punch_released`].
    punch_released: bool,
    /// A hole punch failed, so the reader tries no more.
    punch_failed: bool,
}

/// Reads fragments back from the extents an [`ExtentWriter`] finished: a
/// whole range with [`Self::read_range`], or any of a range's chunks with
/// [`Self::read_entries`]. Every method takes a shared borrow and the reader
/// is `Sync`, so several threads may read one reader at once. Frames are
/// fetched with positioned reads, which share no file cursor. A range is
/// given back with [`Self::release_range`] (which [`Self::read_range`] does
/// itself); dropping the reader removes the writer's subdirectory.
pub struct ExtentReader {
    dir: Option<PathBuf>,
    ranges: Vec<Range<u32>>,
    state: Mutex<ReaderState>,
    /// Read buffers kept between calls: at most [`READ_SCRATCH_KEEP_SETS`]
    /// sets, each at most [`READ_SCRATCH_KEEP_BYTES`].
    scratch: Mutex<Vec<ReadScratch>>,
}

/// The most bytes of buffers a set kept between read calls may hold; a
/// larger set, grown by a long region, is freed when its call returns.
const READ_SCRATCH_KEEP_BYTES: usize = 16 << 20;

/// The most read buffer sets a reader keeps between calls. A call takes a
/// kept set or starts an empty one, and on return gives it back only while
/// fewer than this many are kept; any other set is freed. Threads that call
/// one reader at once each hold their own set while the call runs, but
/// between calls a reader retains at most `READ_SCRATCH_KEEP_SETS *
/// READ_SCRATCH_KEEP_BYTES` (32 MiB). The scatter route holds one reader per
/// spill worker, so at 16 spill workers its readers retain at most 16 * 2 *
/// 16 MiB = 512 MiB between calls, however many range workers read them.
const READ_SCRATCH_KEEP_SETS: usize = 2;

/// One read call's buffers: the region its frames are read into, the
/// decompression context and output buffer every frame goes through, and
/// the value lengths of one column being decoded. Each grows to the largest
/// it held and never shrinks, so after its first calls a set neither
/// allocates nor zero-fills.
#[derive(Default)]
struct ReadScratch {
    region: Vec<u8>,
    inflater: Inflater,
    lens: Vec<usize>,
}

impl ReadScratch {
    fn bytes(&self) -> usize {
        self.region.capacity()
            + self.inflater.buf.capacity()
            + self.lens.capacity() * std::mem::size_of::<usize>()
    }
}

impl std::fmt::Debug for ExtentReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtentReader")
            .field("dir", &self.dir)
            .field("ranges", &self.ranges)
            .field("counters", &self.counters())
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
        self.lock().counters
    }

    fn lock(&self) -> MutexGuard<'_, ReaderState> {
        // Nothing under the lock is durable and every frame read is checked,
        // so a poisoned lock is used as it is.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The chunk directory entries of range `range`, in directory order:
    /// stream, lowest input, first key. The first call reads the range's spilled
    /// segments, verifying each, and keeps the decoded entries, so each
    /// segment is read once. A range already read by [`Self::read_range`]
    /// or [`Self::read_range_runs`], or released, is an error.
    ///
    /// It takes a shared borrow: the decoded entries are kept behind the
    /// reader's lock.
    pub fn entries(&self, range: usize) -> Result<Vec<ChunkEntry>> {
        let mut state = self.lock();
        state.check_readable(range)?;
        state.load_spilled(range)?;
        Ok(state.directory[range].entries.clone())
    }

    /// The entries [`Self::entries`] returns for range `range`, in the same
    /// order and refused in the same cases, without keeping what it decodes:
    /// a spilled directory is decoded into the returned vector alone and read
    /// again by the next listing, so a caller holds a range's decoded
    /// directory only as long as it holds the vector.
    pub fn peek_entries(&self, range: usize) -> Result<Vec<ChunkEntry>> {
        let mut state = self.lock();
        state.check_readable(range)?;
        state.peek_entries(range)
    }

    /// The directory entries the reader holds in memory over all its ranges.
    #[cfg(test)]
    pub(crate) fn kept_entries(&self) -> usize {
        self.lock().directory.iter().map(|d| d.entries.len()).sum()
    }

    /// Range `range`'s fragments, in directory order, each frame checked
    /// (magic and format, crc32c, kind, body, and the decoded rows and piece
    /// table against the entry). One read per extent region the range occupies. A range
    /// is read once; on success it is released as by
    /// [`Self::release_range`].
    ///
    /// Each batch is [`RunLogBatch::into_columnar`] of what
    /// [`Self::read_range_runs`] returns; a fragment whose run tier does not
    /// expand is [`ExtentError::Expand`].
    pub fn read_range(&self, range: usize) -> Result<Vec<ScratchFragment>> {
        self.read_range_as(range, expand)
    }

    /// [`Self::read_range`] with each batch in run form, as
    /// [`ExtentWriter::push_run_pieces`] wrote it with its runs clipped to
    /// each piece ([`RunLogBatch::from_cells`] of the batch for a fragment
    /// [`ExtentWriter::push_pieces`] wrote, one run per piece). Read back
    /// through [`RunLogBatch::new_trusted`], so the structure of the cell
    /// tier and of every table entry, set and run is checked, and their
    /// content, validated on write, is not.
    pub fn read_range_runs(&self, range: usize) -> Result<Vec<ScratchFragment<RunLogBatch>>> {
        self.read_range_as(range, Ok)
    }

    fn read_range_as<B>(
        &self,
        range: usize,
        convert: Convert<B>,
    ) -> Result<Vec<ScratchFragment<B>>> {
        let (entries, files) = {
            let mut state = self.lock();
            state.check_readable(range)?;
            state.load_spilled(range)?;
            state.read[range] = true;
            let entries = state.directory[range].entries.clone();
            let files = entries
                .iter()
                .map(|e| state.file_of(range, e))
                .collect::<Result<Vec<_>>>()?;
            (entries, files)
        };
        let out = self.read_frames(&entries, &files, convert)?;
        self.lock().release(range);
        Ok(out)
    }

    /// The fragments of `entries`, in the order given, each frame checked
    /// exactly as [`Self::read_range`] checks it: magic and format, crc32c
    /// against the entry, kind, body, and the decoded fragment against the
    /// entry's stream, row count, piece count, lowest and highest input
    /// ordinal and first and last keys, with each piece's rows sorted.
    ///
    /// `entries` is any set of entries [`Self::entries`] returned for ranges
    /// neither read by [`Self::read_range`] nor released: any subset, in any
    /// order, an entry given twice read once and returned twice. An entry
    /// this reader did not list (another writer's, or one whose stream,
    /// keys, extent, offset, length or crc match none of its range's chunks)
    /// is [`ExtentError::UnknownEntry`], and then nothing is read. A frame
    /// that fails a check is [`ExtentError::Corrupt`] or
    /// [`ExtentError::StaleFormat`] for the whole call.
    ///
    /// It takes a shared borrow, so threads may call it on one reader at
    /// once. Frames are fetched with positioned reads, one per run of the
    /// given entries contiguous in one extent; the lock is held to check the
    /// entries and to add to the counters, never across a frame read.
    ///
    /// Memory: the call holds the decoded fragments of the given entries
    /// (and, while it expands one, that fragment's run tier and each cell
    /// column a run lists beside the column it expands to), one file handle
    /// per entry, and one read buffer set: the largest region of given
    /// frames contiguous in one extent, as stored, and the largest payload
    /// decompressed. The reader keeps that set for a later
    /// call when it holds at most [`READ_SCRATCH_KEEP_BYTES`] and fewer than
    /// [`READ_SCRATCH_KEEP_SETS`] sets are kept already. Once the ranges are listed by
    /// [`Self::entries`] it reads no other chunk and allocates nothing in
    /// proportion to the rest of a range, so a caller bounds a window by
    /// the entries it passes. (A range not yet listed has its spilled
    /// directory decoded on first touch, as [`Self::entries`] would.)
    ///
    /// Each batch is [`RunLogBatch::into_columnar`] of what
    /// [`Self::read_entries_runs`] returns; a fragment whose run tier does
    /// not expand is [`ExtentError::Expand`] for the whole call.
    ///
    /// Only tests call this form, to compare what a read hands back with
    /// the cell-form batches pushed. The scatter build reads with
    /// [`Self::read_entries_runs`] and never expands a fragment.
    pub fn read_entries(&self, entries: &[ChunkEntry]) -> Result<Vec<ScratchFragment>> {
        self.read_entries_as(entries, expand)
    }

    /// [`Self::read_entries`] with each batch in run form, as
    /// [`Self::read_range_runs`] returns it.
    pub fn read_entries_runs(
        &self,
        entries: &[ChunkEntry],
    ) -> Result<Vec<ScratchFragment<RunLogBatch>>> {
        self.read_entries_as(entries, Ok)
    }

    fn read_entries_as<B>(
        &self,
        entries: &[ChunkEntry],
        convert: Convert<B>,
    ) -> Result<Vec<ScratchFragment<B>>> {
        let files = {
            let mut state = self.lock();
            let mut files = Vec::with_capacity(entries.len());
            for e in entries {
                let unknown = |why| ExtentError::UnknownEntry {
                    extent: e.extent,
                    offset: e.offset,
                    why,
                };
                if e.writer != state.writer {
                    return Err(unknown("another writer's entry"));
                }
                let Some(range) = range_index(&self.ranges, e.stream.ordinal) else {
                    return Err(unknown("its stream is in none of the reader's ranges"));
                };
                state.check_readable(range)?;
                state.load_spilled(range)?;
                if !state.directory[range].holds(e) {
                    return Err(unknown(
                        "no chunk of its range has this stream, keys, extent, offset, length and crc",
                    ));
                }
                files.push(state.file_of(range, e)?);
            }
            files
        };
        self.read_frames(entries, &files, convert)
    }

    /// Tell the reader range `range` is consumed, so its scratch can go. Its
    /// frames come off [`ExtentCounters::live_bytes`] at once, and a later
    /// [`Self::entries`], [`Self::read_range`], [`Self::read_entries`] or
    /// their `_runs` forms on it is [`ExtentError::Range`]. Releasing a range
    /// again, including one [`Self::read_range`] or [`Self::read_range_runs`]
    /// read, does nothing. Call it once every read of the range has
    /// returned: a read still in flight may otherwise fail with
    /// [`ExtentError::Corrupt`].
    ///
    /// File space, on every platform: an extent no unreleased range uses is
    /// deleted, and an extent still in use is truncated to the end of the
    /// last unreleased range's frames in it, so a released range at an
    /// extent's tail gives its space back. On Linux, with
    /// [`ExtentConfig::punch_released`] on (the default), the range's frames
    /// are also punched out with `fallocate(FALLOC_FL_PUNCH_HOLE |
    /// FALLOC_FL_KEEP_SIZE)`, which frees the whole file-system blocks they
    /// cover. That is best effort: it covers the frames whose entries are in
    /// memory (all of them once [`Self::entries`] has listed the range), and
    /// a file system that refuses it keeps those blocks until the extent is
    /// truncated or deleted; after one refusal the reader stops trying.
    /// [`ExtentCounters::punch_calls`] and [`ExtentCounters::punch_bytes`]
    /// count the punches that succeeded. With the setting off, and on other
    /// platforms, no hole is punched, and a released range's frames below
    /// the last unreleased range's stay on disk until the extent is
    /// truncated below them or deleted. A failed delete or truncation is
    /// logged and leaves the bytes to the removal of the writer's
    /// subdirectory.
    pub fn release_range(&self, range: usize) -> Result<()> {
        let mut state = self.lock();
        if range >= state.released.len() {
            return Err(ExtentError::Range {
                range,
                why: "past the reader's ranges",
            });
        }
        state.release(range);
        Ok(())
    }

    /// Read and check the frames of `entries`, `files[i]` holding
    /// `entries[i]`, and return their fragments in the order given.
    fn read_frames<B>(
        &self,
        entries: &[ChunkEntry],
        files: &[Arc<ExtentFile>],
        convert: Convert<B>,
    ) -> Result<Vec<ScratchFragment<B>>> {
        let mut calls = 0u64;
        let mut bytes = 0u64;
        let mut scratch = self.take_read_scratch();
        let out = decode_frames(
            entries,
            files,
            &mut scratch,
            &mut calls,
            &mut bytes,
            convert,
        );
        self.keep_read_scratch(scratch);
        let mut state = self.lock();
        state.counters.read_calls += calls;
        state.counters.bytes_read += bytes;
        if let Ok(out) = &out {
            state.counters.fragments_read += out.len() as u64;
            for f in out {
                state.counters.pieces_read += f.pieces.len() as u64;
                state.counters.rows_read += f.source_rows.len() as u64;
            }
        }
        out
    }

    /// A kept read buffer set, or an empty one when none is kept.
    fn take_read_scratch(&self) -> ReadScratch {
        lock_scratch(&self.scratch).pop().unwrap_or_default()
    }

    /// Keep `scratch` for a later call, or free it when it is over
    /// [`READ_SCRATCH_KEEP_BYTES`] or [`READ_SCRATCH_KEEP_SETS`] sets are
    /// kept already.
    fn keep_read_scratch(&self, scratch: ReadScratch) {
        if scratch.bytes() > READ_SCRATCH_KEEP_BYTES {
            return;
        }
        let mut kept = lock_scratch(&self.scratch);
        if kept.len() < READ_SCRATCH_KEEP_SETS {
            kept.push(scratch);
        }
    }
}

/// How a read hands back a checked run batch: as it is, or expanded.
type Convert<B> = fn(RunLogBatch) -> std::result::Result<B, String>;

/// The columnar reads' conversion: [`RunLogBatch::into_columnar`].
fn expand(batch: RunLogBatch) -> std::result::Result<ColumnarLogBatch, String> {
    batch.into_columnar().map_err(|e| e.to_string())
}

/// The reader's kept read buffer sets. Nothing in them outlives a call's
/// use of it, so a poisoned lock is used as it is.
fn lock_scratch(scratch: &Mutex<Vec<ReadScratch>>) -> MutexGuard<'_, Vec<ReadScratch>> {
    scratch.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Fetch the frames of `entries`, one positioned read per run of them
/// contiguous in one extent (a region) into `scratch`'s region buffer,
/// check and decode each region's frames before the next is read, and
/// return the fragments in the order given, each batch passed through
/// `convert`. `calls` and `bytes` count the reads issued, failed calls aside.
fn decode_frames<B>(
    entries: &[ChunkEntry],
    files: &[Arc<ExtentFile>],
    scratch: &mut ReadScratch,
    calls: &mut u64,
    bytes: &mut u64,
    convert: Convert<B>,
) -> Result<Vec<ScratchFragment<B>>> {
    // Real frames never partly overlap, so a frame starting inside a
    // region is the same frame given twice.
    let mut by_position: Vec<usize> = (0..entries.len()).collect();
    by_position.sort_by_key(|&i| (entries[i].extent, entries[i].offset));
    let mut decoded: Vec<(usize, ScratchFragment<B>)> = Vec::with_capacity(entries.len());
    let mut first = 0;
    while let Some(&head) = by_position.get(first) {
        let (extent, lo) = (entries[head].extent, entries[head].offset);
        let mut hi = lo.saturating_add(u64::from(entries[head].len));
        let mut end = first + 1;
        while let Some(&i) = by_position.get(end) {
            let e = &entries[i];
            if e.extent != extent || e.offset > hi {
                break;
            }
            hi = hi.max(e.offset.saturating_add(u64::from(e.len)));
            end += 1;
        }
        let file = &files[head];
        let len = (hi - lo) as usize;
        if scratch.region.len() < len {
            scratch.region.resize(len, 0);
        }
        read_at(&file.file, &file.path, lo, &mut scratch.region[..len])?;
        let region = &scratch.region[..len];
        *calls += 1;
        *bytes += hi - lo;
        for &i in &by_position[first..end] {
            let e = &entries[i];
            let path = &files[i].path;
            let start = (e.offset - lo) as usize;
            let frame =
                region
                    .get(start..start + e.len as usize)
                    .ok_or_else(|| ExtentError::Corrupt {
                        path: path.clone(),
                        offset: e.offset,
                        why: "frame past the region read".into(),
                    })?;
            let payload = check_frame(
                frame,
                e.crc,
                KIND_FRAGMENT,
                path,
                e.offset,
                &mut scratch.inflater,
            )?;
            let corrupt = |why: String| ExtentError::Corrupt {
                path: path.clone(),
                offset: e.offset,
                why,
            };
            let (pieces, source_rows, batch) =
                decode_payload(payload, &mut scratch.lens).map_err(corrupt)?;
            check_decoded(e, &pieces, &source_rows, batch.cells()).map_err(corrupt)?;
            let batch = convert(batch).map_err(|why| ExtentError::Expand {
                path: path.clone(),
                offset: e.offset,
                why,
            })?;
            decoded.push((
                i,
                ScratchFragment::new(e.stream, pieces, source_rows, batch),
            ));
        }
        first = end;
    }
    decoded.sort_unstable_by_key(|(i, _)| *i);
    Ok(decoded.into_iter().map(|(_, f)| f).collect())
}

/// The runs of `entries`' frames in extent `extent`, each contiguous, as
/// `(start, end)`.
fn runs_in(entries: &[ChunkEntry], extent: u32) -> Vec<(u64, u64)> {
    let mut frames: Vec<(u64, u64)> = entries
        .iter()
        .filter(|e| e.extent == extent)
        .map(|e| (e.offset, e.offset.saturating_add(u64::from(e.len))))
        .collect();
    frames.sort_unstable();
    let mut runs: Vec<(u64, u64)> = Vec::new();
    for (lo, hi) in frames {
        match runs.last_mut() {
            Some((_, end)) if lo <= *end => *end = (*end).max(hi),
            _ => runs.push((lo, hi)),
        }
    }
    runs
}

#[cfg(target_os = "linux")]
fn punch_hole(file: &File, offset: u64, len: u64) -> std::io::Result<()> {
    use rustix::fs::{FallocateFlags, fallocate};
    fallocate(
        file,
        FallocateFlags::PUNCH_HOLE | FallocateFlags::KEEP_SIZE,
        offset,
        len,
    )
    .map_err(std::io::Error::from)
}

#[cfg(not(target_os = "linux"))]
fn punch_hole(_file: &File, _offset: u64, _len: u64) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

impl ReaderState {
    /// Whether range `range` may still be listed or read.
    fn check_readable(&self, range: usize) -> Result<()> {
        let why = match (self.read.get(range), self.released.get(range)) {
            (Some(false), Some(false)) => return Ok(()),
            (Some(true), _) => "already read",
            (Some(false), Some(true)) => "released",
            _ => "past the reader's ranges",
        };
        Err(ExtentError::Range { range, why })
    }

    /// The extent file holding `e`, a frame of range `range`.
    fn file_of(&self, range: usize, e: &ChunkEntry) -> Result<Arc<ExtentFile>> {
        match self.extents.get(e.extent as usize) {
            Some(Some(slot)) => Ok(Arc::clone(&slot.file)),
            _ => Err(ExtentError::Range {
                range,
                why: "an extent it uses is gone",
            }),
        }
    }

    /// Decode range `range`'s spilled directory segments into its in-memory
    /// entries, sort them, and drop the range's hold on the spill file.
    fn load_spilled(&mut self, range: usize) -> Result<()> {
        let Some(directory) = self.directory.get(range) else {
            return Err(ExtentError::Range {
                range,
                why: "past the reader's ranges",
            });
        };
        if directory.sorted {
            return Ok(());
        }
        let spilled = !directory.spilled.is_empty();
        let mut decoded = self.decode_spilled(range)?;
        let directory = &mut self.directory[range];
        decoded.append(&mut directory.entries);
        decoded.sort_by_key(ChunkEntry::order_key);
        directory.entries = decoded;
        directory.spilled = Vec::new();
        directory.sorted = true;
        if spilled {
            self.release_spill();
        }
        Ok(())
    }

    /// Range `range`'s entries in directory order, its spilled segments
    /// decoded into the returned vector alone: the range's directory is left
    /// as it was, so the next listing reads those segments again.
    fn peek_entries(&mut self, range: usize) -> Result<Vec<ChunkEntry>> {
        let Some(directory) = self.directory.get(range) else {
            return Err(ExtentError::Range {
                range,
                why: "past the reader's ranges",
            });
        };
        if directory.sorted {
            return Ok(directory.entries.clone());
        }
        let mut out = self.decode_spilled(range)?;
        out.extend_from_slice(&self.directory[range].entries);
        out.sort_by_key(ChunkEntry::order_key);
        Ok(out)
    }

    /// Read and decode range `range`'s spilled directory segments, verifying
    /// each, counting the reads; the range's directory is not changed.
    fn decode_spilled(&mut self, range: usize) -> Result<Vec<ChunkEntry>> {
        let Some(directory) = self.directory.get(range) else {
            return Err(ExtentError::Range {
                range,
                why: "past the reader's ranges",
            });
        };
        let mut decoded = Vec::new();
        if !directory.spilled.is_empty() {
            let Some((spill, _)) = &self.spill else {
                return Err(ExtentError::Range {
                    range,
                    why: "its spilled directory is gone",
                });
            };
            let mut inflater = Inflater::default();
            for segment in &directory.spilled {
                let mut frame = vec![0u8; segment.len as usize];
                read_at(&spill.file, &spill.path, segment.offset, &mut frame)?;
                self.counters.read_calls += 1;
                self.counters.bytes_read += u64::from(segment.len);
                let payload = check_frame(
                    &frame,
                    segment.crc,
                    KIND_DIRECTORY,
                    &spill.path,
                    segment.offset,
                    &mut inflater,
                )?;
                decode_entries(payload, self.writer, &mut decoded).map_err(|why| {
                    ExtentError::Corrupt {
                        path: spill.path.clone(),
                        offset: segment.offset,
                        why,
                    }
                })?;
            }
        }
        Ok(decoded)
    }

    /// Drop one range's hold on the spill file, deleting it once no range
    /// holds it.
    fn release_spill(&mut self) {
        let done = self.spill.as_mut().is_some_and(|(_, refs)| {
            *refs = refs.saturating_sub(1);
            *refs == 0
        });
        if done && let Some((file, _)) = self.spill.take() {
            delete_file(file, &mut self.counters, self.unit.as_deref());
        }
    }

    /// Release range `range`: take its frames off the live counter, drop its
    /// holds on its extents and on the spill file, and give back what file
    /// space the platform allows (see [`ExtentReader::release_range`]).
    fn release(&mut self, range: usize) {
        let Some(released) = self.released.get_mut(range) else {
            return;
        };
        if std::mem::replace(released, true) {
            return;
        }
        let directory = &mut self.directory[range];
        let entries = std::mem::take(&mut directory.entries);
        let shares = std::mem::take(&mut directory.extents);
        let undecoded_spill = !std::mem::take(&mut directory.spilled).is_empty();
        if undecoded_spill {
            self.release_spill();
        }
        for (extent, share) in shares {
            self.counters.live_bytes = self.counters.live_bytes.saturating_sub(share.bytes);
            // The end of the last unreleased range's frames in this extent.
            let tail = self
                .directory
                .iter()
                .zip(&self.released)
                .filter(|(_, released)| !**released)
                .filter_map(|(d, _)| d.extents.get(&extent))
                .map(|s| s.end)
                .max();
            let Some(slot) = self.extents.get_mut(extent as usize) else {
                continue;
            };
            let Some(live) = slot.as_mut() else {
                continue;
            };
            live.refs = live.refs.saturating_sub(1);
            if live.refs == 0 {
                if let Some(mut gone) = slot.take()
                    && remove_scratch_file(&gone.file.path)
                {
                    self.counters
                        .freed(gone.take_allocated_from(0), self.unit.as_deref());
                }
                continue;
            }
            if self.punch_released && !self.punch_failed {
                for (lo, hi) in runs_in(&entries, extent) {
                    if let Err(e) = punch_hole(&live.file.file, lo, hi - lo) {
                        tracing::debug!(
                            path = %live.file.path.display(),
                            error = %e,
                            "scatter scratch hole punch refused; released frames stay until truncation or delete"
                        );
                        self.punch_failed = true;
                        break;
                    }
                    self.counters.punch_calls += 1;
                    self.counters.punch_bytes += hi - lo;
                    self.counters.freed(hi - lo, self.unit.as_deref());
                    if let Some(unit) = &self.unit {
                        unit.punched();
                    }
                    live.note_punched(lo, hi);
                }
            }
            let tail = tail.unwrap_or(0);
            if tail < live.len {
                match live.file.file.set_len(tail) {
                    Ok(()) => {
                        self.counters
                            .freed(live.take_allocated_from(tail), self.unit.as_deref());
                        live.len = tail;
                    }
                    Err(e) => tracing::warn!(
                        path = %live.file.path.display(),
                        error = %e,
                        "scatter scratch extent truncation failed; it goes with the unit's directory"
                    ),
                }
            }
        }
    }
}

/// Remove a scratch file, logging a failure.
fn remove_scratch_file(path: &Path) -> bool {
    match std::fs::remove_file(path) {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(
                path = %path.display(),
                error = %e,
                "scatter scratch file delete failed; it goes with the unit's directory"
            );
            false
        }
    }
}

/// Delete the directory spill file; its bytes leave the live and the
/// allocated counter once it is gone.
fn delete_file(extent: Extent, counters: &mut ExtentCounters, unit: Option<&UnitScratch>) {
    let Extent { path, file, len } = extent;
    drop(file);
    if remove_scratch_file(&path) {
        counters.live_bytes = counters.live_bytes.saturating_sub(len);
        counters.freed(len, unit);
    }
}

impl Drop for ExtentReader {
    fn drop(&mut self) {
        if let Some(dir) = self.dir.take()
            && remove_extent_dir(&dir)
        {
            let mut state = self.lock();
            let state = &mut *state;
            state
                .counters
                .freed(state.counters.allocated_bytes, state.unit.as_deref());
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

/// A zstd decompression context and the output buffer every compressed
/// frame is decompressed into, not a new context or buffer per frame.
#[derive(Default)]
struct Inflater {
    context: Option<zstd::bulk::Decompressor<'static>>,
    buf: Vec<u8>,
}

/// Check a frame's magic, format and crc, and return its payload,
/// decompressed into `inflater`'s buffer when the body is compressed.
fn check_frame<'a>(
    frame: &'a [u8],
    crc: u32,
    kind: u8,
    path: &Path,
    offset: u64,
    inflater: &'a mut Inflater,
) -> Result<&'a [u8]> {
    let corrupt = |why: String| ExtentError::Corrupt {
        path: path.to_path_buf(),
        offset,
        why,
    };
    let Some(header) = frame.get(..FRAME_HEADER_BYTES) else {
        return Err(corrupt(format!(
            "a {}-byte frame has no header",
            frame.len()
        )));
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
        return Err(corrupt(format!(
            "frame kind {} where {kind} was expected",
            header[5]
        )));
    }
    let raw_len = u32::from_le_bytes([header[8], header[9], header[10], header[11]]) as usize;
    let body = &frame[FRAME_HEADER_BYTES..];
    match header[6] {
        0 => Ok(body),
        FLAG_ZSTD => {
            let context = match &mut inflater.context {
                Some(context) => context,
                None => inflater.context.insert(
                    zstd::bulk::Decompressor::new()
                        .map_err(|e| corrupt(format!("zstd context: {e}")))?,
                ),
            };
            inflater.buf.clear();
            inflater.buf.reserve(raw_len);
            context
                .decompress_to_buffer(body, &mut inflater.buf)
                .map_err(|e| corrupt(format!("zstd body: {e}")))?;
            if inflater.buf.len() != raw_len {
                return Err(corrupt(format!(
                    "zstd body decoded to {} bytes, the header says {raw_len}",
                    inflater.buf.len()
                )));
            }
            Ok(&inflater.buf)
        }
        FLAG_LZ4 => {
            // Grown, never shrunk: only the bytes past the largest payload
            // so far are zero-filled, and the decode overwrites the rest.
            if inflater.buf.len() < raw_len {
                inflater.buf.resize(raw_len, 0);
            }
            let out = &mut inflater.buf[..raw_len];
            let n = lz4_flex::block::decompress_into(body, out)
                .map_err(|e| corrupt(format!("lz4 body: {e}")))?;
            if n != raw_len {
                return Err(corrupt(format!(
                    "lz4 body decoded to {n} bytes, the header says {raw_len}"
                )));
            }
            Ok(&inflater.buf[..raw_len])
        }
        flags => Err(corrupt(format!("unknown frame flags {flags:#04x}"))),
    }
}

/// The decoded fragment agrees with its directory entry: stream, rows,
/// piece count, input ordinal bounds, and first and last keys over the
/// pieces, with each piece's rows strictly increasing by `(ts, source
/// row)`. The decode already checked that the pieces are non-empty, in
/// strictly ascending input ordinal and sum to the batch's rows.
fn check_decoded(
    e: &ChunkEntry,
    pieces: &[Piece],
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
    if pieces.len() != e.pieces as usize {
        return Err(format!(
            "{} pieces where the directory recorded {}",
            pieces.len(),
            e.pieces
        ));
    }
    let (Some(lowest), Some(highest)) = (pieces.first(), pieces.last()) else {
        return Err("no pieces".into());
    };
    if (lowest.input_ordinal, highest.input_ordinal) != (e.lowest_input, e.highest_input) {
        return Err(format!(
            "piece inputs {}..={} where the directory recorded {}..={}",
            lowest.input_ordinal, highest.input_ordinal, e.lowest_input, e.highest_input
        ));
    }
    let key = |i: usize, input_ordinal: u32| FullKey {
        ts_ns: batch.ts_ns[i],
        input_ordinal,
        source_row: source_rows[i],
    };
    let mut first = key(0, lowest.input_ordinal);
    let mut last = first;
    let mut start = 0usize;
    for (k, p) in pieces.iter().enumerate() {
        let end = start + p.rows as usize;
        if (start + 1..end)
            .any(|i| (batch.ts_ns[i], source_rows[i]) <= (batch.ts_ns[i - 1], source_rows[i - 1]))
        {
            return Err(format!("piece {k}'s rows are not sorted"));
        }
        first = first.min(key(start, p.input_ordinal));
        last = last.max(key(end - 1, p.input_ordinal));
        start = end;
    }
    if first != e.first || last != e.last {
        return Err("the pieces' first or last key differs from the directory's".into());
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

/// A column's cells, one per present row or table entry: length-prefixed
/// bytes (and, for `Bytes`, the nested originals by slot), zigzag `i64`s,
/// `f64` bit patterns, or packed bools.
fn put_cells(out: &mut Vec<u8>, cells: &DynCells) {
    match cells {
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

/// Serialize the run tier after the cell section: the run columns, each
/// its name, type byte, entry count and table; the sets, each its pair
/// count and `(run column, entry)` pairs; then, piece by piece, the runs
/// clipped to the piece, each its set id and its row end relative to the
/// piece's first row. `runs` is `None` for a columnar batch, whose tier is
/// no run columns and the empty set 0. `run_list` is the batch's runs as
/// `(row end, set)`, ends strictly ascending to the batch's row count, which
/// the checked piece table sums to.
fn encode_run_tier(
    out: &mut Vec<u8>,
    pieces: &[Piece],
    runs: Option<&RunLogBatch>,
    run_list: &[(u32, u32)],
) -> Result<()> {
    match runs {
        None => {
            put_uvar(out, 0);
            put_uvar(out, 1);
            put_uvar(out, 0);
        }
        Some(b) => {
            put_uvar(out, b.run_columns().len() as u64);
            for c in b.run_columns() {
                put_bytes(out, c.name().as_bytes());
                out.push(c.field_type().to_u8());
                put_uvar(out, c.values().len() as u64);
                put_cells(out, c.values());
            }
            put_uvar(out, b.num_sets() as u64);
            for s in 0..b.num_sets() {
                let set = b.set(s);
                put_uvar(out, set.len() as u64);
                for &(column, entry) in set {
                    put_uvar(out, u64::from(column));
                    put_uvar(out, u64::from(entry));
                }
            }
        }
    }
    let mut k = 0usize;
    let mut start = 0u32;
    for (piece, p) in pieces.iter().enumerate() {
        let end = start.saturating_add(p.rows);
        let first = k;
        while run_list.get(k).is_some_and(|&(e, _)| e < end) {
            k += 1;
        }
        let Some(&(last_end, _)) = run_list.get(k) else {
            return Err(ExtentError::InvalidFragment(format!(
                "the runs end before piece {piece} does"
            )));
        };
        put_uvar(out, (k - first + 1) as u64);
        for &(e, set) in &run_list[first..=k] {
            put_uvar(out, u64::from(set));
            put_uvar(out, u64::from(e.min(end).saturating_sub(start)));
        }
        if last_end == end {
            k += 1;
        }
        start = end;
    }
    Ok(())
}

/// Serialize a checked piece table, then a validated single-stream batch
/// and its source row ordinals.
fn encode_payload(
    out: &mut Vec<u8>,
    pieces: &[Piece],
    source_rows: &[u64],
    b: &ColumnarLogBatch,
) -> Result<()> {
    put_uvar(out, pieces.len() as u64);
    let mut prev = 0u32;
    for p in pieces {
        put_uvar(out, u64::from(p.input_ordinal.wrapping_sub(prev)));
        put_uvar(out, u64::from(p.rows));
        prev = p.input_ordinal;
    }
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
        return Err(ExtentError::InvalidFragment(
            "a fragment carries one stream".into(),
        ));
    };
    out.extend_from_slice(&id.0);
    put_bytes(out, attrs);

    put_uvar(out, b.dyn_columns.len() as u64);
    for c in &b.dyn_columns {
        put_bytes(out, c.name.as_bytes());
        out.push(c.field_type.to_u8());
        put_bitmap(out, &c.validity, n);
        put_cells(out, &c.cells);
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

/// A spilled directory segment: per entry the stream, the input bounds (the
/// highest as its difference from the lowest), the first and last keys
/// (each key's input as its difference from the lowest), the row and piece
/// counts, and where the frame is.
fn encode_entries(out: &mut Vec<u8>, entries: &[ChunkEntry]) {
    put_uvar(out, entries.len() as u64);
    for e in entries {
        put_uvar(out, u64::from(e.stream.ordinal));
        out.extend_from_slice(&e.stream.id.0);
        put_uvar(out, u64::from(e.lowest_input));
        put_uvar(out, u64::from(e.highest_input.wrapping_sub(e.lowest_input)));
        for k in [e.first, e.last] {
            put_ivar(out, k.ts_ns);
            put_uvar(out, u64::from(k.input_ordinal.wrapping_sub(e.lowest_input)));
            put_uvar(out, k.source_row);
        }
        put_uvar(out, u64::from(e.rows));
        put_uvar(out, u64::from(e.pieces));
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
            .ok_or_else(|| {
                format!(
                    "{n} bytes wanted at {}, {} left",
                    self.pos,
                    self.remaining()
                )
            })?;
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
            return Err(format!(
                "count {n} exceeds the {} bytes left",
                self.remaining()
            ));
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

    /// `values` length-prefixed values, their lengths gathered in `lens`.
    fn var_bytes(&mut self, values: usize, lens: &mut Vec<usize>) -> DecResult<VarBytes> {
        lens.clear();
        lens.reserve(values.min(self.remaining()));
        let mut total = 0usize;
        for _ in 0..values {
            let len = usize::try_from(self.uvar()?).map_err(|_| "length overflows")?;
            total = total.checked_add(len).ok_or("lengths overflow")?;
            lens.push(len);
        }
        let data = self.take(total)?;
        let mut out = VarBytes::with_capacity(values, total);
        let mut at = 0;
        for &len in lens.iter() {
            out.try_push(&data[at..at + len])
                .map_err(|e| e.to_string())?;
            at += len;
        }
        Ok(out)
    }

    /// `present` cells of `field_type`, as [`put_cells`] wrote them.
    fn cells(
        &mut self,
        field_type: FieldType,
        present: usize,
        lens: &mut Vec<usize>,
    ) -> DecResult<DynCells> {
        Ok(match field_type {
            FieldType::Str => DynCells::Str(self.var_bytes(present, lens)?),
            FieldType::Bytes => {
                let values = self.var_bytes(present, lens)?;
                let nested_count = self.count(2)?;
                let mut nested = Vec::with_capacity(nested_count);
                let mut floor = 0u32;
                for _ in 0..nested_count {
                    let slot = self.u32var()?;
                    if slot < floor || slot as usize >= present {
                        return Err(format!(
                            "nested slot {slot} is out of order or past {present} cells"
                        ));
                    }
                    floor = slot + 1;
                    let value = self.attr(0)?;
                    if !matches!(value, AttrValue::List(_) | AttrValue::Map(_)) {
                        return Err(format!("nested slot {slot} is not a List or Map"));
                    }
                    nested.push((slot, value));
                }
                DynCells::Bytes(BytesCells { values, nested })
            }
            FieldType::I64 => {
                let mut v = Vec::with_capacity(present.min(self.remaining()));
                for _ in 0..present {
                    v.push(self.ivar()?);
                }
                DynCells::I64(v)
            }
            FieldType::F64 => {
                let raw = self.take(present.checked_mul(8).ok_or("f64 cells overflow")?)?;
                DynCells::F64(
                    raw.as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| f64::from_bits(u64::from_le_bytes(*c)))
                        .collect(),
                )
            }
            FieldType::Bool => {
                let bits = self.take(present.div_ceil(8))?;
                DynCells::Bool(
                    (0..present)
                        .map(|i| (bits[i / 8] >> (i % 8)) & 1 == 1)
                        .collect(),
                )
            }
        })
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

/// The piece table, source row ordinals and batch of a fragment payload.
type Decoded = (Vec<Piece>, Vec<u64>, RunLogBatch);

/// Decode a fragment payload, `lens` a buffer for value lengths.
fn decode_payload(buf: &[u8], lens: &mut Vec<usize>) -> DecResult<Decoded> {
    let mut d = Dec { buf, pos: 0 };
    let piece_count = d.count(2)?;
    if piece_count == 0 {
        return Err("an empty piece table".into());
    }
    let mut pieces = Vec::with_capacity(piece_count);
    let mut input = 0u32;
    let mut piece_rows = 0u64;
    for k in 0..piece_count {
        let delta = d.u32var()?;
        if k > 0 && delta == 0 {
            return Err(format!("piece {k} repeats input {input}"));
        }
        input = input
            .checked_add(delta)
            .ok_or_else(|| format!("piece {k}'s input passes u32::MAX"))?;
        let rows = d.u32var()?;
        if rows == 0 {
            return Err(format!("piece {k} is empty"));
        }
        piece_rows += u64::from(rows);
        pieces.push(Piece {
            input_ordinal: input,
            rows,
        });
    }
    let n = d.count(3)?;
    if piece_rows != n as u64 {
        return Err(format!("pieces hold {piece_rows} rows, the batch {n}"));
    }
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
    b.severity_text = d.var_bytes(n, lens)?;
    b.body = d.var_bytes(n, lens)?;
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
        let cells = d.cells(field_type, validity.count_present(), lens)?;
        b.dyn_columns.push(DynColumn {
            name,
            field_type,
            cells,
            validity,
        });
    }
    let mut keys: Vec<(&str, u8)> = b
        .dyn_columns
        .iter()
        .map(|c| (c.name.as_str(), c.field_type.to_u8()))
        .collect();
    keys.sort_unstable();
    if let Some(w) = keys.windows(2).find(|w| w[0] == w[1]) {
        return Err(format!("column {:?} of type {} repeats", w[0].0, w[0].1));
    }
    drop(keys);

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
                            let id = d.u32var()?;
                            if id as usize >= distinct_count {
                                return Err(format!(
                                    "dictionary id {id} past {distinct_count} entries"
                                ));
                            }
                            ids.push(id);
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

    let run_column_count = d.count(3)?;
    let mut run_columns = Vec::with_capacity(run_column_count);
    for _ in 0..run_column_count {
        let name = d.string()?;
        let type_byte = d.u8()?;
        let field_type =
            FieldType::from_u8(type_byte).ok_or_else(|| format!("field type {type_byte}"))?;
        let entries = d.count(0)?;
        run_columns.push(RunColumn::new(name, d.cells(field_type, entries, lens)?));
    }
    let set_count = d.count(1)?;
    let mut set_ends = Vec::with_capacity(set_count);
    let mut set_pairs = Vec::new();
    for _ in 0..set_count {
        let pairs = d.count(2)?;
        set_pairs.reserve(pairs);
        for _ in 0..pairs {
            set_pairs.push((d.u32var()?, d.u32var()?));
        }
        set_ends.push(u32::try_from(set_pairs.len()).map_err(|_| "set pairs pass u32")?);
    }
    let mut run_sets = Vec::new();
    let mut run_ends = Vec::new();
    let mut start = 0u64;
    for (k, p) in pieces.iter().enumerate() {
        let runs = d.count(2)?;
        let mut end = 0u32;
        for _ in 0..runs {
            run_sets.push(d.u32var()?);
            let rel = d.u32var()?;
            if rel <= end || rel > p.rows {
                return Err(format!(
                    "piece {k} has a run ending at {rel} after {end}, in {} rows",
                    p.rows
                ));
            }
            end = rel;
            run_ends.push(u32::try_from(start + u64::from(rel)).map_err(|_| "run end passes u32")?);
        }
        if end != p.rows {
            return Err(format!(
                "piece {k}'s runs end at {end}, the piece at {}",
                p.rows
            ));
        }
        start += u64::from(p.rows);
    }
    if d.remaining() != 0 {
        return Err(format!("{} trailing bytes", d.remaining()));
    }
    let batch = RunLogBatch::new_trusted(b, run_columns, set_pairs, set_ends, run_sets, run_ends)
        .map_err(|e| format!("run batch: {e}"))?;
    Ok((pieces, source_rows, batch))
}

/// Decode a spilled directory segment of writer `writer`'s entries.
fn decode_entries(buf: &[u8], writer: u64, out: &mut Vec<ChunkEntry>) -> DecResult<()> {
    let mut d = Dec { buf, pos: 0 };
    // The fewest bytes an entry takes: 16 for the stream id, 4 for the crc,
    // one each for the 14 varints.
    let n = d.count(34)?;
    out.reserve(n);
    for _ in 0..n {
        let ordinal = d.u32var()?;
        let id = LogStreamId(d.array()?);
        let lowest_input = d.u32var()?;
        let above = |delta: u32| {
            lowest_input
                .checked_add(delta)
                .ok_or_else(|| format!("input {lowest_input} + {delta} passes u32::MAX"))
        };
        let highest_input = above(d.u32var()?)?;
        let mut key = || -> DecResult<FullKey> {
            Ok(FullKey {
                ts_ns: d.ivar()?,
                input_ordinal: above(d.u32var()?)?,
                source_row: d.uvar()?,
            })
        };
        let first = key()?;
        let last = key()?;
        out.push(ChunkEntry {
            stream: StreamKey { ordinal, id },
            lowest_input,
            highest_input,
            first,
            last,
            rows: d.u32var()?,
            pieces: d.u32var()?,
            extent: d.u32var()?,
            offset: d.uvar()?,
            len: d.u32var()?,
            crc: u32::from_le_bytes(d.array()?),
            writer,
        });
    }
    if d.remaining() != 0 {
        return Err(format!("{} trailing bytes", d.remaining()));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use ravel_logseg::LogRecord;
    use std::collections::BTreeSet;

    /// A fragment to push: stream, piece table, source rows, batch.
    type Frag = (StreamKey, Vec<Piece>, Vec<u64>, ColumnarLogBatch);

    fn one_range(r: Range<u32>) -> Vec<Range<u32>> {
        vec![r]
    }

    fn stream(i: u32) -> StreamKey {
        let mut id = [0u8; 16];
        id[..4].copy_from_slice(&i.to_be_bytes());
        id[15] = 0xa5;
        StreamKey {
            ordinal: i,
            id: LogStreamId(id),
        }
    }

    fn record(s: StreamKey, ts: i64, body: &str, attrs: Vec<(String, AttrValue)>) -> LogRecord {
        LogRecord {
            stream_id: s.id,
            stream_attrs: format!("stream-{:08}", s.ordinal).into_bytes(),
            ts_ns: ts,
            observed_ts_ns: ts + 7,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: body.into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs,
        }
    }

    fn batch_of(records: &[LogRecord]) -> ColumnarLogBatch {
        ColumnarLogBatch::try_from_records(records).expect("batch")
    }

    /// The batch's payload encoding, piece table aside.
    fn encoded(source_rows: &[u64], b: &ColumnarLogBatch) -> Vec<u8> {
        let mut out = Vec::new();
        let one = [Piece {
            input_ordinal: 0,
            rows: b.num_rows as u32,
        }];
        encode_payload(&mut out, &one, source_rows, b).expect("encode");
        out
    }

    /// One piece of all of `b`'s rows from input `input`.
    fn one(input: u32, b: &ColumnarLogBatch) -> Vec<Piece> {
        vec![Piece {
            input_ordinal: input,
            rows: b.num_rows as u32,
        }]
    }

    /// The smallest and largest key over every row of `f`, each row keyed
    /// by its own piece's input: computed row by row, not from the pieces'
    /// first and last rows.
    fn bounds(f: &Frag) -> (FullKey, FullKey) {
        let (_, pieces, src, b) = f;
        let inputs: Vec<u32> = pieces
            .iter()
            .flat_map(|p| std::iter::repeat_n(p.input_ordinal, p.rows as usize))
            .collect();
        let keys = (0..b.num_rows).map(|i| FullKey {
            ts_ns: b.ts_ns[i],
            input_ordinal: inputs[i],
            source_row: src[i],
        });
        (keys.clone().min().expect("rows"), keys.max().expect("rows"))
    }

    fn config(zstd: Option<i32>, budget: usize) -> ExtentConfig {
        ExtentConfig {
            buffer_budget_bytes: budget,
            extent_target_bytes: 1 << 30,
            directory_memory_budget_bytes: 1 << 30,
            zstd_level: zstd,
            ..ExtentConfig::default()
        }
    }

    fn unit_dir() -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ravel-scratch-extent-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("unit dir");
        dir
    }

    fn writer(unit: &Path, ranges: Vec<Range<u32>>, cfg: ExtentConfig) -> ExtentWriter {
        ExtentWriter::create(unit, ranges, cfg, Arc::new(ByteAllowance::new(u64::MAX)))
            .expect("writer")
    }

    /// How a test's frames are compressed. Raw frames come from a writer
    /// whose compressor is taken away; no config asks for them.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Codec {
        Raw,
        Lz4,
        Zstd,
    }

    const CODECS: [Codec; 3] = [Codec::Raw, Codec::Lz4, Codec::Zstd];

    fn codec_writer(
        unit: &Path,
        ranges: Vec<Range<u32>>,
        budget: usize,
        codec: Codec,
    ) -> ExtentWriter {
        let level = (codec == Codec::Zstd).then_some(1);
        let mut w = writer(unit, ranges, config(level, budget));
        if codec == Codec::Raw {
            w.compressor = None;
        }
        w
    }

    /// Records of every column shape: mixed types, a null and an empty
    /// string in one column, NaN and -0.0, nested List/Map cells, residual
    /// duplicates, optional trace and span ids, and a high-cardinality
    /// string column.
    fn mixed_records(s: StreamKey, rows: usize, base_ts: i64) -> Vec<LogRecord> {
        (0..rows)
            .map(|i| {
                let mut attrs = vec![
                    (
                        "unique".to_string(),
                        AttrValue::Str(format!("u-{base_ts}-{i}-{}", "x".repeat(i % 7))),
                    ),
                    (
                        "level".to_string(),
                        AttrValue::Str(["a", "b", "c"][i % 3].into()),
                    ),
                    ("n".to_string(), AttrValue::I64(i as i64 - 3)),
                ];
                match i % 4 {
                    0 => attrs.push(("maybe".into(), AttrValue::Str(String::new()))),
                    1 => {}
                    2 => attrs.push(("maybe".into(), AttrValue::Str("v".into()))),
                    _ => attrs.push(("maybe".into(), AttrValue::I64(4))),
                }
                attrs.push((
                    "f".into(),
                    AttrValue::F64(match i % 3 {
                        0 => f64::from_bits(0x7ff8_0000_0000_0123),
                        1 => -0.0,
                        _ => 1.5,
                    }),
                ));
                attrs.push(("ok".into(), AttrValue::Bool(i % 2 == 0)));
                if i % 2 == 1 {
                    attrs.push((
                        "nested".into(),
                        AttrValue::Map(vec![
                            (
                                "z".into(),
                                AttrValue::List(vec![
                                    AttrValue::I64(1),
                                    AttrValue::Str("q".into()),
                                ]),
                            ),
                            ("a".into(), AttrValue::Bytes(vec![0, 255])),
                        ]),
                    ));
                } else {
                    attrs.push(("nested".into(), AttrValue::Bytes(vec![1, 2, 3])));
                }
                if i % 3 == 0 {
                    // A second (name, type) occurrence: a residual attribute.
                    attrs.push(("level".into(), AttrValue::Str("dup".into())));
                    attrs.push(("n".into(), AttrValue::I64(99)));
                }
                let mut r = record(s, base_ts + (i as i64) * 3, &format!("body {i}"), attrs);
                if i % 2 == 0 {
                    r.trace_id = Some([i as u8; 16]);
                }
                if i % 3 == 1 {
                    r.span_id = Some([0xee; 8]);
                }
                if i % 5 == 0 {
                    r.severity_text = String::new();
                    r.body = String::new();
                }
                r.flags = i as u32 * 1000;
                r
            })
            .collect()
    }

    fn round_trip_all(
        cfg: ExtentConfig,
        fragments: &[Frag],
        ranges: Vec<Range<u32>>,
    ) -> (Vec<Vec<ScratchFragment>>, ExtentCounters) {
        let unit = unit_dir();
        let mut w = writer(&unit, ranges.clone(), cfg);
        for (s, pieces, src, b) in fragments {
            w.push_pieces(*s, pieces, src, b).expect("push");
        }
        let r = w.finish().expect("finish");
        let out = (0..ranges.len())
            .map(|i| r.read_range(i).expect("read"))
            .collect();
        let counters = r.counters();
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
        (out, counters)
    }

    /// The fragments in directory order: stream, lowest input, first key.
    fn expected_order(fragments: &[Frag], range: &Range<u32>) -> Vec<Frag> {
        let mut v: Vec<_> = fragments
            .iter()
            .filter(|f| range.contains(&f.0.ordinal))
            .cloned()
            .collect();
        v.sort_by_key(|f| (f.0, f.1[0].input_ordinal, bounds(f).0));
        v
    }

    #[test]
    fn round_trip_mixed_types_nulls_residuals_and_dictionaries() {
        let mut fragments = Vec::new();
        for s in 0..6u32 {
            for input in [2u32, 0, 1] {
                let recs = mixed_records(stream(s), 5 + s as usize, 1_000 * i64::from(input));
                let mut b = batch_of(&recs);
                if s % 2 == 0 {
                    b = b.with_dictionaries();
                }
                let src: Vec<u64> = (0..b.num_rows as u64).map(|r| r * 2 + 10).collect();
                fragments.push((stream(s), one(input, &b), src, b));
            }
        }
        // The shapes the test claims are present.
        let probe = &fragments[0].3;
        assert!(probe.residual_attrs.iter().any(|r| !r.is_empty()));
        assert!(!probe.dyn_col_dicts.is_empty());
        let maybe = probe
            .dyn_columns
            .iter()
            .find(|c| c.name == "maybe" && c.field_type == FieldType::Str)
            .expect("maybe column");
        assert!(maybe.validity.get(0) && !maybe.validity.get(1));
        assert_eq!(maybe.cells.bytes_at(0), Some(&b""[..]));
        assert!(
            probe
                .dyn_columns
                .iter()
                .any(|c| matches!(&c.cells, DynCells::Bytes(b) if !b.nested.is_empty()))
        );

        let ranges = vec![0..2, 2..3, 3..6];
        for zstd in [None, Some(1)] {
            let (out, counters) = round_trip_all(config(zstd, 4096), &fragments, ranges.clone());
            for (range, got) in ranges.iter().zip(&out) {
                let want = expected_order(&fragments, range);
                assert_eq!(got.len(), want.len());
                for (g, (s, pieces, src, b)) in got.iter().zip(&want) {
                    assert_eq!(
                        (g.stream, g.pieces(), &g.source_rows),
                        (*s, &pieces[..], src)
                    );
                    // Columns compare floats by bit pattern; residuals hold no
                    // float, so the derived equality is exact here.
                    assert_eq!(&g.batch, b);
                    assert_eq!(encoded(&g.source_rows, &g.batch), encoded(src, b));
                }
            }
            assert_eq!(counters.fragments_written, fragments.len() as u64);
            assert_eq!(counters.fragments_read, fragments.len() as u64);
            assert_eq!(counters.live_bytes, 0);
        }
    }

    #[test]
    fn bytes_per_row_on_the_test_batches() {
        // 8-row fragments of the mixed shape and of a lean shape (body and
        // two low-cardinality attributes), raw, lz4 and zstd 1.
        let mixed: Vec<_> = (0..200u32)
            .map(|s| {
                let b = batch_of(&mixed_records(stream(s), 8, 0));
                (stream(s), one(0, &b), (0..8).collect::<Vec<u64>>(), b)
            })
            .collect();
        let lean: Vec<_> = (0..200u32)
            .map(|s| {
                let recs: Vec<_> = (0..8)
                    .map(|i| {
                        record(
                            stream(s),
                            1_700_000_000_000_000_000 + i * 1_000_000,
                            "GET /api/v1/items 200 12ms",
                            vec![
                                ("http.method".into(), AttrValue::Str("GET".into())),
                                ("status".into(), AttrValue::I64(200)),
                            ],
                        )
                    })
                    .collect();
                let b = batch_of(&recs);
                (stream(s), one(0, &b), (0..8).collect::<Vec<u64>>(), b)
            })
            .collect();
        let mut figures = BTreeMap::new();
        for (name, frags) in [("mixed", &mixed), ("lean", &lean)] {
            for codec in CODECS {
                let unit = unit_dir();
                let mut w = codec_writer(&unit, one_range(0..200), 1 << 20, codec);
                for (s, pieces, src, b) in frags {
                    w.push_pieces(*s, pieces, src, b).expect("push");
                }
                let r = w.finish().expect("finish");
                assert_eq!(r.read_range(0).expect("read").len(), frags.len());
                let c = r.counters();
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
                let per_row = c.bytes_written as f64 / c.rows_written as f64;
                let payload_per_row = c.payload_bytes as f64 / c.rows_written as f64;
                eprintln!(
                    "{name} {codec:?}: {per_row:.1} stored B/row, {payload_per_row:.1} payload B/row"
                );
                figures.insert((name, codec as u8), per_row);
            }
        }
        // Bands: stored bytes per row, headers included.
        let band = |name: &str, codec: Codec, lo: f64, hi: f64| {
            let v = figures[&(name, codec as u8)];
            assert!(
                (lo..=hi).contains(&v),
                "{name} {codec:?}: {v:.1} B/row outside {lo}..={hi}"
            );
        };
        band("lean", Codec::Raw, 45.0, 70.0);
        band("lean", Codec::Lz4, 15.0, 40.0);
        band("lean", Codec::Zstd, 12.0, 35.0);
        band("mixed", Codec::Raw, 70.0, 110.0);
        band("mixed", Codec::Lz4, 35.0, 80.0);
        band("mixed", Codec::Zstd, 25.0, 60.0);
    }

    fn eight_row_fragment(s: StreamKey) -> (Vec<u64>, ColumnarLogBatch) {
        let recs: Vec<_> = (0..8)
            .map(|i| {
                record(
                    s,
                    1_000 + i,
                    "eight rows per stream",
                    vec![("k".into(), AttrValue::Str("v".into()))],
                )
            })
            .collect();
        ((0..8).collect(), batch_of(&recs))
    }

    /// 10,000 fragments of 8 rows take one write call per buffer budget,
    /// not one per fragment.
    #[test]
    fn ten_thousand_small_fragments_take_a_handful_of_write_calls() {
        const FRAGMENTS: u32 = 10_000;
        const BUDGET: usize = 1 << 20;
        let unit = unit_dir();
        let ranges = vec![0..2_500, 2_500..5_000, 5_000..7_500, 7_500..10_000];
        let mut w = codec_writer(&unit, ranges.clone(), BUDGET, Codec::Raw);
        for s in 0..FRAGMENTS {
            let (src, b) = eight_row_fragment(stream(s));
            w.push(stream(s), 0, &src, &b).expect("push");
        }
        let r = w.finish().expect("finish");
        let mut lens = BTreeSet::new();
        for i in 0..ranges.len() {
            lens.extend(
                r.entries(i)
                    .expect("entries")
                    .iter()
                    .map(|e| e.len as usize),
            );
        }
        // Every frame is the same length, so a flush holds exactly
        // ceil(BUDGET / frame) frames.
        assert_eq!(lens.len(), 1, "frame lengths {lens:?}");
        let frame = lens.into_iter().next().expect("one length");
        let per_flush = BUDGET.div_ceil(frame);
        let expected = (FRAGMENTS as usize).div_ceil(per_flush) as u64;
        let c = r.counters();
        eprintln!("frame {frame} B, {per_flush} frames per flush, {expected} write calls");
        assert_eq!(
            c.write_calls, expected,
            "frame {frame} B, {per_flush} per flush"
        );
        assert!(
            expected <= 8,
            "{expected} write calls is more than a handful"
        );
        assert_eq!(c.bytes_written, u64::from(FRAGMENTS) * frame as u64);
        assert_eq!(c.peak_live_bytes, c.bytes_written);
        for i in 0..ranges.len() {
            assert_eq!(r.read_range(i).expect("read").len(), 2_500);
        }
        let c = r.counters();
        // A flush lays its frames out range by range, so in file order the
        // frames sort by (flush, range), with fragment `s` in flush
        // `s / per_flush` and range `s / 2_500`. One read per run of a
        // range's frames there; every byte is read once.
        let mut layout: Vec<(usize, usize)> = (0..FRAGMENTS as usize)
            .map(|s| (s / per_flush, s / 2_500))
            .collect();
        layout.sort();
        let runs = 1 + layout.windows(2).filter(|w| w[0].1 != w[1].1).count();
        assert_eq!(c.read_calls, runs as u64);
        assert_eq!(c.bytes_read, c.bytes_written);
        assert_eq!(c.live_bytes, 0);
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    fn extent_path(dir: &Path, id: u32) -> PathBuf {
        dir.join(format!("extent-{id:06}"))
    }

    fn patch(path: &Path, offset: u64, f: impl FnOnce(u8) -> u8) {
        let mut bytes = std::fs::read(path).expect("read extent");
        bytes[offset as usize] = f(bytes[offset as usize]);
        std::fs::write(path, bytes).expect("write extent");
    }

    /// Two fragments of stream 3, inputs 0 then 1, written by one flush
    /// into one region of extent 0: the reader before any range is read,
    /// the extent's path and the range's directory entries.
    fn two_frame_reader(unit: &Path, codec: Codec) -> (ExtentReader, PathBuf, Vec<ChunkEntry>) {
        let mut w = codec_writer(unit, one_range(0..10), 1 << 20, codec);
        let mk = |input: u32| {
            let recs: Vec<_> = (0..4)
                .map(|i| record(stream(3), 100 + i, "aaaaaaaaaaaaaaaa", vec![]))
                .collect();
            let b = batch_of(&recs);
            let src: Vec<u64> = (0..4).map(|r| r + u64::from(input) * 100).collect();
            (input, src, b)
        };
        let (i0, s0, b0) = mk(0);
        let (i1, s1, b1) = mk(1);
        w.push(stream(3), i0, &s0, &b0).expect("push");
        w.push(stream(3), i1, &s1, &b1).expect("push");
        let dir = w.dir().expect("dir").to_path_buf();
        let r = w.finish().expect("finish");
        let entries = r.entries(0).expect("entries");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].lowest_input, 1);
        (r, extent_path(&dir, 0), entries)
    }

    /// A body byte of the second frame in a region flipped from 'a' to 'b'
    /// decodes to a valid but different batch; only the crc catches it.
    #[test]
    fn a_corrupted_byte_in_a_cached_region_frame_is_a_typed_error() {
        let unit = unit_dir();
        let (r, path, entries) = two_frame_reader(&unit, Codec::Raw);
        let second = entries[1];
        let bytes = std::fs::read(&path).expect("extent");
        let frame =
            &bytes[second.offset as usize..(second.offset + u64::from(second.len)) as usize];
        let at = frame
            .windows(4)
            .position(|w| w == b"aaaa")
            .expect("body bytes in the frame");
        patch(&path, second.offset + at as u64, |_| b'b');
        match r.read_range(0) {
            Err(ExtentError::Corrupt { offset, why, .. }) => {
                assert_eq!(offset, second.offset);
                assert!(why.contains("crc32c"), "{why}");
            }
            other => panic!("expected Corrupt, got {other:?}"),
        }
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    #[test]
    fn a_corrupted_byte_anywhere_in_a_frame_is_a_typed_error() {
        for codec in CODECS {
            let unit = unit_dir();
            let (r, path, entries) = two_frame_reader(&unit, codec);
            drop(r);
            let first = entries[0];
            assert!(!path.exists(), "a dropped reader removes its extents");
            std::fs::remove_dir_all(&unit).expect("cleanup");
            // Every byte past the magic and format of the first frame.
            for i in 5..first.len as u64 {
                let unit = unit_dir();
                let (r, path, entries) = two_frame_reader(&unit, codec);
                let e = entries[0];
                patch(&path, e.offset + i, |b| b ^ 0x01);
                match r.read_range(0) {
                    Err(ExtentError::Corrupt { offset, .. }) => assert_eq!(offset, e.offset),
                    other => panic!("byte {i} {codec:?}: expected Corrupt, got {other:?}"),
                }
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }
        }
    }

    /// Three fragments of 6, 3 and 1 mixed rows in one range of one extent,
    /// their directory spilled: written with `codec`, the reader, the
    /// fragments in directory order, the extent's path and the spilled
    /// directory's path.
    fn small_extent(unit: &Path, codec: Codec) -> (ExtentReader, Vec<Frag>, PathBuf, PathBuf) {
        let frags: Vec<Frag> = [6usize, 3, 1]
            .into_iter()
            .enumerate()
            .map(|(s, rows)| {
                let s = stream(s as u32);
                let b = batch_of(&mixed_records(s, rows, 0));
                let b = if rows == 3 { b.with_dictionaries() } else { b };
                (s, one(0, &b), (0..rows as u64).collect(), b)
            })
            .collect();
        let mut cfg = config((codec == Codec::Zstd).then_some(1), 1 << 20);
        cfg.directory_memory_budget_bytes = 1;
        let mut w = writer(unit, one_range(0..10), cfg);
        if codec == Codec::Raw {
            w.compressor = None;
        }
        for (s, pieces, src, b) in &frags {
            w.push_pieces(*s, pieces, src, b).expect("push");
        }
        let dir = w.dir().expect("dir").to_path_buf();
        let r = w.finish().expect("finish");
        assert_eq!(r.lock().extents.len(), 1);
        assert_eq!(r.counters().directory_spills, 1);
        (r, frags, extent_path(&dir, 0), dir.join(DIRECTORY_FILE))
    }

    /// `r`'s range 0 read in one call, then entry by entry, longest frame
    /// first: `Ok` with exactly `frags`' fragments, or the first error.
    fn read_small_extent(r: &ExtentReader, frags: &[Frag]) -> Result<()> {
        let entries = r.entries(0)?;
        assert_eq!(entries.len(), frags.len());
        let lens: Vec<u32> = entries.iter().map(|e| e.len).collect();
        assert!(lens.windows(2).all(|w| w[0] > w[1]), "{lens:?}");
        let got = r.read_entries(&entries)?;
        assert_eq!(got.len(), frags.len());
        for (g, f) in got.iter().zip(frags) {
            same_frag(g, f);
        }
        for (e, f) in entries.iter().zip(frags) {
            let got = r.read_entries(std::slice::from_ref(e))?;
            assert_eq!(got.len(), 1);
            same_frag(&got[0], f);
        }
        Ok(())
    }

    /// Every byte of a small extent and of its spilled directory flipped,
    /// every truncation of either file, and one byte inserted at every
    /// offset of either: each read is a typed error or exactly the original
    /// fragments, never a panic and never other rows.
    #[test]
    fn every_flip_truncation_and_insertion_is_a_typed_error_or_the_original_rows() {
        #[derive(Debug, Clone, Copy)]
        enum Damage {
            Flip(usize),
            Truncate(usize),
            Insert(usize),
        }
        for codec in CODECS {
            let unit = unit_dir();
            let (r, frags, extent, directory) = small_extent(&unit, codec);
            let sizes = [
                std::fs::metadata(&extent).expect("extent").len() as usize,
                std::fs::metadata(&directory).expect("directory").len() as usize,
            ];
            // Undamaged, read in one call and entry by entry through one
            // reader, longest frame first.
            read_small_extent(&r, &frags).expect("undamaged");
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
            let (mut errors, mut originals) = (0usize, 0usize);
            for (file, size) in sizes.into_iter().enumerate() {
                let damages = (0..size)
                    .flat_map(|i| [Damage::Flip(i), Damage::Truncate(i), Damage::Insert(i)])
                    .chain([Damage::Insert(size)]);
                for damage in damages {
                    let unit = unit_dir();
                    let (r, frags, extent, directory) = small_extent(&unit, codec);
                    let path = if file == 0 { extent } else { directory };
                    let mut bytes = std::fs::read(&path).expect("read");
                    match damage {
                        Damage::Flip(i) => bytes[i] = !bytes[i],
                        Damage::Truncate(i) => bytes.truncate(i),
                        Damage::Insert(i) => bytes.insert(i, 0x5a),
                    }
                    std::fs::write(&path, &bytes).expect("write");
                    match read_small_extent(&r, &frags) {
                        Ok(()) => originals += 1,
                        Err(
                            ExtentError::Corrupt { .. }
                            | ExtentError::StaleFormat { .. }
                            | ExtentError::Io { .. },
                        ) => errors += 1,
                        Err(other) => panic!("{codec:?} file {file} {damage:?}: {other:?}"),
                    }
                    drop(r);
                    std::fs::remove_dir_all(&unit).expect("cleanup");
                }
            }
            eprintln!("{codec:?}: sizes {sizes:?}, {errors} errors, {originals} original reads");
            // Only a byte appended past the last frame or the last directory
            // record leaves every read intact.
            assert_eq!(originals, 2, "{codec:?}");
            assert_eq!(errors + originals, 3 * (sizes[0] + sizes[1]) + 2);
        }
    }

    #[test]
    fn a_wrong_magic_or_format_byte_is_stale() {
        for (at, what) in [(0u64, "magic"), (4, "format")] {
            let unit = unit_dir();
            let (r, path, entries) = two_frame_reader(&unit, Codec::Raw);
            patch(&path, entries[1].offset + at, |b| b.wrapping_add(1));
            match r.read_range(0) {
                Err(ExtentError::StaleFormat { offset, .. }) => {
                    assert_eq!(offset, entries[1].offset, "{what}");
                }
                other => panic!("{what}: expected StaleFormat, got {other:?}"),
            }
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    #[test]
    fn a_stale_spilled_directory_is_rejected() {
        for format in [FORMAT - 1, FORMAT + 1] {
            let unit = unit_dir();
            let mut cfg = config(None, 1);
            cfg.directory_memory_budget_bytes = 1;
            let mut w = writer(&unit, one_range(0..4), cfg);
            for s in 0..4 {
                let (src, b) = eight_row_fragment(stream(s));
                w.push(stream(s), 0, &src, &b).expect("push");
            }
            let dir = w.dir().expect("dir").to_path_buf();
            let r = w.finish().expect("finish");
            assert_eq!(r.counters().directory_spills, 4);
            patch(&dir.join(DIRECTORY_FILE), 4, |_| format);
            match r.read_range(0) {
                Err(ExtentError::StaleFormat { offset: 0, .. }) => {}
                other => panic!("format {format}: expected StaleFormat, got {other:?}"),
            }
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    #[test]
    fn a_spilled_directory_round_trips_and_frees_scratch_as_ranges_are_read() {
        let unit = unit_dir();
        let mut cfg = config(Some(1), 2048);
        cfg.directory_memory_budget_bytes = 10 * size_of::<ChunkEntry>();
        cfg.extent_target_bytes = 8192;
        let ranges = vec![0..30, 30..60, 60..90];
        let mut w = writer(&unit, ranges.clone(), cfg);
        let mut all = Vec::new();
        // Stream-major, so each range's frames fill extents of their own and
        // reading a range frees them.
        for s in 0..90 {
            for input in 0..3u32 {
                let (src, b) = eight_row_fragment(stream(s));
                let src: Vec<u64> = src.iter().map(|r| r + u64::from(input) * 8).collect();
                w.push(stream(s), input, &src, &b).expect("push");
                all.push((stream(s), one(input, &b), src, b));
            }
        }
        let r = w.finish().expect("finish");
        let c = r.counters();
        assert!(c.directory_spills > 1, "{c:?}");
        assert!(
            r.lock().extents.len() > 1,
            "{} extents",
            r.lock().extents.len()
        );
        assert_eq!(c.peak_live_bytes, c.bytes_written);
        let mut live = c.live_bytes;
        for (i, range) in ranges.iter().enumerate() {
            // Planning with entries first reads the spilled segments once;
            // read_range reuses what entries decoded.
            let planned = r.entries(i).expect("entries");
            let got = r.read_range(i).expect("read");
            let want = expected_order(&all, range);
            assert_eq!(planned.len(), want.len());
            assert!(matches!(
                r.entries(i),
                Err(ExtentError::Range {
                    why: "already read",
                    ..
                })
            ));
            assert_eq!(got.len(), want.len());
            for (g, (s, pieces, src, b)) in got.iter().zip(&want) {
                assert_eq!(
                    (&g.stream, g.pieces(), &g.source_rows, &g.batch),
                    (s, &pieces[..], src, b)
                );
            }
            let now = r.counters().live_bytes;
            assert!(now < live, "range {i} freed nothing: {now} of {live}");
            live = now;
        }
        assert_eq!(live, 0);
        // Each range reads only its own runs: every byte written, extents
        // and spilled directory, is read exactly once.
        assert_eq!(r.counters().bytes_read, c.bytes_written);
        assert!(matches!(
            r.read_range(0),
            Err(ExtentError::Range { range: 0, .. })
        ));
        assert!(matches!(
            r.read_range(3),
            Err(ExtentError::Range { range: 3, .. })
        ));
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Input-major pushes put every range's frames into every flush of one
    /// extent; a range still reads only its own runs.
    #[test]
    fn ranges_interleaved_in_one_extent_read_only_their_own_bytes() {
        let unit = unit_dir();
        let ranges = vec![0..30, 30..60, 60..90];
        let mut w = codec_writer(&unit, ranges.clone(), 4096, Codec::Raw);
        for input in 0..3u32 {
            for s in 0..90 {
                let (src, b) = eight_row_fragment(stream(s));
                let src: Vec<u64> = src.iter().map(|r| r + u64::from(input) * 8).collect();
                w.push(stream(s), input, &src, &b).expect("push");
            }
        }
        let r = w.finish().expect("finish");
        let written = r.counters();
        assert_eq!(r.lock().extents.len(), 1);
        assert!(written.write_calls > 3, "{written:?}");
        for (i, range) in ranges.iter().enumerate() {
            let before = r.counters().bytes_read;
            let got = r.read_range(i).expect("read");
            assert_eq!(got.len(), 90);
            assert!(got.iter().all(|f| range.contains(&f.stream.ordinal)));
            // Every frame has one length and each range holds a third of them.
            assert_eq!(r.counters().bytes_read - before, written.bytes_written / 3);
        }
        assert_eq!(r.counters().bytes_read, written.bytes_written);
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    #[test]
    fn an_exhausted_reservation_refuses_the_append_before_writing() {
        let unit = unit_dir();
        let (src, b) = eight_row_fragment(stream(0));
        let allowance = Arc::new(ByteAllowance::new(10));
        let mut w =
            ExtentWriter::create(&unit, one_range(0..1), config(None, 1), allowance.clone())
                .expect("writer");
        let dir = w.dir().expect("dir").to_path_buf();
        match w.push(stream(0), 0, &src, &b) {
            Err(ExtentError::ReservationExhausted { bytes, path }) => {
                assert!(bytes > 10);
                assert_eq!(path, extent_path(&dir, 0));
            }
            other => panic!("expected ReservationExhausted, got {other:?}"),
        }
        assert_eq!(allowance.used(), 0);
        assert_eq!(w.counters().write_calls, 0);
        assert_eq!(w.counters().bytes_written, 0);
        let files: Vec<_> = std::fs::read_dir(&dir).expect("dir").collect();
        assert!(files.is_empty(), "{files:?}");
        drop(w);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// A charge is never refunded, so a failed extent create after it
    /// fails the writer instead of charging the same bytes on a retry.
    #[test]
    fn a_failed_extent_create_after_the_charge_fails_the_writer() {
        let unit = unit_dir();
        let (src, b) = eight_row_fragment(stream(0));
        let allowance = Arc::new(ByteAllowance::new(1 << 20));
        let mut w =
            ExtentWriter::create(&unit, one_range(0..1), config(None, 1), allowance.clone())
                .expect("writer");
        let dir = w.dir().expect("dir").to_path_buf();
        std::fs::write(extent_path(&dir, 0), b"").expect("squat extent");
        match w.push(stream(0), 0, &src, &b) {
            Err(ExtentError::Io { what, .. }) => assert_eq!(what, "create extent"),
            other => panic!("expected Io, got {other:?}"),
        }
        let charged = allowance.used();
        assert!(charged > 0);
        assert!(matches!(
            w.push(stream(0), 1, &src, &b),
            Err(ExtentError::WriterFailed)
        ));
        assert!(matches!(w.flush(), Err(ExtentError::WriterFailed)));
        assert_eq!(allowance.used(), charged);
        assert_eq!(w.counters().write_calls, 0);
        drop(w);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    #[test]
    fn a_failed_spill_create_after_the_charge_fails_the_writer() {
        let unit = unit_dir();
        let (src, b) = eight_row_fragment(stream(0));
        let mut cfg = config(None, 1);
        cfg.directory_memory_budget_bytes = 0;
        let allowance = Arc::new(ByteAllowance::new(1 << 20));
        let mut w =
            ExtentWriter::create(&unit, one_range(0..1), cfg, allowance.clone()).expect("writer");
        let dir = w.dir().expect("dir").to_path_buf();
        std::fs::write(dir.join(DIRECTORY_FILE), b"").expect("squat spill");
        match w.push(stream(0), 0, &src, &b) {
            Err(ExtentError::Io { what, .. }) => assert_eq!(what, "create directory spill"),
            other => panic!("expected Io, got {other:?}"),
        }
        let charged = allowance.used();
        assert!(matches!(
            w.push(stream(0), 1, &src, &b),
            Err(ExtentError::WriterFailed)
        ));
        assert_eq!(allowance.used(), charged);
        drop(w);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    #[test]
    fn a_dropped_writer_leaves_nothing_the_next_unit_reads() {
        let unit = unit_dir();
        let mut w = writer(&unit, one_range(0..10), config(None, 1));
        for s in 0..5 {
            let (src, b) = eight_row_fragment(stream(s));
            w.push(stream(s), 0, &src, &b).expect("push");
        }
        assert_eq!(w.counters().write_calls, 5);
        let first_dir = w.dir().expect("dir").to_path_buf();
        assert!(extent_path(&first_dir, 0).exists());
        drop(w);
        assert!(!first_dir.exists());
        assert_eq!(std::fs::read_dir(&unit).expect("unit").count(), 0);

        let mut w = writer(&unit, one_range(0..10), config(None, 1));
        let (src, b) = eight_row_fragment(stream(7));
        w.push(stream(7), 1, &src, &b).expect("push");
        let r = w.finish().expect("finish");
        let got = r.read_range(0).expect("read");
        assert_eq!(got.len(), 1);
        assert_eq!(
            (got[0].stream, got[0].pieces()),
            (
                stream(7),
                &[Piece {
                    input_ordinal: 1,
                    rows: 8
                }][..]
            )
        );
        drop(r);
        assert_eq!(std::fs::read_dir(&unit).expect("unit").count(), 0);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    #[test]
    fn malformed_fragments_are_refused() {
        let unit = unit_dir();
        let mut w = writer(&unit, vec![0..4, 10..12], config(None, 1 << 20));
        let (src, b) = eight_row_fragment(stream(1));
        let refused = |r: Result<()>| matches!(r, Err(ExtentError::InvalidFragment(_)));
        assert!(
            refused(w.push(stream(5), 0, &src, &b)),
            "outside every range"
        );
        assert!(refused(w.push(stream(2), 0, &src, &b)), "wrong stream id");
        assert!(refused(w.push(stream(1), 0, &src[..7], &b)), "row count");
        let mut unsorted = src.clone();
        unsorted.swap(2, 3);
        let mut same_ts = b.clone();
        same_ts.ts_ns = vec![5; 8];
        assert!(
            refused(w.push(stream(1), 0, &unsorted, &same_ts)),
            "unsorted"
        );
        let mut two = mixed_records(stream(1), 2, 0);
        two.extend(mixed_records(stream(2), 2, 10));
        let two = batch_of(&two);
        assert!(
            refused(w.push(stream(1), 0, &[0, 1, 2, 3], &two)),
            "two streams"
        );
        assert!(
            refused(w.push(stream(1), 0, &[], &ColumnarLogBatch::new())),
            "empty"
        );
        assert_eq!(w.counters().fragments_written, 0);
        let (src, b) = eight_row_fragment(stream(11));
        w.push(stream(11), 0, &src, &b)
            .expect("in the second range");
        drop(w);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    // -----------------------------------------------------------------------
    // Reading by chunk entries.

    fn build_reader(
        unit: &Path,
        cfg: ExtentConfig,
        ranges: Vec<Range<u32>>,
        frags: &[Frag],
    ) -> ExtentReader {
        let mut w = writer(unit, ranges, cfg);
        for (s, pieces, src, b) in frags {
            w.push_pieces(*s, pieces, src, b).expect("push");
        }
        w.finish().expect("finish")
    }

    /// `got` holds exactly `want`'s fragments, in `want`'s order, bit for
    /// bit.
    fn same(got: &[ScratchFragment], want: &[ScratchFragment]) {
        assert_eq!(got.len(), want.len());
        for (k, (g, w)) in got.iter().zip(want).enumerate() {
            assert_eq!(
                (g.stream, g.pieces(), &g.source_rows),
                (w.stream, w.pieces(), &w.source_rows),
                "fragment {k}"
            );
            assert_eq!(
                g.piece_ranges().collect::<Vec<_>>(),
                w.piece_ranges().collect::<Vec<_>>(),
                "fragment {k}"
            );
            assert_eq!(
                encoded(&g.source_rows, &g.batch),
                encoded(&w.source_rows, &w.batch),
                "fragment {k}"
            );
        }
    }

    /// A deterministic shuffle of `0..n`.
    fn permutation(n: usize, seed: u64) -> Vec<usize> {
        let mut v: Vec<usize> = (0..n).collect();
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        for i in (1..n).rev() {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            v.swap(i, (x % (i as u64 + 1)) as usize);
        }
        v
    }

    /// Four ranges: one with 36 chunks over four streams, one with a single
    /// chunk, an empty one, and one with 27 chunks. Pushed input-major, so
    /// file order is not directory order.
    fn generated() -> (Vec<Range<u32>>, Vec<Frag>) {
        let ranges = vec![0..4, 4..5, 5..8, 8..12];
        let mut frags = Vec::new();
        for input in 0..3u32 {
            for s in [0u32, 1, 2, 3, 8, 9, 11] {
                for part in 0..3u64 {
                    let rows = 3 + (s as usize + part as usize) % 5;
                    let base = 10_000 * i64::from(input) + 1_000 * part as i64;
                    let b = batch_of(&mixed_records(stream(s), rows, base));
                    let src = (0..rows as u64).map(|r| part * 100 + r).collect();
                    frags.push((stream(s), one(input, &b), src, b));
                }
            }
        }
        let b = batch_of(&mixed_records(stream(4), 6, 0));
        frags.push((stream(4), one(1, &b), (0..6).collect(), b));
        (ranges, frags)
    }

    /// Several flushes, several extents and a spilled directory.
    fn generated_config() -> ExtentConfig {
        let mut cfg = config(Some(1), 2048);
        cfg.extent_target_bytes = 8192;
        cfg.directory_memory_budget_bytes = 10 * size_of::<ChunkEntry>();
        cfg
    }

    fn assert_send_sync<T: Send + Sync>() {}

    /// The rows of a piece built by [`pieced`].
    #[derive(Clone, Copy, Debug)]
    enum Shape {
        /// Every column shape, as [`mixed_records`].
        Mixed,
        /// A body and two low-cardinality attributes.
        Lean,
    }

    fn lean_records(s: StreamKey, rows: usize, base_ts: i64) -> Vec<LogRecord> {
        (0..rows)
            .map(|i| {
                record(
                    s,
                    base_ts + i as i64 * 3,
                    "GET /api/v1/items 200 12ms",
                    vec![
                        (
                            "http.method".into(),
                            AttrValue::Str(["GET", "PUT"][i % 2].into()),
                        ),
                        ("status".into(), AttrValue::I64(200)),
                    ],
                )
            })
            .collect()
    }

    /// A fragment of stream `s` with one piece per `(input, rows)` of `plan`,
    /// in that order. Each piece starts at a time drawn from `seed`, so the
    /// pieces overlap in time and a later piece may start before an earlier
    /// one ends; source rows ascend inside each piece.
    fn pieced(s: StreamKey, plan: &[(u32, usize)], shape: Shape, dict: bool, seed: u64) -> Frag {
        let mut recs = Vec::new();
        let mut src = Vec::new();
        let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        for &(_, rows) in plan {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let base = (x % 64) as i64 * 2;
            recs.extend(match shape {
                Shape::Mixed => mixed_records(s, rows, base),
                Shape::Lean => lean_records(s, rows, base),
            });
            let first = (x >> 40) & 0xff;
            src.extend((0..rows as u64).map(|i| first + i * 2));
        }
        let mut b = batch_of(&recs);
        if dict {
            b = b.with_dictionaries();
        }
        let pieces = plan
            .iter()
            .map(|&(input_ordinal, rows)| Piece {
                input_ordinal,
                rows: rows as u32,
            })
            .collect();
        (s, pieces, src, b)
    }

    /// `count` pieces from input `first_input` up, inputs strictly ascending
    /// by 2 or 4, of 1 to 40 rows: every size once in any 40 pieces in a row.
    fn plan(count: usize, first_input: u32, seed: usize) -> Vec<(u32, usize)> {
        (0..count)
            .map(|k| {
                let input = first_input + 3 * k as u32 + (k % 2) as u32;
                (input, 1 + (k * 7 + seed) % 40)
            })
            .collect()
    }

    /// `g` is `f` field by field: stream, piece table, each piece's rows and
    /// input, runs, source rows, batch and its encoding.
    fn same_frag(g: &ScratchFragment, f: &Frag) {
        let (s, pieces, src, b) = f;
        assert_eq!(g.stream, *s);
        assert_eq!(g.pieces(), &pieces[..]);
        let mut start = 0;
        let mut runs = Vec::new();
        for (k, p) in pieces.iter().enumerate() {
            let rows = start..start + p.rows as usize;
            assert_eq!(g.piece_rows(k), Some(rows.clone()), "piece {k}");
            assert_eq!(g.piece_input(k), Some(p.input_ordinal), "piece {k}");
            runs.push((p.input_ordinal, rows.clone()));
            start = rows.end;
        }
        assert_eq!(
            (g.piece_rows(pieces.len()), g.piece_input(pieces.len())),
            (None, None)
        );
        assert_eq!(g.piece_ranges().collect::<Vec<_>>(), runs);
        assert_eq!(&g.source_rows, src);
        assert_eq!(&g.batch, b);
        assert_eq!(encoded(&g.source_rows, &g.batch), encoded(src, b));
    }

    /// `e` describes the whole of `f`: stream, input bounds, rows, piece
    /// count, and the min and max key over every row.
    fn entry_matches(e: &ChunkEntry, f: &Frag) {
        let (s, pieces, _, b) = f;
        let (first, last) = bounds(f);
        let lowest = pieces.first().expect("pieces").input_ordinal;
        let highest = pieces.last().expect("pieces").input_ordinal;
        assert_eq!(
            (
                e.stream,
                e.lowest_input,
                e.highest_input,
                e.rows,
                e.pieces,
                e.first,
                e.last
            ),
            (
                *s,
                lowest,
                highest,
                b.num_rows as u32,
                pieces.len() as u32,
                first,
                last
            )
        );
    }

    /// `generated`'s ranges holding multi-piece fragments: one to six pieces
    /// of one to nine rows, overlapping in time, mixed and lean, dictionary
    /// and plain.
    fn generated_pieced() -> (Vec<Range<u32>>, Vec<Frag>) {
        let ranges = vec![0..4, 4..5, 5..8, 8..12];
        let mut frags = Vec::new();
        for s in [0u32, 1, 2, 3, 4, 8, 9, 11] {
            for part in 0..4u32 {
                let count = 1 + ((s + part) % 6) as usize;
                let plan: Vec<(u32, usize)> = (0..count)
                    .map(|k| (part + 2 * k as u32, 1 + (k + (s + part) as usize) % 9))
                    .collect();
                let shape = if part % 2 == 0 {
                    Shape::Mixed
                } else {
                    Shape::Lean
                };
                frags.push(pieced(
                    stream(s),
                    &plan,
                    shape,
                    s % 2 == 0,
                    u64::from(s * 10 + part),
                ));
            }
        }
        (ranges, frags)
    }

    #[test]
    fn read_entries_returns_the_fragments_of_the_entries_given_in_their_order() {
        assert_send_sync::<ExtentReader>();
        let unit = unit_dir();
        let (ranges, frags) = generated();
        let r = build_reader(&unit, generated_config(), ranges.clone(), &frags);
        let twin = build_reader(&unit, generated_config(), ranges.clone(), &frags);
        assert!(r.counters().directory_spills > 0);
        assert!(r.lock().extents.len() > 1);
        let mut counts = Vec::new();
        for i in 0..ranges.len() {
            let entries = r.entries(i).expect("entries");
            counts.push(entries.len());
            assert_eq!(twin.entries(i).expect("twin entries"), {
                // Entries differ only by their writer.
                let mut e = entries.clone();
                let tw = twin.lock().writer;
                e.iter_mut().for_each(|e| e.writer = tw);
                e
            });
            let t0 = twin.counters();
            let whole = twin.read_range(i).expect("read_range");
            let t1 = twin.counters();

            // Every entry, in entry order: read_range's fragments, at
            // read_range's cost.
            let c0 = r.counters();
            let got = r.read_entries(&entries).expect("entry order");
            let c1 = r.counters();
            same(&got, &whole);
            let stored: u64 = entries.iter().map(|e| u64::from(e.len)).sum();
            assert_eq!(c1.bytes_read - c0.bytes_read, stored);
            assert_eq!(t1.bytes_read - t0.bytes_read, stored);
            assert_eq!(c1.read_calls - c0.read_calls, t1.read_calls - t0.read_calls);
            assert_eq!(c1.fragments_read - c0.fragments_read, entries.len() as u64);

            // A permutation: the fragments in that order.
            let order = permutation(entries.len(), i as u64 + 7);
            if entries.len() > 2 {
                assert_ne!(order, (0..entries.len()).collect::<Vec<_>>());
            }
            let given: Vec<_> = order.iter().map(|&k| entries[k]).collect();
            let want: Vec<_> = order.iter().map(|&k| whole[k].clone()).collect();
            same(&r.read_entries(&given).expect("permuted"), &want);

            // A subset, reversed: exactly those.
            let pick: Vec<usize> = (0..entries.len()).filter(|k| k % 3 == 1).rev().collect();
            let given: Vec<_> = pick.iter().map(|&k| entries[k]).collect();
            let want: Vec<_> = pick.iter().map(|&k| whole[k].clone()).collect();
            let c0 = r.counters();
            same(&r.read_entries(&given).expect("subset"), &want);
            let read = r.counters().bytes_read - c0.bytes_read;
            assert_eq!(read, given.iter().map(|e| u64::from(e.len)).sum::<u64>());

            // An entry given twice is read once and returned twice.
            if let Some(&e) = entries.last() {
                let c0 = r.counters();
                let twice = r.read_entries(&[e, e]).expect("twice");
                let c1 = r.counters();
                let last = whole.last().expect("a fragment").clone();
                same(&twice, &[last.clone(), last]);
                assert_eq!(
                    (c1.read_calls - c0.read_calls, c1.bytes_read - c0.bytes_read),
                    (1, u64::from(e.len))
                );
            }

            // Reading by entries consumes nothing.
            same(&r.read_entries(&entries).expect("again"), &whole);

            // read_range released the twin's range; releasing it again
            // changes nothing.
            let t2 = twin.counters();
            twin.release_range(i).expect("release after read_range");
            assert_eq!(twin.counters(), t2);
        }
        assert_eq!(counts, [36, 1, 0, 27]);
        assert!(r.read_entries(&[]).expect("no entries").is_empty());
        drop((r, twin));
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    #[test]
    fn threads_share_one_reader_and_each_gets_its_own_entries() {
        for (ranges, frags) in [generated(), generated_pieced()] {
            threads_share_one_reader(ranges, &frags);
        }
    }

    fn threads_share_one_reader(ranges: Vec<Range<u32>>, frags: &[Frag]) {
        const THREADS: usize = 4;
        const ROUNDS: usize = 64;
        let unit = unit_dir();
        let r = build_reader(&unit, generated_config(), ranges.clone(), frags);
        let twin = build_reader(&unit, generated_config(), ranges.clone(), frags);
        let mut entries = r.entries(0).expect("entries");
        entries.extend(r.entries(3).expect("entries"));
        let mut want = twin.read_range(0).expect("read");
        want.extend(twin.read_range(3).expect("read"));
        let mut pushed = expected_order(frags, &ranges[0]);
        pushed.extend(expected_order(frags, &ranges[3]));
        assert_eq!(want.len(), pushed.len());
        for (g, f) in want.iter().zip(&pushed) {
            same_frag(g, f);
        }
        let pieces: u64 = pushed.iter().map(|f| f.1.len() as u64).sum();
        let stored: u64 = entries.iter().map(|e| u64::from(e.len)).sum();
        let barrier = std::sync::Barrier::new(THREADS);
        let c0 = r.counters();
        std::thread::scope(|scope| {
            for t in 0..THREADS {
                let (r, entries, want, barrier) = (&r, &entries, &want, &barrier);
                scope.spawn(move || {
                    for round in 0..ROUNDS {
                        // Entry k goes to thread (k + round) % THREADS, so
                        // the threads' subsets interleave in every extent.
                        let mine: Vec<usize> = (0..entries.len())
                            .filter(|k| (k + round) % THREADS == t)
                            .rev()
                            .collect();
                        let given: Vec<_> = mine.iter().map(|&k| entries[k]).collect();
                        let expected: Vec<_> = mine.iter().map(|&k| want[k].clone()).collect();
                        barrier.wait();
                        same(&r.read_entries(&given).expect("read"), &expected);
                    }
                });
            }
        });
        let c1 = r.counters();
        assert_eq!(
            c1.fragments_read - c0.fragments_read,
            (ROUNDS * entries.len()) as u64
        );
        assert_eq!(c1.bytes_read - c0.bytes_read, ROUNDS as u64 * stored);
        assert_eq!(c1.pieces_read - c0.pieces_read, ROUNDS as u64 * pieces);
        let kept = lock_scratch(&r.scratch).len();
        assert!(
            (1..=READ_SCRATCH_KEEP_SETS).contains(&kept),
            "{kept} sets kept"
        );
        drop((r, twin));
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    #[test]
    fn a_reader_keeps_at_most_two_read_buffer_sets_however_many_calls_ran_at_once() {
        assert_eq!(READ_SCRATCH_KEEP_SETS, 2);
        let unit = unit_dir();
        let (ranges, frags) = generated();
        let r = build_reader(&unit, generated_config(), ranges, &frags);

        // Eight calls in flight at once each hold a set; when all return,
        // the reader keeps two of them and frees the rest.
        let held: Vec<ReadScratch> = (0..8)
            .map(|_| {
                let mut s = r.take_read_scratch();
                s.region.reserve(4096);
                s
            })
            .collect();
        assert_eq!(lock_scratch(&r.scratch).len(), 0);
        for s in held {
            r.keep_read_scratch(s);
        }
        let kept = lock_scratch(&r.scratch);
        assert_eq!(kept.len(), READ_SCRATCH_KEEP_SETS);
        assert!(kept.iter().all(|s| s.region.capacity() >= 4096));
        drop(kept);

        // A set over the byte cap is freed even with room for it.
        lock_scratch(&r.scratch).clear();
        let mut big = ReadScratch::default();
        big.region.reserve(READ_SCRATCH_KEEP_BYTES + 1);
        r.keep_read_scratch(big);
        assert_eq!(lock_scratch(&r.scratch).len(), 0);

        // Sixteen threads calling read_entries on the reader at once.
        const THREADS: usize = 16;
        const ROUNDS: usize = 32;
        let entries = r.entries(0).expect("entries");
        let barrier = std::sync::Barrier::new(THREADS);
        let in_flight = std::sync::atomic::AtomicUsize::new(0);
        let most_in_flight = std::sync::atomic::AtomicUsize::new(0);
        let most_kept = std::sync::atomic::AtomicUsize::new(0);
        let fragments = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let (r, entries, barrier) = (&r, &entries, &barrier);
                let (in_flight, most_in_flight) = (&in_flight, &most_in_flight);
                let (most_kept, fragments) = (&most_kept, &fragments);
                scope.spawn(move || {
                    use std::sync::atomic::Ordering::SeqCst;
                    // No assertion in here: a panicking thread would leave
                    // the others waiting at the barrier.
                    for _ in 0..ROUNDS {
                        barrier.wait();
                        let now = in_flight.fetch_add(1, SeqCst) + 1;
                        most_in_flight.fetch_max(now, SeqCst);
                        let got = r.read_entries(entries).map_or(0, |f| f.len());
                        in_flight.fetch_sub(1, SeqCst);
                        fragments.fetch_add(got, SeqCst);
                        most_kept.fetch_max(lock_scratch(&r.scratch).len(), SeqCst);
                    }
                });
            }
        });
        use std::sync::atomic::Ordering::SeqCst;
        assert_eq!(fragments.load(SeqCst), THREADS * ROUNDS * entries.len());
        let most = most_in_flight.load(SeqCst);
        assert!(
            most > READ_SCRATCH_KEEP_SETS,
            "at most {most} calls overlapped"
        );
        let most_kept = most_kept.load(SeqCst);
        assert!(most_kept <= READ_SCRATCH_KEEP_SETS, "{most_kept} sets kept");
        let kept = lock_scratch(&r.scratch).len();
        assert!(
            (1..=READ_SCRATCH_KEEP_SETS).contains(&kept),
            "{kept} sets kept"
        );
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Six raw fragments of three streams in one range, one flush, one
    /// extent; each body is a run of 'a', so a flipped body byte still
    /// decodes.
    fn six_raw_fragments() -> Vec<Frag> {
        let mut frags = Vec::new();
        for s in 0..3u32 {
            for input in 0..2u32 {
                let recs: Vec<_> = (0..4)
                    .map(|i| record(stream(s), 100 + i, "aaaaaaaaaaaaaaaa", vec![]))
                    .collect();
                let src = (0..4).map(|r| r + u64::from(input) * 100).collect();
                let b = batch_of(&recs);
                frags.push((stream(s), one(input, &b), src, b));
            }
        }
        frags
    }

    #[test]
    fn damage_is_a_typed_error_for_the_entries_that_cover_it_only() {
        #[derive(Debug, Clone, Copy)]
        enum Damage {
            Payload,
            Header,
            Truncated,
        }
        for damage in [Damage::Payload, Damage::Header, Damage::Truncated] {
            let unit = unit_dir();
            let frags = six_raw_fragments();
            let cfg = config(None, 1 << 20);
            let twin = build_reader(&unit, cfg, one_range(0..10), &frags);
            let want = twin.read_range(0).expect("twin");
            let mut w = codec_writer(&unit, one_range(0..10), 1 << 20, Codec::Raw);
            for (s, pieces, src, b) in &frags {
                w.push_pieces(*s, pieces, src, b).expect("push");
            }
            let path = extent_path(w.dir().expect("dir"), 0);
            let r = w.finish().expect("finish");
            let entries = r.entries(0).expect("entries");
            assert_eq!(entries.len(), 6);
            assert_eq!(r.lock().extents.len(), 1);
            // The frame at the end of the file, for truncation; the second
            // in directory order otherwise.
            let last = (0..6)
                .max_by_key(|&k| entries[k].offset)
                .expect("a last frame");
            let victim = match damage {
                Damage::Truncated => last,
                _ => 1,
            };
            let e = entries[victim];
            match damage {
                Damage::Payload => {
                    let bytes = std::fs::read(&path).expect("extent");
                    let frame = &bytes[e.offset as usize..(e.offset + u64::from(e.len)) as usize];
                    let at = frame
                        .windows(4)
                        .position(|w| w == b"aaaa")
                        .expect("body bytes");
                    assert!(at >= FRAME_HEADER_BYTES);
                    patch(&path, e.offset + at as u64, |_| b'b');
                }
                // The payload length, which a raw frame's body does not
                // need: only the crc catches it.
                Damage::Header => patch(&path, e.offset + 9, |b| b ^ 0x01),
                Damage::Truncated => {
                    let file = File::options().write(true).open(&path).expect("open");
                    file.set_len(e.offset + u64::from(e.len) / 2)
                        .expect("truncate");
                }
            }
            match r.read_entries(&[e]) {
                Err(ExtentError::Corrupt { offset, .. }) => assert_eq!(offset, e.offset),
                other => panic!("{damage:?}: expected Corrupt, got {other:?}"),
            }
            assert!(
                matches!(r.read_entries(&entries), Err(ExtentError::Corrupt { .. })),
                "{damage:?}: the whole range covers the damage"
            );
            let others: Vec<usize> = (0..6).filter(|&k| k != victim).rev().collect();
            let given: Vec<_> = others.iter().map(|&k| entries[k]).collect();
            let expected: Vec<_> = others.iter().map(|&k| want[k].clone()).collect();
            same(&r.read_entries(&given).expect("undamaged"), &expected);
            drop((r, twin));
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    #[test]
    fn entries_the_reader_did_not_list_are_refused() {
        let unit = unit_dir();
        let frags = six_raw_fragments();
        let cfg = config(None, 1 << 20);
        let r = build_reader(&unit, cfg.clone(), vec![0..2, 2..10], &frags);
        let other = build_reader(&unit, cfg, vec![0..2, 2..10], &frags);
        let entries = r.entries(0).expect("entries");
        let foreign = other.entries(0).expect("entries");
        assert_eq!(entries.len(), 4);
        // Identical but for the writer: same frames, same bytes.
        assert_eq!(
            (foreign[0].offset, foreign[0].len, foreign[0].crc),
            (entries[0].offset, entries[0].len, entries[0].crc)
        );
        let refused = |given: &[ChunkEntry], what: &str| {
            let before = r.counters();
            match r.read_entries(given) {
                Err(ExtentError::UnknownEntry { .. }) => {}
                other => panic!("{what}: expected UnknownEntry, got {other:?}"),
            }
            let after = r.counters();
            assert_eq!(
                (after.read_calls, after.bytes_read),
                (before.read_calls, before.bytes_read),
                "{what}: nothing is read"
            );
        };
        refused(&[foreign[0]], "another reader's entry");
        let e = entries[1];
        let later = FullKey {
            ts_ns: e.last.ts_ns + 1,
            ..e.last
        };
        let forged: [(&str, ChunkEntry); 13] = [
            (
                "pieces + 1",
                ChunkEntry {
                    pieces: e.pieces + 1,
                    ..e
                },
            ),
            (
                "highest input + 1",
                ChunkEntry {
                    highest_input: e.highest_input + 1,
                    ..e
                },
            ),
            ("first key", ChunkEntry { first: later, ..e }),
            ("last key", ChunkEntry { last: later, ..e }),
            (
                "offset + 1",
                ChunkEntry {
                    offset: e.offset + 1,
                    ..e
                },
            ),
            (
                "offset - 1",
                ChunkEntry {
                    offset: e.offset - 1,
                    ..e
                },
            ),
            (
                "len + 1",
                ChunkEntry {
                    len: e.len + 1,
                    ..e
                },
            ),
            (
                "len - 1",
                ChunkEntry {
                    len: e.len - 1,
                    ..e
                },
            ),
            (
                "another chunk's offset",
                ChunkEntry {
                    offset: entries[2].offset,
                    ..e
                },
            ),
            (
                "extent + 1",
                ChunkEntry {
                    extent: e.extent + 1,
                    ..e
                },
            ),
            (
                "crc",
                ChunkEntry {
                    crc: e.crc ^ 1,
                    ..e
                },
            ),
            (
                "rows",
                ChunkEntry {
                    rows: e.rows + 1,
                    ..e
                },
            ),
            (
                "outside every range",
                ChunkEntry {
                    stream: stream(100),
                    ..e
                },
            ),
        ];
        for (what, bad) in forged {
            refused(&[bad], what);
            refused(&[entries[0], bad], what);
        }
        // An entry of a released range is the range's error.
        r.release_range(0).expect("release");
        assert!(matches!(
            r.read_entries(&[e]),
            Err(ExtentError::Range {
                range: 0,
                why: "released"
            })
        ));
        drop((r, other));
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Fragments of three ranges of about 512 KiB each, `0..10`, `10..20`
    /// and `20..30`. Written range by range in one flush they lie as
    /// [range 0][range 1][range 2] in one extent.
    fn three_range_frags() -> Vec<Frag> {
        let mut frags = Vec::new();
        for range in 0..3u32 {
            for s in 0..4u32 {
                for input in 0..8u32 {
                    let recs: Vec<_> = (0..16)
                        .map(|i| {
                            let body: String = (0..1000)
                                .map(|k| char::from(b'a' + ((k * 7 + i * 3 + s) % 26) as u8))
                                .collect();
                            record(stream(range * 10 + s), 100 + i64::from(i), &body, vec![])
                        })
                        .collect();
                    let src = (0..16).map(|r| r + u64::from(input) * 100).collect();
                    let b = batch_of(&recs);
                    frags.push((stream(range * 10 + s), one(input, &b), src, b));
                }
            }
        }
        frags
    }

    #[test]
    fn a_released_range_reads_as_an_error_and_gives_its_bytes_back() {
        let ranges = vec![0..10, 10..20, 20..30];
        let frags = three_range_frags();
        let unit = unit_dir();
        let cfg = config(None, 1 << 30);
        let twin = build_reader(&unit, cfg, ranges.clone(), &frags);
        let want: Vec<_> = (0..3).map(|i| twin.read_range(i).expect("twin")).collect();
        let mut w = codec_writer(&unit, ranges, 1 << 30, Codec::Raw);
        for (s, pieces, src, b) in &frags {
            w.push_pieces(*s, pieces, src, b).expect("push");
        }
        let path = extent_path(w.dir().expect("dir"), 0);
        let r = w.finish().expect("finish");
        let entries: Vec<Vec<ChunkEntry>> =
            (0..3).map(|i| r.entries(i).expect("entries")).collect();
        let bytes: Vec<u64> = entries
            .iter()
            .map(|es| es.iter().map(|e| u64::from(e.len)).sum())
            .collect();
        let end = |i: usize| {
            entries[i]
                .iter()
                .map(|e| e.offset + u64::from(e.len))
                .max()
                .expect("frames")
        };
        assert!(end(0) < end(1) && end(1) < end(2));
        let c = r.counters();
        assert_eq!(r.lock().extents.len(), 1);
        assert_eq!(c.write_calls, 1);
        assert_eq!(bytes.iter().sum::<u64>(), c.bytes_written);
        assert_eq!(c.live_bytes, c.bytes_written);
        assert!(bytes[1] > 400 << 10, "{bytes:?}");
        let blocks = || {
            use std::os::unix::fs::MetadataExt;
            std::fs::metadata(&path).expect("extent").blocks() * 512
        };
        let allocated = blocks();

        // The middle range: off the counter, unreadable, neighbours intact.
        r.release_range(1).expect("release");
        let c1 = r.counters();
        assert_eq!(c.live_bytes - c1.live_bytes, bytes[1]);
        assert_eq!(c1.peak_live_bytes, c.peak_live_bytes);
        let released = |res: Result<Vec<ScratchFragment>>| {
            matches!(
                res,
                Err(ExtentError::Range {
                    range: 1,
                    why: "released"
                })
            )
        };
        assert!(released(r.read_entries(&entries[1][..1])));
        assert!(released(r.read_range(1)));
        assert!(matches!(
            r.entries(1),
            Err(ExtentError::Range {
                range: 1,
                why: "released"
            })
        ));
        same(&r.read_entries(&entries[0]).expect("range 0"), &want[0]);
        same(&r.read_entries(&entries[2]).expect("range 2"), &want[2]);
        let punch_failed = r.lock().punch_failed;
        eprintln!(
            "hole punch: {} of {} bytes allocated after releasing {} (punch failed: {punch_failed})",
            blocks(),
            allocated,
            bytes[1]
        );
        if cfg!(target_os = "linux") && !punch_failed {
            // Whole file-system blocks inside the range's frames are freed.
            assert!(
                allocated - blocks() >= bytes[1] - (128 << 10),
                "{} of {allocated} allocated after punching {}",
                blocks(),
                bytes[1]
            );
            // Range 1's frames are one run.
            assert_eq!((c1.punch_calls, c1.punch_bytes), (1, bytes[1]));
        }
        assert_eq!(std::fs::metadata(&path).expect("extent").len(), end(2));
        // Releasing again changes nothing.
        let c2 = r.counters();
        r.release_range(1).expect("again");
        assert_eq!(r.counters(), c2);
        assert_eq!(c2.live_bytes, c1.live_bytes);

        // The tail range: the extent is truncated to range 0's end.
        r.release_range(2).expect("release");
        assert_eq!(std::fs::metadata(&path).expect("extent").len(), end(0));
        assert_eq!(r.counters().live_bytes, bytes[0]);
        same(&r.read_entries(&entries[0]).expect("range 0"), &want[0]);

        // The last range using the extent: it is deleted.
        r.release_range(0).expect("release");
        assert!(!path.exists());
        assert_eq!(r.counters().live_bytes, 0);
        assert_eq!(r.counters().peak_live_bytes, c.bytes_written);
        assert!(matches!(
            r.release_range(3),
            Err(ExtentError::Range { range: 3, .. })
        ));
        drop((r, twin));
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Allocated bytes of the file at `path`, after its delayed allocations
    /// are written out.
    fn allocated(path: &Path) -> u64 {
        use std::os::unix::fs::MetadataExt;
        let file = File::open(path).expect("extent");
        file.sync_all().expect("sync");
        file.metadata().expect("metadata").blocks() * 512
    }

    /// With [`ExtentConfig::punch_released`] off a release punches nothing:
    /// the extent keeps its blocks and both punch counters stay 0. The other
    /// two ways space comes back still run: the tail is truncated, and the
    /// extent goes with its last range.
    #[test]
    fn with_the_punch_off_a_release_keeps_the_blocks_and_still_truncates_and_deletes() {
        let ranges = vec![0..10, 10..20, 20..30];
        let frags = three_range_frags();
        let unit = unit_dir();
        let twin = build_reader(&unit, config(None, 1 << 30), ranges.clone(), &frags);
        let want: Vec<_> = (0..3).map(|i| twin.read_range(i).expect("twin")).collect();
        let cfg = ExtentConfig {
            punch_released: false,
            ..config(None, 1 << 30)
        };
        let mut w = writer(&unit, ranges, cfg);
        w.compressor = None;
        for (s, pieces, src, b) in &frags {
            w.push_pieces(*s, pieces, src, b).expect("push");
        }
        let path = extent_path(w.dir().expect("dir"), 0);
        let r = w.finish().expect("finish");
        assert_eq!(r.lock().extents.len(), 1);
        let entries: Vec<Vec<ChunkEntry>> =
            (0..3).map(|i| r.entries(i).expect("entries")).collect();
        let bytes = |i: usize| entries[i].iter().map(|e| u64::from(e.len)).sum::<u64>();
        let end = |i: usize| {
            entries[i]
                .iter()
                .map(|e| e.offset + u64::from(e.len))
                .max()
                .expect("frames")
        };
        let len = || std::fs::metadata(&path).expect("extent").len();
        let punches = || {
            let c = r.counters();
            (c.punch_calls, c.punch_bytes)
        };
        let before = allocated(&path);
        assert!(before >= bytes(0) + bytes(1) + bytes(2), "{before}");

        // The middle range: nothing freed, its neighbours intact.
        r.release_range(1).expect("release");
        if cfg!(target_os = "linux") {
            assert_eq!(allocated(&path), before, "the middle range was punched");
        }
        assert_eq!(punches(), (0, 0));
        assert_eq!(len(), end(2));
        assert_eq!(r.counters().live_bytes, bytes(0) + bytes(2));
        same(&r.read_entries(&entries[0]).expect("range 0"), &want[0]);
        same(&r.read_entries(&entries[2]).expect("range 2"), &want[2]);

        // The tail range: truncated to range 0's end, past the middle one.
        r.release_range(2).expect("release");
        assert_eq!(len(), end(0));
        assert_eq!(punches(), (0, 0));
        same(&r.read_entries(&entries[0]).expect("range 0"), &want[0]);

        // The last range: the extent is deleted.
        r.release_range(0).expect("release");
        assert!(!path.exists());
        assert_eq!(punches(), (0, 0));
        assert_eq!(r.counters().live_bytes, 0);
        drop((r, twin));
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Issue #5385: the allocated bytes, under an allowance of exactly the
    /// bytes written. Eight ranges lie end to end in one extent, each of
    /// `f` bytes of raw frames. With the punch off a release of a middle
    /// range takes `f` off the live bytes and nothing off the allocated
    /// ones; a release at the tail truncates away its own frames and those
    /// of the released ranges next to it, and the last release deletes the
    /// rest. With the punch on, on Linux, each release frees its own `f`
    /// once: the truncations and the delete free no punched byte again. The
    /// allocated peak is the bytes written either way.
    #[test]
    fn allocated_peak_stays_within_reservation_with_punch_off() {
        const RANGES: u32 = 8;
        let src: Vec<u64> = (0..8).collect();
        for punch in [false, true] {
            let unit = unit_dir();
            let write = |allowance: ByteAllowance| {
                let cfg = ExtentConfig {
                    punch_released: punch,
                    ..config(None, 1 << 30)
                };
                let ranges = (0..RANGES).map(|r| r..r + 1).collect();
                let mut w =
                    ExtentWriter::create(&unit, ranges, cfg, Arc::new(allowance)).expect("writer");
                w.compressor = None;
                for r in 0..RANGES {
                    let b = batch_of(&mixed_records(stream(r), 8, 1_000));
                    w.push_pieces(stream(r), &one(0, &b), &src, &b)
                        .expect("push");
                }
                w.finish()
            };
            let total = write(ByteAllowance::new(u64::MAX))
                .expect("finish")
                .counters()
                .bytes_written;
            assert!(matches!(
                write(ByteAllowance::new(total - 1)),
                Err(ExtentError::ReservationExhausted { .. })
            ));
            let r = write(ByteAllowance::new(total)).expect("within the allowance");
            let f = total / u64::from(RANGES);
            for range in 0..RANGES as usize {
                let entries = r.entries(range).expect("entries");
                let bytes: u64 = entries.iter().map(|e| u64::from(e.len)).sum();
                assert_eq!((bytes, entries[0].offset), (f, range as u64 * f));
            }
            let c = r.counters();
            assert_eq!((c.bytes_written, c.write_calls), (8 * f, 1));
            assert_eq!((c.live_bytes, c.allocated_bytes), (8 * f, 8 * f));

            let punches = punch && cfg!(target_os = "linux");
            // (range released, frames live after, frames on disk after with
            // the punch off, with it on)
            let steps = [
                (1, 7, 8, 7),
                (3, 6, 8, 6),
                (2, 5, 8, 5),
                (5, 4, 8, 4),
                // Truncated to range 6's end.
                (7, 3, 7, 3),
                // Truncated to range 4's end, over released range 5.
                (6, 2, 5, 2),
                // Truncated to range 0's end, over released 1, 2 and 3.
                (4, 1, 1, 1),
                // Deleted.
                (0, 0, 0, 0),
            ];
            for (range, live, unpunched, punched) in steps {
                r.release_range(range).expect("release");
                let c = r.counters();
                let on_disk = if punches { punched } else { unpunched };
                assert_eq!(
                    (c.live_bytes, c.allocated_bytes),
                    (live * f, on_disk * f),
                    "punch {punch}, after range {range}"
                );
                assert_eq!(
                    (c.peak_live_bytes, c.peak_allocated_bytes),
                    (total, total),
                    "punch {punch}, after range {range}"
                );
                if range == 5 {
                    let want = if punches { (4, 4 * f) } else { (0, 0) };
                    assert_eq!((c.punch_calls, c.punch_bytes), want, "punch {punch}");
                }
            }
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// Issue #5488: the process gauge, exact after each write, punch,
    /// truncation and delete, with two units alive. Both hold eight ranges of
    /// `f` bytes end to end in one extent, released in the order
    /// [`allocated_peak_stays_within_reservation_with_punch_off`] uses; the
    /// first unit then holds the frames that test pins, in units of `f`, and
    /// the second, which releases nothing, its 8. A figure taken from the
    /// live bytes falls at the first release with the punch off and fails.
    ///
    /// Each state is held for 10 s, the full extent from its write included,
    /// so the unit's byte-seconds are 10 s times the sum of its states: 53
    /// `f` with the punch off (8 six times over, 7, 5, 1 and 0 below) and,
    /// on Linux, 36 `f` with it on.
    #[test]
    fn the_gauge_and_the_byte_seconds_follow_every_change_of_allocated_bytes() {
        use crate::unit_impact::{ManualClock, UnitImpact};
        use ravel_cpu_gate::MonotonicClock;

        const RANGES: u32 = 8;
        const STEP_NS: u64 = 10_000_000_000;
        let src: Vec<u64> = (0..8).collect();
        let mut byte_ns = Vec::new();
        for punch in [false, true] {
            let clock = Arc::new(ManualClock::default());
            let (impact, _scope) =
                UnitImpact::scoped(Arc::clone(&clock) as Arc<dyn MonotonicClock>);
            let gauge = || impact.snapshot().scratch_allocated_bytes;
            let dir = unit_dir();
            let open = |unit: &Arc<UnitScratch>| {
                let cfg = ExtentConfig {
                    punch_released: punch,
                    ..config(None, 1 << 30)
                };
                let mut w = writer(&dir, (0..RANGES).map(|r| r..r + 1).collect(), cfg)
                    .for_unit(Some(Arc::clone(unit)));
                w.compressor = None;
                for r in 0..RANGES {
                    let b = batch_of(&mixed_records(stream(r), 8, 1_000));
                    w.push_pieces(stream(r), &one(0, &b), &src, &b)
                        .expect("push");
                }
                w
            };
            let (first, second) = (UnitScratch::new(), UnitScratch::new());
            let w = open(&first);
            assert_eq!(gauge(), 0, "nothing is on disk before the first flush");
            clock.set(STEP_NS);
            let r = w.finish().expect("finish");
            let total = r.counters().bytes_written;
            let f = total / u64::from(RANGES);
            assert_eq!(gauge(), 8 * f);
            let other = open(&second).finish().expect("finish");
            assert_eq!(gauge(), 16 * f);

            let punches = punch && cfg!(target_os = "linux");
            let mut now = STEP_NS;
            let mut held = 8;
            let mut held_sum = 0;
            for (range, unpunched, punched) in [
                (1, 8, 7),
                (3, 8, 6),
                (2, 8, 5),
                (5, 8, 4),
                (7, 7, 3),
                (6, 5, 2),
                (4, 1, 1),
                (0, 0, 0),
            ] {
                held_sum += held;
                now += STEP_NS;
                clock.set(now);
                r.release_range(range).expect("release");
                held = if punches { punched } else { unpunched };
                assert_eq!(gauge(), (held + 8) * f, "punch {punch}, after {range}");
                assert_eq!(r.counters().allocated_bytes, held * f);
            }
            assert_eq!(held_sum, if punches { 36 } else { 53 });
            assert_eq!(
                first.byte_ns(),
                u128::from(held_sum * f) * u128::from(STEP_NS),
                "punch {punch}"
            );
            byte_ns.push(first.byte_ns());
            let calls = impact.snapshot().scratch_punch_calls;
            assert_eq!(calls, r.counters().punch_calls);
            assert_eq!(calls > 0, punches);
            drop(r);
            assert_eq!(gauge(), 8 * f, "a drained reader's drop frees nothing more");
            // The second unit ends with every range unreleased.
            drop(other);
            assert_eq!(gauge(), 0);
            std::fs::remove_dir_all(&dir).expect("cleanup");
        }
        if cfg!(target_os = "linux") {
            assert!(byte_ns[1] < byte_ns[0], "release holds less: {byte_ns:?}");
        }
    }

    /// Issue #5488: a unit whose second flush the allowance refuses, and one
    /// whose extent cannot be created, leave the gauge at 0 once their
    /// writers are dropped, as does the directory spill file once its last
    /// range is listed.
    #[test]
    fn a_refused_or_failed_unit_and_a_spilled_directory_leave_the_gauge_at_zero() {
        use crate::unit_impact::{ManualClock, UnitImpact};

        let (impact, _scope) = UnitImpact::scoped(Arc::new(ManualClock::default()));
        let gauge = || impact.snapshot().scratch_allocated_bytes;
        let dir = unit_dir();
        let (src, b) = eight_row_fragment(stream(0));
        let open = |cfg: ExtentConfig, limit: u64| {
            ExtentWriter::create(
                &dir,
                one_range(0..1),
                cfg,
                Arc::new(ByteAllowance::new(limit)),
            )
            .expect("writer")
            .for_unit(Some(UnitScratch::new()))
        };

        // A one-byte buffer flushes at every push.
        let mut w = open(config(None, 1), u64::MAX);
        w.push(stream(0), 0, &src, &b).expect("push");
        let frame = w.counters().bytes_written;
        assert_eq!(gauge(), frame);
        drop(w);
        assert_eq!(gauge(), 0);

        let mut w = open(config(None, 1), frame);
        w.push(stream(0), 0, &src, &b).expect("push");
        assert!(matches!(
            w.push(stream(0), 1, &src, &b),
            Err(ExtentError::ReservationExhausted { .. })
        ));
        assert_eq!(gauge(), frame, "the refused bytes were not written");
        drop(w);
        assert_eq!(gauge(), 0, "refused");

        let rolling = ExtentConfig {
            extent_target_bytes: 1,
            ..config(None, 1)
        };
        let mut w = open(rolling, u64::MAX);
        w.push(stream(0), 0, &src, &b).expect("push");
        std::fs::write(extent_path(w.dir().expect("dir"), 1), b"").expect("squat");
        assert!(matches!(
            w.push(stream(0), 1, &src, &b),
            Err(ExtentError::Io { .. })
        ));
        assert_eq!(gauge(), frame);
        drop(w);
        assert_eq!(gauge(), 0, "failed");

        let spilling = ExtentConfig {
            directory_memory_budget_bytes: 0,
            ..config(None, 1)
        };
        let mut w = open(spilling, u64::MAX);
        w.push(stream(0), 0, &src, &b).expect("push");
        let c = w.counters();
        assert_eq!(c.directory_spills, 1);
        assert!(c.bytes_written > frame);
        assert_eq!(gauge(), c.bytes_written);
        let r = w.finish().expect("finish");
        r.entries(0).expect("entries");
        assert_eq!(gauge(), frame, "the listed spill file is deleted");
        r.release_range(0).expect("release");
        assert_eq!(gauge(), 0);
        drop(r);
        assert_eq!(gauge(), 0);
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }

    /// Two ranges whose frames alternate in one extent, a flush per
    /// fragment: a release of range 0 punches each of its frames on its own,
    /// and the counters hold those calls and their bytes. The release of
    /// range 1, the extent's last, deletes it and punches nothing.
    #[test]
    fn the_punch_counters_hold_the_runs_a_release_punched() {
        let mut frags = Vec::new();
        for input in 0..5u32 {
            for ordinal in [0u32, 10] {
                let b = batch_of(&mixed_records(stream(ordinal), 8, 1_000));
                let src = (0..8).map(|r| r + u64::from(input) * 100).collect();
                frags.push((stream(ordinal), one(input, &b), src, b));
            }
        }
        let unit = unit_dir();
        let r = build_reader(&unit, config(None, 1), vec![0..10, 10..20], &frags);
        assert_eq!(r.lock().extents.len(), 1);
        let entries = r.entries(0).expect("entries");
        assert_eq!(entries.len(), 5);
        let bytes: u64 = entries.iter().map(|e| u64::from(e.len)).sum();
        let c = r.counters();
        assert_eq!((c.punch_calls, c.punch_bytes), (0, 0));

        r.release_range(0).expect("release");
        let c = r.counters();
        if cfg!(target_os = "linux") {
            assert_eq!((c.punch_calls, c.punch_bytes), (5, bytes));
        } else {
            assert_eq!((c.punch_calls, c.punch_bytes), (0, 0));
        }
        r.release_range(1).expect("release");
        let last = r.counters();
        assert_eq!(
            (last.punch_calls, last.punch_bytes),
            (c.punch_calls, c.punch_bytes)
        );
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    // -----------------------------------------------------------------------
    // Fragments of many pieces.

    #[test]
    fn multi_piece_fragments_round_trip_piece_by_piece() {
        let mut frags = Vec::new();
        let mut s = 0u32;
        for count in [1usize, 2, 7, 300] {
            for shape in [Shape::Mixed, Shape::Lean] {
                for dict in [false, true] {
                    let plan = plan(count, s % 3, s as usize);
                    frags.push(pieced(stream(s), &plan, shape, dict, u64::from(s)));
                    s += 1;
                }
            }
        }
        // Inputs far apart: deltas of several LEB128 bytes.
        let far = [(0, 3), (1_000_000, 1), (u32::MAX, 40)];
        frags.push(pieced(stream(s), &far, Shape::Mixed, true, 99));
        let streams = s + 1;

        // The shapes the test claims are present.
        let sizes: BTreeSet<u32> = frags
            .iter()
            .flat_map(|f| f.1.iter().map(|p| p.rows))
            .collect();
        assert_eq!(sizes, (1..=40).collect());
        let counts: BTreeSet<usize> = frags.iter().map(|f| f.1.len()).collect();
        assert_eq!(counts, [1, 2, 3, 7, 300].into());
        let dict = |f: &Frag| !f.3.dyn_col_dicts.is_empty();
        assert!(frags.iter().any(dict) && !frags.iter().all(dict));
        assert!(
            frags
                .iter()
                .any(|f| f.3.residual_attrs.iter().any(|r| !r.is_empty()))
        );
        assert!(frags.iter().any(|f| {
            f.3.dyn_columns
                .iter()
                .any(|c| matches!(&c.cells, DynCells::Bytes(b) if !b.nested.is_empty()))
        }));

        let pieces: u64 = frags.iter().map(|f| f.1.len() as u64).sum();
        let rows: u64 = frags.iter().map(|f| f.3.num_rows as u64).sum();
        let ranges = vec![0..5, 5..12, 12..streams];
        let mut spilled = config(Some(1), 2048);
        spilled.directory_memory_budget_bytes = 3 * size_of::<ChunkEntry>();
        spilled.extent_target_bytes = 16 << 10;
        for (name, cfg) in [
            ("raw", config(None, 4096)),
            ("zstd", config(Some(1), 4096)),
            ("spilled zstd", spilled),
        ] {
            let unit = unit_dir();
            let r = build_reader(&unit, cfg, ranges.clone(), &frags);
            let c = r.counters();
            assert_eq!(
                (c.fragments_written, c.pieces_written, c.rows_written),
                (frags.len() as u64, pieces, rows),
                "{name}"
            );
            for (i, range) in ranges.iter().enumerate() {
                let want = expected_order(&frags, range);
                let entries = r.entries(i).expect("entries");
                assert_eq!(entries.len(), want.len(), "{name}");
                for (e, f) in entries.iter().zip(&want) {
                    entry_matches(e, f);
                }
                let order = permutation(entries.len(), i as u64 + 3);
                let given: Vec<_> = order.iter().map(|&k| entries[k]).collect();
                let got = r.read_entries(&given).expect("read_entries");
                assert_eq!(got.len(), want.len(), "{name}");
                for (g, &k) in got.iter().zip(&order) {
                    same_frag(g, &want[k]);
                }
                let got = r.read_range(i).expect("read_range");
                assert_eq!(got.len(), want.len(), "{name}");
                for (g, f) in got.iter().zip(&want) {
                    same_frag(g, f);
                }
            }
            let c = r.counters();
            assert_eq!(
                (c.fragments_read, c.pieces_read, c.rows_read),
                (2 * frags.len() as u64, 2 * pieces, 2 * rows),
                "{name}"
            );
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    #[test]
    fn an_entry_bounds_its_fragment_by_the_min_and_max_over_every_piece() {
        // Piece 1 starts first and piece 0 ends last; the last row is
        // neither bound. Pieces 0 and 1 end on one (ts, source row), so the
        // higher input decides the last key.
        let rows = |ts: &[i64]| -> Vec<LogRecord> {
            ts.iter()
                .map(|&t| record(stream(1), t, "overlap", vec![]))
                .collect()
        };
        let mut recs = rows(&[50, 90]);
        recs.extend(rows(&[10, 90]));
        recs.extend(rows(&[20, 30]));
        let b = batch_of(&recs);
        let table = vec![
            Piece {
                input_ordinal: 2,
                rows: 2,
            },
            Piece {
                input_ordinal: 5,
                rows: 2,
            },
            Piece {
                input_ordinal: 9,
                rows: 2,
            },
        ];
        let hand: Frag = (stream(1), table, vec![7, 8, 1, 8, 0, 1], b);
        let key = |ts_ns, input_ordinal, source_row| FullKey {
            ts_ns,
            input_ordinal,
            source_row,
        };
        assert_eq!(bounds(&hand), (key(10, 5, 1), key(90, 5, 8)));

        let mut frags = vec![hand];
        for s in 2..40u32 {
            let shape = if s % 2 == 0 {
                Shape::Mixed
            } else {
                Shape::Lean
            };
            let plan = plan(2 + s as usize % 6, s, s as usize);
            frags.push(pieced(stream(s), &plan, shape, s % 3 == 0, u64::from(s)));
        }
        // The bounds differ from the fragment's first and last rows'
        // keys, both ways, in more than the hand-made fragment.
        let edge = |f: &Frag| {
            let (_, pieces, src, b) = f;
            let n = b.num_rows - 1;
            let row = |i: usize, input_ordinal| FullKey {
                ts_ns: b.ts_ns[i],
                input_ordinal,
                source_row: src[i],
            };
            (
                row(0, pieces[0].input_ordinal),
                row(n, pieces[pieces.len() - 1].input_ordinal),
            )
        };
        let first_differs = frags.iter().filter(|f| bounds(f).0 != edge(f).0).count();
        let last_differs = frags.iter().filter(|f| bounds(f).1 != edge(f).1).count();
        assert!(
            first_differs > 5 && last_differs > 5,
            "{first_differs} {last_differs}"
        );

        for spill in [false, true] {
            let mut cfg = config(None, 1024);
            if spill {
                cfg.directory_memory_budget_bytes = 2 * size_of::<ChunkEntry>();
            }
            let unit = unit_dir();
            let r = build_reader(&unit, cfg, one_range(0..40), &frags);
            assert_eq!(r.counters().directory_spills > 0, spill);
            let entries = r.entries(0).expect("entries");
            let want = expected_order(&frags, &(0..40));
            assert_eq!(entries.len(), want.len());
            for (e, f) in entries.iter().zip(&want) {
                entry_matches(e, f);
            }
            assert_eq!(
                (entries[0].first, entries[0].last),
                (key(10, 5, 1), key(90, 5, 8))
            );
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    #[test]
    fn malformed_piece_tables_are_refused_and_leave_the_writer_usable() {
        let unit = unit_dir();
        let mut w = writer(&unit, one_range(0..4), config(None, 1));
        let dir = w.dir().expect("dir").to_path_buf();
        let frag = pieced(stream(1), &[(2, 3), (5, 4), (9, 2)], Shape::Mixed, false, 4);
        let (s, pieces, src, b) = frag.clone();
        let table = |t: &[(u32, u32)]| -> Vec<Piece> {
            t.iter()
                .map(|&(input_ordinal, rows)| Piece {
                    input_ordinal,
                    rows,
                })
                .collect()
        };
        // Row 4, piece 1's second row, sorts before row 3.
        let mut backwards = b.clone();
        backwards.ts_ns[4] = backwards.ts_ns[3] - 1;
        // Row 4 repeats row 3's key.
        let mut repeated = b.clone();
        repeated.ts_ns[4] = repeated.ts_ns[3];
        let mut repeated_src = src.clone();
        repeated_src[4] = repeated_src[3];
        type Refusal<'a> = (
            &'a str,
            Vec<Piece>,
            &'a [u64],
            &'a ColumnarLogBatch,
            &'a str,
        );
        let cases: [Refusal; 8] = [
            ("no pieces", vec![], &src, &b, "at least one piece"),
            (
                "an empty piece",
                table(&[(2, 3), (5, 0), (7, 4), (9, 2)]),
                &src,
                &b,
                "piece 1 is empty",
            ),
            (
                "a repeated input",
                table(&[(2, 3), (2, 4), (9, 2)]),
                &src,
                &b,
                "piece 1 input 2 does not follow piece 0 input 2",
            ),
            (
                "a lower input",
                table(&[(2, 3), (9, 4), (5, 2)]),
                &src,
                &b,
                "piece 2 input 5 does not follow piece 1 input 9",
            ),
            (
                "rows short of the batch",
                table(&[(2, 3), (5, 4), (9, 1)]),
                &src,
                &b,
                "pieces hold 8 rows, the batch 9",
            ),
            (
                "rows past the batch",
                table(&[(2, 3), (5, 4), (9, 3)]),
                &src,
                &b,
                "pieces hold 10 rows, the batch 9",
            ),
            (
                "rows out of order in a piece",
                pieces.clone(),
                &src,
                &backwards,
                "row 4 of piece 1 does not sort after row 3",
            ),
            (
                "a repeated key in a piece",
                pieces.clone(),
                &repeated_src,
                &repeated,
                "row 4 of piece 1 does not sort after row 3",
            ),
        ];
        let before = w.counters();
        for (what, t, src, b, why) in cases {
            match w.push_pieces(s, &t, src, b) {
                Err(ExtentError::InvalidFragment(got)) => {
                    assert!(got.contains(why), "{what}: {got}")
                }
                other => panic!("{what}: expected InvalidFragment, got {other:?}"),
            }
            assert_eq!(w.counters(), before, "{what}: nothing written");
        }
        let files: Vec<_> = std::fs::read_dir(&dir).expect("dir").collect();
        assert!(files.is_empty(), "{files:?}");

        // The same rows out of order across a piece boundary: row 4 starts
        // piece 2, so each piece is sorted.
        let across: Frag = (
            s,
            table(&[(2, 3), (5, 1), (7, 3), (9, 2)]),
            src.clone(),
            backwards,
        );
        for f in [&frag, &across] {
            w.push_pieces(f.0, &f.1, &f.2, &f.3).expect("valid");
        }
        assert_eq!(w.counters().pieces_written, 7);
        let r = w.finish().expect("finish");
        let got = r.read_range(0).expect("read");
        let frags = [frag, across];
        let want = expected_order(&frags, &(0..4));
        assert_eq!(got.len(), 2);
        for (g, f) in got.iter().zip(&want) {
            same_frag(g, f);
        }
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// One fragment of stream 2 alone in extent 0, pieces from inputs 1, 3
    /// and 4 overlapping in time: piece 1 holds the first key, piece 2 the
    /// last. Its bodies are long runs of 'a', so a zstd writer compresses it.
    fn three_piece_reader(unit: &Path, codec: Codec) -> (ExtentReader, PathBuf, ChunkEntry) {
        let body = "a".repeat(200);
        let rows = |ts: &[i64]| -> Vec<LogRecord> {
            ts.iter()
                .map(|&t| record(stream(2), t, &body, vec![]))
                .collect()
        };
        let mut recs = rows(&[10, 20]);
        recs.extend(rows(&[5, 6, 7]));
        recs.extend(rows(&[30, 40]));
        let b = batch_of(&recs);
        let pieces = [(1, 2), (3, 3), (4, 2)].map(|(input_ordinal, rows)| Piece {
            input_ordinal,
            rows,
        });
        let mut w = codec_writer(unit, one_range(0..10), 1 << 20, codec);
        w.push_pieces(stream(2), &pieces, &[0, 1, 0, 1, 2, 0, 1], &b)
            .expect("push");
        let path = extent_path(w.dir().expect("dir"), 0);
        let r = w.finish().expect("finish");
        let entries = r.entries(0).expect("entries");
        assert_eq!(entries.len(), 1);
        let e = entries[0];
        assert_eq!((e.offset, e.lowest_input, e.highest_input), (0, 1, 4));
        let flags = std::fs::read(&path).expect("extent")[6];
        let want = match codec {
            Codec::Raw => 0,
            Codec::Lz4 => FLAG_LZ4,
            Codec::Zstd => FLAG_ZSTD,
        };
        assert_eq!(flags, want);
        (r, path, e)
    }

    /// The piece table of [`three_piece_reader`]'s payload: three pieces,
    /// input 1 of 2 rows, input 1 + 2 of 3 rows, input 3 + 1 of 2 rows.
    const THREE_PIECE_TABLE: [u8; 7] = [3, 1, 2, 2, 3, 1, 2];

    /// The run tier ending [`three_piece_reader`]'s payload: no run
    /// columns, one set (the empty set 0), then per piece one run of set 0
    /// ending at the piece's row count.
    const THREE_PIECE_RUN_TIER: [u8; 12] = [0, 1, 0, 1, 0, 2, 1, 0, 3, 1, 0, 2];

    /// Rewrite the extent holding only `e`'s frame: its payload passed
    /// through `edit`, under format byte `format`, compressed again when it
    /// was, with a crc of its own. The reader lists the rewritten frame in
    /// place of `e`; returns that entry.
    fn forge(
        r: &ExtentReader,
        path: &Path,
        e: ChunkEntry,
        format: u8,
        edit: impl FnOnce(&mut Vec<u8>),
    ) -> ChunkEntry {
        let bytes = std::fs::read(path).expect("extent");
        assert_eq!(bytes.len(), e.len as usize, "the only frame");
        let mut inflater = Inflater::default();
        let mut payload = check_frame(&bytes, e.crc, KIND_FRAGMENT, path, 0, &mut inflater)
            .expect("frame")
            .to_vec();
        edit(&mut payload);
        let flags = bytes[6];
        let mut frame = Vec::new();
        push_header(&mut frame, KIND_FRAGMENT, flags, payload.len() as u32);
        frame[4] = format;
        match flags {
            FLAG_ZSTD => frame.extend(zstd::bulk::compress(&payload, 1).expect("compress")),
            FLAG_LZ4 => frame.extend(lz4_flex::block::compress(&payload)),
            _ => frame.extend(&payload),
        }
        std::fs::write(path, &frame).expect("forge");
        let forged = ChunkEntry {
            len: frame.len() as u32,
            crc: crc32c::crc32c(&frame),
            ..e
        };
        let mut state = r.lock();
        let listed = state.directory[0]
            .entries
            .iter_mut()
            .find(|x| **x == e)
            .expect("listed");
        *listed = forged;
        forged
    }

    /// First stage: a flipped byte where a frame carries its piece table is
    /// caught by the crc. Raw, that is the table's seven bytes after the
    /// header; compressed, the header's raw length and the start of the
    /// body (the lz4 token and leading literals, or the zstd frame and
    /// block headers and the leading literals).
    #[test]
    fn a_flipped_piece_table_byte_is_caught_by_the_crc() {
        for codec in CODECS {
            let unit = unit_dir();
            let (r, path, e) = three_piece_reader(&unit, codec);
            let bytes = std::fs::read(&path).expect("extent");
            let at = match codec {
                Codec::Raw => {
                    let table = FRAME_HEADER_BYTES..FRAME_HEADER_BYTES + THREE_PIECE_TABLE.len();
                    assert_eq!(bytes[table.clone()], THREE_PIECE_TABLE);
                    table
                }
                Codec::Lz4 | Codec::Zstd => 8..FRAME_HEADER_BYTES + 16,
            };
            for i in at {
                patch(&path, i as u64, |b| b ^ 0x01);
                match r.read_entries(&[e]) {
                    Err(ExtentError::Corrupt { offset, why, .. }) => {
                        assert_eq!(offset, 0);
                        assert!(why.contains("crc32c"), "byte {i} {codec:?}: {why}");
                    }
                    other => panic!("byte {i} {codec:?}: expected Corrupt, got {other:?}"),
                }
                patch(&path, i as u64, |b| b ^ 0x01);
                r.read_entries(&[e]).expect("restored");
            }
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// Second stage: a piece table forged under a matching crc, so only the
    /// check of the decoded table against the entry can catch it.
    #[test]
    fn a_piece_table_that_disagrees_with_its_entry_is_corrupt() {
        type Edit = fn(&mut Vec<u8>);
        let cases: [(&str, Edit, &str); 5] = [
            (
                "last input 4 to 5",
                |p| p[5] += 1,
                "piece inputs 1..=5 where the directory recorded 1..=4",
            ),
            (
                "first input 1 to 0",
                |p| p[1] -= 1,
                "piece inputs 0..=3 where the directory recorded 1..=4",
            ),
            (
                "piece 1's first row moved to piece 0",
                |p| {
                    p[2] += 1;
                    p[4] -= 1;
                    let tier = p.len() - THREE_PIECE_RUN_TIER.len();
                    assert_eq!(p[tier..], THREE_PIECE_RUN_TIER);
                    p[tier + 5] += 1;
                    p[tier + 8] -= 1;
                },
                "piece 0's rows are not sorted",
            ),
            (
                "piece 1's first row moved to piece 0, runs as written",
                |p| {
                    p[2] += 1;
                    p[4] -= 1;
                },
                "piece 0's runs end at 2, the piece at 3",
            ),
            (
                "middle input 3 to 2",
                |p| {
                    p[3] -= 1;
                    p[5] += 1;
                },
                "the pieces' first or last key differs from the directory's",
            ),
        ];
        for codec in CODECS {
            // The forge itself changes nothing a reader sees.
            let unit = unit_dir();
            let (r, path, e) = three_piece_reader(&unit, codec);
            let want = r.read_entries(&[e]).expect("as written");
            let same_bytes = forge(&r, &path, e, FORMAT, |_| {});
            same(&r.read_entries(&[same_bytes]).expect("re-framed"), &want);
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");

            for (what, edit, expected) in cases {
                let unit = unit_dir();
                let (r, path, e) = three_piece_reader(&unit, codec);
                let forged = forge(&r, &path, e, FORMAT, |p| {
                    assert_eq!(p[..7], THREE_PIECE_TABLE);
                    edit(p);
                });
                match r.read_entries(&[forged]) {
                    Err(ExtentError::Corrupt { offset, why, .. }) => {
                        assert_eq!(offset, 0);
                        assert!(why.contains(expected), "{what} {codec:?}: {why}");
                    }
                    other => panic!("{what} {codec:?}: expected Corrupt, got {other:?}"),
                }
                assert!(
                    matches!(r.read_range(0), Err(ExtentError::Corrupt { .. })),
                    "{what} {codec:?}"
                );
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }
        }
    }

    /// A frame of an earlier format with its crc matching is stale, not
    /// corrupt, through every read: format 3, the payload without its run
    /// tier, and format 2, without its piece table either. So is a current
    /// frame whose format byte says 3. The format 3 payload under this
    /// build's format byte is corrupt, so the byte is what tells them apart.
    #[test]
    fn a_frame_of_an_earlier_format_is_stale() {
        assert_eq!(FORMAT, 4);
        let drop_run_tier = |p: &mut Vec<u8>| {
            let tier = p.len() - THREE_PIECE_RUN_TIER.len();
            assert_eq!(p[tier..], THREE_PIECE_RUN_TIER);
            p.truncate(tier);
        };
        for codec in CODECS {
            for format in [3u8, 2] {
                let unit = unit_dir();
                let (r, path, e) = three_piece_reader(&unit, codec);
                let old = forge(&r, &path, e, format, |p| {
                    drop_run_tier(p);
                    if format == 2 {
                        p.drain(..THREE_PIECE_TABLE.len());
                    }
                });
                let frame = std::fs::read(&path).expect("extent");
                assert_eq!(crc32c::crc32c(&frame), old.crc);
                let stale = |res: Result<usize>| match res {
                    Err(ExtentError::StaleFormat { offset, why, .. }) => {
                        assert_eq!(offset, 0);
                        assert!(why.contains(&format!("format {format}")), "{why}");
                    }
                    other => panic!("{codec:?} {format}: expected StaleFormat, got {other:?}"),
                };
                stale(r.read_entries(&[old]).map(|f| f.len()));
                stale(r.read_entries_runs(&[old]).map(|f| f.len()));
                // A range is read once, even when the read fails.
                if format == 3 {
                    stale(r.read_range_runs(0).map(|f| f.len()));
                } else {
                    stale(r.read_range(0).map(|f| f.len()));
                }
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }

            let unit = unit_dir();
            let (r, path, e) = three_piece_reader(&unit, codec);
            patch(&path, 4, |_| 3);
            match r.read_entries(&[e]) {
                Err(ExtentError::StaleFormat { why, .. }) => {
                    assert!(why.contains("format 3"), "{why}");
                }
                other => panic!("{codec:?}: expected StaleFormat, got {other:?}"),
            }
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");

            let unit = unit_dir();
            let (r, path, e) = three_piece_reader(&unit, codec);
            let unversioned = forge(&r, &path, e, FORMAT, drop_run_tier);
            match r.read_entries(&[unversioned]) {
                Err(ExtentError::Corrupt { why, .. }) => {
                    assert!(why.contains("wanted"), "{codec:?}: {why}");
                }
                other => panic!("{codec:?}: expected Corrupt, got {other:?}"),
            }
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }
    }

    /// One writer's compression context serves every frame, and each zstd
    /// body still decodes on its own as a standard zstd frame.
    #[test]
    fn every_zstd_body_is_a_standalone_zstd_frame() {
        let (ranges, frags) = generated_pieced();
        let unit = unit_dir();
        let mut w = writer(&unit, ranges.clone(), generated_config());
        for (s, pieces, src, b) in &frags {
            w.push_pieces(*s, pieces, src, b).expect("push");
        }
        let dir = w.dir().expect("dir").to_path_buf();
        let r = w.finish().expect("finish");
        let mut zstd_frames = 0;
        for (i, range) in ranges.iter().enumerate() {
            let want = expected_order(&frags, range);
            let entries = r.entries(i).expect("entries");
            for (e, (_, pieces, src, b)) in entries.iter().zip(&want) {
                let bytes = std::fs::read(extent_path(&dir, e.extent)).expect("extent");
                let frame = &bytes[e.offset as usize..(e.offset + u64::from(e.len)) as usize];
                let mut payload = Vec::new();
                encode_payload(&mut payload, pieces, src, b).expect("encode");
                encode_run_tier(&mut payload, pieces, None, &[(b.num_rows as u32, 0)])
                    .expect("run tier");
                let raw_len = u32::from_le_bytes([frame[8], frame[9], frame[10], frame[11]]);
                assert_eq!(raw_len as usize, payload.len());
                let body = &frame[FRAME_HEADER_BYTES..];
                if frame[6] == FLAG_ZSTD {
                    zstd_frames += 1;
                    assert_eq!(zstd::decode_all(body).expect("standalone"), payload);
                } else {
                    assert_eq!(body, payload);
                }
            }
        }
        assert!(zstd_frames > 20, "{zstd_frames} zstd frames");
        drop(r);
        std::fs::remove_dir_all(&unit).expect("cleanup");
    }

    /// Scratch cost of the one-pass route's two fragment shapes over
    /// 2,000,000 rows of the mixed shape: 8-row single-piece fragments, and
    /// 4,096-row fragments of 8-row pieces, each raw and zstd 1, five
    /// interleaved repetitions. Run in release:
    /// `cargo test --release -p ravel-maintain --lib
    /// rlog_scratch_extent::tests::probe -- --ignored --nocapture`.
    #[test]
    #[ignore = "measurement probe, run in release"]
    fn probe_scratch_fragment_shapes() {
        const ROWS: usize = 2_000_000;
        const PIECE: usize = 8;
        const INPUTS: usize = 512;
        const REPS: usize = 5;
        const WINDOW_ROWS: usize = 1 << 16;
        // 488 streams of 512 inputs and one of 144: exactly ROWS rows.
        let streams: Vec<(u32, usize)> = (0..489u32)
            .map(|s| (s, if s < 488 { INPUTS } else { 144 }))
            .collect();
        assert_eq!(streams.iter().map(|&(_, n)| n * PIECE).sum::<usize>(), ROWS);
        let ranges: Vec<Range<u32>> = (0..489u32)
            .step_by(64)
            .map(|s| s..(s + 64).min(489))
            .collect();
        // One stream's rows: per input an 8-row sorted run starting at a
        // time of its own, so the runs overlap.
        let stream_rows = |s: u32, inputs: usize| -> Vec<(Vec<u64>, Vec<LogRecord>)> {
            (0..inputs)
                .map(|input| {
                    let base = ((input * 7919) % 4096) as i64 * 2;
                    let src = (0..PIECE as u64).map(|r| r + input as u64 * 3).collect();
                    (src, mixed_records(stream(s), PIECE, base))
                })
                .collect()
        };
        let loadavg = || {
            std::fs::read_to_string("/proc/loadavg")
                .map(|l| l.split_whitespace().take(3).collect::<Vec<_>>().join(" "))
                .unwrap_or_else(|_| "unknown".into())
        };
        let mut results: BTreeMap<&str, Vec<[f64; 3]>> = BTreeMap::new();
        for rep in 0..REPS {
            for (arm, many, zstd) in [
                ("8-row single-piece raw", false, None),
                ("8-row single-piece zstd1", false, Some(1)),
                ("4096-row of 8-row pieces raw", true, None),
                ("4096-row of 8-row pieces zstd1", true, Some(1)),
            ] {
                let load = loadavg();
                let unit = unit_dir();
                let mut cfg = config(zstd, 1 << 20);
                cfg.extent_target_bytes = 64 << 20;
                let mut w = writer(&unit, ranges.clone(), cfg);
                let mut write_time = std::time::Duration::ZERO;
                for &(s, inputs) in &streams {
                    let runs = stream_rows(s, inputs);
                    if many {
                        let mut src = Vec::with_capacity(inputs * PIECE);
                        let mut recs = Vec::with_capacity(inputs * PIECE);
                        let mut pieces = Vec::with_capacity(inputs);
                        for (input, (s_rows, r)) in runs.into_iter().enumerate() {
                            src.extend(s_rows);
                            recs.extend(r);
                            pieces.push(Piece {
                                input_ordinal: input as u32,
                                rows: PIECE as u32,
                            });
                        }
                        let b = batch_of(&recs);
                        let t = std::time::Instant::now();
                        w.push_pieces(stream(s), &pieces, &src, &b).expect("push");
                        write_time += t.elapsed();
                    } else {
                        let batches: Vec<_> = runs
                            .into_iter()
                            .map(|(src, r)| (src, batch_of(&r)))
                            .collect();
                        let t = std::time::Instant::now();
                        for (input, (src, b)) in batches.iter().enumerate() {
                            w.push(stream(s), input as u32, src, b).expect("push");
                        }
                        write_time += t.elapsed();
                    }
                }
                let t = std::time::Instant::now();
                let r = w.finish().expect("finish");
                write_time += t.elapsed();
                let c = r.counters();
                assert_eq!(c.rows_written, ROWS as u64);
                let fragments = if many { 489 } else { ROWS / PIECE };
                assert_eq!(c.fragments_written, fragments as u64);
                assert_eq!(c.pieces_written, (ROWS / PIECE) as u64);
                let (entries, directory_bytes) = {
                    let state = r.lock();
                    let entries: usize = state.directory.iter().map(|d| d.entries.len()).sum();
                    let capacity: usize =
                        state.directory.iter().map(|d| d.entries.capacity()).sum();
                    (entries, capacity * size_of::<ChunkEntry>())
                };
                assert_eq!(entries, fragments);
                assert_eq!(c.directory_spills, 0);

                let mut read_time = std::time::Duration::ZERO;
                let mut rows_read = 0usize;
                for i in 0..ranges.len() {
                    let entries = r.entries(i).expect("entries");
                    let per_window = (WINDOW_ROWS / entries[0].rows as usize).max(1);
                    for window in entries.chunks(per_window) {
                        let t = std::time::Instant::now();
                        let got = r.read_entries(window).expect("read");
                        read_time += t.elapsed();
                        rows_read += got.iter().map(|f| f.batch.num_rows).sum::<usize>();
                    }
                }
                assert_eq!(rows_read, ROWS);
                assert_eq!(r.counters().pieces_read, (ROWS / PIECE) as u64);
                let write_ns = write_time.as_nanos() as f64 / ROWS as f64;
                let read_ns = read_time.as_nanos() as f64 / ROWS as f64;
                let bytes_row = c.bytes_written as f64 / ROWS as f64;
                let entries_per_m = entries as f64 * 1e6 / ROWS as f64;
                eprintln!(
                    "probe rep={rep} arm={arm:?} load=[{load}] write_ns_row={write_ns:.0} \
                     read_ns_row={read_ns:.0} scratch_bytes_row={bytes_row:.1} \
                     entries_per_million_rows={entries_per_m:.1} \
                     directory_bytes={directory_bytes} chunk_entry_bytes={}",
                    size_of::<ChunkEntry>()
                );
                results
                    .entry(arm)
                    .or_default()
                    .push([write_ns, read_ns, bytes_row]);
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }
        }
        for (arm, runs) in &results {
            let median = |k: usize| {
                let mut v: Vec<f64> = runs.iter().map(|r| r[k]).collect();
                v.sort_by(f64::total_cmp);
                v[v.len() / 2]
            };
            let (write_ns, read_ns, bytes_row) = (median(0), median(1), median(2));
            eprintln!(
                "probe median arm={arm:?} write_ns_row={write_ns:.0} read_ns_row={read_ns:.0} \
                 sum_ns_row={:.0} scratch_bytes_row={bytes_row:.1}",
                write_ns + read_ns
            );
            // Bands registered before the first run; a figure outside one
            // fails the probe.
            let bytes_band = match *arm {
                "8-row single-piece raw" => 50.0..140.0,
                "8-row single-piece zstd1" => 15.0..80.0,
                "4096-row of 8-row pieces raw" => 30.0..110.0,
                _ => 3.0..45.0,
            };
            assert!(
                bytes_band.contains(&bytes_row),
                "{arm}: {bytes_row:.1} B/row"
            );
            // hygiene-allow: wall-clock -- an ignored release probe whose
            // subject is real time; the ceiling is twenty times the expectation.
            assert!(
                write_ns + read_ns < 20_000.0,
                "{arm}: {write_ns:.0} + {read_ns:.0} ns/row"
            );
            assert_eq!(runs.len(), REPS);
        }
    }

    mod prop {
        use super::*;
        use proptest::prelude::*;

        fn attr_value() -> impl Strategy<Value = AttrValue> {
            let leaf = prop_oneof![
                "[a-c]{0,3}".prop_map(AttrValue::Str),
                any::<i64>().prop_map(AttrValue::I64),
                any::<u64>().prop_map(|b| AttrValue::F64(f64::from_bits(b))),
                any::<bool>().prop_map(AttrValue::Bool),
                proptest::collection::vec(any::<u8>(), 0..4).prop_map(AttrValue::Bytes),
            ];
            leaf.prop_recursive(2, 6, 3, |inner| {
                prop_oneof![
                    proptest::collection::vec(inner.clone(), 0..3).prop_map(AttrValue::List),
                    proptest::collection::vec(("[xy]", inner), 0..3).prop_map(AttrValue::Map),
                ]
            })
        }

        /// ts step, source row step, body, trace id, span id, flags, attrs.
        type Row = (
            i64,
            u64,
            String,
            Option<[u8; 16]>,
            Option<[u8; 8]>,
            u32,
            Vec<(String, AttrValue)>,
        );

        /// Stream, first input, pieces as (input delta, rows), dictionary.
        type PiecedFragment = (u32, u32, Vec<(u32, Vec<Row>)>, bool);

        fn row() -> impl Strategy<Value = Row> {
            (
                -5i64..5,
                1u64..4,
                "[ a-z]{0,6}",
                proptest::option::of(any::<[u8; 16]>()),
                proptest::option::of(any::<[u8; 8]>()),
                any::<u32>(),
                proptest::collection::vec(("[k-n]", attr_value()), 0..5),
            )
        }

        proptest! {
            #![proptest_config(ProptestConfig { cases: 96, ..ProptestConfig::default() })]

            #[test]
            fn random_batches_round_trip(
                fragments in proptest::collection::vec(
                    (0u32..6, 0u32..3, proptest::collection::vec(row(), 1..12), any::<bool>()),
                    1..10,
                ),
                zstd in any::<bool>(),
                budget in 1usize..4096,
            ) {
                let built = build(fragments);
                let ranges = vec![0..2, 2..6];
                let (out, _) = round_trip_all(
                    config(zstd.then_some(1), budget),
                    &built,
                    ranges.clone(),
                );
                for (range, got) in ranges.iter().zip(&out) {
                    let want = expected_order(&built, range);
                    prop_assert_eq!(got.len(), want.len());
                    for (g, (s, pieces, src, b)) in got.iter().zip(&want) {
                        prop_assert_eq!((g.stream, g.pieces()), (*s, &pieces[..]));
                        prop_assert_eq!(&g.source_rows, src);
                        // Bit-exact over every field, NaN residuals included.
                        prop_assert_eq!(encoded(&g.source_rows, &g.batch), encoded(src, b));
                        prop_assert_eq!(format!("{:?}", g.batch), format!("{:?}", b));
                    }
                }
            }

            /// Over generated extents (several flushes and extents, spilled
            /// directories or not, empty ranges and duplicate fragments
            /// included), read_entries over a range's entries returns
            /// read_range's fragments in entry order, in a permuted order and
            /// for a subset.
            #[test]
            fn read_entries_agrees_with_read_range(
                fragments in proptest::collection::vec(
                    (0u32..8, 0u32..3, proptest::collection::vec(row(), 1..6), any::<bool>()),
                    0..24,
                ),
                zstd in any::<bool>(),
                budget in 1usize..4096,
                spill in any::<bool>(),
                seed in any::<u64>(),
                mask in any::<u64>(),
            ) {
                let built = build(fragments);
                let ranges = vec![0..2, 2..4, 4..6, 6..8];
                let mut cfg = config(zstd.then_some(1), budget);
                cfg.extent_target_bytes = 4096;
                if spill {
                    cfg.directory_memory_budget_bytes = 4 * size_of::<ChunkEntry>();
                }
                let unit = unit_dir();
                let r = build_reader(&unit, cfg.clone(), ranges.clone(), &built);
                let twin = build_reader(&unit, cfg, ranges.clone(), &built);
                for i in 0..ranges.len() {
                    let entries = r.entries(i).expect("entries");
                    let whole = twin.read_range(i).expect("read_range");
                    prop_assert_eq!(whole.len(), entries.len());
                    same(&r.read_entries(&entries).expect("entry order"), &whole);
                    let order = permutation(entries.len(), seed ^ i as u64);
                    let given: Vec<_> = order.iter().map(|&k| entries[k]).collect();
                    let want: Vec<_> = order.iter().map(|&k| whole[k].clone()).collect();
                    same(&r.read_entries(&given).expect("permuted"), &want);
                    let pick: Vec<usize> =
                        (0..entries.len()).filter(|k| mask >> (k % 64) & 1 == 1).collect();
                    let given: Vec<_> = pick.iter().map(|&k| entries[k]).collect();
                    let want: Vec<_> = pick.iter().map(|&k| whole[k].clone()).collect();
                    same(&r.read_entries(&given).expect("subset"), &want);
                }
                drop((r, twin));
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }

            /// At the profile fixture's width of 57 attribute fields, each
            /// string, integer or bool, dense, sparse or absent, of low or
            /// high cardinality, in multi-piece fragments with and without
            /// dictionaries: every codec reads back every fragment field by
            /// field, through read_range and entry by entry.
            #[test]
            fn fixture_width_fragments_round_trip(
                columns in proptest::collection::vec(
                    (0u8..3, 0u8..3, prop_oneof![1u64..6, Just(1u64 << 40)]),
                    FIXTURE_FIELDS,
                ),
                fragments in proptest::collection::vec(
                    (
                        0u32..3,
                        proptest::collection::vec((1u32..3, 1usize..24), 1..5),
                        any::<bool>(),
                        any::<u64>(),
                    ),
                    1..6,
                ),
                codec in 0usize..3,
                budget in 1usize..65536,
                spill in any::<bool>(),
            ) {
                let built: Vec<Frag> = fragments
                    .into_iter()
                    .enumerate()
                    .map(|(s, (first, pieces, dict, seed))| {
                        fixture_fragment(s as u32, first, &pieces, dict, seed, &columns)
                    })
                    .collect();
                let codec = CODECS[codec];
                let ranges = vec![0..3, 3..6];
                let unit = unit_dir();
                let level = (codec == Codec::Zstd).then_some(1);
                let mut cfg = config(level, budget);
                if spill {
                    cfg.directory_memory_budget_bytes = 2 * size_of::<ChunkEntry>();
                }
                let mut w = writer(&unit, ranges.clone(), cfg);
                if codec == Codec::Raw {
                    w.compressor = None;
                }
                for (s, pieces, src, b) in &built {
                    w.push_pieces(*s, pieces, src, b).expect("push");
                }
                let r = w.finish().expect("finish");
                for (i, range) in ranges.iter().enumerate() {
                    let want = expected_order(&built, range);
                    let entries = r.entries(i).expect("entries");
                    prop_assert_eq!(entries.len(), want.len());
                    for (e, f) in entries.iter().zip(&want).rev() {
                        let got = r.read_entries(std::slice::from_ref(e)).expect("entry");
                        same_frag(&got[0], f);
                    }
                    let whole = r.read_range(i).expect("read_range");
                    prop_assert_eq!(whole.len(), want.len());
                    for (g, f) in whole.iter().zip(&want) {
                        same_frag(g, f);
                    }
                }
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }

            /// Multi-piece fragments: every piece starts at the same time,
            /// so pieces overlap; entries carry the bounds over every row,
            /// and read_range and read_entries return each piece's rows and
            /// input.
            #[test]
            fn multi_piece_fragments_round_trip(
                fragments in proptest::collection::vec(
                    (
                        0u32..6,
                        0u32..3,
                        proptest::collection::vec(
                            (1u32..4, proptest::collection::vec(row(), 1..6)),
                            1..6,
                        ),
                        any::<bool>(),
                    ),
                    1..8,
                ),
                zstd in any::<bool>(),
                budget in 1usize..4096,
                spill in any::<bool>(),
            ) {
                let built = build_pieced(fragments);
                let ranges = vec![0..2, 2..6];
                let mut cfg = config(zstd.then_some(1), budget);
                if spill {
                    cfg.directory_memory_budget_bytes = 2 * size_of::<ChunkEntry>();
                }
                let unit = unit_dir();
                let r = build_reader(&unit, cfg, ranges.clone(), &built);
                for (i, range) in ranges.iter().enumerate() {
                    let want = expected_order(&built, range);
                    let entries = r.entries(i).expect("entries");
                    prop_assert_eq!(entries.len(), want.len());
                    for (e, f) in entries.iter().zip(&want) {
                        let (first, last) = bounds(f);
                        let (lowest, highest) = (f.1[0], f.1[f.1.len() - 1]);
                        prop_assert_eq!(
                            (e.first, e.last, e.lowest_input, e.highest_input, e.pieces),
                            (
                                first,
                                last,
                                lowest.input_ordinal,
                                highest.input_ordinal,
                                f.1.len() as u32
                            )
                        );
                    }
                    let by_entries = r.read_entries(&entries).expect("read_entries");
                    let whole = r.read_range(i).expect("read_range");
                    for got in [&by_entries, &whole] {
                        prop_assert_eq!(got.len(), want.len());
                        for (g, (s, pieces, src, b)) in got.iter().zip(&want) {
                            prop_assert_eq!((g.stream, g.pieces()), (*s, &pieces[..]));
                            let runs: Vec<(u32, usize)> = g
                                .piece_ranges()
                                .map(|(input, rows)| (input, rows.len()))
                                .collect();
                            let expected: Vec<(u32, usize)> = pieces
                                .iter()
                                .map(|p| (p.input_ordinal, p.rows as usize))
                                .collect();
                            prop_assert_eq!(runs, expected);
                            prop_assert_eq!(&g.source_rows, src);
                            prop_assert_eq!(encoded(&g.source_rows, &g.batch), encoded(src, b));
                            prop_assert_eq!(format!("{:?}", g.batch), format!("{:?}", b));
                        }
                    }
                }
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }
        }

        /// One sorted run of records of stream `s` from generated rows, its
        /// source row ordinals appended to `ordinals`.
        fn run_of(s: u32, rows: Vec<Row>, ordinals: &mut Vec<u64>) -> Vec<LogRecord> {
            let mut ts = i64::MIN / 2;
            let mut src = 0u64;
            rows.into_iter()
                .map(|(dts, dsrc, body, trace, span, flags, attrs)| {
                    ts += dts.abs();
                    src += dsrc;
                    ordinals.push(src);
                    let mut r = record(stream(s), ts, &body, attrs);
                    r.trace_id = trace;
                    r.span_id = span;
                    r.flags = flags;
                    r.observed_ts_ns = ts.wrapping_mul(3);
                    r
                })
                .collect()
        }

        /// Fragments from generated rows: stream, input, rows, dictionaries.
        fn build(fragments: Vec<(u32, u32, Vec<Row>, bool)>) -> Vec<Frag> {
            let mut built = Vec::new();
            for (s, input, rows, dict) in fragments {
                let mut ordinals = Vec::new();
                let recs = run_of(s, rows, &mut ordinals);
                let mut b = batch_of(&recs);
                if dict {
                    b = b.with_dictionaries();
                }
                let pieces = one(input, &b);
                built.push((stream(s), pieces, ordinals, b));
            }
            built
        }

        /// The profile fixture's attribute field count.
        const FIXTURE_FIELDS: usize = 57;

        /// A fragment of stream `s` whose pieces are `(input delta, rows)`,
        /// the first from input `first`. Column `c` of `columns` is (kind:
        /// string, integer or bool; presence: every row, one row in eight
        /// or none; cardinality).
        fn fixture_fragment(
            s: u32,
            first: u32,
            pieces: &[(u32, usize)],
            dict: bool,
            seed: u64,
            columns: &[(u8, u8, u64)],
        ) -> Frag {
            let mut input = first;
            let mut table = Vec::new();
            let mut recs = Vec::new();
            let mut ordinals = Vec::new();
            for (k, &(delta, rows)) in pieces.iter().enumerate() {
                if k > 0 {
                    input += delta;
                }
                table.push(Piece {
                    input_ordinal: input,
                    rows: rows as u32,
                });
                for i in 0..rows {
                    let row = recs.len() as u64;
                    let attrs = columns
                        .iter()
                        .enumerate()
                        .filter(|&(c, &(_, presence, _))| match presence {
                            0 => true,
                            1 => seed.wrapping_add(row + c as u64).is_multiple_of(8),
                            _ => false,
                        })
                        .map(|(c, &(kind, _, cardinality))| {
                            let v = seed.wrapping_add(row * 31 + c as u64) % cardinality;
                            let value = match kind {
                                0 => AttrValue::Str(format!("v{v}")),
                                1 => AttrValue::I64(v as i64 - 2),
                                _ => AttrValue::Bool(v.is_multiple_of(2)),
                            };
                            (format!("attr.{c:02}"), value)
                        })
                        .collect();
                    let ts = 1_000 + (seed % 5) as i64 + 3 * i as i64;
                    recs.push(record(stream(s), ts, "fixture row", attrs));
                    ordinals.push(i as u64);
                }
            }
            let mut b = batch_of(&recs);
            if dict {
                b = b.with_dictionaries();
            }
            (stream(s), table, ordinals, b)
        }

        /// Multi-piece fragments from generated pieces: stream, first input,
        /// per piece the input delta (ignored for the first) and rows,
        /// dictionaries.
        fn build_pieced(fragments: Vec<PiecedFragment>) -> Vec<Frag> {
            let mut built = Vec::new();
            for (s, first_input, pieces, dict) in fragments {
                let mut input = first_input;
                let mut ordinals = Vec::new();
                let mut recs = Vec::new();
                let mut table = Vec::new();
                for (k, (delta, rows)) in pieces.into_iter().enumerate() {
                    if k > 0 {
                        input += delta;
                    }
                    table.push(Piece {
                        input_ordinal: input,
                        rows: rows.len() as u32,
                    });
                    recs.extend(run_of(s, rows, &mut ordinals));
                }
                let mut b = batch_of(&recs);
                if dict {
                    b = b.with_dictionaries();
                }
                built.push((stream(s), table, ordinals, b));
            }
            built
        }
    }

    /// The run tier through scratch: a run batch pushed with
    /// `push_run_pieces` reads back with its runs clipped to each piece.
    mod runs {
        use super::*;
        use proptest::prelude::*;

        /// A run column's table: `values` as the cells of a one-column
        /// batch, so a nested `List` or `Map` keeps its original as a cell
        /// does.
        fn table(values: &[AttrValue]) -> DynCells {
            let recs: Vec<_> = values
                .iter()
                .enumerate()
                .map(|(i, v)| record(stream(0), i as i64, "", vec![("t".into(), v.clone())]))
                .collect();
            let mut b = batch_of(&recs);
            assert_eq!(b.dyn_columns.len(), 1, "one column of one type");
            let c = b.dyn_columns.pop().expect("column");
            assert_eq!(c.cells.len(), values.len(), "every value a cell");
            c.cells
        }

        /// The batch's runs as (rows, set).
        fn runs_of(b: &RunLogBatch) -> Vec<(Range<usize>, u32)> {
            (0..b.num_runs()).map(|k| b.run(k).expect("run")).collect()
        }

        /// `b`'s runs clipped to each piece, in the batch's rows.
        fn clipped(b: &RunLogBatch, pieces: &[Piece]) -> Vec<(Range<usize>, u32)> {
            let mut out = Vec::new();
            let mut start = 0;
            for p in pieces {
                let end = start + p.rows as usize;
                for (rows, set) in runs_of(b) {
                    let (lo, hi) = (rows.start.max(start), rows.end.min(end));
                    if lo < hi {
                        out.push((lo..hi, set));
                    }
                }
                start = end;
            }
            out
        }

        /// `b` with its runs replaced by `runs`.
        fn with_runs(b: &RunLogBatch, runs: &[(Range<usize>, u32)]) -> RunLogBatch {
            let mut pairs = Vec::new();
            let mut ends = Vec::new();
            for s in 0..b.num_sets() {
                pairs.extend_from_slice(b.set(s));
                ends.push(pairs.len() as u32);
            }
            RunLogBatch::new(
                b.cells().clone(),
                b.run_columns().to_vec(),
                pairs,
                ends,
                runs.iter().map(|r| r.1).collect(),
                runs.iter().map(|r| r.0.end as u32).collect(),
            )
            .expect("the same batch with other runs")
        }

        /// `b` as the payload of a fragment of `pieces`: every byte of both
        /// tiers, `f64` bit patterns and nested originals included.
        fn payload(pieces: &[Piece], src: &[u64], b: &RunLogBatch) -> Vec<u8> {
            let mut out = Vec::new();
            encode_payload(&mut out, pieces, src, b.cells()).expect("cells");
            let list: Vec<(u32, u32)> = runs_of(b)
                .into_iter()
                .map(|(rows, set)| (rows.end as u32, set))
                .collect();
            encode_run_tier(&mut out, pieces, Some(b), &list).expect("runs");
            out
        }

        /// The run columns as (name, type, cells), `f64` cells by bit
        /// pattern, nested originals included, without the payload encoder.
        fn tables(b: &RunLogBatch) -> Vec<(String, u8, String)> {
            b.run_columns()
                .iter()
                .map(|c| {
                    let cells = match c.values() {
                        DynCells::F64(v) => {
                            format!("{:x?}", v.iter().map(|x| x.to_bits()).collect::<Vec<_>>())
                        }
                        other => format!("{other:?}"),
                    };
                    (c.name().to_string(), c.field_type().to_u8(), cells)
                })
                .collect()
        }

        fn whole(rows: usize) -> [Piece; 1] {
            [Piece {
                input_ordinal: 0,
                rows: rows as u32,
            }]
        }

        /// Push `b` as one fragment of `pieces` under every codec and read it
        /// back through every read. The run-form reads give `b` with its
        /// runs clipped to the pieces, byte for byte, and each piece's slice
        /// equals `b`'s; the columnar read gives `b.to_columnar()`.
        fn round_trip(
            s: StreamKey,
            pieces: &[Piece],
            src: &[u64],
            b: &RunLogBatch,
        ) -> std::result::Result<(), TestCaseError> {
            let want_runs = clipped(b, pieces);
            let want = payload(pieces, src, &with_runs(b, &want_runs));
            let expanded = b.to_columnar().expect("expand");
            for codec in CODECS {
                let unit = unit_dir();
                let mut w =
                    codec_writer(&unit, one_range(s.ordinal..s.ordinal + 1), 1 << 20, codec);
                w.push_run_pieces(s, pieces, src, b).expect("push");
                let r = w.finish().expect("finish");
                let entries = r.entries(0).expect("entries");
                let by_entry = r.read_entries_runs(&entries).expect("read_entries_runs");
                let columnar = r.read_entries(&entries).expect("read_entries");
                let by_range = r.read_range_runs(0).expect("read_range_runs");
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
                prop_assert_eq!((by_entry.len(), by_range.len(), columnar.len()), (1, 1, 1));
                for g in [&by_entry[0], &by_range[0]] {
                    prop_assert_eq!(g.stream, s);
                    prop_assert_eq!(g.pieces(), pieces);
                    prop_assert_eq!(&g.source_rows[..], src);
                    prop_assert_eq!(runs_of(&g.batch), want_runs.clone());
                    prop_assert_eq!(tables(&g.batch), tables(b));
                    prop_assert_eq!(payload(pieces, src, &g.batch), want.clone(), "{:?}", codec);
                    for k in 0..pieces.len() {
                        let rows = g.piece_rows(k).expect("piece");
                        let at = &src[rows.clone()];
                        let got = g.batch.slice(rows.clone()).expect("slice read");
                        let exp = b.slice(rows.clone()).expect("slice pushed");
                        prop_assert_eq!(runs_of(&got), runs_of(&exp));
                        prop_assert_eq!(
                            payload(&whole(rows.len()), at, &got),
                            payload(&whole(rows.len()), at, &exp)
                        );
                    }
                }
                let got = &columnar[0].batch;
                prop_assert_eq!(encoded(src, got), encoded(src, &expanded));
                prop_assert_eq!(format!("{got:?}"), format!("{expanded:?}"));
            }
            Ok(())
        }

        /// Stream 2's fragment of pieces from inputs 1, 3 and 4 (2, 3 and 2
        /// rows). Run columns `host` (Str, with an empty string), `n` (F64:
        /// -0.0 and a NaN payload) and `nest` (Bytes: a List and a Map
        /// original); a cell column `c` on rows 0 and 6. Run 0 (rows 0..4,
        /// set 1: `a`, the NaN, the List) spans the piece 0/1 bound, run 1
        /// (rows 4..7, set 2: the empty string, -0.0, the Map) the piece 1/2
        /// bound.
        fn spanning() -> (StreamKey, Vec<Piece>, Vec<u64>, RunLogBatch) {
            let s = stream(2);
            let mut recs = Vec::new();
            for (i, ts) in [10, 20, 5, 6, 7, 30, 40].into_iter().enumerate() {
                let attrs = if i == 0 || i == 6 {
                    vec![("c".to_string(), AttrValue::Str(format!("cell{i}")))]
                } else {
                    vec![]
                };
                recs.push(record(s, ts, "row", attrs));
            }
            let cells = batch_of(&recs);
            let nan = f64::from_bits(0x7ff8_0000_dead_beef);
            let columns = vec![
                RunColumn::new(
                    "host".into(),
                    table(&["a", "b", ""].map(|v| AttrValue::Str(v.into()))),
                ),
                RunColumn::new(
                    "n".into(),
                    table(&[AttrValue::F64(-0.0), AttrValue::F64(nan)]),
                ),
                RunColumn::new(
                    "nest".into(),
                    table(&[
                        AttrValue::List(vec![AttrValue::I64(1), AttrValue::Str(String::new())]),
                        AttrValue::Map(vec![("k".into(), AttrValue::F64(-0.0))]),
                    ]),
                ),
            ];
            let b = RunLogBatch::new(
                cells,
                columns,
                vec![(0, 0), (1, 1), (2, 0), (0, 2), (1, 0), (2, 1)],
                vec![0, 3, 6],
                vec![1, 2],
                vec![4, 7],
            )
            .expect("valid");
            let pieces = [(1, 2), (3, 3), (4, 2)]
                .map(|(input_ordinal, rows)| Piece {
                    input_ordinal,
                    rows,
                })
                .to_vec();
            (s, pieces, vec![0, 1, 0, 1, 2, 0, 1], b)
        }

        /// Runs spanning piece bounds read back split at each bound, with
        /// ends relative to their piece in the payload; the values (an
        /// empty string, -0.0, a NaN payload, nested originals) survive.
        #[test]
        fn a_run_spanning_a_piece_bound_reads_back_clipped_to_each_piece() {
            let (s, pieces, src, b) = spanning();
            round_trip(s, &pieces, &src, &b).expect("round trip");

            // Per piece: run count, then (set, end in the piece) per run.
            let tail = [1, 1, 2, 2, 1, 2, 2, 3, 1, 2, 2];
            let bytes = payload(&pieces, &src, &b);
            assert_eq!(bytes[bytes.len() - tail.len()..], tail);

            let unit = unit_dir();
            let mut w = codec_writer(&unit, one_range(0..10), 1 << 20, Codec::Raw);
            w.push_run_pieces(s, &pieces, &src, &b).expect("push");
            let r = w.finish().expect("finish");
            let got = r.read_range_runs(0).expect("read");
            let runs = runs_of(&got[0].batch);
            assert_eq!(runs, vec![(0..2, 1), (2..4, 1), (4..5, 2), (5..7, 2)]);
            let expanded = got[0].batch.to_columnar().expect("expand");
            let n = expanded
                .dyn_columns
                .iter()
                .find(|c| c.name == "n")
                .expect("n");
            let DynCells::F64(v) = &n.cells else {
                panic!("n is F64");
            };
            let bits: Vec<u64> = v.iter().map(|x| x.to_bits()).collect();
            assert_eq!(
                bits,
                [vec![0x7ff8_0000_dead_beef; 4], vec![(-0.0f64).to_bits(); 3]].concat()
            );
            let nest = expanded
                .dyn_columns
                .iter()
                .find(|c| c.name == "nest")
                .expect("nest");
            let DynCells::Bytes(cells) = &nest.cells else {
                panic!("nest is Bytes");
            };
            assert_eq!(
                cells
                    .nested
                    .iter()
                    .map(|(slot, _)| *slot)
                    .collect::<Vec<_>>(),
                (0..7).collect::<Vec<u32>>()
            );
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }

        /// `RunLogBatch::new` or `RunLogBatch::new_trusted`.
        type BuildRunBatch =
            fn(
                ColumnarLogBatch,
                Vec<RunColumn>,
                Vec<(u32, u32)>,
                Vec<u32>,
                Vec<u32>,
                Vec<u32>,
            )
                -> std::result::Result<RunLogBatch, ravel_logseg::run_batch::RunBatchError>;

        /// Two rows of stream 2 with a cell column `c` (`cellvalue` on row
        /// 0) and a run column `host` (`hostvalue`) listed by set 1, one run
        /// over both rows; built with `build`, so the content may be forged.
        fn markers(cell: &[u8], host: &[u8], build: BuildRunBatch) -> RunLogBatch {
            let s = stream(2);
            let c = vec![("c".to_string(), AttrValue::Str("cellvalue".into()))];
            let mut cells = batch_of(&[record(s, 10, "row", c), record(s, 20, "row", vec![])]);
            let mut values = VarBytes::new();
            values.push(cell);
            cells.dyn_columns[0].cells = DynCells::Str(values);
            let mut table = VarBytes::new();
            table.push(host);
            let columns = vec![RunColumn::new("host".into(), DynCells::Str(table))];
            build(cells, columns, vec![(0, 0)], vec![0, 1], vec![1], vec![2]).expect("structure")
        }

        const ONE_PIECE: [Piece; 1] = [Piece {
            input_ordinal: 1,
            rows: 2,
        }];

        /// A read back checks structure, not content: a frame forged under a
        /// valid crc whose cell-tier `Str` cell and run table entry are not
        /// UTF-8 reads back through the run-form and the columnar read, with
        /// the bytes as forged.
        #[test]
        fn a_read_back_checks_structure_not_content() {
            let b = markers(b"cellvalue", b"hostvalue", RunLogBatch::new);
            let unit = unit_dir();
            let mut w = codec_writer(&unit, one_range(0..10), 1 << 20, Codec::Lz4);
            w.push_run_pieces(stream(2), &ONE_PIECE, &[0, 1], &b)
                .expect("push");
            let path = extent_path(w.dir().expect("dir"), 0);
            let r = w.finish().expect("finish");
            let e = r.entries(0).expect("entries")[0];
            let e = forge(&r, &path, e, FORMAT, |p| {
                for marker in [&b"cellvalue"[..], b"hostvalue"] {
                    let at = p
                        .windows(marker.len())
                        .position(|w| w == marker)
                        .expect("marker in the payload");
                    p[at] = 0xFF;
                }
            });

            let runs = r.read_entries_runs(&[e]).expect("content is not checked");
            let got = &runs[0].batch;
            assert!(got.validate().is_err(), "the forged content reads back");
            assert_eq!(
                got.run_columns()[0].values().bytes_at(0),
                Some(&b"\xffostvalue"[..])
            );
            let columnar = r.read_entries(&[e]).expect("content is not checked");
            let cells = |name: &str| {
                let c = columnar[0]
                    .batch
                    .dyn_columns
                    .iter()
                    .find(|c| c.name == name)
                    .expect("column");
                (0..c.cells.len())
                    .map(|i| c.cells.bytes_at(i).expect("Str").to_vec())
                    .collect::<Vec<_>>()
            };
            assert_eq!(cells("c"), vec![b"\xffellvalue".to_vec()]);
            assert_eq!(cells("host"), vec![b"\xffostvalue".to_vec(); 2]);
            drop(r);
            std::fs::remove_dir_all(&unit).expect("cleanup");
        }

        /// The write validates what the read back does not: a run batch
        /// built by `new_trusted` whose run table entry, or cell-tier cell,
        /// is not UTF-8 is refused by `push_run_pieces` with nothing written.
        #[test]
        fn a_run_push_validates_both_tiers() {
            for (cell, host) in [
                (&b"cellvalue"[..], &b"\xffostvalue"[..]),
                (b"\xffellvalue", b"hostvalue"),
            ] {
                let b = markers(cell, host, RunLogBatch::new_trusted);
                let unit = unit_dir();
                let mut w = codec_writer(&unit, one_range(0..10), 1 << 20, Codec::Lz4);
                let refused = w.push_run_pieces(stream(2), &ONE_PIECE, &[0, 1], &b);
                assert!(
                    matches!(refused, Err(ExtentError::InvalidFragment(_))),
                    "{refused:?}"
                );
                assert_eq!(w.counters().fragments_written, 0);
                let ok = markers(b"cellvalue", b"hostvalue", RunLogBatch::new_trusted);
                w.push_run_pieces(stream(2), &ONE_PIECE, &[0, 1], &ok)
                    .expect("the writer is still usable");
                drop(w);
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }
        }

        /// `push_pieces(b)` writes the bytes `push_run_pieces(from_cells(b))`
        /// writes, and the run-form read of it is one run of set 0 per piece.
        #[test]
        fn a_columnar_push_is_the_run_push_of_from_cells() {
            let (ranges, frags) = generated_pieced();
            let mut files = Vec::new();
            for run_form in [false, true] {
                let unit = unit_dir();
                let mut w = writer(&unit, ranges.clone(), generated_config());
                w.compressor = None;
                for (s, pieces, src, b) in &frags {
                    if run_form {
                        let rb = RunLogBatch::from_cells(b.clone()).expect("from_cells");
                        w.push_run_pieces(*s, pieces, src, &rb).expect("push runs");
                    } else {
                        w.push_pieces(*s, pieces, src, b).expect("push");
                    }
                }
                let dir = w.dir().expect("dir").to_path_buf();
                let r = w.finish().expect("finish");
                let mut bytes = Vec::new();
                for id in 0.. {
                    match std::fs::read(extent_path(&dir, id)) {
                        Ok(b) => bytes.push(b),
                        Err(_) => break,
                    }
                }
                assert!(!bytes.is_empty());
                files.push(bytes);
                for i in 0..ranges.len() {
                    for f in r.read_range_runs(i).expect("read") {
                        assert_eq!(f.batch.run_columns().len(), 0);
                        let starts: Vec<_> = (0..f.pieces().len())
                            .map(|k| (f.piece_rows(k).expect("piece"), 0))
                            .collect();
                        assert_eq!(runs_of(&f.batch), starts);
                    }
                }
                drop(r);
                std::fs::remove_dir_all(&unit).expect("cleanup");
            }
            assert_eq!(files[0], files[1]);
        }

        fn f64_value() -> impl Strategy<Value = f64> {
            prop_oneof![
                any::<u64>().prop_map(f64::from_bits),
                Just(-0.0),
                Just(0.0),
                Just(f64::from_bits(0x7ff8_0000_0000_0001)),
                Just(f64::from_bits(0xfff4_0000_dead_beef)),
            ]
        }

        fn leaf() -> impl Strategy<Value = AttrValue> {
            prop_oneof![
                "[xy]{0,2}".prop_map(AttrValue::Str),
                any::<i64>().prop_map(AttrValue::I64),
                f64_value().prop_map(AttrValue::F64),
                any::<bool>().prop_map(AttrValue::Bool),
                proptest::collection::vec(any::<u8>(), 0..3).prop_map(AttrValue::Bytes),
            ]
        }

        fn nested() -> impl Strategy<Value = AttrValue> {
            let inner = leaf().prop_recursive(2, 6, 3, |inner| {
                prop_oneof![
                    proptest::collection::vec(inner.clone(), 0..3).prop_map(AttrValue::List),
                    proptest::collection::vec(("[xy]", inner), 0..3).prop_map(AttrValue::Map),
                ]
            });
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..3).prop_map(AttrValue::List),
                proptest::collection::vec(("[xy]", inner), 0..3).prop_map(AttrValue::Map),
            ]
        }

        fn attr_value() -> impl Strategy<Value = AttrValue> {
            prop_oneof![3 => leaf(), 1 => nested()]
        }

        /// A run column's table values, all of one cell type.
        fn table_values() -> impl Strategy<Value = Vec<AttrValue>> {
            use proptest::collection::vec;
            prop_oneof![
                vec("[xy]{0,2}".prop_map(AttrValue::Str), 1..4),
                vec(any::<i64>().prop_map(AttrValue::I64), 1..4),
                vec(f64_value().prop_map(AttrValue::F64), 1..4),
                vec(any::<bool>().prop_map(AttrValue::Bool), 1..4),
                vec(
                    prop_oneof![vec(any::<u8>(), 0..3).prop_map(AttrValue::Bytes), nested(),],
                    1..4
                ),
            ]
        }

        /// Pieces as (input delta, rows of cell attributes).
        type GenPieces = Vec<(u32, Vec<Vec<(String, AttrValue)>>)>;

        /// A run batch over generated pieces: cell attributes and run
        /// columns share the names `a` to `c`, so one name can be run-form
        /// on some rows and cell-form on others, or both under two types.
        /// A run whose set lists a column the cell tier has on one of its
        /// rows takes set 0 instead.
        fn build(
            gen_pieces: GenPieces,
            columns: Vec<(String, Vec<AttrValue>)>,
            sets: Vec<Vec<Option<u8>>>,
            runs: Vec<(usize, u8)>,
            dict: bool,
        ) -> (StreamKey, Vec<Piece>, Vec<u64>, RunLogBatch) {
            let s = stream(3);
            let mut pieces = Vec::new();
            let mut recs = Vec::new();
            let mut src = Vec::new();
            let mut input = 0;
            for (delta, rows) in gen_pieces {
                input += delta;
                pieces.push(Piece {
                    input_ordinal: input,
                    rows: rows.len() as u32,
                });
                for (i, attrs) in rows.into_iter().enumerate() {
                    recs.push(record(s, 100 + i as i64, "", attrs));
                    src.push(i as u64);
                }
            }
            let mut cells = batch_of(&recs);
            if dict {
                cells = cells.with_dictionaries();
            }
            let n = cells.num_rows;

            let mut run_columns: Vec<RunColumn> = columns
                .into_iter()
                .map(|(name, values)| RunColumn::new(name, table(&values)))
                .collect();
            run_columns.sort_by(|x, y| {
                (x.name(), x.field_type().to_u8()).cmp(&(y.name(), y.field_type().to_u8()))
            });
            run_columns.dedup_by(|x, y| x.name() == y.name() && x.field_type() == y.field_type());

            let mut set_list: Vec<Vec<(u32, u32)>> = vec![Vec::new()];
            for set in sets {
                set_list.push(
                    set.iter()
                        .zip(&run_columns)
                        .enumerate()
                        .filter_map(|(c, (entry, col))| {
                            entry.map(|e| (c as u32, u32::from(e) % col.values().len() as u32))
                        })
                        .collect(),
                );
            }
            let present = |pair: &(u32, u32), rows: Range<usize>| {
                let col = &run_columns[pair.0 as usize];
                cells.dyn_columns.iter().any(|c| {
                    c.name == col.name()
                        && c.field_type == col.field_type()
                        && rows.clone().any(|r| c.validity.get(r))
                })
            };
            let mut run_sets = Vec::new();
            let mut run_ends = Vec::new();
            let mut at = 0;
            for (len, set) in runs {
                if at >= n {
                    break;
                }
                let end = (at + len).min(n);
                let mut set = usize::from(set) % set_list.len();
                if set_list[set].iter().any(|p| present(p, at..end)) {
                    set = 0;
                }
                run_sets.push(set as u32);
                run_ends.push(end as u32);
                at = end;
            }
            if at < n {
                run_sets.push(0);
                run_ends.push(n as u32);
            }
            let mut pairs = Vec::new();
            let mut ends = Vec::new();
            for set in &set_list {
                pairs.extend_from_slice(set);
                ends.push(pairs.len() as u32);
            }
            let b = RunLogBatch::new(cells, run_columns, pairs, ends, run_sets, run_ends)
                .expect("generated run batch");
            (s, pieces, src, b)
        }

        proptest! {
            #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

            /// Generated run batches over one to three pieces (every cell
            /// type, -0.0, NaN payloads, nested originals, empty strings,
            /// non-canonical runs and tables) round-trip through push and
            /// every read.
            #[test]
            fn run_batches_round_trip_through_push_and_read(
                gen_pieces in proptest::collection::vec(
                    (
                        1u32..3,
                        proptest::collection::vec(
                            proptest::collection::vec(("[a-c]", attr_value()), 0..3),
                            1..6,
                        ),
                    ),
                    1..4,
                ),
                columns in proptest::collection::vec(("[a-c]", table_values()), 0..4),
                sets in proptest::collection::vec(
                    proptest::collection::vec(any::<Option<u8>>(), 0..5),
                    0..4,
                ),
                runs in proptest::collection::vec((1usize..6, any::<u8>()), 1..12),
                dict in any::<bool>(),
            ) {
                let (s, pieces, src, b) = build(gen_pieces, columns, sets, runs, dict);
                round_trip(s, &pieces, &src, &b)?;
            }
        }
    }
}
