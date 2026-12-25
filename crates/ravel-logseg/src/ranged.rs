//! Ranged RLOG reader: read the footer and section directory from
//! a suffix probe, then serve one stream's records from only the blocks that
//! stream occupies, fetched by range.
//!
//! [`crate::reader::RlogReader`] holds the whole object in memory and scans it.
//! [`RlogRangeReader`] instead keeps only the decoded whole-read directories
//! (STREAM_DIR, FIELD_DIR, SKIP_IDX) that the caller fetched by range, plus the
//! absolute offset of the BLOCKS section. It never holds BLOCKS or BLOOM bytes.
//! To decode a stream the caller asks for its [`StreamBlockSpan`] (the absolute
//! byte range covering exactly the blocks that stream can appear in), fetches
//! that one range, and hands the bytes back to [`RlogRangeReader::decode_stream`].
//! Peak resident raw bytes are then the directories plus one stream's blocks,
//! not the whole object -- the RLOG analogue of RSEG's `open_from_suffix` +
//! ranged page fetch, and what lets the compactor bound its raw footprint to
//! one part plus one stream.
//!
//! The format is unchanged: this reader parses exactly the bytes
//! docs/log-segment-format.md already defines. Record decode reuses the same
//! [`crate::reader::rebuild_record`] the whole-object reader uses, so a record
//! decoded through a selective fetch is byte-for-byte the record a whole-object
//! scan would produce (the differential proptests in `ravel-maintain` gate this).

use std::ops::Range;

use ravel_types::logstream::LogStreamId;

use crate::block::DecodedBlock;
use crate::columnar_batch::ColumnarLogBatch;
use crate::error::LogSegError;
use crate::field_dir::FieldDir;
use crate::footer::{LogFooter, kind};
use crate::gather::{BlockPlan, GatheredRuns};
use crate::page_dir::PageDir;
use crate::reader::{
    DictCache, MAX_BLOCKS, MAX_FIELDS, MAX_STREAMS, column_plans, decode_v4_block, i64_at,
    located_block_pages, rebuild_record,
};
use crate::record::{COL_STREAM_REF, COL_TS, LogRecord};
use crate::run_batch::RunLogBatch;
use crate::run_batch_builder::SetCap;
use crate::skip_index::SkipIndex;
use crate::stream_dir::StreamDir;

/// The absolute byte range covering every block one stream can appear in, and
/// the candidate block indices inside it. The caller fetches exactly
/// `[start, end)` with a ranged GET and passes the bytes to
/// [`RlogRangeReader::decode_stream`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamBlockSpan {
    stream_ref: u32,
    start: u64,
    end: u64,
    /// Candidate level-0 block indices, ascending, all within `[start, end)`.
    blocks: Vec<usize>,
}

impl StreamBlockSpan {
    /// Absolute start offset of the range to fetch.
    pub fn start(&self) -> u64 {
        self.start
    }

    /// Absolute end offset (exclusive) of the range to fetch.
    pub fn end(&self) -> u64 {
        self.end
    }

    /// Number of bytes to fetch (`end - start`).
    pub fn byte_len(&self) -> u64 {
        self.end - self.start
    }

    /// Number of candidate blocks in the span.
    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }
}

/// The absolute byte range of exactly one candidate block for a stream, for the
/// block-at-a-time streaming decode a memory-bounded merge needs.
///
/// [`StreamBlockSpan`] names the whole run of blocks a stream occupies in one
/// GET; a caller that decodes that whole run at once holds decoded records
/// proportional to the stream's size in that input. A k-way streaming merge
/// instead fetches one block at a time via [`RlogRangeReader::stream_blocks`]
/// (ascending; ts-order for the stream when the footer carries no sort
/// descriptor, `(bucket, key columns, ts)` order under one), decodes it with
/// [`RlogRangeReader::decode_block`], drains it, and only then fetches the next,
/// so at most one block's raw bytes and one decoded block are resident per
/// input regardless of how many blocks the stream spans.
///
/// A block is not a contiguous byte range: its pages live in its row group's
/// column chunks (ADR-0699 decision 1). A loc therefore names the whole row
/// group -- one contiguous range, because a merge reads every column -- and
/// covers every candidate block inside it, so the raw bytes a memory-bounded
/// merge holds are one row group rather than one block. That is the read-side
/// mirror of the writer's stated one-row-group working set;
/// `group_target_blocks` bounds both. The *decoded* residency stays one block:
/// the caller decodes the group's blocks one at a time out of those raw bytes
/// with [`RlogRangeReader::decode_block_in_group`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamBlockLoc {
    /// The stream's dense ref in this object (the decode filter for the block).
    stream_ref: u32,
    /// The level-0 block indices this loc covers: its row group's candidate
    /// blocks.
    blocks: Vec<usize>,
    /// Absolute start offset of the row group.
    start: u64,
    /// Absolute end offset (exclusive).
    end: u64,
}

impl StreamBlockLoc {
    /// Absolute start offset of the block to fetch.
    pub fn start(&self) -> u64 {
        self.start
    }

    /// Absolute end offset (exclusive) of the block to fetch.
    pub fn end(&self) -> u64 {
        self.end
    }

    /// Number of bytes to fetch (`end - start`).
    pub fn byte_len(&self) -> u64 {
        self.end - self.start
    }

    /// The first level-0 block index this loc covers.
    pub fn block_index(&self) -> usize {
        self.blocks.first().copied().unwrap_or(0)
    }

    /// Every level-0 block index this loc covers: its row group's candidate
    /// blocks.
    pub fn block_indices(&self) -> &[usize] {
        &self.blocks
    }
}

/// A ranged RLOG reader over one object's directories. Built from the three
/// whole-read sections (fetched by range and decoded via
/// [`crate::decode_section`]); serves per-stream block spans and decode without
/// ever holding the BLOCKS/BLOOM bytes.
#[derive(Clone, Debug)]
pub struct RlogRangeReader {
    stream_dir: StreamDir,
    field_dir: FieldDir,
    skip: SkipIndex,
    blocks_offset: u64,
    /// The object's decoded PAGE_DIR (ADR-0699 decision 2), through which every
    /// block's pages are located, exactly as in [`crate::RlogReader`].
    page_dir: PageDir,
}

impl RlogRangeReader {
    /// Build from a decoded [`LogFooter`] and the *decompressed* bytes of the
    /// STREAM_DIR, FIELD_DIR, SKIP_IDX, and PAGE_DIR sections. The caller
    /// obtains those by fetching each section's `[offset, offset + len)` by
    /// range and running the stored bytes through [`crate::decode_section`].
    /// FIELD_DIR is decoded (and validated) even though a compaction merge
    /// rebuilds it, so a corrupt input fails loud here rather than mid-merge.
    ///
    /// PAGE_DIR is mandatory (ADR-0699 decision 2): without the directory a
    /// block's pages cannot be located at all, so an object whose footer omits
    /// it, or a caller that omits its bytes, is refused rather than read under
    /// a guessed layout.
    pub fn from_sections_with_page_dir(
        footer: &LogFooter,
        stream_dir_raw: &[u8],
        field_dir_raw: &[u8],
        skip_idx_raw: &[u8],
        page_dir_raw: Option<&[u8]>,
    ) -> Result<Self, LogSegError> {
        let stream_dir = StreamDir::decode(stream_dir_raw, MAX_STREAMS)?;
        let field_dir = FieldDir::decode(field_dir_raw, MAX_FIELDS)?;
        let skip = SkipIndex::decode(skip_idx_raw, MAX_BLOCKS)?;
        let blocks = footer
            .section(kind::BLOCKS)
            .ok_or_else(|| LogSegError::Corrupted("missing BLOCKS section".into()))?;
        if footer.section(kind::PAGE_DIR).is_none() {
            return Err(LogSegError::Corrupted("missing PAGE_DIR section".into()));
        }
        let page_dir = {
            let raw = page_dir_raw.ok_or_else(|| {
                LogSegError::Corrupted("object opened without its PAGE_DIR section".into())
            })?;
            PageDir::decode_validated(raw, blocks.len, skip.l0.len(), &field_dir)?
        };
        Ok(RlogRangeReader {
            stream_dir,
            field_dir,
            skip,
            blocks_offset: blocks.offset,
            page_dir,
        })
    }

    /// The absolute byte extent of the run of blocks `blocks` occupies.
    ///
    /// A block's pages are spread across its row group's column chunks, so the
    /// union is taken over the whole row groups the blocks fall in: fetching
    /// that range brings every page of every block in it, which is what a
    /// merge (an all-columns read) wants anyway.
    fn extent_of(&self, blocks: &[usize]) -> Result<(u64, u64), LogSegError> {
        let mut start = u64::MAX;
        let mut end = 0u64;
        for &b in blocks {
            let (rel_start, rel_len) = {
                let index = u32::try_from(b)
                    .map_err(|_| LogSegError::Corrupted("block index range".into()))?;
                let (group, _) = self
                    .page_dir
                    .locate_block(index)
                    .ok_or_else(|| LogSegError::Corrupted("block not in page_dir".into()))?;
                group_extent(group)?
            };
            let abs = self
                .blocks_offset
                .checked_add(rel_start)
                .ok_or_else(|| LogSegError::Corrupted("block offset overflow".into()))?;
            let abs_end = abs
                .checked_add(rel_len)
                .ok_or_else(|| LogSegError::Corrupted("block range overflow".into()))?;
            start = start.min(abs);
            end = end.max(abs_end);
        }
        Ok((start, end))
    }

    /// Decodes one block out of a fetched byte range whose first byte sits at
    /// absolute offset `base`.
    fn decode_one_block(
        &self,
        block: usize,
        base: u64,
        bytes: &[u8],
        plans: &[crate::block::ColumnPlan],
        dicts: &mut DictCache,
    ) -> Result<DecodedBlock, LogSegError> {
        let entry = self
            .skip
            .l0
            .get(block)
            .ok_or_else(|| LogSegError::Corrupted("skip block index out of range".into()))?;
        let index =
            u32::try_from(block).map_err(|_| LogSegError::Corrupted("block index range".into()))?;
        let (pages, dict_pages) =
            located_block_pages(&self.page_dir, self.blocks_offset, index, dicts)?;
        decode_v4_block(
            bytes,
            base,
            entry.record_count as usize,
            entry.block_crc32c,
            &pages,
            &dict_pages,
            dicts,
            plans,
            None,
        )
    }

    /// The object's STREAM_DIR, for the compaction merge's global stream remap.
    pub fn stream_dir(&self) -> &StreamDir {
        &self.stream_dir
    }

    /// The absolute byte range and candidate blocks covering `stream_id`, or
    /// `None` if the object does not carry the stream. A stream's records are
    /// stored in a contiguous run of blocks (`stream_ref` is the primary sort
    /// key with or without a sort descriptor), so the span is that run plus at
    /// most the boundary blocks it shares with its neighbours; fetching it
    /// stays proportional to the one stream, never the whole object.
    pub fn stream_block_span(
        &self,
        stream_id: &LogStreamId,
    ) -> Result<Option<StreamBlockSpan>, LogSegError> {
        let Some(stream_ref) = self.stream_dir.stream_ref(stream_id) else {
            return Ok(None);
        };
        let blocks = self
            .skip
            .candidate_blocks(i64::MIN, i64::MAX, Some(&[stream_ref]), &[]);
        if blocks.is_empty() {
            return Ok(None);
        }
        let (start, end) = self.extent_of(&blocks)?;
        Ok(Some(StreamBlockSpan {
            stream_ref,
            start,
            end,
            blocks,
        }))
    }

    /// Decode every record of `span`'s stream from the fetched span bytes.
    /// `span_bytes` MUST be exactly the object's `[span.start, span.end)` range.
    /// Each candidate block is crc-verified and decoded, and only rows whose
    /// `stream_ref` matches the span's stream are rebuilt (a boundary block can
    /// hold rows of the neighbouring stream too). Records come back in stored
    /// order across the span's blocks: `(stream_ref, ts)` when the footer
    /// carries no sort descriptor, `(stream_ref, bucket, key columns, ts)`
    /// under one.
    pub fn decode_stream(
        &self,
        span: &StreamBlockSpan,
        span_bytes: &[u8],
    ) -> Result<Vec<LogRecord>, LogSegError> {
        if span_bytes.len() as u64 != span.byte_len() {
            return Err(LogSegError::Corrupted(
                "span bytes length != span range".into(),
            ));
        }
        let plans = column_plans(&self.field_dir);
        let mut out = Vec::new();
        let mut dicts = DictCache::default();
        for &b in &span.blocks {
            let decoded = self.decode_one_block(b, span.start, span_bytes, &plans, &mut dicts)?;
            self.push_stream_rows(&decoded, span.stream_ref, &mut out)?;
        }
        Ok(out)
    }

    /// The candidate blocks covering `stream_id`, each as its own absolute byte
    /// range, in ascending block order, or `None` if the object does not carry
    /// the stream.
    ///
    /// This is the block-granular counterpart to [`Self::stream_block_span`]:
    /// where that returns one fused range for a whole-run fetch, this returns
    /// each block separately so a memory-bounded merge can fetch and decode one
    /// block at a time, holding at most one block per input.
    /// When the footer carries no sort descriptor a stream's records are
    /// stored in `(stream_ref, ts)` order, so the ascending block order is
    /// ts-ascending for the stream and decoding the blocks in this order
    /// yields the stream's records already sorted by `ts`. Under a sort
    /// descriptor the stream is still one contiguous run, but its records
    /// are in `(bucket, key columns, ts)` order, so a merge that needs
    /// ts-ascending input must sort or re-key them (ADR-2135 decision 2).
    pub fn stream_blocks(
        &self,
        stream_id: &LogStreamId,
    ) -> Result<Option<Vec<StreamBlockLoc>>, LogSegError> {
        let Some(stream_ref) = self.stream_dir.stream_ref(stream_id) else {
            return Ok(None);
        };
        let blocks = self
            .skip
            .candidate_blocks(i64::MIN, i64::MAX, Some(&[stream_ref]), &[]);
        if blocks.is_empty() {
            return Ok(None);
        }
        // One loc per row group, since a block's pages are spread across its
        // group's column chunks and a merge reads every column (ADR-0699
        // decision 1).
        let runs: Vec<Vec<usize>> = {
            let mut runs: Vec<Vec<usize>> = Vec::new();
            let mut current: Option<u32> = None;
            for b in blocks {
                let index = u32::try_from(b)
                    .map_err(|_| LogSegError::Corrupted("block index range".into()))?;
                let (group, _) = self
                    .page_dir
                    .locate_block(index)
                    .ok_or_else(|| LogSegError::Corrupted("block not in page_dir".into()))?;
                if current == Some(group.first_block) {
                    if let Some(run) = runs.last_mut() {
                        run.push(b);
                    }
                } else {
                    current = Some(group.first_block);
                    runs.push(vec![b]);
                }
            }
            runs
        };
        let mut locs = Vec::with_capacity(runs.len());
        for run in runs {
            let (start, end) = self.extent_of(&run)?;
            locs.push(StreamBlockLoc {
                stream_ref,
                blocks: run,
                start,
                end,
            });
        }
        Ok(Some(locs))
    }

    /// The `(min_ts, max_ts)` envelope of one stream's candidate blocks, or
    /// `None` if the object does not carry the stream. Computed from the
    /// resident SKIP_IDX alone: no BLOCKS byte is read and no I/O is issued, so
    /// a merge can ask this of every input before it opens any cursor.
    ///
    /// Soundness, which is what makes this usable as an admission bound: the
    /// returned `min_ts` is a LOWER bound on the first timestamp any cursor for
    /// this stream can yield from this object, and `max_ts` an UPPER bound on
    /// the last. An over-wide envelope is sound (it admits an input the merge
    /// then finds nothing useful in); a too-narrow one is not (it would let the
    /// merge skip an input that still holds a record inside the window, and
    /// silently drop it). Two things keep it wide rather than narrow. The
    /// candidate set comes from
    /// [`SkipIndex::candidate_blocks`](crate::skip_index::SkipIndex::candidate_blocks),
    /// which excludes a block only when its bounds prove no row of the stream
    /// is in it, so no block holding one of the stream's records is left out.
    /// And a level-0 entry's `[min_ts, max_ts]` covers every record in the
    /// block, including rows of the neighbouring streams a boundary block also
    /// holds, so the envelope of the stream's blocks contains every timestamp
    /// the stream carries and generally a little more.
    ///
    /// This reads the same ts bounds the reader already holds, so it stays
    /// correct across a stream whose blocks have disjoint ts ranges and one
    /// whose blocks overlap: the envelope is a min/max fold, not an assumption
    /// that the blocks are ordered or disjoint.
    pub fn stream_ts_bounds(&self, stream_id: &LogStreamId) -> Option<(i64, i64)> {
        let stream_ref = self.stream_dir.stream_ref(stream_id)?;
        let blocks = self
            .skip
            .candidate_blocks(i64::MIN, i64::MAX, Some(&[stream_ref]), &[]);
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut any = false;
        for &b in &blocks {
            // A candidate index always addresses an l0 entry (it was produced
            // by walking l0); a missing one contributes no bound rather than
            // narrowing the envelope.
            if let Some(entry) = self.skip.l0.get(b) {
                min_ts = min_ts.min(entry.min_ts);
                max_ts = max_ts.max(entry.max_ts);
                any = true;
            }
        }
        if any { Some((min_ts, max_ts)) } else { None }
    }

    /// Decode exactly one block's records for its stream, given that one block's
    /// bytes (the object's `[loc.start, loc.end)` range). Only rows whose
    /// `stream_ref` matches `loc`'s stream are rebuilt (a boundary block can
    /// hold rows of a neighbouring stream too), returned in stored (ts) order.
    ///
    /// This is the per-block seam [`Self::decode_stream`] is built on, exposed
    /// so a streaming merge holds one decoded block per input rather than a
    /// whole stream's worth. It reuses the same
    /// [`crate::reader::rebuild_record`] path, so a record decoded one block at
    /// a time is byte-for-byte the record a whole-span or whole-object decode
    /// would produce.
    ///
    /// A loc names a whole row group, so this returns every candidate block of
    /// that group at once. A caller that wants the decoded residency of one
    /// block rather than one group decodes the group's blocks individually with
    /// [`Self::decode_block_in_group`].
    pub fn decode_block(
        &self,
        loc: &StreamBlockLoc,
        block_bytes: &[u8],
    ) -> Result<Vec<LogRecord>, LogSegError> {
        let plans = self.check_loc_bytes(loc, block_bytes)?;
        let mut out = Vec::new();
        let mut dicts = DictCache::default();
        for &b in &loc.blocks {
            let decoded = self.decode_one_block(b, loc.start, block_bytes, &plans, &mut dicts)?;
            self.push_stream_rows(&decoded, loc.stream_ref, &mut out)?;
        }
        Ok(out)
    }

    /// Decode exactly one of `loc`'s blocks out of `loc`'s fetched bytes.
    ///
    /// `block` is a level-0 block index and must be one of
    /// [`StreamBlockLoc::block_indices`]; `group_bytes` must be the object's
    /// `[loc.start, loc.end)` range, the same buffer [`Self::decode_block`]
    /// takes. A loc holds a whole row group, and this is what lets a caller
    /// keep the group's raw bytes resident (they are the smallest contiguous
    /// range that holds any one of its blocks) while decoding one block at a
    /// time and releasing each before the next: the decoded residency is then
    /// one block, not one group.
    ///
    /// Rows are filtered and rebuilt exactly as [`Self::decode_block`] does, so
    /// decoding a loc's blocks one at a time and concatenating the results in
    /// `block_indices` order yields byte-for-byte what [`Self::decode_block`]
    /// returns for the whole loc.
    pub fn decode_block_in_group(
        &self,
        loc: &StreamBlockLoc,
        block: usize,
        group_bytes: &[u8],
    ) -> Result<Vec<LogRecord>, LogSegError> {
        let plans = self.check_loc_bytes(loc, group_bytes)?;
        if !loc.blocks.contains(&block) {
            return Err(LogSegError::Corrupted(
                "block index is not in this loc".into(),
            ));
        }
        let decoded = self.decode_one_block(
            block,
            loc.start,
            group_bytes,
            &plans,
            &mut DictCache::default(),
        )?;
        let mut out = Vec::new();
        self.push_stream_rows(&decoded, loc.stream_ref, &mut out)?;
        Ok(out)
    }

    /// Decode exactly one of `loc`'s blocks out of `loc`'s fetched bytes and
    /// keep it in columnar form, as a view that materializes the stream's rows
    /// one [`LogRecord`] at a time.
    ///
    /// Arguments and validation are exactly [`Self::decode_block_in_group`]'s:
    /// `block` must be one of [`StreamBlockLoc::block_indices`] and
    /// `group_bytes` must be the object's `[loc.start, loc.end)` range. The
    /// difference is only what comes back. `decode_block_in_group` returns the
    /// block's rows already rebuilt into a `Vec<LogRecord>`, so its caller holds
    /// every record of the block at once; this returns the decoded columnar
    /// block itself, and the caller pulls records out of it one at a time (see
    /// [`StreamBlockRows`]). Draining the view yields byte-for-byte the same
    /// records, in the same order, that `decode_block_in_group` returns for the
    /// same arguments: both rebuild through
    /// [`crate::reader::rebuild_record`], over the same rows in ascending row
    /// order.
    pub fn block_rows_in_group<'r>(
        &'r self,
        loc: &StreamBlockLoc,
        block: usize,
        group_bytes: &[u8],
    ) -> Result<StreamBlockRows<'r>, LogSegError> {
        let plans = self.check_loc_bytes(loc, group_bytes)?;
        if !loc.blocks.contains(&block) {
            return Err(LogSegError::Corrupted(
                "block index is not in this loc".into(),
            ));
        }
        let decoded = self.decode_one_block(
            block,
            loc.start,
            group_bytes,
            &plans,
            &mut DictCache::default(),
        )?;
        StreamBlockRows::new(self, decoded, loc.stream_ref)
    }

    /// Decode `block` out of a fetched row group once and keep it in columnar
    /// form, as one view over every row whose `stream_ref` satisfies `wanted`,
    /// in ascending row order. [`StreamBlockRows::peek_stream_ref`] names the
    /// next row's stream, so a merge over many streams of one group decodes
    /// each block once instead of once per stream and still materializes one
    /// [`LogRecord`] at a time.
    ///
    /// `group_bytes` must be the object's `[loc.start, loc.end)` range, and
    /// `block` must lie in that row group; `loc` may be any stream's loc over
    /// the group. The rows of one stream come back in the order, and as the
    /// records, that draining [`Self::block_rows_in_group`] for that stream's
    /// loc yields. A block whose `stream_ref` column descends is refused as
    /// corrupt: rows are stored `stream_ref`-major, and a caller splitting the
    /// view by stream relies on it.
    ///
    /// The view's row vectors are allocated at exactly the wanted row count,
    /// so its [`StreamBlockRows::heap_estimate`] is the decoded block plus 16
    /// bytes per wanted row.
    pub fn block_rows_for_refs<'r>(
        &'r self,
        loc: &StreamBlockLoc,
        block: usize,
        group_bytes: &[u8],
        wanted: impl Fn(u32) -> bool,
    ) -> Result<StreamBlockRows<'r>, LogSegError> {
        let plans = self.check_loc_bytes(loc, group_bytes)?;
        if self.extent_of(&[block])? != (loc.start, loc.end) {
            return Err(LogSegError::Corrupted(
                "block is not in this loc's row group".into(),
            ));
        }
        let decoded = self.decode_one_block(
            block,
            loc.start,
            group_bytes,
            &plans,
            &mut DictCache::default(),
        )?;
        let stream_ref_at = |row: usize| -> Result<u32, LogSegError> {
            u32::try_from(i64_at(&decoded, COL_STREAM_REF, row)?)
                .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))
        };
        // Count first so the row vectors are allocated once at their exact
        // size: the caller charges the view's heap before it holds it.
        let mut previous = 0u32;
        let mut kept = 0usize;
        for row in 0..decoded.record_count() {
            let sref = stream_ref_at(row)?;
            if sref < previous {
                return Err(LogSegError::Corrupted(
                    "block stream_ref column descends".into(),
                ));
            }
            previous = sref;
            kept += usize::from(wanted(sref));
        }
        let mut rows = Vec::with_capacity(kept);
        let mut row_ts = Vec::with_capacity(kept);
        let mut row_refs = Vec::with_capacity(kept);
        for row in 0..decoded.record_count() {
            let sref = stream_ref_at(row)?;
            if !wanted(sref) {
                continue;
            }
            rows.push(
                u32::try_from(row).map_err(|_| LogSegError::Corrupted("block row index".into()))?,
            );
            row_ts.push(i64_at(&decoded, COL_TS, row)?);
            row_refs.push(sref);
        }
        Ok(StreamBlockRows {
            reader: self,
            block: decoded,
            rows,
            row_ts,
            refs: RowRefs::PerRow(row_refs),
            pos: 0,
        })
    }

    /// Check that `bytes` is exactly `loc`'s fetched range and return the column
    /// plans a decode of it needs.
    fn check_loc_bytes(
        &self,
        loc: &StreamBlockLoc,
        bytes: &[u8],
    ) -> Result<Vec<crate::block::ColumnPlan>, LogSegError> {
        if bytes.len() as u64 != loc.byte_len() {
            return Err(LogSegError::Corrupted(
                "block bytes length != block range".into(),
            ));
        }
        Ok(column_plans(&self.field_dir))
    }

    /// Appends the rows of `decoded` that belong to `stream_ref`, rebuilt into
    /// records, in stored order.
    fn push_stream_rows(
        &self,
        decoded: &DecodedBlock,
        stream_ref: u32,
        out: &mut Vec<LogRecord>,
    ) -> Result<(), LogSegError> {
        for row in 0..decoded.record_count() {
            let sref = u32::try_from(i64_at(decoded, COL_STREAM_REF, row)?)
                .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
            if sref == stream_ref {
                out.push(rebuild_record(
                    &self.stream_dir,
                    &self.field_dir,
                    decoded,
                    row,
                )?);
            }
        }
        Ok(())
    }
}

/// One decoded block, held in its compact columnar form, materializing one
/// stream's rows into [`LogRecord`]s one at a time.
///
/// This is what lets a k-way compaction merge hold a block without holding the
/// block's records. [`RlogRangeReader::decode_block_in_group`] returns a
/// `Vec<LogRecord>`, in which every record re-owns its own copy of every
/// attribute key and every stream blob; the columnar block those records were
/// built from stores each key once per column, so the row form is much larger
/// than the decode intermediate it comes from, and a cursor per merge input
/// pays that multiple. This view keeps the intermediate and rebuilds one row on
/// demand, so the row-form residency is one record per cursor rather than one
/// block.
///
/// Rows come back in stored order (`(stream_ref, ts)` when the footer carries
/// no sort descriptor, so ts-ascending within one stream; `(stream_ref,
/// bucket, key columns, ts)` under one), rebuilt through the same
/// [`crate::reader::rebuild_record`] the eager path uses, over the same rows in
/// the same order. Draining this view therefore yields exactly the records
/// [`RlogRangeReader::decode_block_in_group`] returns for the same block.
///
/// The [`Iterator`] item is a `Result`: rebuilding a record reads stored bytes
/// (a body's utf-8, a canonical attribute blob), so a corrupt block surfaces
/// the same typed [`LogSegError`] the eager path returns for that row instead
/// of panicking. The block's `ts` and `stream_ref` columns are the exception --
/// they are validated when the view is built, so [`Self::peek_ts`] needs no
/// error path (a merge peeks far more often than it pops).
pub struct StreamBlockRows<'r> {
    /// The object's directories, for the rebuild. Borrowed rather than owned:
    /// STREAM_DIR and FIELD_DIR are per-object, one per merge input, and a
    /// cursor holding a block is already scoped to the reader it decoded the
    /// block from ([`crate::RlogRangeReader`] is not cheap to clone -- cloning
    /// it per block would reintroduce, per block, the duplication this type
    /// exists to remove).
    reader: &'r RlogRangeReader,
    /// The decoded block, OWNED: the point of the type is that the caller can
    /// drop the row group's raw bytes as soon as this exists and still pull
    /// rows out for as long as it wants.
    block: DecodedBlock,
    /// The rows of `block` that belong to this view's stream, ascending. A
    /// boundary block also holds the neighbouring streams' rows, so this is the
    /// same `stream_ref`-equality filter the eager path applies, resolved once
    /// when the view is built instead of once per `next`.
    rows: Vec<u32>,
    /// Each retained row's `ts_ns`, parallel to `rows`. Kept, not re-read:
    /// [`Self::peek_ts`] is the merge's per-comparison key and must cost a
    /// slice index and nothing else, and `new` already reads every retained
    /// row's timestamp to validate the column, so keeping the value removes a
    /// per-peek column resolution.
    row_ts: Vec<i64>,
    /// Which stream each retained row belongs to.
    refs: RowRefs,
    /// Index into `rows` of the next row to yield.
    pos: usize,
}

/// The stream of each row a [`StreamBlockRows`] retains: one stream for a view
/// built for a stream, or a per-row vector, parallel to `rows`, for a view
/// built by [`RlogRangeReader::block_rows_for_refs`] over several.
enum RowRefs {
    One(u32),
    PerRow(Vec<u32>),
}

impl<'r> StreamBlockRows<'r> {
    /// Resolve `decoded`'s rows for `stream_ref` and take ownership of the
    /// block.
    ///
    /// The `stream_ref` and `ts` columns are read for every row here. That is
    /// the same read the eager path does per row, so a block whose `stream_ref`
    /// column is malformed fails with the same typed error, and it additionally
    /// makes a broken `ts` column fail when the view is built rather than
    /// mid-merge. It is why [`Self::peek_ts`] is infallible. One consequence to
    /// know when comparing the two paths byte for byte: for a block that is
    /// corrupt in more than one way at once, the two paths can name a different
    /// column first in the `Corrupted` message, because this validates the
    /// whole `ts` column before any record is rebuilt while the eager path
    /// rebuilds each row as it reaches it. The error variant, and the fact that
    /// no wrong record is ever produced, are the same either way.
    fn new(
        reader: &'r RlogRangeReader,
        decoded: DecodedBlock,
        stream_ref: u32,
    ) -> Result<Self, LogSegError> {
        let mut rows = Vec::new();
        let mut row_ts = Vec::new();
        for row in 0..decoded.record_count() {
            let sref = u32::try_from(i64_at(&decoded, COL_STREAM_REF, row)?)
                .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
            if sref != stream_ref {
                continue;
            }
            // Checked AND kept: `peek_ts` reads this vec by index, so the
            // validation read here is also the last time the column is
            // resolved.
            let ts = i64_at(&decoded, COL_TS, row)?;
            rows.push(
                u32::try_from(row).map_err(|_| LogSegError::Corrupted("block row index".into()))?,
            );
            row_ts.push(ts);
        }
        Ok(StreamBlockRows {
            reader,
            block: decoded,
            rows,
            row_ts,
            refs: RowRefs::One(stream_ref),
            pos: 0,
        })
    }

    /// The next row's `stream_ref`, or `None` once the view is exhausted.
    pub fn peek_stream_ref(&self) -> Option<u32> {
        if self.is_exhausted() {
            return None;
        }
        match &self.refs {
            RowRefs::One(stream_ref) => Some(*stream_ref),
            RowRefs::PerRow(refs) => refs.get(self.pos).copied(),
        }
    }

    /// The next row's `ts_ns`, read straight out of the decoded timestamp
    /// column, without rebuilding the record. This is the merge's comparison
    /// key, so it must cost a slice index and nothing else.
    ///
    /// `None` means the view is exhausted, and only that: every row this view
    /// will yield was checked to carry a timestamp when the view was built.
    /// Peeking does not advance -- the next [`Iterator::next`] yields the record
    /// whose `ts_ns` this returned.
    pub fn peek_ts(&self) -> Option<i64> {
        self.row_ts.get(self.pos).copied()
    }

    /// Rows of this view's stream not yet yielded.
    pub fn remaining(&self) -> usize {
        self.rows.len().saturating_sub(self.pos)
    }

    /// Whether the view has no rows left to yield.
    pub fn is_exhausted(&self) -> bool {
        self.remaining() == 0
    }

    /// The heap bytes this view holds resident, for a merge charging a memory
    /// pool per open cursor.
    ///
    /// Counts exactly two things: the decoded columnar buffers
    /// ([`crate::block::DecodedBlock::decoded_heap_bytes`] -- every column
    /// vector's allocation at capacity, plus each present string or
    /// fixed-width cell's own buffer, with a dictionary column's distinct
    /// values counted once rather than once per row), and this view's own
    /// row-index, timestamp and (for a several-stream view) stream-ref
    /// vectors at capacity.
    ///
    /// It does NOT count the stored (still compressed) block or row-group bytes
    /// the block was decoded from: those are the caller's buffer, charged
    /// separately and droppable as soon as the view exists. It does NOT count
    /// the row-form estimate of the records the view can still yield: a
    /// materialized [`LogRecord`] is the caller's, and the whole point of the
    /// type is that only one is alive at a time. Nor does it count `self`'s own
    /// stack size or the borrowed reader's directories, which are per object,
    /// not per block.
    pub fn heap_estimate(&self) -> u64 {
        let columnar = self.block.decoded_heap_bytes() as u64;
        let row_index = (self.rows.capacity() * std::mem::size_of::<u32>()) as u64;
        let ts_index = (self.row_ts.capacity() * std::mem::size_of::<i64>()) as u64;
        let ref_index = match &self.refs {
            RowRefs::One(_) => 0,
            RowRefs::PerRow(refs) => (refs.capacity() * std::mem::size_of::<u32>()) as u64,
        };
        columnar
            .saturating_add(row_index)
            .saturating_add(ts_index)
            .saturating_add(ref_index)
    }

    /// Every row of the view, consumed or not. The view's row `i` is the row
    /// [`Self::block_rows`]`[i]` of the block; [`Self::gather`],
    /// [`Self::gatherer`] and [`Self::stream_runs`] index rows this way and
    /// ignore how far the [`Iterator`] has advanced.
    pub fn row_count(&self) -> usize {
        self.rows.len()
    }

    /// The block row index of each of the view's rows, ascending. A row the
    /// view's stream filter left out has no entry.
    pub fn block_rows(&self) -> &[u32] {
        &self.rows
    }

    /// The object-local stream ref of the view's row `i` (the space of
    /// [`Self::peek_stream_ref`]), or `None` past [`Self::row_count`].
    pub fn row_stream_ref(&self, i: usize) -> Option<u32> {
        if i >= self.rows.len() {
            return None;
        }
        match &self.refs {
            RowRefs::One(stream_ref) => Some(*stream_ref),
            RowRefs::PerRow(refs) => refs.get(i).copied(),
        }
    }

    /// The view's maximal runs of consecutive rows of one stream, in row
    /// order, as `(stream ref, range of view rows)`. The runs cover every
    /// row of the view exactly once.
    pub fn stream_runs(&self) -> StreamRuns<'_> {
        StreamRuns {
            refs: &self.refs,
            len: self.rows.len(),
            pos: 0,
        }
    }

    /// A gatherer over this view's block: the per-block part of a gather,
    /// built once, for any number of [`RangedGatherer::gather`] calls (one
    /// per stream run, say).
    pub fn gatherer(&self) -> RangedGatherer<'_> {
        RangedGatherer {
            rows: &self.rows,
            plan: BlockPlan::new(&self.reader.stream_dir, &self.reader.field_dir, &self.block),
        }
    }

    /// The view's rows `range` as a [`ColumnarLogBatch`], with no
    /// [`LogRecord`] built; see [`RangedGatherer::gather`]. Builds the
    /// per-block part on every call: a caller gathering several ranges of
    /// one block holds a [`Self::gatherer`] instead.
    pub fn gather(&self, range: Range<usize>) -> Result<GatheredRows, LogSegError> {
        self.gatherer().gather(range)
    }
}

/// The iterator [`StreamBlockRows::stream_runs`] returns.
pub struct StreamRuns<'v> {
    refs: &'v RowRefs,
    len: usize,
    pos: usize,
}

impl Iterator for StreamRuns<'_> {
    type Item = (u32, Range<usize>);

    fn next(&mut self) -> Option<Self::Item> {
        let start = self.pos;
        if start >= self.len {
            return None;
        }
        match self.refs {
            RowRefs::One(stream_ref) => {
                self.pos = self.len;
                Some((*stream_ref, start..self.len))
            }
            RowRefs::PerRow(refs) => {
                let stream_ref = *refs.get(start)?;
                let run = refs[start..self.len]
                    .iter()
                    .take_while(|&&r| r == stream_ref)
                    .count();
                self.pos = start + run;
                Some((stream_ref, start..self.pos))
            }
        }
    }
}

/// The per-block part of a gather over one [`StreamBlockRows`]: the block's
/// resolved columns and the object's FIELD_DIR index, built once by
/// [`StreamBlockRows::gatherer`] and reused by every [`Self::gather`].
pub struct RangedGatherer<'v> {
    rows: &'v [u32],
    plan: BlockPlan<'v>,
}

impl RangedGatherer<'_> {
    /// The view's rows `range` (indexes into
    /// [`StreamBlockRows::block_rows`]) as a [`ColumnarLogBatch`], in the
    /// view's order, with no [`LogRecord`] built.
    ///
    /// The batch equals [`ColumnarLogBatch::from_records`] over the records
    /// the view yields for those rows through `rebuild_record`, except that a
    /// dynamic `Str` or `Bytes` column the block holds in dictionary form
    /// carries a [`crate::StrColumnDict`] in `dyn_col_dicts`, narrowed to the
    /// entries the rows reference, as [`crate::RowBlock::gather`] does. A row
    /// the view's stream filter left out is never gathered.
    ///
    /// Refused with [`LogSegError::LimitExceeded`] for a range past
    /// [`StreamBlockRows::row_count`].
    pub fn gather(&self, range: Range<usize>) -> Result<GatheredRows, LogSegError> {
        let rows = self.view_rows(&range)?;
        let gathered = self.plan.gather(rows)?;
        Ok(GatheredRows {
            batch: gathered.batch,
            block_rows: rows.to_vec(),
            batch_stream_refs: gathered.stream_refs,
            overflow_rows: gathered.overflow_rows,
        })
    }

    /// The view's rows `range` as a [`RunLogBatch`] whose
    /// [`RunLogBatch::to_columnar`] equals the batch [`Self::gather`] returns
    /// for `range`, apart from the dictionary shape; the other fields equal
    /// [`Self::gather`]'s.
    ///
    /// Each maximal run of consecutive rows of one stream is one run of the
    /// batch. On a run of at least [`RunGatherConfig::min_run_rows`] rows, a
    /// column of the object's FIELD_DIR whose value is present and the same
    /// on every row of the run (a dictionary key, an `i64`, an `f64` bit
    /// pattern, a `bool`) is carried once in the run's constant set instead
    /// of per row, if [`RunGatherConfig::admit`] admits the column for the
    /// call (see [`RunAdmit`]). A plain string page stays cell-form, as does a column
    /// whose `(name, type)` an earlier FIELD_DIR column of the block also
    /// holds, and every `attrs_raw` attribute. A run whose set would be a
    /// distinct set past [`SetCap::sets_for`] the range's rows keeps
    /// all its cells cell-form. Each run column value is copied once per
    /// decoded value within the call.
    ///
    /// The batch gets the structural checks of [`RunLogBatch::new_trusted`]
    /// and no second pass over its content, which is checked as it is
    /// gathered: a `Str` cell or run value that is not UTF-8 is left absent, a
    /// dictionary cell is copied from the entry its id names, and a list or
    /// map from `attrs_raw` is stored with the canonical bytes of the original
    /// it keeps ([`RunLogBatch::new_trusted`] says where each check is). A
    /// `body` or `severity_text` that is not UTF-8 refuses the call with
    /// [`LogSegError::Corrupted`]; [`RunLogBatch::validate`] does not read
    /// those two.
    ///
    /// Refused with [`LogSegError::LimitExceeded`] for a range past
    /// [`StreamBlockRows::row_count`].
    pub fn gather_runs(
        &self,
        range: Range<usize>,
        config: &RunGatherConfig,
    ) -> Result<GatheredRunRows, LogSegError> {
        let rows = self.view_rows(&range)?;
        Ok(run_rows(rows, self.plan.gather_runs(rows, config)?))
    }

    /// [`Self::gather_runs`] by the general row loop whatever the block
    /// holds, the oracle the tests compare it against. Test-only.
    #[doc(hidden)]
    pub fn gather_runs_general(
        &self,
        range: Range<usize>,
        config: &RunGatherConfig,
    ) -> Result<GatheredRunRows, LogSegError> {
        let rows = self.view_rows(&range)?;
        Ok(run_rows(rows, self.plan.gather_runs_general(rows, config)?))
    }

    /// The run gathers this gatherer has made, by the row loop each took.
    /// Test-only.
    #[doc(hidden)]
    pub fn run_gather_paths(&self) -> RunGatherPaths {
        self.plan.run_paths()
    }

    fn view_rows(&self, range: &Range<usize>) -> Result<&[u32], LogSegError> {
        self.rows.get(range.clone()).ok_or_else(|| {
            LogSegError::LimitExceeded(format!(
                "gather range {range:?} past {} view rows",
                self.rows.len()
            ))
        })
    }
}

fn run_rows(rows: &[u32], gathered: GatheredRuns) -> GatheredRunRows {
    GatheredRunRows {
        batch: gathered.batch,
        block_rows: rows.to_vec(),
        batch_stream_refs: gathered.stream_refs,
        overflow_rows: gathered.overflow_rows,
    }
}

/// Run gathers over one block by the row loop they took
/// ([`RangedGatherer::run_gather_paths`]).
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunGatherPaths {
    /// Each run walked only the entries that can give it a cell.
    pub listed: u64,
    /// Every row walked every entry.
    pub general: u64,
}

/// Which columns [`RangedGatherer::gather_runs`] lets join a qualifying
/// stream run's constant set (a run of at least
/// [`RunGatherConfig::min_run_rows`] rows).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RunAdmit {
    /// A column joins a qualifying run's set whenever it is present and
    /// equal on every row of that run, decided run by run. A per-row column
    /// that happens to be constant over one short run joins that run's set
    /// and not the set of a run of the same stream it varies over, so the
    /// two runs' set contents differ.
    EveryRun,
    /// A column may join sets within one call only if it is consistent over
    /// every qualifying run of the call: on each such run it is present and
    /// equal on every row, or absent on every row. A column mixed in any
    /// qualifying run (two values, or present on some rows only) stays
    /// cell-form on every row of the call; the admitted columns then join
    /// each qualifying run's set where they are present.
    ///
    /// A call over a single long run of one stream admits as
    /// [`RunAdmit::EveryRun`] does, since that run alone decides. A column
    /// constant on some streams' runs and absent on every row of the others
    /// is admitted, and the runs it is absent on do not list it. A
    /// stream-constant column that changes value once inside a qualifying
    /// run is excluded for that call only, which costs only that call's
    /// saving on the column. Expansion is unchanged under either rule.
    #[default]
    ConsistentColumns,
}

/// How [`RangedGatherer::gather_runs`] admits run-form columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunGatherConfig {
    /// The fewest rows a stream run needs for its constant columns to join
    /// its set; shorter runs stay cell-form and do not take part in the
    /// [`RunAdmit::ConsistentColumns`] decision. 0 acts as 1.
    pub min_run_rows: usize,
    /// The bound on distinct non-empty constant sets in the batch: a range
    /// of `rows` rows holds at most [`SetCap::sets_for`] of `rows`, the
    /// rule [`crate::RunBatchBuilder`] applies.
    pub set_cap: SetCap,
    /// Which columns may join a set.
    pub admit: RunAdmit,
}

impl Default for RunGatherConfig {
    /// A minimum run of 4 rows and [`SetCap::DEFAULT`], ADR-3853's starting
    /// values (run-space input amendment, R6), under
    /// [`RunAdmit::ConsistentColumns`].
    fn default() -> Self {
        RunGatherConfig {
            min_run_rows: 4,
            set_cap: SetCap::DEFAULT,
            admit: RunAdmit::ConsistentColumns,
        }
    }
}

/// Rows of a [`StreamBlockRows`] gathered by [`RangedGatherer::gather_runs`]:
/// [`GatheredRows`] with a [`RunLogBatch`] in place of the batch.
#[derive(Clone, Debug)]
pub struct GatheredRunRows {
    /// The rows, in the view's order.
    pub batch: RunLogBatch,
    /// As [`GatheredRows::block_rows`].
    pub block_rows: Vec<u32>,
    /// The object-local stream ref of each batch stream, parallel to the
    /// cell tier's `stream_ids`.
    pub batch_stream_refs: Vec<u32>,
    /// As [`GatheredRows::overflow_rows`].
    pub overflow_rows: usize,
}

impl GatheredRunRows {
    /// The object-local stream ref of batch row `row`, or `None` past the
    /// batch.
    pub fn stream_ref(&self, row: usize) -> Option<u32> {
        let local = *self.batch.cells().stream_refs.get(row)?;
        self.batch_stream_refs.get(local as usize).copied()
    }
}

/// Rows of a [`StreamBlockRows`] gathered by [`RangedGatherer::gather`], with
/// what a caller needs to order and place them without decoding again. Row
/// `i`'s timestamp is `batch.ts_ns[i]`.
#[derive(Clone, Debug, PartialEq)]
pub struct GatheredRows {
    /// The rows, in the view's order.
    pub batch: ColumnarLogBatch,
    /// The block row index of each batch row, ascending: the row's place in
    /// the block, from which the caller computes its place in the object.
    pub block_rows: Vec<u32>,
    /// The object-local stream ref of each batch stream, parallel to
    /// `batch.stream_ids`: row `i` belongs to stream ref
    /// `batch_stream_refs[batch.stream_refs[i]]` ([`Self::stream_ref`]).
    pub batch_stream_refs: Vec<u32>,
    /// How many rows carry a residual attribute in `attrs_raw` whose
    /// `(name, type)` has no column in the object's FIELD_DIR (the object's
    /// dynamic column cap overflowed). A residual that only repeats a
    /// `(name, type)` the object has a column for is not counted.
    pub overflow_rows: usize,
}

impl GatheredRows {
    /// The object-local stream ref of batch row `row`, or `None` past the
    /// batch.
    pub fn stream_ref(&self, row: usize) -> Option<u32> {
        let local = *self.batch.stream_refs.get(row)?;
        self.batch_stream_refs.get(local as usize).copied()
    }

    /// Whether any row carries a residual attribute with no column in the
    /// object ([`Self::overflow_rows`] is not zero).
    pub fn has_overflow(&self) -> bool {
        self.overflow_rows != 0
    }
}

impl Iterator for StreamBlockRows<'_> {
    type Item = Result<LogRecord, LogSegError>;

    /// Materialize exactly one row, in stored order, through the shared
    /// [`crate::reader::rebuild_record`].
    fn next(&mut self) -> Option<Self::Item> {
        let &row = self.rows.get(self.pos)?;
        self.pos += 1;
        Some(rebuild_record(
            &self.reader.stream_dir,
            &self.reader.field_dir,
            &self.block,
            row as usize,
        ))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.remaining();
        (n, Some(n))
    }
}

/// A row group's byte extent in BLOCKS: from its first column chunk's offset to
/// the end of its last. The chunks of one group are contiguous and in
/// `column_id` order, so this covers every page of every block in it.
fn group_extent(group: &crate::page_dir::GroupEntry) -> Result<(u64, u64), LogSegError> {
    let mut start = u64::MAX;
    let mut end = 0u64;
    for chunk in &group.chunks {
        let (offset, len) = chunk
            .extent()
            .ok_or_else(|| LogSegError::Corrupted("page_dir chunk length overflow".into()))?;
        let chunk_end = offset
            .checked_add(len)
            .ok_or_else(|| LogSegError::Corrupted("page_dir chunk extent overflow".into()))?;
        start = start.min(offset);
        end = end.max(chunk_end);
    }
    if start == u64::MAX {
        return Err(LogSegError::Corrupted("row group has no chunks".into()));
    }
    Ok((start, end - start))
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::footer::open;
    use crate::reader::read_section;
    use crate::record::stream_attrs_bytes;
    use crate::writer::{ObjectIdentity, RlogConfig, RlogWriter};
    use ravel_types::logstream::AttrValue;

    /// 4 records to a block, 2 blocks to a row group: 2 streams x 40 records is
    /// 20 blocks over 10 row groups, so every stream's blocks span several
    /// groups and a group holds more than one block.
    const BLOCK_RECORDS: usize = 4;
    const GROUP_BLOCKS: usize = 2;
    const PER_STREAM: i64 = 40;

    fn sid(n: u8) -> LogStreamId {
        let mut a = [0u8; 16];
        a[0] = n;
        LogStreamId(a)
    }

    fn rec(stream: u8, i: i64) -> LogRecord {
        LogRecord {
            stream_id: sid(stream),
            stream_attrs: stream_attrs_bytes(
                &[(
                    "service.name".to_string(),
                    AttrValue::Str(format!("s{stream}")),
                )],
                "scope",
                "1",
                &[],
            ),
            ts_ns: i,
            observed_ts_ns: i + 1,
            severity_num: (i % 24) as u8,
            severity_text: if i % 2 == 0 { "INFO" } else { "WARN" }.to_string(),
            body: format!("stream {stream} record {i}"),
            trace_id: Some([(i % 251) as u8; 16]),
            span_id: Some([(i % 251) as u8; 8]),
            flags: (i as u32) & 7,
            attrs: vec![
                ("k".to_string(), AttrValue::I64(i % 11)),
                ("t".to_string(), AttrValue::Str(format!("v{}", i % 5))),
            ],
        }
    }

    fn corpus() -> Vec<LogRecord> {
        let mut out = Vec::new();
        for s in 0..2u8 {
            for i in 0..PER_STREAM {
                out.push(rec(s, i));
            }
        }
        out
    }

    fn write_records(records: Vec<LogRecord>) -> Vec<u8> {
        let cfg = RlogConfig {
            block_target_records: BLOCK_RECORDS,
            group_target_blocks: GROUP_BLOCKS,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: [3u8; 16],
            shard: 0,
            writer_id: [4u8; 16],
            writer_epoch: 1,
            writer_seq: 2,
        };
        let mut w = RlogWriter::new(cfg, identity);
        for r in records {
            w.push(r).expect("push");
        }
        w.finish().expect("finish")
    }

    fn write_object() -> Vec<u8> {
        write_records(corpus())
    }

    fn reader_of(object: &[u8]) -> RlogRangeReader {
        let cfg = RlogConfig::default();
        let ftr = open(object).expect("open footer");
        let section = |k: u32| {
            read_section(object, ftr.section(k).expect("section present"), &cfg).expect("section")
        };
        let page_dir = ftr
            .section(kind::PAGE_DIR)
            .map(|d| read_section(object, d, &cfg).expect("PAGE_DIR"));
        RlogRangeReader::from_sections_with_page_dir(
            &ftr,
            &section(kind::STREAM_DIR),
            &section(kind::FIELD_DIR),
            &section(kind::SKIP_IDX),
            page_dir.as_deref(),
        )
        .expect("range reader")
    }

    fn slice(object: &[u8], start: u64, end: u64) -> Vec<u8> {
        object[start as usize..end as usize].to_vec()
    }

    /// `decode_stream` over a whole span and `decode_block` over each row
    /// group's loc decode each dictionary page once per chunk, not once per
    /// block, and both return every record in order.
    ///
    /// Wrong implementations this rules out, each shown failing: no cache (a
    /// decode per block); a cache cleared before every block. It does not pin
    /// the cache's residency across groups.
    #[test]
    fn ranged_decodes_each_dictionary_page_once_per_chunk() {
        use crate::reader::dict_fixture::{STREAM, dictionary_reads, two_group_object};
        use crate::reader::dict_page_decodes;
        let (records, object) = two_group_object();
        let (dict_pages, per_block) = dictionary_reads(&object);
        assert!(per_block > dict_pages, "{per_block} vs {dict_pages}");
        let reader = reader_of(&object);

        let span = reader
            .stream_block_span(&STREAM)
            .expect("span")
            .expect("stream present");
        let before = dict_page_decodes();
        let rows = reader
            .decode_stream(&span, &slice(&object, span.start(), span.end()))
            .expect("decode_stream");
        assert_eq!(dict_page_decodes() - before, dict_pages);
        assert_eq!(rows, records);

        let locs = reader
            .stream_blocks(&STREAM)
            .expect("locs")
            .expect("stream present");
        assert_eq!(locs.len(), 2);
        let before = dict_page_decodes();
        let mut rows = Vec::new();
        for loc in &locs {
            rows.extend(
                reader
                    .decode_block(loc, &slice(&object, loc.start(), loc.end()))
                    .expect("decode_block"),
            );
        }
        assert_eq!(dict_page_decodes() - before, dict_pages);
        assert_eq!(rows, records);
    }

    /// Decoding a version-4 object one block at a time out of its row group's
    /// bytes yields exactly the records `decode_stream` yields for the whole
    /// stream: same count, same values, same order. This is the property the
    /// compactor's per-block decode transient rests on.
    #[test]
    fn decode_block_in_group_matches_decode_stream_block_by_block() {
        let object = write_object();
        let reader = reader_of(&object);
        let stream = sid(1);

        let locs = reader
            .stream_blocks(&stream)
            .expect("stream_blocks")
            .expect("stream present");
        // The fixture must really exercise multi-block groups, or decoding one
        // block at a time would be indistinguishable from decoding the loc.
        assert!(
            locs.len() > 1,
            "the stream must span several row groups, got {}",
            locs.len()
        );
        assert!(
            locs.iter().any(|l| l.block_indices().len() > 1),
            "at least one row group must hold more than one of the stream's blocks"
        );

        let mut per_block = Vec::new();
        for loc in &locs {
            let bytes = slice(&object, loc.start(), loc.end());
            for &b in loc.block_indices() {
                let recs = reader
                    .decode_block_in_group(loc, b, &bytes)
                    .expect("decode one block");
                // One block holds at most the block target, so a single call
                // never materializes a whole group's records.
                assert!(
                    recs.len() <= BLOCK_RECORDS,
                    "block {b} decoded {} records, over the {BLOCK_RECORDS} block target",
                    recs.len()
                );
                per_block.extend(recs);
            }
        }

        let span = reader
            .stream_block_span(&stream)
            .expect("span")
            .expect("stream present");
        let whole = reader
            .decode_stream(&span, &slice(&object, span.start(), span.end()))
            .expect("decode_stream");

        let expected: Vec<LogRecord> = (0..PER_STREAM).map(|i| rec(1, i)).collect();
        assert_eq!(per_block.len() as i64, PER_STREAM, "exact record count");
        assert_eq!(whole.len() as i64, PER_STREAM, "exact record count");
        assert_eq!(per_block, whole, "block-at-a-time == whole-stream decode");
        assert_eq!(per_block, expected, "and both equal the written records");
    }

    /// Corrupt input is a typed error, never a panic or a wrong record: a
    /// flipped byte inside the fetched row group fails a checksum, a block index
    /// from another group is refused, and a short buffer is refused.
    #[test]
    fn decode_block_in_group_rejects_corrupt_input() {
        let object = write_object();
        let reader = reader_of(&object);
        let stream = sid(1);
        let locs = reader
            .stream_blocks(&stream)
            .expect("stream_blocks")
            .expect("stream present");
        let loc = &locs[0];
        let block = loc.block_indices()[0];
        let bytes = slice(&object, loc.start(), loc.end());

        let mut flipped = bytes.clone();
        flipped[0] ^= 0xff;
        let err = reader
            .decode_block_in_group(loc, block, &flipped)
            .expect_err("a flipped page byte must not decode");
        assert!(
            matches!(err, LogSegError::Corrupted(_)),
            "expected Corrupted, got {err:?}"
        );

        // A block index that belongs to a different row group.
        let other = locs
            .iter()
            .flat_map(|l| l.block_indices())
            .find(|b| !loc.block_indices().contains(b))
            .copied()
            .expect("another group's block");
        let err = reader
            .decode_block_in_group(loc, other, &bytes)
            .expect_err("a block outside the loc must be refused");
        assert!(
            matches!(err, LogSegError::Corrupted(_)),
            "expected Corrupted, got {err:?}"
        );

        let err = reader
            .decode_block_in_group(loc, block, &bytes[..bytes.len() - 1])
            .expect_err("a short buffer must be refused");
        assert!(
            matches!(err, LogSegError::Corrupted(_)),
            "expected Corrupted, got {err:?}"
        );
    }

    // --- StreamBlockRows: the lazy, columnar-held row view ------------------

    /// Every record of one stream, pulled one at a time out of the columnar
    /// blocks: the lazy path's whole-stream output, in the order it yields.
    fn drain_lazy(reader: &RlogRangeReader, object: &[u8], stream: &LogStreamId) -> Vec<LogRecord> {
        let locs = reader
            .stream_blocks(stream)
            .expect("stream_blocks")
            .expect("stream present");
        let mut out = Vec::new();
        for loc in &locs {
            let bytes = slice(object, loc.start(), loc.end());
            for &b in loc.block_indices() {
                let rows = reader
                    .block_rows_in_group(loc, b, &bytes)
                    .expect("block rows");
                // One row at a time: the view yields records, it does not hand
                // back a block's worth.
                for rec in rows {
                    out.push(rec.expect("rebuild row"));
                }
            }
        }
        out
    }

    /// The differential T1 exists to pin: draining `StreamBlockRows` yields the
    /// SAME records, by full struct equality and in the same order, as the eager
    /// `decode_block_in_group` / `decode_stream` path, across block and row-group
    /// boundaries. Full records, not counts or timestamps: a lazy path that
    /// dropped one optional column (`span_id`, `trace_id`, an attribute) would
    /// keep both counts and every timestamp intact.
    #[test]
    fn draining_stream_block_rows_equals_the_eager_decode() {
        let object = write_object();
        let reader = reader_of(&object);

        for s in 0..2u8 {
            let stream = sid(s);
            let locs = reader
                .stream_blocks(&stream)
                .expect("stream_blocks")
                .expect("stream present");
            // The fixture must really cross boundaries, or the comparison is
            // one block against itself.
            assert!(
                locs.len() > 1,
                "stream {s} must span several row groups, got {}",
                locs.len()
            );
            assert!(
                locs.iter().any(|l| l.block_indices().len() > 1),
                "a row group must hold more than one of stream {s}'s blocks"
            );

            // Eager, block by block: the exact sequence T3 will replace.
            let mut eager = Vec::new();
            for loc in &locs {
                let bytes = slice(&object, loc.start(), loc.end());
                for &b in loc.block_indices() {
                    eager.extend(
                        reader
                            .decode_block_in_group(loc, b, &bytes)
                            .expect("decode one block"),
                    );
                }
            }

            let lazy = drain_lazy(&reader, &object, &stream);
            let span = reader
                .stream_block_span(&stream)
                .expect("span")
                .expect("stream present");
            let whole = reader
                .decode_stream(&span, &slice(&object, span.start(), span.end()))
                .expect("decode_stream");
            let expected: Vec<LogRecord> = (0..PER_STREAM).map(|i| rec(s, i)).collect();

            assert_eq!(lazy.len() as i64, PER_STREAM, "exact record count");
            assert_eq!(lazy, eager, "lazy drain == eager per-block decode");
            assert_eq!(lazy, whole, "lazy drain == eager whole-stream decode");
            assert_eq!(lazy, expected, "and all three equal the written records");
        }
    }

    /// One decode per block serves every stream: decoding each candidate block
    /// of the union of both streams' row groups once, with both refs wanted,
    /// and splitting the rows by `stream_ref` gives each stream exactly the
    /// records, in the same order, that draining its own `StreamBlockRows`
    /// gives. A block of another row group is refused rather than decoded at
    /// the wrong base.
    #[test]
    fn block_rows_for_refs_splits_into_each_streams_drain() {
        let object = write_object();
        let reader = reader_of(&object);
        let refs: Vec<u32> = (0..2u8)
            .map(|s| reader.stream_dir().stream_ref(&sid(s)).expect("ref"))
            .collect();
        let mut groups: Vec<StreamBlockLoc> = Vec::new();
        let mut blocks: Vec<usize> = Vec::new();
        for s in 0..2u8 {
            for loc in reader
                .stream_blocks(&sid(s))
                .expect("stream_blocks")
                .expect("stream present")
            {
                blocks.extend(loc.block_indices().iter().copied());
                if !groups.iter().any(|g| g.start() == loc.start()) {
                    groups.push(loc);
                }
            }
        }
        blocks.sort_unstable();
        blocks.dedup();
        groups.sort_by_key(|g| g.start());
        assert!(groups.len() > 1, "the fixture must span row groups");

        let mut split: Vec<Vec<LogRecord>> = vec![Vec::new(), Vec::new()];
        let mut decodes = 0usize;
        for &b in &blocks {
            let group = groups
                .iter()
                .find(|g| reader.extent_of(&[b]).expect("extent") == (g.start(), g.end()))
                .expect("block's group");
            let bytes = slice(&object, group.start(), group.end());
            let mut view = reader
                .block_rows_for_refs(group, b, &bytes, |r| refs.contains(&r))
                .expect("rows for refs");
            decodes += 1;
            let wanted = view.remaining();
            assert!(view.heap_estimate() > 0, "a decoded block holds heap");
            assert_eq!(
                view.heap_estimate(),
                view.block.decoded_heap_bytes() as u64 + 16 * wanted as u64,
                "row vectors are sized exactly: 4 + 8 + 4 bytes per wanted row"
            );
            let mut last_ref = 0u32;
            while let Some(sref) = view.peek_stream_ref() {
                assert!(sref >= last_ref, "refs come out ascending");
                last_ref = sref;
                let ts = view.peek_ts().expect("peek with a ref");
                let rec = view.next().expect("row").expect("rebuild");
                assert_eq!(rec.ts_ns, ts, "peek_ts is the popped row's");
                let s = refs.iter().position(|r| *r == sref).expect("wanted ref");
                split[s].push(rec);
            }
            assert!(view.is_exhausted() && view.peek_ts().is_none());
        }
        assert_eq!(decodes, blocks.len(), "one decode per block");
        for s in 0..2u8 {
            let lazy = drain_lazy(&reader, &object, &sid(s));
            assert_eq!(lazy.len() as i64, PER_STREAM, "exact record count");
            assert_eq!(split[usize::from(s)], lazy, "stream {s}: split == drain");
        }

        let first = &groups[0];
        let other = blocks
            .iter()
            .copied()
            .find(|&b| reader.extent_of(&[b]).expect("extent") != (first.start(), first.end()))
            .expect("a block of another group");
        let bytes = slice(&object, first.start(), first.end());
        assert!(
            reader
                .block_rows_for_refs(first, other, &bytes, |_| true)
                .is_err(),
            "a block outside the loc's row group is refused"
        );
    }

    /// `peek_ts` reads the next row's timestamp out of the decoded ts column and
    /// does not advance: peeking twice returns the same value, leaves the
    /// remaining count untouched, and the record the following `next` yields
    /// carries exactly the peeked `ts_ns`. Once drained, `peek_ts` is `None`.
    #[test]
    fn peek_ts_matches_the_next_record_and_never_advances() {
        let object = write_object();
        let reader = reader_of(&object);
        let stream = sid(1);
        let locs = reader
            .stream_blocks(&stream)
            .expect("stream_blocks")
            .expect("stream present");

        let mut peeked_all = Vec::new();
        for loc in &locs {
            let bytes = slice(&object, loc.start(), loc.end());
            for &b in loc.block_indices() {
                let mut rows = reader
                    .block_rows_in_group(loc, b, &bytes)
                    .expect("block rows");
                while !rows.is_exhausted() {
                    let before = rows.remaining();
                    let first = rows.peek_ts().expect("a ts for a pending row");
                    let second = rows.peek_ts().expect("peeking twice still peeks");
                    assert_eq!(first, second, "two peeks must agree");
                    assert_eq!(rows.remaining(), before, "peeking must not consume a row");
                    let rec = rows.next().expect("a pending row").expect("rebuild row");
                    assert_eq!(rec.ts_ns, first, "next yields the peeked timestamp");
                    assert_eq!(rows.remaining(), before - 1, "next consumes one row");
                    peeked_all.push(first);
                }
                assert_eq!(rows.peek_ts(), None, "an exhausted view peeks None");
                assert!(rows.next().is_none(), "an exhausted view yields None");
            }
        }
        let expected: Vec<i64> = (0..PER_STREAM).collect();
        assert_eq!(peeked_all, expected, "every ts, in stored order");
    }

    /// `heap_estimate` charges the columnar block, not the raw bytes it was
    /// decoded from and not the row form it can produce. It must be positive for
    /// a block with rows, and far below the row-form size of the same records:
    /// the whole reason the type exists.
    #[test]
    fn heap_estimate_charges_the_columnar_block() {
        let object = write_object();
        let reader = reader_of(&object);
        let stream = sid(1);
        let locs = reader
            .stream_blocks(&stream)
            .expect("stream_blocks")
            .expect("stream present");
        let loc = &locs[0];
        let bytes = slice(&object, loc.start(), loc.end());
        let block = loc.block_indices()[0];
        let rows = reader
            .block_rows_in_group(loc, block, &bytes)
            .expect("block rows");
        assert!(rows.remaining() > 0, "the first block must hold rows");
        assert!(
            rows.heap_estimate() > 0,
            "a decoded block with rows holds heap"
        );
        // Draining does not change what is held: the columnar buffers stay
        // resident until the view is dropped, which is what the caller charges.
        let before = rows.heap_estimate();
        let mut rows = rows;
        while rows.next().is_some() {}
        assert_eq!(
            rows.heap_estimate(),
            before,
            "the columnar residency is per block, not per remaining row"
        );
    }

    /// A corrupt block is the same typed error through the lazy path as through
    /// the eager one, and never a record: a flipped page byte, a block index
    /// from another group, and a short buffer.
    #[test]
    fn block_rows_in_group_rejects_corrupt_input_like_the_eager_path() {
        let object = write_object();
        let reader = reader_of(&object);
        let stream = sid(1);
        let locs = reader
            .stream_blocks(&stream)
            .expect("stream_blocks")
            .expect("stream present");
        let loc = &locs[0];
        let block = loc.block_indices()[0];
        let bytes = slice(&object, loc.start(), loc.end());
        let other = locs
            .iter()
            .flat_map(|l| l.block_indices())
            .find(|b| !loc.block_indices().contains(b))
            .copied()
            .expect("another group's block");

        let mut flipped = bytes.clone();
        flipped[0] ^= 0xff;
        let cases: Vec<(&str, usize, Vec<u8>)> = vec![
            ("a flipped page byte", block, flipped),
            ("a block outside the loc", other, bytes.clone()),
            ("a short buffer", block, bytes[..bytes.len() - 1].to_vec()),
        ];
        for (what, b, buf) in cases {
            let eager = reader
                .decode_block_in_group(loc, b, &buf)
                .expect_err(&format!("{what} must not decode eagerly"));
            let lazy = reader
                .block_rows_in_group(loc, b, &buf)
                .err()
                .unwrap_or_else(|| panic!("{what} must not decode lazily either"));
            assert!(
                matches!(eager, LogSegError::Corrupted(_)),
                "{what}: eager expected Corrupted, got {eager:?}"
            );
            assert!(
                matches!(lazy, LogSegError::Corrupted(_)),
                "{what}: lazy expected Corrupted, got {lazy:?}"
            );
            assert_eq!(
                eager.to_string(),
                lazy.to_string(),
                "{what}: both paths must fail the same way"
            );
        }
    }

    // --- stream_ts_bounds --------------------------------------------------

    /// The stream's true `(min, max)` from the records that were written, the
    /// ground truth `stream_ts_bounds` must contain.
    fn true_bounds(records: &[LogRecord], stream: &LogStreamId) -> (i64, i64) {
        let ts: Vec<i64> = records
            .iter()
            .filter(|r| r.stream_id == *stream)
            .map(|r| r.ts_ns)
            .collect();
        assert!(!ts.is_empty(), "the stream must have records");
        (
            ts.iter().copied().min().expect("min"),
            ts.iter().copied().max().expect("max"),
        )
    }

    fn rec_at(stream: u8, i: i64, ts: i64) -> LogRecord {
        LogRecord {
            ts_ns: ts,
            observed_ts_ns: ts + 1,
            ..rec(stream, i)
        }
    }

    /// Blocks with distinct, disjoint ts ranges: 40 records per stream at 4 to a
    /// block divides exactly, so no block mixes the two streams and each
    /// stream's blocks tile its ts range without overlap. The envelope must
    /// still contain every timestamp the stream carries.
    #[test]
    fn stream_ts_bounds_contains_every_ts_over_disjoint_blocks() {
        let records = corpus();
        let object = write_records(records.clone());
        let reader = reader_of(&object);
        for s in 0..2u8 {
            let stream = sid(s);
            // No block is shared, which is what makes this the disjoint case.
            let mine = reader
                .stream_blocks(&stream)
                .expect("stream_blocks")
                .expect("present");
            let theirs = reader
                .stream_blocks(&sid(1 - s))
                .expect("stream_blocks")
                .expect("present");
            let mine: Vec<usize> = mine
                .iter()
                .flat_map(|l| l.block_indices())
                .copied()
                .collect();
            let theirs: Vec<usize> = theirs
                .iter()
                .flat_map(|l| l.block_indices())
                .copied()
                .collect();
            assert!(
                !mine.iter().any(|b| theirs.contains(b)),
                "stream {s} must not share a block in the disjoint fixture"
            );

            let (min, max) = reader.stream_ts_bounds(&stream).expect("bounds");
            let (true_min, true_max) = true_bounds(&records, &stream);
            assert!(
                min <= true_min && max >= true_max,
                "stream {s}: envelope ({min}, {max}) must contain ({true_min}, {true_max})"
            );
            for r in records.iter().filter(|r| r.stream_id == stream) {
                assert!(
                    min <= r.ts_ns && r.ts_ns <= max,
                    "stream {s}: ts {} outside envelope ({min}, {max})",
                    r.ts_ns
                );
            }
        }
        assert_eq!(
            reader.stream_ts_bounds(&sid(9)),
            None,
            "a stream the object does not carry has no envelope"
        );
    }

    /// Blocks whose ts ranges overlap: the two streams' ts ranges interleave and
    /// 10 records per stream at 4 to a block leaves a boundary block holding
    /// both, so the block a stream shares with its neighbour carries a ts range
    /// that overlaps the stream's own next block. The envelope must still
    /// contain every timestamp, and the shared block is what makes it wider than
    /// the stream's own data.
    #[test]
    fn stream_ts_bounds_contains_every_ts_over_overlapping_blocks() {
        // stream 0: 0, 10, .. 90;  stream 1: 45, 55, .. 135.
        let mut records = Vec::new();
        for i in 0..10i64 {
            records.push(rec_at(0, i, i * 10));
        }
        for i in 0..10i64 {
            records.push(rec_at(1, i, 45 + i * 10));
        }
        let object = write_records(records.clone());
        let reader = reader_of(&object);

        let b0: Vec<usize> = reader
            .stream_blocks(&sid(0))
            .expect("stream_blocks")
            .expect("present")
            .iter()
            .flat_map(|l| l.block_indices())
            .copied()
            .collect();
        let b1: Vec<usize> = reader
            .stream_blocks(&sid(1))
            .expect("stream_blocks")
            .expect("present")
            .iter()
            .flat_map(|l| l.block_indices())
            .copied()
            .collect();
        assert!(
            b0.iter().any(|b| b1.contains(b)),
            "the fixture must leave a boundary block holding both streams, \
             got {b0:?} and {b1:?}"
        );

        for s in 0..2u8 {
            let stream = sid(s);
            let (min, max) = reader.stream_ts_bounds(&stream).expect("bounds");
            let (true_min, true_max) = true_bounds(&records, &stream);
            assert!(
                min <= true_min && max >= true_max,
                "stream {s}: envelope ({min}, {max}) must contain ({true_min}, {true_max})"
            );
        }
    }

    /// The soundness direction, stated as an assertion: the returned min is a
    /// LOWER bound, not the stream's exact first timestamp. Two streams with
    /// well-separated ts ranges share one boundary block, so stream 1's
    /// envelope starts at stream 0's timestamps, strictly below any record
    /// stream 1 carries. An over-wide envelope is correct here; a narrower one
    /// would be the bug.
    #[test]
    fn stream_ts_bounds_is_a_lower_bound_not_the_exact_minimum() {
        let mut records = Vec::new();
        for i in 0..10i64 {
            records.push(rec_at(0, i, i));
        }
        for i in 0..10i64 {
            records.push(rec_at(1, i, 100 + i));
        }
        let object = write_records(records.clone());
        let reader = reader_of(&object);

        let (min, max) = reader.stream_ts_bounds(&sid(1)).expect("bounds");
        let (true_min, true_max) = true_bounds(&records, &sid(1));
        assert_eq!((true_min, true_max), (100, 109), "the fixture's own range");
        assert!(
            min <= true_min && max >= true_max,
            "envelope ({min}, {max}) must contain ({true_min}, {true_max})"
        );
        assert!(
            min < true_min,
            "the shared boundary block must widen the envelope below {true_min}, got {min}"
        );

        // And the first record any cursor for the stream yields is inside it,
        // which is the property T4's admission test needs.
        let first = drain_lazy(&reader, &object, &sid(1))
            .first()
            .expect("stream 1 has records")
            .ts_ns;
        assert!(
            min <= first,
            "the envelope's min ({min}) must not exceed the first yielded ts ({first})"
        );
    }
}
