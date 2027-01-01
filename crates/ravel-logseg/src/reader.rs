//! Pruned scan reader (docs/log-segment-format.md "Pruning soundness").
//!
//! [`RlogReader::scan`] resolves a predicate to coarse ts/stream bounds, prunes
//! blocks through the skip index and per-block blooms, then reads, verifies, and
//! re-evaluates the survivors exactly. Pruning is proof-based: a block is
//! dropped only when the skip index proves its bounds disjoint or a bloom proves
//! a required word absent. A corrupt BLOOM section degrades to no bloom pruning
//! (scan the skip survivors) and surfaces a counter; corrupt BLOCKS data is a
//! loud `Corrupted` error.

use std::borrow::Cow;
use std::sync::Arc;

use memchr::memmem;

use ravel_types::logstream::AttrValue;

use crate::block::{
    CachedColumn, ColumnIdSet, ColumnPlan, DecodedBlock, I64Column, PageCounters, StrColumn,
    read_block_pages_with_shared_dicts,
};
use crate::body_match::{BodyMatch, PageScratch, WordPrecheck};
use crate::body_path::{BodyPathType, BodyPathValue, body_path_value};
use crate::columnar::ColumnarBlockView;
use crate::columns::ColumnSelection;
use crate::decoded_cache::{DecodedCacheAttach, DecodedEntry};
use crate::dict_values::{DictValues, EntryTexts};
use crate::error::LogSegError;
use crate::field_dir::FieldDir;
use crate::footer::{BodyPath, COMP_ZSTD, LogFooter, SectionDesc, kind, open_source};
use crate::page::{DEFAULT_MAX_UNCOMP, read_page};
use crate::page_dir::{PageDir, PageLoc};
pub use crate::phrase::{AnyPhraseMatcher, PhraseMatcher, WordTreeMatcher, phrase_match};
use crate::postings::{POSTINGS_VERSION_V1, PostingsSection, term_key};
use crate::record::{
    COL_ATTRS_RAW, COL_BODY, COL_FLAGS, COL_OBSERVED_TS, COL_SEVERITY_NUM, COL_SEVERITY_TEXT,
    COL_SPAN_ID, COL_STREAM_REF, COL_TRACE_ID, COL_TS, FieldSel, FieldType, LogRecord, Predicate,
    WordTree, resolve_value,
};
use crate::rlog_bloom::RlogBloomSection;
use crate::rlog_codec::decode_dict_page;
use crate::skip_index::{NumArm, SkipIndex};
use crate::source::ByteSource;
use crate::stream_dir::StreamDir;
use crate::tokenizer::tokens;
use crate::writer::RlogConfig;

pub(crate) const MAX_STREAMS: u64 = 1 << 24;
pub(crate) const MAX_FIELDS: u64 = 1 << 20;
/// Upper bound on an object's block count (untrusted-input guard). PAGE_DIR
/// derives its group and block caps from this (ADR-0699 decision 2).
pub const MAX_BLOCKS: u64 = 1 << 24;

/// Counters describing how much a scan pruned (docs/log-segment-format.md).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanStats {
    pub blocks_total: u32,
    /// Blocks the skip index kept, less
    /// [`Self::blocks_without_trace_id`].
    pub blocks_after_skip: u32,
    /// Blocks the skip index kept that a [`Predicate::TraceIdPresent`] prune
    /// arm then dropped, because PAGE_DIR lists no `trace_id` page for them.
    /// Zero for a scan without the arm.
    pub blocks_without_trace_id: u32,
    pub blocks_after_postings: u32,
    pub blocks_after_bloom: u32,
    pub blocks_scanned: u32,
    /// Set when the BLOOM section could not be parsed and bloom pruning was
    /// skipped (the scan still returns correct results).
    pub bloom_degraded: bool,
    /// Set when the POSTINGS section (or a probed entry within it) could not
    /// be parsed and postings pruning was skipped for that arm (the scan
    /// still returns correct results via bloom + exact scan).
    pub postings_degraded: bool,
    /// Block pages this scan decompressed and decoded. Grows as blocks are
    /// decoded, so a partially-drained [`BlockScan`] reports what it has read
    /// so far, not what it will read. A row-group dictionary page (tag 12) is
    /// counted for every block that reads through it, though the scan verifies
    /// and decodes it once per chunk and shares the result.
    pub pages_decoded: u64,
    /// Block pages this scan skipped because the [`ColumnSelection`] excluded
    /// their column. Zero for an all-columns scan; the observable proof that
    /// column projection reached the page level (ADR-0087 decision 3).
    pub pages_skipped: u64,
    /// Block-length integer value buffers this scan's decodes built: one per
    /// integer column decoded from its own value page, per block. A
    /// column-reference column shares its target's buffer and adds nothing.
    /// Grows as blocks are decoded, like [`Self::pages_decoded`].
    pub int_values_buffers: u64,
    /// Stored bytes of pages present in the blocks this scan decoded,
    /// regardless of the [`ColumnSelection`]. A decode-time column-filtering
    /// measurement, distinct from any wire-byte count. Grows as blocks are
    /// decoded (ADR-0107 decision 4). A row-group dictionary page (tag 12) is
    /// counted in every block that reads through it, so a scan over a whole
    /// group adds each dictionary page once per block of its chunk, not once
    /// per fetch; `page_bytes_decoded` counts a kept one the same way.
    pub page_bytes_fetched: u64,
    /// Stored bytes of the pages this scan actually decoded after column
    /// filtering. Equal to `page_bytes_fetched` for an all-columns scan; the
    /// gap to it is the column-filtering waste (ADR-0107 decision 4).
    pub page_bytes_decoded: u64,
    /// Bytes zstd produced decompressing this object's sections for this scan:
    /// the directory sections opened at [`RlogReader::new`] plus every block
    /// page the scan decoded (issue #1401). Seeded at scan construction with the
    /// open-time directory total and grown as blocks are decoded, so a
    /// partially-drained [`BlockScan`] reports the directories plus what it has
    /// decoded so far. A raw/`COMP_NONE` section or page contributes nothing (it
    /// was never decompressed); a zstd one contributes its decompressed buffer's
    /// actual length. Decompressed, not stored or wire, bytes. A dictionary
    /// page is charged to every block that reads through it, like
    /// `pages_decoded`: the figure is the decompressed bytes each block
    /// consumed, which bounds the bytes actually inflated from above.
    pub decompressed_bytes: u64,
    /// Decoded blocks whose rows were all kept without evaluating the exact
    /// predicate on any of them: every arm was proven true for the whole block
    /// by its skip-index bounds (a `TsRange` containing the block's ts bounds,
    /// a `StreamIn` holding every stream ref in its ref bounds), or the
    /// predicate had no exact arm to begin with. Grows as blocks are decoded,
    /// like [`Self::pages_decoded`] (ADR-2773 decision D2).
    pub blocks_predicate_dropped: u64,
    /// Rows of the decoded blocks that kept at least one exact predicate arm,
    /// i.e. the rows the predicate was evaluated over. Zero when every decoded
    /// block was counted in [`Self::blocks_predicate_dropped`]. Grows as blocks
    /// are decoded, like [`Self::pages_decoded`].
    pub rows_predicate_evaluated: u64,
    /// Cells a [`Predicate::Contains`] arm tested for its needle: a dictionary
    /// entry once per test (once per dictionary for a row group dictionary,
    /// however many of its blocks read it), a plain-page cell once. Grows as
    /// blocks are decoded, like [`Self::pages_decoded`] (ADR-2773, contains-arm
    /// amendment).
    pub contains_cells_tested: u64,
    /// String cells this reader UTF-8 validated, once per validation: every
    /// entry of a dictionary built eagerly, on the survivor-only build of a
    /// [`Predicate::Contains`] column only the entries that arm had to read as
    /// text or a surviving row references, and every present cell of a
    /// plain-page `Str` attribute column the columnar exit decoded on a
    /// decoded-column cache miss, that the cache will admit
    /// (`DecodedColumnCache::would_admit`), and found all UTF-8 (ADR-3326
    /// decision 5). A column served from the decoded-column cache is not
    /// decoded and counts nothing. This is the reader's part of the count
    /// only: any other plain page (the row path, the columnar exit with no
    /// cache attached, a non-interactive first touch the cache answers with a
    /// ghost record, or a page that is not all UTF-8) has the cells of its
    /// surviving rows validated by the declared `Str` build in `ravel-sql`,
    /// which counts them; the row path's per-cell validations are not
    /// counted. Grows as blocks are decoded, like [`Self::pages_decoded`].
    pub str_cells_validated: u64,
}

/// An opened RLOG object ready to scan.
///
/// `S` is where the object's bytes come from ([`ByteSource`]): the whole object
/// by default, or a [`crate::SparseObject`] holding only the regions a ranged
/// read placed, opened with [`RlogReader::from_source`].
pub struct RlogReader<'a, S: ByteSource + ?Sized = [u8]> {
    source: &'a S,
    stream_dir: Arc<StreamDir>,
    field_dir: Arc<FieldDir>,
    body_paths: Arc<[BodyPath]>,
    skip: Arc<SkipIndex>,
    blocks_offset: u64,
    /// The object's decoded PAGE_DIR (ADR-0699 decision 2), through which
    /// every block's pages are located.
    ///
    /// Behind an [`Arc`] so a [`BlockScan`] shares this one decoded copy and
    /// resolves each surviving block's pages at decode time, rather than
    /// materializing a `Vec<PageLoc>` per surviving block when the scan is
    /// pruned: the survivor list then stays proportional to the surviving-block
    /// count with one shared copy of the page metadata, not proportional to
    /// surviving blocks times pages-per-block (issue #760).
    page_dir: Arc<PageDir>,
    bloom: SectionDesc,
    /// Absent when the object was written with no indexed fields
    /// (docs/log-segment-format.md: POSTINGS is an optional section).
    postings: Option<SectionDesc>,
    /// Bytes zstd produced decompressing the directory sections this open
    /// decompressed (STREAM_DIR, FIELD_DIR, SKIP_IDX, PAGE_DIR), summed at
    /// [`Self::new`] (issue #1401). A directory stored raw contributes nothing.
    /// Each scan seeds its [`ScanStats::decompressed_bytes`] with this so the
    /// figure counts opening the object as well as decoding its blocks.
    open_decompressed_bytes: u64,
    /// [`SegmentDirectories::decoded_bytes`] of the directories this reader
    /// was built over, so [`RlogReader::directories`] reports it.
    directories_decoded_bytes: u64,
}

/// The decoded footer directories for one segment (STREAM_DIR, FIELD_DIR,
/// SKIP_IDX, PAGE_DIR) plus the trailer facts [`RlogReader::from_decoded`]
/// needs beside them (ADR-2414 decision A1).
///
/// Decoding a segment's directories is the expensive, cacheable half of
/// opening it; placing its pages is cheap and source-specific (a whole
/// object vs. a [`crate::SparseObject`] holding only a partition's own
/// ranged extents). Splitting [`RlogReader::from_source`] into
/// [`RlogReader::decode_directories`] plus [`RlogReader::from_decoded`] lets
/// a caller that opens the same segment more than once within one query (a
/// striped scan dealing more than one partition's worth of blocks from it)
/// decode this struct exactly once and clone it into each
/// [`RlogReader`]/[`BlockScan`] it builds, rather than re-running the zstd
/// decompression and validation this struct represents on every open.
#[derive(Clone)]
pub struct SegmentDirectories {
    stream_dir: Arc<StreamDir>,
    field_dir: Arc<FieldDir>,
    body_paths: Arc<[BodyPath]>,
    skip: Arc<SkipIndex>,
    blocks_offset: u64,
    page_dir: Arc<PageDir>,
    bloom: SectionDesc,
    postings: Option<SectionDesc>,
    /// Bytes zstd produced decoding these four sections, summed once here so
    /// every [`RlogReader::from_decoded`] built from a shared, cached copy
    /// seeds [`ScanStats::decompressed_bytes`] with the same open-time total
    /// without re-decompressing anything to get it.
    open_decompressed_bytes: u64,
    /// Decoded length of STREAM_DIR, FIELD_DIR, SKIP_IDX and PAGE_DIR
    /// together (each section's `uncomp_len`), counted for a section stored
    /// raw as well, unlike [`Self::open_decompressed_bytes`].
    decoded_bytes: u64,
}

impl SegmentDirectories {
    /// The object's decoded PAGE_DIR, through which a raw whole-object block
    /// index resolves to its row group (ADR-2414 decision A1): a caller
    /// dealing whole row groups to partitions (`ravel_sql::logs_scan::owned_work`)
    /// needs this before any reader is built over the segment.
    pub fn page_dir(&self) -> &Arc<PageDir> {
        &self.page_dir
    }

    /// The object's decoded SKIP_IDX, for a caller that needs
    /// [`SkipIndex::candidate_blocks`] without placing BLOCKS/BLOOM/POSTINGS
    /// bytes a full [`RlogReader::scan_blocks`] would need (ADR-2414 decision
    /// A1's plan-phase skip-decidable branch, `ravel_query::log_fetcher`).
    pub fn skip_index(&self) -> &SkipIndex {
        &self.skip
    }

    /// The object's decoded STREAM_DIR, for resolving stream-attribute
    /// equalities without decoding the section again on every open.
    pub fn stream_dir(&self) -> &StreamDir {
        &self.stream_dir
    }

    /// The object's decoded FIELD_DIR, for resolving
    /// [`FieldDir::numeric_range_arms`] against a prune channel without a
    /// full reader (same caller as [`Self::skip_index`]).
    pub fn field_dir(&self) -> &FieldDir {
        &self.field_dir
    }

    /// The body paths this object extracted for every record and holds a column
    /// for ([`LogFooter::body_paths`]). A path that is not here has to be read
    /// from the body text.
    pub fn body_paths(&self) -> &[BodyPath] {
        &self.body_paths
    }

    /// Bytes zstd produced decoding STREAM_DIR, FIELD_DIR, SKIP_IDX, and
    /// PAGE_DIR for this segment. A caller that decodes these once per
    /// (query, segment) and reuses them across every partition that opens
    /// the segment (ADR-2414 decision A1) charges this exactly once, at the
    /// point the decode actually happened, rather than once per open.
    pub fn open_decompressed_bytes(&self) -> u64 {
        self.open_decompressed_bytes
    }

    /// Decompressed length of STREAM_DIR, FIELD_DIR, SKIP_IDX and PAGE_DIR
    /// together (each section's `uncomp_len`). It is a proxy for the heap a
    /// holder of the decoded directories keeps resident, not a measurement of
    /// it: the decoded structures differ from the section bytes in layout and
    /// allocation overhead. It is the figure reserved against a memory budget
    /// while the directories are held.
    /// [`Self::open_decompressed_bytes`] differs for a section stored raw,
    /// which it does not count because nothing was decompressed.
    pub fn decoded_bytes(&self) -> u64 {
        self.decoded_bytes
    }

    /// The bytes the decoded-column cache would charge to hold every column
    /// `columns` projects over whole-object blocks `blocks`, estimated from
    /// PAGE_DIR page lengths before compression and SKIP_IDX row counts
    /// without reading a page (ADR-3326, serve-if-fits amendment). The SQL
    /// logs scan's plan pass sums it over the blocks it keeps and compares the
    /// sum with 0.95 of the cap. Per-kind error:
    /// [`estimate_cached_heap_bytes`](crate::block::estimate_cached_heap_bytes).
    pub fn decoded_set_estimate(
        &self,
        columns: &ColumnSelection,
        blocks: &[usize],
    ) -> Result<u64, LogSegError> {
        Ok(self
            .decoded_set_estimates(columns, blocks)?
            .iter()
            .fold(0u64, |sum, e| sum.saturating_add(e.bytes)))
    }

    /// [`Self::decoded_set_estimate`] per (block, column).
    pub(crate) fn decoded_set_estimates(
        &self,
        columns: &ColumnSelection,
        blocks: &[usize],
    ) -> Result<Vec<ColumnEstimate>, LogSegError> {
        let projected = columns.resolve(&self.field_dir);
        let plans = column_plans(&self.field_dir);
        let mut out = Vec::new();
        for &b in blocks {
            let rows = self
                .skip
                .l0
                .get(b)
                .ok_or_else(|| LogSegError::Corrupted("skip block index out of range".into()))?
                .record_count as usize;
            let block =
                u32::try_from(b).map_err(|_| LogSegError::Corrupted("block index range".into()))?;
            let pages = self
                .page_dir
                .block_pages(block)
                .ok_or_else(|| LogSegError::Corrupted("block not in page_dir".into()))?;
            let dict_pages = self
                .page_dir
                .block_dict_pages(block)
                .ok_or_else(|| LogSegError::Corrupted("block not in page_dir".into()))?;
            // A block's pages come in `column_id` order, a column's presence
            // bitmap page before its value page.
            let mut i = 0;
            while let Some(first) = pages.get(i) {
                let cid = first.desc.column_id;
                let (presence, value) = match pages.get(i + 1) {
                    Some(next) if next.desc.column_id == cid => {
                        i += 2;
                        (Some(&first.desc), &next.desc)
                    }
                    _ => {
                        i += 1;
                        (None, &first.desc)
                    }
                };
                if projected.as_ref().is_some_and(|s| !s.contains(&cid)) {
                    continue;
                }
                let dict = dict_pages
                    .iter()
                    .find(|d| d.desc.column_id == cid)
                    .map(|d| &d.desc);
                let (kind, bytes) = crate::block::estimate_cached_heap_bytes(
                    cid, &plans, rows, presence, value, dict,
                )?;
                out.push(ColumnEstimate {
                    block,
                    column: cid,
                    kind,
                    bytes,
                });
            }
        }
        Ok(out)
    }
}

/// One (block, column) figure of [`SegmentDirectories::decoded_set_estimates`].
#[derive(Clone, Copy, Debug)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct ColumnEstimate {
    pub(crate) block: u32,
    pub(crate) column: u32,
    pub(crate) kind: crate::block::EstimateKind,
    pub(crate) bytes: u64,
}

impl<'a> RlogReader<'a> {
    /// Opens and validates the object, decoding the directories and the skip
    /// index. The skip index carries the block framing, so a corrupt SKIP_IDX
    /// (unlike a corrupt BLOOM) is a loud `Corrupted` error rather than a
    /// degrade: without it no block can be located.
    pub fn new(bytes: &'a [u8], cfg: &RlogConfig) -> Result<Self, LogSegError> {
        RlogReader::from_source(bytes, cfg)
    }
}

impl<'a, S: ByteSource + ?Sized> RlogReader<'a, S> {
    /// Decodes STREAM_DIR, FIELD_DIR, SKIP_IDX and PAGE_DIR from `source` and
    /// returns them as a [`SegmentDirectories`], without constructing a
    /// reader. A caller that will open this same segment more than once
    /// within one query calls this once and passes the result to
    /// [`RlogReader::from_decoded`] for every subsequent open, instead of
    /// paying this decode again (ADR-2414 decision A1).
    pub fn decode_directories(
        source: &S,
        cfg: &RlogConfig,
    ) -> Result<SegmentDirectories, LogSegError> {
        let footer = open_source(source)?;
        let mut open_decompressed_bytes = 0u64;
        let mut decoded_bytes = 0u64;
        let stream_desc = *section(&footer, kind::STREAM_DIR)?;
        let stream_raw = read_section_from(source, &stream_desc, cfg)?;
        open_decompressed_bytes += section_decompressed_len(&stream_desc, &stream_raw);
        decoded_bytes += stream_raw.len() as u64;
        let stream_dir = StreamDir::decode(&stream_raw, MAX_STREAMS)?;
        let field_desc = *section(&footer, kind::FIELD_DIR)?;
        let field_raw = read_section_from(source, &field_desc, cfg)?;
        open_decompressed_bytes += section_decompressed_len(&field_desc, &field_raw);
        decoded_bytes += field_raw.len() as u64;
        let field_dir = FieldDir::decode_for(&footer, &field_raw, MAX_FIELDS)?;
        let skip_desc = *section(&footer, kind::SKIP_IDX)?;
        let skip_raw = read_section_from(source, &skip_desc, cfg)?;
        open_decompressed_bytes += section_decompressed_len(&skip_desc, &skip_raw);
        decoded_bytes += skip_raw.len() as u64;
        let skip = SkipIndex::decode(&skip_raw, MAX_BLOCKS)?;
        let blocks = *section(&footer, kind::BLOCKS)?;
        let bloom = *section(&footer, kind::BLOOM)?;
        let postings = footer.section(kind::POSTINGS).copied();
        // PAGE_DIR is mandatory (ADR-0699 decision 2): a block's pages are
        // located only through it. Like SKIP_IDX and unlike BLOOM it is not
        // optional and a corrupt one never degrades, and an object missing it
        // is refused rather than read under a guessed layout, which would
        // decode another block's bytes as this one's.
        let page_dir = {
            let desc = *footer
                .section(kind::PAGE_DIR)
                .ok_or_else(|| LogSegError::Corrupted("missing PAGE_DIR section".into()))?;
            let raw = read_section_from(source, &desc, cfg)?;
            open_decompressed_bytes += section_decompressed_len(&desc, &raw);
            decoded_bytes += raw.len() as u64;
            Arc::new(PageDir::decode_validated(
                &raw,
                blocks.len,
                skip.l0.len(),
                &field_dir,
            )?)
        };
        Ok(SegmentDirectories {
            stream_dir: Arc::new(stream_dir),
            field_dir: Arc::new(field_dir),
            body_paths: footer.body_paths.into(),
            skip: Arc::new(skip),
            blocks_offset: blocks.offset,
            page_dir,
            bloom,
            postings,
            open_decompressed_bytes,
            decoded_bytes,
        })
    }

    /// Builds a reader over `source` from an already-decoded
    /// [`SegmentDirectories`], sharing its four directory sections by [`Arc`]
    /// rather than decoding or copying anything. `source` may hold a different placement than whatever
    /// source `dirs` was originally decoded from (a different partition's
    /// [`crate::SparseObject`] over the same segment, holding only that
    /// partition's own ranged extents) -- only the directory CONTENT is
    /// shared, never the placed bytes.
    ///
    /// The reader's scans do NOT seed [`ScanStats::decompressed_bytes`] with
    /// the directories' decode: that decode happened once, in
    /// [`RlogReader::decode_directories`], and whoever ran it charges
    /// [`SegmentDirectories::open_decompressed_bytes`] there. Seeding it here
    /// too would charge the same decode once per reader built from `dirs`.
    pub fn from_decoded(source: &'a S, dirs: &SegmentDirectories) -> Self {
        RlogReader {
            source,
            stream_dir: Arc::clone(&dirs.stream_dir),
            field_dir: Arc::clone(&dirs.field_dir),
            body_paths: Arc::clone(&dirs.body_paths),
            skip: Arc::clone(&dirs.skip),
            blocks_offset: dirs.blocks_offset,
            page_dir: Arc::clone(&dirs.page_dir),
            bloom: dirs.bloom,
            postings: dirs.postings,
            open_decompressed_bytes: 0,
            directories_decoded_bytes: dirs.decoded_bytes,
        }
    }

    /// [`RlogReader::new`] over any [`ByteSource`]. Every byte the open and the
    /// later scans address is read through `source`, so a sparse source must
    /// hold the footer and trailer, STREAM_DIR, FIELD_DIR, SKIP_IDX, PAGE_DIR,
    /// and the pages of every block a scan decodes, plus BLOOM for a scan
    /// with a `HasWord`, `AnyHasWord` or `HasWordTree` arm or an `Equals` arm
    /// on a string of at most 64 bytes, and POSTINGS (when present) for a scan with an `Equals` arm on
    /// an attribute it can probe. A range it does not hold fails with
    /// [`LogSegError::Unplaced`].
    ///
    /// Decodes the directories fresh every call. A caller opening the same
    /// segment more than once within one query should call
    /// [`RlogReader::decode_directories`] once instead and build each
    /// reader with [`RlogReader::from_decoded`] (ADR-2414 decision A1).
    pub fn from_source(source: &'a S, cfg: &RlogConfig) -> Result<Self, LogSegError> {
        let dirs = Self::decode_directories(source, cfg)?;
        let mut reader = Self::from_decoded(source, &dirs);
        reader.open_decompressed_bytes = dirs.open_decompressed_bytes;
        Ok(reader)
    }

    /// [`RlogReader::from_source`] for a caller that already decoded SKIP_IDX,
    /// PAGE_DIR and possibly FIELD_DIR from this object (ADR-2773 decision 5):
    /// only the sections not passed in are decoded from `source`, and the
    /// passed PAGE_DIR gets the same cross-checks against the block framing
    /// and FIELD_DIR a fresh decode would. The reader's scans seed
    /// [`ScanStats::decompressed_bytes`] with the sections decoded here only;
    /// the caller charged its own decodes.
    pub fn from_source_reusing(
        source: &'a S,
        cfg: &RlogConfig,
        skip: Arc<SkipIndex>,
        page_dir: Arc<PageDir>,
        field_dir: Option<Arc<FieldDir>>,
    ) -> Result<Self, LogSegError> {
        let footer = open_source(source)?;
        let mut open_decompressed_bytes = 0u64;
        let stream_desc = *section(&footer, kind::STREAM_DIR)?;
        let stream_raw = read_section_from(source, &stream_desc, cfg)?;
        open_decompressed_bytes += section_decompressed_len(&stream_desc, &stream_raw);
        let mut decoded_bytes = stream_raw.len() as u64;
        let stream_dir = StreamDir::decode(&stream_raw, MAX_STREAMS)?;
        let field_desc = *section(&footer, kind::FIELD_DIR)?;
        let field_dir = match field_dir {
            Some(field_dir) => {
                field_dir.check_body_paths(&footer.body_paths)?;
                decoded_bytes = decoded_bytes.saturating_add(field_desc.uncomp_len);
                field_dir
            }
            None => {
                let field_raw = read_section_from(source, &field_desc, cfg)?;
                open_decompressed_bytes += section_decompressed_len(&field_desc, &field_raw);
                decoded_bytes += field_raw.len() as u64;
                Arc::new(FieldDir::decode_for(&footer, &field_raw, MAX_FIELDS)?)
            }
        };
        let skip_desc = *section(&footer, kind::SKIP_IDX)?;
        let page_desc = *footer
            .section(kind::PAGE_DIR)
            .ok_or_else(|| LogSegError::Corrupted("missing PAGE_DIR section".into()))?;
        decoded_bytes = decoded_bytes
            .saturating_add(skip_desc.uncomp_len)
            .saturating_add(page_desc.uncomp_len);
        let blocks = *section(&footer, kind::BLOCKS)?;
        page_dir.validate_framing(blocks.len, skip.l0.len(), &field_dir)?;
        let dirs = SegmentDirectories {
            stream_dir: Arc::new(stream_dir),
            field_dir,
            body_paths: footer.body_paths.clone().into(),
            skip,
            blocks_offset: blocks.offset,
            page_dir,
            bloom: *section(&footer, kind::BLOOM)?,
            postings: footer.section(kind::POSTINGS).copied(),
            open_decompressed_bytes,
            decoded_bytes,
        };
        let mut reader = Self::from_decoded(source, &dirs);
        reader.open_decompressed_bytes = open_decompressed_bytes;
        Ok(reader)
    }

    /// This reader's already-decoded directories, as a [`SegmentDirectories`]
    /// a later open of the same (immutable) object can reuse via
    /// [`RlogReader::from_decoded`] (ADR-2414 decision A1). Shares the sections
    /// decoded once at construction by [`Arc`], never a re-decode or a copy. The returned
    /// [`SegmentDirectories::open_decompressed_bytes`] is the figure this
    /// reader was seeded with: the decode's total for a reader built by
    /// [`RlogReader::from_source`], zero for one built by
    /// [`RlogReader::from_decoded`].
    pub fn directories(&self) -> SegmentDirectories {
        SegmentDirectories {
            stream_dir: Arc::clone(&self.stream_dir),
            field_dir: Arc::clone(&self.field_dir),
            body_paths: Arc::clone(&self.body_paths),
            skip: Arc::clone(&self.skip),
            blocks_offset: self.blocks_offset,
            page_dir: Arc::clone(&self.page_dir),
            bloom: self.bloom,
            postings: self.postings,
            open_decompressed_bytes: self.open_decompressed_bytes,
            decoded_bytes: self.directories_decoded_bytes,
        }
    }

    /// The byte extent in BLOCKS of one `(row group, column)` column chunk,
    /// absolute in the object: `(offset, length)`, covering exactly the pages
    /// PAGE_DIR lists for that column in that group, contiguous and in order.
    ///
    /// This is the seam ADR-0699 decision 5's fetcher reads: one ranged GET per
    /// surviving `(row group, projected column)` replaces one per block. It
    /// returns `None` for a group index past the last, and for a column the
    /// group carries no page for.
    pub fn column_chunk_range(&self, group: usize, column_id: u32) -> Option<(u64, u64)> {
        let (offset, len) = self.page_dir.chunk_range(group, column_id)?;
        Some((self.blocks_offset.checked_add(offset)?, len))
    }

    /// The number of row groups in the object.
    pub fn row_group_count(&self) -> usize {
        self.page_dir.groups.len()
    }

    /// The column plans for every dynamic column, body paths' included, for block
    /// decode.
    fn plans(&self) -> Vec<ColumnPlan> {
        column_plans(&self.field_dir)
    }

    /// The body paths this object extracted for every record and holds a column
    /// for ([`LogFooter::body_paths`]). A path that is not here has to be read
    /// from the body text.
    pub fn body_paths(&self) -> &[BodyPath] {
        &self.body_paths
    }

    /// This object's FIELD_DIR. Test-only: production resolution of a
    /// [`ColumnSelection`] happens inside [`RlogReader::scan_blocks`], which
    /// reaches the directory directly; `columns.rs`'s unit tests need a real
    /// writer-produced FIELD_DIR to resolve against.
    #[cfg(test)]
    pub(crate) fn field_dir(&self) -> &FieldDir {
        &self.field_dir
    }

    /// Scans the object for records matching `pred`, evaluated exactly per row.
    ///
    /// Equivalent to [`RlogReader::scan_pruned`] with an empty prune channel.
    pub fn scan(&self, pred: &Predicate) -> Result<(Vec<LogRecord>, ScanStats), LogSegError> {
        self.scan_pruned(pred, &[])
    }

    /// Scans for records matching `content` exactly, with `prune` an additional
    /// prune-only predicate channel.
    ///
    /// `content` is the sole exact filter: every surviving block's rows are
    /// re-evaluated against it, exactly as [`RlogReader::scan`] does, and only
    /// matches are returned. `prune` never contributes to that per-row filter.
    /// Its arms drive POSTINGS block pruning and nothing else: an `Equals` on an
    /// indexed attribute field intersects the candidate blocks with that term's
    /// exact block list, and an arm whose field the POSTINGS index does not
    /// cover contributes no pruning at all (the `Ok(None)` path). Postings are
    /// exact sets, never sketches, so this channel only ever drops blocks proven
    /// to hold no record carrying the term; it is widen-only by construction
    /// (docs/adrs/0013, docs/adrs/0049 decision 7).
    ///
    /// A version 1 object declines POSTINGS pruning outright: its lists index
    /// the per-record column layer only, and a record-level duplicate key (which
    /// the v1 format records nothing about) can put the merged-view winner in a
    /// value no posting indexes, so an exact index over one layer cannot prune a
    /// merged-view query. A version 2 object indexes the merged view directly and
    /// prunes normally. See [`RlogReader::scan_blocks`] and
    /// [`RlogReader::prune_postings_arms`].
    ///
    /// The separation is deliberate and load-bearing. A `prune` `Equals` on
    /// `FieldSel::Attr` resolves against a record's own dynamic column and
    /// `attrs_raw` overflow only (see [`RlogReader::equals`]), never against
    /// resource or scope stream attributes, so the per-record equality is a
    /// strict subset of a merged-view SQL equality (`ravel_sql::rlog_attrs`).
    /// Evaluating it per row would silently drop a record whose match lives only
    /// in its resource or scope attributes; driving only block pruning does not.
    /// The exact residual over the merged view stays the SQL layer's job.
    pub fn scan_pruned(
        &self,
        content: &Predicate,
        prune: &[Predicate],
    ) -> Result<(Vec<LogRecord>, ScanStats), LogSegError> {
        let mut cursor = self.scan_blocks(content, prune, &ColumnSelection::all())?;
        let mut out = Vec::new();
        while let Some(rows) = cursor.next_block(self.source)? {
            out.extend(rows);
        }
        Ok((out, cursor.stats()))
    }

    /// The block-at-a-time form of [`RlogReader::scan_pruned`], plus column
    /// projection (ADR-0087).
    ///
    /// Pruning is identical: the same skip-index, POSTINGS, and bloom steps run
    /// here, once, and the returned [`BlockScan`] names exactly the surviving
    /// blocks. What differs is that nothing is decoded yet. The caller drives
    /// [`BlockScan::next_block`] one block at a time and can release each
    /// block's records before asking for the next, so peak resident decoded
    /// memory is one block rather than one object.
    ///
    /// `columns` narrows what each block decodes.
    /// [`ColumnSelection::all`] reproduces `scan_pruned` exactly, which is how
    /// `scan_pruned` itself is implemented; a narrower selection leaves the
    /// unselected columns undecoded, so the rebuilt records carry a *partial*
    /// view (an unselected fixed column reads as its zero value, an unselected
    /// attribute is simply absent from `attrs`). A caller that narrows the
    /// selection is responsible for having included every column it, or
    /// anything downstream of it, reads.
    pub fn scan_blocks(
        &self,
        content: &Predicate,
        prune: &[Predicate],
        columns: &ColumnSelection,
    ) -> Result<BlockScan, LogSegError> {
        let mut stats = ScanStats {
            blocks_total: self.skip.l0.len() as u32,
            // Opening the object already decompressed its directory sections;
            // seed the scan with that so the figure counts the open plus the
            // block pages the scan goes on to decode (issue #1401).
            decompressed_bytes: self.open_decompressed_bytes,
            ..ScanStats::default()
        };

        // Collect the And-flattened arms of the exact `content` predicate.
        let mut arms: Vec<&Predicate> = Vec::new();
        flatten(content, &mut arms);

        // Prune-only arms: flattened. They feed POSTINGS pruning below and
        // nothing else -- never the ts/stream/bloom bounds, never per-row eval.
        let mut prune_arms: Vec<&Predicate> = Vec::new();
        for p in prune {
            flatten(p, &mut prune_arms);
        }
        let reads = FilterSectionReads::for_scan([content], prune);

        // Coarse ts range: intersect every TsRange arm.
        let mut ts_min = i64::MIN;
        let mut ts_max = i64::MAX;
        for a in &arms {
            if let Predicate::TsRange { min_ns, max_ns } = a {
                ts_min = ts_min.max(*min_ns);
                ts_max = ts_max.min(*max_ns);
            }
        }
        if ts_min > ts_max {
            return Ok(self.empty_scan(stats));
        }

        // Stream filter: intersect every StreamIn arm's resolved refs.
        let mut stream_refs: Option<Vec<u32>> = None;
        for a in &arms {
            if let Predicate::StreamIn(ids) = a {
                let mut refs: Vec<u32> = ids
                    .iter()
                    .filter_map(|id| self.stream_dir.stream_ref(id))
                    .collect();
                refs.sort_unstable();
                refs.dedup();
                stream_refs = Some(match stream_refs {
                    None => refs,
                    Some(prev) => prev.into_iter().filter(|r| refs.contains(r)).collect(),
                });
            }
        }
        if stream_refs.as_ref().is_some_and(|r| r.is_empty()) {
            return Ok(self.empty_scan(stats));
        }

        // Numeric-range prune arms (ADR-0095 decision 6): resolved from the
        // prune-only channel, they drive block pruning through the skip index
        // and nothing else. An arm whose field does not resolve to a dynamic
        // column of that exact type contributes zero pruning (the `Ok(None)`
        // shape of the unindexed POSTINGS path), never an error.
        let numeric = self.numeric_range_arms(&prune_arms);

        // Skip-index pruning.
        let mut candidates =
            self.skip
                .candidate_blocks(ts_min, ts_max, stream_refs.as_deref(), &numeric);
        stats.blocks_without_trace_id =
            Predicate::prune_by_trace_id_presence(prune, &self.page_dir, &mut candidates);
        stats.blocks_after_skip = candidates.len() as u32;

        // Postings pruning. Exact (not probabilistic): a probed term's block
        // list is the whole truth for that field, so it can prune down to
        // zero (docs/log-segment-format.md "Pruning soundness"). An arm whose
        // field is unindexed or capped returns `Ok(None)` and is skipped
        // (falls through to bloom + exact scan); a corrupt section or entry
        // degrades the same way and sets `postings_degraded`.
        if reads.postings
            && let Some(desc) = &self.postings
        {
            // Both the exact `content` Equals arms and the prune-only arms drive
            // postings pruning; an unindexed or capped field on either falls
            // through to bloom + exact scan via the `Ok(None)` path below.
            //
            // Both channels resolve to equality arms; building them first tells
            // us whether any postings work exists at all, so a query with no
            // eligible arm still skips the section exactly as before.
            let content_arms = self.postings_arms(&arms);
            let prune_arms = self.prune_postings_arms(&prune_arms);
            if !content_arms.is_empty() || !prune_arms.is_empty() {
                // A section the source never held is not a corrupt one: degrading
                // would widen the survivors past what a ranged fetch placed.
                let stored = self.postings_section_verified(desc);
                if let Err(LogSegError::Unplaced { start, end }) = stored {
                    return Err(LogSegError::Unplaced { start, end });
                }
                match stored
                    .as_deref()
                    .map_err(|_| ())
                    .and_then(|s| PostingsSection::parse(s).map_err(|_| ()))
                {
                    Ok(section) => {
                        // A version 1 POSTINGS list indexes the per-record
                        // column layer's first occurrence per type only. A
                        // record that carries one indexed key more than once
                        // (any type) has a merged-view winner the list can omit
                        // -- a same-type duplicate's later value lands in
                        // `attrs_raw`, which no posting indexes -- and a v1
                        // object records nothing that distinguishes "had such a
                        // duplicate" from "did not". So a v1 object declines ALL
                        // equality pruning, on both channels, widen-only
                        // (ADR-0013): it costs the optimization on legacy
                        // objects, never correctness (docs/adrs/0049 amendment
                        // 2026-08-20, issue #333). A v2 list indexes the merged
                        // view and prunes both channels. This subsumes the old
                        // version-1 resource/scope exclusion, which only covered
                        // the stream-level hazard.
                        if section.version() != POSTINGS_VERSION_V1 {
                            let mut postings_arms = content_arms;
                            postings_arms.extend(prune_arms);
                            for (cid, term) in &postings_arms {
                                match section.probe_accounted(*cid, term) {
                                    Ok((Some(blocks), decompressed)) => {
                                        stats.decompressed_bytes =
                                            stats.decompressed_bytes.saturating_add(decompressed);
                                        let allowed: std::collections::HashSet<usize> =
                                            blocks.iter().map(|&b| b as usize).collect();
                                        candidates.retain(|b| allowed.contains(b));
                                    }
                                    Ok((None, decompressed)) => {
                                        stats.decompressed_bytes =
                                            stats.decompressed_bytes.saturating_add(decompressed);
                                    }
                                    Err(_) => stats.postings_degraded = true,
                                }
                            }
                        }
                    }
                    Err(_) => stats.postings_degraded = true,
                }
            }
        }
        stats.blocks_after_postings = candidates.len() as u32;

        // Bloom pruning. BLOOM is read only when a content arm has a shape
        // `bloom_arms` can map to it; whether the section covers that arm's
        // column is known only after the parse. A parse failure, including a
        // covered-column list that fails its crc or its validation, degrades
        // to no bloom pruning.
        let bloom_bytes = if reads.bloom {
            Some(self.section_stored(&self.bloom)?)
        } else {
            None
        };
        let bloom_section = match bloom_bytes.as_deref() {
            Some(bytes) => match RlogBloomSection::parse(bytes, &self.field_dir) {
                Ok(s) => Some(s),
                Err(_) => {
                    stats.bloom_degraded = true;
                    None
                }
            },
            None => None,
        };
        let bloom_arms = match &bloom_section {
            Some(section) => self.bloom_arms(&arms, section),
            None => Vec::new(),
        };

        let mut survivors: Vec<usize> = Vec::new();
        for &b in &candidates {
            if let Some(section) = &bloom_section
                && self.block_pruned_by_bloom(section, b, &bloom_arms)
            {
                continue;
            }
            survivors.push(b);
        }
        stats.blocks_after_bloom = survivors.len() as u32;

        // Locate the survivors. Nothing is read or decoded here: the caller
        // drives the decode one block at a time through `BlockScan::next_block`.
        // A survivor is named by its whole-object block index only; its pages
        // are resolved through the shared PAGE_DIR at decode time
        // (`BlockScan::decode_block`), so the survivor list holds one fixed-size
        // handle per surviving block rather than a `Vec<PageLoc>` of that
        // block's pages, keeping it O(surviving blocks) not O(surviving blocks
        // times pages-per-block) (issue #760).
        let mut blocks = Vec::with_capacity(survivors.len());
        for &b in &survivors {
            let entry =
                self.skip.l0.get(b).ok_or_else(|| {
                    LogSegError::Corrupted("skip block index out of range".into())
                })?;
            let block_index =
                u32::try_from(b).map_err(|_| LogSegError::Corrupted("block index range".into()))?;
            blocks.push(BlockLoc {
                record_count: entry.record_count as usize,
                crc32c: entry.block_crc32c,
                block_index,
                min_ts: entry.min_ts,
                max_ts: entry.max_ts,
                min_stream_ref: entry.min_stream_ref,
                max_stream_ref: entry.max_stream_ref,
            });
        }

        let compiled = compile_arms(&self.stream_dir, &self.field_dir, &arms);
        let deferred = contains_columns(&compiled);
        // A body arm reads an undecoded body as empty, so the body is always
        // decoded for one, and so is what answers a body-path arm here.
        let mut read_by_arms: Vec<u32> = arms
            .iter()
            .filter_map(|a| body_path_read(a))
            .filter_map(|(field, ty)| self.field_dir.selected_column(field, ty))
            .map(|e| e.column_id)
            .collect();
        if compiled
            .iter()
            .any(|a| matches!(a, Arm::Body(_) | Arm::BodyText(_)))
        {
            read_by_arms.push(COL_BODY);
        }
        Ok(BlockScan {
            stream_dir: self.stream_dir.clone(),
            field_dir: self.field_dir.clone(),
            plans: self.plans(),
            columns: columns.resolve(&self.field_dir).map(|s| {
                let mut set: ColumnIdSet = s.into_iter().collect();
                set.extend(read_by_arms);
                Arc::new(set)
            }),
            arms: compiled,
            deferred,
            blocks,
            page_dir: self.page_dir.clone(),
            blocks_offset: self.blocks_offset,
            next: 0,
            stats,
            current: None,
            surviving: Vec::new(),
            dicts: DictCache::default(),
            dict_memo: DictArmMemo::default(),
            decoded_cache: None,
            served: Vec::new(),
            pins: Vec::new(),
        })
    }

    /// Like [`RlogReader::scan_blocks`], but the returned cursor drains only the
    /// surviving blocks at the positions named in `indices`, in the order given,
    /// rather than every surviving block (intra-segment scan partitioning,
    /// ADR-0102).
    ///
    /// `indices` are positions into the full surviving-block list
    /// [`scan_blocks`](Self::scan_blocks) would produce for the same
    /// `content`/`prune`: the same skip-index, POSTINGS, and bloom pruning runs
    /// here, once, and produces the same ordered survivor list; this then keeps
    /// only the entries the caller named. Callers derive `indices` from a prior
    /// `scan_blocks` (or an equivalent count) over the SAME immutable object, so
    /// the two survivor lists are identical by construction and an index at or
    /// past the survivor count can only mean corruption -- it is a typed
    /// `Corrupted` error, never a panic.
    ///
    /// It is deliberately an explicit index list, not a contiguous range: the
    /// SQL logs scan hands one segment's blocks to several partitions on a
    /// `pos % n` stride, so a partition owns a non-contiguous subset (0, n, 2n,
    /// ...) that a range cannot express.
    ///
    /// The returned cursor's [`ScanStats`] totals (`blocks_total`,
    /// `blocks_after_skip`/`_postings`/`_bloom`) describe the WHOLE segment's
    /// pruning, exactly as `scan_blocks` reports them, because the same pruning
    /// ran; only `blocks_scanned`/`pages_*` grow as this subset drains. A caller
    /// striping one segment across partitions must therefore attribute the
    /// whole-segment totals to a single partition to avoid counting them once
    /// per partition (see `ravel_sql::logs_scan`).
    ///
    /// [`scan_blocks`](Self::scan_blocks) itself, and every other caller, is
    /// unchanged: this adds a way to restrict which of the already-pruned blocks
    /// a cursor drains, and changes nothing about what is read from the object.
    pub fn scan_blocks_subset(
        &self,
        content: &Predicate,
        prune: &[Predicate],
        columns: &ColumnSelection,
        indices: &[usize],
    ) -> Result<BlockScan, LogSegError> {
        let mut scan = self.scan_blocks(content, prune, columns)?;
        let mut subset = Vec::with_capacity(indices.len());
        for &i in indices {
            let loc =
                scan.blocks.get(i).cloned().ok_or_else(|| {
                    LogSegError::Corrupted("subset block index out of range".into())
                })?;
            subset.push(loc);
        }
        scan.blocks = subset;
        scan.next = 0;
        Ok(scan)
    }

    /// Like [`RlogReader::scan_blocks_subset`], but `wanted` names whole-object
    /// block indices (the same space [`BlockScan::survivor_block_indices`]
    /// reports), not ordinal positions into the survivor list.
    ///
    /// A caller dealing whole row groups to partitions (ADR-2414 decision A1,
    /// `ravel_sql::logs_scan::owned_work`) groups the plan phase's survivor
    /// list, which is already the result of pruning, by PAGE_DIR row-group
    /// boundaries and deals each group's whole-object block indices to a
    /// partition. Those indices are therefore a subset of the plan's survivor
    /// list, and this call names them by value instead of by their ordinal
    /// position in the survivor list this call computes for itself.
    ///
    /// `expected_survivors` is the plan's survivor list, in the same
    /// whole-object-index space [`BlockScan::survivor_block_indices`] reports.
    /// This call runs the same skip, POSTINGS, and bloom pruning over the same
    /// immutable object with the same predicate and prune arms, so the two
    /// lists are expected to be equal. When they are not, `wanted` was dealt
    /// from a list this scan does not have, and a row-ref position derived from
    /// it would address the wrong block, so the call refuses with a typed
    /// [`LogSegError::Corrupted`] instead of keeping the intersection. A
    /// `wanted` index that is not among the survivors is refused the same way,
    /// where [`RlogReader::scan_blocks_subset`] refuses an ordinal past the end.
    pub fn scan_blocks_raw_subset(
        &self,
        content: &Predicate,
        prune: &[Predicate],
        columns: &ColumnSelection,
        wanted: &[usize],
        expected_survivors: &[usize],
    ) -> Result<BlockScan, LogSegError> {
        let mut scan = self.scan_blocks(content, prune, columns)?;
        let actual = scan.survivor_block_indices();
        if actual != expected_survivors {
            return Err(LogSegError::Corrupted(format!(
                "segment survivor mismatch: expected {} survivors, this open found {}",
                expected_survivors.len(),
                actual.len(),
            )));
        }
        let wanted: std::collections::HashSet<usize> = wanted.iter().copied().collect();
        let survivors: std::collections::HashSet<usize> = actual.iter().copied().collect();
        if let Some(stray) = wanted.iter().find(|w| !survivors.contains(w)) {
            return Err(LogSegError::Corrupted(format!(
                "raw block subset: block {stray} is not among the surviving blocks"
            )));
        }
        scan.blocks
            .retain(|b| wanted.contains(&(b.block_index as usize)));
        scan.next = 0;
        Ok(scan)
    }

    /// A cursor over zero surviving blocks, for the two pre-decode short
    /// circuits (an empty ts range, an empty resolved stream set). Draining it
    /// yields nothing, which is what those paths returned before.
    fn empty_scan(&self, stats: ScanStats) -> BlockScan {
        BlockScan {
            stream_dir: self.stream_dir.clone(),
            field_dir: self.field_dir.clone(),
            plans: Vec::new(),
            columns: None,
            arms: Vec::new(),
            deferred: Vec::new(),
            blocks: Vec::new(),
            page_dir: Arc::new(PageDir::default()),
            blocks_offset: 0,
            next: 0,
            stats,
            current: None,
            surviving: Vec::new(),
            dicts: DictCache::default(),
            dict_memo: DictArmMemo::default(),
            decoded_cache: None,
            served: Vec::new(),
            pins: Vec::new(),
        }
    }

    /// The bloom-eligible arms: HasWord and AnyHasWord on any field, and Equals
    /// on a short string field. Each yields `(column_id, alternatives)`, where
    /// each alternative is a list of key tokens: a block survives the arm when
    /// every token of at least one alternative probes positive. HasWord and
    /// Equals yield one alternative, AnyHasWord one per word. An arm that
    /// cannot map to a bloom column (e.g. HasWord over a name that is not a
    /// string column), whose column `section` does not cover, or with a word
    /// that has no tokens, is omitted so it never prunes. An AnyHasWord with no
    /// words has no alternative, so it prunes every block: it matches no row.
    /// A HasWordTree on a covered column yields its [`BloomTree`], and none
    /// when the whole tree is unknown.
    fn bloom_arms(&self, arms: &[&Predicate], section: &RlogBloomSection<'_>) -> Vec<BloomArm> {
        let covered_column =
            |field: &FieldSel| self.word_column(field).filter(|&cid| section.covers(cid));
        let mut out = Vec::new();
        for a in arms {
            match a {
                Predicate::HasWord { field, word } => {
                    if let Some(cid) = covered_column(field) {
                        let toks = tokens(word);
                        if !toks.is_empty() {
                            out.push(BloomArm::Any(cid, vec![toks]));
                        }
                    }
                }
                Predicate::AnyHasWord { field, words } => {
                    if let Some(cid) = covered_column(field) {
                        let alternatives: Vec<Vec<Vec<u8>>> =
                            words.iter().map(|w| tokens(w)).collect();
                        if alternatives.iter().all(|toks| !toks.is_empty()) {
                            out.push(BloomArm::Any(cid, alternatives));
                        }
                    }
                }
                Predicate::Equals {
                    field,
                    value: AttrValue::Str(s),
                } if s.len() <= 64 => {
                    if let Some(cid) = covered_column(field) {
                        out.push(BloomArm::Any(cid, vec![vec![s.clone().into_bytes()]]));
                    }
                }
                Predicate::HasWordTree { field, tree } => {
                    if let Some(cid) = covered_column(field) {
                        let tree = BloomTree::new(tree);
                        if tree.can_prune() {
                            out.push(BloomArm::Tree(cid, tree));
                        }
                    }
                }
                Predicate::And(_)
                | Predicate::TsRange { .. }
                | Predicate::StreamIn(_)
                | Predicate::Equals { .. }
                | Predicate::Contains { .. }
                | Predicate::BodyMatch(_)
                | Predicate::NumRange { .. }
                | Predicate::NumNotEq { .. }
                | Predicate::TraceIdPresent => {}
            }
        }
        out
    }

    /// The postings-eligible arms: `Equals` on an attribute or body path that has
    /// a dynamic column, paired with its term-key bytes. A field with no such
    /// column (unindexed, overflowed, or not yet seen by FIELD_DIR) is
    /// omitted; [`PostingsSection::probe`] separately reports "not indexed or
    /// capped" for a column that has no POSTINGS entry, so both cases fall
    /// through to bloom + exact scan without narrowing results.
    fn postings_arms(&self, arms: &[&Predicate]) -> Vec<(u32, Vec<u8>)> {
        let mut out = Vec::new();
        for a in arms {
            if let Predicate::Equals { field, value } = a {
                let (ty, cv) = resolve_value(value);
                if let Some(entry) = self.field_dir.selected_column(field, ty) {
                    out.push((entry.column_id, term_key(&cv)));
                }
            }
        }
        out
    }

    /// Prune-only postings arms for a merged-view query.
    ///
    /// A `prune` arm is the SQL merged-view equality pushed down over the `attrs`
    /// column, which DataFusion re-applies exactly above the scan, so this may
    /// only ever widen the fetch (ADR-0013). It answers, per arm, "which blocks
    /// can hold a record whose merged `attrs[name]` equals this value", by
    /// probing the `(name, type)` column the literal resolves to. Version
    /// handling (a version 1 object declines pruning entirely) lives in
    /// [`RlogReader::scan_blocks`], which knows the grammar version after parse.
    ///
    /// One arm is declined here regardless of version: a `Str` literal on a name
    /// that also has a non-`Str` column. SQL's `attrs` is `Map(Utf8, Utf8)`, so
    /// `attrs['k'] = 'v'` arrives as a `Str` literal, but a value of another
    /// type that stringifies to the same text is a merged-view match too and
    /// lives in a different column's postings. POSTINGS terms are bit-exact per
    /// type, never stringified, so probing only the `(name, Str)` column would
    /// prune away a block whose match is, say, an `I64` value with that text.
    /// Declining is widen-only; the exact SQL residual still filters. This is a
    /// distinct hazard from the duplicate-occurrence fold order (issue #333):
    /// the term written is right, the column probed is wrong.
    ///
    /// A body path is not declined for it (ADR-5699). Its literal is compared
    /// with a typed SQL column, in which a value of another type is null, and no
    /// SQL surface shows body values as text beside it. So the `(path, Str)`
    /// column holds every row the equality can keep, whatever other types the
    /// object lists the path at.
    fn prune_postings_arms(&self, arms: &[&Predicate]) -> Vec<(u32, Vec<u8>)> {
        let mut out = Vec::new();
        for a in arms {
            if let Predicate::Equals { field, value } = a {
                let (ty, cv) = resolve_value(value);
                if let FieldSel::Attr(name) = field
                    && ty == FieldType::Str
                    && self.name_has_non_str_column(name)
                {
                    continue;
                }
                if let Some(entry) = self.field_dir.selected_column(field, ty) {
                    out.push((entry.column_id, term_key(&cv)));
                }
            }
        }
        out
    }

    /// Resolves the prune-only `NumRange` arms to [`NumRangeArm`] inputs for
    /// [`SkipIndex::candidate_blocks`].
    ///
    /// Each arm names an attribute or a body path and its exact column type; it
    /// resolves to the column [`FieldDir::selected_column`] returns. An
    /// arm whose field does not resolve to such a column -- an unknown name or
    /// path, one stored only under other types, or a fixed column -- yields
    /// no [`NumRangeArm`] and so prunes nothing, matching the degrade-safe
    /// fallthrough the unindexed POSTINGS field takes. The bounds pass straight
    /// through as bit patterns; the range is prune-only, so the exact residual
    /// stays the caller's (SQL layer's) job (ADR-0095 decision 6, ADR-0013).
    fn numeric_range_arms(&self, arms: &[&Predicate]) -> Vec<NumArm> {
        self.field_dir.numeric_range_arms(arms)
    }

    /// Whether `name` has any dynamic column of a type other than `Str` in this
    /// object. A `Str`-literal merged-view prune on such a name is unsound
    /// (a non-`Str` value can stringify to the same text yet sit in a different
    /// column's postings), so [`RlogReader::prune_postings_arms`] declines it.
    fn name_has_non_str_column(&self, name: &str) -> bool {
        self.field_dir
            .entries()
            .iter()
            .any(|e| e.name == name && e.ty != FieldType::Str)
    }

    /// The bloom column id for a string field selector, if one exists.
    fn word_column(&self, field: &FieldSel) -> Option<u32> {
        match field {
            FieldSel::Body => Some(COL_BODY),
            FieldSel::SeverityText => Some(COL_SEVERITY_TEXT),
            FieldSel::Attr(_) | FieldSel::BodyPath(_) => self
                .field_dir
                .selected_column(field, FieldType::Str)
                .map(|e| e.column_id),
        }
    }

    /// True if `block`'s bloom proves some required arm's key absent.
    fn block_pruned_by_bloom(
        &self,
        section: &RlogBloomSection<'_>,
        block: usize,
        arms: &[BloomArm],
    ) -> bool {
        if arms.is_empty() {
            return false;
        }
        let view = match section.entry(block) {
            Ok(v) => v,
            // A corrupt entry cannot prune: scan the block instead.
            Err(_) => return false,
        };
        for arm in arms {
            let possible = match arm {
                BloomArm::Any(cid, alternatives) => alternatives
                    .iter()
                    .any(|toks| toks.iter().all(|t| view.may_contain(*cid, t))),
                BloomArm::Tree(cid, tree) => tree.possibly_true(&|t| view.may_contain(*cid, t)),
            };
            if !possible {
                return true;
            }
        }
        false
    }

    /// Slices and crc-verifies the POSTINGS section's stored bytes before
    /// [`PostingsSection::parse`] sees them. Unlike BLOCKS, whose per-page and
    /// per-block crcs are the checksums consulted, and BLOOM, whose
    /// covered-column list and entries each carry their own crc, the POSTINGS
    /// sparse-index header sits in front of every probe and is otherwise
    /// unchecksummed on this access path: `desc.crc32c` is computed and stored
    /// by the writer over the whole section (same as STREAM_DIR/FIELD_DIR/
    /// SKIP_IDX) but was
    /// never consulted here, so a single corrupted header byte that
    /// redirects a probe to a different, still crc-valid term block passed
    /// silently. Checking it costs no fetch: the whole section is
    /// already resident. [`PostingsSection::probe`]'s own structural check
    /// (a decoded block's first term must match the sparse entry that
    /// pointed at it) is the complementary guard that still holds under a
    /// future ranged reader that fetches less than the whole section.
    fn postings_section_verified(&self, desc: &SectionDesc) -> Result<Cow<'a, [u8]>, LogSegError> {
        let stored = self.section_stored(desc)?;
        if crc32c::crc32c(&stored) != desc.crc32c {
            return Err(LogSegError::Corrupted(
                "postings section crc mismatch".into(),
            ));
        }
        Ok(stored)
    }

    /// Absolute slice of a section's stored bytes.
    fn section_stored(&self, desc: &SectionDesc) -> Result<Cow<'a, [u8]>, LogSegError> {
        source_extent(self.source, desc.offset, desc.len, "section")
    }
}

/// The stored bytes of `[offset, offset + len)` from `source`, with the range
/// checks every whole-object slice here has always made, each naming `what`
/// ("section", "page"): a range past the object's end is `Corrupted("<what>
/// out of bounds")` whatever the source, and only an in-bounds range reaches
/// [`ByteSource::read`], so a whole-object source can fail no other way and a
/// sparse one adds only [`LogSegError::Unplaced`].
fn source_extent<'s, S: ByteSource + ?Sized>(
    source: &'s S,
    offset: u64,
    len: u64,
    what: &str,
) -> Result<Cow<'s, [u8]>, LogSegError> {
    let start = usize::try_from(offset)
        .map_err(|_| LogSegError::Corrupted(format!("{what} offset range")))?;
    let n =
        usize::try_from(len).map_err(|_| LogSegError::Corrupted(format!("{what} len range")))?;
    let end = start
        .checked_add(n)
        .ok_or_else(|| LogSegError::Corrupted(format!("{what} range overflow")))?;
    if end as u64 > source.object_len() {
        return Err(LogSegError::Corrupted(format!("{what} out of bounds")));
    }
    source.read(offset, len)
}

/// The filter sections [`RlogReader::scan_blocks`] may read for one
/// `(content, prune)` pair, so a ranged fetch places exactly these and the
/// scan never reads a section the fetch left out.
///
/// BLOOM is read when a `content` arm is [`bloom_shaped`]; a `prune` arm
/// never reads it. POSTINGS is read when a `content` or `prune` arm is an
/// `Equals` on an attribute or a body path, the shape
/// [`RlogReader::postings_arms`] and [`RlogReader::prune_postings_arms`] probe.
/// Both are upper bounds, so a
/// `true` here can place a section the scan then prunes nothing with: a BLOOM
/// arm is dropped when its field resolves to no column the section covers.
/// A POSTINGS arm prunes nothing when its attribute or body path resolves to no
/// dynamic column, when the object holds no POSTINGS section, when that section is
/// the v1 layout (on which the scan declines equality pruning), when the
/// section holds no entry for the column (an unindexed or capped field), when
/// a `prune` arm's `Str` literal names an attribute that also has a non-`Str`
/// column, or when the section or its term block is corrupt.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FilterSectionReads {
    pub bloom: bool,
    pub postings: bool,
}

impl FilterSectionReads {
    /// What a scan of `content` (each predicate And-flattened, as
    /// `scan_blocks` flattens its `content`) with prune channel `prune` reads.
    pub fn for_scan<'p>(
        content: impl IntoIterator<Item = &'p Predicate>,
        prune: impl IntoIterator<Item = &'p Predicate>,
    ) -> Self {
        let mut reads = Self::default();
        for p in content {
            reads.add(p, true);
        }
        for p in prune {
            reads.add(p, false);
        }
        reads
    }

    fn add(&mut self, arm: &Predicate, content: bool) {
        match arm {
            Predicate::And(arms) => {
                for a in arms {
                    self.add(a, content);
                }
            }
            Predicate::HasWord { .. }
            | Predicate::AnyHasWord { .. }
            | Predicate::HasWordTree { .. }
            | Predicate::Equals { .. } => {
                self.bloom |= content && bloom_shaped(arm);
                self.postings |= postings_shaped(arm);
            }
            Predicate::TsRange { .. }
            | Predicate::StreamIn(_)
            | Predicate::Contains { .. }
            | Predicate::BodyMatch(_)
            | Predicate::NumRange { .. }
            | Predicate::NumNotEq { .. }
            | Predicate::TraceIdPresent => {}
        }
    }
}

/// Whether `arm` has the shape [`RlogReader::postings_arms`] and
/// [`RlogReader::prune_postings_arms`] probe: `Equals` on an attribute or a
/// body path.
fn postings_shaped(arm: &Predicate) -> bool {
    matches!(
        arm,
        Predicate::Equals {
            field: FieldSel::Attr(_) | FieldSel::BodyPath(_),
            ..
        }
    )
}

/// Whether `arm` has a shape [`RlogReader::bloom_arms`] can map to BLOOM:
/// `HasWord` or `AnyHasWord` on any field, a `HasWordTree` whose
/// [`BloomTree`] can prune (not one under a `NOT` root or a word with no
/// tokens alone), or `Equals` on a string of at most 64 bytes.
fn bloom_shaped(arm: &Predicate) -> bool {
    match arm {
        Predicate::HasWord { .. } | Predicate::AnyHasWord { .. } => true,
        Predicate::HasWordTree { tree, .. } => BloomTree::new(tree).can_prune(),
        Predicate::Equals {
            value: AttrValue::Str(s),
            ..
        } => s.len() <= 64,
        _ => false,
    }
}

/// One bloom-pruning arm on a column (see [`RlogReader::bloom_arms`]).
#[derive(Clone, Debug)]
enum BloomArm {
    /// Alternatives, each a list of key tokens that must all probe positive;
    /// the block survives when one alternative does.
    Any(u32, Vec<Vec<Vec<u8>>>),
    /// A `HasWordTree`; the block survives unless the tree is provably false.
    Tree(u32, BloomTree),
}

/// A [`WordTree`] as the bloom reads it (ADR-5086 decision 3). The bloom can
/// prove a token absent but never present, so a `Not` subtree is unknown,
/// and so is a leaf whose word has no tokens (it matches every value).
#[derive(Clone, Debug, PartialEq, Eq)]
enum BloomTree {
    Unknown,
    /// A word's tokens: possibly true when every one probes positive.
    Leaf(Vec<Vec<u8>>),
    And(Vec<BloomTree>),
    Or(Vec<BloomTree>),
}

impl BloomTree {
    fn new(tree: &WordTree) -> Self {
        match tree {
            WordTree::Leaf(word) => {
                let toks = tokens(word);
                if toks.is_empty() {
                    BloomTree::Unknown
                } else {
                    BloomTree::Leaf(toks)
                }
            }
            WordTree::Not(_) => BloomTree::Unknown,
            WordTree::And(children) => BloomTree::And(children.iter().map(Self::new).collect()),
            WordTree::Or(children) => BloomTree::Or(children.iter().map(Self::new).collect()),
        }
    }

    /// Whether some block's bloom can prove the tree false: a `Leaf` can be
    /// absent, an `And` is false when one child is, and an `Or` when every
    /// child is (an empty `Or` always is). An `Unknown` never is.
    fn can_prune(&self) -> bool {
        match self {
            BloomTree::Unknown => false,
            BloomTree::Leaf(_) => true,
            BloomTree::And(children) => children.iter().any(Self::can_prune),
            BloomTree::Or(children) => children.iter().all(Self::can_prune),
        }
    }

    /// Whether the tree may be true for some row of a block whose bloom
    /// answers `may_contain`: false only when the bloom proves it false. An
    /// `And` is provably false when some child is, an `Or` when every child
    /// is (so an empty `Or`, which matches no row, is provably false).
    fn possibly_true(&self, may_contain: &impl Fn(&[u8]) -> bool) -> bool {
        match self {
            BloomTree::Unknown => true,
            BloomTree::Leaf(toks) => toks.iter().all(|t| may_contain(t)),
            BloomTree::And(children) => children.iter().all(|c| c.possibly_true(may_contain)),
            BloomTree::Or(children) => children.iter().any(|c| c.possibly_true(may_contain)),
        }
    }
}

/// Which surviving block to decode: its whole-object block index, resolved to
/// the block's pages through the [`BlockScan`]'s shared PAGE_DIR at decode time
/// rather than carried here (issue #760), plus what the skip index says about
/// it.
///
/// `crc32c` is the block crc, defined over the concatenation of the block's
/// pages in `column_id` order, so it is verifiable only by a reader that took
/// all of them; a page-subset read verifies each page's own crc instead.
///
/// `Copy` is load-bearing: it is what proves a survivor entry cannot own a
/// `Vec<PageLoc>`, so the pruned survivor list holds one fixed-size handle per
/// surviving block, not that block's page list. Reintroducing a per-block page
/// vector here (the pre-#760 shape) fails to compile against this derive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BlockLoc {
    record_count: usize,
    crc32c: u32,
    block_index: u32,
    /// The block's skip-index ts bounds, as stored: an empty block reads 0
    /// for both, and nothing here checks `min_ts <= max_ts`.
    min_ts: i64,
    max_ts: i64,
    /// The block's skip-index stream ref bounds, as stored.
    min_stream_ref: u32,
    max_stream_ref: u32,
}

/// A pruned scan that has not decoded anything yet: the surviving block list,
/// the directories needed to rebuild records, and the resolved column filter.
///
/// [`RlogReader::scan_pruned`] is this type drained in a loop. The point of
/// exposing it is that a caller can drain it *incrementally* and drop each
/// block's records before asking for the next, which is what bounds the SQL
/// logs scan's peak memory to one block rather than one partition (ADR-0087).
///
/// It owns everything it needs (the two directories are shared out of the
/// reader by `Arc`), so it does not borrow the object bytes. The bytes are supplied per
/// call instead, which lets the caller hold them however it likes -- an owned
/// `Bytes` from a cache hit, say -- without a self-referential struct.
pub struct BlockScan {
    stream_dir: Arc<StreamDir>,
    field_dir: Arc<FieldDir>,
    plans: Vec<ColumnPlan>,
    /// `None` decodes every column (see [`ColumnSelection::resolve`]). Column
    /// ids are self-generated and dense (docs on [`ColumnIdSet`]), so this
    /// re-collects `resolve`'s std `HashSet<u32>` into the crate's faster set
    /// rather than paying SipHash on every page of every block decoded.
    columns: Option<Arc<ColumnIdSet>>,
    /// The exact content filter, its arms resolved against the directories
    /// once per scan and evaluated per decoded block ([`block_survivors`]).
    arms: Vec<Arm>,
    /// The `Str` columns a [`Predicate::Contains`] arm tests, whose
    /// dictionaries get the survivor-only values build
    /// ([`build_survivor_values`]) rather than the eager one.
    deferred: Vec<u32>,
    blocks: Vec<BlockLoc>,
    /// The object's shared decoded PAGE_DIR. One [`Arc`] copy per scan, cloned
    /// from the reader, through which [`Self::decode_block`] resolves each
    /// survivor's pages at decode time. This is what keeps the pruned survivor
    /// list proportional to the surviving-block count rather than to blocks
    /// times pages-per-block (issue #760).
    page_dir: Arc<PageDir>,
    /// Absolute offset of the BLOCKS section, added to the PAGE_DIR-relative
    /// page offsets when a block is resolved at decode time.
    blocks_offset: u64,
    next: usize,
    stats: ScanStats,
    /// The block [`Self::decode_block`] most recently decoded, held only for as
    /// long as one of the two exits is reading it. Dropped at the start of the
    /// next decode, and dropped by [`Self::next_block`] before it returns, so
    /// the row path holds exactly one block's decoded columns at a time as it
    /// did before the columnar exit existed (ADR-0087 decision 2).
    current: Option<DecodedBlock>,
    /// Row positions of [`Self::current`] that matched `content`, ascending.
    surviving: Vec<usize>,
    /// The current row group's decoded dictionaries, shared by its blocks.
    dicts: DictCache,
    /// Per-arm work over a shared dictionary, reused by the blocks of its row
    /// group.
    dict_memo: DictArmMemo,
    /// The decoded-column cache the columnar exit reads and fills, `None`
    /// when the process runs without one (ADR-3326).
    decoded_cache: Option<DecodedCacheAttach>,
    /// Column ids of [`Self::current`] served from the decoded-column cache.
    served: Vec<u32>,
    /// The cache entries [`Self::current`] shares buffers with, served or
    /// admitted. Holding them keeps their reservations charged and keeps the
    /// pressure evictor off them until the block is released.
    pins: Vec<Arc<DecodedEntry>>,
}

impl BlockScan {
    /// Reads and fills `cache` on the columnar exit from the next decode on.
    /// The row exit never touches it.
    pub fn attach_decoded_cache(&mut self, cache: DecodedCacheAttach) {
        self.decoded_cache = Some(cache);
    }

    /// Column ids of the block the columnar exit last returned that were
    /// served from the decoded-column cache rather than decoded.
    pub fn served_columns(&self) -> &[u32] {
        &self.served
    }

    /// Pruning counters. `blocks_total`/`blocks_after_*` are final from
    /// construction; `blocks_scanned`, `pages_decoded`, and `pages_skipped`
    /// grow as blocks are drained, so read this after the last
    /// [`Self::next_block`] to get the whole scan's figures.
    pub fn stats(&self) -> ScanStats {
        self.stats
    }

    /// Surviving blocks not yet decoded.
    pub fn remaining_blocks(&self) -> usize {
        self.blocks.len().saturating_sub(self.next)
    }

    /// The object's decoded PAGE_DIR, shared via the same [`Arc`] every
    /// reader opened from one [`SegmentDirectories`] holds (ADR-2414
    /// decision A1). A caller sizing the read gate's job from this scan's
    /// segment reads the directory here instead of decoding PAGE_DIR again.
    pub fn page_dir(&self) -> &Arc<PageDir> {
        &self.page_dir
    }

    /// The whole-object block index of every surviving block, in the order
    /// [`Self::next_block`] drains them. A caller grouping survivors into
    /// row groups (PAGE_DIR's `groups[i].block_count` boundaries, ADR-2414
    /// decision A1) needs the real block index, not the ordinal position
    /// [`RlogReader::scan_blocks_subset`]'s `indices` addresses.
    pub fn survivor_block_indices(&self) -> Vec<usize> {
        self.blocks.iter().map(|b| b.block_index as usize).collect()
    }

    /// The whole-object block index of the block the next call to
    /// [`Self::next_block`] or [`Self::next_block_columnar`] will decode, or
    /// `None` once the cursor is exhausted.
    ///
    /// Read before the decode call, this names the block the cursor itself is
    /// about to yield, so a caller stamping a row address does not count
    /// blocks in a list of its own that can drift from this cursor's order.
    pub fn next_block_index(&self) -> Option<usize> {
        self.blocks.get(self.next).map(|b| b.block_index as usize)
    }

    /// The skip index's `(min_ts, max_ts)` for the block the next decode call
    /// would decode, or `None` once the cursor is exhausted. The bounds are
    /// the stored ones: a caller must treat `min_ts > max_ts` as no bound.
    pub fn next_block_ts_bounds(&self) -> Option<(i64, i64)> {
        self.blocks.get(self.next).map(|b| (b.min_ts, b.max_ts))
    }

    /// Move the cursor past the next surviving block without reading or
    /// decoding any of it, so it is not counted in `blocks_scanned`. Returns
    /// `false`, and does nothing, once the cursor is exhausted.
    ///
    /// The previously decoded block, if any, stays held until the next decode
    /// call releases it, exactly as if this block had not been there.
    pub fn skip_next_block(&mut self) -> bool {
        if self.next >= self.blocks.len() {
            return false;
        }
        self.next += 1;
        true
    }

    /// Decode the next surviving block and return the rows of it that match the
    /// exact filter, or `None` once every surviving block has been decoded.
    ///
    /// `object_bytes` MUST be the RLOG object the [`RlogReader`] this cursor
    /// came from was opened on, or a [`ByteSource`] over it: block extents are
    /// absolute offsets into it. A block whose extent falls outside the object
    /// is a typed `Corrupted` error, and one whose pages the source does not
    /// hold is [`LogSegError::Unplaced`], never a panic.
    ///
    /// Returning `Some(vec![])` is normal and distinct from `None`: a block can
    /// survive pruning and still have no row matching the exact filter. Only
    /// `None` means the scan is finished.
    pub fn next_block<S: ByteSource + ?Sized>(
        &mut self,
        object_bytes: &S,
    ) -> Result<Option<Vec<LogRecord>>, LogSegError> {
        if !self.decode_block(object_bytes, false)? {
            return Ok(None);
        }
        let Some(decoded) = self.current.take() else {
            return Err(LogSegError::Corrupted("block not decoded".into()));
        };
        let strict = self.columns.is_none();
        let mut out = Vec::with_capacity(self.surviving.len());
        for &row in &self.surviving {
            out.push(rebuild_record_projected(
                &self.stream_dir,
                &self.field_dir,
                &decoded,
                row,
                strict,
            )?);
        }
        self.surviving.clear();
        Ok(Some(out))
    }

    /// Decode the next surviving block and return a borrowed columnar view of
    /// the rows of it that match the exact filter, or `None` once every
    /// surviving block has been decoded (ADR-0099 decision 1).
    ///
    /// This is the second exit next to [`Self::next_block`], over the same
    /// decode primitive: the view's surviving rows are exactly the rows
    /// `next_block` would have returned records for, in the same order. What
    /// differs is that nothing is rebuilt -- no `String`, no cloned STREAM_DIR
    /// blob, no per-attribute key clone -- so a caller that is about to build
    /// columnar output does not pay for a row form first.
    ///
    /// `object_bytes` has the same contract as [`Self::next_block`]'s, and the
    /// same malformed-block cases are the same typed `Corrupted` errors, never
    /// panics. Two of them are checked here rather than while rebuilding a
    /// record: every surviving row must have a `ts` and a `stream_ref` that
    /// resolves to a STREAM_DIR entry. The row path rejects both while building
    /// each record; this exit builds nothing, so it checks them up front rather
    /// than handing out a view whose `ts` and stream identity read as absent.
    ///
    /// The returned view borrows this cursor, so it must be dropped before the
    /// next call. The decoded block is released on the next call to either
    /// exit.
    pub fn next_block_columnar<S: ByteSource + ?Sized>(
        &mut self,
        object_bytes: &S,
    ) -> Result<Option<ColumnarBlockView<'_>>, LogSegError> {
        if !self.decode_block(object_bytes, true)? {
            return Ok(None);
        }
        let Some(decoded) = self.current.as_ref() else {
            return Err(LogSegError::Corrupted("block not decoded".into()));
        };
        // Resolve stream_ref and ts once for the whole block, not once per
        // surviving row (#875): the per-row body then only indexes the resolved
        // slices, and the error text stays identical to the per-cell `i64_at`.
        let stream_refs = decoded.i64_column(COL_STREAM_REF);
        let ts = decoded.i64_column(COL_TS);
        let entries = self.stream_dir.entries();
        for &row in &self.surviving {
            let raw = stream_refs.and_then(|c| c.get(row)).ok_or_else(|| {
                LogSegError::Corrupted(format!("missing i64 col {COL_STREAM_REF}"))
            })?;
            let sref = u32::try_from(raw)
                .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
            if entries.get(sref as usize).is_none() {
                return Err(LogSegError::Corrupted("stream_ref out of range".into()));
            }
            ts.and_then(|c| c.get(row))
                .ok_or_else(|| LogSegError::Corrupted(format!("missing i64 col {COL_TS}")))?;
        }
        Ok(Some(
            ColumnarBlockView::new(&self.stream_dir, &self.field_dir, decoded, &self.surviving)
                .with_served(&self.served)
                .with_pins(&self.pins)
                .with_selected(self.columns.as_deref()),
        ))
    }

    /// Decode the next surviving block and hand it out owned, with the rows of
    /// it that match the exact filter, or `None` once every surviving block has
    /// been decoded (ADR-2773 decision 4).
    ///
    /// A third exit over the same decode primitive: the [`RowBlock`]'s rows are
    /// exactly the rows [`Self::next_block`] would have rebuilt records for, in
    /// the same order, and nothing is rebuilt. Every surviving row is checked
    /// up front for each fault `next_block` reports while rebuilding a record,
    /// with the same typed `Corrupted` error, except a corrupt `attrs_raw`
    /// cell, which the caller sees when it decodes the cell
    /// ([`ColumnarBlockView::decode_attrs_raw_into`]). A block that would
    /// have failed `next_block` therefore fails here, before a caller builds
    /// anything from it.
    ///
    /// Unlike the columnar exit the block is moved out, so the cursor holds
    /// nothing while the caller drains it, as after [`Self::next_block`].
    pub fn next_row_block<S: ByteSource + ?Sized>(
        &mut self,
        object_bytes: &S,
    ) -> Result<Option<RowBlock>, LogSegError> {
        if !self.decode_block(object_bytes, false)? {
            return Ok(None);
        }
        let Some(block) = self.current.take() else {
            return Err(LogSegError::Corrupted("block not decoded".into()));
        };
        let rows = std::mem::take(&mut self.surviving);
        let strict = self.columns.is_none();
        for &row in &rows {
            check_row(&self.stream_dir, &block, row, strict)?;
        }
        Ok(Some(RowBlock {
            stream_dir: Arc::clone(&self.stream_dir),
            field_dir: Arc::clone(&self.field_dir),
            block,
            rows,
            columns: self.columns.clone(),
        }))
    }

    /// The decode primitive both exits run on: locate the next surviving block,
    /// decode its selected columns, account for its pages, and evaluate the
    /// exact content predicate into [`Self::surviving`].
    ///
    /// `Ok(false)` means the cursor is exhausted and nothing was decoded.
    /// `Ok(true)` leaves the decoded block in [`Self::current`] and its
    /// surviving row positions, ascending, in [`Self::surviving`].
    ///
    /// Having one primitive is what keeps the two exits from drifting: the
    /// surviving row set is computed once, by one predicate evaluation, so a
    /// columnar view cannot disagree with the records `next_block` would have
    /// produced for the same block.
    ///
    /// Only the columnar exit (`columnar`) reads and fills the decoded-column
    /// cache (ADR-3326 decision 1): an eligible column found there is seeded
    /// into the block and its pages are neither read nor decoded; a missed one
    /// is offered to the cache after the decode, before any survivor
    /// narrowing. Every projected column is eligible when the attach's
    /// [`serve_deferred`](DecodedCacheAttach::serve_deferred) verdict is set;
    /// otherwise a column deferred by a Contains arm is not, and is never
    /// looked up or offered (ADR-3326, serve-if-fits amendment). A missed
    /// column the cache would admit
    /// ([`would_admit`](crate::decoded_cache::DecodedColumnCache::would_admit))
    /// is decoded validated: a plain `Str` attribute page is UTF-8 validated
    /// whole, since the cache keeps that validation for every later hit
    /// (ADR-3326 decision 5), and a deferred column's dictionary is built
    /// validated rather than unvalidated. Every other plain column, a
    /// non-interactive first touch included, is validated per cell by its
    /// reader, and every other deferred dictionary is built unvalidated, which
    /// `offer` refuses.
    fn decode_block<S: ByteSource + ?Sized>(
        &mut self,
        object_bytes: &S,
        columnar: bool,
    ) -> Result<bool, LogSegError> {
        // Release the previous block before decoding the next, so peak resident
        // decoded memory stays one block rather than two.
        self.current = None;
        self.surviving.clear();
        self.served.clear();
        self.pins.clear();
        let cache = if columnar {
            self.decoded_cache.as_ref()
        } else {
            None
        };

        let Some(loc) = self.blocks.get(self.next).cloned() else {
            return Ok(false);
        };
        self.next += 1;
        // Resolve the block's pages now, from the shared PAGE_DIR, rather than
        // from a per-block list built at scan time (issue #760). `block_pages`
        // returns offsets relative to the BLOCKS section; shift them to
        // absolute object offsets, exactly what the scan-time build produced,
        // so the decode is byte-identical.
        let (pages, dict_pages) = located_block_pages(
            &self.page_dir,
            self.blocks_offset,
            loc.block_index,
            &mut self.dicts,
        )?;
        let mut cached: Vec<(u32, CachedColumn)> = Vec::new();
        let mut missed: Vec<u32> = Vec::new();
        if let Some(attach) = cache {
            // The plan pass's verdict (ADR-3326, serve-if-fits amendment).
            let serve_deferred = attach.serve_deferred;
            for p in &pages {
                let cid = p.desc.column_id;
                let projected = self.columns.as_ref().is_none_or(|s| s.contains(&cid));
                if !projected
                    || (!serve_deferred && self.deferred.contains(&cid))
                    || self.served.contains(&cid)
                    || missed.contains(&cid)
                {
                    continue;
                }
                let key = attach.key(loc.block_index, cid);
                match attach
                    .cache
                    .lookup(&key, loc.record_count, &attach.counters)
                {
                    Some(entry) => {
                        cached.push((cid, entry.column().clone()));
                        self.served.push(cid);
                        self.pins.push(entry);
                    }
                    None => missed.push(cid),
                }
            }
        }
        let validate: Vec<u32> = match cache {
            Some(attach) => missed
                .iter()
                .copied()
                .filter(|&cid| {
                    attach
                        .cache
                        .would_admit(&attach.key(loc.block_index, cid), attach.intent)
                })
                .collect(),
            None => Vec::new(),
        };
        // A deferred column is in `validate` only when the scan serves its
        // deferred columns; it is then decoded validated, for the cache.
        let decode_deferred: Vec<u32> = self
            .deferred
            .iter()
            .copied()
            .filter(|cid| !validate.contains(cid))
            .collect();
        let mut decoded = decode_v4_block_with(
            |p: &PageLoc| source_extent(object_bytes, p.offset, p.desc.len, "page"),
            loc.record_count,
            loc.crc32c,
            &pages,
            &dict_pages,
            &mut self.dicts,
            &decode_deferred,
            &validate,
            &cached,
            &self.plans,
            self.columns.as_deref(),
        )?;
        drop(cached);
        if let Some(attach) = cache {
            for &cid in &missed {
                if let Some(col) = decoded.cached_column(cid)
                    && let Some(entry) = attach.cache.offer(
                        attach.key(loc.block_index, cid),
                        &col,
                        attach.intent,
                        &attach.counters,
                    )
                {
                    self.pins.push(entry);
                }
            }
        }
        self.stats.str_cells_validated = self
            .stats
            .str_cells_validated
            .saturating_add(decoded.str_cells_validated());
        self.stats.blocks_scanned += 1;
        self.stats.pages_decoded += decoded.pages_decoded() as u64;
        self.stats.int_values_buffers += decoded.int_values_buffers() as u64;
        self.stats.pages_skipped += decoded.pages_skipped() as u64;
        self.stats.page_bytes_fetched = self
            .stats
            .page_bytes_fetched
            .saturating_add(decoded.page_bytes_fetched());
        self.stats.page_bytes_decoded = self
            .stats
            .page_bytes_decoded
            .saturating_add(decoded.page_bytes_decoded());
        self.stats.decompressed_bytes = self
            .stats
            .decompressed_bytes
            .saturating_add(decoded.decompressed_bytes());

        block_survivors(
            &self.stream_dir,
            &self.field_dir,
            &self.arms,
            &loc,
            &decoded,
            &mut self.dict_memo,
            &mut self.stats,
            &mut self.surviving,
        )?;
        build_survivor_values(
            &self.deferred,
            &mut decoded,
            &self.surviving,
            &mut self.served,
            &mut self.dict_memo,
            &mut self.stats,
        )?;
        self.current = Some(decoded);
        Ok(true)
    }
}

/// One decoded block, owned, with the rows of it that matched the scan's
/// exact filter ([`BlockScan::next_row_block`]). Read through
/// [`Self::view`], the same columnar view [`BlockScan::next_block_columnar`]
/// hands out, or through [`Self::view_over`] for a subset of the rows.
pub struct RowBlock {
    stream_dir: Arc<StreamDir>,
    field_dir: Arc<FieldDir>,
    block: DecodedBlock,
    /// Block row positions of the surviving rows, ascending.
    rows: Vec<usize>,
    /// The column ids the scan decoded, `None` for all. With a subset
    /// [`Self::gather`] would read a skipped column as absent.
    columns: Option<Arc<ColumnIdSet>>,
}

impl std::fmt::Debug for RowBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowBlock")
            .field("record_count", &self.block.record_count())
            .field("rows", &self.rows.len())
            .finish()
    }
}

impl RowBlock {
    /// A view of every surviving row, surviving row `i` at index `i`.
    pub fn view(&self) -> ColumnarBlockView<'_> {
        self.view_over(&self.rows)
    }

    /// A view of the block rows `rows` only, row `rows[i]` at index `i`.
    /// `rows` holds block row positions, ascending, taken from
    /// [`Self::rows`]; a position past the block reads as absent in every
    /// column.
    pub fn view_over<'a>(&'a self, rows: &'a [usize]) -> ColumnarBlockView<'a> {
        ColumnarBlockView::new(&self.stream_dir, &self.field_dir, &self.block, rows)
            .with_selected(self.columns.as_deref())
    }

    /// Block row positions of the surviving rows, ascending.
    pub fn rows(&self) -> &[usize] {
        &self.rows
    }

    /// The surviving rows `range` (indexes into [`Self::rows`]) as a
    /// [`ColumnarLogBatch`], in order, built without a [`LogRecord`] per row.
    ///
    /// The batch equals [`ColumnarLogBatch::from_records`] over the records
    /// [`BlockScan::next_block`] would return for those rows, except that a
    /// dynamic `Str` or `Bytes` column the block holds in dictionary form
    /// carries a [`StrColumnDict`](crate::StrColumnDict) in
    /// `dyn_col_dicts`, narrowed to the entries the rows reference. Holds
    /// only the streams and dynamic columns the rows use.
    ///
    /// Refused with [`LogSegError::LimitExceeded`] on a block from a scan
    /// that decoded a column subset, and for a range past [`Self::len`].
    pub fn gather(
        &self,
        range: std::ops::Range<usize>,
    ) -> Result<crate::ColumnarLogBatch, LogSegError> {
        if self.columns.is_some() {
            return Err(LogSegError::LimitExceeded(
                "gather needs a block decoded with every column".into(),
            ));
        }
        let rows = self.rows.get(range.clone()).ok_or_else(|| {
            LogSegError::LimitExceeded(format!(
                "gather range {range:?} past {} surviving rows",
                self.rows.len()
            ))
        })?;
        crate::gather::gather_rows(&self.stream_dir, &self.field_dir, &self.block, rows)
    }

    /// How many rows survived the exact filter.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether no row survived the exact filter.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The heap bytes the decoded block holds resident, the whole block and
    /// not only the surviving rows ([`ColumnarBlockView::decoded_bytes`]).
    pub fn decoded_bytes(&self) -> usize {
        self.block.decoded_heap_bytes()
    }
}

/// Every fault [`rebuild_record_projected`] reports for `row` other than a
/// corrupt `attrs_raw` cell, as the same error, without building the record.
fn check_row(
    stream_dir: &StreamDir,
    block: &DecodedBlock,
    row: usize,
    strict: bool,
) -> Result<(), LogSegError> {
    let sref = u32::try_from(i64_at(block, COL_STREAM_REF, row)?)
        .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
    if stream_dir.entries().get(sref as usize).is_none() {
        return Err(LogSegError::Corrupted("stream_ref out of range".into()));
    }
    for col in [COL_SEVERITY_TEXT, COL_BODY] {
        if let Some(bytes) = block.str_at(col, row) {
            std::str::from_utf8(bytes)
                .map_err(|_| LogSegError::Corrupted("value not utf-8".into()))?;
        }
    }
    for (col, width, what) in [
        (COL_TRACE_ID, 16, "trace_id width"),
        (COL_SPAN_ID, 8, "span_id width"),
    ] {
        if let Some(Some(id)) = block.fixed_col(col).and_then(|c| c.get(row))
            && id.len() != width
        {
            return Err(LogSegError::Corrupted(what.into()));
        }
    }
    i64_at(block, COL_TS, row)?;
    for col in [COL_OBSERVED_TS, COL_SEVERITY_NUM, COL_FLAGS] {
        i64_projected(block, col, row, strict)?;
    }
    Ok(())
}

/// The survivor-only values build: each `deferred` column held in dictionary
/// form gets a dictionary of its own, holding only the entries `surviving`
/// rows reference, each validated at most once per dictionary (through the
/// memo the contains kernel validated through), and every other row of the
/// column reads as absent. A validated dictionary, served from the decoded
/// cache or decoded for it, is narrowed too and validates nothing. The
/// dictionary it replaces stays where it was; nothing here touches the row
/// group cache or a cache entry. A narrowed column leaves `served`, so the
/// block is charged for the copy it now owns.
fn build_survivor_values(
    deferred: &[u32],
    block: &mut DecodedBlock,
    surviving: &[usize],
    served: &mut Vec<u32>,
    memo: &mut DictArmMemo,
    stats: &mut ScanStats,
) -> Result<(), LogSegError> {
    for &col in deferred {
        let Some(StrColumn::Dict(d)) = block.str_column_mut(col) else {
            continue;
        };
        let values = Arc::clone(d.values());
        let used = d.entries_used_by(surviving);
        let built = texts_slot(&mut memo.texts, col, &values).build(
            &values,
            &used,
            &mut stats.str_cells_validated,
        )?;
        d.restrict_to(Arc::new(built), surviving);
        served.retain(|&c| c != col);
    }
    Ok(())
}

/// Reads and decodes one version-4 block, given its pages located through
/// PAGE_DIR (ADR-0699 decisions 1 and 2).
///
/// Every page whose column the projection keeps is checksum-verified against
/// its own PAGE_DIR `crc32c` before it is decompressed, so a page-subset read
/// verifies every byte it goes on to interpret without touching the rest of the
/// block. A page whose column the projection drops is never read at all: under
/// version 3 its stored bytes were inside the block extent already fetched and
/// were merely walked past, here they are simply not addressed.
///
/// When the projection keeps everything, the block's SKIP_IDX level-0 crc is
/// verified too, over the concatenation of the pages in `column_id` order,
/// which is what a whole-block read assembles. That is a check on PAGE_DIR's
/// placement claim, not a duplicate of the per-page checks: it fails if the
/// directory pointed at the right bytes in the wrong order, or at another
/// block's pages.
/// `bytes` need not be the whole object: `base` is the absolute offset its
/// first byte sits at, so a caller holding one fetched range passes that
/// range's start and a whole-object caller passes 0. A caller decoding
/// several blocks of one row group passes the same `dicts` to each, so each
/// dictionary page is decoded once per chunk rather than once per block.
#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_v4_block(
    bytes: &[u8],
    base: u64,
    record_count: usize,
    block_crc32c: u32,
    pages: &[PageLoc],
    dict_pages: &[PageLoc],
    dicts: &mut DictCache,
    plans: &[ColumnPlan],
    columns: Option<&ColumnIdSet>,
) -> Result<DecodedBlock, LogSegError> {
    let page = |p: &PageLoc| {
        let rel = p
            .offset
            .checked_sub(base)
            .ok_or_else(|| LogSegError::Corrupted("page before fetched range".into()))?;
        source_extent(bytes, rel, p.desc.len, "page")
    };
    decode_v4_block_with(
        page,
        record_count,
        block_crc32c,
        pages,
        dict_pages,
        dicts,
        &[],
        &[],
        &[],
        plans,
        columns,
    )
}

/// Block `block`'s pages and the row group dictionary pages they need, each
/// with its offset shifted from BLOCKS-relative to absolute in the object.
/// `dicts` is readied for the block, so the decode that follows shares the
/// dictionaries already decoded for its row group and no other.
pub(crate) fn located_block_pages(
    page_dir: &PageDir,
    blocks_offset: u64,
    block: u32,
    dicts: &mut DictCache,
) -> Result<(Vec<PageLoc>, Vec<PageLoc>), LogSegError> {
    dicts.enter_block(page_dir, block);
    let mut pages = page_dir
        .block_pages(block)
        .ok_or_else(|| LogSegError::Corrupted("block not in page_dir".into()))?;
    let mut dict_pages = page_dir
        .block_dict_pages(block)
        .ok_or_else(|| LogSegError::Corrupted("block not in page_dir".into()))?;
    for p in pages.iter_mut().chain(dict_pages.iter_mut()) {
        p.offset = blocks_offset
            .checked_add(p.offset)
            .ok_or_else(|| LogSegError::Corrupted("page offset overflow".into()))?;
    }
    Ok((pages, dict_pages))
}

/// Row group dictionaries (tag-12 pages) already verified and decoded, so the
/// blocks of one column chunk share one decode (ADR-2135 decision 6).
///
/// Keyed by the dictionary page's `(offset, column_id)`. That page leads its
/// chunk, so its offset is the chunk's, and no two chunks share one. The cache
/// holds one row group at a time: [`Self::enter_block`] empties it when a
/// block of another group comes up, so residency stays one group's
/// dictionaries however many groups a scan crosses. Only a successful decode
/// is stored, so a corrupt dictionary still fails every block of its chunk.
///
/// A column a `LIKE` contains arm tests is decoded
/// [unvalidated](DictValues::unvalidated) and kept apart, in `raw`, so a
/// reader of `entries` never meets a dictionary whose entries were not all
/// validated, and the survivor-only build ([`build_survivor_values`]) never
/// writes into either list. The exception is a block of a scan that serves its
/// deferred columns whose column the decoded cache would admit
/// ([`BlockScan::decode_block`]'s `validate` list): that decode is validated
/// and its dictionary is in `entries`. A group whose blocks differ on that
/// holds both, each decoded once.
#[derive(Debug, Default)]
pub(crate) struct DictCache {
    group: Option<u32>,
    entries: Vec<(DictKey, Arc<DictValues>)>,
    raw: Vec<(DictKey, Arc<DictValues>)>,
}

/// A dictionary page's `(offset, column_id)`.
type DictKey = (u64, u32);

impl DictCache {
    /// Prepares the cache for whole-object block index `block`: entries of
    /// any other row group are dropped.
    pub(crate) fn enter_block(&mut self, page_dir: &PageDir, block: u32) {
        let group = page_dir.locate_block(block).map(|(g, _)| g.first_block);
        if group != self.group || group.is_none() {
            self.entries.clear();
            self.raw.clear();
            self.group = group;
        }
    }

    /// The dictionary for `key`: the unvalidated one when `deferred`, the
    /// shared validated one otherwise.
    fn get(&self, key: DictKey, deferred: bool) -> Option<&Arc<DictValues>> {
        let entries = if deferred { &self.raw } else { &self.entries };
        entries.iter().find(|(k, _)| *k == key).map(|(_, d)| d)
    }
}

#[cfg(test)]
thread_local! {
    /// Dictionary pages `decode_v4_block_with` has decoded on this thread.
    static DICT_PAGE_DECODES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// [`ContainsNeedle`]s built on this thread.
    static NEEDLES_BUILT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Dictionary pages decoded on this thread so far, for tests that pin one
/// decode per chunk.
#[cfg(test)]
pub(crate) fn dict_page_decodes() -> u64 {
    DICT_PAGE_DECODES.with(std::cell::Cell::get)
}

/// [`decode_v4_block`] with each kept page's stored bytes supplied by `page`,
/// which is only called for a page the projection keeps.
///
/// `dict_pages` are the row group dictionary pages of the block's column
/// chunks (ADR-2135 decision 6). Each one whose column the projection keeps is
/// checksum-verified against its own PAGE_DIR crc and decoded before any of
/// the block's pages is, on the whole-block and the subset path alike, so a
/// corrupt dictionary fails every block of its chunk. It belongs to the
/// chunk rather than the block, so the block crc does not cover it.
///
/// A dictionary already in `dicts` is reused rather than fetched through
/// `page`, verified and decoded again. The block is charged for it exactly as
/// if it had been (one decoded page, its stored and decompressed lengths), so
/// [`ScanStats`] figures do not depend on which block of a chunk came first.
/// [`located_block_pages`] readies `dicts` for the block.
///
/// A dictionary, row group or per-block, of a column in `deferred` is left
/// [unvalidated](DictValues::unvalidated) for the scan's survivor-only build;
/// every other one is validated in full and counted in the block's
/// [`DecodedBlock::str_cells_validated`]. A plain `Str` attribute page is
/// validated at decode, and counted there, only when its column is in
/// `validate`: the missed columns the columnar exit's decoded-column cache
/// will admit (`DecodedColumnCache::would_admit`).
#[allow(clippy::too_many_arguments)]
fn decode_v4_block_with<'s>(
    page: impl Fn(&PageLoc) -> Result<Cow<'s, [u8]>, LogSegError>,
    record_count: usize,
    block_crc32c: u32,
    pages: &[PageLoc],
    dict_pages: &[PageLoc],
    dicts: &mut DictCache,
    deferred: &[u32],
    validate: &[u32],
    cached: &[(u32, CachedColumn)],
    plans: &[ColumnPlan],
    columns: Option<&ColumnIdSet>,
) -> Result<DecodedBlock, LogSegError> {
    // A cached column's pages, and its row group dictionary page, are left
    // unread like a projected-away column's; the decode installs the cached
    // column instead.
    let wanted = |cid: u32| {
        let projected = match columns {
            None => true,
            Some(set) => set.contains(&cid),
        };
        projected && !cached.iter().any(|(c, _)| *c == cid)
    };
    let mut descs: Vec<crate::page::PageDesc> = Vec::with_capacity(pages.len());
    let mut page_bytes: Vec<Option<Vec<u8>>> = Vec::with_capacity(pages.len());
    let mut counters = PageCounters::default();
    let mut validated = 0u64;
    for p in dict_pages {
        counters.bytes_fetched = counters.bytes_fetched.saturating_add(p.desc.len);
        let key = (p.offset, p.desc.column_id);
        if !wanted(p.desc.column_id) {
            counters.skipped += 1;
            continue;
        }
        let defer = deferred.contains(&p.desc.column_id);
        if dicts.get(key, defer).is_some() {
            if p.desc.comp == crate::page::COMP_ZSTD {
                counters.decompressed_bytes = counters
                    .decompressed_bytes
                    .saturating_add(p.desc.uncomp_len);
            }
            counters.decoded += 1;
            counters.bytes_decoded = counters.bytes_decoded.saturating_add(p.desc.len);
            continue;
        }
        let stored = page(p)?;
        let produced = verify_and_read(&stored, p, &mut counters)?;
        let decoded = decode_dict_page(&produced)?;
        #[cfg(test)]
        DICT_PAGE_DECODES.with(|n| n.set(n.get() + 1));
        if defer {
            dicts
                .raw
                .push((key, Arc::new(DictValues::unvalidated(&decoded)?)));
        } else {
            let values = DictValues::from_entries(&decoded)?;
            validated += decoded.len() as u64;
            dicts.entries.push((key, Arc::new(values)));
        }
    }
    let mut block_crc = 0u32;
    let mut all_read = true;
    for p in pages {
        counters.bytes_fetched = counters.bytes_fetched.saturating_add(p.desc.len);
        descs.push(p.desc);
        if !wanted(p.desc.column_id) {
            counters.skipped += 1;
            all_read = false;
            page_bytes.push(None);
            continue;
        }
        let stored = page(p)?;
        block_crc = crc32c::crc32c_append(block_crc, &stored);
        page_bytes.push(Some(verify_and_read(&stored, p, &mut counters)?));
    }
    if all_read && block_crc != block_crc32c {
        return Err(LogSegError::Corrupted("block crc mismatch".into()));
    }
    let dicts: Vec<(u32, &Arc<DictValues>)> = dict_pages
        .iter()
        .filter(|p| wanted(p.desc.column_id))
        .map(|p| {
            dicts
                .get(
                    (p.offset, p.desc.column_id),
                    deferred.contains(&p.desc.column_id),
                )
                .map(|d| (p.desc.column_id, d))
                .ok_or_else(|| {
                    LogSegError::Corrupted(format!(
                        "dictionary for column {} not decoded",
                        p.desc.column_id
                    ))
                })
        })
        .collect::<Result<_, _>>()?;
    let mut block = read_block_pages_with_shared_dicts(
        record_count,
        &descs,
        &page_bytes,
        &dicts,
        deferred,
        validate,
        cached,
        plans,
        counters,
    )?;
    block.add_str_cells_validated(validated);
    Ok(block)
}

/// Checks one kept page's stored bytes against its PAGE_DIR crc, then
/// decompresses them, counting the page as decoded.
fn verify_and_read(
    stored: &[u8],
    p: &PageLoc,
    counters: &mut PageCounters,
) -> Result<Vec<u8>, LogSegError> {
    if crc32c::crc32c(stored) != p.crc32c {
        return Err(LogSegError::Corrupted(format!(
            "page crc mismatch for column {}",
            p.desc.column_id
        )));
    }
    let produced = read_page(stored, &p.desc, DEFAULT_MAX_UNCOMP)?;
    // Only a zstd page was decompressed; count what it actually produced
    // (equal to `uncomp_len` for a valid page, which `read_page` already
    // checked). A raw page was copied, not decompressed (issue #1401).
    if p.desc.comp == crate::page::COMP_ZSTD {
        counters.decompressed_bytes = counters
            .decompressed_bytes
            .saturating_add(produced.len() as u64);
    }
    counters.decoded += 1;
    counters.bytes_decoded = counters.bytes_decoded.saturating_add(p.desc.len);
    Ok(produced)
}

// --- per-block evaluation (ADR-2773 decision D2) ----------------------------

/// The tokenized query of a `HasWord`, `AnyHasWord` or `HasWordTree` arm,
/// built once per scan.
#[derive(Clone, Debug)]
enum WordQuery {
    One(PhraseMatcher),
    Any(AnyPhraseMatcher),
    Tree(WordTreeMatcher),
}

impl WordQuery {
    fn matches(&self, value: &[u8]) -> bool {
        match self {
            WordQuery::One(m) => m.matches(value),
            WordQuery::Any(m) => m.matches(value),
            WordQuery::Tree(m) => m.matches(value),
        }
    }
}

/// One arm of the exact content predicate, resolved against the object's
/// STREAM_DIR and FIELD_DIR once per scan.
#[derive(Clone, Debug)]
enum Arm {
    /// `TsRange`, inclusive at both ends.
    Ts {
        min: i64,
        max: i64,
    },
    /// `StreamIn`, as the sorted, deduplicated stream refs its ids resolve to.
    /// An id this object has no stream for matches no row, so it has no ref.
    Stream {
        refs: Vec<u32>,
    },
    /// Equality on a string or bytes column (plain or dictionary pages).
    BytesEq {
        col: u32,
        target: Vec<u8>,
    },
    I64Eq {
        col: u32,
        target: i64,
    },
    /// Equality on an f64 column by bit pattern.
    F64Eq {
        col: u32,
        bits: u64,
    },
    BoolEq {
        col: u32,
        target: bool,
    },
    /// `HasWord`, `AnyHasWord` or `HasWordTree` on a string column, its query tokenized once
    /// per scan, with its page-level byte pre-check ([`word_precheck`]).
    Word {
        col: u32,
        matcher: WordQuery,
        precheck: Option<WordPrecheck>,
    },
    /// `Contains` on attribute `key`: `col` is its FIELD_DIR `Str` column, if
    /// any, and `others` its columns of every other type, whose present cell
    /// keeps a row whatever the test says.
    Contains {
        col: Option<u32>,
        others: Vec<(u32, FieldType)>,
        key: String,
        needle: Box<ContainsNeedle>,
        negated: bool,
    },
    /// `BodyMatch`, compiled once per statement.
    Body(BodyMatch),
    /// An `Equals` that no row can satisfy (`body` against a non-string).
    Never,
    /// An attribute arm whose field has no FIELD_DIR column of the type the
    /// value resolves to: evaluated per row against `attrs_raw`.
    Overflow(Predicate),
    /// `HasWord`, `AnyHasWord` or `HasWordTree` on attribute `name` with no FIELD_DIR `Str`
    /// column: evaluated per row against `attrs_raw`, with its query tokenized
    /// once per scan.
    OverflowWord {
        name: String,
        matcher: WordQuery,
    },
    /// A body-path arm on an object without the column of its path and type:
    /// evaluated per row against the body text.
    BodyText(Predicate),
}

/// The body path an exact arm reads and the type it reads it at, `None` for an
/// arm on any other field.
fn body_path_read(arm: &Predicate) -> Option<(&FieldSel, FieldType)> {
    let (field, ty) = match arm {
        Predicate::HasWord { field, .. }
        | Predicate::AnyHasWord { field, .. }
        | Predicate::HasWordTree { field, .. } => (field, FieldType::Str),
        Predicate::Equals { field, value } => (field, resolve_value(value).0),
        Predicate::And(_)
        | Predicate::TsRange { .. }
        | Predicate::StreamIn(_)
        | Predicate::BodyMatch(_)
        | Predicate::Contains { .. }
        | Predicate::NumRange { .. }
        | Predicate::NumNotEq { .. }
        | Predicate::TraceIdPresent => return None,
    };
    matches!(field, FieldSel::BodyPath(_)).then_some((field, ty))
}

/// The arm for a word query on `field`: its string column, or the attribute's
/// `attrs_raw` overflow, or for a body path the body text, when FIELD_DIR has no
/// `Str` column for it. `pred` is the arm's own predicate.
fn word_arm(field_dir: &FieldDir, pred: &Predicate, field: &FieldSel, matcher: WordQuery) -> Arm {
    let column = |col: u32, matcher: WordQuery| Arm::Word {
        col,
        precheck: word_precheck(&matcher),
        matcher,
    };
    match field {
        FieldSel::Body => column(COL_BODY, matcher),
        FieldSel::SeverityText => column(COL_SEVERITY_TEXT, matcher),
        FieldSel::Attr(name) => match field_dir.column(name, FieldType::Str) {
            Some(e) => column(e.column_id, matcher),
            None => Arm::OverflowWord {
                name: name.clone(),
                matcher,
            },
        },
        FieldSel::BodyPath(_) => match field_dir.selected_column(field, FieldType::Str) {
            Some(e) => column(e.column_id, matcher),
            None => Arm::BodyText(pred.clone()),
        },
    }
}

/// The page-level byte pre-check of a word query: the distinct tokens of a
/// `HasWord` phrase, longest first, at most three, each required, or the
/// longest token of each `AnyHasWord` word, one of them required. `None`
/// for a `HasWordTree`, whose `NOT` leaves a missing token cannot reject, and
/// for a query the pre-check cannot narrow ([`WordPrecheck::any_of`]).
fn word_precheck(matcher: &WordQuery) -> Option<WordPrecheck> {
    match matcher {
        WordQuery::One(m) => WordPrecheck::all(m.query_tokens()),
        WordQuery::Any(m) => {
            let (words, any_empty) = m.word_tokens();
            WordPrecheck::any_of(words, any_empty)
        }
        WordQuery::Tree(_) => None,
    }
}

/// Resolves the flattened exact arms. `NumRange`, `NumNotEq` and
/// `TraceIdPresent` are prune-only and match every row (see [`eval`]), so they
/// contribute no arm.
fn compile_arms(stream_dir: &StreamDir, field_dir: &FieldDir, arms: &[&Predicate]) -> Vec<Arm> {
    let mut out = Vec::with_capacity(arms.len());
    for &p in arms {
        let arm = match p {
            // `flatten` leaves no `And`; an empty one matches every row.
            Predicate::And(_)
            | Predicate::NumRange { .. }
            | Predicate::NumNotEq { .. }
            | Predicate::TraceIdPresent => continue,
            Predicate::TsRange { min_ns, max_ns } => Arm::Ts {
                min: *min_ns,
                max: *max_ns,
            },
            Predicate::StreamIn(ids) => {
                let mut refs: Vec<u32> = ids
                    .iter()
                    .filter_map(|id| stream_dir.stream_ref(id))
                    .collect();
                refs.sort_unstable();
                refs.dedup();
                Arm::Stream { refs }
            }
            Predicate::HasWord { field, word } => word_arm(
                field_dir,
                p,
                field,
                WordQuery::One(PhraseMatcher::new(word)),
            ),
            Predicate::AnyHasWord { field, words } => word_arm(
                field_dir,
                p,
                field,
                WordQuery::Any(AnyPhraseMatcher::new(words)),
            ),
            Predicate::HasWordTree { field, tree } => word_arm(
                field_dir,
                p,
                field,
                WordQuery::Tree(WordTreeMatcher::new(tree)),
            ),
            Predicate::BodyMatch(m) => Arm::Body(m.clone()),
            Predicate::Equals { field, value } => match field {
                FieldSel::Body | FieldSel::SeverityText => {
                    let col = if matches!(field, FieldSel::Body) {
                        COL_BODY
                    } else {
                        COL_SEVERITY_TEXT
                    };
                    match value {
                        AttrValue::Str(s) => Arm::BytesEq {
                            col,
                            target: s.as_bytes().to_vec(),
                        },
                        _ => Arm::Never,
                    }
                }
                FieldSel::Attr(name) => {
                    let (ty, _) = resolve_value(value);
                    match field_dir.column(name, ty) {
                        Some(e) => column_eq_arm(e.column_id, value),
                        None => Arm::Overflow(p.clone()),
                    }
                }
                FieldSel::BodyPath(_) => {
                    match field_dir.selected_column(field, resolve_value(value).0) {
                        Some(e) => column_eq_arm(e.column_id, value),
                        None => Arm::BodyText(p.clone()),
                    }
                }
            },
            Predicate::Contains {
                key,
                needle,
                negated,
            } => Arm::Contains {
                col: field_dir.column(key, FieldType::Str).map(|e| e.column_id),
                others: field_dir
                    .entries()
                    .iter()
                    .filter(|e| e.name == *key && e.ty != FieldType::Str)
                    .map(|e| (e.column_id, e.ty))
                    .collect(),
                key: key.clone(),
                needle: Box::new(ContainsNeedle::new(needle.as_bytes())),
                negated: *negated,
            },
        };
        out.push(arm);
    }
    out
}

/// The `Str` columns the `Contains` arms test, each once, in arm order: the
/// columns whose dictionaries get the survivor-only values build.
fn contains_columns(arms: &[Arm]) -> Vec<u32> {
    let mut cols = Vec::new();
    for arm in arms {
        if let Arm::Contains { col: Some(c), .. } = arm
            && !cols.contains(c)
        {
            cols.push(*c);
        }
    }
    cols
}

/// The equality arm for a FIELD_DIR column of the type `value` resolves to,
/// matching exactly the rows [`attr_equals`] does.
fn column_eq_arm(col: u32, value: &AttrValue) -> Arm {
    match value {
        // A string column cell reads as `Str` only when it is UTF-8, and the
        // query string is UTF-8, so equal bytes are the whole condition.
        AttrValue::Str(s) => Arm::BytesEq {
            col,
            target: s.as_bytes().to_vec(),
        },
        AttrValue::Bytes(b) => Arm::BytesEq {
            col,
            target: b.clone(),
        },
        AttrValue::I64(v) => Arm::I64Eq { col, target: *v },
        AttrValue::F64(f) => Arm::F64Eq {
            col,
            bits: f.to_bits(),
        },
        AttrValue::Bool(b) => Arm::BoolEq { col, target: *b },
        // A list or map is stored in a bytes column as its canonical bytes.
        other => Arm::BytesEq {
            col,
            target: crate::record::canonical_value_bytes(other),
        },
    }
}

impl Arm {
    /// Whether the block's skip-index bounds prove this arm true for every
    /// row, so it can be left out of the block's evaluation. A block whose
    /// `ts` or `stream_ref` column has an absent cell keeps the arm, so the
    /// kernel still reports that cell as corrupt.
    fn holds_for_block(&self, loc: &BlockLoc, block: &DecodedBlock) -> bool {
        let n = block.record_count();
        let complete = |col: u32| {
            block
                .i64_column(col)
                .is_some_and(|c| c.len() == n && c.null_count() == 0)
        };
        match self {
            Arm::Ts { min, max } => {
                loc.min_ts <= loc.max_ts
                    && *min <= loc.min_ts
                    && loc.max_ts <= *max
                    && complete(COL_TS)
            }
            Arm::Stream { refs } => {
                let (lo, hi) = (loc.min_stream_ref, loc.max_stream_ref);
                if lo > hi {
                    return false;
                }
                // Every ref in `lo..=hi` is in the set: the set's refs inside
                // the bounds number as many as the bounds span.
                let inside = refs.partition_point(|&r| r <= hi) - refs.partition_point(|&r| r < lo);
                inside as u64 == u64::from(hi - lo) + 1 && complete(COL_STREAM_REF)
            }
            _ => false,
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Calls to [`eval`] on this thread.
    static EVAL_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Arms [`block_survivors`] ran as a block kernel on this thread.
    static KERNEL_ARMS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Dictionary entries a `BytesEq` arm compared with its target.
    static DICT_ENTRY_VISITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Match memos a `Word` arm allocated over a dictionary.
    static DICT_WORD_MEMOS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Body pages (a plain page, or a dictionary's entries) [`body_kernel`]
    /// pre-checked whole rather than cell by cell.
    static BODY_PAGE_PRECHECKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Pages (a plain page, or a dictionary's entries) [`word_kernel`]
    /// pre-checked whole.
    static WORD_PAGE_PRECHECKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Cells (plain rows, or dictionary entries) [`word_kernel`] rejected on
    /// the pre-check alone.
    static WORD_PRECHECK_REJECTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Cells [`word_kernel`] ran its word matcher on.
    static WORD_MATCHER_RUNS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// What each dictionary arm learned about the dictionary it last ran over,
/// so the blocks of a row group, which share one dictionary, pay for it once:
/// the keys a `BytesEq` target equals, and a `Word` arm's phrase match
/// result per entry so far. Indexed by the arm's position in the scan.
///
/// A `Contains` arm keeps its needle test per entry in `contains`, and its
/// stream fallback verdict per `stream_ref` in `streams`, which holds for the
/// whole scan. `texts` is per column, not per arm: the UTF-8 of an unvalidated
/// dictionary's entries, decided once and shared by every arm on the column
/// and by the survivor-only build ([`build_survivor_values`]).
#[derive(Default)]
struct DictArmMemo {
    hits: Vec<DictSlot<Vec<i32>>>,
    words: Vec<DictSlot<Vec<Option<bool>>>>,
    contains: Vec<DictSlot<Vec<Option<bool>>>>,
    streams: Vec<Vec<Option<bool>>>,
    texts: Vec<(u32, DictSlot<EntryTexts>)>,
    /// Per body arm, its pre-check over the body dictionary's entries, one
    /// bit per entry, once a selection dense enough asked for it.
    body_pass: Vec<DictSlot<Option<Vec<u64>>>>,
    /// Per word arm, its byte pre-check over the dictionary's entries, once a
    /// selection dense enough asked for it.
    word_pass: Vec<DictSlot<Option<WordPass>>>,
    /// The page pre-checks' buffers, shared by every body and word arm.
    body_page: PageScratch,
}

/// A word arm's [`WordPrecheck::page_pass`] over a page, and whether the
/// page's whole value buffer is ASCII.
struct WordPass {
    pass: Vec<u64>,
    ascii: bool,
}

/// Column `col`'s [`EntryTexts`] over `dict`, started afresh unless it
/// already holds `dict`'s.
fn texts_slot<'m>(
    texts: &'m mut Vec<(u32, DictSlot<EntryTexts>)>,
    col: u32,
    dict: &Arc<DictValues>,
) -> &'m mut EntryTexts {
    let at = match texts.iter().position(|(c, _)| *c == col) {
        Some(at) => at,
        None => {
            texts.push((col, None));
            texts.len() - 1
        }
    };
    let slot = &mut texts[at].1;
    if !matches!(slot, Some((w, _)) if std::ptr::eq(w.as_ptr(), Arc::as_ptr(dict))) {
        *slot = None;
    }
    &mut slot
        .get_or_insert_with(|| (Arc::downgrade(dict), EntryTexts::new(dict.len())))
        .1
}

/// Work keyed by the identity of the shared [`DictValues`] it was done over.
/// The [`Weak`](std::sync::Weak) keeps that allocation from being reused for
/// another dictionary while the slot names it, without keeping a past row
/// group's entries resident.
type DictSlot<T> = Option<(std::sync::Weak<DictValues>, T)>;

/// Slot `arm` of `slots`, rebuilt by `init` unless it holds `dict`'s work.
fn dict_slot<'m, T>(
    slots: &'m mut Vec<DictSlot<T>>,
    arm: usize,
    dict: &Arc<DictValues>,
    init: impl FnOnce(&DictValues) -> T,
) -> &'m mut T {
    if slots.len() <= arm {
        slots.resize_with(arm + 1, || None);
    }
    let slot = &mut slots[arm];
    if !matches!(slot, Some((w, _)) if std::ptr::eq(w.as_ptr(), Arc::as_ptr(dict))) {
        *slot = None;
    }
    &mut slot
        .get_or_insert_with(|| (Arc::downgrade(dict), init(dict)))
        .1
}

/// The rows of `block` matching `arms`, ascending, appended to `out`: the
/// rows [`eval`] accepts one by one over the whole content predicate.
///
/// Arms the block's skip-index bounds prove true are dropped first; a block
/// left with no arm keeps every row and evaluates nothing. The remaining
/// column arms run as kernels over the decoded column buffers, each clearing
/// rows from one selection bitmap in arm order. Overflow arms run last, per
/// row, on the rows the column arms kept. `memo` carries dictionary work
/// between the blocks of one scan.
#[allow(clippy::too_many_arguments)]
fn block_survivors(
    stream_dir: &StreamDir,
    field_dir: &FieldDir,
    arms: &[Arm],
    loc: &BlockLoc,
    block: &DecodedBlock,
    memo: &mut DictArmMemo,
    stats: &mut ScanStats,
    out: &mut Vec<usize>,
) -> Result<(), LogSegError> {
    let n = block.record_count();
    let live: Vec<(usize, &Arm)> = arms
        .iter()
        .enumerate()
        .filter(|(_, a)| !a.holds_for_block(loc, block))
        .collect();
    if live.is_empty() {
        stats.blocks_predicate_dropped += 1;
        out.extend(0..n);
        return Ok(());
    }
    stats.rows_predicate_evaluated += n as u64;
    let mut sel = RowSelection::all(n);
    // Without a decoded `attrs_raw` column an overflow arm matches no row
    // (`overflow_attr` reads `None`), so it clears the selection in place.
    let attrs_raw = live
        .iter()
        .any(|(_, a)| matches!(a, Arm::Overflow(_) | Arm::OverflowWord { .. }))
        && block.str_column(COL_ATTRS_RAW).is_some();
    let mut deferred: Vec<(usize, &Arm)> = Vec::new();
    for (i, arm) in live {
        match arm {
            Arm::Overflow(_) | Arm::OverflowWord { .. } if attrs_raw => deferred.push((i, arm)),
            // The costliest kernel runs on what every cheaper arm kept.
            Arm::Body(_) | Arm::BodyText(_) => deferred.push((i, arm)),
            _ => {
                if sel.is_empty() {
                    break;
                }
                #[cfg(test)]
                KERNEL_ARMS.with(|c| c.set(c.get() + 1));
                apply_arm(arm, i, stream_dir, block, memo, stats, &mut sel)?;
            }
        }
    }
    for (i, arm) in deferred {
        if sel.is_empty() {
            break;
        }
        match arm {
            Arm::OverflowWord { name, matcher } => sel.retain(|row| {
                Ok(overflow_attr(block, row, name)?.is_some_and(
                    |v| matches!(v, AttrValue::Str(s) if matcher.matches(s.as_bytes())),
                ))
            })?,
            Arm::Overflow(p) | Arm::BodyText(p) => {
                sel.retain(|row| eval(stream_dir, field_dir, p, block, row))?
            }
            // Any other deferred arm filters through its block kernel.
            Arm::Body(_)
            | Arm::Ts { .. }
            | Arm::Stream { .. }
            | Arm::BytesEq { .. }
            | Arm::I64Eq { .. }
            | Arm::F64Eq { .. }
            | Arm::BoolEq { .. }
            | Arm::Word { .. }
            | Arm::Contains { .. }
            | Arm::Never => apply_arm(arm, i, stream_dir, block, memo, stats, &mut sel)?,
        }
    }
    sel.extend_rows(out);
    Ok(())
}

/// Clears from `sel` the rows `arm` rejects. An absent `ts` or `stream_ref`
/// cell on a selected row is the same `Corrupted` error [`i64_at`] gives.
/// `index` is the arm's position in the scan's arms, its slot in `memo`.
fn apply_arm(
    arm: &Arm,
    index: usize,
    stream_dir: &StreamDir,
    block: &DecodedBlock,
    memo: &mut DictArmMemo,
    stats: &mut ScanStats,
    sel: &mut RowSelection,
) -> Result<(), LogSegError> {
    match arm {
        Arm::Contains {
            col,
            others,
            key,
            needle,
            negated,
        } => contains_kernel(
            ContainsArm {
                index,
                col: *col,
                others,
                key,
                needle: needle.as_ref(),
                negated: *negated,
            },
            stream_dir,
            block,
            memo,
            stats,
            sel,
        ),
        Arm::Ts { min, max } => {
            let (min, max) = (*min, *max);
            i64_kernel(block.i64_column(COL_TS), Some(COL_TS), sel, |v| {
                (min..=max).contains(&v)
            })
        }
        Arm::Stream { refs } => {
            let Some(col) = block.i64_column(COL_STREAM_REF) else {
                return sel.reject_all_or(missing_i64(COL_STREAM_REF));
            };
            sel.retain(|row| {
                let raw = col.get(row).ok_or_else(|| missing_i64(COL_STREAM_REF))?;
                let r = u32::try_from(raw)
                    .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
                Ok(refs.binary_search(&r).is_ok())
            })
        }
        Arm::I64Eq { col, target } => {
            let target = *target;
            i64_kernel(block.i64_column(*col), None, sel, |v| v == target)
        }
        Arm::F64Eq { col, bits } => match block.f64_col(*col) {
            Some(cells) => sel.retain(|row| Ok(cells.get(row).copied().flatten() == Some(*bits))),
            None => {
                sel.clear();
                Ok(())
            }
        },
        Arm::BoolEq { col, target } => match block.bool_col(*col) {
            Some(cells) => sel.retain(|row| Ok(cells.get(row).copied().flatten() == Some(*target))),
            None => {
                sel.clear();
                Ok(())
            }
        },
        Arm::BytesEq { col, target } => match block.str_column(*col) {
            Some(StrColumn::Plain(cells)) => {
                sel.retain(|row| Ok(cells.cell(row) == Some(target.as_slice())))
            }
            Some(StrColumn::Dict(d)) => {
                // The entries equal to the target, found once per dictionary;
                // each row then compares its key.
                let hits = dict_slot(&mut memo.hits, index, d.values(), |values| {
                    (0..values.len())
                        .filter(|&k| {
                            #[cfg(test)]
                            DICT_ENTRY_VISITS.with(|c| c.set(c.get() + 1));
                            values.entry(k) == Some(target.as_slice())
                        })
                        .filter_map(|k| i32::try_from(k).ok())
                        .collect()
                });
                if hits.is_empty() {
                    sel.clear();
                    return Ok(());
                }
                sel.retain(|row| Ok(d.key(row).is_some_and(|k| hits.contains(&k))))
            }
            None => {
                sel.clear();
                Ok(())
            }
        },
        Arm::Word {
            col,
            matcher,
            precheck,
        } => word_kernel(
            WordArm {
                index,
                col: *col,
                matcher,
                precheck: precheck.as_ref(),
            },
            block,
            memo,
            sel,
            WORD_PAGE_DENSITY,
        ),
        Arm::Body(m) => body_kernel(m, index, block, memo, sel, BODY_PAGE_DENSITY),
        Arm::Never | Arm::Overflow(_) | Arm::OverflowWord { .. } => {
            sel.clear();
            Ok(())
        }
        // `block_survivors` defers every such arm and runs it per row.
        Arm::BodyText(_) => Err(LogSegError::Corrupted(
            "a body-text arm has no block kernel".into(),
        )),
    }
}

/// A body page is pre-checked whole, one search per needle over its value
/// buffer, when at least one row in this many is selected (for a dictionary,
/// when the selected rows are at least this fraction of its entries), and
/// cell by cell otherwise. The value 7 comes from one measurement, not from a
/// property of the code: on x86_64 on 2026-12-14, the `body_kernel_density`
/// group of the `body_kernel` bench (benches/body_kernel.rs, the plain `charg`
/// 7% case) timed the whole-page pre-check faster than the per-cell one at one
/// row in 4 and slower at one row in 8. No test asserts that crossover.
const BODY_PAGE_DENSITY: usize = 7;

/// A word arm's page is pre-checked whole for the query tokens' bytes when at
/// least one row in this many is selected (for a dictionary, when the selected
/// rows are at least this fraction of its entries); otherwise every selected
/// cell goes to the matcher, except that on a dictionary whose word pass an
/// earlier, denser block already stored in the scan's memo, a sparser block
/// rejects through that stored pass whatever its density. The value 10 comes from one measurement, not
/// from a property of the code: on x86_64 on 2026-12-15, the
/// `word_kernel_density` group of the `word_kernel` bench
/// (benches/word_kernel.rs, the plain one-token case at absent share 0.80)
/// timed the page pre-check faster than the matcher alone at one row in 10
/// and slower at one row in 12. No test asserts that crossover.
const WORD_PAGE_DENSITY: usize = 10;

/// A `Word` arm's fields, borrowed for [`word_kernel`].
struct WordArm<'a> {
    /// The arm's slot in the scan's [`DictArmMemo`].
    index: usize,
    col: u32,
    matcher: &'a WordQuery,
    precheck: Option<&'a WordPrecheck>,
}

/// The word matcher on one present cell.
fn word_matches(matcher: &WordQuery, cell: &[u8]) -> bool {
    #[cfg(test)]
    WORD_MATCHER_RUNS.with(|c| c.set(c.get() + 1));
    matcher.matches(cell)
}

/// A cell's verdict under a page pre-check: rejected unread when its bit is
/// clear and it is all ASCII (`ascii` says the whole page is), else the
/// matcher's.
fn word_after_pass(matcher: &WordQuery, hit: bool, ascii: bool, cell: &[u8]) -> bool {
    if !hit && (ascii || cell.is_ascii()) {
        #[cfg(test)]
        WORD_PRECHECK_REJECTS.with(|c| c.set(c.get() + 1));
        return false;
    }
    word_matches(matcher, cell)
}

/// Clears from `sel` the rows whose cell in the arm's column the word query
/// rejects; an absent cell, or a block without the column, matches nothing.
/// A dictionary entry is matched once, for the first selected row that uses
/// it, over every block sharing the dictionary.
///
/// With a pre-check and a selection at least one row in `density` dense, the
/// pre-check runs over the whole page (or, once per dictionary, over all its
/// entries) first. A cell without the needles' bytes that is all ASCII is
/// rejected unread; the matcher decides every other cell, so the answer for
/// every row is the matcher's.
fn word_kernel(
    arm: WordArm<'_>,
    block: &DecodedBlock,
    memo: &mut DictArmMemo,
    sel: &mut RowSelection,
    density: usize,
) -> Result<(), LogSegError> {
    let dense = |n: usize| sel.count().saturating_mul(density) >= n;
    let matcher = arm.matcher;
    match block.str_column(arm.col) {
        Some(StrColumn::Plain(cells)) => {
            let pass = match arm.precheck {
                Some(pc) if dense(cells.rows()) => {
                    #[cfg(test)]
                    WORD_PAGE_PRECHECKS.with(|c| c.set(c.get() + 1));
                    let page = cells.page();
                    let ascii = page.values.is_ascii();
                    Some((pc.page_pass(page, &mut memo.body_page), ascii))
                }
                _ => None,
            };
            match pass {
                Some((pass, ascii)) => sel.retain(|row| {
                    Ok(cells
                        .cell(row)
                        .is_some_and(|c| word_after_pass(matcher, bit_set(pass, row), ascii, c)))
                }),
                None => {
                    sel.retain(|row| Ok(cells.cell(row).is_some_and(|c| word_matches(matcher, c))))
                }
            }
        }
        Some(StrColumn::Dict(d)) => {
            let values = d.values();
            let DictArmMemo {
                words,
                word_pass,
                body_page,
                ..
            } = memo;
            let pass = match arm.precheck {
                Some(pc) => {
                    let slot = dict_slot(word_pass, arm.index, values, |_| None);
                    if slot.is_none() && dense(values.len()) {
                        #[cfg(test)]
                        WORD_PAGE_PRECHECKS.with(|c| c.set(c.get() + 1));
                        let page = values.page();
                        *slot = Some(WordPass {
                            ascii: page.values.is_ascii(),
                            pass: pc.page_pass(page, body_page).to_vec(),
                        });
                    }
                    slot.as_ref()
                }
                None => None,
            };
            let memo = dict_slot(words, arm.index, values, |values| {
                #[cfg(test)]
                DICT_WORD_MEMOS.with(|c| c.set(c.get() + 1));
                vec![None; values.len()]
            });
            sel.retain(|row| {
                let Some(k) = d.key(row) else {
                    return Ok(false);
                };
                let k = k as usize;
                Ok(match memo.get(k).copied().flatten() {
                    Some(hit) => hit,
                    None => {
                        let hit = values.entry(k).is_some_and(|c| match pass {
                            Some(p) => word_after_pass(matcher, bit_set(&p.pass, k), p.ascii, c),
                            None => word_matches(matcher, c),
                        });
                        if let Some(slot) = memo.get_mut(k) {
                            *slot = Some(hit);
                        }
                        hit
                    }
                })
            })
        }
        None => {
            sel.clear();
            Ok(())
        }
    }
}

/// Whether bit `i` of `words` is set.
fn bit_set(words: &[u64], i: usize) -> bool {
    words
        .get(i / 64)
        .is_some_and(|w| w & (1u64 << (i % 64)) != 0)
}

/// Clears from `sel` the rows whose body `m` rejects. A dictionary entry is
/// matched once, for the first selected row that uses it; an absent cell, or
/// a block with no body column, reads as the empty string. With a selection
/// at least one row in `density` dense, the pre-check runs over the whole
/// page (or, once per dictionary, over all its entries) instead of per cell,
/// with the same answer for every row.
fn body_kernel(
    m: &BodyMatch,
    index: usize,
    block: &DecodedBlock,
    memo: &mut DictArmMemo,
    sel: &mut RowSelection,
    density: usize,
) -> Result<(), LogSegError> {
    let dense = |n: usize| sel.count().saturating_mul(density) >= n;
    match block.str_column(COL_BODY) {
        Some(StrColumn::Plain(cells)) => {
            let pass = if dense(cells.rows()) {
                #[cfg(test)]
                BODY_PAGE_PRECHECKS.with(|c| c.set(c.get() + 1));
                m.precheck_page(cells.page(), &mut memo.body_page)
            } else {
                None
            };
            match pass {
                Some(pass) => sel.retain(|row| {
                    if bit_set(pass, row) {
                        m.matches_passed(cells.cell(row).unwrap_or_default())
                    } else {
                        Ok(m.rejected())
                    }
                }),
                None => sel.retain(|row| m.matches_cell(cells.cell(row).unwrap_or_default())),
            }
        }
        Some(StrColumn::Dict(d)) => {
            let values = d.values();
            let DictArmMemo {
                words,
                body_pass,
                body_page,
                ..
            } = memo;
            let pass = dict_slot(body_pass, index, values, |_| None);
            if pass.is_none() && dense(values.len()) {
                #[cfg(test)]
                BODY_PAGE_PRECHECKS.with(|c| c.set(c.get() + 1));
                *pass = m
                    .precheck_page(values.page(), body_page)
                    .map(<[u64]>::to_vec);
            }
            let pass = pass.as_deref();
            let memo = dict_slot(words, index, values, |values| vec![None; values.len()]);
            let mut absent: Option<bool> = None;
            sel.retain(|row| {
                let Some(k) = d.key(row) else {
                    return match absent {
                        Some(hit) => Ok(hit),
                        None => {
                            let hit = m.matches_cell(b"")?;
                            absent = Some(hit);
                            Ok(hit)
                        }
                    };
                };
                let k = k as usize;
                if let Some(hit) = memo.get(k).copied().flatten() {
                    return Ok(hit);
                }
                let cell = values.entry(k).ok_or_else(|| {
                    LogSegError::Corrupted("body dictionary key out of range".into())
                })?;
                let hit = match pass {
                    Some(pass) if !bit_set(pass, k) => m.rejected(),
                    Some(_) => m.matches_passed(cell)?,
                    None => m.matches_cell(cell)?,
                };
                if let Some(slot) = memo.get_mut(k) {
                    *slot = Some(hit);
                }
                Ok(hit)
            })
        }
        None => {
            if !m.matches_cell(b"")? {
                sel.clear();
            }
            Ok(())
        }
    }
}

fn missing_i64(col: u32) -> LogSegError {
    LogSegError::Corrupted(format!("missing i64 col {col}"))
}

/// A `Contains` arm's fields, borrowed for [`contains_kernel`].
struct ContainsArm<'a> {
    /// The arm's slot in the scan's [`DictArmMemo`].
    index: usize,
    col: Option<u32>,
    others: &'a [(u32, FieldType)],
    key: &'a str,
    needle: &'a ContainsNeedle,
    negated: bool,
}

/// Clears from `sel` the rows a `Contains` arm rejects: the rows [`eval`]
/// rejects one by one (ADR-2773, contains-arm amendment).
///
/// A row reads its `Str` cell when that cell is present and UTF-8, else its
/// stream's resource or scope `Str` value, decided once per stream for the
/// scan. The needle test runs on the cell's raw bytes, once per dictionary
/// entry through `memo` or once per present plain cell, and counts in
/// [`ScanStats::contains_cells_tested`]. UTF-8 is decided only where it
/// changes the answer, when the cell's verdict and the stream's differ: a
/// dictionary entry through the column's [`EntryTexts`], counted in
/// [`ScanStats::str_cells_validated`] when the dictionary was left
/// unvalidated, and a plain cell in place, uncounted. A row with a present cell
/// of another type for `key`, or an `attrs_raw` entry for it, is kept.
fn contains_kernel(
    arm: ContainsArm<'_>,
    stream_dir: &StreamDir,
    block: &DecodedBlock,
    memo: &mut DictArmMemo,
    stats: &mut ScanStats,
    sel: &mut RowSelection,
) -> Result<(), LogSegError> {
    let Some(refs) = block.i64_column(COL_STREAM_REF) else {
        return sel.reject_all_or(missing_i64(COL_STREAM_REF));
    };
    let DictArmMemo {
        contains,
        streams,
        texts,
        ..
    } = memo;
    let ScanStats {
        contains_cells_tested: tested,
        str_cells_validated: validated,
        ..
    } = stats;
    if streams.len() <= arm.index {
        streams.resize_with(arm.index + 1, Vec::new);
    }
    let streams = &mut streams[arm.index];
    if streams.len() < stream_dir.len() {
        streams.resize(stream_dir.len(), None);
    }
    let fallback = |raw: i64| -> Result<bool, LogSegError> {
        let r =
            u32::try_from(raw).map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
        if let Some(Some(pass)) = streams.get(r as usize) {
            return Ok(*pass);
        }
        let pass = stream_contains(stream_dir, r, arm.key, arm.negated, |v| arm.needle.is_in(v))?;
        if let Some(slot) = streams.get_mut(r as usize) {
            *slot = Some(pass);
        }
        Ok(pass)
    };
    let rows = ContainsRows {
        refs,
        elsewhere: Elsewhere::resolve(block, arm.others, arm.key),
    };
    match arm.col.and_then(|c| Some((c, block.str_column(c)?))) {
        None => rows.retain(sel, fallback, |_, fb| fb),
        Some((_, StrColumn::Plain(cells))) => {
            rows.retain(sel, fallback, |row, fb| match cells.cell(row) {
                None => fb,
                Some(cell) => {
                    *tested += 1;
                    let t = arm.needle.is_in(cell) != arm.negated;
                    if t == fb || std::str::from_utf8(cell).is_ok() {
                        t
                    } else {
                        fb
                    }
                }
            })
        }
        Some((col, StrColumn::Dict(d))) => {
            let values = d.values();
            let verdicts = dict_slot(contains, arm.index, values, |v| vec![None; v.len()]);
            let entry_texts = texts_slot(texts, col, values);
            rows.retain(sel, fallback, |row, fb| match d.key(row) {
                None => fb,
                Some(k) => {
                    let k = k as usize;
                    let t = match verdicts.get(k).copied().flatten() {
                        Some(t) => t,
                        None => {
                            *tested += 1;
                            let t =
                                values.entry(k).is_some_and(|e| arm.needle.is_in(e)) != arm.negated;
                            if let Some(slot) = verdicts.get_mut(k) {
                                *slot = Some(t);
                            }
                            t
                        }
                    };
                    if t == fb || entry_texts.is_valid(values, k, validated) {
                        t
                    } else {
                        fb
                    }
                }
            })
        }
    }
}

/// The per-row reads every `Contains` arm makes besides its own `Str` cell,
/// resolved once per block: the `stream_ref` column and the key's other
/// readings.
struct ContainsRows<'a> {
    refs: &'a I64Column,
    elsewhere: Elsewhere<'a>,
}

impl ContainsRows<'_> {
    /// Keeps the selected rows the arm accepts, 64 rows to a word, visiting
    /// them in row order so the error returned is the first selected row's
    /// error, in row order.
    ///
    /// Every selected row reads its `stream_ref`, absent being an error, and
    /// its stream's verdict through `fallback`; a run of rows on one stream
    /// reuses the verdict after one compare. `verdict` then decides the row
    /// from its own cell and that verdict, and a row it rejects is kept when
    /// [`Elsewhere::found`] finds another reading of the key.
    fn retain(
        &self,
        sel: &mut RowSelection,
        mut fallback: impl FnMut(i64) -> Result<bool, LogSegError>,
        mut verdict: impl FnMut(usize, bool) -> bool,
    ) -> Result<(), LogSegError> {
        let values = self.refs.values();
        let validity = self.refs.validity();
        let elsewhere = (!self.elsewhere.is_empty()).then_some(&self.elsewhere);
        let mut last: Option<(i64, bool)> = None;
        for (wi, word) in sel.words.iter_mut().enumerate() {
            if *word == 0 {
                continue;
            }
            let start = wi * 64;
            let chunk = values.get(start..).unwrap_or(&[]);
            let chunk = &chunk[..chunk.len().min(64)];
            let valid = validity_word(validity, wi) & low_bits(chunk.len());
            let mut keep = 0u64;
            let mut rest = *word;
            while rest != 0 {
                let j = rest.trailing_zeros() as usize;
                rest &= rest - 1;
                let mut row_pass = || -> Result<bool, LogSegError> {
                    let raw = chunk
                        .get(j)
                        .filter(|_| valid >> j & 1 == 1)
                        .copied()
                        .ok_or_else(|| missing_i64(COL_STREAM_REF))?;
                    let fb = match last {
                        Some((r, fb)) if r == raw => fb,
                        _ => {
                            let fb = fallback(raw)?;
                            last = Some((raw, fb));
                            fb
                        }
                    };
                    let row = start + j;
                    Ok(verdict(row, fb) || elsewhere.map_or(Ok(false), |e| e.found(row))?)
                };
                match row_pass() {
                    Ok(pass) => keep |= u64::from(pass) << j,
                    Err(e) => {
                        *word &= keep | !low_bits(j);
                        return Err(e);
                    }
                }
            }
            *word &= keep;
        }
        Ok(())
    }
}

/// A `Contains` arm's readings of its key other than the `Str` cell and the
/// stream value, resolved once per block: the key's columns of other types and
/// the `attrs_raw` column, each present in the block.
struct Elsewhere<'a> {
    others: Vec<OtherCol<'a>>,
    attrs_raw: Option<&'a StrColumn>,
    key: &'a str,
}

impl<'a> Elsewhere<'a> {
    fn resolve(block: &'a DecodedBlock, others: &[(u32, FieldType)], key: &'a str) -> Self {
        Elsewhere {
            others: others
                .iter()
                .filter_map(|&(col, ty)| OtherCol::resolve(block, col, ty))
                .collect(),
            attrs_raw: block.str_column(crate::record::COL_ATTRS_RAW),
            key,
        }
    }

    /// No column to read: [`Self::found`] is false on every row.
    fn is_empty(&self) -> bool {
        self.others.is_empty() && self.attrs_raw.is_none()
    }

    /// Whether `row` has a present cell for the key in one of the other
    /// columns, or an `attrs_raw` entry for it. A present `attrs_raw` cell is
    /// decoded whole, so a corrupt one is an error here.
    fn found(&self, row: usize) -> Result<bool, LogSegError> {
        if self.others.iter().any(|c| c.present(row)) {
            return Ok(true);
        }
        match self.attrs_raw.and_then(|c| c.cell(row)) {
            None => Ok(false),
            Some(raw) => Ok(decode_canonical_attrs(raw)?
                .iter()
                .any(|(k, _)| k == self.key)),
        }
    }
}

/// A column holding a key's values of a type other than `Str`'s, for a
/// presence test that equals `get_attr_value(..).is_some()` on its type.
enum OtherCol<'a> {
    /// A `Str` cell reads as present only when it is UTF-8. Unreachable from
    /// [`compile_arms`], which leaves the key's `Str` column out of `others`;
    /// kept so the match over [`FieldType`] is total and the presence test
    /// covers every type.
    Str(&'a StrColumn),
    Bytes(&'a StrColumn),
    I64(&'a I64Column),
    F64(&'a [Option<u64>]),
    Bool(&'a [Option<bool>]),
}

impl<'a> OtherCol<'a> {
    /// The column `cid` of type `ty`, from the maps [`get_attr_value`] reads
    /// it from; `None` when the block does not carry it.
    fn resolve(block: &'a DecodedBlock, cid: u32, ty: FieldType) -> Option<Self> {
        Some(match ty {
            FieldType::Str => OtherCol::Str(block.str_column(cid)?),
            FieldType::Bytes => OtherCol::Bytes(block.str_column(cid)?),
            FieldType::I64 => OtherCol::I64(block.i64_column(cid)?),
            FieldType::F64 => OtherCol::F64(block.f64_col(cid)?),
            FieldType::Bool => OtherCol::Bool(block.bool_col(cid)?),
        })
    }

    fn present(&self, row: usize) -> bool {
        match self {
            OtherCol::Str(c) => c.cell(row).is_some_and(|b| std::str::from_utf8(b).is_ok()),
            OtherCol::Bytes(c) => c.cell(row).is_some(),
            OtherCol::I64(c) => c.is_valid(row),
            OtherCol::F64(c) => matches!(c.get(row), Some(Some(_))),
            OtherCol::Bool(c) => matches!(c.get(row), Some(Some(_))),
        }
    }
}

/// A `Contains` arm's needle with its substring searcher, built once per arm
/// when the arms are compiled. Public only so the crate's bench measures the
/// search the kernel runs; not part of the supported API.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct ContainsNeedle {
    finder: memmem::Finder<'static>,
}

impl ContainsNeedle {
    pub fn new(needle: &[u8]) -> Self {
        #[cfg(test)]
        NEEDLES_BUILT.with(|n| n.set(n.get() + 1));
        Self {
            finder: memmem::Finder::new(needle).into_owned(),
        }
    }

    /// Whether the needle occurs in `hay` as a contiguous run of bytes. An
    /// empty needle occurs in every value.
    pub fn is_in(&self, hay: &[u8]) -> bool {
        self.finder.find(hay).is_some()
    }
}

/// An object's first block, decoded whole, and one `Contains` arm compiled
/// against the object, so the crate's bench times [`contains_kernel`] on a
/// block the writer and the decoder built. Public only for that bench; not
/// part of the supported API.
#[doc(hidden)]
pub struct ContainsKernelBench {
    stream_dir: Arc<StreamDir>,
    arm: Arm,
    block: DecodedBlock,
    /// The dictionary entries the block's rows reference, ascending.
    dict_keys: Vec<usize>,
}

/// What a [`ContainsKernelBench`] block holds, for the bench to check its
/// corpus before timing it.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContainsKernelShape {
    pub rows: usize,
    /// Distinct `stream_ref` values.
    pub streams: usize,
    /// Entries of the key's dictionary; `None` for a plain column.
    pub dict_entries: Option<usize>,
    /// Rows with a present `attrs_raw` cell.
    pub attrs_raw_cells: usize,
    /// Columns the arm reads as the key's other types.
    pub others: usize,
}

impl ContainsKernelBench {
    /// `key LIKE '%needle%'` over the first block of `object`.
    pub fn new(
        object: &[u8],
        cfg: &RlogConfig,
        key: &str,
        needle: &str,
    ) -> Result<Self, LogSegError> {
        let reader = RlogReader::new(object, cfg)?;
        let pred = Predicate::Contains {
            key: key.into(),
            needle: needle.into(),
            negated: false,
        };
        let arm = compile_arms(&reader.stream_dir, &reader.field_dir, &[&pred])
            .pop()
            .ok_or_else(|| LogSegError::Corrupted("no contains arm".into()))?;
        let mut scan =
            reader.scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())?;
        scan.next_block_columnar(object)?;
        let block = scan
            .current
            .take()
            .ok_or_else(|| LogSegError::Corrupted("object has no block".into()))?;
        let mut dict_keys = Vec::new();
        if let Arm::Contains { col: Some(c), .. } = &arm
            && let Some(StrColumn::Dict(d)) = block.str_column(*c)
        {
            dict_keys = (0..block.record_count())
                .filter_map(|r| usize::try_from(d.key(r)?).ok())
                .collect();
            dict_keys.sort_unstable();
            dict_keys.dedup();
        }
        Ok(Self {
            stream_dir: Arc::clone(&reader.stream_dir),
            arm,
            block,
            dict_keys,
        })
    }

    pub fn shape(&self) -> ContainsKernelShape {
        let (col, others) = match &self.arm {
            Arm::Contains { col, others, .. } => (*col, others.len()),
            _ => (None, 0),
        };
        let dict_entries = match col.and_then(|c| self.block.str_column(c)) {
            Some(StrColumn::Dict(d)) => Some(d.values().len()),
            _ => None,
        };
        let rows = self.block.record_count();
        let mut refs: Vec<i64> = (0..rows)
            .filter_map(|r| self.block.i64_column(COL_STREAM_REF)?.get(r))
            .collect();
        refs.sort_unstable();
        refs.dedup();
        ContainsKernelShape {
            rows,
            streams: refs.len(),
            dict_entries,
            attrs_raw_cells: (0..rows)
                .filter(|&r| self.block.str_at(COL_ATTRS_RAW, r).is_some())
                .count(),
            others,
        }
    }

    /// The dictionary entries the block's rows reference; empty for a plain
    /// column.
    pub fn dict_keys(&self) -> &[usize] {
        &self.dict_keys
    }

    /// Each row's cell in the arm's string column for the key, if any.
    pub fn key_cells(&self) -> Vec<Option<Vec<u8>>> {
        let col = match &self.arm {
            Arm::Contains { col, .. } => *col,
            _ => None,
        };
        (0..self.block.record_count())
            .map(|r| {
                col.and_then(|c| self.block.str_at(c, r))
                    .map(<[u8]>::to_vec)
            })
            .collect()
    }

    /// One kernel call over every row of the block, with the memo a scan
    /// starts from: the rows kept and the cells the needle was run on.
    pub fn run(&self) -> Result<(usize, u64), LogSegError> {
        let mut sel = RowSelection::all(self.block.record_count());
        let mut stats = ScanStats::default();
        apply_arm(
            &self.arm,
            0,
            &self.stream_dir,
            &self.block,
            &mut DictArmMemo::default(),
            &mut stats,
            &mut sel,
        )?;
        let kept = sel.words.iter().map(|w| w.count_ones() as usize).sum();
        Ok((kept, stats.contains_cells_tested))
    }

    /// The needle searches [`Self::run`] makes, alone: each present plain
    /// cell, or each dictionary entry a row references, searched once. The
    /// hits and the searches made.
    pub fn search_only(&self) -> (usize, u64) {
        let (col, needle) = match &self.arm {
            Arm::Contains { col, needle, .. } => (*col, needle),
            _ => return (0, 0),
        };
        let (mut hits, mut searched) = (0, 0);
        let mut search = |cell: &[u8]| {
            searched += 1;
            hits += usize::from(needle.is_in(cell));
        };
        match col.and_then(|c| self.block.str_column(c)) {
            Some(StrColumn::Plain(cells)) => cells.present_cells().for_each(&mut search),
            Some(StrColumn::Dict(d)) => {
                let values = d.values();
                self.dict_keys
                    .iter()
                    .filter_map(|&k| values.entry(k))
                    .for_each(&mut search);
            }
            None => {}
        }
        (hits, searched)
    }
}

/// An object's first block, decoded whole, and one body match, so the crate's
/// bench times [`body_kernel`] on a block the writer and the decoder built.
/// Public only for that bench; not part of the supported API.
#[doc(hidden)]
pub struct BodyKernelBench {
    matcher: BodyMatch,
    block: DecodedBlock,
    scratch: std::cell::RefCell<PageScratch>,
}

impl BodyKernelBench {
    /// `matcher` over the first block of `object`.
    pub fn new(object: &[u8], cfg: &RlogConfig, matcher: BodyMatch) -> Result<Self, LogSegError> {
        let reader = RlogReader::new(object, cfg)?;
        let mut scan =
            reader.scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())?;
        scan.next_block_columnar(object)?;
        let block = scan
            .current
            .take()
            .ok_or_else(|| LogSegError::Corrupted("object has no block".into()))?;
        Ok(Self {
            matcher,
            block,
            scratch: std::cell::RefCell::default(),
        })
    }

    /// The block's rows.
    pub fn rows(&self) -> usize {
        self.block.record_count()
    }

    /// The body dictionary's entries; `None` for a plain body page.
    pub fn dict_entries(&self) -> Option<usize> {
        match self.block.str_column(COL_BODY) {
            Some(StrColumn::Dict(d)) => Some(d.values().len()),
            _ => None,
        }
    }

    /// Each row's body cell, borrowed from the block.
    pub fn body_cells(&self) -> Vec<Option<&[u8]>> {
        (0..self.rows())
            .map(|r| self.block.str_column(COL_BODY).and_then(|c| c.cell(r)))
            .collect()
    }

    /// Each row's body dictionary key, for a dictionary page.
    pub fn body_keys(&self) -> Option<Vec<Option<usize>>> {
        match self.block.str_column(COL_BODY) {
            Some(StrColumn::Dict(d)) => Some(
                (0..self.rows())
                    .map(|r| d.key(r).and_then(|k| usize::try_from(k).ok()))
                    .collect(),
            ),
            _ => None,
        }
    }

    /// Body dictionary entry `k`.
    pub fn body_entry(&self, k: usize) -> Option<&[u8]> {
        match self.block.str_column(COL_BODY) {
            Some(StrColumn::Dict(d)) => d.values().entry(k),
            _ => None,
        }
    }

    /// The body dictionary's entries concatenated, as a plain page would
    /// hold them, with their offsets.
    pub fn dict_as_page(&self) -> Option<(Vec<u8>, Vec<u32>)> {
        let Some(StrColumn::Dict(d)) = self.block.str_column(COL_BODY) else {
            return None;
        };
        let values = d.values();
        let mut buf = Vec::new();
        let mut offsets = vec![0u32];
        for k in 0..values.len() {
            buf.extend_from_slice(values.entry(k)?);
            offsets.push(u32::try_from(buf.len()).ok()?);
        }
        Some((buf, offsets))
    }

    /// The pre-check over the entries of [`Self::dict_as_page`], one search
    /// per entry, or one per page when `page`: the entries passing.
    pub fn dict_precheck(&self, dict: &(Vec<u8>, Vec<u32>), page: bool) -> usize {
        let (buf, offsets) = dict;
        if !page {
            return offsets
                .windows(2)
                .filter(|w| {
                    buf.get(w[0] as usize..w[1] as usize)
                        .is_some_and(|c| self.matcher.precheck_passes(c))
                })
                .count();
        }
        let Some(entries) = offsets.len().checked_sub(1) else {
            return 0;
        };
        let mut present = crate::dict_values::Validity::unset(entries);
        for k in 0..entries {
            present.set(k);
        }
        let page = crate::body_match::ValuePage {
            values: buf,
            offsets,
            present: Some(&present),
        };
        let mut scratch = self.scratch.borrow_mut();
        self.matcher
            .precheck_page(page, &mut scratch)
            .map_or(0, |w| w.iter().map(|w| w.count_ones() as usize).sum())
    }

    /// One kernel call over every `every`th row, with a fresh dictionary
    /// memo and the page buffers kept from the previous call: the rows kept.
    pub fn run(&self, every: usize) -> Result<usize, LogSegError> {
        self.run_with(every, BODY_PAGE_DENSITY)
    }

    /// [`Self::run`] with the page-level pre-check at any density.
    pub fn run_page(&self, every: usize) -> Result<usize, LogSegError> {
        self.run_with(every, usize::MAX)
    }

    /// The matcher.
    pub fn matcher(&self) -> &BodyMatch {
        &self.matcher
    }

    fn run_with(&self, every: usize, density: usize) -> Result<usize, LogSegError> {
        let mut sel = RowSelection::every(self.rows(), every);
        let mut memo = DictArmMemo {
            body_page: self.scratch.take(),
            ..DictArmMemo::default()
        };
        let out = body_kernel(&self.matcher, 0, &self.block, &mut memo, &mut sel, density);
        self.scratch.replace(memo.body_page);
        out?;
        Ok(sel.count())
    }
}

/// An object's first block, decoded whole, and one `HasWord` or `AnyHasWord`
/// arm compiled against the object, so the crate's bench times
/// [`word_kernel`] on a block the writer and the decoder built. Public only
/// for that bench; not part of the supported API.
#[doc(hidden)]
pub struct WordKernelBench {
    col: u32,
    matcher: WordQuery,
    precheck: Option<WordPrecheck>,
    block: DecodedBlock,
    scratch: std::cell::RefCell<PageScratch>,
}

impl WordKernelBench {
    /// `pred`, a `HasWord` or `AnyHasWord` on a string column, over the first
    /// block of `object`.
    pub fn new(object: &[u8], cfg: &RlogConfig, pred: &Predicate) -> Result<Self, LogSegError> {
        let reader = RlogReader::new(object, cfg)?;
        let arm = compile_arms(&reader.stream_dir, &reader.field_dir, &[pred]).pop();
        let Some(Arm::Word {
            col,
            matcher,
            precheck,
        }) = arm
        else {
            return Err(LogSegError::Corrupted("not a word arm on a column".into()));
        };
        let mut scan =
            reader.scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())?;
        scan.next_block_columnar(object)?;
        let block = scan
            .current
            .take()
            .ok_or_else(|| LogSegError::Corrupted("object has no block".into()))?;
        Ok(Self {
            col,
            matcher,
            precheck,
            block,
            scratch: std::cell::RefCell::default(),
        })
    }

    /// The block's rows.
    pub fn rows(&self) -> usize {
        self.block.record_count()
    }

    /// Whether the arm has a page pre-check.
    pub fn has_precheck(&self) -> bool {
        self.precheck.is_some()
    }

    /// The column's dictionary entries; `None` for a plain page.
    pub fn dict_entries(&self) -> Option<usize> {
        match self.block.str_column(self.col) {
            Some(StrColumn::Dict(d)) => Some(d.values().len()),
            _ => None,
        }
    }

    /// One kernel call over every `every`th row, the page pre-check taken
    /// when at least one row in `density` is selected, with a fresh
    /// dictionary memo and the page buffers kept from the previous call: the
    /// rows kept.
    pub fn run(&self, every: usize, density: usize) -> Result<usize, LogSegError> {
        self.run_with(every, density, self.precheck.as_ref())
    }

    /// [`Self::run`] at the kernel's own density threshold.
    pub fn run_default(&self, every: usize) -> Result<usize, LogSegError> {
        self.run(every, WORD_PAGE_DENSITY)
    }

    /// The arm as it was before the page pre-check, over every `every`th
    /// row: the kernel with no pre-check, which runs the matcher on each
    /// selected present plain cell, or once per dictionary entry a selected
    /// row uses. The rows kept.
    pub fn reference(&self, every: usize) -> Result<usize, LogSegError> {
        self.run_with(every, WORD_PAGE_DENSITY, None)
    }

    fn run_with(
        &self,
        every: usize,
        density: usize,
        precheck: Option<&WordPrecheck>,
    ) -> Result<usize, LogSegError> {
        let mut sel = RowSelection::every(self.rows(), every);
        let mut memo = DictArmMemo {
            body_page: self.scratch.take(),
            ..DictArmMemo::default()
        };
        let arm = WordArm {
            index: 0,
            col: self.col,
            matcher: &self.matcher,
            precheck,
        };
        let out = word_kernel(arm, &self.block, &mut memo, &mut sel, density);
        self.scratch.replace(memo.body_page);
        out?;
        Ok(sel.count())
    }
}

/// Whether `needle` occurs in `hay` as a contiguous run of bytes, by a plain
/// window scan: the row-by-row [`eval`] reference the contains kernel's
/// [`ContainsNeedle`] is tested against. An empty needle occurs in every value.
fn contains_bytes(hay: &[u8], needle: &[u8]) -> bool {
    needle.is_empty() || hay.windows(needle.len()).any(|w| w == needle)
}

/// A `Contains` arm's verdict on stream `stream_ref`'s value for `key`: `test`
/// on its resource or scope `Str` value, flipped when `negated`. `false` when
/// the stream has no `Str` value for `key`, a NULL neither `LIKE` nor
/// `NOT LIKE` keeps. A ref past the STREAM_DIR is the same `Corrupted` error
/// [`rebuild_record`] gives.
fn stream_contains(
    stream_dir: &StreamDir,
    stream_ref: u32,
    key: &str,
    negated: bool,
    test: impl FnOnce(&[u8]) -> bool,
) -> Result<bool, LogSegError> {
    let entry = stream_dir
        .entries()
        .get(stream_ref as usize)
        .ok_or_else(|| LogSegError::Corrupted("stream_ref out of range".into()))?;
    let value = stream_attr_pairs(&entry.blob)?
        .into_iter()
        .filter(|(_, v)| !matches!(v, AttrValue::List(_) | AttrValue::Map(_)))
        .find(|(k, _)| k == key)
        .map(|(_, v)| v);
    Ok(match value {
        Some(AttrValue::Str(s)) => test(s.as_bytes()) != negated,
        _ => false,
    })
}

/// Clears from `sel` the rows of an integer column whose value fails `keep`,
/// 64 rows to a word. An absent cell never matches; with `strict` naming the
/// column, an absent cell on a selected row is an error instead.
fn i64_kernel(
    col: Option<&I64Column>,
    strict: Option<u32>,
    sel: &mut RowSelection,
    keep: impl Fn(i64) -> bool,
) -> Result<(), LogSegError> {
    let Some(col) = col else {
        return match strict {
            Some(id) => sel.reject_all_or(missing_i64(id)),
            None => {
                sel.clear();
                Ok(())
            }
        };
    };
    let values = col.values();
    let validity = col.validity();
    for (wi, word) in sel.words.iter_mut().enumerate() {
        if *word == 0 {
            continue;
        }
        let start = wi * 64;
        let chunk = values.get(start..).unwrap_or(&[]);
        let chunk = &chunk[..chunk.len().min(64)];
        let valid = validity_word(validity, wi) & low_bits(chunk.len());
        if let Some(id) = strict
            && *word & !valid != 0
        {
            return Err(missing_i64(id));
        }
        let mut hit = 0u64;
        for (j, &v) in chunk.iter().enumerate() {
            hit |= u64::from(keep(v)) << j;
        }
        *word &= hit & valid;
    }
    Ok(())
}

/// Bits `[64 * wi, 64 * wi + 64)` of an LSB-first validity bitmap; all set
/// when there is no bitmap.
fn validity_word(validity: Option<&[u8]>, wi: usize) -> u64 {
    let Some(bits) = validity else {
        return u64::MAX;
    };
    let mut word = [0u8; 8];
    if let Some(src) = bits.get(wi * 8..) {
        let n = src.len().min(8);
        word[..n].copy_from_slice(&src[..n]);
    }
    u64::from_le_bytes(word)
}

/// A word with its low `n` bits set, `n <= 64`.
fn low_bits(n: usize) -> u64 {
    if n >= 64 { u64::MAX } else { (1u64 << n) - 1 }
}

/// The rows of one block still selected, one bit per row.
struct RowSelection {
    words: Vec<u64>,
}

impl RowSelection {
    fn all(n: usize) -> Self {
        let mut words = vec![u64::MAX; n.div_ceil(64)];
        if let Some(last) = words.last_mut() {
            *last = low_bits(n - (n.div_ceil(64) - 1) * 64);
        }
        RowSelection { words }
    }

    fn is_empty(&self) -> bool {
        self.words.iter().all(|&w| w == 0)
    }

    fn clear(&mut self) {
        self.words.iter_mut().for_each(|w| *w = 0);
    }

    /// Every `every`th of `n` rows, from row 0.
    fn every(n: usize, every: usize) -> Self {
        let mut sel = RowSelection {
            words: vec![0; n.div_ceil(64)],
        };
        for row in (0..n).step_by(every.max(1)) {
            sel.words[row / 64] |= 1u64 << (row % 64);
        }
        sel
    }

    fn count(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }

    /// Clears every row, or returns `err` when any row is still selected:
    /// for a column every selected row must have.
    fn reject_all_or(&mut self, err: LogSegError) -> Result<(), LogSegError> {
        if self.is_empty() { Ok(()) } else { Err(err) }
    }

    /// Keeps the selected rows `keep` accepts, visiting them in row order.
    fn retain(
        &mut self,
        mut keep: impl FnMut(usize) -> Result<bool, LogSegError>,
    ) -> Result<(), LogSegError> {
        for (wi, word) in self.words.iter_mut().enumerate() {
            let mut rest = *word;
            while rest != 0 {
                let bit = rest.trailing_zeros();
                rest &= rest - 1;
                if !keep(wi * 64 + bit as usize)? {
                    *word &= !(1u64 << bit);
                }
            }
        }
        Ok(())
    }

    fn extend_rows(&self, out: &mut Vec<usize>) {
        for (wi, &word) in self.words.iter().enumerate() {
            let mut rest = word;
            while rest != 0 {
                out.push(wi * 64 + rest.trailing_zeros() as usize);
                rest &= rest - 1;
            }
        }
    }
}

// --- exact evaluation -------------------------------------------------------

/// Evaluate the exact filter against one decoded row.
///
/// Free rather than a [`RlogReader`] method because [`BlockScan`] evaluates the
/// same predicate without holding a reader: both need only the two directories.
/// The scan reaches it only for an overflow arm ([`block_survivors`]); the
/// whole-predicate form is the row-by-row oracle the block kernels are tested
/// against.
fn eval(
    stream_dir: &StreamDir,
    field_dir: &FieldDir,
    pred: &Predicate,
    block: &DecodedBlock,
    row: usize,
) -> Result<bool, LogSegError> {
    #[cfg(test)]
    EVAL_CALLS.with(|c| c.set(c.get() + 1));
    Ok(match pred {
        Predicate::And(v) => {
            for p in v {
                if !eval(stream_dir, field_dir, p, block, row)? {
                    return Ok(false);
                }
            }
            true
        }
        Predicate::TsRange { min_ns, max_ns } => {
            let ts = i64_at(block, COL_TS, row)?;
            ts >= *min_ns && ts <= *max_ns
        }
        Predicate::StreamIn(ids) => {
            let r = u32::try_from(i64_at(block, COL_STREAM_REF, row)?)
                .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
            match stream_dir.stream_id(r) {
                Some(sid) => ids.contains(sid),
                None => false,
            }
        }
        Predicate::HasWord { field, word } => {
            let value = field_text(field_dir, field, block, row)?;
            match value {
                Some(bytes) => phrase_match(&bytes, word),
                None => false,
            }
        }
        Predicate::AnyHasWord { field, words } => {
            let value = field_text(field_dir, field, block, row)?;
            match value {
                Some(bytes) => AnyPhraseMatcher::new(words).matches(&bytes),
                None => false,
            }
        }
        Predicate::HasWordTree { field, tree } => {
            let value = field_text(field_dir, field, block, row)?;
            match value {
                Some(bytes) => WordTreeMatcher::new(tree).matches(&bytes),
                None => false,
            }
        }
        Predicate::BodyMatch(m) => {
            m.matches_cell(&str_at(block, COL_BODY, row).unwrap_or_default())?
        }
        Predicate::Equals { field, value } => equals(field_dir, field, value, block, row)?,
        Predicate::Contains {
            key,
            needle,
            negated,
        } => {
            let needle = needle.as_bytes();
            let r = u32::try_from(i64_at(block, COL_STREAM_REF, row)?)
                .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
            let stream =
                stream_contains(stream_dir, r, key, *negated, |v| contains_bytes(v, needle))?;
            let cell = field_dir
                .column(key, FieldType::Str)
                .and_then(|e| block.str_at(e.column_id, row))
                .filter(|c| std::str::from_utf8(c).is_ok());
            let pass = match cell {
                Some(c) => contains_bytes(c, needle) != *negated,
                None => stream,
            };
            pass || field_dir.entries().iter().any(|e| {
                e.name == *key
                    && e.ty != FieldType::Str
                    && get_attr_value(block, e.column_id, e.ty, row).is_some()
            }) || overflow_attr(block, row, key)?.is_some()
        }
        // `NumRange` is prune-only (ADR-0095 decision 6): it drives block
        // pruning through `scan_blocks`'s `prune` channel and is never an exact
        // per-row filter. Reaching exact evaluation means the caller wired it
        // into `content`; it matches every row (a no-op) rather than filtering,
        // and the caller re-evaluates the real, exactly-typed range above the
        // scan.
        Predicate::NumRange { .. } | Predicate::NumNotEq { .. } | Predicate::TraceIdPresent => true,
    })
}

/// The tokenizable text of a field for a row, if present.
fn field_text(
    field_dir: &FieldDir,
    field: &FieldSel,
    block: &DecodedBlock,
    row: usize,
) -> Result<Option<Vec<u8>>, LogSegError> {
    Ok(match field {
        FieldSel::Body => str_at(block, COL_BODY, row),
        FieldSel::SeverityText => str_at(block, COL_SEVERITY_TEXT, row),
        FieldSel::Attr(name) => {
            match field_dir.column(name, FieldType::Str) {
                Some(e) => str_at(block, e.column_id, row),
                // Fall back to an overflow attr of type Str.
                None => overflow_attr(block, row, name)?.and_then(|v| match v {
                    AttrValue::Str(s) => Some(s.into_bytes()),
                    _ => None,
                }),
            }
        }
        FieldSel::BodyPath(path) => match field_dir.selected_column(field, FieldType::Str) {
            Some(e) => str_at(block, e.column_id, row),
            None => match body_text_value(block, row, path, FieldType::Str) {
                Some(AttrValue::Str(s)) => Some(s.into_bytes()),
                _ => None,
            },
        },
    })
}

/// The value of type `ty` at `path` in a row's body text, by the function that
/// extracts it at ingest. `None` for a type no body path has.
fn body_text_value(
    block: &DecodedBlock,
    row: usize,
    path: &[String],
    ty: FieldType,
) -> Option<AttrValue> {
    let body = str_at(block, COL_BODY, row)?;
    let text = std::str::from_utf8(&body).ok()?;
    let value = body_path_value(text, path, BodyPathType::from_field_type(ty)?)?;
    Some(match value {
        BodyPathValue::Str(s) => AttrValue::Str(s.into_owned()),
        BodyPathValue::I64(v) => AttrValue::I64(v),
        BodyPathValue::Bool(v) => AttrValue::Bool(v),
    })
}

fn equals(
    field_dir: &FieldDir,
    field: &FieldSel,
    value: &AttrValue,
    block: &DecodedBlock,
    row: usize,
) -> Result<bool, LogSegError> {
    match field {
        FieldSel::Body | FieldSel::SeverityText => {
            let col = if matches!(field, FieldSel::Body) {
                COL_BODY
            } else {
                COL_SEVERITY_TEXT
            };
            let stored = str_at(block, col, row);
            Ok(match (value, stored) {
                (AttrValue::Str(s), Some(b)) => s.as_bytes() == b.as_slice(),
                _ => false,
            })
        }
        FieldSel::Attr(name) => {
            let (ty, _) = resolve_value(value);
            if let Some(entry) = field_dir.column(name, ty) {
                Ok(attr_equals(block, entry.column_id, ty, value, row))
            } else {
                // Overflow: compare against the decoded attrs_raw value.
                Ok(overflow_attr(block, row, name)?
                    .as_ref()
                    .is_some_and(|v| attr_value_eq(v, value)))
            }
        }
        FieldSel::BodyPath(path) => {
            let (ty, _) = resolve_value(value);
            Ok(match field_dir.selected_column(field, ty) {
                Some(entry) => attr_equals(block, entry.column_id, ty, value, row),
                None => {
                    body_text_value(block, row, path, ty).is_some_and(|v| attr_value_eq(&v, value))
                }
            })
        }
    }
}

/// Looks up an attribute by name in a row's decoded `attrs_raw`, if any.
fn overflow_attr(
    block: &DecodedBlock,
    row: usize,
    name: &str,
) -> Result<Option<AttrValue>, LogSegError> {
    let raw = match block.str_at(crate::record::COL_ATTRS_RAW, row) {
        Some(bytes) => bytes,
        None => return Ok(None),
    };
    let attrs = decode_canonical_attrs(raw)?;
    Ok(attrs.into_iter().find(|(k, _)| k == name).map(|(_, v)| v))
}

/// The column plans for every dynamic column, for block decode. Shared by the
/// whole-object [`RlogReader`] and the ranged [`crate::ranged::RlogRangeReader`]
/// so both decode blocks through one column-plan derivation.
pub(crate) fn column_plans(field_dir: &FieldDir) -> Vec<ColumnPlan> {
    field_dir
        .all_entries()
        .iter()
        .map(|e| ColumnPlan {
            column_id: e.column_id,
            ty: e.ty,
        })
        .collect()
}

/// Rebuilds a full [`LogRecord`] from a decoded row, given the object's
/// STREAM_DIR and FIELD_DIR. Shared by the whole-object [`RlogReader`] and the
/// ranged [`crate::ranged::RlogRangeReader`], so a record decoded through a
/// selective block fetch is byte-for-byte the record the whole-object reader
/// would produce.
pub(crate) fn rebuild_record(
    stream_dir: &StreamDir,
    field_dir: &FieldDir,
    block: &DecodedBlock,
    row: usize,
) -> Result<LogRecord, LogSegError> {
    rebuild_record_projected(stream_dir, field_dir, block, row, true)
}

#[cfg(feature = "test-support")]
thread_local! {
    static RECORDS_REBUILT: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Records this thread has rebuilt from a decoded block row, so a test in a
/// dependent crate can show that a read path builds none.
#[cfg(feature = "test-support")]
pub fn records_rebuilt_on_this_thread() -> u64 {
    RECORDS_REBUILT.with(std::cell::Cell::get)
}

/// [`rebuild_record`] over a possibly column-projected block.
///
/// `strict` is the all-columns contract: every fixed numeric column must be
/// present, and its absence is a `Corrupted` error, because for an unprojected
/// decode absence really does mean the block is malformed. Under a projection
/// (`strict == false`) an undecoded fixed numeric column is expected, so it
/// reads as `0` rather than erroring -- the caller asked not to decode it and
/// must not read the field. `ts` and `stream_ref` are exempt: a
/// [`ColumnSelection`](crate::ColumnSelection) always keeps them, so their
/// absence is a real corruption under either mode and still errors.
///
/// String and fixed-width columns need no mode: they are `Option` at the block
/// level already, so an undecoded one reads as empty/`None` exactly as an
/// absent one does.
pub(crate) fn rebuild_record_projected(
    stream_dir: &StreamDir,
    field_dir: &FieldDir,
    block: &DecodedBlock,
    row: usize,
    strict: bool,
) -> Result<LogRecord, LogSegError> {
    #[cfg(feature = "test-support")]
    RECORDS_REBUILT.with(|n| n.set(n.get() + 1));
    let sref = u32::try_from(i64_at(block, COL_STREAM_REF, row)?)
        .map_err(|_| LogSegError::Corrupted("stream_ref range".into()))?;
    // The STREAM_DIR entry carries both the stream id and the canonical
    // resource+scope blob it was derived from, so a rebuilt record is a
    // faithful round-trip of what the writer was handed.
    let stream_entry = stream_dir
        .entries()
        .get(sref as usize)
        .ok_or_else(|| LogSegError::Corrupted("stream_ref out of range".into()))?;
    let stream_id = stream_entry.stream_id;
    let stream_attrs = stream_entry.blob.clone();
    let severity_text = str_at(block, COL_SEVERITY_TEXT, row)
        .map(string_from_bytes)
        .transpose()?
        .unwrap_or_default();
    let body = str_at(block, COL_BODY, row)
        .map(string_from_bytes)
        .transpose()?
        .unwrap_or_default();
    let trace_id = fixed_at(block, COL_TRACE_ID, row)
        .map(|v| <[u8; 16]>::try_from(v.as_slice()))
        .transpose()
        .map_err(|_| LogSegError::Corrupted("trace_id width".into()))?;
    let span_id = fixed_at(block, COL_SPAN_ID, row)
        .map(|v| <[u8; 8]>::try_from(v.as_slice()))
        .transpose()
        .map_err(|_| LogSegError::Corrupted("span_id width".into()))?;

    let mut attrs = Vec::new();
    for e in field_dir.entries() {
        if let Some(v) = get_attr_value(block, e.column_id, e.ty, row) {
            attrs.push((e.name.clone(), v));
        }
    }
    if let Some(raw) = block.str_at(crate::record::COL_ATTRS_RAW, row) {
        attrs.extend(decode_canonical_attrs(raw)?);
    }

    Ok(LogRecord {
        stream_id,
        stream_attrs,
        ts_ns: i64_at(block, COL_TS, row)?,
        observed_ts_ns: i64_projected(block, COL_OBSERVED_TS, row, strict)?,
        severity_num: i64_projected(block, COL_SEVERITY_NUM, row, strict)? as u8,
        severity_text,
        body,
        trace_id,
        span_id,
        flags: i64_projected(block, COL_FLAGS, row, strict)? as u32,
        attrs,
    })
}

/// A fixed numeric column's value, or `0` when the column was projected away.
/// Under `strict` (an all-columns decode) an absent column is corruption and
/// errors, exactly as before column projection existed.
fn i64_projected(
    block: &DecodedBlock,
    col: u32,
    row: usize,
    strict: bool,
) -> Result<i64, LogSegError> {
    match block.i64_column(col) {
        Some(_) => i64_at(block, col, row),
        None if strict => i64_at(block, col, row),
        None => Ok(0),
    }
}

fn section(footer: &LogFooter, k: u32) -> Result<&SectionDesc, LogSegError> {
    footer
        .section(k)
        .ok_or_else(|| LogSegError::Corrupted(format!("missing section {k}")))
}

/// Reads and decompresses a whole-read section, verifying its crc first.
///
/// This is the section-access path for the whole-read sections STREAM_DIR,
/// FIELD_DIR, and SKIP_IDX (docs/log-segment-format.md): slice the section's
/// stored bytes from `desc`, verify `crc32c` against `desc.crc32c`, reject an
/// `uncomp_len` over `cfg.max_uncomp_section`, then zstd-decompress or pass the
/// raw bytes through, checking the result is exactly `desc.uncomp_len` long.
/// BLOCKS has its own per-block access path and never routes through here. A
/// scan reads BLOOM through its stored bytes and per-entry crcs so a damaged
/// section degrades instead of refusing; the `ravel-cli` inspector reads BLOOM
/// through here on purpose, so that it refuses damage a query is allowed to
/// survive.
///
/// Exposed so tools (the `ravel-cli` inspector) can reconstruct a section from
/// its public [`SectionDesc`] without reimplementing the crc-and-decompress
/// discipline. In this crate, [`RlogReader::new`] and the bloom coverage tests
/// call it.
pub fn read_section(
    bytes: &[u8],
    desc: &SectionDesc,
    cfg: &RlogConfig,
) -> Result<Vec<u8>, LogSegError> {
    read_section_from(bytes, desc, cfg)
}

/// [`read_section`] over any [`ByteSource`].
pub fn read_section_from<S: ByteSource + ?Sized>(
    source: &S,
    desc: &SectionDesc,
    cfg: &RlogConfig,
) -> Result<Vec<u8>, LogSegError> {
    decode_section(
        &source_extent(source, desc.offset, desc.len, "section")?,
        desc,
        cfg,
    )
}

/// [`read_section`], additionally charging the bytes zstd produced to
/// `accounting` (issue #1401 finding 3), the same way
/// [`decode_section_accounted`] does for a caller that has already sliced the
/// section's stored bytes out of an assembled buffer.
pub fn read_section_accounted(
    bytes: &[u8],
    desc: &SectionDesc,
    cfg: &RlogConfig,
    accounting: &ravel_types::accounting::QueryAccounting,
) -> Result<Vec<u8>, LogSegError> {
    read_section_accounted_from(bytes, desc, cfg, accounting)
}

/// [`read_section_accounted`] over any [`ByteSource`].
pub fn read_section_accounted_from<S: ByteSource + ?Sized>(
    source: &S,
    desc: &SectionDesc,
    cfg: &RlogConfig,
    accounting: &ravel_types::accounting::QueryAccounting,
) -> Result<Vec<u8>, LogSegError> {
    decode_section_accounted(
        &source_extent(source, desc.offset, desc.len, "section")?,
        desc,
        cfg,
        accounting,
    )
}

/// The crc-and-decompress half of [`read_section`], taking a section's stored
/// bytes directly (offset 0) rather than slicing them out of a whole object.
///
/// This is what a ranged reader ([`crate::ranged::RlogRangeReader`]) uses: it
/// fetches exactly `[desc.offset, desc.offset + desc.len)` with a ranged GET,
/// so the fetched buffer *is* the stored section, and passes it here. `stored`
/// MUST be exactly `desc.len` bytes. The crc is verified against `desc.crc32c`
/// before any decompression, the `uncomp_len` is rejected above
/// `cfg.max_uncomp_section` before allocating, and the decompressed length must
/// equal `desc.uncomp_len` exactly (the same discipline [`read_section`]
/// applies to a whole-object slice).
pub fn decode_section(
    stored: &[u8],
    desc: &SectionDesc,
    cfg: &RlogConfig,
) -> Result<Vec<u8>, LogSegError> {
    if stored.len() as u64 != desc.len {
        return Err(LogSegError::Corrupted(
            "section stored length != desc.len".into(),
        ));
    }
    if crc32c::crc32c(stored) != desc.crc32c {
        return Err(LogSegError::Corrupted("section crc mismatch".into()));
    }
    if desc.uncomp_len > cfg.max_uncomp_section {
        return Err(LogSegError::Corrupted("section uncomp_len over cap".into()));
    }
    if desc.comp == COMP_ZSTD {
        let raw = ravel_codec::zstd_frame::decompress(stored, desc.uncomp_len as usize)
            .map_err(|e| LogSegError::Corrupted(format!("section zstd: {e}")))?;
        if raw.len() as u64 != desc.uncomp_len {
            return Err(LogSegError::Corrupted("section decompressed length".into()));
        }
        Ok(raw)
    } else {
        if stored.len() as u64 != desc.uncomp_len {
            return Err(LogSegError::Corrupted(
                "raw section length != uncomp_len".into(),
            ));
        }
        Ok(stored.to_vec())
    }
}

/// Bytes zstd produced decoding one section: the produced buffer's own length
/// for a `COMP_ZSTD` section, zero for one stored raw (nothing was
/// decompressed). Used both by [`RlogReader::new`] for the directory sections
/// it opens and by [`decode_section_accounted`] (issue #1401).
fn section_decompressed_len(desc: &SectionDesc, produced: &[u8]) -> u64 {
    if desc.comp == COMP_ZSTD {
        produced.len() as u64
    } else {
        0
    }
}

/// [`decode_section`], additionally charging the bytes zstd produced to
/// `accounting` (issue #1401).
///
/// The charge is the returned buffer's actual length, not `desc.uncomp_len`,
/// for a `COMP_ZSTD` section, and nothing for a raw section (which was copied,
/// not decompressed). `decode_section` has already checked the two are equal for
/// a valid section, so a short or corrupt frame is charged as what it produced
/// only in the error paths it also rejects. Callers pass the phase handle for
/// the phase the read belongs to (`PhaseAccounting::scan`/`plan`), the same way
/// the surrounding fetch already charges its GET requests and bytes.
pub fn decode_section_accounted(
    stored: &[u8],
    desc: &SectionDesc,
    cfg: &RlogConfig,
    accounting: &ravel_types::accounting::QueryAccounting,
) -> Result<Vec<u8>, LogSegError> {
    let produced = decode_section(stored, desc, cfg)?;
    accounting.add_decompressed_bytes(section_decompressed_len(desc, &produced));
    Ok(produced)
}

fn flatten<'p>(pred: &'p Predicate, out: &mut Vec<&'p Predicate>) {
    match pred {
        Predicate::And(v) => {
            for p in v {
                flatten(p, out);
            }
        }
        other => out.push(other),
    }
}

pub(crate) fn i64_at(block: &DecodedBlock, col: u32, row: usize) -> Result<i64, LogSegError> {
    block
        .i64_column(col)
        .and_then(|c| c.get(row))
        .ok_or_else(|| LogSegError::Corrupted(format!("missing i64 col {col}")))
}

fn str_at(block: &DecodedBlock, col: u32, row: usize) -> Option<Vec<u8>> {
    block.str_at(col, row).map(<[u8]>::to_vec)
}

fn fixed_at(block: &DecodedBlock, col: u32, row: usize) -> Option<Vec<u8>> {
    block
        .fixed_col(col)
        .and_then(|c| c.get(row).cloned())
        .flatten()
}

fn string_from_bytes(bytes: Vec<u8>) -> Result<String, LogSegError> {
    String::from_utf8(bytes).map_err(|_| LogSegError::Corrupted("value not utf-8".into()))
}

/// The `AttrValue` for a dynamic column at a row, if present.
fn get_attr_value(block: &DecodedBlock, cid: u32, ty: FieldType, row: usize) -> Option<AttrValue> {
    match ty {
        FieldType::Str => str_at(block, cid, row)
            .and_then(|b| String::from_utf8(b).ok())
            .map(AttrValue::Str),
        FieldType::Bytes => str_at(block, cid, row).map(AttrValue::Bytes),
        FieldType::I64 => block
            .i64_column(cid)
            .and_then(|c| c.get(row))
            .map(AttrValue::I64),
        FieldType::F64 => block
            .f64_col(cid)
            .and_then(|c| c.get(row).copied())
            .flatten()
            .map(|bits| AttrValue::F64(f64::from_bits(bits))),
        FieldType::Bool => block
            .bool_col(cid)
            .and_then(|c| c.get(row).copied())
            .flatten()
            .map(AttrValue::Bool),
    }
}

/// Compares a stored column value at a row against a query value (bit-exact for
/// f64).
fn attr_equals(
    block: &DecodedBlock,
    cid: u32,
    ty: FieldType,
    value: &AttrValue,
    row: usize,
) -> bool {
    match get_attr_value(block, cid, ty, row) {
        Some(stored) => attr_value_eq(&stored, value),
        None => false,
    }
}

/// Value equality that treats f64 by bit pattern (so -0.0 != 0.0 and NaN
/// payloads compare exactly), and canonicalizes list/map on both sides.
fn attr_value_eq(a: &AttrValue, b: &AttrValue) -> bool {
    match (a, b) {
        (AttrValue::F64(x), AttrValue::F64(y)) => x.to_bits() == y.to_bits(),
        // A Bytes column stores a canonicalized list/map; compare a query
        // list/map by its canonical bytes too.
        (AttrValue::Bytes(x), other @ (AttrValue::List(_) | AttrValue::Map(_))) => {
            *x == crate::record::canonical_value_bytes(other)
        }
        (other @ (AttrValue::List(_) | AttrValue::Map(_)), AttrValue::Bytes(y)) => {
            crate::record::canonical_value_bytes(other) == *y
        }
        _ => a == b,
    }
}

/// The resource and scope attribute `(name, value)` pairs a STREAM_DIR blob
/// carries, in blob order (the resource set first, then the scope set). The
/// blob layout is `canonical_attr_bytes(resource) || len+scope_name ||
/// len+scope_version || canonical_attr_bytes(scope)` (see
/// [`crate::record::stream_attrs_bytes`]); the two length-prefixed scope
/// strings are positional, not key-value entries, so they are left out of the
/// pairs.
///
/// Implemented on [`crate::record::decode_stream_attrs`], the reader's decoder,
/// so it refuses exactly the blobs that function refuses, with the same
/// [`LogSegError`] (a scope name or version that is not UTF-8 included). The
/// writer validates every STREAM_DIR blob through this function, which is what
/// keeps it from writing a blob a reader cannot decode.
///
/// Used by the writer's merged-view POSTINGS accumulation (to index the union
/// of a record's stream and per-record attributes). Kept in this crate so the
/// merge does not depend on `ravel-sql`
/// (docs/adrs/0049-rlog-postings.md amendment 2026-08-03).
///
/// Public because the declared-column statistics producers resolve the same
/// merged view: `ravel-ingest`'s flush fold and `ravel-maintain`'s compaction
/// fold both need a stream's attributes to decide what a record that does not
/// set a declared key reads. The blob grammar is frozen, so a second decoder
/// elsewhere would be a copy that can drift from this one.
pub fn stream_attr_pairs(blob: &[u8]) -> Result<Vec<(String, AttrValue)>, LogSegError> {
    let crate::record::StreamAttrs {
        resource: mut pairs,
        scope_attrs,
        ..
    } = crate::record::decode_stream_attrs(blob)?;
    pairs.extend(scope_attrs);
    Ok(pairs)
}

/// Decodes canonical attribute bytes (the write-side [`canonical_attr_bytes`])
/// back into attributes. Used for `attrs_raw` overflow.
///
/// Its bounds, applied to every attribute set and value it decodes:
///
/// * a map entry set nested inside more than [`ATTRS_RAW_MAP_DEPTH_CAP`] maps
///   and lists, the map that holds it included, is refused;
/// * a map or list nested inside [`ATTRS_RAW_READ_DEPTH_CAP`] maps and lists
///   is refused before its entry count is read, so an empty one there is
///   refused too; a scalar there is read;
/// * an attribute set or list with more than
///   [`crate::record::MAX_ATTR_ENTRIES`] entries is refused.
///
/// These are looser than the admission rule
/// ([`crate::record::attr_value_fits_storage`]) because objects written under
/// the older bound exist in storage and must stay readable and rewritable.
/// The writer holds `attrs_raw` to these bounds and no others
/// ([`check_attrs_raw_decodable`]).
pub(crate) fn decode_canonical_attrs(
    bytes: &[u8],
) -> Result<Vec<(String, AttrValue)>, LogSegError> {
    let mut out = Vec::new();
    decode_canonical_attrs_into(bytes, &mut out)?;
    Ok(out)
}

/// [`decode_canonical_attrs`], appending the entries to `out`. On an error
/// `out` may hold some of the entries.
pub(crate) fn decode_canonical_attrs_into(
    bytes: &[u8],
    out: &mut Vec<(String, AttrValue)>,
) -> Result<(), LogSegError> {
    let mut pos = 0usize;
    decode_attr_set_into(bytes, &mut pos, 0, out)?;
    if pos != bytes.len() {
        return Err(LogSegError::Corrupted("attrs_raw trailing bytes".into()));
    }
    Ok(())
}

/// The `attrs_raw` decoder's map bound: a map entry set nested inside more
/// than this many maps and lists, the map that holds it included, is refused.
/// This is the read-side bound every `attrs_raw` value was written under
/// before the admission rule ([`crate::record::MAX_ATTR_DEPTH`], a separate
/// constant with a stricter accounting) existed, so it must not tighten.
const ATTRS_RAW_MAP_DEPTH_CAP: u32 = 32;

/// The `attrs_raw` decoder's stack-safety bound: a map or list nested inside
/// this many maps and lists is refused, before its entry count is read,
/// instead of recursed into. It is above the 100 levels OTLP admission ever
/// accepted, so no `attrs_raw` value admitted through OTLP reaches it. It is
/// not the admission cap ([`crate::record::MAX_ATTR_DEPTH`]).
const ATTRS_RAW_READ_DEPTH_CAP: u32 = 128;

/// The error the `attrs_raw` decoder returns for nesting past its bounds,
/// which the writer also returns when it refuses an overflow value nested
/// past them.
pub(crate) fn attrs_raw_too_deep() -> LogSegError {
    LogSegError::Corrupted("attrs_raw too deep".into())
}

/// Refuses overflow attributes the `attrs_raw` decoder would refuse: `Ok`
/// exactly when [`decode_canonical_attrs`] decodes
/// `canonical_attr_bytes(attrs)`, and otherwise the error that decoder
/// returns for the first refused value in `attrs` order (the encoding sorts
/// entries, so with several refused values the decoder may name another).
///
/// It walks the values through the decoder's own checks, in the decoder's
/// order, instead of encoding and decoding them. The decoder's other refusals
/// (truncation, an unknown tag, a key or string that is not UTF-8, trailing
/// bytes) cannot arise from encoding an [`AttrValue`]. Recursion stops at
/// [`ATTRS_RAW_READ_DEPTH_CAP`], as the decoder's does.
pub(crate) fn check_attrs_raw_decodable(attrs: &[(String, AttrValue)]) -> Result<(), LogSegError> {
    check_attrs_raw_set(attrs, 0)
}

fn check_attrs_raw_set(attrs: &[(String, AttrValue)], depth: u32) -> Result<(), LogSegError> {
    attrs_raw_set_depth(depth)?;
    attrs_raw_set_count(attrs.len() as u64)?;
    attrs
        .iter()
        .try_for_each(|(_, v)| check_attrs_raw_value(v, depth))
}

fn check_attrs_raw_value(value: &AttrValue, depth: u32) -> Result<(), LogSegError> {
    match value {
        AttrValue::List(items) => {
            let inner = attrs_raw_inner_depth(depth)?;
            attrs_raw_list_count(items.len() as u64)?;
            items
                .iter()
                .try_for_each(|v| check_attrs_raw_value(v, inner))
        }
        AttrValue::Map(entries) => check_attrs_raw_set(entries, attrs_raw_inner_depth(depth)?),
        _ => Ok(()),
    }
}

/// The map bound for an attribute set at `depth`, the number of maps and
/// lists enclosing it, the map that holds it included.
fn attrs_raw_set_depth(depth: u32) -> Result<(), LogSegError> {
    if depth > ATTRS_RAW_MAP_DEPTH_CAP {
        return Err(attrs_raw_too_deep());
    }
    Ok(())
}

/// The entry cap for an attribute set of `count` entries.
fn attrs_raw_set_count(count: u64) -> Result<(), LogSegError> {
    if count > crate::record::MAX_ATTR_ENTRIES {
        return Err(LogSegError::Corrupted("attrs_raw count over cap".into()));
    }
    Ok(())
}

/// The entry cap for a list of `n` elements.
fn attrs_raw_list_count(n: u64) -> Result<(), LogSegError> {
    if n > crate::record::MAX_ATTR_ENTRIES {
        return Err(LogSegError::Corrupted("attr list over cap".into()));
    }
    Ok(())
}

/// `depth` is how many maps and lists enclose the set being decoded, the map
/// that holds it included.
fn decode_attr_set(
    bytes: &[u8],
    pos: &mut usize,
    depth: u32,
) -> Result<Vec<(String, AttrValue)>, LogSegError> {
    let mut out = Vec::new();
    decode_attr_set_into(bytes, pos, depth, &mut out)?;
    Ok(out)
}

/// [`decode_attr_set`], appending the entries to `out`.
fn decode_attr_set_into(
    bytes: &[u8],
    pos: &mut usize,
    depth: u32,
    out: &mut Vec<(String, AttrValue)>,
) -> Result<(), LogSegError> {
    attrs_raw_set_depth(depth)?;
    use crate::varint::get_uvarint;
    let count = get_uvarint(bytes, pos)?;
    attrs_raw_set_count(count)?;
    out.reserve((count as usize).min(1 << 12));
    for _ in 0..count {
        let klen = usize::try_from(get_uvarint(bytes, pos)?)
            .map_err(|_| LogSegError::Corrupted("attr key len".into()))?;
        let kend = pos
            .checked_add(klen)
            .ok_or_else(|| LogSegError::Corrupted("attr key overflow".into()))?;
        let kbytes = bytes
            .get(*pos..kend)
            .ok_or_else(|| LogSegError::Corrupted("attr key truncated".into()))?;
        let key = std::str::from_utf8(kbytes)
            .map_err(|_| LogSegError::Corrupted("attr key not utf-8".into()))?
            .to_string();
        *pos = kend;
        let value = decode_attr_value(bytes, pos, depth)?;
        out.push((key, value));
    }
    Ok(())
}

/// The nesting level of a map's or list's contents, given `depth`, the number
/// of maps and lists enclosing the map or list itself; past
/// [`ATTRS_RAW_READ_DEPTH_CAP`] it is refused before any recursion.
fn attrs_raw_inner_depth(depth: u32) -> Result<u32, LogSegError> {
    let inner = depth.saturating_add(1);
    if inner > ATTRS_RAW_READ_DEPTH_CAP {
        return Err(attrs_raw_too_deep());
    }
    Ok(inner)
}

/// `depth` is how many maps and lists enclose the value being decoded.
fn decode_attr_value(bytes: &[u8], pos: &mut usize, depth: u32) -> Result<AttrValue, LogSegError> {
    use crate::varint::{get_uvarint, zigzag_decode};
    let tag = *bytes
        .get(*pos)
        .ok_or_else(|| LogSegError::Corrupted("attr tag truncated".into()))?;
    *pos += 1;
    Ok(match tag {
        1 => {
            let len = usize::try_from(get_uvarint(bytes, pos)?)
                .map_err(|_| LogSegError::Corrupted("attr str len".into()))?;
            let end = pos
                .checked_add(len)
                .ok_or_else(|| LogSegError::Corrupted("attr str overflow".into()))?;
            let s = bytes
                .get(*pos..end)
                .ok_or_else(|| LogSegError::Corrupted("attr str truncated".into()))?;
            let v = std::str::from_utf8(s)
                .map_err(|_| LogSegError::Corrupted("attr str not utf-8".into()))?
                .to_string();
            *pos = end;
            AttrValue::Str(v)
        }
        2 => AttrValue::I64(zigzag_decode(get_uvarint(bytes, pos)?)),
        3 => {
            let s = bytes
                .get(*pos..*pos + 8)
                .ok_or_else(|| LogSegError::Corrupted("attr f64 truncated".into()))?;
            let mut a = [0u8; 8];
            a.copy_from_slice(s);
            *pos += 8;
            AttrValue::F64(f64::from_bits(u64::from_le_bytes(a)))
        }
        4 => {
            let b = *bytes
                .get(*pos)
                .ok_or_else(|| LogSegError::Corrupted("attr bool truncated".into()))?;
            *pos += 1;
            AttrValue::Bool(b != 0)
        }
        5 => {
            let len = usize::try_from(get_uvarint(bytes, pos)?)
                .map_err(|_| LogSegError::Corrupted("attr bytes len".into()))?;
            let end = pos
                .checked_add(len)
                .ok_or_else(|| LogSegError::Corrupted("attr bytes overflow".into()))?;
            let b = bytes
                .get(*pos..end)
                .ok_or_else(|| LogSegError::Corrupted("attr bytes truncated".into()))?
                .to_vec();
            *pos = end;
            AttrValue::Bytes(b)
        }
        6 => {
            let inner = attrs_raw_inner_depth(depth)?;
            let n = get_uvarint(bytes, pos)?;
            attrs_raw_list_count(n)?;
            let mut items = Vec::with_capacity((n as usize).min(1 << 12));
            for _ in 0..n {
                items.push(decode_attr_value(bytes, pos, inner)?);
            }
            AttrValue::List(items)
        }
        7 => AttrValue::Map(decode_attr_set(bytes, pos, attrs_raw_inner_depth(depth)?)?),
        other => {
            return Err(LogSegError::Corrupted(format!("attr tag {other}")));
        }
    })
}

/// A one-stream object of two row groups of four blocks, each group's `svc`
/// chunk a dictionary over three long values of its own, for tests that count
/// dictionary decodes on the scan and the ranged paths.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(crate) mod dict_fixture {
    use super::*;
    use crate::encoding::Enc;
    use crate::footer::open;
    use crate::record::LogRecord;
    use crate::writer::{ObjectIdentity, RlogWriter};
    use ravel_types::logstream::LogStreamId;

    pub(crate) const STREAM: LogStreamId = LogStreamId([5u8; 16]);

    fn word(i: usize) -> String {
        let mut x = 0x9E37_79B9u64.wrapping_mul(i as u64 + 1);
        (0..24)
            .map(|_| {
                x = x
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                char::from(b'a' + ((x >> 33) % 26) as u8)
            })
            .collect()
    }

    /// 32 records, four to a block and four blocks to a group.
    pub(crate) fn two_group_object() -> (Vec<LogRecord>, Vec<u8>) {
        let records: Vec<LogRecord> = (0..32usize)
            .map(|i| LogRecord {
                stream_id: STREAM,
                stream_attrs: crate::record::stream_attrs_bytes(
                    &[("service.name".into(), AttrValue::Str("svc".into()))],
                    "scope",
                    "1",
                    &[],
                ),
                ts_ns: 1_000 + i as i64,
                observed_ts_ns: 1_000 + i as i64,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: "ok".into(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: vec![(
                    "svc".into(),
                    AttrValue::Str(word(3 * (i / 16) + i % 3).repeat(8)),
                )],
            })
            .collect();
        let cfg = RlogConfig {
            block_target_records: 4,
            group_target_blocks: 4,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: [1u8; 16],
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        };
        let mut w = RlogWriter::new(cfg, identity);
        for r in records.clone() {
            w.push(r).expect("push");
        }
        (records, w.finish().expect("finish"))
    }

    pub(crate) fn page_dir(object: &[u8]) -> PageDir {
        let footer = open(object).expect("open");
        let desc = footer.section(kind::PAGE_DIR).expect("PAGE_DIR");
        let raw = read_section(object, desc, &RlogConfig::default()).expect("PAGE_DIR bytes");
        PageDir::decode(&raw).expect("parse PAGE_DIR")
    }

    /// `(dictionary pages, block reads through one)` over the whole object:
    /// one decode per chunk is the first figure, one per block the second.
    pub(crate) fn dictionary_reads(object: &[u8]) -> (u64, u64) {
        let dir = page_dir(object);
        assert_eq!(dir.groups.len(), 2, "fixture must hold two row groups");
        let mut pages = 0u64;
        let mut per_block = 0u64;
        for group in &dir.groups {
            assert_eq!(group.block_count, 4, "fixture groups hold four blocks");
            let mut zstd_dicts = 0;
            for c in &group.chunks {
                if let Some(dict) = c.dict_page() {
                    pages += 1;
                    per_block += u64::from(group.block_count);
                    zstd_dicts += u32::from(dict.comp == COMP_ZSTD);
                }
            }
            assert!(
                zstd_dicts > 0,
                "every group must carry a zstd dictionary, or the byte charge proves nothing"
            );
        }
        (pages, per_block)
    }

    /// `(pages, zstd decompressed bytes)` a whole-object read charges with
    /// every dictionary page charged once per block that reads through it.
    pub(crate) fn per_block_charges(object: &[u8]) -> (u64, u64) {
        let mut pages = 0u64;
        let mut bytes = 0u64;
        for chunk in page_dir(object).groups.iter().flat_map(|g| &g.chunks) {
            let mut blocks: Vec<u32> = chunk.pages.iter().map(|p| p.block).collect();
            blocks.dedup();
            let readers = blocks.len() as u64 - u64::from(chunk.dict_page().is_some());
            for p in &chunk.pages {
                let times = if p.enc == Enc::DictPage { readers } else { 1 };
                pages += times;
                if p.comp == COMP_ZSTD {
                    bytes += p.uncomp_len * times;
                }
            }
        }
        (pages, bytes)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::footer::open;
    use crate::record::LogRecord;
    use crate::writer::{ObjectIdentity, RlogWriter};
    use ravel_types::accounting::QueryAccounting;
    use ravel_types::logstream::{AttrValue, LogStreamId};

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            tenant_hash: [0u8; 16],
            shard: 0,
            writer_id: [0u8; 16],
            writer_epoch: 0,
            writer_seq: 0,
        }
    }

    fn sid(n: u8) -> LogStreamId {
        let mut a = [0u8; 16];
        a[0] = n;
        LogStreamId(a)
    }

    /// Every `Predicate` variant, alone in each channel, against the sections
    /// `scan_blocks` reads for it, then combined arms.
    #[test]
    fn filter_section_reads_per_variant_and_channel() {
        let none = FilterSectionReads::default();
        let bloom = FilterSectionReads {
            bloom: true,
            postings: false,
        };
        let postings = FilterSectionReads {
            bloom: false,
            postings: true,
        };
        let both = FilterSectionReads {
            bloom: true,
            postings: true,
        };
        let attr = |n: &str| FieldSel::Attr(n.to_string());
        let has_word = Predicate::HasWord {
            field: FieldSel::Body,
            word: "w".into(),
        };
        let short_str = Predicate::Equals {
            field: attr("k"),
            value: AttrValue::Str("x".repeat(64)),
        };
        let long_str = Predicate::Equals {
            field: attr("k"),
            value: AttrValue::Str("x".repeat(65)),
        };
        let i64_eq = Predicate::Equals {
            field: attr("k"),
            value: AttrValue::I64(1),
        };
        let body_eq = Predicate::Equals {
            field: FieldSel::Body,
            value: AttrValue::Str("x".into()),
        };
        let contains = Predicate::Contains {
            key: "k".into(),
            needle: "x".into(),
            negated: false,
        };
        let not_contains = Predicate::Contains {
            key: "k".into(),
            needle: "x".into(),
            negated: true,
        };
        let leaf = |w: &str| WordTree::Leaf(w.to_string());
        let not = |t: WordTree| WordTree::Not(Box::new(t));
        let tree = |tree: WordTree| Predicate::HasWordTree {
            field: FieldSel::Body,
            tree,
        };
        let cases: Vec<(&str, Predicate, FilterSectionReads, FilterSectionReads)> = vec![
            // (name, arm, as content, as prune)
            ("And(empty)", Predicate::And(Vec::new()), none, none),
            (
                "TsRange",
                Predicate::TsRange {
                    min_ns: 0,
                    max_ns: 1,
                },
                none,
                none,
            ),
            ("StreamIn", Predicate::StreamIn(vec![sid(1)]), none, none),
            ("HasWord", has_word.clone(), bloom, none),
            ("Equals short Str attr", short_str.clone(), both, postings),
            ("Equals long Str attr", long_str, postings, postings),
            ("Equals I64 attr", i64_eq, postings, postings),
            ("Equals short Str body", body_eq, bloom, none),
            ("Contains", contains.clone(), none, none),
            ("NOT Contains", not_contains, none, none),
            ("HasWordTree NOT root", tree(not(leaf("w"))), none, none),
            ("HasWordTree token-less leaf", tree(leaf(" - ")), none, none),
            (
                "HasWordTree AND of a NOT and a token-less leaf",
                tree(WordTree::And(vec![not(leaf("w")), leaf(" - ")])),
                none,
                none,
            ),
            (
                "HasWordTree OR with a NOT child",
                tree(WordTree::Or(vec![leaf("w"), not(leaf("v"))])),
                none,
                none,
            ),
            (
                "HasWordTree AND with a NOT child",
                tree(WordTree::And(vec![leaf("w"), not(leaf("v"))])),
                bloom,
                none,
            ),
            (
                "HasWordTree empty OR",
                tree(WordTree::Or(Vec::new())),
                bloom,
                none,
            ),
            (
                "BodyMatch regex",
                Predicate::BodyMatch(BodyMatch::regex("charg", Some("i"), false).expect("re")),
                none,
                none,
            ),
            (
                "BodyMatch NOT LIKE",
                Predicate::BodyMatch(BodyMatch::like("%w%", '\\', false, true).expect("like")),
                none,
                none,
            ),
            (
                "NumRange",
                Predicate::NumRange {
                    field: attr("n"),
                    ty: FieldType::I64,
                    min: Some(0),
                    max: None,
                },
                none,
                none,
            ),
            (
                "NumNotEq",
                Predicate::NumNotEq {
                    field: attr("n"),
                    value: 0,
                },
                none,
                none,
            ),
            ("TraceIdPresent", Predicate::TraceIdPresent, none, none),
            (
                "And(Contains, HasWord)",
                Predicate::And(vec![contains.clone(), has_word.clone()]),
                bloom,
                none,
            ),
            (
                "And(And(Contains), short Str attr)",
                Predicate::And(vec![Predicate::And(vec![contains.clone()]), short_str]),
                both,
                postings,
            ),
        ];
        for (name, arm, content, prune) in cases {
            assert_eq!(
                FilterSectionReads::for_scan([&arm], []),
                content,
                "{name} as content"
            );
            assert_eq!(
                FilterSectionReads::for_scan([], [&arm]),
                prune,
                "{name} as prune"
            );
        }
        // Arms from both channels union.
        assert_eq!(
            FilterSectionReads::for_scan(
                [&contains, &has_word],
                [&Predicate::Equals {
                    field: attr("k"),
                    value: AttrValue::Bool(true),
                }]
            ),
            both
        );
    }

    fn rec(stream: u8, ts: i64, body: &str) -> LogRecord {
        LogRecord {
            stream_id: sid(stream),
            stream_attrs: crate::record::stream_attrs_bytes(
                &[(
                    "service.name".into(),
                    AttrValue::Str(format!("svc{stream}")),
                )],
                "scope",
                "1",
                &[],
            ),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: body.into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        }
    }

    fn build(cfg: RlogConfig, recs: Vec<LogRecord>) -> Vec<u8> {
        let mut w = RlogWriter::new(cfg, identity());
        for r in recs {
            w.push(r).expect("push");
        }
        w.finish().expect("finish")
    }

    /// A body regex arm prunes no block (ADR-5086 decision 4), and only the
    /// rows holding its required literal reach the regex. One row to a block,
    /// and no body holds `charg` as a whole token, so a bloom prune by the
    /// literal would drop every block.
    #[test]
    fn body_match_prunes_no_block_and_prechecks_rows() {
        use crate::body_match::{PRECHECK_REJECTS, REGEX_RUNS};
        let bodies = [
            "charging now",
            "recharge",
            "no match here",
            "CHARGED",
            "Discharge-x",
            "other",
        ];
        let recs = bodies
            .iter()
            .enumerate()
            .map(|(i, b)| rec(1, i as i64, b))
            .collect();
        let obj = build(
            RlogConfig {
                block_target_records: 1,
                ..RlogConfig::default()
            },
            recs,
        );
        let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open");
        let q16 = Predicate::BodyMatch(
            BodyMatch::regex(r"(^|[^\p{Alphabetic}\p{N}])charg", Some("i"), false).expect("re"),
        );
        PRECHECK_REJECTS.with(|c| c.set(0));
        REGEX_RUNS.with(|c| c.set(0));
        let (rows, stats) = reader.scan(&q16).expect("scan");
        let mut got: Vec<&str> = rows.iter().map(|r| r.body.as_str()).collect();
        got.sort_unstable();
        assert_eq!(got, ["CHARGED", "charging now"]);
        assert_eq!(stats.blocks_total, 6);
        assert_eq!(stats.blocks_after_bloom, 6, "no block is pruned");
        assert_eq!(PRECHECK_REJECTS.with(std::cell::Cell::get), 2);
        assert_eq!(REGEX_RUNS.with(std::cell::Cell::get), 4);
        assert_eq!(
            FilterSectionReads::for_scan([&q16], []),
            FilterSectionReads::default(),
            "reads neither BLOOM nor POSTINGS"
        );
    }

    /// The rows `body_kernel` keeps, by the production density rule.
    fn body_kernel_rows(m: &BodyMatch, block: &DecodedBlock, mut sel: RowSelection) -> Vec<usize> {
        body_kernel(
            m,
            0,
            block,
            &mut DictArmMemo::default(),
            &mut sel,
            BODY_PAGE_DENSITY,
        )
        .expect("kernel");
        let mut rows = Vec::new();
        sel.extend_rows(&mut rows);
        rows
    }

    fn body_counters() -> (u64, u64) {
        use crate::body_match::{PRECHECK_REJECTS, REGEX_RUNS};
        (
            PRECHECK_REJECTS.with(std::cell::Cell::get),
            REGEX_RUNS.with(std::cell::Cell::get),
        )
    }

    fn body_cells_strategy() -> impl proptest::strategy::Strategy<Value = Vec<Option<String>>> {
        use proptest::prelude::*;
        const WORDS: &[&str] = &[
            "charg", "CHARGE", "xcharg", "ch", "arg", "conn", "Conn", "ab", "AB", "c", " ", "-",
            "é", "",
        ];
        proptest::collection::vec(
            proptest::option::weighted(
                0.8,
                proptest::collection::vec(proptest::sample::select(WORDS), 0..4)
                    .prop_map(|w| w.concat()),
            ),
            0..200,
        )
    }

    /// Patterns with one ASCII case-insensitive needle, a case-sensitive one,
    /// two needles, a `LIKE` and an `ILIKE`, each plain and negated.
    fn body_matchers() -> Vec<BodyMatch> {
        let mut out = Vec::new();
        for negated in [false, true] {
            out.push(
                BodyMatch::regex(r"(^|[^\p{Alphabetic}\p{N}])charg", Some("i"), negated)
                    .expect("re"),
            );
            out.push(BodyMatch::regex("conn", None, negated).expect("re"));
            out.push(BodyMatch::regex("ab.*ch", Some("i"), negated).expect("re"));
            out.push(BodyMatch::like("%arg%", '\\', false, negated).expect("like"));
            out.push(BodyMatch::like("%Conn%", '\\', true, negated).expect("like"));
        }
        out
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(256))]

        /// `body_kernel` keeps exactly the selected rows whose cell
        /// `matches_cell` accepts, absent rows read as the empty cell, on a
        /// plain page and a dictionary page, for a dense selection (the
        /// page-level pre-check) and a sparse one (per cell), negated and
        /// not. On the plain page the pre-check rejects and regex runs are
        /// the per-row counts too.
        #[test]
        fn body_kernel_equals_per_row_matches(
            cells in body_cells_strategy(),
            sparse_from in 0usize..64,
        ) {
            use crate::body_match::{PRECHECK_REJECTS, REGEX_RUNS};
            let n = cells.len();
            let bytes: Vec<Option<Vec<u8>>> =
                cells.iter().map(|c| c.as_ref().map(|s| s.as_bytes().to_vec())).collect();
            let plain = DecodedBlock::with_str_column(
                n,
                COL_BODY,
                StrColumn::Plain(Arc::new(
                    crate::block::PlainColumn::from_cells(&bytes).expect("plain"),
                )),
            );
            let mut entries: Vec<Vec<u8>> = bytes.iter().flatten().cloned().collect();
            entries.sort();
            entries.dedup();
            let ids: Vec<Option<u32>> = bytes
                .iter()
                .map(|c| c.as_ref().map(|c| entries.binary_search(c).expect("entry") as u32))
                .collect();
            let dict = DecodedBlock::with_str_column(
                n,
                COL_BODY,
                StrColumn::dict_with_absent_for_test(&entries, &ids).expect("dict"),
            );
            let sparse = || {
                let mut sel = RowSelection { words: vec![0; n.div_ceil(64)] };
                for row in (sparse_from..n).step_by(64) {
                    sel.words[row / 64] |= 1 << (row % 64);
                }
                sel
            };
            for m in body_matchers() {
                for (label, sel) in [("dense", RowSelection::all(n)), ("sparse", sparse())] {
                    let mut selected = Vec::new();
                    sel.extend_rows(&mut selected);
                    PRECHECK_REJECTS.with(|c| c.set(0));
                    REGEX_RUNS.with(|c| c.set(0));
                    let want: Vec<usize> = selected
                        .iter()
                        .copied()
                        .filter(|&r| m.matches_cell(bytes[r].as_deref().unwrap_or_default()).expect("match"))
                        .collect();
                    let want_counts = body_counters();
                    PRECHECK_REJECTS.with(|c| c.set(0));
                    REGEX_RUNS.with(|c| c.set(0));
                    let got = body_kernel_rows(&m, &plain, RowSelection { words: sel.words.clone() });
                    proptest::prop_assert_eq!(&got, &want, "plain {} {:?} on {:?}", label, m, cells);
                    proptest::prop_assert_eq!(body_counters(), want_counts, "plain {} {:?} counters", label, m);
                    let got = body_kernel_rows(&m, &dict, sel);
                    proptest::prop_assert_eq!(&got, &want, "dict {} {:?} on {:?}", label, m, cells);
                }
            }
        }
    }

    /// The selection densities the kernel test relies on take the paths it
    /// names: a full selection is dense, one row in 64 is not.
    #[test]
    fn body_page_density_splits_dense_from_sparse() {
        let n = 200;
        assert!(RowSelection::all(n).count() * BODY_PAGE_DENSITY >= n);
        assert!(RowSelection::every(n, 64).count() * BODY_PAGE_DENSITY < n);
    }

    /// `n` entries `"{k:03} Charge"` where `k % 3 == charged`, else
    /// `"{k:03} plain"`, sorted as a dictionary's entries are.
    fn numbered_entries(n: usize, charged: usize) -> Vec<Vec<u8>> {
        (0..n)
            .map(|k| {
                let word = if k % 3 == charged { "Charge" } else { "plain" };
                format!("{k:03} {word}").into_bytes()
            })
            .collect()
    }

    /// Row `r`'s body cell for `ids` over `entries`, `None` when absent.
    fn dict_cells(entries: &[Vec<u8>], ids: &[Option<u32>]) -> Vec<Option<Vec<u8>>> {
        ids.iter()
            .map(|id| id.map(|k| entries[k as usize].clone()))
            .collect()
    }

    /// Runs `body_kernel` as arm `index` with `memo` over `sel` and asserts
    /// the rows kept are the selected rows whose `cells` entry
    /// `matches_cell` accepts, an absent row read as the empty cell.
    fn assert_kernel_equals_per_row(
        m: &BodyMatch,
        index: usize,
        block: &DecodedBlock,
        cells: &[Option<Vec<u8>>],
        memo: &mut DictArmMemo,
        mut sel: RowSelection,
        label: &str,
    ) {
        let mut selected = Vec::new();
        sel.extend_rows(&mut selected);
        let want: Vec<usize> = selected
            .into_iter()
            .filter(|&r| {
                m.matches_cell(cells[r].as_deref().unwrap_or_default())
                    .expect("match")
            })
            .collect();
        body_kernel(m, index, block, memo, &mut sel, BODY_PAGE_DENSITY).expect("kernel");
        let mut got = Vec::new();
        sel.extend_rows(&mut got);
        assert_eq!(got, want, "{label}");
    }

    /// One `DictArmMemo` kept across a scan's blocks gives every block the
    /// per-row answer: three blocks sharing one dictionary with the selection
    /// dense, sparse, then dense; a block over a different dictionary after
    /// them; and two body arms with different matchers over the same
    /// dictionary, each at its own arm index.
    #[test]
    fn body_kernel_memo_across_blocks_equals_per_row_matches() {
        let n = 70;
        let charg =
            BodyMatch::regex(r"(^|[^\p{Alphabetic}\p{N}])charg", Some("i"), false).expect("re");
        let plain = BodyMatch::regex("pla.n", None, false).expect("re");
        let first = numbered_entries(n, 0);
        let second = numbered_entries(n, 1);
        let first_values = Arc::new(DictValues::from_entries(&first).expect("dictionary"));
        let second_values = Arc::new(DictValues::from_entries(&second).expect("dictionary"));
        let ids: Vec<Option<u32>> = (0..n)
            .map(|r| (r % 11 != 5).then_some(((r * 13) % n) as u32))
            .collect();
        let block_over = |values: &Arc<DictValues>| {
            DecodedBlock::with_str_column(
                n,
                COL_BODY,
                StrColumn::dict_over_for_test(Arc::clone(values), &ids).expect("dict"),
            )
        };
        let first_cells = dict_cells(&first, &ids);
        let second_cells = dict_cells(&second, &ids);
        let blocks = [
            block_over(&first_values),
            block_over(&first_values),
            block_over(&first_values),
        ];
        let sparse = || RowSelection::every(n, 64);
        assert!(sparse().count() * BODY_PAGE_DENSITY < n, "sparse is sparse");

        let mut memo = DictArmMemo::default();
        for (i, (block, sel)) in blocks
            .iter()
            .zip([RowSelection::all(n), sparse(), RowSelection::all(n)])
            .enumerate()
        {
            let label = format!("shared dictionary, block {i}");
            assert_kernel_equals_per_row(&charg, 0, block, &first_cells, &mut memo, sel, &label);
        }
        let other = block_over(&second_values);
        for sel in [RowSelection::all(n), sparse()] {
            let label = "a different dictionary after them";
            assert_kernel_equals_per_row(&charg, 0, &other, &second_cells, &mut memo, sel, label);
        }

        let mut memo = DictArmMemo::default();
        for (i, block) in blocks.iter().enumerate() {
            for (index, m) in [(0, &charg), (1, &plain)] {
                let label = format!("arm {index}, block {i}");
                let sel = RowSelection::all(n);
                assert_kernel_equals_per_row(m, index, block, &first_cells, &mut memo, sel, &label);
            }
        }
    }

    /// The page path runs exactly when the selection is at least one row in
    /// `BODY_PAGE_DENSITY` of the page's rows (a dictionary's entries): at the
    /// threshold, not one row under it, for a full selection, and for one row
    /// only when the page is that one row; on a plain page and on a
    /// dictionary page. Every case keeps the per-row answer.
    #[test]
    fn body_kernel_takes_the_page_path_by_density() {
        let n = 70;
        let m = BodyMatch::regex(r"(^|[^\p{Alphabetic}\p{N}])charg", Some("i"), false).expect("re");
        let entries = numbered_entries(n, 2);
        let ids: Vec<Option<u32>> = (0..n).map(|r| Some(r as u32)).collect();
        let cells = dict_cells(&entries, &ids);
        let plain = DecodedBlock::with_str_column(
            n,
            COL_BODY,
            StrColumn::Plain(Arc::new(
                crate::block::PlainColumn::from_cells(&cells).expect("plain"),
            )),
        );
        let dict = DecodedBlock::with_str_column(
            n,
            COL_BODY,
            StrColumn::dict_with_absent_for_test(&entries, &ids).expect("dict"),
        );
        let one_cell = vec![Some(b"a charge".to_vec())];
        let one_plain = DecodedBlock::with_str_column(
            1,
            COL_BODY,
            StrColumn::Plain(Arc::new(
                crate::block::PlainColumn::from_cells(&one_cell).expect("plain"),
            )),
        );
        let one_dict = DecodedBlock::with_str_column(
            1,
            COL_BODY,
            StrColumn::dict_with_absent_for_test(&[b"a charge".to_vec()], &[Some(0)])
                .expect("dict"),
        );
        let at_threshold = || RowSelection::every(n, 7);
        let under = || RowSelection::every(n, 8);
        assert_eq!(at_threshold().count() * BODY_PAGE_DENSITY, n);
        assert_eq!(under().count() + 1, at_threshold().count());
        let one_row = || {
            let mut sel = RowSelection::every(n, 64);
            sel.words[1] = 0;
            sel
        };
        assert_eq!(one_row().count(), 1);
        type Case<'a> = (
            &'a str,
            &'a DecodedBlock,
            &'a [Option<Vec<u8>>],
            RowSelection,
            bool,
        );
        let cases: [Case<'_>; 10] = [
            (
                "plain at the threshold",
                &plain,
                &cells,
                at_threshold(),
                true,
            ),
            ("plain under it", &plain, &cells, under(), false),
            ("plain full", &plain, &cells, RowSelection::all(n), true),
            ("plain one row of 70", &plain, &cells, one_row(), false),
            (
                "plain one row of 1",
                &one_plain,
                &one_cell,
                RowSelection::all(1),
                true,
            ),
            ("dict at the threshold", &dict, &cells, at_threshold(), true),
            ("dict under it", &dict, &cells, under(), false),
            ("dict full", &dict, &cells, RowSelection::all(n), true),
            ("dict one row of 70", &dict, &cells, one_row(), false),
            (
                "dict one row of 1",
                &one_dict,
                &one_cell,
                RowSelection::all(1),
                true,
            ),
        ];
        for (label, block, cells, sel, page) in cases {
            BODY_PAGE_PRECHECKS.with(|c| c.set(0));
            let mut memo = DictArmMemo::default();
            assert_kernel_equals_per_row(&m, 0, block, cells, &mut memo, sel, label);
            assert_eq!(
                BODY_PAGE_PRECHECKS.with(std::cell::Cell::get),
                u64::from(page),
                "{label}: page path"
            );
        }
    }

    // --- the word arm's page pre-check (issue #5198) ------------------------

    fn word_counters() -> (u64, u64, u64) {
        (
            WORD_PAGE_PRECHECKS.with(std::cell::Cell::get),
            WORD_PRECHECK_REJECTS.with(std::cell::Cell::get),
            WORD_MATCHER_RUNS.with(std::cell::Cell::get),
        )
    }

    fn reset_word_counters() {
        WORD_PAGE_PRECHECKS.with(|c| c.set(0));
        WORD_PRECHECK_REJECTS.with(|c| c.set(0));
        WORD_MATCHER_RUNS.with(|c| c.set(0));
    }

    /// A word query's arm on `body`, built as [`word_arm`] builds it.
    fn body_word_arm(matcher: WordQuery) -> Arm {
        Arm::Word {
            col: COL_BODY,
            precheck: word_precheck(&matcher),
            matcher,
        }
    }

    /// The rows [`word_kernel`] keeps for `arm` over `sel` at `density`, with
    /// a fresh memo.
    fn word_rows(
        arm: &Arm,
        block: &DecodedBlock,
        mut sel: RowSelection,
        density: usize,
    ) -> Vec<usize> {
        let Arm::Word {
            col,
            matcher,
            precheck,
        } = arm
        else {
            panic!("a word arm");
        };
        let arm = WordArm {
            index: 0,
            col: *col,
            matcher,
            precheck: precheck.as_ref(),
        };
        word_kernel(arm, block, &mut DictArmMemo::default(), &mut sel, density).expect("kernel");
        let mut rows = Vec::new();
        sel.extend_rows(&mut rows);
        rows
    }

    /// `cells` as a plain `body` page and as a dictionary `body` page.
    fn plain_and_dict(cells: &[Option<Vec<u8>>]) -> [(&'static str, DecodedBlock); 2] {
        let n = cells.len();
        let plain = DecodedBlock::with_str_column(
            n,
            COL_BODY,
            StrColumn::Plain(Arc::new(
                crate::block::PlainColumn::from_cells(cells).expect("plain"),
            )),
        );
        let mut entries: Vec<Vec<u8>> = cells.iter().flatten().cloned().collect();
        entries.sort();
        entries.dedup();
        let ids: Vec<Option<u32>> = cells
            .iter()
            .map(|c| {
                c.as_ref()
                    .map(|c| entries.binary_search(c).expect("entry") as u32)
            })
            .collect();
        let dict = DecodedBlock::with_str_column(
            n,
            COL_BODY,
            StrColumn::dict_with_absent_for_test(&entries, &ids).expect("dict"),
        );
        [("plain", plain), ("dict", dict)]
    }

    /// A `~` in a written `msg` cell is stored as the byte 0xff.
    fn word_tilde_to_ff(b: &[u8]) -> Option<Vec<u8>> {
        b.contains(&b'~').then(|| {
            b.iter()
                .map(|&c| if c == b'~' { 0xff } else { c })
                .collect()
        })
    }

    /// The acceptance fixture's `msg` cells, labelled, `None` absent, as
    /// written (a `~` is stored as 0xff).
    fn word_fixture() -> Vec<(&'static str, Option<String>)> {
        vec![
            ("ERROR", Some("ERROR".into())),
            ("Error here", Some("Error here".into())),
            ("an eRRoR.", Some("an eRRoR.".into())),
            ("errors", Some("errors".into())),
            ("terror", Some("terror".into())),
            ("ends in err", Some("x err".into())),
            ("starts with or", Some("or y".into())),
            ("error then é", Some("error é".into())),
            ("é then error", Some("é error".into())),
            ("é glued to error", Some("éerror".into())),
            ("empty", Some(String::new())),
            ("absent", None),
            ("invalid UTF-8", Some("error ~".into())),
            ("U+0130 mixed", Some("\u{130}stanbul Calling".into())),
            ("U+0130 upper", Some("\u{130}STANBUL".into())),
            ("U+212A", Some("\u{212A}ey rotated".into())),
            ("A x100", Some("A".repeat(100))),
            ("A x66", Some("A".repeat(66))),
            ("Place  ORDER", Some("Place  ORDER".into())),
            ("order place", Some("order place".into())),
            ("neither", Some("nothing to see".into())),
            ("U+017F", Some("i\u{17F}tanbul".into())),
            (
                "fullwidth",
                Some("\u{FF25}\u{FF32}\u{FF32}\u{FF2F}\u{FF32}".into()),
            ),
            ("error in the last cell", Some("error last".into())),
        ]
    }

    /// The acceptance test of the word pre-check (issue #5198). One
    /// writer-built block holding the fixture, written alone (a plain page)
    /// and as the first of four such blocks in a row group (a dictionary
    /// page), all rows selected, so the pre-check runs.
    /// Each row's verdict equals the listed one and `reference_phrase_match`:
    /// a re-cased ASCII word is kept, a byte hit that is not the token is not,
    /// a hit split over two cells is not, a body holding the token through
    /// Unicode case folding (U+0130, U+212A) without its ASCII bytes is kept,
    /// and a word past the 64-byte token cap is kept on a body holding its
    /// first 64 bytes. The rejects counted are exactly the ASCII cells
    /// without the needles' bytes.
    #[test]
    fn word_precheck_keeps_recased_and_non_ascii_bodies() {
        let fixture = word_fixture();
        let stored: Vec<Option<Vec<u8>>> = fixture
            .iter()
            .map(|(_, c)| {
                c.as_ref().map(|c| {
                    word_tilde_to_ff(c.as_bytes()).unwrap_or_else(|| c.as_bytes().to_vec())
                })
            })
            .collect();
        let error = &[
            "ERROR",
            "Error here",
            "an eRRoR.",
            "error then é",
            "é then error",
            "error in the last cell",
        ];
        let long = "a".repeat(70);
        // (query, words when an AnyHasWord, rows kept, rows rejected unread)
        type Query<'a> = (Predicate, Vec<String>, Vec<&'a str>, u64);
        let any_error_key: Vec<&str> = error.iter().copied().chain(["U+212A"]).collect();
        let has = |word: &str| Predicate::HasWord {
            field: FieldSel::Attr("msg".into()),
            word: word.into(),
        };
        let queries: Vec<Query<'_>> = vec![
            (has("error"), vec!["error".into()], error.to_vec(), 8),
            (
                has("istanbul"),
                vec!["istanbul".into()],
                vec!["U+0130 mixed", "U+0130 upper"],
                14,
            ),
            (has("key"), vec!["key".into()], vec!["U+212A"], 14),
            (has(&long), vec![long.clone()], vec!["A x100", "A x66"], 12),
            (
                has("place order"),
                vec!["place order".into()],
                vec!["Place  ORDER"],
                12,
            ),
            (
                Predicate::AnyHasWord {
                    field: FieldSel::Attr("msg".into()),
                    words: vec!["error".into(), "key".into()],
                },
                vec!["error".into(), "key".into()],
                any_error_key,
                8,
            ),
        ];
        let ascii_rows = stored.iter().flatten().filter(|c| c.is_ascii()).count();
        assert_eq!(ascii_rows, 14, "the fixture's all-ASCII present cells");
        let mut counts = Vec::new();

        // One copy of the fixture in one block is a plain page; four copies,
        // one to a block, share a row group dictionary.
        for copies in [1usize, 4] {
            let recs: Vec<LogRecord> = (0..copies)
                .flat_map(|_| fixture.iter().map(|(_, c)| c.clone()))
                .enumerate()
                .map(|(i, c)| {
                    let attrs = c
                        .map(|c| attr("msg", AttrValue::Str(c)))
                        .into_iter()
                        .collect();
                    rec_attrs(0, i as i64, "b", attrs)
                })
                .collect();
            let cfg = RlogConfig {
                block_target_records: fixture.len(),
                ..RlogConfig::default()
            };
            let mut w = RlogWriter::new(cfg, identity()).with_str_cell_rewrite(word_tilde_to_ff);
            for r in recs {
                w.push(r).expect("push");
            }
            let obj = w.finish().expect("finish");
            let reader = RlogReader::new(&obj, &cfg).expect("open");
            let mut scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .expect("scan");
            scan.next_block_columnar(&obj).expect("decode");
            let block = scan.current.take().expect("a first block");
            let n = block.record_count();
            assert_eq!(n, fixture.len(), "the first block holds one copy");
            let msg = reader
                .field_dir
                .column("msg", FieldType::Str)
                .expect("msg")
                .column_id;
            let page = match (copies, block.str_column(msg)) {
                (1, Some(StrColumn::Plain(_))) => "plain",
                (4, Some(StrColumn::Dict(d))) => {
                    assert_eq!(d.values().len(), 23, "one entry per distinct present cell");
                    "dict"
                }
                (_, other) => panic!("{copies} copies: unexpected page {}", other.is_some()),
            };
            let row_cell = |row: usize| &stored[row];
            for (pred, words, kept, rejects) in &queries {
                let arms = compile_arms(&reader.stream_dir, &reader.field_dir, &[pred]);
                assert!(
                    matches!(&arms[..], [Arm::Word { col, precheck: Some(_), .. }] if *col == msg),
                    "{pred:?}: one word arm on msg with a pre-check"
                );
                reset_word_counters();
                let mut sel = RowSelection::all(n);
                apply_arm(
                    &arms[0],
                    0,
                    &reader.stream_dir,
                    &block,
                    &mut DictArmMemo::default(),
                    &mut ScanStats::default(),
                    &mut sel,
                )
                .expect("kernel");
                let (prechecks, rejected, _) = word_counters();
                let mut got = Vec::new();
                sel.extend_rows(&mut got);
                for (row, &(label, _)) in fixture.iter().enumerate() {
                    let verdict = got.contains(&row);
                    assert_eq!(
                        verdict,
                        kept.contains(&label),
                        "{page} {pred:?}: row {row} ({label})"
                    );
                    let reference = row_cell(row).as_deref().is_some_and(|c| {
                        words
                            .iter()
                            .any(|w| crate::phrase::reference_phrase_match(c, w))
                    });
                    assert_eq!(
                        verdict, reference,
                        "{page} {pred:?}: row {row} ({label}) against the oracle"
                    );
                }
                counts.push((page, pred, prechecks, rejected, *rejects));
            }
        }
        // Checked after every verdict, so a wrong verdict is reported first.
        assert_eq!(counts.len(), 2 * queries.len());
        for (page, pred, prechecks, rejected, rejects) in counts {
            assert_eq!(prechecks, 1, "{page} {pred:?}: one page pre-check");
            assert_eq!(
                rejected, rejects,
                "{page} {pred:?}: ASCII cells without the bytes"
            );
        }
    }

    /// The bodies and queries [`word_precheck_agrees_with_the_tokenizer`]
    /// draws from: query words, and bytes that hold them only partly or only
    /// through Unicode case folding.
    fn word_vocab() -> Vec<String> {
        vec![
            "error".into(),
            "key".into(),
            "istanbul".into(),
            "place order".into(),
            "err".into(),
            "or".into(),
            "a".repeat(70),
            "é".into(),
            "straße".into(),
            "x9".into(),
            "to connect".into(),
        ]
    }

    /// Bytes a body is built from beside the query words.
    const WORD_NOISE: &[&[u8]] = &[
        b" ",
        b"  ",
        b"-",
        b"",
        b".",
        b"terror",
        b"errors",
        b"keys",
        b"order",
        b"place",
        b"AAAAAAAA",
        b"\xff",
        "é".as_bytes(),
        "\u{3000}".as_bytes(),
        "\u{212A}".as_bytes(),
        "\u{130}".as_bytes(),
    ];

    /// One body piece: a vocabulary word with ASCII letters re-cased by
    /// `mask`, and with `k` and `i` spelled U+212A and U+0130 when `fold`; or
    /// a noise piece.
    fn word_piece(vocab: &[String], pick: usize, mask: u64, fold: bool) -> Vec<u8> {
        let total = vocab.len() + WORD_NOISE.len();
        let pick = pick % total;
        let Some(word) = vocab.get(pick) else {
            return WORD_NOISE[pick - vocab.len()].to_vec();
        };
        let mut out = String::new();
        for (i, ch) in word.chars().enumerate() {
            match ch {
                'k' if fold => out.push('\u{212A}'),
                'i' if fold => out.push('\u{130}'),
                c if c.is_ascii_alphabetic() && mask >> (i % 64) & 1 == 1 => {
                    out.push(c.to_ascii_uppercase())
                }
                c => out.push(c),
            }
        }
        out.into_bytes()
    }

    /// The word kernel keeps exactly the rows `reference_phrase_match`
    /// keeps, for single words, phrases and word lists (some with no
    /// tokens, some past eight words), on plain and dictionary pages,
    /// at selections from every row to one in 64, at the production
    /// density and with the page pre-check forced. Bodies mix ASCII,
    /// non-ASCII, invalid UTF-8 and re-cased or case-folded copies of
    /// the query's words, with empty and absent cells. Over the run the
    /// production density takes the page path and rejects cells unread, so
    /// the run cannot pass without the pre-check having decided rows.
    #[test]
    fn word_precheck_agrees_with_the_tokenizer() {
        use proptest::prelude::{any, prop};
        use proptest::test_runner::{Config, TestCaseError, TestRunner};

        let vocab = word_vocab();
        let (prechecks, rejects) = (std::cell::Cell::new(0u64), std::cell::Cell::new(0u64));
        let mut runner = TestRunner::new(Config {
            cases: 512,
            source_file: Some(file!()),
            ..Config::default()
        });
        let strategy = (
            prop::collection::vec(
                prop::option::weighted(
                    0.9,
                    prop::collection::vec((0usize..64, any::<u64>(), any::<bool>()), 0..6),
                ),
                0..150,
            ),
            prop::collection::vec((0usize..64, 0usize..3), 1..11),
            any::<bool>(),
            1usize..=64,
        );
        let run = runner.run(&strategy, |(cells, query, any, every)| {
            let cells: Vec<Option<Vec<u8>>> = cells
                .into_iter()
                .map(|c| {
                    c.map(|parts| {
                        parts
                            .into_iter()
                            .flat_map(|(p, m, f)| word_piece(&vocab, p, m, f))
                            .collect()
                    })
                })
                .collect();
            // A query word is one to three vocabulary words, or a word with
            // no tokens.
            let words: Vec<String> = query
                .iter()
                .map(|&(p, len)| {
                    if p >= vocab.len() * 5 {
                        return " - ".to_string();
                    }
                    (0..=len)
                        .map(|j| vocab[(p + j) % vocab.len()].as_str())
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect();
            let (matcher, words) = if any {
                (WordQuery::Any(AnyPhraseMatcher::new(&words)), words)
            } else {
                let w = words[0].clone();
                (WordQuery::One(PhraseMatcher::new(&w)), vec![w])
            };
            let arm = body_word_arm(matcher);
            let n = cells.len();
            let want: Vec<usize> = (0..n)
                .step_by(every)
                .filter(|&r| {
                    cells[r].as_deref().is_some_and(|c| {
                        words
                            .iter()
                            .any(|w| crate::phrase::reference_phrase_match(c, w))
                    })
                })
                .collect();
            for (page, block) in plain_and_dict(&cells) {
                for density in [WORD_PAGE_DENSITY, usize::MAX] {
                    reset_word_counters();
                    let got = word_rows(&arm, &block, RowSelection::every(n, every), density);
                    if density == WORD_PAGE_DENSITY {
                        let (p, r, _) = word_counters();
                        prechecks.set(prechecks.get() + p);
                        rejects.set(rejects.get() + r);
                    }
                    if got != want {
                        return Err(TestCaseError::fail(format!(
                            "{page} density {density} every {every} words {words:?} \
                             cells {cells:?}: got {got:?}, want {want:?}"
                        )));
                    }
                }
            }
            Ok(())
        });
        if let Err(e) = run {
            panic!("{e}");
        }
        assert!(
            prechecks.get() > 0,
            "the production density never took the page path"
        );
        assert!(
            rejects.get() > 0,
            "the page pre-check never rejected a cell unread"
        );
    }

    /// On a fixed fixture the matcher runs on exactly the cells with a byte
    /// hit plus the non-ASCII cells without one, and the pre-check rejects
    /// the rest: on an all-ASCII page (where the page's ASCII test decides)
    /// and on a mixed one (where each cell's does), plain and dictionary.
    #[test]
    fn the_tokenizer_decides_every_hit() {
        let ascii: Vec<Option<Vec<u8>>> = [
            Some("ERROR one"),
            Some("errors"),
            Some("x err"),
            Some("or y"),
            None,
            Some("nothing"),
            Some(""),
            Some("an error"),
        ]
        .iter()
        .map(|c| c.map(|c| c.as_bytes().to_vec()))
        .collect();
        let mut mixed = ascii.clone();
        mixed.extend(
            [
                "é error".as_bytes(),
                "é nothing".as_bytes(),
                b"\xff error",
                b"\xff nothing",
                "\u{130}stanbul".as_bytes(),
            ]
            .iter()
            .map(|c| Some(c.to_vec())),
        );
        let arm = body_word_arm(WordQuery::One(PhraseMatcher::new("error")));
        // (cells, cells with a hit, non-ASCII cells without one, rows kept)
        type Case<'a> = (&'a str, &'a [Option<Vec<u8>>], u64, u64, Vec<usize>);
        let cases: [Case<'_>; 2] = [
            ("all ASCII", &ascii, 3, 0, vec![0, 7]),
            ("mixed", &mixed, 5, 3, vec![0, 7, 8]),
        ];
        for (label, cells, hits, non_ascii, kept) in cases {
            let present = cells.iter().flatten().count() as u64;
            for (page, block) in plain_and_dict(cells) {
                reset_word_counters();
                let got = word_rows(
                    &arm,
                    &block,
                    RowSelection::all(cells.len()),
                    WORD_PAGE_DENSITY,
                );
                assert_eq!(got, kept, "{label} {page}: rows kept");
                let (prechecks, rejects, runs) = word_counters();
                assert_eq!(prechecks, 1, "{label} {page}");
                assert_eq!(runs, hits + non_ascii, "{label} {page}: matcher runs");
                assert_eq!(
                    rejects,
                    present - hits - non_ascii,
                    "{label} {page}: rejects"
                );
            }
        }
    }

    /// A selection under one row in `WORD_PAGE_DENSITY` of the page's rows (a
    /// dictionary's entries) takes no page pre-check: every selected present
    /// cell goes to the matcher, and the rows kept are the matcher's. The
    /// same selection forced onto the page path keeps the same rows.
    #[test]
    fn a_sparse_selection_takes_no_word_page_precheck() {
        let n = 200;
        let cells: Vec<Option<Vec<u8>>> = (0..n)
            .map(|r| match r % 3 {
                0 => Some(format!("an Error {r}").into_bytes()),
                1 => None,
                _ => Some(format!("terror {r}").into_bytes()),
            })
            .collect();
        let entries = cells.iter().flatten().count();
        assert_eq!(entries, 133, "every present cell its own entry");
        let arm = body_word_arm(WordQuery::One(PhraseMatcher::new("error")));
        let sparse = || RowSelection::every(n, 64);
        assert!(
            sparse().count() * WORD_PAGE_DENSITY < entries,
            "sparse is sparse"
        );
        for (page, block) in plain_and_dict(&cells) {
            reset_word_counters();
            let got = word_rows(&arm, &block, sparse(), WORD_PAGE_DENSITY);
            // Rows 0, 64, 128 and 192 are selected; 64 is absent and 128
            // holds the bytes but not the word.
            assert_eq!(got, [0, 192], "{page}");
            assert_eq!(
                word_counters(),
                (0, 0, 3),
                "{page}: no pre-check; the matcher on each present cell"
            );
            reset_word_counters();
            let forced = word_rows(&arm, &block, sparse(), usize::MAX);
            assert_eq!(forced, [0, 192], "{page} forced");
            assert_eq!(word_counters().0, 1, "{page}: forced onto the page path");
        }
    }

    /// A sparse selection on a dictionary whose word pass a dense block
    /// already stored decides its entries through that pass, with the same
    /// memo: the page is not searched again, the ASCII entries without the
    /// bytes are rejected unread, and the rows kept are the matcher's.
    #[test]
    fn a_sparse_block_rejects_through_the_pass_a_dense_block_stored() {
        let n = 200;
        let cells: Vec<Option<Vec<u8>>> = (0..n)
            .map(|r| match (r % 3, r % 2) {
                (0, _) => Some(format!("an Error {r}").into_bytes()),
                (1, _) => None,
                (_, 0) => Some(format!("terror {r}").into_bytes()),
                _ => Some(format!("nothing {r}").into_bytes()),
            })
            .collect();
        let entries = cells.iter().flatten().count();
        assert_eq!(entries, 133, "every present cell its own entry");
        let arm = body_word_arm(WordQuery::One(PhraseMatcher::new("error")));
        let Arm::Word {
            col,
            matcher,
            precheck,
        } = &arm
        else {
            panic!("a word arm");
        };
        let [_, (_, block)] = plain_and_dict(&cells);
        let kernel = |memo: &mut DictArmMemo, mut sel: RowSelection, density: usize| {
            let arm = WordArm {
                index: 0,
                col: *col,
                matcher,
                precheck: precheck.as_ref(),
            };
            word_kernel(arm, &block, memo, &mut sel, density).expect("kernel");
            let mut rows = Vec::new();
            sel.extend_rows(&mut rows);
            rows
        };
        let mut memo = DictArmMemo::default();

        // Every even row: 100 rows, dense against 133 entries.
        reset_word_counters();
        let dense = kernel(&mut memo, RowSelection::every(n, 2), WORD_PAGE_DENSITY);
        let want_dense: Vec<usize> = (0..n).step_by(2).filter(|&r| r % 3 == 0).collect();
        assert_eq!(dense, want_dense, "dense rows");
        let (prechecks, rejects, _) = word_counters();
        assert_eq!(prechecks, 1, "the dense block stores the pass");
        assert_eq!(rejects, 0, "every selected even row holds the bytes");

        // Rows 5, 69 and 197 are odd, so no entry of theirs is memoized yet;
        // 5 and 197 hold no bytes of the word, 69 holds the word.
        let sparse_sel = || {
            let mut sel = RowSelection::all(n);
            sel.retain(|row| Ok(row % 64 == 5)).expect("retain");
            sel
        };
        assert!(
            sparse_sel().count() * WORD_PAGE_DENSITY < entries,
            "sparse is sparse"
        );
        reset_word_counters();
        let sparse = kernel(&mut memo, sparse_sel(), WORD_PAGE_DENSITY);
        assert_eq!(sparse, [69], "sparse rows");
        assert_eq!(
            word_counters(),
            (0, 2, 1),
            "no new pre-check; rows 5 and 197 rejected through the stored pass; \
             the matcher on row 69 alone"
        );
        let mut fresh = DictArmMemo::default();
        reset_word_counters();
        assert_eq!(
            kernel(&mut fresh, sparse_sel(), WORD_PAGE_DENSITY),
            sparse,
            "a fresh memo keeps the same rows"
        );
        assert_eq!(
            word_counters(),
            (0, 0, 3),
            "without a stored pass the matcher runs on each present cell"
        );
    }

    /// The blocks of a row group share its dictionary, and a dense word arm
    /// pre-checks its entries once for all of them, beside its one memo.
    #[test]
    fn a_dictionary_is_prechecked_once_for_its_blocks() {
        const LO: [&str; 3] = ["x", "x y", "Z"];
        let recs: Vec<LogRecord> = (0..24)
            .map(|i| {
                rec_attrs(
                    0,
                    i,
                    "b",
                    vec![attr("lo", AttrValue::Str(LO[(i % 3) as usize].into()))],
                )
            })
            .collect();
        let cfg = RlogConfig {
            block_target_records: 6,
            ..RlogConfig::default()
        };
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open object");
        let pred = Predicate::HasWord {
            field: FieldSel::Attr("lo".into()),
            word: "x".into(),
        };
        reset_word_counters();
        let memos = DICT_WORD_MEMOS.with(std::cell::Cell::get);
        let mut scan = reader
            .scan_blocks(&pred, &[], &ColumnSelection::all())
            .expect("scan");
        let (mut rows, mut dict_blocks) = (0, 0);
        let lo = reader
            .field_dir
            .column("lo", FieldType::Str)
            .expect("lo")
            .column_id;
        while let Some(view) = scan.next_block_columnar(&obj).expect("decode") {
            rows += view.surviving_count();
            let block = scan.current.as_ref().expect("decoded");
            dict_blocks += usize::from(matches!(block.str_column(lo), Some(StrColumn::Dict(_))));
        }
        assert_eq!(scan.stats().blocks_scanned, 4);
        assert_eq!(dict_blocks, 4, "every block reads the dictionary");
        assert_eq!(rows, 16, "the rows whose lo is \"x\" or \"x y\"");
        assert_eq!(DICT_WORD_MEMOS.with(std::cell::Cell::get) - memos, 1);
        let (prechecks, rejects, runs) = word_counters();
        assert_eq!(prechecks, 1, "one pre-check for the dictionary");
        assert_eq!(
            (rejects, runs),
            (1, 2),
            "\"Z\" rejected, two entries matched"
        );
    }

    /// A query with no tokens gets no pre-check and keeps every present row;
    /// a `HasWordTree` arm never runs the pre-check.
    #[test]
    fn no_precheck_for_an_empty_query_or_a_tree() {
        let cells: Vec<Option<Vec<u8>>> = vec![
            Some(b"error".to_vec()),
            None,
            Some(b"key".to_vec()),
            Some(Vec::new()),
            Some(b"\xff".to_vec()),
            Some(b"other".to_vec()),
        ];
        let n = cells.len();
        let empty = body_word_arm(WordQuery::One(PhraseMatcher::new(" - ")));
        assert!(matches!(empty, Arm::Word { precheck: None, .. }));
        let none_words = body_word_arm(WordQuery::Any(AnyPhraseMatcher::new(&["error", "--"])));
        assert!(matches!(none_words, Arm::Word { precheck: None, .. }));
        let tree = WordTree::Or(vec![
            WordTree::Leaf("error".into()),
            WordTree::Not(Box::new(WordTree::Leaf("key".into()))),
        ]);
        let tree_arm = body_word_arm(WordQuery::Tree(WordTreeMatcher::new(&tree)));
        assert!(matches!(tree_arm, Arm::Word { precheck: None, .. }));
        for (page, block) in plain_and_dict(&cells) {
            for (label, arm, want) in [
                ("no tokens", &empty, vec![0, 2, 3, 4, 5]),
                ("a word with no tokens", &none_words, vec![0, 2, 3, 4, 5]),
                // `NOT key` holds for the empty, invalid and `other` cells.
                ("tree", &tree_arm, vec![0, 3, 4, 5]),
            ] {
                reset_word_counters();
                for density in [WORD_PAGE_DENSITY, usize::MAX] {
                    let got = word_rows(arm, &block, RowSelection::all(n), density);
                    assert_eq!(got, want, "{page} {label}");
                }
                assert_eq!(word_counters().0, 0, "{page} {label}: no page pre-check");
            }
        }
    }

    /// The on-object stored bytes of a section (`[offset, offset+len)`).
    fn section_stored<'a>(obj: &'a [u8], desc: &SectionDesc) -> &'a [u8] {
        let start = desc.offset as usize;
        &obj[start..start + desc.len as usize]
    }

    /// An object whose directory sections AND block pages clear the writer's
    /// compression floor and are stored `COMP_ZSTD`, so decoding either produces
    /// strictly more bytes than it read: 200 distinct streams (a distinct
    /// `service.name` each), each with a long, highly compressible body so its
    /// `body` page is well over the 512-byte page floor and zstd-encoded.
    fn object_with_zstd_dirs() -> Vec<u8> {
        let cfg = RlogConfig::default();
        let body = "log message body ".repeat(200);
        let mut recs = Vec::new();
        for s in 0..200u8 {
            recs.push(rec(s, i64::from(s), &body));
        }
        build(cfg, recs)
    }

    /// A section descriptor of `kind`, asserted to be zstd-compressed so its
    /// `uncomp_len` is the exact byte count one decode produces. (The writer
    /// stores every whole-read directory section `COMP_ZSTD` unconditionally, so
    /// this holds for any object; `uncomp_len` may be below `len` for a tiny
    /// section zstd could not shrink, which does not change what one decode
    /// produces.)
    fn zstd_section(obj: &[u8], k: u32) -> SectionDesc {
        let footer = open(obj).expect("open");
        let desc = *footer.section(k).expect("section present");
        assert_eq!(
            desc.comp, COMP_ZSTD,
            "fixture section {k} must be zstd-compressed for this test"
        );
        desc
    }

    /// One `decode_section_accounted` charges exactly the section's `uncomp_len`
    /// (the bytes zstd produced), and N calls charge exactly N times it. The
    /// pre-fix `decode_section` charged nothing, so this reads 0 there; the
    /// flipped line is the `add_decompressed_bytes` call in
    /// `decode_section_accounted` (issue #1401).
    #[test]
    fn decode_section_accounted_charges_uncomp_len_per_read() {
        let obj = object_with_zstd_dirs();
        let cfg = RlogConfig::default();
        let desc = zstd_section(&obj, kind::STREAM_DIR);
        let stored = section_stored(&obj, &desc);
        let acct = QueryAccounting::new();

        let raw = decode_section_accounted(stored, &desc, &cfg, &acct).expect("decode");
        assert_eq!(
            raw.len() as u64,
            desc.uncomp_len,
            "decode produces uncomp_len"
        );
        assert_eq!(
            acct.snapshot().decompressed_bytes,
            desc.uncomp_len,
            "one section read charges exactly the section's uncomp_len"
        );

        // Four more reads: the counter is exactly five times the section.
        for _ in 0..4 {
            decode_section_accounted(stored, &desc, &cfg, &acct).expect("decode");
        }
        assert_eq!(
            acct.snapshot().decompressed_bytes,
            desc.uncomp_len * 5,
            "N reads charge exactly N times the section's uncomp_len"
        );
    }

    /// Two sections of DIFFERENT uncompressed size sum to the byte, so a counter
    /// that charged the wrong section, `desc.len` instead of `uncomp_len`, or
    /// double-charged one would miss the exact total (issue #1401).
    #[test]
    fn decode_section_accounted_sums_two_distinct_sections() {
        let obj = object_with_zstd_dirs();
        let cfg = RlogConfig::default();
        let stream_desc = zstd_section(&obj, kind::STREAM_DIR);
        let field_desc = zstd_section(&obj, kind::FIELD_DIR);
        assert_ne!(
            stream_desc.uncomp_len, field_desc.uncomp_len,
            "the two sections must differ in uncompressed size for this test"
        );
        let acct = QueryAccounting::new();
        decode_section_accounted(
            section_stored(&obj, &stream_desc),
            &stream_desc,
            &cfg,
            &acct,
        )
        .expect("decode stream_dir");
        decode_section_accounted(section_stored(&obj, &field_desc), &field_desc, &cfg, &acct)
            .expect("decode field_dir");
        assert_eq!(
            acct.snapshot().decompressed_bytes,
            stream_desc.uncomp_len + field_desc.uncomp_len,
            "two distinct sections sum to the byte"
        );
    }

    /// A raw (`COMP_NONE`) section decodes without decompression, so it charges
    /// nothing: the counter is bytes zstd PRODUCED, not bytes copied. The writer
    /// always zstd-compresses whole-read sections, so this synthesizes a raw
    /// section descriptor (the shape `decode_section`'s `COMP_NONE` branch and a
    /// ranged reader over an uncompressed section both accept).
    #[test]
    fn decode_section_accounted_charges_nothing_for_raw_section() {
        let cfg = RlogConfig::default();
        let payload = b"an uncompressed section body".to_vec();
        let desc = SectionDesc {
            kind: kind::STREAM_DIR,
            offset: 0,
            len: payload.len() as u64,
            crc32c: crc32c::crc32c(&payload),
            comp: crate::footer::COMP_NONE,
            uncomp_len: payload.len() as u64,
            prefix_len: 0,
        };
        let acct = QueryAccounting::new();
        let raw = decode_section_accounted(&payload, &desc, &cfg, &acct).expect("decode raw");
        assert_eq!(raw, payload, "a raw section decodes to its own bytes");
        assert_eq!(
            acct.snapshot().decompressed_bytes,
            0,
            "a raw section was copied, not decompressed, so it charges nothing"
        );
    }

    /// A whole-object scan's `ScanStats.decompressed_bytes` is the object's
    /// zstd directory total plus every zstd block page it decodes, and it grows
    /// only as blocks are drained: opening the reader seeds the directory total,
    /// each `next_block` adds that block's produced page bytes. A second scan of
    /// the same reader reports the same figure, proving the seed is per-scan and
    /// not accumulated across scans (issue #1401).
    #[test]
    fn scan_stats_decompressed_bytes_covers_open_and_pages() {
        let obj = object_with_zstd_dirs();
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        // The seed equals the sum of the object's zstd directory sections.
        let footer = open(&obj).expect("open");
        let mut open_total = 0u64;
        for k in [
            kind::STREAM_DIR,
            kind::FIELD_DIR,
            kind::SKIP_IDX,
            kind::PAGE_DIR,
        ] {
            let desc = *footer.section(k).expect("section");
            if desc.comp == COMP_ZSTD {
                open_total += desc.uncomp_len;
            }
        }
        assert!(
            open_total > 0,
            "fixture must have at least one zstd directory"
        );

        // Independent reference for the page total below (issue #1401 finding
        // 4): every page PAGE_DIR lists, across every group and chunk, summed
        // by its own `uncomp_len` when it is stored COMP_ZSTD and contributing
        // nothing when it is raw -- read straight from the directory rather
        // than through `decode_v4_block`'s own counters, and gated on each
        // page's own `comp` field rather than assumed, so a charge that only
        // covers the first page of each block (which would still clear a bare
        // `> open_total` bound) is caught by the sum falling short.
        let page_desc = *footer.section(kind::PAGE_DIR).expect("PAGE_DIR section");
        let page_dir_raw = read_section(&obj, &page_desc, &cfg).expect("decode PAGE_DIR");
        let page_dir = PageDir::decode(&page_dir_raw).expect("parse PAGE_DIR");
        let mut page_total = 0u64;
        for group in &page_dir.groups {
            for chunk in &group.chunks {
                for page in &chunk.pages {
                    if page.comp == COMP_ZSTD {
                        page_total += page.uncomp_len;
                    }
                }
            }
        }
        assert!(page_total > 0, "fixture must decode at least one zstd page");

        let mut cursor = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        // Before any block is decoded the figure is exactly the open-time total.
        assert_eq!(cursor.stats().decompressed_bytes, open_total);
        while cursor.next_block(&obj).expect("next").is_some() {}
        let total = cursor.stats().decompressed_bytes;
        assert_eq!(
            total,
            open_total + page_total,
            "draining every block adds exactly the zstd pages PAGE_DIR lists, \
             on top of the open total"
        );

        // A second, independent scan reports the identical figure: the seed is
        // per-scan, not accumulated onto the reader.
        let mut again = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");
        while again.next_block(&obj).expect("next").is_some() {}
        assert_eq!(
            again.stats().decompressed_bytes,
            total,
            "a re-scan of the same reader charges the same, not double"
        );
    }

    /// A scan over two row groups of four blocks decodes each dictionary page
    /// once per chunk, not once per block, and still returns every record in
    /// order. The scan's stats still charge each block for the dictionary it
    /// reads through, so they match a per-block decode exactly.
    ///
    /// Wrong implementations this rules out, each shown failing: no cache (a
    /// decode per block); a cache cleared before every block; a reused
    /// dictionary left out of `pages_decoded` or of `decompressed_bytes`. It
    /// does not pin the cache's residency: a cache that never empties on a
    /// group change passes it too, since each group has one chunk per column.
    #[test]
    fn scan_decodes_each_dictionary_page_once_per_chunk() {
        let (records, object) = dict_fixture::two_group_object();
        let (dict_pages, per_block) = dict_fixture::dictionary_reads(&object);
        assert!(per_block > dict_pages, "{per_block} vs {dict_pages}");
        let (charged_pages, charged_bytes) = dict_fixture::per_block_charges(&object);

        let reader = RlogReader::new(&object, &RlogConfig::default()).expect("open");
        // No block survives this range, so the scan's decompressed bytes are
        // the directories alone.
        let (none, dirs) = reader
            .scan(&Predicate::TsRange {
                min_ns: 0,
                max_ns: 10,
            })
            .expect("empty scan");
        assert!(none.is_empty());
        let before = dict_page_decodes();
        let (rows, stats) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(dict_page_decodes() - before, dict_pages);
        assert_eq!(rows, records);
        assert_eq!(
            (stats.pages_decoded, stats.pages_skipped),
            (charged_pages, 0)
        );
        assert_eq!(
            stats.decompressed_bytes - dirs.decompressed_bytes,
            charged_bytes
        );

        // A projection that drops `svc` skips its dictionary in every block
        // and decodes none, so decoded plus skipped is the same figure.
        let mut narrow = reader
            .scan_blocks(
                &Predicate::And(Vec::new()),
                &[],
                &ColumnSelection::fixed_only(),
            )
            .expect("scan");
        let before = dict_page_decodes();
        while narrow.next_block(&object).expect("next").is_some() {}
        let narrow = narrow.stats();
        assert_eq!(dict_page_decodes() - before, 0);
        assert_eq!(narrow.pages_decoded + narrow.pages_skipped, charged_pages);
    }

    /// A record carrying `cols` int columns and `cols` string columns, all
    /// present in every row, so each is its own dynamic column and contributes
    /// at least one value page per block: the object is wide enough that a
    /// block's page count dwarfs 1.
    fn wide_rec(ts: i64, cols: usize) -> LogRecord {
        let mut attrs = Vec::with_capacity(2 * cols);
        for c in 0..cols as i64 {
            attrs.push((format!("i{c}"), AttrValue::I64(ts * 31 + c)));
            attrs.push((format!("s{c}"), AttrValue::Str(format!("v{c}-{ts}"))));
        }
        LogRecord {
            stream_id: sid(0),
            stream_attrs: crate::record::stream_attrs_bytes(
                &[("service.name".into(), AttrValue::Str("svc".into()))],
                "scope",
                "1",
                &[],
            ),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: format!("body {ts}"),
            trace_id: Some([(ts % 251) as u8; 16]),
            span_id: Some([(ts % 251) as u8; 8]),
            flags: ts as u32 & 0xf,
            attrs,
        }
    }

    /// The number of resident page-location handles the pruned survivor list
    /// holds: one whole-object block index per surviving block, never one per
    /// page. `BlockLoc` is `Copy` (asserted below), so an entry cannot own a
    /// `Vec<PageLoc>`, and the sum is the survivor count.
    fn resident_page_locations(scan: &BlockScan) -> usize {
        scan.blocks.len()
    }

    /// The version-4 survivor list holds one shared copy of the page metadata
    /// and resolves each block's pages at decode time, so the pruning stage
    /// retains one fixed-size handle per surviving block, not that block's page
    /// list: the resident page-location count is the surviving-block count, not
    /// blocks times pages-per-block (issue #760).
    #[test]
    fn v4_scan_survivor_list_is_o_surviving_blocks_not_blocks_times_pages() {
        // A survivor entry is a fixed-size Copy handle. `Vec<PageLoc>` is not
        // `Copy`, so the pre-#760 shape (a per-block page vector in `BlockLoc`)
        // would not compile here: this pins the O(1)-per-survivor structure at
        // compile time, so the resident count below cannot silently regress to
        // one PageLoc per page.
        fn assert_copy<T: Copy>() {}
        assert_copy::<BlockLoc>();

        // A wide (50 dynamic columns => >=50 pages/block), long (8 blocks over
        // 2 row groups) version-4 object.
        const COLS: usize = 25; // 25 int + 25 str = 50 dynamic columns
        const RECS_PER_BLOCK: usize = 4;
        const BLOCKS: usize = 8;
        const GROUP: usize = 4; // 8 blocks / 4-block groups = 2 groups
        let cfg = RlogConfig {
            block_target_records: RECS_PER_BLOCK,
            group_target_blocks: GROUP,
            ..RlogConfig::default()
        };
        let recs: Vec<LogRecord> = (0..(BLOCKS * RECS_PER_BLOCK) as i64)
            .map(|ts| wide_rec(ts, COLS))
            .collect();
        let obj = build(cfg, recs);

        let reader = RlogReader::new(&obj, &cfg).expect("open reader");
        let dir = reader.page_dir.clone();
        assert_eq!(dir.block_count(), BLOCKS as u64, "8 blocks as configured");
        assert_eq!(
            dir.groups.len(),
            2,
            "8 blocks at a 4-block group is 2 groups"
        );

        // Pages per block: the wide corpus makes this comfortably >= 50, so
        // blocks x pages is an order of magnitude above the block count.
        let pages_per_block: Vec<usize> = (0..BLOCKS as u32)
            .map(|b| dir.block_pages(b).expect("block in dir").len())
            .collect();
        let min_p = *pages_per_block.iter().min().expect("blocks");
        assert!(
            min_p >= 50,
            "fixture must be wide: pages-per-block {pages_per_block:?} (min {min_p}) must be >= 50"
        );
        let total_pages: usize = pages_per_block.iter().sum();

        // Shape 1: all blocks survive (predicate-free scan).
        let all = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan all");
        assert_eq!(all.blocks.len(), BLOCKS, "all 8 blocks survive");
        // One shared copy of the page metadata, not one per survivor.
        assert!(
            Arc::ptr_eq(&all.page_dir, &reader.page_dir),
            "the scan shares the reader's one decoded PAGE_DIR"
        );
        let all_resident = resident_page_locations(&all);
        println!(
            "all-survive: survivors={} resident_page_locations={all_resident} \
             (pre-#760 would retain total_pages={total_pages} across 8 blocks x {min_p}+ pages)",
            all.blocks.len()
        );
        assert_eq!(
            all_resident, BLOCKS,
            "resident page-location handles must equal the surviving-block count"
        );
        assert_ne!(
            all_resident, total_pages,
            "the survivor list must not hold one handle per page (blocks x pages)"
        );

        // Shape 2: all blocks pruned but one. Each block holds 4 consecutive
        // ts; [0,3] is exactly block 0, so the ts prune drops the other 7.
        let one = reader
            .scan_blocks(
                &Predicate::TsRange {
                    min_ns: 0,
                    max_ns: 3,
                },
                &[],
                &ColumnSelection::all(),
            )
            .expect("scan one");
        assert_eq!(one.blocks.len(), 1, "ts range [0,3] leaves exactly block 0");
        let one_resident = resident_page_locations(&one);
        println!(
            "one-survivor: survivors={} resident_page_locations={one_resident} \
             (pre-#760 would retain pages_per_block[0]={} for the surviving block)",
            one.blocks.len(),
            pages_per_block[0]
        );
        assert_eq!(
            one_resident, 1,
            "one surviving block retains exactly one resident page-location handle"
        );
        assert_ne!(
            one_resident, pages_per_block[0],
            "the surviving block must not hold its whole page list resident"
        );
    }

    /// Resolving each survivor's pages lazily, out of the shared PAGE_DIR at
    /// decode time, does not depend on how those pages were placed: the same
    /// corpus written across several row groups and written as one decodes to
    /// the same records, in the same order, over a multi-block, multi-page,
    /// wide-column segment.
    ///
    /// The two objects differ in exactly where every page landed, so a
    /// resolution that mixed up two blocks' pages, or shifted a page offset,
    /// diverges here. The exact `ts` sequence is pinned alongside, so a decode
    /// that agreed with itself while dropping or reordering rows also fails.
    #[test]
    fn lazy_page_resolution_does_not_depend_on_the_row_group_size() {
        const COLS: usize = 25;
        const RECS: i64 = 32;
        let many_groups = RlogConfig {
            block_target_records: 4,
            group_target_blocks: 4,
            ..RlogConfig::default()
        };
        let one_group = RlogConfig {
            group_target_blocks: usize::MAX,
            ..many_groups
        };
        let recs: Vec<LogRecord> = (0..RECS).map(|ts| wide_rec(ts, COLS)).collect();

        let many = build(many_groups, recs.clone());
        let one = build(one_group, recs);
        assert_ne!(many, one, "the two placements must be different bytes");

        let cfg = RlogConfig::default();
        let reader_many = RlogReader::new(&many, &cfg).expect("open many-group");
        let reader_one = RlogReader::new(&one, &cfg).expect("open one-group");
        assert_eq!(
            (reader_many.row_group_count(), reader_one.row_group_count()),
            (2, 1),
            "32 records at 4 per block is 8 blocks: 2 groups at 4 per group, 1 when ungrouped"
        );

        let pred = Predicate::And(Vec::new());
        let (rows_many, _) = reader_many.scan(&pred).expect("scan many-group");
        let (rows_one, _) = reader_one.scan(&pred).expect("scan one-group");

        let ts: Vec<i64> = rows_many.iter().map(|r| r.ts_ns).collect();
        assert_eq!(
            ts,
            (0..RECS).collect::<Vec<_>>(),
            "every record comes back exactly once, in stored order"
        );
        assert_eq!(
            rows_many, rows_one,
            "lazy page resolution decodes identically whatever the row group size"
        );
    }

    #[test]
    fn read_section_standalone_valid_and_crc_mismatch() {
        use crate::footer::{COMP_NONE, SectionDesc, kind};

        // A hand-built raw (uncompressed) section: stored bytes are the section
        // payload verbatim, uncomp_len equals its length, crc32c covers it.
        let payload = b"hand-built section bytes".to_vec();
        let cfg = RlogConfig::default();
        let good = SectionDesc {
            kind: kind::STREAM_DIR,
            offset: 0,
            len: payload.len() as u64,
            crc32c: crc32c::crc32c(&payload),
            comp: COMP_NONE,
            uncomp_len: payload.len() as u64,
            prefix_len: 0,
        };
        // Usable without an RlogReader: it takes bytes + a descriptor directly.
        let got = read_section(&payload, &good, &cfg).expect("valid section reads");
        assert_eq!(got, payload);

        // A crc that does not match the stored bytes is a loud Corrupted error,
        // before any decompression or grammar parse.
        let bad = SectionDesc {
            crc32c: good.crc32c ^ 0xFFFF_FFFF,
            ..good
        };
        let err = read_section(&payload, &bad, &cfg).expect_err("crc mismatch rejected");
        assert!(matches!(err, LogSegError::Corrupted(_)), "got {err:?}");
    }

    /// #693 part 2 premise: the write-time `LogFooter.block_count` counter
    /// equals the read-time `ScanStats.blocks_total` and the unpruned survivor
    /// count for a well-formed object, across a single block, a handful, and
    /// enough blocks to span multiple skip-index level-1 groups (FANOUT = 64).
    /// The predicate-free plan fast path substitutes the footer count for the
    /// read-time count, so the two must agree on every object the writer emits.
    ///
    /// They are structurally tied: the writer stamps `block_count` from
    /// `block_spans.len()` and pushes exactly one `Level0Entry` per span, and
    /// `SkipIndex::encode`/`decode` round-trip that entry count, so
    /// `blocks_total` (`skip.l0.len()`) reads back the same counter.
    #[test]
    fn footer_block_count_matches_unpruned_blocks_total() {
        for n in [1usize, 5, 130] {
            let cfg = RlogConfig {
                block_target_records: 1,
                ..RlogConfig::default()
            };
            // block_target_records=1 => one block per record, so n records span
            // n blocks (n=130 > FANOUT spans 3 level-1 groups).
            let recs: Vec<LogRecord> = (0..n as i64).map(|i| rec(0, i, "msg")).collect();
            let obj = build(cfg, recs);

            let footer = open(&obj).expect("open footer");
            assert_eq!(
                footer.block_count, n as u64,
                "n={n}: writer stamps one block per record at block_target_records=1"
            );

            let reader = RlogReader::new(&obj, &cfg).expect("open reader");
            let scan = reader
                .scan_blocks(
                    &Predicate::TsRange {
                        min_ns: i64::MIN,
                        max_ns: i64::MAX,
                    },
                    &[],
                    &ColumnSelection::all(),
                )
                .expect("scan_blocks");
            assert_eq!(
                scan.stats().blocks_total,
                footer.block_count as u32,
                "n={n}: blocks_total == footer.block_count"
            );
            assert_eq!(
                scan.remaining_blocks(),
                footer.block_count as usize,
                "n={n}: unpruned survivor count == footer.block_count"
            );
        }
    }

    #[test]
    fn ts_range_prunes_to_three_blocks() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        // 100 single-record blocks, ts 0..100.
        let recs: Vec<LogRecord> = (0..100).map(|i| rec(0, i, "msg")).collect();
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, stats) = reader
            .scan(&Predicate::TsRange {
                min_ns: 40,
                max_ns: 42,
            })
            .expect("scan");
        assert_eq!(stats.blocks_total, 100);
        assert_eq!(stats.blocks_after_skip, 3);
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn absent_word_prunes_all_blocks() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let recs: Vec<LogRecord> = (0..20).map(|i| rec(0, i, "connection refused")).collect();
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, stats) = reader
            .scan(&Predicate::HasWord {
                field: FieldSel::Body,
                word: "timeout".into(),
            })
            .expect("scan");
        assert_eq!(rows.len(), 0);
        assert_eq!(stats.blocks_after_bloom, 0);
        assert_eq!(stats.blocks_scanned, 0);
    }

    #[test]
    fn word_present_in_one_block() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let mut recs: Vec<LogRecord> = (0..20).map(|i| rec(0, i, "all good")).collect();
        recs[7].body = "request timeout here".into();
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, stats) = reader
            .scan(&Predicate::HasWord {
                field: FieldSel::Body,
                word: "timeout".into(),
            })
            .expect("scan");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ts_ns, 7);
        // Bloom leaves at most a few blocks (target FPR ~1%).
        assert!(stats.blocks_scanned <= 2);
    }

    /// An `AnyHasWord` arm keeps a block when every token of at least one
    /// word passes its bloom: one survivor per block holding a word, none
    /// for a block holding only part of a phrase word.
    #[test]
    fn any_has_word_keeps_blocks_holding_any_whole_word() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let mut recs: Vec<LogRecord> = (0..20).map(|i| rec(0, i, "delta epsilon")).collect();
        recs[3].body = "alpha one".into();
        recs[8].body = "beta two".into();
        recs[12].body = "gamma three".into();
        recs[16].body = "alpha beta".into();
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let scan = |words: &[&str]| {
            let (rows, stats) = reader
                .scan(&Predicate::AnyHasWord {
                    field: FieldSel::Body,
                    words: words.iter().map(|w| w.to_string()).collect(),
                })
                .expect("scan");
            let ts: Vec<i64> = rows.iter().map(|r| r.ts_ns).collect();
            (ts, stats)
        };

        // Either word keeps its blocks: 3 and 16 hold alpha, 12 gamma.
        let (ts, stats) = scan(&["alpha", "gamma"]);
        assert_eq!(ts, vec![3, 12, 16]);
        assert_eq!(stats.blocks_total, 20);
        assert_eq!(stats.blocks_after_bloom, 3);

        // A phrase word needs all its tokens in one block: block 3 holds
        // alpha and block 8 beta, but only block 16 holds both.
        let (ts, stats) = scan(&["alpha beta", "three"]);
        assert_eq!(ts, vec![12, 16]);
        assert_eq!(stats.blocks_after_bloom, 2);
        assert_eq!(stats.blocks_scanned, 2);

        // No word in any block prunes everything; a word with no tokens
        // matches every row and prunes nothing.
        let (ts, stats) = scan(&["absent", "missing word"]);
        assert!(ts.is_empty());
        assert_eq!(stats.blocks_after_bloom, 0);
        let (ts, stats) = scan(&["absent", " - "]);
        assert_eq!(ts.len(), 20);
        assert_eq!(stats.blocks_after_bloom, 20);
    }

    fn leaf(w: &str) -> WordTree {
        WordTree::Leaf(w.to_string())
    }

    fn not(t: WordTree) -> WordTree {
        WordTree::Not(Box::new(t))
    }

    /// The bloom rule of a `HasWordTree` (ADR-5086 decision 3), over a probe
    /// that knows exactly which tokens a block holds: a leaf is possibly true
    /// when every token passes, `Not` and a token-less leaf are unknown, an
    /// `And` is false when any child is, an `Or` only when every child is.
    #[test]
    fn bloom_tree_proves_false_only_through_and_or_and_whole_leaves() {
        let block: &[&[u8]] = &[b"alpha", b"beta"];
        let may = |t: &[u8]| block.contains(&t);
        let possible = |t: &WordTree| BloomTree::new(t).possibly_true(&may);

        assert!(possible(&leaf("alpha")));
        assert!(possible(&leaf("Alpha BETA")));
        assert!(!possible(&leaf("gamma")));
        assert!(!possible(&leaf("alpha gamma")), "every token must pass");
        assert!(possible(&leaf(" - ")), "a token-less leaf is unknown");
        assert_eq!(BloomTree::new(&leaf(" - ")), BloomTree::Unknown);

        // AND: false when any child is.
        assert!(possible(&WordTree::And(vec![leaf("alpha"), leaf("beta")])));
        assert!(!possible(&WordTree::And(vec![
            leaf("alpha"),
            leaf("gamma")
        ])));
        assert!(possible(&WordTree::And(Vec::new())));
        // OR: false only when every child is.
        assert!(possible(&WordTree::Or(vec![leaf("gamma"), leaf("alpha")])));
        assert!(possible(&WordTree::Or(vec![leaf("alpha"), leaf("gamma")])));
        assert!(!possible(&WordTree::Or(vec![leaf("gamma"), leaf("delta")])));
        assert!(!possible(&WordTree::Or(Vec::new())));
        // NOT is unknown whatever its child, so it never prunes, and an
        // unknown child keeps an OR and does not falsify an AND.
        assert!(possible(&not(leaf("gamma"))));
        assert!(possible(&not(leaf("alpha"))));
        assert!(possible(&WordTree::Or(vec![
            leaf("gamma"),
            not(leaf("alpha"))
        ])));
        assert!(!possible(&WordTree::And(vec![
            leaf("gamma"),
            not(leaf("alpha"))
        ])));
        assert_eq!(BloomTree::new(&not(leaf("gamma"))), BloomTree::Unknown);
        // Depth 2: (gamma AND alpha) OR (delta AND beta) is false; flip one
        // inner AND to OR and it is possible.
        assert!(!possible(&WordTree::Or(vec![
            WordTree::And(vec![leaf("gamma"), leaf("alpha")]),
            WordTree::And(vec![leaf("delta"), leaf("beta")]),
        ])));
        assert!(possible(&WordTree::Or(vec![
            WordTree::And(vec![leaf("gamma"), leaf("alpha")]),
            WordTree::Or(vec![leaf("delta"), leaf("beta")]),
        ])));
    }

    /// A `HasWordTree` arm through the reader's scan: its bloom keeps a block
    /// unless the tree is provably false there, its rows are the tree's, and
    /// a NOT at the root prunes no block.
    #[test]
    fn has_word_tree_prunes_by_bloom_and_matches_rows() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let mut recs: Vec<LogRecord> = (0..20).map(|i| rec(0, i, "delta epsilon")).collect();
        recs[3].body = "alpha one".into();
        recs[8].body = "beta two".into();
        recs[12].body = "gamma three".into();
        recs[16].body = "alpha beta".into();
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let scan = |tree: WordTree| {
            let (rows, stats) = reader
                .scan(&Predicate::HasWordTree {
                    field: FieldSel::Body,
                    tree,
                })
                .expect("scan");
            let ts: Vec<i64> = rows.iter().map(|r| r.ts_ns).collect();
            (ts, stats)
        };

        // (alpha AND beta) OR gamma: block 16 for the AND, 12 for gamma; 3
        // and 8 each hold one side of the AND and are pruned.
        let (ts, stats) = scan(WordTree::Or(vec![
            WordTree::And(vec![leaf("alpha"), leaf("beta")]),
            leaf("gamma"),
        ]));
        assert_eq!(ts, vec![12, 16]);
        assert_eq!(stats.blocks_total, 20);
        assert_eq!(stats.blocks_after_bloom, 2);

        // alpha AND NOT beta: the NOT prunes nothing, alpha keeps 3 and 16,
        // and the row match drops 16.
        let (ts, stats) = scan(WordTree::And(vec![leaf("alpha"), not(leaf("beta"))]));
        assert_eq!(ts, vec![3]);
        assert_eq!(stats.blocks_after_bloom, 2);

        // NOT at the root: no block is pruned, and the rows are every row
        // but those holding alpha.
        let (ts, stats) = scan(not(leaf("alpha")));
        assert_eq!(stats.blocks_after_bloom, 20);
        assert_eq!(ts.len(), 18);
        assert!(!ts.contains(&3) && !ts.contains(&16));
    }

    #[test]
    fn phrase_requires_order() {
        let cfg = RlogConfig::default();
        let mut a = rec(0, 1, "connection timeout occurred");
        a.attrs.clear();
        let b = rec(0, 2, "timeout on connection");
        let obj = build(cfg, vec![a, b]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, _) = reader
            .scan(&Predicate::HasWord {
                field: FieldSel::Body,
                word: "connection timeout".into(),
            })
            .expect("scan");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ts_ns, 1);
    }

    #[test]
    fn stream_selection() {
        let cfg = RlogConfig::default();
        let recs = vec![
            rec(1, 1, "a"),
            rec(2, 2, "b"),
            rec(3, 3, "c"),
            rec(2, 4, "d"),
        ];
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, _) = reader
            .scan(&Predicate::StreamIn(vec![sid(2)]))
            .expect("scan");
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.stream_id == sid(2)));
    }

    #[test]
    fn f64_equality_is_bit_exact() {
        let cfg = RlogConfig::default();
        let mut neg = rec(0, 1, "x");
        neg.attrs.push(("v".into(), AttrValue::F64(-0.0)));
        let mut pos = rec(0, 2, "x");
        pos.attrs.push(("v".into(), AttrValue::F64(0.0)));
        let mut nan = rec(0, 3, "x");
        nan.attrs.push((
            "v".into(),
            AttrValue::F64(f64::from_bits(f64::NAN.to_bits() | 0x7)),
        ));
        let obj = build(cfg, vec![neg, pos, nan]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let (rows, _) = reader
            .scan(&Predicate::Equals {
                field: FieldSel::Attr("v".into()),
                value: AttrValue::F64(-0.0),
            })
            .expect("scan");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ts_ns, 1);

        let (rows, _) = reader
            .scan(&Predicate::Equals {
                field: FieldSel::Attr("v".into()),
                value: AttrValue::F64(f64::from_bits(f64::NAN.to_bits() | 0x7)),
            })
            .expect("scan");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ts_ns, 3);
    }

    #[test]
    fn canonical_attrs_roundtrip() {
        use ravel_types::logstream::canonical_attr_bytes;
        let attrs = vec![
            ("s".to_string(), AttrValue::Str("hi".into())),
            ("n".to_string(), AttrValue::I64(-9)),
            ("f".to_string(), AttrValue::F64(-0.0)),
            ("b".to_string(), AttrValue::Bool(true)),
            ("y".to_string(), AttrValue::Bytes(vec![1, 2, 3])),
        ];
        let bytes = canonical_attr_bytes(&attrs);
        let got = decode_canonical_attrs(&bytes).expect("decode");
        // canonical_attr_bytes sorts by (key, value); compare as sets.
        let mut a = attrs;
        let mut b = got;
        a.sort_by(|x, y| x.0.cmp(&y.0));
        b.sort_by(|x, y| x.0.cmp(&y.0));
        for ((ka, va), (kb, vb)) in a.iter().zip(b.iter()) {
            assert_eq!(ka, kb);
            assert!(attr_value_eq(va, vb));
        }
    }

    fn rec_with_svc(ts: i64, svc: &str) -> LogRecord {
        let mut r = rec(0, ts, "msg");
        r.attrs
            .push(("svc".to_string(), AttrValue::Str(svc.to_string())));
        r
    }

    fn build_indexed(cfg: RlogConfig, recs: Vec<LogRecord>, fields: &[&str]) -> Vec<u8> {
        let mut w = RlogWriter::new(cfg, identity())
            .with_indexed_fields(fields.iter().map(|s| s.to_string()).collect());
        for r in recs {
            w.push(r).expect("push");
        }
        w.finish().expect("finish")
    }

    /// Every block containing a matching record survives postings pruning
    /// (soundness), and blocks
    /// proven not to contain the term are pruned before bloom or exact scan
    /// (pruning). 12 blocks of 5 records each, `svc` constant within a block
    /// and cycling through 3 values across blocks, so a probe for one value
    /// prunes to exactly the 4 blocks that carry it.
    #[test]
    fn postings_prune_exactly_and_absent_is_legal() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..60i64 {
            let block = i / 5;
            recs.push(rec_with_svc(i, &format!("s{}", block % 3)));
        }
        let obj = build_indexed(cfg, recs, &["svc"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        // Pruning: "s0" only appears in blocks 0,3,6,9 (4 of 12); postings
        // proves the other 8 absent without touching bloom or BLOCKS.
        let (rows, stats) = reader
            .scan(&Predicate::Equals {
                field: FieldSel::Attr("svc".into()),
                value: AttrValue::Str("s0".into()),
            })
            .expect("scan");
        assert_eq!(stats.blocks_total, 12);
        assert_eq!(stats.blocks_after_postings, 4);
        assert_eq!(stats.blocks_scanned, 4);
        // Soundness: every one of the 20 matching records is present, i.e. no
        // block that actually contains a match was pruned.
        assert_eq!(rows.len(), 20);
        assert!(rows.iter().all(|r| (r.ts_ns / 5) % 3 == 0));

        // A term proven absent everywhere prunes to zero blocks outright.
        let (rows, stats) = reader
            .scan(&Predicate::Equals {
                field: FieldSel::Attr("svc".into()),
                value: AttrValue::Str("nope".into()),
            })
            .expect("scan");
        assert_eq!(stats.blocks_after_postings, 0);
        assert_eq!(rows.len(), 0);
        assert!(!stats.postings_degraded);
    }

    #[test]
    fn no_postings_section_scans_correctly() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let recs: Vec<LogRecord> = (0..20).map(|i| rec_with_svc(i, "s0")).collect();
        // No with_indexed_fields: object has no POSTINGS section at all.
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, stats) = reader
            .scan(&Predicate::Equals {
                field: FieldSel::Attr("svc".into()),
                value: AttrValue::Str("s0".into()),
            })
            .expect("scan");
        assert_eq!(rows.len(), 20);
        assert!(!stats.postings_degraded);
        assert_eq!(stats.blocks_after_postings, stats.blocks_after_skip);
    }

    #[test]
    fn corrupt_postings_section_degrades_to_exact_scan() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..60i64 {
            let block = i / 5;
            recs.push(rec_with_svc(i, &format!("s{}", block % 3)));
        }
        let mut obj = build_indexed(cfg, recs, &["svc"]);

        let footer = crate::footer::open(&obj).expect("open footer");
        let desc = *footer
            .section(crate::footer::kind::POSTINGS)
            .expect("postings section present");
        let at = desc.offset as usize;
        obj[at] ^= 0xFF; // corrupt the POSTINGS version byte

        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, stats) = reader
            .scan(&Predicate::Equals {
                field: FieldSel::Attr("svc".into()),
                value: AttrValue::Str("s0".into()),
            })
            .expect("scan degrades, not errors");
        assert!(stats.postings_degraded);
        // Falls back to bloom + exact scan: still the exact right answer.
        assert_eq!(rows.len(), 20);
        assert!(rows.iter().all(|r| (r.ts_ns / 5) % 3 == 0));
    }

    /// A one-byte flip of a POSTINGS sparse-index `first_term`, corrupting no
    /// term block, must degrade to bloom + exact scan rather than reach `scan`
    /// as `postings_degraded == false` with a silently narrowed (wrong)
    /// result. Four terms `aa, bz, ca, cz` with `postings_stride: 2` (one per
    /// its own physical block, so a probe hit is exactly one row) split into
    /// term blocks `B0 = [aa, bz]` and `B1 = [ca, cz]`; flipping `B1`'s
    /// declared `first_term` from `"ca"` to `"ba"` preserves ascending order
    /// and every term-block crc, so without a whole-section check
    /// `RlogReader::new` and `PostingsSection::parse` would both accept it and
    /// a probe for `"bz"` would land on `B1`, miss, and report the term absent
    /// -- baseline 1 row, mutated 0 rows, no error, no counter. The
    /// whole-section `crc32c` verified before `parse` catches the flip
    /// regardless of which term is probed, degrading to bloom + exact scan
    /// instead.
    #[test]
    fn corrupted_first_term_header_byte_degrades_instead_of_narrowing() {
        let cfg = RlogConfig {
            block_target_records: 1,
            postings_stride: 2,
            ..RlogConfig::default()
        };
        let recs = vec![
            rec_with_svc(0, "aa"),
            rec_with_svc(1, "bz"),
            rec_with_svc(2, "ca"),
            rec_with_svc(3, "cz"),
        ];
        let mut obj = build_indexed(cfg, recs, &["svc"]);

        let pred = Predicate::Equals {
            field: FieldSel::Attr("svc".into()),
            value: AttrValue::Str("bz".into()),
        };

        let baseline_reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, stats) = baseline_reader.scan(&pred).expect("baseline scan");
        assert_eq!(rows.len(), 1, "baseline: exactly the one \"bz\" row");
        assert!(!stats.postings_degraded);

        let footer = crate::footer::open(&obj).expect("open footer");
        let desc = *footer
            .section(crate::footer::kind::POSTINGS)
            .expect("postings section present");
        // Same header-layout offset as postings::tests:
        // corrupted_first_term_header_byte_is_caught_not_silently_narrowed --
        // B1's declared first_term "ca" at [42, 44) relative to the section.
        let corrupt_at = desc.offset as usize + 42;
        assert_eq!(&obj[corrupt_at..corrupt_at + 2], b"ca");
        obj[corrupt_at] = b'b';

        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, stats) = reader.scan(&pred).expect("scan degrades, not errors");
        assert!(
            stats.postings_degraded,
            "the whole-section crc must catch the corrupted header"
        );
        assert_eq!(
            rows.len(),
            1,
            "degraded pruning must fall back to bloom + exact scan, never silently drop the row"
        );
    }

    /// Soundness: a prune equality whose per-record resolution does
    /// NOT match, on a record whose match lives only in its resource/scope
    /// stream attributes, must still return that record. The prune-only channel
    /// drives block pruning alone, so a `service.name` that is a resource
    /// attribute (not a per-record column) resolves to no postings arm and
    /// prunes nothing. Wiring the same equality into `content` -- the exact
    /// per-row filter -- drops the record, because `equals(FieldSel::Attr(..))`
    /// reads only the per-record column plus `attrs_raw`, never the
    /// resource/scope blob. This test proves the two channels diverge there.
    #[test]
    fn prune_channel_keeps_resource_only_match_that_content_would_drop() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        // 20 records on stream 0: resource `service.name = "svc0"` for every
        // record (see `rec`), each also carrying an indexed per-record `svc`.
        let recs: Vec<LogRecord> = (0..20).map(|i| rec_with_svc(i, "s0")).collect();
        let obj = build_indexed(cfg, recs, &["svc"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        // service.name lives only in the resource stream attrs; it is not a
        // per-record column, so the prune arm resolves to no postings entry and
        // prunes nothing. content is match-all, so every record is returned.
        let prune = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svc0".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert_eq!(rows.len(), 20, "resource-only match must survive the prune");
        assert_eq!(stats.blocks_after_postings, stats.blocks_after_skip);

        // The same equality wired into `content` drops every record: `equals`
        // never reads the resource blob. This is the unsound coupling the
        // prune-only channel exists to avoid.
        let (wrong, _) = reader
            .scan(&Predicate::Equals {
                field: FieldSel::Attr("service.name".into()),
                value: AttrValue::Str("svc0".into()),
            })
            .expect("scan");
        assert_eq!(
            wrong.len(),
            0,
            "content wiring drops the resource-only match"
        );
    }

    /// A key that is an indexed per-record column for SOME records and a
    /// resource attribute for OTHERS must not let the prune drop a record the
    /// query needs.
    ///
    /// `field_dir` is object-wide, so one record carrying `service.name` as a
    /// per-record attribute makes it an indexed column for the whole object.
    /// A record whose `service.name` comes from its resource blob has no value
    /// in that column, so it is in no posting list, so probing the term would
    /// prune its block. The merged SQL view
    /// (`ravel_sql::rlog_attrs::merged_attrs`) is the union of both layers and
    /// needs that record. This is the same union-over-two-layers problem,
    /// relocated into the prune channel.
    ///
    /// Under version 2 the writer indexes the merged view, so the resource-only
    /// records ARE in the `"svc0"` posting list and the prune keeps their block
    /// rather than dropping it: `prune_postings_arms` no longer needs the
    /// stream-attribute exclusion (that is now version-1-only). Every record the
    /// merged view matches is returned. See
    /// [`super::tests::version_1_object_declines_to_prune_key_at_stream_level`]
    /// for the conservative version-1 behaviour this replaces.
    #[test]
    fn prune_must_not_drop_a_resource_only_match_when_the_key_is_also_a_column() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        // Block 0: stream 0, resource `service.name = "svc0"`, no per-record
        // `service.name`. These are the records the merged view must return.
        for i in 0..5i64 {
            recs.push(rec(0, i, "resource-only"));
        }
        // Block 1: stream 1, resource `service.name = "svc1"`, but each record
        // carries a per-record `service.name = "svc0"`. This is what makes
        // `service.name` an indexed column for the whole object.
        for i in 5..10i64 {
            let mut r = rec(1, i, "per-record");
            r.attrs.push((
                "service.name".to_string(),
                AttrValue::Str("svc0".to_string()),
            ));
            recs.push(r);
        }
        let obj = build_indexed(cfg, recs, &["service.name"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svc0".into()),
        }];
        let (rows, _stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");

        // Ten records match `attrs['service.name'] = 'svc0'` on the merged
        // view: five by resource attribute, five by per-record attribute.
        assert_eq!(
            rows.len(),
            10,
            "the prune dropped the block whose match lives only in the resource blob"
        );
    }

    /// The prune-only channel actually skips blocks. 12 blocks of 5 records, an
    /// indexed per-record `svc` cycling through 3 values, so a prune for one
    /// value proves the other 8 blocks absent through POSTINGS. Asserted on
    /// ScanStats, not on the rows, so the test proves pruning happened rather
    /// than merely that the answer is right.
    #[test]
    fn prune_channel_skips_blocks_via_postings() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..60i64 {
            let block = i / 5;
            recs.push(rec_with_svc(i, &format!("s{}", block % 3)));
        }
        let obj = build_indexed(cfg, recs, &["svc"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("svc".into()),
            value: AttrValue::Str("s0".into()),
        }];
        let (_rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        // "s0" occupies blocks 0,3,6,9 -- 4 of 12; postings proves the other 8
        // absent before bloom or BLOCKS. A 3:1 block-prune ratio.
        assert_eq!(stats.blocks_total, 12);
        assert_eq!(stats.blocks_after_skip, 12);
        assert_eq!(stats.blocks_after_postings, 4);
        assert_eq!(stats.blocks_scanned, 4);
        assert!(!stats.postings_degraded);
    }

    /// A postings-eligible prune arm decompresses one POSTINGS term block
    /// (`PostingsSection::probe_accounted`), and that block's bytes must land
    /// in `ScanStats.decompressed_bytes` alongside the open-time directory
    /// total: before this fix nothing on the postings path charged
    /// `decompressed_bytes` at all (issue #1401 finding 1). Three distinct
    /// `svc` values fit inside one `DEFAULT_STRIDE` (128) term block, so the
    /// section holds exactly one postings term block and
    /// `total_block_uncompressed_len` names its exact byte count independent
    /// of `probe_accounted`'s own block selection. Read right after
    /// `scan_blocks` returns, before any block page is decoded, so no page
    /// bytes are in the figure to account for.
    #[test]
    fn scan_blocks_charges_postings_probe_decompression() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..60i64 {
            let block = i / 5;
            recs.push(rec_with_svc(i, &format!("s{}", block % 3)));
        }
        let obj = build_indexed(cfg, recs, &["svc"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let footer = open(&obj).expect("open");
        let mut open_total = 0u64;
        for k in [
            kind::STREAM_DIR,
            kind::FIELD_DIR,
            kind::SKIP_IDX,
            kind::PAGE_DIR,
        ] {
            let desc = *footer.section(k).expect("section");
            if desc.comp == COMP_ZSTD {
                open_total += desc.uncomp_len;
            }
        }

        let postings_bytes = postings_bytes_of(&obj);
        let section = PostingsSection::parse(&postings_bytes).expect("parse postings");
        let postings_total = section.total_block_uncompressed_len();
        assert!(
            postings_total > 0,
            "fixture must produce at least one postings term block"
        );

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("svc".into()),
            value: AttrValue::Str("s0".into()),
        }];
        let cursor = reader
            .scan_blocks(&Predicate::And(Vec::new()), &prune, &ColumnSelection::all())
            .expect("scan");

        assert_eq!(
            cursor.stats().decompressed_bytes,
            open_total + postings_total,
            "scan_blocks charges the postings probe's decompressed term block \
             on top of the open-time directory total"
        );
    }

    /// An attribute the POSTINGS index does not cover prunes nothing. `region`
    /// is a real per-record column but is not in the indexed-field list, so it
    /// has no POSTINGS entry: the probe reports "not indexed" (`Ok(None)`) and
    /// no block is dropped, so every matching record is returned.
    #[test]
    fn prune_channel_uncovered_field_prunes_nothing() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..20i64 {
            let mut r = rec(0, i, "msg");
            r.attrs.push(("region".into(), AttrValue::Str("us".into())));
            recs.push(r);
        }
        // Index "svc" (absent here), never "region": region has a column but no
        // postings entry, so a probe on it prunes nothing.
        let obj = build_indexed(cfg, recs, &["svc"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("region".into()),
            value: AttrValue::Str("us".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert_eq!(
            rows.len(),
            20,
            "an uncovered field must not prune any match"
        );
        assert_eq!(stats.blocks_after_postings, stats.blocks_after_skip);
        assert!(!stats.postings_degraded);
    }

    /// A record on stream `stream` whose resource `service.name` is
    /// `resource_svc` (overriding [`rec`]'s default), for building objects where
    /// a key lives at resource level on one stream and per-record on another.
    fn rec_res(stream: u8, ts: i64, resource_svc: &str) -> LogRecord {
        let mut r = rec(stream, ts, "msg");
        r.stream_attrs = crate::record::stream_attrs_bytes(
            &[("service.name".into(), AttrValue::Str(resource_svc.into()))],
            "scope",
            "1",
            &[],
        );
        r
    }

    /// Like [`rec_res`] but with an explicit scope name, so two records can
    /// share a resource `service.name` yet land in distinct streams (distinct
    /// `stream_attrs` blobs, hence distinct blocks). Used to place a
    /// resource-level-only key's matching records in more than one block.
    fn rec_res_scope(stream: u8, ts: i64, resource_svc: &str, scope: &str) -> LogRecord {
        let mut r = rec(stream, ts, "msg");
        r.stream_attrs = crate::record::stream_attrs_bytes(
            &[("service.name".into(), AttrValue::Str(resource_svc.into()))],
            scope,
            "1",
            &[],
        );
        r
    }

    /// Rewrites a freshly written (version 2) object's POSTINGS section version
    /// byte to 1 and fixes both the section crc and the footer crc, producing a
    /// structurally valid version-1 object for the reader to exercise the
    /// conservative path against. Used to build a v1 fixture without a v1
    /// writer, exactly as the format-change task specifies (pin the version byte
    /// in a fixture).
    fn downgrade_postings_to_v1(obj: &[u8]) -> Vec<u8> {
        use crate::footer::{TRAILER_LEN, kind, open, write_footer_and_trailer};
        let footer = open(obj).expect("open");
        let postings = *footer
            .section(kind::POSTINGS)
            .expect("object has a POSTINGS section");
        let n = obj.len();
        let footer_len =
            u32::from_le_bytes([obj[n - 16], obj[n - 15], obj[n - 14], obj[n - 13]]) as usize;
        let footer_start = n - TRAILER_LEN - footer_len;
        let mut body = obj[..footer_start].to_vec();

        let voff = postings.offset as usize;
        assert_eq!(
            body[voff],
            crate::postings::POSTINGS_VERSION,
            "fixture must start as a version 2 object"
        );
        body[voff] = crate::postings::POSTINGS_VERSION_V1;
        let new_crc = crc32c::crc32c(&body[voff..voff + postings.len as usize]);

        let mut footer = footer;
        for s in &mut footer.sections {
            if s.kind == kind::POSTINGS {
                s.crc32c = new_crc;
            }
        }
        write_footer_and_trailer(&mut body, &footer);
        body
    }

    /// The soundness case: a key that is a resource attribute on
    /// one stream and a per-record attribute on another. The version 2 writer
    /// indexes the merged view, so every record the merged view matches is
    /// returned AND a block holding no match is actually pruned. Asserted on
    /// `ScanStats`, not only on the rows.
    ///
    /// Three streams, one block each: block 0 has `service.name = "svc0"` as a
    /// resource attribute only; block 1 has resource `service.name = "other"`
    /// but each record overrides it per-record to `"svc0"`; block 2 has resource
    /// `service.name = "svc2"` only. A merged-view prune for `"svc0"` must keep
    /// blocks 0 and 1 (ten records) and drop block 2.
    #[test]
    fn merged_view_prune_returns_every_match_and_skips_nonmatching_blocks() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        // Block 0: stream 0, resource service.name = "svc0", no per-record.
        for i in 0..5i64 {
            recs.push(rec_res(0, i, "svc0"));
        }
        // Block 1: stream 1, resource service.name = "other", per-record
        // service.name = "svc0" (this is what creates the object-wide column).
        for i in 5..10i64 {
            let mut r = rec_res(1, i, "other");
            r.attrs.push((
                "service.name".to_string(),
                AttrValue::Str("svc0".to_string()),
            ));
            recs.push(r);
        }
        // Block 2: stream 2, resource service.name = "svc2", no per-record.
        for i in 10..15i64 {
            recs.push(rec_res(2, i, "svc2"));
        }
        let obj = build_indexed(cfg, recs, &["service.name"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svc0".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");

        // Soundness: all ten merged-view matches returned (five resource-only,
        // five per-record).
        assert_eq!(rows.len(), 10);
        // Pruning: block 2 (svc2) is proven absent and skipped, not scanned.
        assert_eq!(stats.blocks_total, 3);
        assert_eq!(stats.blocks_after_skip, 3);
        assert_eq!(stats.blocks_after_postings, 2);
        assert_eq!(stats.blocks_scanned, 2);
        assert!(!stats.postings_degraded);
    }

    /// Record-wins precedence: a key present at resource level and
    /// per-record on the same record indexes the record's value. A probe for the
    /// record's value matches the block; a probe for the (overridden) resource
    /// value prunes it away.
    #[test]
    fn record_value_wins_over_resource_value_in_postings() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        // One stream, one block: resource service.name = "svcR", every record
        // overrides it per-record to "svcP".
        let mut recs = Vec::new();
        for i in 0..5i64 {
            let mut r = rec_res(0, i, "svcR");
            r.attrs.push((
                "service.name".to_string(),
                AttrValue::Str("svcP".to_string()),
            ));
            recs.push(r);
        }
        let obj = build_indexed(cfg, recs, &["service.name"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        // The record's own value is indexed: its block survives.
        let prune_record = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svcP".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune_record)
            .expect("scan");
        assert_eq!(rows.len(), 5);
        assert_eq!(stats.blocks_after_postings, stats.blocks_after_skip);

        // The overridden resource value is NOT indexed for these records: the
        // term is absent, so the exact posting list prunes the block to zero.
        let prune_resource = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svcR".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune_resource)
            .expect("scan");
        assert_eq!(
            rows.len(),
            0,
            "the overridden resource value must not match"
        );
        assert_eq!(stats.blocks_after_postings, 0);
        assert!(!stats.postings_degraded);
    }

    /// A version 1 object declines POSTINGS pruning outright, even for a key
    /// that is NOT at stream level and carries no duplicates: the v1 grammar
    /// records nothing that could prove a record-level duplicate was absent, so
    /// the reader cannot know its per-record-layer index is complete, and
    /// declines rather than risk dropping a merged-view match (widen-only,
    /// ADR-0013; docs/adrs/0049 amendment 2026-08-20). It still reads back every
    /// record; the identical v2 object below prunes, proving the decline is a
    /// version choice, not a missing index. Built by pinning the version byte in
    /// a fixture.
    #[test]
    fn version_1_object_declines_all_equality_pruning() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        // `svc` is per-record only, 12 blocks cycling 3 values.
        let mut recs = Vec::new();
        for i in 0..60i64 {
            let block = i / 5;
            recs.push(rec_with_svc(i, &format!("s{}", block % 3)));
        }
        let v2 = build_indexed(cfg, recs, &["svc"]);
        let prune = [Predicate::Equals {
            field: FieldSel::Attr("svc".into()),
            value: AttrValue::Str("s0".into()),
        }];

        // v2 prunes to the 4 blocks that carry "s0".
        let reader = RlogReader::new(&v2, &cfg).expect("open v2");
        let (_rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert_eq!(stats.blocks_after_postings, 4, "v2 prunes");

        // The same object read as v1 declines: no block is pruned, and every
        // record still reads back (content is match-all here).
        let v1 = downgrade_postings_to_v1(&v2);
        let reader = RlogReader::new(&v1, &cfg).expect("open v1");
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert_eq!(stats.blocks_total, 12);
        assert_eq!(
            stats.blocks_after_postings, stats.blocks_after_skip,
            "v1 declines to prune"
        );
        assert_eq!(rows.len(), 60, "every record survives");
        assert!(!stats.postings_degraded);
    }

    /// Step-4 regression for issue #333: a v1-grammar object carrying a
    /// cross-type duplicate-key record must decline to prune, returning the row
    /// a wrong v1 prune would drop. The record has `dur = I64(5)` and
    /// `dur = Str("x")`; its merged-view winner is the reconstruction-order last
    /// occurrence, `I64(5)` (`Str` type byte < `I64`, so the `(dur, Str)` column
    /// sorts first and `(dur, I64)` last). A v2 posting therefore lists this
    /// block only under `(dur, I64) = 5`. Downgrading the version byte models a
    /// v1 object; under v1 the reader declines all equality pruning, so a prune
    /// on `Str("x")` -- which resolves to the `(dur, Str)` column whose posting
    /// is empty and would otherwise drop the block -- keeps it.
    #[test]
    fn version_1_object_with_cross_type_duplicate_declines_to_prune() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let mut r = rec(0, 0, "msg");
        r.attrs.push(("dur".into(), AttrValue::I64(5)));
        r.attrs.push(("dur".into(), AttrValue::Str("x".into())));
        let obj = downgrade_postings_to_v1(&build_indexed(cfg, vec![r], &["dur"]));
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        // A prune whose literal resolves to the empty (dur, Str) posting would
        // drop the only block if v1 pruned; declining keeps it.
        let prune = [Predicate::Equals {
            field: FieldSel::Attr("dur".into()),
            value: AttrValue::Str("x".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert_eq!(rows.len(), 1, "v1 declines: the row survives");
        assert_eq!(stats.blocks_after_postings, stats.blocks_after_skip);
        assert!(!stats.postings_degraded);
    }

    /// The `attrs` merged view a query sees for one record, duplicating
    /// `ravel_sql::rlog_attrs::merged_attrs` inline (a test dependency on
    /// ravel-sql would be a dependency cycle): its decoded stream (resource +
    /// scope) attributes, then its own attributes folded last-wins by name.
    /// Operates on a record already reconstructed by `rebuild_record` (i.e. one
    /// returned by `scan`), so its `attrs` are in on-disk reconstruction order.
    fn merged_attrs_local(r: &LogRecord) -> Vec<(String, AttrValue)> {
        let mut merged = stream_attr_pairs(&r.stream_attrs).expect("decode stream_attrs");
        for (k, v) in &r.attrs {
            if let Some(slot) = merged.iter_mut().find(|(mk, _)| mk == k) {
                slot.1 = v.clone();
            } else {
                merged.push((k.clone(), v.clone()));
            }
        }
        merged
    }

    /// Decodes an object's FIELD_DIR.
    fn field_dir_of(obj: &[u8]) -> FieldDir {
        let cfg = RlogConfig::default();
        let footer = open(obj).expect("open");
        let desc = footer.section(kind::FIELD_DIR).expect("field_dir");
        let raw = read_section(obj, desc, &cfg).expect("read field_dir");
        FieldDir::decode(&raw, 1 << 20, footer.version).expect("decode field_dir")
    }

    /// The POSTINGS section bytes of an object, for a `PostingsSection::parse`.
    fn postings_bytes_of(obj: &[u8]) -> Vec<u8> {
        let footer = open(obj).expect("open");
        let desc = footer.section(kind::POSTINGS).expect("postings");
        obj[desc.offset as usize..(desc.offset + desc.len) as usize].to_vec()
    }

    /// Issue #333 repro 1 (cross-type duplicate). A record carrying `dur = I64(5)`
    /// then `dur = Str("x")`, with `dur` indexed. The read-side merged view is
    /// the reconstruction-order last occurrence: `Str` type byte (1) sorts before
    /// `I64` (2), so `rebuild_record` lays out `(dur, Str) = "x"` then
    /// `(dur, I64) = 5`, and `merged_attrs` folds to `I64(5)`. Before the fix the
    /// writer folded over write-time order and chose `Str("x")`, leaving the
    /// `(dur, I64)` posting empty, so a prune on `I64(5)` dropped the block. It
    /// must now keep it.
    #[test]
    fn issue_333_cross_type_duplicate_prune_keeps_row() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let mut r = rec(0, 0, "msg");
        r.attrs.push(("dur".into(), AttrValue::I64(5)));
        r.attrs.push(("dur".into(), AttrValue::Str("x".into())));
        let obj = build_indexed(cfg, vec![r], &["dur"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("dur".into()),
            value: AttrValue::I64(5),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert_eq!(
            rows.len(),
            1,
            "the merged view returns dur=I64(5); the prune must not drop its block"
        );
        assert!(!stats.postings_degraded);

        // Directly: the (dur, I64) posting lists this block for term 5.
        let fd = field_dir_of(&obj);
        let cid = fd
            .column("dur", FieldType::I64)
            .expect("(dur, I64) column")
            .column_id;
        let pd = postings_bytes_of(&obj);
        let section = PostingsSection::parse(&pd).expect("parse postings");
        assert_eq!(
            section
                .probe(cid, &term_key(&resolve_value(&AttrValue::I64(5)).1))
                .expect("probe"),
            Some(vec![0]),
            "the winning I64(5) value must be the indexed term"
        );
    }

    /// Issue #333 repro 2 (cross-type stringification). Two single-record blocks,
    /// `dur = I64(5)` and `dur = Str("q")`, `dur` indexed. This is not about
    /// duplicates: it is the reader resolving a `Str` prune literal only against
    /// the `(dur, Str)` column. A prune on the I64 value keeps the I64 block; a
    /// prune on `Str("5")` must NOT drop the I64 block, because `I64(5)`
    /// stringifies to `"5"` in the merged view and would match. The fix declines
    /// a `Str`-literal prune on a name that also has a non-`Str` column.
    #[test]
    fn issue_333_cross_type_stringification_prune_does_not_overprune() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let mut r0 = rec(0, 0, "msg");
        r0.attrs.push(("dur".into(), AttrValue::I64(5)));
        let mut r1 = rec(0, 1, "msg");
        r1.attrs.push(("dur".into(), AttrValue::Str("q".into())));
        let obj = build_indexed(cfg, vec![r0, r1], &["dur"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        // A prune on the I64 value keeps the I64 record's block.
        let prune = [Predicate::Equals {
            field: FieldSel::Attr("dur".into()),
            value: AttrValue::I64(5),
        }];
        let (rows, _stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert!(
            rows.iter().any(|r| r.ts_ns == 0),
            "an I64 prune must keep the I64 record's block"
        );

        // A Str("5") prune must not drop the I64 block: I64(5) stringifies to
        // "5" and is a merged-view match. The reader declines the arm.
        let prune = [Predicate::Equals {
            field: FieldSel::Attr("dur".into()),
            value: AttrValue::Str("5".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert!(
            rows.iter().any(|r| r.ts_ns == 0),
            "a Str('5') prune must not drop the block holding I64(5), which stringifies to '5'"
        );
        assert_eq!(
            stats.blocks_after_postings, stats.blocks_after_skip,
            "the cross-type Str arm is declined, not pruned on"
        );
        assert!(!stats.postings_degraded);
    }

    /// The general differential test for issue #333: for varied duplicate-key
    /// shapes, the POSTINGS term the writer chose for an indexed name must equal
    /// what a full write-then-read round trip through `rebuild_record` (via
    /// `scan`) and `merged_attrs` (via [`merged_attrs_local`]) reports. Each
    /// shape is written as its own one-record object, so the block index is
    /// trivially 0 and the probe assertion is exact. This proves the fix in
    /// general, not just for the two known repros, and checks write against an
    /// independent read path rather than against the writer's own algorithm.
    #[test]
    fn issue_333_write_side_winner_matches_read_side_merged_view() {
        // Each shape: the record's per-record attrs (dur duplicated variously),
        // plus an optional resource-level dur to exercise layer precedence.
        struct Shape {
            name: &'static str,
            record_attrs: Vec<AttrValue>,
            resource_dur: Option<AttrValue>,
        }
        let shapes = vec![
            Shape {
                name: "two same type",
                record_attrs: vec![AttrValue::I64(5), AttrValue::I64(6)],
                resource_dur: None,
            },
            Shape {
                name: "three same type, encoded order != write order",
                record_attrs: vec![AttrValue::I64(3), AttrValue::I64(10), AttrValue::I64(7)],
                resource_dur: None,
            },
            Shape {
                name: "two different types",
                record_attrs: vec![AttrValue::I64(5), AttrValue::Str("x".into())],
                resource_dur: None,
            },
            Shape {
                name: "three different types",
                record_attrs: vec![
                    AttrValue::Str("s".into()),
                    AttrValue::Bool(true),
                    AttrValue::I64(42),
                ],
                resource_dur: None,
            },
            Shape {
                name: "duplicate plus resource-level same name",
                record_attrs: vec![AttrValue::I64(5), AttrValue::I64(9)],
                resource_dur: Some(AttrValue::Str("R".into())),
            },
        ];

        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        for shape in &shapes {
            let mut r = rec(0, 0, "msg");
            if let Some(rd) = &shape.resource_dur {
                r.stream_attrs = crate::record::stream_attrs_bytes(
                    &[
                        ("service.name".into(), AttrValue::Str("svc0".into())),
                        ("dur".into(), rd.clone()),
                    ],
                    "scope",
                    "1",
                    &[],
                );
            }
            for v in &shape.record_attrs {
                r.attrs.push(("dur".into(), v.clone()));
            }
            let obj = build_indexed(cfg, vec![r], &["dur"]);
            let reader = RlogReader::new(&obj, &cfg).expect("open");

            // Read side: reconstruct the record and compute the merged value.
            let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
            assert_eq!(rows.len(), 1, "{}", shape.name);
            let merged = merged_attrs_local(&rows[0]);
            let value = merged
                .iter()
                .find(|(k, _)| k == "dur")
                .map(|(_, v)| v.clone())
                .unwrap_or_else(|| panic!("{}: merged view has dur", shape.name));
            let (ty, cv) = resolve_value(&value);

            // Write side: the POSTINGS term for dur must be exactly that value.
            let fd = field_dir_of(&obj);
            let cid = fd
                .column("dur", ty)
                .unwrap_or_else(|| panic!("{}: (dur, {ty:?}) column exists", shape.name))
                .column_id;
            let pd = postings_bytes_of(&obj);
            let section = PostingsSection::parse(&pd).expect("parse postings");
            assert_eq!(
                section.probe(cid, &term_key(&cv)).expect("probe"),
                Some(vec![0]),
                "{}: write-side POSTINGS term must equal the read-side merged winner {value:?}",
                shape.name
            );
        }
    }

    /// A version 1 object declines to prune (here for a key that also appears at
    /// stream level, one of the hazards): a v1 posting list indexes the
    /// per-record layer only, so an exact index over one layer cannot prune a
    /// merged-view query over two. Every record the merged view matches is
    /// returned, and no block is pruned. This is the conservative behaviour
    /// version 2 replaces
    /// (see [`prune_must_not_drop_a_resource_only_match_when_the_key_is_also_a_column`]).
    #[test]
    fn version_1_object_declines_to_prune_key_at_stream_level() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        // Block 0: resource service.name = "svc0", no per-record.
        for i in 0..5i64 {
            recs.push(rec_res(0, i, "svc0"));
        }
        // Block 1: resource service.name = "other", per-record svc0 (creates the
        // object-wide column).
        for i in 5..10i64 {
            let mut r = rec_res(1, i, "other");
            r.attrs.push((
                "service.name".to_string(),
                AttrValue::Str("svc0".to_string()),
            ));
            recs.push(r);
        }
        let obj = downgrade_postings_to_v1(&build_indexed(cfg, recs, &["service.name"]));
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svc0".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        // Conservative rule: the key is at stream level, so v1 declines to prune.
        assert_eq!(rows.len(), 10, "every merged-view match must survive");
        assert_eq!(stats.blocks_after_postings, stats.blocks_after_skip);
        assert!(!stats.postings_degraded);
    }

    /// The per-field distinct-value cap now counts merged values
    /// (docs/adrs/0049-rlog-postings.md amendment, decision 4). Five streams,
    /// each with a distinct resource `service.name`, and a cap of 2: the field
    /// is dropped and the counter fires. Under the old per-record-only counting
    /// only one distinct value (the single per-record `service.name` that
    /// creates the column) would have been seen, well under the cap, so this
    /// object is exactly the one the amendment changes.
    #[test]
    fn distinct_value_cap_counts_merged_values() {
        let cfg = RlogConfig {
            block_target_records: 1,
            postings_max_distinct: 2,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..5u8 {
            // rec(i, ..) sets resource service.name = "svc{i}", five distinct.
            let mut r = rec(i, i64::from(i), "msg");
            if i == 0 {
                // One per-record service.name so the (service.name, Str) column
                // exists; its value equals the resource value, so the merged
                // distinct count is driven entirely by the resource attributes.
                r.attrs.push((
                    "service.name".to_string(),
                    AttrValue::Str("svc0".to_string()),
                ));
            }
            recs.push(r);
        }
        let mut w =
            RlogWriter::new(cfg, identity()).with_indexed_fields(vec!["service.name".to_string()]);
        for r in recs {
            w.push(r).expect("push");
        }
        let (obj, stats) = w.finish_with_stats().expect("finish");
        assert_eq!(
            stats.postings_capped_fields, 1,
            "five distinct merged values must exceed the cap of 2"
        );

        // The capped field reads back as not-indexed (probe None), never a
        // narrowed result.
        let footer = crate::footer::open(&obj).expect("open");
        let fd_desc = footer
            .section(crate::footer::kind::FIELD_DIR)
            .expect("field_dir");
        let start = fd_desc.offset as usize;
        let end = start + fd_desc.len as usize;
        let raw = zstd::bulk::decompress(&obj[start..end], fd_desc.uncomp_len as usize)
            .expect("decompress");
        let fd = FieldDir::decode(&raw, 1 << 20, footer.version).expect("decode");
        let cid = fd
            .column("service.name", FieldType::Str)
            .expect("column exists")
            .column_id;
        let pd_desc = footer
            .section(crate::footer::kind::POSTINGS)
            .expect("postings present");
        let pd_bytes = &obj[pd_desc.offset as usize..(pd_desc.offset + pd_desc.len) as usize];
        let section = crate::postings::PostingsSection::parse(pd_bytes).expect("parse");
        assert_eq!(section.probe(cid, b"svc0").expect("probe"), None);
    }

    /// A key that is resource-level on EVERY record and per-record on none.
    /// Without a FIELD_DIR column it would have no posting list, so a
    /// merged-view prune for it would skip nothing -- the ordinary
    /// single/few-service OTLP deployment the ADR-0049 amendment was written
    /// for. The writer gives it a stream-level-only column, so the prune
    /// proves non-matching blocks absent AND every matching record survives.
    ///
    /// Three streams, one block each: resource `service.name` = svc0 (block 0),
    /// svc1 (block 1), svc0 again on a different stream (block 2). A prune for
    /// svc0 must keep blocks 0 and 2 (ten records, in two non-adjacent blocks,
    /// so completeness is non-trivial) and drop block 1. No record carries
    /// `service.name` per-record.
    #[test]
    fn resource_only_key_prunes_blocks_and_returns_every_match() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..5i64 {
            recs.push(rec_res_scope(0, i, "svc0", "sa"));
        }
        for i in 5..10i64 {
            recs.push(rec_res_scope(1, i, "svc1", "sb"));
        }
        for i in 10..15i64 {
            recs.push(rec_res_scope(2, i, "svc0", "sc"));
        }
        let obj = build_indexed(cfg, recs, &["service.name"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svc0".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        // Pruning: block 1 (svc1) is proven absent through POSTINGS and skipped.
        assert_eq!(stats.blocks_total, 3);
        assert_eq!(stats.blocks_after_skip, 3);
        assert_eq!(stats.blocks_after_postings, 2);
        assert_eq!(stats.blocks_scanned, 2);
        // Soundness: every merged-view svc0 match returned, across both blocks.
        assert_eq!(rows.len(), 10);
        assert!(!stats.postings_degraded);
    }

    /// Soundness: adding a stream-level-only column must NOT turn
    /// `equals` (the exact per-record channel) into a merged-view match. A
    /// record whose `service.name` comes solely from its resource blob must not
    /// match a `content` equals for it, because the column carries no per-record
    /// value (it is a POSTINGS key, all-null in every block). This is the exact
    /// mistake the spec warns against: if the writer materialized the resource
    /// value into every row, this would match and the prune/exact channels would
    /// no longer be a sound subset relationship.
    #[test]
    fn equals_on_resource_only_key_stays_a_per_record_predicate() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        // Every record: resource service.name = svc0, no per-record attribute.
        let recs: Vec<LogRecord> = (0..10).map(|i| rec_res_scope(0, i, "svc0", "sa")).collect();
        let obj = build_indexed(cfg, recs, &["service.name"]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        // The stream-level column now exists, so a prune would match; but
        // `content` reads the per-record layer only, which is empty here.
        let (rows, _stats) = reader
            .scan(&Predicate::Equals {
                field: FieldSel::Attr("service.name".into()),
                value: AttrValue::Str("svc0".into()),
            })
            .expect("scan");
        assert_eq!(
            rows.len(),
            0,
            "a resource-only value must not match a content equals: equals is per-record"
        );

        // The rebuilt records must not have gained a phantom per-record
        // service.name attribute from the all-null column either.
        let (all, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan all");
        assert_eq!(all.len(), 10);
        assert!(
            all.iter()
                .all(|r| !r.attrs.iter().any(|(k, _)| k == "service.name")),
            "the stream-level column must not materialize a per-record attribute"
        );
    }

    /// Under version 1: a resource-level-only key has a column
    /// and a posting list, but a v1 posting list indexes the per-record layer
    /// only, so the conservative rule must decline to prune it (the key is at
    /// stream level). Every merged-view match still reads back; no block is
    /// pruned. Built by pinning the version byte in a fixture.
    #[test]
    fn version_1_object_declines_to_prune_resource_only_key() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..5i64 {
            recs.push(rec_res_scope(0, i, "svc0", "sa"));
        }
        for i in 5..10i64 {
            recs.push(rec_res_scope(1, i, "svc1", "sb"));
        }
        for i in 10..15i64 {
            recs.push(rec_res_scope(2, i, "svc0", "sc"));
        }
        let obj = downgrade_postings_to_v1(&build_indexed(cfg, recs, &["service.name"]));
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svc0".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        // service.name is at stream level, so v1 declines to prune: all blocks
        // survive and every record reads back.
        assert_eq!(rows.len(), 15, "v1 conservative rule keeps every record");
        assert_eq!(stats.blocks_after_postings, stats.blocks_after_skip);
        assert!(!stats.postings_degraded);
    }

    /// A truncated POSTINGS section on an object whose only indexed field is
    /// resource-level still degrades to a typed error
    /// path, never a panic: the scan falls back to bloom + exact scan and sets
    /// `postings_degraded`.
    #[test]
    fn corrupt_postings_on_resource_only_key_degrades_not_panics() {
        let cfg = RlogConfig {
            block_target_records: 5,
            ..RlogConfig::default()
        };
        let mut recs = Vec::new();
        for i in 0..5i64 {
            recs.push(rec_res_scope(0, i, "svc0", "sa"));
        }
        for i in 5..10i64 {
            recs.push(rec_res_scope(1, i, "svc1", "sb"));
        }
        let mut obj = build_indexed(cfg, recs, &["service.name"]);
        let footer = crate::footer::open(&obj).expect("open footer");
        let desc = *footer
            .section(crate::footer::kind::POSTINGS)
            .expect("postings present");
        // Flip the version byte: the whole-section crc no longer matches, so the
        // reader degrades this arm instead of pruning on corrupt bytes.
        obj[desc.offset as usize] ^= 0xFF;

        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let prune = [Predicate::Equals {
            field: FieldSel::Attr("service.name".into()),
            value: AttrValue::Str("svc0".into()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan degrades, not errors");
        assert!(stats.postings_degraded);
        // No pruning applied, so every record survives.
        assert_eq!(rows.len(), 10);
    }

    /// A record carrying an i64 attribute `code`, in `stream`, at `ts`.
    fn rec_code(stream: u8, ts: i64, code: i64) -> LogRecord {
        let mut r = rec(stream, ts, "msg");
        r.attrs.push(("code".into(), AttrValue::I64(code)));
        r
    }

    /// Decodes an object's level-0 skip index.
    fn skip_of(obj: &[u8]) -> SkipIndex {
        let cfg = RlogConfig::default();
        let footer = open(obj).expect("open");
        let raw = read_section(obj, footer.section(kind::SKIP_IDX).expect("skip"), &cfg)
            .expect("read skip");
        SkipIndex::decode(&raw, MAX_BLOCKS).expect("decode skip")
    }

    /// Reachability (ADR-0095 decision 6): a `NumRange` prune arm, driven
    /// through the real public `scan_pruned` entry point, excludes the block
    /// whose merged-view winner for the column falls outside the range and keeps
    /// the block whose winner falls inside it.
    ///
    /// Two single-record blocks: block 0 resolves `code = 200`, block 1 resolves
    /// `code = 999`. A prune for `code IN [900, 1000]` must drop block 0 and keep
    /// block 1. Asserted on `ScanStats` (the block actually left the candidate
    /// set) and on the returned rows, not on either alone.
    #[test]
    fn num_range_prune_excludes_out_of_range_block_keeps_in_range() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let obj = build(cfg, vec![rec_code(0, 0, 200), rec_code(0, 1, 999)]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::NumRange {
            field: FieldSel::Attr("code".into()),
            ty: FieldType::I64,
            min: Some(900i64 as u64),
            max: Some(1000i64 as u64),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");

        assert_eq!(stats.blocks_total, 2);
        assert_eq!(
            stats.blocks_after_skip, 1,
            "the out-of-range block (code=200) is pruned by the numeric arm"
        );
        assert_eq!(rows.len(), 1, "only the in-range block's record survives");
        assert_eq!(rows[0].ts_ns, 1);
        assert_eq!(
            rows[0]
                .attrs
                .iter()
                .find(|(k, _)| k == "code")
                .map(|(_, v)| v),
            Some(&AttrValue::I64(999))
        );
    }

    /// Soundness (ADR-0095 decision 6, ADR-0013): a block that resolves no value
    /// for the arm's column carries no stat for it, and such a block is NEVER
    /// pruned by the arm -- even though a naive "the block holds no matching
    /// value" reading would drop it. Getting this backwards silently drops
    /// correct results.
    ///
    /// Three single-record blocks: block 0 resolves `code = 15`, block 1 carries
    /// no `code` at all (and its resource has none), block 2 resolves
    /// `code = 999`. A prune for `code IN [10, 20]` keeps block 0 (in range),
    /// prunes block 2 (out of range), and MUST keep block 1 (no stat). The test
    /// first proves the premise off the decoded index -- block 1 genuinely has
    /// no `code` stat -- so it is testing the absent-stat path, not a stat that
    /// merely happens to overlap.
    #[test]
    fn num_range_prune_keeps_block_with_no_stat_for_the_column() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        // Block 1 (ts 1) carries no `code`; `rec` gives it only a resource
        // `service.name`, so no row of block 1 resolves the `code` column.
        let obj = build(
            cfg,
            vec![
                rec_code(0, 0, 15),
                rec(0, 1, "no-code"),
                rec_code(0, 2, 999),
            ],
        );

        // Premise: the (code, i64) column exists object-wide, and block 1 has no
        // stat for it. Blocks are one record each, sorted by ts, so l0[1] is the
        // no-code block.
        let fd = field_dir_of(&obj);
        let cid = fd
            .column("code", FieldType::I64)
            .expect("(code, i64) column exists")
            .column_id;
        let skip = skip_of(&obj);
        assert_eq!(skip.l0.len(), 3, "one record per block");
        assert!(
            !skip.l0[1].stats.iter().any(|s| s.column_id == cid),
            "block 1 must genuinely carry no stat for the code column"
        );
        assert!(
            skip.l0[0].stats.iter().any(|s| s.column_id == cid)
                && skip.l0[2].stats.iter().any(|s| s.column_id == cid),
            "blocks 0 and 2 do carry a code stat"
        );

        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let prune = [Predicate::NumRange {
            field: FieldSel::Attr("code".into()),
            ty: FieldType::I64,
            min: Some(10i64 as u64),
            max: Some(20i64 as u64),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");

        // Block 2 (code=999) pruned; blocks 0 and 1 survive.
        assert_eq!(stats.blocks_total, 3);
        assert_eq!(stats.blocks_after_skip, 2);
        let by_ts: Vec<i64> = rows.iter().map(|r| r.ts_ns).collect();
        assert!(
            by_ts.contains(&1),
            "the no-stat block must survive: absence is no information, never no match"
        );
        assert!(
            !by_ts.contains(&2),
            "the out-of-range block (code=999) is pruned"
        );
        assert!(by_ts.contains(&0), "the in-range block (code=15) survives");
    }

    /// A `NumRange` arm whose field does not resolve to a dynamic column of the
    /// named type prunes nothing (degrade-safe fallthrough), the same way an
    /// unindexed POSTINGS field does. Here `code` exists as i64 but the arm asks
    /// for it as f64, which resolves to no column, so every block survives.
    #[test]
    fn num_range_prune_unresolved_column_prunes_nothing() {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let obj = build(cfg, vec![rec_code(0, 0, 200), rec_code(0, 1, 999)]);
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let prune = [Predicate::NumRange {
            field: FieldSel::Attr("code".into()),
            ty: FieldType::F64,
            min: Some(0.0f64.to_bits()),
            max: Some(1.0f64.to_bits()),
        }];
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &prune)
            .expect("scan");
        assert_eq!(
            stats.blocks_after_skip, stats.blocks_total,
            "a NumRange over an unresolved (name, type) must not prune"
        );
        assert_eq!(rows.len(), 2);
    }

    /// A record at `ts` whose `code` is `code`, or that carries no `code`.
    fn rec_opt_code(ts: i64, code: Option<i64>) -> LogRecord {
        let mut r = rec(0, ts, "msg");
        if let Some(c) = code {
            r.attrs.push(("code".into(), AttrValue::I64(c)));
        }
        r
    }

    fn code_of(r: &LogRecord) -> Option<i64> {
        r.attrs.iter().find_map(|(k, v)| match (k.as_str(), v) {
            ("code", AttrValue::I64(c)) => Some(*c),
            _ => None,
        })
    }

    fn not_eq_arm(value: i64) -> Predicate {
        Predicate::NumNotEq {
            field: FieldSel::Attr("code".into()),
            value,
        }
    }

    /// Exact figures for the `TraceIdPresent` prune. Four two-record blocks:
    /// 0 with trace ids, 1 with none, 2 mixed, 3 with none. The arm drops 1
    /// and 3 as the prune list's member and inside an `And`, and as a
    /// `content` arm it drops neither a block nor a row.
    #[test]
    fn trace_id_present_prunes_exactly_the_blocks_with_no_trace_id_page() {
        let cfg = RlogConfig {
            block_target_records: 2,
            ..RlogConfig::default()
        };
        let traced = [true, true, false, false, false, true, false, false];
        let recs = traced
            .iter()
            .enumerate()
            .map(|(i, t)| LogRecord {
                trace_id: t.then_some([i as u8; 16]),
                span_id: Some([1; 8]),
                ..rec(0, i as i64, "msg")
            })
            .collect();
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let all = Predicate::And(Vec::new());
        for prune in [
            Predicate::TraceIdPresent,
            Predicate::And(vec![Predicate::TraceIdPresent]),
        ] {
            let (rows, stats) = reader.scan_pruned(&all, &[prune]).expect("scan");
            assert_eq!(
                rows.iter().map(|r| r.ts_ns).collect::<Vec<_>>(),
                [0, 1, 4, 5]
            );
            assert_eq!((stats.blocks_total, stats.blocks_after_skip), (4, 2));
            assert_eq!(stats.blocks_without_trace_id, 2);
            assert_eq!(stats.blocks_scanned, 2);
        }
        let (rows, stats) = reader.scan(&Predicate::TraceIdPresent).expect("scan");
        assert_eq!((rows.len(), stats.blocks_scanned), (8, 4));
        assert_eq!(stats.blocks_without_trace_id, 0);
    }

    /// Exact figures for the `NumNotEq` prune (ADR-0095, prune-only not-equal
    /// amendment). Eight two-record blocks; the arm is `code <> 0`. Blocks 0, 2,
    /// 5 and 7 resolve only `0` or NULL, so their stat is `[0, 0]` and they are
    /// pruned. Block 1 straddles (`0, 5`), block 3 has no `code` stat at all,
    /// block 4 is `[7, 7]` and block 6 is `[-1, 0]`: those four are decoded.
    #[test]
    fn num_not_eq_prunes_exactly_the_all_equal_blocks() {
        let cfg = RlogConfig {
            block_target_records: 2,
            ..RlogConfig::default()
        };
        let codes = [
            [Some(0), Some(0)],
            [Some(0), Some(5)],
            [Some(0), None],
            [None, None],
            [Some(7), Some(7)],
            [Some(0), Some(0)],
            [Some(-1), Some(0)],
            [Some(0), Some(0)],
        ];
        let recs = codes
            .iter()
            .flatten()
            .enumerate()
            .map(|(i, c)| rec_opt_code(i as i64, *c))
            .collect();
        let obj = build(cfg, recs);
        let fd = field_dir_of(&obj);
        let cid = fd.column("code", FieldType::I64).expect("code").column_id;
        let skip = skip_of(&obj);
        assert_eq!(skip.l0.len(), 8, "two records per block");
        assert!(
            !skip.l0[3].stats.iter().any(|s| s.column_id == cid),
            "block 3 carries no code stat"
        );

        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, stats) = reader
            .scan_pruned(&Predicate::And(Vec::new()), &[not_eq_arm(0)])
            .expect("scan");
        assert_eq!(stats.blocks_total, 8);
        assert_eq!(stats.blocks_after_skip, 4, "blocks 0, 2, 5 and 7 pruned");
        assert_eq!(stats.blocks_scanned, 4, "blocks 1, 3, 4 and 6 decoded");
        let kept: Vec<i64> = rows.iter().map(|r| r.ts_ns).collect();
        assert_eq!(kept, vec![2, 3, 6, 7, 8, 9, 12, 13]);
        let matching: Vec<i64> = rows
            .iter()
            .filter_map(code_of)
            .filter(|c| *c != 0)
            .collect();
        assert_eq!(matching, vec![5, 7, 7, -1]);
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(256))]

        /// A `NumNotEq` prune never changes the answer: over blocks whose
        /// `code` bounds equal, exclude or straddle the value, with NULL cells,
        /// and beside an exact `TsRange` arm, the rows a scan with the arm
        /// keeps after filtering `code <> value` row by row are exactly the
        /// rows a scan without it keeps after the same filter.
        #[test]
        fn num_not_eq_prune_matches_the_unpruned_residual(
            value in -2i64..3,
            blocks in proptest::collection::vec(
                (
                    proptest::prelude::any::<bool>(),
                    proptest::collection::vec(proptest::option::weighted(0.75, -2i64..3), 3),
                ),
                1..12,
            ),
            ts_lo in -1i64..20,
            ts_len in 0i64..40,
        ) {
            let cfg = RlogConfig {
                block_target_records: 3,
                ..RlogConfig::default()
            };
            let mut recs = Vec::new();
            for (all_equal, cells) in &blocks {
                for c in cells {
                    let c = if *all_equal { c.map(|_| value) } else { *c };
                    recs.push(rec_opt_code(recs.len() as i64, c));
                }
            }
            let obj = build(cfg, recs);
            let reader = RlogReader::new(&obj, &cfg).expect("open");
            let content = Predicate::TsRange {
                min_ns: ts_lo,
                max_ns: ts_lo + ts_len,
            };
            let residual = |rows: Vec<LogRecord>| -> Vec<(i64, i64)> {
                rows.iter()
                    .filter_map(|r| code_of(r).filter(|c| *c != value).map(|c| (r.ts_ns, c)))
                    .collect()
            };
            let (all, _) = reader.scan_pruned(&content, &[]).expect("scan");
            let (pruned, _) = reader
                .scan_pruned(&content, &[not_eq_arm(value)])
                .expect("scan");
            proptest::prop_assert_eq!(residual(pruned), residual(all));
        }
    }

    // --- columnar block view (ADR-0099 decision 1) ---------------------------

    /// The attribute key that overflows the dynamic-column budget in
    /// [`columnar_corpus`] and therefore lands in `attrs_raw`.
    const OVERFLOW_KEY: &str = "z_over";

    /// The dynamic-column budget [`columnar_corpus`] is built against: exactly
    /// enough for its five columned attribute names, so the sixth
    /// ([`OVERFLOW_KEY`], last in the writer's `(name, type)` order) spills into
    /// `attrs_raw`.
    const COLUMNAR_MAX_COLUMNS: usize = 5;

    fn rec_attrs(stream: u8, ts: i64, body: &str, attrs: Vec<(String, AttrValue)>) -> LogRecord {
        let mut r = rec(stream, ts, body);
        r.attrs = attrs;
        r
    }

    fn attr(k: &str, v: AttrValue) -> (String, AttrValue) {
        (k.to_string(), v)
    }

    /// A corpus for the columnar view, deliberately awkward: two streams, five
    /// columned attribute types plus one that overflows into `attrs_raw`, rows
    /// with no attributes at all (so every dynamic column is partially present),
    /// an empty `body`, an empty string attribute, a negative and an extreme
    /// integer, a negative zero, and rows with and without trace/span ids.
    ///
    /// Bodies are worded so `HasWord(body, "keep")` keeps a non-contiguous
    /// subset of every block's rows: an accessor that read a surviving-row index
    /// as a raw block row position would return another row's data.
    fn columnar_corpus() -> Vec<LogRecord> {
        vec![
            rec_attrs(
                0,
                100,
                "keep alpha",
                vec![
                    attr("a_str", AttrValue::Str("x".into())),
                    attr("b_int", AttrValue::I64(7)),
                    attr("c_f64", AttrValue::F64(1.5)),
                    attr("d_bool", AttrValue::Bool(true)),
                    attr("e_bytes", AttrValue::Bytes(vec![1, 2])),
                    attr(OVERFLOW_KEY, AttrValue::Str("ov".into())),
                ],
            ),
            rec_attrs(0, 101, "drop beta", Vec::new()),
            rec_attrs(
                0,
                102,
                "keep gamma",
                vec![attr("a_str", AttrValue::Str("y".into()))],
            ),
            rec_attrs(
                0,
                103,
                "",
                vec![
                    attr("b_int", AttrValue::I64(-3)),
                    attr("c_f64", AttrValue::F64(2.5)),
                ],
            ),
            rec_attrs(
                0,
                104,
                "keep delta",
                vec![
                    attr("a_str", AttrValue::Str(String::new())),
                    attr("d_bool", AttrValue::Bool(false)),
                ],
            ),
            rec_attrs(
                1,
                105,
                "drop epsilon",
                vec![attr("e_bytes", AttrValue::Bytes(vec![9]))],
            ),
            rec_attrs(
                1,
                106,
                "keep zeta",
                vec![attr(OVERFLOW_KEY, AttrValue::Str("ov2".into()))],
            ),
            rec_attrs(1, 107, "drop eta", Vec::new()),
            rec_attrs(
                1,
                108,
                "keep theta",
                vec![attr("b_int", AttrValue::I64(i64::MIN))],
            ),
            {
                let mut r = rec_attrs(1, 109, "", Vec::new());
                r.trace_id = Some([3u8; 16]);
                r.span_id = Some([4u8; 8]);
                r
            },
            rec_attrs(
                1,
                110,
                "keep iota",
                vec![attr("c_f64", AttrValue::F64(-0.0))],
            ),
            {
                let mut r = rec_attrs(
                    1,
                    111,
                    "drop kappa",
                    vec![
                        attr("a_str", AttrValue::Str("z".into())),
                        attr("d_bool", AttrValue::Bool(true)),
                    ],
                );
                r.trace_id = Some([5u8; 16]);
                r
            },
        ]
    }

    /// Which columns a [`ColumnSelection`] under test keeps, so the comparison
    /// knows when a `None` from the view is the projection working rather than a
    /// disagreement with the row path.
    struct Kept {
        observed_ts: bool,
        severity_num: bool,
        flags: bool,
    }

    /// Reads every field of surviving row `i` through the view and asserts it
    /// equals the corresponding field of `r`, the record the row exit produced
    /// for the same block at the same position.
    fn assert_row_matches(view: &ColumnarBlockView<'_>, i: usize, r: &LogRecord, kept: &Kept) {
        assert_eq!(view.ts(i), Some(r.ts_ns), "ts at surviving row {i}");
        assert_eq!(
            view.stream_id(i),
            Some(&r.stream_id),
            "stream_id at surviving row {i}"
        );
        assert_eq!(
            view.stream_attrs(i),
            Some(r.stream_attrs.as_slice()),
            "stream_attrs at surviving row {i}"
        );
        // The blob is borrowed from STREAM_DIR, so two rows of the same stream
        // read the identical slice rather than two clones.
        assert_eq!(
            view.stream_attrs(i),
            view.stream_ref(i).and_then(|s| view.stream_attrs_of(s)),
            "row and stream_ref forms of the blob must agree"
        );

        assert_eq!(
            view.observed_ts(i),
            kept.observed_ts.then_some(r.observed_ts_ns),
            "observed_ts at surviving row {i}"
        );
        assert_eq!(
            view.severity_num(i),
            kept.severity_num.then_some(i64::from(r.severity_num)),
            "severity_num at surviving row {i}"
        );
        assert_eq!(
            view.flags(i),
            kept.flags.then_some(i64::from(r.flags)),
            "flags at surviving row {i}"
        );

        // `severity_text` and `body` are always-present columns whose value can
        // be empty; the row path reads an absent one as `""` and so does this.
        assert_eq!(
            view.severity_text(i).unwrap_or(b""),
            r.severity_text.as_bytes(),
            "severity_text at surviving row {i}"
        );
        assert_eq!(
            view.body(i).unwrap_or(b""),
            r.body.as_bytes(),
            "body at surviving row {i}"
        );
        assert_eq!(
            view.trace_id(i).map(<[u8]>::to_vec),
            r.trace_id.map(|t| t.to_vec()),
            "trace_id at surviving row {i}"
        );
        assert_eq!(
            view.span_id(i).map(<[u8]>::to_vec),
            r.span_id.map(|s| s.to_vec()),
            "span_id at surviving row {i}"
        );

        // Attributes reachable through FIELD_DIR columns, resolved once for the
        // block and read per row. The row path pushes these in FIELD_DIR order
        // and then appends whatever `attrs_raw` decoded, so the view-derived
        // list must be a prefix of the record's and the remainder must be
        // overflow keys only.
        let mut got: Vec<(String, AttrValue)> = Vec::new();
        for (name, col) in view.attr_columns() {
            let v = match col.ty {
                FieldType::Str => view
                    .bytes_at(col.column_id, i)
                    .and_then(|b| String::from_utf8(b.to_vec()).ok())
                    .map(AttrValue::Str),
                FieldType::Bytes => view
                    .bytes_at(col.column_id, i)
                    .map(|b| AttrValue::Bytes(b.to_vec())),
                FieldType::I64 => view.i64_at(col.column_id, i).map(AttrValue::I64),
                FieldType::F64 => view
                    .f64_bits_at(col.column_id, i)
                    .map(|bits| AttrValue::F64(f64::from_bits(bits))),
                FieldType::Bool => view.bool_at(col.column_id, i).map(AttrValue::Bool),
            };
            if let Some(v) = v {
                // Resolution by key must land on the same column.
                assert_eq!(
                    view.resolve_attr(name, col.ty),
                    Some(col),
                    "resolve_attr({name}) must match the enumerated column"
                );
                got.push((name.to_string(), v));
            }
        }
        assert!(
            got.len() <= r.attrs.len(),
            "view produced {} attrs for surviving row {i}, record has {}",
            got.len(),
            r.attrs.len()
        );
        let (prefix, tail) = r.attrs.split_at(got.len());
        for (g, w) in got.iter().zip(prefix) {
            assert_eq!(g.0, w.0, "attr key at surviving row {i}");
            assert!(
                attr_value_eq(&g.1, &w.1),
                "attr {} at surviving row {i}: view {:?} vs record {:?}",
                g.0,
                g.1,
                w.1
            );
        }
        for (k, _) in tail {
            assert_eq!(
                k, OVERFLOW_KEY,
                "record attr {k} at surviving row {i} is not reachable through a \
                 FIELD_DIR column and is not the known overflow key"
            );
        }
        assert!(
            view.resolve_attr(OVERFLOW_KEY, FieldType::Str).is_none(),
            "the overflow key must have no FIELD_DIR column, or the corpus no \
             longer exercises attrs_raw"
        );
    }

    /// Drives the row exit and the columnar exit over the same object with the
    /// same predicate and column selection, block for block, and asserts they
    /// agree on every field of every surviving row. Returns each block's
    /// `attrs_raw` page flag paired with whether that block's records actually
    /// carried an overflow attribute.
    fn compare_exits(
        reader: &RlogReader<'_>,
        obj: &[u8],
        pred: &Predicate,
        columns: &ColumnSelection,
        kept: &Kept,
        case: &str,
    ) -> Vec<(bool, bool)> {
        let mut rows_cursor = reader
            .scan_blocks(pred, &[], columns)
            .expect("open row cursor");
        let mut col_cursor = reader
            .scan_blocks(pred, &[], columns)
            .expect("open columnar cursor");
        let mut flags = Vec::new();
        loop {
            let records = rows_cursor.next_block(obj).expect("row exit");
            let view = col_cursor.next_block_columnar(obj).expect("columnar exit");
            match (records, view) {
                (None, None) => break,
                (Some(records), Some(view)) => {
                    assert_eq!(
                        view.surviving_count(),
                        records.len(),
                        "{case}: surviving row count must equal the row exit's record count"
                    );
                    assert!(
                        view.record_count() >= view.surviving_count(),
                        "{case}: surviving rows cannot outnumber the block's rows"
                    );
                    for (i, r) in records.iter().enumerate() {
                        assert_row_matches(&view, i, r, kept);
                    }
                    // Out-of-range reads are `None`, never another row's data.
                    assert_eq!(view.ts(view.surviving_count()), None, "{case}");

                    // The gather iterators walk the same cells in the same order
                    // as the per-row readers.
                    let ts_iter: Vec<Option<i64>> = view.iter_ts().collect();
                    let ts_rows: Vec<Option<i64>> =
                        (0..view.surviving_count()).map(|i| view.ts(i)).collect();
                    assert_eq!(ts_iter, ts_rows, "{case}: iter_ts");
                    let body_iter: Vec<Option<&[u8]>> = view.iter_body().collect();
                    let body_rows: Vec<Option<&[u8]>> =
                        (0..view.surviving_count()).map(|i| view.body(i)).collect();
                    assert_eq!(body_iter, body_rows, "{case}: iter_body");
                    assert_eq!(
                        view.iter_stream_ref().collect::<Vec<_>>(),
                        (0..view.surviving_count())
                            .map(|i| view.stream_ref(i))
                            .collect::<Vec<_>>(),
                        "{case}: iter_stream_ref"
                    );

                    if columns.is_all() {
                        assert_eq!(
                            view.pages_skipped(),
                            0,
                            "{case}: an all-columns decode skips no page"
                        );
                    }
                    assert!(
                        view.pages_decoded() > 0,
                        "{case}: a surviving block decodes at least one page"
                    );

                    let record_has_overflow = records
                        .iter()
                        .any(|r| r.attrs.iter().any(|(k, _)| k == OVERFLOW_KEY));
                    flags.push((view.has_attrs_raw_page(), record_has_overflow));
                }
                (records, view) => panic!(
                    "{case}: exits disagree on exhaustion (row exit {}, columnar exit {})",
                    records.is_some(),
                    view.is_some()
                ),
            }
        }
        assert_eq!(
            rows_cursor.stats(),
            col_cursor.stats(),
            "{case}: both exits must account for the same blocks and pages"
        );
        flags
    }

    /// Acceptance test for the columnar block view (issue #413): every field of
    /// every surviving row, read through the view, equals the corresponding
    /// field of the `LogRecord` the row exit produces for the same block at the
    /// same position -- across an all-columns and a projected decode, and a
    /// match-everything and a selective predicate.
    ///
    /// The selective predicate is the load-bearing half: it keeps a
    /// non-contiguous subset of each block's rows, so an accessor that read its
    /// index as a raw block row position would disagree here.
    #[test]
    fn columnar_view_matches_rebuilt_records() {
        let cfg = RlogConfig {
            block_target_records: 3,
            max_dynamic_columns: COLUMNAR_MAX_COLUMNS,
            ..RlogConfig::default()
        };
        let obj = build(cfg, columnar_corpus());
        let reader = RlogReader::new(&obj, &cfg).expect("open object");

        let all_rows = Predicate::And(Vec::new());
        let selective = Predicate::HasWord {
            field: FieldSel::Body,
            word: "keep".into(),
        };
        // Projected: no observed_ts, severity_num, flags, trace_id or span_id,
        // and only one of the five dynamic columns.
        let projected = ColumnSelection::fixed_only()
            .with_body()
            .with_severity_text()
            .with_attr("a_str");
        let all_kept = Kept {
            observed_ts: true,
            severity_num: true,
            flags: true,
        };
        let projected_kept = Kept {
            observed_ts: false,
            severity_num: false,
            flags: false,
        };

        let flags = compare_exits(
            &reader,
            &obj,
            &all_rows,
            &ColumnSelection::all(),
            &all_kept,
            "match-all / all-columns",
        );
        // With a match-everything predicate every row survives, so the row
        // exit's records cover the whole block and the `attrs_raw` page flag is
        // exactly "some record here spilled".
        assert!(flags.len() > 1, "corpus must produce several blocks");
        for (has_page, record_has_overflow) in &flags {
            assert_eq!(
                has_page, record_has_overflow,
                "attrs_raw page presence must match the block's spilled records"
            );
        }
        assert!(
            flags.iter().any(|(p, _)| *p),
            "corpus must include a block whose records spill to attrs_raw"
        );
        assert!(
            flags.iter().any(|(p, _)| !*p),
            "corpus must include a block with no attrs_raw spill"
        );

        compare_exits(
            &reader,
            &obj,
            &selective,
            &ColumnSelection::all(),
            &all_kept,
            "selective / all-columns",
        );
        compare_exits(
            &reader,
            &obj,
            &all_rows,
            &projected,
            &projected_kept,
            "match-all / projected",
        );
        let selective_projected = compare_exits(
            &reader,
            &obj,
            &selective,
            &projected,
            &projected_kept,
            "selective / projected",
        );
        // The projected decode leaves `attrs_raw` decodable (naming an attribute
        // key keeps it, since the key may have spilled), so the page flag is
        // still answered from descriptors and still varies across blocks.
        assert!(selective_projected.iter().any(|(p, _)| *p));
        assert!(selective_projected.iter().any(|(p, _)| !*p));

        // A projected decode really did skip pages, so the comparison above was
        // over a partial decode rather than a silently-full one.
        let mut cursor = reader
            .scan_blocks(&all_rows, &[], &projected)
            .expect("open cursor");
        while cursor
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .is_some()
        {}
        assert!(
            cursor.stats().pages_skipped > 0,
            "the projected selection must leave pages undecoded"
        );
    }

    mod decoded_cache_reader {
        use super::*;
        use crate::block::CachedColumn;
        use crate::decoded_cache::{DecodedCacheCounters, DecodedColumnCache};
        use crate::record::FIRST_DYNAMIC_COL;
        use proptest::prelude::*;
        use ravel_types::accounting::AccessIntent;
        use std::collections::BTreeSet;

        type BlockCells = Vec<(u32, Vec<Option<Vec<u8>>>)>;

        fn attach_to(
            cache: &Arc<DecodedColumnCache>,
            counters: &Arc<DecodedCacheCounters>,
        ) -> DecodedCacheAttach {
            DecodedCacheAttach {
                cache: Arc::clone(cache),
                tenant: [7; 16],
                object: [9; 32],
                intent: AccessIntent::Interactive,
                counters: Arc::clone(counters),
                serve_deferred: false,
            }
        }

        /// [`attach_to`] for a scan the plan pass judged to fit, which serves
        /// and offers its Contains-deferred columns.
        fn serving(
            cache: &Arc<DecodedColumnCache>,
            counters: &Arc<DecodedCacheCounters>,
        ) -> DecodedCacheAttach {
            DecodedCacheAttach {
                serve_deferred: true,
                ..attach_to(cache, counters)
            }
        }

        fn kind(c: &CachedColumn) -> &'static str {
            match c {
                CachedColumn::I64(_) => "i64",
                CachedColumn::F64(_) => "f64",
                CachedColumn::Bool(_) => "bool",
                CachedColumn::Plain(_) => "plain",
                CachedColumn::Dict(_) => "dict",
                CachedColumn::Fixed(_) => "fixed",
            }
        }

        /// Every column the scan's current block holds, as per-row cells.
        fn block_cells(scan: &BlockScan) -> BlockCells {
            let block = scan.current.as_ref().expect("a decoded block");
            (0..FIRST_DYNAMIC_COL + 64)
                .filter_map(|cid| block.cached_column(cid).map(|c| (cid, c.cells())))
                .collect()
        }

        /// Scans `obj` on the columnar path over every column, optionally with
        /// the cache attached, and returns each block's cells.
        fn columnar_cells(
            obj: &[u8],
            cfg: &RlogConfig,
            attach: Option<DecodedCacheAttach>,
        ) -> Vec<BlockCells> {
            let reader = RlogReader::new(obj, cfg).expect("open object");
            let mut scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .expect("open cursor");
            if let Some(a) = attach {
                scan.attach_decoded_cache(a);
            }
            let mut out = Vec::new();
            while scan
                .next_block_columnar(obj)
                .expect("columnar exit")
                .is_some()
            {
                out.push(block_cells(&scan));
            }
            out
        }

        /// A cold scan that fills the cache and a hot scan served from it both
        /// read exactly the cells of a scan with no cache, and every cached
        /// entry the hot scan pins equals the fresh decode of its column.
        /// Returns the kinds of the columns served from the cache.
        fn cached_matches_fresh(obj: &[u8], cfg: &RlogConfig) -> BTreeSet<&'static str> {
            let fresh = columnar_cells(obj, cfg, None);
            let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
            let cold = Arc::new(DecodedCacheCounters::default());
            assert_eq!(
                columnar_cells(obj, cfg, Some(attach_to(&cache, &cold))),
                fresh
            );
            assert!(cold.snapshot().admissions > 0);

            let reader = RlogReader::new(obj, cfg).expect("open object");
            let mut scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .expect("open cursor");
            let hot = Arc::new(DecodedCacheCounters::default());
            scan.attach_decoded_cache(attach_to(&cache, &hot));
            let mut kinds = BTreeSet::new();
            let mut b = 0;
            while scan
                .next_block_columnar(obj)
                .expect("columnar exit")
                .is_some()
            {
                let want = &fresh[b];
                assert_eq!(&block_cells(&scan), want, "block {b}");
                assert!(!scan.served.is_empty());
                assert_eq!(scan.served.len(), scan.pins.len());
                for (cid, entry) in scan.served.iter().zip(&scan.pins) {
                    let (_, cells) = want
                        .iter()
                        .find(|(c, _)| c == cid)
                        .expect("a served column exists in the fresh decode");
                    assert_eq!(&entry.column().cells(), cells, "block {b} column {cid}");
                    kinds.insert(kind(entry.column()));
                }
                b += 1;
            }
            assert_eq!(b, fresh.len());
            let s = hot.snapshot();
            assert_eq!((s.misses, s.admissions), (0, 0));
            kinds
        }

        /// A block with cached `ts` and `stream_ref` and a freshly decoded body
        /// charges the scan only the body (and the slot vectors): the resident
        /// charge is the decoded figure less the cached entries' bytes, the
        /// body's pages are the only ones decoded, and the row path never reads
        /// or fills the cache (ADR-3326 decisions 1 and 4).
        #[test]
        fn decoded_cache_hit_is_charged_once_and_decodes_only_missing_columns() {
            let cfg = RlogConfig {
                block_target_records: 4,
                ..RlogConfig::default()
            };
            let recs: Vec<LogRecord> = (0..12)
                .map(|i| rec(0, 100 + i, &format!("body number {i}")))
                .collect();
            let obj = build(cfg, recs);
            let reader = RlogReader::new(&obj, &cfg).expect("open object");
            let all_rows = Predicate::And(Vec::new());
            let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));

            // The row path first, on an empty cache: it neither reads nor fills.
            let rows_counters = Arc::new(DecodedCacheCounters::default());
            let mut rows = reader
                .scan_blocks(&all_rows, &[], &ColumnSelection::fixed_only())
                .expect("open cursor");
            rows.attach_decoded_cache(attach_to(&cache, &rows_counters));
            while rows.next_block(&obj).expect("row exit").is_some() {}
            assert_eq!(rows_counters.snapshot(), Default::default());
            assert!(cache.is_empty());

            let cold = Arc::new(DecodedCacheCounters::default());
            let mut first = reader
                .scan_blocks(&all_rows, &[], &ColumnSelection::fixed_only())
                .expect("open cursor");
            first.attach_decoded_cache(attach_to(&cache, &cold));
            while let Some(view) = first.next_block_columnar(&obj).expect("columnar exit") {
                assert!(view.served_columns().is_empty());
                assert_eq!(view.resident_charge_bytes(), view.decoded_bytes());
            }
            assert_eq!(
                cold.snapshot().admissions,
                6,
                "ts and stream_ref of 3 blocks"
            );

            // The row path on a full cache: still no lookup and no admission.
            let rows_counters = Arc::new(DecodedCacheCounters::default());
            let mut rows = reader
                .scan_blocks(&all_rows, &[], &ColumnSelection::fixed_only())
                .expect("open cursor");
            rows.attach_decoded_cache(attach_to(&cache, &rows_counters));
            while rows.next_block(&obj).expect("row exit").is_some() {
                assert!(rows.served_columns().is_empty());
            }
            assert_eq!(rows_counters.snapshot(), Default::default());
            assert_eq!(cache.process_counters().hits, 0);

            let hot = Arc::new(DecodedCacheCounters::default());
            let mut second = reader
                .scan_blocks(&all_rows, &[], &ColumnSelection::fixed_only().with_body())
                .expect("open cursor");
            let attach = attach_to(&cache, &hot);
            let keys = |block: u32, c: u32| attach.key(block, c);
            second.attach_decoded_cache(attach_to(&cache, &hot));
            let mut blocks = 0u32;
            while let Some(block) = second.next_block_index() {
                let block = u32::try_from(block).expect("small block index");
                let view = second
                    .next_block_columnar(&obj)
                    .expect("columnar exit")
                    .expect("a block");
                let mut served = view.served_columns().to_vec();
                served.sort_unstable();
                let mut want = vec![COL_TS, COL_STREAM_REF];
                want.sort_unstable();
                assert_eq!(served, want);
                let cached: u64 = served
                    .iter()
                    .map(|&c| {
                        cache
                            .entry_bytes(&keys(block, c))
                            .expect("served column is resident")
                    })
                    .sum();
                assert!(cached > 0);
                assert_eq!(
                    view.resident_charge_bytes() as u64,
                    view.decoded_bytes() as u64 - cached,
                    "the scan's charge leaves out exactly the cached columns' bytes"
                );
                assert_eq!(
                    view.pages_decoded(),
                    1,
                    "only the body's value page is decoded on a partial hit"
                );
                blocks += 1;
            }
            assert_eq!(blocks, 3);
            let s = hot.snapshot();
            assert_eq!((s.hits, s.misses, s.admissions), (6, 3, 3));
        }

        /// ADR-3326, serve-if-fits amendment: the plan-time estimate of every
        /// (block, column) a scan would hold, summed per kind, against the
        /// summed `heap_bytes` of the same columns decoded, which is what
        /// `offer` charges. The fixture holds every kind the cache keeps:
        /// integers (one partially present), f64, bool, trace and span ids
        /// (trace ids partially present), a plain `body`, a URL-shaped `url`
        /// stored as a per-block dictionary in seven blocks (16 distinct URLs
        /// of about 80 bytes over 64 rows a block, none shared between
        /// blocks) and as a plain page in the eighth, and a low-cardinality
        /// `svc` stored as a row group dictionary.
        ///
        /// Seen failing against an estimate that charges each block a
        /// group's dictionary divided over the group's blocks rather than
        /// whole: the `GroupDict` `>=` assertion fails.
        #[test]
        fn the_decoded_set_estimate_matches_heap_bytes_per_kind() {
            use crate::block::EstimateKind;
            use std::collections::HashMap;

            // splitmix64's finalizer: URL text no two blocks share and zstd
            // cannot shorten across entries.
            fn mix(mut z: u64) -> u64 {
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^ (z >> 31)
            }
            // Under `Estimated` a block takes a dictionary page when at most
            // half its rows are distinct. The last block's URLs are all
            // distinct, so it takes a plain page, which keeps `url` out of the
            // row group dictionary decision for the group.
            let cfg = RlogConfig {
                block_target_records: 64,
                page_choice: crate::block::PageChoice::Estimated,
                ..RlogConfig::default()
            };
            let recs: Vec<LogRecord> = (0..512i64)
                .map(|i| {
                    let block = i / 64;
                    let url = if block == 7 {
                        block * 1000 + i % 64
                    } else {
                        block * 1000 + (i % 64) % 16
                    };
                    let mut attrs = vec![
                        attr(
                            "url",
                            AttrValue::Str(format!(
                                "https://shop{block}.example.net/item/{:016x}?ref={:016x}&b={block}",
                                mix(url as u64),
                                mix(!(url as u64))
                            )),
                        ),
                        attr("svc", AttrValue::Str(format!("svc-{}", i % 3))),
                        attr("f", AttrValue::F64(i as f64 / 3.0)),
                        attr("b", AttrValue::Bool(i % 3 == 0)),
                    ];
                    if i % 2 == 0 {
                        attrs.push(attr("n", AttrValue::I64(i * 7 - 50)));
                    }
                    let mut r = rec_attrs(
                        0,
                        100 + i,
                        &format!("request number {i} served for /path/segment/{}", i * 7919),
                        attrs,
                    );
                    let id = u8::try_from(i % 251).expect("small");
                    r.trace_id = (i % 3 != 0).then_some([id; 16]);
                    r.span_id = Some([id.wrapping_add(1); 8]);
                    r
                })
                .collect();
            let obj = build(cfg, recs);
            let reader = RlogReader::new(&obj, &cfg).expect("open object");
            let dirs = reader.directories();
            let blocks: Vec<usize> = (0..dirs.skip_index().l0.len()).collect();
            assert_eq!(blocks.len(), 8);
            let estimates = dirs
                .decoded_set_estimates(&ColumnSelection::all(), &blocks)
                .expect("estimate");

            let mut actual: HashMap<(u32, u32), u64> = HashMap::new();
            let mut scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .expect("open cursor");
            while let Some(b) = scan.next_block_index() {
                let b = u32::try_from(b).expect("small block index");
                scan.next_block_columnar(&obj)
                    .expect("columnar exit")
                    .expect("a block");
                let block = scan.current.as_ref().expect("a decoded block");
                for cid in 0..FIRST_DYNAMIC_COL + 64 {
                    if let Some(c) = block.cached_column(cid) {
                        actual.insert((b, cid), c.heap_bytes() as u64);
                    }
                }
            }
            assert_eq!(
                estimates.len(),
                actual.len(),
                "one estimate per decoded column"
            );

            let url = reader
                .field_dir()
                .column("url", FieldType::Str)
                .expect("url column")
                .column_id;
            let svc = reader
                .field_dir()
                .column("svc", FieldType::Str)
                .expect("svc column")
                .column_id;
            let mut sums: HashMap<EstimateKind, (u64, u64)> = HashMap::new();
            for e in &estimates {
                let got = actual
                    .get(&(e.block, e.column))
                    .copied()
                    .unwrap_or_else(|| panic!("block {} column {} decoded", e.block, e.column));
                if e.column == url {
                    let want = if e.block == 7 {
                        EstimateKind::Plain
                    } else {
                        EstimateKind::BlockDict
                    };
                    assert_eq!(e.kind, want, "url in block {}", e.block);
                }
                if e.column == svc {
                    assert_eq!(e.kind, EstimateKind::GroupDict, "svc in block {}", e.block);
                }
                let sum = sums.entry(e.kind).or_default();
                sum.0 += e.bytes;
                sum.1 += got;
            }
            for kind in [
                EstimateKind::FixedWidth,
                EstimateKind::Plain,
                EstimateKind::BlockDict,
                EstimateKind::GroupDict,
            ] {
                let (est, got) = sums.get(&kind).copied().unwrap_or_default();
                assert!(got > 0, "{kind:?} is in the fixture");
                let ratio = est as f64 / got as f64;
                eprintln!("{kind:?}: estimate {est}, heap_bytes {got}, ratio {ratio:.4}");
                match kind {
                    EstimateKind::FixedWidth => assert_eq!(est, got, "{kind:?} is exact"),
                    EstimateKind::GroupDict => {
                        assert!(est >= got, "{kind:?}: {est} under {got}");
                    }
                    EstimateKind::Plain | EstimateKind::BlockDict => {
                        assert!((0.96..=1.08).contains(&ratio), "{kind:?}: ratio {ratio}");
                    }
                }
            }
            assert_eq!(
                dirs.decoded_set_estimate(&ColumnSelection::all(), &blocks)
                    .expect("estimate"),
                sums.values().map(|s| s.0).sum::<u64>()
            );
        }

        /// Three blocks of four rows whose `k` column a `Contains` arm on
        /// `value 1` defers and narrows to a third of its rows.
        fn contains_fixture() -> (RlogConfig, Vec<u8>, Predicate) {
            let cfg = RlogConfig {
                block_target_records: 4,
                ..RlogConfig::default()
            };
            let recs: Vec<LogRecord> = (0..12)
                .map(|i| {
                    rec_attrs(
                        0,
                        100 + i,
                        &format!("body {i}"),
                        vec![attr("k", AttrValue::Str(format!("value {}", i % 3)))],
                    )
                })
                .collect();
            let obj = build(cfg, recs);
            let contains = Predicate::Contains {
                key: "k".into(),
                needle: "value 1".into(),
                negated: false,
            };
            (cfg, obj, contains)
        }

        /// Each block's cells of a `pred` scan over every column, with
        /// `attach` attached when given.
        fn contains_cells(
            obj: &[u8],
            cfg: &RlogConfig,
            pred: &Predicate,
            attach: Option<DecodedCacheAttach>,
        ) -> Vec<BlockCells> {
            let reader = RlogReader::new(obj, cfg).expect("open object");
            let mut scan = reader
                .scan_blocks(pred, &[], &ColumnSelection::all())
                .expect("open cursor");
            if let Some(a) = attach {
                scan.attach_decoded_cache(a);
            }
            let mut out = Vec::new();
            while scan
                .next_block_columnar(obj)
                .expect("columnar exit")
                .is_some()
            {
                out.push(block_cells(&scan));
            }
            out
        }

        /// In a scan that does not fit the cache a column a `Contains` arm
        /// defers is never looked up nor offered, on a cold run or a hot one,
        /// while the other columns of the same blocks are served (ADR-3326,
        /// serve-if-fits amendment, decision 2).
        #[test]
        fn a_contains_deferred_column_is_never_cached_when_the_scan_does_not_fit() {
            let (cfg, obj, contains) = contains_fixture();
            let lookups: u64 = columnar_cells(&obj, &cfg, None)
                .iter()
                .map(|b| b.len() as u64)
                .sum();
            let reader = RlogReader::new(&obj, &cfg).expect("open object");
            let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
            let mut deferred = Vec::new();
            for run in 0..3 {
                let counters = Arc::new(DecodedCacheCounters::default());
                let mut scan = reader
                    .scan_blocks(&contains, &[], &ColumnSelection::all())
                    .expect("open cursor");
                deferred.clone_from(&scan.deferred);
                assert_eq!(deferred.len(), 1, "the Contains arm defers its column");
                scan.attach_decoded_cache(attach_to(&cache, &counters));
                while let Some(view) = scan.next_block_columnar(&obj).expect("columnar exit") {
                    assert!(!view.served_columns().contains(&deferred[0]));
                }
                let s = counters.snapshot();
                // Every column but the deferred one is looked up once per
                // block.
                assert_eq!(s.hits + s.misses, lookups - 3, "run {run}");
                if run == 0 {
                    assert_eq!(s.admissions, s.misses, "run {run}");
                } else {
                    assert_eq!((s.misses, s.admissions), (0, 0), "run {run}");
                }
            }
            assert_eq!(cache.column_hits(deferred[0]), 0);
            assert_eq!(cache.column_hits(COL_TS), 6, "two hot runs over 3 blocks");
            for b in 0..3 {
                let key = attach_to(&cache, &Arc::default()).key(b, deferred[0]);
                assert_eq!(cache.entry_bytes(&key), None, "never admitted");
            }
        }

        /// In a scan that fits the cache, a column a `Contains` arm defers is
        /// decoded validated on the cold run, admitted whole before its
        /// survivor narrowing, and served on every later run: each run reads
        /// exactly the cells of the same scan with no cache, and the entry
        /// equals a fresh full decode of the column bit for bit, so no narrowed
        /// copy was admitted (ADR-3326, LIKE-deferred amendment, decisions 2
        /// to 4). The served copy the block narrows leaves the served list, so
        /// the scan is charged for it.
        ///
        /// Seen failing against leaving a narrowed served column in the
        /// served list: the "narrowed, so charged" assertion fails on run 1.
        #[test]
        fn a_contains_deferred_column_is_served_whole_when_the_scan_fits() {
            let (cfg, obj, contains) = contains_fixture();
            let fresh = columnar_cells(&obj, &cfg, None);
            let uncached = contains_cells(&obj, &cfg, &contains, None);
            let reader = RlogReader::new(&obj, &cfg).expect("open object");
            let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
            let mut deferred = 0;
            for run in 0..3 {
                let counters = Arc::new(DecodedCacheCounters::default());
                let mut scan = reader
                    .scan_blocks(&contains, &[], &ColumnSelection::all())
                    .expect("open cursor");
                deferred = scan.deferred[0];
                scan.attach_decoded_cache(serving(&cache, &counters));
                let mut b = 0usize;
                while let Some(view) = scan.next_block_columnar(&obj).expect("columnar exit") {
                    let mut served = view.served_columns().to_vec();
                    assert!(!served.contains(&deferred), "narrowed, so charged");
                    let charge = view.resident_charge_bytes();
                    let current = scan.current.as_ref().expect("a decoded block");
                    let narrowed = current
                        .cached_column(deferred)
                        .expect("the deferred column is decoded")
                        .heap_bytes();
                    served.push(deferred);
                    assert_eq!(
                        charge,
                        current.heap_bytes_excluding(&served) + narrowed,
                        "run {run} block {b}: the narrowed copy is charged"
                    );
                    assert_eq!(block_cells(&scan), uncached[b], "run {run} block {b}");
                    let (_, whole) = fresh[b]
                        .iter()
                        .find(|(c, _)| *c == deferred)
                        .expect("the deferred column is in the fresh decode");
                    let pinned = scan
                        .pins
                        .iter()
                        .filter(|e| e.column().cells() == *whole)
                        .count();
                    assert_eq!(pinned, 1, "run {run} block {b}: the whole column is pinned");
                    b += 1;
                }
                assert_eq!(b, 3);
                let s = counters.snapshot();
                let lookups: u64 = fresh.iter().map(|b| b.len() as u64).sum();
                assert_eq!(s.hits + s.misses, lookups, "run {run}: every column");
                assert_eq!(s.unvalidated_refusals, 0, "run {run}");
                if run == 0 {
                    assert_eq!(s.hits, 0);
                    assert_eq!(s.admissions, s.misses);
                } else {
                    assert_eq!((s.misses, s.admissions), (0, 0), "run {run}");
                }
            }
            assert_eq!(cache.column_hits(deferred), 6, "two hot runs over 3 blocks");
        }

        /// ADR-3326, zero-copy values amendment, decision 5: a block's own
        /// dictionary (an `Enc::Dict` page) is decoded into a `DictValues` of
        /// its own, never into the scan's `DictCache`, which holds row group
        /// dictionaries only. Its entry shares that dictionary's reservation
        /// cell, and while the scan is on its block the scan pins the entry
        /// and holds the column, so a pressure pass keeps it. Once the scan
        /// is on block 1 of the same row group nothing outside the cache
        /// holds that column, so a pressure pass evicts the entry, reports
        /// its bytes freed, and leaves the budget's reserved figure equal to
        /// the cache's resident total.
        ///
        /// FLIP: make `CachedColumn::cell_column_held_outside` answer `true`
        /// for every dictionary and the block 0 entry is never freed
        /// ("evicted once the scan moved on").
        #[test]
        fn a_block_dictionary_is_freed_by_pressure_once_the_scan_moves_on() {
            use ravel_memory::{ExhaustionCause, MemoryBudget};
            let cfg = RlogConfig {
                block_target_records: 4,
                ..RlogConfig::default()
            };
            let recs: Vec<LogRecord> = (0..8)
                .map(|i| {
                    rec_attrs(
                        0,
                        100 + i,
                        &format!("body {i}"),
                        vec![attr("svc", AttrValue::Str(format!("svc-{}", i / 4)))],
                    )
                })
                .collect();
            let obj = build(cfg, recs);
            let reader = RlogReader::new(&obj, &cfg).expect("open object");
            assert_eq!(reader.row_group_count(), 1);
            let budget = Arc::new(MemoryBudget::new(4 << 30));
            let cache = Arc::new(DecodedColumnCache::new(1 << 30, Some(Arc::clone(&budget))));
            let counters = Arc::new(DecodedCacheCounters::default());
            let attach = attach_to(&cache, &counters);
            let mut scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .expect("open cursor");
            scan.attach_decoded_cache(attach_to(&cache, &counters));
            assert!(scan.next_block_columnar(&obj).expect("block 0").is_some());
            let block = scan.current.as_ref().expect("a decoded block");
            let dict = (0..FIRST_DYNAMIC_COL + 64)
                .find(|&cid| {
                    block
                        .cached_column(cid)
                        .is_some_and(|c| matches!(c, CachedColumn::Dict(_)) && c.memo_capable())
                })
                .expect("block 0 has a dictionary of its own");
            let key = attach.key(0, dict);
            let bytes = cache.entry_bytes(&key).expect("admitted on block 0");
            cache.evict_for_pressure(u64::MAX, 0, ExhaustionCause::Accounted);
            assert_eq!(cache.entry_bytes(&key), Some(bytes), "held on its block");

            assert!(scan.next_block_columnar(&obj).expect("block 1").is_some());
            let freed = cache.evict_for_pressure(u64::MAX, 0, ExhaustionCause::Accounted);
            assert_eq!(
                cache.entry_bytes(&key),
                None,
                "evicted once the scan moved on"
            );
            assert!(freed >= bytes, "freed {freed}, entry {bytes}");
            assert_eq!(budget.reserved(), cache.resident_bytes());
        }

        /// The deterministic corpus reaches every cached column kind, so the
        /// property below is not vacuous for any of them.
        #[test]
        fn cached_columns_cover_every_kind_and_equal_a_fresh_decode() {
            let cfg = RlogConfig {
                block_target_records: 8,
                ..RlogConfig::default()
            };
            let recs: Vec<LogRecord> = (0..24)
                .map(|i| {
                    let mut r = rec_attrs(
                        u8::try_from(i % 2).expect("tiny"),
                        100 + i,
                        &format!(
                            "distinct body {i} {}",
                            "x".repeat(usize::try_from(i).expect("tiny"))
                        ),
                        vec![
                            attr("n", AttrValue::I64(i * 7 - 50)),
                            attr(
                                "f",
                                AttrValue::F64(f64::from(u32::try_from(i).expect("tiny")) / 3.0),
                            ),
                            attr("b", AttrValue::Bool(i % 3 == 0)),
                            attr("svc", AttrValue::Str(format!("svc-{}", i % 2))),
                        ],
                    );
                    if i % 2 == 0 {
                        r.trace_id = Some([u8::try_from(i).expect("tiny"); 16]);
                        r.span_id = Some([1; 8]);
                    }
                    r
                })
                .collect();
            let obj = build(cfg, recs);
            let kinds = cached_matches_fresh(&obj, &cfg);
            assert_eq!(
                kinds,
                BTreeSet::from(["bool", "dict", "f64", "fixed", "i64", "plain"])
            );
        }

        fn arb_record() -> impl Strategy<Value = LogRecord> {
            (
                0u8..3,
                -1000i64..1000,
                "[a-z ]{0,24}",
                proptest::option::of(any::<i64>()),
                proptest::option::of(any::<u64>()),
                proptest::option::of(any::<bool>()),
                proptest::option::of(0u8..3),
                proptest::option::of(any::<[u8; 16]>()),
            )
                .prop_map(|(stream, ts, body, n, f, b, s, trace)| {
                    let mut attrs = Vec::new();
                    if let Some(n) = n {
                        attrs.push(attr("n", AttrValue::I64(n)));
                    }
                    if let Some(f) = f {
                        attrs.push(attr("f", AttrValue::F64(f64::from_bits(f))));
                    }
                    if let Some(b) = b {
                        attrs.push(attr("b", AttrValue::Bool(b)));
                    }
                    if let Some(s) = s {
                        attrs.push(attr("svc", AttrValue::Str(format!("svc-{s}"))));
                    }
                    let mut r = rec_attrs(stream, ts, &body, attrs);
                    r.trace_id = trace;
                    r
                })
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(64))]

            /// A cached column of any kind (i64, f64 including NaN payloads and
            /// -0.0 by bit pattern, bool, plain and dictionary strings, fixed
            /// ids) equals a fresh decode of the same block and column.
            #[test]
            fn a_cached_column_equals_a_fresh_decode(
                recs in proptest::collection::vec(arb_record(), 1..40),
                block in 1usize..8,
            ) {
                let cfg = RlogConfig {
                    block_target_records: block,
                    ..RlogConfig::default()
                };
                let obj = build(cfg, recs);
                cached_matches_fresh(&obj, &cfg);
            }
        }
    }

    /// `ColumnarBlockView::str_dict` hands out a dictionary-encoded string
    /// column intact, and fusing it back through the dictionary yields exactly
    /// the per-row bytes the byte accessor returns for the same surviving rows
    /// (ADR-0099 decision 4, deliverable 5). Presence is carried by the id
    /// vector, so a surviving row whose column value is absent reads `None`
    /// through both, an empty-string value survives as an empty dictionary
    /// entry, and a plain-page column exposes no dictionary at all.
    ///
    /// The selective predicate drops a middle row, so the surviving rows are
    /// non-contiguous: a dictionary that addressed ids by raw block row rather
    /// than by surviving-row index would disagree here.
    #[test]
    fn columnar_str_dict_fuses_to_byte_accessor() {
        let cfg = RlogConfig {
            block_target_records: 8,
            max_dynamic_columns: COLUMNAR_MAX_COLUMNS,
            ..RlogConfig::default()
        };
        // "svc" is low cardinality (3 distinct across 6 present of 8 rows -> a
        // dictionary page), carries an empty-string value, and is absent from
        // two rows. Bodies are all distinct -> a plain page, and worded so
        // `keep` drops one row to make the survivors non-contiguous.
        let recs = vec![
            rec_attrs(
                0,
                100,
                "keep a",
                vec![attr("svc", AttrValue::Str("api".into()))],
            ),
            rec_attrs(
                0,
                101,
                "keep b",
                vec![attr("svc", AttrValue::Str("".into()))],
            ),
            rec_attrs(0, 102, "drop c", Vec::new()),
            rec_attrs(
                0,
                103,
                "keep d",
                vec![attr("svc", AttrValue::Str("api".into()))],
            ),
            rec_attrs(
                0,
                104,
                "keep e",
                vec![attr("svc", AttrValue::Str("db".into()))],
            ),
            rec_attrs(0, 105, "keep f", Vec::new()),
            rec_attrs(
                0,
                106,
                "keep g",
                vec![attr("svc", AttrValue::Str("db".into()))],
            ),
            rec_attrs(
                0,
                107,
                "keep h",
                vec![attr("svc", AttrValue::Str("api".into()))],
            ),
        ];
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open object");
        let pred = Predicate::HasWord {
            field: FieldSel::Body,
            word: "keep".into(),
        };

        let mut cursor = reader
            .scan_blocks(&pred, &[], &ColumnSelection::all())
            .expect("open cursor");
        let mut saw_dict = false;
        let mut saw_absent = false;
        let mut saw_empty = false;
        while let Some(view) = cursor.next_block_columnar(&obj).expect("columnar exit") {
            // A plain-page column (all-distinct bodies) exposes no dictionary.
            assert!(
                view.str_dict(COL_BODY).is_none(),
                "a plain page must not be forced into a dictionary"
            );

            let svc = view
                .resolve_attr("svc", FieldType::Str)
                .expect("svc has a FIELD_DIR column");
            let dict = view
                .str_dict(svc.column_id)
                .expect("the svc column is a dictionary page");
            saw_dict = true;
            assert_eq!(
                dict.len(),
                view.surviving_count(),
                "the dictionary column spans exactly the surviving rows"
            );

            for i in 0..view.surviving_count() {
                let via_bytes = view.bytes_at(svc.column_id, i);
                // Fusing the dictionary form equals the byte accessor cell.
                assert_eq!(dict.value_at(i), via_bytes, "surviving row {i}");
                match dict.id_at(i) {
                    Some(id) => {
                        let entry = dict.dict()[id as usize].as_slice();
                        assert_eq!(Some(entry), via_bytes, "id maps through dict() at {i}");
                        if entry.is_empty() {
                            saw_empty = true;
                        }
                    }
                    None => {
                        saw_absent = true;
                        assert_eq!(via_bytes, None, "an absent id must read absent bytes");
                    }
                }
            }
            // The gather form agrees with the per-row form.
            let ids_iter: Vec<Option<u32>> = dict.iter_ids().collect();
            let ids_rows: Vec<Option<u32>> =
                (0..view.surviving_count()).map(|i| dict.id_at(i)).collect();
            assert_eq!(ids_iter, ids_rows, "iter_ids");
        }
        assert!(
            saw_dict,
            "the corpus must produce a dictionary-encoded svc page"
        );
        assert!(saw_absent, "a surviving row must carry an absent svc value");
        assert!(
            saw_empty,
            "a surviving row must carry an empty-string svc value"
        );
    }

    /// A four-row single-block fixture whose rows all match `keep`, carrying one
    /// column of every declared attribute type. Used by the cursor tests below.
    fn cursor_fixture() -> Vec<u8> {
        let cfg = RlogConfig {
            block_target_records: 16,
            max_dynamic_columns: 8,
            ..RlogConfig::default()
        };
        let recs = vec![
            rec_attrs(
                0,
                100,
                "keep a",
                vec![
                    attr("b_int", AttrValue::I64(1)),
                    attr("c_f64", AttrValue::F64(1.0)),
                    attr("d_bool", AttrValue::Bool(true)),
                    attr("a_str", AttrValue::Str("p".into())),
                    attr("e_bytes", AttrValue::Bytes(vec![1])),
                ],
            ),
            rec_attrs(0, 101, "keep b", vec![attr("b_int", AttrValue::I64(2))]),
            rec_attrs(0, 102, "keep c", vec![attr("c_f64", AttrValue::F64(3.0))]),
            // Row 3 sets no attribute at all: every dynamic column has a null
            // cell here.
            rec_attrs(0, 103, "keep d", Vec::new()),
        ];
        build(cfg, recs)
    }

    fn cursor_reader_cfg() -> RlogConfig {
        RlogConfig {
            block_target_records: 16,
            max_dynamic_columns: 8,
            ..RlogConfig::default()
        }
    }

    /// Deliverable 1 (#875): a cursor resolves its column once per block, so the
    /// scan does O(columns) resolutions, never O(rows x columns). Pins the exact
    /// count for a known 4-row, single-block fixture. The per-cell accessor --
    /// the pre-change path -- is shown resolving the column on every cell (R per
    /// column), so the exact-count assertion here fails against it: flipping the
    /// cursor loop's `cur.at(i)` back to `view.i64_at(col, i)` turns 6 into
    /// 6 * R.
    #[test]
    fn cursor_resolves_each_column_once_per_block() {
        let obj = cursor_fixture();
        let cfg = cursor_reader_cfg();
        let reader = RlogReader::new(&obj, &cfg).expect("open object");
        let pred = Predicate::And(Vec::new());
        let mut cursor = reader
            .scan_blocks(&pred, &[], &ColumnSelection::all())
            .expect("open cursor");
        let view = cursor
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let rows = view.surviving_count();
        assert_eq!(rows, 4, "match-all keeps every row of the single block");

        // Resolving these does not touch the block's column maps (FIELD_DIR
        // lookups), so they do not move the counter.
        let b_int = view.resolve_attr("b_int", FieldType::I64).expect("b_int");
        let c_f64 = view.resolve_attr("c_f64", FieldType::F64).expect("c_f64");
        let d_bool = view
            .resolve_attr("d_bool", FieldType::Bool)
            .expect("d_bool");
        let a_str = view.resolve_attr("a_str", FieldType::Str).expect("a_str");
        let e_bytes = view
            .resolve_attr("e_bytes", FieldType::Bytes)
            .expect("e_bytes");

        let base = view.column_lookups();
        // ts plus one column of every declared type: six distinct columns.
        let cur_ts = view.ts_cursor();
        let cur_bi = view.i64_cursor(b_int.column_id);
        let cur_cf = view.f64_bits_cursor(c_f64.column_id);
        let cur_db = view.bool_cursor(d_bool.column_id);
        let cur_as = view.bytes_cursor(a_str.column_id);
        let cur_eb = view.bytes_cursor(e_bytes.column_id);
        const COLUMNS: u64 = 6;
        // Walking every surviving row through the cursors adds no resolution.
        for i in 0..rows {
            let _ = (
                cur_ts.at(i),
                cur_bi.at(i),
                cur_cf.at(i),
                cur_db.at(i),
                cur_as.at(i),
                cur_eb.at(i),
            );
        }
        let cursor_lookups = view.column_lookups() - base;
        assert_eq!(
            cursor_lookups, COLUMNS,
            "one resolution per column, independent of the {rows} rows"
        );

        // The pre-change shape: the per-cell accessor resolves the column on
        // every cell. Over the two i64 columns (ts, b_int) that is exactly 2 per
        // row -- O(rows x columns), the cost this change deletes.
        let before = view.column_lookups();
        for i in 0..rows {
            let _ = view.i64_at(COL_TS, i);
            let _ = view.i64_at(b_int.column_id, i);
        }
        let per_cell = view.column_lookups() - before;
        assert_eq!(
            per_cell,
            2 * rows as u64,
            "per-cell accessor resolves once per cell"
        );
        assert!(
            per_cell > COLUMNS,
            "the pre-change per-cell path fails the O(columns) bound"
        );
    }

    /// Deliverable 1 correctness bar (#875): a cursor keeps an absent column and
    /// a present-but-null cell distinguishable, both directions. Both read as
    /// `None` at the value level -- byte-identical to the per-cell accessor the
    /// scan used before -- while `is_column_present` tells the two apart.
    #[test]
    fn cursor_distinguishes_absent_column_from_null_cell() {
        let obj = cursor_fixture();
        let cfg = cursor_reader_cfg();
        let reader = RlogReader::new(&obj, &cfg).expect("open object");
        let pred = Predicate::And(Vec::new());
        let mut cursor = reader
            .scan_blocks(&pred, &[], &ColumnSelection::all())
            .expect("open cursor");
        let view = cursor
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let b_int = view.resolve_attr("b_int", FieldType::I64).expect("b_int");

        // Present column, null cell: b_int is decoded but row 3 sets no value.
        let bi = view.i64_cursor(b_int.column_id);
        assert!(bi.is_column_present(), "b_int is a decoded column");
        assert_eq!(bi.at(0), Some(1), "row 0 sets b_int");
        assert_eq!(bi.at(3), None, "row 3 has a null b_int cell");

        // Absent column: b_int has no f64 storage, so an f64 cursor over its id
        // resolves to no column at all.
        let bi_as_f64 = view.f64_bits_cursor(b_int.column_id);
        assert!(
            !bi_as_f64.is_column_present(),
            "there is no f64 column for b_int"
        );
        assert_eq!(bi_as_f64.at(0), None, "an absent column reads None");

        // Both directions read None as a value, and the two are still
        // distinguishable through `is_column_present`.
        assert_eq!(bi.at(3), None, "null cell reads None");
        assert_eq!(bi_as_f64.at(0), None, "absent column reads None");
        assert_ne!(
            bi.is_column_present(),
            bi_as_f64.is_column_present(),
            "null cell and absent column stay distinguishable"
        );
    }

    /// Deliverable correctness bar (#875): the f64 cursor round-trips the exact
    /// stored bit pattern, so `-0.0` stays distinct from `+0.0` and a NaN payload
    /// survives. `f64_bits_at`/the cursor return bits for exactly this reason.
    #[test]
    fn f64_cursor_preserves_exact_bit_pattern() {
        let cfg = RlogConfig {
            block_target_records: 16,
            max_dynamic_columns: 8,
            ..RlogConfig::default()
        };
        let nan_payload = f64::from_bits(f64::NAN.to_bits() | 0x7);
        let recs = vec![
            rec_attrs(0, 100, "keep a", vec![attr("v", AttrValue::F64(-0.0))]),
            rec_attrs(0, 101, "keep b", vec![attr("v", AttrValue::F64(0.0))]),
            rec_attrs(
                0,
                102,
                "keep c",
                vec![attr("v", AttrValue::F64(nan_payload))],
            ),
            rec_attrs(0, 103, "keep d", vec![attr("v", AttrValue::F64(1.5))]),
        ];
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open object");
        let pred = Predicate::And(Vec::new());
        let mut cursor = reader
            .scan_blocks(&pred, &[], &ColumnSelection::all())
            .expect("open cursor");
        let view = cursor
            .next_block_columnar(&obj)
            .expect("columnar exit")
            .expect("one block");
        let v = view.resolve_attr("v", FieldType::F64).expect("v col");
        let cur = view.f64_bits_cursor(v.column_id);
        assert_eq!(cur.at(0), Some((-0.0f64).to_bits()), "-0.0 bit pattern");
        assert_eq!(cur.at(1), Some(0.0f64.to_bits()), "+0.0 bit pattern");
        assert_ne!(
            cur.at(0),
            cur.at(1),
            "-0.0 and +0.0 are distinct bit patterns"
        );
        assert_eq!(
            cur.at(2),
            Some(nan_payload.to_bits()),
            "NaN payload preserved"
        );
        assert_eq!(cur.at(3), Some(1.5f64.to_bits()));
    }

    /// Both exits reject a corrupt block with the same typed error, and neither
    /// panics. The flipped byte is inside block 0's stored extent, so its
    /// crc32c no longer matches its SKIP_IDX entry.
    #[test]
    fn corrupt_block_is_a_typed_error_through_both_exits() {
        let cfg = RlogConfig {
            block_target_records: 3,
            ..RlogConfig::default()
        };
        let good = build(cfg, columnar_corpus());
        let blocks_offset = open(&good)
            .expect("open footer")
            .section(kind::BLOCKS)
            .expect("BLOCKS section")
            .offset;
        let skip = skip_of(&good);
        let entry = skip.l0.first().expect("a first block");
        // The block's first byte. Under version 4 `block_len` spans the whole
        // row group (the block's pages are interleaved with its neighbours'),
        // so a midpoint offset would land in another block; `block_offset` is
        // the first block's own first page either way (ADR-0699 decision 1).
        let at = usize::try_from(blocks_offset + entry.block_offset).expect("offset fits");
        let mut obj = good.clone();
        obj[at] ^= 0xff;

        let pred = Predicate::And(Vec::new());
        let reader = RlogReader::new(&obj, &cfg).expect("footer and sections are intact");
        let err = reader
            .scan_blocks(&pred, &[], &ColumnSelection::all())
            .expect("open cursor")
            .next_block(&obj)
            .expect_err("row exit rejects the corrupt block");
        assert!(matches!(err, LogSegError::Corrupted(_)), "{err:?}");
        let err = reader
            .scan_blocks(&pred, &[], &ColumnSelection::all())
            .expect("open cursor")
            .next_block_columnar(&obj)
            .expect_err("columnar exit rejects the corrupt block");
        assert!(matches!(err, LogSegError::Corrupted(_)), "{err:?}");

        // Same object, uncorrupted: both exits succeed, so the assertions above
        // are about the flipped byte and not about the fixture.
        let reader = RlogReader::new(&good, &cfg).expect("open");
        assert!(
            reader
                .scan_blocks(&pred, &[], &ColumnSelection::all())
                .expect("open cursor")
                .next_block(&good)
                .expect("row exit")
                .is_some()
        );
        assert!(
            reader
                .scan_blocks(&pred, &[], &ColumnSelection::all())
                .expect("open cursor")
                .next_block_columnar(&good)
                .expect("columnar exit")
                .is_some()
        );
    }

    /// `ColumnarBlockView::decoded_bytes` reports the block's real resident
    /// footprint: it counts every string cell's own allocation, not just the
    /// column spines, and it tracks what the column selection actually decoded.
    ///
    /// The bodies are 4 KiB each and all distinct, so the body column is a plain
    /// page and its per-cell term (8 x 4096 = 32768 bytes) dwarfs the spines a
    /// `record_count`-based estimate would see. Distinct is deliberate: an
    /// identical-body column would dictionary-encode to one 4 KiB entry plus
    /// eight narrow ids (ADR-0099 decision 4), which is the case
    /// `dict_decoded_bytes_reports_dictionary_footprint` pins. A figure that
    /// counted spines only would land under the cell total and fail the first
    /// assertion; a figure that ignored the column filter would fail the last
    /// two.
    #[test]
    fn decoded_bytes_counts_cells_and_follows_the_column_selection() {
        const ROWS: i64 = 8;
        const BODY: usize = 4096;
        let cfg = RlogConfig {
            block_target_records: 64,
            ..RlogConfig::default()
        };
        // Distinct bodies (a per-row suffix) keep the column a plain page, so the
        // per-cell accounting under test is exercised rather than dictionary
        // deduplication.
        let recs: Vec<LogRecord> = (0..ROWS)
            .map(|i| {
                let body = format!("{}{i:08}", "b".repeat(BODY - 8));
                rec_attrs(0, i, &body, Vec::new())
            })
            .collect();
        let obj = build(cfg, recs);
        let pred = Predicate::And(Vec::new());
        let reader = RlogReader::new(&obj, &cfg).expect("open");

        let bytes_with = |sel: &ColumnSelection| -> usize {
            let mut cursor = reader.scan_blocks(&pred, &[], sel).expect("open cursor");
            let view = cursor
                .next_block_columnar(&obj)
                .expect("columnar exit")
                .expect("one block");
            assert_eq!(view.surviving_count(), ROWS as usize);
            view.decoded_bytes()
        };

        let with_body = bytes_with(&ColumnSelection::fixed_only().with_body());
        let cells = ROWS as usize * BODY;
        assert!(
            with_body > cells,
            "the body column's cells alone are {cells} bytes; got {with_body}"
        );

        let fixed_only = bytes_with(&ColumnSelection::fixed_only());
        assert!(
            fixed_only < cells,
            "a decode that skipped the body column must not carry its \
             {cells} bytes of cells; got {fixed_only}"
        );
        assert!(
            with_body - fixed_only >= cells,
            "adding the body column must add at least its cells \
             ({cells}); with_body={with_body}, fixed_only={fixed_only}"
        );
    }

    fn drain_ts(scan: &mut BlockScan, object: &[u8]) -> Vec<i64> {
        let mut ts = Vec::new();
        while let Some(rows) = scan.next_block(object).expect("block") {
            ts.extend(rows.iter().map(|r| r.ts_ns));
        }
        ts
    }

    /// ADR-2414 decision A1: a reader built from decoded directories does not
    /// seed its scans with the directories' decode, because whoever ran
    /// [`RlogReader::decode_directories`] charges
    /// [`SegmentDirectories::open_decompressed_bytes`] once; a reader that
    /// decodes for itself still seeds it.
    ///
    /// Fails if `from_decoded` copies the open-time total into the reader (the
    /// two scans would then report the same figure, one decode charged once per
    /// reader), and if `from_source` stops seeding it (the difference would be
    /// zero).
    #[test]
    fn a_decoded_reader_does_not_recharge_the_directory_decode() {
        let (_, object) = dict_fixture::two_group_object();
        let cfg = RlogConfig::default();
        let all = Predicate::TsRange {
            min_ns: i64::MIN,
            max_ns: i64::MAX,
        };
        let total = |reader: &RlogReader<'_>| {
            let mut scan = reader
                .scan_blocks(&all, &[], &ColumnSelection::all())
                .expect("scan");
            drain_ts(&mut scan, &object);
            scan.stats().decompressed_bytes
        };

        let dirs = RlogReader::decode_directories(&object[..], &cfg).expect("directories");
        assert!(dirs.open_decompressed_bytes() > 0, "the sections are zstd");
        let own = RlogReader::new(&object, &cfg).expect("open");
        assert_eq!(
            own.directories().open_decompressed_bytes(),
            dirs.open_decompressed_bytes(),
            "one decode, one figure, however the directories are obtained"
        );
        let shared = RlogReader::from_decoded(&object[..], &dirs);
        let pages = total(&shared);
        assert!(pages > 0, "the blocks' zstd pages are charged");
        assert_eq!(
            total(&own),
            pages + dirs.open_decompressed_bytes(),
            "the self-decoding reader's scan adds exactly the directory decode"
        );
        assert_eq!(
            total(&shared),
            pages,
            "and a second decoded reader adds none"
        );
    }

    /// ADR-2773 decision 5: a reader given the SKIP_IDX, PAGE_DIR and
    /// FIELD_DIR its caller already decoded seeds its scans with the sections
    /// it decoded itself and no others, and scans the same rows as a reader
    /// that decoded everything.
    #[test]
    fn a_reader_reusing_fetched_directories_charges_only_its_own_decodes() {
        let (_, object) = dict_fixture::two_group_object();
        let cfg = RlogConfig::default();
        let all = Predicate::TsRange {
            min_ns: i64::MIN,
            max_ns: i64::MAX,
        };
        let scanned = |reader: &RlogReader<'_>| {
            let mut scan = reader
                .scan_blocks(&all, &[], &ColumnSelection::all())
                .expect("scan");
            let ts = drain_ts(&mut scan, &object);
            (ts, scan.stats().decompressed_bytes)
        };
        let footer = open_source(&object[..]).expect("footer");
        let decompressed = |id| {
            let desc = *section(&footer, id).expect("section");
            let raw = read_section_from(&object[..], &desc, &cfg).expect("read");
            section_decompressed_len(&desc, &raw)
        };
        let stream = decompressed(kind::STREAM_DIR);
        let field = decompressed(kind::FIELD_DIR);

        let dirs = RlogReader::decode_directories(&object[..], &cfg).expect("directories");
        assert!(
            dirs.open_decompressed_bytes() > stream + field,
            "SKIP_IDX or PAGE_DIR is zstd, so reusing them changes the figure"
        );
        let own = RlogReader::new(&object, &cfg).expect("open");
        let (own_ts, own_total) = scanned(&own);
        let pages = own_total - dirs.open_decompressed_bytes();

        let reusing = |field_dir: Option<Arc<FieldDir>>| {
            RlogReader::from_source_reusing(
                &object[..],
                &cfg,
                Arc::clone(&dirs.skip),
                Arc::clone(&dirs.page_dir),
                field_dir,
            )
            .expect("open reusing")
        };
        let all_passed = reusing(Some(Arc::clone(&dirs.field_dir)));
        assert_eq!(all_passed.directories().open_decompressed_bytes(), stream);
        assert_eq!(scanned(&all_passed), (own_ts.clone(), pages + stream));
        let field_decoded = reusing(None);
        assert_eq!(
            field_decoded.directories().open_decompressed_bytes(),
            stream + field
        );
        assert_eq!(scanned(&field_decoded), (own_ts, pages + stream + field));
    }

    /// `scan_blocks_raw_subset` names whole-object block indices, and the drain
    /// follows the scan's own block order.
    ///
    /// Fails against the ordinal reading of `wanted` (`scan_blocks_subset`
    /// positions): with blocks 0 and 1 pruned, positions 0 and 1 are blocks 2
    /// and 3 and position 6 does not exist.
    #[test]
    fn a_raw_subset_names_whole_object_block_indices() {
        let (records, object) = dict_fixture::two_group_object();
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(&object, &cfg).expect("open");
        // Four records per block, so ts >= 1008 prunes blocks 0 and 1.
        let from_block_two = Predicate::TsRange {
            min_ns: 1_008,
            max_ns: i64::MAX,
        };
        let block_ts =
            |b: usize| -> Vec<i64> { records[4 * b..4 * b + 4].iter().map(|r| r.ts_ns).collect() };

        let expected_survivors = [2, 3, 4, 5, 6, 7];
        let mut scan = reader
            .scan_blocks_raw_subset(
                &from_block_two,
                &[],
                &ColumnSelection::all(),
                &[6, 5],
                &expected_survivors,
            )
            .expect("raw subset");
        assert_eq!(scan.survivor_block_indices(), vec![5, 6]);
        let mut want = block_ts(5);
        want.extend(block_ts(6));
        assert_eq!(drain_ts(&mut scan, &object), want);

        let mut none = reader
            .scan_blocks_raw_subset(
                &from_block_two,
                &[],
                &ColumnSelection::all(),
                &[],
                &expected_survivors,
            )
            .expect("an empty share");
        assert_eq!(none.remaining_blocks(), 0);
        assert!(drain_ts(&mut none, &object).is_empty());
    }

    /// A survivor-list mismatch (the open's own pruning disagrees with the
    /// caller's `expected_survivors`) refuses with a typed error instead of
    /// silently keeping whatever intersection of `wanted` still exists.
    ///
    /// Fails against a wrong implementation that only compares survivor
    /// *counts*: `[2, 3, 4, 5, 6, 7]` (6 real survivors) vs the wrong
    /// `[0, 1, 2, 3, 4, 5]` below (also 6 entries, same length, different
    /// blocks) would pass a length check but must still be refused here.
    /// Also fails against a wrong implementation that ignores
    /// `expected_survivors` entirely and just applies `wanted`: that version
    /// returns `Ok` with the two requested blocks instead of `Err`. A share
    /// naming a block the survivor lists do not hold (here block 0, which the
    /// window prunes) is refused too, where a plain `retain` returns it as
    /// absent.
    #[test]
    fn a_raw_subset_refuses_on_survivor_mismatch() {
        let (_records, object) = dict_fixture::two_group_object();
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(&object, &cfg).expect("open");
        let from_block_two = Predicate::TsRange {
            min_ns: 1_008,
            max_ns: i64::MAX,
        };
        let wrong_expected = [0, 1, 2, 3, 4, 5];
        let result = reader.scan_blocks_raw_subset(
            &from_block_two,
            &[],
            &ColumnSelection::all(),
            &[2, 3],
            &wrong_expected,
        );
        match result {
            Err(LogSegError::Corrupted(_)) => {}
            Err(other) => panic!("expected a typed Corrupted error, got {other:?}"),
            Ok(_) => panic!("mismatched survivor list must refuse, not silently subset"),
        }

        let stray = reader.scan_blocks_raw_subset(
            &from_block_two,
            &[],
            &ColumnSelection::all(),
            &[0, 5],
            &[2, 3, 4, 5, 6, 7],
        );
        match stray {
            Err(LogSegError::Corrupted(msg)) => assert!(msg.contains("block 0"), "{msg}"),
            Err(other) => panic!("expected a typed Corrupted error, got {other:?}"),
            Ok(_) => panic!("a pruned block in the share must refuse, not drop"),
        }
    }

    /// Readers built from one decoded [`SegmentDirectories`] share its STREAM_DIR,
    /// FIELD_DIR and SKIP_IDX by reference rather than copying them, and report
    /// the decoded length of all four sections.
    ///
    /// Fails against a `from_decoded` that clones the three sections (each
    /// reader's `directories()` then points at a different allocation), and
    /// against one that drops `decoded_bytes` when it rebuilds the directories
    /// (the later copies report zero).
    #[test]
    fn readers_share_the_decoded_directories_and_report_their_decoded_length() {
        let (_records, object) = dict_fixture::two_group_object();
        let cfg = RlogConfig::default();
        let dirs = RlogReader::decode_directories(&object[..], &cfg).expect("directories");
        let first = RlogReader::from_decoded(&object[..], &dirs).directories();
        let second = RlogReader::from_decoded(&object[..], &first).directories();
        for later in [&first, &second] {
            assert!(std::ptr::eq(dirs.stream_dir(), later.stream_dir()));
            assert!(std::ptr::eq(dirs.field_dir(), later.field_dir()));
            assert!(std::ptr::eq(dirs.skip_index(), later.skip_index()));
            assert!(Arc::ptr_eq(dirs.page_dir(), later.page_dir()));
            assert_eq!(later.decoded_bytes(), dirs.decoded_bytes());
        }
        let footer = crate::footer::open(&object).expect("footer");
        let want: u64 = [
            kind::STREAM_DIR,
            kind::FIELD_DIR,
            kind::SKIP_IDX,
            kind::PAGE_DIR,
        ]
        .iter()
        .map(|k| footer.section(*k).expect("section").uncomp_len)
        .sum();
        assert_eq!(dirs.decoded_bytes(), want);
    }

    /// ADR-2677 decision 6: the cursor reports each surviving block's stored
    /// `ts` bounds before decoding it, and a skipped block is neither decoded
    /// nor counted in `blocks_scanned`, while the blocks after it still decode
    /// their own rows. Two streams make the block minima non-monotone.
    #[test]
    fn block_ts_bounds_and_skip_leave_later_blocks_intact() {
        let cfg = RlogConfig {
            block_target_records: 4,
            ..RlogConfig::default()
        };
        // Each stream holds a low block and a high block, so in either stream
        // order the second block (the first stream's high one) is above the
        // third (the second stream's low one).
        let mut recs = Vec::new();
        for (stream, base) in [(1u8, 0i64), (2, 10)] {
            for i in 0..4 {
                recs.push(rec(stream, base + i, &format!("s{stream}-lo{i}")));
                recs.push(rec(stream, base + 100 + i, &format!("s{stream}-hi{i}")));
            }
        }
        let obj = build(cfg, recs);
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let mut cursor = reader
            .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
            .expect("scan");

        let mut bounds = Vec::new();
        let mut bodies = Vec::new();
        while let Some(b) = cursor.next_block_ts_bounds() {
            bounds.push(b);
            if bounds.len() == 2 {
                assert!(cursor.skip_next_block());
                continue;
            }
            let rows = cursor.next_block(&obj).expect("next").expect("a block");
            bodies.extend(rows.into_iter().map(|r| r.body));
        }
        assert_eq!(bounds.len(), 4);
        assert!(
            bounds[1].0 >= 100 && bounds[2].0 < 100,
            "block minima are not monotone: {bounds:?}"
        );
        let mut sorted = bounds.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, vec![(0, 3), (10, 13), (100, 103), (110, 113)]);
        assert!(
            !cursor.skip_next_block(),
            "an exhausted cursor skips nothing"
        );
        assert_eq!(
            cursor.stats().blocks_scanned,
            3,
            "the skipped block is not scanned"
        );
        assert_eq!(bodies.len(), 12);
        let skipped_stream = if bounds[1].0 == 100 { 1 } else { 2 };
        assert!(
            bodies
                .iter()
                .all(|b| !b.starts_with(&format!("s{skipped_stream}-hi"))),
            "the skipped block's rows are not returned: {bodies:?}"
        );
        assert_eq!(
            bodies.iter().filter(|b| b.contains("-lo")).count(),
            8,
            "both low blocks, the one after the skip included, decode whole"
        );
    }

    /// Per-block content evaluation (ADR-2773 decision D2) against the
    /// row-by-row [`eval`] it replaced.
    mod block_predicate {
        use super::*;
        use proptest::prelude::*;

        const BODIES: [&str; 5] = ["alpha beta", "beta gamma", "gamma", "", "alpha delta"];
        const LO: [&str; 3] = ["x", "y", "x y"];
        const ZZ: [&str; 3] = ["p q", "q", "p"];
        const F: [f64; 3] = [0.0, -0.0, 1.5];

        /// One generated record: indexes into the pools above, `None` for an
        /// attribute the record does not carry.
        #[derive(Clone, Debug)]
        struct Row {
            stream: u8,
            ts: i64,
            body: usize,
            lo: Option<usize>,
            hi: bool,
            n: Option<i64>,
            flag: Option<bool>,
            blob: Option<u8>,
            f: Option<usize>,
            zz: Option<usize>,
        }

        fn row() -> impl Strategy<Value = Row> {
            (
                (0u8..6, 0i64..40, 0usize..BODIES.len()),
                (
                    proptest::option::of(0usize..LO.len()),
                    any::<bool>(),
                    proptest::option::of(-2i64..3),
                    proptest::option::of(any::<bool>()),
                ),
                (
                    proptest::option::of(0u8..3),
                    proptest::option::of(0usize..F.len()),
                    proptest::option::of(0usize..ZZ.len()),
                ),
            )
                .prop_map(|((stream, ts, body), (lo, hi, n, flag), (blob, f, zz))| {
                    Row {
                        stream,
                        ts,
                        body,
                        lo,
                        hi,
                        n,
                        flag,
                        blob,
                        f,
                        zz,
                    }
                })
        }

        fn blob(b: u8) -> Vec<u8> {
            [vec![], vec![1], vec![2, 3]][b as usize].clone()
        }

        /// The records, and the dynamic column cap that gives every attribute
        /// but `zz` (last in the writer's `(name, type)` order) a column, so
        /// `zz` always overflows into `attrs_raw`.
        fn corpus(rows: &[Row]) -> (Vec<LogRecord>, usize) {
            let mut pairs = std::collections::BTreeSet::new();
            let recs = rows
                .iter()
                .enumerate()
                .map(|(i, r)| {
                    let mut attrs = Vec::new();
                    if let Some(v) = r.lo {
                        attrs.push(attr("lo", AttrValue::Str(LO[v].into())));
                    }
                    if r.hi {
                        attrs.push(attr("hi", AttrValue::Str(format!("u{i}"))));
                    }
                    if let Some(v) = r.n {
                        attrs.push(attr("n", AttrValue::I64(v)));
                    }
                    if let Some(v) = r.flag {
                        attrs.push(attr("flag", AttrValue::Bool(v)));
                    }
                    if let Some(v) = r.blob {
                        attrs.push(attr("blob", AttrValue::Bytes(blob(v))));
                    }
                    if let Some(v) = r.f {
                        attrs.push(attr("f", AttrValue::F64(F[v])));
                    }
                    for (k, _) in &attrs {
                        pairs.insert(k.clone());
                    }
                    if let Some(v) = r.zz {
                        attrs.push(attr("zz", AttrValue::Str(ZZ[v].into())));
                    }
                    rec_attrs(r.stream, r.ts, BODIES[r.body], attrs)
                })
                .collect();
            (recs, pairs.len())
        }

        /// The attribute equality arms: every column type, a dictionary and a
        /// plain string column, values present and absent, and arms whose
        /// value type has no column (`n` as a string, `zz` as an integer) or
        /// whose field overflows (`zz`), which take the per-row path.
        fn attr_equals() -> Vec<(&'static str, AttrValue)> {
            vec![
                ("lo", AttrValue::Str("x".into())),
                ("lo", AttrValue::Str("x y".into())),
                ("lo", AttrValue::Str("nope".into())),
                ("hi", AttrValue::Str("u3".into())),
                ("hi", AttrValue::Str("u0".into())),
                ("n", AttrValue::I64(0)),
                ("n", AttrValue::I64(2)),
                ("n", AttrValue::Str("1".into())),
                ("flag", AttrValue::Bool(true)),
                ("flag", AttrValue::Bool(false)),
                ("blob", AttrValue::Bytes(vec![2, 3])),
                ("blob", AttrValue::Bytes(vec![])),
                ("f", AttrValue::F64(0.0)),
                ("f", AttrValue::F64(-0.0)),
                ("zz", AttrValue::Str("q".into())),
                ("zz", AttrValue::Str("p q".into())),
                ("zz", AttrValue::I64(1)),
                ("missing", AttrValue::Str("x".into())),
            ]
        }

        fn ts_arm() -> impl Strategy<Value = Predicate> {
            (-2i64..42, 0i64..24).prop_map(|(min_ns, len)| Predicate::TsRange {
                min_ns,
                max_ns: min_ns + len,
            })
        }

        fn stream_arm() -> impl Strategy<Value = Predicate> {
            proptest::collection::vec(0u8..8, 1..6)
                .prop_map(|s| Predicate::StreamIn(s.into_iter().map(sid).collect()))
        }

        /// A window over every `ts` a hand-built block draws (`0..30`), so
        /// the block's bounds always fall inside it.
        fn covering_ts_arm() -> impl Strategy<Value = Predicate> {
            (-2i64..1, 31i64..34).prop_map(|(min_ns, len)| Predicate::TsRange {
                min_ns,
                max_ns: min_ns + len,
            })
        }

        /// Every stream the corpus can hold, so a hand-built block whose refs
        /// all resolve has bounds the set covers.
        fn covering_stream_arm() -> impl Strategy<Value = Predicate> {
            Just(Predicate::StreamIn((0u8..8).map(sid).collect()))
        }

        fn arm() -> impl Strategy<Value = Predicate> {
            let words = ["alpha", "beta", "gamma delta", "x", "u1", "p", "q", "1"];
            prop_oneof![
                3 => ts_arm(),
                3 => stream_arm(),
                1 => (0usize..BODIES.len()).prop_map(|b| Predicate::Equals {
                    field: FieldSel::Body,
                    value: AttrValue::Str(BODIES[b].into()),
                }),
                1 => Just(Predicate::Equals {
                    field: FieldSel::Body,
                    value: AttrValue::I64(1),
                }),
                1 => prop_oneof![Just("INFO"), Just("WARN")].prop_map(|s| Predicate::Equals {
                    field: FieldSel::SeverityText,
                    value: AttrValue::Str(s.into()),
                }),
                1 => (0usize..words.len()).prop_map(move |w| Predicate::HasWord {
                    field: FieldSel::Body,
                    word: words[w].into(),
                }),
                3 => (0usize..attr_equals().len()).prop_map(|i| {
                    let (name, value) = attr_equals().swap_remove(i);
                    Predicate::Equals {
                        field: FieldSel::Attr(name.into()),
                        value,
                    }
                }),
                2 => (0usize..4, 0usize..words.len()).prop_map(move |(f, w)| {
                    Predicate::HasWord {
                        field: FieldSel::Attr(["lo", "hi", "zz", "n"][f].into()),
                        word: words[w].into(),
                    }
                }),
                1 => Just(Predicate::NumRange {
                    field: FieldSel::Attr("n".into()),
                    ty: FieldType::I64,
                    min: Some(1),
                    max: Some(1),
                }),
            ]
        }

        /// What [`eval`] gives row by row over the whole predicate: the
        /// matching rows ascending, or an error if any row errors.
        fn oracle(
            sd: &StreamDir,
            fd: &FieldDir,
            pred: &Predicate,
            block: &DecodedBlock,
        ) -> Result<Vec<usize>, LogSegError> {
            let mut out = Vec::new();
            for row in 0..block.record_count() {
                if eval(sd, fd, pred, block, row)? {
                    out.push(row);
                }
            }
            Ok(out)
        }

        fn kernel(
            sd: &StreamDir,
            fd: &FieldDir,
            pred: &Predicate,
            loc: &BlockLoc,
            block: &DecodedBlock,
        ) -> Result<Vec<usize>, LogSegError> {
            let mut flat = Vec::new();
            flatten(pred, &mut flat);
            let arms = compile_arms(sd, fd, &flat);
            let mut out = Vec::new();
            block_survivors(
                sd,
                fd,
                &arms,
                loc,
                block,
                &mut DictArmMemo::default(),
                &mut ScanStats::default(),
                &mut out,
            )?;
            Ok(out)
        }

        /// An integer column cell: absent, or a value.
        fn cell(range: std::ops::Range<i64>) -> impl Strategy<Value = Option<i64>> {
            proptest::option::weighted(0.9, range)
        }

        /// A block's honest skip-index bounds over its present cells. A
        /// negative ref has no `u32` bound, so a block holding one reads as
        /// bounds no ref satisfies.
        fn loc_for(ts: &[Option<i64>], refs: &[Option<i64>]) -> BlockLoc {
            let ts: Vec<i64> = ts.iter().flatten().copied().collect();
            let present: Vec<i64> = refs.iter().flatten().copied().collect();
            let (min_stream_ref, max_stream_ref) = match (
                present.iter().min().map(|&v| u32::try_from(v)),
                present.iter().max().map(|&v| u32::try_from(v)),
            ) {
                (Some(Ok(lo)), Some(Ok(hi))) => (lo, hi),
                _ => (1, 0),
            };
            BlockLoc {
                record_count: refs.len(),
                crc32c: 0,
                block_index: 0,
                min_ts: ts.iter().min().copied().unwrap_or(0),
                max_ts: ts.iter().max().copied().unwrap_or(0),
                min_stream_ref,
                max_stream_ref,
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// The block kernels keep exactly the rows the old per-row
            /// [`eval`] kept, over writer-built objects (dictionary and plain
            /// string pages, NULL attribute cells, an overflowing attribute in
            /// `attrs_raw`) and over hand-built blocks with absent and
            /// out-of-range `ts`/`stream_ref` cells.
            #[test]
            fn block_predicate_kernel_matches_row_by_row_eval(
                rows in proptest::collection::vec(row(), 1..60),
                block_target_records in 2usize..12,
                group_target_blocks in 1usize..4,
                arms in proptest::collection::vec(arm(), 1..=4),
                cells in (1usize..140).prop_flat_map(|n| (
                    proptest::collection::vec(cell(0..30), n),
                    proptest::collection::vec(cell(-1..8), n),
                    proptest::collection::vec(cell(-1..3), n),
                )),
                synthetic_arms in proptest::collection::vec(
                    prop_oneof![
                        ts_arm(),
                        stream_arm(),
                        (-1i64..3).prop_map(|v| Predicate::Equals {
                            field: FieldSel::Attr("n".into()),
                            value: AttrValue::I64(v),
                        }),
                    ],
                    1..=4,
                ),
                // Drawn after the parameters above so the committed seeds
                // still replay the cases they recorded.
                narrow in any::<bool>(),
                covering_arms in proptest::collection::vec(
                    prop_oneof![covering_ts_arm(), covering_stream_arm()],
                    0..=2,
                ),
                // An `AnyHasWord` arm on the body, a dictionary or plain
                // string attribute, or an overflowing one.
                any_word in proptest::option::of((
                    0usize..4,
                    proptest::collection::vec(
                        proptest::sample::select(
                            &["alpha", "beta", "gamma delta", "x", "u1", "p", "q", "1", ""][..],
                        ),
                        0..4,
                    ),
                )),
            ) {
                let (recs, columns) = corpus(&rows);
                let cfg = RlogConfig {
                    block_target_records,
                    group_target_blocks,
                    max_dynamic_columns: columns,
                    ..RlogConfig::default()
                };
                let obj = build(cfg, recs);
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let (sd, fd) = (&*reader.stream_dir, &*reader.field_dir);
                let mut arms = arms;
                if let Some((f, words)) = any_word {
                    let field = match f {
                        0 => FieldSel::Body,
                        f => FieldSel::Attr(["lo", "hi", "zz"][f - 1].into()),
                    };
                    arms.push(Predicate::AnyHasWord {
                        field,
                        words: words.into_iter().map(str::to_string).collect(),
                    });
                }
                let pred = Predicate::And(arms);

                // Every block, decoded whole: the kernel sees windows and
                // stream sets that cover, cut, and miss it, which pruning
                // would otherwise keep it from seeing.
                let mut all = reader
                    .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                    .expect("scan");
                while all.next_block_columnar(&obj).expect("decode").is_some() {
                    let loc = all.blocks[all.next - 1];
                    let block = all.current.as_ref().expect("decoded");
                    let want = oracle(sd, fd, &pred, block).expect("oracle");
                    let got = kernel(sd, fd, &pred, &loc, block).expect("kernel");
                    prop_assert_eq!(got, want, "block {}", loc.block_index);
                }

                // The scan itself, pruning included.
                let mut scan = reader
                    .scan_blocks(&pred, &[], &ColumnSelection::all())
                    .expect("scan");
                while scan.next_block_columnar(&obj).expect("decode").is_some() {
                    let block = scan.current.as_ref().expect("decoded");
                    let want = oracle(sd, fd, &pred, block).expect("oracle");
                    prop_assert_eq!(&scan.surviving, &want);
                }

                // Hand-built blocks with absent cells, a negative ref, and
                // refs past the directory, or (`narrow`) refs only within the
                // first three streams; covering arms put such a block's bounds
                // wholly inside a window or stream set while a cell is absent.
                // Only the outcome is compared on an error: the kernels visit
                // arm by arm, so which row's error surfaces first may differ.
                let (ts, mut refs, n) = cells;
                if narrow {
                    for r in refs.iter_mut().flatten() {
                        *r = r.rem_euclid(3);
                    }
                }
                let synthetic_arms: Vec<Predicate> =
                    synthetic_arms.into_iter().chain(covering_arms).collect();
                let mut cols = vec![
                    (COL_TS, I64Column::from_options(&ts)),
                    (COL_STREAM_REF, I64Column::from_options(&refs)),
                ];
                if let Some(e) = fd.column("n", FieldType::I64) {
                    cols.push((e.column_id, I64Column::from_options(&n)));
                }
                let loc = loc_for(&ts, &refs);
                let block = DecodedBlock::with_i64_columns(refs.len(), cols);
                let pred = Predicate::And(synthetic_arms);
                let want = oracle(sd, fd, &pred, &block);
                let got = kernel(sd, fd, &pred, &loc, &block);
                match (&got, &want) {
                    (Ok(g), Ok(w)) => prop_assert_eq!(g, w),
                    (Err(_), Err(_)) => {}
                    _ => prop_assert!(false, "kernel {got:?}, row-by-row {want:?}"),
                }
            }
        }

        /// The generator's corpus reaches the page shapes the property claims
        /// to cover: `lo` stored on dictionary pages, the per-row-unique `hi`
        /// on plain pages, and `zz` in `attrs_raw`.
        #[test]
        fn kernel_corpus_reaches_dict_plain_and_overflow_pages() {
            let rows: Vec<Row> = (0..24)
                .map(|i| Row {
                    stream: (i % 3) as u8,
                    ts: i,
                    body: i as usize % BODIES.len(),
                    lo: Some(i as usize % 2),
                    hi: true,
                    n: (i % 4 != 0).then_some(i % 3),
                    flag: Some(i % 2 == 0),
                    blob: Some((i % 3) as u8),
                    f: Some(i as usize % F.len()),
                    zz: Some(i as usize % ZZ.len()),
                })
                .collect();
            let (recs, columns) = corpus(&rows);
            let cfg = RlogConfig {
                block_target_records: 8,
                max_dynamic_columns: columns,
                ..RlogConfig::default()
            };
            let obj = build(cfg, recs);
            let reader = RlogReader::new(&obj, &cfg).expect("open object");
            let fd = &*reader.field_dir;
            let lo = fd
                .column("lo", FieldType::Str)
                .expect("lo column")
                .column_id;
            let hi = fd
                .column("hi", FieldType::Str)
                .expect("hi column")
                .column_id;
            assert!(fd.column("zz", FieldType::Str).is_none(), "zz overflows");
            let mut scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .expect("scan");
            let mut blocks = 0;
            while scan.next_block_columnar(&obj).expect("decode").is_some() {
                let block = scan.current.as_ref().expect("decoded");
                assert!(matches!(block.str_column(lo), Some(StrColumn::Dict(_))));
                assert!(matches!(block.str_column(hi), Some(StrColumn::Plain(_))));
                assert!(block.str_column(COL_ATTRS_RAW).is_some());
                blocks += 1;
            }
            assert_eq!(blocks, 3);
        }

        fn eval_calls() -> u64 {
            EVAL_CALLS.with(std::cell::Cell::get)
        }

        fn kernel_arms() -> u64 {
            KERNEL_ARMS.with(std::cell::Cell::get)
        }

        /// A block the window and the stream set both cover keeps every row
        /// without evaluating any; an overflow attribute arm on top of them
        /// costs exactly one [`eval`] per row and no kernel.
        #[test]
        fn block_wholly_inside_the_window_makes_no_per_row_eval() {
            let recs: Vec<LogRecord> = (0..24)
                .map(|i| {
                    rec_attrs(
                        1 + (i % 2) as u8,
                        100 + i,
                        "b",
                        vec![
                            attr("a", AttrValue::I64(i)),
                            attr("zz", AttrValue::Str(ZZ[(i % 3) as usize].into())),
                        ],
                    )
                })
                .collect();
            let cfg = RlogConfig {
                block_target_records: 6,
                max_dynamic_columns: 1,
                ..RlogConfig::default()
            };
            let obj = build(cfg, recs);
            let reader = RlogReader::new(&obj, &cfg).expect("open object");
            assert!(
                reader.field_dir.column("zz", FieldType::Str).is_none(),
                "zz overflows into attrs_raw"
            );
            let covering = vec![
                Predicate::TsRange {
                    min_ns: 100,
                    max_ns: 123,
                },
                Predicate::StreamIn(vec![sid(1), sid(2), sid(9)]),
            ];

            let (evals, kernels) = (eval_calls(), kernel_arms());
            let mut scan = reader
                .scan_blocks(
                    &Predicate::And(covering.clone()),
                    &[],
                    &ColumnSelection::all(),
                )
                .expect("scan");
            let mut rows = 0;
            while let Some(view) = scan.next_block_columnar(&obj).expect("decode") {
                rows += view.surviving_count();
            }
            let stats = scan.stats();
            assert_eq!(rows, 24, "every row survives");
            assert_eq!(stats.blocks_scanned, 4);
            assert_eq!(eval_calls() - evals, 0, "no per-row eval");
            assert_eq!(kernel_arms() - kernels, 0, "no block kernel");
            assert_eq!(
                stats.blocks_predicate_dropped, 4,
                "every block drops every arm"
            );
            assert_eq!(stats.rows_predicate_evaluated, 0);

            let mut with_overflow = covering;
            with_overflow.push(Predicate::Equals {
                field: FieldSel::Attr("zz".into()),
                value: AttrValue::Str("q".into()),
            });
            let (evals, kernels) = (eval_calls(), kernel_arms());
            let mut scan = reader
                .scan_blocks(&Predicate::And(with_overflow), &[], &ColumnSelection::all())
                .expect("scan");
            let mut rows = 0;
            while let Some(view) = scan.next_block_columnar(&obj).expect("decode") {
                rows += view.surviving_count();
            }
            let stats = scan.stats();
            assert_eq!(rows, 8, "the rows whose zz is \"q\"");
            assert_eq!(eval_calls() - evals, 24, "one eval per row the bounds kept");
            assert_eq!(kernel_arms() - kernels, 0, "the ts and stream arms dropped");
            assert_eq!(stats.blocks_predicate_dropped, 0);
            assert_eq!(stats.rows_predicate_evaluated, 24);

            // A window cutting the two blocks that hold ts 100..=102 runs the
            // ts kernel on both, and the overflow arm only on the three rows
            // it kept.
            let cut = vec![
                Predicate::TsRange {
                    min_ns: 100,
                    max_ns: 102,
                },
                Predicate::Equals {
                    field: FieldSel::Attr("zz".into()),
                    value: AttrValue::Str("q".into()),
                },
            ];
            let (evals, kernels) = (eval_calls(), kernel_arms());
            let mut scan = reader
                .scan_blocks(&Predicate::And(cut), &[], &ColumnSelection::all())
                .expect("scan");
            let mut rows = 0;
            while let Some(view) = scan.next_block_columnar(&obj).expect("decode") {
                rows += view.surviving_count();
            }
            let stats = scan.stats();
            assert_eq!(
                rows, 1,
                "ts 101, the one row in the window whose zz is \"q\""
            );
            assert_eq!(stats.blocks_scanned, 2);
            assert_eq!(kernel_arms() - kernels, 2, "one ts kernel per block");
            assert_eq!(eval_calls() - evals, 3, "one eval per row the ts arm kept");
            assert_eq!(stats.blocks_predicate_dropped, 0);
            assert_eq!(stats.rows_predicate_evaluated, 12);
        }

        /// An object with streams 0, 1 and 2, for its directories.
        fn three_stream_reader_object() -> Vec<u8> {
            let recs = (0..6)
                .map(|i| rec_attrs((i % 3) as u8, i, "b", Vec::new()))
                .collect();
            build(RlogConfig::default(), recs)
        }

        /// A hand-built block of three rows whose middle row has no cell in
        /// `absent` (`COL_TS` or `COL_STREAM_REF`), the other column complete.
        fn block_with_absent_cell(sd: &StreamDir, absent: u32) -> (BlockLoc, DecodedBlock) {
            let r0 = i64::from(sd.stream_ref(&sid(0)).expect("stream 0"));
            let r1 = i64::from(sd.stream_ref(&sid(1)).expect("stream 1"));
            let (ts, refs) = if absent == COL_TS {
                (
                    vec![Some(5), None, Some(7)],
                    vec![Some(r0), Some(r1), Some(r0)],
                )
            } else {
                (
                    vec![Some(5), Some(6), Some(7)],
                    vec![Some(r0), None, Some(r1)],
                )
            };
            let loc = loc_for(&ts, &refs);
            let block = DecodedBlock::with_i64_columns(
                3,
                vec![
                    (COL_TS, I64Column::from_options(&ts)),
                    (COL_STREAM_REF, I64Column::from_options(&refs)),
                ],
            );
            (loc, block)
        }

        /// A block whose `ts` bounds lie wholly inside the window still runs
        /// the `ts` arm when a row has no `ts` cell, and reports it corrupt,
        /// as the row-by-row evaluation does, rather than keeping every row.
        #[test]
        fn absent_ts_cell_in_a_covered_block_is_corrupted() {
            let obj = three_stream_reader_object();
            let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open object");
            let (sd, fd) = (&*reader.stream_dir, &*reader.field_dir);
            let (loc, block) = block_with_absent_cell(sd, COL_TS);
            let pred = Predicate::TsRange {
                min_ns: 0,
                max_ns: 10,
            };
            assert_eq!((loc.min_ts, loc.max_ts), (5, 7), "bounds inside the window");
            let want = oracle(sd, fd, &pred, &block);
            let got = kernel(sd, fd, &pred, &loc, &block);
            assert!(
                matches!(want, Err(LogSegError::Corrupted(_))),
                "row-by-row: {want:?}"
            );
            assert!(
                matches!(got, Err(LogSegError::Corrupted(_))),
                "kernel: {got:?}"
            );
        }

        /// A block whose `stream_ref` bounds the stream set covers still runs
        /// the stream arm when a row has no `stream_ref` cell, and reports it
        /// corrupt, as the row-by-row evaluation does.
        #[test]
        fn absent_stream_ref_cell_in_a_covered_block_is_corrupted() {
            let obj = three_stream_reader_object();
            let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open object");
            let (sd, fd) = (&*reader.stream_dir, &*reader.field_dir);
            let (loc, block) = block_with_absent_cell(sd, COL_STREAM_REF);
            let pred = Predicate::StreamIn(vec![sid(0), sid(1)]);
            let covered: Vec<u32> = [sid(0), sid(1)]
                .iter()
                .filter_map(|id| sd.stream_ref(id))
                .collect();
            assert!(
                (loc.min_stream_ref..=loc.max_stream_ref).all(|r| covered.contains(&r)),
                "bounds {}..={} inside the set {covered:?}",
                loc.min_stream_ref,
                loc.max_stream_ref
            );
            let want = oracle(sd, fd, &pred, &block);
            let got = kernel(sd, fd, &pred, &loc, &block);
            assert!(
                matches!(want, Err(LogSegError::Corrupted(_))),
                "row-by-row: {want:?}"
            );
            assert!(
                matches!(got, Err(LogSegError::Corrupted(_))),
                "kernel: {got:?}"
            );
        }

        fn dict_entry_visits() -> u64 {
            DICT_ENTRY_VISITS.with(std::cell::Cell::get)
        }

        fn dict_word_memos() -> u64 {
            DICT_WORD_MEMOS.with(std::cell::Cell::get)
        }

        /// The blocks of a row group share its dictionary, and a scan does a
        /// dictionary arm's per-entry work once per dictionary: an `Equals`
        /// compares each entry with its target once, and a `HasWord`
        /// allocates one memo, however many blocks read the dictionary.
        #[test]
        fn dictionary_arm_work_is_done_once_per_dictionary() {
            let recs: Vec<LogRecord> = (0..24)
                .map(|i| {
                    rec_attrs(
                        0,
                        i,
                        "b",
                        vec![attr("lo", AttrValue::Str(LO[(i % 3) as usize].into()))],
                    )
                })
                .collect();
            let cfg = RlogConfig {
                block_target_records: 6,
                ..RlogConfig::default()
            };
            let obj = build(cfg, recs);
            let reader = RlogReader::new(&obj, &cfg).expect("open object");
            let lo = reader
                .field_dir
                .column("lo", FieldType::Str)
                .expect("lo column")
                .column_id;

            let mut dicts: Vec<Arc<DictValues>> = Vec::new();
            let mut scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .expect("scan");
            while scan.next_block_columnar(&obj).expect("decode").is_some() {
                let block = scan.current.as_ref().expect("decoded");
                let Some(StrColumn::Dict(d)) = block.str_column(lo) else {
                    panic!("lo is on dictionary pages");
                };
                dicts.push(d.values().clone());
            }
            assert_eq!(dicts.len(), 4, "four blocks");
            assert!(
                dicts.iter().all(|d| Arc::ptr_eq(d, &dicts[0])),
                "one row group dictionary shared by every block"
            );
            let entries = dicts[0].len() as u64;
            assert_eq!(entries, 3);
            drop(dicts);

            let run = |pred: Predicate| {
                let mut scan = reader
                    .scan_blocks(&pred, &[], &ColumnSelection::all())
                    .expect("scan");
                let mut rows = 0;
                while let Some(view) = scan.next_block_columnar(&obj).expect("decode") {
                    rows += view.surviving_count();
                }
                assert_eq!(scan.stats().blocks_scanned, 4);
                assert_eq!(scan.stats().rows_predicate_evaluated, 24);
                rows
            };

            let visits = dict_entry_visits();
            let rows = run(Predicate::Equals {
                field: FieldSel::Attr("lo".into()),
                value: AttrValue::Str("x".into()),
            });
            assert_eq!(rows, 8, "the rows whose lo is \"x\"");
            assert_eq!(
                dict_entry_visits() - visits,
                entries,
                "each entry compared once for the scan's four blocks"
            );

            let memos = dict_word_memos();
            let rows = run(Predicate::HasWord {
                field: FieldSel::Attr("lo".into()),
                word: "x".into(),
            });
            assert_eq!(rows, 16, "the rows whose lo is \"x\" or \"x y\"");
            assert_eq!(dict_word_memos() - memos, 1, "one memo for the dictionary");
        }

        /// The `Contains` arm (ADR-2773, contains-arm amendment).
        mod contains {
            use super::*;
            use crate::encoding::Enc;
            use std::collections::HashMap;

            /// Values for the `s` attribute. [`build_raw`] stores each `~` as
            /// the byte 0xff, so the last three are invalid UTF-8 cells that
            /// still hold the bytes `ab`.
            const S: [&str; 12] = [
                "", "ab", "abzz", "zabz", "zzab", "ababa", "aaa", "ba", "zz", "a~b", "~ab", "ab~",
            ];
            const NEEDLES: [&str; 9] = ["", "a", "ab", "aba", "aa", "zz", "b", "xa", "q"];

            fn tilde_to_ff(b: &[u8]) -> Option<Vec<u8>> {
                b.contains(&b'~').then(|| {
                    b.iter()
                        .map(|&c| if c == b'~' { 0xff } else { c })
                        .collect()
                })
            }

            fn build_raw(cfg: RlogConfig, recs: Vec<LogRecord>) -> Vec<u8> {
                let mut w = RlogWriter::new(cfg, identity()).with_str_cell_rewrite(tilde_to_ff);
                for r in recs {
                    w.push(r).expect("push");
                }
                w.finish().expect("finish")
            }

            /// Stream `n`'s resource and scope: a resource `s` of `"xab"` (0)
            /// or `"zz"` (1), a non-string resource `s` (2), a scope `s` of
            /// `"ab"` (4), and no `s` at all (3 and 5).
            fn stream_blob(n: u8) -> Vec<u8> {
                let mut res = vec![attr("service.name", AttrValue::Str(format!("svc{n}")))];
                let mut scope = Vec::new();
                match n {
                    0 => res.push(attr("s", AttrValue::Str("xab".into()))),
                    1 => res.push(attr("s", AttrValue::Str("zz".into()))),
                    2 => res.push(attr("s", AttrValue::I64(1))),
                    4 => scope.push(attr("s", AttrValue::Str("ab".into()))),
                    _ => {}
                }
                crate::record::stream_attrs_bytes(&res, "scope", "1", &scope)
            }

            fn srec(stream: u8, ts: i64, attrs: Vec<(String, AttrValue)>) -> LogRecord {
                let mut r = rec_attrs(stream, ts, "b", attrs);
                r.stream_attrs = stream_blob(stream);
                r
            }

            fn s(v: &str) -> (String, AttrValue) {
                attr("s", AttrValue::Str(v.into()))
            }

            fn contains(key: &str, needle: &str, negated: bool) -> Predicate {
                Predicate::Contains {
                    key: key.into(),
                    needle: needle.into(),
                    negated,
                }
            }

            /// The encoding tags of every page of column `col`.
            fn encs(reader: &RlogReader, col: u32) -> Vec<Enc> {
                reader
                    .page_dir
                    .groups
                    .iter()
                    .flat_map(|g| g.chunks.iter())
                    .filter(|c| c.column_id == col)
                    .flat_map(|c| c.pages.iter().map(|p| p.enc))
                    .collect()
            }

            fn s_col(reader: &RlogReader) -> u32 {
                reader
                    .field_dir
                    .column("s", FieldType::Str)
                    .expect("s column")
                    .column_id
            }

            fn ts_of(block: &DecodedBlock, rows: &[usize]) -> Vec<i64> {
                rows.iter()
                    .map(|&r| block.i64_column(COL_TS).and_then(|c| c.get(r)).expect("ts"))
                    .collect()
            }

            /// The `ts` of every row the scan keeps under `pred`, after
            /// asserting they are the rows [`eval`] keeps one by one.
            fn kept_ts(obj: &[u8], cfg: &RlogConfig, pred: &Predicate) -> Vec<i64> {
                let reader = RlogReader::new(obj, cfg).expect("open object");
                let (sd, fd) = (&*reader.stream_dir, &*reader.field_dir);
                let mut want = Vec::new();
                let mut all = reader
                    .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                    .expect("scan");
                while all.next_block_columnar(obj).expect("decode").is_some() {
                    let block = all.current.as_ref().expect("decoded");
                    want.extend(ts_of(block, &oracle(sd, fd, pred, block).expect("oracle")));
                }
                let mut got = Vec::new();
                let mut scan = reader
                    .scan_blocks(pred, &[], &ColumnSelection::all())
                    .expect("scan");
                while scan.next_block_columnar(obj).expect("decode").is_some() {
                    let block = scan.current.as_ref().expect("decoded");
                    got.extend(ts_of(block, &scan.surviving));
                }
                got.sort_unstable();
                want.sort_unstable();
                assert_eq!(got, want, "kernel and row-by-row eval disagree");
                got
            }

            /// A value of `s` for a generated row: a string from [`S`], an
            /// integer (an occurrence of another type), or none.
            #[derive(Clone, Debug)]
            enum SVal {
                None,
                Str(usize),
                I64(i64),
            }

            #[derive(Clone, Debug)]
            struct CRow {
                stream: u8,
                ts: i64,
                s: SVal,
                unique: bool,
                zz: Option<usize>,
            }

            fn c_row() -> impl Strategy<Value = CRow> {
                (
                    0u8..6,
                    0i64..40,
                    prop_oneof![
                        4 => (0usize..S.len()).prop_map(SVal::Str),
                        1 => (-1i64..2).prop_map(SVal::I64),
                        1 => Just(SVal::None),
                    ],
                    any::<bool>(),
                    proptest::option::of(0usize..S.len()),
                )
                    .prop_map(|(stream, ts, s, unique, zz)| CRow {
                        stream,
                        ts,
                        s,
                        unique,
                        zz,
                    })
            }

            /// The rows the property's `wide` parameter can append, so a
            /// block can span every [`c_extras`] entry.
            const WIDE_ROWS: usize = 200;

            /// One entry per row of the property's corpus, drawn as its own
            /// parameter after the others so the committed seeds still
            /// generate the rows they were recorded with. See [`c_corpus`].
            fn c_extras() -> impl Strategy<Value = Vec<u8>> {
                proptest::collection::vec(0u8..3, 60 + WIDE_ROWS)
            }

            /// The records, and the dynamic column cap that gives `s` its
            /// columns and leaves `zz` (last in the writer's `(name, type)`
            /// order) and a `Bytes` `s` in `attrs_raw`. `mode` 0 keeps every `s` value in the
            /// small pool (dictionary pages), 1 makes every one unique (plain
            /// pages), 2 makes the rows whose `unique` is set unique. A unique
            /// value puts its row number before or after the pooled value, so
            /// needles still land at the start, middle and end. On row `i`
            /// with no `s` of its own, `extras[i]` 1 gives it an `s` of type
            /// `Bytes`, which sorts after every column counted here and so
            /// lands in `attrs_raw`, and 2 a `Bool`, which takes a column of
            /// its own; a row past the end of `extras` gets neither.
            fn c_corpus(rows: &[CRow], mode: u8, extras: &[u8]) -> (Vec<LogRecord>, usize) {
                let mut pairs = std::collections::BTreeSet::new();
                let recs = rows
                    .iter()
                    .enumerate()
                    .map(|(i, r)| {
                        let mut attrs = Vec::new();
                        match r.s {
                            SVal::None => match extras.get(i).copied().unwrap_or(0) {
                                1 => attrs.push(attr("s", AttrValue::Bytes(b"ab".to_vec()))),
                                2 => {
                                    attrs.push(attr("s", AttrValue::Bool(true)));
                                    pairs.insert("s:bool");
                                }
                                _ => {}
                            },
                            SVal::Str(v) => {
                                let unique = mode == 1 || (mode == 2 && r.unique);
                                let v = match (unique, i % 2) {
                                    (false, _) => S[v].to_string(),
                                    (true, 0) => format!("{}#{i}", S[v]),
                                    (true, _) => format!("{i}#{}", S[v]),
                                };
                                attrs.push(s(&v));
                                pairs.insert("s:str");
                            }
                            SVal::I64(v) => {
                                attrs.push(attr("s", AttrValue::I64(v)));
                                pairs.insert("s:i64");
                            }
                        }
                        if let Some(v) = r.zz {
                            attrs.push(attr("zz", AttrValue::Str(S[v].into())));
                        }
                        srec(r.stream, r.ts, attrs)
                    })
                    .collect();
                (recs, pairs.len())
            }

            fn c_arm() -> impl Strategy<Value = Predicate> {
                prop_oneof![
                    5 => (0usize..4, 0usize..NEEDLES.len(), any::<bool>()).prop_map(
                        |(k, n, negated)| contains(["s", "s", "zz", "missing"][k], NEEDLES[n], negated)
                    ),
                    1 => ts_arm(),
                    1 => (0usize..S.len()).prop_map(|i| Predicate::Equals {
                        field: FieldSel::Attr("s".into()),
                        value: AttrValue::Str(S[i].into()),
                    }),
                    1 => (-1i64..2).prop_map(|v| Predicate::Equals {
                        field: FieldSel::Attr("s".into()),
                        value: AttrValue::I64(v),
                    }),
                ]
            }

            /// The property's check on one case: per block, the kernel keeps
            /// exactly the rows [`eval`] keeps, and the scan's survivor-only
            /// build keeps every surviving row's `s` bytes and reads each as
            /// text exactly when it is UTF-8.
            fn check_contains_case(
                rows: &[CRow],
                extras: &[u8],
                mode: u8,
                cfg: RlogConfig,
                arms: Vec<Predicate>,
            ) -> Result<(), TestCaseError> {
                let (recs, columns) = c_corpus(rows, mode, extras);
                let cfg = RlogConfig {
                    max_dynamic_columns: columns,
                    ..cfg
                };
                let obj = build_raw(cfg, recs);
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let (sd, fd) = (&*reader.stream_dir, &*reader.field_dir);
                let col = fd.column("s", FieldType::Str).map(|e| e.column_id);
                let pred = Predicate::And(arms);

                let mut want = HashMap::new();
                let mut all = reader
                    .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                    .expect("scan");
                while all.next_block_columnar(&obj).expect("decode").is_some() {
                    let loc = all.blocks[all.next - 1];
                    let block = all.current.as_ref().expect("decoded");
                    let w = oracle(sd, fd, &pred, block).expect("oracle");
                    let got = kernel(sd, fd, &pred, &loc, block).expect("kernel");
                    prop_assert_eq!(&got, &w, "block {}", loc.block_index);
                    let cells: Vec<Option<Vec<u8>>> = (0..block.record_count())
                        .map(|r| col.and_then(|c| block.str_at(c, r)).map(<[u8]>::to_vec))
                        .collect();
                    want.insert(loc.block_index, (w, cells));
                }

                let mut scan = reader
                    .scan_blocks(&pred, &[], &ColumnSelection::all())
                    .expect("scan");
                while scan.next_block_columnar(&obj).expect("decode").is_some() {
                    let loc = scan.blocks[scan.next - 1];
                    let block = scan.current.as_ref().expect("decoded");
                    let (w, cells) = want.remove(&loc.block_index).expect("block decoded once");
                    prop_assert_eq!(&scan.surviving, &w, "block {}", loc.block_index);
                    for &r in &w {
                        let bytes = col.and_then(|c| block.str_at(c, r));
                        prop_assert_eq!(bytes, cells[r].as_deref(), "row {}", r);
                        if let Some(StrColumn::Dict(d)) = col.and_then(|c| block.str_column(c)) {
                            let text = d.key(r).and_then(|k| d.values().text(k as usize));
                            let utf8 = cells[r]
                                .as_deref()
                                .and_then(|b| std::str::from_utf8(b).ok());
                            prop_assert_eq!(text, utf8, "row {}", r);
                        }
                    }
                }
                for (block, (w, _)) in want {
                    prop_assert!(w.is_empty(), "block {block} pruned with survivors {w:?}");
                }
                Ok(())
            }

            proptest! {
                #![proptest_config(ProptestConfig::with_cases(256))]

                /// The contains kernel keeps exactly the rows [`eval`] keeps,
                /// over plain, per-block dictionary and row group dictionary
                /// pages holding invalid UTF-8 and empty values, absent cells,
                /// cells of another type, an overflowing key, and streams with
                /// and without a resource or scope value, alone and in
                /// conjunction with `TsRange` and `Equals`, on blocks of up to
                /// 11 rows and, through `wide`, of more than 64. The scan's
                /// survivor-only build keeps every surviving row's `s` bytes
                /// and reads each as text exactly when it is UTF-8.
                ///
                /// `extras` and `wide` come after the other parameters so the
                /// committed seeds draw the cases they were recorded with.
                #[test]
                fn contains_kernel_matches_row_by_row_eval(
                    rows in proptest::collection::vec(c_row(), 1..60),
                    mode in 0u8..3,
                    block_target_records in 2usize..12,
                    group_target_blocks in 1usize..4,
                    arms in proptest::collection::vec(c_arm(), 1..=4),
                    extras in c_extras(),
                    wide in proptest::option::weighted(
                        0.25,
                        (proptest::collection::vec(c_row(), 64..=WIDE_ROWS), 65usize..300),
                    ),
                ) {
                    let mut rows = rows;
                    let mut block_target_records = block_target_records;
                    if let Some((more, target)) = wide {
                        rows.extend(more);
                        block_target_records = target;
                    }
                    let cfg = RlogConfig {
                        block_target_records,
                        group_target_blocks,
                        ..RlogConfig::default()
                    };
                    check_contains_case(&rows, &extras, mode, cfg, arms)?;
                }
            }

            /// The rows of the two committed seeds' shrunk cases.
            fn seed_rows(rows: &[(u8, usize)]) -> Vec<CRow> {
                rows.iter()
                    .map(|&(stream, s)| CRow {
                        stream,
                        ts: 0,
                        s: SVal::Str(s),
                        unique: false,
                        zz: None,
                    })
                    .collect()
            }

            /// The shrunk case of seed `afca21c6` in
            /// `proptest-regressions/reader.txt`: an invalid UTF-8 cell
            /// holding the needle reads its stream's value, `"xab"` on stream
            /// 0 and `"zz"` on stream 1, and the valid empty cell rejects.
            #[test]
            fn contains_seed_invalid_cell_reads_stream_value() {
                let rows = seed_rows(&[(0, 9), (1, 9), (0, 0)]);
                let cfg = RlogConfig {
                    block_target_records: 3,
                    group_target_blocks: 1,
                    ..RlogConfig::default()
                };
                let pred = contains("s", "a", false);
                check_contains_case(&rows, &[], 0, cfg, vec![pred.clone()]).expect("case");
                let (recs, columns) = c_corpus(&rows, 0, &[]);
                let cfg = RlogConfig {
                    max_dynamic_columns: columns,
                    ..cfg
                };
                let obj = build_raw(cfg, recs);
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let block = first_block(&obj, &cfg);
                assert_eq!(block.record_count(), 3);
                let s_of = |r: usize| block.str_at(s_col(&reader), r).map(<[u8]>::to_vec);
                // Rows sort by stream: the two stream 0 rows, then stream 1's.
                let kept = arm_on_rows(&reader, &reader.stream_dir, &pred, &block, &[0, 1, 2])
                    .expect("kernel");
                assert_eq!(kept.len(), 1, "{kept:?}");
                assert_eq!(s_of(kept[0]), Some(b"a\xffb".to_vec()));
                let refs = block.i64_column(COL_STREAM_REF).expect("stream_ref");
                assert_eq!(refs.get(kept[0]), Some(0));
            }

            /// The shrunk case of seed `c30e35cb` in
            /// `proptest-regressions/reader.txt`: `NOT LIKE` on an invalid
            /// UTF-8 cell, on a stream whose `s` is not a string, reads NULL
            /// and drops the row.
            #[test]
            fn contains_seed_not_like_on_invalid_cell_and_non_string_stream() {
                let rows = seed_rows(&[(2, 9)]);
                let cfg = RlogConfig {
                    block_target_records: 2,
                    group_target_blocks: 1,
                    ..RlogConfig::default()
                };
                let pred = contains("s", "ab", true);
                check_contains_case(&rows, &[], 0, cfg, vec![pred.clone()]).expect("case");
                let (recs, columns) = c_corpus(&rows, 0, &[]);
                let cfg = RlogConfig {
                    max_dynamic_columns: columns,
                    ..cfg
                };
                assert_eq!(
                    kept_ts(&build_raw(cfg, recs), &cfg, &pred),
                    Vec::<i64>::new()
                );
            }

            /// The property's generator reaches every page shape it claims:
            /// `s` on plain, per-block dictionary and row group dictionary
            /// pages, invalid UTF-8 cells, and `zz` in `attrs_raw`.
            #[test]
            fn contains_corpus_reaches_plain_dict_and_group_dict_pages() {
                let rows: Vec<CRow> = (0..24)
                    .map(|i| CRow {
                        stream: (i % 6) as u8,
                        ts: i,
                        s: SVal::Str(i as usize % S.len()),
                        unique: false,
                        zz: Some(i as usize % 3),
                    })
                    .collect();
                let mut seen_invalid = false;
                for (mode, group_target_blocks, want) in
                    [(1, 1, Enc::Plain), (0, 1, Enc::Dict), (0, 3, Enc::DictPage)]
                {
                    let (mut recs, columns) = c_corpus(&rows, mode, &[]);
                    if mode == 0 {
                        // Repeat the pool so every block holds a dictionary.
                        recs.extend(c_corpus(&rows, mode, &[]).0);
                    }
                    let cfg = RlogConfig {
                        block_target_records: 11,
                        group_target_blocks,
                        max_dynamic_columns: columns,
                        ..RlogConfig::default()
                    };
                    let obj = build_raw(cfg, recs);
                    let reader = RlogReader::new(&obj, &cfg).expect("open object");
                    let col = s_col(&reader);
                    assert!(
                        reader.field_dir.column("zz", FieldType::Str).is_none(),
                        "zz overflows"
                    );
                    let tags = encs(&reader, col);
                    assert!(tags.contains(&want), "mode {mode}: {tags:?}");
                    if want == Enc::DictPage {
                        assert!(tags.contains(&Enc::DictIds), "{tags:?}");
                    }
                    let mut scan = reader
                        .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                        .expect("scan");
                    while scan.next_block_columnar(&obj).expect("decode").is_some() {
                        let block = scan.current.as_ref().expect("decoded");
                        for r in 0..block.record_count() {
                            if block
                                .str_at(col, r)
                                .is_some_and(|b| std::str::from_utf8(b).is_err())
                            {
                                seen_invalid = true;
                            }
                        }
                    }
                }
                assert!(seen_invalid, "the corpus stores invalid UTF-8 cells");
            }

            /// The property's generator reaches the arm's other readings of
            /// `s`: an `I64` and a `Bool` column beside the `Str` one, and
            /// `attrs_raw` cells holding `s` on rows with no `s` column cell.
            #[test]
            fn contains_corpus_reaches_other_type_columns_and_overflowing_key() {
                let rows: Vec<CRow> = (0..24)
                    .map(|i| CRow {
                        stream: [0, 1, 3, 4, 5][i as usize % 5],
                        ts: i,
                        s: match i % 4 {
                            0 | 1 => SVal::Str(i as usize % S.len()),
                            2 => SVal::I64(1),
                            _ => SVal::None,
                        },
                        unique: false,
                        zz: None,
                    })
                    .collect();
                let extras: Vec<u8> = (0..24).map(|i| [1, 2][(i / 4) % 2]).collect();
                let (recs, columns) = c_corpus(&rows, 0, &extras);
                let cfg = RlogConfig {
                    block_target_records: 8,
                    max_dynamic_columns: columns,
                    ..RlogConfig::default()
                };
                let obj = build_raw(cfg, recs);
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let fd = &reader.field_dir;
                for ty in [FieldType::Str, FieldType::I64, FieldType::Bool] {
                    assert!(fd.column("s", ty).is_some(), "{ty:?} column");
                }
                assert!(
                    fd.column("s", FieldType::Bytes).is_none(),
                    "Bytes overflows"
                );
                let mut overflowing = 0;
                let mut scan = reader
                    .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                    .expect("scan");
                while scan.next_block_columnar(&obj).expect("decode").is_some() {
                    let block = scan.current.as_ref().expect("decoded");
                    for r in 0..block.record_count() {
                        if overflow_attr(block, r, "s").expect("attrs_raw").is_some() {
                            overflowing += 1;
                        }
                    }
                }
                assert_eq!(overflowing, 3, "rows 3, 11 and 19");
            }

            /// The records `recs(unique)` builds, as one block on a per-block
            /// dictionary page and then as blocks of plain pages, each object
            /// with its configuration.
            fn dict_and_plain(
                recs: impl Fn(bool) -> Vec<LogRecord>,
            ) -> Vec<(Vec<u8>, RlogConfig, Enc)> {
                [(false, 64, Enc::Dict), (true, 4, Enc::Plain)]
                    .into_iter()
                    .map(|(unique, block_target_records, want)| {
                        let cfg = RlogConfig {
                            block_target_records,
                            group_target_blocks: 1,
                            ..RlogConfig::default()
                        };
                        let obj = build_raw(cfg, recs(unique));
                        let reader = RlogReader::new(&obj, &cfg).expect("open object");
                        let tags = encs(&reader, s_col(&reader));
                        assert!(tags.contains(&want), "{want:?}: {tags:?}");
                        (obj, cfg, want)
                    })
                    .collect()
            }

            /// A value, made unique per row when `unique` so it lands on a
            /// plain page; the suffix keeps the value's validity.
            fn val(v: &str, unique: bool, i: i64) -> String {
                if unique {
                    format!("{v}{i}")
                } else {
                    v.to_string()
                }
            }

            /// A byte match inside an invalid UTF-8 cell is not a hit: the
            /// cell reads as NULL and, on a stream with no `s`, the row drops.
            #[test]
            fn invalid_utf8_cell_holding_the_needle_is_not_a_hit() {
                let objects = dict_and_plain(|unique| {
                    (0..8)
                        .map(|i| {
                            let v = if i % 2 == 0 { "ab" } else { "~ab" };
                            srec(3, i, vec![s(&val(v, unique, i))])
                        })
                        .collect()
                });
                for (obj, cfg, enc) in objects {
                    let kept = kept_ts(&obj, &cfg, &contains("s", "ab", false));
                    assert_eq!(kept, vec![0, 2, 4, 6], "{enc:?}");
                    // NOT LIKE drops the NULL too.
                    let kept = kept_ts(&obj, &cfg, &contains("s", "zz", true));
                    assert_eq!(kept, vec![0, 2, 4, 6], "{enc:?}");
                }
            }

            /// `NOT LIKE` on a NULL drops the row: an absent cell on a stream
            /// with no `s`, or with a non-string `s`.
            #[test]
            fn not_like_drops_absent_cells() {
                let objects = dict_and_plain(|unique| {
                    (0..8)
                        .map(|i| {
                            let stream = if i < 4 { 3 } else { 2 };
                            let attrs = if i % 2 == 0 {
                                vec![s(&val("zz", unique, i))]
                            } else {
                                Vec::new()
                            };
                            srec(stream, i, attrs)
                        })
                        .collect()
                });
                for (obj, cfg, enc) in objects {
                    let kept = kept_ts(&obj, &cfg, &contains("s", "ab", true));
                    assert_eq!(kept, vec![0, 2, 4, 6], "{enc:?}");
                }
            }

            /// A row whose `s` cell is absent or invalid reads its stream's
            /// resource or scope value, which the kernel tests rather than
            /// dropping the row.
            #[test]
            fn absent_or_invalid_cell_reads_the_stream_value() {
                let objects = dict_and_plain(|unique| {
                    (0..12)
                        .map(|i| {
                            let stream = [0, 4, 1][(i % 3) as usize];
                            let attrs = match i % 4 {
                                0 => vec![s(&val("zz", unique, i))],
                                1 => vec![s(&val("~zz", unique, i))],
                                _ => Vec::new(),
                            };
                            srec(stream, i, attrs)
                        })
                        .collect()
                });
                for (obj, cfg, enc) in objects {
                    // Stream 0 reads "xab", stream 4 "ab" and stream 1 "zz";
                    // rows 0, 4 and 8 hold a valid "zz" of their own.
                    let kept = kept_ts(&obj, &cfg, &contains("s", "ab", false));
                    assert_eq!(kept, vec![1, 3, 6, 7, 9, 10], "{enc:?}");
                    let kept = kept_ts(&obj, &cfg, &contains("s", "ab", true));
                    assert_eq!(kept, vec![0, 2, 4, 5, 8, 11], "{enc:?}");
                }
            }

            /// An empty needle matches every non-NULL value, so `LIKE '%%'`
            /// keeps exactly the rows whose value is not NULL and `NOT LIKE
            /// '%%'` keeps none.
            #[test]
            fn empty_needle_matches_every_non_null_value() {
                let objects = dict_and_plain(|unique| {
                    (0..16)
                        .map(|i| {
                            let stream = if i < 8 { 3 } else { 0 };
                            let attrs = match i % 4 {
                                0 => vec![s(&val("", unique, i))],
                                1 => vec![s(&val("ab", unique, i))],
                                2 => vec![s(&val("~", unique, i))],
                                _ => Vec::new(),
                            };
                            srec(stream, i, attrs)
                        })
                        .collect()
                });
                for (obj, cfg, enc) in objects {
                    let kept = kept_ts(&obj, &cfg, &contains("s", "", false));
                    assert_eq!(
                        kept,
                        vec![0, 1, 4, 5, 8, 9, 10, 11, 12, 13, 14, 15],
                        "{enc:?}"
                    );
                    let kept = kept_ts(&obj, &cfg, &contains("s", "", true));
                    assert_eq!(kept, Vec::<i64>::new(), "{enc:?}");
                }
            }

            /// A row whose `s` resolves to another type's cell, or to an
            /// `attrs_raw` entry, is kept for the exact filter above the scan.
            #[test]
            fn other_type_and_overflow_readings_are_kept() {
                let recs: Vec<LogRecord> = (0..8)
                    .map(|i| {
                        let attrs = match i % 4 {
                            0 => vec![s("zz")],
                            1 => vec![attr("s", AttrValue::I64(i))],
                            2 => vec![attr("zz", AttrValue::Str("zz".into()))],
                            _ => Vec::new(),
                        };
                        srec(3, i, attrs)
                    })
                    .collect();
                let cfg = RlogConfig {
                    block_target_records: 4,
                    max_dynamic_columns: 2,
                    ..RlogConfig::default()
                };
                let obj = build_raw(cfg, recs);
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                assert!(reader.field_dir.column("s", FieldType::I64).is_some());
                assert!(reader.field_dir.column("zz", FieldType::Str).is_none());
                assert_eq!(kept_ts(&obj, &cfg, &contains("s", "ab", false)), vec![1, 5]);
                assert_eq!(
                    kept_ts(&obj, &cfg, &contains("zz", "ab", false)),
                    vec![2, 6]
                );
            }

            /// One row group of four blocks whose `s` chunk is a row group
            /// dictionary over six values on a stream with no `s`.
            fn group_dict_object() -> (Vec<u8>, RlogConfig) {
                let pool = ["ab0", "ab1", "ab2", "zz0", "zz1", "zz2"];
                let recs = (0..24)
                    .map(|i| {
                        srec(
                            3,
                            i,
                            vec![
                                s(pool[i as usize % pool.len()]),
                                attr("u", AttrValue::Str(format!("u{i}"))),
                            ],
                        )
                    })
                    .collect();
                let cfg = RlogConfig {
                    block_target_records: 6,
                    group_target_blocks: 4,
                    ..RlogConfig::default()
                };
                (build_raw(cfg, recs), cfg)
            }

            /// Every row's `s` bytes and dictionary text, block after block,
            /// read by `scan`.
            fn s_cells(
                mut scan: BlockScan,
                obj: &[u8],
                col: u32,
            ) -> Vec<(Option<Vec<u8>>, Option<String>)> {
                let mut out = Vec::new();
                while scan.next_block_columnar(obj).expect("decode").is_some() {
                    let block = scan.current.as_ref().expect("decoded");
                    let Some(StrColumn::Dict(d)) = block.str_column(col) else {
                        panic!("s is a dictionary column");
                    };
                    out.extend((0..block.record_count()).map(|r| {
                        let text = d.key(r).and_then(|k| d.values().text(k as usize));
                        (
                            block.str_at(col, r).map(<[u8]>::to_vec),
                            text.map(str::to_owned),
                        )
                    }));
                }
                out
            }

            /// The survivor-only build never reaches the row group cache: a
            /// scan without the arm that inherits the cache of a scan with it
            /// reads every entry of the dictionary, as bytes and as text.
            #[test]
            fn survivor_only_build_leaves_the_shared_cache_whole() {
                let (obj, cfg) = group_dict_object();
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let col = s_col(&reader);
                let tags = encs(&reader, col);
                assert!(tags.contains(&Enc::DictPage), "{tags:?}");
                assert_eq!(reader.page_dir.groups.len(), 1, "one row group");
                let none = Predicate::And(Vec::new());
                let all = ColumnSelection::all();
                let fresh = s_cells(
                    reader.scan_blocks(&none, &[], &all).expect("scan"),
                    &obj,
                    col,
                );
                assert_eq!(fresh.iter().filter(|(_, t)| t.is_some()).count(), 24);

                let mut with_arm = reader
                    .scan_blocks(&contains("s", "ab", false), &[], &all)
                    .expect("scan");
                let mut rows = 0;
                while let Some(view) = with_arm.next_block_columnar(&obj).expect("decode") {
                    rows += view.surviving_count();
                }
                assert_eq!(rows, 12, "the rows whose s holds \"ab\"");
                let mut after = reader.scan_blocks(&none, &[], &all).expect("scan");
                after.dicts = std::mem::take(&mut with_arm.dicts);
                assert_eq!(s_cells(after, &obj, col), fresh);
            }

            /// The kernel's searcher: a needle longer than the value is a
            /// miss, and an empty needle a hit on every value, the empty one
            /// included.
            #[test]
            fn contains_needle_long_needle_misses_and_empty_needle_hits() {
                let long = ContainsNeedle::new(b"abcd");
                assert!(!long.is_in(b"abc"));
                assert!(!long.is_in(b""));
                assert!(long.is_in(b"abcd"));
                let empty = ContainsNeedle::new(b"");
                assert!(empty.is_in(b""));
                assert!(empty.is_in(b"abc"));
                assert!(empty.is_in(&[0xff, 0xfe]));
            }

            /// Each `Contains` arm's searcher is built once, when the scan
            /// compiles its arms, however many blocks and cells it tests.
            #[test]
            fn contains_needle_is_built_once_per_arm() {
                let (obj, cfg) = group_dict_object();
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let built = || crate::reader::NEEDLES_BUILT.with(std::cell::Cell::get);
                let before = built();
                let mut scan = reader
                    .scan_blocks(
                        &Predicate::And(vec![
                            contains("u", "u", false),
                            contains("s", "ab", false),
                        ]),
                        &[],
                        &ColumnSelection::all(),
                    )
                    .expect("scan");
                assert_eq!(built() - before, 2, "one per arm, at compile");
                let mut rows = 0;
                while let Some(view) = scan.next_block_columnar(&obj).expect("decode") {
                    rows += view.surviving_count();
                }
                assert_eq!(rows, 12);
                assert_eq!(scan.stats().blocks_scanned, 4);
                assert_eq!(scan.stats().contains_cells_tested, 6 + 24);
                assert_eq!(built() - before, 2, "none in the kernel loop");
            }

            /// The counters, exactly: a row group dictionary of six entries
            /// tested once each across its four blocks, 24 plain cells tested
            /// once each, and the three matching entries, the distinct ones
            /// the surviving rows reference, the only ones validated. Without
            /// the arm the dictionary is validated whole, once; the 24 cells
            /// of the plain `u` column are not validated at decode, since
            /// this scan has no decoded-column cache to offer `u` to, and are
            /// left to whoever reads them. With the arm, `u` is left to the
            /// arm unvalidated.
            #[test]
            fn contains_counters_count_each_test_and_validation_once() {
                let (obj, cfg) = group_dict_object();
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let u = reader
                    .field_dir
                    .column("u", FieldType::Str)
                    .expect("u column")
                    .column_id;
                assert!(encs(&reader, s_col(&reader)).contains(&Enc::DictPage));
                assert!(encs(&reader, u).iter().all(|e| *e == Enc::Plain));
                let cols = ColumnSelection::fixed_only().with_attr("s").with_attr("u");
                let run = |pred: Predicate| {
                    let mut scan = reader.scan_blocks(&pred, &[], &cols).expect("scan");
                    let mut rows = 0;
                    while let Some(view) = scan.next_block_columnar(&obj).expect("decode") {
                        rows += view.surviving_count();
                    }
                    assert_eq!(scan.stats().blocks_scanned, 4);
                    (rows, scan.stats())
                };

                let (rows, stats) = run(Predicate::And(vec![
                    contains("u", "u", false),
                    contains("s", "ab", false),
                ]));
                assert_eq!(rows, 12);
                assert_eq!(stats.contains_cells_tested, 6 + 24, "N + M");
                assert_eq!(
                    stats.str_cells_validated, 3,
                    "the K entries survivors reference"
                );

                let (rows, stats) = run(Predicate::And(Vec::new()));
                assert_eq!(rows, 24);
                assert_eq!(stats.contains_cells_tested, 0);
                assert_eq!(
                    stats.str_cells_validated, 6,
                    "the dictionary once; the plain cells are not the decode's"
                );
            }

            /// The counters over per-block dictionaries (tag 7): each block's
            /// four entries tested once, the two matching entries of each
            /// block the only ones validated, and without the arm every entry
            /// of both dictionaries validated once.
            #[test]
            fn contains_counters_over_per_block_dictionaries() {
                let pool = ["ab0", "ab1", "zz0", "zz1"];
                let recs = (0..16)
                    .map(|i| srec(3, i, vec![s(pool[i as usize % pool.len()])]))
                    .collect();
                let cfg = RlogConfig {
                    block_target_records: 8,
                    group_target_blocks: 1,
                    ..RlogConfig::default()
                };
                let obj = build_raw(cfg, recs);
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let tags = encs(&reader, s_col(&reader));
                assert_eq!(tags, vec![Enc::Dict, Enc::Dict], "two tag 7 pages");
                // Only `s`, so no other column's dictionary is counted.
                let cols = ColumnSelection::fixed_only().with_attr("s");
                let run = |pred: Predicate| {
                    let mut scan = reader.scan_blocks(&pred, &[], &cols).expect("scan");
                    let mut rows = 0;
                    while let Some(view) = scan.next_block_columnar(&obj).expect("decode") {
                        rows += view.surviving_count();
                    }
                    assert_eq!(scan.stats().blocks_scanned, 2);
                    (rows, scan.stats())
                };

                let (rows, stats) = run(contains("s", "ab", false));
                assert_eq!(rows, 8);
                assert_eq!(stats.contains_cells_tested, 4 + 4);
                assert_eq!(stats.str_cells_validated, 2 + 2);

                let (rows, stats) = run(Predicate::And(Vec::new()));
                assert_eq!(rows, 16);
                assert_eq!(stats.contains_cells_tested, 0);
                assert_eq!(stats.str_cells_validated, 4 + 4);
            }

            /// Block 0 of `obj`, decoded whole.
            fn first_block(obj: &[u8], cfg: &RlogConfig) -> DecodedBlock {
                let reader = RlogReader::new(obj, cfg).expect("open object");
                let mut scan = reader
                    .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                    .expect("scan");
                scan.next_block_columnar(obj).expect("decode");
                scan.current.take().expect("decoded")
            }

            /// The rows of `rows` that `pred`, one `Contains` arm compiled
            /// against `reader`, keeps when run with `sd` as the STREAM_DIR.
            fn arm_on_rows(
                reader: &RlogReader,
                sd: &StreamDir,
                pred: &Predicate,
                block: &DecodedBlock,
                rows: &[usize],
            ) -> Result<Vec<usize>, LogSegError> {
                let arm = compile_arms(&reader.stream_dir, &reader.field_dir, &[pred])
                    .pop()
                    .expect("one arm");
                let mut sel = RowSelection {
                    words: vec![0; block.record_count().div_ceil(64)],
                };
                for &r in rows {
                    sel.words[r / 64] |= 1 << (r % 64);
                }
                apply_arm(
                    &arm,
                    0,
                    sd,
                    block,
                    &mut DictArmMemo::default(),
                    &mut ScanStats::default(),
                    &mut sel,
                )?;
                let mut out = Vec::new();
                sel.extend_rows(&mut out);
                Ok(out)
            }

            /// The kernel's presence test on a column of each type is
            /// `get_attr_value(..).is_some()` on every row: present, absent,
            /// and, for `Str`, a present cell that is not UTF-8, which reads
            /// as absent. Over plain and dictionary string pages.
            #[test]
            fn other_column_presence_equals_get_attr_value() {
                let keys = [
                    ("o_str", FieldType::Str),
                    ("o_bytes", FieldType::Bytes),
                    ("o_i64", FieldType::I64),
                    ("o_f64", FieldType::F64),
                    ("o_bool", FieldType::Bool),
                ];
                for (unique, want) in [(false, Enc::Dict), (true, Enc::Plain)] {
                    let recs = (0..24i64)
                        .map(|i| {
                            let v = |p: &str| if unique { format!("{p}{i}") } else { p.into() };
                            let mut attrs = Vec::new();
                            if i % 3 != 0 {
                                let text = if i % 2 == 0 { v("ab") } else { v("~ab") };
                                attrs.push(attr("o_str", AttrValue::Str(text)));
                            }
                            if i % 4 != 1 {
                                attrs.push(attr("o_bytes", AttrValue::Bytes(v("b").into_bytes())));
                            }
                            if i % 5 != 2 {
                                attrs.push(attr("o_i64", AttrValue::I64(i)));
                            }
                            if i % 3 != 1 {
                                attrs.push(attr("o_f64", AttrValue::F64(-0.0)));
                            }
                            if i % 2 == 0 {
                                attrs.push(attr("o_bool", AttrValue::Bool(false)));
                            }
                            srec(3, i, attrs)
                        })
                        .collect();
                    let cfg = RlogConfig {
                        block_target_records: 24,
                        group_target_blocks: 1,
                        ..RlogConfig::default()
                    };
                    let obj = build_raw(cfg, recs);
                    let reader = RlogReader::new(&obj, &cfg).expect("open object");
                    let str_col = reader
                        .field_dir
                        .column("o_str", FieldType::Str)
                        .expect("o_str column")
                        .column_id;
                    assert!(encs(&reader, str_col).contains(&want), "{want:?}");
                    let block = first_block(&obj, &cfg);
                    let n = block.record_count();
                    assert_eq!(n, 24);
                    let mut invalid = 0;
                    for (key, ty) in keys {
                        let cid = reader.field_dir.column(key, ty).expect("column").column_id;
                        let col = OtherCol::resolve(&block, cid, ty).expect("resolved");
                        let mut present = 0;
                        for r in 0..n {
                            let got = get_attr_value(&block, cid, ty, r).is_some();
                            assert_eq!(col.present(r), got, "{key} row {r} ({want:?} page)");
                            present += usize::from(got);
                            if ty == FieldType::Str && !got && block.str_at(cid, r).is_some() {
                                invalid += 1;
                            }
                        }
                        assert!(0 < present && present < n, "{key}: {present} of {n}");
                    }
                    assert_eq!(invalid, 8, "the odd o_str rows hold invalid UTF-8");
                }
            }

            /// Every selected row reads its `stream_ref`, which is that row's
            /// corruption check: a ref past the STREAM_DIR errors on a selected
            /// row even where the row's own cell decides it, and not on an
            /// unselected row.
            #[test]
            fn corrupt_stream_ref_errors_on_selected_rows_only() {
                // Four rows, so the plain object's first block holds both
                // streams.
                let objects = dict_and_plain(|unique| {
                    (0..4)
                        .map(|i| srec([3, 5][i as usize % 2], i, vec![s(&val("ab", unique, i))]))
                        .collect()
                });
                let one = |cfg| build_raw(cfg, vec![srec(3, 0, Vec::new())]);
                for (obj, cfg, enc) in objects {
                    let reader = RlogReader::new(&obj, &cfg).expect("open object");
                    let one = one(cfg);
                    let short = RlogReader::new(&one, &cfg).expect("open object");
                    assert_eq!((reader.stream_dir.len(), short.stream_dir.len()), (2, 1));
                    let block = first_block(&obj, &cfg);
                    let n = block.record_count();
                    let refs = block.i64_column(COL_STREAM_REF).expect("stream_ref");
                    let (bad, good): (Vec<usize>, Vec<usize>) =
                        (0..n).partition(|&r| refs.get(r) == Some(1));
                    assert!(!bad.is_empty() && !good.is_empty(), "{enc:?}: {n} rows");
                    let pred = contains("s", "ab", false);
                    let all: Vec<usize> = (0..n).collect();
                    assert_eq!(
                        arm_on_rows(&reader, &reader.stream_dir, &pred, &block, &all)
                            .expect("whole STREAM_DIR"),
                        all,
                        "{enc:?}: every cell holds the needle"
                    );
                    for rows in [all.clone(), vec![bad[0]], vec![good[0], bad[0]]] {
                        let err = arm_on_rows(&reader, &short.stream_dir, &pred, &block, &rows)
                            .expect_err("a selected row's ref is past the STREAM_DIR");
                        assert!(
                            matches!(&err, LogSegError::Corrupted(m) if m == "stream_ref out of range"),
                            "{enc:?}: {err:?}"
                        );
                    }
                    assert_eq!(
                        arm_on_rows(&reader, &short.stream_dir, &pred, &block, &good)
                            .expect("the bad refs are unselected"),
                        good,
                        "{enc:?}"
                    );
                }
            }

            /// `attrs_raw` is read only on a selected row the arm otherwise
            /// rejects: a corrupt cell there errors, and one on a row the
            /// needle accepts or on an unselected row does not.
            #[test]
            fn corrupt_attrs_raw_errors_only_where_the_kernel_reads_it() {
                let garbage = vec![0xff; 3];
                assert!(decode_canonical_attrs(&garbage).is_err());
                for (unique, block_target_records, want) in
                    [(false, 64, Enc::Dict), (true, 4, Enc::Plain)]
                {
                    let cfg = RlogConfig {
                        block_target_records,
                        group_target_blocks: 1,
                        max_dynamic_columns: 1,
                        ..RlogConfig::default()
                    };
                    let recs = (0..8)
                        .map(|i| {
                            let v = if i % 2 == 0 { "ab" } else { "zz" };
                            let zz = attr("zz", AttrValue::Str(format!("z{i}")));
                            srec(3, i, vec![s(&val(v, unique, i)), zz])
                        })
                        .collect();
                    let obj = build_raw(cfg, recs);
                    let reader = RlogReader::new(&obj, &cfg).expect("open object");
                    let col = s_col(&reader);
                    assert!(encs(&reader, col).contains(&want), "{want:?}");
                    assert!(reader.field_dir.column("zz", FieldType::Str).is_none());
                    let clean = first_block(&obj, &cfg);
                    let n = clean.record_count();
                    let all: Vec<usize> = (0..n).collect();
                    assert!(
                        all.iter()
                            .all(|&r| clean.str_at(COL_ATTRS_RAW, r).is_some())
                    );
                    let (accepted, rejected): (Vec<usize>, Vec<usize>) =
                        all.iter().partition(|&&r| {
                            clean.str_at(col, r).is_some_and(|b| b.starts_with(b"ab"))
                        });
                    assert!(!accepted.is_empty() && !rejected.is_empty(), "{want:?}");
                    let pred = contains("s", "ab", false);
                    let sd = &reader.stream_dir;
                    assert_eq!(
                        arm_on_rows(&reader, sd, &pred, &clean, &all).expect("clean"),
                        accepted
                    );
                    let corrupt = |row: usize| {
                        let mut b = first_block(&obj, &cfg);
                        let cells = (0..n)
                            .map(|r| {
                                if r == row {
                                    Some(garbage.clone())
                                } else {
                                    b.str_at(COL_ATTRS_RAW, r).map(<[u8]>::to_vec)
                                }
                            })
                            .collect::<Vec<_>>();
                        *b.str_column_mut(COL_ATTRS_RAW).expect("attrs_raw") =
                            StrColumn::Plain(Arc::new(
                                crate::block::PlainColumn::from_cells(&cells)
                                    .expect("plain column"),
                            ));
                        b
                    };

                    let block = corrupt(rejected[0]);
                    let err = arm_on_rows(&reader, sd, &pred, &block, &all)
                        .expect_err("a selected rejected row reads attrs_raw");
                    assert!(
                        matches!(err, LogSegError::Corrupted(_)),
                        "{want:?}: {err:?}"
                    );
                    let rest: Vec<usize> =
                        all.iter().copied().filter(|&r| r != rejected[0]).collect();
                    assert_eq!(
                        arm_on_rows(&reader, sd, &pred, &block, &rest).expect("unselected"),
                        accepted,
                        "{want:?}"
                    );
                    let block = corrupt(accepted[0]);
                    assert_eq!(
                        arm_on_rows(&reader, sd, &pred, &block, &all).expect("accepted row"),
                        accepted,
                        "{want:?}"
                    );
                }
            }

            /// An absent `stream_ref` cell raises the missing-column error and
            /// a negative one the range error, on a selected row whatever its
            /// other readings say, and the first selected one in row order
            /// wins; neither is read on an unselected row.
            #[test]
            fn absent_and_negative_stream_ref_error_on_selected_rows() {
                // Streams 0 ("xab") and 1 ("zz") at refs 0 and 1, and `s`
                // columns of type Str and I64.
                let recs = vec![
                    srec(0, 0, vec![s("ab")]),
                    srec(1, 1, vec![attr("s", AttrValue::I64(1))]),
                ];
                let cfg = RlogConfig::default();
                let obj = build_raw(cfg, recs);
                let reader = RlogReader::new(&obj, &cfg).expect("open object");
                let fd = &reader.field_dir;
                assert_eq!(reader.stream_dir.len(), 2);
                let i64_col = fd.column("s", FieldType::I64).expect("s i64").column_id;
                assert!(fd.column("s", FieldType::Str).is_some());
                let refs = [
                    Some(0),
                    None,
                    Some(-1),
                    Some(0),
                    Some(1),
                    Some(1),
                    Some(0),
                    Some(1),
                ];
                let mut s_i64 = [None; 8];
                s_i64[1] = Some(1);
                s_i64[5] = Some(1);
                let block = DecodedBlock::with_i64_columns(
                    refs.len(),
                    vec![
                        (COL_STREAM_REF, I64Column::from_options(&refs)),
                        (i64_col, I64Column::from_options(&s_i64)),
                    ],
                );
                let pred = contains("s", "ab", false);
                let run =
                    |rows: &[usize]| arm_on_rows(&reader, &reader.stream_dir, &pred, &block, rows);
                let all: Vec<usize> = (0..refs.len()).collect();
                let without = |skip: &[usize]| -> Vec<usize> {
                    all.iter().copied().filter(|r| !skip.contains(r)).collect()
                };

                let err = run(&all).expect_err("row 1's ref is absent");
                assert!(
                    matches!(&err, LogSegError::Corrupted(m) if *m == format!("missing i64 col {COL_STREAM_REF}")),
                    "{err:?}"
                );
                let err = run(&without(&[1])).expect_err("row 2's ref is negative");
                assert!(
                    matches!(&err, LogSegError::Corrupted(m) if m == "stream_ref range"),
                    "{err:?}"
                );
                // Stream 0 accepts rows 0, 3 and 6; row 5 on stream 1 has an
                // I64 `s`.
                assert_eq!(
                    run(&without(&[1, 2])).expect("valid refs"),
                    vec![0, 3, 5, 6]
                );
                assert_eq!(run(&[0, 4, 7]).expect("valid refs"), vec![0]);
            }

            /// A block of 256 rows, four selection words, on streams 0
            /// (rows 0-99), 1 (100-127), 4 (128-199) and 5 (200-255): the
            /// stream changes inside word 1, at the boundary of words 1 and
            /// 2, and inside word 3. Row `i % 6` holds a `"zz"` cell (0), an
            /// `"ab"` cell (1), an `I64` `s` (3), an invalid UTF-8 `"~ab"`
            /// cell (4) or none (2, 5); rows `i % 7 == 3` are unselected.
            #[test]
            fn contains_kernel_spans_selection_words() {
                const N: usize = 256;
                let stream_of = |i: usize| match i {
                    0..100 => 0,
                    100..128 => 1,
                    128..200 => 4,
                    _ => 5,
                };
                let accepts = |i: usize| matches!(stream_of(i), 0 | 4);
                let selected: Vec<usize> = (0..N).filter(|i| i % 7 != 3).collect();
                let expected: Vec<usize> = selected
                    .iter()
                    .copied()
                    .filter(|&i| match i % 6 {
                        0 => false,
                        1 | 3 => true,
                        _ => accepts(i),
                    })
                    .collect();
                for w in 1..4 {
                    let word: Vec<usize> = (w * 64..(w + 1) * 64).collect();
                    let sel: Vec<usize> = word
                        .iter()
                        .copied()
                        .filter(|r| selected.contains(r))
                        .collect();
                    assert!(sel.len() < 64, "word {w} has unselected rows");
                    assert!(sel.iter().any(|r| expected.contains(r)), "word {w} keeps");
                    assert!(
                        sel.iter().any(|r| !expected.contains(r)),
                        "word {w} rejects"
                    );
                    assert!(
                        sel.iter().any(|r| matches!(r % 6, 2 | 5)),
                        "word {w} absent"
                    );
                }
                for (unique, want) in [(false, Enc::Dict), (true, Enc::Plain)] {
                    let recs = (0..N)
                        .map(|i| {
                            let t = i as i64;
                            let attrs = match i % 6 {
                                0 => vec![s(&val("zz", unique, t))],
                                1 => vec![s(&val("ab", unique, t))],
                                3 => vec![attr("s", AttrValue::I64(t))],
                                4 => vec![s(&val("~ab", unique, t))],
                                _ => Vec::new(),
                            };
                            srec(stream_of(i), t, attrs)
                        })
                        .collect();
                    let cfg = RlogConfig {
                        block_target_records: N,
                        group_target_blocks: 1,
                        ..RlogConfig::default()
                    };
                    let obj = build_raw(cfg, recs);
                    let reader = RlogReader::new(&obj, &cfg).expect("open object");
                    assert!(encs(&reader, s_col(&reader)).contains(&want), "{want:?}");
                    let (sd, fd) = (&*reader.stream_dir, &*reader.field_dir);
                    let block = first_block(&obj, &cfg);
                    assert_eq!(block.record_count(), N);
                    let all: Vec<usize> = (0..N).collect();
                    assert_eq!(ts_of(&block, &all), (0..N as i64).collect::<Vec<_>>());
                    let refs = block.i64_column(COL_STREAM_REF).expect("stream_ref");
                    for (a, b) in [(99, 100), (127, 128), (199, 200)] {
                        assert_ne!(refs.get(a), refs.get(b), "stream changes at {b}");
                    }
                    for negated in [false, true] {
                        let pred = contains("s", "ab", negated);
                        let got =
                            arm_on_rows(&reader, sd, &pred, &block, &selected).expect("kernel");
                        let oracle: Vec<usize> = oracle(sd, fd, &pred, &block)
                            .expect("oracle")
                            .into_iter()
                            .filter(|r| selected.contains(r))
                            .collect();
                        assert_eq!(got, oracle, "{want:?} negated {negated}");
                        if !negated {
                            assert_eq!(got, expected, "{want:?}");
                        }
                    }
                }
            }

            /// The property's `wide` parameter reaches blocks of more than
            /// one selection word: its fewest rows, 65, at its smallest
            /// target, 65, make one block of 65 rows.
            #[test]
            fn contains_corpus_reaches_multi_word_blocks() {
                let rows: Vec<CRow> = (0..65)
                    .map(|i| CRow {
                        stream: (i % 6) as u8,
                        ts: i,
                        s: SVal::Str(i as usize % S.len()),
                        unique: false,
                        zz: None,
                    })
                    .collect();
                let (recs, columns) = c_corpus(&rows, 0, &[]);
                let cfg = RlogConfig {
                    block_target_records: 65,
                    group_target_blocks: 1,
                    max_dynamic_columns: columns,
                    ..RlogConfig::default()
                };
                let obj = build_raw(cfg, recs);
                assert_eq!(first_block(&obj, &cfg).record_count(), 65);
            }

            /// Across two failing selected rows the first in row order wins:
            /// row 1's corrupt `attrs_raw`, read because the needle rejects
            /// the row, and not row 2's `stream_ref` past the STREAM_DIR.
            #[test]
            fn first_failing_row_in_row_order_wins() {
                let garbage = vec![0xff; 3];
                let decode_err = decode_canonical_attrs(&garbage)
                    .expect_err("garbage")
                    .to_string();
                for unique in [false, true] {
                    let cfg = RlogConfig {
                        group_target_blocks: 1,
                        max_dynamic_columns: 1,
                        ..RlogConfig::default()
                    };
                    // Stream 3 (ref 0) then stream 5 (ref 1), neither with an
                    // `s` of its own; `zz` overflows into `attrs_raw`.
                    let recs = (0..8)
                        .map(|i| {
                            let v = if i == 1 { "zz" } else { "ab" };
                            let zz = attr("zz", AttrValue::Str(format!("z{i}")));
                            srec(
                                if i < 2 { 3 } else { 5 },
                                i,
                                vec![s(&val(v, unique, i)), zz],
                            )
                        })
                        .collect();
                    let obj = build_raw(cfg, recs);
                    let reader = RlogReader::new(&obj, &cfg).expect("open object");
                    let one = build_raw(cfg, vec![srec(3, 0, Vec::new())]);
                    let short = RlogReader::new(&one, &cfg).expect("open object");
                    assert_eq!((reader.stream_dir.len(), short.stream_dir.len()), (2, 1));
                    assert!(reader.field_dir.column("zz", FieldType::Str).is_none());
                    let mut block = first_block(&obj, &cfg);
                    let n = block.record_count();
                    assert_eq!(n, 8);
                    let refs = block.i64_column(COL_STREAM_REF).expect("stream_ref");
                    assert_eq!((refs.get(1), refs.get(2)), (Some(0), Some(1)));
                    let cells = (0..n)
                        .map(|r| {
                            if r == 1 {
                                Some(garbage.clone())
                            } else {
                                block.str_at(COL_ATTRS_RAW, r).map(<[u8]>::to_vec)
                            }
                        })
                        .collect::<Vec<_>>();
                    *block.str_column_mut(COL_ATTRS_RAW).expect("attrs_raw") =
                        StrColumn::Plain(Arc::new(
                            crate::block::PlainColumn::from_cells(&cells).expect("plain column"),
                        ));
                    let pred = contains("s", "ab", false);
                    let run = |rows: &[usize]| {
                        arm_on_rows(&reader, &short.stream_dir, &pred, &block, rows)
                    };
                    let err = run(&[0, 1, 2]).expect_err("rows 1 and 2 fail");
                    assert_eq!(err.to_string(), decode_err, "unique {unique}");
                    let err = run(&[0, 2]).expect_err("row 2 fails");
                    assert!(
                        matches!(&err, LogSegError::Corrupted(m) if m == "stream_ref out of range"),
                        "unique {unique}: {err:?}"
                    );
                    assert_eq!(run(&[0]).expect("row 0 alone"), vec![0]);
                }
            }
        }
    }

    /// A non-UTF-8 cell in a dynamic `Str` column is an absent attribute to
    /// `rebuild_record`, and the gather leaves the same cell absent rather
    /// than refusing the block, in plain and dictionary form; a later
    /// same-named `attrs_raw` pair of that row then takes the column cell. A
    /// non-UTF-8 cell that would be a residual is left out the same way.
    #[test]
    fn gather_leaves_a_non_utf8_str_cell_absent_as_rebuild_does() {
        let mut recs: Vec<LogRecord> = (0..3).map(|i| rec(1, 10 + i, "body")).collect();
        for (r, v) in recs.iter_mut().zip(["a", "b", "c"]) {
            r.attrs.push(("j".into(), AttrValue::Str("x".into())));
            r.attrs.push(("k".into(), AttrValue::Str(v.into())));
        }
        recs[1]
            .attrs
            .push(("k".into(), AttrValue::Str("dup".into())));
        let obj = build(RlogConfig::default(), recs);
        let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open object");
        let entry = |name: &str| {
            reader
                .field_dir
                .column(name, FieldType::Str)
                .expect("column")
                .clone()
        };
        let k = entry("k").column_id;
        // `k` twice: the first entry reads the `j` column, so the second, the
        // corrupt one, is a residual of every row.
        let twice = FieldDir::new(vec![
            crate::field_dir::FieldEntry {
                origin: crate::field_dir::FieldOrigin::Attribute,
                name: "k".into(),
                ..entry("j")
            },
            entry("k"),
        ]);
        let bad = vec![0xff, 0xfe];
        let shapes = [
            StrColumn::Plain(Arc::new(
                crate::block::PlainColumn::from_cells(&[
                    Some(b"a".to_vec()),
                    Some(bad.clone()),
                    Some(b"c".to_vec()),
                ])
                .expect("plain column"),
            )),
            StrColumn::dict_for_test(&[b"a".to_vec(), bad.clone(), b"c".to_vec()], &[0, 1, 2])
                .expect("dict column"),
        ];
        for (shape, col) in shapes.into_iter().enumerate() {
            let mut scan = reader
                .scan_blocks(&Predicate::And(Vec::new()), &[], &ColumnSelection::all())
                .expect("scan");
            scan.next_block_columnar(&obj).expect("decode");
            let mut block = scan.current.take().expect("decoded");
            *block.str_column_mut(k).expect("k decoded") = col;
            let rows = [0, 1, 2];
            let rebuilt: Vec<LogRecord> = rows
                .iter()
                .map(|&r| rebuild_record(&reader.stream_dir, &reader.field_dir, &block, r))
                .collect::<Result<_, _>>()
                .expect("rebuild");
            let str_attr = |n: &str, v: &str| (n.to_string(), AttrValue::Str(v.into()));
            assert_eq!(
                rebuilt[1].attrs,
                vec![str_attr("j", "x"), str_attr("k", "dup")],
                "shape {shape}"
            );
            for fd in [&reader.field_dir, &twice] {
                let rebuilt: Vec<LogRecord> = rows
                    .iter()
                    .map(|&r| rebuild_record(&reader.stream_dir, fd, &block, r))
                    .collect::<Result<_, _>>()
                    .expect("rebuild");
                let mut got = crate::gather::gather_rows(&reader.stream_dir, fd, &block, &rows)
                    .expect("gather");
                got.dyn_col_dicts.clear();
                assert_eq!(
                    got,
                    crate::ColumnarLogBatch::from_records(&rebuilt),
                    "shape {shape}"
                );
            }
            let residuals: Vec<_> = rows
                .iter()
                .map(|&r| {
                    rebuild_record(&reader.stream_dir, &twice, &block, r)
                        .expect("rebuild")
                        .attrs
                })
                .collect();
            assert_eq!(
                residuals,
                vec![
                    vec![str_attr("k", "x"), str_attr("k", "a")],
                    vec![str_attr("k", "x"), str_attr("k", "dup")],
                    vec![str_attr("k", "x"), str_attr("k", "c")],
                ],
                "shape {shape}"
            );
        }
    }
}
