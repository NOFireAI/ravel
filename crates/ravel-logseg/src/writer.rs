//! Object writer: records in, a whole RLOG object out
//! (docs/log-segment-format.md).
//!
//! [`RlogWriter::finish`] runs the full pipeline: collect and sort the stream
//! directory, assign dense stream refs, sort records by `(stream_ref, ts)` or
//! by the clustered order of [`RlogWriter::with_sort_descriptor`],
//! split dynamic attributes into per-type columns under the 1000-column budget
//! (overflow keys fold into `attrs_raw`), chunk into blocks, build per-block
//! token blooms and the skip index, compress the whole-read sections, and emit
//! the footer and trailer. Identical input yields byte-identical output.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use ravel_types::logstream::{AttrValue, LogStreamId, canonical_attr_bytes};

#[cfg(any(doc, feature = "stage-timing"))]
use crate::block::PageEncodeJob;
use crate::block::{
    BlockEncoder, BlockStrDict, BlockStrValues, BlockWriteOut, BorrowedBlockInput, CellRef,
    ColumnPlan, FastMap, PageChoice, PageEncodeExecutor, RunCell,
};
use crate::bloom::{BloomBuilder, TokenSink};
use crate::body_columns::{BodyColumns, BodyPathColumn, BodyRow, is_reserved_key_name};
use crate::columnar_batch::{ColumnarLogBatch, DynCells, DynColumn, StrColumnDict};
use crate::encoding::Enc;
use crate::error::LogSegError;
use crate::field_dir::{FieldDir, FieldEntry, FieldOrigin};
use crate::footer::{
    COMP_NONE, COMP_ZSTD, LogFooter, SectionDesc, SortDescriptor, SortKeyType, WriteVersion,
    has_body_paths, kind, write_footer_and_trailer,
};
use crate::key_index::{KEY_IDX_BUCKET_MAX_ENTRIES, Key8, KeyIndexPlan, KeyType, key8_of};
use crate::page::{SealedPage, seal_page};
use crate::page_dir::{ChunkEntry, GroupEntry, PageDir, PageEntry};
use crate::postings::{DEFAULT_STRIDE, FieldTerms, encode_postings_section, term_key};
use crate::reader::{check_attrs_raw_decodable, stream_attr_pairs};
use crate::record::{
    COL_BODY, COL_SEVERITY_TEXT, ColumnValue, FIRST_DYNAMIC_COL, FieldType, LogRecord, ResolvedRow,
    canonical_value_bytes, resolve_value,
};
use crate::rlog_bloom::encode_rlog_bloom_section;
use crate::rlog_codec::{MAX_DICT_ENTRIES, encode_dict_ids, encode_dict_page};
use crate::run_batch::RunLogBatch;
use crate::skip_index::{Level0Entry, SkipIndex};
use crate::stream_dir::{BorrowedStreamEntry, StreamDir};

/// Writer configuration and format constants (docs/log-segment-format.md).
#[derive(Clone, Copy, Debug)]
pub struct RlogConfig {
    pub block_target_records: usize,
    pub block_max_bytes: usize,
    pub max_dynamic_columns: usize,
    pub zstd_level: i32,
    pub bloom_seed: u64,
    pub max_uncomp_section: u64,
    /// Per-field cap on distinct values a POSTINGS term dictionary may carry
    /// for one object. A field named via [`RlogWriter::with_indexed_fields`]
    /// that exceeds this in one object has its postings dropped for that
    /// object and `WriteStats::postings_capped_fields` incremented; the field
    /// stays queryable through BLOOM plus the exact scan
    /// (docs/adrs/0049-rlog-postings.md decision 4).
    pub postings_max_distinct: usize,
    /// Terms per POSTINGS term block (docs/adrs/0049-rlog-postings.md
    /// decision 2). Must be nonzero.
    pub postings_stride: u32,
    /// Blocks per row group (docs/adrs/0699-rlog-row-groups-and-page-directory.md
    /// decision 4). A row group is this many consecutive blocks whose pages
    /// BLOCKS stores column-major, so a projection of `k` columns over a
    /// group is `k` contiguous ranges instead of one range per block. The
    /// block itself is unchanged: `block_target_records`, `block_max_bytes`,
    /// and every block-keyed prune keep their granularity. A zero value is
    /// treated as one block per group; an object with fewer blocks than this
    /// has one short row group.
    pub group_target_blocks: usize,
    /// Attribute names whose columns take the lowest dynamic column ids, so
    /// their chunks sit first and adjacent in every row group (ADR-3217
    /// decision 8). The object's distinct `(name, type)` pairs whose name is
    /// listed here get ids from `FIRST_DYNAMIC_COL` up, in this list's order
    /// (one name with several types in type-byte order); the remaining pairs
    /// follow in `(name bytes, type)` order. A listed name no record carries
    /// is skipped. `max_dynamic_columns` truncates the combined order, so when
    /// an object has more distinct pairs than the cap, a listed name takes a
    /// column an unlisted one would otherwise have had. FIELD_DIR stays sorted
    /// by `(name bytes, type)` and readers resolve ids through it, so this
    /// changes which name gets which id and nothing else. Empty by default,
    /// which is the alphabetical assignment. A `'static` slice keeps the config
    /// `Copy`.
    pub chunk_order: &'static [&'static str],
    /// How each block picks its i64 and string page encodings (ADR-3492
    /// decision 1). `Exhaustive` by default; readers decode either.
    pub page_choice: PageChoice,
}

impl Default for RlogConfig {
    fn default() -> Self {
        RlogConfig {
            block_target_records: 8192,
            block_max_bytes: 8 << 20,
            max_dynamic_columns: 1000,
            zstd_level: 3,
            bloom_seed: 0,
            max_uncomp_section: 1 << 30,
            postings_max_distinct: 10_000,
            postings_stride: DEFAULT_STRIDE,
            group_target_blocks: 32,
            chunk_order: &[],
            page_choice: PageChoice::Exhaustive,
        }
    }
}

/// The object identity written into the footer (ADR-0010 §7).
#[derive(Clone, Copy, Debug)]
pub struct ObjectIdentity {
    pub tenant_hash: [u8; 16],
    pub shard: u32,
    pub writer_id: [u8; 16],
    pub writer_epoch: u64,
    pub writer_seq: u64,
}

/// A test-only rewrite of one string cell; `None` keeps the cell.
#[cfg(test)]
type StrCellRewrite = fn(&[u8]) -> Option<Vec<u8>>;

/// Buffers records and emits one RLOG object.
pub struct RlogWriter {
    cfg: RlogConfig,
    identity: ObjectIdentity,
    records: Vec<LogRecord>,
    /// Accumulated columnar batches (ADR-0109), each with its run tier
    /// (ADR-3853, run-space input amendment). A writer is row-major or
    /// columnar for its lifetime, never both (decision 5): `push` refuses once
    /// a non-empty batch is buffered here, and `push_columnar` and `push_runs`
    /// refuse once `push` has buffered a record.
    batches: Vec<RunLogBatch>,
    indexed_fields: Vec<String>,
    /// The exact-key fields KEY_IDX indexes ([`RlogWriter::with_key_index_fields`]).
    key_index_fields: Vec<(String, KeyType)>,
    /// The declared body paths ([`RlogWriter::with_body_paths`]).
    body_paths: Vec<BodyPathColumn>,
    /// The most entries one KEY_IDX bucket of a field may hold before the field
    /// is left out of this object's index: the codec's
    /// [`KEY_IDX_BUCKET_MAX_ENTRIES`], lowered only by tests.
    key_idx_bucket_cap: u32,
    /// The clustered row order and the generation recorded with it
    /// ([`RlogWriter::with_sort_descriptor`]); `None` and 0 by default.
    sort_descriptor: Option<SortDescriptor>,
    clustering_generation: u64,
    bloom_scope: BloomScope,
    /// Cleared by [`RlogWriter::without_token_blooms`].
    token_blooms: bool,
    /// The trailer version ([`RlogWriter::with_write_version`]);
    /// [`WriteVersion::CURRENT`] by default.
    write_version: WriteVersion,
    /// Set by [`RlogWriter::with_unchecked_stream_attrs`].
    #[cfg(feature = "test-support")]
    unchecked_stream_attrs: bool,
    /// Set by [`RlogWriter::with_str_cell_rewrite`].
    #[cfg(test)]
    str_cell_rewrite: Option<StrCellRewrite>,
}

/// Receives the body column's word tokens for a count index
/// (docs/adrs/5255-persistent-count-index.md decision 7, "One tokenization,
/// counts before dedup"), through [`RlogWriter::finish_compacted_with_token_sink`].
///
/// For each block of the object, in block order: `begin_block`, then for each
/// of the block's rows `begin_row` followed by that row's body tokens through
/// [`TokenSink::token`], then `end_block`. A row's tokens come in tokenizer
/// order with repeats, except on a value front-cache hit, where they are the
/// distinct tokens memoized for the cached value
/// ([`BloomBuilder::insert_text_sink`]). With token blooms off the writer
/// tokenizes each body once for the sink alone.
pub trait BodyTokenSink: TokenSink {
    fn begin_block(&mut self);
    fn begin_row(&mut self);
    fn end_block(&mut self);
}

/// Which string columns BLOOM covers (ADR-2135 decision 5). A column outside
/// the scope is left off the section's covered-column list and no filter holds
/// a key for it, so a reader scans it instead of pruning on it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum BloomScope {
    /// `body`, `severity_text`, and every string attribute and body path
    /// column.
    #[default]
    All,
    /// `body`, `severity_text`, and every string attribute column whose name
    /// is not in `declared`, the tenant's declared typed columns. No body path
    /// column: each is declared.
    Undeclared { declared: Vec<String> },
    /// `body` and `severity_text` only.
    Text,
}

/// Counters describing one write beyond what the object bytes themselves
/// already record.
///
/// The POSTINGS counters here are the write-side half of the ADR-0049
/// metrics. They are deliberately shaped so a `/metrics` renderer can
/// aggregate them without a per-field label, which the ADR-0044 label
/// allowlist forbids: `postings_distinct_total` over `postings_indexed_fields`
/// yields a mean distinct-per-field, and `postings_distinct_max` the tail,
/// with no field name ever leaving this struct.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteStats {
    /// Indexed fields dropped from POSTINGS in this object for exceeding
    /// `RlogConfig::postings_max_distinct`
    /// (docs/adrs/0049-rlog-postings.md decision 4).
    pub postings_capped_fields: u32,
    /// Encoded byte length of this object's POSTINGS section, or 0 when the
    /// object carries none (no indexed field resolved to a dynamic column).
    pub postings_bytes: u64,
    /// Number of indexed fields that emitted a (non-capped) posting list in
    /// this object. The denominator for a per-field distinct-value average; a
    /// capped field is excluded (its term dictionary was dropped).
    pub postings_indexed_fields: u32,
    /// Sum of distinct values across every non-capped indexed field's term
    /// dictionary in this object.
    pub postings_distinct_total: u64,
    /// Largest distinct-value count of any single non-capped indexed field in
    /// this object, or 0 when no field emitted a posting list.
    pub postings_distinct_max: u32,
    /// Dynamic columns in this object (docs/log-segment-format.md "FIELD_DIR"):
    /// one per distinct attribute `(name, type)` pair that got one, and one per
    /// extracted body path. Shaped like the
    /// POSTINGS counters above: aggregate-only, no per-field label (the
    /// ADR-0044 allowlist forbids one), so a `/metrics` renderer sees a used
    /// count and, paired with `dynamic_columns_overflowed`, budget pressure
    /// without a column name ever leaving this struct.
    pub dynamic_columns_used: u32,
    /// Distinct `(name, type)` pairs that found the `max_dynamic_columns`
    /// budget full and folded into the `attrs_raw` overflow column instead of
    /// getting their own column. Nonzero exactly when a load crossed the
    /// budget, which is otherwise silent (ADR-0100 decision 1). Same
    /// aggregate-only, no-per-field-label shaping as the fields above.
    pub dynamic_columns_overflowed: u32,
    /// Declared body paths the `max_dynamic_columns` budget left without a
    /// column, so not extracted and not listed in BODY_PATHS. Always 0 under a
    /// write version that extracts none.
    pub body_paths_over_cap: u32,
    /// Records whose body starts like a JSON object and does not parse as one
    /// value, so every extracted path is null for them. Always 0 when the
    /// object extracts no path.
    pub bodies_unparsed: u64,
    /// Total nanoseconds spent building this object's bloom filters: the sum,
    /// across every block, of that block's `BloomBuilder::new` through
    /// `finish` window in the block-write loop. Excludes `write_block` /
    /// `write_block_columnar` (block assembly), POSTINGS term accumulation
    /// (which both paths run in a pass of its own ahead of that window, so a
    /// tenant with indexed fields is not charged for it here), and everything
    /// else `build_object` / `build_object_columnar` does. Paired with
    /// [`Self::bloom_blocks`], the block count the sum was taken over; no
    /// per-block distribution is kept because nothing today consumes more
    /// than the count and the sum (a future p50/max would be a reason to add
    /// one back). Only present with the `stage-timing` feature; the caller
    /// (`ravel_ingest::log_shard`) folds the pair directly into
    /// `LogStage::Bloom`'s sample count and total, nested inside (not
    /// subtracted from) the `LogStage::Encode` window that already times the
    /// whole `finish_with_stats` call (issue #1516).
    #[cfg(feature = "stage-timing")]
    pub bloom_total_ns: u64,
    /// Number of blocks [`Self::bloom_total_ns`] was summed over, one per
    /// block written (issue #1516).
    #[cfg(feature = "stage-timing")]
    pub bloom_blocks: u32,
}

/// What one encode cost, beside its [`WriteStats`]
/// ([`RlogWriter::finish_compacted_with_encode_stats`], and with the
/// `stage-timing` feature `RlogWriter::finish_with_encode_stats` and
/// `RlogWriter::finish_with_encode_stats_on`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EncodeStats {
    /// Wall time (`Instant`) of the encode split by section. A row-major
    /// writer leaves it at zero.
    pub sections: EncodeSections,
    /// [`EncodeSections::bloom_ns`] of [`Self::sections`] split by stage. It
    /// divides that section and is in no sum with the others. A row-major
    /// writer leaves it at zero.
    pub bloom_stages: BloomStages,
    /// What the object's block blooms staged, summed over its blocks.
    pub bloom: BloomStaging,
    /// The writer thread's CPU time (`ClockId::ThreadCPUTime`) split by the
    /// same sections, lapped at the same boundaries as [`Self::sections`]. A
    /// page job the writer thread ran itself is inside `page_encode_ns`; a
    /// job another thread ran is in no section, only in
    /// [`Self::page_jobs_off_thread_cpu_ns`]. A row-major writer leaves it at
    /// zero.
    #[cfg(feature = "stage-timing")]
    pub sections_cpu: EncodeSections,
    /// Page encode jobs that ran on a thread other than the writer's.
    #[cfg(feature = "stage-timing")]
    pub page_jobs_off_thread: u64,
    /// The CPU time those jobs measured on their own threads, summed. It is
    /// outside every section of [`Self::sections_cpu`].
    #[cfg(feature = "stage-timing")]
    pub page_jobs_off_thread_cpu_ns: u64,
    /// The keys the object's block blooms hashed and their token bytes, read
    /// from each block's builder just before its filter is built. The read
    /// walks the builder's staged keys inside the timed bloom region.
    #[cfg(feature = "stage-timing")]
    pub bloom_keys: crate::stage_cpu::BloomKeyTotals,
}

impl EncodeStats {
    /// Adds another encode to this sum.
    pub fn add(&mut self, o: &EncodeStats) {
        self.sections.add(&o.sections);
        self.bloom_stages.add(&o.bloom_stages);
        self.bloom.add(&o.bloom);
        #[cfg(feature = "stage-timing")]
        {
            self.sections_cpu.add(&o.sections_cpu);
            self.page_jobs_off_thread = self
                .page_jobs_off_thread
                .saturating_add(o.page_jobs_off_thread);
            self.page_jobs_off_thread_cpu_ns = self
                .page_jobs_off_thread_cpu_ns
                .saturating_add(o.page_jobs_off_thread_cpu_ns);
            self.bloom_keys.add(&o.bloom_keys);
        }
    }
}

/// The staging counts of an object's block blooms, summed over every block
/// of the object. A block has its own `BloomBuilder`, so a key present in
/// `b` blocks is staged, and hashed, `b` times.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BloomStaging {
    /// Text values of at most 64 bytes fed to the builders, those a value
    /// front cache answered included (`StagingCounts::texts`). A longer value
    /// is tokenized outside the builder's text insert and is not counted
    /// here, only by its tokens in [`Self::keys`].
    pub short_texts: u64,
    /// Keys offered to the builders (`StagingCounts::keys`): one per word
    /// token of each text value a builder tokenized, plus one per such value
    /// short enough to be inserted whole. A value the builder's value front
    /// cache answers offers none.
    pub keys: u64,
    /// Of `keys`, those a builder's key front cache answered
    /// (`StagingCounts::keys_cached`).
    pub keys_cached: u64,
    /// Probes of the builders' staged sets (`StagingCounts::probes`).
    pub probes: u64,
    /// Of `probes`, those that staged a new key (`StagingCounts::staged`).
    pub staged: u64,
    /// Keys the builders' finish hashed: each block's `staged` read when its
    /// builder is finished, which hashes every staged key once.
    pub hashed: u64,
}

impl BloomStaging {
    /// Adds one block's builder, read as its `finish` is about to run.
    fn add_block(&mut self, c: crate::bloom::StagingCounts) {
        self.short_texts += c.texts;
        self.keys += c.keys;
        self.keys_cached += c.keys_cached;
        self.probes += c.probes;
        self.staged += c.staged;
        self.hashed += c.staged;
    }

    /// Adds another object's counts to this sum.
    pub fn add(&mut self, o: &BloomStaging) {
        self.short_texts = self.short_texts.saturating_add(o.short_texts);
        self.keys = self.keys.saturating_add(o.keys);
        self.keys_cached = self.keys_cached.saturating_add(o.keys_cached);
        self.probes = self.probes.saturating_add(o.probes);
        self.staged = self.staged.saturating_add(o.staged);
        self.hashed = self.hashed.saturating_add(o.hashed);
    }
}

/// Time of one columnar encode, split by section: wall time in
/// [`EncodeStats::sections`] and, with the `stage-timing` feature, the writer
/// thread's CPU time in `EncodeStats::sections_cpu`. Every instant between the columnar
/// build's entry and its footer write is charged to exactly one field, so the
/// fields sum to that window. What sits outside it (writer construction,
/// `push_columnar`'s validation, the routing in `build`) is in no field. The
/// row path fills nothing.
///
/// The clock is read once when the build starts and once at each section
/// boundary. Nine boundaries fall inside every block's iteration, because a
/// block's column build, page encode, POSTINGS term pass and bloom run one
/// after another, and three of them divide the bloom into its stages
/// ([`BloomStages`]); none falls inside a row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EncodeSections {
    /// Stream directory merge, the per-row gather of the fixed columns out of
    /// the batches, the clustering key values, the row sort, and the block
    /// cut.
    pub sort_group_ns: u64,
    /// Dynamic column assignment, `attrs_raw`, the dictionary fast path, each
    /// block's row materialization and stamp (KEY_IDX key collection
    /// included), and the release of the per-row arrays.
    pub column_build_ns: u64,
    /// Each block's page staging, page choice and sealing, the sealing's zstd
    /// included.
    pub page_encode_ns: u64,
    /// `BlocksBuilder`: the row-group dictionary decision (its pages' sealing
    /// and zstd included) and page placement.
    pub group_layout_ns: u64,
    /// zstd of the whole-read sections: STREAM_DIR, FIELD_DIR, SKIP_IDX and
    /// PAGE_DIR.
    pub section_zstd_ns: u64,
    /// Each block's bloom build and the BLOOM section encode.
    /// [`EncodeStats::bloom_stages`] divides the wall figure by stage.
    pub bloom_ns: u64,
    /// The POSTINGS term pass, its field table, and the section encode with
    /// its own zstd.
    pub postings_ns: u64,
    /// SKIP_IDX build and encode, KEY_IDX encode and placement.
    pub skip_key_idx_ns: u64,
    /// Per-block footer and stream-range bookkeeping, STREAM_DIR, FIELD_DIR
    /// and PAGE_DIR encode, section placement, and the footer and trailer.
    pub framing_ns: u64,
}

impl EncodeSections {
    /// Every section with its field name, in declaration order.
    pub fn fields(&self) -> [(&'static str, u64); 9] {
        [
            ("sort_group_ns", self.sort_group_ns),
            ("column_build_ns", self.column_build_ns),
            ("page_encode_ns", self.page_encode_ns),
            ("group_layout_ns", self.group_layout_ns),
            ("section_zstd_ns", self.section_zstd_ns),
            ("bloom_ns", self.bloom_ns),
            ("postings_ns", self.postings_ns),
            ("skip_key_idx_ns", self.skip_key_idx_ns),
            ("framing_ns", self.framing_ns),
        ]
    }

    /// The sum of every section: the columnar build's whole window.
    pub fn total_ns(&self) -> u64 {
        self.fields()
            .iter()
            .fold(0u64, |sum, (_, ns)| sum.saturating_add(*ns))
    }

    /// Adds another encode's sections to this sum.
    pub fn add(&mut self, o: &EncodeSections) {
        let EncodeSections {
            sort_group_ns,
            column_build_ns,
            page_encode_ns,
            group_layout_ns,
            section_zstd_ns,
            bloom_ns,
            postings_ns,
            skip_key_idx_ns,
            framing_ns,
        } = *o;
        self.sort_group_ns = self.sort_group_ns.saturating_add(sort_group_ns);
        self.column_build_ns = self.column_build_ns.saturating_add(column_build_ns);
        self.page_encode_ns = self.page_encode_ns.saturating_add(page_encode_ns);
        self.group_layout_ns = self.group_layout_ns.saturating_add(group_layout_ns);
        self.section_zstd_ns = self.section_zstd_ns.saturating_add(section_zstd_ns);
        self.bloom_ns = self.bloom_ns.saturating_add(bloom_ns);
        self.postings_ns = self.postings_ns.saturating_add(postings_ns);
        self.skip_key_idx_ns = self.skip_key_idx_ns.saturating_add(skip_key_idx_ns);
        self.framing_ns = self.framing_ns.saturating_add(framing_ns);
    }
}

/// The bloom section's wall time split by stage. Each lap that is charged to
/// [`EncodeSections::bloom_ns`] is charged to exactly one stage as well, so
/// the four sum to it (short of saturation). They are a struct of their own,
/// outside [`EncodeSections::fields`] and [`EncodeSections::total_ns`], so no
/// sum over the sections counts the bloom twice.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BloomStages {
    /// Collecting each block's string cells per column, from the per-row
    /// cells and from the runs, ahead of their feed. It leaves out what the
    /// feed reads in place: bodies, severity texts and dictionary columns are
    /// not collected first. The dictionary columns' id lookup and marking
    /// share a loop with the feed, so they are in [`Self::bloom_feed_ns`].
    pub bloom_gather_ns: u64,
    /// Feeding each block's texts to its builder: the `insert_text` calls,
    /// which tokenize and stage. It also holds what surrounds them: creating
    /// the block's builder, the row loop over bodies and severity texts, the
    /// skip of a cell equal to the previous one of its column, the dictionary
    /// columns' id lookup and marking, and, for a write that has a
    /// [`BodyTokenSink`], the sink's calls up to the block's last token. It
    /// leaves out hashing the staged keys, which is in
    /// [`Self::bloom_finish_ns`].
    pub bloom_feed_ns: u64,
    /// `BloomBuilder::finish_exact` for each block, which hashes the staged
    /// keys and sizes and fills the filter, with the bookkeeping beside it:
    /// reading the staging counts, storing the entry, a sink's `end_block`
    /// and, with the `stage-timing` feature, the walk that counts
    /// `EncodeStats::bloom_keys`. It leaves out the BLOOM section encode.
    pub bloom_finish_ns: u64,
    /// `encode_rlog_bloom_section` over the object's finished filters and
    /// their release, once per object. It leaves out placing the section,
    /// which is in [`EncodeSections::framing_ns`].
    pub bloom_section_encode_ns: u64,
}

impl BloomStages {
    /// Adds another encode's stages to this sum.
    pub fn add(&mut self, o: &BloomStages) {
        let BloomStages {
            bloom_gather_ns,
            bloom_feed_ns,
            bloom_finish_ns,
            bloom_section_encode_ns,
        } = *o;
        self.bloom_gather_ns = self.bloom_gather_ns.saturating_add(bloom_gather_ns);
        self.bloom_feed_ns = self.bloom_feed_ns.saturating_add(bloom_feed_ns);
        self.bloom_finish_ns = self.bloom_finish_ns.saturating_add(bloom_finish_ns);
        self.bloom_section_encode_ns = self
            .bloom_section_encode_ns
            .saturating_add(bloom_section_encode_ns);
    }

    fn slot(&mut self, stage: BloomStage) -> &mut u64 {
        match stage {
            BloomStage::Gather => &mut self.bloom_gather_ns,
            BloomStage::Feed => &mut self.bloom_feed_ns,
            BloomStage::Finish => &mut self.bloom_finish_ns,
            BloomStage::SectionEncode => &mut self.bloom_section_encode_ns,
        }
    }
}

/// The [`BloomStages`] field a [`Section::Bloom`] lap is charged to.
#[derive(Clone, Copy, Debug)]
enum BloomStage {
    Gather,
    Feed,
    Finish,
    SectionEncode,
}

/// The section a [`SectionClock`] lap is charged to.
#[derive(Clone, Copy, Debug)]
enum Section {
    SortGroup,
    ColumnBuild,
    PageEncode,
    GroupLayout,
    Zstd,
    Bloom(BloomStage),
    Postings,
    SkipKeyIdx,
    Framing,
}

/// Whether a columnar build reads the section clock.
#[derive(Clone, Copy, Debug)]
enum SectionTiming {
    On,
    Off,
}

impl SectionTiming {
    /// The timing of an entry point that returns no [`EncodeStats`]: on only
    /// with the `stage-timing` feature.
    fn unread() -> Self {
        if cfg!(feature = "stage-timing") {
            SectionTiming::On
        } else {
            SectionTiming::Off
        }
    }
}

/// A running clock that charges the time since its previous lap to the named
/// section, so no instant is charged twice. A bloom lap is charged to its
/// [`BloomStages`] field too, which divides the section. A clock that is off
/// reads no time and charges nothing.
///
/// With the `stage-timing` feature a clock that is on also reads the
/// writer thread's CPU clock at each lap and charges it to the same section
/// of `sections_cpu`. Those reads are not counted by `clock_reads`.
struct SectionClock {
    last: Option<std::time::Instant>,
    sections: EncodeSections,
    bloom_stages: BloomStages,
    #[cfg(feature = "stage-timing")]
    last_cpu: u64,
    #[cfg(feature = "stage-timing")]
    sections_cpu: EncodeSections,
}

impl SectionClock {
    fn start(timing: SectionTiming) -> Self {
        let last = matches!(timing, SectionTiming::On).then(Self::now);
        SectionClock {
            #[cfg(feature = "stage-timing")]
            last_cpu: if last.is_some() {
                crate::stage_cpu::thread_cpu_ns()
            } else {
                0
            },
            last,
            sections: EncodeSections::default(),
            bloom_stages: BloomStages::default(),
            #[cfg(feature = "stage-timing")]
            sections_cpu: EncodeSections::default(),
        }
    }

    fn now() -> std::time::Instant {
        #[cfg(test)]
        if let Some(fake) = clock_reads::count() {
            return fake;
        }
        std::time::Instant::now()
    }

    fn lap(&mut self, section: Section) {
        let Some(last) = self.last else {
            return;
        };
        let now = Self::now();
        let ns = u64::try_from(now.duration_since(last).as_nanos()).unwrap_or(u64::MAX);
        self.last = Some(now);
        let slot = Self::slot(&mut self.sections, section);
        *slot = slot.saturating_add(ns);
        if let Section::Bloom(stage) = section {
            let slot = self.bloom_stages.slot(stage);
            *slot = slot.saturating_add(ns);
        }
        #[cfg(feature = "stage-timing")]
        {
            let cpu = crate::stage_cpu::thread_cpu_ns();
            let cpu_ns = cpu.saturating_sub(self.last_cpu);
            self.last_cpu = cpu;
            let slot = Self::slot(&mut self.sections_cpu, section);
            *slot = slot.saturating_add(cpu_ns);
        }
    }

    fn slot(s: &mut EncodeSections, section: Section) -> &mut u64 {
        match section {
            Section::SortGroup => &mut s.sort_group_ns,
            Section::ColumnBuild => &mut s.column_build_ns,
            Section::PageEncode => &mut s.page_encode_ns,
            Section::GroupLayout => &mut s.group_layout_ns,
            Section::Zstd => &mut s.section_zstd_ns,
            Section::Bloom(_) => &mut s.bloom_ns,
            Section::Postings => &mut s.postings_ns,
            Section::SkipKeyIdx => &mut s.skip_key_idx_ns,
            Section::Framing => &mut s.framing_ns,
        }
    }
}

/// A caller's executor, with the page jobs it ran off the writer's thread
/// counted as their results come back.
#[cfg(feature = "stage-timing")]
struct OffThreadPages<'e> {
    inner: &'e mut dyn PageEncodeExecutor,
    writer: std::thread::ThreadId,
    jobs: u64,
    cpu_ns: u64,
}

#[cfg(feature = "stage-timing")]
impl PageEncodeExecutor for OffThreadPages<'_> {
    fn execute(
        &mut self,
        jobs: Vec<PageEncodeJob>,
    ) -> Result<Vec<crate::block::PageEncodeDone>, LogSegError> {
        let done = self.inner.execute(jobs)?;
        for d in done.iter().filter(|d| d.thread != self.writer) {
            self.jobs = self.jobs.saturating_add(1);
            self.cpu_ns = self.cpu_ns.saturating_add(d.cpu_ns);
        }
        Ok(done)
    }
}

/// The section clock's reads on this thread, for the tests that pin how
/// many one encode makes, and a fake time for those that pin where each lap
/// is charged.
#[cfg(test)]
mod clock_reads {
    use std::cell::Cell;
    use std::time::{Duration, Instant};

    thread_local! {
        static READS: Cell<u64> = const { Cell::new(0) };
        static FAKE: Cell<Option<Instant>> = const { Cell::new(None) };
    }

    /// Fake time each `insert_text` call takes.
    pub(super) const INSERT_TEXT_NS: u64 = 1_000_000;

    /// Counts one read. With a fake time installed, moves it on by 1 ns and
    /// returns it.
    pub(super) fn count() -> Option<Instant> {
        READS.with(|c| c.set(c.get() + 1));
        advance(1);
        FAKE.with(Cell::get)
    }

    /// Runs `f` with a fake time in place of the clock on this thread.
    pub(super) fn with_fake_time<T>(f: impl FnOnce() -> T) -> T {
        FAKE.with(|c| c.set(Some(Instant::now())));
        let out = f();
        FAKE.with(|c| c.set(None));
        out
    }

    /// Moves an installed fake time on by `ns`.
    pub(super) fn advance(ns: u64) {
        FAKE.with(|c| c.set(c.get().map(|t| t + Duration::from_nanos(ns))));
    }

    pub(super) fn take() -> u64 {
        READS.with(Cell::take)
    }
}

/// The maximum byte length of a string value inserted into the bloom by exact
/// value (docs/log-segment-format.md "BLOOM"): longer values are tokenized only.
const EXACT_BLOOM_MAX: usize = 64;

/// The largest [`RlogConfig::max_dynamic_columns`] an object can carry and
/// still be read back. The writer assigns dynamic column ids
/// `FIRST_DYNAMIC_COL + idx` for `idx` in `0..max_dynamic_columns`, so the
/// largest id a config can assign is `FIRST_DYNAMIC_COL + max_dynamic_columns`
/// minus one; `decode_v4_block` refuses any page whose `column_id` exceeds
/// [`crate::block::MAX_COLUMN_ID`]. Derived from that one shared cap so the
/// writer and decoder bounds cannot drift apart.
pub(crate) const MAX_DYNAMIC_COLUMNS: u64 =
    crate::block::MAX_COLUMN_ID - FIRST_DYNAMIC_COL as u64 + 1;

impl RlogWriter {
    pub fn new(cfg: RlogConfig, identity: ObjectIdentity) -> Self {
        RlogWriter {
            cfg,
            identity,
            records: Vec::new(),
            batches: Vec::new(),
            indexed_fields: Vec::new(),
            key_index_fields: Vec::new(),
            body_paths: Vec::new(),
            key_idx_bucket_cap: KEY_IDX_BUCKET_MAX_ENTRIES,
            sort_descriptor: None,
            clustering_generation: 0,
            bloom_scope: BloomScope::All,
            token_blooms: true,
            write_version: WriteVersion::CURRENT,
            #[cfg(feature = "test-support")]
            unchecked_stream_attrs: false,
            #[cfg(test)]
            str_cell_rewrite: None,
        }
    }

    /// Emits `version` in the trailer instead of [`WriteVersion::CURRENT`]
    /// (ADR-4233 decision 2). Version 6 also puts an origin byte in every
    /// FIELD_DIR entry and is the first that holds body path columns
    /// ([`RlogWriter::with_body_paths`]); every other byte is the same for both.
    pub fn with_write_version(mut self, version: WriteVersion) -> Self {
        self.write_version = version;
        self
    }

    /// Test-only: rewrites each resolved string attribute cell of the
    /// row-major path through `f` (a `None` keeps the cell), so a test can
    /// store string cells a `LogRecord` cannot carry, such as invalid UTF-8.
    #[cfg(test)]
    pub(crate) fn with_str_cell_rewrite(mut self, f: StrCellRewrite) -> Self {
        self.str_cell_rewrite = Some(f);
        self
    }

    /// Test-only: makes [`RlogWriter::finish`] and
    /// [`RlogWriter::finish_compacted`] write a `stream_attrs` blob the reader
    /// cannot decode instead of refusing it, so a test can put such a blob in
    /// storage and exercise the reader's refusal. A blob that does not decode
    /// contributes no stream-level columns. Exists only with the
    /// `test-support` feature, which no production path may enable.
    #[cfg(feature = "test-support")]
    pub fn with_unchecked_stream_attrs(mut self) -> Self {
        self.unchecked_stream_attrs = true;
        self
    }

    /// The resource and scope pairs of one STREAM_DIR blob. A blob the reader
    /// cannot decode is refused, so the writer never stores one.
    fn stream_pairs(&self, blob: &[u8]) -> Result<Vec<(String, AttrValue)>, LogSegError> {
        #[cfg(feature = "test-support")]
        if self.unchecked_stream_attrs {
            return Ok(stream_attr_pairs(blob).unwrap_or_default());
        }
        stream_attr_pairs(blob)
    }

    /// Orders the object's records by `descriptor` and records it in the
    /// footer with `generation` (ADR-2135 decisions 1 and 2). With a
    /// descriptor, records sort by `(stream_ref, ts.div_euclid(bucket),
    /// key_1, ..., key_n, ts)`, each key read from the record's first
    /// per-record attribute of that name and declared type; a record without
    /// one sorts before every record with one. `None` keeps the
    /// `(stream_ref, ts)` order and still records `generation`, which is how
    /// a cleared key is written. The build refuses, with
    /// [`LogSegError::InvalidSortDescriptor`], a descriptor with generation 0,
    /// with no key or more than four, or with an empty or repeated key name. A
    /// key no record has a value for is accepted and orders nothing.
    pub fn with_sort_descriptor(
        mut self,
        descriptor: Option<SortDescriptor>,
        generation: u64,
    ) -> Self {
        self.sort_descriptor = descriptor;
        self.clustering_generation = generation;
        self
    }

    /// Limits BLOOM to `scope` (ADR-2135 decision 5). The default,
    /// [`BloomScope::All`], covers every string column.
    pub fn with_bloom_scope(mut self, scope: BloomScope) -> Self {
        self.bloom_scope = scope;
        self
    }

    /// Writes BLOOM with an empty covered-column list and one minimum (512-bit,
    /// empty) filter per block, staging and hashing no token, whatever the
    /// bloom scope. A reader then scans every column instead of pruning on it.
    /// For objects nothing prunes with, such as a two-level merge's scratch
    /// runs (ADR-3853 D2); tenant configuration has no value that selects it.
    pub fn without_token_blooms(mut self) -> Self {
        self.token_blooms = false;
        self
    }

    /// Configures which dynamic attribute names get a POSTINGS entry
    /// (docs/adrs/0049-rlog-postings.md decision 3: opt-in per field, never
    /// automatic). A name with no matching dynamic column in this object
    /// (never seen, or folded into `attrs_raw` overflow past the
    /// `max_dynamic_columns` budget) simply has no postings -- always-legal
    /// degradation, not an error. A separate `[Type Str]` and `[Type I64]`
    /// column sharing this name (see `field_dir_splits_types`) both get
    /// postings, since they are distinct columns.
    pub fn with_indexed_fields(mut self, fields: Vec<String>) -> Self {
        self.indexed_fields = fields;
        self
    }

    /// Configures the exact-key fields the KEY_IDX section indexes (ADR-2707
    /// decision 3): each attribute name with the key type of its declared
    /// column (`I64`, `Str` or `Bytes`), plus [`TRACE_ID_FIELD`] as `Id16` for
    /// the fixed `trace_id` column. An empty set, the default, writes no
    /// KEY_IDX. Otherwise every field is named in the section, one with no
    /// matching row with no entries, except a field one of whose buckets would
    /// hold more than [`KEY_IDX_BUCKET_MAX_ENTRIES`] entries: that field is left
    /// out of this object's section with a warning, so a probe on it declines,
    /// and the object is still written. A row contributes the field's value from
    /// its merged attribute view (the first entry per name, as `find_attr`
    /// resolves it) only when that value is of the field's type; a NULL,
    /// absent or differently typed value contributes nothing. The build
    /// refuses, with [`LogSegError::LimitExceeded`], more than 64 fields, a
    /// repeated or empty name, and `Id16` on any name but [`TRACE_ID_FIELD`]
    /// or any other key type on it.
    pub fn with_key_index_fields(mut self, fields: Vec<(String, KeyType)>) -> Self {
        self.key_index_fields = fields;
        self
    }

    /// Declares the body paths to copy out of every record's JSON body into
    /// typed columns (ADR-5699 decision 3), in the order they take column ids:
    /// before any attribute, so they meet the `max_dynamic_columns` budget
    /// first. A path past the budget gets no column and is not listed in
    /// BODY_PATHS. The stored body text is the same whatever is declared.
    ///
    /// Under a write version with no BODY_PATHS (version 5) the declaration does
    /// nothing: no body is read and the object's bytes are those of a writer
    /// given no paths.
    ///
    /// A column gets a NumStat, POSTINGS and KEY_IDX by the rules of an
    /// attribute column of its type. BLOOM covers a `Str` one under
    /// [`BloomScope::All`] only, as it does a declared attribute. The build
    /// refuses, with [`LogSegError::LimitExceeded`], a path that is empty or has
    /// an empty key, a `(path, type)` given twice, a path given a key index
    /// under two types, a key index on a `Bool` path, and key-indexed paths that
    /// take KEY_IDX past its field count or name length.
    pub fn with_body_paths(mut self, paths: Vec<BodyPathColumn>) -> Self {
        self.body_paths = paths;
        self
    }

    /// The body path columns and the KEY_IDX plan of this build. An attribute
    /// key field under the prefix of a body path's name is left out of an object
    /// that can hold body paths, because KEY_IDX could not tell the two apart.
    fn body_and_key_plans(&self) -> Result<(BodyColumns, Option<KeyIndexPlan>), LogSegError> {
        if !has_body_paths(self.write_version.number()) {
            let body = BodyColumns::new(&[], 0)?;
            return Ok((body, KeyIndexPlan::new(&self.key_index_fields, &[])?));
        }
        let mut body = BodyColumns::new(&self.body_paths, self.cfg.max_dynamic_columns)?;
        let attrs: Vec<(String, KeyType)> = self
            .key_index_fields
            .iter()
            .filter(|(name, _)| !is_reserved_key_name(name))
            .cloned()
            .collect();
        let plan = KeyIndexPlan::new(&attrs, &body.key_fields())?;
        if let Some(plan) = &plan {
            body.bind_key_fields(plan);
        }
        Ok((body, plan))
    }

    /// Buffers one record.
    pub fn push(&mut self, rec: LogRecord) -> Result<(), LogSegError> {
        if !self.batches.is_empty() {
            return Err(LogSegError::LimitExceeded(
                "row-major push into a columnar writer".into(),
            ));
        }
        self.records.push(rec);
        Ok(())
    }

    /// Buffers one columnar batch (ADR-0109). Appending more than one batch into
    /// one object is supported: the distinct dynamic-column union and the
    /// STREAM_DIR merge span every appended batch, exactly as the row path's
    /// span every `push`. A writer that has already taken a row-major `push`
    /// refuses this (decision 5: a buffer is columnar or row, never both).
    pub fn push_columnar(&mut self, batch: ColumnarLogBatch) -> Result<(), LogSegError> {
        self.refuse_row_major()?;
        self.push_runs(RunLogBatch::from_cells(batch)?)
    }

    /// Buffers one run-form batch (ADR-3853, run-space input amendment). The
    /// object is the one [`RlogWriter::push_columnar`] of
    /// [`RunLogBatch::to_columnar`] writes, byte for byte; `push_columnar(b)`
    /// is this call on [`RunLogBatch::from_cells`]`(b)`. A writer that has
    /// already taken a row-major `push` refuses this.
    pub fn push_runs(&mut self, batch: RunLogBatch) -> Result<(), LogSegError> {
        self.refuse_row_major()?;
        if batch.num_rows() > 0 {
            self.batches.push(batch);
        }
        Ok(())
    }

    fn refuse_row_major(&self) -> Result<(), LogSegError> {
        if !self.records.is_empty() {
            return Err(LogSegError::LimitExceeded(
                "columnar push into a row-major writer".into(),
            ));
        }
        Ok(())
    }

    /// Produces the whole object as an L0 flush object: the compaction-identity
    /// fields are stamped at their L0 sentinels (`level = 0`, empty
    /// `input_set_hash`, `part_index = 0`). Empty input is rejected: the flush
    /// layer never writes empty objects (matches RSEG's zero-sample rule).
    pub fn finish(self) -> Result<Vec<u8>, LogSegError> {
        self.finish_with_stats().map(|(bytes, _)| bytes)
    }

    /// Like [`RlogWriter::finish`], but also returns counters
    /// ([`WriteStats`]) not otherwise recoverable from the object bytes.
    pub fn finish_with_stats(self) -> Result<(Vec<u8>, WriteStats), LogSegError> {
        let layout = self.layout();
        let timing = SectionTiming::unread();
        self.build(0, Vec::new(), 0, layout, BlockEncoder::Inline, timing)
            .map(|(bytes, stats, _)| (bytes, stats))
    }

    /// Like [`RlogWriter::finish`], but each block's column pages are sealed by
    /// [`PageEncodeJob`]s handed to `executor`, once per block (ADR-3492
    /// decision 7). The object's bytes equal [`RlogWriter::finish`]'s whatever
    /// threads the executor uses and whatever order it returns results in.
    pub fn finish_on(self, executor: &mut dyn PageEncodeExecutor) -> Result<Vec<u8>, LogSegError> {
        self.finish_with_stats_on(executor).map(|(bytes, _)| bytes)
    }

    /// Like [`RlogWriter::finish_with_stats`], with the page encode of
    /// [`RlogWriter::finish_on`].
    pub fn finish_with_stats_on(
        self,
        executor: &mut dyn PageEncodeExecutor,
    ) -> Result<(Vec<u8>, WriteStats), LogSegError> {
        let layout = self.layout();
        let timing = SectionTiming::unread();
        self.build(
            0,
            Vec::new(),
            0,
            layout,
            BlockEncoder::Jobs(executor),
            timing,
        )
        .map(|(bytes, stats, _)| (bytes, stats))
    }

    /// Like [`RlogWriter::finish_with_stats`], plus what the encode cost
    /// ([`EncodeStats`]): wall and writer-thread CPU time by section, and the
    /// blooms' staging counts. The bytes are those of [`RlogWriter::finish`].
    #[cfg(feature = "stage-timing")]
    pub fn finish_with_encode_stats(
        self,
    ) -> Result<(Vec<u8>, WriteStats, EncodeStats), LogSegError> {
        let layout = self.layout();
        let timing = SectionTiming::unread();
        self.build(0, Vec::new(), 0, layout, BlockEncoder::Inline, timing)
    }

    /// Like [`RlogWriter::finish_with_encode_stats`], with the page encode of
    /// [`RlogWriter::finish_on`]. A page job `executor` ran on a thread other
    /// than this one is counted in [`EncodeStats::page_jobs_off_thread`] and
    /// its CPU in [`EncodeStats::page_jobs_off_thread_cpu_ns`]; a job run on
    /// this thread is already inside the `page_encode_ns` CPU section.
    #[cfg(feature = "stage-timing")]
    pub fn finish_with_encode_stats_on(
        self,
        executor: &mut dyn PageEncodeExecutor,
    ) -> Result<(Vec<u8>, WriteStats, EncodeStats), LogSegError> {
        let layout = self.layout();
        let timing = SectionTiming::unread();
        let mut counted = OffThreadPages {
            inner: executor,
            writer: std::thread::current().id(),
            jobs: 0,
            cpu_ns: 0,
        };
        let (bytes, stats, mut encode) = self.build(
            0,
            Vec::new(),
            0,
            layout,
            BlockEncoder::Jobs(&mut counted),
            timing,
        )?;
        encode.page_jobs_off_thread = counted.jobs;
        encode.page_jobs_off_thread_cpu_ns = counted.cpu_ns;
        Ok((bytes, stats, encode))
    }

    /// The row-group layout this writer's configuration asks for.
    fn layout(&self) -> Layout {
        Layout {
            group_target_blocks: self.cfg.group_target_blocks,
            zstd_level: self.cfg.zstd_level,
            dict_budget: self.cfg.block_max_bytes,
        }
    }

    /// Routes to the row or columnar build pipeline. A writer is one or the
    /// other for its lifetime (ADR-0109 decision 5), and both produce the same
    /// bytes for the same records. `timing` reaches a columnar build only.
    fn build(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
        layout: Layout,
        encoder: BlockEncoder<'_>,
        timing: SectionTiming,
    ) -> Result<(Vec<u8>, WriteStats, EncodeStats), LogSegError> {
        self.build_with_sink(
            level,
            input_set_hash,
            part_index,
            layout,
            encoder,
            timing,
            None,
        )
    }

    /// [`Self::build`], handing each row's body tokens to `sink` when one is
    /// given ([`BodyTokenSink`]).
    #[allow(clippy::too_many_arguments)]
    fn build_with_sink(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
        layout: Layout,
        encoder: BlockEncoder<'_>,
        timing: SectionTiming,
        sink: Option<&mut dyn BodyTokenSink>,
    ) -> Result<(Vec<u8>, WriteStats, EncodeStats), LogSegError> {
        // A config whose dynamic-column budget could assign an id past the
        // decoder's cap writes objects that cannot be read back. Refuse it here,
        // before any column is assigned, against the same shared cap the decoder
        // enforces ([`MAX_DYNAMIC_COLUMNS`]), rather than letting the mismatch
        // surface at read time as an object nothing can decode.
        if self.cfg.max_dynamic_columns as u64 > MAX_DYNAMIC_COLUMNS {
            return Err(LogSegError::LimitExceeded(format!(
                "max_dynamic_columns {} exceeds {MAX_DYNAMIC_COLUMNS}, the most the decoder can read back",
                self.cfg.max_dynamic_columns
            )));
        }
        let cluster = cluster_order(self.sort_descriptor.as_ref(), self.clustering_generation)?;
        if !self.batches.is_empty() {
            return self.build_object_columnar(
                level,
                input_set_hash,
                part_index,
                layout,
                cluster,
                encoder,
                timing,
                sink,
            );
        }
        self.build_object(
            level,
            input_set_hash,
            part_index,
            layout,
            cluster,
            encoder,
            sink,
        )
    }

    /// Produces the whole object as an L1 compacted part, stamping the caller's
    /// compaction identity (`level`, `input_set_hash`, `part_index`) into the
    /// footer instead of the L0 sentinels (ADR-0032). Every other byte is
    /// produced by the exact same pipeline as [`RlogWriter::finish`]: the two
    /// share [`RlogWriter::build_object`], so the STREAM_DIR / FIELD_DIR /
    /// BLOCKS / SKIP_IDX / BLOOM encoding (including the dynamic-column cap and
    /// `attrs_raw` overflow rule) cannot drift between an L0 write and an L1
    /// merge. The compactor (`ravel-maintain`) is the only caller.
    ///
    /// `input_set_hash` is the compaction's canonical input-set hash (the same
    /// bytes the [`ravel_proto::logseg::v1::LogFooter`] and the
    /// `CompactionRecord` carry); `level` is 1 for an L1 part and `part_index`
    /// is the part's ordinal within one compaction output. Empty input is
    /// rejected exactly as [`RlogWriter::finish`] rejects it.
    pub fn finish_compacted(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
    ) -> Result<Vec<u8>, LogSegError> {
        self.finish_compacted_with_stats(level, input_set_hash, part_index)
            .map(|(bytes, _)| bytes)
    }

    /// Like [`RlogWriter::finish_compacted`], but also returns counters
    /// ([`WriteStats`]) not otherwise recoverable from the object bytes.
    pub fn finish_compacted_with_stats(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
    ) -> Result<(Vec<u8>, WriteStats), LogSegError> {
        let layout = self.layout();
        self.build(
            level,
            input_set_hash,
            part_index,
            layout,
            BlockEncoder::Inline,
            SectionTiming::unread(),
        )
        .map(|(bytes, stats, _)| (bytes, stats))
    }

    /// [`RlogWriter::finish_compacted_with_stats`] that hands every row's body
    /// tokens to `sink` ([`BodyTokenSink`]). The object's bytes are those of
    /// `finish_compacted_with_stats`.
    pub fn finish_compacted_with_token_sink(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
        sink: &mut dyn BodyTokenSink,
    ) -> Result<(Vec<u8>, WriteStats), LogSegError> {
        let layout = self.layout();
        self.build_with_sink(
            level,
            input_set_hash,
            part_index,
            layout,
            BlockEncoder::Inline,
            SectionTiming::unread(),
            Some(sink),
        )
        .map(|(bytes, stats, _)| (bytes, stats))
    }

    /// Like [`RlogWriter::finish_compacted_with_stats`], plus what the encode
    /// cost ([`EncodeStats`]): its wall time split by section, which a
    /// columnar writer times here in every build, and its blooms' staging
    /// counts. The bytes are those of [`RlogWriter::finish_compacted`].
    pub fn finish_compacted_with_encode_stats(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
    ) -> Result<(Vec<u8>, WriteStats, EncodeStats), LogSegError> {
        let layout = self.layout();
        self.build(
            level,
            input_set_hash,
            part_index,
            layout,
            BlockEncoder::Inline,
            SectionTiming::On,
        )
    }

    /// [`RlogWriter::finish_compacted_with_encode_stats`], returning the
    /// sections alone. A row-major writer returns every section at zero.
    #[cfg(feature = "stage-timing")]
    pub fn finish_compacted_with_sections(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
    ) -> Result<(Vec<u8>, WriteStats, EncodeSections), LogSegError> {
        self.finish_compacted_with_encode_stats(level, input_set_hash, part_index)
            .map(|(bytes, stats, encode)| (bytes, stats, encode.sections))
    }

    /// The shared object-building pipeline behind [`RlogWriter::finish`] and
    /// [`RlogWriter::finish_compacted`]. The only inputs that vary between the
    /// two are the footer's compaction-identity fields; every section is built
    /// identically, so identical records plus identical identity yield
    /// byte-identical output regardless of which entry point was used.
    #[allow(clippy::too_many_arguments)]
    fn build_object(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
        layout: Layout,
        cluster: Option<ClusterOrder>,
        mut encoder: BlockEncoder<'_>,
        mut sink: Option<&mut dyn BodyTokenSink>,
    ) -> Result<(Vec<u8>, WriteStats, EncodeStats), LogSegError> {
        if self.records.is_empty() {
            return Err(LogSegError::LimitExceeded("empty object".into()));
        }

        // Stream directory: distinct ids, sorted, each with the canonical
        // resource+scope blob from the first record seen for it. The dense ref
        // is the ordinal. A second record claiming the same id with different
        // `stream_attrs` bytes has no truthful blob, so the whole object is
        // refused rather than silently keeping the first.
        let mut streams: BTreeMap<LogStreamId, &[u8]> = BTreeMap::new();
        for r in &self.records {
            match streams.entry(r.stream_id) {
                Entry::Vacant(slot) => {
                    slot.insert(r.stream_attrs.as_slice());
                }
                Entry::Occupied(slot) => {
                    if *slot.get() != r.stream_attrs.as_slice() {
                        return Err(LogSegError::InconsistentStreamAttrs(format!(
                            "stream {} carries two different stream_attrs blobs ({} and {} bytes)",
                            r.stream_id.to_hex(),
                            slot.get().len(),
                            r.stream_attrs.len(),
                        )));
                    }
                }
            }
        }
        let sorted_ids: Vec<LogStreamId> = streams.keys().copied().collect();

        // Each clustering key's value per record, in push order, read off the
        // per-record layer only (ADR-2135 decision 1).
        let key_values: Vec<Vec<Option<KeyValue>>> = match &cluster {
            None => Vec::new(),
            Some(order) => order
                .keys
                .iter()
                .map(|(name, ty)| {
                    self.records
                        .iter()
                        .map(|r| record_key_value(&r.attrs, name, *ty))
                        .collect()
                })
                .collect(),
        };

        // The caller's indexed-field list (docs/adrs/0049-rlog-postings.md
        // decision 3: opt-in per field). Resolved before column assignment
        // because an indexed field that appears only at stream (resource/scope)
        // level still gets a dynamic column below, so its
        // merged-view postings have a column_id to key by.
        let indexed_names: std::collections::HashSet<&str> =
            self.indexed_fields.iter().map(String::as_str).collect();
        // The tenant's exact-key fields (ADR-2707 decision 3). Their names are
        // tracked through the stamp like any other merged-view name, but get no
        // dynamic column of their own, so declaring one changes no other
        // section's bytes.
        let (mut body_columns, mut key_plan) = self.body_and_key_plans()?;
        let key_names: std::collections::HashSet<&str> = self
            .key_index_fields
            .iter()
            .map(|(name, _)| name.as_str())
            .filter(|name| {
                key_plan
                    .as_ref()
                    .is_some_and(|p| p.attr_field(name).is_some())
            })
            .collect();

        // Dynamic column assignment: distinct (name, type) sorted by
        // (name bytes, type), reordered by `chunk_order`, the first
        // `max_dynamic_columns` get columns.
        let mut distinct: BTreeSet<(String, u8)> = BTreeSet::new();
        for r in &self.records {
            for (k, v) in &r.attrs {
                let (ty, _) = resolve_value(v);
                distinct.insert((k.clone(), ty.to_u8()));
            }
        }
        // Stream-level-only columns. A key that is resource- or scope-level
        // across the whole object and per-record on no record gets no column
        // from the per-record loop above, yet `service.name` on the resource is
        // the ordinary OTLP shape. Two kinds of key get one anyway:
        //
        // - Indexed keys (ADR-0049 amendment), so the stamp can key their
        //   merged-view postings by a column.
        // - Numeric keys (I64, F64, Bool), so the stamp has a column to key
        //   their NumStat by. Without it a name only ever resolved off the
        //   stream layer gets no column, drops out of
        //   `numstat_names`, and so gets no stat anywhere -- and a query
        //   ranging on the declared column then scans every block instead of
        //   pruning on bounds the writer could have written. Restricting this
        //   to numeric types is what keeps it cheap: a string resource key
        //   feeds no stat, so it still only takes a column when it is indexed.
        //
        // The column is a POSTINGS/stat KEY, not a materialized per-record
        // value: no row writes a value to it (`resolve_row` populates `columns`
        // from `r.attrs` only), so it stays all-null in every value page --
        // `stage_column` in fact emits no page at all for a wholly absent
        // column, so it costs zero BLOCKS bytes. The reader's `equals` on a
        // `FieldSel::Attr` therefore still reads only the per-record layer and
        // returns false for a value that lives solely in the resource blob --
        // the exact channel stays a strict per-record predicate, distinct from
        // the prune channel that probes these postings
        // (docs/log-segment-format.md "FIELD_DIR"). These count against the same
        // `max_dynamic_columns` budget as any dynamic column: they occupy a real
        // FIELD_DIR entry. A key that cannot fit degrades to bloom + exact scan
        // for postings, and to no stat for NumStat -- an absent stat is "no
        // information" and prunes nothing, always legal (decision 5). Decoding
        // `stream_attrs` can fail on a corrupt blob; that is propagated rather
        // than silently under-indexing.
        for blob in streams.values() {
            for (k, v) in self.stream_pairs(blob)? {
                let (ty, _) = resolve_value(&v);
                if stream_level_column_eligible(k.as_str(), ty, &indexed_names) {
                    distinct.insert((k, ty.to_u8()));
                }
            }
        }
        // Both budget numbers are known here without a second pass over the
        // records: `distinct` holds every distinct `(name, type)` pair, and the
        // loop below gives the first `max_dynamic_columns` of them a column. The
        // used count is what `columns` ends with; the overflow is the rest, the
        // pairs that fold into `attrs_raw` (docs/adrs/0100 decision 1).
        let distinct_total = distinct.len();
        let mut column_of: ColumnIndex = HashMap::new();
        // The body paths' columns, then the attributes'. Only the attributes
        // are known by name here: `column_of` never holds a body path.
        let mut columns: Vec<(String, FieldType, u32)> = body_columns.columns().collect();
        for (idx, (name, ty_byte)) in dynamic_column_order(distinct, self.cfg.chunk_order)
            .into_iter()
            .enumerate()
        {
            let idx = body_columns.len() + idx;
            if idx >= self.cfg.max_dynamic_columns {
                break;
            }
            let column_id = FIRST_DYNAMIC_COL + idx as u32;
            let ty = FieldType::from_u8(ty_byte).unwrap_or(FieldType::Bytes);
            column_of
                .entry(ty_byte)
                .or_default()
                .insert(name.clone(), column_id);
            columns.push((name, ty, column_id));
        }
        let dynamic_columns_used = columns.len() as u32;
        let attr_columns = columns.get(body_columns.len()..).unwrap_or(&[]);
        let dynamic_columns_overflowed = distinct_total.saturating_sub(attr_columns.len()) as u32;
        let ty_of_column: FastMap<u32, FieldType> =
            columns.iter().map(|(_, ty, id)| (*id, *ty)).collect();

        // Attribute names carrying at least one NumStat-eligible column
        // (I64/F64/Bool: the types `write_block` writes a stat for). Every row's
        // merged-view value for these names has to be resolved so a block's
        // stats bound the merged view rather than the raw columnar occurrences
        // (ADR-0095 decision 1). Scoped to these names, not every attribute in
        // the record: the winner maps are built per row in the hot
        // `resolve_row` loop, and this set is small (one name per numeric
        // column, typically a handful) where "every attribute" is unbounded.
        //
        // Derived from `columns`, so a name in this set always has a column
        // already. That includes a name that appears *only* at stream level:
        // the allocation loop above gives every numeric-typed stream-level key
        // a column precisely so it lands here and gets a stat, the same way an
        // indexed one gets a column to key its postings by. A name still drops
        // out when it overflows `max_dynamic_columns`; then no stat is written
        // for it anywhere, and an absent stat is "no information" (no prune),
        // not an under-bound.
        let numstat_names: std::collections::HashSet<&str> = attr_columns
            .iter()
            .filter(|(_, ty, _)| matches!(ty, FieldType::I64 | FieldType::F64 | FieldType::Bool))
            .map(|(name, _, _)| name.as_str())
            .collect();

        // Columns whose name is in the caller's indexed-field list get postings.
        // A name past the dynamic-column budget above has no matching column_id
        // here, so it has no postings -- legal degradation, not an error.
        let indexed_column_ids: BTreeSet<u32> = attr_columns
            .iter()
            .filter(|(name, _, _)| indexed_names.contains(name.as_str()))
            .map(|(_, _, cid)| *cid)
            .chain(body_columns.posting_ids())
            .collect();
        let (bloom_covered, bloom_skip) = bloom_coverage(
            &columns,
            body_columns.len(),
            &self.bloom_scope,
            self.token_blooms,
        );

        // Tracked names (indexed union numstat), interned once into a flat table
        // so a record's tracked occurrences key by a small slot index instead of
        // a fresh `String` and `BTreeMap` node per cell (#682, #1135). The
        // columnar path interns the same set the same way, so both stamp through
        // one implementation.
        let (tracked_names, tracked_slot) =
            intern_tracked_names(&indexed_names, &numstat_names, &key_names);
        let stamp_index = StampIndex::build(
            &tracked_names,
            &indexed_names,
            &numstat_names,
            key_plan.as_ref(),
            &column_of,
        );

        // Each stream's resource and scope pairs, restricted to the tracked names
        // (`indexed_names` union `numstat_names`) and resolved to
        // `(type byte, value)`. This is the seed of every record's merged-view
        // resolution ([`StampScratch::finish`]), which both POSTINGS and the
        // SKIP_IDX NumStats are projections of. Decoded once per stream, not once
        // per record: a stream's blob is byte-identical across its records (the
        // check above refuses an object where it is not), so the per-record decode
        // would repeat the same work. Skipped entirely when nothing is tracked.
        // A corrupt blob fails the write rather than silently dropping
        // stream-level values, since an under-populated posting list or an
        // under-bounded stat would prune a block a merged-view query needs.
        let mut stream_seeds: HashMap<LogStreamId, StreamSeed> = HashMap::new();
        if !tracked_names.is_empty() {
            for (id, blob) in &streams {
                let seed =
                    StreamSeed::build(self.stream_pairs(blob)?, &tracked_slot, stamp_index.slots());
                stream_seeds.insert(*id, seed);
            }
        }

        // Resolve every record into storage form, then sort into the object's row order.
        // `resolve_row` also computes each row's merged-view POSTINGS terms and
        // its per-name NumStat winners, both read off the one resolved merged
        // view seeded from `stream_seeds`. One scratch serves every record: it is
        // cleared per record, never rebuilt (#1135).
        let mut stamp = StampScratch::default();
        stamp.prepare(stamp_index.slots());
        let mut rows: Vec<ResolvedRow> = Vec::with_capacity(self.records.len());
        // Each row's KEY_IDX pairs, parallel to `rows`; empty when no field is
        // declared.
        let mut row_keys: Vec<Vec<(u32, Key8)>> = Vec::new();
        for r in &self.records {
            let mut body_row = BodyRow::default();
            body_columns.read_row(&r.body, &mut body_row);
            let mut keys = body_row.keys;
            let mut row = resolve_row(
                r,
                &sorted_ids,
                &column_of,
                &tracked_slot,
                &stamp_index,
                &stream_seeds,
                &mut stamp,
                &mut keys,
            )?;
            // Body path ids are below every attribute's.
            if !body_row.columns.is_empty() {
                // Sized exactly: every row of the object is live at once.
                let mut columns = Vec::with_capacity(body_row.columns.len() + row.columns.len());
                columns.append(&mut body_row.columns);
                columns.append(&mut row.columns);
                row.columns = columns;
                row.indexed_terms.append(&mut body_row.indexed);
                row.stat_winners.append(&mut body_row.stat);
            }
            rows.push(row);
            if key_plan.is_some() {
                row_keys.push(keys);
            }
        }
        #[cfg(test)]
        if let Some(f) = self.str_cell_rewrite {
            for row in &mut rows {
                for (_, v) in &mut row.columns {
                    if let ColumnValue::Str(b) = v
                        && let Some(nb) = f(b)
                    {
                        *b = nb;
                    }
                }
            }
        }
        // Last read: every record resolved against its stream's seed above,
        // through the one stamp scratch.
        drop(stream_seeds);
        drop(stamp);
        match &cluster {
            None if key_plan.is_none() => rows.sort_by(|a, b| {
                a.stream_ref
                    .cmp(&b.stream_ref)
                    .then_with(|| a.ts_ns.cmp(&b.ts_ns))
            }),
            None => {
                // The same stable order as the sort above, applied to the
                // rows and their KEY_IDX pairs alike.
                let mut perm: Vec<usize> = (0..rows.len()).collect();
                perm.sort_by(|&a, &b| {
                    rows[a]
                        .stream_ref
                        .cmp(&rows[b].stream_ref)
                        .then_with(|| rows[a].ts_ns.cmp(&rows[b].ts_ns))
                });
                rows = permute(rows, &perm)?;
                row_keys = permute(row_keys, &perm)?;
            }
            Some(order) => {
                let stream_refs: Vec<u32> = rows.iter().map(|r| r.stream_ref).collect();
                let ts: Vec<i64> = rows.iter().map(|r| r.ts_ns).collect();
                let perm = clustered_permutation(order, &stream_refs, &ts, &key_values);
                rows = permute(rows, &perm)?;
                if key_plan.is_some() {
                    row_keys = permute(row_keys, &perm)?;
                }
            }
        }
        // Last read of the clustering key values.
        drop(key_values);

        // Chunk into blocks by record target and an estimated byte cap.
        let block_spans = chunk_blocks(&rows, &self.cfg);

        // Per-column present/blocks accounting for FIELD_DIR.
        let mut col_present: FastMap<u32, u64> = FastMap::default();
        let mut col_blocks: FastMap<u32, u32> = FastMap::default();
        // Per-stream block range.
        let mut first_blk: FastMap<u32, u32> = FastMap::default();
        let mut last_blk: FastMap<u32, u32> = FastMap::default();

        let mut blocks = BlocksBuilder::new(layout);
        let mut bloom_entries: Vec<Vec<u8>> = Vec::new();
        let mut bloom_staging = BloomStaging::default();
        #[cfg(feature = "stage-timing")]
        let mut bloom_total_ns: u64 = 0;
        #[cfg(feature = "stage-timing")]
        let mut bloom_blocks: u32 = 0;
        #[cfg(feature = "stage-timing")]
        let mut bloom_keys = crate::stage_cpu::BloomKeyTotals::default();

        // POSTINGS accumulation: per indexed column, term -> sorted block
        // indices. `BTreeMap`/`BTreeSet` throughout, never `HashMap`, so
        // output stays byte-identical for identical input (the same
        // determinism rule as everything else in this pipeline).
        let mut postings_terms: BTreeMap<u32, BTreeMap<Vec<u8>, BTreeSet<u32>>> = BTreeMap::new();
        let mut postings_capped: BTreeSet<u32> = BTreeSet::new();

        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut min_obs = i64::MAX;
        let mut max_obs = i64::MIN;

        for (blk_idx, span) in block_spans.iter().enumerate() {
            let block_rows = &rows[span.clone()];
            let blk_idx_u32 = blk_idx as u32;

            if let Some(plan) = key_plan.as_mut() {
                for (row, keys) in block_rows.iter().zip(&row_keys[span.clone()]) {
                    for &(field, key8) in keys {
                        plan.push(field, key8);
                    }
                    plan.push_trace(row.trace_id.as_ref().map(|t| &t[..]));
                }
                plan.seal_block(blk_idx_u32);
            }

            // Columns present in this block, ascending by id.
            let mut present_cols: BTreeSet<u32> = BTreeSet::new();
            for row in block_rows {
                for (cid, _) in &row.columns {
                    present_cols.insert(*cid);
                }
            }
            // Columns this block gets a plan for, which is a superset of
            // `present_cols`: every column some row of this block resolves a
            // NumStat winner for is planned too, even when no row of the block
            // carries a per-record occurrence of it (a name every row here
            // resolves off its resource or scope). Without that, such a block
            // gets no stat at all for the column, and `merge_stats` folds only
            // children that carry one -- so the level-1 group summary would
            // bound the group over its other blocks alone and silently drop
            // this block's real resolved values from min/max/null_count
            // (ADR-0095 decision 2: a stat bounds what a reader materializes,
            // and level 1 has to bound the whole group, not the part of it that
            // happened to have record-level occurrences).
            //
            // A stat-only column adds no bytes to the block: `write_block`
            // stages an all-absent column's pages through `stage_column`, which
            // returns before pushing anything when no row is present. It only
            // adds the (null-only or stream-resolved) NumStat the plan asks
            // for. The FIELD_DIR accounting below deliberately stays on the
            // narrower `present_cols`: a column with no value page must not
            // count as a block the column appears in.
            let mut plan_cols: BTreeSet<u32> = present_cols.clone();
            for row in block_rows {
                for (cid, _) in &row.stat_winners {
                    plan_cols.insert(*cid);
                }
            }
            let plans: Vec<ColumnPlan> = plan_cols
                .iter()
                .map(|cid| ColumnPlan {
                    column_id: *cid,
                    ty: ty_of_column[cid],
                })
                .collect();

            let out = encoder.rows(
                block_rows,
                &plans,
                self.cfg.zstd_level,
                self.cfg.page_choice,
            )?;

            // POSTINGS: index each row's merged-view values (resource +
            // scope + per-record, the record winning on a key collision),
            // precomputed in `resolve_row` as `indexed_terms`. That view is
            // what SQL's `attrs` column exposes, so a v2 posting list
            // answers the merged-view query directly
            // (docs/adrs/0049-rlog-postings.md amendment 2026-08-03).
            // `indexed_terms` only ever names indexed columns, so no
            // `indexed_column_ids` check is needed here; the per-field
            // distinct-value cap (decision 4) now counts merged values.
            //
            // This runs in its own pass ahead of the timed bloom region
            // below, never inside it: `bloom_total_ns` reports bloom
            // construction alone, and a tenant with indexed fields would
            // otherwise see term accounting charged to bloom (issue #1516).
            // The split is unconditional (no `stage-timing` gate), so every
            // build traverses `block_rows` twice per block where it traversed
            // it once before this pass existed, including a tenant with no
            // indexed fields, whose added pass iterates an empty
            // `row.indexed_terms` per row and does nothing. Not yet measured
            // against the #1511 profile to know whether that second
            // traversal is within noise; flagged rather than guessed.
            for row in block_rows {
                for (cid, v) in &row.indexed_terms {
                    if postings_capped.contains(cid) {
                        continue;
                    }
                    let field_map = postings_terms.entry(*cid).or_default();
                    field_map
                        .entry(term_key(v))
                        .or_default()
                        .insert(blk_idx_u32);
                    if field_map.len() > self.cfg.postings_max_distinct {
                        postings_terms.remove(cid);
                        postings_capped.insert(*cid);
                    }
                }
            }

            // Bloom over body, severity_text, and string columns.
            #[cfg(feature = "stage-timing")]
            let bloom_start = std::time::Instant::now();
            let mut builder = BloomBuilder::new(self.cfg.bloom_seed);
            if let Some(s) = sink.as_deref_mut() {
                s.begin_block();
            }
            if self.token_blooms || sink.is_some() {
                for row in block_rows {
                    let body = row.body.as_str();
                    match (self.token_blooms, sink.as_deref_mut()) {
                        (true, None) => builder.insert_text_str(COL_BODY, body, EXACT_BLOOM_MAX),
                        (true, Some(s)) => {
                            s.begin_row();
                            builder.insert_text_str_sink(COL_BODY, body, EXACT_BLOOM_MAX, s);
                        }
                        // No bloom to share the tokenization with: tokenize
                        // the body once for the sink alone.
                        (false, Some(s)) => {
                            s.begin_row();
                            crate::tokenizer::for_each_token(body, |tok| s.token(tok));
                        }
                        (false, None) => {}
                    }
                    if !self.token_blooms {
                        continue;
                    }
                    builder.insert_text_str(COL_SEVERITY_TEXT, &row.severity_text, EXACT_BLOOM_MAX);
                    for (cid, v) in &row.columns {
                        if let ColumnValue::Str(bytes) = v
                            && bloom_skip.binary_search(cid).is_err()
                        {
                            insert_text(&mut builder, *cid, bytes);
                        }
                    }
                }
            }
            if let Some(s) = sink.as_deref_mut() {
                s.end_block();
            }
            bloom_probe::record(&builder);
            bloom_staging.add_block(builder.staging_counts());
            #[cfg(feature = "stage-timing")]
            bloom_keys.add_block(&builder);
            bloom_entries.push(builder.finish_exact());
            #[cfg(feature = "stage-timing")]
            {
                bloom_total_ns +=
                    u64::try_from(bloom_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                bloom_blocks += 1;
            }

            // Accounting.
            for row in block_rows {
                min_ts = min_ts.min(row.ts_ns);
                max_ts = max_ts.max(row.ts_ns);
                min_obs = min_obs.min(row.observed_ts_ns);
                max_obs = max_obs.max(row.observed_ts_ns);
                first_blk.entry(row.stream_ref).or_insert(blk_idx_u32);
                last_blk.insert(row.stream_ref, blk_idx_u32);
            }
            for cid in &present_cols {
                *col_blocks.entry(*cid).or_insert(0) += 1;
            }
            for row in block_rows {
                for (cid, _) in &row.columns {
                    *col_present.entry(*cid).or_insert(0) += 1;
                }
            }

            blocks.push(out);
        }

        // Block accounting is done; everything from here only needs the row
        // count (FIELD_DIR null counts below, the footer's `record_count`).
        let record_count = rows.len() as u64;
        drop(rows);
        drop(row_keys);

        // STREAM_DIR, encoded directly from the blobs `streams` already
        // borrows from `self.records` (ADR-2467 decision 5): no owned
        // `StreamEntry` is built, and the directory bytes are produced right
        // before the section is written.
        let total_blocks = block_spans.len() as u32;
        let stream_dir_entries: Vec<BorrowedStreamEntry<'_>> = streams
            .iter()
            .enumerate()
            .map(|(i, (id, blob))| {
                let r = i as u32;
                BorrowedStreamEntry {
                    stream_id: *id,
                    blob,
                    first_blk: first_blk.get(&r).copied().unwrap_or(0),
                    last_blk: last_blk
                        .get(&r)
                        .copied()
                        .unwrap_or(total_blocks.saturating_sub(1)),
                }
            })
            .collect();
        // Last read of the per-stream block-range maps and of `streams`
        // itself: `stream_dir_entries` holds plain `&[u8]` copies borrowed
        // from `self.records`, not from the `streams` map container.
        drop(first_blk);
        drop(last_blk);
        drop(streams);

        // FIELD_DIR: one entry per in-budget column, sorted by (origin, name,
        // type).
        let field_entries: Vec<FieldEntry> = columns
            .iter()
            .enumerate()
            .map(|(i, (name, ty, cid))| {
                let present = col_present.get(cid).copied().unwrap_or(0);
                let null_count = record_count.saturating_sub(present);
                FieldEntry {
                    origin: if i < body_columns.len() {
                        FieldOrigin::BodyPath
                    } else {
                        FieldOrigin::Attribute
                    },
                    name: name.clone(),
                    ty: *ty,
                    column_id: *cid,
                    present_blocks: col_blocks.get(cid).copied().unwrap_or(0),
                    null_count,
                }
            })
            .collect();
        let field_dir = sorted_field_dir(field_entries);

        let (blocks_bytes, l0, page_dir) = blocks.finish_checked()?;
        let skip = SkipIndex::build(l0);

        // Final per-field postings verdict: capped fields get `Capped`
        // (their term map was already dropped above), everything else in
        // `indexed_column_ids` gets its accumulated map (empty if the field
        // never appeared in this object -- also always-legal).
        let postings_capped_fields = postings_capped.len() as u32;
        let mut postings_fields: BTreeMap<u32, FieldTerms> = BTreeMap::new();
        // Per-field distinct-value accounting for WriteStats: a
        // non-capped field's distinct count is the size of its term
        // dictionary. Summed and maxed here, never labelled by field name (the
        // ADR-0044 allowlist forbids a `field` label), so the `/metrics`
        // renderer can only ever expose a mean and a tail, not a per-field
        // series.
        let mut postings_indexed_fields: u32 = 0;
        let mut postings_distinct_total: u64 = 0;
        let mut postings_distinct_max: u32 = 0;
        for &cid in &indexed_column_ids {
            if postings_capped.contains(&cid) {
                postings_fields.insert(cid, FieldTerms::Capped);
            } else {
                let map = postings_terms.remove(&cid).unwrap_or_default();
                let distinct = map.len() as u32;
                postings_indexed_fields += 1;
                postings_distinct_total += u64::from(distinct);
                postings_distinct_max = postings_distinct_max.max(distinct);
                postings_fields.insert(cid, FieldTerms::Terms(map));
            }
        }
        // Last read of the postings accumulators.
        drop(postings_terms);
        drop(postings_capped);

        // Assemble sections as BLOCKS, KEY_IDX, POSTINGS, BLOOM, SKIP_IDX,
        // PAGE_DIR, STREAM_DIR, FIELD_DIR, so that one tail probe reaches every
        // directory whatever the index sizes (ADR-0699, 2026-10-24 amendment).
        let mut object = Vec::new();
        let mut sections: Vec<SectionDesc> = Vec::new();

        let stream_dir_stored = compress(
            &StreamDir::encode_borrowed(&stream_dir_entries),
            self.cfg.zstd_level,
        )?;
        drop(stream_dir_entries);
        let field_dir_stored = compress(
            &field_dir.encode(self.write_version.number()),
            self.cfg.zstd_level,
        )?;
        drop(field_dir);
        push_section(
            &mut object,
            &mut sections,
            kind::BLOCKS,
            &Stored::raw(blocks_bytes),
        );
        push_key_idx(
            &mut object,
            &mut sections,
            key_plan,
            self.key_idx_bucket_cap,
        )?;
        let mut postings_bytes_len: u64 = 0;
        if !indexed_column_ids.is_empty() {
            let postings_bytes = encode_postings_section(
                &postings_fields,
                self.cfg.postings_stride,
                self.cfg.zstd_level,
            )?;
            postings_bytes_len = postings_bytes.len() as u64;
            push_section(
                &mut object,
                &mut sections,
                kind::POSTINGS,
                &Stored::raw(postings_bytes),
            );
        }
        push_section(
            &mut object,
            &mut sections,
            kind::BLOOM,
            &Stored::raw(encode_rlog_bloom_section(&bloom_covered, &bloom_entries)),
        );
        drop(bloom_entries);
        push_section(
            &mut object,
            &mut sections,
            kind::SKIP_IDX,
            &compress(&skip.encode(), self.cfg.zstd_level)?,
        );
        drop(skip);
        // PAGE_DIR is mandatory (ADR-0699 decision 2). Compressed as a whole
        // section under the section crc, like SKIP_IDX: it is read whole on
        // every open.
        push_section(
            &mut object,
            &mut sections,
            kind::PAGE_DIR,
            &compress(&page_dir.encode(), self.cfg.zstd_level)?,
        );
        drop(page_dir);
        push_section(
            &mut object,
            &mut sections,
            kind::STREAM_DIR,
            &stream_dir_stored,
        );
        drop(stream_dir_stored);
        push_section(
            &mut object,
            &mut sections,
            kind::FIELD_DIR,
            &field_dir_stored,
        );
        drop(field_dir_stored);

        let footer = LogFooter {
            version: self.write_version.number(),
            tenant_hash: self.identity.tenant_hash,
            shard: self.identity.shard,
            writer_id: self.identity.writer_id,
            writer_epoch: self.identity.writer_epoch,
            writer_seq: self.identity.writer_seq,
            min_ts_ns: min_ts,
            max_ts_ns: max_ts,
            min_observed_ts_ns: min_obs,
            max_observed_ts_ns: max_obs,
            record_count,
            block_count: u64::from(total_blocks),
            stream_count: sorted_ids.len() as u64,
            sections,
            // Compaction identity (ADR-0032). `finish` passes the L0 sentinels
            // (level 0, empty hash, part 0); `finish_compacted` passes the
            // compactor's real values. Stamped verbatim, checked nowhere here:
            // the footer round-trips whatever the caller set.
            level,
            input_set_hash,
            part_index,
            sort_descriptor: self.sort_descriptor.clone(),
            clustering_generation: self.clustering_generation,
            body_paths: body_columns.body_paths(),
            unknown_section_kinds: Vec::new(),
        };
        write_footer_and_trailer(&mut object, &footer);
        Ok((
            object,
            WriteStats {
                postings_capped_fields,
                postings_bytes: postings_bytes_len,
                postings_indexed_fields,
                postings_distinct_total,
                postings_distinct_max,
                dynamic_columns_used,
                dynamic_columns_overflowed,
                body_paths_over_cap: body_columns.over_cap(),
                bodies_unparsed: body_columns.unparsed(),
                #[cfg(feature = "stage-timing")]
                bloom_total_ns,
                #[cfg(feature = "stage-timing")]
                bloom_blocks,
            },
            EncodeStats {
                sections: EncodeSections::default(),
                bloom_stages: BloomStages::default(),
                bloom: bloom_staging,
                #[cfg(feature = "stage-timing")]
                sections_cpu: EncodeSections::default(),
                #[cfg(feature = "stage-timing")]
                page_jobs_off_thread: 0,
                #[cfg(feature = "stage-timing")]
                page_jobs_off_thread_cpu_ns: 0,
                #[cfg(feature = "stage-timing")]
                bloom_keys,
            },
        ))
    }

    /// The columnar counterpart of [`RlogWriter::build_object`] (ADR-0109). It
    /// consumes the accumulated [`ColumnarLogBatch`]es and produces the exact
    /// same object bytes and [`WriteStats`] the row path produces for the same
    /// records, with two structural differences the ADR requires:
    ///
    /// - Each dynamic attribute column is resolved to its column id **once**
    ///   (per `(name, type)`, not per row): the batch already groups values by
    ///   column, so the hot per-attribute `column_of` probe of the row path is
    ///   gone.
    /// - The block value pages are staged from contiguous per-column value
    ///   arrays through [`write_block_columnar`], so the quadratic `row_column`
    ///   gather the ADR exists to delete never runs.
    ///
    /// Every ordering-, budget-, overflow-, merged-view-, and stats-affecting
    /// rule is reproduced from the same helpers the row path uses
    /// ([`StampScratch::finish`], `canonical_attr_bytes`), which is what makes
    /// the output byte-identical (decision 7). The
    /// merged-view and `attrs_raw` derivations stay per row exactly as the row
    /// path's do; only the value gather and the column-id probe change shape.
    #[allow(clippy::too_many_arguments)]
    fn build_object_columnar(
        self,
        level: u32,
        input_set_hash: Vec<u8>,
        part_index: u32,
        layout: Layout,
        cluster: Option<ClusterOrder>,
        mut encoder: BlockEncoder<'_>,
        timing: SectionTiming,
        mut sink: Option<&mut dyn BodyTokenSink>,
    ) -> Result<(Vec<u8>, WriteStats, EncodeStats), LogSegError> {
        let mut clock = SectionClock::start(timing);
        let run_batches = &self.batches;
        let total_rows: usize = run_batches.iter().map(RunLogBatch::num_rows).sum();
        if total_rows == 0 {
            return Err(LogSegError::LimitExceeded("empty object".into()));
        }
        let mut bases = Vec::with_capacity(run_batches.len());
        {
            let mut acc = 0usize;
            for b in run_batches {
                bases.push(acc);
                acc += b.num_rows();
            }
        }

        // Stream directory: distinct ids across every batch, id-sorted, each
        // with the blob from the first batch that carried it; a second batch
        // claiming the same id with different bytes fails the whole object.
        let mut streams: BTreeMap<LogStreamId, &[u8]> = BTreeMap::new();
        for b in run_batches.iter().map(RunLogBatch::cells) {
            // `stream_attrs` must run parallel to `stream_ids` (the struct's own
            // doc comment); `RunLogBatch::new` already enforces it via
            // `ColumnarLogBatch::validate`, so no batch in `self.batches` fails
            // this. It stays as a typed refusal rather than an assumption:
            // zipping the two unequal-length would silently drop
            // whichever ids or blobs fall past the shorter one's end, and a
            // dropped id is one the directory below never learns about, so it
            // would later miss the stream-ref remap built from `sorted_ids`
            // instead of resolving to the wrong stream.
            if b.stream_ids.len() != b.stream_attrs.len() {
                let message = if b.stream_attrs.len() < b.stream_ids.len() {
                    format!(
                        "stream {} has no stream_attrs blob: batch declares {} stream ids but only {} stream_attrs entries",
                        b.stream_ids[b.stream_attrs.len()].to_hex(),
                        b.stream_ids.len(),
                        b.stream_attrs.len(),
                    )
                } else {
                    format!(
                        "batch declares {} stream_attrs entries but only {} stream ids",
                        b.stream_attrs.len(),
                        b.stream_ids.len(),
                    )
                };
                return Err(LogSegError::MalformedColumnarBatch(message));
            }
            for (id, blob) in b.stream_ids.iter().zip(b.stream_attrs.iter()) {
                match streams.entry(*id) {
                    Entry::Vacant(slot) => {
                        slot.insert(blob.as_slice());
                    }
                    Entry::Occupied(slot) => {
                        if *slot.get() != blob.as_slice() {
                            return Err(LogSegError::InconsistentStreamAttrs(format!(
                                "stream {} carries two different stream_attrs blobs ({} and {} bytes)",
                                id.to_hex(),
                                slot.get().len(),
                                blob.len(),
                            )));
                        }
                    }
                }
            }
        }
        let sorted_ids: Vec<LogStreamId> = streams.keys().copied().collect();
        clock.lap(Section::SortGroup);

        let indexed_names: std::collections::HashSet<&str> =
            self.indexed_fields.iter().map(String::as_str).collect();
        // The tenant's exact-key fields (ADR-2707 decision 3). Their names are
        // tracked through the stamp like any other merged-view name, but get no
        // dynamic column of their own, so declaring one changes no other
        // section's bytes.
        let (mut body_columns, mut key_plan) = self.body_and_key_plans()?;
        let key_names: std::collections::HashSet<&str> = self
            .key_index_fields
            .iter()
            .map(|(name, _)| name.as_str())
            .filter(|name| {
                key_plan
                    .as_ref()
                    .is_some_and(|p| p.attr_field(name).is_some())
            })
            .collect();

        // Dynamic column assignment: distinct (name, type) over every batch's
        // dynamic columns (each is one (name, type) pair) in both tiers, a run
        // column counting once some run's set lists it, plus the
        // stream-level-only columns build_object grants, sorted by
        // (name bytes, type), reordered by `chunk_order` and truncated at
        // max_dynamic_columns.
        let mut distinct: BTreeSet<(String, u8)> = BTreeSet::new();
        for b in run_batches {
            for c in &b.cells().dyn_columns {
                distinct.insert((c.name.clone(), c.field_type.to_u8()));
            }
            for (c, listed) in b.run_columns().iter().zip(listed_run_columns(b)) {
                if listed {
                    distinct.insert((c.name().to_string(), c.field_type().to_u8()));
                }
            }
        }
        for blob in streams.values() {
            for (k, v) in self.stream_pairs(blob)? {
                let (ty, _) = resolve_value(&v);
                if stream_level_column_eligible(k.as_str(), ty, &indexed_names) {
                    distinct.insert((k, ty.to_u8()));
                }
            }
        }
        let distinct_total = distinct.len();
        let mut column_of: ColumnIndex = HashMap::new();
        // The body paths' columns, then the attributes'. Only the attributes
        // are known by name here: `column_of` never holds a body path.
        let mut columns: Vec<(String, FieldType, u32)> = body_columns.columns().collect();
        for (idx, (name, ty_byte)) in dynamic_column_order(distinct, self.cfg.chunk_order)
            .into_iter()
            .enumerate()
        {
            let idx = body_columns.len() + idx;
            if idx >= self.cfg.max_dynamic_columns {
                break;
            }
            let column_id = FIRST_DYNAMIC_COL + idx as u32;
            let ty = FieldType::from_u8(ty_byte).unwrap_or(FieldType::Bytes);
            column_of
                .entry(ty_byte)
                .or_default()
                .insert(name.clone(), column_id);
            columns.push((name, ty, column_id));
        }
        let dynamic_columns_used = columns.len() as u32;
        let attr_columns = columns.get(body_columns.len()..).unwrap_or(&[]);
        let dynamic_columns_overflowed = distinct_total.saturating_sub(attr_columns.len()) as u32;
        let plan_of_cid: FastMap<u32, usize> = columns
            .iter()
            .enumerate()
            .map(|(i, (_, _, cid))| (*cid, i))
            .collect();
        let num_plans = columns.len();

        let numstat_names: std::collections::HashSet<&str> = attr_columns
            .iter()
            .filter(|(_, ty, _)| matches!(ty, FieldType::I64 | FieldType::F64 | FieldType::Bool))
            .map(|(name, _, _)| name.as_str())
            .collect();
        let indexed_column_ids: BTreeSet<u32> = attr_columns
            .iter()
            .filter(|(name, _, _)| indexed_names.contains(name.as_str()))
            .map(|(_, _, cid)| *cid)
            .chain(body_columns.posting_ids())
            .collect();
        let (bloom_covered, bloom_skip) = bloom_coverage(
            &columns,
            body_columns.len(),
            &self.bloom_scope,
            self.token_blooms,
        );

        // Tracked names (indexed union numstat), interned once into a flat table
        // so a row's tracked occurrences key by a small slot index instead of a
        // fresh `String` and `BTreeMap` node per cell (#682). The table is
        // name-sorted, so ascending slot order is ascending name order, which is
        // the order the merged view appends record-level winners in. The row
        // path interns the same set the same way and stamps through the same
        // scratch, so the two paths cannot disagree (#1135).
        let (tracked_names, tracked_slot) =
            intern_tracked_names(&indexed_names, &numstat_names, &key_names);
        let stamp_index = StampIndex::build(
            &tracked_names,
            &indexed_names,
            &numstat_names,
            key_plan.as_ref(),
            &column_of,
        );

        let per_row = per_row_slots(run_batches, &column_of, &tracked_slot, stamp_index.slots());
        let has_const_slots = per_row.iter().any(|p| !p);

        // Each stream's seed split by `per_row`, indexed by stream ref
        // (`streams` iterates in `sorted_ids` order): `.0` feeds the per-row
        // stamp, `.1` the once-per-(set, stream, block) stamp.
        let mut stream_seeds: Vec<(StreamSeed, StreamSeed)> = Vec::new();
        if !tracked_names.is_empty() {
            for blob in streams.values() {
                let seed =
                    StreamSeed::build(self.stream_pairs(blob)?, &tracked_slot, stamp_index.slots());
                stream_seeds.push(seed.split(&per_row));
            }
        }

        // Each batch's run tier, resolved against the object-wide column set
        // only now that it is known: whether a run column fits the budget
        // depends on every batch and on the stream grants, not on its own
        // batch. A run column past the budget reaches `attrs_raw` cell by
        // cell, as its expansion would; one inside it stays run-form.
        let tiers: Vec<RunTier<'_>> = run_batches
            .iter()
            .map(|b| RunTier::new(b, &column_of, &tracked_slot, &per_row))
            .collect();
        let batch_refs: Vec<&ColumnarLogBatch> =
            run_batches.iter().map(RunLogBatch::cells).collect();
        let batches: &[&ColumnarLogBatch] = &batch_refs;

        // Each clustering key's value per global row, read from the same
        // first per-record occurrence the row path reads.
        let key_values: Vec<Vec<Option<KeyValue>>> = match &cluster {
            None => Vec::new(),
            Some(order) => columnar_key_values(order, &tiers, &bases, total_rows),
        };

        clock.lap(Section::ColumnBuild);

        // Per-global-row fixed columns and derived data, built column by column
        // (no per-row struct, no per-attribute column_of probe).
        let mut g_ts: Vec<i64> = Vec::with_capacity(total_rows);
        let mut g_obs: Vec<i64> = Vec::with_capacity(total_rows);
        let mut g_sev: Vec<u8> = Vec::with_capacity(total_rows);
        let mut g_flags: Vec<u32> = Vec::with_capacity(total_rows);
        let mut g_sevtext: Vec<&[u8]> = Vec::with_capacity(total_rows);
        let mut g_body: Vec<&[u8]> = Vec::with_capacity(total_rows);
        let mut g_trace: Vec<Option<&[u8]>> = Vec::with_capacity(total_rows);
        let mut g_span: Vec<Option<&[u8]>> = Vec::with_capacity(total_rows);
        let mut g_stream_ref: Vec<u32> = Vec::with_capacity(total_rows);
        // Source batch of each global row, so a block can map a scattered `grow`
        // back to its source cells when it materializes its rows (#682).
        let mut g_batch: Vec<u32> = Vec::with_capacity(total_rows);

        for (bi, b) in batches.iter().enumerate() {
            // This batch's stream ids resolved to the object's global ref once
            // per batch-local id, not once per row: a binary search of
            // `sorted_ids` per entry here instead of per record. The length
            // check above already refuses any batch whose `stream_attrs` does
            // not cover every `stream_ids` entry, so every id here is in
            // `sorted_ids`; this still returns a typed error instead of
            // silently resolving to stream ref 0 on a miss, rather than relying
            // solely on that earlier check to keep this site safe.
            let batch_remap: Vec<u32> = b
                .stream_ids
                .iter()
                .map(|sid| {
                    sorted_ids.binary_search(sid).map(|i| i as u32).map_err(|_| {
                        LogSegError::MalformedColumnarBatch(format!(
                            "stream {} has no stream_attrs blob: not present in this object's stream directory",
                            sid.to_hex(),
                        ))
                    })
                })
                .collect::<Result<Vec<u32>, LogSegError>>()?;
            let mut trace_slot = 0usize;
            let mut span_slot = 0usize;
            for row in 0..b.num_rows {
                g_batch.push(bi as u32);
                g_ts.push(b.ts_ns[row]);
                g_obs.push(b.observed_ts_ns[row]);
                g_sev.push(b.severity_num[row]);
                g_flags.push(b.flags[row]);
                g_sevtext.push(b.severity_text.get(row));
                g_body.push(b.body.get(row));
                if b.trace_id_validity.get(row) {
                    g_trace.push(Some(b.trace_id_at(trace_slot)));
                    trace_slot += 1;
                } else {
                    g_trace.push(None);
                }
                if b.span_id_validity.get(row) {
                    g_span.push(Some(b.span_id_at(span_slot)));
                    span_slot += 1;
                } else {
                    g_span.push(None);
                }
                // `push_columnar` (via `ColumnarLogBatch::validate`) guarantees
                // every `stream_refs` value is below `stream_ids.len()`.
                let local_ref = b.stream_refs[row] as usize;
                g_stream_ref.push(batch_remap[local_ref]);
            }
        }

        // One object-wide constant set id per global row: batch `bi`'s set `s`
        // is `set_base[bi] + s`.
        let mut set_base: Vec<u32> = Vec::with_capacity(tiers.len());
        let mut g_set: Vec<u32> = Vec::with_capacity(total_rows);
        {
            let mut next = 0u32;
            for t in &tiers {
                set_base.push(next);
                for k in 0..t.batch.num_runs() {
                    if let Some((rows, set)) = t.batch.run(k) {
                        g_set.extend(std::iter::repeat_n(next + set, rows.len()));
                    }
                }
                next = next.saturating_add(t.batch.num_sets() as u32);
            }
        }

        clock.lap(Section::SortGroup);

        // The body paths' cells, one column per path and batch, built in the
        // shape of a batch's own dynamic columns.
        let body_cells: Vec<Vec<DynColumn>> = batches
            .iter()
            .map(|b| body_columns.read_batch(&b.body))
            .collect::<Result<_, LogSegError>>()?;
        let body_rank: Vec<Vec<Vec<u32>>> = body_cells
            .iter()
            .map(|cols| {
                cols.iter()
                    .map(|c| presence_word_prefix(c.validity.bytes()))
                    .collect()
            })
            .collect();

        // Per (batch, dyn column) constants the per-row loop below would
        // otherwise re-derive per cell: the in-budget dynamic column the
        // column's own `(name, type)` takes, and the tracked slot of its name.
        // Both are properties of the column, not of the row, and each cost a
        // SipHash of the name per cell before (#1135).
        let col_meta: Vec<Vec<DynColMeta>> = batches
            .iter()
            .map(|b| {
                b.dyn_columns
                    .iter()
                    .map(|c| DynColMeta {
                        column_id: column_lookup(&column_of, &c.name, c.field_type.to_u8()),
                        slot: tracked_slot.get(c.name.as_str()).copied(),
                    })
                    .collect()
            })
            .collect();

        // Per (batch, column) word-level popcount prefix over the presence
        // bitmap. A block materializes its rows from source (below), and this
        // lets it find one (column, row)'s dense-cell slot in O(1) instead of
        // holding every resolved value for the whole batch. At one u32 per 64
        // rows per column it is a tiny fraction of one value copy; it is the
        // only whole-batch structure the per-block path adds where the old path
        // held `col_values`/`col_stat`/`g_cols` for the whole batch (#682).
        let col_rank: Vec<Vec<Vec<u32>>> = batches
            .iter()
            .map(|b| {
                b.dyn_columns
                    .iter()
                    .map(|c| presence_word_prefix(c.validity.bytes()))
                    .collect()
            })
            .collect();

        // `attrs_raw` (whole batch, overflow only) and the value part of each
        // row's `row_estimate`. Both are needed before the block cut, so they
        // are computed here in one source pass. Overflow attributes are gathered
        // in the same order (dyn-column order, then residual order) the row path
        // folds them, so `canonical_attr_bytes` reproduces it byte for byte; the
        // estimate reads source cell sizes without copying any value. An
        // overflowed cell is rebuilt as the attribute the row path held (the
        // original `List`/`Map` for a nested `Bytes` cell).
        //
        // A run column inside the budget adds its value's estimate once per
        // set; each row of a run then takes its set's sum. One past the budget
        // folds into `attrs_raw` at the place its expansion has: a cell-tier
        // column of its `(name, type)` holds it there, else it follows every
        // cell-tier column.
        //
        // `g_overflow` is one list per row once some row overflows and empty
        // until then (`overflow_row`); `g_attrs_raw` follows it.
        let mut g_overflow: Vec<Vec<(String, AttrValue)>> = Vec::new();
        let mut g_est_dyn: Vec<usize> = vec![0; total_rows];
        for (bi, b) in batches.iter().enumerate() {
            let base = bases[bi];
            let t = &tiers[bi];
            for c in &body_cells[bi] {
                let present = (0..b.num_rows).filter(|&row| c.validity.get(row));
                for (slot, row) in present.enumerate() {
                    g_est_dyn[base + row] += c.cells.estimate(slot);
                }
            }
            for (ci, c) in b.dyn_columns.iter().enumerate() {
                let in_budget = column_lookup(&column_of, &c.name, c.field_type.to_u8()).is_some();
                if let (false, Some(rc)) = (in_budget, t.cell_run[ci]) {
                    t.for_each_cell(Some(c), rc, |row, cells, slot| {
                        overflow_row(&mut g_overflow, total_rows, base + row)
                            .push((c.name.clone(), cells.value(slot)?));
                        Ok(())
                    })?;
                    continue;
                }
                let mut slot = 0usize;
                for row in 0..b.num_rows {
                    if !c.validity.get(row) {
                        continue;
                    }
                    let cell = slot;
                    slot += 1;
                    let grow = base + row;
                    if in_budget {
                        g_est_dyn[grow] += c.cells.estimate(cell);
                    } else {
                        overflow_row(&mut g_overflow, total_rows, grow)
                            .push((c.name.clone(), c.cells.value(cell)?));
                    }
                }
            }
            for &rc in &t.run_only {
                if t.meta[rc].column_id.is_none() {
                    let name = t.batch.run_columns()[rc].name();
                    t.for_each_cell(None, rc, |row, cells, slot| {
                        overflow_row(&mut g_overflow, total_rows, base + row)
                            .push((name.to_string(), cells.value(slot)?));
                        Ok(())
                    })?;
                }
            }
            let set_estimates: Vec<usize> = (0..t.batch.num_sets())
                .map(|s| {
                    t.batch
                        .set(s)
                        .iter()
                        .filter(|(rc, _)| t.meta[*rc as usize].column_id.is_some())
                        .map(|&(rc, entry)| {
                            t.batch.run_columns()[rc as usize]
                                .values()
                                .estimate(entry as usize)
                        })
                        .sum()
                })
                .collect();
            for k in 0..t.batch.num_runs() {
                if let Some((rows, set)) = t.batch.run(k) {
                    let est = set_estimates[set as usize];
                    if est > 0 {
                        for e in &mut g_est_dyn[base + rows.start..base + rows.end] {
                            *e += est;
                        }
                    }
                }
            }
            for (row, extras) in b.residual_attrs.iter().enumerate() {
                let grow = base + row;
                for (k, v) in extras {
                    overflow_row(&mut g_overflow, total_rows, grow).push((k.clone(), v.clone()));
                }
            }
        }
        // Each overflowing row's `attrs_raw` bytes: one slot per row, or
        // empty when no row overflows.
        let mut g_attrs_raw: Vec<Option<Vec<u8>>> = Vec::new();
        if !g_overflow.is_empty() {
            g_attrs_raw.resize(total_rows, None);
            for (raw, overflow) in g_attrs_raw.iter_mut().zip(&g_overflow) {
                if !overflow.is_empty() {
                    check_attrs_raw_decodable(overflow)?;
                    *raw = Some(canonical_attr_bytes(overflow));
                }
            }
        }
        drop(g_overflow);

        // Dictionary fast path (ADR-0109 decision 3): for each Str/Bytes plan
        // column whose every contributing batch column arrived dictionary-
        // shaped, build one per-object distinct table and a per-global-row
        // index into it. The block string encode and the token bloom then run
        // per distinct value, not per row. A plan column with any plain
        // contributor falls back to the per-block materialized value page, so
        // byte-identity with the row path is preserved either way.
        let mut plan_uses_dict = vec![false; num_plans];
        let mut global_dict: Vec<Vec<Vec<u8>>> = vec![Vec::new(); num_plans];
        let mut col_dict_ids: Vec<Vec<Option<u32>>> = vec![Vec::new(); num_plans];
        {
            // A body path's column has no dictionary to take.
            for (pi, (_, ty, _)) in columns.iter().enumerate().skip(body_columns.len()) {
                plan_uses_dict[pi] = matches!(ty, FieldType::Str | FieldType::Bytes);
            }
            // Which plans keep the dictionary path is decided over every
            // contributor before any per-row id table is allocated, so a plan
            // with a plain contributor never pays for one.
            for (b, t) in batches.iter().zip(&tiers) {
                for (ci, c) in b.dyn_columns.iter().enumerate() {
                    if !matches!(c.field_type, FieldType::Str | FieldType::Bytes) {
                        continue;
                    }
                    let Some(cid) = column_lookup(&column_of, &c.name, c.field_type.to_u8()) else {
                        continue; // overflowed the budget: folds into attrs_raw
                    };
                    if b.dyn_col_dicts.get(ci).and_then(Option::as_ref).is_none() {
                        plan_uses_dict[plan_of_cid[&cid]] = false; // plain contributor
                    }
                }
                // A run column with no cell-tier column of its (name, type)
                // expands with no dictionary: a plain contributor.
                for &rc in &t.run_only {
                    let column = &t.batch.run_columns()[rc];
                    if let (Some(cid), FieldType::Str | FieldType::Bytes) =
                        (t.meta[rc].column_id, column.field_type())
                    {
                        plan_uses_dict[plan_of_cid[&cid]] = false;
                    }
                }
            }
            for (pi, uses) in plan_uses_dict.iter().enumerate() {
                if *uses {
                    col_dict_ids[pi] = vec![None; total_rows];
                }
            }
            let mut interners: Vec<HashMap<Vec<u8>, u32>> = vec![HashMap::new(); num_plans];
            for (bi, b) in batches.iter().enumerate() {
                let base = bases[bi];
                for (ci, c) in b.dyn_columns.iter().enumerate() {
                    if !matches!(c.field_type, FieldType::Str | FieldType::Bytes) {
                        continue;
                    }
                    let Some(cid) = column_lookup(&column_of, &c.name, c.field_type.to_u8()) else {
                        continue;
                    };
                    let pi = plan_of_cid[&cid];
                    if !plan_uses_dict[pi] {
                        continue;
                    }
                    let Some(d) = b.dyn_col_dicts.get(ci).and_then(Option::as_ref) else {
                        continue;
                    };
                    // A value already in the object dictionary is found
                    // through its borrowed bytes; only a new value is copied.
                    let mut intern = |val: &[u8]| -> u32 {
                        if let Some(&gid) = interners[pi].get(val) {
                            return gid;
                        }
                        let next = global_dict[pi].len() as u32;
                        interners[pi].insert(val.to_vec(), next);
                        global_dict[pi].push(val.to_vec());
                        next
                    };
                    // The object id of each of this column's own dictionary
                    // entries, probed the first time a cell names the entry.
                    let mut local_gid: Vec<Option<u32>> = vec![None; d.distinct.len()];
                    let Some(rc) = tiers[bi].cell_run[ci] else {
                        let mut slot = 0usize;
                        for row in 0..b.num_rows {
                            if !c.validity.get(row) {
                                continue;
                            }
                            let gid = intern_local(&mut local_gid, d, d.ids[slot], &mut intern);
                            slot += 1;
                            col_dict_ids[pi][base + row] = Some(gid);
                        }
                        continue;
                    };
                    // The run values of this column are probed once per table
                    // entry, in the order the expansion first meets them.
                    let t = &tiers[bi];
                    let table = t.batch.run_columns()[rc].values();
                    let mut entry_gid: Vec<Option<u32>> = vec![None; table.len()];
                    let mut slot = 0usize;
                    for k in 0..t.batch.num_runs() {
                        let Some((rows, set)) = t.batch.run(k) else {
                            continue;
                        };
                        match t.entry(rc, set) {
                            Some(entry) => {
                                let gid = match entry_gid[entry] {
                                    Some(gid) => gid,
                                    None => {
                                        let gid = intern(table.bytes_at(entry).unwrap_or_default());
                                        entry_gid[entry] = Some(gid);
                                        gid
                                    }
                                };
                                for id in &mut col_dict_ids[pi][base + rows.start..base + rows.end]
                                {
                                    *id = Some(gid);
                                }
                            }
                            None => {
                                for row in rows {
                                    if !c.validity.get(row) {
                                        continue;
                                    }
                                    let gid =
                                        intern_local(&mut local_gid, d, d.ids[slot], &mut intern);
                                    slot += 1;
                                    col_dict_ids[pi][base + row] = Some(gid);
                                }
                            }
                        }
                    }
                }
            }
        }
        clock.lap(Section::ColumnBuild);

        // Sort rows exactly as the row path sorts ResolvedRows; `sort_by` is
        // stable, so ties keep the appended order. A clustered order compares
        // resolved key values, never the dictionary ids above, which follow
        // first-seen order.
        let perm: Vec<usize> = match &cluster {
            None => {
                let mut perm: Vec<usize> = (0..total_rows).collect();
                perm.sort_by(|&a, &b| {
                    g_stream_ref[a]
                        .cmp(&g_stream_ref[b])
                        .then_with(|| g_ts[a].cmp(&g_ts[b]))
                });
                perm
            }
            Some(order) => {
                let perm = clustered_permutation(order, &g_stream_ref, &g_ts, &key_values);
                check_permutation(&perm, total_rows)?;
                perm
            }
        };
        // Last read of the clustering key values.
        drop(key_values);

        // Chunk into blocks, reproducing chunk_blocks/row_estimate. The dynamic
        // part is precomputed in `g_est_dyn`; the rest is byte-identical.
        let row_estimate = |grow: usize| -> usize {
            let mut est = 40usize;
            est += g_body[grow].len();
            est += g_sevtext[grow].len();
            if let Some(raw) = g_attrs_raw.get(grow).and_then(Option::as_ref) {
                est += raw.len();
            }
            est += g_est_dyn[grow];
            est
        };
        let mut spans: Vec<std::ops::Range<usize>> = Vec::new();
        {
            let mut start = 0usize;
            let mut bytes = 0usize;
            for (i, &grow) in perm.iter().enumerate() {
                let est = row_estimate(grow);
                let count = i - start;
                if count > 0
                    && (count >= self.cfg.block_target_records
                        || bytes + est > self.cfg.block_max_bytes)
                {
                    spans.push(start..i);
                    start = i;
                    bytes = 0;
                }
                bytes += est;
            }
            if start < perm.len() {
                spans.push(start..perm.len());
            }
        }

        // Per-column present/blocks accounting for FIELD_DIR, per-stream block
        // range, and the streamed section buffers.
        let mut col_present: FastMap<u32, u64> = FastMap::default();
        let mut col_blocks: FastMap<u32, u32> = FastMap::default();
        let mut first_blk: FastMap<u32, u32> = FastMap::default();
        let mut last_blk: FastMap<u32, u32> = FastMap::default();
        let mut blocks = BlocksBuilder::new(layout);
        let mut bloom_entries: Vec<Vec<u8>> = Vec::new();
        let mut bloom_staging = BloomStaging::default();
        #[cfg(feature = "stage-timing")]
        let mut bloom_total_ns: u64 = 0;
        #[cfg(feature = "stage-timing")]
        let mut bloom_blocks: u32 = 0;
        #[cfg(feature = "stage-timing")]
        let mut bloom_keys = crate::stage_cpu::BloomKeyTotals::default();
        let mut postings_terms: BTreeMap<u32, BTreeMap<Vec<u8>, BTreeSet<u32>>> = BTreeMap::new();
        let mut postings_capped: BTreeSet<u32> = BTreeSet::new();
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut min_obs = i64::MAX;
        let mut max_obs = i64::MIN;

        // The per-record stamp and its outputs, hoisted out of both loops: one
        // scratch and one pair of flat per-block arrays serve every record, each
        // cleared rather than rebuilt, so the stamp path allocates nothing in
        // steady state (#1135). `blk_indexed_ends[li]` / `blk_stat_ends[li]` are
        // the end offsets of block row `li`'s entries in the flat arrays.
        let mut stamp = StampScratch::default();
        stamp.prepare(stamp_index.slots());
        let mut blk_indexed: Vec<(u32, ColumnValue)> = Vec::new();
        let mut blk_indexed_ends: Vec<u32> = Vec::new();
        let mut blk_stat: Vec<(u32, ColumnValue)> = Vec::new();
        let mut blk_stat_ends: Vec<u32> = Vec::new();
        let mut row_keys: Vec<(u32, Key8)> = Vec::new();
        // One block's stamp outputs of the constant slots, one stamp per
        // (set, stream ref) the block meets: the POSTINGS terms, and the
        // NumStat winners every row of that (set, stream) takes, at the range
        // `const_of` holds for it.
        let mut const_terms: Vec<(u32, ColumnValue)> = Vec::new();
        let mut const_stat: Vec<(u32, ColumnValue)> = Vec::new();
        let mut const_of: FastMap<(u32, u32), std::ops::Range<usize>> = FastMap::default();
        // Per object-wide set id, one past the last block whose bloom took
        // the set's run cells.
        let mut set_bloomed: Vec<u32> = vec![0; g_set.iter().max().map_or(0, |&s| s as usize + 1)];
        // One block's run cells the bloom takes: `blk_runs[i]` for each `i`
        // listed, the cells of each set's first stretch in the block.
        let mut blk_bloom_runs: Vec<usize> = Vec::new();
        // One block's present in-budget cells, row by row, borrowed from the
        // batches, and the end offset of each block row's cells.
        let mut blk_cells: Vec<(u32, CellRef<'_>)> = Vec::new();
        let mut blk_cell_ends: Vec<u32> = Vec::new();
        // One block's in-budget run-form cells, one per (stretch of
        // consecutive block rows on one constant set, set pair).
        let mut blk_runs: Vec<RunCell<'_>> = Vec::new();
        // Whether a dynamic column's cells feed the token bloom one by one,
        // indexed by `column id - FIRST_DYNAMIC_COL`: a plain-path Str column
        // the bloom scope covers.
        let mut cell_bloom = vec![false; columns.len()];
        if self.token_blooms {
            for (pi, (_, ty, cid)) in columns.iter().enumerate() {
                if let Some(slot) = cell_bloom.get_mut(cid.wrapping_sub(FIRST_DYNAMIC_COL) as usize)
                {
                    *slot = !plan_uses_dict[pi]
                        && matches!(ty, FieldType::Str)
                        && bloom_skip.binary_search(cid).is_err();
                }
            }
        }
        // One block's bloom-fed cell values per dynamic column, indexed like
        // `cell_bloom`, in block row order; emptied by each block's bloom.
        let mut bloom_cells: Vec<Vec<&[u8]>> = vec![Vec::new(); columns.len()];
        // Per dictionary-path Str column the bloom covers, indexed by plan:
        // for each object dictionary entry, one past the last block whose
        // bloom took it. Empty for every other column.
        let mut dict_bloomed: Vec<Vec<u32>> = vec![Vec::new(); num_plans];
        if self.token_blooms {
            for (pi, (_, ty, cid)) in columns.iter().enumerate() {
                if plan_uses_dict[pi]
                    && matches!(ty, FieldType::Str)
                    && bloom_skip.binary_search(cid).is_err()
                {
                    dict_bloomed[pi] = vec![0; global_dict[pi].len()];
                }
            }
        }
        // One block's present cells per dynamic column, and whether a stat
        // winner names the column, both indexed like `cell_bloom`; and the
        // block's plans, in column id order.
        let mut blk_col_cells: Vec<u64> = vec![0; columns.len()];
        let mut blk_col_stat: Vec<bool> = vec![false; columns.len()];
        let mut plans: Vec<ColumnPlan> = Vec::new();
        // One block's column-major fixed inputs, gathered by the sort
        // permutation. `refill` empties each before it fills it, so a block
        // reads nothing the block before it gathered.
        let mut ts_v: Vec<i64> = Vec::new();
        let mut obs_v: Vec<i64> = Vec::new();
        let mut sref_v: Vec<u32> = Vec::new();
        let mut sev_v: Vec<u8> = Vec::new();
        let mut flags_v: Vec<u32> = Vec::new();
        let mut sevtext_v: Vec<&[u8]> = Vec::new();
        let mut body_v: Vec<&[u8]> = Vec::new();
        let mut trace_present_v: Vec<bool> = Vec::new();
        let mut trace_vals_v: Vec<&[u8]> = Vec::new();
        let mut span_present_v: Vec<bool> = Vec::new();
        let mut span_vals_v: Vec<&[u8]> = Vec::new();
        let mut raw_present_v: Vec<bool> = Vec::new();
        let mut raw_vals_v: Vec<&[u8]> = Vec::new();
        // One block's dictionary ids, one per block row for each
        // dictionary-path plan, plan after plan; `str_dicts_v` slices it.
        let mut blk_dict_ids: Vec<Option<u32>> = Vec::new();
        // The allocation of `str_dicts_v` between blocks. It holds no entry:
        // a block's entries borrow `blk_dict_ids`, which the next block
        // rewrites.
        let mut str_dicts_spare: Vec<Option<BlockStrDict<'static>>> = Vec::new();
        clock.lap(Section::SortGroup);

        for (blk_idx, span) in spans.iter().enumerate() {
            let block_rows = &perm[span.clone()];
            let blk_idx_u32 = blk_idx as u32;

            // This block's rows from source: each row's in-budget columnar
            // cells, borrowed from the batch, and its merged-view POSTINGS
            // terms and NumStat winners. `attrs_raw` is already whole batch.
            // No cell value is copied for the page (#682, #4969).
            blk_cells.clear();
            blk_cell_ends.clear();
            blk_runs.clear();
            blk_bloom_runs.clear();
            {
                let mut li = 0usize;
                while li < block_rows.len() {
                    let set_id = g_set[block_rows[li]];
                    let mut end = li + 1;
                    while end < block_rows.len() && g_set[block_rows[end]] == set_id {
                        end += 1;
                    }
                    let bi = g_batch[block_rows[li]] as usize;
                    let t = &tiers[bi];
                    let bloom = set_bloomed
                        .get_mut(set_id as usize)
                        .is_some_and(|b| std::mem::replace(b, blk_idx_u32 + 1) != blk_idx_u32 + 1);
                    for &(rc, entry) in t.batch.set(set_id.wrapping_sub(set_base[bi]) as usize) {
                        let (rc, entry) = (rc as usize, entry as usize);
                        if let Some(cid) = t.meta[rc].column_id {
                            if bloom {
                                blk_bloom_runs.push(blk_runs.len());
                            }
                            blk_runs.push(RunCell {
                                column_id: cid,
                                cell: CellRef::of(t.batch.run_columns()[rc].values(), entry),
                                rows: li..end,
                            });
                        }
                    }
                    li = end;
                }
            }
            blk_indexed.clear();
            blk_indexed_ends.clear();
            blk_stat.clear();
            blk_stat_ends.clear();
            const_terms.clear();
            const_stat.clear();
            const_of.clear();
            let mut last_const: Option<((u32, u32), std::ops::Range<usize>)> = None;
            for &grow in block_rows {
                let bi = g_batch[grow] as usize;
                let b = &batches[bi];
                let local = grow - bases[bi];
                let t = &tiers[bi];
                let set = g_set[grow].wrapping_sub(set_base[bi]) as usize;
                let sref = g_stream_ref[grow];
                let seeds = stream_seeds.get(sref as usize);

                // The constant slots, stamped once per (set, stream) in this
                // block: their KEY_IDX keys go straight to the block's key
                // set and their POSTINGS terms to the block's term pass, each
                // a set per block, so one stamp adds what one per row adds.
                // Their NumStat winners are copied onto every row below, so
                // the block's stat fold and `null_count` see each row.
                let const_key = (g_set[grow], sref);
                let const_range = match &last_const {
                    Some((key, range)) if *key == const_key => range.clone(),
                    _ => {
                        let range = match const_of.get(&const_key) {
                            Some(range) => range.clone(),
                            None => {
                                let start = const_stat.len();
                                if has_const_slots {
                                    stamp.begin();
                                    for &(rc, entry) in &t.tracked_const[set] {
                                        let values = t.batch.run_columns()[rc].values();
                                        let Some(slot) = t.meta[rc].slot else {
                                            continue;
                                        };
                                        stamp.push_columnar(
                                            slot,
                                            values.field_type().to_u8(),
                                            values.column_value(entry),
                                        );
                                    }
                                    stamp.finish(
                                        &stamp_index,
                                        seeds.map_or(&EMPTY_STREAM_SEED, |s| &s.1),
                                        &mut StampOut {
                                            indexed: &mut const_terms,
                                            stat: &mut const_stat,
                                            key: &mut row_keys,
                                        },
                                    );
                                    if let Some(plan) = key_plan.as_mut() {
                                        for (field, key8) in row_keys.drain(..) {
                                            plan.push(field, key8);
                                        }
                                    }
                                }
                                let range = start..const_stat.len();
                                const_of.insert(const_key, range.clone());
                                range
                            }
                        };
                        last_const = Some((const_key, range.clone()));
                        range
                    }
                };

                for (i, c) in body_cells[bi].iter().enumerate() {
                    if !c.validity.get(local) {
                        continue;
                    }
                    let dense = presence_rank(&body_rank[bi][i], c.validity.bytes(), local);
                    let cid = FIRST_DYNAMIC_COL + i as u32;
                    blk_cells.push((cid, CellRef::of(&c.cells, dense)));
                    body_columns.project(
                        i,
                        &c.cells,
                        dense,
                        &mut blk_indexed,
                        &mut blk_stat,
                        &mut row_keys,
                    );
                }
                stamp.begin();
                for (ci, c) in b.dyn_columns.iter().enumerate() {
                    if !c.validity.get(local) {
                        continue;
                    }
                    let dense = presence_rank(&col_rank[bi][ci], c.validity.bytes(), local);
                    let meta = &col_meta[bi][ci];
                    match meta.column_id {
                        Some(cid) => {
                            // The stamp keeps an owned value: its winners
                            // become the owned POSTINGS terms and stat
                            // winners, through the scratch the row path
                            // shares.
                            if let Some(slot) = meta.slot {
                                stamp.push_columnar(
                                    slot,
                                    c.field_type.to_u8(),
                                    c.cells.column_value(dense),
                                );
                            }
                            blk_cells.push((cid, CellRef::of(&c.cells, dense)));
                        }
                        None => {
                            if let Some(slot) = meta.slot {
                                stamp.push_overflow(slot, c.cells.value(dense)?);
                            }
                        }
                    }
                }
                // The row's run-form cells reach the page through `blk_runs`;
                // only those of a per-row slot are stamped here, row by row.
                for &(rc, entry) in &t.tracked_row[set] {
                    let values = t.batch.run_columns()[rc].values();
                    let meta = &t.meta[rc];
                    let Some(slot) = meta.slot else {
                        continue;
                    };
                    if meta.column_id.is_some() {
                        stamp.push_columnar(
                            slot,
                            values.field_type().to_u8(),
                            values.column_value(entry),
                        );
                    } else {
                        stamp.push_overflow(slot, values.value(entry)?);
                    }
                }
                for (k, v) in &b.residual_attrs[local] {
                    if let Some(&slot) = tracked_slot.get(k.as_str()) {
                        stamp.push_overflow(slot, v.clone());
                    }
                }
                blk_cell_ends.push(blk_cells.len() as u32);
                stamp.finish(
                    &stamp_index,
                    seeds.map_or(&EMPTY_STREAM_SEED, |s| &s.0),
                    &mut StampOut {
                        indexed: &mut blk_indexed,
                        stat: &mut blk_stat,
                        key: &mut row_keys,
                    },
                );
                blk_stat.extend_from_slice(const_stat.get(const_range).unwrap_or(&[]));
                if let Some(plan) = key_plan.as_mut() {
                    for (field, key8) in row_keys.drain(..) {
                        plan.push(field, key8);
                    }
                    plan.push_trace(g_trace[grow]);
                }
                blk_indexed_ends.push(blk_indexed.len() as u32);
                blk_stat_ends.push(blk_stat.len() as u32);
            }
            if let Some(plan) = key_plan.as_mut() {
                plan.seal_block(blk_idx_u32);
            }

            // Present columns, their FIELD_DIR occurrence and block counts,
            // and the block's plans: every column with a cell or a stat
            // winner here, in column id order, which is `columns` order.
            blk_col_cells.fill(0);
            blk_col_stat.fill(false);
            for (cid, _) in &blk_cells {
                if let Some(cells) =
                    blk_col_cells.get_mut(cid.wrapping_sub(FIRST_DYNAMIC_COL) as usize)
                {
                    *cells += 1;
                }
            }
            for r in &blk_runs {
                if let Some(cells) =
                    blk_col_cells.get_mut(r.column_id.wrapping_sub(FIRST_DYNAMIC_COL) as usize)
                {
                    *cells += r.rows.len() as u64;
                }
            }
            for (cid, _) in &blk_stat {
                if let Some(stat) =
                    blk_col_stat.get_mut(cid.wrapping_sub(FIRST_DYNAMIC_COL) as usize)
                {
                    *stat = true;
                }
            }
            plans.clear();
            for (((_, ty, cid), &cells), &stat) in
                columns.iter().zip(&blk_col_cells).zip(&blk_col_stat)
            {
                if cells > 0 {
                    *col_present.entry(*cid).or_insert(0) += cells;
                    *col_blocks.entry(*cid).or_insert(0) += 1;
                }
                if cells > 0 || stat {
                    plans.push(ColumnPlan {
                        column_id: *cid,
                        ty: *ty,
                    });
                }
            }

            // Column-major fixed inputs, gathered by the sort permutation.
            refill(&mut ts_v, block_rows.iter().map(|&g| g_ts[g]));
            refill(&mut obs_v, block_rows.iter().map(|&g| g_obs[g]));
            refill(&mut sref_v, block_rows.iter().map(|&g| g_stream_ref[g]));
            refill(&mut sev_v, block_rows.iter().map(|&g| g_sev[g]));
            refill(&mut flags_v, block_rows.iter().map(|&g| g_flags[g]));
            refill(&mut sevtext_v, block_rows.iter().map(|&g| g_sevtext[g]));
            refill(&mut body_v, block_rows.iter().map(|&g| g_body[g]));
            refill(
                &mut trace_present_v,
                block_rows.iter().map(|&g| g_trace[g].is_some()),
            );
            refill(
                &mut trace_vals_v,
                block_rows.iter().filter_map(|&g| g_trace[g]),
            );
            refill(
                &mut span_present_v,
                block_rows.iter().map(|&g| g_span[g].is_some()),
            );
            refill(
                &mut span_vals_v,
                block_rows.iter().filter_map(|&g| g_span[g]),
            );
            refill(
                &mut raw_present_v,
                block_rows
                    .iter()
                    .map(|&g| g_attrs_raw.get(g).is_some_and(Option::is_some)),
            );
            refill(
                &mut raw_vals_v,
                block_rows
                    .iter()
                    .filter_map(|&g| g_attrs_raw.get(g).and_then(|raw| raw.as_deref())),
            );

            // Every dict-path plan's ids, one Option<index> per block row,
            // then each plan's slice of them for `str_dicts_v`.
            blk_dict_ids.clear();
            for p in &plans {
                let plan_idx = plan_of_cid[&p.column_id];
                if plan_uses_dict[plan_idx] {
                    blk_dict_ids.extend(block_rows.iter().map(|&g| col_dict_ids[plan_idx][g]));
                }
            }
            let mut str_dicts_v: Vec<Option<BlockStrDict<'_>>> =
                recycle(std::mem::take(&mut str_dicts_spare));
            let mut ids_rest: &[Option<u32>] = &blk_dict_ids;
            for p in &plans {
                let plan_idx = plan_of_cid[&p.column_id];
                str_dicts_v.push(if plan_uses_dict[plan_idx] {
                    let (ids, rest) = ids_rest.split_at(block_rows.len());
                    ids_rest = rest;
                    Some(BlockStrDict {
                        dict: &global_dict[plan_idx],
                        ids,
                    })
                } else {
                    None
                });
            }

            let input = BorrowedBlockInput {
                n: block_rows.len(),
                ts: &ts_v,
                observed_ts: &obs_v,
                stream_ref: &sref_v,
                severity_num: &sev_v,
                flags: &flags_v,
                severity_text: &sevtext_v,
                body: &body_v,
                trace_present: &trace_present_v,
                trace_vals: &trace_vals_v,
                span_present: &span_present_v,
                span_vals: &span_vals_v,
                attrs_raw_present: &raw_present_v,
                attrs_raw_vals: &raw_vals_v,
                plans: &plans,
                cells: &blk_cells,
                cell_ends: &blk_cell_ends,
                stat_cells: &blk_stat,
                stat_ends: &blk_stat_ends,
                str_dicts: &str_dicts_v,
            };
            clock.lap(Section::ColumnBuild);
            let out = encoder.borrowed_runs(
                &input,
                &blk_runs,
                self.cfg.zstd_level,
                self.cfg.page_choice,
            )?;
            str_dicts_spare = recycle(str_dicts_v);
            clock.lap(Section::PageEncode);

            // POSTINGS over each row's merged-view indexed terms, in its own
            // pass ahead of the timed bloom region below and never inside it,
            // for the same reason as the row path: `bloom_total_ns` reports
            // bloom construction alone (issue #1516). Same unconditional
            // second traversal, same "not yet measured against #1511" caveat
            // as `build_object`'s POSTINGS pass. A term maps to a set of
            // blocks and the cap test is monotone in distinct terms, so the
            // constant slots' terms, stamped once per (set, stream), go in
            // after the rows' own (ADR-3853 R4 item 9).
            let mut terms_start = 0usize;
            let row_terms = (0..block_rows.len()).map(|li| {
                let terms_end = blk_indexed_ends
                    .get(li)
                    .map_or(terms_start, |end| *end as usize);
                let terms = blk_indexed.get(terms_start..terms_end).unwrap_or(&[]);
                terms_start = terms_end;
                terms
            });
            for terms in row_terms.chain(std::iter::once(const_terms.as_slice())) {
                for (cid, v) in terms {
                    if postings_capped.contains(cid) {
                        continue;
                    }
                    let field_map = postings_terms.entry(*cid).or_default();
                    field_map
                        .entry(term_key(v))
                        .or_default()
                        .insert(blk_idx_u32);
                    if field_map.len() > self.cfg.postings_max_distinct {
                        postings_terms.remove(cid);
                        postings_capped.insert(*cid);
                    }
                }
            }

            clock.lap(Section::Postings);

            // Bloom over body, severity_text, and string columns.
            #[cfg(feature = "stage-timing")]
            let bloom_start = std::time::Instant::now();
            let mut builder = BloomBuilder::new(self.cfg.bloom_seed);
            if let Some(s) = sink.as_deref_mut() {
                s.begin_block();
            }
            if self.token_blooms || sink.is_some() {
                for &g in block_rows {
                    let body = g_body[g];
                    match (self.token_blooms, sink.as_deref_mut()) {
                        (true, None) => insert_text(&mut builder, COL_BODY, body),
                        (true, Some(s)) => {
                            s.begin_row();
                            insert_text_sink(&mut builder, COL_BODY, body, s);
                        }
                        // No bloom to share the tokenization with: tokenize
                        // the body once for the sink alone.
                        (false, Some(s)) => {
                            s.begin_row();
                            crate::tokenizer::for_each_token_bytes(body, |tok| s.token(tok));
                        }
                        (false, None) => {}
                    }
                    if self.token_blooms {
                        insert_text(&mut builder, COL_SEVERITY_TEXT, g_sevtext[g]);
                    }
                }
            }
            clock.lap(Section::Bloom(BloomStage::Feed));
            if self.token_blooms {
                // String-column bloom from the block's borrowed cells, fed
                // column by column in block row order. The builder stages a
                // set of distinct keys, so this sets the same bits as the row
                // path's order; it keeps one column's repeats in the value
                // front cache, which interleaving every column's values would
                // evict. A cell equal to the previous cell of its column in
                // the block stages nothing new and is skipped. Dict-path Str
                // columns are tokenized per distinct value below instead.
                for (cid, cell) in &blk_cells {
                    let col = cid.wrapping_sub(FIRST_DYNAMIC_COL) as usize;
                    if let CellRef::Str(bytes) = cell
                        && cell_bloom.get(col).copied().unwrap_or(false)
                        && let Some(vals) = bloom_cells.get_mut(col)
                    {
                        vals.push(bytes);
                    }
                }
                // Run cells once per (set, block): every stretch of a set
                // holds the same cells, so its first stretch stages them all.
                for r in blk_bloom_runs.iter().filter_map(|&i| blk_runs.get(i)) {
                    let col = r.column_id.wrapping_sub(FIRST_DYNAMIC_COL) as usize;
                    if let CellRef::Str(bytes) = r.cell
                        && cell_bloom.get(col).copied().unwrap_or(false)
                        && let Some(vals) = bloom_cells.get_mut(col)
                    {
                        vals.push(bytes);
                    }
                }
            }
            clock.lap(Section::Bloom(BloomStage::Gather));
            if self.token_blooms {
                for ((_, _, cid), vals) in columns.iter().zip(bloom_cells.iter_mut()) {
                    let mut prev: Option<&[u8]> = None;
                    for bytes in vals.drain(..) {
                        if prev != Some(bytes) {
                            insert_text(&mut builder, *cid, bytes);
                            prev = Some(bytes);
                        }
                    }
                }
                // Dict-path Str columns: tokenize each distinct value present in the
                // block exactly once. Bloom bit setting is idempotent, so these set
                // the same bits the per-row path would, at per-distinct cost.
                for p in &plans {
                    let plan_idx = plan_of_cid[&p.column_id];
                    if !(plan_uses_dict[plan_idx] && matches!(p.ty, FieldType::Str))
                        || bloom_skip.binary_search(&p.column_id).is_ok()
                    {
                        continue;
                    }
                    let bloomed = &mut dict_bloomed[plan_idx];
                    for &g in block_rows {
                        // An entry with no mark is fed every time: the bloom
                        // stages a set, so a repeat sets no new bit.
                        if let Some(gid) = col_dict_ids[plan_idx][g]
                            && bloomed.get_mut(gid as usize).is_none_or(|mark| {
                                std::mem::replace(mark, blk_idx_u32 + 1) != blk_idx_u32 + 1
                            })
                        {
                            insert_text(
                                &mut builder,
                                p.column_id,
                                &global_dict[plan_idx][gid as usize],
                            );
                        }
                    }
                }
            }
            clock.lap(Section::Bloom(BloomStage::Feed));
            if let Some(s) = sink.as_deref_mut() {
                s.end_block();
            }
            bloom_probe::record(&builder);
            bloom_staging.add_block(builder.staging_counts());
            #[cfg(feature = "stage-timing")]
            bloom_keys.add_block(&builder);
            bloom_entries.push(builder.finish_exact());
            #[cfg(feature = "stage-timing")]
            {
                bloom_total_ns +=
                    u64::try_from(bloom_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                bloom_blocks += 1;
            }
            clock.lap(Section::Bloom(BloomStage::Finish));

            for &g in block_rows {
                min_ts = min_ts.min(g_ts[g]);
                max_ts = max_ts.max(g_ts[g]);
                min_obs = min_obs.min(g_obs[g]);
                max_obs = max_obs.max(g_obs[g]);
                first_blk.entry(g_stream_ref[g]).or_insert(blk_idx_u32);
                last_blk.insert(g_stream_ref[g], blk_idx_u32);
            }

            clock.lap(Section::Framing);
            blocks.push(out);
            clock.lap(Section::GroupLayout);
        }

        // Everything per row is read for the last time in or before the loop
        // above: the gathered row arrays, the permutation, the dictionaries
        // and their per-row ids, and the per-batch column metadata. The
        // block's fixed-input buffers go first: `raw_vals_v` borrows
        // `g_attrs_raw`.
        drop(ts_v);
        drop(obs_v);
        drop(sref_v);
        drop(sev_v);
        drop(flags_v);
        drop(sevtext_v);
        drop(body_v);
        drop(trace_present_v);
        drop(trace_vals_v);
        drop(span_present_v);
        drop(span_vals_v);
        drop(raw_present_v);
        drop(raw_vals_v);
        drop(blk_dict_ids);
        drop(dict_bloomed);
        drop(perm);
        drop(g_ts);
        drop(g_obs);
        drop(g_sev);
        drop(g_flags);
        drop(g_trace);
        drop(g_span);
        drop(g_batch);
        drop(g_set);
        drop(g_stream_ref);
        drop(g_body);
        drop(g_sevtext);
        drop(g_attrs_raw);
        drop(g_est_dyn);
        drop(col_dict_ids);
        drop(global_dict);
        drop(col_meta);
        drop(col_rank);
        drop(body_cells);
        drop(body_rank);
        // So is the per-block scratch (stream_seeds via the per-row stamp
        // finish, the flat stat and indexed-term arrays via the drains and
        // the postings pass, the stamp scratch via `stamp.begin`/`stamp.finish`).
        drop(stream_seeds);
        drop(stamp);
        drop(blk_indexed);
        drop(blk_indexed_ends);
        drop(blk_stat);
        drop(blk_stat_ends);
        clock.lap(Section::ColumnBuild);

        // STREAM_DIR, encoded directly from the blobs `streams` already
        // borrows from the batches (ADR-2467 decision 5): no owned
        // `StreamEntry` is built, and the directory bytes are produced right
        // before the section is written.
        let total_blocks = spans.len() as u32;
        let stream_dir_entries: Vec<BorrowedStreamEntry<'_>> = streams
            .iter()
            .enumerate()
            .map(|(i, (id, blob))| {
                let r = i as u32;
                BorrowedStreamEntry {
                    stream_id: *id,
                    blob,
                    first_blk: first_blk.get(&r).copied().unwrap_or(0),
                    last_blk: last_blk
                        .get(&r)
                        .copied()
                        .unwrap_or(total_blocks.saturating_sub(1)),
                }
            })
            .collect();
        // Last read of the per-stream block-range maps and of `streams`
        // itself: `stream_dir_entries` holds plain `&[u8]` copies, not a
        // borrow of the `streams` map container.
        drop(first_blk);
        drop(last_blk);
        drop(streams);

        // FIELD_DIR: one entry per in-budget column, sorted by (origin, name,
        // type).
        let field_entries: Vec<FieldEntry> = columns
            .iter()
            .enumerate()
            .map(|(i, (name, ty, cid))| {
                let present = col_present.get(cid).copied().unwrap_or(0);
                let null_count = (total_rows as u64).saturating_sub(present);
                FieldEntry {
                    origin: if i < body_columns.len() {
                        FieldOrigin::BodyPath
                    } else {
                        FieldOrigin::Attribute
                    },
                    name: name.clone(),
                    ty: *ty,
                    column_id: *cid,
                    present_blocks: col_blocks.get(cid).copied().unwrap_or(0),
                    null_count,
                }
            })
            .collect();
        let field_dir = sorted_field_dir(field_entries);

        clock.lap(Section::Framing);
        let (blocks_bytes, l0, page_dir) = blocks.finish_checked()?;
        clock.lap(Section::GroupLayout);
        let skip = SkipIndex::build(l0);
        clock.lap(Section::SkipKeyIdx);

        let postings_capped_fields = postings_capped.len() as u32;
        let mut postings_fields: BTreeMap<u32, FieldTerms> = BTreeMap::new();
        let mut postings_indexed_fields: u32 = 0;
        let mut postings_distinct_total: u64 = 0;
        let mut postings_distinct_max: u32 = 0;
        for &cid in &indexed_column_ids {
            if postings_capped.contains(&cid) {
                postings_fields.insert(cid, FieldTerms::Capped);
            } else {
                let map = postings_terms.remove(&cid).unwrap_or_default();
                let distinct = map.len() as u32;
                postings_indexed_fields += 1;
                postings_distinct_total += u64::from(distinct);
                postings_distinct_max = postings_distinct_max.max(distinct);
                postings_fields.insert(cid, FieldTerms::Terms(map));
            }
        }
        // Last read of the postings accumulators.
        drop(postings_terms);
        drop(postings_capped);
        clock.lap(Section::Postings);

        // Assemble sections as BLOCKS, KEY_IDX, POSTINGS, BLOOM, SKIP_IDX,
        // PAGE_DIR, STREAM_DIR, FIELD_DIR, so that one tail probe reaches every
        // directory whatever the index sizes (ADR-0699, 2026-10-24 amendment).
        let mut object = Vec::new();
        let mut sections: Vec<SectionDesc> = Vec::new();

        let stream_dir_raw = StreamDir::encode_borrowed(&stream_dir_entries);
        drop(stream_dir_entries);
        let field_dir_raw = field_dir.encode(self.write_version.number());
        drop(field_dir);
        clock.lap(Section::Framing);
        let stream_dir_stored = compress(&stream_dir_raw, self.cfg.zstd_level)?;
        drop(stream_dir_raw);
        let field_dir_stored = compress(&field_dir_raw, self.cfg.zstd_level)?;
        drop(field_dir_raw);
        clock.lap(Section::Zstd);
        push_section(
            &mut object,
            &mut sections,
            kind::BLOCKS,
            &Stored::raw(blocks_bytes),
        );
        clock.lap(Section::Framing);
        push_key_idx(
            &mut object,
            &mut sections,
            key_plan,
            self.key_idx_bucket_cap,
        )?;
        clock.lap(Section::SkipKeyIdx);
        let mut postings_bytes_len: u64 = 0;
        if !indexed_column_ids.is_empty() {
            let postings_bytes = encode_postings_section(
                &postings_fields,
                self.cfg.postings_stride,
                self.cfg.zstd_level,
            )?;
            postings_bytes_len = postings_bytes.len() as u64;
            clock.lap(Section::Postings);
            push_section(
                &mut object,
                &mut sections,
                kind::POSTINGS,
                &Stored::raw(postings_bytes),
            );
            clock.lap(Section::Framing);
        }
        let bloom_bytes = encode_rlog_bloom_section(&bloom_covered, &bloom_entries);
        drop(bloom_entries);
        clock.lap(Section::Bloom(BloomStage::SectionEncode));
        push_section(
            &mut object,
            &mut sections,
            kind::BLOOM,
            &Stored::raw(bloom_bytes),
        );
        clock.lap(Section::Framing);
        let skip_raw = skip.encode();
        drop(skip);
        clock.lap(Section::SkipKeyIdx);
        let skip_stored = compress(&skip_raw, self.cfg.zstd_level)?;
        drop(skip_raw);
        clock.lap(Section::Zstd);
        push_section(&mut object, &mut sections, kind::SKIP_IDX, &skip_stored);
        drop(skip_stored);
        // PAGE_DIR is mandatory (ADR-0699 decision 2). Compressed as a whole
        // section under the section crc, like SKIP_IDX: it is read whole on
        // every open.
        let page_dir_raw = page_dir.encode();
        drop(page_dir);
        clock.lap(Section::Framing);
        let page_dir_stored = compress(&page_dir_raw, self.cfg.zstd_level)?;
        drop(page_dir_raw);
        clock.lap(Section::Zstd);
        push_section(&mut object, &mut sections, kind::PAGE_DIR, &page_dir_stored);
        drop(page_dir_stored);
        push_section(
            &mut object,
            &mut sections,
            kind::STREAM_DIR,
            &stream_dir_stored,
        );
        drop(stream_dir_stored);
        push_section(
            &mut object,
            &mut sections,
            kind::FIELD_DIR,
            &field_dir_stored,
        );
        drop(field_dir_stored);

        let footer = LogFooter {
            version: self.write_version.number(),
            tenant_hash: self.identity.tenant_hash,
            shard: self.identity.shard,
            writer_id: self.identity.writer_id,
            writer_epoch: self.identity.writer_epoch,
            writer_seq: self.identity.writer_seq,
            min_ts_ns: min_ts,
            max_ts_ns: max_ts,
            min_observed_ts_ns: min_obs,
            max_observed_ts_ns: max_obs,
            record_count: total_rows as u64,
            block_count: u64::from(total_blocks),
            stream_count: sorted_ids.len() as u64,
            sections,
            level,
            input_set_hash,
            part_index,
            sort_descriptor: self.sort_descriptor.clone(),
            clustering_generation: self.clustering_generation,
            body_paths: body_columns.body_paths(),
            unknown_section_kinds: Vec::new(),
        };
        write_footer_and_trailer(&mut object, &footer);
        clock.lap(Section::Framing);
        Ok((
            object,
            WriteStats {
                postings_capped_fields,
                postings_bytes: postings_bytes_len,
                postings_indexed_fields,
                postings_distinct_total,
                postings_distinct_max,
                dynamic_columns_used,
                dynamic_columns_overflowed,
                body_paths_over_cap: body_columns.over_cap(),
                bodies_unparsed: body_columns.unparsed(),
                #[cfg(feature = "stage-timing")]
                bloom_total_ns,
                #[cfg(feature = "stage-timing")]
                bloom_blocks,
            },
            EncodeStats {
                sections: clock.sections,
                bloom_stages: clock.bloom_stages,
                bloom: bloom_staging,
                #[cfg(feature = "stage-timing")]
                sections_cpu: clock.sections_cpu,
                #[cfg(feature = "stage-timing")]
                page_jobs_off_thread: 0,
                #[cfg(feature = "stage-timing")]
                page_jobs_off_thread_cpu_ns: 0,
                #[cfg(feature = "stage-timing")]
                bloom_keys,
            },
        ))
    }
}

/// For each run column of `b`, whether the set of some run lists it.
fn listed_run_columns(b: &RunLogBatch) -> Vec<bool> {
    let mut listed = vec![false; b.run_columns().len()];
    for k in 0..b.num_runs() {
        if let Some((_, set)) = b.run(k) {
            for &(column, _) in b.set(set as usize) {
                if let Some(l) = listed.get_mut(column as usize) {
                    *l = true;
                }
            }
        }
    }
    listed
}

/// Slot-indexed: the tracked slots the stamp resolves row by row. A slot is
/// per row when some occurrence of its name anywhere in the object varies by
/// row or folds into `attrs_raw`: a cell-tier column with a present cell, a
/// listed run column past the column budget, or a residual attribute. Every
/// other slot takes its occurrences from constant sets and the stream layer
/// only, so its stamp outputs are a function of (set, stream) and are stamped
/// once per (set, stream, block). A per-row slot stamped once per set instead
/// would, on a row whose occurrence another tier overrides, emit the set's or
/// the stream's value as a POSTINGS term, KEY_IDX key or NumStat winner the
/// expansion does not have there (ADR-3853 R4 item 9).
fn per_row_slots(
    batches: &[RunLogBatch],
    column_of: &ColumnIndex,
    tracked_slot: &HashMap<&str, u32>,
    slots: usize,
) -> Vec<bool> {
    let mut per_row = vec![false; slots];
    let mut mark = |name: &str| {
        if let Some(&slot) = tracked_slot.get(name)
            && let Some(m) = per_row.get_mut(slot as usize)
        {
            *m = true;
        }
    };
    for b in batches {
        for c in &b.cells().dyn_columns {
            if !c.cells.is_empty() {
                mark(&c.name);
            }
        }
        for (c, listed) in b.run_columns().iter().zip(listed_run_columns(b)) {
            if listed && column_lookup(column_of, c.name(), c.field_type().to_u8()).is_none() {
                mark(c.name());
            }
        }
        for extras in &b.cells().residual_attrs {
            for (k, _) in extras {
                mark(k);
            }
        }
    }
    per_row
}

const NO_RUN_ENTRY: u32 = u32::MAX;

/// One pushed batch's run tier as the columnar build reads it: the dynamic
/// columns of [`RunLogBatch::to_columnar`] without expanding them. Expansion
/// keeps each cell-tier column in place, holding the run values of its
/// `(name, type)` too, and appends the run columns some run's set lists and
/// no cell-tier column shares, in `(name, type)` order.
struct RunTier<'a> {
    batch: &'a RunLogBatch,
    /// `entries[rc][s]`: the table entry set `s` gives run column `rc`, or
    /// [`NO_RUN_ENTRY`].
    entries: Vec<Vec<u32>>,
    /// Per cell-tier column, the run column of its `(name, type)` that some
    /// run's set lists.
    cell_run: Vec<Option<usize>>,
    /// The run columns some run's set lists and no cell-tier column shares,
    /// ascending.
    run_only: Vec<usize>,
    /// Per run column, its in-budget dynamic column and tracked slot.
    meta: Vec<DynColMeta>,
    /// Per set, its `(run column, entry)` pairs whose name has a tracked
    /// slot the stamp resolves row by row (`per_row` in [`per_row_slots`]).
    tracked_row: Vec<Vec<(usize, usize)>>,
    /// Per set, its `(run column, entry)` pairs whose name has any other
    /// tracked slot: stamped once per (set, stream, block).
    tracked_const: Vec<Vec<(usize, usize)>>,
}

impl<'a> RunTier<'a> {
    fn new(
        batch: &'a RunLogBatch,
        column_of: &ColumnIndex,
        tracked_slot: &HashMap<&str, u32>,
        per_row: &[bool],
    ) -> Self {
        let columns = batch.run_columns();
        let mut entries = vec![vec![NO_RUN_ENTRY; batch.num_sets()]; columns.len()];
        for s in 0..batch.num_sets() {
            for &(rc, entry) in batch.set(s) {
                if let Some(e) = entries.get_mut(rc as usize).and_then(|e| e.get_mut(s)) {
                    *e = entry;
                }
            }
        }
        let listed = listed_run_columns(batch);
        let cells = &batch.cells().dyn_columns;
        let mut cell_run = vec![None; cells.len()];
        let mut run_only = Vec::new();
        for (rc, column) in columns.iter().enumerate() {
            if !listed[rc] {
                continue;
            }
            match cells
                .iter()
                .position(|c| c.name == column.name() && c.field_type == column.field_type())
            {
                Some(ci) => cell_run[ci] = Some(rc),
                None => run_only.push(rc),
            }
        }
        let meta: Vec<DynColMeta> = columns
            .iter()
            .map(|c| DynColMeta {
                column_id: column_lookup(column_of, c.name(), c.field_type().to_u8()),
                slot: tracked_slot.get(c.name()).copied(),
            })
            .collect();
        let mut tracked_row = vec![Vec::new(); batch.num_sets()];
        let mut tracked_const = vec![Vec::new(); batch.num_sets()];
        for s in 0..batch.num_sets() {
            for &(rc, entry) in batch.set(s) {
                let (rc, entry) = (rc as usize, entry as usize);
                let Some(slot) = meta.get(rc).and_then(|m| m.slot) else {
                    continue;
                };
                if per_row.get(slot as usize).copied().unwrap_or(true) {
                    tracked_row[s].push((rc, entry));
                } else {
                    tracked_const[s].push((rc, entry));
                }
            }
        }
        RunTier {
            batch,
            entries,
            cell_run,
            run_only,
            meta,
            tracked_row,
            tracked_const,
        }
    }

    /// The table entry set `set` gives run column `rc`.
    fn entry(&self, rc: usize, set: u32) -> Option<usize> {
        match self.entries[rc][set as usize] {
            NO_RUN_ENTRY => None,
            e => Some(e as usize),
        }
    }

    /// Calls `f(row, cells, slot)` for every present cell of the expanded
    /// column of run column `rc`, merged with `cell`'s cells, in row order.
    fn for_each_cell(
        &self,
        cell: Option<&'a DynColumn>,
        rc: usize,
        mut f: impl FnMut(usize, &'a DynCells, usize) -> Result<(), LogSegError>,
    ) -> Result<(), LogSegError> {
        let table = self.batch.run_columns()[rc].values();
        let mut slot = 0usize;
        for k in 0..self.batch.num_runs() {
            let Some((rows, set)) = self.batch.run(k) else {
                continue;
            };
            if let Some(entry) = self.entry(rc, set) {
                for row in rows {
                    f(row, table, entry)?;
                }
                continue;
            }
            let Some(c) = cell else {
                continue;
            };
            for row in rows {
                if c.validity.get(row) {
                    f(row, &c.cells, slot)?;
                    slot += 1;
                }
            }
        }
        Ok(())
    }
}

/// Dynamic-column index: type byte to (attribute name to column id). Nesting the
/// map this way (rather than keying one map on an owned `(String, u8)`) lets the
/// hot per-attribute probe in [`resolve_row`] borrow the name as `&str` through
/// `String: Borrow<str>`, so a lookup allocates nothing and hashes the name once.
/// Keying a single `(String, u8)` map instead forces an owned key -- a String
/// clone and heap allocation -- on every probe, which a ClickBench load
/// (105 attributes per row over 2M rows, 200M+ probes) spent ~8.3% of all CPU on
/// (issue #570). The outer map has at most one entry per [`FieldType`] variant,
/// so its lookup is effectively free.
type ColumnIndex = HashMap<u8, HashMap<String, u32>>;

/// Everything the columnar per-row loop needs about one batch column, resolved
/// once per `(batch, column)` instead of once per cell: the in-budget dynamic
/// column its `(name, type)` takes (`None` when it overflowed the budget, so
/// its cells fold into `attrs_raw`), and the tracked slot of its name (`None`
/// when the name is neither indexed nor NumStat-eligible).
struct DynColMeta {
    column_id: Option<u32>,
    slot: Option<u32>,
}

/// Resolves one `(name, type byte)` pair to its dynamic column id, borrowing the
/// name rather than cloning it. `None` when the pair took no in-budget column
/// (overflowed, or never given one). This is the read half of [`ColumnIndex`];
/// keep every probe going through it so no call site reconstructs an owned key.
fn column_lookup(column_of: &ColumnIndex, name: &str, ty_byte: u8) -> Option<u32> {
    column_of.get(&ty_byte).and_then(|m| m.get(name)).copied()
}

/// Replaces `buf`'s contents with `items`, on the allocation it already has
/// when that is large enough.
fn refill<T>(buf: &mut Vec<T>, items: impl Iterator<Item = T>) {
    buf.clear();
    buf.extend(items);
}

/// An empty `Vec` on `v`'s allocation, for elements that differ from `v`'s in
/// lifetime only. The standard library collects a `Vec`'s own iterator in
/// place when the two element types have one layout; were it to stop, this
/// would return a `Vec` with no allocation, which is still correct.
fn recycle<A, B>(mut v: Vec<A>) -> Vec<B> {
    v.clear();
    v.into_iter().filter_map(|_| None).collect()
}

/// Row `grow`'s overflow attributes. The per-row table is built on its first
/// use, so an object with no overflowing row holds none.
fn overflow_row(
    g_overflow: &mut Vec<Vec<(String, AttrValue)>>,
    total_rows: usize,
    grow: usize,
) -> &mut Vec<(String, AttrValue)> {
    if g_overflow.is_empty() {
        g_overflow.resize_with(total_rows, Vec::new);
    }
    &mut g_overflow[grow]
}

/// The object dictionary id of entry `local` of a batch column's dictionary.
/// `local_gid` holds one slot per entry of `dict.distinct`; `intern` is
/// called the first time an entry is asked for, so the object dictionary
/// takes its values in the order the column's cells first name them.
fn intern_local(
    local_gid: &mut [Option<u32>],
    dict: &StrColumnDict,
    local: u32,
    intern: &mut impl FnMut(&[u8]) -> u32,
) -> u32 {
    let local = local as usize;
    match local_gid[local] {
        Some(gid) => gid,
        None => {
            let gid = intern(&dict.distinct[local]);
            local_gid[local] = Some(gid);
            gid
        }
    }
}

/// Whether a stream-level-only attribute `(name, ty)` earns a dynamic column
/// even though no record carries it per-record. Two kinds qualify:
///
/// - an indexed name (ADR-0049 amendment), so [`StampScratch::finish`] can key
///   its merged-view postings by a column, and
/// - a numeric type (I64/F64/Bool), so the same pass has a column to key its
///   NumStat by.
///
/// The row path ([`RlogWriter::build_object`]) and the columnar path
/// ([`RlogWriter::build_object_columnar`]) both grant these columns, and the
/// rule has to be identical on both or the two would assign different columns
/// for the same records and break the byte-identity guarantee (ADR-0109
/// decision 7). It lives here, called from both, so it cannot drift.
fn stream_level_column_eligible(
    name: &str,
    ty: FieldType,
    indexed_names: &std::collections::HashSet<&str>,
) -> bool {
    indexed_names.contains(name) || matches!(ty, FieldType::I64 | FieldType::F64 | FieldType::Bool)
}

/// Resolves one record into storage form: dense stream ref, dynamic columns
/// split by type, overflow attributes canonicalized into `attrs_raw`, the
/// merged-view POSTINGS terms this record contributes, and its per-name NumStat
/// winners. Overflow attributes the `attrs_raw` decoder would refuse
/// ([`check_attrs_raw_decodable`]) refuse the record with that decoder's
/// error.
///
/// The last two are two projections of one merged view
/// ([`StampScratch::finish`]), not two independently derived answers: they must
/// not disagree about which value a reader resolves for a tracked name
/// (ADR-0095 decision 1). The columnar path stamps through the same scratch, so
/// the two paths cannot drift.
#[allow(clippy::too_many_arguments)]
fn resolve_row(
    r: &LogRecord,
    sorted_ids: &[LogStreamId],
    column_of: &ColumnIndex,
    slot_of: &HashMap<&str, u32>,
    index: &StampIndex,
    stream_seeds: &HashMap<LogStreamId, StreamSeed>,
    stamp: &mut StampScratch,
    key_out: &mut Vec<(u32, Key8)>,
) -> Result<ResolvedRow, LogSegError> {
    // A miss cannot happen: `build_object`'s only caller builds `sorted_ids`
    // from the stream ids of this same `self.records` slice before resolving
    // any of them, so `r.stream_id` is always already a member.
    let stream_ref = sorted_ids
        .binary_search(&r.stream_id)
        .map(|i| i as u32)
        .unwrap_or(0);
    let mut cols: BTreeMap<u32, ColumnValue> = BTreeMap::new();
    let mut overflow: Vec<(String, ravel_types::logstream::AttrValue)> = Vec::new();
    // Each *tracked* name this record carries -- indexed (POSTINGS) or
    // NumStat-eligible (ADR-0095 decision 1: `indexed_names` union
    // `numstat_names`), which is exactly the set `slot_of` keys -- has its own
    // occurrences pushed into the stamp scratch the same way the read side
    // reconstructs them: the columnar ones (those that took a fresh
    // dynamic-column slot, one per distinct type, each with its type byte kept
    // alongside its value) and the overflow ones (any type, duplicates and
    // budget overflow alike).
    stamp.begin();
    for (k, v) in &r.attrs {
        let (ty, cv) = resolve_value(v);
        let slot = slot_of.get(k.as_str()).copied();
        match column_lookup(column_of, k, ty.to_u8()) {
            Some(cid) if !cols.contains_key(&cid) => {
                if let Some(slot) = slot {
                    stamp.push_columnar(slot, ty.to_u8(), cv.clone());
                }
                cols.insert(cid, cv);
            }
            // Overflow column, or a duplicate (name,type) already columnar this
            // row: fold into attrs_raw so no value is lost.
            _ => {
                if let Some(slot) = slot {
                    stamp.push_overflow(slot, v.clone());
                }
                overflow.push((k.clone(), v.clone()));
            }
        }
    }
    let attrs_raw = if overflow.is_empty() {
        None
    } else {
        check_attrs_raw_decodable(&overflow)?;
        Some(canonical_attr_bytes(&overflow))
    };
    let mut indexed_terms: Vec<(u32, ColumnValue)> = Vec::new();
    let mut stat_winners: Vec<(u32, ColumnValue)> = Vec::new();
    stamp.finish(
        index,
        stream_seeds.get(&r.stream_id).unwrap_or(&EMPTY_STREAM_SEED),
        &mut StampOut {
            indexed: &mut indexed_terms,
            stat: &mut stat_winners,
            key: key_out,
        },
    );
    Ok(ResolvedRow {
        stream_ref,
        ts_ns: r.ts_ns,
        observed_ts_ns: r.observed_ts_ns,
        severity_num: r.severity_num,
        severity_text: r.severity_text.clone(),
        body: r.body.clone(),
        trace_id: r.trace_id,
        span_id: r.span_id,
        flags: r.flags,
        attrs_raw,
        columns: cols.into_iter().collect(),
        indexed_terms,
        stat_winners,
    })
}

/// The number of distinct [`FieldType`] byte values, the stride of
/// [`StampIndex::column_of_slot`]. Tied to the highest variant so a new
/// variant widens the stride instead of being silently dropped by
/// [`StampIndex::column`]; `field_type_span_covers_every_decodable_type`
/// pins it against the decoder.
const FIELD_TYPE_SPAN: usize = FieldType::Bytes as usize;

/// Sentinel for "no entry" in the slot-indexed tables below. A real index is a
/// position in a per-record occurrence list, so it never reaches this value.
const NO_ENTRY: u32 = u32::MAX;

/// Interns the tracked names (`indexed_names` union `numstat_names`, ADR-0095
/// decision 1, union the KEY_IDX attribute fields `key_names`) into slots,
/// returning the name-ascending slot table and the name-to-slot map.
///
/// Ascending slot order is ascending name order, which is the order the
/// merged view appends record-level winners in.
fn intern_tracked_names<'a>(
    indexed_names: &std::collections::HashSet<&'a str>,
    numstat_names: &std::collections::HashSet<&'a str>,
    key_names: &std::collections::HashSet<&'a str>,
) -> (Vec<&'a str>, HashMap<&'a str, u32>) {
    let mut names: Vec<&str> = indexed_names
        .iter()
        .chain(numstat_names.iter())
        .chain(key_names.iter())
        .copied()
        .collect();
    names.sort_unstable();
    names.dedup();
    let slot_of = names
        .iter()
        .enumerate()
        .map(|(i, n)| (*n, i as u32))
        .collect();
    (names, slot_of)
}

/// Everything the per-record stamp needs about a tracked name, precomputed per
/// object and read by slot.
///
/// Resolving a name to its dynamic column is a two-level hash probe over owned
/// `String` keys ([`column_lookup`]); done per record it costs one SipHash of
/// the name per resolved value. Here the whole `(slot, type byte)` cross
/// product is resolved once, at the column-index level, so the hot path indexes
/// a flat table instead (issue #1135).
struct StampIndex {
    /// Slot-indexed: the name may key a posting.
    indexed: Vec<bool>,
    /// Slot-indexed: the name may key a NumStat.
    numstat: Vec<bool>,
    /// Slot-indexed: the name's KEY_IDX `(field index, FieldType byte)`.
    key: Vec<Option<(u32, u8)>>,
    /// `slot * FIELD_TYPE_SPAN + (type byte - 1)` to the dynamic column that
    /// pair takes, exactly as [`column_lookup`] resolves it. `None` when the
    /// pair took no in-budget column.
    column_of_slot: Vec<Option<u32>>,
}

impl StampIndex {
    fn build(
        names: &[&str],
        indexed_names: &std::collections::HashSet<&str>,
        numstat_names: &std::collections::HashSet<&str>,
        key_plan: Option<&KeyIndexPlan>,
        column_of: &ColumnIndex,
    ) -> Self {
        let mut indexed = Vec::with_capacity(names.len());
        let mut numstat = Vec::with_capacity(names.len());
        let mut key = Vec::with_capacity(names.len());
        let mut column_of_slot = vec![None; names.len() * FIELD_TYPE_SPAN];
        for (slot, name) in names.iter().enumerate() {
            indexed.push(indexed_names.contains(name));
            numstat.push(numstat_names.contains(name));
            key.push(key_plan.and_then(|plan| plan.attr_field(name)));
            for ty in 0..FIELD_TYPE_SPAN {
                column_of_slot[slot * FIELD_TYPE_SPAN + ty] =
                    column_lookup(column_of, name, ty as u8 + 1);
            }
        }
        Self {
            indexed,
            numstat,
            key,
            column_of_slot,
        }
    }

    fn slots(&self) -> usize {
        self.indexed.len()
    }

    fn is_indexed(&self, slot: u32) -> bool {
        self.indexed.get(slot as usize).copied().unwrap_or(false)
    }

    fn is_numstat(&self, slot: u32) -> bool {
        self.numstat.get(slot as usize).copied().unwrap_or(false)
    }

    fn key(&self, slot: u32) -> Option<(u32, u8)> {
        self.key.get(slot as usize).copied().flatten()
    }

    fn column(&self, slot: u32, ty_byte: u8) -> Option<u32> {
        let ty = usize::from(ty_byte).checked_sub(1)?;
        if ty >= FIELD_TYPE_SPAN {
            return None;
        }
        self.column_of_slot
            .get(slot as usize * FIELD_TYPE_SPAN + ty)
            .copied()
            .flatten()
    }
}

/// One stream's tracked resource and scope pairs, in blob order, resolved to
/// `(type byte, value)` and keyed by tracked slot. This is the stream layer
/// every record's merged view is seeded from, decoded once per stream.
struct StreamSeed {
    entries: Vec<SeedEntry>,
    /// Slot-indexed: `entries` carries this slot at all. A record-level winner
    /// for a slot that is absent here appends to the POSTINGS terms instead of
    /// overriding an entry.
    has_slot: Vec<bool>,
    /// Slot-indexed: `entries` carries a scalar entry for this slot, the
    /// [`StreamSeed::has_slot`] of the reader's merged view.
    has_view_slot: Vec<bool>,
}

/// One resolved stream-level pair.
struct SeedEntry {
    slot: u32,
    ty_byte: u8,
    value: ColumnValue,
    /// The first entry for this slot. Duplicate names *within* the stream layer
    /// (the same key on both the resource and the scope) are kept as the blob
    /// carries them, and a record-level winner overrides only the first of
    /// them in the POSTINGS terms.
    first_of_slot: bool,
    /// The first scalar entry for this slot: where a record-level winner
    /// overrides the reader's merged view, as `merged_attrs` overrides the
    /// first matching entry of a stream layer that holds no nested values.
    first_in_view: bool,
    /// A top-level `Map` or `List` value. The reader's stream layer
    /// (`ravel_query::erasure::stream_identity_attrs`) drops these, so such an
    /// entry is outside the merged view: it feeds POSTINGS only, never
    /// KEY_IDX or the NumStat, and neither yields nor shadows their value.
    nested: bool,
}

/// The seed of a stream with no tracked pairs, and of a record whose stream is
/// absent from the seed map entirely.
static EMPTY_STREAM_SEED: StreamSeed = StreamSeed {
    entries: Vec::new(),
    has_slot: Vec::new(),
    has_view_slot: Vec::new(),
};

impl StreamSeed {
    fn build(
        pairs: impl IntoIterator<Item = (String, ravel_types::logstream::AttrValue)>,
        slot_of: &HashMap<&str, u32>,
        slots: usize,
    ) -> Self {
        let mut entries = Vec::new();
        let mut has_slot = vec![false; slots];
        let mut has_view_slot = vec![false; slots];
        for (k, v) in pairs {
            let Some(&slot) = slot_of.get(k.as_str()) else {
                continue;
            };
            let nested = matches!(
                v,
                ravel_types::logstream::AttrValue::Map(_)
                    | ravel_types::logstream::AttrValue::List(_)
            );
            let (ty, cv) = resolve_value(&v);
            let first_of_slot = !has_slot[slot as usize];
            has_slot[slot as usize] = true;
            let first_in_view = !nested && !has_view_slot[slot as usize];
            if !nested {
                has_view_slot[slot as usize] = true;
            }
            entries.push(SeedEntry {
                slot,
                ty_byte: ty.to_u8(),
                value: cv,
                first_of_slot,
                first_in_view,
                nested,
            });
        }
        Self {
            entries,
            has_slot,
            has_view_slot,
        }
    }

    /// Splits the seed by slot into the entries of the `per_row` slots and
    /// the rest. Both halves keep the whole seed's `has_slot` and
    /// `has_view_slot`, and each entry its first-of-slot marks, so a stamp
    /// fed one half and occurrences of that half's slots only emits, for
    /// those slots, the outputs the whole seed emits, in the same order among
    /// themselves: every output of [`StampScratch::finish`] depends on its
    /// own slot's entries and occurrences alone.
    fn split(self, per_row: &[bool]) -> (StreamSeed, StreamSeed) {
        let (row, constant): (Vec<SeedEntry>, Vec<SeedEntry>) = self
            .entries
            .into_iter()
            .partition(|e| per_row.get(e.slot as usize).copied().unwrap_or(true));
        (
            StreamSeed {
                entries: row,
                has_slot: self.has_slot.clone(),
                has_view_slot: self.has_view_slot.clone(),
            },
            StreamSeed {
                entries: constant,
                has_slot: self.has_slot,
                has_view_slot: self.has_view_slot,
            },
        )
    }

    fn carries(&self, slot: u32) -> bool {
        self.has_slot.get(slot as usize).copied().unwrap_or(false)
    }

    fn carries_in_view(&self, slot: u32) -> bool {
        self.has_view_slot
            .get(slot as usize)
            .copied()
            .unwrap_or(false)
    }
}

/// The per-record state of one tracked slot, held in a slot-indexed table on
/// [`StampScratch`] and reset through its `touched` list, so a record pays for
/// the slots it carries rather than for the object's whole slot table.
#[derive(Clone, Copy)]
struct SlotPick {
    /// Index into [`StampScratch::cols`] of the winning columnar occurrence.
    cols: u32,
    /// Type byte of the occurrence `cols` points at.
    cols_ty: u8,
    /// Index into [`StampScratch::over`] of the winning overflow occurrence.
    over: u32,
    /// Index into [`StampScratch::winners`] once the winner is materialized.
    winner: u32,
    /// A merged-view entry for this slot already reached the NumStat output.
    /// Only the first entry per name counts, matching `rlog_attrs::find_attr`.
    stat_seen: bool,
    /// A merged-view entry for this slot already reached the KEY_IDX output,
    /// under the same first-entry-per-name rule as `stat_seen`.
    key_seen: bool,
}

impl SlotPick {
    const EMPTY: SlotPick = SlotPick {
        cols: NO_ENTRY,
        cols_ty: 0,
        over: NO_ENTRY,
        winner: NO_ENTRY,
        stat_seen: false,
        key_seen: false,
    };

    /// Untouched by this record, so not yet on the `touched` reset list.
    fn is_empty(&self) -> bool {
        self.cols == NO_ENTRY
            && self.over == NO_ENTRY
            && self.winner == NO_ENTRY
            && !self.stat_seen
            && !self.key_seen
    }
}

/// The three per-record outputs of the stamp. Each is appended to, never
/// cleared here: the columnar path points the first two at one block's flat
/// arrays, the row path at the pair its [`ResolvedRow`] takes ownership of.
/// `key` takes the record's KEY_IDX `(field index, key8)` pairs.
struct StampOut<'a> {
    indexed: &'a mut Vec<(u32, ColumnValue)>,
    stat: &'a mut Vec<(u32, ColumnValue)>,
    key: &'a mut Vec<(u32, Key8)>,
}

/// The per-record declared-column stat stamp, and the buffers it reuses.
///
/// One record's tracked occurrences are pushed in
/// ([`StampScratch::push_columnar`] / [`StampScratch::push_overflow`], slot-
/// keyed, no name cloned), then [`StampScratch::finish`] reduces them to the
/// merged view and projects that view onto the POSTINGS terms and the SKIP_IDX
/// NumStat winners. Every buffer lives here and is cleared per record rather
/// than rebuilt, so the steady-state path allocates nothing (issue #1135).
#[derive(Default)]
struct StampScratch {
    /// This record's tracked columnar occurrences, `(slot, type byte, value)`,
    /// in encounter order.
    cols: Vec<(u32, u8, ColumnValue)>,
    /// This record's tracked overflow occurrences, `(slot, value)`, in
    /// encounter order.
    over: Vec<(u32, ravel_types::logstream::AttrValue)>,
    /// Slot-indexed pick table, sized once per object by
    /// [`StampScratch::prepare`].
    pick: Vec<SlotPick>,
    /// The slots this record touched, the only entries of `pick` that need
    /// resetting.
    touched: Vec<u32>,
    /// This record's winners, `(slot, type byte, value)`, ascending by slot.
    winners: Vec<(u32, u8, ColumnValue)>,
}

impl StampScratch {
    /// Sizes the slot-indexed table for an object's tracked-name count. Called
    /// once per object, before the first record.
    fn prepare(&mut self, slots: usize) {
        self.pick.clear();
        self.pick.resize(slots, SlotPick::EMPTY);
    }

    /// Starts a record's occurrence list.
    fn begin(&mut self) {
        self.cols.clear();
        self.over.clear();
    }

    /// One tracked occurrence that took an in-budget dynamic column.
    fn push_columnar(&mut self, slot: u32, ty_byte: u8, value: ColumnValue) {
        self.cols.push((slot, ty_byte, value));
    }

    /// One tracked occurrence that folded into `attrs_raw`: an overflow column,
    /// or a duplicate `(name, type)` already columnar on this record.
    fn push_overflow(&mut self, slot: u32, value: ravel_types::logstream::AttrValue) {
        self.over.push((slot, value));
    }

    /// Reduces this record's occurrences to its merged view and appends the two
    /// projections of that view to `out`.
    ///
    /// The record-level winner of a slot is whatever the read side already,
    /// deterministically produces: `rebuild_record` lays a record's own
    /// attributes out as its columnar entries in FIELD_DIR `(name bytes,
    /// type)`-ascending order, followed by its `attrs_raw` overflow entries in
    /// `encode_attrs`'s canonical `(key bytes, encoded value bytes)`-ascending
    /// order, and `rlog_attrs::merged_attrs` then folds that list last-wins by
    /// name. Restricted to one name, that combined order is: the columnar
    /// occurrences ascending by [`FieldType::to_u8`], then the overflow
    /// occurrences ascending by the frozen canonical encoding of the value
    /// ([`canonical_value_bytes`], which shares the exact comparator
    /// `encode_attrs` uses so the two cannot drift). The last entry of that
    /// order wins, so an overflow occurrence beats every columnar one, and
    /// within a tier the last occurrence of the maximum key wins. Making the
    /// write side predict this, rather than independently pick a winner over
    /// the original write-time occurrence order the on-disk format does not
    /// preserve, is the issue #333 fix (docs/adrs/0049-rlog-postings.md
    /// amendment 2026-08-20).
    ///
    /// The merged view then lays those winners over the stream layer with the
    /// precedence `ravel_sql::rlog_attrs::merged_attrs` produces over
    /// `ravel_query::erasure::stream_identity_attrs`: the stream seed's scalar
    /// entries first, in blob order (resource before scope), each slot's first
    /// one replaced by the record-level winner when the record carries one,
    /// then the winners of slots without a scalar seed entry, appended
    /// ascending by slot (which is ascending by name). A name absent from the
    /// record keeps its stream-level value rather than being dropped, and the
    /// record wins a collision. A nested (`Map`/`List`) seed entry is not in
    /// that view, as the reader drops it from the stream layer. The KEY_IDX
    /// keys and the NumStat winners are both read from that view, so the key a
    /// probe answers for and the stat's bounds are the value the declared
    /// column materializes. The POSTINGS terms are read from a superset of it:
    /// every seed entry, nested ones included, with the winner replacing the
    /// slot's first entry.
    fn finish(&mut self, index: &StampIndex, seed: &StreamSeed, out: &mut StampOut<'_>) {
        let Self {
            cols,
            over,
            pick,
            touched,
            winners,
        } = self;

        // Group the columnar occurrences by slot in one pass. Keeping the last
        // occurrence whose type byte is greater than or equal to the incumbent
        // is exactly what a stable sort by type byte followed by taking the
        // last entry produced.
        for (i, (slot, ty_byte, _)) in cols.iter().enumerate() {
            let Some(p) = pick.get_mut(*slot as usize) else {
                continue;
            };
            if p.cols == NO_ENTRY {
                touched.push(*slot);
                p.cols = i as u32;
                p.cols_ty = *ty_byte;
            } else if *ty_byte >= p.cols_ty {
                p.cols = i as u32;
                p.cols_ty = *ty_byte;
            }
        }

        // Same pass over the overflow occurrences, ordered by the canonical
        // encoding of a one-entry value set. Only a slot carrying two of them
        // (a key duplicated in `attrs_raw`) encodes anything at all: with one
        // occurrence there is nothing to order it against.
        for (i, (slot, value)) in over.iter().enumerate() {
            let Some(p) = pick.get_mut(*slot as usize) else {
                continue;
            };
            if p.cols == NO_ENTRY && p.over == NO_ENTRY {
                touched.push(*slot);
            }
            match over.get(p.over as usize) {
                None => p.over = i as u32,
                Some((_, incumbent)) => {
                    if canonical_value_bytes(value) >= canonical_value_bytes(incumbent) {
                        p.over = i as u32;
                    }
                }
            }
        }

        // Materialize each touched slot's winner, ascending by slot: the
        // overflow tier wins outright when the record has one.
        touched.sort_unstable();
        for &slot in touched.iter() {
            let Some(p) = pick.get_mut(slot as usize) else {
                continue;
            };
            let winner = if let Some((_, value)) = over.get(p.over as usize) {
                let (ty, cv) = resolve_value(value);
                (slot, ty.to_u8(), cv)
            } else if let Some((_, ty_byte, cv)) = cols.get(p.cols as usize) {
                (slot, *ty_byte, cv.clone())
            } else {
                continue;
            };
            p.winner = winners.len() as u32;
            winners.push(winner);
        }

        // POSTINGS terms, in order: the stream layer as the blob carries it,
        // nested entries included, with winners overriding in place, then the
        // record-only winners.
        for entry in &seed.entries {
            match winner_of(pick, winners, entry.slot).filter(|_| entry.first_of_slot) {
                Some((_, ty_byte, value)) => emit_postings(index, entry.slot, *ty_byte, value, out),
                None => emit_postings(index, entry.slot, entry.ty_byte, &entry.value, out),
            }
        }
        for (slot, ty_byte, value) in winners.iter() {
            if !seed.carries(*slot) {
                emit_postings(index, *slot, *ty_byte, value, out);
            }
        }

        // The reader's merged view, in order: the stream layer's scalar
        // entries with winners overriding in place, then the winners of slots
        // it holds no scalar for.
        for entry in &seed.entries {
            if entry.nested {
                continue;
            }
            let (ty_byte, value) =
                match winner_of(pick, winners, entry.slot).filter(|_| entry.first_in_view) {
                    Some((_, ty_byte, value)) => (*ty_byte, value),
                    None => (entry.ty_byte, &entry.value),
                };
            emit_view(index, pick, touched, entry.slot, ty_byte, value, out);
        }
        for (slot, ty_byte, value) in winners.iter() {
            if !seed.carries_in_view(*slot) {
                emit_view(index, pick, touched, *slot, *ty_byte, value, out);
            }
        }

        for &slot in touched.iter() {
            if let Some(p) = pick.get_mut(slot as usize) {
                *p = SlotPick::EMPTY;
            }
        }
        touched.clear();
        winners.clear();
        cols.clear();
        over.clear();
    }
}

/// The materialized record-level winner of `slot`, if the record carries one.
fn winner_of<'w>(
    pick: &[SlotPick],
    winners: &'w [(u32, u8, ColumnValue)],
    slot: u32,
) -> Option<&'w (u32, u8, ColumnValue)> {
    pick.get(slot as usize)
        .map(|p| p.winner)
        .filter(|w| *w != NO_ENTRY)
        .and_then(|w| winners.get(w as usize))
}

/// Projects one stream-layer or record-level entry onto the POSTINGS terms.
///
/// POSTINGS takes every indexed entry, including a name the resource and the
/// scope both carry and a nested stream-layer value the reader's merged view
/// drops: the term set a posting list holds may be a superset of what
/// `find_attr` resolves, which costs precision and never soundness (an extra
/// term keeps a block, it cannot drop one). A field with no matching dynamic
/// column contributes nothing; absence is legal, no posting for a field means
/// no pruning on it, never a wrong prune.
fn emit_postings(
    index: &StampIndex,
    slot: u32,
    ty_byte: u8,
    value: &ColumnValue,
    out: &mut StampOut<'_>,
) {
    if index.is_indexed(slot)
        && let Some(cid) = index.column(slot, ty_byte)
    {
        out.indexed.push((cid, value.clone()));
    }
}

/// Projects one entry of the reader's merged view onto the KEY_IDX keys and
/// the NumStat winners.
///
/// The NumStat takes only the first entry per name, matching
/// `rlog_attrs::find_attr`, which is how a declared typed column resolves the
/// name. A resolved value of a non-numeric type (a string or bytes occurrence
/// that outranked the numeric one) yields no entry at all, so the name's
/// numeric column gets none either and the row counts as a null there -- which
/// is exactly what a reader materializing that typed column produces for the
/// row. A value whose own type has no in-budget column likewise yields no
/// entry, again matching the read side (no column, no value). The
/// first-per-name mark is taken before those two checks, so a first entry that
/// yields nothing still shadows any later entry for the name.
///
/// KEY_IDX takes the first entry per name by the same rule, from the value's
/// own type rather than a column: a first entry of a type other than the
/// field's declared one yields no key and shadows every later entry.
fn emit_view(
    index: &StampIndex,
    pick: &mut [SlotPick],
    touched: &mut Vec<u32>,
    slot: u32,
    ty_byte: u8,
    value: &ColumnValue,
    out: &mut StampOut<'_>,
) {
    if let Some((field, key_ty)) = index.key(slot)
        && let Some(p) = pick.get_mut(slot as usize)
        && !p.key_seen
    {
        if p.is_empty() {
            touched.push(slot);
        }
        p.key_seen = true;
        if ty_byte == key_ty
            && let Some(key8) = key8_of(value)
        {
            out.key.push((field, key8));
        }
    }
    if !index.is_numstat(slot) {
        return;
    }
    let Some(p) = pick.get_mut(slot as usize) else {
        return;
    };
    if p.stat_seen {
        return;
    }
    if p.is_empty() {
        // A slot the record does not carry, reached through the stream layer
        // alone: it needs resetting too.
        touched.push(slot);
    }
    p.stat_seen = true;
    if !matches!(
        FieldType::from_u8(ty_byte),
        Some(FieldType::I64 | FieldType::F64 | FieldType::Bool)
    ) {
        return;
    }
    if let Some(cid) = index.column(slot, ty_byte) {
        out.stat.push((cid, value.clone()));
    }
}

/// A test-only handle on the writer's bloom text insert, used by the
/// allocation pin (`tests/bloom_insert_alloc_pin.rs`), which has to drive the
/// insert alone: the block encode around it allocates by construction. It
/// also reads back the staging counts of the blooms the writer built, for
/// the staging-count tests (`tests/bloom_staging_cluster.rs`).
///
/// Not part of the crate's supported API.
#[doc(hidden)]
pub mod bloom_probe {
    use std::cell::Cell;

    use crate::bloom::{BloomBuilder, StagingCounts};

    thread_local! {
        static STAGED: Cell<StagingCounts> = const {
            Cell::new(StagingCounts {
                texts: 0,
                texts_skipped: 0,
                keys: 0,
                keys_cached: 0,
                probes: 0,
                staged: 0,
            })
        };
    }

    /// The staging counts of every block bloom the writer built on this
    /// thread since the previous call, summed, for the staging-count tests.
    pub fn take_staging_counts() -> StagingCounts {
        STAGED.with(Cell::take)
    }

    /// Adds `builder`'s staging counts to this thread's sum.
    pub(super) fn record(builder: &BloomBuilder) {
        let b = builder.staging_counts();
        STAGED.with(|c| {
            let mut s = c.get();
            s.texts += b.texts;
            s.texts_skipped += b.texts_skipped;
            s.keys += b.keys;
            s.keys_cached += b.keys_cached;
            s.probes += b.probes;
            s.staged += b.staged;
            c.set(s);
        });
    }

    /// Inserts `bytes`' word tokens, and its exact bytes when short, into
    /// `builder` under `column_id`, as the writer does for every block.
    pub fn insert_text(builder: &mut BloomBuilder, column_id: u32, bytes: &[u8]) {
        super::insert_text(builder, column_id, bytes);
    }
}

/// A test- and bench-only handle on the per-record declared-column stat stamp,
/// used by the allocation pin (`tests/stamp_alloc_pin.rs`) and the stamp
/// benchmark (`benches/stamp_declared.rs`). Both have to drive the stamp alone:
/// the record encode around it allocates per row by construction and would
/// swamp either figure (issue #1135).
///
/// Not part of the crate's supported API.
#[doc(hidden)]
pub mod stamp_probe {
    use std::collections::{HashMap, HashSet};

    use ravel_types::logstream::AttrValue;

    use crate::record::{ColumnValue, FieldType, resolve_value};

    use super::{
        ColumnIndex, StampIndex, StampOut, StampScratch, StreamSeed, column_lookup,
        intern_tracked_names,
    };

    /// A stamp's two projections: POSTINGS terms and NumStat winners.
    pub type StampOutputs<'a> = (&'a [(u32, ColumnValue)], &'a [(u32, ColumnValue)]);

    /// One record's tracked occurrences, split into the two tiers the winner
    /// rule orders: those that took an in-budget dynamic column, and those that
    /// folded into `attrs_raw` (an overflow column, or a duplicate
    /// `(name, type)` already columnar on the record).
    pub struct ProbeRecord {
        cols: Vec<(u32, u8, ColumnValue)>,
        over: Vec<(u32, AttrValue)>,
    }

    impl ProbeRecord {
        pub fn columnar(&self) -> &[(u32, u8, ColumnValue)] {
            &self.cols
        }

        pub fn overflow(&self) -> &[(u32, AttrValue)] {
            &self.over
        }
    }

    /// One object's stamp state plus a pre-split record corpus, so a caller can
    /// time or instrument [`StampProbe::stamp`] on its own.
    pub struct StampProbe {
        index: StampIndex,
        scratch: StampScratch,
        seed: StreamSeed,
        names: Vec<String>,
        records: Vec<ProbeRecord>,
        indexed: Vec<(u32, ColumnValue)>,
        stat: Vec<(u32, ColumnValue)>,
    }

    impl StampProbe {
        /// Builds the probe over one object's dynamic-column assignment
        /// (`columns`, as the writer assigns it), the caller's indexed-field
        /// list, one stream's resource and scope pairs, and the records to
        /// stamp. Every per-record occurrence list is split here, once, so
        /// `stamp` measures the stamp and nothing else.
        pub fn new(
            columns: &[(String, FieldType, u32)],
            indexed_fields: &[String],
            stream_attrs: &[(String, AttrValue)],
            records: &[Vec<(String, AttrValue)>],
        ) -> Self {
            let mut column_of: ColumnIndex = HashMap::new();
            for (name, ty, cid) in columns {
                column_of
                    .entry(ty.to_u8())
                    .or_default()
                    .insert(name.clone(), *cid);
            }
            let indexed_names: HashSet<&str> = indexed_fields.iter().map(String::as_str).collect();
            let numstat_names: HashSet<&str> = columns
                .iter()
                .filter(|(_, ty, _)| {
                    matches!(ty, FieldType::I64 | FieldType::F64 | FieldType::Bool)
                })
                .map(|(name, _, _)| name.as_str())
                .collect();
            let (names, slot_of) =
                intern_tracked_names(&indexed_names, &numstat_names, &HashSet::new());
            let index = StampIndex::build(&names, &indexed_names, &numstat_names, None, &column_of);
            let seed = StreamSeed::build(stream_attrs.iter().cloned(), &slot_of, index.slots());
            let records = records
                .iter()
                .map(|attrs| split_occurrences(attrs, &column_of, &slot_of))
                .collect();
            let mut scratch = StampScratch::default();
            scratch.prepare(index.slots());
            Self {
                index,
                scratch,
                seed,
                names: names.iter().map(|n| (*n).to_string()).collect(),
                records,
                indexed: Vec::new(),
                stat: Vec::new(),
            }
        }

        /// Slot to tracked name, name-ascending.
        pub fn tracked_names(&self) -> &[String] {
            &self.names
        }

        pub fn len(&self) -> usize {
            self.records.len()
        }

        pub fn is_empty(&self) -> bool {
            self.records.is_empty()
        }

        pub fn record(&self, i: usize) -> Option<&ProbeRecord> {
            self.records.get(i)
        }

        /// Stamps record `i`, leaving its POSTINGS terms and NumStat winners in
        /// [`StampProbe::outputs`]. Out of range is a no-op.
        pub fn stamp(&mut self, i: usize) {
            let Self {
                index,
                scratch,
                seed,
                records,
                indexed,
                stat,
                ..
            } = self;
            let Some(rec) = records.get(i) else {
                return;
            };
            scratch.begin();
            for (slot, ty_byte, value) in &rec.cols {
                scratch.push_columnar(*slot, *ty_byte, value.clone());
            }
            for (slot, value) in &rec.over {
                scratch.push_overflow(*slot, value.clone());
            }
            indexed.clear();
            stat.clear();
            scratch.finish(
                index,
                seed,
                &mut StampOut {
                    indexed,
                    stat,
                    key: &mut Vec::new(),
                },
            );
        }

        /// The last [`StampProbe::stamp`]'s `(POSTINGS terms, NumStat winners)`.
        pub fn outputs(&self) -> StampOutputs<'_> {
            (&self.indexed, &self.stat)
        }
    }

    /// Splits one record's attributes into the two occurrence tiers, by the
    /// same rule `resolve_row` applies: the first occurrence of a
    /// `(name, type)` with an in-budget column is columnar, every later or
    /// column-less one folds into `attrs_raw`.
    fn split_occurrences(
        attrs: &[(String, AttrValue)],
        column_of: &ColumnIndex,
        slot_of: &HashMap<&str, u32>,
    ) -> ProbeRecord {
        let mut used: HashSet<u32> = HashSet::new();
        let mut cols = Vec::new();
        let mut over = Vec::new();
        for (k, v) in attrs {
            let (ty, cv) = resolve_value(v);
            let slot = slot_of.get(k.as_str()).copied();
            match column_lookup(column_of, k, ty.to_u8()) {
                Some(cid) if used.insert(cid) => {
                    if let Some(slot) = slot {
                        cols.push((slot, ty.to_u8(), cv));
                    }
                }
                _ => {
                    if let Some(slot) = slot {
                        over.push((slot, v.clone()));
                    }
                }
            }
        }
        ProbeRecord { cols, over }
    }
}

/// A per-64-row popcount prefix over a presence bitmap's bytes: `out[w]` is the
/// number of set bits in the first `w` 8-byte words. Paired with
/// [`presence_rank`] it turns a `(column, row)` lookup into the column's dense
/// cell slot into an O(1) probe, so the columnar writer materializes a block's
/// values from source instead of holding every value for the whole batch (#682).
fn presence_word_prefix(bytes: &[u8]) -> Vec<u32> {
    let num_words = bytes.len().div_ceil(8);
    let mut prefix = Vec::with_capacity(num_words + 1);
    let mut acc = 0u32;
    prefix.push(0);
    for w in 0..num_words {
        let start = w * 8;
        let end = (start + 8).min(bytes.len());
        for &byte in &bytes[start..end] {
            acc += byte.count_ones();
        }
        prefix.push(acc);
    }
    prefix
}

/// The dense-cell slot of present row `local`: the count of set presence bits
/// before it, which is the number of present rows the column stored ahead of it.
/// `prefix` is [`presence_word_prefix`] of the same `bytes`. The caller must have
/// checked `local` is present.
fn presence_rank(prefix: &[u32], bytes: &[u8], local: usize) -> usize {
    let w = local / 64;
    let mut rank = prefix[w] as usize;
    let byte_start = w * 8;
    let full_bytes = (local % 64) / 8;
    for k in 0..full_bytes {
        rank += bytes[byte_start + k].count_ones() as usize;
    }
    let rem = local % 8;
    if rem != 0 {
        rank += (bytes[byte_start + full_bytes] & ((1u8 << rem) - 1)).count_ones() as usize;
    }
    rank
}

/// Splits row indices into block spans by record target and an estimated
/// uncompressed byte cap.
fn chunk_blocks(rows: &[ResolvedRow], cfg: &RlogConfig) -> Vec<std::ops::Range<usize>> {
    let mut spans = Vec::new();
    let mut start = 0usize;
    let mut bytes = 0usize;
    for (i, row) in rows.iter().enumerate() {
        let est = row_estimate(row);
        let count = i - start;
        if count > 0 && (count >= cfg.block_target_records || bytes + est > cfg.block_max_bytes) {
            spans.push(start..i);
            start = i;
            bytes = 0;
        }
        bytes += est;
    }
    if start < rows.len() {
        spans.push(start..rows.len());
    }
    spans
}

/// A rough uncompressed byte estimate for one row, for the block byte cap.
fn row_estimate(row: &ResolvedRow) -> usize {
    let mut est = 40; // fixed-field overhead
    est += row.body.len();
    est += row.severity_text.len();
    if let Some(raw) = &row.attrs_raw {
        est += raw.len();
    }
    for (_, v) in &row.columns {
        est += match v {
            ColumnValue::Str(b) | ColumnValue::Bytes(b) => b.len() + 2,
            _ => 8,
        };
    }
    est
}

/// Inserts a text value's word tokens (and its exact bytes when short) into the
/// bloom, all scoped to `column_id`.
///
/// A short value goes through the builder, whose value front cache skips a
/// repeat without tokenizing it. A longer value stages only its tokens, the
/// same keys in the same order, tokenized from its bytes so an ASCII value is
/// not validated as UTF-8 first.
fn insert_text(builder: &mut BloomBuilder, column_id: u32, bytes: &[u8]) {
    #[cfg(test)]
    clock_reads::advance(clock_reads::INSERT_TEXT_NS);
    if bytes.len() <= EXACT_BLOOM_MAX {
        builder.insert_text(column_id, bytes, EXACT_BLOOM_MAX);
    } else {
        crate::tokenizer::for_each_token_bytes(bytes, |tok| builder.insert(column_id, tok));
    }
}

/// [`insert_text`] that also hands each token to `sink`, before the builder's
/// caches see it ([`BloomBuilder::insert_text_sink`]).
fn insert_text_sink(
    builder: &mut BloomBuilder,
    column_id: u32,
    bytes: &[u8],
    sink: &mut dyn BodyTokenSink,
) {
    if bytes.len() <= EXACT_BLOOM_MAX {
        builder.insert_text_sink(column_id, bytes, EXACT_BLOOM_MAX, sink);
    } else {
        crate::tokenizer::for_each_token_bytes(bytes, |tok| {
            sink.token(tok);
            builder.insert(column_id, tok);
        });
    }
}

/// The order an object's distinct `(name, type)` pairs take dynamic column ids
/// in ([`RlogConfig::chunk_order`]): the pairs named in `chunk_order` first, by
/// their position there and then by type byte, then the rest in `distinct`'s
/// `(name bytes, type)` order.
fn dynamic_column_order(
    distinct: BTreeSet<(String, u8)>,
    chunk_order: &[&str],
) -> Vec<(String, u8)> {
    let mut position: HashMap<&str, usize> = HashMap::new();
    for (i, name) in chunk_order.iter().enumerate() {
        position.entry(name).or_insert(i);
    }
    let (mut ordered, rest): (Vec<_>, Vec<_>) = distinct
        .into_iter()
        .partition(|(name, _)| position.contains_key(name.as_str()));
    // Stable, so one name's types keep `distinct`'s type-byte order.
    ordered.sort_by_key(|(name, _)| position.get(name.as_str()).copied());
    ordered.extend(rest);
    ordered
}

/// FIELD_DIR over `entries`, sorted by `(origin, name bytes, type)`: the format's
/// entry order, which [`dynamic_column_order`] does not keep for the ids.
fn sorted_field_dir(mut entries: Vec<FieldEntry>) -> FieldDir {
    entries.sort_unstable_by(|a, b| {
        a.origin
            .cmp(&b.origin)
            .then_with(|| a.name.as_bytes().cmp(b.name.as_bytes()))
            .then_with(|| a.ty.to_u8().cmp(&b.ty.to_u8()))
    });
    FieldDir::new(entries)
}

/// The BLOOM coverage of one object under `scope`: `severity_text`, `body`, and
/// the dynamic Str columns the scope keeps, ascending; and the dynamic Str
/// column ids left out, ascending, which no filter may hold a key for. Without
/// `token_blooms` both lists are empty: the caller inserts no key at all.
///
/// The first `body` of `columns` are body paths'. Every one is declared, so a
/// scope that leaves out declared columns leaves them out, whatever their
/// encoded paths look like beside an attribute's name.
fn bloom_coverage(
    columns: &[(String, FieldType, u32)],
    body: usize,
    scope: &BloomScope,
    token_blooms: bool,
) -> (Vec<u32>, Vec<u32>) {
    if !token_blooms {
        return (Vec::new(), Vec::new());
    }
    let mut covered = vec![COL_SEVERITY_TEXT, COL_BODY];
    let mut skipped = Vec::new();
    for (i, (name, ty, cid)) in columns.iter().enumerate() {
        if matches!(ty, FieldType::Str) {
            let keep = match scope {
                BloomScope::All => true,
                BloomScope::Undeclared { declared } => i >= body && !declared.contains(name),
                BloomScope::Text => false,
            };
            if keep {
                covered.push(*cid);
            } else {
                skipped.push(*cid);
            }
        }
    }
    covered.sort_unstable();
    skipped.sort_unstable();
    (covered, skipped)
}

/// A sort descriptor resolved for one build: the bucket width in nanoseconds
/// and each key column's name and storage type, in key order.
struct ClusterOrder {
    bucket_ns: i64,
    keys: Vec<(String, FieldType)>,
}

/// One resolved clustering key value. Str and Bytes values both land in
/// `Bytes` and compare bytewise, I64 numerically, and false before true. An
/// absent value is `None`, which `Option`'s order puts before every value. All
/// values of one key share its declared type, so two variants never meet.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum KeyValue {
    I64(i64),
    Bool(bool),
    Bytes(Vec<u8>),
}

/// Validates the caller's descriptor against the rules the footer decoder
/// enforces, so a descriptor the writer records passes its own decoder.
fn cluster_order(
    descriptor: Option<&SortDescriptor>,
    generation: u64,
) -> Result<Option<ClusterOrder>, LogSegError> {
    let Some(d) = descriptor else {
        return Ok(None);
    };
    d.validate(generation)?;
    let keys: Vec<(String, FieldType)> = d
        .key_columns
        .iter()
        .map(|c| {
            let ty = match c.ty {
                SortKeyType::Str => FieldType::Str,
                SortKeyType::I64 => FieldType::I64,
                SortKeyType::Bool => FieldType::Bool,
                SortKeyType::Bytes => FieldType::Bytes,
            };
            (c.name.clone(), ty)
        })
        .collect();
    Ok(Some(ClusterOrder {
        bucket_ns: d.bucket_width.width_ns(),
        keys,
    }))
}

/// The key value `value` gives a key of type `ty`: `None` when it resolves to
/// another storage type.
fn key_value(value: &AttrValue, ty: FieldType) -> Option<KeyValue> {
    let (resolved_ty, cv) = resolve_value(value);
    if resolved_ty != ty {
        return None;
    }
    column_key_value(cv)
}

/// The key value a resolved column value gives; `None` for a float, which is
/// never a clustering key type.
fn column_key_value(cv: ColumnValue) -> Option<KeyValue> {
    match cv {
        ColumnValue::I64(v) => Some(KeyValue::I64(v)),
        ColumnValue::Bool(b) => Some(KeyValue::Bool(b)),
        ColumnValue::Str(b) | ColumnValue::Bytes(b) => Some(KeyValue::Bytes(b)),
        ColumnValue::F64(_) => None,
    }
}

/// A record's value for key `(name, ty)`: its first per-record attribute of
/// that name resolving to that type, the occurrence that takes the column.
fn record_key_value(attrs: &[(String, AttrValue)], name: &str, ty: FieldType) -> Option<KeyValue> {
    attrs
        .iter()
        .filter(|(k, _)| k == name)
        .find_map(|(_, v)| key_value(v, ty))
}

/// The columnar counterpart of [`record_key_value`] over every global row: a
/// row's first `(name, type)` occurrence is its batch column cell, and its
/// residual attributes hold only later ones.
fn columnar_key_values(
    order: &ClusterOrder,
    tiers: &[RunTier<'_>],
    bases: &[usize],
    total_rows: usize,
) -> Vec<Vec<Option<KeyValue>>> {
    order
        .keys
        .iter()
        .map(|(name, ty)| {
            let mut values: Vec<Option<KeyValue>> = vec![None; total_rows];
            for (t, &base) in tiers.iter().zip(bases) {
                let b = t.batch.cells();
                // A row holds a (name, type) in one tier at most, so its run
                // value, where its set lists one, is its first occurrence.
                for (rc, column) in t.batch.run_columns().iter().enumerate() {
                    if column.name() != name.as_str() || column.field_type() != *ty {
                        continue;
                    }
                    for k in 0..t.batch.num_runs() {
                        let Some((rows, set)) = t.batch.run(k) else {
                            continue;
                        };
                        let Some(entry) = t.entry(rc, set) else {
                            continue;
                        };
                        let key = column_key_value(column.values().column_value(entry));
                        for v in &mut values[base + rows.start..base + rows.end] {
                            *v = key.clone();
                        }
                    }
                }
                for c in b
                    .dyn_columns
                    .iter()
                    .filter(|c| c.name == *name && c.field_type == *ty)
                {
                    let mut slot = 0usize;
                    for row in 0..b.num_rows {
                        if !c.validity.get(row) {
                            continue;
                        }
                        let cell = slot;
                        slot += 1;
                        if values[base + row].is_none() {
                            values[base + row] = column_key_value(c.cells.column_value(cell));
                        }
                    }
                }
                for (row, extras) in b.residual_attrs.iter().enumerate() {
                    if values[base + row].is_none() {
                        values[base + row] = record_key_value(extras, name, *ty);
                    }
                }
            }
            values
        })
        .collect()
}

/// The clustered row order (ADR-2135 decision 1) as a permutation of row
/// indices: `(stream_ref, ts.div_euclid(bucket), key_1, ..., key_n, ts)`,
/// stable, so equal rows keep their push order.
fn clustered_permutation(
    order: &ClusterOrder,
    stream_refs: &[u32],
    ts: &[i64],
    key_values: &[Vec<Option<KeyValue>>],
) -> Vec<usize> {
    let buckets: Vec<i64> = ts.iter().map(|t| t.div_euclid(order.bucket_ns)).collect();
    let mut perm: Vec<usize> = (0..ts.len()).collect();
    perm.sort_by(|&a, &b| {
        stream_refs[a]
            .cmp(&stream_refs[b])
            .then_with(|| buckets[a].cmp(&buckets[b]))
            .then_with(|| {
                key_values
                    .iter()
                    .map(|k| k[a].cmp(&k[b]))
                    .find(|o| o.is_ne())
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| ts[a].cmp(&ts[b]))
    });
    #[cfg(test)]
    if let Some(forced) = test_hooks::FORCED_PERMUTATION.with(|f| f.borrow_mut().take()) {
        return forced;
    }
    perm
}

/// Refuses `perm` unless it names every index below `len` exactly once.
fn check_permutation(perm: &[usize], len: usize) -> Result<(), LogSegError> {
    if perm.len() != len {
        return Err(LogSegError::InvalidRowOrder(format!(
            "{} indices for {len} rows",
            perm.len()
        )));
    }
    let mut seen = vec![false; len];
    for &i in perm {
        match seen.get_mut(i) {
            Some(s) if !*s => *s = true,
            Some(_) => {
                return Err(LogSegError::InvalidRowOrder(format!(
                    "row {i} placed twice"
                )));
            }
            None => {
                return Err(LogSegError::InvalidRowOrder(format!(
                    "row {i} out of range for {len} rows"
                )));
            }
        }
    }
    Ok(())
}

/// `items` reordered by `perm`, refused unless `perm` names every index of
/// `items` exactly once.
fn permute<T>(items: Vec<T>, perm: &[usize]) -> Result<Vec<T>, LogSegError> {
    check_permutation(perm, items.len())?;
    let mut slots: Vec<Option<T>> = items.into_iter().map(Some).collect();
    let mut out = Vec::with_capacity(perm.len());
    for &i in perm {
        let item = slots.get_mut(i).and_then(Option::take).ok_or_else(|| {
            LogSegError::InvalidRowOrder(format!("row {i} unavailable to the row order"))
        })?;
        out.push(item);
    }
    Ok(out)
}

/// Seams the writer's unit tests use to drive a path no valid input reaches.
#[cfg(test)]
pub(crate) mod test_hooks {
    use std::cell::RefCell;

    thread_local! {
        /// When set, the next [`super::clustered_permutation`] call returns this
        /// instead of the order it computed.
        pub(crate) static FORCED_PERMUTATION: RefCell<Option<Vec<usize>>> =
            const { RefCell::new(None) };
    }
}

/// Bytes charged to `Layout::dict_budget` per present string value: the `u32`
/// group id `GroupStrColumn::blocks` holds for it until the group flushes.
const DICT_ID_BYTES: usize = std::mem::size_of::<u32>();

/// The BLOCKS layout a build emits (ADR-0699 decision 1): row groups of
/// `group_target_blocks` consecutive blocks, pages column-major inside a group.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Layout {
    group_target_blocks: usize,
    /// The page envelope's zstd level, for the row-group dictionary pages.
    zstd_level: i32,
    /// The most bytes the row-group dictionary candidates may hold at once,
    /// summed over every string column: each distinct value's bytes plus
    /// [`DICT_ID_BYTES`] for the id held per present value. Each entry's key
    /// buffer and hash slot are not charged to it (see
    /// `BlocksBuilder::intern`).
    dict_budget: usize,
}

impl Layout {
    /// `group_target_blocks` with every other field at its [`RlogConfig`]
    /// default.
    fn with_group(group_target_blocks: usize) -> Self {
        let cfg = RlogConfig::default();
        Layout {
            group_target_blocks,
            zstd_level: cfg.zstd_level,
            dict_budget: cfg.block_max_bytes,
        }
    }
}

/// One string column's values across the row group so far, interned for the
/// row-group dictionary decision (ADR-2135 decision 6).
#[derive(Default)]
struct GroupStrColumn {
    /// Each distinct value and its first-seen group id.
    interner: HashMap<Vec<u8>, u32>,
    /// Per block holding a value page for the column: its index in the group
    /// and, per present value in row order, the value's group id.
    blocks: Vec<(usize, Vec<u32>)>,
    /// Present values across the group.
    present: u64,
    /// Bytes charged to `Layout::dict_budget` for this column: the distinct
    /// values held in `interner` plus [`DICT_ID_BYTES`] per id in `blocks`.
    bytes: usize,
}

/// A string column chunk rewritten onto one row-group dictionary: the tag 12
/// page and, per block of the group, the tag 13 page replacing its value page.
struct GroupDict {
    dict: SealedPage,
    ids: Vec<Option<SealedPage>>,
}

/// Places encoded blocks into the BLOCKS section and builds the PAGE_DIR that
/// locates their pages.
///
/// One row group's blocks are buffered before any of them is placed: within a
/// group the pages are stored grouped by column then by block, so a column's
/// pages for the whole group are contiguous (a *column chunk*) and the chunks
/// follow each other in `column_id` order (ADR-0699 decision 1). That buffer is
/// the writer's entire extra working set over the one-block-of-cells peak #682
/// established, and `group_target_blocks` bounds it: at most that many blocks'
/// *encoded, already-compressed* pages are resident at once, plus the blocks'
/// stats.
///
/// `block_offset`/`block_len` in a SKIP_IDX level-0 entry describe the block's
/// page span -- from its first page's offset to the end of its last -- which is
/// a superset range containing every one of its pages, not an exact extent.
/// Nothing locates a page through it; PAGE_DIR does that.
///
/// A string column chunk may instead store one row-group dictionary page (tag
/// 12) ahead of one id page (tag 13) per block (ADR-2135 decision 6). Deciding
/// that adds, per string column of the group, its distinct values and a `u32`
/// id per present value. Those two, summed across all string columns, are
/// capped at `dict_budget` and a column at [`MAX_DICT_ENTRIES`] entries; a
/// column crossing either is dropped from the decision, frees both, and keeps
/// its per-block pages.
pub struct BlocksBuilder {
    layout: Layout,
    /// The BLOCKS section bytes built so far. Offsets recorded in PAGE_DIR and
    /// in SKIP_IDX are relative to its start.
    bytes: Vec<u8>,
    dir: PageDir,
    /// The current row group's encoded blocks, not yet placed.
    pending: Vec<BlockWriteOut>,
    /// Level-0 entries in block order, complete once the block's group flushed.
    l0: Vec<Level0Entry>,
    /// The current group's string columns, `None` once a column left the
    /// dictionary decision. `BTreeMap` so the decision visits columns in a
    /// fixed order.
    str_group: BTreeMap<u32, Option<GroupStrColumn>>,
    /// Sum of `GroupStrColumn::bytes` over the columns still in `str_group`.
    str_bytes: usize,
    /// The first internal inconsistency the dictionary decision met: a value
    /// id outside its block's distinct values, or a group id outside its
    /// column's dictionary. The column it names keeps its per-block pages, and
    /// [`BlocksBuilder::finish_checked`] returns it.
    fault: Option<LogSegError>,
}

impl BlocksBuilder {
    /// A layout builder at the given row group size, for a caller assembling
    /// BLOCKS out of blocks it encoded itself.
    ///
    /// The writer uses this internally. It is public because a hand-built
    /// object (a test fixture, a tool) has to produce BLOCKS bytes, SKIP_IDX
    /// level-0 entries, and a PAGE_DIR that agree with each other, and
    /// re-deriving the placement rule outside this module is exactly how the
    /// three drift apart.
    pub fn version_4(group_target_blocks: usize) -> Self {
        BlocksBuilder::new(Layout::with_group(group_target_blocks))
    }

    fn new(layout: Layout) -> Self {
        BlocksBuilder {
            layout,
            bytes: Vec::new(),
            dir: PageDir::default(),
            pending: Vec::new(),
            l0: Vec::new(),
            str_group: BTreeMap::new(),
            str_bytes: 0,
            fault: None,
        }
    }

    /// Adds one encoded block. The block is buffered and placed when its row
    /// group fills.
    pub fn push(&mut self, mut out: BlockWriteOut) {
        let block = self.pending.len();
        for values in std::mem::take(&mut out.str_values) {
            if let Err(e) = self.intern(block, values) {
                self.fault.get_or_insert(e);
            }
        }
        self.pending.push(out);
        if self.pending.len() >= self.layout.group_target_blocks.max(1) {
            self.flush_group();
        }
    }

    /// Folds one block's values for a string column into the group's
    /// dictionary candidate for it.
    ///
    /// Each new distinct value is charged its length and each present value
    /// [`DICT_ID_BYTES`] for its id. Both caps are checked after the block is
    /// folded, so a column holds at most [`MAX_DICT_ENTRIES`] entries plus one
    /// block's new values before it is dropped, and `str_bytes` can pass
    /// `dict_budget` by one block's new distinct bytes plus its ids for the
    /// column. Per-entry overhead (a `Vec<u8>` header and a `u32` in a hash
    /// slot) is not charged and is bounded by that entry count instead.
    ///
    /// A block that chose a plain page ([`BlockStrValues::plain`]) drops the
    /// column from the decision for the rest of the group.
    ///
    /// A value id outside the block's distinct values drops the column from
    /// the decision and is `Corrupted`. So does a distinct value whose end
    /// offset is past the block's value bytes or before the value's start.
    fn intern(&mut self, block: usize, values: BlockStrValues) -> Result<(), LogSegError> {
        let slot = self
            .str_group
            .entry(values.column_id)
            .or_insert_with(|| Some(GroupStrColumn::default()));
        let Some(col) = slot else {
            return Ok(());
        };
        if values.plain {
            self.str_bytes -= col.bytes;
            *slot = None;
            return Ok(());
        }
        // A value the group already holds is found through the block's own
        // bytes; only a new one is copied.
        let mut local: Vec<u32> = Vec::with_capacity(values.sorted_ends.len());
        let mut start = 0usize;
        for &end in &values.sorted_ends {
            let Some(value) = values.sorted.get(start..end) else {
                self.str_bytes -= col.bytes;
                *slot = None;
                return Err(LogSegError::Corrupted(format!(
                    "row-group dictionary for column {}: block {block} has a distinct value \
                     at {start}..{end} of its {} value bytes",
                    values.column_id,
                    values.sorted.len()
                )));
            };
            start = end;
            let gid = match col.interner.get(value) {
                Some(&gid) => gid,
                None => {
                    let next = col.interner.len() as u32;
                    col.interner.insert(value.to_vec(), next);
                    col.bytes += value.len();
                    self.str_bytes += value.len();
                    next
                }
            };
            local.push(gid);
        }
        // The block's ids become its group ids in place.
        let mut gids = values.ids;
        let mut past = false;
        for id in &mut gids {
            match local.get(*id as usize) {
                Some(&gid) => *id = gid,
                None => {
                    past = true;
                    break;
                }
            }
        }
        if past {
            self.str_bytes -= col.bytes;
            *slot = None;
            return Err(LogSegError::Corrupted(format!(
                "row-group dictionary for column {}: block {block} has a value id past \
                 its {} distinct values",
                values.column_id,
                local.len()
            )));
        }
        col.present += gids.len() as u64;
        let id_bytes = DICT_ID_BYTES * gids.len();
        col.bytes += id_bytes;
        self.str_bytes += id_bytes;
        col.blocks.push((block, gids));
        if col.interner.len() as u64 > MAX_DICT_ENTRIES || self.str_bytes > self.layout.dict_budget
        {
            self.str_bytes -= col.bytes;
            *slot = None;
        }
        Ok(())
    }

    /// The current group's string chunks that store strictly smaller on one
    /// row-group dictionary than on their per-block value pages. A chunk
    /// qualifies only when its distinct values are at most half its present
    /// values. Each side counts its pages' stored bytes plus their PAGE_DIR
    /// entries as the uncompressed section encodes them, so the dictionary
    /// page's own entry is charged to the dictionary. Resets the group's string
    /// state.
    ///
    /// A group id outside its column's dictionary records a `Corrupted` fault
    /// and leaves that column on its per-block pages.
    fn group_dicts(&mut self, pending: &[BlockWriteOut]) -> BTreeMap<u32, GroupDict> {
        let level = self.layout.zstd_level;
        let mut out = BTreeMap::new();
        self.str_bytes = 0;
        let outside = |column_id: u32, gid: u32, len: usize| {
            LogSegError::Corrupted(format!(
                "row-group dictionary for column {column_id}: group id {gid} past its \
                 {len} entries"
            ))
        };
        'columns: for (column_id, col) in std::mem::take(&mut self.str_group) {
            let Some(col) = col else {
                continue;
            };
            let distinct = col.interner.len() as u64;
            if distinct == 0 || 2 * distinct > col.present {
                continue;
            }
            let mut entries: Vec<(Vec<u8>, u32)> = col.interner.into_iter().collect();
            entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let mut rank = vec![0u64; entries.len()];
            for (r, (_, gid)) in entries.iter().enumerate() {
                let Some(slot) = rank.get_mut(*gid as usize) else {
                    self.fault
                        .get_or_insert(outside(column_id, *gid, entries.len()));
                    continue 'columns;
                };
                *slot = r as u64;
            }
            let sorted: Vec<&[u8]> = entries.iter().map(|(v, _)| v.as_slice()).collect();
            let dict = seal_page(Enc::DictPage, encode_dict_page(&sorted), level);
            let mut ids: Vec<Option<SealedPage>> = vec![None; pending.len()];
            let mut new_len = dict.stored.len() as u64 + sealed_entry_len(pending.len(), &dict);
            let mut old_len = 0u64;
            for (block, gids) in &col.blocks {
                let remapped: Result<Vec<u64>, u32> = gids
                    .iter()
                    .map(|&g| rank.get(g as usize).copied().ok_or(g))
                    .collect();
                let remapped = match remapped {
                    Ok(r) => r,
                    Err(g) => {
                        self.fault
                            .get_or_insert(outside(column_id, g, entries.len()));
                        continue 'columns;
                    }
                };
                let page = seal_page(
                    Enc::DictIds,
                    encode_dict_ids(&remapped, entries.len()),
                    level,
                );
                new_len += page.stored.len() as u64 + sealed_entry_len(*block, &page);
                old_len += pending
                    .get(*block)
                    .map(|b| {
                        b.descs
                            .iter()
                            .filter(|d| d.column_id == column_id && d.enc != Enc::Bitmap)
                            .map(|d| {
                                d.len + dir_entry_len(*block, d.enc, d.comp, d.len, d.uncomp_len)
                            })
                            .sum::<u64>()
                    })
                    .unwrap_or(0);
                if let Some(slot) = ids.get_mut(*block) {
                    *slot = Some(page);
                }
            }
            if new_len < old_len {
                out.insert(column_id, GroupDict { dict, ids });
            }
        }
        out
    }

    /// Places the buffered row group column-major and records its PAGE_DIR
    /// entry. A group shorter than `group_target_blocks` (the object's last, or
    /// its only) is laid out identically, so a small flush object pays nothing
    /// for the level.
    fn flush_group(&mut self) {
        let pending = std::mem::take(&mut self.pending);
        let dicts = self.group_dicts(&pending);
        if pending.is_empty() {
            return;
        }
        let first_block = self.l0.len() as u32;
        let block_count = pending.len();

        // Per block, the byte offset of each of its pages inside its own
        // payload, so a page can be sliced out of it while placing the chunk.
        let payload_offsets: Vec<Vec<u64>> = pending
            .iter()
            .map(|out| {
                let mut at = 0u64;
                out.descs
                    .iter()
                    .map(|d| {
                        let start = at;
                        at += d.len;
                        start
                    })
                    .collect()
            })
            .collect();

        // Column chunks, in ascending column_id order. `BTreeMap` (never
        // `HashMap`) so identical input yields byte-identical output, the same
        // determinism rule the rest of this pipeline follows.
        let mut by_column: BTreeMap<u32, Vec<(usize, usize)>> = BTreeMap::new();
        for (bi, out) in pending.iter().enumerate() {
            for (di, d) in out.descs.iter().enumerate() {
                by_column.entry(d.column_id).or_default().push((bi, di));
            }
        }

        // Every block's page span, for its SKIP_IDX level-0 byte range, and its
        // version-4 crc, accumulated as its pages are placed. Chunks are
        // visited in ascending column_id order and a chunk's pages in ascending
        // block order, so each block's pages are folded in exactly the order
        // PAGE_DIR lists them, which is the order ADR-0699 decision 2 defines
        // the block crc over. That is NOT the order `BlockWriteOut::payload`
        // holds them in: the fixed columns are staged in field order, so
        // `flags` (column 8) is staged before `severity_text` (column 4).
        let mut span_start = vec![u64::MAX; block_count];
        let mut span_end = vec![0u64; block_count];
        let mut block_crc = vec![0u32; block_count];

        let mut chunks = Vec::with_capacity(by_column.len());
        for (column_id, entries) in by_column {
            let offset = self.bytes.len() as u64;
            let group_dict = dicts.get(&column_id);
            let mut pages = Vec::with_capacity(entries.len() + 1);
            // The dictionary page leads its chunk under the block index one
            // past the group's last block. It belongs to no block, so neither
            // a block's span nor its crc covers it; its own PAGE_DIR crc does.
            if let Some(gd) = group_dict {
                let stored = gd.dict.stored.as_slice();
                self.bytes.extend_from_slice(stored);
                pages.push(PageEntry {
                    block: block_count as u32,
                    enc: gd.dict.enc,
                    comp: gd.dict.comp,
                    len: stored.len() as u64,
                    uncomp_len: gd.dict.uncomp_len,
                    crc32c: crc32c::crc32c(stored),
                });
            }
            for (bi, di) in entries {
                let out = &pending[bi];
                let desc = out.descs[di];
                let replacement = match group_dict {
                    Some(gd) if desc.enc != Enc::Bitmap => gd.ids.get(bi).and_then(|p| p.as_ref()),
                    _ => None,
                };
                let (stored, enc, comp, uncomp_len) = match replacement {
                    Some(p) => (p.stored.as_slice(), p.enc, p.comp, p.uncomp_len),
                    None => {
                        let from = payload_offsets[bi][di] as usize;
                        let to = from + desc.len as usize;
                        (&out.payload[from..to], desc.enc, desc.comp, desc.uncomp_len)
                    }
                };
                let len = stored.len() as u64;
                let at = self.bytes.len() as u64;
                self.bytes.extend_from_slice(stored);
                span_start[bi] = span_start[bi].min(at);
                span_end[bi] = span_end[bi].max(at + len);
                block_crc[bi] = crc32c::crc32c_append(block_crc[bi], stored);
                pages.push(PageEntry {
                    block: bi as u32,
                    enc,
                    comp,
                    len,
                    uncomp_len,
                    crc32c: crc32c::crc32c(stored),
                });
            }
            chunks.push(ChunkEntry {
                column_id,
                offset,
                pages,
            });
        }

        for (bi, out) in pending.iter().enumerate() {
            // A block always carries at least its ts page, so its span is
            // always real; guard anyway rather than underflow on an empty one.
            let (start, end) = if span_start[bi] == u64::MAX {
                (self.bytes.len() as u64, self.bytes.len() as u64)
            } else {
                (span_start[bi], span_end[bi])
            };
            self.l0.push(level0(out, start, end - start, block_crc[bi]));
        }

        self.dir.groups.push(GroupEntry {
            first_block,
            block_count: block_count as u32,
            chunks,
        });
    }

    /// The finished BLOCKS bytes, the level-0 entries, and the PAGE_DIR (empty
    /// under version 3, where no such section is written).
    ///
    /// A column whose dictionary decision met an internal inconsistency keeps
    /// its per-block pages, so the bytes still hold its values; only
    /// [`BlocksBuilder::finish_checked`], which the writer calls, reports it.
    pub fn finish(mut self) -> (Vec<u8>, Vec<Level0Entry>, PageDir) {
        self.flush_group();
        (self.bytes, self.l0, self.dir)
    }

    /// [`BlocksBuilder::finish`], or the first internal inconsistency the
    /// row-group dictionary decision met, as `Corrupted`.
    pub fn finish_checked(mut self) -> Result<(Vec<u8>, Vec<Level0Entry>, PageDir), LogSegError> {
        self.flush_group();
        match self.fault {
            Some(e) => Err(e),
            None => Ok((self.bytes, self.l0, self.dir)),
        }
    }
}

/// Bytes the PAGE_DIR entry of a page at `block` with these fields takes. The
/// crc32c is four fixed bytes whatever its value, so it is not an input.
fn dir_entry_len(block: usize, enc: Enc, comp: u8, len: u64, uncomp_len: u64) -> u64 {
    PageEntry {
        block: block as u32,
        enc,
        comp,
        len,
        uncomp_len,
        crc32c: 0,
    }
    .encoded_len()
}

/// [`dir_entry_len`] for a sealed page placed at `block`.
fn sealed_entry_len(block: usize, page: &SealedPage) -> u64 {
    dir_entry_len(
        block,
        page.enc,
        page.comp,
        page.stored.len() as u64,
        page.uncomp_len,
    )
}

/// The SKIP_IDX level-0 entry for one encoded block.
fn level0(
    out: &BlockWriteOut,
    block_offset: u64,
    block_len: u64,
    block_crc32c: u32,
) -> Level0Entry {
    Level0Entry {
        block_offset,
        block_len,
        block_crc32c,
        record_count: out.record_count,
        min_ts: out.min_ts,
        max_ts: out.max_ts,
        min_stream_ref: out.min_stream_ref,
        max_stream_ref: out.max_stream_ref,
        stats: out.stats.clone(),
    }
}

/// A section's stored bytes plus its compression descriptor fields.
struct Stored {
    bytes: Vec<u8>,
    comp: u8,
    uncomp_len: u64,
}

impl Stored {
    fn raw(bytes: Vec<u8>) -> Self {
        let uncomp_len = bytes.len() as u64;
        Stored {
            bytes,
            comp: COMP_NONE,
            uncomp_len,
        }
    }
}

/// Whole-section zstd compression (STREAM_DIR, FIELD_DIR, SKIP_IDX).
fn compress(raw: &[u8], level: i32) -> Result<Stored, LogSegError> {
    let compressed = zstd::bulk::compress(raw, level)
        .map_err(|e| LogSegError::Corrupted(format!("zstd compress: {e}")))?;
    Ok(Stored {
        bytes: compressed,
        comp: COMP_ZSTD,
        uncomp_len: raw.len() as u64,
    })
}

/// Appends the KEY_IDX section when `plan` is present and keeps at least one
/// field ([`KeyIndexPlan::encode`] with `bucket_cap`). Stored raw: its prefix and
/// buckets are read by range, so it is never compressed.
fn push_key_idx(
    object: &mut Vec<u8>,
    sections: &mut Vec<SectionDesc>,
    plan: Option<KeyIndexPlan>,
    bucket_cap: u32,
) -> Result<(), LogSegError> {
    let Some(plan) = plan else {
        return Ok(());
    };
    let Some(encoded) = plan.encode(bucket_cap)? else {
        return Ok(());
    };
    push_section(object, sections, kind::KEY_IDX, &Stored::raw(encoded.bytes));
    if let Some(desc) = sections.last_mut() {
        desc.prefix_len = encoded.prefix_len;
    }
    Ok(())
}

/// Appends a section's stored bytes and records its descriptor.
fn push_section(object: &mut Vec<u8>, sections: &mut Vec<SectionDesc>, kind: u32, stored: &Stored) {
    let offset = object.len() as u64;
    object.extend_from_slice(&stored.bytes);
    sections.push(SectionDesc {
        kind,
        offset,
        len: stored.bytes.len() as u64,
        crc32c: crc32c::crc32c(&stored.bytes),
        comp: stored.comp,
        uncomp_len: stored.uncomp_len,
        prefix_len: 0,
    });
}

/// The row-group buffer's block bound (ADR-0699 consequences), pinned directly
/// on the buffer rather than inferred from the object.
/// `tests/rlog_v4_row_group_working_set.rs` pins the byte size that bound
/// implies.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod row_group_buffer {
    use super::*;
    use crate::page::PageDesc;

    fn block(payload_len: usize, columns: &[u32]) -> BlockWriteOut {
        let each = payload_len / columns.len().max(1);
        BlockWriteOut {
            descs: columns
                .iter()
                .map(|c| PageDesc {
                    column_id: *c,
                    enc: crate::encoding::Enc::Plain,
                    comp: 0,
                    len: each as u64,
                    uncomp_len: each as u64,
                })
                .collect(),
            payload: vec![7u8; each * columns.len()],
            record_count: 8,
            stats: Vec::new(),
            min_ts: 0,
            max_ts: 1,
            min_stream_ref: 0,
            max_stream_ref: 0,
            str_values: Vec::new(),
        }
    }

    #[test]
    fn never_holds_more_than_group_target_blocks() {
        for group in [1usize, 3, 32] {
            let mut builder = BlocksBuilder::new(Layout::with_group(group));
            for _ in 0..(3 * group + 1) {
                builder.push(block(64, &[0, 4, 9]));
                assert!(
                    builder.pending.len() < group,
                    "buffer held {} blocks at a {group}-block group target",
                    builder.pending.len()
                );
            }
            let (_, l0, dir) = builder.finish();
            assert_eq!(l0.len(), 3 * group + 1);
            assert_eq!(dir.block_count(), l0.len() as u64);
            for g in &dir.groups {
                assert!(
                    g.block_count as usize <= group,
                    "row group of {} blocks over the {group}-block target",
                    g.block_count
                );
            }
        }
    }

    /// A zero group target is treated as one block per group rather than
    /// buffering the whole object: the config is a target, and a nonsense value
    /// must not turn the bounded working set into an unbounded one.
    #[test]
    fn zero_group_target_does_not_buffer_the_object() {
        let mut builder = BlocksBuilder::new(Layout::with_group(0));
        for _ in 0..5 {
            builder.push(block(64, &[0]));
            assert!(builder.pending.is_empty());
        }
        let (_, l0, dir) = builder.finish();
        assert_eq!(l0.len(), 5);
        assert_eq!(dir.groups.len(), 5);
    }
}

/// The row-group dictionary decision's budget and its internal-index faults,
/// pinned on the builder's own state. `tests/columnar_writer_dict_ids_memory.rs`
/// pins the peak the budget bounds.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod group_dict_decision {
    use super::*;
    use crate::encoding::Enc;
    use crate::page::PageDesc;

    const A: u32 = 20;
    const B: u32 = 21;
    const ROWS: usize = 10;

    /// A block whose string columns `A` and `B` hold `xy` in each of its
    /// `ROWS` rows, their value pages 200-byte plain pages.
    fn block() -> BlockWriteOut {
        let columns = [A, B];
        BlockWriteOut {
            descs: columns
                .iter()
                .map(|&column_id| PageDesc {
                    column_id,
                    enc: Enc::Plain,
                    comp: 0,
                    len: 200,
                    uncomp_len: 200,
                })
                .collect(),
            payload: vec![7u8; 400],
            record_count: ROWS as u32,
            stats: Vec::new(),
            min_ts: 0,
            max_ts: 1,
            min_stream_ref: 0,
            max_stream_ref: 0,
            str_values: columns
                .iter()
                .map(|&column_id| BlockStrValues::dict(column_id, &[b"xy"], vec![0; ROWS]))
                .collect(),
        }
    }

    fn charged(builder: &BlocksBuilder, column_id: u32) -> Option<usize> {
        builder
            .str_group
            .get(&column_id)
            .and_then(|c| c.as_ref())
            .map(|c| c.bytes)
    }

    /// Two columns of one 2-byte value over two 10-row blocks: 4 distinct
    /// bytes against a 100-byte budget, 160 bytes of ids. The ids alone push
    /// the group over the budget, and the column folding when it does is
    /// dropped and keeps its plain pages.
    ///
    /// Wrong implementations this rules out, each shown failing: ids uncharged
    /// (nothing is dropped and both columns take a dictionary); one id charged
    /// per distinct value rather than per present value (6 bytes a column,
    /// nothing is dropped); ids charged to the column but not to `str_bytes`
    /// (the budget never trips).
    #[test]
    fn ids_alone_can_drop_a_column_from_the_decision() {
        let mut builder = BlocksBuilder::new(Layout {
            group_target_blocks: 4,
            zstd_level: 3,
            dict_budget: 100,
        });
        builder.push(block());
        // Each column: 2 distinct bytes + 10 ids * 4 bytes = 42.
        assert_eq!(
            (
                charged(&builder, A),
                charged(&builder, B),
                builder.str_bytes
            ),
            (Some(42), Some(42), 84)
        );
        builder.push(block());
        // A folds first: 84 + 40 = 124 > 100 drops it, freeing its 82 bytes;
        // B then folds to 82 and the group total is B's 82.
        assert_eq!(
            (
                charged(&builder, A),
                charged(&builder, B),
                builder.str_bytes
            ),
            (None, Some(82), 82)
        );
        let (_, _, dir) = builder.finish_checked().expect("no fault");
        assert_eq!(encs(&dir, A), vec![Enc::Plain, Enc::Plain]);
        assert_eq!(
            encs(&dir, B),
            vec![Enc::DictPage, Enc::DictIds, Enc::DictIds]
        );
    }

    /// A block that chose a plain page under `PageChoice::Estimated` drops its
    /// column from the decision for the whole group, before or after the blocks
    /// that chose a dictionary page, and frees what the column was charged.
    #[test]
    fn a_plain_block_drops_its_column_from_the_decision() {
        let plain = |mut out: BlockWriteOut| {
            out.str_values[0] = BlockStrValues {
                column_id: A,
                plain: true,
                ..BlockStrValues::default()
            };
            out
        };
        let mut b = builder();
        b.push(block());
        b.push(plain(block()));
        b.push(block());
        assert_eq!((charged(&b, A), b.str_bytes), (None, 122));
        let (_, _, dir) = b.finish_checked().expect("no fault");
        assert_eq!(encs(&dir, A), vec![Enc::Plain, Enc::Plain, Enc::Plain]);
        assert_eq!(
            encs(&dir, B),
            vec![Enc::DictPage, Enc::DictIds, Enc::DictIds, Enc::DictIds]
        );
    }

    fn encs(dir: &PageDir, column_id: u32) -> Vec<Enc> {
        dir.groups[0]
            .chunks
            .iter()
            .find(|c| c.column_id == column_id)
            .expect("chunk")
            .pages
            .iter()
            .map(|p| p.enc)
            .collect()
    }

    fn builder() -> BlocksBuilder {
        BlocksBuilder::new(Layout {
            group_target_blocks: 4,
            zstd_level: 3,
            dict_budget: 1 << 20,
        })
    }

    fn corrupted(r: Result<(Vec<u8>, Vec<Level0Entry>, PageDir), LogSegError>) -> String {
        match r {
            Err(LogSegError::Corrupted(m)) => m,
            other => panic!("expected Corrupted, got {:?}", other.map(|(_, _, d)| d)),
        }
    }

    /// A block's value id past its distinct values fails the build as
    /// `Corrupted`, and the column keeps its plain pages rather than resolving
    /// the id to some dictionary entry.
    ///
    /// Wrong implementations this rules out, each shown failing: the id
    /// resolved to entry 0 (the build succeeds with both columns on
    /// dictionaries); the fault recorded but the column left in the decision
    /// (`A` takes a dictionary).
    #[test]
    fn value_id_past_the_block_values_fails_the_build() {
        let mut bad = block();
        bad.str_values[0].ids[3] = 1;
        let mut b = builder();
        b.push(bad);
        b.push(block());
        assert_eq!(
            corrupted(b.finish_checked()),
            "row-group dictionary for column 20: block 0 has a value id past its 1 distinct values"
        );

        let mut bad = block();
        bad.str_values[0].ids[3] = 1;
        let mut b = builder();
        b.push(bad);
        b.push(block());
        let (_, _, dir) = b.finish();
        assert_eq!(encs(&dir, A), vec![Enc::Plain, Enc::Plain]);
        assert_eq!(
            encs(&dir, B),
            vec![Enc::DictPage, Enc::DictIds, Enc::DictIds]
        );
    }

    /// A distinct value that ends past the block's value bytes fails the
    /// build as `Corrupted`, and the column keeps its plain pages.
    ///
    /// Wrong implementation this rules out, shown failing: the value read
    /// as empty (the build succeeds).
    #[test]
    fn distinct_value_past_the_block_bytes_fails_the_build() {
        let mut bad = block();
        bad.str_values[0].sorted_ends[0] = 3;
        let mut b = builder();
        b.push(bad);
        b.push(block());
        assert_eq!(
            corrupted(b.finish_checked()),
            "row-group dictionary for column 20: block 0 has a distinct value at 0..3 of its 2 value bytes"
        );

        let mut bad = block();
        bad.str_values[0].sorted_ends[0] = 3;
        let mut b = builder();
        b.push(bad);
        b.push(block());
        let (_, _, dir) = b.finish();
        assert_eq!(encs(&dir, A), vec![Enc::Plain, Enc::Plain]);
        assert_eq!(
            encs(&dir, B),
            vec![Enc::DictPage, Enc::DictIds, Enc::DictIds]
        );
    }

    /// `recycle` hands back the allocation it was given, with nothing in it.
    ///
    /// Wrong implementation this rules out, shown failing: a fresh `Vec`
    /// (capacity 0).
    #[test]
    fn recycle_keeps_the_allocation_and_no_element() {
        let text = String::from("held");
        let mut held: Vec<Option<&str>> = Vec::with_capacity(16);
        held.push(Some(text.as_str()));
        let spare: Vec<Option<&str>> = recycle(held);
        assert!(spare.is_empty());
        assert_eq!(spare.capacity(), 16);
    }

    /// A held group id past the column's dictionary, set on the builder's own
    /// state, fails the build as `Corrupted` at the group's flush.
    ///
    /// Wrong implementations this rules out, each shown failing: the id
    /// ranked as entry 0 (the build succeeds); the fault recorded but the
    /// column's dictionary still written (`A` takes a dictionary).
    #[test]
    fn group_id_past_the_dictionary_fails_the_build() {
        let corrupt = |b: &mut BlocksBuilder| {
            if let Some(Some(col)) = b.str_group.get_mut(&A) {
                col.blocks[1].1[3] = 7;
            }
        };
        let mut b = builder();
        b.push(block());
        b.push(block());
        corrupt(&mut b);
        assert_eq!(
            corrupted(b.finish_checked()),
            "row-group dictionary for column 20: group id 7 past its 1 entries"
        );

        let mut b = builder();
        b.push(block());
        b.push(block());
        corrupt(&mut b);
        let (_, _, dir) = b.finish();
        assert_eq!(encs(&dir, A), vec![Enc::Plain, Enc::Plain]);
        assert_eq!(
            encs(&dir, B),
            vec![Enc::DictPage, Enc::DictIds, Enc::DictIds]
        );

        // The same id held as an interner entry's own group id is refused
        // while the ranks are built, before any id is remapped.
        let mut b = builder();
        b.push(block());
        if let Some(Some(col)) = b.str_group.get_mut(&A) {
            col.interner.insert(b"xy".to_vec(), 7);
        }
        assert_eq!(
            corrupted(b.finish_checked()),
            "row-group dictionary for column 20: group id 7 past its 1 entries"
        );
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::footer::open;
    use crate::reader::{RlogReader, read_section};
    use crate::record::{Predicate, stream_attrs_bytes};
    use ravel_types::logstream::{AttrValue, log_stream_id};
    use std::collections::HashSet;

    /// The slot-to-column stride must admit exactly the type bytes the
    /// decoder admits: a variant added to `FieldType` without widening the
    /// stride would make `StampIndex::column` drop that type's stamps.
    #[test]
    fn field_type_span_covers_every_decodable_type() {
        for byte in 0..=u8::MAX {
            let decodable = FieldType::from_u8(byte).is_some();
            let in_span = (1..=FIELD_TYPE_SPAN as u8).contains(&byte);
            assert_eq!(
                decodable, in_span,
                "type byte {byte}: decodable={decodable} but inside the stride={in_span}"
            );
        }
        assert_eq!(FIELD_TYPE_SPAN, 5, "five field types are decodable today");
    }

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            tenant_hash: [1u8; 16],
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        }
    }

    fn id(n: u8) -> LogStreamId {
        let mut a = [0u8; 16];
        a[0] = n;
        LogStreamId(a)
    }

    /// The canonical resource+scope blob for the synthetic stream `n`: distinct
    /// per stream, so a wrong blob-to-stream mapping cannot pass unnoticed.
    fn attrs_blob(n: u8) -> Vec<u8> {
        stream_attrs_bytes(
            &[("service.name".into(), AttrValue::Str(format!("svc{n}")))],
            "scope",
            "1.0",
            &[("lib".into(), AttrValue::I64(i64::from(n)))],
        )
    }

    fn base_record(stream: u8, ts: i64) -> LogRecord {
        LogRecord {
            stream_id: id(stream),
            stream_attrs: attrs_blob(stream),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: "hello world".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        }
    }

    #[test]
    fn empty_input_rejected() {
        let w = RlogWriter::new(RlogConfig::default(), identity());
        assert!(matches!(w.finish(), Err(LogSegError::LimitExceeded(_))));
    }

    #[test]
    fn dynamic_column_budget_past_decoder_cap_is_refused() {
        // The exact boundary: a config carrying `MAX_DYNAMIC_COLUMNS` dynamic
        // columns can assign at most FIRST_DYNAMIC_COL + MAX_DYNAMIC_COLUMNS - 1,
        // which is exactly `block::MAX_COLUMN_ID`, the largest id
        // `decode_v4_block` accepts. One past it would assign an id the decoder
        // rejects, so the object could not be read back.
        let at_cap = MAX_DYNAMIC_COLUMNS as usize;
        assert_eq!(
            FIRST_DYNAMIC_COL as u64 + at_cap as u64 - 1,
            crate::block::MAX_COLUMN_ID,
            "at-cap budget assigns exactly the largest id the decoder accepts"
        );

        // A one-record object assigns only one dynamic column, so neither config
        // actually reaches a high id; the refusal is a property of the config
        // and fires before any column is assigned. A config at the cap is
        // accepted, one past it is refused with the typed limit error.
        let record = || {
            let mut r = base_record(0, 0);
            r.attrs.push(("k".into(), AttrValue::I64(1)));
            r
        };

        let mut ok = RlogWriter::new(
            RlogConfig {
                max_dynamic_columns: at_cap,
                ..RlogConfig::default()
            },
            identity(),
        );
        ok.push(record()).expect("push");
        ok.finish()
            .expect("a config at the decoder cap is accepted");

        let mut over = RlogWriter::new(
            RlogConfig {
                max_dynamic_columns: at_cap + 1,
                ..RlogConfig::default()
            },
            identity(),
        );
        over.push(record()).expect("push");
        let err = over
            .finish()
            .expect_err("a config one past the decoder cap is refused");
        assert!(
            matches!(err, LogSegError::LimitExceeded(_)),
            "expected LimitExceeded, got {err:?}"
        );
    }

    #[test]
    fn end_to_end_and_deterministic() {
        let cfg = RlogConfig {
            block_target_records: 1000,
            ..RlogConfig::default()
        };
        let build = || {
            let mut w = RlogWriter::new(cfg, identity());
            for i in 0..10_000i64 {
                let stream = (i % 5) as u8;
                let mut r = base_record(stream, i);
                // 30 attr keys spread across records.
                let k = format!("k{}", i % 30);
                r.attrs.push((k, AttrValue::I64(i)));
                r.attrs
                    .push(("svc".into(), AttrValue::Str(format!("s{stream}"))));
                w.push(r).expect("push");
            }
            w.finish().expect("finish")
        };
        let a = build();
        let b = build();
        assert_eq!(a, b, "identical input must be byte-identical");

        let footer = open(&a).expect("open");
        assert_eq!(footer.stream_count, 5);
        assert_eq!(footer.record_count, 10_000);
        assert_eq!(footer.block_count, 10);
    }

    #[test]
    fn finish_compacted_stamps_identity_and_shares_body_with_finish() {
        // Two writers over identical records: one L0 via finish(), one L1 via
        // finish_compacted(). Every section byte is identical; only the footer's
        // compaction-identity fields differ. This is the guarantee that lets the
        // compactor reuse the writer without the L0 and L1 encoders drifting.
        let build = |records: &[LogRecord]| {
            let mut w = RlogWriter::new(RlogConfig::default(), identity());
            for r in records {
                w.push(r.clone()).expect("push");
            }
            w
        };
        let records: Vec<LogRecord> = (0..50i64)
            .map(|i| {
                let mut r = base_record((i % 3) as u8, i);
                r.attrs.push(("k".into(), AttrValue::I64(i)));
                r
            })
            .collect();

        let l0 = build(&records).finish().expect("finish");
        let hash = vec![0xaa, 0xbb, 0xcc, 0xdd];
        let l1 = build(&records)
            .finish_compacted(1, hash.clone(), 3)
            .expect("finish_compacted");

        let f0 = open(&l0).expect("open l0");
        let f1 = open(&l1).expect("open l1");
        // L0 sentinels unchanged.
        assert_eq!(f0.level, 0);
        assert!(f0.input_set_hash.is_empty());
        assert_eq!(f0.part_index, 0);
        // L1 identity stamped.
        assert_eq!(f1.level, 1);
        assert_eq!(f1.input_set_hash, hash);
        assert_eq!(f1.part_index, 3);
        // Every section is byte-identical between the two objects: the sections
        // live before the footer, so equal section tables plus equal section
        // bytes prove the body did not change.
        assert_eq!(f0.sections, f1.sections, "section tables identical");
        for s in &f0.sections {
            let range = |o: u64, l: u64| (o as usize)..((o + l) as usize);
            assert_eq!(
                &l0[range(s.offset, s.len)],
                &l1[range(s.offset, s.len)],
                "section kind {} bytes identical",
                s.kind
            );
        }
    }

    #[test]
    fn field_dir_splits_types() {
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        for i in 0..10i64 {
            let mut r = base_record(0, i);
            // Same key pushed as both Str and I64 -> two columns.
            if i % 2 == 0 {
                r.attrs.push(("x".into(), AttrValue::Str("a".into())));
            } else {
                r.attrs.push(("x".into(), AttrValue::I64(i)));
            }
            w.push(r).expect("push");
        }
        let obj = w.finish().expect("finish");
        let footer = open(&obj).expect("open");
        let fd_desc = footer.section(kind::FIELD_DIR).expect("fd");
        let start = fd_desc.offset as usize;
        let end = start + fd_desc.len as usize;
        let raw = zstd::bulk::decompress(&obj[start..end], fd_desc.uncomp_len as usize)
            .expect("decompress");
        let fd = FieldDir::decode(&raw, 10_000, footer.version).expect("decode");
        assert!(fd.column("x", FieldType::Str).is_some());
        assert!(fd.column("x", FieldType::I64).is_some());
        // Plus one: `base_record`'s stream blob carries `lib` as a scope-level
        // I64, and a numeric stream-level name takes a column of its own so its
        // NumStat has an id to be keyed by (ADR-0095). No record writes a value
        // to it.
        assert!(fd.column("lib", FieldType::I64).is_some());
        assert_eq!(fd.len(), 3);
    }

    /// Both build paths grant the identical set of stream-level-only dynamic
    /// columns. The grant rule (`stream_level_column_eligible`) is shared, so
    /// the row path and the columnar path cannot diverge on which
    /// resource/scope-only key earns a column. The fixture puts four keys only
    /// on the stream blob -- no record carries them per-record, so every
    /// FIELD_DIR entry is a stream-level grant -- covering each arm of the rule:
    ///
    /// - `idx.str`   Str, indexed     -> granted (indexed, non-grantable type)
    /// - `both.i64`  I64, indexed     -> granted (indexed and numeric)
    /// - `num.i64`   I64, not indexed -> granted (grantable type, not indexed)
    /// - `plain.str` Str, not indexed -> denied (neither)
    ///
    /// so the granted set is exactly {idx.str/Str, both.i64/I64, num.i64/I64}
    /// on both paths. Flip either call site back to a diverging inline rule
    /// (drop the `indexed_names` clause on one, say) and the two sets stop
    /// matching.
    #[test]
    fn both_build_paths_grant_same_stream_level_columns() {
        let blob = stream_attrs_bytes(
            &[
                ("idx.str".into(), AttrValue::Str("x".into())),
                ("both.i64".into(), AttrValue::I64(7)),
                ("num.i64".into(), AttrValue::I64(3)),
                ("plain.str".into(), AttrValue::Str("y".into())),
            ],
            "scope",
            "1.0",
            &[],
        );
        let indexed = vec!["idx.str".to_string(), "both.i64".to_string()];
        // Every record carries the same stream blob and no per-record attrs, so
        // the only columns the object can grant are the stream-level ones.
        let records: Vec<LogRecord> = (0..6i64)
            .map(|i| {
                let mut r = base_record(0, i);
                r.stream_attrs = blob.clone();
                r
            })
            .collect();

        let granted = |obj: &[u8]| -> Vec<(String, u8)> {
            let footer = open(obj).expect("open");
            let fd = read_field_dir(obj, &footer);
            let mut set: Vec<(String, u8)> = fd
                .entries()
                .iter()
                .map(|e| (e.name.clone(), e.ty.to_u8()))
                .collect();
            set.sort();
            set
        };

        let mut rw =
            RlogWriter::new(RlogConfig::default(), identity()).with_indexed_fields(indexed.clone());
        for r in &records {
            rw.push(r.clone()).expect("row push");
        }
        let row_obj = rw.finish().expect("row finish");

        let mut cw =
            RlogWriter::new(RlogConfig::default(), identity()).with_indexed_fields(indexed);
        cw.push_columnar(ColumnarLogBatch::from_records(&records))
            .expect("columnar push");
        let col_obj = cw.finish().expect("columnar finish");

        let mut expected: Vec<(String, u8)> = vec![
            ("idx.str".to_string(), FieldType::Str.to_u8()),
            ("both.i64".to_string(), FieldType::I64.to_u8()),
            ("num.i64".to_string(), FieldType::I64.to_u8()),
        ];
        expected.sort();
        assert_eq!(granted(&row_obj), expected, "row path granted set");
        assert_eq!(granted(&col_obj), expected, "columnar path granted set");
        assert_eq!(
            granted(&row_obj),
            granted(&col_obj),
            "both paths grant the identical stream-level column set"
        );
    }

    /// Decodes the STREAM_DIR of a written object.
    fn read_stream_dir(obj: &[u8]) -> StreamDir {
        let cfg = RlogConfig::default();
        let footer = open(obj).expect("open");
        let desc = footer.section(kind::STREAM_DIR).expect("stream_dir");
        let raw = read_section(obj, desc, &cfg).expect("read section");
        StreamDir::decode(&raw, 1 << 24).expect("decode")
    }

    #[test]
    fn stream_dir_blobs_carry_stream_attrs() {
        // Three real streams: ids and blobs both come from the same
        // resource+scope, so the object records true identity, not placeholders.
        struct Spec {
            resource: Vec<(String, AttrValue)>,
            scope: &'static str,
            version: &'static str,
        }
        let streams = [
            Spec {
                resource: vec![("service.name".into(), AttrValue::Str("api".into()))],
                scope: "scope.a",
                version: "1.0",
            },
            Spec {
                resource: vec![("service.name".into(), AttrValue::Str("worker".into()))],
                scope: "scope.b",
                version: "2.3",
            },
            Spec {
                resource: vec![],
                scope: "",
                version: "",
            },
        ];
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let mut want: Vec<(LogStreamId, Vec<u8>)> = Vec::new();
        for (i, spec) in streams.iter().enumerate() {
            let (res, scope, ver) = (&spec.resource, spec.scope, spec.version);
            let sid = log_stream_id(res, scope, ver, &[]);
            let blob = stream_attrs_bytes(res, scope, ver, &[]);
            want.push((sid, blob.clone()));
            // Two records per stream so the first-record blob is reused, not
            // re-derived per record.
            for ts in 0..2i64 {
                let mut r = base_record(0, ts);
                r.stream_id = sid;
                r.stream_attrs = blob.clone();
                r.body = format!("stream {i} record {ts}");
                w.push(r).expect("push");
            }
        }
        let obj = w.finish().expect("finish");

        let dir = read_stream_dir(&obj);
        assert_eq!(dir.len(), 3);
        want.sort_by_key(|(sid, _)| *sid);
        for (entry, (sid, blob)) in dir.entries().iter().zip(want.iter()) {
            assert_eq!(entry.stream_id, *sid);
            assert!(!entry.blob.is_empty(), "blob must not be empty");
            assert_eq!(&entry.blob, blob, "blob must be the record's stream_attrs");
            // The blob is the hash preimage: it reproduces the stream id.
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"ravel-logstream-v1");
            hasher.update(&entry.blob);
            assert_eq!(&hasher.finalize().as_bytes()[..16], &sid.0);
        }

        // The same blobs come back through the reader on every record.
        let cfg = RlogConfig::default();
        let reader = RlogReader::new(&obj, &cfg).expect("open");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(rows.len(), 6);
        for row in &rows {
            let expected = want
                .iter()
                .find(|(sid, _)| *sid == row.stream_id)
                .map(|(_, blob)| blob)
                .expect("known stream");
            assert_eq!(&row.stream_attrs, expected);
        }
    }

    #[test]
    fn same_stream_same_attrs_succeeds() {
        // The common case: many records per stream, all agreeing.
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        for ts in 0..3i64 {
            w.push(base_record(4, ts)).expect("push");
        }
        let obj = w.finish().expect("identical stream_attrs must not collide");
        let dir = read_stream_dir(&obj);
        assert_eq!(dir.len(), 1);
        assert_eq!(dir.entries()[0].blob, attrs_blob(4));
    }

    #[test]
    fn same_stream_different_attrs_rejected() {
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        w.push(base_record(4, 0)).expect("push");
        let mut clash = base_record(4, 1);
        clash.stream_attrs = attrs_blob(9); // same stream_id, other blob
        w.push(clash).expect("push");
        let err = w.finish().expect_err("colliding stream_attrs must fail");
        match err {
            LogSegError::InconsistentStreamAttrs(msg) => {
                assert!(
                    msg.contains(&id(4).to_hex()),
                    "message must name the stream: {msg}"
                );
            }
            other => panic!("expected InconsistentStreamAttrs, got {other:?}"),
        }
    }

    /// Stream `n`'s blob with its scope name or version replaced by bytes that
    /// are not UTF-8: well-formed framing the reader's decoder still refuses.
    fn non_utf8_scope_blobs(n: u8) -> [Vec<u8>; 2] {
        let resource = [("service.name".into(), AttrValue::Str(format!("svc{n}")))];
        let scope = [("lib".into(), AttrValue::I64(i64::from(n)))];
        [
            crate::record::stream_attrs_bytes_raw_scope(&resource, b"sc\xffpe", b"1.0", &scope),
            crate::record::stream_attrs_bytes_raw_scope(&resource, b"scope", b"1.\xc3", &scope),
        ]
    }

    /// The writer's refusal of `blob` must be the reader's decode error for it,
    /// so an object the writer produces never carries a blob a reader refuses.
    fn assert_refused_as_reader_would(result: Result<Vec<u8>, LogSegError>, blob: &[u8]) {
        let want = match crate::record::decode_stream_attrs(blob) {
            Err(LogSegError::Corrupted(msg)) => msg,
            other => panic!("the reader must refuse this blob as Corrupted, got {other:?}"),
        };
        match result {
            Err(LogSegError::Corrupted(msg)) => assert_eq!(msg, want),
            Err(other) => panic!("expected Corrupted, got {other:?}"),
            Ok(obj) => panic!(
                "the writer produced a {}-byte object carrying a blob the reader refuses",
                obj.len()
            ),
        }
    }

    #[test]
    fn row_writer_refuses_a_stream_attrs_blob_the_reader_cannot_decode() {
        for blob in non_utf8_scope_blobs(4) {
            let mut w = RlogWriter::new(RlogConfig::default(), identity());
            let mut r = base_record(4, 0);
            r.stream_attrs = blob.clone();
            w.push(r).expect("push buffers without decoding");
            assert_refused_as_reader_would(w.finish(), &blob);
        }
    }

    #[test]
    fn columnar_writer_refuses_a_stream_attrs_blob_the_reader_cannot_decode() {
        for blob in non_utf8_scope_blobs(10) {
            let batch = columnar_batch_with_stream_dir(vec![id(10)], vec![blob.clone()], 0);
            let mut w = RlogWriter::new(RlogConfig::default(), identity());
            w.push_columnar(batch)
                .expect("push buffers without decoding");
            assert_refused_as_reader_would(w.finish(), &blob);
        }
    }

    /// Builds a `ColumnarLogBatch` directly rather than through
    /// `ColumnarLogBatch::from_records`, which always keeps `stream_ids` and
    /// `stream_attrs` parallel: every field here is `pub`, so this is the shape
    /// a malformed producer can hand the writer (issue #2440). `stream_ids` and `local_ref` are the batch's
    /// full stream directory and the one row's local stream reference into it;
    /// `stream_attrs` is however many blobs the (malformed) caller supplied.
    fn columnar_batch_with_stream_dir(
        stream_ids: Vec<LogStreamId>,
        stream_attrs: Vec<Vec<u8>>,
        local_ref: u32,
    ) -> ColumnarLogBatch {
        use crate::columnar_batch::{Bitmap, VarBytes};
        let mut severity_text = VarBytes::new();
        severity_text.push(b"INFO");
        let mut body = VarBytes::new();
        body.push(b"hello world");
        let mut trace_id_validity = Bitmap::new();
        trace_id_validity.push(false);
        let mut span_id_validity = Bitmap::new();
        span_id_validity.push(false);
        ColumnarLogBatch {
            num_rows: 1,
            ts_ns: vec![0],
            observed_ts_ns: vec![0],
            severity_num: vec![9],
            flags: vec![0],
            severity_text,
            body,
            trace_id: Vec::new(),
            trace_id_validity,
            span_id: Vec::new(),
            span_id_validity,
            stream_refs: vec![local_ref],
            stream_ids,
            stream_attrs,
            dyn_columns: Vec::new(),
            dyn_col_dicts: Vec::new(),
            residual_attrs: vec![Vec::new()],
        }
    }

    /// The issue #2440 acceptance test. `stream_attrs` is documented to run
    /// parallel to `stream_ids`, but nothing checks it: before this fix, the
    /// batch-local-to-global remap in `build_object_columnar` resolved a
    /// `stream_ids` entry with no matching `stream_attrs` to stream ref 0 via
    /// `unwrap_or(0)`, writing the row under the wrong stream with no error.
    ///
    /// `stream_ids` holds three ids in *local* order `[low, high, uncovered]`,
    /// with only the first two covered by `stream_attrs`; by numeric value
    /// `uncovered` sorts *between* `low` and `high`, not after both. That
    /// shape, not `[low, uncovered, high]`, is deliberate: a flawed fix that
    /// drops the uncovered id from the directory instead of refusing the
    /// batch, then only catches a stream ref miss when the missing id would
    /// sort after every id that did make it into the directory (for example a
    /// bounds check on a binary-search insertion point instead of a real
    /// coverage check), resolves `uncovered` here to `low`'s ref without
    /// error -- because `uncovered` sorts *between* the two ids the directory
    /// does end up with, its insertion point is not at the end. A fixture
    /// with the uncovered id last would not tell the two fixes apart.
    #[test]
    fn columnar_batch_with_uncovered_stream_id_is_refused() {
        let low = id(10);
        let high = id(30);
        let uncovered = id(20);
        let batch = columnar_batch_with_stream_dir(
            vec![low, high, uncovered],
            vec![attrs_blob(10), attrs_blob(30)],
            2, // the row references `uncovered`, local index 2
        );
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w
            .push_columnar(batch)
            .expect_err("a stream id with no stream_attrs blob must be refused at push");
        assert_malformed(err, &uncovered.to_hex());
    }

    /// Asserts `err` is `MalformedColumnarBatch` and its message contains `needle`.
    fn assert_malformed(err: LogSegError, needle: &str) {
        match err {
            LogSegError::MalformedColumnarBatch(msg) => {
                assert!(msg.contains(needle), "message must contain {needle}: {msg}");
            }
            other => panic!("expected MalformedColumnarBatch, got {other:?}"),
        }
    }

    /// Same malformed shape as
    /// [`columnar_batch_with_uncovered_stream_id_is_refused`], except the
    /// batch's one row references a *covered* id and the uncovered id goes
    /// unreferenced. `stream_attrs` running parallel to `stream_ids` is a
    /// structural property of the batch, not a property of which id happens
    /// to be read: an uncovered id left dangling in the directory is still a
    /// batch no producer should have been able to build, so this is refused
    /// identically rather than only when the gap is actually read.
    #[test]
    fn columnar_batch_with_unreferenced_uncovered_stream_id_is_refused() {
        let low = id(10);
        let high = id(30);
        let uncovered = id(20);
        let batch = columnar_batch_with_stream_dir(
            vec![low, high, uncovered],
            vec![attrs_blob(10), attrs_blob(30)],
            0, // the row references `low`, a covered id; `uncovered` is unreferenced
        );
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w
            .push_columnar(batch)
            .expect_err("an uncovered stream id must be refused at push even if unreferenced");
        assert_malformed(err, &uncovered.to_hex());
    }

    #[test]
    fn columnar_stream_attrs_shorter_than_stream_ids_is_refused() {
        let batch = columnar_batch_with_stream_dir(vec![id(10), id(20)], vec![attrs_blob(10)], 0);
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w.push_columnar(batch).expect_err("shorter stream_attrs");
        assert_malformed(err, &id(20).to_hex());
    }

    #[test]
    fn columnar_stream_attrs_longer_than_stream_ids_is_refused() {
        let batch =
            columnar_batch_with_stream_dir(vec![id(10)], vec![attrs_blob(10), attrs_blob(20)], 0);
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w.push_columnar(batch).expect_err("longer stream_attrs");
        assert_malformed(err, "stream_attrs entry at index 1");
    }

    #[test]
    fn columnar_stream_ref_equal_to_stream_ids_len_is_refused() {
        let batch = columnar_batch_with_stream_dir(vec![id(10)], vec![attrs_blob(10)], 1);
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w.push_columnar(batch).expect_err("ref one past the end");
        assert_malformed(err, "stream_refs[0]");
    }

    #[test]
    fn columnar_stream_refs_len_not_num_rows_is_refused() {
        let mut batch = columnar_batch_with_stream_dir(vec![id(10)], vec![attrs_blob(10)], 0);
        batch.stream_refs.push(0);
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w.push_columnar(batch).expect_err("two refs for one row");
        assert_malformed(err, "stream_refs has 2 entries but num_rows is 1");
    }

    #[test]
    fn columnar_per_row_column_len_not_num_rows_is_refused() {
        let mut batch = columnar_batch_with_stream_dir(vec![id(10)], vec![attrs_blob(10)], 0);
        batch.ts_ns.push(1);
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w
            .push_columnar(batch)
            .expect_err("two timestamps for one row");
        assert_malformed(err, "ts_ns has 2 entries but num_rows is 1");
    }

    #[test]
    fn columnar_packed_trace_id_len_mismatch_is_refused() {
        let mut batch = columnar_batch_with_stream_dir(vec![id(10)], vec![attrs_blob(10)], 0);
        batch.trace_id_validity = {
            let mut b = crate::columnar_batch::Bitmap::new();
            b.push(true);
            b
        };
        // Present row but no packed bytes: trace_id_at would slice out of range.
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w.push_columnar(batch).expect_err("missing trace id bytes");
        assert_malformed(err, "trace_id holds 0 bytes");
    }

    /// Issue #2460, A1: `residual_attrs` is "per-row duplicate-loser
    /// attributes" (field doc) and must have exactly `num_rows` entries. A
    /// batch with MORE entries than `num_rows` is as dangerous as fewer:
    /// `build_object_columnar`'s residual fold indexes `base + row` into the
    /// global per-row `attrs_raw` accumulator, and once `row` reaches
    /// `num_rows` that lands in the *next* batch's row range. What is pinned
    /// here is the refusal at `push_columnar`, with the message naming both
    /// lengths; nothing after the refusal is asserted.
    #[test]
    fn residual_attrs_longer_than_num_rows_is_refused_at_push() {
        let mut leaking = columnar_batch_with_stream_dir(vec![id(10)], vec![attrs_blob(10)], 0);
        leaking.residual_attrs = vec![Vec::new(), vec![("leaked".into(), AttrValue::I64(99))]];

        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w
            .push_columnar(leaking)
            .expect_err("residual_attrs longer than num_rows must be refused at push");
        assert_malformed(err, "residual_attrs has 2 entries but num_rows is 1");
    }

    /// Issue #2460, A4: `stream_ids` is documented "Distinct stream ids"; a
    /// repeated id with a different blob must be refused as malformed input
    /// at push, never reach the writer's cross-batch directory merge, and
    /// never be misreported as `InconsistentStreamAttrs` (a stream-id hash
    /// collision) -- which is what a within-batch duplicate used to look
    /// like once it fell through to the two-blob check there.
    #[test]
    fn duplicate_stream_id_with_different_blobs_is_malformed_not_a_collision() {
        let dup = id(10);
        let batch =
            columnar_batch_with_stream_dir(vec![dup, dup], vec![attrs_blob(10), attrs_blob(20)], 0);
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let err = w
            .push_columnar(batch)
            .expect_err("a duplicate stream id must be refused at push");
        assert_malformed(
            err,
            &format!("stream_ids[1] repeats stream {}", dup.to_hex()),
        );
    }

    #[test]
    fn empty_stream_attrs_is_a_valid_blob() {
        // An empty resource+scope still has a non-empty canonical blob (two
        // zero counts and two zero lengths), so no valid object has an empty
        // STREAM_DIR blob.
        let blob = stream_attrs_bytes(&[], "", "", &[]);
        assert_eq!(blob, vec![0u8, 0, 0, 0]);
    }

    #[test]
    fn overflow_folds_into_attrs_raw() {
        // 1500 distinct keys -> only 1000 dynamic columns; the rest overflow.
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let mut r = base_record(0, 0);
        for i in 0..1500 {
            r.attrs.push((format!("key{i:04}"), AttrValue::I64(i)));
        }
        w.push(r).expect("push");
        let obj = w.finish().expect("finish");
        let footer = open(&obj).expect("open");
        let fd_desc = footer.section(kind::FIELD_DIR).expect("fd");
        let start = fd_desc.offset as usize;
        let end = start + fd_desc.len as usize;
        let raw = zstd::bulk::decompress(&obj[start..end], fd_desc.uncomp_len as usize)
            .expect("decompress");
        let fd = FieldDir::decode(&raw, 10_000, footer.version).expect("decode");
        assert_eq!(fd.len(), 1000);
    }

    /// `levels` maps (or lists) nested around `leaf`, built without recursion.
    fn nest_attr(levels: usize, map: bool, leaf: AttrValue) -> AttrValue {
        let mut v = leaf;
        for _ in 0..levels {
            v = if map {
                AttrValue::Map(vec![("m".into(), v)])
            } else {
                AttrValue::List(vec![v])
            };
        }
        v
    }

    /// Writes one record whose only attribute, `value` under `key`, folds into
    /// `attrs_raw` (no dynamic columns), through the row path (`push`) or the
    /// columnar path (`push_columnar`), and returns what `finish` returns.
    /// The push itself must succeed: any refusal is the finish's.
    fn write_overflow_attr(
        key: &str,
        value: AttrValue,
        columnar: bool,
    ) -> Result<Vec<u8>, LogSegError> {
        let cfg = RlogConfig {
            max_dynamic_columns: 0,
            ..RlogConfig::default()
        };
        let mut r = base_record(0, 0);
        r.stream_attrs = empty_stream_blob();
        r.attrs = vec![(key.to_string(), value)];
        let mut w = RlogWriter::new(cfg, identity());
        if columnar {
            w.push_columnar(ColumnarLogBatch::from_records(std::slice::from_ref(&r)))
                .expect("push_columnar");
        } else {
            w.push(r).expect("push");
        }
        w.finish()
    }

    /// Opens `obj`, scans it, and returns the one row's attributes.
    fn only_row_attrs(obj: &[u8]) -> Vec<(String, AttrValue)> {
        let reader = RlogReader::new(obj, &RlogConfig::default()).expect("open reader");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(rows.len(), 1);
        rows[0].attrs.clone()
    }

    /// The writer holds `attrs_raw` to the `attrs_raw` reader's bounds, not to
    /// the stricter admission rule, on the row path and the columnar path:
    /// values past the admission rule that the reader decodes (16 and 32
    /// nested maps, 100 and 128 nested lists, a map under 31 lists, a list of
    /// `MAX_ATTR_ENTRIES` elements) are written and read back equal; values
    /// the reader refuses (33 nested maps, 129 nested lists, a map under 32
    /// lists, an empty list under 128, a list or map of one entry past
    /// `MAX_ATTR_ENTRIES`) are refused at finish with the reader's own error,
    /// so no object is produced.
    #[test]
    fn attrs_raw_writes_what_its_reader_decodes_and_refuses_the_rest_at_finish() {
        let cap = crate::record::MAX_ATTR_ENTRIES as usize;
        let empty_map = || AttrValue::Map(Vec::new());
        for columnar in [false, true] {
            let accepted = [
                ("16 maps", nest_attr(16, true, AttrValue::I64(1))),
                ("32 maps", nest_attr(32, true, AttrValue::I64(1))),
                ("100 lists", nest_attr(100, false, AttrValue::I64(1))),
                ("128 lists", nest_attr(128, false, AttrValue::I64(1))),
                ("map under 31 lists", nest_attr(31, false, empty_map())),
                (
                    "list at the entry cap",
                    AttrValue::List(vec![AttrValue::I64(0); cap]),
                ),
            ];
            for (what, value) in accepted {
                let obj = write_overflow_attr("deep", value.clone(), columnar)
                    .unwrap_or_else(|e| panic!("{what} (columnar={columnar}) is written: {e}"));
                assert_eq!(
                    only_row_attrs(&obj),
                    vec![("deep".to_string(), value)],
                    "{what} (columnar={columnar})"
                );
            }

            let refused = [
                (
                    "33 maps",
                    nest_attr(33, true, AttrValue::I64(1)),
                    "attrs_raw too deep",
                ),
                (
                    "129 lists",
                    nest_attr(129, false, AttrValue::I64(1)),
                    "attrs_raw too deep",
                ),
                (
                    "map under 32 lists",
                    nest_attr(32, false, empty_map()),
                    "attrs_raw too deep",
                ),
                (
                    "empty list under 128 lists",
                    nest_attr(128, false, AttrValue::List(Vec::new())),
                    "attrs_raw too deep",
                ),
                (
                    "list past the entry cap",
                    AttrValue::List(vec![AttrValue::I64(0); cap + 1]),
                    "attr list over cap",
                ),
                (
                    "map past the entry cap",
                    AttrValue::Map(vec![(String::new(), AttrValue::I64(0)); cap + 1]),
                    "attrs_raw count over cap",
                ),
            ];
            for (what, value, want) in refused {
                match write_overflow_attr("deep", value, columnar) {
                    Err(LogSegError::Corrupted(msg)) => {
                        assert_eq!(msg, want, "{what} (columnar={columnar})")
                    }
                    Ok(_) => panic!("{what} (columnar={columnar}) must be refused at finish"),
                    Err(other) => panic!("{what}: expected the reader's error, got {other:?}"),
                }
            }
        }
    }

    /// The compaction shape: an `attrs_raw` value an older writer stored
    /// (16, 24 and 32 nested maps, 99 nested lists), decoded by the
    /// `attrs_raw` decoder and pushed into a fresh writer as an overflow
    /// attribute, is written again on both paths and reads back equal.
    #[test]
    fn attrs_raw_values_decoded_from_storage_are_rewritten() {
        for (levels, map) in [(16usize, true), (24, true), (32, true), (99, false)] {
            let stored = canonical_attr_bytes(&[(
                "legacy".to_string(),
                nest_attr(levels, map, AttrValue::Str("leaf".into())),
            )]);
            let decoded =
                crate::reader::decode_canonical_attrs(&stored).expect("the stored value decodes");
            let [(key, value)] = <[_; 1]>::try_from(decoded.clone()).expect("one attribute");
            for columnar in [false, true] {
                let obj = write_overflow_attr(&key, value.clone(), columnar).unwrap_or_else(|e| {
                    panic!("{levels} levels (map={map}, columnar={columnar}) rewrite: {e}")
                });
                assert_eq!(
                    only_row_attrs(&obj),
                    decoded,
                    "{levels} levels (map={map}, columnar={columnar})"
                );
            }
        }
    }

    /// Decodes the SKIP_IDX of a written object through the reader's own
    /// section path.
    fn read_skip_index(obj: &[u8]) -> SkipIndex {
        let cfg = RlogConfig::default();
        let footer = open(obj).expect("open");
        let desc = footer.section(kind::SKIP_IDX).expect("skip_idx");
        let raw = read_section(obj, desc, &cfg).expect("read section");
        SkipIndex::decode(&raw, 1 << 20).expect("decode")
    }

    /// The whole-object form of `block::tests::numstat_reflects_cross_type_winner`
    /// (ADR-0095): the writer, not a hand-built `ResolvedRow`, must compute the
    /// winners the stats fold in.
    ///
    /// Record A carries `dur` three times: `I64(5)` and `Bool(true)` take the
    /// two columnar slots for `(dur, i64)` and `(dur, bool)`, and the duplicate
    /// `Bool(false)` spills into `attrs_raw`. The read side resolves that to one
    /// value per name -- columnar occurrences by ascending type byte (i64 = 2,
    /// bool = 4), then overflow, last wins -- so A's `dur` is `Bool(false)`.
    /// Record B carries `dur` once, as `I64(70)`.
    ///
    /// So the i64 stat must bound `{70}` and count A as a null (its winner is a
    /// bool, and a reader materializing a declared `dur: i64` column produces
    /// NULL for A), and the bool stat must bound `{false}` -- the *overflow*
    /// occurrence, not the `true` sitting in the bool value page -- and count B
    /// as a null.
    #[test]
    fn numstat_reflects_cross_type_winner_end_to_end() {
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        let mut a = base_record(0, 1);
        a.attrs = vec![
            ("dur".into(), AttrValue::I64(5)),
            ("dur".into(), AttrValue::Bool(true)),
            ("dur".into(), AttrValue::Bool(false)),
        ];
        let mut b = base_record(0, 2);
        b.attrs = vec![("dur".into(), AttrValue::I64(70))];
        w.push(a).expect("push");
        w.push(b).expect("push");
        let obj = w.finish().expect("finish");

        let footer = open(&obj).expect("open");
        let fd = read_field_dir(&obj, &footer);
        let i64_cid = fd
            .column("dur", FieldType::I64)
            .expect("dur i64 column")
            .column_id;
        let bool_cid = fd
            .column("dur", FieldType::Bool)
            .expect("dur bool column")
            .column_id;

        let skip = read_skip_index(&obj);
        assert_eq!(skip.l0.len(), 1, "both records land in one block");
        let stat = |cid: u32| {
            *skip.l0[0]
                .stats
                .iter()
                .find(|s| s.column_id == cid)
                .unwrap_or_else(|| panic!("stat for column {cid}"))
        };

        let i = stat(i64_cid);
        assert_eq!(
            i.min_bits, 70i64 as u64,
            "record A's losing 5 must not count"
        );
        assert_eq!(i.max_bits, 70i64 as u64);
        assert_eq!(i.null_count, 1, "record A's i64 occurrence lost the merge");

        let b_stat = stat(bool_cid);
        assert_eq!(
            (b_stat.min_bits, b_stat.max_bits),
            (0, 0),
            "the winning bool is the overflow `false`, not the columnar `true`"
        );
        assert_eq!(b_stat.null_count, 1, "record B carries no bool winner");

        // The winner the stats claim is the one the reader actually resolves:
        // fold each rebuilt record's attributes last-wins by name, exactly as
        // `ravel_sql::rlog_attrs::merged_attrs` does over the same list.
        let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open reader");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(rows.len(), 2);
        for row in &rows {
            let mut winner: Option<AttrValue> = None;
            for (k, v) in &row.attrs {
                if k == "dur" {
                    winner = Some(v.clone());
                }
            }
            let expected = if row.ts_ns == 1 {
                AttrValue::Bool(false)
            } else {
                AttrValue::I64(70)
            };
            assert_eq!(
                winner,
                Some(expected),
                "reader's merged winner for ts {}",
                row.ts_ns
            );
        }
    }

    #[test]
    fn no_indexed_fields_omits_postings_section() {
        // No `with_indexed_fields` call: absence is always legal
        // (docs/adrs/0049-rlog-postings.md decision 5), so the section is
        // omitted entirely rather than written empty.
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        w.push(base_record(0, 0)).expect("push");
        let obj = w.finish().expect("finish");
        let footer = open(&obj).expect("open");
        assert!(footer.section(kind::POSTINGS).is_none());
    }

    /// Decodes FIELD_DIR from a written object.
    fn read_field_dir(obj: &[u8], footer: &LogFooter) -> FieldDir {
        let fd_desc = footer.section(kind::FIELD_DIR).expect("field_dir");
        let start = fd_desc.offset as usize;
        let end = start + fd_desc.len as usize;
        let raw = zstd::bulk::decompress(&obj[start..end], fd_desc.uncomp_len as usize)
            .expect("decompress");
        FieldDir::decode(&raw, 1 << 20, footer.version).expect("decode")
    }

    #[test]
    fn indexed_field_postings_round_trip() {
        // 4 records per block, 5 distinct "svc" values cycling every record:
        // record i lands in block i / 4 and carries value "s{i % 5}".
        let cfg = RlogConfig {
            block_target_records: 4,
            ..RlogConfig::default()
        };
        let mut w = RlogWriter::new(cfg, identity()).with_indexed_fields(vec!["svc".to_string()]);
        for i in 0..20i64 {
            let mut r = base_record(0, i);
            r.attrs
                .push(("svc".into(), AttrValue::Str(format!("s{}", i % 5))));
            w.push(r).expect("push");
        }
        let obj = w.finish().expect("finish");
        let footer = open(&obj).expect("open");

        let fd = read_field_dir(&obj, &footer);
        let cid = fd
            .column("svc", FieldType::Str)
            .expect("svc column present")
            .column_id;

        let pd_desc = footer
            .section(kind::POSTINGS)
            .expect("postings section present");
        let pd_bytes = &obj[pd_desc.offset as usize..(pd_desc.offset + pd_desc.len) as usize];
        let section = crate::postings::PostingsSection::parse(pd_bytes).expect("parse postings");

        for v in 0..5i64 {
            let term = format!("s{v}").into_bytes();
            let blocks: BTreeSet<u32> = section
                .probe(cid, &term)
                .expect("probe")
                .expect("field is indexed")
                .into_iter()
                .collect();
            let expected: BTreeSet<u32> = (0..20i64)
                .filter(|i| i % 5 == v)
                .map(|i| (i / 4) as u32)
                .collect();
            assert_eq!(blocks, expected, "value s{v}");
        }
    }

    /// Twenty rows of stream 0, four per block (row `i` in block `i / 4`):
    /// `user_id = 7` on rows 0..12 (blocks 0, 1, 2), `user_id = 99` on row 13
    /// (block 3), `request_id = "req-a"` on rows 5 and 6 (block 1),
    /// `request_id = "req-b"` on rows 7..=12 (blocks 1, 2, 3), trace
    /// `T1` on rows 2, 3 and 9 (blocks 0 and 2). Row 17 carries `user_id` as
    /// the string "7" and row 18 carries `request_id` as the bytes `req-a`,
    /// each under a type other than the declared one, in block 4; row 18's
    /// trace `0xEE..` is in block 4 alone.
    fn key_index_rows() -> Vec<LogRecord> {
        (0..20i64)
            .map(|i| {
                let mut r = base_record(0, i);
                if i < 12 {
                    r.attrs.push(("user_id".into(), AttrValue::I64(7)));
                }
                if i == 13 {
                    r.attrs.push(("user_id".into(), AttrValue::I64(99)));
                }
                if i == 5 || i == 6 {
                    r.attrs
                        .push(("request_id".into(), AttrValue::Str("req-a".into())));
                }
                if (7..=12).contains(&i) {
                    r.attrs
                        .push(("request_id".into(), AttrValue::Str("req-b".into())));
                }
                if matches!(i, 2 | 3 | 9) {
                    r.trace_id = Some(KEY_TRACE);
                }
                if i == 17 {
                    r.attrs.push(("user_id".into(), AttrValue::Str("7".into())));
                    r.attrs.push(("request_id".into(), AttrValue::I64(5)));
                }
                if i == 18 {
                    r.attrs
                        .push(("request_id".into(), AttrValue::Bytes(b"req-a".to_vec())));
                    r.trace_id = Some([0xEE; 16]);
                }
                r
            })
            .collect()
    }

    const KEY_TRACE: [u8; 16] = [0x7A; 16];

    fn key_index_declared() -> Vec<(String, crate::key_index::KeyType)> {
        use crate::key_index::KeyType;
        vec![
            ("user_id".into(), KeyType::I64),
            ("request_id".into(), KeyType::Str),
            ("trace_id".into(), KeyType::Id16),
            ("lib".into(), KeyType::I64),
            ("never_seen".into(), KeyType::Bytes),
        ]
    }

    fn key_index_object(fields: Vec<(String, crate::key_index::KeyType)>) -> Vec<u8> {
        key_index_object_grouped(fields, RlogConfig::default().group_target_blocks)
    }

    fn key_index_object_grouped(
        fields: Vec<(String, crate::key_index::KeyType)>,
        group_target_blocks: usize,
    ) -> Vec<u8> {
        let cfg = RlogConfig {
            block_target_records: 4,
            group_target_blocks,
            ..RlogConfig::default()
        };
        let mut w = RlogWriter::new(cfg, identity()).with_key_index_fields(fields);
        for r in key_index_rows() {
            w.push(r).expect("push");
        }
        w.finish().expect("finish")
    }

    /// A probe's answer and every object range it read.
    type ProbeTrace = (
        Result<Option<Vec<u32>>, LogSegError>,
        Vec<std::ops::Range<u64>>,
    );

    /// Probes through an object-absolute read closure, returning the answer
    /// and every range read.
    fn key_probe(
        obj: &[u8],
        footer: &LogFooter,
        field: &str,
        key_type: crate::key_index::KeyType,
        key8: crate::key_index::Key8,
    ) -> ProbeTrace {
        let mut reads = Vec::new();
        let out = crate::key_index::probe_ranged(footer, field, key_type, &key8, |r| {
            reads.push(r.clone());
            Ok::<_, LogSegError>(obj[r.start as usize..r.end as usize].to_vec())
        });
        (out, reads)
    }

    #[test]
    fn a_declared_key_index_column_yields_a_probeable_section_and_an_undeclared_one_yields_none() {
        // The default layout puts all five blocks in one row group; two blocks
        // per group splits them across three.
        for group_target_blocks in [RlogConfig::default().group_target_blocks, 2] {
            assert_declared_key_index(group_target_blocks);
        }
    }

    fn assert_declared_key_index(group_target_blocks: usize) {
        use crate::key_index::{KeyType, key8_i64, key8_id16, key8_str, summarize};

        let obj = key_index_object_grouped(key_index_declared(), group_target_blocks);
        let footer = open(&obj).expect("open");
        assert_eq!(footer.block_count, 5);
        let desc = *footer.section(kind::KEY_IDX).expect("KEY_IDX present");
        let blocks_end = footer
            .section(kind::BLOCKS)
            .map(|d| d.offset + d.len)
            .expect("blocks");
        let next_start = footer
            .section(kind::POSTINGS)
            .or(footer.section(kind::BLOOM))
            .expect("bloom")
            .offset;
        assert_eq!(desc.offset, blocks_end, "KEY_IDX follows BLOCKS");
        assert_eq!(
            desc.offset + desc.len,
            next_start,
            "and precedes POSTINGS, or BLOOM when there is none"
        );

        let probe = |field: &str, ty: KeyType, key8| {
            let (out, reads) = key_probe(&obj, &footer, field, ty, key8);
            assert!(
                reads.len() <= 2,
                "group {group_target_blocks}, {field}: {} reads",
                reads.len()
            );
            assert_eq!(
                reads.first(),
                Some(&(desc.offset..desc.offset + u64::from(desc.prefix_len))),
                "group {group_target_blocks}, {field}: the first read is exactly the prefix"
            );
            out.expect("probe")
        };

        // A key spanning a run of blocks; row 17's string "7" adds nothing.
        assert_eq!(
            probe("user_id", KeyType::I64, key8_i64(7)),
            Some(vec![0, 1, 2])
        );
        // A key in one block.
        assert_eq!(probe("user_id", KeyType::I64, key8_i64(99)), Some(vec![3]));
        // Row 18's bytes `req-a` share the string's key8 and add nothing.
        assert_eq!(
            probe("request_id", KeyType::Str, key8_str("req-a")),
            Some(vec![1])
        );
        // A string key spanning a run of blocks.
        assert_eq!(
            probe("request_id", KeyType::Str, key8_str("req-b")),
            Some(vec![1, 2, 3])
        );
        assert_eq!(
            probe("trace_id", KeyType::Id16, key8_id16(&KEY_TRACE)),
            Some(vec![0, 2])
        );
        // A trace in exactly one block.
        assert_eq!(
            probe("trace_id", KeyType::Id16, key8_id16(&[0xEE; 16])),
            Some(vec![4])
        );
        // A stream-level (resource scope) value reaches the merged view.
        assert_eq!(
            probe("lib", KeyType::I64, key8_i64(0)),
            Some(vec![0, 1, 2, 3, 4])
        );
        // An absent key: the field is named, the key is not in the object.
        assert_eq!(
            probe("user_id", KeyType::I64, key8_i64(12345)),
            Some(vec![])
        );
        assert_eq!(
            probe("request_id", KeyType::Str, key8_str("req-z")),
            Some(vec![])
        );
        assert_eq!(
            probe("trace_id", KeyType::Id16, key8_id16(&[0x01; 16])),
            Some(vec![])
        );
        // Declines: an unnamed field, and a named field under another type.
        assert_eq!(probe("other", KeyType::I64, key8_i64(7)), None);
        assert_eq!(probe("user_id", KeyType::Str, key8_str("7")), None);

        // Every declared field is named; one no row carries has no entries.
        let section = &obj[desc.offset as usize..(desc.offset + desc.len) as usize];
        let inspection = summarize(&footer, section)
            .expect("summarize")
            .expect("section present");
        assert!(inspection.findings.is_empty());
        let summary = &inspection.summary;
        let named: Vec<(&str, KeyType, u64)> = summary
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.key_type, f.entry_count))
            .collect();
        assert_eq!(
            named,
            vec![
                ("lib", KeyType::I64, 5),
                ("never_seen", KeyType::Bytes, 0),
                ("request_id", KeyType::Str, 4),
                ("trace_id", KeyType::Id16, 3),
                ("user_id", KeyType::I64, 4),
            ]
        );
        assert_eq!(summary.bucket_bits, 8);

        // The same rows with no declared field carry no KEY_IDX, and a probe
        // on that object declines.
        let none = key_index_object_grouped(Vec::new(), group_target_blocks);
        let none_footer = open(&none).expect("open");
        assert!(none_footer.section(kind::KEY_IDX).is_none());
        let (out, reads) = key_probe(&none, &none_footer, "user_id", KeyType::I64, key8_i64(7));
        assert_eq!(out.expect("probe"), None);
        assert!(reads.is_empty(), "no KEY_IDX, nothing read");

        // Declaring fields changes no other section's bytes.
        assert_eq!(none_footer.sections.len() + 1, footer.sections.len());
        for d in &none_footer.sections {
            let with = footer.section(d.kind).expect("same section kinds");
            assert_eq!(
                &none[d.offset as usize..(d.offset + d.len) as usize],
                &obj[with.offset as usize..(with.offset + with.len) as usize],
                "section kind {} differs",
                d.kind
            );
        }
    }

    /// The row and the columnar paths write byte-identical objects when
    /// KEY_IDX fields are declared, as they do without.
    #[test]
    fn key_index_row_and_columnar_paths_write_identical_objects() {
        let cfg = RlogConfig {
            block_target_records: 4,
            ..RlogConfig::default()
        };
        let rows = key_index_rows();
        let row_obj = key_index_object(key_index_declared());
        let mut w = RlogWriter::new(cfg, identity()).with_key_index_fields(key_index_declared());
        w.push_columnar(ColumnarLogBatch::from_records(&rows[..7]))
            .expect("push");
        w.push_columnar(ColumnarLogBatch::from_records(&rows[7..]))
            .expect("push");
        let col_obj = w.finish().expect("finish");
        assert!(
            open(&col_obj)
                .expect("open")
                .section(kind::KEY_IDX)
                .is_some()
        );
        assert_eq!(row_obj, col_obj);
    }

    /// A field one of whose buckets would hold more entries than the cap is
    /// left out of the object's KEY_IDX, and the object is still written with
    /// every other field indexed. The cap is lowered to 2 so three keys chosen
    /// to share a bucket overflow it.
    #[test]
    fn a_field_over_the_bucket_cap_is_left_out_and_the_rest_are_indexed() {
        use crate::key_index::{KeyType, key8_i64, key8_str, summarize};
        use ravel_codec::key_idx::{KEY_IDX_WRITER_BUCKET_BITS, bucket_index};

        let bucket =
            |key8| bucket_index(&key8, KEY_IDX_WRITER_BUCKET_BITS).expect("writer bucket bits");
        let target = bucket(key8_i64(0));
        let hot: Vec<i64> = (0..)
            .filter(|&v| bucket(key8_i64(v)) == target)
            .take(3)
            .collect();
        // Four keys in four distinct buckets: over the cap in total, at most
        // one entry per bucket.
        let mut seen = BTreeSet::new();
        let spread: Vec<String> = (0..)
            .map(|i| format!("s{i}"))
            .filter(|s| seen.insert(bucket(key8_str(s))))
            .take(4)
            .collect();

        let object = |fields: Vec<(String, KeyType)>| {
            let mut w =
                RlogWriter::new(RlogConfig::default(), identity()).with_key_index_fields(fields);
            w.key_idx_bucket_cap = 2;
            for (i, v) in hot.iter().enumerate() {
                let mut r = base_record(0, i as i64);
                r.attrs.push(("hot".into(), AttrValue::I64(*v)));
                w.push(r).expect("push");
            }
            for (i, s) in spread.iter().enumerate() {
                let mut r = base_record(0, 10 + i as i64);
                r.attrs.push(("spread".into(), AttrValue::Str(s.clone())));
                w.push(r).expect("push");
            }
            w.finish()
                .expect("an overfull field does not fail the write")
        };

        let obj = object(vec![
            ("hot".into(), KeyType::I64),
            ("spread".into(), KeyType::Str),
        ]);
        let footer = open(&obj).expect("open");
        let desc = *footer.section(kind::KEY_IDX).expect("KEY_IDX present");
        let section = &obj[desc.offset as usize..(desc.offset + desc.len) as usize];
        let inspection = summarize(&footer, section)
            .expect("summarize")
            .expect("section present");
        assert!(inspection.findings.is_empty());
        let named: Vec<(&str, KeyType, u64)> = inspection
            .summary
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.key_type, f.entry_count))
            .collect();
        assert_eq!(named, vec![("spread", KeyType::Str, 4)]);
        for v in &hot {
            let (out, _) = key_probe(&obj, &footer, "hot", KeyType::I64, key8_i64(*v));
            assert_eq!(out.expect("probe"), None, "hot {v} declines");
        }
        for s in &spread {
            let (out, _) = key_probe(&obj, &footer, "spread", KeyType::Str, key8_str(s));
            assert_eq!(out.expect("probe"), Some(vec![0]), "spread {s}");
        }

        // With the overfull field the only one declared, no section is written.
        let alone = object(vec![("hot".into(), KeyType::I64)]);
        let alone_footer = open(&alone).expect("open");
        assert!(alone_footer.section(kind::KEY_IDX).is_none());
        let (out, _) = key_probe(&alone, &alone_footer, "hot", KeyType::I64, key8_i64(hot[0]));
        assert_eq!(out.expect("probe"), None);
    }

    /// The writer's bucket check agrees with the codec at the real cap, read
    /// from a default writer: a bucket of exactly `KEY_IDX_BUCKET_MAX_ENTRIES`
    /// entries keeps the field and encodes, one entry more leaves the field
    /// out, and the codec refuses that field. The at-cap field carries one
    /// more entry in a second bucket, so its total is over the cap and the
    /// per-bucket count decides.
    #[test]
    fn the_writer_bucket_cap_agrees_with_the_codec_at_the_real_cap() {
        use crate::key_index::{KeyIndexPlan, KeyType, key8_i64};
        use ravel_codec::key_idx::{
            KEY_IDX_WRITER_BUCKET_BITS, KeyIdxFieldInput, bucket_index, encode_key_idx,
            encode_key_idx_with, verify_key_idx,
        };

        let cap = RlogWriter::new(RlogConfig::default(), identity()).key_idx_bucket_cap;
        let max = u64::from(KEY_IDX_BUCKET_MAX_ENTRIES);

        // The bucket mix multiplies by an odd constant, so it inverts mod 2^64:
        // `key8(bucket, j)` for distinct `j` are distinct keys whose mixed value
        // has `bucket` as its top bits.
        const MIX: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut inv = MIX;
        for _ in 0..5 {
            inv = inv.wrapping_mul(2u64.wrapping_sub(MIX.wrapping_mul(inv)));
        }
        assert_eq!(MIX.wrapping_mul(inv), 1);
        let shift = 64 - u32::from(KEY_IDX_WRITER_BUCKET_BITS);
        let key8 = |bucket: u32, j: u64| {
            ((u64::from(bucket) << shift) | j)
                .wrapping_mul(inv)
                .to_be_bytes()
        };
        let (hot, other) = (0x5Au32, 0x5Bu32);
        let keys = |in_hot: u64, in_other: u64| -> Vec<Key8> {
            let keys: Vec<Key8> = (0..in_hot)
                .map(|j| key8(hot, j))
                .chain((0..in_other).map(|j| key8(other, j)))
                .collect();
            for (i, k) in keys.iter().enumerate() {
                assert_eq!(key8_i64((u64::from_be_bytes(*k) ^ (1 << 63)) as i64), *k);
                let want = if (i as u64) < in_hot { hot } else { other };
                assert_eq!(
                    bucket_index(k, KEY_IDX_WRITER_BUCKET_BITS).expect("writer bucket bits"),
                    want
                );
            }
            keys
        };
        let plan = |keys: &[Key8]| {
            let mut plan = KeyIndexPlan::new(&[("f".into(), KeyType::I64)], &[])
                .expect("valid field set")
                .expect("one field");
            let (field, _) = plan.attr_field("f").expect("declared");
            for k in keys {
                plan.push(field, *k);
            }
            plan.seal_block(0);
            plan
        };
        let input = |keys: &[Key8]| {
            vec![KeyIdxFieldInput {
                name: "f".into(),
                key_type: KeyType::I64,
                entries: keys.iter().map(|k| (*k, 0)).collect(),
            }]
        };

        let at_cap = keys(max, 1);
        let kept = plan(&at_cap)
            .encode(cap)
            .expect("encode at the cap")
            .expect("a bucket of exactly the cap keeps the field");
        assert!(
            kept == encode_key_idx_with(
                &input(&at_cap),
                crate::key_index::RLOG_KEY_IDX_VERSION,
                KEY_IDX_WRITER_BUCKET_BITS
            )
            .expect("the codec accepts the cap"),
            "the writer encodes the field as the codec does"
        );
        let summary = verify_key_idx(&kept.bytes, kept.prefix_len).expect("verify");
        let fields: Vec<(&str, KeyType, u64, u32, u32)> = summary
            .fields
            .iter()
            .map(|f| {
                (
                    f.name.as_str(),
                    f.key_type,
                    f.entry_count,
                    f.bucket_entry_counts[hot as usize],
                    f.bucket_entry_counts[other as usize],
                )
            })
            .collect();
        assert_eq!(
            fields,
            vec![("f", KeyType::I64, max + 1, KEY_IDX_BUCKET_MAX_ENTRIES, 1)]
        );

        let over_cap = keys(max + 1, 0);
        let dropped = plan(&over_cap)
            .encode(cap)
            .expect("a field over the cap does not fail the encode");
        assert_eq!(dropped, None, "a bucket of cap + 1 leaves the field out");
        let refused = encode_key_idx(&input(&over_cap)).expect_err("the codec refuses cap + 1");
        assert!(
            refused
                .to_string()
                .contains("over KEY_IDX_BUCKET_MAX_ENTRIES"),
            "{refused}"
        );
    }

    /// Field-set validation is a typed refusal at finish, never a malformed
    /// section.
    #[test]
    fn key_index_field_set_is_validated() {
        use crate::key_index::KeyType;
        let refused = |fields: Vec<(String, KeyType)>| {
            let mut w =
                RlogWriter::new(RlogConfig::default(), identity()).with_key_index_fields(fields);
            w.push(base_record(0, 0)).expect("push");
            matches!(w.finish(), Err(LogSegError::LimitExceeded(_)))
        };
        assert!(refused(vec![("trace_id".into(), KeyType::Str)]));
        assert!(refused(vec![("span".into(), KeyType::Id16)]));
        assert!(refused(vec![
            ("a".into(), KeyType::I64),
            ("a".into(), KeyType::Str)
        ]));
        assert!(refused(vec![(String::new(), KeyType::I64)]));
        assert!(refused(vec![("x".repeat(129), KeyType::I64)]));
        assert!(refused(
            (0..65)
                .map(|i| (format!("f{i:02}"), KeyType::I64))
                .collect()
        ));
        assert!(!refused(
            (0..64)
                .map(|i| (format!("f{i:02}"), KeyType::I64))
                .collect()
        ));
    }

    #[test]
    fn write_stats_report_postings_bytes_and_distinct_counts() {
        // Two indexed fields, "svc" with 5 distinct values and "env" with 2.
        // The write-side POSTINGS metrics must report both fields,
        // the summed distinct count (7), the per-field maximum (5), and a
        // non-zero section byte length.
        let cfg = RlogConfig {
            block_target_records: 4,
            ..RlogConfig::default()
        };
        let mut w = RlogWriter::new(cfg, identity())
            .with_indexed_fields(vec!["svc".to_string(), "env".to_string()]);
        for i in 0..20i64 {
            let mut r = base_record(0, i);
            r.attrs
                .push(("svc".into(), AttrValue::Str(format!("s{}", i % 5))));
            r.attrs
                .push(("env".into(), AttrValue::Str(format!("e{}", i % 2))));
            w.push(r).expect("push");
        }
        let (_obj, stats) = w.finish_with_stats().expect("finish");
        assert_eq!(stats.postings_capped_fields, 0);
        assert_eq!(stats.postings_indexed_fields, 2, "svc and env both indexed");
        assert_eq!(stats.postings_distinct_total, 7, "5 (svc) + 2 (env)");
        assert_eq!(stats.postings_distinct_max, 5, "svc is the wider field");
        assert!(
            stats.postings_bytes > 0,
            "an object carrying postings reports a non-zero section length"
        );
    }

    #[test]
    fn write_stats_report_no_postings_when_no_field_configured() {
        // No indexed fields: no POSTINGS section, so every write-side POSTINGS
        // counter reports zero (absence is always legal, decision 5). The
        // dynamic-column counters are not POSTINGS counters: `base_record`'s
        // stream blob carries `lib` as a scope-level i64, a numeric
        // stream-level key, which draws one dynamic column even with no
        // per-record attribute (docs/log-segment-format.md "FIELD_DIR"), so
        // `dynamic_columns_used` is 1 and nothing overflows.
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        w.push(base_record(0, 0)).expect("push");
        let (_obj, stats) = w.finish_with_stats().expect("finish");
        // Field-by-field, not a full-struct `assert_eq!` against
        // `WriteStats::default()`: with `stage-timing` on, this single-record
        // write still builds one block's bloom, so `bloom_blocks` is
        // genuinely nonzero here and a full-struct comparison against the
        // all-default value would fail for a reason this test isn't about.
        assert_eq!(stats.postings_capped_fields, 0);
        assert_eq!(stats.postings_bytes, 0);
        assert_eq!(stats.postings_indexed_fields, 0);
        assert_eq!(stats.postings_distinct_total, 0);
        assert_eq!(stats.postings_distinct_max, 0);
        assert_eq!(stats.dynamic_columns_used, 1);
        assert_eq!(stats.dynamic_columns_overflowed, 0);
    }

    /// Fake time a [`TimedSink`] charges as each row's body is fed.
    const ROW_NS: u64 = 1_000_000_000;
    /// Fake time a [`TimedSink`] charges as each block ends, ahead of the
    /// builder's finish.
    const END_BLOCK_NS: u64 = 1_000;

    /// A token sink that moves the section clock's fake time on.
    struct TimedSink;

    impl TokenSink for TimedSink {
        fn token(&mut self, _: &[u8]) {}
    }

    impl BodyTokenSink for TimedSink {
        fn begin_block(&mut self) {}
        fn begin_row(&mut self) {
            clock_reads::advance(ROW_NS);
        }
        fn end_block(&mut self) {
            clock_reads::advance(END_BLOCK_NS);
        }
    }

    /// 30 records in ten blocks of 3, each with a string column `c` whose
    /// value differs in every row of a block, encoded with [`TimedSink`]
    /// under a fake section clock.
    fn encode_on_fake_time(dictionaries: bool, token_blooms: bool) -> EncodeStats {
        let recs: Vec<LogRecord> = (0..30)
            .map(|i| LogRecord {
                attrs: vec![("c".into(), AttrValue::Str(format!("v{}", i % 3)))],
                ..base_record(0, i)
            })
            .collect();
        let mut batch = ColumnarLogBatch::from_records(&recs);
        if dictionaries {
            batch = batch.with_dictionaries();
            assert!(!batch.dyn_col_dicts.is_empty(), "`c` has a dictionary");
        }
        let cfg = RlogConfig {
            block_target_records: 3,
            ..RlogConfig::default()
        };
        let mut w = RlogWriter::new(cfg, identity());
        if !token_blooms {
            w = w.without_token_blooms();
        }
        w.push_columnar(batch).expect("push_columnar");
        let layout = w.layout();
        let (bytes, _, encode) = clock_reads::with_fake_time(|| {
            w.build_with_sink(
                1,
                vec![0u8; 32],
                0,
                layout,
                BlockEncoder::Inline,
                SectionTiming::On,
                Some(&mut TimedSink),
            )
        })
        .expect("build");
        let blocks = crate::footer::open(&bytes).expect("open").block_count;
        assert_eq!(blocks, 10);
        encode
    }

    /// The bloom stages divide `bloom_ns` exactly and are in no section sum.
    /// The fake clock moves 1 ns at each read, [`INSERT_TEXT_NS`] at each
    /// [`insert_text`] call, [`ROW_NS`] at each row's body and
    /// [`END_BLOCK_NS`] at each block's end, so each stage's figure says
    /// which work ran inside it, over all ten blocks: 2 feed laps, 1 gather
    /// lap and 1 finish lap a block, and 1 lap for the section encode. The 60
    /// `insert_text` calls are the 30 severity texts and the 30 values of
    /// `c`, whether `c` is fed from its cells or from its dictionary.
    ///
    /// [`INSERT_TEXT_NS`]: clock_reads::INSERT_TEXT_NS
    #[test]
    fn bloom_stages_divide_the_bloom_section_over_every_block() {
        for dictionaries in [false, true] {
            let encode = encode_on_fake_time(dictionaries, true);
            let feed = 2 * 10 + 60 * clock_reads::INSERT_TEXT_NS + 30 * ROW_NS;
            let finish = 10 + 10 * END_BLOCK_NS;
            assert_eq!(
                encode.bloom_stages,
                BloomStages {
                    bloom_gather_ns: 10,
                    bloom_feed_ns: feed,
                    bloom_finish_ns: finish,
                    bloom_section_encode_ns: 1,
                },
                "dictionaries: {dictionaries}"
            );
            let s = encode.sections;
            assert_eq!(s.bloom_ns, 10 + feed + finish + 1);
            // 21 laps an object and 9 a block, of which 41 are the bloom's.
            assert_eq!(s.total_ns(), 21 + 9 * 10 - 41 + s.bloom_ns);
            assert_eq!(
                s.total_ns(),
                s.sort_group_ns
                    + s.column_build_ns
                    + s.page_encode_ns
                    + s.group_layout_ns
                    + s.section_zstd_ns
                    + s.bloom_ns
                    + s.postings_ns
                    + s.skip_key_idx_ns
                    + s.framing_ns
            );
        }
    }

    /// With token blooms off no text is fed: the feed stage holds its two
    /// laps a block and the sink's rows, no `insert_text` call, and the
    /// section encode is still timed.
    #[test]
    fn bloom_stages_without_token_blooms_time_no_text() {
        for dictionaries in [false, true] {
            let encode = encode_on_fake_time(dictionaries, false);
            assert_eq!(
                encode.bloom_stages,
                BloomStages {
                    bloom_gather_ns: 10,
                    bloom_feed_ns: 2 * 10 + 30 * ROW_NS,
                    bloom_finish_ns: 10 + 10 * END_BLOCK_NS,
                    bloom_section_encode_ns: 1,
                },
                "dictionaries: {dictionaries}"
            );
            assert_eq!(encode.bloom, BloomStaging::default());
        }
    }

    /// [`EncodeStats::add`] sums each bloom stage into its own field and
    /// leaves the sections alone.
    #[test]
    fn encode_stats_add_sums_the_bloom_stages() {
        let one = EncodeStats {
            bloom_stages: BloomStages {
                bloom_gather_ns: 3,
                bloom_feed_ns: 5,
                bloom_finish_ns: 7,
                bloom_section_encode_ns: 11,
            },
            ..EncodeStats::default()
        };
        let mut sum = one;
        sum.add(&one);
        assert_eq!(
            sum.bloom_stages,
            BloomStages {
                bloom_gather_ns: 6,
                bloom_feed_ns: 10,
                bloom_finish_ns: 14,
                bloom_section_encode_ns: 22,
            }
        );
        assert_eq!(sum.sections, EncodeSections::default());
    }

    /// A columnar encode asked for its [`EncodeStats`] reads the section
    /// clock once at its start, 21 times at boundaries outside the block
    /// loop and 9 times in each block, and twice more when the writer has
    /// indexed fields (the POSTINGS encode and its placement). A row-major
    /// encode reads it not at all, and an entry point that returns no
    /// `EncodeStats` only with the `stage-timing` feature.
    #[test]
    fn section_clock_reads_are_fixed_per_object_plus_nine_per_block() {
        #[derive(Clone, Copy)]
        enum Finish {
            EncodeStats,
            Compacted,
            Flush,
        }
        let recs: Vec<LogRecord> = (0..30).map(|i| base_record(0, i)).collect();
        let columnar = |block_target_records: usize, indexed: bool| {
            let cfg = RlogConfig {
                block_target_records,
                ..RlogConfig::default()
            };
            let mut w = RlogWriter::new(cfg, identity());
            if indexed {
                w = w.with_indexed_fields(vec!["service.name".to_string()]);
            }
            w.push_columnar(ColumnarLogBatch::from_records(&recs))
                .expect("push_columnar");
            w
        };
        let reads = |w: RlogWriter, finish: Finish| {
            clock_reads::take();
            let bytes = match finish {
                Finish::EncodeStats => w
                    .finish_compacted_with_encode_stats(1, vec![0u8; 32], 0)
                    .map(|(bytes, _, _)| bytes),
                Finish::Compacted => w.finish_compacted(1, vec![0u8; 32], 0),
                Finish::Flush => w.finish(),
            }
            .expect("finish");
            let blocks = crate::footer::open(&bytes).expect("open").block_count;
            (blocks, clock_reads::take())
        };
        assert_eq!(
            reads(columnar(3, false), Finish::EncodeStats),
            (10, 22 + 9 * 10)
        );
        assert_eq!(
            reads(columnar(5, false), Finish::EncodeStats),
            (6, 22 + 9 * 6)
        );
        assert_eq!(
            reads(columnar(3, true), Finish::EncodeStats),
            (10, 24 + 9 * 10)
        );
        let unread = if cfg!(feature = "stage-timing") {
            22 + 9 * 10
        } else {
            0
        };
        for finish in [Finish::Compacted, Finish::Flush] {
            assert_eq!(reads(columnar(3, false), finish), (10, unread));
        }

        let cfg = RlogConfig {
            block_target_records: 3,
            ..RlogConfig::default()
        };
        let mut row = RlogWriter::new(cfg, identity());
        for r in &recs {
            row.push(r.clone()).expect("push");
        }
        assert_eq!(reads(row, Finish::EncodeStats), (10, 0));
    }

    /// Fake CPU the writer thread's executor charges on each call.
    #[cfg(feature = "stage-timing")]
    const WRITER_CPU_PER_CALL: u64 = 7_000_003;
    /// Fake CPU each page job charges to the thread that runs it.
    #[cfg(feature = "stage-timing")]
    const JOB_CPU: u64 = 1_009;

    /// 30 records at `block_target_records: 3`: ten blocks, each below
    /// `PAGE_JOB_FLOOR` pages, so one page job per block.
    #[cfg(feature = "stage-timing")]
    fn cpu_fixture() -> RlogWriter {
        let recs: Vec<LogRecord> = (0..30).map(|i| base_record(0, i)).collect();
        let cfg = RlogConfig {
            block_target_records: 3,
            ..RlogConfig::default()
        };
        let mut w = RlogWriter::new(cfg, identity());
        w.push_columnar(ColumnarLogBatch::from_records(&recs))
            .expect("push_columnar");
        w
    }

    /// Runs `w` through [`RlogWriter::finish_with_encode_stats_on`] with an
    /// executor that charges [`WRITER_CPU_PER_CALL`] fake CPU to the writer
    /// thread on each call and runs every job on a spawned thread whose jobs
    /// charge [`JOB_CPU`] each. Returns the result and the (calls, jobs) the
    /// executor saw.
    #[cfg(feature = "stage-timing")]
    fn finish_spawned(w: RlogWriter) -> ((Vec<u8>, WriteStats, EncodeStats), (u64, u64)) {
        use crate::block::PageEncodeDone;
        let (mut calls, mut jobs_seen) = (0u64, 0u64);
        let mut spawned = |jobs: Vec<PageEncodeJob>| -> Result<Vec<PageEncodeDone>, LogSegError> {
            calls += 1;
            jobs_seen += jobs.len() as u64;
            crate::stage_cpu::advance_test_cpu_ns(WRITER_CPU_PER_CALL);
            std::thread::spawn(|| {
                crate::stage_cpu::set_test_job_cpu_ns(JOB_CPU);
                jobs.into_iter().map(PageEncodeJob::run).collect()
            })
            .join()
            .map_err(|_| LogSegError::PageEncode("job thread panicked".into()))
        };
        let out = w
            .finish_with_encode_stats_on(&mut spawned)
            .expect("finish_with_encode_stats_on");
        (out, (calls, jobs_seen))
    }

    /// With `stage-timing`, `sections_cpu` is read from the writer thread's
    /// CPU clock, not the wall clock, a page job another thread ran is counted
    /// off-thread with that thread's CPU, one the writer thread ran is not,
    /// and none of it changes a byte.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn cpu_sections_follow_the_cpu_clock_and_leave_bytes_identical() {
        use crate::block::PageEncodeDone;
        use crate::stage_cpu::{set_test_cpu_ns, set_test_job_cpu_ns};

        set_test_cpu_ns(0);
        let plain = cpu_fixture().finish().expect("finish");

        let (inline, _, inline_encode) = cpu_fixture()
            .finish_with_encode_stats()
            .expect("finish_with_encode_stats");
        assert_eq!(inline, plain);
        assert_eq!(inline_encode.sections_cpu, EncodeSections::default());
        assert_ne!(inline_encode.sections.total_ns(), 0);
        assert_eq!(inline_encode.page_jobs_off_thread, 0);
        assert_eq!(inline_encode.page_jobs_off_thread_cpu_ns, 0);

        let ((spawned, _, encode), (calls, jobs)) = finish_spawned(cpu_fixture());
        assert_eq!(spawned, plain);
        assert_eq!((calls, jobs), (10, 10), "one job per block, ten blocks");
        let advance = WRITER_CPU_PER_CALL * calls;
        assert_eq!(encode.sections_cpu.total_ns(), advance);
        assert_eq!(
            encode.sections_cpu,
            EncodeSections {
                page_encode_ns: advance,
                ..EncodeSections::default()
            },
            "the executor call is inside the page encode section"
        );
        assert_ne!(encode.sections.total_ns(), advance);
        assert_eq!(encode.page_jobs_off_thread, jobs);
        assert_eq!(encode.page_jobs_off_thread_cpu_ns, JOB_CPU * jobs);

        // Jobs run on the writer thread: their CPU is inside page_encode_ns
        // and none of it is counted again off-thread.
        set_test_job_cpu_ns(JOB_CPU);
        let (mut calls, mut jobs) = (0u64, 0u64);
        let mut here = |js: Vec<PageEncodeJob>| -> Result<Vec<PageEncodeDone>, LogSegError> {
            calls += 1;
            jobs += js.len() as u64;
            crate::stage_cpu::advance_test_cpu_ns(WRITER_CPU_PER_CALL);
            Ok(js.into_iter().map(PageEncodeJob::run).collect())
        };
        let (same, _, encode) = cpu_fixture()
            .finish_with_encode_stats_on(&mut here)
            .expect("finish_with_encode_stats_on");
        set_test_job_cpu_ns(0);
        assert_eq!(same, plain);
        assert_eq!((calls, jobs), (10, 10));
        assert_eq!(
            encode.sections_cpu,
            EncodeSections {
                page_encode_ns: WRITER_CPU_PER_CALL * calls + JOB_CPU * jobs,
                ..EncodeSections::default()
            }
        );
        assert_eq!(encode.page_jobs_off_thread, 0);
        assert_eq!(encode.page_jobs_off_thread_cpu_ns, 0);
    }

    /// A row-major writer times no section, by either clock.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn a_row_major_writer_reports_no_cpu_sections() {
        crate::stage_cpu::set_test_cpu_ns(0);
        let row = || {
            let cfg = RlogConfig {
                block_target_records: 3,
                ..RlogConfig::default()
            };
            let mut w = RlogWriter::new(cfg, identity());
            for i in 0..30 {
                w.push(base_record(0, i)).expect("push");
            }
            w
        };
        let (_, _, inline) = row().finish_with_encode_stats().expect("finish");
        assert_eq!(inline.sections, EncodeSections::default());
        assert_eq!(inline.sections_cpu, EncodeSections::default());
        let ((_, _, spawned), (_, jobs)) = finish_spawned(row());
        assert_eq!(jobs, 10);
        assert_eq!(spawned.sections, EncodeSections::default());
        assert_eq!(spawned.sections_cpu, EncodeSections::default());
        assert_eq!(spawned.page_jobs_off_thread, jobs);
        assert_eq!(spawned.page_jobs_off_thread_cpu_ns, JOB_CPU * jobs);
    }

    /// The CPU-counting entry point refuses a short result set with the same
    /// typed error as [`RlogWriter::finish_on`].
    #[cfg(feature = "stage-timing")]
    #[test]
    fn encode_stats_on_refuses_an_executor_that_drops_a_result() {
        use crate::block::PageEncodeDone;
        let mut short = |jobs: Vec<PageEncodeJob>| -> Result<Vec<PageEncodeDone>, LogSegError> {
            Ok(jobs.into_iter().skip(1).map(PageEncodeJob::run).collect())
        };
        let err = cpu_fixture()
            .finish_with_encode_stats_on(&mut short)
            .expect_err("a missing result must fail");
        assert!(
            matches!(&err, LogSegError::PageEncode(m) if m == "0 results for 1 jobs"),
            "{err:?}"
        );
    }

    /// [`EncodeStats::add`] sums the CPU fields as it sums the wall ones.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn encode_stats_add_sums_the_cpu_fields() {
        let one = EncodeStats {
            sections_cpu: EncodeSections {
                bloom_ns: 3,
                ..EncodeSections::default()
            },
            page_jobs_off_thread: 2,
            page_jobs_off_thread_cpu_ns: 5,
            bloom_keys: crate::stage_cpu::BloomKeyTotals {
                keys: 7,
                token_bytes: 11,
            },
            ..EncodeStats::default()
        };
        let mut sum = one;
        sum.add(&one);
        assert_eq!(sum.sections_cpu.bloom_ns, 6);
        assert_eq!(sum.page_jobs_off_thread, 4);
        assert_eq!(sum.page_jobs_off_thread_cpu_ns, 10);
        assert_eq!(sum.bloom_keys.keys, 14);
        assert_eq!(sum.bloom_keys.token_bytes, 22);
    }

    /// A flush records the key count its bloom builders report, and those
    /// keys' token bytes, on the row path and the columnar one. Each of the
    /// ten 3-record blocks hashes `hello`, `w00` to `w02` and the three
    /// 9-byte bodies, plus `info` and `INFO` for the severity: 9 keys and
    /// 5 + 9 + 27 + 8 = 49 token bytes.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn a_flush_records_the_bloom_key_count_its_builders_report() {
        let recs: Vec<LogRecord> = (0..30)
            .map(|i| LogRecord {
                body: format!("hello w{i:02}"),
                ..base_record(0, i)
            })
            .collect();
        let cfg = RlogConfig {
            block_target_records: 3,
            ..RlogConfig::default()
        };
        let mut row = RlogWriter::new(cfg, identity());
        for r in &recs {
            row.push(r.clone()).expect("push");
        }
        let mut columnar = RlogWriter::new(cfg, identity());
        columnar
            .push_columnar(ColumnarLogBatch::from_records(&recs))
            .expect("push_columnar");
        for (path, w) in [("row", row), ("columnar", columnar)] {
            let _ = bloom_probe::take_staging_counts();
            let (_, stats, encode) = w.finish_with_encode_stats().expect("finish");
            let staged = bloom_probe::take_staging_counts().staged;
            assert_eq!(stats.bloom_blocks, 10, "{path}");
            assert_eq!(encode.bloom_keys.keys, staged, "{path}");
            assert_eq!(encode.bloom_keys.keys, 10 * 9, "{path}");
            assert_eq!(encode.bloom_keys.token_bytes, 10 * 49, "{path}");
        }
    }

    /// `bloom_blocks` counts one block per bloom sample, no more, no fewer
    /// (issue #1516). `block_target_records: 3` chunks 30 pushed records into
    /// exactly 10 blocks (`chunk_blocks` splits by record count alone here;
    /// `block_max_bytes`'s default 8MB is nowhere near reached at this
    /// scale), so the count is pinned to 10, not merely asserted nonzero: a
    /// build that recorded one sample for the whole write instead of one per
    /// block would still pass a `> 0` check but fails this one.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn bloom_blocks_reports_exactly_one_sample_per_block() {
        let cfg = RlogConfig {
            block_target_records: 3,
            ..RlogConfig::default()
        };
        let mut w = RlogWriter::new(cfg, identity());
        for i in 0..30i64 {
            w.push(base_record(0, i)).expect("push");
        }
        let (_obj, stats) = w.finish_with_stats().expect("finish");
        assert_eq!(
            stats.bloom_blocks, 10,
            "30 records at block_target_records=3 must chunk into exactly 10 blocks, one bloom sample each"
        );
        // bloom_total_ns is a wall-clock duration; deliberately not asserted
        // on beyond the block count above.
    }

    /// The timed bloom region covers bloom construction and nothing else: in
    /// neither build path does POSTINGS term accumulation sit between the
    /// `Instant::now()` and the `elapsed()` sample (issue #1516).
    ///
    /// Asserted over this file's own source, not over durations. The
    /// contamination being excluded is a few `BTreeMap` inserts per row, so
    /// any duration-based check would be a wall-clock band, which this repo
    /// treats as a defect (`scripts/check-injected-clock-helpers.sh`), and
    /// comparing an indexed-field workload against a bare one cannot separate
    /// that cost from run-to-run noise. What the claim is really about is
    /// which statements the timing window encloses, and that is exact.
    ///
    /// The region delimiters are assembled with `concat!` so this test's own
    /// source does not contain them and cannot match itself.
    #[test]
    fn timed_bloom_region_excludes_postings_work() {
        const SRC: &str = include_str!("writer.rs");
        let open = concat!("bloom_start = std::time::", "Instant::now();");
        let close = concat!("bloom_start.", "elapsed()");

        let mut regions: Vec<&str> = Vec::new();
        let mut rest = SRC;
        while let Some(i) = rest.find(open) {
            let after = &rest[i + open.len()..];
            let end = after
                .find(close)
                .expect("every timed bloom region closes with an elapsed() sample");
            regions.push(&after[..end]);
            rest = &after[end..];
        }
        assert_eq!(
            regions.len(),
            2,
            "exactly two timed bloom regions exist, one per build path"
        );
        // One region per path, not the same path counted twice: the row path
        // blooms `row.body`, the columnar path blooms `g_body`.
        assert_eq!(
            regions[0].matches("row.body").count(),
            1,
            "the first timed region is `build_object`'s"
        );
        assert_eq!(
            regions[1].matches("g_body").count(),
            1,
            "the second timed region is `build_object_columnar`'s"
        );
        for (i, region) in regions.iter().enumerate() {
            assert_eq!(
                region.matches("BloomBuilder::new(").count(),
                1,
                "timed region {i} opens on exactly one bloom builder"
            );
            assert_eq!(
                region
                    .matches(concat!("builder.", "finish_exact()"))
                    .count(),
                1,
                "timed region {i} closes on exactly one bloom finish"
            );
            assert_eq!(
                region.matches("postings").count(),
                0,
                "timed region {i} must not touch POSTINGS: bloom timing would \
                 overstate bloom by the term-accumulation cost for any tenant \
                 with indexed fields"
            );
        }
    }

    /// A fixture check, not a runtime counterpart to
    /// [`timed_bloom_region_excludes_postings_work`]: bloom sampling is one
    /// entry per block, and where the POSTINGS pass sits relative to the
    /// timed bloom region has no effect on block chunking, so
    /// `indexed_stats.bloom_blocks == bare_stats.bloom_blocks` would hold
    /// whether or not the exclusion in that test were real. What this test
    /// proves is that the indexed write performs real, nonzero POSTINGS work
    /// (its counters are exact), so the source-scan exclusion above is about
    /// a workload that actually has something to exclude, not an empty one.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn indexed_write_performs_real_postings_work() {
        let cfg = RlogConfig {
            block_target_records: 3,
            ..RlogConfig::default()
        };
        let records: Vec<LogRecord> = (0..30i64)
            .map(|i| {
                let mut r = base_record(0, i);
                r.attrs
                    .push(("svc".into(), AttrValue::Str(format!("s{}", i % 5))));
                r
            })
            .collect();

        let mut bare = RlogWriter::new(cfg, identity());
        let mut indexed = RlogWriter::new(cfg, identity()).with_indexed_fields(vec!["svc".into()]);
        for r in &records {
            bare.push(r.clone()).expect("push bare");
            indexed.push(r.clone()).expect("push indexed");
        }
        let (_, bare_stats) = bare.finish_with_stats().expect("finish bare");
        let (_, indexed_stats) = indexed.finish_with_stats().expect("finish indexed");

        assert_eq!(bare_stats.postings_indexed_fields, 0);
        assert_eq!(indexed_stats.postings_indexed_fields, 1, "svc");
        assert_eq!(indexed_stats.postings_distinct_total, 5, "s0..s4");
        assert_eq!(bare_stats.bloom_blocks, 10);
        assert_eq!(
            indexed_stats.bloom_blocks, bare_stats.bloom_blocks,
            "block chunking is unaffected by indexed fields, not evidence of timing exclusion"
        );
    }

    #[test]
    fn postings_cap_drops_field_and_raises_counter() {
        // 50 distinct values, cap of 2: the field must be dropped, the
        // counter must fire, and the field must read back as "not indexed"
        // (Ok(None)), never as a narrowed or wrong result
        // (docs/adrs/0049-rlog-postings.md decision 4 and 5).
        let cfg = RlogConfig {
            block_target_records: 4,
            postings_max_distinct: 2,
            ..RlogConfig::default()
        };
        let mut w = RlogWriter::new(cfg, identity()).with_indexed_fields(vec!["svc".to_string()]);
        for i in 0..50i64 {
            let mut r = base_record(0, i);
            r.attrs
                .push(("svc".into(), AttrValue::Str(format!("s{i}"))));
            w.push(r).expect("push");
        }
        let (obj, stats) = w.finish_with_stats().expect("finish");
        assert_eq!(stats.postings_capped_fields, 1);
        // A capped field contributes no term dictionary, so it is excluded from
        // the distinct-value accounting entirely.
        assert_eq!(stats.postings_indexed_fields, 0);
        assert_eq!(stats.postings_distinct_total, 0);
        assert_eq!(stats.postings_distinct_max, 0);

        let footer = open(&obj).expect("open");
        let fd = read_field_dir(&obj, &footer);
        let cid = fd
            .column("svc", FieldType::Str)
            .expect("svc column present")
            .column_id;
        let pd_desc = footer
            .section(kind::POSTINGS)
            .expect("postings section still present (other fields could exist)");
        let pd_bytes = &obj[pd_desc.offset as usize..(pd_desc.offset + pd_desc.len) as usize];
        let section = crate::postings::PostingsSection::parse(pd_bytes).expect("parse postings");
        assert_eq!(
            section.probe(cid, b"s0").expect("probe"),
            None,
            "capped field must read back as not-indexed, not as an empty/wrong result"
        );

        // The field is still fully queryable via the exact scan: every
        // record with "svc" = "s7" is still found, capped postings or not.
        let reader = RlogReader::new(&obj, &cfg).expect("open reader");
        let (rows, _) = reader
            .scan(&Predicate::Equals {
                field: crate::record::FieldSel::Attr("svc".into()),
                value: AttrValue::Str("s7".into()),
            })
            .expect("scan");
        assert_eq!(rows.len(), 1);
    }

    /// Bit-pattern attribute equality (CLAUDE.md: float compares use
    /// `f64::to_bits`, never `==`, so -0.0 and a NaN payload are significant).
    fn attr_eq(a: &AttrValue, b: &AttrValue) -> bool {
        match (a, b) {
            (AttrValue::F64(x), AttrValue::F64(y)) => x.to_bits() == y.to_bits(),
            _ => a == b,
        }
    }

    /// The empty resource+scope blob: no stream-level key, so the dynamic-column
    /// budget below is spent purely on per-record attributes and `lib`/
    /// `service.name` from `attrs_blob` do not perturb the count.
    fn empty_stream_blob() -> Vec<u8> {
        stream_attrs_bytes(&[], "", "", &[])
    }

    #[test]
    fn dynamic_column_budget_reports_used_and_overflowed() {
        // Budget of 3 over 5 distinct (name, type) pairs. The records ARRIVE in
        // reverse-lexicographic order (e, d, c, b, a), so an arrival-order
        // selection would give columns to e, d, c; the writer selects
        // lexicographically, so a, b, c win and d, e overflow. The counts alone
        // (used 3, overflowed 2) hold under either rule -- the FIELD_DIR
        // membership check below is what pins the order.
        let cfg = RlogConfig {
            max_dynamic_columns: 3,
            ..RlogConfig::default()
        };
        let blob = empty_stream_blob();
        let mut w = RlogWriter::new(cfg, identity());
        for (i, name) in ["e", "d", "c", "b", "a"].iter().enumerate() {
            let mut r = base_record(0, i as i64);
            r.stream_attrs = blob.clone();
            r.attrs = vec![((*name).to_string(), AttrValue::Str(format!("v_{name}")))];
            w.push(r).expect("push");
        }
        let (obj, stats) = w.finish_with_stats().expect("finish");

        assert_eq!(stats.dynamic_columns_used, 3, "first 3 pairs get a column");
        assert_eq!(stats.dynamic_columns_overflowed, 2, "the other 2 overflow");

        let footer = open(&obj).expect("open");
        let fd = read_field_dir(&obj, &footer);
        assert_eq!(fd.len(), 3, "exactly the budget of columns");
        for name in ["a", "b", "c"] {
            assert!(
                fd.column(name, FieldType::Str).is_some(),
                "lexicographic winner {name} must have a column, not the arrival-order pick"
            );
        }
        for name in ["d", "e"] {
            assert!(
                fd.column(name, FieldType::Str).is_none(),
                "overflow key {name} must have no column"
            );
        }
    }

    #[test]
    fn budget_overflow_folds_to_attrs_raw_without_value_loss() {
        // Budget of 4 over 6 distinct names, mixed types including f64(-0.0)
        // (columnar) and f64(1.5)/f64(NaN payload) (overflow), so both the
        // columnar and the attrs_raw paths carry a float whose bits must
        // survive. Lexicographic order: a,b,c,d get columns; e,f overflow.
        let cfg = RlogConfig {
            max_dynamic_columns: 4,
            ..RlogConfig::default()
        };
        let blob = empty_stream_blob();
        // Three records, each carrying all six attributes with per-record
        // values, so every column holds a real per-row value and every record
        // has two overflow attributes.
        let nan = f64::from_bits(0x7ff8_0000_0000_0abc);
        let attrs_for = |rec: i64| -> Vec<(String, AttrValue)> {
            vec![
                ("a".into(), AttrValue::I64(rec)),
                ("b".into(), AttrValue::Str(format!("s{rec}"))),
                ("c".into(), AttrValue::Bool(rec % 2 == 0)),
                (
                    "d".into(),
                    AttrValue::F64(if rec == 0 { -0.0 } else { rec as f64 }),
                ),
                (
                    "e".into(),
                    AttrValue::F64(if rec == 2 { nan } else { 1.5 * rec as f64 }),
                ),
                (
                    "f".into(),
                    AttrValue::Bytes(vec![rec as u8, 0xff, rec as u8]),
                ),
            ]
        };

        let mut w = RlogWriter::new(cfg, identity());
        for rec in 0..3i64 {
            let mut r = base_record(0, rec);
            r.stream_attrs = blob.clone();
            r.attrs = attrs_for(rec);
            w.push(r).expect("push");
        }
        let (obj, stats) = w.finish_with_stats().expect("finish");
        assert_eq!(stats.dynamic_columns_used, 4);
        assert_eq!(stats.dynamic_columns_overflowed, 2, "e and f overflow");

        // e and f are not columnar; they can only be read back through attrs_raw.
        let footer = open(&obj).expect("open");
        let fd = read_field_dir(&obj, &footer);
        assert!(fd.column("e", FieldType::F64).is_none());
        assert!(fd.column("f", FieldType::Bytes).is_none());

        // Every attribute of every record reads back with its exact value and
        // type, columnar and overflowed alike -- nothing dropped or corrupted
        // at or across the budget boundary.
        let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open reader");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(rows.len(), 3);
        for rec in 0..3i64 {
            let row = rows
                .iter()
                .find(|r| r.ts_ns == rec)
                .unwrap_or_else(|| panic!("record ts {rec} present"));
            let got: HashMap<&str, &AttrValue> =
                row.attrs.iter().map(|(k, v)| (k.as_str(), v)).collect();
            let want = attrs_for(rec);
            assert_eq!(
                got.len(),
                want.len(),
                "record {rec}: no attribute added or dropped"
            );
            for (name, value) in &want {
                let read = got
                    .get(name.as_str())
                    .unwrap_or_else(|| panic!("record {rec} attribute {name} read back"));
                assert!(
                    attr_eq(read, value),
                    "record {rec} attribute {name}: read {read:?} != written {value:?}"
                );
            }
        }
    }

    /// Differential/content-stability guard for the `column_lookup` refactor
    /// (issue #570): every per-record attribute is routed to its dynamic column
    /// purely by the lookup, so a wrong probe result would misfile or drop a
    /// value. Building a multi-row object over five distinct `(name, type)`
    /// columns and reading every value back exactly -- plus asserting the build
    /// is byte-stable -- proves the change is a pure performance change, not a
    /// behavior change. Reverting `column_lookup` to ignore the type byte (e.g.
    /// `column_of.values().find_map(|m| m.get(name)).copied()`) misroutes a
    /// value to another type's column and fails the read-back below.
    #[test]
    fn lookup_refactor_preserves_column_content() {
        let blob = empty_stream_blob();
        let nan = f64::from_bits(0x7ff8_0000_0000_0abc);
        // Five distinct names, one per type, each carried by every record so
        // each column holds a real per-row value. Read-back stays unambiguous
        // because no record carries a name twice.
        let attrs_for = |rec: i64| -> Vec<(String, AttrValue)> {
            vec![
                ("a_str".into(), AttrValue::Str(format!("s{rec}"))),
                ("b_i64".into(), AttrValue::I64(rec * 7 - 3)),
                ("c_bool".into(), AttrValue::Bool(rec % 2 == 0)),
                (
                    "d_f64".into(),
                    AttrValue::F64(if rec == 4 { nan } else { rec as f64 - 0.5 }),
                ),
                (
                    "e_bytes".into(),
                    AttrValue::Bytes(vec![rec as u8, 0x00, 0xff]),
                ),
            ]
        };
        let build = || {
            let mut w = RlogWriter::new(RlogConfig::default(), identity());
            for rec in 0..8i64 {
                let mut r = base_record(0, rec);
                r.stream_attrs = blob.clone();
                r.attrs = attrs_for(rec);
                w.push(r).expect("push");
            }
            w.finish().expect("finish")
        };
        let obj = build();
        assert_eq!(obj, build(), "identical input must stay byte-identical");

        let footer = open(&obj).expect("open");
        let fd = read_field_dir(&obj, &footer);
        assert_eq!(fd.len(), 5, "one column per distinct (name, type)");
        for (name, ty) in [
            ("a_str", FieldType::Str),
            ("b_i64", FieldType::I64),
            ("c_bool", FieldType::Bool),
            ("d_f64", FieldType::F64),
            ("e_bytes", FieldType::Bytes),
        ] {
            let col = fd
                .column(name, ty)
                .unwrap_or_else(|| panic!("{name} column"));
            // Every record populates every column: a value that failed to route
            // to its column would fold into `attrs_raw` and leave the column
            // all-null, so a null here catches a misrouting lookup even though
            // the reader's merged view would still surface the overflowed value.
            assert_eq!(col.null_count, 0, "{name} column populated by every row");
        }

        let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open reader");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(rows.len(), 8);
        for rec in 0..8i64 {
            let row = rows
                .iter()
                .find(|r| r.ts_ns == rec)
                .unwrap_or_else(|| panic!("record ts {rec}"));
            let got: HashMap<&str, &AttrValue> =
                row.attrs.iter().map(|(k, v)| (k.as_str(), v)).collect();
            for (name, value) in &attrs_for(rec) {
                let read = got
                    .get(name.as_str())
                    .unwrap_or_else(|| panic!("record {rec} attribute {name} read back"));
                assert!(
                    attr_eq(read, value),
                    "record {rec} attribute {name}: read {read:?} != written {value:?}"
                );
            }
        }
    }

    /// The "new column first seen mid-object" path (issue #570): a `(name, type)`
    /// pair introduced only by a LATER row must get its own column, never alias
    /// onto an earlier column with a similar name or the same name under a
    /// different type.
    ///
    /// Rows 0..5 carry `("col", Str)`. Rows 5..10 carry `("col", I64)` (same name,
    /// new type, first seen late) and `("cola", Str)` (adjacent name, first seen
    /// late). All three must be distinct columns, and every row must read back
    /// the value it actually wrote. If `column_lookup` aliased `("col", I64)`
    /// onto `("col", Str)` or `("cola", Str)`, the late I64 rows would misroute
    /// and the read-back fails.
    #[test]
    fn later_row_first_seen_column_gets_fresh_index() {
        let blob = empty_stream_blob();
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        for rec in 0..10i64 {
            let mut r = base_record(0, rec);
            r.stream_attrs = blob.clone();
            if rec < 5 {
                r.attrs = vec![("col".into(), AttrValue::Str(format!("early{rec}")))];
            } else {
                r.attrs = vec![
                    ("col".into(), AttrValue::I64(rec * 11)),
                    ("cola".into(), AttrValue::Str(format!("late{rec}"))),
                ];
            }
            w.push(r).expect("push");
        }
        let obj = w.finish().expect("finish");

        let footer = open(&obj).expect("open");
        let fd = read_field_dir(&obj, &footer);
        let col_str = fd
            .column("col", FieldType::Str)
            .expect("(col, Str)")
            .column_id;
        let col_i64 = fd
            .column("col", FieldType::I64)
            .expect("(col, I64)")
            .column_id;
        let cola_str = fd
            .column("cola", FieldType::Str)
            .expect("(cola, Str)")
            .column_id;
        assert_eq!(fd.len(), 3, "three distinct columns");
        assert_ne!(
            col_str, col_i64,
            "same name, different type: distinct columns"
        );
        assert_ne!(col_str, cola_str, "adjacent names: distinct columns");
        assert_ne!(col_i64, cola_str);

        let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open reader");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(rows.len(), 10);
        for rec in 0..10i64 {
            let row = rows
                .iter()
                .find(|r| r.ts_ns == rec)
                .unwrap_or_else(|| panic!("record ts {rec}"));
            let got: HashMap<&str, &AttrValue> =
                row.attrs.iter().map(|(k, v)| (k.as_str(), v)).collect();
            if rec < 5 {
                assert_eq!(
                    got.get("col"),
                    Some(&&AttrValue::Str(format!("early{rec}"))),
                    "early row {rec} keeps its Str col"
                );
                assert!(!got.contains_key("cola"), "cola absent from early rows");
            } else {
                assert_eq!(
                    got.get("col"),
                    Some(&&AttrValue::I64(rec * 11)),
                    "late row {rec} col is the newly-columned I64"
                );
                assert_eq!(
                    got.get("cola"),
                    Some(&&AttrValue::Str(format!("late{rec}"))),
                    "late row {rec} cola read back"
                );
            }
        }
    }

    /// No two distinct `(name, type)` pairs ever collapse onto one column under
    /// the nested-map lookup (issue #570), even for adjacent short names and for
    /// one name carried under three different type tags. Ten `("kN", Str)`
    /// columns plus `("k0", I64)` and `("k0", Bool)` must be twelve distinct
    /// columns, each reading back its own value.
    #[test]
    fn distinct_names_and_types_never_alias_to_one_column() {
        let blob = empty_stream_blob();
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        // Row r carries k0..k9 as Str; rows also carry k0 as I64 (even rows) and
        // k0 as Bool (odd rows), so k0 splits into three columns across rows.
        for rec in 0..6i64 {
            let mut r = base_record(0, rec);
            r.stream_attrs = blob.clone();
            let mut attrs: Vec<(String, AttrValue)> = (0..10)
                .map(|n| (format!("k{n}"), AttrValue::Str(format!("k{n}_v{rec}"))))
                .collect();
            if rec % 2 == 0 {
                attrs.push(("k0".into(), AttrValue::I64(rec)));
            } else {
                attrs.push(("k0".into(), AttrValue::Bool(true)));
            }
            r.attrs = attrs;
            w.push(r).expect("push");
        }
        let obj = w.finish().expect("finish");

        let footer = open(&obj).expect("open");
        let fd = read_field_dir(&obj, &footer);
        // 10 Str columns (k0..k9) + (k0, I64) + (k0, Bool) = 12.
        assert_eq!(
            fd.len(),
            12,
            "every distinct (name, type) gets its own column"
        );
        let mut ids: BTreeSet<u32> = BTreeSet::new();
        for n in 0..10 {
            let name = format!("k{n}");
            ids.insert(
                fd.column(&name, FieldType::Str)
                    .unwrap_or_else(|| panic!("({name}, Str)"))
                    .column_id,
            );
        }
        ids.insert(
            fd.column("k0", FieldType::I64)
                .expect("(k0, I64)")
                .column_id,
        );
        ids.insert(
            fd.column("k0", FieldType::Bool)
                .expect("(k0, Bool)")
                .column_id,
        );
        assert_eq!(ids.len(), 12, "no two columns share a column_id");

        // Every Str value reads back on every row: proves no adjacent-name probe
        // aliased onto a neighbour.
        let reader = RlogReader::new(&obj, &RlogConfig::default()).expect("open reader");
        let (rows, _) = reader.scan(&Predicate::And(Vec::new())).expect("scan");
        assert_eq!(rows.len(), 6);
        for rec in 0..6i64 {
            let row = rows
                .iter()
                .find(|r| r.ts_ns == rec)
                .unwrap_or_else(|| panic!("record ts {rec}"));
            for n in 0..10 {
                let name = format!("k{n}");
                let want = AttrValue::Str(format!("k{n}_v{rec}"));
                let found = row.attrs.iter().any(|(k, v)| k == &name && v == &want);
                assert!(
                    found,
                    "record {rec} attribute {name} read back as its own value"
                );
            }
        }
    }

    /// The ADR-0109 decision 7 acceptance anchor: the columnar build path
    /// (`push_columnar` + `finish_with_stats`) produces byte-identical object
    /// bytes and field-identical `WriteStats` to the row path
    /// (`push` + `finish_with_stats`) for the same records.
    mod columnar_differential {
        use super::*;
        use crate::columnar_batch::{ColumnarLogBatch, DynCells, DynColumn};
        use proptest::prelude::*;
        use proptest::test_runner::TestCaseError;

        fn arb_attr_value() -> impl Strategy<Value = AttrValue> {
            let leaf = prop_oneof![
                any::<i64>().prop_map(AttrValue::I64),
                any::<f64>().prop_map(AttrValue::F64),
                any::<bool>().prop_map(AttrValue::Bool),
                "[a-z]{0,4}".prop_map(AttrValue::Str),
                proptest::collection::vec(any::<u8>(), 0..4).prop_map(AttrValue::Bytes),
            ];
            leaf.prop_recursive(2, 6, 3, |inner| {
                prop_oneof![
                    proptest::collection::vec(inner.clone(), 0..3).prop_map(AttrValue::List),
                    proptest::collection::vec(("[a-z]{1,3}", inner), 0..3).prop_map(AttrValue::Map),
                ]
            })
        }

        fn arb_name() -> impl Strategy<Value = String> {
            // A small pool so duplicate keys within a record and the same key
            // with two value types across records both arise; `http.status` and
            // `a` are also indexed below.
            prop::sample::select(vec!["a", "b", "c", "dup", "http.status", "svc.k"])
                .prop_map(String::from)
        }

        fn arb_record() -> impl Strategy<Value = LogRecord> {
            (
                0u8..3,
                0i64..40,
                0u8..30,
                prop::sample::select(vec!["", "INFO", "ERROR"]),
                prop::sample::select(vec!["", "hello", "a b c"]),
                prop_oneof![Just(None), any::<[u8; 16]>().prop_map(Some)],
                prop_oneof![Just(None), any::<[u8; 8]>().prop_map(Some)],
                any::<u32>(),
                proptest::collection::vec((arb_name(), arb_attr_value()), 0..6),
            )
                .prop_map(|(s, ts, sev, sevt, body, trace, span, flags, attrs)| {
                    LogRecord {
                        stream_id: id(s),
                        stream_attrs: attrs_blob(s),
                        ts_ns: ts,
                        observed_ts_ns: ts,
                        severity_num: sev,
                        severity_text: sevt.into(),
                        body: body.into(),
                        trace_id: trace,
                        span_id: span,
                        flags,
                        attrs,
                    }
                })
        }

        fn split(recs: &[LogRecord], n: usize) -> Vec<&[LogRecord]> {
            if n <= 1 || recs.is_empty() {
                return vec![recs];
            }
            let chunk = recs.len().div_ceil(n).max(1);
            recs.chunks(chunk).collect()
        }

        fn indexed() -> Vec<String> {
            // `service.name` lives only on the resource (stream-level-only,
            // indexed); `http.status`/`a` are per-record indexed keys.
            vec![
                "service.name".to_string(),
                "http.status".to_string(),
                "a".to_string(),
            ]
        }

        /// Assert the row and columnar builds agree on every deterministic
        /// [`WriteStats`] field, and on the BLOCK COUNT (not the durations)
        /// of the bloom fields.
        ///
        /// `bloom_total_ns` holds a wall-clock measurement, so a full-struct
        /// `prop_assert_eq!(rs, cs)` under `stage-timing` compares two
        /// independently measured durations and fails whenever the machine
        /// is loaded, even though both encoders emitted byte-identical
        /// output. `bloom_blocks` is deterministic (one per block, and both
        /// paths cut the same blocks, which `columnar_cuts_identical_blocks`
        /// pins), so it is what parity means here.
        ///
        /// The destructuring binds are the add-a-field guard: neither uses
        /// `..`, so a new `WriteStats` field stops this function compiling
        /// until the field is compared here or deliberately excluded.
        fn prop_stats_match(rs: &WriteStats, cs: &WriteStats) -> Result<(), TestCaseError> {
            let WriteStats {
                postings_capped_fields: r_capped,
                postings_bytes: r_bytes,
                postings_indexed_fields: r_indexed,
                postings_distinct_total: r_distinct_total,
                postings_distinct_max: r_distinct_max,
                dynamic_columns_used: r_dyn_used,
                dynamic_columns_overflowed: r_dyn_overflowed,
                body_paths_over_cap: r_over_cap,
                bodies_unparsed: r_unparsed,
                #[cfg(feature = "stage-timing")]
                    bloom_total_ns: _r_bloom_total_ns,
                #[cfg(feature = "stage-timing")]
                    bloom_blocks: r_bloom_blocks,
            } = rs;
            let WriteStats {
                postings_capped_fields: c_capped,
                postings_bytes: c_bytes,
                postings_indexed_fields: c_indexed,
                postings_distinct_total: c_distinct_total,
                postings_distinct_max: c_distinct_max,
                dynamic_columns_used: c_dyn_used,
                dynamic_columns_overflowed: c_dyn_overflowed,
                body_paths_over_cap: c_over_cap,
                bodies_unparsed: c_unparsed,
                #[cfg(feature = "stage-timing")]
                    bloom_total_ns: _c_bloom_total_ns,
                #[cfg(feature = "stage-timing")]
                    bloom_blocks: c_bloom_blocks,
            } = cs;
            prop_assert_eq!(r_capped, c_capped, "postings_capped_fields");
            prop_assert_eq!(r_bytes, c_bytes, "postings_bytes");
            prop_assert_eq!(r_indexed, c_indexed, "postings_indexed_fields");
            prop_assert_eq!(
                r_distinct_total,
                c_distinct_total,
                "postings_distinct_total"
            );
            prop_assert_eq!(r_distinct_max, c_distinct_max, "postings_distinct_max");
            prop_assert_eq!(r_dyn_used, c_dyn_used, "dynamic_columns_used");
            prop_assert_eq!(
                r_dyn_overflowed,
                c_dyn_overflowed,
                "dynamic_columns_overflowed"
            );
            prop_assert_eq!(r_over_cap, c_over_cap, "body_paths_over_cap");
            prop_assert_eq!(r_unparsed, c_unparsed, "bodies_unparsed");
            #[cfg(feature = "stage-timing")]
            prop_assert_eq!(
                r_bloom_blocks,
                c_bloom_blocks,
                "bloom_blocks (one per block); bloom_total_ns is wall clock and is not compared"
            );
            Ok(())
        }

        fn row_object(cfg: RlogConfig, recs: &[LogRecord]) -> (Vec<u8>, WriteStats) {
            let mut w = RlogWriter::new(cfg, identity()).with_indexed_fields(indexed());
            for r in recs {
                w.push(r.clone()).expect("row push");
            }
            w.finish_with_stats().expect("row finish")
        }

        fn columnar_object(
            cfg: RlogConfig,
            recs: &[LogRecord],
            nbatches: usize,
        ) -> (Vec<u8>, WriteStats) {
            let mut w = RlogWriter::new(cfg, identity()).with_indexed_fields(indexed());
            for chunk in split(recs, nbatches) {
                if chunk.is_empty() {
                    continue;
                }
                w.push_columnar(ColumnarLogBatch::from_records(chunk))
                    .expect("columnar push");
            }
            w.finish_with_stats().expect("columnar finish")
        }

        /// Like [`columnar_object`], but attaches the dictionary shape to every
        /// batch ([`ColumnarLogBatch::with_dictionaries`]) so the writer takes
        /// the per-distinct dictionary encode and bloom path (ADR-0109
        /// decision 3, #603).
        fn columnar_object_dict(
            cfg: RlogConfig,
            recs: &[LogRecord],
            nbatches: usize,
        ) -> (Vec<u8>, WriteStats) {
            let mut w = RlogWriter::new(cfg, identity()).with_indexed_fields(indexed());
            for chunk in split(recs, nbatches) {
                if chunk.is_empty() {
                    continue;
                }
                w.push_columnar(ColumnarLogBatch::from_records(chunk).with_dictionaries())
                    .expect("columnar push");
            }
            w.finish_with_stats().expect("columnar finish")
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// Byte-for-byte and field-for-field equality of the two paths over
            /// a corpus reaching nulls in every optional column, `List`/`Map`
            /// values, a key with two types across records, a duplicate key in
            /// one record, all-null attribute columns, dynamic-column budget
            /// overflow (`max_dyn` driven low), a resource-only indexed field,
            /// and more than one batch merged into one object.
            #[test]
            fn columnar_build_matches_row_build_byte_for_byte(
                records in proptest::collection::vec(arb_record(), 1..25),
                max_dyn in 1usize..8,
                nbatches in 1usize..4,
            ) {
                let cfg = RlogConfig {
                    max_dynamic_columns: max_dyn,
                    block_target_records: 5,
                    block_max_bytes: 8192,
                    ..RlogConfig::default()
                };
                let (rb, rs) = row_object(cfg, &records);
                let (cb, cs) = columnar_object(cfg, &records, nbatches);
                prop_stats_match(&rs, &cs)?;
                prop_assert!(rb == cb, "object bytes differ: row {} vs col {}", rb.len(), cb.len());
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// The #603 anchor: pushing the same records through the row path and
            /// through the columnar path with dictionary-shaped string columns
            /// yields byte-identical objects and field-identical `WriteStats`.
            ///
            /// Each record gets three controlled string columns so the encoder's
            /// dict-versus-plain threshold (`dict_is_worth_it`) is straddled
            /// within a block: `same` is one identical value across every row
            /// (distinct = 1, dictionary wins), `uniq` is a distinct value per
            /// row (dictionary loses, plain wins), and `lc` draws from a 1-2
            /// value pool (dictionary wins). `bin` is a low-cardinality `Bytes`
            /// column (dictionary-encoded but never bloomed). The `arb_record`
            /// attributes still bring `List`/`Map`-derived `Bytes` columns,
            /// duplicate keys, per-type splitting, and overflow.
            #[test]
            fn dictionary_columns_match_row_build_byte_for_byte(
                mut records in proptest::collection::vec(arb_record(), 1..25),
                max_dyn in 6usize..16,
                nbatches in 1usize..4,
                lc_pool in proptest::collection::vec("[a-z]{1,3}", 1..3),
            ) {
                for (i, r) in records.iter_mut().enumerate() {
                    r.attrs.push(("same".into(), AttrValue::Str("K".into())));
                    r.attrs.push(("uniq".into(), AttrValue::Str(format!("u{i}"))));
                    r.attrs
                        .push(("lc".into(), AttrValue::Str(lc_pool[i % lc_pool.len()].clone())));
                    r.attrs
                        .push(("bin".into(), AttrValue::Bytes(vec![(i % 2) as u8])));
                }
                let cfg = RlogConfig {
                    max_dynamic_columns: max_dyn,
                    block_target_records: 5,
                    block_max_bytes: 8192,
                    ..RlogConfig::default()
                };
                let (rb, rs) = row_object(cfg, &records);
                let (cb, cs) = columnar_object_dict(cfg, &records, nbatches);
                prop_stats_match(&rs, &cs)?;
                prop_assert!(rb == cb, "object bytes differ: row {} vs col {}", rb.len(), cb.len());
            }
        }

        /// Attribute values weighted toward the cases the typed cells must
        /// carry exactly: NaN payloads, `-0.0`, empty strings and bytes, and
        /// `List`/`Map` values (floats nested inside them too).
        fn arb_typed_value() -> impl Strategy<Value = AttrValue> {
            let float = prop_oneof![
                Just(f64::NAN),
                Just(-f64::NAN),
                Just(f64::from_bits(0x7ff8_0000_0000_0001)),
                Just(-0.0),
                Just(0.0),
                Just(f64::INFINITY),
                any::<f64>(),
            ];
            let leaf = prop_oneof![
                any::<i64>().prop_map(AttrValue::I64),
                float.prop_map(AttrValue::F64),
                any::<bool>().prop_map(AttrValue::Bool),
                "[a-z]{0,3}".prop_map(AttrValue::Str),
                proptest::collection::vec(any::<u8>(), 0..3).prop_map(AttrValue::Bytes),
            ];
            leaf.prop_recursive(2, 6, 3, |inner| {
                prop_oneof![
                    proptest::collection::vec(inner.clone(), 0..3).prop_map(AttrValue::List),
                    proptest::collection::vec(("[a-c]{1,2}", inner), 0..3).prop_map(AttrValue::Map),
                ]
            })
        }

        fn arb_typed_record() -> impl Strategy<Value = LogRecord> {
            (
                arb_record(),
                proptest::collection::vec((arb_name(), arb_typed_value()), 0..6),
            )
                .prop_map(|(mut r, attrs)| {
                    r.attrs = attrs;
                    r
                })
        }

        /// One attribute of every value kind under one name, so every
        /// [`FieldType`] column exists; the `F64(NaN)` after `F64(-0.0)` and
        /// the `List` and `Map` after `Bytes` are duplicate losers of their
        /// `(name, type)` and become residuals.
        fn every_kind() -> Vec<(String, AttrValue)> {
            let map = AttrValue::Map(vec![
                ("z".into(), AttrValue::F64(-0.0)),
                ("a".into(), AttrValue::Str(String::new())),
            ]);
            [
                AttrValue::Str(String::new()),
                AttrValue::I64(-1),
                AttrValue::F64(-0.0),
                AttrValue::F64(f64::NAN),
                AttrValue::Bool(false),
                AttrValue::Bytes(Vec::new()),
                AttrValue::List(vec![AttrValue::F64(f64::NAN), map.clone()]),
                map,
            ]
            .into_iter()
            .map(|v| ("all".to_string(), v))
            .collect()
        }

        /// `columns` rebuilt one cell at a time with [`DynCells::push_from`].
        fn cell_by_cell(columns: &[DynColumn]) -> Vec<DynColumn> {
            columns
                .iter()
                .map(|c| {
                    let mut cells = DynCells::new(c.field_type);
                    for slot in 0..c.cells.len() {
                        cells.push_from(&c.cells, slot).expect("same type");
                    }
                    DynColumn { cells, ..c.clone() }
                })
                .collect()
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// The #2625 acceptance anchor: objects built from typed columnar
            /// batches are byte-identical to the row builder's, and their
            /// `WriteStats` field-identical, over every `FieldType`, absent
            /// cells, `List`/`Map` values in `Bytes` columns (in budget and
            /// overflowed, so both their stored canonical bytes and their
            /// original value are read), empty strings, NaN payloads and
            /// `-0.0`, duplicate-loser residuals, plain and dictionary-shaped
            /// batches, and several batches pushed into one object.
            #[test]
            fn typed_batch_objects_match_row_builder(
                mut records in proptest::collection::vec(arb_typed_record(), 2..25),
                max_dyn in 1usize..12,
                nbatches in 1usize..4,
                dict in any::<bool>(),
                kinds_at in any::<prop::sample::Index>(),
            ) {
                let at = kinds_at.index(records.len());
                records[at].attrs.extend(every_kind());
                for chunk in split(&records, nbatches) {
                    let batch = ColumnarLogBatch::from_records(chunk);
                    prop_assert!(batch.validate().is_ok(), "{:?}", batch.validate());
                    let copy = cell_by_cell(&batch.dyn_columns);
                    prop_assert!(copy == batch.dyn_columns, "push_from must carry every cell by bits");
                }
                let mut positive = records.clone();
                for (_, v) in positive[at].attrs.iter_mut().filter(|(n, _)| n == "all") {
                    if matches!(v, AttrValue::F64(f) if f.to_bits() == (-0.0f64).to_bits()) {
                        *v = AttrValue::F64(0.0);
                        break;
                    }
                }
                prop_assert!(
                    ColumnarLogBatch::from_records(&positive).dyn_columns
                        != ColumnarLogBatch::from_records(&records).dyn_columns,
                    "a -0.0 cell and a 0.0 cell are different cells"
                );
                let cfg = RlogConfig {
                    max_dynamic_columns: max_dyn,
                    block_target_records: 5,
                    block_max_bytes: 8192,
                    ..RlogConfig::default()
                };
                let (rb, rs) = row_object(cfg, &records);
                let (cb, cs) = if dict {
                    columnar_object_dict(cfg, &records, nbatches)
                } else {
                    columnar_object(cfg, &records, nbatches)
                };
                prop_stats_match(&rs, &cs)?;
                prop_assert!(rb == cb, "object bytes differ: row {} vs typed {}", rb.len(), cb.len());
            }
        }

        /// `InconsistentStreamAttrs` fires on the columnar path for the same
        /// input that triggers it on the row path. A `ColumnarLogBatch` keys its
        /// `stream_attrs` by stream id, so one batch cannot carry two blobs for
        /// one id; the conflict is expressed across two batches, and the
        /// writer's cross-batch STREAM_DIR merge rejects it exactly as the row
        /// path's cross-record merge does.
        #[test]
        fn inconsistent_stream_attrs_fires_on_columnar_path() {
            let mut r1 = base_record(1, 0);
            let mut r2 = base_record(1, 1);
            r1.stream_attrs = attrs_blob(1);
            r2.stream_attrs = attrs_blob(2); // same id(1), different blob

            let cfg = RlogConfig::default();
            let mut w = RlogWriter::new(cfg, identity());
            w.push(r1.clone()).expect("row push r1");
            w.push(r2.clone()).expect("row push r2");
            assert!(matches!(
                w.finish(),
                Err(LogSegError::InconsistentStreamAttrs(_))
            ));

            let mut w2 = RlogWriter::new(cfg, identity());
            w2.push_columnar(ColumnarLogBatch::from_records(std::slice::from_ref(&r1)))
                .expect("columnar push r1");
            w2.push_columnar(ColumnarLogBatch::from_records(std::slice::from_ref(&r2)))
                .expect("columnar push r2");
            assert!(matches!(
                w2.finish(),
                Err(LogSegError::InconsistentStreamAttrs(_))
            ));
        }

        /// Both paths cut the same blocks: identical block count and identical
        /// per-block record counts, asserted exactly (never `> 0`).
        #[test]
        fn columnar_cuts_identical_blocks() {
            let cfg = RlogConfig {
                block_target_records: 4,
                block_max_bytes: 8192,
                ..RlogConfig::default()
            };
            let mut records = Vec::new();
            for i in 0..20i64 {
                let mut r = base_record((i % 2) as u8, i);
                r.attrs = vec![("a".into(), AttrValue::I64(i))];
                records.push(r);
            }
            let (rb, _) = row_object(cfg, &records);
            let (cb, _) = columnar_object(cfg, &records, 3);
            assert_eq!(rb, cb, "object bytes must match");

            let row_l0 = read_skip_index(&rb).l0;
            let col_l0 = read_skip_index(&cb).l0;
            let row_counts: Vec<u32> = row_l0.iter().map(|e| e.record_count).collect();
            let col_counts: Vec<u32> = col_l0.iter().map(|e| e.record_count).collect();
            assert!(row_counts.len() > 1, "expected multiple blocks");
            assert_eq!(row_counts, col_counts);
        }

        /// A distinct stream id per `n` (beyond the outer module's `id(u8)`,
        /// which tops out at 256 streams), with the ordering of `n` matching
        /// `LogStreamId`'s own `Ord`, so a stream's sorted position is `n`.
        fn wide_id(n: u32) -> LogStreamId {
            let mut a = [0u8; 16];
            a[0..4].copy_from_slice(&n.to_be_bytes());
            LogStreamId(a)
        }

        fn wide_record(n: u32, ts_ns: i64) -> LogRecord {
            let blob = stream_attrs_bytes(
                &[("service.name".into(), AttrValue::Str(format!("svc{n}")))],
                "scope",
                "1.0",
                &[("lib".into(), AttrValue::I64(i64::from(n)))],
            );
            LogRecord {
                stream_id: wide_id(n),
                stream_attrs: blob,
                ts_ns,
                observed_ts_ns: ts_ns,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: "hello world".into(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            }
        }

        /// The issue #2440 acceptance test. Resolving a record's stream ref by
        /// binary search over `sorted_ids` instead of the deleted `ref_of` hash
        /// map must still resolve every record to its true stream, on both the
        /// row and columnar paths.
        ///
        /// 300 distinct streams, pushed in the reverse of id order, so push
        /// order and sorted order genuinely disagree (a fixture with one
        /// stream, or streams pushed in id order, cannot tell a push-order
        /// resolution from a sorted one). Split into two columnar batches along
        /// the push-order midpoint, which (because push order is the reverse
        /// of id order) gives the two batches disjoint, non-overlapping stream
        /// sets: the first batch holds the higher ids (150..300), whose
        /// within-batch local ref differs from their global sorted-`sorted_ids`
        /// ref; the second batch holds the lower ids (0..150), which are also
        /// the globally lowest-ranked ids, so their local ref happens to equal
        /// their global ref. A remap that used a batch's local ref as its
        /// global one would therefore misresolve the first batch's rows to the
        /// wrong (lower) stream while the second batch's rows would still
        /// resolve correctly by coincidence -- which is what this split is
        /// built to catch.
        #[test]
        fn stream_refs_equal_sorted_position_across_many_streams() {
            const STREAM_COUNT: u32 = 300;
            let records: Vec<LogRecord> = (0..STREAM_COUNT)
                .rev()
                .enumerate()
                .flat_map(|(i, n)| {
                    let base = i as i64 * 2;
                    (0..2i64).map(move |k| wide_record(n, base + k))
                })
                .collect();
            let expected: std::collections::HashMap<i64, LogStreamId> =
                records.iter().map(|r| (r.ts_ns, r.stream_id)).collect();

            let cfg = RlogConfig::default();
            let (rb, _) = row_object(cfg, &records);
            let (cb, _) = columnar_object(cfg, &records, 2);
            assert_eq!(rb, cb, "row and columnar builds must stay byte-identical");

            for (label, obj) in [("row", &rb), ("columnar", &cb)] {
                let reader = crate::reader::RlogReader::new(obj, &cfg).expect("open reader");
                let (rows, _) = reader
                    .scan(&crate::record::Predicate::And(Vec::new()))
                    .expect("scan");
                assert_eq!(rows.len(), records.len(), "{label}: row count");
                for row in &rows {
                    assert_eq!(
                        expected.get(&row.ts_ns),
                        Some(&row.stream_id),
                        "{label}: row at ts_ns={} decoded to the wrong stream id",
                        row.ts_ns
                    );
                }
            }
        }
    }

    /// The issue #1135 anchor: the one-pass slot-keyed stamp
    /// ([`StampScratch::finish`]) against a reference copy of the name-keyed
    /// path it replaced, over random records and over the 104-declared-column
    /// shape the issue profiled.
    ///
    /// The reference below is the pre-#1135 code from `writer.rs` at 7c0c337,
    /// verbatim. It is a frozen copy, not code to maintain: tidying it, or
    /// letting it drift toward the new implementation, is what would make this
    /// test stop meaning anything. (`benches/common/stamp_shape.rs` holds the
    /// same copy for the benchmark and the allocation pin, which compile
    /// against the crate from outside and cannot reach this module.)
    mod stamp_differential {
        use super::*;
        use proptest::prelude::*;
        use stamp_probe::{ProbeRecord, StampProbe};

        type TrackedValues = Vec<(String, (u8, ColumnValue))>;
        /// A stamp's two projections: POSTINGS terms and NumStat winners.
        type StampOutputs = (Vec<(u32, ColumnValue)>, Vec<(u32, ColumnValue)>);

        // ---- reference copy of the pre-#1135 path (frozen) ----------------
        // Its NumStat reads the reader's merged view, whose stream layer drops
        // top-level `Map`/`List` entries; its POSTINGS terms read every entry.

        fn record_level_winners_slot(
            cols: &[(u32, u8, ColumnValue)],
            overflow: &[(u32, AttrValue)],
            names: &[&str],
        ) -> BTreeMap<String, (u8, ColumnValue)> {
            let mut slots: BTreeSet<u32> = BTreeSet::new();
            for (slot, _, _) in cols {
                slots.insert(*slot);
            }
            for (slot, _) in overflow {
                slots.insert(*slot);
            }

            let mut out: BTreeMap<String, (u8, ColumnValue)> = BTreeMap::new();
            for slot in slots {
                let mut combined: Vec<(u8, ColumnValue)> = Vec::new();
                let mut cs: Vec<(u8, ColumnValue)> = cols
                    .iter()
                    .filter(|(s, _, _)| *s == slot)
                    .map(|(_, ty, cv)| (*ty, cv.clone()))
                    .collect();
                cs.sort_by_key(|(ty, _)| *ty);
                combined.extend(cs);
                let mut keyed: Vec<(Vec<u8>, (u8, ColumnValue))> = overflow
                    .iter()
                    .filter(|(s, _)| *s == slot)
                    .map(|(_, v)| {
                        let (ty, cv) = resolve_value(v);
                        (canonical_value_bytes(v), (ty.to_u8(), cv))
                    })
                    .collect();
                keyed.sort_by(|a, b| a.0.cmp(&b.0));
                combined.extend(keyed.into_iter().map(|(_, entry)| entry));
                if let Some(winner) = combined.pop() {
                    out.insert(names[slot as usize].to_string(), winner);
                }
            }
            out
        }

        fn resolved_tracked_values(
            stream_seed: &[(String, (u8, ColumnValue))],
            winners: &BTreeMap<String, (u8, ColumnValue)>,
        ) -> TrackedValues {
            let mut merged: TrackedValues = stream_seed.to_vec();
            for (name, winner) in winners {
                if let Some(slot) = merged.iter_mut().find(|(mk, _)| mk == name) {
                    slot.1 = winner.clone();
                } else {
                    merged.push((name.clone(), winner.clone()));
                }
            }
            merged
        }

        fn stat_winner_columns(
            resolved: &[(String, (u8, ColumnValue))],
            numstat_names: &HashSet<&str>,
            column_of: &ColumnIndex,
        ) -> Vec<(u32, ColumnValue)> {
            let mut out: Vec<(u32, ColumnValue)> = Vec::new();
            let mut seen: BTreeSet<&str> = BTreeSet::new();
            for (name, (ty_byte, cv)) in resolved {
                if !numstat_names.contains(name.as_str()) || !seen.insert(name.as_str()) {
                    continue;
                }
                if !matches!(
                    FieldType::from_u8(*ty_byte),
                    Some(FieldType::I64 | FieldType::F64 | FieldType::Bool)
                ) {
                    continue;
                }
                if let Some(cid) = column_lookup(column_of, name, *ty_byte) {
                    out.push((cid, cv.clone()));
                }
            }
            out
        }

        fn indexed_term_columns(
            resolved: &[(String, (u8, ColumnValue))],
            indexed_names: &HashSet<&str>,
            column_of: &ColumnIndex,
        ) -> Vec<(u32, ColumnValue)> {
            let mut out = Vec::with_capacity(resolved.len());
            for (name, (ty_byte, cv)) in resolved {
                if !indexed_names.contains(name.as_str()) {
                    continue;
                }
                if let Some(cid) = column_lookup(column_of, name, *ty_byte) {
                    out.push((cid, cv.clone()));
                }
            }
            out
        }

        // ---- driving both paths over the same inputs ----------------------

        /// One object's stamp inputs.
        struct Setup {
            columns: Vec<(String, FieldType, u32)>,
            indexed_fields: Vec<String>,
            stream_attrs: Vec<(String, AttrValue)>,
            records: Vec<Vec<(String, AttrValue)>>,
        }

        /// The per-object state the old path built once per object.
        struct Reference<'a> {
            names: Vec<&'a str>,
            seed: TrackedValues,
            /// `seed` less its top-level `Map`/`List` entries: the stream
            /// layer of the reader's merged view, which the NumStat reads.
            view_seed: TrackedValues,
            indexed_names: HashSet<&'a str>,
            numstat_names: HashSet<&'a str>,
            column_of: ColumnIndex,
        }

        impl<'a> Reference<'a> {
            fn new(setup: &'a Setup) -> Self {
                let mut column_of: ColumnIndex = HashMap::new();
                for (name, ty, cid) in &setup.columns {
                    column_of
                        .entry(ty.to_u8())
                        .or_default()
                        .insert(name.clone(), *cid);
                }
                let indexed_names: HashSet<&str> =
                    setup.indexed_fields.iter().map(String::as_str).collect();
                let numstat_names: HashSet<&str> = setup
                    .columns
                    .iter()
                    .filter(|(_, ty, _)| {
                        matches!(ty, FieldType::I64 | FieldType::F64 | FieldType::Bool)
                    })
                    .map(|(name, _, _)| name.as_str())
                    .collect();
                let mut names: Vec<&str> = indexed_names
                    .iter()
                    .copied()
                    .chain(numstat_names.iter().copied())
                    .collect();
                names.sort_unstable();
                names.dedup();

                let mut seed: TrackedValues = Vec::new();
                let mut view_seed: TrackedValues = Vec::new();
                for (k, v) in &setup.stream_attrs {
                    if indexed_names.contains(k.as_str()) || numstat_names.contains(k.as_str()) {
                        let (ty, cv) = resolve_value(v);
                        seed.push((k.clone(), (ty.to_u8(), cv.clone())));
                        if !matches!(v, AttrValue::Map(_) | AttrValue::List(_)) {
                            view_seed.push((k.clone(), (ty.to_u8(), cv)));
                        }
                    }
                }
                Reference {
                    names,
                    seed,
                    view_seed,
                    indexed_names,
                    numstat_names,
                    column_of,
                }
            }

            fn stamp(&self, rec: &ProbeRecord) -> StampOutputs {
                let winners =
                    record_level_winners_slot(rec.columnar(), rec.overflow(), &self.names);
                let resolved = resolved_tracked_values(&self.seed, &winners);
                let view = resolved_tracked_values(&self.view_seed, &winners);
                (
                    indexed_term_columns(&resolved, &self.indexed_names, &self.column_of),
                    stat_winner_columns(&view, &self.numstat_names, &self.column_of),
                )
            }
        }

        /// Every record's `(old, new)` stamp outputs.
        fn old_and_new(setup: &Setup) -> Vec<(StampOutputs, StampOutputs)> {
            let reference = Reference::new(setup);
            let mut probe = StampProbe::new(
                &setup.columns,
                &setup.indexed_fields,
                &setup.stream_attrs,
                &setup.records,
            );
            let mut out = Vec::with_capacity(probe.len());
            for i in 0..probe.len() {
                let old = reference.stamp(probe.record(i).expect("record in range"));
                probe.stamp(i);
                let (indexed, stat) = probe.outputs();
                out.push((old, (indexed.to_vec(), stat.to_vec())));
            }
            out
        }

        /// The per-column min and max the block's NumStat accumulator folds a
        /// column's winners into, over every record at once. Equal winners
        /// imply equal stamps, but the issue asks for the stamps themselves, so
        /// they are folded here rather than left implied.
        fn numstat_min_max(
            per_record: impl Iterator<Item = Vec<(u32, ColumnValue)>>,
        ) -> BTreeMap<u32, (ColumnValue, ColumnValue)> {
            let mut out: BTreeMap<u32, (ColumnValue, ColumnValue)> = BTreeMap::new();
            for stat in per_record {
                for (cid, v) in stat {
                    match out.entry(cid) {
                        Entry::Vacant(e) => {
                            e.insert((v.clone(), v));
                        }
                        Entry::Occupied(mut e) => {
                            let (lo, hi) = e.get_mut();
                            if numeric_lt(&v, lo) {
                                *lo = v.clone();
                            }
                            if numeric_lt(hi, &v) {
                                *hi = v;
                            }
                        }
                    }
                }
            }
            out
        }

        /// Numeric ordering of two NumStat-eligible values of the same column,
        /// so the fold above is total (`f64::total_cmp` orders NaN too).
        fn numeric_lt(a: &ColumnValue, b: &ColumnValue) -> bool {
            match (a, b) {
                (ColumnValue::I64(x), ColumnValue::I64(y)) => x < y,
                (ColumnValue::F64(x), ColumnValue::F64(y)) => {
                    f64::from_bits(*x).total_cmp(&f64::from_bits(*y)).is_lt()
                }
                (ColumnValue::Bool(x), ColumnValue::Bool(y)) => !x & y,
                _ => false,
            }
        }

        // ---- the 104-declared-column shape --------------------------------

        const DECLARED_COLUMNS: usize = 104;
        /// The names a record carries twice: once columnar, once in
        /// `attrs_raw`, so the overflow tier decides the winner.
        const DUPLICATED: [usize; 3] = [7, 23, 61];

        fn column_name(i: usize) -> String {
            format!("col_{i:03}")
        }

        fn column_type(i: usize) -> FieldType {
            match i % 8 {
                5 => FieldType::F64,
                6 => FieldType::Bool,
                _ => FieldType::I64,
            }
        }

        fn declared_value(r: usize, i: usize) -> AttrValue {
            match column_type(i) {
                FieldType::F64 => AttrValue::F64(r as f64 + i as f64 / 128.0),
                FieldType::Bool => AttrValue::Bool((r + i).is_multiple_of(2)),
                _ => AttrValue::I64((r * DECLARED_COLUMNS + i) as i64),
            }
        }

        /// The ClickBench-like shape the issue profiled: about a hundred
        /// declared columns per record, almost all numeric, a quarter of them
        /// also indexed, three names duplicated on the record, one occurrence
        /// whose type has no column, and a stream layer carrying two names of
        /// its own plus a duplicate entry.
        fn wide_setup(n_records: usize) -> Setup {
            let mut columns: Vec<(String, FieldType, u32)> = (0..DECLARED_COLUMNS)
                .map(|i| (column_name(i), column_type(i), i as u32))
                .collect();
            columns.push((
                "stream_only_0".to_string(),
                FieldType::I64,
                DECLARED_COLUMNS as u32,
            ));
            columns.push((
                "stream_only_1".to_string(),
                FieldType::I64,
                DECLARED_COLUMNS as u32 + 1,
            ));

            let stream_attrs = vec![
                ("service.name".to_string(), AttrValue::Str("bench".into())),
                ("stream_only_0".to_string(), AttrValue::I64(-1)),
                ("stream_only_1".to_string(), AttrValue::I64(-2)),
                (column_name(0), AttrValue::I64(-3)),
                ("stream_only_0".to_string(), AttrValue::I64(-4)),
            ];

            let records = (0..n_records)
                .map(|r| {
                    let mut attrs = Vec::with_capacity(DECLARED_COLUMNS + 4);
                    for i in 0..DECLARED_COLUMNS {
                        attrs.push((column_name(i), declared_value(r, i)));
                    }
                    for i in DUPLICATED {
                        attrs.push((column_name(i), declared_value(r + 1, i)));
                    }
                    attrs.push((column_name(42), AttrValue::F64(r as f64 + 0.5)));
                    attrs
                })
                .collect();

            Setup {
                columns,
                indexed_fields: (0..DECLARED_COLUMNS).step_by(4).map(column_name).collect(),
                stream_attrs,
                records,
            }
        }

        /// Exact expected winners on the 104-column shape, stated here rather
        /// than read off either implementation.
        #[test]
        fn wide_shape_pins_exact_winners() {
            let setup = wide_setup(1);
            let mut probe = StampProbe::new(
                &setup.columns,
                &setup.indexed_fields,
                &setup.stream_attrs,
                &setup.records,
            );
            assert_eq!(probe.tracked_names().len(), DECLARED_COLUMNS + 2);
            probe.stamp(0);
            let (indexed, stat) = probe.outputs();

            // The record's winner for a name it carries once is that
            // occurrence; for a duplicated name it is the `attrs_raw`
            // occurrence, which outranks every columnar one.
            let want = |i: usize| {
                let r = usize::from(DUPLICATED.contains(&i));
                resolve_value(&declared_value(r, i)).1
            };

            // Stream seed order first (`stream_only_0`, `stream_only_1`,
            // `col_000`), then the record-only winners ascending by slot, which
            // is ascending by name. `col_042`'s winner is its `attrs_raw` F64
            // occurrence, and the name has no F64 column, so it contributes no
            // NumStat entry at all. The duplicate `stream_only_0` seed entry
            // contributes none either: NumStat takes the first entry per name.
            let mut want_stat: Vec<(u32, ColumnValue)> = vec![
                (DECLARED_COLUMNS as u32, ColumnValue::I64(-1)),
                (DECLARED_COLUMNS as u32 + 1, ColumnValue::I64(-2)),
                (0, want(0)),
            ];
            want_stat.extend(
                (1..DECLARED_COLUMNS)
                    .filter(|i| *i != 42)
                    .map(|i| (i as u32, want(i))),
            );
            assert_eq!(stat, want_stat.as_slice());
            assert_eq!(stat.len(), DECLARED_COLUMNS + 1);

            // Every fourth column is indexed; `col_000` is stamped from its
            // seed position, the rest in slot order.
            let want_indexed: Vec<(u32, ColumnValue)> = (0..DECLARED_COLUMNS)
                .step_by(4)
                .map(|i| (i as u32, want(i)))
                .collect();
            assert_eq!(indexed, want_indexed.as_slice());
            assert_eq!(indexed.len(), 26);

            // The seed value for `col_000` (-3) lost to the record, and the
            // duplicated names took their `attrs_raw` value.
            assert_eq!(stat[2], (0, ColumnValue::I64(0)));
            assert_eq!(stat[9], (7, ColumnValue::I64(DECLARED_COLUMNS as i64 + 7)));

            // And the old path agrees, on the shape and on both projections.
            let reference = Reference::new(&setup);
            let (old_indexed, old_stat) = reference.stamp(probe.record(0).expect("record 0"));
            assert_eq!(old_indexed, want_indexed);
            assert_eq!(old_stat, want_stat);
        }

        #[test]
        fn wide_shape_matches_reference_over_many_records() {
            let setup = wide_setup(64);
            let pairs = old_and_new(&setup);
            assert_eq!(pairs.len(), 64);
            for (i, (old, new)) in pairs.iter().enumerate() {
                assert_eq!(old.0, new.0, "postings terms, record {i}");
                assert_eq!(old.1, new.1, "numstat winners, record {i}");
            }
            let old_stats = numstat_min_max(pairs.iter().map(|(old, _)| old.1.clone()));
            let new_stats = numstat_min_max(pairs.iter().map(|(_, new)| new.1.clone()));
            assert_eq!(old_stats, new_stats);
            assert_eq!(old_stats.len(), DECLARED_COLUMNS + 1);
        }

        // ---- the differential property ------------------------------------

        fn arb_value() -> impl Strategy<Value = AttrValue> {
            let leaf = prop_oneof![
                any::<i64>().prop_map(AttrValue::I64),
                any::<f64>().prop_map(AttrValue::F64),
                any::<bool>().prop_map(AttrValue::Bool),
                "[a-z]{0,3}".prop_map(AttrValue::Str),
                proptest::collection::vec(any::<u8>(), 0..3).prop_map(AttrValue::Bytes),
            ];
            leaf.prop_recursive(2, 4, 2, |inner| {
                prop_oneof![
                    proptest::collection::vec(inner.clone(), 0..2).prop_map(AttrValue::List),
                    proptest::collection::vec(("[a-z]{1,2}", inner), 0..2).prop_map(AttrValue::Map),
                ]
            })
        }

        /// A name index, drawn either from the whole pool (so wide records
        /// reach many slots) or from its first few entries (so one record
        /// carries the same name several times).
        fn arb_name_idx() -> impl Strategy<Value = usize> {
            prop_oneof![0usize..128, 0usize..5]
        }

        fn arb_attrs(max: usize) -> impl Strategy<Value = Vec<(usize, AttrValue)>> {
            proptest::collection::vec((arb_name_idx(), arb_value()), 0..max)
        }

        fn name_of(idx: usize, pool: usize) -> String {
            format!("n{:03}", idx % pool)
        }

        /// Assigns dynamic columns the way the writer does: one column per
        /// distinct `(name, type)` in `(name, type)`-ascending order, until the
        /// budget runs out. Everything past the budget has no column, so its
        /// occurrences fold into `attrs_raw`.
        fn assign_columns(
            stream_attrs: &[(String, AttrValue)],
            records: &[Vec<(String, AttrValue)>],
            max_dyn: usize,
        ) -> Vec<(String, FieldType, u32)> {
            let mut distinct: BTreeSet<(String, u8)> = BTreeSet::new();
            for (k, v) in stream_attrs.iter().chain(records.iter().flatten()) {
                distinct.insert((k.clone(), resolve_value(v).0.to_u8()));
            }
            distinct
                .into_iter()
                .take(max_dyn)
                .enumerate()
                .filter_map(|(cid, (name, ty_byte))| {
                    FieldType::from_u8(ty_byte).map(|ty| (name, ty, cid as u32))
                })
                .collect()
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// The one-pass slot-keyed stamp and the name-keyed path it
            /// replaced produce the same POSTINGS terms, the same NumStat
            /// winners, and the same folded min/max, over records reaching up
            /// to 128 tracked slots, names duplicated within a record, values
            /// of every kind (including `List`/`Map`, which canonicalize into
            /// `Bytes`), occurrences with no column at all, and a stream layer
            /// that seeds names the records do not carry, carries a name they
            /// do, and repeats one of its own.
            #[test]
            fn slot_keyed_stamp_matches_name_keyed_reference(
                pool in 1usize..=128,
                max_dyn in 1usize..200,
                stream in arb_attrs(6),
                indexed_idx in proptest::collection::vec(arb_name_idx(), 0..8),
                raw_records in proptest::collection::vec(arb_attrs(12), 1..8),
            ) {
                let stream_attrs: Vec<(String, AttrValue)> = stream
                    .into_iter()
                    .map(|(idx, v)| (name_of(idx, pool), v))
                    .collect();
                let records: Vec<Vec<(String, AttrValue)>> = raw_records
                    .into_iter()
                    .map(|attrs| attrs.into_iter().map(|(idx, v)| (name_of(idx, pool), v)).collect())
                    .collect();
                let columns = assign_columns(&stream_attrs, &records, max_dyn);
                let mut indexed_fields: Vec<String> = indexed_idx
                    .into_iter()
                    .map(|idx| name_of(idx, pool))
                    .collect();
                indexed_fields.sort();
                indexed_fields.dedup();

                let setup = Setup { columns, indexed_fields, stream_attrs, records };
                let pairs = old_and_new(&setup);
                for (i, (old, new)) in pairs.iter().enumerate() {
                    prop_assert_eq!(&old.0, &new.0, "postings terms, record {}", i);
                    prop_assert_eq!(&old.1, &new.1, "numstat winners, record {}", i);
                }
                prop_assert_eq!(
                    numstat_min_max(pairs.iter().map(|(old, _)| old.1.clone())),
                    numstat_min_max(pairs.iter().map(|(_, new)| new.1.clone()))
                );
            }
        }
    }

    // ---- caller-chosen write version (ADR-4233 decisions 2 and 9, #4242) ----

    fn window_records(n: i64) -> Vec<LogRecord> {
        (0..n)
            .map(|i| {
                let mut r = base_record((i % 3) as u8, 1_000 + i);
                r.attrs.push(("k".into(), AttrValue::I64(i)));
                r.attrs
                    .push(("s".into(), AttrValue::Str(format!("v{}", i % 7))));
                r
            })
            .collect()
    }

    /// `records` written at `version` through each emitting path: row-major
    /// `finish`, row-major `finish_compacted`, and columnar `finish`.
    fn write_every_path(records: &[LogRecord], version: WriteVersion) -> [Vec<u8>; 3] {
        let row = || {
            let mut w =
                RlogWriter::new(RlogConfig::default(), identity()).with_write_version(version);
            for r in records {
                w.push(r.clone()).expect("push");
            }
            w
        };
        let mut columnar =
            RlogWriter::new(RlogConfig::default(), identity()).with_write_version(version);
        columnar
            .push_columnar(ColumnarLogBatch::from_records(records))
            .expect("push columnar");
        [
            row().finish().expect("finish"),
            row()
                .finish_compacted(1, vec![0xAB; 4], 2)
                .expect("finish compacted"),
            columnar.finish().expect("columnar finish"),
        ]
    }

    fn trailer_version(obj: &[u8]) -> u16 {
        let n = obj.len();
        u16::from_le_bytes([obj[n - 8], obj[n - 7]])
    }

    /// `obj` with its trailer version replaced by `version` and the footer crc
    /// recomputed over it, so the result fails only the version gate.
    fn restamped(obj: &[u8], version: u16) -> Vec<u8> {
        let n = obj.len();
        let mut out = obj.to_vec();
        let footer_len = u32::from_le_bytes([obj[n - 16], obj[n - 15], obj[n - 14], obj[n - 13]]);
        let footer = &obj[n - 16 - footer_len as usize..n - 16];
        let crc = crate::footer::footer_crc(
            footer,
            footer_len,
            version,
            crate::footer::SIGNAL_LOGS,
            crate::footer::RESERVED,
        );
        out[n - 12..n - 8].copy_from_slice(&crc.to_le_bytes());
        out[n - 8..n - 6].copy_from_slice(&version.to_le_bytes());
        out
    }

    /// Both builds: `WriteVersion` holds only window versions, the writer
    /// emits [`WriteVersion::CURRENT`] (version 5) unless told otherwise, and
    /// `with_write_version(CURRENT)` is the default writer byte for byte.
    #[test]
    fn write_version_refuses_versions_outside_the_window() {
        use crate::footer::{SUPPORTED_VERSIONS, VERSION};
        for outside in [
            0,
            VERSION - 2,
            VERSION - 1,
            SUPPORTED_VERSIONS.newest() + 1,
            u16::MAX,
        ] {
            match WriteVersion::new(outside) {
                Err(LogSegError::UnsupportedVersion(v)) => assert_eq!(v, outside),
                other => panic!("WriteVersion::new({outside}) = {other:?}"),
            }
        }
        assert_eq!(
            WriteVersion::new(VERSION).expect("v5 in window"),
            WriteVersion::CURRENT
        );
        assert_eq!(WriteVersion::CURRENT.number(), VERSION);

        let records = window_records(40);
        let mut default = RlogWriter::new(RlogConfig::default(), identity());
        for r in &records {
            default.push(r.clone()).expect("push");
        }
        let default = default.finish().expect("finish");
        assert_eq!(trailer_version(&default), VERSION);
        assert_eq!(
            default,
            write_every_path(&records, WriteVersion::CURRENT)[0]
        );
    }

    fn all_records(obj: &[u8]) -> Vec<LogRecord> {
        RlogReader::new(obj, &RlogConfig::default())
            .expect("reader")
            .scan(&Predicate::And(vec![]))
            .expect("scan")
            .0
    }

    /// Versions 5 and 6 hold the same records in the same blocks: with no body
    /// path, a version 6 object differs only in its FIELD_DIR (the origin
    /// bytes), what follows from that section's length, and its trailer. A
    /// build with no drill version refuses to write or read 7.
    #[test]
    fn versions_5_and_6_differ_only_in_field_dir_and_trailer() {
        use crate::footer::{VERSION, VERSION_6};
        let records = window_records(300);
        let v6 = WriteVersion::new(VERSION_6).expect("v6 in window");
        let olds = write_every_path(&records, WriteVersion::CURRENT);
        let news = write_every_path(&records, v6);
        for (old, new) in olds.iter().zip(&news) {
            assert_eq!(trailer_version(old), VERSION);
            assert_eq!(trailer_version(new), VERSION_6);
            let (f5, f6) = (open(old).expect("v5"), open(new).expect("v6"));
            assert!(f6.body_paths.is_empty());
            let entries = read_field_dir(old, &f5).len() as u64;
            assert!(entries > 0);
            for s5 in &f5.sections {
                let s6 = f6.section(s5.kind).expect("same sections");
                match s5.kind {
                    kind::FIELD_DIR => assert_eq!(s6.uncomp_len, s5.uncomp_len + entries),
                    _ => assert_eq!(s6, s5),
                }
            }
            assert_eq!(all_records(old), all_records(new));
            #[cfg(not(feature = "format-drill"))]
            assert!(matches!(
                open(&restamped(new, 7)),
                Err(LogSegError::UnsupportedVersion(7))
            ));
        }
        #[cfg(not(feature = "format-drill"))]
        assert!(matches!(
            WriteVersion::new(7),
            Err(LogSegError::UnsupportedVersion(7))
        ));
    }

    /// `drill` is `newest` with only the trailer version raised to the drill
    /// version and the footer crc recomputed over it; both open, report their
    /// own version, and decode to the same footer and the same records.
    #[cfg(feature = "format-drill")]
    fn assert_window_pair(newest: &[u8], drill: &[u8]) {
        use crate::footer::{VERSION_6, VERSION_DRILL};
        assert_eq!(newest.len(), drill.len(), "object lengths differ");
        let n = newest.len();
        assert!(
            newest[..n - 12] == drill[..n - 12],
            "bytes before the trailer crc differ"
        );
        assert_eq!(
            newest[n - 6..],
            drill[n - 6..],
            "signal, reserved or magic differ"
        );
        assert_eq!(trailer_version(newest), VERSION_6);
        assert_eq!(trailer_version(drill), VERSION_DRILL);
        assert_eq!(
            drill,
            restamped(newest, VERSION_DRILL).as_slice(),
            "drill crc is not the footer crc over the drill version"
        );

        let mut restated = open(drill).expect("v7 opens");
        restated.version = VERSION_6;
        assert_eq!(open(newest).expect("v6 opens"), restated);
        let records = all_records(newest);
        assert!(!records.is_empty());
        assert_eq!(records, all_records(drill));
    }

    #[cfg(feature = "format-drill")]
    #[test]
    fn writer_emits_the_drill_version_and_reader_admits_it_under_format_drill() {
        use crate::footer::{SUPPORTED_VERSIONS, VERSION, VERSION_6, VERSION_DRILL};
        assert_eq!(SUPPORTED_VERSIONS.newest(), VERSION_DRILL);
        assert_eq!(SUPPORTED_VERSIONS.oldest(), VERSION);
        let drill = WriteVersion::new(VERSION_DRILL).expect("drill version is in the window");
        assert_eq!(drill.number(), 7);

        let records = window_records(300);
        let v6 = WriteVersion::new(VERSION_6).expect("v6 in window");
        let newest = write_every_path(&records, v6);
        let drilled = write_every_path(&records, drill);
        for (newest, drilled) in newest.iter().zip(&drilled) {
            assert_window_pair(newest, drilled);
        }
    }

    #[cfg(feature = "format-drill")]
    mod window_versions_proptest {
        use super::*;
        use crate::footer::VERSION_6;
        use proptest::prelude::*;

        fn arb_record() -> impl Strategy<Value = LogRecord> {
            (
                0u8..4,
                -1_000_000_000_000i64..1_000_000_000_000,
                1u8..25,
                "[a-z ]{0,24}",
                proptest::collection::vec(("[a-c]", any::<i64>()), 0..3),
            )
                .prop_map(|(stream, ts, severity, body, attrs)| {
                    let mut r = base_record(stream, ts);
                    r.severity_num = severity;
                    r.body = body;
                    r.attrs = attrs
                        .into_iter()
                        .map(|(k, v)| (k, AttrValue::I64(v)))
                        .collect();
                    r
                })
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(48))]

            /// Random record batches written at version 6 and at the drill
            /// version: both open and decode to the same records, and the
            /// bytes differ only in trailer version and crc.
            #[test]
            fn random_batches_round_trip_at_version_6_and_the_drill_version(
                records in proptest::collection::vec(arb_record(), 1..40),
            ) {
                let drill = WriteVersion::new(crate::footer::VERSION_DRILL).expect("in window");
                let v6 = WriteVersion::new(VERSION_6).expect("v6 in window");
        let newest = write_every_path(&records, v6);
                let drilled = write_every_path(&records, drill);
                for (newest, drilled) in newest.iter().zip(&drilled) {
                    assert_window_pair(newest, drilled);
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod row_order_tests {
    use super::test_hooks::FORCED_PERMUTATION;
    use super::*;
    use crate::footer::{SortBucketWidth, SortKeyColumn};
    use crate::record::stream_attrs_bytes;
    use ravel_types::logstream::AttrValue;

    fn records() -> Vec<LogRecord> {
        let attrs = stream_attrs_bytes(
            &[("service.name".into(), AttrValue::Str("svc".into()))],
            "scope",
            "1.0",
            &[],
        );
        (0..3)
            .map(|i| LogRecord {
                stream_id: LogStreamId([7; 16]),
                stream_attrs: attrs.clone(),
                ts_ns: 1_000 + i,
                observed_ts_ns: 1_000 + i,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: format!("r{i}"),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: vec![("code".into(), AttrValue::Str(format!("c{i}")))],
            })
            .collect()
    }

    fn keyed_writer() -> RlogWriter {
        let identity = ObjectIdentity {
            tenant_hash: [1; 16],
            shard: 0,
            writer_id: [2; 16],
            writer_epoch: 1,
            writer_seq: 1,
        };
        let d = SortDescriptor {
            bucket_width: SortBucketWidth::OneHour,
            key_columns: vec![SortKeyColumn {
                name: "code".into(),
                ty: SortKeyType::Str,
            }],
        };
        RlogWriter::new(RlogConfig::default(), identity).with_sort_descriptor(Some(d), 1)
    }

    /// Finishes a keyed writer over [`records`] with the clustered order forced
    /// to `perm`, on the row path or the columnar one.
    fn finish_forced(perm: &[usize], columnar: bool) -> Result<Vec<u8>, LogSegError> {
        let mut w = keyed_writer();
        if columnar {
            w.push_columnar(ColumnarLogBatch::from_records(&records()))?;
        } else {
            for r in records() {
                w.push(r)?;
            }
        }
        FORCED_PERMUTATION.with(|f| *f.borrow_mut() = Some(perm.to_vec()));
        let out = w.finish();
        FORCED_PERMUTATION.with(|f| f.borrow_mut().take());
        out
    }

    /// A row order that repeats, skips, overruns or misses a row is refused
    /// with `InvalidRowOrder` on both write paths, before any object exists,
    /// instead of an object holding fewer (or repeated) records than were
    /// pushed. A valid reversed order still writes all three rows in it.
    #[test]
    fn a_row_order_that_is_not_a_permutation_is_refused_on_both_paths() {
        let refused: [(&[usize], &str); 4] = [
            (&[0, 0, 2], "row 0 placed twice"),
            (&[0, 1, 3], "row 3 out of range for 3 rows"),
            (&[0, 1], "2 indices for 3 rows"),
            (&[2, 1, 0, 0], "4 indices for 3 rows"),
        ];
        for columnar in [false, true] {
            for (perm, want) in refused {
                match finish_forced(perm, columnar) {
                    Err(LogSegError::InvalidRowOrder(m)) => {
                        assert_eq!(m, want, "columnar {columnar}, {perm:?}")
                    }
                    other => panic!(
                        "columnar {columnar}, {perm:?}: got {:?}",
                        other.map(|o| o.len())
                    ),
                }
            }
            let object = finish_forced(&[2, 1, 0], columnar).expect("a true permutation");
            let reader =
                crate::reader::RlogReader::new(&object, &RlogConfig::default()).expect("reader");
            let (rows, _) = reader
                .scan(&crate::record::Predicate::And(vec![]))
                .expect("scan");
            let bodies: Vec<String> = rows.into_iter().map(|r| r.body).collect();
            assert_eq!(bodies, ["r2", "r1", "r0"], "columnar {columnar}");
        }
    }

    #[test]
    fn permute_refuses_every_non_permutation() {
        assert_eq!(
            permute(vec!['a', 'b', 'c'], &[1, 2, 0]).expect("valid"),
            ['b', 'c', 'a']
        );
        for perm in [&[0usize, 0, 1][..], &[0, 1, 5], &[0, 1], &[], &[0, 1, 2, 0]] {
            assert!(
                matches!(
                    permute(vec!['a', 'b', 'c'], perm),
                    Err(LogSegError::InvalidRowOrder(_))
                ),
                "{perm:?}"
            );
        }
        permute(Vec::<char>::new(), &[]).expect("empty is a permutation of nothing");
    }
}
