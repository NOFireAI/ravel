//! Typed errors for RSEG v1 encode/decode. Every fallible path in this crate
//! returns one of these instead of panicking; every offset, length, count,
//! and ordinal read from stored bytes is untrusted (docs/segment-format.md).

use crate::format::ValueKind;

/// Errors that can occur while writing a segment. Distinct from
/// [`crate::SegmentError`] because writer failures stem from caller input
/// (oversized fields, overflowing deltas), not from untrusted bytes.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WriteError {
    #[error("duplicate series id in write batch")]
    DuplicateSeriesId,
    #[error("series has more than u16::MAX labels")]
    TooManyLabels,
    #[error("series has more than u32::MAX samples")]
    TooManySamples,
    #[error("label dictionary has more than u32::MAX distinct strings")]
    TooManyDictStrings,
    #[error("more than u32::MAX series in one segment")]
    TooManySeries,
    #[error("timestamp delta overflowed i64 accumulation")]
    TimestampDeltaOverflow,
    #[error("zstd compression failed: {0}")]
    Zstd(String),
    #[error("encoded footer exceeds u32::MAX bytes")]
    FooterTooLarge,
    #[error("internal invariant violated: label ordinal missing from dictionary")]
    DictionaryInvariant,
    #[error("more than u32::MAX distinct label-name schemas in one segment")]
    TooManySchemas,

    // --- RSEG v3 only (ADR-0017): HIST_SPANS record encoding. v1/v2 objects
    // never produce these. ---
    #[error("histogram scale {0} is below the -53 custom-boundaries sentinel")]
    HistogramScaleTooSmall(i32),
    #[error(
        "histogram custom_values presence and content must match scale == -53 with strictly ascending boundaries"
    )]
    HistogramCustomValuesMismatch,
    #[error("histogram span length is zero")]
    HistogramSpanLengthZero,
    #[error("histogram bucket count vector length does not match its spans' total length")]
    HistogramBucketCountLenMismatch,
    #[error("histogram count is inconsistent with zero_count and its bucket counts")]
    HistogramCountInconsistent,

    // --- RSEG v4 only (ADR-0018): multi-run verbatim-copy writer. v1/v2/v3
    // objects never produce these. ---
    #[error("series has runs with more than one distinct page variant")]
    MixedValueKindInSeries,
    /// The caller named a kind whose storage shape (scalar or histogram pages)
    /// is not the shape of the pages it supplied.
    #[error("series {series_id} is declared {kind} but its pages have the other storage shape")]
    ValueKindContradictsPages { series_id: String, kind: ValueKind },
    /// The caller asked for a version that cannot record the series' kind
    /// ([`SegmentVersion::admits`](crate::SegmentVersion::admits)).
    #[error("series {series_id} is {kind}, which RSEG version {version} cannot record")]
    ValueKindNotInVersion {
        series_id: String,
        kind: ValueKind,
        version: u16,
    },
    #[error("pre-encoded run page is shorter than the 6-byte page header")]
    RunPageTooShort,
    #[error("more than u32::MAX runs in one segment")]
    TooManyRuns,

    // --- RSEG v5 only (ADR-0026, docs/segment-format.md "RSEG v5
    // amendment"): sparse-section assembly. Raised only if re-reading the
    // just-built v4 base object to layer the sparse sections on top fails,
    // which is an internal invariant violation, never valid caller input. ---
    #[error("v5 sparse-section assembly failed re-reading the v4 base: {0}")]
    SparseAssembly(String),

    // --- Per-sample dedup provenance columns (ADR-0092 decision 1): optional
    // SERIES_META extension. No L0 flush or v6 verbatim compaction emits them. ---
    #[error("run per-sample provenance has {provenance} entries but the run has {samples} samples")]
    PerSampleProvenanceLengthMismatch { provenance: usize, samples: usize },
    #[error(
        "per-sample provenance columns are not yet supported in the sparse (chunked) SERIES_META form"
    )]
    PerSampleProvenanceInSparse,

    // --- RSEG v6 only (ADR-0047, docs/segment-format.md "RSEG v6
    // amendment"): EXEMPLARS section encode. v1-v5 objects never produce
    // these. ---
    #[error("exemplar references series id not present in this write batch")]
    ExemplarUnknownSeries,
    #[error("more than u32::MAX exemplars in one segment")]
    TooManyExemplars,
    #[error("exemplar has more than u32::MAX attributes")]
    TooManyExemplarAttrs,
}

/// Errors that can occur while parsing or decoding a segment. All violations
/// are "Corrupted" in the sense of docs/segment-format.md: never a panic,
/// always a typed, recoverable error.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SegmentError {
    #[error("object is smaller than the minimum trailer size: {size} bytes")]
    TooSmall { size: u64 },
    #[error("bad magic bytes")]
    BadMagic,
    #[error("unsupported format version {0}")]
    UnsupportedVersion(u16),
    #[error("unsupported signal {0}")]
    UnsupportedSignal(u8),
    #[error("reserved trailer byte is non-zero: {0}")]
    ReservedNonZero(u8),
    #[error("footer_len is zero or does not fit before the trailer")]
    InvalidFooterLen,
    #[error("footer_crc32c mismatch")]
    FooterCrcMismatch,
    #[error("footer protobuf failed to decode: {0}")]
    FooterDecode(String),
    #[error("duplicate section for known kind {0}")]
    DuplicateSection(u32),
    #[error("missing mandatory section: {0}")]
    MissingSection(&'static str),
    #[error("section range is out of bounds or overflows")]
    SectionOutOfBounds,
    #[error("section uncompressed_len {len} exceeds configured cap {cap}")]
    SectionTooLarge { len: u64, cap: u64 },
    #[error("page uncompressed_len {len} exceeds configured cap {cap}")]
    PageTooLarge { len: u64, cap: u64 },
    #[error("section crc32c mismatch")]
    SectionCrcMismatch,
    #[error("decompressed length {actual} does not match declared {expected}")]
    DecompressedLenMismatch { expected: u64, actual: u64 },
    #[error("decompression failed: {0}")]
    Decompress(String),
    #[error("label dictionary ordinal {0} out of range")]
    BadOrdinal(u64),
    #[error("label dictionary entry is not valid UTF-8")]
    BadUtf8,
    #[error("label dictionary has the same string at two different ordinals")]
    DuplicateDictString,
    #[error("stored data is truncated")]
    Truncated,
    #[error("stored data has trailing bytes past the declared structure")]
    TrailingBytes,
    #[error("SERIES_TABLE entries are not strictly sorted by series_id")]
    SeriesTableUnsorted,
    #[error("value does not fit the on-disk field width")]
    FieldOverflow,
    #[error("page crc32c mismatch")]
    PageCrcMismatch,
    #[error("invalid page encoding byte {0}")]
    InvalidEncoding(u8),
    #[error("invalid page compression byte {0}")]
    InvalidCompression(u8),
    #[error("invalid section compression tag {0}")]
    InvalidSectionCompression(i32),
    #[error("timestamp delta accumulation overflowed")]
    TimestampOverflow,
    #[error("decoded timestamp {ts} outside series bounds [{min}, {max}]")]
    TimestampOutOfBounds { ts: i64, min: i64, max: i64 },
    #[error("corrupt gorilla bit stream")]
    CorruptGorilla,
    #[error("varint is malformed or too long")]
    BadVarint,
    #[error("label set invariant violated: {0}")]
    Labels(#[from] ravel_types::TypeError),
    #[error("identity mismatch on field {0}")]
    IdentityMismatch(&'static str),

    // --- RSEG v2 only (ADR-0027, docs/segment-format.md "RSEG v2
    // amendment"): SERIES_IDS / SERIES_META decode. v1 objects never
    // produce these. ---
    #[error("SERIES_IDS entries are not strictly ascending by series_id bytes")]
    SeriesIdsUnsorted,
    #[error(
        "series count mismatch: SERIES_IDS={series_ids} SERIES_META={series_meta} footer={footer}"
    )]
    SeriesCountMismatch {
        series_ids: u64,
        series_meta: u64,
        footer: u64,
    },
    #[error("SERIES_META column block does not consume exactly its declared block_len")]
    BadBlockLen,
    #[error("SERIES_META schema_ref {0} out of range")]
    SchemaRefOutOfRange(u64),
    #[error("SERIES_META schema name_count {0} exceeds 65535")]
    SchemaNameCountTooLarge(u64),
    #[error(
        "SERIES_META schema name_ord sequence is not strictly ascending by referenced name bytes"
    )]
    SchemaNamesUnsorted,
    #[error("SERIES_META sample_count is zero")]
    ZeroSampleCount,
    #[error("SERIES_META timestamp bounds arithmetic overflowed i64")]
    TimestampBoundsOverflow,

    // --- RSEG v3 only (ADR-0017): SERIES_META value_kind/HIST_PAGES columns
    // and HIST_SPANS record decode. v1/v2 objects never produce these. ---
    #[error("SERIES_META value_kind byte {0} names no value kind (0 to 3)")]
    InvalidValueKind(u8),
    /// The byte names a kind, but not one the object's trailer version has: a
    /// delta kind in a version 7 object. No writer produces it, so it is
    /// corruption.
    #[error("SERIES_META value_kind {kind} is not a kind of RSEG version {version}")]
    ValueKindNotInVersion { kind: ValueKind, version: u16 },
    #[error("scalar-kind series has a nonzero hist_page_gap/hist_page_len")]
    ScalarSeriesHasHistPage,
    #[error("histogram-kind series has a nonzero val_page_gap/val_page_len")]
    HistogramSeriesHasValPage,
    #[error("histogram-kind series has hist_page_len == 0")]
    ZeroHistPageLen,
    #[error(
        "{kind} value_kind count {value_kind_count} does not match its page section's non-empty entry count {page_count}"
    )]
    ValueKindPageCountMismatch {
        kind: &'static str,
        value_kind_count: u64,
        page_count: u64,
    },
    #[error("section {0} is present but no series needs it")]
    UnexpectedSectionPresent(&'static str),
    #[error("histogram scale {0} is below the -53 custom-boundaries sentinel")]
    HistogramScaleTooSmall(i32),
    #[error(
        "histogram custom_values presence and content must match scale == -53 with strictly ascending boundaries"
    )]
    HistogramCustomValuesMismatch,
    #[error("histogram span length is zero")]
    HistogramSpanLengthZero,
    #[error("histogram record reserved flag bits are non-zero")]
    HistogramReservedFlagsNonZero,
    #[error("histogram count is inconsistent with zero_count and its bucket counts")]
    HistogramCountInconsistent,

    // --- RSEG v4 only (ADR-0018): run-major SERIES_META decode. v1/v2/v3
    // objects never produce these. ---
    #[error("SERIES_META run_count is zero for a series")]
    ZeroRunCount,
    #[error(
        "SERIES_META run_count column sums to {run_count_sum}, but the run_total header is {run_total}"
    )]
    RunCountSumMismatch { run_count_sum: u64, run_total: u64 },
    #[error("SERIES_META run provenance/bounds arithmetic overflowed i64")]
    ProvenanceBoundsOverflow,
    #[error(
        "SERIES_META run_total {run_total} would decode to {live_bytes} live bytes, exceeding the {cap}-byte section budget"
    )]
    RunTotalLiveBudgetExceeded {
        run_total: u64,
        live_bytes: u64,
        cap: u64,
    },

    // --- RSEG v5 only (ADR-0026, docs/segment-format.md "RSEG v5
    // amendment"): SERIES_IDX + chunked SERIES_META decode. v1-v4 objects
    // never produce these. ---
    #[error("SERIES_IDX layout version {0} is not supported")]
    UnsupportedSparseIndexVersion(u8),
    #[error("SERIES_IDX stride is zero")]
    ZeroStride,
    #[error("SERIES_IDX id-window crc32c mismatch")]
    IdWindowCrcMismatch,
    #[error("SERIES_META chunk frame crc32c mismatch")]
    ChunkCrcMismatch,
    #[error("SERIES_META chunk frame is internally inconsistent")]
    BadChunkFrame,
    #[error("a v5 object carries SERIES_IDX/SERIES_META_CHUNKS without the other")]
    SparseSectionsIncomplete,
    #[error("SERIES_IDX structural validation failed: {0}")]
    BadSparseIndex(&'static str),

    // --- RSEG v6 only (ADR-0047, docs/segment-format.md "RSEG v6
    // amendment"): EXEMPLARS decode. v1-v5 objects never produce these. ---
    #[error("EXEMPLARS record series_index {0} out of range")]
    ExemplarSeriesIndexOutOfRange(u64),
    #[error("EXEMPLARS records are not sorted ascending by (series_index, ts_ns)")]
    ExemplarRecordsUnsorted,

    // --- RSEG per-sample dedup provenance columns (ADR-0092 decision 1): the
    // optional SERIES_META extension blocks. Absent from every object an L0
    // flush or a v6 verbatim compaction produces. ---
    #[error("SERIES_META provenance-presence value {0} is neither 0 nor 1")]
    InvalidProvenancePresence(u64),
    #[error(
        "SERIES_META carries a per-sample provenance extension but no run is flagged as carrying it"
    )]
    EmptyProvenanceExtension,
    #[error("SERIES_META provenance column codec error: {0}")]
    ProvenanceColumnCodec(String),
    #[error(
        "SERIES_META provenance columns would decode to {live_bytes} live bytes, exceeding the {cap}-byte section budget"
    )]
    ProvenanceLiveBudgetExceeded { live_bytes: u64, cap: u64 },
    /// The caller's [`CatalogCharge`](crate::CatalogCharge) refused the bytes
    /// a catalog decode was about to allocate. Not a property of the object:
    /// the caller holds the reason.
    #[error("catalog decode refused by its memory charge")]
    CatalogChargeRefused,
    /// A catalog entry was about to be built from a run whose per-sample
    /// provenance the decode checked but did not keep. Not a property of the
    /// object: a defect in the decoder, reported instead of handing out the
    /// run's samples with the wrong dedup keys.
    #[error("internal invariant violated: per-sample provenance was not kept for a returned run")]
    ProvenanceNotKept,

    // --- RSEG v7 page codecs (ADR-0092 decision 6, issue #312): VAL_ALP,
    // VAL_GCD_DELTA_FOR, and TS_GCD_I64 decode. A corrupt or truncated page
    // payload fails closed here, never a panic and never wrong data. ---
    #[error("value/timestamp page codec error: {0}")]
    ValuePageCodec(String),
}
