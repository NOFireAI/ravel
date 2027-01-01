//! RSEG v5 reader: footer-first parsing, catalog decode, series selection,
//! byte-range planning, and page decode. ADR-0027 leaves v5 the only
//! supported version; `parse_footer` fails closed on any other. Every
//! offset, length, count, and ordinal read from stored bytes is untrusted
//! (docs/segment-format.md); every fallible path returns a typed error.

use std::collections::HashSet;

use ravel_proto::segment::v1::{Footer, Section};
use ravel_types::{Label, LabelSet, SeriesId};

use crate::catalog_charge::{CatalogCharge, SAMPLE_PROVENANCE_BYTES, Uncharged};
use crate::crc::page_crc;
use crate::error::SegmentError;
use crate::format::{
    MAGIC, RESERVED, ReaderLimits, SIGNAL_METRICS, SegmentVersion, ValueKind, compression,
    decode_value_kind, page_comp, page_enc, section_kind,
};
use crate::histogram::{HistogramCounts, HistogramSpan, HistogramValue, ResetHint};
use crate::varint::{read_uvarint, read_zigzag_varint};
use crate::writer::HistogramSample;

const TRAILER_LEN_USIZE: usize = crate::format::TRAILER_LEN as usize;

/// A successfully located and decoded footer, plus the absolute byte
/// offsets needed to plan further reads.
#[derive(Debug, Clone)]
pub struct FooterLocation {
    pub footer: Footer,
    /// Absolute offset of the footer protobuf bytes within the object.
    pub footer_offset: u64,
    /// Absolute offset of the 16-byte trailer within the object.
    pub trailer_offset: u64,
    pub total_size: u64,
    /// Trailer format version. Always inside this build's reader window
    /// ([`crate::SUPPORTED_VERSIONS`], ADR-0066 decision 1): `parse_footer`
    /// rejects anything else with [`SegmentError::UnsupportedVersion`], so a
    /// successfully parsed object carries an admitted version and nothing else.
    pub version: u16,
    /// Section kind ids this object's directory names that this build's
    /// `validate_sections_v7` does not recognize (ADR-4233 decision 4,
    /// hazard H6, reader side). Every kind the writer that produced this
    /// object knows about is skipped over, bounds-checked but otherwise
    /// untouched (docs/segment-format.md: unknown kinds are skipped); this
    /// is the list of what was skipped. Empty for an object this build
    /// wrote. Sorted ascending, deduplicated. Populated by
    /// [`open_from_full`]/[`open_from_suffix`]; empty on a `FooterLocation`
    /// built any other way (e.g. directly from `parse_footer`, before
    /// `validate_sections` has run).
    pub unknown_section_kinds: Vec<u32>,
}

/// The trailer's fixed fields, after the version gate. Parsed once, by
/// [`parse_trailer`], for every caller that needs any of them: the full parse
/// ([`parse_footer`]) and the version probe ([`classify_trailer`]) therefore
/// apply the same gate to the same bytes rather than each carrying their own
/// copy of it.
#[derive(Debug, Clone, Copy)]
struct Trailer {
    footer_len: u32,
    footer_crc32c: u32,
    version: SegmentVersion,
    signal: u8,
    reserved: u8,
}

/// Parses and gates a 16-byte trailer (docs/segment-format.md): magic, then the
/// version against this build's reader window, then signal and reserved.
///
/// The version check resolves the raw `u16` into a [`SegmentVersion`] token
/// through the window's single resolution point, so a version outside the
/// window fails closed here with [`SegmentError::UnsupportedVersion`] and never
/// reaches a rule set. `footer_len` is returned unvalidated beyond its own
/// non-zero check, which is the caller's business.
fn parse_trailer(trailer: &[u8; TRAILER_LEN_USIZE]) -> Result<Trailer, SegmentError> {
    let footer_len = u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]);
    let footer_crc32c = u32::from_le_bytes([trailer[4], trailer[5], trailer[6], trailer[7]]);
    let version = u16::from_le_bytes([trailer[8], trailer[9]]);
    let signal = trailer[10];
    let reserved = trailer[11];
    let magic = &trailer[12..16];

    if magic != MAGIC {
        return Err(SegmentError::BadMagic);
    }
    // The reader accepts only versions inside its supported-version window
    // (ADR-0066 decision 1): versions 1-6 and any version newer than the
    // window fail closed with the same typed error, so a stray pre-v7 object (including a retired
    // v6) is rejected, never half-parsed. An object rejected here is not
    // corrupt: another build whose window covers this version can read it, and
    // that is the distinction `classify_trailer` exists to report.
    let version =
        SegmentVersion::from_number(version).ok_or(SegmentError::UnsupportedVersion(version))?;
    if signal != SIGNAL_METRICS {
        return Err(SegmentError::UnsupportedSignal(signal));
    }
    if reserved != RESERVED {
        return Err(SegmentError::ReservedNonZero(reserved));
    }
    if footer_len == 0 {
        return Err(SegmentError::InvalidFooterLen);
    }
    Ok(Trailer {
        footer_len,
        footer_crc32c,
        version,
        signal,
        reserved,
    })
}

/// What an object's trailer says about this build's ability to read it
/// (ADR-0066 decisions 1 and 2). Distinguishes the two kinds of "cannot read
/// this" that a caller holding a delete decision must never collapse: a version
/// another build in the fleet can read, and bytes no build can.
#[derive(Debug, PartialEq, Eq)]
pub enum TrailerClass {
    /// The trailer is well-formed and its version is inside this build's
    /// window: the object is readable here.
    Readable(SegmentVersion),
    /// The trailer is well-formed but its version is outside this build's
    /// window. The object is not corrupt: a peer running a different build, or
    /// the build a rollback returns to, can read it. Carries the version the
    /// trailer declared.
    OutsideVersionWindow(u16),
    /// The bytes are not a readable RSEG trailer for any version: bad magic, a
    /// foreign signal, a non-zero reserved byte, a zero `footer_len`, or an
    /// object too small to hold a trailer. Carries the typed error.
    Corrupt(SegmentError),
}

/// Classifies an object from its trailer alone: `tail` is a suffix of the
/// object ending at its last byte, and `total_size` is the object's full size.
/// A 16-byte suffix GET is enough, which is what makes this usable as a probe
/// by a caller that must decide whether an object it cannot read may be
/// deleted (`ravel-maintain`'s retention sweep).
///
/// The gate is [`parse_trailer`], the same one [`parse_footer`] applies, so a
/// probe can never disagree with a real read about which versions this build
/// admits. Nothing past the trailer is checked: a `Readable` answer means the
/// version is admitted, not that the footer or sections decode.
pub fn classify_trailer(total_size: u64, tail: &[u8]) -> TrailerClass {
    let trailer_len = crate::format::TRAILER_LEN;
    if total_size < trailer_len {
        return TrailerClass::Corrupt(SegmentError::TooSmall { size: total_size });
    }
    if (tail.len() as u64) < trailer_len {
        return TrailerClass::Corrupt(SegmentError::Truncated);
    }
    let mut trailer = [0u8; TRAILER_LEN_USIZE];
    trailer.copy_from_slice(&tail[tail.len() - TRAILER_LEN_USIZE..]);
    match parse_trailer(&trailer) {
        Ok(t) => TrailerClass::Readable(t.version),
        Err(SegmentError::UnsupportedVersion(v)) => TrailerClass::OutsideVersionWindow(v),
        Err(e) => TrailerClass::Corrupt(e),
    }
}

/// Result of attempting to locate the footer from a (possibly partial)
/// suffix of the object.
// `FooterLocation` (the `Ready` variant) outgrew `NeedRange` once H6 added
// `unknown_section_kinds`; boxing it would change the public return type for
// callers in other crates, which is out of scope here.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum FooterOutcome {
    Ready(FooterLocation),
    /// Fetch `object[offset .. offset + len)` (a suffix ending at the
    /// object's last byte) and retry with those bytes as `tail`.
    NeedRange {
        offset: u64,
        len: u64,
    },
}

/// Parses the trailer and footer given `tail`, a suffix of the object
/// ending at its last byte (`tail == object[total_size - tail.len() ..
/// total_size]`). Does not validate section bounds/caps; call
/// [`validate_sections`] on the result before trusting section descriptors.
pub fn parse_footer(total_size: u64, tail: &[u8]) -> Result<FooterOutcome, SegmentError> {
    let trailer_len = crate::format::TRAILER_LEN;
    if total_size < trailer_len {
        return Err(SegmentError::TooSmall { size: total_size });
    }
    let tail_len = tail.len() as u64;
    if tail_len < trailer_len {
        return Ok(FooterOutcome::NeedRange {
            offset: total_size - trailer_len,
            len: trailer_len,
        });
    }

    let mut trailer_bytes = [0u8; TRAILER_LEN_USIZE];
    trailer_bytes.copy_from_slice(&tail[tail.len() - TRAILER_LEN_USIZE..]);
    let Trailer {
        footer_len,
        footer_crc32c,
        version,
        signal,
        reserved,
    } = parse_trailer(&trailer_bytes)?;

    let footer_len_u64 = u64::from(footer_len);
    let footer_start_abs = total_size
        .checked_sub(trailer_len)
        .and_then(|v| v.checked_sub(footer_len_u64))
        .ok_or(SegmentError::InvalidFooterLen)?;

    let needed_from_tail = trailer_len + footer_len_u64;
    if tail_len < needed_from_tail {
        return Ok(FooterOutcome::NeedRange {
            offset: footer_start_abs,
            len: needed_from_tail,
        });
    }

    let needed_usize = to_usize(needed_from_tail)?;
    let footer_start_in_tail = tail.len() - needed_usize;
    let footer_end_in_tail = tail.len() - TRAILER_LEN_USIZE;
    let footer_bytes = &tail[footer_start_in_tail..footer_end_in_tail];

    let expected_crc =
        crate::crc::footer_crc(footer_bytes, footer_len, version.number(), signal, reserved);
    if expected_crc != footer_crc32c {
        return Err(SegmentError::FooterCrcMismatch);
    }

    let footer = <Footer as prost::Message>::decode(footer_bytes)
        .map_err(|e| SegmentError::FooterDecode(e.to_string()))?;

    Ok(FooterOutcome::Ready(FooterLocation {
        footer,
        footer_offset: footer_start_abs,
        trailer_offset: total_size - trailer_len,
        total_size,
        version: version.number(),
        unknown_section_kinds: Vec::new(),
    }))
}

/// Validates footer-level section invariants (docs/segment-format.md): at most
/// one section per known kind, every mandatory kind present, exactly one of the
/// whole SERIES_META or the sparse SERIES_IDX+SERIES_META_CHUNKS pair, every
/// section range within `[0, page_region_end)` with checked arithmetic, and
/// section `uncompressed_len` within `limits`.
///
/// The version selects the rule set, through the same window resolution
/// [`parse_footer`]'s trailer gate uses ([`SegmentVersion::from_number`]). It
/// carries no version literal of its own, so it cannot admit a version the
/// trailer gate rejects or reject one the trailer gate admits; a version
/// outside the window fails here with the same typed
/// [`SegmentError::UnsupportedVersion`] the gate returns. Dispatch is an
/// exhaustive match over [`SegmentVersion`] with no wildcard arm, so a version
/// added to the window without a rule set fails to compile.
///
/// The count-equality check (SERIES_IDS `count`, SERIES_META `count`, and
/// `Footer.series_count` must all be equal) is deliberately NOT performed
/// here: `Section` (proto/ravel/segment.proto) carries no `count` field, so
/// that check needs each section's decoded payload bytes, which this
/// function -- called immediately after `parse_footer`, before any section
/// byte GET -- never has. It, and the run-count-sum and run-major
/// `value_kind`-vs-page-presence checks, are performed in `decode_catalog_v4`
/// / `decode_catalog_matching_v4` (the v5 whole-catalog decoders) instead,
/// which do have those bytes.
pub fn validate_sections(
    footer: &Footer,
    version: u16,
    page_region_end: u64,
    limits: ReaderLimits,
) -> Result<Vec<u32>, SegmentError> {
    let Some(version) = SegmentVersion::from_number(version) else {
        return Err(SegmentError::UnsupportedVersion(version));
    };
    match version {
        SegmentVersion::V7 => validate_sections_v7(footer, page_region_end, limits),
        // Version 8 widens a value domain inside SERIES_META; its section
        // directory follows version 7's rules.
        SegmentVersion::V8 => validate_sections_v7(footer, page_region_end, limits),
        // The drill version is v8's bytes under a raised trailer version.
        #[cfg(feature = "format-drill")]
        SegmentVersion::Drill => validate_sections_v7(footer, page_region_end, limits),
    }
}

/// v7 mandatory-kind validation: LABEL_DICT and SERIES_IDS always; exactly
/// one of the whole SERIES_META (below the sparse threshold) or the
/// SERIES_IDX + SERIES_META_CHUNKS pair (at or above it); TS_PAGES/VAL_PAGES/
/// HIST_PAGES conditional on the series present; EXEMPLARS (ADR-0047)
/// optional regardless of series count -- present only when at least one
/// sample in the object carried an exemplar. The v7 per-sample provenance
/// extension (ADR-0092 decision 1) lives inside the whole SERIES_META bytes,
/// so it adds no section and changes nothing about this section-level check.
fn validate_sections_v7(
    footer: &Footer,
    page_region_end: u64,
    limits: ReaderLimits,
) -> Result<Vec<u32>, SegmentError> {
    // 0 LABEL_DICT, 1 SERIES_IDS, 2 SERIES_META, 3 TS_PAGES, 4 VAL_PAGES,
    // 5 HIST_PAGES, 6 SERIES_IDX, 7 SERIES_META_CHUNKS, 8 EXEMPLARS.
    let mut seen = [false; 9];
    let mut unknown_kinds = Vec::new();
    for section in &footer.sections {
        let end = section
            .offset
            .checked_add(section.len)
            .ok_or(SegmentError::SectionOutOfBounds)?;
        if end > page_region_end {
            return Err(SegmentError::SectionOutOfBounds);
        }
        let idx = match section.kind {
            section_kind::LABEL_DICT => 0,
            section_kind::SERIES_IDS => 1,
            section_kind::SERIES_META => 2,
            section_kind::TS_PAGES => 3,
            section_kind::VAL_PAGES => 4,
            section_kind::HIST_PAGES => 5,
            section_kind::SERIES_IDX => 6,
            section_kind::SERIES_META_CHUNKS => 7,
            section_kind::EXEMPLARS => 8,
            _ => {
                if !unknown_kinds.contains(&section.kind) {
                    unknown_kinds.push(section.kind);
                }
                continue;
            }
        };
        if seen[idx] {
            return Err(SegmentError::DuplicateSection(section.kind));
        }
        seen[idx] = true;
        if section.uncompressed_len > limits.max_section_uncompressed_bytes {
            return Err(SegmentError::SectionTooLarge {
                len: section.uncompressed_len,
                cap: limits.max_section_uncompressed_bytes,
            });
        }
    }
    unknown_kinds.sort_unstable();
    const NAMES: [&str; 2] = ["LABEL_DICT", "SERIES_IDS"];
    for (i, name) in NAMES.iter().enumerate() {
        if !seen[i] {
            return Err(SegmentError::MissingSection(name));
        }
    }
    if !seen[3] {
        return Err(SegmentError::MissingSection("TS_PAGES"));
    }
    // Catalog body: exactly one of the whole-section (kind 6) or the chunked
    // (kind 8 + kind 9) form.
    let whole = seen[2];
    let chunked = seen[6] || seen[7];
    if whole && chunked {
        return Err(SegmentError::DuplicateSection(section_kind::SERIES_META));
    }
    if chunked && !(seen[6] && seen[7]) {
        return Err(SegmentError::SparseSectionsIncomplete);
    }
    if !whole && !chunked {
        return Err(SegmentError::MissingSection("SERIES_META"));
    }
    if footer.series_count > 0 && !seen[4] && !seen[5] {
        return Err(SegmentError::MissingSection("VAL_PAGES or HIST_PAGES"));
    }
    Ok(unknown_kinds)
}

/// Convenience: parse and validate a footer from the complete object bytes.
pub fn open_from_full(bytes: &[u8], limits: ReaderLimits) -> Result<FooterLocation, SegmentError> {
    match parse_footer(bytes.len() as u64, bytes)? {
        FooterOutcome::Ready(mut loc) => {
            loc.unknown_section_kinds =
                validate_sections(&loc.footer, loc.version, loc.footer_offset, limits)?;
            Ok(loc)
        }
        FooterOutcome::NeedRange { .. } => Err(SegmentError::Truncated),
    }
}

/// Convenience: parse a footer from a suffix of the object. If the suffix
/// doesn't cover the footer, returns `NeedRange` for the caller to fetch and
/// retry (docs/segment-format.md reader protocol step 2-3).
pub fn open_from_suffix(
    suffix: &[u8],
    total_size: u64,
    limits: ReaderLimits,
) -> Result<FooterOutcome, SegmentError> {
    match parse_footer(total_size, suffix)? {
        FooterOutcome::Ready(mut loc) => {
            loc.unknown_section_kinds =
                validate_sections(&loc.footer, loc.version, loc.footer_offset, limits)?;
            Ok(FooterOutcome::Ready(loc))
        }
        need @ FooterOutcome::NeedRange { .. } => Ok(need),
    }
}

/// A decoded SERIES_TABLE/SERIES_META entry with its labels materialized
/// from LABEL_DICT. Page offsets/lengths are relative to their respective
/// section's start. `value_kind`/`hist_page` are v3-only (section 3.4);
/// v1/v2 entries always carried `ValueKind::Scalar` and `hist_page: (0, 0)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesEntry {
    pub series_id: SeriesId,
    pub labels: LabelSet,
    pub sample_count: u32,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub ts_page: (u64, u64),
    pub val_page: (u64, u64),
    pub value_kind: ValueKind,
    pub hist_page: (u64, u64),
}

/// One compaction-input run within a v4 series: dedup-priority
/// provenance (`created_unix_ns`, `writer_epoch`, `writer_seq`) plus this
/// run's own TS and VAL-or-HIST page ranges, relative to their section.
/// `val_page`/`hist_page` follow the same "(0, 0) means not applicable"
/// convention as [`SeriesEntry`]: a run's series has a uniform
/// `value_kind`, so exactly one of the pair is ever non-`(0, 0)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunEntry {
    pub created_unix_ns: i64,
    pub writer_epoch: u64,
    pub writer_seq: u64,
    pub sample_count: u32,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub ts_page: (u64, u64),
    pub val_page: (u64, u64),
    pub hist_page: (u64, u64),
}

/// One sample's ADR-0010 §5 dedup key, carried explicitly by a run that merged
/// several writes' samples (ADR-0092 decision 1). The four fields ARE the
/// comparison tuple, in comparison order: `(created_unix_ns, writer_epoch,
/// writer_seq, in_page_index)`, greatest wins. Every object an L0 flush or a
/// v6 verbatim compaction produces omits these columns entirely; the run-wide
/// provenance on [`RunEntry`] plus array position reconstructs the key there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SampleProvenance {
    pub created_unix_ns: i64,
    pub writer_epoch: u64,
    pub writer_seq: u64,
    pub in_page_index: u32,
}

impl SampleProvenance {
    /// What a record holds before the columns fill it in.
    const ZERO: Self = Self {
        created_unix_ns: 0,
        writer_epoch: 0,
        writer_seq: 0,
        in_page_index: 0,
    };

    /// The key as the plain tuple the merge's comparison uses. Field order
    /// here IS the comparison order, so the tuple is a reordering-free
    /// projection.
    pub fn as_tuple(&self) -> (i64, u64, u64, u32) {
        (
            self.created_unix_ns,
            self.writer_epoch,
            self.writer_seq,
            self.in_page_index,
        )
    }
}

/// A decoded v4 SERIES_META entry: `entry` is the folded per-series view
/// callers keyed by
/// [`SeriesEntry`] already expect (`sample_count` summed over every run,
/// `min_ts_ns`/`max_ts_ns` spanning every run, `ts_page`/`val_page`/
/// `hist_page` always `(0, 0)` sentinels since a multi-run series has no
/// single page range at the series level); `runs` is the per-run view the
/// page fetcher needs to actually read TS/VAL/HIST bytes.
///
/// `per_sample_provenance` carries the optional per-sample dedup columns
/// (ADR-0092 decision 1): empty when no run in the object carries them (the
/// only shape any object in existence has today), otherwise one entry per run
/// positionally parallel to `runs`, each `None` (run keeps its run-wide
/// provenance) or `Some(column)` with one [`SampleProvenance`] per sample of
/// that run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesEntryV4 {
    pub entry: SeriesEntry,
    pub runs: Vec<RunEntry>,
    pub per_sample_provenance: Vec<Option<Vec<SampleProvenance>>>,
}

pub(crate) fn find_section(footer: &Footer, kind: u32) -> Option<&Section> {
    footer.sections.iter().find(|s| s.kind == kind)
}

pub(crate) fn to_usize(v: u64) -> Result<usize, SegmentError> {
    usize::try_from(v).map_err(|_| SegmentError::SectionOutOfBounds)
}

/// Test-only decode-count hook. Counts how many times LABEL_DICT is
/// decompressed by [`decode_section_bytes`], so a test can pin that a
/// below-threshold v5 catalog decode decompresses it exactly once. The
/// pre-fix `decode_catalog_v5` decoded LABEL_DICT (and SERIES_IDS) itself and
/// then handed the raw section bytes to `decode_catalog_v4`, which decoded
/// them a second time; the counter would read 2 there and reads 1 now.
/// Thread-local so parallel test threads never see each other's counts.
#[cfg(test)]
pub(crate) mod decode_counter {
    use std::cell::Cell;

    thread_local! {
        static LABEL_DICT_DECODES: Cell<u64> = const { Cell::new(0) };
        static I64_BLOCK_DECODES: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn reset() {
        LABEL_DICT_DECODES.with(|c| c.set(0));
        I64_BLOCK_DECODES.with(|c| c.set(0));
    }

    /// `encode_i64` column blocks decoded (allocated) on this thread since
    /// the last [`reset`].
    pub(crate) fn i64_block_decodes() -> u64 {
        I64_BLOCK_DECODES.with(Cell::get)
    }

    pub(crate) fn record_i64_block() {
        I64_BLOCK_DECODES.with(|c| c.set(c.get() + 1));
    }

    pub(crate) fn label_dict_decodes() -> u64 {
        LABEL_DICT_DECODES.with(Cell::get)
    }

    pub(crate) fn record_label_dict() {
        LABEL_DICT_DECODES.with(|c| c.set(c.get() + 1));
    }
}

/// Decompresses and crc-verifies a whole section's stored bytes, per
/// docs/segment-format.md ("Section crc32c covers the stored bytes";
/// "uncompressed_len must match the decompressed size exactly").
pub(crate) fn decode_section_bytes(
    section: &Section,
    stored: &[u8],
    limits: ReaderLimits,
) -> Result<Vec<u8>, SegmentError> {
    #[cfg(test)]
    if section.kind == section_kind::LABEL_DICT {
        decode_counter::record_label_dict();
    }
    if stored.len() as u64 != section.len {
        return Err(SegmentError::SectionOutOfBounds);
    }
    if crc32c::crc32c(stored) != section.crc32c {
        return Err(SegmentError::SectionCrcMismatch);
    }
    if section.uncompressed_len > limits.max_section_uncompressed_bytes {
        return Err(SegmentError::SectionTooLarge {
            len: section.uncompressed_len,
            cap: limits.max_section_uncompressed_bytes,
        });
    }
    let capacity = to_usize(section.uncompressed_len)?;

    let decompressed = if section.comp == compression::NONE {
        if stored.len() as u64 != section.uncompressed_len {
            return Err(SegmentError::DecompressedLenMismatch {
                expected: section.uncompressed_len,
                actual: stored.len() as u64,
            });
        }
        stored.to_vec()
    } else if section.comp == compression::LZ4 {
        if stored.len() < 4 {
            return Err(SegmentError::Truncated);
        }
        let prefix = u32::from_le_bytes([stored[0], stored[1], stored[2], stored[3]]);
        if u64::from(prefix) > limits.max_section_uncompressed_bytes {
            return Err(SegmentError::SectionTooLarge {
                len: u64::from(prefix),
                cap: limits.max_section_uncompressed_bytes,
            });
        }
        lz4_flex::decompress_size_prepended(stored)
            .map_err(|e| SegmentError::Decompress(e.to_string()))?
    } else if section.comp == compression::ZSTD {
        ravel_codec::zstd_frame::decompress(stored, capacity)
            .map_err(|e| SegmentError::Decompress(e.to_string()))?
    } else {
        return Err(SegmentError::InvalidSectionCompression(section.comp));
    };

    if decompressed.len() as u64 != section.uncompressed_len {
        return Err(SegmentError::DecompressedLenMismatch {
            expected: section.uncompressed_len,
            actual: decompressed.len() as u64,
        });
    }
    Ok(decompressed)
}

fn take_bytes<'a>(bytes: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8], SegmentError> {
    let end = pos.checked_add(n).ok_or(SegmentError::Truncated)?;
    let slice = bytes.get(*pos..end).ok_or(SegmentError::Truncated)?;
    *pos = end;
    Ok(slice)
}

pub(crate) fn take_u32_le(bytes: &[u8], pos: &mut usize) -> Result<u32, SegmentError> {
    let s = take_bytes(bytes, pos, 4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn take_array16(bytes: &[u8], pos: &mut usize) -> Result<[u8; 16], SegmentError> {
    let s = take_bytes(bytes, pos, 16)?;
    s.try_into().map_err(|_| SegmentError::Truncated)
}

/// Indexes LABEL_DICT into `(start, len)` byte ranges, one per ordinal, and
/// rejects a dictionary that stores the same string at two different
/// ordinals: the matcher-resolution path (`find_ordinal` in
/// `decode_catalog_matching_v4`, which finds the byte-equal ordinal) and
/// the decode-then-select path (which resolves ordinals to strings and
/// compares those) would otherwise silently disagree on which series match
/// -- the matcher path only ever finds the first occurrence. LABEL_DICT
/// ordering is not a contract (docs/segment-format.md), so duplicates are
/// found with a hash set rather than by assuming adjacency.
pub(crate) fn index_label_dict(bytes: &[u8]) -> Result<Vec<(usize, usize)>, SegmentError> {
    let mut pos = 0usize;
    let count = take_u32_le(bytes, &mut pos)?;
    let mut out = Vec::with_capacity((count as usize).min(bytes.len()));
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity((count as usize).min(bytes.len()));
    for _ in 0..count {
        let len = read_uvarint(bytes, &mut pos)?;
        let len = to_usize(len)?;
        let start = pos;
        let slice = take_bytes(bytes, &mut pos, len)?;
        if !seen.insert(slice) {
            return Err(SegmentError::DuplicateDictString);
        }
        out.push((start, len));
    }
    if pos != bytes.len() {
        return Err(SegmentError::TrailingBytes);
    }
    Ok(out)
}

/// Uncached ordinal-to-`&str` resolution. Since ADR-0027 removed the v1
/// eager catalog decoder that used it in production, this survives only as
/// the reference oracle the `DictResolver` tests compare against, hence
/// `#[cfg(test)]`.
#[cfg(test)]
fn dict_str<'a>(
    dict_bytes: &'a [u8],
    index: &[(usize, usize)],
    ord: u64,
) -> Result<&'a str, SegmentError> {
    let i = to_usize(ord)?;
    let (start, len) = *index.get(i).ok_or(SegmentError::BadOrdinal(ord))?;
    let slice = dict_bytes
        .get(start..start + len)
        .ok_or(SegmentError::Truncated)?;
    std::str::from_utf8(slice).map_err(|_| SegmentError::BadUtf8)
}

/// Resolves LABEL_DICT ordinals to `&str`, memoizing the bounds check and
/// UTF-8 validation so each distinct ordinal pays them at most once no
/// matter how many series reference it.
///
/// The v2 catalog decoders materialize labels ordinal by ordinal through
/// the deferred-validation LABEL_DICT index (`index_label_dict` +
/// `dict_str`), which the lazy path needs so a matcher can reject a series
/// without ever UTF-8-validating strings it will not return. The eager
/// path materializes every series, so every distinct name/value string is
/// validated anyway, but a bare `dict_str` re-validates on every one of the
/// many references (in the 10k-series/6-label bench shape, ~120k
/// references over ~500 distinct strings). Profiling attributed that
/// repeated `str::from_utf8` as the RSEG v2 eager-decode regression.
/// Memoizing collapses it to one validation per referenced
/// ordinal.
///
/// Behavior is identical to calling `dict_str` per reference: ordinals are
/// resolved in the same order, only referenced ordinals are ever validated
/// (an unreferenced entry with bad UTF-8 stays unvalidated, exactly as
/// before), and the first `BadOrdinal`/`Truncated`/`BadUtf8` encountered is
/// the same one `dict_str` would return, because a cached hit only ever
/// replaces a repeat of an already-successful validation.
pub(crate) struct DictResolver<'a> {
    dict_bytes: &'a [u8],
    index: &'a [(usize, usize)],
    cache: Vec<Option<&'a str>>,
}

impl<'a> DictResolver<'a> {
    pub(crate) fn new(dict_bytes: &'a [u8], index: &'a [(usize, usize)]) -> Self {
        Self {
            dict_bytes,
            index,
            cache: vec![None; index.len()],
        }
    }

    pub(crate) fn get(&mut self, ord: u64) -> Result<&'a str, SegmentError> {
        let i = to_usize(ord)?;
        let (start, len) = *self.index.get(i).ok_or(SegmentError::BadOrdinal(ord))?;
        // `i < index.len() == cache.len()`, so indexing `cache[i]` after a
        // successful `index.get(i)` cannot panic.
        if let Some(s) = self.cache[i] {
            return Ok(s);
        }
        let slice = self
            .dict_bytes
            .get(start..start + len)
            .ok_or(SegmentError::Truncated)?;
        let s = std::str::from_utf8(slice).map_err(|_| SegmentError::BadUtf8)?;
        self.cache[i] = Some(s);
        Ok(s)
    }
}

/// The label set of a series of `schema` whose value ordinals are `vals`.
fn resolve_label_set(
    resolver: &mut DictResolver<'_>,
    schema: &SchemaMetaV2,
    vals: &[u64],
) -> Result<LabelSet, SegmentError> {
    let mut label_pairs = Vec::with_capacity(schema.name_ords.len());
    for (&name_ord, &val_ord) in schema.name_ords.iter().zip(vals) {
        let name = resolver.get(name_ord)?;
        let value = resolver.get(val_ord)?;
        label_pairs.push(Label {
            name: name.to_string(),
            value: value.to_string(),
        });
    }
    Ok(LabelSet::new(label_pairs)?)
}

/// One SERIES_TABLE entry as scanned in place: label pairs live in a
/// scratch buffer reused across entries.
pub struct PlannedRunRange {
    pub series_id: SeriesId,
    pub run_index: usize,
    pub ts_range: (u64, u64),
    pub val_range: (u64, u64),
    pub hist_range: (u64, u64),
}

/// v4 counterpart of [`plan_ranges_v3`]: computes TS/VAL/HIST ranges for
/// every run of every selected series, looking up VAL_PAGES only if at
/// least one selected run is of a scalar kind and HIST_PAGES only if at
/// least one is of a histogram kind ([`ValueKind::is_histogram`]) -- the same conditional lookup
/// `plan_ranges_v3` uses, since v4 keeps VAL_PAGES/HIST_PAGES each
/// optional (v4 is a strict superset of v3).
pub fn plan_ranges_v4(
    footer: &Footer,
    selected: &[&SeriesEntryV4],
) -> Result<Vec<PlannedRunRange>, SegmentError> {
    let ts_section = find_section(footer, section_kind::TS_PAGES)
        .ok_or(SegmentError::MissingSection("TS_PAGES"))?;

    let mut out = Vec::new();
    for series in selected {
        for (run_index, run) in series.runs.iter().enumerate() {
            let (ts_off, ts_len) = run.ts_page;
            let ts_end = ts_off
                .checked_add(ts_len)
                .ok_or(SegmentError::SectionOutOfBounds)?;
            if ts_end > ts_section.len {
                return Err(SegmentError::SectionOutOfBounds);
            }
            let ts_abs = ts_section
                .offset
                .checked_add(ts_off)
                .ok_or(SegmentError::SectionOutOfBounds)?;

            let val_range = match series.entry.value_kind {
                ValueKind::Scalar | ValueKind::DeltaScalar => {
                    let val_section = find_section(footer, section_kind::VAL_PAGES)
                        .ok_or(SegmentError::MissingSection("VAL_PAGES"))?;
                    let (val_off, val_len) = run.val_page;
                    let val_end = val_off
                        .checked_add(val_len)
                        .ok_or(SegmentError::SectionOutOfBounds)?;
                    if val_end > val_section.len {
                        return Err(SegmentError::SectionOutOfBounds);
                    }
                    let val_abs = val_section
                        .offset
                        .checked_add(val_off)
                        .ok_or(SegmentError::SectionOutOfBounds)?;
                    (val_abs, val_len)
                }
                ValueKind::Histogram | ValueKind::DeltaHistogram => (0, 0),
            };

            let hist_range = match series.entry.value_kind {
                ValueKind::Histogram | ValueKind::DeltaHistogram => {
                    let hist_section = find_section(footer, section_kind::HIST_PAGES)
                        .ok_or(SegmentError::MissingSection("HIST_PAGES"))?;
                    let (hist_off, hist_len) = run.hist_page;
                    let hist_end = hist_off
                        .checked_add(hist_len)
                        .ok_or(SegmentError::SectionOutOfBounds)?;
                    if hist_end > hist_section.len {
                        return Err(SegmentError::SectionOutOfBounds);
                    }
                    let hist_abs = hist_section
                        .offset
                        .checked_add(hist_off)
                        .ok_or(SegmentError::SectionOutOfBounds)?;
                    (hist_abs, hist_len)
                }
                ValueKind::Scalar | ValueKind::DeltaScalar => (0, 0),
            };

            out.push(PlannedRunRange {
                series_id: series.entry.series_id,
                run_index,
                ts_range: (ts_abs, ts_len),
                val_range,
                hist_range,
            });
        }
    }
    Ok(out)
}

fn split_page_header<'a>(
    series_id: &SeriesId,
    page: &'a [u8],
) -> Result<(u8, u8, &'a [u8]), SegmentError> {
    if page.len() < 6 {
        return Err(SegmentError::Truncated);
    }
    let enc = page[0];
    let comp = page[1];
    let crc = u32::from_le_bytes([page[2], page[3], page[4], page[5]]);
    let payload = &page[6..];
    let expected = page_crc(&series_id.0, enc, comp, payload);
    if expected != crc {
        return Err(SegmentError::PageCrcMismatch);
    }
    Ok((enc, comp, payload))
}

/// Decompresses one page payload into a caller-supplied buffer: `out` is
/// cleared, then filled. On error `out`'s contents are unspecified. Lets a
/// caller decoding many pages (one segment fetch) reuse one `Vec<u8>`
/// scratch buffer across pages instead of allocating a fresh decompression
/// buffer per page.
fn decompress_page_payload_into(
    comp: u8,
    payload: &[u8],
    limits: ReaderLimits,
    out: &mut Vec<u8>,
) -> Result<(), SegmentError> {
    match comp {
        page_comp::NONE => {
            // A comp=NONE page's uncompressed size is its stored payload
            // length. Enforce the same per-page cap the LZ4 branch applies to
            // its declared prefix, before copying into `out`, so an oversized
            // page is rejected rather than materialized.
            if payload.len() as u64 > limits.max_page_uncompressed_bytes {
                return Err(SegmentError::PageTooLarge {
                    len: payload.len() as u64,
                    cap: limits.max_page_uncompressed_bytes,
                });
            }
            out.clear();
            out.extend_from_slice(payload);
            Ok(())
        }
        page_comp::LZ4 => {
            if payload.len() < 4 {
                return Err(SegmentError::Truncated);
            }
            let prefix = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            if u64::from(prefix) > limits.max_page_uncompressed_bytes {
                return Err(SegmentError::PageTooLarge {
                    len: u64::from(prefix),
                    cap: limits.max_page_uncompressed_bytes,
                });
            }
            let expected = to_usize(u64::from(prefix))?;
            out.clear();
            out.resize(expected, 0);
            let n = lz4_flex::decompress_into(&payload[4..], out)
                .map_err(|e| SegmentError::Decompress(e.to_string()))?;
            if n != expected {
                return Err(SegmentError::DecompressedLenMismatch {
                    expected: u64::from(prefix),
                    actual: n as u64,
                });
            }
            Ok(())
        }
        other => Err(SegmentError::InvalidCompression(other)),
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_ts_page_into(
    series_id: &SeriesId,
    sample_count: u32,
    min_ts_ns: i64,
    max_ts_ns: i64,
    page: &[u8],
    limits: ReaderLimits,
    scratch: &mut Vec<u8>,
    out: &mut Vec<i64>,
) -> Result<(), SegmentError> {
    let (enc, comp, payload) = split_page_header(series_id, page)?;
    decompress_page_payload_into(comp, payload, limits, scratch)?;
    let count = to_usize(u64::from(sample_count))?;
    match enc {
        page_enc::TS_DELTA_VARINT => {
            crate::ts_delta::decode_ts_deltas_into(scratch, count, min_ts_ns, max_ts_ns, out)
        }
        page_enc::TS_GCD_I64 => {
            crate::ts_gcd::decode_ts_gcd_into(scratch, count, min_ts_ns, max_ts_ns, out)
        }
        other => Err(SegmentError::InvalidEncoding(other)),
    }
}

/// Decodes `count` little-endian f64s, *appending* them to `out` (existing
/// contents preserved; on error the appended tail is unspecified). Appending
/// matches the other page decoders so the query fetcher's L0 branch can
/// concatenate a series' runs into one buffer.
fn decode_raw_f64_into(bytes: &[u8], count: usize, out: &mut Vec<f64>) -> Result<(), SegmentError> {
    let expected_len = count.checked_mul(8).ok_or(SegmentError::FieldOverflow)?;
    if bytes.len() != expected_len {
        return Err(SegmentError::Truncated);
    }
    out.reserve(count);
    for chunk in bytes.as_chunks::<8>().0 {
        out.push(f64::from_le_bytes(*chunk));
    }
    Ok(())
}

/// Which encoding a VAL page was actually stored with. Surfaced by the SoA
/// decode path so callers can account for encoding mix (an alignment
/// decision needs a measured raw-f64 fraction).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValPageKind {
    Gorilla,
    RawF64,
    /// VAL_ALP (ADR-0092 decision 6, issue #312): a compressed integer-model
    /// page, not raw-`f64`, so it never serves an Arrow zero-copy view.
    Alp,
    /// VAL_GCD_DELTA_FOR (ADR-0092 decision 6, issue #312): a compressed
    /// integer-model page, not raw-`f64`.
    GcdDeltaFor,
}

fn decode_val_page_into(
    series_id: &SeriesId,
    sample_count: u32,
    page: &[u8],
    limits: ReaderLimits,
    scratch: &mut Vec<u8>,
    out: &mut Vec<f64>,
) -> Result<ValPageKind, SegmentError> {
    let (enc, comp, payload) = split_page_header(series_id, page)?;
    decompress_page_payload_into(comp, payload, limits, scratch)?;
    let count = to_usize(u64::from(sample_count))?;
    match enc {
        page_enc::VAL_GORILLA => {
            crate::gorilla::decode_gorilla_into(scratch, count, out)?;
            Ok(ValPageKind::Gorilla)
        }
        page_enc::VAL_RAW_F64 => {
            decode_raw_f64_into(scratch, count, out)?;
            Ok(ValPageKind::RawF64)
        }
        page_enc::VAL_ALP => {
            crate::value_codecs::decode_alp_into(scratch, count, out)?;
            Ok(ValPageKind::Alp)
        }
        page_enc::VAL_GCD_DELTA_FOR => {
            crate::value_codecs::decode_gcd_delta_for_into(scratch, count, out)?;
            Ok(ValPageKind::GcdDeltaFor)
        }
        other => Err(SegmentError::InvalidEncoding(other)),
    }
}

/// Decodes one series' TS and VAL pages into samples, verifying page crc
/// (with the series_id prefix binding), enc/comp validity, timestamp
/// accumulation (overflow-checked, bounds-checked against the entry).
/// Preserves on-disk order, including duplicate timestamps.
fn take_u8(bytes: &[u8], pos: &mut usize) -> Result<u8, SegmentError> {
    let s = take_bytes(bytes, pos, 1)?;
    Ok(s[0])
}

fn take_f64_le(bytes: &[u8], pos: &mut usize) -> Result<f64, SegmentError> {
    let s = take_bytes(bytes, pos, 8)?;
    let arr: [u8; 8] = s.try_into().map_err(|_| SegmentError::Truncated)?;
    Ok(f64::from_le_bytes(arr))
}

/// Decodes one histogram side's spans: `uvarint span_count`, then `span_count` pairs of `(zigzag varint offset,
/// uvarint length)`. Every `length` MUST be `> 0`. Returns the spans and
/// the side's total bucket count (`sum(length)`, overflow-checked).
fn decode_hist_spans(
    bytes: &[u8],
    pos: &mut usize,
) -> Result<(Vec<HistogramSpan>, u64), SegmentError> {
    let span_count = to_usize(read_uvarint(bytes, pos)?)?;
    let mut spans = Vec::with_capacity(span_count.min(remaining(bytes, *pos) / 2));
    let mut total: u64 = 0;
    for _ in 0..span_count {
        let offset = read_zigzag_varint(bytes, pos)?;
        let offset = i32::try_from(offset).map_err(|_| SegmentError::FieldOverflow)?;
        let length = read_uvarint(bytes, pos)?;
        if length == 0 {
            return Err(SegmentError::HistogramSpanLengthZero);
        }
        let length_u32 = u32::try_from(length).map_err(|_| SegmentError::FieldOverflow)?;
        total = total
            .checked_add(length)
            .ok_or(SegmentError::FieldOverflow)?;
        spans.push(HistogramSpan {
            offset,
            length: length_u32,
        });
    }
    Ok((spans, total))
}

fn decode_hist_int_counts(bytes: &[u8], pos: &mut usize, n: u64) -> Result<Vec<u64>, SegmentError> {
    let n = to_usize(n)?;
    let mut out = Vec::with_capacity(n.min(remaining(bytes, *pos)));
    for _ in 0..n {
        out.push(read_uvarint(bytes, pos)?);
    }
    Ok(out)
}

fn decode_hist_float_counts(
    bytes: &[u8],
    pos: &mut usize,
    n: u64,
) -> Result<Vec<f64>, SegmentError> {
    let n = to_usize(n)?;
    let mut out = Vec::with_capacity(n.min(remaining(bytes, *pos) / 8));
    for _ in 0..n {
        out.push(take_f64_le(bytes, pos)?);
    }
    Ok(out)
}

/// Bytes of `bytes` from `pos` on. Each histogram vector is pre-sized to at
/// most the elements these bytes can still encode, so its capacity never
/// outruns the payload whatever count a corrupt record declares.
fn remaining(bytes: &[u8], pos: usize) -> usize {
    bytes.len().saturating_sub(pos)
}

/// The fewest bytes one HIST_SPANS record encodes outside its heap vectors:
/// the flags byte, a one-byte `scale`, the 8-byte `zero_threshold`, the two
/// counts (one varint byte each in the integer form, 16 bytes in the float
/// form) and the two span-count varints.
const HIST_RECORD_MIN_FIXED_BYTES: u64 = 14;

/// Heap bytes one HIST_SPANS heap element holds per payload byte it takes
/// at the least: a `u64` bucket count is a varint of at least one byte. A
/// span (8 bytes held, at least 2 encoded) or an `f64` count or custom bound
/// (8 held, 8 encoded) holds less.
const HIST_HEAP_BYTES_PER_PAYLOAD_BYTE: u64 = 8;

/// The decompressed payload length of a stored page (any kind), read from
/// its 6-byte header and, for an LZ4 page, the 4-byte uncompressed-size
/// prefix: what decoding the page first allocates as its decompression
/// buffer. Reads no more than those 10 bytes; it neither checks the crc nor
/// decompresses, and decoding the page refuses one whose prefix lies.
pub fn page_payload_len(page: &[u8]) -> Result<u64, SegmentError> {
    if page.len() < 6 {
        return Err(SegmentError::Truncated);
    }
    let payload = &page[6..];
    match page[1] {
        page_comp::NONE => Ok(payload.len() as u64),
        page_comp::LZ4 => {
            let prefix = payload.get(..4).ok_or(SegmentError::Truncated)?;
            Ok(u64::from(u32::from_le_bytes([
                prefix[0], prefix[1], prefix[2], prefix[3],
            ])))
        }
        other => Err(SegmentError::InvalidCompression(other)),
    }
}

/// An upper bound, by construction, on the heap bytes the span, bucket-count
/// and custom-bound vectors of `sample_count` histogram values take when
/// decoded from a HIST_SPANS payload of `payload_len` decompressed bytes
/// ([`page_payload_len`]): every record spends at least
/// [`HIST_RECORD_MIN_FIXED_BYTES`] outside those vectors, and every vector
/// element held costs at most [`HIST_HEAP_BYTES_PER_PAYLOAD_BYTE`] heap bytes
/// per payload byte, so the vectors hold at most
/// `8 * (payload_len - 14 * sample_count)` bytes. Each vector is sized
/// exactly to its count on a page that decodes. A corrupt page that fails
/// part-way holds at most `8 * payload_len` before the error frees it,
/// since no vector is pre-sized past what the remaining bytes can encode.
pub fn hist_page_heap_bound(payload_len: u64, sample_count: u32) -> u64 {
    payload_len
        .saturating_sub(HIST_RECORD_MIN_FIXED_BYTES.saturating_mul(u64::from(sample_count)))
        .saturating_mul(HIST_HEAP_BYTES_PER_PAYLOAD_BYTE)
}

/// Decodes one HIST_SPANS record, enforcing every Corrupted rule: reserved flag bits zero, `scale >=
/// -53`, `custom_values` present (non-empty, strictly ascending) iff
/// `scale == -53`, every span `length > 0`, and `count >= zero_count`
/// and `>= sum(all bucket_counts, both sides)`. The count check uses
/// `<` (not `!(>=)`) for the float case so NaN/Inf payloads -- legal
/// per section 3.5 -- pass through unchanged rather than being
/// rejected (NaN comparisons are always false, matching the Gorilla
/// page's NaN/-0.0 transparency rule).
fn decode_histogram_record(bytes: &[u8], pos: &mut usize) -> Result<HistogramValue, SegmentError> {
    let flags = take_u8(bytes, pos)?;
    if flags >> 4 != 0 {
        return Err(SegmentError::HistogramReservedFlagsNonZero);
    }
    let count_kind = flags & 0b1;
    let has_sum = (flags >> 1) & 0b1 == 1;
    let reset_hint = match (flags >> 2) & 0b11 {
        0 => ResetHint::Unknown,
        1 => ResetHint::Yes,
        2 => ResetHint::No,
        _ => ResetHint::Gauge,
    };

    let scale =
        i32::try_from(read_zigzag_varint(bytes, pos)?).map_err(|_| SegmentError::FieldOverflow)?;
    if scale < -53 {
        return Err(SegmentError::HistogramScaleTooSmall(scale));
    }
    let zero_threshold = take_f64_le(bytes, pos)?;

    let (zero_count_u64, count_u64, zero_count_f64, count_f64) = if count_kind == 0 {
        (
            read_uvarint(bytes, pos)?,
            read_uvarint(bytes, pos)?,
            0.0,
            0.0,
        )
    } else {
        (0, 0, take_f64_le(bytes, pos)?, take_f64_le(bytes, pos)?)
    };

    let sum = if has_sum {
        Some(take_f64_le(bytes, pos)?)
    } else {
        None
    };

    let custom_values = if scale == -53 {
        let n = to_usize(read_uvarint(bytes, pos)?)?;
        if n == 0 {
            return Err(SegmentError::HistogramCustomValuesMismatch);
        }
        let mut bounds = Vec::with_capacity(n.min(remaining(bytes, *pos) / 8));
        for _ in 0..n {
            bounds.push(take_f64_le(bytes, pos)?);
        }
        if !bounds.windows(2).all(|w| w[0] < w[1]) {
            return Err(SegmentError::HistogramCustomValuesMismatch);
        }
        Some(bounds)
    } else {
        None
    };

    let (positive_spans, positive_len) = decode_hist_spans(bytes, pos)?;
    let (counts, negative_spans) = if count_kind == 0 {
        let positive = decode_hist_int_counts(bytes, pos, positive_len)?;
        let (negative_spans, negative_len) = decode_hist_spans(bytes, pos)?;
        let negative = decode_hist_int_counts(bytes, pos, negative_len)?;
        let mut total: u64 = 0;
        for &v in positive.iter().chain(negative.iter()) {
            total = total
                .checked_add(v)
                .ok_or(SegmentError::HistogramCountInconsistent)?;
        }
        if count_u64 < zero_count_u64 || count_u64 < total {
            return Err(SegmentError::HistogramCountInconsistent);
        }
        (
            HistogramCounts::Int {
                zero_count: zero_count_u64,
                count: count_u64,
                positive,
                negative,
            },
            negative_spans,
        )
    } else {
        let positive = decode_hist_float_counts(bytes, pos, positive_len)?;
        let (negative_spans, negative_len) = decode_hist_spans(bytes, pos)?;
        let negative = decode_hist_float_counts(bytes, pos, negative_len)?;
        let mut total = 0.0f64;
        for &v in positive.iter().chain(negative.iter()) {
            total += v;
        }
        if count_f64 < zero_count_f64 || count_f64 < total {
            return Err(SegmentError::HistogramCountInconsistent);
        }
        (
            HistogramCounts::Float {
                zero_count: zero_count_f64,
                count: count_f64,
                positive,
                negative,
            },
            negative_spans,
        )
    };

    Ok(HistogramValue {
        scale,
        zero_threshold,
        sum,
        custom_values,
        positive_spans,
        negative_spans,
        counts,
        reset_hint,
    })
}

/// Decodes one HIST_SPANS page: verifies
/// the page header/crc, requires `enc == HIST_SPANS`, decompresses via the
/// generic page-payload path (`comp` is writer policy, not a format
/// restriction -- a HIST page may legally use the same `comp` enum as
/// VAL/TS pages), then decodes exactly `entry.sample_count` records and
/// requires the payload to end exactly there.
fn decode_hist_page_into(
    series_id: &SeriesId,
    sample_count: u32,
    page: &[u8],
    limits: ReaderLimits,
    scratch: &mut Vec<u8>,
    out: &mut Vec<HistogramValue>,
) -> Result<(), SegmentError> {
    let (enc, comp, payload) = split_page_header(series_id, page)?;
    if enc != page_enc::HIST_SPANS {
        return Err(SegmentError::InvalidEncoding(enc));
    }
    decompress_page_payload_into(comp, payload, limits, scratch)?;
    let count = to_usize(u64::from(sample_count))?;
    out.clear();
    out.reserve(count.min(scratch.len()));
    let mut pos = 0usize;
    for _ in 0..count {
        out.push(decode_histogram_record(scratch, &mut pos)?);
    }
    if pos != scratch.len() {
        return Err(SegmentError::TrailingBytes);
    }
    Ok(())
}

/// Decodes one v4 run's TS and VAL pages, *appending* into separate
/// timestamp/value vecs (SoA), the per-run page decoder for a v5 (v4-grammar)
/// [`RunEntry`] (docs/segment-format.md). Validation contract: page crc
/// (bound to `series_id`), enc/comp validity, overflow- and bounds-checked
/// timestamp accumulation, on-disk order (including duplicate timestamps)
/// preserved. Because the underlying page decoders append, calling this
/// repeatedly with the same `timestamps`/`values` concatenates each run's
/// samples in call order (the query fetcher's L0 one-unit-per-series path);
/// `scratch` is per-page working space and is overwritten each call. The
/// `timestamps.len() == values.len()` post-check holds over the cumulative
/// buffers, so a run whose TS and VAL sample counts disagree is still caught.
#[allow(clippy::too_many_arguments)]
pub fn decode_run_pages_soa(
    series_id: &SeriesId,
    run: &RunEntry,
    ts_page_bytes: &[u8],
    val_page_bytes: &[u8],
    limits: ReaderLimits,
    scratch: &mut Vec<u8>,
    timestamps: &mut Vec<i64>,
    values: &mut Vec<f64>,
) -> Result<ValPageKind, SegmentError> {
    decode_ts_page_into(
        series_id,
        run.sample_count,
        run.min_ts_ns,
        run.max_ts_ns,
        ts_page_bytes,
        limits,
        scratch,
        timestamps,
    )?;
    let val_kind = decode_val_page_into(
        series_id,
        run.sample_count,
        val_page_bytes,
        limits,
        scratch,
        values,
    )?;
    if timestamps.len() != values.len() {
        return Err(SegmentError::Truncated);
    }
    Ok(val_kind)
}

/// Decodes one v4 run's TS and HIST pages into histogram samples, the
/// per-run counterpart of [`decode_histogram_pages`] for a v4 [`RunEntry`].
pub fn decode_run_histogram_pages(
    series_id: &SeriesId,
    run: &RunEntry,
    ts_page_bytes: &[u8],
    hist_page_bytes: &[u8],
    limits: ReaderLimits,
) -> Result<Vec<HistogramSample>, SegmentError> {
    let mut scratch = Vec::new();
    let mut timestamps = Vec::new();
    decode_ts_page_into(
        series_id,
        run.sample_count,
        run.min_ts_ns,
        run.max_ts_ns,
        ts_page_bytes,
        limits,
        &mut scratch,
        &mut timestamps,
    )?;
    // A fresh buffer, so the HIST payload's is exactly its
    // `page_payload_len` rather than grown from the TS payload's.
    scratch = Vec::new();
    let mut values = Vec::new();
    decode_hist_page_into(
        series_id,
        run.sample_count,
        hist_page_bytes,
        limits,
        &mut scratch,
        &mut values,
    )?;
    if timestamps.len() != values.len() {
        return Err(SegmentError::Truncated);
    }
    Ok(timestamps
        .into_iter()
        .zip(values)
        .map(|(ts_ns, value)| HistogramSample { ts_ns, value })
        .collect())
}

// --- RSEG v2 decode path (ADR-0027, docs/segment-format.md "RSEG v2
// amendment"). SERIES_IDS +
// SERIES_META decode producing the same `SeriesEntry` shape v1's
// `decode_catalog`/`decode_catalog_matching` already produce.
//
// Reuse boundary: this path calls none of v1's *catalog decoders*
// (`decode_catalog`, `decode_catalog_matching`, `scan_series_table`) --
// those stay untouched and v1 behavior stays provable by inspection, same
// discipline as P2's writer split. It DOES reuse the version-agnostic
// primitives already shared by every section kind in both versions today
// (`find_section`, `decode_section_bytes`, `index_label_dict`, `dict_str`,
// `take_*`, `to_usize`): the LABEL_DICT grammar and the section
// compression envelope are unchanged in v2 (only LABEL_DICT's ordering
// *rule* is relaxed, which none of these functions assume), so reusing
// them cannot let a v2 change leak into v1 behavior, and duplicating them
// would only invite drift. This is looser than P2's writer, which
// duplicated even behavior-identical helpers (`append_ts_page_v2`,
// `zstd_compress_v2`) for the same page/section-envelope logic; the
// difference is that those write TS_PAGES/VAL_PAGES bytes (a place a
// future v2-only change is plausible), while the primitives reused here
// are pure decode-side envelope/parsing code with no v1/v2 branch inside
// them to ever diverge.

/// One SERIES_META schema entry: LABEL_DICT ordinals for this schema's
/// label names, validated at decode time to be strictly ascending by the
/// referenced dictionary string's bytes (docs/segment-format.md v2
/// amendment).
pub(crate) struct SchemaMetaV2 {
    pub(crate) name_ords: Vec<u64>,
}

/// Per-series output of SERIES_META's blocks 3-9 (docs/segment-format.md
/// v2 amendment): identical work for the eager and lazy decode paths (no
/// per-series skipping is possible here, unlike block 2 / value_ord, since
/// every column is exactly one varint per series regardless of schema).
pub(crate) fn take_block<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a [u8], SegmentError> {
    let block_len = read_uvarint(bytes, pos)?;
    let block_len = to_usize(block_len)?;
    take_bytes(bytes, pos, block_len)
}

/// Decodes SERIES_IDS (kind 5, v2 only, docs/segment-format.md): `count:
/// u32` then `count` 16-byte ids, strictly ascending by byte comparison.
/// Rejects non-ascending ids and any trailing bytes (equivalently, any
/// section length other than exactly `4 + 16*count`).
pub(crate) fn parse_series_ids_v2(bytes: &[u8]) -> Result<Vec<[u8; 16]>, SegmentError> {
    let mut pos = 0usize;
    let count = take_u32_le(bytes, &mut pos)?;
    let mut out = Vec::with_capacity((count as usize).min(bytes.len() / 16));
    let mut prev: Option<[u8; 16]> = None;
    for _ in 0..count {
        let id = take_array16(bytes, &mut pos)?;
        if let Some(p) = prev
            && id <= p
        {
            return Err(SegmentError::SeriesIdsUnsorted);
        }
        prev = Some(id);
        out.push(id);
    }
    if pos != bytes.len() {
        return Err(SegmentError::TrailingBytes);
    }
    Ok(out)
}

/// Decodes an object's SERIES_IDS section on its own, from the section's
/// stored bytes: crc-verified and decompressed by [`decode_section_bytes`],
/// then parsed by [`parse_series_ids_v2`]. A series listing reads it before
/// the catalog to tell whether the object holds any series it has not yet
/// seen, without decoding a label.
pub fn decode_series_ids(
    footer: &Footer,
    series_ids_stored: &[u8],
    limits: ReaderLimits,
) -> Result<Vec<SeriesId>, SegmentError> {
    let section = find_section(footer, section_kind::SERIES_IDS)
        .ok_or(SegmentError::MissingSection("SERIES_IDS"))?;
    let bytes = decode_section_bytes(section, series_ids_stored, limits)?;
    Ok(parse_series_ids_v2(&bytes)?
        .into_iter()
        .map(SeriesId)
        .collect())
}

/// Reads SERIES_META's `count: u32`, `schema_count: u32`, and the schema
/// dictionary (docs/segment-format.md v2 amendment), returning `count` and
/// the decoded schemas. Each schema's `name_ord` sequence is validated to
/// be in-range LABEL_DICT ordinals, strictly ascending by the *referenced
/// dictionary string's bytes* (not by ordinal value -- v2's LABEL_DICT
/// ordering is unspecified past ordinal 0, so ordinal order and name-byte
/// order do not coincide the way they do in v1). Byte comparison (not
/// `dict_str`) so this never UTF-8-validates a name that a caller doesn't
/// go on to materialize (matches v1's `decode_catalog_matching` contract
/// that non-materialized dictionary strings are never UTF-8-checked).
pub(crate) fn parse_schema_list_v2(
    meta_bytes: &[u8],
    pos: &mut usize,
    dict_bytes: &[u8],
    dict_index: &[(usize, usize)],
) -> Result<(u32, Vec<SchemaMetaV2>), SegmentError> {
    let count = take_u32_le(meta_bytes, pos)?;
    let schema_count = take_u32_le(meta_bytes, pos)?;
    let mut schemas = Vec::with_capacity((schema_count as usize).min(meta_bytes.len()));
    for _ in 0..schema_count {
        let name_count = read_uvarint(meta_bytes, pos)?;
        if name_count > 65_535 {
            return Err(SegmentError::SchemaNameCountTooLarge(name_count));
        }
        let name_count_usize = to_usize(name_count)?;
        let mut name_ords = Vec::with_capacity(name_count_usize.min(meta_bytes.len()));
        let mut prev_range: Option<(usize, usize)> = None;
        for _ in 0..name_count_usize {
            let name_ord = read_uvarint(meta_bytes, pos)?;
            let idx = to_usize(name_ord)?;
            let range = *dict_index
                .get(idx)
                .ok_or(SegmentError::BadOrdinal(name_ord))?;
            if let Some(prev) = prev_range {
                let prev_bytes = dict_bytes
                    .get(prev.0..prev.0 + prev.1)
                    .ok_or(SegmentError::Truncated)?;
                let cur_bytes = dict_bytes
                    .get(range.0..range.0 + range.1)
                    .ok_or(SegmentError::Truncated)?;
                if cur_bytes <= prev_bytes {
                    return Err(SegmentError::SchemaNamesUnsorted);
                }
            }
            prev_range = Some(range);
            name_ords.push(name_ord);
        }
        schemas.push(SchemaMetaV2 { name_ords });
    }
    Ok((count, schemas))
}

/// Checks the v2 amendment's count-equality rule: SERIES_IDS `count`,
/// SERIES_META `count`, and `Footer.series_count` must all be equal.
pub(crate) fn check_series_counts_v2(
    series_ids: u64,
    series_meta: u64,
    footer_count: u64,
) -> Result<(), SegmentError> {
    if series_ids != series_meta || series_ids != footer_count {
        return Err(SegmentError::SeriesCountMismatch {
            series_ids,
            series_meta,
            footer: footer_count,
        });
    }
    Ok(())
}

/// SERIES_META block 1 (`schema_ref`, docs/segment-format.md v2
/// amendment): `count` varints, each `< schema_count`.
pub(crate) fn parse_schema_ref_block_v2(
    meta_bytes: &[u8],
    pos: &mut usize,
    count: u32,
    schema_count: u32,
) -> Result<Vec<u32>, SegmentError> {
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut out = Vec::with_capacity((count as usize).min(block.len()));
    for _ in 0..count {
        let v = read_uvarint(block, &mut bpos)?;
        let idx = u32::try_from(v)
            .ok()
            .filter(|&i| i < schema_count)
            .ok_or(SegmentError::SchemaRefOutOfRange(v))?;
        out.push(idx);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    Ok(out)
}

/// SERIES_META block 2 (`value_ord`, docs/segment-format.md v2 amendment),
/// eager form: decodes every series' value ordinals into one flat vector
/// (series-major, `name_count(schema)` varints per series, concatenated).
/// Used by [`decode_catalog_v2`], which always materializes every series.
///
/// Flat rather than `Vec<Vec<u64>>`: the eager path materializes all
/// `count` series, so a per-series inner vector would be one heap
/// allocation per series (10k allocations in the bench shape). A single
/// flat vector, walked at materialization time with a running cursor over
/// each series' `name_ords.len()` slice, removes those allocations while
/// preserving the exact series-major order the block already stores. This
/// was the residual half of the RSEG v2 eager-decode regression
/// after per-reference dictionary UTF-8 revalidation was fixed.
pub(crate) fn parse_value_ord_block_all_v2(
    meta_bytes: &[u8],
    pos: &mut usize,
    count: u32,
    schema_ref: &[u32],
    schemas: &[SchemaMetaV2],
) -> Result<Vec<u64>, SegmentError> {
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    // Each ordinal is at least one varint byte, so the flat count can never
    // validly exceed the block length; cap the single reservation there.
    let mut out = Vec::with_capacity(block.len());
    for &sref in schema_ref.iter().take(count as usize) {
        let schema = &schemas[sref as usize];
        for _ in 0..schema.name_ords.len() {
            out.push(read_uvarint(block, &mut bpos)?);
        }
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    Ok(out)
}

/// SERIES_META block 2 (`value_ord`), selective/lazy form: for a series
/// whose `schema_plausible[schema_ref[i]]` is `false`, the value ordinals
/// are walked (to keep the shared byte position correct) but never stored
/// or dictionary-resolved -- the "column skipping" the v2 format allows,
/// computed once per schema by the caller rather than once per
/// series. Returns `None` for skipped series, `Some(vals)` otherwise.
fn parse_value_ord_block_selective_v2(
    meta_bytes: &[u8],
    pos: &mut usize,
    count: u32,
    schema_ref: &[u32],
    schemas: &[SchemaMetaV2],
    schema_plausible: &[bool],
) -> Result<Vec<Option<Vec<u64>>>, SegmentError> {
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut out = Vec::with_capacity((count as usize).min(block.len()));
    for &sref_u32 in schema_ref.iter().take(count as usize) {
        let sref = sref_u32 as usize;
        let schema = &schemas[sref];
        if schema_plausible[sref] {
            let mut vals = Vec::with_capacity(schema.name_ords.len().min(block.len()));
            for _ in 0..schema.name_ords.len() {
                vals.push(read_uvarint(block, &mut bpos)?);
            }
            out.push(Some(vals));
        } else {
            for _ in 0..schema.name_ords.len() {
                read_uvarint(block, &mut bpos)?;
            }
            out.push(None);
        }
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    Ok(out)
}

/// Reconstructs `(offset, len)` ranges from a gap/len running-sum column
/// pair (docs/segment-format.md v2 amendment): `offset_i = end_{i-1} +
/// gap_i`, `end_i = offset_i + len_i`, checked, `end_i <= section_len`.
/// Shared by the TS (blocks 6/7 over TS_PAGES) and VAL (blocks 8/9 over
/// VAL_PAGES) column pairs. Error choice mirrors `plan_ranges`' precedent
/// for v1: `SectionOutOfBounds` for both arithmetic overflow and a range
/// exceeding its section's length.
pub(crate) fn reconstruct_ranges_v2(
    gaps: &[u64],
    lens: &[u64],
    section_len: u64,
) -> Result<Vec<(u64, u64)>, SegmentError> {
    let mut out = Vec::with_capacity(gaps.len());
    let mut end = 0u64;
    for (&gap, &len) in gaps.iter().zip(lens) {
        let offset = end
            .checked_add(gap)
            .ok_or(SegmentError::SectionOutOfBounds)?;
        let new_end = offset
            .checked_add(len)
            .ok_or(SegmentError::SectionOutOfBounds)?;
        if new_end > section_len {
            return Err(SegmentError::SectionOutOfBounds);
        }
        out.push((offset, len));
        end = new_end;
    }
    Ok(out)
}

/// SERIES_META blocks 3-9 (docs/segment-format.md v2 amendment):
/// `sample_count` (must be non-zero, must fit u32), `min_ts_delta`/
/// `ts_span` (reconstructed into absolute `min_ts_ns`/`max_ts_ns` via
/// `footer.min_event_ts_ns`, i128 intermediate so the check is exactly
/// "does the reconstructed i64 fit", not an artifact of doing the addition
/// in a narrower type), and the TS/VAL page gap/len column pairs
/// (reconstructed via [`reconstruct_ranges_v2`] against each section's own
/// `len`). Also performs the final "no trailing bytes past block 9" check
/// for the whole SERIES_META payload. Identical work regardless of which
/// series end up materialized, so this is shared by the eager and lazy
/// decode paths.
struct SeriesMetaTailV4 {
    value_kind: Vec<ValueKind>,
    run_count: Vec<u32>,
    runs: Vec<RunEntry>,
    /// Optional per-sample dedup provenance columns (ADR-0092 decision 1),
    /// run-major and parallel to `runs`: empty when the SERIES_META carries no
    /// provenance extension or the decode skips it, else `run_total` long.
    per_sample_provenance: Vec<RunProvenance>,
}

/// What a decode holds of one run's per-sample provenance.
///
/// A flagged run the decode did not keep has a state of its own: read as
/// `RunWide` it would give its samples the run-wide dedup keys, which are
/// wrong for a merged run.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RunProvenance {
    /// The run is not flagged: its samples share the run-wide provenance.
    RunWide,
    /// The run is flagged and kept: one record per sample.
    PerSample(Vec<SampleProvenance>),
    /// The run is flagged, and its records were checked but not kept.
    NotKept,
}

/// Moves the provenance of one series' runs into the form [`SeriesEntryV4`]
/// carries: empty when `runs` is, else `None` per run without per-sample keys.
/// A run whose records were not kept is an error, not a `None`.
fn take_series_provenance(
    runs: &mut [RunProvenance],
) -> Result<Vec<Option<Vec<SampleProvenance>>>, SegmentError> {
    runs.iter_mut()
        .map(|run| match std::mem::replace(run, RunProvenance::NotKept) {
            RunProvenance::RunWide => Ok(None),
            RunProvenance::PerSample(records) => Ok(Some(records)),
            RunProvenance::NotKept => Err(SegmentError::ProvenanceNotKept),
        })
        .collect()
}

/// SERIES_META blocks 3-16: `value_kind` and `run_count` (series-major, identical shape to v3's
/// value_kind block plus a new run-count column, each `run_count` entry
/// validated non-zero and summed against `run_total`), then ten run-major
/// columns folded into `run_total`-length [`RunEntry`] values. VAL_PAGES/
/// HIST_PAGES are each optional exactly as in v3, so their gap/len columns
/// reconstruct against the section's own `len` when present or `0` when
/// absent. Per-run `created_unix_ns`/`min_ts_ns`/`max_ts_ns` are
/// reconstructed via checked i128 arithmetic against
/// `footer.base_created_unix_ns`/`footer.min_event_ts_ns`
/// (`ProvenanceBoundsOverflow` on overflow -- kept distinct from v2/v3's
/// `TimestampBoundsOverflow` since these are new, run-major-only columns
/// with no v2/v3 error identity to reuse). The per-run value_kind-vs-page
/// cross-check (`ScalarSeriesHasHistPage`/`HistogramSeriesHasValPage`/
/// `ZeroHistPageLen`) and the trailing-bytes check run after all sixteen
/// blocks, mirroring v3's placement; the aggregate run-count-vs-page-count
/// check and the section-present-but-unneeded check need the footer's
/// section list alongside the fully parsed tail, so they run in the
/// caller via `check_value_kind_pages_v4`, exactly as v3 defers
/// `check_value_kind_pages_v3`.
/// Live-heap bytes one decoded run costs in [`parse_series_meta_tail_v4`]:
/// eleven `u64`/`i64`-valued run-major columns (`created_unix_ns`,
/// `writer_epoch`, `writer_seq`, `min_ts_ns`, `max_ts_ns`, `ts_gap`,
/// `ts_len`, `val_gap`, `val_len`, `hist_gap`, `hist_len`; 8 bytes each), one
/// `u32`-valued column (`sample_count`; 4 bytes), the three reconstructed
/// `(u64, u64)` range vectors (`ts_page`/`val_page`/`hist_page`; 16 bytes
/// each), and one folded [`RunEntry`] (`size_of::<RunEntry>()`, pinned at 96
/// bytes by `format_constants_are_pinned`-style layout: nine fixed-width
/// integer fields whose largest alignment is 8, so the 4-byte
/// `sample_count` field pads the struct to a 96-byte total). All of these
/// are resident simultaneously right before the final `runs` vector is
/// built (see `SeriesMetaTailV4`'s doc comment).
pub(crate) const RUN_LIVE_BYTES_DENSE: u64 = 11 * 8 + 4 + 3 * 16 + 96;

/// Same twelve-column shape as decoded by
/// [`crate::sparse::decode_chunk_frame`], except every run-major column
/// there (including `sample_count`) is read via `read_uvarint_block` into a
/// `Vec<u64>` and only narrowed to `u32` when folded into `RunEntry`, so all
/// twelve columns cost 8 bytes each rather than eleven at 8 and one at 4.
pub(crate) const RUN_LIVE_BYTES_CHUNK: u64 = 12 * 8 + 3 * 16 + 96;

/// Rejects a `run_total`/`frame_run_total` whose live-decoded working set --
/// the twelve run-major columns, three reconstructed range vectors, and the
/// folded `RunEntry` vector, all resident at once just before the fold into
/// the final structure (docs/segment-format.md SERIES_META run-major
/// columns) -- would exceed `limits.max_section_uncompressed_bytes`.
///
/// That cap already bounds *input* bytes, one section (or chunk frame) at a
/// time, in [`decode_section_bytes`]/`verify_and_decompress_chunk_frame`.
/// But a maliciously small compressed section can decompress to a byte count
/// near that cap consisting of nothing but 1-byte-varint runs, and the
/// live-byte expansion per run (roughly 20-25x, per [`RUN_LIVE_BYTES_DENSE`]/
/// [`RUN_LIVE_BYTES_CHUNK`] against the ~12-byte best-case input cost of one
/// run) means the input-byte cap alone lets `run_total` reach a live
/// footprint many times the configured budget before any per-column
/// allocation would fail on its own. Reusing the same cap as a live-byte
/// budget closes that gap without a second config knob, and this check runs
/// before the first run-major column `Vec` is allocated.
pub(crate) fn check_run_total_live_budget(
    run_total: u64,
    live_bytes_per_run: u64,
    limits: ReaderLimits,
) -> Result<(), SegmentError> {
    let live_bytes = run_total
        .checked_mul(live_bytes_per_run)
        .ok_or(SegmentError::FieldOverflow)?;
    if live_bytes > limits.max_section_uncompressed_bytes {
        return Err(SegmentError::RunTotalLiveBudgetExceeded {
            run_total,
            live_bytes,
            cap: limits.max_section_uncompressed_bytes,
        });
    }
    Ok(())
}

/// The largest run total one object's catalog may carry and still decode
/// under `limits` on both catalog paths: the whole-section SERIES_META charges
/// [`RUN_LIVE_BYTES_DENSE`] per run of the object, a chunk frame charges
/// [`RUN_LIVE_BYTES_CHUNK`] per run of the frame, and a frame's run total is at
/// most the object's. A writer that keeps an object at or under this count
/// cannot trip [`check_run_total_live_budget`] on either path.
pub fn max_run_total(limits: ReaderLimits) -> u64 {
    limits.max_section_uncompressed_bytes / RUN_LIVE_BYTES_DENSE.max(RUN_LIVE_BYTES_CHUNK)
}

/// Bytes per flagged provenance sample, kept or not, that
/// [`check_provenance_live_budget`] holds against
/// `limits.max_section_uncompressed_bytes`: four decoded i64 provenance columns
/// plus one [`SampleProvenance`]. It decides which objects a reader accepts, so
/// it is fixed, and above what a whole-section decode allocates.
pub const PROVENANCE_LIVE_BYTES_PER_SAMPLE: u64 = 4 * 8 + SAMPLE_PROVENANCE_BYTES;

/// The largest flagged provenance sample total one object's catalog may carry
/// and still decode under `limits` on both catalog paths: the whole-section
/// SERIES_META checks the object's total and a chunk frame checks its own,
/// which is at most the object's.
pub fn max_provenance_samples(limits: ReaderLimits) -> u64 {
    limits.max_section_uncompressed_bytes / PROVENANCE_LIVE_BYTES_PER_SAMPLE
}

/// Rejects a flagged provenance sample total that, at
/// [`PROVENANCE_LIVE_BYTES_PER_SAMPLE`] each, exceeds
/// `limits.max_section_uncompressed_bytes`. Runs before any provenance column
/// is decoded, over every flagged sample whichever runs a decode keeps.
pub(crate) fn check_provenance_live_budget(
    prov_sample_total: u64,
    limits: ReaderLimits,
) -> Result<(), SegmentError> {
    let live_bytes = prov_sample_total
        .checked_mul(PROVENANCE_LIVE_BYTES_PER_SAMPLE)
        .ok_or(SegmentError::FieldOverflow)?;
    if live_bytes > limits.max_section_uncompressed_bytes {
        return Err(SegmentError::ProvenanceLiveBudgetExceeded {
            live_bytes,
            cap: limits.max_section_uncompressed_bytes,
        });
    }
    Ok(())
}

/// Parses SERIES_META from block 3 to its end. `keep_series` says, by series
/// index, whose per-sample provenance the returned tail holds. Every other
/// column is returned, and every block checked, for all series.
#[allow(clippy::too_many_arguments)]
fn parse_series_meta_tail_v4(
    meta_bytes: &[u8],
    pos: &mut usize,
    footer: &Footer,
    version: SegmentVersion,
    count: u32,
    run_total: u32,
    keep_series: &dyn Fn(usize) -> bool,
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<SeriesMetaTailV4, SegmentError> {
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut value_kind = Vec::with_capacity((count as usize).min(block.len()));
    for _ in 0..count {
        value_kind.push(decode_value_kind(take_u8(block, &mut bpos)?, version)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }

    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut run_count = Vec::with_capacity((count as usize).min(block.len()));
    let mut run_count_sum: u64 = 0;
    for _ in 0..count {
        let v = read_uvarint(block, &mut bpos)?;
        let v = u32::try_from(v).map_err(|_| SegmentError::FieldOverflow)?;
        if v == 0 {
            return Err(SegmentError::ZeroRunCount);
        }
        run_count_sum = run_count_sum
            .checked_add(u64::from(v))
            .ok_or(SegmentError::FieldOverflow)?;
        run_count.push(v);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    if run_count_sum != u64::from(run_total) {
        return Err(SegmentError::RunCountSumMismatch {
            run_count_sum,
            run_total: u64::from(run_total),
        });
    }
    let run_total_usize = to_usize(u64::from(run_total))?;
    check_run_total_live_budget(u64::from(run_total), RUN_LIVE_BYTES_DENSE, limits)?;

    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut created_unix_ns = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        let delta = read_uvarint(block, &mut bpos)?;
        let sum = i128::from(footer.base_created_unix_ns) + i128::from(delta);
        created_unix_ns
            .push(i64::try_from(sum).map_err(|_| SegmentError::ProvenanceBoundsOverflow)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }

    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut writer_epoch = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        writer_epoch.push(read_uvarint(block, &mut bpos)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }

    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut writer_seq = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        writer_seq.push(read_uvarint(block, &mut bpos)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }

    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut sample_count = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        let v = read_uvarint(block, &mut bpos)?;
        let v = u32::try_from(v).map_err(|_| SegmentError::FieldOverflow)?;
        if v == 0 {
            return Err(SegmentError::ZeroSampleCount);
        }
        sample_count.push(v);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }

    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut min_ts_ns = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        let delta = read_uvarint(block, &mut bpos)?;
        let sum = i128::from(footer.min_event_ts_ns) + i128::from(delta);
        min_ts_ns.push(i64::try_from(sum).map_err(|_| SegmentError::ProvenanceBoundsOverflow)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }

    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut max_ts_ns = Vec::with_capacity(run_total_usize.min(block.len()));
    for &min_ts in min_ts_ns.iter().take(run_total_usize) {
        let span = read_uvarint(block, &mut bpos)?;
        let sum = i128::from(min_ts) + i128::from(span);
        max_ts_ns.push(i64::try_from(sum).map_err(|_| SegmentError::ProvenanceBoundsOverflow)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }

    let ts_section = find_section(footer, section_kind::TS_PAGES)
        .ok_or(SegmentError::MissingSection("TS_PAGES"))?;
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut ts_gap = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        ts_gap.push(read_uvarint(block, &mut bpos)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut ts_len = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        ts_len.push(read_uvarint(block, &mut bpos)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    let ts_page = reconstruct_ranges_v2(&ts_gap, &ts_len, ts_section.len)?;

    let val_section_len = find_section(footer, section_kind::VAL_PAGES)
        .map(|s| s.len)
        .unwrap_or(0);
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut val_gap = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        val_gap.push(read_uvarint(block, &mut bpos)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut val_len = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        val_len.push(read_uvarint(block, &mut bpos)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    let val_page = reconstruct_ranges_v2(&val_gap, &val_len, val_section_len)?;

    let hist_section_len = find_section(footer, section_kind::HIST_PAGES)
        .map(|s| s.len)
        .unwrap_or(0);
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut hist_gap = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        hist_gap.push(read_uvarint(block, &mut bpos)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    let block = take_block(meta_bytes, pos)?;
    let mut bpos = 0usize;
    let mut hist_len = Vec::with_capacity(run_total_usize.min(block.len()));
    for _ in 0..run_total {
        hist_len.push(read_uvarint(block, &mut bpos)?);
    }
    if bpos != block.len() {
        return Err(SegmentError::BadBlockLen);
    }
    let hist_page = reconstruct_ranges_v2(&hist_gap, &hist_len, hist_section_len)?;

    // Optional per-sample provenance extension (ADR-0092 decision 1). Absent
    // costs zero bytes: the section ends exactly at block 16 for every object
    // an L0 flush or a v6 verbatim compaction produces, and this branch never
    // runs. Present, five more block_len-prefixed blocks (presence plus four
    // `encode_i64` columns) follow, consumed here so the trailing-bytes check
    // below still catches genuine garbage past the extension.
    let per_sample_provenance = if *pos >= meta_bytes.len() {
        Vec::new()
    } else if charge.decodes_provenance() {
        let keep_runs = run_count
            .iter()
            .enumerate()
            .flat_map(|(series, &runs)| std::iter::repeat_n(keep_series(series), runs as usize));
        parse_provenance_extension(
            meta_bytes,
            pos,
            footer,
            &sample_count,
            keep_runs,
            limits,
            charge,
        )?
    } else {
        skip_provenance_extension(meta_bytes, pos, sample_count.iter().map(|&n| u64::from(n)))?;
        Vec::new()
    };

    if *pos != meta_bytes.len() {
        return Err(SegmentError::TrailingBytes);
    }

    // Per-run value_kind-vs-page cross-check, the run-major counterpart of
    // v3's per-series check: every run's page presence must match its
    // series' (uniform) value_kind. `run_count_sum == run_total` (checked
    // above) guarantees `run_idx` lands exactly on `run_total_usize`.
    let mut run_idx = 0usize;
    for i in 0..count as usize {
        for _ in 0..run_count[i] {
            match value_kind[i] {
                ValueKind::Scalar | ValueKind::DeltaScalar => {
                    if hist_page[run_idx].1 != 0 {
                        return Err(SegmentError::ScalarSeriesHasHistPage);
                    }
                }
                ValueKind::Histogram | ValueKind::DeltaHistogram => {
                    if val_page[run_idx].1 != 0 {
                        return Err(SegmentError::HistogramSeriesHasValPage);
                    }
                    if hist_page[run_idx].1 == 0 {
                        return Err(SegmentError::ZeroHistPageLen);
                    }
                }
            }
            run_idx += 1;
        }
    }

    let runs = (0..run_total_usize)
        .map(|i| RunEntry {
            created_unix_ns: created_unix_ns[i],
            writer_epoch: writer_epoch[i],
            writer_seq: writer_seq[i],
            sample_count: sample_count[i],
            min_ts_ns: min_ts_ns[i],
            max_ts_ns: max_ts_ns[i],
            ts_page: ts_page[i],
            val_page: val_page[i],
            hist_page: hist_page[i],
        })
        .collect();

    Ok(SeriesMetaTailV4 {
        value_kind,
        run_count,
        runs,
        per_sample_provenance,
    })
}

/// Takes one `encode_i64` column block: a `block_len`-prefixed body whose first
/// byte is the [`ravel_codec::encoding::Enc`] tag. Returns the tag and the codec
/// payload after it.
fn take_i64_payload<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
) -> Result<(ravel_codec::encoding::Enc, &'a [u8]), SegmentError> {
    let block = take_block(bytes, pos)?;
    let (&enc_byte, payload) = block
        .split_first()
        .ok_or_else(|| SegmentError::ProvenanceColumnCodec("empty column block".into()))?;
    let enc = ravel_codec::encoding::Enc::from_u8(enc_byte)
        .map_err(|e| SegmentError::ProvenanceColumnCodec(e.to_string()))?;
    Ok((enc, payload))
}

/// Decodes one `encode_i64` column block of exactly `count` values into an
/// array. Every codec/tag/length violation is a typed `ProvenanceColumnCodec`,
/// never a panic.
pub(crate) fn take_encoded_i64_block(
    bytes: &[u8],
    pos: &mut usize,
    count: usize,
) -> Result<Vec<i64>, SegmentError> {
    let (enc, payload) = take_i64_payload(bytes, pos)?;
    #[cfg(test)]
    decode_counter::record_i64_block();
    ravel_codec::encoding::decode_i64(enc, payload, count)
        .map_err(|e| SegmentError::ProvenanceColumnCodec(e.to_string()))
}

/// Parses the optional per-sample provenance extension (ADR-0092 decision 1),
/// SERIES_META blocks 17-21: a run-major presence column (one 0/1 per run) then
/// four sample-major `encode_i64` columns (`created_unix_ns` delta from
/// `footer.base_created_unix_ns`, `writer_epoch`, `writer_seq`, in-page index)
/// over the samples of the flagged runs, in run order. Returns a `run_total`-
/// long vector parallel to the tail's `runs`.
///
/// `keep` says, run by run, whether to keep a flagged run's records; runs past
/// its end are not kept. Only kept runs are allocated, and only their records
/// are admitted to `charge`. Every value of every flagged run is read and
/// checked either way, so which objects decode, and the error one that does not
/// gives, do not depend on `keep`, except that a smaller admission is refused
/// less often.
///
/// Errors come in this order: the presence column's, the live budget's, a
/// refused admission, the codec errors of blocks 18 to 21 in block order, then
/// the first sample with an out-of-range value, where `created_unix_ns` comes
/// before the in-page index of the same sample. The two range checks are
/// therefore held back until all four columns are read.
fn parse_provenance_extension(
    meta_bytes: &[u8],
    pos: &mut usize,
    footer: &Footer,
    sample_count: &[u32],
    mut keep: impl Iterator<Item = bool>,
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<Vec<RunProvenance>, SegmentError> {
    let run_total = sample_count.len();
    let presence = take_encoded_i64_block(meta_bytes, pos, run_total)?;

    // How many sample entries the four columns hold, and how many of them
    // belong to kept runs. A flagged run contributes its `sample_count`
    // entries; a run not flagged contributes none.
    let mut runs = Vec::with_capacity(run_total);
    let mut prov_sample_total: u64 = 0;
    let mut kept_samples: u64 = 0;
    let mut any_present = false;
    for (&flag, &sc) in presence.iter().zip(sample_count) {
        let kept = keep.next().unwrap_or(false);
        match flag {
            0 => runs.push(RunProvenance::RunWide),
            1 => {
                any_present = true;
                prov_sample_total = prov_sample_total
                    .checked_add(u64::from(sc))
                    .ok_or(SegmentError::FieldOverflow)?;
                if kept {
                    // At most `prov_sample_total`, so it cannot overflow.
                    kept_samples += u64::from(sc);
                    runs.push(RunProvenance::PerSample(Vec::new()));
                } else {
                    runs.push(RunProvenance::NotKept);
                }
            }
            other => {
                return Err(SegmentError::InvalidProvenancePresence(
                    u64::try_from(other).unwrap_or(u64::MAX),
                ));
            }
        }
    }
    // Absence is the canonical "no provenance" representation, so an extension
    // that flags no run is a malformed object, not an empty-but-legal one.
    if !any_present {
        return Err(SegmentError::EmptyProvenanceExtension);
    }
    drop(presence);

    check_provenance_live_budget(prov_sample_total, limits)?;
    let samples = to_usize(prov_sample_total)?;

    let kept_bytes = kept_samples.saturating_mul(SAMPLE_PROVENANCE_BYTES);
    if kept_bytes > 0 && !charge.admit(kept_bytes) {
        return Err(SegmentError::CatalogChargeRefused);
    }

    let mut columns = ProvenanceColumns {
        meta_bytes,
        samples,
        sample_count,
        runs,
    };
    let base = footer.base_created_unix_ns;
    let bad_created = columns.read(
        pos,
        |delta| base.checked_add(delta).is_some(),
        |record, delta| record.created_unix_ns = base.wrapping_add(delta),
    )?;
    columns.read(pos, |_| true, |record, v| record.writer_epoch = v as u64)?;
    columns.read(pos, |_| true, |record, v| record.writer_seq = v as u64)?;
    let bad_index = columns.read(
        pos,
        |v| u32::try_from(v).is_ok(),
        |record, v| record.in_page_index = v as u32,
    )?;
    match (bad_created, bad_index) {
        (Some(created), index) if index.is_none_or(|index| created <= index) => {
            Err(SegmentError::ProvenanceBoundsOverflow)
        }
        (_, Some(_)) => Err(SegmentError::FieldOverflow),
        _ => Ok(columns.runs),
    }
}

/// The four sample-major provenance columns while [`parse_provenance_extension`]
/// reads them, one [`read`](Self::read) each.
struct ProvenanceColumns<'a> {
    meta_bytes: &'a [u8],
    /// Values in each column: the samples of every flagged run.
    samples: usize,
    sample_count: &'a [u32],
    runs: Vec<RunProvenance>,
}

impl ProvenanceColumns<'_> {
    /// Streams the next column block: `valid` checks every value, and `store`
    /// puts each value of a kept run into that run's record of the same sample.
    /// Returns the position, over the samples of all flagged runs, of the first
    /// value `valid` rejects; what was stored is usable only when no column
    /// rejected one. `store` is called for a rejected value too.
    ///
    /// The first column allocates a kept run's records when it reaches the run,
    /// at their exact count.
    fn read(
        &mut self,
        pos: &mut usize,
        valid: impl Fn(i64) -> bool,
        store: impl Fn(&mut SampleProvenance, i64),
    ) -> Result<Option<usize>, SegmentError> {
        use ravel_codec::encoding::I64Chunk;

        let (enc, payload) = take_i64_payload(self.meta_bytes, pos)?;
        #[cfg(test)]
        decode_counter::record_i64_block();

        let mut flagged = self
            .runs
            .iter_mut()
            .zip(self.sample_count)
            .filter(|(run, _)| !matches!(run, RunProvenance::RunWide));
        // Of the run the next value belongs to: how many of its values are
        // still to come, and, when it is kept, the records they go to.
        let mut left = 0usize;
        let mut records: &mut [SampleProvenance] = &mut [];
        let mut at = 0usize;
        let mut first_bad = None;
        ravel_codec::encoding::stream_i64(enc, payload, self.samples, |chunk| {
            let len = match chunk {
                I64Chunk::Repeat { value, count } => {
                    if first_bad.is_none() && !valid(value) {
                        first_bad = Some(at);
                    }
                    count
                }
                I64Chunk::Values(values) => {
                    // Without an early exit, so the check can be vectorized.
                    let any_bad = values.iter().fold(false, |bad, &v| bad | !valid(v));
                    if first_bad.is_none() && any_bad {
                        first_bad = values.iter().position(|&v| !valid(v)).map(|i| at + i);
                    }
                    values.len()
                }
            };
            at += len;
            let mut done = 0usize;
            while done < len {
                if left == 0 {
                    // The chunks hold `samples` values, the sum of the flagged
                    // runs' counts, so the runs do not end before the values.
                    let Some((run, &count)) = flagged.next() else {
                        break;
                    };
                    left = count as usize;
                    records = match run {
                        RunProvenance::PerSample(records) => {
                            if records.is_empty() {
                                *records = vec![SampleProvenance::ZERO; left];
                            }
                            records
                        }
                        RunProvenance::RunWide | RunProvenance::NotKept => &mut [],
                    };
                    continue;
                }
                let take = left.min(len - done);
                if !records.is_empty() {
                    let (now, rest) = std::mem::take(&mut records).split_at_mut(take);
                    records = rest;
                    match chunk {
                        I64Chunk::Repeat { value, .. } => {
                            now.iter_mut().for_each(|record| store(record, value));
                        }
                        I64Chunk::Values(values) => now
                            .iter_mut()
                            .zip(&values[done..])
                            .for_each(|(record, &v)| store(record, v)),
                    }
                }
                left -= take;
                done += take;
            }
        })
        .map_err(|e| SegmentError::ProvenanceColumnCodec(e.to_string()))?;
        Ok(first_bad)
    }
}

/// Steps `pos` over the per-sample provenance extension without decoding its
/// four sample-major columns, for a decode whose [`CatalogCharge`] does not
/// [decode provenance](CatalogCharge::decodes_provenance). Each column is a
/// `block_len`-prefixed block, so it is passed over by its prefix and only its
/// leading `Enc` tag is checked. The run-major presence column is decoded and
/// validated as [`parse_provenance_extension`] does; it is one value per run,
/// like the run columns before it. What is not checked is what only a column
/// decode can find: a codec payload that does not hold its stated count, a
/// `created_unix_ns` or in-page index out of range, and the live-footprint cap
/// on a decode that does not run.
pub(crate) fn skip_provenance_extension(
    bytes: &[u8],
    pos: &mut usize,
    sample_count: impl ExactSizeIterator<Item = u64>,
) -> Result<(), SegmentError> {
    let presence = take_encoded_i64_block(bytes, pos, sample_count.len())?;
    let mut prov_sample_total: u64 = 0;
    let mut any_present = false;
    for (&flag, sc) in presence.iter().zip(sample_count) {
        match flag {
            0 => {}
            1 => {
                any_present = true;
                prov_sample_total = prov_sample_total
                    .checked_add(sc)
                    .ok_or(SegmentError::FieldOverflow)?;
            }
            other => {
                return Err(SegmentError::InvalidProvenancePresence(
                    u64::try_from(other).unwrap_or(u64::MAX),
                ));
            }
        }
    }
    if !any_present {
        return Err(SegmentError::EmptyProvenanceExtension);
    }
    for _ in 0..4 {
        let block = take_block(bytes, pos)?;
        let (&enc_byte, _) = block
            .split_first()
            .ok_or_else(|| SegmentError::ProvenanceColumnCodec("empty column block".into()))?;
        ravel_codec::encoding::Enc::from_u8(enc_byte)
            .map_err(|e| SegmentError::ProvenanceColumnCodec(e.to_string()))?;
    }
    Ok(())
}

/// The token for a caller-supplied trailer version, or
/// [`SegmentError::UnsupportedVersion`]. Every catalog decoder takes the
/// version its object's trailer carries, because the version decides which
/// SERIES_META `value_kind` bytes are legal.
pub(crate) fn admitted_version(version: u16) -> Result<SegmentVersion, SegmentError> {
    SegmentVersion::from_number(version).ok_or(SegmentError::UnsupportedVersion(version))
}

/// Footer-level cross-checks that need the fully parsed SERIES_META tail
/// the run-weighted
/// counterpart of `check_value_kind_pages_v3`: since a v4 series' pages
/// live per-run rather than per-series, the "value_kind count must equal
/// non-empty page count" rule is now over *runs* weighted by each series'
/// `run_count`, not over series directly. Shared by [`decode_catalog_v4`]
/// and [`decode_catalog_matching_v4`], exactly as v3's counterpart is
/// shared by its two catalog decoders.
fn check_value_kind_pages_v4(
    footer: &Footer,
    value_kind: &[ValueKind],
    run_count: &[u32],
    runs: &[RunEntry],
) -> Result<(), SegmentError> {
    let mut scalar_run_count: u64 = 0;
    let mut hist_run_count: u64 = 0;
    for (kind, &rc) in value_kind.iter().zip(run_count) {
        match kind {
            ValueKind::Scalar | ValueKind::DeltaScalar => scalar_run_count += u64::from(rc),
            ValueKind::Histogram | ValueKind::DeltaHistogram => hist_run_count += u64::from(rc),
        }
    }

    if scalar_run_count == 0 && find_section(footer, section_kind::VAL_PAGES).is_some() {
        return Err(SegmentError::UnexpectedSectionPresent("VAL_PAGES"));
    }
    if hist_run_count == 0 && find_section(footer, section_kind::HIST_PAGES).is_some() {
        return Err(SegmentError::UnexpectedSectionPresent("HIST_PAGES"));
    }

    let val_page_nonempty = runs.iter().filter(|r| r.val_page.1 != 0).count() as u64;
    if scalar_run_count != val_page_nonempty {
        return Err(SegmentError::ValueKindPageCountMismatch {
            kind: "VAL_SCALAR",
            value_kind_count: scalar_run_count,
            page_count: val_page_nonempty,
        });
    }
    let hist_page_nonempty = runs.iter().filter(|r| r.hist_page.1 != 0).count() as u64;
    if hist_run_count != hist_page_nonempty {
        return Err(SegmentError::ValueKindPageCountMismatch {
            kind: "HIST_SPANS",
            value_kind_count: hist_run_count,
            page_count: hist_page_nonempty,
        });
    }
    Ok(())
}

/// Decodes LABEL_DICT + SERIES_IDS + SERIES_META (verifying section crcs)
/// into [`SeriesEntryV4`] values with materialized [`LabelSet`]s, including
/// the v4-only run-major columns. The v4 counterpart of
/// [`decode_catalog_v3`]: same eager
/// (everyone materialized) semantics and the same schema_ref/value_ord
/// reuse of v2's primitives, but each output pairs a folded [`SeriesEntry`]
/// (`sample_count` summed, `min_ts_ns`/`max_ts_ns` spanning every run) with
/// the per-run [`RunEntry`] view the page fetcher needs. `version` is the
/// object's trailer version ([`FooterLocation::version`]).
pub fn decode_catalog_v4(
    footer: &Footer,
    version: u16,
    label_dict_bytes: &[u8],
    series_ids_bytes: &[u8],
    series_meta_bytes: &[u8],
    limits: ReaderLimits,
) -> Result<Vec<SeriesEntryV4>, SegmentError> {
    decode_catalog_v4_charged(
        footer,
        version,
        label_dict_bytes,
        series_ids_bytes,
        series_meta_bytes,
        limits,
        &mut Uncharged,
    )
}

/// [`decode_catalog_v4`] with the per-sample provenance it materializes
/// admitted to `charge` before it is allocated (see [`CatalogCharge`]).
pub fn decode_catalog_v4_charged(
    footer: &Footer,
    version: u16,
    label_dict_bytes: &[u8],
    series_ids_bytes: &[u8],
    series_meta_bytes: &[u8],
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<Vec<SeriesEntryV4>, SegmentError> {
    let version = admitted_version(version)?;
    let label_dict_section = find_section(footer, section_kind::LABEL_DICT)
        .ok_or(SegmentError::MissingSection("LABEL_DICT"))?;
    let series_ids_section = find_section(footer, section_kind::SERIES_IDS)
        .ok_or(SegmentError::MissingSection("SERIES_IDS"))?;
    let series_meta_section = find_section(footer, section_kind::SERIES_META)
        .ok_or(SegmentError::MissingSection("SERIES_META"))?;

    let dict_bytes = decode_section_bytes(label_dict_section, label_dict_bytes, limits)?;
    let ids_bytes = decode_section_bytes(series_ids_section, series_ids_bytes, limits)?;
    let meta_bytes = decode_section_bytes(series_meta_section, series_meta_bytes, limits)?;

    let dict_index = index_label_dict(&dict_bytes)?;
    let series_ids = parse_series_ids_v2(&ids_bytes)?;

    decode_catalog_v4_from_decoded(
        footer,
        version,
        &dict_bytes,
        &dict_index,
        &series_ids,
        &meta_bytes,
        limits,
        charge,
    )
}

/// Builds the run-major v4 catalog from the already-decompressed LABEL_DICT
/// (`dict_bytes` plus its `dict_index`), the already-parsed `series_ids`, and
/// the already-decompressed SERIES_META (`meta_bytes`). The decode core shared
/// by [`decode_catalog_v4`] and [`crate::sparse::decode_catalog_v5`]'s
/// below-threshold path: the v5 whole-object path decompresses LABEL_DICT and
/// SERIES_IDS to run its own structural checks, and passing the decoded bytes
/// straight in here means those two sections are not decompressed a second
/// time. SERIES_META is decompressed exactly once, by whichever caller
/// holds the raw section bytes.
#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_catalog_v4_from_decoded(
    footer: &Footer,
    version: SegmentVersion,
    dict_bytes: &[u8],
    dict_index: &[(usize, usize)],
    series_ids: &[[u8; 16]],
    meta_bytes: &[u8],
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<Vec<SeriesEntryV4>, SegmentError> {
    let series_ids_count = series_ids.len() as u64;

    let mut pos = 0usize;
    let (meta_count, schemas) = parse_schema_list_v2(meta_bytes, &mut pos, dict_bytes, dict_index)?;
    check_series_counts_v2(series_ids_count, u64::from(meta_count), footer.series_count)?;
    let run_total = take_u32_le(meta_bytes, &mut pos)?;

    let schema_count = schemas.len() as u32;
    let schema_ref = parse_schema_ref_block_v2(meta_bytes, &mut pos, meta_count, schema_count)?;
    let value_ord =
        parse_value_ord_block_all_v2(meta_bytes, &mut pos, meta_count, &schema_ref, &schemas)?;
    let mut tail = parse_series_meta_tail_v4(
        meta_bytes,
        &mut pos,
        footer,
        version,
        meta_count,
        run_total,
        &|_| true,
        limits,
        charge,
    )?;
    check_value_kind_pages_v4(footer, &tail.value_kind, &tail.run_count, &tail.runs)?;

    let mut resolver = DictResolver::new(dict_bytes, dict_index);
    let mut entries = Vec::with_capacity(series_ids.len());
    let mut voff = 0usize;
    let mut roff = 0usize;
    for i in 0..series_ids.len() {
        let schema = &schemas[schema_ref[i] as usize];
        let n = schema.name_ords.len();
        let vals = &value_ord[voff..voff + n];
        voff += n;
        let label_set = resolve_label_set(&mut resolver, schema, vals)?;

        let run_count = tail.run_count[i] as usize;
        let runs: Vec<RunEntry> = tail.runs[roff..roff + run_count].to_vec();
        let per_sample_provenance = match tail.per_sample_provenance.as_mut_slice() {
            [] => Vec::new(),
            provenance => take_series_provenance(&mut provenance[roff..roff + run_count])?,
        };
        roff += run_count;

        let mut sample_count: u32 = 0;
        let mut min_ts_ns = i64::MAX;
        let mut max_ts_ns = i64::MIN;
        for r in &runs {
            sample_count = sample_count
                .checked_add(r.sample_count)
                .ok_or(SegmentError::FieldOverflow)?;
            min_ts_ns = min_ts_ns.min(r.min_ts_ns);
            max_ts_ns = max_ts_ns.max(r.max_ts_ns);
        }

        entries.push(SeriesEntryV4 {
            entry: SeriesEntry {
                series_id: SeriesId(series_ids[i]),
                labels: label_set,
                sample_count,
                min_ts_ns,
                max_ts_ns,
                ts_page: (0, 0),
                val_page: (0, 0),
                value_kind: tail.value_kind[i],
                hist_page: (0, 0),
            },
            runs,
            per_sample_provenance,
        });
    }
    Ok(entries)
}

/// Decodes only the series whose labels satisfy every `(name, value)`
/// equality in `equals`, the v4 counterpart of
/// [`decode_catalog_matching_v3`]. Column skipping and the
/// schema-plausibility precomputation are unchanged from v2/v3; the
/// v4-only check (`check_value_kind_pages_v4`) still runs over the whole
/// tail regardless of match, and `roff` (the flat run cursor) still
/// advances for every series regardless of match, since
/// `parse_series_meta_tail_v4` already parsed every series' runs
/// up front. Which series match is decided before that parse, so it builds
/// per-sample provenance for the matching ones only; it still checks every
/// series' columns.
pub fn decode_catalog_matching_v4(
    footer: &Footer,
    version: u16,
    label_dict_bytes: &[u8],
    series_ids_bytes: &[u8],
    series_meta_bytes: &[u8],
    equals: &[(&str, &str)],
    limits: ReaderLimits,
) -> Result<Vec<SeriesEntryV4>, SegmentError> {
    decode_catalog_matching_v4_charged(
        footer,
        version,
        label_dict_bytes,
        series_ids_bytes,
        series_meta_bytes,
        equals,
        limits,
        &mut Uncharged,
    )
}

/// [`decode_catalog_matching_v4`] with the per-sample provenance it
/// materializes, that of the matched series, admitted to `charge` before it is
/// allocated (see [`CatalogCharge`]). It stays admitted once this returns.
#[allow(clippy::too_many_arguments)]
pub fn decode_catalog_matching_v4_charged(
    footer: &Footer,
    version: u16,
    label_dict_bytes: &[u8],
    series_ids_bytes: &[u8],
    series_meta_bytes: &[u8],
    equals: &[(&str, &str)],
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<Vec<SeriesEntryV4>, SegmentError> {
    decode_catalog_selected_v4(
        footer,
        version,
        label_dict_bytes,
        series_ids_bytes,
        series_meta_bytes,
        equals,
        None,
        limits,
        charge,
    )
    .map(|(entries, _)| entries)
}

/// Decodes only the series that hold every `(name, value)` pair of `equals`
/// and whose label set `accepts` holds for, in the order
/// [`decode_catalog_v4`] gives them, and returns with them how many label sets
/// it built. `charge` is used as in [`decode_catalog_matching_v4_charged`]:
/// the records of the returned series' samples are all it admits.
///
/// The pairs narrow the series by dictionary ordinal first. Each series they
/// leave has its label set built once, before the rest of SERIES_META is
/// parsed, and `accepts` is asked about it; the entry of an accepted series
/// takes that label set. So the count is the number of series the pairs leave,
/// and an empty `equals` leaves every series. The pairs are literal
/// containment: PromQL's `a=""` is not the pair `("a", "")` and belongs in
/// `accepts`.
///
/// Every column and block is read and checked for every series, accepted or
/// not, as in [`decode_catalog_matching_v4`]. A label set that does not build
/// fails the decode whichever of the series the pairs leave it belongs to, and
/// it is reported where [`decode_catalog_v4`] reports it, after the errors of
/// SERIES_META. Two checks of [`decode_catalog_v4`] do not cover a series left
/// out: the label set of one the pairs rule out is not built, so a label that
/// is not UTF-8 goes unreported there, and the sum of its runs' sample counts,
/// which only its entry holds, is not taken.
#[allow(clippy::too_many_arguments)]
pub fn decode_catalog_filtered_v4_charged(
    footer: &Footer,
    version: u16,
    label_dict_bytes: &[u8],
    series_ids_bytes: &[u8],
    series_meta_bytes: &[u8],
    equals: &[(&str, &str)],
    accepts: &dyn Fn(&LabelSet) -> bool,
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<(Vec<SeriesEntryV4>, usize), SegmentError> {
    decode_catalog_selected_v4(
        footer,
        version,
        label_dict_bytes,
        series_ids_bytes,
        series_meta_bytes,
        equals,
        Some(accepts),
        limits,
        charge,
    )
}

/// What a selective decode knows of one series before it parses the
/// SERIES_META tail.
enum Selected<'a> {
    /// A pair or the predicate rules the series out.
    No,
    /// The pairs leave the series and there is no predicate: its value
    /// ordinals, from which its label set is built with its entry.
    ByPairs(&'a [u64]),
    /// The predicate accepted this label set.
    ByPredicate(LabelSet),
    /// The label set did not build, so the predicate was not asked. The decode
    /// returns the error once the tail has been checked.
    Failed(SegmentError),
}

/// The one body of [`decode_catalog_matching_v4_charged`], which passes no
/// predicate, and [`decode_catalog_filtered_v4_charged`]. Returns the entries
/// and how many label sets were built.
#[allow(clippy::too_many_arguments)]
fn decode_catalog_selected_v4(
    footer: &Footer,
    version: u16,
    label_dict_bytes: &[u8],
    series_ids_bytes: &[u8],
    series_meta_bytes: &[u8],
    equals: &[(&str, &str)],
    accepts: Option<&dyn Fn(&LabelSet) -> bool>,
    limits: ReaderLimits,
    charge: &mut dyn CatalogCharge,
) -> Result<(Vec<SeriesEntryV4>, usize), SegmentError> {
    let version = admitted_version(version)?;
    let label_dict_section = find_section(footer, section_kind::LABEL_DICT)
        .ok_or(SegmentError::MissingSection("LABEL_DICT"))?;
    let series_ids_section = find_section(footer, section_kind::SERIES_IDS)
        .ok_or(SegmentError::MissingSection("SERIES_IDS"))?;
    let series_meta_section = find_section(footer, section_kind::SERIES_META)
        .ok_or(SegmentError::MissingSection("SERIES_META"))?;

    let dict_bytes = decode_section_bytes(label_dict_section, label_dict_bytes, limits)?;
    let ids_bytes = decode_section_bytes(series_ids_section, series_ids_bytes, limits)?;
    let meta_bytes = decode_section_bytes(series_meta_section, series_meta_bytes, limits)?;

    let dict_index = index_label_dict(&dict_bytes)?;
    let series_ids = parse_series_ids_v2(&ids_bytes)?;
    let series_ids_count = series_ids.len() as u64;

    let mut pos = 0usize;
    let (meta_count, schemas) =
        parse_schema_list_v2(&meta_bytes, &mut pos, &dict_bytes, &dict_index)?;
    check_series_counts_v2(series_ids_count, u64::from(meta_count), footer.series_count)?;
    let run_total = take_u32_le(&meta_bytes, &mut pos)?;

    let find_ordinal = |needle: &str| -> Option<u64> {
        let needle = needle.as_bytes();
        dict_index
            .iter()
            .position(|&(start, len)| {
                dict_bytes
                    .get(start..start + len)
                    .is_some_and(|s| s == needle)
            })
            .map(|i| i as u64)
    };
    let mut matcher_ords: Vec<(u64, u64)> = Vec::with_capacity(equals.len());
    let mut resolvable = true;
    for (name, value) in equals {
        match (find_ordinal(name), find_ordinal(value)) {
            (Some(n), Some(v)) => matcher_ords.push((n, v)),
            _ => {
                resolvable = false;
                break;
            }
        }
    }

    let schema_count = schemas.len() as u32;
    let schema_ref = parse_schema_ref_block_v2(&meta_bytes, &mut pos, meta_count, schema_count)?;

    let schema_plausible: Vec<bool> = if resolvable {
        schemas
            .iter()
            .map(|schema| {
                matcher_ords
                    .iter()
                    .all(|(name_ord, _)| schema.name_ords.contains(name_ord))
            })
            .collect()
    } else {
        vec![false; schemas.len()]
    };

    let value_ord = parse_value_ord_block_selective_v2(
        &meta_bytes,
        &mut pos,
        meta_count,
        &schema_ref,
        &schemas,
        &schema_plausible,
    )?;
    let holds_pairs = |schema: &SchemaMetaV2, vals: &[u64]| {
        matcher_ords.iter().all(|(name_ord, wanted_val_ord)| {
            schema
                .name_ords
                .iter()
                .position(|n| n == name_ord)
                .is_some_and(|j| vals[j] == *wanted_val_ord)
        })
    };
    let mut resolver = DictResolver::new(&dict_bytes, &dict_index);
    let mut label_sets_built = 0usize;
    let mut failed = false;
    let mut selected: Vec<Selected<'_>> = Vec::with_capacity(value_ord.len());
    for (vals, &sref) in value_ord.iter().zip(&schema_ref) {
        let schema = &schemas[sref as usize];
        let vals = vals.as_deref().filter(|vals| holds_pairs(schema, vals));
        selected.push(match (vals, accepts) {
            (Some(vals), None) => Selected::ByPairs(vals),
            // The decode ends in the first failure, so nothing after it is
            // worth building.
            (Some(vals), Some(accepts)) if !failed => {
                label_sets_built += 1;
                match resolve_label_set(&mut resolver, schema, vals) {
                    Ok(labels) if accepts(&labels) => Selected::ByPredicate(labels),
                    Ok(_) => Selected::No,
                    Err(e) => {
                        failed = true;
                        Selected::Failed(e)
                    }
                }
            }
            _ => Selected::No,
        });
    }
    let mut tail = parse_series_meta_tail_v4(
        &meta_bytes,
        &mut pos,
        footer,
        version,
        meta_count,
        run_total,
        &|series| {
            matches!(
                selected[series],
                Selected::ByPairs(_) | Selected::ByPredicate(_)
            )
        },
        limits,
        charge,
    )?;
    check_value_kind_pages_v4(footer, &tail.value_kind, &tail.run_count, &tail.runs)?;

    let mut entries = Vec::new();
    let mut roff = 0usize;
    for (i, selected) in selected.into_iter().enumerate() {
        let run_range = roff..roff + tail.run_count[i] as usize;
        roff = run_range.end;
        let label_set = match selected {
            Selected::No => continue,
            Selected::Failed(e) => return Err(e),
            Selected::ByPredicate(labels) => labels,
            Selected::ByPairs(vals) => {
                label_sets_built += 1;
                resolve_label_set(&mut resolver, &schemas[schema_ref[i] as usize], vals)?
            }
        };
        let run_slice = &tail.runs[run_range.clone()];
        let per_sample_provenance = match tail.per_sample_provenance.as_mut_slice() {
            [] => Vec::new(),
            provenance => take_series_provenance(&mut provenance[run_range])?,
        };

        let mut sample_count: u32 = 0;
        let mut min_ts_ns = i64::MAX;
        let mut max_ts_ns = i64::MIN;
        for r in run_slice {
            sample_count = sample_count
                .checked_add(r.sample_count)
                .ok_or(SegmentError::FieldOverflow)?;
            min_ts_ns = min_ts_ns.min(r.min_ts_ns);
            max_ts_ns = max_ts_ns.max(r.max_ts_ns);
        }

        entries.push(SeriesEntryV4 {
            entry: SeriesEntry {
                series_id: SeriesId(series_ids[i]),
                labels: label_set,
                sample_count,
                min_ts_ns,
                max_ts_ns,
                ts_page: (0, 0),
                val_page: (0, 0),
                value_kind: tail.value_kind[i],
                hist_page: (0, 0),
            },
            runs: run_slice.to_vec(),
            per_sample_provenance,
        });
    }
    Ok((entries, label_sets_built))
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod dict_resolver_tests {
    use super::{DictResolver, dict_str, index_label_dict};
    use crate::error::SegmentError;

    /// Builds a LABEL_DICT payload (`count: u32`, then `len: varint` + bytes
    /// per entry) so tests exercise the same index `dict_str`/`DictResolver`
    /// consume. `entries` are raw bytes so an invalid-UTF-8 entry can be
    /// planted directly.
    fn build_dict(entries: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for e in entries {
            // single-byte varint length (all test entries are short)
            assert!(e.len() < 0x80);
            out.push(e.len() as u8);
            out.extend_from_slice(e);
        }
        out
    }

    #[test]
    fn resolver_matches_dict_str_for_valid_ordinals() {
        let dict = build_dict(&[b"__name__", b"region", b"us-east"]);
        let index = index_label_dict(&dict).expect("index");
        let mut resolver = DictResolver::new(&dict, &index);
        for ord in [0u64, 1, 2, 1, 0, 2] {
            // Repeated ordinals exercise the cache; every hit must equal the
            // uncached dict_str result.
            assert_eq!(
                resolver.get(ord).expect("resolve"),
                dict_str(&dict, &index, ord).expect("dict_str"),
            );
        }
    }

    #[test]
    fn resolver_reports_bad_ordinal_out_of_range() {
        let dict = build_dict(&[b"__name__"]);
        let index = index_label_dict(&dict).expect("index");
        let mut resolver = DictResolver::new(&dict, &index);
        assert!(matches!(resolver.get(5), Err(SegmentError::BadOrdinal(5))));
    }

    #[test]
    fn resolver_reports_bad_utf8_only_when_referenced() {
        // Ordinal 1 is invalid UTF-8; ordinal 0 is valid. A resolver that
        // only ever touches ordinal 0 must never surface the bad entry,
        // matching the deferred-validation contract dict_str provides.
        let dict = build_dict(&[b"ok", &[0xff, 0xfe]]);
        let index = index_label_dict(&dict).expect("index");
        let mut resolver = DictResolver::new(&dict, &index);
        assert_eq!(resolver.get(0).expect("valid"), "ok");
        assert!(matches!(resolver.get(1), Err(SegmentError::BadUtf8)));
    }

    #[test]
    fn resolver_caches_first_success_across_repeats() {
        // A second get of a valid ordinal returns the same bytes (cache hit
        // path), and a valid ordinal resolved after a bad one still works:
        // the bad-ordinal error is per-call, it does not poison the cache.
        let dict = build_dict(&[b"a", b"bb"]);
        let index = index_label_dict(&dict).expect("index");
        let mut resolver = DictResolver::new(&dict, &index);
        assert_eq!(resolver.get(1).expect("first"), "bb");
        assert!(matches!(resolver.get(9), Err(SegmentError::BadOrdinal(9))));
        assert_eq!(resolver.get(1).expect("cached"), "bb");
        assert_eq!(resolver.get(0).expect("other"), "a");
    }

    #[test]
    fn index_rejects_adjacent_duplicate_string() {
        let dict = build_dict(&[b"__name__", b"dup", b"dup"]);
        assert!(matches!(
            index_label_dict(&dict),
            Err(SegmentError::DuplicateDictString)
        ));
    }

    #[test]
    fn index_rejects_non_adjacent_duplicate_string() {
        // LABEL_DICT ordering is not a contract (docs/segment-format.md), so
        // the duplicate check must not assume the two occurrences are
        // adjacent.
        let dict = build_dict(&[b"__name__", b"dup", b"other", b"dup"]);
        assert!(matches!(
            index_label_dict(&dict),
            Err(SegmentError::DuplicateDictString)
        ));
    }

    #[test]
    fn index_accepts_distinct_strings() {
        let dict = build_dict(&[b"__name__", b"a", b"b", b"c"]);
        assert!(index_label_dict(&dict).is_ok());
    }

    /// Before `index_label_dict` rejected duplicates, the
    /// matcher-resolution path (byte-equal search over the raw dictionary,
    /// first occurrence wins) and the decode-then-select path (resolve a
    /// series' stored ordinal, then compare the resulting string) disagreed
    /// whenever the same string lived at two ordinals. This reconstructs
    /// that pre-fix disagreement directly (bypassing the new check, which
    /// this test also confirms fires) to document exactly why a duplicate
    /// must be rejected at the dictionary level rather than left to the two
    /// call sites to reconcile independently.
    #[test]
    fn duplicate_dict_string_would_desync_matcher_and_resolve_paths() {
        let dict = build_dict(&[b"__name__", b"dup", b"other", b"dup"]);

        assert!(matches!(
            index_label_dict(&dict),
            Err(SegmentError::DuplicateDictString)
        ));

        // Reconstruct the index the old, unchecked `index_label_dict` would
        // have produced, to compare the two resolution strategies directly.
        fn index_unchecked(bytes: &[u8]) -> Vec<(usize, usize)> {
            let count = u32::from_le_bytes(bytes[0..4].try_into().expect("4 bytes"));
            let mut pos = 4usize;
            let mut out = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let len = bytes[pos] as usize; // single-byte varint, test-only
                pos += 1;
                out.push((pos, len));
                pos += len;
            }
            out
        }
        let index = index_unchecked(&dict);

        // Matcher-resolution path: byte-equal search, first occurrence wins.
        let find_ordinal = |needle: &str| -> Option<u64> {
            index
                .iter()
                .position(|&(start, len)| &dict[start..start + len] == needle.as_bytes())
                .map(|i| i as u64)
        };
        let matcher_ord = find_ordinal("dup").expect("dup present");
        assert_eq!(
            matcher_ord, 1,
            "matcher path finds only the first occurrence"
        );

        // Decode-then-select path: a series that actually stored ordinal 3
        // resolves to the byte-identical string.
        let mut resolver = DictResolver::new(&dict, &index);
        let series_value_ord = 3u64;
        assert_eq!(resolver.get(series_value_ord).expect("resolves"), "dup");

        // The two paths disagree: decode-then-select would match this
        // series on string equality, but the matcher path's ordinal
        // equality check (series_value_ord == matcher_ord) rejects it.
        assert_ne!(series_value_ord, matcher_ord);
    }
}

#[cfg(test)]
mod provenance_selection_tests;

/// Corrupt- and truncated-input coverage for the per-sample provenance
/// extension parser (ADR-0092 decision 1): every malformed shape must yield a
/// typed [`SegmentError`], never a panic and never a wrong key.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod provenance_extension_tests {
    use super::{SampleProvenance, take_encoded_i64_block, take_series_provenance};
    use crate::catalog_charge::Uncharged;
    use crate::error::SegmentError;
    use crate::reader::ReaderLimits;
    use crate::varint::write_uvarint;
    use ravel_proto::segment::v1::Footer;

    /// One `encode_i64` column block: `block_len` varint, then the `Enc` tag
    /// byte, then the codec payload -- the exact shape `push_encoded_i64_block`
    /// writes and `take_encoded_i64_block` reads.
    fn encoded_block(values: &[i64]) -> Vec<u8> {
        let (enc, bytes) = ravel_codec::encoding::encode_i64(values);
        let mut out = Vec::new();
        write_uvarint(&mut out, (1 + bytes.len()) as u64);
        out.push(enc.to_u8());
        out.extend_from_slice(&bytes);
        out
    }

    fn footer(base_created_unix_ns: i64) -> Footer {
        Footer {
            base_created_unix_ns,
            ..Default::default()
        }
    }

    /// The parser keeping every run, in the form a catalog entry carries.
    fn parse_provenance_extension(
        meta: &[u8],
        pos: &mut usize,
        footer: &Footer,
        sample_count: &[u32],
        limits: ReaderLimits,
        charge: &mut dyn crate::CatalogCharge,
    ) -> Result<Vec<Option<Vec<SampleProvenance>>>, SegmentError> {
        let keep = std::iter::repeat(true);
        super::parse_provenance_extension(meta, pos, footer, sample_count, keep, limits, charge)
            .and_then(|mut runs| take_series_provenance(&mut runs))
    }

    #[test]
    fn valid_extension_round_trips() {
        // Two runs: the first flagged (2 samples), the second unflagged.
        let sample_count = [2u32, 1];
        let mut meta = encoded_block(&[1, 0]); // presence
        meta.extend(encoded_block(&[5, 6])); // created delta (base 100 -> 105, 106)
        meta.extend(encoded_block(&[7, 8])); // epoch
        meta.extend(encoded_block(&[9, 10])); // seq
        meta.extend(encoded_block(&[0, 1])); // in-page index

        let mut pos = 0usize;
        let out = parse_provenance_extension(
            &meta,
            &mut pos,
            &footer(100),
            &sample_count,
            ReaderLimits::default(),
            &mut Uncharged,
        )
        .expect("valid extension parses");
        assert_eq!(pos, meta.len(), "parser consumes exactly the extension");
        assert_eq!(out.len(), 2);
        assert_eq!(
            out[0],
            Some(vec![
                SampleProvenance {
                    created_unix_ns: 105,
                    writer_epoch: 7,
                    writer_seq: 9,
                    in_page_index: 0,
                },
                SampleProvenance {
                    created_unix_ns: 106,
                    writer_epoch: 8,
                    writer_seq: 10,
                    in_page_index: 1,
                },
            ])
        );
        assert_eq!(out[1], None);
    }

    /// Records every admit and release, refusing admits past `limit`, with
    /// the number of `encode_i64` column blocks decoded when it happened.
    struct Ledger {
        limit: u64,
        held: u64,
        events: Vec<(&'static str, u64)>,
        blocks_decoded_at: Vec<u64>,
    }

    impl Ledger {
        fn new(limit: u64) -> Self {
            super::decode_counter::reset();
            Self {
                limit,
                held: 0,
                events: Vec::new(),
                blocks_decoded_at: Vec::new(),
            }
        }

        fn record(&mut self, event: &'static str, bytes: u64) {
            self.events.push((event, bytes));
            self.blocks_decoded_at
                .push(super::decode_counter::i64_block_decodes());
        }
    }

    impl crate::CatalogCharge for Ledger {
        fn admit(&mut self, bytes: u64) -> bool {
            if self.held + bytes > self.limit {
                self.record("refused", bytes);
                return false;
            }
            self.held += bytes;
            self.record("admit", bytes);
            true
        }

        fn release(&mut self, bytes: u64) {
            self.held -= bytes;
            self.record("release", bytes);
        }
    }

    fn two_flagged_samples() -> (Vec<u8>, [u32; 2]) {
        let mut meta = encoded_block(&[1, 0]);
        meta.extend(encoded_block(&[5, 6]));
        meta.extend(encoded_block(&[7, 8]));
        meta.extend(encoded_block(&[9, 10]));
        meta.extend(encoded_block(&[0, 1]));
        (meta, [2, 1])
    }

    /// Issue #4118: the records are admitted before they are allocated, and
    /// left admitted for the tail that holds them. The admit sees only the
    /// presence column decoded, so an admit moved after the first column, which
    /// allocates the records, fails here.
    #[test]
    fn the_extension_admits_its_decode_before_allocating_it() {
        let (meta, sample_count) = two_flagged_samples();
        let mut ledger = Ledger::new(u64::MAX);
        let mut pos = 0usize;
        let out = parse_provenance_extension(
            &meta,
            &mut pos,
            &footer(100),
            &sample_count,
            ReaderLimits::default(),
            &mut ledger,
        )
        .expect("valid extension parses");
        let structs = 2 * crate::SAMPLE_PROVENANCE_BYTES;
        assert_eq!(crate::PROVENANCE_COLUMN_BYTES_PER_SAMPLE, 64);
        assert_eq!(crate::SAMPLE_PROVENANCE_BYTES, 32);
        assert_eq!(ledger.events, vec![("admit", structs)]);
        assert_eq!(ledger.blocks_decoded_at, vec![1]);
        assert_eq!(ledger.held, structs);
        assert_eq!(crate::catalog_charge::provenance_bytes(&out), structs);
    }

    /// A refused admit is the typed refusal, before any column is decoded:
    /// the cursor has not moved past the presence column.
    #[test]
    fn a_refused_admit_stops_the_extension_before_its_columns() {
        let (meta, sample_count) = two_flagged_samples();
        let presence_len = encoded_block(&[1, 0]).len();
        for limit in [0, 2 * crate::SAMPLE_PROVENANCE_BYTES - 1] {
            let mut ledger = Ledger::new(limit);
            let mut pos = 0usize;
            let err = parse_provenance_extension(
                &meta,
                &mut pos,
                &footer(100),
                &sample_count,
                ReaderLimits::default(),
                &mut ledger,
            )
            .expect_err("the ledger refuses");
            assert_eq!(err, SegmentError::CatalogChargeRefused, "limit {limit}");
            assert_eq!(pos, presence_len, "limit {limit}: no column was read");
            assert_eq!(ledger.events.last().map(|e| e.0), Some("refused"));
        }
    }

    #[test]
    fn presence_value_out_of_range_is_typed() {
        let meta = encoded_block(&[2]); // presence value 2 is neither 0 nor 1
        let mut pos = 0usize;
        let err = parse_provenance_extension(
            &meta,
            &mut pos,
            &footer(0),
            &[3u32],
            ReaderLimits::default(),
            &mut Uncharged,
        )
        .expect_err("presence 2 must be rejected");
        assert!(matches!(err, SegmentError::InvalidProvenancePresence(2)));
    }

    #[test]
    fn all_zero_presence_is_typed() {
        let meta = encoded_block(&[0]); // extension present but no run flagged
        let mut pos = 0usize;
        let err = parse_provenance_extension(
            &meta,
            &mut pos,
            &footer(0),
            &[3u32],
            ReaderLimits::default(),
            &mut Uncharged,
        )
        .expect_err("all-zero presence must be rejected");
        assert!(matches!(err, SegmentError::EmptyProvenanceExtension));
    }

    #[test]
    fn truncated_columns_are_typed() {
        // presence flags one run of 3 samples, but only three of the four
        // columns follow: the missing fourth block truncates.
        let sample_count = [3u32];
        let mut meta = encoded_block(&[1]);
        meta.extend(encoded_block(&[0, 0, 0]));
        meta.extend(encoded_block(&[0, 0, 0]));
        meta.extend(encoded_block(&[0, 0, 0]));
        let mut pos = 0usize;
        let err = parse_provenance_extension(
            &meta,
            &mut pos,
            &footer(0),
            &sample_count,
            ReaderLimits::default(),
            &mut Uncharged,
        )
        .expect_err("a missing column must be a typed error");
        // A typed SegmentError, never a panic (the assert above proves no
        // panic; this pins the shape as a structural corruption error).
        assert!(matches!(
            err,
            SegmentError::Truncated | SegmentError::SectionOutOfBounds | SegmentError::BadBlockLen
        ));
    }

    #[test]
    fn bad_enc_tag_is_typed() {
        let mut meta = encoded_block(&[1]); // presence: one flagged run
        // A hand-built column block whose Enc tag byte (0) is invalid.
        let mut bad = Vec::new();
        write_uvarint(&mut bad, 1); // block_len = 1 (just the tag)
        bad.push(0u8); // invalid Enc tag
        meta.extend(bad);
        let mut pos = 0usize;
        let err = parse_provenance_extension(
            &meta,
            &mut pos,
            &footer(0),
            &[1u32],
            ReaderLimits::default(),
            &mut Uncharged,
        )
        .expect_err("invalid enc tag must be rejected");
        assert!(matches!(err, SegmentError::ProvenanceColumnCodec(_)));
    }

    #[test]
    fn negative_in_page_index_is_typed() {
        let sample_count = [1u32];
        let mut meta = encoded_block(&[1]);
        meta.extend(encoded_block(&[0])); // created delta
        meta.extend(encoded_block(&[0])); // epoch
        meta.extend(encoded_block(&[0])); // seq
        meta.extend(encoded_block(&[-1])); // in-page index cannot be negative
        let mut pos = 0usize;
        let err = parse_provenance_extension(
            &meta,
            &mut pos,
            &footer(0),
            &sample_count,
            ReaderLimits::default(),
            &mut Uncharged,
        )
        .expect_err("negative in-page index must be rejected");
        assert!(matches!(err, SegmentError::FieldOverflow));
    }

    #[test]
    fn empty_block_body_is_typed() {
        let mut meta = Vec::new();
        write_uvarint(&mut meta, 0); // block_len = 0: no room for the Enc tag
        let mut pos = 0usize;
        let err = take_encoded_i64_block(&meta, &mut pos, 1)
            .expect_err("an empty column block has no Enc tag");
        assert!(matches!(err, SegmentError::ProvenanceColumnCodec(_)));
    }

    fn skip(meta: &[u8], sample_count: &[u64]) -> (Result<(), SegmentError>, usize, u64) {
        super::decode_counter::reset();
        let mut pos = 0usize;
        let result = super::skip_provenance_extension(meta, &mut pos, sample_count.iter().copied());
        (result, pos, super::decode_counter::i64_block_decodes())
    }

    /// The skip consumes exactly the extension the parser consumes, decoding
    /// the presence column and none of the four sample-major columns.
    ///
    /// FLIP: decoding the columns in the skip (`take_encoded_i64_block` in
    /// place of `take_block` in its column loop) reads 5 blocks here.
    #[test]
    fn the_skip_passes_over_the_columns_without_decoding_them() {
        let (meta, _) = two_flagged_samples();
        let (result, pos, decoded) = skip(&meta, &[2, 1]);
        assert_eq!(result, Ok(()));
        assert_eq!(pos, meta.len(), "the skip ends where the extension ends");
        assert_eq!(decoded, 1, "only the presence column is decoded");
    }

    /// What the skip can see without a column decode is rejected with the
    /// parser's own typed error: a bad presence value, an all-zero presence
    /// column, a missing column and a bad `Enc` tag.
    #[test]
    fn the_skip_rejects_what_it_can_see_with_the_parsers_errors() {
        let (result, ..) = skip(&encoded_block(&[2]), &[3]);
        assert_eq!(result, Err(SegmentError::InvalidProvenancePresence(2)));

        let (result, ..) = skip(&encoded_block(&[0]), &[3]);
        assert_eq!(result, Err(SegmentError::EmptyProvenanceExtension));

        let mut truncated = encoded_block(&[1]);
        for _ in 0..3 {
            truncated.extend(encoded_block(&[0, 0, 0]));
        }
        let (result, ..) = skip(&truncated, &[3]);
        assert!(
            matches!(
                result,
                Err(SegmentError::Truncated
                    | SegmentError::SectionOutOfBounds
                    | SegmentError::BadBlockLen)
            ),
            "{result:?}"
        );

        for tag_block in [vec![1u8, 0u8], vec![0u8]] {
            let mut bad_tag = encoded_block(&[1]);
            bad_tag.extend(tag_block);
            let (result, ..) = skip(&bad_tag, &[1]);
            assert!(
                matches!(result, Err(SegmentError::ProvenanceColumnCodec(_))),
                "{result:?}"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod zstd_section_tests {
    use ravel_proto::segment::v1::Section;

    use super::decode_section_bytes;
    use crate::error::SegmentError;
    use crate::format::{ReaderLimits, compression, section_kind};

    fn zstd_section(raw: &[u8]) -> (Section, Vec<u8>) {
        let stored = zstd::bulk::compress(raw, 3).expect("compress");
        let section = Section {
            kind: section_kind::SERIES_META,
            offset: 0,
            len: stored.len() as u64,
            crc32c: crc32c::crc32c(&stored),
            comp: compression::ZSTD,
            uncompressed_len: raw.len() as u64,
        };
        (section, stored)
    }

    fn raw(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| ((i / 3) as u8).wrapping_add(seed))
            .collect()
    }

    #[test]
    fn consecutive_sections_of_different_sizes_decode_exactly() {
        let limits = ReaderLimits::default();
        let (small, big, mid) = (raw(700, 1), raw(80_000, 2), raw(5_000, 3));
        for want in [&small, &big, &small, &mid] {
            let (section, stored) = zstd_section(want);
            let got = decode_section_bytes(&section, &stored, limits).expect("decode");
            assert_eq!(&got, want);
        }
    }

    #[test]
    fn truncated_or_corrupt_frame_is_a_typed_error_and_context_recovers() {
        let limits = ReaderLimits::default();
        let data = raw(30_000, 4);
        let (section, stored) = zstd_section(&data);
        assert_eq!(
            decode_section_bytes(&section, &stored, limits).expect("warm"),
            data
        );

        // Truncated frame with a crc and length that agree with it, so only
        // the decompressor can reject it.
        let cut = &stored[..stored.len() / 2];
        let truncated = Section {
            len: cut.len() as u64,
            crc32c: crc32c::crc32c(cut),
            ..section
        };
        assert!(matches!(
            decode_section_bytes(&truncated, cut, limits),
            Err(SegmentError::Decompress(_))
        ));

        let mut bad = stored.clone();
        bad[0] ^= 0xff;
        let corrupt = Section {
            crc32c: crc32c::crc32c(&bad),
            ..section
        };
        assert!(matches!(
            decode_section_bytes(&corrupt, &bad, limits),
            Err(SegmentError::Decompress(_))
        ));

        assert_eq!(
            decode_section_bytes(&section, &stored, limits).expect("after errors"),
            data
        );
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod hist_heap_bound_tests {
    use super::{decode_histogram_record, hist_page_heap_bound, page_payload_len};
    use crate::error::SegmentError;
    use crate::format::{page_comp, page_enc};
    use crate::histogram::{
        HistogramCounts, HistogramSpan, HistogramValue, ResetHint, encode_histogram_record_into,
    };

    fn int_value(spans: &[HistogramSpan], counts: Vec<u64>) -> HistogramValue {
        HistogramValue {
            scale: 0,
            zero_threshold: 0.0,
            sum: None,
            custom_values: None,
            positive_spans: spans.to_vec(),
            negative_spans: Vec::new(),
            counts: HistogramCounts::Int {
                zero_count: 0,
                count: counts.iter().sum(),
                positive: counts,
                negative: Vec::new(),
            },
            reset_hint: ResetHint::Unknown,
        }
    }

    /// The heap bytes `value`'s vectors actually allocated.
    fn allocated_heap(value: &HistogramValue) -> u64 {
        let counts = match &value.counts {
            HistogramCounts::Int {
                positive, negative, ..
            } => (positive.capacity() + negative.capacity()) * 8,
            HistogramCounts::Float {
                positive, negative, ..
            } => (positive.capacity() + negative.capacity()) * 8,
        };
        let spans = (value.positive_spans.capacity() + value.negative_spans.capacity())
            * std::mem::size_of::<HistogramSpan>();
        let custom = value.custom_values.as_ref().map_or(0, |c| c.capacity() * 8);
        (counts + spans + custom) as u64
    }

    fn span(offset: i32, length: u32) -> HistogramSpan {
        HistogramSpan { offset, length }
    }

    /// Decodes every record of `payload`, returning the heap they allocated.
    fn decode_all(payload: &[u8], n: usize) -> u64 {
        let mut pos = 0;
        let mut heap = 0;
        for _ in 0..n {
            let value = decode_histogram_record(payload, &mut pos).expect("record decodes");
            heap += allocated_heap(&value);
        }
        assert_eq!(pos, payload.len());
        heap
    }

    /// The bound's two constants are exact: a record with no buckets is 14
    /// bytes and allocates nothing, and each zero-valued integer bucket adds
    /// one payload byte and 8 heap bytes, so the bound's only slack is the
    /// 8 bytes per span (2 bytes encoded, 8 held, charged 16) while its
    /// length is a one-byte varint.
    #[test]
    fn the_bound_is_tight_for_integer_buckets() {
        assert_eq!(std::mem::size_of::<HistogramSpan>(), 8);
        let mut payload = Vec::new();
        encode_histogram_record_into(&mut payload, &int_value(&[], Vec::new())).expect("encodes");
        assert_eq!(payload.len(), 14);
        assert_eq!(decode_all(&payload, 1), 0);
        assert_eq!(hist_page_heap_bound(payload.len() as u64, 1), 0);

        for buckets in [1u32, 7, 127] {
            let mut payload = Vec::new();
            let value = int_value(&[span(0, buckets)], vec![0; buckets as usize]);
            encode_histogram_record_into(&mut payload, &value).expect("encodes");
            let heap = decode_all(&payload, 1);
            assert_eq!(heap, 8 + 8 * u64::from(buckets), "{buckets} buckets");
            assert_eq!(
                hist_page_heap_bound(payload.len() as u64, 1),
                heap + 8,
                "{buckets} buckets"
            );
        }
    }

    /// Every record shape stays within the bound, summed over a page: float
    /// counts, both sides, custom bounds, a sum and multi-byte varints.
    #[test]
    fn every_record_shape_stays_within_the_bound() {
        let float = HistogramValue {
            scale: 3,
            zero_threshold: 1e-9,
            sum: Some(12.5),
            custom_values: None,
            positive_spans: vec![span(-2, 2), span(3, 1)],
            negative_spans: vec![span(0, 2)],
            counts: HistogramCounts::Float {
                zero_count: 1.0,
                count: 10.0,
                positive: vec![1.0, 2.0, 3.0],
                negative: vec![1.5, 1.5],
            },
            reset_hint: ResetHint::No,
        };
        let custom = HistogramValue {
            scale: -53,
            custom_values: Some(vec![0.5, 1.0, 2.0]),
            ..int_value(&[span(0, 3)], vec![300, 70_000, 1])
        };
        let wide = int_value(
            &[span(1000, 40), span(-7, 9)],
            (0..49).map(|i| i * 1_000_003).collect(),
        );
        let values = [float, custom, wide, int_value(&[], Vec::new())];
        let mut payload = Vec::new();
        for value in &values {
            encode_histogram_record_into(&mut payload, value).expect("encodes");
        }
        let heap = decode_all(&payload, values.len());
        assert!(heap > 0);
        let bound = hist_page_heap_bound(payload.len() as u64, values.len() as u32);
        assert!(heap <= bound, "heap {heap} over bound {bound}");
    }

    #[test]
    fn the_payload_length_comes_from_the_header_or_the_lz4_prefix() {
        let mut none = vec![page_enc::HIST_SPANS, page_comp::NONE, 0, 0, 0, 0];
        none.extend_from_slice(&[7; 33]);
        assert_eq!(page_payload_len(&none), Ok(33));

        let mut lz4 = vec![page_enc::HIST_SPANS, page_comp::LZ4, 0, 0, 0, 0];
        lz4.extend_from_slice(&5000u32.to_le_bytes());
        lz4.extend_from_slice(&[1, 2, 3]);
        assert_eq!(page_payload_len(&lz4), Ok(5000));

        assert_eq!(
            page_payload_len(&lz4[..8]),
            Err(SegmentError::Truncated),
            "an LZ4 page without its whole prefix"
        );
        assert_eq!(page_payload_len(&none[..5]), Err(SegmentError::Truncated));
        let mut unknown = none.clone();
        unknown[1] = 0xEE;
        assert_eq!(
            page_payload_len(&unknown),
            Err(SegmentError::InvalidCompression(0xEE))
        );
    }
}

/// H6 (ADR-4233 decision 4): a section kind this build does not recognize is
/// skipped, not rejected, and its kind id is reported on the opened object
/// rather than silently dropped.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use prost::Message;

    use super::*;
    use crate::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput, decode_catalog_v5};

    /// A section kind id no `section_kind` constant names: real objects this
    /// build writes never carry it.
    const UNKNOWN_KIND: u32 = 0xFEED_0001;

    fn written_object() -> Vec<u8> {
        let labels = LabelSet::new(vec![Label {
            name: ravel_types::METRIC_NAME_LABEL.to_string(),
            value: "h6_unknown_kind".to_string(),
        }])
        .expect("labels");
        let samples = (0..16)
            .map(|i| ravel_types::Sample {
                ts_ns: 1_700_000_000_000_000_000 + i as i64 * 15_000_000_000,
                value: i as f64,
            })
            .collect();
        let written = SegmentWriter::write(
            vec![SeriesInput {
                series_id: SeriesId([0x11; 16]),
                labels,
                samples,
            }],
            SegmentIdentity {
                tenant_hash: [0x22; 16],
                shard: 0,
                writer_id: "h6-unknown-kind".to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            },
            IngestBounds {
                min_ingest_ts_ns: 0,
                max_ingest_ts_ns: 100_000,
            },
        )
        .expect("write object");
        written.bytes.to_vec()
    }

    /// Splices one extra section of kind `UNKNOWN_KIND` into `obj`'s
    /// directory, its bytes stored raw (uncompressed) past the last real
    /// section, and re-seals the footer and trailer crcs so the result opens
    /// as a well-formed object with one more, unrecognized, section.
    fn with_unknown_section(obj: &[u8], payload: &[u8]) -> Vec<u8> {
        let loc = open_from_full(obj, ReaderLimits::default()).expect("open original");
        let mut footer = loc.footer.clone();
        let mut out = obj[..loc.footer_offset as usize].to_vec();
        out.extend_from_slice(payload);
        footer.sections.push(Section {
            kind: UNKNOWN_KIND,
            offset: loc.footer_offset,
            len: payload.len() as u64,
            crc32c: crc32c::crc32c(payload),
            comp: compression::NONE,
            uncompressed_len: payload.len() as u64,
        });

        let footer_bytes = footer.encode_to_vec();
        let footer_len = footer_bytes.len() as u32;
        out.extend_from_slice(&footer_bytes);
        let trailer = &obj[loc.trailer_offset as usize..];
        let (version, tail) = (&trailer[8..10], &trailer[10..16]);
        let mut crc = crc32c::crc32c(&footer_bytes);
        crc = crc32c::crc32c_append(crc, &footer_len.to_le_bytes());
        crc = crc32c::crc32c_append(crc, version);
        crc = crc32c::crc32c_append(crc, tail);
        out.extend_from_slice(&footer_len.to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(version);
        out.extend_from_slice(tail);
        out
    }

    #[test]
    fn unknown_section_kind_is_reported() {
        let obj = written_object();
        let before = open_from_full(&obj, ReaderLimits::default()).expect("open before splice");
        assert_eq!(
            before.unknown_section_kinds,
            Vec::<u32>::new(),
            "an object this build wrote reports no unknown kinds"
        );

        let spliced = with_unknown_section(&obj, b"opaque future-section bytes");
        let after = open_from_full(&spliced, ReaderLimits::default()).expect("open spliced");
        assert_eq!(after.unknown_section_kinds, vec![UNKNOWN_KIND]);

        // Data still decodes correctly: the unknown section is skipped, not
        // mistaken for a known one, and every known section is unaffected.
        let before_entries = decode_catalog_v5(
            &before.footer,
            before.version,
            &obj,
            ReaderLimits::default(),
        )
        .expect("catalog");
        let after_entries = decode_catalog_v5(
            &after.footer,
            after.version,
            &spliced,
            ReaderLimits::default(),
        )
        .expect("catalog");
        assert_eq!(before_entries.len(), after_entries.len());
        assert_eq!(before_entries[0].runs, after_entries[0].runs);
    }

    /// Rules out an implementation that always reports an empty list
    /// regardless of what the directory holds: a second, distinct unknown
    /// kind is reported too, and the list is sorted and deduplicated.
    #[test]
    fn multiple_unknown_kinds_are_all_reported_sorted_and_deduped() {
        let obj = written_object();
        let loc = open_from_full(&obj, ReaderLimits::default()).expect("open");
        let mut footer = loc.footer.clone();
        let mut out = obj[..loc.footer_offset as usize].to_vec();
        let kinds = [
            UNKNOWN_KIND + 2,
            UNKNOWN_KIND,
            UNKNOWN_KIND + 2,
            UNKNOWN_KIND + 1,
        ];
        for kind in kinds {
            let payload = format!("payload for {kind}").into_bytes();
            footer.sections.push(Section {
                kind,
                offset: out.len() as u64,
                len: payload.len() as u64,
                crc32c: crc32c::crc32c(&payload),
                comp: compression::NONE,
                uncompressed_len: payload.len() as u64,
            });
            out.extend_from_slice(&payload);
        }
        let footer_bytes = footer.encode_to_vec();
        let footer_len = footer_bytes.len() as u32;
        out.extend_from_slice(&footer_bytes);
        let trailer = &obj[loc.trailer_offset as usize..];
        let (version, tail) = (&trailer[8..10], &trailer[10..16]);
        let mut crc = crc32c::crc32c(&footer_bytes);
        crc = crc32c::crc32c_append(crc, &footer_len.to_le_bytes());
        crc = crc32c::crc32c_append(crc, version);
        crc = crc32c::crc32c_append(crc, tail);
        out.extend_from_slice(&footer_len.to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(version);
        out.extend_from_slice(tail);

        let after = open_from_full(&out, ReaderLimits::default()).expect("open spliced");
        assert_eq!(
            after.unknown_section_kinds,
            vec![UNKNOWN_KIND, UNKNOWN_KIND + 1, UNKNOWN_KIND + 2]
        );
    }
}

#[cfg(test)]
mod live_bound_tests {
    use proptest::prelude::*;

    use super::*;

    fn limits(cap: u64) -> ReaderLimits {
        ReaderLimits {
            max_section_uncompressed_bytes: cap,
            ..ReaderLimits::default()
        }
    }

    #[test]
    fn default_limits_give_the_documented_bounds() {
        assert_eq!(PROVENANCE_LIVE_BYTES_PER_SAMPLE, 64);
        assert_eq!(max_provenance_samples(ReaderLimits::default()), 16_777_216);
        assert_eq!(RUN_LIVE_BYTES_DENSE, 236);
        assert_eq!(RUN_LIVE_BYTES_CHUNK, 240);
        assert_eq!(max_run_total(ReaderLimits::default()), 4_473_924);
    }

    proptest! {
        /// `max_provenance_samples` is the largest flagged-sample total the
        /// provenance live-budget check accepts: the bound passes, one more
        /// is refused.
        #[test]
        fn provenance_bound_is_the_largest_accepted_total(cap in 0u64..(1u64 << 40)) {
            let l = limits(cap);
            let bound = max_provenance_samples(l);
            prop_assert!(check_provenance_live_budget(bound, l).is_ok());
            let over = check_provenance_live_budget(bound + 1, l);
            prop_assert!(
                matches!(over, Err(SegmentError::ProvenanceLiveBudgetExceeded { .. })),
                "bound + 1 accepted at cap {cap}: {over:?}"
            );
        }

        /// `max_run_total` is accepted by both catalog paths' run-total check,
        /// and one more run is refused by the chunk-frame check, the stricter
        /// of the two.
        #[test]
        fn run_bound_is_the_largest_total_both_paths_accept(cap in 0u64..(1u64 << 40)) {
            let l = limits(cap);
            let bound = max_run_total(l);
            prop_assert!(check_run_total_live_budget(bound, RUN_LIVE_BYTES_DENSE, l).is_ok());
            prop_assert!(check_run_total_live_budget(bound, RUN_LIVE_BYTES_CHUNK, l).is_ok());
            let over = check_run_total_live_budget(bound + 1, RUN_LIVE_BYTES_CHUNK, l);
            prop_assert!(
                matches!(over, Err(SegmentError::RunTotalLiveBudgetExceeded { .. })),
                "bound + 1 accepted at cap {cap}: {over:?}"
            );
        }
    }
}
