//! The derived-index container (`didx`) and its first kind, the count index,
//! of docs/adrs/5255-persistent-count-index.md decisions 3 and 4. The
//! normative layout is docs/catalog-and-mvcc.md, "Derived-index objects".
//!
//! [`encode_count_index`] turns one output's [`CountIndexOutput`] into the
//! bytes of a `.cidx` object. A reader works on the ranges it fetches:
//! [`parse_tail`] on a read of the object's last [`TAIL_READ_BYTES`] (or the
//! whole object when smaller), then [`ParsedTail::lookup_term`] on the one
//! DICT block [`ParsedTail::dict_block_for`] names, then
//! [`ParsedTail::decode_payload`] on the one payload the entry names. Every
//! byte each of them interprets, other than the two magics, is under a crc32c
//! checked on that range; a mismatch is [`DidxError::Corrupt`] naming the
//! section. In an object whose crcs pass, an unknown container version, kind,
//! grammar version, binding kind, column, token class or tokenizer
//! identifier is [`DidxError::Incompatible`].
//!
//! [`parse_tail`] decides the container version and kind from framing that
//! every later container version must keep, and checks nothing else first:
//!
//! - the 16-byte trailer at the object's end: `prefix_offset` u64,
//!   `trailer_crc32c` u32 over `prefix_offset`, then `RDXT`;
//! - at `prefix_offset`, a 24-byte prefix whose bytes 0..4 are `RDX1`, byte 4
//!   the container version, byte 5 the kind, bytes 8..12 `header_len` u32
//!   and bytes 16..20 `header_crc32c` u32, covering prefix bytes 0..16 and
//!   the header;
//! - the header right after the prefix, ending at or before the trailer;
//! - the prefix, header and anything after them before the trailer span at
//!   most [`MAX_NEED_MORE_BYTES`], so a prefix outside the bytes given costs
//!   one bounded read.
//!
//! Prefix bytes 6..8, 12..16 and 20..24, and everything outside the trailer,
//! the prefix and the header, belong to the container version. Within
//! container version 1, kind 1 decides its META grammar version from rules
//! every later grammar version of kind 1 must keep: the directory holds
//! exactly one entry of kind 5 (META), its range lies before the prefix and
//! starts at most [`MAX_NEED_MORE_BYTES`] before it, and its first two bytes
//! are the grammar version u16, under the entry's crc32c. Only once the
//! container version, kind and grammar version are known does the parse
//! decode the header and check its fields, kind 1's directory shape and the
//! sections.
//!
//! Compaction's publish step writes it (`ravel-maintain`, #5268) and
//! `ravel_query::count_index_read` reads it (#5267).

use std::fmt;
use std::ops::Range;

use prost::Message;
use ravel_proto::catalog::v1::{
    DerivedIndexBindingKind, DerivedIndexHeader, DerivedIndexTokenClass,
};

use crate::count_index::{CI_CAP, CI_DIVISOR, CountIndexOutput, CountStream, IndexedTerm};
use crate::tokenizer::{TOKEN_MAX_BYTES, TOKENIZER_ID};
use crate::varint::{get_uvarint, put_uvarint};

/// Magic at the start of the prefix.
pub const MAGIC: [u8; 4] = *b"RDX1";
/// Magic at the end of the trailer.
pub const TRAILER_MAGIC: [u8; 4] = *b"RDXT";
/// The one container version this build reads and writes.
pub const CONTAINER_VERSION_1: u8 = 1;
/// Container versions this build reads.
pub const CONTAINER_VERSIONS: &[u8] = &[CONTAINER_VERSION_1];
/// The count index's kind byte.
pub const COUNT_INDEX_KIND: u8 = 1;
/// The count index's META grammar version.
pub const COUNT_INDEX_GRAMMAR_VERSION: u16 = 1;

/// Prefix bytes: magic, container version, kind, reserved, header and
/// directory lengths, header and directory crc32c.
pub const PREFIX_LEN: usize = 24;
/// Trailer bytes: prefix offset, trailer crc32c, trailer magic.
pub const TRAILER_LEN: usize = 16;
/// Directory entry bytes: kind, offset, length, crc32c.
pub const DIR_ENTRY_LEN: usize = 21;
/// The ranged read a reader makes first (decision 3).
pub const TAIL_READ_BYTES: u64 = 64 * 1024;
/// Terms per DICT block.
pub const DICT_BLOCK_TERMS: usize = 128;
/// Most objects one index may cover: the L1 part index has four digits.
pub const MAX_OBJECTS: usize = 10_000;
/// OBJECTS bytes per object: content hash, then block count as u32.
pub const OBJECT_ENTRY_LEN: usize = 36;
/// Longest builder id META carries.
pub const MAX_BUILDER_ID_BYTES: usize = 64;
/// The column the count index covers.
pub const COUNT_INDEX_COLUMN: &str = "body";
/// The `.cidx` key's directory under the signal, and its suffix.
pub const CIDX_KEY_DIR: &str = "cidx";
pub const CIDX_KEY_SUFFIX: &str = "cidx";

/// Section kinds of the count index's directory.
pub mod section_kind {
    pub const OBJECTS: u8 = 1;
    pub const DICT: u8 = 2;
    pub const SPARSE: u8 = 3;
    pub const PAYLOAD: u8 = 4;
    pub const META: u8 = 5;
}

/// Sections in object order: DICT and PAYLOAD first, then OBJECTS, SPARSE
/// and META, so the tail read reaches the last three.
const SECTION_ORDER: [u8; 5] = [
    section_kind::DICT,
    section_kind::PAYLOAD,
    section_kind::OBJECTS,
    section_kind::SPARSE,
    section_kind::META,
];
const DIR_LEN: usize = SECTION_ORDER.len() * DIR_ENTRY_LEN;

/// Payload form byte: a presence bitset over every block, then each held
/// block's count minus one, bit packed in runs.
pub const FORM_BITSET: u8 = 0;
/// Payload form byte: every block's count, zero where absent, bit packed in
/// runs.
pub const FORM_DENSE: u8 = 1;

/// Values per bit-packed run.
const PACK_RUN: usize = 128;
const DICT_ZSTD_LEVEL: i32 = 3;
/// Largest decompressed DICT block: 128 entries of at most a 64-byte term,
/// six varints, a form byte and a crc32c, plus the entry count.
const MAX_DICT_BLOCK_BYTES: usize = 16 * 1024;
/// META bytes before the builder id.
const META_FIXED_LEN: usize = 2 + 8 * 5 + 1;
/// Largest OBJECTS: the count, then [`MAX_OBJECTS`] entries.
const MAX_OBJECTS_SECTION_BYTES: usize = 4 + MAX_OBJECTS * OBJECT_ENTRY_LEN;
/// Largest SPARSE: the count, then per DICT block of a capped vocabulary a
/// length byte, a first term of at most [`TOKEN_MAX_BYTES`] and an offset.
const MAX_SPARSE_SECTION_BYTES: usize =
    4 + CI_CAP.div_ceil(DICT_BLOCK_TERMS) * (1 + TOKEN_MAX_BYTES + 8);
/// Largest META: the fixed fields and the longest builder id.
const MAX_META_SECTION_BYTES: usize = META_FIXED_LEN + MAX_BUILDER_ID_BYTES;
/// The largest range [`TailRead::NeedMore`] asks for: the largest OBJECTS,
/// SPARSE and META the encoder can write together, 362,451 bytes. A larger
/// range is refused as corrupt rather than fetched.
pub const MAX_NEED_MORE_BYTES: u64 =
    (MAX_OBJECTS_SECTION_BYTES + MAX_SPARSE_SECTION_BYTES + MAX_META_SECTION_BYTES) as u64;

/// The range of the object an error is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Section {
    Trailer,
    Prefix,
    /// The header, and the prefix bytes `header_crc32c` covers with it.
    Header,
    Directory,
    Objects,
    Dict,
    Sparse,
    Payload,
    Meta,
}

impl fmt::Display for Section {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Trailer => "trailer",
            Self::Prefix => "prefix",
            Self::Header => "header",
            Self::Directory => "directory",
            Self::Objects => "OBJECTS",
            Self::Dict => "DICT",
            Self::Sparse => "SPARSE",
            Self::Payload => "PAYLOAD",
            Self::Meta => "META",
        })
    }
}

/// What a reader does not support (decision 4 (b)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Unsupported {
    ContainerVersion,
    Kind,
    GrammarVersion,
    BindingKind,
    Column,
    TokenClass,
    Tokenizer,
}

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ContainerVersion => "container version",
            Self::Kind => "kind",
            Self::GrammarVersion => "grammar version",
            Self::BindingKind => "binding kind",
            Self::Column => "column",
            Self::TokenClass => "token class",
            Self::Tokenizer => "tokenizer identifier",
        })
    }
}

/// What the container's encoder and decoder refuse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DidxError {
    /// A range failed its crc32c, or bytes under a passing crc break the
    /// grammar or the binding. The index is `corrupt`.
    #[error("corrupt derived index, {section}: {reason}")]
    Corrupt { section: Section, reason: String },
    /// Well-formed bytes this build does not read. The index is
    /// `incompatible`.
    #[error("incompatible derived index: {what} {found}")]
    Incompatible { what: Unsupported, found: String },
    /// The encoder's input breaks a rule of the format.
    #[error("count index not encodable: {0}")]
    Encode(String),
    /// A `.cidx` key argument is out of range.
    #[error("invalid .cidx key argument: {0}")]
    Key(String),
}

fn corrupt(section: Section, reason: impl Into<String>) -> DidxError {
    DidxError::Corrupt {
        section,
        reason: reason.into(),
    }
}

fn encode_err(reason: impl Into<String>) -> DidxError {
    DidxError::Encode(reason.into())
}

/// The binding fields of decision 4 (c): the encoder stamps them and a reader
/// passes the ones it expects, from the reference and the snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CountIndexBinding {
    pub tenant_hash: [u8; 16],
    /// Proto `Signal` value, as `CommitRecord.signal`.
    pub signal: u32,
    pub shard: u32,
    /// Unix hours.
    pub ingest_hour: u32,
    /// The publishing record's `input_set_hash`.
    pub input_set_hash: [u8; 32],
}

/// One covered data object, in OBJECTS order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CoveredObject {
    pub content_hash: [u8; 32],
    pub block_count: u32,
}

/// What the encoder stamps into META beside the grammar version and the rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountIndexMeta {
    /// The builder's byte share (decision 7).
    pub builder_budget_bytes: u64,
    /// Names the build that wrote the index, at most
    /// [`MAX_BUILDER_ID_BYTES`] of UTF-8.
    pub builder_id: String,
}

/// An encoded `.cidx` object and the blake3 the references carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedCountIndex {
    pub bytes: Vec<u8>,
    pub blake3: [u8; 32],
}

/// One directory entry. Offsets are from the object's start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirEntry {
    pub kind: u8,
    pub offset: u64,
    pub len: u64,
    pub crc32c: u32,
}

impl DirEntry {
    fn range(&self) -> Range<u64> {
        self.offset..self.offset + self.len
    }
}

/// META, grammar version 1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedMeta {
    pub grammar_version: u16,
    /// The rule CI(1/divisor, cap) the vocabulary was chosen by.
    pub divisor: u64,
    pub cap: u64,
    pub builder_budget_bytes: u64,
    /// Blocks over every covered object.
    pub total_blocks: u64,
    pub term_count: u64,
    pub builder_id: String,
}

/// One dictionary entry. `payload_offset` is from the start of PAYLOAD.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictEntry {
    pub term: Vec<u8>,
    pub df: u64,
    pub rows_total: u64,
    /// [`FORM_BITSET`] or [`FORM_DENSE`].
    pub form: u8,
    pub payload_offset: u64,
    pub payload_len: u64,
    pub payload_crc32c: u32,
}

/// The DICT block a term can only be in, and the object range to fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictBlockRef {
    pub index: usize,
    pub range: Range<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SparseEntry {
    first_term: Vec<u8>,
    /// From the start of DICT.
    offset: u64,
}

/// What [`parse_tail`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TailRead {
    Parsed(Box<ParsedTail>),
    /// The given bytes do not reach back far enough. Fetch this range, which
    /// ends where the given bytes start, and call [`parse_tail`] again with
    /// it and the given bytes joined.
    NeedMore(Range<u64>),
}

/// Everything a tail read holds, validated: trailer, prefix, header,
/// directory, OBJECTS, SPARSE and META.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTail {
    pub object_size: u64,
    pub prefix_offset: u64,
    pub container_version: u8,
    pub kind: u8,
    pub header: DerivedIndexHeader,
    pub objects: Vec<CoveredObject>,
    /// Private: the accessors index it in [`SECTION_ORDER`].
    directory: Vec<DirEntry>,
    /// Private: `dict_entries` sizes its checks by `term_count`.
    meta: ParsedMeta,
    sparse: Vec<SparseEntry>,
}

// ---------------------------------------------------------------------------
// Encoder

/// Encodes one output's count index (decision 3). `objects` lists the
/// covered objects in output order; their block counts must sum to
/// `output.total_blocks`. The terms are `output.terms` as the builder emits
/// them: strictly ascending, at most [`CI_CAP`], each of 1 to 64 bytes and
/// passing `df * CI_DIVISOR > total_blocks`, with `df` and `rows_total`
/// matching its counts. Each term's payload is the smaller of the bitset and
/// dense forms, the bitset form on a tie. The object is
/// [`encoded_count_index_len`] bytes long, and the encode holds at most
/// [`encode_working_bytes`] of it at once.
pub fn encode_count_index(
    binding: &CountIndexBinding,
    objects: &[CoveredObject],
    output: &CountIndexOutput,
    meta: &CountIndexMeta,
) -> Result<EncodedCountIndex, DidxError> {
    let total_blocks = check_encode_inputs(objects, output, meta)?;

    // PAYLOAD and the entries naming it.
    let mut payload = Vec::new();
    let mut entries: Vec<DictEntry> = Vec::with_capacity(output.terms.len());
    let mut prev: Option<&[u8]> = None;
    for t in &output.terms {
        entries.push(term_entry(t, prev, total_blocks, 0, &mut payload)?);
        prev = Some(&t.term);
    }

    // DICT and SPARSE.
    let mut dict = Vec::new();
    let mut sparse = Vec::new();
    let blocks: Vec<&[DictEntry]> = entries.chunks(DICT_BLOCK_TERMS).collect();
    sparse.extend_from_slice(&(blocks.len() as u32).to_le_bytes());
    for block in &blocks {
        let first = &block[0].term;
        sparse.push(first.len() as u8);
        sparse.extend_from_slice(first);
        sparse.extend_from_slice(&(dict.len() as u64).to_le_bytes());
        let frame = dict_frame(block)?;
        dict.extend_from_slice(&frame);
        dict.extend_from_slice(&crc32c::crc32c(&frame).to_le_bytes());
    }

    let objects_bytes = objects_section(objects);
    let meta_bytes = meta_section(meta, total_blocks, entries.len());
    let header = header_for(
        binding,
        output,
        blake3::hash(&objects_bytes).as_bytes().to_vec(),
    )
    .encode_to_vec();

    let mut out = Vec::with_capacity(
        dict.len()
            + payload.len()
            + objects_bytes.len()
            + sparse.len()
            + meta_bytes.len()
            + PREFIX_LEN
            + header.len()
            + DIR_LEN
            + TRAILER_LEN,
    );
    let mut directory = Vec::with_capacity(DIR_LEN);
    for kind in SECTION_ORDER {
        let bytes: &[u8] = match kind {
            section_kind::DICT => &dict,
            section_kind::PAYLOAD => &payload,
            section_kind::OBJECTS => &objects_bytes,
            section_kind::SPARSE => &sparse,
            _ => &meta_bytes,
        };
        directory.push(kind);
        directory.extend_from_slice(&(out.len() as u64).to_le_bytes());
        directory.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
        directory.extend_from_slice(&crc32c::crc32c(bytes).to_le_bytes());
        out.extend_from_slice(bytes);
    }
    let prefix_offset = out.len() as u64;
    let header_len =
        u32::try_from(header.len()).map_err(|_| encode_err("header does not fit u32"))?;
    let mut prefix = Vec::with_capacity(PREFIX_LEN);
    prefix.extend_from_slice(&MAGIC);
    prefix.push(CONTAINER_VERSION_1);
    prefix.push(COUNT_INDEX_KIND);
    prefix.extend_from_slice(&0u16.to_le_bytes());
    prefix.extend_from_slice(&header_len.to_le_bytes());
    prefix.extend_from_slice(&(DIR_LEN as u32).to_le_bytes());
    let header_crc = header_crc32c(&prefix, &header);
    prefix.extend_from_slice(&header_crc.to_le_bytes());
    prefix.extend_from_slice(&crc32c::crc32c(&directory).to_le_bytes());
    out.extend_from_slice(&prefix);
    out.extend_from_slice(&header);
    out.extend_from_slice(&directory);
    let offset_bytes = prefix_offset.to_le_bytes();
    out.extend_from_slice(&offset_bytes);
    out.extend_from_slice(&crc32c::crc32c(&offset_bytes).to_le_bytes());
    out.extend_from_slice(&TRAILER_MAGIC);
    let blake3 = *blake3::hash(&out).as_bytes();
    Ok(EncodedCountIndex { bytes: out, blake3 })
}

/// The exact length of the object [`encode_count_index`] returns for the
/// same arguments, and the same refusals, without holding the object: it
/// builds one term's payload and one DICT block at a time, so it holds at
/// most [`encode_scratch_bytes`] of `output.total_blocks` and one DICT block
/// beside its arguments. A writer sizes an encode against its budget with it
/// before allocating the object.
pub fn encoded_count_index_len(
    binding: &CountIndexBinding,
    objects: &[CoveredObject],
    output: &CountIndexOutput,
    meta: &CountIndexMeta,
) -> Result<u64, DidxError> {
    let total_blocks = check_encode_inputs(objects, output, meta)?;
    let mut scratch = Vec::new();
    let mut payload_len = 0u64;
    let mut dict_len = 0u64;
    let mut sparse_len = 4u64;
    let mut block: Vec<DictEntry> = Vec::with_capacity(DICT_BLOCK_TERMS.min(output.terms.len()));
    let mut close_block = |block: &mut Vec<DictEntry>| -> Result<(), DidxError> {
        if let Some(first) = block.first() {
            sparse_len += 1 + first.term.len() as u64 + 8;
            dict_len += dict_frame(block)?.len() as u64 + 4;
            block.clear();
        }
        Ok(())
    };
    let mut prev: Option<&[u8]> = None;
    for t in &output.terms {
        scratch.clear();
        block.push(term_entry(
            t,
            prev,
            total_blocks,
            payload_len,
            &mut scratch,
        )?);
        payload_len += scratch.len() as u64;
        prev = Some(&t.term);
        if block.len() == DICT_BLOCK_TERMS {
            close_block(&mut block)?;
        }
    }
    close_block(&mut block)?;
    let objects_len = (4 + objects.len() * OBJECT_ENTRY_LEN) as u64;
    let meta_len = (META_FIXED_LEN + meta.builder_id.len()) as u64;
    // The digest is 32 bytes whatever its value, so a zero one sizes it.
    let header_len = header_for(binding, output, vec![0; 32]).encoded_len() as u64;
    Ok(dict_len
        + payload_len
        + objects_len
        + sparse_len
        + meta_len
        + (PREFIX_LEN + DIR_LEN + TRAILER_LEN) as u64
        + header_len)
}

/// An upper bound on the bytes one term's payload encode holds at once, over
/// `total_blocks` blocks: its decoded counts, both payload forms with the
/// dense form's unpacked values, and the growth slack of each buffer.
pub fn encode_scratch_bytes(total_blocks: u64) -> u64 {
    // Per block: a decoded count pair, 16 bytes doubled by growth (32); an
    // unpacked dense value (8) and a count minus one (8), allocated exactly;
    // and three packed buffers (the two forms and the payload the chosen one
    // is copied to), each under 8.2 bytes a block with its run widths and
    // bitset bytes, doubled by growth (under 50).
    total_blocks.saturating_mul(32 + 8 + 8 + 50) + 4096
}

/// The most bytes [`encode_count_index`] holds at once for an object of
/// `encoded_len` bytes over `total_blocks` blocks, beside its arguments:
/// its sections, whose buffers can hold up to twice their bytes while they
/// grow, and the object it joins them into (three times `encoded_len`); its
/// DICT entries and its duplicate-object check
/// ([`ENCODE_TABLE_BYTES`]); and one term's [`encode_scratch_bytes`]. The
/// thread's zstd compression context, which `zstd_frame` keeps across calls,
/// is not counted.
pub fn encode_working_bytes(encoded_len: u64, total_blocks: u64) -> u64 {
    encoded_len
        .saturating_mul(3)
        .saturating_add(ENCODE_TABLE_BYTES)
        .saturating_add(encode_scratch_bytes(total_blocks))
}

/// An upper bound on the encoder's tables: one DICT entry with its term and
/// a block slice per term of a capped vocabulary, and a hash set of up to
/// [`MAX_OBJECTS`] content hashes at twice their size.
pub const ENCODE_TABLE_BYTES: u64 = (CI_CAP
    * (size_of::<DictEntry>() + TOKEN_MAX_BYTES + size_of::<&[DictEntry]>())
    + 2 * MAX_OBJECTS * (32 + 8)) as u64;

/// The refusals [`encode_count_index`] and [`encoded_count_index_len`]
/// share before any term is encoded; returns the output's block count.
fn check_encode_inputs(
    objects: &[CoveredObject],
    output: &CountIndexOutput,
    meta: &CountIndexMeta,
) -> Result<u64, DidxError> {
    if let Some(cause) = &output.abandoned {
        return Err(encode_err(format!(
            "the output's index is abandoned: {cause}"
        )));
    }
    if objects.is_empty() || objects.len() > MAX_OBJECTS {
        return Err(encode_err(format!(
            "{} objects, expected 1 to {MAX_OBJECTS}",
            objects.len()
        )));
    }
    let mut seen = std::collections::HashSet::with_capacity(objects.len());
    let mut block_sum = 0u64;
    for o in objects {
        if !seen.insert(o.content_hash) {
            return Err(encode_err("an object is listed twice"));
        }
        block_sum += u64::from(o.block_count);
    }
    let total_blocks = output.total_blocks;
    // A reader refuses META with no blocks as corrupt.
    if total_blocks == 0 {
        return Err(encode_err("the output holds no blocks"));
    }
    if block_sum != total_blocks {
        return Err(encode_err(format!(
            "objects hold {block_sum} blocks, the output {total_blocks}"
        )));
    }
    if output.terms.len() > CI_CAP {
        return Err(encode_err(format!(
            "{} terms, the cap is {CI_CAP}",
            output.terms.len()
        )));
    }
    if meta.builder_id.len() > MAX_BUILDER_ID_BYTES {
        return Err(encode_err(format!(
            "builder id of {} bytes, at most {MAX_BUILDER_ID_BYTES}",
            meta.builder_id.len()
        )));
    }
    Ok(total_blocks)
}

/// Appends `t`'s payload to `payload` and returns its DICT entry. `base` is
/// the PAYLOAD offset of `payload[0]`; `prev` is the term before it.
fn term_entry(
    t: &IndexedTerm,
    prev: Option<&[u8]>,
    total_blocks: u64,
    base: u64,
    payload: &mut Vec<u8>,
) -> Result<DictEntry, DidxError> {
    if t.term.is_empty() || t.term.len() > TOKEN_MAX_BYTES {
        return Err(encode_err(format!(
            "a term of {} bytes, expected 1 to {TOKEN_MAX_BYTES}",
            t.term.len()
        )));
    }
    if prev.is_some_and(|p| p >= t.term.as_slice()) {
        return Err(encode_err("terms are not strictly ascending"));
    }
    let counts: Vec<(u64, u64)> = t
        .counts
        .iter()
        .collect::<Result<_, _>>()
        .map_err(|e| encode_err(format!("a term's counts: {e}")))?;
    let df = counts.len() as u64;
    let rows: u64 = counts
        .iter()
        .try_fold(0u64, |acc, &(_, r)| acc.checked_add(r))
        .ok_or_else(|| encode_err("a term's rows overflow"))?;
    if df != t.df || rows != t.rows_total || df == 0 {
        return Err(encode_err(format!(
            "a term's df {} and rows_total {} disagree with its counts ({df}, {rows})",
            t.df, t.rows_total
        )));
    }
    if df.saturating_mul(CI_DIVISOR) <= total_blocks {
        return Err(encode_err(format!(
            "a term in {df} of {total_blocks} blocks fails CI(1/{CI_DIVISOR})"
        )));
    }
    let start = payload.len();
    let form = encode_payload(&counts, total_blocks, payload)?;
    Ok(DictEntry {
        term: t.term.clone(),
        df,
        rows_total: rows,
        form,
        payload_offset: base + start as u64,
        payload_len: (payload.len() - start) as u64,
        payload_crc32c: crc32c::crc32c(&payload[start..]),
    })
}

/// One DICT block's zstd frame, without its crc32c.
fn dict_frame(block: &[DictEntry]) -> Result<Vec<u8>, DidxError> {
    let raw = encode_dict_block(block);
    crate::zstd_frame::compress(&raw, DICT_ZSTD_LEVEL)
        .map_err(|e| encode_err(format!("DICT block compression: {e}")))
}

/// OBJECTS: the count, then each object's content hash and block count.
fn objects_section(objects: &[CoveredObject]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + objects.len() * OBJECT_ENTRY_LEN);
    out.extend_from_slice(&(objects.len() as u32).to_le_bytes());
    for o in objects {
        out.extend_from_slice(&o.content_hash);
        out.extend_from_slice(&o.block_count.to_le_bytes());
    }
    out
}

/// META: the grammar version, the rule, the budget, the block and term
/// counts, then the builder id.
fn meta_section(meta: &CountIndexMeta, total_blocks: u64, terms: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(META_FIXED_LEN + meta.builder_id.len());
    out.extend_from_slice(&COUNT_INDEX_GRAMMAR_VERSION.to_le_bytes());
    out.extend_from_slice(&CI_DIVISOR.to_le_bytes());
    out.extend_from_slice(&(CI_CAP as u64).to_le_bytes());
    out.extend_from_slice(&meta.builder_budget_bytes.to_le_bytes());
    out.extend_from_slice(&total_blocks.to_le_bytes());
    out.extend_from_slice(&(terms as u64).to_le_bytes());
    out.push(meta.builder_id.len() as u8);
    out.extend_from_slice(meta.builder_id.as_bytes());
    out
}

fn header_for(
    binding: &CountIndexBinding,
    output: &CountIndexOutput,
    objects_digest: Vec<u8>,
) -> DerivedIndexHeader {
    let tokenizer = output.stats.tokenizer;
    DerivedIndexHeader {
        tenant_hash: binding.tenant_hash.to_vec(),
        signal: binding.signal,
        shard: binding.shard,
        ingest_hour: binding.ingest_hour,
        input_set_hash: binding.input_set_hash.to_vec(),
        binding_kind: DerivedIndexBindingKind::DataObjects as i32,
        column_id: COUNT_INDEX_COLUMN.to_string(),
        token_class: DerivedIndexTokenClass::Word as i32,
        tokenizer_rules: u32::from(tokenizer.rules),
        tokenizer_tables: tokenizer.tables.to_vec(),
        objects_digest,
    }
}

/// `header_crc32c` covers the prefix's first 16 bytes (magic through
/// `dir_len`) and the header.
fn header_crc32c(prefix16: &[u8], header: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&prefix16[..16]), header)
}

fn encode_dict_block(block: &[DictEntry]) -> Vec<u8> {
    let mut raw = Vec::new();
    put_uvarint(&mut raw, block.len() as u64);
    let mut prev: &[u8] = &[];
    for e in block {
        let shared = prev.iter().zip(&e.term).take_while(|(a, b)| a == b).count();
        put_uvarint(&mut raw, shared as u64);
        put_uvarint(&mut raw, (e.term.len() - shared) as u64);
        raw.extend_from_slice(&e.term[shared..]);
        put_uvarint(&mut raw, e.df);
        put_uvarint(&mut raw, e.rows_total);
        raw.push(e.form);
        put_uvarint(&mut raw, e.payload_offset);
        put_uvarint(&mut raw, e.payload_len);
        raw.extend_from_slice(&e.payload_crc32c.to_le_bytes());
        prev = &e.term;
    }
    raw
}

/// Appends the smaller of the two payload forms of `counts` over
/// `total_blocks` blocks, the bitset form on a tie, and returns its form.
fn encode_payload(
    counts: &[(u64, u64)],
    total_blocks: u64,
    out: &mut Vec<u8>,
) -> Result<u8, DidxError> {
    let (bitset, dense) = payload_forms(counts, total_blocks)?;
    // The tie rule: dense only when strictly smaller.
    let (form, bytes) = if dense.len() < bitset.len() {
        (FORM_DENSE, dense)
    } else {
        (FORM_BITSET, bitset)
    };
    out.extend_from_slice(&bytes);
    Ok(form)
}

/// Both payload forms of `counts` over `total_blocks` blocks: `(bitset,
/// dense)`.
fn payload_forms(
    counts: &[(u64, u64)],
    total_blocks: u64,
) -> Result<(Vec<u8>, Vec<u8>), DidxError> {
    let n = usize::try_from(total_blocks).map_err(|_| encode_err("too many blocks"))?;
    let mut bitset = vec![0u8; n.div_ceil(8)];
    let mut dense = vec![0u64; n];
    let mut minus_one = Vec::with_capacity(counts.len());
    let mut last: Option<u64> = None;
    for &(b, c) in counts {
        if b >= total_blocks || c == 0 || last.is_some_and(|l| l >= b) {
            return Err(encode_err(format!(
                "count ({b}, {c}) is out of order, zero or past {total_blocks} blocks"
            )));
        }
        last = Some(b);
        bitset[(b / 8) as usize] |= 1 << (b % 8);
        dense[b as usize] = c;
        minus_one.push(c - 1);
    }
    pack_runs(&minus_one, &mut bitset);
    let mut dense_bytes = Vec::new();
    pack_runs(&dense, &mut dense_bytes);
    Ok((bitset, dense_bytes))
}

/// Appends `values` in runs of [`PACK_RUN`]: per run one byte naming the bit
/// width of its largest value, then the run packed at that width, least
/// significant bit first, padded to a byte.
fn pack_runs(values: &[u64], out: &mut Vec<u8>) {
    for run in values.chunks(PACK_RUN) {
        let max = run.iter().copied().max().unwrap_or(0);
        let width = 64 - max.leading_zeros();
        out.push(width as u8);
        let mut acc: u128 = 0;
        let mut bits = 0u32;
        for &v in run {
            acc |= u128::from(v) << bits;
            bits += width;
            while bits >= 8 {
                out.push(acc as u8);
                acc >>= 8;
                bits -= 8;
            }
        }
        if bits > 0 {
            out.push(acc as u8);
        }
    }
}

/// Reads one run of `len` values from `buf` at `*pos`, calling `each` per
/// value.
fn unpack_run(
    buf: &[u8],
    pos: &mut usize,
    len: usize,
    mut each: impl FnMut(u64) -> Result<(), DidxError>,
) -> Result<(), DidxError> {
    let width = *buf
        .get(*pos)
        .ok_or_else(|| corrupt(Section::Payload, "packed run past the payload"))?;
    if width > 64 {
        return Err(corrupt(
            Section::Payload,
            format!("packed run width {width}"),
        ));
    }
    *pos += 1;
    let width = u32::from(width);
    let need = (len * width as usize).div_ceil(8);
    let packed = buf
        .get(*pos..*pos + need)
        .ok_or_else(|| corrupt(Section::Payload, "packed run past the payload"))?;
    let mut acc: u128 = 0;
    let mut bits = 0u32;
    let mut bytes = packed.iter();
    let mask: u128 = (1u128 << width) - 1;
    for _ in 0..len {
        while bits < width {
            // `need` bytes hold `len * width` bits, so this never runs dry.
            let b = bytes.next().copied().unwrap_or(0);
            acc |= u128::from(b) << bits;
            bits += 8;
        }
        each((acc & mask) as u64)?;
        acc >>= width;
        bits -= width;
    }
    if acc != 0 {
        return Err(corrupt(Section::Payload, "packed run padding is not zero"));
    }
    *pos += need;
    Ok(())
}

// ---------------------------------------------------------------------------
// Key

/// The `.cidx` object key of decision 4:
/// `t/<tenant_hash>/<signal>/cidx/<shard>/<ingest_hour>/<input_set_hash16>.<blake3_16>.cidx`.
/// `signal_prefix` is the signal's key directory (`Signal::key_prefix`, `l`
/// for logs); the shard and hour are formatted as in the L1 part key.
pub fn cidx_key(
    tenant_hash: &[u8; 16],
    signal_prefix: &str,
    shard: u32,
    ingest_hour: u32,
    input_set_hash: &[u8; 32],
    blake3: &[u8; 32],
) -> Result<String, DidxError> {
    if signal_prefix.is_empty() || !signal_prefix.bytes().all(|b| b.is_ascii_lowercase()) {
        return Err(DidxError::Key(format!("signal prefix {signal_prefix:?}")));
    }
    if shard > 9999 {
        return Err(DidxError::Key(format!("shard {shard} above 9999")));
    }
    Ok(format!(
        "t/{}/{signal_prefix}/{CIDX_KEY_DIR}/{shard:04}/{}/{}.{}.{CIDX_KEY_SUFFIX}",
        hex::encode(tenant_hash),
        ingest_hour_string(ingest_hour),
        hex::encode(&input_set_hash[..8]),
        hex::encode(&blake3[..8]),
    ))
}

/// `YYYYMMDDTHH` UTC for unix hours, as `ravel_commit::keys::ingest_hour_string`
/// writes it; `cidx_key_components_match_l1_part_key` pins the two equal.
fn ingest_hour_string(ingest_hour: u32) -> String {
    let total = i64::from(ingest_hour);
    let (days, hour) = (total.div_euclid(24), total.rem_euclid(24));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}{m:02}{d:02}T{hour:02}")
}

// ---------------------------------------------------------------------------
// Decoder

fn le_u32(b: &[u8], at: usize) -> u32 {
    let mut a = [0u8; 4];
    a.copy_from_slice(&b[at..at + 4]);
    u32::from_le_bytes(a)
}

fn le_u64(b: &[u8], at: usize) -> u64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[at..at + 8]);
    u64::from_le_bytes(a)
}

/// The tail bytes and where they start in the object.
struct Tail<'a> {
    bytes: &'a [u8],
    start: u64,
}

impl<'a> Tail<'a> {
    /// `Ok(None)` when `r` starts before the tail. `r` lies inside the object.
    fn get(&self, r: Range<u64>, section: Section) -> Result<Option<&'a [u8]>, DidxError> {
        if r.start < self.start {
            return Ok(None);
        }
        let s = usize::try_from(r.start - self.start).ok();
        let e = usize::try_from(r.end - self.start).ok();
        s.zip(e)
            .and_then(|(s, e)| self.bytes.get(s..e))
            .map(Some)
            .ok_or_else(|| corrupt(section, "range past the object"))
    }
}

fn check_crc(bytes: &[u8], want: u32, section: Section) -> Result<(), DidxError> {
    let got = crc32c::crc32c(bytes);
    if got != want {
        return Err(corrupt(
            section,
            format!("crc32c {got:#010x}, expected {want:#010x}"),
        ));
    }
    Ok(())
}

/// Parses a tail read of a `.cidx` object of `object_size` bytes (decision 9
/// step 3). `tail` is the object's last bytes: [`TAIL_READ_BYTES`] of them,
/// or the whole object when smaller, or after a [`TailRead::NeedMore`], the
/// requested range and the previous tail joined.
///
/// The order is what makes an unknown format `incompatible` rather than
/// `corrupt` (the module doc lists the framing it relies on): the trailer,
/// the prefix's magic and `header_len`, `header_crc32c`, then the container
/// version and kind; then container version 1's reserved bytes, lengths and
/// `dir_crc32c`, and META, found by its entry kind, with its crc and grammar
/// version; then the header's binding kind, column, token class and
/// tokenizer identifier, the header's binding against `expected`, kind 1's
/// directory shape, the rest of META, and only then OBJECTS (against the
/// header's digest) and SPARSE (decision 4 (b) and (c)). The `NeedMore` for
/// OBJECTS comes after every check before it, the binding included, and no
/// `NeedMore` asks for more than [`MAX_NEED_MORE_BYTES`].
pub fn parse_tail(
    tail: &[u8],
    object_size: u64,
    expected: &CountIndexBinding,
) -> Result<TailRead, DidxError> {
    let tail_len = tail.len() as u64;
    if tail_len > object_size {
        return Err(corrupt(
            Section::Trailer,
            format!("{tail_len} tail bytes of a {object_size}-byte object"),
        ));
    }
    let min = (TRAILER_LEN + PREFIX_LEN) as u64;
    if object_size < min {
        return Err(corrupt(
            Section::Trailer,
            format!("object of {object_size} bytes, below {min}"),
        ));
    }
    let t = Tail {
        bytes: tail,
        start: object_size - tail_len,
    };
    // `from` is below `t.start`: `Tail::get` returned `None` for it.
    let need_more = |from: u64, section: Section| {
        let len = t.start - from;
        if len > MAX_NEED_MORE_BYTES {
            return Err(corrupt(
                section,
                format!("{len} more bytes needed, at most {MAX_NEED_MORE_BYTES}"),
            ));
        }
        Ok(TailRead::NeedMore(from..t.start))
    };

    // Trailer, kept by every container version.
    let trailer_at = object_size - TRAILER_LEN as u64;
    let Some(trailer) = t.get(trailer_at..object_size, Section::Trailer)? else {
        return need_more(trailer_at, Section::Trailer);
    };
    if trailer[12..16] != TRAILER_MAGIC {
        return Err(corrupt(Section::Trailer, "bad trailer magic"));
    }
    check_crc(&trailer[..8], le_u32(trailer, 8), Section::Trailer)?;
    let prefix_offset = le_u64(trailer, 0);
    if prefix_offset > trailer_at - PREFIX_LEN as u64 {
        return Err(corrupt(
            Section::Trailer,
            format!("prefix offset {prefix_offset} past the object"),
        ));
    }

    // The prefix fields and header crc every container version keeps.
    let prefix_end = prefix_offset + PREFIX_LEN as u64;
    let Some(prefix) = t.get(prefix_offset..prefix_end, Section::Prefix)? else {
        return need_more(prefix_offset, Section::Trailer);
    };
    if prefix[..4] != MAGIC {
        return Err(corrupt(Section::Prefix, "bad magic"));
    }
    let header_len = u64::from(le_u32(prefix, 8));
    let header_end = prefix_end + header_len;
    if header_end > trailer_at {
        return Err(corrupt(
            Section::Prefix,
            format!("header of {header_len} bytes runs past the trailer"),
        ));
    }
    let Some(header_bytes) = t.get(prefix_end..header_end, Section::Header)? else {
        return Err(corrupt(Section::Header, "header before the prefix"));
    };
    if header_crc32c(prefix, header_bytes) != le_u32(prefix, 16) {
        return Err(corrupt(Section::Header, "header crc32c mismatch"));
    }
    let container_version = prefix[4];
    if !CONTAINER_VERSIONS.contains(&container_version) {
        return Err(DidxError::Incompatible {
            what: Unsupported::ContainerVersion,
            found: container_version.to_string(),
        });
    }
    let kind = prefix[5];
    if kind != COUNT_INDEX_KIND {
        return Err(DidxError::Incompatible {
            what: Unsupported::Kind,
            found: kind.to_string(),
        });
    }

    // Container version 1's envelope.
    if prefix[6..8] != [0, 0] {
        return Err(corrupt(Section::Prefix, "reserved bytes are not zero"));
    }
    let dir_len = u64::from(le_u32(prefix, 12));
    if header_end + dir_len != trailer_at {
        return Err(corrupt(
            Section::Prefix,
            format!(
                "header of {header_len} and directory of {dir_len} bytes do not end at the trailer"
            ),
        ));
    }
    let Some(dir_bytes) = t.get(header_end..trailer_at, Section::Directory)? else {
        return Err(corrupt(Section::Directory, "directory before the prefix"));
    };
    check_crc(dir_bytes, le_u32(prefix, 20), Section::Directory)?;

    // Kind 1's grammar version, from the one META entry.
    let meta_e = find_meta(dir_bytes, prefix_offset)?;
    let Some(meta_bytes) = t.get(meta_e.range(), Section::Meta)? else {
        return need_more(meta_e.offset, Section::Directory);
    };
    check_crc(meta_bytes, meta_e.crc32c, Section::Meta)?;
    check_grammar_version(meta_bytes)?;

    // Grammar version 1: the header, then the directory's shape and META.
    let header = DerivedIndexHeader::decode(header_bytes)
        .map_err(|e| corrupt(Section::Header, format!("header does not decode: {e}")))?;
    check_header_compat(&header)?;
    check_binding(&header, expected)?;
    let directory = parse_directory(dir_bytes, prefix_offset)?;
    let meta = parse_meta(meta_bytes)?;

    // OBJECTS and SPARSE, contiguous before META.
    let [dict, _payload, objects_e, sparse_e, _meta] = directory_by_order(&directory);
    let Some(_) = t.get(objects_e.offset..prefix_offset, Section::Objects)? else {
        return need_more(objects_e.offset, Section::Directory);
    };
    let section = |e: &DirEntry, s: Section| -> Result<&[u8], DidxError> {
        let bytes = t
            .get(e.range(), s)?
            .ok_or_else(|| corrupt(s, "range before the tail"))?;
        check_crc(bytes, e.crc32c, s)?;
        Ok(bytes)
    };
    let objects_bytes = section(objects_e, Section::Objects)?;
    let objects = parse_objects(objects_bytes, &header, &meta)?;
    let sparse = parse_sparse(section(sparse_e, Section::Sparse)?, &meta, dict.len)?;

    Ok(TailRead::Parsed(Box::new(ParsedTail {
        object_size,
        prefix_offset,
        container_version,
        kind,
        header,
        objects,
        directory,
        meta,
        sparse,
    })))
}

fn dir_entry(e: &[u8]) -> DirEntry {
    DirEntry {
        kind: e[0],
        offset: le_u64(e, 1),
        len: le_u64(e, 9),
        crc32c: le_u32(e, 17),
    }
}

/// The one META entry of a container version 1 directory, before the kind's
/// directory shape is known: only the entry size and the sections lying
/// before the prefix are assumed.
fn find_meta(bytes: &[u8], prefix_offset: u64) -> Result<DirEntry, DidxError> {
    let bad = |r: String| corrupt(Section::Directory, r);
    if !bytes.len().is_multiple_of(DIR_ENTRY_LEN) {
        return Err(bad(format!(
            "{} directory bytes, not whole {DIR_ENTRY_LEN}-byte entries",
            bytes.len()
        )));
    }
    let mut metas = bytes
        .as_chunks::<DIR_ENTRY_LEN>()
        .0
        .iter()
        .map(|e| dir_entry(e))
        .filter(|e| e.kind == section_kind::META);
    let (Some(meta), None) = (metas.next(), metas.next()) else {
        return Err(bad("not exactly one META entry".into()));
    };
    if meta
        .offset
        .checked_add(meta.len)
        .is_none_or(|end| end > prefix_offset)
    {
        return Err(bad("META runs past the prefix".into()));
    }
    Ok(meta)
}

fn check_grammar_version(meta: &[u8]) -> Result<(), DidxError> {
    let Some(v) = meta.get(..2) else {
        return Err(corrupt(
            Section::Meta,
            "META shorter than its grammar version",
        ));
    };
    let grammar_version = u16::from_le_bytes([v[0], v[1]]);
    if grammar_version != COUNT_INDEX_GRAMMAR_VERSION {
        return Err(DidxError::Incompatible {
            what: Unsupported::GrammarVersion,
            found: grammar_version.to_string(),
        });
    }
    Ok(())
}

fn parse_directory(bytes: &[u8], prefix_offset: u64) -> Result<Vec<DirEntry>, DidxError> {
    let bad = |r: String| corrupt(Section::Directory, r);
    if bytes.len() != DIR_LEN {
        return Err(bad(format!(
            "{} directory bytes, expected {DIR_LEN}",
            bytes.len()
        )));
    }
    let mut out = Vec::with_capacity(SECTION_ORDER.len());
    let mut next = 0u64;
    for (i, want) in SECTION_ORDER.iter().enumerate() {
        let entry = dir_entry(&bytes[i * DIR_ENTRY_LEN..(i + 1) * DIR_ENTRY_LEN]);
        if entry.kind != *want {
            return Err(bad(format!(
                "entry {i} is kind {}, expected {want}",
                entry.kind
            )));
        }
        if entry.offset != next {
            return Err(bad(format!(
                "section kind {want} at {}, expected {next}",
                entry.offset
            )));
        }
        next = entry
            .offset
            .checked_add(entry.len)
            .filter(|&end| end <= prefix_offset)
            .ok_or_else(|| bad(format!("section kind {want} runs past the prefix")))?;
        out.push(entry);
    }
    if next != prefix_offset {
        return Err(bad(format!(
            "sections end at {next}, the prefix starts at {prefix_offset}"
        )));
    }
    Ok(out)
}

/// The directory in [`SECTION_ORDER`]; `parse_directory` checked the order.
fn directory_by_order(d: &[DirEntry]) -> [&DirEntry; 5] {
    [&d[0], &d[1], &d[2], &d[3], &d[4]]
}

/// META of grammar version 1, whose version `check_grammar_version` read.
fn parse_meta(bytes: &[u8]) -> Result<ParsedMeta, DidxError> {
    let bad = |r: String| corrupt(Section::Meta, r);
    if bytes.len() < META_FIXED_LEN {
        return Err(bad(format!("{} META bytes", bytes.len())));
    }
    let id_len = usize::from(bytes[META_FIXED_LEN - 1]);
    if bytes.len() != META_FIXED_LEN + id_len || id_len > MAX_BUILDER_ID_BYTES {
        return Err(bad(format!(
            "{} META bytes for a builder id of {id_len}",
            bytes.len()
        )));
    }
    let builder_id = std::str::from_utf8(&bytes[META_FIXED_LEN..])
        .map_err(|_| bad("builder id is not UTF-8".into()))?
        .to_string();
    let meta = ParsedMeta {
        grammar_version: COUNT_INDEX_GRAMMAR_VERSION,
        divisor: le_u64(bytes, 2),
        cap: le_u64(bytes, 10),
        builder_budget_bytes: le_u64(bytes, 18),
        total_blocks: le_u64(bytes, 26),
        term_count: le_u64(bytes, 34),
        builder_id,
    };
    if meta.divisor == 0 || meta.term_count > meta.cap || meta.total_blocks == 0 {
        return Err(bad(format!(
            "rule (1/{}, {}) with {} terms over {} blocks",
            meta.divisor, meta.cap, meta.term_count, meta.total_blocks
        )));
    }
    Ok(meta)
}

fn check_header_compat(h: &DerivedIndexHeader) -> Result<(), DidxError> {
    let incompatible = |what, found: String| Err(DidxError::Incompatible { what, found });
    if h.binding_kind != DerivedIndexBindingKind::DataObjects as i32 {
        return incompatible(Unsupported::BindingKind, h.binding_kind.to_string());
    }
    if h.column_id != COUNT_INDEX_COLUMN {
        return incompatible(Unsupported::Column, format!("{:?}", h.column_id));
    }
    if h.token_class != DerivedIndexTokenClass::Word as i32 {
        return incompatible(Unsupported::TokenClass, h.token_class.to_string());
    }
    // Tables of another length are another identifier's, and differ.
    if h.tokenizer_rules != u32::from(TOKENIZER_ID.rules)
        || h.tokenizer_tables != TOKENIZER_ID.tables
    {
        return incompatible(
            Unsupported::Tokenizer,
            format!(
                "rules {} tables {}",
                h.tokenizer_rules,
                hex::encode(&h.tokenizer_tables)
            ),
        );
    }
    Ok(())
}

fn check_binding(h: &DerivedIndexHeader, want: &CountIndexBinding) -> Result<(), DidxError> {
    let field = if h.tenant_hash != want.tenant_hash {
        Some("tenant_hash")
    } else if h.signal != want.signal {
        Some("signal")
    } else if h.shard != want.shard {
        Some("shard")
    } else if h.ingest_hour != want.ingest_hour {
        Some("ingest_hour")
    } else if h.input_set_hash != want.input_set_hash {
        Some("input_set_hash")
    } else {
        None
    };
    match field {
        Some(f) => Err(corrupt(
            Section::Header,
            format!("{f} differs from the expected binding"),
        )),
        None => Ok(()),
    }
}

fn parse_objects(
    bytes: &[u8],
    header: &DerivedIndexHeader,
    meta: &ParsedMeta,
) -> Result<Vec<CoveredObject>, DidxError> {
    let bad = |r: String| corrupt(Section::Objects, r);
    if bytes.len() < 4 {
        return Err(bad("OBJECTS shorter than its count".into()));
    }
    let count = le_u32(bytes, 0) as usize;
    if count == 0 || count > MAX_OBJECTS {
        return Err(bad(format!("{count} objects, expected 1 to {MAX_OBJECTS}")));
    }
    if bytes.len() != 4 + count * OBJECT_ENTRY_LEN {
        return Err(bad(format!("{} bytes for {count} objects", bytes.len())));
    }
    if blake3::hash(bytes).as_bytes().as_slice() != header.objects_digest.as_slice() {
        return Err(bad(
            "OBJECTS does not hash to the header's objects_digest".into()
        ));
    }
    let mut out = Vec::with_capacity(count);
    let mut seen = std::collections::HashSet::with_capacity(count);
    let mut blocks = 0u64;
    for e in bytes[4..].as_chunks::<OBJECT_ENTRY_LEN>().0 {
        let mut content_hash = [0u8; 32];
        content_hash.copy_from_slice(&e[..32]);
        if !seen.insert(content_hash) {
            return Err(bad("an object is listed twice".into()));
        }
        let block_count = le_u32(e, 32);
        blocks += u64::from(block_count);
        out.push(CoveredObject {
            content_hash,
            block_count,
        });
    }
    if blocks != meta.total_blocks {
        return Err(bad(format!(
            "objects hold {blocks} blocks, META {}",
            meta.total_blocks
        )));
    }
    Ok(out)
}

fn parse_sparse(
    bytes: &[u8],
    meta: &ParsedMeta,
    dict_len: u64,
) -> Result<Vec<SparseEntry>, DidxError> {
    let bad = |r: String| corrupt(Section::Sparse, r);
    if bytes.len() < 4 {
        return Err(bad("SPARSE shorter than its count".into()));
    }
    let count = le_u32(bytes, 0) as usize;
    let want = usize::try_from(meta.term_count)
        .map_err(|_| bad("term count".into()))?
        .div_ceil(DICT_BLOCK_TERMS);
    if count != want {
        return Err(bad(format!(
            "{count} DICT blocks for {} terms",
            meta.term_count
        )));
    }
    // An entry takes at least a length byte, one term byte and an offset.
    if count > (bytes.len() - 4) / 10 {
        return Err(bad(format!("{count} DICT blocks in {} bytes", bytes.len())));
    }
    let mut out: Vec<SparseEntry> = Vec::with_capacity(count);
    let mut pos = 4usize;
    for _ in 0..count {
        let len = usize::from(
            *bytes
                .get(pos)
                .ok_or_else(|| bad("SPARSE truncated".into()))?,
        );
        if len == 0 || len > TOKEN_MAX_BYTES {
            return Err(bad(format!("a first term of {len} bytes")));
        }
        let term = bytes
            .get(pos + 1..pos + 1 + len)
            .ok_or_else(|| bad("SPARSE truncated".into()))?
            .to_vec();
        let off = bytes
            .get(pos + 1 + len..pos + 9 + len)
            .map(|b| le_u64(b, 0))
            .ok_or_else(|| bad("SPARSE truncated".into()))?;
        pos += 9 + len;
        if let Some(p) = out.last()
            && (p.first_term >= term || p.offset >= off)
        {
            return Err(bad("first terms or offsets do not ascend".into()));
        }
        if out.is_empty() && off != 0 {
            return Err(bad(format!("first DICT block at {off}")));
        }
        if off >= dict_len {
            return Err(bad(format!("a DICT block at {off} of {dict_len}")));
        }
        out.push(SparseEntry {
            first_term: term,
            offset: off,
        });
    }
    if pos != bytes.len() {
        return Err(bad(format!("{} trailing bytes", bytes.len() - pos)));
    }
    if out.is_empty() && dict_len != 0 {
        return Err(bad(format!("no DICT blocks, DICT of {dict_len} bytes")));
    }
    Ok(out)
}

impl ParsedTail {
    /// The directory, in object order: DICT, PAYLOAD, OBJECTS, SPARSE, META.
    pub fn directory(&self) -> &[DirEntry] {
        &self.directory
    }

    /// META.
    pub fn meta(&self) -> &ParsedMeta {
        &self.meta
    }

    fn section(&self, kind: u8) -> &DirEntry {
        let i = SECTION_ORDER.iter().position(|&k| k == kind).unwrap_or(0);
        &self.directory[i]
    }

    /// DICT blocks in the index.
    pub fn dict_block_count(&self) -> usize {
        self.sparse.len()
    }

    /// Block `index`'s object range, `None` past the last block.
    pub fn dict_block(&self, index: usize) -> Option<DictBlockRef> {
        let dict = self.section(section_kind::DICT);
        let start = self.sparse.get(index)?.offset;
        let end = self
            .sparse
            .get(index + 1)
            .map_or(dict.len, |next| next.offset);
        Some(DictBlockRef {
            index,
            range: dict.offset + start..dict.offset + end,
        })
    }

    /// The one DICT block that can hold `term`, `None` when no block can.
    pub fn dict_block_for(&self, term: &[u8]) -> Option<DictBlockRef> {
        if term.is_empty() || term.len() > TOKEN_MAX_BYTES {
            return None;
        }
        let after = self
            .sparse
            .partition_point(|s| s.first_term.as_slice() <= term);
        self.dict_block(after.checked_sub(1)?)
    }

    /// Decodes block `block` from exactly its range's bytes and checks it
    /// against SPARSE, META and PAYLOAD's bounds.
    pub fn dict_entries(
        &self,
        block: &DictBlockRef,
        bytes: &[u8],
    ) -> Result<Vec<DictEntry>, DidxError> {
        let bad = |r: String| corrupt(Section::Dict, r);
        if self.dict_block(block.index).as_ref() != Some(block) {
            return Err(bad(format!("block {} is not this index's", block.index)));
        }
        if bytes.len() as u64 != block.range.end - block.range.start {
            return Err(bad(format!(
                "{} bytes for a block of {}",
                bytes.len(),
                block.range.end - block.range.start
            )));
        }
        let entries = decode_dict_block(bytes)?;
        let want = if block.index + 1 < self.sparse.len() {
            DICT_BLOCK_TERMS
        } else {
            (self.meta.term_count as usize) - block.index * DICT_BLOCK_TERMS
        };
        if entries.len() != want {
            return Err(bad(format!("{} entries, expected {want}", entries.len())));
        }
        if entries.first().map(|e| &e.term) != Some(&self.sparse[block.index].first_term) {
            return Err(bad("first term differs from SPARSE".into()));
        }
        if let (Some(last), Some(next)) = (entries.last(), self.sparse.get(block.index + 1))
            && last.term >= next.first_term
        {
            return Err(bad("a term at or past the next block's first".into()));
        }
        let payload_len = self.section(section_kind::PAYLOAD).len;
        for e in &entries {
            if e.payload_offset + e.payload_len > payload_len {
                return Err(bad(format!(
                    "a payload at {} of {} bytes, PAYLOAD holds {payload_len}",
                    e.payload_offset, e.payload_len
                )));
            }
            if e.df > self.meta.total_blocks {
                return Err(bad(format!(
                    "df {} over {} blocks",
                    e.df, self.meta.total_blocks
                )));
            }
        }
        Ok(entries)
    }

    /// Looks `term` up in `block`, given exactly the bytes of `block.range`.
    pub fn lookup_term(
        &self,
        block: &DictBlockRef,
        bytes: &[u8],
        term: &[u8],
    ) -> Result<Option<DictEntry>, DidxError> {
        let entries = self.dict_entries(block, bytes)?;
        Ok(entries
            .binary_search_by(|e| e.term.as_slice().cmp(term))
            .ok()
            .map(|i| entries[i].clone()))
    }

    /// The object range of `entry`'s payload.
    pub fn payload_range(&self, entry: &DictEntry) -> Range<u64> {
        // Saturating: an entry this tail did not decode can hold any offset.
        let start = self
            .section(section_kind::PAYLOAD)
            .offset
            .saturating_add(entry.payload_offset);
        start..start.saturating_add(entry.payload_len)
    }

    /// Decodes `entry`'s payload, given exactly the bytes of
    /// [`Self::payload_range`].
    pub fn decode_payload(
        &self,
        bytes: &[u8],
        entry: &DictEntry,
    ) -> Result<CountStream, DidxError> {
        let pairs = decode_payload(bytes, entry, self.meta.total_blocks)?;
        CountStream::from_counts(pairs)
            .map_err(|e| corrupt(Section::Payload, format!("counts: {e}")))
    }

    /// Each object's ordinal range over the output's blocks, in OBJECTS order.
    pub fn object_block_ranges(&self) -> Vec<Range<u64>> {
        let mut next = 0u64;
        self.objects
            .iter()
            .map(|o| {
                let start = next;
                next += u64::from(o.block_count);
                start..next
            })
            .collect()
    }

    /// Checks what only a whole-object read can: DICT's and PAYLOAD's
    /// whole-section crc32c, every DICT block and payload, and that the
    /// payloads tile PAYLOAD. `object` is the whole object this tail was
    /// parsed from.
    pub fn verify_whole(&self, object: &[u8]) -> Result<Vec<DictEntry>, DidxError> {
        if object.len() as u64 != self.object_size {
            return Err(corrupt(
                Section::Trailer,
                "object size differs from the tail's",
            ));
        }
        let get = |r: Range<u64>, s: Section| {
            object
                .get(r.start as usize..r.end as usize)
                .ok_or_else(|| corrupt(s, "range past the object"))
        };
        for (kind, s) in [
            (section_kind::DICT, Section::Dict),
            (section_kind::PAYLOAD, Section::Payload),
        ] {
            let e = self.section(kind);
            check_crc(get(e.range(), s)?, e.crc32c, s)?;
        }
        let mut all = Vec::new();
        let mut next_payload = 0u64;
        for i in 0..self.sparse.len() {
            let block = self
                .dict_block(i)
                .ok_or_else(|| corrupt(Section::Sparse, "missing block"))?;
            for e in self.dict_entries(&block, get(block.range.clone(), Section::Dict)?)? {
                if e.payload_offset != next_payload {
                    return Err(corrupt(Section::Dict, "payloads do not tile PAYLOAD"));
                }
                next_payload += e.payload_len;
                self.decode_payload(get(self.payload_range(&e), Section::Payload)?, &e)?;
                all.push(e);
            }
        }
        if next_payload != self.section(section_kind::PAYLOAD).len {
            return Err(corrupt(Section::Payload, "bytes after the last payload"));
        }
        Ok(all)
    }
}

/// Decodes one DICT block from exactly its bytes: a zstd frame followed by
/// the frame's crc32c.
pub fn decode_dict_block(bytes: &[u8]) -> Result<Vec<DictEntry>, DidxError> {
    let bad = |r: String| corrupt(Section::Dict, r);
    if bytes.len() < 4 {
        return Err(bad("DICT block shorter than its crc32c".into()));
    }
    let (frame, crc) = bytes.split_at(bytes.len() - 4);
    check_crc(frame, le_u32(crc, 0), Section::Dict)?;
    let raw = crate::zstd_frame::decompress(frame, MAX_DICT_BLOCK_BYTES)
        .map_err(|e| bad(format!("DICT frame does not decompress: {e}")))?;
    let mut pos = 0usize;
    let v = |pos: &mut usize| get_uvarint(&raw, pos).map_err(|e| bad(e.to_string()));
    let count = v(&mut pos)?;
    if count == 0 || count > DICT_BLOCK_TERMS as u64 {
        return Err(bad(format!("{count} entries in a block")));
    }
    let mut out: Vec<DictEntry> = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let shared = v(&mut pos)?;
        let suffix = v(&mut pos)?;
        let prev = out.last().map_or(&[][..], |e| e.term.as_slice());
        // `shared` is at most 64 once the first test passes, so the
        // subtraction cannot underflow.
        if shared > prev.len() as u64 || suffix > TOKEN_MAX_BYTES as u64 - shared {
            return Err(bad(format!("front coding ({shared}, {suffix})")));
        }
        let suffix_bytes = raw
            .get(pos..pos + suffix as usize)
            .ok_or_else(|| bad("DICT block truncated".into()))?;
        pos += suffix as usize;
        let mut term = prev[..shared as usize].to_vec();
        term.extend_from_slice(suffix_bytes);
        if term.is_empty() || out.last().is_some_and(|e| e.term >= term) {
            return Err(bad("terms are empty or not strictly ascending".into()));
        }
        let df = v(&mut pos)?;
        let rows_total = v(&mut pos)?;
        let form = *raw
            .get(pos)
            .ok_or_else(|| bad("DICT block truncated".into()))?;
        pos += 1;
        let payload_offset = v(&mut pos)?;
        let payload_len = v(&mut pos)?;
        let crc = raw
            .get(pos..pos + 4)
            .ok_or_else(|| bad("DICT block truncated".into()))?;
        pos += 4;
        if df == 0 || rows_total < df || form > FORM_DENSE || payload_len == 0 {
            return Err(bad(format!(
                "entry df {df} rows_total {rows_total} form {form} payload_len {payload_len}"
            )));
        }
        if payload_offset.checked_add(payload_len).is_none() {
            return Err(bad("payload range overflows".into()));
        }
        if let Some(p) = out.last()
            && p.payload_offset + p.payload_len != payload_offset
        {
            return Err(bad("payloads in a block are not contiguous".into()));
        }
        out.push(DictEntry {
            term,
            df,
            rows_total,
            form,
            payload_offset,
            payload_len,
            payload_crc32c: le_u32(crc, 0),
        });
    }
    if pos != raw.len() {
        return Err(bad(format!("{} trailing bytes", raw.len() - pos)));
    }
    Ok(out)
}

/// Decodes a payload from exactly its bytes, for a term over `total_blocks`
/// blocks: the term's `(block, rows)` counts, blocks ascending. Checks the
/// entry's crc32c first, then that the counts agree with `df` and
/// `rows_total`.
pub fn decode_payload(
    bytes: &[u8],
    entry: &DictEntry,
    total_blocks: u64,
) -> Result<Vec<(u64, u64)>, DidxError> {
    let bad = |r: String| corrupt(Section::Payload, r);
    if bytes.len() as u64 != entry.payload_len {
        return Err(bad(format!(
            "{} bytes for a payload of {}",
            bytes.len(),
            entry.payload_len
        )));
    }
    check_crc(bytes, entry.payload_crc32c, Section::Payload)?;
    let n = usize::try_from(total_blocks).map_err(|_| bad("too many blocks".into()))?;
    if entry.df > total_blocks {
        return Err(bad(format!("df {} over {total_blocks} blocks", entry.df)));
    }
    // No capacity from `df`: it is bounded only by the payload's bytes.
    let mut out: Vec<(u64, u64)> = Vec::new();
    let mut rows = 0u64;
    let mut pos = 0usize;
    match entry.form {
        FORM_BITSET => {
            let bits = bytes
                .get(..n.div_ceil(8))
                .ok_or_else(|| bad("bitset past the payload".into()))?;
            let held: Vec<u64> = (0..total_blocks)
                .filter(|b| bits[(b / 8) as usize] & (1 << (b % 8)) != 0)
                .collect();
            if n % 8 != 0 && bits.last().is_some_and(|&l| l >> (n % 8) != 0) {
                return Err(bad("bitset bits past the last block".into()));
            }
            if held.len() as u64 != entry.df {
                return Err(bad(format!(
                    "bitset holds {} blocks, the entry {}",
                    held.len(),
                    entry.df
                )));
            }
            pos = bits.len();
            let runs = held.len().div_ceil(PACK_RUN);
            if bytes.len() - pos < runs {
                return Err(bad("packed runs past the payload".into()));
            }
            let mut held = held.into_iter();
            for r in 0..runs {
                let len = (entry.df as usize - r * PACK_RUN).min(PACK_RUN);
                unpack_run(bytes, &mut pos, len, |m| {
                    let c = m
                        .checked_add(1)
                        .ok_or_else(|| bad("count overflows".into()))?;
                    let b = held
                        .next()
                        .ok_or_else(|| bad("count past the bitset".into()))?;
                    rows = rows
                        .checked_add(c)
                        .ok_or_else(|| bad("rows overflow".into()))?;
                    out.push((b, c));
                    Ok(())
                })?;
            }
        }
        FORM_DENSE => {
            let runs = n.div_ceil(PACK_RUN);
            if bytes.len() < runs {
                return Err(bad("packed runs past the payload".into()));
            }
            let mut b = 0u64;
            for r in 0..runs {
                let len = (n - r * PACK_RUN).min(PACK_RUN);
                unpack_run(bytes, &mut pos, len, |c| {
                    if c > 0 {
                        if out.len() as u64 == entry.df {
                            return Err(bad(format!(
                                "dense vector holds over {} blocks",
                                entry.df
                            )));
                        }
                        rows = rows
                            .checked_add(c)
                            .ok_or_else(|| bad("rows overflow".into()))?;
                        out.push((b, c));
                    }
                    b += 1;
                    Ok(())
                })?;
            }
            if out.len() as u64 != entry.df {
                return Err(bad(format!(
                    "dense vector holds {} blocks, the entry {}",
                    out.len(),
                    entry.df
                )));
            }
        }
        other => return Err(bad(format!("payload form {other}"))),
    }
    if pos != bytes.len() {
        return Err(bad(format!("{} trailing payload bytes", bytes.len() - pos)));
    }
    if rows != entry.rows_total {
        return Err(bad(format!(
            "counts sum to {rows}, the entry's rows_total is {}",
            entry.rows_total
        )));
    }
    Ok(out)
}

/// The payload form [`encode_count_index`] picks for `counts` over
/// `total_blocks` blocks, and both forms' sizes `(bitset, dense)`. Exposed
/// so tests pin the tie rule.
pub fn payload_form_for(
    counts: &[(u64, u64)],
    total_blocks: u64,
) -> Result<(u8, usize, usize), DidxError> {
    let (bitset, dense) = payload_forms(counts, total_blocks)?;
    let mut out = Vec::new();
    let form = encode_payload(counts, total_blocks, &mut out)?;
    Ok((form, bitset.len(), dense.len()))
}
