//! Log record model, fixed column ids, and the resolved-row form the object
//! writer feeds to the block encoder (docs/log-segment-format.md).
//!
//! [`LogRecord`] is the caller-facing record. [`ResolvedRow`] is its
//! storage-facing shape: the stream id replaced by its dense `stream_ref`, and
//! every dynamic attribute already mapped to a `(column_id, value)` typed
//! slot, with overflow attributes canonicalized into `attrs_raw`. The writer
//! (task 12) produces [`ResolvedRow`]s; [`crate::block`] encodes them.

use ravel_types::logstream::{AttrValue, LogStreamId, canonical_attr_bytes};

use crate::error::LogSegError;
use crate::page_dir::PageDir;
use crate::varint::{get_ivarint, get_uvarint, put_uvarint};

// Fixed column ids (docs/log-segment-format.md FIELD_DIR). These occupy the
// reserved ids 0..=9 and never appear in FIELD_DIR; dynamic attribute columns
// start at [`FIRST_DYNAMIC_COL`].
pub const COL_TS: u32 = 0;
pub const COL_OBSERVED_TS: u32 = 1;
pub const COL_STREAM_REF: u32 = 2;
pub const COL_SEVERITY_NUM: u32 = 3;
pub const COL_SEVERITY_TEXT: u32 = 4;
pub const COL_BODY: u32 = 5;
pub const COL_TRACE_ID: u32 = 6;
pub const COL_SPAN_ID: u32 = 7;
pub const COL_FLAGS: u32 = 8;
pub const COL_ATTRS_RAW: u32 = 9;
/// First column id available to dynamic attribute columns.
pub const FIRST_DYNAMIC_COL: u32 = 10;

/// Fixed byte width of a trace id.
pub const TRACE_ID_WIDTH: usize = 16;
/// Fixed byte width of a span id.
pub const SPAN_ID_WIDTH: usize = 8;

/// Builds the [`LogRecord::stream_attrs`] blob for a resource+scope: exactly
/// the bytes `log_stream_id` hashes after its domain string
/// (docs/log-segment-format.md "STREAM_DIR"), in this order:
///
/// ```text
/// canonical_attr_bytes(resource_attrs)
/// varint(len(scope_name))    scope_name    (UTF-8, no terminator)
/// varint(len(scope_version)) scope_version (UTF-8, no terminator)
/// canonical_attr_bytes(scope_attrs)
/// ```
///
/// So for any resource+scope,
/// `blake3("ravel-logstream-v1" || stream_attrs_bytes(..))` truncated to 16
/// bytes is the [`LogStreamId`] that
/// [`ravel_types::logstream::log_stream_id`] returns for the same input: the
/// blob stored in STREAM_DIR is the hash preimage, so stream identity is
/// verifiable from the object alone.
///
/// Both attribute sets are self-delimiting (each carries a leading entry
/// count) and both scope strings are length-prefixed, so the concatenation is
/// injective: no two distinct resource+scope inputs produce the same blob.
pub fn stream_attrs_bytes(
    resource_attrs: &[(String, AttrValue)],
    scope_name: &str,
    scope_version: &str,
    scope_attrs: &[(String, AttrValue)],
) -> Vec<u8> {
    let mut out = canonical_attr_bytes(resource_attrs);
    put_uvarint(&mut out, scope_name.len() as u64);
    out.extend_from_slice(scope_name.as_bytes());
    put_uvarint(&mut out, scope_version.len() as u64);
    out.extend_from_slice(scope_version.as_bytes());
    out.extend_from_slice(&canonical_attr_bytes(scope_attrs));
    out
}

/// [`stream_attrs_bytes`] with the scope name and version taken as raw bytes,
/// so a test can build the non-UTF-8 blob a malformed producer could hand the
/// writer.
#[cfg(test)]
pub(crate) fn stream_attrs_bytes_raw_scope(
    resource_attrs: &[(String, AttrValue)],
    scope_name: &[u8],
    scope_version: &[u8],
    scope_attrs: &[(String, AttrValue)],
) -> Vec<u8> {
    let mut out = canonical_attr_bytes(resource_attrs);
    put_uvarint(&mut out, scope_name.len() as u64);
    out.extend_from_slice(scope_name);
    put_uvarint(&mut out, scope_version.len() as u64);
    out.extend_from_slice(scope_version);
    out.extend_from_slice(&canonical_attr_bytes(scope_attrs));
    out
}

/// The deepest nesting level admission may accept, in the units
/// [`attr_value_fits_storage`] states. The `stream_attrs` decoder enforces it
/// too, so hostile nesting cannot exhaust the stack. The `attrs_raw` decoder
/// reads more under its own, looser bounds, so values written before this
/// rule stay readable.
pub const MAX_ATTR_DEPTH: u32 = 32;

/// The most entries one attribute set, map or list may hold. Both decoders
/// (`stream_attrs` and `attrs_raw`) refuse a count above it before allocating,
/// and [`attr_value_fits_storage`] refuses a map or list holding more.
pub const MAX_ATTR_ENTRIES: u64 = 1 << 20;

/// Whether `value`, stored as one entry of a top-level attribute set, passes
/// every check the `stream_attrs` decoder applies to a value: it nests
/// shallowly enough, and no map or list in it holds more than
/// [`MAX_ATTR_ENTRIES`] entries.
///
/// The depth accounting: a top-level attribute set sits at level 0 and each
/// of its values at level 1. A list's elements sit one level below the list.
/// A map costs two levels: its entry set sits one level below the map, and
/// the entry values one level below that. A value fits when no value and no
/// map entry set it contains sits past [`MAX_ATTR_DEPTH`]. So 15 nested maps
/// around a scalar fit and 16 do not; 31 nested lists around a scalar fit and
/// 32 do not; 30 nested lists around an empty map fit and 31 do not.
///
/// The `stream_attrs` decoder ([`decode_stream_attrs`]) accepts an encoded
/// attribute set of at most [`MAX_ATTR_ENTRIES`] entries exactly when every
/// value in it satisfies this predicate, and its other refusals (truncation,
/// an unknown tag, text that is not UTF-8) cannot arise from encoding an
/// [`AttrValue`]. OTLP admission (`ravel-otlp`) holds resource, scope and
/// record attributes to it, so an admitted value is never refused by the
/// writer or by either decoder. The `attrs_raw` decoder, and the writer's
/// check on `attrs_raw`, accept every value that satisfies it and more
/// besides, since stored objects carry values written under an older bound.
pub fn attr_value_fits_storage(value: &AttrValue) -> bool {
    value_fits_at(value, 1)
}

/// [`attr_value_fits_storage`] for a value at `depth`. Returns as soon as a
/// level passes the cap, so recursion never goes deeper than
/// [`MAX_ATTR_DEPTH`].
fn value_fits_at(value: &AttrValue, depth: u32) -> bool {
    if depth > MAX_ATTR_DEPTH {
        return false;
    }
    match value {
        AttrValue::List(items) => {
            items.len() as u64 <= MAX_ATTR_ENTRIES
                && items.iter().all(|v| value_fits_at(v, depth + 1))
        }
        AttrValue::Map(entries) => {
            depth < MAX_ATTR_DEPTH
                && entries.len() as u64 <= MAX_ATTR_ENTRIES
                && entries.iter().all(|(_, v)| value_fits_at(v, depth + 2))
        }
        _ => true,
    }
}

/// The decoded form of a [`LogRecord::stream_attrs`] blob: the resource
/// attribute set, scope name and version, and the scope attribute set, exactly
/// as [`stream_attrs_bytes`] encoded them (the inverse of that function).
#[derive(Clone, Debug, PartialEq)]
pub struct StreamAttrs {
    pub resource: Vec<(String, AttrValue)>,
    pub scope_name: String,
    pub scope_version: String,
    pub scope_attrs: Vec<(String, AttrValue)>,
}

/// Decodes a [`LogRecord::stream_attrs`] blob into its structured form
/// ([`stream_attrs_bytes`]'s inverse). Every [`AttrValue`] variant round-trips
/// exactly, including a nested `List`/`Map` and an `F64`'s exact bit pattern (a
/// NaN payload or -0.0 survives, since the encoding stores `to_bits` verbatim).
/// Corrupt input (a truncated blob, an over-long length prefix, an unknown
/// value tag, a key, string value, scope name or scope version that is not
/// UTF-8) is a typed [`LogSegError::Corrupted`], never a panic.
///
/// This is the one definition of a valid blob:
/// [`crate::reader::stream_attr_pairs`] is implemented on it and refuses
/// exactly what it refuses, with the same error, and the writer validates every
/// STREAM_DIR blob through that function.
pub fn decode_stream_attrs(blob: &[u8]) -> Result<StreamAttrs, LogSegError> {
    let mut pos = 0usize;
    let resource = decode_attr_set(blob, &mut pos, 0)?;
    let scope_name = decode_len_prefixed_string(blob, &mut pos)?;
    let scope_version = decode_len_prefixed_string(blob, &mut pos)?;
    let scope_attrs = decode_attr_set(blob, &mut pos, 0)?;
    Ok(StreamAttrs {
        resource,
        scope_name,
        scope_version,
        scope_attrs,
    })
}

/// v1 stringification of a dynamic attribute value, used to render `attrs`
/// map values to text. Scalar values render to their natural text; `Bytes`,
/// `List`, and `Map` render to the lowercase hex of their canonical encoding, a
/// deterministic, injective form pending a richer typed column.
pub fn attr_value_to_string(v: &AttrValue) -> String {
    match v {
        AttrValue::Str(s) => s.clone(),
        AttrValue::I64(i) => i.to_string(),
        AttrValue::F64(f) => f.to_string(),
        AttrValue::Bool(b) => b.to_string(),
        AttrValue::Bytes(b) => hex_lower(b),
        AttrValue::List(_) | AttrValue::Map(_) => hex_lower(&canonical_attr_bytes(
            std::slice::from_ref(&(String::new(), v.clone())),
        )),
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        // Writing to a String never fails.
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn decode_attr_set(
    buf: &[u8],
    pos: &mut usize,
    depth: u32,
) -> Result<Vec<(String, AttrValue)>, LogSegError> {
    if depth > MAX_ATTR_DEPTH {
        return Err(corrupt("stream_attrs nesting too deep"));
    }
    let count = get_uvarint(buf, pos)?;
    if count > MAX_ATTR_ENTRIES {
        return Err(corrupt("stream_attrs entry count over cap"));
    }
    let mut out = Vec::new();
    for _ in 0..count {
        let klen = usize_of(get_uvarint(buf, pos)?)?;
        let kstart = *pos;
        advance(buf, pos, klen)?;
        let key = std::str::from_utf8(&buf[kstart..*pos])
            .map_err(|_| corrupt("stream_attrs key not utf-8"))?
            .to_string();
        let value = decode_value(buf, pos, depth + 1)?;
        out.push((key, value));
    }
    Ok(out)
}

/// Decodes one encoded attribute value at `pos` (frozen grammar,
/// `ravel_types::logstream`: 1=Str 2=I64 3=F64 4=Bool 5=Bytes 6=List 7=Map),
/// advancing `pos` past it.
fn decode_value(buf: &[u8], pos: &mut usize, depth: u32) -> Result<AttrValue, LogSegError> {
    if depth > MAX_ATTR_DEPTH {
        return Err(corrupt("stream_attrs nesting too deep"));
    }
    let tag = read_u8(buf, pos)?;
    Ok(match tag {
        1 => {
            let len = usize_of(get_uvarint(buf, pos)?)?;
            let start = *pos;
            advance(buf, pos, len)?;
            let s = std::str::from_utf8(&buf[start..*pos])
                .map_err(|_| corrupt("stream_attrs str not utf-8"))?
                .to_string();
            AttrValue::Str(s)
        }
        2 => AttrValue::I64(get_ivarint(buf, pos)?),
        3 => {
            let start = *pos;
            advance(buf, pos, 8)?;
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[start..*pos]);
            AttrValue::F64(f64::from_bits(u64::from_le_bytes(b)))
        }
        4 => AttrValue::Bool(read_u8(buf, pos)? != 0),
        5 => {
            let len = usize_of(get_uvarint(buf, pos)?)?;
            let start = *pos;
            advance(buf, pos, len)?;
            AttrValue::Bytes(buf[start..*pos].to_vec())
        }
        6 => {
            let n = get_uvarint(buf, pos)?;
            if n > MAX_ATTR_ENTRIES {
                return Err(corrupt("stream_attrs list length over cap"));
            }
            let mut items = Vec::new();
            for _ in 0..n {
                items.push(decode_value(buf, pos, depth + 1)?);
            }
            AttrValue::List(items)
        }
        7 => AttrValue::Map(decode_attr_set(buf, pos, depth + 1)?),
        _ => return Err(corrupt("bad stream_attrs value tag")),
    })
}

fn decode_len_prefixed_string(buf: &[u8], pos: &mut usize) -> Result<String, LogSegError> {
    let len = usize_of(get_uvarint(buf, pos)?)?;
    let start = *pos;
    advance(buf, pos, len)?;
    std::str::from_utf8(&buf[start..*pos])
        .map(|s| s.to_string())
        .map_err(|_| corrupt("stream_attrs scope name/version not utf-8"))
}

fn read_u8(buf: &[u8], pos: &mut usize) -> Result<u8, LogSegError> {
    let b = *buf
        .get(*pos)
        .ok_or_else(|| corrupt("stream_attrs truncated"))?;
    *pos += 1;
    Ok(b)
}

fn advance(buf: &[u8], pos: &mut usize, n: usize) -> Result<(), LogSegError> {
    let end = pos
        .checked_add(n)
        .ok_or_else(|| corrupt("stream_attrs length overflow"))?;
    if end > buf.len() {
        return Err(corrupt("stream_attrs truncated"));
    }
    *pos = end;
    Ok(())
}

fn usize_of(v: u64) -> Result<usize, LogSegError> {
    usize::try_from(v).map_err(|_| corrupt("stream_attrs length exceeds usize"))
}

fn corrupt(what: &str) -> LogSegError {
    LogSegError::Corrupted(format!("stream_attrs: {what}"))
}

/// A single log record as handed to the writer.
#[derive(Clone, Debug, PartialEq)]
pub struct LogRecord {
    pub stream_id: LogStreamId,
    /// The canonical resource+scope bytes `stream_id` was derived from, as
    /// built by [`stream_attrs_bytes`]. The writer stores these verbatim as the
    /// STREAM_DIR blob for this stream, which is what makes stream identity
    /// recoverable from the object; every record sharing a `stream_id` must
    /// carry identical bytes here or
    /// [`crate::error::LogSegError::InconsistentStreamAttrs`] rejects the
    /// whole object.
    pub stream_attrs: Vec<u8>,
    pub ts_ns: i64,
    pub observed_ts_ns: i64,
    pub severity_num: u8,
    pub severity_text: String,
    pub body: String,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub flags: u32,
    pub attrs: Vec<(String, AttrValue)>,
}

/// The type a dynamic attribute column carries (docs/log-segment-format.md
/// FIELD_DIR). A key observed with two value types yields two columns
/// (per-type splitting).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[repr(u8)]
pub enum FieldType {
    Str = 1,
    I64 = 2,
    F64 = 3,
    Bool = 4,
    Bytes = 5,
}

impl FieldType {
    /// Maps a stored type byte to a [`FieldType`]; an unknown byte is the
    /// caller's to reject as `Corrupted`.
    pub fn from_u8(v: u8) -> Option<FieldType> {
        Some(match v {
            1 => FieldType::Str,
            2 => FieldType::I64,
            3 => FieldType::F64,
            4 => FieldType::Bool,
            5 => FieldType::Bytes,
            _ => return None,
        })
    }

    /// The stored type byte.
    pub fn to_u8(self) -> u8 {
        self as u8
    }
}

/// One dynamic attribute value, already resolved to its storage type. `Str`
/// and `Bytes` both carry byte strings; `F64` carries `f64::to_bits`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnValue {
    I64(i64),
    F64(u64),
    Bool(bool),
    Str(Vec<u8>),
    Bytes(Vec<u8>),
}

impl ColumnValue {
    /// The column type this value stores under.
    pub fn field_type(&self) -> FieldType {
        match self {
            ColumnValue::I64(_) => FieldType::I64,
            ColumnValue::F64(_) => FieldType::F64,
            ColumnValue::Bool(_) => FieldType::Bool,
            ColumnValue::Str(_) => FieldType::Str,
            ColumnValue::Bytes(_) => FieldType::Bytes,
        }
    }
}

/// Canonical byte encoding of a single attribute value, used to store `List`
/// and `Map` values in a `Bytes` column and to compare them for equality. It
/// wraps the value in a one-entry attribute set so the frozen
/// [`canonical_attr_bytes`] grammar (ravel-types) does the encoding; the
/// wrapper key is constant so the mapping stays injective over values.
pub fn canonical_value_bytes(value: &AttrValue) -> Vec<u8> {
    canonical_attr_bytes(std::slice::from_ref(&(String::new(), value.clone())))
}

/// Maps an [`AttrValue`] to the column type and resolved value it stores
/// under. `List` and `Map` canonicalize into a `Bytes` column
/// (docs/log-segment-format.md: nested values are canonically encoded and
/// typed `Bytes`).
pub fn resolve_value(value: &AttrValue) -> (FieldType, ColumnValue) {
    match value {
        AttrValue::Str(s) => (FieldType::Str, ColumnValue::Str(s.clone().into_bytes())),
        AttrValue::I64(v) => (FieldType::I64, ColumnValue::I64(*v)),
        AttrValue::F64(f) => (FieldType::F64, ColumnValue::F64(f.to_bits())),
        AttrValue::Bool(b) => (FieldType::Bool, ColumnValue::Bool(*b)),
        AttrValue::Bytes(b) => (FieldType::Bytes, ColumnValue::Bytes(b.clone())),
        other => (
            FieldType::Bytes,
            ColumnValue::Bytes(canonical_value_bytes(other)),
        ),
    }
}

/// A [`LogRecord`] resolved for storage: dense `stream_ref`, dynamic columns
/// mapped to `(column_id, value)`, and any overflow attributes canonicalized
/// into `attrs_raw`.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedRow {
    pub stream_ref: u32,
    pub ts_ns: i64,
    pub observed_ts_ns: i64,
    pub severity_num: u8,
    pub severity_text: String,
    pub body: String,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub flags: u32,
    /// Canonical bytes of the attributes that overflowed the dynamic-column
    /// budget, present only when this row had any. Stored in [`COL_ATTRS_RAW`].
    pub attrs_raw: Option<Vec<u8>>,
    /// Resolved dynamic columns, `(column_id, value)`. A column id appears at
    /// most once per row.
    pub columns: Vec<(u32, ColumnValue)>,
    /// The merged-view values this row contributes to POSTINGS, one
    /// `(column_id, value)` per indexed field the row carries after merging its
    /// resource, scope, and per-record attributes (the record winning on a key
    /// collision), keyed by the same dynamic column the value's type resolves
    /// to. Empty when the writer was given no indexed fields, or the row's
    /// merged value for an indexed field has no matching dynamic column. This
    /// is what makes a v2 POSTINGS list index the merged attribute view rather
    /// than the per-record layer alone (docs/adrs/0049-rlog-postings.md
    /// amendment 2026-08-03); it never affects block encoding, only postings
    /// accumulation.
    pub indexed_terms: Vec<(u32, ColumnValue)>,
    /// The resolved merged-view value of each NumStat-eligible attribute name
    /// this row resolves, keyed by the dynamic column the *value's* type
    /// resolves to, `(column_id, value)`, at most one entry per column id.
    ///
    /// This is what [`crate::block::write_block`] folds into a block's
    /// `NumStat` min/max, and it is deliberately not the same thing as
    /// [`ResolvedRow::columns`] (ADR-0095). The value is the one the read side
    /// reports for the name: the record's resource and scope layer, then its
    /// own attributes overriding, and within its own attributes the two-tier
    /// winner `writer::StampScratch::finish` computes when it carries the name
    /// more than once (two types, or a same-type duplicate that spilled into
    /// `attrs_raw`). A declared typed column materializes a value only when
    /// that resolved value's type matches, so a row whose resolved value for a
    /// name is of some other type has no entry for that name's numeric column
    /// here and contributes to the stat's `null_count` exactly as an absent
    /// attribute does, rather than contributing a value the reader will never
    /// produce.
    ///
    /// A name the row carries only on its resource or scope still has an entry:
    /// a reader resolves that stream-level value for the row, so the stat has
    /// to bound it (that is the same shape `indexed_terms` indexes).
    ///
    /// Empty when the object has no I64/F64/Bool dynamic column, or the row
    /// resolves none of those names. Absence is always a null contribution,
    /// never a fallback to the raw columnar value: a fallback would silently
    /// restore the pre-v3 semantics for any producer that forgot to populate
    /// this.
    pub stat_winners: Vec<(u32, ColumnValue)>,
}

/// Selects the field a predicate arm applies to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldSel {
    Body,
    SeverityText,
    /// The attribute of this name. Never a body path's column, whatever the
    /// name is.
    Attr(String),
    /// The value at this path of object keys, outermost first, in the JSON body
    /// (ADR-5699), at the type the arm's value has. Never an attribute, whatever
    /// its name is.
    ///
    /// An object that lists the `(path, type)` pair holds the values in a
    /// column, and the arm prunes by that column's index entries. Any other
    /// object prunes nothing for the arm, one that lists the path at another
    /// type included: its values are in the body text. In the exact `content`
    /// channel a row of such an object is tested on its body text.
    BodyPath(Vec<String>),
}

/// The boolean tree of a [`Predicate::HasWordTree`]. An empty `And` is true
/// and an empty `Or` false.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WordTree {
    /// The phrase match of this word against the field, as
    /// [`crate::phrase::phrase_match`] decides it.
    Leaf(String),
    And(Vec<WordTree>),
    Or(Vec<WordTree>),
    Not(Box<WordTree>),
}

/// A scan predicate. `And` is the only combinator; every arm prunes
/// independently and the surviving blocks are re-evaluated exactly per row
/// (docs/log-segment-format.md "Pruning soundness").
#[derive(Clone, Debug, PartialEq)]
pub enum Predicate {
    And(Vec<Predicate>),
    /// Inclusive timestamp range on `ts_ns`.
    TsRange {
        min_ns: i64,
        max_ns: i64,
    },
    StreamIn(Vec<LogStreamId>),
    HasWord {
        field: FieldSel,
        word: String,
    },
    /// The OR of [`Predicate::HasWord`] on one field over `words` (ADR-5009
    /// decision 3): a row matches when any word's phrase matches the field,
    /// and an empty `words` matches no row. The field is tokenized once per
    /// row for all the words.
    ///
    /// A block may hold a match only if, for at least one word, every token
    /// of that word passes the block's bloom. A word with no tokens matches
    /// every row whose field is present, as `HasWord` does, so it disables
    /// bloom pruning for the arm.
    AnyHasWord {
        field: FieldSel,
        words: Vec<String>,
    },
    /// A boolean tree of [`Predicate::HasWord`] on one field (ADR-5086
    /// decision 3): a row matches when `tree` is true with each
    /// [`WordTree::Leaf`] read as the phrase match of its word against the
    /// field. A row whose field is absent matches nothing. The field is
    /// tokenized once per row for every leaf
    /// ([`crate::phrase::WordTreeMatcher`]).
    ///
    /// A block may hold a match unless its bloom proves the tree false: a
    /// leaf is possibly true when every token of its word passes the bloom,
    /// a leaf with no tokens and any `Not` subtree are unknown and so
    /// possibly true, an `And` is false when some child is, and an `Or` only
    /// when every child is.
    HasWordTree {
        field: FieldSel,
        tree: WordTree,
    },
    /// A regex, `LIKE` or `ILIKE` match on the body, or its negation
    /// (ADR-5086 decision 4): a row matches when
    /// [`BodyMatch::matches_cell`](crate::body_match::BodyMatch::matches_cell)
    /// accepts its body, an absent body reading as the empty string. It
    /// prunes no block and reads neither BLOOM nor POSTINGS.
    BodyMatch(crate::body_match::BodyMatch),
    Equals {
        field: FieldSel,
        value: AttrValue,
    },
    /// `key LIKE '%needle%'`, or `NOT LIKE` when `negated`, on the attribute
    /// `key` read as a declared `Str` column (ADR-2773, contains-arm
    /// amendment). The value tested is the record's `Str` cell when it is
    /// present and UTF-8; otherwise the stream's resource or scope `Str`
    /// value for `key`; otherwise NULL, which neither `LIKE` nor `NOT LIKE`
    /// keeps. The test is a byte-substring test, which for UTF-8 text and a
    /// UTF-8 needle is a character-substring test. An empty needle matches
    /// every non-NULL value.
    ///
    /// A row whose `key` the merged view resolves through anything other than
    /// that cell or the stream value (a present cell of another type, or an
    /// `attrs_raw` entry) is kept whatever the test says, so the arm is exact
    /// on the rows it drops and the caller re-evaluates the rows it keeps.
    Contains {
        key: String,
        needle: String,
        negated: bool,
    },
    /// Prune-only inclusive numeric range on a dynamic numeric column
    /// (I64/F64/Bool), selected by attribute name or body path and exact column
    /// type.
    ///
    /// `min`/`max` are inclusive bounds in the same bit-pattern encoding
    /// [`crate::block::NumStat`] stores: an `i64` as its two's-complement `u64`,
    /// an `f64` as `to_bits`, a `bool` as `0`/`1`. `None` is an open end.
    ///
    /// This arm may drive block pruning ONLY, through
    /// [`crate::RlogReader::scan_blocks`]'s `prune` channel (exactly like the
    /// POSTINGS `Equals` prune channel). It is never an exact per-row filter:
    /// the caller (the SQL layer, not this crate) re-evaluates the real,
    /// exactly-typed and exactly-bounded range above the scan. Placing it in the
    /// `content` channel matches every row rather than filtering (ADR-0095
    /// decision 6, ADR-0013).
    ///
    /// An `f64` bound is ordered by [`crate::block::NumStat`]'s own
    /// `total_cmp`-based comparison, under which `-0.0 < +0.0` and NaN sorts to
    /// an extreme -- both disagree with SQL's float equality. A caller building
    /// a range that should include zero MUST widen it to cover both zero bit
    /// patterns explicitly, and MUST NOT construct a NaN bound (this pruning
    /// layer has no way to detect or reject one; a NaN bound silently prunes
    /// either everything or nothing depending on its sign bit). Neither case is
    /// reachable through any caller in this crate today; this is a contract
    /// note for the first caller that builds one (ADR-0095 decision 6's
    /// planner-side consumer, tracked separately).
    NumRange {
        field: FieldSel,
        ty: FieldType,
        min: Option<u64>,
        max: Option<u64>,
    },
    /// Prune-only `field <> value` on the attribute's or body path's dynamic
    /// `I64` column (ADR-0095, prune-only not-equal amendment).
    ///
    /// Resolved like [`Predicate::NumRange`] with `ty` fixed to `I64`, and
    /// bound by the same contract: it drives block pruning ONLY, through the
    /// `prune` channel, and matches every row in `content`. A block is pruned
    /// when its stat for the column has `min == max == value`: every non-NULL
    /// resolved value equals `value`, and NULL never satisfies `<>`. The caller
    /// re-evaluates the exact `<>` above the scan.
    NumNotEq {
        field: FieldSel,
        value: i64,
    },
    /// Prune-only `trace_id IS NOT NULL`.
    ///
    /// Drives block pruning ONLY, through the `prune` channel, and matches
    /// every row in `content`. A block is pruned when PAGE_DIR lists no
    /// `trace_id` page for it: a column absent from every row of a block has
    /// no page. A block where only some rows carry a trace id is kept, so the
    /// caller re-evaluates the exact test above the scan.
    TraceIdPresent,
}

impl Predicate {
    /// Whether this prune arm, or an arm of the conjunction it is, is
    /// [`Predicate::TraceIdPresent`].
    fn requires_trace_id(&self) -> bool {
        match self {
            Predicate::And(arms) => arms.iter().any(Predicate::requires_trace_id),
            Predicate::TraceIdPresent => true,
            _ => false,
        }
    }

    /// Applies the [`Predicate::TraceIdPresent`] arm of the prune list
    /// `prune` to `blocks`: drops every block with no `trace_id` page in
    /// `page_dir` and returns how many it dropped. Does nothing when the list
    /// holds no such arm.
    ///
    /// Shared by [`RlogReader::scan_blocks`](crate::RlogReader::scan_blocks)
    /// and the query-side plan and fetch, so all of them keep the same blocks.
    pub fn prune_by_trace_id_presence(
        prune: &[Predicate],
        page_dir: &PageDir,
        blocks: &mut Vec<usize>,
    ) -> u32 {
        if !prune.iter().any(Predicate::requires_trace_id) {
            return 0;
        }
        page_dir.retain_blocks_with_page(COL_TRACE_ID, blocks)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use proptest::prelude::*;
    use ravel_types::logstream::log_stream_id;

    use super::*;

    fn resource() -> Vec<(String, AttrValue)> {
        vec![
            ("service.name".into(), AttrValue::Str("api".into())),
            ("host".into(), AttrValue::Str("h1".into())),
        ]
    }

    fn scope_attrs() -> Vec<(String, AttrValue)> {
        vec![("lib".into(), AttrValue::I64(7))]
    }

    #[test]
    fn stream_attrs_bytes_is_the_hash_preimage() {
        let blob = stream_attrs_bytes(&resource(), "scope.name", "1.2.3", &scope_attrs());
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"ravel-logstream-v1");
        hasher.update(&blob);
        let digest = hasher.finalize();
        let expected = log_stream_id(&resource(), "scope.name", "1.2.3", &scope_attrs());
        assert_eq!(&digest.as_bytes()[..16], &expected.0);
    }

    #[test]
    fn stream_attrs_bytes_matches_the_documented_layout() {
        let blob = stream_attrs_bytes(&resource(), "sc", "1", &scope_attrs());
        let mut want = canonical_attr_bytes(&resource());
        want.push(2); // len("sc")
        want.extend_from_slice(b"sc");
        want.push(1); // len("1")
        want.extend_from_slice(b"1");
        want.extend_from_slice(&canonical_attr_bytes(&scope_attrs()));
        assert_eq!(blob, want);
    }

    #[test]
    fn stream_attrs_bytes_is_attribute_order_insensitive() {
        let mut reversed = resource();
        reversed.reverse();
        assert_eq!(
            stream_attrs_bytes(&resource(), "sc", "1", &[]),
            stream_attrs_bytes(&reversed, "sc", "1", &[])
        );
    }

    #[test]
    fn stream_attrs_bytes_separates_scope_name_from_version() {
        // Length prefixes keep the concatenation injective: "ab"+"c" and
        // "a"+"bc" must not produce the same blob.
        assert_ne!(
            stream_attrs_bytes(&[], "ab", "c", &[]),
            stream_attrs_bytes(&[], "a", "bc", &[])
        );
    }

    #[test]
    fn attr_value_to_string_renders_each_type() {
        assert_eq!(attr_value_to_string(&AttrValue::Str("api".into())), "api");
        assert_eq!(attr_value_to_string(&AttrValue::I64(-42)), "-42");
        assert_eq!(attr_value_to_string(&AttrValue::Bool(true)), "true");
        assert_eq!(
            attr_value_to_string(&AttrValue::Bytes(vec![0xab, 0x01])),
            "ab01"
        );
        // Bytes/List/Map render as lowercase hex of the canonical encoding,
        // never the natural text.
        let list = AttrValue::List(vec![AttrValue::Str("a".into())]);
        let want = {
            use std::fmt::Write as _;
            let mut s = String::new();
            for b in canonical_attr_bytes(std::slice::from_ref(&(String::new(), list.clone()))) {
                let _ = write!(s, "{b:02x}");
            }
            s
        };
        assert_eq!(attr_value_to_string(&list), want);
    }

    #[test]
    fn decode_stream_attrs_rejects_truncated_blob() {
        let blob = stream_attrs_bytes(&[("k".into(), AttrValue::Str("v".into()))], "s", "1", &[]);
        let err = decode_stream_attrs(&blob[..blob.len() - 1]).unwrap_err();
        assert!(matches!(err, LogSegError::Corrupted(_)), "got {err:?}");
    }

    #[test]
    fn decode_stream_attrs_rejects_bad_length_prefix() {
        // One resource entry whose key length varint claims a length far
        // beyond the buffer.
        let blob = vec![1u8, 0x80, 0x80, 0x80, 0x80, 0x01];
        let err = decode_stream_attrs(&blob).unwrap_err();
        assert!(matches!(err, LogSegError::Corrupted(_)), "got {err:?}");
    }

    fn corrupted_message(err: LogSegError) -> String {
        match err {
            LogSegError::Corrupted(msg) => msg,
            other => panic!("expected Corrupted, got {other:?}"),
        }
    }

    /// `stream_attr_pairs` refuses `blob` with exactly the error
    /// `decode_stream_attrs` returns for it.
    fn assert_both_refuse(blob: &[u8]) {
        let want = corrupted_message(decode_stream_attrs(blob).expect_err("decode_stream_attrs"));
        let got = corrupted_message(
            crate::reader::stream_attr_pairs(blob)
                .expect_err("stream_attr_pairs must refuse what decode_stream_attrs refuses"),
        );
        assert_eq!(got, want);
    }

    #[test]
    fn stream_attr_pairs_refuses_a_non_utf8_scope_name() {
        let blob = stream_attrs_bytes_raw_scope(&resource(), b"sc\xff", b"1", &scope_attrs());
        assert_both_refuse(&blob);
    }

    #[test]
    fn stream_attr_pairs_refuses_a_non_utf8_scope_version() {
        let blob = stream_attrs_bytes_raw_scope(&resource(), b"sc", b"1\xc3", &scope_attrs());
        assert_both_refuse(&blob);
    }

    /// The nesting cap counts every map and list level, the same in both
    /// functions: 20 nested maps is past `MAX_ATTR_DEPTH` for the decoder.
    #[test]
    fn stream_attr_pairs_refuses_nesting_past_the_depth_cap() {
        let mut nested = AttrValue::I64(1);
        for _ in 0..20 {
            nested = AttrValue::Map(vec![("m".into(), nested)]);
        }
        let blob = stream_attrs_bytes(&[("deep".into(), nested)], "sc", "1", &[]);
        assert_both_refuse(&blob);
    }

    /// `levels` maps (or lists) nested around `leaf`, built without recursion.
    fn nest(levels: usize, map: bool, leaf: AttrValue) -> AttrValue {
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

    /// Whether `value`, as the one resource attribute of a `stream_attrs` blob,
    /// decodes, and whether it decodes as the one `attrs_raw` attribute; each
    /// decoded value must be `value` itself.
    fn decodes_under_each(value: &AttrValue) -> (bool, bool) {
        let pairs = vec![("k".to_string(), value.clone())];
        let stream = decode_stream_attrs(&stream_attrs_bytes(&pairs, "s", "1", &[]));
        let raw = crate::reader::decode_canonical_attrs(&canonical_attr_bytes(&pairs));
        if let Ok(d) = &stream {
            assert_eq!(
                canonical_attr_bytes(&d.resource),
                canonical_attr_bytes(&pairs)
            );
        }
        if let Ok(d) = &raw {
            assert_eq!(canonical_attr_bytes(d), canonical_attr_bytes(&pairs));
        }
        (stream.is_ok(), raw.is_ok())
    }

    /// The depth rule at its boundary: 15 nested maps around a scalar fit and
    /// decode under both decoders, 16 do not fit and the `stream_attrs`
    /// decoder refuses them; 31 nested lists fit and decode, 32 do not. The
    /// `attrs_raw` decoder still reads the value one level past the rule.
    #[test]
    fn depth_rule_agrees_with_the_stream_attrs_decoder_at_the_boundary() {
        for (fits, map) in [(15usize, true), (31, false)] {
            let at = nest(fits, map, AttrValue::I64(1));
            assert!(attr_value_fits_storage(&at), "{fits} levels (map={map})");
            assert_eq!(decodes_under_each(&at), (true, true), "{fits} levels");
            let past = nest(fits + 1, map, AttrValue::I64(1));
            assert!(!attr_value_fits_storage(&past), "{} levels", fits + 1);
            assert_eq!(
                decodes_under_each(&past),
                (false, true),
                "{} levels",
                fits + 1
            );
        }
    }

    /// An empty innermost map or list costs less than one holding a scalar,
    /// exactly as the decoders charge it: the predicate follows them.
    #[test]
    fn depth_rule_charges_an_empty_leaf_as_the_decoders_do() {
        for (levels, map, leaf) in [
            (16usize, true, AttrValue::Map(Vec::new())),
            (32, false, AttrValue::List(Vec::new())),
        ] {
            let at = nest(levels - 1, map, leaf);
            assert!(attr_value_fits_storage(&at), "{levels} levels (map={map})");
            assert_eq!(decodes_under_each(&at), (true, true), "{levels} levels");
        }
    }

    /// The map arm's own cap guard: a map whose entry set would sit past the
    /// cap fails even when it is empty, so no entry value is ever checked. 30
    /// nested lists around an empty map put its entry set at the cap and fit;
    /// 31 put it one past, and the `stream_attrs` decoder refuses it.
    #[test]
    fn depth_rule_refuses_an_empty_map_whose_entry_set_is_past_the_cap() {
        let at = nest(30, false, AttrValue::Map(Vec::new()));
        assert!(attr_value_fits_storage(&at));
        assert_eq!(decodes_under_each(&at), (true, true));

        let past = nest(31, false, AttrValue::Map(Vec::new()));
        assert!(!attr_value_fits_storage(&past));
        let pairs = vec![("k".to_string(), past)];
        let err = decode_stream_attrs(&stream_attrs_bytes(&pairs, "s", "1", &[]))
            .expect_err("the stream_attrs decoder refuses it");
        assert_eq!(
            corrupted_message(err),
            "stream_attrs: stream_attrs nesting too deep"
        );
    }

    /// The entry cap, at the predicate and the `stream_attrs` decoder: a list
    /// or map of `MAX_ATTR_ENTRIES` entries fits, encodes and decodes back
    /// equal; one entry more, at the top or nested inside a list, does not
    /// fit and the decoder refuses it. The values hold empty lists, which
    /// cost nothing under OTLP's value-length limit.
    #[test]
    fn storage_predicate_bounds_entries_as_the_stream_attrs_decoder_does() {
        let cap = MAX_ATTR_ENTRIES as usize;
        let empty = || AttrValue::List(Vec::new());
        let list = |n: usize| AttrValue::List(vec![empty(); n]);
        let map = |n: usize| AttrValue::Map(vec![(String::new(), empty()); n]);
        for at in [list(cap), map(cap)] {
            assert!(attr_value_fits_storage(&at));
            let pairs = vec![("k".to_string(), at)];
            let decoded = decode_stream_attrs(&stream_attrs_bytes(&pairs, "s", "1", &[]))
                .expect("a container at the entry cap decodes");
            assert_eq!(decoded.resource, pairs);
        }
        for (past, want) in [
            (
                list(cap + 1),
                "stream_attrs: stream_attrs list length over cap",
            ),
            (
                map(cap + 1),
                "stream_attrs: stream_attrs entry count over cap",
            ),
            (
                AttrValue::List(vec![list(cap + 1)]),
                "stream_attrs: stream_attrs list length over cap",
            ),
        ] {
            assert!(!attr_value_fits_storage(&past));
            let pairs = vec![("k".to_string(), past)];
            let err = decode_stream_attrs(&stream_attrs_bytes(&pairs, "s", "1", &[]))
                .expect_err("one entry past the cap");
            assert_eq!(corrupted_message(err), want);
        }
    }

    /// The same entry cap at the `attrs_raw` decoder and the writer's check
    /// on it: a list or map of `MAX_ATTR_ENTRIES` entries decodes and passes,
    /// one entry more is refused by both with the decoder's error.
    #[test]
    fn attrs_raw_bounds_entries_at_the_decoder_and_the_writer_check() {
        let cap = MAX_ATTR_ENTRIES as usize;
        let list = |n: usize| AttrValue::List(vec![AttrValue::Bool(true); n]);
        let map = |n: usize| AttrValue::Map(vec![(String::new(), AttrValue::Bool(true)); n]);
        for at in [list(cap), map(cap)] {
            let pairs = vec![("k".to_string(), at)];
            crate::reader::check_attrs_raw_decodable(&pairs).expect("the writer check passes");
            let decoded = crate::reader::decode_canonical_attrs(&canonical_attr_bytes(&pairs))
                .expect("the decoder reads it");
            assert_eq!(decoded, pairs);
        }
        for (past, want) in [
            (list(cap + 1), "attr list over cap"),
            (map(cap + 1), "attrs_raw count over cap"),
        ] {
            let pairs = vec![("k".to_string(), past)];
            let write = crate::reader::check_attrs_raw_decodable(&pairs).expect_err("writer");
            assert_eq!(corrupted_message(write), want);
            let read = crate::reader::decode_canonical_attrs(&canonical_attr_bytes(&pairs))
                .expect_err("decoder");
            assert_eq!(corrupted_message(read), want);
        }
    }

    /// One top-level attribute named `k` whose value is `levels` single-element
    /// lists around an `I64`, as canonical attribute-set bytes, built
    /// iteratively so the test itself never recurses.
    fn deep_list_set_bytes(levels: usize) -> Vec<u8> {
        let mut out = vec![1u8, 1, b'k'];
        for _ in 0..levels {
            out.extend_from_slice(&[6, 1]);
        }
        out.extend_from_slice(&[2, 0]);
        out
    }

    /// A list nest thousands of levels deep is a typed error under both
    /// decoders, refused at the cap rather than recursed into.
    #[test]
    fn deep_list_nest_is_a_typed_error_under_both_decoders() {
        let set = deep_list_set_bytes(5_000);
        let raw = crate::reader::decode_canonical_attrs(&set).expect_err("attrs_raw refuses");
        assert_eq!(corrupted_message(raw), "attrs_raw too deep");

        let mut blob = set;
        blob.extend_from_slice(&[0, 0, 0]);
        let stream = decode_stream_attrs(&blob).expect_err("stream_attrs refuses");
        assert_eq!(
            corrupted_message(stream),
            "stream_attrs: stream_attrs nesting too deep"
        );
    }

    /// Decodes `value`, the one attribute of a canonical set, under the
    /// `attrs_raw` decoder and checks it reads back unchanged.
    fn attrs_raw_reads_back(value: AttrValue) -> Result<(), LogSegError> {
        let pairs = vec![("k".to_string(), value)];
        let bytes = canonical_attr_bytes(&pairs);
        let decoded = crate::reader::decode_canonical_attrs(&bytes)?;
        assert_eq!(canonical_attr_bytes(&decoded), bytes);
        Ok(())
    }

    /// Record attributes the admission rule now refuses but OTLP admission
    /// used to accept: 16 nested maps, 32 nested maps (the old map cap), and
    /// 100 nested lists (the old admission limit). An object already in
    /// storage may hold any of them in `attrs_raw`, so the decoder reads them.
    #[test]
    fn attrs_raw_reads_values_written_under_the_older_bound() {
        for (levels, map) in [(16usize, true), (32, true), (100, false)] {
            let value = nest(levels, map, AttrValue::I64(1));
            assert!(!attr_value_fits_storage(&value), "{levels} (map={map})");
            attrs_raw_reads_back(value)
                .unwrap_or_else(|e| panic!("{levels} levels (map={map}) must decode: {e}"));
        }
    }

    /// The `attrs_raw` decoder's two bounds: a list nest decodes up to 128
    /// levels and is a typed error at 129 and at 5,000, without recursing past
    /// the cap; a map past the old map cap is refused as it always was, the
    /// lists enclosing it counted.
    #[test]
    fn attrs_raw_refuses_nesting_past_its_read_bounds() {
        attrs_raw_reads_back(nest(128, false, AttrValue::I64(1))).expect("128 nested lists");
        attrs_raw_reads_back(nest(127, false, AttrValue::List(Vec::new())))
            .expect("128 nested lists, the innermost empty");

        let pairs = vec![("k".to_string(), nest(129, false, AttrValue::I64(0)))];
        assert_eq!(canonical_attr_bytes(&pairs), deep_list_set_bytes(129));
        for levels in [129usize, 5_000] {
            let err = crate::reader::decode_canonical_attrs(&deep_list_set_bytes(levels))
                .expect_err("past the read cap");
            assert_eq!(corrupted_message(err), "attrs_raw too deep", "{levels}");
        }

        // An empty list inside 128 lists is refused before its count is read.
        let err = attrs_raw_reads_back(nest(128, false, AttrValue::List(Vec::new())))
            .expect_err("an empty list inside 128 lists");
        assert_eq!(corrupted_message(err), "attrs_raw too deep");

        let maps = nest(33, true, AttrValue::I64(1));
        let map_under_lists = nest(32, false, AttrValue::Map(Vec::new()));
        for value in [maps, map_under_lists] {
            let err = attrs_raw_reads_back(value).expect_err("past the map cap");
            assert_eq!(corrupted_message(err), "attrs_raw too deep");
        }
    }

    /// What the `attrs_raw` decoder accepts, stated over a decoded value: the
    /// bound it has always applied (a map entry set inside more than 32 maps
    /// and lists, its own map included, is refused) plus the stack-safety cap
    /// (more than 128 maps and lists on one path, an empty innermost one
    /// counted, is refused). `depth` is the number of maps and lists enclosing
    /// `value`. The entry cap is left out: no generated value comes near it,
    /// and fixed tests pin it.
    fn attrs_raw_read_bound_accepts(value: &AttrValue, depth: u32) -> bool {
        let inner = depth + 1;
        match value {
            AttrValue::List(items) => {
                inner <= 128 && items.iter().all(|v| attrs_raw_read_bound_accepts(v, inner))
            }
            AttrValue::Map(entries) => {
                inner <= 32
                    && entries
                        .iter()
                        .all(|(_, v)| attrs_raw_read_bound_accepts(v, inner))
            }
            _ => true,
        }
    }

    /// Values nested past the caps on purpose: a spine of map or list levels,
    /// each optionally carrying a shallow sibling, around a leaf that may be a
    /// scalar, an empty map or list, or a shallow nested value. Half the
    /// spines are up to 40 levels with maps and lists equally likely, around
    /// the admission rule and the `attrs_raw` map bound. A quarter are up to
    /// 140 levels, mostly lists. The last quarter are 110 to 140 levels of
    /// lists only, with scalar siblings and a scalar or empty leaf, so the
    /// `attrs_raw` 128-level bound is the one deciding them.
    fn arb_deep_value() -> impl Strategy<Value = AttrValue> {
        let nested_leaf = || {
            prop_oneof![
                arb_value(),
                Just(AttrValue::Map(Vec::new())),
                Just(AttrValue::List(Vec::new())),
            ]
        };
        let flat_leaf = prop_oneof![
            3 => arb_scalar(),
            2 => Just(AttrValue::List(Vec::new())),
            1 => Just(AttrValue::Map(Vec::new())),
        ];
        prop_oneof![
            2 => arb_spine(nested_leaf(), 0.5, 0..40, arb_value()),
            1 => arb_spine(nested_leaf(), 0.05, 0..140, arb_value()),
            1 => arb_spine(flat_leaf, 0.0, 110..140, arb_scalar()),
        ]
    }

    fn arb_spine(
        leaf: impl Strategy<Value = AttrValue>,
        map_probability: f64,
        levels: std::ops::Range<usize>,
        sibling: impl Strategy<Value = AttrValue>,
    ) -> impl Strategy<Value = AttrValue> {
        let layer = (
            proptest::bool::weighted(map_probability),
            proptest::option::weighted(0.3, sibling),
        );
        (leaf, proptest::collection::vec(layer, levels)).prop_map(|(leaf, layers)| {
            let mut v = leaf;
            for (map, sibling) in layers {
                v = if map {
                    let mut entries = vec![("m".to_string(), v)];
                    entries.extend(sibling.map(|s| ("s".to_string(), s)));
                    AttrValue::Map(entries)
                } else {
                    let mut items = vec![v];
                    items.extend(sibling);
                    AttrValue::List(items)
                };
            }
            v
        })
    }

    fn arb_scalar() -> impl Strategy<Value = AttrValue> {
        prop_oneof![
            ".*".prop_map(AttrValue::Str),
            any::<i64>().prop_map(AttrValue::I64),
            any::<u64>().prop_map(|b| AttrValue::F64(f64::from_bits(b))),
            any::<bool>().prop_map(AttrValue::Bool),
            proptest::collection::vec(any::<u8>(), 0..8).prop_map(AttrValue::Bytes),
        ]
    }

    fn arb_value() -> impl Strategy<Value = AttrValue> {
        arb_scalar().prop_recursive(3, 16, 4, |inner| {
            prop_oneof![
                proptest::collection::vec(inner.clone(), 0..4).prop_map(AttrValue::List),
                proptest::collection::vec(("[a-z]{1,4}", inner), 0..4).prop_map(AttrValue::Map),
            ]
        })
    }

    fn arb_attrs() -> impl Strategy<Value = Vec<(String, AttrValue)>> {
        proptest::collection::vec(("[a-z]{1,4}", arb_value()), 0..6)
    }

    proptest! {
        /// The chain admission, the writer and the readers rest on, for every
        /// generated value: the predicate holds exactly when the encoded value
        /// decodes under the `stream_attrs` decoder; the predicate holding
        /// implies the writer's `attrs_raw` check accepts; that check accepts
        /// exactly when the `attrs_raw` decoder decodes the canonical bytes,
        /// and refuses with the decoder's error; and the decoder accepts
        /// exactly the values its documented bounds accept.
        #[test]
        fn storage_predicate_writer_check_and_decoders_form_one_chain(
            value in arb_deep_value(),
        ) {
            let fits = attr_value_fits_storage(&value);
            let (stream, raw) = decodes_under_each(&value);
            prop_assert_eq!(stream, fits);

            let pairs = vec![("k".to_string(), value.clone())];
            let write = crate::reader::check_attrs_raw_decodable(&pairs);
            if fits {
                prop_assert!(write.is_ok(), "fits but the writer refuses: {:?}", write);
            }
            prop_assert_eq!(write.is_ok(), raw);
            if let Err(write_err) = write {
                let read_err = crate::reader::decode_canonical_attrs(&canonical_attr_bytes(&pairs))
                    .expect_err("the writer refused it, so the decoder must");
                prop_assert_eq!(corrupted_message(write_err), corrupted_message(read_err));
            }
            prop_assert_eq!(raw, attrs_raw_read_bound_accepts(&value, 0));
        }

        #[test]
        fn stream_attrs_round_trip(
            resource in arb_attrs(),
            scope_name in "[a-z]{0,8}",
            scope_version in "[a-z0-9.]{0,8}",
            scope_attrs in arb_attrs(),
        ) {
            let blob = stream_attrs_bytes(&resource, &scope_name, &scope_version, &scope_attrs);
            let decoded = decode_stream_attrs(&blob).expect("decode");
            // `canonical_attr_bytes` sorts entries (by key then encoded value),
            // so a decoded set need not match the input's insertion order; two
            // sets carry the same information iff their canonical bytes match.
            // The encoding stores an F64 as `to_bits()`, so this comparison is
            // bit-exact too (a NaN payload or -0.0 changes the bytes).
            prop_assert_eq!(
                canonical_attr_bytes(&decoded.resource),
                canonical_attr_bytes(&resource)
            );
            prop_assert_eq!(decoded.scope_name, scope_name);
            prop_assert_eq!(decoded.scope_version, scope_version);
            prop_assert_eq!(
                canonical_attr_bytes(&decoded.scope_attrs),
                canonical_attr_bytes(&scope_attrs)
            );
        }

        /// Every blob the encoder produces decodes under both functions, and
        /// `stream_attr_pairs` yields the resource entries then the scope
        /// attributes, in decoded order.
        #[test]
        fn encoded_stream_attrs_decode_under_both_functions(
            resource in arb_attrs(),
            scope_name in ".{0,8}",
            scope_version in ".{0,8}",
            scope_attrs in arb_attrs(),
        ) {
            let blob = stream_attrs_bytes(&resource, &scope_name, &scope_version, &scope_attrs);
            let decoded = decode_stream_attrs(&blob).expect("decode_stream_attrs");
            let pairs = crate::reader::stream_attr_pairs(&blob).expect("stream_attr_pairs");
            let mut want = decoded.resource;
            want.extend(decoded.scope_attrs);
            prop_assert_eq!(canonical_attr_bytes(&pairs), canonical_attr_bytes(&want));
            let keys: Vec<&str> = pairs.iter().map(|(k, _)| k.as_str()).collect();
            let want_keys: Vec<&str> = want.iter().map(|(k, _)| k.as_str()).collect();
            prop_assert_eq!(keys, want_keys);
        }

        /// Arbitrary bytes in the scope name and version: both functions accept
        /// exactly when both strings are UTF-8, and refuse with the same error
        /// otherwise.
        #[test]
        fn stream_attr_decoders_agree_on_arbitrary_scope_bytes(
            resource in arb_attrs(),
            scope_name in proptest::collection::vec(any::<u8>(), 0..12),
            scope_version in proptest::collection::vec(any::<u8>(), 0..12),
            scope_attrs in arb_attrs(),
        ) {
            let blob =
                stream_attrs_bytes_raw_scope(&resource, &scope_name, &scope_version, &scope_attrs);
            let valid = std::str::from_utf8(&scope_name).is_ok()
                && std::str::from_utf8(&scope_version).is_ok();
            prop_assert_eq!(decode_stream_attrs(&blob).is_ok(), valid);
            assert_decoders_agree(&blob)?;
        }

        /// Arbitrary byte sequences, and encoded blobs with one byte
        /// overwritten: the two functions agree on Ok versus Err, and on the
        /// error.
        #[test]
        fn stream_attr_decoders_agree_on_arbitrary_bytes(
            bytes in proptest::collection::vec(any::<u8>(), 0..64),
            resource in arb_attrs(),
            scope_attrs in arb_attrs(),
            at in any::<proptest::sample::Index>(),
            byte in any::<u8>(),
        ) {
            assert_decoders_agree(&bytes)?;
            let mut blob = stream_attrs_bytes(&resource, "scope", "1.0", &scope_attrs);
            let i = at.index(blob.len());
            blob[i] = byte;
            assert_decoders_agree(&blob)?;
        }
    }

    fn assert_decoders_agree(blob: &[u8]) -> Result<(), TestCaseError> {
        match (
            decode_stream_attrs(blob),
            crate::reader::stream_attr_pairs(blob),
        ) {
            (Ok(_), Ok(_)) => {}
            (Err(LogSegError::Corrupted(want)), Err(LogSegError::Corrupted(got))) => {
                prop_assert_eq!(got, want);
            }
            (want, got) => {
                return Err(TestCaseError::fail(format!(
                    "decoders disagree: decode_stream_attrs {:?}, stream_attr_pairs {:?}",
                    want.map(|_| ()),
                    got.map(|_| ())
                )));
            }
        }
        Ok(())
    }
}
