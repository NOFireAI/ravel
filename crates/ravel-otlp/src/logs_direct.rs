//! A walker that reads an OTLP/HTTP `ExportLogsServiceRequest` from its
//! protobuf wire bytes once and builds one [`ColumnarLogBatch`] piece per
//! shard, with no prost message tree and no normalized rows (ADR-5213
//! decisions 1 to 4).
//!
//! With `--logs-direct-decode` on, ravel-server's OTLP/HTTP logs handler calls
//! [`walk_logs`] and submits the pieces through `LogIngestRouter::submit_pieces`.
//!
//! # Input
//!
//! [`RequestBytes::Contiguous`] takes an identity body as one slice, and
//! [`RequestBytes::Chunks`] a gzip body as the ordered chunks the server's
//! inflate keeps it in (ADR-0069). The request, `ResourceLogs` and
//! `ScopeLogs` levels are read in place across chunk boundaries. Each
//! `Resource`, `InstrumentationScope`, `LogRecord` and schema URL is read from
//! the chunk that holds it, or from a scratch copy of that one message when
//! it straddles a boundary (`Body::slice`). Test
//! `every_two_and_three_chunk_split_walks_as_the_contiguous_body` pins that
//! a split at any offset gives the contiguous result.
//!
//! # Clean requests only
//!
//! [`walk_logs`] returns [`WalkOutcome::Walked`] only for a request today's
//! path (prost decode, [`crate::project_log_resolved_label_bytes`],
//! [`crate::normalize_logs_projected`]) would store record for record as
//! sent: no rejection, no dropped attribute, no converted value (tests
//! `mutation_at_every_offset_bails_or_matches_the_row_path` and
//! `each_bail_reason_has_a_trigger`). For anything else it returns
//! [`WalkOutcome::Bail`] with one [`BailReason`] per cause, and the caller
//! runs today's path on the same bytes (ADR-5213 decision 2). The walker
//! reads its inputs through shared references and returns an owned value,
//! so a bail leaves nothing behind. The bails, each triggered by a test
//! named in [`BailReason`]'s docs:
//!
//! - malformed or truncated wire, a wire-type mismatch on a known field, a
//!   singular field sent more than once, a `string` field that is not UTF-8,
//!   and a group wire type anywhere;
//! - whatever normalize rejects or converts: a limit of [`LogIngestLimits`]
//!   (the projected label total included), an event time outside the
//!   skew/lag window, an attribute with no value or a string-table value, a
//!   body that is not a string, a severity number outside `u8`, a trace or
//!   span id of the wrong length;
//! - what the walker does not build: array and kvlist attribute values,
//!   `Resource.entity_refs`, a `ResourceLogs` or `ScopeLogs` with no
//!   records, a non-empty IPCrypt rule set, a piece over the distinct-column
//!   cap.
//!
//! Unknown fields are skipped as prost skips them (`Wire::skip`,
//! `Cursor::skip`), except a group, which the walker bails on where prost
//! skips it. A known field the row path ignores (`dropped_attributes_count`,
//! `key_strindex`, `event_name`, the schema URLs) is still checked for its
//! wire type, its UTF-8 when it is a string, and repetition. A singular
//! field sent twice, which prost overwrites or merges, bails instead of
//! being read (test `mutation_at_every_offset_bails_or_matches_the_row_path`).
//!
//! # Identity, routing and order
//!
//! A stream's preimage is [`stream_attrs_bytes`] over the converted resource
//! and scope attributes, its id [`log_stream_id_from_preimage`] of that
//! preimage, and its shard [`shard_for_log`], as on the row path. Scopes are
//! visited in stream-id order (a stable sort, so scopes of one stream keep
//! wire order) and records of a scope in wire order, so a piece's rows are
//! the request's rows for that shard stably sorted by stream id. Test
//! `walked_pieces_equal_try_from_rows_of_normalized_prost` pins that each
//! piece equals [`ColumnarLogBatch::try_from_rows`] over those rows, as a
//! struct and as the encoded object.
//!
//! # Projection
//!
//! The walk sums the same projection
//! [`crate::project_log_resolved_label_bytes`] computes (same test) and
//! bails with [`BailReason::ResolvedLabelBytes`] once it passes
//! `max_resolved_label_bytes_per_request`. Every scope's per-record preimage
//! copies are charged in the first pass, before any record is walked
//! (`Walk::scope_logs`).
//!
//! # Memory
//!
//! Measured by logical size (the lengths of their buffers, not their
//! capacities), a walk's pieces hold the bytes of the strings and ids they
//! copy from the wire, at most the request's wire length, plus: 4 bytes per
//! column cell; [`RESIDUAL_CELL_BYTES`] per residual cell (a repeated
//! `(name, type)` in one record); [`ROW_BYTES`] per record; per piece 8
//! bytes; per column `size_of::<DynColumn>()` plus 4 bytes plus one validity
//! byte per 8 rows of its piece, the overhead the distinct-column cap
//! bounds; and per stream 40 bytes plus its preimage, every preimage being
//! charged to the projection. Test `pieces_hold_at_most_the_documented_bound`
//! pins that from one record to thousands. Heap by capacity is not bounded
//! here: [`ColumnarCellAppender::finish`] keeps its buffers' growth slack,
//! so a small piece's capacity can be several times its length. Capacity
//! stays within twice the bound only once `finish` shrinks them (issue
//! #5246). This is ADR-5213's bound (Consequences) with the per-record,
//! residual and per-stream terms written out. During the walk it also holds one preimage
//! per `ScopeLogs` (`ScopeHead::preimage`), each charged to the projection,
//! and a scratch buffer as long as the longest message that straddles a
//! chunk boundary (`Body::slice`).

use std::collections::HashMap;

use ravel_ipcrypt::rules::TenantRules;
use ravel_logseg::{
    CellAppendError, CellValue, ColumnarCellAppender, ColumnarLogBatch, RecordFields,
    VAR_BYTES_MAX, stream_attrs_bytes,
};
use ravel_types::logstream::{AttrValue, LogStreamId, log_stream_id_from_preimage};
use ravel_types::shard_for_log;

use crate::label_projection::{
    ProjectedLabelBytes, encoded_bytes_len, encoded_count_len, label_bytes, log_stream_encoded_len,
    uvarint_len,
};
use crate::logs_limits::{LogIngestLimits, LogRejection};
use crate::logs_normalize::{checked_record_ts, to_i64_ns};

/// Bytes a piece holds per record beyond the wire bytes it copies: the two
/// timestamps, severity number, flags, the `severity_text` and `body`
/// offsets, the stream reference, the record's residual list header, and
/// its two id validity bits rounded up to two bytes.
pub const ROW_BYTES: usize =
    8 + 8 + 1 + 4 + 4 + 4 + 4 + std::mem::size_of::<Vec<(String, AttrValue)>>() + 2;

/// Bytes a piece holds per residual cell beyond the key and value bytes it
/// copies from the wire.
pub const RESIDUAL_CELL_BYTES: usize = std::mem::size_of::<(String, AttrValue)>();

/// The request's protobuf bytes.
#[derive(Clone, Copy, Debug)]
pub enum RequestBytes<'a> {
    /// An identity body.
    Contiguous(&'a [u8]),
    /// A gzip body inflated into chunks, in order. A field may straddle
    /// chunks; empty chunks are ignored.
    Chunks(&'a [&'a [u8]]),
}

/// What a walk needs besides the bytes: the inputs normalize takes, and the
/// routing.
#[derive(Clone, Copy)]
pub struct WalkConfig<'c> {
    pub limits: &'c LogIngestLimits,
    /// The tenant's IPCrypt rules. A non-empty set bails
    /// ([`BailReason::IpcryptRules`]).
    pub rules: &'c TenantRules,
    /// The receiver's clock at admission, as normalize takes it.
    pub ingest_ts_ns: i64,
    /// The shard count the pieces are split for (`peek_shard_count`).
    pub shard_count: u32,
    /// The most distinct `(name, type)` attribute columns one piece may
    /// hold ([`ColumnarCellAppender::new`]).
    pub max_columns: usize,
}

/// The result of one walk.
#[derive(Debug)]
pub enum WalkOutcome {
    Walked(Walked),
    /// The request is not one the walker takes; run today's path.
    Bail(BailReason),
}

/// A walked request.
#[derive(Debug)]
pub struct Walked {
    /// One non-empty piece per shard that holds a record, ascending by shard
    /// index, each holding only rows whose stream routes to that index: the
    /// input `LogIngestRouter::submit_pieces` takes.
    pub pieces: Vec<(u32, ColumnarLogBatch)>,
    /// The request's projected label bytes, the total
    /// [`crate::project_log_resolved_label_bytes`] returns for it.
    pub projected: ProjectedLabelBytes,
    /// Records in the request, all of them in `pieces`.
    pub records: usize,
    /// One entry per `ScopeLogs`, in wire order.
    pub streams: Vec<WalkedStream>,
}

/// One `ScopeLogs` of a walked request: its stream, the shard that stream
/// routes to, and how many records it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalkedStream {
    pub stream_id: LogStreamId,
    pub shard: u32,
    pub records: usize,
}

impl Walked {
    /// The stream id of every record in request order: the candidate list
    /// the row path hands to stream admission (`check_stream_creation_rate`
    /// and `admit_streams`) for the same request.
    pub fn candidate_streams(&self) -> impl Iterator<Item = LogStreamId> + '_ {
        self.streams
            .iter()
            .flat_map(|s| std::iter::repeat_n(s.stream_id, s.records))
    }
}

/// Why a walk bailed, one variant per cause. Each variant except the three
/// noted is triggered by `tests/logs_direct_differential.rs`'s
/// `each_bail_reason_has_a_trigger`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BailReason {
    /// A length, varint or fixed-width value runs past the end of its
    /// message.
    Truncated,
    /// A varint longer than 10 bytes, or whose 10th byte is above 1.
    BadVarint,
    /// A field key above `u32::MAX`, field number 0, or wire type 6 or 7.
    BadKey,
    /// A start-group or end-group wire type.
    Group,
    /// A known field with the wrong wire type.
    WireType,
    /// A singular field sent more than once.
    DuplicateField,
    /// A `string` field that is not UTF-8.
    InvalidUtf8,
    /// `Resource.entity_refs`, which prost decodes and normalize ignores.
    EntityRefs,
    /// More records than `max_records_per_request`.
    TooManyRecords,
    /// A projection over `max_resolved_label_bytes_per_request`.
    ResolvedLabelBytes,
    /// More resource attributes than `max_resource_attributes`.
    TooManyResourceAttributes,
    /// More scope attributes than `max_scope_attributes`.
    TooManyScopeAttributes,
    /// More record attributes than `max_attributes_per_record`.
    TooManyAttributes,
    /// An attribute key over `max_attribute_key_len`.
    AttributeKeyTooLong,
    /// An attribute value over `max_attribute_value_len`.
    AttributeValueTooLong,
    /// An attribute with no value.
    MissingValue,
    /// An attribute value that is a string-table reference.
    StrindexValue,
    /// A body over `max_body_len`.
    BodyTooLong,
    /// A body that is present and not a string.
    NonStringBody,
    /// An event time past `max_future_skew_ns`.
    FutureSkew,
    /// An event time past `max_ingest_lag_ns`.
    TooOld,
    /// A severity number outside `u8`.
    Severity,
    /// A trace id of neither 0 nor 16 bytes, or a span id of neither 0 nor 8.
    IdLength,
    /// A `ResourceLogs` or `ScopeLogs` with no records.
    EmptyGroup,
    /// An array or kvlist attribute value.
    StructuredValue,
    /// A non-empty IPCrypt rule set.
    IpcryptRules,
    /// A piece that would hold more than `max_columns` distinct columns.
    ColumnCap,
    /// Two scopes with one stream id and different preimages. Triggered by
    /// unit test `a_stream_id_with_two_preimages_bails`.
    StreamCollision,
    /// A request longer than [`VAR_BYTES_MAX`] bytes, past which a piece's
    /// `u32` offsets could wrap. Triggered by unit test
    /// `a_request_past_the_wire_limit_bails`.
    TooLarge,
    /// A shard count of 0.
    NoShards,
    /// The cell appender refused a call for another reason than its column
    /// cap: a call out of order, or a column past its byte limit. The walk
    /// stops at its first refusal and makes its calls in order, and
    /// [`BailReason::TooLarge`] keeps every column's bytes, a subset of the
    /// wire bytes, within the limit, so no request is known to reach it.
    /// Unit test `appender_refusals_other_than_the_cap_map_to_appender_refused`
    /// pins the mapping.
    AppenderRefused,
}

impl BailReason {
    /// Every variant, in declaration order.
    pub const ALL: [BailReason; 31] = [
        BailReason::Truncated,
        BailReason::BadVarint,
        BailReason::BadKey,
        BailReason::Group,
        BailReason::WireType,
        BailReason::DuplicateField,
        BailReason::InvalidUtf8,
        BailReason::EntityRefs,
        BailReason::TooManyRecords,
        BailReason::ResolvedLabelBytes,
        BailReason::TooManyResourceAttributes,
        BailReason::TooManyScopeAttributes,
        BailReason::TooManyAttributes,
        BailReason::AttributeKeyTooLong,
        BailReason::AttributeValueTooLong,
        BailReason::MissingValue,
        BailReason::StrindexValue,
        BailReason::BodyTooLong,
        BailReason::NonStringBody,
        BailReason::FutureSkew,
        BailReason::TooOld,
        BailReason::Severity,
        BailReason::IdLength,
        BailReason::EmptyGroup,
        BailReason::StructuredValue,
        BailReason::IpcryptRules,
        BailReason::ColumnCap,
        BailReason::StreamCollision,
        BailReason::TooLarge,
        BailReason::NoShards,
        BailReason::AppenderRefused,
    ];

    /// A stable snake_case label, for a fallback counter.
    pub fn as_str(self) -> &'static str {
        match self {
            BailReason::Truncated => "truncated",
            BailReason::BadVarint => "bad_varint",
            BailReason::BadKey => "bad_key",
            BailReason::Group => "group",
            BailReason::WireType => "wire_type",
            BailReason::DuplicateField => "duplicate_field",
            BailReason::InvalidUtf8 => "invalid_utf8",
            BailReason::EntityRefs => "entity_refs",
            BailReason::TooManyRecords => "too_many_records",
            BailReason::ResolvedLabelBytes => "resolved_label_bytes",
            BailReason::TooManyResourceAttributes => "too_many_resource_attributes",
            BailReason::TooManyScopeAttributes => "too_many_scope_attributes",
            BailReason::TooManyAttributes => "too_many_attributes",
            BailReason::AttributeKeyTooLong => "attribute_key_too_long",
            BailReason::AttributeValueTooLong => "attribute_value_too_long",
            BailReason::MissingValue => "missing_value",
            BailReason::StrindexValue => "strindex_value",
            BailReason::BodyTooLong => "body_too_long",
            BailReason::NonStringBody => "non_string_body",
            BailReason::FutureSkew => "future_skew",
            BailReason::TooOld => "too_old",
            BailReason::Severity => "severity",
            BailReason::IdLength => "id_length",
            BailReason::EmptyGroup => "empty_group",
            BailReason::StructuredValue => "structured_value",
            BailReason::IpcryptRules => "ipcrypt_rules",
            BailReason::ColumnCap => "column_cap",
            BailReason::StreamCollision => "stream_collision",
            BailReason::TooLarge => "too_large",
            BailReason::NoShards => "no_shards",
            BailReason::AppenderRefused => "appender_refused",
        }
    }
}

/// Walks one request. See the module docs.
pub fn walk_logs(bytes: RequestBytes<'_>, cfg: &WalkConfig<'_>) -> WalkOutcome {
    match walk(bytes, cfg, VAR_BYTES_MAX) {
        Ok(walked) => WalkOutcome::Walked(walked),
        Err(reason) => WalkOutcome::Bail(reason),
    }
}

/// [`walk_logs`] with the request length capped at `wire_limit`.
fn walk(
    bytes: RequestBytes<'_>,
    cfg: &WalkConfig<'_>,
    wire_limit: usize,
) -> Result<Walked, BailReason> {
    if cfg.shard_count == 0 {
        return Err(BailReason::NoShards);
    }
    if !cfg.rules.is_empty() {
        return Err(BailReason::IpcryptRules);
    }
    let body = match bytes {
        RequestBytes::Contiguous(slice) => Body::new(&[slice])?,
        RequestBytes::Chunks(chunks) => Body::new(chunks)?,
    };
    if body.len > wire_limit {
        return Err(BailReason::TooLarge);
    }
    let mut walk = Walk::new(*cfg);
    walk.scope_heads(&body)?;
    walk.records(&body)?;
    walk.finish()
}

const VARINT: u8 = 0;
const FIXED64: u8 = 1;
const LEN: u8 = 2;
const FIXED32: u8 = 5;

/// A field key's number and wire type, refusing what prost's `decode_key`
/// refuses, and the two group wire types.
fn split_key(key: u64) -> Result<(u32, u8), BailReason> {
    let key = u32::try_from(key).map_err(|_| BailReason::BadKey)?;
    let (tag, wire_type) = (key >> 3, (key & 7) as u8);
    match wire_type {
        _ if tag == 0 => Err(BailReason::BadKey),
        6 | 7 => Err(BailReason::BadKey),
        3 | 4 => Err(BailReason::Group),
        _ => Ok((tag, wire_type)),
    }
}

/// A LEB128 varint with prost's limits: at most 10 bytes, the 10th at most 1.
fn read_varint(mut next: impl FnMut() -> Result<u8, BailReason>) -> Result<u64, BailReason> {
    let mut value = 0u64;
    for count in 0..10 {
        let byte = next()?;
        value |= u64::from(byte & 0x7f) << (count * 7);
        if byte < 0x80 {
            if count == 9 && byte >= 2 {
                return Err(BailReason::BadVarint);
            }
            return Ok(value);
        }
    }
    Err(BailReason::BadVarint)
}

fn expect(wire_type: u8, want: u8) -> Result<(), BailReason> {
    if wire_type == want {
        Ok(())
    } else {
        Err(BailReason::WireType)
    }
}

fn utf8(bytes: &[u8]) -> Result<&str, BailReason> {
    std::str::from_utf8(bytes).map_err(|_| BailReason::InvalidUtf8)
}

/// Fills a singular field's slot, refusing a second occurrence.
fn once<T>(slot: &mut Option<T>, value: T) -> Result<(), BailReason> {
    if slot.replace(value).is_some() {
        return Err(BailReason::DuplicateField);
    }
    Ok(())
}

fn length(value: u64) -> Result<usize, BailReason> {
    usize::try_from(value).map_err(|_| BailReason::Truncated)
}

/// A reader over one contiguous message.
struct Wire<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Wire<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Wire { buf, pos: 0 }
    }

    fn done(&self) -> bool {
        self.pos >= self.buf.len()
    }

    fn byte(&mut self) -> Result<u8, BailReason> {
        let byte = self
            .buf
            .get(self.pos)
            .copied()
            .ok_or(BailReason::Truncated)?;
        self.pos += 1;
        Ok(byte)
    }

    fn varint(&mut self) -> Result<u64, BailReason> {
        read_varint(|| self.byte())
    }

    fn key(&mut self) -> Result<(u32, u8), BailReason> {
        split_key(self.varint()?)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], BailReason> {
        let end = self.pos.checked_add(len).ok_or(BailReason::Truncated)?;
        let out = self.buf.get(self.pos..end).ok_or(BailReason::Truncated)?;
        self.pos = end;
        Ok(out)
    }

    fn bytes(&mut self) -> Result<&'a [u8], BailReason> {
        let len = length(self.varint()?)?;
        self.take(len)
    }

    fn fixed64(&mut self) -> Result<u64, BailReason> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| BailReason::Truncated)?;
        Ok(u64::from_le_bytes(bytes))
    }

    fn fixed32(&mut self) -> Result<u32, BailReason> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| BailReason::Truncated)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn skip(&mut self, wire_type: u8) -> Result<(), BailReason> {
        match wire_type {
            VARINT => self.varint().map(drop),
            FIXED64 => self.take(8).map(drop),
            LEN => self.bytes().map(drop),
            FIXED32 => self.take(4).map(drop),
            _ => Err(BailReason::Group),
        }
    }
}

/// The request as its non-empty chunks, addressed by offset from its start.
struct Body<'a> {
    chunks: Vec<&'a [u8]>,
    starts: Vec<usize>,
    len: usize,
}

impl<'a> Body<'a> {
    fn new(chunks: &[&'a [u8]]) -> Result<Self, BailReason> {
        let mut kept = Vec::with_capacity(chunks.len());
        let mut starts = Vec::with_capacity(chunks.len());
        let mut len = 0usize;
        for &chunk in chunks.iter().filter(|c| !c.is_empty()) {
            starts.push(len);
            kept.push(chunk);
            len = len.checked_add(chunk.len()).ok_or(BailReason::TooLarge)?;
        }
        Ok(Body {
            chunks: kept,
            starts,
            len,
        })
    }

    /// The chunk holding `pos`, for `pos` below `len`.
    fn chunk_of(&self, pos: usize) -> usize {
        self.starts.partition_point(|&s| s <= pos).saturating_sub(1)
    }

    /// `len` bytes at `start` as one slice: borrowed from the chunk holding
    /// them all, or copied into `scratch` when they straddle chunks.
    fn slice<'s>(
        &'s self,
        start: usize,
        len: usize,
        scratch: &'s mut Vec<u8>,
    ) -> Result<&'s [u8], BailReason> {
        if len == 0 {
            return Ok(&[]);
        }
        let end = start
            .checked_add(len)
            .filter(|&end| end <= self.len)
            .ok_or(BailReason::Truncated)?;
        let mut c = self.chunk_of(start);
        let chunk = self.chunks.get(c).ok_or(BailReason::Truncated)?;
        let off = start.saturating_sub(self.starts.get(c).copied().unwrap_or(0));
        if let Some(inside) = chunk.get(off..off.saturating_add(len)) {
            return Ok(inside);
        }
        scratch.clear();
        let mut pos = start;
        while pos < end {
            let chunk = self.chunks.get(c).ok_or(BailReason::Truncated)?;
            let off = pos.saturating_sub(self.starts.get(c).copied().unwrap_or(0));
            let take = chunk.len().saturating_sub(off).min(end - pos);
            let piece = chunk
                .get(off..off + take)
                .filter(|p| !p.is_empty())
                .ok_or(BailReason::Truncated)?;
            scratch.extend_from_slice(piece);
            pos += take;
            c += 1;
        }
        Ok(scratch)
    }
}

/// A reader over a range of a [`Body`], reading across chunk boundaries;
/// a length-delimited field comes back as its `(start, len)` range.
struct Cursor<'b, 'a> {
    body: &'b Body<'a>,
    pos: usize,
    end: usize,
    /// The chunk holding `pos`, or one before it.
    chunk: usize,
}

impl<'b, 'a> Cursor<'b, 'a> {
    fn new(body: &'b Body<'a>, start: usize, len: usize) -> Self {
        Cursor {
            body,
            pos: start,
            end: start.saturating_add(len),
            chunk: body.chunk_of(start),
        }
    }

    fn done(&self) -> bool {
        self.pos >= self.end
    }

    fn byte(&mut self) -> Result<u8, BailReason> {
        if self.pos >= self.end {
            return Err(BailReason::Truncated);
        }
        loop {
            let chunk = self
                .body
                .chunks
                .get(self.chunk)
                .ok_or(BailReason::Truncated)?;
            let start = self
                .body
                .starts
                .get(self.chunk)
                .copied()
                .ok_or(BailReason::Truncated)?;
            if let Some(&byte) = self.pos.checked_sub(start).and_then(|off| chunk.get(off)) {
                self.pos += 1;
                return Ok(byte);
            }
            self.chunk += 1;
        }
    }

    fn varint(&mut self) -> Result<u64, BailReason> {
        read_varint(|| self.byte())
    }

    fn key(&mut self) -> Result<(u32, u8), BailReason> {
        split_key(self.varint()?)
    }

    fn advance(&mut self, len: usize) -> Result<usize, BailReason> {
        let start = self.pos;
        let end = start
            .checked_add(len)
            .filter(|&end| end <= self.end)
            .ok_or(BailReason::Truncated)?;
        self.pos = end;
        Ok(start)
    }

    fn range(&mut self) -> Result<(usize, usize), BailReason> {
        let len = length(self.varint()?)?;
        Ok((self.advance(len)?, len))
    }

    fn skip(&mut self, wire_type: u8) -> Result<(), BailReason> {
        match wire_type {
            VARINT => self.varint().map(drop),
            FIXED64 => self.advance(8).map(drop),
            LEN => self.range().map(drop),
            FIXED32 => self.advance(4).map(drop),
            _ => Err(BailReason::Group),
        }
    }
}

/// An attribute value of a kind the walker builds, borrowed from the wire.
#[derive(Clone, Copy)]
enum Scalar<'a> {
    Str(&'a str),
    Bool(bool),
    I64(i64),
    F64(f64),
    Bytes(&'a [u8]),
}

impl<'a> Scalar<'a> {
    /// The size normalize holds to `max_attribute_value_len`
    /// (`logs_normalize::attr_value_len`).
    fn value_len(self) -> usize {
        match self {
            Scalar::Str(s) => s.len(),
            Scalar::Bytes(b) => b.len(),
            Scalar::I64(_) | Scalar::F64(_) => 8,
            Scalar::Bool(_) => 1,
        }
    }

    /// The value's term in the projection's stored charge
    /// (`label_projection::log_value_payload` with no rule matched).
    fn payload(self) -> usize {
        match self {
            Scalar::Str(s) => s.len(),
            Scalar::Bytes(b) => b.len(),
            Scalar::I64(_) | Scalar::F64(_) | Scalar::Bool(_) => 0,
        }
    }

    /// The value's length in the stream preimage encoding
    /// (`label_projection::encoded_value_len` with no rule matched).
    fn encoded_len(self) -> usize {
        match self {
            Scalar::Str(s) => 1usize.saturating_add(encoded_bytes_len(s.len())),
            Scalar::Bytes(b) => 1usize.saturating_add(encoded_bytes_len(b.len())),
            Scalar::I64(i) => 1 + uvarint_len(((i << 1) ^ (i >> 63)) as u64),
            Scalar::F64(_) => 1 + 8,
            Scalar::Bool(_) => 1 + 1,
        }
    }

    fn cell(self) -> CellValue<'a> {
        match self {
            Scalar::Str(s) => CellValue::Str(s),
            Scalar::Bool(b) => CellValue::Bool(b),
            Scalar::I64(i) => CellValue::I64(i),
            Scalar::F64(f) => CellValue::F64(f),
            Scalar::Bytes(b) => CellValue::Bytes(b),
        }
    }

    fn to_attr(self) -> AttrValue {
        match self {
            Scalar::Str(s) => AttrValue::Str(s.to_owned()),
            Scalar::Bool(b) => AttrValue::Bool(b),
            Scalar::I64(i) => AttrValue::I64(i),
            Scalar::F64(f) => AttrValue::F64(f),
            Scalar::Bytes(b) => AttrValue::Bytes(b.to_vec()),
        }
    }
}

/// The set `AnyValue.value` oneof, as far as the walker reads it.
#[derive(Clone, Copy)]
enum Value<'a> {
    Scalar(Scalar<'a>),
    /// `array_value` or `kvlist_value`, whose content is not read.
    Structured,
    /// `string_value_strindex`.
    Strindex,
}

/// One `AnyValue`; `None` when no variant is set.
fn any_value(buf: &[u8]) -> Result<Option<Value<'_>>, BailReason> {
    let mut w = Wire::new(buf);
    let mut value = None;
    while !w.done() {
        let (tag, wire_type) = w.key()?;
        let v = match tag {
            1 => {
                expect(wire_type, LEN)?;
                Value::Scalar(Scalar::Str(utf8(w.bytes()?)?))
            }
            2 => {
                expect(wire_type, VARINT)?;
                Value::Scalar(Scalar::Bool(w.varint()? != 0))
            }
            3 => {
                expect(wire_type, VARINT)?;
                Value::Scalar(Scalar::I64(w.varint()? as i64))
            }
            4 => {
                expect(wire_type, FIXED64)?;
                Value::Scalar(Scalar::F64(f64::from_bits(w.fixed64()?)))
            }
            5 | 6 => {
                expect(wire_type, LEN)?;
                w.bytes()?;
                Value::Structured
            }
            7 => {
                expect(wire_type, LEN)?;
                Value::Scalar(Scalar::Bytes(w.bytes()?))
            }
            8 => {
                expect(wire_type, VARINT)?;
                w.varint()?;
                Value::Strindex
            }
            _ => {
                w.skip(wire_type)?;
                continue;
            }
        };
        once(&mut value, v)?;
    }
    Ok(value)
}

/// One `KeyValue`, held to the checks normalize's `convert_attr` applies.
fn key_value<'a>(
    buf: &'a [u8],
    limits: &LogIngestLimits,
) -> Result<(&'a str, Scalar<'a>), BailReason> {
    let mut w = Wire::new(buf);
    let mut key = None;
    let mut value = None;
    let mut key_strindex = None;
    while !w.done() {
        let (tag, wire_type) = w.key()?;
        match tag {
            1 => {
                expect(wire_type, LEN)?;
                once(&mut key, utf8(w.bytes()?)?)?;
            }
            2 => {
                expect(wire_type, LEN)?;
                once(&mut value, any_value(w.bytes()?)?)?;
            }
            3 => {
                expect(wire_type, VARINT)?;
                once(&mut key_strindex, w.varint()?)?;
            }
            _ => w.skip(wire_type)?,
        }
    }
    let key = key.unwrap_or("");
    let value = match value.flatten() {
        Some(Value::Scalar(scalar)) => scalar,
        Some(Value::Structured) => return Err(BailReason::StructuredValue),
        Some(Value::Strindex) => return Err(BailReason::StrindexValue),
        None => return Err(BailReason::MissingValue),
    };
    if key.len() > limits.max_attribute_key_len {
        return Err(BailReason::AttributeKeyTooLong);
    }
    if value.value_len() > limits.max_attribute_value_len {
        return Err(BailReason::AttributeValueTooLong);
    }
    Ok((key, value))
}

/// A resource's or scope's converted attributes and their two projection
/// charges (`logs_normalize::AttrSetCharges`).
#[derive(Default)]
struct AttrSet {
    attrs: Vec<(String, AttrValue)>,
    stored: usize,
    encoded: usize,
}

impl AttrSet {
    fn push(&mut self, key: &str, value: Scalar<'_>) {
        self.stored = self
            .stored
            .saturating_add(label_bytes(key.len(), value.payload()));
        self.encoded = self
            .encoded
            .saturating_add(encoded_bytes_len(key.len()))
            .saturating_add(value.encoded_len());
        self.attrs.push((key.to_owned(), value.to_attr()));
    }

    fn close(mut self, max: usize, over: BailReason) -> Result<Self, BailReason> {
        if self.attrs.len() > max {
            return Err(over);
        }
        self.encoded = self
            .encoded
            .saturating_add(encoded_count_len(self.attrs.len()));
        Ok(self)
    }
}

/// One `Resource`'s attributes.
fn resource(buf: &[u8], limits: &LogIngestLimits) -> Result<AttrSet, BailReason> {
    let mut set = AttrSet::default();
    let mut dropped = None;
    let mut w = Wire::new(buf);
    while !w.done() {
        let (tag, wire_type) = w.key()?;
        match tag {
            1 => {
                expect(wire_type, LEN)?;
                let (key, value) = key_value(w.bytes()?, limits)?;
                set.push(key, value);
            }
            2 => {
                expect(wire_type, VARINT)?;
                once(&mut dropped, w.varint()?)?;
            }
            3 => return Err(BailReason::EntityRefs),
            _ => w.skip(wire_type)?,
        }
    }
    set.close(
        limits.max_resource_attributes,
        BailReason::TooManyResourceAttributes,
    )
}

/// One `InstrumentationScope`'s name, version and attributes.
struct Scope {
    name: String,
    version: String,
    attrs: AttrSet,
}

fn scope(buf: &[u8], limits: &LogIngestLimits) -> Result<Scope, BailReason> {
    let mut name = None;
    let mut version = None;
    let mut dropped = None;
    let mut set = AttrSet::default();
    let mut w = Wire::new(buf);
    while !w.done() {
        let (tag, wire_type) = w.key()?;
        match tag {
            1 => {
                expect(wire_type, LEN)?;
                once(&mut name, utf8(w.bytes()?)?)?;
            }
            2 => {
                expect(wire_type, LEN)?;
                once(&mut version, utf8(w.bytes()?)?)?;
            }
            3 => {
                expect(wire_type, LEN)?;
                let (key, value) = key_value(w.bytes()?, limits)?;
                set.push(key, value);
            }
            4 => {
                expect(wire_type, VARINT)?;
                once(&mut dropped, w.varint()?)?;
            }
            _ => w.skip(wire_type)?,
        }
    }
    Ok(Scope {
        name: name.unwrap_or("").to_owned(),
        version: version.unwrap_or("").to_owned(),
        attrs: set.close(
            limits.max_scope_attributes,
            BailReason::TooManyScopeAttributes,
        )?,
    })
}

/// A trace or span id: absent or empty is `None`, `N` bytes is the id, any
/// other length (which normalize drops) bails.
fn fixed_id<const N: usize>(id: Option<&[u8]>) -> Result<Option<[u8; N]>, BailReason> {
    match id {
        None | Some([]) => Ok(None),
        Some(bytes) => <[u8; N]>::try_from(bytes)
            .map(Some)
            .map_err(|_| BailReason::IdLength),
    }
}

fn appender_bail(e: CellAppendError) -> BailReason {
    match e {
        CellAppendError::ColumnCap { .. } => BailReason::ColumnCap,
        _ => BailReason::AppenderRefused,
    }
}

/// Walks one `LogRecord` into the open stream of `app`, returning its
/// record attributes' projection charge.
fn record(
    buf: &[u8],
    app: &mut ColumnarCellAppender,
    cfg: &WalkConfig<'_>,
) -> Result<usize, BailReason> {
    let limits = cfg.limits;
    app.begin_record().map_err(appender_bail)?;
    let mut time = None;
    let mut observed = None;
    let mut severity = None;
    let mut severity_text = None;
    let mut body = None;
    let mut dropped = None;
    let mut flags = None;
    let mut trace_id = None;
    let mut span_id = None;
    let mut event_name = None;
    let mut attrs = 0usize;
    let mut charge = 0usize;
    let mut w = Wire::new(buf);
    while !w.done() {
        let (tag, wire_type) = w.key()?;
        match tag {
            1 => {
                expect(wire_type, FIXED64)?;
                once(&mut time, w.fixed64()?)?;
            }
            2 => {
                expect(wire_type, VARINT)?;
                // prost's int32 decode: the varint truncated to 32 bits.
                once(&mut severity, w.varint()? as i32)?;
            }
            3 => {
                expect(wire_type, LEN)?;
                once(&mut severity_text, utf8(w.bytes()?)?)?;
            }
            5 => {
                expect(wire_type, LEN)?;
                once(&mut body, any_value(w.bytes()?)?)?;
            }
            6 => {
                expect(wire_type, LEN)?;
                let (key, value) = key_value(w.bytes()?, limits)?;
                charge = charge.saturating_add(label_bytes(key.len(), value.payload()));
                app.attr(key, value.cell()).map_err(appender_bail)?;
                attrs += 1;
            }
            7 => {
                expect(wire_type, VARINT)?;
                once(&mut dropped, w.varint()?)?;
            }
            8 => {
                expect(wire_type, FIXED32)?;
                once(&mut flags, w.fixed32()?)?;
            }
            9 => {
                expect(wire_type, LEN)?;
                once(&mut trace_id, w.bytes()?)?;
            }
            10 => {
                expect(wire_type, LEN)?;
                once(&mut span_id, w.bytes()?)?;
            }
            11 => {
                expect(wire_type, FIXED64)?;
                once(&mut observed, w.fixed64()?)?;
            }
            12 => {
                expect(wire_type, LEN)?;
                once(&mut event_name, utf8(w.bytes()?)?)?;
            }
            _ => w.skip(wire_type)?,
        }
    }
    if attrs > limits.max_attributes_per_record {
        return Err(BailReason::TooManyAttributes);
    }
    let body = match body.flatten() {
        None => "",
        Some(Value::Scalar(Scalar::Str(s))) => s,
        Some(_) => return Err(BailReason::NonStringBody),
    };
    if body.len() > limits.max_body_len {
        return Err(BailReason::BodyTooLong);
    }
    let observed_ts_ns = match to_i64_ns(observed.unwrap_or(0)) {
        0 => cfg.ingest_ts_ns,
        v => v,
    };
    let ts_ns = match to_i64_ns(time.unwrap_or(0)) {
        0 => observed_ts_ns,
        v => v,
    };
    let ts_ns = checked_record_ts(ts_ns, cfg.ingest_ts_ns, limits).map_err(|r| match r {
        LogRejection::FutureSkew { .. } => BailReason::FutureSkew,
        _ => BailReason::TooOld,
    })?;
    let severity_num = u8::try_from(severity.unwrap_or(0)).map_err(|_| BailReason::Severity)?;
    app.end_record(&RecordFields {
        ts_ns,
        observed_ts_ns,
        severity_num,
        flags: flags.unwrap_or(0),
        severity_text: severity_text.unwrap_or(""),
        body,
        trace_id: fixed_id(trace_id)?,
        span_id: fixed_id(span_id)?,
    })
    .map_err(appender_bail)?;
    Ok(charge)
}

/// A `ScopeLogs` whose stream is resolved and whose records are walked in
/// the second pass.
struct ScopeHead {
    id: LogStreamId,
    /// Index of the shard's appender in [`Walk::appenders`].
    slot: usize,
    preimage: Vec<u8>,
    /// The `ScopeLogs` message's range in the body.
    start: usize,
    len: usize,
}

/// Sorts `heads` into the order their records are walked, stably by stream
/// id, and refuses one id with two preimages.
fn writer_order(heads: &mut [ScopeHead]) -> Result<(), BailReason> {
    heads.sort_by_key(|head| head.id);
    let collision = heads.windows(2).any(|pair| match pair {
        [a, b] => a.id == b.id && a.preimage != b.preimage,
        _ => false,
    });
    if collision {
        return Err(BailReason::StreamCollision);
    }
    Ok(())
}

/// The running projection, refused once over its limit.
struct Projection {
    total: usize,
    max: usize,
}

impl Projection {
    fn charge(&mut self, bytes: usize) -> Result<(), BailReason> {
        self.total = self.total.saturating_add(bytes);
        if self.total > self.max {
            return Err(BailReason::ResolvedLabelBytes);
        }
        Ok(())
    }
}

struct Walk<'c> {
    cfg: WalkConfig<'c>,
    projection: Projection,
    records: usize,
    heads: Vec<ScopeHead>,
    streams: Vec<WalkedStream>,
    /// Shard index to its appender's index in `appenders`.
    slots: HashMap<u32, usize>,
    appenders: Vec<(u32, ColumnarCellAppender)>,
    scratch: Vec<u8>,
}

impl<'c> Walk<'c> {
    fn new(cfg: WalkConfig<'c>) -> Self {
        Walk {
            cfg,
            projection: Projection {
                total: 0,
                max: cfg.limits.max_resolved_label_bytes_per_request,
            },
            records: 0,
            heads: Vec::new(),
            streams: Vec::new(),
            slots: HashMap::new(),
            appenders: Vec::new(),
            scratch: Vec::new(),
        }
    }

    /// The first pass: checks every `ResourceLogs` and `ScopeLogs`, resolves
    /// each scope's stream, counts records and charges everything the
    /// projection charges except record attributes.
    fn scope_heads(&mut self, body: &Body<'_>) -> Result<(), BailReason> {
        let mut scopes = Vec::new();
        let mut w = Cursor::new(body, 0, body.len);
        while !w.done() {
            let (tag, wire_type) = w.key()?;
            if tag == 1 {
                expect(wire_type, LEN)?;
                let (start, len) = w.range()?;
                self.resource_logs(body, start, len, &mut scopes)?;
            } else {
                w.skip(wire_type)?;
            }
        }
        Ok(())
    }

    fn resource_logs(
        &mut self,
        body: &Body<'_>,
        start: usize,
        len: usize,
        scopes: &mut Vec<(usize, usize)>,
    ) -> Result<(), BailReason> {
        scopes.clear();
        let mut found = None;
        let mut schema_url = None;
        let mut w = Cursor::new(body, start, len);
        while !w.done() {
            let (tag, wire_type) = w.key()?;
            match tag {
                1 => {
                    expect(wire_type, LEN)?;
                    once(&mut found, w.range()?)?;
                }
                2 => {
                    expect(wire_type, LEN)?;
                    scopes.push(w.range()?);
                }
                3 => {
                    expect(wire_type, LEN)?;
                    let (s, l) = w.range()?;
                    utf8(body.slice(s, l, &mut self.scratch)?)?;
                    once(&mut schema_url, ())?;
                }
                _ => w.skip(wire_type)?,
            }
        }
        if scopes.is_empty() {
            return Err(BailReason::EmptyGroup);
        }
        let limits = self.cfg.limits;
        let res = match found {
            Some((s, l)) => resource(body.slice(s, l, &mut self.scratch)?, limits)?,
            None => AttrSet::default().close(
                limits.max_resource_attributes,
                BailReason::TooManyResourceAttributes,
            )?,
        };
        self.projection.charge(res.stored)?;
        for &(s, l) in scopes.iter() {
            self.scope_logs(body, s, l, &res)?;
        }
        Ok(())
    }

    fn scope_logs(
        &mut self,
        body: &Body<'_>,
        start: usize,
        len: usize,
        res: &AttrSet,
    ) -> Result<(), BailReason> {
        let mut found = None;
        let mut schema_url = None;
        let mut records = 0usize;
        let mut w = Cursor::new(body, start, len);
        while !w.done() {
            let (tag, wire_type) = w.key()?;
            match tag {
                1 => {
                    expect(wire_type, LEN)?;
                    once(&mut found, w.range()?)?;
                }
                2 => {
                    expect(wire_type, LEN)?;
                    w.range()?;
                    records += 1;
                }
                3 => {
                    expect(wire_type, LEN)?;
                    let (s, l) = w.range()?;
                    utf8(body.slice(s, l, &mut self.scratch)?)?;
                    once(&mut schema_url, ())?;
                }
                _ => w.skip(wire_type)?,
            }
        }
        if records == 0 {
            return Err(BailReason::EmptyGroup);
        }
        self.records = self.records.saturating_add(records);
        let limits = self.cfg.limits;
        if self.records > limits.max_records_per_request {
            return Err(BailReason::TooManyRecords);
        }
        let sc = match found {
            Some((s, l)) => scope(body.slice(s, l, &mut self.scratch)?, limits)?,
            None => Scope {
                name: String::new(),
                version: String::new(),
                attrs: AttrSet::default().close(
                    limits.max_scope_attributes,
                    BailReason::TooManyScopeAttributes,
                )?,
            },
        };
        let stream_encoded = log_stream_encoded_len(
            res.encoded,
            sc.name.len(),
            sc.version.len(),
            sc.attrs.encoded,
        );
        // The scope's attributes and preimage once, then each record's copy
        // of the preimage; record attributes are charged as they are walked.
        self.projection
            .charge(sc.attrs.stored.saturating_add(stream_encoded))?;
        self.projection
            .charge(stream_encoded.saturating_mul(records))?;
        let preimage = stream_attrs_bytes(&res.attrs, &sc.name, &sc.version, &sc.attrs.attrs);
        let id = log_stream_id_from_preimage(&preimage);
        let shard = shard_for_log(&id, self.cfg.shard_count);
        let next = self.appenders.len();
        let slot = *self.slots.entry(shard).or_insert(next);
        if slot == next {
            self.appenders
                .push((shard, ColumnarCellAppender::new(self.cfg.max_columns)));
        }
        self.streams.push(WalkedStream {
            stream_id: id,
            shard,
            records,
        });
        self.heads.push(ScopeHead {
            id,
            slot,
            preimage,
            start,
            len,
        });
        Ok(())
    }

    /// The second pass: walks every scope's records into its shard's piece,
    /// scopes in [`writer_order`].
    fn records(&mut self, body: &Body<'_>) -> Result<(), BailReason> {
        let mut heads = std::mem::take(&mut self.heads);
        writer_order(&mut heads)?;
        let cfg = self.cfg;
        for head in &heads {
            let (_, app) = self
                .appenders
                .get_mut(head.slot)
                .ok_or(BailReason::AppenderRefused)?;
            app.start_stream(head.id, &head.preimage)
                .map_err(appender_bail)?;
            let mut w = Cursor::new(body, head.start, head.len);
            while !w.done() {
                let (tag, wire_type) = w.key()?;
                if tag == 2 {
                    let (s, l) = w.range()?;
                    let buf = body.slice(s, l, &mut self.scratch)?;
                    let charge = record(buf, app, &cfg)?;
                    self.projection.charge(charge)?;
                } else {
                    w.skip(wire_type)?;
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<Walked, BailReason> {
        let mut pieces = Vec::with_capacity(self.appenders.len());
        for (shard, app) in self.appenders {
            pieces.push((shard, app.finish().map_err(appender_bail)?));
        }
        pieces.sort_unstable_by_key(|(shard, _)| *shard);
        Ok(Walked {
            pieces,
            projected: ProjectedLabelBytes::from_walk(self.projection.total),
            records: self.records,
            streams: self.streams,
        })
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::collections::BTreeMap;
    use std::mem::size_of;

    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use proptest::prelude::*;
    use prost::Message;
    use ravel_logseg::record::canonical_value_bytes;
    use ravel_logseg::{DynCells, DynColumn, ObjectIdentity, RlogConfig, RlogWriter, VarBytes};

    use super::*;
    use crate::{NormalizedLogRecord, normalize_logs_projected, project_log_resolved_label_bytes};

    const INGEST: i64 = 1_765_000_000_000_000_000;
    const MINUTE: u64 = 60_000_000_000;

    fn config<'c>(
        limits: &'c LogIngestLimits,
        rules: &'c TenantRules,
        shards: u32,
    ) -> WalkConfig<'c> {
        WalkConfig {
            limits,
            rules,
            ingest_ts_ns: INGEST,
            shard_count: shards,
            max_columns: usize::MAX,
        }
    }

    fn walked(outcome: WalkOutcome) -> Walked {
        match outcome {
            WalkOutcome::Walked(walked) => walked,
            WalkOutcome::Bail(reason) => panic!("the walker bailed: {reason:?}"),
        }
    }

    fn encode(batch: ColumnarLogBatch, shard: u32) -> Vec<u8> {
        let identity = ObjectIdentity {
            tenant_hash: [1; 16],
            shard,
            writer_id: [2; 16],
            writer_epoch: 1,
            writer_seq: 1,
        };
        let mut writer = RlogWriter::new(RlogConfig::default(), identity);
        writer.push_columnar(batch).expect("push_columnar");
        writer.finish().expect("the writer encodes the batch")
    }

    /// `got == want`, residual values compared by their canonical bytes so a
    /// NaN residual compares equal to itself.
    fn assert_same_batch(got: &ColumnarLogBatch, want: &ColumnarLogBatch) {
        let canonical = |b: &ColumnarLogBatch| -> Vec<Vec<(String, Vec<u8>)>> {
            b.residual_attrs
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|(k, v)| (k.clone(), canonical_value_bytes(v)))
                        .collect()
                })
                .collect()
        };
        assert_eq!(canonical(got), canonical(want), "residual_attrs");
        let (mut got, mut want) = (got.clone(), want.clone());
        got.residual_attrs.clear();
        want.residual_attrs.clear();
        assert_eq!(got, want);
    }

    /// Asserts `walked` is what today's path makes of `bytes`: prost decode
    /// and normalize store every record unchanged, the projection and record
    /// count agree, the candidate streams are the rows' stream ids in request
    /// order, and per shard the piece equals `try_from_rows` of that shard's
    /// rows stably sorted by stream id, as a struct and as the encoded object.
    fn assert_matches_row_path(walked: &Walked, bytes: &[u8], cfg: &WalkConfig<'_>) {
        let req = ExportLogsServiceRequest::decode(bytes).expect("prost decodes the request");
        let projected = project_log_resolved_label_bytes(&req, cfg.limits, cfg.rules);
        let out = normalize_logs_projected(req, cfg.limits, cfg.rules, cfg.ingest_ts_ns, projected);
        assert!(
            out.rejected.is_empty(),
            "normalize rejected {:?}",
            out.rejected
        );
        assert_eq!(out.body_conversions, 0, "normalize converted a body");
        assert_eq!(
            walked.projected.get(),
            projected.get(),
            "projected label bytes"
        );
        assert_eq!(walked.records, out.records.len(), "record count");
        let want_streams: Vec<LogStreamId> = out.records.iter().map(|r| r.stream_id).collect();
        assert_eq!(
            walked.candidate_streams().collect::<Vec<_>>(),
            want_streams,
            "candidate streams"
        );
        let mut ordered = out.records;
        ordered.sort_by_key(|r| r.stream_id);
        let mut by_shard: BTreeMap<u32, Vec<NormalizedLogRecord>> = BTreeMap::new();
        for r in ordered {
            by_shard
                .entry(shard_for_log(&r.stream_id, cfg.shard_count))
                .or_default()
                .push(r);
        }
        let shards: Vec<u32> = walked.pieces.iter().map(|(shard, _)| *shard).collect();
        assert_eq!(
            shards,
            by_shard.keys().copied().collect::<Vec<_>>(),
            "shards"
        );
        for ((shard, piece), rows) in walked.pieces.iter().zip(by_shard.values()) {
            let want = ColumnarLogBatch::try_from_rows(rows).expect("try_from_rows");
            assert_same_batch(piece, &want);
            piece.validate().expect("validate accepts the piece");
            assert!(
                encode(piece.clone(), *shard) == encode(want, *shard),
                "shard {shard}: encoded objects differ"
            );
        }
    }

    /// Few names, so records repeat one, with the same type or another.
    const NAMES: [&str; 5] = ["a", "b", "http.method", "é", ""];
    /// Text with empty strings, non-ASCII and multi-byte characters.
    const TEXT: &str = "[a-zé日\u{1F600} ]{0,6}";

    fn scalar() -> impl Strategy<Value = V> {
        prop_oneof![
            TEXT.prop_map(V::StringValue),
            any::<bool>().prop_map(V::BoolValue),
            prop_oneof![
                Just(0i64),
                Just(-1),
                Just(i64::MIN),
                Just(i64::MAX),
                any::<i64>()
            ]
            .prop_map(V::IntValue),
            prop::sample::select(vec![
                0.0f64,
                -0.0,
                1.5,
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY
            ])
            .prop_map(V::DoubleValue),
            prop::collection::vec(any::<u8>(), 0..5).prop_map(V::BytesValue),
        ]
    }

    fn kv() -> impl Strategy<Value = KeyValue> {
        (prop::sample::select(NAMES.to_vec()), scalar()).prop_map(|(key, value)| KeyValue {
            key: key.to_owned(),
            value: Some(AnyValue { value: Some(value) }),
            ..Default::default()
        })
    }

    /// An event or observed time: unset, or inside the skew/lag window.
    fn time() -> impl Strategy<Value = u64> {
        prop_oneof![
            Just(0u64),
            (0u64..60 * MINUTE).prop_map(|d| INGEST as u64 - d),
            (0u64..9 * MINUTE).prop_map(|d| INGEST as u64 + d),
        ]
    }

    fn record() -> impl Strategy<Value = LogRecord> {
        (
            time(),
            time(),
            0i32..=24,
            TEXT,
            prop::option::of(prop::option::of(TEXT)),
            prop::collection::vec(kv(), 0..6),
            prop::option::of(any::<[u8; 16]>()),
            prop::option::of(any::<[u8; 8]>()),
            any::<u32>(),
            TEXT,
            0u32..3,
        )
            .prop_map(
                |(
                    time,
                    observed,
                    severity,
                    severity_text,
                    body,
                    attributes,
                    trace,
                    span,
                    flags,
                    event_name,
                    dropped,
                )| {
                    LogRecord {
                        time_unix_nano: time,
                        observed_time_unix_nano: observed,
                        severity_number: severity,
                        severity_text,
                        body: body.map(|b| AnyValue {
                            value: b.map(V::StringValue),
                        }),
                        attributes,
                        dropped_attributes_count: dropped,
                        flags,
                        trace_id: trace.map(|t| t.to_vec()).unwrap_or_default(),
                        span_id: span.map(|s| s.to_vec()).unwrap_or_default(),
                        event_name,
                    }
                },
            )
    }

    /// A request over small pools of resources and scopes, so one stream
    /// recurs across `ScopeLogs` and `ResourceLogs`, and a shard count.
    fn request() -> impl Strategy<Value = (ExportLogsServiceRequest, u32)> {
        let resources = prop::collection::vec(prop::collection::vec(kv(), 0..4), 2..=3);
        let scopes = prop::collection::vec((TEXT, TEXT, prop::collection::vec(kv(), 0..3)), 2..=3);
        let layout = prop::collection::vec(
            (
                0usize..3,
                TEXT,
                prop::collection::vec(
                    (0usize..3, TEXT, prop::collection::vec(record(), 1..5)),
                    1..4,
                ),
            ),
            0..4,
        );
        (resources, scopes, layout, 1u32..5).prop_map(|(resources, scopes, layout, shards)| {
            let resource_logs = layout
                .into_iter()
                .map(|(r, schema_url, scope_logs)| {
                    let attributes = resources[r % resources.len()].clone();
                    ResourceLogs {
                        resource: (!attributes.is_empty()).then(|| Resource {
                            attributes,
                            ..Default::default()
                        }),
                        scope_logs: scope_logs
                            .into_iter()
                            .map(|(s, schema_url, log_records)| {
                                let (name, version, attributes) = scopes[s % scopes.len()].clone();
                                ScopeLogs {
                                    scope: Some(InstrumentationScope {
                                        name,
                                        version,
                                        attributes,
                                        dropped_attributes_count: 0,
                                    }),
                                    log_records,
                                    schema_url,
                                }
                            })
                            .collect(),
                        schema_url,
                    }
                })
                .collect();
            (ExportLogsServiceRequest { resource_logs }, shards)
        })
    }

    /// `bytes` cut at `cuts` (taken modulo its length) into ordered chunks,
    /// with an empty chunk wherever two cuts coincide.
    fn chunks_at<'a>(bytes: &'a [u8], cuts: &[usize]) -> Vec<&'a [u8]> {
        let mut at: Vec<usize> = cuts.iter().map(|c| c % (bytes.len() + 1)).collect();
        at.sort_unstable();
        let mut out = Vec::new();
        let mut prev = 0;
        for cut in at {
            out.push(&bytes[prev..cut]);
            prev = cut;
        }
        out.push(&bytes[prev..]);
        out
    }

    /// How [`Recoder`] departs from prost's canonical encoding of a request.
    /// Every departure leaves the request prost decodes unchanged.
    #[derive(Clone, Copy, Debug)]
    struct Recode {
        /// Seeds every choice below.
        seed: u64,
        /// Emit each message's fields in a random interleaving that keeps
        /// the order of each repeated field's entries: a resource after its
        /// `scope_logs`, a scope after its `log_records`, fixed fields
        /// between attributes, a `KeyValue`'s value before its key.
        shuffle: bool,
        /// Emit some fields that hold their default value (0, an empty
        /// string, empty bytes), which prost omits.
        defaults: bool,
        /// Insert unknown fields of the varint, fixed64, length-delimited
        /// and fixed32 wire types, which prost skips.
        unknown: bool,
        /// Pad some varints (keys, lengths and values) to a longer, still
        /// valid encoding, which prost accepts.
        padded: bool,
    }

    /// Field numbers no message of the request uses.
    const UNKNOWN_TAGS: [u32; 5] = [13, 15, 99, 1_000, (1 << 29) - 1];

    /// A message's fields before they are ordered: field number and the
    /// encoded field, key included.
    type Fields = Vec<(u32, Vec<u8>)>;

    /// Re-encodes a request as [`Recode`] says.
    struct Recoder {
        recode: Recode,
        state: u64,
        /// Insert an unknown empty group, which prost skips and the walker
        /// bails on, into some messages, and into the request if no other.
        group: bool,
        groups: usize,
    }

    impl Recoder {
        fn encode(recode: Recode, req: &ExportLogsServiceRequest, group: bool) -> Vec<u8> {
            let mut r = Recoder {
                recode,
                state: recode.seed,
                group,
                groups: 0,
            };
            let mut fields = Fields::new();
            for rl in &req.resource_logs {
                let payload = r.resource_logs(rl);
                r.message(&mut fields, 1, &payload);
            }
            if r.group && r.groups == 0 {
                r.push_group(&mut fields);
            }
            r.finish(fields)
        }

        /// splitmix64.
        fn next(&mut self) -> u64 {
            self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn one_in(&mut self, n: u64) -> bool {
            self.next().is_multiple_of(n)
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }

        fn varint(&mut self, out: &mut Vec<u8>, mut v: u64) {
            let start = out.len();
            loop {
                let byte = (v & 0x7f) as u8;
                v >>= 7;
                if v == 0 {
                    out.push(byte);
                    break;
                }
                out.push(byte | 0x80);
            }
            let len = out.len() - start;
            if self.recode.padded && len < 10 && self.one_in(2) {
                // Continue past the last byte with zero groups, ending on a
                // zero byte: at most 10 bytes, the 10th at most 1.
                let extra = 1 + self.below(10 - len);
                if let Some(last) = out.last_mut() {
                    *last |= 0x80;
                }
                out.extend(std::iter::repeat_n(0x80, extra - 1));
                out.push(0);
            }
        }

        fn key(&mut self, out: &mut Vec<u8>, tag: u32, wire_type: u8) {
            self.varint(out, u64::from(tag) << 3 | u64::from(wire_type));
        }

        fn message(&mut self, fields: &mut Fields, tag: u32, payload: &[u8]) {
            let mut out = Vec::new();
            self.key(&mut out, tag, LEN);
            self.varint(&mut out, payload.len() as u64);
            out.extend_from_slice(payload);
            fields.push((tag, out));
        }

        /// A singular field of default value `is_default`: omitted as prost
        /// omits it, unless `defaults` picks it.
        fn keep(&mut self, is_default: bool) -> bool {
            !is_default || (self.recode.defaults && self.one_in(2))
        }

        fn bytes(&mut self, fields: &mut Fields, tag: u32, value: &[u8]) {
            if self.keep(value.is_empty()) {
                self.message(fields, tag, value);
            }
        }

        fn uint(&mut self, fields: &mut Fields, tag: u32, value: u64) {
            if self.keep(value == 0) {
                let mut out = Vec::new();
                self.key(&mut out, tag, VARINT);
                self.varint(&mut out, value);
                fields.push((tag, out));
            }
        }

        fn fixed64(&mut self, fields: &mut Fields, tag: u32, value: u64) {
            if self.keep(value == 0) {
                let mut out = Vec::new();
                self.key(&mut out, tag, FIXED64);
                out.extend(value.to_le_bytes());
                fields.push((tag, out));
            }
        }

        fn fixed32(&mut self, fields: &mut Fields, tag: u32, value: u32) {
            if self.keep(value == 0) {
                let mut out = Vec::new();
                self.key(&mut out, tag, FIXED32);
                out.extend(value.to_le_bytes());
                fields.push((tag, out));
            }
        }

        fn push_group(&mut self, fields: &mut Fields) {
            let tag = UNKNOWN_TAGS[self.below(UNKNOWN_TAGS.len())];
            let mut out = Vec::new();
            self.key(&mut out, tag, 3);
            self.key(&mut out, tag, 4);
            fields.push((u32::MAX - fields.len() as u32, out));
            self.groups += 1;
        }

        /// Adds the unknown fields and group the recode asks for, then
        /// orders the fields.
        fn finish(&mut self, mut fields: Fields) -> Vec<u8> {
            let mut extra = Fields::new();
            if self.recode.unknown {
                for wire_type in [VARINT, FIXED64, LEN, FIXED32] {
                    if !self.one_in(2) {
                        continue;
                    }
                    let tag = UNKNOWN_TAGS[self.below(UNKNOWN_TAGS.len())];
                    let mut out = Vec::new();
                    self.key(&mut out, tag, wire_type);
                    let v = self.next();
                    match wire_type {
                        VARINT => {
                            let shift = self.below(64);
                            self.varint(&mut out, v >> shift);
                        }
                        FIXED64 => out.extend(v.to_le_bytes()),
                        LEN => {
                            let n = self.below(4);
                            self.varint(&mut out, n as u64);
                            out.extend(&v.to_le_bytes()[..n]);
                        }
                        _ => out.extend((v as u32).to_le_bytes()),
                    }
                    extra.push((0, out));
                }
            }
            if self.group && self.one_in(8) {
                self.push_group(&mut extra);
            }
            // Unknown fields are not repeated entries of one field: each
            // takes a field number of its own in the interleaving.
            for (i, (_, out)) in extra.into_iter().enumerate() {
                let at = self.below(fields.len() + 1);
                fields.insert(at, (u32::MAX - 64 - i as u32, out));
            }
            if self.recode.shuffle {
                let mut queues: Vec<(u32, std::collections::VecDeque<Vec<u8>>)> = Vec::new();
                for (tag, out) in fields {
                    match queues.iter_mut().find(|(t, _)| *t == tag) {
                        Some((_, q)) => q.push_back(out),
                        None => queues.push((tag, std::collections::VecDeque::from([out]))),
                    }
                }
                let mut ordered = Vec::new();
                loop {
                    let open: Vec<usize> = (0..queues.len())
                        .filter(|&i| !queues[i].1.is_empty())
                        .collect();
                    if open.is_empty() {
                        break;
                    }
                    let pick = open[self.below(open.len())];
                    ordered.extend(queues[pick].1.pop_front().unwrap_or_default());
                }
                ordered
            } else {
                fields.into_iter().flat_map(|(_, out)| out).collect()
            }
        }

        fn any_value(&mut self, v: &AnyValue) -> Vec<u8> {
            let mut fields = Fields::new();
            // A set oneof member is emitted even at its default value.
            match &v.value {
                None => {}
                Some(V::StringValue(s)) => self.message(&mut fields, 1, s.as_bytes()),
                Some(V::BoolValue(b)) => {
                    let mut out = Vec::new();
                    self.key(&mut out, 2, VARINT);
                    self.varint(&mut out, u64::from(*b));
                    fields.push((2, out));
                }
                Some(V::IntValue(i)) => {
                    let mut out = Vec::new();
                    self.key(&mut out, 3, VARINT);
                    self.varint(&mut out, *i as u64);
                    fields.push((3, out));
                }
                Some(V::DoubleValue(f)) => {
                    let mut out = Vec::new();
                    self.key(&mut out, 4, FIXED64);
                    out.extend(f.to_bits().to_le_bytes());
                    fields.push((4, out));
                }
                Some(V::BytesValue(b)) => self.message(&mut fields, 7, b),
                Some(other) => {
                    let canonical = AnyValue {
                        value: Some(other.clone()),
                    }
                    .encode_to_vec();
                    fields.push((0, canonical));
                }
            }
            self.finish(fields)
        }

        fn key_value(&mut self, kv: &KeyValue) -> Vec<u8> {
            let mut fields = Fields::new();
            self.bytes(&mut fields, 1, kv.key.as_bytes());
            if let Some(v) = &kv.value {
                let payload = self.any_value(v);
                self.message(&mut fields, 2, &payload);
            }
            self.uint(&mut fields, 3, i64::from(kv.key_strindex) as u64);
            self.finish(fields)
        }

        fn attributes(&mut self, fields: &mut Fields, tag: u32, attrs: &[KeyValue]) {
            for kv in attrs {
                let payload = self.key_value(kv);
                self.message(fields, tag, &payload);
            }
        }

        fn resource(&mut self, r: &Resource) -> Vec<u8> {
            let mut fields = Fields::new();
            self.attributes(&mut fields, 1, &r.attributes);
            self.uint(&mut fields, 2, u64::from(r.dropped_attributes_count));
            for e in &r.entity_refs {
                self.message(&mut fields, 3, &e.encode_to_vec());
            }
            self.finish(fields)
        }

        fn scope(&mut self, s: &InstrumentationScope) -> Vec<u8> {
            let mut fields = Fields::new();
            self.bytes(&mut fields, 1, s.name.as_bytes());
            self.bytes(&mut fields, 2, s.version.as_bytes());
            self.attributes(&mut fields, 3, &s.attributes);
            self.uint(&mut fields, 4, u64::from(s.dropped_attributes_count));
            self.finish(fields)
        }

        fn record(&mut self, r: &LogRecord) -> Vec<u8> {
            let mut fields = Fields::new();
            self.fixed64(&mut fields, 1, r.time_unix_nano);
            self.uint(&mut fields, 2, i64::from(r.severity_number) as u64);
            self.bytes(&mut fields, 3, r.severity_text.as_bytes());
            if let Some(body) = &r.body {
                let payload = self.any_value(body);
                self.message(&mut fields, 5, &payload);
            }
            self.attributes(&mut fields, 6, &r.attributes);
            self.uint(&mut fields, 7, u64::from(r.dropped_attributes_count));
            self.fixed32(&mut fields, 8, r.flags);
            self.bytes(&mut fields, 9, &r.trace_id);
            self.bytes(&mut fields, 10, &r.span_id);
            self.fixed64(&mut fields, 11, r.observed_time_unix_nano);
            self.bytes(&mut fields, 12, r.event_name.as_bytes());
            self.finish(fields)
        }

        fn scope_logs(&mut self, sl: &ScopeLogs) -> Vec<u8> {
            let mut fields = Fields::new();
            if let Some(s) = &sl.scope {
                let payload = self.scope(s);
                self.message(&mut fields, 1, &payload);
            }
            for r in &sl.log_records {
                let payload = self.record(r);
                self.message(&mut fields, 2, &payload);
            }
            self.bytes(&mut fields, 3, sl.schema_url.as_bytes());
            self.finish(fields)
        }

        fn resource_logs(&mut self, rl: &ResourceLogs) -> Vec<u8> {
            let mut fields = Fields::new();
            if let Some(r) = &rl.resource {
                let payload = self.resource(r);
                self.message(&mut fields, 1, &payload);
            }
            for sl in &rl.scope_logs {
                let payload = self.scope_logs(sl);
                self.message(&mut fields, 2, &payload);
            }
            self.bytes(&mut fields, 3, rl.schema_url.as_bytes());
            self.finish(fields)
        }
    }

    fn recode() -> impl Strategy<Value = Recode> {
        (
            any::<u64>(),
            any::<bool>(),
            any::<bool>(),
            any::<bool>(),
            any::<bool>(),
        )
            .prop_map(|(seed, shuffle, defaults, unknown, padded)| Recode {
                seed,
                shuffle,
                defaults,
                unknown,
                padded,
            })
    }

    /// Each departure alone changes the bytes of a request that has a field
    /// for it to act on, so the proptest below is not handed prost's own
    /// encoding under another name.
    #[test]
    fn each_recode_departs_from_the_canonical_bytes() {
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![string("a", "b"), string("c", "d")],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: "n".to_owned(),
                        ..Default::default()
                    }),
                    log_records: vec![LogRecord {
                        time_unix_nano: INGEST as u64,
                        attributes: vec![string("k", "v"), string("l", "w")],
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let canonical = req.encode_to_vec();
        let off = Recode {
            seed: 0,
            shuffle: false,
            defaults: false,
            unknown: false,
            padded: false,
        };
        assert_eq!(Recoder::encode(off, &req, false), canonical);
        for what in ["shuffle", "defaults", "unknown", "padded"] {
            let mut changed = 0;
            for seed in 0..16 {
                let recode = Recode {
                    seed,
                    shuffle: what == "shuffle",
                    defaults: what == "defaults",
                    unknown: what == "unknown",
                    padded: what == "padded",
                };
                let bytes = Recoder::encode(recode, &req, false);
                let decoded =
                    ExportLogsServiceRequest::decode(bytes.as_slice()).expect("prost decodes");
                assert_eq!(decoded, req, "{what}, seed {seed}");
                if bytes != canonical {
                    changed += 1;
                }
            }
            assert!(changed >= 8, "{what} changed {changed} of 16 encodings");
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn walked_pieces_equal_try_from_rows_of_normalized_prost(
            (req, shards) in request(),
            cuts in prop::collection::vec(any::<usize>(), 0..4),
        ) {
            let bytes = req.encode_to_vec();
            let limits = LogIngestLimits::default();
            let rules = TenantRules::none();
            let cfg = config(&limits, &rules, shards);
            let contiguous = walked(walk_logs(RequestBytes::Contiguous(&bytes), &cfg));
            assert_matches_row_path(&contiguous, &bytes, &cfg);

            let chunks = chunks_at(&bytes, &cuts);
            let chunked = walked(walk_logs(RequestBytes::Chunks(&chunks), &cfg));
            prop_assert_eq!(chunked.projected, contiguous.projected);
            prop_assert_eq!(&chunked.streams, &contiguous.streams);
            prop_assert_eq!(chunked.pieces.len(), contiguous.pieces.len());
            for ((a_shard, a), (b_shard, b)) in chunked.pieces.iter().zip(&contiguous.pieces) {
                prop_assert_eq!(a_shard, b_shard);
                assert_same_batch(a, b);
            }
        }

        /// The same requests re-encoded as prost does not write them but
        /// decodes them: the walker produces exactly what prost, normalize
        /// and `try_from_rows` produce for the re-encoded bytes, per shard,
        /// contiguous and chunked. With an unknown group added, which prost
        /// skips, it bails with `Group`.
        #[test]
        fn non_canonical_encodings_walk_as_prost_decodes_them(
            (req, shards) in request(),
            recode in recode(),
            cuts in prop::collection::vec(any::<usize>(), 0..4),
        ) {
            let canonical = req.encode_to_vec();
            let bytes = Recoder::encode(recode, &req, false);
            let decoded = ExportLogsServiceRequest::decode(bytes.as_slice())
                .expect("prost decodes the re-encoding");
            prop_assert_eq!(
                decoded.encode_to_vec(),
                canonical.clone(),
                "prost decodes the same request"
            );
            let limits = LogIngestLimits::default();
            let rules = TenantRules::none();
            let cfg = config(&limits, &rules, shards);
            let contiguous = walked(walk_logs(RequestBytes::Contiguous(&bytes), &cfg));
            assert_matches_row_path(&contiguous, &bytes, &cfg);

            let chunks = chunks_at(&bytes, &cuts);
            let chunked = walked(walk_logs(RequestBytes::Chunks(&chunks), &cfg));
            prop_assert_eq!(chunked.projected, contiguous.projected);
            prop_assert_eq!(&chunked.streams, &contiguous.streams);
            prop_assert_eq!(chunked.pieces.len(), contiguous.pieces.len());
            for ((a_shard, a), (b_shard, b)) in chunked.pieces.iter().zip(&contiguous.pieces) {
                prop_assert_eq!(a_shard, b_shard);
                assert_same_batch(a, b);
            }

            let grouped = Recoder::encode(recode, &req, true);
            let decoded = ExportLogsServiceRequest::decode(grouped.as_slice())
                .expect("prost skips the group");
            prop_assert_eq!(decoded.encode_to_vec(), canonical, "prost decodes the same request");
            let outcome = walk_logs(RequestBytes::Contiguous(&grouped), &cfg);
            prop_assert!(
                matches!(outcome, WalkOutcome::Bail(BailReason::Group)),
                "with a group: {:?}",
                outcome
            );
        }
    }

    fn string(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_owned(),
            value: Some(AnyValue {
                value: Some(V::StringValue(value.to_owned())),
            }),
            ..Default::default()
        }
    }

    fn value(key: &str, value: V) -> KeyValue {
        KeyValue {
            key: key.to_owned(),
            value: Some(AnyValue { value: Some(value) }),
            ..Default::default()
        }
    }

    /// Four services, two instrumentation libraries each, 250 records per
    /// scope with the fields and attribute mix of an HTTP access log; every
    /// tenth record repeats `http.method`, which lands in the residuals.
    fn representative_request() -> ExportLogsServiceRequest {
        let record = |i: u64, k: u64| {
            let mut attributes = vec![
                string("http.method", ["GET", "POST", "PUT"][(k % 3) as usize]),
                string("http.route", &format!("/api/v1/items/{}", k % 17)),
                value("http.status_code", V::IntValue(200 + (k % 5) as i64)),
                value("duration_ms", V::DoubleValue(k as f64 * 0.25)),
                value("cache.hit", V::BoolValue(k.is_multiple_of(2))),
                value("request.id", V::BytesValue(k.to_le_bytes().to_vec())),
            ];
            if k.is_multiple_of(10) {
                attributes.push(string("http.method", "HEAD"));
            }
            LogRecord {
                time_unix_nano: INGEST as u64 - k * 1_000_000,
                observed_time_unix_nano: INGEST as u64 - k * 1_000_000 + 5,
                severity_number: 9,
                severity_text: "INFO".to_owned(),
                body: Some(AnyValue {
                    value: Some(V::StringValue(format!(
                        "GET /api/v1/items/{k} 200 {}ms user=é日 service={i}",
                        k % 97
                    ))),
                }),
                attributes,
                flags: 1,
                trace_id: [(k % 251) as u8 + 1; 16].to_vec(),
                span_id: [(k % 241) as u8 + 1; 8].to_vec(),
                ..Default::default()
            }
        };
        let resource_logs = (0..4u64)
            .map(|i| ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![
                        string("service.name", &format!("checkout-{i}")),
                        string("host.name", &format!("ip-10-0-0-{i}.internal")),
                        value("process.pid", V::IntValue(4000 + i as i64)),
                    ],
                    ..Default::default()
                }),
                scope_logs: (0..2u64)
                    .map(|j| ScopeLogs {
                        scope: Some(InstrumentationScope {
                            name: format!("io.opentelemetry.http-{j}"),
                            version: "1.32.0".to_owned(),
                            ..Default::default()
                        }),
                        log_records: (0..250).map(|k| record(i, k)).collect(),
                        schema_url: "https://opentelemetry.io/schemas/1.26.0".to_owned(),
                    })
                    .collect(),
                schema_url: "https://opentelemetry.io/schemas/1.26.0".to_owned(),
            })
            .collect();
        ExportLogsServiceRequest { resource_logs }
    }

    fn var_len(v: &VarBytes) -> usize {
        v.offsets().len() * 4 + v.data().len()
    }

    fn payload(v: &AttrValue) -> usize {
        match v {
            AttrValue::Str(s) => s.len(),
            AttrValue::Bytes(b) => b.len(),
            _ => 0,
        }
    }

    /// The bytes a piece holds, by length rather than capacity.
    fn content_bytes(p: &ColumnarLogBatch) -> usize {
        let bitmap = p.num_rows.div_ceil(8);
        let mut n = p.ts_ns.len() * 8
            + p.observed_ts_ns.len() * 8
            + p.severity_num.len()
            + p.flags.len() * 4
            + var_len(&p.severity_text)
            + var_len(&p.body)
            + p.trace_id.len()
            + p.span_id.len()
            + 2 * bitmap
            + p.stream_refs.len() * 4
            + p.stream_ids.len() * size_of::<LogStreamId>()
            + p.stream_attrs.len() * size_of::<Vec<u8>>()
            + p.stream_attrs.iter().map(Vec::len).sum::<usize>()
            + p.residual_attrs.len() * size_of::<Vec<(String, AttrValue)>>();
        for (k, v) in p.residual_attrs.iter().flatten() {
            n += RESIDUAL_CELL_BYTES + k.len() + payload(v);
        }
        for col in &p.dyn_columns {
            let cells = match &col.cells {
                DynCells::Str(v) => var_len(v),
                DynCells::Bytes(b) => {
                    var_len(&b.values) + b.nested.len() * size_of::<(u32, AttrValue)>()
                }
                DynCells::I64(v) => v.len() * 8,
                DynCells::F64(v) => v.len() * 8,
                DynCells::Bool(v) => v.len(),
            };
            n += size_of::<DynColumn>() + col.name.len() + bitmap + cells;
        }
        n
    }

    /// One walk measured against the memory bound.
    struct Measured {
        walked: Walked,
        bound: usize,
        content: usize,
        residual_cells: usize,
        preimage_bytes: usize,
    }

    impl Measured {
        /// The pieces' logical size is within the bound, and every preimage
        /// within the projection.
        fn assert_within_bound(&self, what: &str) {
            assert!(
                self.content <= self.bound,
                "{what}: content {} over the bound {}",
                self.content,
                self.bound
            );
            assert!(
                self.preimage_bytes <= self.walked.projected.get(),
                "{what}: preimages {} over the projection {}",
                self.preimage_bytes,
                self.walked.projected.get()
            );
        }
    }

    /// Walks `req` over four shards and computes the module docs' bound for
    /// it: the wire bytes, plus 4 bytes per column cell,
    /// `RESIDUAL_CELL_BYTES` per residual cell, `ROW_BYTES` per record, 8
    /// bytes per piece, per column `size_of::<DynColumn>()` + 4 + a validity
    /// byte per 8 rows, and per stream 40 bytes plus its preimage.
    fn measure(req: &ExportLogsServiceRequest) -> Measured {
        let bytes = req.encode_to_vec();
        let limits = LogIngestLimits::default();
        let rules = TenantRules::none();
        let cfg = config(&limits, &rules, 4);
        let walked = walked(walk_logs(RequestBytes::Contiguous(&bytes), &cfg));
        let mut bound = bytes.len() + ROW_BYTES * walked.records;
        let mut residual_cells = 0usize;
        let mut preimage_bytes = 0usize;
        for (_, p) in &walked.pieces {
            let rows = p.num_rows;
            let cells: usize = p
                .dyn_columns
                .iter()
                .map(|c| c.validity.count_present())
                .sum();
            let residuals: usize = p.residual_attrs.iter().map(Vec::len).sum();
            let preimages: usize = p.stream_attrs.iter().map(Vec::len).sum();
            residual_cells += residuals;
            preimage_bytes += preimages;
            bound += 8
                + 4 * cells
                + RESIDUAL_CELL_BYTES * residuals
                + p.dyn_columns.len() * (size_of::<DynColumn>() + 4 + rows.div_ceil(8))
                + p.stream_ids.len() * (size_of::<LogStreamId>() + size_of::<Vec<u8>>())
                + preimages;
        }
        Measured {
            content: walked.pieces.iter().map(|(_, p)| content_bytes(p)).sum(),
            walked,
            bound,
            residual_cells,
            preimage_bytes,
        }
    }

    /// `n` records with no fields, in one scope.
    fn sparse_request(n: usize) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord::default(); n],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// ADR-5213's memory bound, as the module docs state it: the pieces'
    /// logical size is at most the bound `measure` computes, with every
    /// preimage within the projection, from one record up. On a request of
    /// records with no fields, where the per-record term is nearly all of the
    /// content, the bound is within 4 bytes per record of the content, so
    /// `ROW_BYTES` is not overstated by more.
    #[test]
    fn pieces_hold_at_most_the_documented_bound() {
        let m = measure(&representative_request());
        assert_eq!(m.walked.records, 2_000);
        assert_eq!(
            m.walked.pieces.len(),
            4,
            "the eight streams cover every shard"
        );
        assert_eq!(
            m.residual_cells, 200,
            "every tenth record carries one residual"
        );
        m.assert_within_bound("representative");

        let mut one_full = representative_request();
        one_full.resource_logs.truncate(1);
        one_full.resource_logs[0].scope_logs.truncate(1);
        one_full.resource_logs[0].scope_logs[0]
            .log_records
            .truncate(1);
        let m = measure(&one_full);
        assert_eq!(m.walked.records, 1);
        assert_eq!(m.residual_cells, 1, "record 0 repeats http.method");
        m.assert_within_bound("one full record");

        for n in [1, 10] {
            let m = measure(&sparse_request(n));
            assert_eq!(m.walked.records, n);
            assert_eq!(m.walked.pieces.len(), 1);
            m.assert_within_bound(&format!("{n} empty records"));
        }

        let m = measure(&sparse_request(1_000));
        assert_eq!(m.walked.records, 1_000);
        m.assert_within_bound("1000 empty records");
        assert!(
            m.bound - m.content < 4 * m.walked.records,
            "bound {} more than 4 bytes per record over the content {}",
            m.bound,
            m.content
        );
    }

    fn head(id: u8, preimage: u8, start: usize) -> ScopeHead {
        ScopeHead {
            id: LogStreamId([id; 16]),
            slot: 0,
            preimage: vec![preimage],
            start,
            len: 0,
        }
    }

    #[test]
    fn a_stream_id_with_two_preimages_bails() {
        let mut heads = vec![head(3, 1, 0), head(1, 1, 1), head(3, 1, 2)];
        assert_eq!(writer_order(&mut heads), Ok(()));
        let order: Vec<(u8, usize)> = heads.iter().map(|h| (h.id.0[0], h.start)).collect();
        assert_eq!(
            order,
            [(1, 1), (3, 0), (3, 2)],
            "a stable sort by stream id"
        );

        let mut heads = vec![head(3, 1, 0), head(1, 1, 1), head(3, 2, 2)];
        assert_eq!(writer_order(&mut heads), Err(BailReason::StreamCollision));
    }

    #[test]
    fn a_request_past_the_wire_limit_bails() {
        let bytes = representative_request().encode_to_vec();
        let limits = LogIngestLimits::default();
        let rules = TenantRules::none();
        let cfg = config(&limits, &rules, 2);
        let body = RequestBytes::Contiguous(&bytes);
        assert!(matches!(
            walk(body, &cfg, bytes.len() - 1),
            Err(BailReason::TooLarge)
        ));
        assert!(walk(body, &cfg, bytes.len()).is_ok());
    }

    #[test]
    fn appender_refusals_other_than_the_cap_map_to_appender_refused() {
        let mut app = ColumnarCellAppender::new(4);
        let out_of_order = app.begin_record().expect_err("no stream started");
        assert_eq!(appender_bail(out_of_order), BailReason::AppenderRefused);
        let poisoned = app.begin_record().expect_err("poisoned");
        assert_eq!(appender_bail(poisoned), BailReason::AppenderRefused);
        assert_eq!(
            appender_bail(CellAppendError::ColumnCap { cap: 4 }),
            BailReason::ColumnCap
        );
    }

    #[test]
    fn bail_labels_are_distinct() {
        let labels: std::collections::HashSet<&str> =
            BailReason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(labels.len(), BailReason::ALL.len());
    }
}
