//! Bench-only prototype for issue #4978 (part of #3853): decode an OTLP/HTTP
//! logs request body straight into one columnar batch per shard, without
//! prost structs or normalized row records, and the harness whose arms
//! prices it against today's path. `benches/logs_direct_decode.rs` runs the
//! harness at full size; `tests/logs_direct_decode.rs` checks the walker
//! against the row path. Nothing here is wired into the server.
//!
//! The walker admits only requests the row path stores unchanged: every
//! record kept, no attribute dropped, no body converted. Anything else is a
//! typed [`Bail`] and yields nothing, so a caller would fall back to the row
//! path for that request.
//!
//! For gzip bodies there are two entries: [`walk_gzip_contiguous`] inflates
//! into one buffer sized from the gzip trailer and walks it with
//! [`walk_request`]; [`walk_gzip_chunked`] inflates into the chunks the
//! server's inflate retains and walks them with [`walk_chunks`], without a
//! contiguous copy. A refused inflate is a [`GzRefusal`] and yields nothing.

use std::collections::HashMap;
use std::io::{Read as _, Write as _};
use std::sync::Arc;

use bytes::{Buf, Bytes};
use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use prost::Message as _;
use ravel_ingest::{IngestByteBudget, IngestByteBudgetLimit, IngestByteCharge, IngestConfig};
use ravel_ipcrypt::rules::TenantRules;
use ravel_logseg::columnar_batch::{AppendSource, ColumnarBatchBuilder};
use ravel_logseg::{
    AttrValue, Bitmap, ColumnarLogBatch, DynCells, DynColumn, FieldType, LogRowRef, LogStreamId,
    ObjectIdentity, RlogConfig, RlogReader, RlogWriter, VarBytes, stream_attrs_bytes,
};
use ravel_otlp::{
    LogIngestLimits, NormalizedLogRecord, RESOLVED_LABEL_OVERHEAD_BYTES, normalize_logs_projected,
    project_log_resolved_label_bytes,
};
use ravel_types::logstream::log_stream_id_from_preimage;
use ravel_types::shard_for_log;

use crate::logs_ingest_cpu::FixtureBuilds;

/// Why the walker refused a request. A refused request yields no rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bail {
    /// A length or fixed-width value runs past the end of its message.
    Truncated,
    /// A varint longer than 10 bytes, or a 10th byte above 1.
    BadVarint,
    /// A field key above `u32::MAX`, field number 0, or wire type 6 or 7.
    BadKey,
    /// A known field sent with the wrong wire type.
    WireType(&'static str),
    /// A start-group or end-group wire type, anywhere.
    Group,
    /// A string field that is not UTF-8.
    InvalidUtf8(&'static str),
    /// A singular field sent more than once, which prost would merge or
    /// overwrite.
    DuplicateField(&'static str),
    /// An attribute value of a kind the walker does not build: array,
    /// kvlist, bytes, or a string-table reference.
    UnsupportedValue(&'static str),
    /// An attribute with no value, which normalize rejects.
    MissingValue,
    /// A body that is absent or not a string, which normalize converts.
    NonStringBody,
    /// A `ResourceLogs` or `ScopeLogs` with no records, which normalize only
    /// charges.
    EmptyGroup,
    /// Entity references on a resource.
    EntityRefs,
    /// A count or length past a `LogIngestLimits` bound normalize rejects at.
    Limit(&'static str),
    /// An event time past the future-skew or ingest-lag bound.
    Timestamp,
    /// A severity number outside `u8`, which normalize stores as 0.
    Severity,
    /// A trace id of neither 0 nor 16 bytes, or a span id of neither 0 nor 8,
    /// which normalize drops.
    IdLength(&'static str),
    /// Two different stream preimages with one stream id in a piece.
    StreamCollision,
    /// A string column past the byte limit its `u32` offsets address.
    ColumnOverflow,
}

/// What the walk needs besides the body: the limits normalize applies, the
/// ingest time it falls back to, and the shard count the router splits by.
#[derive(Clone, Debug)]
pub struct WalkConfig {
    pub limits: LogIngestLimits,
    pub ingest_ts_ns: i64,
    pub shards: u32,
}

/// One walked request.
#[derive(Debug)]
pub struct Walked {
    /// One batch per shard, indexed by shard; a shard no record routed to
    /// gets a zero-row batch.
    pub pieces: Vec<ColumnarLogBatch>,
    /// The request's resolved label bytes, as
    /// `ravel_otlp::project_log_resolved_label_bytes` counts them.
    pub projected: usize,
    pub lines: usize,
}

/// The order a walk visits a request's scopes in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalkOrder {
    /// Wire order: each piece's rows in arrival order.
    Request,
    /// Scopes stably sorted by stream id, records of one scope in wire order:
    /// each piece's rows grouped by stream in the writer's stream order.
    StreamId,
}

/// Walks one uncompressed `ExportLogsServiceRequest` body in wire order.
pub fn walk_request(body: &[u8], cfg: &WalkConfig) -> Result<Walked, Bail> {
    walk_request_ordered(body, cfg, WalkOrder::Request)
}

/// Walks one uncompressed `ExportLogsServiceRequest` body, visiting its
/// scopes in `order`.
pub fn walk_request_ordered(
    body: &[u8],
    cfg: &WalkConfig,
    order: WalkOrder,
) -> Result<Walked, Bail> {
    let mut walk = Walk::new(cfg);
    let defer = order == WalkOrder::StreamId;
    let mut pending: Vec<(ScopeHead, &[u8])> = Vec::new();
    let mut w = Wire::new(body);
    while !w.done() {
        let (tag, wt) = w.key()?;
        match tag {
            1 => {
                expect(wt, LEN, "ExportLogsServiceRequest.resource_logs")?;
                walk.resource_logs(w.bytes()?, defer.then_some(&mut pending))?;
            }
            _ => w.skip(wt)?,
        }
    }
    pending.sort_by_key(|(head, _)| head.id);
    for (head, buf) in pending {
        walk.scope_records(buf, head)?;
    }
    walk.finish()
}

const VARINT: u8 = 0;
const I64: u8 = 1;
const LEN: u8 = 2;
const I32: u8 = 5;

/// A protobuf reader over one message's bytes, with prost's error rules.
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

    fn varint(&mut self) -> Result<u64, Bail> {
        let mut value = 0u64;
        for count in 0..10 {
            let Some(&byte) = self.buf.get(self.pos) else {
                return Err(Bail::Truncated);
            };
            self.pos += 1;
            value |= u64::from(byte & 0x7f) << (count * 7);
            if byte < 0x80 {
                if count == 9 && byte >= 2 {
                    return Err(Bail::BadVarint);
                }
                return Ok(value);
            }
        }
        Err(Bail::BadVarint)
    }

    fn key(&mut self) -> Result<(u32, u8), Bail> {
        let key = self.varint()?;
        if key > u64::from(u32::MAX) {
            return Err(Bail::BadKey);
        }
        let wt = (key & 7) as u8;
        let tag = (key >> 3) as u32;
        if wt > 5 || tag == 0 {
            return Err(Bail::BadKey);
        }
        if wt == 3 || wt == 4 {
            return Err(Bail::Group);
        }
        Ok((tag, wt))
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], Bail> {
        let end = self.pos.checked_add(len).ok_or(Bail::Truncated)?;
        let out = self.buf.get(self.pos..end).ok_or(Bail::Truncated)?;
        self.pos = end;
        Ok(out)
    }

    fn bytes(&mut self) -> Result<&'a [u8], Bail> {
        let len = self.varint()?;
        let len = usize::try_from(len).map_err(|_| Bail::Truncated)?;
        self.take(len)
    }

    fn fixed64(&mut self) -> Result<u64, Bail> {
        let b = self.take(8)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(b);
        Ok(u64::from_le_bytes(a))
    }

    fn fixed32(&mut self) -> Result<u32, Bail> {
        let b = self.take(4)?;
        let mut a = [0u8; 4];
        a.copy_from_slice(b);
        Ok(u32::from_le_bytes(a))
    }

    fn skip(&mut self, wt: u8) -> Result<(), Bail> {
        match wt {
            VARINT => self.varint().map(drop),
            I64 => self.take(8).map(drop),
            LEN => self.bytes().map(drop),
            I32 => self.take(4).map(drop),
            _ => Err(Bail::Group),
        }
    }
}

fn expect(wt: u8, want: u8, field: &'static str) -> Result<(), Bail> {
    if wt == want {
        Ok(())
    } else {
        Err(Bail::WireType(field))
    }
}

fn utf8<'a>(bytes: &'a [u8], field: &'static str) -> Result<&'a str, Bail> {
    std::str::from_utf8(bytes).map_err(|_| Bail::InvalidUtf8(field))
}

fn once<T>(slot: &mut Option<T>, value: T, field: &'static str) -> Result<(), Bail> {
    if slot.replace(value).is_some() {
        return Err(Bail::DuplicateField(field));
    }
    Ok(())
}

/// One attribute value of a kind the walker builds, borrowed from the wire.
#[derive(Clone, Copy, Debug)]
enum Val<'a> {
    Str(&'a str),
    I64(i64),
    F64(f64),
    Bool(bool),
}

impl Val<'_> {
    fn field_type(self) -> FieldType {
        match self {
            Val::Str(_) => FieldType::Str,
            Val::I64(_) => FieldType::I64,
            Val::F64(_) => FieldType::F64,
            Val::Bool(_) => FieldType::Bool,
        }
    }

    fn slot(self) -> usize {
        match self {
            Val::Str(_) => 0,
            Val::I64(_) => 1,
            Val::F64(_) => 2,
            Val::Bool(_) => 3,
        }
    }

    fn to_attr(self) -> AttrValue {
        match self {
            Val::Str(s) => AttrValue::Str(s.to_owned()),
            Val::I64(i) => AttrValue::I64(i),
            Val::F64(f) => AttrValue::F64(f),
            Val::Bool(b) => AttrValue::Bool(b),
        }
    }

    /// The length normalize checks against `max_attribute_value_len`.
    fn len(self) -> usize {
        match self {
            Val::Str(s) => s.len(),
            Val::I64(_) | Val::F64(_) => 8,
            Val::Bool(_) => 1,
        }
    }

    /// The value's term in the projection's stored charge.
    fn payload(self) -> usize {
        match self {
            Val::Str(s) => s.len(),
            Val::I64(_) | Val::F64(_) | Val::Bool(_) => 0,
        }
    }

    /// The value's length in the canonical stream preimage encoding.
    fn encoded_len(self) -> usize {
        match self {
            Val::Str(s) => 1 + encoded_bytes_len(s.len()),
            Val::I64(i) => 1 + uvarint_len(((i << 1) ^ (i >> 63)) as u64),
            Val::F64(_) => 9,
            Val::Bool(_) => 2,
        }
    }
}

fn uvarint_len(value: u64) -> usize {
    let bits = 64 - value.leading_zeros() as usize;
    bits.div_ceil(7).max(1)
}

fn encoded_bytes_len(len: usize) -> usize {
    uvarint_len(len as u64).saturating_add(len)
}

fn label_bytes(name_len: usize, value_len: usize) -> usize {
    name_len
        .saturating_add(value_len)
        .saturating_add(RESOLVED_LABEL_OVERHEAD_BYTES)
}

fn any_value<'a>(buf: &'a [u8]) -> Result<Option<Val<'a>>, Bail> {
    let mut w = Wire::new(buf);
    let mut val = None;
    while !w.done() {
        let (tag, wt) = w.key()?;
        let v = match tag {
            1 => {
                expect(wt, LEN, "AnyValue.string_value")?;
                Val::Str(utf8(w.bytes()?, "AnyValue.string_value")?)
            }
            2 => {
                expect(wt, VARINT, "AnyValue.bool_value")?;
                Val::Bool(w.varint()? != 0)
            }
            3 => {
                expect(wt, VARINT, "AnyValue.int_value")?;
                Val::I64(w.varint()? as i64)
            }
            4 => {
                expect(wt, I64, "AnyValue.double_value")?;
                Val::F64(f64::from_bits(w.fixed64()?))
            }
            5 => return Err(Bail::UnsupportedValue("array")),
            6 => return Err(Bail::UnsupportedValue("kvlist")),
            7 => return Err(Bail::UnsupportedValue("bytes")),
            8 => return Err(Bail::UnsupportedValue("string_value_strindex")),
            _ => {
                w.skip(wt)?;
                continue;
            }
        };
        once(&mut val, v, "AnyValue.value")?;
    }
    Ok(val)
}

/// One `KeyValue`, checked against the limits normalize's `convert_attr`
/// applies.
fn key_value<'a>(buf: &'a [u8], limits: &LogIngestLimits) -> Result<(&'a str, Val<'a>), Bail> {
    let mut w = Wire::new(buf);
    let mut key = None;
    let mut value = None;
    while !w.done() {
        let (tag, wt) = w.key()?;
        match tag {
            1 => {
                expect(wt, LEN, "KeyValue.key")?;
                once(&mut key, utf8(w.bytes()?, "KeyValue.key")?, "KeyValue.key")?;
            }
            2 => {
                expect(wt, LEN, "KeyValue.value")?;
                once(&mut value, any_value(w.bytes()?)?, "KeyValue.value")?;
            }
            // key_strindex: normalize never reads it.
            3 => {
                expect(wt, VARINT, "KeyValue.key_strindex")?;
                w.varint()?;
            }
            _ => w.skip(wt)?,
        }
    }
    let key = key.unwrap_or("");
    let value = value.flatten().ok_or(Bail::MissingValue)?;
    if key.len() > limits.max_attribute_key_len {
        return Err(Bail::Limit("attribute key length"));
    }
    if value.len() > limits.max_attribute_value_len {
        return Err(Bail::Limit("attribute value length"));
    }
    Ok((key, value))
}

/// A resource's or scope's converted attributes and their two projection
/// charges.
#[derive(Default)]
struct AttrSet {
    attrs: Vec<(String, AttrValue)>,
    stored: usize,
    encoded: usize,
}

impl AttrSet {
    fn push(&mut self, key: &str, v: Val<'_>) {
        self.stored = self
            .stored
            .saturating_add(label_bytes(key.len(), v.payload()));
        self.encoded = self
            .encoded
            .saturating_add(encoded_bytes_len(key.len()))
            .saturating_add(v.encoded_len());
        self.attrs.push((key.to_owned(), v.to_attr()));
    }

    fn close(mut self, max: usize, what: &'static str) -> Result<Self, Bail> {
        if self.attrs.len() > max {
            return Err(Bail::Limit(what));
        }
        self.encoded = self
            .encoded
            .saturating_add(uvarint_len(self.attrs.len() as u64));
        Ok(self)
    }
}

fn resource(buf: &[u8], limits: &LogIngestLimits) -> Result<AttrSet, Bail> {
    let mut set = AttrSet::default();
    let mut w = Wire::new(buf);
    while !w.done() {
        let (tag, wt) = w.key()?;
        match tag {
            1 => {
                expect(wt, LEN, "Resource.attributes")?;
                let (k, v) = key_value(w.bytes()?, limits)?;
                set.push(k, v);
            }
            2 => {
                expect(wt, VARINT, "Resource.dropped_attributes_count")?;
                w.varint()?;
            }
            3 => return Err(Bail::EntityRefs),
            _ => w.skip(wt)?,
        }
    }
    set.close(limits.max_resource_attributes, "resource attributes")
}

struct Scope<'a> {
    name: &'a str,
    version: &'a str,
    attrs: AttrSet,
}

fn scope<'a>(buf: &'a [u8], limits: &LogIngestLimits) -> Result<Scope<'a>, Bail> {
    let (mut name, mut version) = (None, None);
    let mut set = AttrSet::default();
    let mut w = Wire::new(buf);
    while !w.done() {
        let (tag, wt) = w.key()?;
        match tag {
            1 => {
                expect(wt, LEN, "InstrumentationScope.name")?;
                let s = utf8(w.bytes()?, "InstrumentationScope.name")?;
                once(&mut name, s, "InstrumentationScope.name")?;
            }
            2 => {
                expect(wt, LEN, "InstrumentationScope.version")?;
                let s = utf8(w.bytes()?, "InstrumentationScope.version")?;
                once(&mut version, s, "InstrumentationScope.version")?;
            }
            3 => {
                expect(wt, LEN, "InstrumentationScope.attributes")?;
                let (k, v) = key_value(w.bytes()?, limits)?;
                set.push(k, v);
            }
            4 => {
                expect(wt, VARINT, "InstrumentationScope.dropped_attributes_count")?;
                w.varint()?;
            }
            _ => w.skip(wt)?,
        }
    }
    Ok(Scope {
        name: name.unwrap_or(""),
        version: version.unwrap_or(""),
        attrs: set.close(limits.max_scope_attributes, "scope attributes")?,
    })
}

struct Walk<'c> {
    cfg: &'c WalkConfig,
    shards: Vec<ShardBuilder>,
    projected: usize,
    lines: usize,
}

/// A scope whose stream is resolved and whose records are not walked yet.
struct ScopeHead {
    id: LogStreamId,
    shard: usize,
    preimage: Vec<u8>,
    stream_encoded: usize,
}

impl<'c> Walk<'c> {
    fn new(cfg: &'c WalkConfig) -> Self {
        Walk {
            cfg,
            shards: (0..cfg.shards).map(|_| ShardBuilder::new()).collect(),
            projected: 0,
            lines: 0,
        }
    }

    fn charge(&mut self, bytes: usize) {
        self.projected = self.projected.saturating_add(bytes);
    }

    fn finish(self) -> Result<Walked, Bail> {
        if self.lines > self.cfg.limits.max_records_per_request {
            return Err(Bail::Limit("records per request"));
        }
        if self.projected > self.cfg.limits.max_resolved_label_bytes_per_request {
            return Err(Bail::Limit("resolved label bytes per request"));
        }
        Ok(Walked {
            pieces: self.shards.into_iter().map(ShardBuilder::finish).collect(),
            projected: self.projected,
            lines: self.lines,
        })
    }

    /// Walks one `ResourceLogs`. With `pending`, each scope's records are
    /// left for the caller to walk, and the scope is pushed there instead.
    fn resource_logs<'b>(
        &mut self,
        buf: &'b [u8],
        mut pending: Option<&mut Vec<(ScopeHead, &'b [u8])>>,
    ) -> Result<(), Bail> {
        // The resource may follow its scopes on the wire; find it first.
        let mut found = None;
        let mut w = Wire::new(buf);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                1 => {
                    expect(wt, LEN, "ResourceLogs.resource")?;
                    once(&mut found, w.bytes()?, "ResourceLogs.resource")?;
                }
                2 => {
                    expect(wt, LEN, "ResourceLogs.scope_logs")?;
                    w.bytes()?;
                }
                3 => {
                    expect(wt, LEN, "ResourceLogs.schema_url")?;
                    utf8(w.bytes()?, "ResourceLogs.schema_url")?;
                }
                _ => w.skip(wt)?,
            }
        }
        let res = match found {
            Some(buf) => resource(buf, &self.cfg.limits)?,
            None => AttrSet::default().close(0, "resource attributes")?,
        };
        self.charge(res.stored);
        let lines_before = self.lines;
        let mut w = Wire::new(buf);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                2 => {
                    let scope_buf = w.bytes()?;
                    let head = self.scope_head(scope_buf, &res)?;
                    match pending.as_mut() {
                        Some(p) => p.push((head, scope_buf)),
                        None => self.scope_records(scope_buf, head)?,
                    }
                }
                _ => w.skip(wt)?,
            }
        }
        if self.lines == lines_before {
            return Err(Bail::EmptyGroup);
        }
        Ok(())
    }

    /// Checks one `ScopeLogs`, charges its scope and resolves its stream,
    /// counting its records as lines.
    fn scope_head(&mut self, buf: &[u8], res: &AttrSet) -> Result<ScopeHead, Bail> {
        let mut found = None;
        let mut records = 0usize;
        let mut w = Wire::new(buf);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                1 => {
                    expect(wt, LEN, "ScopeLogs.scope")?;
                    once(&mut found, w.bytes()?, "ScopeLogs.scope")?;
                }
                2 => {
                    expect(wt, LEN, "ScopeLogs.log_records")?;
                    w.bytes()?;
                    records += 1;
                }
                3 => {
                    expect(wt, LEN, "ScopeLogs.schema_url")?;
                    utf8(w.bytes()?, "ScopeLogs.schema_url")?;
                }
                _ => w.skip(wt)?,
            }
        }
        if records == 0 {
            return Err(Bail::EmptyGroup);
        }
        let sc = match found {
            Some(buf) => scope(buf, &self.cfg.limits)?,
            None => Scope {
                name: "",
                version: "",
                attrs: AttrSet::default().close(0, "scope attributes")?,
            },
        };
        let head = self.head(res, &sc);
        self.lines += records;
        Ok(head)
    }

    /// The stream of `sc` under `res`, after charging the scope's share of
    /// the projection.
    fn head(&mut self, res: &AttrSet, sc: &Scope<'_>) -> ScopeHead {
        let stream_encoded = res
            .encoded
            .saturating_add(encoded_bytes_len(sc.name.len()))
            .saturating_add(encoded_bytes_len(sc.version.len()))
            .saturating_add(sc.attrs.encoded);
        self.charge(sc.attrs.stored.saturating_add(stream_encoded));
        let preimage = stream_attrs_bytes(&res.attrs, sc.name, sc.version, &sc.attrs.attrs);
        let id = log_stream_id_from_preimage(&preimage);
        ScopeHead {
            id,
            shard: shard_for_log(&id, self.cfg.shards) as usize,
            preimage,
            stream_encoded,
        }
    }

    /// Walks the records of the `ScopeLogs` in `buf` into its shard's piece.
    fn scope_records(&mut self, buf: &[u8], head: ScopeHead) -> Result<(), Bail> {
        let cfg = self.cfg;
        let builder = self
            .shards
            .get_mut(head.shard)
            .ok_or(Bail::Limit("shard count"))?;
        let stream = builder.stream(head.id, head.preimage)?;
        let mut charge = 0usize;
        let mut w = Wire::new(buf);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                2 => {
                    let rec = w.bytes()?;
                    charge = charge.saturating_add(builder.record(
                        rec,
                        stream,
                        head.stream_encoded,
                        cfg,
                    )?);
                }
                _ => w.skip(wt)?,
            }
        }
        self.charge(charge);
        Ok(())
    }
}

const NONE: u32 = u32::MAX;

struct Col {
    name: String,
    field_type: FieldType,
    cells: DynCells,
    validity: Bitmap,
    last_row: usize,
}

/// One shard's columnar batch under construction, following
/// `ColumnarLogBatch::try_from_rows`: streams and columns first-seen, then
/// sorted, and a row's second `(name, type)` occurrence a residual.
#[derive(Default)]
struct ShardBuilder {
    rows: usize,
    ts_ns: Vec<i64>,
    observed_ts_ns: Vec<i64>,
    severity_num: Vec<u8>,
    flags: Vec<u32>,
    severity_text: VarBytes,
    body: VarBytes,
    trace_id: Vec<u8>,
    trace_id_validity: Bitmap,
    span_id: Vec<u8>,
    span_id_validity: Bitmap,
    stream_refs: Vec<u32>,
    streams: Vec<(LogStreamId, Vec<u8>)>,
    stream_pos: HashMap<LogStreamId, u32>,
    /// Per stream, the column each attribute position resolved to last.
    hints: Vec<Vec<u32>>,
    cols: Vec<Col>,
    col_index: HashMap<String, [u32; 4]>,
    residual_attrs: Vec<Vec<(String, AttrValue)>>,
}

impl ShardBuilder {
    fn new() -> Self {
        ShardBuilder {
            severity_text: VarBytes::new(),
            body: VarBytes::new(),
            ..ShardBuilder::default()
        }
    }

    fn stream(&mut self, id: LogStreamId, preimage: Vec<u8>) -> Result<u32, Bail> {
        if let Some(&pos) = self.stream_pos.get(&id) {
            if self.streams[pos as usize].1 != preimage {
                return Err(Bail::StreamCollision);
            }
            return Ok(pos);
        }
        let pos = self.streams.len() as u32;
        self.streams.push((id, preimage));
        self.hints.push(Vec::new());
        self.stream_pos.insert(id, pos);
        Ok(pos)
    }

    /// Walks one `LogRecord` into row `self.rows`, returning its projection
    /// charge.
    fn record(
        &mut self,
        buf: &[u8],
        stream: u32,
        stream_encoded: usize,
        cfg: &WalkConfig,
    ) -> Result<usize, Bail> {
        let limits = &cfg.limits;
        let row = self.rows;
        let (mut time, mut observed, mut severity) = (None, None, None);
        let (mut severity_text, mut body, mut flags) = (None, None, None);
        let (mut trace, mut span, mut dropped, mut event_name) = (None, None, None, None);
        let mut attrs = 0usize;
        let mut charge = stream_encoded;
        let mut w = Wire::new(buf);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                1 => {
                    expect(wt, I64, "LogRecord.time_unix_nano")?;
                    once(&mut time, w.fixed64()?, "LogRecord.time_unix_nano")?;
                }
                2 => {
                    expect(wt, VARINT, "LogRecord.severity_number")?;
                    let v = w.varint()? as i32;
                    once(&mut severity, v, "LogRecord.severity_number")?;
                }
                3 => {
                    expect(wt, LEN, "LogRecord.severity_text")?;
                    let s = utf8(w.bytes()?, "LogRecord.severity_text")?;
                    once(&mut severity_text, s, "LogRecord.severity_text")?;
                }
                5 => {
                    expect(wt, LEN, "LogRecord.body")?;
                    let v = any_value(w.bytes()?)?;
                    once(&mut body, v, "LogRecord.body")?;
                }
                6 => {
                    expect(wt, LEN, "LogRecord.attributes")?;
                    let (k, v) = key_value(w.bytes()?, limits)?;
                    charge = charge.saturating_add(label_bytes(k.len(), v.payload()));
                    self.cell(stream, attrs, row, k, v)?;
                    attrs += 1;
                }
                7 => {
                    expect(wt, VARINT, "LogRecord.dropped_attributes_count")?;
                    once(
                        &mut dropped,
                        w.varint()?,
                        "LogRecord.dropped_attributes_count",
                    )?;
                }
                8 => {
                    expect(wt, I32, "LogRecord.flags")?;
                    once(&mut flags, w.fixed32()?, "LogRecord.flags")?;
                }
                9 => {
                    expect(wt, LEN, "LogRecord.trace_id")?;
                    once(&mut trace, w.bytes()?, "LogRecord.trace_id")?;
                }
                10 => {
                    expect(wt, LEN, "LogRecord.span_id")?;
                    once(&mut span, w.bytes()?, "LogRecord.span_id")?;
                }
                11 => {
                    expect(wt, I64, "LogRecord.observed_time_unix_nano")?;
                    let v = w.fixed64()?;
                    once(&mut observed, v, "LogRecord.observed_time_unix_nano")?;
                }
                12 => {
                    expect(wt, LEN, "LogRecord.event_name")?;
                    let s = utf8(w.bytes()?, "LogRecord.event_name")?;
                    once(&mut event_name, s, "LogRecord.event_name")?;
                }
                _ => w.skip(wt)?,
            }
        }
        if attrs > limits.max_attributes_per_record {
            return Err(Bail::Limit("attributes per record"));
        }
        let Some(Some(Val::Str(body))) = body else {
            return Err(Bail::NonStringBody);
        };
        if body.len() > limits.max_body_len {
            return Err(Bail::Limit("body length"));
        }
        let to_i64 = |v: Option<u64>| i64::try_from(v.unwrap_or(0)).unwrap_or(i64::MAX);
        let observed_ts_ns = match to_i64(observed) {
            0 => cfg.ingest_ts_ns,
            v => v,
        };
        let ts_ns = match to_i64(time) {
            0 => observed_ts_ns,
            v => v,
        };
        if ts_ns.saturating_sub(cfg.ingest_ts_ns) > limits.max_future_skew_ns
            || cfg.ingest_ts_ns.saturating_sub(ts_ns) > limits.max_ingest_lag_ns
        {
            return Err(Bail::Timestamp);
        }
        let severity_num = u8::try_from(severity.unwrap_or(0)).map_err(|_| Bail::Severity)?;

        self.ts_ns.push(ts_ns);
        self.observed_ts_ns.push(observed_ts_ns);
        self.severity_num.push(severity_num);
        self.flags.push(flags.unwrap_or(0));
        self.severity_text
            .push(severity_text.unwrap_or("").as_bytes());
        self.body.push(body.as_bytes());
        match trace.unwrap_or(&[]) {
            [] => self.trace_id_validity.push(false),
            t if t.len() == 16 => {
                self.trace_id.extend_from_slice(t);
                self.trace_id_validity.push(true);
            }
            _ => return Err(Bail::IdLength("trace_id")),
        }
        match span.unwrap_or(&[]) {
            [] => self.span_id_validity.push(false),
            s if s.len() == 8 => {
                self.span_id.extend_from_slice(s);
                self.span_id_validity.push(true);
            }
            _ => return Err(Bail::IdLength("span_id")),
        }
        self.stream_refs.push(stream);
        self.rows += 1;
        Ok(charge)
    }

    /// Appends attribute `j` of row `row` to its `(key, type)` column, or to
    /// the row's residuals when the row already filled that column.
    fn cell(
        &mut self,
        stream: u32,
        j: usize,
        row: usize,
        key: &str,
        v: Val<'_>,
    ) -> Result<(), Bail> {
        let ty = v.field_type();
        let cols = &self.cols;
        let hints = &mut self.hints[stream as usize];
        let hinted = hints.get(j).copied().filter(|&c| {
            let col = &cols[c as usize];
            col.field_type == ty && col.name == key
        });
        let c = match hinted {
            Some(c) => c,
            None => {
                let slots = match self.col_index.get_mut(key) {
                    Some(slots) => slots,
                    None => self.col_index.entry(key.to_owned()).or_insert([NONE; 4]),
                };
                let slot = &mut slots[v.slot()];
                if *slot == NONE {
                    *slot = self.cols.len() as u32;
                    self.cols.push(Col {
                        name: key.to_owned(),
                        field_type: ty,
                        cells: DynCells::new(ty),
                        validity: Bitmap::new(),
                        last_row: usize::MAX,
                    });
                }
                let c = *slot;
                match hints.get_mut(j) {
                    Some(h) => *h = c,
                    None => hints.push(c),
                }
                c
            }
        };
        let col = &mut self.cols[c as usize];
        if col.last_row == row {
            if self.residual_attrs.len() <= row {
                self.residual_attrs.resize_with(row + 1, Vec::new);
            }
            self.residual_attrs[row].push((key.to_owned(), v.to_attr()));
            return Ok(());
        }
        col.last_row = row;
        match (&mut col.cells, v) {
            (DynCells::Str(cells), Val::Str(s)) => cells
                .try_push(s.as_bytes())
                .map_err(|_| Bail::ColumnOverflow)?,
            (DynCells::I64(cells), Val::I64(i)) => cells.push(i),
            (DynCells::F64(cells), Val::F64(f)) => cells.push(f),
            (DynCells::Bool(cells), Val::Bool(b)) => cells.push(b),
            _ => return Err(Bail::ColumnOverflow),
        }
        col.validity.pad_to(row);
        col.validity.push(true);
        Ok(())
    }

    fn finish(self) -> ColumnarLogBatch {
        let n = self.rows;
        let mut batch = ColumnarLogBatch::new();
        batch.num_rows = n;
        batch.ts_ns = self.ts_ns;
        batch.observed_ts_ns = self.observed_ts_ns;
        batch.severity_num = self.severity_num;
        batch.flags = self.flags;
        batch.severity_text = self.severity_text;
        batch.body = self.body;
        batch.trace_id = self.trace_id;
        batch.trace_id_validity = self.trace_id_validity;
        batch.span_id = self.span_id;
        batch.span_id_validity = self.span_id_validity;

        let mut order: Vec<u32> = (0..self.streams.len() as u32).collect();
        order.sort_unstable_by_key(|&p| self.streams[p as usize].0);
        let mut dense = vec![0u32; self.streams.len()];
        let mut blobs: Vec<(LogStreamId, Vec<u8>)> = self.streams;
        batch.stream_ids = Vec::with_capacity(blobs.len());
        batch.stream_attrs = Vec::with_capacity(blobs.len());
        for (r, &p) in order.iter().enumerate() {
            let (id, blob) = &mut blobs[p as usize];
            dense[p as usize] = r as u32;
            batch.stream_ids.push(*id);
            batch.stream_attrs.push(std::mem::take(blob));
        }
        batch.stream_refs = self.stream_refs;
        for sref in &mut batch.stream_refs {
            *sref = dense[*sref as usize];
        }

        let mut cols = self.cols;
        cols.sort_unstable_by(|a, b| {
            (a.name.as_str(), a.field_type.to_u8()).cmp(&(b.name.as_str(), b.field_type.to_u8()))
        });
        batch.dyn_columns = cols
            .into_iter()
            .map(|mut col| {
                col.validity.pad_to(n);
                DynColumn {
                    name: col.name,
                    field_type: col.field_type,
                    cells: col.cells,
                    validity: col.validity,
                }
            })
            .collect();
        let mut residual = self.residual_attrs;
        residual.resize_with(n, Vec::new);
        batch.residual_attrs = residual;
        batch
    }
}

/// The server's cap on an inflated OTLP body,
/// `ravel_server::ingest_decode::MAX_DECOMPRESSED_OTLP_BODY_BYTES`.
pub const MAX_INFLATED_BODY_BYTES: usize = 64 * 1024 * 1024;

/// The server's inflate staging buffer, and so its largest retained chunk.
pub const INFLATE_CHUNK_BYTES: usize = 64 * 1024;

/// Why a gzip body was refused before the walk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GzRefusal {
    /// Too short to hold a gzip trailer.
    TooShort,
    /// The trailer's size (contiguous inflate) or the bytes inflated so far
    /// (chunked inflate) exceed the cap.
    OverLimit { size: usize },
    /// The ingest byte budget refused the charge.
    Shed,
    /// The inflated length differs from the trailer's size: `inflated` is
    /// what the stream produced, up to one byte past the trailer's size.
    LengthMismatch { trailer: usize, inflated: usize },
    /// Not a well-formed gzip stream: truncated, a bad header, a checksum or
    /// size the decoder rejects, or trailing bytes.
    Invalid(String),
}

/// Compresses a body as the ingest bench's `--gzip` flag does.
pub fn gzip_body(raw: &[u8]) -> anyhow::Result<Bytes> {
    let mut enc = GzEncoder::new(Vec::with_capacity(raw.len() / 4), Compression::default());
    enc.write_all(raw)?;
    Ok(Bytes::from(enc.finish()?))
}

/// The server's gzip inflate, `decompress_gzip_capped_charged`: a
/// multi-member decoder read through `take(cap + 1)` into a 64 KiB staging
/// buffer, each read checked against the cap, charged, and kept as its own
/// exactly-sized chunk.
pub fn inflate_chunked(
    body: &[u8],
    cap: usize,
    budget: &Arc<IngestByteBudget>,
) -> Result<(Vec<Bytes>, Vec<IngestByteCharge>), GzRefusal> {
    let cap_u64 = cap as u64;
    let mut decoder = MultiGzDecoder::new(body).take(cap_u64 + 1);
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut charges = Vec::new();
    let mut produced: u64 = 0;
    let mut staging = [0u8; INFLATE_CHUNK_BYTES];
    loop {
        let read = decoder
            .read(&mut staging)
            .map_err(|e| GzRefusal::Invalid(e.to_string()))?;
        if read == 0 {
            break;
        }
        if produced + read as u64 > cap_u64 {
            return Err(GzRefusal::OverLimit {
                size: (produced + read as u64) as usize,
            });
        }
        charges.push(
            budget
                .try_charge(read as u64)
                .map_err(|_| GzRefusal::Shed)?,
        );
        chunks.push(Bytes::copy_from_slice(&staging[..read]));
        produced += read as u64;
    }
    Ok((chunks, charges))
}

/// The inflated size the gzip trailer records: the last member's ISIZE,
/// its length modulo 2^32.
pub fn gzip_trailer_size(body: &[u8]) -> Result<usize, GzRefusal> {
    // A 10-byte header and an 8-byte trailer at least.
    if body.len() < 18 {
        return Err(GzRefusal::TooShort);
    }
    let mut isize = [0u8; 4];
    isize.copy_from_slice(&body[body.len() - 4..]);
    Ok(u32::from_le_bytes(isize) as usize)
}

/// Inflates into one buffer of the trailer's size: refuses a size over
/// `cap` before allocating, charges the whole size once, and refuses a
/// stream that ends short of the size or runs past it.
pub fn inflate_contiguous(
    body: &[u8],
    cap: usize,
    budget: &Arc<IngestByteBudget>,
) -> Result<(Vec<u8>, IngestByteCharge), GzRefusal> {
    let size = gzip_trailer_size(body)?;
    if size > cap {
        return Err(GzRefusal::OverLimit { size });
    }
    let charge = budget
        .try_charge(size as u64)
        .map_err(|_| GzRefusal::Shed)?;
    let mut out = Vec::with_capacity(size);
    let mut decoder = MultiGzDecoder::new(body);
    (&mut decoder)
        .take(size as u64)
        .read_to_end(&mut out)
        .map_err(|e| GzRefusal::Invalid(e.to_string()))?;
    if out.len() != size {
        return Err(GzRefusal::LengthMismatch {
            trailer: size,
            inflated: out.len(),
        });
    }
    let mut probe = [0u8; 1];
    let more = decoder
        .read(&mut probe)
        .map_err(|e| GzRefusal::Invalid(e.to_string()))?;
    if more != 0 {
        return Err(GzRefusal::LengthMismatch {
            trailer: size,
            inflated: size + more,
        });
    }
    Ok((out, charge))
}

/// A budget that never sheds, as the bench's server state configures.
pub fn unlimited_budget() -> Arc<IngestByteBudget> {
    IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited)
}

/// The server's `ChunkedBody`: inflate chunks read through `Buf` so prost
/// decodes them without a contiguous copy.
pub struct ChunkedBuf {
    chunks: Vec<Bytes>,
    cursor: usize,
    remaining: usize,
}

impl ChunkedBuf {
    pub fn new(chunks: Vec<Bytes>) -> Self {
        let remaining = chunks.iter().map(Bytes::len).sum();
        ChunkedBuf {
            chunks,
            cursor: 0,
            remaining,
        }
    }
}

impl Buf for ChunkedBuf {
    fn remaining(&self) -> usize {
        self.remaining
    }

    fn chunk(&self) -> &[u8] {
        self.chunks
            .get(self.cursor)
            .map_or(&[][..], |chunk| chunk.as_ref())
    }

    fn advance(&mut self, cnt: usize) {
        let mut left = cnt.min(self.remaining);
        while left > 0 {
            let Some(current) = self.chunks.get_mut(self.cursor) else {
                break;
            };
            let taken = left.min(current.len());
            current.advance(taken);
            left -= taken;
            self.remaining -= taken;
            if current.is_empty() {
                self.cursor += 1;
            }
        }
    }
}

/// Why a gzip walker entry produced nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GzWalkError {
    /// The inflate refused the body; the walker never ran.
    Refused(GzRefusal),
    /// The inflate succeeded and the walker refused the request.
    Bail(Bail),
}

/// Inflates `body` into one buffer of the trailer's size, then walks it.
pub fn walk_gzip_contiguous(
    body: &[u8],
    cap: usize,
    cfg: &WalkConfig,
) -> Result<Walked, GzWalkError> {
    let (raw, _charge) =
        inflate_contiguous(body, cap, &unlimited_budget()).map_err(GzWalkError::Refused)?;
    walk_request(&raw, cfg).map_err(GzWalkError::Bail)
}

/// Inflates `body` into the server's chunks, then walks them in place.
pub fn walk_gzip_chunked(body: &[u8], cap: usize, cfg: &WalkConfig) -> Result<Walked, GzWalkError> {
    let (chunks, _charges) =
        inflate_chunked(body, cap, &unlimited_budget()).map_err(GzWalkError::Refused)?;
    walk_chunks(&chunks, cfg).map_err(GzWalkError::Bail)
}

/// A body held as separate chunks, addressed by offset from its start.
pub struct Chunked<'a> {
    chunks: &'a [Bytes],
    starts: Vec<usize>,
    len: usize,
}

impl<'a> Chunked<'a> {
    pub fn new(chunks: &'a [Bytes]) -> Self {
        let mut starts = Vec::with_capacity(chunks.len());
        let mut len = 0usize;
        for c in chunks {
            starts.push(len);
            len += c.len();
        }
        Chunked {
            chunks,
            starts,
            len,
        }
    }

    /// The last chunk starting at or before `pos`: for `pos` below `len`, the
    /// non-empty chunk that holds it.
    fn chunk_of(&self, pos: usize) -> usize {
        self.starts.partition_point(|&s| s <= pos).saturating_sub(1)
    }

    /// `len` bytes at `start` as one slice, borrowed from the chunk that holds
    /// them all, or copied into `scratch` when they straddle a boundary. The
    /// range must lie inside the body, as every range a [`ChunkWire`] returns
    /// does.
    fn slice<'s>(&'s self, start: usize, len: usize, scratch: &'s mut Vec<u8>) -> &'s [u8] {
        if len == 0 {
            return &[];
        }
        let first = self.chunk_of(start);
        let off = start - self.starts[first];
        if let Some(s) = self.chunks[first].get(off..off + len) {
            return s;
        }
        scratch.clear();
        let end = start + len;
        let (mut c, mut pos) = (first, start);
        while pos < end {
            let Some(chunk) = self.chunks.get(c) else {
                break;
            };
            let off = pos - self.starts[c];
            let take = (chunk.len() - off).min(end - pos);
            scratch.extend_from_slice(&chunk[off..off + take]);
            pos += take;
            c += 1;
        }
        scratch
    }
}

/// [`Wire`] over a range of a [`Chunked`] body: the same error rules, with
/// length-delimited fields returned as `(start, len)` ranges.
struct ChunkWire<'b, 'a> {
    body: &'b Chunked<'a>,
    pos: usize,
    end: usize,
    /// The chunk holding `pos`, or one before it; never past it.
    chunk: usize,
}

impl<'b, 'a> ChunkWire<'b, 'a> {
    fn new(body: &'b Chunked<'a>, start: usize, len: usize) -> Self {
        ChunkWire {
            body,
            pos: start,
            end: start + len,
            chunk: body.chunk_of(start),
        }
    }

    fn done(&self) -> bool {
        self.pos >= self.end
    }

    fn byte(&mut self) -> Result<u8, Bail> {
        if self.pos >= self.end {
            return Err(Bail::Truncated);
        }
        loop {
            let chunk = self.body.chunks.get(self.chunk).ok_or(Bail::Truncated)?;
            if let Some(&b) = chunk.get(self.pos - self.body.starts[self.chunk]) {
                self.pos += 1;
                return Ok(b);
            }
            self.chunk += 1;
        }
    }

    fn varint(&mut self) -> Result<u64, Bail> {
        let mut value = 0u64;
        for count in 0..10 {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f) << (count * 7);
            if byte < 0x80 {
                if count == 9 && byte >= 2 {
                    return Err(Bail::BadVarint);
                }
                return Ok(value);
            }
        }
        Err(Bail::BadVarint)
    }

    fn key(&mut self) -> Result<(u32, u8), Bail> {
        let key = self.varint()?;
        if key > u64::from(u32::MAX) {
            return Err(Bail::BadKey);
        }
        let wt = (key & 7) as u8;
        let tag = (key >> 3) as u32;
        if wt > 5 || tag == 0 {
            return Err(Bail::BadKey);
        }
        if wt == 3 || wt == 4 {
            return Err(Bail::Group);
        }
        Ok((tag, wt))
    }

    fn advance(&mut self, len: usize) -> Result<usize, Bail> {
        let start = self.pos;
        let end = start.checked_add(len).ok_or(Bail::Truncated)?;
        if end > self.end {
            return Err(Bail::Truncated);
        }
        self.pos = end;
        Ok(start)
    }

    fn range(&mut self) -> Result<(usize, usize), Bail> {
        let len = self.varint()?;
        let len = usize::try_from(len).map_err(|_| Bail::Truncated)?;
        Ok((self.advance(len)?, len))
    }

    fn skip(&mut self, wt: u8) -> Result<(), Bail> {
        match wt {
            VARINT => self.varint().map(drop),
            I64 => self.advance(8).map(drop),
            LEN => self.range().map(drop),
            I32 => self.advance(4).map(drop),
            _ => Err(Bail::Group),
        }
    }
}

/// Walks one uncompressed `ExportLogsServiceRequest` held as chunks, as
/// [`walk_request`] walks a contiguous body. The request, `ResourceLogs` and
/// `ScopeLogs` levels read across chunk boundaries; each resource, scope,
/// record and schema URL is walked from its chunk, or from a scratch copy
/// when it straddles a boundary.
pub fn walk_chunks(chunks: &[Bytes], cfg: &WalkConfig) -> Result<Walked, Bail> {
    walk_chunks_ordered(chunks, cfg, WalkOrder::Request)
}

/// [`walk_chunks`], visiting the request's scopes in `order`.
pub fn walk_chunks_ordered(
    chunks: &[Bytes],
    cfg: &WalkConfig,
    order: WalkOrder,
) -> Result<Walked, Bail> {
    let body = Chunked::new(chunks);
    let mut walk = Walk::new(cfg);
    let defer = order == WalkOrder::StreamId;
    let mut pending: Vec<(ScopeHead, (usize, usize))> = Vec::new();
    let mut scratch = Vec::new();
    let mut w = ChunkWire::new(&body, 0, body.len);
    while !w.done() {
        let (tag, wt) = w.key()?;
        match tag {
            1 => {
                expect(wt, LEN, "ExportLogsServiceRequest.resource_logs")?;
                let (start, len) = w.range()?;
                walk.chunked_resource_logs(
                    &body,
                    start,
                    len,
                    &mut scratch,
                    defer.then_some(&mut pending),
                )?;
            }
            _ => w.skip(wt)?,
        }
    }
    pending.sort_by_key(|(head, _)| head.id);
    for (head, (start, len)) in pending {
        walk.chunked_scope_records(&body, start, len, head, &mut scratch)?;
    }
    walk.finish()
}

impl Walk<'_> {
    /// [`Walk::resource_logs`] over a range of a chunked body.
    fn chunked_resource_logs(
        &mut self,
        body: &Chunked<'_>,
        start: usize,
        len: usize,
        scratch: &mut Vec<u8>,
        mut pending: Option<&mut Vec<(ScopeHead, (usize, usize))>>,
    ) -> Result<(), Bail> {
        let cfg = self.cfg;
        let mut found = None;
        let mut w = ChunkWire::new(body, start, len);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                1 => {
                    expect(wt, LEN, "ResourceLogs.resource")?;
                    once(&mut found, w.range()?, "ResourceLogs.resource")?;
                }
                2 => {
                    expect(wt, LEN, "ResourceLogs.scope_logs")?;
                    w.range()?;
                }
                3 => {
                    expect(wt, LEN, "ResourceLogs.schema_url")?;
                    let (s, l) = w.range()?;
                    utf8(body.slice(s, l, scratch), "ResourceLogs.schema_url")?;
                }
                _ => w.skip(wt)?,
            }
        }
        let res = match found {
            Some((s, l)) => resource(body.slice(s, l, scratch), &cfg.limits)?,
            None => AttrSet::default().close(0, "resource attributes")?,
        };
        self.charge(res.stored);
        let lines_before = self.lines;
        let mut w = ChunkWire::new(body, start, len);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                2 => {
                    let (s, l) = w.range()?;
                    let head = self.chunked_scope_head(body, s, l, &res, scratch)?;
                    match pending.as_mut() {
                        Some(p) => p.push((head, (s, l))),
                        None => self.chunked_scope_records(body, s, l, head, scratch)?,
                    }
                }
                _ => w.skip(wt)?,
            }
        }
        if self.lines == lines_before {
            return Err(Bail::EmptyGroup);
        }
        Ok(())
    }

    /// [`Walk::scope_head`] over a range of a chunked body.
    fn chunked_scope_head(
        &mut self,
        body: &Chunked<'_>,
        start: usize,
        len: usize,
        res: &AttrSet,
        scratch: &mut Vec<u8>,
    ) -> Result<ScopeHead, Bail> {
        let cfg = self.cfg;
        let mut found = None;
        let mut records = 0usize;
        let mut w = ChunkWire::new(body, start, len);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                1 => {
                    expect(wt, LEN, "ScopeLogs.scope")?;
                    once(&mut found, w.range()?, "ScopeLogs.scope")?;
                }
                2 => {
                    expect(wt, LEN, "ScopeLogs.log_records")?;
                    w.range()?;
                    records += 1;
                }
                3 => {
                    expect(wt, LEN, "ScopeLogs.schema_url")?;
                    let (s, l) = w.range()?;
                    utf8(body.slice(s, l, scratch), "ScopeLogs.schema_url")?;
                }
                _ => w.skip(wt)?,
            }
        }
        if records == 0 {
            return Err(Bail::EmptyGroup);
        }
        let sc = match found {
            Some((s, l)) => scope(body.slice(s, l, scratch), &cfg.limits)?,
            None => Scope {
                name: "",
                version: "",
                attrs: AttrSet::default().close(0, "scope attributes")?,
            },
        };
        let head = self.head(res, &sc);
        self.lines += records;
        Ok(head)
    }

    /// [`Walk::scope_records`] over a range of a chunked body.
    fn chunked_scope_records(
        &mut self,
        body: &Chunked<'_>,
        start: usize,
        len: usize,
        head: ScopeHead,
        scratch: &mut Vec<u8>,
    ) -> Result<(), Bail> {
        let cfg = self.cfg;
        let builder = self
            .shards
            .get_mut(head.shard)
            .ok_or(Bail::Limit("shard count"))?;
        let stream = builder.stream(head.id, head.preimage)?;
        let mut charge = 0usize;
        let mut w = ChunkWire::new(body, start, len);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                2 => {
                    let (s, l) = w.range()?;
                    let rec = body.slice(s, l, scratch);
                    charge = charge.saturating_add(builder.record(
                        rec,
                        stream,
                        head.stream_encoded,
                        cfg,
                    )?);
                }
                _ => w.skip(wt)?,
            }
        }
        self.charge(charge);
        Ok(())
    }
}

/// The ways of producing the flush's RLOG objects the bench compares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arm {
    /// Today's path: prost decode, projection, normalize, group by shard,
    /// writer-order sort, `try_from_rows`, push, finish.
    Row,
    /// The walker's pieces in request order, one push per request.
    DirectN,
    /// D-N with each request's scopes walked in stream-id order.
    DirectNSorted,
    /// The walker's pieces merged into one batch in request order first.
    DirectOne,
    /// The walker's pieces merged into one batch in the writer's order first.
    DirectOneWo,
    /// Arm R over gzip bodies: the server's chunked inflate, then prost
    /// decode over the chunks.
    RowGz,
    /// D-N over gzip bodies inflated into the server's chunks, walked across
    /// chunk boundaries.
    DirectGzN,
    /// D-N-sorted over the chunks.
    DirectGzNSorted,
    /// D-1 over the chunks.
    DirectGzOne,
    /// D-1-wo over the chunks.
    DirectGzOneWo,
}

/// How a direct arm turns one window's pieces of a shard into the batches it
/// pushes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Assemble {
    /// Every piece pushed as it is.
    Pieces,
    /// One batch, the pieces' rows in request order.
    Merge,
    /// One batch, the pieces' rows in the writer's order.
    MergeWriterOrder,
}

impl Arm {
    pub const ALL: [Arm; 10] = [
        Arm::Row,
        Arm::DirectN,
        Arm::DirectNSorted,
        Arm::DirectOne,
        Arm::DirectOneWo,
        Arm::RowGz,
        Arm::DirectGzN,
        Arm::DirectGzNSorted,
        Arm::DirectGzOne,
        Arm::DirectGzOneWo,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Arm::Row => "R",
            Arm::DirectN => "D-N",
            Arm::DirectNSorted => "D-N-sorted",
            Arm::DirectOne => "D-1",
            Arm::DirectOneWo => "D-1-wo",
            Arm::RowGz => "RG",
            Arm::DirectGzN => "DG-x",
            Arm::DirectGzNSorted => "DG-x-sorted",
            Arm::DirectGzOne => "DG-x-1",
            Arm::DirectGzOneWo => "DG-x-1-wo",
        }
    }

    pub fn from_name(name: &str) -> Option<Arm> {
        Arm::ALL.into_iter().find(|a| a.name() == name)
    }

    pub fn gzip(self) -> bool {
        matches!(
            self,
            Arm::RowGz
                | Arm::DirectGzN
                | Arm::DirectGzNSorted
                | Arm::DirectGzOne
                | Arm::DirectGzOneWo
        )
    }

    pub fn direct(self) -> bool {
        !matches!(self, Arm::Row | Arm::RowGz)
    }

    /// The order the arm's walker visits scopes in.
    pub fn order(self) -> WalkOrder {
        match self {
            Arm::DirectNSorted | Arm::DirectGzNSorted => WalkOrder::StreamId,
            _ => WalkOrder::Request,
        }
    }

    pub fn assemble(self) -> Assemble {
        match self {
            Arm::DirectOne | Arm::DirectGzOne => Assemble::Merge,
            Arm::DirectOneWo | Arm::DirectGzOneWo => Assemble::MergeWriterOrder,
            _ => Assemble::Pieces,
        }
    }

    /// The gzip arm that walks and assembles as this identity arm does.
    pub fn gzip_twin(self) -> Arm {
        match self {
            Arm::Row => Arm::RowGz,
            Arm::DirectN => Arm::DirectGzN,
            Arm::DirectNSorted => Arm::DirectGzNSorted,
            Arm::DirectOne => Arm::DirectGzOne,
            Arm::DirectOneWo => Arm::DirectGzOneWo,
            gz => gz,
        }
    }
}

/// Thread CPU per stage, in ns, summed over a whole arm.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stages {
    /// Gzip arms: the inflate with its checks, and freeing the inflated body
    /// and its budget charges after the decode or walk.
    pub inflate: u64,
    /// Arm R: prost decode. D arms: the walk, which also projects,
    /// validates and splits by shard.
    pub decode_or_walk: u64,
    pub projection: u64,
    pub normalize: u64,
    /// Arm R: routing each record to its shard's vector.
    pub grouping: u64,
    /// Arm R: the flush's stream-preimage consistency check.
    pub stream_check: u64,
    /// Arm R: the writer-order sort and `try_from_rows`. The merging arms:
    /// the merge. The arms that push pieces: none.
    pub batch_build: u64,
    /// `RlogWriter` construction, `push_columnar` (with its `validate`) and
    /// `finish_with_stats`.
    pub encode: u64,
    /// Arm R: dropping the normalized records. The merging arms: dropping
    /// the merged pieces.
    pub drop: u64,
    /// The whole arm, from before the first request to after the last
    /// object, every stage above included, less the time the gzip arms spend
    /// comparing inflated bodies with the fixture.
    pub whole: u64,
}

impl Stages {
    pub fn named(&self) -> [(&'static str, u64); 9] {
        [
            ("inflate", self.inflate),
            ("decode or walk", self.decode_or_walk),
            ("projection", self.projection),
            ("normalize", self.normalize),
            ("grouping", self.grouping),
            ("stream check", self.stream_check),
            ("batch build", self.batch_build),
            ("encode", self.encode),
            ("drop", self.drop),
        ]
    }

    pub fn staged(&self) -> u64 {
        self.named().iter().map(|(_, ns)| ns).sum()
    }
}

/// One arm over the whole fixture.
pub struct ArmRun {
    pub arm: Arm,
    pub stages: Stages,
    pub lines_sent: u64,
    /// Sum over requests of the projection total the arm computed.
    pub projected: u64,
    /// Requests the walker refused, with the reason.
    pub bails: Vec<(usize, Bail)>,
    /// Objects in (window, shard) order; `None` for a shard no line of the
    /// window routed to.
    pub objects: Vec<Option<Vec<u8>>>,
    /// Fixture builds counted between the arm's first and last timer read.
    pub builds_in_timer: u64,
    /// Gzip bodies whose inflate was refused, with the reason.
    pub refusals: Vec<(usize, GzRefusal)>,
    /// Gzip arms: bytes inflated, summed over requests.
    pub inflated_bytes: u64,
    /// The uncompressed fixture bytes of the requests the arm covered.
    pub uncompressed_bytes: u64,
    /// Gzip arms: requests whose inflated bytes differ from the fixture's
    /// uncompressed body.
    pub inflated_mismatch: Vec<usize>,
    /// Thread CPU spent on that comparison, left out of `stages.whole`.
    pub compare_ns: u64,
}

/// What every arm shares.
pub struct ArmInput<'a> {
    /// Uncompressed bodies.
    pub bodies: &'a [Bytes],
    /// The same bodies gzip-compressed, by [`gzip_body`].
    pub gz_bodies: &'a [Bytes],
    pub lines: &'a [usize],
    pub requests_per_object: usize,
    pub walk: WalkConfig,
    pub rules: &'a TenantRules,
    /// The identity each `(shard, window)` object is written under;
    /// [`bench_identity`] in the bench.
    pub identity: &'a dyn Fn(u32, usize) -> ObjectIdentity,
}

pub fn thread_cpu_ns() -> u64 {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

/// The `RlogConfig` the logs flush builds from the default `IngestConfig`.
pub fn flush_rlog_config() -> RlogConfig {
    let c = IngestConfig::default();
    RlogConfig {
        zstd_level: c.rlog_zstd_level.get(),
        group_target_blocks: c.rlog_group_target_blocks.get(),
        chunk_order: c.rlog_chunk_order.get(),
        page_choice: c.rlog_page_choice,
        ..RlogConfig::default()
    }
}

pub fn bench_identity(shard: u32, window: usize) -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0x4e; 16],
        shard,
        writer_id: [0x97; 16],
        writer_epoch: 1,
        writer_seq: window as u64,
    }
}

pub fn encode(
    cfg: &RlogConfig,
    shard: u32,
    window: usize,
    batches: impl IntoIterator<Item = ColumnarLogBatch>,
) -> anyhow::Result<Vec<u8>> {
    encode_as(cfg, bench_identity(shard, window), batches)
}

/// The object `batches` encode to under `identity`, with the writer the logs
/// flush builds for a tenant with no indexed field, typed attribute column
/// or clustering key.
pub fn encode_as(
    cfg: &RlogConfig,
    identity: ObjectIdentity,
    batches: impl IntoIterator<Item = ColumnarLogBatch>,
) -> anyhow::Result<Vec<u8>> {
    let mut writer = RlogWriter::new(*cfg, identity);
    for batch in batches {
        writer
            .push_columnar(batch)
            .map_err(|e| anyhow::anyhow!("push_columnar: {e}"))?;
    }
    let (bytes, _stats) = writer
        .finish_with_stats()
        .map_err(|e| anyhow::anyhow!("finish: {e}"))?;
    Ok(bytes)
}

/// The flush's check that every record of one stream id carries the same
/// preimage, as `ravel_ingest`'s `check_stream_attrs` runs it.
fn check_stream_attrs(records: &[NormalizedLogRecord]) -> anyhow::Result<()> {
    let mut streams: HashMap<LogStreamId, &std::sync::Arc<[u8]>> = HashMap::new();
    for r in records {
        let first = *streams.entry(r.stream_id).or_insert(&r.stream_attrs);
        if !std::sync::Arc::ptr_eq(first, &r.stream_attrs) && first[..] != r.stream_attrs[..] {
            anyhow::bail!("stream {} carries two preimages", r.stream_id.to_hex());
        }
    }
    Ok(())
}

/// The row order the logs flush builds its batch in when the object has no
/// clustering key, as `ravel_ingest`'s `in_writer_order` computes it: by
/// stream id, then timestamp, ties in arrival order. The writer's stable sort
/// on the same key then moves no row.
fn in_writer_order(records: &[NormalizedLogRecord]) -> Vec<RecordRef<'_>> {
    let mut keyed: Vec<(u128, i64, usize, &NormalizedLogRecord)> = records
        .iter()
        .enumerate()
        .map(|(i, r)| (u128::from_be_bytes(r.stream_id.0), r.ts_ns, i, r))
        .collect();
    keyed.sort_unstable_by_key(|&(stream, ts, arrival, _)| (stream, ts, arrival));
    keyed.into_iter().map(|(.., r)| RecordRef(r)).collect()
}

/// One record, borrowed, as `ravel_ingest`'s flush wraps it.
struct RecordRef<'a>(&'a NormalizedLogRecord);

impl LogRowRef for RecordRef<'_> {
    fn stream_id(&self) -> LogStreamId {
        self.0.stream_id()
    }
    fn stream_attrs(&self) -> &[u8] {
        self.0.stream_attrs()
    }
    fn ts_ns(&self) -> i64 {
        self.0.ts_ns()
    }
    fn observed_ts_ns(&self) -> i64 {
        self.0.observed_ts_ns()
    }
    fn severity_num(&self) -> u8 {
        self.0.severity_num()
    }
    fn flags(&self) -> u32 {
        self.0.flags()
    }
    fn severity_text(&self) -> &str {
        self.0.severity_text()
    }
    fn body(&self) -> &str {
        self.0.body()
    }
    fn trace_id(&self) -> Option<&[u8; 16]> {
        self.0.trace_id()
    }
    fn span_id(&self) -> Option<&[u8; 8]> {
        self.0.span_id()
    }
    fn attrs(&self) -> &[(String, AttrValue)] {
        self.0.attrs()
    }
}

/// Runs one arm over every whole window of `requests_per_object` requests.
/// `in_timer` runs once inside the arm's timed window; the bench passes a
/// no-op and a test passes a fixture build to prove the check sees it.
pub fn run_arm(
    arm: Arm,
    input: &ArmInput<'_>,
    builds: &FixtureBuilds,
    in_timer: &mut dyn FnMut(Arm),
) -> anyhow::Result<ArmRun> {
    if !input.rules.is_empty() {
        anyhow::bail!("the walker builds no ipcrypt rules; run with none");
    }
    let windows = input.bodies.len() / input.requests_per_object;
    let shards = input.walk.shards;
    let rlog = flush_rlog_config();
    let limits = &input.walk.limits;
    let mut out = ArmRun {
        arm,
        stages: Stages::default(),
        lines_sent: input.lines[..windows * input.requests_per_object]
            .iter()
            .map(|n| *n as u64)
            .sum(),
        projected: 0,
        bails: Vec::new(),
        objects: Vec::with_capacity(windows * shards as usize),
        builds_in_timer: 0,
        refusals: Vec::new(),
        inflated_bytes: 0,
        uncompressed_bytes: input.bodies[..windows * input.requests_per_object]
            .iter()
            .map(|b| b.len() as u64)
            .sum(),
        inflated_mismatch: Vec::new(),
        compare_ns: 0,
    };
    let budget = unlimited_budget();
    let s = &mut out.stages;
    // Checks an inflated body against the fixture outside every stage; its
    // CPU is taken out of the whole-arm figure.
    let mut compare = |i: usize, parts: &mut dyn Iterator<Item = &[u8]>| {
        let c0 = thread_cpu_ns();
        let want = &input.bodies[i][..];
        let (mut at, mut equal) = (0usize, true);
        for part in parts {
            equal &= want.get(at..at + part.len()) == Some(part);
            at += part.len();
        }
        out.inflated_bytes += at as u64;
        if !equal || at != want.len() {
            out.inflated_mismatch.push(i);
        }
        out.compare_ns += thread_cpu_ns() - c0;
    };
    let builds_before = builds.count();
    let start = thread_cpu_ns();
    in_timer(arm);
    for window in 0..windows {
        let requests = window * input.requests_per_object..(window + 1) * input.requests_per_object;
        match arm {
            Arm::Row | Arm::RowGz => {
                let mut groups: Vec<Vec<NormalizedLogRecord>> =
                    (0..shards).map(|_| Vec::new()).collect();
                for i in requests {
                    let mut inflated = None;
                    if arm == Arm::RowGz {
                        let t0 = thread_cpu_ns();
                        let r =
                            inflate_chunked(&input.gz_bodies[i], MAX_INFLATED_BODY_BYTES, &budget);
                        s.inflate += thread_cpu_ns() - t0;
                        match r {
                            Ok((chunks, charges)) => {
                                compare(i, &mut chunks.iter().map(|c| &c[..]));
                                inflated = Some((ChunkedBuf::new(chunks), charges));
                            }
                            Err(refusal) => {
                                out.refusals.push((i, refusal));
                                continue;
                            }
                        }
                    }
                    let t0 = thread_cpu_ns();
                    let req = match inflated.as_mut() {
                        Some((buf, _)) => ExportLogsServiceRequest::decode(buf)?,
                        None => ExportLogsServiceRequest::decode(&input.bodies[i][..])?,
                    };
                    let decoded = thread_cpu_ns();
                    s.decode_or_walk += decoded - t0;
                    let mut t1 = decoded;
                    if let Some(body) = inflated.take() {
                        drop(body);
                        t1 = thread_cpu_ns();
                        s.inflate += t1 - decoded;
                    }
                    let projected = project_log_resolved_label_bytes(&req, limits, input.rules);
                    let t2 = thread_cpu_ns();
                    out.projected += projected.get() as u64;
                    let normalized = normalize_logs_projected(
                        req,
                        limits,
                        input.rules,
                        input.walk.ingest_ts_ns,
                        projected,
                    );
                    let t3 = thread_cpu_ns();
                    if !normalized.rejected.is_empty() || normalized.body_conversions != 0 {
                        anyhow::bail!("normalize rejected or converted part of request {i}");
                    }
                    for r in normalized.records {
                        let shard = shard_for_log(&r.stream_id, shards) as usize;
                        groups[shard].push(r);
                    }
                    let t4 = thread_cpu_ns();
                    s.projection += t2 - t1;
                    s.normalize += t3 - t2;
                    s.grouping += t4 - t3;
                }
                for (shard, records) in groups.into_iter().enumerate() {
                    if records.is_empty() {
                        out.objects.push(None);
                        continue;
                    }
                    let t0 = thread_cpu_ns();
                    check_stream_attrs(&records)?;
                    let t1 = thread_cpu_ns();
                    let batch = ColumnarLogBatch::try_from_rows(&in_writer_order(&records))
                        .map_err(|e| anyhow::anyhow!("try_from_rows: {e}"))?;
                    let t2 = thread_cpu_ns();
                    drop(records);
                    let t3 = thread_cpu_ns();
                    let object = encode_as(&rlog, (input.identity)(shard as u32, window), [batch])?;
                    let t4 = thread_cpu_ns();
                    out.objects.push(Some(object));
                    s.stream_check += t1 - t0;
                    s.batch_build += t2 - t1;
                    s.drop += t3 - t2;
                    s.encode += t4 - t3;
                }
            }
            _ => {
                let mut groups: Vec<Vec<ColumnarLogBatch>> =
                    (0..shards).map(|_| Vec::new()).collect();
                for i in requests {
                    let walked = match arm.gzip() {
                        true => {
                            let t0 = thread_cpu_ns();
                            let r = inflate_chunked(
                                &input.gz_bodies[i],
                                MAX_INFLATED_BODY_BYTES,
                                &budget,
                            );
                            s.inflate += thread_cpu_ns() - t0;
                            let (chunks, charges) = match r {
                                Ok(inflated) => inflated,
                                Err(refusal) => {
                                    out.refusals.push((i, refusal));
                                    continue;
                                }
                            };
                            compare(i, &mut chunks.iter().map(|c| &c[..]));
                            let t1 = thread_cpu_ns();
                            let walked = walk_chunks_ordered(&chunks, &input.walk, arm.order());
                            let t2 = thread_cpu_ns();
                            drop(chunks);
                            drop(charges);
                            let t3 = thread_cpu_ns();
                            s.decode_or_walk += t2 - t1;
                            s.inflate += t3 - t2;
                            walked
                        }
                        false => {
                            let t0 = thread_cpu_ns();
                            let walked = walk_request_ordered(
                                &input.bodies[i][..],
                                &input.walk,
                                arm.order(),
                            );
                            let t1 = thread_cpu_ns();
                            s.decode_or_walk += t1 - t0;
                            walked
                        }
                    };
                    match walked {
                        Ok(walked) => {
                            out.projected += walked.projected as u64;
                            for (shard, piece) in walked.pieces.into_iter().enumerate() {
                                if piece.num_rows > 0 {
                                    groups[shard].push(piece);
                                }
                            }
                        }
                        Err(bail) => out.bails.push((i, bail)),
                    }
                }
                for (shard, pieces) in groups.into_iter().enumerate() {
                    if pieces.is_empty() {
                        out.objects.push(None);
                        continue;
                    }
                    let identity = (input.identity)(shard as u32, window);
                    let object = if arm.assemble() == Assemble::Pieces {
                        let t0 = thread_cpu_ns();
                        let object = encode_as(&rlog, identity, pieces)?;
                        s.encode += thread_cpu_ns() - t0;
                        object
                    } else {
                        let t0 = thread_cpu_ns();
                        let merged = match arm.assemble() {
                            Assemble::MergeWriterOrder => merge_writer_order(&pieces)?,
                            _ => merge(&pieces)?,
                        };
                        let t1 = thread_cpu_ns();
                        drop(pieces);
                        let t2 = thread_cpu_ns();
                        let object = encode_as(&rlog, identity, [merged])?;
                        let t3 = thread_cpu_ns();
                        s.batch_build += t1 - t0;
                        s.drop += t2 - t1;
                        s.encode += t3 - t2;
                        object
                    };
                    out.objects.push(Some(object));
                }
            }
        }
    }
    out.stages.whole = (thread_cpu_ns() - start).saturating_sub(out.compare_ns);
    out.builds_in_timer = builds.count() - builds_before;
    Ok(out)
}

/// The pieces as one batch, through `ColumnarBatchBuilder`.
pub fn merge(pieces: &[ColumnarLogBatch]) -> anyhow::Result<ColumnarLogBatch> {
    let mut builder = ColumnarBatchBuilder::new();
    for piece in pieces {
        let src = AppendSource::new(piece).map_err(|e| anyhow::anyhow!("append source: {e}"))?;
        builder
            .append_rows(&src, 0..piece.num_rows)
            .map_err(|e| anyhow::anyhow!("append_rows: {e}"))?;
    }
    builder
        .finish()
        .map_err(|e| anyhow::anyhow!("merge finish: {e}"))
}

/// The pieces as one batch whose rows are in the writer's order for an
/// object without a clustering key: by stream id, then timestamp, ties in
/// arrival order, which is piece order and then row order within a piece.
///
/// The pieces are merged in request order first and that one batch is
/// appended in the writer's order, so the builder resolves one source's
/// columns and streams once. Appending from the pieces directly switches
/// source at nearly every row, and each switch resolves them again.
pub fn merge_writer_order(pieces: &[ColumnarLogBatch]) -> anyhow::Result<ColumnarLogBatch> {
    let arrival = merge(pieces)?;
    let mut keyed: Vec<(u128, i64, u32)> = (0..arrival.num_rows)
        .map(|row| {
            let id = arrival.stream_ids[arrival.stream_refs[row] as usize];
            (u128::from_be_bytes(id.0), arrival.ts_ns[row], row as u32)
        })
        .collect();
    keyed.sort_unstable();
    let mut runs: Vec<std::ops::Range<usize>> = Vec::new();
    for &(_, _, row) in &keyed {
        let row = row as usize;
        match runs.last_mut() {
            Some(r) if r.end == row => r.end += 1,
            _ => runs.push(row..row + 1),
        }
    }
    let src = AppendSource::new(&arrival).map_err(|e| anyhow::anyhow!("append source: {e}"))?;
    let mut builder = ColumnarBatchBuilder::new();
    builder
        .append_row_runs(&src, &runs)
        .map_err(|e| anyhow::anyhow!("append_row_runs: {e}"))?;
    builder
        .finish()
        .map_err(|e| anyhow::anyhow!("merge finish: {e}"))
}

/// Records an object holds, from its skip index.
pub fn object_lines(object: &[u8]) -> anyhow::Result<u64> {
    let dirs = RlogReader::decode_directories(&object, &RlogConfig::default())
        .map_err(|e| anyhow::anyhow!("decode_directories: {e}"))?;
    Ok(dirs
        .skip_index()
        .l0
        .iter()
        .map(|e| u64::from(e.record_count))
        .sum())
}

/// One check's outcome, with what it saw.
#[derive(Clone, Debug)]
pub struct Check {
    pub name: &'static str,
    pub pass: bool,
    pub detail: String,
}

/// The run's checks over one round of the arms.
pub fn checks(runs: &[ArmRun]) -> anyhow::Result<Vec<Check>> {
    let mut out = Vec::new();
    let row = runs
        .iter()
        .find(|r| r.arm == Arm::Row)
        .ok_or_else(|| anyhow::anyhow!("no arm R run"))?;

    let mut differ = Vec::new();
    for run in runs.iter().filter(|r| r.arm != Arm::Row) {
        if run.objects.len() != row.objects.len() {
            differ.push(format!(
                "{} wrote {} object slots, R {}",
                run.arm.name(),
                run.objects.len(),
                row.objects.len()
            ));
            continue;
        }
        let n = run
            .objects
            .iter()
            .zip(&row.objects)
            .filter(|(a, b)| a != b)
            .count();
        if n > 0 {
            differ.push(format!("{}: {n} objects differ from R", run.arm.name()));
        }
    }
    let objects = row.objects.iter().filter(|o| o.is_some()).count();
    out.push(Check {
        name: "object bytes equal in every arm",
        pass: differ.is_empty() && objects > 0,
        detail: if differ.is_empty() {
            let arms: Vec<_> = runs.iter().map(|r| r.arm.name()).collect();
            format!("{objects} objects, byte-equal across {}", arms.join(", "))
        } else {
            differ.join("; ")
        },
    });

    let bails: Vec<String> = runs
        .iter()
        .flat_map(|r| {
            r.bails
                .iter()
                .map(move |(i, b)| format!("{} request {i}: {b:?}", r.arm.name()))
                .chain(
                    r.refusals
                        .iter()
                        .map(move |(i, g)| format!("{} request {i}: {g:?}", r.arm.name())),
                )
        })
        .collect();
    out.push(Check {
        name: "no walker bail and no inflate refusal",
        pass: bails.is_empty(),
        detail: if bails.is_empty() {
            "0 bails, 0 refusals".to_string()
        } else {
            format!("{} bails or refusals, first {}", bails.len(), bails[0])
        },
    });

    let mut inflated_ok = true;
    let mut inflated = Vec::new();
    for run in runs.iter().filter(|r| r.arm.gzip()) {
        inflated_ok &= run.inflated_bytes == run.uncompressed_bytes
            && run.inflated_mismatch.is_empty()
            && run.uncompressed_bytes > 0;
        inflated.push(format!(
            "{} {}/{} bytes, {} bodies differ",
            run.arm.name(),
            run.inflated_bytes,
            run.uncompressed_bytes,
            run.inflated_mismatch.len()
        ));
    }
    out.push(Check {
        name: "inflated bytes equal the uncompressed bodies",
        pass: inflated_ok,
        detail: if inflated.is_empty() {
            "no gzip arm ran".to_string()
        } else {
            inflated.join(", ")
        },
    });

    let mut lines = Vec::new();
    let mut lines_ok = true;
    for run in runs {
        let mut encoded = 0u64;
        for object in run.objects.iter().flatten() {
            encoded += object_lines(object)?;
        }
        lines_ok &= encoded == run.lines_sent && encoded > 0;
        lines.push(format!("{} {encoded}/{}", run.arm.name(), run.lines_sent));
    }
    out.push(Check {
        name: "lines encoded equal lines sent",
        pass: lines_ok,
        detail: lines.join(", "),
    });

    let mut projection_ok = true;
    let mut projection = Vec::new();
    for run in runs {
        projection_ok &= run.projected == row.projected && row.projected > 0;
        projection.push(format!("{} {}", run.arm.name(), run.projected));
    }
    out.push(Check {
        name: "projection total equals the row path's",
        pass: projection_ok,
        detail: projection.join(", "),
    });

    let builds: u64 = runs.iter().map(|r| r.builds_in_timer).sum();
    out.push(Check {
        name: "no fixture build inside an arm's timer",
        pass: builds == 0,
        detail: format!("{builds} builds"),
    });
    Ok(out)
}
