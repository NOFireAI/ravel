//! Bench-only prototype for issue #4978 (part of #3853): decode an OTLP/HTTP
//! logs request body straight into one columnar batch per shard, without
//! prost structs or normalized row records, and the three-arm harness that
//! prices it against today's path. `benches/logs_direct_decode.rs` runs the
//! harness at full size; `tests/logs_direct_decode.rs` checks the walker
//! against the row path. Nothing here is wired into the server.
//!
//! The walker admits only requests the row path stores unchanged: every
//! record kept, no attribute dropped, no body converted. Anything else is a
//! typed [`Bail`] and yields nothing, so a caller would fall back to the row
//! path for that request.

use std::collections::HashMap;

use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use prost::Message as _;
use ravel_ingest::IngestConfig;
use ravel_ipcrypt::rules::TenantRules;
use ravel_logseg::columnar_batch::{AppendSource, ColumnarBatchBuilder};
use ravel_logseg::{
    AttrValue, Bitmap, ColumnarLogBatch, DynCells, DynColumn, FieldType, LogStreamId,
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

/// Walks one uncompressed `ExportLogsServiceRequest` body.
pub fn walk_request(body: &[u8], cfg: &WalkConfig) -> Result<Walked, Bail> {
    let mut walk = Walk {
        cfg,
        shards: (0..cfg.shards).map(|_| ShardBuilder::new()).collect(),
        projected: 0,
        lines: 0,
    };
    let mut w = Wire::new(body);
    while !w.done() {
        let (tag, wt) = w.key()?;
        match tag {
            1 => {
                expect(wt, LEN, "ExportLogsServiceRequest.resource_logs")?;
                walk.resource_logs(w.bytes()?)?;
            }
            _ => w.skip(wt)?,
        }
    }
    if walk.lines > cfg.limits.max_records_per_request {
        return Err(Bail::Limit("records per request"));
    }
    if walk.projected > cfg.limits.max_resolved_label_bytes_per_request {
        return Err(Bail::Limit("resolved label bytes per request"));
    }
    Ok(Walked {
        pieces: walk.shards.into_iter().map(ShardBuilder::finish).collect(),
        projected: walk.projected,
        lines: walk.lines,
    })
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

impl Walk<'_> {
    fn charge(&mut self, bytes: usize) {
        self.projected = self.projected.saturating_add(bytes);
    }

    fn resource_logs(&mut self, buf: &[u8]) -> Result<(), Bail> {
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
                2 => self.scope_logs(w.bytes()?, &res)?,
                _ => w.skip(wt)?,
            }
        }
        if self.lines == lines_before {
            return Err(Bail::EmptyGroup);
        }
        Ok(())
    }

    fn scope_logs(&mut self, buf: &[u8], res: &AttrSet) -> Result<(), Bail> {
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
        let limits = &self.cfg.limits;
        let sc = match found {
            Some(buf) => scope(buf, limits)?,
            None => Scope {
                name: "",
                version: "",
                attrs: AttrSet::default().close(0, "scope attributes")?,
            },
        };
        let stream_encoded = res
            .encoded
            .saturating_add(encoded_bytes_len(sc.name.len()))
            .saturating_add(encoded_bytes_len(sc.version.len()))
            .saturating_add(sc.attrs.encoded);
        self.charge(sc.attrs.stored.saturating_add(stream_encoded));

        let preimage = stream_attrs_bytes(&res.attrs, sc.name, sc.version, &sc.attrs.attrs);
        let id = log_stream_id_from_preimage(&preimage);
        let shard = shard_for_log(&id, self.cfg.shards) as usize;
        let cfg = self.cfg;
        let builder = self
            .shards
            .get_mut(shard)
            .ok_or(Bail::Limit("shard count"))?;
        let stream = builder.stream(id, preimage)?;
        let mut charge = 0usize;
        let mut w = Wire::new(buf);
        while !w.done() {
            let (tag, wt) = w.key()?;
            match tag {
                2 => {
                    let rec = w.bytes()?;
                    charge =
                        charge.saturating_add(builder.record(rec, stream, stream_encoded, cfg)?);
                }
                _ => w.skip(wt)?,
            }
        }
        self.charge(charge);
        self.lines += records;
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

/// The three ways of producing the flush's RLOG objects the bench compares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arm {
    /// Today's path: prost decode, projection, normalize, group by shard,
    /// `try_from_rows`, push, finish.
    Row,
    /// The walker's pieces, one push per request.
    DirectN,
    /// The walker's pieces merged into one batch first.
    DirectOne,
}

impl Arm {
    pub const ALL: [Arm; 3] = [Arm::Row, Arm::DirectN, Arm::DirectOne];

    pub fn name(self) -> &'static str {
        match self {
            Arm::Row => "R",
            Arm::DirectN => "D-N",
            Arm::DirectOne => "D-1",
        }
    }
}

/// Thread CPU per stage, in ns, summed over a whole arm.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stages {
    /// Arm R: prost decode. D arms: the walk, which also projects,
    /// validates and splits by shard.
    pub decode_or_walk: u64,
    pub projection: u64,
    pub normalize: u64,
    /// Arm R: routing each record to its shard's vector.
    pub grouping: u64,
    /// Arm R: the flush's stream-preimage consistency check.
    pub stream_check: u64,
    /// Arm R: `try_from_rows`. D-1: the merge. D-N: none.
    pub batch_build: u64,
    /// `RlogWriter` construction, `push_columnar` (with its `validate`) and
    /// `finish_with_stats`.
    pub encode: u64,
    /// Arm R: dropping the normalized records. D-1: dropping the merged
    /// pieces.
    pub drop: u64,
    /// The whole arm, from before the first request to after the last
    /// object, every stage above included.
    pub whole: u64,
}

impl Stages {
    pub fn named(&self) -> [(&'static str, u64); 8] {
        [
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
}

/// What every arm shares.
pub struct ArmInput<'a> {
    pub bodies: &'a [Bytes],
    pub lines: &'a [usize],
    pub requests_per_object: usize,
    pub walk: WalkConfig,
    pub rules: &'a TenantRules,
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

fn identity(shard: u32, window: usize) -> ObjectIdentity {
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
    let mut writer = RlogWriter::new(*cfg, identity(shard, window));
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
    };
    let s = &mut out.stages;
    let builds_before = builds.count();
    let start = thread_cpu_ns();
    in_timer(arm);
    for window in 0..windows {
        let requests = window * input.requests_per_object..(window + 1) * input.requests_per_object;
        match arm {
            Arm::Row => {
                let mut groups: Vec<Vec<NormalizedLogRecord>> =
                    (0..shards).map(|_| Vec::new()).collect();
                for i in requests {
                    let t0 = thread_cpu_ns();
                    let req = ExportLogsServiceRequest::decode(&input.bodies[i][..])?;
                    let t1 = thread_cpu_ns();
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
                    s.decode_or_walk += t1 - t0;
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
                    let batch = ColumnarLogBatch::try_from_rows(&records)
                        .map_err(|e| anyhow::anyhow!("try_from_rows: {e}"))?;
                    let t2 = thread_cpu_ns();
                    drop(records);
                    let t3 = thread_cpu_ns();
                    let object = encode(&rlog, shard as u32, window, [batch])?;
                    let t4 = thread_cpu_ns();
                    out.objects.push(Some(object));
                    s.stream_check += t1 - t0;
                    s.batch_build += t2 - t1;
                    s.drop += t3 - t2;
                    s.encode += t4 - t3;
                }
            }
            Arm::DirectN | Arm::DirectOne => {
                let mut groups: Vec<Vec<ColumnarLogBatch>> =
                    (0..shards).map(|_| Vec::new()).collect();
                for i in requests {
                    let t0 = thread_cpu_ns();
                    let walked = walk_request(&input.bodies[i][..], &input.walk);
                    let t1 = thread_cpu_ns();
                    s.decode_or_walk += t1 - t0;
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
                    let object = if arm == Arm::DirectN {
                        let t0 = thread_cpu_ns();
                        let object = encode(&rlog, shard as u32, window, pieces)?;
                        s.encode += thread_cpu_ns() - t0;
                        object
                    } else {
                        let t0 = thread_cpu_ns();
                        let merged = merge(&pieces)?;
                        let t1 = thread_cpu_ns();
                        drop(pieces);
                        let t2 = thread_cpu_ns();
                        let object = encode(&rlog, shard as u32, window, [merged])?;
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
    s.whole = thread_cpu_ns() - start;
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

/// The run's checks over one round of the three arms.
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
            format!("{objects} objects, byte-equal across R, D-N and D-1")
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
        })
        .collect();
    out.push(Check {
        name: "walker bails on no request",
        pass: bails.is_empty(),
        detail: if bails.is_empty() {
            "0 bails".to_string()
        } else {
            format!("{} bails, first {}", bails.len(), bails[0])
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
