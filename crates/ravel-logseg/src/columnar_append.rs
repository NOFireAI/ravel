//! [`ColumnarCellAppender`], which builds a [`ColumnarLogBatch`] piece from
//! cells as a protobuf walker meets them, without building a row per record
//! (ADR-5213).
//!
//! Nothing in production calls it yet: the OTLP logs walker in ravel-otlp
//! (#5222) is its first caller, and the shard ingests its pieces (#5221).
//!
//! # API
//!
//! ```text
//! let mut app = ColumnarCellAppender::new(max_columns);
//! app.start_stream(stream_id, stream_attrs_blob)?;  // once per ScopeLogs
//! app.begin_record()?;
//! app.attr("http.method", CellValue::Str("GET"))?;  // 0..n cells
//! app.end_record(&RecordFields { ts_ns, body, .. })?;
//! let piece: ColumnarLogBatch = app.finish()?;
//! ```
//!
//! - [`ColumnarCellAppender::start_stream`] names the stream the following
//!   records belong to. A stream may be started again later in the piece, in
//!   any order; a stream started and left with no record is not in the
//!   result (the `restart` and `phantom` drives of test
//!   `appended_cells_equal_try_from_rows`).
//! - [`ColumnarCellAppender::begin_record`] opens a record in the current
//!   stream, [`ColumnarCellAppender::attr`] appends one attribute cell to it
//!   (a [`CellValue`], with the value kinds of an [`AttrValue`]), and
//!   [`ColumnarCellAppender::end_record`] closes it with its fixed fields
//!   ([`RecordFields`]), which the walker may meet after the attributes.
//! - [`ColumnarCellAppender::finish`] returns the piece.
//!
//! # The result
//!
//! The piece equals, as a struct and as the object the writer encodes from
//! it, [`ColumnarLogBatch::try_from_rows`] over the equivalent rows in append
//! order (test `appended_cells_equal_try_from_rows`): row `i` is the `i`-th
//! record begun, with the stream current at its `begin_record` and its cells
//! in `attr` call order. So rows keep append order, and the stream directory
//! is ascending by stream id with `stream_refs` holding each row's rank in it
//! ([`ColumnarCellAppender::finish`]); a stream's blob is the one given to
//! the `start_stream` call that preceded its first record, and later blobs
//! for that id are ignored, as `try_from_rows` keeps the first row's (the
//! test's `alt` blobs). Within
//! a record, the first cell of a `(name, type)` takes the column cell and a
//! later one goes to that row's residuals, and dynamic columns are ordered by
//! `(name, type)`.
//!
//! Columns are found through one piece-wide hint per attribute position,
//! checked by name and type, falling back to one piece-wide map keyed by
//! name (the `hints` and `col_index` lookups in
//! [`ColumnarCellAppender::attr`]), so a record of a new stream that repeats
//! an earlier stream's attribute layout hits the hint.
//!
//! # Refusals
//!
//! Every method returns [`CellAppendError`] instead of panicking, a call out
//! of order included (test `calls_out_of_order_are_refused`). A call
//! that would create the column past the cap given to
//! [`ColumnarCellAppender::new`] is refused before the column exists
//! ([`CellAppendError::ColumnCap`], test
//! `the_column_cap_refuses_before_the_piece_exceeds_it`). A `Str`/`Bytes`
//! cell that would take its column past [`VAR_BYTES_MAX`] bytes is refused
//! with the error `try_from_rows` returns for the same rows
//! ([`CellAppendError::Batch`], test `appended_cells_refuse_where_try_from_rows_refuses`).
//! A `severity_text` or `body` that would take its column past
//! [`VAR_BYTES_MAX`] bytes is refused by [`ColumnarCellAppender::end_record`]
//! the same way, naming that column, instead of wrapping its `u32` offsets
//! (test `an_oversize_body_or_severity_text_is_refused`).
//! Any refusal poisons the appender: every later call, `finish` included,
//! returns [`CellAppendError::Poisoned`] (test
//! `a_refused_appender_is_poisoned`), so the caller drops the piece and
//! takes its fallback path.

use std::collections::HashMap;

use ravel_types::logstream::{AttrValue, LogStreamId};

use crate::block::FastMap;
use crate::columnar_batch::{
    Bitmap, ColumnarLogBatch, DynCells, DynColumn, VAR_BYTES_MAX, VarBytes, attr_field_type,
};
use crate::columnar_rows::{NONE, new_cells, type_slot};
use crate::error::LogSegError;
use crate::record::FieldType;

/// One attribute value, borrowed. The leaf variants let a walker append a
/// cell without building an [`AttrValue`]; [`CellValue::Attr`] carries any
/// value, and is the only way to pass a `List` or `Map`, which resolve to a
/// `Bytes` column holding their canonical bytes as in
/// [`DynCells::push_value`].
#[derive(Clone, Copy, Debug)]
pub enum CellValue<'v> {
    Str(&'v str),
    I64(i64),
    F64(f64),
    Bool(bool),
    Bytes(&'v [u8]),
    Attr(&'v AttrValue),
}

impl<'v> From<&'v AttrValue> for CellValue<'v> {
    fn from(value: &'v AttrValue) -> Self {
        match value {
            AttrValue::Str(s) => CellValue::Str(s),
            AttrValue::I64(x) => CellValue::I64(*x),
            AttrValue::F64(x) => CellValue::F64(*x),
            AttrValue::Bool(x) => CellValue::Bool(*x),
            AttrValue::Bytes(b) => CellValue::Bytes(b),
            AttrValue::List(_) | AttrValue::Map(_) => CellValue::Attr(value),
        }
    }
}

impl CellValue<'_> {
    /// The column type this value resolves to ([`attr_field_type`]).
    fn field_type(self) -> FieldType {
        match self {
            CellValue::Str(_) => FieldType::Str,
            CellValue::I64(_) => FieldType::I64,
            CellValue::F64(_) => FieldType::F64,
            CellValue::Bool(_) => FieldType::Bool,
            CellValue::Bytes(_) => FieldType::Bytes,
            CellValue::Attr(v) => attr_field_type(v),
        }
    }

    /// The owned value, for a residual.
    fn to_attr(self) -> AttrValue {
        match self {
            CellValue::Str(s) => AttrValue::Str(s.to_owned()),
            CellValue::I64(x) => AttrValue::I64(x),
            CellValue::F64(x) => AttrValue::F64(x),
            CellValue::Bool(x) => AttrValue::Bool(x),
            CellValue::Bytes(b) => AttrValue::Bytes(b.to_vec()),
            CellValue::Attr(v) => v.clone(),
        }
    }

    /// [`DynCells::push_value`] of [`Self::to_attr`], without the copy for a
    /// leaf.
    fn push_into(self, cells: &mut DynCells) -> Result<(), LogSegError> {
        match (&mut *cells, self) {
            (DynCells::Str(v), CellValue::Str(s)) => v.try_push(s.as_bytes()),
            (DynCells::Bytes(b), CellValue::Bytes(x)) => b.values.try_push(x),
            (DynCells::I64(v), CellValue::I64(x)) => {
                v.push(x);
                Ok(())
            }
            (DynCells::F64(v), CellValue::F64(x)) => {
                v.push(x);
                Ok(())
            }
            (DynCells::Bool(v), CellValue::Bool(x)) => {
                v.push(x);
                Ok(())
            }
            (cells, CellValue::Attr(v)) => cells.push_value(v),
            (cells, value) => Err(LogSegError::MalformedColumnarBatch(format!(
                "a {:?} value cannot be a cell of a {:?} column",
                value.field_type(),
                cells.field_type(),
            ))),
        }
    }
}

/// The fixed fields of one record, given to
/// [`ColumnarCellAppender::end_record`]: the [`crate::LogRowRef`] fields
/// other than the stream and the attributes.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RecordFields<'r> {
    pub ts_ns: i64,
    pub observed_ts_ns: i64,
    pub severity_num: u8,
    pub flags: u32,
    pub severity_text: &'r str,
    pub body: &'r str,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
}

/// Why a [`ColumnarCellAppender`] call was refused. Every refusal poisons
/// the appender.
#[derive(Debug, thiserror::Error)]
pub enum CellAppendError {
    /// The cell would have created column `cap + 1`.
    #[error("the piece would hold more than {cap} distinct attribute columns")]
    ColumnCap { cap: usize },
    /// A `Str`/`Bytes` cell would take its column past its byte limit; the
    /// [`LogSegError::LimitExceeded`] `try_from_rows` returns for the same
    /// rows, naming the column. Also a `severity_text` or `body` that would
    /// take that column past its byte limit, naming it. `try_from_rows` has
    /// no such refusal: it pushes `severity_text` and `body` unchecked, so for
    /// the same rows it wraps those columns' offsets, which
    /// [`ColumnarLogBatch::validate`] refuses later, where the appender
    /// refuses at once.
    #[error(transparent)]
    Batch(LogSegError),
    /// A call out of order: a record begun with no stream started or while
    /// another is open, a cell or `end_record` with no record open, or
    /// `finish` with a record open.
    #[error("cell appender call out of order: {0}")]
    OutOfOrder(&'static str),
    /// An earlier call was refused, leaving a partial record behind.
    #[error("the cell appender refused an earlier call and holds a partial piece")]
    Poisoned,
}

/// The [`LogSegError::LimitExceeded`] for a push into `column` refused with
/// `e`, naming the column as `try_from_rows` does.
fn limit_exceeded(column: &str, e: LogSegError) -> LogSegError {
    let detail = match e {
        LogSegError::LimitExceeded(detail) => detail,
        other => other.to_string(),
    };
    LogSegError::LimitExceeded(format!("column {column:?}: {detail}"))
}

/// A dynamic column under construction.
struct Col {
    name: String,
    field_type: FieldType,
    cells: DynCells,
    validity: Bitmap,
    /// The last row this column took a cell in, for the first-cell rule (the
    /// module docs, "The result").
    last_row: usize,
}

/// The stream the next record belongs to.
enum Current {
    None,
    /// Started and already holding a record: its provisional position.
    Known(u32),
    /// Started with no record yet; registered by the first `begin_record`.
    Pending(LogStreamId, Vec<u8>),
}

/// Builds one [`ColumnarLogBatch`] piece from cells. See the module docs for
/// the call sequence, the result's order and the refusals.
pub struct ColumnarCellAppender {
    /// Fixed per-row columns, `stream_refs` (provisional positions until
    /// `finish`) and `residual_attrs`, filled as records arrive.
    batch: ColumnarLogBatch,
    max_columns: usize,
    limit: usize,
    /// Streams in first-record order, with the blob that came with it.
    streams: Vec<(LogStreamId, Vec<u8>)>,
    stream_pos: HashMap<LogStreamId, u32>,
    current: Current,
    cols: Vec<Col>,
    col_index: FastMap<Box<str>, [u32; 5]>,
    /// The column each attribute position resolved to last, piece-wide.
    hints: Vec<u32>,
    /// The position of the next cell in the open record, or `None`.
    open: Option<usize>,
    poisoned: bool,
}

impl ColumnarCellAppender {
    /// An empty appender that refuses a cell creating more than
    /// `max_columns` distinct `(name, type)` columns.
    pub fn new(max_columns: usize) -> Self {
        Self::with_byte_limits(max_columns, VAR_BYTES_MAX, VAR_BYTES_MAX)
    }

    /// [`Self::new`] with each `Str`/`Bytes` attribute column's byte limit
    /// lowered to `limit`, as `try_from_rows_with_limit` does, and the
    /// `severity_text` and `body` columns' byte limit lowered to `text_limit`,
    /// so a test reaches either refusal without holding `u32::MAX` bytes.
    pub(crate) fn with_byte_limits(max_columns: usize, limit: usize, text_limit: usize) -> Self {
        let mut batch = ColumnarLogBatch::new();
        batch.severity_text = VarBytes::with_byte_limit(0, 0, text_limit);
        batch.body = VarBytes::with_byte_limit(0, 0, text_limit);
        ColumnarCellAppender {
            batch,
            max_columns,
            limit,
            streams: Vec::new(),
            stream_pos: HashMap::new(),
            current: Current::None,
            cols: Vec::new(),
            col_index: FastMap::default(),
            hints: Vec::new(),
            open: None,
            poisoned: false,
        }
    }

    /// Records finished so far.
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows
    }

    /// Distinct `(name, type)` columns so far.
    pub fn num_columns(&self) -> usize {
        self.cols.len()
    }

    fn refuse<T>(&mut self, e: CellAppendError) -> Result<T, CellAppendError> {
        self.poisoned = true;
        Err(e)
    }

    fn live(&self) -> Result<(), CellAppendError> {
        if self.poisoned {
            Err(CellAppendError::Poisoned)
        } else {
            Ok(())
        }
    }

    /// Makes `id` the stream of the records that follow. `stream_attrs` is
    /// its STREAM_DIR blob ([`crate::LogRowRef::stream_attrs`]); it is copied
    /// only if this id has no record yet in the piece.
    pub fn start_stream(
        &mut self,
        id: LogStreamId,
        stream_attrs: &[u8],
    ) -> Result<(), CellAppendError> {
        self.live()?;
        if self.open.is_some() {
            return self.refuse(CellAppendError::OutOfOrder(
                "start_stream while a record is open",
            ));
        }
        self.current = match self.stream_pos.get(&id) {
            Some(&pos) => Current::Known(pos),
            None => Current::Pending(id, stream_attrs.to_vec()),
        };
        Ok(())
    }

    /// Opens a record in the current stream.
    pub fn begin_record(&mut self) -> Result<(), CellAppendError> {
        self.live()?;
        if self.open.is_some() {
            return self.refuse(CellAppendError::OutOfOrder(
                "begin_record while a record is open",
            ));
        }
        let pos = match std::mem::replace(&mut self.current, Current::None) {
            Current::Known(pos) => pos,
            Current::Pending(id, blob) => {
                let pos = self.streams.len() as u32;
                self.streams.push((id, blob));
                self.stream_pos.insert(id, pos);
                pos
            }
            Current::None => {
                return self.refuse(CellAppendError::OutOfOrder(
                    "begin_record before any start_stream",
                ));
            }
        };
        self.current = Current::Known(pos);
        self.batch.stream_refs.push(pos);
        self.batch.residual_attrs.push(Vec::new());
        self.open = Some(0);
        Ok(())
    }

    /// Appends one attribute cell to the open record.
    pub fn attr(&mut self, name: &str, value: CellValue<'_>) -> Result<(), CellAppendError> {
        self.live()?;
        let Some(j) = self.open else {
            return self.refuse(CellAppendError::OutOfOrder("attr with no record open"));
        };
        self.open = Some(j + 1);
        let row = self.batch.num_rows;
        let ty = value.field_type();

        let hinted = self.hints.get(j).copied().filter(|&c| {
            let col = &self.cols[c as usize];
            col.field_type == ty && col.name == name
        });
        let c = match hinted {
            Some(c) => c,
            None => {
                let found = self
                    .col_index
                    .get(name)
                    .map_or(NONE, |slots| slots[type_slot(ty)]);
                let c = if found != NONE {
                    found
                } else {
                    if self.cols.len() >= self.max_columns {
                        let cap = self.max_columns;
                        return self.refuse(CellAppendError::ColumnCap { cap });
                    }
                    let c = self.cols.len() as u32;
                    self.cols.push(Col {
                        name: name.to_owned(),
                        field_type: ty,
                        cells: new_cells(ty, self.limit),
                        validity: Bitmap::new(),
                        last_row: usize::MAX,
                    });
                    match self.col_index.get_mut(name) {
                        Some(slots) => slots[type_slot(ty)] = c,
                        None => {
                            let mut slots = [NONE; 5];
                            slots[type_slot(ty)] = c;
                            self.col_index.insert(name.into(), slots);
                        }
                    }
                    c
                };
                match self.hints.get_mut(j) {
                    Some(h) => *h = c,
                    None => self.hints.push(c),
                }
                c
            }
        };

        let col = &mut self.cols[c as usize];
        // The first-cell rule (the module docs, "The result").
        if col.last_row == row {
            self.batch.residual_attrs[row].push((name.to_owned(), value.to_attr()));
            return Ok(());
        }
        col.last_row = row;
        if let Err(e) = value.push_into(&mut col.cells) {
            return self.refuse(CellAppendError::Batch(limit_exceeded(name, e)));
        }
        col.validity.pad_to(row);
        col.validity.push(true);
        Ok(())
    }

    /// Closes the open record with its fixed fields.
    pub fn end_record(&mut self, fields: &RecordFields<'_>) -> Result<(), CellAppendError> {
        self.live()?;
        if self.open.is_none() {
            return self.refuse(CellAppendError::OutOfOrder(
                "end_record with no record open",
            ));
        }
        let b = &mut self.batch;
        let refused = match b.severity_text.try_push(fields.severity_text.as_bytes()) {
            Err(e) => Some(("severity_text", e)),
            Ok(()) => b
                .body
                .try_push(fields.body.as_bytes())
                .err()
                .map(|e| ("body", e)),
        };
        if let Some((column, e)) = refused {
            return self.refuse(CellAppendError::Batch(limit_exceeded(column, e)));
        }
        let b = &mut self.batch;
        b.ts_ns.push(fields.ts_ns);
        b.observed_ts_ns.push(fields.observed_ts_ns);
        b.severity_num.push(fields.severity_num);
        b.flags.push(fields.flags);
        match &fields.trace_id {
            Some(t) => {
                b.trace_id.extend_from_slice(t);
                b.trace_id_validity.push(true);
            }
            None => b.trace_id_validity.push(false),
        }
        match &fields.span_id {
            Some(s) => {
                b.span_id.extend_from_slice(s);
                b.span_id_validity.push(true);
            }
            None => b.span_id_validity.push(false),
        }
        b.num_rows += 1;
        self.open = None;
        Ok(())
    }

    /// The piece: the stream directory sorted by id, `stream_refs` remapped
    /// to ranks in it, and the dynamic columns sorted by `(name, type)` with
    /// their validity padded to the row count. Every buffer is shrunk to its
    /// length, so the piece holds no spare capacity (test
    /// `a_finished_piece_holds_no_spare_capacity`).
    pub fn finish(self) -> Result<ColumnarLogBatch, CellAppendError> {
        self.live()?;
        if self.open.is_some() {
            return Err(CellAppendError::OutOfOrder("finish with a record open"));
        }
        let mut batch = self.batch;
        let n = batch.num_rows;

        let mut streams = self.streams;
        let mut order: Vec<u32> = (0..streams.len() as u32).collect();
        order.sort_unstable_by_key(|&p| streams[p as usize].0);
        let mut dense = vec![0u32; streams.len()];
        batch.stream_ids = Vec::with_capacity(streams.len());
        batch.stream_attrs = Vec::with_capacity(streams.len());
        for (rank, &p) in order.iter().enumerate() {
            dense[p as usize] = rank as u32;
            let (id, blob) = &mut streams[p as usize];
            batch.stream_ids.push(*id);
            batch.stream_attrs.push(std::mem::take(blob));
        }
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
        batch.shrink_to_fit();
        Ok(batch)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::record::{LogRecord, stream_attrs_bytes};
    use crate::writer::{ObjectIdentity, RlogConfig, RlogWriter};

    /// Few names, so a record often repeats one, with the same type or another.
    const NAMES: [&str; 6] = ["a", "b", "ab", "b2", "http.method", "late"];

    /// Text with empty strings, non-ASCII and multi-byte characters.
    const TEXT: &str = "[a-zé日\u{1F600} ]{0,6}";

    fn leaf() -> impl Strategy<Value = AttrValue> {
        prop_oneof![
            TEXT.prop_map(AttrValue::Str),
            (-3i64..3).prop_map(AttrValue::I64),
            prop::sample::select(vec![0.0f64, -0.0, 1.5, f64::NAN, f64::INFINITY])
                .prop_map(AttrValue::F64),
            any::<bool>().prop_map(AttrValue::Bool),
            prop::collection::vec(any::<u8>(), 0..5).prop_map(AttrValue::Bytes),
        ]
    }

    fn value() -> impl Strategy<Value = AttrValue> {
        prop_oneof![
            6 => leaf(),
            1 => prop::collection::vec(leaf(), 0..3).prop_map(AttrValue::List),
            1 => prop::collection::vec(("[a-c]", leaf()), 0..3).prop_map(AttrValue::Map),
        ]
    }

    /// An attribute, and whether to pass it as [`CellValue::Attr`] rather
    /// than through [`CellValue::from`].
    fn attr() -> impl Strategy<Value = ((String, AttrValue), bool)> {
        (prop::sample::select(NAMES.to_vec()), value(), any::<bool>())
            .prop_map(|(k, v, generic)| ((k.to_owned(), v), generic))
    }

    /// A decodable STREAM_DIR blob for stream `s`; `alt` gives a second blob
    /// for the same id, so the first one seen must win.
    fn blob(s: u8, alt: bool) -> Vec<u8> {
        let resource = [("service.name".to_owned(), AttrValue::Str(format!("svc{s}")))];
        stream_attrs_bytes(&resource, if alt { "alt" } else { "" }, "", &[])
    }

    /// How the appender is driven for one record, beyond the row itself.
    #[derive(Clone, Copy, Debug)]
    struct Drive {
        /// Call `start_stream` even when the stream did not change.
        restart: bool,
        /// Start a stream with no record just before this one's.
        phantom: bool,
    }

    struct Case {
        rows: Vec<LogRecord>,
        drives: Vec<Drive>,
        generic: Vec<Vec<bool>>,
    }

    impl std::fmt::Debug for Case {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Case")
                .field("rows", &self.rows)
                .field("drives", &self.drives)
                .finish()
        }
    }

    /// Records over up to six streams in any order (streams interleave and
    /// resume), with 0..8 attributes each; "late" appears only after the
    /// first third, so a column first seen deep in the piece pads its
    /// validity.
    fn case() -> impl Strategy<Value = Case> {
        let row = (
            0u8..6,
            any::<bool>(),
            any::<i64>(),
            any::<u8>(),
            TEXT,
            TEXT,
            prop::option::of(any::<[u8; 16]>()),
            prop::option::of(any::<[u8; 8]>()),
            any::<u32>(),
            prop::collection::vec(attr(), 0..8),
            (any::<bool>(), prop::bool::weighted(0.1)),
        );
        prop::collection::vec(row, 0..40).prop_map(|rows| {
            let third = rows.len() / 3;
            let mut case = Case {
                rows: Vec::new(),
                drives: Vec::new(),
                generic: Vec::new(),
            };
            for (i, row) in rows.into_iter().enumerate() {
                let (s, alt, ts, sev, sev_text, body, trace, span, flags, mut attrs, drive) = row;
                if i < third {
                    attrs.retain(|((k, _), _)| k != "late");
                }
                case.rows.push(LogRecord {
                    stream_id: LogStreamId([s.wrapping_mul(37); 16]),
                    stream_attrs: blob(s, alt),
                    ts_ns: ts,
                    observed_ts_ns: ts.wrapping_add(1),
                    severity_num: sev,
                    severity_text: sev_text,
                    body,
                    trace_id: trace,
                    span_id: span,
                    flags,
                    attrs: attrs.iter().map(|(a, _)| a.clone()).collect(),
                });
                case.generic.push(attrs.iter().map(|(_, g)| *g).collect());
                case.drives.push(Drive {
                    restart: drive.0,
                    phantom: drive.1,
                });
            }
            case
        })
    }

    /// Drives `app` through `case`, starting a stream only when it changes
    /// (or when the case asks), and returns the first refusal.
    fn append(app: &mut ColumnarCellAppender, case: &Case) -> Result<(), CellAppendError> {
        let mut last: Option<LogStreamId> = None;
        for ((r, drive), generic) in case.rows.iter().zip(&case.drives).zip(&case.generic) {
            if drive.phantom {
                app.start_stream(LogStreamId([0xEE; 16]), &blob(99, false))?;
                last = None;
            }
            if drive.restart || last != Some(r.stream_id) {
                app.start_stream(r.stream_id, &r.stream_attrs)?;
                last = Some(r.stream_id);
            }
            app.begin_record()?;
            for ((k, v), &g) in r.attrs.iter().zip(generic) {
                let cell = if g {
                    CellValue::Attr(v)
                } else {
                    CellValue::from(v)
                };
                app.attr(k, cell)?;
            }
            app.end_record(&RecordFields {
                ts_ns: r.ts_ns,
                observed_ts_ns: r.observed_ts_ns,
                severity_num: r.severity_num,
                flags: r.flags,
                severity_text: &r.severity_text,
                body: &r.body,
                trace_id: r.trace_id,
                span_id: r.span_id,
            })?;
        }
        Ok(())
    }

    fn encode(batch: ColumnarLogBatch) -> Vec<u8> {
        let identity = ObjectIdentity {
            tenant_hash: [1; 16],
            shard: 0,
            writer_id: [2; 16],
            writer_epoch: 1,
            writer_seq: 1,
        };
        let mut w = RlogWriter::new(RlogConfig::default(), identity);
        w.push_columnar(batch).expect("push_columnar");
        w.finish().expect("the writer encodes the batch")
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn appended_cells_equal_try_from_rows(case in case()) {
            let want = ColumnarLogBatch::try_from_rows(&case.rows).expect("try_from_rows");
            let mut app = ColumnarCellAppender::new(usize::MAX);
            append(&mut app, &case).expect("append");
            let got = app.finish().expect("finish");
            prop_assert_eq!(&got, &want);
            got.validate_structure().expect("validate_structure accepts the piece");
            got.validate().expect("validate accepts the piece");
            if got.num_rows > 0 {
                prop_assert!(encode(got) == encode(want), "encoded objects differ");
            }
        }

        #[test]
        fn appended_cells_refuse_where_try_from_rows_refuses(
            case in case(),
            limit in 0usize..24,
        ) {
            let want = ColumnarLogBatch::try_from_rows_with_limit(&case.rows, limit);
            let mut app = ColumnarCellAppender::with_byte_limits(usize::MAX, limit, VAR_BYTES_MAX);
            let appended = append(&mut app, &case);
            match (want, appended) {
                (Ok(want), Ok(())) => prop_assert_eq!(app.finish().expect("finish"), want),
                (Err(want), Err(CellAppendError::Batch(got))) => {
                    prop_assert_eq!(format!("{got:?}"), format!("{want:?}"));
                    prop_assert!(matches!(app.finish(), Err(CellAppendError::Poisoned)));
                }
                (want, got) => prop_assert!(false, "try_from_rows {want:?}, appender {got:?}"),
            }
        }
    }

    fn fields() -> RecordFields<'static> {
        RecordFields::default()
    }

    #[test]
    fn the_column_cap_refuses_before_the_piece_exceeds_it() {
        let mut app = ColumnarCellAppender::new(2);
        app.start_stream(LogStreamId([1; 16]), &blob(1, false))
            .expect("start");
        app.begin_record().expect("begin");
        app.attr("a", CellValue::I64(1)).expect("column 1");
        app.attr("a", CellValue::Str("x")).expect("column 2");
        // Existing (name, type) pairs never count against the cap.
        app.attr("a", CellValue::I64(2)).expect("a residual");
        app.end_record(&fields()).expect("end");
        app.begin_record().expect("begin");
        app.attr("a", CellValue::Str("y")).expect("existing column");
        assert_eq!(app.num_columns(), 2);

        let refused = app.attr("a", CellValue::Bool(true));
        assert!(
            matches!(refused, Err(CellAppendError::ColumnCap { cap: 2 })),
            "{refused:?}"
        );
        assert_eq!(app.num_columns(), 2, "the refused column was not created");
    }

    #[test]
    fn a_refused_appender_is_poisoned() {
        let mut app = ColumnarCellAppender::new(1);
        app.start_stream(LogStreamId([1; 16]), &blob(1, false))
            .expect("start");
        app.begin_record().expect("begin");
        app.attr("a", CellValue::I64(1)).expect("column 1");
        assert!(matches!(
            app.attr("b", CellValue::I64(1)),
            Err(CellAppendError::ColumnCap { cap: 1 })
        ));
        // Every later call refuses, even one that would otherwise succeed.
        assert!(matches!(
            app.attr("a", CellValue::I64(2)),
            Err(CellAppendError::Poisoned)
        ));
        assert!(matches!(
            app.end_record(&fields()),
            Err(CellAppendError::Poisoned)
        ));
        assert!(matches!(
            app.start_stream(LogStreamId([2; 16]), &blob(2, false)),
            Err(CellAppendError::Poisoned)
        ));
        assert!(matches!(app.begin_record(), Err(CellAppendError::Poisoned)));
        assert!(matches!(app.finish(), Err(CellAppendError::Poisoned)));
    }

    #[test]
    fn calls_out_of_order_are_refused() {
        let mut app = ColumnarCellAppender::new(8);
        assert!(matches!(
            app.begin_record(),
            Err(CellAppendError::OutOfOrder(_))
        ));
        let mut app = ColumnarCellAppender::new(8);
        assert!(matches!(
            app.attr("a", CellValue::Bool(true)),
            Err(CellAppendError::OutOfOrder(_))
        ));
        let mut app = ColumnarCellAppender::new(8);
        app.start_stream(LogStreamId([1; 16]), &blob(1, false))
            .expect("start");
        app.begin_record().expect("begin");
        assert!(matches!(
            app.begin_record(),
            Err(CellAppendError::OutOfOrder(_))
        ));
        let mut app = ColumnarCellAppender::new(8);
        app.start_stream(LogStreamId([1; 16]), &blob(1, false))
            .expect("start");
        app.begin_record().expect("begin");
        assert!(matches!(app.finish(), Err(CellAppendError::OutOfOrder(_))));

        let mut app = ColumnarCellAppender::new(8);
        app.start_stream(LogStreamId([1; 16]), &blob(1, false))
            .expect("start");
        app.begin_record().expect("begin");
        let refused = app.start_stream(LogStreamId([2; 16]), &blob(2, false));
        assert!(
            matches!(
                refused,
                Err(CellAppendError::OutOfOrder(
                    "start_stream while a record is open"
                ))
            ),
            "{refused:?}"
        );
        assert!(matches!(app.begin_record(), Err(CellAppendError::Poisoned)));

        let mut app = ColumnarCellAppender::new(8);
        app.start_stream(LogStreamId([1; 16]), &blob(1, false))
            .expect("start");
        let refused = app.end_record(&fields());
        assert!(
            matches!(
                refused,
                Err(CellAppendError::OutOfOrder(
                    "end_record with no record open"
                ))
            ),
            "{refused:?}"
        );
        assert_eq!(app.num_rows(), 0);
        assert!(matches!(app.finish(), Err(CellAppendError::Poisoned)));
    }

    /// One record in stream 1 with these text fields.
    fn one_record(app: &mut ColumnarCellAppender, severity_text: &str, body: &str) {
        app.start_stream(LogStreamId([1; 16]), &blob(1, false))
            .expect("start");
        app.begin_record().expect("begin");
        app.end_record(&RecordFields {
            severity_text,
            body,
            ..fields()
        })
        .expect("a record within the text limit");
    }

    #[test]
    fn an_oversize_body_or_severity_text_is_refused() {
        for column in ["severity_text", "body"] {
            let mut app = ColumnarCellAppender::with_byte_limits(8, VAR_BYTES_MAX, 8);
            one_record(&mut app, "INFO", "abcd");
            app.begin_record().expect("begin");
            // Five more bytes take the column to nine, one past its limit of 8.
            let (severity_text, body) = match column {
                "severity_text" => ("WARN!", ""),
                _ => ("", "efghi"),
            };
            let refused = app.end_record(&RecordFields {
                severity_text,
                body,
                ..fields()
            });
            let Err(CellAppendError::Batch(LogSegError::LimitExceeded(detail))) = &refused else {
                panic!("{column}: {refused:?}");
            };
            assert!(
                detail.starts_with(&format!("column {column:?}: a 5-byte value")),
                "{detail}"
            );
            assert!(
                matches!(app.finish(), Err(CellAppendError::Poisoned)),
                "{column}: the refusal poisons the appender"
            );
        }

        // At the limit exactly, the record is stored.
        let mut app = ColumnarCellAppender::with_byte_limits(8, VAR_BYTES_MAX, 8);
        one_record(&mut app, "INFO", "abcd");
        app.begin_record().expect("begin");
        app.end_record(&RecordFields {
            severity_text: "WARN",
            body: "efgh",
            ..fields()
        })
        .expect("eight bytes in each column");
        let piece = app.finish().expect("finish");
        assert_eq!(piece.body.get(1), b"efgh");
        piece.validate().expect("validate accepts the piece");
    }

    #[test]
    fn a_batch_holding_a_nan_residual_equals_itself() {
        let nan = AttrValue::F64(f64::NAN);
        let records = [LogRecord {
            stream_id: LogStreamId([1; 16]),
            stream_attrs: blob(1, false),
            ts_ns: 0,
            observed_ts_ns: 0,
            severity_num: 0,
            severity_text: String::new(),
            body: String::new(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![("x".to_owned(), nan.clone()), ("x".to_owned(), nan)],
        }];
        let batch = ColumnarLogBatch::try_from_rows(&records).expect("batch");
        assert_eq!(
            batch.residual_attrs[0].len(),
            1,
            "the second NaN is residual"
        );
        assert_eq!(batch, batch.clone());

        // Bit patterns, not numeric equality: -0.0 is not 0.0.
        let mut other = batch.clone();
        other.residual_attrs[0][0].1 = AttrValue::F64(-0.0);
        let mut zero = batch.clone();
        zero.residual_attrs[0][0].1 = AttrValue::F64(0.0);
        assert_ne!(other, zero);
        assert_ne!(batch, zero);
    }

    /// The heap bytes `piece` would hold with every buffer at its length:
    /// a clone allocates each buffer at its length.
    fn exact_heap_bytes(piece: &ColumnarLogBatch) -> usize {
        piece.clone().heap_bytes()
    }

    /// `rows` records of ADR-2467's sparse shape (ten `Str` attributes per
    /// record drawn from `keys` distinct keys, over 100 streams), the shape
    /// of ravel-ingest's `mixed_shape_memory` test.
    fn sparse_piece(rows: usize, keys: usize) -> ColumnarLogBatch {
        const ATTRS: usize = 10;
        let mut app = ColumnarCellAppender::new(usize::MAX);
        for row in 0..rows {
            let s = (row % 100) as u8;
            app.start_stream(LogStreamId([s; 16]), &blob(s, false))
                .expect("start");
            app.begin_record().expect("begin");
            let value = format!("value-{}", row % 997);
            let mut taken = Vec::with_capacity(ATTRS);
            let mut j = 0u64;
            while taken.len() < ATTRS {
                let x = (row as u64)
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(j * 1_442_695_040_888_963_407);
                let k = ((x >> 17) as usize + j as usize * (keys / ATTRS).max(1)) % keys;
                j += 1;
                if !taken.contains(&k) {
                    taken.push(k);
                    app.attr(&format!("attr.{k:05}"), CellValue::Str(&value))
                        .expect("cell");
                }
            }
            let body = format!("log line {row}");
            app.end_record(&RecordFields {
                ts_ns: row as i64,
                observed_ts_ns: row as i64,
                severity_num: 9,
                severity_text: "INFO",
                body: &body,
                ..fields()
            })
            .expect("end");
        }
        app.finish().expect("finish")
    }

    #[test]
    fn a_finished_piece_holds_no_spare_capacity() {
        let piece = sparse_piece(1_024, 1_000);
        assert_eq!(piece.num_rows, 1_024);
        assert_eq!(piece.dyn_columns.len(), 1_000);
        assert_eq!(
            piece.heap_bytes(),
            exact_heap_bytes(&piece),
            "finish leaves no spare capacity"
        );
        // 498,970 bytes when measured, 627,622 before finish shrank the
        // piece. The band is +/- 10% of the former and excludes the latter.
        let heap = piece.heap_bytes();
        assert!(
            (449_073..=548_867).contains(&heap),
            "heap {heap} outside 449,073..=548,867"
        );

        // A piece with residuals and every value kind holds none either.
        let mut app = ColumnarCellAppender::new(usize::MAX);
        app.start_stream(LogStreamId([1; 16]), &blob(1, false))
            .expect("start");
        for i in 0..37 {
            app.begin_record().expect("begin");
            app.attr("s", CellValue::Str("abc")).expect("cell");
            app.attr("s", CellValue::Str("residual")).expect("residual");
            app.attr("i", CellValue::I64(i)).expect("cell");
            app.attr("f", CellValue::F64(0.5)).expect("cell");
            app.attr("b", CellValue::Bool(true)).expect("cell");
            app.attr("y", CellValue::Bytes(b"xy")).expect("cell");
            let list = AttrValue::List(vec![AttrValue::I64(i)]);
            app.attr("l", CellValue::Attr(&list)).expect("cell");
            app.end_record(&RecordFields {
                body: "body",
                trace_id: Some([7; 16]),
                span_id: Some([8; 8]),
                ..fields()
            })
            .expect("end");
        }
        let piece = app.finish().expect("finish");
        assert_eq!(piece.heap_bytes(), exact_heap_bytes(&piece));
    }

    #[test]
    fn an_empty_appender_finishes_to_the_empty_batch() {
        let got = ColumnarCellAppender::new(0).finish().expect("finish");
        let rows: [LogRecord; 0] = [];
        assert_eq!(got, ColumnarLogBatch::try_from_rows(&rows).expect("empty"));
    }
}
