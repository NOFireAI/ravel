//! The result digest of a SQL statement (ADR-5060 decision 8): the Arrow side
//! of [`ravel_maintain::result_digest`], which defines the encoding, and the
//! rules that say when a repeat run may give another digest.
//!
//! The digest is taken over logical values, so a dictionary, view or
//! large-offset column digests like the plain one holding the same data.

use datafusion::arrow::array::types::{
    ArrowPrimitiveType, Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type,
    Decimal256Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, IntervalDayTime, IntervalDayTimeType, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalYearMonthType, Time32MillisecondType, Time32SecondType,
    Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    LargeBinaryArray, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, IntervalUnit, Schema, TimeUnit, i256};
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::expr::{AggregateFunction, WindowFunction};
use datafusion::logical_expr::{
    Aggregate, AggregateUDF, Distinct, Expr, ExprSchemable, LogicalPlan, Sort,
    WindowFunctionDefinition,
};
pub use ravel_maintain::receipt::ResultDigest;
use ravel_maintain::receipt::ResultInstability;
use ravel_maintain::result_digest::{
    ColumnType, DigestTimeUnit, ResultDigester, ResultEncodeError, RowEncoder,
};

use crate::executor::distinct_on_order_is_total;
use crate::output::QueryOutput;

/// Why a result has no digest.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ResultDigestError {
    /// The encoding's closed type list has no entry for a column's type.
    #[error("a result column of type {data_type} has no canonical encoding")]
    UnsupportedType { data_type: String },
    /// A column's array is not the one its data type names.
    #[error("a result column of type {data_type} is held in another type's array")]
    Mismatch { data_type: String },
    #[error(transparent)]
    Encode(#[from] ResultEncodeError),
}

/// The most rows of one result an audit receipt digests. A surface that
/// buffers its result digests it after the statement's deadline stops
/// applying, so there this is what bounds the digest's time. Flight SQL digests
/// each batch during the stream, under the ticket's deadline.
pub const RESULT_DIGEST_ROW_CAP: usize = 1_000_000;

/// Digests record batches as they pass, keeping no row
/// ([`ResultDigester`]).
#[derive(Debug)]
pub struct BatchDigester {
    inner: ResultDigester,
}

impl BatchDigester {
    /// A digest under `key` ([`ravel_maintain::receipt::TenantReceiptKeys`])
    /// of a result with `schema`.
    pub fn new(key: [u8; 32], schema: &Schema) -> Result<Self, ResultDigestError> {
        let columns = schema
            .fields()
            .iter()
            .map(|field| Ok((field.name().as_str(), column_type(field.data_type())?)))
            .collect::<Result<Vec<_>, ResultDigestError>>()?;
        Ok(BatchDigester {
            inner: ResultDigester::new(key, &columns)?,
        })
    }

    /// Adds every row of `batch`.
    pub fn update(&mut self, batch: &RecordBatch) -> Result<(), ResultDigestError> {
        let columns = batch
            .columns()
            .iter()
            .map(Cells::of)
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            self.inner
                .row(|out| columns.iter().try_for_each(|cells| cells.encode(row, out)))?;
        }
        Ok(())
    }

    pub fn finish(self) -> ResultDigest {
        ResultDigest {
            rows: self.inner.rows(),
            digest: self.inner.finish(),
        }
    }
}

/// The digest of `output`'s first `max_rows` rows, or of all of them. It
/// yields between batches, so a large result does not hold its runtime thread.
pub async fn digest_output(
    key: [u8; 32],
    output: &QueryOutput,
    max_rows: Option<usize>,
) -> Result<ResultDigest, ResultDigestError> {
    let mut digester = BatchDigester::new(key, output.schema())?;
    let mut left = max_rows.unwrap_or(usize::MAX);
    for (i, batch) in output.batches().iter().enumerate() {
        if left == 0 {
            break;
        }
        if i > 0 {
            tokio::task::yield_now().await;
        }
        let rows = batch.num_rows().min(left);
        left -= rows;
        if rows == batch.num_rows() {
            digester.update(batch)?;
        } else {
            digester.update(&batch.slice(0, rows))?;
        }
    }
    Ok(digester.finish())
}

fn time_unit(unit: &TimeUnit) -> DigestTimeUnit {
    match unit {
        TimeUnit::Second => DigestTimeUnit::Second,
        TimeUnit::Millisecond => DigestTimeUnit::Millisecond,
        TimeUnit::Microsecond => DigestTimeUnit::Microsecond,
        TimeUnit::Nanosecond => DigestTimeUnit::Nanosecond,
    }
}

/// The logical type of a column of `data_type`.
fn column_type(data_type: &DataType) -> Result<ColumnType, ResultDigestError> {
    let decimal = |bytes, precision: &u8, scale: &i8| ColumnType::Decimal {
        bytes,
        precision: *precision,
        scale: *scale,
    };
    Ok(match data_type {
        DataType::Null => ColumnType::Null,
        DataType::Boolean => ColumnType::Bool,
        DataType::Int8 => ColumnType::Int8,
        DataType::Int16 => ColumnType::Int16,
        DataType::Int32 => ColumnType::Int32,
        DataType::Int64 => ColumnType::Int64,
        DataType::UInt8 => ColumnType::UInt8,
        DataType::UInt16 => ColumnType::UInt16,
        DataType::UInt32 => ColumnType::UInt32,
        DataType::UInt64 => ColumnType::UInt64,
        DataType::Float16 => ColumnType::Float16,
        DataType::Float32 => ColumnType::Float32,
        DataType::Float64 => ColumnType::Float64,
        DataType::Decimal32(precision, scale) => decimal(4, precision, scale),
        DataType::Decimal64(precision, scale) => decimal(8, precision, scale),
        DataType::Decimal128(precision, scale) => decimal(16, precision, scale),
        DataType::Decimal256(precision, scale) => decimal(32, precision, scale),
        DataType::Date32 => ColumnType::Date32,
        DataType::Date64 => ColumnType::Date64,
        DataType::Time32(unit) => ColumnType::Time32(time_unit(unit)),
        DataType::Time64(unit) => ColumnType::Time64(time_unit(unit)),
        DataType::Timestamp(unit, zone) => ColumnType::Timestamp {
            unit: time_unit(unit),
            zone: zone.as_ref().map(|zone| zone.to_string()),
        },
        DataType::Duration(unit) => ColumnType::Duration(time_unit(unit)),
        DataType::Interval(IntervalUnit::YearMonth) => ColumnType::IntervalYearMonth,
        DataType::Interval(IntervalUnit::DayTime) => ColumnType::IntervalDayTime,
        DataType::Interval(IntervalUnit::MonthDayNano) => ColumnType::IntervalMonthDayNano,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => ColumnType::String,
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => ColumnType::Bytes,
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::ListView(element)
        | DataType::LargeListView(element)
        | DataType::FixedSizeList(element, _) => {
            ColumnType::List(Box::new(column_type(element.data_type())?))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => ColumnType::Map {
                key: Box::new(column_type(fields[0].data_type())?),
                value: Box::new(column_type(fields[1].data_type())?),
            },
            _ => return Err(unsupported(data_type)),
        },
        DataType::Struct(fields) => ColumnType::Struct(
            fields
                .iter()
                .map(|field| Ok((field.name().clone(), column_type(field.data_type())?)))
                .collect::<Result<_, ResultDigestError>>()?,
        ),
        DataType::Dictionary(_, value) => column_type(value)?,
        DataType::Union(_, _) | DataType::RunEndEncoded(_, _) => {
            return Err(unsupported(data_type));
        }
    })
}

fn unsupported(data_type: &DataType) -> ResultDigestError {
    ResultDigestError::UnsupportedType {
        data_type: data_type.to_string(),
    }
}

/// One array, downcast once, ready to encode any of its rows.
struct Cells<'a> {
    nulls: Option<&'a NullBuffer>,
    values: Values<'a>,
}

enum Values<'a> {
    Null,
    Bool(&'a BooleanArray),
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    I128(&'a [i128]),
    I256(&'a [i256]),
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    F16(&'a [<Float16Type as ArrowPrimitiveType>::Native]),
    F32(&'a [f32]),
    F64(&'a [f64]),
    DayTime(&'a [IntervalDayTime]),
    MonthDayNano(&'a [IntervalMonthDayNano]),
    Str(&'a StringArray),
    LargeStr(&'a LargeStringArray),
    StrView(&'a StringViewArray),
    Bytes(&'a BinaryArray),
    LargeBytes(&'a LargeBinaryArray),
    BytesView(&'a BinaryViewArray),
    FixedBytes(&'a FixedSizeBinaryArray),
    List {
        /// Each row's elements in `items`, as a start and a length.
        spans: Spans<'a>,
        items: Box<Cells<'a>>,
    },
    Map {
        offsets: &'a [i32],
        keys: Box<Cells<'a>>,
        values: Box<Cells<'a>>,
    },
    Struct(Vec<Cells<'a>>),
    Dictionary {
        /// Each row's index into `values`; unspecified for a NULL row.
        keys: Vec<usize>,
        values: Box<Cells<'a>>,
    },
}

enum Spans<'a> {
    Offsets(&'a [i32]),
    LargeOffsets(&'a [i64]),
    Views(&'a [i32], &'a [i32]),
    LargeViews(&'a [i64], &'a [i64]),
    Fixed(usize),
}

/// An Arrow offset or size, which Arrow requires to be non-negative.
fn index(value: impl TryInto<usize>) -> usize {
    value.try_into().unwrap_or(0)
}

impl Spans<'_> {
    fn of(&self, row: usize) -> (usize, usize) {
        let between = |start: usize, end: usize| (start, end.saturating_sub(start));
        match self {
            Spans::Offsets(offsets) => between(index(offsets[row]), index(offsets[row + 1])),
            Spans::LargeOffsets(offsets) => between(index(offsets[row]), index(offsets[row + 1])),
            Spans::Views(starts, sizes) => (index(starts[row]), index(sizes[row])),
            Spans::LargeViews(starts, sizes) => (index(starts[row]), index(sizes[row])),
            Spans::Fixed(len) => (row * len, *len),
        }
    }
}

/// `array`'s values as the primitive type `T`.
fn primitive<T: ArrowPrimitiveType>(array: &ArrayRef) -> Result<&[T::Native], ResultDigestError> {
    array
        .as_primitive_opt::<T>()
        .map(|array| array.values().as_ref())
        .ok_or_else(|| mismatch(array))
}

fn downcast<T: 'static>(array: &ArrayRef) -> Result<&T, ResultDigestError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| mismatch(array))
}

fn mismatch(array: &ArrayRef) -> ResultDigestError {
    ResultDigestError::Mismatch {
        data_type: array.data_type().to_string(),
    }
}

impl<'a> Cells<'a> {
    fn of(array: &'a ArrayRef) -> Result<Self, ResultDigestError> {
        let boxed = |array: &'a ArrayRef| Ok::<_, ResultDigestError>(Box::new(Cells::of(array)?));
        let values = match array.data_type() {
            DataType::Null => Values::Null,
            DataType::Boolean => Values::Bool(downcast(array)?),
            DataType::Int8 => Values::I8(primitive::<Int8Type>(array)?),
            DataType::Int16 => Values::I16(primitive::<Int16Type>(array)?),
            DataType::Int32 => Values::I32(primitive::<Int32Type>(array)?),
            DataType::Int64 => Values::I64(primitive::<Int64Type>(array)?),
            DataType::UInt8 => Values::U8(primitive::<UInt8Type>(array)?),
            DataType::UInt16 => Values::U16(primitive::<UInt16Type>(array)?),
            DataType::UInt32 => Values::U32(primitive::<UInt32Type>(array)?),
            DataType::UInt64 => Values::U64(primitive::<UInt64Type>(array)?),
            DataType::Float16 => Values::F16(primitive::<Float16Type>(array)?),
            DataType::Float32 => Values::F32(primitive::<Float32Type>(array)?),
            DataType::Float64 => Values::F64(primitive::<Float64Type>(array)?),
            DataType::Decimal32(_, _) => Values::I32(primitive::<Decimal32Type>(array)?),
            DataType::Decimal64(_, _) => Values::I64(primitive::<Decimal64Type>(array)?),
            DataType::Decimal128(_, _) => Values::I128(primitive::<Decimal128Type>(array)?),
            DataType::Decimal256(_, _) => Values::I256(primitive::<Decimal256Type>(array)?),
            DataType::Date32 => Values::I32(primitive::<Date32Type>(array)?),
            DataType::Date64 => Values::I64(primitive::<Date64Type>(array)?),
            DataType::Time32(TimeUnit::Second) => {
                Values::I32(primitive::<Time32SecondType>(array)?)
            }
            DataType::Time32(_) => Values::I32(primitive::<Time32MillisecondType>(array)?),
            DataType::Time64(TimeUnit::Microsecond) => {
                Values::I64(primitive::<Time64MicrosecondType>(array)?)
            }
            DataType::Time64(_) => Values::I64(primitive::<Time64NanosecondType>(array)?),
            DataType::Timestamp(unit, _) => Values::I64(match unit {
                TimeUnit::Second => primitive::<TimestampSecondType>(array)?,
                TimeUnit::Millisecond => primitive::<TimestampMillisecondType>(array)?,
                TimeUnit::Microsecond => primitive::<TimestampMicrosecondType>(array)?,
                TimeUnit::Nanosecond => primitive::<TimestampNanosecondType>(array)?,
            }),
            DataType::Duration(unit) => Values::I64(match unit {
                TimeUnit::Second => primitive::<DurationSecondType>(array)?,
                TimeUnit::Millisecond => primitive::<DurationMillisecondType>(array)?,
                TimeUnit::Microsecond => primitive::<DurationMicrosecondType>(array)?,
                TimeUnit::Nanosecond => primitive::<DurationNanosecondType>(array)?,
            }),
            DataType::Interval(IntervalUnit::YearMonth) => {
                Values::I32(primitive::<IntervalYearMonthType>(array)?)
            }
            DataType::Interval(IntervalUnit::DayTime) => {
                Values::DayTime(primitive::<IntervalDayTimeType>(array)?)
            }
            DataType::Interval(IntervalUnit::MonthDayNano) => {
                Values::MonthDayNano(primitive::<IntervalMonthDayNanoType>(array)?)
            }
            DataType::Utf8 => Values::Str(downcast(array)?),
            DataType::LargeUtf8 => Values::LargeStr(downcast(array)?),
            DataType::Utf8View => Values::StrView(downcast(array)?),
            DataType::Binary => Values::Bytes(downcast(array)?),
            DataType::LargeBinary => Values::LargeBytes(downcast(array)?),
            DataType::BinaryView => Values::BytesView(downcast(array)?),
            DataType::FixedSizeBinary(_) => Values::FixedBytes(downcast(array)?),
            DataType::List(_) => {
                let list = array.as_list_opt::<i32>().ok_or_else(|| mismatch(array))?;
                Values::List {
                    spans: Spans::Offsets(list.value_offsets()),
                    items: boxed(list.values())?,
                }
            }
            DataType::LargeList(_) => {
                let list = array.as_list_opt::<i64>().ok_or_else(|| mismatch(array))?;
                Values::List {
                    spans: Spans::LargeOffsets(list.value_offsets()),
                    items: boxed(list.values())?,
                }
            }
            DataType::ListView(_) => {
                let list = array
                    .as_list_view_opt::<i32>()
                    .ok_or_else(|| mismatch(array))?;
                Values::List {
                    spans: Spans::Views(list.value_offsets(), list.value_sizes()),
                    items: boxed(list.values())?,
                }
            }
            DataType::LargeListView(_) => {
                let list = array
                    .as_list_view_opt::<i64>()
                    .ok_or_else(|| mismatch(array))?;
                Values::List {
                    spans: Spans::LargeViews(list.value_offsets(), list.value_sizes()),
                    items: boxed(list.values())?,
                }
            }
            DataType::FixedSizeList(_, len) => {
                let list = array
                    .as_fixed_size_list_opt()
                    .ok_or_else(|| mismatch(array))?;
                Values::List {
                    spans: Spans::Fixed(index(*len)),
                    items: boxed(list.values())?,
                }
            }
            DataType::Map(_, _) => {
                let map = array.as_map_opt().ok_or_else(|| mismatch(array))?;
                Values::Map {
                    offsets: map.value_offsets(),
                    keys: boxed(map.keys())?,
                    values: boxed(map.values())?,
                }
            }
            DataType::Struct(_) => Values::Struct(
                array
                    .as_struct_opt()
                    .ok_or_else(|| mismatch(array))?
                    .columns()
                    .iter()
                    .map(Cells::of)
                    .collect::<Result<_, _>>()?,
            ),
            DataType::Dictionary(_, _) => {
                let dictionary = array
                    .as_any_dictionary_opt()
                    .ok_or_else(|| mismatch(array))?;
                if dictionary.values().is_empty() {
                    // No value to index: every row is NULL.
                    Values::Null
                } else {
                    Values::Dictionary {
                        keys: dictionary.normalized_keys(),
                        values: boxed(dictionary.values())?,
                    }
                }
            }
            DataType::Union(_, _) | DataType::RunEndEncoded(_, _) => {
                return Err(unsupported(array.data_type()));
            }
        };
        Ok(Cells {
            nulls: array.nulls(),
            values,
        })
    }

    /// Writes the cell at `row`.
    fn encode(&self, row: usize, out: &mut RowEncoder<'_>) -> Result<(), ResultDigestError> {
        if self.nulls.is_some_and(|nulls| nulls.is_null(row)) {
            out.null();
            return Ok(());
        }
        match &self.values {
            Values::Null => out.null(),
            Values::Bool(array) => out.bool(array.value(row)),
            Values::I8(values) => out.fixed(values[row].to_le_bytes()),
            Values::I16(values) => out.fixed(values[row].to_le_bytes()),
            Values::I32(values) => out.fixed(values[row].to_le_bytes()),
            Values::I64(values) => out.fixed(values[row].to_le_bytes()),
            Values::I128(values) => out.fixed(values[row].to_le_bytes()),
            Values::I256(values) => out.fixed(values[row].to_le_bytes()),
            Values::U8(values) => out.fixed(values[row].to_le_bytes()),
            Values::U16(values) => out.fixed(values[row].to_le_bytes()),
            Values::U32(values) => out.fixed(values[row].to_le_bytes()),
            Values::U64(values) => out.fixed(values[row].to_le_bytes()),
            Values::F16(values) => out.fixed(values[row].to_bits().to_le_bytes()),
            Values::F32(values) => out.f32(values[row]),
            Values::F64(values) => out.f64(values[row]),
            Values::DayTime(values) => {
                let value = values[row];
                let mut bytes = [0; 8];
                bytes[..4].copy_from_slice(&value.days.to_le_bytes());
                bytes[4..].copy_from_slice(&value.milliseconds.to_le_bytes());
                out.fixed(bytes);
            }
            Values::MonthDayNano(values) => {
                let value = values[row];
                let mut bytes = [0; 16];
                bytes[..4].copy_from_slice(&value.months.to_le_bytes());
                bytes[4..8].copy_from_slice(&value.days.to_le_bytes());
                bytes[8..].copy_from_slice(&value.nanoseconds.to_le_bytes());
                out.fixed(bytes);
            }
            Values::Str(array) => out.str(array.value(row))?,
            Values::LargeStr(array) => out.str(array.value(row))?,
            Values::StrView(array) => out.str(array.value(row))?,
            Values::Bytes(array) => out.bytes(array.value(row))?,
            Values::LargeBytes(array) => out.bytes(array.value(row))?,
            Values::BytesView(array) => out.bytes(array.value(row))?,
            Values::FixedBytes(array) => out.bytes(array.value(row))?,
            Values::List { spans, items } => {
                let (start, len) = spans.of(row);
                out.list(len)?;
                for item in start..start + len {
                    items.encode(item, out)?;
                }
            }
            Values::Map {
                offsets,
                keys,
                values,
            } => {
                let (start, len) = Spans::Offsets(offsets).of(row);
                out.map(len)?;
                for entry in start..start + len {
                    keys.encode(entry, out)?;
                    values.encode(entry, out)?;
                }
            }
            Values::Struct(fields) => {
                out.structure();
                for field in fields {
                    field.encode(row, out)?;
                }
            }
            Values::Dictionary { keys, values } => values.encode(keys[row], out)?,
        }
        Ok(())
    }
}

/// What a statement's logical plan says about the stability of its result
/// over one fixed set of objects.
///
/// Every node of the plan and of its subqueries is looked at, whether or not
/// what it computes reaches an output column: a value read only by a filter
/// still decides which rows come out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PlanStability {
    float_aggregate: bool,
    order_dependent_aggregate: bool,
    order_dependent_window: bool,
    unordered_limit: bool,
    /// The rows come out in one order every run, up to equal rows.
    ordered: bool,
}

impl PlanStability {
    pub(crate) fn of(plan: &LogicalPlan) -> Self {
        let mut found = PlanStability {
            ordered: is_ordered(plan),
            ..PlanStability::default()
        };
        // The closures return no error, so neither do the walks.
        let _ = plan.apply_with_subqueries(|node| {
            found.look_at(node);
            Ok(TreeNodeRecursion::Continue)
        });
        found
    }

    fn look_at(&mut self, node: &LogicalPlan) {
        match node {
            LogicalPlan::Limit(limit) => self.unordered_limit |= !is_ordered(&limit.input),
            LogicalPlan::Sort(sort) => {
                self.unordered_limit |= sort.fetch.is_some() && !is_ordered(node);
            }
            // The optimizer turns it into an ordered `first_value`.
            LogicalPlan::Distinct(Distinct::On(on)) => {
                self.order_dependent_aggregate |= !distinct_on_order_is_total(on);
            }
            _ => {}
        }
        // An aggregate or window node has one input. A node with another
        // number of them computes neither, and a call found there all the
        // same fails the type lookup, which counts as a float.
        let none = DFSchema::empty();
        let inputs = node.inputs();
        let schema = inputs.first().map_or(&none, |input| input.schema());
        let _ = node.apply_expressions(|expr| {
            expr.apply(|call| {
                match call {
                    Expr::AggregateFunction(aggregate) => {
                        self.float_aggregate |= returns_float(call, schema);
                        self.order_dependent_aggregate |= aggregate_reads_order(aggregate);
                    }
                    Expr::WindowFunction(window) => {
                        self.float_aggregate |= returns_float(call, schema);
                        self.order_dependent_window |= window_reads_ties(window, schema);
                    }
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            })
        });
    }

    /// The reasons a repeat run may differ, given whether a row cap outside
    /// the plan cut its result.
    pub(crate) fn reasons(self, row_cap_hit: bool) -> Vec<ResultInstability> {
        [
            (self.float_aggregate, ResultInstability::FloatAggregate),
            (
                self.order_dependent_aggregate,
                ResultInstability::OrderDependentAggregate,
            ),
            (
                self.order_dependent_window,
                ResultInstability::OrderDependentWindow,
            ),
            (
                self.unordered_limit || (row_cap_hit && !self.ordered),
                ResultInstability::UnorderedLimit,
            ),
        ]
        .into_iter()
        .filter_map(|(found, reason)| found.then_some(reason))
        .collect()
    }

    /// Whether the rows come out in one order every run, up to equal rows.
    pub(crate) fn is_ordered(self) -> bool {
        self.ordered
    }
}

/// The aggregates whose value is the same whatever order they read their rows
/// in, a float `sum` or `avg` apart, which [`returns_float`] catches. An
/// aggregate missing here is taken to depend on the order.
const ORDER_FREE_AGGREGATES: [&str; 10] = [
    "count", "sum", "min", "max", "avg", "bool_and", "bool_or", "bit_and", "bit_or", "bit_xor",
];

fn is_order_free(aggregate: &AggregateUDF) -> bool {
    ORDER_FREE_AGGREGATES.contains(&aggregate.name())
}

/// Whether `call`, over an input with `schema`, returns a float or a type
/// holding one. A type that cannot be told counts as one.
fn returns_float(call: &Expr, schema: &DFSchema) -> bool {
    call.get_type(schema)
        .map_or(true, |data_type| contains_float(&data_type))
}

/// Whether `aggregate`'s value depends on the order it reads its rows in: it
/// is not one of [`ORDER_FREE_AGGREGATES`], and its own `ORDER BY` does not
/// name every argument, so rows it ties may still differ.
fn aggregate_reads_order(aggregate: &AggregateFunction) -> bool {
    let params = &aggregate.params;
    let fixed = !params.order_by.is_empty()
        && params.args.iter().all(|arg| {
            matches!(arg, Expr::Literal(..)) || params.order_by.iter().any(|key| key.expr == *arg)
        });
    !is_order_free(&aggregate.func) && !fixed
}

/// Whether `window`'s values depend on how its order breaks ties. An
/// order-free aggregate over whole partitions reads no order. Anything else
/// needs an order that, with the partition keys, names every column of the
/// window's input, so that tied rows are equal rows.
fn window_reads_ties(window: &WindowFunction, schema: &DFSchema) -> bool {
    let params = &window.params;
    let frame = &params.window_frame;
    let whole_partitions = frame.start_bound.is_unbounded() && frame.end_bound.is_unbounded();
    if let WindowFunctionDefinition::AggregateUDF(aggregate) = &window.fun
        && is_order_free(aggregate)
        && whole_partitions
    {
        return false;
    }
    let keys = params.order_by.iter().map(|key| &key.expr);
    !names_every_column(keys.chain(&params.partition_by), schema)
}

fn contains_float(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_float(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| contains_float(field.data_type())),
        DataType::Dictionary(_, value) => contains_float(value),
        _ => false,
    }
}

/// Whether `plan` emits its rows in one order every run, up to equal rows, so
/// that cutting them after n rows keeps the same rows: a sort whose keys name
/// every column of its input, or a plan of one row. A sort by some of the
/// columns leaves ties, and is not enough.
fn is_ordered(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(sort) => sorts_by_every_column(sort) || is_ordered_one_row(&sort.input),
        LogicalPlan::Projection(projection) => is_ordered(&projection.input),
        LogicalPlan::Limit(limit) => is_ordered(&limit.input),
        _ => is_ordered_one_row(plan),
    }
}

fn is_ordered_one_row(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Aggregate(Aggregate { group_expr, .. }) => group_expr.is_empty(),
        LogicalPlan::EmptyRelation(_) => true,
        LogicalPlan::Projection(projection) => is_ordered_one_row(&projection.input),
        _ => false,
    }
}

fn sorts_by_every_column(sort: &Sort) -> bool {
    names_every_column(sort.expr.iter().map(|key| &key.expr), sort.input.schema())
}

/// Whether the plain columns among `keys` are all the columns of `schema`.
fn names_every_column<'a>(keys: impl Iterator<Item = &'a Expr>, schema: &DFSchema) -> bool {
    let mut covered = vec![false; schema.fields().len()];
    for key in keys {
        if let Expr::Column(column) = key
            && let Some(at) = schema.maybe_index_of_column(column)
            && let Some(slot) = covered.get_mut(at)
        {
            *slot = true;
        }
    }
    covered.into_iter().all(|c| c)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        Decimal128Array, DictionaryArray, Float32Array, Float64Array, Int32Array, Int64Array,
        Int64Builder, IntervalDayTimeArray, IntervalMonthDayNanoArray, LargeListArray, ListArray,
        MapBuilder, StringBuilder, StructArray, TimestampNanosecondArray, UnionArray,
    };
    use datafusion::arrow::compute::{concat_batches, take_record_batch};
    use datafusion::arrow::datatypes::{Field, UnionFields};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use proptest::prelude::*;

    use super::*;

    const KEY: [u8; 32] = [7; 32];

    fn digest(batches: &[RecordBatch]) -> ResultDigest {
        let mut digester = BatchDigester::new(KEY, batches[0].schema_ref()).expect("schema");
        for batch in batches {
            digester.update(batch).expect("batch");
        }
        digester.finish()
    }

    fn one(name: &str, array: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter([(name, array)]).expect("batch")
    }

    fn of(array: impl Array + 'static) -> [u8; 32] {
        digest(&[one("c", Arc::new(array))]).digest
    }

    type Row = (
        Option<i64>,
        Option<u64>,
        Option<String>,
        Option<Vec<Option<i32>>>,
    );

    fn batch(rows: &[Row]) -> RecordBatch {
        let list =
            ListArray::from_iter_primitive::<Int32Type, _, _>(rows.iter().map(|row| row.3.clone()));
        RecordBatch::try_from_iter_with_nullable([
            (
                "n",
                Arc::new(rows.iter().map(|row| row.0).collect::<Int64Array>()) as ArrayRef,
                true,
            ),
            (
                "f",
                Arc::new(
                    rows.iter()
                        .map(|row| row.1.map(f64::from_bits))
                        .collect::<Float64Array>(),
                ),
                true,
            ),
            (
                "s",
                Arc::new(
                    rows.iter()
                        .map(|row| row.2.clone())
                        .collect::<StringArray>(),
                ),
                true,
            ),
            ("l", Arc::new(list), true),
        ])
        .expect("batch")
    }

    fn row() -> impl Strategy<Value = Row> {
        (
            proptest::option::of(-2i64..3),
            proptest::option::of(any::<u64>()),
            proptest::option::of("[ab]{0,2}"),
            proptest::option::of(proptest::collection::vec(
                proptest::option::of(-1i32..2),
                0..3,
            )),
        )
    }

    proptest! {
        #[test]
        fn the_same_rows_in_any_order_give_the_same_digest(
            (rows, order) in proptest::collection::vec(row(), 1..24).prop_flat_map(|rows| {
                let order: Vec<u32> = (0..rows.len() as u32).collect();
                (Just(rows), Just(order).prop_shuffle())
            }),
            cuts in proptest::collection::vec(0usize..24, 0..6),
        ) {
            let whole = batch(&rows);
            let base = digest(std::slice::from_ref(&whole));
            prop_assert_eq!(base.rows, rows.len() as u64);

            let shuffled = take_record_batch(
                &whole,
                &datafusion::arrow::array::UInt32Array::from(order),
            )
            .expect("take");
            let mut cuts: Vec<usize> = cuts.into_iter().map(|cut| cut.min(rows.len())).collect();
            cuts.extend([0, rows.len()]);
            cuts.sort_unstable();
            // Zero-copy slices, whose offsets do not start at zero.
            let chunks: Vec<RecordBatch> = cuts
                .windows(2)
                .map(|cut| shuffled.slice(cut[0], cut[1] - cut[0]))
                .collect();
            prop_assert_eq!(base, digest(&chunks));

            let twice = concat_batches(whole.schema_ref(), [&whole, &whole]).expect("concat");
            prop_assert_ne!(base.digest, digest(&[twice]).digest);
        }
    }

    #[test]
    fn a_physical_layout_does_not_change_the_digest() {
        let values = [Some("a"), None, Some("bb"), Some("a")];
        let plain = of(StringArray::from(values.to_vec()));
        assert_eq!(plain, of(LargeStringArray::from(values.to_vec())));
        assert_eq!(plain, of(StringViewArray::from(values.to_vec())));
        assert_eq!(
            plain,
            of(values
                .iter()
                .copied()
                .collect::<DictionaryArray<Int32Type>>())
        );
        // A NULL held as a dictionary value rather than as a NULL key.
        let by_value = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0, 1, 2, 0]),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("bb")])),
        );
        assert_eq!(plain, of(by_value));
        let all_null = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![None, None]),
            Arc::new(StringArray::from(Vec::<Option<&str>>::new())),
        );
        assert_eq!(of(all_null), of(StringArray::from(vec![None::<&str>; 2])));

        let bytes: Vec<Option<&[u8]>> = vec![Some(b"ab"), None, Some(b"cd")];
        let plain = of(BinaryArray::from(bytes.clone()));
        assert_eq!(plain, of(LargeBinaryArray::from(bytes.clone())));
        assert_eq!(plain, of(BinaryViewArray::from(bytes.clone())));
        assert_eq!(
            plain,
            of(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes.into_iter(), 2)
                    .expect("fixed")
            )
        );

        let lists = || {
            vec![
                Some(vec![Some(1), None]),
                None,
                Some(vec![]),
                Some(vec![Some(2)]),
            ]
        };
        let plain = ListArray::from_iter_primitive::<Int32Type, _, _>(lists());
        let view = datafusion::arrow::array::ListViewArray::from(plain.clone());
        assert_eq!(of(plain.clone()), of(view));
        assert_eq!(
            of(plain),
            of(LargeListArray::from_iter_primitive::<Int32Type, _, _>(
                lists()
            ))
        );
    }

    #[test]
    fn different_values_and_types_give_different_digests() {
        let digests = [
            of(StringArray::from(vec![None::<&str>])),
            of(StringArray::from(vec![Some("")])),
            of(StringArray::from(vec![Some("0")])),
            of(Int64Array::from(vec![Some(0)])),
            of(Int64Array::from(vec![None])),
            of(Int32Array::from(vec![Some(0)])),
            of(Float64Array::from(vec![0.0])),
            of(Float64Array::from(vec![-0.0])),
            of(Float32Array::from(vec![0.0])),
            of(TimestampNanosecondArray::from(vec![0])),
            of(TimestampNanosecondArray::from(vec![0]).with_timezone("UTC")),
            of(ListArray::from_iter_primitive::<Int32Type, _, _>([Some(
                Vec::<Option<i32>>::new(),
            )])),
            of(BooleanArray::from(vec![false])),
        ];
        for (i, a) in digests.iter().enumerate() {
            for (j, b) in digests.iter().enumerate().skip(i + 1) {
                assert_ne!(a, b, "{i} and {j}");
            }
        }
    }

    /// Each remaining cell kind against the same value written by hand.
    #[test]
    fn a_cell_is_encoded_as_the_guide_says() {
        type Write = fn(&mut RowEncoder<'_>) -> Result<(), ResultEncodeError>;
        let by_hand = |ty: ColumnType, write: Write| {
            let mut digester = ResultDigester::new(KEY, &[("c", ty)]).expect("header");
            digester.row(write).expect("row");
            digester.finish()
        };
        let day_time = IntervalDayTime {
            days: 3,
            milliseconds: -4,
        };
        let month_day_nano = IntervalMonthDayNano {
            months: 1,
            days: 2,
            nanoseconds: -3,
        };
        let decimal = Decimal128Array::from(vec![-7])
            .with_precision_and_scale(10, 2)
            .expect("decimal");
        let structure = StructArray::from(vec![
            (
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Int32Array::from(vec![Some(5)])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("b", DataType::Utf8, true)),
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            ),
        ]);
        let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        map.keys().append_value("z");
        map.values().append_value(1);
        map.keys().append_value("a");
        map.values().append_null();
        map.append(true).expect("map entry");
        let map = map.finish();

        for (array, ty, write) in [
            (
                Arc::new(IntervalDayTimeArray::from(vec![day_time])) as ArrayRef,
                ColumnType::IntervalDayTime,
                (|out| {
                    out.fixed([3, 0, 0, 0, 0xFC, 0xFF, 0xFF, 0xFF]);
                    Ok(())
                }) as Write,
            ),
            (
                Arc::new(IntervalMonthDayNanoArray::from(vec![month_day_nano])),
                ColumnType::IntervalMonthDayNano,
                |out| {
                    let mut bytes = [0xFF; 16];
                    bytes[..9].copy_from_slice(&[1, 0, 0, 0, 2, 0, 0, 0, 0xFD]);
                    out.fixed(bytes);
                    Ok(())
                },
            ),
            (
                Arc::new(decimal),
                ColumnType::Decimal {
                    bytes: 16,
                    precision: 10,
                    scale: 2,
                },
                |out| {
                    out.fixed((-7i128).to_le_bytes());
                    Ok(())
                },
            ),
            (
                Arc::new(structure),
                ColumnType::Struct(vec![
                    ("a".to_string(), ColumnType::Int32),
                    ("b".to_string(), ColumnType::String),
                ]),
                |out| {
                    out.structure();
                    out.fixed(5i32.to_le_bytes());
                    out.null();
                    Ok(())
                },
            ),
            (
                Arc::new(map),
                ColumnType::Map {
                    key: Box::new(ColumnType::String),
                    value: Box::new(ColumnType::Int64),
                },
                |out| {
                    out.map(2)?;
                    out.str("z")?;
                    out.fixed(1i64.to_le_bytes());
                    out.str("a")?;
                    out.null();
                    Ok(())
                },
            ),
        ] {
            let data_type = array.data_type().clone();
            let got = digest(&[one("c", array)]).digest;
            assert_eq!(got, by_hand(ty, write), "{data_type}");
        }
    }

    /// The pre-registered band of issue #5070: at most 400 ms of CPU per
    /// million rows of a four-column result, median of five. Run in release:
    /// `cargo test --release -p ravel-sql --lib -- --ignored --nocapture
    /// a_million_rows`.
    #[test]
    #[ignore = "a wall-clock measurement"]
    fn a_million_rows_digest_inside_the_band() {
        const BATCH: i64 = 8_192;
        let batches: Vec<RecordBatch> = (0..1_000_000i64)
            .step_by(BATCH as usize)
            .map(|start| {
                let rows = start..(start + BATCH).min(1_000_000);
                RecordBatch::try_from_iter([
                    (
                        "ts",
                        Arc::new(TimestampNanosecondArray::from_iter_values(rows.clone()))
                            as ArrayRef,
                    ),
                    (
                        "value",
                        Arc::new(Float64Array::from_iter_values(
                            rows.clone().map(|n| n as f64 / 3.0),
                        )),
                    ),
                    (
                        "service",
                        Arc::new(
                            rows.clone()
                                .map(|n| (n % 7 != 0).then(|| format!("service-{}", n % 100)))
                                .collect::<StringArray>(),
                        ),
                    ),
                    (
                        "count",
                        Arc::new(rows.map(|n| Some(n * 31)).collect::<Int64Array>()),
                    ),
                ])
                .expect("batch")
            })
            .collect();
        let mut times: Vec<f64> = (0..5)
            .map(|_| {
                let started = std::time::Instant::now();
                assert_eq!(digest(&batches).rows, 1_000_000);
                started.elapsed().as_secs_f64() * 1_000.0
            })
            .collect();
        times.sort_by(f64::total_cmp);
        println!(
            "result digest per million rows: median {:.1} ms, all {times:.1?}",
            times[2]
        );
        assert!(times[2] <= 400.0, "median {} ms", times[2]);
    }

    #[test]
    fn a_type_off_the_list_has_no_digest() {
        let fields =
            UnionFields::from_iter([(0, Arc::new(Field::new("a", DataType::Int32, true)))]);
        let union = UnionArray::try_new(
            fields,
            vec![0i8].into(),
            None,
            vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef],
        )
        .expect("union");
        let batch = one("c", Arc::new(union));
        assert!(matches!(
            BatchDigester::new(KEY, batch.schema_ref()),
            Err(ResultDigestError::UnsupportedType { .. })
        ));
    }

    #[tokio::test]
    async fn a_row_cap_digests_only_the_rows_it_lets_through() {
        let rows: Vec<Row> = (0..10).map(|n| (Some(n), None, None, None)).collect();
        let parts = [batch(&rows[..4]), batch(&rows[4..8]), batch(&rows[8..])];
        let output = QueryOutput::new(parts[0].schema(), parts.to_vec());
        for cap in [0usize, 3, 4, 6, 10, 11] {
            let got = digest_output(KEY, &output, Some(cap))
                .await
                .expect("digest");
            let want = digest(&[batch(&rows[..cap.min(10)])]);
            assert_eq!(got, want, "cap {cap}");
        }
        assert_eq!(
            digest_output(KEY, &output, None).await.expect("digest"),
            digest(&[batch(&rows)])
        );
    }

    async fn stability(sql: &str) -> PlanStability {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("g", DataType::Float32, true),
        ]));
        let ctx = SessionContext::new();
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("table")),
        )
        .expect("register");
        let frame = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        PlanStability::of(frame.logical_plan())
    }

    /// Wraps `inner`, whose one interesting column is `x`, in `depth` layers
    /// that each keep that column's origin.
    fn nested(inner: String, layers: &[u8]) -> String {
        layers.iter().enumerate().fold(inner, |sql, (i, layer)| {
            let alias = format!("s{i}");
            match layer {
                0 => format!("SELECT x FROM ({sql}) {alias}"),
                1 => format!("SELECT x + 1.5 AS x FROM ({sql}) {alias} WHERE x IS NOT NULL"),
                2 => {
                    format!("SELECT CASE WHEN x > 0 THEN x ELSE 0.0 END AS x FROM ({sql}) {alias}")
                }
                3 => format!("SELECT DISTINCT x FROM ({sql}) {alias} ORDER BY x"),
                4 => format!("SELECT f AS x FROM t UNION ALL SELECT x FROM ({sql}) {alias}"),
                _ => format!("SELECT {alias}.x FROM t JOIN ({sql}) {alias} ON t.f = {alias}.x"),
            }
        })
    }

    fn block_on<T>(future: impl Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(future)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn a_float_aggregate_is_flagged_unstable(
            aggregate in prop_oneof![
                Just("SELECT sum(f) AS x FROM t"),
                Just("SELECT avg(n) AS x FROM t GROUP BY k"),
                Just("SELECT x FROM (SELECT k, avg(g) AS x FROM t GROUP BY k) q"),
                Just("SELECT sum(f) OVER (PARTITION BY k) AS x FROM t"),
                Just("SELECT f - (SELECT avg(f) FROM t) AS x FROM t"),
            ],
            layers in proptest::collection::vec(0u8..6, 0..4),
        ) {
            let sql = nested(aggregate.to_string(), &layers);
            let stability = block_on(stability(&sql));
            prop_assert!(stability.float_aggregate, "{}", sql);
            prop_assert_eq!(
                stability.reasons(false),
                vec![ResultInstability::FloatAggregate]
            );
        }

        #[test]
        fn a_plain_float_projection_is_not_flagged(
            projection in prop_oneof![
                Just("SELECT f AS x FROM t"),
                Just("SELECT g * 2 AS x FROM t WHERE n > 3"),
                Just("SELECT f AS x FROM t ORDER BY k"),
                Just("SELECT f AS x FROM (SELECT f, count(*) AS c FROM t GROUP BY f) q WHERE c > 1"),
            ],
            layers in proptest::collection::vec(0u8..6, 0..4),
        ) {
            let sql = nested(projection.to_string(), &layers);
            let stability = block_on(stability(&sql));
            prop_assert!(!stability.float_aggregate, "{}", sql);
            prop_assert_eq!(stability.reasons(false), Vec::new());
        }
    }

    #[tokio::test]
    async fn an_aggregate_of_no_float_type_is_not_flagged() {
        for sql in [
            "SELECT count(*) FROM t",
            "SELECT k, sum(n), max(k) FROM t GROUP BY k",
            "SELECT k, count(*), sum(n) FROM t GROUP BY k HAVING sum(n) > 3 ORDER BY k",
            // The float column is the group key, not the aggregate.
            "SELECT f, count(*) FROM t GROUP BY f",
            "SELECT k, sum(n) OVER (PARTITION BY k) FROM t",
        ] {
            assert_eq!(stability(sql).await.reasons(false), [], "{sql}");
        }
        assert!(
            !stability("SELECT f, row_number() OVER (ORDER BY n) FROM t")
                .await
                .float_aggregate
        );
        assert!(
            stability("SELECT array_agg(f) FROM t")
                .await
                .float_aggregate,
            "a list of floats contains a float"
        );
    }

    /// A float aggregate decides the rows wherever it is read, not only where
    /// an output column shows it as a float.
    #[tokio::test]
    async fn a_float_aggregate_off_the_output_is_flagged() {
        for sql in [
            "SELECT k FROM t GROUP BY k HAVING sum(f) > 1",
            "SELECT k, count(*) FROM t GROUP BY k HAVING sum(f) > 1",
            "SELECT CAST(sum(f) AS BIGINT) FROM t",
            "SELECT sum(f)::varchar FROM t",
            "SELECT sum(f) > 1 FROM t",
            "SELECT k FROM t GROUP BY k ORDER BY sum(f)",
            "SELECT n FROM t WHERE f > (SELECT avg(f) FROM t)",
            "SELECT n FROM t WHERE k IN (SELECT k FROM t GROUP BY k HAVING sum(f) > 1)",
            "SELECT count(*) FROM (SELECT sum(f) AS x FROM t GROUP BY k) q WHERE x > 1",
        ] {
            assert_eq!(
                stability(sql).await.reasons(false),
                [ResultInstability::FloatAggregate],
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn an_aggregate_that_reads_row_order_is_flagged_unless_its_order_fixes_it() {
        for sql in [
            "SELECT array_agg(n) FROM t",
            "SELECT string_agg(k, ',') FROM t",
            "SELECT first_value(n) FROM t",
            "SELECT last_value(n) FROM t",
            // Rows tied on `k` still differ in `n`.
            "SELECT array_agg(n ORDER BY k) FROM t",
            "SELECT k FROM t GROUP BY k HAVING first_value(n) > 1",
            "SELECT DISTINCT ON (k) k, n FROM t",
            "SELECT DISTINCT ON (k) k, n FROM t ORDER BY k",
        ] {
            assert_eq!(
                stability(sql).await.reasons(false),
                [ResultInstability::OrderDependentAggregate],
                "{sql}"
            );
        }
        for sql in [
            "SELECT array_agg(n ORDER BY n) FROM t",
            "SELECT string_agg(k, ',' ORDER BY k) FROM t",
            "SELECT DISTINCT ON (k) k, n FROM t ORDER BY k, n",
        ] {
            assert_eq!(stability(sql).await.reasons(false), [], "{sql}");
        }
    }

    #[tokio::test]
    async fn a_window_over_an_order_with_ties_is_flagged() {
        for sql in [
            "SELECT n, row_number() OVER (ORDER BY n) FROM t",
            "SELECT n, rank() OVER (ORDER BY n) FROM t",
            "SELECT n, row_number() OVER () FROM t",
            "SELECT n, lag(n) OVER (PARTITION BY k ORDER BY n) FROM t",
            "SELECT sum(n) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
            "SELECT array_agg(n) OVER (PARTITION BY k) FROM t",
            // Read by a filter only.
            "SELECT n FROM (SELECT n, row_number() OVER (ORDER BY k) AS r FROM t) q WHERE r = 1",
        ] {
            assert_eq!(
                stability(sql).await.reasons(false),
                [ResultInstability::OrderDependentWindow],
                "{sql}"
            );
        }
        for sql in [
            "SELECT count(*) OVER (PARTITION BY k) FROM t",
            // Rows tied on both columns are equal rows.
            "SELECT n, row_number() OVER (ORDER BY n, k) FROM (SELECT n, k FROM t) q",
            "SELECT n, row_number() OVER (PARTITION BY k ORDER BY n) FROM (SELECT n, k FROM t) q",
        ] {
            assert_eq!(stability(sql).await.reasons(false), [], "{sql}");
        }
    }

    /// An admitted aggregate off the list would flag every statement using it.
    #[test]
    fn every_aggregate_a_session_admits_is_order_free() {
        for name in crate::session::ADMITTED_AGGREGATES {
            // `mean` is an alias, and a plan names the function itself.
            let name = if name == "mean" { "avg" } else { name };
            assert!(ORDER_FREE_AGGREGATES.contains(&name), "{name}");
        }
    }

    #[test]
    fn the_digest_stops_at_a_million_rows() {
        assert_eq!(RESULT_DIGEST_ROW_CAP, 1_000_000);
    }

    #[tokio::test]
    async fn a_limit_is_flagged_unless_the_order_is_total() {
        let unordered = [ResultInstability::UnorderedLimit];
        for sql in [
            "SELECT n FROM t LIMIT 5",
            "SELECT k, n FROM t ORDER BY n LIMIT 5",
            "SELECT k FROM t ORDER BY n LIMIT 5",
            "SELECT count(*) FROM (SELECT n FROM t LIMIT 5) q",
            "SELECT n FROM t WHERE n IN (SELECT n FROM t LIMIT 5)",
            "SELECT k, count(*) FROM t GROUP BY k LIMIT 5",
        ] {
            assert_eq!(stability(sql).await.reasons(false), unordered, "{sql}");
        }
        for sql in [
            "SELECT n FROM t",
            "SELECT k, n FROM t ORDER BY n, k LIMIT 5",
            "SELECT k, n FROM t ORDER BY n, k LIMIT 5 OFFSET 2",
            "SELECT count(*) FROM t LIMIT 5",
        ] {
            assert_eq!(stability(sql).await.reasons(false), [], "{sql}");
        }

        let plain = stability("SELECT n FROM t").await;
        assert_eq!(plain.reasons(true), unordered, "a row cap cut it");
        let sorted = stability("SELECT n FROM t ORDER BY n").await;
        assert_eq!(sorted.reasons(true), []);
    }
}
