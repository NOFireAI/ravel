//! The `exemplars` table schema (ADR-5697 decision 5).
//!
//! | column          | arrow type                        |
//! |-----------------|-----------------------------------|
//! | ts              | Timestamp(Nanosecond, None)       |
//! | value           | Float64                           |
//! | series_id       | FixedSizeBinary(16)               |
//! | labels          | Dictionary(Int32, Map(Utf8,Utf8)) |
//! | trace_id        | FixedSizeBinary(16), nullable     |
//! | span_id         | FixedSizeBinary(8), nullable      |
//! | exemplar_labels | Dictionary(Int32, Map(Utf8,Utf8)) |
//!
//! `ts`, `value`, `series_id` and `labels` are typed as in `samples`, and
//! `trace_id` and `span_id` as in `spans`, so an equality join needs no cast.
//! `exemplar_labels` is the exemplar's own attribute list, empty when it has
//! none.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::schema::{SERIES_ID_WIDTH, labels_type};

pub const EXEMPLAR_COL_TS: usize = 0;
pub const EXEMPLAR_COL_VALUE: usize = 1;
pub const EXEMPLAR_COL_SERIES_ID: usize = 2;
pub const EXEMPLAR_COL_LABELS: usize = 3;
pub const EXEMPLAR_COL_TRACE_ID: usize = 4;
pub const EXEMPLAR_COL_SPAN_ID: usize = 5;
pub const EXEMPLAR_COL_EXEMPLAR_LABELS: usize = 6;

/// Width, in bytes, of a trace id.
pub(crate) const TRACE_ID_WIDTH: i32 = 16;
/// Width, in bytes, of a span id.
pub(crate) const SPAN_ID_WIDTH: i32 = 8;

/// The public `exemplars` schema.
pub fn exemplars_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
        Field::new("value", DataType::Float64, false),
        Field::new(
            "series_id",
            DataType::FixedSizeBinary(SERIES_ID_WIDTH),
            false,
        ),
        Field::new("labels", labels_type(), false),
        Field::new("trace_id", DataType::FixedSizeBinary(TRACE_ID_WIDTH), true),
        Field::new("span_id", DataType::FixedSizeBinary(SPAN_ID_WIDTH), true),
        Field::new("exemplar_labels", labels_type(), false),
    ]))
}
