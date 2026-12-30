//! From the rows of the `spans` table to the OTLP trace message.
//!
//! Ingest merges resource, scope and span attributes into one string map per
//! span, so a row does not say where an attribute came from. The encoder
//! places them by the fixed rule of ADR-5697's merged-attributes and round-two
//! amendments:
//!
//! - `service.name` goes on the resource, one resource per service name.
//! - `otel.scope.name` and `otel.scope.version` go on the scope, one scope per
//!   pair under each resource.
//! - The five reserved keys ([`RESERVED_ATTR_KEYS`]) become the span's kind,
//!   trace state, flags, events and links.
//! - Every other attribute goes on the span, as a string value.
//!
//! [`RESERVED_ATTR_KEYS`]: ravel_otlp::traces_normalize::RESERVED_ATTR_KEYS

use std::collections::HashMap;

use arrow::array::{
    Array, FixedSizeBinaryArray, MapArray, StringArray, TimestampNanosecondArray, UInt8Array,
};
use arrow::record_batch::RecordBatch;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status, TracesData};
use prost::Message;
use ravel_otlp::traces_normalize::{
    ATTR_EVENTS_RAW, ATTR_LINKS_RAW, ATTR_SPAN_FLAGS, ATTR_SPAN_KIND, ATTR_TRACE_STATE,
    span_kind_name,
};

const SERVICE_NAME: &str = "service.name";
const SCOPE_NAME: &str = "otel.scope.name";
const SCOPE_VERSION: &str = "otel.scope.version";

/// Rows that are not `spans` rows as ingest writes them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EncodeError {
    #[error("the batch has no {0:?} column of the spans table's type")]
    Column(&'static str),
    #[error("the {key:?} attribute of span {span_id} does not decode")]
    ReservedAttribute {
        /// Lowercase hex.
        span_id: String,
        key: &'static str,
    },
    #[error("the {0:?} timestamp is before the Unix epoch")]
    NegativeTimestamp(&'static str),
}

/// The spans of `batches` as one OTLP trace message. Resources, scopes and
/// spans keep the order in which the rows first name them.
pub fn encode_trace(batches: &[RecordBatch]) -> Result<TracesData, EncodeError> {
    let mut trace = TraceBuilder::default();
    for batch in batches {
        let rows = SpanColumns::of(batch)?;
        for row in 0..batch.num_rows() {
            trace.push(rows.span(row)?);
        }
    }
    Ok(TracesData {
        resource_spans: trace.resource_spans,
    })
}

/// One row, split into what goes on the resource, the scope and the span.
struct PlacedSpan {
    service: Option<String>,
    scope_name: String,
    scope_version: String,
    span: Span,
}

#[derive(Default)]
struct TraceBuilder {
    resource_spans: Vec<ResourceSpans>,
    /// Service name to its index in `resource_spans`.
    resources: HashMap<Option<String>, usize>,
    /// Resource index, scope name and scope version to the scope's index.
    scopes: HashMap<(usize, String, String), usize>,
}

impl TraceBuilder {
    fn push(&mut self, placed: PlacedSpan) {
        let PlacedSpan {
            service,
            scope_name,
            scope_version,
            span,
        } = placed;
        let resource_spans = &mut self.resource_spans;
        let resource = *self.resources.entry(service).or_insert_with_key(|service| {
            resource_spans.push(ResourceSpans {
                resource: Some(Resource {
                    attributes: service
                        .iter()
                        .map(|name| string_attr(SERVICE_NAME, name))
                        .collect(),
                    ..Default::default()
                }),
                ..Default::default()
            });
            resource_spans.len() - 1
        });
        let scope_spans = &mut resource_spans[resource].scope_spans;
        let scope = *self
            .scopes
            .entry((resource, scope_name, scope_version))
            .or_insert_with_key(|(_, name, version)| {
                scope_spans.push(ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: name.clone(),
                        version: version.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                });
                scope_spans.len() - 1
            });
        scope_spans[scope].spans.push(span);
    }
}

/// The columns of one `spans` batch the message is built from.
struct SpanColumns<'a> {
    trace_id: &'a FixedSizeBinaryArray,
    span_id: &'a FixedSizeBinaryArray,
    parent_span_id: &'a FixedSizeBinaryArray,
    name: &'a StringArray,
    start_ts: &'a TimestampNanosecondArray,
    end_ts: &'a TimestampNanosecondArray,
    status_code: &'a UInt8Array,
    status_message: &'a StringArray,
    attrs: &'a MapArray,
    attr_keys: &'a StringArray,
    attr_values: &'a StringArray,
}

fn column<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &'static str,
) -> Result<&'a T, EncodeError> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref())
        .ok_or(EncodeError::Column(name))
}

impl<'a> SpanColumns<'a> {
    fn of(batch: &'a RecordBatch) -> Result<Self, EncodeError> {
        let attrs: &MapArray = column(batch, "attrs")?;
        let strings = |array: &'a dyn Array| {
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or(EncodeError::Column("attrs"))
        };
        Ok(SpanColumns {
            trace_id: column(batch, "trace_id")?,
            span_id: column(batch, "span_id")?,
            parent_span_id: column(batch, "parent_span_id")?,
            name: column(batch, "name")?,
            start_ts: column(batch, "start_ts")?,
            end_ts: column(batch, "end_ts")?,
            status_code: column(batch, "status_code")?,
            status_message: column(batch, "status_message")?,
            attrs,
            attr_keys: strings(attrs.keys().as_ref())?,
            attr_values: strings(attrs.values().as_ref())?,
        })
    }

    fn span(&self, row: usize) -> Result<PlacedSpan, EncodeError> {
        let mut span = Span {
            trace_id: self.trace_id.value(row).to_vec(),
            span_id: self.span_id.value(row).to_vec(),
            name: self.name.value(row).to_string(),
            start_time_unix_nano: unix_nanos("start_ts", self.start_ts.value(row))?,
            end_time_unix_nano: unix_nanos("end_ts", self.end_ts.value(row))?,
            ..Default::default()
        };
        if self.parent_span_id.is_valid(row) {
            span.parent_span_id = self.parent_span_id.value(row).to_vec();
        }
        let mut status = Status {
            code: i32::from(self.status_code.value(row)),
            ..Default::default()
        };
        if self.status_message.is_valid(row) {
            status.message = self.status_message.value(row).to_string();
        }
        span.status = Some(status);

        let mut service = None;
        let mut scope_name = String::new();
        let mut scope_version = String::new();
        let undecodable = |key| EncodeError::ReservedAttribute {
            span_id: hex::encode(self.span_id.value(row)),
            key,
        };
        let offsets = self.attrs.value_offsets();
        for entry in offsets[row] as usize..offsets[row + 1] as usize {
            let key = self.attr_keys.value(entry);
            let value = self.attr_values.value(entry);
            match key {
                SERVICE_NAME => service = Some(value.to_string()),
                SCOPE_NAME => scope_name = value.to_string(),
                SCOPE_VERSION => scope_version = value.to_string(),
                ATTR_SPAN_KIND => {
                    span.kind = span_kind(value).ok_or_else(|| undecodable(ATTR_SPAN_KIND))?;
                }
                ATTR_TRACE_STATE => span.trace_state = value.to_string(),
                ATTR_SPAN_FLAGS => {
                    span.flags = value.parse().map_err(|_| undecodable(ATTR_SPAN_FLAGS))?;
                }
                ATTR_EVENTS_RAW => {
                    span.events = decode_blob(value).ok_or_else(|| undecodable(ATTR_EVENTS_RAW))?;
                }
                ATTR_LINKS_RAW => {
                    span.links = decode_blob(value).ok_or_else(|| undecodable(ATTR_LINKS_RAW))?;
                }
                _ => span.attributes.push(string_attr(key, value)),
            }
        }
        Ok(PlacedSpan {
            service,
            scope_name,
            scope_version,
            span,
        })
    }
}

fn unix_nanos(column: &'static str, ns: i64) -> Result<u64, EncodeError> {
    u64::try_from(ns).map_err(|_| EncodeError::NegativeTimestamp(column))
}

fn string_attr(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(AnyValueVariant::StringValue(value.to_string())),
        }),
        ..Default::default()
    }
}

/// The OTLP kind [`span_kind_name`] stored as `name`: a named kind, or the
/// decimal form of a value outside the enum.
fn span_kind(name: &str) -> Option<i32> {
    (1..=5)
        .find(|kind| span_kind_name(*kind).as_deref() == Some(name))
        .or_else(|| name.parse().ok())
}

/// The messages of a stored blob: length-delimited encodings, concatenated,
/// in hex.
fn decode_blob<T: Message + Default>(hex_blob: &str) -> Option<Vec<T>> {
    let raw = hex::decode(hex_blob).ok()?;
    let mut rest = raw.as_slice();
    let mut items = Vec::new();
    while !rest.is_empty() {
        items.push(T::decode_length_delimited(&mut rest).ok()?);
    }
    Some(items)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use arrow::array::{ArrayRef, MapBuilder, StringBuilder, new_null_array};

    /// One `spans` row with `attrs` and `start_ts`, every other column fixed.
    fn batch(attrs: &[(&str, &str)], start_ts: i64) -> RecordBatch {
        let schema = ravel_sql::spans_schema();
        let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        for (key, value) in attrs {
            map.keys().append_value(key);
            map.values().append_value(value);
        }
        map.append(true).expect("map row");
        let columns = schema
            .fields()
            .iter()
            .map(|field| -> ArrayRef {
                match field.name().as_str() {
                    "trace_id" => Arc::new(
                        FixedSizeBinaryArray::try_from_iter([[1u8; 16]].iter()).expect("trace id"),
                    ),
                    "span_id" => Arc::new(
                        FixedSizeBinaryArray::try_from_iter([[2u8; 8]].iter()).expect("span id"),
                    ),
                    "name" => Arc::new(StringArray::from(vec!["op"])),
                    "start_ts" | "end_ts" => {
                        Arc::new(TimestampNanosecondArray::from(vec![start_ts]))
                    }
                    "status_code" => Arc::new(UInt8Array::from(vec![0])),
                    "duration_ns" => Arc::new(arrow::array::Int64Array::from(vec![0])),
                    "attrs" => Arc::new(map.finish()),
                    _ => new_null_array(field.data_type(), 1),
                }
            })
            .collect();
        RecordBatch::try_new(schema, columns).expect("spans batch")
    }

    #[test]
    fn a_reserved_value_that_does_not_decode_is_a_typed_error() {
        for (key, bad) in [
            (ATTR_SPAN_KIND, "sideways"),
            (ATTR_SPAN_FLAGS, "-1"),
            (ATTR_EVENTS_RAW, "zz"),
            (ATTR_EVENTS_RAW, "0501"),
            (ATTR_LINKS_RAW, "abc"),
            (ATTR_LINKS_RAW, "02ffff"),
        ] {
            assert_eq!(
                encode_trace(&[batch(&[(key, bad)], 1)]),
                Err(EncodeError::ReservedAttribute {
                    span_id: "0202020202020202".to_string(),
                    key,
                }),
                "{key} = {bad}"
            );
        }
        assert_eq!(
            encode_trace(&[batch(&[], -1)]),
            Err(EncodeError::NegativeTimestamp("start_ts"))
        );
    }

    #[test]
    fn a_batch_without_a_spans_column_is_a_typed_error() {
        let batch = batch(&[], 1).project(&[0, 1]).expect("projection");
        assert_eq!(encode_trace(&[batch]), Err(EncodeError::Column("attrs")));
    }

    #[test]
    fn every_kind_ingest_stores_reads_back() {
        for kind in [-3, 0, 1, 2, 3, 4, 5, 6, i32::MAX] {
            let attrs: Vec<(&str, String)> = span_kind_name(kind)
                .map(|name| (ATTR_SPAN_KIND, name))
                .into_iter()
                .collect();
            let attrs: Vec<(&str, &str)> = attrs.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let trace = encode_trace(&[batch(&attrs, 1)]).expect("encodes");
            assert_eq!(
                trace.resource_spans[0].scope_spans[0].spans[0].kind, kind,
                "{kind}"
            );
        }
    }

    #[test]
    fn a_span_with_no_service_name_goes_under_a_resource_with_no_attributes() {
        let trace = encode_trace(&[
            batch(&[], 1),
            batch(&[("service.name", "")], 1),
            batch(&[], 2),
        ])
        .expect("encodes");
        let resources: Vec<(usize, usize)> = trace
            .resource_spans
            .iter()
            .map(|rs| {
                let resource = rs.resource.as_ref().expect("a resource");
                (resource.attributes.len(), rs.scope_spans[0].spans.len())
            })
            .collect();
        assert_eq!(resources, [(0, 2), (1, 1)]);
    }
}
