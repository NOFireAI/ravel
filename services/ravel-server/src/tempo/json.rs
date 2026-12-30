//! The JSON form of an OTLP trace message as Tempo writes it: protobuf's JSON
//! mapping, with ids in base64, 64-bit integers as strings, enums by name, and
//! fields at their default value left out.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link, SpanKind};
use opentelemetry_proto::tonic::trace::v1::status::StatusCode;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status, TracesData};
use serde_json::{Map, Value, json};

/// `trace` as a JSON object whose resource spans are under `member`: `batches`
/// on Tempo's v1 route and `resourceSpans` inside the v2 body. An empty trace
/// is an empty object.
pub fn trace_json(trace: &TracesData, member: &str) -> Value {
    let mut out = Object::default();
    out.list(member, &trace.resource_spans, resource_spans_json);
    out.finish()
}

/// A JSON object under construction that leaves out default values.
#[derive(Default)]
struct Object(Map<String, Value>);

impl Object {
    fn set(&mut self, name: &str, value: Value) {
        self.0.insert(name.to_string(), value);
    }

    fn text(&mut self, name: &str, value: &str) {
        if !value.is_empty() {
            self.set(name, Value::from(value));
        }
    }

    fn base64(&mut self, name: &str, value: &[u8]) {
        if !value.is_empty() {
            self.set(name, Value::from(STANDARD.encode(value)));
        }
    }

    fn uint64(&mut self, name: &str, value: u64) {
        if value != 0 {
            self.set(name, Value::from(value.to_string()));
        }
    }

    fn uint32(&mut self, name: &str, value: u32) {
        if value != 0 {
            self.set(name, Value::from(value));
        }
    }

    /// An enum by its proto name, or by number when the value is outside it.
    fn enumeration(&mut self, name: &str, value: i32, proto_name: Option<&str>) {
        if value != 0 {
            self.set(name, proto_name.map_or(Value::from(value), Value::from));
        }
    }

    fn list<T>(&mut self, name: &str, items: &[T], json: fn(&T) -> Value) {
        if !items.is_empty() {
            self.set(name, items.iter().map(json).collect());
        }
    }

    fn finish(self) -> Value {
        Value::Object(self.0)
    }
}

fn resource_spans_json(rs: &ResourceSpans) -> Value {
    let mut out = Object::default();
    if let Some(resource) = &rs.resource {
        let mut fields = Object::default();
        fields.list("attributes", &resource.attributes, key_value_json);
        out.set("resource", fields.finish());
    }
    out.list("scopeSpans", &rs.scope_spans, scope_spans_json);
    out.finish()
}

fn scope_spans_json(ss: &ScopeSpans) -> Value {
    let mut out = Object::default();
    if let Some(scope) = &ss.scope {
        out.set("scope", scope_json(scope));
    }
    out.list("spans", &ss.spans, span_json);
    out.finish()
}

fn scope_json(scope: &InstrumentationScope) -> Value {
    let mut out = Object::default();
    out.text("name", &scope.name);
    out.text("version", &scope.version);
    out.finish()
}

fn span_json(span: &Span) -> Value {
    let mut out = Object::default();
    out.base64("traceId", &span.trace_id);
    out.base64("spanId", &span.span_id);
    out.text("traceState", &span.trace_state);
    out.base64("parentSpanId", &span.parent_span_id);
    out.uint32("flags", span.flags);
    out.text("name", &span.name);
    out.enumeration(
        "kind",
        span.kind,
        SpanKind::try_from(span.kind).ok().map(|k| k.as_str_name()),
    );
    out.uint64("startTimeUnixNano", span.start_time_unix_nano);
    out.uint64("endTimeUnixNano", span.end_time_unix_nano);
    out.list("attributes", &span.attributes, key_value_json);
    out.list("events", &span.events, event_json);
    out.list("links", &span.links, link_json);
    if let Some(status) = &span.status {
        out.set("status", status_json(status));
    }
    out.finish()
}

fn event_json(event: &Event) -> Value {
    let mut out = Object::default();
    out.uint64("timeUnixNano", event.time_unix_nano);
    out.text("name", &event.name);
    out.list("attributes", &event.attributes, key_value_json);
    out.uint32("droppedAttributesCount", event.dropped_attributes_count);
    out.finish()
}

fn link_json(link: &Link) -> Value {
    let mut out = Object::default();
    out.base64("traceId", &link.trace_id);
    out.base64("spanId", &link.span_id);
    out.text("traceState", &link.trace_state);
    out.list("attributes", &link.attributes, key_value_json);
    out.uint32("droppedAttributesCount", link.dropped_attributes_count);
    out.uint32("flags", link.flags);
    out.finish()
}

fn status_json(status: &Status) -> Value {
    let mut out = Object::default();
    out.text("message", &status.message);
    out.enumeration(
        "code",
        status.code,
        StatusCode::try_from(status.code)
            .ok()
            .map(|c| c.as_str_name()),
    );
    out.finish()
}

fn key_value_json(kv: &KeyValue) -> Value {
    let mut out = Object::default();
    out.text("key", &kv.key);
    if let Some(value) = &kv.value {
        out.set("value", any_value_json(value));
    }
    out.finish()
}

/// A set variant is written even at its default value, as protobuf's mapping
/// does for a `oneof`.
fn any_value_json(value: &AnyValue) -> Value {
    match &value.value {
        None => json!({}),
        Some(AnyValueVariant::StringValue(s)) => json!({ "stringValue": s }),
        Some(AnyValueVariant::BoolValue(b)) => json!({ "boolValue": b }),
        Some(AnyValueVariant::IntValue(i)) => json!({ "intValue": i.to_string() }),
        Some(AnyValueVariant::DoubleValue(d)) => json!({ "doubleValue": double_json(*d) }),
        Some(AnyValueVariant::BytesValue(b)) => json!({ "bytesValue": STANDARD.encode(b) }),
        Some(AnyValueVariant::ArrayValue(array)) => {
            let mut fields = Object::default();
            fields.list("values", &array.values, any_value_json);
            json!({ "arrayValue": fields.finish() })
        }
        Some(AnyValueVariant::KvlistValue(list)) => {
            let mut fields = Object::default();
            fields.list("values", &list.values, key_value_json);
            json!({ "kvlistValue": fields.finish() })
        }
        Some(AnyValueVariant::StringValueStrindex(i)) => json!({ "stringValueStrindex": i }),
    }
}

/// JSON has no spelling for the non-finite doubles, so protobuf names them.
fn double_json(value: f64) -> Value {
    if value.is_nan() {
        Value::from("NaN")
    } else if value == f64::INFINITY {
        Value::from("Infinity")
    } else if value == f64::NEG_INFINITY {
        Value::from("-Infinity")
    } else {
        Value::from(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};

    fn any(value: AnyValueVariant) -> AnyValue {
        AnyValue { value: Some(value) }
    }

    #[test]
    fn every_attribute_value_kind_has_its_protobuf_json_spelling() {
        for (value, expected) in [
            (
                AnyValueVariant::StringValue(String::new()),
                json!({ "stringValue": "" }),
            ),
            (
                AnyValueVariant::BoolValue(false),
                json!({ "boolValue": false }),
            ),
            (
                AnyValueVariant::IntValue(i64::MIN),
                json!({ "intValue": "-9223372036854775808" }),
            ),
            (
                AnyValueVariant::DoubleValue(1.5),
                json!({ "doubleValue": 1.5 }),
            ),
            (
                AnyValueVariant::DoubleValue(f64::NAN),
                json!({ "doubleValue": "NaN" }),
            ),
            (
                AnyValueVariant::DoubleValue(f64::INFINITY),
                json!({ "doubleValue": "Infinity" }),
            ),
            (
                AnyValueVariant::DoubleValue(f64::NEG_INFINITY),
                json!({ "doubleValue": "-Infinity" }),
            ),
            (
                AnyValueVariant::BytesValue(vec![0xff, 0x00]),
                json!({ "bytesValue": "/wA=" }),
            ),
            (
                AnyValueVariant::ArrayValue(ArrayValue {
                    values: vec![any(AnyValueVariant::IntValue(1)), AnyValue::default()],
                }),
                json!({ "arrayValue": { "values": [{ "intValue": "1" }, {}] } }),
            ),
            (
                AnyValueVariant::KvlistValue(KeyValueList {
                    values: vec![KeyValue {
                        key: "k".to_string(),
                        value: Some(any(AnyValueVariant::BoolValue(true))),
                        ..Default::default()
                    }],
                }),
                json!({ "kvlistValue": { "values": [{ "key": "k", "value": { "boolValue": true } }] } }),
            ),
        ] {
            assert_eq!(any_value_json(&any(value)), expected);
        }
    }

    #[test]
    fn an_enum_value_outside_the_enum_is_its_number() {
        let span = Span {
            kind: 9,
            status: Some(Status {
                code: 9,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            span_json(&span),
            json!({ "kind": 9, "status": { "code": 9 } })
        );
    }
}
