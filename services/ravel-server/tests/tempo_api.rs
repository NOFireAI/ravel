//! The `/tempo` routes on a server built by [`ravel_server::start`]
//! (ADR-5697): what a trace sent over OTLP reads back as, a replay of the
//! recorded Grafana and Tempo exchanges, search and tags, and the refusals.
//!
//! Expected spans come from the ingest normalizer plus the placement rule
//! restated here ([`placed`]), not from the encoder under test.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    ArrayRef, FixedSizeBinaryBuilder, Int64Array, MapBuilder, StringArray, StringBuilder,
    TimestampNanosecondArray, UInt8Array, new_null_array,
};
use arrow::record_batch::RecordBatch;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as Any;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status, TracesData};
use proptest::prelude::*;
use prost::Message;
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_ipcrypt::rules::TenantRules;
use ravel_logseg::{AttrValue, Predicate, RlogConfig, RlogReader};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_otlp::traces_normalize::RESERVED_ATTR_KEYS;
use ravel_otlp::{NormalizedSpan, SpanIngestLimits, normalize_traces};
use ravel_server::tempo::TraceByIdResponse;
use ravel_server::tempo::encode::encode_trace;
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::{Signal, TenantId};
use reqwest::header::{ACCEPT, CONTENT_TYPE};
use serde_json::Value;
use uuid::Uuid;

const TOKEN: &str = "acme-token";
const TENANT: &str = "acme";
const MTLS_TOKEN: &str = "beta-mtls-token";
const MTLS_TENANT: &str = "beta";
const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;

const PROTOBUF: &str = "application/protobuf";
const UNKNOWN: &str = "ffffffffffffffffffffffffffffffff";

const TRACE: [u8; 16] = [0x7a; 16];
const TRACE_HEX: &str = "7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a";
const ROOT: [u8; 8] = [1; 8];
const QUERY: [u8; 8] = [2; 8];
const CHARGE: [u8; 8] = [3; 8];
const AUDIT: [u8; 8] = [4; 8];

const FIXTURE: &str = include_str!("fixtures/tempo/grafana-13.4.1-tempo-3.0.0.jsonl");
const FIXTURE_TRACE: &str = include_str!("fixtures/tempo/ingested-otlp.json");
const FIXTURE_TRACE_HEX: &str = "00112233445566778899aabbccddeeff";

fn now_ns() -> i64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch");
    i64::try_from(since.as_nanos()).expect("now fits in i64")
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

async fn start(store: Arc<dyn ObjectStoreBackend>) -> ravel_server::Running {
    start_with(store, |_| {}).await
}

/// [`start`] after `change` to its configuration.
async fn start_with(
    store: Arc<dyn ObjectStoreBackend>,
    change: impl FnOnce(&mut ServerConfig),
) -> ravel_server::Running {
    let resolver = |token: &str, tenant: &str| {
        ravel_server::tenant::build_resolver(
            HashMap::from([(token.to_string(), TenantId::new(tenant))]),
            false,
        )
    };
    let mut config = ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_millis(50),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("addr"),
        shard_count: 1,
        tenant_resolver: resolver(TOKEN, TENANT),
        mtls_listener: Some(ravel_server::MtlsListenerConfig {
            addr: "127.0.0.1:0".parse().expect("addr"),
            resolver: resolver(MTLS_TOKEN, MTLS_TENANT),
        }),
        fold_tenants: Vec::new(),
        fold: FoldTaskConfig {
            enabled: false,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        scrub_period: Duration::from_secs(7 * 86_400),
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: false,
        cache_max_bytes: 256 * 1024 * 1024,
        catalog_cache_max_bytes: 256 * 1024 * 1024,
        process_memory_budget_bytes: u64::MAX,
        process_memory_budget_is_fallback: false,
        cache_dir: None,
        catalog_resolve_concurrency: None,
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    };
    change(&mut config);
    ravel_server::start(
        config,
        store.clone(),
        store,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

struct Answer {
    status: u16,
    /// Empty when the response carries no `Content-Type`.
    content_type: String,
    /// The `x-ravel-tempo-metrics` header.
    told: Option<String>,
    body: Vec<u8>,
}

impl Answer {
    fn text(&self) -> &str {
        std::str::from_utf8(&self.body).expect("a text body")
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|err| panic!("{err}: {}", self.text()))
    }

    /// What Ravel says beside the body of a search or tag answer.
    fn told(&self) -> Value {
        let told = self.told.as_deref().expect("x-ravel-tempo-metrics");
        serde_json::from_str(told).unwrap_or_else(|err| panic!("{err}: {told}"))
    }
}

async fn get_as(url: String, token: Option<&str>, accept: Option<&str>) -> Answer {
    let mut request = reqwest::Client::new().get(url);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    if let Some(accept) = accept {
        request = request.header(ACCEPT, accept);
    }
    let response = request.send().await.expect("request sent");
    Answer {
        status: response.status().as_u16(),
        content_type: response
            .headers()
            .get(CONTENT_TYPE)
            .map(|v| v.to_str().expect("ascii").to_string())
            .unwrap_or_default(),
        told: response
            .headers()
            .get("x-ravel-tempo-metrics")
            .map(|v| v.to_str().expect("ascii").to_string()),
        body: response.bytes().await.expect("body").to_vec(),
    }
}

async fn get(base: &str, path: &str, accept: Option<&str>) -> Answer {
    get_as(format!("{base}{path}"), Some(TOKEN), accept).await
}

// ---------------------------------------------------------------------------
// OTLP builders
// ---------------------------------------------------------------------------

fn any_value(value: Any) -> AnyValue {
    AnyValue { value: Some(value) }
}

fn text(value: &str) -> Any {
    Any::StringValue(value.to_string())
}

fn kv(key: &str, value: Any) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(any_value(value)),
        ..Default::default()
    }
}

fn array(values: &[&str]) -> Any {
    Any::ArrayValue(ArrayValue {
        values: values.iter().map(|v| any_value(text(v))).collect(),
    })
}

fn resource(attributes: Vec<KeyValue>, scope_spans: Vec<ScopeSpans>) -> ResourceSpans {
    ResourceSpans {
        resource: Some(Resource {
            attributes,
            ..Default::default()
        }),
        scope_spans,
        ..Default::default()
    }
}

fn scoped(name: &str, version: &str, spans: Vec<Span>) -> ScopeSpans {
    ScopeSpans {
        scope: Some(InstrumentationScope {
            name: name.to_string(),
            version: version.to_string(),
            ..Default::default()
        }),
        spans,
        ..Default::default()
    }
}

/// [`TRACE`]: four spans in two services, holding every field a stored row
/// keeps and an instance of several documented losses.
fn traced_request(start_ns: i64) -> ExportTraceServiceRequest {
    let start = u64::try_from(start_ns).expect("after the epoch");
    let base = |span_id: [u8; 8], parent: &[u8], name: &str, offset: u64| Span {
        trace_id: TRACE.to_vec(),
        span_id: span_id.to_vec(),
        parent_span_id: parent.to_vec(),
        name: name.to_string(),
        start_time_unix_nano: start + offset,
        end_time_unix_nano: start + offset + 1_000,
        ..Default::default()
    };
    let root = Span {
        kind: 2,
        trace_state: "vendor=1".to_string(),
        flags: 0x101,
        attributes: vec![
            kv("http.status_code", Any::IntValue(200)),
            kv("cache.hit", Any::BoolValue(true)),
            kv("shared.key", text("from the span")),
            kv("argv", array(&["a", "b"])),
        ],
        dropped_attributes_count: 3,
        events: vec![
            Event {
                time_unix_nano: start + 10,
                name: "retry".to_string(),
                attributes: vec![
                    kv("hosts", array(&["h1", "h2"])),
                    kv("attempt", Any::IntValue(2)),
                ],
                dropped_attributes_count: 1,
            },
            Event {
                time_unix_nano: start + 20,
                name: "done".to_string(),
                ..Default::default()
            },
        ],
        ..base(ROOT, &[], "POST /checkout", 0)
    };
    let query = Span {
        kind: 3,
        links: vec![Link {
            trace_id: vec![0x55; 16],
            span_id: vec![0x66; 8],
            trace_state: "linked=1".to_string(),
            attributes: vec![kv(
                "why",
                Any::KvlistValue(KeyValueList {
                    values: vec![kv("reason", text("batch"))],
                }),
            )],
            dropped_attributes_count: 0,
            flags: 1,
        }],
        status: Some(Status {
            code: 1,
            ..Default::default()
        }),
        ..base(QUERY, &ROOT, "SELECT orders", 100)
    };
    let charge = Span {
        kind: 2,
        status: Some(Status {
            code: 2,
            message: "boom".to_string(),
        }),
        attributes: vec![kv("amount", Any::DoubleValue(1.5))],
        ..base(CHARGE, &QUERY, "charge", 200)
    };
    let audit = base(AUDIT, &CHARGE, "audit", 300);
    ExportTraceServiceRequest {
        resource_spans: vec![
            resource(
                vec![
                    kv("service.name", text("checkout")),
                    kv("deployment.environment", text("prod")),
                    kv("shared.key", text("from the resource")),
                ],
                vec![
                    scoped("http", "1.2.0", vec![root]),
                    scoped("db", "", vec![query]),
                ],
            ),
            resource(
                vec![kv("service.name", text("payments"))],
                vec![
                    scoped("http", "1.2.0", vec![charge]),
                    ScopeSpans {
                        spans: vec![audit],
                        ..Default::default()
                    },
                ],
            ),
        ],
    }
}

/// A server whose tenant holds [`traced_request`], sent over OTLP HTTP, and
/// the spans its trace routes must return.
async fn started_with_trace() -> (ravel_server::Running, String, Vec<FlatSpan>) {
    let running = start(Arc::new(MemoryStore::new())).await;
    let base = format!("http://{}", running.http_addr);
    let now = now_ns();
    let request = traced_request(now - 60 * NS_PER_SEC);
    let response = reqwest::Client::new()
        .post(format!("{base}/v1/traces"))
        .bearer_auth(TOKEN)
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "strict")
        .body(request.encode_to_vec())
        .send()
        .await
        .expect("export sent");
    assert_eq!(response.status().as_u16(), 200);
    let expected = placed(&normalized(request, now));
    assert_eq!(expected.len(), 4);
    (running, base, expected)
}

// ---------------------------------------------------------------------------
// The placement rule, stated a second time
// ---------------------------------------------------------------------------

/// One span with what its resource and scope say about it.
#[derive(Debug, Clone, PartialEq)]
struct FlatSpan {
    span_id: Vec<u8>,
    trace_id: Vec<u8>,
    parent_span_id: Vec<u8>,
    service: Option<String>,
    scope: (String, String),
    name: String,
    start: u64,
    end: u64,
    status: (i32, String),
    kind: i32,
    trace_state: String,
    flags: u32,
    attrs: BTreeMap<String, String>,
    events: Vec<Event>,
    links: Vec<Link>,
}

fn normalized(request: ExportTraceServiceRequest, ingest_ts_ns: i64) -> Vec<NormalizedSpan> {
    normalize_traces(
        request,
        &SpanIngestLimits::default(),
        &TenantRules::none(),
        ingest_ts_ns,
    )
    .spans
}

fn blob<T: Message + Default>(hex_blob: Option<String>) -> Vec<T> {
    let raw: Vec<u8> = hex_blob
        .unwrap_or_default()
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let mut rest = raw.as_slice();
    let mut items = Vec::new();
    while !rest.is_empty() {
        items.push(T::decode_length_delimited(&mut rest).expect("a blob message"));
    }
    items
}

/// Where the placement rule puts each field of the stored spans, by span id.
fn placed(spans: &[NormalizedSpan]) -> Vec<FlatSpan> {
    let mut out: Vec<FlatSpan> = spans
        .iter()
        .map(|span| {
            let mut attrs: BTreeMap<String, String> = span.attrs.iter().cloned().collect();
            let kind = match attrs.remove("_kind").as_deref() {
                None => 0,
                Some("internal") => 1,
                Some("server") => 2,
                Some("client") => 3,
                Some("producer") => 4,
                Some("consumer") => 5,
                Some(other) => other.parse().expect("a decimal kind"),
            };
            FlatSpan {
                span_id: span.span_id.to_vec(),
                trace_id: span.trace_id.to_vec(),
                parent_span_id: span.parent_span_id.map(Vec::from).unwrap_or_default(),
                service: attrs.remove("service.name"),
                scope: (
                    attrs.remove("otel.scope.name").unwrap_or_default(),
                    attrs.remove("otel.scope.version").unwrap_or_default(),
                ),
                name: span.name.clone(),
                start: span.start_ts_ns as u64,
                end: span.end_ts_ns as u64,
                status: (
                    i32::from(span.status_code.to_u8()),
                    span.status_message.clone().unwrap_or_default(),
                ),
                kind,
                trace_state: attrs.remove("_trace_state").unwrap_or_default(),
                flags: attrs
                    .remove("_flags")
                    .map_or(0, |f| f.parse().expect("decimal flags")),
                events: blob(attrs.remove("_events_raw")),
                links: blob(attrs.remove("_links_raw")),
                attrs,
            }
        })
        .collect();
    out.sort_by(|a, b| a.span_id.cmp(&b.span_id));
    out
}

/// The spans of a returned trace by span id, after checking its shape: one
/// resource per service name holding nothing else, one scope per name and
/// version under it, and only string span attributes, none of them a key that
/// belongs elsewhere.
fn flattened(trace: &TracesData) -> Vec<FlatSpan> {
    let mut services = Vec::new();
    let mut out = Vec::new();
    for rs in &trace.resource_spans {
        let mut resource = string_map(&rs.resource.as_ref().expect("a resource").attributes);
        let service = resource.remove("service.name");
        assert!(resource.is_empty(), "on the resource: {resource:?}");
        assert!(
            !services.contains(&service),
            "two resources for {service:?}"
        );
        services.push(service.clone());
        let mut scopes = Vec::new();
        for ss in &rs.scope_spans {
            let scope = ss.scope.as_ref().expect("a scope");
            assert!(scope.attributes.is_empty());
            let scope = (scope.name.clone(), scope.version.clone());
            assert!(!scopes.contains(&scope), "two scopes for {scope:?}");
            scopes.push(scope.clone());
            for span in &ss.spans {
                let attrs = string_map(&span.attributes);
                for key in RESERVED_ATTR_KEYS.into_iter().chain([
                    "service.name",
                    "otel.scope.name",
                    "otel.scope.version",
                ]) {
                    assert!(!attrs.contains_key(key), "{key} is a span attribute");
                }
                assert_eq!(
                    (
                        span.dropped_attributes_count,
                        span.dropped_events_count,
                        span.dropped_links_count
                    ),
                    (0, 0, 0)
                );
                let status = span.status.clone().expect("a status");
                out.push(FlatSpan {
                    span_id: span.span_id.clone(),
                    trace_id: span.trace_id.clone(),
                    parent_span_id: span.parent_span_id.clone(),
                    service: service.clone(),
                    scope: scope.clone(),
                    name: span.name.clone(),
                    start: span.start_time_unix_nano,
                    end: span.end_time_unix_nano,
                    status: (status.code, status.message),
                    kind: span.kind,
                    trace_state: span.trace_state.clone(),
                    flags: span.flags,
                    attrs,
                    events: span.events.clone(),
                    links: span.links.clone(),
                });
            }
        }
    }
    out.sort_by(|a, b| a.span_id.cmp(&b.span_id));
    out
}

fn string_map(attributes: &[KeyValue]) -> BTreeMap<String, String> {
    let map: BTreeMap<String, String> = attributes
        .iter()
        .map(
            |kv| match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                Some(Any::StringValue(s)) => (kv.key.clone(), s.clone()),
                other => panic!("{} is not a string: {other:?}", kv.key),
            },
        )
        .collect();
    assert_eq!(map.len(), attributes.len(), "a repeated key");
    map
}

// ---------------------------------------------------------------------------
// Tempo's JSON trace, read back into the message
// ---------------------------------------------------------------------------

fn items<T>(value: &Value, read: fn(&Value) -> T) -> Vec<T> {
    match value {
        Value::Null => Vec::new(),
        value => value
            .as_array()
            .expect("an array")
            .iter()
            .map(read)
            .collect(),
    }
}

fn json_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        value => value.as_str().expect("a string").to_string(),
    }
}

fn json_base64(value: &Value) -> Vec<u8> {
    STANDARD.decode(json_text(value)).expect("base64")
}

/// A 64-bit integer, which protobuf's JSON mapping writes as a string.
fn json_u64(value: &Value) -> u64 {
    match value {
        Value::Null => 0,
        value => value.as_str().expect("a string").parse().expect("a u64"),
    }
}

fn json_u32(value: &Value) -> u32 {
    match value {
        Value::Null => 0,
        value => u32::try_from(value.as_u64().expect("a number")).expect("a u32"),
    }
}

fn json_any(value: &Value) -> AnyValue {
    let (name, inner) = value
        .as_object()
        .and_then(|o| o.iter().next())
        .expect("a set value");
    any_value(match name.as_str() {
        "stringValue" => Any::StringValue(json_text(inner)),
        "intValue" => Any::IntValue(json_text(inner).parse().expect("an i64")),
        "arrayValue" => Any::ArrayValue(ArrayValue {
            values: items(&inner["values"], json_any),
        }),
        "kvlistValue" => Any::KvlistValue(KeyValueList {
            values: items(&inner["values"], json_kv),
        }),
        other => panic!("unexpected {other}"),
    })
}

fn json_kv(value: &Value) -> KeyValue {
    KeyValue {
        key: json_text(&value["key"]),
        value: Some(json_any(&value["value"])),
        ..Default::default()
    }
}

fn json_span(value: &Value) -> Span {
    Span {
        trace_id: json_base64(&value["traceId"]),
        span_id: json_base64(&value["spanId"]),
        parent_span_id: json_base64(&value["parentSpanId"]),
        trace_state: json_text(&value["traceState"]),
        flags: json_u32(&value["flags"]),
        name: json_text(&value["name"]),
        kind: match json_text(&value["kind"]).as_str() {
            "" => 0,
            "SPAN_KIND_SERVER" => 2,
            "SPAN_KIND_CLIENT" => 3,
            other => panic!("unexpected kind {other}"),
        },
        start_time_unix_nano: json_u64(&value["startTimeUnixNano"]),
        end_time_unix_nano: json_u64(&value["endTimeUnixNano"]),
        attributes: items(&value["attributes"], json_kv),
        events: items(&value["events"], |event| Event {
            time_unix_nano: json_u64(&event["timeUnixNano"]),
            name: json_text(&event["name"]),
            attributes: items(&event["attributes"], json_kv),
            dropped_attributes_count: json_u32(&event["droppedAttributesCount"]),
        }),
        links: items(&value["links"], |link| Link {
            trace_id: json_base64(&link["traceId"]),
            span_id: json_base64(&link["spanId"]),
            trace_state: json_text(&link["traceState"]),
            attributes: items(&link["attributes"], json_kv),
            dropped_attributes_count: json_u32(&link["droppedAttributesCount"]),
            flags: json_u32(&link["flags"]),
        }),
        status: Some(Status {
            code: match json_text(&value["status"]["code"]).as_str() {
                "" => 0,
                "STATUS_CODE_OK" => 1,
                "STATUS_CODE_ERROR" => 2,
                other => panic!("unexpected status {other}"),
            },
            message: json_text(&value["status"]["message"]),
        }),
        ..Default::default()
    }
}

/// The resource spans under `trace[member]`.
fn json_trace(trace: &Value, member: &str) -> TracesData {
    TracesData {
        resource_spans: items(&trace[member], |rs| ResourceSpans {
            resource: Some(Resource {
                attributes: items(&rs["resource"]["attributes"], json_kv),
                ..Default::default()
            }),
            scope_spans: items(&rs["scopeSpans"], |ss| ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: json_text(&ss["scope"]["name"]),
                    version: json_text(&ss["scope"]["version"]),
                    ..Default::default()
                }),
                spans: items(&ss["spans"], json_span),
                ..Default::default()
            }),
            ..Default::default()
        }),
    }
}

// ---------------------------------------------------------------------------
// A stored trace
// ---------------------------------------------------------------------------

/// FLIP: leave `parent_span_id` unset in `SpanColumns::span`, or key every
/// resource alike in `TraceBuilder::push`, and the span sets differ; answer
/// 404 for an empty trace in `trace_v2` and the unknown id fails.
#[tokio::test]
async fn tempo_trace_by_id_returns_stored_spans() {
    let (running, base, expected) = started_with_trace().await;

    let answer = get(
        &base,
        &format!("/tempo/api/v2/traces/{TRACE_HEX}"),
        Some(PROTOBUF),
    )
    .await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.content_type, PROTOBUF);
    let response = TraceByIdResponse::decode(answer.body.as_slice()).expect("a v2 body");
    assert!(response.metrics.is_some());
    let spans = flattened(&response.trace.expect("a trace"));
    assert_eq!(spans.len(), 4, "{spans:?}");
    assert_eq!(spans, expected);

    // The stated losses and moves, as literals.
    let attrs = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    let [root, query, charge, audit] = spans.as_slice() else {
        panic!("four spans: {spans:?}");
    };
    assert_eq!(
        root.attrs,
        attrs(&[
            // A resource attribute other than service.name is on the span.
            ("deployment.environment", "prod"),
            // An integer and a boolean are strings; the array is gone.
            ("http.status_code", "200"),
            ("cache.hit", "true"),
            // The resource's value shadowed the span's own.
            ("shared.key", "from the resource"),
        ])
    );
    assert_eq!(root.service.as_deref(), Some("checkout"));
    assert_eq!(root.scope, ("http".to_string(), "1.2.0".to_string()));
    assert_eq!((root.kind, root.flags), (2, 0x101));
    assert_eq!(root.trace_state, "vendor=1");
    assert_eq!(root.parent_span_id, Vec::<u8>::new());
    assert_eq!(root.events.len(), 2);
    assert_eq!(
        root.events[0].attributes[0],
        kv("hosts", array(&["h1", "h2"])),
        "an event keeps an array attribute"
    );
    assert_eq!(query.scope, ("db".to_string(), String::new()));
    assert_eq!((query.kind, query.status.0), (3, 1));
    assert_eq!(query.parent_span_id, ROOT);
    assert_eq!(query.links.len(), 1);
    assert_eq!(query.links[0].trace_id, [0x55; 16]);
    assert_eq!(charge.service.as_deref(), Some("payments"));
    assert_eq!(charge.status, (2, "boom".to_string()));
    assert_eq!(charge.attrs, attrs(&[("amount", "1.5")]));
    assert_eq!(audit.scope, (String::new(), String::new()));
    assert_eq!(audit.kind, 0);

    // An id the same tenant does not hold is the recorded empty message.
    let path = format!("/api/v2/traces/{UNKNOWN}");
    let answer = get(&base, &format!("/tempo{path}"), Some(PROTOBUF)).await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.body, recorded_body(&recorded(&path, PROTOBUF)));

    running.shutdown().await.expect("graceful shutdown");
}

#[tokio::test]
async fn the_v1_route_and_the_v2_json_body_carry_the_same_spans() {
    let (running, base, expected) = started_with_trace().await;

    let v1 = get(&base, &format!("/tempo/api/traces/{TRACE_HEX}"), None).await;
    assert_eq!(v1.status, 200);
    assert_eq!(v1.content_type, "application/json");
    let v1 = v1.json();
    let members: Vec<&String> = v1.as_object().expect("an object").keys().collect();
    assert_eq!(members, ["batches"], "{v1}");
    assert_eq!(
        v1["batches"][0]["scopeSpans"][0]["spans"][0]["traceId"], "enp6enp6enp6enp6enp6eg==",
        "{v1}"
    );
    assert_eq!(
        v1["batches"][0]["scopeSpans"][0]["spans"][0]["spanId"], "AQEBAQEBAQE=",
        "{v1}"
    );
    assert_eq!(flattened(&json_trace(&v1, "batches")), expected);

    let v1 = get(
        &base,
        &format!("/tempo/api/traces/{TRACE_HEX}"),
        Some(PROTOBUF),
    )
    .await;
    assert_eq!((v1.status, v1.content_type.as_str()), (200, PROTOBUF));
    let bare = TracesData::decode(v1.body.as_slice()).expect("a bare trace");
    assert_eq!(flattened(&bare), expected);

    let v2 = get(
        &base,
        &format!("/tempo/api/v2/traces/{TRACE_HEX}"),
        Some("application/json"),
    )
    .await;
    assert_eq!(v2.status, 200);
    let v2 = v2.json();
    assert_eq!(v2["metrics"], serde_json::json!({}), "{v2}");
    assert_eq!(
        flattened(&json_trace(&v2["trace"], "resourceSpans")),
        expected
    );

    running.shutdown().await.expect("graceful shutdown");
}

// ---------------------------------------------------------------------------
// The recorded exchanges
// ---------------------------------------------------------------------------

/// The recorded line for `path` and `accept`.
fn recorded(path: &str, accept: &str) -> Value {
    FIXTURE
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("a fixture line"))
        .find(|line| {
            line["path"]
                .as_str()
                .and_then(|p| p.split('?').next())
                .is_some_and(|p| p == path)
                && line["request_headers"]["Accept"] == accept
        })
        .unwrap_or_else(|| panic!("no recording of {path} with {accept}"))
}

fn recorded_body(line: &Value) -> Vec<u8> {
    match line.get("response_body") {
        Some(body) => body.as_str().expect("text").as_bytes().to_vec(),
        None => json_base64(&line["response_body_base64"]),
    }
}

/// FLIP: answer 404 for an empty trace in `trace_v2` and the v2 half fails.
#[tokio::test]
async fn an_unknown_id_is_the_recorded_empty_answer() {
    let running = start(Arc::new(MemoryStore::new())).await;
    let base = format!("http://{}", running.http_addr);

    let v2 = format!("/api/v2/traces/{UNKNOWN}");
    for (accept, literal) in [
        (PROTOBUF, b"\x0a\x00\x12\x00".as_slice()),
        ("*/*", br#"{"trace":{},"metrics":{}}"#),
    ] {
        let answer = get(&base, &format!("/tempo{v2}"), Some(accept)).await;
        assert_eq!(answer.status, 200, "{accept}");
        assert_eq!(answer.body, literal, "{accept}");
        assert_eq!(answer.body, recorded_body(&recorded(&v2, accept)));
    }
    for accept in [PROTOBUF, "*/*"] {
        let answer = get(&base, &format!("/tempo/api/traces/{UNKNOWN}"), Some(accept)).await;
        assert_eq!(answer.status, 404, "{accept}");
        assert_eq!(answer.body, b"", "{accept}");
        assert_eq!(answer.content_type, "", "{accept}");
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// The fixture's trace as an OTLP request. Its ids are hex, as OTLP's JSON
/// encoding has them.
fn fixture_request() -> ExportTraceServiceRequest {
    let sent: Value = serde_json::from_str(FIXTURE_TRACE).expect("the ingested trace");
    ExportTraceServiceRequest {
        resource_spans: items(&sent["resourceSpans"], |rs| {
            resource(
                items(&rs["resource"]["attributes"], json_kv),
                items(&rs["scopeSpans"], |ss| {
                    scoped(
                        ss["scope"]["name"].as_str().expect("a scope name"),
                        "",
                        items(&ss["spans"], |span| Span {
                            trace_id: json_hex(&span["traceId"]),
                            span_id: json_hex(&span["spanId"]),
                            parent_span_id: json_hex(&span["parentSpanId"]),
                            name: json_text(&span["name"]),
                            kind: i32::try_from(json_u32(&span["kind"])).expect("a kind"),
                            start_time_unix_nano: json_u64(&span["startTimeUnixNano"]),
                            end_time_unix_nano: json_u64(&span["endTimeUnixNano"]),
                            attributes: items(&span["attributes"], json_kv),
                            status: Some(Status {
                                code: i32::try_from(json_u32(&span["status"]["code"]))
                                    .expect("a status"),
                                message: json_text(&span["status"]["message"]),
                            }),
                            ..Default::default()
                        }),
                    )
                }),
            )
        }),
    }
}

fn json_hex(value: &Value) -> Vec<u8> {
    json_text(value)
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

/// A store holding the fixture's trace for [`TENANT`], committed in the hour
/// it was recorded in. Published rather than exported: the recording's
/// timestamps fall out of the ingest lag bound as the clock moves on.
async fn fixture_store() -> Arc<dyn ObjectStoreBackend> {
    let (spans, ingest_ts) = fixture_spans();
    published_store(&spans, ingest_ts).await
}

/// The fixture's two spans as ingest stores them, and when.
fn fixture_spans() -> (Vec<NormalizedSpan>, i64) {
    let request = fixture_request();
    let ingest_ts =
        request.resource_spans[0].scope_spans[0].spans[0].end_time_unix_nano as i64 + NS_PER_SEC;
    let spans = normalized(request, ingest_ts);
    assert_eq!(spans.len(), 2);
    (spans, ingest_ts)
}

/// A store holding `spans` for [`TENANT`] in one object, committed at
/// `ingest_ts` without passing through ingest.
async fn published_store(spans: &[NormalizedSpan], ingest_ts: i64) -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_object(store.as_ref(), 1, spans, ingest_ts).await;
    store
}

/// Commit `spans` for [`TENANT`] as the data object `writer_seq`.
async fn publish_object(
    store: &dyn ObjectStoreBackend,
    writer_seq: u64,
    spans: &[NormalizedSpan],
    ingest_ts: i64,
) {
    let tenant = TenantId::new(TENANT);
    let writer_id = Uuid::from_u128(1);
    let mut writer = ravel_rspan::RspanWriter::new(
        ravel_rspan::RspanConfig::default(),
        ravel_rspan::ObjectIdentity {
            tenant_hash: tenant.hash().0,
            shard: 0,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq,
        },
    );
    for span in spans {
        writer.push(ravel_rspan::SpanRecord {
            trace_id: span.trace_id,
            span_id: span.span_id,
            parent_span_id: span.parent_span_id,
            name: span.name.clone(),
            start_ts_ns: span.start_ts_ns,
            end_ts_ns: span.end_ts_ns,
            status_code: span.status_code,
            status_message: span.status_message.clone(),
            attrs: span.attrs.clone(),
        });
    }
    let bytes = writer.finish().expect("finish rspan object");
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant.hash(),
        signal: Signal::Spans,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: spans.len() as u64,
        series_count: spans.len() as u64,
        min_event_ts_ns: spans.iter().map(|s| s.start_ts_ns).min().expect("spans"),
        max_event_ts_ns: spans.iter().map(|s| s.end_ts_ns).max().expect("spans"),
        min_ingest_ts_ns: ingest_ts,
        max_ingest_ts_ns: ingest_ts,
        segment_format_version: u32::from(ravel_ingest::SPAN_SEGMENT_FORMAT_VERSION),
        created_unix_ns: ingest_ts,
        ingest_hour_bucket: u32::try_from(ingest_ts / NS_PER_HOUR).expect("hour fits"),
    })
    .expect("valid commit record");
    store
        .put(
            &keys::reconstruct_data_key(&rec).expect("data key"),
            bytes::Bytes::from(bytes),
            PutOptions::default(),
        )
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish commit");
}

#[tokio::test]
async fn the_recorded_requests_get_the_recorded_answers() {
    let running = start(fixture_store().await).await;
    let base = format!("http://{}", running.http_addr);

    let mut echoes = 0;
    let mut buildinfos = 0;
    let mut stored = 0;
    let mut unknown = 0;
    for line in FIXTURE.lines() {
        let line: Value = serde_json::from_str(line).expect("a fixture line");
        let path = line["path"].as_str().expect("a path");
        let traces = path.starts_with("/api/traces/") || path.starts_with("/api/v2/traces/");
        if path != "/api/echo" && path != "/api/status/buildinfo" && !traces {
            continue;
        }
        let accept = line["request_headers"]["Accept"].as_str();
        let answer = get(&base, &format!("/tempo{path}"), accept).await;
        let label = format!("{path} with {accept:?}");
        assert_eq!(u64::from(answer.status), line["status"], "{label}");
        assert_eq!(
            answer.content_type, line["response_content_type"],
            "{label}"
        );

        let body = recorded_body(&line);
        if path == "/api/echo" {
            echoes += 1;
            assert_eq!(answer.body, body, "{label}");
        } else if path == "/api/status/buildinfo" {
            buildinfos += 1;
            let info = answer.json();
            let theirs: Value = serde_json::from_slice(&body).expect("recorded JSON");
            let names = |v: &Value| -> Vec<String> {
                v.as_object().expect("an object").keys().cloned().collect()
            };
            assert_eq!(names(&info), names(&theirs), "{label}");
            assert_eq!(info["version"], env!("CARGO_PKG_VERSION"));
            for empty in ["revision", "branch", "buildUser", "buildDate", "goVersion"] {
                assert_eq!(info[empty], "", "{empty}");
            }
        } else if path.contains(UNKNOWN) {
            unknown += 1;
            assert_eq!(answer.body, body, "{label}");
        } else {
            stored += 1;
            let v2 = path.starts_with("/api/v2/");
            if accept == Some(PROTOBUF) {
                let decode = |body: &[u8]| {
                    if v2 {
                        let message = TraceByIdResponse::decode(body).expect("a v2 body");
                        message.trace.expect("a trace")
                    } else {
                        TracesData::decode(body).expect("a bare trace")
                    }
                };
                let trace = decode(&answer.body);
                assert_eq!(flattened(&trace).len(), 2, "{label}");
                assert_eq!(trace, decode(&body), "{label}");
            } else {
                let mut theirs: Value = serde_json::from_slice(&body).expect("recorded JSON");
                if v2 {
                    // Tempo reports the bytes it inspected; Ravel's is empty.
                    theirs["metrics"] = serde_json::json!({});
                }
                assert_eq!(answer.json(), theirs, "{label}");
            }
        }
    }
    assert_eq!(
        (echoes, buildinfos, stored, unknown),
        (1, 1, 4, 3),
        "every recorded probe and trace request was replayed"
    );

    // Tempo's search results spell this id without its leading zeros.
    let short = FIXTURE_TRACE_HEX.trim_start_matches('0');
    assert_eq!(short.len(), 30);
    let answer = get(&base, &format!("/tempo/api/traces/{short}"), None).await;
    assert_eq!(answer.status, 200);
    assert_eq!(
        answer.body,
        get(
            &base,
            &format!("/tempo/api/traces/{FIXTURE_TRACE_HEX}"),
            None
        )
        .await
        .body
    );

    // `start` and `end` choose the objects listed, in seconds.
    let outside = format!("/tempo/api/traces/{FIXTURE_TRACE_HEX}?start=1&end=2");
    assert_eq!(get(&base, &outside, None).await.status, 404);

    running.shutdown().await.expect("graceful shutdown");
}

// ---------------------------------------------------------------------------
// Refusals and listeners
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_bad_id_and_an_unlisted_parameter_are_400() {
    let running = start(Arc::new(MemoryStore::new())).await;
    let base = format!("http://{}", running.http_addr);

    for route in ["/tempo/api/traces", "/tempo/api/v2/traces"] {
        for bad in [
            "xyz",
            "7a7g",
            "0x7a",
            &format!("{TRACE_HEX}0"),
            "%20",
            "%ff",
        ] {
            let answer = get(&base, &format!("{route}/{bad}"), Some(PROTOBUF)).await;
            assert_eq!(answer.status, 400, "{route}/{bad}");
            let body = answer.json();
            assert_eq!(body["errorType"], "bad_data", "{body}");
            assert!(
                body["error"]
                    .as_str()
                    .is_some_and(|e| e.contains("1 to 32 hexadecimal")),
                "{body}"
            );
        }
        for (query, named) in [
            ("span_pruning=true", "span_pruning"),
            ("start=1&end=2&q=%7B%7D", "\"q\""),
            ("timeout=1", "timeout"),
            ("min_commit_token=x", "min_commit_token"),
            ("st%61rts=1", "starts"),
            ("start=soon", "start"),
            ("start=3&end=2", "start"),
        ] {
            let answer = get(&base, &format!("{route}/{TRACE_HEX}?{query}"), None).await;
            assert_eq!(answer.status, 400, "{route} {query}");
            let body = answer.json();
            assert!(
                body["error"].as_str().is_some_and(|e| e.contains(named)),
                "{query}: {body}"
            );
        }
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// FLIP: drop the `LLM_MEDIA_TYPE` branch of `trace_format` and the answer is
/// a 200; call `trace_format` before `authenticate_principal` in `lookup` and
/// the request without a credential is a 400; match the media type by
/// substring and `application/vnd.grafana.llm.v2+json` is refused.
#[tokio::test]
async fn accept_vnd_grafana_llm_is_refused_and_named() {
    let (running, base, _) = started_with_trace().await;

    for route in ["/tempo/api/traces", "/tempo/api/v2/traces"] {
        let path = format!("{route}/{TRACE_HEX}");
        for accept in [
            "application/vnd.grafana.llm",
            "application/vnd.grafana.llm, application/json",
            "application/protobuf, */*;q=0.1, application/vnd.grafana.llm;q=0.5",
        ] {
            let answer = get(&base, &path, Some(accept)).await;
            assert_eq!(answer.status, 400, "{route} {accept}");
            assert_eq!(answer.content_type, "application/json", "{route} {accept}");
            let body = answer.json();
            assert_eq!(body["status"], "error", "{body}");
            assert_eq!(body["errorType"], "bad_data", "{body}");
            assert!(
                body["error"]
                    .as_str()
                    .is_some_and(|e| e.contains("\"application/vnd.grafana.llm\"")),
                "{body}"
            );

            let answer = get_as(format!("{base}{path}"), None, Some(accept)).await;
            assert_eq!(answer.status, 401, "{route} {accept} with no credential");
        }

        // Another media type with the same beginning is not refused.
        let accept = "application/vnd.grafana.llm.v2+json";
        let answer = get(&base, &path, Some(accept)).await;
        assert_eq!(answer.status, 200, "{route} {accept}");
        assert_eq!(answer.content_type, "application/json", "{route} {accept}");
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// FLIP: ignore the weight in `trace_format` and `application/protobuf;q=0`
/// gives protobuf.
#[tokio::test]
async fn a_media_range_with_a_zero_weight_is_not_acceptable() {
    let (running, base, _) = started_with_trace().await;
    for route in ["/tempo/api/traces", "/tempo/api/v2/traces"] {
        for (accept, content_type) in [
            ("application/protobuf;q=0", "application/json"),
            ("application/json;q=0, application/protobuf", PROTOBUF),
        ] {
            let answer = get(&base, &format!("{route}/{TRACE_HEX}"), Some(accept)).await;
            assert_eq!(answer.status, 200, "{route} {accept}");
            assert_eq!(answer.content_type, content_type, "{route} {accept}");
        }
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// The span is published straight to the store, because ingest writes no such
/// value.
#[tokio::test]
async fn an_undecodable_reserved_attribute_is_a_500_that_names_the_span_and_the_key() {
    let (mut spans, ingest_ts) = fixture_spans();
    let bad = &mut spans[1];
    let kind = bad
        .attrs
        .iter_mut()
        .find(|(key, _)| key == "_kind")
        .expect("a stored kind");
    kind.1 = "sideways".to_string();
    let span_id: String = bad.span_id.iter().map(|b| format!("{b:02x}")).collect();
    let running = start(published_store(&spans, ingest_ts).await).await;
    let base = format!("http://{}", running.http_addr);

    for route in ["/tempo/api/traces", "/tempo/api/v2/traces"] {
        for accept in [None, Some(PROTOBUF)] {
            let answer = get(&base, &format!("{route}/{FIXTURE_TRACE_HEX}"), accept).await;
            assert_eq!(answer.status, 500, "{route} {accept:?}");
            assert_eq!(
                answer.json(),
                serde_json::json!({
                    "status": "error",
                    "errorType": "internal",
                    "error": format!("the \"_kind\" attribute of span {span_id} does not decode"),
                }),
                "{route} {accept:?}"
            );
        }
    }

    // The row itself is readable.
    let answer = get(&base, &format!("/api/traces/{FIXTURE_TRACE_HEX}"), None).await;
    assert_eq!(answer.status, 200);
    let rows = answer.json()["data"]["rows"].as_array().map(Vec::len);
    assert_eq!(rows, Some(2), "{}", answer.text());
    assert!(answer.text().contains("sideways"), "{}", answer.text());

    running.shutdown().await.expect("graceful shutdown");
}

/// The losses docs/guides/traces.md lists that [`traced_request`] does not
/// hold.
#[test]
fn a_trace_read_back_has_the_other_listed_losses() {
    let limits = SpanIngestLimits::default();
    let long = "x".repeat(limits.max_attribute_value_len + 1);
    let span = |id: u8, attributes: Vec<KeyValue>| Span {
        trace_id: TRACE.to_vec(),
        span_id: vec![id; 8],
        start_time_unix_nano: PROPERTY_INGEST_NS as u64,
        end_time_unix_nano: PROPERTY_INGEST_NS as u64,
        attributes,
        ..Default::default()
    };
    // Ten names that fit on their own and pass the blob limit together.
    let name = "n".repeat(limits.max_raw_blob_len / 9);
    let first = Span {
        events: vec![
            Event {
                name: name.clone(),
                ..Default::default()
            };
            10
        ],
        links: vec![
            Link {
                trace_state: name,
                ..Default::default()
            };
            10
        ],
        ..span(
            1,
            vec![
                kv("_kind", text("client")),
                kv("_events_raw", text("00")),
                kv("long.value", text(&long)),
                kv(&"k".repeat(limits.max_attribute_key_len + 1), text("v")),
                kv("kept", text("v")),
            ],
        )
    };
    let under = |host: &str, spans: Vec<Span>| {
        let mut rs = resource(
            vec![kv("service.name", text("checkout")), kv("host", text(host))],
            vec![scoped("http", "1", spans)],
        );
        rs.schema_url = "https://example.com/resource".to_string();
        rs.scope_spans[0].schema_url = "https://example.com/scope".to_string();
        if let Some(resource) = &mut rs.resource {
            resource.dropped_attributes_count = 2;
        }
        if let Some(scope) = &mut rs.scope_spans[0].scope {
            scope.dropped_attributes_count = 3;
        }
        rs
    };
    let request = ExportTraceServiceRequest {
        resource_spans: vec![
            under("h1", vec![first]),
            under("h2", vec![span(2, Vec::new())]),
        ],
    };

    let spans = normalized(request, PROPERTY_INGEST_NS);
    let trace = encode_trace(&[spans_batch(&spans)]).expect("encodes");
    let [rs] = trace.resource_spans.as_slice() else {
        panic!("one resource: {trace:?}");
    };
    let [ss] = rs.scope_spans.as_slice() else {
        panic!("one scope: {rs:?}");
    };
    assert_eq!((rs.schema_url.as_str(), ss.schema_url.as_str()), ("", ""));
    let resource = rs.resource.as_ref().expect("a resource");
    assert_eq!(resource.dropped_attributes_count, 0);
    let scope = ss.scope.as_ref().expect("a scope");
    assert_eq!(scope.dropped_attributes_count, 0);

    let [first, second] = ss.spans.as_slice() else {
        panic!("two spans: {ss:?}");
    };
    assert_eq!(first.kind, 0, "a sender's own _kind is not the span's kind");
    assert!(first.events.is_empty(), "{:?}", first.events);
    assert!(first.links.is_empty(), "{:?}", first.links);
    let pairs = |span: &Span| string_map(&span.attributes).into_iter().collect::<Vec<_>>();
    let pair = |k: &str, v: &str| (k.to_string(), v.to_string());
    assert_eq!(pairs(first), [pair("host", "h1"), pair("kept", "v")]);
    assert_eq!(pairs(second), [pair("host", "h2")]);
}

#[tokio::test]
async fn every_route_refuses_a_missing_credential_as_the_trace_route_does() {
    let running = start(Arc::new(MemoryStore::new())).await;
    let mtls = running.mtls_addr.expect("an mTLS listener");

    // The public token is not an mTLS identity, so it is refused there.
    for (base, token) in [
        (format!("http://{}", running.http_addr), None),
        (format!("http://{mtls}"), None),
        (format!("http://{mtls}"), Some(TOKEN)),
    ] {
        let reference = get_as(format!("{base}/api/traces/{TRACE_HEX}"), token, None).await;
        assert_eq!(reference.status, 401);
        for path in [
            "/tempo/api/echo".to_string(),
            "/tempo/api/status/buildinfo".to_string(),
            format!("/tempo/api/traces/{TRACE_HEX}"),
            format!("/tempo/api/v2/traces/{TRACE_HEX}"),
            // A bad parameter is not looked at before the credential.
            "/tempo/api/search?q=nope&other=1".to_string(),
            "/tempo/api/v2/search/tags?other=1".to_string(),
            "/tempo/api/v2/search/tag/name/values?other=1".to_string(),
        ] {
            let answer = get_as(format!("{base}{path}"), token, None).await;
            assert_eq!(answer.status, reference.status, "{base}{path}");
            assert_eq!(answer.content_type, reference.content_type, "{path}");
            assert_eq!(answer.body, reference.body, "{base}{path}");
        }
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// Each listener answers for the tenant of its own credential, and the
/// `X-Scope-OrgID` header changes nothing.
#[tokio::test]
async fn the_routes_are_on_the_mtls_router_and_ignore_the_org_header() {
    let (running, base, expected) = started_with_trace().await;
    let mtls = format!("http://{}", running.mtls_addr.expect("an mTLS listener"));

    let echo = get_as(format!("{mtls}/tempo/api/echo"), Some(MTLS_TOKEN), None).await;
    assert_eq!((echo.status, echo.text()), (200, "echo\n"));
    let info = get_as(
        format!("{mtls}/tempo/api/status/buildinfo"),
        Some(MTLS_TOKEN),
        None,
    )
    .await;
    assert_eq!(info.status, 200);

    let path = format!("/tempo/api/traces/{TRACE_HEX}");
    for (listener, token, org, status) in [
        (&mtls, MTLS_TOKEN, TENANT, 404),
        (&base, TOKEN, MTLS_TENANT, 200),
    ] {
        let response = reqwest::Client::new()
            .get(format!("{listener}{path}"))
            .bearer_auth(token)
            .header("X-Scope-OrgID", org)
            .header(ACCEPT, PROTOBUF)
            .send()
            .await
            .expect("request sent");
        assert_eq!(response.status().as_u16(), status, "{listener}");
        if status == 200 {
            let body = response.bytes().await.expect("body");
            let trace = TracesData::decode(body).expect("a bare trace");
            assert_eq!(flattened(&trace), expected);
        }
    }
    for (listener, token, org, found) in [
        (&mtls, MTLS_TOKEN, TENANT, false),
        (&base, TOKEN, MTLS_TENANT, true),
    ] {
        let ask = async |path: &str| {
            let response = reqwest::Client::new()
                .get(format!("{listener}/tempo/api{path}"))
                .bearer_auth(token)
                .header("X-Scope-OrgID", org)
                .send()
                .await
                .expect("request sent");
            assert_eq!(response.status().as_u16(), 200, "{listener}{path}");
            response.json::<Value>().await.expect("a JSON body")
        };
        assert_eq!(
            ask("/search").await["traces"].as_array().map(Vec::len),
            Some(usize::from(found)),
            "{listener}"
        );
        let services = ask("/v2/search/tag/resource.service.name/values").await;
        assert_eq!(
            services["tagValues"].as_array().map(|v| !v.is_empty()),
            Some(found),
            "{listener}"
        );
        assert_eq!(
            ask("/v2/search/tags").await["scopes"][1]["tags"],
            serde_json::json!(["service.name"])
        );
    }
    let empty = get_as(
        format!("{mtls}/tempo/api/v2/traces/{TRACE_HEX}"),
        Some(MTLS_TOKEN),
        None,
    )
    .await;
    assert_eq!(
        (empty.status, empty.text()),
        (200, r#"{"trace":{},"metrics":{}}"#)
    );

    running.shutdown().await.expect("graceful shutdown");
}

// ---------------------------------------------------------------------------
// Search and tags
// ---------------------------------------------------------------------------

/// [`LEADING_ZERO`]'s id begins with a zero byte, which Tempo would strip.
const LEADING_ZERO: [u8; 16] = [
    0x00, 0x0a, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
];
const LEADING_ZERO_HEX: &str = "000a112233445566778899aabbccddee";
const REFUND: [u8; 16] = [0x5b; 16];
const NIGHTLY: [u8; 16] = [0x6c; 16];
const POLL: [u8; 16] = [0x7d; 16];
const NS_PER_MS: i64 = 1_000_000;

/// What Grafana's search builder sends with nothing set, with every field set
/// and with two values in one field.
const BUILDER_EMPTY: &str = "{}";
const BUILDER_EVERY_FIELD: &str = "{resource.service.name=\"checkout\" && name=\"POST /checkout\" \
    && status=unset && duration>100ms && duration<2s && span.http.method=\"POST\"}";
const BUILDER_TWO_VALUES: &str =
    "{(resource.service.name=\"checkout\" || resource.service.name=\"payments\")}";

struct Sent {
    trace: [u8; 16],
    span: u8,
    parent: Option<u8>,
    service: &'static str,
    name: &'static str,
    /// Milliseconds after [`searched_at`].
    start_ms: i64,
    ms: i64,
    status: i32,
    attributes: Vec<KeyValue>,
}

/// `spans` as ingest stores them, `base_ns` being their zero.
fn stored(spans: Vec<Sent>, base_ns: i64) -> Vec<NormalizedSpan> {
    let nanos = |ms: i64| u64::try_from(base_ns + ms * NS_PER_MS).expect("after the epoch");
    let request = ExportTraceServiceRequest {
        resource_spans: spans
            .into_iter()
            .map(|s| {
                resource(
                    vec![kv("service.name", text(s.service))],
                    vec![scoped(
                        "t1",
                        "",
                        vec![Span {
                            trace_id: s.trace.to_vec(),
                            span_id: vec![s.span; 8],
                            parent_span_id: s.parent.map(|p| vec![p; 8]).unwrap_or_default(),
                            name: s.name.to_string(),
                            start_time_unix_nano: nanos(s.start_ms),
                            end_time_unix_nano: nanos(s.start_ms + s.ms),
                            attributes: s.attributes,
                            status: Some(Status {
                                code: s.status,
                                message: String::new(),
                            }),
                            ..Default::default()
                        }],
                    )],
                )
            })
            .collect(),
    };
    normalized(request, now_ns())
}

/// Four traces across two services, oldest first: [`LEADING_ZERO`] with an
/// error span, [`REFUND`], [`NIGHTLY`] whose root started two hours before the
/// others, and [`POLL`] with the five newest spans.
fn searched_spans() -> Vec<Sent> {
    let sent = |trace, span, parent, service, name, start_ms, ms, status, attributes| Sent {
        trace,
        span,
        parent,
        service,
        name,
        start_ms,
        ms,
        status,
        attributes,
    };
    let post = || vec![kv("http.method", text("POST"))];
    let mut spans = vec![
        sent(
            LEADING_ZERO,
            1,
            None,
            "checkout",
            "POST /checkout",
            0,
            800,
            0,
            post(),
        ),
        sent(
            LEADING_ZERO,
            2,
            Some(1),
            "payments",
            "charge",
            100,
            500,
            2,
            vec![kv("customer.tier", text("gold"))],
        ),
        sent(REFUND, 1, None, "payments", "refund", 60_000, 50, 1, vec![]),
        sent(
            NIGHTLY,
            1,
            None,
            "checkout",
            "nightly",
            -7_200_000,
            7_400_000,
            0,
            vec![],
        ),
        sent(
            NIGHTLY,
            2,
            Some(1),
            "checkout",
            "POST /checkout",
            120_000,
            300,
            0,
            post(),
        ),
        sent(
            NIGHTLY,
            3,
            Some(1),
            "payments",
            "charge",
            120_200,
            400,
            0,
            vec![],
        ),
    ];
    spans.extend((0..5u8).map(|i| {
        let parent = (i > 0).then_some(1);
        let start = 300_000 + i64::from(i) * 1_000;
        sent(POLL, i + 1, parent, "worker", "poll", start, 10, 0, vec![])
    }));
    spans
}

/// The zero of the searched spans, a whole second half an hour back.
fn searched_at() -> i64 {
    (now_ns() / NS_PER_SEC - 1_800) * NS_PER_SEC
}

/// The id of trace number `i`, ascending with `i`.
fn numbered(i: u16) -> [u8; 16] {
    let mut id = [0; 16];
    id[14..].copy_from_slice(&(i + 1).to_be_bytes());
    id
}

/// The searched spans in three data objects, LEADING_ZERO's two spans in
/// different ones.
async fn searched_objects(base_ns: i64) -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let mut spans = stored(searched_spans(), base_ns);
    let last = spans.split_off(6);
    let middle = spans.split_off(1);
    for (seq, object) in (1..).zip([spans, middle, last]) {
        publish_object(store.as_ref(), seq, &object, now_ns()).await;
    }
    store
}

async fn search_server() -> (ravel_server::Running, String, i64) {
    let base_ns = searched_at();
    let store = published_store(&stored(searched_spans(), base_ns), now_ns()).await;
    let running = start(store).await;
    let base = format!("http://{}", running.http_addr);
    (running, base, base_ns)
}

/// `params` as a query string, percent-encoded as Grafana's client does.
fn query_string(params: &[(&str, &str)]) -> String {
    params
        .iter()
        .map(|(name, value)| {
            let encoded: String = value
                .bytes()
                .map(|b| match b {
                    b if b.is_ascii_alphanumeric() => char::from(b).to_string(),
                    b => format!("%{b:02X}"),
                })
                .collect();
            format!("{name}={encoded}")
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// `/tempo/api/search` over ten minutes either side of the searched spans'
/// zero.
fn search_path(base_ns: i64, params: &[(&str, &str)]) -> String {
    let zero = base_ns / NS_PER_SEC;
    let (start, end) = ((zero - 600).to_string(), (zero + 600).to_string());
    let mut params = params.to_vec();
    params.extend([("start", start.as_str()), ("end", end.as_str())]);
    format!("/tempo/api/search?{}", query_string(&params))
}

/// The 200 answer of a search.
async fn searched(base: &str, base_ns: i64, params: &[(&str, &str)]) -> Answer {
    let path = search_path(base_ns, params);
    let answer = get(base, &path, Some("application/json")).await;
    assert_eq!(answer.status, 200, "{path}: {}", answer.text());
    assert_eq!(answer.content_type, "application/json", "{path}");
    answer
}

/// The body of the 200 answer of a search.
async fn search(base: &str, base_ns: i64, params: &[(&str, &str)]) -> Value {
    searched(base, base_ns, params).await.json()
}

/// The ids of an answer's traces, in order.
fn trace_ids(answer: &Value) -> Vec<String> {
    items(&answer["traces"], |t| json_text(&t["traceID"]))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `(phase, requests)` of each read, in order. Each must report `wireBytes`,
/// whatever its value.
fn phases(told: &Value) -> Vec<(String, u64)> {
    items(&told["phases"], |phase| {
        assert!(phase["wireBytes"].as_u64().is_some(), "{phase}");
        (
            json_text(&phase["phase"]),
            phase["requests"].as_u64().expect("a request count"),
        )
    })
}

/// Tempo's `metrics` of a body, for the bytes the phases of `told` moved: a
/// 64-bit integer is a string, as in the recorded answers, and 0 is left out.
fn body_metrics(told: &Value) -> Value {
    let bytes: u64 = items(&told["phases"], |p| {
        p["wireBytes"].as_u64().expect("a byte count")
    })
    .iter()
    .sum();
    match bytes {
        0 => serde_json::json!({}),
        bytes => serde_json::json!({"inspectedBytes": bytes.to_string()}),
    }
}

/// FLIP, each shown failing here:
/// - `Reads::run` in read.rs giving the `roots` phase a window from 0 returns
///   NIGHTLY's root and a two hour duration;
/// - `one_of` in traceql.rs joining the values with `AND` empties the
///   two-service query;
/// - `trace_json` in search.rs trimming zeros from `hex(&id)` spells
///   LEADING_ZERO's id with 29 digits;
/// - `newest_statement` in search.rs ordering by `COUNT(*)` gives
///   LEADING_ZERO for NIGHTLY with `limit=2`.
#[tokio::test]
async fn tempo_search_returns_matching_traces_with_root_fields() {
    let (running, base, base_ns) = search_server().await;
    assert_searched_answers(&base, base_ns).await;
    running.shutdown().await.expect("graceful shutdown");
}

/// FLIP, shown failing: `Reads::run` in read.rs reading the `match` phase with
/// no row window lists NIGHTLY's root, which started before it.
#[tokio::test]
async fn search_gives_the_same_answers_over_three_data_objects() {
    let base_ns = searched_at();
    let running = start(searched_objects(base_ns).await).await;
    let base = format!("http://{}", running.http_addr);
    assert_searched_answers(&base, base_ns).await;
    running.shutdown().await.expect("graceful shutdown");
}

/// What a search over [`searched_spans`] answers.
async fn assert_searched_answers(base: &str, base_ns: i64) {
    let nanos = |ms: i64| (base_ns + ms * NS_PER_MS).to_string();
    // A span as the answer lists it; `named` are its attributes.
    let span = |id: u8, name: &str, start_ms: i64, ms: i64, named: &[(&str, &str)]| {
        let mut span = serde_json::json!({
            "spanID": hex(&[id; 8]),
            "name": name,
            "startTimeUnixNano": nanos(start_ms),
            "durationNanos": (ms * NS_PER_MS).to_string(),
        });
        if !named.is_empty() {
            span["attributes"] = named
                .iter()
                .map(|(k, v)| serde_json::json!({"key": k, "value": {"stringValue": v}}))
                .collect();
        }
        span
    };
    // A trace as the answer lists it; `root` is its service and name.
    let trace = |id: &[u8; 16],
                 root: Option<(&str, &str)>,
                 start_ms: i64,
                 ms: i64,
                 matched: u64,
                 spans: Vec<Value>| {
        let set = serde_json::json!({"spans": spans, "matched": matched});
        let mut trace = serde_json::json!({
            "traceID": hex(id),
            "startTimeUnixNano": nanos(start_ms),
            "durationMs": ms,
            "spanSet": set,
            "spanSets": [set],
        });
        if let Some((service, name)) = root {
            trace["rootServiceName"] = service.into();
            trace["rootTraceName"] = name.into();
        }
        trace
    };
    let checkout = Some(("checkout", "POST /checkout"));
    let poll = |listed: u8| {
        let spans = (0..listed)
            .map(|i| span(i + 1, "poll", 300_000 + i64::from(i) * 1_000, 10, &[]))
            .collect();
        trace(&POLL, Some(("worker", "poll")), 300_000, 4_010, 5, spans)
    };

    // The builder with nothing set. NIGHTLY's root is outside the window, so
    // it has no root fields and covers its two later spans.
    let all = searched(base, base_ns, &[("q", BUILDER_EMPTY), ("limit", "20")]).await;
    let (all, told) = (all.json(), all.told());
    let nightly = |spans: Vec<Value>, matched| trace(&NIGHTLY, None, 120_000, 600, matched, spans);
    assert_eq!(
        all["traces"],
        serde_json::json!([
            poll(3),
            nightly(
                vec![
                    span(2, "POST /checkout", 120_000, 300, &[]),
                    span(3, "charge", 120_200, 400, &[]),
                ],
                2
            ),
            trace(
                &REFUND,
                Some(("payments", "refund")),
                60_000,
                50,
                1,
                vec![span(1, "refund", 60_000, 50, &[])]
            ),
            trace(
                &LEADING_ZERO,
                checkout,
                0,
                800,
                2,
                vec![
                    span(1, "POST /checkout", 0, 800, &[]),
                    span(2, "charge", 100, 500, &[]),
                ]
            ),
        ])
    );
    assert_eq!(all["traces"][3]["traceID"], LEADING_ZERO_HEX);
    assert_eq!(told["attributeScopes"], "merged");
    assert_eq!(told.get("defaultWindow"), None);

    // The builder with every field set.
    let every = search(
        base,
        base_ns,
        &[("q", BUILDER_EVERY_FIELD), ("limit", "20")],
    )
    .await;
    let named = [
        ("status", "unset"),
        ("service.name", "checkout"),
        ("http.method", "POST"),
    ];
    assert_eq!(
        every["traces"],
        serde_json::json!([
            nightly(vec![span(2, "POST /checkout", 120_000, 300, &named)], 1),
            trace(
                &LEADING_ZERO,
                checkout,
                0,
                800,
                1,
                vec![span(1, "POST /checkout", 0, 800, &named)]
            ),
        ])
    );

    // Two values in one field.
    let two = search(base, base_ns, &[("q", BUILDER_TWO_VALUES), ("limit", "20")]).await;
    let of = |service| [("service.name", service)];
    assert_eq!(
        two["traces"],
        serde_json::json!([
            nightly(
                vec![
                    span(2, "POST /checkout", 120_000, 300, &of("checkout")),
                    span(3, "charge", 120_200, 400, &of("payments")),
                ],
                2
            ),
            trace(
                &REFUND,
                Some(("payments", "refund")),
                60_000,
                50,
                1,
                vec![span(1, "refund", 60_000, 50, &of("payments"))]
            ),
            trace(
                &LEADING_ZERO,
                checkout,
                0,
                800,
                2,
                vec![
                    span(1, "POST /checkout", 0, 800, &of("checkout")),
                    span(2, "charge", 100, 500, &of("payments")),
                ]
            ),
        ])
    );

    // The error span, and the newest distinct traces rather than the traces of
    // the newest spans.
    let error = search(base, base_ns, &[("q", "{status=error}")]).await;
    assert_eq!(
        error["traces"],
        serde_json::json!([trace(
            &LEADING_ZERO,
            checkout,
            0,
            800,
            1,
            vec![span(2, "charge", 100, 500, &[("status", "error")])]
        )])
    );
    let newest = search(base, base_ns, &[("q", "{}"), ("limit", "2")]).await;
    assert_eq!(trace_ids(&newest), [hex(&POLL), hex(&NIGHTLY)]);

    // `spss` bounds the spans listed and not the count.
    for (spss, listed) in [("1", 1), ("5", 5), ("100", 5)] {
        let answer = search(base, base_ns, &[("limit", "1"), ("spss", spss)]).await;
        assert_eq!(
            answer["traces"],
            serde_json::json!([poll(listed)]),
            "{spss}"
        );
    }

    // Nothing matched: no later read.
    let none = search(base, base_ns, &[("q", "{name=\"no such\"}")]).await;
    assert_eq!(none["traces"], serde_json::json!([]));
}

/// The statements a search for `q` runs, taken from its audit records, each
/// with the physical plan the executor's explain gives it. The first read is
/// first: it is the one that names no trace.
async fn search_plans(
    store: &Arc<dyn ObjectStoreBackend>,
    base_ns: i64,
    q: &str,
) -> Vec<(String, String)> {
    let running = start_with(Arc::clone(store), |config| {
        config.audit_pipeline = Some(ravel_maintain::AuditPipelineConfig {
            audit_mode: ravel_maintain::AuditMode::Required,
            ..Default::default()
        });
    })
    .await;
    let base = format!("http://{}", running.http_addr);
    search(&base, base_ns, &[("q", q)]).await;
    running.shutdown().await.expect("graceful shutdown");

    let hash = TenantId::new(TENANT).hash();
    let prefix = keys::commit_shard_prefix(&hash, Signal::Audit, ravel_maintain::QUERY_AUDIT_SHARD)
        .expect("audit commit prefix");
    let get = async |key: &str| store.get(key, GetRange::Full).await.expect("get").data;
    let mut records = Vec::new();
    for meta in list_all(store.as_ref(), &prefix).await.expect("a listing") {
        let commit = record::decode(&get(&meta.key).await).expect("a commit record");
        let object = get(&keys::reconstruct_data_key(&commit).expect("data key")).await;
        let reader = RlogReader::new(object.as_ref(), &RlogConfig::default()).expect("an object");
        records.extend(reader.scan(&Predicate::And(Vec::new())).expect("a scan").0);
        store.delete(&meta.key).await.expect("the record is read");
    }
    let state = ravel_server::query::build_sql_state(
        Arc::new(
            ravel_catalog::Catalog::new(Arc::clone(store), ravel_catalog::CatalogConfig::default())
                .expect("a catalog"),
        ),
        Arc::clone(store),
        ravel_server::tenant::build_resolver(HashMap::new(), false),
        None,
        ravel_query::EngineConfig::default(),
        Arc::new(ravel_query::GetLimiter::new(1).expect("a permit")),
        1 << 30,
        1 << 30,
        true,
        Arc::new(ravel_server::metrics::QueryAccountingMetrics::new(
            Default::default(),
        )),
        ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        None,
        Arc::new(ravel_memory::MemoryBudget::unlimited()),
    )
    .expect("sql state builds");
    let mut plans = Vec::new();
    for record in &records {
        let sql = record
            .attrs
            .iter()
            .find_map(|(key, value)| match value {
                AttrValue::Str(text) if key == "query.text" => Some(text.to_string()),
                _ => None,
            })
            .expect("a statement");
        let request = ravel_sql::SqlRequest {
            sql: sql.clone(),
            window: ravel_types::TimeRange {
                start_ns: base_ns - 600 * NS_PER_SEC,
                end_ns: base_ns + 600 * NS_PER_SEC,
            },
            window_defaulted: false,
            min_tokens: Vec::new(),
            now_ns: now_ns(),
            deadline: Duration::from_secs(30),
            row_window: true,
            max_rows: None,
            budgets: None,
        };
        let report = state.executor.explain(hash, &request).await;
        plans.push((sql, report.expect("explain runs").plan_text));
    }
    plans.sort_by_key(|(sql, _)| sql.contains("\"trace_id\" IN ("));
    plans
}

/// Whether `plan` has the node `name`, which is not a suffix of another.
fn has_node(plan: &str, name: &str) -> bool {
    plan.lines().any(|line| line.trim_start().starts_with(name))
}

/// `WindowAggExec` concatenates its whole input with no memory reservation, so
/// no statement of a search may plan one. The first read reads every matching
/// span of the window and has no window function at all.
///
/// FLIP, shown failing: a first read that computes `newest` with
/// `MAX(...) OVER (PARTITION BY "trace_id")`.
#[tokio::test]
async fn no_search_statement_collects_its_input_in_a_window() {
    let base_ns = searched_at();
    let store = searched_objects(base_ns).await;
    for q in [BUILDER_EMPTY, BUILDER_TWO_VALUES, BUILDER_EVERY_FIELD] {
        let plans = search_plans(&store, base_ns, q).await;
        let (sql, plan) = &plans[0];
        assert!(!plan.contains("WindowAggExec"), "{sql}\n{plan}");
        for (sql, plan) in &plans {
            assert!(!has_node(plan, "WindowAggExec"), "{sql}\n{plan}");
            assert!(has_node(plan, "SpansScanExec"), "{sql}\n{plan}");
        }
        // The listed spans are numbered over sorted input.
        let bounded: Vec<bool> = plans
            .iter()
            .map(|(_, plan)| has_node(plan, "BoundedWindowAggExec"))
            .collect();
        assert_eq!(bounded.iter().filter(|b| **b).count(), 1, "{q}");
        assert_eq!(plans.len(), 3, "{q}");
    }
}

const MANY_TRACES: u16 = 1_000;
const SPANS_EACH: u16 = 60;

fn many_id(trace: u16) -> [u8; 16] {
    let mut id = [0; 16];
    id[..2].copy_from_slice(&(trace + 1).to_be_bytes());
    id
}

/// [`MANY_TRACES`] traces of [`SPANS_EACH`] spans, a later trace starting
/// later, all of them open at once.
///
/// The number leads the id, because the key index holds the first eight bytes
/// of an id, and so the newest traces stand together in the last blocks.
fn many_spans(base_ns: i64) -> Vec<NormalizedSpan> {
    let template = stored(searched_spans(), base_ns).swap_remove(0);
    let mut spans = Vec::new();
    for trace in 0..MANY_TRACES {
        for span in 0..SPANS_EACH {
            let start_ts_ns = base_ns + (i64::from(trace) + i64::from(span) * 1_000) * NS_PER_MS;
            let mut span_id = [0; 8];
            span_id[6..].copy_from_slice(&(span + 1).to_be_bytes());
            spans.push(NormalizedSpan {
                trace_id: many_id(trace),
                span_id,
                parent_span_id: (span > 0).then_some([0, 0, 0, 0, 0, 0, 0, 1]),
                start_ts_ns,
                end_ts_ns: start_ts_ns + NS_PER_MS,
                ..template.clone()
            });
        }
    }
    spans
}

/// A search of every span of the window needs memory for one narrow row per
/// span: 24 bytes charged by the scan, 1.4 MB here, and 1.8 MB with the
/// operators above it. Reading every listed column of every span in the first
/// read, as a window function over them does, is charged over 7 MB.
///
/// FLIP, shown failing: a first read that lists the spans and computes
/// `newest` with a window function answers 422 at 4 MiB.
#[tokio::test]
async fn a_search_of_every_span_fits_a_ceiling_below_its_listed_columns() {
    let base_ns = searched_at();
    let store = published_store(&many_spans(base_ns), now_ns()).await;
    for (ceiling, status) in [(4 << 20, 200), (1 << 20, 422)] {
        let running = start_with(Arc::clone(&store), |config| {
            config.query_budgets.sql_max_query_bytes = ceiling;
        })
        .await;
        let base = format!("http://{}", running.http_addr);
        let answer = get(&base, &search_path(base_ns, &[("q", BUILDER_EMPTY)]), None).await;
        assert_eq!(answer.status, status, "{ceiling}: {}", answer.text());
        let body = answer.json();
        if status == 200 {
            let newest: Vec<String> = (0..MANY_TRACES)
                .rev()
                .take(20)
                .map(|trace| hex(&many_id(trace)))
                .collect();
            assert_eq!(trace_ids(&body), newest);
            for trace in body["traces"].as_array().expect("traces") {
                assert_eq!(trace["spanSet"]["matched"], SPANS_EACH, "{trace}");
                let spans = items(&trace["spanSet"]["spans"], |s| json_text(&s["spanID"]));
                let first = ["0000000000000001", "0000000000000002", "0000000000000003"];
                assert_eq!(spans, first, "{trace}");
            }
        } else {
            assert_eq!(body["errorType"], "execution", "{body}");
            assert!(
                body["error"]
                    .as_str()
                    .is_some_and(|e| e.contains("query memory budget exhausted")),
                "{body}"
            );
        }
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// A root span of `service` and `name`, 10 ms long.
fn root_span(
    trace: [u8; 16],
    span: u8,
    service: &'static str,
    name: &'static str,
    start_ms: i64,
) -> Sent {
    Sent {
        trace,
        span,
        parent: None,
        service,
        name,
        start_ms,
        ms: 10,
        status: 0,
        attributes: Vec::new(),
    }
}

/// The two ties `docs/reference/http-api.md` settles: the lower trace id for
/// the last place of the limit, and the earliest root span, then the one with
/// the lower span id.
#[tokio::test]
async fn ties_go_to_the_lower_trace_id_and_the_earliest_root() {
    let base_ns = searched_at();
    let spans = vec![
        root_span(NIGHTLY, 1, "b", "tied, higher id", 1_000),
        root_span(REFUND, 1, "a", "tied, lower id", 1_000),
        root_span(POLL, 1, "a", "a later root", 2_000),
        root_span(POLL, 3, "a", "another first root", 1_500),
        root_span(POLL, 2, "z", "the first root", 1_500),
    ];
    let running = start(published_store(&stored(spans, base_ns), now_ns()).await).await;
    let base = format!("http://{}", running.http_addr);
    for (limit, expected) in [
        ("1", vec![POLL]),
        ("2", vec![POLL, REFUND]),
        ("3", vec![POLL, REFUND, NIGHTLY]),
    ] {
        let answer = search(&base, base_ns, &[("limit", limit)]).await;
        let expected: Vec<String> = expected.iter().map(|id| hex(id)).collect();
        assert_eq!(trace_ids(&answer), expected, "{limit}");
        let poll = &answer["traces"][0];
        assert_eq!(poll["rootServiceName"], "z", "{poll}");
        assert_eq!(poll["rootTraceName"], "the first root", "{poll}");
        assert_eq!(poll["spanSet"]["matched"], 3, "{poll}");
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// Tempo's `durationMs` is a `uint32`, and Grafana's decoder refuses an answer
/// with a larger number. The span keeps its exact duration.
///
/// FLIP, shown failing: `duration_ms` in search.rs as the `i64` it is computed
/// in gives 4320000000.
#[tokio::test]
async fn a_trace_longer_than_tempos_duration_field_has_its_largest_value() {
    const FIFTY_DAYS_MS: i64 = 50 * 86_400_000;
    let base_ns = searched_at();
    let spans = vec![Sent {
        ms: FIFTY_DAYS_MS,
        ..root_span(POLL, 1, "worker", "poll", -FIFTY_DAYS_MS)
    }];
    let running = start(published_store(&stored(spans, base_ns), now_ns()).await).await;
    let base = format!("http://{}", running.http_addr);
    let start_s = (base_ns - FIFTY_DAYS_MS * NS_PER_MS) / NS_PER_SEC;
    let answer = get(&base, &format!("/tempo/api/search?start={start_s}"), None).await;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let trace = &answer.json()["traces"][0];
    assert_eq!(trace["durationMs"], u32::MAX, "{trace}");
    assert_eq!(
        trace["spanSet"]["spans"][0]["durationNanos"],
        (FIFTY_DAYS_MS * NS_PER_MS).to_string()
    );
    running.shutdown().await.expect("graceful shutdown");
}

#[tokio::test]
async fn a_single_quote_in_a_value_and_in_a_key_matches_exactly() {
    let base_ns = searched_at();
    let with = |trace, key: &str, value: &str| Sent {
        attributes: vec![kv(key, text(value))],
        ..root_span(trace, 1, "o'brien", "it's", 0)
    };
    let spans = vec![
        with(REFUND, "cust'omer", "d'arc"),
        with(NIGHTLY, "cust'omer", "d''arc"),
        with(POLL, "customer", "d'arc"),
    ];
    let running = start(published_store(&stored(spans, base_ns), now_ns()).await).await;
    let base = format!("http://{}", running.http_addr);
    let q = r#"{resource.service.name="o'brien" && name="it's" && span.cust'omer="d'arc"}"#;
    let answer = search(&base, base_ns, &[("q", q)]).await;
    assert_eq!(trace_ids(&answer), [hex(&REFUND)]);
    assert_eq!(
        answer["traces"][0]["spanSet"],
        serde_json::json!({
            "spans": [{
                "spanID": hex(&[1; 8]),
                "name": "it's",
                "startTimeUnixNano": base_ns.to_string(),
                "durationNanos": (10 * NS_PER_MS).to_string(),
                "attributes": [
                    {"key": "service.name", "value": {"stringValue": "o'brien"}},
                    {"key": "cust'omer", "value": {"stringValue": "d'arc"}},
                ],
            }],
            "matched": 1,
        })
    );
    running.shutdown().await.expect("graceful shutdown");
}

/// The requests of the first read on a server that has read nothing: two
/// listings and four catalog GETs to resolve, one GET of the one data object.
const COLD: u64 = 7;
/// The requests of any later read that opens the object: the catalog holds the
/// commit record by then.
const WARM: u64 = 5;

/// Each read's own object-store requests, over a store of one data object, and
/// the one budget all three run under.
///
/// FLIP: `budgets_left` in read.rs returning `None` answers 200 one request
/// short.
#[tokio::test]
async fn each_search_read_reports_its_own_requests_under_one_budget() {
    let base_ns = searched_at();
    let store = published_store(&stored(searched_spans(), base_ns), now_ns()).await;
    let phase = |name: &str, requests| (name.to_string(), requests);
    let running = start(Arc::clone(&store)).await;
    let base = format!("http://{}", running.http_addr);
    for (q, expected) in [
        (
            BUILDER_EMPTY,
            vec![
                phase("newest", COLD),
                phase("match", WARM),
                phase("roots", WARM),
            ],
        ),
        (
            BUILDER_EVERY_FIELD,
            vec![
                phase("newest", WARM),
                phase("match", WARM),
                phase("roots", WARM),
            ],
        ),
        (
            BUILDER_TWO_VALUES,
            vec![
                phase("newest", WARM),
                phase("match", WARM),
                phase("roots", WARM),
            ],
        ),
        // No trace, so no later read.
        (
            "{name=\"POST /checkout\" && status=error}",
            vec![phase("newest", WARM)],
        ),
        // No span has two statuses, so the object is not opened either.
        (
            "{status=error && status=ok}",
            vec![phase("newest", WARM - 1)],
        ),
    ] {
        let answer = searched(&base, base_ns, &[("q", q)]).await;
        let told = answer.told();
        assert_eq!(phases(&told), expected, "{q}");
        assert_eq!(answer.json()["metrics"], body_metrics(&told), "{q}");
        let bytes = items(&told["phases"], |p| p["wireBytes"].as_u64());
        assert_eq!(bytes[0] > Some(0), expected[0].1 >= WARM, "{q}: {bytes:?}");
    }
    running.shutdown().await.expect("graceful shutdown");

    for (budget, status) in [(COLD + 2 * WARM, 200), (COLD + 2 * WARM - 1, 422)] {
        let running = start_with(Arc::clone(&store), |config| {
            config.max_s3_requests = ravel_query::RequestLimit::Bounded(budget);
        })
        .await;
        let base = format!("http://{}", running.http_addr);
        let zero = base_ns / NS_PER_SEC;
        let path = format!("/tempo/api/search?start={}&end={}", zero - 600, zero + 600);
        let answer = get(&base, &path, None).await;
        assert_eq!(answer.status, status, "{budget}: {}", answer.text());
        assert_eq!(answer.told.is_some(), status == 200, "{budget}");
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// The three reads share one byte budget: what they transfer together answers,
/// and one byte less, which any one of them fits, is refused.
///
/// FLIP: `budgets_left` in read.rs returning `max_bytes_scanned: None` answers
/// 200 one byte short.
#[tokio::test]
async fn the_search_reads_share_one_byte_budget() {
    let base_ns = searched_at();
    let store = published_store(&stored(searched_spans(), base_ns), now_ns()).await;
    let path = search_path(base_ns, &[]);
    let ask = async |limit: ravel_query::ByteLimit| {
        let running = start_with(Arc::clone(&store), |config| {
            config.limits.query_defaults.max_bytes_scanned = limit;
        })
        .await;
        let answer = get(&format!("http://{}", running.http_addr), &path, None).await;
        running.shutdown().await.expect("graceful shutdown");
        answer
    };
    let whole = ask(ravel_query::ByteLimit::Unlimited).await.told();
    let bytes = items(&whole["phases"], |p| {
        p["wireBytes"].as_u64().expect("a byte count")
    });
    assert_eq!(bytes.len(), 3, "{whole}");
    let total: u64 = bytes.iter().sum();
    assert!(bytes.iter().all(|b| *b < total - 1), "{bytes:?}");
    for (budget, status) in [(total, 200), (total - 1, 422)] {
        let answer = ask(ravel_query::ByteLimit::Bounded(budget)).await;
        assert_eq!(answer.status, status, "{budget}: {}", answer.text());
    }
}

#[tokio::test]
async fn tempo_search_refuses_unsupported_traceql() {
    let running = start(Arc::new(MemoryStore::new())).await;
    let base = format!("http://{}", running.http_addr);
    for (q, at, construct) in [
        (r#"{name!="a"}"#, 5, r#"the operator "!=""#),
        (r#"{name=~"a"}"#, 5, r#"the operator "=~""#),
        (r#"{name !~ "a"}"#, 6, r#"the operator "!~""#),
        (
            r#"{status>error}"#,
            7,
            r#"the operator ">" on a field other than duration"#,
        ),
        (r#"{duration=1s}"#, 9, r#"the operator "=" on duration"#),
        (r#"{duration>1}"#, 11, "a duration unit"),
        (r#"{duration>"1s"}"#, 10, "a duration such as 100ms"),
        (
            r#"{name="a" || name="b"}"#,
            10,
            r#""||" outside a parenthesised group"#,
        ),
        (
            r#"{(name="a" || status=ok)}"#,
            14,
            r#""||" across different fields"#,
        ),
        (
            r#"{(span.a="x" || .a="x")}"#,
            16,
            r#""||" across different fields"#,
        ),
        (r#"{(name="a" && name="b")}"#, 11, r#""&&" inside a group"#),
        (r#"{((name="a"))}"#, 2, "a group inside a group"),
        (
            r#"{(duration>1s || duration<1s)}"#,
            2,
            "a duration comparison inside a group",
        ),
        ("{span.http.status_code=200}", 23, "a numeric value"),
        ("{span.ratio=-0.5}", 12, "a numeric value"),
        ("{span.cached=true}", 13, "the boolean value true"),
        (
            "{span.a=nil}",
            8,
            r#""nil" where a string in double quotes"#,
        ),
        ("{name=`a`}", 6, "a string in backquotes"),
        (r#"{name="a}"#, 6, "a string with no closing quote"),
        (r#"{name="\x41"}"#, 7, r#"the string escape "\x""#),
        ("{status=500}", 8, "a status other than error, ok or unset"),
        (r#"{kind="server"}"#, 1, r#"the field "kind""#),
        (r#"{span.="a"}"#, 1, r#"the field "span.""#),
        (r#"{span."a b"="c"}"#, 6, "a quoted attribute name"),
        (r#"{!(name="a")}"#, 1, r#"the negation "!""#),
        ("{true}", 1, r#"the field "true""#),
        (r#"{name="a" && }"#, 13, "a condition was expected"),
        (
            r#"{name="a""#,
            9,
            r#"the end of the text where "&&" or "}""#,
        ),
        ("{} | rate()", 3, "a pipeline"),
        ("{} | count() > 2", 3, r#"the aggregate "count""#),
        ("{} >> {}", 3, r#"the structural operator ">>""#),
        ("{} && {}", 3, r#"the structural operator "&&""#),
        ("{} {}", 3, "text after the closing brace"),
        ("({})", 0, r#"where "{" was expected"#),
        ("", 0, r#"where "{" was expected"#),
    ] {
        for route in ["/tempo/api/search", "/tempo/api/v2/search/tag/name/values"] {
            let path = format!("{route}?{}", query_string(&[("q", q)]));
            let answer = get(&base, &path, None).await;
            assert_eq!(answer.status, 400, "{q}: {}", answer.text());
            let body = answer.json();
            assert_eq!(body["errorType"], "bad_data", "{q}");
            let error = body["error"].as_str().expect("a message");
            assert!(
                error.starts_with(&format!("parameter \"q\": unsupported at byte {at}: "))
                    && error.contains(construct),
                "{q}: {error}"
            );
        }
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// The member names and value types of `value`; an array is the shapes of its
/// elements, each once.
fn shape(value: &Value) -> Value {
    match value {
        Value::Object(members) => members
            .iter()
            .map(|(name, value)| (name.clone(), shape(value)))
            .collect::<serde_json::Map<_, _>>()
            .into(),
        Value::Array(elements) => {
            let mut shapes: Vec<Value> = Vec::new();
            for element in elements.iter().map(shape) {
                if !shapes.contains(&element) {
                    shapes.push(element);
                }
            }
            shapes.into()
        }
        Value::Null => "null".into(),
        Value::Bool(_) => "bool".into(),
        Value::Number(_) => "number".into(),
        Value::String(_) => "string".into(),
    }
}

/// Every recorded search and tag request under `/tempo`. Search answers equal
/// the recorded ones but for the differences ADR-5697 lists, each undone here
/// by name: `serviceStats`, the id's leading zeros, a span's `name` where the
/// query does not name it, and the members of `metrics`.
#[tokio::test]
async fn the_recorded_search_and_tag_requests_get_the_recorded_shapes() {
    let recorded = start(fixture_store().await).await;
    let recorded_base = format!("http://{}", recorded.http_addr);
    // Grafana sends no window with a tag request, so its spans are recent.
    let (mut spans, ingest_ts) = fixture_spans();
    let shift = now_ns() - 60 * NS_PER_SEC - ingest_ts;
    for span in &mut spans {
        span.start_ts_ns += shift;
        span.end_ts_ns += shift;
    }
    let recent = start(published_store(&spans, now_ns()).await).await;
    let recent_base = format!("http://{}", recent.http_addr);

    let (mut searches, mut refused, mut names, mut values, mut empty) = (0, 0, 0, 0, 0);
    for line in FIXTURE.lines() {
        let line: Value = serde_json::from_str(line).expect("a fixture line");
        let path = line["path"].as_str().expect("a path");
        let accept = line["request_headers"]["Accept"].as_str();
        let theirs = || {
            serde_json::from_slice::<Value>(&recorded_body(&line)).expect("a recorded JSON body")
        };
        if path.starts_with("/api/search") {
            let answer = get(&recorded_base, &format!("/tempo{path}"), accept).await;
            assert_eq!(u64::from(answer.status), line["status"], "{path}");
            if answer.status == 400 {
                refused += 1;
                let body = answer.json();
                let error = body["error"].as_str().expect("a message");
                assert!(error.contains("unsupported at byte "), "{path}: {error}");
                continue;
            }
            let sent = [BUILDER_EMPTY, BUILDER_EVERY_FIELD, BUILDER_TWO_VALUES][searches];
            assert_eq!(decoded_q(path), sent);
            searches += 1;
            assert_eq!(answer.content_type, line["response_content_type"], "{path}");
            let (mut ours, mut theirs) = (answer.json(), theirs());
            assert_eq!(answer.told()["attributeScopes"], "merged");
            assert!(theirs["metrics"].is_object());
            let their_trace = &mut theirs["traces"][0];
            let id = json_text(&their_trace["traceID"]);
            their_trace["traceID"] = format!("{id:0>32}").into();
            their_trace
                .as_object_mut()
                .and_then(|t| t.remove("serviceStats"))
                .expect("Tempo sends serviceStats");
            for set in ["/spanSet", "/spanSets/0"] {
                let their_spans = theirs["traces"][0]
                    .pointer(&format!("{set}/spans"))
                    .cloned()
                    .expect("spans");
                for (i, span) in their_spans.as_array().expect("spans").iter().enumerate() {
                    if span.get("name").is_none() {
                        let name = ours["traces"][0]
                            .pointer_mut(&format!("{set}/spans/{i}"))
                            .and_then(Value::as_object_mut)
                            .and_then(|s| s.remove("name"));
                        assert!(name.is_some_and(|n| n.is_string()), "{path}");
                    }
                }
            }
            assert_eq!(ours["traces"], theirs["traces"], "{path}");
        } else if path.starts_with("/api/v2/search") {
            let answer = get(&recent_base, &format!("/tempo{path}"), accept).await;
            assert_eq!(u64::from(answer.status), line["status"], "{path}");
            assert_eq!(answer.content_type, line["response_content_type"], "{path}");
            let (ours, theirs) = (answer.json(), theirs());
            assert_eq!(answer.told()["attributeScopes"], "merged");
            assert!(theirs["metrics"].is_object());
            if path.starts_with("/api/v2/search/tags") {
                names += 1;
                let by_name = |body: &Value| -> BTreeMap<String, Vec<String>> {
                    items(&body["scopes"], |scope| {
                        (json_text(&scope["name"]), items(&scope["tags"], json_text))
                    })
                    .into_iter()
                    .collect()
                };
                let (ours, theirs) = (by_name(&ours), by_name(&theirs));
                assert!(ours.keys().eq(theirs.keys()), "{ours:?}");
                for (scope, tags) in &ours {
                    assert!(tags.iter().all(|t| theirs[scope].contains(t)), "{scope}");
                }
            } else if path.contains("/tag/span.") {
                // Tempo lists the values of any key, Ravel of three names.
                empty += 1;
                assert_eq!(ours["tagValues"], serde_json::json!([]), "{path}");
            } else {
                values += 1;
                assert_eq!(shape(&ours["tagValues"]), shape(&theirs["tagValues"]));
                let sorted = |body: &Value| {
                    let mut values = items(&body["tagValues"], |v| json_text(&v["value"]));
                    values.sort();
                    values
                };
                assert_eq!(sorted(&ours), sorted(&theirs), "{path}");
            }
        }
    }
    assert_eq!(
        (searches, refused, names, values, empty),
        (3, 3, 1, 11, 1),
        "every recorded search and tag request was replayed"
    );
    recorded.shutdown().await.expect("graceful shutdown");
    recent.shutdown().await.expect("graceful shutdown");
}

/// The members of Tempo's messages, and the message of each member that is one.
///
/// Source: `pkg/tempopb/tempo.proto` of github.com/grafana/tempo, read at
/// commit d42c9b945e9a of the branch release-v3.0, and for the attribute
/// messages `pkg/tempopb/common/v1/common.pb.go`. An array has the message of
/// its elements.
const TEMPO_MESSAGES: [(&str, &[(&str, &str)]); 14] = [
    (
        "SearchResponse",
        &[
            ("traces", "TraceSearchMetadata"),
            ("metrics", "SearchMetrics"),
        ],
    ),
    (
        "TraceSearchMetadata",
        &[
            ("traceID", ""),
            ("rootServiceName", ""),
            ("rootTraceName", ""),
            ("startTimeUnixNano", ""),
            ("durationMs", ""),
            ("spanSet", "SpanSet"),
            ("spanSets", "SpanSet"),
            // A map of service names, which Ravel does not send.
            ("serviceStats", ""),
        ],
    ),
    (
        "SpanSet",
        &[
            ("spans", "Span"),
            ("matched", ""),
            ("attributes", "KeyValue"),
        ],
    ),
    (
        "Span",
        &[
            ("spanID", ""),
            ("name", ""),
            ("startTimeUnixNano", ""),
            ("durationNanos", ""),
            ("attributes", "KeyValue"),
        ],
    ),
    ("KeyValue", &[("key", ""), ("value", "AnyValue")]),
    (
        "AnyValue",
        &[
            ("stringValue", ""),
            ("boolValue", ""),
            ("intValue", ""),
            ("doubleValue", ""),
            ("arrayValue", "ArrayValue"),
            ("kvlistValue", "KeyValueList"),
            ("bytesValue", ""),
        ],
    ),
    ("ArrayValue", &[("values", "AnyValue")]),
    ("KeyValueList", &[("values", "KeyValue")]),
    (
        "SearchMetrics",
        &[
            ("inspectedTraces", ""),
            ("inspectedBytes", ""),
            ("totalBlocks", ""),
            ("completedJobs", ""),
            ("totalJobs", ""),
            ("totalBlockBytes", ""),
            ("inspectedSpans", ""),
        ],
    ),
    (
        "SearchTagsV2Response",
        &[
            ("scopes", "SearchTagsV2Scope"),
            ("metrics", "MetadataMetrics"),
        ],
    ),
    ("SearchTagsV2Scope", &[("name", ""), ("tags", "")]),
    (
        "SearchTagValuesV2Response",
        &[("tagValues", "TagValue"), ("metrics", "MetadataMetrics")],
    ),
    ("TagValue", &[("type", ""), ("value", "")]),
    (
        "MetadataMetrics",
        &[
            ("inspectedBytes", ""),
            ("totalJobs", ""),
            ("completedJobs", ""),
            ("totalBlocks", ""),
            ("totalBlockBytes", ""),
        ],
    ),
];

/// The path of every member of `value` that `message` does not define. A
/// message may only be where a member of that message is.
fn undefined_members(message: &str, value: &Value, at: &str, found: &mut Vec<String>) {
    match value {
        Value::Array(elements) => {
            for element in elements {
                undefined_members(message, element, at, found);
            }
        }
        Value::Object(members) => {
            let defined = TEMPO_MESSAGES
                .iter()
                .find(|(name, _)| *name == message)
                .map(|(_, members)| *members)
                .unwrap_or_default();
            for (name, value) in members {
                let at = format!("{at}.{name}");
                match defined.iter().find(|(defined, _)| defined == name) {
                    Some((_, message)) => undefined_members(message, value, &at, found),
                    None => found.push(at),
                }
            }
        }
        _ => {}
    }
}

/// Grafana's Tempo plugin decodes a search body with a protobuf JSON decoder
/// that refuses the whole answer for one member it does not know, so a body
/// holds only what [`TEMPO_MESSAGES`] has.
///
/// FLIP, shown failing: `attribute_scopes` in `BodyMetrics` in read.rs.
#[tokio::test]
async fn tempo_json_bodies_hold_only_members_tempo_defines() {
    let (running, base, base_ns) = search_server().await;
    let empty = start(Arc::new(MemoryStore::new())).await;
    let empty_base = format!("http://{}", empty.http_addr);
    let tag = |tag: &str, query: &str| format!("/tempo/api/v2/search/tag/{tag}/values?{query}");
    let search = |params: &[(&str, &str)]| search_path(base_ns, params);
    let (names, values) = ("SearchTagsV2Response", "SearchTagValuesV2Response");

    // The path, its message, and how many entries its list holds.
    for (base, path, message, listed) in [
        (&base, search(&[("q", BUILDER_EMPTY)]), "SearchResponse", 4),
        (
            &base,
            search(&[("q", BUILDER_EVERY_FIELD)]),
            "SearchResponse",
            2,
        ),
        (
            &base,
            search(&[("q", "{status=error && status=ok}")]),
            "SearchResponse",
            0,
        ),
        // The default window.
        (&base, "/tempo/api/search".to_string(), "SearchResponse", 4),
        (
            &empty_base,
            "/tempo/api/search".to_string(),
            "SearchResponse",
            0,
        ),
        (&base, "/tempo/api/v2/search/tags".to_string(), names, 3),
        (&base, tag("resource.service.name", ""), values, 3),
        (&base, tag("name", "limit=1"), values, 1),
        (&base, tag("status", ""), values, 3),
        (&base, tag("span.http.method", ""), values, 0),
        (&empty_base, tag("name", ""), values, 0),
    ] {
        let answer = get(base, &path, Some("application/json")).await;
        assert_eq!(answer.status, 200, "{path}: {}", answer.text());
        let body = answer.json();
        let list = match message {
            "SearchResponse" => &body["traces"],
            "SearchTagsV2Response" => &body["scopes"],
            _ => &body["tagValues"],
        };
        assert_eq!(list.as_array().map(Vec::len), Some(listed), "{path}");
        assert!(body["metrics"].is_object(), "{path}");
        let mut found = Vec::new();
        undefined_members(message, &body, message, &mut found);
        assert_eq!(found, Vec::<String>::new(), "{path}: {body}");
    }
    running.shutdown().await.expect("graceful shutdown");
    empty.shutdown().await.expect("graceful shutdown");
}

/// The path of a tag is the one part of `x-ravel-tempo-metrics` that a request
/// chooses.
///
/// FLIP, shown failing: `respond` in read.rs writing `json` in place of
/// `ascii(&json)` sends the first tag as raw UTF-8, which is not ASCII.
#[tokio::test]
async fn the_metrics_header_holds_any_tag_name_and_stays_bounded() {
    let running = start(Arc::new(MemoryStore::new())).await;
    let base = format!("http://{}", running.http_addr);
    let long = "\u{1f600}".repeat(1_000);
    let note = |tag: &str| format!("the values of tag {tag:?} are not enumerated");
    let cut = format!(
        "the values of the tag that starts with {:?} are not enumerated",
        "\u{1f600}".repeat(128)
    );
    for (tag, expected) in [
        ("span.gr\u{f6}\u{df}e", note("span.gr\u{f6}\u{df}e")),
        ("span.\u{1f600}", note("span.\u{1f600}")),
        ("a\r\nset-cookie: b", note("a\r\nset-cookie: b")),
        ("a\"\\\u{7f}\u{0}\u{85}", note("a\"\\\u{7f}\u{0}\u{85}")),
        (long.as_str(), cut),
    ] {
        let encoded: String = tag.bytes().map(|b| format!("%{b:02X}")).collect();
        let path = format!("/tempo/api/v2/search/tag/{encoded}/values");
        let answer = get(&base, &path, None).await;
        assert_eq!(answer.status, 200, "{tag:?}: {}", answer.text());
        assert_eq!(
            answer.told(),
            serde_json::json!({"attributeScopes": "merged", "note": expected}),
        );
        let told = answer.told.expect("the header");
        assert!(told.is_ascii() && told.len() <= 2_048, "{}", told.len());
    }
    for refused in [
        "/tempo/api/search?q=nope",
        "/tempo/api/v2/search/tags?limit=0",
        "/tempo/api/v2/search/tag/name/values?limit=0",
    ] {
        let answer = get(&base, refused, None).await;
        assert_eq!((answer.status, answer.told), (400, None), "{refused}");
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// The `q` of a recorded search path.
fn decoded_q(path: &str) -> String {
    let url = reqwest::Url::parse(&format!("http://tempo{path}")).expect("a URL");
    url.query_pairs()
        .find(|(name, _)| name == "q")
        .map(|(_, value)| value.into_owned())
        .expect("a q")
}

/// ADR-5697's merged-attributes amendment: what a condition on an attribute
/// matches, where Tempo would not.
#[tokio::test]
async fn an_attribute_condition_reads_the_merged_map() {
    let base_ns = searched_at();
    let nanos = |ms: i64| u64::try_from(base_ns + ms * NS_PER_MS).expect("after the epoch");
    let request = ExportTraceServiceRequest {
        resource_spans: vec![resource(
            vec![
                kv("service.name", text("checkout")),
                kv("region", text("eu")),
            ],
            vec![scoped(
                "t1",
                "",
                vec![Span {
                    trace_id: TRACE.to_vec(),
                    span_id: ROOT.to_vec(),
                    name: "root".to_string(),
                    start_time_unix_nano: nanos(0),
                    end_time_unix_nano: nanos(10),
                    attributes: vec![
                        kv("http.method", text("POST")),
                        kv("region", text("shadowed")),
                        kv("http.status_code", Any::IntValue(200)),
                    ],
                    ..Default::default()
                }],
            )],
        )],
    };
    let store = published_store(&normalized(request, now_ns()), now_ns()).await;
    let running = start(store).await;
    let base = format!("http://{}", running.http_addr);
    for (q, found) in [
        // The scope prefix does not restrict where the attribute was set.
        (r#"{resource.http.method="POST"}"#, true),
        (r#"{span.http.method="POST"}"#, true),
        (r#"{.http.method="POST"}"#, true),
        (r#"{span.http.method="GET"}"#, false),
        // A shadowed span attribute matches on the shadowing value.
        (r#"{span.region="eu"}"#, true),
        (r#"{span.region="shadowed"}"#, false),
        // An integer is stored as its string.
        (r#"{span.http.status_code="200"}"#, true),
        (r#"{span.absent=""}"#, false),
        // The column and the map hold the same service name.
        (r#"{.service.name="checkout"}"#, true),
    ] {
        let answer = searched(&base, base_ns, &[("q", q)]).await;
        assert_eq!(trace_ids(&answer.json()).len(), usize::from(found), "{q}");
        assert_eq!(answer.told()["attributeScopes"], "merged", "{q}");
    }
    // One stored value, listed once, whatever scopes the query names it under.
    let q =
        r#"{.http.method="POST" && span.http.method="POST" && resource.service.name="checkout"}"#;
    let answer = search(&base, base_ns, &[("q", q)]).await;
    assert_eq!(
        answer["traces"][0]["spanSet"]["spans"][0]["attributes"],
        serde_json::json!([
            {"key": "service.name", "value": {"stringValue": "checkout"}},
            {"key": "http.method", "value": {"stringValue": "POST"}},
        ])
    );
    let numeric = query_string(&[("q", "{span.http.status_code=200}")]);
    let answer = get(&base, &format!("/tempo/api/search?{numeric}"), None).await;
    assert_eq!(answer.status, 400);
    assert!(
        answer.text().contains("a numeric value"),
        "{}",
        answer.text()
    );

    running.shutdown().await.expect("graceful shutdown");
}

#[tokio::test]
async fn legacy_parameters_give_the_answer_of_the_equivalent_query() {
    let (running, base, base_ns) = search_server().await;
    for (legacy, q, found) in [
        (vec![], "{}", 4),
        (vec![("tags", "")], "{}", 4),
        (
            vec![(
                "tags",
                r#"service.name=checkout name="POST /checkout" http.method=POST"#,
            )],
            r#"{resource.service.name="checkout" && name="POST /checkout" && .http.method="POST"}"#,
            2,
        ),
        (vec![("tags", "status=error")], "{status=error}", 1),
        // Both ends are included: the refund took 50ms, the errored charge 500.
        (
            vec![("minDuration", "50ms"), ("maxDuration", "500ms")],
            "{duration>=50ms && duration<=500ms}",
            3,
        ),
        (
            vec![("tags", "service.name=payments"), ("minDuration", "500ms")],
            r#"{resource.service.name="payments" && duration>=500ms}"#,
            1,
        ),
    ] {
        let ours = search(&base, base_ns, &legacy).await;
        let theirs = search(&base, base_ns, &[("q", q)]).await;
        assert_eq!(trace_ids(&ours).len(), found, "{legacy:?}");
        assert_eq!(ours["traces"], theirs["traces"], "{legacy:?}");
    }
    running.shutdown().await.expect("graceful shutdown");
}

#[tokio::test]
async fn without_a_window_search_and_values_read_the_last_hour_and_say_so() {
    let sent = |trace, name, start_ms| Sent {
        trace,
        span: 1,
        parent: None,
        service: "checkout",
        name,
        start_ms,
        ms: 10,
        status: 0,
        attributes: Vec::new(),
    };
    // Half an hour back, and ninety minutes back.
    let base_ns = searched_at();
    let spans = vec![sent(POLL, "recent", 0), sent(REFUND, "old", -3_600_000)];
    let running = start(published_store(&stored(spans, base_ns), now_ns()).await).await;
    let base = format!("http://{}", running.http_addr);
    let start_s = base_ns / NS_PER_SEC - 3_600;
    let now_s = now_ns() / NS_PER_SEC;

    for (window, found, defaulted) in [
        (String::new(), vec!["recent"], true),
        // The hour before the end given.
        (format!("end={}", start_s + 60), vec!["old"], true),
        (format!("start={start_s}"), vec!["recent", "old"], false),
        (
            format!("start={start_s}&end={now_s}"),
            vec!["recent", "old"],
            false,
        ),
        // A span is in the window from the start up to, not at, the end.
        (
            format!("start={start_s}&end={}", start_s + 1),
            vec!["old"],
            false,
        ),
        (
            format!("start={}&end={start_s}", start_s - 1),
            vec![],
            false,
        ),
    ] {
        let said = defaulted.then(|| Value::from("1h"));
        let answer = get(&base, &format!("/tempo/api/search?{window}"), None).await;
        let (answer, told) = (answer.json(), answer.told());
        let names: Vec<String> = items(&answer["traces"], |t| json_text(&t["rootTraceName"]));
        assert_eq!(names, found, "{window}");
        assert_eq!(told.get("defaultWindow"), said.as_ref(), "{window}");

        let path = format!("/tempo/api/v2/search/tag/name/values?{window}");
        let answer = get(&base, &path, None).await;
        let (answer, told) = (answer.json(), answer.told());
        let mut names: Vec<String> = items(&answer["tagValues"], |v| json_text(&v["value"]));
        names.reverse();
        assert_eq!(names, found, "{path}");
        assert_eq!(told.get("defaultWindow"), said.as_ref(), "{path}");
    }
    running.shutdown().await.expect("graceful shutdown");
}

#[tokio::test]
async fn the_tag_routes_list_names_and_filtered_values() {
    let (running, base, _) = search_server().await;
    let ask = async |path: &str| {
        let answer = get(&base, &format!("/tempo/api/v2/search/{path}"), None).await;
        assert_eq!(answer.status, 200, "{path}: {}", answer.text());
        let (body, told) = (answer.json(), answer.told());
        assert_eq!(body["metrics"], body_metrics(&told), "{path}");
        (body, told)
    };

    let merged = serde_json::json!({"attributeScopes": "merged"});
    let names = serde_json::json!({
        "scopes": [
            {"name": "intrinsic", "tags": ["duration", "name", "status"]},
            {"name": "resource", "tags": ["service.name"]},
            {"name": "span", "tags": []},
        ],
        "metrics": {},
    });
    for path in ["tags", "tags?limit=5000", "tags?limit=1&start=1&end=2"] {
        assert_eq!(ask(path).await, (names.clone(), merged.clone()), "{path}");
    }

    let listed = |kind: &str, values: &[&str]| -> Value {
        values
            .iter()
            .map(|v| serde_json::json!({"type": kind, "value": v}))
            .collect()
    };
    let of =
        |tag: &str, params: &[(&str, &str)]| format!("tag/{tag}/values?{}", query_string(params));
    for (path, values) in [
        (
            of("resource.service.name", &[("tag", "resource.service.name")]),
            listed("string", &["checkout", "payments", "worker"]),
        ),
        (
            of("resource.service.name", &[("q", "{status=error}")]),
            listed("string", &["payments"]),
        ),
        // The root of the nightly trace started before the last hour.
        (
            of("name", &[("limit", "5000")]),
            listed("string", &["POST /checkout", "charge", "poll", "refund"]),
        ),
        (
            of("name", &[("q", r#"{resource.service.name="payments"}"#)]),
            listed("string", &["charge", "refund"]),
        ),
        (
            of("name", &[("q", r#"{(status=ok || status=error)}"#)]),
            listed("string", &["charge", "refund"]),
        ),
    ] {
        let (answer, told) = ask(&path).await;
        assert_eq!(answer["tagValues"], values, "{path}");
        assert_eq!(told["attributeScopes"], "merged", "{path}");
        assert_eq!(told.get("truncated"), None, "{path}");
        assert_eq!(phases(&told).len(), 1, "{path}");
    }

    // A cut list says so, and a list as long as the limit is not cut.
    for (limit, count, truncated) in [("2", 2, true), ("4", 4, false)] {
        let (answer, told) = ask(&of("name", &[("limit", limit)])).await;
        assert_eq!(items(&answer["tagValues"], Value::clone).len(), count);
        assert_eq!(told["truncated"] == true, truncated, "{limit}");
    }

    for params in [vec![], vec![("q", "{status=error}")]] {
        let (answer, told) = ask(&of("status", &params)).await;
        assert_eq!(
            answer["tagValues"],
            listed("keyword", &["error", "ok", "unset"])
        );
        assert_eq!(told, merged, "no read, so no phase");
    }

    for tag in ["span.http.method", "service.name", ".x", "a%2Fb"] {
        let (answer, told) = ask(&of(tag, &[])).await;
        assert_eq!(answer["tagValues"], serde_json::json!([]), "{tag}");
        let note = told["note"].as_str().expect("a note");
        assert!(note.contains(&tag.replace("%2F", "/")), "{note}");
        assert_eq!(told.get("defaultWindow"), None, "{tag}");
    }

    for v1 in [
        "/tempo/api/search/tags",
        "/tempo/api/search/tag/name/values",
    ] {
        assert_eq!(get(&base, v1, None).await.status, 404, "{v1}");
    }
    running.shutdown().await.expect("graceful shutdown");
}

#[tokio::test]
async fn a_bad_search_or_tag_parameter_is_a_400_that_names_it() {
    let running = start(Arc::new(MemoryStore::new())).await;
    let base = format!("http://{}", running.http_addr);
    let search = "/tempo/api/search";
    let names = "/tempo/api/v2/search/tags";
    let values = "/tempo/api/v2/search/tag/name/values";
    for (route, query, named) in [
        (search, "timeout=1", "\"timeout\""),
        (search, "spanss=1", "\"spanss\""),
        (search, "q=%7B%7D&tags=a%3Db", "\"tags\""),
        (search, "q=%7B%7D&minDuration=1s", "\"minDuration\""),
        (search, "q=%7B%7D&maxDuration=1s", "\"maxDuration\""),
        (search, "q=%7B%7D&q=%7B%7D", "\"q\" is given more than once"),
        (search, "tags=a", "\"tags\": unsupported at byte 1"),
        (
            search,
            "minDuration=1",
            "\"minDuration\": unsupported at byte 1",
        ),
        (
            search,
            "maxDuration=soon",
            "\"maxDuration\": unsupported at byte 0",
        ),
        (search, "limit=1001", "from 1 to 1000"),
        (search, "limit=0", "\"limit\""),
        (search, "limit=-1", "\"limit\""),
        (search, "spss=0", "\"spss\""),
        (search, "spss=101", "from 1 to 100"),
        (search, "start=soon", "\"start\""),
        (search, "start=3&end=2", "\"start\""),
        (names, "limit=5001", "from 1 to 5000"),
        (names, "scope=span", "\"scope\""),
        (names, "q=%7B%7D", "\"q\""),
        (names, "end=soon", "\"end\""),
        (values, "limit=5001", "from 1 to 5000"),
        (values, "spss=3", "\"spss\""),
        (
            values,
            "tag=status",
            "\"tag\" is \"status\" but the path names \"name\"",
        ),
        (values, "start=3&end=2", "\"start\""),
    ] {
        let answer = get(&base, &format!("{route}?{query}"), None).await;
        assert_eq!(answer.status, 400, "{route}?{query}: {}", answer.text());
        let body = answer.json();
        assert_eq!(body["errorType"], "bad_data", "{route}?{query}");
        assert!(
            body["error"].as_str().is_some_and(|e| e.contains(named)),
            "{route}?{query}: {body}"
        );
    }
    // The caps themselves are accepted, and a tag outside the three still has
    // its `q` checked.
    for path in [
        format!("{search}?limit=1000&spss=100"),
        format!("{names}?limit=5000"),
        format!("{values}?limit=5000"),
    ] {
        assert_eq!(get(&base, &path, None).await.status, 200, "{path}");
    }
    // Another field's operator fails this field's value list.
    for q in [r#"{name!="a"}"#, r#"{name=~"a"}"#] {
        let query = query_string(&[("q", q)]);
        let path = format!("/tempo/api/v2/search/tag/resource.service.name/values?{query}");
        assert_eq!(get(&base, &path, None).await.status, 400, "{q}");
    }
    let path = "/tempo/api/v2/search/tag/span.a/values?q=%7Bkind%3D1%7D";
    assert_eq!(get(&base, path, None).await.status, 400);
    running.shutdown().await.expect("graceful shutdown");
}

/// A `trace_id` list at the limit cap is read whole, and a query with more
/// conditions than a statement may hold is refused, not cut.
#[tokio::test]
async fn a_thousand_traces_are_searched_and_an_oversized_query_is_refused() {
    let spans = (0..1_001u16)
        .map(|i| Sent {
            trace: numbered(i),
            span: 1,
            parent: None,
            service: "checkout",
            name: "tick",
            start_ms: i64::from(i),
            ms: 1,
            status: 0,
            attributes: Vec::new(),
        })
        .collect();
    let base_ns = searched_at();
    let running = start(published_store(&stored(spans, base_ns), now_ns()).await).await;
    let base = format!("http://{}", running.http_addr);
    let answer = search(&base, base_ns, &[("limit", "1000")]).await;
    let expected: Vec<String> = (1..1_001u16).rev().map(|i| hex(&numbered(i))).collect();
    assert_eq!(trace_ids(&answer), expected);
    assert!(
        items(&answer["traces"], |t| t["rootTraceName"] == "tick")
            .iter()
            .all(|r| *r)
    );

    let q = format!("{{{}}}", vec![r#".k="v""#; 400].join(" && "));
    let path = format!("/tempo/api/search?{}", query_string(&[("q", &q)]));
    let answer = get(&base, &path, None).await;
    assert_eq!(answer.status, 400, "{}", answer.text());
    running.shutdown().await.expect("graceful shutdown");
}

/// The later statements hold the filter and more, so a filter that fits the
/// first statement alone is refused before it runs, whatever the tenant holds.
///
/// FLIP, shown failing: `check_size` in search.rs not called plans the first
/// statement, which aborts a debug build's test thread on its stack.
#[tokio::test]
async fn a_query_too_large_for_a_later_read_is_refused_when_nothing_matches() {
    let running = start(Arc::new(MemoryStore::new())).await;
    let base = format!("http://{}", running.http_addr);
    // The second statement selects each distinct key as well.
    for (keys, status) in [(40, 200), (65, 400)] {
        let conditions: Vec<String> = (0..keys).map(|k| format!(".k{k}=\"v\"")).collect();
        let q = format!("{{{}}}", conditions.join(" && "));
        let path = format!("/tempo/api/search?{}", query_string(&[("q", &q)]));
        let answer = get(&base, &path, None).await;
        assert_eq!(answer.status, status, "{keys}: {}", answer.text());
    }
    running.shutdown().await.expect("graceful shutdown");
}

// ---------------------------------------------------------------------------
// Property: normalizer, then encoder
// ---------------------------------------------------------------------------

/// `spans` as rows of the `spans` table.
fn spans_batch(spans: &[NormalizedSpan]) -> RecordBatch {
    let schema = ravel_sql::spans_schema();
    let mut trace_ids = FixedSizeBinaryBuilder::new(16);
    let mut span_ids = FixedSizeBinaryBuilder::new(8);
    let mut parents = FixedSizeBinaryBuilder::new(8);
    let mut attrs = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for span in spans {
        trace_ids.append_value(span.trace_id).expect("16 bytes");
        span_ids.append_value(span.span_id).expect("8 bytes");
        match span.parent_span_id {
            Some(parent) => parents.append_value(parent).expect("8 bytes"),
            None => parents.append_null(),
        }
        for (key, value) in &span.attrs {
            attrs.keys().append_value(key);
            attrs.values().append_value(value);
        }
        attrs.append(true).expect("a map row");
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(trace_ids.finish()),
        Arc::new(span_ids.finish()),
        Arc::new(parents.finish()),
        Arc::new(StringArray::from_iter_values(spans.iter().map(|s| &s.name))),
        Arc::new(TimestampNanosecondArray::from_iter_values(
            spans.iter().map(|s| s.start_ts_ns),
        )),
        Arc::new(TimestampNanosecondArray::from_iter_values(
            spans.iter().map(|s| s.end_ts_ns),
        )),
        Arc::new(UInt8Array::from_iter_values(
            spans.iter().map(|s| s.status_code.to_u8()),
        )),
        Arc::new(StringArray::from_iter(
            spans.iter().map(|s| s.status_message.as_deref()),
        )),
        Arc::new(attrs.finish()),
        Arc::new(StringArray::from_iter(spans.iter().map(|s| {
            s.attrs
                .iter()
                .find(|(key, _)| key == "service.name")
                .map(|(_, value)| value.as_str())
        }))),
        Arc::new(Int64Array::from_iter_values(
            spans.iter().map(|s| s.end_ts_ns - s.start_ts_ns),
        )),
        new_null_array(schema.field(11).data_type(), spans.len()),
        new_null_array(schema.field(12).data_type(), spans.len()),
    ];
    RecordBatch::try_new(schema, columns).expect("a spans batch")
}

fn arb_value() -> impl Strategy<Value = Any> {
    prop_oneof![
        4 => "[a-c]{0,3}".prop_map(Any::StringValue),
        1 => any::<i64>().prop_map(Any::IntValue),
        1 => any::<bool>().prop_map(Any::BoolValue),
        1 => (-1e6f64..1e6).prop_map(Any::DoubleValue),
        1 => prop::collection::vec(any::<u8>(), 0..4).prop_map(Any::BytesValue),
        1 => prop::collection::vec("[a-c]{0,2}", 0..3)
            .prop_map(|v| array(&v.iter().map(String::as_str).collect::<Vec<_>>())),
    ]
}

/// Attributes over a small key pool, so sets collide with each other, with
/// the reserved keys and with the keys the placement rule moves.
fn arb_attrs() -> impl Strategy<Value = Vec<KeyValue>> {
    let key = prop::sample::select(vec![
        "a",
        "b",
        "service.name",
        "otel.scope.name",
        "otel.scope.version",
        "_kind",
        "_flags",
        "_events_raw",
    ]);
    prop::collection::vec((key, arb_value()).prop_map(|(k, v)| kv(k, v)), 0..5)
}

const PROPERTY_INGEST_NS: i64 = 1_798_596_771 * NS_PER_SEC;

fn arb_span() -> impl Strategy<Value = Span> {
    let event = (any::<u64>(), "[a-c]{0,3}", arb_attrs(), 0u32..3).prop_map(
        |(time_unix_nano, name, attributes, dropped_attributes_count)| Event {
            time_unix_nano,
            name,
            attributes,
            dropped_attributes_count,
        },
    );
    let link = (any::<[u8; 16]>(), any::<[u8; 8]>(), arb_attrs(), 0u32..3).prop_map(
        |(trace_id, span_id, attributes, flags)| Link {
            trace_id: trace_id.to_vec(),
            span_id: span_id.to_vec(),
            attributes,
            flags,
            ..Default::default()
        },
    );
    (
        // A 3-byte parent id is dropped at ingest.
        prop::sample::select(vec![vec![], vec![9; 8], vec![9; 3]]),
        ("[a-c]{0,3}", "[a-c]{0,3}"),
        (0u64..1_000_000, 0u64..1_000_000),
        (0i32..8, any::<u32>(), 0i32..4),
        prop::option::of("[a-c]{0,3}"),
        arb_attrs(),
        prop::collection::vec(event, 0..3),
        prop::collection::vec(link, 0..3),
    )
        .prop_map(
            |(
                parent_span_id,
                (name, trace_state),
                (before, length),
                (kind, flags, code),
                message,
                attributes,
                events,
                links,
            )| {
                let start = PROPERTY_INGEST_NS as u64 - before;
                Span {
                    trace_id: TRACE.to_vec(),
                    parent_span_id,
                    name,
                    trace_state,
                    start_time_unix_nano: start,
                    end_time_unix_nano: start + length,
                    kind,
                    flags,
                    status: message.map(|message| Status { code, message }),
                    attributes,
                    events,
                    links,
                    ..Default::default()
                }
            },
        )
}

fn arb_request() -> impl Strategy<Value = ExportTraceServiceRequest> {
    let scope = (
        prop::option::of(("[a-b]{0,1}", "[1-2]{0,1}", arb_attrs())),
        prop::collection::vec(arb_span(), 0..4),
    )
        .prop_map(|(scope, spans)| ScopeSpans {
            scope: scope.map(|(name, version, attributes)| InstrumentationScope {
                name,
                version,
                attributes,
                ..Default::default()
            }),
            spans,
            ..Default::default()
        });
    let resources = (arb_attrs(), prop::collection::vec(scope, 0..3))
        .prop_map(|(attributes, scopes)| resource(attributes, scopes));
    prop::collection::vec(resources, 0..4).prop_map(|mut resource_spans| {
        let spans = resource_spans
            .iter_mut()
            .flat_map(|rs| &mut rs.scope_spans)
            .flat_map(|ss| &mut ss.spans);
        for (index, span) in spans.enumerate() {
            span.span_id = (index as u64 + 1).to_be_bytes().to_vec();
        }
        ExportTraceServiceRequest { resource_spans }
    })
}

proptest! {
    /// Any request the normalizer admits reads back as its normalized spans
    /// under the placement rule, however its rows are cut into batches.
    #[test]
    fn encoded_spans_equal_the_normalized_spans_under_the_placement_rule(
        request in arb_request(),
        cut in 1usize..4,
    ) {
        let sent: usize = request
            .resource_spans
            .iter()
            .flat_map(|rs| &rs.scope_spans)
            .map(|ss| ss.spans.len())
            .sum();
        let spans = normalized(request, PROPERTY_INGEST_NS);
        prop_assert_eq!(spans.len(), sent, "every generated span is admitted");
        let whole = spans_batch(&spans);
        let batches: Vec<RecordBatch> = (0..spans.len())
            .step_by(cut)
            .map(|at| whole.slice(at, cut.min(spans.len() - at)))
            .collect();
        let trace = encode_trace(&batches).expect("ingest's own rows encode");
        prop_assert_eq!(flattened(&trace), placed(&spans));
    }
}
