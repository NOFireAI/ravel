//! The direct OTLP logs walker of issue #4978 against the row path it
//! replaces: per shard, every walked piece equals
//! `try_from_rows(normalize(prost))` both as a batch and as the encoded
//! object, the walker bails wherever the row path would change or refuse
//! the request, and the bench harness's checks fire.
#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "../benches/common/logs_ingest_cpu.rs"]
#[allow(dead_code)]
mod logs_ingest_cpu;

#[path = "../benches/common/logs_direct_proto.rs"]
#[allow(dead_code)]
mod logs_direct_proto;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use logs_direct_proto::{
    Arm, ArmInput, Bail, GzRefusal, GzWalkError, MAX_INFLATED_BODY_BYTES, WalkConfig, WalkOrder,
    Walked, bench_identity, checks, encode, flush_rlog_config, gzip_body, gzip_trailer_size,
    merge_writer_order, run_arm, walk_chunks, walk_chunks_ordered, walk_gzip_chunked,
    walk_gzip_contiguous, walk_request, walk_request_ordered,
};
use logs_ingest_cpu::{Fixture, FixtureBuilds, FixtureConfig, TENANT, now_ns};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message as _;
use ravel_commit::keys::parse_data_key;
use ravel_ingest::{IngestConfig, LogIngestRouter, PendingAckBudget, SystemClock, WriteMode};
use ravel_ipcrypt::rules::TenantRules;
use ravel_logseg::ColumnarLogBatch;
use ravel_logseg::{AttrValue, LogStreamId, ObjectIdentity, stream_attrs_bytes};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_otlp::NormalizedLogRecord;
use ravel_otlp::{LogIngestLimits, normalize_logs_projected, project_log_resolved_label_bytes};
use ravel_server::ipcrypt::IpcryptPolicy;
use ravel_types::logstream::log_stream_id_from_preimage;
use ravel_types::{TenantId, shard_for_log};

const SHARDS: u32 = 4;
const SECOND: i64 = 1_000_000_000;

fn rules() -> Arc<TenantRules> {
    IpcryptPolicy::disabled()
        .rules_for(&TenantId::new(TENANT))
        .unwrap()
}

fn walk_config(ingest_ts_ns: i64) -> WalkConfig {
    WalkConfig {
        limits: LogIngestLimits::default(),
        ingest_ts_ns,
        shards: SHARDS,
    }
}

/// The row path's per-shard batches and projection total, or why the row
/// path would not store the request unchanged.
struct RowPath {
    batches: Vec<Option<ColumnarLogBatch>>,
    projected: usize,
    lines: usize,
}

fn row_path(body: &[u8], cfg: &WalkConfig, rules: &TenantRules) -> Result<RowPath, String> {
    let req = ExportLogsServiceRequest::decode(body).map_err(|e| format!("prost: {e}"))?;
    let projected = project_log_resolved_label_bytes(&req, &cfg.limits, rules);
    let out = normalize_logs_projected(req, &cfg.limits, rules, cfg.ingest_ts_ns, projected);
    if !out.rejected.is_empty() {
        return Err(format!("normalize rejected {:?}", out.rejected));
    }
    if out.body_conversions != 0 {
        return Err("normalize converted a body".to_string());
    }
    let lines = out.records.len();
    let mut groups: Vec<Vec<_>> = (0..cfg.shards).map(|_| Vec::new()).collect();
    for r in out.records {
        groups[shard_for_log(&r.stream_id, cfg.shards) as usize].push(r);
    }
    let batches = groups
        .iter()
        .map(|g| (!g.is_empty()).then(|| ColumnarLogBatch::try_from_rows(g).unwrap()))
        .collect();
    Ok(RowPath {
        batches,
        projected: projected.get(),
        lines,
    })
}

/// Walks `body` and asserts every piece equals the row path's batch for its
/// shard, as a batch and as the encoded object, and the projection and line
/// totals agree. Returns the number of non-empty pieces.
fn assert_walk_equals_row_path(body: &[u8], cfg: &WalkConfig, what: &str) -> usize {
    let rules = rules();
    let row = row_path(body, cfg, &rules).unwrap_or_else(|e| panic!("{what}: row path: {e}"));
    let walked = walk_request(body, cfg).unwrap_or_else(|b| panic!("{what}: walker bailed {b:?}"));
    assert_eq!(walked.projected, row.projected, "{what}: projection");
    assert_eq!(walked.lines, row.lines, "{what}: lines");
    let rlog = flush_rlog_config();
    let mut pieces = 0;
    for (shard, (piece, batch)) in walked.pieces.into_iter().zip(row.batches).enumerate() {
        let Some(batch) = batch else {
            assert_eq!(
                piece.num_rows, 0,
                "{what}: shard {shard} rows the row path has not"
            );
            continue;
        };
        assert_eq!(piece, batch, "{what}: shard {shard} batch");
        let a = encode(&rlog, shard as u32, 0, [piece]).unwrap();
        let b = encode(&rlog, shard as u32, 0, [batch]).unwrap();
        assert!(a == b, "{what}: shard {shard} object bytes differ");
        pieces += 1;
    }
    pieces
}

fn small_fixture(lines: usize) -> (Fixture, FixtureConfig) {
    let mut config = FixtureConfig::cluster_shape(0x4978, lines, 0);
    config.base_ts_ns = now_ns() - config.ts_span_ns - 10 * 60 * SECOND;
    let fixture = Fixture::build(&config, &FixtureBuilds::default()).unwrap();
    (fixture, config)
}

#[test]
fn every_fixture_request_walks_to_the_row_path_batches() {
    let (fixture, _) = small_fixture(6_000);
    let cfg = walk_config(now_ns());
    let mut pieces = 0;
    for (i, body) in fixture.bodies.iter().enumerate() {
        pieces += assert_walk_equals_row_path(body, &cfg, &format!("fixture request {i}"));
    }
    assert_eq!(pieces, fixture.bodies.len() * SHARDS as usize);
}

fn kv(key: &str, value: any_value::Value) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue { value: Some(value) }),
        ..Default::default()
    }
}

fn s(key: &str, v: &str) -> KeyValue {
    kv(key, any_value::Value::StringValue(v.to_string()))
}

fn i(key: &str, v: i64) -> KeyValue {
    kv(key, any_value::Value::IntValue(v))
}

fn d(key: &str, v: f64) -> KeyValue {
    kv(key, any_value::Value::DoubleValue(v))
}

fn b(key: &str, v: bool) -> KeyValue {
    kv(key, any_value::Value::BoolValue(v))
}

fn record(ts_ns: i64, body: &str, attributes: Vec<KeyValue>) -> LogRecord {
    LogRecord {
        time_unix_nano: ts_ns as u64,
        severity_number: 9,
        severity_text: "INFO".to_string(),
        body: Some(AnyValue {
            value: Some(any_value::Value::StringValue(body.to_string())),
        }),
        attributes,
        ..Default::default()
    }
}

fn scope_logs(scope: Option<InstrumentationScope>, log_records: Vec<LogRecord>) -> ScopeLogs {
    ScopeLogs {
        scope,
        log_records,
        ..Default::default()
    }
}

fn resource_logs(attributes: Vec<KeyValue>, scope_logs: Vec<ScopeLogs>) -> ResourceLogs {
    ResourceLogs {
        resource: Some(Resource {
            attributes,
            ..Default::default()
        }),
        scope_logs,
        ..Default::default()
    }
}

fn request(resource_logs: Vec<ResourceLogs>) -> Vec<u8> {
    ExportLogsServiceRequest { resource_logs }.encode_to_vec()
}

fn scope(name: &str, version: &str, attributes: Vec<KeyValue>) -> InstrumentationScope {
    InstrumentationScope {
        name: name.to_string(),
        version: version.to_string(),
        attributes,
        ..Default::default()
    }
}

/// Hand-built requests, each covering a shape the fixture does not.
fn generated(ts: i64) -> Vec<(&'static str, Vec<u8>)> {
    let host = |n: usize| {
        vec![
            s("host.name", &format!("host-{n}")),
            s("service.name", "api"),
        ]
    };
    let mut cases = Vec::new();

    let mut dup = record(
        ts,
        "duplicate keys",
        vec![s("k", "first"), s("k", "second")],
    );
    dup.attributes.push(i("k", 7));
    dup.attributes.push(i("k", 8));
    dup.attributes.push(s("other", "x"));
    dup.attributes.push(s("k", "third"));
    cases.push((
        "duplicate keys in one record",
        request(vec![resource_logs(
            host(1),
            vec![scope_logs(
                None,
                vec![
                    record(ts, "before", vec![s("k", "a")]),
                    dup,
                    record(ts + 1, "after", vec![i("k", 1), s("k", "b")]),
                ],
            )],
        )]),
    ));

    cases.push((
        "attribute absent from some records",
        request(vec![resource_logs(
            host(2),
            vec![scope_logs(
                None,
                vec![
                    record(ts, "has a", vec![s("a", "1"), s("b", "1")]),
                    record(ts + 1, "lacks a", vec![s("b", "2")]),
                    record(ts + 2, "lacks both", vec![]),
                    record(ts + 3, "a only, reordered", vec![s("c", "3"), s("a", "3")]),
                ],
            )],
        )]),
    ));

    let mut empty = record(ts, "", vec![s("", ""), s("e", "")]);
    empty.severity_text = String::new();
    cases.push((
        "empty strings",
        request(vec![resource_logs(
            vec![s("host.name", ""), s("", "empty key")],
            vec![scope_logs(
                Some(scope("", "", vec![s("", "")])),
                vec![empty],
            )],
        )]),
    ));

    let mut typed = record(
        ts,
        "every value type",
        vec![
            s("str", "v"),
            i("int", -1),
            i("int.min", i64::MIN),
            i("int.max", i64::MAX),
            d("f64", 1.5),
            d("f64.nan", f64::from_bits(0x7ff8_0000_0000_0abc)),
            d("f64.negzero", -0.0),
            b("bool.t", true),
            b("bool.f", false),
        ],
    );
    typed.trace_id = vec![0xab; 16];
    typed.span_id = vec![0xcd; 8];
    typed.flags = 0x0102_0304;
    typed.observed_time_unix_nano = (ts + 5) as u64;
    typed.event_name = "evt".to_string();
    typed.dropped_attributes_count = 3;
    let mut untimed = record(0, "time from ingest", vec![i("str", 3), s("int", "x")]);
    untimed.severity_number = 0;
    cases.push((
        "every value type",
        request(vec![resource_logs(
            vec![
                s("host.name", "typed"),
                i("res.int", -42),
                d("res.f64", 2.25),
                b("res.bool", true),
            ],
            vec![scope_logs(
                Some(scope(
                    "lib",
                    "1.0",
                    vec![i("sc.int", 9), b("sc.bool", false)],
                )),
                vec![typed, untimed],
            )],
        )]),
    ));

    cases.push((
        "several scopes per resource",
        request(vec![resource_logs(
            host(3),
            vec![
                scope_logs(
                    Some(scope("a", "1", vec![s("x", "1")])),
                    vec![record(ts, "a", vec![s("r", "1")])],
                ),
                scope_logs(None, vec![record(ts, "none", vec![s("r", "2")])]),
                scope_logs(
                    Some(scope("b", "", vec![])),
                    vec![record(ts, "b", vec![i("r", 3)])],
                ),
                scope_logs(
                    Some(scope("a", "1", vec![s("x", "1")])),
                    vec![record(ts, "a again", vec![])],
                ),
            ],
        )]),
    ));

    cases.push((
        "one record per stream",
        request(
            (0..40)
                .map(|n| {
                    resource_logs(
                        host(100 + n),
                        vec![scope_logs(
                            None,
                            vec![record(ts + n as i64, "one", vec![s("n", &n.to_string())])],
                        )],
                    )
                })
                .collect(),
        ),
    ));

    cases.push((
        "many records per stream, the stream repeated across ResourceLogs",
        request(
            (0..6)
                .map(|n| {
                    resource_logs(
                        host(n % 2),
                        vec![scope_logs(
                            None,
                            (0..50)
                                .map(|r| {
                                    let mut attrs =
                                        vec![s("seq", &r.to_string()), i("n", n as i64)];
                                    if r % 3 == 0 {
                                        attrs.push(d("ratio", r as f64 / 7.0));
                                    }
                                    if r % 5 == 0 {
                                        attrs.push(s("seq", "dup"));
                                    }
                                    record(ts + r, "many", attrs)
                                })
                                .collect(),
                        )],
                    )
                })
                .collect(),
        ),
    ));
    cases
}

#[test]
fn generated_requests_walk_to_the_row_path_batches() {
    let ingest = now_ns();
    let cfg = walk_config(ingest);
    for (what, body) in generated(ingest - 60 * SECOND) {
        let pieces = assert_walk_equals_row_path(&body, &cfg, what);
        assert!(pieces > 0, "{what}: no piece");
    }
}

#[test]
fn duplicate_keys_land_in_residuals_in_wire_order() {
    let ingest = now_ns();
    let cfg = walk_config(ingest);
    let (_, body) = generated(ingest - SECOND).into_iter().next().unwrap();
    let walked = walk_request(&body, &cfg).unwrap();
    let piece = walked.pieces.iter().find(|p| p.num_rows > 0).unwrap();
    let residual: Vec<_> = piece.residual_attrs[1]
        .iter()
        .map(|(k, v)| (k.as_str(), format!("{v:?}")))
        .collect();
    assert_eq!(residual.len(), 3, "{residual:?}");
    assert_eq!(residual[0].0, "k");
    assert!(residual[0].1.contains("second"), "{residual:?}");
    assert!(residual[2].1.contains("third"), "{residual:?}");
}

fn bail_of(body: &[u8], cfg: &WalkConfig) -> Bail {
    match walk_request(body, cfg) {
        Ok(_) => panic!("walker accepted"),
        Err(b) => b,
    }
}

#[test]
fn walker_bails_where_the_row_path_changes_or_refuses_the_request() {
    let ingest = now_ns();
    let ts = ingest - SECOND;
    let cfg = walk_config(ingest);
    let one = |r: LogRecord| {
        request(vec![resource_logs(
            vec![s("host.name", "h")],
            vec![scope_logs(None, vec![r])],
        )])
    };
    let mut body_int = record(ts, "", vec![]);
    body_int.body = Some(AnyValue {
        value: Some(any_value::Value::IntValue(1)),
    });
    let mut body_none = record(ts, "", vec![]);
    body_none.body = None;
    let mut bad_trace = record(ts, "x", vec![]);
    bad_trace.trace_id = vec![1; 15];
    let mut bad_span = record(ts, "x", vec![]);
    bad_span.span_id = vec![1; 9];
    let mut bad_sev = record(ts, "x", vec![]);
    bad_sev.severity_number = 256;
    let array = kv(
        "a",
        any_value::Value::ArrayValue(ArrayValue { values: vec![] }),
    );
    let kvlist = kv(
        "a",
        any_value::Value::KvlistValue(KeyValueList { values: vec![] }),
    );
    let bytes = kv("a", any_value::Value::BytesValue(vec![1]));
    let no_value = KeyValue {
        key: "a".to_string(),
        value: None,
        ..Default::default()
    };
    let long_key = s(&"k".repeat(257), "v");
    let long_value = s("k", &"v".repeat(8_193));
    let cases: Vec<(&str, Vec<u8>, Bail)> = vec![
        (
            "array attribute",
            one(record(ts, "x", vec![array])),
            Bail::UnsupportedValue("array"),
        ),
        (
            "kvlist attribute",
            one(record(ts, "x", vec![kvlist])),
            Bail::UnsupportedValue("kvlist"),
        ),
        (
            "bytes attribute",
            one(record(ts, "x", vec![bytes])),
            Bail::UnsupportedValue("bytes"),
        ),
        (
            "attribute with no value",
            one(record(ts, "x", vec![no_value])),
            Bail::MissingValue,
        ),
        ("int body", one(body_int), Bail::NonStringBody),
        ("absent body", one(body_none), Bail::NonStringBody),
        (
            "15-byte trace id",
            one(bad_trace),
            Bail::IdLength("trace_id"),
        ),
        ("9-byte span id", one(bad_span), Bail::IdLength("span_id")),
        ("severity 256", one(bad_sev), Bail::Severity),
        (
            "event 10 days old",
            one(record(ingest - 10 * 86_400 * SECOND, "x", vec![])),
            Bail::Timestamp,
        ),
        (
            "257-byte key",
            one(record(ts, "x", vec![long_key])),
            Bail::Limit("attribute key length"),
        ),
        (
            "8193-byte value",
            one(record(ts, "x", vec![long_value])),
            Bail::Limit("attribute value length"),
        ),
        (
            "65537-byte body",
            one(record(ts, &"b".repeat(65_537), vec![])),
            Bail::Limit("body length"),
        ),
        (
            "129 record attributes",
            one(record(
                ts,
                "x",
                (0..129).map(|n| s(&format!("a{n}"), "v")).collect(),
            )),
            Bail::Limit("attributes per record"),
        ),
        (
            "ScopeLogs with no records",
            request(vec![resource_logs(
                vec![],
                vec![
                    scope_logs(None, vec![record(ts, "x", vec![])]),
                    scope_logs(None, vec![]),
                ],
            )]),
            Bail::EmptyGroup,
        ),
        (
            "ResourceLogs with no scopes",
            request(vec![resource_logs(vec![], vec![])]),
            Bail::EmptyGroup,
        ),
    ];
    let rules = rules();
    let mut row_path_stores = Vec::new();
    for (what, body, want) in cases {
        assert_eq!(bail_of(&body, &cfg), want, "{what}");
        if row_path(&body, &cfg, &rules).is_ok() {
            row_path_stores.push(what);
        }
    }
    // The row path rejects or counts a conversion for every other case.
    // These it stores with neither: an attribute kind the walker builds no
    // column for, a value it converts silently (a scalar or absent body to
    // text, a wrong-length id to none, an out-of-range severity to 0), or a
    // group it only charges.
    assert_eq!(
        row_path_stores,
        [
            "array attribute",
            "kvlist attribute",
            "bytes attribute",
            "int body",
            "absent body",
            "15-byte trace id",
            "9-byte span id",
            "severity 256",
            "ScopeLogs with no records",
            "ResourceLogs with no scopes",
        ]
    );
}

/// A placeholder that occurs once in an encoded request, at the field named.
const MARK: &str = "\u{1}MARKER\u{1}";

fn with_invalid_utf8(body: &[u8]) -> Vec<u8> {
    let at = body
        .windows(MARK.len())
        .position(|w| w == MARK.as_bytes())
        .expect("placeholder present");
    let mut out = body.to_vec();
    out[at + 1] = 0xff;
    out
}

#[test]
fn walker_bails_on_invalid_utf8_in_every_string_field_prost_validates() {
    let ingest = now_ns();
    let ts = ingest - SECOND;
    let cfg = walk_config(ingest);
    let base = || record(ts, "body", vec![s("k", "v")]);
    let one = |res: Vec<KeyValue>, sc: Option<InstrumentationScope>, r: LogRecord| {
        request(vec![resource_logs(res, vec![scope_logs(sc, vec![r])])])
    };
    let mut sev = base();
    sev.severity_text = MARK.to_string();
    let mut event = base();
    event.event_name = MARK.to_string();
    let mut rl_schema = resource_logs(vec![], vec![scope_logs(None, vec![base()])]);
    rl_schema.schema_url = MARK.to_string();
    let mut sl = scope_logs(None, vec![base()]);
    sl.schema_url = MARK.to_string();
    let cases: Vec<(&str, Vec<u8>, &str)> = vec![
        (
            "LogRecord.severity_text",
            one(vec![], None, sev),
            "LogRecord.severity_text",
        ),
        (
            "LogRecord.event_name",
            one(vec![], None, event),
            "LogRecord.event_name",
        ),
        (
            "LogRecord.body",
            one(vec![], None, record(ts, MARK, vec![])),
            "AnyValue.string_value",
        ),
        (
            "record attribute key",
            one(vec![], None, record(ts, "b", vec![s(MARK, "v")])),
            "KeyValue.key",
        ),
        (
            "record attribute value",
            one(vec![], None, record(ts, "b", vec![s("k", MARK)])),
            "AnyValue.string_value",
        ),
        (
            "resource attribute key",
            one(vec![s(MARK, "v")], None, base()),
            "KeyValue.key",
        ),
        (
            "resource attribute value",
            one(vec![s("k", MARK)], None, base()),
            "AnyValue.string_value",
        ),
        (
            "scope name",
            one(vec![], Some(scope(MARK, "", vec![])), base()),
            "InstrumentationScope.name",
        ),
        (
            "scope version",
            one(vec![], Some(scope("", MARK, vec![])), base()),
            "InstrumentationScope.version",
        ),
        (
            "scope attribute value",
            one(vec![], Some(scope("", "", vec![s("k", MARK)])), base()),
            "AnyValue.string_value",
        ),
        (
            "ResourceLogs.schema_url",
            request(vec![rl_schema]),
            "ResourceLogs.schema_url",
        ),
        (
            "ScopeLogs.schema_url",
            request(vec![resource_logs(vec![], vec![sl])]),
            "ScopeLogs.schema_url",
        ),
    ];
    for (what, valid, field) in cases {
        assert!(
            walk_request(&valid, &cfg).is_ok(),
            "{what}: valid form bailed"
        );
        let invalid = with_invalid_utf8(&valid);
        assert!(
            ExportLogsServiceRequest::decode(&invalid[..]).is_err(),
            "{what}: prost accepted"
        );
        assert_eq!(bail_of(&invalid, &cfg), Bail::InvalidUtf8(field), "{what}");
    }
}

/// The small request the mutation tests truncate and flip.
fn mutation_body(ts: i64) -> Vec<u8> {
    let mut r1 = record(ts, "hello", vec![s("a", "x"), i("n", 300), b("t", true)]);
    r1.trace_id = vec![7; 16];
    let r2 = record(ts + 1, "w", vec![d("f", 0.5), s("a", "y")]);
    request(vec![resource_logs(
        vec![s("host.name", "h1")],
        vec![scope_logs(Some(scope("lib", "2", vec![])), vec![r1, r2])],
    )])
}

/// Every truncation and three bit flips at every offset of one small
/// request: the walker bails, or prost accepts and the row path stores the
/// same batches.
#[test]
fn mutated_requests_bail_or_equal_the_row_path() {
    let ingest = now_ns();
    let cfg = walk_config(ingest);
    let body = mutation_body(ingest - SECOND);
    let rules = rules();
    let (mut accepted, mut bailed, mut stricter) = (0usize, 0usize, 0usize);
    let mut check = |mutated: &[u8], what: String| match walk_request(mutated, &cfg) {
        Err(_) => {
            bailed += 1;
            if row_path(mutated, &cfg, &rules).is_ok() {
                stricter += 1;
            }
        }
        Ok(_) => {
            assert!(
                row_path(mutated, &cfg, &rules).is_ok(),
                "{what}: walker accepted what the row path does not store unchanged"
            );
            assert_walk_equals_row_path(mutated, &cfg, &what);
            accepted += 1;
        }
    };
    for len in 0..body.len() {
        check(&body[..len], format!("truncated to {len}"));
    }
    for at in 0..body.len() {
        for mask in [0x01u8, 0x80, 0xff] {
            let mut m = body.clone();
            m[at] ^= mask;
            check(&m, format!("byte {at} xor {mask:#04x}"));
        }
    }
    println!(
        "{} mutations: {accepted} walked equal, {bailed} bailed ({stricter} the row path stores unchanged)",
        body.len() * 4
    );
    assert!(accepted > body.len() / 2, "accepted {accepted}");
    assert!(bailed > body.len(), "bailed {bailed}");
}

fn gzip_all(fixture: &Fixture) -> Vec<Bytes> {
    fixture
        .bodies
        .iter()
        .map(|b| gzip_body(b).unwrap())
        .collect()
}

fn harness_input<'a>(
    fixture: &'a Fixture,
    gz_bodies: &'a [Bytes],
    rules: &'a TenantRules,
) -> ArmInput<'a> {
    ArmInput {
        bodies: &fixture.bodies,
        gz_bodies,
        lines: &fixture.lines,
        requests_per_object: 2,
        walk: walk_config(now_ns()),
        rules,
        identity: &bench_identity,
    }
}

/// `arm`'s position in [`Arm::ALL`], which is its run's index here.
fn at(arm: Arm) -> usize {
    Arm::ALL.iter().position(|&a| a == arm).unwrap()
}

#[test]
fn harness_arms_write_byte_equal_objects_and_pass_every_check() {
    let (fixture, _) = small_fixture(8_000);
    let rules = rules();
    let gz = gzip_all(&fixture);
    let input = harness_input(&fixture, &gz, &rules);
    let builds = FixtureBuilds::default();
    let runs: Vec<_> = Arm::ALL
        .iter()
        .map(|&arm| run_arm(arm, &input, &builds, &mut |_| {}).unwrap())
        .collect();
    let results = checks(&runs).unwrap();
    assert_eq!(results.len(), 6);
    for c in &results {
        assert!(c.pass, "{}: {}", c.name, c.detail);
    }
    assert_eq!(
        runs[0].objects.iter().flatten().count(),
        2 * SHARDS as usize
    );
    let raw: u64 = fixture.bodies.iter().map(|b| b.len() as u64).sum();
    for run in &runs {
        assert_eq!(run.lines_sent, 8_000);
        assert!(run.stages.whole >= run.stages.staged(), "{:?}", run.arm);
        if run.arm.gzip() {
            assert!(run.stages.inflate > 0, "{:?}", run.arm);
            assert_eq!(run.inflated_bytes, raw, "{:?}", run.arm);
        } else {
            assert_eq!(run.stages.inflate, 0, "{:?}", run.arm);
            assert_eq!(run.inflated_bytes, 0, "{:?}", run.arm);
        }
    }
}

/// The objects main's logs flush writes for `fixture`'s requests, by shard:
/// the requests' normalized records written buffered through a
/// `LogIngestRouter` over a `MemoryStore`, flushed once, and read back, with
/// the identity each object was written under.
fn flush_objects(
    fixture: &Fixture,
    cfg: &WalkConfig,
    rules: &TenantRules,
) -> Vec<(ObjectIdentity, Vec<u8>)> {
    let mut config = IngestConfig {
        shard_count: cfg.shards,
        ..IngestConfig::default()
    };
    config.max_flush_delay = Duration::from_secs(600);
    config.max_flush_delay_idle = Duration::from_secs(600);
    config.target_bytes = 1 << 30;
    config.validate().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = LogIngestRouter::new(
            config,
            store.clone(),
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        );
        for body in &fixture.bodies {
            let req = ExportLogsServiceRequest::decode(&body[..]).unwrap();
            let projected = project_log_resolved_label_bytes(&req, &cfg.limits, rules);
            let out =
                normalize_logs_projected(req, &cfg.limits, rules, cfg.ingest_ts_ns, projected);
            assert!(out.rejected.is_empty() && out.body_conversions == 0);
            router
                .write(
                    TenantId::new(TENANT),
                    out.records,
                    WriteMode::Buffered,
                    Duration::from_secs(30),
                )
                .await
                .unwrap();
        }
        router.flush_all().await;
        let mut objects = Vec::new();
        for meta in ravel_object_store::list_all(store.as_ref(), "t/")
            .await
            .unwrap()
        {
            let Ok(key) = parse_data_key(&meta.key) else {
                continue;
            };
            let bytes = store
                .get(&meta.key, GetRange::Full)
                .await
                .unwrap()
                .data
                .to_vec();
            let identity = ObjectIdentity {
                tenant_hash: key.tenant_hash.0,
                shard: key.shard,
                writer_id: key.writer_id.into_bytes(),
                writer_epoch: key.epoch,
                writer_seq: key.seq,
            };
            objects.push((identity, bytes));
        }
        objects.sort_by_key(|(id, _)| id.shard);
        objects
    })
}

/// Arm R writes, byte for byte, the objects main's logs flush writes for the
/// same requests: the flush's stream check, its writer-order sort before
/// `try_from_rows`, and its writer, for a tenant with no indexed field,
/// typed attribute column or clustering key.
#[test]
fn arm_r_writes_the_objects_the_logs_flush_writes() {
    let (fixture, _) = small_fixture(8_000);
    let rules = rules();
    let gz = gzip_all(&fixture);
    let mut input = harness_input(&fixture, &gz, &rules);
    input.requests_per_object = fixture.bodies.len();
    let flushed = flush_objects(&fixture, &input.walk, &rules);
    assert_eq!(flushed.len(), SHARDS as usize, "one object per shard");
    for (shard, (id, _)) in flushed.iter().enumerate() {
        assert_eq!(id.shard, shard as u32);
    }
    let identities: Vec<ObjectIdentity> = flushed.iter().map(|(id, _)| *id).collect();
    let identity = |shard: u32, window: usize| {
        assert_eq!(window, 0);
        identities[shard as usize]
    };
    input.identity = &identity;
    let builds = FixtureBuilds::default();
    for arm in Arm::ALL.into_iter().filter(|a| !a.gzip()) {
        let run = run_arm(arm, &input, &builds, &mut |_| {}).unwrap();
        assert_eq!(run.objects.len(), SHARDS as usize);
        for (shard, (object, (_, want))) in run.objects.iter().zip(&flushed).enumerate() {
            let object = object.as_ref().unwrap();
            assert!(
                object == want,
                "{}: shard {shard} object differs from the flush's ({} and {} bytes)",
                arm.name(),
                object.len(),
                want.len()
            );
        }
    }
}

/// The row path's per-shard records of `body`, in arrival order.
fn row_records(body: &[u8], cfg: &WalkConfig) -> Vec<Vec<NormalizedLogRecord>> {
    let rules = rules();
    let req = ExportLogsServiceRequest::decode(body).unwrap();
    let projected = project_log_resolved_label_bytes(&req, &cfg.limits, &rules);
    let out = normalize_logs_projected(req, &cfg.limits, &rules, cfg.ingest_ts_ns, projected);
    let mut groups: Vec<Vec<_>> = (0..cfg.shards).map(|_| Vec::new()).collect();
    for r in out.records {
        groups[shard_for_log(&r.stream_id, cfg.shards) as usize].push(r);
    }
    groups
}

/// Asserts the stream-id-ordered walk of `body` gives, per shard, the row
/// path's batch over the records stably sorted by stream id, contiguous and
/// in chunks of `chunk` bytes alike. Returns how many pieces held more than
/// one stream.
fn assert_sorted_walk(body: &[u8], cfg: &WalkConfig, chunk: usize, what: &str) -> usize {
    let walked = walk_request_ordered(body, cfg, WalkOrder::StreamId)
        .unwrap_or_else(|b| panic!("{what}: sorted walk bailed {b:?}"));
    let unsorted = walk_request(body, cfg).unwrap();
    assert_eq!(walked.projected, unsorted.projected, "{what}: projection");
    assert_eq!(walked.lines, unsorted.lines, "{what}: lines");
    let mut multi = 0;
    for (shard, (piece, mut records)) in
        walked.pieces.iter().zip(row_records(body, cfg)).enumerate()
    {
        records.sort_by_key(|r| r.stream_id);
        if records.is_empty() {
            assert_eq!(piece.num_rows, 0, "{what}: shard {shard}");
            continue;
        }
        let want = ColumnarLogBatch::try_from_rows(&records).unwrap();
        assert_eq!(piece, &want, "{what}: shard {shard} sorted batch");
        multi += usize::from(piece.stream_ids.len() > 1);
    }
    let chunked = walk_chunks_ordered(&split(body, chunk), cfg, WalkOrder::StreamId);
    assert_same_walk(
        chunked,
        &Ok(walked),
        &format!("{what} in chunks of {chunk}"),
    );
    multi
}

#[test]
fn sorted_walks_equal_the_row_path_over_stream_sorted_records() {
    let (fixture, config) = small_fixture(6_000);
    let cfg = walk_config(now_ns());
    let mut multi = 0;
    for (i, body) in fixture.bodies.iter().enumerate() {
        multi += assert_sorted_walk(body, &cfg, 4_096, &format!("fixture request {i}"));
    }
    assert!(
        multi >= fixture.bodies.len() * (config.shards as usize - 1),
        "{multi} multi-stream pieces"
    );
    let gen_cfg = walk_config(now_ns());
    for (name, body) in generated(now_ns()) {
        for chunk in [1, 7, 64] {
            assert_sorted_walk(&body, &gen_cfg, chunk, name);
        }
    }
}

/// A request whose two resources each hold two scopes, written in descending
/// stream-id order, with one stream sent twice: the sorted walk visits the
/// four scopes in ascending stream-id order, the repeated stream's two
/// scopes in wire order.
#[test]
fn sorted_walk_reorders_scopes_and_keeps_wire_order_within_a_stream() {
    let ts = now_ns();
    let cfg = WalkConfig {
        shards: 1,
        ..walk_config(ts)
    };
    let scopes = ["a", "b", "c"].map(|n| scope(n, "1", vec![]));
    let mut entries: Vec<(LogStreamId, InstrumentationScope)> = scopes
        .iter()
        .map(|sc| {
            let res = vec![(String::from("service.name"), AttrValue::Str("svc".into()))];
            let pre = stream_attrs_bytes(&res, &sc.name, &sc.version, &[]);
            (log_stream_id_from_preimage(&pre), sc.clone())
        })
        .collect();
    entries.sort_by_key(|(id, _)| std::cmp::Reverse(*id));
    let (hi, mid, lo) = (&entries[0].1, &entries[1].1, &entries[2].1);
    let body = request(vec![
        resource_logs(
            vec![s("service.name", "svc")],
            vec![
                scope_logs(Some(hi.clone()), vec![record(ts, "hi", vec![])]),
                scope_logs(Some(lo.clone()), vec![record(ts, "lo first", vec![])]),
            ],
        ),
        resource_logs(
            vec![s("service.name", "svc")],
            vec![
                scope_logs(Some(mid.clone()), vec![record(ts, "mid", vec![])]),
                scope_logs(Some(lo.clone()), vec![record(ts, "lo second", vec![])]),
            ],
        ),
    ]);
    let bodies = |w: &Walked| -> Vec<String> {
        let p = &w.pieces[0];
        (0..p.num_rows)
            .map(|r| String::from_utf8(p.body.get(r).to_vec()).unwrap())
            .collect()
    };
    let wire = walk_request(&body, &cfg).unwrap();
    assert_eq!(bodies(&wire), ["hi", "lo first", "mid", "lo second"]);
    let sorted = walk_request_ordered(&body, &cfg, WalkOrder::StreamId).unwrap();
    assert_eq!(bodies(&sorted), ["lo first", "lo second", "mid", "hi"]);
    let chunked = walk_chunks_ordered(&split(&body, 3), &cfg, WalkOrder::StreamId).unwrap();
    assert_eq!(bodies(&chunked), ["lo first", "lo second", "mid", "hi"]);
}

#[test]
fn mutated_requests_walk_sorted_as_they_walk_in_wire_order() {
    let ts = now_ns();
    let cfg = walk_config(ts);
    let body = mutation_body(ts);
    let mut accepted = 0;
    for len in 0..body.len() {
        let cut = &body[..len];
        let wire = walk_request(cut, &cfg);
        let sorted = walk_request_ordered(cut, &cfg, WalkOrder::StreamId);
        assert_eq!(wire.is_ok(), sorted.is_ok(), "truncated to {len}");
        if sorted.is_ok() {
            accepted += 1;
            assert_sorted_walk(cut, &cfg, 5, &format!("truncated to {len}"));
        }
    }
    for at in 0..body.len() {
        for bit in [0x01u8, 0x40, 0x80] {
            let mut m = body.clone();
            m[at] ^= bit;
            let wire = walk_request(&m, &cfg);
            let sorted = walk_request_ordered(&m, &cfg, WalkOrder::StreamId);
            assert_eq!(wire.is_ok(), sorted.is_ok(), "byte {at} xor {bit:#x}");
            if sorted.is_ok() {
                accepted += 1;
                assert_sorted_walk(&m, &cfg, 5, &format!("byte {at} xor {bit:#x}"));
            }
        }
    }
    assert!(accepted > body.len(), "accepted {accepted}");
}

/// D-1-wo's merge holds the window's rows in the writer's order: the row
/// path's `try_from_rows` over the window's records sorted by stream id,
/// then timestamp, ties in arrival order.
#[test]
fn writer_order_merge_equals_the_rows_in_writer_order() {
    let (fixture, _) = small_fixture(8_000);
    let cfg = walk_config(now_ns());
    let mut pieces: Vec<Vec<ColumnarLogBatch>> = (0..SHARDS).map(|_| Vec::new()).collect();
    let mut records: Vec<Vec<NormalizedLogRecord>> = (0..SHARDS).map(|_| Vec::new()).collect();
    for body in &fixture.bodies {
        for (shard, piece) in walk_request(body, &cfg)
            .unwrap()
            .pieces
            .into_iter()
            .enumerate()
        {
            if piece.num_rows > 0 {
                pieces[shard].push(piece);
            }
        }
        for (shard, rs) in row_records(body, &cfg).into_iter().enumerate() {
            records[shard].extend(rs);
        }
    }
    let mut reordered = 0;
    for (shard, (p, mut rs)) in pieces.iter().zip(records).enumerate() {
        let arrival = ColumnarLogBatch::try_from_rows(&rs).unwrap();
        rs.sort_by_key(|r| (r.stream_id, r.ts_ns));
        let want = ColumnarLogBatch::try_from_rows(&rs).unwrap();
        let merged = merge_writer_order(p).unwrap();
        assert!(
            merged.dyn_col_dicts.is_empty(),
            "shard {shard}: a dictionary"
        );
        let mut canonical = merged.clone();
        canonical
            .dyn_columns
            .sort_by(|a, b| (&a.name, a.field_type.to_u8()).cmp(&(&b.name, b.field_type.to_u8())));
        assert_eq!(canonical, want, "shard {shard}");
        reordered += usize::from(canonical != arrival);
        let a = encode(&flush_rlog_config(), shard as u32, 0, [merged]).unwrap();
        let b = encode(&flush_rlog_config(), shard as u32, 0, p.iter().cloned()).unwrap();
        assert!(a == b, "shard {shard} object bytes differ");
    }
    assert_eq!(reordered, SHARDS as usize, "every shard's rows move");
}

#[test]
fn a_wrong_inflate_or_a_refusal_fails_its_check() {
    let (fixture, _) = small_fixture(4_000);
    let rules = rules();
    let gz = gzip_all(&fixture);
    let input = harness_input(&fixture, &gz, &rules);
    let builds = FixtureBuilds::default();
    let mut runs: Vec<_> = Arm::ALL
        .iter()
        .map(|&arm| run_arm(arm, &input, &builds, &mut |_| {}).unwrap())
        .collect();
    runs[at(Arm::RowGz)].inflated_mismatch.push(0);
    let failed = |runs: &[_]| -> Vec<&'static str> {
        checks(runs)
            .unwrap()
            .iter()
            .filter(|c| !c.pass)
            .map(|c| c.name)
            .collect()
    };
    assert_eq!(
        failed(&runs),
        ["inflated bytes equal the uncompressed bodies"]
    );
    runs[at(Arm::RowGz)].inflated_mismatch.clear();
    runs[at(Arm::DirectGzN)].inflated_bytes -= 1;
    assert_eq!(
        failed(&runs),
        ["inflated bytes equal the uncompressed bodies"]
    );
    runs[at(Arm::DirectGzN)].inflated_bytes += 1;
    runs[at(Arm::DirectGzNSorted)]
        .refusals
        .push((0, GzRefusal::TooShort));
    assert_eq!(failed(&runs), ["no walker bail and no inflate refusal"]);
}

#[test]
fn a_fixture_build_inside_an_arm_timer_fails_the_check() {
    let (fixture, config) = small_fixture(4_000);
    let rules = rules();
    let gz = gzip_all(&fixture);
    let input = harness_input(&fixture, &gz, &rules);
    let builds = FixtureBuilds::default();
    let mut runs = Vec::new();
    for arm in Arm::ALL {
        let mut hook = |a: Arm| {
            if a == Arm::DirectN {
                Fixture::build(&config, &builds).unwrap();
            }
        };
        runs.push(run_arm(arm, &input, &builds, &mut hook).unwrap());
    }
    assert_eq!(runs[at(Arm::DirectN)].builds_in_timer, 1);
    let results = checks(&runs).unwrap();
    let c = results
        .iter()
        .find(|c| c.name == "no fixture build inside an arm's timer")
        .unwrap();
    assert!(!c.pass, "{}", c.detail);
    assert!(results.iter().filter(|c| !c.pass).count() == 1);
}

#[test]
fn object_mismatch_and_missing_lines_fail_their_checks() {
    let (fixture, _) = small_fixture(4_000);
    let rules = rules();
    let gz = gzip_all(&fixture);
    let input = harness_input(&fixture, &gz, &rules);
    let builds = FixtureBuilds::default();
    let mut runs: Vec<_> = Arm::ALL
        .iter()
        .map(|&arm| run_arm(arm, &input, &builds, &mut |_| {}).unwrap())
        .collect();
    runs[at(Arm::DirectOne)].objects.swap(0, 1);
    runs[at(Arm::DirectN)].lines_sent += 1;
    runs[at(Arm::DirectN)].projected += 1;
    let results = checks(&runs).unwrap();
    let failed: Vec<_> = results.iter().filter(|c| !c.pass).map(|c| c.name).collect();
    assert_eq!(
        failed,
        [
            "object bytes equal in every arm",
            "lines encoded equal lines sent",
            "projection total equals the row path's"
        ]
    );
}

/// Asserts the chunked walk produced exactly what the contiguous walk did:
/// equal pieces and totals, or the same bail.
fn assert_same_walk(got: Result<Walked, Bail>, want: &Result<Walked, Bail>, what: &str) {
    match (got, want) {
        (Ok(g), Ok(w)) => {
            assert_eq!(g.projected, w.projected, "{what}: projection");
            assert_eq!(g.lines, w.lines, "{what}: lines");
            assert!(g.pieces == w.pieces, "{what}: pieces differ");
        }
        (Err(g), Err(w)) => assert_eq!(g, *w, "{what}: bail"),
        (g, w) => panic!(
            "{what}: chunked walk {:?}, contiguous walk {:?}",
            g.map(|x| x.lines),
            w.as_ref().map(|x| x.lines)
        ),
    }
}

/// `body` cut into chunks of `size` bytes, the last one shorter.
fn split(body: &[u8], size: usize) -> Vec<Bytes> {
    body.chunks(size).map(Bytes::copy_from_slice).collect()
}

fn gz_walked(r: Result<Walked, GzWalkError>) -> Result<Walked, Bail> {
    r.map_err(|e| match e {
        GzWalkError::Bail(b) => b,
        GzWalkError::Refused(g) => panic!("inflate refused a well-formed body: {g:?}"),
    })
}

/// Every fixture request, gzip-compressed, walks through both gzip entries
/// to exactly the uncompressed walk, which the tests above hold equal to
/// the row path.
#[test]
fn gzip_fixture_requests_walk_to_the_uncompressed_walk() {
    let (fixture, _) = small_fixture(6_000);
    let cfg = walk_config(now_ns());
    for (i, body) in fixture.bodies.iter().enumerate() {
        let want = walk_request(body, &cfg);
        assert!(want.is_ok(), "fixture request {i}: {:?}", want.err());
        let gz = gzip_body(body).unwrap();
        assert!(gz.len() < body.len() / 2, "fixture request {i}: gzip size");
        let contiguous = walk_gzip_contiguous(&gz, MAX_INFLATED_BODY_BYTES, &cfg);
        assert_same_walk(gz_walked(contiguous), &want, &format!("DG-c request {i}"));
        let chunked = walk_gzip_chunked(&gz, MAX_INFLATED_BODY_BYTES, &cfg);
        assert_same_walk(gz_walked(chunked), &want, &format!("DG-x request {i}"));
    }
}

#[test]
fn gzip_generated_requests_walk_to_the_uncompressed_walk() {
    let ingest = now_ns();
    let cfg = walk_config(ingest);
    for (what, body) in generated(ingest - 60 * SECOND) {
        let want = walk_request(&body, &cfg);
        let gz = gzip_body(&body).unwrap();
        let contiguous = walk_gzip_contiguous(&gz, MAX_INFLATED_BODY_BYTES, &cfg);
        assert_same_walk(gz_walked(contiguous), &want, &format!("DG-c {what}"));
        let chunked = walk_gzip_chunked(&gz, MAX_INFLATED_BODY_BYTES, &cfg);
        assert_same_walk(gz_walked(chunked), &want, &format!("DG-x {what}"));
    }
}

/// The chunked walker against the contiguous one at chunk sizes that put a
/// boundary inside every kind of field: keys, length varints, strings,
/// fixed-width values and whole records.
#[test]
fn chunked_walk_equals_the_contiguous_walk_at_every_boundary() {
    let ingest = now_ns();
    let cfg = walk_config(ingest);
    let mut straddled = 0usize;
    for (what, body) in generated(ingest - 60 * SECOND) {
        let want = walk_request(&body, &cfg);
        for size in (1..=24).chain([31, 64, 127, 500]) {
            let chunks = split(&body, size);
            straddled += chunks.len() - 1;
            assert_same_walk(
                walk_chunks(&chunks, &cfg),
                &want,
                &format!("{what} in chunks of {size}"),
            );
        }
    }
    let (fixture, _) = small_fixture(2_000);
    let body = &fixture.bodies[0];
    let want = walk_request(body, &cfg);
    assert!(want.is_ok());
    for size in [7, 1_000, 4_096, 65_536] {
        assert_same_walk(
            walk_chunks(&split(body, size), &cfg),
            &want,
            &format!("fixture request in chunks of {size}"),
        );
    }
    assert!(straddled > 1_000, "{straddled} boundaries");
}

/// Every truncation and bit flip of the mutation request, walked in chunks
/// of 1, 3 and 5 bytes, gives the contiguous walker's answer: the same
/// pieces or the same bail.
#[test]
fn mutated_requests_walk_the_same_in_chunks() {
    let ingest = now_ns();
    let cfg = walk_config(ingest);
    let body = mutation_body(ingest - SECOND);
    let check = |mutated: &[u8], what: &str| {
        let want = walk_request(mutated, &cfg);
        for size in [1, 3, 5] {
            assert_same_walk(
                walk_chunks(&split(mutated, size), &cfg),
                &want,
                &format!("{what}, chunks of {size}"),
            );
        }
    };
    for len in 0..body.len() {
        check(&body[..len], &format!("truncated to {len}"));
    }
    for at in 0..body.len() {
        for mask in [0x01u8, 0x80, 0xff] {
            let mut m = body.clone();
            m[at] ^= mask;
            check(&m, &format!("byte {at} xor {mask:#04x}"));
        }
    }
}

fn refusal(r: Result<Walked, GzWalkError>, what: &str) -> GzRefusal {
    match r {
        Err(GzWalkError::Refused(g)) => g,
        Err(GzWalkError::Bail(b)) => panic!("{what}: inflated and walked to a bail {b:?}"),
        Ok(w) => panic!("{what}: walked {} lines", w.lines),
    }
}

fn with_trailer_size(gz: &[u8], size: u32) -> Vec<u8> {
    let mut out = gz.to_vec();
    let at = out.len() - 4;
    out[at..].copy_from_slice(&size.to_le_bytes());
    out
}

/// A truncated gzip stream, a trailer whose size lies in either direction,
/// and a size over the cap: both gzip entries refuse each at the inflate,
/// before the walker runs and so before any batch exists.
#[test]
fn gzip_entries_refuse_bad_streams_before_walking() {
    let ingest = now_ns();
    let cfg = walk_config(ingest);
    let raw = mutation_body(ingest - SECOND);
    let gz = gzip_body(&raw).unwrap().to_vec();
    let size = raw.len();
    assert_eq!(gzip_trailer_size(&gz), Ok(size));
    let cap = MAX_INFLATED_BODY_BYTES;
    type Entry = fn(&[u8], usize, &WalkConfig) -> Result<Walked, GzWalkError>;
    let entries: [(&str, Entry); 2] = [
        ("contiguous", walk_gzip_contiguous),
        ("chunked", walk_gzip_chunked),
    ];
    for (name, entry) in entries {
        assert!(entry(&gz, cap, &cfg).is_ok(), "{name}: the intact body");
        for len in 0..gz.len() {
            refusal(
                entry(&gz[..len], cap, &cfg),
                &format!("{name} truncated to {len}"),
            );
        }
        for lie in [size - 1, size + 1, size / 2, size * 2] {
            let lying = with_trailer_size(&gz, lie as u32);
            refusal(
                entry(&lying, cap, &cfg),
                &format!("{name} trailer says {lie}"),
            );
        }
        assert_eq!(
            refusal(
                entry(&gz, size - 1, &cfg),
                &format!("{name} cap below size")
            ),
            GzRefusal::OverLimit { size },
            "{name}"
        );
        assert!(entry(&gz, size, &cfg).is_ok(), "{name}: cap equal to size");
    }
    // The contiguous inflate refuses a trailer that says less than the
    // stream holds by its own length check, since it stops reading before
    // the decoder reaches the trailer.
    for lie in [size - 1, size / 2] {
        let lying = with_trailer_size(&gz, lie as u32);
        assert_eq!(
            refusal(
                walk_gzip_contiguous(&lying, cap, &cfg),
                &format!("trailer says {lie}")
            ),
            GzRefusal::LengthMismatch {
                trailer: lie,
                inflated: lie + 1
            }
        );
    }
    // A trailer that says more is refused by the decoder's own trailer check,
    // in both entries, before the contiguous length check is reached.
    for lie in [size + 1, size * 2] {
        let lying = with_trailer_size(&gz, lie as u32);
        for (name, entry) in entries {
            let got = refusal(entry(&lying, cap, &cfg), &format!("{name} says {lie}"));
            assert!(matches!(got, GzRefusal::Invalid(_)), "{name}: {got:?}");
        }
    }
    // A trailer claiming more than the cap is refused before any inflate.
    let huge = with_trailer_size(&gz, (cap + 1) as u32);
    assert_eq!(
        refusal(walk_gzip_contiguous(&huge, cap, &cfg), "trailer over cap"),
        GzRefusal::OverLimit { size: cap + 1 }
    );
}

/// A two-member gzip body, which the server's decoder accepts: the chunked
/// entry walks it, and the contiguous entry refuses it, since the trailer
/// holds only the last member's size.
#[test]
fn a_multi_member_body_walks_chunked_and_is_refused_contiguous() {
    let ingest = now_ns();
    let cfg = walk_config(ingest);
    let raw = mutation_body(ingest - SECOND);
    let half = raw.len() / 2;
    let mut gz = gzip_body(&raw[..half]).unwrap().to_vec();
    gz.extend_from_slice(&gzip_body(&raw[half..]).unwrap());
    let want = walk_request(&raw, &cfg);
    assert!(want.is_ok());
    assert_same_walk(
        gz_walked(walk_gzip_chunked(&gz, MAX_INFLATED_BODY_BYTES, &cfg)),
        &want,
        "two members, chunked",
    );
    let last = raw.len() - half;
    assert_eq!(
        refusal(
            walk_gzip_contiguous(&gz, MAX_INFLATED_BODY_BYTES, &cfg),
            "two members, contiguous"
        ),
        GzRefusal::LengthMismatch {
            trailer: last,
            inflated: last + 1
        }
    );
}
