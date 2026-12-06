//! Allocations of stream identity per `ScopeLogs` (ADR-3492 baseline
//! amendment cut (b), issue #3644).
//!
//! The allocation measurement wraps a `stats_alloc::Region` around the global
//! allocator, which counts every thread, so nothing else may allocate while the
//! region is open. libtest's main thread allocates while a test thread runs (it
//! prints the "running for over 60 seconds" warning, for one), so this binary
//! is `harness = false`: `main` runs each test in turn on the process's only
//! thread, and answers the libtest arguments `cargo test` and nextest pass.
//!
//! Identity encodes the resource attributes once per `ScopeLogs` (into the
//! stored preimage; the id is hashed from that blob), into one scratch buffer
//! per attribute set instead of one buffer per attribute. The measurement
//! differences two request sizes under one `ResourceLogs`, so per-request and
//! per-resource allocations cancel, and compares 10 against 40 resource
//! attributes: the per-scope count must not depend on the attribute count.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::alloc::System;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use ravel_ipcrypt::rules::TenantRules;
use ravel_logseg::stream_attrs_bytes;
use ravel_otlp::{LogIngestLimits, normalize_logs};
use ravel_types::logstream::{AttrValue, log_stream_id, log_stream_id_from_preimage};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const INGEST_TS_NS: i64 = 1_700_000_000_000_000_000;

/// Allocations per `ScopeLogs` at either attribute count, measured below.
const PER_SCOPE_ALLOCATIONS: usize = 6;

fn string_kv(key: String, value: String) -> KeyValue {
    KeyValue {
        key,
        value: Some(AnyValue {
            value: Some(AnyValueVariant::StringValue(value)),
        }),
        ..Default::default()
    }
}

/// One resource with `attrs` string attributes and `scopes` scopes, each with
/// one record, round-tripped through prost so strings have decoded capacity.
fn request(attrs: usize, scopes: usize) -> ExportLogsServiceRequest {
    let built = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: (0..attrs)
                    .map(|i| {
                        string_kv(format!("resource.{i:03}"), format!("resource-value-{i:03}"))
                    })
                    .collect(),
                ..Default::default()
            }),
            scope_logs: (0..scopes)
                .map(|s| ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: format!("scope.{s:04}"),
                        version: "1.2.3".to_string(),
                        ..Default::default()
                    }),
                    log_records: vec![LogRecord {
                        time_unix_nano: INGEST_TS_NS as u64,
                        observed_time_unix_nano: INGEST_TS_NS as u64,
                        severity_number: 9,
                        severity_text: "INFORMATION".to_string(),
                        body: Some(AnyValue {
                            value: Some(AnyValueVariant::StringValue(format!(
                                "log line number {s:08}"
                            ))),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }],
    };
    ExportLogsServiceRequest::decode(built.encode_to_vec().as_slice()).expect("round trip")
}

fn allocations(attrs: usize, scopes: usize) -> usize {
    let limits = LogIngestLimits::default();
    let rules = TenantRules::none();
    let req = request(attrs, scopes);
    let region = Region::new(&INSTRUMENTED_SYSTEM);
    let out = normalize_logs(req, &limits, &rules, INGEST_TS_NS);
    let change = region.change();
    assert_eq!(out.records.len(), scopes, "rejected: {:?}", out.rejected);
    assert!(out.rejected.is_empty(), "rejected: {:?}", out.rejected);
    drop(out);
    change.allocations
}

fn stream_identity_allocations_do_not_scale_with_attribute_count() {
    const FEW: usize = 8;
    const MANY: usize = 24;
    let mut per_scope = Vec::new();
    for attrs in [10usize, 40] {
        let few = allocations(attrs, FEW);
        let many = allocations(attrs, MANY);
        eprintln!(
            "{attrs} resource attributes: {few} allocations at {FEW} scopes, {many} at {MANY}"
        );
        assert_eq!(
            (many - few) % (MANY - FEW),
            0,
            "not a whole count per scope"
        );
        per_scope.push((many - few) / (MANY - FEW));
    }
    eprintln!("allocations per ScopeLogs at 10 and 40 attributes: {per_scope:?}");
    assert_eq!(
        per_scope,
        [PER_SCOPE_ALLOCATIONS, PER_SCOPE_ALLOCATIONS],
        "per-scope allocations must be the same fixed figure at 10 and 40 attributes"
    );
}

fn preimage_id_equals_log_stream_id_through_stream_attrs_bytes() {
    let resource: Vec<(String, AttrValue)> = vec![
        ("service.name".into(), AttrValue::Str("api".into())),
        ("host.name".into(), AttrValue::Str(String::new())),
        ("n".into(), AttrValue::I64(-3)),
        ("f".into(), AttrValue::F64(-0.0)),
        (
            "m".into(),
            AttrValue::Map(vec![
                ("b".into(), AttrValue::List(vec![AttrValue::Bool(true)])),
                ("a".into(), AttrValue::Bytes(vec![1, 2])),
            ]),
        ),
    ];
    let scope_attrs = [("k".into(), AttrValue::Str("v".into()))];
    for (name, version, scope) in [
        ("", "", &[][..]),
        ("scope", "1.0", &[][..]),
        ("scope", "1.0", &scope_attrs[..]),
    ] {
        let blob = stream_attrs_bytes(&resource, name, version, scope);
        assert_eq!(
            log_stream_id_from_preimage(&blob),
            log_stream_id(&resource, name, version, scope)
        );
    }
}

const TESTS: [(&str, fn()); 2] = [
    (
        "stream_identity_allocations_do_not_scale_with_attribute_count",
        stream_identity_allocations_do_not_scale_with_attribute_count,
    ),
    (
        "preimage_id_equals_log_stream_id_through_stream_attrs_bytes",
        preimage_id_equals_log_stream_id_through_stream_attrs_bytes,
    ),
];

/// Flags libtest accepts that change nothing here: output capture and display
/// (nextest runs each test with `--nocapture`), and `--include-ignored`, since
/// this binary has no ignored tests.
const IGNORED_FLAGS: [&str; 5] = [
    "--nocapture",
    "--include-ignored",
    "--show-output",
    "--quiet",
    "-q",
];

/// Flags that take a value which changes nothing here, in `--flag value` or
/// `--flag=value` form. `--format` only affects `--list`, whose output is the
/// terse form nextest asks for.
const IGNORED_VALUE_FLAGS: [&str; 3] = ["--format", "--color", "--test-threads"];

fn usage_error(message: &str) -> ! {
    eprintln!("error: {message}");
    std::process::exit(101);
}

/// The subset of libtest's command line that `cargo test` and nextest use:
/// `--list` (nextest lists with `--format terse`, then again with `--ignored`),
/// name filters with `--exact` and `--skip`, `--ignored` to run only ignored
/// tests, of which this binary has none, and the flags above. Any other flag
/// is refused, so an argument this parser does not know never turns into a
/// name filter that selects nothing and passes.
fn main() {
    let mut list = false;
    let mut exact = false;
    let mut ignored_only = false;
    let mut filters = Vec::new();
    let mut skips = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if !arg.starts_with('-') {
            filters.push(arg);
            continue;
        }
        let (flag, inline_value) = match arg.split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_string())),
            None => (arg.as_str(), None),
        };
        let takes_value = flag == "--skip" || IGNORED_VALUE_FLAGS.contains(&flag);
        if !takes_value {
            if inline_value.is_some() {
                usage_error(&format!("flag {flag} takes no value: {arg}"));
            }
            match flag {
                "--list" => list = true,
                "--exact" => exact = true,
                "--ignored" => ignored_only = true,
                _ if IGNORED_FLAGS.contains(&flag) => {}
                _ => usage_error(&format!("unrecognized argument {arg}")),
            }
            continue;
        }
        let value = match inline_value.or_else(|| args.next()) {
            Some(value) => value,
            None => usage_error(&format!("flag {flag} needs a value")),
        };
        if flag == "--skip" {
            skips.push(value);
        }
    }
    let matches = |name: &str, pattern: &String| {
        if exact {
            name == pattern
        } else {
            name.contains(pattern.as_str())
        }
    };
    let selected: Vec<_> = TESTS
        .iter()
        .filter(|_| !ignored_only)
        .filter(|(name, _)| filters.is_empty() || filters.iter().any(|f| matches(name, f)))
        .filter(|(name, _)| !skips.iter().any(|s| matches(name, s)))
        .collect();
    if list {
        for (name, _) in &selected {
            println!("{name}: test");
        }
        return;
    }
    println!("\nrunning {} tests", selected.len());
    let mut failed = Vec::new();
    for (name, test) in &selected {
        if std::panic::catch_unwind(test).is_ok() {
            println!("test {name} ... ok");
        } else {
            println!("test {name} ... FAILED");
            failed.push(*name);
        }
    }
    if !failed.is_empty() {
        println!("\nfailures:");
        for name in &failed {
            println!("    {name}");
        }
    }
    println!(
        "\ntest result: {}. {} passed; {} failed; 0 ignored; 0 measured; {} filtered out\n",
        if failed.is_empty() { "ok" } else { "FAILED" },
        selected.len() - failed.len(),
        failed.len(),
        TESTS.len() - selected.len()
    );
    if !failed.is_empty() {
        std::process::exit(101);
    }
}
