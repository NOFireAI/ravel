//! The defaults the guides state for `RavelCluster` fields, generated into
//! `docs/reference/ravel-operator-defaults.tsv` (ADR-5696 decision 1).
//!
//! `scripts/check_docs.py` (rule PIN) compares the figures in the guides with
//! that file. The format is the one `ravel-server` writes for its own flags.
//! A field the operator leaves unset, so that the server's default governs,
//! has no row here: the guides pin the server's key.
#![allow(clippy::expect_used)]

use std::fmt::Write as _;

use serde::Serialize;
use serde_json::Value;

use crate::crd::{ravel_cluster_crd, *};

/// Set to `1` to rewrite the manifest instead of comparing it.
const UPDATE_ENV: &str = "RAVEL_UPDATE_CLI_REFERENCE";

const MANIFEST_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../docs/reference/ravel-operator-defaults.tsv"
);

struct Row {
    /// `crd:` and the field's path from `spec`, spelled as in the YAML.
    key: &'static str,
    value: Value,
    source: String,
}

/// A row whose source is the expression its value is computed from, or the
/// constants named after `from`.
macro_rules! row {
    ($key:literal, $value:expr) => {
        row!($key, $value, from $value)
    };
    ($key:literal, $value:expr, from $($source:expr),+) => {
        Row {
            key: $key,
            value: json($value),
            source: [$(source(stringify!($source))),+].join(", "),
        }
    };
}

fn json(value: impl Serialize) -> Value {
    serde_json::to_value(value).expect("a default serializes to JSON")
}

/// The path of an item of `crate::crd`, or of a std type, from outside the
/// crate.
fn source(expr: &str) -> String {
    match expr.split("::").next() {
        Some("bool" | "Vec") => expr.to_string(),
        _ => format!("ravel_operator::crd::{expr}"),
    }
}

/// What `resources` in the reconciler renders for a tier with no block.
fn requests(cpu: &str, memory: &str) -> String {
    format!("requests: {{cpu: {cpu}, memory: {memory}}}")
}

fn documented_defaults() -> Vec<Row> {
    vec![
        row!("crd:spec.gateway.exposure.gatewayApi.grpc", default_true()),
        row!(
            "crd:spec.gateway.exposure.gatewayApi.hostnames",
            Vec::<String>::default()
        ),
        row!(
            "crd:spec.gateway.ingestAffinity.annotations",
            IngestAffinitySpec::default().annotations
        ),
        row!(
            "crd:spec.gateway.ingestAffinity.backend",
            AffinityBackend::default()
        ),
        row!("crd:spec.gateway.ingestAffinity.enabled", default_true()),
        row!("crd:spec.gateway.ingestAffinity.grpc", default_true()),
        row!(
            "crd:spec.gateway.ingestAffinity.hosts",
            IngestAffinitySpec::default().hosts
        ),
        row!(
            "crd:spec.gateway.ingestAffinity.key.source",
            AffinityKeySource::default()
        ),
        row!(
            "crd:spec.gateway.ingestAffinity.subsetSize",
            DEFAULT_AFFINITY_SUBSET_SIZE
        ),
        row!("crd:spec.gateway.replicas", default_replicas()),
        row!(
            "crd:spec.gateway.resources",
            requests(GATEWAY_DEFAULT_CPU_REQUEST, GATEWAY_DEFAULT_MEMORY_REQUEST),
            from GATEWAY_DEFAULT_CPU_REQUEST, GATEWAY_DEFAULT_MEMORY_REQUEST
        ),
        row!("crd:spec.maintain.enabled", default_true()),
        row!("crd:spec.maintain.fold.disabled", bool::default()),
        row!("crd:spec.maintain.replicas", default_replicas()),
        row!(
            "crd:spec.maintain.resources",
            requests(MAINTAIN_DEFAULT_CPU_REQUEST, MAINTAIN_DEFAULT_MEMORY_REQUEST),
            from MAINTAIN_DEFAULT_CPU_REQUEST, MAINTAIN_DEFAULT_MEMORY_REQUEST
        ),
        row!(
            "crd:spec.maintain.scratch.mountPath",
            MAINTAIN_SCRATCH_DEFAULT_MOUNT_PATH
        ),
        row!("crd:spec.noDeclaredStatAggregates", bool::default()),
        row!(
            "crd:spec.probes.dedicatedHealthPort",
            default_dedicated_health_port()
        ),
        row!(
            "crd:spec.query.distributedQuery.enabled",
            DistributedQuerySpec::default().enabled
        ),
        row!(
            "crd:spec.query.mcp.allowedOrigins",
            McpSpec::default().allowed_origins
        ),
        row!("crd:spec.query.mcp.enabled", McpSpec::default().enabled),
        row!("crd:spec.query.replicas", default_replicas()),
        row!(
            "crd:spec.query.resources",
            requests(QUERY_DEFAULT_CPU_REQUEST, QUERY_DEFAULT_MEMORY_REQUEST),
            from QUERY_DEFAULT_CPU_REQUEST, QUERY_DEFAULT_MEMORY_REQUEST
        ),
        row!(
            "crd:spec.retention.tenants",
            RetentionSpec::default().tenants
        ),
        row!(
            "crd:spec.shardOverrides.leadHours",
            default_reshard_lead_hours()
        ),
        row!(
            "crd:spec.shardOverrides.tenants",
            ShardOverridesSpec::default().tenants
        ),
        row!("crd:spec.storage.s3.allowHttp", bool::default()),
        row!("crd:spec.storage.s3.auth", S3AuthSpec::default()),
        row!("crd:spec.storage.s3.region", default_region()),
        row!("crd:spec.storage.s3.requestStoredChecksum", default_true()),
        row!(
            "crd:spec.storage.s3.uploadIntegrity",
            S3UploadIntegrity::default()
        ),
    ]
}

/// The manifest: a header line, then one tab-separated line per row, sorted by
/// key. A number is a count; anything else is text, as the YAML spells it.
fn render_manifest(mut rows: Vec<Row>) -> String {
    rows.sort_by_key(|row| row.key);
    let mut out = String::from("key\tvalue\tunit\tsource\n");
    for Row { key, value, source } in &rows {
        let unit = if value.is_number() { "count" } else { "text" };
        let value = value
            .as_str()
            .map_or_else(|| value.to_string(), str::to_string);
        writeln!(out, "{key}\t{value}\t{unit}\t{source}").expect("a String takes every write");
    }
    out
}

#[test]
fn defaults_manifest_is_current() {
    let rendered = render_manifest(documented_defaults());
    if std::env::var(UPDATE_ENV).as_deref() == Ok("1") {
        std::fs::write(MANIFEST_PATH, &rendered)
            .unwrap_or_else(|e| panic!("writing {MANIFEST_PATH}: {e}"));
    }
    let committed = std::fs::read_to_string(MANIFEST_PATH)
        .unwrap_or_else(|e| panic!("reading {MANIFEST_PATH}: {e}"));
    assert_eq!(
        committed, rendered,
        "docs/reference/ravel-operator-defaults.tsv is stale; regenerate with: \
         {UPDATE_ENV}=1 cargo test -p ravel-operator defaults_manifest_is_current"
    );
}

/// Every key names a property of the generated schema, and a default the
/// schema carries for it equals the row's value. The rows whose property has
/// no schema default are listed, so a schema default that disappears fails.
#[test]
fn every_key_is_a_schema_property_with_the_same_default() {
    let crd = json(ravel_cluster_crd());
    let root = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"];
    let mut without_schema_default = Vec::new();
    for Row { key, value, .. } in documented_defaults() {
        let path = key.strip_prefix("crd:").expect("a key starts with crd:");
        let property = path.split('.').fold(root, |node, segment| {
            node["properties"]
                .get(segment)
                .unwrap_or_else(|| panic!("{key}: the schema has no property {segment}"))
        });
        match property.get("default") {
            Some(default) => assert_eq!(default, &value, "{key}: the schema default differs"),
            None => without_schema_default.push(key),
        }
    }
    assert_eq!(
        without_schema_default,
        [
            "crd:spec.gateway.ingestAffinity.annotations",
            "crd:spec.gateway.ingestAffinity.hosts",
            "crd:spec.gateway.resources",
            "crd:spec.maintain.resources",
            "crd:spec.query.mcp.allowedOrigins",
            "crd:spec.query.resources",
            "crd:spec.retention.tenants",
            "crd:spec.shardOverrides.tenants",
        ]
    );
}
