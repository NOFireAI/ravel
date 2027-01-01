//! The PromQL evaluator's warnings and infos on `POST /api/v1/analytics` and
//! on the MCP tool `ravel_analyze_timeseries`, over a real
//! `ravel_server::start` server, compared with what `/api/v1/query_range` and
//! `ravel_query_promql` answer for the same query, range and step (#5928).
//!
//! The segments are written straight to the store, so that this needs no
//! activation of `rseg` 8. Times are in minutes. Every series has one sample a
//! minute and grows by 1 in it, so `increase(...[5m])` is 5 wherever its window
//! holds samples of one temporality.

#![allow(clippy::expect_used, clippy::float_cmp)]

#[path = "support/mcp.rs"]
mod mcp_support;
#[path = "support/refused_addr.rs"]
mod refused_addr;

use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use mcp_support::{
    TENANT, TOKEN, audit_attr, instrumented_memory, query_audit_records, server_config, start_with,
};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_segment::{
    IngestBounds, SegmentIdentity, SegmentVersion, SegmentWriter, SeriesInputV3, SeriesValues,
    ValueKind,
};
use ravel_server::config::RemoteClusterConfig;
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};
use serde_json::{Value, json};

const MIN_S: i64 = 60;
const NS_PER_SEC: i64 = 1_000_000_000;
/// The last minute a switching series has a cumulative sample in.
const SWITCH: i64 = 30;
/// The first and last step of every range below, in minutes: 26 steps, of
/// which 31 to 34 have a window that holds both temporalities.
const STEPS: RangeInclusive<i64> = 25..=50;
/// A cluster every connection to which is refused.
const DEAD_CLUSTER: &str = "west";
const QUANTILE_WARNING: &str = "quantile value should be between 0 and 1, got 1.5";

/// The warning for the one series that switches.
const MIXED_WARNING: &str = "series {__name__=\"cpu_total\", k=\"a\"} has both cumulative and \
     delta samples where it is evaluated, so it has no value there";

/// A metric name, its label `k`, the value kind, and `(minute, value)` samples.
type Run<'a> = (&'a str, &'a str, ValueKind, Vec<(i64, f64)>);

/// One segment holding each of `runs`.
async fn publish_runs(store: &dyn ObjectStoreBackend, writer_seq: u64, runs: &[Run<'_>]) {
    let tenant = TenantId::new(TENANT);
    let label = |name: &str, value: &str| Label {
        name: name.to_string(),
        value: value.to_string(),
    };
    let inputs = runs
        .iter()
        .map(|(metric, k, value_kind, samples)| {
            let labels =
                LabelSet::new(vec![label("__name__", metric), label("k", k)]).expect("labels");
            let samples = samples.iter().map(|&(minute, value)| Sample {
                ts_ns: minute * MIN_S * NS_PER_SEC,
                value,
            });
            SeriesInputV3 {
                series_id: SeriesId::compute(&tenant, metric, &labels).expect("series id"),
                labels,
                value_kind: *value_kind,
                values: SeriesValues::Scalar(samples.collect()),
            }
        })
        .collect();
    let writer_id = uuid::Uuid::from_u128(5_928);
    let written = SegmentWriter::write_histograms_with_exemplars_at(
        SegmentVersion::V8,
        inputs,
        SegmentIdentity {
            tenant_hash: tenant.hash().0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
        Vec::new(),
    )
    .expect("write segment");
    let commit = record::build(NewCommitRecord {
        tenant_hash: tenant.hash(),
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
        segment_format_version: u32::from(SegmentVersion::V8.number()),
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("commit record");
    store
        .put(
            &keys::reconstruct_data_key(&commit).expect("data key"),
            written.bytes,
            PutOptions::default(),
        )
        .await
        .expect("put segment");
    publish::publish(store, &commit, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// A server over `cpu_total` with series `a`, which switches to delta after
/// [`SWITCH`], and `b`, which does not; and over `gauge`, a name the evaluator
/// has an info for under `increase`.
async fn start(remote_clusters: Vec<RemoteClusterConfig>) -> Server {
    let totals = |minutes: RangeInclusive<i64>| minutes.map(|m| (m, m as f64)).collect::<Vec<_>>();
    let changes = (SWITCH + 1..=*STEPS.end()).map(|m| (m, 1.0)).collect();
    let (store, metrics) = instrumented_memory();
    let whole = 20..=*STEPS.end();
    publish_runs(
        store.as_ref(),
        1,
        &[
            ("cpu_total", "a", ValueKind::Scalar, totals(20..=SWITCH)),
            ("cpu_total", "b", ValueKind::Scalar, totals(whole.clone())),
            ("gauge", "b", ValueKind::Scalar, totals(whole)),
        ],
    )
    .await;
    publish_runs(
        store.as_ref(),
        2,
        &[("cpu_total", "a", ValueKind::DeltaScalar, changes)],
    )
    .await;
    let mut config = server_config();
    config.remote_clusters = remote_clusters;
    Server {
        running: start_with(config, Arc::clone(&store), metrics).await,
        store,
    }
}

struct Server {
    running: ravel_server::Running,
    store: Arc<dyn ObjectStoreBackend>,
}

impl Server {
    /// Sends `request` with the tenant's token; the answer is a 200.
    async fn send(&self, request: reqwest::RequestBuilder) -> Value {
        let response = request.bearer_auth(TOKEN).send().await.expect("answered");
        let http = response.status();
        let body: Value = response.json().await.expect("a JSON body");
        assert_eq!(http, reqwest::StatusCode::OK, "{body}");
        body
    }

    async fn analytics(&self, query: &str, op: Value) -> Value {
        let url = format!("http://{}/api/v1/analytics", self.running.http_addr);
        let body = json!({
            "query": query,
            "start": STEPS.start() * MIN_S,
            "end": STEPS.end() * MIN_S,
            "step": "1m",
            "op": op,
            "allow_partial": true,
        });
        let request = reqwest::Client::new()
            .post(url)
            .header("content-type", "application/json")
            .body(body.to_string());
        self.send(request).await
    }

    async fn query_range(&self, query: &str) -> Value {
        let mut url = reqwest::Url::parse(&format!(
            "http://{}/api/v1/query_range",
            self.running.http_addr
        ))
        .expect("url");
        url.query_pairs_mut()
            .append_pair("query", query)
            .append_pair("start", &(STEPS.start() * MIN_S).to_string())
            .append_pair("end", &(STEPS.end() * MIN_S).to_string())
            .append_pair("step", "1m")
            .append_pair("allow_partial", "true");
        self.send(reqwest::Client::new().get(url)).await
    }

    /// The analytics answer for `query`, after checking that its `partial`,
    /// `warnings` and `infos` are those of `query_range`, which leaves an empty
    /// `warnings` out.
    async fn same_annotations(&self, query: &str, op: Value) -> Value {
        let analytics = self.analytics(query, op).await;
        let range = self.query_range(query).await;
        let warnings = range.get("warnings").cloned().unwrap_or(json!([]));
        assert_eq!(analytics["warnings"], warnings, "{query}");
        assert_eq!(analytics.get("infos"), range.get("infos"), "{query}");
        assert_eq!(analytics["partial"], range["partial"], "{query}");
        analytics
    }

    async fn stop(self) {
        self.running.shutdown().await.expect("server stops");
    }
}

fn change_point() -> Value {
    json!({"type": "change_point"})
}

fn summary() -> Value {
    json!({"type": "summary"})
}

/// The four steps of the gap are missing from the series, and the response
/// says why in the words `query_range` uses.
///
/// FLIP: `"warnings": outcome.stats.warnings` in `analytics.rs` answers `[]`.
#[tokio::test]
async fn analytics_returns_the_mixed_window_warning() {
    let server = start(Vec::new()).await;
    let query = r#"increase(cpu_total{k="a"}[5m])"#;
    let body = server.same_annotations(query, change_point()).await;
    assert_eq!(body["warnings"], json!([MIXED_WARNING]));
    assert_eq!(body.get("infos"), None);
    assert_eq!(body["partial"], json!(false));
    let result = body["data"]["result"].as_array().expect("result");
    assert_eq!(result.len(), 1, "{body}");
    assert_eq!(result[0]["result"]["original_points"], json!(26 - 4));
    server.stop().await;
}

/// Each step of the sum is 10, and 5 in the gap of `a`: too low, and not
/// missing. The coverage of the read is complete, in the response and on the
/// audit record.
#[tokio::test]
async fn a_sum_over_a_switching_series_warns_and_is_not_partial() {
    let server = start(Vec::new()).await;
    let query = "sum(increase(cpu_total[5m]))";
    let op = json!({"type": "summary", "percentiles": [0.0, 1.0]});
    let body = server.same_annotations(query, op).await;
    assert_eq!(body["warnings"], json!([MIXED_WARNING]));
    assert_eq!(body["partial"], json!(false));
    let figures = &body["data"]["result"][0]["result"];
    assert_eq!(figures["nan_excluded"], json!(0), "{body}");
    assert_eq!(
        figures["percentiles"],
        json!([{"quantile": 0.0, "value": 5.0}, {"quantile": 1.0, "value": 10.0}])
    );
    let records = query_audit_records(server.store.as_ref()).await;
    let record = records
        .iter()
        .find(|row| audit_attr(row, "query.language") == Some("analytics"))
        .expect("the analytics record");
    assert_eq!(audit_attr(record, "query.status"), Some("ok"));
    assert_eq!(audit_attr(record, "query.coverage"), Some("complete"));
    assert_eq!(audit_attr(record, "query.coverage.skipped"), None);
    server.stop().await;
}

#[tokio::test]
async fn analytics_returns_the_quantile_warning() {
    let server = start(Vec::new()).await;
    let query = r#"quantile_over_time(1.5, cpu_total{k="b"}[5m])"#;
    let body = server.same_annotations(query, summary()).await;
    assert_eq!(body["warnings"], json!([QUANTILE_WARNING]));
    assert_eq!(body.get("infos"), None);
    server.stop().await;
}

/// A query the evaluator has nothing to say about has the fields it had before
/// evaluator warnings were returned: `warnings` empty, and no `infos`.
///
/// FLIP: inserting `infos` without the `is_empty` check adds the field.
#[tokio::test]
async fn a_query_without_annotations_has_no_new_field() {
    let server = start(Vec::new()).await;
    let query = r#"increase(cpu_total{k="b"}[5m])"#;
    let mut body = server.same_annotations(query, summary()).await;
    let stats = body["stats"].take();
    let fields: Vec<_> = stats.as_object().expect("stats").keys().collect();
    assert_eq!(fields, ["accounting", "estimate"]);
    assert_eq!(
        body,
        json!({
            "status": "success",
            "data": {
                "resultType": "analytics",
                "result": [{
                    "metric": {"k": "b"},
                    "result": {
                        "median": 5.0,
                        "mad": 0.0,
                        "percentiles": [],
                        "stddev": 0.0,
                        "variance": 0.0,
                        "nan_excluded": 0,
                    },
                }],
            },
            "stats": null,
            "partial": false,
            "warnings": [],
        })
    );
    server.stop().await;
}

/// The text of the info `increase` raises over a name without a counter suffix.
const INFO_START: &str = "metric might not be a counter";

/// FLIP: extending `warnings` with the infos in `analytics.rs`, as the MCP
/// adapter does, fails both assertions on the envelope.
#[tokio::test]
async fn analytics_returns_an_info_in_its_own_field() {
    let server = start(Vec::new()).await;
    let body = server
        .same_annotations("increase(gauge[5m])", summary())
        .await;
    assert_eq!(body["warnings"], json!([]));
    let infos = body["infos"].as_array().expect("infos");
    assert_eq!(infos.len(), 1, "{body}");
    let info = infos[0].as_str().expect("text");
    assert!(info.starts_with(INFO_START), "{info}");
    server.stop().await;
}

/// The evaluator's warning comes first and the skipped cluster's second, as
/// `query_range` orders them, and the audit record counts one skipped cluster.
///
/// FLIP: returning the evaluator's warnings alone leaves the cluster out, and
/// pushing them after `stats.warnings` swaps the two. Adding them to
/// `stats.warnings` before the record is built counts two skipped clusters.
#[tokio::test]
async fn an_evaluator_warning_joins_a_federation_warning() {
    let server = start(vec![RemoteClusterConfig {
        name: DEAD_CLUSTER.to_string(),
        endpoint: refused_addr::refused_addr().to_string(),
        credential: "operator-west-credential".to_string(),
        tenant: None,
        tls: false,
        tls_ca_file: None,
        skip_unavailable: true,
        soft_timeout: Duration::from_secs(3),
    }])
    .await;
    let query = r#"increase(cpu_total{k="a"}[5m])"#;
    let body = server.same_annotations(query, change_point()).await;
    let warnings = body["warnings"].as_array().expect("warnings");
    assert_eq!(warnings.len(), 2, "{body}");
    assert_eq!(warnings[0], json!(MIXED_WARNING));
    let skipped = warnings[1].as_str().expect("text");
    assert!(skipped.contains(DEAD_CLUSTER), "{skipped}");
    assert_eq!(body["partial"], json!(true));
    let records = query_audit_records(server.store.as_ref()).await;
    let record = records
        .iter()
        .find(|row| audit_attr(row, "query.language") == Some("analytics"))
        .expect("the analytics record");
    assert_eq!(audit_attr(record, "query.coverage"), Some("partial"));
    assert_eq!(audit_attr(record, "query.coverage.skipped"), Some("1"));
    server.stop().await;
}

#[cfg(feature = "mcp")]
mod over_mcp {
    use super::*;
    use mcp_support::{call, connect};

    /// The ending of the notes an envelope puts in `warnings` for the identity
    /// fields its operation does not report.
    const IDENTITY_NOTE: &str = "is not reported by this operation";

    /// The `warnings` of `ravel_analyze_timeseries` for `query` without the
    /// identity notes, after checking that the whole list is the one of
    /// `ravel_query_promql` over the same range and step, and that the read was
    /// complete.
    async fn same_warnings(query: &str, op: &str) -> Vec<String> {
        let server = start(Vec::new()).await;
        let client = connect(&server.running).await;
        // The tool's range is half-open, so the end is one step later.
        let ns = |minute: i64| (minute * MIN_S * NS_PER_SEC).to_string();
        let mut arguments = json!({
            "query": query,
            "time_range": {"start_ns": ns(*STEPS.start()), "end_ns": ns(STEPS.end() + 1)},
            "step": "1m",
        });
        let (is_error, range) = call(&client, "ravel_query_promql", arguments.clone()).await;
        assert_eq!(is_error, Some(false), "{range}");
        arguments["op"] = json!(op);
        let (is_error, analysis) = call(&client, "ravel_analyze_timeseries", arguments).await;
        assert_eq!(is_error, Some(false), "{analysis}");
        assert_eq!(analysis["warnings"], range["warnings"], "{query}");
        assert_eq!(analysis["coverage"]["partial"], json!(false), "{analysis}");
        assert_eq!(analysis["coverage"]["complete"], json!(true), "{analysis}");
        client.cancel().await.expect("client stops");
        server.stop().await;
        let mut warnings: Vec<String> =
            serde_json::from_value(analysis["warnings"].clone()).expect("warnings");
        warnings.retain(|warning| !warning.ends_with(IDENTITY_NOTE));
        warnings
    }

    /// FLIP: `outcome.stats.warnings` in `ServiceBackend::analytics` answers
    /// `[]` here and in the quantile and info tests below.
    #[tokio::test]
    async fn analyze_timeseries_returns_the_mixed_window_warning() {
        for (query, op) in [
            (r#"increase(cpu_total{k="a"}[5m])"#, "change_point"),
            ("sum(increase(cpu_total[5m]))", "summary"),
        ] {
            assert_eq!(same_warnings(query, op).await, [MIXED_WARNING], "{query}");
        }
    }

    #[tokio::test]
    async fn analyze_timeseries_returns_the_quantile_warning() {
        let query = r#"quantile_over_time(1.5, cpu_total{k="b"}[5m])"#;
        assert_eq!(same_warnings(query, "summary").await, [QUANTILE_WARNING]);
    }

    /// The tool's envelope has one list, which takes the infos after the
    /// warnings, as `ravel_query_promql`'s does.
    ///
    /// FLIP: leaving the infos out of `ServiceBackend::analytics` answers the
    /// warning alone.
    #[tokio::test]
    async fn analyze_timeseries_returns_an_info_after_the_warnings() {
        let query = r#"quantile_over_time(1.5, gauge[5m]) + increase(gauge[5m])"#;
        let warnings = same_warnings(query, "summary").await;
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert_eq!(warnings[0], QUANTILE_WARNING);
        assert!(warnings[1].starts_with(INFO_START), "{warnings:?}");
    }

    #[tokio::test]
    async fn analyze_timeseries_has_no_warnings_without_annotations() {
        let query = r#"increase(cpu_total{k="b"}[5m])"#;
        assert!(same_warnings(query, "summary").await.is_empty());
    }
}
