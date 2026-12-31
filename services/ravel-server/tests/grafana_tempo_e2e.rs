//! Real-Grafana-in-Docker e2e for the `/tempo` routes (ADR-5697).
//!
//! A pinned Grafana with a provisioned Tempo data source reads two traces from
//! an in-process `ravel-server` on `MemoryStore`: the data source's health
//! check, trace by id, TraceQL search, and the tag lists of the search
//! builder, all through Grafana's HTTP API. `tests/tempo_api.rs` replays the
//! recorded Grafana requests in-process; this file adds Grafana's own decoding
//! of Ravel's answers, which a replay cannot check.
//!
//! The Tempo plugin is bundled in the image, so `GRAFANA_IMAGE` pins it too.
//!
//! The container runs with `--network host`, as in
//! `tests/remote_write_prometheus_e2e.rs`, so it reaches the server on
//! `127.0.0.1` (Linux only). Grafana itself listens on a free loopback port.
//!
//! `#[ignore]`d by default because it needs a Docker daemon reachable by the
//! executing user and the ability to pull `GRAFANA_IMAGE`. Run explicitly with:
//!
//! ```text
//! cargo test -p ravel-server --features sql --test grafana_tempo_e2e -- --ignored
//! ```
//!
//! A failed check panics with Grafana's response body, Ravel's answer to the
//! same request sent directly, and the tail of the container's log.

#![cfg(feature = "sql")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::fmt::Debug;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as Any;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status};
use prost::Message;
use ravel_object_store::memory::MemoryStore;
use ravel_server::tempo::TraceByIdResponse;
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::TenantId;
use serde_json::{Value, json};

const TOKEN: &str = "grafana-e2e-token";
const DATASOURCE_UID: &str = "ravel-traces";

// mirror.gcr.io's copy of grafana/grafana:13.4.1, at the index digest that
// tests/fixtures/tempo/README.md records: Docker Hub's anonymous pull
// allowance is per-IP and shared across every project on a runner. The pin
// checker at deploy/metricsbench/tests/every_comparator_pins_an_image_digest.sh
// scans workflow YAML and not Rust string consts, so this digest is refreshed
// by hand, together with the fixture.
const GRAFANA_IMAGE: &str = "mirror.gcr.io/grafana/grafana:13.4.1@sha256:5733544633c2af3000acf7cb689848aaa9a87f8562d15e3f27b3f0f1341263a7";

/// Bounds the wait for `/api/health`, and then for the data source's own check.
const READY_TIMEOUT: Duration = Duration::from_secs(120);

const NS_PER_MS: u64 = 1_000_000;

const ORDER: [u8; 16] = [0x7a; 16];
const ORDER_HEX: &str = "7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a";
const RESTOCK: [u8; 16] = [0x5c; 16];
const RESTOCK_HEX: &str = "5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c5c";
const UNKNOWN_HEX: &str = "ffffffffffffffffffffffffffffffff";

const CHECKOUT: [u8; 8] = [0x11; 8];
const CHARGE: [u8; 8] = [0x22; 8];
const AUTHORIZE: [u8; 8] = [0x33; 8];
const RESTOCK_ROOT: [u8; 8] = [0x44; 8];

async fn start_test_server() -> ravel_server::Running {
    let tokens = HashMap::from([(TOKEN.to_string(), TenantId::new("acme"))]);
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let store = Arc::new(MemoryStore::new());
    let config = ServerConfig {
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
        max_flush_delay: Duration::from_secs(2),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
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
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: Duration::from_secs(7 * 86_400),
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

// ---------------------------------------------------------------------------
// The two traces
// ---------------------------------------------------------------------------

fn kv(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(Any::StringValue(value.to_string())),
        }),
        ..Default::default()
    }
}

fn service(name: &str, spans: Vec<Span>) -> ResourceSpans {
    ResourceSpans {
        resource: Some(Resource {
            attributes: vec![kv("service.name", name)],
            ..Default::default()
        }),
        scope_spans: vec![ScopeSpans {
            scope: Some(InstrumentationScope {
                name: "grafana-e2e".to_string(),
                ..Default::default()
            }),
            spans,
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// [`ORDER`], three spans in two services, and [`RESTOCK`], one span of a
/// third service, which starts ten seconds later.
fn two_traces(start_ns: u64) -> ExportTraceServiceRequest {
    let span = |trace: [u8; 16], id: [u8; 8], parent: &[u8], name: &str, from_ms, for_ms| {
        let start = start_ns + from_ms * NS_PER_MS;
        Span {
            trace_id: trace.to_vec(),
            span_id: id.to_vec(),
            parent_span_id: parent.to_vec(),
            name: name.to_string(),
            start_time_unix_nano: start,
            end_time_unix_nano: start + for_ms * NS_PER_MS,
            ..Default::default()
        }
    };
    let checkout = Span {
        kind: 2,
        ..span(ORDER, CHECKOUT, &[], "POST /checkout", 0, 800)
    };
    let charge = Span {
        kind: 3,
        ..span(ORDER, CHARGE, &CHECKOUT, "charge card", 100, 500)
    };
    let authorize = Span {
        kind: 2,
        attributes: vec![kv("payment.method", "card")],
        status: Some(Status {
            code: 2,
            message: "card declined".to_string(),
        }),
        ..span(ORDER, AUTHORIZE, &CHARGE, "authorize", 200, 300)
    };
    let restock = span(RESTOCK, RESTOCK_ROOT, &[], "restock", 10_000, 250);
    ExportTraceServiceRequest {
        resource_spans: vec![
            service("storefront", vec![checkout, charge]),
            service("payments", vec![authorize]),
            service("inventory", vec![restock]),
        ],
    }
}

// ---------------------------------------------------------------------------
// Grafana container lifecycle
// ---------------------------------------------------------------------------

/// A Grafana container and its provisioning file. Dropping it removes both, so
/// a panicking test leaks neither.
struct Grafana {
    container: String,
    config_dir: std::path::PathBuf,
    base: String,
}

impl Grafana {
    fn start(tempo_url: &str) -> Grafana {
        // Free when read; a process that takes it before Grafana binds makes
        // the health wait fail with Grafana's own bind error in the log.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a free loopback port")
            .port();
        let name = format!("ravel-grafana-tempo-e2e-{}", std::process::id());
        let config_dir = std::env::temp_dir().join(&name);
        std::fs::create_dir_all(&config_dir).expect("create the provisioning directory");
        let provisioning = config_dir.join("ravel.yaml");
        std::fs::write(
            &provisioning,
            format!(
                r#"apiVersion: 1
datasources:
  - name: Ravel traces
    uid: {DATASOURCE_UID}
    type: tempo
    access: proxy
    url: {tempo_url}
    jsonData:
      httpHeaderName1: Authorization
    secureJsonData:
      httpHeaderValue1: Bearer {TOKEN}
"#
            ),
        )
        .expect("write the provisioning file");

        let grafana = Grafana {
            container: name,
            config_dir,
            base: format!("http://127.0.0.1:{port}"),
        };
        // No `--rm`: a Grafana that exits early must keep its log.
        let output = Command::new("docker")
            .args(["run", "-d", "--network", "host"])
            .args(["--name", &grafana.container])
            .args(["-e", "GF_SERVER_HTTP_ADDR=127.0.0.1"])
            .args(["-e", &format!("GF_SERVER_HTTP_PORT={port}")])
            .args(["-e", "GF_AUTH_ANONYMOUS_ENABLED=true"])
            .args(["-e", "GF_AUTH_ANONYMOUS_ORG_ROLE=Admin"])
            .args(["-e", "GF_ANALYTICS_REPORTING_ENABLED=false"])
            .args(["-e", "GF_ANALYTICS_CHECK_FOR_UPDATES=false"])
            .args(["-e", "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false"])
            // Keeps the Tempo plugin at the version the image bundles.
            .args(["-e", "GF_PLUGINS_PREINSTALL_DISABLED=true"])
            .arg("-v")
            .arg(format!(
                "{}:/etc/grafana/provisioning/datasources/ravel.yaml:ro",
                provisioning.display()
            ))
            .arg(GRAFANA_IMAGE)
            .output()
            .expect("docker must be runnable in an environment that executes this ignored test");
        assert!(
            output.status.success(),
            "docker run failed to start Grafana: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        grafana
    }

    fn log_tail(&self) -> String {
        Command::new("docker")
            .args(["logs", "--tail", "80", &self.container])
            .output()
            .map(|out| {
                format!(
                    "{}{}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                )
            })
            .unwrap_or_else(|err| format!("docker logs failed: {err}"))
    }
}

impl Drop for Grafana {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.container])
            .output();
        let _ = std::fs::remove_dir_all(&self.config_dir);
    }
}

// ---------------------------------------------------------------------------
// Requests through Grafana, and what a failed check prints
// ---------------------------------------------------------------------------

/// The request Grafana makes to Ravel for one of its own, sent again on a
/// failure.
#[derive(Clone)]
struct Direct {
    path: &'static str,
    params: Vec<(&'static str, String)>,
    accept: &'static str,
}

impl Direct {
    fn new(path: &'static str, accept: &'static str, params: &[(&'static str, &str)]) -> Direct {
        Direct {
            path,
            accept,
            params: params.iter().map(|(k, v)| (*k, v.to_string())).collect(),
        }
    }
}

/// One answer of Grafana, and the request to Ravel behind it.
struct Answer {
    request: String,
    status: u16,
    body: String,
    direct: Direct,
}

struct Failure {
    what: String,
    grafana: String,
    direct: Direct,
}

impl Answer {
    fn fail(&self, what: impl Into<String>) -> Failure {
        Failure {
            what: what.into(),
            grafana: format!("{}\nHTTP {}\n{}", self.request, self.status, self.body),
            direct: self.direct.clone(),
        }
    }

    fn same<T: PartialEq + Debug>(&self, what: &str, got: T, want: T) -> Result<(), Failure> {
        if got == want {
            Ok(())
        } else {
            Err(self.fail(format!("{what}:\n   got {got:?}\n  want {want:?}")))
        }
    }

    fn json(&self) -> Result<Value, Failure> {
        serde_json::from_str(&self.body).map_err(|err| self.fail(format!("not JSON: {err}")))
    }

    /// The one frame of query `A`, as its columns by name.
    fn columns(&self) -> Result<HashMap<String, Vec<Value>>, Failure> {
        self.same("status of the query", self.status, 200)?;
        let body = self.json()?;
        let result = &body["results"]["A"];
        if !result["error"].is_null() {
            return Err(self.fail("the query failed"));
        }
        match result["frames"].as_array().map(Vec::as_slice) {
            Some([frame]) => columns(frame).ok_or_else(|| self.fail("a frame without columns")),
            _ => Err(self.fail("the query did not return one frame")),
        }
    }

    /// One row per entry of the frame, holding the `names` columns.
    fn rows(&self, names: &[&str]) -> Result<Vec<Value>, Failure> {
        rows(&self.columns()?, names).ok_or_else(|| self.fail(format!("columns {names:?} missing")))
    }

    /// The error of query `A`.
    fn error(&self) -> Result<String, Failure> {
        match &self.json()?["results"]["A"]["error"] {
            Value::String(error) => Ok(error.clone()),
            _ => Err(self.fail("the query returned no error")),
        }
    }
}

fn columns(frame: &Value) -> Option<HashMap<String, Vec<Value>>> {
    let fields = frame["schema"]["fields"].as_array()?;
    let values = frame["data"]["values"].as_array()?;
    if fields.len() != values.len() {
        return None;
    }
    fields
        .iter()
        .zip(values)
        .map(|(field, column)| {
            Some((
                field["name"].as_str()?.to_string(),
                column.as_array()?.clone(),
            ))
        })
        .collect()
}

fn rows(columns: &HashMap<String, Vec<Value>>, names: &[&str]) -> Option<Vec<Value>> {
    let picked: Vec<&Vec<Value>> = names
        .iter()
        .map(|name| columns.get(*name))
        .collect::<Option<_>>()?;
    let len = picked.first()?.len();
    if picked.iter().any(|column| column.len() != len) {
        return None;
    }
    Some(
        (0..len)
            .map(|row| Value::Array(picked.iter().map(|column| column[row].clone()).collect()))
            .collect(),
    )
}

struct Run {
    client: reqwest::Client,
    grafana: Grafana,
    /// The data source's URL, `http://<ravel>/tempo`.
    tempo: String,
    /// The queried hour, in unix seconds.
    from: u64,
    to: u64,
}

impl Run {
    async fn send(
        &self,
        request: reqwest::RequestBuilder,
        described: String,
        direct: Direct,
    ) -> Result<Answer, Failure> {
        let failed = |err: reqwest::Error| Failure {
            what: format!("no answer from Grafana: {err}"),
            grafana: described.clone(),
            direct: direct.clone(),
        };
        let response = request.send().await.map_err(failed)?;
        let status = response.status().as_u16();
        let body = response.text().await.map_err(failed)?;
        eprintln!("PROBE {described}\n  {status} {body}");
        Ok(Answer {
            request: described,
            status,
            body,
            direct,
        })
    }

    async fn get(&self, path: &str, direct: Direct) -> Result<Answer, Failure> {
        let request = self.client.get(format!("{}{path}", self.grafana.base));
        self.send(request, format!("GET {path}"), direct).await
    }

    /// `POST /api/ds/query` with one query, `A`, over the hour.
    async fn query(&self, query_type: &str, query: &str) -> Result<Answer, Failure> {
        let (from, to) = (self.from.to_string(), self.to.to_string());
        let window = [("start", from.as_str()), ("end", to.as_str())];
        let direct = if query_type == "traceId" {
            let path = match query {
                ORDER_HEX => "/api/v2/traces/7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a",
                UNKNOWN_HEX => "/api/v2/traces/ffffffffffffffffffffffffffffffff",
                other => panic!("no direct path for {other}"),
            };
            Direct::new(path, "application/protobuf", &window)
        } else {
            let params = [("q", query), ("limit", "20"), window[0], window[1]];
            Direct::new("/api/search", "application/json", &params)
        };
        let body = json!({
            "from": (self.from * 1_000).to_string(),
            "to": (self.to * 1_000).to_string(),
            "queries": [{
                "refId": "A",
                "datasource": {"type": "tempo", "uid": DATASOURCE_UID},
                "queryType": query_type,
                "query": query,
                "limit": 20,
                "tableType": "traces",
            }],
        });
        let request = self
            .client
            .post(format!("{}/api/ds/query", self.grafana.base))
            .json(&body);
        self.send(request, format!("POST /api/ds/query {body}"), direct)
            .await
    }

    /// Ravel's own answer to `direct`, as text.
    async fn directly(&self, direct: &Direct) -> String {
        let sent = self
            .client
            .get(format!("{}{}", self.tempo, direct.path))
            .bearer_auth(TOKEN)
            .header("accept", direct.accept)
            .query(&direct.params)
            .send()
            .await;
        let response = match sent {
            Ok(response) => response,
            Err(err) => return format!("no answer: {err}"),
        };
        let head = format!(
            "GET /tempo{} {:?}\nHTTP {} {:?}",
            direct.path,
            direct.params,
            response.status(),
            response.headers().get("content-type")
        );
        let protobuf = response.status() == 200 && direct.accept == "application/protobuf";
        let body = match response.bytes().await {
            Err(err) => format!("no body: {err}"),
            Ok(body) if protobuf => format!("{:?}", TraceByIdResponse::decode(body)),
            Ok(body) => String::from_utf8_lossy(&body).into_owned(),
        };
        format!("{head}\n{body}")
    }

    /// Asks `path` until `ready` accepts the answer, and fails with the last
    /// answer after [`READY_TIMEOUT`].
    async fn wait_for(&self, path: &str, ready: impl Fn(&Answer) -> bool) -> Result<(), Failure> {
        let echo = Direct::new("/api/echo", "*/*", &[]);
        let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
        loop {
            let last = match self.get(path, echo.clone()).await {
                Ok(answer) if ready(&answer) => return Ok(()),
                Ok(answer) => answer.fail(format!("not ready within {READY_TIMEOUT:?}")),
                Err(failure) => failure,
            };
            if tokio::time::Instant::now() >= deadline {
                return Err(last);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

// ---------------------------------------------------------------------------
// The checks
// ---------------------------------------------------------------------------

async fn check_all(run: &Run) -> Result<(), Failure> {
    run.wait_for("/api/health", |answer| answer.status == 200)
        .await?;
    // A plugin that is still loading fails this check for a moment, so it is
    // asked again until it is OK.
    run.wait_for(
        &format!("/api/datasources/uid/{DATASOURCE_UID}/health"),
        |answer| {
            answer.status == 200
                && answer
                    .json()
                    .is_ok_and(|body| body["status"] == json!("OK"))
        },
    )
    .await?;

    check_trace_by_id(run).await?;
    check_search(run).await?;
    check_tags(run).await
}

async fn check_trace_by_id(run: &Run) -> Result<(), Failure> {
    let found = run.query("traceId", ORDER_HEX).await?;
    let mut spans = found.rows(&[
        "spanID",
        "parentSpanID",
        "operationName",
        "serviceName",
        "kind",
        "statusCode",
        "statusMessage",
        "duration",
        "traceID",
    ])?;
    spans.sort_by_key(|span| span[0].as_str().map(str::to_string));
    let (checkout, charge, authorize) =
        ("1111111111111111", "2222222222222222", "3333333333333333");
    found.same(
        "the spans of the trace",
        spans,
        vec![
            json!([
                checkout,
                "",
                "POST /checkout",
                "storefront",
                "server",
                0,
                "",
                800,
                ORDER_HEX
            ]),
            json!([
                charge,
                checkout,
                "charge card",
                "storefront",
                "client",
                0,
                "",
                500,
                ORDER_HEX
            ]),
            json!([
                authorize,
                charge,
                "authorize",
                "payments",
                "server",
                2,
                "card declined",
                300,
                ORDER_HEX
            ]),
        ],
    )?;

    let unknown = run.query("traceId", UNKNOWN_HEX).await?;
    let error = unknown.error()?;
    let not_found = format!("trace with id {UNKNOWN_HEX} not found in the selected time range");
    if !error.contains(&not_found) {
        return Err(unknown.fail(format!("the error is not {not_found:?}")));
    }
    Ok(())
}

async fn check_search(run: &Run) -> Result<(), Failure> {
    const LISTED: [&str; 5] = [
        "traceID",
        "traceService",
        "traceName",
        "traceDuration",
        "startTime",
    ];
    let start_ms = (run.to - 60) * 1_000;
    let order = json!([ORDER_HEX, "storefront", "POST /checkout", 800, start_ms]);
    let restock = json!([RESTOCK_HEX, "inventory", "restock", 250, start_ms + 10_000]);

    let all = run.query("traceql", "{}").await?;
    all.same(
        "the traces of {}, newest first",
        all.rows(&LISTED)?,
        vec![restock.clone(), order.clone()],
    )?;

    let every_field = r#"{resource.service.name="payments" && name="authorize" && status=error && duration>100ms && duration<2s && span.payment.method="card"}"#;
    let one = run.query("traceql", every_field).await?;
    one.same(
        "the trace that meets every condition",
        one.rows(&LISTED)?,
        vec![order.clone()],
    )?;
    let nested = one.columns()?["nested"].clone();
    let spans = nested
        .first()
        .and_then(|frames| columns(&frames[0]))
        .and_then(|columns| rows(&columns, &["spanID", "name", "payment.method"]))
        .ok_or_else(|| one.fail("the trace lists no matched spans"))?;
    one.same(
        "the matched spans",
        spans,
        vec![json!(["3333333333333333", "authorize", "card"])],
    )?;

    let two_services =
        r#"{(resource.service.name="payments" || resource.service.name="inventory")}"#;
    let both = run.query("traceql", two_services).await?;
    both.same(
        "the traces of either service, newest first",
        both.rows(&LISTED)?,
        vec![restock, order],
    )?;

    let regex = run
        .query("traceql", r#"{resource.service.name=~"pay.*"}"#)
        .await?;
    let error = regex.error()?;
    // Ravel's JSON body arrives inside the message with its quotes escaped.
    let refusal = r#"unsupported at byte 22: the operator \"=~\""#;
    if !error.contains(refusal) {
        return Err(regex.fail(format!("the error does not carry {refusal:?}")));
    }
    Ok(())
}

async fn check_tags(run: &Run) -> Result<(), Failure> {
    let resources = format!("/api/datasources/uid/{DATASOURCE_UID}/resources");
    let accept = "application/json, text/plain, */*";

    let limit = ("limit", "5000");
    let names = run
        .get(
            &format!("{resources}/tags?limit=5000"),
            Direct::new("/api/v2/search/tags", accept, &[limit]),
        )
        .await?;
    names.same("status of the tag names", names.status, 200)?;
    names.same(
        "the tag names",
        names.json()?["scopes"].clone(),
        json!([
            {"name": "intrinsic", "tags": ["duration", "name", "status"]},
            {"name": "resource", "tags": ["service.name"]},
            {"name": "span", "tags": []},
        ]),
    )?;

    let values = run
        .get(
            &format!("{resources}/tag-values?limit=5000&tag=resource.service.name"),
            Direct::new(
                "/api/v2/search/tag/resource.service.name/values",
                accept,
                &[limit, ("tag", "resource.service.name")],
            ),
        )
        .await?;
    values.same("status of the tag values", values.status, 200)?;
    values.same(
        "the service names",
        values.json()?["tagValues"].clone(),
        json!([
            {"type": "string", "value": "inventory"},
            {"type": "string", "value": "payments"},
            {"type": "string", "value": "storefront"},
        ]),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a Docker daemon reachable by this user and the GRAFANA_IMAGE image"]
async fn grafana_reads_traces_and_searches_from_ravel() {
    let running = start_test_server().await;
    let ravel = format!("http://{}", running.http_addr);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("client");

    // Started before the hour is fixed: a pull can take minutes.
    let tempo = format!("{ravel}/tempo");
    let grafana = Grafana::start(&tempo);
    let to = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs();

    let export = client
        .post(format!("{ravel}/v1/traces"))
        .bearer_auth(TOKEN)
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "strict")
        .body(two_traces((to - 60) * 1_000 * NS_PER_MS).encode_to_vec())
        .send()
        .await
        .expect("export sent");
    assert_eq!(export.status().as_u16(), 200, "the traces are ingested");

    let run = Run {
        client,
        grafana,
        tempo,
        from: to - 3_600,
        to,
    };
    if let Err(failure) = check_all(&run).await {
        let direct = run.directly(&failure.direct).await;
        panic!(
            "{}\n\n--- Grafana\n{}\n\n--- Ravel, asked directly\n{direct}\n\n--- Grafana log tail\n{}",
            failure.what,
            failure.grafana,
            run.grafana.log_tail()
        );
    }
    drop(run);

    running.shutdown().await.expect("graceful shutdown");
}
