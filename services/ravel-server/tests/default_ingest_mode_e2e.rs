//! `--default-ingest-mode` end to end (ADR-5361), through `ravel_server::start`
//! and its real listeners: what an OTLP or OTAP request that names no
//! acknowledgement mode gets under each default, what a header, an
//! idempotency key and Prometheus Remote Write get regardless, and what a
//! crash before the flush does to a buffered acknowledgement. Also what each
//! surface reports about the mode it used (ADR-5479 decision 2): the
//! `x-ravel-effective-ingest-mode` response value and
//! `ravel_ingest_acknowledgements_total`. And what
//! `--required-ingest-mode strict` does to a request that names `buffered`
//! (decision 3).
//!
//! Strict requests here flush on arrival (`--strict-flush-policy arrival`),
//! so a strict answer does not wait for the 2 s priority clock. A buffered
//! write in these tests is far below `min_flush_bytes`, so it sits on the
//! 40 s idle clock, and every "not yet stored" assertion runs well inside it.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use ravel_catalog::provisioning_key;
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions, list_all};
use ravel_server::config::{DefaultIngestMode, RequiredIngestMode, StrictFlushPolicy};
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::{Signal, TenantId};

const TOKEN: &str = "testtoken";
const TENANT: &str = "acme";
const COMMIT_TOKEN: &str = "x-ravel-commit-token";
const MODE: &str = "x-ravel-ingest-mode";
const EFFECTIVE_MODE: &str = "x-ravel-effective-ingest-mode";
const KEY: &str = "x-ravel-idempotency-key";

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos() as i64
}

#[derive(Debug, Clone, Copy)]
enum Sig {
    Metrics,
    Logs,
    Traces,
}

const SIGNALS: [Sig; 3] = [Sig::Metrics, Sig::Logs, Sig::Traces];

impl Sig {
    fn path(self) -> &'static str {
        match self {
            Sig::Metrics => "/v1/metrics",
            Sig::Logs => "/v1/logs",
            Sig::Traces => "/v1/traces",
        }
    }

    /// The signal's segment in the data-object key layout.
    fn segment(self) -> &'static str {
        match self {
            Sig::Metrics => "m",
            Sig::Logs => "l",
            Sig::Traces => "s",
        }
    }

    fn body(self, ts_ns: i64) -> Vec<u8> {
        match self {
            Sig::Metrics => metrics_request(ts_ns).encode_to_vec(),
            Sig::Logs => ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    scope_logs: vec![ScopeLogs {
                        log_records: vec![LogRecord {
                            time_unix_nano: ts_ns as u64,
                            body: Some(AnyValue {
                                value: Some(AnyValueKind::StringValue("checkout".to_string())),
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
            Sig::Traces => ExportTraceServiceRequest {
                resource_spans: vec![ResourceSpans {
                    scope_spans: vec![ScopeSpans {
                        spans: vec![Span {
                            trace_id: vec![7u8; 16],
                            span_id: vec![3u8; 8],
                            name: "checkout".to_string(),
                            start_time_unix_nano: ts_ns as u64,
                            end_time_unix_nano: ts_ns as u64 + 1_000,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            }
            .encode_to_vec(),
        }
    }
}

fn metrics_request(ts_ns: i64) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "default_mode_gauge".to_string(),
                    data: Some(MetricData::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: ts_ns as u64,
                            value: Some(NumberValue::AsDouble(1.5)),
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn tenant_hash() -> String {
    TenantId::new(TENANT).hash().to_hex()
}

/// How many data objects `store` holds for `sig`.
async fn data_objects(store: &MemoryStore, sig: Sig) -> usize {
    let prefix = format!("t/{}/{}/l0/", tenant_hash(), sig.segment());
    list_all(store, &prefix)
        .await
        .expect("list data objects")
        .len()
}

/// How many commit records `store` holds for `sig`.
async fn commit_records(store: &MemoryStore, sig: Sig) -> usize {
    list_all(store, &commit_prefix(sig))
        .await
        .expect("list commit records")
        .len()
}

fn commit_prefix(sig: Sig) -> String {
    format!("t/{}/{}/c/", tenant_hash(), sig.segment())
}

/// How many idempotency markers `store` holds for `sig`.
async fn markers(store: &MemoryStore, sig: Sig) -> usize {
    let prefix = format!("t/{}/{}/idem/", tenant_hash(), sig.segment());
    list_all(store, &prefix).await.expect("list markers").len()
}

async fn log_markers(store: &MemoryStore) -> usize {
    markers(store, Sig::Logs).await
}

async fn start(default: DefaultIngestMode, store: Arc<MemoryStore>) -> ravel_server::Running {
    start_in(Mode::All, default, store).await
}

async fn start_in(
    mode: Mode,
    default: DefaultIngestMode,
    store: Arc<MemoryStore>,
) -> ravel_server::Running {
    start_with(server_config(mode, default), store).await
}

async fn start_with<S: ObjectStoreBackend + 'static>(
    config: ServerConfig,
    store: Arc<S>,
) -> ravel_server::Running {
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

fn server_config(mode: Mode, default: DefaultIngestMode) -> ServerConfig {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: StrictFlushPolicy::Arrival,
        default_ingest_mode: default,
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
        mode,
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
        otap: cfg!(feature = "otap"),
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
    }
}

/// What a client sees of one OTLP/HTTP export.
#[derive(Debug)]
struct Answer {
    status: u16,
    token: Option<String>,
    /// The `x-ravel-effective-ingest-mode` value.
    effective: Option<String>,
}

async fn post(base: &str, sig: Sig, mode: Option<&str>, key: Option<&str>, ts_ns: i64) -> Answer {
    let mut headers: Vec<(&'static str, &[u8])> = Vec::new();
    if let Some(mode) = mode {
        headers.push((MODE, mode.as_bytes()));
    }
    if let Some(key) = key {
        headers.push((KEY, key.as_bytes()));
    }
    post_raw(base, sig, &headers, ts_ns).await
}

/// [`post`] with `headers` sent as given, in order: a name may repeat and a
/// value need not be text.
async fn post_raw(base: &str, sig: Sig, headers: &[(&'static str, &[u8])], ts_ns: i64) -> Answer {
    post_body(base, sig, headers, sig.body(ts_ns)).await
}

async fn post_body(
    base: &str,
    sig: Sig,
    headers: &[(&'static str, &[u8])],
    body: Vec<u8>,
) -> Answer {
    let mut request = reqwest::Client::new()
        .post(format!("{base}{}", sig.path()))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .body(body);
    for (name, value) in headers {
        request = request.header(
            *name,
            reqwest::header::HeaderValue::from_bytes(value).expect("a valid header value"),
        );
    }
    let response = request.send().await.expect("export completes");
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .map(|value| value.to_str().expect("ascii value").to_string())
    };
    Answer {
        status: response.status().as_u16(),
        token: header(COMMIT_TOKEN),
        effective: header(EFFECTIVE_MODE),
    }
}

/// Reachability: under the default configuration an OTLP/HTTP export of
/// each signal with no mode header is answered 200 with no commit token, and
/// nothing of it is in object storage when the answer arrives. The same
/// export with `x-ravel-ingest-mode: strict` returns a token, and its data
/// object is in the store before the response.
#[tokio::test]
async fn http_exports_are_buffered_by_default_and_strict_on_request() {
    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::default(), store.clone()).await;
    let base = format!("http://{}", running.http_addr);

    for sig in SIGNALS {
        let answer = post(&base, sig, None, None, now_ns()).await;
        assert_eq!(answer.status, 200, "{sig:?}");
        assert_eq!(
            answer.token, None,
            "{sig:?}: a buffered answer has no token"
        );
        assert_eq!(
            data_objects(&store, sig).await,
            0,
            "{sig:?}: a buffered answer comes before the flush"
        );
    }

    for sig in SIGNALS {
        let answer = post(&base, sig, Some("strict"), None, now_ns()).await;
        assert_eq!(answer.status, 200, "{sig:?}");
        assert!(
            answer.token.as_deref().is_some_and(|t| !t.is_empty()),
            "{sig:?}: a strict answer carries a commit token"
        );
        assert!(
            data_objects(&store, sig).await >= 1,
            "{sig:?}: a strict answer comes after the data object is stored"
        );
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// Data objects per signal (metrics, logs, traces) left in object storage
/// after a process that took one export on every surface (OTLP/HTTP for each
/// signal, OTLP/gRPC metrics, and OTAP metrics when the feature is built),
/// each sent with `mode` as its `x-ravel-ingest-mode` (none for `None`),
/// stayed up three seconds (longer than the 2 s priority clock) and then
/// stopped without a graceful shutdown, which would flush its buffers.
/// Asserts each export was acknowledged, with a commit token exactly when
/// `strict` says it should be.
fn objects_after_a_process_drop(
    default: DefaultIngestMode,
    mode: Option<&'static str>,
    strict: bool,
) -> [usize; 3] {
    let store = Arc::new(MemoryStore::new());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let running = start(default, store.clone()).await;
        let base = format!("http://{}", running.http_addr);
        for sig in SIGNALS {
            let answer = post(&base, sig, mode, None, now_ns()).await;
            assert_eq!(answer.status, 200, "{sig:?}: acknowledged");
            assert_eq!(answer.token.is_some(), strict, "{sig:?}");
        }
        let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");
        assert_eq!(
            grpc_metrics_export(grpc_addr, mode).await.is_some(),
            strict,
            "gRPC"
        );
        #[cfg(feature = "otap")]
        {
            let metadata: &[(&'static str, &[u8])] = match mode {
                Some(mode) => &[(MODE, mode.as_bytes())],
                None => &[],
            };
            let status = otap::send_one(grpc_addr, metadata).await;
            assert_eq!(
                status.status_code,
                ravel_otap::proto::experimental::arrow::v1::StatusCode::Ok as i32
            );
            assert_eq!(!status.status_message.is_empty(), strict, "OTAP");
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
        std::mem::forget(running);
    });
    runtime.shutdown_background();

    let after = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    after.block_on(async {
        let mut counts = [0; 3];
        for (count, sig) in counts.iter_mut().zip(SIGNALS) {
            *count = data_objects(&store, sig).await;
        }
        counts
    })
}

/// One strict metrics export each from OTLP/HTTP, OTLP/gRPC and, when
/// built, OTAP; one each of logs and traces. Each strict export flushes on
/// arrival into its own object.
const STRICT_OBJECTS: [usize; 3] = [2 + cfg!(feature = "otap") as usize, 1, 1];

/// A process that stops before the flush loses what it acknowledged in
/// buffered mode, on every surface: nothing of the acknowledged exports is
/// in object storage.
#[test]
fn a_process_drop_before_the_flush_loses_buffered_acknowledged_writes() {
    assert_eq!(
        objects_after_a_process_drop(DefaultIngestMode::default(), None, false),
        [0, 0, 0]
    );
}

/// The same process drop keeps every strict acknowledgement, whether the
/// export asked for strict by header or the process default is strict.
#[test]
fn a_process_drop_keeps_strict_acknowledged_writes() {
    assert_eq!(
        objects_after_a_process_drop(DefaultIngestMode::default(), Some("strict"), true),
        STRICT_OBJECTS,
        "strict by header"
    );
    assert_eq!(
        objects_after_a_process_drop(DefaultIngestMode::Strict, None, true),
        STRICT_OBJECTS,
        "strict by flag"
    );
}

/// `--default-ingest-mode strict`: an export with no mode header is
/// answered with a commit token, on OTLP/HTTP for each signal and on
/// OTLP/gRPC, and `x-ravel-ingest-mode: buffered` still opts out.
#[tokio::test]
async fn the_strict_default_answers_a_headerless_export_with_a_token() {
    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::Strict, store.clone()).await;
    let base = format!("http://{}", running.http_addr);

    for sig in SIGNALS {
        let answer = post(&base, sig, None, None, now_ns()).await;
        assert_eq!(answer.status, 200, "{sig:?}");
        assert!(answer.token.is_some(), "{sig:?}: strict by default");
        assert!(data_objects(&store, sig).await >= 1, "{sig:?}");
    }
    let answer = post(&base, Sig::Logs, Some("buffered"), None, now_ns()).await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.token, None, "the header opts out of the default");

    let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");
    for sig in SIGNALS {
        assert!(
            grpc_export(grpc_addr, sig, &[], now_ns())
                .await
                .expect("export accepted")
                .is_some(),
            "{sig:?}: a headerless gRPC export is strict under the strict default"
        );
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// Exports one gauge over OTLP/gRPC and returns the commit token the
/// response metadata carries, if any.
async fn grpc_metrics_export(
    grpc_addr: std::net::SocketAddr,
    mode: Option<&'static str>,
) -> Option<String> {
    let metadata: &[(&'static str, &[u8])] = match mode {
        Some(mode) => &[(MODE, mode.as_bytes())],
        None => &[],
    };
    grpc_export(grpc_addr, Sig::Metrics, metadata, now_ns())
        .await
        .expect("export accepted")
}

/// Exports one `sig` record over OTLP/gRPC with `metadata` appended in
/// order (a name may repeat and a value need not be text), and returns the
/// commit token the response metadata carries, if any, or the refusal.
async fn grpc_export(
    grpc_addr: std::net::SocketAddr,
    sig: Sig,
    metadata: &[(&'static str, &[u8])],
    ts_ns: i64,
) -> Result<Option<String>, tonic::Status> {
    let response = grpc_export_metadata(grpc_addr, sig, metadata, ts_ns).await?;
    Ok(metadata_text(&response, COMMIT_TOKEN))
}

fn metadata_text(metadata: &tonic::metadata::MetadataMap, name: &str) -> Option<String> {
    metadata
        .get(name)
        .map(|value| value.to_str().expect("ascii value").to_string())
}

/// [`grpc_export`], returning the whole response metadata.
async fn grpc_export_metadata(
    grpc_addr: std::net::SocketAddr,
    sig: Sig,
    metadata: &[(&'static str, &[u8])],
    ts_ns: i64,
) -> Result<tonic::metadata::MetadataMap, tonic::Status> {
    use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
    use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;

    fn prepare<T>(message: T, metadata: &[(&'static str, &[u8])]) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {TOKEN}").parse().expect("valid metadata"),
        );
        for (name, value) in metadata {
            request.metadata_mut().append(
                *name,
                tonic::metadata::MetadataValue::try_from(*value).expect("a valid metadata value"),
            );
        }
        request
    }
    let endpoint = format!("http://{grpc_addr}");
    let body = sig.body(ts_ns);
    let response_metadata = match sig {
        Sig::Metrics => MetricsServiceClient::connect(endpoint)
            .await
            .expect("connect to gRPC listener")
            .export(prepare(
                ExportMetricsServiceRequest::decode(body.as_slice()).expect("metrics request"),
                metadata,
            ))
            .await?
            .metadata()
            .clone(),
        Sig::Logs => LogsServiceClient::connect(endpoint)
            .await
            .expect("connect to gRPC listener")
            .export(prepare(
                ExportLogsServiceRequest::decode(body.as_slice()).expect("logs request"),
                metadata,
            ))
            .await?
            .metadata()
            .clone(),
        Sig::Traces => TraceServiceClient::connect(endpoint)
            .await
            .expect("connect to gRPC listener")
            .export(prepare(
                ExportTraceServiceRequest::decode(body.as_slice()).expect("trace request"),
                metadata,
            ))
            .await?
            .metadata()
            .clone(),
    };
    Ok(response_metadata)
}

/// Reachability on OTLP/gRPC, for each signal: under the default
/// configuration a headerless export succeeds with no commit token and
/// stores nothing yet; the same export asking for strict returns one, with
/// its data object stored before the answer.
#[tokio::test]
async fn grpc_export_is_buffered_by_default_and_strict_on_request() {
    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::default(), store.clone()).await;
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");

    for sig in SIGNALS {
        let token = grpc_export(grpc_addr, sig, &[], now_ns())
            .await
            .expect("export accepted");
        assert_eq!(token, None, "{sig:?}: a buffered answer has no token");
        assert_eq!(
            data_objects(&store, sig).await,
            0,
            "{sig:?}: a buffered answer comes before the flush"
        );
    }
    for sig in SIGNALS {
        let token = grpc_export(grpc_addr, sig, &[(MODE, b"strict")], now_ns())
            .await
            .expect("export accepted");
        assert!(token.is_some(), "{sig:?}: a strict answer carries a token");
        assert!(data_objects(&store, sig).await >= 1, "{sig:?}");
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// A mode header sent twice with different values is strict in either
/// order, over OTLP/HTTP and OTLP/gRPC for each signal, under the buffered
/// default; the same known value twice reads as that value.
#[tokio::test]
async fn a_repeated_mode_header_is_strict_unless_its_values_agree() {
    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::Buffered, store.clone()).await;
    let base = format!("http://{}", running.http_addr);
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");

    let rows: [(&[&[u8]], bool); 4] = [
        (&[b"strict", b"buffered"], true),
        (&[b"buffered", b"strict"], true),
        (&[b"buffered", b"buffered"], false),
        (&[b"strict", b"strict"], true),
    ];
    for sig in SIGNALS {
        for (values, strict) in rows {
            let headers: Vec<(&'static str, &[u8])> =
                values.iter().map(|value| (MODE, *value)).collect();
            let http = post_raw(&base, sig, &headers, now_ns()).await;
            assert_eq!(http.status, 200, "{sig:?} {values:?}");
            assert_eq!(http.token.is_some(), strict, "HTTP {sig:?} {values:?}");
            let grpc = grpc_export(grpc_addr, sig, &headers, now_ns())
                .await
                .expect("export accepted");
            assert_eq!(grpc.is_some(), strict, "gRPC {sig:?} {values:?}");
        }
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// An idempotency key that is not text, sent over OTLP/gRPC with no mode,
/// works as it does over HTTP: the logs export is strict under the buffered
/// default, gets a commit token and writes its marker, and a retry with the
/// same key replays that token and stores nothing new.
#[tokio::test]
async fn a_grpc_export_keyed_with_non_text_bytes_is_strict_and_its_retry_stores_nothing() {
    const NON_TEXT_KEY: &[u8] = b"order-\xff-3";

    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::Buffered, store.clone()).await;
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");

    let ts = now_ns();
    let token = grpc_export(grpc_addr, Sig::Logs, &[(KEY, NON_TEXT_KEY)], ts)
        .await
        .expect("export accepted")
        .expect("a non-text key without a mode is strict");
    assert_eq!(
        log_markers(&store).await,
        1,
        "the strict keyed export marks"
    );
    let objects = data_objects(&store, Sig::Logs).await;
    assert!(objects >= 1);

    let retry = grpc_export(grpc_addr, Sig::Logs, &[(KEY, NON_TEXT_KEY)], ts)
        .await
        .expect("retry accepted");
    assert_eq!(retry.as_deref(), Some(token.as_str()), "replayed");
    assert_eq!(
        data_objects(&store, Sig::Logs).await,
        objects,
        "nothing new"
    );
    assert_eq!(log_markers(&store).await, 1);

    running.shutdown().await.expect("graceful shutdown");
}

/// A key over the 128-byte limit that is not text is refused on both
/// transports, for logs and traces, before anything is stored: 400 over
/// HTTP and INVALID_ARGUMENT over gRPC.
#[tokio::test]
async fn an_over_long_non_text_key_is_refused_on_both_transports() {
    let mut key = vec![b'k'; 128];
    key.push(0xff);

    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::Buffered, store.clone()).await;
    let base = format!("http://{}", running.http_addr);
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");

    for sig in [Sig::Logs, Sig::Traces] {
        let http = post_raw(&base, sig, &[(KEY, key.as_slice())], now_ns()).await;
        assert_eq!(http.status, 400, "HTTP {sig:?}");
        let status = grpc_export(grpc_addr, sig, &[(KEY, key.as_slice())], now_ns())
            .await
            .expect_err("an over-long key is refused");
        assert_eq!(
            status.code(),
            tonic::Code::InvalidArgument,
            "gRPC {sig:?}: {status:?}"
        );
        assert!(
            status.message().contains("129 bytes"),
            "gRPC {sig:?}: {status:?}"
        );
        assert_eq!(data_objects(&store, sig).await, 0, "{sig:?}");
    }
    assert_eq!(log_markers(&store).await, 0);

    running.shutdown().await.expect("graceful shutdown");
}

/// A logs export with an idempotency key and no mode header is strict under
/// the buffered default: it gets a commit token and writes its marker, and
/// a retry with the same key replays that token and stores nothing new. The
/// same key with `x-ravel-ingest-mode: buffered` is buffered: no token and
/// no marker.
#[tokio::test]
async fn a_keyed_export_without_a_mode_is_strict_and_its_retry_stores_nothing() {
    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::Buffered, store.clone()).await;
    let base = format!("http://{}", running.http_addr);

    let buffered = post(
        &base,
        Sig::Logs,
        Some("buffered"),
        Some("order-1"),
        now_ns(),
    )
    .await;
    assert_eq!(buffered.status, 200);
    assert_eq!(buffered.token, None, "a buffered keyed export has no token");
    assert_eq!(log_markers(&store).await, 0, "and writes no marker");

    let ts = now_ns();
    let first = post(&base, Sig::Logs, None, Some("order-2"), ts).await;
    assert_eq!(first.status, 200);
    let token = first
        .token
        .expect("a keyed export without a mode is strict");
    assert_eq!(
        log_markers(&store).await,
        1,
        "the strict keyed export marks"
    );
    let objects = data_objects(&store, Sig::Logs).await;
    assert!(objects >= 1);

    let retry = post(&base, Sig::Logs, None, Some("order-2"), ts).await;
    assert_eq!(retry.status, 200);
    assert_eq!(retry.token.as_deref(), Some(token.as_str()), "replayed");
    assert_eq!(
        data_objects(&store, Sig::Logs).await,
        objects,
        "nothing new"
    );
    assert_eq!(log_markers(&store).await, 1);

    running.shutdown().await.expect("graceful shutdown");
}

fn remote_write_body(ts_ms: i64) -> Vec<u8> {
    use ravel_remote_write::proto::prometheus::{Label, Sample, TimeSeries, WriteRequest};
    let request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".to_string(),
                    value: "rw_default_mode".to_string(),
                },
                Label {
                    name: "job".to_string(),
                    value: "demo".to_string(),
                },
            ],
            samples: vec![Sample {
                value: 2.5,
                timestamp: ts_ms,
            }],
            exemplars: vec![],
            histograms: vec![],
        }],
        metadata: vec![],
    };
    snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .expect("compress")
}

/// Prometheus Remote Write ignores `--default-ingest-mode` and
/// `--required-ingest-mode`: a write is answered with a commit token under
/// every value, names no mode and is not counted.
#[tokio::test]
async fn remote_write_is_strict_under_either_default() {
    for default in [
        DefaultIngestMode::Buffered,
        DefaultIngestMode::Strict,
        DefaultIngestMode::RequiredStrictOverBuffered,
        DefaultIngestMode::RequiredStrictOverStrict,
    ] {
        let store = Arc::new(MemoryStore::new());
        let running = start(default, store.clone()).await;
        let response = reqwest::Client::new()
            .post(format!("http://{}/api/v1/write", running.http_addr))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header(
                "content-type",
                "application/x-protobuf;proto=prometheus.WriteRequest",
            )
            .body(remote_write_body(now_ns() / 1_000_000))
            .send()
            .await
            .expect("write completes");
        assert_eq!(response.status(), 204, "{default:?}");
        assert!(
            response.headers().get(COMMIT_TOKEN).is_some(),
            "{default:?}: Remote Write is strict"
        );
        assert!(
            response.headers().get(EFFECTIVE_MODE).is_none(),
            "{default:?}: Remote Write takes no mode header and reports none"
        );
        assert_eq!(
            moved(&BTreeMap::new(), &acknowledgements(&running).await),
            [],
            "{default:?}: Remote Write is not counted"
        );
        assert!(data_objects(&store, Sig::Metrics).await >= 1, "{default:?}");
        running.shutdown().await.expect("graceful shutdown");
    }
}

const ACKNOWLEDGEMENTS: &str = "ravel_ingest_acknowledgements_total";

async fn scrape(running: &ravel_server::Running) -> String {
    reqwest::get(format!("http://{}/metrics", running.http_addr))
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text")
}

/// Every acknowledgement sample on the exposition, by its whole series text.
async fn acknowledgements(running: &ravel_server::Running) -> BTreeMap<String, u64> {
    let mut samples = BTreeMap::new();
    for line in scrape(running).await.lines() {
        if !line.starts_with(&format!("{ACKNOWLEDGEMENTS}{{")) {
            continue;
        }
        let (series, value) = line.rsplit_once(' ').expect("a sample has a value");
        let value = value.parse().expect("a counter is an integer");
        assert_eq!(samples.insert(series.to_string(), value), None, "{line}");
    }
    assert_eq!(samples.len(), 3 * 2 * 5, "one sample for each combination");
    samples
}

/// The series whose value differs between two scrapes, with its increase.
fn moved(before: &BTreeMap<String, u64>, after: &BTreeMap<String, u64>) -> Vec<(String, u64)> {
    after
        .iter()
        .map(|(series, value)| {
            let was = before.get(series).copied().unwrap_or(0);
            (series.clone(), value - was)
        })
        .filter(|(_, increase)| *increase != 0)
        .collect()
}

fn series(process_mode: &str, signal: &str, ack_mode: &str, source: &str) -> String {
    format!(
        "{ACKNOWLEDGEMENTS}{{mode=\"{process_mode}\",signal=\"{signal}\",\
         ack_mode=\"{ack_mode}\",source=\"{source}\"}}"
    )
}

impl Sig {
    /// The signal's `signal` label value.
    fn label(self) -> &'static str {
        match self {
            Sig::Metrics => "metrics",
            Sig::Logs => "logs",
            Sig::Traces => "spans",
        }
    }

    /// The signal's OTLP/gRPC export method.
    fn grpc_path(self) -> &'static str {
        match self {
            Sig::Metrics => "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
            Sig::Logs => "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
            Sig::Traces => "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
        }
    }
}

/// Sends one export of each signal over OTLP/HTTP and OTLP/gRPC, and one OTAP
/// stream when built, each with `headers`. Asserts every success names
/// `ack_mode`, carries a commit token exactly when that is strict, and moves
/// exactly one series, `(signal, ack_mode, source)`, by one.
async fn assert_every_surface_reports(
    running: &ravel_server::Running,
    headers: &[(&'static str, &[u8])],
    ack_mode: &str,
    source: &str,
) {
    let base = format!("http://{}", running.http_addr);
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds");
    for sig in SIGNALS {
        let case = format!("{sig:?} {headers:?}");
        let want = [(series("all", sig.label(), ack_mode, source), 1)];

        let before = acknowledgements(running).await;
        let answer = post_raw(&base, sig, headers, now_ns()).await;
        assert_eq!(answer.status, 200, "HTTP {case}");
        assert_eq!(answer.effective.as_deref(), Some(ack_mode), "HTTP {case}");
        assert_eq!(answer.token.is_some(), ack_mode == "strict", "HTTP {case}");
        let between = acknowledgements(running).await;
        assert_eq!(moved(&before, &between), want, "HTTP {case}");

        // A key marks its (tenant, signal), so the gRPC export takes another.
        let grpc_headers: Vec<(&'static str, &[u8])> = headers
            .iter()
            .map(|&(name, value)| (name, if name == KEY { b"grpc-key" } else { value }))
            .collect();
        let metadata = grpc_export_metadata(grpc_addr, sig, &grpc_headers, now_ns())
            .await
            .expect("export accepted");
        assert_eq!(
            metadata_text(&metadata, EFFECTIVE_MODE).as_deref(),
            Some(ack_mode),
            "gRPC {case}"
        );
        assert_eq!(
            metadata.contains_key(COMMIT_TOKEN),
            ack_mode == "strict",
            "gRPC {case}"
        );
        let after = acknowledgements(running).await;
        assert_eq!(moved(&between, &after), want, "gRPC {case}");
    }
    #[cfg(feature = "otap")]
    otap::assert_reports_mode(running, headers, ack_mode, source).await;
}

/// Sends `sig`'s export method a message whose only field is a string where
/// the request has a submessage, so the server cannot decode it.
async fn malformed_grpc_export(grpc_addr: std::net::SocketAddr, sig: Sig) -> tonic::Status {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{grpc_addr}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect to gRPC listener");
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.expect("client ready");
    let mut request = tonic::Request::new(AnyValue {
        value: Some(AnyValueKind::StringValue("ggg".to_string())),
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {TOKEN}").parse().expect("valid metadata"),
    );
    client
        .unary(
            request,
            axum::http::uri::PathAndQuery::from_static(sig.grpc_path()),
            tonic_prost::ProstCodec::<AnyValue, AnyValue>::default(),
        )
        .await
        .map(|_| ())
        .expect_err("a malformed export is refused")
}

/// Reachability (ADR-5479 decision 2): each acknowledged OTLP/HTTP,
/// OTLP/gRPC and OTAP write names the mode it got and counts once under that
/// mode and the rule that chose it. A refused write names none and is not
/// counted.
///
/// Flip to watch it fail: insert `state.default_ingest_mode.as_str()` instead
/// of `ack.mode.as_str()` in `otlp_response`, insert the header on the 400 of
/// `export_metrics`, or return `ModeSource::Header` from the last arm of
/// `resolve_write_mode`.
#[tokio::test]
async fn every_surface_reports_effective_mode() {
    let running = start(DefaultIngestMode::default(), Arc::new(MemoryStore::new())).await;
    type Headers = &'static [(&'static str, &'static [u8])];
    let rows: [(Headers, &str, &str); 9] = [
        (&[], "buffered", "default"),
        (&[(MODE, b"buffered")], "buffered", "header"),
        (&[(MODE, b"strict")], "strict", "header"),
        (&[(MODE, b"strict-arrival")], "strict", "header"),
        (&[(MODE, b"strct")], "strict", "unknown_value"),
        (&[(MODE, b"")], "strict", "unknown_value"),
        (&[(MODE, b"str\xffict")], "strict", "unknown_value"),
        (
            &[(MODE, b"buffered"), (MODE, b"strict")],
            "strict",
            "unknown_value",
        ),
        (&[(KEY, b"http-key")], "strict", "idempotency_key"),
    ];
    for (headers, ack_mode, source) in rows {
        assert_every_surface_reports(&running, headers, ack_mode, source).await;
    }

    let base = format!("http://{}", running.http_addr);
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds");
    let before = acknowledgements(&running).await;
    for sig in SIGNALS {
        for headers in [&[][..], &[(MODE, &b"strict"[..])][..]] {
            let answer = post_body(&base, sig, headers, b"ggg".to_vec()).await;
            assert_eq!(answer.status, 400, "HTTP {sig:?}");
            assert_eq!(answer.effective, None, "HTTP {sig:?}: a malformed body");
        }
        let status = malformed_grpc_export(grpc_addr, sig).await;
        assert_eq!(
            metadata_text(status.metadata(), EFFECTIVE_MODE),
            None,
            "gRPC {sig:?}: a malformed body"
        );
    }
    // Refused by the handler, past decode.
    let long_key = [b'k'; 129];
    for sig in [Sig::Logs, Sig::Traces] {
        let answer = post_raw(&base, sig, &[(KEY, &long_key)], now_ns()).await;
        assert_eq!(answer.status, 400, "HTTP {sig:?}");
        assert_eq!(answer.effective, None, "HTTP {sig:?}: an over-long key");
        let status = grpc_export_metadata(grpc_addr, sig, &[(KEY, &long_key)], now_ns())
            .await
            .expect_err("an over-long key is refused");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            metadata_text(status.metadata(), EFFECTIVE_MODE),
            None,
            "gRPC {sig:?}: an over-long key"
        );
    }
    assert_eq!(moved(&before, &acknowledgements(&running).await), []);
    #[cfg(feature = "otap")]
    otap::assert_failures_are_not_counted(&running).await;
    running.shutdown().await.expect("graceful shutdown");

    let running = start(DefaultIngestMode::Strict, Arc::new(MemoryStore::new())).await;
    assert_every_surface_reports(&running, &[], "strict", "default").await;
    assert_every_surface_reports(&running, &[(MODE, b"buffered")], "buffered", "header").await;
    running.shutdown().await.expect("graceful shutdown");
}

/// A write refused after it decoded names no mode and is not counted, on
/// every surface: the tenant's provisioning records do not decode, so each
/// write is refused before it is buffered.
#[tokio::test]
async fn a_write_refused_past_decode_reports_no_mode() {
    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::Buffered, store.clone()).await;
    for signal in [Signal::Metrics, Signal::Logs, Signal::Spans] {
        store
            .put(
                &provisioning_key(&TenantId::new(TENANT).hash(), signal),
                vec![0xff; 8].into(),
                PutOptions::default(),
            )
            .await
            .expect("write the undecodable record");
    }
    let base = format!("http://{}", running.http_addr);
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds");
    for sig in SIGNALS {
        let answer = post(&base, sig, None, None, now_ns()).await;
        assert_eq!(answer.status, 500, "HTTP {sig:?}");
        assert_eq!(answer.effective, None, "HTTP {sig:?}");
        let status = grpc_export_metadata(grpc_addr, sig, &[], now_ns())
            .await
            .expect_err("the write is refused");
        assert_eq!(status.code(), tonic::Code::Internal, "gRPC {sig:?}");
        assert_eq!(
            metadata_text(status.metadata(), EFFECTIVE_MODE),
            None,
            "gRPC {sig:?}"
        );
    }
    #[cfg(feature = "otap")]
    assert_eq!(
        otap::send_one(grpc_addr, &[]).await.status_code,
        ravel_otap::proto::experimental::arrow::v1::StatusCode::Internal as i32
    );
    assert_eq!(
        moved(&BTreeMap::new(), &acknowledgements(&running).await),
        []
    );
    running.shutdown().await.expect("graceful shutdown");
}

/// An idempotency replay is a strict acknowledgement, since the marker it
/// answers from names a durable write, even when the retry asks for buffered:
/// the response carries the original token, says strict and counts as strict,
/// under the rule that chose the retry's own mode.
#[tokio::test]
async fn an_idempotency_replay_reports_strict() {
    let running = start(DefaultIngestMode::Buffered, Arc::new(MemoryStore::new())).await;
    let base = format!("http://{}", running.http_addr);
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds");

    for sig in [Sig::Logs, Sig::Traces] {
        let first = post(&base, sig, None, Some("order-9"), now_ns()).await;
        let token = first.token.expect("a keyed export is strict");

        for (mode, source) in [(None, "idempotency_key"), (Some("buffered"), "header")] {
            let want = [(series("all", sig.label(), "strict", source), 1)];
            let before = acknowledgements(&running).await;
            let http = post(&base, sig, mode, Some("order-9"), now_ns()).await;
            assert_eq!(http.status, 200, "HTTP {sig:?} {mode:?}");
            assert_eq!(http.token.as_ref(), Some(&token), "HTTP {sig:?} {mode:?}");
            assert_eq!(
                http.effective.as_deref(),
                Some("strict"),
                "HTTP {sig:?} {mode:?}"
            );
            let between = acknowledgements(&running).await;
            assert_eq!(moved(&before, &between), want, "HTTP {sig:?} {mode:?}");

            let mut headers: Vec<(&'static str, &[u8])> = vec![(KEY, b"order-9")];
            headers.extend(mode.map(|mode| (MODE, mode.as_bytes())));
            let grpc = grpc_export_metadata(grpc_addr, sig, &headers, now_ns())
                .await
                .expect("replay accepted");
            assert_eq!(metadata_text(&grpc, COMMIT_TOKEN).as_ref(), Some(&token));
            assert_eq!(
                metadata_text(&grpc, EFFECTIVE_MODE).as_deref(),
                Some("strict"),
                "gRPC {sig:?} {mode:?}"
            );
            let after = acknowledgements(&running).await;
            assert_eq!(moved(&between, &after), want, "gRPC {sig:?} {mode:?}");
        }
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// The real exposition renders the acknowledgement family with one HELP and
/// one TYPE line and every combination from 0, and `mode` on its samples is
/// the process mode, here `gateway`, beside the acknowledgement's `ack_mode`.
#[tokio::test]
async fn the_acknowledgement_family_keeps_mode_for_the_process_mode() {
    let running = start_in(
        Mode::Gateway,
        DefaultIngestMode::Buffered,
        Arc::new(MemoryStore::new()),
    )
    .await;
    let mut want = BTreeMap::new();
    for signal in ["metrics", "logs", "spans"] {
        for ack_mode in ["buffered", "strict"] {
            for source in [
                "header",
                "default",
                "idempotency_key",
                "unknown_value",
                "required",
            ] {
                want.insert(series("gateway", signal, ack_mode, source), 0);
            }
        }
    }
    assert_eq!(acknowledgements(&running).await, want);

    let base = format!("http://{}", running.http_addr);
    let answer = post(&base, Sig::Logs, None, None, now_ns()).await;
    assert_eq!(answer.status, 200);
    want.insert(series("gateway", "logs", "buffered", "default"), 1);
    assert_eq!(acknowledgements(&running).await, want);

    let body = scrape(&running).await;
    for header in [
        format!("# HELP {ACKNOWLEDGEMENTS} "),
        format!("# TYPE {ACKNOWLEDGEMENTS} counter\n"),
    ] {
        assert_eq!(body.matches(&header).count(), 1, "{header:?}:\n{body}");
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// Reachability (ADR-5479 decision 3): under `--required-ingest-mode strict`
/// every surface acknowledges a request that names `buffered`, or names
/// nothing, as strict with a commit token, and counts it once as `strict`.
/// The source is `required` for one that would have been buffered; a request
/// that names nothing under a strict default was strict already and counts as
/// `default`. A request that was strict by its own header, key or unknown
/// value keeps that source.
///
/// Flip to watch it fail: return `resolved(WriteMode::Buffered, source)` from
/// the required arm of `buffered_unless_required` in `resolve_write_mode`,
/// `ModeSource::Required` from its `strict` arm, or move
/// `RequiredStrictOverStrict` to the buffered arm of its rule 4.
#[tokio::test]
async fn a_required_strict_mode_upgrades_buffered_requests_on_every_surface() {
    type Headers = &'static [(&'static str, &'static [u8])];
    let rows: [(Headers, &str); 6] = [
        (&[(MODE, b"buffered")], "required"),
        (&[(MODE, b"buffered"), (MODE, b"buffered")], "required"),
        (&[(MODE, b"strict")], "header"),
        (&[(MODE, b"strict-arrival")], "header"),
        (&[(MODE, b"strct")], "unknown_value"),
        (&[(KEY, b"http-key")], "idempotency_key"),
    ];
    for (default, unnamed) in [
        (DefaultIngestMode::Buffered, "required"),
        (DefaultIngestMode::Strict, "default"),
    ] {
        let required = RequiredIngestMode::Strict.over(default);
        let running = start(required, Arc::new(MemoryStore::new())).await;
        assert_every_surface_reports(&running, &[], "strict", unnamed).await;
        for (headers, source) in rows {
            assert_every_surface_reports(&running, headers, "strict", source).await;
        }
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// How long a step of a held-PUT test may take before it counts as stuck.
const HELD_STEP: Duration = Duration::from_secs(15);

/// A server under `--required-ingest-mode strict` on a store that can hold
/// PUTs.
async fn start_required_on_held_store() -> (Arc<FaultStore<MemoryStore>>, ravel_server::Running) {
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let config = server_config(Mode::All, DefaultIngestMode::RequiredStrictOverBuffered);
    let running = start_with(config, faults.clone()).await;
    (faults, running)
}

/// Waits until `gate` holds one PUT while `export` is still unanswered, and
/// keeps watching `export` a moment longer: an answer in either window came
/// before the commit record existed.
async fn unanswered_while_held<T: std::fmt::Debug>(
    case: &str,
    gate: &GateHandle,
    export: &mut tokio::task::JoinHandle<T>,
) {
    tokio::select! {
        answer = &mut *export => panic!("{case}: answered before its commit PUT: {answer:?}"),
        held = tokio::time::timeout(HELD_STEP, gate.wait_until_held(1)) => {
            held.unwrap_or_else(|_| panic!("{case}: no commit PUT was issued"));
        }
    }
    if let Ok(answer) = tokio::time::timeout(Duration::from_millis(300), &mut *export).await {
        panic!("{case}: answered while its commit PUT was held: {answer:?}");
    }
}

fn release_held(case: &str, gate: &GateHandle) {
    let held = gate.held();
    assert_eq!(held.len(), 1, "{case}: one commit PUT is held");
    assert!(gate.release(held[0]), "{case}");
}

/// Under `--required-ingest-mode strict` an export that names `buffered` is
/// answered from object storage, not from memory: on every surface, while the
/// store holds its commit PUT the export has no answer, and once the PUT is
/// released the answer arrives with the data object and the commit record
/// already in the store.
///
/// Flip to watch it fail: pass `WriteMode::Buffered` instead of
/// `resolved.mode` to the router call of any one handler.
#[tokio::test]
async fn an_upgraded_export_waits_for_its_commit_record_on_every_surface() {
    let (faults, running) = start_required_on_held_store().await;
    let base = format!("http://{}", running.http_addr);
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds");
    let gates =
        SIGNALS.map(|sig| faults.hold(Op::Put, Some(commit_prefix(sig)), Occurrence::Always));
    // Every handle sees every held call, and one export runs at a time.
    let gate = &gates[0];

    for sig in SIGNALS {
        for grpc in [false, true] {
            let case = format!("{sig:?}, gRPC {grpc}");
            let stored = data_objects(faults.inner(), sig).await;
            let committed = commit_records(faults.inner(), sig).await;
            let base = base.clone();
            let mut export = tokio::spawn(async move {
                if grpc {
                    let metadata =
                        grpc_export_metadata(grpc_addr, sig, &[(MODE, b"buffered")], now_ns())
                            .await
                            .expect("export accepted");
                    (
                        metadata_text(&metadata, COMMIT_TOKEN),
                        metadata_text(&metadata, EFFECTIVE_MODE),
                    )
                } else {
                    let answer = post(&base, sig, Some("buffered"), None, now_ns()).await;
                    assert_eq!(answer.status, 200, "{sig:?}: accepted, not refused");
                    (answer.token, answer.effective)
                }
            });
            unanswered_while_held(&case, gate, &mut export).await;
            assert_eq!(
                commit_records(faults.inner(), sig).await,
                committed,
                "{case}: the commit record is not stored yet"
            );
            release_held(&case, gate);
            let (token, effective) = tokio::time::timeout(HELD_STEP, export)
                .await
                .expect("the released export is answered")
                .expect("export task");
            assert!(token.is_some_and(|t| !t.is_empty()), "{case}: a token");
            assert_eq!(effective.as_deref(), Some("strict"), "{case}");
            assert_eq!(
                data_objects(faults.inner(), sig).await,
                stored + 1,
                "{case}"
            );
            assert_eq!(
                commit_records(faults.inner(), sig).await,
                committed + 1,
                "{case}"
            );
        }
    }

    #[cfg(feature = "otap")]
    {
        let stored = data_objects(faults.inner(), Sig::Metrics).await;
        let committed = commit_records(faults.inner(), Sig::Metrics).await;
        let mut export =
            tokio::spawn(async move { otap::send_one(grpc_addr, &[(MODE, b"buffered")]).await });
        unanswered_while_held("OTAP", gate, &mut export).await;
        release_held("OTAP", gate);
        let status = tokio::time::timeout(HELD_STEP, export)
            .await
            .expect("the released batch is answered")
            .expect("export task");
        assert_eq!(
            status.status_code,
            ravel_otap::proto::experimental::arrow::v1::StatusCode::Ok as i32
        );
        assert!(!status.status_message.is_empty(), "OTAP: a commit token");
        assert_eq!(data_objects(faults.inner(), Sig::Metrics).await, stored + 1);
        assert_eq!(
            commit_records(faults.inner(), Sig::Metrics).await,
            committed + 1
        );
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// Under `--required-ingest-mode strict` a keyed logs or traces export that
/// names `buffered` writes its idempotency marker before it is answered, on
/// both transports, and a retry replays the stored receipt and stores nothing
/// new. A keyed metrics export writes none.
///
/// Flip to watch it fail: pass `None` for the key in `export_logs` or
/// `export_traces` when `resolved.source` is `ModeSource::Required`.
#[tokio::test]
async fn an_upgraded_keyed_export_writes_its_marker_and_its_retry_replays() {
    let store = Arc::new(MemoryStore::new());
    let running = start(DefaultIngestMode::RequiredStrictOverBuffered, store.clone()).await;
    let base = format!("http://{}", running.http_addr);
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds");

    for sig in [Sig::Logs, Sig::Traces] {
        let want = [(series("all", sig.label(), "strict", "required"), 1)];
        let ts = now_ns();

        let first = post(&base, sig, Some("buffered"), Some("order-http"), ts).await;
        assert_eq!(first.status, 200, "HTTP {sig:?}");
        assert!(first.token.is_some(), "HTTP {sig:?}");
        assert_eq!(markers(&store, sig).await, 1, "HTTP {sig:?}");
        let objects = data_objects(&store, sig).await;
        let before = acknowledgements(&running).await;
        let retry = post(&base, sig, Some("buffered"), Some("order-http"), ts).await;
        assert_eq!(retry.status, 200, "HTTP {sig:?}");
        assert_eq!(retry.token, first.token, "HTTP {sig:?}: replayed");
        assert_eq!(retry.effective.as_deref(), Some("strict"), "HTTP {sig:?}");
        assert_eq!(data_objects(&store, sig).await, objects, "HTTP {sig:?}");
        assert_eq!(moved(&before, &acknowledgements(&running).await), want);

        let headers: &[(&'static str, &[u8])] = &[(MODE, b"buffered"), (KEY, b"order-grpc")];
        let first = grpc_export(grpc_addr, sig, headers, ts)
            .await
            .expect("export accepted");
        assert!(first.is_some(), "gRPC {sig:?}");
        assert_eq!(markers(&store, sig).await, 2, "gRPC {sig:?}");
        let objects = data_objects(&store, sig).await;
        let retry = grpc_export(grpc_addr, sig, headers, ts)
            .await
            .expect("retry accepted");
        assert_eq!(retry, first, "gRPC {sig:?}: replayed");
        assert_eq!(data_objects(&store, sig).await, objects, "gRPC {sig:?}");
        assert_eq!(markers(&store, sig).await, 2, "gRPC {sig:?}");
    }

    let metrics = post(
        &base,
        Sig::Metrics,
        Some("buffered"),
        Some("order-http"),
        now_ns(),
    )
    .await;
    assert!(metrics.token.is_some(), "metrics are strict too");
    assert_eq!(markers(&store, Sig::Metrics).await, 0);
    running.shutdown().await.expect("graceful shutdown");
}

/// Opens `sig`'s unary export with `buffered` named on its head and never
/// sends the message, so only a refusal at the head can answer it.
async fn grpc_head_only(
    grpc_addr: std::net::SocketAddr,
    sig: Sig,
) -> Result<tonic::Status, tokio::time::error::Elapsed> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{grpc_addr}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect to gRPC listener");
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.expect("client ready");
    let mut request = tonic::Request::new(futures::stream::pending::<AnyValue>());
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {TOKEN}").parse().expect("valid metadata"),
    );
    request
        .metadata_mut()
        .insert(MODE, "buffered".parse().expect("valid metadata"));
    tokio::time::timeout(
        Duration::from_secs(3),
        client.client_streaming(
            request,
            axum::http::uri::PathAndQuery::from_static(sig.grpc_path()),
            tonic_prost::ProstCodec::<AnyValue, AnyValue>::default(),
        ),
    )
    .await
    .map(|answer| answer.map(|_| ()).expect_err("no message, no success"))
}

/// The running server's gRPC admission layer resolves the mode under the
/// requirement its handlers use: with the one pending strict-ack permit taken
/// by an export whose commit PUT is held, an export that names `buffered` is
/// refused `RESOURCE_EXHAUSTED` on its head, before its message arrives.
/// Without the requirement the same head is not refused.
///
/// Flip to watch it fail: pass `DefaultIngestMode::Buffered` instead of
/// `config.default_ingest_mode` to `GrpcIngestAdmissionLayer::new` in
/// `ravel_server::start`.
#[tokio::test]
async fn the_grpc_admission_layer_runs_under_the_requirement() {
    for (default, refused) in [
        (DefaultIngestMode::RequiredStrictOverBuffered, true),
        (DefaultIngestMode::RequiredStrictOverStrict, true),
        (DefaultIngestMode::Buffered, false),
    ] {
        let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let mut config = server_config(Mode::All, default);
        config.max_pending_strict_acks = 1;
        let running = start_with(config, faults.clone()).await;
        let grpc_addr = running.grpc_addr.expect("gRPC listener binds");
        let gate = faults.hold(Op::Put, Some(commit_prefix(Sig::Logs)), Occurrence::Always);
        let holder = tokio::spawn(async move {
            grpc_export(grpc_addr, Sig::Logs, &[(MODE, b"strict")], now_ns()).await
        });
        tokio::time::timeout(HELD_STEP, gate.wait_until_held(1))
            .await
            .expect("the holder reaches its commit PUT");

        let (metrics, logs, traces) = tokio::join!(
            grpc_head_only(grpc_addr, Sig::Metrics),
            grpc_head_only(grpc_addr, Sig::Logs),
            grpc_head_only(grpc_addr, Sig::Traces),
        );
        for (sig, answer) in SIGNALS.into_iter().zip([metrics, logs, traces]) {
            let code = answer.ok().map(|status| status.code());
            let want = refused.then_some(tonic::Code::ResourceExhausted);
            assert_eq!(code, want, "{default:?} {sig:?}");
        }

        release_held("the holder", &gate);
        holder
            .await
            .expect("holder task")
            .expect("the holder is acknowledged")
            .expect("with a commit token");
        running.shutdown().await.expect("graceful shutdown");
    }
}

#[cfg(feature = "otap")]
mod otap {
    use ravel_otap::encode::{DataPointRow, MetricKind, MetricRow, MetricsStreamEncoder};
    use ravel_otap::proto::experimental::arrow::v1::arrow_metrics_service_client::ArrowMetricsServiceClient;
    use ravel_otap::proto::experimental::arrow::v1::{BatchArrowRecords, BatchStatus, StatusCode};

    use super::*;

    /// Opens one OTAP stream with `metadata` on its head, sends one gauge
    /// batch, and returns its status.
    pub(super) async fn send_one(
        grpc_addr: std::net::SocketAddr,
        metadata: &[(&'static str, &[u8])],
    ) -> BatchStatus {
        // The encoder is not `Send`, so it goes before the first await.
        let batch = MetricsStreamEncoder::new("default-mode-test")
            .expect("new encoder")
            .encode_batch(0, &[gauge_row()])
            .expect("encode batch");
        let (effective, statuses) = send(grpc_addr, metadata, vec![batch]).await;
        assert!(effective.is_some(), "an opened stream names its mode");
        statuses.into_iter().next().expect("one batch status")
    }

    /// Opens one OTAP stream with `metadata` on its head and sends `batches`.
    /// Returns the effective mode the stream's response metadata names and
    /// the status of each batch.
    async fn send(
        grpc_addr: std::net::SocketAddr,
        metadata: &[(&'static str, &[u8])],
        batches: Vec<BatchArrowRecords>,
    ) -> (Option<String>, Vec<BatchStatus>) {
        let mut client = ArrowMetricsServiceClient::connect(format!("http://{grpc_addr}"))
            .await
            .expect("connect to gRPC listener");
        let mut request = tonic::Request::new(futures::stream::iter(batches));
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {TOKEN}").parse().expect("valid metadata"),
        );
        for (name, value) in metadata {
            request.metadata_mut().append(
                *name,
                tonic::metadata::MetadataValue::try_from(*value).expect("valid metadata"),
            );
        }
        let response = client.arrow_metrics(request).await.expect("stream opens");
        let effective = metadata_text(response.metadata(), EFFECTIVE_MODE);
        let mut inbound = response.into_inner();
        let mut statuses = Vec::new();
        while let Some(status) = inbound.message().await.expect("read batch status") {
            statuses.push(status);
        }
        (effective, statuses)
    }

    /// The OTAP rows of `every_surface_reports_effective_mode`: a stream of
    /// two batches names `want`'s mode once, on its response metadata, and
    /// counts each batch under it.
    pub(super) async fn assert_reports_mode(
        running: &ravel_server::Running,
        metadata: &[(&'static str, &[u8])],
        ack_mode: &str,
        source: &str,
    ) {
        let before = acknowledgements(running).await;
        let mut encoder = MetricsStreamEncoder::new("effective-mode-test").expect("new encoder");
        let batches = (0..2)
            .map(|batch_id| {
                encoder
                    .encode_batch(batch_id, &[gauge_row()])
                    .expect("encode batch")
            })
            .collect();
        let grpc_addr = running.grpc_addr.expect("gRPC listener binds");
        let (effective, statuses) = send(grpc_addr, metadata, batches).await;
        assert_eq!(effective.as_deref(), Some(ack_mode), "OTAP {metadata:?}");
        assert_eq!(
            statuses.iter().map(|s| s.status_code).collect::<Vec<_>>(),
            [StatusCode::Ok as i32; 2],
            "OTAP {metadata:?}"
        );
        assert_eq!(
            moved(&before, &acknowledgements(running).await),
            [(series("all", "metrics", ack_mode, source), 2)],
            "OTAP {metadata:?}: one count for each batch"
        );
    }

    /// A malformed batch is refused and not counted, on a stream that named
    /// its mode when it opened. A stream refused at open names none.
    pub(super) async fn assert_failures_are_not_counted(running: &ravel_server::Running) {
        let before = acknowledgements(running).await;
        let grpc_addr = running.grpc_addr.expect("gRPC listener binds");
        let mut encoder = MetricsStreamEncoder::new("malformed-test").expect("new encoder");
        let mut batch = encoder.encode_batch(0, &[gauge_row()]).expect("encode");
        for payload in &mut batch.arrow_payloads {
            payload.record = b"not arrow".to_vec().into();
        }
        let (effective, statuses) = send(grpc_addr, &[], vec![batch]).await;
        assert_eq!(effective.as_deref(), Some("buffered"));
        assert_eq!(statuses.len(), 1);
        assert_ne!(statuses[0].status_code, StatusCode::Ok as i32);

        let refused = ArrowMetricsServiceClient::connect(format!("http://{grpc_addr}"))
            .await
            .expect("connect to gRPC listener")
            .arrow_metrics(futures::stream::iter(Vec::<BatchArrowRecords>::new()))
            .await
            .map(|_| ())
            .expect_err("a stream with no credential is refused");
        assert_eq!(metadata_text(refused.metadata(), EFFECTIVE_MODE), None);
        assert_eq!(moved(&before, &acknowledgements(running).await), []);
    }

    fn gauge_row() -> MetricRow {
        MetricRow {
            name: "otap_default_mode".to_string(),
            kind: MetricKind::Gauge,
            data_points: vec![DataPointRow {
                time_unix_nano: now_ns(),
                value: 3.5,
                flags: 0,
                exemplars: vec![],
                attrs: vec![],
            }],
        }
    }

    /// Reachability on OTAP: under the default configuration a stream that
    /// names no mode acks its batch OK with no commit token (the status
    /// message carries it when there is one) and stores nothing yet. A
    /// stream opened with `x-ravel-ingest-mode: strict`, or with an
    /// idempotency key and no mode, acks with a token.
    #[tokio::test]
    async fn otap_stream_is_buffered_by_default_and_strict_on_request() {
        let store = Arc::new(MemoryStore::new());
        let running = start(DefaultIngestMode::default(), store.clone()).await;
        let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");

        let status = send_one(grpc_addr, &[]).await;
        assert_eq!(status.status_code, StatusCode::Ok as i32);
        assert!(status.status_message.is_empty(), "no commit token");
        assert_eq!(data_objects(&store, Sig::Metrics).await, 0);

        let status = send_one(grpc_addr, &[(MODE, b"strict")]).await;
        assert_eq!(status.status_code, StatusCode::Ok as i32);
        assert!(!status.status_message.is_empty(), "a commit token");
        let stored = data_objects(&store, Sig::Metrics).await;
        assert!(stored >= 1);

        let status = send_one(grpc_addr, &[(KEY, b"stream-1")]).await;
        assert_eq!(status.status_code, StatusCode::Ok as i32);
        assert!(
            !status.status_message.is_empty(),
            "a key without a mode makes the stream strict"
        );

        running.shutdown().await.expect("graceful shutdown");
    }

    /// The stream-open metadata reaches the OTAP resolver as it does a unary
    /// export's, under the buffered default: a key that is not text and no
    /// mode is strict, a mode sent twice with different values is strict in
    /// either order, and the same known value twice reads as that value.
    #[tokio::test]
    async fn otap_stream_reads_a_non_text_key_and_repeated_modes_as_unary_exports_do() {
        let store = Arc::new(MemoryStore::new());
        let running = start(DefaultIngestMode::Buffered, store.clone()).await;
        let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");

        type Metadata = &'static [(&'static str, &'static [u8])];
        let rows: [(Metadata, bool); 5] = [
            (&[(KEY, b"stream-\xff-2")], true),
            (&[(MODE, b"strict"), (MODE, b"buffered")], true),
            (&[(MODE, b"buffered"), (MODE, b"strict")], true),
            (&[(MODE, b"buffered"), (MODE, b"buffered")], false),
            (&[(MODE, b"strict"), (MODE, b"strict")], true),
        ];
        for (metadata, strict) in rows {
            let status = send_one(grpc_addr, metadata).await;
            assert_eq!(status.status_code, StatusCode::Ok as i32, "{metadata:?}");
            assert_eq!(
                !status.status_message.is_empty(),
                strict,
                "{metadata:?}: a commit token exactly when strict"
            );
        }

        running.shutdown().await.expect("graceful shutdown");
    }
}
