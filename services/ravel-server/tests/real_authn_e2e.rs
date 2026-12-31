//! End-to-end coverage for the real-authn resolvers (ADR-0042 decision 6) and the mTLS dedicated-listener isolation (ADR-0050 section 1): an in-process server backed by `MemoryStore` resolves a
//! tenant through a real HTTP request via the OIDC and mTLS resolvers, and
//! rejects unauthenticated requests.
//!
//! The OIDC case installs a locally-built EC (P-256) JWKS directly into the
//! cache, so the whole path (JWT signature + issuer + expiry validation, tenant
//! claim extraction, and the trait boundary the query handler consumes) runs
//! with no network and no live JWKS server. A real asymmetric key is used
//! deliberately: `parse_signing_keys` refuses symmetric (oct/HMAC) JWKS keys
//! outright, since a JWKS is a public document and a symmetric key inside one
//! is a published verification secret, never a usable one.
//!
//! The mTLS cases pin an isolation guarantee: the
//! `MtlsResolver` trusts an unauthenticated `x-ravel-client-cert-cn` header,
//! so it must be reachable only from the dedicated `--mtls-listener`, never
//! from the public HTTP or gRPC/Flight listeners. `forged_mtls_header_rejected_on_public_listeners`
//! runs that check against real server wiring rather
//! than a hand-built rig.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::sync::Arc;

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode, get_current_timestamp};
use ravel_fleet::gateway_workers::GATEWAY_WORKERS_PREFIX;
use ravel_object_store::memory::MemoryStore;
use ravel_query::http::{OidcJwksCache, OidcResolver, TenantResolver};
use ravel_server::config::AuthResolverSettings;
use ravel_server::tenant::FallbackResolver;
use ravel_server::{FoldTaskConfig, Mode, MtlsListenerConfig, ServerConfig};
use ravel_types::TenantId;

const DEV_TENANT_HEADER: &str = "x-ravel-tenant";

const ISSUER: &str = "https://issuer.example.com";
const KID: &str = "itest-key";
const MTLS_HEADER: &str = "x-ravel-client-cert-cn";

// A real P-256 keypair (openssl ecparam -name prime256v1 -genkey), PKCS8
// PEM for jsonwebtoken's `EncodingKey::from_ec_pem`.
const EC_PRIV_PEM: &str = "-----BEGIN PRIVATE KEY-----\n\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgwdzs5ZXprZ+FrmVM\n\
2x3N9ehoXMhkWfOx7M0217LOtmehRANCAASPG9SIk2E3UTJC4nxm1l6y6yzX8N38\n\
lVNfCuKwwBrIas5yannzOq4NUHTqcDRTLWg1ZyMnLrUgZ/WHc4/TGBXG\n\
-----END PRIVATE KEY-----\n";
const EC_X: &str = "jxvUiJNhN1EyQuJ8ZtZesuss1_Dd_JVTXwrisMAayGo";
const EC_Y: &str = "znJqefM6rg1QdOpwNFMtaDVnIycutSBn9Ydzj9MYFcY";

/// Starts a real server, optionally with the dedicated mTLS listener wired up
/// (ADR-0050 section 1). `mtls_resolver` mirrors `--mtls-enabled` +
/// `--mtls-listener`: when `Some`, `ravel_server::start` binds a third
/// listener whose router chain is built from this resolver alone, entirely
/// separate from `resolver`, which backs the public HTTP and gRPC/Flight
/// listeners.
async fn start_with_mtls(
    resolver: Arc<dyn TenantResolver>,
    mtls_resolver: Option<Arc<dyn TenantResolver>>,
) -> ravel_server::Running {
    let (running, _store) = start_returning_store(resolver, mtls_resolver).await;
    running
}

/// Same as [`start_with_mtls`] but also hands back the backing `MemoryStore`,
/// so a test can count objects before and after a request to prove a rejected
/// request wrote nothing durable.
async fn start_returning_store(
    resolver: Arc<dyn TenantResolver>,
    mtls_resolver: Option<Arc<dyn TenantResolver>>,
) -> (ravel_server::Running, Arc<MemoryStore>) {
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
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: resolver,
        mtls_listener: mtls_resolver.map(|resolver| MtlsListenerConfig {
            addr: "127.0.0.1:0".parse().expect("valid loopback addr"),
            resolver,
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
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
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
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    };
    let running = ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    (running, store)
}

async fn start_with_resolver(resolver: Arc<dyn TenantResolver>) -> ravel_server::Running {
    start_with_mtls(resolver, None).await
}

fn jwks() -> JwkSet {
    let doc = serde_json::json!({
        "keys": [{
            "kty": "EC", "crv": "P-256", "kid": KID, "alg": "ES256",
            "x": EC_X, "y": EC_Y,
        }]
    });
    serde_json::from_value(doc).expect("valid JWKS")
}

fn sign_token(tenant: &str, exp_offset_secs: i64) -> String {
    let exp = (get_current_timestamp() as i64 + exp_offset_secs).max(0);
    let claims = serde_json::json!({
        "iss": ISSUER,
        "sub": "svc-account",
        "tenant": tenant,
        "exp": exp,
    });
    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some(KID.to_string());
    let key = EncodingKey::from_ec_pem(EC_PRIV_PEM.as_bytes()).expect("valid EC PEM");
    encode(&header, &claims, &key).expect("token encodes")
}

/// The OIDC resolver, wrapped in a FallbackResolver exactly as the wiring does,
/// over a cache pre-loaded with a local JWKS (no network).
fn oidc_chain() -> Arc<dyn TenantResolver> {
    let cache = OidcJwksCache::new().expect("client builds");
    cache.install_jwks(&jwks()).expect("keys install");
    let oidc = Arc::new(OidcResolver::new(
        Arc::new(cache),
        ISSUER,
        Vec::new(),
        "tenant",
    ));
    Arc::new(FallbackResolver::new(vec![oidc]))
}

/// Builds the real `build_auth_resolver` wiring with only the mTLS resolver
/// configured (no static tokens, no dev header, no OIDC), the same shape
/// `--mtls-enabled --mtls-header x-ravel-client-cert-cn` produces. Returns the
/// public chain (never containing the mTLS resolver, ADR-0050 section 1) and
/// the mTLS resolver on its own.
fn mtls_bundle() -> (Arc<dyn TenantResolver>, Arc<dyn TenantResolver>) {
    let bundle = ravel_server::tenant::build_auth_resolver(
        HashMap::new(),
        false,
        AuthResolverSettings {
            oidc: None,
            mtls_header: Some(MTLS_HEADER.to_string()),
            mtls_subject_header: None,
        },
    )
    .expect("resolver builds");
    let mtls_resolver = bundle
        .mtls_resolver
        .expect("mtls_header was set above, so build_auth_resolver returns Some");
    (bundle.resolver, mtls_resolver)
}

/// The production resolver chain with the dev header flag OFF: the static
/// bearer map only, exactly what `build_auth_resolver(tokens, false, ..)`
/// produces when `--dev-insecure-tenant-header` is not passed. Two genuinely
/// distinct tenants, each with its own bearer credential, so a forged
/// `x-ravel-tenant` naming one of them carries no legitimate token.
fn bearer_only_resolver() -> Arc<dyn TenantResolver> {
    let mut tokens = HashMap::new();
    tokens.insert("victim-token".to_string(), TenantId::new("victim-tenant"));
    tokens.insert(
        "attacker-token".to_string(),
        TenantId::new("attacker-tenant"),
    );
    ravel_server::tenant::build_auth_resolver(
        tokens,
        false,
        AuthResolverSettings {
            oidc: None,
            mtls_header: None,
            mtls_subject_header: None,
        },
    )
    .expect("resolver builds")
    .resolver
}

/// The keys in `store` but the server's own process record, which its heartbeat
/// task writes on its own time and no request causes.
async fn store_key_count(store: &MemoryStore) -> usize {
    ravel_object_store::list_all(store, "")
        .await
        .expect("list store")
        .iter()
        .filter(|meta| !meta.key.starts_with(GATEWAY_WORKERS_PREFIX))
        .count()
}

/// A minimal but non-empty OTLP metrics export: one resource, one gauge point
/// under one series for `victim-tenant`. Sent with a real bearer this produces
/// durable objects (the positive control below proves it); the negative test
/// sends the exact same payload with only a forged `x-ravel-tenant` header, so
/// its unchanged-key-count assertion measures a request the server would have
/// written had it accepted it. An empty `resource_metrics` would make that
/// assertion vacuous: an accepted-but-empty export writes nothing either, so
/// before == after could not tell rejection from a no-op.
fn victim_metrics_export_request()
-> opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
    use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;
    use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use std::time::{SystemTime, UNIX_EPOCH};

    let ts_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos() as u64;
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(AnyValueVariant::StringValue("authn-e2e".to_string())),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "authn_e2e_gauge".to_string(),
                    data: Some(MetricData::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: ts_ns,
                            value: Some(NumberValue::AsDouble(1.0)),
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

/// Positive control for
/// [`forged_tenant_header_rejected_on_public_grpc_and_writes_nothing`]: the
/// same non-empty payload, exported with the victim tenant's real bearer
/// token, must be accepted and write durable objects. Strict ingest (the
/// request sends `x-ravel-ingest-mode: strict`) blocks the export until the
/// flush's commit ack, so a completed `export` already guarantees the objects
/// are on the store. Without this control the negative test's before/after
/// assertion proves nothing: it could pass because the payload never writes
/// anything, credential or not.
#[tokio::test]
async fn valid_bearer_metric_export_writes_durable_objects() {
    use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;

    let (running, store) = start_returning_store(bearer_only_resolver(), None).await;
    let before = store_key_count(&store).await;

    let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");
    let mut client = MetricsServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .expect("gRPC client connects");
    let mut request = tonic::Request::new(victim_metrics_export_request());
    request.metadata_mut().insert(
        "authorization",
        "Bearer victim-token".parse().expect("ascii metadata"),
    );
    request.metadata_mut().insert(
        "x-ravel-ingest-mode",
        tonic::metadata::MetadataValue::from_static("strict"),
    );
    client
        .export(request)
        .await
        .expect("a valid bearer must authenticate and the export must be accepted");

    let after = store_key_count(&store).await;
    assert_eq!(
        after - before,
        DURABLE_OBJECTS_PER_METRIC_EXPORT,
        "a valid non-empty metric export must write exactly \
         {DURABLE_OBJECTS_PER_METRIC_EXPORT} durable object(s): store held {before} keys before \
         and {after} after"
    );

    let metric_prefix = format!("t/{}/m/l0/", TenantId::new("victim-tenant").hash().to_hex());
    let metric_objects = ravel_object_store::list_all(store.as_ref(), &metric_prefix)
        .await
        .expect("list metric data objects")
        .len();
    assert_eq!(
        metric_objects, 1,
        "the accepted export must land exactly one metric data object under {metric_prefix}"
    );

    running.shutdown().await.expect("clean shutdown");
}

/// The exact number of durable objects a single non-empty metric export writes
/// through one shard's one flush: one data object, one commit record, one
/// catalog manifest. Pinned so the negative test's before == after assertion
/// is read against a payload known to move this count when accepted.
const DURABLE_OBJECTS_PER_METRIC_EXPORT: usize = 3;

/// With `--dev-insecure-tenant-header` OFF, an OTLP gRPC export carrying only
/// the `x-ravel-tenant` header for a victim tenant (no bearer credential) is
/// Unauthenticated on the public gRPC listener, and writes nothing durable.
/// This exercises the running listener through `start()`, not the config-level
/// `validate()` predicate: `main.rs` is the only caller of `Cli::validate` and
/// `start()` never re-validates, so a config guard alone proves nothing about
/// the listener (issue #1293).
#[tokio::test]
async fn forged_tenant_header_rejected_on_public_grpc_and_writes_nothing() {
    use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;

    let (running, store) = start_returning_store(bearer_only_resolver(), None).await;
    let before = store_key_count(&store).await;

    let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");
    let mut client = MetricsServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .expect("gRPC client connects");
    // A non-empty payload, the same one the positive control proves DOES write
    // durable objects with a real credential. With only the forged header the
    // before == after assertion below now distinguishes rejection from an
    // accepted no-op.
    let mut request = tonic::Request::new(victim_metrics_export_request());
    request.metadata_mut().insert(
        DEV_TENANT_HEADER,
        "victim-tenant".parse().expect("ascii metadata"),
    );
    let status = client
        .export(request)
        .await
        .expect_err("x-ravel-tenant must not authenticate on the public gRPC listener");
    assert_eq!(status.code(), tonic::Code::Unauthenticated);

    let after = store_key_count(&store).await;
    assert_eq!(
        after, before,
        "a rejected export must write no object: store held {before} keys before and \
         {after} after"
    );

    running.shutdown().await.expect("clean shutdown");
}

/// The Flight SQL sibling of the above: a `get_flight_info` carrying only the
/// `x-ravel-tenant` metadata, with the dev header flag OFF, is Unauthenticated
/// on the public Flight listener. `get_flight_info` is the authenticated Flight
/// entry point (it resolves the tenant before planning); the Flight `Handshake`
/// RPC has no default implementation in arrow-flight and never reaches the
/// resolver, so it cannot demonstrate the auth boundary.
#[cfg(feature = "flight-sql")]
#[tokio::test]
async fn forged_tenant_header_rejected_on_public_flight() {
    use arrow_flight::FlightDescriptor;
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};
    use prost::Message as _;

    let (running, _store) = start_returning_store(bearer_only_resolver(), None).await;
    let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");
    let channel = tonic::transport::Channel::from_shared(format!("http://{grpc_addr}"))
        .expect("valid endpoint uri")
        .connect()
        .await
        .expect("Flight client connects");
    let mut client = FlightServiceClient::new(channel);

    let command = CommandStatementQuery {
        query: "SELECT 1".to_string(),
        transaction_id: None,
    };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let mut request = tonic::Request::new(descriptor);
    request.metadata_mut().insert(
        DEV_TENANT_HEADER,
        "victim-tenant".parse().expect("ascii metadata"),
    );
    let status = client
        .get_flight_info(request)
        .await
        .expect_err("x-ravel-tenant must not authenticate on the public Flight listener");
    assert_eq!(status.code(), tonic::Code::Unauthenticated);

    running.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn oidc_valid_jwt_resolves_tenant_end_to_end() {
    let running = start_with_resolver(oidc_chain()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // A valid, signed, unexpired token carrying the tenant claim: the query
    // handler resolves the tenant through the OIDC resolver and answers 200.
    let token = sign_token("acme", 3600);
    let resp = client
        .get(format!("{base}/api/v1/query"))
        .header("authorization", format!("Bearer {token}"))
        .query(&[("query", "up")])
        .send()
        .await
        .expect("query request succeeds");
    assert_eq!(resp.status(), 200, "valid JWT should authenticate");
    let body: serde_json::Value = resp.json().await.expect("json body");
    assert_eq!(body["status"], "success");

    running.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn oidc_expired_jwt_is_unauthorized_end_to_end() {
    let running = start_with_resolver(oidc_chain()).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let token = sign_token("acme", -3600);
    let resp = client
        .get(format!("{base}/api/v1/query"))
        .header("authorization", format!("Bearer {token}"))
        .query(&[("query", "up")])
        .send()
        .await
        .expect("query request succeeds");
    assert_eq!(resp.status(), 401, "expired JWT must be rejected");

    running.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn mtls_header_authenticates_only_on_dedicated_listener() {
    let (resolver, mtls_resolver) = mtls_bundle();
    let running = start_with_mtls(resolver, Some(mtls_resolver)).await;
    let mtls_addr = running
        .mtls_addr
        .expect("mtls_resolver was configured above");
    let base = format!("http://{mtls_addr}");
    let client = reqwest::Client::new();

    // On the dedicated mTLS listener, the header authenticates exactly as a
    // TLS-terminating, header-stripping proxy in front of it would present it.
    let ok = client
        .get(format!("{base}/api/v1/query"))
        .header(MTLS_HEADER, "acme")
        .query(&[("query", "up")])
        .send()
        .await
        .expect("query request succeeds");
    assert_eq!(
        ok.status(),
        200,
        "mTLS header should authenticate on the dedicated listener"
    );

    // Without it, no resolver in the chain matches: unauthenticated.
    let denied = client
        .get(format!("{base}/api/v1/query"))
        .query(&[("query", "up")])
        .send()
        .await
        .expect("query request succeeds");
    assert_eq!(denied.status(), 401, "absent header must be rejected");

    running.shutdown().await.expect("clean shutdown");
}

/// A forged
/// `x-ravel-client-cert-cn` header, naming a victim tenant with no client
/// certificate at all, sent directly to every public listener. Before
/// ADR-0050 section 1 this authenticated as the named tenant on any listener
/// the resolver chain was installed on; the fix makes the public chains
/// structurally incapable of reading the header at all, so this must be
/// rejected on the HTTP query listener, the gRPC OTLP listener, and (where
/// compiled in) the Flight SQL listener, even though the same process has a
/// real mTLS resolver configured and reachable on its own dedicated listener.
#[tokio::test]
async fn forged_mtls_header_rejected_on_public_listeners() {
    let (resolver, mtls_resolver) = mtls_bundle();
    let running = start_with_mtls(resolver, Some(mtls_resolver)).await;

    // HTTP: the public query listener.
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{base}/api/v1/query"))
        .header(MTLS_HEADER, "victim-tenant")
        .query(&[("query", "up")])
        .send()
        .await
        .expect("query request succeeds");
    assert_eq!(
        resp.status(),
        401,
        "forged mTLS header must not authenticate on the public HTTP listener"
    );

    // gRPC: the public OTLP listener, which the same chain resolver backs.
    {
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;

        let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");
        let mut client = MetricsServiceClient::connect(format!("http://{grpc_addr}"))
            .await
            .expect("gRPC client connects");
        let mut request = tonic::Request::new(ExportMetricsServiceRequest {
            resource_metrics: Vec::new(),
        });
        request.metadata_mut().insert(
            MTLS_HEADER,
            "victim-tenant".parse().expect("ascii metadata"),
        );
        let status = client
            .export(request)
            .await
            .expect_err("forged header must not authenticate on the public gRPC listener");
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }

    // Flight SQL: rides the same gRPC listener and the same public chain.
    #[cfg(feature = "flight-sql")]
    {
        use arrow_flight::FlightDescriptor;
        use arrow_flight::flight_service_client::FlightServiceClient;
        use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};
        use prost::Message as _;

        let grpc_addr = running.grpc_addr.expect("gRPC listener binds in All mode");
        let channel = tonic::transport::Channel::from_shared(format!("http://{grpc_addr}"))
            .expect("valid endpoint uri")
            .connect()
            .await
            .expect("Flight client connects");
        let mut client = FlightServiceClient::new(channel);

        let command = CommandStatementQuery {
            query: "SELECT 1".to_string(),
            transaction_id: None,
        };
        let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
        let mut request = tonic::Request::new(descriptor);
        request.metadata_mut().insert(
            MTLS_HEADER,
            "victim-tenant".parse().expect("ascii metadata"),
        );
        let status = client
            .get_flight_info(request)
            .await
            .expect_err("forged header must not authenticate on the public Flight listener");
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }

    running.shutdown().await.expect("clean shutdown");
}
