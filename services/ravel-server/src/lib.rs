//! ravel-server: gateway + ingest + query in one binary for development
//! (`--mode all|gateway|query`). Crate boundaries keep the split honest.

// Antithesis SDK assertions through ravel-invariant (ADR-4326), compiled only
// with the off-by-default `antithesis` feature (antithesis/README.md), or with
// `ravel-invariant/capture`, which records each evaluation in-process for
// tests. Without either, each macro expands to nothing and its arguments are
// never evaluated.
// Defined before every module so all of them are in textual scope.
macro_rules! antithesis_reachable {
    ($message:literal, $details:expr) => {
        ravel_invariant::inv_reachable!($message, $details)
    };
}
macro_rules! antithesis_unreachable {
    ($message:literal, $details:expr) => {
        ravel_invariant::inv_unreachable!($message, $details)
    };
}

// The library's tests include files of `tests/support`, which name this crate
// from outside.
#[cfg(test)]
extern crate self as ravel_server;

pub mod admission_reconcile;
#[cfg(feature = "agents")]
pub mod agents;
pub mod alert_sink;
pub mod alert_state_memo;
pub mod alerting;
pub mod alerts_api;
pub mod analytics;
pub mod bucket_protection;
pub mod cache_warm;
pub mod cli_reference;
pub mod cluster;
pub mod compat;
pub mod compat_gate;
pub mod compat_maintain;
pub mod config;
pub mod count_index_build;
pub mod count_index_metrics;
pub mod cpu_gates;
#[cfg(feature = "sql")]
pub mod declared_columns;
#[cfg(test)]
mod delta_gate_tests;
pub mod diagnostic_log;
pub mod distrib;
pub mod documented_defaults;
#[cfg(test)]
mod erasure_e2e;
#[cfg(feature = "esql")]
pub mod esql;
pub mod exemplars;
#[cfg(feature = "flight-sql")]
pub mod flight;
pub mod flight_auth;
#[cfg(feature = "flight-sql")]
pub mod flight_deadline;
pub mod fold;
pub mod fold_on_demand;
pub mod format_window;
pub mod fragment_cert;
mod gateway_record;
pub mod gc_config;
pub mod health;
pub mod health_listener;
pub mod idle_tenant_state;
pub mod ingest;
pub mod ingest_admission;
pub mod ingest_buffer_watch;
pub mod ingest_byte_metrics;
pub mod ingest_concurrency;
pub mod ingest_decode;
pub mod ingest_hold;
pub mod ingest_mode;
pub mod ingest_settings;
#[cfg(test)]
mod invariant_test_support;
pub mod ipcrypt;
pub mod lifecycle_refresh;
mod listen;
pub mod logs_direct;
pub mod logs_ingest;
pub mod maintain;
mod maintain_record;
pub mod maintain_scratch;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod mem_stats;
pub mod memory_gate;
pub mod metadata_sink_task;
pub mod metrics;
#[cfg(feature = "sql")]
pub mod nofile;
pub mod normalize_reject_metrics;
#[cfg(feature = "otap")]
pub mod otap_grpc;
pub mod otlp_grpc;
pub mod otlp_grpc_logs;
pub mod otlp_grpc_traces;
pub mod otlp_http;
pub mod postings_config;
mod pressure_evictor;
pub mod provisioning;
pub mod qualification;
pub mod query;
pub mod query_admission_reconcile;
pub mod query_diagnostics;
pub mod query_postings_metrics;
#[cfg(test)]
mod record_cache_pressure_tests;
pub mod remote_write;
pub mod scrub;
pub mod service;
#[cfg(feature = "sql")]
pub mod sql;
#[cfg(feature = "flight-sql")]
pub mod sql_distrib;
pub mod startup_retry;
pub mod store;
pub mod store_probe;
#[cfg(feature = "sql")]
pub mod tempo;
pub mod tenancy;
pub mod tenant;
pub mod tenant_discovery;
pub mod tenant_kms;
#[cfg(all(test, feature = "sql"))]
mod tests;
#[cfg(feature = "sql")]
pub mod traces;
pub mod traces_ingest;
pub mod typed_attr_config;
pub mod typed_attr_metrics;
pub mod wire_byte_count;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsServiceServer;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::MetricsServiceServer;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::TraceServiceServer;
use ravel_ingest::{
    AdmissionController, IngestConfig, IngestConfigError, IngestRouter, LogIngestRouter,
    PendingAckBudget, SpanIngestRouter, SystemClock,
};
use ravel_object_store::{ObjectStoreBackend, StoreMetrics};
#[cfg(feature = "otap")]
use ravel_otap::proto::experimental::arrow::v1::arrow_metrics_service_server::ArrowMetricsServiceServer;
use ravel_otlp::{IngestLimits, LogIngestLimits, SpanIngestLimits};
use ravel_query::http::TenantResolver;
use ravel_types::{Signal, TenantHash};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub use alerting::AlertEvalConfig;
pub use config::limits::{LimitsConfig, QueryLimits};
pub use config::{Cli, Mode, QueryBudgets, StoreKind};
pub use fold::FoldTaskConfig;
pub use maintain::MaintenanceTaskConfig;
/// Re-exported so callers building a [`ServerConfig`] can name the ingest
/// buffer byte budget ceiling (ADR-0069) without depending on `ravel-ingest`
/// directly, the same way [`ingest_concurrency`] surfaces its limit type.
pub use ravel_ingest::IngestByteBudgetLimit;

const DEFAULT_ACK_DEADLINE: Duration = Duration::from_secs(10);

/// Grace added to `--audit-max-age` to bound the query-audit drain in
/// [`Running::shutdown`] (ADR-0062 decision 2b).
///
/// The drain is one final flush per tenant in the buffered batch: a
/// data-object PUT plus a commit PUT, each retried under
/// `ravel_maintain::audit_write`'s own ladder, each tenant's write inside its
/// own `AUDIT_WRITE_BUDGET` (30 seconds, covering both PUTs and every
/// attempt), tenant after tenant.
/// Five seconds is well short of that budget, so this grace is the tighter
/// bound in practice: a store slow enough to still be retrying when it fires
/// is cut off here, before the ladder would have given up on its own. It is a
/// ceiling on the work, not a deadline for it: an object store that never
/// answers must not be able to keep the process alive, and shutdown has already
/// stopped every listener that could submit, so the only records at risk are
/// the ones already in the batch.
const AUDIT_DRAIN_GRACE: Duration = Duration::from_secs(5);

/// The catalog's decoded part and postings caches may hold at most 1% of the
/// process memory budget (ADR-1170, catalog decode charge amendment).
const CATALOG_DECODED_CACHE_BUDGET_DIVISOR: u64 = 100;

/// The `--audit-mode` value a resolved [`ServerConfig::audit_pipeline`]
/// stands for, as spelled on the command line, for the startup log line.
fn query_audit_mode_label(audit: Option<&ravel_maintain::AuditPipelineConfig>) -> &'static str {
    match audit.map(|config| config.audit_mode) {
        None => "off",
        Some(ravel_maintain::AuditMode::Required) => "required",
        Some(ravel_maintain::AuditMode::BestEffort) => "best-effort",
    }
}

/// Emits a prominent startup warning when the dev-only insecure tenant header
/// is enabled. The `--dev-insecure-tenant-header` flag lets a client name its
/// own tenant via `x-ravel-tenant`, bypassing authenticated tenant resolution.
/// ADR-0009 requires this dev-only escape hatch to be logged loudly so an
/// operator who leaves it on in a real deployment has a signal. No-op when the
/// flag is off. Call this once at startup after CLI parsing.
pub fn warn_dev_insecure_tenant_header(enabled: bool) {
    if enabled {
        tracing::warn!(
            "SECURITY: --dev-insecure-tenant-header is ENABLED. Tenant isolation is bypassed: \
             any client can name its own tenant via the x-ravel-tenant header, without \
             authentication. This is for local development only and must NEVER be used in \
             production."
        );
    }
}

/// Report the resolved per-query S3 request budget at startup, with the span
/// it is measured against (ADR-1306 decision 5).
///
/// `covered_span` is the tail the derived budget is sized to cover: the
/// longest tail a healthy catalog carries plus the time a stalled fold takes
/// to page an operator. It is logged for an explicit `--max-s3-requests` too,
/// because that is the case where it is load-bearing: an explicit value is
/// used verbatim, so an operator who sets one below what the span costs gets
/// queries refused for fold lag before the fold-stall alert reaches them, and
/// nothing else in the process tells them which span their value undercuts.
/// `source` says which of the two happened, so the pair is readable without
/// knowing the flag's default.
///
/// The margin is passed in rather than read from [`crate::query::server_seal_margin`]
/// here so the span reported is the one the budget was actually resolved
/// with. Call this once at startup, with the same margin the resolution used.
pub fn log_resolved_request_budget(
    limit: ravel_query::RequestLimit,
    seal_margin: ravel_query::SealMargin,
    explicit: bool,
) {
    let covered_span_secs = ravel_query::covered_span(seal_margin).as_secs();
    let source = if explicit {
        "explicit --max-s3-requests"
    } else {
        "derived"
    };
    match limit {
        ravel_query::RequestLimit::Bounded(max_s3_requests) => tracing::info!(
            max_s3_requests,
            source,
            covered_span_secs,
            seal_margin_secs = seal_margin.total().as_secs(),
            "per-query S3 request budget resolved"
        ),
        ravel_query::RequestLimit::Unlimited => tracing::info!(
            max_s3_requests = "unlimited",
            source,
            covered_span_secs,
            seal_margin_secs = seal_margin.total().as_secs(),
            "per-query S3 request budget resolved"
        ),
    }
}

/// Warn loudly when `--mtls-enabled` trusts a header for tenant identity
/// (ADR-0042 decision 6). Unlike `--dev-insecure-tenant-header`, this is a
/// legitimate production configuration, not a dev-only bypass. Since
/// ADR-0050 section 1 the trust this grants depends only on the dedicated
/// `--mtls-listener`: the `MtlsResolver` is installed exclusively in that
/// listener's chain, so the public HTTP and gRPC/Flight listeners never read
/// this header at all, regardless of proxy hygiene there. The remaining
/// precondition is narrower than before: the operator must point the
/// TLS-terminating, header-stripping proxy at the mTLS listener alone and
/// keep it off the public listeners at the network layer.
pub fn warn_mtls_trusted_header(header_name: Option<&str>) {
    if let Some(header_name) = header_name {
        tracing::warn!(
            header = header_name,
            "SECURITY: --mtls-enabled trusts the '{header_name}' header for tenant identity on \
             the dedicated mTLS listener. This is only safe if the reverse proxy in front of \
             THAT listener terminates mTLS, verifies the client certificate, and strips or \
             overwrites any client-supplied value of this header before forwarding, and if \
             network policy ensures no other traffic reaches that listener directly. The public \
             HTTP and gRPC/Flight listeners never read this header (ADR-0050 section 1)."
        );
    }
}

/// Warn loudly, once per remote, when a `--remote-cluster` is configured for
/// plaintext federation (ADR-0071 amendment: federation TLS on by default;
/// plaintext is an explicit, logged choice). TLS is the default for a spec that
/// carries no `tls` key, so reaching this warning means the operator wrote
/// `tls=false` and every hop to that remote (the operator bearer credential,
/// the federated query, the returned result stream) crosses the network in
/// cleartext. No-op for a remote with TLS on. Call this once at startup, after
/// `Cli::parse_remote_clusters`.
pub fn warn_plaintext_federation(clusters: &[config::RemoteClusterConfig]) {
    for cluster in clusters.iter().filter(|c| !c.tls) {
        tracing::warn!(
            remote_cluster = %cluster.name,
            endpoint = %cluster.endpoint,
            "SECURITY: --remote-cluster '{}' is configured with tls=off. The operator bearer \
             credential presented to this remote, every federated query, and every returned \
             result stream travel in cleartext to '{}'. Anyone on that network path can read and \
             replay the credential. Use this only on a path that is already encrypted and \
             access-controlled at a lower layer; the default (tls=on) verifies the remote against \
             the system trust roots, plus tls-ca-file when set.",
            cluster.name,
            cluster.endpoint
        );
    }
}

/// Whether [`start`] installs the durable `sys/auth` bearer resolver
/// (ADR-0066 decision 6): a tenant-resolving mode on a keyed bucket. The
/// federation startup guard asks the same question through this function, so
/// the two cannot disagree about whether a tenant can be onboarded without a
/// restart.
pub fn durable_auth_enabled(mode: Mode, deployment_key_present: bool) -> bool {
    deployment_key_present && matches!(mode, Mode::All | Mode::Gateway | Mode::Query)
}

/// The reason a resolver derives the tenant from a request header, a token
/// claim, or the durable `sys/auth` token map, or `None` when the static
/// configuration is the whole tenant set. Under any of these, a tenant that
/// appears in no `--tenant-token` can still resolve, so the token map bounds
/// neither how many tenants there are nor which.
fn dynamic_resolver_reason(
    dev_insecure_tenant_header: bool,
    durable_auth: bool,
    auth: &config::AuthResolverSettings,
) -> Option<String> {
    if auth.oidc.is_some() {
        return Some(
            "--oidc-issuer resolves the tenant from a JWT claim, so any tenant can resolve"
                .to_string(),
        );
    }
    if auth.mtls_header.is_some() {
        // The mTLS resolver backs its own listener, but that listener serves the
        // same query surface on the same shared engine, so a federated fan-out
        // still runs under the one process credential for whichever tenant the
        // client certificate names.
        return Some(
            "--mtls-enabled resolves the tenant from a client-certificate header, so any tenant \
             can resolve"
                .to_string(),
        );
    }
    if dev_insecure_tenant_header {
        return Some(
            "--dev-insecure-tenant-header resolves the tenant from a request header, so any \
             tenant can resolve"
                .to_string(),
        );
    }
    if durable_auth {
        return Some(
            "--tenant-hash-key-file keys this bucket, and in all, gateway and query mode a \
             keyed bucket enables durable sys/auth bearer tokens, so a tenant can be onboarded \
             without a restart"
                .to_string(),
        );
    }
    None
}

/// Every local tenant this coordinator runs queries for, as hashes.
///
/// Two sources, not one. The distinct `--tenant-token` values are the tenants a
/// REQUEST can authenticate as. `--alert-rules-file` names more: `alerting::
/// spawn` starts one evaluator per tenant in the rules document, against the
/// same `QueryEngine` the federation context is installed on, and those queries
/// originate from no request. So a tenant named only there federates exactly
/// like a token-mapped one, and the token map alone is not the tenant set.
///
/// Hashes rather than [`ravel_types::TenantId`]s because that is what
/// `Federation::remotes_for` compares: `alerting::parse_rules` keys its map by
/// `TenantId::new(&spec.tenant).hash()` and `ravel_server::start` keys each
/// remote by `rc.tenant.hash()`, the same derivation under the same installed
/// scheme, so comparing hashes here asks the question the dispatch actually
/// answers.
fn local_tenant_hashes(
    tenant_tokens: &std::collections::HashMap<String, ravel_types::TenantId>,
    alert_rule_tenants: &[ravel_types::TenantHash],
) -> std::collections::HashSet<ravel_types::TenantHash> {
    tenant_tokens
        .values()
        .map(|t| t.hash())
        .chain(alert_rule_tenants.iter().copied())
        .collect()
}

/// The reason this coordinator runs queries for more than one local tenant, or
/// `None` when at most one tenant can ever be queried for. Any dynamic resolver
/// qualifies on its own; otherwise the set is bounded by
/// [`local_tenant_hashes`].
fn multi_tenant_resolver_reason(
    tenant_tokens: &std::collections::HashMap<String, ravel_types::TenantId>,
    alert_rule_tenants: &[ravel_types::TenantHash],
    dev_insecure_tenant_header: bool,
    durable_auth: bool,
    auth: &config::AuthResolverSettings,
) -> Option<String> {
    if let Some(reason) = dynamic_resolver_reason(dev_insecure_tenant_header, durable_auth, auth) {
        return Some(reason);
    }
    let from_tokens: std::collections::HashSet<ravel_types::TenantHash> =
        tenant_tokens.values().map(|t| t.hash()).collect();
    let all = local_tenant_hashes(tenant_tokens, alert_rule_tenants);
    if all.len() > 1 {
        let alert_only = all.len() - from_tokens.len();
        return Some(if alert_only == 0 {
            format!(
                "{} distinct static bearer tenants are configured",
                from_tokens.len()
            )
        } else {
            format!(
                "{} distinct local tenants are configured: {} from the static bearer map and \
                 {alert_only} named only in --alert-rules-file",
                all.len(),
                from_tokens.len()
            )
        });
    }
    None
}

/// Refuse a `--remote-cluster` that names no local tenant on a coordinator that
/// runs queries for more than one.
///
/// A remote cluster's credential authorizes one tenant's data on that remote, so
/// it belongs to one local tenant, named by the spec's `tenant` key. A spec
/// without that key serves every local tenant: correct where only one can be
/// queried for, and on a multi-tenant coordinator exactly the exposure the key
/// exists to remove, since every local tenant's federated metric selectors and
/// discovery calls would then fan out under that one credential and receive
/// another tenant's series.
///
/// Also refuses a mapping that can never fire: when the tenant set is fully
/// known (static configuration only, no resolver that derives a tenant from a
/// request, and no durable `sys/auth` token map), a `tenant` naming a tenant
/// outside it is a typo whose only symptom would be a remote that silently
/// answers nobody.
///
/// `durable_auth` is [`durable_auth_enabled`] for this process: whether
/// [`start`] appends the durable `sys/auth` bearer resolver. When it does, a
/// tenant can be onboarded through `sys/auth` without a restart, so the
/// coordinator counts as multi-tenant (an unkeyed spec is refused even with
/// at most one static tenant) and a `tenant` key naming a tenant known only
/// through `sys/auth` is accepted.
///
/// `alert_rule_tenants` is the tenant set of `--alert-rules-file`
/// (`alerting::parse_rules`'s map keys). It counts on both sides: the alert
/// evaluators query the same engine, under no request, so a tenant named only
/// there is a second local tenant for the unkeyed-spec refusal AND a valid
/// target for a `tenant` key. See [`local_tenant_hashes`].
///
/// Call this at startup once the resolver inputs, alert rules, and remote
/// clusters are parsed, before any listener binds; it is a no-op when no remote
/// cluster is configured.
pub fn ensure_federation_tenant_mapping(
    remote_clusters: &[config::RemoteClusterConfig],
    tenant_tokens: &std::collections::HashMap<String, ravel_types::TenantId>,
    alert_rule_tenants: &[ravel_types::TenantHash],
    dev_insecure_tenant_header: bool,
    durable_auth: bool,
    auth: &config::AuthResolverSettings,
) -> anyhow::Result<()> {
    if remote_clusters.is_empty() {
        return Ok(());
    }
    if let Some(reason) = multi_tenant_resolver_reason(
        tenant_tokens,
        alert_rule_tenants,
        dev_insecure_tenant_header,
        durable_auth,
        auth,
    ) {
        let unkeyed: Vec<&str> = remote_clusters
            .iter()
            .filter(|rc| rc.tenant.is_none())
            .map(|rc| rc.name.as_str())
            .collect();
        if !unkeyed.is_empty() {
            anyhow::bail!(
                "--remote-cluster {} names no local tenant on a process that can serve more than \
                 one local tenant ({reason}). A remote cluster holds one remote credential \
                 and cannot express one credential per local tenant, so every local tenant's \
                 federated metric selectors and discovery calls would fan out under that single \
                 credential and receive another tenant's series. Add tenant=<local tenant> to \
                 each of those specs, naming the one local tenant whose queries may use that \
                 remote's credential (write one --remote-cluster per local tenant that needs the \
                 same remote, each with its own name and credential-file), or run one local \
                 tenant on an unkeyed bucket, or remove --remote-cluster. On a keyed bucket \
                 durable sys/auth tokens can onboard a tenant at any time, so tenant= is \
                 required there even with one --tenant-token.",
                unkeyed
                    .iter()
                    .map(|n| format!("'{n}'"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
    }
    // The static configuration is the whole tenant set only when no resolver
    // derives a tenant from a request or from the durable sys/auth map, and an empty set configures no tenants at
    // all rather than asserting there are none. Outside those two cases a
    // `tenant` value that is absent here may still resolve at request time, so
    // there is nothing to check. Note this is NOT gated on the coordinator being
    // single-tenant: two static tenants are two tenants and still a fully known
    // set, which is exactly the multi-tenant deployment the mapping is for.
    let known = local_tenant_hashes(tenant_tokens, alert_rule_tenants);
    if dynamic_resolver_reason(dev_insecure_tenant_header, durable_auth, auth).is_none()
        && !known.is_empty()
    {
        for rc in remote_clusters {
            if let Some(tenant) = &rc.tenant
                && !known.contains(&tenant.hash())
            {
                // Only the token map carries tenant NAMES; the alert-rules map
                // is keyed by hash, so it can be counted here but not listed.
                let mut names: Vec<&str> = tenant_tokens.values().map(|t| t.as_str()).collect();
                names.sort_unstable();
                names.dedup();
                anyhow::bail!(
                    "--remote-cluster '{}' maps to local tenant '{}', which no --tenant-token \
                     configures and no --alert-rules-file rule names (--tenant-token tenants: {}; \
                     --alert-rules-file adds {} more, matched by hash). Nothing on this \
                     coordinator can ever run a query for that tenant, so this remote would answer \
                     nothing at all. Fix the tenant name, configure a --tenant-token for it, \
                     give it an alert rule, or, on a bucket keyed with --tenant-hash-key-file \
                     (an existing unkeyed bucket cannot be re-keyed), provision it through sys/auth.",
                    rc.name,
                    tenant.as_str(),
                    if names.is_empty() {
                        "none".to_string()
                    } else {
                        names.join(", ")
                    },
                    known.len().saturating_sub(
                        tenant_tokens
                            .values()
                            .map(|t| t.hash())
                            .collect::<std::collections::HashSet<_>>()
                            .len()
                    )
                );
            }
        }
    }
    Ok(())
}

/// The dedicated listener the mTLS resolver runs on (ADR-0050 section 1).
/// `resolver` is wired only into this listener's router chain; the public
/// HTTP and gRPC/Flight chains are built from `ServerConfig::tenant_resolver`
/// and never see it.
pub struct MtlsListenerConfig {
    pub addr: SocketAddr,
    pub resolver: Arc<dyn TenantResolver>,
}

pub struct ServerConfig {
    pub mode: Mode,
    pub listen_http: SocketAddr,
    pub listen_grpc: SocketAddr,
    pub shard_count: u32,
    /// Per-shard in-flight flush bound, forwarded to
    /// [`ravel_ingest::IngestConfig::max_inflight_flushes`] on the metrics
    /// and span ingest pipelines (ADR-0067 decision 2, ADR-0076 decision 3),
    /// and on logs when
    /// [`config::IngestHoldConfig::logs_flush_concurrency`] is `None`. See
    /// `--max-inflight-flushes`.
    pub max_inflight_flushes: u32,
    /// Per-tenant share of a shard's flush permits, forwarded to
    /// [`ravel_ingest::IngestConfig::max_inflight_flushes_per_tenant`] on all
    /// three ingest pipelines (ADR-2708 D3). `None` resolves to `max(1,
    /// N - 1)` of each pipeline's own permits. See
    /// `--max-inflight-flushes-per-tenant`.
    pub max_inflight_flushes_per_tenant: Option<usize>,
    /// How many `target_bytes` of object a deferred buffer may hold before
    /// the object backstop exempts it from the per-tenant share, forwarded to
    /// [`ravel_ingest::IngestConfig::flush_object_backstop_multiple`] on all
    /// three ingest pipelines (ADR-2708 D3, configurable since issue #3662).
    /// See `--flush-object-backstop-multiple`.
    pub flush_object_backstop_multiple: usize,
    /// Per-shard bound on spawned-but-unreaped flush tasks, forwarded to
    /// [`ravel_ingest::IngestConfig::max_queued_flushes`] on the metrics and
    /// span ingest pipelines (issue #1740), and on logs when
    /// [`config::IngestHoldConfig::logs_flush_concurrency`] is `None`. A
    /// buffer over its memory backstop spawns even
    /// at the cap, so the queue can exceed this under memory pressure. See
    /// `--max-queued-flushes`.
    pub max_queued_flushes: u32,
    /// Enables the adaptive flush-delay corridor for the metrics ingest
    /// pipeline (ADR-0067 decision 3), forwarded to
    /// [`ravel_ingest::IngestConfig::adaptive_flush_delay`]. Does not apply
    /// to the log or span ingest pipelines. See `--adaptive-flush-delay`.
    pub adaptive_flush_delay: bool,
    /// Fast-tier flush age threshold, forwarded to
    /// [`ravel_ingest::IngestConfig::max_flush_delay`] on all three ingest
    /// pipelines (ADR-0076 decision 4). See `--max-flush-delay`.
    pub max_flush_delay: Duration,
    /// Idle-tier flush age threshold, forwarded to
    /// [`ravel_ingest::IngestConfig::max_flush_delay_idle`] on all three
    /// ingest pipelines (ADR-0076 decision 4). See `--max-flush-delay-idle`.
    pub max_flush_delay_idle: Duration,
    /// Byte threshold below which a buffer is idle-eligible, forwarded to
    /// [`ravel_ingest::IngestConfig::min_flush_bytes`] on all three ingest
    /// pipelines (ADR-0076 decision 4). See `--min-flush-bytes`.
    pub min_flush_bytes: usize,
    /// Opt-in sub-floor age tier, forwarded to
    /// [`ravel_ingest::IngestConfig::idle_flush_byte_floor`] on all three
    /// ingest pipelines (ADR-1737 decision 1). `0` disables it, which is the
    /// shipped default and leaves every buffer on today's two clocks. A
    /// non-zero value must be below `min_flush_bytes`; [`start`] refuses
    /// startup otherwise, in every [`Mode`], including the ones that build no
    /// ingest router. See
    /// `--idle-flush-byte-floor`, whose help states the buffered-mode loss
    /// window a non-zero floor accepts.
    pub idle_flush_byte_floor: usize,
    /// Forwarded to [`ravel_ingest::IngestConfig::emit_declared_stat_aggregates`]
    /// on the logs pipeline only: whether the declared-column stamps its
    /// commit records carry the sum and zero count (ADR-4628 decision 8).
    /// `true` emits them; `false` withholds them, as
    /// `--no-declared-stat-aggregates` does. The metrics and spans pipelines
    /// write no stamp. The maintain role's compactor takes the same switch
    /// through `maintain.compactor`.
    pub emit_declared_stat_aggregates: bool,
    pub tenant_resolver: Arc<dyn TenantResolver>,
    /// The dedicated mTLS listener (ADR-0050 section 1), `None` unless
    /// `--mtls-enabled`. Serves the same ingest and query surface as the
    /// public HTTP listener, resolved through `MtlsListenerConfig::resolver`
    /// instead of `tenant_resolver` above. Never shares a router with the
    /// public listeners, so a future refactor cannot reintroduce the mTLS
    /// resolver onto them by accident.
    pub mtls_listener: Option<MtlsListenerConfig>,
    /// An optional restriction on the tenants the fold and maintenance tasks
    /// act on (ADR-0048 decision 3). Both tasks derive their
    /// working tenant set from storage each cycle
    /// (`ravel_maintain::discover_tenants`); an empty `fold_tenants` (the
    /// default, from no `--tenant-token`/`--maintain-tenant`) means no
    /// restriction is configured, so every tenant storage reports data for is
    /// folded and maintained. A non-empty list narrows the storage-discovered
    /// set to exactly the named tenants, and a discovered tenant it excludes
    /// is counted, not silently dropped. Independent of `tenant_resolver`.
    ///
    /// This is the token-derived *fallback* allow-list: since ADR-0066 decision
    /// 6 it governs only tenants with no durable config record. A tenant that
    /// carries a config record is maintained unconditionally regardless of this
    /// list (removing its token never disables its retention), and no CLI flag
    /// can exclude a config-recorded tenant.
    pub fold_tenants: Vec<TenantHash>,
    pub fold: FoldTaskConfig,
    /// Background maintenance (compaction, retention, sweep) config. Its
    /// tenant set is storage-discovered each cycle, restricted by
    /// `fold_tenants` when non-empty (ADR-0048 decision 3). Spawned in
    /// [`Mode::Maintain`] and [`Mode::All`] only; `enabled` gates it
    /// ([`ServerConfig::runs_maintenance`]).
    pub maintain: MaintenanceTaskConfig,
    /// Background alert-rule evaluation (ADR-0043). Its tenant list is the key
    /// set of its own rule map, loaded from `--alert-rules-file`, independent
    /// of `fold_tenants`. Spawned only in the modes that build a query engine
    /// ([`Mode::All`] and [`Mode::Query`]); `enabled` gates it.
    pub alerting: AlertEvalConfig,
    /// JWKS refresh inputs for the OIDC tenant resolver (ADR-0042 decision 6),
    /// `Some` only when `--oidc-issuer`/`--oidc-jwks-url` are configured. When
    /// present, [`start`] does one blocking refresh (failing startup if it
    /// fails) before marking the server ready, then spawns the periodic task.
    pub oidc_refresh: Option<tenant::OidcRefreshParams>,
    /// Runtime opt-in for the OTAP gRPC `ArrowMetricsService` (ADR-0011). The
    /// `otap` cargo feature links the arrow decode stack; this field is the
    /// separate runtime toggle that decides whether *this* process registers
    /// the service. Has no effect at all when built without the `otap`
    /// feature. `main` sets it from the `--otap` flag (`config::Cli::otap`).
    pub otap: bool,
    /// The decoded bytes one OTAP `BatchArrowRecords` may hold across its
    /// payloads; each stream's decoder is built with it. Has no effect when
    /// built without the `otap` feature. `main` sets it from
    /// `--otap-max-decoded-batch-bytes`
    /// (`config::Cli::otap_max_decoded_batch_bytes`).
    pub otap_max_decoded_batch_bytes: u64,
    /// Tenant admission limits resolved from `--limits-file` (ADR-0051
    /// section 3), fed into the single shared `AdmissionController` [`start`]
    /// constructs: `defaults` becomes the controller's baseline and each
    /// `tenants` entry overrides it per tenant via `set_tenant_limits`.
    pub limits: LimitsConfig,
    /// `--metrics-tenant-labels` (ADR-0051 section 6, default off): render real
    /// per-tenant `tenant_hash` labels on the `/metrics` admission family
    /// instead of folding every tenant into `tenant_hash="other"`. Opt-in
    /// because it unbounds `/metrics` cardinality by tenant count on an
    /// unauthenticated route; on only where the scrape network is trusted.
    pub metrics_tenant_labels: bool,
    /// The bucket's 32-byte deployment key, `Some` only on a keyed bucket
    /// (ADR-0050 section 3). `main` fills it from the resolved tenancy; [`start`]
    /// builds one [`tenancy::RecoveryManifestWriter`] from it and threads it into
    /// every ingest path, so a keyed tenant's first write records its
    /// `sys/t/<tenant_hash>` recovery manifest. `None` on an unkeyed bucket,
    /// which needs no manifest.
    pub deployment_key: Option<Box<[u8; 32]>>,
    /// The durable, deployment-wide GC configuration read from (or bootstrapped
    /// into) `sys/gc` at startup (ADR-0050 section 4, EC4). `main` bootstraps or
    /// reads it and validates the maintain and query modes against it before
    /// building this config; [`start`] uses it to source the Flight SQL ticket
    /// ceiling (`protection_horizon - grace`) from this single durable authority
    /// rather than a hardcoded default, and validates the sourced ceiling.
    pub gc: ravel_maintain::GcConfigValues,
    /// The query engine's enforced deadline (`EngineConfig::deadline`),
    /// resolved from `--gc-max-query-duration` (11m derived when unset),
    /// ADR-0050 section 4, EC4. `main` validates this exact value `<=` stored
    /// `sys/gc.max_query_duration` before building this config; [`start`] then
    /// builds the real `QueryEngine` with it, so the deadline validated is the
    /// deadline enforced. Distinct from `sys/gc.max_query_duration` (the GC
    /// protection budget); this is the timeout the engine actually applies.
    pub query_deadline: Duration,
    /// How often the background store-reachability probe runs (ADR-0050 section
    /// 7, EC7), from `--store-probe-interval` (default 30s). [`start`] spawns one
    /// probe task per process at this cadence; it GETs the fixed `sys/tenancy`
    /// object, and after `store_probe::K` consecutive failures flips the
    /// reachability flag `/readyz` reads. Not mode-scoped: every mode builds a
    /// store handle and runs the probe. Zero is refused at startup.
    pub store_probe_interval: Duration,
    /// The fleet-global admission reconciliation interval `R` (ADR-0057 section
    /// 4), from `--admission-reconcile-interval` (default 10s). [`start`] spawns
    /// one reconciliation task per process at this cadence in the ingest-serving
    /// modes ([`Mode::All`]/[`Mode::Gateway`]); it writes this process's
    /// admission usage to a self-owned key and reads every sibling's to make the
    /// configured caps fleet-wide. Not spawned in query/maintain modes, which
    /// serve no ingest admission. Zero is refused at startup in every mode.
    pub admission_reconcile_interval: Duration,
    /// The fleet-global query concurrency ceiling (ADR-0061 decision 2), from
    /// `--max-concurrent-queries` (default
    /// [`ravel_query::QueryConcurrencyLimit::Unlimited`]). One shared controller
    /// per process gates every query surface (PromQL/HTTP, SQL/HTTP, Flight SQL
    /// `GetFlightInfo`) against it. [`start`] spawns a reconciliation task in the
    /// query-serving modes ([`Mode::All`]/[`Mode::Query`]) that makes the cap
    /// fleet-wide on the same cadence as the ingest one
    /// (`admission_reconcile_interval`, ADR-0057). Not spawned in
    /// gateway/maintain modes, which serve no queries; `Unlimited` (the default)
    /// never rejects and skips all reconciliation I/O.
    pub query_concurrency_limit: ravel_query::QueryConcurrencyLimit,
    /// The per-query S3 request budget (ADR-0073 decision 3, ADR-0075),
    /// resolved from `--max-s3-requests`. `main` fills it via
    /// [`crate::config::Cli::resolve_max_s3_requests_with`] at
    /// [`crate::query::server_seal_margin`]: an explicit flag is used verbatim,
    /// otherwise the budget is derived from `--shards`, the ingest flush
    /// cadence and the catalog's own seal margin, so a cold query over the
    /// longest healthy unsealed tail plus the fold-stall alert window fits at
    /// the configured shard count while a runaway query stays bounded (ADR-1306
    /// decisions 1 to 3). [`start`]
    /// threads this into the one process-wide `EngineConfig` both query
    /// surfaces (PromQL/HTTP and SQL/HTTP) share, so the resolved budget is the
    /// enforced budget. Distinct from the flat default an
    /// `EngineConfig::default()` would carry, which knows no shard count.
    pub max_s3_requests: ravel_query::RequestLimit,
    /// The four ADR-0088 operator-configurable query budgets, from
    /// `--fetch-concurrency`, `--max-segments`, `--sql-max-query-bytes`, and
    /// `--sql-tenant-max-bytes` (`main` fills this via
    /// [`crate::config::Cli::query_budgets`]). [`start`] folds
    /// `fetch_concurrency`/`max_segments` into the one process-wide
    /// `EngineConfig` both query surfaces share (PromQL/HTTP and SQL/HTTP), and
    /// passes `sql_max_query_bytes`/`sql_tenant_max_bytes` to
    /// [`query::build_sql_state`] so the SQL executor's per-query pool and
    /// per-tenant accountant enforce the configured ceilings. Every field's
    /// default equals today's compiled-in value, so an unset deployment is
    /// byte-identical to before these flags existed.
    pub query_budgets: crate::config::QueryBudgets,
    /// The at-rest scrub period `P` (ADR-0059 decision 1), from `--scrub-period`
    /// (default 7 days). [`start`] spawns one scrub task per process at a
    /// cadence derived from this, only where the maintenance loop runs
    /// ([`ServerConfig::runs_maintenance`], the background housekeeping over
    /// durable objects); it rotates the
    /// content-tier integrity check through the whole object corpus once per
    /// `P`, so sustained scrub read bandwidth is bounded at `corpus_bytes / P`.
    /// Not spawned in ingest/query modes, whose job is the hot path. Zero is
    /// refused at startup in every mode.
    pub scrub_period: Duration,
    /// Per-tenant POSTINGS indexed-field configuration (ADR-0049 decision 3), resolved from `--indexed-field` / `--indexed-field-tenant`.
    /// [`start`] wraps it in an `Arc` and hands it to the log ingest router,
    /// which resolves `fields_for(tenant_hash)` at flush time and feeds the
    /// result to `RlogWriter::with_indexed_fields`. This is the one production
    /// call site that reads the configuration.
    pub indexed_fields: crate::postings_config::IndexedFieldConfig,
    /// Per-tenant declared typed attribute columns for the `logs` SQL table
    /// (ADR-0090 decision 1), resolved from `--typed-attr-column` /
    /// `--typed-attr-column-tenant`. [`start`] wraps it in a
    /// `TenantConfigDeclaredColumns` cache-aside overlay (so a durable
    /// `TenantConfig.typed_attr_columns` override applies per tenant without a
    /// restart) and installs that on the shared `SqlExecutor`, which is the one
    /// production call site that reads it. Empty by default: a deployment that
    /// passes neither flag and writes no durable override serves every tenant
    /// the `logs` table's zero-declaration base schema, exactly as before these
    /// flags existed.
    pub typed_attr_columns: crate::typed_attr_config::TypedAttrColumnConfig,
    /// The credential profiles Parquet tables are read through (ADR-2040
    /// decision D1), loaded by `main` from `--parquet-profiles`, with Ravel's
    /// own data bucket, which they are refused from (D4). [`start`] installs
    /// Parquet sources on the shared `SqlExecutor` either way: `None` makes
    /// every Parquet table unqueryable, and a query naming one fails with a
    /// typed error saying no profile file is configured.
    pub parquet_profiles: Option<crate::config::ParquetProfiles>,
    /// `--disable-cache`: turn off every ADR-0046 read cache in the process,
    /// not just the fetcher cache. `main` sets it from
    /// `Cli::disable_cache`, the same flag `store::build_cache` reads to return
    /// a `None` fetcher cache; [`start`] additionally passes it to
    /// [`query::build_catalog`] so the catalog builds no byte cache either, so
    /// a memory-constrained `--disable-cache` deployment does not silently keep
    /// a 512 MiB catalog byte cache.
    pub disable_cache: bool,
    /// The resolved RAM budget for the query fetcher cache
    /// (`ResolvedPerformanceDefaults::cache_max_bytes`). `main` builds the
    /// fetcher cache from the resolved struct (`store::build_store`) before this
    /// config exists; [`start`] reads this value as the floor of the SQL
    /// bulk-scan threshold when it is handed a read cache
    /// ([`query::resolve_cache_bulk_scan_min_bytes`]) and as the budget the
    /// startup warm-up's logs metadata pass takes half of for its ceiling
    /// ([`cache_warm::LogsMetadataWarm::new`]), and hands the catalog
    /// byte cache its own
    /// [`Self::catalog_cache_max_bytes`]. The two are independent S3-FIFO ceilings,
    /// so neither claims the other's derived share of RAM. Ignored when
    /// `disable_cache` is set.
    pub cache_max_bytes: u64,
    /// The resolved RAM budget for the catalog byte cache
    /// (`ResolvedPerformanceDefaults::catalog_cache_max_bytes`), a SEPARATE S3-FIFO
    /// ceiling from [`Self::cache_max_bytes`]. `main` fills it from the resolved
    /// struct; [`start`] passes THIS value, not `cache_max_bytes`, to
    /// [`query::build_catalog`]. Resolved from its own `--catalog-cache-max-bytes`
    /// flag or, unset, its own derived share of `memory_budget_bytes`; since
    /// ADR-2023, `--cache-max-bytes` never reaches this field, on a loopback
    /// store or otherwise. Ignored when `disable_cache` is set.
    pub catalog_cache_max_bytes: u64,
    /// The ADR-1170 decisions 1/3/4 process-wide memory budget: the shared
    /// remainder left after the three hard cache carves
    /// (`ResolvedPerformanceDefaults::memory_remainder_bytes`), which `main`
    /// fills from the resolved struct. [`start`] wraps this in ONE
    /// `Arc<ravel_memory::MemoryBudget>` shared by the `sql`-featured
    /// `SqlExecutor` and its three fetchers (`build_sql_state`), the PromQL
    /// engine, the distributed fragment service, the startup cache warm pass
    /// and the `/metrics` gauges on `MetricsState`, so every reservation and
    /// the exposed gauges read the SAME counter rather than independently
    /// drifting instances.
    pub process_memory_budget_bytes: u64,
    /// Whether [`Self::process_memory_budget_bytes`] was sized from
    /// [`config::PERF_SOURCE_FALLBACK`] (host memory unknown), rather than
    /// derived from a measured host. On that path the raw remainder is
    /// `u64::MAX` minus the three hard cache carves, not `u64::MAX` itself; the
    /// `/metrics` `ravel_memory_budget_bytes` gauge clamps to `u64::MAX` when
    /// this is `true` so a dashboard's `== u64::MAX` unlimited check matches.
    pub process_memory_budget_is_fallback: bool,
    /// `--cache-dir`: the ADR-0046 local-disk cache tier's directory (#97),
    /// `None` when the flag is unset. `main` sets it from `Cli::cache_dir`.
    /// When `Some` and `disable_cache` is off, [`query::build_catalog`] attaches
    /// a `DiskCache` to the catalog byte cache, bounded by
    /// [`Self::catalog_cache_max_bytes`], and `store::build_cache` (reading
    /// `Cli::cache_dir` directly) attaches one to the fetcher cache, bounded by
    /// the resolved fetcher budget ([`Self::cache_max_bytes`]); the two tiers
    /// share one directory and no separate disk-capacity flag, not one number.
    /// `None` keeps the RAM-only path, byte-for-byte today's behavior.
    pub cache_dir: Option<std::path::PathBuf>,
    /// The RESOLVED per-process ceiling on in-flight resolve-path
    /// object-store requests (ADR-1733 decision 2), not the raw flag:
    /// `main` fills it from `ResolvedPerformanceDefaults`, which is either
    /// `--catalog-resolve-concurrency` when set or the value derived from this
    /// process's query concurrency. `None` means no ceiling was resolved,
    /// which leaves `ravel_catalog::CatalogConfig`'s own default in place;
    /// that default is the per-prefix bound, which every request is held to
    /// separately in any case. [`start`] passes this straight through to
    /// [`query::build_catalog`].
    pub catalog_resolve_concurrency: Option<usize>,
    /// The resolved permit counts of the ADR-1702 read and write CPU gates,
    /// from [`config::Cli::resolve_cpu_gate_permits`]. [`start`] builds both
    /// gates from this in every mode.
    pub cpu_gate_permits: config::CpuGatePermits,
    /// ADR-3718's flush-backlog hold settings, from
    /// [`config::Cli::resolve_ingest_hold`]. [`start`] spawns the backlog
    /// detector (`ingest_hold::Detector`) from this when `max_wait` is above
    /// zero, and publishes its congested flag into the shared
    /// [`ingest_concurrency::IngestConcurrencyController`] every ingest
    /// admission path already reads.
    pub ingest_hold: config::IngestHoldConfig,
    /// The process-wide in-flight ingest-request ceiling, from
    /// `--max-inflight-ingest-requests` (default `Bounded(1024)`, `0` maps to
    /// `Unlimited`). [`start`] builds one shared
    /// [`ingest_concurrency::IngestConcurrencyController`] from this and
    /// hands it to every `GatewayState`/`RemoteWriteState` it constructs, on
    /// both the public and mTLS listeners, so this single ceiling bounds
    /// in-flight OTLP and Remote Write requests process-wide. Unlike
    /// `query_concurrency_limit` above, this is never reconciled fleet-wide:
    /// each process sheds independently against its own local bound.
    pub ingest_concurrency_limit: ingest_concurrency::IngestConcurrencyLimit,
    /// The process-wide ceiling on strict writes holding a pending-ack
    /// permit: a write admitted by the ingest admission layer (OTLP HTTP,
    /// Remote Write, unary OTLP gRPC) from its request head to its durability
    /// acknowledgement, any other caller (OTAP, `ravel-cli load`) from its
    /// submit to the ack. From `--max-pending-strict-acks` (default
    /// 8,192, `0` = unlimited). [`start`] builds one shared
    /// [`ravel_ingest::PendingAckBudget`] from this for the metrics, log, and
    /// span routers, and refuses a value above
    /// [`tokio::sync::Semaphore::MAX_PERMITS`].
    pub max_pending_strict_acks: u64,
    /// The process-wide ingest buffer byte budget (ADR-0069 decision 1),
    /// from `--max-ingest-buffer-bytes` (default `Bounded(512 MiB)`, `0`
    /// maps to `Unlimited`). [`start`] builds one shared
    /// [`ravel_ingest::IngestByteBudget`] from this and installs it on the
    /// metrics, log, and span routers via `with_budget`, so a single ceiling
    /// bounds the sum of buffered ingest bytes across every signal. Like
    /// `ingest_concurrency_limit`, a per-process local bound, never reconciled.
    pub ingest_buffer_budget_limit: ravel_ingest::IngestByteBudgetLimit,
    /// How long re-derivable per-tenant state may sit idle before the
    /// background sweep evicts it (ADR-0069 decision 2), from
    /// `--idle-tenant-state-ttl` (default 1h; `Duration::ZERO` disables the
    /// sweep). [`start`] spawns one sweep task per process that evicts idle
    /// generation views (ingest-serving modes), catalog per-tenant caches
    /// (every mode builds a catalog), and SQL memory accountants with zero
    /// outstanding reservations (query-serving modes). Admission-controller
    /// state is explicitly excluded: its caps are correctness-bearing
    /// (ADR-0069 decision 2). Every evicted entry is re-derived on the tenant's
    /// next access.
    pub idle_tenant_state_ttl: Duration,
    /// The resolved ADR-0071 distributed read fan-out settings,
    /// `Some` only under `--distributed-query` (which requires
    /// `--fragment-key-file`). In a query-serving mode
    /// ([`Mode::All`]/[`Mode::Query`]) [`start`] then registers the
    /// cluster-internal, capability-guarded fragment `SeriesFetch` service on the
    /// gRPC listener (never the public HTTP or mTLS listeners), spawns the
    /// query-worker heartbeat under `sys/query/workers/`, and wires a
    /// coordinator [`ravel_query::distrib::Distributed`] context into the query
    /// engine. `None` (the default) leaves every query on the byte-identical
    /// local path and never binds the fragment surface.
    pub distrib: Option<crate::config::DistribSettings>,
    /// The resolved ADR-0071 cross-cluster federation remotes, from
    /// the repeatable `--remote-cluster` flag. Empty (the default) leaves the
    /// query engine with no federation seam, so every query resolves only local
    /// data. In a query-serving mode ([`Mode::All`]/[`Mode::Query`]) [`start`]
    /// builds one gRPC federation client per remote and installs a
    /// [`ravel_query::distrib::Federation`] on the engine; a federated query then
    /// sends its matchers and window to each remote under the operator credential
    /// configured here, never the calling client's. Independent of `distrib`
    /// above: federation is coordinator-side and needs no local fragment surface.
    ///
    /// Each remote is reached only by the local tenant its
    /// [`RemoteClusterConfig::tenant`](crate::config::RemoteClusterConfig::tenant)
    /// names, so a coordinator serving several local tenants keeps one remote
    /// credential per local tenant instead of sharing one across all of them. A
    /// local tenant no remote names runs a fully local query.
    pub remote_clusters: Vec<crate::config::RemoteClusterConfig>,
    /// The resolved query-audit pipeline config (ADR-0062 decision 2b), from
    /// `--audit-mode`/`--audit-max-batch`/`--audit-max-age`, or `None` under
    /// `--audit-mode off` (the default since the opt-in amendment). When it is
    /// `Some` in a query-serving mode ([`Mode::All`]/[`Mode::Query`]), [`start`]
    /// spawns one [`ravel_maintain::AuditPipeline`] from it and installs its
    /// sink on every query surface. When it is `None`, or in
    /// `Mode::Maintain`/`Mode::Gateway`, which serve no query surface, no
    /// pipeline is spawned and every query surface keeps
    /// [`ravel_maintain::NoopQueryAuditSink`].
    pub audit_pipeline: Option<ravel_maintain::AuditPipelineConfig>,
    /// How a query-audit record's `query.text` is recorded (ADR-0062 decision
    /// 2e), resolved from `--audit-text` and the audit token key by
    /// [`crate::config::resolve_audit_policy`]. [`start`] wraps the
    /// pipeline's sink with it, so the posture applies to every query surface
    /// at once and the pipeline itself only ever sees text this policy
    /// allowed. Defaults to
    /// [`AuditTextPolicy::Plaintext`](ravel_maintain::AuditTextPolicy::Plaintext)
    /// for an embedding that configures no key; a `ravel-server` process
    /// refuses to start under `--audit-text redacted` without one.
    pub audit_text: ravel_maintain::AuditTextPolicy,
    /// Upper bound on how long [`Running::shutdown`] spends draining ingest
    /// buffers and joining background tasks, from `--shutdown-timeout` (default
    /// [`DEFAULT_SHUTDOWN_TIMEOUT`]). Graceful shutdown flips readiness to
    /// draining, waits a short settle interval so probes observe 503, then
    /// bounds the whole drain by this value; if the drain overruns, shutdown
    /// returns an error, which `main` logs at error level before exiting
    /// non-zero, so the process still exits before Kubernetes escalates to
    /// SIGKILL. The default is deliberately below the Kubernetes
    /// default `terminationGracePeriodSeconds` ([`K8S_DEFAULT_GRACE_PERIOD`]),
    /// leaving headroom for the pod's preStop hook and the SIGTERM-to-exit path
    /// (the operator half of issue #1291 sets the pod grace period and preStop).
    pub shutdown_timeout: Duration,
    /// How long [`Running::shutdown`] waits, after flipping readiness to
    /// draining, before it closes any listener (default
    /// [`DEFAULT_DRAIN_SETTLE_INTERVAL`]). The window lets an in-flight `/readyz`
    /// probe observe 503 over a still-open listener, so Kubernetes stops routing
    /// new connections before the sockets close. It is a settle delay, paid once
    /// per shutdown and NOT counted against [`ServerConfig::shutdown_timeout`];
    /// the ADR-0071 heartbeat drain runs concurrently with it. In-process tests
    /// set it to zero so a suite that shuts a server down on every case does not
    /// pay it hundreds of times.
    pub drain_settle_interval: Duration,
    /// The maximum ingest lag from `--max-ingest-lag`, which [`start`] resolves
    /// into the catalog window and every admission bound; see
    /// [`resolve_ingest_lag`].
    pub max_ingest_lag: Duration,
    /// The process default strict flush policy from `--strict-flush-policy`
    /// (ADR-2793 decision 1), carried onto [`otlp_http::GatewayState`] and
    /// [`remote_write::RemoteWriteState`] by [`gateway_state`] and
    /// [`remote_write_state`]. See [`crate::config::StrictFlushPolicy`] for
    /// the header-interaction semantics.
    pub strict_flush_policy: crate::config::StrictFlushPolicy,
    /// The process `--default-ingest-mode` (ADR-5361 decision 1), or the
    /// required state over it under `--required-ingest-mode strict` (ADR-5479
    /// decision 3; [`crate::config::RequiredIngestMode::over`]), carried onto
    /// [`otlp_http::GatewayState`] and the gRPC ingest admission layer.
    /// Remote Write does not read it.
    pub default_ingest_mode: crate::config::DefaultIngestMode,
}

impl ServerConfig {
    /// Whether a catalog fold can run in this process at all, by EITHER route:
    /// the background fold task ([`fold::spawn`], which [`start`] spawns only
    /// in the modes [`Mode::runs_scheduled_fold`] names and which returns
    /// [`fold::FoldTasks::none`] under `--disable-fold`), or the on-demand route
    /// ([`Mode::mounts_on_demand_fold`], mounted regardless of
    /// `--disable-fold`).
    ///
    /// Gates the `ravel_catalog_fold_stamped_records_total` /
    /// `ravel_catalog_fold_stamped_entries_total` pair
    /// ([`metrics::MetricsState::can_fold`]). The totals those families render
    /// are process-global and both routes add to them, so a gate that followed
    /// only the background task hid real coverage from an operator who drives
    /// folds through the route: `--mode all --disable-fold` accumulated
    /// coverage while rendering no family at all.
    pub fn folds_in_process(&self) -> bool {
        let background_task = self.mode.runs_scheduled_fold() && self.fold.enabled;
        background_task || self.mode.mounts_on_demand_fold()
    }

    /// Whether [`start`] builds the maintenance membership, metrics and
    /// scrubber and hands the loop to [`maintain::spawn`]: always in
    /// [`Mode::Maintain`], whose `maintain.enabled` then only gates the loop
    /// itself, and in [`Mode::All`] when `maintain.enabled` is set, which
    /// `main` does unless `--disable-maintenance` is given
    /// ([`config::Cli::runs_maintenance`]). Never in [`Mode::Gateway`] or
    /// [`Mode::Query`].
    pub fn runs_maintenance(&self) -> bool {
        match self.mode {
            Mode::Maintain => true,
            Mode::All => self.maintain.enabled,
            Mode::Gateway | Mode::Query => false,
        }
    }

    /// Whether [`start`] keeps a record of this process under
    /// `sys/gateway/workers/` (ADR-5812 decision 4): it serves ingest and runs
    /// no maintenance loop, whose heartbeat would register it.
    fn registers_as_gateway(&self) -> bool {
        matches!(self.mode, Mode::All | Mode::Gateway) && !self.runs_maintenance()
    }
}

/// The warning [`start`] logs once when a [`Mode::All`] process maintains
/// without `--maintain-key-file`.
pub const EPHEMERAL_MAINTAIN_KEY_WARNING: &str = "maintenance: no --maintain-key-file, so this \
     --mode all process signs its maintain-worker records with an ephemeral key it generated at \
     startup and keeps in memory only. It admits no sibling and maintains every unit itself; two \
     processes maintaining one bucket need a shared --maintain-key-file";

/// One random maintain key for a [`Mode::All`] process started without
/// `--maintain-key-file`, logging [`EPHEMERAL_MAINTAIN_KEY_WARNING`] once per
/// key generated. [`start`] calls it once per process; the key is never
/// written anywhere. A sibling cannot hold it, so the process's live set stays
/// `{self}`: it owns every unit, as a single process should.
fn ephemeral_maintain_record_keys() -> anyhow::Result<ravel_maintain::worker_set::MaintainRecordKeys>
{
    use ring::rand::SecureRandom;
    let mut key = [0u8; 32];
    // hygiene-allow: unseeded-rng -- production key material, not a test draw
    ring::rand::SystemRandom::new()
        .fill(&mut key)
        .map_err(|_| anyhow::anyhow!("failed to generate an ephemeral maintain key"))?;
    let keys = ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[key])
        .map_err(|e| anyhow::anyhow!("failed to build the ephemeral maintain key: {e}"))?;
    tracing::warn!("{EPHEMERAL_MAINTAIN_KEY_WARNING}");
    Ok(keys)
}

/// Default `--shutdown-timeout`: the ceiling on the graceful-shutdown drain.
/// Kept below [`K8S_DEFAULT_GRACE_PERIOD`] so the process finishes draining and
/// exits on its own before Kubernetes escalates SIGTERM to SIGKILL, leaving
/// headroom for the preStop hook and final flush that the operator half of
/// issue #1291 configures.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(25);

/// Total graceful-shutdown drains this process ran past `--shutdown-timeout`
/// (issue #1742), monotonic. Rendered at `/metrics` as
/// `ravel_shutdown_drain_overrun_total`. Process-global rather than threaded
/// through `Running`/`MetricsState`, following [`store_probe::store_reachable`]'s
/// precedent: a process calls [`Running::shutdown`] at most once before
/// exiting, so there is nothing per-instance to share.
static DRAIN_OVERRUN_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Total drains that overran `--shutdown-timeout` (the
/// `ravel_shutdown_drain_overrun_total` counter source).
pub fn drain_overrun_total() -> u64 {
    DRAIN_OVERRUN_TOTAL.load(Ordering::Relaxed)
}

fn record_drain_overrun() {
    DRAIN_OVERRUN_TOTAL.fetch_add(1, Ordering::Relaxed);
}

/// Default `--max-ingest-lag`: how far behind ingest time a data point's event
/// time may fall before admission rejects it as [`ravel_otlp::Rejection::TooOld`]
/// (2h, ADR-0051 section 4). Sourced from [`ravel_catalog::DEFAULT_MAX_INGEST_LAG_NS`]
/// so this server-side default cannot drift from the catalog listing window's
/// own default; a test also pins it equal to the three OTLP limit defaults
/// ([`ravel_otlp::IngestLimits`], [`ravel_otlp::LogIngestLimits`],
/// [`ravel_otlp::SpanIngestLimits`]), so a deployment that leaves the flag unset
/// sees byte-identical behavior to before it existed. How the value resolves
/// into the catalog window: see [`resolve_ingest_lag`].
pub const DEFAULT_MAX_INGEST_LAG: Duration =
    Duration::from_nanos(ravel_catalog::DEFAULT_MAX_INGEST_LAG_NS as u64);

/// The catalog listing window and OTLP admission bound, in nanoseconds, that
/// [`resolve_ingest_lag`] builds from one `--max-ingest-lag` value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestLagConfig {
    /// The catalog listing window (`ravel_catalog::CatalogConfig::max_ingest_lag_ns`):
    /// how far behind a query's range start the commit listing extends. This is
    /// what decides whether old data is *discoverable*.
    pub catalog_window_ns: i64,
    /// The OTLP admission bound
    /// (`IngestLimits`/`LogIngestLimits`/`SpanIngestLimits::max_ingest_lag_ns`):
    /// how far behind ingest time an event may lag before it is rejected as too
    /// old. This is what decides whether old data is *admitted*.
    pub admission_lag_ns: i64,
}

/// Why a configured ingest-lag pair was refused at startup: the admission bound
/// exceeds the catalog listing window, so a point admitted in the gap between
/// them would be stored and acknowledged yet invisible to every non-token query
/// (ADR-0051, "Backfill and replay"). Both values are
/// named so the operator can see the exact inconsistency.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "admission max_ingest_lag of {admission_lag_ns} ns exceeds the catalog listing window of \
     {catalog_window_ns} ns: a point admitted in that gap would be stored and acknowledged but \
     invisible to every listing-window query. Widen the catalog window first, then the admission \
     bound (ADR-0051)."
)]
pub struct IngestLagWindowError {
    pub catalog_window_ns: i64,
    pub admission_lag_ns: i64,
}

/// Build the coordinated ingest-lag pair from one resolved `--max-ingest-lag`
/// duration (default [`DEFAULT_MAX_INGEST_LAG`], 2h), ADR-0051 section 4.
///
/// One value drives two bounds. The catalog listing window
/// (`ravel_catalog::CatalogConfig::max_ingest_lag_ns`) is how far behind a
/// query's range start the commit listing extends, and decides whether old
/// data is discoverable. The OTLP admission bound
/// (`IngestLimits`/`LogIngestLimits`/`SpanIngestLimits::max_ingest_lag_ns`) is
/// how far behind ingest time an event may lag before it is rejected as too
/// old, and decides whether old data is admitted. The admission bound must
/// never exceed the window: a point admitted in the gap would be stored and
/// acknowledged yet invisible to every non-token query. [`IngestLagConfig`]
/// keeps the two as separate fields so that invariant is a value a validator
/// can check, not merely a convention.
///
/// The catalog listing window is assigned FIRST, then the admission bound is
/// derived from the same value, so ADR-0051's "widen the window first, then
/// the admission bound" order holds by construction and the two can never be
/// set inconsistently through this path. The validation is still run: it is
/// the mechanical guard that the admission bound never exceeds the window, so
/// a future edge which decouples the two is caught at startup rather than
/// silently losing data, and it is what [`validate_ingest_lag_window`] pins
/// by test.
///
/// [`start`] calls this once, before it builds the catalog or any ingest
/// limits, and passes the window to the catalog and the admission bound to
/// every ingest surface (OTLP HTTP and gRPC for metrics, logs and spans; OTAP
/// and Remote Write for metrics). `main` also calls it, so the retention floor
/// is validated against the same window the catalog resolves with. Raise the
/// flag to replay telemetry older than the default after an outage or a bulk
/// import.
pub fn resolve_ingest_lag(max_ingest_lag: Duration) -> anyhow::Result<IngestLagConfig> {
    let ns = crate::config::duration_nanos_saturating(max_ingest_lag);
    let catalog_window_ns = ns;
    let admission_lag_ns = ns;
    validate_ingest_lag_window(catalog_window_ns, admission_lag_ns)?;
    Ok(IngestLagConfig {
        catalog_window_ns,
        admission_lag_ns,
    })
}

/// Refuse an ingest-lag pair whose admission bound exceeds the catalog listing
/// window, with a typed [`IngestLagWindowError`] naming both values. Split out
/// from [`resolve_ingest_lag`] so a test can drive an inconsistent pair through
/// it directly: the production path always feeds it equal values, so this is the
/// only way to exercise the refusal.
pub fn validate_ingest_lag_window(
    catalog_window_ns: i64,
    admission_lag_ns: i64,
) -> Result<(), IngestLagWindowError> {
    if admission_lag_ns > catalog_window_ns {
        Err(IngestLagWindowError {
            catalog_window_ns,
            admission_lag_ns,
        })
    } else {
        Ok(())
    }
}

/// Upper bound accepted for `--shutdown-timeout`. The CLI rejects a larger
/// value at flag parse (`Cli::parse_shutdown_timeout`); `start` copies the
/// public [`ServerConfig::shutdown_timeout`] field verbatim with no further
/// check, so a library embedder that sets that field directly is the only
/// caller who can carry a larger value into shutdown, where
/// [`listener_join_budget`] multiplies it by four and `Duration`'s checked
/// arithmetic would panic on an absurd value (a duration whose seconds exceed a
/// quarter of `u64::MAX`), turning a fat-fingered flag into a crash at the
/// moment the process is trying to shut down cleanly. One hour is far above any
/// real grace period yet nowhere near the overflow point, so the cap only ever
/// catches a mistake.
pub const MAX_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3600);

/// The Kubernetes default `terminationGracePeriodSeconds` (30s). Not read at
/// runtime: it pins the invariant that [`DEFAULT_SHUTDOWN_TIMEOUT`] stays below
/// the grace period, so the drain cannot be cut off mid-flight by a SIGKILL the
/// process could have beaten. A test asserts the ordering numerically.
pub const K8S_DEFAULT_GRACE_PERIOD: Duration = Duration::from_secs(30);

/// Default [`ServerConfig::drain_settle_interval`]: how long
/// [`Running::shutdown`] waits, after flipping readiness to draining, before it
/// begins closing listeners. This gives an in-flight readiness probe time to
/// observe 503 while the process is still routing, so Kubernetes stops sending
/// new connections before the listeners actually close. Small and fixed: it is a
/// settle delay, not part of the bounded drain budget. Tests set it to zero to
/// avoid paying it on every in-process shutdown.
pub const DEFAULT_DRAIN_SETTLE_INTERVAL: Duration = Duration::from_millis(500);

/// A running server instance. Dropping this without calling [`Running::shutdown`]
/// leaves the background listener tasks detached; always shut down explicitly.
pub struct Running {
    pub http_addr: SocketAddr,
    pub grpc_addr: Option<SocketAddr>,
    /// Bound address of the dedicated mTLS listener (ADR-0050 section 1),
    /// `Some` exactly when `ServerConfig::mtls_listener` was.
    pub mtls_addr: Option<SocketAddr>,
    /// Bound address of the dedicated TLS fragment listener (ADR-0071 amendment
    /// decision 1), `Some` exactly when `--fragment-listener` was configured on a
    /// `--distributed-query` query-serving process.
    pub fragment_addr: Option<SocketAddr>,
    /// Bound address of the admin listener (ADR-5647 decision 1), `Some`
    /// exactly when [`start`] was given one.
    pub admin_addr: Option<SocketAddr>,
    /// Refused SQL slice capabilities by reason (ADR-1689 decision 2), one set
    /// shared by the Flight service on every listener of this process, `Some`
    /// whenever Flight SQL is served. The same set `/metrics` renders as
    /// `ravel_sql_slice_rejects_total`; public as a test seam.
    #[cfg(feature = "flight-sql")]
    pub sql_slice_rejects: Option<ravel_sql::SliceRejectCounters>,
    /// SQL slice fetches this process's coordinator dialed over TLS (ADR-1689
    /// decision 1), `Some` whenever Flight SQL is served. The counter
    /// `/metrics` renders as `ravel_sql_slice_tls_dials_total`; public as a
    /// test seam.
    #[cfg(feature = "flight-sql")]
    pub sql_slice_tls_dials: Option<ravel_sql::SliceTlsDialCounter>,
    /// The SQL lane's worker roster, resolved per query exactly as the
    /// coordinator resolves it, `Some` under `--distributed-query` in a
    /// query-serving mode. Public as a test seam, so a test can read which
    /// location a slice is dialed at.
    #[cfg(feature = "flight-sql")]
    pub sql_slice_workers: Option<Arc<dyn ravel_sql::WorkerEndpoints>>,
    http_shutdown: oneshot::Sender<()>,
    http_task: JoinHandle<anyhow::Result<()>>,
    grpc_shutdown: Option<oneshot::Sender<()>>,
    grpc_task: Option<JoinHandle<anyhow::Result<()>>>,
    mtls_shutdown: Option<oneshot::Sender<()>>,
    mtls_task: Option<JoinHandle<anyhow::Result<()>>>,
    fragment_shutdown: Option<oneshot::Sender<()>>,
    fragment_task: Option<JoinHandle<anyhow::Result<()>>>,
    admin_shutdown: Option<oneshot::Sender<()>>,
    admin_task: Option<JoinHandle<anyhow::Result<()>>>,
    ingest_router: Option<Arc<IngestRouter>>,
    /// The process's one metric metadata sink (ADR-0085 decision 1), `Some`
    /// exactly in the ingest-serving modes that built it. Public by design as a
    /// test seam: an end-to-end test drives the durable flush deterministically
    /// with `metadata_sink.flush_once(now_ns)` rather than waiting on the real
    /// debounce window, following the repo's time-injection testing pattern.
    /// The supervised background flush loop still owns the production cadence
    /// (`metadata_sink_task`); this handle shares the same `Arc`.
    pub metadata_sink: Option<Arc<ravel_ingest::MetadataSink>>,
    /// The process's one query cost aggregator: the instance every query
    /// surface records into and `/metrics` renders the `ravel_query_*` family
    /// from. Public by design as a test seam, like [`Running::metadata_sink`]:
    /// the per-query outcome split
    /// ([`metrics::QueryAccountingMetrics::outcome_snapshot`]) is recorded on
    /// every exit path, the failed ones included, but is not rendered on
    /// `/metrics`, so an end-to-end test has no other way to assert that a
    /// query which failed after execution still left a usage record.
    pub query_accounting: Arc<metrics::QueryAccountingMetrics>,
    /// The query service backing the public HTTP router's query surfaces,
    /// `Some` in the query-serving modes that build one. Not layered onto the
    /// router itself: the MCP adapter (issue #1381) is the in-process
    /// transport that receives it, through its own router state rather than
    /// an axum route.
    pub query_service: Option<service::QueryService>,
    /// ADR-3718's head hold gate, for a reachability test to force the
    /// congested flag with [`ingest_hold::IngestHoldGate::force_for_test`]
    /// rather than drive a real flush backlog. Test-only seam, behind the
    /// same feature that exposes `force_for_test` itself.
    #[cfg(any(test, feature = "ingest-hold-test-support"))]
    pub ingest_hold: Arc<ingest_hold::IngestHoldGate>,
    /// ADR-3718's background backlog detector, `Some` exactly when
    /// `--ingest-hold-max-wait` is above 0. Stopped (aborted and awaited) in
    /// [`Running::shutdown`] after the listener join and the idle-tenant sweep
    /// stop, and before the ingest routers are drained: it captures metrics
    /// handles rather than router clones, but left running it is a task with
    /// no owner left to join it.
    ingest_hold_detector_task: Option<ingest_hold::DetectorTask>,
    /// The watch on the ingest byte budget, `Some` in the modes that buffer
    /// ingest. Stopped in [`Running::shutdown`] before the routers are drained,
    /// because a tick can hold a router for as long as it reads it.
    ingest_buffer_watch_task: Option<ingest_buffer_watch::WatchTask>,
    /// Whether every router [`drain_router`] was given during this shutdown
    /// actually reached sole ownership and joined its shard actors, read
    /// through [`Running::shard_actors_joined_handle`] once `shutdown` has
    /// run. Not itself behind the test-support feature (a single
    /// `Arc<AtomicBool>` costs nothing in production and keeping it
    /// unconditional avoids threading a second cfg through the shutdown
    /// body): a regression that leaks a router clone (the CPU-shed
    /// detector's own former bug) turns this `false` instead of failing
    /// loudly, so a shutdown test asserts on it directly rather than on
    /// `drain_router`'s best-effort warning log.
    shard_actors_joined: Arc<AtomicBool>,
    /// The query service backing the mTLS router's query surfaces, `Some`
    /// exactly when a query-serving mode was configured with an mTLS
    /// listener. A separate instance from [`Running::query_service`] because
    /// the two listeners authenticate against different resolvers; everything
    /// else the controls need is shared between them.
    pub mtls_query_service: Option<service::QueryService>,
    /// The alert state this process's evaluators publish and its
    /// `/api/v1/alerts` and `/api/v1/rules` routes serve.
    /// [`alerting::PublishedAlerts::none`] in a mode with no query surface.
    pub published_alerts: alerting::PublishedAlerts,
    log_ingest_router: Option<Arc<LogIngestRouter>>,
    span_ingest_router: Option<Arc<SpanIngestRouter>>,
    fold_tasks: fold::FoldTasks,
    maintenance_tasks: maintain::MaintenanceTasks,
    alert_tasks: alerting::AlertEvalTasks,
    jwks_refresh_task: tenant::JwksRefreshTask,
    store_probe_task: store_probe::StoreProbeTask,
    admission_reconcile_task: admission_reconcile::AdmissionReconcileTask,
    query_admission_reconcile_task: query_admission_reconcile::QueryAdmissionReconcileTask,
    scrub_task: scrub::ScrubTask,
    lifecycle_refresh_task: lifecycle_refresh::LifecycleRefreshTask,
    idle_tenant_state_task: idle_tenant_state::IdleTenantStateTask,
    metadata_sink_task: metadata_sink_task::MetadataSinkTask,
    /// The query-audit pipeline (ADR-0062 decision 2b), `Some` exactly in the
    /// query-serving modes that spawned one. `shutdown` drains it after
    /// every query surface and alert evaluator that could still submit to it has
    /// been signalled to stop and, unless its join was abandoned (the listeners
    /// at their sub-budget, an alert tick at the deadline of the background
    /// tasks), actually joined.
    audit_pipeline: Option<Arc<ravel_maintain::AuditPipeline>>,
    /// The bound on that drain: `--audit-max-age` plus [`AUDIT_DRAIN_GRACE`].
    audit_drain_timeout: Duration,
    /// The readiness handle, so [`Running::shutdown`] can flip it to draining
    /// before any listener closes. The `/readyz` handler holds a clone; both
    /// observe the same one-way drain latch.
    readiness: health::Readiness,
    /// The upper bound on the graceful-shutdown drain, copied from
    /// [`ServerConfig::shutdown_timeout`].
    shutdown_timeout: Duration,
    /// The pre-close readiness settle delay, copied from
    /// [`ServerConfig::drain_settle_interval`].
    drain_settle_interval: Duration,
    /// The ADR-0071 query-worker heartbeat handle, `Some` exactly when this
    /// process spawned one (a `--distributed-query` query-serving mode with a
    /// bound gRPC listener). [`Running::shutdown`] stops it before draining the
    /// routers so a draining process stops advertising itself to sibling
    /// coordinators.
    query_worker_heartbeat: Option<QueryWorkerHeartbeat>,
    /// The writer of this process's `sys/gateway/workers/` record, `Some` in a
    /// process that serves ingest and runs no maintenance loop.
    gateway_heartbeat: Option<gateway_record::GatewayHeartbeat>,
    /// The ADR-1702 runtime heartbeat task, `Some` when [`start`] spawned it.
    /// A caller of [`start_with_heartbeat`] owns its own task instead. Held
    /// to the end of [`Running::shutdown`], so the heartbeat keeps beating
    /// through the drain.
    runtime_heartbeat_task: Option<AbortOnDrop>,
    /// The `sys/compat` refresh loop (ADR-4233 decision 3), `Some` when this
    /// process holds a compat view.
    compat_refresh_task: Option<AbortOnDrop>,
    /// This process's `sys/compat` view, `None` on an unkeyed bucket.
    compat_view: Option<ravel_catalog::compat::CompatView>,
    /// The ADR-1170 process memory budget, whose host-memory gate the memory
    /// gate sampler (ADR-2633, as amended for issue #2806) writes.
    process_memory_budget: Arc<ravel_memory::MemoryBudget>,
    /// This process's hold on `<cache-dir>/sql-spill/<instance-id>` (ADR-0954
    /// requirement 7, amended by issue #2416), `Some` when SQL spill resolved
    /// under `--cache-dir`. Its lock tells every other process's startup sweep
    /// the root is live, so it is held to the end of [`Running::shutdown`]. A
    /// query whose join that shutdown abandoned, of a listener or of an alert
    /// tick, can outlive it. A sweep by another process then fails its spill.
    #[cfg(feature = "sql")]
    sql_spill_owner: Option<ravel_sql::spill::SpillRootOwner>,
}

/// Aborts the task when dropped.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Handle to the ADR-0071 query-worker heartbeat loop, held on [`Running`] so
/// graceful shutdown stops it deterministically rather than leaving it detached.
/// [`QueryWorkerHeartbeat::shutdown`] signals the loop, which overwrites this
/// process's `sys/query/workers/<uuid>` record with a drained stamp no reader
/// accepts as live before returning, then joins the task.
///
/// That join is unbounded on its own: the loop's final drain
/// (`QueryWorkers::mark_drained`) ends in an object-store PUT, which takes no
/// deadline. Every caller
/// must therefore impose one; [`Running::shutdown`] uses
/// [`heartbeat_stop_budget`].
struct QueryWorkerHeartbeat {
    shutdown: oneshot::Sender<()>,
    handle: JoinHandle<()>,
}

impl QueryWorkerHeartbeat {
    /// Stop the heartbeat loop and wait for it to drain its record and exit.
    /// Unbounded by construction (see the type's own docs): call it under a
    /// timeout. Dropping the returned future on that timeout detaches the task
    /// rather than cancelling the drain write, so a store that answers late can
    /// still complete it before the process exits.
    async fn shutdown(self) {
        // The receiver is dropped only when the loop exits, so a send error
        // means it already stopped; either way we then join it.
        let _ = self.shutdown.send(());
        if let Err(err) = self.handle.await {
            tracing::warn!(
                error = %err,
                "query-worker heartbeat task did not exit cleanly during shutdown (panic or \
                 cancellation)"
            );
        }
    }
}

/// Flatten a listener task's `JoinHandle` result: a task that returned `Err`
/// and a task that panicked (a `JoinError`) both become the `Err`, so neither a
/// listener error nor a listener panic is silently swallowed.
fn flatten_join(joined: Result<anyhow::Result<()>, tokio::task::JoinError>) -> anyhow::Result<()> {
    match joined {
        Ok(inner) => inner,
        Err(join_err) => Err(anyhow::Error::new(join_err)),
    }
}

/// The slice of `--shutdown-timeout` the listener join may consume before the
/// rest of the drain must proceed. A listener held open by an in-flight request
/// (a query can run to its own wall deadline, which the shipped defaults put
/// ABOVE `--shutdown-timeout`) must not spend the whole budget joining sockets:
/// the ingest flush is ATTEMPTED BEFORE this join, so a join that overruns this
/// fraction is abandoned and the remaining shutdown steps still run within the
/// overall budget. Four fifths leaves a reserve for those steps while still
/// giving connections almost the full window to close cleanly.
fn listener_join_budget(shutdown_timeout: Duration) -> Duration {
    shutdown_timeout * 4 / 5
}

/// The bound on stopping the ADR-0071 heartbeat, expressed as a slice of
/// `--shutdown-timeout`.
///
/// The stop cannot move inside the bounded drain block: the drained-stamp
/// write has to be ATTEMPTED while the listeners still serve, so a sibling coordinator drops
/// this worker from its live set before the fragment socket disappears, and the
/// drain block runs after the close signal. It therefore carries a bound of its
/// own. It needs one: [`QueryWorkerHeartbeat::shutdown`] awaits a loop whose
/// final step is an [`ObjectStoreBackend::put`] of the drained stamp, which
/// takes no deadline, and
/// the S3 backend retries a deadline-less operation internally for about
/// `retry_timeout + request_timeout` (roughly 200s; the numbers are stated in
/// `ravel_object_store::s3`, whose comment rests on every caller passing a
/// deadline). Unbounded, an unreachable store holds the process there while the
/// ingest buffers are still unflushed and the kubelet escalates to SIGKILL,
/// which is the failure issue #1291 exists to fix.
///
/// A tenth of the budget is ample for one PUT against a reachable store, and
/// it runs concurrently with the pre-close readiness settle, so on the healthy
/// path it costs nothing at all. It also keeps this bound plus
/// `--shutdown-timeout` below [`K8S_DEFAULT_GRACE_PERIOD`] at the shipped
/// defaults, which `default_shutdown_timeout_is_below_the_kubernetes_grace_period`
/// pins. A stamp write cut off here self-corrects, but not instantly: the record
/// ages out of a sibling's live set only once its stamp passes the staleness
/// window (`liveness_factor * heartbeat_interval`, three heartbeat intervals,
/// about 180s at the `ravel_fleet` defaults of a 60s interval and a factor of
/// 3). For that whole window a sibling coordinator can still route a fragment
/// to this draining worker; the stamp-before-close ordering above is what
/// keeps the healthy path from paying it.
///
/// The same slice bounds the maintain worker's drained stamp
/// ([`write_drained_stamp`]) and a gateway's
/// ([`gateway_record::GatewayHeartbeat::drain`]). Both are written inside the
/// drain, so they add nothing to that sum.
fn heartbeat_stop_budget(shutdown_timeout: Duration) -> Duration {
    shutdown_timeout / 10
}

/// How long after the drain started the joins of the background tasks are given
/// up (ADR-5812 decision 2 for the scheduled fold, maintenance and scrub). It
/// leaves one [`heartbeat_stop_budget`] of `--shutdown-timeout` for what follows
/// them: the drained stamp, and beside it the query-audit drain. The metadata
/// sink's final flush runs beside the joins and is not under this deadline.
fn task_join_budget(shutdown_timeout: Duration) -> Duration {
    shutdown_timeout - heartbeat_stop_budget(shutdown_timeout)
}

/// Run `stop`, which signals the task called `name` on its first poll and then
/// joins it, until `deadline`. Returns `name` when the join is cut off there. It
/// is then abandoned: the task runs on until its cycle or the process ends. With
/// `deadline` already past, the task is signalled and its join abandoned at
/// once, an idle task's too.
async fn join_until(
    deadline: tokio::time::Instant,
    name: &'static str,
    stop: impl Future<Output = ()>,
) -> Option<&'static str> {
    let joined = tokio::time::timeout_at(deadline, stop).await;
    joined.is_err().then_some(name)
}

/// Log the tasks whose joins [`join_until`] gave up, when there are any.
fn warn_abandoned_joins(abandoned: &[&str]) {
    if !abandoned.is_empty() {
        tracing::warn!(
            tasks = abandoned.join(", "),
            "background tasks had not stopped by their shutdown deadline; abandoning their joins \
             and proceeding with the drain"
        );
    }
}

/// Write the drained stamp of a process that ran the maintenance loop, so a
/// sibling drops it on its next registry read (ADR-5812 decision 2). Given up
/// at `deadline`: the record then ages out of sibling live sets, as after a
/// crash.
async fn write_drained_stamp(
    record: &maintain_record::WorkerRecord,
    deadline: tokio::time::Instant,
) {
    match tokio::time::timeout_at(deadline, record.drain()).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!(
            error = %err,
            "maintain worker drain write on shutdown failed; siblings drop this worker once its \
             last heartbeat is outside the liveness window"
        ),
        Err(_) => tracing::warn!(
            "maintain worker drain write did not finish within its bound; unless the store still \
             applies it, siblings drop this worker once its last heartbeat is outside the \
             liveness window"
        ),
    }
}

/// Await every (already-signalled) listener task and return the first error a
/// listener surfaced (a returned `Err` or a panic), or `Ok(())` if all closed
/// cleanly. Every task is awaited before any error is returned, so one listener
/// erroring never leaves a sibling unjoined.
async fn join_listeners(listener_tasks: Vec<JoinHandle<anyhow::Result<()>>>) -> anyhow::Result<()> {
    let mut first_err: anyhow::Result<()> = Ok(());
    for task in listener_tasks {
        if let Err(err) = flatten_join(task.await)
            && first_err.is_ok()
        {
            first_err = Err(err);
        }
    }
    first_err
}

/// An ingest router whose shard actors graceful shutdown drains. Flushing takes
/// `&self`, so it can be attempted regardless of how many clones are live (it
/// does not, on its own, establish that every buffered record reached the
/// store); joining the shard actors consumes the sole `Arc`
/// owner. The trait exists so [`drain_router`] can be one helper over all three
/// concrete routers (metrics, logs, spans) and be unit-tested against a fake,
/// which is what pins the "flush always runs, join is best-effort" contract.
trait DrainRouter: Send + Sync + 'static {
    /// Attempt to flush every shard buffer. `&self`, so it runs even while
    /// another task still holds a clone of this router.
    fn flush_all(&self) -> impl std::future::Future<Output = ()> + Send;
    /// Join the shard actors, consuming the sole owner.
    fn join_actors(self) -> impl std::future::Future<Output = ()> + Send;
}

impl DrainRouter for IngestRouter {
    fn flush_all(&self) -> impl std::future::Future<Output = ()> + Send {
        IngestRouter::flush_all(self)
    }
    fn join_actors(self) -> impl std::future::Future<Output = ()> + Send {
        self.shutdown()
    }
}

impl DrainRouter for LogIngestRouter {
    fn flush_all(&self) -> impl std::future::Future<Output = ()> + Send {
        LogIngestRouter::flush_all(self)
    }
    fn join_actors(self) -> impl std::future::Future<Output = ()> + Send {
        self.shutdown()
    }
}

impl DrainRouter for SpanIngestRouter {
    fn flush_all(&self) -> impl std::future::Future<Output = ()> + Send {
        SpanIngestRouter::flush_all(self)
    }
    fn join_actors(self) -> impl std::future::Future<Output = ()> + Send {
        self.shutdown()
    }
}

/// The ingest health sources the readiness probe consults (issue #1299): one
/// per present router, across all three signals (metrics, logs, spans).
///
/// Deliberately pushes each router's METRICS handle, never a clone of the
/// router `Arc` itself. `drain_router` below joins a router's shard actors only
/// when it is the sole `Arc` owner, and `readiness` lives for the whole
/// process, so a router clone parked in readiness makes that `Arc::try_unwrap`
/// fail on every graceful shutdown and the actors are never joined. The metrics
/// handle carries the same condemned-shard count, is shared by design, and
/// keeps reading correctly after the router itself is dropped, which a `Weak`
/// would not.
fn ingest_health_sources(
    metrics_router: Option<&Arc<IngestRouter>>,
    log_router: Option<&Arc<LogIngestRouter>>,
    span_router: Option<&Arc<SpanIngestRouter>>,
) -> Vec<Arc<dyn health::IngestHealth>> {
    let mut sources: Vec<Arc<dyn health::IngestHealth>> = Vec::new();
    if let Some(router) = metrics_router {
        sources.push(router.metrics_handle() as Arc<dyn health::IngestHealth>);
    }
    if let Some(router) = log_router {
        sources.push(router.metrics_handle() as Arc<dyn health::IngestHealth>);
    }
    if let Some(router) = span_router {
        sources.push(router.metrics_handle() as Arc<dyn health::IngestHealth>);
    }
    sources
}

/// The sampler ADR-3718's head-hold detector polls: one
/// [`ingest_hold::RouterQueue`] per configured ingest router, carrying that
/// router's queued flushes and its own queued-flush cap (its shard count times
/// the per-shard cap `config` builds that router with), plus the routers'
/// summed deferred-flush-trigger counters.
///
/// Captures metrics handles only, never router `Arc` clones, for the reason
/// [`ingest_health_sources`] gives: a clone held by the detector would keep
/// [`drain_router`]'s `Arc::try_unwrap` from joining the shard actors.
fn ingest_hold_sample_source(
    metrics_router: Option<&Arc<IngestRouter>>,
    log_router: Option<&Arc<LogIngestRouter>>,
    span_router: Option<&Arc<SpanIngestRouter>>,
    config: &ServerConfig,
) -> impl Fn() -> ingest_hold::CongestionSample + Send + 'static {
    let cap = ingest_hold::queued_flush_cap;
    let (_, log_queue_cap) = log_permits_and_queue_cap(config);
    let metrics = metrics_router.map(|r| {
        (
            r.metrics_handle(),
            cap(r.shard_count(), config.max_queued_flushes),
        )
    });
    let log = log_router.map(|r| (r.metrics_handle(), cap(r.shard_count(), log_queue_cap)));
    let span = span_router.map(|r| {
        (
            r.metrics_handle(),
            cap(r.shard_count(), config.max_queued_flushes),
        )
    });
    move || {
        let mut sample = ingest_hold::CongestionSample::default();
        if let Some((m, cap)) = &metrics {
            sample.routers.push(ingest_hold::RouterQueue {
                queued_flushes: m.snapshot().flushes_queued_total,
                cap: *cap,
            });
            sample.deferred_total += m.flush_trigger_deferred_total();
        }
        if let Some((m, cap)) = &log {
            sample.routers.push(ingest_hold::RouterQueue {
                queued_flushes: m.snapshot().flushes_queued_total,
                cap: *cap,
            });
            sample.deferred_total += m.flush_trigger_deferred_total();
        }
        if let Some((m, cap)) = &span {
            sample.routers.push(ingest_hold::RouterQueue {
                queued_flushes: m.snapshot().flushes_queued_total,
                cap: *cap,
            });
            sample.deferred_total += m.flush_trigger_deferred_total();
        }
        sample
    }
}

/// Each ingest pipeline's counters of rows acknowledged in buffered mode, for
/// [`Running::shutdown`] to read after the drain that owned the routers is
/// gone.
///
/// Holds metrics handles only, never router `Arc` clones, for the reason
/// [`ingest_health_sources`] gives.
#[derive(Clone)]
pub struct AckedRowHandles {
    metrics: Option<Arc<ravel_ingest::IngestMetrics>>,
    logs: Option<Arc<ravel_ingest::LogIngestMetrics>>,
    spans: Option<Arc<ravel_ingest::SpanIngestMetrics>>,
}

impl AckedRowHandles {
    fn new(
        metrics_router: Option<&Arc<IngestRouter>>,
        log_router: Option<&Arc<LogIngestRouter>>,
        span_router: Option<&Arc<SpanIngestRouter>>,
    ) -> Self {
        AckedRowHandles {
            metrics: metrics_router.map(|r| r.metrics_handle()),
            logs: log_router.map(|r| r.metrics_handle()),
            spans: span_router.map(|r| r.metrics_handle()),
        }
    }

    fn counters(&self) -> impl Iterator<Item = (Signal, &ravel_ingest::AckedRowCounters)> {
        let metrics = self.metrics.as_ref().map(|m| m.acked_rows());
        let logs = self.logs.as_ref().map(|m| m.acked_rows());
        let spans = self.spans.as_ref().map(|m| m.acked_rows());
        [
            (Signal::Metrics, metrics),
            (Signal::Logs, logs),
            (Signal::Spans, spans),
        ]
        .into_iter()
        .filter_map(|(signal, counters)| Some((signal, counters?)))
    }

    /// Each present pipeline's counts, in the order metrics, logs, spans.
    pub fn snapshots(&self) -> Vec<(Signal, ravel_ingest::AckedRowsSnapshot)> {
        self.counters()
            .map(|(signal, counters)| (signal, counters.snapshot()))
            .collect()
    }

    /// Counts the rows a drain cut off by `--shutdown-timeout` left unwritten,
    /// with one ERROR line per signal that had any.
    fn record_shutdown_overrun(&self) {
        for (signal, counters) in self.counters() {
            counters.record_shutdown_overrun(signal);
        }
    }
}

/// Attempt to flush a router's buffers. Does nothing for a signal this process
/// has no router for.
async fn flush_router<R: DrainRouter>(router: Option<&R>) {
    if let Some(router) = router {
        router.flush_all().await;
    }
}

/// Attempt to flush a router's buffers, then join its shard actors only as a
/// best-effort step. The flush ALWAYS runs (it takes `&self`); the join runs
/// only when this is the sole `Arc` owner, because joining consumes the router.
/// If another task still holds a clone the flush still runs but the actors are
/// not joined. The join adds durability: it is each actor's teardown drain,
/// whose bypass passes write a buffer the flush had to keep, such as one held
/// on a generation view the flush's own re-read of the provisioning record
/// could not confirm (ADR-1642 scan-set amendment). An unjoined router leaves
/// those buffers to the channel-close drain that runs, unawaited, when its last
/// clone drops. Factored out of
/// [`Running::shutdown`] so the "flush is unconditional, join is best-effort"
/// contract is unit-testable; deleting the flush here makes that test fail
/// rather than passing on the incidental flush a later owner's own shutdown
/// would perform.
async fn drain_router<R: DrainRouter>(router: Option<Arc<R>>, label: &str) -> bool {
    let Some(router) = router else {
        return true;
    };
    router.flush_all().await;
    match Arc::try_unwrap(router) {
        Ok(sole) => {
            sole.join_actors().await;
            true
        }
        Err(_) => {
            tracing::warn!(
                "{label} ingest router still has outstanding references; ingest flush completed, \
                 shard actors not joined"
            );
            false
        }
    }
}

impl Running {
    /// This process's `sys/compat` view (ADR-4233 decision 3), read by
    /// first-touch provisioning, the catalog fold and the alert evaluator;
    /// `None` on an unkeyed bucket.
    pub fn compat_view(&self) -> Option<&ravel_catalog::compat::CompatView> {
        self.compat_view.as_ref()
    }

    /// Whether `start` spawned a query-audit pipeline for this process:
    /// `true` in [`Mode::All`]/[`Mode::Query`] when
    /// [`ServerConfig::audit_pipeline`] is `Some`, `false` under
    /// `--audit-mode off` and in [`Mode::Maintain`]/[`Mode::Gateway`], which
    /// serve no query surface.
    pub fn has_audit_pipeline(&self) -> bool {
        self.audit_pipeline.is_some()
    }

    /// The readiness handle this server's `/readyz` reads, for the
    /// `--listen-health` listener, which runs outside this server's routers
    /// (ADR-1702 decision 8).
    pub fn readiness(&self) -> health::Readiness {
        self.readiness.clone()
    }

    /// The process memory budget, for `main` to start the memory gate
    /// sampler on (ADR-2633 task 2).
    pub fn process_memory_budget(&self) -> Arc<ravel_memory::MemoryBudget> {
        self.process_memory_budget.clone()
    }

    /// The [`Running::shard_actors_joined`] handle, read after
    /// [`Running::shutdown`] consumes `self` and returns. Test-only seam,
    /// behind the same feature as [`Running::ingest_hold`].
    #[cfg(any(test, feature = "ingest-hold-test-support"))]
    pub fn shard_actors_joined_handle(&self) -> Arc<AtomicBool> {
        self.shard_actors_joined.clone()
    }

    /// This process's acknowledged-row counters, readable after
    /// [`Running::shutdown`] consumes `self`. Test-only seam, behind the same
    /// feature as [`Running::ingest_hold`].
    #[cfg(any(test, feature = "ingest-hold-test-support"))]
    pub fn acked_row_handles(&self) -> AckedRowHandles {
        AckedRowHandles::new(
            self.ingest_router.as_ref(),
            self.log_ingest_router.as_ref(),
            self.span_ingest_router.as_ref(),
        )
    }

    /// Gracefully stop the server: flip readiness to draining so a probe sees
    /// 503 before any listener closes, drain the ADR-0071 heartbeat record
    /// concurrently with a short settle wait, then attempt to flush ingest
    /// buffers before joining the listeners, join the listeners under their own
    /// sub-budget, and join the shard actors and background tasks.
    ///
    /// Every step carries a bound. The drain from the listener close signal
    /// onwards is bounded by `--shutdown-timeout`, with the listener join carved
    /// into its own sub-budget inside it; the heartbeat stop runs ahead of that
    /// close signal and so carries a tenth of `--shutdown-timeout` as its own
    /// bound instead. Nothing on the path awaits an object-store operation
    /// without a bound above it.
    ///
    /// The background tasks with a cycle that can wait on the store or the
    /// network are signalled together and joined until one shared deadline
    /// inside the drain ([`task_join_budget`]): scheduled fold, maintenance,
    /// scrub, alert evaluation, JWKS refresh, store probe, both admission
    /// reconciles and lifecycle refresh. A join that a cycle outlasts is
    /// abandoned with a warning. As soon as the fold, maintenance and scrub
    /// joins have ended, and without waiting for the others, a process that ran
    /// the maintenance loop stops its heartbeats and overwrites its registry
    /// record with a drained stamp ([`write_drained_stamp`]).
    ///
    /// A process with a gateway record does the same with it once the ingest
    /// routers are drained ([`gateway_record::GatewayHeartbeat::drain`]).
    ///
    /// The flush runs BEFORE the listener join precisely so the listener join
    /// cannot consume the budget the flush needs: a connection held open to its
    /// wall deadline (above `--shutdown-timeout` by default) cannot stop the
    /// flush from being attempted. A listener error is surfaced only after the
    /// drain runs, never in place of it; a drain that overruns the timeout
    /// returns an error so the process exits non-zero rather than reporting a
    /// clean shutdown it did not achieve. The query-audit pipeline is drained
    /// after the background-task joins, inside that same budget. The metadata
    /// sink's final flush starts with those joins and runs beside them and the
    /// audit drain. It has no bound but `--shutdown-timeout`, and one that is
    /// still running then is an overrun.
    pub async fn shutdown(self) -> anyhow::Result<()> {
        let Running {
            http_shutdown,
            http_task,
            grpc_shutdown,
            grpc_task,
            mtls_shutdown,
            mtls_task,
            fragment_shutdown,
            fragment_task,
            admin_shutdown,
            admin_task,
            ingest_router,
            log_ingest_router,
            span_ingest_router,
            fold_tasks,
            maintenance_tasks,
            alert_tasks,
            jwks_refresh_task,
            store_probe_task,
            admission_reconcile_task,
            query_admission_reconcile_task,
            scrub_task,
            lifecycle_refresh_task,
            idle_tenant_state_task,
            metadata_sink_task,
            audit_pipeline,
            audit_drain_timeout,
            readiness,
            shutdown_timeout,
            drain_settle_interval,
            query_worker_heartbeat,
            gateway_heartbeat,
            runtime_heartbeat_task: _runtime_heartbeat_task,
            compat_refresh_task: _compat_refresh_task,
            ingest_hold_detector_task,
            ingest_buffer_watch_task,
            shard_actors_joined,
            #[cfg(feature = "sql")]
                sql_spill_owner: _sql_spill_owner,
            // `..` drops the fields with no shutdown behavior: the bound addresses
            // and the `metadata_sink`/`query_service`/`mtls_query_service`
            // handles. The struct has no `Drop`, so they are released here. This
            // is load-bearing: a future field holding a *clone* of an ingest
            // router would be dropped silently here, keeping that clone alive and
            // making the best-effort `try_unwrap` join in `drain_router` fail on
            // every shutdown. Name any such field explicitly above and release it
            // before the router join.
            ..
        } = self;

        // Flip readiness to draining FIRST, before any listener closes, and stop
        // the ADR-0071 heartbeat CONCURRENTLY with the settle wait. Draining the
        // heartbeat record while the fragment listener is still open lets a
        // sibling coordinator drop this worker from its live set before the
        // socket closes, instead of routing a fragment to a listener that is
        // about to disappear mid-join. The settle wait then gives an in-flight
        // `/readyz` probe time to observe 503 over the still-open listeners, so
        // Kubernetes stops sending new connections before they close.
        //
        // That stop carries `heartbeat_stop_budget` rather than the drain
        // block's `--shutdown-timeout`, because it has to run BEFORE the close
        // signal below and it awaits a deadline-less object-store PUT:
        // unbounded, an unreachable store would hold the process here with
        // every ingest buffer still unflushed.
        readiness.begin_drain();
        let settle = tokio::time::sleep(drain_settle_interval);
        match query_worker_heartbeat {
            Some(heartbeat) => {
                let heartbeat_budget = heartbeat_stop_budget(shutdown_timeout);
                let stop = tokio::time::timeout(heartbeat_budget, heartbeat.shutdown());
                let (stopped, _) = tokio::join!(stop, settle);
                if stopped.is_err() {
                    tracing::warn!(
                        timeout_ms = heartbeat_budget.as_millis(),
                        "query-worker heartbeat stop did not finish within its bound; proceeding \
                         with the drain, and the record ages out of sibling live sets on its own"
                    );
                }
            }
            None => settle.await,
        }

        // Signal every listener to stop. These sends are synchronous; the tasks
        // close their sockets and finish on their own, joined below.
        let _ = http_shutdown.send(());
        if let Some(tx) = grpc_shutdown {
            let _ = tx.send(());
        }
        if let Some(tx) = mtls_shutdown {
            let _ = tx.send(());
        }
        if let Some(tx) = fragment_shutdown {
            let _ = tx.send(());
        }
        if let Some(tx) = admin_shutdown {
            let _ = tx.send(());
        }

        let mut listener_tasks: Vec<JoinHandle<anyhow::Result<()>>> = vec![http_task];
        listener_tasks.extend(grpc_task);
        listener_tasks.extend(mtls_task);
        listener_tasks.extend(fragment_task);
        listener_tasks.extend(admin_task);

        // A listener error captured inside the drain must survive even if the
        // OUTER `--shutdown-timeout` fires and drops the drain future, so it is
        // parked here rather than returned out of `drain`.
        let listener_err_cell: Arc<std::sync::Mutex<Option<anyhow::Error>>> =
            Arc::new(std::sync::Mutex::new(None));
        let listener_err_writer = listener_err_cell.clone();

        // Whether the three ingest `flush_all` calls (the FIRST steps of the
        // drain) completed. The outer `--shutdown-timeout` can fire DURING that
        // flush against an unreachable store -- `IngestRouter::flush_all` awaits
        // a per-shard flush bounded only by `max_flush_lifetime` (an hour by
        // default), far above the drain budget -- and in that case nothing is
        // durable. Set true only after all three flushes return, and read when
        // building the overrun error so the operator-facing line states which
        // side of the flush the timeout cut on, rather than asserting a
        // durability fact the drain never reached.
        let flush_completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flush_completed_writer = flush_completed.clone();

        // Taken before the drain moves the routers: an overrun drops them with
        // the drain future.
        let acked_rows = AckedRowHandles::new(
            ingest_router.as_ref(),
            log_ingest_router.as_ref(),
            span_ingest_router.as_ref(),
        );

        // Every deadline below counts from here, so a slow early step shortens
        // the later ones instead of moving them past `--shutdown-timeout`.
        let drain_started = tokio::time::Instant::now();
        let drain_deadline = drain_started + shutdown_timeout;
        let task_join_deadline = drain_started + task_join_budget(shutdown_timeout);

        // The drained stamp runs beside the drain and not in it: the steps after
        // the joins do not wait for its PUT, and a stamp cut off is a warning
        // and not an overrun of the drain.
        let worker_record = maintenance_tasks.worker_record();
        let (unit_tasks_joined, unit_tasks_done) = oneshot::channel::<()>();
        let drained_stamp = async move {
            let Some(record) = worker_record else { return };
            // An error is a drain that was cut off before it reached the joins.
            if unit_tasks_done.await.is_ok() {
                let bound = tokio::time::Instant::now() + heartbeat_stop_budget(shutdown_timeout);
                write_drained_stamp(&record, bound.min(drain_deadline)).await;
            }
        };

        // Beside the drain for the same reason. It comes after the listener join
        // and the ingest drain, so its PUT competes with neither.
        let (ingest_drained, ingest_done) = oneshot::channel::<()>();
        let gateway_stamp = async move {
            let Some(heartbeat) = gateway_heartbeat else {
                return;
            };
            // An error is a drain that was cut off first. Dropping the
            // heartbeat stops its task.
            if ingest_done.await.is_ok() {
                let bound = tokio::time::Instant::now() + heartbeat_stop_budget(shutdown_timeout);
                heartbeat.drain(bound.min(drain_deadline)).await;
            }
        };

        // The metadata sink's final flush runs beside the background-task joins
        // and the audit drain and not between them, so a slow one takes no time
        // from the audit drain. Only `--shutdown-timeout` bounds it: under the
        // deadline of the joins, a drain that is late there would lose metadata
        // that a healthy store takes.
        //
        // It writes whatever the in-progress window observed, so it starts after
        // the ingest surfaces that feed it have been signalled and the shard
        // actors drained. On the normal path those surfaces are also joined by
        // then and nothing can feed it after that point. When the listener join
        // was abandoned, a listener may still be accepting, so the ordering is a
        // preference rather than a guarantee: metadata observed after this flush
        // is not persisted by this process, and the next process to see the
        // series writes it on its own window.
        let (sink_fed, sink_ready) = oneshot::channel::<()>();
        let metadata_flush = async move {
            if sink_ready.await.is_ok() {
                metadata_sink_task.shutdown().await;
            }
        };

        // The drain, bounded as a whole by `--shutdown-timeout`, with the
        // listener join carved out its OWN inner sub-budget so a connection held
        // open to its wall deadline cannot starve the remaining steps.
        let drain = async move {
            // Attempt the flush BEFORE joining the listeners. `flush_all` takes
            // `&self`, so it runs regardless of how long the listeners take to
            // close; it does not on its own establish that every record reached
            // the store (see the note after the calls). The shard actors are
            // joined later, once the listeners and the idle-tenant sweep have
            // released their router clones.
            // The three flushes run together: one that retries a store fault on
            // its own signal's prefix does not keep the others from being sent.
            tokio::join!(
                flush_router(ingest_router.as_deref()),
                flush_router(log_ingest_router.as_deref()),
                flush_router(span_ingest_router.as_deref()),
            );
            // The ingest flush has now completed for every buffered record: each
            // is durable, or was abandoned after exhausting its retry budget, and
            // `flush_all` returns either way. The flag therefore records that the
            // flush RETURNED, not that every record reached the store. A later
            // overrun of the outer budget can still cut off a background-task
            // join, but not the flush; an overrun that fires before this point
            // leaves this false and the error says the records may not be durable.
            // In query/maintain mode all three routers are absent, so this marks
            // the completion of a no-op flush: vacuously true, and correct, since
            // there was nothing left unflushed.
            flush_completed_writer.store(true, std::sync::atomic::Ordering::SeqCst);

            // Join the listeners under their own budget. The flush above has
            // already been attempted for every buffered record, so a join that
            // overruns is abandoned (logged) and the rest of the drain still
            // runs within the overall budget. A listener error is parked and
            // surfaced by the caller only after the whole drain has run, never
            // in place of it.
            match tokio::time::timeout(
                listener_join_budget(shutdown_timeout),
                join_listeners(listener_tasks),
            )
            .await
            {
                Ok(Err(err)) => {
                    if let Ok(mut slot) = listener_err_writer.lock() {
                        *slot = Some(err);
                    }
                }
                Ok(Ok(())) => {}
                Err(_) => tracing::warn!(
                    "listener join exceeded its shutdown sub-budget; abandoning the join and \
                     proceeding to drain (the ingest flush already completed)"
                ),
            }

            // Stop the idle-tenant sweep, which holds a strong clone of each
            // ingest router; releasing those clones is what lets the best-effort
            // `try_unwrap` join in `drain_router` succeed.
            idle_tenant_state_task.shutdown().await;

            // Stop the ADR-3718 backlog detector before the router join
            // below. It captures metrics handles rather than router clones
            // (so it does not itself hold `drain_router`'s `Arc::try_unwrap`
            // open), but it is a task that otherwise runs forever: left
            // unstopped here it leaks past this shutdown with no owner left
            // to join it.
            if let Some(task) = ingest_hold_detector_task {
                task.stop().await;
            }
            if let Some(task) = ingest_buffer_watch_task {
                task.stop().await;
            }

            // Flush again (idempotent; catches anything buffered while the
            // listeners closed) and best-effort join each router's shard actors,
            // the three signals together as above.
            let (metrics_joined, log_joined, span_joined) = tokio::join!(
                drain_router(ingest_router, "metrics"),
                drain_router(log_ingest_router, "log"),
                drain_router(span_ingest_router, "span"),
            );
            shard_actors_joined.store(
                metrics_joined && log_joined && span_joined,
                Ordering::SeqCst,
            );
            // Refused only when no stamp is due.
            let _ = ingest_drained.send(());
            let _ = sink_fed.send(());

            // All signalled in the first poll of this join, so a task whose
            // cycle takes long to end delays no other one's signal. None depends
            // on another having stopped first: they run side by side until now.
            let (unit_tasks, alert, jwks, probe, admission, query_admission, lifecycle) = tokio::join!(
                async {
                    let abandoned = tokio::join!(
                        join_until(task_join_deadline, "scheduled fold", fold_tasks.shutdown()),
                        join_until(
                            task_join_deadline,
                            "maintenance",
                            maintenance_tasks.shutdown()
                        ),
                        join_until(task_join_deadline, "scrub", scrub_task.shutdown()),
                    );
                    // The drained stamp may be written once the tasks that pick
                    // units are stopped. Refused only when no stamp is due.
                    let _ = unit_tasks_joined.send(());
                    abandoned
                },
                join_until(
                    task_join_deadline,
                    "alert evaluation",
                    alert_tasks.shutdown()
                ),
                join_until(
                    task_join_deadline,
                    "JWKS refresh",
                    jwks_refresh_task.shutdown()
                ),
                join_until(
                    task_join_deadline,
                    "store probe",
                    store_probe_task.shutdown()
                ),
                join_until(
                    task_join_deadline,
                    "admission reconcile",
                    admission_reconcile_task.shutdown()
                ),
                join_until(
                    task_join_deadline,
                    "query admission reconcile",
                    query_admission_reconcile_task.shutdown()
                ),
                join_until(
                    task_join_deadline,
                    "lifecycle refresh",
                    lifecycle_refresh_task.shutdown()
                ),
            );
            let (fold, maintenance, scrub) = unit_tasks;
            let abandoned: Vec<&str> = [
                fold,
                maintenance,
                scrub,
                alert,
                jwks,
                probe,
                admission,
                query_admission,
                lifecycle,
            ]
            .into_iter()
            .flatten()
            .collect();
            warn_abandoned_joins(&abandoned);

            // The query-audit pipeline is drained inside this block, so
            // `--shutdown-timeout` bounds it too and an audit drain that hangs
            // cannot outlive the grace period. Every query surface that could
            // submit to it has been signalled to stop, and on the normal path
            // the HTTP/gRPC/mTLS listener tasks above have been joined, so
            // nothing can submit after this drain. On the abandoned-join path
            // (the join overran its sub-budget and was logged) a listener may
            // still be serving, so a submission CAN arrive during or after this
            // drain. That is safe without reordering anything:
            // `AuditPipeline::submit` has a stopped fast path that returns an
            // error rather than panicking, and in the required audit mode the
            // late query fails closed on that error instead of answering
            // unaudited. So does a rule of an alert tick whose join was given
            // up: refused on that error, it writes no transition.
            //
            // Doubly bounded: the drain awaits a flush that ends in object-store
            // calls, and an unreachable store would otherwise hold the process
            // open with every listener already stopped. On its own inner bound,
            // the records still in the batch are lost and the warning says so;
            // the pipeline's `Drop` has already signalled the flush task, so a
            // store that recovers within the process's remaining lifetime can
            // still complete the write.
            if let Some(pipeline) = audit_pipeline {
                match tokio::time::timeout(audit_drain_timeout, pipeline.shutdown()).await {
                    // Logged here too: an overrun of the metadata flush beside
                    // this drain discards the returned error.
                    Ok(result) => result.inspect_err(|error| {
                        tracing::error!(
                            %error,
                            "query-audit drain failed; records still buffered may not be durable"
                        );
                    })?,
                    Err(_) => tracing::warn!(
                        timeout_ms = audit_drain_timeout.as_millis(),
                        "query-audit drain did not finish within its bound; shutting down without \
                         it, so records still buffered may not be durable"
                    ),
                }
            }

            Ok(())
        };
        // `join!` and not `try_join!`: an error of the audit drain does not
        // cancel a metadata flush in progress, and is returned once that ends.
        let drain = async move { tokio::join!(drain, metadata_flush).0 };

        let (outcome, (), ()): (
            Result<anyhow::Result<()>, tokio::time::error::Elapsed>,
            (),
            (),
        ) = tokio::join!(
            tokio::time::timeout_at(drain_deadline, drain),
            drained_stamp,
            gateway_stamp
        );
        let timed_out = outcome.is_err();
        if timed_out {
            record_drain_overrun();
            acked_rows.record_shutdown_overrun();
        }
        let drain_err = outcome.ok().and_then(anyhow::Result::err);
        let captured = listener_err_cell
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        let flushed = flush_completed.load(std::sync::atomic::Ordering::SeqCst);
        shutdown_outcome(timed_out, flushed, drain_err, captured, shutdown_timeout)
    }
}

/// Map the drain outcome to `shutdown`'s return value. A drain that overran
/// `--shutdown-timeout` is an ERROR, not a swallowed success, and the process
/// must exit non-zero and log at error level rather than report a clean
/// shutdown. The overrun wording is conditional on `flush_completed`: the
/// ingest flush is the FIRST step of the drain, so an overrun can land after it
/// (the flush returned, some background join unfinished) or during it (an
/// unreachable store whose per-shard flush deadline dwarfs the drain budget,
/// the flush never returned). On the second path nothing is durable, so the
/// message must not claim any flush happened, or an operator greps the line,
/// reads that it did, and does not investigate the loss.
///
/// On the FIRST path the honest sentence is "the ingest flush completed", not
/// "buffered records were flushed": `flush_completed` records only that the
/// three `flush_all` calls RETURNED. `flush_all` returns identically on success
/// and on abandonment -- a shard whose data PUT or commit publish exhausts its
/// retry budget latches the abandoned counter, acks the write as abandoned, and
/// returns Ok -- so a returned flush does NOT establish that every record
/// reached the store. Claiming the records were flushed would assert durability
/// the flag never proves; "the flush completed" is exactly what it knows.
///
/// Three failures can be live at once, so they are ranked rather than raced. An
/// overrun outranks both others: the drain was cut off, so nothing after that
/// point ran at all. `shutdown` has no `drain_err` to pass then, and logs the
/// error of an audit drain that failed before the overrun where it occurs. Below
/// it, a `drain_err` (today only the query-audit pipeline's own drain) outranks
/// a captured listener error, because a listener error is deliberately parked
/// and surfaced only after the drain has run, never in place of it.
///
/// The lower-ranked error is not dropped, and the ranking has to survive into
/// the rendering an operator actually reads. anyhow's `Display` for a context
/// error prints ONLY the context and demotes what it wraps to `source()`, and
/// `main.rs` logs this with `%err`, which is `Display`. So the higher-ranked
/// error becomes the CONTEXT and the lower-ranked one the wrapped error: the
/// single structured line leads with the overrun (or the drain error) and still
/// says a listener errored, and the listener error's own text stays reachable as
/// the `source()` that `{:#}` and the `Debug` dump both render. Wrapping the
/// other way round put the LISTENER message in that line and demoted the
/// overrun to a cause, so the one line an operator greps omitted the fact that
/// the drain was cut off.
fn shutdown_outcome(
    timed_out: bool,
    flush_completed: bool,
    drain_err: Option<anyhow::Error>,
    captured_listener_err: Option<anyhow::Error>,
    shutdown_timeout: Duration,
) -> anyhow::Result<()> {
    let primary = if timed_out {
        // The ingest flush is the FIRST step of the drain, so an overrun can
        // land on either side of it. Only say the flush completed when
        // `flush_completed` says the three `flush_all` calls actually returned;
        // even then that is all it establishes (a flush abandons on retry-budget
        // exhaustion and returns just as it does on success), so the message
        // states the flush completed, not that the records were flushed. An
        // overrun that fired during the flush (an unreachable store, whose
        // per-shard flush deadline dwarfs the drain budget) has nothing durable,
        // and the operator must be told to investigate loss, not reassured.
        let msg = if flush_completed {
            format!(
                "graceful shutdown drain exceeded --shutdown-timeout ({shutdown_timeout:?}); \
                 the ingest flush completed but shutdown did not complete cleanly"
            )
        } else {
            format!(
                "graceful shutdown drain exceeded --shutdown-timeout ({shutdown_timeout:?}) \
                 before the ingest flush completed; buffered records may not be durable"
            )
        };
        Some(anyhow::anyhow!(msg))
    } else {
        drain_err
    };
    match (primary, captured_listener_err) {
        (Some(primary), Some(listener_err)) => {
            // `{primary:#}` so the headline carries the primary's own chain
            // too, not just its outermost message.
            Err(listener_err.context(format!(
                "{primary:#}; a listener also errored during shutdown"
            )))
        }
        (Some(primary), None) => Err(primary),
        (None, Some(listener_err)) => Err(listener_err),
        (None, None) => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
fn gateway_state(
    ingest_router: &Arc<IngestRouter>,
    log_ingest_router: &Arc<LogIngestRouter>,
    span_ingest_router: &Arc<SpanIngestRouter>,
    tenant_resolver: Arc<dyn TenantResolver>,
    admission: &Arc<AdmissionController>,
    store: &Arc<dyn ObjectStoreBackend>,
    recovery: &Option<Arc<tenancy::RecoveryManifestWriter>>,
    provisioning: &Option<Arc<provisioning::ProvisioningRecordWriter>>,
    ingest_concurrency: &Arc<ingest_concurrency::IngestConcurrencyController>,
    ingest_byte_metrics: &Arc<ingest_byte_metrics::IngestByteMetrics>,
    normalize_reject_metrics: &Arc<normalize_reject_metrics::NormalizeRejectMetrics>,
    ingest_buffer_budget: &Arc<ravel_ingest::IngestByteBudget>,
    metadata_sink: &Option<Arc<ravel_ingest::MetadataSink>>,
    write_gate: &Arc<ravel_cpu_gate::WriteGate>,
    max_ingest_lag_ns: i64,
    default_ingest_mode: config::DefaultIngestMode,
    strict_flush_policy: config::StrictFlushPolicy,
    ipcrypt: &Arc<ipcrypt::IpcryptPolicy>,
) -> Arc<otlp_http::GatewayState> {
    Arc::new(otlp_http::GatewayState {
        tenant_resolver,
        ingest: ingest::IngestState {
            router: ingest_router.clone(),
            limits: IngestLimits {
                max_ingest_lag_ns,
                ..IngestLimits::default()
            },
            ack_deadline: DEFAULT_ACK_DEADLINE,
            admission: admission.clone(),
            recovery: recovery.clone(),
            provisioning: provisioning.clone(),
            metadata_sink: metadata_sink.clone(),
            normalize_metrics: normalize_reject_metrics.clone(),
            budget: ingest_buffer_budget.clone(),
            ipcrypt: ipcrypt.clone(),
        },
        logs_ingest: logs_ingest::LogIngestState {
            router: log_ingest_router.clone(),
            limits: LogIngestLimits {
                max_ingest_lag_ns,
                ..LogIngestLimits::default()
            },
            ack_deadline: DEFAULT_ACK_DEADLINE,
            admission: admission.clone(),
            store: store.clone(),
            recovery: recovery.clone(),
            provisioning: provisioning.clone(),
            normalize_metrics: normalize_reject_metrics.clone(),
            budget: ingest_buffer_budget.clone(),
            ipcrypt: ipcrypt.clone(),
        },
        traces_ingest: traces_ingest::SpanIngestState {
            router: span_ingest_router.clone(),
            limits: SpanIngestLimits {
                max_ingest_lag_ns,
                ..SpanIngestLimits::default()
            },
            ack_deadline: DEFAULT_ACK_DEADLINE,
            admission: admission.clone(),
            store: store.clone(),
            recovery: recovery.clone(),
            provisioning: provisioning.clone(),
            normalize_metrics: normalize_reject_metrics.clone(),
            budget: ingest_buffer_budget.clone(),
            ipcrypt: ipcrypt.clone(),
        },
        admission: admission.clone(),
        budget: ingest_buffer_budget.clone(),
        ingest_concurrency: ingest_concurrency.clone(),
        ingest_byte_metrics: ingest_byte_metrics.clone(),
        write_gate: Some(write_gate.clone()),
        strict_flush_policy,
        default_ingest_mode,
    })
}

/// The message cap of the OTLP and OTAP gRPC ingest services. 16 MiB matches
/// the HTTP `DefaultBodyLimit` (layer 1, ADR-0051 section 2): the cap is on the
/// wire message, before protobuf decode.
const MAX_DECODED_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

#[allow(clippy::too_many_arguments)]
fn remote_write_state(
    ingest_router: &Arc<IngestRouter>,
    tenant_resolver: Arc<dyn TenantResolver>,
    admission: &Arc<AdmissionController>,
    recovery: &Option<Arc<tenancy::RecoveryManifestWriter>>,
    provisioning: &Option<Arc<provisioning::ProvisioningRecordWriter>>,
    ingest_concurrency: &Arc<ingest_concurrency::IngestConcurrencyController>,
    metadata_sink: &Option<Arc<ravel_ingest::MetadataSink>>,
    ingest_buffer_budget: &Arc<ravel_ingest::IngestByteBudget>,
    write_gate: &Arc<ravel_cpu_gate::WriteGate>,
    max_ingest_lag_ns: i64,
    strict_flush_policy: config::StrictFlushPolicy,
    normalize_reject_metrics: &Arc<normalize_reject_metrics::NormalizeRejectMetrics>,
    ipcrypt: &Arc<ipcrypt::IpcryptPolicy>,
) -> Arc<remote_write::RemoteWriteState> {
    Arc::new(remote_write::RemoteWriteState {
        tenant_resolver,
        router: ingest_router.clone(),
        limits: IngestLimits {
            max_ingest_lag_ns,
            ..IngestLimits::default()
        },
        ack_deadline: DEFAULT_ACK_DEADLINE,
        metrics: remote_write::RemoteWriteMetrics::default(),
        admission: admission.clone(),
        recovery: recovery.clone(),
        provisioning: provisioning.clone(),
        ingest_concurrency: ingest_concurrency.clone(),
        clock: Arc::new(SystemClock),
        metadata_sink: metadata_sink.clone(),
        budget: ingest_buffer_budget.clone(),
        write_gate: Some(write_gate.clone()),
        strict_flush_policy,
        ipcrypt: ipcrypt.clone(),
        normalize_metrics: normalize_reject_metrics.clone(),
    })
}

/// The MCP route's settings, for one listener (ADR-1374 decision 3).
///
/// `engine_config` is the engine's own resolved ceilings, which is what every
/// tool call's budgets clamp down to; the MCP-layer ceilings stay at their D6
/// defaults, because the flags configure the request body cap and the origin
/// allowlist, not the response-byte ceiling. `protection_horizon_ns` is the
/// deployment's GC horizon as a duration; the adapter subtracts it from each
/// call's own instant to get the oldest instant a cursor may still name.
#[cfg(feature = "mcp")]
fn mcp_settings(
    config: &ServerConfig,
    engine_config: &ravel_query::EngineConfig,
) -> anyhow::Result<mcp::McpSettings> {
    let mcp_config = &config.query_budgets.mcp;
    let max_body_bytes = usize::try_from(mcp_config.max_body_bytes).map_err(|_| {
        anyhow::anyhow!(
            "--mcp-max-body-bytes {} exceeds this platform's addressable size",
            mcp_config.max_body_bytes
        )
    })?;
    Ok(mcp::McpSettings {
        allowed_origins: mcp_config.allowed_origins.clone(),
        max_body_bytes,
        engine_config: *engine_config,
        budget_config: ravel_mcp::budget::McpBudgetConfig::default(),
        protection_horizon_ns: config.gc.protection_horizon_ns,
        clock: Arc::new(SystemClock),
        agents: None,
    })
}

/// The flush permits and the queued-flush cap of a logs shard: the logs pair
/// when the config carries one, else the pair of the other two routers.
fn log_permits_and_queue_cap(config: &ServerConfig) -> (u32, u32) {
    match config.ingest_hold.logs_flush_concurrency {
        Some(logs) => (logs.max_inflight_flushes, logs.max_queued_flushes),
        None => (config.max_inflight_flushes, config.max_queued_flushes),
    }
}

/// The `IngestConfig` [`start`] builds the metrics router with, before it
/// sets the fold seal margin.
fn metrics_ingest_config(config: &ServerConfig) -> IngestConfig {
    IngestConfig {
        shard_count: config.shard_count,
        max_inflight_flushes: config.max_inflight_flushes,
        max_inflight_flushes_per_tenant: config.max_inflight_flushes_per_tenant,
        flush_object_backstop_multiple: config.flush_object_backstop_multiple,
        max_queued_flushes: config.max_queued_flushes as usize,
        adaptive_flush_delay: config.adaptive_flush_delay,
        max_flush_delay: config.max_flush_delay,
        max_flush_delay_idle: config.max_flush_delay_idle,
        min_flush_bytes: config.min_flush_bytes,
        idle_flush_byte_floor: config.idle_flush_byte_floor,
        put_retry_max_attempts: config.ingest_hold.flush_put_retry_max_attempts,
        budget_refund: config.ingest_hold.refund_rule(),
        // ADR-0076 decision 4: follows the actually-configured
        // max_flush_delay, not just its default, so the adaptive
        // corridor never contradicts the operator's chosen budget.
        // Must exceed max_flush_delay by the same reserve
        // IngestConfig::default() uses -- setting it equal (as
        // this call site once did) collapses the adaptive
        // corridor to the floor unconditionally.
        strict_visibility_budget_ns: crate::config::duration_nanos_saturating(
            config.max_flush_delay,
        )
        .saturating_add(ravel_ingest::STRICT_VISIBILITY_RESERVE_NS),
        ..IngestConfig::default()
    }
}

/// The `IngestConfig` [`start`] builds the log router with, before it sets
/// the fold seal margin. The logs pipeline is the one whose commit records carry a declared-column stamp,
/// so it alone takes [`ServerConfig::emit_declared_stat_aggregates`].
fn log_ingest_config(config: &ServerConfig) -> IngestConfig {
    let (max_inflight_flushes, max_queued_flushes) = log_permits_and_queue_cap(config);
    IngestConfig {
        shard_count: config.shard_count,
        max_inflight_flushes,
        max_inflight_flushes_per_tenant: config.max_inflight_flushes_per_tenant,
        flush_object_backstop_multiple: config.flush_object_backstop_multiple,
        max_queued_flushes: max_queued_flushes as usize,
        max_flush_delay: config.max_flush_delay,
        max_flush_delay_idle: config.max_flush_delay_idle,
        min_flush_bytes: config.min_flush_bytes,
        idle_flush_byte_floor: config.idle_flush_byte_floor,
        put_retry_max_attempts: config.ingest_hold.flush_put_retry_max_attempts,
        budget_refund: config.ingest_hold.refund_rule(),
        emit_declared_stat_aggregates: config.emit_declared_stat_aggregates,
        ..IngestConfig::default()
    }
}

/// The `IngestConfig` [`start`] builds the span router with, before it sets
/// the fold seal margin.
fn span_ingest_config(config: &ServerConfig) -> IngestConfig {
    IngestConfig {
        shard_count: config.shard_count,
        max_inflight_flushes: config.max_inflight_flushes,
        max_inflight_flushes_per_tenant: config.max_inflight_flushes_per_tenant,
        flush_object_backstop_multiple: config.flush_object_backstop_multiple,
        max_queued_flushes: config.max_queued_flushes as usize,
        max_flush_delay: config.max_flush_delay,
        max_flush_delay_idle: config.max_flush_delay_idle,
        min_flush_bytes: config.min_flush_bytes,
        idle_flush_byte_floor: config.idle_flush_byte_floor,
        put_retry_max_attempts: config.ingest_hold.flush_put_retry_max_attempts,
        budget_refund: config.ingest_hold.refund_rule(),
        ..IngestConfig::default()
    }
}

/// Checks one pipeline's [`IngestConfig`] cross-field constraints before a
/// router is built from it (ADR-1737 decision 1), and turns a violation into a
/// startup refusal that names the flags an operator set rather than the struct
/// fields they map to.
///
/// Called once per pipeline rather than once on a shared value: the three
/// configs are built separately here, so a constraint checked on only one of
/// them would pass a config the other two never saw.
fn validated_ingest_config(config: IngestConfig, signal: Signal) -> anyhow::Result<IngestConfig> {
    config.validate().map_err(|e| {
        anyhow::anyhow!(
            "invalid ingest configuration for the {} pipeline: {}",
            crate::metrics::signal_name(signal),
            ingest_config_refusal(&e)
        )
    })?;
    Ok(config)
}

/// Refuses a zero fold, maintain, alert-evaluation, JWKS-refresh, store-probe,
/// admission-reconcile, or scrub interval, and a zero fold-lag interval, before
/// [`start_with_heartbeat`] spawns anything or makes a store request, each with
/// its own typed error, so a refused start leaves no loop task running. The
/// store-probe, admission-reconcile and scrub intervals and the fold-lag
/// interval are refused in every mode, as the command line refuses their flags
/// in every mode: `Cli::validate` refuses `--fold-lag-interval-secs 0`, and
/// `main` refuses the other three through `parse_store_probe_interval`,
/// `parse_admission_reconcile_interval` and `parse_scrub_period`, which it
/// calls whatever the mode. The fold, maintain, and
/// alert-evaluation intervals are refused whether or not their loop is enabled,
/// matching `Cli::validate`, which refuses the flags in every mode and enabled
/// state: a disabled fold's interval still feeds the on-demand fold rate gate
/// and the fold-lag threshold, so a zero there is a misconfiguration even with
/// the periodic loop off, and the parity keeps the library and CLI refusing the
/// same configs. The JWKS interval is refused whenever OIDC refresh is
/// configured. Mode is not consulted.
///
/// The spawn-site `check_spawnable` guards return `Ok` for a disabled loop, so
/// they never refuse one; the interval checks here do not consult the enabled
/// flag, so a disabled loop's zero interval is caught here.
fn validate_loop_intervals(config: &ServerConfig) -> anyhow::Result<()> {
    if config.fold.fold_interval.is_zero() {
        return Err(fold::SpawnError::ZeroFoldInterval.into());
    }
    if config.maintain.interval.is_zero() {
        return Err(maintain::SpawnError::ZeroMaintainInterval.into());
    }
    if config.alerting.interval.is_zero() {
        return Err(alerting::SpawnError::ZeroEvalInterval.into());
    }
    if let Some(params) = &config.oidc_refresh {
        params.check_spawnable()?;
    }
    store_probe::check_spawnable(config.store_probe_interval)?;
    admission_reconcile::check_spawnable(config.admission_reconcile_interval)?;
    scrub::check_spawnable(config.scrub_period)?;
    query::check_fold_lag_interval(&config.query_budgets)?;
    Ok(())
}

/// Refuses a `--idle-flush-byte-floor` at or above `--min-flush-bytes` in
/// every [`Mode`], so a process that builds no ingest router (`--mode query`,
/// `--mode maintain`) cannot start on a flag combination its help says is
/// refused. [`validated_ingest_config`] still runs per pipeline for the modes
/// that build one. Only the floor rule is checked here: every field other
/// than the two flags is taken from `IngestConfig::default()`, so a
/// `validate` rule on another field would be judged against defaults, not the
/// operator's values.
fn validate_idle_flush_byte_floor(config: &ServerConfig) -> anyhow::Result<()> {
    IngestConfig {
        min_flush_bytes: config.min_flush_bytes,
        idle_flush_byte_floor: config.idle_flush_byte_floor,
        ..IngestConfig::default()
    }
    .validate()
    .map_err(|e| {
        anyhow::anyhow!(
            "invalid ingest configuration: {}",
            ingest_config_refusal(&e)
        )
    })
}

/// Why a flush cadence was refused at startup: its idle delay is below its
/// fast delay, it spends the flush slack `ravel_catalog::FLUSH_BOUND_SLACK_HOURS`
/// encodes, its strict visibility budget reaches
/// [`config::MAX_STRICT_VISIBILITY_BUDGET_NS`], or its `min_flush_bytes`
/// reaches `target_bytes`. Returned by [`start`] for every caller and every
/// [`Mode`], and by `Cli::validate` through the same functions in the same
/// order, so the library and the command line refuse the same cadences with
/// the same text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushCadenceError {
    /// `max_flush_delay_idle` is below `max_flush_delay`, so the idle tier
    /// would flush faster than the strict tier (ADR-0076 decision 4).
    IdleFlushDelayBelowFast {
        max_flush_delay: Duration,
        max_flush_delay_idle: Duration,
    },
    /// `max_flush_delay_idle` plus the ingest pipeline's `max_flush_lifetime`
    /// exceeds `FLUSH_BOUND_SLACK_HOURS` (ADR-0076 decision 4).
    FlushBoundExceedsSlack {
        max_flush_delay_idle: Duration,
        max_flush_lifetime: Duration,
    },
    /// The cadence leaves the flush deferral cap at 0 (ADR-1642 deferral cap
    /// amendment), so a shard whose flush queue filled would refuse every
    /// write from the first deferred trigger.
    ZeroFlushDeferralCap {
        max_flush_delay: Duration,
        max_flush_delay_idle: Duration,
        adaptive_flush_delay: bool,
        max_flush_lifetime: Duration,
        flush_trigger_age_bound_ns: i64,
        flush_tick: Duration,
    },
    /// The strict visibility budget `start` derives from `max_flush_delay`
    /// meets or exceeds [`config::MAX_STRICT_VISIBILITY_BUDGET_NS`].
    StrictVisibilityBudgetTooHigh {
        max_flush_delay: Duration,
        strict_visibility_budget_ns: i64,
    },
    /// `min_flush_bytes` meets or exceeds the ingest pipeline's `target_bytes`,
    /// so the idle tier's byte-priority trigger can never fire.
    MinFlushBytesNotBelowTargetBytes {
        min_flush_bytes: usize,
        target_bytes: usize,
    },
}

impl std::fmt::Display for FlushCadenceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IdleFlushDelayBelowFast {
                max_flush_delay,
                max_flush_delay_idle,
            } => write!(
                f,
                "--max-flush-delay-idle {:?} is less than --max-flush-delay {:?}: the idle/no- \
                 waiter tier would flush faster than the strict/waiter-present tier, inverting \
                 ADR-0076 decision 4's design where strict acks are the fast path. Raise \
                 --max-flush-delay-idle to at least --max-flush-delay.",
                max_flush_delay_idle, max_flush_delay,
            ),
            Self::StrictVisibilityBudgetTooHigh {
                max_flush_delay,
                strict_visibility_budget_ns,
            } => write!(
                f,
                "--max-flush-delay {:?} derives a strict_visibility_budget_ns of {:?}ns, which \
                 meets or exceeds MAX_STRICT_VISIBILITY_BUDGET_NS ({}s): in strict mode a client \
                 waits for that budget plus two PUT round trips before its ack returns, and a \
                 value this high risks the OTLP client's own export timeout firing first, \
                 producing retries and duplicate logs/spans instead of the fewer requests this \
                 ADR is for. Lower --max-flush-delay.",
                max_flush_delay,
                strict_visibility_budget_ns,
                config::MAX_STRICT_VISIBILITY_BUDGET_NS as f64 / 1e9,
            ),
            Self::MinFlushBytesNotBelowTargetBytes {
                min_flush_bytes,
                target_bytes,
            } => write!(
                f,
                "--min-flush-bytes {} meets or exceeds the ingest pipeline's target_bytes ({}): \
                 a buffer would always hit target_bytes' own size trigger before it could ever \
                 be treated as idle, making the min_flush_bytes byte-priority trigger \
                 unreachable. Lower --min-flush-bytes below target_bytes.",
                min_flush_bytes, target_bytes,
            ),
            Self::FlushBoundExceedsSlack {
                max_flush_delay_idle,
                max_flush_lifetime,
            } => write!(
                f,
                "--max-flush-delay-idle {:?} plus the ingest pipeline's max_flush_lifetime ({:?}) \
                 exceeds FLUSH_BOUND_SLACK_HOURS ({} h): the flush slack \
                 ravel_catalog::FLUSH_BOUND_SLACK_HOURS encodes, the flush-timing part of the \
                 read-side scan slack, would no longer cover a \
                 straggler flush pinned under a retiring shard-count generation, an \
                 invisibility hazard. Lower --max-flush-delay-idle, or revisit \
                 FLUSH_BOUND_SLACK_HOURS in ravel-catalog in lockstep (ADR-0076 decision 4).",
                max_flush_delay_idle,
                max_flush_lifetime,
                ravel_catalog::FLUSH_BOUND_SLACK_HOURS,
            ),
            Self::ZeroFlushDeferralCap {
                max_flush_delay,
                max_flush_delay_idle,
                adaptive_flush_delay,
                max_flush_lifetime,
                flush_trigger_age_bound_ns,
                flush_tick,
            } => write!(
                f,
                "--max-flush-delay-idle {:?} with --max-flush-delay {:?}{} leaves the flush \
                 deferral cap at 0: FLUSH_BOUND_SLACK_HOURS ({} h) less max_flush_lifetime \
                 ({:?}) less the flush trigger age bound ({} ns: the largest of \
                 --max-flush-delay, --max-flush-delay-idle and, with --adaptive-flush-delay, \
                 the adaptive ceiling, plus one flush tick of {:?}, which is min(200 ms, \
                 --max-flush-delay / 4) and at least 25 ms) is not positive. A shard whose \
                 flush queue filled would refuse every write from the first deferred trigger \
                 (ADR-1642 deferral cap amendment). Lower --max-flush-delay-idle so that it \
                 plus max_flush_lifetime plus one flush tick stays below \
                 FLUSH_BOUND_SLACK_HOURS.",
                max_flush_delay_idle,
                max_flush_delay,
                if *adaptive_flush_delay {
                    " and --adaptive-flush-delay"
                } else {
                    ""
                },
                ravel_catalog::FLUSH_BOUND_SLACK_HOURS,
                max_flush_lifetime,
                flush_trigger_age_bound_ns,
                flush_tick,
            ),
        }
    }
}

impl std::error::Error for FlushCadenceError {}

/// Refuses an idle flush delay below the fast one (ADR-0076 decision 4): the
/// idle tier (no strict waiter, below `min_flush_bytes`) must never flush
/// faster than the fast tier, since strict acks are the fast path. Equal is
/// admitted; both tiers then share one threshold. Checked first, in `start`
/// and in `Cli::validate`: [`validate_flush_bound_slack`] reads the idle
/// delay as the worst-case age, which holds only once it is the larger one.
pub(crate) fn validate_flush_delay_order(
    max_flush_delay: Duration,
    max_flush_delay_idle: Duration,
) -> Result<(), FlushCadenceError> {
    if max_flush_delay_idle < max_flush_delay {
        return Err(FlushCadenceError::IdleFlushDelayBelowFast {
            max_flush_delay,
            max_flush_delay_idle,
        });
    }
    Ok(())
}

/// Refuses a `max_flush_delay` whose derived strict visibility budget (the
/// delay plus `ravel_ingest::STRICT_VISIBILITY_RESERVE_NS`, the value `start`
/// hands every ingest pipeline) meets or exceeds
/// [`config::MAX_STRICT_VISIBILITY_BUDGET_NS`].
pub(crate) fn validate_strict_visibility_budget(
    max_flush_delay: Duration,
) -> Result<(), FlushCadenceError> {
    let strict_visibility_budget_ns = config::duration_nanos_saturating(max_flush_delay)
        .saturating_add(ravel_ingest::STRICT_VISIBILITY_RESERVE_NS);
    if strict_visibility_budget_ns >= config::MAX_STRICT_VISIBILITY_BUDGET_NS {
        return Err(FlushCadenceError::StrictVisibilityBudgetTooHigh {
            max_flush_delay,
            strict_visibility_budget_ns,
        });
    }
    Ok(())
}

/// Refuses a `min_flush_bytes` at or above the ingest pipeline's default
/// `target_bytes`, which is not an operator flag: past it the size trigger
/// always fires first and the idle tier's byte-priority trigger is
/// unreachable.
pub(crate) fn validate_min_flush_bytes(min_flush_bytes: usize) -> Result<(), FlushCadenceError> {
    let target_bytes = IngestConfig::default().target_bytes;
    if min_flush_bytes >= target_bytes {
        return Err(FlushCadenceError::MinFlushBytesNotBelowTargetBytes {
            min_flush_bytes,
            target_bytes,
        });
    }
    Ok(())
}

/// Refuses an idle flush delay that, plus the ingest pipeline's default
/// `max_flush_lifetime`, exceeds the flush slack
/// `ravel_catalog::FLUSH_BOUND_SLACK_HOURS` (ADR-0076 decision 4). The issue
/// #1740 deferral term is bounded separately, by
/// [`validate_flush_deferral_cap`].
pub(crate) fn validate_flush_bound_slack(
    max_flush_delay_idle: Duration,
) -> Result<(), FlushCadenceError> {
    let max_flush_lifetime = IngestConfig::default().max_flush_lifetime;
    let flush_bound_ns = config::duration_nanos_saturating(max_flush_delay_idle)
        .saturating_add(config::duration_nanos_saturating(max_flush_lifetime));
    if flush_bound_ns > config::FLUSH_BOUND_SLACK_HOURS_NS {
        return Err(FlushCadenceError::FlushBoundExceedsSlack {
            max_flush_delay_idle,
            max_flush_lifetime,
        });
    }
    Ok(())
}

/// Refuses a flush cadence that leaves the flush deferral cap
/// ([`IngestConfig::flush_deferral_cap_ns`], ADR-1642 deferral cap amendment)
/// at 0. The cap is computed from the cadence and the strict visibility budget
/// `start` derives from it, every other term at its `IngestConfig` default.
/// [`validate_flush_bound_slack`] admits such a cadence at equality.
pub(crate) fn validate_flush_deferral_cap(
    max_flush_delay: Duration,
    max_flush_delay_idle: Duration,
    adaptive_flush_delay: bool,
) -> Result<(), FlushCadenceError> {
    let ingest = IngestConfig {
        max_flush_delay,
        max_flush_delay_idle,
        adaptive_flush_delay,
        strict_visibility_budget_ns: config::duration_nanos_saturating(max_flush_delay)
            .saturating_add(ravel_ingest::STRICT_VISIBILITY_RESERVE_NS),
        ..IngestConfig::default()
    };
    if ingest.flush_deferral_cap_ns() == 0 {
        return Err(FlushCadenceError::ZeroFlushDeferralCap {
            max_flush_delay,
            max_flush_delay_idle,
            adaptive_flush_delay,
            max_flush_lifetime: ingest.max_flush_lifetime,
            flush_trigger_age_bound_ns: ingest.flush_trigger_age_bound_ns(),
            flush_tick: ingest.effective_flush_tick(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod flush_tick_bound_tests {
    use super::*;

    /// ADR-3492 decision 6: the refusal reports the tick the actors run at,
    /// which follows `--max-flush-delay`, and states the rule that sets it.
    #[test]
    fn the_deferral_cap_refusal_states_the_flush_tick_bound() {
        for (delay, tick) in [
            (Duration::from_secs(2), Duration::from_millis(200)),
            (Duration::from_millis(400), Duration::from_millis(100)),
            (Duration::from_millis(100), Duration::from_millis(25)),
        ] {
            let Err(err) = validate_flush_deferral_cap(delay, Duration::from_secs(3600), false)
            else {
                panic!("a 3600 s idle delay leaves no deferral cap");
            };
            let FlushCadenceError::ZeroFlushDeferralCap {
                flush_tick,
                flush_trigger_age_bound_ns,
                ..
            } = err
            else {
                panic!("expected ZeroFlushDeferralCap, got {err}");
            };
            assert_eq!(flush_tick, tick, "{delay:?}");
            assert_eq!(
                flush_trigger_age_bound_ns,
                3_600_000_000_000 + tick.as_nanos() as i64,
                "{delay:?}"
            );
            let msg = err.to_string();
            assert!(
                msg.contains(&format!(
                    "plus one flush tick of {tick:?}, which is min(200 ms, \
                     --max-flush-delay / 4) and at least 25 ms)"
                )),
                "{msg}"
            );
        }
    }
}

/// The refusal text for one [`IngestConfigError`], with the advice naming the
/// flags that variant's fields come from.
fn ingest_config_refusal(e: &IngestConfigError) -> String {
    match e {
        IngestConfigError::IdleFlushByteFloorNotBelowMinFlushBytes { .. } => format!(
            "{e}. --idle-flush-byte-floor must be below --min-flush-bytes, or 0 to disable \
             the sub-floor hold"
        ),
        IngestConfigError::ZeroFlushSharePerTenant => format!(
            "{e}. Set --max-inflight-flushes-per-tenant to a positive count, or leave it unset \
             for max(1, N - 1) of the pipeline's N permits"
        ),
        IngestConfigError::FlushShareAboveMaxInflightFlushes { .. } => {
            format!(
                "{e}. --max-inflight-flushes-per-tenant must not exceed the pipeline's permits, \
                 which --max-inflight-flushes sets, and --max-inflight-flushes-logs for logs"
            )
        }
        IngestConfigError::ZeroFlushObjectBackstopMultiple => format!(
            "{e}. Set --flush-object-backstop-multiple to a positive count (4 is the default)"
        ),
    }
}

/// Binds both listeners (as configured by `mode`) and starts serving in the
/// background. Returns immediately; call [`Running::shutdown`] to stop.
///
/// `store` is the foreground, ack-bearing object-store handle (ADR-0070
/// decision 1): the ingest routers, the catalog, and every query surface use
/// it. `store_background` is the maintenance-class handle: the maintain, fold,
/// and scrub loops use it, and so does the on-demand fold route, which runs
/// the scheduled fold's work on an operator's trigger rather than a timer's.
/// The two come from a `ClassedStore`; in the default
/// passthrough construction they are the same `Arc`, so this split changes
/// nothing at runtime and only becomes load-bearing once `--store-scheduling`
/// installs the real scheduler. Every other object-store consumer here (the
/// off-request-path control loops -- store probe, admission reconcilers,
/// lifecycle refresh, the query-worker heartbeat -- and the alert evaluator)
/// stays on the foreground handle: ADR-0070 classes only the ingest/query/
/// catalog foreground and the maintain/fold/sweep/scrub/audit background, and
/// in passthrough the choice is immaterial regardless.
///
/// Builds the ADR-1702 runtime heartbeat on [`SystemClock`] and spawns its
/// task on the current runtime; [`Running`] holds the task until shutdown. A
/// caller that must read the heartbeat before `start` returns (the
/// `--listen-health` listener) builds it itself and calls
/// [`start_with_heartbeat`].
pub async fn start(
    config: ServerConfig,
    store: Arc<dyn ObjectStoreBackend>,
    store_background: Arc<dyn ObjectStoreBackend>,
    store_metrics: Arc<StoreMetrics>,
    cache: Option<ravel_query::ReadCache>,
) -> anyhow::Result<Running> {
    start_with_ipcrypt(
        config,
        store,
        store_background,
        store_metrics,
        cache,
        ipcrypt::IpcryptPolicy::disabled(),
    )
    .await
}

/// [`start`] under an IPCrypt policy (ADR-2993): `ipcrypt` is the parsed
/// `--ipcrypt-config`, already validated against the deployment key by
/// [`ipcrypt::IpcryptPolicy::new`]. [`start`] is this with the empty policy.
pub async fn start_with_ipcrypt(
    config: ServerConfig,
    store: Arc<dyn ObjectStoreBackend>,
    store_background: Arc<dyn ObjectStoreBackend>,
    store_metrics: Arc<StoreMetrics>,
    cache: Option<ravel_query::ReadCache>,
    ipcrypt: Arc<ipcrypt::IpcryptPolicy>,
) -> anyhow::Result<Running> {
    start_beating(
        config,
        store,
        store_background,
        store_metrics,
        cache,
        ipcrypt,
        None,
    )
    .await
}

/// [`start`] with the ADR-5647 admin listener bound on `admin_listener`, as
/// `--admin-listener` binds it; [`Running::admin_addr`] is the bound address.
/// [`start`] binds none. An address that collides with another listener in
/// `config` is refused before anything is bound or spawned.
pub async fn start_with_admin_listener(
    config: ServerConfig,
    store: Arc<dyn ObjectStoreBackend>,
    store_background: Arc<dyn ObjectStoreBackend>,
    store_metrics: Arc<StoreMetrics>,
    cache: Option<ravel_query::ReadCache>,
    admin_listener: SocketAddr,
) -> anyhow::Result<Running> {
    start_beating(
        config,
        store,
        store_background,
        store_metrics,
        cache,
        ipcrypt::IpcryptPolicy::disabled(),
        Some(admin_listener),
    )
    .await
}

/// The startup refusal for a value too long for a registry record's information
/// block (ADR-5812 decision 1). It names the value.
fn refused_info(err: ravel_fleet::worker_info::ProcessInfoTooLong) -> anyhow::Error {
    anyhow::anyhow!("this process cannot describe itself in a registry record: {err}")
}

/// The `--admin-listener` address check of `Cli::validate`, over the listener
/// addresses `config` holds. The `--listen-health` address is not one of them:
/// the caller of a `start` variant binds that listener itself.
fn check_admin_listener(
    config: &ServerConfig,
    admin_listener: Option<SocketAddr>,
) -> anyhow::Result<()> {
    let Some(admin_listener) = admin_listener else {
        return Ok(());
    };
    config::check_admin_listener_address(
        admin_listener,
        &[
            ("--listen-http", Some(config.listen_http)),
            ("--listen-grpc", Some(config.listen_grpc)),
            (
                "--mtls-listener",
                config.mtls_listener.as_ref().map(|mtls| mtls.addr),
            ),
            (
                "--fragment-listener",
                config
                    .distrib
                    .as_ref()
                    .map(|distrib| distrib.fragment_listener.addr),
            ),
        ],
    )
}

/// [`start_with_heartbeat_and_ipcrypt`] with a runtime heartbeat of its own,
/// which stops when the [`Running`] is dropped.
async fn start_beating(
    config: ServerConfig,
    store: Arc<dyn ObjectStoreBackend>,
    store_background: Arc<dyn ObjectStoreBackend>,
    store_metrics: Arc<StoreMetrics>,
    cache: Option<ravel_query::ReadCache>,
    ipcrypt: Arc<ipcrypt::IpcryptPolicy>,
    admin_listener: Option<SocketAddr>,
) -> anyhow::Result<Running> {
    // Ahead of the heartbeat task, so a refusal has spawned nothing.
    check_admin_listener(&config, admin_listener)?;
    let heartbeat = health_listener::Heartbeat::new(Arc::new(SystemClock));
    let task = AbortOnDrop(heartbeat.spawn());
    let mut running = start_with_heartbeat_and_ipcrypt(
        config,
        store,
        store_background,
        store_metrics,
        cache,
        heartbeat,
        ipcrypt,
        logs_direct::DirectDecode::On,
        admin_listener,
        startup_retry::StartupRetry::disabled(),
    )
    .await?;
    running.runtime_heartbeat_task = Some(task);
    Ok(running)
}

/// [`start`] with a runtime heartbeat the caller built and beats. `/metrics`
/// renders its age as `ravel_health_heartbeat_age_seconds`; the caller keeps
/// its task running until after [`Running::shutdown`].
pub async fn start_with_heartbeat(
    config: ServerConfig,
    store: Arc<dyn ObjectStoreBackend>,
    store_background: Arc<dyn ObjectStoreBackend>,
    store_metrics: Arc<StoreMetrics>,
    cache: Option<ravel_query::ReadCache>,
    heartbeat: health_listener::Heartbeat,
) -> anyhow::Result<Running> {
    start_with_heartbeat_and_ipcrypt(
        config,
        store,
        store_background,
        store_metrics,
        cache,
        heartbeat,
        ipcrypt::IpcryptPolicy::disabled(),
        logs_direct::DirectDecode::On,
        None,
        startup_retry::StartupRetry::disabled(),
    )
    .await
}

/// Drops the decoded column-block cache's expired entries every
/// `ravel_cache::DEFAULT_SWEEP_INTERVAL_NS` (ADR-3326 decision 2). The task
/// holds a `Weak`, so it ends once the cache is gone.
#[cfg(feature = "sql")]
fn spawn_decoded_cache_sweeper(cache: &Arc<ravel_logseg::decoded_cache::DecodedColumnCache>) {
    let weak = Arc::downgrade(cache);
    let period = Duration::from_nanos(ravel_cache::DEFAULT_SWEEP_INTERVAL_NS.max(1));
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(period);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            let Some(cache) = weak.upgrade() else {
                break;
            };
            let _ = tokio::task::spawn_blocking(move || cache.sweep_expired()).await;
        }
    });
}

/// [`start_with_heartbeat`] under an IPCrypt policy: the entry point the
/// binary uses, and the one every other `start` variant delegates to.
///
/// In the `all` and `gateway` modes this checks the policy's fingerprint
/// against the bucket's `sys/ipcrypt/policy` marker before anything is
/// built or bound, and refuses to start on a mismatch or a failed read
/// (ADR-2993 decision 9); see [`ipcrypt::check_startup_marker`]. A read that
/// fails with a transient store error is retried under `startup_retry`, the
/// policy the binary's other startup store reads share (issue #4325); the
/// other `start` variants pass [`startup_retry::StartupRetry::disabled`].
///
/// `logs_direct_decode` is `--logs-direct-decode`: whether `POST /v1/logs`
/// walks a request straight into columnar pieces ([`logs_direct`]). The other
/// `start` variants pass [`logs_direct::DirectDecode::On`], the flag's
/// default.
///
/// `admin_listener` is `--admin-listener`: the address that serves
/// [`cluster::CLUSTER_ROUTE`], bound in every mode, or `None` for no such
/// listener.
#[allow(clippy::too_many_arguments)]
pub async fn start_with_heartbeat_and_ipcrypt(
    mut config: ServerConfig,
    store: Arc<dyn ObjectStoreBackend>,
    store_background: Arc<dyn ObjectStoreBackend>,
    store_metrics: Arc<StoreMetrics>,
    cache: Option<ravel_query::ReadCache>,
    heartbeat: health_listener::Heartbeat,
    ipcrypt: Arc<ipcrypt::IpcryptPolicy>,
    logs_direct_decode: logs_direct::DirectDecode,
    admin_listener: Option<SocketAddr>,
    startup_retry: startup_retry::StartupRetry,
) -> anyhow::Result<Running> {
    check_admin_listener(&config, admin_listener)?;
    validate_idle_flush_byte_floor(&config)?;
    // The same checks, in the same order, as `Cli::validate`.
    validate_flush_delay_order(config.max_flush_delay, config.max_flush_delay_idle)?;
    validate_flush_bound_slack(config.max_flush_delay_idle)?;
    validate_strict_visibility_budget(config.max_flush_delay)?;
    validate_flush_deferral_cap(
        config.max_flush_delay,
        config.max_flush_delay_idle,
        config.adaptive_flush_delay,
    )?;
    validate_min_flush_bytes(config.min_flush_bytes)?;
    validate_loop_intervals(&config)?;
    config.query_budgets.agents.check()?;
    // ADR-3331 decision 12: with `--agents`, projection is never silently
    // absent, so a process with nowhere to project refuses here.
    let agents_projection_target = config
        .query_budgets
        .agents
        .projection_target(config.mode.holds_ingest_buffer())?;

    // Install the rustls process-level crypto provider before any TLS endpoint
    // is built (ADR-0071 amendment decision 1: the dedicated fragment listener
    // terminates TLS in-process). This binary links both the `ring` and
    // `aws-lc-rs` providers, which rustls refuses to disambiguate on its own, so
    // it panics on first use unless a default is installed. Pick `ring`
    // explicitly, matching services/ravel-operator/src/main.rs and tonic's
    // `tls-ring` feature. `install_default` only errors if a provider was already
    // installed (harmless and possible when a process builds an S3/TLS client
    // first), so the result is discarded.
    let _ = rustls::crypto::ring::default_provider().install_default();

    let stores = store::TaskStores::new(store, store_background);

    ipcrypt::check_startup_marker(
        stores.control.as_ref(),
        config.mode,
        &ipcrypt,
        &startup_retry,
    )
    .await?;

    // The one `sys/compat` view this process holds (ADR-4233 decision 3), in
    // every mode, read once here before any writer starts and then every
    // `DEFAULT_COMPAT_REFRESH_INTERVAL` by one task. Every writer reads it:
    // first-touch provisioning, the catalog fold (through the catalog), the
    // alert evaluator, the ingest routers (#4244), the maintenance
    // compactor (#4245) and the query audit pipeline below. One clock stamps the view's reads and judges
    // staleness for every policy built over it. `None` on an unkeyed bucket.
    let compat_clock: Arc<dyn ravel_catalog::compat::CompatClock> =
        Arc::new(compat::SystemCompatClock);
    let compat_view = compat::build_compat_view(
        stores.control_background.clone(),
        config.deployment_key.as_deref(),
        compat_clock.clone(),
    )?;
    if let Some(view) = &compat_view {
        compat::refresh_once(view).await;
    }
    // Notified by every ingest admission, grant or attempt the view answers
    // `view_stale`, and by a first touch refused for a stale view, so the
    // refresh loop re-reads `sys/compat` within about a second instead of on
    // its next tick.
    let compat_refresh_wake = Arc::new(tokio::sync::Notify::new());
    let compat_refresh_task = compat_view.clone().map(|view| {
        AbortOnDrop(compat::spawn_refresh_loop(
            view,
            compat::DEFAULT_COMPAT_REFRESH_INTERVAL,
            Arc::clone(&compat_refresh_wake),
        ))
    });

    // The process-wide ingest buffer byte budget (ADR-0069 decision 1). One
    // gauge shared by `Arc` across the metrics, log, and span routers so a
    // single `--max-ingest-buffer-bytes` ceiling bounds the sum of buffered
    // ingest bytes across every signal. Built unconditionally (cheap, and the
    // `/metrics` exporter reads its gauge and shed counter regardless of mode).
    let ingest_buffer_budget =
        ravel_ingest::IngestByteBudget::shared(config.ingest_buffer_budget_limit);
    let ingest_buffer_peaks = Arc::new(ingest_buffer_watch::BufferPeaks::default());

    // The process-wide pending strict-ack ceiling (ADR-2793 decision 4), the
    // same sharing shape: one budget across the three routers, so a single
    // `--max-pending-strict-acks` bounds the sum across signals and the
    // `/metrics` gauge and counter are one process-wide figure.
    let max_pending_strict_acks =
        crate::config::check_max_pending_strict_acks(config.max_pending_strict_acks)?;
    let pending_ack_budget = Arc::new(PendingAckBudget::new(max_pending_strict_acks));

    // The ADR-1702 read and write CPU gates, built in every mode: every mode
    // decodes or encodes something, and `/metrics` renders both regardless.
    // Built before the ingest routers, whose flush encodes run on the write
    // gate.
    let cpu_gates = cpu_gates::CpuGates::new(config.cpu_gate_permits);

    // The one format-floor policy every writer in this process checks with
    // (ADR-1746 decisions 4 and 5). `--write-below-format-floor` is resolved
    // into the compactor config, which every mode builds, so ingest takes the
    // same policy from there.
    let format_floor_policy = config
        .maintain
        .compactor
        .format_floor
        .clone()
        .unwrap_or_default();

    // The seal margin of the catalog `query::build_catalog_for_server` builds
    // below, so each ingest router judges an abandoned commit against the hour
    // seal this process's fold applies.
    let fold_seal = (&query::server_catalog_config_base()).into();

    // The `sys/compat` write policy every ingest router of this process applies
    // (ADR-4233 decisions 2 to 4, #4244): one policy over the process's view,
    // shared by `Arc` across the metrics, log and span routers so one
    // activation governs all three. `None` on an unkeyed bucket, where the
    // view is `None`: every writer keeps its build's current version, as
    // before the policy existed. Installed below with `with_compat_policy`,
    // which refuses to start a router whose `max_flush_lifetime` exceeds the
    // record's `max_publish_lifetime_ns` (decision 7).
    let ingest_compat_policy = compat_view.clone().map(|view| {
        Arc::new(
            ravel_ingest::IngestCompatPolicy::new(view, compat_clock.clone())
                .with_refresh_wake(Arc::clone(&compat_refresh_wake)),
        )
    });

    let ingest_router = if config.mode.holds_ingest_buffer() {
        let ingest_config = validated_ingest_config(
            IngestConfig {
                fold_seal,
                ..metrics_ingest_config(&config)
            },
            Signal::Metrics,
        )?;
        Some(Arc::new(
            IngestRouter::new(
                ingest_config,
                stores.ingest.clone(),
                Signal::Metrics,
                Arc::new(SystemClock),
                pending_ack_budget.clone(),
            )
            .with_budget(ingest_buffer_budget.clone())
            .with_write_gate(cpu_gates.write.clone())
            .with_format_floor_policy(format_floor_policy.clone())
            .with_compat_policy(ingest_compat_policy.clone())?,
        ))
    } else {
        None
    };

    // The one metric metadata sink for this process (ADR-0085 decision 1). One
    // sink, not one per protocol, so the OTLP, OTAP, RW1, and RW2 surfaces
    // sharing this `Arc` can never race each other on `t/<tenant_hash>/m/meta`.
    // It counts into the metrics router's own `IngestMetrics`, so its GET/PUT/
    // drop counters land in the snapshot an operator already scrapes, and it
    // writes through the foreground store handle the router writes data objects
    // through. Built only in the ingest-serving modes: a query-only process
    // captures no metadata and spawns no flush loop. Defaults are used
    // throughout (30 s window, 20k entries per tenant, 5 CAS retries); no CLI
    // knob is added, so retuning it is a code change for now.
    let metadata_sink = ingest_router.as_ref().map(|router| {
        Arc::new(ravel_ingest::MetadataSink::new(
            stores.ingest.clone(),
            ravel_ingest::MetadataSinkConfig::default(),
            router.metrics_handle(),
        ))
    });

    // The read side of the same record (ADR-0085 decision 1 read path): one
    // per-process, per-tenant, on-demand cache over `t/<tenant_hash>/m/meta`,
    // reading through the same `store` handle. Unlike `metadata_sink` (an
    // ingest-only concern) this is a query-side concern, so it is built in
    // exactly the modes that mount the Prometheus-shaped query routes below
    // (`Mode::All`/`Mode::Query`) and threaded into `build_app_state`; a
    // gateway- or maintain-only process serves no `/api/v1/metadata` and builds
    // none. Defaults throughout (60 s refresh horizon, 256 tenants, LRU); no CLI
    // knob is added. `SystemClock` here matches the injected-clock rule the
    // cache follows for its horizon and idle-eviction decisions.
    let metadata_cache = if matches!(config.mode, Mode::All | Mode::Query) {
        Some(Arc::new(ravel_query::http::MetadataCache::new(
            stores.query.clone(),
            ravel_query::http::MetadataCacheConfig::default(),
            // The cache's horizon/idle clock is `ravel_cache::Clock`, not the
            // ingest `Clock` this file's `SystemClock` implements.
            Arc::new(ravel_cache::SystemClock),
        )))
    } else {
        None
    };

    // The log pipeline is a parallel router, not a mode of the metrics one:
    // same shard count, same store, same clock, but RLOG objects under the
    // `l` keyspace (docs/ingest.md "Log pipeline"). It exists in exactly the
    // modes that serve ingest, so the two options are always Some together.
    let log_ingest_router = if config.mode.holds_ingest_buffer() {
        // The per-tenant POSTINGS indexed-field resolver reaches the writer here:
        // the router hands it to every shard, which resolves the list at flush
        // time. The CLI-derived `IndexedFieldConfig` is the base; wrapping it in
        // an `IndexedFieldsOverlay` (ADR-0079) makes a durable
        // `TenantConfig.indexed_fields` override apply per tenant without a
        // restart, read cache-aside off the flush path.
        let indexed_fields_base: Arc<dyn ravel_ingest::LogIndexedFields> =
            Arc::new(config.indexed_fields.clone());
        let indexed_fields = Arc::new(ravel_ingest::IndexedFieldsOverlay::new(indexed_fields_base));
        let log_ingest_config = validated_ingest_config(
            IngestConfig {
                fold_seal,
                ..log_ingest_config(&config)
            },
            Signal::Logs,
        )?;
        Some(Arc::new(
            LogIngestRouter::new_with_indexed_fields(
                log_ingest_config,
                stores.ingest.clone(),
                Arc::new(SystemClock),
                indexed_fields,
                pending_ack_budget.clone(),
            )
            .with_budget(ingest_buffer_budget.clone())
            .with_write_gate(cpu_gates.write.clone())
            .with_format_floor_policy(format_floor_policy.clone())
            .with_compat_policy(ingest_compat_policy.clone())?,
        ))
    } else {
        None
    };

    // The span pipeline is a third parallel router on exactly the same terms:
    // same shard count, same store, same clock, but RSPAN objects under the `s`
    // keyspace and routing by trace_id rather than by a derived identity
    // (ADR-0041). It exists in exactly the modes that serve ingest, so all
    // three options are always Some together.
    let span_ingest_router = if config.mode.holds_ingest_buffer() {
        let span_ingest_config = validated_ingest_config(
            IngestConfig {
                fold_seal,
                ..span_ingest_config(&config)
            },
            Signal::Spans,
        )?;
        Some(Arc::new(
            SpanIngestRouter::new(
                span_ingest_config,
                stores.ingest.clone(),
                Arc::new(SystemClock),
                pending_ack_budget.clone(),
            )
            .with_budget(ingest_buffer_budget.clone())
            .with_write_gate(cpu_gates.write.clone())
            .with_format_floor_policy(format_floor_policy.clone())
            .with_compat_policy(ingest_compat_policy.clone())?,
        ))
    } else {
        None
    };

    // ADR-1746 decision 3: a writer role warns once per recorded format floor
    // above what this build writes, for the statically-known tenants, and
    // starts regardless. One provisioning-record GET per (tenant, signal).
    let format_floor_role = match config.mode {
        Mode::All | Mode::Gateway => Some("ingest"),
        Mode::Maintain => Some("maintenance"),
        Mode::Query => None,
    };
    if let Some(role) = format_floor_role {
        ravel_ingest::warn_floors_above_writer(
            stores.control.as_ref(),
            &config.fold_tenants,
            role,
            format_floor_policy.write_below_floor(),
            format_floor_policy.metrics(),
        )
        .await;
    }

    // Recovery-manifest writer (ADR-0050 section 3), `Some` only on a keyed
    // bucket. Threaded into every ingest path below so a keyed tenant's first
    // write records its `sys/t/<tenant_hash>` manifest; an unkeyed bucket needs
    // none. Built once here and shared, so its per-process "seen tenant" set is
    // shared across metrics, logs, spans, and remote-write alike.
    let recovery = config.deployment_key.as_ref().map(|key| {
        Arc::new(tenancy::RecoveryManifestWriter::new(
            stores.control.clone(),
            key.clone(),
        ))
    });

    // Durable shard_count provisioning-record writer (ADR-0050 section 5, EC5).
    // Present in exactly the ingest modes, so a tenant's first write for a
    // signal pins the configured shard_count in `t/<tenant_hash>/<sig>/prov`.
    // Built once and shared across every ingest path, so the per-process "seen
    // (tenant, signal)" set is shared and one first write provisions the record
    // once regardless of transport. Its shard_count is `config.shard_count`, the
    // same value the ingest routers and catalog above are built with.
    let provisioning_writer = if matches!(config.mode, Mode::All | Mode::Gateway) {
        Some(Arc::new(
            provisioning::ProvisioningRecordWriter::new(stores.ingest.clone(), config.shard_count)
                .with_compat_view(compat_view.clone())
                .with_compat_refresh_wake(Arc::clone(&compat_refresh_wake))
                // Every ingest router of this process keeps the default
                // lifetime, the one their admission checks sys/compat with.
                .with_max_flush_lifetime(IngestConfig::default().max_flush_lifetime),
        ))
    } else {
        None
    };

    // Tenant admission (ADR-0051): one controller per process, shared by
    // every ingest path below. `defaults` seeds the baseline and each
    // `--limits-file` tenant override replaces it via `set_tenant_limits`.
    let admission = Arc::new(AdmissionController::new(
        Arc::new(SystemClock),
        config.limits.defaults,
    ));
    for (tenant, limits) in &config.limits.tenants {
        admission.set_tenant_limits(tenant.clone(), *limits);
    }

    // Restart-free tenant lifecycle (ADR-0066 decision 6). On a keyed
    // bucket in a tenant-resolving mode, resolve bearer tokens against the
    // durable `sys/auth` map read on a bounded-staleness horizon: a freshly
    // provisioned token authenticates within seconds (on-miss re-read), a
    // removed one within one horizon, and a process that cannot refresh past a
    // hard multiple of the horizon fails auth closed. The durable resolver is
    // appended AFTER the static/OIDC chain, so it only ever answers a request
    // the existing resolvers could not (an unknown opaque token -- exactly the
    // freshly-provisioned case), and a hard-stale durable map never swallows a
    // request the static bearer or OIDC resolver could still answer. An unkeyed
    // bucket has no keyed-hash token map, so durable auth is unavailable there.
    let now_ns = <SystemClock as ravel_ingest::Clock>::now_ns(&SystemClock);
    let durable_auth: Option<Arc<lifecycle_refresh::DurableAuthState>> =
        if durable_auth_enabled(config.mode, config.deployment_key.is_some()) {
            config.deployment_key.as_ref().map(|key| {
                Arc::new(lifecycle_refresh::DurableAuthState::with_defaults(
                    stores.control.clone(),
                    **key,
                    now_ns,
                ))
            })
        } else {
            None
        };
    if let Some(state) = &durable_auth {
        // One best-effort refresh before serving, so a bucket that already has a
        // token map resolves from the first request rather than after the first
        // horizon. A failure here is not fatal: the gate was seeded fresh, so the
        // background loop has a full hard-bound window to succeed before auth
        // would fail closed.
        if let Err(err) = state.refresh(now_ns).await {
            tracing::warn!(
                error = %err,
                "initial durable auth map refresh failed; will retry on the horizon \
                 (ADR-0066 decision 6)"
            );
        }
        config.tenant_resolver = Arc::new(tenant::FallbackResolver::new(vec![
            config.tenant_resolver.clone(),
            Arc::new(lifecycle_refresh::DurableBearerResolver::new(state.clone())),
        ]));
    }

    // Fleet-global query concurrency ceiling (ADR-0061 decision 2): one shared
    // controller per process, gating every query surface below. Constructed
    // unconditionally (cheap) but only threaded into the query states and
    // reconciled in the query-serving modes; an `Unlimited` ceiling never
    // rejects and does no reconciliation I/O.
    let query_admission =
        ravel_query::QueryAdmissionController::shared(config.query_concurrency_limit);

    // Process-wide in-flight ingest-request ceiling: one shared
    // controller per process, threaded into every `GatewayState`/
    // `RemoteWriteState` below (public and mTLS listeners alike), so HTTP,
    // gRPC, and both listeners draw down the same ceiling. Unlike
    // `query_admission` above, this is never fleet-reconciled: each process
    // sheds independently against its own local bound.
    // Issue #3853: every ingest request the controller sees resets the idle
    // time the maintenance CPU share widens after, when one is installed.
    let maintain_ingest_activity = config
        .maintain
        .compactor
        .unit_pacing
        .as_ref()
        .and_then(|pacing| pacing.cpu_share())
        .map(|policy| Arc::clone(policy.activity()));
    let ingest_concurrency = Arc::new(
        ingest_concurrency::IngestConcurrencyController::with_hold(
            config.ingest_concurrency_limit,
            ingest_hold::IngestHoldGate::new(config.ingest_hold.max_wait),
        )
        .with_ingest_activity(maintain_ingest_activity),
    );

    // ADR-3718, flush-backlog hold amendment: the detector samples each
    // ingest router's queued flushes against that router's own bound, plus
    // the routers' deferred-flush-trigger counters, and publishes a congested
    // flag into the hold gate every ingest admission path already reads off
    // `ingest_concurrency` (`crate::ingest_admission`). `spawn_for` spawns
    // nothing when `--ingest-hold-max-wait` is 0, since the gate then never
    // holds.
    let ingest_hold_detector_task = ingest_hold::DetectorTask::spawn_for(
        &config.ingest_hold,
        ingest_concurrency.ingest_hold_handle(),
        Arc::new(SystemClock),
        ingest_hold_sample_source(
            ingest_router.as_ref(),
            log_ingest_router.as_ref(),
            span_ingest_router.as_ref(),
            &config,
        ),
    );

    // Per-tenant wire (compressed) request-body byte counter (ADR-0084 decision
    // 5): one shared instance per process, threaded into every `GatewayState`
    // (public and mTLS listeners) and read at scrape time by `/metrics`, so the
    // wire-bytes family sums the same tenants the admission family does.
    let ingest_byte_metrics = Arc::new(ingest_byte_metrics::IngestByteMetrics::new());

    // Normalization-layer admission counters (ADR-0051 section 3, layer 3), on
    // the same terms: one shared instance per process, threaded into every
    // ingest surface (OTLP HTTP and gRPC, OTAP, both listeners) and read at
    // scrape time. Sharing the instance is what makes the `skew` and
    // `structural` reasons transport-independent.
    let normalize_reject_metrics = Arc::new(
        normalize_reject_metrics::NormalizeRejectMetrics::with_logs_direct_decode(
            logs_direct_decode,
        ),
    );

    // Per-query cost aggregator (ADR-0044 section 4): one per
    // process, shared with every query handler below and read at scrape time by
    // the `/metrics` route. Its per-tenant allowlist is the tenants an operator
    // explicitly configured limits for, but only when `--metrics-tenant-labels`
    // is set: on this unauthenticated route a real `tenant_hash` discloses a
    // tenant's query volumes, so per-tenant query series are gated on the same
    // opt-in the admission family's per-tenant series are (ADR-0044
    // consequences; ADR-0051 section 6). Off (the default), the allowlist is
    // empty and every tenant folds into `tenant_hash="other"`.
    let metrics_tenant_allowlist: std::collections::HashSet<_> = if config.metrics_tenant_labels {
        config
            .limits
            .tenants
            .keys()
            .map(|tenant| tenant.hash())
            .collect()
    } else {
        std::collections::HashSet::new()
    };
    let query_accounting = Arc::new(metrics::QueryAccountingMetrics::new(
        metrics_tenant_allowlist.clone(),
    ));
    // Shared with `query_accounting` above: the same allowlist bounds the
    // ADR-0076 decision 2 per-tenant PUT attribution family the same way.
    let metrics_tenant_allowlist = Arc::new(metrics_tenant_allowlist);

    // The ADR-1170 process-wide memory accountant, sized from
    // `ResolvedPerformanceDefaults::memory_remainder_bytes` (the shared
    // headroom left after the three hard cache carves, `main`'s
    // `config.process_memory_budget_bytes`). Built once, here, before
    // `metrics_state` and the `sql`-featured executor below so both install
    // the SAME instance rather than two independently drifting counters: the
    // SQL executor reserves against it via
    // `SqlExecutor::with_process_memory_budget`, the catalog's decodes via
    // `Catalog::with_memory_budget`, and the `/metrics` gauges read it back
    // at scrape time.
    let process_memory_budget = Arc::new(ravel_memory::MemoryBudget::new(
        config.process_memory_budget_bytes,
    ));

    // Liveness/readiness routes are served in every mode, including
    // maintain (whose router is otherwise empty). `readiness` starts false
    // and is latched to true below, once both listeners are bound and the
    // capability gate (enforced in `store::build_store` before `start` is
    // called) has already passed. Merged like every other mode's routes, so
    // `/healthz` truly reflects "the axum server task can route requests".
    // Wire every ingest router's shard-supervisor health into readiness
    // (issue #1299): once one of a router's shard actors is condemned,
    // `/readyz` turns 503, which sheds traffic (Kubernetes drops the pod from
    // its Service endpoints) but does not restart or reschedule the pod, so an
    // operator has to roll it. The metrics router condemns a shard only after
    // it exhausts its respawn budget; the log and span routers do not respawn,
    // so they condemn on the first shard death. All three sources feed the same
    // probe.
    #[cfg_attr(not(feature = "agents"), allow(unused_mut))]
    let mut readiness_sources = ingest_health_sources(
        ingest_router.as_ref(),
        log_ingest_router.as_ref(),
        span_ingest_router.as_ref(),
    );
    // Set once the agents router is mounted in the query block below. With
    // `--agents` it also gates `/readyz`, so the process is not ready while
    // the routes the flag promises are absent.
    #[cfg(feature = "agents")]
    let agents_readiness = Arc::new(agents::AgentsReadiness::new());
    // Resolved once, before the in-process projection sink, the catalog and
    // every admission bound below are built from it; see `resolve_ingest_lag`.
    let ingest_lag = resolve_ingest_lag(config.max_ingest_lag)?;
    // Built in every `agents` build so `/metrics` reports the settings even
    // without `--agents`; it touches the store only when a route is called.
    #[cfg(feature = "agents")]
    let agents_projection_sink = match &agents_projection_target {
        config::AgentsProjectionTarget::Off => agents::ProjectionSinkPlan::Off,
        config::AgentsProjectionTarget::Endpoint(endpoint) => {
            tonic::transport::Endpoint::from_shared(endpoint.clone()).map_err(|e| {
                anyhow::anyhow!("--agents-projection-endpoint {endpoint} is not a URI: {e}")
            })?;
            agents::ProjectionSinkPlan::Endpoint(endpoint.clone())
        }
        // The same export handlers and admission state `/v1/logs` and
        // `/v1/traces` use, so projected records are admitted, charged and
        // acknowledged as any client's are.
        config::AgentsProjectionTarget::InProcess => {
            match (&ingest_router, &log_ingest_router, &span_ingest_router) {
                (Some(router), Some(logs), Some(spans)) => {
                    agents::ProjectionSinkPlan::InProcess(gateway_state(
                        router,
                        logs,
                        spans,
                        config.tenant_resolver.clone(),
                        &admission,
                        &stores.ingest,
                        &recovery,
                        &provisioning_writer,
                        &ingest_concurrency,
                        &ingest_byte_metrics,
                        &normalize_reject_metrics,
                        &ingest_buffer_budget,
                        &metadata_sink,
                        &cpu_gates.write,
                        ingest_lag.admission_lag_ns,
                        config.default_ingest_mode,
                        config.strict_flush_policy,
                        &ipcrypt,
                    ))
                }
                _ => anyhow::bail!(
                    "agents projection resolved to the in-process ingest path, but this process \
                     built no log or span ingest router"
                ),
            }
        }
    };
    #[cfg(not(feature = "agents"))]
    let _ = &agents_projection_target;
    #[cfg(feature = "agents")]
    let agents_runtime = Arc::new(
        agents::AgentsRuntime::new(
            agents::AgentsSettings::from_server_config(&config),
            agents_readiness.clone(),
            stores.control.clone(),
        )
        .with_clock(config.query_budgets.agents.clock.clone())
        .with_projection(agents::ProjectionPlan::new(
            agents_projection_sink,
            &config.query_budgets.agents.projection,
        )),
    );
    #[cfg(feature = "agents")]
    if config.query_budgets.agents.enabled {
        readiness_sources.push(agents_readiness.clone() as Arc<dyn health::IngestHealth>);
    }
    let readiness = health::Readiness::new().with_ingest_health(readiness_sources);
    let mut http_router = Router::new().merge(health::router(readiness.clone()));
    // The dedicated mTLS listener's router (ADR-0050 section 1): built up in
    // parallel with `http_router` below, merging the same tenant-resolving
    // routes but constructed with `mtls.resolver` instead of
    // `config.tenant_resolver`. `None` unless `--mtls-listener` is
    // configured. Serves no `/healthz` or `/metrics`: those carry no tenant
    // identity and stay on the public listener only. The one exception is
    // the agents health route, which ADR-3331 decision 9 mounts on both
    // listeners when `--agents` is set; it reads operator settings only.
    let mut mtls_router = Router::new();
    // The per-listener query service layers, kept on `Running` so an
    // in-process transport takes the one belonging to the listener it serves
    // rather than whichever instance it can reach.
    let mut query_service_handle: Option<service::QueryService> = None;
    let mut mtls_query_service_handle: Option<service::QueryService> = None;
    // The process's one query-audit pipeline (ADR-0062 decision 2b), `Some`
    // exactly in the query-serving modes that spawn one; carried out to
    // `Running` so `shutdown` can drain it.
    let mut running_audit_pipeline: Option<Arc<ravel_maintain::AuditPipeline>> = None;
    if let (Some(router), Some(log_router), Some(span_router)) =
        (&ingest_router, &log_ingest_router, &span_ingest_router)
    {
        ingest_mode::log_default_ingest_mode(
            config.default_ingest_mode,
            config.idle_flush_byte_floor,
        );
        let state = gateway_state(
            router,
            log_router,
            span_router,
            config.tenant_resolver.clone(),
            &admission,
            &stores.ingest,
            &recovery,
            &provisioning_writer,
            &ingest_concurrency,
            &ingest_byte_metrics,
            &normalize_reject_metrics,
            &ingest_buffer_budget,
            &metadata_sink,
            &cpu_gates.write,
            ingest_lag.admission_lag_ns,
            config.default_ingest_mode,
            config.strict_flush_policy,
            &ipcrypt,
        );
        http_router = http_router.merge(otlp_http::router(state));
        let rw_state = remote_write_state(
            router,
            config.tenant_resolver.clone(),
            &admission,
            &recovery,
            &provisioning_writer,
            &ingest_concurrency,
            &metadata_sink,
            &ingest_buffer_budget,
            &cpu_gates.write,
            ingest_lag.admission_lag_ns,
            config.strict_flush_policy,
            &normalize_reject_metrics,
            &ipcrypt,
        );
        http_router = http_router.merge(remote_write::router(rw_state));

        if let Some(mtls) = &config.mtls_listener {
            let mtls_state = gateway_state(
                router,
                log_router,
                span_router,
                mtls.resolver.clone(),
                &admission,
                &stores.ingest,
                &recovery,
                &provisioning_writer,
                &ingest_concurrency,
                &ingest_byte_metrics,
                &normalize_reject_metrics,
                &ingest_buffer_budget,
                &metadata_sink,
                &cpu_gates.write,
                ingest_lag.admission_lag_ns,
                config.default_ingest_mode,
                config.strict_flush_policy,
                &ipcrypt,
            );
            let mtls_rw_state = remote_write_state(
                router,
                mtls.resolver.clone(),
                &admission,
                &recovery,
                &provisioning_writer,
                &ingest_concurrency,
                &metadata_sink,
                &ingest_buffer_budget,
                &cpu_gates.write,
                ingest_lag.admission_lag_ns,
                config.strict_flush_policy,
                &normalize_reject_metrics,
                &ipcrypt,
            );
            mtls_router = mtls_router
                .merge(otlp_http::router(mtls_state))
                .merge(remote_write::router(mtls_rw_state));
        }
    }
    // Durable shard_count enforcement on the read path (ADR-0050 section 5).
    // The cache flags reach the catalog byte cache and the column-statistics
    // cache here, not only the fetcher cache.
    let catalog = query::build_catalog_for_server(
        stores.query.clone(),
        &config,
        ingest_lag.catalog_window_ns,
    )?;
    // ADR-1702 decision 3: the catalog's resolve-path snapshot part, postings
    // and column-statistics decodes run on the read gate, not on the
    // resolving task. ADR-1170 (issue #3244 amendment): those decodes and the
    // fold's postings decode reserve against the same process budget the
    // query engine and SQL executor hold, so a refusal there is a refusal of
    // the one shared number rather than of a private copy. A finite budget
    // also bounds what the catalog's decoded caches may hold of it, and
    // registers the pressure evictor that makes them give memory back to any
    // consumer's refused reservation (ADR-3326 decision 4, pressure-evictor
    // amendment); an unlimited one leaves the catalog's default. A fallback
    // budget (host memory unknown) is `u64::MAX` less the cache carves,
    // unlimited in practice, so it sets no bound either.
    let catalog = Arc::into_inner(catalog)
        .ok_or_else(|| anyhow::anyhow!("the freshly built catalog is already shared"))?
        .with_fold_store(stores.catalog_fold.clone())
        .with_read_gate(cpu_gates.read.clone())
        .with_memory_budget(process_memory_budget.clone())
        .with_compat_policy(compat_view.clone());
    let unlimited =
        process_memory_budget.limit() == u64::MAX || config.process_memory_budget_is_fallback;
    let catalog = Arc::new(if unlimited {
        catalog
    } else {
        catalog.with_decoded_cache_max_bytes(
            process_memory_budget.limit() / CATALOG_DECODED_CACHE_BUDGET_DIVISOR,
        )
    });
    #[cfg_attr(not(feature = "sql"), allow(unused_variables))]
    let pressure_evictor = if unlimited {
        None
    } else {
        Some(pressure_evictor::PressureEvictor::install(
            &process_memory_budget,
            Arc::downgrade(&catalog),
        )?)
    };

    // Whether this process runs the maintenance loop: Mode::Maintain, and
    // Mode::All unless `--disable-maintenance` turned it off.
    let runs_maintenance = config.runs_maintenance();

    // Built in every mode, `Some` only where the maintenance loop runs (the
    // processes that spawn `maintain::spawn` below and therefore have
    // discovery counters to render). Constructed here so both the `/metrics`
    // state and the maintenance supervisor share the same instance.
    let tenant_discovery_metrics =
        runs_maintenance.then(|| Arc::new(tenant_discovery::TenantDiscoveryMetrics::default()));

    // Same sharing rationale as `tenant_discovery_metrics` above, for the
    // maintenance safety counters (ADR-0048 decisions 1, 4, 6).
    let maintenance_safety_metrics =
        runs_maintenance.then(|| Arc::new(maintain::MaintenanceSafetyMetrics::default()));

    // Same sharing rationale as `maintenance_safety_metrics` above, for the
    // at-rest scrubber counters (ADR-0059 decisions 1, 3). `Some` only where
    // the maintenance loop runs, the processes that spawn `scrub::spawn` below
    // and therefore have scrub anomalies and a cursor position to render. Built
    // here so both the `/metrics` state and the scrub task share the same
    // instance.
    let scrub_metrics = runs_maintenance.then(|| Arc::new(scrub::ScrubMetrics::default()));

    // Same sharing rationale as `maintenance_safety_metrics` above, for the
    // ADR-0065 stuck-owner mitigation counters: workers live,
    // units owned, warm-started units, full-sweep passes, and stalled units.
    let maintenance_ownership_metrics = runs_maintenance.then(|| {
        Arc::new(maintain::MaintenanceOwnershipMetrics::new(
            config.maintain.stalled_after_intervals,
        ))
    });

    // The keys the maintain-worker registry records are signed and verified
    // under (ADR-3130 decision 3), shared by the heartbeat task and scrub and
    // counting rejects into the ownership family above. A maintain process
    // without them refuses to start: an unauthenticated live set is the gap
    // the ADR closes. An all process without them generates one key here,
    // once, and keeps it in memory: no sibling holds it, so its live set stays
    // `{self}` and it owns every unit.
    let maintain_membership = match (
        &maintenance_ownership_metrics,
        &config.maintain.worker_record_keys,
    ) {
        (Some(ownership), keys) => {
            let keys = match (keys, config.mode) {
                (Some(keys), _) => keys.clone(),
                (None, Mode::All) => ephemeral_maintain_record_keys()?,
                (None, _) => anyhow::bail!(
                    "--mode maintain needs maintain-worker record keys (--maintain-key-file, \
                     ADR-3130)"
                ),
            };
            Some(
                ravel_maintain::worker_set::MaintainMembership::new(keys)
                    .with_record_rejects(Arc::clone(ownership.worker_record_rejects())),
            )
        }
        (None, _) => None,
    };

    // What the cluster status route says of those keys. `maintain.enabled` is
    // asked too because `maintain::spawn` starts no loop without it, even in
    // `Mode::Maintain`.
    let cluster_key_source = if maintain_membership.is_some() && config.maintain.enabled {
        Some(match &config.maintain.worker_record_keys {
            Some(_) => ravel_fleet::cluster_status::KeySource::File,
            None => ravel_fleet::cluster_status::KeySource::Ephemeral,
        })
    } else {
        None
    };

    // The RLOG k-way merge peak-bytes gauge (ADR-0065 decision 4). Built here,
    // before `config.maintain` is handed to `maintain::spawn` below, and
    // assigned onto the compactor config in place so the maintenance
    // supervisor's real merge call sites (`ravel_maintain::rlog`) start
    // recording into the same handle `/metrics` reads. `None` where the
    // maintenance loop does not run: no maintenance supervisor runs, so there
    // is nothing to track.
    let merge_memory_tracker = runs_maintenance.then(|| {
        let tracker = ravel_maintain::MergeMemoryTracker::new();
        config.maintain.compactor.merge_memory_tracker = Some(tracker.clone());
        tracker
    });
    // The `sys/compat` write policy every maintenance writer of this process
    // obeys (ADR-4233 decisions 3, 4 and 7, #4245): compaction, migrate, the
    // force-2 re-encode and the erasure rewrite fix each family's version from
    // the view at run start, re-check its age before every PUT, fence the
    // bucket before the first object above a family baseline, and refuse a run
    // whose publish lifetime exceeds the recorded P. Assigned in place for the
    // same reason as the tracker above: every compactor config the maintenance
    // supervisor derives is a clone of this one. `Some` only where the
    // maintenance loop runs, the processes that run those writers, and only on
    // a keyed bucket where the view is `Some`; elsewhere `None`, writing the
    // build's current versions with no checks, as before the policy existed.
    if runs_maintenance && let Some(view) = compat_view.clone() {
        config.maintain.compactor.compat_policy = Some(ravel_maintain::MaintainCompatPolicy::new(
            view,
            compat_clock.clone(),
        ));
        // The late-write pass and certify finalization write sys/compat, so
        // they take the same deployment key the view authenticates with.
        if let Some(key) = config.deployment_key.as_deref() {
            config.maintain.compat.keys =
                Some(ravel_catalog::compat::CompatKeys::from_file_keys(&[*key])?);
        }
    }
    // ADR-1702 task 10: compaction's decode and re-encode, and the snapshot
    // reachability reads of retention and the sweep, run on the read gate.
    // Assigned in place for the same reason as the tracker above; every
    // compactor config the maintenance supervisor derives is a clone of this
    // one.
    config.maintain.compactor.read_gate =
        ravel_maintain::read_gate::MaintainReadGate::new(cpu_gates.read.clone());

    // ADR-1195: the single process-owned GET concurrency limiter. Every
    // fetcher this process constructs (RSEG, RLOG, RSPAN, in-process or
    // distributed) shares this one `Arc`, so `--store-get-concurrency` (or
    // the legacy `--fetch-concurrency`) bounds concurrent object-store GETs
    // process-wide rather than per fetcher. Built from `config.query_budgets`
    // directly, ahead of `engine_config` below, because the distributed
    // fragment service's fetcher is constructed before that point.
    let get_limiter = Arc::new(
        ravel_query::GetLimiter::new(config.query_budgets.store_get_concurrency)
            .map_err(|err| anyhow::anyhow!("invalid store GET concurrency: {err}"))?,
    );

    // The one `EngineConfig` both query surfaces share, assembled by
    // `query::build_engine_config` (its doc comment lists every input and the
    // running source each is read from: the validated deadline, the
    // `--limits-file` bytes-scanned budget, the derived S3 request budget, the
    // ADR-0088 budgets, the resolved ADR-0996 logs fetch quantities, and the
    // three ADR-1306 fold-lag threshold inputs: the seal margin and HEAD cache
    // TTL off the catalog just built, and the fold interval off `config.fold`,
    // or in `--mode query` off `config.query_budgets` when
    // `--fold-lag-interval-secs` is set). `build_app_state` and
    // `build_sql_state` below both take this same value, so the configured
    // budgets are the enforced ones on the PromQL/HTTP and SQL/HTTP paths
    // alike.
    //
    // Resolved here, above the distributed scaffolding rather than beside the
    // engine it configures, because the worker-side `FragmentService` clamps
    // every coordinator's wire budget to these same limits (issue #1687 part
    // A) and is built below: one resolved config serves the engine, the
    // mounted fragment listeners, and the coordinator's no-hop local path.
    // The `get_limiter` above is resolved from `config.query_budgets` for the
    // same ordering reason.
    let engine_config = query::build_engine_config(&config, catalog.config())
        .map_err(|err| anyhow::anyhow!("invalid query engine configuration: {err}"))?;

    // --- ADR-0071 distributed read fan-out scaffolding ---
    // The coordinator (a `RoutingSliceFetcher` wrapped in a `Distributed`), the
    // worker-side `FragmentService`, and their shared `FragmentMetrics` are
    // built here, before the `/metrics` state and the query engine, because the
    // metrics renderer needs the metrics handle, `build_app_state` needs the
    // `Distributed` to wire the engine's distributed seam, and the gRPC listener
    // (which binds the real fragment endpoint late) needs the `FragmentService`
    // to mount and the worker-identity cell to fill once that endpoint is known.
    // All `None`/empty unless the process serves queries (Mode::All/Query) and
    // `--distributed-query` is set (`config.distrib` is `Some`). Until the first
    // heartbeat fills `distrib_live_workers`, the router sees an empty live set
    // and runs every slice locally, which is always correct.
    let distrib_metrics: Option<Arc<distrib::FragmentMetrics>>;
    let query_worker_record_keys: Option<ravel_fleet::query_workers::RecordKeys>;
    let fragment_service: Option<distrib::FragmentService>;
    let distributed: Option<Arc<ravel_query::distrib::Distributed>>;
    let distrib_self_id: Arc<std::sync::OnceLock<uuid::Uuid>> =
        Arc::new(std::sync::OnceLock::new());
    // The coordinator engine's monotonic clock, which the router stamps each
    // remote slice's first frame on (ADR-4802). Filled right after
    // `build_app_state` builds that engine, before any listener serves.
    let distrib_first_frame_clock: Arc<
        std::sync::OnceLock<Arc<dyn ravel_cpu_gate::MonotonicClock>>,
    > = Arc::new(std::sync::OnceLock::new());
    let distrib_live_workers: Arc<
        parking_lot::RwLock<Arc<Vec<ravel_fleet::query_workers::QueryWorkerRecord>>>,
    > = Arc::new(parking_lot::RwLock::new(Arc::new(Vec::new())));
    if let (Some(settings), true) = (
        config.distrib.as_ref(),
        matches!(config.mode, Mode::All | Mode::Query),
    ) {
        let metrics = Arc::new(distrib::FragmentMetrics::new());
        let admission = distrib::AdmissionClasses::new(
            settings.max_inflight_fragments,
            settings.max_inflight_federated_resolves,
            metrics.clone(),
        );
        // Shared by the worker (verifies against every key) and the coordinator
        // (mints under the first): ADR-0071 amendment, decision 2.
        let fragment_keys = Arc::new(settings.fragment_keys.clone());
        // The same key file signs and verifies `sys/query/workers/` records,
        // under a derived key (ADR-1918 decision 2).
        query_worker_record_keys = Some(
            ravel_fleet::query_workers::RecordKeys::from_file_keys(&settings.fragment_keys)
                .map_err(|e| anyhow::anyhow!("query-worker record keys: {e}"))?,
        );
        // `with_engine_config` before any clone is taken, so every mounted
        // listener AND the coordinator's no-hop local path below run slices
        // under this process's own limits (issue #1687 part A).
        let service = distrib::FragmentService::new(
            fragment_keys.clone(),
            config.tenant_resolver.clone(),
            admission,
            catalog.clone(),
            stores.query.clone(),
            cache.clone(),
            Arc::new(SystemClock),
            metrics.clone(),
            get_limiter.clone(),
        )
        .with_engine_config(engine_config)
        .with_memory_budget(process_memory_budget.clone())
        .with_read_gate(cpu_gates.read.clone());
        // The coordinator dials remote workers' dedicated TLS fragment
        // listeners (ADR-0071 amendment decision 1): pin the operator CA,
        // verify the fixed `ravel-fragment` server name, and present this
        // process's own fragment certificate as client identity (issue #1690).
        // The SQL lane dials slices with the same configuration.
        let fetcher = Arc::new(
            distrib::RoutingSliceFetcher::new(
                distrib_self_id.clone(),
                distrib_live_workers.clone(),
                fragment_keys,
                service.clone(),
                metrics.clone(),
                distrib::fragment_client_tls(&settings.fragment_listener),
            )
            .with_first_frame_clock_cell(distrib_first_frame_clock.clone()),
        );
        distributed = Some(Arc::new(ravel_query::distrib::Distributed::new(
            fetcher,
            settings.thresholds,
        )));
        fragment_service = Some(service);
        distrib_metrics = Some(metrics);
    } else {
        distrib_metrics = None;
        query_worker_record_keys = None;
        fragment_service = None;
        distributed = None;
    }

    // Built in every mode, like `admission` itself, so `/metrics` can render
    // the reconciliation family unconditionally. The reconciliation loop that
    // adds to it is spawned only in the ingest-serving modes below; in the
    // others it stays at the zero every counter starts from.
    let reconcile_cycle_metrics = Arc::new(admission_reconcile::ReconcileCycleMetrics::default());

    // Built in every mode for the same reason, and handed to `fold::spawn`
    // below in the modes that schedule a fold. In the others nothing restarts a
    // loop that was never spawned, so it stays at the zero every counter starts
    // from, and the render gate omits it anyway.
    let fold_loop_metrics = Arc::new(fold::FoldLoopMetrics::default());
    // The hours the maintain loop's sweeps find held by a named snapshot, handed
    // to the next fold of the same pair (ADR-0063 section 4). Built in every
    // mode so `/metrics` can read its eviction count. Only the maintain loop
    // feeds it, and only when this process also runs the scheduled fold that
    // takes from it, so where the maintenance loop does not run, and in a
    // maintaining process whose fold is disabled, it stays empty.
    let refold_queue = Arc::new(fold::RefoldQueue::default());

    // Mounted unconditionally: the store and catalog above are built in every
    // mode, so `/metrics` is too (ADR-0044 section 4), including maintain,
    // where today only /healthz and /readyz exist.
    let mut metrics_state = metrics::MetricsState {
        mode: config.mode,
        store_metrics,
        ingest_router: ingest_router.clone(),
        log_ingest_router: log_ingest_router.clone(),
        span_ingest_router: span_ingest_router.clone(),
        catalog: catalog.clone(),
        tenant_discovery: tenant_discovery_metrics.clone(),
        maintenance_safety: maintenance_safety_metrics.clone(),
        maintenance_ownership: maintenance_ownership_metrics.clone(),
        maintain_clock: config.maintain.clock.clone(),
        merge_memory: merge_memory_tracker.clone(),
        scrub: scrub_metrics.clone(),
        cache_metrics: cache.as_ref().map(|c| c.ram_metrics()),
        cache_disk_metrics: cache.as_ref().and_then(|c| c.disk_metrics()),
        catalog_cache_metrics: catalog.byte_cache_metrics(),
        catalog_cache_disk_metrics: catalog.byte_cache_disk_metrics(),
        cache: cache.clone(),
        cache_max_bytes: config.cache_max_bytes,
        catalog_cache_max_bytes: config.catalog_cache_max_bytes,
        admission: admission.clone(),
        reconcile_cycle: reconcile_cycle_metrics.clone(),
        metrics_tenant_labels: config.metrics_tenant_labels,
        query_accounting: query_accounting.clone(),
        metrics_tenant_allowlist: metrics_tenant_allowlist.clone(),
        ingest_concurrency: ingest_concurrency.clone(),
        ingest_buffer_budget: ingest_buffer_budget.clone(),
        ingest_buffer_peaks: ingest_buffer_peaks.clone(),
        distrib: distrib_metrics.clone(),
        // Filled in below, once the query-serving block has decided whether
        // the Flight service is built.
        #[cfg(feature = "flight-sql")]
        sql_slice_rejects: None,
        #[cfg(feature = "flight-sql")]
        sql_slice_tls_dials: None,
        #[cfg(feature = "agents")]
        agents: Some(agents_runtime.clone()),
        durable_auth: durable_auth.clone(),
        ingest_byte_metrics: ingest_byte_metrics.clone(),
        normalize_reject_metrics: normalize_reject_metrics.clone(),
        metadata_cache: metadata_cache.clone(),
        // Filled in below, once the query-serving block has spawned the
        // pipeline; the metrics router is merged after that block for the
        // same reason.
        audit_pipeline: None,
        process_memory_budget: process_memory_budget.clone(),
        process_memory_budget_is_fallback: config.process_memory_budget_is_fallback,
        cpu_gates: cpu_gates.clone(),
        // Both fold routes, not just the background task: the on-demand route
        // mounted below runs the same `Catalog::fold` into the same
        // process-global totals, and it is mounted whatever `--disable-fold`
        // says. Computed by `ServerConfig::folds_in_process` rather than here
        // or in the renderer, and built from the same two facts the gates
        // below read: `fold.enabled` plus the mode for the spawn gate, and
        // `Mode::mounts_on_demand_fold` for the route's mount gate.
        can_fold: config.folds_in_process(),
        fold_loop: fold_loop_metrics.clone(),
        refold: refold_queue.clone(),
        heartbeat,
        decoded_cache: None,
    };

    // Held past the HTTP wiring so the Flight SQL service can register
    // against the same executor rather than building a second one; `None`
    // in a gateway-only process, which serves no query surface at all.
    // Only Flight SQL reads this back (below); a plain `sql`-feature build
    // (no `flight-sql`) has no consumer for it at all.
    #[cfg(feature = "flight-sql")]
    let mut sql_state: Option<sql::SqlState> = None;

    // The catalog handle the idle-tenant sweep evicts per-tenant caches from
    // (ADR-0069 decision 2). The sweep runs as its own task, so it takes its
    // own `Arc`.
    let sweep_catalog = catalog.clone();
    // One `folder_id` for every on-demand fold this process serves
    // (`/api/v1/admin/fold`, issue #785), matching `fold::spawn`'s
    // one-per-process rule for the scheduled loop
    // (proto/ravel/catalog.proto, `SnapshotHead.folder_id`). Drawn from the
    // same OS-entropy source (ADR-0068 decision 2) rather than
    // `Uuid::new_v4()` directly.
    let on_demand_folder_id = {
        use ravel_commit::rng::RngSource as _;
        ravel_commit::rng::SystemRng.new_uuid()
    };
    // The one clock of the maintenance side: the fold reads the same instance
    // the maintenance context injects rather than a second clock of its own
    // (ADR-1693 decision 6).
    let maintain_clock = config.maintain.clock.0.clone();
    // The version, mode and address that each registry record and the cluster
    // status route report.
    let process_info =
        cluster::process_info(config.mode, config.maintain.advertised_address.as_deref());
    // One `WorkerSet` for the whole maintain-role process (ADR-0065 decision
    // 1): a single membership identity shared by the maintenance supervisor
    // (which writes the heartbeat on its `H` cadence), the scrub loop, and the
    // scheduled fold (both of which only read the resulting live set to gate
    // ownership). Constructed unconditionally (it's cheap: a UUID and config,
    // no I/O). Its `process_id` is what the rendezvous hash resolves ownership
    // against, so every loop must share one, never mint separate ones (that
    // would make one process look like several workers to the fleet). Built
    // before the query block because the SQL spill root is keyed by the same
    // `process_id` (ADR-0954, amended by issue #2416).
    let maintain_worker = Arc::new(
        ravel_maintain::WorkerSet::new(
            maintain_clock.now_ns(),
            config.maintain.heartbeat_interval,
            ravel_maintain::worker_set::DEFAULT_LIVENESS_FACTOR,
            config.maintain.unit_concurrency,
        )
        .with_info(process_info.clone())
        .map_err(refused_info)?,
    );
    let gateway_writer = config
        .registers_as_gateway()
        .then(|| {
            ravel_fleet::gateway_workers::GatewayWorker::new(
                maintain_worker.process_id(),
                process_info.clone(),
                maintain_worker.started_unix_ns(),
                config
                    .deployment_key
                    .as_deref()
                    .map(ravel_fleet::gateway_workers::GatewayRecordKey::from_deployment_key),
            )
        })
        .transpose()
        .map_err(refused_info)?;
    // This process's hold on its `--cache-dir` SQL spill root, assigned in the
    // query block below before any route is served and moved onto `Running`.
    #[cfg(feature = "sql")]
    let mut sql_spill_owner: Option<ravel_sql::spill::SpillRootOwner> = None;
    // The SQL executor the idle-tenant sweep evicts idle memory accountants
    // from. Assigned inside the query block below (the one place the executor
    // is built) and read at the sweep spawn site; `None` in a mode that builds
    // no SQL surface.
    #[cfg(feature = "sql")]
    let mut sweep_sql_executor: Option<Arc<ravel_sql::SqlExecutor>> = None;
    // The declared-typed-attribute-column overlay (ADR-0090 decision 2) the
    // same sweep evicts idle per-tenant cache entries from. Assigned in the
    // query block below beside the executor it is installed on; `None` in a
    // mode that builds no SQL surface.
    #[cfg(feature = "sql")]
    let mut sweep_declared_columns: Option<Arc<declared_columns::TenantConfigDeclaredColumns>> =
        None;

    // The alert evaluator runs in exactly the modes that build a query engine:
    // a rule is a query, and a gateway-only or maintain-only process has
    // nothing to evaluate it with. Filled in below so it can borrow the same
    // engine instances the query endpoints serve from (ADR-0043 consequence 2)
    // rather than constructing a second `QueryEngine`/`SqlExecutor` over the
    // same store.
    let mut alert_tasks = alerting::AlertEvalTasks::none();
    let mut published_alerts = alerting::PublishedAlerts::none();

    if config.mode.installs_query_audit_pipeline() {
        // ADR-0062 decision 2b: one AuditPipeline for the process, shared by
        // every query surface below (SQL, Flight SQL, PromQL, labels,
        // label_values, series, analytics, exemplars) so `kind = query`
        // records land through a single group-committing writer rather than
        // one pipeline per surface. The pipeline holds no tenant of its own:
        // each event carries the tenant the request resolved to, and a flush
        // groups its batch by that field, so one process-wide pipeline serves
        // every tenant without needing a static tenant list (which an
        // OIDC/mTLS deployment legitimately does not have).
        //
        // Under `--audit-mode off` (ADR-0062 opt-in amendment) no pipeline is
        // spawned: every surface keeps the no-op sink, `/metrics` renders no
        // audit family, and shutdown has nothing to drain.
        let audit_sink: Arc<dyn ravel_maintain::QueryAuditSink> = match &config.audit_pipeline {
            Some(audit_config) => {
                // The audit RLOG is a published object like any other, so it
                // is written under the `sys/compat` policy (ADR-4233).
                let audit_pipeline_handle =
                    Arc::new(ravel_maintain::AuditPipeline::spawn_with_compat(
                        stores.control.clone(),
                        audit_config.clone(),
                        Arc::new(ravel_commit::rng::SystemRng),
                        compat_view.clone().map(|view| {
                            ravel_maintain::MaintainCompatPolicy::new(view, compat_clock.clone())
                        }),
                    ));
                // `/metrics` reads the pipeline's counters at scrape time, so
                // it takes a counters handle rather than a snapshot taken here.
                metrics_state.audit_pipeline = Some(metrics::AuditPipelineCounters::new(
                    audit_pipeline_handle.clone(),
                ));
                running_audit_pipeline = Some(audit_pipeline_handle.clone());
                // ADR-0062 decision 2e: the `--audit-text` posture is applied
                // here, once, by wrapping the sink every surface below
                // installs. Under `redacted` the pipeline receives
                // already-tokenized text, so no plaintext query text reaches
                // the RLOG object or its commit record; under `plaintext` the
                // text reaches it verbatim. Either posture may also carry the
                // receipt keys (ADR-5060 decision 8), which the surfaces read
                // back off the sink this returns.
                config.audit_text.wrap(audit_pipeline_handle)
            }
            None => Arc::new(ravel_maintain::NoopQueryAuditSink),
        };
        let audit_mode = query_audit_mode_label(config.audit_pipeline.as_ref());
        if config.audit_pipeline.is_none() && config::audit_token_key_env_present() {
            tracing::warn!(
                audit_mode,
                "query audit resolved: the query audit is off, so {} is set but unused; \
                 pass --audit-mode required to enable the audit",
                config::AUDIT_TOKEN_KEY_ENV
            );
        } else {
            tracing::info!(audit_mode, "query audit resolved");
        }

        // The provenance stamp of the resolved policy (ADR-0996 decision 2).
        // The server exposes no config endpoint, so this startup line is where
        // an operator reads which policy, profile, and byte quantities the
        // process is actually running, and where an overridden explicit flag is
        // reported. Emitted only in the query-serving modes, beside the engine
        // it describes.
        config.query_budgets.logs_fetch_stamp().emit();
        // ADR-0071 cross-cluster federation: build one gRPC
        // federation client per configured remote and install a `Federation` on
        // the engine. `None` when no `--remote-cluster` is set, leaving the
        // engine to resolve only local data. Independent of `--distributed-query`:
        // federation is coordinator-side and needs no local fragment surface.
        let federation = if config.remote_clusters.is_empty() {
            None
        } else {
            let mut remotes = Vec::with_capacity(config.remote_clusters.len());
            for rc in &config.remote_clusters {
                let fetcher =
                    distrib::FederationSliceFetcher::connect(rc)?.with_engine_config(engine_config);
                remotes.push(ravel_query::distrib::RemoteCluster {
                    name: rc.name.clone(),
                    fetcher: Arc::new(fetcher),
                    // Hashed here rather than at parse time so the derivation
                    // runs under the scheme `install_tenant_hash_scheme`
                    // resolved from the bucket's `sys/tenancy` marker, the same
                    // scheme the tenant resolver hashes an incoming request's
                    // tenant under. Comparing two hashes from one scheme is what
                    // makes the mapping match at query time.
                    tenant: rc.tenant.as_ref().map(ravel_types::TenantId::hash),
                    skip_unavailable: rc.skip_unavailable,
                    soft_timeout: rc.soft_timeout,
                });
            }
            Some(Arc::new(ravel_query::distrib::Federation::new(remotes)))
        };
        // ADR-4802 decision 1: one ring of PromQL diagnostic records per
        // process, written by both PromQL listeners and read back on each
        // through `query_diagnostics::ROUTE`.
        let query_diagnostics = Arc::new(
            query_diagnostics::QueryDiagnostics::new(config.query_budgets.query_diagnostics)
                .with_stage_metrics(query_accounting.clone()),
        );
        let app_state = query::build_app_state(
            catalog.clone(),
            stores.query.clone(),
            config.tenant_resolver.clone(),
            cache.clone(),
            engine_config,
            get_limiter.clone(),
            query_accounting.clone(),
            query_admission.clone(),
            distributed.clone(),
            federation,
            metadata_cache.clone(),
            process_memory_budget.clone(),
            cpu_gates.read.clone(),
        );
        // The clock this engine's query timings read; a later fill is a no-op.
        distrib::fill_first_frame_clock(&distrib_first_frame_clock, &app_state.engine);
        // `build_app_state` installs `NoopQueryAuditSink` internally; override
        // with the process-wide pipeline (ADR-0062 decision 2b) so PromQL
        // instant/range queries, labels, label_values, and series all reach
        // it too, same as the SQL and exemplars/analytics surfaces below.
        let app_state = app_state
            .with_audit_sink(audit_sink.clone())
            .with_diagnostic_sink(query_diagnostics.clone());
        // Bound without an initializer and assigned exactly once inside the
        // block below, which always runs under this feature: a `None` default
        // would be an assignment no reader ever sees.
        #[cfg(feature = "sql")]
        let alert_sql_executor: Option<Arc<ravel_sql::SqlExecutor>>;
        // The SQL surface's state, kept for the process-wide `QueryService`
        // assembled below.
        #[cfg(feature = "sql")]
        let sql_query_state: sql::SqlState;
        // The same state under the mTLS listener's resolver, kept for that
        // listener's own `QueryService`. `None` when no mTLS listener is
        // configured.
        #[cfg(feature = "sql")]
        let mtls_sql_query_state: Option<sql::SqlState>;
        // The declared-column source the SQL executor plans with, kept for the
        // `describe_data` state of both listeners' `QueryService`.
        #[cfg(feature = "sql")]
        let describe_declared_columns: Arc<dyn ravel_sql::DeclaredColumnSource>;
        #[cfg(feature = "sql")]
        {
            // Mounted alongside the Prometheus-shaped routes on the same
            // listener, sharing the catalog and object store (so
            // ravel_catalog_isolation_breach_total, ADR-0050 section 2,
            // counts breaches hit through either path) but nothing else:
            // the SQL path builds its own session per query.
            // The real, TenantConfig-backed source of each tenant's declared
            // `logs` columns: the CLI-derived typed attribute columns as the
            // base (ADR-0090 decision 2), overlaid cache-aside with the durable
            // per-tenant override, then the record's body paths (ADR-5699),
            // resolved once per plan by the executor. One
            // instance, installed on the one shared executor, so the HTTP and
            // Flight SQL surfaces resolve through the same cache.
            let declared_columns = Arc::new(declared_columns::TenantConfigDeclaredColumns::new(
                config.typed_attr_columns.clone(),
                stores.query.clone(),
            ));
            if !config.typed_attr_columns.declares_nothing() {
                tracing::info!(
                    default_columns = %crate::typed_attr_config::TypedAttrColumnConfig::render(
                        config.typed_attr_columns.default_columns()
                    ),
                    "declared typed attribute columns resolved for the logs SQL table"
                );
            }
            sweep_declared_columns = Some(declared_columns.clone());
            describe_declared_columns = declared_columns.clone();
            // ADR-2040: the deployment's minimum DDL sweep grace, from the
            // already-bootstrapped `sys/gc` (`config.gc`, read once at
            // startup in `main`) rather than a second read of the durable
            // object here.
            let ddl_min_grace_ms = query::ddl_min_grace_ms(config.gc.max_query_duration_ns)?;
            // ADR-0954, amended by issue #2416: sweep the orphan roots under
            // `--cache-dir`, resolve spill, log its two startup lines, and
            // take this process's own spill root before the executor that
            // writes under it exists.
            // Issue #4014: the in-memory first attempt's final hash exchange
            // has at least 16 partitions when the count is derived, and the
            // count as given when an operator set it. The bucketed spill
            // retry plans the same exchange, so its descriptor need follows.
            let first_attempt_partitions = query::resolve_sql_first_attempt_partitions(
                config.query_budgets.sql_partition_count,
                config.query_budgets.sql_partition_count_source,
                config.query_budgets.sql_aggregate_partition_count,
                config.query_budgets.sql_aggregate_partition_count_source,
            );
            let sql_spill = query::prepare_sql_spill(
                config.cache_dir.as_deref(),
                crate::config::SqlSpillSettings {
                    retry_partitions: first_attempt_partitions.value,
                    ..config.query_budgets.sql_spill
                },
                &maintain_worker.process_id().to_string(),
            )?;
            sql_spill_owner = sql_spill.owner;
            let scan_decode_inline = config.query_budgets.sql_scan_decode_inline;
            tracing::info!(
                sql_scan_decode_inline = scan_decode_inline,
                "SQL logs and spans scans decode blocks {}",
                if scan_decode_inline {
                    "inline on the polling worker"
                } else {
                    "on the read CPU gate"
                }
            );
            // ADR-3072's size trigger amendments: the read-bytes threshold at
            // which a filtered `logs` statement sent as SQL text also reads
            // as a bulk scan, `--cache-bulk-scan-min-bytes` raised to the read
            // cache's RAM tier size. Unset by default.
            let bulk_scan_min_bytes = query::resolve_cache_bulk_scan_min_bytes(
                config.query_budgets.sql_cache_bulk_scan_min_bytes,
                cache.as_ref().map(|_| config.cache_max_bytes),
            );
            bulk_scan_min_bytes.emit();
            first_attempt_partitions.emit();
            let state = query::build_sql_state_with_parquet(
                catalog.clone(),
                stores.query.clone(),
                config.tenant_resolver.clone(),
                cache.clone(),
                engine_config,
                get_limiter.clone(),
                // ADR-0088: the per-query SQL pool ceiling and the per-tenant
                // SQL ceiling, from `--sql-max-query-bytes` /
                // `--sql-tenant-max-bytes`. Without threading these,
                // `build_sql_state` would fall back to `SqlConfig::default()`'s
                // 256 MiB and the compiled-in 1 GiB tenant ceiling.
                config.query_budgets.sql_max_query_bytes,
                config.query_budgets.sql_tenant_max_bytes,
                // ADR-0094 (amended by #741): the exact-typed final-aggregation
                // repartition switch, from `--sql-parallel-final-aggregation`.
                // Default-on; the `=false` opt-out leaves every SQL query
                // single-partitioned.
                config.query_budgets.sql_parallel_final_aggregation,
                // ADR-3565 decision 1 (issue #3608): the bucketed final
                // aggregation, from `--sql-bucketed-final-aggregation`. Off by
                // default.
                config.query_budgets.sql_bucketed_final_aggregation,
                query_accounting.clone(),
                query_admission.clone(),
                Some(declared_columns),
                // ADR-1170 decisions 1/3: the same process-wide accountant
                // installed on `metrics_state` above, so a tenant's SQL
                // reservation and the `/metrics` gauges agree on one counter.
                process_memory_budget.clone(),
                // ADR-2040: the `--parquet-profiles` credential profiles, or
                // `None`, which leaves every Parquet table unqueryable.
                config.parquet_profiles.clone(),
                ddl_min_grace_ms,
                &sql_spill.inputs,
                // ADR-1702 decision 7: the `logs` and `spans` scans decode on
                // the same read gate the catalog resolve runs on, unless
                // `--sql-scan-decode-inline` keeps it off those two scans.
                cpu_gates.read.clone(),
                scan_decode_inline,
                // ADR-2993 decision 6: the IPCrypt SQL functions derive their
                // keys from the deployment key, and are withheld while a
                // plaintext query audit would record the address argument.
                ravel_sql::IpcryptDeployment::new(
                    config.deployment_key.as_ref().map(|key| Arc::new(**key)),
                    config.audit_pipeline.is_some() && config.audit_text.records_plaintext(),
                ),
                bulk_scan_min_bytes.value,
                first_attempt_partitions.min_partitions,
                Some(config.query_budgets.sql_aggregate_partition_count),
            )?;
            let mut state = state;
            // ADR-5255 decision 12: `--count-index-reads` plans eligible
            // `has_word` counts over the count index. On by default.
            let count_index_reads = config.query_budgets.count_index_reads;
            if count_index_reads {
                let Some(executor) = Arc::get_mut(&mut state.executor) else {
                    anyhow::bail!("SQL executor shared before --count-index-reads was applied");
                };
                executor.set_count_index_reads(true);
            }
            tracing::info!(
                count_index_reads,
                "SQL count-index reads for has_word counts"
            );
            // ADR-3326: `--decoded-cache-max-bytes` above zero installs one
            // process-wide decoded-column cache on the logs fetcher, its
            // entries charged to the process memory budget. Zero builds none.
            let decoded_cache_max_bytes = config.query_budgets.decoded_cache_max_bytes;
            if decoded_cache_max_bytes > 0 {
                let cache = Arc::new(ravel_logseg::decoded_cache::DecodedColumnCache::new(
                    decoded_cache_max_bytes,
                    Some(process_memory_budget.clone()),
                ));
                let limit = process_memory_budget.limit();
                let margin = ravel_logseg::decoded_cache::admission_margin(limit);
                if limit < margin.saturating_mul(2) {
                    tracing::warn!(
                        decoded_cache_max_bytes,
                        memory_budget_bytes = limit,
                        admission_margin_bytes = margin,
                        "the decoded column-block cache keeps its admission margin unreserved, \
                         and this memory budget is below twice that margin: the cache will \
                         admit little or nothing"
                    );
                }
                if decoded_cache_max_bytes.saturating_add(margin) > limit {
                    tracing::warn!(
                        decoded_cache_max_bytes,
                        memory_budget_bytes = limit,
                        admission_margin_bytes = margin,
                        "the decoded column-block cache cannot fill to its cap without eating \
                         into the admission margin: the cap plus the margin exceeds this \
                         memory budget"
                    );
                }
                // A refused reservation from any other consumer evicts unheld
                // entries first, ahead of the catalog's decoded caches
                // (ADR-3326 decision 4, pressure-evictor amendment). The cache
                // is asked for the shortfall plus the admission margin, so
                // reservations other streams make before the refused caller
                // retries do not take the bytes it was freed. An unlimited
                // budget registered no evictor above; the cache installs one
                // here, so its entries still give way when that budget
                // refuses.
                let evictor = match &pressure_evictor {
                    Some(evictor) => Arc::clone(evictor),
                    None => pressure_evictor::PressureEvictor::install(
                        &process_memory_budget,
                        Arc::downgrade(&catalog),
                    )?,
                };
                evictor.attach_decoded_cache(&cache, margin)?;
                let Some(executor) = Arc::get_mut(&mut state.executor) else {
                    anyhow::bail!("SQL executor shared before the decoded cache was installed");
                };
                executor.set_decoded_cache(cache.clone());
                spawn_decoded_cache_sweeper(&cache);
                metrics_state.decoded_cache = Some(cache);
                tracing::info!(
                    decoded_cache_max_bytes,
                    "decoded column-block cache enabled"
                );
            }
            // `build_sql_state` installs `NoopQueryAuditSink` internally;
            // override with the process-wide pipeline (ADR-0062 decision 2b).
            // `mtls_sql_query_state` below is built from `state.clone()` after
            // this, so the mTLS SQL surface (and Flight SQL, which shares this
            // same `state` via `sql_state` further down) inherit it too.
            let state = sql::SqlState {
                audit_sink: audit_sink.clone(),
                ..state
            };
            alert_sql_executor = Some(state.executor.clone());
            sql_query_state = state.clone();
            // The same executor the idle-tenant sweep evicts idle accountants
            // from (ADR-0069 decision 2): built once here, shared, never a
            // second instance with its own per-tenant accounting.
            sweep_sql_executor = Some(state.executor.clone());
            http_router = http_router.merge(sql::router(state.clone()));
            http_router = http_router.merge(traces::router(state.clone()));
            http_router = http_router.merge(tempo::router(state.clone()));
            #[cfg(feature = "esql")]
            {
                http_router = http_router.merge(esql::router(state.clone()));
            }
            // The mTLS listener's SQL route shares the same executor (built
            // once above) rather than calling `build_sql_state` a second
            // time, which would stand up a second `Catalog`/`SqlExecutor`
            // pair with its own per-tenant memory accounting.
            mtls_sql_query_state = config.mtls_listener.as_ref().map(|mtls| sql::SqlState {
                tenant_resolver: mtls.resolver.clone(),
                ..state.clone()
            });
            if let Some(mtls_state) = mtls_sql_query_state.clone() {
                mtls_router = mtls_router.merge(sql::router(mtls_state.clone()));
                #[cfg(feature = "esql")]
                {
                    mtls_router = mtls_router.merge(esql::router(mtls_state.clone()));
                }
                mtls_router = mtls_router.merge(traces::router(mtls_state.clone()));
                mtls_router = mtls_router.merge(tempo::router(mtls_state));
            }
            #[cfg(feature = "flight-sql")]
            {
                sql_state = Some(state);
            }
        }
        // POST /api/v1/analytics (ADR-0028): shares the same QueryEngine as the
        // Prometheus-shaped routes, so its range evaluation is byte-for-byte the
        // one /api/v1/query_range runs. Not feature-gated: the analytics stage
        // links no datafusion, only the pure ravel-analytics crate.
        let analytics_state = analytics::AnalyticsState {
            engine: app_state.engine.clone(),
            tenant_resolver: config.tenant_resolver.clone(),
            clock: Arc::new(SystemClock),
            query_accounting: query_accounting.clone(),
            // Analytics routes through the QueryAuditSink seam (ADR-0062
            // decision 2b): the process-wide AuditPipeline built above.
            audit_sink: audit_sink.clone(),
            // The one shared fleet ceiling: an analytics call is the same range
            // evaluation /api/v1/query_range runs, so it competes for the same
            // permits rather than running outside them.
            query_admission: query_admission.clone(),
        };
        let analytics_state_for_service = analytics_state.clone();
        http_router = http_router.merge(analytics::router(analytics_state));
        let mtls_analytics_state =
            config
                .mtls_listener
                .as_ref()
                .map(|mtls| analytics::AnalyticsState {
                    engine: app_state.engine.clone(),
                    tenant_resolver: mtls.resolver.clone(),
                    clock: Arc::new(SystemClock),
                    query_accounting: query_accounting.clone(),
                    audit_sink: audit_sink.clone(),
                    query_admission: query_admission.clone(),
                });
        if let Some(state) = mtls_analytics_state.clone() {
            mtls_router = mtls_router.merge(analytics::router(state));
        }

        // POST /api/v1/admin/fold (issue #785): the on-demand form of the
        // background fold below, for one tenant and one signal. Sharing the
        // same `Catalog`, the same CLI-derived retention config, and one
        // `folder_id` per process, so an operator call and a scheduled tick
        // are the same operation with different triggers. Authorization is
        // the deployment's tenant resolver, the same credential the query
        // routes above require.
        //
        // The guard is `Mode::mounts_on_demand_fold`, which is what the
        // metrics gate (`ServerConfig::folds_in_process`) also reads. It is
        // implied by the enclosing query-surface block, and it is written out
        // anyway so the predicate is load-bearing here rather than a comment
        // asserting a coupling: narrow it and the route and the metric gate
        // move together. `--disable-fold` does NOT gate it -- the route is
        // how an operator folds a process whose background task is off.
        if config.mode.mounts_on_demand_fold() {
            let on_demand_fold_retention = Arc::new(config.maintain.retention.clone());
            // One coalescing gate for the process, shared by both listeners: a
            // fold triggered on the mTLS listener and one triggered on
            // `--listen-http` for the same (tenant, signal) run once, not twice.
            let on_demand_fold_in_flight = Arc::new(fold_on_demand::FoldInFlight::new());
            let on_demand_fold_state = fold_on_demand::OnDemandFoldState {
                catalog: catalog.clone(),
                // Background class (ADR-0070), matching the scheduled fold below:
                // an on-demand fold runs the identical LIST/GET/PUT sequence over
                // the same objects, so it is the same deferred maintenance
                // traffic and must not share the query hot path's bounds.
                store: stores.fold.clone(),
                tenant_resolver: config.tenant_resolver.clone(),
                clock: Arc::new(SystemClock),
                folder_id: on_demand_folder_id,
                retention: on_demand_fold_retention.clone(),
                in_flight: on_demand_fold_in_flight.clone(),
                fold_interval: config.fold.fold_interval,
                read_gate: Some(cpu_gates.read.clone()),
            };
            http_router = http_router.merge(fold_on_demand::router(on_demand_fold_state));
            if let Some(mtls) = &config.mtls_listener {
                let mtls_fold_state = fold_on_demand::OnDemandFoldState {
                    catalog: catalog.clone(),
                    store: stores.fold.clone(),
                    tenant_resolver: mtls.resolver.clone(),
                    clock: Arc::new(SystemClock),
                    folder_id: on_demand_folder_id,
                    retention: on_demand_fold_retention,
                    in_flight: on_demand_fold_in_flight,
                    fold_interval: config.fold.fold_interval,
                    read_gate: Some(cpu_gates.read.clone()),
                };
                mtls_router = mtls_router.merge(fold_on_demand::router(mtls_fold_state));
            }
        }

        // GET /api/v1/rules and GET /api/v1/alerts (issues #1711, #2665): the
        // alert rules this process loaded and the state its evaluators last
        // published, for the caller's tenant, in the Prometheus API shapes.
        // Mounted here, beside the on-demand fold above, so they are scoped by
        // the same listener resolver every other `/api/v1` route on this
        // router is: the primary listener's `config.tenant_resolver`, and the
        // mTLS listener's own. They serve `config.alerting.rules`, the very map
        // `alerting::spawn` below builds its evaluator tasks from, and
        // `published_alerts`, the handle those tasks publish into. Mounting
        // them inside the query-surface block matches where the evaluator
        // itself runs (`all` and `query` modes); a gateway or maintain process
        // has no evaluator and serves neither route.
        published_alerts = alerting::PublishedAlerts::for_config(&config.alerting);
        let alert_rules_state = alerts_api::AlertRulesState {
            rules: config.alerting.rules.clone(),
            tenant_resolver: config.tenant_resolver.clone(),
            eval_interval: config.alerting.interval,
            published: published_alerts.clone(),
        };
        http_router = http_router.merge(alerts_api::router(alert_rules_state));
        // GET /api/v1/query_diagnostics/{query_id} (ADR-4802 decision 1),
        // scoped by each listener's own resolver like the routes above.
        http_router = http_router.merge(query_diagnostics::router(
            query_diagnostics.clone(),
            config.tenant_resolver.clone(),
        ));
        if let Some(mtls) = &config.mtls_listener {
            let mtls_alert_rules_state = alerts_api::AlertRulesState {
                rules: config.alerting.rules.clone(),
                tenant_resolver: mtls.resolver.clone(),
                eval_interval: config.alerting.interval,
                published: published_alerts.clone(),
            };
            mtls_router = mtls_router.merge(alerts_api::router(mtls_alert_rules_state));
            mtls_router = mtls_router.merge(query_diagnostics::router(
                query_diagnostics.clone(),
                mtls.resolver.clone(),
            ));
        }

        // GET/POST /api/v1/query_exemplars (ADR-0047 decision 4):
        // reads the RSEG EXEMPLARS section back out of the segments a query
        // already matched. Shares the same `Catalog` and object store the
        // PromQL engine uses (so an exemplar query resolves byte-for-byte the
        // snapshot a sample query would) and reuses the engine's budget
        // configuration for its deadline and max_segments ceiling.
        let exemplars_state = exemplars::ExemplarsState::from_engine(
            &app_state.engine,
            catalog.clone(),
            stores.query.clone(),
            config.tenant_resolver.clone(),
            Arc::new(SystemClock),
            get_limiter.clone(),
        )
        .with_query_admission(query_admission.clone())
        .with_query_accounting(query_accounting.clone())
        .with_audit_sink(audit_sink.clone());
        http_router = http_router.merge(exemplars::router(exemplars_state.clone()));
        let mtls_exemplars_state = config.mtls_listener.as_ref().map(|mtls| {
            exemplars::ExemplarsState::from_engine(
                &app_state.engine,
                catalog.clone(),
                stores.query.clone(),
                mtls.resolver.clone(),
                Arc::new(SystemClock),
                get_limiter.clone(),
            )
            .with_query_admission(query_admission.clone())
            .with_query_accounting(query_accounting.clone())
            .with_audit_sink(audit_sink.clone())
        });
        if let Some(state) = mtls_exemplars_state.clone() {
            mtls_router = mtls_router.merge(exemplars::router(state));
        }

        // The one query service layer for this process (ADR-1374 decision 3):
        // the same controls every route mounted above runs its query through,
        // with every query surface this process serves attached to it. Each
        // route's own state builds an equivalent facade per request out of the
        // same `Arc`s, so this instance and theirs share one admission
        // controller, one cost recorder, one usage sink, and one audit sink.
        // Held on `Running::query_service` rather than layered onto the
        // router: an in-process transport that is not an axum route (the MCP
        // adapter, issue #1381) takes it from there instead.
        let query_service = service::QueryService::with_metrics(
            config.tenant_resolver.clone(),
            Arc::new(SystemClock),
            query_admission.clone(),
            query_accounting.clone(),
            audit_sink.clone(),
        )
        .with_engine(app_state.engine.clone())
        .with_analytics(analytics_state_for_service)
        .with_exemplars(exemplars_state);
        #[cfg(feature = "sql")]
        let query_service = query_service.with_sql(sql_query_state);
        // `describe_data` reads the catalog and the metadata cache the routes
        // above serve from, never instances of its own. Both exist in every
        // mode this block runs in; the `None` arm only keeps the two facts
        // from having to agree here.
        #[cfg(feature = "sql")]
        let describe_state =
            metadata_cache
                .as_ref()
                .map(|metadata_cache| service::describe::DescribeState {
                    catalog: catalog.clone(),
                    metadata_cache: metadata_cache.clone(),
                    declared_columns: describe_declared_columns.clone(),
                    max_deadline: app_state.engine.config().deadline,
                });
        #[cfg(feature = "sql")]
        let query_service = match describe_state.clone() {
            Some(state) => query_service.with_describe(state),
            None => query_service,
        };
        // `POST /mcp` (ADR-1374 decision 7), on the same listener and behind
        // the same tenant resolver as the HTTP query routes above. Mounted
        // from the query service just built rather than from a facade of its
        // own, so an MCP tool call and an HTTP query share one admission
        // controller, one cost recorder, one usage sink, and one audit sink.
        // The Ravel Agents routes (ADR-3331 decision 9), under the same
        // predicate `Cli::validate` checks: this block's mode test plus
        // `--agents`. Built before the MCP route, which serves the agents
        // tools through this same router (ADR-3331 decision 10).
        #[cfg(feature = "agents")]
        let agents_router = config.query_budgets.agents.enabled.then(|| {
            agents::router(
                agents_runtime.clone(),
                config.tenant_resolver.clone(),
                audit_sink.clone(),
            )
        });
        #[cfg(feature = "mcp")]
        if config.query_budgets.mcp.enabled {
            #[allow(unused_mut)]
            let mut settings = mcp_settings(&config, app_state.engine.config())?;
            #[cfg(feature = "agents")]
            {
                settings.agents = agents_router.clone();
            }
            http_router = http_router.merge(mcp::router_with_alert_rules(
                query_service.clone(),
                settings,
                config.alerting.rules.clone(),
            )?);
        }
        #[cfg(feature = "agents")]
        if let Some(router) = agents_router {
            http_router = http_router.merge(router);
        }
        query_service_handle = Some(query_service);

        // The mTLS listener gets its own instance. Everything a control needs
        // is shared with the primary one (the same admission controller, cost
        // recorder, usage sink, audit sink, and engine), but the tenant
        // resolver is not: `mtls.resolver` derives the tenant from the peer
        // certificate, and `config.tenant_resolver` from a bearer token. An
        // in-process transport that took the primary listener's instance off an
        // mTLS request would authenticate a certificate-identified caller
        // against the bearer-token resolver, which is the wrong credential and,
        // where both are configured, the wrong tenant.
        if let Some(mtls) = &config.mtls_listener {
            let mtls_query_service = service::QueryService::with_metrics(
                mtls.resolver.clone(),
                Arc::new(SystemClock),
                query_admission.clone(),
                query_accounting.clone(),
                audit_sink.clone(),
            )
            .with_engine(app_state.engine.clone());
            let mtls_query_service = match mtls_analytics_state {
                Some(state) => mtls_query_service.with_analytics(state),
                None => mtls_query_service,
            };
            let mtls_query_service = match mtls_exemplars_state {
                Some(state) => mtls_query_service.with_exemplars(state),
                None => mtls_query_service,
            };
            #[cfg(feature = "sql")]
            let mtls_query_service = match mtls_sql_query_state {
                Some(state) => mtls_query_service.with_sql(state),
                None => mtls_query_service,
            };
            #[cfg(feature = "sql")]
            let mtls_query_service = match describe_state.clone() {
                Some(state) => mtls_query_service.with_describe(state),
                None => mtls_query_service,
            };
            // The mTLS listener's own MCP route, from the instance built just
            // above: a certificate-identified caller must be authenticated by
            // `mtls.resolver`, not by the primary listener's bearer-token
            // resolver.
            #[cfg(feature = "agents")]
            let mtls_agents_router = config.query_budgets.agents.enabled.then(|| {
                agents::router(
                    agents_runtime.clone(),
                    mtls.resolver.clone(),
                    audit_sink.clone(),
                )
            });
            #[cfg(feature = "mcp")]
            if config.query_budgets.mcp.enabled {
                #[allow(unused_mut)]
                let mut settings = mcp_settings(&config, app_state.engine.config())?;
                #[cfg(feature = "agents")]
                {
                    settings.agents = mtls_agents_router.clone();
                }
                mtls_router = mtls_router.merge(mcp::router_with_alert_rules(
                    mtls_query_service.clone(),
                    settings,
                    config.alerting.rules.clone(),
                )?);
            }
            #[cfg(feature = "agents")]
            if let Some(router) = mtls_agents_router {
                mtls_router = mtls_router.merge(router);
            }
            mtls_query_service_handle = Some(mtls_query_service);
        }
        #[cfg(feature = "agents")]
        if config.query_budgets.agents.enabled {
            agents_readiness.mark_mounted();
        }

        // Same `QueryEngine` (and, under the `sql` feature, the same
        // `SqlExecutor`) the routes just mounted serve from.
        alert_tasks = alerting::spawn(
            stores.control.clone(),
            alerting::AlertQueryEngines {
                promql: app_state.engine.clone(),
                #[cfg(feature = "sql")]
                sql: alert_sql_executor,
            },
            Arc::new(SystemClock),
            config.alerting.clone(),
            published_alerts.clone(),
            compat_view.clone(),
            audit_sink.clone(),
        )?;

        if let Some(mtls) = &config.mtls_listener {
            let mut mtls_app_state =
                ravel_query::http::AppState::new(app_state.engine.clone(), mtls.resolver.clone())
                    .with_cost_recorder(query_accounting.clone())
                    .with_usage_sink(query_accounting.clone())
                    .with_query_admission(query_admission.clone())
                    .with_audit_sink(audit_sink.clone())
                    .with_diagnostic_sink(query_diagnostics.clone());
            // Same read-side metadata cache the primary listener serves from
            // (ADR-0085 decision 1): the mTLS `/api/v1/metadata` must serve the
            // same per-tenant record, not fall back to the empty object.
            if let Some(cache) = &metadata_cache {
                mtls_app_state = mtls_app_state.with_metadata_cache(cache.clone());
            }
            mtls_router = mtls_router.merge(ravel_query::http::router(mtls_app_state));
        }
        http_router = http_router.merge(ravel_query::http::router(app_state));

        // ADR-0046 warmup: populate the read cache with each tenant's most
        // recent parts before this process advertises readiness, so the
        // first real query after a restart is not the one paying every
        // cold-fetch cost. A no-op when the cache is disabled (`cache` is
        // `None`); every internal failure degrades to "warmed less than
        // planned," never to a startup failure (see `cache_warm`'s module
        // doc). Uses the same `catalog`/`store`/`cache` handles just
        // attached to the query paths above.
        if let Some(cache) = &cache {
            cache_warm::warm_cache(
                stores.query.clone(),
                catalog.clone(),
                cache.clone(),
                &SystemClock,
                get_limiter.clone(),
                process_memory_budget.clone(),
                cpu_gates.read.clone(),
                cache_warm::LogsMetadataWarm::new(&engine_config, config.cache_max_bytes),
            )
            .await;
        }
    }

    // One set of slice reject counters for the Flight service on every
    // listener (ADR-1689 decision 2), created here so `/metrics` holds the
    // same set. The Flight service below is built exactly when `sql_state` is
    // `Some`, so that is when the counters are rendered.
    #[cfg(feature = "flight-sql")]
    let slice_rejects = ravel_sql::SliceRejectCounters::default();
    #[cfg(feature = "flight-sql")]
    let slice_tls_dials = ravel_sql::SliceTlsDialCounter::default();
    #[cfg(feature = "flight-sql")]
    {
        metrics_state.sql_slice_rejects = sql_state.as_ref().map(|_| slice_rejects.clone());
        metrics_state.sql_slice_tls_dials = sql_state.as_ref().map(|_| slice_tls_dials.clone());
    }

    // Merged after the query-serving block so the exposition can carry that
    // block's audit pipeline. Route order is irrelevant: `/metrics` collides
    // with nothing above.
    http_router = http_router.merge(metrics::router(metrics_state));

    // Fold is scheduled work over the same tenant/signal pairs the maintenance
    // loop walks, so it runs where those pairs are already partitioned:
    // `Mode::Maintain` and `Mode::All` (both sharing the membership below when
    // the maintenance loop runs). A gateway or query process scales on
    // request load, and an extra replica there used to mean another full copy
    // of the fold; it keeps only the on-demand route (ADR-1693 decisions 1
    // to 3). Both share `maintain_worker`, built above.
    //
    // The membership view both loops partition against. The maintenance
    // heartbeat task publishes every registry read here; the fold
    // reads the latest live set at the top of each tick. It starts as this
    // process's solo set, which is also the value it keeps for the whole
    // lifetime of a process that runs no maintenance loop (nothing publishes
    // there) and of a `Mode::All` process on an ephemeral maintain key (no
    // sibling verifies), so that process owns every unit and folds everything
    // (ADR-1693 decision 3).
    let maintain_status = Arc::new(cluster::MaintainStatus::new(
        maintain_worker.solo_live_set(),
    ));

    let fold_tasks = if config.mode.runs_scheduled_fold() {
        // Background class (ADR-0070): fold is deferred maintenance traffic.
        // The fold's retention-frontier reconcile shares the same CLI-derived
        // RetentionConfig the Maintain-mode sweep uses (ADR-0078), so a tenant
        // configured only by --retention-default/--retention-tenant still gets
        // frontier-reconciled even with no durable TenantConfig.retention_ns.
        let fold_retention = Arc::new(config.maintain.retention.clone());
        fold::spawn(
            catalog.clone(),
            stores.fold.clone(),
            &config.fold_tenants,
            config.fold,
            fold_retention,
            maintain_worker.clone(),
            maintain_status.subscribe(),
            maintain_clock.clone(),
            fold_loop_metrics.clone(),
            refold_queue.clone(),
        )?
    } else {
        fold::FoldTasks::none()
    };

    let maintenance_tasks = if let Some(membership) = maintain_membership.clone() {
        let discovery_metrics = tenant_discovery_metrics
            .clone()
            .unwrap_or_else(|| Arc::new(tenant_discovery::TenantDiscoveryMetrics::default()));
        let safety_metrics = maintenance_safety_metrics
            .clone()
            .unwrap_or_else(|| Arc::new(maintain::MaintenanceSafetyMetrics::default()));
        let ownership_metrics = maintenance_ownership_metrics.clone().unwrap_or_else(|| {
            Arc::new(maintain::MaintenanceOwnershipMetrics::new(
                config.maintain.stalled_after_intervals,
            ))
        });
        // The stored `sys/gc` (`config.gc`) horizon is re-asserted here against
        // THIS running sweeper's own `clock_skew_allowance_ns` before the sweep
        // loop is spawned (closing the write-fence gap). A
        // skew-uncovered horizon fails startup fail-closed, before any listener
        // binds, rather than letting the sweeper delete a pinned reader's
        // snapshot.
        maintain::spawn(
            // Background class (ADR-0070): compaction, retention sweep, and
            // audit retention all run under the maintenance handle.
            stores.maintenance.clone(),
            config.fold_tenants.clone(),
            config.maintain.clone(),
            config.gc,
            discovery_metrics,
            safety_metrics,
            ownership_metrics,
            maintain_worker.clone(),
            membership,
            maintain_status.clone(),
            maintain_clock.clone(),
            fold::refold_queue_for_maintain(config.mode, &config.fold, &refold_queue),
        )
        .map_err(|e| match e {
            maintain::SpawnError::GcConfig(e) => {
                anyhow::anyhow!("maintain GC-config skew re-assert failed against sys/gc: {e}")
            }
            other => anyhow::Error::new(other).context("maintain task refused to start"),
        })?
    } else {
        maintain::MaintenanceTasks::none()
    };

    let listener = tokio::net::TcpListener::bind(config.listen_http).await?;
    let http_addr = listener.local_addr()?;
    let (http_shutdown_tx, http_shutdown_rx) = oneshot::channel::<()>();
    let http_task: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
        axum::serve(listen::nodelay(listener), http_router)
            .with_graceful_shutdown(async {
                let _ = http_shutdown_rx.await;
            })
            .await?;
        Ok(())
    });

    // All three OTLP services share one `GatewayState`: they resolve tenants
    // and read write-mode metadata identically, and each dispatches to its own
    // signal's ingest state inside it.
    let otlp_grpc_state = match (
        ingest_router.as_ref(),
        log_ingest_router.as_ref(),
        span_ingest_router.as_ref(),
    ) {
        (Some(router), Some(log_router), Some(span_router)) => Some(gateway_state(
            router,
            log_router,
            span_router,
            config.tenant_resolver.clone(),
            &admission,
            &stores.ingest,
            &recovery,
            &provisioning_writer,
            &ingest_concurrency,
            &ingest_byte_metrics,
            &normalize_reject_metrics,
            &ingest_buffer_budget,
            &metadata_sink,
            &cpu_gates.write,
            ingest_lag.admission_lag_ns,
            config.default_ingest_mode,
            config.strict_flush_policy,
            &ipcrypt,
        )),
        _ => None,
    };
    // Accept gzip-compressed request messages (ADR-0084 decision 2). Not
    // `send_compressed`: response bodies are tiny partial-success records, so
    // compressing them only costs CPU. `max_decoding_message_size` is left at
    // 16 MiB deliberately: tonic 0.14 checks that cap against the compressed
    // frame length AND limits the decompression output to the same value, so a
    // compressed gRPC message's decompressed ceiling is 16 MiB by design (the
    // asymmetry against HTTP's 64 MiB is recorded in the ADR's consequences).
    let metrics_service = otlp_grpc_state.as_ref().map(|state| {
        MetricsServiceServer::new(otlp_grpc::GrpcMetricsService::new(state.clone()))
            .max_decoding_message_size(MAX_DECODED_MESSAGE_BYTES)
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
    });
    let logs_service = otlp_grpc_state.as_ref().map(|state| {
        LogsServiceServer::new(otlp_grpc_logs::GrpcLogsService::new(state.clone()))
            .max_decoding_message_size(MAX_DECODED_MESSAGE_BYTES)
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
    });
    let traces_service = otlp_grpc_state.as_ref().map(|state| {
        TraceServiceServer::new(otlp_grpc_traces::GrpcTraceService::new(state.clone()))
            .max_decoding_message_size(MAX_DECODED_MESSAGE_BYTES)
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
    });

    // OTAP metrics ride the same gRPC listener and share the same
    // `GatewayState` (tenant resolution, ingest router) as the OTLP metrics
    // service. Gated twice: the `otap` cargo feature links the service at all,
    // and `config.otap` (the `--otap` runtime flag) decides whether this
    // process registers it (ADR-0011). When enabled it is `Some` exactly when
    // the OTLP metrics service is, so it never changes whether the listener
    // binds; when the flag is off it is `None` and the service is not added
    // below.
    #[cfg(feature = "otap")]
    let arrow_metrics_service = otlp_grpc_state
        .as_ref()
        .filter(|_| config.otap)
        .map(|state| {
            // Layer 1 (ADR-0051): the wire-message cap applies to every gRPC
            // ingest service, OTAP included. OTAP's per-`ArrowPayload.record`
            // decompression cap (16 MiB) does not bound the whole
            // `BatchArrowRecords` message, which carries a vector of payloads;
            // tonic's own 4 MiB default happens to be stricter today, but the
            // cap must be explicit here rather than relying on that default
            // silently doing our job.
            ArrowMetricsServiceServer::new(otap_grpc::GrpcArrowMetricsService::new(
                state.clone(),
                config.otap_max_decoded_batch_bytes,
            ))
            .max_decoding_message_size(MAX_DECODED_MESSAGE_BYTES)
        });

    // The gRPC listener carries OTLP ingest, so gateway modes always bind it.
    // With `flight-sql` on it also carries Flight SQL, which is a query
    // surface, so a query-only process binds it too.
    // Source the Flight SQL ticket-TTL ceiling from the durable `sys/gc`
    // (ADR-0050 section 4, EC4): `protection_horizon - grace`, not the
    // conservative hardcoded default that predates this object. Validate the
    // sourced ceiling against `sys/gc` (it passes by construction, and stands as
    // the fail-closed guard against a hand-set ceiling), refusing to start on a
    // real violation.
    #[cfg(feature = "flight-sql")]
    let flight_service = {
        let ceiling = gc_config::flight_ceiling(&config.gc);
        gc_config::validate_flight(&config.gc, ceiling)
            .map_err(|e| anyhow::anyhow!("Flight SQL ticket-TTL ceiling violates sys/gc: {e}"))?;
        // ADR-0071: build the coordinator-side distributed scan
        // config from the same live query-worker roster and cost thresholds the
        // PromQL distributed lane installs above, so both lanes gate
        // distribution on identical estimate semantics. Built only when
        // `--distributed-query` is on in a query-serving mode (the same gate the
        // PromQL router uses); `None` otherwise leaves the Flight service running
        // every statement whole-set on this coordinator, byte-identical to the
        // pre-distribution build. The roster resolves per query, so until the
        // first heartbeat fills `distrib_live_workers` the coordinator sees no
        // workers and every statement stays local, which is always correct.
        let distributed = config
            .distrib
            .as_ref()
            .filter(|_| matches!(config.mode, Mode::All | Mode::Query))
            .map(|settings| {
                // The ticket keys come from `--sql-ticket-key-file` (ADR-1689
                // decision 2), so the whole cluster agrees. The self-id cell keeps this coordinator out of its
                // own SQL roster: it reads its own slices locally, so a slice
                // dispatched to itself over Flight is a wasted hop. The cell is
                // filled below, once the gRPC listener has bound and the
                // heartbeat identity exists; the roster resolves per query, so
                // the exclusion takes effect from that point on.
                sql_distrib::distributed_flight_setup(
                    distrib_live_workers.clone(),
                    distrib_self_id.clone(),
                    settings,
                )
            })
            .transpose()?;
        let (distributed, ticket_keys) = match distributed {
            Some((config, keys)) => (Some(config), Some(keys)),
            None => (None, None),
        };
        // ADR-1689 decision 1: slice `DoGet` is served on the dedicated fragment
        // listener (`SliceOnly`) and the public listener refuses slice tickets
        // (`ClientOnly`); the coordinator dials slices over the same pinned-CA
        // TLS configuration the PromQL lane uses. `Some` exactly when
        // `distributed` is.
        let fragment_listener = config
            .distrib
            .as_ref()
            .filter(|_| matches!(config.mode, Mode::All | Mode::Query))
            .map(|settings| &settings.fragment_listener);
        let sql_slice_workers = distributed
            .as_ref()
            .map(|config| Arc::clone(&config.workers));
        let public_mount = flight::FlightMount {
            role: ravel_sql::FlightListenerRole::ClientOnly,
            slice_client_tls: fragment_listener.map(distrib::fragment_client_tls),
            slice_rejects: Some(slice_rejects.clone()),
            slice_tls_dials: Some(slice_tls_dials.clone()),
        };
        // The dedicated listener verifies what this process's coordinator
        // mints, so it holds the same keys.
        let slice_keys = ticket_keys.clone();
        let service = sql_state.as_ref().map(|state| {
            flight::service_on_listener(state, ceiling, distributed, ticket_keys, public_mount)
        });
        let slice_service = match (sql_state.as_ref(), fragment_listener) {
            (Some(state), Some(_)) => {
                let keys = slice_keys.ok_or_else(|| {
                    anyhow::anyhow!(
                        "--fragment-listener serves SQL slices, but this process has no SQL \
                         ticket keys to verify them with"
                    )
                })?;
                Some(flight::service_on_listener(
                    state,
                    ceiling,
                    None,
                    Some(keys),
                    flight::FlightMount {
                        role: ravel_sql::FlightListenerRole::SliceOnly,
                        slice_client_tls: None,
                        slice_rejects: Some(slice_rejects.clone()),
                        slice_tls_dials: None,
                    },
                ))
            }
            _ => None,
        };
        if service.is_some() {
            tracing::info!(
                "Flight SQL registered on the gRPC listener; ad-hoc statements are served, \
                 prepared statements answer UNIMPLEMENTED"
            );
        }
        if slice_service.is_some() {
            tracing::info!(
                "SQL slice fetches are served on the dedicated fragment listener; the public \
                 gRPC listener refuses slice tickets"
            );
        }
        let slice_rejects = service.as_ref().map(|_| slice_rejects);
        let slice_tls_dials = service.as_ref().map(|_| slice_tls_dials);
        (
            service,
            slice_service,
            slice_rejects,
            slice_tls_dials,
            sql_slice_workers,
        )
    };
    #[cfg(feature = "flight-sql")]
    let (
        flight_service,
        sql_slice_service,
        sql_slice_rejects,
        sql_slice_tls_dials,
        sql_slice_workers,
    ) = flight_service;
    // The ADR-0071 fragment `SeriesFetch` service is a
    // cluster-internal query surface: it binds this listener too, so a
    // query-only process with `--distributed-query` on (but no OTLP ingest and
    // no Flight SQL) still stands the listener up to serve fragment fetches. It
    // is only ever added here, never to the mTLS client listener below.
    #[cfg(feature = "flight-sql")]
    let serve_grpc =
        metrics_service.is_some() || flight_service.is_some() || fragment_service.is_some();
    #[cfg(not(feature = "flight-sql"))]
    let serve_grpc = metrics_service.is_some() || fragment_service.is_some();

    let (grpc_addr, grpc_shutdown, grpc_task) = if serve_grpc {
        // every ingest service on this listener charges layer-2
        // byte-rate admission on wire bytes, counted by this layer as tonic's
        // decoder reads them, instead of re-walking the decoded protobuf tree
        // (`Message::encoded_len`) per request. Applies uniformly to every
        // service registered below, unary and streaming alike; the Flight SQL
        // service shares the listener but is a query surface with no
        // byte-rate admission, so the layer is a no-op cost for it (an unread
        // extension).
        //
        // The admission layer takes the process-wide in-flight permit for a
        // unary OTLP export when its head arrives (issue #1705), then
        // authenticates the tenant, so a request over the ceiling is refused
        // RESOURCE_EXHAUSTED, and one without credentials UNAUTHENTICATED,
        // before tonic reads, decompresses or decodes its message; the handler
        // behind it reuses that permit and tenant. A strict export then takes
        // its pending strict-ack permit from `pending_ack_budget`, the one the
        // routers hold, on the same head (issue #2805), and the handler hands
        // that permit to the router's submit. It authenticates the OTAP
        // stream's head the same way, without a permit (OTAP takes one per
        // batch). It leaves every other service on this listener alone, and
        // no HTTP/2 stream cap is derived from the ingest ceiling: that
        // setting is per connection, so it would throttle the Flight SQL and
        // fragment surfaces sharing the listener. It bounds a unary export's
        // message wait by `INGEST_BODY_READ_TIMEOUT`, since the permit is
        // held through it, and claims only the ingest paths registered here.
        let grpc_ingest_services = ingest_admission::GrpcIngestServices {
            otlp: metrics_service.is_some(),
            #[cfg(feature = "otap")]
            otap: arrow_metrics_service.is_some(),
            #[cfg(not(feature = "otap"))]
            otap: false,
        };
        let grpc = tonic::transport::Server::builder()
            .layer(wire_byte_count::WireByteCountLayer)
            .layer(ingest_admission::GrpcIngestAdmissionLayer::new(
                ingest_concurrency.clone(),
                config.tenant_resolver.clone(),
                grpc_ingest_services,
                pending_ack_budget.clone(),
                config.default_ingest_mode,
                config.strict_flush_policy,
            ))
            .add_optional_service(metrics_service)
            .add_optional_service(logs_service)
            .add_optional_service(traces_service);
        #[cfg(feature = "flight-sql")]
        let grpc = grpc.add_optional_service(flight_service);
        #[cfg(feature = "otap")]
        let grpc = grpc.add_optional_service(arrow_metrics_service);
        // ADR-0071 fragment service, capability-guarded inside the handler.
        // Present only when `--distributed-query` is on; absent entirely
        // otherwise, so the service cannot be reached without the flag. This
        // public listener serves Resolve/federation only and rejects Pinned
        // outright (`PublicFederation`, ADR-0071 amendment decision 1); Pinned
        // fetches go to the dedicated `--fragment-listener`.
        let grpc = grpc.add_optional_service(fragment_service.as_ref().map(|s| {
            s.with_role(distrib::FragmentListenerRole::PublicFederation)
                .into_server()
        }));
        let (tx, rx) = oneshot::channel::<()>();
        // Bound here rather than inside `serve_with_shutdown` so the reported
        // address is the one actually bound; with port 0 the configured value
        // says nothing.
        let listener = tokio::net::TcpListener::bind(config.listen_grpc).await?;
        let addr = listener.local_addr()?;
        let task: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            grpc.serve_with_incoming_shutdown(listen::grpc_incoming(listener), async {
                let _ = rx.await;
            })
            .await?;
            Ok(())
        });
        (Some(addr), Some(tx), Some(task))
    } else {
        (None, None, None)
    };

    // The dedicated TLS fragment listener (ADR-0071 amendment decision 1): a
    // fourth listener, bound in a query-serving mode with `--distributed-query`
    // (where `fragment_service` exists), which requires `--fragment-listener`. It terminates TLS in-process (rustls, the same
    // provider the federation client already uses) presenting the operator's
    // `--fragment-tls-cert`/`--fragment-tls-key`, and serves the `SeriesFetch`
    // surface with the `DedicatedFragment` role (Pinned capability-authorized
    // fetches only, Resolve rejected outright) and, in a Flight SQL build, SQL
    // slice `DoGet` in the `SliceOnly` role (ADR-1689 decision 1). The public
    // gRPC listener above was built with `PublicFederation` and `ClientOnly`,
    // so Pinned and slice traffic live here and nowhere else.
    let fragment_dedicated: Option<(
        SocketAddr,
        oneshot::Sender<()>,
        JoinHandle<anyhow::Result<()>>,
    )> = match (
        fragment_service.as_ref(),
        config.distrib.as_ref().map(|s| &s.fragment_listener),
    ) {
        (Some(service), Some(fl)) => {
            let identity = tonic::transport::Identity::from_pem(&fl.tls_cert_pem, &fl.tls_key_pem);
            // Mutual TLS on this listener (issue #1690): the same pinned
            // `--fragment-tls-ca` that coordinators verify this listener
            // against is also the roster of clients it will complete a
            // handshake with, so a peer holding no certificate from that CA is
            // refused at the transport rather than reaching the capability
            // check. The capability remains the authorization; this only
            // narrows who may present one. Per-process certificate identity is
            // still not required, so any certificate the dedicated CA signed
            // means "a fragment worker of this cluster".
            let tls = tonic::transport::ServerTlsConfig::new()
                .identity(identity)
                .client_ca_root(tonic::transport::Certificate::from_pem(&fl.tls_ca_pem));
            let server = tonic::transport::Server::builder()
                .tls_config(tls)
                .map_err(|e| anyhow::anyhow!("failed to configure fragment listener TLS: {e}"))?
                .add_service(
                    service
                        .with_role(distrib::FragmentListenerRole::DedicatedFragment)
                        .into_server(),
                );
            // ADR-1689 decision 1: the Flight service in the `SliceOnly` role,
            // beside `SeriesFetch`. It answers `DoGet` for a slice ticket and
            // refuses every other Flight and Flight SQL method; no other method
            // returns data.
            #[cfg(feature = "flight-sql")]
            let server = server.add_optional_service(sql_slice_service);
            let listener = tokio::net::TcpListener::bind(fl.addr).await?;
            let addr = listener.local_addr()?;
            let (tx, rx) = oneshot::channel::<()>();
            let task: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
                server
                    .serve_with_incoming_shutdown(listen::grpc_incoming(listener), async {
                        let _ = rx.await;
                    })
                    .await?;
                Ok(())
            });
            Some((addr, tx, task))
        }
        _ => None,
    };
    let (fragment_addr, fragment_shutdown, fragment_task) = match fragment_dedicated {
        Some((addr, tx, task)) => (Some(addr), Some(tx), Some(task)),
        None => (None, None, None),
    };

    // ADR-0071 query-worker heartbeat. The fragment endpoint other
    // coordinators dial is the address the dedicated fragment listener
    // actually bound, known only now, so the `QueryWorkers` identity is built here rather than with
    // the coordinator scaffolding above. Its generated UUID is published into
    // the shared `distrib_self_id` cell so the router recognizes self-mapped
    // slices (before this, the cell is empty and every slice runs locally). The
    // heartbeat loop then writes `sys/query/workers/<uuid>` and refreshes the
    // live set on its cadence. Its handle and a shutdown sender live on
    // `Running` (not detached) so graceful shutdown can stop the loop, which
    // overwrites this process's worker record with a drained stamp before
    // returning; a draining process
    // must stop advertising itself to sibling coordinators, not linger in their
    // live set until its stamp ages past the staleness window.
    let mut cluster_query: Option<cluster::QuerySource> = None;
    let query_worker_heartbeat: Option<QueryWorkerHeartbeat> = match (
        distributed.as_ref(),
        fragment_addr,
        query_worker_record_keys,
        distrib_metrics.as_ref(),
    ) {
        (Some(_), Some(fragment_bound), Some(record_keys), Some(metrics)) => {
            // One endpoint, the dedicated TLS fragment listener, which both
            // distributed lanes dial (ADR-0071 amendment decision 1,
            // ADR-1689 decision 1): the PromQL lane's `SeriesFetch` and the
            // SQL lane's slice `DoGet`.
            //
            // It is the address the listener actually bound, unless
            // `--advertise-fragment-endpoint` supplies the host peers reach
            // this process at (issue #1724). Startup already refused a
            // wildcard bind without that flag, so an unadvertised endpoint
            // here is one a sibling can dial. A host-only value keeps the
            // bound port, which is what makes a `:0` test bind work.
            let advertise = config
                .distrib
                .as_ref()
                .and_then(|s| s.advertise_endpoint.as_ref());
            let fragment_endpoint = match advertise {
                Some(advertise) => advertise.fragment_endpoint(fragment_bound),
                None => fragment_bound.to_string(),
            };
            let workers = Arc::new(
                ravel_fleet::query_workers::QueryWorkers::with_defaults(
                    fragment_endpoint,
                    ravel_query::distrib::codec::PROTOCOL_VERSION,
                    record_keys,
                )
                .with_info(process_info.clone(), maintain_worker.started_unix_ns())
                .map_err(refused_info)?
                .with_record_rejects(metrics.query_worker_record_rejects().clone()),
            );
            // Ignore a set() race: `start` sets this exactly once, so the
            // first (only) write wins and any later call is a no-op.
            let _ = distrib_self_id.set(workers.process_id());
            let (registry_tx, registry_rx) =
                tokio::sync::watch::channel(cluster::LastRead::default());
            cluster_query = Some(cluster::QuerySource {
                worker_id: workers.process_id(),
                liveness_window_ns: workers.liveness_window_ns(),
                registry: registry_rx,
            });
            let (hb_shutdown, hb_rx) = oneshot::channel::<()>();
            let handle = distrib::spawn_heartbeat(
                workers,
                stores.control.clone(),
                // The cluster status route ages this loop's stamps on the
                // maintenance clock.
                Arc::new(config.maintain.clock.clone()),
                distrib_live_workers.clone(),
                registry_tx,
                metrics.clone(),
                hb_rx,
            )
            .map_err(|e| anyhow::anyhow!("query-worker heartbeat refused to start: {e}"))?;
            Some(QueryWorkerHeartbeat {
                shutdown: hb_shutdown,
                handle,
            })
        }
        _ => None,
    };

    // The dedicated mTLS listener (ADR-0050 section 1): bound only when
    // `--mtls-listener` was configured, serving `mtls_router` built up above.
    // No gRPC/Flight service is registered on it - Flight SQL and OTLP gRPC
    // keep resolving tenants only through `config.tenant_resolver`, which
    // never contains the mTLS resolver.
    let (mtls_addr, mtls_shutdown, mtls_task) = if let Some(mtls) = &config.mtls_listener {
        let listener = tokio::net::TcpListener::bind(mtls.addr).await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = oneshot::channel::<()>();
        let task: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            axum::serve(listen::nodelay(listener), mtls_router)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await?;
            Ok(())
        });
        (Some(addr), Some(tx), Some(task))
    } else {
        (None, None, None)
    };

    // The admin listener (ADR-5647 decision 1), in every mode. It serves the
    // cluster status route alone, and no other router here mounts that route.
    let (admin_addr, admin_shutdown, admin_task) = if let Some(addr) = admin_listener {
        let router = cluster::router(cluster::ClusterState {
            process: process_info,
            worker: maintain_worker.clone(),
            clock: maintain_clock.clone(),
            maintain: cluster_key_source.map(|key_source| cluster::MaintainSource {
                status: maintain_status.clone(),
                key_source,
            }),
            query: cluster_query,
        });
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        tracing::info!(
            admin = %addr,
            "admin listener bound; {} takes no credential, so anyone who can reach this address \
             can read it",
            cluster::CLUSTER_ROUTE
        );
        let (tx, rx) = oneshot::channel::<()>();
        let task: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            axum::serve(listen::nodelay(listener), router)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await?;
            Ok(())
        });
        (Some(addr), Some(tx), Some(task))
    } else {
        (None, None, None)
    };

    // OIDC readiness gate (ADR-0042 decision 6): when OIDC is enabled, do one
    // blocking JWKS fetch here and refuse to start if it fails, rather than
    // serving with an empty key cache that would reject every OIDC request with
    // no explanation. This is cheap within the existing readiness pattern: one
    // await before `mark_ready`, then the periodic refresh runs in the
    // background. A gateway/query/maintain process alike honors it; the resolver
    // chain is shared across every mode.
    let jwks_refresh_task = match config.oidc_refresh {
        Some(params) => {
            params.cache.refresh(&params.jwks_url).await.map_err(|e| {
                anyhow::anyhow!(
                    "initial JWKS fetch from {} failed; refusing to start: {e}",
                    params.jwks_url
                )
            })?;
            tracing::info!(jwks_url = %params.jwks_url, "OIDC JWKS loaded; starting refresh task");
            tenant::spawn_jwks_refresh(params)?
        }
        None => tenant::JwksRefreshTask::none(),
    };

    // Startup is complete: config was parsed and the capability gate passed
    // before `start` was entered (see `store::build_store`), and both
    // listeners this mode binds are now bound (HTTP above; gRPC just above
    // when the mode serves it). This is the earliest point where every
    // condition in ADR-0034's readiness definition holds, so latch readiness
    // here rather than earlier (which would advertise a half-bound process)
    // or on first request (which would never flip under low traffic).
    readiness.mark_ready();

    // Background store-reachability probe (ADR-0050 section 7, EC7). Spawned in
    // every mode (each builds a store handle), and only now, after the startup
    // latch has fired: readiness is the AND of that latch and this probe's
    // reachability flag, so starting the probe before `mark_ready` could never
    // advertise readiness early, but starting it here keeps the ordering
    // obvious. Its first cycle sleeps a full (jittered) interval before the
    // first GET, so `/readyz` is 200 immediately on startup and only reflects a
    // real outage once the probe has observed one.
    let store_probe_task = store_probe::spawn(stores.control.clone(), config.store_probe_interval)?;

    // Fleet-global admission reconciliation (ADR-0057): one task per process,
    // only in the ingest-serving modes (a query/maintain process runs no
    // admission, so it has nothing to reconcile). Shares the same
    // `AdmissionController` every ingest path enforces against and the same
    // store handle, so the effective caps this task computes are exactly the
    // ones the hot-path checks read. Off the request path entirely, like the
    // fold and probe tasks above.
    let admission_reconcile_task = if matches!(config.mode, Mode::All | Mode::Gateway) {
        admission_reconcile::spawn(
            admission.clone(),
            stores.control.clone(),
            config.admission_reconcile_interval,
            reconcile_cycle_metrics.clone(),
        )?
    } else {
        admission_reconcile::AdmissionReconcileTask::none()
    };

    // Fleet-global query concurrency reconciliation (ADR-0061 decision 2): one
    // task per process, only in the query-serving modes (a gateway/maintain
    // process serves no queries, so it holds no concurrency stock to reconcile).
    // Shares the same `QueryAdmissionController` every query surface gates
    // against and the same store handle, on the same cadence as the ingest
    // reconciliation. Off the request path entirely, like the tasks above; a
    // no-op under an `Unlimited` ceiling.
    let query_admission_reconcile_task = if matches!(config.mode, Mode::All | Mode::Query) {
        query_admission_reconcile::spawn(
            query_admission.clone(),
            stores.control.clone(),
            config.admission_reconcile_interval,
        )?
    } else {
        query_admission_reconcile::QueryAdmissionReconcileTask::none()
    };

    // At-rest integrity scrubber (ADR-0059): one task per process, only where
    // the maintenance loop runs. Scrubbing is background housekeeping over
    // durable objects, the same class as compaction/retention/sweep (which lib
    // gates on `runs_maintenance` just above), and independent of ingest/query traffic. It
    // shares the same store handle and storage-derived tenant restriction the
    // maintenance loop uses, and the scrub metrics instance the `/metrics`
    // state above holds. See scrub.rs's module docs for why its persisted
    // per-shard cursor no longer has a true single writer under ADR-0065's
    // N-replica Maintain role (a benign racing overwrite, not a hazard).
    let scrub_task = match (&maintain_membership, &scrub_metrics) {
        (Some(membership), Some(metrics)) => scrub::spawn(
            // Background class (ADR-0070): at-rest scrubbing is the same
            // deferred class as compaction/retention/sweep.
            stores.maintenance.clone(),
            // The server's own catalog, so a foreign snapshot part the scrub
            // reads is counted where `/metrics` renders it.
            catalog.clone(),
            config.fold_tenants.clone(),
            config.scrub_period,
            config.shard_count,
            metrics.clone(),
            maintain_worker.clone(),
            membership.clone(),
            // A rotation must not outlive the data it verifies (ADR-1686
            // amendment): the tenant's retention window caps the rotation
            // length below --scrub-period when it is shorter.
            Arc::new(config.maintain.retention.clone()),
            // The same clock the maintenance and fold loops read.
            maintain_clock.clone(),
            // Each verified object's full-object hash runs on the read gate.
            ravel_maintain::read_gate::MaintainReadGate::new(cpu_gates.read.clone()),
        )?,
        _ => scrub::ScrubTask::none(),
    };

    // Durable lifecycle refresh loop (ADR-0066 decision 6): refresh the
    // `sys/auth` map on the horizon (and on-miss) so token grants/revocations
    // take effect without a restart, and re-invoke `set_tenant_limits` from each
    // known tenant's durable config record so per-tenant admission overrides do
    // too. The auth half runs in tenant-resolving modes on a keyed bucket (where
    // `durable_auth` is `Some`); the limits half runs in the ingest-serving
    // modes (the only ones that admit). In `Mode::Maintain` both are absent and
    // `spawn` returns a no-op handle -- the lifecycle thaw there is the discovery
    // loop's `discover_and_restrict_by_lifecycle`, not this task.
    let lifecycle_refresh_task = {
        let limits = if matches!(config.mode, Mode::All | Mode::Gateway) {
            Some(lifecycle_refresh::LimitsRefresh {
                admission: admission.clone(),
                defaults: config.limits.defaults,
                tenant_overrides: config.limits.tenants.clone(),
            })
        } else {
            None
        };
        let interval = Duration::from_nanos(
            u64::try_from(ravel_ingest::DEFAULT_LIFECYCLE_REFRESH_INTERVAL_NS)
                .unwrap_or(60_000_000_000),
        );
        lifecycle_refresh::spawn(
            durable_auth.clone(),
            stores.control.clone(),
            limits,
            interval,
        )
    };

    // The metric metadata flush loop (ADR-0085 decision 1), supervised exactly
    // like the lifecycle refresh loop above: one task per process, joined on
    // shutdown after a final flush, and never able to fail an ingest request
    // (every metadata failure is counted and logged inside the sink).
    let metadata_sink_task = metadata_sink_task::spawn(metadata_sink.clone());

    // The watch on the ingest byte budget (ADR-5567 decision 4), where
    // something charges it.
    let ingest_buffer_watch_task = config.mode.holds_ingest_buffer().then(|| {
        ingest_buffer_watch::WatchTask::spawn(
            ingest_buffer_budget.clone(),
            ingest_buffer_peaks,
            ingest_buffer_watch::Routers::new(
                ingest_router.as_ref(),
                log_ingest_router.as_ref(),
                span_ingest_router.as_ref(),
            ),
        )
    });

    // Idle-tenant state eviction sweep (ADR-0069 decision 2): one
    // task per process that evicts re-derivable per-tenant state idle past
    // `--idle-tenant-state-ttl`. The evictor set is built from whatever
    // re-derivable state this mode actually holds: the three generation-view
    // routers (ingest-serving modes only, `Some` together), the catalog's
    // per-tenant caches (built in every mode), and the SQL memory accountants
    // (query-serving modes with the `sql` feature). Admission-controller state
    // is deliberately absent from this list: its caps are correctness-bearing
    // (ADR-0069 decision 2). A zero TTL or an empty list spawns no task.
    let idle_tenant_state_task = {
        let mut evictors: Vec<Arc<dyn idle_tenant_state::IdleTenantEvictor>> = Vec::new();
        if let Some(router) = &ingest_router {
            evictors.push(router.clone());
        }
        if let Some(router) = &log_ingest_router {
            evictors.push(router.clone());
        }
        if let Some(router) = &span_ingest_router {
            evictors.push(router.clone());
        }
        evictors.push(sweep_catalog);
        #[cfg(feature = "sql")]
        if let Some(executor) = sweep_sql_executor {
            evictors.push(executor);
        }
        #[cfg(feature = "sql")]
        if let Some(overlay) = sweep_declared_columns {
            evictors.push(overlay);
        }
        idle_tenant_state::spawn(evictors, config.idle_tenant_state_ttl)
    };

    // Spawned last, so a start that fails registers nothing. The task writes the
    // record; the start does not wait for it.
    let gateway_heartbeat = gateway_writer.map(|writer| {
        gateway_record::GatewayHeartbeat::spawn(
            writer,
            stores.control.clone(),
            maintain_clock.clone(),
        )
    });

    Ok(Running {
        http_addr,
        grpc_addr,
        mtls_addr,
        fragment_addr,
        admin_addr,
        #[cfg(feature = "flight-sql")]
        sql_slice_rejects,
        #[cfg(feature = "flight-sql")]
        sql_slice_tls_dials,
        #[cfg(feature = "flight-sql")]
        sql_slice_workers,
        http_shutdown: http_shutdown_tx,
        http_task,
        grpc_shutdown,
        grpc_task,
        mtls_shutdown,
        mtls_task,
        fragment_shutdown,
        fragment_task,
        admin_shutdown,
        admin_task,
        ingest_router,
        metadata_sink,
        query_accounting,
        #[cfg(any(test, feature = "ingest-hold-test-support"))]
        ingest_hold: ingest_concurrency.ingest_hold_handle(),
        query_service: query_service_handle,
        mtls_query_service: mtls_query_service_handle,
        published_alerts,
        log_ingest_router,
        span_ingest_router,
        fold_tasks,
        maintenance_tasks,
        alert_tasks,
        jwks_refresh_task,
        store_probe_task,
        admission_reconcile_task,
        query_admission_reconcile_task,
        scrub_task,
        lifecycle_refresh_task,
        idle_tenant_state_task,
        metadata_sink_task,
        audit_pipeline: running_audit_pipeline,
        audit_drain_timeout: config
            .audit_pipeline
            .as_ref()
            .map_or(Duration::ZERO, |audit| audit.max_age)
            + AUDIT_DRAIN_GRACE,
        // Clone the readiness handle onto `Running` so `shutdown` can flip it to
        // draining; the `/readyz` route holds the other clone.
        readiness: readiness.clone(),
        shutdown_timeout: config.shutdown_timeout,
        drain_settle_interval: config.drain_settle_interval,
        query_worker_heartbeat,
        gateway_heartbeat,
        runtime_heartbeat_task: None,
        compat_refresh_task,
        compat_view,
        ingest_hold_detector_task,
        ingest_buffer_watch_task,
        shard_actors_joined: Arc::new(AtomicBool::new(false)),
        process_memory_budget,
        #[cfg(feature = "sql")]
        sql_spill_owner,
    })
}

#[cfg(test)]
mod durable_auth_predicate_tests {
    use super::{Mode, durable_auth_enabled};

    #[test]
    fn durable_auth_is_off_in_maintain_mode_and_without_a_key() {
        for (mode, keyed, expected) in [
            (Mode::All, true, true),
            (Mode::Gateway, true, true),
            (Mode::Query, true, true),
            (Mode::Maintain, true, false),
            (Mode::All, false, false),
            (Mode::Gateway, false, false),
            (Mode::Query, false, false),
            (Mode::Maintain, false, false),
        ] {
            assert_eq!(
                durable_auth_enabled(mode, keyed),
                expected,
                "mode {mode:?}, deployment key present: {keyed}"
            );
        }
    }
}

#[cfg(test)]
mod start_catalog_wiring_tests {
    /// ADR-1733 decision 2 reachability: [`start`] must reach its `Catalog`
    /// through [`query::build_catalog_for_server`], the one field mapping a
    /// test can call. Reverting that call site to an inline
    /// `query::build_catalog` call passing `None` for the ceiling type-checks
    /// and leaves every test in this workspace green, because `start` builds a
    /// whole process and no test can call it, and `None` is a value the
    /// parameter accepts. What the claim is about is which function that one
    /// line names, and that is exact.
    ///
    /// Asserted over this file's own source, the way `main.rs` pins its
    /// `ServerConfig` literal. The needles are a path and an open paren, which
    /// rustfmt has no line to break inside, and they are assembled with
    /// `concat!` so this test's own source cannot match itself.
    #[test]
    fn start_builds_its_catalog_through_build_catalog_for_server() {
        const SRC: &str = include_str!("lib.rs");
        let wired = concat!("query::build_catalog_for_", "server(");
        let inline = concat!("query::build_", "catalog(");
        assert_eq!(
            SRC.matches(wired).count(),
            1,
            "start must call query::build_catalog_for_server exactly once"
        );
        assert_eq!(
            SRC.matches(inline).count(),
            0,
            "start must not call query::build_catalog directly: the argument mapping would then \
             live inside start, where no test can reach it"
        );
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod pipeline_ingest_config_tests {
    use ravel_ingest::IngestBudgetRefund;

    use super::*;

    /// A config whose flush settings are resolved from `args` as `main.rs`
    /// does it.
    fn flush_config(args: &[&str]) -> (Cli, ServerConfig) {
        let cli = <Cli as clap::Parser>::try_parse_from(
            ["ravel-server", "--shards", "4"].iter().chain(args),
        )
        .expect("args parse");
        let pair = cli.resolve_flush_concurrency().metrics_and_spans;
        let config = ServerConfig {
            shard_count: cli.shards,
            max_inflight_flushes: pair.max_inflight_flushes,
            max_inflight_flushes_per_tenant: cli.ingest_flush.max_inflight_flushes_per_tenant,
            max_queued_flushes: pair.max_queued_flushes,
            ingest_hold: cli.resolve_ingest_hold(),
            ..startup_test_support::server_config(Mode::All)
        };
        (cli, config)
    }

    /// The permits, queue cap, per-tenant share and hold bound the metrics,
    /// logs and span routers are built and watched with, in that order.
    ///
    /// The share of an unset flag is `ravel_ingest`'s own rule, which
    /// `flush_share_resolves_and_validates` pins there and
    /// `tests/flush_permits_by_signal_e2e.rs` observes on a server. The bound
    /// is the one the detector compares with.
    async fn resolved(config: &ServerConfig) -> [(u32, usize, usize, u64); 3] {
        let store = Arc::new(ravel_object_store::memory::MemoryStore::new());
        let acks = || Arc::new(PendingAckBudget::new(0));
        let configs = [
            metrics_ingest_config(config),
            log_ingest_config(config),
            span_ingest_config(config),
        ];
        let metrics = Arc::new(IngestRouter::new(
            configs[0],
            store.clone(),
            Signal::Metrics,
            Arc::new(SystemClock),
            acks(),
        ));
        let logs = Arc::new(LogIngestRouter::new(
            configs[1],
            store.clone(),
            Arc::new(SystemClock),
            acks(),
        ));
        let spans = Arc::new(SpanIngestRouter::new(
            configs[2],
            store,
            Arc::new(SystemClock),
            acks(),
        ));
        let sample = ingest_hold_sample_source(Some(&metrics), Some(&logs), Some(&spans), config)();
        let permits = [
            metrics.flush_permits(),
            logs.flush_permits(),
            spans.flush_permits(),
        ];
        drain_router(Some(metrics), "metrics").await;
        drain_router(Some(logs), "log").await;
        drain_router(Some(spans), "span").await;
        std::array::from_fn(|i| {
            configs[i].validate().expect("a valid router config");
            (
                permits[i],
                configs[i].max_queued_flushes,
                configs[i]
                    .max_inflight_flushes_per_tenant
                    .unwrap_or((permits[i] as usize - 1).max(1)),
                ingest_hold::queued_flush_bound(
                    config.ingest_hold.queued_flushes,
                    sample.routers[i].cap,
                ),
            )
        })
    }

    /// Each router's permits, queue cap, per-tenant share and hold bound at
    /// four shards (ADR-5567 decision 2). The warnings of these rows are in
    /// `tests/ingest_settings_startup_log.rs`.
    #[tokio::test]
    async fn flush_permits_resolve_per_signal() {
        use config::FlushPermitsSource::{Default, Flag, FlagLogs};

        const TODAY: (u32, usize, usize, u64) = (8, 8, 7, 32);
        for (args, logs, others, sources) in [
            (&[][..], TODAY, TODAY, (Default, Default)),
            (
                &["--max-inflight-flushes", "12"],
                (12, 12, 11, 48),
                (12, 12, 11, 48),
                (Flag, Flag),
            ),
            (
                &["--max-inflight-flushes-logs", "16"],
                (16, 16, 15, 64),
                TODAY,
                (FlagLogs, Default),
            ),
            (
                &[
                    "--max-inflight-flushes",
                    "12",
                    "--max-inflight-flushes-logs",
                    "16",
                ],
                (16, 16, 15, 64),
                (12, 12, 11, 48),
                (FlagLogs, Flag),
            ),
            (
                &["--max-inflight-flushes-logs", "4"],
                (4, 8, 3, 32),
                TODAY,
                (FlagLogs, Default),
            ),
            (
                &[
                    "--max-inflight-flushes-logs",
                    "16",
                    "--ingest-hold-queued-flushes",
                    "32",
                ],
                (16, 16, 15, 32),
                TODAY,
                (FlagLogs, Default),
            ),
            (
                &[
                    "--max-inflight-flushes-logs",
                    "16",
                    "--max-queued-flushes",
                    "24",
                    "--ingest-hold-queued-flushes",
                    "64",
                ],
                (16, 24, 15, 64),
                (8, 24, 7, 64),
                (FlagLogs, Default),
            ),
            (
                &[
                    "--max-inflight-flushes-logs",
                    "16",
                    "--ingest-hold-queued-flushes",
                    "64",
                ],
                (16, 16, 15, 64),
                (8, 8, 7, 64),
                (FlagLogs, Default),
            ),
            (
                &[
                    "--max-inflight-flushes-logs",
                    "16",
                    "--max-inflight-flushes-per-tenant",
                    "8",
                ],
                (16, 16, 8, 64),
                (8, 8, 8, 32),
                (FlagLogs, Default),
            ),
        ] {
            let (cli, config) = flush_config(args);
            cli.validate()
                .unwrap_or_else(|err| panic!("{args:?}: {err}"));
            assert_eq!(resolved(&config).await, [others, logs, others], "{args:?}");
            let flushes = cli.resolve_flush_concurrency();
            assert_eq!(
                (
                    flushes.logs.permits_source,
                    flushes.metrics_and_spans.permits_source
                ),
                sources,
                "{args:?}"
            );
        }
    }

    /// A share above the smallest permit count of the three routers is
    /// refused, whichever router has it, and the refusal names that router.
    #[test]
    fn a_share_above_any_routers_permits_is_refused() {
        for (logs_permits, share, named) in [
            (
                "16",
                "9",
                "metrics has 8 (the default), spans has 8 (the default).",
            ),
            ("4", "5", "logs has 4 (--max-inflight-flushes-logs '4')."),
        ] {
            let (cli, _) = flush_config(&[
                "--max-inflight-flushes-logs",
                logs_permits,
                "--max-inflight-flushes-per-tenant",
                share,
            ]);
            let err = cli.validate().expect_err("refused").to_string();
            assert!(
                err.contains(&format!(
                    "--max-inflight-flushes-per-tenant '{share}' applies to every ingest router"
                )) && err.contains(&format!("flush permits per shard of: {named}")),
                "{err}"
            );
        }
    }

    /// `ServerConfig::emit_declared_stat_aggregates` reaches the logs
    /// pipeline's `IngestConfig` and no other: the metrics and spans routers
    /// write no declared-column stamp and keep the ingest default whatever the
    /// flag says. A library caller's config (the shared test support, which
    /// emits as every literal does) emits.
    #[test]
    fn only_the_logs_pipeline_takes_the_declared_stat_aggregates_switch() {
        let emitting = startup_test_support::server_config(Mode::All);
        assert!(emitting.emit_declared_stat_aggregates);
        assert!(IngestConfig::default().emit_declared_stat_aggregates);
        let withholding = ServerConfig {
            emit_declared_stat_aggregates: false,
            ..startup_test_support::server_config(Mode::All)
        };
        assert!(log_ingest_config(&emitting).emit_declared_stat_aggregates);
        assert!(!log_ingest_config(&withholding).emit_declared_stat_aggregates);
        for config in [&emitting, &withholding] {
            assert!(metrics_ingest_config(config).emit_declared_stat_aggregates);
            assert!(span_ingest_config(config).emit_declared_stat_aggregates);
        }
    }

    /// `--flush-put-retry-max-attempts` reaches the `IngestConfig` of all three
    /// pipelines, and unset it leaves each with no count limit.
    #[test]
    fn every_pipeline_takes_the_flush_put_retry_count() {
        for (args, expected) in [
            (&["ravel-server"][..], u32::MAX),
            (
                &["ravel-server", "--flush-put-retry-max-attempts", "4"][..],
                4,
            ),
        ] {
            let config = ServerConfig {
                ingest_hold: <Cli as clap::Parser>::try_parse_from(args)
                    .expect("args parse")
                    .resolve_ingest_hold(),
                ..startup_test_support::server_config(Mode::All)
            };
            for (signal, ingest) in [
                ("metrics", metrics_ingest_config(&config)),
                ("logs", log_ingest_config(&config)),
                ("spans", span_ingest_config(&config)),
            ] {
                assert_eq!(ingest.put_retry_max_attempts, expected, "{signal}");
            }
        }
    }

    /// `--ingest-budget-refund` reaches the `IngestConfig` of all three
    /// pipelines, unset it leaves each on the refund by request, and the
    /// parser refuses any other value.
    #[test]
    fn ingest_budget_refund_flag_sets_all_three_routers() {
        let parse = |value: Option<&str>| {
            let flag = value.map(|value| format!("--ingest-budget-refund={value}"));
            <Cli as clap::Parser>::try_parse_from(
                std::iter::once("ravel-server".to_string()).chain(flag),
            )
        };
        for (value, expected) in [
            (None, IngestBudgetRefund::Request),
            (Some("request"), IngestBudgetRefund::Request),
            (Some("piece"), IngestBudgetRefund::ShardPiece),
        ] {
            let config = ServerConfig {
                ingest_hold: parse(value).expect("args parse").resolve_ingest_hold(),
                ..startup_test_support::server_config(Mode::All)
            };
            for (signal, ingest) in [
                ("metrics", metrics_ingest_config(&config)),
                ("logs", log_ingest_config(&config)),
                ("spans", span_ingest_config(&config)),
            ] {
                assert_eq!(ingest.budget_refund, expected, "{value:?} on {signal}");
            }
        }
        for value in ["", "shard", "shard-piece", "Piece"] {
            assert!(parse(Some(value)).is_err(), "{value:?} is refused");
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod shutdown_drain_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    /// `join_listeners` awaits every listener and surfaces the FIRST error. A
    /// failing listener at position 0 (where `http_task` always sits) plus a
    /// clean one: both tasks are awaited (each sets its own flag) and the first
    /// error is returned, so one listener erroring never leaves a sibling
    /// unjoined.
    #[tokio::test]
    async fn join_listeners_returns_the_first_listener_error() {
        let first_ran = Arc::new(AtomicBool::new(false));
        let second_ran = Arc::new(AtomicBool::new(false));

        let f = first_ran.clone();
        let failing: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            f.store(true, Ordering::SeqCst);
            Err(anyhow::anyhow!("listener boom"))
        });
        let s = second_ran.clone();
        let ok: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            s.store(true, Ordering::SeqCst);
            Ok(())
        });

        let result = join_listeners(vec![failing, ok]).await;

        assert!(
            first_ran.load(Ordering::SeqCst) && second_ran.load(Ordering::SeqCst),
            "every listener must be awaited even when an earlier one errored"
        );
        let err = result.expect_err("the first listener error must be surfaced");
        assert!(
            err.to_string().contains("listener boom"),
            "the surfaced error must be the listener's, got: {err}"
        );
    }

    /// With no listener error `join_listeners` returns `Ok`.
    #[tokio::test]
    async fn join_listeners_ok_when_all_clean() {
        let ok: JoinHandle<anyhow::Result<()>> = tokio::spawn(async { Ok(()) });
        join_listeners(vec![ok])
            .await
            .expect("clean listeners join Ok");
    }

    /// A listener held open forever (an in-flight request that never completes)
    /// must be abandoned at the join sub-budget, not consume the whole
    /// `--shutdown-timeout`. Virtual time (`start_paused`) makes this exact and
    /// wall-clock-free: the join future never resolves, so the budget timeout is
    /// the only thing that can fire.
    #[tokio::test(start_paused = true)]
    async fn a_pending_listener_is_abandoned_at_the_join_budget() {
        let pending: JoinHandle<anyhow::Result<()>> =
            tokio::spawn(std::future::pending::<anyhow::Result<()>>());
        let budget = listener_join_budget(Duration::from_secs(10));
        let outcome = tokio::time::timeout(budget, join_listeners(vec![pending])).await;
        assert!(
            outcome.is_err(),
            "a never-completing listener must hit the join budget, not block forever"
        );
    }

    /// A request held at the head (ADR-3718) when shutdown starts is answered
    /// within the listener join at the default `--shutdown-timeout`: the
    /// longest accepted `--ingest-hold-max-wait` equals that join budget.
    #[test]
    fn ingest_hold_max_wait_limit_is_the_default_listener_join_budget() {
        assert_eq!(
            config::INGEST_HOLD_MAX_WAIT_LIMIT,
            listener_join_budget(DEFAULT_SHUTDOWN_TIMEOUT)
        );
    }

    /// The listener join sub-budget must be strictly below the whole shutdown
    /// timeout AND leave a positive reserve for the remaining drain steps, so the
    /// listener join can never starve them. This is the numeric relation
    /// [`Running::shutdown`] relies on.
    #[test]
    fn listener_join_budget_is_below_the_shutdown_timeout_with_reserve() {
        for secs in [1u64, 5, 25, 300] {
            let t = Duration::from_secs(secs);
            let budget = listener_join_budget(t);
            assert!(
                budget < t,
                "listener join budget ({budget:?}) must be below the shutdown timeout ({t:?})"
            );
            assert!(
                t - budget > Duration::ZERO,
                "the reserve left for the rest of the drain ({:?}) must be positive",
                t - budget
            );
        }
    }

    /// The joins of the background tasks end one stamp budget before the
    /// drain does, so the drained stamp adds nothing to `--shutdown-timeout`,
    /// and later than the listener sub-budget. A listener abandoned at that
    /// sub-budget leaves them time when the flush before it took less than the
    /// difference.
    #[test]
    fn task_join_budget_leaves_the_stamp_its_budget_inside_the_drain() {
        for timeout in [1, 5, 25, 300].map(Duration::from_secs) {
            let joins = task_join_budget(timeout);
            assert_eq!(joins + heartbeat_stop_budget(timeout), timeout);
            assert!(listener_join_budget(timeout) < joins);
        }
        assert_eq!(
            task_join_budget(DEFAULT_SHUTDOWN_TIMEOUT),
            Duration::from_millis(22_500),
            "the figure docs/architecture.md gives"
        );
    }

    /// `drain_router` calls the router's flush even when another task still
    /// holds a clone of the router, and in that case flushes-but-does-not-join.
    /// Holding a second `Arc` clone live across the call forces the `try_unwrap`
    /// join to fail, which is exactly the "flushed but not joined" branch: the
    /// flush must still have been called (the counter reads 1), the join must
    /// not have (the clone is alive). The fake's flush only bumps a counter, so
    /// this pins that the call happens, not that any record reached a store.
    #[tokio::test]
    async fn drain_router_calls_flush_but_not_join_with_an_outstanding_clone() {
        let flushed = Arc::new(AtomicUsize::new(0));
        let joined = Arc::new(AtomicBool::new(false));
        let router = Arc::new(FakeRouter {
            flushed: flushed.clone(),
            joined: joined.clone(),
        });
        let keep_alive = router.clone();

        drain_router(Some(router), "metrics").await;

        assert_eq!(
            flushed.load(Ordering::SeqCst),
            1,
            "the flush must be called even with an outstanding router clone"
        );
        assert!(
            !joined.load(Ordering::SeqCst),
            "with an outstanding clone the shard actors must be flushed but NOT joined"
        );
        drop(keep_alive);
    }

    /// The sole owner both flushes and joins.
    #[tokio::test]
    async fn drain_router_joins_the_shard_actors_when_sole_owner() {
        let flushed = Arc::new(AtomicUsize::new(0));
        let joined = Arc::new(AtomicBool::new(false));
        let router = Arc::new(FakeRouter {
            flushed: flushed.clone(),
            joined: joined.clone(),
        });

        drain_router(Some(router), "metrics").await;

        assert_eq!(
            flushed.load(Ordering::SeqCst),
            1,
            "the sole owner must flush before joining"
        );
        assert!(
            joined.load(Ordering::SeqCst),
            "the sole owner must join the shard actors"
        );
    }

    /// `None` (a mode that built no such router) is a no-op.
    #[tokio::test]
    async fn drain_router_on_none_is_a_noop() {
        drain_router::<FakeRouter>(None, "metrics").await;
    }

    /// Wiring readiness to the ingest routers must leave each router's reference
    /// count at one, or `drain_router`'s `Arc::try_unwrap` takes the `Err` arm
    /// and that router's shard actors are never joined on a graceful shutdown of
    /// `all` or `gateway` (issue #1299). Covers all three signals (metrics,
    /// logs, spans). Builds the sources through `ingest_health_sources`, the
    /// same call `start` makes, so returning a router clone from it fails here. With
    /// `drain_router_joins_the_shard_actors_when_sole_owner` above proving that
    /// sole ownership selects the join arm, sole ownership is the whole
    /// condition.
    ///
    /// Also pins the reason the metrics handle was chosen over `Arc::downgrade`:
    /// the source still reads after the router is dropped, so a probe racing
    /// shutdown gets the real condemned count rather than a vanished `Weak`.
    #[tokio::test]
    async fn readiness_registration_still_allows_the_shard_actor_join() {
        let store = Arc::new(ravel_object_store::memory::MemoryStore::new());
        let router = Arc::new(IngestRouter::new(
            IngestConfig::default(),
            store.clone(),
            Signal::Metrics,
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));
        let log_router = Arc::new(LogIngestRouter::new(
            IngestConfig::default(),
            store.clone(),
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));
        let span_router = Arc::new(SpanIngestRouter::new(
            IngestConfig::default(),
            store,
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));

        let readiness = health::Readiness::new().with_ingest_health(ingest_health_sources(
            Some(&router),
            Some(&log_router),
            Some(&span_router),
        ));
        readiness.mark_ready();

        assert_eq!(
            Arc::strong_count(&router),
            1,
            "readiness must hold no reference to the metrics ingest router"
        );
        assert_eq!(
            Arc::strong_count(&log_router),
            1,
            "readiness must hold no reference to the log ingest router"
        );
        assert_eq!(
            Arc::strong_count(&span_router),
            1,
            "readiness must hold no reference to the span ingest router"
        );
        assert!(readiness.is_ready(), "no shard condemned yet");

        drain_router(Some(router), "metrics").await;
        drain_router(Some(log_router), "log").await;
        drain_router(Some(span_router), "span").await;

        assert!(
            readiness.is_ready(),
            "the health sources must keep answering after the routers are dropped"
        );
    }

    /// The hold detector's sampler holds no router clone, so `drain_router`
    /// can still join the actors.
    #[tokio::test]
    async fn ingest_hold_sample_source_holds_no_router() {
        let config = startup_test_support::server_config(Mode::All);
        let store = Arc::new(ravel_object_store::memory::MemoryStore::new());
        let router = Arc::new(IngestRouter::new(
            metrics_ingest_config(&config),
            store.clone(),
            Signal::Metrics,
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));
        let log_router = Arc::new(LogIngestRouter::new(
            log_ingest_config(&config),
            store.clone(),
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));
        let span_router = Arc::new(SpanIngestRouter::new(
            span_ingest_config(&config),
            store,
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));

        let sample = ingest_hold_sample_source(
            Some(&router),
            Some(&log_router),
            Some(&span_router),
            &config,
        );
        // One shard, and a config with no logs pair: logs take the shared cap.
        assert_eq!(
            sample(),
            ingest_hold::CongestionSample {
                routers: vec![
                    ingest_hold::RouterQueue {
                        queued_flushes: 0,
                        cap: 8,
                    };
                    3
                ],
                deferred_total: 0,
            }
        );
        assert_eq!(Arc::strong_count(&router), 1);
        assert_eq!(Arc::strong_count(&log_router), 1);
        assert_eq!(Arc::strong_count(&span_router), 1);

        drain_router(Some(router), "metrics").await;
        drain_router(Some(log_router), "log").await;
        drain_router(Some(span_router), "span").await;
    }

    /// A fake [`DrainRouter`] recording that its flush and join ran, so the
    /// `drain_router` contract can be tested without standing up a real ingest
    /// router. Flush counts (not just a bool) so a second flush during a drain
    /// window would be visible.
    struct FakeRouter {
        flushed: Arc<AtomicUsize>,
        joined: Arc<AtomicBool>,
    }

    impl DrainRouter for FakeRouter {
        fn flush_all(&self) -> impl std::future::Future<Output = ()> + Send {
            let flushed = self.flushed.clone();
            async move {
                flushed.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn join_actors(self) -> impl std::future::Future<Output = ()> + Send {
            let joined = self.joined.clone();
            async move {
                joined.store(true, Ordering::SeqCst);
            }
        }
    }

    /// A clean drain with no listener error returns `Ok`.
    #[test]
    fn shutdown_outcome_ok_when_clean() {
        shutdown_outcome(false, true, None, None, Duration::from_secs(25))
            .expect("a clean drain with no listener error is Ok");
    }

    /// A completed drain that captured a listener error surfaces it.
    #[test]
    fn shutdown_outcome_surfaces_a_captured_listener_error() {
        let err = shutdown_outcome(
            false,
            true,
            None,
            Some(anyhow::anyhow!("listener boom")),
            Duration::from_secs(25),
        )
        .expect_err("a captured listener error must be surfaced");
        assert!(err.to_string().contains("listener boom"), "got: {err}");
    }

    /// An error raised INSIDE the drain (today the query-audit pipeline's own
    /// drain) reaches `shutdown`'s return value rather than being swallowed with
    /// the drain's `()`.
    #[test]
    fn shutdown_outcome_surfaces_a_drain_error() {
        let err = shutdown_outcome(
            false,
            true,
            Some(anyhow::anyhow!("audit drain boom")),
            None,
            Duration::from_secs(25),
        )
        .expect_err("an error raised inside the drain must be surfaced");
        assert!(err.to_string().contains("audit drain boom"), "got: {err}");
    }

    /// A drain error outranks a captured listener error, and folds it in as the
    /// returned error's `source()` rather than dropping it.
    ///
    /// The assertions are on the PLAIN `Display` form, which is what `main.rs`
    /// logs with `%err`: the alternate `{:#}` form renders the whole chain and
    /// therefore reads the same whichever way round the two are wrapped, so it
    /// cannot pin which one is the headline.
    #[test]
    fn shutdown_outcome_drain_error_folds_in_the_listener_error() {
        let err = shutdown_outcome(
            false,
            true,
            Some(anyhow::anyhow!("audit drain boom")),
            Some(anyhow::anyhow!("listener boom")),
            Duration::from_secs(25),
        )
        .expect_err("a drain error is an error");
        let headline = err.to_string();
        assert!(
            headline.contains("audit drain boom"),
            "the higher-ranked drain error must BE the logged headline, got: {headline}"
        );
        assert!(
            !headline.contains("listener boom"),
            "the lower-ranked listener error must be the cause, not the headline, got: {headline}"
        );
        assert!(
            headline.contains("a listener also errored"),
            "the headline must still say a listener errored, got: {headline}"
        );
        let chain = format!("{err:#}");
        assert!(
            chain.contains("listener boom"),
            "the captured listener error must stay reachable in the chain, got: {chain}"
        );
    }

    /// An overrun is an ERROR, not a silent `Ok`: this is the branch that makes
    /// `main` exit non-zero instead of printing "shutdown complete" after
    /// dropping work. Reverting it (the old `Err(_) => Ok(())` arm) fails here.
    #[test]
    fn shutdown_outcome_overrun_is_an_error() {
        let err = shutdown_outcome(true, true, None, None, Duration::from_secs(25))
            .expect_err("a drain that overran the timeout must be an error");
        assert!(
            err.to_string().contains("exceeded --shutdown-timeout"),
            "the overrun error must name the timeout it exceeded, got: {err}"
        );
    }

    /// An overrun that fired AFTER the ingest flush completed says the flush
    /// COMPLETED, not that the records were flushed: `flush_completed = true`
    /// records only that `flush_all` returned, which it does on abandonment as
    /// well as on success, so the message must not assert durability. This is
    /// the branch `flush_completed = true` selects.
    #[test]
    fn shutdown_outcome_overrun_after_flush_says_the_flush_completed() {
        let err = shutdown_outcome(true, true, None, None, Duration::from_secs(25))
            .expect_err("an overrun is an error");
        let msg = err.to_string();
        assert!(
            msg.contains("the ingest flush completed but shutdown did not complete cleanly"),
            "an overrun after the flush must report the flush completed, got: {msg}"
        );
        assert!(
            !msg.contains("buffered records were flushed"),
            "the message must NOT assert the records were flushed (durability the flag never \
             proves), got: {msg}"
        );
        assert!(
            !msg.contains("may not be durable"),
            "an overrun after the flush must NOT warn of possible loss, got: {msg}"
        );
    }

    /// An overrun that fired BEFORE the ingest flush completed (an unreachable
    /// store held the flush open past the whole budget) must NOT claim the
    /// records were flushed: nothing is durable, and the operator has to
    /// investigate loss. This is the branch `flush_completed = false` selects,
    /// and it is the defect F1 fixes: the message used to be unconditional.
    #[test]
    fn shutdown_outcome_overrun_before_flush_warns_records_may_not_be_durable() {
        let err = shutdown_outcome(true, false, None, None, Duration::from_secs(25))
            .expect_err("an overrun is an error");
        let msg = err.to_string();
        assert!(
            msg.contains("before the ingest flush completed") && msg.contains("may not be durable"),
            "an overrun during the flush must warn the records may not be durable, got: {msg}"
        );
        assert!(
            !msg.contains("buffered records were flushed"),
            "an overrun during the flush must NOT claim the records were flushed, got: {msg}"
        );
    }

    /// An overrun outranks a captured listener error, and folds it in rather
    /// than dropping it.
    ///
    /// On the PLAIN `Display` form, for the reason
    /// [`shutdown_outcome_drain_error_folds_in_the_listener_error`] gives: this
    /// is the one line `main.rs` logs, and an operator who greps it for the
    /// overrun has to find it there. The `{:#}` form passed with the two errors
    /// wrapped either way round, so it pinned nothing.
    #[test]
    fn shutdown_outcome_overrun_folds_in_the_listener_error() {
        let err = shutdown_outcome(
            true,
            true,
            None,
            Some(anyhow::anyhow!("listener boom")),
            Duration::from_secs(25),
        )
        .expect_err("an overrun is an error");
        let headline = err.to_string();
        assert!(
            headline.contains("exceeded --shutdown-timeout"),
            "the overrun must BE the logged headline, not a demoted cause, got: {headline}"
        );
        assert!(
            !headline.contains("listener boom"),
            "the lower-ranked listener error must be the cause, not the headline, got: {headline}"
        );
        assert!(
            headline.contains("a listener also errored"),
            "the headline must still say a listener errored, got: {headline}"
        );
        let chain = format!("{err:#}");
        assert!(
            chain.contains("listener boom"),
            "the captured listener error must stay reachable in the chain, got: {chain}"
        );
    }

    /// The default shutdown timeout must stay strictly below the Kubernetes
    /// default `terminationGracePeriodSeconds`, so the process finishes draining
    /// and exits on its own before the kubelet escalates SIGTERM to SIGKILL. The
    /// operator half of issue #1291 owns the pod grace period; this pins the
    /// server-side default against the number it must stay under.
    ///
    /// This bounds only the in-`shutdown` path: the heartbeat stop (a tenth of
    /// the budget) plus the `--shutdown-timeout`-bounded drain, 27.5s at the
    /// defaults. It is NOT the whole SIGTERM-to-exit worst case, and the 2.5s of
    /// slack this leaves under the 30s grace period is not free room for the
    /// preStop hook. After `Running::shutdown` returns, `main` flushes the OTLP
    /// trace exporter (`trace_guard.flush`, ADR-0060 decision 7), and that
    /// provider's `shutdown` is hard-capped at 5s in the OpenTelemetry SDK this
    /// workspace pins. With an `--otlp-trace-endpoint` set and the collector
    /// unreachable, that step alone runs the full 5s, so the real worst case
    /// before any preStop hook is 27.5s + 5s = 32.5s -- ABOVE the 30s default
    /// grace period. That overrun costs traces and a clean exit, not buffered
    /// records (the ingest flush already ran inside the drain), and the exporter
    /// step predates this branch, so it is not restructured here. The figure the
    /// operator half of issue #1291 must size `terminationGracePeriodSeconds`
    /// (plus preStop) against is 32.5s at the shipped defaults, not 27.5s.
    #[test]
    fn default_shutdown_timeout_is_below_the_kubernetes_grace_period() {
        assert!(
            DEFAULT_SHUTDOWN_TIMEOUT < K8S_DEFAULT_GRACE_PERIOD,
            "default --shutdown-timeout ({:?}) must be below the Kubernetes default \
             terminationGracePeriodSeconds ({:?}), leaving headroom for preStop and final exit",
            DEFAULT_SHUTDOWN_TIMEOUT,
            K8S_DEFAULT_GRACE_PERIOD,
        );
        // The default settle interval must fit inside the timeout too: the drain
        // budget must not be entirely consumed by the pre-close readiness settle.
        assert!(
            DEFAULT_DRAIN_SETTLE_INTERVAL < DEFAULT_SHUTDOWN_TIMEOUT,
            "the readiness settle interval must be smaller than the drain timeout"
        );
        // The heartbeat stop runs AHEAD of the bounded drain, so what has to
        // stay below the grace period is that pre-drain segment plus
        // `--shutdown-timeout`, not `--shutdown-timeout` alone. `Running::shutdown`
        // runs the heartbeat stop and the readiness settle together under
        // `tokio::join!`, so that segment costs the MAX of the two bounds, not
        // their sum; the `None` (non-distributed) arm pays the settle alone,
        // which is the smaller of the two, so the max is the true worst case.
        let pre_drain =
            heartbeat_stop_budget(DEFAULT_SHUTDOWN_TIMEOUT).max(DEFAULT_DRAIN_SETTLE_INTERVAL);
        let worst_case = DEFAULT_SHUTDOWN_TIMEOUT + pre_drain;
        // Pin the exact figure, not merely that it stays under the grace period:
        // an operator sizes `terminationGracePeriodSeconds` against this number,
        // so the test must fail if any input moves it even while it stays below
        // 30s. 25s drain + max(2.5s heartbeat stop, 0.5s settle) = 27.5s.
        assert_eq!(
            worst_case,
            Duration::from_millis(27_500),
            "the in-shutdown worst case (drain budget plus the pre-drain heartbeat-stop/settle \
             segment) must be exactly 27.5s at the shipped defaults, got {worst_case:?}",
        );
        assert!(
            worst_case < K8S_DEFAULT_GRACE_PERIOD,
            "the pre-drain segment plus --shutdown-timeout ({worst_case:?}) must stay below \
             the Kubernetes default terminationGracePeriodSeconds ({K8S_DEFAULT_GRACE_PERIOD:?})",
        );
        // After `shutdown` returns, `main` flushes the OTLP trace exporter, whose
        // provider shutdown the pinned OpenTelemetry SDK hard-caps at 5s. The full
        // SIGTERM-to-exit worst case is therefore 32.5s, the figure
        // docs/architecture.md tells the operator to size the pod grace period
        // above. Pinned here so that doc figure cannot drift from the code.
        const TRACE_EXPORTER_FLUSH_CAP: Duration = Duration::from_secs(5);
        assert_eq!(
            worst_case + TRACE_EXPORTER_FLUSH_CAP,
            Duration::from_millis(32_500),
            "the documented SIGTERM-to-exit worst case (docs/architecture.md) must be 32.5s, \
             got {:?}",
            worst_case + TRACE_EXPORTER_FLUSH_CAP,
        );
        // `main` drains the diagnostic log queue beside that flush, and gives
        // the drain less than the flush's cap, so it adds nothing to 32.5s.
        // Without a trace endpoint it is the last step: 28.5s.
        let log_drain = diagnostic_log::exit_drain_budget(DEFAULT_SHUTDOWN_TIMEOUT);
        assert!(log_drain < TRACE_EXPORTER_FLUSH_CAP);
        assert_eq!(worst_case + log_drain, Duration::from_millis(28_500));
    }
}

/// End to end inside this crate: a real log or span shard actor killed by a
/// real store fault must turn this process's readiness false (issue #1691).
///
/// The ravel-ingest side pins `router.ready()` and the condemned counter, and
/// `readiness_registration_still_allows_the_shard_actor_join` above pins that
/// `ingest_health_sources` parks no router `Arc`. Neither proves the join
/// between them: a `shards_ready` hardcoded to `true` passes both. These tests
/// drive one write into a poisoned store, let the shard actor die for real, and
/// then read `Readiness` itself, so the whole chain from a dead actor to
/// `/readyz` 503 is covered for the two pipelines that condemn on a first
/// death.
///
/// Time is injected ([`ShardTestClock`]) and the failure is synchronous: the
/// poisoned commit lands a conflicting record and answers `AlreadyExists`,
/// which `publish` classifies as split brain, which panics the shard actor
/// mid-flush, which the write observes as the typed `ShardUnavailable`. No
/// sleep, no timeout band, nothing to tune.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod ingest_readiness_tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use bytes::Bytes;
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_ingest::{
        Clock, IngestConfig, LogIngestRouter, LogWriteError, PendingAckBudget, SpanIngestRouter,
        SpanWriteError, WriteMode, shard_for_span,
    };
    use ravel_logseg::stream_attrs_bytes;
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{
        Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta,
        ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
    };
    use ravel_otlp::logs_normalize::NormalizedLogRecord;
    use ravel_otlp::traces_normalize::NormalizedSpan;
    use ravel_rspan::StatusCode;
    use ravel_types::logstream::{AttrValue, log_stream_id};
    use ravel_types::{Signal, TenantId, shard_for_log};
    use tokio::sync::watch;
    use uuid::Uuid;

    use super::{drain_router, health, ingest_health_sources};

    const BASE_NS: i64 = 1_700_000_000_000_000_000;
    const TENANT: &str = "acme";

    /// Injected clock, the same shape the ravel-ingest router tests use: the
    /// reading only moves when the test moves it, and `sleep` parks on a watch
    /// channel rather than on wall time, so the shard actor's flush tick can
    /// never fire on its own and no assertion here depends on real elapsed
    /// time. These tests never advance it: the flush they need is driven inline
    /// by a strict write at `target_bytes: 1`.
    struct ShardTestClock {
        now_ns: AtomicI64,
        wake_tx: watch::Sender<()>,
    }

    impl ShardTestClock {
        fn new(start_ns: i64) -> Arc<Self> {
            let (wake_tx, _rx) = watch::channel(());
            Arc::new(ShardTestClock {
                now_ns: AtomicI64::new(start_ns),
                wake_tx,
            })
        }
    }

    impl Clock for ShardTestClock {
        fn now_ns(&self) -> i64 {
            self.now_ns.load(Ordering::SeqCst)
        }

        fn sleep(&self, dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            let deadline = self
                .now_ns()
                .saturating_add(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX));
            let mut rx = self.wake_tx.subscribe();
            Box::pin(async move {
                loop {
                    if self.now_ns() >= deadline {
                        return;
                    }
                    if rx.changed().await.is_err() {
                        return;
                    }
                }
            })
        }
    }

    /// Flushes on the first buffered item and never on age, so one strict write
    /// drives a complete flush inline and returns its outcome.
    fn flush_on_first(shard_count: u32) -> IngestConfig {
        IngestConfig {
            shard_count,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(20),
            put_retry_base_delay: Duration::from_millis(1),
            put_retry_max_delay: Duration::from_millis(5),
            ..IngestConfig::default()
        }
    }

    /// Lands a different, structurally valid commit record at the exact key the
    /// first flush targets and then answers `AlreadyExists`, the state
    /// `publish` classifies as split brain, which panics the shard actor.
    /// Replicated here rather than shared with
    /// `crates/ravel-ingest/tests/log_router.rs`: the crate-private
    /// `record_shard_condemned` is what a shared helper would otherwise be
    /// tempted to reach for, and it must stay crate-private to ravel-ingest.
    /// `key_marker` selects the commit keyspace so the poison fires on the
    /// pipeline under test (`/c/` for logs, `/s/c/` for spans).
    struct SplitBrainOnFirstCommit {
        inner: MemoryStore,
        poisoned: AtomicBool,
        key_marker: &'static str,
        signal: Signal,
    }

    impl SplitBrainOnFirstCommit {
        fn new(key_marker: &'static str, signal: Signal) -> Self {
            SplitBrainOnFirstCommit {
                inner: MemoryStore::new(),
                poisoned: AtomicBool::new(false),
                key_marker,
                signal,
            }
        }

        fn conflicting_record(&self) -> Bytes {
            let rec = record::build(NewCommitRecord {
                tenant_hash: TenantId::new(TENANT).hash(),
                signal: self.signal,
                shard: 0,
                writer_id: Uuid::nil(),
                writer_epoch: 1,
                writer_seq: 0,
                object_size: 1,
                content_hash: [0xAA; 32],
                sample_count: 1,
                series_count: 1,
                min_event_ts_ns: 0,
                max_event_ts_ns: 0,
                min_ingest_ts_ns: 0,
                max_ingest_ts_ns: 0,
                segment_format_version: 1,
                created_unix_ns: 0,
                ingest_hour_bucket: 0,
            })
            .expect("valid conflicting record");
            record::encode(&rec)
        }
    }

    #[async_trait]
    impl ObjectStoreBackend for SplitBrainOnFirstCommit {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            if key.contains(self.key_marker) && !self.poisoned.swap(true, Ordering::SeqCst) {
                self.inner
                    .put(key, self.conflicting_record(), PutOptions::default())
                    .await?;
                return Err(StoreError::AlreadyExists);
            }
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            self.inner.get(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            // multipart: false to match the refusing default `put_multipart`
            // this double inherits.
            Capabilities {
                multipart: false,
                ..self.inner.capabilities()
            }
        }
    }

    /// First record (by an incrementing `host` label) whose stream routes to
    /// `want_shard`.
    fn log_record_on_shard(want_shard: u32, shard_count: u32, ts_ns: i64) -> NormalizedLogRecord {
        for i in 0..100_000u32 {
            let host = i.to_string();
            let res: Vec<(String, AttrValue)> = vec![
                (
                    "service.name".to_string(),
                    AttrValue::Str("api".to_string()),
                ),
                ("host".to_string(), AttrValue::Str(host)),
            ];
            let scope_attrs: Vec<(String, AttrValue)> = Vec::new();
            let stream_id = log_stream_id(&res, "scope", "", &scope_attrs);
            if shard_for_log(&stream_id, shard_count) != want_shard {
                continue;
            }
            return NormalizedLogRecord {
                stream_id,
                stream_attrs: stream_attrs_bytes(&res, "scope", "", &scope_attrs).into(),
                ts_ns,
                observed_ts_ns: ts_ns,
                severity_num: 9,
                severity_text: "INFO".to_string(),
                body: "poison".to_string(),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            };
        }
        panic!("no log stream found for shard {want_shard} of {shard_count}");
    }

    /// First span (by an incrementing trace-id prefix) routed to `want_shard`.
    fn span_on_shard(want_shard: u32, shard_count: u32, start_ns: i64) -> NormalizedSpan {
        for i in 0..100_000u32 {
            let mut trace_id = [0u8; 16];
            trace_id[..4].copy_from_slice(&i.to_be_bytes());
            if shard_for_span(&trace_id, shard_count) != want_shard {
                continue;
            }
            return NormalizedSpan {
                trace_id,
                span_id: [1u8; 8],
                parent_span_id: None,
                name: "handle".to_string(),
                start_ts_ns: start_ns,
                end_ts_ns: start_ns + 100,
                status_code: StatusCode::Unset,
                status_message: None,
                attrs: vec![("service.name".to_string(), "checkout".to_string())],
            };
        }
        panic!("no trace id found for shard {want_shard} of {shard_count}");
    }

    /// A real dead log shard makes this process not ready.
    ///
    /// Non-vacuity: make `impl IngestHealth for LogIngestMetrics` in
    /// `health.rs` return `true` and the `ingest_shards_ready` assertion below
    /// fails, because the write still fails and the router still condemns; the
    /// only thing that changes is whether readiness reads it.
    #[tokio::test]
    async fn a_condemned_log_shard_makes_the_process_not_ready() {
        let shard_count = 4;
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(SplitBrainOnFirstCommit::new("/l/c/", Signal::Logs));
        let router = Arc::new(LogIngestRouter::new(
            flush_on_first(shard_count),
            Arc::clone(&store),
            ShardTestClock::new(BASE_NS),
            Arc::new(PendingAckBudget::new(0)),
        ));

        // Built exactly as `start` builds it, from the router's metrics handle.
        let readiness = health::Readiness::new().with_ingest_health(ingest_health_sources(
            None,
            Some(&router),
            None,
        ));
        readiness.mark_ready();
        assert!(
            readiness.is_ready() && readiness.ingest_shards_ready(),
            "ready before any shard dies"
        );

        // One write onto shard 0, whose flush hits the poisoned commit key and
        // panics the actor. The log router never respawns, so this first death
        // condemns the shard.
        let err = router
            .write(
                TenantId::new(TENANT),
                vec![log_record_on_shard(0, shard_count, 1_000)],
                WriteMode::Strict,
                Duration::from_secs(5),
            )
            .await
            .expect_err("the split-brain panic takes the shard actor down mid-flush");
        assert!(
            matches!(err, LogWriteError::ShardUnavailable),
            "the dead shard must surface as the typed ShardUnavailable, got {err}"
        );

        assert!(
            !readiness.ingest_shards_ready(),
            "the condemned log shard must make the ingest readiness source report not-ready"
        );
        assert!(
            !readiness.is_ready(),
            "a condemned log shard must make /readyz answer 503"
        );
        assert!(
            readiness.startup_complete() && !readiness.is_draining(),
            "the ingest condition, not an unset startup latch or a drain, is what dropped readiness"
        );

        drain_router(Some(router), "log").await;
    }

    /// A real dead span shard makes this process not ready.
    ///
    /// Non-vacuity: make `impl IngestHealth for SpanIngestMetrics` in
    /// `health.rs` return `true` and the `ingest_shards_ready` assertion below
    /// fails, for the same reason as the log test above.
    #[tokio::test]
    async fn a_condemned_span_shard_makes_the_process_not_ready() {
        let shard_count = 4;
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(SplitBrainOnFirstCommit::new("/s/c/", Signal::Spans));
        let router = Arc::new(SpanIngestRouter::new(
            flush_on_first(shard_count),
            Arc::clone(&store),
            ShardTestClock::new(BASE_NS),
            Arc::new(PendingAckBudget::new(0)),
        ));

        let readiness = health::Readiness::new().with_ingest_health(ingest_health_sources(
            None,
            None,
            Some(&router),
        ));
        readiness.mark_ready();
        assert!(
            readiness.is_ready() && readiness.ingest_shards_ready(),
            "ready before any shard dies"
        );

        let err = router
            .write(
                TenantId::new(TENANT),
                vec![span_on_shard(0, shard_count, 1_000)],
                WriteMode::Strict,
                Duration::from_secs(5),
            )
            .await
            .expect_err("the split-brain panic takes the shard actor down mid-flush");
        assert!(
            matches!(err, SpanWriteError::ShardUnavailable),
            "the dead shard must surface as the typed ShardUnavailable, got {err}"
        );

        assert!(
            !readiness.ingest_shards_ready(),
            "the condemned span shard must make the ingest readiness source report not-ready"
        );
        assert!(
            !readiness.is_ready(),
            "a condemned span shard must make /readyz answer 503"
        );
        assert!(
            readiness.startup_complete() && !readiness.is_draining(),
            "the ingest condition, not an unset startup latch or a drain, is what dropped readiness"
        );

        drain_router(Some(router), "span").await;
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod startup_test_support {
    use super::*;

    /// A `ServerConfig` for a `mode` process without `--distributed-query`,
    /// bound to ephemeral loopback ports.
    pub(super) fn server_config(mode: Mode) -> ServerConfig {
        ServerConfig {
            emit_declared_stat_aggregates: true,
            mode,
            listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
            listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
            shard_count: 1,
            max_inflight_flushes: 1,
            max_inflight_flushes_per_tenant: None,
            flush_object_backstop_multiple: 4,
            max_queued_flushes: 8,
            adaptive_flush_delay: false,
            max_flush_delay: Duration::from_secs(2),
            max_flush_delay_idle: Duration::from_secs(40),
            min_flush_bytes: 256 * 1024,
            idle_flush_byte_floor: 0,
            tenant_resolver: tenant::build_resolver(std::collections::HashMap::new(), false),
            mtls_listener: None,
            fold_tenants: Vec::new(),
            fold: FoldTaskConfig {
                enabled: false,
                ..FoldTaskConfig::default()
            },
            maintain: MaintenanceTaskConfig {
                worker_record_keys: matches!(mode, Mode::Maintain).then(|| {
                    ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[[0x5C; 32]])
                        .expect("one maintain key")
                }),
                ..MaintenanceTaskConfig::default()
            },
            alerting: AlertEvalConfig::default(),
            oidc_refresh: None,
            otap: false,
            otap_max_decoded_batch_bytes: crate::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
            limits: LimitsConfig::default(),
            metrics_tenant_labels: false,
            deployment_key: None,
            gc: ravel_maintain::GcConfigValues::maintain_defaults(),
            query_deadline: ravel_query::EngineConfig::default().deadline,
            store_probe_interval: store_probe::DEFAULT_STORE_PROBE_INTERVAL,
            admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
            query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
            max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
            query_budgets: config::QueryBudgets::default(),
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
            ingest_concurrency_limit: ingest_concurrency::IngestConcurrencyLimit::Bounded(1024),
            max_pending_strict_acks: 8_192,
            ingest_buffer_budget_limit: ravel_ingest::IngestByteBudgetLimit::Unlimited,
            idle_tenant_state_ttl: Duration::from_secs(3600),
            distrib: None,
            remote_clusters: Vec::new(),
            audit_pipeline: Default::default(),
            audit_text: Default::default(),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            drain_settle_interval: Duration::ZERO,
            max_ingest_lag: DEFAULT_MAX_INGEST_LAG,
            strict_flush_policy: config::StrictFlushPolicy::Aged,
            default_ingest_mode: config::DefaultIngestMode::Buffered,
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod idle_flush_byte_floor_mode_tests {
    use std::sync::Arc;

    use super::*;

    /// A `--mode query` process builds no ingest router, so the per-pipeline
    /// check never sees its config; the floor is still refused, with the same
    /// flags and byte figures a `--mode all` refusal carries.
    #[tokio::test]
    async fn a_query_mode_floor_above_min_flush_bytes_refuses_startup() {
        let mut config = startup_test_support::server_config(Mode::Query);
        config.idle_flush_byte_floor = config.min_flush_bytes + 1;
        let min_flush_bytes = config.min_flush_bytes;
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(ravel_object_store::memory::MemoryStore::new());
        let err = start(
            config,
            store.clone(),
            store,
            Arc::new(StoreMetrics::default()),
            None,
        )
        .await
        .err()
        .expect("a query-mode floor above min_flush_bytes must refuse startup");
        let message = format!("{err:#}");
        assert!(
            message.contains("--idle-flush-byte-floor"),
            "the refusal must name the flag the operator set, got: {message}"
        );
        assert!(
            message.contains("--min-flush-bytes"),
            "the refusal must name the flag the floor is validated against, got: {message}"
        );
        assert!(
            message.contains(&format!("({} bytes)", min_flush_bytes + 1))
                && message.contains(&format!("({min_flush_bytes} bytes)")),
            "the refusal must carry the byte figures that conflict, got: {message}"
        );
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod loop_interval_startup_tests {
    use std::sync::Arc;

    use super::*;

    /// The loop whose interval a case zeroes.
    #[derive(Debug, Clone, Copy)]
    enum Loop {
        Fold,
        Maintain,
        AlertEval,
        JwksRefresh,
        StoreProbe,
        AdmissionReconcile,
        Scrub,
        FoldLag,
    }

    const LOOPS: [Loop; 8] = [
        Loop::Fold,
        Loop::Maintain,
        Loop::AlertEval,
        Loop::JwksRefresh,
        Loop::StoreProbe,
        Loop::AdmissionReconcile,
        Loop::Scrub,
        Loop::FoldLag,
    ];

    /// A config in the mode that spawns `which`, with that loop enabled on a
    /// zero interval and everything else valid. The JWKS URL points at a
    /// closed loopback port: only a refusal before the initial fetch returns
    /// the typed error.
    ///
    /// This module adds no non-zero success case: a started server stamps the
    /// process-global store-probe gauge that `metrics::tests` reads as 0 in
    /// this same binary. The non-zero positives run in their own test binaries.
    fn zero_interval_config(which: Loop) -> ServerConfig {
        let interval = Duration::ZERO;
        let mode = match which {
            Loop::Maintain | Loop::Scrub => Mode::Maintain,
            Loop::FoldLag => Mode::Query,
            Loop::Fold
            | Loop::AlertEval
            | Loop::JwksRefresh
            | Loop::StoreProbe
            | Loop::AdmissionReconcile => Mode::All,
        };
        let mut config = startup_test_support::server_config(mode);
        match which {
            Loop::Fold => {
                config.fold = FoldTaskConfig {
                    enabled: true,
                    fold_interval: interval,
                    ..FoldTaskConfig::default()
                };
            }
            Loop::Maintain => {
                config.maintain.enabled = true;
                config.maintain.interval = interval;
            }
            Loop::AlertEval => {
                config.alerting = AlertEvalConfig {
                    enabled: true,
                    interval,
                    ..AlertEvalConfig::default()
                };
            }
            Loop::JwksRefresh => {
                config.oidc_refresh = Some(tenant::OidcRefreshParams {
                    cache: Arc::new(
                        ravel_query::http::OidcJwksCache::new().expect("OIDC cache builds"),
                    ),
                    jwks_url: "http://127.0.0.1:9/jwks".to_string(),
                    interval,
                });
            }
            Loop::StoreProbe => config.store_probe_interval = interval,
            Loop::AdmissionReconcile => config.admission_reconcile_interval = interval,
            Loop::Scrub => config.scrub_period = interval,
            Loop::FoldLag => config.query_budgets.fold_lag_interval = Some(interval),
        }
        config
    }

    /// True when `err` carries the typed zero-interval refusal for `which`.
    fn is_zero_interval_refusal(which: Loop, err: &anyhow::Error) -> bool {
        match which {
            Loop::Fold => matches!(
                err.downcast_ref::<fold::SpawnError>(),
                Some(fold::SpawnError::ZeroFoldInterval)
            ),
            Loop::Maintain => matches!(
                err.downcast_ref::<maintain::SpawnError>(),
                Some(maintain::SpawnError::ZeroMaintainInterval)
            ),
            Loop::AlertEval => matches!(
                err.downcast_ref::<alerting::SpawnError>(),
                Some(alerting::SpawnError::ZeroEvalInterval)
            ),
            Loop::JwksRefresh => matches!(
                err.downcast_ref::<tenant::JwksRefreshSpawnError>(),
                Some(tenant::JwksRefreshSpawnError::ZeroRefreshInterval)
            ),
            Loop::StoreProbe => matches!(
                err.downcast_ref::<store_probe::SpawnError>(),
                Some(store_probe::SpawnError::ZeroProbeInterval)
            ),
            Loop::AdmissionReconcile => matches!(
                err.downcast_ref::<admission_reconcile::SpawnError>(),
                Some(admission_reconcile::SpawnError::ZeroReconcileInterval)
            ),
            Loop::Scrub => matches!(
                err.downcast_ref::<scrub::SpawnError>(),
                Some(scrub::SpawnError::ZeroScrubPeriod)
            ),
            Loop::FoldLag => matches!(
                err.downcast_ref::<query::FoldLagIntervalError>(),
                Some(query::FoldLagIntervalError::ZeroFoldLagInterval)
            ),
        }
    }

    fn memory_store() -> Arc<dyn ObjectStoreBackend> {
        Arc::new(ravel_object_store::memory::MemoryStore::new())
    }

    /// Each loop's zero interval is refused by [`start_with_heartbeat`] with
    /// that loop's typed error, and the runtime holds exactly the tasks it
    /// held before the call: nothing was spawned ahead of the refusal. The
    /// heartbeat is built but never spawned so the count measures `start`
    /// alone.
    ///
    /// The one call this test pins against is `validate_loop_intervals` in
    /// `start_with_heartbeat`: it refuses every zero interval before anything is
    /// spawned. Flip to watch it fail: delete that call. The fold and
    /// alert-evaluation cases then fail the task-count assertion, because
    /// `Mode::All` spawns the audit pipeline before their own spawn site reaches
    /// its `check_spawnable` refusal; the JWKS case fails the variant assertion,
    /// because the initial JWKS fetch against the closed loopback port errors
    /// before `spawn_jwks_refresh` runs, with no typed error. Not every loop
    /// fails through the task count, so each loop's own spawn-site guard is
    /// pinned separately by the `spawn_refuses_a_zero_*_interval` test in that
    /// loop's module. The fold-lag interval has no spawn site:
    /// `validate_loop_intervals` is the only place that refuses it.
    ///
    /// The config is built before `alive_before` is read, so a config builder
    /// that ever spawned a task could not inflate the baseline and pass this
    /// test falsely.
    #[tokio::test]
    async fn start_with_heartbeat_refuses_each_zero_interval_before_spawning() {
        for which in LOOPS {
            let store = memory_store();
            let config = zero_interval_config(which);
            let metrics = tokio::runtime::Handle::current().metrics();
            let alive_before = metrics.num_alive_tasks();
            let result = start_with_heartbeat(
                config,
                store.clone(),
                store,
                Arc::new(StoreMetrics::default()),
                None,
                health_listener::Heartbeat::new(Arc::new(SystemClock)),
            )
            .await;
            let err = match result {
                Err(err) => err,
                Ok(running) => {
                    running.shutdown().await.expect("server shuts down");
                    panic!("{which:?}: a zero interval must refuse startup");
                }
            };
            assert!(
                is_zero_interval_refusal(which, &err),
                "{which:?}: expected the typed zero-interval refusal, got: {err:#}"
            );
            assert_eq!(
                metrics.num_alive_tasks(),
                alive_before,
                "{which:?}: a refused start must leave no task running"
            );
        }
    }

    /// [`start`] surfaces the same typed refusal as a startup error.
    #[tokio::test]
    async fn start_refuses_each_zero_interval_with_a_typed_error() {
        for which in LOOPS {
            let store = memory_store();
            let result = start(
                zero_interval_config(which),
                store.clone(),
                store,
                Arc::new(StoreMetrics::default()),
                None,
            )
            .await;
            let err = match result {
                Err(err) => err,
                Ok(running) => {
                    running.shutdown().await.expect("server shuts down");
                    panic!("{which:?}: a zero interval must refuse startup");
                }
            };
            assert!(
                is_zero_interval_refusal(which, &err),
                "{which:?}: expected the typed zero-interval refusal, got: {err:#}"
            );
        }
    }

    /// The store-probe, admission-reconcile, scrub and fold-lag refusals
    /// come before [`start`] makes any store request. Every operation on the
    /// store fires a `Timeout` rule without reaching the backend, so an empty
    /// counter snapshot means the store saw no request at all. The `Mode::All`
    /// and `Mode::Query` cases carry a deployment key, so a `start` that
    /// validated after its initial durable-auth refresh would read `sys/auth`
    /// first and leave a `Get` in the counters.
    ///
    /// Flip to watch it fail: move `validate_loop_intervals(&config)?;` in
    /// `start_with_heartbeat` below the initial durable-auth refresh, and the
    /// store-probe case, the first keyed one, fails the counter assertion with
    /// a `Get`. Or delete
    /// `query::check_fold_lag_interval(&config.query_budgets)?;` in
    /// `validate_loop_intervals`, the only place a zero fold-lag interval is
    /// refused, and the fold-lag case starts. The task-count test above is
    /// the one that pins the other three checks ahead of their spawn sites.
    #[tokio::test]
    async fn start_refuses_a_zero_interval_before_any_store_request() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Rule, ScriptedFault};

        for which in [
            Loop::StoreProbe,
            Loop::AdmissionReconcile,
            Loop::Scrub,
            Loop::FoldLag,
        ] {
            let plan = [Op::Put, Op::Get, Op::Head, Op::List, Op::Delete]
                .into_iter()
                .fold(FaultPlan::empty(), |plan, op| {
                    plan.with_rule(Rule::new(op, ScriptedFault::Timeout))
                });
            let faults = Arc::new(FaultStore::new(
                ravel_object_store::memory::MemoryStore::new(),
                plan,
            ));
            let store: Arc<dyn ObjectStoreBackend> = faults.clone();
            let mut config = zero_interval_config(which);
            if matches!(config.mode, Mode::All | Mode::Query) {
                config.deployment_key = Some(Box::new([7u8; 32]));
            }
            let result = start(
                config,
                store.clone(),
                store,
                Arc::new(StoreMetrics::default()),
                None,
            )
            .await;
            let err = match result {
                Err(err) => err,
                Ok(running) => {
                    running.shutdown().await.expect("server shuts down");
                    panic!("{which:?}: a zero interval must refuse startup");
                }
            };
            assert!(
                is_zero_interval_refusal(which, &err),
                "{which:?}: expected the typed zero-interval refusal, got: {err:#}"
            );
            assert!(
                faults.counters_snapshot().is_empty(),
                "{which:?}: a refused start must make no store request, saw: {:?}",
                faults.counters_snapshot()
            );
        }
    }

    /// `start` runs [`crate::config::AgentsConfig::check`]: an agents evidence index
    /// with no slot refuses startup with the typed error.
    #[tokio::test]
    async fn start_refuses_a_zero_agents_evidence_index() {
        let mut config = startup_test_support::server_config(Mode::Query);
        config.query_budgets.agents.max_evidence_effects = 0;
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(ravel_object_store::memory::MemoryStore::new());
        let result = start(
            config,
            store.clone(),
            store,
            Arc::new(StoreMetrics::default()),
            None,
        )
        .await;
        let err = match result {
            Err(err) => err,
            Ok(running) => {
                running.shutdown().await.expect("server shuts down");
                panic!("a zero evidence index must refuse startup");
            }
        };
        assert_eq!(
            err.downcast_ref::<crate::config::AgentsConfigError>(),
            Some(&crate::config::AgentsConfigError::ZeroMaxEvidenceEffects),
            "{err:#}"
        );
    }

    /// A fold, maintain or alert-evaluation loop that is DISABLED but carries
    /// a zero interval is still refused by [`start`] with that loop's variant,
    /// exactly as `Cli::validate` refuses the flag whatever the enabled state.
    /// A disabled fold's interval still feeds the on-demand fold rate gate and
    /// the fold-lag threshold. `check_spawnable` returns `Ok` for a disabled
    /// loop, so only `validate_loop_intervals`' direct zero checks catch this.
    ///
    /// Flip to watch it fail: replace one of those `is_zero()` checks in
    /// `validate_loop_intervals` with that loop's `check_spawnable()?`, and
    /// the matching case starts.
    #[tokio::test]
    async fn start_refuses_a_zero_interval_even_when_its_loop_is_disabled() {
        for which in [Loop::Fold, Loop::Maintain, Loop::AlertEval] {
            let mut config = zero_interval_config(which);
            match which {
                Loop::Fold => config.fold.enabled = false,
                Loop::Maintain => config.maintain.enabled = false,
                Loop::AlertEval => config.alerting.enabled = false,
                Loop::JwksRefresh
                | Loop::StoreProbe
                | Loop::AdmissionReconcile
                | Loop::Scrub
                | Loop::FoldLag => continue,
            }
            let store = memory_store();
            let result = start(
                config,
                store.clone(),
                store,
                Arc::new(StoreMetrics::default()),
                None,
            )
            .await;
            let err = match result {
                Err(err) => err,
                Ok(running) => {
                    running.shutdown().await.expect("server shuts down");
                    panic!("{which:?}: a disabled loop with a zero interval must refuse startup");
                }
            };
            assert!(
                is_zero_interval_refusal(which, &err),
                "{which:?}: expected the typed zero-interval refusal, got: {err:#}"
            );
        }
    }
}
