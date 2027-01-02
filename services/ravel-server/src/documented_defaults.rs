//! The `ravel-server` defaults its clap definition does not state (ADR-5696
//! decisions 1 and 2): how every flag with no clap default behaves when it is
//! omitted, and the named constants a document states that are not a flag
//! default. [`crate::cli_reference`] renders the flag page's Default column and
//! `docs/reference/ravel-server-defaults.tsv` from this list.

use std::sync::LazyLock;

use crate::cli_reference::{DefaultValue, DocumentedDefault, FlagDefault};

/// `$value`'s own path as the source, with `crate` spelled as this crate.
macro_rules! source {
    ($($source:tt)+) => {
        stringify!($($source)+).replace("crate::", concat!(env!("CARGO_CRATE_NAME"), "::"))
    };
}

/// A flag startup resolves to `$value` when it is omitted. The value is read
/// from the expression the source names; the `from` form names the source of a
/// value that needs an adapter.
macro_rules! resolved {
    ($long:literal, $kind:ident, $value:expr) => {
        resolved!($long, $kind, $value, from $value)
    };
    ($long:literal, $kind:ident, $value:expr, from $source:expr) => {
        DocumentedDefault::Flag {
            long: $long,
            default: FlagDefault::Resolved {
                value: DefaultValue::$kind($value),
                source: source!($source),
            },
        }
    };
}

/// A `const:NAME` default, with the same two forms as [`resolved`].
macro_rules! constant {
    ($name:literal, $kind:ident, $value:expr) => {
        constant!($name, $kind, $value, from $value)
    };
    ($name:literal, $kind:ident, $value:expr, from $source:expr) => {
        DocumentedDefault::Constant {
            name: $name,
            value: DefaultValue::$kind($value),
            source: source!($source),
        }
    };
}

/// Flags whose default is computed at run time from the host or from other
/// flags. Each one's help states the rule.
const DERIVED_FLAGS: &[&str] = &[
    "advertise-fragment-endpoint",
    "azure-endpoint",
    "cache-max-bytes",
    "catalog-cache-max-bytes",
    "catalog-record-cache-max-bytes",
    "catalog-record-cache-max-bytes-per-tenant",
    "catalog-resolve-concurrency",
    "column-stats-cache-max-bytes",
    "cpu-gate-read-permits",
    "cpu-gate-write-permits",
    "fetch-concurrency",
    "ingest-hold-queued-flushes",
    "logs-fetch-policy",
    "logs-request-cost-bytes",
    "maintain-l1-part-memory-target-bytes",
    "maintain-level1-workers",
    "maintain-level2-workers",
    "maintain-scatter-group-memory-bytes",
    "maintain-scratch-dir",
    "maintain-scratch-max-bytes",
    "maintain-unit-cpu-low-priority",
    "max-inflight-flushes-logs",
    "max-inflight-flushes-per-tenant",
    "max-s3-requests",
    "memory-budget-bytes",
    "memory-gate-min-available-bytes",
    "memory-gate-purge-available-bytes",
    "promql-fetch-fanout",
    "s3-endpoint",
    "sql-aggregate-partition-count",
    "sql-max-query-bytes",
    "sql-partition-count",
    "sql-tenant-max-bytes",
    "store-get-concurrency",
];

/// Optional flags with no default.
const UNSET_FLAGS: &[&str] = &[
    "admin-listener",
    "advertise-address",
    "agents-projection-endpoint",
    "agents-projection-payload-tenant",
    "alert-rules-file",
    "alert-webhook",
    "alert-webhook-url",
    "alertmanager",
    "alertmanager-url",
    "azure-account",
    "azure-container",
    "cache-bulk-scan-min-bytes",
    "cache-dir",
    "flush-put-retry-max-attempts",
    "fragment-key-file",
    "fragment-listener",
    "fragment-tls-ca",
    "fragment-tls-cert",
    "fragment-tls-key",
    "gcs-bucket",
    "indexed-field-tenant",
    "ingest-budget-refund",
    "ipcrypt-config",
    "limits-file",
    "listen-health",
    "maintain-key-file",
    "maintain-tenant",
    "max-concurrent-queries",
    "mcp-allowed-origins",
    "mtls-listener",
    "mtls-subject-header",
    "oidc-agents-admin-claim",
    "oidc-agents-claim",
    "oidc-agents-worker-claim",
    "oidc-audience",
    "oidc-ddl-claim",
    "oidc-ipcrypt-claim",
    "oidc-issuer",
    "oidc-jwks-url",
    "oidc-subject-claim",
    "otlp-trace-endpoint",
    "parquet-profiles",
    "remote-cluster",
    "retention-default",
    "retention-tenant",
    "s3-access-key",
    "s3-bucket",
    "s3-credentials-file",
    "s3-kms-key",
    "s3-secret-key",
    "s3-session-token",
    "sql-ticket-key-file",
    "tenant-hash-key-file",
    "tenant-kms-config",
    "tenant-token",
    "tenant-token-file",
    "typed-attr-column",
    "typed-attr-column-tenant",
];

static DOCUMENTED_DEFAULTS: LazyLock<Vec<DocumentedDefault>> = LazyLock::new(|| {
    let mut entries = resolved_flags();
    entries.extend(DERIVED_FLAGS.iter().map(|long| DocumentedDefault::Flag {
        long,
        default: FlagDefault::Derived,
    }));
    entries.extend(UNSET_FLAGS.iter().map(|long| DocumentedDefault::Flag {
        long,
        default: FlagDefault::Unset,
    }));
    entries.extend(named_constants());
    entries
});

/// Every `ravel-server` default clap does not state: one entry per flag that
/// has no clap default and is neither a switch nor required, then the named
/// constants.
pub fn documented_defaults() -> &'static [DocumentedDefault] {
    &DOCUMENTED_DEFAULTS
}

fn resolved_flags() -> Vec<DocumentedDefault> {
    vec![
        resolved!(
            "admission-reconcile-interval",
            duration,
            ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL
        ),
        resolved!(
            "alert-retention",
            duration_ns,
            ravel_maintain::config::DEFAULT_ALERT_RETENTION_NS
        ),
        resolved!(
            "audit-max-age",
            duration,
            ravel_maintain::config::DEFAULT_AUDIT_MAX_AGE
        ),
        resolved!(
            "audit-max-batch",
            count,
            ravel_maintain::config::DEFAULT_AUDIT_MAX_BATCH
        ),
        resolved!(
            "audit-retention",
            duration_ns,
            ravel_maintain::config::DEFAULT_AUDIT_RETENTION_NS
        ),
        resolved!(
            "fold-lag-interval-secs",
            duration,
            crate::fold::DEFAULT_FOLD_INTERVAL
        ),
        resolved!(
            "gc-grace",
            duration_ns,
            ravel_maintain::config::DEFAULT_GRACE_NS
        ),
        resolved!(
            "gc-max-flush-lifetime",
            duration_ns,
            ravel_maintain::config::DEFAULT_MAX_FLUSH_LIFETIME_NS
        ),
        resolved!(
            "gc-max-query-duration",
            duration,
            crate::config::DERIVED_QUERY_DEADLINE
        ),
        resolved!(
            "gc-protection-horizon",
            duration_ns,
            ravel_maintain::config::DEFAULT_PROTECTION_HORIZON_NS
        ),
        resolved!("gcs-endpoint", text, ravel_object_store::gcs::GCS_BASE_URL),
        resolved!(
            "idle-tenant-state-ttl",
            duration,
            crate::idle_tenant_state::DEFAULT_IDLE_TENANT_STATE_TTL
        ),
        resolved!(
            "indexed-field",
            text,
            crate::postings_config::DEFAULT_INDEXED_FIELDS.join(", "),
            from crate::postings_config::DEFAULT_INDEXED_FIELDS
        ),
        resolved!(
            "logs-block-range-threshold",
            bytes,
            crate::config::DEFAULT_LOGS_BLOCK_RANGE_THRESHOLD
        ),
        resolved!(
            "maintain-claim-lease",
            duration,
            ravel_maintain::config::DEFAULT_CLAIM_LEASE_DURATION
        ),
        resolved!(
            "maintain-claim-min-input-bytes",
            bytes,
            ravel_maintain::config::DEFAULT_CLAIM_MIN_INPUT_BYTES
        ),
        resolved!(
            "maintain-compaction-zstd-level",
            count,
            ravel_maintain::config::DEFAULT_RLOG_ZSTD_LEVEL
        ),
        resolved!(
            "maintain-interior-reverify",
            duration_ns,
            ravel_maintain::config::DEFAULT_INTERIOR_REVERIFY_NS
        ),
        resolved!(
            "maintain-metadata-read-concurrency",
            count,
            crate::config::DEFAULT_MAINTAIN_METADATA_READ_CONCURRENCY
        ),
        resolved!(
            "maintain-run-block-records",
            count,
            ravel_maintain::CompactorConfig::default().rlog_run_block_target_records
        ),
        resolved!(
            "max-flush-delay",
            duration,
            ravel_ingest::IngestConfig::default().max_flush_delay
        ),
        resolved!(
            "max-flush-delay-idle",
            duration,
            ravel_ingest::IngestConfig::default().max_flush_delay_idle
        ),
        resolved!(
            "max-inflight-flushes",
            count,
            crate::config::DEFAULT_MAX_INFLIGHT_FLUSHES
        ),
        resolved!("max-ingest-lag", duration, crate::DEFAULT_MAX_INGEST_LAG),
        resolved!("max-samples", count, ravel_query::DEFAULT_MAX_SAMPLES),
        resolved!("max-segments", count, crate::config::DERIVED_MAX_SEGMENTS),
        resolved!("max-series", count, ravel_query::DEFAULT_MAX_SERIES),
        resolved!(
            "min-flush-bytes",
            bytes,
            ravel_ingest::IngestConfig::default().min_flush_bytes
        ),
        resolved!("mtls-header", text, crate::config::DEFAULT_MTLS_HEADER),
        resolved!(
            "oidc-tenant-claim",
            text,
            crate::config::DEFAULT_OIDC_TENANT_CLAIM
        ),
        resolved!(
            "remote-cluster-soft-timeout",
            duration,
            ravel_query::distrib::DEFAULT_REMOTE_SOFT_TIMEOUT
        ),
        resolved!(
            "s3-instance-metadata-endpoint",
            text,
            ravel_object_store::s3::DEFAULT_IMDS_ENDPOINT
        ),
        resolved!("s3-region", text, crate::config::DEFAULT_S3_REGION),
        resolved!("scrub-period", duration, crate::scrub::DEFAULT_SCRUB_PERIOD),
        resolved!(
            "shutdown-timeout",
            duration,
            crate::DEFAULT_SHUTDOWN_TIMEOUT
        ),
        resolved!(
            "store-cost-profile",
            text,
            ravel_types::cost_profile::StoreCostProfile::reference().name
        ),
        resolved!(
            "store-probe-interval",
            duration,
            crate::store_probe::DEFAULT_STORE_PROBE_INTERVAL
        ),
    ]
}

/// The `const:` rows, in one group per crate family.
fn named_constants() -> Vec<DocumentedDefault> {
    [
        shared_constants(),
        catalog_constants(),
        ingest_constants(),
        otlp_constants(),
        maintain_constants(),
        query_constants(),
        store_constants(),
    ]
    .concat()
}

fn catalog_constants() -> Vec<DocumentedDefault> {
    vec![
        constant!(
            "catalog.flush_bound_slack_hours",
            count,
            ravel_catalog::FLUSH_BOUND_SLACK_HOURS
        ),
        constant!(
            "catalog.head_cache_capacity",
            count,
            ravel_catalog::DEFAULT_HEAD_CACHE_CAPACITY
        ),
        constant!(
            "catalog.head_cache_ttl",
            duration_ns,
            ravel_catalog::DEFAULT_HEAD_CACHE_TTL_NS
        ),
        constant!(
            "catalog.max_list_requests",
            count,
            ravel_catalog::DEFAULT_MAX_CATALOG_LIST_REQUESTS
        ),
        constant!(
            "catalog.prefix_list_crossover_requests",
            count,
            ravel_catalog::DEFAULT_PREFIX_LIST_CROSSOVER_REQUESTS
        ),
        constant!(
            "catalog.resolve_prefix_concurrency",
            count,
            ravel_catalog::DEFAULT_RESOLVE_PREFIX_CONCURRENCY
        ),
        constant!(
            "compat.refresh_interval",
            duration,
            ravel_catalog::DEFAULT_COMPAT_REFRESH_INTERVAL
        ),
        constant!(
            "fold.bucket_concurrency",
            count,
            ravel_catalog::CatalogConfig::default().fold_bucket_concurrency
        ),
        constant!(
            "fold.frontier_reconcile_max_hours",
            count,
            ravel_catalog::DEFAULT_FRONTIER_RECONCILE_MAX_HOURS
        ),
        constant!(
            "fold.metrics_label_index_max_ratio",
            RatioPpm,
            i128::from(ravel_catalog::DEFAULT_METRICS_LABEL_INDEX_MAX_RATIO_PPM),
            from ravel_catalog::DEFAULT_METRICS_LABEL_INDEX_MAX_RATIO_PPM
        ),
    ]
}

fn ingest_constants() -> Vec<DocumentedDefault> {
    vec![
        constant!(
            "admission.ingest_byte_burst",
            bytes,
            ravel_ingest::AdmissionLimits::DEFAULT_INGEST_BYTE_BURST
        ),
        constant!(
            "admission.ingest_bytes_per_second",
            bytes,
            ravel_ingest::AdmissionLimits::DEFAULT_INGEST_BYTES_PER_SEC
        ),
        constant!(
            "admission.max_active_series",
            count,
            ravel_ingest::AdmissionLimits::DEFAULT_MAX_ACTIVE_SERIES
        ),
        constant!(
            "admission.max_active_streams",
            count,
            ravel_ingest::AdmissionLimits::DEFAULT_MAX_ACTIVE_STREAMS
        ),
        constant!(
            "admission.series_creation_burst",
            count,
            ravel_ingest::AdmissionLimits::DEFAULT_SERIES_CREATION_BURST
        ),
        constant!(
            "admission.series_creation_per_second",
            count,
            ravel_ingest::AdmissionLimits::DEFAULT_SERIES_CREATION_RATE_PER_SEC
        ),
        constant!(
            "ingest.channel_depth",
            count,
            ravel_ingest::IngestConfig::default().channel_depth
        ),
        constant!(
            "ingest.flush_tick",
            duration,
            ravel_ingest::IngestConfig::default().flush_tick
        ),
        constant!(
            "ingest.max_request_body_bytes",
            bytes,
            crate::ingest_decode::MAX_REQUEST_BODY_BYTES
        ),
        constant!(
            "ingest.provisioning_refresh_interval",
            duration_ns,
            ravel_ingest::DEFAULT_REFRESH_INTERVAL_NS
        ),
        constant!(
            "ingest.put_retry_max_attempts",
            count,
            ravel_ingest::IngestConfig::default().put_retry_max_attempts
        ),
        constant!(
            "ingest.strict_visibility_reserve",
            duration_ns,
            ravel_ingest::STRICT_VISIBILITY_RESERVE_NS
        ),
        constant!(
            "ingest.target_bytes",
            bytes,
            ravel_ingest::IngestConfig::default().target_bytes
        ),
        constant!(
            "ipcrypt.policy_epoch",
            count,
            ravel_ipcrypt::policy::DEFAULT_POLICY_EPOCH
        ),
        constant!(
            "otap.max_decoded_batch_bytes",
            bytes,
            crate::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES
        ),
    ]
}

fn otlp_constants() -> Vec<DocumentedDefault> {
    vec![
        constant!(
            "otlp.max_resolved_label_bytes_per_request",
            bytes,
            ravel_otlp::limits::DEFAULT_MAX_RESOLVED_LABEL_BYTES_PER_REQUEST
        ),
        constant!(
            "otlp_logs.max_attribute_key_len",
            bytes,
            ravel_otlp::LogIngestLimits::default().max_attribute_key_len
        ),
        constant!(
            "otlp_logs.max_attribute_value_len",
            bytes,
            ravel_otlp::LogIngestLimits::default().max_attribute_value_len
        ),
        constant!(
            "otlp_logs.max_attributes_per_record",
            count,
            ravel_otlp::LogIngestLimits::default().max_attributes_per_record
        ),
        constant!(
            "otlp_logs.max_body_len",
            bytes,
            ravel_otlp::LogIngestLimits::default().max_body_len
        ),
        constant!(
            "otlp_logs.max_records_per_request",
            count,
            ravel_otlp::LogIngestLimits::default().max_records_per_request
        ),
        constant!(
            "otlp_logs.max_resource_attributes",
            count,
            ravel_otlp::LogIngestLimits::default().max_resource_attributes
        ),
        constant!(
            "otlp_logs.max_scope_attributes",
            count,
            ravel_otlp::LogIngestLimits::default().max_scope_attributes
        ),
        constant!(
            "otlp_metrics.max_attributes_per_point",
            count,
            ravel_otlp::IngestLimits::default().max_attributes_per_point
        ),
        constant!(
            "otlp_metrics.max_data_points_per_request",
            count,
            ravel_otlp::IngestLimits::default().max_data_points_per_request
        ),
        constant!(
            "otlp_metrics.max_future_skew",
            duration_ns,
            ravel_otlp::IngestLimits::default().max_future_skew_ns
        ),
        constant!(
            "otlp_metrics.max_histogram_buckets",
            count,
            ravel_otlp::IngestLimits::default().max_histogram_buckets
        ),
        constant!(
            "otlp_metrics.max_label_name_len",
            bytes,
            ravel_otlp::IngestLimits::default().max_label_name_len
        ),
        constant!(
            "otlp_metrics.max_label_value_len",
            bytes,
            ravel_otlp::IngestLimits::default().max_label_value_len
        ),
        constant!(
            "otlp_metrics.max_metric_name_len",
            bytes,
            ravel_otlp::IngestLimits::default().max_metric_name_len
        ),
        constant!(
            "otlp_metrics.max_resource_attributes",
            count,
            ravel_otlp::IngestLimits::default().max_resource_attributes
        ),
        constant!(
            "otlp_metrics.max_summary_quantiles",
            count,
            ravel_otlp::IngestLimits::default().max_summary_quantiles
        ),
    ]
}

fn maintain_constants() -> Vec<DocumentedDefault> {
    vec![
        constant!(
            "compact.min_inputs",
            count,
            ravel_maintain::config::DEFAULT_MIN_COMPACTION_INPUTS
        ),
        constant!(
            "compact.scatter_group_memory",
            bytes,
            ravel_maintain::rlog::DEFAULT_GROUP_MEMORY_BYTES
        ),
        constant!("compact.scatter_scratch_need_ratio", RatioPpm, i128::from(ravel_maintain::config::DEFAULT_RLOG_SCATTER_SCRATCH_NEED_PERCENT) * 10_000, from ravel_maintain::config::DEFAULT_RLOG_SCATTER_SCRATCH_NEED_PERCENT),
        constant!(
            "compat.publish_lifetime",
            duration_ns,
            ravel_maintain::compat_policy::DEFAULT_PUBLISH_LIFETIME_NS
        ),
        constant!(
            "fleet.heartbeat_interval",
            duration,
            ravel_fleet::worker_set::DEFAULT_HEARTBEAT_INTERVAL
        ),
        constant!("idempotency.dedup_window", duration_ns, i128::from(ravel_maintain::config::DEFAULT_IDEM_DEDUP_WINDOW_HOURS) * 3_600_000_000_000, from ravel_maintain::config::DEFAULT_IDEM_DEDUP_WINDOW_HOURS),
        constant!(
            "maintain.memo_reverify_interval",
            duration_ns,
            ravel_maintain::scan::DEFAULT_MEMO_REVERIFY_INTERVAL_NS
        ),
    ]
}

fn query_constants() -> Vec<DocumentedDefault> {
    let [.., top_stage_bucket_ms] = crate::query_diagnostics::QUERY_STAGE_BUCKET_BOUNDS_MS;
    vec![
        constant!(
            "logseg.block_target_records",
            count,
            ravel_logseg::RlogConfig::default().block_target_records
        ),
        constant!(
            "logseg.max_attribute_depth",
            count,
            ravel_logseg::MAX_ATTR_DEPTH
        ),
        constant!(
            "logseg.max_attribute_entries",
            count,
            ravel_logseg::MAX_ATTR_ENTRIES
        ),
        constant!(
            "promql.max_total_eval_points",
            count,
            ravel_promql::DEFAULT_MAX_TOTAL_EVAL_POINTS
        ),
        constant!(
            "query.evaluation_interval",
            duration,
            ravel_query::EngineConfig::default().default_evaluation_interval
        ),
        constant!(
            "query.stage_seconds_top_bucket",
            duration_ns,
            i128::from(top_stage_bucket_ms) * 1_000_000,
            from crate::query_diagnostics::QUERY_STAGE_BUCKET_BOUNDS_MS
        ),
        constant!(
            "query.trace_probe_bytes",
            bytes,
            ravel_query::span_fetcher::DEFAULT_TRACE_PROBE_BYTES
        ),
    ]
}

fn store_constants() -> Vec<DocumentedDefault> {
    vec![
        constant!(
            "cache.max_entry_age",
            duration_ns,
            ravel_cache::DEFAULT_MAX_ENTRY_AGE_NS
        ),
        constant!(
            "cache.sweep_interval",
            duration_ns,
            ravel_cache::DEFAULT_SWEEP_INTERVAL_NS
        ),
        constant!(
            "exemplar.window",
            duration_ns,
            ravel_types::ExemplarCap::DEFAULT_WINDOW_NS
        ),
        constant!(
            "store.list_page_size",
            count,
            ravel_object_store::s3::LIST_PAGE_SIZE
        ),
        constant!(
            "store.request_timeout",
            duration,
            ravel_object_store::s3::S3HttpConfig::default().request_timeout
        ),
        constant!(
            "store.whole_read_bytes_per_second",
            bytes,
            ravel_object_store::s3::WHOLE_READ_TRANSFER_BYTES_PER_SEC
        ),
    ]
}

fn shared_constants() -> Vec<DocumentedDefault> {
    vec![
        constant!(
            "clock_skew_allowance",
            duration_ns,
            ravel_catalog::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
        ),
        constant!(
            "gc.default_protection_horizon",
            duration_ns,
            ravel_maintain::config::DEFAULT_PROTECTION_HORIZON_NS
        ),
        constant!(
            "gc.grace",
            duration_ns,
            ravel_maintain::config::DEFAULT_GRACE_NS
        ),
        constant!(
            "gc.max_query_duration",
            duration_ns,
            ravel_maintain::config::DEFAULT_MAX_QUERY_DURATION_NS
        ),
        constant!(
            "max_flush_lifetime",
            duration,
            ravel_ingest::IngestConfig::default().max_flush_lifetime
        ),
        constant!(
            "max_s3_requests",
            count,
            ravel_query::derive_max_s3_requests_for(
                crate::config::DEFAULT_SHARDS,
                ravel_ingest::IngestConfig::default().max_flush_delay,
                crate::query::server_seal_margin(),
            ),
            from ravel_query::derive_max_s3_requests_for
        ),
        constant!("max_segments", count, crate::config::DERIVED_MAX_SEGMENTS),
        constant!(
            "query_deadline",
            duration,
            crate::config::DERIVED_QUERY_DEADLINE
        ),
    ]
}

/// `docs/guides/admission-limits.md` states one figure, with one pin, for a
/// limit several constants hold. Each test is named for its table row.
#[cfg(test)]
mod tests {
    #[test]
    fn admission_limits_request_body_size_is_equal_on_every_ingest_transport() {
        let otlp_http = crate::ingest_decode::MAX_REQUEST_BODY_BYTES;
        assert_eq!(crate::MAX_DECODED_MESSAGE_BYTES, otlp_http, "OTLP gRPC");
        assert_eq!(
            crate::remote_write::MAX_COMPRESSED_REQUEST_BODY_BYTES,
            otlp_http,
            "Remote Write"
        );
    }

    #[test]
    fn admission_limits_event_time_future_skew_is_equal_for_every_signal() {
        let metrics = ravel_otlp::IngestLimits::default().max_future_skew_ns;
        assert_eq!(
            ravel_otlp::LogIngestLimits::default().max_future_skew_ns,
            metrics,
            "logs"
        );
        assert_eq!(
            ravel_otlp::SpanIngestLimits::default().max_future_skew_ns,
            metrics,
            "spans"
        );
    }
}
