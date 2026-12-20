//! Shared material for the tests that start a real server in `--mode all` and
//! ask whether it runs the maintenance loop: a `ServerConfig` builder, a
//! segment to give discovery a tenant, and `/metrics` and registry readers.
//! Included with `#[path]` by each test binary that needs it.

#![allow(dead_code, clippy::expect_used)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_maintain::worker_set::MaintainRecordKeys;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions, list_all};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::{Mode, ServerConfig};
use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
pub const SHARD_COUNT: u32 = 2;
/// A 3 s liveness window: wide against scheduler delay, short enough that a
/// few heartbeats cost a few seconds.
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
pub const WORKERS_PREFIX: &str = "sys/maintain/workers/";

/// A `mode` config over `tenant` whose maintenance task is `enabled`, with a
/// 1 s maintenance interval and heartbeat, signed under `keys` (`None` is what
/// `main` hands `start` for `--mode all` without `--maintain-key-file`).
pub fn config(
    mode: Mode,
    tenant: &TenantId,
    enabled: bool,
    keys: Option<MaintainRecordKeys>,
) -> ServerConfig {
    ServerConfig {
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
        mode,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: SHARD_COUNT,
        tenant_resolver: ravel_server::tenant::build_resolver(Default::default(), false),
        mtls_listener: None,
        fold_tenants: vec![tenant.hash()],
        fold: ravel_server::FoldTaskConfig {
            enabled: false,
            ..ravel_server::FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig {
            enabled,
            interval: Duration::from_secs(1),
            shard_count: SHARD_COUNT,
            heartbeat_interval: HEARTBEAT_INTERVAL,
            worker_record_keys: keys,
            ..ravel_server::MaintenanceTaskConfig::default()
        },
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
        scrub_period: Duration::from_secs(60),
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

/// Start `config` over `store` as both handles.
pub async fn start(
    config: ServerConfig,
    store: &Arc<MemoryStore>,
) -> anyhow::Result<ravel_server::Running> {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    ravel_server::start(
        config,
        backend.clone(),
        backend,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
}

/// One segment and its commit record in `(tenant, Metrics, shard 0)`, so tenant
/// discovery finds the tenant.
pub async fn publish_segment(store: &MemoryStore, tenant: &TenantId) {
    let tenant_hash = tenant.hash();
    let writer_id = Uuid::from_u128(7);
    let created_unix_ns = 500_000 * NS_PER_HOUR;
    let labels = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: "cpu".to_string(),
    }])
    .expect("valid labels");
    let series_id = SeriesId::compute(tenant, "cpu", &labels).expect("series id");
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: 1,
    };
    let (min_ingest_ts_ns, max_ingest_ts_ns) = (created_unix_ns - 1_000, created_unix_ns);
    let written = SegmentWriter::write(
        vec![SeriesInput {
            series_id,
            labels,
            samples: vec![Sample {
                ts_ns: created_unix_ns,
                value: 1.0,
            }],
        }],
        identity,
        IngestBounds {
            min_ingest_ts_ns,
            max_ingest_ts_ns,
        },
    )
    .expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: 1,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns,
        max_ingest_ts_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket: 500_000,
    })
    .expect("valid record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish commit record");
}

pub fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos() as i64
}

/// The trailing integer of the one line starting with `line_prefix`.
pub fn sample_value(body: &str, line_prefix: &str) -> Option<u64> {
    body.lines()
        .find(|line| line.starts_with(line_prefix))
        .and_then(|line| line.rsplit(' ').next())
        .and_then(|v| v.parse::<u64>().ok())
}

pub async fn scrape(running: &ravel_server::Running) -> String {
    reqwest::Client::new()
        .get(format!("http://{}/metrics", running.http_addr))
        .send()
        .await
        .expect("scrape /metrics")
        .text()
        .await
        .expect("metrics body")
}

/// The process ids every record under the registry prefix is keyed by.
pub async fn registered(store: &MemoryStore) -> BTreeSet<Uuid> {
    list_all(store, WORKERS_PREFIX)
        .await
        .expect("list registry")
        .iter()
        .filter_map(|meta| meta.key.rsplit('/').next()?.parse().ok())
        .collect()
}

/// Poll `/metrics` until `line_prefix` reads at least `at_least`, for up to
/// 20 s; the last body either way.
pub async fn wait_for_sample(
    running: &ravel_server::Running,
    line_prefix: &str,
    at_least: u64,
) -> (bool, String) {
    let mut body = String::new();
    for _ in 0..100 {
        body = scrape(running).await;
        if sample_value(&body, line_prefix).is_some_and(|n| n >= at_least) {
            return (true, body);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    (false, body)
}
