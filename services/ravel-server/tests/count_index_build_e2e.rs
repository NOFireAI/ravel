//! `--count-index-build` through the server's own maintenance loop (ADR-5255
//! decisions 6 and 7, task W3 of #5268): a `Mode::Maintain` server whose
//! compactor config `resolve_compactor_config` built from parsed flags
//! compacts a sealed logs bucket. With the switch on and `didx` activated at
//! 1 in `sys/compat`, the output's compaction record is format version 3 and
//! names, in field 12, the one `cidx/` object in the store. With `didx` not
//! activated the same run publishes a version 1 record and PUTs no index.
//!
//! The bucket is 4 L0 RLOG inputs of 500 records in one sealed hour, every
//! body holding the word `error`, so every block holds it and the index has
//! a term to list.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use prost::Message;
use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, CompatKeys, FAMILY_COMPACTION_RECORD, FAMILY_DIDX, create_compat,
};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::{AttrValue, LogRecord, ObjectIdentity, RlogConfig, RlogWriter};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::commit::v1::CompactionRecord;
use ravel_proto::sys::v1 as sysproto;
use ravel_server::config::{Cli, HostProfile};
use ravel_server::{Mode, ServerConfig};
use ravel_types::{Signal, TenantId};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const INPUTS: u32 = 4;
const RECORDS_PER_INPUT: u32 = 500;
const DEPLOYMENT_KEY: [u8; 32] = [0x5d; 32];
const TENANT: &str = "count-index-build-e2e";

/// The servers run one at a time: each test starts its own over its own
/// store, and the maintenance metrics are process-wide.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The `CompactorConfig` `ravel-server --mode maintain <flags>` resolves on
/// a 16-core 32 GiB host, the way its `main` resolves it.
fn compactor(flags: &[&str]) -> ravel_maintain::CompactorConfig {
    let mut argv = vec!["ravel-server", "--mode", "maintain"];
    argv.extend_from_slice(flags);
    let cli = Cli::try_parse_from(argv).expect("flags parse");
    let host = HostProfile::new(16, Some(32 << 30), Some(32 << 30), None, None, None);
    let performance = cli.resolve_performance(host).expect("performance");
    let gc_runtime = cli
        .resolve_gc_runtime(performance.query_deadline)
        .expect("gc runtime");
    cli.resolve_compactor_config(&gc_runtime, &performance)
        .expect("compactor config")
}

fn maintain_config(tenant: &TenantId, compactor: ravel_maintain::CompactorConfig) -> ServerConfig {
    ServerConfig {
        emit_declared_stat_aggregates: true,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_secs(2),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::Maintain,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver: ravel_server::tenant::build_resolver(Default::default(), false),
        mtls_listener: None,
        fold_tenants: vec![tenant.hash()],
        fold: ravel_server::FoldTaskConfig {
            enabled: false,
            ..ravel_server::FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig {
            enabled: true,
            interval: Duration::from_secs(1),
            shard_count: 1,
            unit_concurrency: compactor.unit_concurrency,
            compactor,
            worker_record_keys: Some(
                ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[[0x5E; 32]])
                    .expect("one maintain key"),
            ),
            ..ravel_server::MaintenanceTaskConfig::default()
        },
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: Some(Box::new(DEPLOYMENT_KEY)),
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
        cpu_gate_permits: ravel_server::config::CpuGatePermits {
            read: 2,
            write: 1,
            ..Default::default()
        },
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

/// `sys/compat` with `compaction-record` active at 3 and, when
/// `didx_active`, `didx` active at 1: the state ADR-5255 decision 6's
/// activation order ends in.
async fn write_compat(store: &MemoryStore, didx_active: bool) {
    let family = |name: &str, version: u32| sysproto::CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        activated_epoch: 1,
        ..Default::default()
    };
    let mut families = vec![family(FAMILY_COMPACTION_RECORD, 3)];
    if didx_active {
        families.push(family(FAMILY_DIDX, 1));
    }
    create_compat(
        store,
        &CompatKeys::from_file_keys(&[DEPLOYMENT_KEY]).expect("key"),
        sysproto::CompatRecord {
            format_version: COMPAT_FORMAT_VERSION,
            compat_epoch: 1,
            families,
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");
}

/// Input `input`'s records, one stream, every body holding `error`.
fn input_records(hour: u32, input: u32) -> Vec<LogRecord> {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let base = i64::from(hour) * NS_PER_HOUR + 1_000_000_000;
    (0..RECORDS_PER_INPUT)
        .map(|j| {
            let ts = base + i64::from(j) * 1_000 + i64::from(input);
            LogRecord {
                stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1", &[]),
                stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "scope", "1", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 17,
                severity_text: "ERROR".into(),
                body: format!("error in{input} r{j}"),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            }
        })
        .collect()
}

/// Publishes the inputs into `hour`, writer `i + 1` sequence 1 each.
async fn publish_inputs(store: &MemoryStore, tenant: &TenantId, hour: u32) {
    let tenant_hash = tenant.hash();
    for input in 0..INPUTS {
        let records = input_records(hour, input);
        let writer_id = Uuid::from_u128(u128::from(input) + 1);
        let identity = ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let mut writer = RlogWriter::new(RlogConfig::default(), identity);
        for rec in &records {
            writer.push(rec.clone()).expect("push log record");
        }
        let bytes = writer.finish().expect("finish rlog object");
        let created_unix_ns = i64::from(hour) * NS_PER_HOUR + 2_000_000_000;
        let rec = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: records.len() as u64,
            series_count: 1,
            min_event_ts_ns: records.first().expect("records").ts_ns,
            max_event_ts_ns: records.last().expect("records").ts_ns,
            min_ingest_ts_ns: created_unix_ns,
            max_ingest_ts_ns: created_unix_ns,
            segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
            created_unix_ns,
            ingest_hour_bucket: hour,
        })
        .expect("valid log commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put log data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish log commit");
    }
}

/// A sealed ingest hour, five hours back on the wall clock the server reads.
fn sealed_hour() -> u32 {
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos() as i64;
    (now_ns / NS_PER_HOUR) as u32 - 5
}

/// The compaction record keys under the bucket.
async fn compaction_records(store: &MemoryStore, tenant: &TenantId, hour: u32) -> Vec<String> {
    let prefix = keys::commit_shard_hour_prefix(&tenant.hash(), Signal::Logs, 0, hour)
        .expect("bucket prefix");
    list_all(store, &prefix)
        .await
        .expect("list bucket")
        .into_iter()
        .filter(|meta| {
            matches!(
                keys::partition_bucket_entry(&meta.key),
                Ok(keys::BucketEntry::CompactionRecord(_))
            )
        })
        .map(|meta| meta.key)
        .collect()
}

/// Every `cidx/` object in the store, key and bytes.
async fn cidx_objects(store: &MemoryStore) -> Vec<(String, bytes::Bytes)> {
    let mut objects = Vec::new();
    for meta in list_all(store, "").await.expect("list store") {
        if meta.key.contains("/cidx/") {
            let data = store
                .get(&meta.key, GetRange::Full)
                .await
                .expect("index object")
                .data;
            objects.push((meta.key, data));
        }
    }
    objects
}

/// Seeds `sys/compat` and the bucket, starts a maintain server with the
/// compactor `flags` resolve to, waits for the bucket's compaction record,
/// stops the server, and returns that one record and the store's `cidx/`
/// objects.
async fn compact_with(
    flags: &[&str],
    didx_active: bool,
) -> (CompactionRecord, Vec<(String, bytes::Bytes)>) {
    let tenant = TenantId::new(TENANT);
    let store = Arc::new(MemoryStore::new());
    write_compat(store.as_ref(), didx_active).await;
    let hour = sealed_hour();
    publish_inputs(store.as_ref(), &tenant, hour).await;

    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let server = ravel_server::start(
        maintain_config(&tenant, compactor(flags)),
        backend.clone(),
        backend,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    let mut published = false;
    for _ in 0..1_200 {
        if !compaction_records(store.as_ref(), &tenant, hour)
            .await
            .is_empty()
        {
            published = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    server.shutdown().await.expect("server shuts down");
    assert!(
        published,
        "timed out after 120 s (1200 polls 100 ms apart) waiting for a compaction record"
    );

    let records = compaction_records(store.as_ref(), &tenant, hour).await;
    assert_eq!(records.len(), 1, "one compaction record: {records:?}");
    let bytes = store
        .get(&records[0], GetRange::Full)
        .await
        .expect("record")
        .data;
    let record = CompactionRecord::decode(bytes.as_ref()).expect("decode record");
    (record, cidx_objects(store.as_ref()).await)
}

/// With `--count-index-build` and `didx` active at 1, the record is version
/// 3 and its field 12 names the one `cidx/` object, whose size and blake3
/// are the ones it records.
///
/// Fails against a server that parses the flag but never copies it into
/// `CompactorConfig::count_index_build`: no index is built, so the record is
/// version 1 with no field 12 and the store holds no `cidx/` object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_count_index_build_publishes_index_e2e() {
    let _serial = SERIAL.lock().await;
    let (record, cidx) = compact_with(&["--count-index-build"], true).await;
    assert_eq!(record.format_version, 3, "{record:?}");
    let index = record.count_index.as_ref().expect("field 12");
    let keys: Vec<&String> = cidx.iter().map(|(key, _)| key).collect();
    assert_eq!(cidx.len(), 1, "one index object: {keys:?}");
    let (key, bytes) = &cidx[0];
    let tenant_hex = TenantId::new(TENANT).hash().to_hex();
    assert!(key.starts_with(&format!("t/{tenant_hex}/l/cidx/")), "{key}");
    assert_eq!(index.size, bytes.len() as u64);
    assert_eq!(index.blake3, blake3::hash(bytes).as_bytes().to_vec());
}

/// The same run with `didx` not activated publishes a version 1 record with
/// no field 12 and PUTs no index object, and the compaction completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_count_index_build_without_didx_publishes_no_index_e2e() {
    let _serial = SERIAL.lock().await;
    let (record, cidx) = compact_with(&["--count-index-build"], false).await;
    assert_eq!(record.format_version, 1, "{record:?}");
    assert_eq!(record.count_index, None);
    assert!(cidx.is_empty(), "no index object: {:?}", cidx.first());
}
