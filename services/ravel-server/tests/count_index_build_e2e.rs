//! The count index through the server's own maintenance loop and SQL handler
//! (ADR-5255 decisions 6, 7 and 12): a `Mode::Maintain` server whose compactor
//! config is resolved from parsed flags as `main` resolves it, the
//! `sys/compat` gate included, compacts a sealed logs bucket. The build is on
//! with no flag: with `didx` active at 1 and `compaction-record` at 3, the
//! output's compaction record is format version 3 and names, in field 12, the
//! one `cidx/` object in the store. Where no index could be published, no
//! builder runs, no memory is deducted, one startup line says why, and the
//! record is version 1. With the `sql` feature, a second server with no
//! count-index flag answers a `count(*)` from the index, for a bucket the
//! single-level merge built and ([`scatter_route`]) for one the scatter route
//! built.
//!
//! The bucket outside [`scatter_route`] is 4 L0 RLOG inputs of 500 records in
//! one sealed hour, every body holding the word `error`, so every block holds
//! it and the index has a term to list.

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
use ravel_server::config::{Cli, HostProfile, QueryBudgets};
use ravel_server::startup_retry::StartupRetry;
use ravel_server::{Mode, ServerConfig};
use ravel_types::{Signal, TenantId};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const INPUTS: u32 = 4;
const RECORDS_PER_INPUT: u32 = 500;
/// The streams of an input of [`input_records`].
const ONE_STREAM: u64 = 1;
const DEPLOYMENT_KEY: [u8; 32] = [0x5d; 32];
const TENANT: &str = "count-index-build-e2e";

/// The servers run one at a time: each test starts its own over its own
/// store, and the maintenance metrics are process-wide.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `--memory-budget-bytes` 48 GiB less the 20 GiB cursor budget, `/ 8`, over
/// the default 4 merges; and the same after 4 builder budgets of 160 MiB.
const MEMORY_BUDGET: &str = "51539607552";
const TARGET_WITHOUT_DEDUCTION: u64 = 939_524_096;
const TARGET_WITH_DEDUCTION: u64 = 918_552_576;

/// What `ravel-server --mode maintain <flags>` resolves at startup.
struct Startup {
    compactor: ravel_maintain::CompactorConfig,
    query_budgets: QueryBudgets,
    /// The reasons of its `count index build off: <reason>` INFO lines.
    build_off: Vec<String>,
}

/// Resolves `flags` on a 16-core host the way `main` does: the `sys/compat`
/// gate over `store`, then the compactor config and the query budgets.
async fn startup(flags: &[&str], store: &MemoryStore, key: Option<&[u8; 32]>) -> Startup {
    let mut argv = vec![
        "ravel-server",
        "--mode",
        "maintain",
        "--memory-budget-bytes",
        MEMORY_BUDGET,
    ];
    argv.extend_from_slice(flags);
    let mut cli = Cli::try_parse_from(argv).expect("flags parse");
    let host = HostProfile::new(
        16,
        Some(32 << 30),
        Some(32 << 30),
        None,
        None,
        None,
        None,
        None,
        None,
    );
    let performance = cli.resolve_performance(&host).expect("performance");
    let gc_runtime = cli
        .resolve_gc_runtime(performance.query_deadline)
        .expect("gc runtime");
    let lines = InfoLines::default();
    {
        use tracing_subscriber::layer::SubscriberExt as _;
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));
        ravel_server::count_index_build::gate(&mut cli, store, key, &StartupRetry::disabled())
            .await;
    }
    let build_off = lines
        .0
        .lock()
        .expect("lines")
        .iter()
        .filter_map(|line| line.strip_prefix("count index build off: "))
        .map(str::to_string)
        .collect();
    Startup {
        compactor: cli
            .resolve_compactor_config(&gc_runtime, &performance)
            .expect("compactor config"),
        query_budgets: cli.query_budgets(&performance).expect("query budgets"),
        build_off,
    }
}

/// The messages of the INFO events on this thread.
#[derive(Clone, Default)]
struct InfoLines(Arc<std::sync::Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for InfoLines {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        struct Message<'a>(&'a mut Vec<String>);
        impl tracing::field::Visit for Message<'_> {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0.push(format!("{value:?}"));
                }
            }
        }
        if *event.metadata().level() == tracing::Level::INFO {
            event.record(&mut Message(&mut self.0.lock().expect("lines")));
        }
    }
}

fn maintain_config(
    tenant: &TenantId,
    compactor: ravel_maintain::CompactorConfig,
    key: Option<[u8; 32]>,
) -> ServerConfig {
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
        deployment_key: key.map(Box::new),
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

/// `sys/compat` with `compaction-record` active at `compaction_record` and,
/// when `didx_active`, `didx` active at 1. 3 and `true` is the state ADR-5255
/// decision 6's activation order ends in.
async fn write_compat(store: &MemoryStore, compaction_record: u32, didx_active: bool) {
    let family = |name: &str, version: u32| sysproto::CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        activated_epoch: 1,
        ..Default::default()
    };
    let mut families = vec![family(FAMILY_COMPACTION_RECORD, compaction_record)];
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

/// Publishes `inputs`, one L0 object of `streams` streams each, into `hour`,
/// writer `i + 1` sequence 1 each.
async fn publish_inputs(
    store: &MemoryStore,
    tenant: &TenantId,
    hour: u32,
    streams: u64,
    inputs: impl IntoIterator<Item = Vec<LogRecord>>,
) {
    let tenant_hash = tenant.hash();
    for (writer, records) in (1u128..).zip(inputs) {
        let writer_id = Uuid::from_u128(writer);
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
            series_count: streams,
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

/// One bucket compacted by a server that started over the store.
struct Compacted {
    store: Arc<MemoryStore>,
    startup: Startup,
    record: CompactionRecord,
    /// The RLOG encodes a count-index builder was fed from.
    builder_encodes: u64,
}

/// Seeds `sys/compat` (`compat`: the `compaction-record` version and whether
/// `didx` is active; `None` writes no record) and the bucket, then runs a
/// maintain server started with `flags` and `key` over it ([`run_maintain`]).
async fn compact_with(
    flags: &[&str],
    compat: Option<(u32, bool)>,
    key: Option<[u8; 32]>,
) -> Compacted {
    let tenant = TenantId::new(TENANT);
    let store = Arc::new(MemoryStore::new());
    if let Some((compaction_record, didx_active)) = compat {
        write_compat(store.as_ref(), compaction_record, didx_active).await;
    }
    let hour = sealed_hour();
    let inputs = (0..INPUTS).map(|input| input_records(hour, input));
    publish_inputs(store.as_ref(), &tenant, hour, ONE_STREAM, inputs).await;
    let startup = startup(flags, store.as_ref(), key.as_ref()).await;
    let report = ravel_maintain::CountIndexReport::new();
    let compactor = ravel_maintain::CompactorConfig {
        count_index_report: Some(report.clone()),
        ..startup.compactor.clone()
    };
    let record = run_maintain(&store, &tenant, hour, compactor, key).await;
    Compacted {
        store,
        startup,
        record,
        builder_encodes: report.count_index_published_encodes(),
    }
}

/// The compaction published its output as a server with no count index does:
/// no builder ran, no memory was deducted, the record is version 1 with no
/// field 12, and the store holds no index object.
async fn assert_built_nothing(compacted: &Compacted, case: &str) {
    #[derive(Debug, PartialEq)]
    struct Built {
        switches: (bool, bool),
        memory_target_bytes: u64,
        builder_encodes: u64,
        record: (u32, bool),
        cidx_objects: usize,
    }
    let compactor = &compacted.startup.compactor;
    assert_eq!(
        Built {
            switches: (
                compactor.count_index_build,
                compactor.count_index_scatter_build
            ),
            memory_target_bytes: compactor.rlog_memory_target_bytes(),
            builder_encodes: compacted.builder_encodes,
            record: (
                compacted.record.format_version,
                compacted.record.count_index.is_some()
            ),
            cidx_objects: cidx_objects(&compacted.store).await.len(),
        },
        Built {
            switches: (false, false),
            memory_target_bytes: TARGET_WITHOUT_DEDUCTION,
            builder_encodes: 0,
            record: (1, false),
            cidx_objects: 0,
        },
        "{case}"
    );
}

/// Starts a maintain server over `store` with `compactor`, waits for the
/// bucket's compaction record, stops the server and returns that one record.
async fn run_maintain(
    store: &Arc<MemoryStore>,
    tenant: &TenantId,
    hour: u32,
    compactor: ravel_maintain::CompactorConfig,
    key: Option<[u8; 32]>,
) -> CompactionRecord {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let server = ravel_server::start(
        maintain_config(tenant, compactor, key),
        backend.clone(),
        backend,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    let mut published = false;
    for _ in 0..1_200 {
        if !compaction_records(store.as_ref(), tenant, hour)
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

    let records = compaction_records(store.as_ref(), tenant, hour).await;
    assert_eq!(records.len(), 1, "one compaction record: {records:?}");
    let bytes = store
        .get(&records[0], GetRange::Full)
        .await
        .expect("record")
        .data;
    CompactionRecord::decode(bytes.as_ref()).expect("decode record")
}

/// With `didx` active at 1 and `compaction-record` at 3, a server with no
/// count-index flag, and one with the bare flag, publishes a version 3 record
/// whose field 12 names the one `cidx/` object, with that object's size and
/// blake3. Its memory target gives up the builders' budget and no line says
/// the build is off.
///
/// Fails against a server whose build defaults off, and against one that
/// never copies the switch into `CompactorConfig::count_index_build`: no index
/// is built, so the record is version 1 with no field 12.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_server_publishes_index_e2e() {
    let _serial = SERIAL.lock().await;
    for flags in [&[][..], &["--count-index-build"][..]] {
        let compacted = compact_with(flags, Some((3, true)), Some(DEPLOYMENT_KEY)).await;
        assert_eq!(
            compacted.startup.build_off,
            Vec::<String>::new(),
            "{flags:?}"
        );
        assert_eq!(
            compacted.startup.compactor.rlog_memory_target_bytes(),
            TARGET_WITH_DEDUCTION,
            "{flags:?}"
        );
        assert!(compacted.builder_encodes > 0, "{flags:?}");
        assert!(
            compacted.startup.query_budgets.count_index_reads,
            "{flags:?}"
        );
        let record = &compacted.record;
        let cidx = cidx_objects(&compacted.store).await;
        assert_eq!(record.format_version, 3, "{flags:?}: {record:?}");
        let index = record.count_index.as_ref().expect("field 12");
        let keys: Vec<&String> = cidx.iter().map(|(key, _)| key).collect();
        assert_eq!(cidx.len(), 1, "{flags:?}: one index object: {keys:?}");
        let (key, bytes) = &cidx[0];
        let tenant_hex = TenantId::new(TENANT).hash().to_hex();
        assert!(key.starts_with(&format!("t/{tenant_hex}/l/cidx/")), "{key}");
        assert_eq!(index.size, bytes.len() as u64);
        assert_eq!(index.blake3, blake3::hash(bytes).as_bytes().to_vec());
    }
}

/// Where no index could be published, a server with no count-index flag
/// builds nothing and says why on one line: `didx` not active,
/// `compaction-record` below 3, no `sys/compat`, and no deployment key.
///
/// Fails against a server that defaults the build on without the gate: the
/// memory target gives up the builders' budget, the builder is fed, and no
/// line says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_server_builds_nothing_it_cannot_publish_e2e() {
    let _serial = SERIAL.lock().await;
    for (compat, key, reason) in [
        (
            Some((3, false)),
            Some(DEPLOYMENT_KEY),
            "didx is not active in sys/compat",
        ),
        (
            Some((2, true)),
            Some(DEPLOYMENT_KEY),
            "compaction-record is active at 2 in sys/compat, and a record naming an index needs 3",
        ),
        (
            None,
            Some(DEPLOYMENT_KEY),
            "no compat policy: sys/compat is absent",
        ),
        (
            None,
            None,
            "no compat policy: no deployment key (--tenant-hash-key-file) to read sys/compat with",
        ),
    ] {
        let compacted = compact_with(&[], compat, key).await;
        assert_eq!(compacted.startup.build_off, [reason]);
        assert_built_nothing(&compacted, reason).await;
    }
}

/// `--count-index-build=false` builds and deducts nothing with `didx` active,
/// and logs no reason: the operator gave it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn count_index_build_false_builds_nothing_with_didx_active_e2e() {
    let _serial = SERIAL.lock().await;
    let flags = ["--count-index-build=false"];
    let compacted = compact_with(&flags, Some((3, true)), Some(DEPLOYMENT_KEY)).await;
    assert_eq!(compacted.startup.build_off, Vec::<String>::new());
    assert_built_nothing(&compacted, "--count-index-build=false").await;
}

/// The published index read back through `POST /api/v1/sql`.
#[cfg(feature = "sql")]
mod sql_reads {
    use std::collections::HashMap;

    use ravel_catalog::{Catalog, CatalogConfig};

    use super::*;

    const TOKEN: &str = "count-index-build-e2e-token";
    const STATEMENT: &str = "SELECT count(*) AS n FROM logs WHERE has_word(body, 'error')";

    /// Folds the tenant's logs at the wall clock, then returns the `(count,
    /// stats)` a query server with `query_budgets` answers [`STATEMENT`] with
    /// over `hour`.
    pub(super) async fn count_over_sql(
        store: &Arc<MemoryStore>,
        tenant: &TenantId,
        hour: u32,
        query_budgets: QueryBudgets,
    ) -> (u64, serde_json::Value) {
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos() as i64;
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        Catalog::new(
            backend.clone(),
            CatalogConfig {
                shard_count: 1,
                ..CatalogConfig::default()
            },
        )
        .expect("catalog")
        .fold(
            &tenant.hash(),
            Signal::Logs,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");

        let tokens = HashMap::from([(TOKEN.to_string(), tenant.clone())]);
        let base = maintain_config(
            tenant,
            ravel_maintain::CompactorConfig::default(),
            Some(DEPLOYMENT_KEY),
        );
        let config = ServerConfig {
            mode: Mode::All,
            tenant_resolver: ravel_server::tenant::build_resolver(tokens, false),
            maintain: ravel_server::MaintenanceTaskConfig {
                enabled: false,
                ..base.maintain
            },
            query_budgets,
            ..base
        };
        let server = ravel_server::start(
            config,
            backend.clone(),
            backend,
            Arc::new(ravel_object_store::StoreMetrics::default()),
            None,
        )
        .await
        .expect("query server starts");
        let start = i64::from(hour) * 3_600;
        let response = reqwest::Client::new()
            .post(format!("http://{}/api/v1/sql", server.http_addr))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("content-type", "application/json")
            .body(
                serde_json::json!({ "query": STATEMENT, "start": start, "end": start + 3_599 })
                    .to_string(),
            )
            .send()
            .await
            .expect("sql request sent");
        let code = response.status();
        let body = response.text().await.expect("sql response body");
        server.shutdown().await.expect("query server shuts down");
        let value: serde_json::Value =
            serde_json::from_str(&body).unwrap_or_else(|e| panic!("{e}: {body}"));
        assert_eq!(code, 200, "{value}");
        let count = value["data"]["rows"][0][0].as_u64().expect("count");
        (count, value["stats"].clone())
    }

    /// The count came from the one output's index: that output covered, no
    /// segment left to scan and no block scanned.
    pub(super) fn assert_covered(stats: &serde_json::Value, rows: u64) {
        let index = &stats["countIndex"];
        assert_eq!(index["outputs"]["covered"], 1, "{stats}");
        assert_eq!(index["outputs"]["missing"], 0, "{stats}");
        assert_eq!(index["coveredRows"], rows, "{stats}");
        assert_eq!(index["scanSegments"], 0, "{stats}");
        assert_eq!(stats["pruning"]["blocksScanned"], 0, "{stats}");
    }

    /// Both defaults end to end: a server with no count-index flag compacts
    /// and publishes, and one with no count-index flag answers the count from
    /// that index. `--count-index-reads=false` answers the same count by
    /// scanning, with no `countIndex`.
    ///
    /// Fails against reads on with the build off (the output is `missing`,
    /// not `covered`) and against the build on with reads off (no
    /// `countIndex`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn default_server_counts_from_the_index_it_built_e2e() {
        let _serial = SERIAL.lock().await;
        let tenant = TenantId::new(TENANT);
        let rows = u64::from(INPUTS * RECORDS_PER_INPUT);
        let compacted = compact_with(&[], Some((3, true)), Some(DEPLOYMENT_KEY)).await;
        let (store, hour) = (&compacted.store, compacted.record.ingest_hour_bucket);
        let (count, stats) =
            count_over_sql(store, &tenant, hour, compacted.startup.query_budgets).await;
        assert_eq!(count, rows, "{stats}");
        assert_covered(&stats, rows);

        let off = startup(
            &["--count-index-reads=false"],
            store.as_ref(),
            Some(&DEPLOYMENT_KEY),
        )
        .await;
        let (count, stats) = count_over_sql(store, &tenant, hour, off.query_budgets).await;
        assert_eq!(count, rows, "{stats}");
        assert!(stats.get("countIndex").is_none(), "{stats}");
        assert_ne!(stats["pruning"]["blocksScanned"], 0, "{stats}");
    }
}

/// The scatter route behind `--count-index-build`, read back over SQL.
///
/// The bucket is `maintain_two_level_e2e`'s shape: 60 inputs, each one block
/// of 2,000 records over the same 20 streams with 200 attribute keys, so the
/// single-level plan decodes 20 rows per input record and its cursors
/// outgrow the ceiling `--maintain-unit-concurrency 60` gives a unit. With a
/// scratch directory the scatter route then builds it. The geometry floor has
/// no flag, so the test sets it to 0 on the resolved config. Every third
/// record's body holds `error`, so every block does.
#[cfg(feature = "sql")]
mod scatter_route {
    use super::sql_reads::{assert_covered, count_over_sql};
    use super::*;

    const INPUTS: u32 = 60;
    const STREAMS: u32 = 20;
    const RECORDS_PER_INPUT: u32 = 2_000;
    const ATTR_KEYS: u32 = 200;
    const ATTRS_PER_RECORD: u32 = 3;
    const UNIT_CONCURRENCY: &str = "60";
    /// 667 of each input's records.
    const ERROR_ROWS: u64 = 40_020;

    fn records(hour: u32, input: u32) -> Vec<LogRecord> {
        let base = i64::from(hour) * NS_PER_HOUR + 1_000_000_000;
        (0..RECORDS_PER_INPUT)
            .map(|j| {
                let resource = vec![(
                    "service.name".to_string(),
                    AttrValue::Str(format!("svc{}", j % STREAMS)),
                )];
                let ts = base + i64::from(j) * 1_000 + i64::from(input);
                let level = if j % 3 == 0 { "error" } else { "fine" };
                LogRecord {
                    stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1", &[]),
                    stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "scope", "1", &[]),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: format!("{level} in{input} r{j}"),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: (0..ATTRS_PER_RECORD)
                        .map(|t| {
                            let key = (j * ATTRS_PER_RECORD + t) % ATTR_KEYS;
                            (format!("a{key}"), AttrValue::I64(i64::from(j)))
                        })
                        .collect(),
                }
            })
            .collect()
    }

    /// A server given `--count-index-build` and a scratch directory compacts
    /// the bucket on the scatter route (every row a scatter row, no
    /// fallback), and, once the hour is folded, a SQL count of the rows
    /// holding `error` is answered from that output's index: one output
    /// covered, no segment left to scan, no block scanned, and the count is
    /// the rows seeded. The record is version 3 and names the one `cidx/`
    /// object.
    ///
    /// Fails against a server that leaves
    /// `CompactorConfig::count_index_scatter_build` off: the output is
    /// published without an index, so none is covered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn server_count_index_build_indexes_scatter_output_e2e() {
        let _serial = SERIAL.lock().await;
        let tenant = TenantId::new(TENANT);
        let store = Arc::new(MemoryStore::new());
        write_compat(store.as_ref(), 3, true).await;
        let hour = sealed_hour();
        let inputs = (0..INPUTS).map(|input| records(hour, input));
        publish_inputs(store.as_ref(), &tenant, hour, u64::from(STREAMS), inputs).await;

        let scratch = tempfile::tempdir().expect("scratch dir");
        let ledger = ravel_maintain::RequestLedger::with_run_history();
        let startup = startup(
            &[
                "--count-index-build",
                "--maintain-unit-concurrency",
                UNIT_CONCURRENCY,
                "--maintain-l1-part-memory-target-bytes",
                "16777216",
                "--maintain-scratch-dir",
                scratch.path().to_str().expect("utf-8 path"),
            ],
            store.as_ref(),
            Some(&DEPLOYMENT_KEY),
        )
        .await;
        let config = ravel_maintain::CompactorConfig {
            geometry_floor_decoded_rows: 0,
            request_ledger: Some(ledger.clone()),
            ..startup.compactor
        };
        let record = run_maintain(&store, &tenant, hour, config, Some(DEPLOYMENT_KEY)).await;
        let mut runs = ledger.run_history();
        runs.push(ledger.report());
        let built: Vec<_> = runs.iter().filter(|r| r.part_put.requests > 0).collect();
        assert_eq!(built.len(), 1, "one run built the unit: {runs:#?}");
        assert_eq!(
            (built[0].scatter_rows, built[0].fallback_rows),
            (u64::from(INPUTS * RECORDS_PER_INPUT), 0),
            "{:#?}",
            built[0]
        );

        let (count, stats) = count_over_sql(&store, &tenant, hour, startup.query_budgets).await;
        assert_eq!(count, ERROR_ROWS, "{stats}");
        assert_covered(&stats, ERROR_ROWS);

        assert_eq!(record.format_version, 3);
        let named = record.count_index.as_ref().expect("field 12");
        let cidx = cidx_objects(store.as_ref()).await;
        assert_eq!(cidx.len(), 1, "one index object");
        assert_eq!(named.blake3, blake3::hash(&cidx[0].1).as_bytes().to_vec());
    }
}
