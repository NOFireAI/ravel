//! Buffered log writes through the real OTLP/HTTP handler ride out an object
//! store that refuses every PUT for longer than 2 s with a retryable error
//! (issue #5664): the server builds its ingest config from the defaults, whose
//! retries are bounded by the flush deadline and not by a count.
//! `--flush-put-retry-max-attempts` sets a count, and flushes are then abandoned.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use clap::Parser;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use prost::Message;
use ravel_ingest::AckedLossCause;
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_server::config::{DefaultIngestMode, StrictFlushPolicy};
use ravel_server::{Cli, FoldTaskConfig, Mode, ServerConfig};
use ravel_types::{Signal, TenantId};

const TOKEN: &str = "testtoken";
const TENANT: &str = "acme";
const LOST: &str = "ravel_ingest_acknowledged_rows_lost_total";
const UNWRITTEN: &str = "ravel_ingest_acknowledged_rows_unwritten";
const ABANDONED: &str = "ravel_ingest_abandoned_retry_exhausted_total";

/// The fault lasts at least this long.
const FAULT: Duration = Duration::from_millis(2_500);
/// And until one flush has met it more often than this. Its data object PUT is
/// refused each time, so a limit of 8 retries, 9 attempts, ends the flush first.
const FAULTS_ON_ONE_FLUSH: u64 = 9;
/// Ends a wait that would otherwise hang the test.
const GIVE_UP: Duration = Duration::from_secs(30);
const ROWS_PER_WRITE: u64 = 5;

/// A store that refuses every PUT with a retryable error while it is down,
/// counting the refusals of log data objects by key. A flush pins its key, so
/// one key is one flush.
struct Outage {
    faults: FaultStore<MemoryStore>,
    down: AtomicBool,
    refused_log_objects: Mutex<BTreeMap<String, u64>>,
}

impl Outage {
    fn new() -> Arc<Self> {
        let fault = ScriptedFault::Transient("connection reset".to_string());
        Arc::new(Outage {
            faults: FaultStore::new(
                MemoryStore::new(),
                FaultPlan::empty().with_rule(Rule::new(Op::Put, fault)),
            ),
            down: AtomicBool::new(false),
            refused_log_objects: Mutex::new(BTreeMap::new()),
        })
    }

    fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    fn most_refusals_of_one_flush(&self) -> u64 {
        let by_key = self.refused_log_objects.lock().unwrap();
        by_key.values().copied().max().unwrap_or(0)
    }
}

#[async_trait]
impl ObjectStoreBackend for Outage {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        if !self.down.load(Ordering::SeqCst) {
            return self.faults.inner().put(key, data, opts).await;
        }
        if key.contains("/l/l0/") {
            let mut by_key = self.refused_log_objects.lock().unwrap();
            *by_key.entry(key.to_string()).or_insert(0) += 1;
        }
        self.faults.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.faults.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.faults.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.faults.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.faults.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.faults.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.faults.capabilities()
        }
    }
}

/// Small buffers flush 100 ms after their first row, so flushes open while the
/// store is down.
fn server_config() -> ServerConfig {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new(TENANT));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: StrictFlushPolicy::Aged,
        default_ingest_mode: DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 8,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_millis(100),
        max_flush_delay_idle: Duration::from_millis(100),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::Gateway,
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
    }
}

fn logs_body() -> Vec<u8> {
    let ts_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos() as u64;
    let log_records = (0..ROWS_PER_WRITE)
        .map(|i| LogRecord {
            time_unix_nano: ts_ns + i,
            body: Some(AnyValue {
                value: Some(AnyValueKind::StringValue("checkout".to_string())),
            }),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// Posts one buffered export. Returns the rows it had acknowledged: all of
/// them, or none for a retryable refusal.
async fn post_buffered(client: &reqwest::Client, base: &str) -> u64 {
    let status = client
        .post(format!("{base}/v1/logs"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "buffered")
        .body(logs_body())
        .send()
        .await
        .expect("export completes")
        .status()
        .as_u16();
    match status {
        200 => ROWS_PER_WRITE,
        429 | 503 => 0,
        other => panic!("unexpected status {other}"),
    }
}

/// Every sample of `families` on `/metrics`, by its name and labels.
async fn samples(base: &str, families: &[&str]) -> BTreeMap<String, u64> {
    let body = reqwest::get(format!("{base}/metrics"))
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    body.lines()
        .filter(|line| families.iter().any(|family| line.starts_with(family)))
        .map(|line| {
            let (series, value) = line.rsplit_once(' ').expect("a sample has a value");
            (series.to_string(), value.parse().expect("a whole number"))
        })
        .collect()
}

/// Both families at zero, for every signal and every cause.
fn nothing_lost() -> BTreeMap<String, u64> {
    let mut expected = BTreeMap::new();
    for signal in ["metrics", "logs", "spans"] {
        expected.insert(
            format!("{ABANDONED}{{mode=\"gateway\",signal=\"{signal}\"}}"),
            0,
        );
        for cause in AckedLossCause::ALL {
            let cause = cause.as_str();
            expected.insert(
                format!("{LOST}{{mode=\"gateway\",signal=\"{signal}\",cause=\"{cause}\"}}"),
                0,
            );
        }
    }
    expected
}

/// Rows in the log commit records of the store.
async fn committed_log_rows(store: &MemoryStore) -> u64 {
    let mut rows = 0;
    for object in list_all(store, "t/").await.expect("list") {
        if !object.key.contains("/l/c/") {
            continue;
        }
        let bytes = store
            .get(&object.key, GetRange::Full)
            .await
            .expect("get commit record")
            .data;
        let commit = ravel_commit::record::decode(&bytes).expect("decode commit record");
        let data = store.head(&commit.object_key).await.expect("data object");
        assert_eq!(data.size, commit.object_size);
        rows += commit.sample_count;
    }
    rows
}

async fn until_no_log_row_is_unwritten(base: &str) {
    let unwritten_logs = format!("{UNWRITTEN}{{mode=\"gateway\",signal=\"logs\"}}");
    let started = Instant::now();
    while samples(base, &[UNWRITTEN]).await[&unwritten_logs] != 0 {
        // hygiene-allow: wall-clock -- the server runs on real time; the bound
        // only ends a wait that would hang, and no expected value depends on it.
        assert!(started.elapsed() < GIVE_UP, "rows are still unwritten");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn start(config: ServerConfig, store: &Arc<Outage>) -> ravel_server::Running {
    ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

/// A drain during the fault does not wait for the flush deadline: it ends at
/// `--shutdown-timeout`, and the rows of the retrying flush count under
/// `shutdown_overrun`. The timeout is longer than five attempts can take
/// (1.5 s of backoff), so a count limit of 4 retries would end the flush, and
/// the drain, before it.
#[tokio::test]
async fn a_shutdown_during_the_fault_counts_the_rows_under_shutdown_overrun() {
    let store = Outage::new();
    let config = ServerConfig {
        shutdown_timeout: Duration::from_millis(2_500),
        ..server_config()
    };
    let running = start(config, &store).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();
    assert_eq!(post_buffered(&client, &base).await, ROWS_PER_WRITE);
    until_no_log_row_is_unwritten(&base).await;

    store.set_down(true);
    assert_eq!(post_buffered(&client, &base).await, ROWS_PER_WRITE);
    let acked_rows = running.acked_row_handles();
    let error = running
        .shutdown()
        .await
        .expect_err("the drain is cut off by its timeout");
    assert!(
        error.to_string().contains("exceeded --shutdown-timeout"),
        "{error}"
    );
    let logs = acked_rows
        .snapshots()
        .into_iter()
        .find_map(|(signal, snapshot)| (signal == Signal::Logs).then_some(snapshot))
        .expect("the gateway has a logs pipeline");
    for cause in AckedLossCause::ALL {
        let expected = if cause == AckedLossCause::ShutdownOverrun {
            ROWS_PER_WRITE
        } else {
            0
        };
        assert_eq!(logs.lost(cause), expected, "{}", cause.as_str());
    }
    assert_eq!(logs.unwritten, 0);
}

/// `--flush-put-retry-max-attempts 1` abandons a flush after its first attempt
/// and one retry, and `/metrics` counts each abandoned flush.
#[tokio::test]
async fn a_retry_count_of_one_abandons_each_flush_after_two_attempts() {
    const FLUSHES: u64 = 3;
    let store = Outage::new();
    let config = ServerConfig {
        ingest_hold: Cli::try_parse_from(["ravel-server", "--flush-put-retry-max-attempts", "1"])
            .expect("the flag parses")
            .resolve_ingest_hold(),
        ..server_config()
    };
    let running = start(config, &store).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();
    // The tenant's provisioning record is written by its first request.
    assert_eq!(post_buffered(&client, &base).await, ROWS_PER_WRITE);
    until_no_log_row_is_unwritten(&base).await;

    store.set_down(true);
    for _ in 0..FLUSHES {
        assert_eq!(post_buffered(&client, &base).await, ROWS_PER_WRITE);
        until_no_log_row_is_unwritten(&base).await;
    }

    let attempts: Vec<u64> = {
        let by_key = store.refused_log_objects.lock().unwrap();
        by_key.values().copied().collect()
    };
    assert_eq!(
        attempts, [2; FLUSHES as usize],
        "data object PUTs, by flush"
    );
    let mut expected = nothing_lost();
    expected.insert(
        format!("{ABANDONED}{{mode=\"gateway\",signal=\"logs\"}}"),
        FLUSHES,
    );
    expected.insert(
        format!("{LOST}{{mode=\"gateway\",signal=\"logs\",cause=\"retry_exhausted\"}}"),
        FLUSHES * ROWS_PER_WRITE,
    );
    assert_eq!(samples(&base, &[ABANDONED, LOST]).await, expected);
    running.shutdown().await.expect("graceful shutdown");
}

#[tokio::test]
async fn buffered_logs_ride_out_a_store_that_refuses_every_put() {
    let store = Outage::new();
    let running = start(server_config(), &store).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    // The tenant's provisioning record is written by its first request.
    let mut acked = post_buffered(&client, &base).await;
    assert_eq!(acked, ROWS_PER_WRITE, "healthy store");

    store.set_down(true);
    let down_at = Instant::now();
    let mut acked_in_fault = 0;
    while down_at.elapsed() < FAULT || store.most_refusals_of_one_flush() <= FAULTS_ON_ONE_FLUSH {
        // hygiene-allow: wall-clock -- the server runs on real time; the bound
        // only ends a wait that would hang, and no expected value depends on it.
        assert!(
            down_at.elapsed() < GIVE_UP,
            "no flush met the fault more than {FAULTS_ON_ONE_FLUSH} times, the most was {}",
            store.most_refusals_of_one_flush()
        );
        acked_in_fault += post_buffered(&client, &base).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        acked_in_fault >= ROWS_PER_WRITE,
        "a write must be acknowledged after the fault begins"
    );
    acked += acked_in_fault;
    assert_eq!(samples(&base, &[ABANDONED, LOST]).await, nothing_lost());
    assert!(store.faults.fault_count(Op::Put, FaultKind::Transient) > FAULTS_ON_ONE_FLUSH);
    store.set_down(false);

    until_no_log_row_is_unwritten(&base).await;
    assert_eq!(
        committed_log_rows(store.faults.inner()).await,
        acked,
        "rows acknowledged against rows in committed objects"
    );
    assert_eq!(samples(&base, &[ABANDONED, LOST]).await, nothing_lost());
    running.shutdown().await.expect("graceful shutdown");
}
