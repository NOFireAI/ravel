//! Issue #3853: a `Mode::Maintain` server built from parsed flags logs each
//! compaction unit's store requests, wire bytes and request latency by phase,
//! once per unit whose merge started, from a ledger of that unit's own.
//!
//! The buckets are L0 RLOG inputs in one sealed hour, in the shape
//! `maintain_two_level_e2e.rs` uses: each input is one block of 2000 records
//! over the same 20 streams, compacted through the scatter route in a scratch
//! directory.
//!
//! Its own binary because it installs a process-global log subscriber to read
//! the two lines back.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_logseg::{AttrValue, LogRecord, ObjectIdentity, RlogConfig, RlogWriter};
use ravel_maintain::RequestPhase;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, Pin, PinnedRead, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_server::config::{Cli, HostProfile};
use ravel_server::{Mode, ServerConfig};
use ravel_types::{Signal, TenantId};
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// Inputs of the bucket every test compacts.
const INPUTS: u32 = 60;
/// Inputs of the second bucket the concurrency test compacts beside it.
const SMALL_INPUTS: u32 = 7;
const STREAMS: u32 = 20;
const RECORDS_PER_INPUT: u32 = 2_000;
const ATTR_KEYS: u32 = 200;
const ATTRS_PER_RECORD: u32 = 3;
const UNIT_CONCURRENCY: &str = "60";
/// `--maintain-interior-reverify` at zero: every pass evaluates the sealed
/// bucket again instead of skipping it on the memo, so a pass after the one
/// that compacted it reaches the bucket's listing and its already-compacted
/// gate.
const REVERIFY_EVERY_PASS: &str = "0s";

/// The message of the request line.
const REQUESTS_LINE: &str = "compaction store requests by phase";
/// The message of the latency line.
const LATENCY_LINE: &str = "compaction store request latency by phase";

/// One server at a time: both tests read the same captured log.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Everything the global subscriber has written.
static LOG: OnceLock<CapturedLog> = OnceLock::new();

#[derive(Clone)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for CapturedLog {
    type Writer = CapturedLog;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Install the capturing global subscriber at INFO, once for the binary.
fn capture() -> &'static CapturedLog {
    LOG.get_or_init(|| {
        let log = CapturedLog(Arc::new(Mutex::new(Vec::new())));
        tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .init();
        log
    })
}

/// Captured lines with `message` whose `bucket=` is `prefix`, oldest first.
fn lines(message: &str, prefix: &str) -> Vec<String> {
    let named = format!(" bucket={prefix} ");
    let bytes = capture().0.lock().expect("log buffer lock").clone();
    String::from_utf8_lossy(&bytes)
        .lines()
        .filter(|l| l.contains(message) && l.contains(&named))
        .map(str::to_string)
        .collect()
}

/// The integer value of `name=` on `line`.
fn num(line: &str, name: &str) -> u64 {
    let at = line
        .find(&format!(" {name}="))
        .unwrap_or_else(|| panic!("no {name}= on {line}"));
    line[at + name.len() + 2..]
        .split(' ')
        .next()
        .unwrap_or_default()
        .parse()
        .unwrap_or_else(|_| panic!("{name}= is not an integer on {line}"))
}

/// Holds the first L1 part PUT of each of two shards until the other shard's
/// has arrived, so the two units' merges are in flight together. A shard
/// that waits a minute alone goes on and records that the overlap was missed.
struct OverlapGate {
    /// The L1 key directory of each shard.
    fragments: [String; 2],
    seen: [AtomicBool; 2],
    arrived: tokio::sync::watch::Sender<u32>,
    missed: AtomicBool,
}

impl OverlapGate {
    fn new(shards: [u32; 2]) -> Self {
        OverlapGate {
            fragments: shards.map(|shard| format!("/l1/{shard:04}/")),
            seen: [AtomicBool::new(false), AtomicBool::new(false)],
            arrived: tokio::sync::watch::Sender::new(0),
            missed: AtomicBool::new(false),
        }
    }

    async fn arrive(&self, key: &str) {
        let Some(shard) = self.fragments.iter().position(|f| key.contains(f.as_str())) else {
            return;
        };
        if self.seen[shard].swap(true, Ordering::SeqCst) {
            return;
        }
        self.arrived.send_modify(|n| *n += 1);
        let mut both = self.arrived.subscribe();
        if tokio::time::timeout(Duration::from_secs(60), both.wait_for(|n| *n >= 2))
            .await
            .is_err()
        {
            self.missed.store(true, Ordering::SeqCst);
        }
    }
}

/// The store the server runs over: a `MemoryStore` that counts the LISTs of
/// each exact prefix, answers a GET only on its second poll, so reads issued
/// together are in flight together, and, when a gate is installed, holds part
/// PUTs at it.
struct WatchedStore {
    inner: MemoryStore,
    lists: Mutex<Vec<String>>,
    overlap: Option<OverlapGate>,
    part_puts: AtomicU64,
}

impl WatchedStore {
    fn new(inner: MemoryStore, overlap: Option<OverlapGate>) -> Self {
        WatchedStore {
            inner,
            lists: Mutex::new(Vec::new()),
            overlap,
            part_puts: AtomicU64::new(0),
        }
    }

    /// First-page LISTs of exactly `prefix` so far.
    fn lists_of(&self, prefix: &str) -> usize {
        self.lists
            .lock()
            .expect("list log lock")
            .iter()
            .filter(|p| p.as_str() == prefix)
            .count()
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for WatchedStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        if key.contains("/l1/") {
            self.part_puts.fetch_add(1, Ordering::SeqCst);
        }
        if let Some(gate) = &self.overlap {
            gate.arrive(key).await;
        }
        self.inner.put(key, data, opts).await
    }
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        tokio::task::yield_now().await;
        self.inner.get(key, range).await
    }
    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        self.inner.get_pinned(key, range, pin).await
    }
    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        self.inner.get_with_pin(key, range).await
    }
    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        self.inner.pin_of(key).await
    }
    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.inner.put_multipart(key).await
    }
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        if page.is_none() {
            self.lists
                .lock()
                .expect("list log lock")
                .push(prefix.to_string());
        }
        self.inner.list(prefix, page).await
    }
    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.inner.list_after(prefix, start_after, page).await
    }
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }
    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }
}

/// The `CompactorConfig` `ravel-server` resolves from `flags` the way its
/// `main` does, on a 16-core 32 GiB host, with the ADR-3853 D0 floor off so
/// the bucket takes the scatter route.
fn compactor(flags: &[&str]) -> ravel_maintain::CompactorConfig {
    compactor_at(UNIT_CONCURRENCY, flags)
}

/// [`compactor`] at `--maintain-unit-concurrency` `unit_concurrency`.
fn compactor_at(unit_concurrency: &str, flags: &[&str]) -> ravel_maintain::CompactorConfig {
    compactor_in("maintain", unit_concurrency, flags)
}

/// [`compactor_at`] of a process started with `--mode` `mode`.
fn compactor_in(
    mode: &str,
    unit_concurrency: &str,
    flags: &[&str],
) -> ravel_maintain::CompactorConfig {
    let mut argv = vec![
        "ravel-server",
        "--mode",
        mode,
        "--maintain-unit-concurrency",
        unit_concurrency,
        "--maintain-l1-part-memory-target-bytes",
        "16777216",
        // What `main` resolves on these tests' unkeyed stores.
        "--count-index-build=false",
    ];
    argv.extend_from_slice(flags);
    let cli = Cli::try_parse_from(argv).expect("flags parse");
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
    ravel_maintain::CompactorConfig {
        geometry_floor_decoded_rows: 0,
        ..cli
            .resolve_compactor_config(&gc_runtime, &performance)
            .expect("compactor config")
    }
}

fn maintain_config(
    tenant: &TenantId,
    shard_count: u32,
    compactor: ravel_maintain::CompactorConfig,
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
        shard_count,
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
            shard_count,
            unit_concurrency: UNIT_CONCURRENCY.parse().expect("concurrency"),
            compactor,
            worker_record_keys: Some(
                ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[[0x5C; 32]])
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

/// Input `input`'s records: stream `j % STREAMS` for record `j`, each carrying
/// `ATTRS_PER_RECORD` of the `ATTR_KEYS` keys, all inside `hour`.
fn input_records(hour: u32, input: u32) -> Vec<LogRecord> {
    let base = i64::from(hour) * NS_PER_HOUR + 1_000_000_000;
    (0..RECORDS_PER_INPUT)
        .map(|j| {
            let stream = j % STREAMS;
            let resource = vec![(
                "service.name".to_string(),
                AttrValue::Str(format!("svc{stream}")),
            )];
            let ts = base + i64::from(j) * 1_000 + i64::from(input);
            LogRecord {
                stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1", &[]),
                stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "scope", "1", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: format!("in{input} r{j}"),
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

/// Publishes `inputs` inputs into `(shard, hour)`, writer `i + 1` sequence 1
/// each.
async fn publish_inputs(
    store: &MemoryStore,
    tenant: &TenantId,
    shard: u32,
    hour: u32,
    inputs: u32,
) {
    let tenant_hash = tenant.hash();
    for input in 0..inputs {
        let records = input_records(hour, input);
        let writer_id = Uuid::from_u128(u128::from(shard) * 1_000 + u128::from(input) + 1);
        let identity = ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard,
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
            shard,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: records.len() as u64,
            series_count: u64::from(STREAMS),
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
            .put(&data_key, Bytes::from(bytes), PutOptions::default())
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

fn bucket_prefix(tenant: &TenantId, shard: u32, hour: u32) -> String {
    keys::commit_shard_hour_prefix(&tenant.hash(), Signal::Logs, shard, hour)
        .expect("bucket prefix")
}

/// The part count of the one compaction record under `prefix`, or `None`
/// while the bucket has none.
async fn published_parts(store: &dyn ObjectStoreBackend, prefix: &str) -> Option<u64> {
    let records: Vec<String> = list_all(store, prefix)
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
        .collect();
    assert!(records.len() <= 1, "one compaction record: {records:?}");
    let key = records.first()?;
    let got = store
        .get(key, GetRange::Full)
        .await
        .expect("get compaction record");
    let record = record::decode_compaction(&got.data).expect("compaction record decodes");
    Some(record.parts.len() as u64)
}

/// Runs a maintain server over `store` until every bucket in `prefixes` has
/// a compaction record and has then been listed by `later_lists` more passes,
/// stops it, and returns each bucket's published part count. Panics after two
/// minutes.
async fn run_until_compacted_and_revisited(
    store: &Arc<WatchedStore>,
    config: ServerConfig,
    prefixes: &[String],
    later_lists: usize,
) -> Vec<u64> {
    run_and_scrape(store, config, prefixes, later_lists).await.0
}

/// [`run_until_compacted_and_revisited`], and the server's `/metrics` body
/// just before it stops.
async fn run_and_scrape(
    store: &Arc<WatchedStore>,
    config: ServerConfig,
    prefixes: &[String],
    later_lists: usize,
) -> (Vec<u64>, String) {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let server = ravel_server::start(
        config,
        backend.clone(),
        backend,
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");
    let mut parts: Vec<Option<u64>> = vec![None; prefixes.len()];
    let mut lists_at_publish: Option<Vec<usize>> = None;
    let mut done = false;
    for _ in 0..1_200 {
        for (slot, prefix) in parts.iter_mut().zip(prefixes) {
            if slot.is_none() {
                *slot = published_parts(&store.inner, prefix).await;
            }
        }
        if parts.iter().all(Option::is_some) {
            let now: Vec<usize> = prefixes.iter().map(|p| store.lists_of(p)).collect();
            let at_publish = lists_at_publish.get_or_insert_with(|| now.clone());
            if now
                .iter()
                .zip(at_publish.iter())
                .all(|(now, then)| *now >= then + later_lists)
            {
                done = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let body = reqwest::get(format!("http://{}/metrics", server.http_addr))
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    server.shutdown().await.expect("server shuts down");
    assert!(
        done,
        "timed out after 120 s waiting for a compaction record under each of {prefixes:?} \
         and {later_lists} later LISTs of each: parts {parts:?}"
    );
    let parts = parts.into_iter().map(|p| p.expect("published")).collect();
    (parts, body)
}

/// Assert `prefix` logged each line exactly once and that the two agree:
/// every phase's requests were all timed, and no maximum exceeds its sum.
/// Returns the request line.
fn the_one_report(prefix: &str) -> String {
    let requests = lines(REQUESTS_LINE, prefix);
    let latency = lines(LATENCY_LINE, prefix);
    assert_eq!(
        requests.len(),
        1,
        "the request line appears once for {prefix}: {requests:#?}"
    );
    assert_eq!(
        latency.len(),
        1,
        "the latency line appears once for {prefix}: {latency:#?}"
    );
    for phase in RequestPhase::ALL {
        let name = phase.name();
        assert_eq!(
            num(&latency[0], &format!("{name}_timed_requests")),
            num(&requests[0], &format!("{name}_requests")),
            "{name}: every request was timed, on {prefix}"
        );
        assert!(
            num(&latency[0], &format!("{name}_latency_ns_max"))
                <= num(&latency[0], &format!("{name}_latency_ns_sum")),
            "{name}: {}",
            latency[0]
        );
    }
    requests[0].clone()
}

/// A maintain server with no ledger installed logs the two lines exactly once
/// for a 60-input bucket it compacts: 60 commit-record reads, as many part
/// PUTs as the published record has parts, and every phase's requests all
/// timed. Two later passes that list the compacted bucket again add no line.
///
/// Fails against a `resolve_compactor_config` that leaves
/// `unit_request_report` false: neither line appears.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_maintain_server_logs_one_cost_report_per_compacted_unit() {
    let _serial = SERIAL.lock().await;
    capture();
    let tenant = TenantId::new("maintain-unit-cost-e2e");
    let hour = sealed_hour();
    let inner = MemoryStore::new();
    publish_inputs(&inner, &tenant, 0, hour, INPUTS).await;
    let store = Arc::new(WatchedStore::new(inner, None));
    let scratch = tempfile::tempdir().expect("scratch dir");
    let config = compactor(&[
        "--maintain-scratch-dir",
        scratch.path().to_str().expect("utf-8 path"),
        "--maintain-interior-reverify",
        REVERIFY_EVERY_PASS,
    ]);
    assert!(config.request_ledger.is_none(), "no ledger is installed");
    let prefix = bucket_prefix(&tenant, 0, hour);

    let parts = run_until_compacted_and_revisited(
        &store,
        maintain_config(&tenant, 1, config),
        std::slice::from_ref(&prefix),
        2,
    )
    .await;

    let requests = the_one_report(&prefix);
    println!("unit cost e2e: {requests}");
    println!("unit cost e2e: {}", lines(LATENCY_LINE, &prefix)[0]);
    assert_eq!(
        num(&requests, "record_read_requests"),
        u64::from(INPUTS),
        "one GET per input commit record: {requests}"
    );
    assert_eq!(
        num(&requests, "part_put_requests"),
        parts[0],
        "one PUT per part of the published record: {requests}"
    );
    assert_eq!(
        store.part_puts.load(Ordering::SeqCst),
        parts[0],
        "the store saw as many part PUTs"
    );
    assert!(num(&requests, "list_requests") >= 1, "{requests}");
    assert!(num(&requests, "coordinate_requests") >= 1, "{requests}");
    assert!(num(&requests, "total_requests") > u64::from(INPUTS));
}

/// Two buckets a maintain server compacts at the same time each log their own
/// figures: the 60-input bucket 60 commit-record reads, the 7-input bucket 7,
/// and each as many part PUTs as its own record has parts. The store holds
/// each unit's first part PUT until the other's has arrived, so the two
/// merges are in flight together.
///
/// Fails against one ledger shared by every unit of the process: a line then
/// carries the other unit's requests as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_units_each_log_their_own_cost() {
    let _serial = SERIAL.lock().await;
    capture();
    let tenant = TenantId::new("maintain-unit-cost-concurrent-e2e");
    let hour = sealed_hour();
    let inner = MemoryStore::new();
    publish_inputs(&inner, &tenant, 0, hour, INPUTS).await;
    publish_inputs(&inner, &tenant, 1, hour, SMALL_INPUTS).await;
    let store = Arc::new(WatchedStore::new(inner, Some(OverlapGate::new([0, 1]))));
    let scratch = tempfile::tempdir().expect("scratch dir");
    let config = compactor(&[
        "--maintain-scratch-dir",
        scratch.path().to_str().expect("utf-8 path"),
        "--maintain-interior-reverify",
        REVERIFY_EVERY_PASS,
    ]);
    let prefixes = [
        bucket_prefix(&tenant, 0, hour),
        bucket_prefix(&tenant, 1, hour),
    ];

    let parts = run_until_compacted_and_revisited(
        &store,
        maintain_config(&tenant, 2, config),
        &prefixes,
        1,
    )
    .await;

    let gate = store.overlap.as_ref().expect("gate");
    assert!(
        !gate.missed.load(Ordering::SeqCst),
        "the two units' part PUTs overlapped"
    );
    assert_eq!(
        store.part_puts.load(Ordering::SeqCst),
        parts[0] + parts[1],
        "the store saw both units' part PUTs"
    );
    for ((prefix, inputs), parts) in prefixes.iter().zip([INPUTS, SMALL_INPUTS]).zip(parts) {
        let requests = the_one_report(prefix);
        assert_eq!(
            num(&requests, "record_read_requests"),
            u64::from(inputs),
            "this unit's own commit-record reads: {requests}"
        );
        assert_eq!(
            num(&requests, "part_put_requests"),
            parts,
            "this unit's own part PUTs: {requests}"
        );
    }
}

/// `--maintain-metadata-read-concurrency` on the command line sets how many
/// commit record reads and catalog loads a unit of the running server has in
/// flight: 3 of the bucket's 60 inputs with the flag at 3, 32 with it at 32,
/// and all 60 without it, where the width is the server's default, 128.
///
/// Fails against a flag that is parsed and not copied into the config, and
/// against a default of `input_read_concurrency`, 32.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_metadata_read_flag_sets_the_width_of_a_units_small_reads() {
    let _serial = SERIAL.lock().await;
    capture();
    let hour = sealed_hour();
    for (name, flag, width) in [
        ("unset", &[][..], u64::from(INPUTS)),
        (
            "thirty-two",
            &["--maintain-metadata-read-concurrency", "32"][..],
            32,
        ),
        (
            "three",
            &["--maintain-metadata-read-concurrency", "3"][..],
            3,
        ),
    ] {
        let tenant = TenantId::new(format!("maintain-metadata-width-{name}-e2e"));
        let inner = MemoryStore::new();
        publish_inputs(&inner, &tenant, 0, hour, INPUTS).await;
        let store = Arc::new(WatchedStore::new(inner, None));
        let scratch = tempfile::tempdir().expect("scratch dir");
        let mut flags = vec![
            "--maintain-scratch-dir",
            scratch.path().to_str().expect("utf-8 path"),
        ];
        flags.extend_from_slice(flag);
        let prefix = bucket_prefix(&tenant, 0, hour);
        run_until_compacted_and_revisited(
            &store,
            maintain_config(&tenant, 1, compactor(&flags)),
            std::slice::from_ref(&prefix),
            0,
        )
        .await;

        the_one_report(&prefix);
        let latency = &lines(LATENCY_LINE, &prefix)[0];
        for field in ["record_reads_in_flight_max", "catalog_load_in_flight_max"] {
            assert_eq!(num(latency, field), width, "{name}: {field}: {latency}");
        }
    }
}

/// Everything captured since the log was `mark` bytes long that contains
/// `message`, oldest first.
fn lines_since(mark: usize, message: &str) -> Vec<String> {
    let bytes = capture().0.lock().expect("log buffer lock")[mark..].to_vec();
    String::from_utf8_lossy(&bytes)
        .lines()
        .filter(|l| l.contains(message))
        .map(str::to_string)
        .collect()
}

/// The scatter spill's group memory of a unit a running server builds. With
/// no `--maintain-scatter-group-memory-bytes` the startup log names the
/// setting `derived` and the unit spills at 512 MiB, bound `default`; with
/// the flag at 268435456 the source is `flag` and the unit spills at 256 MiB,
/// bound `configured`. The bucket's 60 inputs price at about 436 MB, one
/// group at 512 MiB and two at 256 MiB.
///
/// One unit at a time gives the unit the whole 20 GiB budget. No flag sets
/// two of the config's fields: the 2 spill workers, so the ceiling over them
/// does not follow the host's cores, and `rlog_scatter_min_unit_rows`, since
/// the single-level merge holds this bucket under that budget.
///
/// Fails against a 256 MiB default and against a flag that is parsed and not
/// copied into the config.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unit_spills_at_the_default_group_memory_and_at_the_flags() {
    let _serial = SERIAL.lock().await;
    capture();
    let hour = sealed_hour();
    let tenant = TenantId::new("maintain-scatter-group-memory-e2e");
    let prefix = bucket_prefix(&tenant, 0, hour);
    for (name, flag, source, bytes, bound, groups) in [
        ("unset", &[][..], "derived", 512u64 << 20, "default", 1),
        (
            "256 MiB",
            &["--maintain-scatter-group-memory-bytes", "268435456"][..],
            "flag",
            256 << 20,
            "configured",
            2,
        ),
    ] {
        let inner = MemoryStore::new();
        publish_inputs(&inner, &tenant, 0, hour, INPUTS).await;
        let store = Arc::new(WatchedStore::new(inner, None));
        let scratch = tempfile::tempdir().expect("scratch dir");
        let mut flags = vec![
            "--maintain-scratch-dir",
            scratch.path().to_str().expect("utf-8 path"),
        ];
        flags.extend_from_slice(flag);
        let mark = capture().0.lock().expect("log buffer lock").len();
        let resolved = compactor_at("1", &flags);
        let mut config = maintain_config(
            &tenant,
            1,
            ravel_maintain::CompactorConfig {
                rlog_scatter_spill_workers: Some(2),
                rlog_scatter_min_unit_rows: Some(1),
                ..resolved
            },
        );
        config.maintain.unit_concurrency = 1;
        run_until_compacted_and_revisited(&store, config, std::slice::from_ref(&prefix), 0).await;

        let setting = lines_since(mark, "setting=\"rlog_scatter_group_memory_bytes\"");
        assert_eq!(setting.len(), 1, "{name}: {setting:#?}");
        assert!(
            setting[0].contains(&format!(" source={source:?}")),
            "{name}: {}",
            setting[0]
        );
        let built = lines_since(mark, "scatter route built the unit");
        assert_eq!(built.len(), 1, "{name}: {built:#?}");
        assert_eq!(num(&built[0], "group_memory_bytes"), bytes, "{}", built[0]);
        assert!(
            built[0].contains(&format!(" group_memory_bound={bound:?}")),
            "{name}: {}",
            built[0]
        );
        let spill = lines_since(mark, "scatter spill wrote the unit's rows to scratch");
        assert_eq!(spill.len(), 1, "{name}: {spill:#?}");
        assert_eq!(num(&spill[0], "groups"), groups, "{name}: {}", spill[0]);
    }
}

/// The value of the one sample line `series` in `body`.
fn sample(body: &str, series: &str) -> f64 {
    let values: Vec<&str> = body
        .lines()
        .filter_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
        .collect();
    let [value] = values[..] else {
        panic!("{series} renders {} times in:\n{body}", values.len());
    };
    value.parse().expect("a number")
}

/// The number after ` {name}=` on `line`.
fn float(line: &str, name: &str) -> f64 {
    line.split(&format!(" {name}="))
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("no number {name}= on {line}"))
}

/// Issue #5488: what a running server's own maintenance loop did to the node
/// is on its `/metrics`. It builds two buckets on the scatter route, one unit
/// at a time, under the unit CPU budget and `--maintain-scratch-punch
/// release`, in ranges of 2,000 records so a release leaves other ranges in
/// its extent. The process counters outlive a test, so the counts are read
/// as the change over this run.
///
/// - The punch counter moved by the two units' `scratch_punch_calls`, above 0
///   on Linux.
/// - The peak and reserved gauges are the last unit's
///   `scratch_allocated_peak_bytes` and `scratch_need_bytes`, and no scratch
///   is allocated once both ended.
/// - The logs lag histogram holds one observation per bucket, two, though
///   later passes list both again, and its sum moved by the two
///   `publish_lag_seconds` logged, each inside the wall-clock time that has
///   passed since the bucket became eligible.
/// - The permit wait histogram grew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scratch_peak_is_rendered() {
    use ravel_maintain::unit_impact;

    let _serial = SERIAL.lock().await;
    capture();
    let hour = sealed_hour();
    let tenant = TenantId::new("maintain-unit-impact-e2e");
    let inner = MemoryStore::new();
    publish_inputs(&inner, &tenant, 0, hour, INPUTS).await;
    publish_inputs(&inner, &tenant, 1, hour, SMALL_INPUTS).await;
    let store = Arc::new(WatchedStore::new(inner, None));
    let scratch = tempfile::tempdir().expect("scratch dir");
    let resolved = compactor_at(
        "1",
        &[
            "--maintain-scratch-dir",
            scratch.path().to_str().expect("utf-8 path"),
            "--maintain-interior-reverify",
            REVERIFY_EVERY_PASS,
            "--maintain-unit-cpu-budget",
            "--maintain-scratch-punch",
            "release",
        ],
    );
    let compactor = ravel_maintain::CompactorConfig {
        rlog_scatter_spill_workers: Some(2),
        rlog_scatter_min_unit_rows: Some(1),
        rlog_range_records: 2_000,
        ..resolved
    };
    let eligible_ns = ravel_maintain::late_commit::plannable_from_ns(
        &ravel_maintain::Bucket::new(tenant.hash(), Signal::Logs, 0, hour),
        &compactor,
    );
    let mut config = maintain_config(&tenant, 2, compactor);
    config.maintain.unit_concurrency = 1;
    let mark = capture().0.lock().expect("log buffer lock").len();
    let before = unit_impact::snapshot();
    let lag_before = unit_impact::hour_publish_lag(Signal::Logs);
    let since_eligible = || {
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock after epoch")
            .as_nanos() as i64;
        (now_ns - eligible_ns) as f64 / 1e9
    };
    let earliest = since_eligible();
    let prefixes = [
        bucket_prefix(&tenant, 0, hour),
        bucket_prefix(&tenant, 1, hour),
    ];
    let (_, body) = run_and_scrape(&store, config, &prefixes, 2).await;
    let latest = since_eligible();

    let built = lines_since(mark, "scatter route built the unit");
    assert_eq!(built.len(), 2, "{built:#?}");
    let calls: u64 = built.iter().map(|l| num(l, "scratch_punch_calls")).sum();
    println!("unit impact e2e: {built:#?}");
    assert_eq!(calls > 0, cfg!(target_os = "linux"), "{built:#?}");
    for line in &built {
        assert!(
            float(line, "scratch_allocated_byte_seconds") > 0.0,
            "{line}"
        );
    }
    let of = |family: &str| sample(&body, &format!("{family}{{mode=\"maintain\"}}"));
    assert_eq!(
        of("ravel_maintain_scratch_punch_calls_total"),
        (before.scratch_punch_calls + calls) as f64
    );
    let last = &built[1];
    let peak = num(last, "scratch_allocated_peak_bytes");
    assert!(peak > 0, "{last}");
    assert_eq!(of("ravel_maintain_scratch_peak_bytes"), peak as f64);
    assert_eq!(
        of("ravel_maintain_scratch_reserved_bytes"),
        num(last, "scratch_need_bytes") as f64
    );
    assert_eq!(of("ravel_maintain_scratch_allocated_bytes"), 0.0);

    let published = lines_since(mark, "ingest hour compaction published");
    assert_eq!(published.len(), 2, "{published:#?}");
    let mut shards = Vec::new();
    let mut lags = 0.0;
    for line in &published {
        assert!(line.contains(" signal=Logs "), "{line}");
        assert_eq!(num(line, "ingest_hour_bucket"), u64::from(hour), "{line}");
        shards.push(num(line, "shard"));
        let lag = float(line, "publish_lag_seconds");
        assert!(
            (earliest..=latest).contains(&lag),
            "{earliest} {latest}: {line}"
        );
        lags += lag;
    }
    shards.sort_unstable();
    assert_eq!(shards, [0, 1]);
    let lag = "ravel_maintain_hour_publish_lag_seconds";
    let logs = "{mode=\"maintain\",signal=\"logs\"}";
    assert_eq!(
        sample(&body, &format!("{lag}_count{logs}")),
        (lag_before.count() + 2) as f64
    );
    let sum = sample(&body, &format!("{lag}_sum{logs}")) - lag_before.sum_ns as f64 / 1e9;
    assert!((sum - lags).abs() < 1e-3, "{sum} against {lags}");
    for signal in ["metrics", "spans"] {
        let series = format!("{lag}_count{{mode=\"maintain\",signal=\"{signal}\"}}");
        assert_eq!(sample(&body, &series), 0.0);
    }
    assert!(
        of("ravel_maintain_unit_cpu_permit_wait_seconds_count")
            > before.cpu_permit_wait.count() as f64
    );
}

/// Issue #5417: the unit CPU mode and the scratch punch of a unit built under
/// the config `--mode all` resolves, read from its `scatter route built the
/// unit` line. The config's CPU share holds the unit on fewer cores than are
/// usable, the case the low-priority setting acts on. With no unit CPU flag
/// the unit runs on the low-priority pool and punches nothing; with
/// `--maintain-unit-cpu-low-priority=false` it runs off the pool and punches
/// as every unit did before the setting was the default.
///
/// The loop that runs the unit is a `--mode maintain` server's, which plans
/// it by the config it is handed. On a host with one usable core the share is
/// the whole machine, and off Linux the process has no low-priority pool, so
/// both legs read as the second there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unit_under_the_defaults_of_mode_all_runs_on_the_low_priority_pool() {
    let _serial = SERIAL.lock().await;
    capture();
    let hour = sealed_hour();
    let tenant = TenantId::new("maintain-low-priority-default-e2e");
    let prefix = bucket_prefix(&tenant, 0, hour);
    let has_pool = cfg!(target_os = "linux")
        && std::thread::available_parallelism().is_ok_and(|cores| cores.get() > 1);
    for (name, flag, on_pool) in [
        ("no flag", &[][..], has_pool),
        (
            "=false",
            &["--maintain-unit-cpu-low-priority=false"][..],
            false,
        ),
    ] {
        let inner = MemoryStore::new();
        publish_inputs(&inner, &tenant, 0, hour, INPUTS).await;
        let store = Arc::new(WatchedStore::new(inner, None));
        let scratch = tempfile::tempdir().expect("scratch dir");
        let mut flags = vec![
            "--maintain-scratch-dir",
            scratch.path().to_str().expect("utf-8 path"),
        ];
        flags.extend_from_slice(flag);
        let mut config = maintain_config(
            &tenant,
            1,
            ravel_maintain::CompactorConfig {
                rlog_scatter_min_unit_rows: Some(1),
                rlog_range_records: 2_000,
                ..compactor_in("all", "1", &flags)
            },
        );
        config.maintain.unit_concurrency = 1;
        let mark = capture().0.lock().expect("log buffer lock").len();
        run_until_compacted_and_revisited(&store, config, std::slice::from_ref(&prefix), 0).await;

        let built = lines_since(mark, "scatter route built the unit");
        assert_eq!(built.len(), 1, "{name}: {built:#?}");
        let line = &built[0];
        assert!(
            line.contains(&format!(" cpu_low_priority={on_pool} ")),
            "{name}: {line}"
        );
        let punch = if on_pool { "off" } else { "release" };
        assert!(
            line.contains(&format!(" scratch_punch={punch:?} ")),
            "{name}: {line}"
        );
        assert_eq!(
            num(line, "scratch_punch_calls") > 0,
            !on_pool && cfg!(target_os = "linux"),
            "{name}: {line}"
        );
    }
}
